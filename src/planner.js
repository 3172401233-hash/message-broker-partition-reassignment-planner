'use strict';

/**
 * 分区重分配规划器（纯模拟，不连接任何真实 broker）。
 *
 * 模型：
 * - 每个分区有旧副本集、新副本集、leader epoch、生产 offset 与提交水位（HW）。
 * - 按轮（round）模拟：生产追加 -> 副本复制 -> HW 推进 -> 阶段迁移。
 * - 阶段：EXPAND（扩容副本集，新副本作为 follower 拉取）
 *         AWAIT_ISR（等待新副本追平并加入 ISR）
 *         SWITCH（新副本中选 leader，epoch+1，收缩旧副本）
 *         DONE
 * - 支持事件：lateWrite（旧 leader 晚写/僵尸写）、interrupt（迁移中断）、
 *   produceBurst（生产突增）。
 */

const PHASES = Object.freeze(['EXPAND', 'AWAIT_ISR', 'SWITCH', 'DONE']);

const DEFAULTS = Object.freeze({
  produceRate: 1,
  replicationRate: 2,
  lagThreshold: 1,
  maxRounds: 64,
});

function normalizePartition(raw, index) {
  if (!raw || typeof raw !== 'object') {
    throw new TypeError(`partition[${index}] 必须是对象`);
  }
  const id = raw.id ?? `p${index}`;
  for (const key of ['oldReplicas', 'newReplicas']) {
    if (!Array.isArray(raw[key]) || raw[key].length === 0) {
      throw new TypeError(`partition ${id}: ${key} 必须是非空数组`);
    }
  }
  const producerOffset = raw.producerOffset ?? 0;
  const committedHW = raw.committedHW ?? producerOffset;
  if (committedHW > producerOffset) {
    throw new RangeError(`partition ${id}: committedHW 不能大于 producerOffset`);
  }
  const events = (raw.events ?? []).map((e) => ({ ...e }));
  for (const e of events) {
    if (!Number.isInteger(e.round) || e.round < 0) {
      throw new RangeError(`partition ${id}: 事件缺少合法 round`);
    }
    if (!['lateWrite', 'interrupt', 'produceBurst'].includes(e.type)) {
      throw new TypeError(`partition ${id}: 未知事件类型 ${e.type}`);
    }
  }
  return {
    id,
    oldReplicas: [...raw.oldReplicas],
    newReplicas: [...raw.newReplicas],
    leaderEpoch: raw.leaderEpoch ?? 0,
    producerOffset,
    committedHW,
    events,
  };
}

/**
 * 模拟单个分区的重分配过程。
 * 返回 { partition, rounds, duplicateRisks, summary }。
 */
function simulatePartition(partition, options = {}) {
  const cfg = { ...DEFAULTS, ...options };
  const p = normalizePartition(partition, 0);

  const replicas = new Map();
  for (const b of p.oldReplicas) replicas.set(b, { leo: p.producerOffset, role: 'old' });
  for (const b of p.newReplicas) {
    if (!replicas.has(b)) replicas.set(b, { leo: 0, role: 'new' });
  }

  let leader = p.oldReplicas[0];
  let epoch = p.leaderEpoch;
  let leaderLEO = p.producerOffset;
  let hw = p.committedHW;
  let phase = 'EXPAND';
  let switchRound = null;
  let interruptUntil = -1;
  let zombieLEO = null;

  const rounds = [];
  const duplicateRisks = [];
  const eventsByRound = new Map();
  const appliedEvents = new Set();
  for (const e of p.events) {
    if (!eventsByRound.has(e.round)) eventsByRound.set(e.round, []);
    eventsByRound.get(e.round).push(e);
  }

  const activeReplicas = () => [...replicas.entries()];

  const inSync = () => {
    const isr = [];
    for (const [id, s] of activeReplicas()) {
      if (id === leader || leaderLEO - s.leo <= cfg.lagThreshold) isr.push(id);
    }
    return isr;
  };

  for (let round = 0; round < cfg.maxRounds && phase !== 'DONE'; round++) {
    const notes = [];
    const replication = {};

    for (const e of eventsByRound.get(round) ?? []) {
      appliedEvents.add(e);
      if (e.type === 'interrupt') {
        const duration = e.duration ?? 1;
        interruptUntil = Math.max(interruptUntil, round + duration - 1);
        notes.push(`迁移中断 ${duration} 轮：阶段迁移冻结，复制与生产继续`);
      } else if (e.type === 'produceBurst') {
        const count = e.count ?? 1;
        leaderLEO += count;
        notes.push(`生产突增 +${count}`);
      } else if (e.type === 'lateWrite') {
        const count = e.count ?? 1;
        if (switchRound === null) {
          leaderLEO += count;
          notes.push(`旧 leader 仍在线，晚写 ${count} 条并入正常日志`);
        } else {
          const from = zombieLEO ?? leaderLEO;
          zombieLEO = from + count;
          duplicateRisks.push({
            partition: p.id,
            round,
            offsets: [from, zombieLEO - 1],
            reason:
              `旧 leader（epoch ${epoch - 1}）在切换后仍接受写入，` +
              `offset ${from}..${zombieLEO - 1} 未进入新 leader 日志，` +
              '消费者若以旧副本为准将重复消费或丢失',
            mitigation: '消费者按 leader epoch 截断（OffsetsForLeaderEpoch），以高 epoch 为权威',
          });
          notes.push(`旧 leader 僵尸写 ${count} 条（offset ${from}..${zombieLEO - 1}），产生分歧`);
        }
      }
    }

    // 中断事件在当轮立即生效
    const interrupted = round <= interruptUntil;

    leaderLEO += cfg.produceRate;

    for (const [id, s] of activeReplicas()) {
      if (id === leader) continue;
      const from = s.leo;
      const target = Math.min(leaderLEO, s.leo + cfg.replicationRate);
      s.leo = target;
      if (target > from) replication[id] = [from, target - 1];
    }

    const isr = inSync();
    hw = Math.max(
      hw,
      Math.min(...isr.map((id) => (id === leader ? leaderLEO : replicas.get(id).leo)))
    );

    if (!interrupted) {
      if (phase === 'EXPAND') {
        phase = 'AWAIT_ISR';
        notes.push('副本集已扩容，新副本开始拉取');
      } else if (phase === 'AWAIT_ISR') {
        const newCaughtUp = p.newReplicas.every((id) => {
          const s = replicas.get(id);
          return s.leo >= hw && isr.includes(id);
        });
        if (newCaughtUp) {
          switchRound = round;
          leader = p.newReplicas[0];
          epoch += 1;
          zombieLEO = leaderLEO;
          phase = 'SWITCH';
          notes.push(
            `全部新副本追平 HW=${hw}，切换 leader 至 ${leader}，epoch ${epoch - 1} -> ${epoch}`
          );
        }
      } else if (phase === 'SWITCH') {
        const newSetStable = p.newReplicas.every((id) => isr.includes(id));
        if (newSetStable) {
          for (const b of p.oldReplicas) {
            if (!p.newReplicas.includes(b)) replicas.delete(b);
          }
          phase = 'DONE';
          notes.push('新副本集 ISR 稳定，旧副本移除，重分配完成');
        }
      }
    } else {
      notes.push('中断中：阶段迁移冻结');
    }

    rounds.push({
      round,
      phase,
      leader,
      epoch,
      interrupted,
      producerOffset: leaderLEO,
      hw,
      isr: [...isr],
      replication,
      notes,
    });
  }

  if (phase !== 'DONE') {
    duplicateRisks.push({
      partition: p.id,
      round: null,
      offsets: null,
      reason: `在 ${cfg.maxRounds} 轮内未完成重分配（停留在 ${phase}），可能存在持续中断或复制过慢`,
      mitigation: '增大 maxRounds / replicationRate，或排查中断事件',
    });
  }

  const ignoredEvents = p.events.filter((e) => !appliedEvents.has(e));

  return {
    partition: p.id,
    rounds,
    duplicateRisks,
    summary: {
      switchRound,
      finalEpoch: epoch,
      finalLeader: leader,
      completed: phase === 'DONE',
      roundsUsed: rounds.length,
      ignoredEvents,
    },
  };
}

/**
 * 规划多个分区的安全重分配顺序。
 * 风险越低越先迁移：无僵尸写、无中断、初始滞后小者优先。
 */
function planReassignment(config) {
  if (!config || !Array.isArray(config.partitions) || config.partitions.length === 0) {
    throw new TypeError('config.partitions 必须是非空数组');
  }
  const options = config.options ?? {};
  const results = config.partitions.map((p) => simulatePartition(p, options));

  const scored = results.map((r, i) => {
    const divergent = r.duplicateRisks
      .filter((d) => d.offsets)
      .reduce((n, d) => n + (d.offsets[1] - d.offsets[0] + 1), 0);
    const interrupts =
      config.partitions[i].events?.filter((e) => e.type === 'interrupt').length ?? 0;
    const initialLag =
      (config.partitions[i].producerOffset ?? 0) - (config.partitions[i].committedHW ?? 0);
    return { result: r, score: divergent * 100 + interrupts * 10 + initialLag };
  });
  scored.sort((a, b) => a.score - b.score);

  return {
    order: scored.map(({ result, score }, rank) => ({
      rank: rank + 1,
      partition: result.partition,
      riskScore: score,
      completed: result.summary.completed,
      switchRound: result.summary.switchRound,
      rationale:
        score === 0
          ? '无分歧写、无中断、无初始滞后，可优先安全迁移'
          : `风险分 ${score}（分歧写/中断/滞后加权），建议在前序分区完成后迁移`,
    })),
    partitions: results,
    duplicateRisks: results.flatMap((r) => r.duplicateRisks),
  };
}

module.exports = { planReassignment, simulatePartition, PHASES, DEFAULTS };
