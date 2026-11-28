'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { planReassignment, simulatePartition } = require('../src/planner');

const base = {
  id: 'orders-0',
  oldReplicas: ['b1', 'b2'],
  newReplicas: ['b3', 'b4'],
  leaderEpoch: 3,
  producerOffset: 4,
  committedHW: 4,
};

test('基本流程：EXPAND -> AWAIT_ISR -> SWITCH -> DONE，epoch 递增，leader 切换到新副本', () => {
  const r = simulatePartition(base);
  assert.equal(r.summary.completed, true);
  assert.equal(r.summary.finalLeader, 'b3');
  assert.equal(r.summary.finalEpoch, 4);

  const phases = r.rounds.map((x) => x.phase);
  assert.equal(phases[0], 'AWAIT_ISR'); // 第 0 轮完成扩容
  assert.ok(phases.includes('SWITCH'));
  assert.equal(phases.at(-1), 'DONE');

  const switchRound = r.rounds[r.summary.switchRound];
  assert.equal(switchRound.leader, 'b3');
  assert.equal(switchRound.epoch, 4);
  assert.ok(switchRound.notes.some((n) => n.includes('epoch 3 -> 4')));
});

test('切换条件：所有新副本追平 HW 才允许切换', () => {
  const r = simulatePartition({ ...base, producerOffset: 10, committedHW: 10 });
  const sw = r.rounds[r.summary.switchRound];
  // 切换轮新副本必须在 ISR 内
  for (const id of base.newReplicas) assert.ok(sw.isr.includes(id), `${id} 应在 ISR`);
  // 切换之前不应出现新 leader
  for (const round of r.rounds.slice(0, r.summary.switchRound)) {
    assert.equal(round.leader, 'b1');
    assert.equal(round.epoch, 3);
  }
});

test('复制范围：每轮记录 follower 的复制区间，新副本从 0 开始追赶', () => {
  const r = simulatePartition(base);
  const first = r.rounds[0];
  assert.deepEqual(first.replication['b3'], [0, 1]);
  assert.deepEqual(first.replication['b4'], [0, 1]);
});

test('旧 leader 晚写（切换前）：并入正常日志，无重复风险', () => {
  const r = simulatePartition({
    ...base,
    events: [{ round: 0, type: 'lateWrite', count: 3 }],
  });
  assert.equal(r.duplicateRisks.length, 0);
  // 第 0 轮：晚写 3 + 正常生产 1
  assert.equal(r.rounds[0].producerOffset, 8);
});

test('旧 leader 僵尸写（切换后）：产生分歧 offset 与重复消费风险', () => {
  const probe = simulatePartition(base);
  const switchRound = probe.summary.switchRound;

  const r = simulatePartition({
    ...base,
    events: [{ round: switchRound + 1, type: 'lateWrite', count: 2 }],
  });
  assert.equal(r.duplicateRisks.length, 1);
  const risk = r.duplicateRisks[0];
  assert.equal(risk.partition, 'orders-0');
  assert.equal(risk.round, switchRound + 1);
  // 分歧区间从切换时 leader LEO 开始，长度等于僵尸写条数
  const switchLEO = probe.rounds[switchRound].producerOffset;
  assert.deepEqual(risk.offsets, [switchLEO, switchLEO + 1]);
  assert.match(risk.reason, /旧 leader/);
  assert.match(risk.mitigation, /epoch/);
});

test('迁移中断：中断期间阶段冻结，恢复后完成重分配', () => {
  const r = simulatePartition({
    ...base,
    events: [{ round: 1, type: 'interrupt', duration: 3 }],
  });
  assert.equal(r.summary.completed, true);

  for (const round of r.rounds.slice(1, 4)) {
    assert.equal(round.interrupted, true);
    assert.equal(round.phase, 'AWAIT_ISR'); // 冻结在中断前阶段
    assert.ok(round.notes.some((n) => n.includes('中断中')));
  }
  // 中断不停止复制与生产
  assert.ok(r.rounds[2].producerOffset > r.rounds[1].producerOffset);
  // 恢复后切换轮次晚于无中断场景
  const clean = simulatePartition(base);
  assert.ok(r.summary.switchRound > clean.summary.switchRound);
});

test('持续中断导致无法完成时报告风险', () => {
  const r = simulatePartition(
    { ...base, events: [{ round: 0, type: 'interrupt', duration: 100 }] },
    { maxRounds: 10 }
  );
  assert.equal(r.summary.completed, false);
  assert.ok(r.duplicateRisks.some((d) => d.offsets === null));
});

test('安全顺序：无风险分区优先，有中断/分歧的分区靠后', () => {
  const plan = planReassignment({
    partitions: [
      { ...base, id: 'risky', events: [{ round: 1, type: 'interrupt', duration: 2 }] },
      { ...base, id: 'clean' },
    ],
  });
  assert.deepEqual(
    plan.order.map((o) => o.partition),
    ['clean', 'risky']
  );
  assert.equal(plan.order[0].rank, 1);
  assert.ok(plan.order[1].riskScore > plan.order[0].riskScore);
  assert.equal(plan.partitions.length, 2);
});

test('输入校验：非法配置抛出异常', () => {
  assert.throws(() => simulatePartition({ ...base, committedHW: 99 }), RangeError);
  assert.throws(
    () => simulatePartition({ ...base, events: [{ round: 0, type: 'explode' }] }),
    TypeError
  );
  assert.throws(() => simulatePartition({ ...base, newReplicas: [] }), TypeError);
  assert.throws(() => planReassignment({ partitions: [] }), TypeError);
});

test('重分配完成后才调度的事件被显式标记为未生效', () => {
  const r = simulatePartition({
    ...base,
    events: [{ round: 99, type: 'lateWrite', count: 5 }],
  });
  assert.equal(r.summary.completed, true);
  assert.equal(r.summary.ignoredEvents.length, 1);
  assert.equal(r.summary.ignoredEvents[0].type, 'lateWrite');
  assert.equal(r.duplicateRisks.length, 0);
});
