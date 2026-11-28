# message-broker-partition-reassignment-planner

规划分区重分配、epoch 和 offset 切换。

> **重要说明：本项目中所有 broker 状态均为模拟。**
> 不连接任何真实 Kafka / 消息队列集群，不读写真实日志文件；
> 所有 leader、副本、offset、高水位（HW）、leader epoch 与迁移事件
> 都是内存中的确定性模拟，仅用于验证重分配规划逻辑与重复消费风险分析。

## 环境

- Node.js 24.16.0（无任何第三方依赖）

## 运行测试

```bash
node --test
```

## 模型

每个分区按轮（round）模拟：**生产追加 → 副本复制 → HW 推进 → 阶段迁移**。

阶段流转：

1. `EXPAND`：扩容副本集，新副本作为 follower 从 0 开始拉取旧 leader。
2. `AWAIT_ISR`：等待全部新副本追平 HW 并加入 ISR（切换条件）。
3. `SWITCH`：在新副本中选 leader，`leaderEpoch + 1`。
4. `DONE`：新副本集 ISR 稳定后移除旧副本，重分配完成。

## 输入

```js
const { planReassignment } = require('./src/planner');

const plan = planReassignment({
  partitions: [{
    id: 'orders-0',
    oldReplicas: ['b1', 'b2'],   // 旧副本
    newReplicas: ['b3', 'b4'],   // 新副本
    leaderEpoch: 3,              // 当前 leader epoch
    producerOffset: 10,          // 生产端最新 offset
    committedHW: 10,             // 提交水位
    events: [                    // 迁移事件（可选）
      { round: 2, type: 'interrupt', duration: 3 }, // 迁移中断
      { round: 9, type: 'lateWrite', count: 2 },    // 旧 leader 晚写/僵尸写
      { round: 4, type: 'produceBurst', count: 5 }, // 生产突增
    ],
  }],
  options: { produceRate: 1, replicationRate: 2, lagThreshold: 1, maxRounds: 64 },
});
```

## 输出

- `order`：安全重分配顺序（风险分升序：无分歧写、无中断、滞后小者优先）。
- `partitions[].rounds[]`：每轮的 `leader`、`epoch`、`phase`、`isr`、
  `replication`（各 follower 的复制区间 `[from, to]`）、`hw` 与说明。
- `duplicateRisks`：重复/丢失风险列表，含分歧 offset 区间、原因与缓解建议。
- `partitions[].summary.ignoredEvents`：调度轮次晚于重分配完成、未生效的事件
  （模拟不会静默丢弃输入）。

## 边界场景

- **旧 leader 晚写（切换前）**：并入正常日志，无风险。
- **旧 leader 僵尸写（切换后）**：offset 未进入新 leader 日志，产生分歧；
  消费者应按 leader epoch 截断（OffsetsForLeaderEpoch），以高 epoch 为权威。
- **副本追赶**：新副本未追平 HW 前不允许切换 leader。
- **迁移中断**：中断期间阶段迁移冻结（当轮即生效），复制与生产继续，恢复后续跑；
  持续中断导致超时未完成时输出风险条目。

## 目录

- `src/planner.js`：模拟器与规划器（`simulatePartition` / `planReassignment`）。
- `test/planner.test.js`：`node --test` 测试，覆盖上述全部场景。
