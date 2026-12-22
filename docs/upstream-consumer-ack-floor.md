# nats-server v2.15.4 consumer ACK／floor 源码核对笔记

本笔记记录对上游 [`server/consumer.go`](https://raw.githubusercontent.com/nats-io/nats-server/v2.15.4/server/consumer.go) 的只读核对，用于后续 typed push `max_deliver` 对齐；不代表候选已实现全部上游规则。当前发布基线为 v0.86.0，S40–S78 是已验证的官方客户端范围（S76 typed push `ack_wait` 到期主动定时重投、S77 `max_deliver=1` 到期耗尽不重投、S78 delayed NAK 定时重投）。

## 普通 ACK／TERM

上游 `processAck` 分派空负载、`+ACK`、`+OK`、`+NXT`、`-NAK`、`+WPI`、`+TERM`。TERM 复用 ACK in-place 处理，然后发 terminated advisory。explicit ACK 在 `processAckMsgLocked` 中：

1. 必须能从 pending 找到 stream seq；
2. 使用 pending 保存的原始 `Sequence` 作为 consumer dseq；
3. 删除 pending 和 `rdc[sseq]`，移出 redelivery queue；
4. 调用 `moveAckFloor(dseq, sseq)`；
5. 达到 maxp 边界时 `signalNewMessages()`。

候选目前以 pending 的 first_consumer_seq 最小值和 stream seq 推导 floor；已有 S40–S78 子集通过，但这不等价于完整的上游连续推进算法，不能外推到任意删除顺序。S77 实测 `/jsz` 的参考 `ack_floor` 在 `max_deliver=1` 到期耗尽后、真实 ACK 前仍为 `0/0`，与候选一致；不能仅凭 Go `moveAckFloor` 源码推断监控投影会立即推进。

## moveAckFloor

上游规则：

- `len(pending)==0`：floor 设为 `o.dseq-1`、`o.sseq-1`；
- 否则只有 `dseq == o.adflr+1` 才可推进；
- 推进后若 `sseq < o.sseq`，调用 `nextPending(pending, sseq, o.sseq-1)`；找到下一条 pending 时，floor 设为该 pending 原始 `Sequence-1` 和对应前一个 stream seq；
- 不满足连续条件则保持原 floor。

候选后续不能只补“exhausted 特例”，需要考虑保存原始 delivery sequence、独立 cursor、nextPending 与 gap。

## NAK／max_deliver／Progress

- `processNak` 校验 dseq 位于 `(adflr, dseq]` 且 pending 存在；发送 NAK advisory。
- 带 delay 的 NAK 只调整 pending.Timestamp，并让 timer 重算；不立即增加 deliveries。
- 立即 NAK 加入 redelivery queue 并 `signalNewMessages()`；NAK 本身不直接耗尽消息。
- `hasMaxDeliveries` 用 `rdc[seq]+1 >= maxdc` 判断达到上限：发 advisory，maxp 满时 signal，删除 pending，`updateDelivered` 记录上限尝试，调用 `moveAckFloor(p.Sequence, seq)`，写回 `rdc[seq]=dc`。
- `progressUpdate(seq)` 更新 pending.Timestamp 并写入交付状态，不清 pending。

因此，候选当前“保留 pending 并标 exhausted，普通 ACK 时忽略 exhausted”的简化模型尚不足以声明 push `max_deliver` 1:1。

## 未验证场景与边界

曾实验的 typed push `max_deliver=1`（hello 立即 NAK，world 正常交付 ACK）变体未通过参考差分，已撤回且未进入正式计数；v0.86.0 的正式 S77 是**无立即 NAK**、两条待处理消息在 `ack_wait` 到期后耗尽的新场景，已通过。此前观察到的参考结果说明空闲到期耗尽、显式 NAK 达上限、TERM、普通 ACK 的 floor 迁移不能用同一简化公式推断，而应以参考监控事件为准。

下一步应先建立可验证的状态模型，再实现候选并恢复对应官方 async-nats 客户端差分；不能放宽 floor／ackpending 断言。持续 waiting 的 pull 后台推送、push delayed NAK 独立主动 timer 场景、push flow control／heartbeat／rate limit、queue 等仍未覆盖。
