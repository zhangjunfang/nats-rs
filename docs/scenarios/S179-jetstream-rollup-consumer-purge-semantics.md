# S179 JetStream Nats-Rollup 头与消费者 purge 语义

**范围**：v0.542.0。修复 S178 记录的既有差异：普通用户发布带 `Nats-Rollup: sub` 的消息时，候选用“移除旧消息 + `js_terminate_pending_for_removed_message`”代替上游的 `consumer.purge`，导致从未交付旧消息的 pull 消费者在 rollup 后报告 `delivered 0/0`、`ack_floor 0/0`，而参考为 `delivered 0/1`、`ack_floor 0/1`。本轮按上游顺序接入 S178 抽取的 `js_purge_stream_consumers`，并验证 `Nats-Rollup: all` 与 push 消费者场景。

- **上游依据**：`stream.go` `processJetStreamMsgWithBatch` 先 `StoreMsg` 新消息，然后若 `allowRollupPurge`（`AllowRollup && !DenyPurge`）调用 `processJetStreamMsgWithRollup(subject, rollupSub, rollupAll, hdr, 1)`：`rollupSub` 时 `purgeLocked(&JSApiStreamPurgeRequest{Subject: subject, Keep: 1})`（`store.PurgeEx(subject, 0, Keep=1)` 删除该 subject 旧消息、保留刚存储的新消息），随后对消费者计算 `doPurge`/`isWider`/`start` 并调用 `o.purge(start, lseq, isWider)`（`consumer.purge`：`sseq = max(sseq, start)`、`asflr = max(asflr, start-1)`、pending `seq <= asflr` 移除并推进 `adflr`、`isWider` 且消息不存在时显式 ack 移除、pending 空时 `adflr, asflr = dseq-1, sseq-1`；`ConsumerInfo.Delivered.Stream = o.sseq-1`）。`rollupAll` 时 `purgeLocked(&JSApiStreamPurgeRequest{Keep: 1})` 仅保留新消息，消费者 `purge(start = state.FirstSeq)`。`Nats-Rollup` 值按 `getRollup` 小写比较 `sub`/`all`，非法值 10111。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：`js_store_message` 的 rollup sub 分支改为记录 `rollup_sub_purge = true`，仅移除同 subject 的旧消息（不再手工调用 `js_terminate_pending_for_removed_message`）；在插入新消息、执行 limits、更新 `last_seq/last_ts/first_seq/first_ts` 与 dedup 之后，调用 `js_purge_stream_consumers(stream, subject)`。该顺序等价上游“存入新消息 → rollup sub keep=1 purge → `consumer.purge`”，并让 helper 以已含新消息的流状态计算 `start` 与 `filtered_first`。rollup all 分支保持既有 `clear + js_purge_all_consumers(stream, last_seq+1)` 后存新消息（本轮差分确认与参考一致）。
- **结果**：rollup sub 后、从未交付旧消息的 pull 消费者：`delivered 0/1`、`ack_floor 0/1`、`num_pending 1`（仅新消息）；拉取新消息并 ACK 后 `delivered 1/2`、`ack_floor 1/2`。push 消费者先交付旧消息再交付 rollup 新消息：`delivered 2/2`、`ack_floor 1/1`、`num_ack_pending 1`。rollup all 后 pull 消费者：`delivered 0/2`、`ack_floor 0/2`、`num_pending 1`；拉取并 ACK 后 `delivered 1/3`、`ack_floor 1/3`。

## 1. 业务流程图

```mermaid
flowchart LR
    A["发布带 Nats-Rollup: sub 的新消息"] --> B["新消息入库（seq N）"]
    B --> C["按 subject 保留最新一条：删除更早同 subject 消息"]
    C --> D["consumer.purge：next_seq→新消息序号，asflr→新序号-1，清理 pending"]
    D --> E["未交付旧消息的消费者：delivered 0/(N-1)、ack_floor 0/(N-1)、num_pending 1（新消息）"]
    E --> F["拉取/交付新消息并 ACK → delivered 1/N、ack_floor 1/N"]
    G["Nats-Rollup: all"] --> H["仅保留新消息；consumer.purge(start=流 first_seq) → delivered 0/(N-1)、ack_floor 0/(N-1)"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_store_message（headers 含 Nats-Rollup: sub）"] --> B["rollup_sub_purge=true；移除同 subject 旧消息（不手工 terminate pending）"]
    B --> C["插入新消息（seq=next_seq）并更新 last_seq/first_seq"]
    C --> D{"rollup_sub_purge？"}
    D -- "是" --> E["js_purge_stream_consumers(stream, subject)：next_seq/delivered_stream_seq/ack_floor_stream_seq/pending"]
    D -- "否" --> F["结束"]
    E --> G["返回 JsStoreOutcome；调用方发 PubAck 并通知消费者"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["发布 s179a.one/v1（seq1）"] --> Q["stream：messages=1 first=1 last=1；pull C179A：delivered 0/0、ack_floor 0/0、num_pending 1"]
    Q --> R["发布 s179a.one/v2（Nats-Rollup: sub，seq2）"]
    R --> S["stream：messages=1 first=2 last=2；C179A：delivered 0/1、ack_floor 0/1、num_pending 1（v2）"]
    S --> T["拉取 v2 并 ACK：delivered 1/2、ack_floor 1/2、num_pending 0"]
    U["rollup all：发布 v3（seq3）"] --> V["stream：messages=1 first=3 last=3；C179C：delivered 0/2、ack_floor 0/2、num_pending 1（v3）"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant S as stream/memStore
    participant K as consumer
    C->>N: PUB s179a.one/v2（Nats-Rollup: sub）
    N->>S: StoreMsg seq2
    N->>S: processJetStreamMsgWithRollup(subject, rollupSub, keep=1) → purgeLocked（删除 seq1，保留 seq2）
    S->>K: consumer.purge(start=2, lseq=2, isWider)：sseq→2、asflr→1、pending 清理；pending 空则 adflr=dseq-1、asflr=1
    N-->>C: PubAck seq2；INFO delivered 0/1、ack_floor 0/1、num_pending 1
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant M as js_store_message
    participant K as consumer
    participant H as js_purge_stream_consumers
    C->>M: PUB s179a.one/v2（Nats-Rollup: sub）
    M->>M: rollup_sub_purge=true；移除 seq1；插入 seq2；更新 first_seq/last_seq
    M->>H: js_purge_stream_consumers(stream, "s179a.one")
    H->>K: next_seq=max(1,2)=2、delivered_stream_seq=max(0,1)=1、ack_floor_stream_seq=max(0,1)=1
    H->>K: 清理 pending≤floor；pending 空 → adflr=delivered_consumer_seq=0、asflr=start-1=1
    M-->>C: JsStoreOutcome → PubAck seq2
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| rollup sub 存储/清除顺序 | 先 `StoreMsg` 新消息，后 `purgeLocked(subject, keep=1)` 删除旧同 subject 消息 | 先移除旧同 subject 消息、插入新消息（保持既有 limits/discard 决策），随后以已含新消息的流状态执行 consumer purge |
| rollup sub 消费者 | `o.purge(start=新消息序号, lseq, isWider)`：`o.sseq→start`、`asflr→start-1`、pending 清理、pending 空→`adflr=dseq-1` | `js_purge_stream_consumers(stream, subject)`（S178 helper） |
| rollup all | 先 StoreMsg，后 `purgeLocked(no subject, keep=1)` → `consumer.purge(start=state.FirstSeq)` | 既有 `clear + js_purge_all_consumers(new_first_seq=last_seq+1)` 后存新消息（本轮差分一致） |
| delivered 投影 | `Delivered.Stream = o.sseq-1` | `delivered_stream_seq` |
| rollup 头值 | `getRollup` 小写比较 `sub`/`all` | `js_rollup_value` 小写 |
| rollup 头无效/未允许 | 10111 rollup not permitted / rollup value invalid（既有） | 既有（本轮不重复探针） |

## 7. 验证

官方 async-nats 客户端（1 个 normalized event，raw CREATE、raw CONSUMER.CREATE、`client.request` 发布带 `Nats-Rollup` 头）：

- **A（S179A，rollup sub + 从未交付的 pull 消费者）**：memory stream subjects `s179a.>`、`allow_rollup_hdrs=true`；durable pull `C179A`（deliver all、ack explicit）；
  - 发布 `s179a.one/v1` → PubAck seq1；INFO `delivered 0/0`、`ack_floor 0/0`、`num_pending 1`。
  - 发布 `s179a.one/v2`（`Nats-Rollup: sub`）→ PubAck seq2；STREAM.INFO messages=1、first=2、last=2；**CONSUMER.INFO delivered 0/1、ack_floor 0/1**、`num_pending 1`（修复前为 0/0、0/0）。
  - `MSG.NEXT batch=1 no_wait` 拉取到 `s179a.one/v2`（无 marker 头、reply 存在）；ACK 后 INFO `delivered 1/2`、`ack_floor 1/2`、`num_pending 0`。
- **B（S179B，rollup sub + push 消费者）**：memory stream subjects `s179b.>`、`allow_rollup_hdrs=true`；durable push `C179B`（deliver_subject `s179deliver`、deliver all、ack explicit）；
  - 发布 `s179b.one/p1` → 首次交付 `p1`；INFO `delivered 1/1`、`ack_floor 0/0`、`num_ack_pending 1`。
  - 发布 `s179b.one/p2`（`Nats-Rollup: sub`）→ push 收到 `p2`；STREAM.INFO messages=1、first=2、last=2；INFO `delivered 2/2`、`ack_floor 1/1`、`num_ack_pending 1`、`num_pending 0`。
- **C（S179C，rollup all 对照）**：memory stream subjects `s179c.>`、`allow_rollup_hdrs=true`；durable pull `C179C`（deliver all、ack explicit）；
  - 发布 `s179c.one/v1`（seq1）、`s179c.two/v2`（seq2）；INFO `delivered 0/0`、`ack_floor 0/0`、`num_pending 2`。
  - 发布 `s179c.three/v3`（`Nats-Rollup: all`）→ PubAck seq3；STREAM.INFO messages=1、first=3、last=3；CONSUMER.INFO `delivered 0/2`、`ack_floor 0/2`、`num_pending 1`。
  - 拉取 `s179c.three/v3` 并 ACK 后 INFO `delivered 1/3`、`ack_floor 1/3`、`num_pending 0`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致；修复前仅 A 的 `a_consumer_after_rollup` 不同（候选 0/0、0/0，参考 0/1、0/1），B/C 已一致。
- **托管CI核验**：v0.542.0 原生 Windows `main` run 52971508100、标签 `v0.542.0` run 52971517969 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S179 及全部 587 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、memory stream、raw CREATE、raw CONSUMER.CREATE 的 durable pull/push 消费者（deliver all、ack explicit、无 filter）、官方 async-nats `client.request` 发布带 `Nats-Rollup` 头；验证了 rollup sub 的 pull/push 消费者（游标、delivered、ack floor、pending）与 rollup all 的 pull 消费者。
- 未验证/未实现：同一 subject 多于两条消息的 rollup、多个 subject 交错与 rollup 顺序；`Nats-Rollup` 大小写/空白变体与非法值的再次差分（既有 S99/S100 覆盖，js_rollup_value 小写）；rollup 与 max_msgs/max_bytes/max_msgs_per_subject/discard new 同时触发时的消费者状态；带 filter 消费者的 equal/subset/wider purge 分支；ack-none/workqueue/interest/headers_only 消费者；redelivery/ack_wait/NAK；rollup 与 TTL/删除标记组合；`STREAM.UPDATE` 切换 `allow_rollup_hdrs`；file 存储、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者。
- 未覆盖 S178/S177/S176/S175/S174/S173/S172/S171/S170/S169/S168/S167/S166/S165/S164/S163/S162/S161/S160/S159/S158/S157/S156/S155/S154/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
