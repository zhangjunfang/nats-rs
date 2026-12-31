# S178 JetStream 删除标记的消费者语义与同 subject 分批到期

**范围**：v0.541.0。补齐 S177 删除标记的消费者语义并验证边界：消息到期/删除标记写入（`Nats-Rollup: sub`）时消费者游标与 ack floor 的推进（上游 `consumer.purge`）；同一 subject 多条消息分批到期时只有最后一条生成删除标记；`KV-Operation: PURGE` 消息按上游 `isSubjectDeleteMarker` 视为删除标记、到期仅删除不再生成新标记。

- **上游依据**：删除标记经 sourced `processJetStreamMsg` 存储后，`processJetStreamMsgWithRollup(subject, rollupSub, ..., keep=1)` 调用 `purgeLocked(&JSApiStreamPurgeRequest{Subject: subject, Keep: 1})`；`purgeLocked` 对每个消费者判定 `doPurge`/`isWider` 与 `start`（过滤 purged subject 后剩余的首序号；wider 消费者取流 `state.FirstSeq`）并调用 `o.purge(start, lseq, isWider)`。`consumer.purge`（`consumer.go`）：`if o.sseq < sseq { o.sseq = sseq }`、`if o.asflr < sseq { o.asflr = sseq-1 }`；遍历 pending，`seq <= asflr` 的条目移除并推进 `adflr`（`p.Sequence > adflr`），`isWider` 且消息已不存在时按显式 ack 移除；`pending` 为空时 `adflr, asflr = o.dseq-1, o.sseq-1`。`ConsumerInfo.Delivered.Stream = o.sseq-1`（`sseq` 为下一条交付的流序号），因此从未交付过消息的消费者在旧消息被清除后报告 `Delivered 0/1`、`AckFloor 0/1` 且 `NumPending=1`（只剩 marker）。
- **候选缺陷与修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：S177 的 `js_expire_stream` 在插入 marker 时只移除到期消息并 `js_terminate_pending_for_removed_message`，没有执行 `consumer.purge` 的游标/ack floor 推进。修复：
  - 将原 `STREAM.PURGE` 处理器内联的 `stream.purgeLocked -> consumer.purge` 等价逻辑抽取为 `js_purge_stream_consumers(stream, purge_subject)`（含 `filtered_first`、`is_wider`、`start`、`next_seq/delivered_stream_seq/ack_floor_stream_seq` 推进、pending 清理与 `ack_last_active`），`STREAM.PURGE` 处理器改为调用该 helper（行为不变）。
  - `js_expire_stream` 插入 marker 后先重算 `first_seq/first_ts`，再调用 `js_purge_stream_consumers(stream, &removed.subject)`，等价于上游“存储 marker → rollup sub 清除更早同 subject 消息（保留新 marker）→ `consumer.purge`”。
  - 修复后：从未交付旧消息的 pull 消费者报告 `delivered 0/1`、`ack_floor 0/1`（`next_seq` 推进到剩余首序号，`delivered_stream_seq = next_seq-1`）；已交付旧消息的 push 消费者在 purge 后 `ack_floor 1/1`，再交付 marker 后 `delivered 2/2`、`ack_floor 1/1`。
- **同 subject 分批到期**：到期序列升序处理；第一条到期时流内仍有同 subject 的第二条消息 → 仅删除、不生成 marker；最后一条到期才生成 marker（仍只插入一个）。
- **KV-Operation marker**：`js_is_subject_delete_marker` 将 `Nats-Marker-Reason` 非空或 `KV-Operation: PURGE` 判为 marker；这类消息到期时仅删除，不生成新 marker。

## 1. 业务流程图

```mermaid
flowchart LR
    A["删除标记插入（Nats-Rollup: sub、同 subject、空 payload）"] --> B["保留新 marker，按 subject 清除更早消息（keep=1）"]
    B --> C["consumer.purge：next_seq 推进到剩余首序号；asflr≥start-1；清理 pending≤asflr；pending 空则 adflr=dseq-1"]
    C --> D["pull 消费者未交付旧消息：delivered 0/1、ack_floor 0/1、num_pending 1（marker）"]
    C --> E["push 消费者已交付旧消息：ack_floor 1/1；marker 交付后 delivered 2/2"]
    F["同 subject 两条消息分批到期"] --> G["第一条到期时仍有后续消息 → 仅删除，无 marker"]
    G --> H["最后一条到期 → 生成 marker"]
    I["KV-Operation: PURGE 消息"] --> J["视为 marker：到期仅删除，不再生成 marker"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_expire_stream：到期消息"] --> B["移除消息并终止 pending"]
    B --> C{"是 marker？"}
    C -- "是" --> D["仅删除，无新 marker"]
    C -- "否" --> E{"无同 subject 其他消息？"}
    E -- "否" --> F["仅删除（非最后一条）"]
    E -- "是" --> G["插入 marker；重算 first_seq；js_purge_stream_consumers(subject)"]
    G --> H["consumer.next_seq=max(start)、delivered_stream_seq=max(next_seq-1)、ack_floor_stream_seq=max(start-1)"]
    H --> I["pending ≤ ack_floor 移除；pending 空 → adflr=delivered_consumer_seq、asflr=start-1"]
    G --> J["返回 subject → js_push_new_messages"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["stream 消息 seq1（TTL 到期）"] --> Q["marker seq2 插入；seq1 被 rollup sub 清除"]
    Q --> R["消费者状态：next_seq→2；delivered_stream_seq→1；ack_floor.stream_seq→1"]
    Q --> S["pull C178A：num_pending=1、num_ack_pending=0、delivered 0/1、ack_floor 0/1"]
    S --> T["拉取 marker：同 subject、payload 空、Nats-TTL=2s、Nats-Marker-Reason=MaxAge、Nats-Rollup=sub、reply 存在"]
    T --> U["ACK 后 delivered 1/2、ack_floor 1/2、num_pending 0"]
    Q --> V["push C178B：先交付原消息 1/1，再交付 marker 2/2；ack_floor 1/1"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant S as memStore
    participant K as consumer（pull/push）
    C->>N: HPUB s178a.one（Nats-TTL: 1s）
    N->>N: TTL 钳制为 2；StoreMsg seq1
    C->>N: CONSUMER.CREATE（若尚未创建）
    N->>S: 到期：pmsgcb 处理 sourced marker（Nats-Rollup: sub）
    N->>S: StoreMsg marker seq2；processJetStreamMsgWithRollup(subject, keep=1) → purgeLocked
    S->>K: consumer.purge(start=2, lseq=2, isWider)：sseq→2、asflr→1、pending 清理
    N-->>C: push 交付 marker 或 pull 拉取 marker；INFO delivered/ack_floor 如上
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant T as State
    participant E as js_expire_stream
    participant U as js_purge_stream_consumers
    participant K as consumer
    C->>T: HPUB s178a.one（Nats-TTL: 1s）
    T->>T: TTL 钳制；js_store_message seq1
    T->>E: 到期扫描
    E->>E: 移除 seq1；插入 marker seq2（Nats-Marker-Reason=MaxAge、Nats-TTL=2s、Nats-Rollup=sub）
    E->>E: 重算 first_seq=2
    E->>U: js_purge_stream_consumers(stream, "s178a.one")
    U->>K: next_seq=max(start)=2、delivered_stream_seq=max(next_seq-1)=1、ack_floor_stream_seq=max(start-1)=1
    U->>K: 清理 pending ≤ floor；pending 空 → adflr=delivered_consumer_seq、asflr=start-1
    E-->>T: marker subject → js_push_new_messages
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| marker rollup purge | marker 存储后 `processJetStreamMsgWithRollup(subject, rollupSub, keep=1)` → `purgeLocked` → `o.purge(start, lseq, isWider)` | `js_expire_stream` 插入 marker 后重算 `first_seq` 并调用 `js_purge_stream_consumers(subject)` |
| 消费者游标 | `o.sseq = max(o.sseq, start)` | `next_seq = max(next_seq, start)` |
| delivered 投影 | `Delivered.Stream = o.sseq-1` | `delivered_stream_seq = max(delivered_stream_seq, next_seq-1)` |
| ack floor | `asflr = max(asflr, start-1)`；`pending ≤ asflr` 清理并推进 `adflr`；pending 空则 `adflr=dseq-1`、`asflr=start-1` | helper 同 |
| STREAM.PURGE | `purgeLocked` → `consumer.purge` | 处理器改为调用同一 helper（行为保持不变） |
| 同 subject 多条到期 | 只有仍存在的最后一条才生成 marker | 仅当流内无同 subject 其他消息时生成 |
| `KV-Operation: PURGE` | `isSubjectDeleteMarker` 判据：到期仅删除 | `js_is_subject_delete_marker` 同判据 |
| marker 交付消费者 | sourced 存储后正常信号/交付 | marker 插入后 `js_push_new_messages`；pull 由既有服务/拉取逻辑交付 |

## 7. 验证

官方 async-nats 客户端（1 个 normalized event，raw CREATE、`s173_consumer_create` 创建消费者、STREAM.INFO/CONSUMER.INFO 轮询）：

- **A（S178A，pull 消费者）**：memory stream subjects `s178a.>`、`allow_msg_ttl=true`、`allow_rollup_hdrs=true`、`subject_delete_marker_ttl=2000000000`；durable pull `C178A`（deliver_policy all、ack_policy explicit）；
  - 发布 `s178a.one/v1`（`Nats-TTL: 1s`）后 INFO：`delivered 0/0`、`ack_floor 0/0`、`num_pending 1`、`num_ack_pending 0`、`max_ack_pending=1000`。
  - 等待 marker（流 messages=1、first=2、last=2）后 INFO：**`delivered 0/1`、`ack_floor 0/1`**、`num_pending 1`、`num_ack_pending 0`（候选修复前为 0/0 与 0/0）；随后 `MSG.NEXT batch=1 no_wait` 拉取到 marker：subject `s178a.one`、payload 空、reply 存在、`Nats-TTL="2s"`、`Nats-Marker-Reason="MaxAge"`、`Nats-Rollup="sub"`；ACK 后 INFO：`delivered 1/2`、`ack_floor 1/2`、`num_pending 0`、`num_ack_pending 0`。
- **B（S178B，push 消费者）**：memory stream subjects `s178b.>`、同样 SDM 配置；durable push `C178B`（deliver_subject `s178deliver`、deliver_policy all、ack explicit），先订阅 `s178deliver`；
  - 发布 `s178b.one/p1`（`Nats-TTL: 1s`）→ 首次交付 subject `s178b.one`、payload `p1`、reply 存在、无 marker 头；INFO `delivered 1/1`、`ack_floor 0/0`、`num_ack_pending 1`、`num_pending 0`。
  - marker 写入后 push 收到第二条：subject `s178b.one`、payload 空、reply 存在、`Nats-TTL="2s"`、`Nats-Marker-Reason="MaxAge"`、`Nats-Rollup="sub"`；INFO `delivered 2/2`、`ack_floor 1/1`、`num_ack_pending 1`、`num_pending 0`。
- **C（S178C，同 subject 两条消息分批到期）**：SDM 2s；发布 `s178c.one/m1`（`Nats-TTL: 2s`）与 `s178c.one/m2`（`Nats-TTL: 4s`）；
  - m1 到期后流 messages=1、first=2、last=2；`get_raw_message(2)` 仍为 m2（payload `m2`、`Nats-TTL="4s"`），未生成 marker。
  - m2 到期后 marker seq3（流 messages=1、first=3、last=3）：`get_raw_message(3)` subject `s178c.one`、payload 空、`Nats-TTL="2s"`、`Nats-Marker-Reason="MaxAge"`、`Nats-Rollup="sub"`；最终 messages=0、first=4、last=3。
- **D（S178D，`KV-Operation: PURGE` marker）**：SDM 2s；发布 `s178d.one/tomb`（`Nats-TTL: 2s`、`KV-Operation: PURGE`）→ `get_raw_message(1)` payload `tomb`；到期后流 messages=0、first=2、last=1（仅删除，不生成新 marker）。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致；修复前仅 A 的 `a_consumer_marker_pending` 不同（候选 `delivered 0/0`、`ack_floor 0/0`，参考 `delivered 0/1`、`ack_floor 0/1`）。
- **托管CI核验**：v0.541.0 原生 Windows `main` run 52965714990、标签 `v0.541.0` run 52965724001 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S178 及全部 586 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats 核心订阅与 request、raw CONSUMER.CREATE 的 durable pull/push 消费者（deliver all、ack explicit、无 filter）、typed `get_raw_message`、STREAM.INFO/CONSUMER.INFO 轮询；验证了 marker 交付与 pending/ack floor（A）、push marker 交付（B）、同 subject 两条消息分批到期（C）、`KV-Operation: PURGE` marker 判据（D）。
- 未验证/未实现：带 filter 的消费者在 filtered purge 下的 equal/subset 与 wider 分支（helper 逻辑与上游一致，但本轮仅无 filter 消费者探针）；ack-none/workqueue/interest/headers_only 消费者与 marker；marker 的 redelivery/ack_wait/NAK/@deliver；多个消费者混合与 consumer priority/rate limit；push 消费者对 marker ACK 后的状态；同一 subject 两条消息同时到期（仅验证错开到期的先后顺序）；marker 到期时有消费者的状态变化；带消费者的 `KV-Operation: PURGE`；普通用户发布的 `Nats-Rollup: sub`（非 marker）的消费者游标语义（本轮仅 marker 路径调用 helper，`js_store_message` 的 rollup 分支未改，仍是既有终态清理）；`STREAM.UPDATE` 切换 SDM TTL；file 存储/重启恢复/versioning/mirror/source、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者。
- 未覆盖 S177/S176/S175/S174/S173/S172/S171/S170/S169/S168/S167/S166/S165/S164/S163/S162/S161/S160/S159/S158/S157/S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
