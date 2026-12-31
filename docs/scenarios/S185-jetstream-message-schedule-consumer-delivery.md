# S185 JetStream 消息调度触发、消费者交付与 Purge 状态

**范围**：v0.548.0。本轮不新增生产代码，新增官方 async-nats 差分验证 S180–S184 调度触发路径与现有 `js_purge_stream_consumers`、`js_push_new_messages`、pull waiter service 的集成语义：schedule 消息被 durable pull/push 消费者拉取或交付后，目标消息入库时 `Nats-Schedule-Next: purge` 清除调度 subject，消费者的 `delivered`、`ack_floor`、`num_pending`、`num_ack_pending` 与目标交付保持与 nats-server v2.15.4 一致；覆盖未拉取、已交付未 ACK、filter 仅匹配调度 subject、ack_policy=none 与 max_ack_pending=1 的 push 场景。

- **上游依据**：`stream.go processJetStreamMsgWithRollup` 在目标消息存储后，对 `Nats-Schedule-Next: purge` 的 `Nats-Scheduler` subject 调用 `purgeLocked(&JSApiStreamPurgeRequest{Subject: scheduler}, false)`；`purgeLocked` 对每个消费者计算 `doPurge`/`isWider`/`start`（无 filter 视为 wider、start=流 first_seq；filter 相等/子集时 non-wider、start=filtered_first；无剩余匹配时 `start = lseq+1`），随后 `consumer.purge(start, lseq, isWider)`：`o.sseq=max(o.sseq,start)`、`o.asflr=max(o.asflr,start-1)`、pending `seq <= asflr` 移除并推进 `adflr`、pending 空时 `adflr=o.dseq`、`asflr=start-1`；`ConsumerInfo.Delivered.Stream = o.sseq-1`、`AckFloor.Stream = o.asflr`。`ack_policy=none` 无 pending，但交付后 `dseq`/`adflr`/`asflr` 仍按交付值报告；`max_ack_pending` 按未 ACK pending 数限制 push 交付。`processJetStreamMsgWithBatch` 存储目标后向消费者信号队列投递目标，pull waiter 由等待请求服务路径交付。
- **候选现状**：S178/S179 已把 `STREAM.PURGE` 与 rollup sub 的 `consumer.purge` 等价逻辑抽取为 `js_purge_stream_consumers(stream, purge_subject)`；`js_store_message` 的 `Nats-Schedule-Next: purge` 分支在目标入库、首尾序号更新后调用该 helper，之后 `js_fire_due_schedules` 调用 `js_push_new_messages` 推送 push 消费者；后台 tick 在触发后执行 `js_service_pull_waiters_for_stream`。S185 未改动生产代码。
- **结果**：S185A 无 filter durable pull 从未拉取调度消息，到期后流 messages=1/first=2/last=2，消费者 delivered 0/1、ack_floor 0/1、num_pending 1；拉取目标 seq2（subject `s185a.work`、payload `job`、reply 存在）并 ACK 后 delivered 1/2、ack_floor 1/2、num_pending 0。S185B 无 filter durable push 先收到调度消息 `s185b.jobs`（reply 存在、Nats-Schedule 头存在），到期后再收到目标 `s185b.work`（Nats-Scheduler `s185b.jobs`、无 Nats-Schedule），INFO delivered 2/2、ack_floor 1/1、num_pending 0、num_ack_pending 1；调度消息 pending 被 purge 清理并推进 floor。S185C filter_subjects=["s185c.jobs"] 的 durable pull 已拉取调度消息（含 Nats-Rollup sub）且未 ACK：到期前 delivered 1/1、ack_floor 0/0、num_ack_pending 1；到期后 delivered 1/2、ack_floor 1/2、num_ack_pending 0，目标 `s185c.work` 不匹配 filter 但仍被 purge 的消费者投影推进。S185D ack_policy=none pull 到期前 delivered 0/0、ack_floor 0/0、num_pending 1；到期后 0/1、0/1、pending 1；拉取目标后 delivered 1/2、ack_floor 1/2、pending 0、无 max_ack_pending。S185E max_ack_pending=1 push 先交付调度消息占用唯一槽位，purge 释放槽位后仍交付目标，INFO delivered 2/2、ack_floor 1/1、num_ack_pending 1、max_ack_pending=1。

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 durable pull/push 消费者（deliver all）"] --> B["发布带 @at 的调度消息 seq1（可被 pull 拉取/被 push 交付）"]
    B --> C["到期：存储目标 seq2（Nats-Schedule-Next: purge 指向调度 subject）"]
    C --> D["purgeLocked(Subject=调度 subject) → consumer.purge(start,lseq,isWider)"]
    D --> E["清理 pending≤floor、推进 delivered/ack_floor；无 filter 为 wider、filter 相等/子集为 non-wider"]
    E --> F["push 消费信号交付目标；pull waiter 由 tick 服务；目标 seq2 可拉取"]
    F --> G["INFO 报告 delivered/ack_floor/num_pending/num_ack_pending；ACK 后 floor 推进"]
    H["ack_policy=none"] --> E
    I["filter 仅匹配调度 subject"] --> E
    J["max_ack_pending=1、调度消息未 ACK"] --> E
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_fire_due_schedules 到期"] --> B["js_store_message(target, Nats-Schedule-Next=purge, Nats-Scheduler=调度 subject)"]
    B --> C["移除 subject==scheduler 的旧消息；重算 first_seq/first_ts/last_ts"]
    C --> D["js_purge_stream_consumers(stream, scheduler)"]
    D --> E{"consumer.filter_subjects 为空？"}
    E -- "是" --> F["wider=true；start=first_seq"]
    E -- "否" --> G{"filter 覆盖 purge subject？"}
    G -- "全部/子集" --> H["non-wider=true；start=filtered_first（无剩余=0→lseq+1）"]
    G -- "部分" --> F
    G -- "不匹配" --> I["doPurge=false；该消费者不变"]
    F --> J["next_seq/delivered_stream_seq/ack_floor_stream_seq/pending 推进"]
    H --> J
    J --> K["js_push_new_messages 推送目标；后台 tick 服务 pull waiters"]
    K --> L["CONSUMER.INFO 投影与目标交付"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["S185A：调度 seq1 → 目标 seq2（s185a.work/job）；无filter pull C185A"] --> B["到期前 delivered0/0、floor0/0、pending1；到期后 delivered0/1、floor0/1、pending1"]
    B --> C["拉取 seq2 并 ACK → delivered1/2、floor1/2、pending0"]
    D["S185B：无filter push C185B"] --> E["先交付 s185b.jobs（有 Nats-Schedule）；到期后交付 s185b.work（Nats-Scheduler）"]
    E --> F["INFO delivered2/2、floor1/1、pending0、ack_pending1"]
    G["S185C：filter=s185c.jobs 的 pull C185C"] --> H["先拉取 seq1 未 ACK：delivered1/1、floor0/0、ack_pending1"]
    H --> I["到期 purge 后：delivered1/2、floor1/2、ack_pending0（目标不匹配 filter）"]
    J["S185D：ack_policy=none pull C185D"] --> K["到期前 0/0、pending1；到期后 0/1、pending1；拉取目标后 1/2、pending0"]
    L["S185E：max_ack_pending=1 push C185E"] --> M["先交付调度消息占用槽位；purge 后交付目标；INFO delivered2/2、floor1/1、ack_pending1"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant S as stream/memStore
    participant K as consumer
    participant P as push/pull waiters
    C->>N: 创建 durable push/pull 消费者（deliver all）
    C->>N: PUB s185b.jobs（@at T、target s185b.work）
    N->>S: StoreMsg seq1；向消费者信号队列投递 seq1
    S->>K: 交付 schedule seq1（pending）
    C->>N: 发布后续目标相关操作（无权限时仍受哈希/权限约束）
    N->>S: 到期 StoreMsg 目标 seq2；processJetStreamMsgWithRollup
    N->>S: purgeLocked(Subject=s185b.jobs) 删除 seq1
    S->>K: consumer.purge(start=first_seq=2,lseq=2,isWider=true)：asflr→1、pending seq1 清理、adflr→1
    S->>P: 目标 seq2 信号；push 交付或 pull waiter 唤醒
    C->>N: CONSUMER.INFO
    N-->>C: delivered 2/2、ack_floor 1/1、pending0、ack_pending1（S185E max_ack_pending=1 同样交付）
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant F as js_fire_due_schedules
    participant M as js_store_message
    participant H as js_purge_stream_consumers
    participant K as consumer
    participant T as 后台 tick / pull waiter service
    C->>M: 发布 schedule seq1（@at T）
    M->>K: js_push_new_messages 交付 schedule（push）；pull 可取
    T->>F: 到期 10ms tick
    F->>M: js_store_message(target, Next=purge, Scheduler=s185b.jobs)
    M->>M: 移除调度 subject seq1；重算 first_seq/first_ts/last_ts
    M->>H: js_purge_stream_consumers(stream, s185b.jobs)
    H->>K: next_seq/delivered_stream_seq/ack_floor_stream_seq/pending 推进；无 filter wider、filter 相等 non-wider
    F->>K: js_push_new_messages 推送 target seq2
    T->>K: js_service_pull_waiters_for_stream 服务 pull waiters
    C->>K: CONSUMER.INFO
    K-->>C: delivered/ack_floor/pending/ack_pending 与参考一致
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| 调度目标清除 | 目标 StoreMsg 后 `Nats-Schedule-Next: purge` → `purgeLocked(Subject: scheduler)` | `js_store_message` 移除 scheduler subject 旧消息、重算首尾、调用 `js_purge_stream_consumers` |
| 无 filter 消费者 | `isWider`、`start=state.FirstSeq`、`o.sseq`/`asflr` 更新、pending 清理 | helper `filter_subjects.is_empty()` → `(true,true,first_seq)` |
| filter 相等/子集 | `doPurge`、`start=filtered_first`（无剩余时 `lseq+1`） | helper `filter_covers`/`all_subset` 分支 |
| pending 清理 | `seq <= asflr` 移除并推进 `adflr`；pending 空时 `adflr=dseq`、`asflr=start-1` | helper 相同循环与 `pending.is_empty` 收尾 |
| delivered 投影 | `Delivered.Stream=o.sseq-1`；`AckFloor.Stream=o.asflr` | `delivered_stream_seq`/`ack_floor_stream_seq` 与 `s173_consumer_info` 投影 |
| ack_policy=none | 无 pending；交付时 ack floor 随交付更新 | `js_consumer_next`/`js_push_deliver` ack_none 分支；S185D 验证 |
| max_ack_pending | push pending 数达到上限不交付；purge 释放槽位后可继续 | `js_push_deliver` 容量检查；S185E 验证 |
| 目标交付 | 存储后信号消费者；pull waiter 被服务 | `js_push_new_messages` + 后台 tick `js_service_pull_waiters_for_stream` |

## 7. 验证

官方 async-nats 0.53.0（1 个 normalized event，memory stream，raw CREATE，raw CONSUMER.CREATE，request 发布，typed `get_raw_message`/pull/ack，STREAM.INFO/CONSUMER.INFO 轮询）：

- **A（S185A，无 filter pull 未拉取）**：CREATE `S185A` allow true；durable pull `C185A` deliver all、ack explicit。发布 `s185a.jobs` 调度 `@at T+2s`、target `s185a.work`、payload `job` → seq1。到期前 INFO delivered 0/0、ack_floor 0/0、num_pending 1；到期后 STREAM.INFO messages=1/first=2/last=2，INFO **delivered 0/1、ack_floor 0/1、num_pending 1、num_ack_pending 0**；`MSG.NEXT batch=1 no_wait` 拉到 seq2 subject `s185a.work`、payload `job`、reply 存在；ACK 后 **delivered 1/2、ack_floor 1/2、num_pending 0**。
- **B（S185B，无 filter push 已交付未 ACK）**：CREATE `S185B` allow true；订阅 `s185deliver` 并创建 durable push `C185B`（deliver_subject `s185deliver`、deliver all、ack explicit）。发布 `s185b.jobs` 调度 → seq1；首次交付 subject `s185b.jobs`、payload `job`、reply 存在、**Nats-Schedule 头存在**。到期后 STREAM.INFO messages=1/first=2/last=2；第二次交付 subject `s185b.work`、payload `job`、reply 存在、`Nats-Scheduler: s185b.jobs`、无 Nats-Schedule；INFO **delivered 2/2、ack_floor 1/1、num_pending 0、num_ack_pending 1**（调度 pending 被清除，目标 pending 保留）。
- **C（S185C，filter 仅匹配调度 subject 的 pull 已拉取未 ACK）**：CREATE `S185C` allow true；durable pull `C185C` filter_subjects `["s185c.jobs"]`、deliver all、ack explicit。发布 `s185c.jobs` 调度（target `s185c.work`）→ seq1；拉取 seq1（subject `s185c.jobs`、payload `job`、reply 存在、Nats-Rollup `sub`）不 ACK，INFO 到期前 **delivered 1/1、ack_floor 0/0、num_pending 0、num_ack_pending 1**。到期后 STREAM.INFO messages=1/first=2/last=2；INFO **delivered 1/2、ack_floor 1/2、num_pending 0、num_ack_pending 0**（purge 的 consumer.purge 投影推进，目标 subject 不匹配 filter）。
- **D（S185D，ack_policy=none pull）**：CREATE `S185D` allow true；durable pull `C185D` deliver all、ack none。发布 `s185d.jobs` 调度（target `s185d.work`）→ seq1；到期前 **delivered 0/0、ack_floor 0/0、num_pending 1**；到期后 **delivered 0/1、ack_floor 0/1、num_pending 1**；拉取 seq2 subject `s185d.work`、payload `job`、reply 存在；INFO **delivered 1/2、ack_floor 1/2、num_pending 0、num_ack_pending 0**，无 max_ack_pending。
- **E（S185E，max_ack_pending=1 push）**：CREATE `S185E` allow true；订阅 `s185edeliver` 并创建 durable push `C185E`（deliver_subject `s185edeliver`、deliver all、ack explicit、max_ack_pending 1）。发布 `s185e.jobs` 调度（target `s185e.work`）→ seq1；首次交付 schedule（Nats-Schedule 头存在，未 ACK，占用唯一槽位）；到期后第二次交付 target `s185e.work`（Nats-Scheduler `s185e.jobs`、无 Nats-Schedule）；INFO **delivered 2/2、ack_floor 1/1、num_pending 0、num_ack_pending 1、max_ack_pending=1**。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部字段一致；**本轮未修改生产代码**，证明 S178/S179 helper 与调度触发/推送/拉取集成在以上场景已对齐。
- **托管CI核验**：v0.548.0 原生 Windows `main` run 53016287565、标签 `v0.548.0` run 53016298859 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S185 及全部 594 项测试。

## 8. 边界

- 仅验证单机、单账户 `$G`、memory stream、raw CREATE、raw CONSUMER.CREATE、官方 async-nats request 发布、typed `get_raw_message`/pull/ACK、STREAM.INFO/CONSUMER.INFO 轮询；仅 `@at` 一次性调度、UTC。
- 仅覆盖 deliver_policy=all；未验证 last/new/last_per_subject、deliver_policy 组合、ephemeral consumer、deliver_group/queue、多个消费者混合、filter 目标-only/部分匹配/通配符 wider 分支、workqueue/interest/headers_only、flow_control、rate_limit、ack_wait/backoff/redelivery/NAK、max_deliver、max_ack_pending 大于 1、waiting pull request 的真实并发唤醒、消费者创建时已有调度消息的不同交付策略、服务端重启/恢复消费者与调度状态。
- 调度侧仍受 S180–S184 边界约束：仅单机 memory、无 cron 与 @every 在本 S185 组合验证（S185 只测 @at）、无 file/集群、无 source/TTL/rollup 与消费者组合、无目标被 TTL/PURGE/DELETE/limits/rollup 删除后的重复调度状态；候选仍以 10ms 全流扫描与最新目标消息推导替代上游时间轮。
- 未覆盖其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
