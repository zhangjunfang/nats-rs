# S223 JetStream STREAM.UPDATE 切到 interest 后的消费者 ACK floor 清理

**范围**：v0.586.0。上游 `updateWithAdvisory` 在 retention 从非 interest 切到 `interest` 且存在消费者时，不执行 S222 的无消费者 `Compact`，而是对每个 consumer 更新 retention 后调用 `checkStateForInterestStream(&ss)`。该方法按消费者的 ack floor、已投递/pending 状态与过滤器同步兴趣状态；对 interest retention，消费者 ACK floor 以内且匹配其 filter 的消息会被 `mset.ackMsg` 处理，从而从流中删除已满足兴趣条件的消息。候选此前只在后续 ACK 路径调用 `js_remove_interest_message_if_acked`，切换时未清理已 ACK/已满足条件的历史消息。

- **上游依据**：
  - `updateWithAdvisory` 的 retention 变化分支读取 `ss`，对 `cfg.Retention == InterestPolicy` 且 `len(toUpdate) == 0 && ss.Msgs > 0` 执行 S222 的 `store.Compact(ss.LastSeq + 1)`；否则对每个 consumer 更新 `retention`，若为 interest 则调用 `o.checkStateForInterestStream(&ss)`。
  - `checkStateForInterestStream`：以 `state`、`ss.FirstSeq` 与 `o.chkflr` 计算起始序列；`asflr = consumer.State.AckFloor.Stream`，若 consumer pending 非空且 `state.Delivered.Stream > asflr` 则 `dflr = state.Delivered.Stream`，否则 `dflr = asflr`；遍历至 `dflr`，匹配 consumer filters 的消息若 `seq <= asflr` 调用 `mset.ackMsg(o, seq)`；pending/未 ACK 消息不满足 ack floor，不会被当作已确认删除。
  - interest 语义下，消息需满足所有匹配该 subject 的消费者的已确认/兴趣条件才可从流中移除；`ackMsg` 根据消费者状态移除消息并修正流 FirstSeq/FirstTime。
  - 切换成功响应与后续 STREAM.INFO 的 state 应反映移除后的 messages、first_seq、last_seq；无 ACK 或存在未 ACK pending 的消息保持不变。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - 将原 `js_remove_interest_message_if_acked` 的 interest 清理逻辑抽取为 `js_prune_interest_messages(stream)`：遍历 stream.messages，对每个匹配 subject 的消费者，要求 `ack_floor_stream_seq >= seq` 或（`delivered_stream_seq >= seq` 且 pending 不含该 seq）均成立；全部匹配消费者满足时移除消息；随后按剩余消息重算 first_seq/first_ts，空则 first_seq=last_seq+1、first_ts=None。
  - 原 ACK 路径继续调用 `js_prune_interest_messages`，语义不变。
  - UPDATE 在 S222 逻辑中：若 `compact_interest_messages` 为真执行无消费者清空；否则若 `retention_changed_to_interest` 为真调用 `js_prune_interest_messages(stream)`。随后写入最终 config/subjects。
  - 保留 S217–S222 的校验、默认化、资源限额与无消费者 Compact 行为；pending/未 ACK 消息不会被清理。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_interest_ack_floor_matches_reference_nats_server`（S223，1 normalized event，26 个事件键）：
  - A（S223A）：limits 流、durable pull 消费者 C223A；发布 seq1/2/3，fetch 并 ACK seq1（flush）；INFO before 显示 messages=3；UPDATE 为 interest 后，响应与 INFO 显示 messages=2、first_seq=2、last_seq=3。
  - B（S223B）：limits 流、durable pull 消费者 C223B；发布 seq1/2/3 但未 fetch/ACK；UPDATE 为 interest 后保持 messages=3、first_seq=1。
  - C（S223C）：limits 流、durable pull 消费者 C223C；发布 seq1/2/3，fetch seq1 但不 ACK（pending）；UPDATE 为 interest 后 pending 消息不删除，保持 messages=3、first_seq=1。
  - 使用 S222 的 state messages/first_seq/last_seq/FirstTime 投影与 S218 config 投影，记录发布 ACK、fetch delivered seq、更新响应与 INFO。
- **结果与敏感性**：修复前 **2 个事件键差异**：`a_update_interest`、`a_info_after`（候选保留 messages=3、first_seq=1；参考为 messages=2、first_seq=2、last_seq=3）；B 无 ACK 与 C pending 控制原本匹配。用 `HEAD`（v0.585.0）源码重跑重现同样 2 个差异；恢复后 S223 与 69 项 `stream_` 测试（含 S155–S170、S201–S222）通过。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream、默认 strict；仅验证 limits→interest 时单个 durable pull consumer 的已 ACK 消息清理、无 ACK 保留、pending 未 ACK 保留；未覆盖多消费者/过滤器的组合并集、workqueue、interest 消费者完整 `checkStateForInterestStream` 的 ack 重试/多重 pending/定时重投递、file store 持久化、消费者状态迁移全部字段、cluster、重启恢复、typed async-nats 完整路径与其余 JetStream/P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：UPDATE 切到 interest 且存在消费者时，现按 ACK floor/投递/pending 状态清理满足兴趣条件的消息，pending/未 ACK 保留；修复前 2 个差异可由 v0.585.0 源码重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE：limits 切到 interest"] --> B{"消费者为空？"}
    B -- "是" --> C["S222：无消费者 Compact 清空全部消息"]
    B -- "否" --> D["更新消费者 retention；调用 interest 清理"]
    D --> E["按 ACK floor / delivered / pending / filter 判定消息"]
    E --> F["移除满足全部兴趣条件的已 ACK 消息；保留 pending/未 ACK"]
    C --> G["UPDATE 响应与 INFO state"]
    F --> G
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["interest 清理：遍历 stream.messages"] --> B["对每条消息遍历匹配的消费者"]
    B --> C{"consumer.filter 不匹配？"}
    C -- "是" --> B
    C -- "否" --> D{"ack_floor >= seq？"}
    D -- "是" --> B
    D -- "否" --> E{"delivered >= seq 且 pending 不含 seq？"}
    E -- "是" --> B
    E -- "否" --> F["该消费者仍有关注 → 消息保留"]
    B --> G{"全部匹配消费者满足移除条件？"}
    G -- "是" --> H["移除消息；重算 FirstSeq/FirstTime"]
    G -- "否" --> I["保留消息"]
    H --> J["写入新 retention/config 并返回 state"]
    I --> J
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["stream.messages"] --> P["js_prune_interest_messages"]
    B["consumer.ack_floor_stream_seq"] --> P
    C["consumer.delivered_stream_seq + pending"] --> P
    D["consumer.filter_subjects"] --> P
    P -- "全部匹配消费者已满足" --> E["删除消息并更新 FirstSeq/FirstTime"]
    P -- "存在未 ACK/pending" --> F["消息保留"]
    E --> G["UPDATE 响应 / STREAM.INFO state"]
    F --> G
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant A as S223A
    participant B as S223B
    participant X as S223C
    C->>S: CREATE S223A limits + durable C223A
    C->>A: publish seq 1, 2, 3
    C->>S: fetch seq1 并 ACK；flush
    C->>S: UPDATE S223A retention=interest
    S->>A: 消费者存在，不 Compact；checkStateForInterestStream
    A-->>S: ACK floor=1 → 移除 seq1
    S-->>C: update_response messages=2 first_seq=2 last_seq=3
    C->>S: CREATE S223B limits + durable C223B；publish 3
    C->>S: UPDATE S223B retention=interest
    S->>B: ACK floor=0，无已 ACK 消息
    S-->>C: messages=3 first_seq=1
    C->>S: CREATE S223C limits + durable C223C；publish 3；fetch seq1 不 ACK
    C->>S: UPDATE S223C retention=interest
    S->>X: seq1 pending，未达 ack floor
    S-->>C: messages=3 first_seq=1
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.586.0
    participant V as UPDATE 校验
    participant P as js_prune_interest_messages
    participant T as stream.messages + consumers
    C->>S: UPDATE retention=interest
    S->>S: retention_changed_to_interest=true
    S->>V: S218/S219/S220/S221 等最终配置校验
    S->>T: 读取 consumers/messages
    alt 无消费者且消息非空
        S->>T: S222 Compact：清空全部消息
    else 有消费者
        S->>P: 按 filter、ack_floor、delivered、pending 判定
        P->>T: 移除满足全部匹配消费者条件的历史消息
    end
    S->>T: 写入 config/subjects
    S-->>C: UPDATE 响应 state
    C->>S: STREAM.INFO
    S-->>C: messages/first_seq/last_seq 投影
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| retention 变化分支：有消费者不 Compact | S222 `compact_interest_messages=false` 分支 | 保留并清理消费者状态 |
| `checkStateForInterestStream` ACK floor | `js_prune_interest_messages` ack_floor 条件 | 已 ACK 消息从 interest 清空 |
| pending/delivered 状态 | delivered>=seq 且 pending 不含该 seq | pending/未 ACK 不删除 |
| consumer filters | `js_subject_matches_filters` | 只按匹配消费者判定 |
| `mset.ackMsg` interest 删除 | `js_prune_interest_messages` 移除并重算 FirstSeq/FirstTime | 与后续 ACK 路径一致 |
| interest 切换响应/INFO state | UPDATE 提交前清理、js_state 投影 | messages/first_seq/last_seq 反映结果 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.586.0。
- **覆盖**：26 个事件键；limits→interest 单消费者已 ACK seq1 清理、无 ACK 保留、pending 未 ACK 保留；UPDATE 响应与 INFO state。
- **未覆盖**：见上方边界；不宣称多消费者组合、workqueue、完整定时重投递/ack 重试状态、file 持久化、集群或重启恢复已覆盖。
- **托管CI核验**：v0.586.0 原生 Windows `main` run 53239161058、标签 `v0.586.0` run 53239169380 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：UPDATE 切到 interest 且存在消费者时按 ACK floor/pending/投递状态清理已满足兴趣条件的消息，pending/未 ACK 保留；修复前 2 个差异，回退 v0.585.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
