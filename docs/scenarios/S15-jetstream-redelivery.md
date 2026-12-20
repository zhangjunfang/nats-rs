# S15 JetStream Pull Consumer：NAK 与 ack_wait 到期重投递

**范围**：在 S14 内存 pull consumer 基础上增加：
- `ack_wait` 到期后的重投递：当客户端再次发送 `CONSUMER.MSG.NEXT`（如 nats-py `fetch`）时，
  优先重投递已超过 `ack_wait` 且仍 pending 的消息；重投递保持原始 Stream subject 和 payload，
  生成新的 `$JS.ACK...` reply；
- 显式 `-NAK`：ACK 回复主题收到 `-NAK` 时把该 pending 标记为立即可重投递；
- 交付计数：`delivered.consumer_seq` 对每一次交付（包括重投递）递增；`delivered.stream_seq`
  为本次交付对应的 Stream seq；重投递不改变 `num_pending`（未投递计数）；
- `num_redelivered` 表示当前 pending 中已投递次数 >1 的消息数量，ACK 后移除并回到 0；
- 仅 ACK（空载荷或 `+ACK`）移除 pending 并推进 `ack_floor`；NAK/ack_wait 只标记重投递，
  不推进 `ack_floor`；重投递分配新的 consumer_seq 并覆盖 pending 记录；
- nats-py 2.17.0 `msg.nak()` 与 `msg.ack()` 互操作；`ack_wait` 以 ns 存储
  （nats-py `ConsumerConfig(ack_wait=0.2)` 序列化为 200000000ns）。

**不包含 / 声明限制**：
- 重投递只在客户端发来 MSG.NEXT 时检查与交付，**没有后台定时器主动推送**；如果客户端不再 fetch，
  不会主动收到重投递（pull consumer 的正常模式仍然需要下一次拉取）。
- 不支持 `max_deliver` 上限执行（超过也继续重投递）、TERM/进度(TIMEOUT/IN_PROGRESS)/延迟 NAK、
  指数 backoff、max_ack_pending 拒绝、流控/心跳/优先级/pinned/pull request 取消与等待队列；
- ACK 载荷除空、`+ACK`、`-NAK` 外的控制消息按未识别忽略（不视为 ACK）；不实现 `+TERM`；
- `num_redelivered` 和 `delivered/ack_floor` 的 `last_active` 动态语义按 S14 投影；
  回复主题的 delivery count/consumer seq/time/pending 动态 tokens 在差分中归一化。

## 1. 业务流程图

```mermaid
flowchart LR
    A["消费 worker 拉取消息并收到 ACK reply"] --> B{"处理结果"}
    B -- "成功" --> C["ack()：空载荷/+ACK"]
    C --> D["移除 pending；ack_floor 推进；num_redelivered 归零"]
    B -- "需要立即重试" --> E["nak()：-NAK 到 reply"]
    E --> F["pending 标记立即重投递；下一次 fetch 优先返回"]
    B -- "处理缓慢超过 ack_wait" --> G["下一次 fetch 时检测到期"]
    G --> F
    F --> H["新 $JS.ACK reply：consumer_seq 递增，deliveries=2"]
    H --> I["consumer_info: num_redelivered=1, num_ack_pending=1, delivered 更新"]
    I --> B
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    P(["PUB $JS.ACK... payload"]) --> Q{"payload"}
    Q -- "-NAK" --> N["pending.redeliver_at = now；不推进 ack_floor"]
    Q -- "空 或 +ACK" --> A["pending.remove(stream_seq)；ack_floor=max(...)"]
    Q -- "其它" --> X["忽略（不包括 TERM/WPI/延迟 NAK）"]
    F(["MSG.NEXT / fetch"]) --> E["读取 consumer.config.ack_wait"]
    E --> T["now；扫描 pending：redeliver_at<=now 或 delivered_at+ack_wait<=now"]
    T --> R["按原 consumer_seq 排序，最多 batch 条作为重投递候选"]
    R --> D1["先重投递：deliveries+1；delivered_stream_seq=seq；delivered_consumer_seq+1；更新 pending.consumer_seq"]
    D1 --> M{"仍有 batch 名额?"}
    M -- "是" --> N1["从 next_seq 取未投递且匹配 filter 的新消息：deliveries=1"]
    M -- "否" --> S["发送 MSG（原始 subject，新 ACK reply）"]
    N1 --> S
    S --> NW{"no_wait 且 delivered < batch?"}
    NW -- "是" --> E404["404 No Messages HMSG"]
    NW -- "否" --> DONE["完成本次拉取"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    CFG["consumer.config.ack_wait (ns)"] --> CHECK["js_consumer_next 的到期判断"]
    STREAM["stream.messages: BTreeMap&lt;seq,JsMessage&gt;"] --> CHECK
    CHECK --> PENDING["JsConsumer.pending: BTreeMap&lt;stream_seq, JsPending {consumer_seq, deliveries, delivered_at, redeliver_at}&gt;"]
    PENDING --> INFO["js_consumer_json: num_ack_pending, num_redelivered, delivered, ack_floor, num_pending"]
    ACKSUB["client PUB reply payload"] --> ACKPARSE["js_ack(subject,payload)"]
    ACKPARSE -->|"-NAK"| PENDING
    ACKPARSE -->|"空/+ACK"| REMOVE["remove pending + ack_floor"]
    REMOVE --> INFO
    PENDING --> DEL["deliver_js_message: inbox 订阅者收到 MSG subject=原 subject, reply=$JS.ACK..."]
    DEL --> ACKSUB
```

交付/ACK 逻辑细节：

- `delivered.consumer_seq` 是**交付计数**（包含每次重投递），`delivered.stream_seq` 是最近交付的
  Stream seq；ACK 后 `ack_floor.consumer_seq` 取最近一次该 Stream seq 交付的 consumer_seq。
- `num_pending` 仍统计 `seq >= next_seq` 的未交付匹配消息；pending（已交付未确认）不在其中。
- `num_redelivered` 不是累计总数，而是 pending 中 `deliveries>1` 的条数；ACK 移除后归零。
- ACK reply 形如
  `$JS.ACK.<stream>.<consumer>.<deliveries>.<stream_seq>.<consumer_seq>.<time_ns>.<pending>`；
  `js_ack` 仅解析 stream/consumer/stream_seq（tokens[2]/[3]/[5]），其余动态。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py worker
    participant S as nats-server JetStream
    participant P as Consumer pending
    C->>S: MSG.NEXT batch=1（首次）
    S->>P: 新交付 seq1，pending[1]={consumer_seq1, deliveries1}
    S-->>C: MSG retry.a reply=$JS.ACK.ORDERS.retry.1.1.1.ts...
    C->>S: PUB $JS.ACK... -NAK
    S->>P: redeliver_at=now（保留 pending，ack_floor 不变）
    C->>S: MSG.NEXT batch=1（下一次 fetch）
    S->>P: 到期/立即候选 → deliveries=2；consumer_seq=2；delivered.stream_seq=1
    S-->>C: MSG retry.a reply=$JS.ACK.ORDERS.retry.2.1.2.ts...
    C->>S: PUB $JS.ACK...（空载荷 ACK）
    S->>P: remove pending[1]；ack_floor=(2,1)；num_redelivered=0
    C->>S: MSG.NEXT batch=1（新消息）
    S->>P: 新交付 retry.b seq2，deliveries1 consumer_seq3
    S-->>C: MSG retry.b reply=$JS.ACK.ORDERS.retry.1.2.3.ts...
    Note over C,S: 超过 ack_wait（示例 0.2s）后再次 fetch
    C->>S: MSG.NEXT batch=1
    S->>P: 到期；deliveries=2，consumer_seq=4，delivered.stream_seq=2
    S-->>C: MSG retry.b reply=$JS.ACK.ORDERS.retry.2.2.4.ts...
    C->>S: PUB $JS.ACK... ACK
    S->>P: remove pending[2]；ack_floor=(4,2)
```

上游依据：`server/consumer.go` 的 `processAck`/`processNak`、`AckPolicyExplicit`、
ack_wait 定时器与 pending redelivery、`SequenceInfo`/`ConsumerInfo`；
`server/jetstream_api.go` 的 pull `MSG.NEXT` 与 `jsConsumerInfoRequest`；
nats-py 2.17 的 `Msg.nak()`、`Msg.ack()` 与 `ConsumerConfig(ack_wait=...)`。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py worker
    participant P as client_task PUB ($JS.ACK)
    participant N as js_consumer_next
    participant M as JsConsumer.pending
    participant D as deliver_js_message
    C->>N: PUB $JS.API.CONSUMER.MSG.NEXT... {batch:1}
    N->>M: 扫描 redeliver_at<=now 或 delivered_at+ack_wait<=now
    N->>M: 重投递 deliveries++，consumer_seq++，更新 pending.consumer_seq
    N->>D: inbox 交付原 subject + 新 $JS.ACK reply
    C->>P: PUB $JS.ACK... payload=-NAK
    P->>M: pending.redeliver_at=now；不动 ack_floor
    C->>N: 下一次 MSG.NEXT
    N->>M: pending 立即到期 → 重投递（deliveries2/consumer_seq2）
    C->>P: PUB $JS.ACK... payload为空
    P->>M: remove pending；ack_floor=(2,1)；num_redelivered计数归零
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| ACK 空/+ACK 清除 pending 并推进 ack_floor | `processAck` | `js_ack` 的 ACK 分支 | `tests/jetstream.rs` 6 个 JetStream 测试；`jetstream_consumers.py`；`nats_py_jetstream_consumers.py` |
| `-NAK` 立即允许下一次 fetch 重投递 | `processNak` | `js_ack` 的 `-NAK` → `redeliver_at=now` | Rust `nak_redelivers_immediately_and_ack_floor_advances_only_on_ack`；差分 `fetch-2-after-nak`；nats-py redelivery interop |
| ack_wait 到期后下一次 fetch 重投递 | ack_wait timer + pending | `js_consumer_next` 扫描 `delivered_at+ack_wait`，优先重投递 | Rust `pending_message_is_redelivered_after_ack_wait_elapses`；差分 `fetch-4-after-ack-wait`；nats-py redelivery interop |
| 重投递交付计数与原始 subject | `sendMsg` 每次交付 | `ack_reply_subject` 的 delivery count/consumer_seq；`deliver_js_message` 保留 subject | 差分 fetch/INFO 9→11 事件；nats-py summary；Rust reply 前缀断言 |
| `num_redelivered` 当前 pending 口径 | pending ack state | `js_consumer_json` 统计 `deliveries>1` | Rust/差分/ nats-py 断言 NAK 后1、ACK 后0 |
| 无后台 timer / 无重投递主动推送 | ack_wait timer 主动 redelivery | v0.8 仅下一次 MSG.NEXT 检查；无 timer | 文档范围；未有主动 push 伪验 |

**差分结果**：`tests/differential/jetstream_redelivery.py` 的 **11 个归一化事件**：
`info-init`、`fetch-1`、`info-after-fetch-1`、`fetch-2-after-nak`、`info-after-fetch-2`、
`info-after-ack-2`、`fetch-3-new-message`、`info-after-fetch-3`、`fetch-4-after-ack-wait`、
`info-after-fetch-4`、`info-after-ack-4`；全部与参考一致。
