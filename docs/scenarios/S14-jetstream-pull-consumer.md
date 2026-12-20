# S14 JetStream Pull Consumer：拉取、显式 ACK 与消费进度

**范围**：单账户内存 JetStream 中具名 durable pull consumer（同时允许不设 durable 的 name）；
`$JS.API.CONSUMER.CREATE.<stream>.<consumer>[.<filter>]`、`CONSUMER.DURABLE.CREATE.<stream>.<name>`、
`CONSUMER.INFO`、`CONSUMER.DELETE`、`CONSUMER.MSG.NEXT`；
`ack_policy=explicit`、`deliver_policy=all`、单 `filter_subject`；
按 Stream `seq` 顺序即时交付未投递消息；显式 ACK（空 payload 或 `+ACK`）推进 `ack_floor`，
递减 `num_ack_pending`；`num_pending` 统计尚未交付的匹配消息；
`batch` 立即取最多 N 条；`no_wait` 且无消息（或不足 batch）时回 `404 No Messages` HMSG；
CONSUMER.CREATE 响应、CONSUMER.INFO 的 delivered/ack_floor/计数、CONSUMER.DELETE。

**不包含**：push consumer、deliver_subject/deliver_group、`filter_subjects` 数组、
多 filter、flow control、idle heartbeat、ack_wait 超时重投递、NAK/TERM/进度 ACK、
max_deliver/max_ack_pending 执行、消费者暂停/优先级组、priority、持久化/复制、KV/Object Store。
`ack_wait` 仅在配置/响应中按上游默认 30s 呈现，v0.7 不调度重投递；不投递/不重试
`max_ack_pending` 上限、消费者 `LIST`/`NAMES` 不在范围。

## 1. 业务流程图

```mermaid
flowchart LR
    A["应用创建内存 Stream 并发布 3 条 orders.* 消息"] --> B["应用用 nats-py pull_subscribe 创建 durable worker"]
    B --> C["消费者 first delivery：seq 1/2/3 按流顺序"]
    C --> D["fetch(1) 拉到原始 subject/payload 与 ACK reply"]
    D --> E["ack() 发布空 payload 到 $JS.ACK 回复主题"]
    E --> F["服务端处理 ACK：ack_floor 推进，num_ack_pending--"]
    F --> G["consumer_info：num_pending 2→1→0，delivered 1→2→3"]
    G --> H["delete_consumer 后 consumer_info 返回 404/10014"]
    C --> I["无匹配消息且 no_wait → 404 No Messages 状态 HMSG"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    S(["PUB/HPUB 权限通过"]) --> A{"subject 前缀"}
    A -- "$JS.ACK." --> ACK["js_ack：解析 stream/consumer/stream_seq；移除 pending；更新 ack_floor"]
    A -- "$JS.API." --> API["handle_js_api"]
    A -- "其它" --> STORE["v0.6 内存 Stream 存储与 PubAck"]
    API --> C{"消费者操作"}
    C -- "CONSUMER.CREATE..." --> CREATE["js_parse_consumer_config；默认值/metadata；next_seq=stream.first_seq or 1；插入 consumers"]
    C -- "CONSUMER.INFO..." --> INFO["js_consumer_json：config、delivered、ack_floor、num_ack_pending/num_pending"]
    C -- "CONSUMER.DELETE..." --> DELETE["remove；404/10014 if missing"]
    C -- "CONSUMER.MSG.NEXT..." --> NEXT["js_consumer_next"]
    NEXT --> BATCH["按 batch 取 seq>=next_seq 且匹配 filter_subject 的消息"]
    BATCH --> DELIVER["逐条：next_seq=seq+1；consumer_seq++；pending.insert；deliver_js_message(原 subject, ACK reply)"]
    BATCH --> EMPTY{"无消息且 no_wait?"}
    EMPTY -- "是" --> STATUS["404 No Messages HMSG"]
    DELIVER --> ACKED["客户端 ACK 后由 js_ack 更新 ack floor"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    STREAM["State.js_streams[stream].messages: BTreeMap<seq, JsMessage>"] --> CON["流内 consumer 状态"]
    REQ["CONSUMER.CREATE JSON"] --> CFG["config 默认值：ack_wait 30s、max_deliver -1、max_waiting512、max_ack_pending1000；metadata _nats.*"]
    CFG --> CON
    CON --> STATE["JsConsumer: next_seq, delivered_{stream,consumer}_seq, ack_floor_{stream,consumer}_seq, pending BTreeMap<stream_seq,consumer_seq>"]
    STATE --> INFO["CONSUMER.INFO JSON：delivered/ack_floor/num_ack_pending/num_pending"]
    STATE --> NEXT["MSG.NEXT 批次"]
    NEXT --> MSG["MSG 原始 subject/payload、reply=$JS.ACK.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<time>.<pending>"]
    MSG --> ACKSUB["客户端订阅 inbox 收到；msg.reply 保留"]
    ACKSUB --> ACKPUB["ack()/PUB $JS.ACK... 空载荷"]
    ACKPUB --> PARSE["js_ack 解析 tokens[2]=stream,tokens[3]=consumer,tokens[5]=stream_seq"]
    PARSE --> STATE
```

配置与计数口径：

- 创建响应 `config` 中 `ack_wait=30000000000`（30s）、`max_deliver=-1`、`max_waiting=512`、
  `max_ack_pending=1000`、`num_replicas=0`、`metadata` 注入 `_nats.level/_nats.req.level/_nats.ver`；
  零值 `idle_heartbeat/inactive_threshold` 被省略。
- 初建时 `delivered={0,0}`、`ack_floor={0,0}`、`num_ack_pending=0`、`num_pending=匹配的未投递数`。
- 交付第 k 条：`delivered.stream_seq=stream seq`、`delivered.consumer_seq=k`、`next_seq=seq+1`；
  ACK 后 `ack_floor` 取对应的 consumer_seq/stream_seq 最大值，`num_ack_pending` 减少。
- ACK 回复主题由服务端生成，`nats-py msg.ack()` 只把它当不透明 reply 发回；差分将回复的
  动态 tokens 归一化为前 4 段前缀 + token 数量，不比较时间戳/待确认数。
- `delivered/ack_floor` 的 `last_active` 在参考中为动态时间；v0.7 未输出该可选字段，
  差分投影将其移除。`created/ts` 归一化。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端
    participant S as nats-server JetStream
    participant B as Stream/Consumer 状态
    participant Q as Pull inbox
    C->>S: PUB $JS.API.CONSUMER.CREATE.ORDERS.worker.orders.*
    S->>B: config defaults；消费者 next_seq=1
    S-->>C: consumer_create_response {name,config,delivered0,ack_floor0,num_pending3}
    C->>S: PUB $JS.API.CONSUMER.MSG.NEXT.ORDERS.worker {batch:1,expires:...}
    S->>B: deliver seq1；next_seq=2；pending[1]=1
    S-->>Q: MSG orders.new reply=$JS.ACK... payload=hello
    C->>S: PUB $JS.ACK...（空载荷）
    S->>B: pending.remove(1)；ack_floor=1/1
    C->>S: CONSUMER.INFO.ORDERS.worker
    S-->>C: delivered 1/1, ack_floor 1/1, num_ack_pending0, num_pending2
    C->>S: MSG.NEXT batch1 / ACK
    S-->>C: orders.urgent → world；再 INFO pending1
    C->>S: CONSUMER.DELETE.ORDERS.worker
    S->>B: remove consumer
    S-->>C: success:true；后续 INFO 404/10014
```

上游依据：`server/jetstream_api.go` 的 `jsConsumerCreateRequest`/`jsConsumerInfoRequest`/
`jsConsumerDeleteRequest`/`jsConsumerNextRequest`；`server/consumer.go` 的 pull consumer
delivery、`AckPolicyExplicit`、`processAck`/`ackMsg`、`SequenceInfo`、`ConsumerInfo`；
`server/opts.go` 消费默认值；nats-py 2.17 的 `pull_subscribe`、`fetch`、`ack`。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端
    participant P as client_task PUB
    participant H as handle_js_api / js_consumer_next
    participant M as State.js_streams.consumers
    participant D as deliver_js_message
    C->>P: PUB $JS.API.CONSUMER.CREATE.ORDERS.worker.orders.*
    P->>H: js_parse_consumer_config；插入 JsConsumer
    H-->>C: consumer_create_response（publish_internal 到 reply）
    C->>P: PUB $JS.API.CONSUMER.MSG.NEXT.ORDERS.worker reply=_INBOX.pull
    P->>H: 解析 batch/no_wait；取 seq>=next_seq 且匹配 filter
    H->>M: next_seq++，delivered_seq++，pending.insert(seq,consumer_seq)
    H->>D: inbox=_INBOX.pull，subject=orders.new，reply=$JS.ACK...
    D-->>C: MSG orders.new payload=hello（保留原始 subject）
    C->>P: PUB $JS.ACK... 空载荷
    P->>M: js_ack 移除 pending；更新 ack_floor
    C->>P: PUB $JS.API.CONSUMER.INFO.ORDERS.worker
    P->>M: js_consumer_json
    M-->>C: delivered/ack_floor/num_ack_pending/num_pending
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| 具名 durable pull consumer 创建与默认 config | `jsConsumerCreateRequest`、`ConsumerConfig` | `js_parse_consumer_config`、`JsConsumer`、`CONSUMER.CREATE` 分支 | `tests/jetstream.rs` 4 个测试（含 2 个 consumer）；`jetstream_consumers.py`；`nats_py_jetstream_consumers.py` |
| CONSUMER.INFO/CREATE 的 delivered/ack_floor/pending | `ConsumerInfo`/`SequenceInfo` | `js_consumer_json`、`JsConsumer.pending` | 差分 9 个归一化事件；Rust 断言；nats-py `consumer_info` |
| MSG.NEXT 按流顺序交付、保留原始 subject/reply | pull delivery + `sendMsg` | `js_consumer_next`、`deliver_js_message` | Rust 断言 `orders.new`/`orders.urgent` 与 ACK reply；差分 fetch-1/2/3；nats-py fetched subjects |
| 显式 ACK 清 pending / 推进 ack_floor | `processAck`、`AckPolicyExplicit` | `js_ack`、`publish_client_message` 的 `$JS.ACK.` 分支 | Rust ack + INFO 断言；差分 ack 后 INFO；nats-py `msg.ack()` 3 次 |
| `num_pending` 3→2→1→0 | `numPending` | `js_consumer_json` 统计未投递匹配消息 | 差分 INFO after create/ack×3；nats-py `num_pending_after_each_fetch` |
| 空 no_wait 返回 404 HMSG | pull request `no_wait` | `js_consumer_next` 无消息且 no_wait → 404 No Messages | Rust `pull_no_wait_with_no_messages_returns_404_status` |
| CONSUMER.DELETE 与删除后错误 | `jsConsumerDeleteRequest` | `CONSUMER.DELETE` 分支 + 404/10014 | Rust；差分 `consumer-delete`/`consumer-info-missing`；nats-py delete/rejected |
| ack_wait 呈现 30s 但不重投递 | 默认 30s，超时重投递 | config 默认 30s；v0.7 无定时器/无 redelivery | 差分 config 比较；范围说明明确排除重投递 |
