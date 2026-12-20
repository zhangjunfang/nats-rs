# S16 JetStream Push Consumer：deliver_subject 推送、存量/新消息与 ACK

**范围**：单账户内存 JetStream 中具名 durable push consumer：
- `CONSUMER.CREATE.<stream>.<name>.<filter>`（或旧式 durable create）在 config 中带
  `deliver_subject`、`filter_subject`、`ack_policy=explicit`、`deliver_policy=all`；
- 消费者创建后，客户端订阅 `deliver_subject` 时，服务端把当前 `seq>=next_seq` 且匹配 filter 的
  存量消息推送到 `deliver_subject`；推送消息保留原始 Stream subject、payload、headers，
  reply 为 `$JS.ACK.<stream>.<consumer>...`；
- 新发布并存入 Stream 的匹配消息立即推送给所有该 Stream 的 push consumer；
- 客户端 ACK（空/`+ACK`）沿用 S14/S15：移除 pending、推进 `ack_floor`；
  consumer INFO 的 delivered/ack_floor/num_ack_pending/num_pending 更新；
- `CONSUMER.INFO`/`CONSUMER.DELETE`/`MSG.NEXT` 与消费者共享 API 路由；
- nats-py 2.17.0 `js.subscribe(subject, durable=..., stream=...)`（同步 push subscription）互操作。

**不包含 / 声明限制**：
- 不支持 `deliver_group`/queue push（nats.py queue subscribe）、ordered consumer、
  `flow_control=true`、`idle_heartbeat`、inactive_threshold、pull priority/pin；
- push 没有后台 timer 的 `ack_wait`/NAK 到期重投递；S15 redelivery 仅用于 pull 的下一次 MSG.NEXT；
- 不执行 max_deliver/max_ack_pending；不输出 `push_bound` 动态字段（参考在订阅后为 true）；
- 存量消息推送在客户端 SUB `deliver_subject` 时触发；未订阅时消息保留在 Stream 中等待；
  新消息推送是即时的（核心 SUB 触发在 `SUB` 命令处理内，相对参考异步 timer 更早可见）；
  因此“刚创建 consumer 后立即 INFO 的 delivered/num_pending 时序”不作为差分比较点；
- `filter_subjects` 数组、多 filter、push consumer LIST/NAMES、持久化/复制、
  KV/Object Store、Stream Update/List/Names/MSG.Delete/Direct.Get 等仍不在范围。

## 1. 业务流程图

```mermaid
flowchart LR
    A["应用创建 Stream ORDERS 并发布 orders.a/orders.b"] --> B["js.subscribe durable=pusher（创建 push consumer + 订阅 deliver_subject）"]
    B --> C["服务端推送存量两条：orders.a/one、orders.b/two"]
    C --> D["worker 收到 MSG 并 ACK"]
    D --> E["consumer_info: delivered2/ack_floor2/pending0"]
    E --> F["发布 orders.c/three"]
    F --> G["服务端立即推送新消息到 deliver_subject"]
    G --> H["ACK → delivered3/ack_floor3/pending0"]
    H --> I["delete_consumer 后 INFO 404/10014"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    S(["客户端 PUB orders.x / JS Stream store"]) --> STORE["js_store_message：seq++，保存消息"]
    STORE --> PUSH["js_push_new_messages(stream)"]
    PUSH --> PC{"stream 内有 deliver_subject 的 consumer?"}
    PC -- "否" --> DONE["仅 PubAck/核心路由"]
    PC -- "是" --> PD["js_push_deliver：取 seq>=next_seq 且匹配 filter 的消息"]
    PD --> UPDATE["对每条：next_seq=seq+1；delivered_stream_seq=seq；delivered_consumer_seq++；pending.insert{deliveries1}"]
    UPDATE --> DELIVER["deliver_js_message(deliver_subject, 原 subject, ACK reply)"]
    SUB(["客户端 SUB deliver_subject"]) --> TRIG["js_trigger_push_for_subject"]
    TRIG --> PD
    DELIVER --> ACK["客户端 PUB $JS.ACK... 空/+ACK"]
    ACK --> FLOOR["js_ack：pending.remove；ack_floor=max；num_redelivered归零"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    STREAM["stream.messages: seq → JsMessage"] --> PD["js_push_deliver"]
    CFG["consumer.config.deliver_subject / filter_subject"] --> PD
    STATE["JsConsumer: next_seq, delivered_{stream,consumer}_seq, pending"] --> PD
    PD --> MSG["核心 MSG：subject=原始 Stream subject；reply=$JS.ACK.<stream>.<consumer>.<deliveries>.<stream_seq>.<consumer_seq>.<time>.<pending>"]
    MSG --> INBOX["deliver_subject 订阅者"]
    INBOX --> ACK["ack() PUB reply"]
    ACK --> JSACK["js_ack"]
    JSACK --> STATE
    STATE --> INFO["CONSUMER.INFO：delivered/ack_floor/num_ack_pending/num_pending"]
```

配置/响应口径：

- 新 consumer config 默认：`deliver_policy=all`、`ack_policy=explicit`、`replay_policy=instant`、
  `ack_wait=30s`、`max_deliver=-1`、`max_ack_pending=1000`、`num_replicas=0`、metadata 注入；
  push 的 `max_waiting` **省略**（pull 为 512），`flow_control=false` 省略；
- `push_bound` 在参考订阅后为 true、候选不输出该动态字段，差分投影移除；
- `deliver_subject` 是客户端随机 inbox，差分投影归一化为 `<deliver_subject>`；
- 新建 consumer 后、SUB 之前参考异步推送可能已/未开始；差分不在该竞态点比较 INFO；
  比较消息内容以及 ACK 后的稳定 INFO；
- 推送消息的 reply 中动态 tokens（投递次数/consumer seq/time/pending）归一化，
  前缀 `$JS.ACK.<stream>.<consumer>` 和 token 数量一致。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py worker
    participant S as nats-server JetStream
    participant M as Stream messages
    participant P as Push consumer
    C->>S: CONSUMER.CREATE.ORDERS.pusher.orders.* {deliver_subject:_INBOX.x}
    S->>P: config defaults；consumer {next_seq:1,deliver_subject:_INBOX.x}
    S-->>C: consumer_create_response
    C->>S: SUB _INBOX.x （push subscription）
    S->>P: push existing messages（异步）
    S-->>C: MSG orders.a reply=$JS.ACK...；MSG orders.b ...
    C->>S: ack() for 1, ack() for 2
    S->>P: remove pending；ack_floor=2/2
    C->>S: CONSUMER.INFO.ORDERS.pusher
    S-->>C: delivered2/2, ack_floor2/2, num_pending0, num_ack_pending0
    C->>S: PUB orders.c three
    S->>M: store seq3
    S->>P: push new message to deliver_subject
    S-->>C: MSG orders.c reply=$JS.ACK...；PubAck {stream,seq:3}
    C->>S: ack()
    S->>P: ack_floor=3/3；num_ack_pending0
    C->>S: CONSUMER.DELETE.ORDERS.pusher
    S-->>C: success:true
```

上游依据：`server/jetstream_api.go` 的 `jsConsumerCreateRequest`、`jsAPIRouter`；
`server/consumer.go` 的 push consumer `deliver_subject`/`deliverMsg`/`pushBound`/`processAck`；
`server/stream.go` 的流消息存储与 consumer delivery；nats-py 2.17 `js.subscribe`、`next_msg`、`ack`。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py worker
    participant P as client_task SUB/PUB
    participant A as handle_js_api
    participant M as JsStream/JsConsumer
    participant D as js_push_deliver / deliver_js_message
    C->>P: PUB $JS.API.CONSUMER.CREATE... deliver_subject
    P->>A: js_parse_consumer_config；插入 JsConsumer
    A-->>C: consumer_create_response
    C->>P: SUB _INBOX.deliver
    P->>M: 插入核心订阅记录
    P->>D: js_trigger_push_for_subject
    D->>M: 取 seq>=next_seq；更新 delivered/pending
    D-->>C: MSG orders.a / orders.b（原 subject + ACK reply）
    C->>P: PUB $JS.ACK...（空）
    P->>M: js_ack：remove pending；ack_floor 更新
    C->>P: PUB orders.c three
    P->>M: js_store_message seq3
    P->>D: js_push_new_messages(stream)
    D-->>C: MSG orders.c three
    P-->>C: PubAck {"stream":"ORDERS","seq":3}
    C->>P: ACK；CONSUMER.INFO/CONSUMER.DELETE
    P->>M: 更新/删除
    M-->>C: INFO 或 success
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| `deliver_subject` config 保留、push `max_waiting`/`flow_control` 省略 | `ConsumerConfig` push defaults / `setConsumerConfigDefaults` | `js_parse_consumer_config` 的 `has_deliver_subject` 分支与可选 false/zero 清理 | `tests/jetstream.rs` 7 个 JetStream 测试；`jetstream_push.py`；`nats_py_jetstream_push.py` |
| SUB deliver_subject 触发存量消息推送 | push consumer deliver loop | `js_trigger_push_for_subject` → `js_push_deliver` | Rust `push_consumer_delivers_existing_and_new_messages_to_deliver_subject`；差分 `fetch-existing-1/2`；nats-py interop |
| 新 Stream 消息即时推送 | `processMsg`/consumer deliver | `publish_client_message` 中 `js_push_new_messages(state,&stream)` | Rust/差分 `fetch-new`；nats-py `orders.c/three` |
| 原始 subject + ACK reply + pending | `deliverMsg`/`sendAck` | `deliver_js_message`、`ack_reply_subject`、`JsPending` | 差分 reply_prefix/token 数量；Rust 断言；nats-py reply 前缀 |
| ACK 更新 delivered/ack_floor/pending | `processAck` | `js_ack`（空/`+ACK`） | 差分 INFO after existing/new ACK；nats-py `consumer_info` |
| 不比较 push_bound、初始异步时序、deliver_subject 随机值 | `push_bound` 动态、inbox 随机 | 候选不输出 push_bound；差分移除 last_active/push_bound、归一化 deliver_subject | `jetstream_push.py` 投影；文档明确 |
| push 无 ack_wait 重投递 | push ack timer | v0.9 不调度；S15 仅 pull MSG.NEXT | 文档范围，未伪造主动重投递 |

**差分结果**：`tests/differential/jetstream_push.py` 的 **7 个归一化事件**：
`fetch-existing-1`、`fetch-existing-2`、`consumer-info-after-existing-acks`、`fetch-new`、
`consumer-info-after-new-ack`、`consumer-delete`、`consumer-info-missing`；全部与参考一致。
