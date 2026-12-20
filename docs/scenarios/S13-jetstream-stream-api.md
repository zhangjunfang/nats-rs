# S13 JetStream 内存 Stream API 与发布确认

**范围**：`--jetstream`（别名 `--js`）启用的单账户内存 JetStream 子集；
Stream API：`$JS.API.INFO`、`STREAM.CREATE.<name>`、`STREAM.INFO.<name>`、
`STREAM.DELETE.<name>`、`STREAM.PURGE.<name>`（空请求）、`STREAM.MSG.GET.<name>`
（`seq` 或 `last_by_subj`）；按 Stream `subjects` 匹配的 PUB/HPUB 存为消息，
有 reply 时返回 `{"stream":"<name>","seq":N}`；HPUB 保留 headers 并可由 MSG.GET 以 base64 `hdrs` 取回。
`--store_dir` 被接受但 **v0.6 仅使用内存**；重启后 Stream/消息消失。

**不包含**：消费者（push/pull/durable/ephemeral/ack/redelivery）、KV、Object Store、
`STREAM.UPDATE/LIST/NAMES`、`STREAM.MSG.DELETE`、`DIRECT.GET`、`seq/filter/keep` 的 PURGE 参数、
流限额（max_msgs/max_bytes/max_age/max_msg_size/discard/deny_purge 等）执行、duplicate window
去重、消息 TTL、rollup、镜像/来源/聚合、file 存储、持久化、复制/Raft、集群、多账户/账户限额。

## 1. 业务流程图

```mermaid
flowchart LR
    A["运维/应用以 --jetstream 启动"] --> B["管理员创建内存 Stream（名称、subjects、storage=memory）"]
    B --> C["发布到匹配 subject 的业务消息"]
    C --> D["消息获得 stream 内递增 seq 并持久留在进程内"]
    D --> E["发布者收到 PubAck {stream,seq}"]
    E --> F["按 seq 或 last_by_subj 读取消息"]
    F --> G{"运维动作"}
    G -- "清空" --> H["PURGE：messages=0，first_seq=last_seq+1，last_seq 保留"]
    G -- "删除" --> I["DELETE：Stream 不存在，INFO 返回 404/10059"]
    B --> J["未启用 JetStream"]
    J --> K["$JS.API.* 无内部响应，按普通无订阅主题处理"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    S(["PUB / HPUB 读取载荷并完成权限检查"]) --> J{"config.jetstream?"}
    J -- "否" --> N["原核心 NATS 路由"]
    J -- "是" --> API{"subject 以 $JS.API. 开头?"}
    API -- "是" --> R{"有 reply?"}
    R -- "否" --> END["忽略 API 响应"]
    R -- "是" --> H["handle_js_api 分派：INFO/CREATE/INFO/DELETE/PURGE/MSG.GET"]
    H --> RESP["publish_internal(reply, JSON 响应)"]
    API -- "否" --> M{"匹配已存在 Stream 的 subjects?"}
    M -- "否" --> N
    M -- "是" --> STORE["seq=next_seq++；存 subject/data/headers/time；更新 first/last/num_subjects"]
    STORE --> CORE["核心路由原消息（不生成 503 NoResponders）"]
    CORE --> ACK{"有非空 reply?"}
    ACK -- "是" --> PUBACK["publish_internal(reply, PubAck JSON)"]
    ACK -- "否" --> DONE["完成"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    REQ["API 请求 JSON / PUB 载荷"] --> PARSE["js_parse_create / js_get_message"]
    PARSE --> CFG["Stream config：请求字段 + 默认值 + _nats.level/_nats.req.level/_nats.ver"]
    PARSE --> STREAM["State.js_streams: name → JsStream"]
    RAW["PUB/HPUB"] --> STORE["js_store_message"]
    STORE --> MSG["BTreeMap<seq, JsMessage {subject, seq, data, headers?, time}>"]
    CFG --> STREAM
    MSG --> STREAM
    STREAM --> STATE["js_state: messages/bytes/first_seq/last_seq/first_ts/last_ts/num_subjects/consumer_count"]
    STREAM --> INFO["js_stream_info: config/created/state/cluster/ts"]
    MSG --> GET["MSG.GET：data/hdrs 用标准 base64；time RFC3339"]
    INFO --> REPLY["publish_internal → reply 订阅者"]
    GET --> REPLY
```

关键字段口径：

- 创建后 `first_seq=0,last_seq=0,messages=0`；首条消息 `first_seq=seq`、`last_seq=seq`。
- 全量 PURGE 不清空 `last_seq` / `last_ts`，设置 `first_seq=last_seq+1`、`first_ts=0001-01-01T00:00:00Z`、
  `next_seq=first_seq`；随后新消息从该 `first_seq` 继续。
- `state.bytes` 在 v0.6 是 `subject.len()+data.len()+headers.len()` 的近似值，**不纳入差分比较**；
  `first_ts/last_ts/created/ts` 归一化。`state.num_subjects` 只在非空且存在消息时输出。
- PubAck 只有 `stream` 与 `seq` 两个字段；API 响应类型名为
  `io.nats.jetstream.api.v1.*_response`。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant S as nats-server JetStream
    participant M as Stream store
    participant Q as Client inbox
    C->>S: PUB $JS.API.STREAM.CREATE.ORDERS reply=_INBOX.x
    S->>M: parse config + defaults + metadata；创建内存 stream
    M-->>S: stream {config,state,created}
    S->>Q: MSG _INBOX.x stream_create_response {did_create:true}
    C->>S: PUB orders.new reply=_INBOX.y payload
    S->>M: match subjects；store(seq=1)；更新 state
    M-->>S: stream=ORDERS,seq=1
    S->>Q: PubAck {"stream":"ORDERS","seq":1}
    C->>S: PUB $JS.API.STREAM.MSG.GET.ORDERS {"seq":1}
    S->>M: lookup
    S->>Q: stream_msg_get_response {subject,seq,data,time}
    C->>S: PUB $JS.API.STREAM.PURGE.ORDERS {}
    S->>M: clear messages；first_seq=last_seq+1
    S->>Q: stream_purge_response {success:true,purged:N}
    C->>S: PUB $JS.API.STREAM.DELETE.ORDERS
    S->>M: remove stream
    S->>Q: stream_delete_response {success:true}
```

上游依据：`server/jetstream_api.go` 的 `jsStreamCreateRequest`、`jsStreamInfoRequest`、
`jsStreamDeleteRequest`、`jsStreamPurgeRequest`、`jsMsgGetRequest`、`jsAPIRouter`；
`server/jetstream.go` 的 `EnableJetStream`/流初始化；`server/stream.go` 的 `addStream`、
`setStreamStore`、`storeMsg`、`purge`、`delete`；`server/consumer.go` 的 Ack/PubAck 结构；
`server/opts.go` 的 `-js/--jetstream/-sd/--store_dir`。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant P as client_task Pub/Hpub
    participant H as publish_client_message
    participant M as State.js_streams
    participant R as publish_internal
    C->>P: PUB $JS.API.STREAM.CREATE.ORDERS reply=_INBOX.x
    P->>H: 权限通过后进入 JS 分支
    H->>M: js_parse_create + defaults + metadata；insert JsStream
    M-->>H: 创建响应 Value
    H->>R: publish_internal(_INBOX.x, response)
    R-->>C: MSG _INBOX.x
    C->>P: PUB orders.new reply=_INBOX.y payload
    P->>H: config.jetstream
    H->>M: js_store_message(subject, headers, payload)
    M-->>H: (ORDERS, 1)
    H->>R: 核心 publish_with_responders（无 503）
    H->>R: publish_internal(_INBOX.y, PubAck)
    R-->>C: PubAck
    C->>P: MSG.GET / PURGE / DELETE
    P->>H: handle_js_api
    H->>M: lookup / clear / remove
    H->>R: publish_internal(reply, response)
    R-->>C: JSON 响应
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| `-js/--jetstream` 启用、内存 Stream 创建 | `EnableJetStream`、`jsStreamCreateRequest` | `ServerConfig.jetstream`、`js_parse_create`、`handle_js_api` | `tests/jetstream.rs`；`jetstream.py`；`nats_py_jetstream.py` |
| Stream 配置默认值与元数据 | `StreamConfig` 默认、`_nats.level/_nats.req.level/_nats.ver` | `js_parse_create` 默认值与 metadata 注入 | 差分 `stream-create` 的 config 逐字段相等（除动态 state） |
| 消息匹配、seq、source/headers 保存 | `stream.storeMsg`、`jsStreamPurge` | `js_store_message`、`JsMessage` | 差分 publish 1/2/3（含 HPUB headers）与 `stream-info-three`；nats-py |
| PubAck `{stream,seq}` | `sendPubAck` | `publish_client_message` 生成 ack 并 `publish_internal` | Rust ack 断言；差分 publish events；nats-py ack seq 1/2/3 |
| INFO/CREATE/GET/PURGE/DELETE 响应 | `jsAPIRouter` 各 handler | `handle_js_api` 各分支 | 差分 14 个归一化事件（含两次 INFO、MSG.GET、PURGE、DELETE、404） |
| 全量 PURGE 的 seq 规则 | `stream.purge` | `purged` 后 `first_seq=last_seq+1`、保留 `last_seq/last_ts` | 差分 `stream-info-purged`（messages0 first_seq4 last_seq3） |
| 删除后错误 | `jsStreamInfoRequest` 404 / 10059 | `handle_js_api` 同样错误结构 + total/offset/limit | 差分 `stream-info-missing` 精确相等 |
| 未启用 JS 时不响应 API | 无 JetStream 内部订阅 | `config.jetstream=false` 走普通路由 | Rust `disabled_jetstream_does_not_answer_api_requests` |

**差分投影说明**：`tests/differential/jetstream.py` 的 14 个归一化事件覆盖
account-info、create、empty-info、publish-1、publish-2、publish-3-headers、three-info、
msg-get-seq、msg-get-last-by-subj、msg-get-headers、purge、purged-info、delete、missing-info。
`state.bytes` 只比较“是否非零”，因为 v0.6 使用近似计数；`created/ts/time` 归一化为 `<time>`。
