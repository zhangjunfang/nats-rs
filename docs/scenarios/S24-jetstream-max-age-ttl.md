# S24 JetStream Stream `max_age`：消息 TTL 到期与序列边界

**范围**：在单账户内存 JetStream 的普通流上实现 `max_age` 消息过期：
- Stream config `max_age`（纳秒；0 表示不过期）；
  `duplicate_window` 在未指定/0/null 时按上游规则取 `min(120s, max_age)`（max_age>0），
  否则默认 120s（在 S21 默认 120s 基础上补齐 max_age 缩短 case）；
- 惰性过期：在 JetStream API 请求（INFO/GET/consumer 等）、向该 Stream 发布、
  consumer 拉取/推送交付前，检查消息的存储时间；`elapsed >= max_age` 的消息被移除；
- 过期后的 Stream state（参考/候选一致）：
  - `messages=0`、`bytes=0`；
  - `first_seq = last_seq + 1`（空流边界，不重用旧 seq）；
  - `first_ts = "0001-01-01T00:00:00Z"`；
  - `last_seq` 保留历史最大 seq（例如 3）；
  - `last_ts` 保留最后一条曾存储消息的时间；
  - `num_subjects` 不输出；`num_deleted` 不输出；
- 过期消息的 `STREAM.MSG.GET` 返回
  `404 / err_code 10037 / "no message found"`；
- 过期后新发布的 seq 继续从旧 last_seq+1（例：3 条过期后发布第4条得到 seq4）；
  新消息立即存在时 state messages1/first_seq4/last_seq4/first_ts/last_ts 为该消息时间；
  再次到期后 messages0/first_seq5/last_seq4；
- nats-py 2.17.0 `js.add_stream(max_age=0.6)`、`stream_info`、`publish`、`get_msg` 互操作；
  验证 config `max_age==0.6`、`duplicate_window==0.6`（秒）。

**不包含 / 声明限制**：
- **不实现后台 TTL timer/主动清理**；过期是 API/发布/交付路径上的惰性清理。
  未被访问的流 state 可能暂时未清理；监控/后台 timer 不主动推进过期；
- 不执行 `max_bytes`、discard_new_per_subject、max_consumers、file/Raft/集群；
  不支持 per-message `Nats-TTL`（allow_msg_ttl 标志只保留配置，不安排消息级 TTL）；
- 过期消息不会清理 consumer 的 pending/ack_floor/redelivery 状态，也不通知 consumer；
  与 consumer pending/redelivery 的交互不在本场景；
- `max_age` 只按消息发布时记录的单调时钟计算；不模拟磁盘存储时间/复制延迟；
- 仍缺 KV TTL/direct KV/file/Raft、ordered consumer 完整语义、max_bytes、CONSUMER.PAUSE 等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 Stream TTL：subjects ttl.*，memory，max_age=0.6s"] --> B["config.duplicate_window=0.6s（min(120s,max_age)）"]
    B --> C["发布 ttl.a 1/2/3 → ack seq1..3"]
    C --> D["立即 INFO：messages3, first_seq1, last_seq3, num_subjects1"]
    D --> E["等待超过 max_age → INFO"]
    E --> F["messages0, first_seq4=last_seq+1, last_seq3；first_ts零、last_ts保留旧值、无 num_subjects/num_deleted"]
    F --> G["GET seq1/3 → 404/10037 no message found"]
    F --> H["发布 ttl.a 4 → ack seq4；INFO messages1 first_seq4 last_seq4"]
    H --> I["再次过期 → messages0 first_seq5 last_seq4"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    EVT(["API 请求 / 发布到 Stream / consumer next / push deliver"]) --> EXP["js_expire_stream：读 config.max_age"]
    EXP --> Z{"max_age==0?"}
    Z -- "是" --> NOOP["不过期"]
    Z -- "否" --> SCAN["messages 中 elapsed(published_at) >= max_age 的 seq 集合"]
    SCAN --> EMPTY{"expired 为空?"}
    EMPTY -- "是" --> NOOP
    EMPTY -- "否" --> REMOVE["messages.remove(seq)"]
    REMOVE --> M{"messages 为空?"}
    M -- "是" --> BOUND["first_seq = last_seq+1；first_ts=None；保留 last_ts/last_seq；bytes 由 remaining 求和=0"]
    M -- "否" --> FIRST["first_seq=剩余首条 seq；first_ts=其时间"]
    BOUND --> STATE["js_state：无 num_subjects/num_deleted；MSG.GET 缺失→404/10037"]
    FIRST --> STATE
    PUB(["新发布（过期后）"]) --> NEXT["js_store_message：seq=next_seq=last_seq+1"]
    NEXT --> STATE2["first_seq=last_seq=新 seq；last_ts/first_ts=新时间"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    MSG["JsMessage：subject,seq,data,headers,time,published_at(Instant)"] --> EXP["js_expire_stream：published_at.elapsed() >= max_age"]
    CFG["Stream.config.max_age (ns) / duplicate_window"] --> EXP
    EXP --> MAP["JsStream.messages BTreeMap<seq,JsMessage> 移除过期 seq"]
    MAP --> STATE["js_state：messages/bytes=sum remaining；first_seq=min remaining 或 last_seq+1；first_ts；last_seq/last_ts 保留"]
    STATE --> INFO["STREAM.INFO / LIST / STREAM.UPDATE 响应"]
    MAP --> GET["STREAM.MSG.GET / DIRECT.GET：缺失 → no message found / Message Not Found"]
    MAP --> STORE["js_store_message 新 seq=last_seq+1；更新 first/last"]
    CFG --> DUP["duplicate_window 默认 min(120s,max_age)"]
```

口径/差异：

- `published_at` 使用 `tokio::time::Instant`；`max_age` 为纳秒 Duration；
- 过期后 `last_seq`/`last_ts` 不重置（保留历史最新 seq/时间），`first_seq` 跳到 last+1；
  state 的 `num_subjects`/`num_deleted` 在无消息时不输出（JSON 中缺省）；
- `bytes` 在候选为剩余消息 subject+payload+headers 的近似和；到期空流为 0；差分只比较是否非零；
- 配置 `max_age`/`duplicate_window` 单位在 raw API 为纳秒，nats.py 对外解析为秒（0.6）；
- 差分不比较动态时间值，只比较 first/last_ts 是否存在（过期后 first_ts 不存在、last_ts 存在）。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端
    participant S as nats-server JetStream
    participant M as Stream TTL messages
    C->>S: STREAM.CREATE.TTL max_age=600000000ns storage=memory
    S-->>C: config max_age=600000000, duplicate_window=600000000
    C->>S: PUB ttl.a 1/2/3（seq递增）
    S->>M: 存消息并记录发布时间
    S-->>C: PubAck seq1/2/3
    C->>S: STREAM.INFO.TTL（立即）
    S-->>C: state messages3 first_seq1 last_seq3 num_subjects1
    Note over S,M: 等待超过 max_age（过期 timer/懒清理）
    C->>S: STREAM.INFO.TTL
    S->>M: 移除过期消息；first_seq=last_seq+1=4；first_ts归零；last_seq3/last_ts保留
    S-->>C: messages0 bytes0 first_seq4 last_seq3；无 num_subjects/num_deleted
    C->>S: MSG.GET seq1 / seq3
    S-->>C: error 404/10037 no message found
    C->>S: PUB ttl.a 4
    S->>M: 存 seq4；first/last=4
    S-->>C: PubAck {seq:4}；再次过期后 first_seq5 last_seq4
```

上游依据：`server/stream.go` 的 `max_age` 过期/消息移除、`first_seq/last_seq` 保留、state
序列化（空流 first_seq=last_seq+1、last_ts 保留）；`server/filestore.go`/`memstore.go`
的 TTL 到期与 `Stream.Purge` 类似边界；`server/jetstream_api.go` 的 stream create 默认
`duplicate_window`（min(120s,max_age)）与 MSG.GET 错误；nats-py `StreamConfig.max_age`
（秒↔纳秒转换）、`get_msg` NotFoundError。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端
    participant P as client_task PUB/handle_js_api
    participant S as JsStream TTL
    participant E as js_expire_stream
    C->>P: PUB $JS.API.STREAM.CREATE.TTL max_age
    P->>S: js_parse_create 默认 duplicate_window=min(120s,max_age)
    C->>P: PUB ttl.a 1/2/3
    P->>S: js_store_message：published_at=Instant::now；seq1..3
    C->>P: STREAM.INFO.TTL → handle_js_api 顶部遍历 streams 调用 js_expire_stream；js_state
    S-->>C: messages3 first_seq1 last_seq3
    Note over S,E: 超过 max_age
    C->>P: STREAM.INFO.TTL
    P->>E: elapsed(published_at)>=max_age → remove 全部
    E->>S: messages空：first_seq=last_seq+1=4；first_ts=None；last_ts保留
    S-->>C: messages0 first_seq4 last_seq3（无 num_subjects/num_deleted）
    C->>P: STREAM.MSG.GET seq1/seq3
    P->>E: 清理后 js_find_message 未命中
    S-->>C: error 404/10037 no message found
    C->>P: PUB ttl.a 4
    P->>E: 发布前清理（无消息）；js_store_message seq=last_seq+1=4
    S-->>C: PubAck seq4；之后再 INFO 仍按上述边界
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| max_age config 与 duplicate_window 默认 | `StreamConfig` max_age/default duplicate_window=min(120s,max_age) | `js_parse_create` `default_duplicate_window` 按 max_age 计算；0/null 分支一致 | `tests/jetstream.rs` 15 个测试；`jetstream_ttl.py`；`nats_py_jetstream_ttl.py` |
| 消息存储时间与惰性过期 | stream TTL timer/store expiration | `JsMessage.published_at: Instant`；`js_expire_stream` 在所有 JS API 顶部、发布前、consumer next/push 前调用 | Rust `tokio::time::sleep` 后 state/GET；差分 immediate/expired/after-publish/second-expire；nats-py max_age=0.6 sleep0.9 |
| 过期后 state 边界 | 空流 first_seq=last_seq+1、first_ts zero、last_ts 保留、无 num_subjects/num_deleted | `js_expire_stream` 空 messages 分支设置 first_seq/first_ts；`js_state` 依据 remaining 生成 | Rust/差分归一化 state（messages/first/last/num_subjects/num_deleted/bytes_nonzero/时间存在性）；nats-py state 断言 |
| 过期消息 GET 404 | stream store 找不到 | 过期清理后 `js_find_message`→None；`js_error` 404/10037/no message found | Rust seq1/seq3 断言；差分 `ttl-get-expired-1/3`；nats-py NotFoundError |
| 过期后新发布 seq 续接 | next_seq=last_seq+1，不复用旧 seq | `js_store_message` 用 `next_seq`（未回退）存 seq4；first/last 更新 | Rust/差分 `ttl-pub-4`、`ttl-after-publish-state`；nats-py publish seq4 + state |
| 再次过期边界 | first_seq=last_seq+1=5、last_seq4 | 同一 `js_expire_stream` 逻辑；`last_seq` 不重置 | Rust/差分 `ttl-after-second-expire-state`；nats-py second_expired_state |

**差分结果**：`tests/differential/jetstream_ttl.py` 共 **11 个归一化事件**：
`ttl-create-config`、`ttl-pub-1`、`ttl-pub-2`、`ttl-pub-3`、`ttl-immediate-state`、
`ttl-expired-state`、`ttl-get-expired-1`、`ttl-get-expired-3`、`ttl-pub-4`、
`ttl-after-publish-state`、`ttl-after-second-expire-state`；全部与参考一致。
