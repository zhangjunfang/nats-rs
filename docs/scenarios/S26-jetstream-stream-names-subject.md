# S26 STREAM.NAMES subject 发现：按主题查找 Stream 与无 stream 订阅

**范围**：在 S17 的 `STREAM.NAMES.<stream>`（分页名称列表）基础上，补齐上游
`STREAM.NAMES` 的 subject 查询和空结果分页语义：
- 请求：`{}`、`{"offset":n}` 或 `{"subject":"<subject-or-filter>","offset":n可选}`；
  `offset` 与 `subject` 可同时出现；其他字段（如 `limit`）返回
  `400 / err_code 10025 / invalid JSON: json: unknown field "limit"` 错误骨架；
- subject 过滤：
  - 对已排序的 Stream 名称集合，保留“其配置 subjects 中任一 pattern 能匹配请求 subject”的 Stream；
  - 匹配使用已声明的 NATS subject filter 语义：`*` 单 token、`>` 末尾多 token；
    请求 subject 也可以是通配形式（如 `orders.*`）；
  - 例：Streams ORDERS=`orders.*`、AUDIT=`audit.*`、EVENTS=`events.>`、
    MULTI=`m.*,multi.*`：
    - `subject=orders.new` → total1、offset0、limit1024、streams `["ORDERS"]`；
    - `subject=orders.new.x` → total0、offset0、streams `null`（`orders.*` 不匹配更深 token）；
    - `subject=audit.new` → `["AUDIT"]`；
    - `subject=events.a.b` → `["EVENTS"]`；
    - `subject=m.x` / `subject=multi.a` → `["MULTI"]`；
    - `subject=orders.*` → `["ORDERS"]`；
    - `subject=unknown.x` → total0、streams `null`；
- 分页/空值：
  - 过滤后名称排序；`total` 为过滤后总数；`limit=1024`；
  - **offset 钳制到 total**（过滤前 offset=10、total4 → offset4、streams null）；
    subject 过滤后将 offset 钳制到过滤后的 total（subject=orders.new offset1、total1 →
    offset1、streams null）；
  - 空结果 `streams` 序列化为 JSON `null`（不是 `[]`）；非空为名称数组；
  - 未知字段错误骨架 `total=0,offset=0,limit=0,streams=null`；
- nats-py 2.17.0 `js.find_stream_name_by_subject(subject)`：
  - `orders.new→ORDERS`、`audit.new→AUDIT`、`events.a.b→EVENTS`、`m.x/multi.a→MULTI`；
  - `unknown.x` 抛 `NotFoundError`（响应 streams null → 客户端找不到）；
- `js.subscribe("orders.new")` **不传 stream**：
  - 先 `find_stream_name_by_subject` 发现 ORDERS，再自动创建 ephemeral push consumer
    (`ephemeral_N`) / SUB deliver_subject；发布 orders.new=hello 后 `next_msg` 收到
    subject/data/reply `$JS.ACK.ORDERS....`，`msg.ack()` 成功并可退订。

**不包含 / 声明限制**：
- 仅 `STREAM.NAMES` 增加 subject 查询；`STREAM.LIST` 的 offset/limit 行为不在 S26 扩展；
- 不支持按 subject 过滤 STREAM.LIST、CONSUMER.LIST/NAMES；不支持正则/多 subject 数组查询；
- subject 过滤的“流 subjects 与请求 filter 的完整交集算法”只覆盖有效 NATS filter 形式
  （`*`/`>` 的同向匹配），不覆盖 mirror/source/import/republish/transform 等复杂来源；
- `js.subscribe` 自动发现只验证 ephemeral push、explicit ack、单消息交付/ACK；
  不覆盖 durable 自动发现、queue/ordered/flow control/heartbeat 等（见既有场景边界）；
- 仍缺 max_bytes、后台 TTL timer、KV direct 高级、file/Raft/集群、MQTT、WebSocket、
  nkey/JWT/operator、多账户、完整配置/热重载、`/subsz` 等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 ORDERS(orders.*), AUDIT(audit.*), EVENTS(events.>), MULTI(m.*,multi.*)"] --> B["STREAM.NAMES subject=orders.new → ['ORDERS'] total1"]
    B --> C["subject=orders.new.x → total0 streams null"]
    B --> D["subject=events.a.b → ['EVENTS']；m.x/multi.a → ['MULTI']"]
    B --> E["offset=10（total4）→ offset4 streams null；subject offset1 → offset1 streams null"]
    A --> F["find_stream_name_by_subject('orders.new') → ORDERS；unknown.x → NotFoundError"]
    F --> G["js.subscribe('orders.new')（无 stream）→ ephemeral push consumer"]
    G --> H["发布 orders.new=hello → next_msg 收到并 ACK → 退订"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    API(["$JS.API.STREAM.NAMES 请求"]) --> R["解析 JSON 对象；空 payload→{}"]
    R --> UF{"存在 offset/subject 之外的字段?"}
    UF -- "是" --> ERR["400/10025 invalid JSON: json: unknown field ...；total0 offset0 limit0 streams null"]
    UF -- "否" --> SORT["state.js_streams keys 排序"]
    SORT --> SUB{"请求含 subject?"}
    SUB -- "是" --> FILTER["保留 stream：subjects 任一 pattern 满足 subject_matches_filter(请求subject, pattern)"]
    SUB -- "否" --> ALL["全部 Stream"]
    FILTER --> TOTAL["total=过滤后数量；offset=min(请求offset,total)；take(1024)"]
    ALL --> TOTAL
    TOTAL --> EMPTY{"slice 为空?"}
    EMPTY -- "是" --> NULL["streams: null"]
    EMPTY -- "否" --> ARR["streams: [名称...]"]
    NULL --> RESP["stream_names_response {total,offset,limit:1024,streams}"]
    ARR --> RESP
    DISCOVER(["nats-py find_stream_name_by_subject(subject)"]) --> REQ["发送 STREAM.NAMES {subject}"]
    REQ --> RESP
    RESP --> PICK["streams 非空→streams[0]；null/空→NotFoundError"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    CFG["JsStream.subjects：orders.* / audit.* / events.> / m.* / multi.*"] --> MATCH["subject_matches_filter(请求 subject, pattern)"]
    REQ["{subject:'orders.new', offset:n}"] --> MATCH
    MATCH --> NAMES["排序/过滤后的 Stream 名称 Vec<String>"]
    NAMES --> PAGE["total=len；offset=min(offset,total)；skip(offset).take(1024)"]
    PAGE --> JSON["streams 为空→JSON null，否则名称数组；limit=1024"]
    JSON --> RESP["stream_names_response"]
    RESP --> CLIENT["nats-py find_stream_name_by_subject → streams[0] 或 NotFoundError"]
    CLIENT --> SUB["subscribe：无 stream 时自动用发现结果创建 ephemeral consumer"]
    CFG --> MATCH
```

口径/差异：

- 请求 subject 按 NATS filter 语法匹配 Stream 的 pattern；`orders.*` 只能匹配 2 token，
  因此 `orders.new.x` 对 ORDERS=`orders.*` 返回空（`null`）；
- filters 支持多 pattern 的 Stream（MULTI= m.\*,multi.\*）；请求 `m.x` 或 `multi.a` 都命中 MULTI；
- offset 在 subject 过滤后的集合上钳制；小 offset 返回切片，大 offset 返回 offset=total 且 streams null；
- 空 streams 是 `null` 而非 []；错误响应也保留 `streams:null`（与参考有效/错误路径一致）；
- 过滤后的 `total` 是命中 Stream 数，不是全局 Stream 总数；
- 响应无动态时间字段；名称排序稳定；`created/ts` 不涉及。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端
    participant S as nats-server JetStream
    C->>S: STREAM.CREATE.ORDERS orders.* / AUDIT audit.* / EVENTS events.> / MULTI m.*,multi.*
    C->>S: STREAM.NAMES {"subject":"orders.new"}
    S-->>C: stream_names_response total1 offset0 limit1024 streams[ORDERS]
    C->>S: STREAM.NAMES {"subject":"orders.new.x"}
    S-->>C: total0 streams null
    C->>S: STREAM.NAMES {"offset":10}
    S-->>C: total4 offset4 limit1024 streams null
    C->>S: STREAM.NAMES {"subject":"orders.new","offset":1}
    S-->>C: total1 offset1 streams null
    C->>S: STREAM.NAMES {"subject":"orders.new","limit":1}
    S-->>C: error 400/10025 unknown field "limit"；streams null
    C->>S: find_stream_name_by_subject orders.new（同一 STREAM.NAMES subject 请求）
    S-->>C: streams[ORDERS] → ORDERS
    C->>S: js.subscribe("orders.new")（无 stream）
    C->>S: CONSUMER.CREATE.ORDERS ephemeral（filter orders.new, deliver_subject inbox）
    S-->>C: consumer_create_response(name=随机 ephemeral)
    C->>S: SUB inbox
    S-->>C: 已发布 orders.new=hello 的 MSG（$JS.ACK.ORDERS...）
    C->>S: ACK / UNSUB
```

上游依据：`server/jetstream_api.go` 的 `jsStreamNamesRequest`（Subject 字段）、
stream 名称过滤/排序/offset 截断、空 slice JSON null 语义（Go nil slice）；
nats-py `JetStreamManager.find_stream_name_by_subject`（STREAM.NAMES + subject）、
`JetStreamContext.subscribe` 无 stream 时先发现 Stream。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端
    participant P as client_task PUB
    participant H as handle_js_api STREAM.NAMES
    participant M as State.js_streams
    C->>P: PUB $JS.API.STREAM.NAMES reply=_INBOX {"subject":"orders.new"}
    P->>H: 解析 offset/subject；允许字段 offset、subject
    H->>M: keys 排序；对每个 stream.subjects 任一 pattern 执行 subject_matches_filter
    H-->>C: total1 offset0 limit1024 streams[ORDERS]
    C->>P: PUB STREAM.NAMES {"subject":"orders.new.x"}
    H-->>C: total0 offset0 streams null
    C->>P: PUB STREAM.NAMES {"offset":10}
    H->>M: total4；offset=min(10,4)=4；slice空 → streams null
    C->>P: PUB STREAM.NAMES {"subject":"orders.new","limit":1}
    H-->>C: error 400/10025 unknown field "limit"；streams null
    C->>P: find_stream_name_by_subject("orders.new") → ORDERS；subscribe(无 stream)
    P->>M: 发现 ORDERS；创建 ephemeral push consumer；SUB inbox 触发存量/新消息交付
    M-->>C: MSG orders.new hello；ACK 更新 pending
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| STREAM.NAMES subject 过滤（pattern 与请求 subject/filter 匹配） | `jsStreamNamesRequest` Subject 字段/stream subject set | `STREAM.NAMES` 分支：subject 存在时对每个 Stream 的 subjects 任一 pattern 调用 `subject_matches_filter(subject, pattern)` | `tests/jetstream.rs` 17 个测试；`jetstream_stream_names_subject.py` 14 个事件；`nats_py_jetstream_stream_discovery.py` |
| total=过滤后数量、排序、limit1024 | stream names response | 先排序后过滤；total=过滤后 len；limit1024 | Rust/差分 all/offset/subject 响应；nats-py find_stream_name_by_subject(多 subject) |
| offset clamp、空 streams null | filter后 slice；nil slice→null | `offset=min(offset,total)`（STREAM.NAMES）；空 slice 时 `Value::Null` | Rust/差分 offset10、subject offset1；nats-py unknown.x |
| 未知字段 limit 错误骨架 | 400/10025 unknown field；streams null | 错误 JSON：type/error/total0/offset0/limit0/streams null（is_names） | Rust/差分 subject-limit-error；Rust 断言 |
| 无 stream 订阅自动发现 | find_stream_name_by_subject → STREAM.NAMES | subject 过滤响应 streams[0]；nats-py 用该名创建 ephemeral push consumer | 差分 subject；nats-py subscribe("orders.new") 接收 hello 并 ACK；Rust ephemeral+push |
| 既有 STREAM.NAMES offset1 / LIST 分页回归 | S17 场景 | 共用分支但 LIST 不参与 subject；offset1 结果不变 | 既有 S17 admin 差分 + S26 all/offset1 回归 |

**差分结果**：`tests/differential/jetstream_stream_names_subject.py` 共 **14 个归一化事件**：
`stream-names-all`、`stream-names-offset-1`、`stream-names-offset-10`、
`stream-names-subject-orders`、`stream-names-subject-orders-deep`、
`stream-names-subject-audit`、`stream-names-subject-unknown`、
`stream-names-subject-events-deep`、`stream-names-subject-m`、`stream-names-subject-multi`、
`stream-names-subject-offset-0`、`stream-names-subject-offset-1`、
`stream-names-subject-wildcard`、`stream-names-subject-limit-error`；全部与参考一致。

**互操作**：`nats_py_jetstream_stream_discovery.py` 在参考与候选均通过：
find_stream_name_by_subject 五种主题映射与 unknown NotFoundError、STREAM.NAMES subject 响应、
无 stream 的 `js.subscribe("orders.new")` 收到 hello 并可 ACK/退订。
*** End Patch
