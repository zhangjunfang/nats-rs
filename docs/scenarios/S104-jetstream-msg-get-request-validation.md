# S104 JetStream `STREAM.MSG.GET` 请求校验、`no_hdr` 与 `start_time`

**范围**：v0.468.0。上游依据：`server/jetstream_api.go` 的
`jsMsgGetRequest`、`s.unmarshalRequest`、`JSApiMsgGetRequest`：

- 空请求、`{}`、解析后为空对象 → 400/10003/"bad request"；
- strict 请求解码：
  - 未知字段 → 400/10025/"invalid JSON: json: unknown field \"字段\""；
  - 截断 JSON → 400/10025/"invalid JSON: unexpected EOF"；
  - 字段类型错误 → 400/10025 Go 字段文案（如 `JSApiMsgGetRequest.seq`）；
- `batch > 0` 或 `max_bytes > 0` → 10003/"bad request"；
- 选择器互斥规则：
  - `seq > 0` 与 `last_by_subj` 不能同时设置；
  - `seq == 0`、`last_by_subj` 空、`next_by_subj` 空、`start_time` 未设置 →
    10003；
  - `seq > 0` 与 `start_time` 不能同时设置；
  - `start_time` 与 `last_by_subj` 不能同时设置；
  - `last_by_subj` 与 `next_by_subj` 不能同时设置；
- 成功选择：
  - `seq` → 精确序列；
  - `next_by_subj` → 从 `seq`（缺省 0）起首条匹配 subject filter 的消息；
  - `last_by_subj` → 该 subject 的最后一条消息；
  - `start_time` → `GetSeqFromTime` 得到的序列，再按上述分支选择；
  - 未找到 → 404/10037/"no message found"；
- 响应 `message` 默认含 `hdrs`；`no_hdr=true` 时省略；
- `up_to_seq`/`up_to_time`/`multi_last` 在单条 MSG.GET 中被上游解析但不影响选择；
- 请求解析与 batch/冲突检查先于 stream 查找。

候选原先直接调用 `js_get_message` 宽松解析，然后把 `{}`/空请求都映射为
404/10037；缺少 batch/max_bytes/冲突校验、strict 类型/未知字段处理、
`no_hdr` 与 `start_time`。S104 新增：

- `JsMsgGetRequest` 与 `js_parse_msg_get_request(payload, strict)`：
  - 空请求/空对象 → 10003；
  - strict 截断 JSON → 10025 `unexpected EOF`；
  - `JsOrderedJsonObject` 顺序检查未知字段；所有已知字段按 Go 字段名
    大小写不敏感匹配；
  - `seq`/`up_to_seq` uint64、`batch`/`max_bytes` int、字符串字段、
    `no_hdr` bool、`start_time`/`up_to_time` `time.Time`、`multi_last` 类型校验；
- 先完成 batch/max_bytes 与选择器互斥校验，再查找 stream；
- `start_time` 经 RFC3339 解析后由 `js_msg_get_start_sequence` 找到首条时间
  不早于起点的消息；无匹配返回 `last_seq + 1`，最终映射到 10037；
- `no_hdr=true` 时不写 `hdrs` 字段。

| 上游 | nats-rs |
|---|---|
| 空体/空对象 → 10003 | 判定空请求、`{}`、解析后空对象 → 10003 |
| strict 未知字段 → 10025 | `JsOrderedJsonObject` 字段顺序检查已知字段列表 |
| strict 截断 → `unexpected EOF` | `error.is_eof()` + strict → 10025 |
| `seq` uint64、`batch` int、`no_hdr` bool 等类型校验 | 字段级 helper 生成 `JSApiMsgGetRequest.<field>` 文案 |
| batch/max_bytes > 0 → 10003 | 同一分支拒绝 |
| 五种选择器冲突 → 10003 | 同一互斥条件 |
| `no_hdr` 省略 `hdrs` | 响应仅非 `no_hdr` 且 header 存在时写入 `hdrs` |
| `start_time` 用 `GetSeqFromTime` 选序列 | `js_msg_get_start_sequence` 按 RFC3339 消息时间选首条 ≥ 起点 |
| 未找到 → 404/10037 | 未找到 → 404/10037 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["S104 memory stream 发布"] --> B["seq1 s104.a 带 X-Keep:v；seq2 s104.b；seq3 s104.a 带 X-Keep:v3"]
    B --> C["typed get_raw_message(1) → seq1/one/X-Keep v"]
    C --> D["typed get_raw_message(99) → 10037 no message found"]
    D --> E["first s104.a from1 → seq1；from2 → seq3"]
    E --> F["next s104.a → seq1；last s104.a → seq3"]
    F --> G["raw no_hdr=true → message 不含 hdrs"]
    G --> H["raw start_time=消息1时间 → seq1"]
    H --> I["start_time=2099 → 404/10037"]
    I --> J["空请求/冲突/batch/max_bytes → 10003"]
    J --> K["未知字段/类型/截断 → 10025"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.MSG.GET 请求"] --> B{"空体 / 空对象?"}
    B -- "是" --> C["400/10003 bad request"]
    B -- "否" --> D{"JSON 语法可解析?"}
    D -- "否" --> E["strict EOF → unexpected EOF；否则 Go 语法 → 10025"]
    D -- "是" --> F{"strict 未知字段?"}
    F -- "是" --> G["400/10025 unknown field"]
    F -- "否" --> H["校验已知字段类型"]
    H --> I{"类型合法?"}
    I -- "否" --> J["400/10025 Go 字段类型文案"]
    I -- "是" --> K{"batch>0 或 max_bytes>0?"}
    K -- "是" --> C
    K -- "否" --> L{"选择器冲突或没有选择器?"}
    L -- "是" --> C
    L -- "否" --> M["查找 stream"]
    M --> N{"存在?"}
    N -- "否" --> O["404/10059 stream not found"]
    N -- "是" --> P["按 seq / next_by_subj / last_by_subj / start_time 选消息"]
    P --> Q{"找到?"}
    Q -- "否" --> R["404/10037 no message found"]
    Q -- "是" --> S{"no_hdr?"}
    S -- "是" --> T["响应省略 hdrs"]
    S -- "否" --> U["响应含 hdrs"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["STREAM.MSG.GET JSON"] --> B["严格 JSON 解析"]
    B --> C["seq / last_by_subj / next_by_subj / start_time"]
    B --> D["batch / max_bytes"]
    B --> E["no_hdr / up_to_* / multi_last"]
    D --> F["batch/max_bytes 拒绝"]
    C --> G["选择器冲突校验"]
    G --> H["stream 查找"]
    H --> I["按 seq 精确查找"]
    H --> J["next_by_subj + subject filter"]
    H --> K["last_by_subj 末尾"]
    H --> L["start_time → 首条时间≥起点"]
    I --> M["StoredMsg"]
    J --> M
    K --> M
    L --> M
    M --> N{"no_hdr?"}
    N -- "是" --> O["subject/seq/data/time"]
    N -- "否" --> P["subject/seq/data/time/hdrs"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats Stream/Client
    participant H as jsMsgGetRequest
    participant U as s.unmarshalRequest
    participant S as stream/store
    C->>H: MSG.GET {"seq":1,"no_hdr":true}
    H->>U: strict decode JSApiMsgGetRequest
    U-->>H: req{Seq:1, NoHeaders:true}
    H->>S: LoadMsg(1)
    S-->>H: StoredMsg
    H-->>C: message 不含 hdrs
    C->>H: {"seq":1,"batch":1}
    H->>U: 解析成功
    H-->>C: 400/10003 bad request
    C->>H: {"start_time":"..."}
    H->>S: GetSeqFromTime
    S-->>H: seq1
    H->>S: LoadMsg(seq1)
    S-->>H: StoredMsg
    H-->>C: message 含 hdrs
    C->>H: {"seq":"1"}
    U-->>H: Go type error
    H-->>C: 400/10025 invalid JSON
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats Stream/Client
    participant H as handle_js_api
    participant P as js_parse_msg_get_request
    participant S as JsStream
    C->>H: MSG.GET {"seq":1,"no_hdr":true}
    H->>P: parse(payload, strict)
    P-->>H: Ok(JsMsgGetRequest{seq:1, no_header:true})
    H->>H: batch/max_bytes 与选择器冲突检查
    H->>S: messages.get(1)
    S-->>H: JsMessage
    H-->>C: message 不含 hdrs
    C->>H: {"seq":1,"batch":1}
    H->>P: 类型校验成功
    H-->>C: 400/10003 bad request
    C->>H: {"start_time":"..."}
    H->>P: 解析 start_time
    H->>S: js_msg_get_start_sequence
    S-->>H: seq1
    H->>S: messages.get(1)
    S-->>H: JsMessage
    H-->>C: message 含 hdrs
    C->>H: {"seq":"1"}
    P-->>H: 10025 Go 字段类型错误
    H-->>C: 400/10025 invalid JSON
```

## 6. 官方差分与结果

- 新增 websocket 官方差分 `jetstream_msg_get_validation_matches_reference_nats_server`：
  - 发布 seq1 `s104.a` header `X-Keep:v` payload one、seq2 `s104.b` two、
    seq3 `s104.a` header `X-Keep:v3` payload three；
  - typed `get_raw_message(1)` 返回 seq1/one/X-Keep v；
    `get_raw_message(99)` 返回 `no message found`；
    `get_first_raw_message_by_subject("s104.a",1/2)` 分别返回 seq1/seq3；
    `get_next_raw_message_by_subject("s104.a")` 返回 seq1；
    `get_last_raw_message_by_subject("s104.a")` 返回 seq3；
  - raw `{"seq":1}` 含 `hdrs`；`{"seq":1,"no_hdr":true}` 省略 `hdrs`；
  - 用独立请求取得 seq1 的 RFC3339 时间，`{"start_time":时间}` 返回 seq1；
    `{"start_time":"2099-01-01T00:00:00Z"}` 返回 404/10037；
  - 空体/`{}`/空白空对象、batch=1、max_bytes=1、seq+last_by_subj、
    seq+start_time、start_time+last_by_subj、last+next、空 last → 400/10003；
  - 未知字段 extra → 10025 unknown field；
  - seq 字符串、no_hdr 字符串、start_time number → 10025 Go 字段类型错误；
  - 截断 `{` → 10025 unexpected EOF。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致；比较事件时仅
  归一化移除响应 `message.time`（实际发布时间不同），其余字段、错误和状态
  全部比较。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s107-runtime`，无 WSL/Kiri；结果：Rust
  **508 passed / 0 failed**，lib **76**，WebSocket **70**，参考差分
  **346 passed / 0 failed，985 normalized events**（official async-nats
  **343** + raw/进程 3），104 场景 / 520 图。证据在
  `artifacts/verification/v0.468.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.468.0`
  （4,309,504 字节）。
- 托管 CI 原生 Windows `main` run 52466286750、标签 `v0.468.0` run
  52466296504 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅单账户 memory stream 的 MSG.GET；未覆盖 file store、集群复制、跨账户、
  trace、atomic/batch、真实索引式时间查找、被删除区间与时间相同多消息的完整
  `GetSeqFromTime` 边界。
- 未覆盖 `batch` 批量 MSG.GET 实现（上游单条 handler 直接拒绝 >0）；未覆盖
  `multi_last`/`up_to_seq`/`up_to_time` 的语义（上游单条 handler 中不参与
  选择，候选仅做字段类型校验）。
- 未覆盖 invalid RFC3339 的 Go `time.Parse` 精确文案、`strict=false` 官方
  差分、`last_by_subj` 通配符、DIRECT.GET 对照与本 API 的请求头/API level、
  跨账户或集群 proposal。
- 其余 schedule、sourced/mirror、limits 与 P0/Connz/TLS/JWT/operator/多账户/
  慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，
  1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
