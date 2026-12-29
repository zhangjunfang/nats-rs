# S103 JetStream `STREAM.MSG.DELETE` 请求解析与错误语义

**范围**：v0.467.1。上游依据：`server/jetstream_api.go` 的
`jsMsgDeleteRequest`、`s.unmarshalRequest`、`isEmptyRequest`：

- 空请求（长度 0）、`{}` 或解析后为空对象的请求 → 400/10003/"bad request"；
- JetStream 默认 strict 请求解码：
  - 未知字段 → 400/10025/"invalid JSON: json: unknown field \"字段名\""；
  - 语法错误（如截断 `{`）→ 400/10025/"invalid JSON: unexpected EOF"；
  - `seq` 类型不是 uint64、`no_erase` 类型不是 bool、负数或非法类型 →
    400/10025/"invalid JSON: json: cannot unmarshal ... into Go struct field
    JSApiMsgDeleteRequest...."；
  - 非 strict 配置回退 `json.Unmarshal`，未知字段被忽略；
- 合法请求的 `seq` 缺省/`null` 为 0；`no_erase` 缺省/`null` 为 false；
- 删除不存在或零序列 → 400/10043/"sequence {seq} not found"；
- 删除存在消息成功，返回 type 与 `success: true`；删除 first_seq 时推进
  first_seq；存在 pending consumer 条目时按上游 `decStreamPending` 移除；
- 删除前先解析请求，再查 stream；sealed 返回 10109、deny_delete 返回
  500/10057。

候选原实现对空请求和缺失 `seq` 一律返回 10003/"sequence number is required"，
对不存在序列返回 404/10037/"no message found"，并且使用宽松 JSON 解析，
忽略未知字段、接受错误类型后按 0 处理。S103 新增
`js_parse_msg_delete_request(payload, strict)`：

- 先判断空请求/空对象，再按 `shared.config.jetstream_strict` 执行严格或宽松解码；
- strict 时用 `JsOrderedJsonObject` 保留字段顺序检查未知字段，字段名按 Go
  `encoding/json` 的大小写不敏感规则匹配 `seq`/`no_erase`；
- 生成上游一致的 10003/10025/10043 错误描述；
- 处理流程改为先解析请求、再查找 stream、再执行 sealed/deny_delete 检查；
- 删除存在消息成功，删除失败返回 10043。

| 上游 | nats-rs |
|---|---|
| 空体/空对象 → 10003 bad request | 长度 0、`{}`、解析后空对象 → 10003 |
| strict decoder 拒绝未知字段 | `JsOrderedJsonObject` 检查 `seq`/`no_erase` 外字段 → 10025 |
| strict 截断 JSON → `unexpected EOF` | `error.is_eof()` + strict → 10025 `unexpected EOF` |
| 字段类型错误 → 10025 Go 文案 | 校验 uint64/bool，生成 `JSApiMsgDeleteRequest.<field>` 文案 |
| `seq` 缺省 0、`no_erase` 缺省 false | 缺省/null 默认值 |
| 不存在序列 → 400/10043 sequence N not found | 400/10043 同文案 |
| 成功响应 type + success | type + `success: true` |
| first_seq 删除推进、pending 终止 | 既有 first_seq/pending 逻辑保持 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["S103 memory stream 发布 seq1/2/3"] --> B["typed delete seq2 → success"]
    B --> C["状态 messages2 first1 last3"]
    C --> D["typed delete seq2 再次 → 10043 sequence 2 not found"]
    D --> E["空体 / {} / 空白空对象 → 10003 bad request"]
    E --> F["seq=0 或仅未知请求字段 → 10025 unknown field"]
    F --> G["seq 字符串/负数、no_erase 字符串 → 10025 类型错误"]
    G --> H["截断 JSON → 10025 unexpected EOF"]
    H --> I["no_erase=true 删除 seq1 → 状态 1/3/3"]
    I --> J["含未知字段 extra 的请求被拒 → 状态不变"]
    J --> K["typed delete seq3 → 状态 0/4/3"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["收到 STREAM.MSG.DELETE"] --> B{"空体或空对象?"}
    B -- "是" --> C["400/10003 bad request"]
    B -- "否" --> D{"JSON 语法可解析?"}
    D -- "否" --> E["strict EOF → unexpected EOF；否则 Go 语法文案 → 10025"]
    D -- "是" --> F{"strict 模式?"}
    F -- "是" --> G{"存在 seq/no_erase 之外字段?"}
    G -- "是" --> H["400/10025 json: unknown field"]
    G -- "否" --> I["校验 seq(uint64) 与 no_erase(bool)"]
    F -- "否" --> I
    I --> J{"类型合法?"}
    J -- "否" --> K["400/10025 Go 类型错误文案"]
    J -- "是" --> L["查找 stream"]
    L --> M{"存在?"}
    M -- "否" --> N["404/10059 stream not found"]
    M -- "是" --> O{"sealed / deny_delete?"}
    O -- "sealed" --> P["400/10109"]
    O -- "deny_delete" --> Q["500/10057"]
    O -- "否" --> R{"消息存在?"}
    R -- "否" --> S["400/10043 sequence N not found"]
    R -- "是" --> T["删除消息/pending，推进 first_seq，success"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["API 请求字节"] --> B["空请求检测"]
    B --> C["serde_json Value 语法/类型解析"]
    C --> D["JsOrderedJsonObject 字段顺序与未知字段"]
    D --> E["seq: u64 默认 0；no_erase: bool 默认 false"]
    E --> F["stream 查找 / sealed / deny_delete"]
    F --> G{"messages.remove(seq)"}
    G -- "失败" --> H["400/10043 sequence N not found"]
    G -- "成功" --> I["first_seq/first_ts 更新；consumer.pending 移除"]
    I --> J["success response"]
    C --> K["语法错误 → 10025"]
    D --> L["未知字段 → 10025"]
    E --> M["类型错误 → 10025"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats Client/Stream
    participant H as jsMsgDeleteRequest
    participant U as s.unmarshalRequest
    participant S as stream
    C->>H: STREAM.MSG.DELETE.S103 {"seq":2}
    H->>U: strict decoder, DisallowUnknownFields
    U-->>H: JSApiMsgDeleteRequest{Seq:2}
    H->>S: eraseMsg(2) / removeMsg(2)
    S-->>H: removed=true
    H-->>C: success type + success=true
    C->>H: {"seq":2} 再次
    H->>U: 解析成功
    H->>S: removeMsg(2)
    S-->>H: removed=false
    H-->>C: 400/10043 sequence 2 not found
    C->>H: {} 或空体
    H-->>C: 400/10003 bad request
    C->>H: {"extra":true}
    H->>U: DisallowUnknownFields
    U-->>H: json: unknown field "extra"
    H-->>C: 400/10025 invalid JSON
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats Client/Stream
    participant H as handle_js_api
    participant P as js_parse_msg_delete_request
    participant S as JsStream
    C->>H: STREAM.MSG.DELETE.S103 {"seq":2}
    H->>P: parse(payload, strict)
    P->>P: 空请求；严格未知字段/类型检查
    P-->>H: Ok((seq=2, no_erase=false))
    H->>S: lookup + sealed/deny checks
    H->>S: messages.remove(2)
    S-->>H: Some(message)
    H-->>C: {"type":...,"success":true}
    C->>H: {"seq":2} 再次
    H->>P: 解析成功
    H->>S: messages.remove(2)
    S-->>H: None
    H-->>C: 400/10043 sequence 2 not found
    C->>H: {"extra":true}
    H->>P: strict 顺序字段检查
    P-->>H: 10025 json: unknown field "extra"
    H-->>C: 400/10025 invalid JSON
```

## 6. 官方差分与结果

- 新增 websocket 官方差分 `jetstream_msg_delete_errors_match_reference_nats_server`：
  - 发布 seq1/2/3；typed `delete_message(2)` 成功，状态 `2/1/3`；
    再次删除 seq2 返回 `10043/"sequence 2 not found"`，状态不变；
  - 空体、`{}`、`" { } "` 均返回 400/10003/"bad request"；
  - `{"seq":0}` 返回 10043/"sequence 0 not found"；`{"unknown":true}` 在严格
    解码下返回 10025/"json: unknown field \"unknown\""，状态不变；
  - `{"seq":"2"}`、`{"seq":-1}`、`{"seq":2,"no_erase":"no"}` → 10025 Go 字段类型错误；
  - `{` → 10025/"invalid JSON: unexpected EOF"；
  - `{"seq":1,"no_erase":true}` 成功，状态 `1/3/3`；
  - `{"seq":3,"extra":true}` 被严格未知字段检查拒绝，状态保持；
  - typed 删除 seq3 成功，最终 `0/4/3`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致；候选直接断言
  成功删除状态、错误码/描述、first_seq 与最终状态。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s106-runtime`，无 WSL/Kiri；结果：Rust
  **507 passed / 0 failed**，lib **76**，WebSocket **69**，参考差分
  **345 passed / 0 failed，984 normalized events**（official async-nats
  **342** + raw/进程 3），103 场景 / 515 图。证据在
  `artifacts/verification/v0.467.1/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.467.1`
  （4,293,632 字节）。
- 托管 CI 原生 Windows `main` run 52460548459、标签 `v0.467.1` run
  52460556834 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅单账户 memory stream、官方 async-nats typed `delete_message` 与
  `Client::request` 的 MSG.DELETE 请求；未覆盖 file store、集群复制、跨账户、
  trace、atomic/batch、真实 erased 数据布局与磁盘清理。
- 未覆盖 `no_erase` 对真实文件存储擦除行为的差异；memory 实现仅保留原有移除
  语义。未覆盖 strict=false 配置下的未知字段回退（实现按配置分支，但本轮只
  差分默认 strict=true）。
- 未覆盖 MSG.DELETE 对 rate reservation 已选中 pmsg 的竞态、push consumer
  重投递、subject delete marker、consumer ack_floor/num_pending 全字段与集群
  proposal。
- 其余 JetStream schedule、sourced/mirror、limits 与 P0/Connz/TLS/JWT/operator/
  多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4
  1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
