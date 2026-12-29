# S107 JetStream `CONSUMER.NAMES`/`CONSUMER.LIST` 严格分页与解析顺序

**范围**：v0.471.0。上游依据：`server/jetstream_api.go` 的
`jsConsumerNamesRequest`、`jsConsumerListRequest`、`JSApiConsumersRequest`
与 `ApiPagedRequest`：

- 请求结构只有 `offset int`（无 `subject`）；
- 仅当 payload 首个非空白字节为 `{` 或 `[` 时解析 JSON；空体、`not-json`、
  `null` 等使用默认 `offset=0`；
- 请求解析发生在 stream 查找之前，因此损坏 JSON + 不存在 stream 返回解析错误，
  而非 404；
- strict 请求解码：
  - 未知字段 → 400/10025/"invalid JSON: json: unknown field ..."；
  - 截断 `{` → 400/10025/"invalid JSON: unexpected EOF"；
  - `offset` 必须为 Go int，类型错误 10025；
  - JSON 数组 unmarshal 到结构体 → 10025
    "cannot unmarshal array into Go value of type server.JSApiConsumersRequest"；
- `offset` 负数按 0 处理；超过 consumer 总数时夹到 total；
- 两 API 都只列出公开 consumer，按名称排序；名称上限 1024、列表上限 256；
- 非集群空消费者列表为 `[]`（结构体已初始化为非 nil slice），错误响应同样
  保留 `type/error/total0/offset0/limit0/consumers []`。

候选原先：

- 先查 stream 再解析请求，strict 错误被 404 掩盖；
- 仅检查未知字段，未严格校验语法、数组、offset 类型；
- `offset` 用 `as_u64`，字符串/负数都当作 0；
- 错误响应手写两套，未统一。

S107 新增 `JsConsumerPageRequest`、`js_parse_consumer_page_request(payload,
strict)` 与 `js_consumer_page_error`：

- 解析前移到 stream 查找之前；
- 非 JSON/空体返回 offset0；strict 处理未知字段、EOF、类型与数组错误；
- offset 使用 i64 后按 `max(offset, 0)` 归零并夹到 total；
- stream not found、解析错误都使用统一错误响应 shape；
- 原有名称/列表排序、1024/256 上限与 consumer 列表内容保持。

| 上游 | nats-rs |
|---|---|
| `JSApiConsumersRequest{Offset int}` | `JsConsumerPageRequest{offset:i64}` |
| 非 JSON/空体 → 默认 offset0 | `js_is_json_object_or_array` 判断 |
| 解析先于 stream 查找 | 先 parser，再 lookup stream |
| strict 未知字段/EOF/数组/类型 10025 | 对应错误/shape 统一 |
| offset 负数 0、超 total 夹取 | `max(offset,0)` + `min(offset,total)` |
| 名称排序、1024/256 上限 | 保持 |
| 空/错误 consumers 为 [] | 成功 Vec 为空与错误 helper 均输出 [] |

## 1. 业务流程图

```mermaid
flowchart LR
    A["S107 创建 stream 与 durable C1/C2/C3"] --> B["typed consumer_names() 排序 → C1/C2/C3"]
    B --> C["NAMES offset1 → C2/C3；offset10 → offset3/空数组"]
    C --> D["NAMES offset -1 与 not-json → C1/C2/C3"]
    D --> E["LIST offset1 → C2/C3；offset10 → 空列表；not-json → 全部"]
    E --> F["NAMES/LIST unknown/offset 类型/数组/截断 → 10025"]
    F --> G["不存在 stream + 损坏 JSON → 10025（解析先于 lookup）"]
    G --> H["不存在 stream + {} → 404/10059 stream not found"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["CONSUMER.NAMES / LIST"] --> B{"首非空白为 { 或 ["}
    B -- "否" --> C["默认 offset=0"]
    B -- "是" --> D{"JSON 可解析?"}
    D -- "否" --> E["strict EOF → unexpected EOF；否则 Go 语法 → 10025"]
    D -- "是" --> F{"strict 未知字段?"}
    F -- "是" --> G["10025 unknown field"]
    F -- "否" --> H["校验 offset int"]
    H --> I{"类型合法?"}
    I -- "否" --> J["10025 JSApiConsumersRequest.offset int"]
    I -- "是" --> K["offset=max(offset,0)"]
    C --> L["查找 stream"]
    K --> L
    L --> M{"存在?"}
    M -- "否" --> N["404/10059 + 分页字段/consumers[]"]
    M -- "是" --> O["消费者名称排序；total"]
    O --> P["offset=min(offset,total)"]
    P --> Q["NAMES: 最多1024"]
    P --> R["LIST: 最多256"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["API payload"] --> B["isJSONObjectOrArray"]
    B --> C["strict parser"]
    C --> D["JsConsumerPageRequest.offset"]
    D --> E["max(0) → usize"]
    F["stream.consumers keys"] --> G["排序/总数"]
    E --> H["min(offset,total)"]
    G --> H
    H --> I["NAMES 字符串数组"]
    H --> J["LIST ConsumerInfo 数组"]
    I --> K["total/offset/limit1024"]
    J --> L["total/offset/limit256"]
    C --> M["解析错误 → type/error/total0/offset0/limit0/consumers[]"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats Client
    participant H as jsConsumerNamesRequest/jsConsumerListRequest
    participant U as s.unmarshalRequest
    participant S as stream
    C->>H: NAMES {"offset":1}
    H->>U: strict decode JSApiConsumersRequest
    U-->>H: req{Offset:1}
    H->>S: lookup stream → consumers C1/C2/C3
    S-->>H: sorted public consumers
    H-->>C: total3/offset1/limit1024/consumers[C2,C3]
    C->>H: NAMES MISSING "{"
    H->>U: decode unexpected EOF
    U-->>H: error
    H-->>C: 400/10025 → 不查 stream
    C->>H: NAMES MISSING {}
    H->>U: req{Offset:0}
    H->>S: lookup MISSING
    S-->>H: not found
    H-->>C: 404/10059 + consumers[]
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats Client
    participant H as handle_js_api
    participant P as js_parse_consumer_page_request
    participant S as JsStream map
    C->>H: NAMES {"offset":1}
    H->>P: parse(payload, strict)
    P-->>H: JsConsumerPageRequest{offset:1}
    H->>S: lookup S107 → consumers C1/C2/C3
    S-->>H: sorted names
    H-->>C: total3/offset1/limit1024/consumers[C2,C3]
    C->>H: NAMES MISSING "{"
    H->>P: parse → unexpected EOF
    P-->>H: 10025
    H-->>C: error response（未 lookup）
    C->>H: NAMES MISSING {}
    H->>P: offset0
    H->>S: lookup MISSING → None
    H-->>C: 404/10059 + consumers[]
```

## 6. 官方差分与结果

- 新增 websocket 官方差分 `consumer_names_list_validation_matches_reference_nats_server`：
  - 创建 stream S107 与 durable pull consumers C1/C2/C3；
  - typed `stream.consumer_names()` 收集并排序得到 C1/C2/C3；
  - NAMES offset1 → total3/offset1/limit1024/consumers [C2,C3]；offset10 →
    offset3/consumers[]；offset -1 与 `not-json` → 全部；
  - LIST offset1 → offset1/limit256/names [C2,C3]；offset10 →
    offset3/names[]；`not-json` → 全部；
  - NAMES unknown、offset string、数组、截断 → 10025 与 names 错误 shape；
    LIST offset float、数组 → 10025 与 list 错误 shape；
  - `CONSUMER.NAMES.MISSING` + 损坏 JSON → 10025（解析先于 stream 查找）；
    `{}` → 404/10059 stream not found 且 consumers[]。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致；LIST 成功响应
  仅汇总 type/total/offset/limit/config.durable_name，规避运行时字段差异。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s110-runtime`，无 WSL/Kiri；结果：Rust
  **511 passed / 0 failed**，lib **76**，WebSocket **73**，参考差分
  **349 passed / 0 failed，988 normalized events**（official async-nats
  **346** + raw/进程 3），107 场景 / 535 图。证据在
  `artifacts/verification/v0.471.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.471.0`
  （4,319,232 字节）。
- 托管 CI 原生 Windows `main` run 52484903136、标签 `v0.471.0` run
  52484911391 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅单账户 memory stream 的 CONSUMER.NAMES/LIST；未覆盖 file store、集群复制、
  跨账户、trace、atomic/batch、真实 scatter/gather、offline/missing。
- 未覆盖 `strict=false` 官方差分、超过 1024/256 大分页、完整 ConsumerInfo
  字段与运行时 ts 比较、ephemeral consumer 名称/过滤交互、内部 consumer
  可见性差异。
- 未覆盖 LIST 的 `offline`/`missing` 字段、consumer 创建/删除并发与排序竞态。
- 其余 STREAM.INFO deleted_details/subjects_filter/分页、schedule、
  sourced/mirror、limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言
  矩阵、集中重构、性能 A/B 后置门禁不启动。
