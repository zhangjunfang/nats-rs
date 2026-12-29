# S108 JetStream `STREAM.DELETE`/`CONSUMER.INFO`/`CONSUMER.DELETE` 空请求校验

**范围**：v0.471.1。上游依据：`server/jetstream_api.go` 的
`jsStreamDeleteRequest`、`jsConsumerInfoRequest`、`jsConsumerDeleteRequest`
与 `isEmptyRequest`：

- `isEmptyRequest(req)` 判定：
  - `len(req) == 0` → true；
  - 精确 `{}` → true；
  - `json.Unmarshal(req, &any)` 成功且结果为 map 且长度为 0 → true；
  - 其余（无效 JSON、非空对象、数组、`null`、字符串、仅空白等）→ false；
- 三个 API 在查找/删除资源前检查空请求：
  - 非空 → 400/10038/"expected an empty request payload"；
  - 错误响应类型分别为 `stream_delete_response`、`consumer_info_response`、
    `consumer_delete_response`；
- `CONSUMER.INFO` 与 `CONSUMER.DELETE` 的上游代码都显式调用
  `NewJSNotEmptyRequestError`；`STREAM.DELETE` 同样在 lookup 前检查。

候选原先对三个 API 完全忽略 payload，导致带任意请求体也会成功查询或删除资源。
S108 新增 `js_is_empty_request(payload)` 并在：

- `STREAM.DELETE.`：删除 stream 之前；
- `CONSUMER.INFO.`：查询 stream/consumer 之前；
- `CONSUMER.DELETE.`：删除 consumer 之前；

返回上游一致的 10038 错误。空体、`{}`、空白包裹的空对象继续进入原流程。

| 上游 | nats-rs |
|---|---|
| `isEmptyRequest` 空体/精确 `{}`/空对象 | `js_is_empty_request` 同判定 |
| 非空 payload → 10038 | 三 API 统一返回 `expected an empty request payload` |
| 检查先于 lookup/delete | 在 stream/consumer 查找与删除前检查 |
| 空体/`{}`/空白空对象 → 正常处理 | 保持原 info/delete 成功路径 |
| 无效 JSON/数组/null/仅空白 → 非空 | serde 解析失败或非空 map → false → 10038 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["S108 stream + C1/C2/C3；辅助 S108B/S108C"] --> B["CONSUMER.INFO C1 + x/对象/数组/null/空格 → 10038"]
    B --> C["CONSUMER.INFO C1 + 空体/{}/空白空对象 → info 成功"]
    C --> D["CONSUMER.DELETE C1 + 非空 payload → 10038 且 C1 仍存在"]
    D --> E["分别用空体/{}/空白空对象删除 C1/C2/C3 → success"]
    E --> F["CONSUMER.NAMES → consumers []"]
    F --> G["STREAM.DELETE S108 + 非空 payload → 10038，stream 未删"]
    G --> H["S108B 空体、S108C {}、S108 空白空对象删除 → success"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.DELETE / CONSUMER.INFO / CONSUMER.DELETE"] --> B{"payload 长度 0?"}
    B -- "是" --> C["空请求 → 继续原流程"]
    B -- "否" --> D{"精确等于 {}?"}
    D -- "是" --> C
    D -- "否" --> E{"JSON 解析成功且为空对象?"}
    E -- "是" --> C
    E -- "否" --> F["400/10038 expected an empty request payload"]
    C --> G["查找/查询/删除资源"]
    G --> H["成功响应：info 或 success:true"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["API payload"] --> B["空体检查"]
    B --> C["精确 {} 检查"]
    C --> D["serde_json → Value"]
    D --> E["Value::Object 且为空"]
    E --> F{"任一为空?"}
    F -- "是" --> G["允许：继续 info/delete"]
    F -- "否" --> H["10038，类型对应 endpoint"]
    G --> I["stream/consumer 查询或删除"]
    I --> J["info JSON 或 success:true"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats Client
    participant H as jsConsumerInfoRequest
    participant I as isEmptyRequest
    participant S as consumer
    C->>H: CONSUMER.INFO S108 C1 {"x":1}
    H->>I: payload 非空
    I-->>H: false
    H-->>C: 400/10038 expected an empty request payload
    C->>H: CONSUMER.INFO S108 C1 "{}"
    H->>I: true
    H->>S: lookup consumer
    S-->>H: info
    H-->>C: consumer_info_response
    C->>H: CONSUMER.DELETE S108 C1 "x"
    H->>I: false
    H-->>C: 400/10038（未删除）
    C->>H: CONSUMER.DELETE S108 C1 空体
    H->>I: true
    H->>S: delete
    H-->>C: success:true
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats Client
    participant H as handle_js_api
    participant E as js_is_empty_request
    participant S as JsStream/Consumer
    C->>H: CONSUMER.INFO S108 C1 {"x":1}
    H->>E: payload
    E-->>H: false
    H-->>C: 400/10038（未 lookup）
    C->>H: CONSUMER.INFO S108 C1 "{}"
    H->>E: true
    H->>S: consumers.get(C1)
    S-->>H: info
    H-->>C: consumer_info_response
    C->>H: CONSUMER.DELETE S108 C1 "x"
    H->>E: false
    H-->>C: 400/10038（未删除）
    C->>H: CONSUMER.DELETE S108 C1 空体
    H->>E: true
    H->>S: remove C1
    H-->>C: success:true
```

## 6. 官方差分与结果

- 新增 websocket 官方差分 `stream_consumer_empty_request_validation_matches_reference_nats_server`：
  - 创建 S108 与 C1/C2/C3，以及 S108B/S108C；
  - `CONSUMER.INFO.S108.C1` 携带 `x`、`{"x":1}`、`[1]`、`null`、`" "`
    → 均为 400/10038，响应 type `consumer_info_response`；
  - 同 endpoint 空体、`{}`、` { } ` → info 成功（type/name/stream_name/
    durable_name 与官方一致）；
  - `CONSUMER.DELETE.S108.C1` 携带 `x`、非空对象、数组、`null`、空格
    → 10038，随后 C1 info 仍成功（未被误删）；
  - C1 空体、C2 `{}`、C3 ` { } ` 删除 → success:true；
    `CONSUMER.NAMES` 返回 consumers []；
  - `STREAM.DELETE.S108` 携带 `x`、非空对象、数组、`null` → 10038；
    S108 后续仍可用空白空对象成功删除；
  - S108B 空体、S108C `{}` 删除 → success:true；
  - S108 空白空对象 ` { } ` 删除 → success:true。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s111-runtime`，无 WSL/Kiri；结果：Rust
  **512 passed / 0 failed**，lib **76**，WebSocket **74**，参考差分
  **350 passed / 0 failed，989 normalized events**（official async-nats
  **347** + raw/进程 3），108 场景 / 540 图。证据在
  `artifacts/verification/v0.471.1/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.471.1`
  （4,319,744 字节）。
- 托管 CI 原生 Windows `main` run 52490221870、标签 `v0.471.1` run
  52490232910 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅单账户 memory stream 的三 API；未覆盖 file store、集群复制、跨账户、
  trace、atomic/batch、真实 scatter/gather 与集群 proposal。
- 未覆盖 `CONSUMER.INFO`/DELETE 的高层集群错误、consumer 类型/过滤差异与
  consumer info 全字段（仅比较 type/name/stream_name/durable_name）。
- 未覆盖其他要求空请求的潜在 endpoint（本轮依据上游三处
  `NewJSNotEmptyRequestError` 调用点）；未覆盖 `isEmptyRequest` 对极大 JSON
  的性能/内存边界、无效 UTF-8 与深层嵌套。
- 其余 STREAM.INFO deleted_details/subjects_filter/分页、schedule、
  sourced/mirror、limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言
  矩阵、集中重构、性能 A/B 后置门禁不启动。
