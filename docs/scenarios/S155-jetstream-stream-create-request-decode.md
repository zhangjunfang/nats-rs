# S155 JetStream STREAM.CREATE 请求顶层解码与 name 校验

**范围**：v0.518.0。对齐上游 `STREAM.CREATE.<name>` 的请求解码：

- 上游请求结构为 `StreamConfigRequest`（内嵌 `StreamConfig`，另加 `Pedantic bool`），由
  `unmarshalRequest` 用 `json.Decoder` + `DisallowUnknownFields` 循环解码；JetStream 默认 strict，
  非严格模式回退 `json.Unmarshal`。
- 空体（EOF→nil）与顶层 `null` 得到零请求；随后 `streamName != cfg.Name` → **400/10056
  `stream name in subject does not match request`**。
- 顶层非对象（数组/字符串/数字/布尔）→ **400/10025** `invalid JSON: json: cannot unmarshal <kind>
  into Go value of type server.StreamConfigRequest`；语法错误在严格模式带 `at offset N`，
  尾随值由第二次 `Decode` 报 `invalid character 'x' looking for beginning of value at offset N`。
- `name`：缺失、`null`、空串或与 subject 中的 stream 不一致 → 400/10056；非字符串 → 400/10025
  `json: cannot unmarshal <kind> into Go struct field StreamConfigRequest.name of type string`。
- `pedantic`：`null`/布尔合法，其他类型 → 400/10025 `... StreamConfigRequest.pedantic of type bool`；
  `pedantic` 属于请求而非流配置，解码后不写入 `StreamConfig`。
- 严格模式顶层未知字段 → 400/10025 `invalid JSON: json: unknown field "<key>"`，允许字段为
  `StreamConfig` 的全部 38 个 JSON 字段加 `pedantic`（共 39 个）。
- 候选此前用 `serde_json::Value` 宽松解析：非对象/无效 JSON 返回自定义 400/10003；忽略 payload
  `name` 并直接用 subject 名覆盖；忽略未知字段与 `pedantic` 类型错误。本轮新增
  `js_decode_stream_config_request`、`js_stream_create_unknown_field`，在既有 `subjects`/`storage`
  与保留策略校验之前完成上述解码和 10056 名称一致性校验。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.CREATE payload"] --> B{"解码结果"}
    B -- "空体/EOF 或顶层 null" --> Z["零请求 name 为空"]
    B -- "顶层非对象/语法错误" --> E1["400/10025 invalid JSON ..."]
    B -- "对象" --> D{"strict 且存在未知字段?"}
    D -- "是" --> E2["400/10025 json: unknown field"]
    D -- "否" --> F{"pedantic 类型合法?"}
    F -- "非 bool/null" --> E3["400/10025 Go 字段类型"]
    F -- "合法" --> G{"name 类型与 subject 一致性"}
    G -- "非字符串" --> E4["400/10025 Go 字段类型"]
    G -- "缺失/空/不等于 subject" --> E5["400/10056 stream name in subject does not match request"]
    G -- "相等" --> H["既有 subjects、storage 与保留策略校验"]
    Z --> E5
    H --> I["stream_create_response"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["handle_js_api STREAM.CREATE.<name>"] --> B["js_parse_create(name, payload, strict)"]
    B --> C["js_decode_stream_config_request：空体/null/对象/非对象/语法错误"]
    C --> D["strict 顶层未知字段与 pedantic bool 类型"]
    D --> E["name 类型 → 与 subject name 比较 → 10056"]
    E --> F["从 config 移除 pedantic；既有 subjects/storage 等校验"]
    F --> G["stream_create_response"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["payload bytes"] --> Q["serde_json Value / JsOrderedJsonObject"]
    Q --> R["strict 顶层允许字段表（39 个）"]
    R --> S["name、pedantic 类型与 name 比较"]
    S --> T["既有 StreamConfig 解析、默认值与存储"]
    T --> U["StreamInfo 响应"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant J as json.Decoder
    participant R as StreamConfigRequest
    C->>J: $JS.API.STREAM.CREATE.<name> payload
    J->>R: Decode（DisallowUnknownFields，默认 strict）
    alt 语法、类型或未知字段错误
        J-->>C: 400/10025 invalid JSON ...
    else 解码成功
        R->>R: streamName != cfg.Name → 400/10056
        R-->>C: stream_create_response（或 10056）
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant P as js_parse_create
    participant D as js_decode_stream_config_request
    C->>S: PUB $JS.API.STREAM.CREATE.<name>
    S->>P: name、payload、strict
    P->>D: 顶层解码
    alt 解码、未知字段、pedantic 或 name 类型错误
        D-->>C: 400/10025 invalid JSON ...
    else 对象可解码
        P->>P: name 与 subject 比较，否则 10056
        P->>P: 既有 subjects、storage 等校验与创建
        P-->>C: stream_create_response
    end
```

## 6. 上游依据与对应表

| 上游逻辑 | nats-server v2.15.4 | nats-rs v0.518.0 |
| --- | --- | --- |
| 请求结构 | `StreamConfigRequest{StreamConfig; Pedantic bool}` | 同一顶层允许字段集（38 个 StreamConfig 字段 + pedantic） |
| 解码入口 | `unmarshalRequest`：`Decoder` + `DisallowUnknownFields`，默认 strict，非严格回退 | `js_decode_stream_config_request` 复刻空体/null/非对象/语法错误 |
| 名称一致性 | `streamName != cfg.Name` → 400/10056 | 在 `subjects` 校验前比较 payload name 与 subject |
| `name` 类型 | 非字符串 → 10025 `Go struct field StreamConfigRequest.name of type string` | 同 |
| `pedantic` 类型 | 非 bool/null → 10025 `...StreamConfigRequest.pedantic of type bool`；请求字段不入 StreamConfig | 同；解码后从 config 移除 |
| strict 未知字段 | `json: unknown field "x"` 10025 | 顶层 39 字段白名单，返回同一文案 |
| 语法错误 | strict 带 offset；非严格回退无 offset | 同（尾随值按第二次 Decode 语义重写） |

## 7. 验证

官方 async-nats 在 memory stream 上发送 19 个 `$JS.API.STREAM.CREATE.<stream>` 原始请求：

- **2 个成功**：`ok`（name=`S155OK`、subjects=`["s155ok.>"]`、storage=`memory`）；
  `pedantic_null`（name=`S155PN`、合法 subjects/storage、`pedantic:null`）。
- **17 个错误**：
  - 10056（6 个）：`name_wrong`、`name_missing`、`name_null`、`empty_body`、`top_null`、`empty_object`；
  - name 类型（3 个）：number/bool/array → 10025 `StreamConfigRequest.name of type string`；
  - 顶层非对象（4 个）：array/string/number/bool → 10025 `server.StreamConfigRequest`；
  - 语法（2 个）：`x` 与尾随 `x` → 10025 带 offset 的 Go 语法文案；
  - strict 未知字段（1 个）：`unknown_field` → 10025 `json: unknown field "unknown_field"`；
  - `pedantic` 类型（1 个）：`"true"` → 10025 `StreamConfigRequest.pedantic of type bool`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.518.0 原生 Windows `main` run 52828890880、标签 `v0.518.0` run 52828900586 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S155 及全部 562 项测试。

## 8. 边界

- 仅 memory stream、单机、单账户 `$G`、raw `STREAM.CREATE`、默认 strict；仅验证上述 19 个探针的
  `type`/`error`。
- 未覆盖：合法 name 但 `subjects` 缺失时的上游默认（subjects 回退为 stream name）；`subjects`
  类型与元素错误、重复/非法/重叠 subject；`retention`/`discard`/`storage`/`compression`/
  `persist_mode` 等枚举的 RAW 解码错误（候选的 storage 自定义错误仍保留为另一场景）；数值/布尔
  字段类型矩阵；嵌套结构（placement/mirror/sources/subject_transform/republish/consumer_limits）
  的严格未知字段与类型；非严格模式；`STREAM.UPDATE`；typed async-nats；file storage、重启恢复、
  多账户/tier、集群/leaf/gateway。
- 未覆盖 S154 的其余时间字段边界、S153 的其余类型边界、S152 的重复枚举键/多错误优先级、
  S151 的嵌套未知字段与连续多 JSON、S150 的 pinned id 解除/unpinned advisory/`signalNewMessages`、
  S149 起始位置选择与交付序列、S148 其余 action 值、S147 ack_wait 组合、S146 policy 解码其他值、
  S145 空 token/`foo*bar`/数字 policy、S144 subject filter 组合、S143 多字节/update、Direct 合法
  语义、Sourcing、priority 完整功能、filter 与 stream subjects 包含关系、no_responders、
  pause/inactive、heartbeat/重连、动态更新/重载、mirror/source、域切换、并发、慢消费者；其余
  JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整
  nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
