# S151 JetStream 消费者创建请求顶层解码与 stream_name 校验

**范围**：v0.514.0。对齐上游 `CreateConsumerRequest { Stream string (stream_name); Config ConsumerConfig;
Action ConsumerAction; Pedantic bool }` 的请求解码与 stream 一致性校验：

- 上游 `jsConsumerCreateRequest` 用 `s.unmarshalRequest` 解码：`json.Decoder` 开启
  `DisallowUnknownFields` 并循环 `Decode`；JetStream 默认 strict（`Strict = !opts.NoJetStreamStrict`）。
  严格模式下返回 decoder 错误，非严格模式回退 `json.Unmarshal`。
- 空体 `Decode` 返回 `io.EOF` 视为零请求；顶层 `null` 对结构体是 no-op；两者随后因
  `req.Stream` 为空而触发 **400/10056 `stream name in subject does not match request`**。
  顶层数组/字符串/数字/布尔 → **400/10025** `invalid JSON: json: cannot unmarshal <kind>
  into Go value of type server.CreateConsumerRequest`。
- `stream_name`：缺失、`null`、空串或与 subject 中的 stream 不同 → 400/10056；类型错误 → 400/10025
  `json: cannot unmarshal <kind> into Go struct field CreateConsumerRequest.stream_name of type string`。
- `config`：缺失或 `null` 得到零值 `ConsumerConfig`（**不是错误**）；对象正常解码；数组/字符串/数字/布尔
  → 400/10025 `... into Go struct field CreateConsumerRequest.config of type server.ConsumerConfig`。
  零值配置经 `setConsumerConfigDefaults` 后：`ack_policy="none"`（零值 `AckNone`）、
  `deliver_policy="all"`、`replay_policy="instant"`、`max_deliver=-1`、pull `max_waiting=512`，
  `max_ack_pending` 与 `ack_wait` 省略。候选此前把缺失 `ack_policy` 默认成 `explicit`、
  把 `config:null` 拒绝为 400/10003，本轮修正。
- `pedantic`：`null`/`bool` 合法；其他类型 → 400/10025 `... into Go struct field
  CreateConsumerRequest.pedantic of type bool`。
- 严格模式：顶层未知字段与 `config` 未知字段 → 400/10025 `invalid JSON: json: unknown field "<key>"`；
  语法错误带 Go `at offset N`（尾随值由第二轮 `Decode` 报
  `invalid character 'x' looking for beginning of value at offset N`）。非严格模式忽略未知字段，
  语法错误回退 `json.Unmarshal` 文案且不带 offset。

## 1. 业务流程图

```mermaid
flowchart LR
    A["消费者创建请求 payload"] --> B{"解码结果"}
    B -- "空体/EOF 或顶层 null" --> Z["零请求"]
    B -- "顶层非对象/语法错误" --> E1["400/10025 invalid JSON ..."]
    B -- "对象" --> D{"strict 且存在未知字段?"}
    D -- "是" --> E2["400/10025 json: unknown field"]
    D -- "否" --> F{"stream_name 类型/值"}
    F -- "非字符串" --> E3["400/10025 Go 字段类型文案"]
    F -- "缺失/空/不等于 subject stream" --> E4["400/10056 stream name in subject does not match request"]
    F -- "相等" --> G{"config 类型"}
    G -- "null/缺失" --> H["零 ConsumerConfig → 默认 ack none 等"]
    G -- "对象" --> I["解析 config、action、pedantic"]
    G -- "非对象" --> E5["400/10025 Go 字段类型文案"]
    Z --> E4
    H --> J["创建成功"]
    I --> J
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_consumer_config_with_limits"] --> B["空体/null → 空请求；对象继续；其它 → 10025"]
    B --> C["strict：js_consumer_create_unknown_field 顶层/config 未知字段"]
    C --> D["stream_name 类型检查 → 与 limits.api_subject_stream 比较 → 10056"]
    D --> E["config null/缺失 → {}；非对象 → 10025"]
    E --> F["pedantic 类型检查（null/bool）"]
    F --> G["action 枚举与既有 config 默认/校验"]
    G --> H["ack_policy 缺失默认 none（上游零值）"]
    H --> I["创建/更新成功"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["payload bytes"] --> Q["serde_json Value；strict 时 JsOrderedJsonObject"]
    Q --> R["未知字段扫描：stream_name/config/action/pedantic + 35 个 ConsumerConfig 字段"]
    R --> S["字段类型：stream_name string、config object/null、pedantic bool"]
    S --> T["stream_name 与 subject stream 比较 → 10056"]
    T --> U["config 零值/对象 → 默认 ack_policy none 等"]
    U --> V["CONSUMER.INFO 投影：ack none、max_waiting 512、max_ack_pending/ack_wait 省略"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant D as unmarshalRequest
    participant U as jsConsumerCreateRequest
    C->>S: PUB $JS.API.CONSUMER.CREATE.S151.<name> payload
    S->>D: json.Decoder DisallowUnknownFields + Decode 循环
    alt 语法/类型/未知字段（严格）
        D-->>C: 400/10025 invalid JSON ...
    else 非严格且首次解码失败
        D->>D: json.Unmarshal 回退（忽略未知字段、无 offset）
    end
    D-->>U: CreateConsumerRequest
    U->>U: streamName != req.Stream → 400/10056
    U->>U: req.Config 零值/对象 + 默认值与校验
    U-->>C: consumer_create_response
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant H as handle_js_api
    participant P as js_parse_consumer_config_with_limits
    C->>S: PUB $JS.API.CONSUMER.CREATE.S151.<name>
    S->>H: 路由与 stream_name
    H->>P: payload + api_subject_stream + strict
    P->>P: 空体/null/对象/非对象解析
    P->>P: strict 未知字段（JsOrderedJsonObject）
    P->>P: stream_name 类型与 10056 比较
    P->>P: config null/对象/类型、pedantic 类型
    P->>P: 默认 ack_policy none 与既有校验
    P-->>H: config/name 或 400/10025/10056
    H-->>C: consumer_create_response
```

## 6. 上游依据与对应表

| 上游逻辑 | nats-server v2.15.4 | nats-rs v0.514.0 |
| --- | --- | --- |
| 解码入口 | `unmarshalRequest`：`Decoder` + `DisallowUnknownFields`；默认 strict | 新增顶层解码；strict 取 `shared.config.jetstream_strict` |
| 空体/null | EOF→nil / null no-op → 零请求 → 10056 | 空请求→10056 |
| 顶层类型 | 10025 `server.CreateConsumerRequest` | 同 |
| `stream_name` | `streamName != req.Stream` → 10056 | `api_subject_stream` 与 `stream_name` 比较 |
| `config` | 值类型：null→零值；对象解码；非对象 10025 | null/缺失→`{}`；非对象→10025 |
| 零值默认 | ack none、deliver all、replay instant、max_deliver -1、max_waiting 512 | `ack_policy` 默认由 explicit 修正为 none；其余既有 |
| `pedantic` | bool；null no-op；类型错误 10025 | 同 |
| strict 未知字段 | `json: unknown field` | 顶层与 config 未知字段检查 |
| 语法错误 | 严格带 offset；非严格回退无 offset | 同（尾随值严格重写为 looking for beginning of value at offset） |
| `action` | 自定义枚举；非字符串/非法 → `unknown consumer action: <raw>` | 既有 S148 实现一致（本轮覆盖 1/null） |

## 7. 验证

两个 normalized event：`strict: true`（默认）与 `strict: false`；每个 event 发送 30 个
`$JS.API.CONSUMER.CREATE.S151.<name>` 原始请求，并查询 4 个 `CONSUMER.INFO`
（`CFGNUL`、`CFGABS`、`CFGEMP` 零值配置与 `OK` explicit 配置）：

- **严格模式**：30 个请求中 25 个错误、5 个成功（`ok`、`config_null`、`config_absent`、`config_empty`、
  `pedantic_null`）。错误覆盖 10056（错误/缺失/空/null stream、空体、顶层 null）、Go 顶层类型
  （array/string/number/bool）、`stream_name` 字段类型（number/bool/array）、`config` 字段类型
  （array/string/number/bool）、`pedantic` 类型（string/number）、`action` 非字符串（1/null）、
  not-JSON/trailing、顶层与 config 未知字段。语义错误文案均与参考一致，语法错误带 offset。
- **非严格模式**：未知顶层/config 字段被忽略（`unknown_top`、`unknown_config` 成功，共 7 个成功、
  23 个错误）；not-JSON/trailing 使用无 offset 的 `json.Unmarshal` 文案。
- CONSUMER.INFO：零值配置消费者 `ack_policy="none"`、`deliver_policy="all"`、
  `replay_policy="instant"`、`max_deliver=-1`、`max_waiting=512`，`max_ack_pending`、`ack_wait`、
  `durable_name` 缺失；`OK` 为 explicit、`ack_wait=30000000000`、`max_ack_pending=1000`。
- **2 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.514.0 原生 Windows `main` run 52796417521、标签 `v0.514.0` run 52796432861 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S151 及全部 558 项测试。

## 8. 边界

- 仅 memory stream `S151`、单机、单账户 `$G`、raw `CONSUMER.CREATE` 新式路由与 `CONSUMER.INFO`；
  零值 config 仅验证 pull ephemeral（ack none）创建，未验证 push/durable/update 路径。
- 严格/非严格仅覆盖顶层与 `config` 一级未知字段；未覆盖嵌套结构（如 metadata 值类型）、
  多个同时存在的解码错误之间的优先级/键顺序、重复 JSON 键、连续多个 JSON 值（Decoder 循环合并）、
  转义字符串 action 文案、`DURABLE.CREATE`/旧式 ephemeral 路由、API level 412、typed async-nats、
  cluster/leaf/gateway。
- 未实现/未覆盖 S150 的真实 pinned id 解除、unpinned advisory、`signalNewMessages`；
  未覆盖 S149 起始位置选择与交付序列、S148 其余 action 值、S147 ack_wait 组合、S146 policy
  解码其他值、S145 空 token/`foo*bar`/数字 policy、S144 subject filter 组合、S143 多字节/update、
  Direct 合法语义、Sourcing、priority 完整功能、filter 与 stream subjects 包含关系、no_responders、
  file store/重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、mirror/source、域切换、
  并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、
  性能 A/B 后置门禁不启动。
