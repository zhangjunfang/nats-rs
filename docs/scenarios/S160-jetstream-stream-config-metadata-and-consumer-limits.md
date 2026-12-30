# S160 JetStream StreamConfig metadata 与 consumer_limits 嵌套解码

**范围**：v0.523.0。补齐 `StreamConfigRequest` 内嵌 `StreamConfig` 的两个复合字段解码：

- `metadata`（`map[string]string`，`json:"metadata,omitempty"`）：
  - 非对象且非 null（数组、字符串、数字、布尔）→ **400/10025** `invalid JSON: json: cannot unmarshal <kind> into Go struct field StreamConfigRequest.metadata of type map[string]string`；
  - 对象值非字符串且非 null → **400/10025** `invalid JSON: json: cannot unmarshal <kind> into Go struct field StreamConfigRequest.metadata.<key> of type string`（Go 的 `UnmarshalTypeError` 字段路径带 map key）；
  - 对象值为 `null` → Go 写入 map 值的零值空串 `""`，键保留并在 `STREAM.INFO` 投影为 `"<key>":""`；
  - `metadata` 为 `null` 或缺失时 Go 得到 nil/零值，随后上游 `setStaticStreamMetadata` 注入 `_nats.level`、`_nats.req.level`、`_nats.ver`，INFO 的 `metadata` 仍为对象；`metadata:{}` 同理。
- `consumer_limits`（`StreamConsumerLimits`，`json:"consumer_limits"`，字段 `inactive_threshold` `time.Duration` + `max_ack_pending` `int`，均 `omitempty`）：
  - 非对象且非 null（字符串、数组等）→ **400/10025** `invalid JSON: json: cannot unmarshal <kind> into Go struct field StreamConfigRequest.consumer_limits of type server.StreamConsumerLimits`；
  - 子字段 kind 不匹配或数值转换失败 → **400/10025** `invalid JSON: json: cannot unmarshal <what> into Go struct field StreamConfigRequest.consumer_limits.<field> of type time.Duration|int`；数值目标失败带原始数字字面量（如 `number 1.5`），非数值目标仅带 kind；
  - 子字段 `null`/`0` → Go 零值 + `omitempty`，`STREAM.INFO.config.consumer_limits` 中该字段省略；显式非零（含负数 `-1`/`-5`）保留投影；
  - `consumer_limits` 为 `null` 或缺失 → 零结构体，INFO 中 `consumer_limits` 存在且为 `{}`（字段 omitempty）；
  - 严格模式下 `consumer_limits` 内未知键 → **400/10025** `invalid JSON: json: unknown field "<key>"`（Go `DisallowUnknownFields` 递归到嵌套结构体）；非严格模式 Go 忽略未知键。
- 候选此前未校验 `metadata` 与 `consumer_limits` 类型，错误值原样进入配置；`metadata` 值 `null` 泄漏为 `null`；`consumer_limits` 的 `null`/零值泄漏到 INFO；严格模式仅检查顶层未知字段。本轮在 `js_validate_stream_create_config_fields` 末尾加入 `metadata` 与 `consumer_limits` 校验/归一化，并扩展 `js_stream_create_unknown_field` 以扫描 `consumer_limits` 的嵌套未知键。

## 1. 业务流程图

```mermaid
flowchart LR
    A["StreamConfig metadata / consumer_limits"] --> B{"metadata 为非对象非 null?"}
    B -- "是" --> E1["400/10025 map[string]string"]
    B -- "否" --> C{"metadata 值非字符串非 null?"}
    C -- "是" --> E2["400/10025 metadata.<key> string"]
    C -- "null" --> N["零值空串，键保留"]
    C -- "合法" --> D["存储"]
    A --> F{"consumer_limits 为非对象非 null?"}
    F -- "是" --> E3["400/10025 server.StreamConsumerLimits"]
    F -- "否" --> G{"子字段类型或严格未知键?"}
    G -- "类型错误" --> E4["400/10025 consumer_limits.<field>"]
    G -- "严格未知键" --> E5["400/10025 json: unknown field"]
    G -- "合法" --> H["null/0 删除，非零保留"]
    D --> I["_nats.* 注入与 STREAM.INFO 投影"]
    H --> I
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_create：strict 下 js_stream_create_unknown_field（顶层 + consumer_limits 嵌套键）"] --> B["js_validate_stream_create_config_fields"]
    B --> C["metadata：null 跳过；非对象错误；map 值 kind 校验；null 值→空串"]
    C --> D["consumer_limits：null 跳过；非对象错误；删除未知键；inactive_threshold/max_ack_pending 类型校验"]
    D --> E["null/0 子字段删除，非零保留"]
    E --> F["默认值/limits/max_age/duplicate_window/pedantic/marker/schedules 后续校验"]
    F --> G["metadata 注入 _nats.* 并存储 config"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["payload RAW"] --> Q["metadata map / consumer_limits object"]
    Q --> R["Go 类型校验：map[string]string / StreamConsumerLimits"]
    R --> S["400/10025 错误文案（含 map key 或 consumer_limits.field 路径）"]
    R --> T["归一化：metadata null 值→空串；limits null/0 删除；非严格未知键删除"]
    T --> U["metadata 注入 _nats.level/_nats.req.level/_nats.ver"]
    U --> V["STREAM.INFO config 投影"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant D as json.Decoder
    C->>S: STREAM.CREATE payload（metadata / consumer_limits）
    S->>D: Decode StreamConfigRequest（DisallowUnknownFields）
    alt 嵌套未知字段或类型错误
        D-->>C: 400/10025 invalid JSON ...
    else 合法
        D-->>C: map[string]string + StreamConsumerLimits（INFO 投影）
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant P as js_parse_create
    participant V as js_validate_stream_create_config_fields
    C->>S: PUB STREAM.CREATE.<name>
    S->>P: payload、strict
    P->>P: js_stream_create_unknown_field：顶层 + consumer_limits 嵌套键
    P->>V: config 与 raw_request
    V->>V: metadata / consumer_limits 类型校验与归一化
    alt 校验失败
        V-->>C: 400/10025 invalid JSON ...
    else 通过
        P-->>C: stream_create_response
    end
```

## 6. 上游依据与对应表

| 检查 | nats-server v2.15.4 | nats-rs v0.523.0 |
| --- | --- | --- |
| `metadata` 非对象 | 400/10025 `Go struct field StreamConfigRequest.metadata of type map[string]string` | 新增同文案 |
| `metadata.<key>` 非字符串 | 400/10025 `... StreamConfigRequest.metadata.<key> of type string` | 新增同文案（值 kind） |
| `metadata.<key>` 为 null | Go map 值零值 `""`，键保留；INFO 显示空串 | null→`""` 归一化 |
| `metadata` 缺失/null/`{}` | 静态 `_nats.*` 注入后 INFO 为对象 | 既有注入，比对 INFO |
| `consumer_limits` 非对象 | 400/10025 `... StreamConfigRequest.consumer_limits of type server.StreamConsumerLimits` | 新增同文案 |
| `inactive_threshold` | `time.Duration`；string → kind 文案；1.5 → 带字面量 `number 1.5`；路径 `StreamConfigRequest.consumer_limits.inactive_threshold` | 新增同文案 |
| `max_ack_pending` | `int`；string → kind；1.5 → 带字面量；路径 `StreamConfigRequest.consumer_limits.max_ack_pending` | 新增同文案 |
| 子字段 null/0 | 零值 + omitempty → INFO 省略 | 删除 null/0 键 |
| 子字段负数 | 非零保留（-1/-5 投影） | 保留 |
| `consumer_limits` null/缺失 | INFO 中 `consumer_limits:{}` | 既有/保持 `{}` |
| 严格模式嵌套未知键 | 400/10025 `invalid JSON: json: unknown field "<key>"` | 扩展嵌套扫描 |
| 非严格模式嵌套未知键 | Go 忽略未知键 | 实现中删除未知键，本轮仅有严格模式探针 |

## 7. 验证

官方 async-nats 发送 24 个 raw `STREAM.CREATE` 请求并查询 11 个 `STREAM.INFO`：

- **11 个成功**：`metadata_ok`（`{"team":"s160","env":"test"}`）、`metadata_empty`、`metadata_null`、`metadata_value_null`（INFO `team=""`）、`consumer_limits_ok`（`inactive_threshold=5000000000`、`max_ack_pending=10`）、`consumer_limits_partial`（仅 `max_ack_pending=10`）、`consumer_limits_empty`、`consumer_limits_null`、`consumer_limits_zero`（0/0 → INFO 两字段省略）、`consumer_limits_negative`（-1/-5 保留）、`combined_ok`（metadata + 非零 limits）。
- **13 个错误**（全部 400/10025）：`metadata_array`、`metadata_string`、`metadata_value_number`、`metadata_value_bool`、`metadata_value_array`、`metadata_value_object`；`consumer_limits_string`、`consumer_limits_array`、`inactive_string`、`inactive_float`、`max_ack_string`、`max_ack_float`；`unknown_field`（`json: unknown field "bogus"`）。
- **11 个 `STREAM.INFO` 投影**（S160A–S160K）验证 `metadata` 存在/对象性、`team`/`env` 值与存在性、`consumer_limits` 存在/对象性、两个子字段的值与存在性。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.523.0 原生 Windows `main` run 52857127053、标签 `v0.523.0` run 52857138854 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S160 及全部 567 项测试。

## 8. 边界

- 仅 memory stream、单机、单账户 `$G`、raw `STREAM.CREATE`/`STREAM.INFO`、默认 strict；`metadata` 键仅验证 ASCII `team`/`env`，未验证转义/Unicode 键、空键、超大 metadata（`JSMaxMetadataLen`）；`consumer_limits` 仅验证 `inactive_threshold`/`max_ack_pending` 的类型与投影，未验证它们对新建消费者的实际默认应用、范围/语义校验、大小写混合字段名（Go 对字段名大小写不敏感匹配）。
- 未验证/未实现的其他嵌套结构：`placement`、`mirror`、`sources`、`subject_transform`、`republish` 的严格未知字段与字段类型；`STREAM.UPDATE`、非严格模式嵌套未知字段（本轮无探针）、typed async-nats、file storage、重启恢复、多账户/tier、集群/leaf/gateway。
- 未覆盖 S159 的其余边界（max_duplicate_window、mirror_direct pedantic、UPDATE、多错误顺序等）、S158 的其余边界、S157 的其余标量边界（array/object、指数/重复键、subjects 默认、枚举 null 等）、S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
