# S157 JetStream StreamConfig 标量字段类型解码

**范围**：v0.520.0。补齐 `StreamConfigRequest` 内嵌 `StreamConfig` 的标量（string、int、int64、int32、uint64、time.Duration、bool）字段解码：

- 上游 `STREAM.CREATE` 请求经 `json.Decoder`（strict）或 `json.Unmarshal` 解码为 `StreamConfigRequest`，标量字段类型由 Go `encoding/json` 逐字段校验：
  - `description`：`string`；
  - `max_consumers`、`num_replicas`：`int`；
  - `max_msgs`、`max_bytes`、`max_msgs_per_subject`：`int64`；
  - `max_age`、`duplicate_window`、`subject_delete_marker_ttl`：`time.Duration`（JSON 数字，纳秒）；
  - `max_msg_size`：`int32`；
  - `first_seq`：`uint64`；
  - `no_ack`、`allow_direct`、`mirror_direct`、`discard_new_per_subject`、`sealed`、`deny_delete`、`deny_purge`、`allow_rollup_hdrs`、`allow_msg_ttl`、`allow_msg_counter`、`allow_atomic`、`allow_msg_schedules`、`allow_batched`：`bool`。
- 类型不匹配 → **400/10025** `invalid JSON: json: cannot unmarshal <kind> into Go struct field StreamConfigRequest.<field> of type <Go 类型>`；非数值目标收到数字时 `<kind>` 仅为 `number`（不附字面量）。
- 数值目标收到 JSON 数字但无法转换为目标整数（小数、指数、超出 int64/int32/uint64 范围）→ **400/10025** 文案中带原始数字字面量，例如 `json: cannot unmarshal number 1.5 into Go struct field StreamConfigRequest.max_msg_size of type int32`、`... number 9223372036854775808 ... max_consumers of type int`、`... number 18446744073709551616 ... first_seq of type uint64`。
- `null` 在 Go `encoding/json` 中是标量字段的 no-op，保留零值；随后上游默认值与 `omitempty` 决定 INFO 投影：limits 类字段归一化为 `-1`、`max_age` 为 `0`、`num_replicas` 为 `1`、`duplicate_window` 为 120s 或与 `max_age` 的较小值、`description`/`no_ack`/`first_seq` 等 omitempty 字段省略，非 omitempty 布尔字段投影为 `false`。
- 候选此前用 `.and_then(Value::as_i64/as_u64/as_bool).unwrap_or(默认值)` 宽松读取：错误类型被静默套用默认值，`null` 原样进入存储配置并投影为 `null`。本轮在 `js_validate_stream_create_config_fields` 末尾增加标量字段表：`null` 删除键以复用既有默认值逻辑；kind 不匹配与数值转换失败返回 Go 文案；通过后配置值与 INFO 投影与上游一致。

## 1. 业务流程图

```mermaid
flowchart LR
    A["StreamConfig 标量字段"] --> B{"JSON 类型匹配?"}
    B -- "kind 不匹配" --> E1["400/10025 Go JSON 类型文案"]
    B -- "数值目标收到数字" --> C{"整数且在目标范围?"}
    C -- "小数/指数/越界" --> E2["400/10025 带原始数字字面量"]
    C -- "通过" --> D["保留数值"]
    B -- "null" --> N["零值：删除键并套用默认值"]
    B -- "匹配" --> D
    D --> F["既有 stream 校验与创建"]
    N --> F
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_validate_stream_create_config_fields 的枚举校验之后"] --> B["raw_request = JsOrderedJsonObject"]
    B --> C["scalar_fields 表：string/int/int64/int32/uint64/time.Duration/bool"]
    C --> D{"字段存在?"}
    D -- "null" --> E["config.remove(field) → 默认值逻辑"]
    D -- "kind 不匹配" --> F["10025 cannot unmarshal <kind> ... of type T"]
    D -- "数值转换失败" --> G["10025 number <原始字面量> ... of type T"]
    D -- "通过" --> H["继续下一个字段"]
    E --> H
    H --> I["既有 subjects/storage/默认值/保留策略校验"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["payload RAW"] --> Q["JsOrderedJsonObject 原始字节"]
    P --> R["serde_json Value"]
    Q --> S["溢出/小数错误的原始数字字面量"]
    R --> T["kind 判断与 i64/u64/i32 范围判断"]
    S --> U["10025 Go UnmarshalTypeError 文案"]
    T --> U
    T --> V["null 删除 / 合法值保留"]
    V --> W["默认值归一化与 STREAM.INFO 投影"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant D as json.Decoder
    C->>S: STREAM.CREATE payload（标量字段）
    S->>D: Decode StreamConfigRequest
    D->>D: string / int / int64 / int32 / uint64 / time.Duration / bool
    alt JSON kind 不匹配
        D-->>C: 400/10025 cannot unmarshal <kind> ... of type T
    else 数值无法转换为目标整数
        D-->>C: 400/10025 number <原始字面量> ... of type T
    else 合法或 null
        D-->>C: 零值/默认值 config → stream_create_response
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
    P->>V: config 与 raw_request
    V->>V: 枚举校验后按 scalar_fields 表逐字段校验
    alt 校验失败
        V-->>C: 400/10025 invalid JSON ...
    else 通过
        V-->>P: 删除 null 键后的 config
        P-->>C: stream_create_response
    end
```

## 6. 上游依据与对应表

| 字段 | nats-server v2.15.4 | nats-rs v0.520.0 |
| --- | --- | --- |
| `description` | `string`；number → `Go struct field StreamConfigRequest.description of type string` | 同 |
| `max_consumers`、`num_replicas` | `int`；string/bool → kind 文案；1.5、9223372036854775808 → 带字面量 `int` 错误 | 同 |
| `max_msgs`、`max_bytes`、`max_msgs_per_subject` | `int64`；string/bool → kind 文案；1.5、9223372036854775808 → 带字面量 `int64` 错误 | 同 |
| `max_age`、`duplicate_window`、`subject_delete_marker_ttl` | `time.Duration`（int64 纳秒）；string → `time.Duration`；1.5 → 带字面量 `time.Duration` 错误 | 同 |
| `max_msg_size` | `int32`；2147483648 → 带字面量 `int32` 错误 | 同 |
| `first_seq` | `uint64`；-1/1.5/18446744073709551616 → 带字面量 `uint64` 错误 | 同 |
| `no_ack`、`allow_direct`、`mirror_direct`、`discard_new_per_subject`、`sealed`、`deny_delete`、`deny_purge`、`allow_rollup_hdrs`、`allow_msg_ttl`、`allow_msg_counter`、`allow_atomic`、`allow_msg_schedules`、`allow_batched` | `bool`；string → `bool` 类型错误 | 同 |
| `null` | Go 标量 no-op → 零值；limits 归一化 -1、max_age 0、num_replicas 1、duplicate_window 默认 120s；omitempty 字段省略 | 删除键后复用既有默认值逻辑，INFO 投影一致 |

## 7. 验证

官方 async-nats 发送 39 个 raw `STREAM.CREATE` 请求并查询 3 个 `STREAM.INFO`：

- **3 个成功**：`scalars_ok`（description 与各 limits/max_age/max_msgs_per_subject/max_msg_size/num_replicas/duplicate_window 合法值）、`bools_ok`（`no_ack`/`allow_direct`/`deny_delete`/`deny_purge`/`allow_msg_ttl`/`allow_atomic` 为 true）、`nulls_ok`（24 个标量字段全部为 `null`，归一化后投影与上游默认值一致）。
- **36 个错误**（全部 400/10025）：
  - string 1 个：`description` 收 number；
  - int 5 个：`max_consumers` 收 string/1.5/9223372036854775808，`num_replicas` 收 string/1.5；
  - int64 6 个：`max_msgs` 收 string/1.5，`max_bytes` 收 bool/9223372036854775808，`max_msgs_per_subject` 收 string/1.5；
  - int32 3 个：`max_msg_size` 收 string/1.5/2147483648；
  - uint64 4 个：`first_seq` 收 string/-1/1.5/18446744073709551616；
  - time.Duration 4 个：`max_age` 收 string/1.5，`duplicate_window` 收 string，`subject_delete_marker_ttl` 收 string；
  - bool 13 个：`no_ack`、`allow_direct`、`mirror_direct`、`discard_new_per_subject`、`sealed`、`deny_delete`、`deny_purge`、`allow_rollup_hdrs`、`allow_msg_ttl`、`allow_msg_counter`、`allow_atomic`、`allow_msg_schedules`、`allow_batched` 各收字符串 `"true"`。
- 3 个 `STREAM.INFO` 投影（`S157OK`、`S157B`、`S157N`）验证：合法标量值按原值投影；bool true 但 omitempty 字段按上游保留/省略；全 null 后 limits 为 -1、`max_age` 0、`num_replicas` 1、`max_msg_size` -1、`duplicate_window` 120s，`description`/`no_ack`/`first_seq`/`subject_delete_marker_ttl`/`discard_new_per_subject`/`allow_msg_counter`/`allow_atomic`/`allow_msg_schedules`/`allow_batched` 省略，`allow_direct`/`mirror_direct`/`deny_delete`/`deny_purge`/`allow_rollup_hdrs`/`allow_msg_ttl`/`sealed` 为 false。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.520.0 原生 Windows `main` run 52840898757、标签 `v0.520.0` run 52840909776 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S157 及全部 564 项测试。

## 8. 边界

- 仅 memory stream、单机、单账户 `$G`、raw `STREAM.CREATE`/`STREAM.INFO`、默认 strict。
- 仅验证上述 39+3 个探针；未验证标量字段的 array/object 输入、超过已测范围的负数/指数形式/重复键/非 ASCII 字段名、带转义数字字面量；未验证 `metadata`（`map[string]string`）、`consumer_limits` 结构体、`placement`/`mirror`/`sources`/`republish`/`subject_transform` 嵌套结构；未验证 `subjects` 为 null/缺失/空数组时的上游默认（subjects=name）、重复/非法/重叠 subject、枚举字段其余 null 输入；
- 未计入/未实现 `duplicate_window` 与 `max_age` 的语义关系校验（实测上游 `duplicate_window=2s`、`max_age=1s` 返回 500/10052 `duplicates window can not be larger then max age`；候选本轮仍不校验，success 探针改为 0.5s ≤ 1s），也未验证 `max_age` 小于 100ms、`duplicate_window` 负数/小于 100ms、`subject_delete_marker_ttl` 小于 1s 等语义规则；`STREAM.UPDATE`、非严格模式、typed async-nats、file storage、重启恢复、多账户/tier、集群/leaf/gateway 未验证。
- 未覆盖 S156 的其余边界（subject 默认、枚举 null 等）、S155 的其余顶层边界、S154 的其余时间字段边界、S153 的其余类型边界、S152 的重复枚举键、S151 的嵌套未知字段与连续多 JSON、S150 的 pinned id 解除/unpinned advisory/`signalNewMessages`、S149 起始位置选择、S148 其余 action 值、S147 ack_wait 组合、S146 policy 解码其他值、S145 空 token/`foo*bar`/数字 policy、S144 subject filter 组合、S143 多字节/update、Direct 合法语义、Sourcing、priority 完整功能、filter 与 stream subjects 包含关系、no_responders、pause/inactive、heartbeat/重连、动态更新/重载、mirror/source、域切换、并发、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
