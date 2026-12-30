# S153 JetStream 消费者配置字段类型解码

**范围**：v0.516.0。补齐 `ConsumerConfig` 标量/集合字段的 Go `encoding/json` 类型解码，
把字段 JSON 类型与 Go 字段类型不匹配的情况从静默默认改为上游 **400/10025**：

- Go 字段类型：`string`（durable_name/name/description/filter_subject/deliver_subject/deliver_group/
  sample_freq）、`bool`（flow_control/headers_only/mem_storage/direct/sourcing）、`int`
  （max_deliver/max_waiting/max_ack_pending/max_batch/max_bytes/num_replicas）、
  `time.Duration`（ack_wait/max_expires/idle_heartbeat/inactive_threshold/priority_timeout）、
  `uint64`（opt_start_seq/rate_limit_bps）、`[]string`（filter_subjects/priority_groups）、
  `[]time.Duration`（backoff）、`map[string]string`（metadata）、`*time.Time`
  （opt_start_time/pause_until）。
- 标量类型错误：**400/10025** `invalid JSON: json: cannot unmarshal <kind> into Go struct field
  CreateConsumerRequest.config.<field> of type <GoType>`。int/uint64/time.Duration 的浮点、
  越界、负数（uint）错误包含数值原文，如 `number -1.5`、`number 9223372036854775808`、
  `number -1`；转为 string/bool/time.Time 的数值错误只写 `number`。
- 数组元素错误不带 “Go struct field”：例如 `cannot unmarshal number into
  CreateConsumerRequest.config.filter_subjects.0 of type string`；`backoff` 元素错误为
  `CreateConsumerRequest.config.backoff.0 of type time.Duration`。
- map 值错误保留路径：`cannot unmarshal number into Go struct field
  CreateConsumerRequest.config.metadata.k of type string`。
- Go 对非指针字段的 JSON `null` 是 no-op；候选以 `as_i64`/`as_bool`/`as_str` 等读取时此前会把
  错误类型当成“缺失”并套用默认值。本轮在解析前用 RAW config 逐键执行类型校验。

## 1. 业务流程图

```mermaid
flowchart LR
    A["ConsumerConfig 字段"] --> B{"JSON 值与 Go 字段类型/范围匹配?"}
    B -- "是" --> C["正常解码、默认值与业务校验"]
    B -- "否：string/int/uint/bool/slice/map/time 类型不符" --> E["400/10025 invalid JSON: Go UnmarshalTypeError 文案"]
    C --> D["consumer_create_response"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_consumer_config_with_limits"] --> B["raw_config（JsOrderedJsonObject）逐键遍历"]
    B --> C["js_validate_consumer_config_types 字段类型表"]
    C -- "类型不符" --> E["返回首错 → 400/10025 invalid JSON"]
    C -- "通过" --> D["既有 enum、默认与业务校验（S148–S152）"]
    D --> F["consumer_create_response"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["config RAW JSON"] --> Q["ConsumerConfig 字段类型表"]
    Q --> R{"值类型与目标类型/范围"}
    R -- "不符" --> E1["UnmarshalTypeError：标量 / slice .index / map .key / number 原文"]
    R -- "匹配" --> S["既有解析与归一化"]
    S --> T["config 投影 / 创建成功"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant D as json.Decoder
    participant CFG as ConsumerConfig
    C->>D: CONSUMER.CREATE payload（字段类型错误）
    D->>CFG: 解码 config 字段
    alt JSON 类型或范围不符
        CFG-->>C: 400/10025 invalid JSON: json: cannot unmarshal ... into ...
    else 匹配
        D-->>C: consumer_create_response（或业务错误）
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant P as js_parse_consumer_config_with_limits
    participant V as js_validate_consumer_config_types
    C->>S: PUB CONSUMER.CREATE
    S->>P: payload
    P->>V: raw_config
    V->>V: 遍历 RAW 键并校验字段类型
    alt 类型不符
        V-->>P: 首错文案
        P-->>C: 400/10025 invalid JSON: ...
    else 通过
        P->>P: 既有 enum、默认与业务校验
        P-->>C: consumer_create_response
    end
```

## 6. 上游依据与对应表

| 字段类别 | Go 类型 | nats-server v2.15.4 文案 | nats-rs v0.516.0 |
| --- | --- | --- | --- |
| 字符串字段 | `string` | `cannot unmarshal <kind> into Go struct field CreateConsumerRequest.config.<field> of type string` | RAW 类型预校验，同文案 |
| 布尔字段 | `bool` | 同上，类型 `bool` | 同 |
| int 字段 | `int` | 同上，类型 `int`；浮点/越界带数值原文 | 同（i64 范围校验） |
| 时长字段 | `time.Duration` | 同上，类型 `time.Duration` | 同 |
| uint 字段 | `uint64` | 同上，类型 `uint64`；负数/浮点/越界带数值原文 | 同（u64 范围校验） |
| 字符串数组 | `[]string` | 标量错误类型 `[]string`；元素错误 `CreateConsumerRequest.config.<field>.<index> of type string` | 同 |
| 时长数组 | `[]time.Duration` | 标量错误类型 `[]time.Duration`；元素错误 `...backoff.<index> of type time.Duration` | 同 |
| map | `map[string]string` | 标量错误类型 `map[string]string`；值错误 `Go struct field ...metadata.<key> of type string` | 同 |
| 时间指针 | `*time.Time` | 非字符串类型错误 `...opt_start_time/pause_until of type time.Time`（数值不带原文） | 同；非法 RFC3339 字符串不在本轮范围 |

## 7. 验证

官方 async-nats 创建 memory stream `S153`（subjects `s153.>`），发送 38 个
`$JS.API.CONSUMER.CREATE.S153.<name>` 原始请求，全部期望 **400/10025**：

- **时长字段 5 个**（string 输入）：`ack_wait`、`max_expires`、`idle_heartbeat`、
  `inactive_threshold`、`priority_timeout` → `time.Duration` 文案。
- **int 字段 8 个**：`max_deliver`（string 与 float `-1.5`）、`max_waiting`（float `1.5`）、
  `max_ack_pending`/`max_batch`/`max_bytes`/`num_replicas`（string）、
  `max_deliver` 溢出 `9223372036854775808` → `int` 文案（浮点/溢出带数值原文）。
- **uint 字段 3 个**：`opt_start_seq`（string 与负数 `-1`）、`rate_limit_bps`（string）→ `uint64`。
- **bool 字段 5 个**：`flow_control`（string）、`headers_only`（number）、`mem_storage`（string）、
  `direct`（string）、`sourcing`（number）。
- **string 字段 7 个**：`durable_name`、`filter_subject`、`deliver_subject`、`deliver_group`、
  `description`、`sample_freq`、`name`（number 输入）。
- **集合字段 8 个**：`filter_subjects`（string、元素 number）、`priority_groups`（string、元素
  number）、`backoff`（string、元素 string）、`metadata`（array、值 number）。
- **time 字段 2 个**：`opt_start_time`、`pause_until`（number 输入）。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.516.0 原生 Windows `main` run 52809202238、标签 `v0.516.0` run 52809213399 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S153 及全部 560 项测试。

## 8. 边界

- 仅 memory stream `S153`、单机、单账户 `$G`、raw 新式 `CONSUMER.CREATE`、默认 strict。
- 仅验证上述 38 个错误类型探针；未验证所有字段的 `null` 行为、合法替代值、`opt_start_time`/
  `pause_until` 非法 RFC3339 字符串的完整 Go 时间解析文案、uint64 大数边界的全部取值、
  浮点指数形式与 1.0 的精确文案、多个数组/map 元素同时错误的首错顺序、重复键、未知字段与
  类型错误同时存在的优先级/键序、大小写字段名、非 ASCII、typed async-nats、DURABLE.CREATE/
  旧式/update 路由、API level 412、集群/leaf/gateway。
- 未实现/未覆盖 S152 的重复枚举键/多错误优先级、S151 的嵌套未知字段与连续多 JSON 值、S150 的
  pinned id 解除/unpinned advisory/`signalNewMessages`、S149 起始位置选择与交付序列、S148 其余
  action 值、S147 ack_wait 组合、S146 policy 解码其他值、S145 空 token/`foo*bar`/数字 policy、
  S144 subject filter 组合、S143 多字节/update、Direct 合法语义、Sourcing、priority 完整功能、
  filter 与 stream subjects 包含关系、no_responders、file store/重启恢复、pause/inactive、
  heartbeat/重连、动态更新/重载、mirror/source、域切换、并发、多账户/tier、慢消费者；其余
  JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整
  nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
