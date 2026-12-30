# S154 JetStream RFC3339 时间字段解码

**范围**：v0.517.0。对齐上游 `time.Time` 自定义 `UnmarshalJSON` 的时间字符串校验与错误文案：

- `ConsumerConfig.opt_start_time`（`*time.Time`）与 `ConsumerConfig.pause_until`（`*time.Time`）在
  JSON 解码阶段由 `time.Time.UnmarshalJSON` 校验；**非法字符串无论 `deliver_policy` 为何都在解码时
  返回 400/10025**，而不是只在 `by_start_time` 时由业务校验返回自定义错误。
- `CONSUMER.PAUSE` 请求的 `pause_until` 与 `STREAM.MSG.GET` 请求的 `start_time` 同样是
  `time.Time`/`*time.Time` 字段，非法字符串返回相同的 Go 时间解析错误。
- 上游错误为 Go `time.ParseError`（layout `2006-01-02T15:04:05Z07:00`）：
  - 结构不匹配：`parsing time "<value>" as "2006-01-02T15:04:05Z07:00": cannot parse
    "<remainder>" as "<token>"`（如 `"2006"`、`"T"`、`"01"`、`"02"`、`"15"`、`"04"`、`"05"`、
    `"Z07:00"`）；
  - 数值越界：`parsing time "<value>": month out of range`、`hour out of range` 等；
  - 尾随文本：`parsing time "<value>": extra text: "<remainder>"`；
  - 空字符串与 `"bad"` 等都在 `"2006"` 处失败。
- 合法形式包括小数秒（如 `2026-01-01T00:00:00.123456789Z`）、带偏移（如
  `2026-01-01T00:00:00+08:00`）与零时间 `0001-01-01T00:00:00Z`；小写 `t`/`z`、缺时区、
  仅日期、空格分隔、空串、非法月份/小时/小数、尾随字符均非法。
- 候选此前仅在 `by_start_time` 路径用 `400/10003 consumer opt_start_time must be a valid RFC3339
  timestamp` 拒绝；其他路径忽略非法值；`CONSUMER.PAUSE` 与 `STREAM.MSG.GET` 仅返回
  `invalid JSON: parsing time "<value>"` 短文案。本轮新增 `js_go_rfc3339_parse_error` 复刻 Go
  解析顺序、范围与尾随文本错误，并接入上述字段。

## 1. 业务流程图

```mermaid
flowchart LR
    A["opt_start_time / pause_until / start_time 字符串"] --> B{"Go RFC3339 合法?"}
    B -- "是" --> C["按配置、暂停或消息查询语义处理"]
    B -- "否：结构/范围/尾随/空串/小写/缺时区" --> E["400/10025 invalid JSON: parsing time ..."]
    C --> D["正常响应（创建、暂停、消息查询）"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_go_rfc3339_parse_error(value)"] --> B["固定 layout 2006-01-02T15:04:05Z07:00 逐 token 匹配"]
    B --> C{"年/分隔符/T/时/分/秒的数字与长度"}
    C -- "失败" --> E1["cannot parse remainder as token"]
    C -- "通过" --> D["可选小数秒（. 或 ,）；Z 或 ±hh:mm 时区"]
    D -- "失败" --> E2["cannot parse remainder as Z07:00"]
    D -- "通过" --> F{"月/日/时/分/秒范围"}
    F -- "失败" --> E3["parsing time value: month/day/hour/minute/second out of range"]
    F -- "通过" --> G{"仍有尾随文本?"}
    G -- "是" --> E4["parsing time value: extra text: remainder"]
    G -- "否" --> H["合法"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["payload 时间字符串"] --> Q["ConsumerConfig opt_start_time/pause_until（S153 预校验）"]
    P --> R["CONSUMER.PAUSE pause_until"]
    P --> S["STREAM.MSG.GET start_time"]
    Q --> T["js_go_rfc3339_parse_error"]
    R --> T
    S --> T
    T --> U{"合法?"}
    U -- "否" --> E["400/10025 invalid JSON: parsing time ..."]
    U -- "是" --> V["time::OffsetDateTime 解析与业务语义"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant J as json.Decoder / time.Time
    participant H as handler
    C->>J: payload 含 opt_start_time / pause_until / start_time
    J->>J: time.Time.UnmarshalJSON → time.Parse(RFC3339, value)
    alt 结构、范围或尾随错误
        J-->>C: 400/10025 invalid JSON: parsing time ...
    else 合法
        J-->>H: time.Time
        H-->>C: 正常响应
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant V as js_go_rfc3339_parse_error
    C->>S: payload（时间字段）
    S->>V: 字符串值
    V->>V: 逐 token、范围与尾随检查
    alt 非法
        V-->>S: parsing time ... 文案
        S-->>C: 400/10025 invalid JSON: ...
    else 合法
        S->>S: time::OffsetDateTime 解析与业务语义
        S-->>C: 正常响应
    end
```

## 6. 上游依据与对应表

| 上游位置 | nats-server v2.15.4 | nats-rs v0.517.0 |
| --- | --- | --- |
| `ConsumerConfig.OptStartTime` | `*time.Time`，JSON 解码阶段 `time.ParseError` → 10025，与 deliver_policy 无关 | `js_validate_consumer_config_types` 对字符串调用 Go 兼容助手 |
| `ConsumerConfig.PauseUntil` | 同上 | 同上 |
| `CONSUMER.PAUSE.pause_until` | 请求字段 `time.Time`，非法字符串 10025 | `js_parse_consumer_pause_request` 先调用助手 |
| `STREAM.MSG.GET.start_time` | 请求字段 `*time.Time`，非法字符串 10025 | `js_msg_get_time_field` 先调用助手 |
| 错误格式 | `time.ParseError`（结构/范围/尾随） | `js_go_rfc3339_parse_error` 复刻 |
| 合法形式 | 小数秒、偏移、零时间 | 同（time crate 继续负责最终 `OffsetDateTime`） |

## 7. 验证

官方 async-nats 创建 memory stream `S154`（subjects `s154.>`），共 34 个原始探针：

- **CONSUMER.CREATE 的 28 个配置探针**：
  - `opt_start_time` 非法/边缘：`"bad"`（deliver all 与 by_start_time 各一）、空串（各一）、缺时区（各一）、
    小写 `t`、小写 `z`、仅日期、尾随 `x`、月份 13、小时 25、`00:00:00.Z`、空格分隔 → 全部 400/10025
    Go `time.ParseError` 文案；`opt_start_time:null` + `by_start_time` → 10094 未设置（上游语义）。
  - `opt_start_time` 合法：小数秒 9 位、`+08:00` 偏移、零时间 → 创建成功；`null` + deliver all 成功。
  - `pause_until` 非法：`"bad"`、空串、缺时区、月份 13、小写 `z`、空格分隔 → 10025；合法小数秒、
    偏移、零时间 → 成功。
- **CONSUMER.PAUSE 的 4 个请求探针**：`pause_until` 为 `"bad"`、空串、缺时区 → 10025 完整
  ParseError 文案；合法小数秒 → 成功。
- **STREAM.MSG.GET 的 2 个请求探针**：`start_time` 为 `"bad"`、缺时区 → 10025 完整 ParseError 文案。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。

## 8. 边界

- 仅 memory stream `S154`、单机、单账户 `$G`、raw 请求、默认 strict；仅验证
  `CONSUMER.CREATE` 的 `opt_start_time`/`pause_until`、`CONSUMER.PAUSE.pause_until`、
  `STREAM.MSG.GET.start_time`。
- 仅验证上述 34 个探针；未验证 `DIRECT.GET` 的 `start_time`、其他 API 的时间字段、逗号小数分隔、
  非 `+08:00` 偏移（如负偏移）、闰秒、极端年份、多错误同时存在的首错顺序、包含引号/反斜杠的值、
  typed async-nats、update 路径、集群/leaf/gateway。
- 未覆盖 S153 的其余类型边界、S152 的重复枚举键/多错误优先级、S151 的嵌套未知字段与连续多 JSON、
  S150 的 pinned id 解除/unpinned advisory/`signalNewMessages`、S149 起始位置选择与交付序列、
  S148 其余 action 值、S147 ack_wait 组合、S146 policy 解码其他值、S145 空 token/`foo*bar`/数字
  policy、S144 subject filter 组合、S143 多字节/update、Direct 合法语义、Sourcing、priority 完整
  功能、filter 与 stream subjects 包含关系、no_responders、file store/重启恢复、pause/inactive、
  heartbeat/重连、动态更新/重载、mirror/source、域切换、并发、多账户/tier、慢消费者；其余
  JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整
  nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
