# S196 JetStream 消费者 pause_until 创建时 UTC 归一化

**范围**：v0.559.0。修复消费者创建请求中带时区偏移的 `pause_until` 未被转换为 UTC 存储的问题。上游 `normalizeConsumerConfig` 在 `PauseUntil != nil && PauseUntil.Location() != time.UTC` 时将其替换为 UTC；候选此前保留请求原始偏移字符串，导致创建响应、INFO 与 CONSUMER.LIST 的 `config.pause_until` 与参考不同，即使实际暂停截止时刻相同。

- **上游依据**：
  - `consumer.go normalizeConsumerConfig`：`if config.PauseUntil != nil && config.PauseUntil.Location() != time.UTC { utc := config.PauseUntil.UTC(); config.PauseUntil = &utc }`。注释明确说明配置应始终以 UTC 存储。`setConsumerConfigDefaults` 在检查配置前调用该函数，创建/更新的规范化配置、响应与 INFO 都使用它。
  - JSON 时间按 RFC3339 解码，`+08:00`、`-08:00` 等偏移表示同一瞬间；归一化只改变表示，不改变截止时刻、暂停状态或所需 API level。
  - 带小数秒的时间保留纳秒精度。`CONSUMER.LIST` 使用存储配置投影，因此也必须是归一化后的 UTC 字符串。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：在消费者解析完成既有类型/RFC3339 校验、移除 `null` 之后，读取 `pause_until` 字符串，使用 RFC3339 解析得到 `OffsetDateTime`，经 `js_time_utc_string` 转为 UTC 后写回。非 null 的零时间也保留并归一化为 `0001-01-01T00:00:00Z`；已为 `Z` 的时间保持原瞬间。归一化发生在 `_nats.req.level` 计算之前，暂停状态与动态 metadata 不受影响。
- **测试**：[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>) 新增 `consumer_pause_utc_normalization_matches_reference_nats_server`（S196，1 normalized event）。同一 `S196` memory stream 上：
  - **A（正偏移）**：`pause_until="2099-01-01T08:00:00+08:00"` → 创建响应与 INFO 中为 `2099-01-01T00:00:00Z`，`_nats.req.level=1`。候选修复前保留 `+08:00` 原文。
  - **B（负偏移）**：`pause_until="2098-12-31T16:00:00-08:00"` → 归一化为 `2099-01-01T00:00:00Z`，同样要求级别 1。候选修复前保留 `-08:00`。
  - **C（偏移 + 纳秒）**：`pause_until="2099-01-01T08:00:00.123456789+08:00"` → `2099-01-01T00:00:00.123456789Z`，验证偏移转换不丢失小数秒精度。候选修复前保留正偏移与纳秒原文。
  - **LIST**：对 A/B/C 三个消费者的 `config.pause_until` 与仅含 `_nats.req.level` 的 metadata 逐个比较；C 的纳秒字符串也必须一致。
- **结果与敏感性**：
  - 修复前运行 S196，失败于 7 个事件键：`a_create`、`a_info`、`b_create`、`b_info`、`c_create`、`c_info`、`list`。
  - 临时把归一化后的 UTC 值不写回（保留原始偏移）后，S196 重新出现同样 7 个差异；恢复写回后 S196 与全部 45 项 consumer 相关 websocket 回归通过，clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory stream、durable explicit-ACK pull、无消息交付与官方 async-nats 原始请求；未验证年 0/负年份偏移、超过纳秒的精度、暂停自然到期后的投影、PAUSE 接口更新（既有 S114 已覆盖）、更新请求携带偏移 pause、消费者重启、file、limits、集群复制、typed async-nats 完整 Config 路径。`opt_start_time` 的归一化语义未在本场景宣称。
- 其余 JetStream、调度、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## 1. 业务流程图

```mermaid
flowchart LR
    A["官方 async-nats CONSUMER.CREATE（pause_until 带偏移）"] --> B["解析 JSON/RFC3339 并执行既有校验"]
    B --> C["normalizeConsumerConfig 等价归一化"]
    C --> D{"已解析时间的位置为 UTC?"}
    D -- "是" --> E["保留原 UTC 值"]
    D -- "否" --> F["转换为 UTC 同一瞬间"]
    E --> G["计算 _nats.req.level（非零 pause → 1）"]
    F --> G
    G --> H["存储 config.pause_until 与 metadata"]
    H --> I["CREATE 响应与 INFO：显示归一化 UTC"]
    H --> J["CONSUMER.LIST：显示归一化 UTC 与持久化 req.level"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_consumer_config_with_limits"] --> B["类型与 RFC3339 校验"]
    B --> C["移除 null 的 opt_start_time/pause_until"]
    C --> D{"pause_until 为字符串?"}
    D -- "否" --> G["继续既有默认值与校验"]
    D -- "是" --> E["OffsetDateTime::parse RFC3339"]
    E --> F{"解析成功?"}
    F -- "是" --> H["js_time_utc_string 转为 UTC 文本"]
    H --> I["config.insert pause_until"]
    F -- "否" --> G
    I --> J["js_consumer_required_api_level"]
    G --> J
    J --> K["写入 metadata 并完成构造"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["请求 pause_until 字符串"] --> B["+08:00 / -08:00 / 纳秒 + 偏移"]
    B --> C["解析为 RFC3339 OffsetDateTime"]
    C --> D["同一瞬间转 UTC"]
    D --> E["UTC RFC3339 字符串"]
    E --> F["config.pause_until"]
    F --> G["CONSUMER.CREATE 响应"]
    F --> H["CONSUMER.INFO config"]
    F --> I["CONSUMER.LIST config"]
    F --> J["暂停到期判断（按瞬间，不受显示偏移影响）"]
    F --> K["_nats.req.level=1 的 pause 条件"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant M as 消费者配置
    C->>S: CONSUMER.CREATE pause_until=2099-01-01T08:00:00+08:00
    S->>S: 解码 RFC3339，setConsumerConfigDefaults
    S->>S: normalizeConsumerConfig → PauseUntil.UTC()
    S->>M: 保存 2099-01-01T00:00:00Z 与 req.level=1
    S-->>C: consumer_create_response（UTC pause，动态 metadata）
    C->>S: CONSUMER.INFO
    S-->>C: config.pause_until=2099-01-01T00:00:00Z
    C->>S: CONSUMER.CREATE pause_until=2099-01-01T08:00:00.123456789+08:00
    S->>M: 保存 UTC 且保留纳秒的 pause
    S-->>C: consumer_create_response
    C->>S: CONSUMER.LIST
    S-->>C: 每个消费者的 pause_until 均为 UTC；metadata 仅 req.level
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.559.0
    participant P as js_parse_consumer_config_with_limits
    participant M as JsConsumer.config
    C->>S: CONSUMER.CREATE pause_until=2099-01-01T08:00:00+08:00
    S->>P: 解析并校验 RFC3339
    P->>P: null 清理后 OffsetDateTime::parse
    P->>P: js_time_utc_string → 2099-01-01T00:00:00Z
    P->>M: 写入归一化 pause_until 与 req.level=1
    S-->>C: consumer_create_response（UTC）
    C->>S: CONSUMER.INFO
    S-->>C: config.pause_until=2099-01-01T00:00:00Z
    C->>S: CONSUMER.CREATE pause_until=2099-01-01T08:00:00.123456789+08:00
    P->>P: 解析并转 UTC，保留 .123456789
    S-->>C: consumer_create_response
    C->>S: CONSUMER.LIST
    S-->>C: 读取存储 UTC pause；过滤动态 metadata 仅留 req.level
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `normalizeConsumerConfig` 的 `PauseUntil.UTC()` | 消费者 parser 的 pause 归一化块 | 非 UTC 偏移转换为同一瞬间的 UTC 文本 |
| `setConsumerConfigDefaults` 调用 `normalizeConsumerConfig` | 解析流程的 cleanup 之后 | 创建响应与 INFO 均使用归一化值 |
| `time.Time` RFC3339 纳秒输出 | `js_time_utc_string` + `time` RFC3339 | 保留小数秒精度 |
| 持久化 config.pause_until | `JsConsumer.config` | CONSUMER.LIST 输出 UTC |
| PauseUntil 非零 → required level 1 | `js_consumer_required_api_level` | 归一化不改变 metadata 级别 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.559.0。
- **覆盖**：S196A +08:00 偏移、B -08:00 偏移、C +08:00 带纳秒；CREATE、INFO、LIST 的 `pause_until` 与 metadata。
- **未覆盖**：见上方边界；不将本场景扩展为 `opt_start_time` 归一化、暂停自然到期、更新携带偏移 pause、持久化重启、集群或完整 versioning。
- **托管CI核验**：v0.559.0 原生 Windows `main` run 53084092633、标签 `v0.559.0` run 53084100350 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S196 及全部 605 项测试。

- **结论**：创建请求的 `pause_until` 现转换为 UTC 存储与投影，偏移不改变截止瞬间，纳秒精度保留；修复前 7 个事件差异，禁用 UTC 写回可重现。该增量是消费者时间字段的局部对齐，**不代表完整 nats-server v2.15.4 1:1 或 1.0**。
