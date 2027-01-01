# S197 JetStream 消费者 opt_start_time 的 RFC3339Nano 规范化

**范围**：v0.560.0。修复消费者创建请求中 `opt_start_time` 原样保留字符串、与 Go `time.Time` 重新序列化结果不一致的问题。Go 的 `time.Time` JSON 编码使用 RFC3339Nano 语义：零偏移写为 `Z`、小数秒尾随零移除、非零偏移保留。候选此前将请求原文存入 config，因此 `2026-01-01T00:00:00.123000000Z`、`+00:00` 与带尾随零的非零偏移在 CREATE/INFO/LIST 中与参考不同。

- **上游依据**：
  - `ConsumerConfig.OptStartTime *time.Time` 的 JSON 标签为 `omitempty`。请求经 `encoding/json` 解码为 `time.Time`，响应/INFO 再编码时由 `time.Time.MarshalJSON` 输出 RFC3339Nano：`2006-01-02T15:04:05.999999999Z07:00`。小数秒最右侧零被移除；零偏移输出 `Z`；非零偏移保持原偏移。
  - `normalizeConsumerConfig` 只显式将 `PauseUntil` 转为 UTC，不改变 `OptStartTime` 的偏移；因此 `OptStartTime` 需保留偏移但采用 Go 的规范化文本。`PauseUntil` 则先转 UTC 再以同一 RFC3339Nano 规则输出（S196 已覆盖）。
  - `selectStartingSeqNo` 对 `by_start_time` 使用解析后的时间点；文本规范化不改变时刻、起始序列或 metadata level。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：在消费者解析移除 null 后、计算 metadata 之前，解析 `opt_start_time` 的 RFC3339 字符串，用 `time` 的 Rfc3339 格式重新输出并写回；不调用 UTC 转换，从而保留非零偏移。输出会移除小数秒尾随零，零偏移表示为 `Z`。暂停时间继续沿用 S196 的 UTC 转换。
- **测试**：[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>) 新增 `consumer_time_canonicalization_matches_reference_nats_server`（S197，1 normalized event）。所有消费者位于 `S197` memory stream：
  - **A（尾随零 + Z）**：`opt_start_time="2026-01-01T00:00:00.123000000Z"`，`deliver_policy=by_start_time` → CREATE 与 INFO 规范化为 `2026-01-01T00:00:00.123Z`。候选修复前保留 `.123000000Z`。
  - **B（零偏移）**：`opt_start_time="2026-01-01T00:00:00+00:00"` → `2026-01-01T00:00:00Z`。候选修复前保留 `+00:00`。
  - **C（非零偏移 + 尾随零）**：`opt_start_time="2026-01-01T08:00:00.120000000+08:00"` → `2026-01-01T08:00:00.12+08:00`，验证偏移保留且尾随零移除。
  - **D（pause 对照）**：`pause_until="2099-01-01T08:00:00.123000000+08:00"` → `2099-01-01T00:00:00.123Z` 且 `_nats.req.level=1`，验证 S196 的 UTC 转换与尾随零输出已一致。
  - **LIST**：逐个比较四个消费者的 `opt_start_time`、`pause_until` 与仅含 `_nats.req.level` 的 metadata；三项规范化和 metadata 均须一致。
- **结果与敏感性**：
  - 修复前运行 S197，失败于 7 个事件键：`a_create`、`a_info`、`b_create`、`b_info`、`c_create`、`c_info`、`list`；D 及其 INFO 均一致。
  - 临时令规范化后的 `opt_start_time` 不写回（保留请求原文）后，复用同一 7 个差异；恢复后 S197 与全部 46 项 consumer 相关 websocket 回归通过，clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory stream、durable explicit-ACK pull、无消息交付、官方 async-nats 原始请求；未验证年 0/负年份、RFC3339 无法表达的偏移秒、超过纳秒精度、更新请求携带 opt_start_time、`by_start_time` 与删除/过期组合、暂停自然到期、重启/file/limits/集群复制、typed async-nats 完整 Config 路径。`pause_until` 的 UTC 转换行为以 S196 为主，本场景只保留尾随零对照。
- 其余 JetStream、调度、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## 1. 业务流程图

```mermaid
flowchart LR
    A["官方 async-nats CONSUMER.CREATE 带 opt_start_time"] --> B["JSON 解码为时间点"]
    B --> C["既有 RFC3339 校验与 null 清理"]
    C --> D["按 Go time.Time.MarshalJSON 规则规范化"]
    D --> E["移除小数秒尾随零"]
    D --> F["零偏移输出 Z；非零偏移保留"]
    E --> G["写回 config.opt_start_time"]
    F --> G
    G --> H["CREATE 响应与 INFO 输出规范化文本"]
    G --> I["CONSUMER.LIST 输出规范化文本"]
    G --> J["by_start_time 按同一时间点选择起始序列"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_consumer_config_with_limits"] --> B["类型/RFC3339 校验"]
    B --> C["移除 null 的 opt_start_time/pause_until"]
    C --> D["pause_until：解析并转 UTC（S196）"]
    D --> E{"opt_start_time 为字符串?"}
    E -- "否" --> H["计算 metadata 级别"]
    E -- "是" --> F["OffsetDateTime::parse RFC3339"]
    F --> G{"解析成功?"}
    G -- "是" --> I["保留 offset 的 Rfc3339 格式化"]
    I --> J["写回 canonical opt_start_time"]
    G -- "否" --> H
    J --> H
    H --> K["继续默认值/存储"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["请求 opt_start_time 原文"] --> B[".123000000Z / +00:00 / .120000000+08:00"]
    B --> C["解析为 OffsetDateTime（保留 offset）"]
    C --> D["Rfc3339 规范化"]
    D --> E[".123Z / Z / .12+08:00"]
    E --> F["config.opt_start_time"]
    F --> G["CONSUMER.CREATE 响应"]
    F --> H["CONSUMER.INFO"]
    F --> I["CONSUMER.LIST"]
    B --> J["pause_until 改写 UTC（另一字段）"]
    J --> K["2099-01-01T00:00:00.123Z"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant M as 消费者配置
    C->>S: CONSUMER.CREATE opt_start_time=2026-01-01T00:00:00.123000000Z
    S->>S: JSON 解码为 time.Time
    S->>S: setStaticConsumerMetadata 等规范化
    S->>M: 存储时间点（MarshalJSON 将输出 .123Z）
    S-->>C: consumer_create_response（opt_start_time=...123Z）
    C->>S: CONSUMER.INFO
    S-->>C: config.opt_start_time=...123Z
    C->>S: CONSUMER.CREATE opt_start_time=...+08:00
    S->>M: 保留 offset，小数秒去除尾随零
    S-->>C: consumer_create_response（...12+08:00）
    C->>S: CONSUMER.CREATE pause_until=2099-01-01T08:00:00.123000000+08:00
    S->>S: normalizeConsumerConfig 转 UTC
    S-->>C: pause_until=2099-01-01T00:00:00.123Z，req.level=1
    C->>S: CONSUMER.LIST
    S-->>C: 四个消费者的规范化时间与 metadata
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.560.0
    participant P as js_parse_consumer_config_with_limits
    participant M as JsConsumer.config
    C->>S: CONSUMER.CREATE opt_start_time=2026-01-01T00:00:00.123000000Z
    S->>P: 解析并校验 RFC3339
    P->>P: OffsetDateTime::parse → 保留 offset 的 Rfc3339 格式化
    P->>M: 写回 2026-01-01T00:00:00.123Z
    S-->>C: consumer_create_response
    C->>S: CONSUMER.INFO
    S-->>C: config.opt_start_time=...123Z
    C->>S: CONSUMER.CREATE opt_start_time=...+08:00
    P->>P: 规范化并保留 +08:00
    S-->>C: consumer_create_response（...12+08:00）
    C->>S: CONSUMER.CREATE pause_until=2099-01-01T08:00:00.123000000+08:00
    P->>P: S196 路径转 UTC 并减去偏移
    S-->>C: pause_until=2099-01-01T00:00:00.123Z，req.level=1
    C->>S: CONSUMER.LIST
    S-->>C: 读取存储的规范时间；metadata 仅 req.level
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `time.Time` JSON 解码/编码 | 消费者 parser 的 `opt_start_time` 规范化 | RFC3339Nano 尾随零移除、零偏移 `Z`、保留非零偏移 |
| `ConsumerConfig.OptStartTime` | `JsConsumer.config.opt_start_time` | 创建响应与 INFO 输出同一规范文本 |
| `setStaticConsumerMetadata` 不改变 OptStartTime 偏移 | 与 pause 规范化分离的实现 | opt_start_time 不调用 UTC 转换 |
| `time.Time.MarshalJSON` 的小数秒规则 | `time` Rfc3339 格式 | `.123000000` → `.123`，`.120000000` → `.12` |
| `normalizeConsumerConfig` 的 PauseUntil UTC | S196 UTC 转换 | 两个时间字段采用不同规范化规则但输出均与 Go 一致 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.560.0。
- **覆盖**：S197A 尾随零+Z、B 零偏移、C 非零偏移+尾随零、D pause UTC+尾随零；CREATE、INFO、LIST 的时间与 metadata。
- **未覆盖**：见上方边界；不将本场景扩展为所有资产时间字段、持久化重启、集群或完整 versioning。
- **托管CI核验**：v0.560.0 原生 Windows `main` run 53088310174、标签 `v0.560.0` run 53088316871 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S197 及全部 606 项测试。

- **结论**：`opt_start_time` 现按 Go `time.Time` 的 RFC3339Nano 规则规范化，保留偏移并去除小数秒尾随零；修复前 7 个事件差异，禁用写回可重现。该增量是消费者时间表示的局部对齐，**不代表完整 nats-server v2.15.4 1:1 或 1.0**。
