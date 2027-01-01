# S198 JetStream Stream mirror/sources opt_start_time 的 RFC3339Nano 规范化

**范围**：v0.561.0。修复 Stream mirror 与 sources 配置中 `opt_start_time` 原样保留字符串、与 Go `time.Time` 重新序列化结果不一致的问题。`StreamSource.OptStartTime` 为 `*time.Time`，Go 在解码配置后按 RFC3339Nano 输出：小数秒尾随零移除、零偏移写 `Z`、非零偏移保留。候选此前将校验通过的字符串原样写入配置，导致 STREAM.CREATE 后的 STREAM.INFO 中 mirror/sources 时间文本与参考不同。

- **上游依据**：
  - `StreamConfig.Mirror` 与 `StreamConfig.Sources` 都使用 `StreamSource`；其 `OptStartTime *time.Time` 标签为 `omitempty`。JSON 解码为 `time.Time`，再次编码时由 `time.Time.MarshalJSON` 输出 RFC3339Nano：`2006-01-02T15:04:05.999999999Z07:00`。尾随小数零移除；零偏移写 `Z`；非零偏移保留原偏移。
  - 该规范化与消费者 `opt_start_time` 相同（S197），但发生在 Stream 配置的 mirror/sources 嵌套对象中。既有 S169 只覆盖无小数、UTC `Z` 的 mirror 时间，S198 补充尾随零、`+00:00`、带尾随零的非零偏移以及 sources 数组。
  - 规范化仅改变序列化文本，不改变时间点；非法 RFC3339、错误类型、unknown field 与跨流校验仍按原顺序报错。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - 新增 `js_canonicalize_stream_source_time`：读取 `opt_start_time` 字符串，RFC3339 解析后保留偏移用 Rfc3339 格式化并写回。
  - 新增 `js_normalize_stream_source_times`：分别处理 `config.mirror` 与 `config.sources` 中各元素的同名字段。
  - 在 `js_parse_create` 将请求解码为 config 对象后立即调用；随后既有的类型、未知字段、语义、跨流与默认值逻辑读取规范化后的配置。校验失败路径与运行时镜像/源逻辑未改。
- **测试**：[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>) 新增 `stream_source_time_canonicalization_matches_reference_nats_server`（S198，1 normalized event）。先创建源流 `S198REF`，再创建并读取以下流：
  - **A（mirror 尾随零 + Z）**：`opt_start_time="2024-01-02T03:04:05.123000000Z"` → INFO 中 `2024-01-02T03:04:05.123Z`。
  - **B（mirror 零偏移）**：`2024-01-02T03:04:05+00:00` → `2024-01-02T03:04:05Z`。
  - **C（mirror 非零偏移 + 尾随零）**：`2024-01-02T11:04:05.120000000+08:00` → `2024-01-02T11:04:05.12+08:00`。
  - **D（sources 尾随零 + Z）**：`sources:[{"name":"S198REF","opt_start_time":"2024-01-02T03:04:05.123000000Z"}]` → `2024-01-02T03:04:05.123Z`。
  - **E（sources 非零偏移 + 尾随零）**：`2024-01-02T11:04:05.120000000+08:00` → `2024-01-02T11:04:05.12+08:00`。
  - 每个流保存 STREAM.CREATE 响应概要，并用既有 `s169_stream_info` 比较 STREAM.INFO 的完整 mirror/sources 对象（包含时间、名称、filter、transforms 等投影）。
- **结果与敏感性**：
  - 修复前运行 S198，失败于 5 个 INFO 事件键：`a_info`、`b_info`、`c_info`、`d_info`、`e_info`；所有 CREATE 响应概要一致。
  - 临时跳过 `js_normalize_stream_source_times` 后，S198 重新出现同样 5 个差异；恢复后 S198、3 项既有 mirror/source 回归与 clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory stream、无消息交付的 mirror/sources 创建与 STREAM.INFO；源流的镜像/来源运行期投递语义未在本场景扩展。未验证 STREAM.UPDATE 的 mirror/sources 路径、年 0/负年份、偏移秒、超过纳秒精度、源流删除/重建、消费者 opt_start_time（由 S197 覆盖）、暂停时间（由 S196 覆盖）、重启/file/limits/集群复制、typed async-nats 完整 StreamConfig 路径。
- 其余 JetStream、调度、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## 1. 业务流程图

```mermaid
flowchart LR
    A["官方 async-nats STREAM.CREATE（mirror/sources 带 opt_start_time）"] --> B["JSON 解码 StreamConfig"]
    B --> C["RFC3339 校验通过"]
    C --> D["对 mirror 与每个 source 规范化 opt_start_time"]
    D --> E["移除小数秒尾随零"]
    D --> F["零偏移写 Z；非零偏移保留"]
    E --> G["存储 config.mirror/sources"]
    F --> G
    G --> H["STREAM.INFO 输出规范化时间"]
    G --> I["镜像/来源运行期逻辑使用同一时间点"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_create"] --> B["js_decode_stream_config_request → config 对象"]
    B --> C["js_normalize_stream_source_times"]
    C --> D{"config.mirror 是对象?"}
    D -- "是" --> E["js_canonicalize_stream_source_time(mirror)"]
    D -- "否" --> F{"config.sources 是数组?"}
    E --> F
    F -- "是" --> G["遍历每个对象 source 并规范化"]
    F -- "否" --> H["既有类型/未知字段/语义/跨流/默认值校验"]
    G --> H
    E --> H
    H --> I["存储 stream.config"]
    I --> J["STREAM.INFO 投影 mirror/sources"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["mirror/sources 请求 opt_start_time 原文"] --> B[".123000000Z / +00:00 / .120000000+08:00"]
    B --> C["解析为 OffsetDateTime（保留 offset）"]
    C --> D["Rfc3339 规范化（RFC3339Nano 等价）"]
    D --> E[".123Z / Z / .12+08:00"]
    E --> F["config.mirror.opt_start_time 或 config.sources[i].opt_start_time"]
    F --> G["STREAM.CREATE 响应"]
    F --> H["STREAM.INFO 的 mirror/sources"]
    F --> I["applySource/mirror 消费者起始时间使用同一时间点"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant M as StreamConfig
    C->>S: STREAM.CREATE S198REF
    S-->>C: stream_create_response
    C->>S: STREAM.CREATE S198A mirror.opt_start_time=2024-01-02T03:04:05.123000000Z
    S->>S: JSON 解码为 time.Time
    S->>M: 保存 mirror 配置（MarshalJSON 输出 .123Z）
    S-->>C: stream_create_response
    C->>S: STREAM.INFO S198A
    S-->>C: config.mirror.opt_start_time=2024-01-02T03:04:05.123Z
    C->>S: STREAM.CREATE S198D sources[0].opt_start_time=...+08:00
    S->>M: 保留 offset，小数秒去除尾随零
    C->>S: STREAM.INFO S198D
    S-->>C: config.sources[0].opt_start_time=...12+08:00
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.561.0
    participant P as js_parse_create
    participant M as StreamConfig
    C->>S: STREAM.CREATE S198REF
    S-->>C: stream_create_response
    C->>S: STREAM.CREATE S198A mirror.opt_start_time=2024-01-02T03:04:05.123000000Z
    S->>P: 解码请求
    P->>P: js_normalize_stream_source_times
    P->>P: OffsetDateTime::parse → 保留 offset 的 Rfc3339 格式化
    P->>M: 写回 mirror.opt_start_time=...123Z
    S-->>C: stream_create_response
    C->>S: STREAM.INFO S198A
    S-->>C: config.mirror.opt_start_time=...123Z
    C->>S: STREAM.CREATE S198D sources[0].opt_start_time=...+08:00
    P->>P: 遍历 sources 并保留 offset 规范化
    C->>S: STREAM.INFO S198D
    S-->>C: config.sources[0].opt_start_time=...12+08:00
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `StreamSource.OptStartTime *time.Time` | `js_normalize_stream_source_times` | mirror 与 sources 的时间字段 |
| `time.Time.MarshalJSON` RFC3339Nano | `js_canonicalize_stream_source_time` | 去尾随零、零偏移 Z、保留非零偏移 |
| Stream 配置解码/校验顺序 | `js_parse_create` 解码后调用规范化 | 保持既有错误路径与语义校验 |
| mirror/sources 启动消费者使用时间点 | 未改动运行期逻辑 | 规范化文本代表同一时间点 |
| STREAM.INFO config 投影 | 既有 `js_stream_info` | mirror/sources 输出规范化文本 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.561.0。
- **覆盖**：S198A/B/C mirror 三种时间形式、D/E sources 两种时间形式；STREAM.INFO 的完整 mirror/sources 对象与 STREAM.CREATE 概要。
- **未覆盖**：见上方边界；不将本场景扩展为 mirror/source 运行期投递、STREAM.UPDATE 时间路径、持久化重启、集群或完整 versioning。
- **托管CI核验**：v0.561.0 原生 Windows `main` run 53092884468、标签 `v0.561.0` run 53092891387 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S198 及全部 607 项测试。

- **结论**：Stream mirror/sources 的 `opt_start_time` 现按 Go `time.Time` 的 RFC3339Nano 规则规范化，偏移语义与时间点不变；修复前 5 个 INFO 差异，禁用规范化调用可重现。该增量是 Stream 嵌套时间表示的局部对齐，**不代表完整 nats-server v2.15.4 1:1 或 1.0**。
