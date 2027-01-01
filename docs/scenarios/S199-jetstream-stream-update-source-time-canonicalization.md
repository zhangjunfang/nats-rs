# S199 JetStream STREAM.UPDATE 对 sources opt_start_time 的 RFC3339Nano 规范化

**范围**：v0.562.0。修复 STREAM.UPDATE 更新 sources 时 `opt_start_time` 未按 Go `time.Time` 规则规范化的问题。S198 只覆盖 STREAM.CREATE 路径；候选更新路径将请求字段合并到现有 config 后直接校验/存储，未调用时间规范化，因此 UPDATE 响应与随后 INFO 中 sources 的时间文本仍保留请求原始偏移或尾随零。

- **上游依据**：
  - STREAM.UPDATE 请求经 `unmarshalRequest` 解码为 `StreamConfigRequest`，`StreamSource.OptStartTime` 再次由 `encoding/json` 解码为 `time.Time`；配置校验、存储和响应编码使用 Go 的 RFC3339Nano 输出：小数秒尾随零移除、零偏移写 `Z`、非零偏移保留。
  - `configUpdateCheckLocked` 禁止修改非空 mirror，但允许 sources 更新；sources 中的时间在解码后自然规范化。本场景只验证 sources 更新路径，不扩展 mirror 不可变规则。
  - 规范化仅改变文本表示，不改变更新时间点、源消费者起始时刻、校验结果或运行期源投递。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：在 STREAM.UPDATE 分支把 `update` 字段合并进现有 config 后、执行 storage/retention/etc 校验前，调用 S198 已有的 `js_normalize_stream_source_times(&mut config)`。该函数同时处理 `config.mirror` 与 `config.sources` 每个元素的 `opt_start_time`；UPDATE 合并语义、错误顺序与其他字段校验未改。
- **测试**：[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>) 新增 `stream_update_source_time_canonicalization_matches_reference_nats_server`（S199，1 normalized event）：
  - 创建源流 `S199REF` 和 sourced 流 `S199A`，初始 `sources[0].opt_start_time="2024-01-02T03:04:05.123Z"`，记录初始 STREAM.INFO。
  - 三次 STREAM.UPDATE 均携带完整基础字段（name/subjects/storage/sources）：
    1. `2024-01-02T03:04:05.123000000Z` → UPDATE 响应与 INFO 中 `2024-01-02T03:04:05.123Z`。
    2. `2024-01-02T03:04:05+00:00` → `2024-01-02T03:04:05Z`。
    3. `2024-01-02T11:04:05.120000000+08:00` → `2024-01-02T11:04:05.12+08:00`。
  - 每次比较 UPDATE 响应中的 `sources` 与 STREAM.INFO 的完整 mirror/sources 对象；响应类型、错误字段与初始 INFO 也纳入归一化事件。
- **结果与敏感性**：
  - 修复前运行 S199，失败于 6 个事件键：`update_trailing_zero`、`info_trailing_zero`、`update_zero_offset`、`info_zero_offset`、`update_offset_trailing_zero`、`info_offset_trailing_zero`；初始 INFO 与 CREATE 概要一致。
  - 临时跳过 STREAM.UPDATE 合并后的 `js_normalize_stream_source_times` 调用后，S199 重现同样 6 个差异；恢复后 S199、3 项 mirror/source 回归、S198 与 clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory stream、无消息交付、官方 async-nats 原始 STREAM.UPDATE 与 STREAM.INFO；仅验证 sources 时间更新。未验证：非空 mirror 在 UPDATE 中的不可变规则（上游 400/10055，仍是候选已知未实现差异）、STREAM.UPDATE 的完整字段替换语义、源流运行期投递、年 0/负年份、偏移秒、超过纳秒精度、STREAM.UPDATE 其他时间字段、重启/file/limits/集群复制、typed async-nats 完整 StreamConfig 路径。
- 其余 JetStream、调度、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## 1. 业务流程图

```mermaid
flowchart LR
    A["官方 async-nats STREAM.UPDATE 完整配置（sources opt_start_time）"] --> B["解析请求与既有校验准备"]
    B --> C["将请求字段合并到现有 stream config"]
    C --> D["js_normalize_stream_source_times"]
    D --> E["保留偏移按 RFC3339Nano 规范化 sources 时间"]
    E --> F["既有 storage/retention/特性/语义校验"]
    F --> G["存储更新后 config"]
    G --> H["STREAM.UPDATE 响应 sources 为规范化时间"]
    G --> I["STREAM.INFO sources 为规范化时间"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.UPDATE.<name> 分支"] --> B["解析请求为 JSON 对象"]
    B --> C["config = 现有 stream.config"]
    C --> D["for key,value in update（除 name）→ insert"]
    D --> E["js_normalize_stream_source_times(&mut config)"]
    E --> F["mirror.opt_start_time 与 sources[i].opt_start_time"]
    F --> G{"有效 RFC3339 字符串?"}
    G -- "是" --> H["OffsetDateTime::parse → 保留 offset 的 Rfc3339 写回"]
    G -- "否" --> I["保持原值，交由既有校验"]
    H --> J["storage/retention/特性/语义校验"]
    I --> J
    J --> K["写入 stream.config"]
    K --> L["UPDATE 响应与 INFO 投影"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE 请求 sources opt_start_time 原文"] --> B[".123000000Z / +00:00 / .120000000+08:00"]
    B --> C["合并进 config.sources[i]"]
    C --> D["解析并保留 offset 格式化"]
    D --> E[".123Z / Z / .12+08:00"]
    E --> F["更新后的 stream.config.sources"]
    F --> G["STREAM.UPDATE 响应 config.sources"]
    F --> H["后续 STREAM.INFO config.sources"]
    B --> I["既有校验路径（未改变）"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant M as StreamConfig
    C->>S: STREAM.CREATE S199A sources[0].opt_start_time=...123Z
    S->>M: 存储初始 sources
    S-->>C: stream_create_response
    C->>S: STREAM.UPDATE（sources opt_start_time=...123000000Z）
    S->>S: JSON 解码为 time.Time
    S->>M: 校验并保存（MarshalJSON 输出 .123Z）
    S-->>C: stream_update_response（sources=...123Z）
    C->>S: STREAM.INFO
    S-->>C: sources[0].opt_start_time=...123Z
    C->>S: STREAM.UPDATE（+00:00 / +08:00 偏移）
    S->>M: 按 RFC3339Nano 保留 offset 或零偏移 Z
    S-->>C: stream_update_response（规范时间）
    C->>S: STREAM.INFO
    S-->>C: config.sources[0] 为规范时间
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.562.0
    participant U as STREAM.UPDATE 分支
    participant M as StreamConfig
    C->>S: STREAM.CREATE S199A sources[0].opt_start_time=...123Z
    S-->>C: stream_create_response
    C->>S: STREAM.UPDATE（sources opt_start_time=...123000000Z）
    S->>U: 解析请求并合并字段
    U->>U: js_normalize_stream_source_times(&mut config)
    U->>U: 保留 offset 写回 .123Z
    S->>M: 既有校验通过后保存
    S-->>C: stream_update_response（sources=...123Z）
    C->>S: STREAM.INFO
    S-->>C: sources[0].opt_start_time=...123Z
    C->>S: STREAM.UPDATE（+00:00 / +08:00）
    U->>U: 保留 offset / 零偏移 Z 规范化
    S-->>C: stream_update_response
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| STREAM.UPDATE 解码 `StreamSource.OptStartTime *time.Time` | STREAM.UPDATE 合并后 `js_normalize_stream_source_times` | 每次更新的 sources 时间规范化 |
| `time.Time.MarshalJSON` RFC3339Nano | `js_canonicalize_stream_source_time` | 去尾随零、零偏移 Z、保留非零偏移 |
| 更新后存储 config | `for key,value in update` 合并 + 规范化 | UPDATE 响应与 INFO 读取规范化配置 |
| sources 更新允许 | 不改变既有合并/校验逻辑 | 时间文本变更不被误判为错误 |
| mirror 不可变检查 | 仍未实现 | 本场景不验证；见明确差异 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.562.0。
- **覆盖**：S199A 三次 sources 更新时间形式；UPDATE 响应 sources 与 STREAM.INFO 的完整 mirror/sources 对象；S198 创建路径与三项既有 mirror/source 回归。
- **未覆盖**：见上方边界；尤其不宣称 STREAM.UPDATE mirror 不可变或完整字段替换语义已经实现。
- **托管CI核验**：v0.562.0 原生 Windows `main` run 53097301541、标签 `v0.562.0` run 53097307056 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S199 及全部 608 项测试。

- **结论**：STREAM.UPDATE 合并后的 sources `opt_start_time` 现已按 Go RFC3339Nano 规范化，UPDATE 响应与 INFO 一致；修复前 6 个差异，禁用调用可重现。该增量是更新路径时间表示的局部对齐，**不代表完整 nats-server v2.15.4 1:1 或 1.0**。
