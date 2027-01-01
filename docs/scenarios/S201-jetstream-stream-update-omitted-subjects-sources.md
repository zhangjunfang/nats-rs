# S201 JetStream STREAM.UPDATE 省略 subjects/sources 的完整替换语义

**范围**：v0.564.0。修复 STREAM.UPDATE 对 subjects 与 sources 两个结构字段的省略处理。上游把更新请求解码为完整 `StreamConfigRequest`，未提供的字段是零值而非旧值；因此省略 `subjects` 会清空旧 subjects，省略 `sources` 会清空旧 sources；随后 `checkStreamCfg` 在 subjects 为空且无 mirror/sources 时将 subjects 默认设置为 `[stream_name]`。候选此前以旧配置为底合并请求字段，导致旧 subjects/sources 被保留。

- **上游依据**：
  - `jsStreamUpdateRequest` 将请求直接解码到新的 `StreamConfigRequest`，不是对旧配置做 patch；未出现的 `subjects` 或 `sources` 为 nil。显式 `subjects:null`、`subjects:[]` 或 `sources:null`、`sources:[]` 也都成为空值。
  - `checkStreamCfg`：`if len(cfg.Subjects)==0 { if cfg.Mirror == nil && len(cfg.Sources)==0 { cfg.Subjects = append(cfg.Subjects, cfg.Name) } }`；若 sources 非空且 subjects 为空，则 subjects 保持空并由 JSON `omitempty` 省略。mirror 场景的不可变/移除规则由 S200 覆盖。
  - 该规则影响 UPDATE 响应与后续 INFO 的 `config.subjects`/`config.sources`，也影响更新后流的 subject 匹配范围。本场景不改变其他字段（如 max_msgs、limits）的候选合并语义；完整替换其余字段仍是已知整体缺口。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - 更新块读取 `update` 是否包含 `mirror`、`subjects`、`sources` 键；不含某键时先从待更新配置删除对应旧字段，再合并请求字段。
  - 合并后移除值为 `null` 或空数组的 `subjects`、`sources`（mirror 的 null 处理由 S200 保持）。
  - 规范化 mirror/sources 时间并完成 mirror 不可变检查后，计算最终是否存在非空 mirror/sources/subjects：subjects 为空且无 mirror/sources → `subjects=[name]`；否则若 subjects 为空则删除该键，保持省略投影。
  - storage/retention 等既有校验、mirror 不可变错误、sources 更新时间规范化未改。
- **测试**：[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>) 新增 `stream_update_omitted_subjects_and_sources_match_reference_nats_server`（S201，1 normalized event）。创建源流 `S201REF` 以及以下流，执行 STREAM.UPDATE 后比较 UPDATE 响应中的 subjects/sources 与 STREAM.INFO：
  - **A（省略 subjects）**：`S201A` 初始 subjects `["s201.old.>"]`，更新仅含 name/storage；参考 subjects 变为 `["S201A"]`。候选修复前保留旧 subjects。
  - **B（省略 sources）**：`S201B` 初始 sources `[{"name":"S201REF"}]`、无 subjects；更新仅含 name/storage；参考移除 sources 并默认 subjects `["S201B"]`。候选修复前保留旧 sources/空 subjects。
  - **C（显式空 subjects）**：`S201C` 初始自定义 subjects，更新 `subjects:[]`；参考默认 `["S201C"]`。候选修复前已有 S200 默认逻辑，本用例作为回归保持通过。
  - **D（sources 存在且省略 subjects）**：`S201D` 初始自定义 subjects 与 sources；更新包含 sources、不含 subjects；参考保留 sources，subjects 为空并省略。候选修复前保留旧 subjects。
- **结果与敏感性**：
  - 修复前运行 S201，失败于 6 个事件键：`a_update_omit_subjects`、`S201A_info_after`、`b_update_omit_sources`、`S201B_info_after`、`d_update_sources_without_subjects`、`S201D_info_after`；C 的 UPDATE/INFO 已一致。
  - 临时禁用 subjects/sources 省略移除后，S201 重现同样 6 个差异；恢复后 S201、3 项 STREAM.UPDATE 回归、3 项 mirror/source 回归、S198 与 clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory stream、无消息交付、官方 raw STREAM.UPDATE/INFO；仅覆盖 subjects 与 sources 的省略/null/空数组和默认 subjects 交互。STREAM.UPDATE 对其他字段（如 max_msgs、limits、duplicate_window 等）仍采用候选字段合并，未实现完整配置替换；mirror 不可变规则、sources 时间规范化、运行期 mirror/source 投递、重启/file/集群、typed async-nats 完整 StreamConfig 路径不在本场景范围。
- 其余 JetStream、调度、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE 请求"] --> B["检查 update 是否包含 mirror/subjects/sources 键"]
    B --> C["省略键：先从旧 config 删除对应字段"]
    C --> D["合并请求字段"]
    D --> E["移除 null/空数组的 subjects/sources"]
    E --> F["规范化时间并执行 mirror 不可变检查"]
    F --> G{"最终 subjects 为空?"}
    G -- "是" --> H{"mirror 与 sources 均为空?"}
    H -- "是" --> I["subjects=[stream_name]"]
    H -- "否" --> J["移除 subjects 键（保持省略）"]
    G -- "否" --> K["保留请求 subjects"]
    I --> L["既有校验并更新"]
    J --> L
    K --> L
    L --> M["UPDATE 响应与 INFO"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.UPDATE 分支"] --> B["update_has_subjects_key / update_has_sources_key"]
    B --> C{"subjects 键缺失?"}
    C -- "是" --> D["config.remove(subjects)"]
    C -- "否" --> E["合并请求 subjects"]
    D --> E
    E --> F{"sources 键缺失?"}
    F -- "是" --> G["config.remove(sources)"]
    F -- "否" --> H["合并请求 sources"]
    G --> H
    H --> I["移除 subjects/sources 的 null/空数组"]
    I --> J["js_normalize_stream_source_times"]
    J --> K["mirror 不可变检查（S200）"]
    K --> L{"has_subjects?"}
    L -- "是" --> M["不变"]
    L -- "否" --> N{"has_mirror 或 has_sources?"}
    N -- "否" --> O["subjects=[name]"]
    N -- "是" --> P["remove subjects"]
    M --> Q["既有 storage/retention 等校验"]
    O --> Q
    P --> Q
    Q --> R["保存并返回 UPDATE 响应"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["旧 config.subjects / sources"] --> B{"请求键存在?"}
    C["请求 subjects[] / sources[]"] --> B
    B -- "省略" --> D["删除旧值"]
    B -- "存在" --> E["合并后值"]
    D --> F["输出空 subjects/sources 中间状态"]
    E --> F
    F --> G["去 null/空数组"]
    G --> H["最终 has_subjects / has_sources / mirror"]
    H --> I["默认 subjects=[name] 或保持空"]
    I --> J["存储 config"]
    J --> K["STREAM.UPDATE 响应"]
    J --> L["STREAM.INFO"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant M as StreamConfig
    C->>S: STREAM.CREATE S201A subjects=[s201.old.>]
    S->>M: 保存旧 subjects
    C->>S: STREAM.UPDATE S201A {name,storage}（无 subjects）
    S->>S: 解码完整 StreamConfigRequest：Subjects=nil
    S->>S: checkStreamCfg：无 mirror/sources 且 subjects 空 → [S201A]
    S->>M: 保存 subjects=[S201A]
    S-->>C: stream_update_response（subjects=[S201A]）
    C->>S: STREAM.INFO S201A
    S-->>C: subjects=[S201A]
    C->>S: STREAM.UPDATE S201B（无 sources）
    S->>S: Sources=nil → 移除旧 sources；无 mirror/sources → subjects=[S201B]
    S->>M: 保存普通流
    S-->>C: stream_update_response
    C->>S: STREAM.UPDATE S201D（sources 存在，无 subjects）
    S->>S: subjects 空且 sources 非空 → 不默认，保持省略
    S->>M: sources 保留，subjects 省略
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.564.0
    participant U as STREAM.UPDATE 分支
    participant M as StreamConfig
    C->>S: STREAM.CREATE S201A subjects=[s201.old.>]
    S->>M: 保存旧 subjects
    C->>S: STREAM.UPDATE S201A {name,storage}
    S->>U: 解析 update 键集合
    U->>U: 无 subjects 键 → config.remove(subjects)
    U->>U: 清 null/空数组、规范化、mirror 检查
    U->>U: has_subjects=false 且无 mirror/sources → subjects=[S201A]
    S->>M: 保存 subjects=[S201A]
    S-->>C: stream_update_response
    C->>S: STREAM.UPDATE S201B（无 sources）
    U->>U: 无 sources 键 → remove(sources) → subjects=[S201B]
    S-->>C: stream_update_response
    C->>S: STREAM.UPDATE S201D（sources 存在，无 subjects）
    U->>U: subjects 空且 sources 非空 → 不默认、删除空 subjects
    S-->>C: stream_update_response（subjects 省略、sources 保留）
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| STREAM.UPDATE 完整 `StreamConfigRequest` 解码 | UPDATE 键缺失检测 + 删除旧 subjects/sources | 省略字段不继承旧值 |
| null / 空数组零值 | 合并后移除 null/空数组 | 投影省略空字段 |
| `checkStreamCfg` 默认 subjects | 最终 has_subjects/has_sources/mirror 判断 | 无 mirror/sources 且 subjects 空 → [name] |
| sources 非空时不默认 subjects | 同上 | sources 存在时 subjects 保持空并省略 |
| 其余字段完整替换 | 候选仍部分字段合并 | 未在本场景实现 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.564.0。
- **覆盖**：S201A subjects 省略、B sources 省略、C subjects 空数组、D sources 非空且 subjects 省略；UPDATE 响应与 INFO 的 subjects/sources。
- **未覆盖**：见上方边界；特别是 STREAM.UPDATE 对其他字段的完整配置替换语义、镜像/来源运行期投递、持久化重启、集群或 typed async-nats 完整 StreamConfig 路径。
- **托管CI核验**：v0.564.1 原生 Windows `main` run 53110333865、标签 `v0.564.1` run 53110339798 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S201、S115 加固及全部 610 项测试。

- **结论**：STREAM.UPDATE 的 subjects/sources 省略与空数组处理现按完整替换和默认 subjects 规则执行；修复前 6 个差异，禁用省略移除可重现。该增量是 STREAM.UPDATE 结构字段替换语义的局部对齐，**不代表完整 nats-server v2.15.4 1:1 或 1.0**。
