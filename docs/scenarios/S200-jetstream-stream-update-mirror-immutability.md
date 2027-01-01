# S200 JetStream STREAM.UPDATE mirror 不可变与提升默认 subjects

**范围**：v0.563.0。修复 STREAM.UPDATE 的 mirror 语义：上游只允许移除 mirror（提升为普通流），禁止更改非空 mirror 或给普通流新增 mirror；mirror 从 nil 变为非 nil、或非 nil mirror 与旧值不相等时返回 `400/10055 stream mirror configuration can not be updated`。候选更新块此前没有该检查，且因采用字段合并而非完整配置替换，省略 mirror 时保留旧 mirror。另补齐 mirror 被移除后上游 `checkStreamCfg` 的默认 subjects 规则：subjects 为空且 mirror 与 sources 均为空时，subjects 默认设置为 `[stream_name]`。

- **上游依据**：
  - `stream.go configUpdateCheckLocked`：`if cfg.Mirror != nil && !reflect.DeepEqual(cfg.Mirror, old.Mirror) { return NewJSStreamMirrorNotUpdatableError() }`，错误为 `400/10055`，描述 `stream mirror configuration can not be updated`。因此新 mirror 非空且与旧 mirror 不等时（包括从无到有）报错；新 mirror 为 nil 时允许，即移除并提升为普通流。
  - STREAM.UPDATE 解码为完整 `StreamConfigRequest`，省略 `mirror` 或显式 `mirror:null` 都使新 mirror 为 nil；`checkStreamCfg` 在 `len(cfg.Subjects)==0 && cfg.Mirror==nil && len(cfg.Sources)==0` 时执行 `cfg.Subjects = append(cfg.Subjects, cfg.Name)`。
  - S198/S199 已使 mirror/sources 的 `opt_start_time` 在创建与更新路径按 Go RFC3339Nano 规范化；本场景在规范化后比较 mirror，因此同一时间点的不同表示应视为相等而非“已修改”。
  - 本增量不改变 `sources` 的更新/运行期语义，也不宣称已完成 STREAM.UPDATE 对所有字段的完整替换语义。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - UPDATE 块在合并前读取非 null 的旧 mirror；若请求不含 `mirror` 键，则从待更新配置删除旧 mirror；若合并后为 `null` 也移除。
  - 合并后调用既有的 `js_normalize_stream_source_times`，随后比较新 mirror：`new_mirror.is_some() && new_mirror != old_mirror` 返回 400/10055。
  - mirror 检查后，若最终配置无 mirror、无 sources 且 subjects 为空，则写入 `subjects=[name]`；与上游默认规则一致。
  - 不改 storage/retention、其他字段校验、sources 更新路径或镜像运行期投递。
- **测试**：[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>) 新增 `stream_update_mirror_immutability_matches_reference_nats_server`（S200，1 normalized event）。创建源流 `S200REF`/`S200REF2`、多个 mirror 流与普通流 `S200F`，然后执行 7 次 STREAM.UPDATE 并比较 UPDATE 响应及后续 STREAM.INFO：
  - **A（改 mirror 名称）**：`S200A` 的 mirror 从 `S200REF` 改为 `S200REF2`；参考返回 400/10055，INFO 仍保留旧 mirror。候选修复前成功更改。
  - **B（改 mirror 时间）**：`S200B` 的 mirror 增加 `opt_start_time="2024-01-02T03:04:05.123Z"`；参考 400/10055，INFO mirror 仍无时间。
  - **C（完全相同 mirror）**：`S200C` 重提相同 mirror；参考成功、mirror 不变。
  - **D（省略 mirror）**：`S200D` 更新请求仅含 name/storage；参考成功、mirror 移除、subjects 变为 `["S200D"]`。候选修复前保留旧 mirror；仅补 mirror 检查但未补默认 subjects 时，D INFO 仍有 subjects 差异。
  - **E（显式 mirror:null）**：`S200E` 与 D 等价，参考成功、mirror 移除、subjects `["S200E"]`。
  - **F（普通流新增 mirror）**：`S200F` 原 mirror 为 nil，更新加入 mirror；参考 400/10055并保持无 mirror。候选修复前成功新增。
  - **G（等价时间表示）**：`S200G` 以 `mirror.opt_start_time="2024-01-02T03:04:05.123000000Z"` 更新已有 `.123Z` mirror；经 S198/S199 规范化后两边相等，参考与候选均成功、mirror 保留规范 `.123Z`。该用例确保先规范化再比较，避免误报 10055。
- **结果与敏感性**：
  - 修复前运行 S200，失败于 10 个事件键：`a_update_changed_name`、`S200A_info_after`、`b_update_changed_time`、`S200B_info_after`、`d_update_omit_mirror`、`S200D_info_after`、`e_update_null_mirror`、`S200E_info_after`、`f_update_add_mirror`、`S200F_info_after`；C/G 及其 INFO 一致。
  - 仅加入 mirror 不可变/移除逻辑后，A/B/F 全部对齐，D/E 仅 INFO 的 subjects 仍不同；补默认 subjects 后通过。最终修复上临时禁用默认 subjects 分支，会重现 `S200D_info_after`、`S200E_info_after` 两个差异。恢复后 S200、S199、S198、3 项 mirror/source 回归与 clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory stream、无消息交付、官方 async-nats 原始 STREAM.UPDATE/INFO；仅覆盖 mirror 不可变、mirror 移除提升及该路径的默认 subjects。STREAM.UPDATE 对其他字段（如 subjects 省略、limits、storage 之外设置）的完整替换语义仍未整体实现；sources 省略是否清除等未在本场景验证。未验证 mirror/source 运行期投递、年 0/负年份、偏移秒、超纳秒、重启/file/limits/集群复制、typed async-nats 完整 StreamConfig 路径。
- 其余 JetStream、调度、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE 请求"] --> B["读取旧 mirror（非 null）"]
    B --> C{"请求包含 mirror 键?"}
    C -- "否" --> D["从待更新配置移除旧 mirror"]
    C -- "是" --> E["合并请求 mirror（null 视为移除）"]
    D --> F["规范化 mirror/sources 时间"]
    E --> F
    F --> G{"新 mirror 非空且不等于旧 mirror?"}
    G -- "是" --> H["400/10055 stream mirror configuration can not be updated"]
    G -- "否" --> I{"无 mirror、无 sources、subjects 为空?"}
    I -- "是" --> J["subjects=[stream_name]"]
    I -- "否" --> K["保留配置"]
    J --> L["既有校验并更新"]
    K --> L
    L --> M["STREAM.UPDATE 响应与 INFO"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.UPDATE 分支"] --> B["old_mirror = 旧 config.mirror 非 null 值"]
    B --> C{"update.contains_key(mirror)?"}
    C -- "否" --> D["config.remove(mirror)"]
    C -- "是" --> E["合并 update 字段"]
    D --> E
    E --> F{"config.mirror == null?"}
    F -- "是" --> G["config.remove(mirror)"]
    F -- "否" --> H["继续"]
    G --> I["js_normalize_stream_source_times"]
    H --> I
    I --> J{"new_mirror.is_some() && new_mirror != old_mirror?"}
    J -- "是" --> K["返回 400/10055"]
    J -- "否" --> L{"subjects 为空 && mirror 无 && sources 空?"}
    L -- "是" --> M["insert subjects=[name]"]
    L -- "否" --> N["不修改 subjects"]
    M --> O["既有 storage/retention/特性校验"]
    N --> O
    O --> P["保存并响应"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["旧 stream.config.mirror"] --> B["old_mirror（可空）"]
    C["STREAM.UPDATE 请求 mirror"] --> D{"键存在?"}
    D -- "对象" --> E["规范化等价时间后得到 new_mirror"]
    D -- "null" --> F["new_mirror = nil（提升）"]
    D -- "省略" --> G["删除旧 mirror → new_mirror = nil（提升）"]
    B --> H{"new_mirror 非空且 != old_mirror?"}
    E --> H
    F --> H
    G --> H
    H -- "是" --> I["400/10055"]
    H -- "否" --> J["普通流默认 subjects = [name]（若 subjects/sources 为空）"]
    J --> K["存储 config 与 UPDATE 响应"]
    K --> L["STREAM.INFO"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant M as StreamConfig
    C->>S: STREAM.CREATE S200A mirror=S200REF
    S->>M: 保存 mirror
    C->>S: STREAM.UPDATE S200A mirror=S200REF2
    S->>S: configUpdateCheckLocked：new mirror != old mirror
    S-->>C: 400/10055 stream mirror configuration can not be updated
    C->>S: STREAM.INFO S200A
    S-->>C: mirror 仍为 S200REF
    C->>S: STREAM.UPDATE S200D（省略 mirror）
    S->>S: cfg.Mirror = nil，允许提升
    S->>S: checkStreamCfg：subjects 为空且无 mirror/sources → [S200D]
    S->>M: 保存无 mirror、subjects=[S200D]
    S-->>C: stream_update_response（mirror 省略）
    C->>S: STREAM.INFO S200D
    S-->>C: mirror 不存在，subjects=[S200D]
    C->>S: STREAM.UPDATE S200G mirror.opt_start_time=...123000000Z
    S->>S: 解码/规范化后与旧 mirror.opt_start_time=...123Z 相等
    S-->>C: 成功，mirror 保持规范时间
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.563.0
    participant U as STREAM.UPDATE 分支
    participant M as StreamConfig
    C->>S: STREAM.CREATE S200A mirror=S200REF
    S->>M: 保存 mirror
    C->>S: STREAM.UPDATE S200A mirror=S200REF2
    S->>U: old_mirror=Some(S200REF)，合并并规范化
    U->>U: new_mirror != old_mirror
    S-->>C: 400/10055
    C->>S: STREAM.INFO S200A
    S-->>C: mirror 仍为 S200REF
    C->>S: STREAM.UPDATE S200D（省略 mirror）
    U->>U: update 不含 mirror → remove(mirror)，new=nil
    U->>U: 无 mirror/sources/subjects → subjects=[S200D]
    S->>M: 保存无 mirror、subjects=[S200D]
    S-->>C: stream_update_response
    C->>S: STREAM.UPDATE S200G（等价时间表示）
    U->>U: 合并后 js_normalize_stream_source_times
    U->>U: new_mirror == old_mirror（规范 .123Z）
    S-->>C: 成功并保留 mirror
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `configUpdateCheckLocked` mirror 不可变检查 | STREAM.UPDATE 合并后 mirror 比较 | 非空新 mirror 与旧值不等 → 400/10055 |
| `cfg.Mirror == nil` 允许移除提升 | 省略 mirror 删除旧键；null 移除 | 新 mirror 为 nil 时允许提升 |
| `checkStreamCfg` 默认 subjects | UPDATE 检查后 subjects 默认 | 无 mirror/sources 且 subjects 空 → subjects=[name]；仅提升路径验证 |
| S198/S199 时间规范化 | `js_normalize_stream_source_times` | 比较前等价时间返回同一对象 |
| 完整 StreamConfig 替换 | 候选仍部分采用字段合并 | 其他字段替换语义未在本场景实现 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.563.0。
- **覆盖**：S200A 改名称拒绝、B 改时间拒绝、C 完全相同允许、D 省略 mirror 提升并默认 subjects、E null mirror 提升、F 普通流新增 mirror 拒绝、G 等价时间表示允许。
- **未覆盖**：见上方边界；特别是 STREAM.UPDATE 对其他字段的完整替换语义、sources 省略清除、镜像/来源运行期、持久化重启、集群或完整 StreamConfig versioning 未验证。
- **托管CI核验**：v0.563.0 原生 Windows `main` run 53102689562、标签 `v0.563.0` run 53102694799 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S200 及全部 609 项测试。

- **结论**：STREAM.UPDATE 现已拒绝非空 mirror 修改/新增（400/10055），允许省略或 null 移除 mirror 并设置普通流默认 subjects；修复前 10 个差异，分阶段敏感性验证通过。该增量是 STREAM.UPDATE mirror 语义的局部对齐，**不代表完整 nats-server v2.15.4 1:1 或 1.0**。
