# S208 JetStream STREAM.UPDATE 可选对象字段校验（placement/transform/republish）

**范围**：v0.571.0。继续对齐 STREAM.UPDATE：上游 `checkStreamCfgLocked` 对 `subject_transform`、`republish`、`placement` 做语义校验与规范化；候选创建路径（S166–S168）已有这些检查，但更新路径缺少整套校验与空 placement 清理。

- **上游依据**（`checkStreamCfgLocked`）：
  - `subject_transform`：源非空且不是合法 subject → `400/10155` `stream transform source: invalid subject <src>`；`ValidateMapping(src,dest)` 失败 → `400/10156` `stream transform: <err>`。
  - `republish`：源为空时非 pedantic 归一化为 `>`；`dest == ">" && src == ">"` 且唯一 stream subject 等于 transform 源时非 pedantic 归一化为 transform 目标（implicit republish）；目标与任一 stream subject 冲突 → `500/10052` `stream configuration for republish destination forms a cycle`；`NewSubjectTransform(src,dest)` 失败 → `500/10052` `stream configuration for republish with transform from '<src>' to '<dest>' not valid`；校验后写回归一化 src/dest。
  - `placement`：空对象被移除；`preferred` 非空 → `500/10052` `preferred server not permitted in placement`；空 cluster/preferred 字符串与空/null tags 由 JSON `omitempty`/创建路径清理，对象无剩余字段时移除。
  - 这些校验发生在 `checkStreamCfg` 内、`configUpdateCheckLocked` 与保存之前；失败时原 stream 配置保持不变。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - 新增 `js_validate_stream_object_fields(kind, config, subjects, pedantic)`：从创建路径现有 transform/republish/placement 校验逻辑复制而来（创建路径保持原代码不变，后续集中重构可统一）；包含 null/空对象清理、transform 源与映射校验、republish 归一化/循环/映射校验、placement 空字段清理与 preferred 拒绝。
  - STREAM.UPDATE 在 S203/S204 默认化、S207 副本数校验之后、`duplicate_window` 默认化之前调用该函数，subjects 取 S201 默认化后的最终列表；`pedantic` 参数当前固定为 false（UPDATE 的 pedantic 语义未实现）。
  - 校验只影响是否接受更新及规范化结果；成功路径的其它默认化/合并语义（S201–S207）未改。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_object_field_validation_matches_reference_nats_server`（S208，1 normalized event）：
  - 正常创建 `S208A`（memory，`subjects=s208a.>`），记录 INFO before。
  - 依次发送七个 UPDATE（均含 name/subjects/storage）：
    - `p1_placement_preferred`：`placement.preferred="s208"`。
    - `p2_placement_empty`：`placement={}`。
    - `p7_placement_tags`：`placement={"tags":["s208"]}`。
    - `p3_transform_invalid_source`：`subject_transform={"src":"foo..bar","dest":"x"}`。
    - `p4_transform_invalid_destination`：`subject_transform={"src":"s208a.*","dest":"s208a.out.*"}`。
    - `p5_republish_cycle`：`republish={"src":"s208a.>","dest":"s208a.out.>"}`。
    - `p6_republish_invalid_transform`：`republish={"src":"s208a.*","dest":"bad..dest"}`。
  - 比较每个 UPDATE 响应的 type/error/config 投影（placement/subject_transform/republish/数值与基础字段）与最终 INFO。
- **结果与敏感性**：修复前 7 个事件键差异：`p1_placement_preferred`、`p2_placement_empty`、`p3_transform_invalid_source`、`p4_transform_invalid_destination`、`p5_republish_cycle`、`p6_republish_invalid_transform`、`S208A_info_after`；`p7_placement_tags` 合法更新与创建/INFO before 均匹配。用 v0.570.0（不含 S208）源码重跑重现同样 7 个差异；恢复后 S208、10 项 `stream_update`、3 项 mirror/source、S198、`jetstream` 目标 20 项、S166/S167/S168 transform/republish 创建校验回归与 clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API，无消息发布/交付、无消费者、无 file 数据写入或重启恢复。未覆盖：UPDATE pedantic 语义（helper 固定 false，且 update 的 pedantic 标志仍未按上游从请求分离）、placement 集群/tags 运行期与 preferred 空值边界、transform/republish 实际消息变换与重新发布运行期、mirror/sources 流、字段类型/非法 JSON 解码、服务器级 limit 配置、年0/负年份、偏移秒、超纳秒、typed async-nats 完整 StreamConfig 路径；STREAM.UPDATE 其余字段完整替换仍未实现。
- **结论**：STREAM.UPDATE 对 placement/subject_transform/republish 的校验、空值与规范化现已与上游一致；修复前 7 个差异，回退到 v0.570.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE 请求"] --> B["解码为完整 StreamConfig"]
    B --> C["checkStreamCfg 默认化与基础校验"]
    C --> D{"subject_transform 合法?"}
    D -- "否" --> E1["400/10155 或 400/10156"]
    D -- "是" --> F{"republish 合法?"}
    F -- "否" --> E2["500/10052 cycle 或 invalid transform"]
    F -- "是" --> G{"placement preferred 非空?"}
    G -- "是" --> E3["500/10052 preferred server not permitted in placement"]
    G -- "否" --> H["清空空 placement 字段并 configUpdateCheckLocked"]
    H --> I["保存并返回 UPDATE 响应"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.UPDATE 分支"] --> B["S201 默认 subjects、S203/S204 默认化、S207 副本校验"]
    B --> C["js_validate_stream_object_fields"]
    C --> D["清理 null/空 mirror/sources/transform/republish"]
    D --> E{"transform 源非法?"}
    E -- "是" --> E1["400/10155 stream transform source: invalid subject"]
    E -- "否" --> F{"transform 映射非法?"}
    F -- "是" --> E2["400/10156 stream transform: err"]
    F -- "否" --> G{"republish dest 与 subjects 冲突?"}
    G -- "是" --> E3["500/10052 republish destination forms a cycle"]
    G -- "否" --> H{"republish 映射非法?"}
    H -- "是" --> E4["500/10052 republish with transform ... not valid"]
    H -- "否" --> I["placement 空字段清理与 preferred 检查"]
    I --> J{"preferred 非空?"}
    J -- "是" --> E5["500/10052 preferred server not permitted in placement"]
    J -- "否" --> K["duplicate_window 默认化与其它既有校验"]
    K --> L["保存并返回 UPDATE 响应"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["旧 stream config"] --> B["S201–S207 默认化/合并后的候选 config"]
    C["UPDATE 的 transform/republish/placement"] --> B
    B --> D["对象字段校验与规范化"]
    D -- "非法" --> E["UPDATE 错误响应；旧配置不变"]
    D -- "合法" --> F["空 placement 移除；republish src/dest 归一化"]
    F --> G["configUpdateCheck 与保存"]
    G --> H["UPDATE 响应 config"]
    H --> I["STREAM.INFO 对象字段投影"]
    E --> J["STREAM.INFO 仍为旧配置"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant K as checkStreamCfgLocked
    participant M as StreamConfig
    C->>S: STREAM.CREATE S208A subjects s208a.>
    S->>M: 保存初始配置
    C->>S: STREAM.UPDATE S208A placement.preferred=s208
    S->>K: placement preferred 检查
    K-->>S: 500/10052 preferred server not permitted in placement
    S-->>C: stream_update_response error
    C->>S: STREAM.UPDATE S208A placement={}
    K->>M: 空 placement 移除并保存
    S-->>C: stream_update_response success 无 placement
    C->>S: STREAM.UPDATE S208A placement tags=[s208]
    K->>M: 保留 placement tags
    S-->>C: stream_update_response success
    C->>S: STREAM.UPDATE S208A subject_transform src=foo..bar dest=x
    K-->>S: 400/10155 stream transform source: invalid subject foo..bar
    C->>S: STREAM.UPDATE S208A transform src=s208a.* dest=s208a.out.*
    K-->>S: 400/10156 stream transform: mapping error
    C->>S: STREAM.UPDATE S208A republish src=s208a.> dest=s208a.out.>
    K-->>S: 500/10052 republish destination forms a cycle
    C->>S: STREAM.UPDATE S208A republish src=s208a.* dest=bad..dest
    K-->>S: 500/10052 republish transform not valid
    C->>S: STREAM.INFO S208A
    S-->>C: 保留 placement tags，无 transform/republish
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.571.0
    participant U as js_validate_stream_object_fields
    participant M as 配置与状态
    C->>S: STREAM.CREATE S208A subjects s208a.>
    S->>M: 保存初始配置
    C->>S: STREAM.UPDATE S208A placement.preferred=s208
    S->>U: 传入最终 subjects 与非 pedantic 标志
    U-->>S: 500/10052 preferred server not permitted in placement
    S-->>C: stream_update_response error
    C->>S: STREAM.UPDATE S208A placement={}
    U->>M: 空 placement 移除并保存
    S-->>C: stream_update_response success 无 placement
    C->>S: STREAM.UPDATE S208A placement tags=[s208]
    U->>M: 保留 placement tags
    S-->>C: stream_update_response success
    C->>S: STREAM.UPDATE S208A subject_transform src=foo..bar dest=x
    U-->>S: 400/10155 stream transform source: invalid subject foo..bar
    C->>S: STREAM.UPDATE S208A transform src=s208a.* dest=s208a.out.*
    U-->>S: 400/10156 stream transform: mapping error
    C->>S: STREAM.UPDATE S208A republish src=s208a.> dest=s208a.out.>
    U-->>S: 500/10052 republish destination forms a cycle
    C->>S: STREAM.UPDATE S208A republish src=s208a.* dest=bad..dest
    U-->>S: 500/10052 republish transform not valid
    C->>S: STREAM.INFO S208A
    S-->>C: 保留 placement tags，无 transform/republish
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `checkStreamCfgLocked` SubjectTransform | `js_validate_stream_object_fields` | 无效源 400/10155；映射错误 400/10156 |
| `checkStreamCfgLocked` RePublish | `js_validate_stream_object_fields` | 循环检测、映射错误、src/dest 归一化 |
| `checkStreamCfgLocked` Placement | `js_validate_stream_object_fields` | 空对象移除、空字段清理、preferred 拒绝 |
| 失败不写回 | UPDATE 返回路径 | 错误响应且原配置/INFO 不变 |
| 创建路径既有校验 | 保持原代码 | S166–S168 回归通过 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.571.0。
- **覆盖**：S208A 七个 UPDATE 探针（preferred、空 placement、合法 tags、transform 非法源/目标、republish 循环/非法映射）的 UPDATE 响应与最终 INFO。
- **未覆盖**：见上方边界；尤其不宣称 UPDATE pedantic 语义、placement 运行期、transform/republish 实际消息运行期、字段类型/非法 JSON 解码或 STREAM.UPDATE 其余字段完整替换已完成。
- **托管CI核验**：v0.571.0 原生 Windows `main` run 53149350516、标签 `v0.571.0` run 53149357117 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：STREAM.UPDATE 对 placement/subject_transform/republish 的校验与规范化现在与上游一致；修复前 7 个差异，回退到 v0.570.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
