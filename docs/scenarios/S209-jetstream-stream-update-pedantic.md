# S209 JetStream STREAM.UPDATE pedantic 模式

**范围**：v0.572.0。继续对齐 STREAM.UPDATE：上游请求的 `pedantic` 属于 `StreamConfigRequest` 顶层标志，经 `checkStreamCfg(&ncfg.StreamConfig, acc, ncfg.Pedantic)` 影响默认化与校验，但不属于 `StreamConfig`、不写入配置也不在响应中返回；候选更新路径此前忽略该标志并把它当作普通字段合并进配置。

- **上游依据**：
  - `StreamConfigRequest` 含 `StreamConfig` 与 `Pedantic`；`jsStreamUpdateRequest` 以 `ncfg.Pedantic` 调用 `checkStreamCfg`；响应 `StreamInfo.Config` 只包含 `StreamConfig`，不含 `pedantic`。
  - pedantic 下 `max_msgs`、`max_msgs_per_subject`、`max_bytes`、`max_msg_size`、`max_consumers` 小于 -1 → `400/10157` `pedantic mode: <field> must be set to -1`；0 仍归一化为 -1。
  - pedantic 下 `duplicate_window` 缺省（0）且无 mirror/sources、`max_age != 0 && max_age < 2m` → `400/10157` `pedantic mode: duplicate window cannot be bigger than max age`（非 pedantic 会取 min(max_age,2m)）。
  - pedantic 下 `republish` 源为空 → `400/10157` `pedantic mode: republish source can not be empty`；`republish` 的 `dest/src=">"` 满足 implicit republish 条件 → `400/10157` `pedantic mode: implicit republish based on subject transform`（非 pedantic 会归一化）。
  - 校验在保存前；失败时原 stream 配置与 INFO 不变。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - UPDATE 分支解析顶层 `pedantic` 为 `update_pedantic`；合并请求字段时跳过 `pedantic`，不再写入配置。
  - 在数值限制归一化前，若 pedantic 且五个限制之一 `< -1`，按上游顺序（max_msgs、max_msgs_per_subject、max_bytes、max_msg_size、max_consumers）返回 400/10157 原文案。
  - 在 `duplicate_window` 缺省/0 的默认化分支中，若 pedantic、无 mirror/sources 且 `max_age` 在 (0, 2m) 内，返回 400/10157；否则保持原有 min(max_age,2m) 默认。
  - 调用 `js_validate_stream_object_fields` 时传入 `update_pedantic`，使 S208 的 republish/transform pedantic 分支生效。
  - 非 pedantic 路径的默认化/合并语义（S201–S208）未改。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_pedantic_mode_matches_reference_nats_server`（S209，1 normalized event）：
  - 正常创建 `S209A`（memory，`subjects=s209a.>`），记录 INFO before。
  - 九个 pedantic UPDATE（均含 name/subjects/storage/`pedantic=true`）：
    - `u1_pedantic_valid`：`max_msgs=10`（合法，验证响应 config 不含 pedantic）。
    - `u2_pedantic_max_msgs`：`max_msgs=-2`。
    - `u3_pedantic_max_msgs_per_subject`：`max_msgs_per_subject=-2`。
    - `u4_pedantic_max_bytes`：`max_bytes=-2`。
    - `u5_pedantic_max_msg_size`：`max_msg_size=-2`。
    - `u6_pedantic_max_consumers`：`max_consumers=-2`。
    - `u7_pedantic_duplicate_default`：`max_age=60s`、省略 duplicate_window。
    - `u8_pedantic_republish_empty_src`：`republish={"src":"","dest":"out.>"}`。
    - `u9_pedantic_implicit_republish`：`subject_transform={"src":"s209a.>","dest":"out.>"}`、`republish={"src":">","dest":">"}`。
  - 比较每个 UPDATE 响应（type/error/配置投影，含 `pedantic` 字段是否出现）与最终 INFO。
- **结果与敏感性**：修复前 10 个事件键差异：`u1`–`u9` 的 UPDATE 与 `S209A_info_after`；u1 因响应配置写入 `pedantic=true` 而不同，u2–u9 因候选非 pedantic 接受而不同。用 v0.571.0（不含 S209）源码重跑重现同样 10 个差异；恢复后 S209、11 项 `stream_update`、3 项 mirror/source、S198、`jetstream` 目标 20 项、S166/S167/S168 transform/republish 创建回归与 clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API，无消息发布/交付、无消费者、无 file 数据写入或重启恢复。仅实现上述 UPDATE pedantic 子集；未覆盖 pedantic duplicate window 服务器 limit（`duplicate window limits are higher than current limits`）、subject delete marker TTL 与 TTL/rollup 交互、message schedules 与 rollup、sealed pedantic、镜像相关 pedantic、字段类型/非法 JSON 解码、UPDATE 其余字段完整替换、运行期 transform/republish、mirror/sources 运行期、年0/负年份、偏移秒、超纳秒、typed async-nats 完整 StreamConfig 路径。
- **结论**：STREAM.UPDATE 的 pedantic 标志分离、五个数值限制越界、默认 duplicate_window 与 republish pedantic 分支现已与上游一致；修复前 10 个差异，回退到 v0.571.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE 请求（含 pedantic）"] --> B["解码 StreamConfigRequest：Config 与 Pedantic 分离"]
    B --> C["checkStreamCfg(pedantic)"]
    C --> D{"pedantic 越界限制或默认 duplicate/republish?"}
    D -- "命中" --> E["400/10157 pedantic mode: ..."]
    D -- "未命中" --> F["configUpdateCheck 与保存"]
    F --> G["响应 Config 不含 pedantic"]
    E --> H["原 stream 配置与 INFO 不变"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.UPDATE 分支"] --> B["解析 update_pedantic；合并时跳过 pedantic"]
    B --> C{"pedantic 且 max_msgs/<per>/max_bytes/max_msg_size/max_consumers < -1?"}
    C -- "是" --> E1["400/10157 pedantic mode: <field> must be set to -1"]
    C -- "否" --> D["五个限制 0 或 < -1 → -1（pedantic 下 < -1 已被拒绝）"]
    D --> E["S201–S208 默认化/校验，对象校验传入 update_pedantic"]
    E --> F{"duplicate_window 缺省/0 且无 mirror/sources?"}
    F -- "是" --> G{"pedantic 且 max_age 在 (0, 2m)?"}
    G -- "是" --> E2["400/10157 duplicate window cannot be bigger than max age"]
    G -- "否" --> H["duplicate_window 默认 min(max_age,2m)"]
    F -- "否" --> I["移除/保留 duplicate_window"]
    H --> J["configUpdateCheck 与保存"]
    I --> J
    J --> K["UPDATE 响应 config 不含 pedantic"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["UPDATE 请求 pedantic 顶层字段"] --> B["解析为 update_pedantic 标志，不进入 StreamConfig"]
    C["UPDATE 数值限制/duplicate_window/republish"] --> D["pedantic 校验与默认化"]
    B --> D
    D -- "非法" --> E["UPDATE 错误响应；旧配置不变"]
    D -- "合法" --> F["保存 StreamConfig（无 pedantic）"]
    F --> G["UPDATE 响应 config"]
    G --> H["STREAM.INFO 投影"]
    E --> I["STREAM.INFO 仍为旧配置"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant K as checkStreamCfg
    participant M as StreamConfig
    C->>S: STREAM.CREATE S209A subjects s209a.>
    S->>M: 保存初始配置
    C->>S: STREAM.UPDATE S209A pedantic=true max_msgs=10
    S->>K: 以 Pedantic=true 调用 checkStreamCfg
    K->>M: 保存合法配置（不含 pedantic）
    S-->>C: stream_update_response config 无 pedantic
    C->>S: STREAM.UPDATE S209A pedantic=true max_msgs=-2
    K-->>S: 400/10157 pedantic mode: max_msgs must be set to -1
    C->>S: STREAM.UPDATE S209A pedantic=true max_msgs_per_subject=-2
    K-->>S: 400/10157 pedantic mode: max_msgs_per_subject must be set to -1
    C->>S: STREAM.UPDATE S209A pedantic=true max_bytes=-2
    K-->>S: 400/10157 pedantic mode: max_bytes must be set to -1
    C->>S: STREAM.UPDATE S209A pedantic=true max_msg_size=-2
    K-->>S: 400/10157 pedantic mode: max_msg_size must be set to -1
    C->>S: STREAM.UPDATE S209A pedantic=true max_consumers=-2
    K-->>S: 400/10157 pedantic mode: max_consumers must be set to -1
    C->>S: STREAM.UPDATE S209A pedantic=true max_age=60s
    K-->>S: 400/10157 duplicate window cannot be bigger than max age
    C->>S: STREAM.UPDATE S209A pedantic=true republish src="" dest=out.>
    K-->>S: 400/10157 republish source can not be empty
    C->>S: STREAM.UPDATE S209A pedantic=true transform+republish > to >
    K-->>S: 400/10157 implicit republish based on subject transform
    C->>S: STREAM.INFO S209A
    S-->>C: max_msgs=10 的合法配置
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.572.0
    participant U as UPDATE pedantic 校验
    participant M as 配置与状态
    C->>S: STREAM.CREATE S209A subjects s209a.>
    S->>M: 保存初始配置
    C->>S: STREAM.UPDATE S209A pedantic=true max_msgs=10
    S->>U: 解析 update_pedantic，合并跳过 pedantic
    U->>M: 保存合法配置（无 pedantic）
    S-->>C: stream_update_response config 无 pedantic
    C->>S: STREAM.UPDATE S209A pedantic=true max_msgs=-2
    U-->>S: 400/10157 pedantic mode: max_msgs must be set to -1
    C->>S: STREAM.UPDATE S209A pedantic=true max_msgs_per_subject=-2
    U-->>S: 400/10157 pedantic mode: max_msgs_per_subject must be set to -1
    C->>S: STREAM.UPDATE S209A pedantic=true max_bytes=-2
    U-->>S: 400/10157 pedantic mode: max_bytes must be set to -1
    C->>S: STREAM.UPDATE S209A pedantic=true max_msg_size=-2
    U-->>S: 400/10157 pedantic mode: max_msg_size must be set to -1
    C->>S: STREAM.UPDATE S209A pedantic=true max_consumers=-2
    U-->>S: 400/10157 pedantic mode: max_consumers must be set to -1
    C->>S: STREAM.UPDATE S209A pedantic=true max_age=60s
    U-->>S: 400/10157 duplicate window cannot be bigger than max age
    C->>S: STREAM.UPDATE S209A pedantic=true republish src="" dest=out.>
    U-->>S: 400/10157 republish source can not be empty
    C->>S: STREAM.UPDATE S209A pedantic=true transform+republish > to >
    U-->>S: 400/10157 implicit republish based on subject transform
    C->>S: STREAM.INFO S209A
    S-->>C: max_msgs=10 的合法配置
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `StreamConfigRequest.Pedantic` | UPDATE 解析 update_pedantic；合并跳过 pedantic | 标志不写入 StreamConfig/响应 |
| `checkStreamCfgLocked` pedantic 限制检查 | UPDATE pedantic 限制检查 | 五个限制 < -1 → 400/10157 原文案 |
| `checkStreamCfgLocked` pedantic duplicate_window 默认 | UPDATE duplicate window 默认分支 | max_age 在 (0,2m) → 400/10157 |
| `checkStreamCfgLocked` pedantic republish | `js_validate_stream_object_fields(...update_pedantic)` | 空源与 implicit republish → 400/10157 |
| 失败不入库 | UPDATE 返回路径 | 错误响应且原配置/INFO 不变 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.572.0。
- **覆盖**：S209A 九个 pedantic UPDATE 探针（合法 max_msgs=10、五个越界限制、默认 duplicate_window、republish 空源与 implicit republish）的 UPDATE 响应与最终 INFO。
- **未覆盖**：见上方边界；尤其不宣称 pedantic duplicate 服务器限制、marker TTL/TTL/rollup、message schedules、sealed、mirror pedantic、字段类型/JSON 解码或 STREAM.UPDATE 其余字段完整替换已完成。
- **托管CI核验**：v0.572.0 原生 Windows `main` run 53155901656 成功；标签 `v0.572.0` run 53155909368 在既有 S115 暂停测试失败（参考端 pull_later 408、push_later 空，候选已交付）。v0.572.1 测试稳定性补丁接替：`main` run 53159482437、标签 `v0.572.1` run 53159490941 均成功（无 WSL/Kiri）。

- **结论**：STREAM.UPDATE 的 pedantic 标志分离、五个数值限制越界、默认 duplicate_window 与 republish pedantic 分支现已与上游一致；修复前 10 个差异，回退到 v0.571.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
