# S219 JetStream STREAM.UPDATE subjects 与已有流重叠校验

**范围**：v0.582.0。上游 `updateWithAdvisory` 在 `configUpdateCheck` 与 consumer limits 检查之后、应用配置变更之前执行 `jsa.subjectsOverlap(cfg.Subjects, mset)`；该方法遍历同账户其他流（排除当前流自身），对 subjects 两两执行 `SubjectsCollide`，任一重叠返回 `400/10065` `subjects overlap with an existing stream`。该检查同样适用于 UPDATE 移除 mirror 后提升为普通流并设置新 subjects 的路径。候选此前只在 STREAM.CREATE handler 对已有流 subjects 做重叠检查，UPDATE 路径未检查，因此可把当前流 subjects 改为与另一流重叠，或通过移除 mirror 提升时设置重叠 subjects，且错误前不会发生（实际为成功写入）回滚。

- **上游依据**：
  - `jsAccount.subjectsOverlap(subjects []string, self *stream) bool`：遍历 `jsa.streams`，`self != nil && mset == self` 时跳过自身；读取其他流的 `cfg.Subjects`，若存在 `SubjectsCollide(tsubj, subj)` 立即返回 true。
  - `mset.updateWithAdvisory` 顺序：`configUpdateCheck` → 变更后的 consumer limits 与既有消费者兼容检查 → `jsa.subjectsOverlap(cfg.Subjects, mset)` → `mset.mu.Lock()` 应用订阅与配置。
  - 重叠错误为 `NewJSStreamSubjectOverlapError`，即 **400/10065** `subjects overlap with an existing stream`。
  - 镜像提升：`ocfg.Mirror != nil && cfg.Mirror == nil` 时允许移除 mirror，取消 mirror consumer 并应用新配置；新 subjects 仍需通过上述其他流重叠检查。
  - 同一次 UPDATE 写回当前流已有 subjects 不应与自身冲突；只有与同账户其他流重叠才失败。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - 新增 `js_stream_subjects_overlap_existing(subjects, streams, exclude)` helper，遍历 `state.js_streams` 并排除指定流名，对目标 subjects 与每个流的 subjects 使用 `js_subjects_collide` 两两比较。
  - STREAM.CREATE 改为调用该 helper 且 `exclude=None`，保持既有 400/10065 检查与顺序。
  - STREAM.UPDATE 在共享跨流校验通过后、取得可变 stream 之前，用最终 config 的 subjects 调用 helper 并 `exclude=Some(name)`；重叠返回 `stream_update_response` **400/10065** 原文案，不写入 subjects/config。
  - 通过后重新取得可变 stream，提交 subjects/config；S218 跨流校验、S217 mirror_direct 归一化及其他 UPDATE 默认化/不可变检查不变。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_subject_overlap_matches_reference_nats_server`（S219，1 normalized event，17 个事件键）：
  - 创建 S219A（`s219a.>`）、S219B（`s219b.>`）memory 流。
  - UPDATE S219B 为 `["s219a.>"]`（精确重叠）→ 400/10065，INFO B 保持 `s219b.>`，INFO A 不变。
  - UPDATE S219B 为 `["s219b.>","s219a.x"]`（子集重叠）→ 400/10065，INFO B 保持原 subjects。
  - UPDATE S219B 为自身当前 `["s219b.>"]` → 成功，作为排除自身的控制。
  - 创建 S219O（`s219o.>`）与 S219M（mirror S219O）；UPDATE S219M 移除 mirror 并把 subjects 设为 `["s219a.>"]` → 400/10065，INFO M 保持 mirror S219O、无 subjects。
  - UPDATE S219M 移除 mirror 并把 subjects 设为 `["s219m.>"]` → 成功提升，INFO M 显示 mirror 移除、subjects `["s219m.>"]`。
- **结果与敏感性**：修复前 **6 个事件键差异**：`b_info_after_exact`、`b_info_after_subset`、`b_update_overlap_exact`、`b_update_overlap_subset`、`mirror_info_after_rejected`、`mirror_promote_overlap`；合法控制 `b_update_self_allowed`、`mirror_promote_allowed` 原本匹配。用 `HEAD`（v0.581.0）源码重跑重现同样 6 个差异；恢复后 S219 与 65 项 `stream_` 测试（含 S155–S170、S201–S218）通过。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证同账户其他流 subjects 的精确与子集重叠、排除自身、mirror 移除提升的配置语义；未覆盖跨账户、clustered subjectsOverlap、运行期 mirror consumer 取消/实际镜像复制、sources 复制、API 前缀/消费者/消息发布、file 持久化、typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：STREAM.UPDATE 现在按上游语义检查 subjects 与同账户其他流重叠（排除自身），拒绝时保持旧 config/INFO；移除 mirror 提升路径同样受检查，合法提升保持成功；修复前 6 个差异可由 v0.581.0 源码重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["async-nats STREAM.UPDATE"] --> B["解码请求并合并旧配置"]
    B --> C["既有 UPDATE 校验与跨流校验"]
    C --> D["按最终 subjects 与其他流比较（排除自身）"]
    D -- "发现重叠" --> E["400/10065 subjects overlap with an existing stream；不提交"]
    D -- "无重叠" --> F["提交 subjects/config 并返回响应"]
    G["UPDATE 移除 mirror 提升"] --> B
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["最终 subjects 与当前流名"] --> B["遍历 state.js_streams"]
    B --> C{"流名 == 当前流名？"}
    C -- "是" --> B
    C -- "否" --> D["取其他流 subjects"]
    D --> E{"存在 SubjectsCollide？"}
    E -- "是" --> X["400/10065 重叠错误"]
    E -- "否" --> F{"还有其他流？"}
    F -- "是" --> B
    F -- "否" --> G["通过，提交 config/subjects"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["UPDATE 最终 subjects"] --> H["js_stream_subjects_overlap_existing"]
    B["state.js_streams 其他流 subjects"] --> H
    C["当前流名 exclude"] --> H
    H --> D{"重叠？"}
    D -- "是" --> E["stream_update_response 400/10065；旧配置不变"]
    D -- "否" --> F["写入当前流 subjects/config"]
    F --> G["UPDATE 响应 / STREAM.INFO"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant A as S219A
    participant B as S219B
    participant M as S219M
    C->>S: CREATE S219A subjects=s219a.>
    C->>S: CREATE S219B subjects=s219b.>
    C->>S: UPDATE S219B subjects=s219a.>
    S->>A: 读取 cfg.Subjects
    S-->>C: 400/10065 subjects overlap with an existing stream
    C->>S: UPDATE S219B subjects=s219b.>,s219a.x
    S->>A: SubjectsCollide(s219a.x, s219a.>)
    S-->>C: 400/10065
    C->>S: UPDATE S219B subjects=s219b.>
    S->>B: 排除当前流自身
    S-->>C: update_response 成功
    C->>S: CREATE S219M mirror S219O
    C->>S: UPDATE S219M 移除 mirror 且 subjects=s219a.>
    S->>A: 读取 cfg.Subjects
    S-->>C: 400/10065；M 保持 mirror
    C->>S: UPDATE S219M 移除 mirror 且 subjects=s219m.>
    S-->>C: update_response 成功提升
    C->>S: INFO S219M
    S-->>C: mirror 移除，subjects=s219m.>
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.582.0
    participant V as 跨流校验
    participant H as subjects 重叠 helper
    participant T as state.js_streams
    C->>S: UPDATE 请求
    S->>S: 合并、默认化、既有校验与最终 subjects
    S->>V: js_validate_stream_cross_stream(kind=stream_update_response)
    V-->>S: Ok
    S->>H: js_stream_subjects_overlap_existing(final subjects, streams, name)
    H->>T: 遍历其他流 subjects
    alt 重叠
        H-->>S: true
        S-->>C: 400/10065；尚未写入
    else 无重叠
        H-->>S: false
        S->>S: 重新取得可变 stream 并写入 subjects/config
        S-->>C: UPDATE 成功响应
    end
    C->>S: STREAM.INFO
    S-->>C: 拒绝时旧配置，成功时新配置
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `jsAccount.subjectsOverlap(subjects, self)` | `js_stream_subjects_overlap_existing(..., exclude)` | 遍历其他流并两两 `SubjectsCollide` |
| `self != nil && mset == self` 跳过 | UPDATE `exclude=Some(name)` | 当前流自身 subjects 不构成冲突 |
| STREAM.CREATE 的 `jsa.subjectsOverlap(cfg.Subjects, nil)` | CREATE helper `exclude=None` | 保持既有 400/10065 |
| `updateWithAdvisory` 中 limits 检查后重叠检查 | UPDATE 跨流校验后、提交前重叠检查 | 失败不应用 subjects/config |
| mirror 移除提升仍调用 subjectsOverlap | UPDATE 移除 mirror 后检查最终 subjects | 重叠拒绝；合法提升成功 |
| `NewJSStreamSubjectOverlapError` | `js_error(kind, 400, 10065, ...)` | `stream_update_response` 与运营文案 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.582.0。
- **覆盖**：17 个事件键；精确/子集 subjects 重叠拒绝、自身更新控制、mirror 移除提升重叠拒绝与合法提升控制。
- **未覆盖**：见上方边界；不宣称跨账户、clusters、运行期 mirror consumer 取消、实际镜像复制/sourcing、file 持久化或 typed async-nats 完整路径已覆盖。
- **托管CI核验**：v0.582.0 原生 Windows `main` run 53216622965、标签 `v0.582.0` run 53216630062 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：UPDATE 的 subjects 跨流重叠校验现与上游一致，并排除当前流自身；mirror 提升路径同样受检查；修复前 6 个差异，回退 v0.581.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
