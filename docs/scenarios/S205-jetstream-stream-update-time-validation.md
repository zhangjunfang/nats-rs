# S205 JetStream STREAM.UPDATE 时间字段边界校验

**范围**：v0.568.0。继续对齐 STREAM.UPDATE 对时间字段的校验：上游 `checkStreamCfg` 在更新保存前检查 `max_age`、`duplicate_window` 与 `subject_delete_marker_ttl` 的边界；候选此前只保留 `duplicate_window > 0 && < 100ms` 一项检查，其余非法值会被接受并写入配置。

- **上游依据**（`checkStreamCfgLocked` 顺序）：
  - `max_age < 0` → `500/10052` `max age can not be negative`。
  - `max_age != 0 && max_age < 100ms` → `500/10052` `max age needs to be >= 100ms`。
  - `duplicate_window < 0` → `500/10052` `duplicates window can not be negative`。
  - `max_age != 0 && duplicate_window > max_age` → `500/10052` `duplicates window can not be larger then max age`（保持上游原文拼写）。
  - `duplicate_window > 0 && duplicate_window < 100ms` → `500/10052` `duplicates window needs to be >= 100ms`。
  - `subject_delete_marker_ttl < 0` → `500/10052` `subject delete marker TTL must not be negative`。
  - 校验发生在 `configUpdateCheckLocked` 存储/保留策略等检查与保存之前；任何一项失败时更新响应带错误，原 stream 配置保持不变，后续 STREAM.INFO 仍为旧值。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - UPDATE 校验块新增 marker TTL 负值分支：`subject_delete_marker_ttl` 为负整数时返回 10052 原文案。
  - 新增 `max_age` 负值与 `< 100ms` 检查。
  - 新增 `duplicate_window` 负值、`max_age != 0 && window > max_age` 检查；保留既有 `window > 0 && window < 100ms` 检查。
  - 校验只影响更新响应与是否保存；正常成功路径的默认化/合并语义（S201–S204）未改。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_invalid_time_windows_match_reference_nats_server`（S205，1 normalized event）：
  - 创建 `S205A`（memory，`subjects=s205a.>`，`max_age=5s`，`duplicate_window=1s`），记录创建结果与 INFO before。
  - 六个 UPDATE 均携带 name/subjects/storage，仅改变一个或两个时间字段：`u1_negative_max_age`（-1）、`u2_small_max_age`（50ms）、`u3_negative_duplicate_window`（-1）、`u4_duplicate_window_exceeds_max_age`（max_age=1s、duplicate_window=2s）、`u5_small_duplicate_window`（50ms）、`u6_negative_marker_ttl`（-1）。
  - 比较每个 UPDATE 响应的 type/error（code/err_code/description）与配置投影，以及全部失败后的最终 INFO（subjects/storage/retention/discard/compression/数值限制/duplicate_window/marker TTL/allow_msg_ttl 等）。
- **结果与敏感性**：修复前 6 个事件键差异：`u1_negative_max_age`、`u2_small_max_age`、`u3_negative_duplicate_window`、`u4_duplicate_window_exceeds_max_age`、`u6_negative_marker_ttl` 与 `S205A_info_after`；`u5_small_duplicate_window` 原本已匹配。修复后 6 个更新均返回与上游相同的 500/10052 错误且 INFO 保持。用 v0.567.0（不含 S205）源码重跑重现同样 6 个差异；恢复后 S205、7 项 `stream_update`、3 项 mirror/source、S198、`jetstream` 目标 20 项与 clippy 通过。
- **测试稳定性说明**：S205 临时目录使用 `target/js-stream-update-time-validation-<pid>`，与既有 S199 的 `target/js-stream-update-time-<pid>` 区分，避免并发运行时互相清理。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API，无消息发布/交付、无消费者、无 file 数据写入或重启恢复。仅验证上述六个时间/窗口错误探针；未覆盖 `duplicate_window` 恰等于 100ms/等于 max_age 的合法边界、服务器级 duplicate 限制、pedantic 更新错误、字段类型错误/非法 JSON、max_age 恰为 100ms、marker TTL 小于 1s 的既有正向校验（候选已实现）、marker 运行期语义、mirror 流、sources 运行期、年 0/负年份、偏移秒、超纳秒、集群复制、typed async-nats 完整 StreamConfig 路径；STREAM.UPDATE 其余字段的完整替换仍未实现。
- **结论**：STREAM.UPDATE 的 max_age、duplicate_window 与 marker TTL 非法时间值现在与上游一致返回 10052 且不修改配置；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE 请求"] --> B["解码为完整 StreamConfig"]
    B --> C["checkStreamCfg 默认化与数值/时间归一化"]
    C --> D{"max_age / duplicate_window / marker TTL 合法?"}
    D -- "否" --> E["500/10052 错误响应"]
    E --> F["原 stream 配置保持不变"]
    D -- "是" --> G["configUpdateCheck 存储/保留/特性检查"]
    G --> H["保存新配置并返回"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.UPDATE 分支"] --> B["S202/S203：数值限制与基础字段默认化"]
    B --> C{"subject_delete_marker_ttl < 0?"}
    C -- "是" --> E1["10052 subject delete marker TTL must not be negative"]
    C -- "否" --> D{"marker TTL 正值 < 1s?"}
    D -- "是" --> E2["10052 subject delete marker TTL must be at least 1 second"]
    D -- "否" --> F{"max_age < 0?"}
    F -- "是" --> E3["10052 max age can not be negative"]
    F -- "否" --> G{"max_age != 0 && max_age < 100ms?"}
    G -- "是" --> E4["10052 max age needs to be >= 100ms"]
    G -- "否" --> H{"duplicate_window < 0?"}
    H -- "是" --> E5["10052 duplicates window can not be negative"]
    H -- "否" --> I{"max_age != 0 && window > max_age?"}
    I -- "是" --> E6["10052 duplicates window can not be larger then max age"]
    I -- "否" --> J{"window > 0 && window < 100ms?"}
    J -- "是" --> E7["10052 duplicates window needs to be >= 100ms"]
    J -- "否" --> K["既有 storage/retention/TTL/特性校验"]
    K --> L["保存并返回 UPDATE 响应"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["旧 stream 时间配置"] --> B["S202/S203 默认化后的候选 config"]
    C["STREAM.UPDATE 时间字段"] --> B
    B --> D{"时间边界校验"}
    D -- "非法" --> E["UPDATE 错误响应；不写回旧配置"]
    D -- "合法" --> F["configUpdateCheck 与保存"]
    F --> G["STREAM.UPDATE 响应 config"]
    G --> H["STREAM.INFO 时间投影"]
    E --> I["STREAM.INFO 仍为旧配置"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant K as checkStreamCfgLocked
    participant M as StreamConfig
    C->>S: STREAM.CREATE S205A max_age=5s duplicate_window=1s
    S->>M: 保存初始时间配置
    C->>S: STREAM.UPDATE S205A max_age=-1
    S->>K: 校验 max_age < 0
    K-->>S: error 500/10052 max age can not be negative
    S-->>C: stream_update_response error
    C->>S: STREAM.UPDATE S205A max_age=50ms
    S->>K: 校验 max_age < 100ms
    K-->>S: error max age needs to be >= 100ms
    C->>S: STREAM.UPDATE S205A duplicate_window=-1
    K-->>S: error duplicates window can not be negative
    C->>S: STREAM.UPDATE S205A max_age=1s duplicate_window=2s
    K-->>S: error duplicates window can not be larger then max age
    C->>S: STREAM.UPDATE S205A duplicate_window=50ms
    K-->>S: error duplicates window needs to be >= 100ms
    C->>S: STREAM.UPDATE S205A subject_delete_marker_ttl=-1
    K-->>S: error subject delete marker TTL must not be negative
    S->>M: 六次均未写回
    C->>S: STREAM.INFO S205A
    S-->>C: 仍为 max_age=5s duplicate_window=1s
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.568.0
    participant U as STREAM.UPDATE 校验
    participant M as 配置与状态
    C->>S: STREAM.CREATE S205A max_age=5s duplicate_window=1s
    S->>M: 保存初始时间配置
    C->>S: STREAM.UPDATE S205A max_age=-1
    S->>U: marker TTL → max_age → duplicate_window 校验
    U-->>S: 10052 max age can not be negative
    S-->>C: stream_update_response error
    C->>S: STREAM.UPDATE S205A max_age=50ms
    U-->>S: 10052 max age needs to be >= 100ms
    C->>S: STREAM.UPDATE S205A duplicate_window=-1
    U-->>S: 10052 duplicates window can not be negative
    C->>S: STREAM.UPDATE S205A max_age=1s duplicate_window=2s
    U-->>S: 10052 duplicates window can not be larger then max age
    C->>S: STREAM.UPDATE S205A duplicate_window=50ms
    U-->>S: 10052 duplicates window needs to be >= 100ms
    C->>S: STREAM.UPDATE S205A subject_delete_marker_ttl=-1
    U-->>S: 10052 subject delete marker TTL must not be negative
    S->>M: 六次均未写回
    C->>S: STREAM.INFO S205A
    S-->>C: 仍为 max_age=5s duplicate_window=1s
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `checkStreamCfgLocked` max_age 检查 | UPDATE 校验块 | 负值、正值小于 100ms 的错误文案与 500/10052 |
| `checkStreamCfgLocked` duplicate_window 检查 | UPDATE 校验块 | 负值、大于 max_age、0 到 100ms 的错误 |
| `checkStreamCfgLocked` marker TTL 检查 | UPDATE marker 分支 | 负值错误；正值最小 1s 保持既有 |
| 校验失败不入库 | UPDATE 返回路径 | 错误响应且原配置/INFO 不变 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.568.0。
- **覆盖**：S205A 六个非法时间更新探针的 UPDATE 错误响应与最终 INFO；已有 duplicate_window 50ms 校验。
- **未覆盖**：见上方边界；尤其不宣称 duplicate 服务器限制、pedantic 更新、字段类型/JSON 解码、合法边界值、marker 运行期或 STREAM.UPDATE 其余字段完整替换已完成。
- **托管CI核验**：v0.568.0 原生 Windows `main` run 53130799827、标签 `v0.568.0` run 53130808209 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：STREAM.UPDATE 的时间字段非法值现在与上游一致返回 10052 并保持配置不变；修复前 6 个差异，回退到 v0.567.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
