# S221 JetStream STREAM.CREATE/UPDATE 显式内存与存储资源限额

**范围**：v0.584.0。上游在 stream create 的 `jsa.addStream` 与 update 的 `configUpdateCheckLocked` 中调用 `js.checkAllLimits` → `checkLimits` → `checkBytesLimits`，按 `js.config.MaxMemory/MaxStore`（由 `jetstream.max_memory_store/max_file_store` 配置）检查服务器资源预留；超限分别返回 **500/10028** `insufficient memory resources available` 与 **500/10047** `insufficient storage resources available`。候选此前只在 `/varz` 与 `/jsz` 投影限额配置，未在 CREATE/UPDATE 执行检查，可用超过配置限额的 `max_bytes` 创建或扩大 stream。

- **上游依据**：
  - `js.reserveStreamResources` 只把 `MaxBytes > 0` 的流按 storage 累加到 `js.memReserved`/`js.storeReserved`；无上限（预留 `max_bytes <= 0`）不占用持久预留字节。
  - CREATE 的 `checkAllLimits` 使用 `cfg.MaxBytes` 作为 `addBytes`；`checkBytesLimits` 对 `addBytes < 0` 改为 `1`，因此省略 `max_bytes`（最终配置 -1）或负值在边界检查中按 1 字节计算。
  - UPDATE 的 `configUpdateCheckLocked` 计算 `maxBytesDiff = max(cfg.MaxBytes, 0) - max(old.MaxBytes, 0)`，负值重置为 0；随后临时把 `cfg.MaxBytes` 设为该差值执行 `checkAllLimits`，因此只检查上调差额。实际保存后 `updateWithAdvisory` 才按正负差额 reserve/release。
  - 服务器检查为 `js.memReserved > limit` 或 `addBytes > limit - js.memReserved`（storage 同理）；`memReserved`/`storeReserved` 已含所有现有流的正 `max_bytes`。默认账户没有额外的账户级限制（默认动态 `-1`），但服务器级显式配置仍强制执行。
  - 超限错误在 stream 保存/配置应用之前返回；CREATE 不创建流，UPDATE 保持旧 config、state 与 INFO。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - 新增 `js_validate_stream_server_limits(kind, config, streams, replaced, shared)`：
    - 按最终 storage 选择显式 `jetstream_max_memory`（10028）或 `jetstream_max_storage`（10047）；仅 `Some(limit)` 且 `limit >= 0` 时执行，未配置或负值保持既有行为（动态默认容量尚未执行，见边界）。
    - 用现有 `js_reserved_bytes` 得到所有流正 `max_bytes` 的内存/存储预留总额。
    - `replaced=None`（CREATE）：`max_bytes < 0` 时 `add_bytes=1`，否则为 `max_bytes`。
    - `replaced=Some(name)`（UPDATE）：读取旧流的 `max_bytes`，`add_bytes = max(new,0).saturating_sub(max(old,0))`。
    - 若 `current.saturating_add(add_bytes) > limit`，返回 `js_error(kind, 500, code, description)`。
  - CREATE 在共享跨流校验后、构造并插入 JsStream 前调用，使用 `stream_create_response`；失败不创建 stream。
  - UPDATE 在 S218 跨流校验与 S219 subjects 重叠校验后、重新取得可变 stream 前调用，使用 `stream_update_response` 与 `Some(name)`；失败不写入 subjects/config。
  - 不改变既有存储类型不可变、max_bytes 默认/归一化、pedantic、跨流、source 语义与 subjects 重叠校验。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_create_update_resource_limits_match_reference_nats_server`（S221，1 normalized event，16 个事件键），候选与参考配置 `max_memory_store: 100`、`max_file_store: 150`：
  - 内存：S221MA `max_bytes=80` 成功；S221MB `max_bytes=30` → 500/10028 且 INFO 返回 404；S221MC `max_bytes=20` 精确补满 100 成功；S221MD 省略 `max_bytes`（按 1 字节）→ 500/10028 且 INFO 404；UPDATE S221MA 到 81（旧 80 + 增量 1 超 100）→ 500/10028 且 INFO 保持 80；UPDATE 到 80（增量 0）成功。
  - 文件：S221FA `max_bytes=100` 成功；S221FB `max_bytes=60` → 500/10047 且 INFO 404；S221FC `max_bytes=50` 精确补满 150 成功；UPDATE S221FA 到 101（旧 100 + 增量 1 超 150）→ 500/10047 且 INFO 保持 100；UPDATE 到 100（增量 0）成功。
  - 投影在 S218 视图上增加 `max_bytes`，比较错误码、描述、成功 UPDATE/INFO 的 config 与 state 相关字段。
- **结果与敏感性**：修复前 **10 个事件键差异**（5 个被错误接受的 CREATE/UPDATE 探针与 5 个对应 INFO/参考 404）：`mem_b_create_exceed`、`mem_b_info_after_rejected`、`mem_d_create_unlimited_rejected`、`mem_d_info_after_rejected`、`mem_a_update_exceed`、`mem_a_info_after_update_rejected`、`file_b_create_exceed`、`file_b_info_after_rejected`、`file_a_update_exceed`、`file_a_info_after_update_rejected`；合法边界控制 `mem_a_create`、`mem_c_create_fit`、`mem_a_update_equal_allowed`、`file_a_create`、`file_c_create_fit`、`file_a_update_equal_allowed` 原本匹配。用 `HEAD`（v0.583.0）源码重跑重现同样 10 个差异；恢复后 S221 与 67 项 `stream_` 测试（含 S155–S170、S201–S220）通过。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory/file 配置 API、默认 strict；仅验证显式 `jetstream.max_memory_store/max_file_store` 的服务器级检查，未执行未配置时的动态默认容量；未实现 `jetstream.limits` 的账户级 max_memory/max_storage/max_streams/max_consumers/max_bytes_required、memory_max_stream_bytes/storage_max_stream_bytes、tiered limits 或 cluster reservations；未覆盖 file store 实际磁盘占用/磁盘可用空间、fsync/崩溃、typed async-nats 完整路径、leaf/gateway、消息发布/消费者/重启；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：显式配置的内存/文件服务器限额现按上游预留算法在 CREATE/UPDATE 执行，超限返回 500/10028 或 500/10047 且不保存；修复前 10 个差异可由 v0.583.0 源码重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["配置 max_memory_store / max_file_store"] --> B["STREAM.CREATE 或 UPDATE max_bytes"]
    B --> C["按 storage 汇总现有流的正 max_bytes 预留"]
    C --> D{"current + add > 显式服务器限额？"}
    D -- "是" --> E["500/10028 或 500/10047；不保存 stream"]
    D -- "否" --> F["创建/更新 stream 并返回成功响应"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["最终 config：storage + max_bytes"] --> B{"storage = memory？"}
    B -- "是" --> M["limit = jetstream_max_memory；code = 10028"]
    B -- "否" --> F["limit = jetstream_max_storage；code = 10047"]
    M --> C{"limit 显式且 >= 0？"}
    F --> C
    C -- "否" --> Z["不执行服务器限额检查"]
    C -- "是" --> D["current = 同类现有流正 max_bytes 之和"]
    D --> E{"CREATE 还是 UPDATE？"}
    E -- "CREATE" --> G["add = max_bytes < 0 ? 1 : max_bytes"]
    E -- "UPDATE" --> H["add = max(new,0) - max(old,0)，下限 0"]
    G --> I{"current.saturating_add(add) > limit？"}
    H --> I
    I -- "是" --> X["返回 500/10028 或 500/10047"]
    I -- "否" --> Y["通过并继续提交"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["config.max_bytes + storage"] --> H["js_validate_stream_server_limits"]
    B["state.js_streams 现有正 max_bytes 预留"] --> H
    C["共享配置 max_memory_store/max_file_store"] --> H
    D["UPDATE 被替换流旧 max_bytes"] --> H
    H --> E{"预留是否超限？"}
    E -- "是" --> F["stream_create/update_response 500/10028 或 500/10047"]
    E -- "否" --> G["创建或提交 stream；UPDATE 响应/INFO"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant R as 服务器资源预留
    C->>S: CREATE S221MA memory max_bytes=80（限额 100）
    S->>R: memReserved 0 + 80 <= 100
    S-->>C: create_response 成功
    C->>S: CREATE S221MB memory max_bytes=30
    S->>R: memReserved 80 + 30 > 100
    S-->>C: 500/10028 insufficient memory resources available
    C->>S: CREATE S221MC memory max_bytes=20
    S->>R: memReserved 80 + 20 = 100
    S-->>C: create_response 成功
    C->>S: CREATE S221MD memory 省略 max_bytes
    S->>R: memReserved 100 + 1 > 100
    S-->>C: 500/10028
    C->>S: UPDATE S221MA max_bytes=81
    S->>R: memReserved 100 + (81-80) > 100
    S-->>C: 500/10028；INFO 仍为 80
    C->>S: CREATE S221FA file max_bytes=100（限额 150）
    S->>R: storeReserved 0 + 100 <= 150
    S-->>C: create_response 成功
    C->>S: CREATE S221FB file max_bytes=60
    S->>R: storeReserved 100 + 60 > 150
    S-->>C: 500/10047 insufficient storage resources available
    C->>S: UPDATE S221FA max_bytes=101
    S->>R: storeReserved 150 + 1 > 150
    S-->>C: 500/10047；INFO 仍为 100
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.584.0
    participant H as js_validate_stream_server_limits
    participant T as state.js_streams
    C->>S: CREATE/UPDATE 请求
    S->>S: 解码、合并、默认化与既有校验
    alt CREATE
        S->>H: kind=stream_create_response，replaced=None
    else UPDATE
        S->>S: S218 跨流校验与 S219 subjects 重叠校验
        S->>H: kind=stream_update_response，replaced=Some(name)
    end
    H->>T: 读取已有流正 max_bytes 预留
    H->>H: 读取显式服务器限额并计算 add_bytes
    alt current + add > limit
        H-->>S: Err(500/10028 或 500/10047)
        S-->>C: 错误响应；不创建/不写入
    else 通过
        H-->>S: Ok
        S-->>C: 创建或更新成功
    end
    C->>S: STREAM.INFO
    S-->>C: 拒绝时 404 或旧配置，成功时新配置
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `js.config.MaxMemory/MaxStore` | `shared.config.jetstream_max_memory/storage` | 显式 `max_memory_store/max_file_store` |
| `js.memReserved/storeReserved` | `js_reserved_bytes` 的正 `max_bytes` 汇总 | 现有预留总额 |
| CREATE `checkAllLimits` `addBytes=cfg.MaxBytes` | helper `replaced=None` | `max_bytes<0 → 1`，否则 max_bytes |
| `checkBytesLimits` 服务器比较 | helper 显式限额比较 | current + add > limit |
| UPDATE `maxBytesDiff` | helper `replaced=Some(name)` | 只加 `max(new,0)-max(old,0)`，下限 0 |
| JSMemoryResourcesExceededErr | `js_error(kind, 500, 10028, ...)` | memory 限制文案 |
| JSStorageResourcesExceededErr | `js_error(kind, 500, 10047, ...)` | storage 限制文案 |
| 错误在保存/应用前 | CREATE 插入前、UPDATE 提交前调用 | 失败不改变 state/config |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.584.0。
- **覆盖**：16 个事件键；显式 100/150 限额下的内存/文件 CREATE 超限、精确补满、无 max_bytes 的 1 字节检查、UPDATE 上调差额拒绝与 INFO 不变、UPDATE 同值合法控制。
- **未覆盖**：见上方边界；不宣称未配置时的动态默认容量、账户级/tiered limits、`max_streams`/`max_consumers`/`max_bytes_required`、实际磁盘可用空间、file 崩溃恢复或 typed async-nats 完整路径已覆盖。
- **托管CI核验**：v0.584.0 原生 Windows `main` run 53226409700、标签 `v0.584.0` run 53226415890 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：显式服务器内存/文件上限现按上游规则约束 stream CREATE 与 UPDATE，超限错误在提交前返回；修复前 10 个差异，回退 v0.583.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
