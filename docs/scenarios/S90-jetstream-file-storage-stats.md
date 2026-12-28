# S90 File storage 的 JetStream memory/storage 统计与 account info 投影

**范围**：v0.455.0。上游依据：`server/jetstream.go` 的 `usageStats()` 将
memory stream 的 `memUsed` 与 file stream 的 `storeUsed` 分别上报为
`JetStreamStats.memory` / `storage`；`server/monitor.go` 的 `/jsz` 顶层与
`account_details` 同样拆分 memory/storage，`/varz.jetstream.stats` 复用
`usageStats()`。`State.bytes` 对文件记录使用上游 file record framing；
`$JS.API.INFO` 的 account info response 也分别返回 memory/storage 与
reserved_memory/reserved_storage。

nats-rs 新增 `js_storage_bytes`：遍历 `State.js_streams`，按 `config.storage`
（`file` 或其他）分类累计 `js_storage_record_size(storage_type, subject,
headers, data)`。随后：

- `jetstream_varz_json` 将 `stats.memory`/`stats.storage` 分别设置为两类累计值；
- `/jsz` 顶层 `memory`/`storage`、`account_details[].memory/storage` 使用同一拆分，
  `bytes` 保持两类总和；
- `$JS.API.INFO` 的 `memory`/`storage` 使用同一拆分；
- `js_reserved_bytes` 的 reserved_memory/reserved_storage 仍按 `max_bytes>0` 与
  storage 类型分类。

这修正了之前把所有 stream 字节都记入 memory、storage 固定 0 的缺口；memory
stream 行为和数值保持不变，真实 file stream 的 storage 统计开始与官方一致。

| 上游 | nats-rs |
|---|---|
| `usageStats().Memory` 仅 memory stream 使用量 | `js_storage_bytes` 中 `storage != "file"` 分支累计 |
| `usageStats().Store` 为 file stream 使用量 | `storage == "file"` 分支累计（file record size） |
| `JetStreamStats.memory/storage` | `/varz.jetstream.stats.memory/storage` 使用拆分结果 |
| `/jsz` 顶层与 account_details 的 memory/storage | `memory_bytes`/`storage_bytes`；`bytes=memory+storage` |
| `$JS.API.INFO` account info 的 memory/storage | `handle_js_api` INFO 使用 `js_storage_bytes` |
| File record 大小含 file framing | 复用既有 `js_storage_record_size("file", ...)` |

## 1. 业务流程图

```mermaid
flowchart LR
    A["官方 async-nats 创建 File stream S90"] --> B["typed publish 两条消息并等待 PubAck"]
    B --> C["typed query_account"]
    C --> D["查询 /varz.jetstream.stats"]
    C --> E["查询 /jsz"]
    D --> F["memory=0、storage>0、api total=2"]
    E --> G["memory=0、storage=bytes>0"]
    F --> H["与官方 nats-server v2.15.4 对比"]
    G --> H
    H --> I["事件一致"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["State.js_streams"] --> B["js_storage_bytes"]
    B --> C{"stream.config.storage"}
    C -- "file" --> D["累计 js_storage_record_size(file) 到 storage"]
    C -- "memory/其他" --> E["累计 record size 到 memory"]
    D --> F["(memory_bytes, storage_bytes)"]
    E --> F
    F --> G["varz.jetstream.stats"]
    F --> H["jsz 顶层 memory/storage；bytes=总和"]
    F --> I["ACCOUNT.INFO memory/storage"]
    G --> J["监控/API JSON"]
    H --> J
    I --> J
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["File stream config storage=file"] --> B["JsStream.messages"]
    C["Memory stream config storage=memory"] --> D["JsStream.messages"]
    B --> E["js_storage_record_size(file) → storage_bytes"]
    D --> F["js_storage_record_size(memory) → memory_bytes"]
    E --> G["/varz.stats.storage"]
    E --> H["/jsz.storage / account_details.storage"]
    E --> I["ACCOUNT.INFO.storage"]
    F --> J["/varz.stats.memory"]
    F --> K["/jsz.memory / account_details.memory"]
    F --> L["ACCOUNT.INFO.memory"]
    G --> M["bytes = memory + storage"]
    H --> M
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats typed JetStream
    participant S as nats-server file stream
    participant A as ACCOUNT.INFO API
    participant V as /varz.jetstream
    participant J as /jsz
    C->>S: STREAM.CREATE.S90 storage=file
    C->>S: publish s90.a × 2 + PubAck
    S->>S: 写入 file store；storeUsed 增加
    C->>A: query_account
    A-->>C: memory=0/storage>0、requests total
    C->>V: GET /varz
    V->>V: usageStats().memory/store
    V-->>C: stats memory=0/storage>0
    C->>J: GET /jsz
    J-->>C: memory=0/storage>0/bytes=storage
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats typed JetStream
    participant H as handle_js_api/js_store_message
    participant ST as State.js_streams
    participant B as js_storage_bytes
    participant V as varz_json/jsz_json
    C->>H: STREAM.CREATE.S90 file + 两条 publish
    H->>ST: 写入 messages；api_total=1
    C->>H: ACCOUNT.INFO
    H->>B: 拆分 memory/storage
    B-->>H: memory=0/storage=record bytes
    H-->>C: ACCOUNT.INFO memory/storage
    C->>V: GET /varz 与 /jsz
    V->>B: 同一拆分
    B-->>V: memory_bytes/storage_bytes
    V-->>C: stats/jsz memory=0、storage=bytes
```

## 6. 官方差分与结果

- 新增 websocket 集成
  `varz_and_jsz_file_storage_stats_match_reference_nats_server`：
  候选加载 `jetstream { store_dir }`，官方进程加载等价配置；双方独立 store。
- 官方 async-nats typed JetStream 创建 `S90` File stream（subjects `s90.>`），
  typed publish `one`/`two` 并等待 PubAck，再调用 typed `query_account()`；
  查询 `/varz.jetstream.stats` 与 `/jsz`。
- **2 个 normalized events**：
  - `jetstream_file_stats_initial`：varz stats 与 jsz 均全零；
  - `jetstream_file_stats_after_stream`：varz stats（memory=0、storage>0、
    reserved=0、accounts=1、ha_assets=0、api level5/total2/errors0）、
    jsz `{memory,storage,bytes}` 与 account `{memory,storage,reserved_*,
    streams,consumers}` 与官方一致。
- 候选额外直接断言 `jsz.memory=0`、`jsz.storage=jsz.bytes=stats.storage`、
  `account.memory=0`、`account.storage=stats.storage`、account reserved=0、
  streams=1/consumers=0、api total=2/errors=0。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s91-runtime`，无 WSL/Kiri；结果：Rust
  **493 passed / 0 failed**，lib **75**，WebSocket **56**，参考差分
  **332 passed / 0 failed，969 normalized events**（official async-nats
  **329** + raw/进程 3），90 场景 / 450 图。证据在
  `artifacts/verification/v0.455.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.455.0`
  （4,254,208 字节）。
- 托管 CI 原生 Windows `main` run 52375124234、标签 `v0.455.0` run
  52375135205 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 只验证单机单 `$G` 账户、单个 File stream、无 max_bytes 预留、无 consumer、
  无删除/更新/TTL/错误 API；reserved_memory/reserved_storage 在该场景为 0，
  预留分类公式本身仍依赖既有 `js_reserved_bytes`，未用 nonzero max_bytes 做
  官方差分。
- 只修正 memory/storage 分类统计与 `/varz`、`/jsz`、`ACCOUNT.INFO` 投影；
  文件内容仍使用候选自定义 JSON 快照而非官方 filestore 格式，真实磁盘文件
  格式/索引/恢复/断电一致性未完成；`/jsz` 的 max_memory/max_storage 仍固定 0（后续由 S91 补齐）。
- `domain`/`strict`/`compress_ok` 与 limits 仍仅配置/监控投影；limits 不执行；
  无 include/变量/热重载；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/
  多账户/慢消费者/JetStream 业务缺口未完成；**不是完整 nats-server v2.15.4
  1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
