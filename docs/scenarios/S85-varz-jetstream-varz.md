# S85 启用 JetStream 时的 `/varz.jetstream` 投影

**范围**：v0.450.0。上游依据：`server/monitor.go` 的 `Varz` 在
`s.getJetStream()` 非空时调用 `updateJszVarz(js, &v, created)`；`JetStreamVarz`
包含 `config`、`stats`、`limits`，单机无 meta group 时不输出 `meta`。`Config` 来自
`JetStreamConfig`，只在缓存 varz 对象首次创建时复制；`Stats` 每次由
`js.usageStats()` 刷新；`Limits` 来自 `Options.JetStreamLimits`。上游默认值：
Windows 上 `max_memory` 为物理内存的 `/4*3`（`sysmem.Memory()` 不可用时回退
`256MiB`），`max_storage` 为 1 TiB（Windows `diskAvailable` 返回
`JetStreamMaxStoreDefault`），`sync_interval` 为 2 分钟，`strict` 为 true；
`default_max_consumers` 默认 1000。`store_dir` 为显式 store_dir 追加
`/jetstream`，未显式配置时为 `os.TempDir()/nats/jetstream`。`JetStreamStats`
包含 `memory`、`storage`、`reserved_memory`、`reserved_storage`、`accounts`、
`ha_assets`、`api{level,total,errors}`。

nats-rs 在 `server.rs` 新增 `jetstream_varz_json(config, state)`：`varz_json` 仅在
`config.jetstream` 为 true 时调用，关闭时仍输出 `{}`；通过 Windows
`GlobalMemoryStatusEx` 的 `ullTotalPhys` 计算 `max_memory`（未知时回退 256 MiB），
`max_storage` 固定 1 TiB，`store_dir` 使用配置值或 `<temp>/nats` 追加
`jetstream`；`strict`/`sync_interval` 投影默认值。统计部分复用 `/jsz` 的
`js_storage_record_size` 与 `js_reserved_bytes` 聚合，输出 accounts=1、
ha_assets=0、API level=5 与已有 `js_api_total`/`js_api_errors`；限制输出
`default_max_consumers=1000`。当前只建模内存流，因此统计 `storage=0`，文件流
仍使用候选自定义快照，不代表上游 filestore 统计。

| 上游 | nats-rs |
|---|---|
| `Set` / `JetStreamVarz{Config,Stats,Limits}`，单机无 meta | `jetstream_varz_json` 输出 `config`/`stats`/`limits` 三对象 |
| 未启用 JetStream 时 `JetStreamVarz` 零值输出 `{}` | `varz_json` 在 `config.jetstream=false` 时输出 `{}` |
| `MaxMemory` 物理内存 `/4*3`；不可用时 256 MiB | `GlobalMemoryStatusEx.total_phys / 4 * 3`；失败时 256 MiB |
| Windows `MaxStore` = 1 TiB | 固定 `1_099_511_627_776` |
| `StoreDir` = store_dir + `jetstream`；默认临时目录 | 配置 store_dir 或 `temp_dir()/nats` 后追加 `jetstream` |
| `SyncInterval=2min`、`Strict=true` | `120_000_000_000` ns、`true` |
| `usageStats()` 聚合内存/保留/accounts/HA/API | 复用 `js_storage_record_size`、`js_reserved_bytes`、`js_api_total/errors` |
| `JetStreamLimits.DefaultMaxConsumers=1000` | `limits.default_max_consumers=1000` |

## 1. 业务流程图

```mermaid
flowchart LR
    A["监控请求 GET /varz"] --> B["varz_json 组装服务器信息"]
    B --> C{"config.jetstream?"}
    C -- "否" --> D["jetstream = {}"]
    C -- "是" --> E["jetstream_varz_json"]
    E --> F["投影 config：max_memory、max_storage、store_dir、strict、sync_interval"]
    E --> G["聚合 stats：memory、reserved、accounts、ha_assets、api"]
    E --> H["投影 limits：default_max_consumers=1000"]
    F --> I["返回 /varz JSON"]
    G --> I
    H --> I
    D --> I
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["jetstream_varz_json(config, state)"] --> B["store_dir = config.store_dir 或 temp_dir()/nats"]
    B --> C["store_path = store_dir.join('jetstream')"]
    C --> D["max_memory = Windows total_phys / 4 * 3；失败回退 256MiB"]
    D --> E["max_storage = 1TiB；sync_interval = 120s；strict = true"]
    E --> F["遍历 js_streams 计算 js_storage_record_size"]
    F --> G["js_reserved_bytes 计算 reserved_memory / reserved_storage"]
    G --> H["stats：memory=total_bytes、storage=0、accounts=1、ha_assets=0、api.level=5"]
    H --> I["limits：default_max_consumers=1000"]
    I --> J["返回 config / stats / limits"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["ServerConfig.jetstream / store_dir"] --> B["varz_json 条件分支"]
    C["Windows GlobalMemoryStatusEx.total_phys"] --> D["max_memory"]
    E["Windows 默认 1TiB"] --> F["max_storage"]
    G["State.js_streams + js_api_total/js_api_errors"] --> H["stats.memory / storage / reserved / api"]
    I["默认 JetStreamLimits"] --> J["limits.default_max_consumers"]
    B --> K["/varz.jetstream.config"]
    D --> K
    F --> K
    H --> L["/varz.jetstream.stats"]
    J --> M["/varz.jetstream.limits"]
    K --> N["/varz JSON"]
    L --> N
    M --> N
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 监控调用方 / async-nats
    participant H as HandleVarz
    participant J as jetStream
    participant V as cached Varz
    C->>H: GET /varz
    H->>J: getJetStream()
    H->>J: updateJszVarz(js, &v, created)
    J->>J: Config=js.config（仅 created）、usageStats()、JetStreamLimits
    J-->>H: Config / Stats / Limits（单机无 meta）
    H->>V: 更新 JetStream 字段
    H-->>C: /varz JSON
    Note over C,J: 后续请求刷新 Stats/Limits；无流、无 API 时保持零统计
    C->>H: 官方 async-nats 连接后再次 GET /varz
    H->>J: usageStats()
    H-->>C: connections 变化，JetStreamVarz 投影不变
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 监控调用方 / async-nats
    participant M as monitor / varz_json
    participant S as ServerShared / State
    participant J as jetstream_varz_json
    C->>M: GET /varz
    M->>S: 锁定 state、读取 config
    alt jetstream=false
        M-->>C: jetstream={}
    else jetstream=true
        M->>J: jetstream_varz_json(config, &state)
        J->>J: 计算 max_memory/max_storage/store_dir/strict/sync_interval
        J->>S: 读取 js_streams、js_api_total、js_api_errors
        J-->>M: config / stats / limits
        M-->>C: /varz JSON（无流时 stats 为零）
    end
    C->>M: 官方 async-nats 连接后再次 GET /varz
    M-->>C: connections=1，jetstream 投影保持
```

## 6. 官方差分与结果

- 新增 websocket 集成
  `varz_jetstream_projection_matches_reference_nats_server`。候选以进程内
  `Server::start`（`jetstream=true`、显式 `store_dir`）启动；参考以官方
  nats-server v2.15.4 Windows 进程加载等价的 `jetstream { store_dir: ... }`
  配置，各自使用独立 store 目录。
- 比较前只把 `config.store_dir` 归一化为 `<store_dir>`，并记录
  `store_dir_ok`（路径以 `/jetstream` 或 `\jetstream` 结尾）；其余
  `config`/`stats`/`limits` 原样比较。候选同时直接断言 `max_memory` 为正字节数、
  `max_storage=1TiB`、`sync_interval=120s`、`strict=true`、统计零值/accounts=1/
  API level=5 与 `default_max_consumers=1000`。
- **2 个 normalized events** 与官方一致：
  1. `jetstream_varz_initial`：`connections=0`，完整 `config`/`stats`/`limits`
     一致，同机 `max_memory` 数值相等；
  2. `jetstream_varz_with_client`：官方 async-nats 客户端连接后
     `connections=1`，JetStream 投影保持不变。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s85-runtime`，无 WSL/Kiri；结果：Rust
  **485 passed / 0 failed**，lib **72**，WebSocket **51**，参考差分
  **327 passed / 0 failed，949 normalized events**（official async-nats
  **324** + raw/进程 3），85 场景 / 425 图。证据在
  `artifacts/verification/v0.450.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.450.0`
  （4,243,968 字节）。
- 托管 CI 原生 Windows `main` run 52331386132（attempt 2 重跑成功；首轮
  为既有 S65 closed-client 时序抖动）、标签 `v0.450.0` run 52331396223
  均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 只覆盖启用 JetStream、单机、无 stream、无 API 活动的 `/varz.jetstream` 投影；
  `config` 中 `max_memory`/`max_storage` 仅默认值，不解析 JetStream 配置的
  `max_memory_store`/`max_file_store` 覆盖，也不模拟 `GOMEMLIMIT`。
- S85 时候选未解析 `jetstream { ... }` 文件映射与顶层 `store_dir`（后续由 S86
  补齐）；S85 差分中候选通过库配置开启并设置 store_dir，官方通过配置文件加载
  等价映射。`/jsz` 的 `max_memory`/`max_storage` 仍为 0，历史 S83/S81 文档中的
  JetStream 投影缺口由本场景补齐 `/varz` 侧，不代表 `/jsz` 或配置解析已完整。
- `store_dir` 在比较时做占位符归一化；只断言以 `jetstream` 结尾，候选与官方路径
  的输入分隔符/大小写规范化差异未逐字差分。默认（未显式 store_dir）路径未做
  进程差分；非 Windows 平台使用 256 MiB 回退值而非系统内存探测。
- `stats.memory` 来自候选内存流消息大小聚合，`stats.storage` 固定 0；真实上游
  filestore、磁盘统计、stream/consumer API 增量与集群 `meta` 未验证。无 stream
  与无 API 活动之外的统计、`accounts`/`ha_assets` 动态变化、热重载后的 Config
  快照也不在本增量验证范围。
- `/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户、慢消费者与
  JetStream 业务/持久化缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0
  未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
