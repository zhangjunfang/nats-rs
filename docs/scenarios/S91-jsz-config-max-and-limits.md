# S91 `/jsz.config` 的 max_memory/max_storage 与运行时配置官方差分

**范围**：v0.456.0。上游依据：`JetStreamConfig` 在 `Server.Start` 由
`Options.JetStreamMaxMemory/JetStreamMaxStore` 与 `dynJetStreamConfig` 决定，
`EnableJetStream` 在任一 max<=0 时生成动态配置；`jsz`/`jit` 调用
`JetStreamConfig` 快照并序列化 `max_memory`、`max_storage`、`store_dir`、
`sync_interval`、`sync_always`、`domain`、`compress_ok`、`strict` 等字段，
`JSLimitOpts` 通过 `limits` 输出。此前 nats-rs 的 `/varz.jetstream.config`
已在 S85/S87 对齐，但 `/jsz.config` 仍固定 `max_memory=0`、`max_storage=0`。

nats-rs 在 `jsz_json` 中改为使用与 `/varz` 相同的配置解析：

- `max_memory`：`jetstream_max_memory` 显式非负值覆盖，否则
  `default_jetstream_max_memory()`；
- `max_storage`：`jetstream_max_storage` 显式非负值覆盖，否则 1 TiB；
- `sync_interval`/`sync_always`/`domain`/`compress_ok`/`strict` 按 S87 的
  `omitempty`/动态配置规则输出；
- `limits` 使用 `jetstream_limits_json`（含 S88 全字段）。

现在 `/jsz.config` 与 `/varz.jetstream.config` 使用同一运行时字段，仅核心差异
保留：`/jsz` 有顶层/账户的 streams/consumers 统计，`/varz` 有 stats；`/jsz`
不再错误地把 max 值报为 0。

| 上游 | nats-rs |
|---|---|
| `JetStreamConfig.MaxMemory` 动态/显式 | `max_memory` 显式非负覆盖或 `default_jetstream_max_memory` |
| `JetStreamConfig.MaxStore` Windows 默认 1TiB | `max_storage` 显式非负覆盖或 1_099_511_627_776 |
| `SyncInterval`/`SyncAlways`/`Strict`/`Domain`/`CompressOK` | 复用 S87 的 omitempty 与两个 max 均显式正值时的 compress_ok 条件 |
| `JSLimitOpts` | 复用 S88 的 `jetstream_limits_json` |
| `jsz` config 与 varz config 同源 | `jsz_json`/`jetstream_varz_json` 分别从同一 `ServerConfig` 字段投影 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["jetstream { store_dir, strict, sync, max, domain, limits }"] --> B["ServerConfig"]
    B --> C["/varz.jetstream.config"]
    B --> D["/jsz.config"]
    C --> E["max_memory/max_storage/store/sync/strict/domain/compress_ok"]
    D --> E
    E --> F["监控 JSON"]
    D --> G["limits (S88 全字段)"]
    G --> F
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["jsz_json"] --> B["jetstream_max_memory?"]
    B -- "Some >= 0" --> C["max_memory=value"]
    B -- "None/负值" --> D["default_jetstream_max_memory()"]
    A --> E["jetstream_max_storage?"]
    E -- "Some >= 0" --> F["max_storage=value"]
    E -- "None/负值" --> G["max_storage=1TiB"]
    A --> H["sync_interval 非零?"]
    H -- "是" --> I["输出 sync_interval 纳秒"]
    H -- "否" --> J["省略"]
    A --> K["sync_always/domain/compress_ok/strict 条件"]
    A --> L["limits = jetstream_limits_json"]
    C --> M["/jsz JSON config"]
    D --> M
    F --> M
    G --> M
    I --> M
    J --> M
    K --> M
    L --> M
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["配置文件 / CLI / 程序化 ServerConfig"] --> B["jetstream_max_memory / jetstream_max_storage"]
    A --> C["sync/strict/domain/compress_ok/limits"]
    B --> D["resolve max values"]
    C --> E["optional JSON fields"]
    D --> F["/jsz.config"]
    E --> F
    F --> G["/jsz 响应"]
    D --> H["/varz.jetstream.config"]
    E --> H
    H --> I["/varz 响应"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 客户端
    participant S as nats-server Start/EnableJetStream
    participant J as jsz handler
    C->>S: 启动配置（max/sync/strict/domain/limits）
    S->>S: dynJetStreamConfig 或保留显式配置
    C->>J: GET /jsz
    J->>S: JetStreamConfig + JetStreamLimits
    S-->>J: max_memory/max_storage/store_dir/.../limits
    J-->>C: /jsz.config 与 limits
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 客户端
    participant L as load_config_file
    participant S as Server::start
    participant J as jsz_json
    participant V as jetstream_varz_json
    C->>L: jetstream { ... }
    L->>S: ServerConfig 字段
    C->>J: GET /jsz
    J->>J: resolve max_memory/max_storage + optional fields + limits
    J-->>C: /jsz JSON
    C->>V: GET /varz
    V-->>C: 同一 config 字段
```

## 6. 官方差分与结果

- 新增 websocket 集成 `jsz_config_limits_match_reference_nats_server`：
  候选 `load_config_file`，官方加载等价配置；2 个变体各 1 个 normalized event，
  共 **2 events**：
  1. `overrides`：strict=false、sync=5s、max_memory_store=1G、
     max_file_store=2G、domain=S91DOMAIN、limits.default_max_consumers=17；
     验证 max、sync、strict 省略、domain、compress_ok=true、limits；
  2. `defaults`：仅 store_dir；验证默认动态 max、1TiB、strict true、
     sync 120s、无 compress_ok/domain、limits=1000。
- 每个变体使用独立 store 目录和官方 async-nats 客户端连接后查询 `/jsz`；
  比较前只归一化 `config.store_dir`，并校验以 `jetstream` 结尾。
- 同步更新 `tests/monitoring.rs` 的 `/jsz` pristine 测试：显式设置
  `jetstream_max_memory=123456789`、`jetstream_max_storage=987654321`，
  期望 config 改为该值并包含 compress_ok=true。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s92-runtime`，无 WSL/Kiri；结果：Rust
  **494 passed / 0 failed**，lib **75**，WebSocket **57**，参考差分
  **333 passed / 0 failed，971 normalized events**（official async-nats
  **330** + raw/进程 3），91 场景 / 455 图。证据在
  `artifacts/verification/v0.456.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.456.0`
  （4,254,208 字节）。
- 托管 CI 原生 Windows `main` run 52381031531、标签 `v0.456.0` run
  52381041943 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 只修正 `/jsz.config` 的 max_memory/max_storage 并验证 S87/S88 字段的官方
  差分；`/jsz` 顶层 streams/consumers/messages/bytes 等其他字段仍沿用既有
  场景边界。
- `/jsz` 仍只支持候选的固定 `store_dir` 子集与本文件描述的配置字段；无
  include/变量/热重载，`domain`/`strict`/`compress_ok` 仅投影，limits 不执行。
- 文件仍为候选自定义 JSON 快照，非官方 filestore；`/varz.cpu` 仍固定 0；
  其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 业务缺口未完成；
  **不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、
  性能 A/B 后置门禁不启动。
