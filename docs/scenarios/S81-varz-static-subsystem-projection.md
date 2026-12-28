# S81 `/varz` 静态构建元数据与默认子系统投影

**范围**：v0.446.1（v0.446.0 引入，v0.446.1 仅修正测试对运行时 `cpu` 的比较方式）。上游依据：`server/monitor.go:Varz()` 从 `ServerInfo` 复制
`GitCommit` 与 `GoVersion`；`ClusterOptsVarz`、`GatewayOptsVarz`、
`LeafNodeOptsVarz`、`MQTTOptsVarz`、`JetStreamVarz` 为非指针结构体，即使未配置也
以 `{}` 出现在 JSON 中；`FeatureFlags` 来自 `opts.getMergedFeatureFlags()`，默认
`js_ack_fc_v2=false`、`js_api_reply_v2=false`、`js_raft_delete_range=true`、
`js_snapshot_sources=false`；无 operator 时 `KeyAlgorithms=["ed25519"]`；
`SystemAccount` 为 `"$SYS"`；`DiskIOWaitStats` 在无磁盘信号量竞争时为
`{waiters:0,waits:0,wait_time:0,max_wait_time:0}`。`auth_timeout`、`tls_timeout`、
`cpu` 是 Go `float64`，`encoding/json` 对整数值输出整数（`2`/`0`），不是 `2.0`/`0.0`。
nats-rs 在 `varz_json` 中补齐这些字段：`git_commit` 固定为目标构建
`0045630`，`go` 固定为参考构建 `go1.27.5`；默认关闭的 cluster/gateway/leaf/mqtt/
jetstream 输出空对象；输出四个默认 feature flag、`key_algorithms=["ed25519"]`、
`system_account="$SYS"` 与零值 `disk_io_wait_stats`；`auth_timeout`/`tls_timeout`/
`cpu` 经 `json_number_like_go` 输出 Go 风格数值。

| 上游 | nats-rs |
|---|---|
| `Varz.GitCommit`/`GoVersion` 来自 ServerInfo | `TARGET_NATS_GIT_COMMIT="0045630"`、`TARGET_NATS_GO_VERSION="go1.27.5"` 投影为 `git_commit`/`go` |
| 未配置 Cluster/Gateway/Leaf/MQTT/JetStream 的非指针结构体输出 `{}` | `varz_json` 输出 `cluster`/`gateway`/`leaf`/`mqtt`/`jetstream` 空对象 |
| `getMergedFeatureFlags()` 默认四项 | `feature_flags` 固定默认映射 |
| 无 operator 的 `keyAlgorithmsLocked()` | `key_algorithms=["ed25519"]` |
| 自动系统账户 `$SYS` | `system_account="$SYS"` |
| `diskIOWaitStats` 空信号量零值 | `disk_io_wait_stats` 四个 0 |
| Go `encoding/json` 的 float64 整数值 | `auth_timeout`/`tls_timeout`/`cpu` 使用 `json_number_like_go` |

## 1. 业务流程图

```mermaid
flowchart LR
    A["监控请求 GET /varz"] --> B["varz_json 读取 ServerShared 与配置"]
    B --> C["输出 server_id/version/proto 与运行统计"]
    B --> D["输出目标构建元数据 git_commit/go"]
    B --> E["输出默认关闭子系统空对象"]
    B --> F["输出默认 feature_flags/key_algorithms/system_account"]
    B --> G["输出零值 disk_io_wait_stats 与 Go 风格 auth/tls/cpu"]
    C --> H["返回 JSON"]
    D --> H
    E --> H
    F --> H
    G --> H
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["varz_json"] --> B["加 server_id/server_name/version/proto"]
    B --> C["加 git_commit=0045630, go=go1.27.5"]
    C --> D["加 host/port/monitor/limits/auth_timeout 等配置投影"]
    D --> E["websocket_varz_json"]
    E --> F["cluster={} gateway={} leaf={} mqtt={} jetstream={}"]
    F --> G["tls_timeout=json_number_like_go(2.0)"]
    G --> H["stats: connections/routes/leafnodes/slow/stale/subscriptions"]
    H --> I["config_load_time/config_digest"]
    I --> J["feature_flags 默认四项、key_algorithms=[ed25519]、system_account=$SYS"]
    J --> K["disk_io_wait_stats 全零"]
    K --> L["条件 auth_required/tls_required/tls_verify/max_subscriptions"]
    L --> M["JSON 响应"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["TARGET_NATS_GIT_COMMIT / GO_VERSION"] --> B["varz.git_commit/go"]
    C["ServerConfig.jetstream=false 与未实现子系统"] --> D["cluster/gateway/leaf/mqtt/jetstream = {}"]
    E["默认 feature flag 表"] --> F["feature_flags 四项 bool"]
    G["server key alg = ed25519"] --> H["key_algorithms 数组"]
    I["auto system account"] --> J["system_account=$SYS"]
    K["disk semaphore empty"] --> L["disk_io_wait_stats 零值对象"]
    M["auth_timeout/tls_timeout/cpu float"] --> N["json_number_like_go 整数值"]
    B --> O["/varz JSON"]
    D --> O
    F --> O
    H --> O
    J --> O
    L --> O
    N --> O
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant M as 监控调用方
    participant S as nats-server v2.15.4
    participant I as ServerInfo/Options
    M->>S: GET /varz
    S->>I: 读取 GitCommit/GoVersion、配置与默认 feature flags
    S->>S: Varz() 组装非指针默认子系统对象与 keyAlgorithms
    S-->>M: JSON：git_commit=0045630、go=go1.27.5、cluster/gateway/leaf/mqtt/jetstream={}、auth_timeout=2 等
    M->>S: 官方 async-nats 客户端连接后再次 GET /varz
    S-->>M: connections=1，静态字段保持不变
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant M as 监控调用方
    participant S as nats-rs varz_json
    participant C as ServerConfig/ServerShared
    M->>S: GET /varz
    S->>C: 读取配置、统计与 server 元数据
    S->>S: 写入目标 git_commit/go、默认空子系统对象、feature_flags、key_algorithms、system_account、零值 disk_io_wait_stats
    S->>S: json_number_like_go(auth_timeout/tls_timeout/cpu)
    S-->>M: JSON 静态投影
    M->>S: 官方 async-nats 客户端连接后再次 GET /varz
    S-->>M: connections=1，静态字段保持不变
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成
  `varz_static_metadata_and_disabled_subsystems_match_reference_nats_server`。
  候选以进程内 `Server::start`、参考以官方 nats-server v2.15.4 Windows 进程运行，
  最小配置 `max_payload=1048576`。
- **2 个 normalized events** 与官方一致：
  1. `initial_static_varz`：比较 `version`/`proto`/`git_commit`/`go`/
     `cluster`/`gateway`/`leaf`/`mqtt`/`jetstream`/`feature_flags`/
     `key_algorithms`/`system_account`/`disk_io_wait_stats`/`auth_timeout`/
     `tls_timeout`/`cpu_is_number`/`max_payload`/`max_control_line`；`cpu` 只比较 JSON number 类型，不精确比较运行时值（官方为实际 CPU 时间、候选固定 0）；
  2. `static_varz_with_client`：官方 async-nats 客户端 `s81-varz` 连接后
     `connections=1`，上述静态字段保持不变。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s81-runtime`，无 WSL/Kiri；结果：Rust
  **480 passed / 0 failed**，lib **71**，WebSocket **47**，参考差分
  **323 passed / 0 failed，942 normalized events**，81 场景 / 405 图。证据在
  `artifacts/verification/v0.446.1/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.446.1`
  （4,212,224 字节）。
- 托管 CI 原生 Windows `main` run 52293076194、标签 `v0.446.1` run
  52293085735 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- `git_commit`/`go` 是固定目标构建元数据（nats-server v2.15.4 Windows
  `0045630`/`go1.27.5`），不代表 nats-rs 的实际 Rust 编译器或提交号。
- `feature_flags` 仅输出上游默认四项；未解析用户 `feature_flags` 配置覆盖（后续由 S83 补齐），
  不实现 `js_ack_fc_v2`/`js_api_reply_v2` 的实际语义。
- `cluster`/`gateway`/`leaf`/`mqtt` 恒为 `{}`，因为这些子系统尚未实现；
  JetStream 关闭时为 `{}`；S81 时开启也未输出官方 `JetStreamVarz` 的 config/stats/meta（后续由 S85 补齐 `/varz.jetstream`）。
- `key_algorithms` 只覆盖无 operator 的 `ed25519`；JWT 操作员密钥算法、system account
  自定义、磁盘 I/O 信号量真实统计、`config_digest` 哈希（后续由 S82 补齐）与完整 auth/tls 投影未实现。
- 其余 Connz/TLS、JWT/operator/多账户、routes/gateway/leaf/MQTT 与慢消费者剩余 P0
  未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、
  性能 A/B 后置门禁不启动。
