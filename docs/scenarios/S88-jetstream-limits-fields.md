# S88 JetStream `limits` 全字段与 batch 配置投影

**范围**：v0.453.0。上游依据：`server/opts.go` 的 `parseJetStreamLimits` 每次
解析 `limits` 时先把 `Options.JetStreamLimits` 重置为零值，再读取：
`max_request_batch`、`max_ack_pending`、`max_ha_assets`、
`default_max_consumers`（整数）与 `duplicate_window`（duration 字符串）。
`batch` 子映射由 `parseJetStreamLimitsBatch` 解析：
`max_inflight_per_stream`、`max_inflight_total`、`max_msgs`（整数）与 `timeout`
（duration 字符串）。`setDefaults` 最终把 `DefaultMaxConsumers=0` 恢复为 1000；
其余零值/零 duration 由 `JSLimitOpts` 的 `omitempty` 省略。JSON 字段名映射为：
`max_duplicate_window`（纳秒）、`max_batch_inflight_per_stream`、
`max_batch_inflight_total`、`max_batch_size`、`max_batch_timeout`（纳秒）等。

nats-rs 在 `ServerConfig` 增加对应八个字段；`apply_jetstream_limits` 在每次
`limits` 映射解析前重置所有 limits 字段并把 `default_max_consumers` 置回 1000，
再按上游键名解析；`apply_jetstream_batch_limits` 处理嵌套 `batch`；
`parse_limit_duration` 只接受 duration 字符串。`jetstream_limits_json` 统一生成
`/varz.jetstream.limits` 与 `/jsz.limits`，按非零值输出并把 duration 转为纳秒。
这些字段当前只做配置解析与监控投影，尚未在 JetStream API/consumer/batch 执行路径
强制这些限额，也不改变消费者默认上限的实际执行行为。

| 上游配置键 | 上游 JSON 字段 | nats-rs 字段/行为 |
|---|---|---|
| `max_request_batch` | `max_request_batch` | `jetstream_max_request_batch`，非零输出 |
| `max_ack_pending` | `max_ack_pending` | `jetstream_max_ack_pending`，非零输出 |
| `max_ha_assets` | `max_ha_assets` | `jetstream_max_ha_assets`，非零输出 |
| `duplicate_window` duration 字符串 | `max_duplicate_window` 纳秒 | `jetstream_max_duplicate_window: Duration`，零省略 |
| `default_max_consumers`；0→1000 | `default_max_consumers` | `jetstream_default_max_consumers`，0 归一化 1000，非零输出 |
| `batch.max_inflight_per_stream` | `max_batch_inflight_per_stream` | `jetstream_max_batch_inflight_per_stream` |
| `batch.max_inflight_total` | `max_batch_inflight_total` | `jetstream_max_batch_inflight_total` |
| `batch.max_msgs` | `max_batch_size` | `jetstream_max_batch_size` |
| `batch.timeout` duration 字符串 | `max_batch_timeout` 纳秒 | `jetstream_max_batch_timeout: Duration` |

## 1. 业务流程图

```mermaid
flowchart LR
    A["jetstream { limits { ... } } 配置"] --> B["apply_jetstream_limits 重置 limits"]
    B --> C["解析顶层 limits 字段"]
    C --> D["batch 子映射解析"]
    D --> E["ServerConfig limits 字段"]
    E --> F["/varz.jetstream.limits"]
    E --> G["/jsz.limits"]
    F --> H["非零 JSON 字段与纳秒 duration"]
    G --> H
    H --> I["监控 JSON"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["apply_jetstream_limits(value)"] --> B{"映射?"}
    B -- "否" --> C["Expected a map to define JetStreamLimits"]
    B -- "是" --> D["重置 limits；default_max_consumers=1000"]
    D --> E["遍历 limits 键"]
    E --> F{"键"}
    F -- "整数限额" --> G["expect_i64 → 字段"]
    F -- "duplicate_window" --> H["parse_limit_duration → Duration；非法报错"]
    F -- "default_max_consumers" --> I["整数；0→1000"]
    F -- "batch" --> J["apply_jetstream_batch_limits"]
    J --> K["批量整数/纳秒 timeout；未知键报错"]
    F -- "其他" --> L["不支持 limits 键"]
    G --> E
    H --> E
    I --> E
    K --> E
    E --> M["jetstream_limits_json：跳过零值/零 duration"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["limits 配置映射"] --> B["解析/重置"]
    B --> C["max_request_batch / max_ack_pending / max_ha_assets"]
    B --> D["duplicate_window 字符串 → Duration"]
    B --> E["default_max_consumers 整数，0→1000"]
    B --> F["batch: inflight/msgs/timeout"]
    C --> G["ServerConfig limits 字段"]
    D --> G
    E --> G
    F --> G
    G --> H["jetstream_limits_json"]
    H --> I["/varz.jetstream.limits"]
    H --> J["/jsz.limits"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 配置文件
    participant L as parseJetStreamLimits
    participant B as parseJetStreamLimitsBatch
    participant O as Options.JetStreamLimits
    participant V as /varz.jetstream
    C->>L: limits { 各字段与 batch }
    L->>O: 重置零值
    L->>O: max_request_batch/max_ack_pending/max_ha_assets/duplicate_window/default_max_consumers
    L->>B: batch 映射
    B->>O: max_inflight_per_stream/max_inflight_total/max_msgs/timeout
    O->>O: setDefaults：default_max_consumers 0→1000
    O-->>V: JSLimitOpts（omitempty）
    Note over V: duration 输出为纳秒；零值字段省略
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 配置文件
    participant A as apply_jetstream_config
    participant L as apply_jetstream_limits
    participant B as apply_jetstream_batch_limits
    participant S as ServerConfig
    participant J as jetstream_limits_json
    participant V as varz/jsz
    C->>A: jetstream { limits { ... } }
    A->>L: limits 映射
    L->>S: 重置并写入限额字段
    L->>B: batch 映射
    B->>S: inflight/msgs/timeout
    S-->>J: 非零 limits 与 Duration
    J-->>V: limits JSON（duration 纳秒）
```

## 6. 官方差分与结果

- 新增 lib 单测 `jetstream_limits_batch_and_duration_fields_parse`：覆盖全部
  limits/batch 字段、duration 到纳秒、二次 limits 解析重置、零值省略、
  default_max_consumers=0→1000、非法/非字符串 duration、batch 非映射、
  未知 batch 键与非整数限额。
- 新增 websocket 集成 `jetstream_limits_fields_match_reference_nats_server`：
  候选 `load_config_file`，官方进程加载等价配置；2 个变体各 2 个 normalized
  events，共 **4 events**：
  1. `all_limits`：所有字段和 batch 非零，验证 9 个 limits JSON 字段与纳秒
     duration；
  2. `zero_limits`：所有字段为 0/`"0"`、default=0，验证只输出
     `default_max_consumers=1000`。
- 每个变体均使用独立 store 目录与官方 async-nats 客户端连接；比较前只归一化
  `store_dir`。S85/S86/S87/S88 官方进程测试都等待 readiness 探测连接数归零。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s88-runtime`，无 WSL/Kiri；结果：Rust
  **491 passed / 0 failed**，lib **75**，WebSocket **54**，参考差分
  **330 passed / 0 failed，965 normalized events**（official async-nats
  **327** + raw/进程 3），88 场景 / 440 图。证据在
  `artifacts/verification/v0.453.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.453.0`
  （4,257,792 字节）。
- 托管 CI 原生 Windows `main` run 52352394344、标签 `v0.453.0` run
  52352404150 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 只实现 `JSLimitOpts` 的配置解析与 `/varz.jetstream.limits`、`/jsz.limits`
  投影，不实现这些限额在 Stream/Consumer/API/批量发布中的实际强制执行；
  `max_ack_pending`、`max_ha_assets`、request batch 与 batch 限额业务仍缺失。
- `duplicate_window`/`batch.timeout` 只接受 duration 字符串（与上游配置
  `time.ParseDuration` 路径一致），不支持整数秒；非法/非字符串值显式报错。
- 官方差分只比较 `/varz.jetstream`；`/jsz` 新 limits 投影由共享 helper 生成，
  仅有默认配置回归覆盖，未单独做 override 官方差分，且 `/jsz` max_memory/
  max_storage 仍为 0。
- `domain`、`strict`、`compress_ok` 仍仅为监控/配置投影；不实现 domain 路由、
  严格解析或压缩语义；不实现 include/变量/热重载；`/varz.cpu` 仍固定 0。
- 其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 业务缺口未完成；
  **不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、
  性能 A/B 后置门禁不启动。
