# S92 JetStream `default_max_consumers` / stream `max_consumers` 限额执行

**范围**：v0.457.0。上游依据：`server/consumer.go` 的 `addConsumerWithAssignment`
在 standalone 非恢复路径检查消费者数量：`cfg.MaxConsumers` 与账户限制
`selectedLimits.MaxConsumers` 取更严格者；若两者都未设置（<=0 或 -1），再使用
`srvLim.DefaultMaxConsumers`（默认 1000）；当已有限额资产数达到上限时返回
`NewJSMaximumConsumersLimitError()`（HTTP code 400、err_code 10026、
description "maximum consumers limit reached"）。已有消费者 name 的幂等创建/更新
不算新增，不应被拒绝。

nats-rs 在 CONSUMER.CREATE / CONSUMER.DURABLE.CREATE 的新消费者插入路径加入检查：

- 已存在同名消费者时先走原有幂等返回路径（允许更新/重建）；
- 新消费者使用有效上限：
  - `stream.config.max_consumers > 0` → 使用 stream 限额；
  - 否则 `ServerConfig.jetstream_default_max_consumers > 0` → 使用服务器默认；
  - 否则 -1（不限）；
- 当 `stream.consumers.len() >= 有效上限` 时返回
  `consumer_create_response` error：code=400、err_code=10026、description=
  "maximum consumers limit reached"。

该检查仅实现当前单账户、候选流模型的消费者数量约束；未建模账户限制、direct/
sourcing 消费者排除、集群 inflight assignment 与限额动态降低后的恢复语义。

| 上游 | nats-rs |
|---|---|
| stream `max_consumers` 优先于服务器 `DefaultMaxConsumers` | 先取 `stream.config.max_consumers > 0`，否则取 `jetstream_default_max_consumers > 0` |
| 默认 1000 | S88 解析的 `default_max_consumers`；默认 1000 |
| 已达到限额新增失败，错误 10026/maximum consumers limit reached | 新插入路径 `stream.consumers.len() >= effective_max` 返回相同 code/err_code/description |
| 已有同名消费者可幂等重建/更新 | 原有 `if existing` 提前返回保持在限额检查之前 |
| account limits 取更严格值 | 候选账户限额固定 -1，未实现 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["JetStream 配置 default_max_consumers=1"] --> B["创建 stream S92（无 max_consumers）"]
    B --> C["创建 C1 成功"]
    C --> D["创建 C2 → 10026 maximum consumers limit reached"]
    D --> E["再次创建 C1 → 幂等成功"]
    F["创建 stream S92B max_consumers=2"] --> G["创建 B1/B2 成功"]
    G --> H["创建 B3 → 10026"]
    E --> I["/varz.jetstream.limits 与结果事件"]
    H --> I
    I --> J["与官方 nats-server 对比"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["consumer create 请求"] --> B["解析 config 与 name"]
    B --> C{"同名消费者已存在?"}
    C -- "是" --> D["原有更新/幂等返回（不检查新增限额）"]
    C -- "否" --> E["stream.max_consumers > 0?"]
    E -- "是" --> F["effective = stream.max_consumers"]
    E -- "否" --> G["default_max_consumers > 0?"]
    G -- "是" --> H["effective = default_max_consumers"]
    G -- "否" --> I["effective = -1（不限）"]
    F --> J{"consumers.len() >= effective?"}
    H --> J
    I --> K["允许新增"]
    J -- "是" --> L["400 / err_code 10026 / maximum consumers limit reached"]
    J -- "否" --> K
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["ServerConfig.jetstream_default_max_consumers"] --> C["有效上限"]
    B["stream.config.max_consumers"] --> C
    C --> D{"数量比较"}
    E["stream.consumers.len()"] --> D
    D -- "达到/超过" --> F["consumer_create_response error 10026"]
    D -- "未达到" --> G["新增 JsConsumer"]
    F --> H["HTTP /varz.limits 与 API error 事件"]
    G --> I["consumer 创建响应"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats typed
    participant S as stream/consumer API
    participant L as srvLim.DefaultMaxConsumers
    C->>S: CONSUMER.CREATE.S92.C1
    S->>S: 新增成功（现有 0 < 1）
    S-->>C: C1 consumer info
    C->>S: CONSUMER.CREATE.S92.C2
    S->>L: 取默认上限 1
    S-->>C: error code400/err_code10026/maximum consumers limit reached
    C->>S: 再次 CONSUMER.CREATE.S92.C1
    S-->>C: 幂等成功（已有 C1）
    C->>S: 创建 S92B max_consumers=2，B1/B2/B3
    S-->>C: B1/B2 成功，B3 返回相同 10026 错误
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats typed
    participant H as handle_js_api consumer create
    participant S as State.js_streams
    participant R as ServerConfig
    C->>H: CONSUMER.CREATE.S92.C1
    H->>S: 已存在检查 → 插入 C1
    C->>H: CONSUMER.CREATE.S92.C2
    H->>S: consumers.len()=1
    H->>R: stream.max_consumers 未设 → default_max_consumers=1
    H-->>C: 400/10026/maximum consumers limit reached
    C->>H: 再次创建 C1 / S92B max_consumers=2
    H->>S: C1 已存在幂等；B1/B2 插入、B3 限额拒绝
```

## 6. 官方差分与结果

- 新增 websocket 集成
  `jetstream_default_max_consumers_limit_matches_reference_nats_server`：
  候选加载 `jetstream { store_dir, limits { default_max_consumers: 1 } }`，
  官方进程加载等价配置；双方独立 store 目录。
- 官方 async-nats typed 客户端执行：
  1. 创建 `S92` memory stream（未设置 max_consumers）；
  2. 创建 C1 成功；创建 C2 得到 10026 错误；再次创建 C1 幂等成功；
  3. 创建 `S92B` stream 且 `max_consumers=2`；创建 B1/B2 成功，B3 得到 10026。
- **1 个 normalized event**：候选与官方交换 `limits`、C1 创建/重建布尔结果、
  C2 错误字符串、stream max_consumers=2 的 B1/B2 成功与 B3 错误字符串；
  全部一致。
- 候选直接断言 limits 为 `{"default_max_consumers":1}`、首次创建/重建成功、
  两个错误都包含 `maximum consumers limit reached` 与 `10026`。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s93-runtime`，无 WSL/Kiri；结果：Rust
  **495 passed / 0 failed**，lib **75**，WebSocket **58**，参考差分
  **334 passed / 0 failed，972 normalized events**（official async-nats
  **331** + raw/进程 3），92 场景 / 460 图。证据在
  `artifacts/verification/v0.457.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.457.0`
  （4,254,720 字节）。
- 托管 CI 原生 Windows `main` run 52386922643、标签 `v0.457.0` run
  52386932469 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 只执行 stream `max_consumers` 与 `default_max_consumers`；账户级
  `max_consumers`/账户 limits 仍固定 -1，未实现。
- 不建模 direct/sourcing 消费者排除、集群 inflight consumer assignment；
  `numLimitableConsumers` 的完整排除条件与动态降低限额后的既有资产恢复策略
  未覆盖。
- 只验证单账户 memory stream 的 pull consumer CREATE 与幂等重建；未覆盖
  ephemeral/direct/sourcing、push consumer、consumer UPDATE 的全部字段、
  workqueue/retention 冲突路径及其他 limits（max_ack_pending/HA/request batch）。
- 其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 业务缺口未完成；
  `domain`/`strict`/`compress_ok` 仍仅投影；limits 其他字段仅配置/监控；
  `/varz.cpu` 仍固定 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
