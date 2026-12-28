# S89 真实 stream/consumer/API 活动下的 `/varz.jetstream.stats`

**范围**：v0.454.0。上游依据：`server/monitor.go` 的 `Varz` 每次调用
`updateJszVarz`，其中 `js.usageStats()` 返回 JetStreamStats：`memory`/`store`
来自 `memUsed`/`storeUsed`，`reserved_memory`/`reserved_storage` 来自
`memReserved`/`storeReserved`，`accounts=len(js.accounts)`、`ha_assets=numRaftNodes()`、
`api.level=5` 与 `api.total/errors`。`$JS.API.STREAM.CREATE.*` 与
`$JS.API.CONSUMER.CREATE.*` 等 API 请求递增 `apiTotal`；向 stream 普通主题发布并
等待 PubAck 会写入 memory stream 统计，但不作为 JS API 请求计数。

nats-rs 已有 `jetstream_varz_json`（S85）从 `State.js_streams` 聚合
`js_storage_record_size`，从 `State.js_api_total/js_api_errors` 读取 API 统计，
并输出 `accounts=1`、`ha_assets=0`、`api.level=5`。S42/S43 已对 `/jsz` 动态
内存/字节/API 计数做过差分，但 S85 的 `/varz.jetstream` 只验证了初始无 stream
状态。本场景新增真实业务差分，确认这两条投影一致。

| 上游 | nats-rs / 验证 |
|---|---|
| `usageStats().Memory` 来自 memory stream 的已用内存 | `jetstream_varz_json` 聚合 `js_storage_record_size(..., "memory")`；真实 stream 后与官方数值相等 |
| `Store` 为 file store 使用量 | 当前候选仍为 0（只验证 memory stream，见边界） |
| `ReservedMemory`/`ReservedStore` | `js_reserved_bytes` 按 `max_bytes>0` 汇总；S89 未设置 max_bytes，双方均为 0 |
| `Accounts=len(js.accounts)`、`HAAssets=numRaftNodes()` | accounts=1、ha_assets=0（单机无 HA） |
| API `level=5`、`total/errors` | `State.js_api_total/js_api_errors`；STREAM.CREATE 与 CONSUMER.CREATE 后 total=2、errors=0 |
| Stream 发布写 memory 统计而不计 API | 官方 typed JetStream publish 两次并等待 PubAck；api.total 仍为 2，memory 增加 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["官方 async-nats 客户端连接"] --> B["typed create_stream: S89 memory"]
    B --> C["typed create_consumer: S89 pull C1"]
    C --> D["typed JetStream publish 两条消息并等待 PubAck"]
    D --> E["查询 /varz.jetstream.stats"]
    E --> F["memory/reserved/accounts/ha_assets/api 比较"]
    F --> G["候选与官方 nats-server 结果一致"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["初始 /varz"] --> B["connections=0，stats 全零"]
    B --> C["async-nats create stream"]
    C --> D["js_api_total=1"]
    D --> E["create consumer"]
    E --> F["js_api_total=2"]
    F --> G["publish two records"]
    G --> H["js_store_message → stream.messages"]
    H --> I["jetstream_varz_json"]
    I --> J["memory=Σ js_storage_record_size"]
    I --> K["reserved=js_reserved_bytes"]
    I --> L["accounts=1、ha_assets=0、api.level=5、total=2、errors=0"]
    J --> M["/varz.jetstream.stats"]
    K --> M
    L --> M
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["STREAM.CREATE / CONSUMER.CREATE 请求"] --> B["State.js_api_total/js_api_errors"]
    C["stream config: storage=memory"] --> D["JsStream.config"]
    E["两条 3 字节消息 + subject + headers/记录头"] --> F["JsStream.messages"]
    F --> G["js_storage_record_size"]
    G --> H["stats.memory"]
    F --> I["js_reserved_bytes（max_bytes 未设）"]
    I --> J["stats.reserved_memory=0"]
    B --> K["stats.api"]
    H --> L["/varz.jetstream.stats"]
    J --> L
    K --> L
    M["accounts=1、ha_assets=0、storage=0"] --> L
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats typed JetStream
    participant S as nats-server API/stream
    participant H as HandleVarz/updateJszVarz
    C->>S: STREAM.CREATE.S89
    S->>S: apiTotal++
    C->>S: CONSUMER.CREATE.S89.C1
    S->>S: apiTotal++
    C->>S: publish s89.a × 2 + PubAck
    S->>S: 写入 memory stream；memUsed 增加
    C->>H: GET /varz
    H->>S: usageStats()
    S-->>H: memory/reserved/accounts/ha_assets/api
    H-->>C: JetStreamStats（memory>0、total=2、errors=0）
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats typed JetStream
    participant A as handle_js_api/js_store_message
    participant ST as State
    participant V as varz_json/jetstream_varz_json
    C->>A: STREAM.CREATE.S89、CONSUMER.CREATE.S89.C1
    A->>ST: js_api_total += 1（每次响应）
    C->>A: JetStream publish × 2
    A->>ST: 存入 JsStream.messages
    C->>V: GET /varz
    V->>ST: 读取 js_streams、js_api_total/errors
    V->>V: js_storage_record_size + js_reserved_bytes
    V-->>C: stats（memory>0、storage=0、total=2）
```

## 6. 官方差分与结果

- 新增 websocket 集成
  `varz_jetstream_stats_with_stream_and_api_match_reference_nats_server`：
  候选 `load_config_file` 加载 `jetstream { store_dir }`，官方进程加载等价配置；
  双方使用独立 store 目录。
- 场景使用官方 async-nats typed JetStream：
  1. 创建 `S89` memory stream，subjects `s89.>`；
  2. 创建 pull consumer `C1`（explicit ACK、filter `s89.>`）；
  3. 通过 typed JetStream publish 发送 `one`/`two` 并等待 PubAck；
  4. 查询 `/varz.jetstream.stats`。
- **2 个 normalized events**：
  - `jetstream_stats_initial`：`connections=0`，stats 全零；
  - `jetstream_stats_after_stream_and_api`：`connections=1`，完整 stats 与官方一致。
  候选额外直接断言 `memory>0`、`storage=0`、`accounts=1`、`ha_assets=0`、
  `api={level:5,total:2,errors:0}`。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s89-runtime`，无 WSL/Kiri；结果：Rust
  **492 passed / 0 failed**，lib **75**，WebSocket **55**，参考差分
  **331 passed / 0 failed，967 normalized events**（official async-nats
  **328** + raw/进程 3），89 场景 / 445 图。证据在
  `artifacts/verification/v0.454.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.454.0`
  （4,257,792 字节）。
- 托管 CI 原生 Windows `main` run 52358473302（attempt 2 重跑成功；首轮
  为既有 S65 closed-client 时序抖动）、标签 `v0.454.0` run 52358482695
  均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 只验证单机、单 `$G` 账户、memory stream、无 max_bytes 预留、无 API 错误的
  初始与一次 stream/consumer/publish 场景；未覆盖 file stream 的 `stats.storage`
  （后续由 S90 补齐）、
  预留（max_bytes>0）、consumer 交付/ACK 后的 API 计数、错误 API、删除/清除/
  更新、TTL、多 stream/consumer、多账户与集群 `ha_assets`。
- 候选 `stats.storage` 仍固定 0，文件存储真实统计未实现；`reserved_*` 仅沿用
  `js_reserved_bytes` 的已知公式，本场景 max_bytes 未设置所以双方为 0。
- 官方差分只比较 `/varz.jetstream.stats`（以及 connections）；`/jsz` 动态统计的
  既有 S42/S43 差分不重复声明为本轮新增覆盖。
- `domain`/`strict`/`compress_ok` 仍仅配置/监控投影；limits 仍不执行强制；
  无 include/变量/热重载；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/
  多账户/慢消费者/JetStream 业务缺口未完成；**不是完整 nats-server v2.15.4
  1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
