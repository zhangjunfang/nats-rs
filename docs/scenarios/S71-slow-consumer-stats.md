# S71 slow_consumer_stats 分类型统计

**范围**：v0.436.0。上游依据：`server/server.go` 的 `scStats` 保存
`clients`/`routes`/`gateways`/`leafs` 四个原子计数，并由
`NumSlowConsumersClients/Routes/Gateways/Leafs` 暴露；`server/client.go` 的
Pending Bytes 路径在 `queueOutbound` 中递增 server 总数和 `scStats.clients`；
写截止时间路径在 `handleWriteTimeout` 中按连接类型递增对应计数，CLIENT 每次
写超时都会递增，ROUTER 仅在尚未标记时计入一次；`server/account` 还维护内部
`stats.slowConsumers`。`server/monitor.go` 的 `/varz` 始终包含
`slow_consumer_stats` 对象，字段为 `clients`、`routes`、`gateways`、`leafs`；
`slow_consumers` 是各类型累计总数。account 内部计数不直接出现在
`/accountz` 的 `AccountInfo` 中。

候选实现：`ServerShared` 新增独立的 `slow_consumer_clients: Arc<AtomicU64>`，
每个 `ClientShared` 持有其克隆；Pending Bytes 标记、写截止时间关闭标记和
write_timeout retry 每次递增 `slow_consumers` 时同步递增 clients 计数。
`/varz` 新增 `slow_consumer_stats` 对象：`clients` 读取独立计数，
`routes`/`gateways`/`leafs` 因候选尚无对应连接类型而固定为 0。内部 account
slow consumer 统计、`$SYS` 事件中的分类型统计和其他连接类型的计数尚未实现。

## 1. 业务流程图

```mermaid
flowchart LR
    A["运维读取 /varz"] --> B["初始 slow_consumer_stats 全为 0"]
    C["两个慢客户端订阅 slow"] --> D["发布者发送 256 × 64KiB"]
    D --> E["两个客户端均超过 max_pending"]
    E --> F["每连接 slow_consumers +1、clients +1"]
    F --> G["/varz slow_consumers=2"]
    F --> H["/varz slow_consumer_stats={clients:2,routes:0,gateways:0,leafs:0}"]
    G --> I["/connz?state=closed 记录两个 Slow Consumer (Pending Bytes)"]
    H --> I
    I --> J["发布者与重连客户端继续可用"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["ClientShared::send 超 max_pending"] --> B["mark_slow_consumer"]
    C["write_loop 超时且 close/零进展"] --> D["mark_slow_write_deadline"]
    E["write_timeout retry 有进展"] --> F["handle_write_timeout"]
    B --> G["slow_consumers += 1"]
    D --> H{"connect_received?"}
    H -- "是" --> G
    F --> G
    G --> I["slow_consumer_clients += 1"]
    I --> J["/varz.slow_consumers"]
    I --> K["/varz.slow_consumer_stats.clients"]
    K --> L["routes/gateways/leafs 固定 0"]
    J --> M["数值一致（当前仅 CLIENT）"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["ServerShared.slow_consumers Arc<AtomicU64>"] --> B["/varz.slow_consumers"]
    C["ServerShared.slow_consumer_clients Arc<AtomicU64>"] --> D["/varz.slow_consumer_stats.clients"]
    E["路线/网关/leaf 未实现"] --> F["routes/gateways/leafs = 0"]
    B --> G["总数"]
    D --> H["分类型对象"]
    F --> H
    G --> I["当前 CLIENT-only 场景下等于 clients"]
    H --> J["监控 JSON"]
    I --> J
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant O as 运维 /varz /connz
    participant P as 官方 async-nats 发布者
    participant S as nats-server v2.15.4
    participant C as 两个慢读 TCP 客户端
    O->>S: GET /varz
    S-->>O: slow_consumers=0, slow_consumer_stats 全 0
    C->>S: CONNECT/SUB slow + PING，读取 PONG 后停止读取
    P->>S: 256 × 64KiB PUB slow
    S->>S: queueOutbound 对每个客户端检测 max_pending
    S->>S: slowConsumers++、scStats.clients++、标记 Pending Bytes
    O->>S: GET /varz
    S-->>O: slow_consumers=2, slow_consumer_stats={2,0,0,0}
    O->>S: GET /connz?state=closed&user=slow&subs=1&auth=1
    S-->>O: 两个关闭记录，reason=Slow Consumer (Pending Bytes)
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant O as 运维 /varz /connz
    participant P as 官方 async-nats 发布者
    participant S as nats-rs
    participant C as 两个慢读 TCP 客户端
    O->>S: GET /varz
    S-->>O: slow_consumers=0, slow_consumer_stats={0,0,0,0}
    C->>S: CONNECT/SUB slow + PING，读取 PONG 后停止读取
    P->>S: 256 × 64KiB PUB slow
    S->>S: ClientShared::send 检测 max_pending
    S->>S: mark_slow_consumer → slow_consumers++ 与 slow_consumer_clients++
    O->>S: GET /varz
    S-->>O: slow_consumers=2, slow_consumer_stats={2,0,0,0}
    O->>S: GET /connz?state=closed&user=slow&subs=1&auth=1
    S-->>O: 两个关闭记录与订阅快照
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成测试
  `slow_consumer_stats_by_type_match_reference_nats_server`。
- 配置 `max_payload: 65536`、`max_pending: 65536`，用户 `slow` 与 `pub`；
  启动两个 `socket2` 慢读客户端，接收缓冲 128 字节，分别以 `s71-slow-a`/
  `s71-slow-b` 连接后读取 INFO 与 CONNECT/SUB slow/PING 的 PONG，再停止读取。
  官方 async-nats 0.53 发布者向 `slow` 发送 256 条 64KiB 消息。
- 6 个 normalized events：初始 `/varz`（`slow_consumers=0`、
  `slow_consumer_stats={clients:0,routes:0,gateways:0,leafs:0}`）、publisher
  flush 成功、慢消费者 `/varz`（总数 2、clients 2、其他 0）、
  `/connz?state=closed&user=slow&subs=1&auth=1` 的两个关闭记录（按 name 排序，
  原因 `Slow Consumer (Pending Bytes)`、订阅快照、authorized_user）、慢客户端
  关闭后开放连接只保留 publisher、以及新客户端重连/flush 成功；候选与官方
  nats-server v2.15.4 Windows 进程逐事件一致。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s466-runtime`，无 WSL/Kiri；结果：Rust
  **466 passed / 0 failed**，lib **67**，WebSocket **37**，参考差分
  **313 passed / 0 failed，908 normalized events**，71 场景 / 355 图。证据在
  `artifacts/verification/v0.436.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.436.0`
  （4,235,264 字节）。

## 7. 边界

- 目前只实现 CLIENT 的慢消费者；`slow_consumer_stats.routes`、
  `gateways`、`leafs` 固定为 0，没有 route/gateway/leaf 连接类型的真实计数与
  差分。
- `slow_consumer_stats.clients` 与 `slow_consumers` 有独立 AtomicU64 计数，
  但每个现有递增路径保持同步；未实现 account 级 `stats.slowConsumers` 内部
  计数、`/varz` 之外的 `$SYS` 分类型事件统计或 ROUTER 只计一次的规则。
- S71 时未实现 `/varz.stalled_clients` 的真实 stall gate 统计、`NoFastProducerStall`、
  其他 listener 的慢消费者、account slow stats 或 `/accountz` 慢消费者字段；默认
  `/connz.stalls` 与 `/varz.stalled_clients` 统计后续由 S75 补齐，
  `NoFastProducerStall`、队列组/内部投递与其他 listener 仍未实现。
- 官方差分仅使用 Pending Bytes 路径产生两个 CLIENT 慢消费者；写截止时间路径的
  clients 计数由 S69/S70 测试与 lib 单测间接覆盖，未新增独立跨类型差分。
- 其余 P0（官方 filestore、集群/复制、JWT/operator/多账户、完整协议/配置/
  热重载等）仍未完成；**1.0 未达到，多语言矩阵、集中重构、性能 A/B 后置门禁
  不启动**。
