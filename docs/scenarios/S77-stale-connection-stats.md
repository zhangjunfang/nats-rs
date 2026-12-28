# S77 Stale Connection 统计与 stale_connection_stats

**范围**：v0.442.0。上游依据：`server/client.go:markConnAsClosed` 在 reason 为
`StaleConnection` 时原子增加 `s.staleConnections`，并按连接 kind 增加
`staleStats.clients/routes/gateways/leafs`；`server/server.go` 的
`NumStaleConnections*` 读取这些计数。`processPingTimer` 在 outstanding PING 超过
`MaxPingsOut` 时发出 `Stale Connection` 并关闭连接。`server/monitor.go` 的
`Varz` 投影 `stale_connections` 总数和对象
`stale_connection_stats {clients, routes, gateways, leafs}`。候选已有 S8 的
keepalive/stale 关闭路径：首个心跳延迟为 `ping_interval` 与 2s 的较小值并加
0–20% 随机抖动，后续每个 PING/到期检查递增 outstanding，超过
`max_pings_out` 时设置 `stale_connection`、发送错误并关闭。本增量新增
`ServerShared.stale_connections` 与 `stale_connection_clients` 原子计数：
`finalize_closed_client` 在最终关闭原因为 `ClosedReason::StaleConnection` 时各加
1；`/varz` 输出真实 `stale_connections` 与
`stale_connection_stats {clients: 真实值, routes: 0, gateways: 0, leafs: 0}`。

| 上游 | nats-rs |
|---|---|
| `markConnAsClosed(StaleConnection)` 增加 `s.staleConnections` | `finalize_closed_client` 在 reason 为 `StaleConnection` 时增加 `stale_connections` |
| `staleStats.clients/routes/gateways/leafs` | `stale_connection_clients` 原子计数；routes/gateways/leafs 固定 0（当前仅 CLIENT） |
| `processPingTimer` 超过 `MaxPingsOut` 发出 Stale Connection | 既有 `keepalive_task` 的 `ping_out + 1 > max_pings_out` 路径 |
| `Varz.StaleConnections` / `Varz.StaleConnectionStats` | `/varz.stale_connections` 与 `/varz.stale_connection_stats` |
| `NumStaleConnections*` 观测接口 | 通过 `/varz` 投影被监测；未提供 Go API |

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置 ping_interval=100ms, ping_max=2"] --> B["慢/失联客户端完成 CONNECT 后停止 PONG"]
    B --> C["服务端到期发送 PING"]
    C --> D["outstanding 递增到超过 2"]
    D --> E["发送 Stale Connection 错误并关闭"]
    E --> F["finalize 以 StaleConnection 原因保存关闭记录"]
    F --> G["/varz.stale_connections 加 1"]
    F --> H["/varz.stale_connection_stats.clients 加 1"]
    G --> I["/connz?state=closed 显示 Stale Connection 原因"]
    H --> I
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["CONNECT 成功后启动 keepalive"] --> B["首个延迟 min(ping_interval, 2s) + 0..20% jitter"]
    B --> C["每次到期检查 last_in / outstanding"]
    C --> D{"outstanding + 1 > max_pings_out?"}
    D -- "否" --> E["发送 PING，outstanding++，继续等待"]
    E --> C
    D -- "是" --> F["stale_connection=true，发 Stale Connection，session 关闭"]
    F --> G["close_reason = StaleConnection"]
    G --> H{"finalize 时 reason==StaleConnection?"}
    H -- "是" --> I["stale_connections++，stale_connection_clients++"]
    H -- "否" --> J["不改变 stale 计数"]
    I --> K["/varz 投影 total 与 {clients,routes,gateways,leafs}"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["keepalive_task ping_out"] --> B["超过 max_pings_out"]
    B --> C["ClosedReason::StaleConnection"]
    C --> D["finalize_closed_client"]
    D --> E["ServerShared.stale_connections"]
    D --> F["ServerShared.stale_connection_clients"]
    E --> G["/varz.stale_connections"]
    F --> H["/varz.stale_connection_stats.clients"]
    I["routes/gateways/leafs"] --> J["固定 0"]
    H --> K["stale_connection_stats 对象"]
    J --> K
    D --> L["ClosedClientRecord.reason = Stale Connection"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 失联 CLIENT
    participant S as nats-server v2.15.4
    participant M as /varz 与 /connz
    C->>S: CONNECT s77-stale
    S->>C: PING
    S->>C: PING
    S->>C: PING（超出 maxPingsOut）
    S->>C: -ERR 'Stale Connection'
    S->>S: markConnAsClosed(StaleConnection)
    S->>S: s.staleConnections++，staleStats.clients++
    M->>S: GET /varz
    S-->>M: stale_connections=1，stale_connection_stats.clients=1，其他 0
    M->>S: GET /connz?state=closed&user=s77
    S-->>M: reason=Stale Connection
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 失联 CLIENT
    participant S as nats-rs
    participant M as /varz 与 /connz
    C->>S: CONNECT s77-stale
    S->>C: PING
    S->>C: PING
    S->>C: PING（ping_out + 1 > max_pings_out）
    S->>C: -ERR 'Stale Connection'
    S->>S: stale_connection=true，session 关闭
    S->>S: finalize_closed_client(StaleConnection)
    S->>S: stale_connections++，stale_connection_clients++
    M->>S: GET /varz
    S-->>M: stale_connections=1，stale_connection_stats.clients=1，其他 0
    M->>S: GET /connz?state=closed&user=s77
    S-->>M: reason=Stale Connection
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成 `stale_connection_stats_match_reference_nats_server`。
  配置 `ping_interval: "100ms"`、`ping_max: 2` 与 s77 用户；原始 TCP 客户端读取
  INFO、发送 CONNECT 后不再读取或回应 PING；服务端在第三次到期检查判定 stale，
  等待 `/connz?state=closed&user=s77&auth=1` 出现 `s77-stale` 记录。
- 2 个 normalized events 与官方 nats-server v2.15.4 Windows 进程一致：初始 `/varz`
  的 `stale_connections=0`、`stale_connection_stats={clients:0,routes:0,gateways:0,leafs:0}`；
  stale 关闭后 `/varz` 为 `stale_connections=1`、`stale_connection_stats.clients=1`
  且其他类型仍为 0，关闭 `/connz` 记录 `name=s77-stale`、`reason=Stale Connection`。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s476-runtime`，无 WSL/Kiri；结果：Rust
  **476 passed / 0 failed**，lib **71**，WebSocket **43**，参考差分
  **319 passed / 0 failed，925 normalized events**，77 场景 / 385 图。证据在
  `artifacts/verification/v0.442.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.442.0`
  （4,199,424 字节）。
- 托管 CI 原生 Windows `main` run 52252290107、标签 `v0.442.0` run
  52252299127 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 统计只覆盖已 CONNECT 的 CLIENT keepalive stale 路径；路由、gateway、leaf 连接类型
  尚未实现，因此其分类型计数固定 0。认证超时、读写错误和慢消费者关闭不会增加 stale
  计数。
- 候选在最终关闭时按 `ClosedReason::StaleConnection` 精确加一次；上游在
  `markConnAsClosed(StaleConnection)` 中按 kind 加计数，候选不复刻其可能的重复调用
  保护细节。`stale_connections` 总数与前缀 `clients` 计数一致。
- `/varz` 只在 HTTP 投影上验证；没有实现 Go `NumStaleConnections*` API 或
  `/events` 统计消息。`ping_interval` 首包随机抖动与后台调度使精确关闭时刻不是
  字节级比较范围，差分只验证关闭原因与最终计数。
- 其余慢消费者 P0（默认 queue-group 等待、account slow stats、日志恢复（S80 补齐）、其他
  listener）与 Connz 剩余字段未完成；**不是完整 nats-server v2.15.4 1:1，1.0
  未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
