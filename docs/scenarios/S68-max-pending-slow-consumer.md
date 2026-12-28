# S68 max_pending 与 slow consumer 检测

**范围**：v0.433.0。上游依据：`server/opts.go` 的 `max_pending`（默认
`MAX_PENDING_SIZE = 64 * 1024 * 1024`，配置 0 由 `setDefaults` 归一化）；
`server/server.go` 在 `max_payload > max_pending` 时返回
`max_payload (%v) cannot be higher than max_pending (%v)`；`server/client.go`
的 `queueOutbound` 把待写字节加入 `c.out.pb`，当 `c.out.pb > c.out.mp` 时先减去
当前消息长度、递增 server/account 的 slow consumer 计数并以
`SlowConsumerPendingBytes` 关闭连接；`saveClosedClient` 保存关闭原因
`Slow Consumer (Pending Bytes)`；`monitor.go` 投影 `/varz.max_pending`、
`/varz.slow_consumers` 与 `/connz.pending_bytes`。`write_deadline` 是另一条
`SlowConsumerWriteDeadline` 路径，本场景不实现，随后由 S69 的
[write_deadline 与 Slow Consumer (Write Deadline)](S69-write-deadline-slow-consumer.md)
补齐。

候选实现：`ServerConfig.max_pending: i64`（默认 64 MiB，配置 0 回落默认，
非法 `max_payload > max_pending` 在 `Server::start` 返回 `InvalidInput`）；
`ClientShared` 保存 `pending_bytes: AtomicU64`、`max_pending`、
`session_close: watch::Sender<bool>`、`slow_consumer: AtomicBool` 与
`slow_consumers: Arc<AtomicU64>`；`ClientShared::send` 在发送路径累加待写字节，
超过上限时回退当前块、标记 slow consumer、关闭会话并返回 false；
`write_loop` 成功写入后递减 `pending_bytes`。`ClosedReason::SlowConsumerPendingBytes`
映射到上游原因文本；`/varz.max_pending` 投影配置值，`/varz.slow_consumers`
投影已检测数；开放/关闭 `/connz` 的 `pending_bytes` 改为真实计数（关闭记录在
finalize 时快照）。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置 max_pending"] --> B["服务启动校验 max_payload <= max_pending"]
    B --> C["客户端订阅慢速消费者"]
    C --> D["发布者发送大量消息"]
    D --> E["服务器写入客户端 outbound 队列"]
    E --> F{"pending_bytes > max_pending?"}
    F -- "否" --> G["继续投递，writer 逐步清理"]
    F -- "是" --> H["回退当前消息块并标记 slow consumer"]
    H --> I["关闭慢客户端；/varz.slow_consumers +1"]
    I --> J["/connz?state=closed 记录 Slow Consumer (Pending Bytes)"]
    J --> K["发布者与其他客户端继续可用"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse config max_pending"] --> B{"值为 0?"}
    B -- "是" --> C["使用 64 MiB"]
    B -- "否" --> D["使用配置值"]
    C --> E["Server::start max_payload > max_pending?"]
    D --> E
    E -- "是" --> F["InvalidInput: cannot be higher than max_pending"]
    E -- "否" --> G["ClientShared::send"]
    G --> H["pending_bytes += len(data)"]
    H --> I{"slow_consumer 已设置?"}
    I -- "是" --> J["返回 false，不再排队"]
    I -- "否" --> K{"pending > max_pending?"}
    K -- "是" --> L["pending -= len(data)"]
    L --> M["slow_consumers += 1（仅一次）"]
    M --> N["session_close.send(true)"]
    N --> J
    K -- "否" --> O["tx.send(data)"]
    O --> P["writer.write_all"]
    P --> Q["pending_bytes -= len(data)"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["ServerConfig.max_pending"] --> B["/varz.max_pending"]
    A --> C["ClientShared.max_pending"]
    D["ClientShared.send(data)"] --> E["pending_bytes AtomicU64"]
    E --> F{"> max_pending"}
    F -- "是" --> G["slow_consumer=true"]
    G --> H["slow_consumers Arc<AtomicU64>"]
    H --> I["/varz.slow_consumers"]
    G --> J["session_close watch"]
    J --> K["run_client_session 退出"]
    K --> L["ClosedReason::SlowConsumerPendingBytes"]
    L --> M["ClosedClientRecord.reason / pending_bytes"]
    E --> N["connz_open_entry/connz_closed_entry pending_bytes"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant P as 官方 async-nats 发布者
    participant S as nats-server v2.15.4
    participant C as 慢读 TCP 客户端
    participant M as /varz /connz
    C->>S: CONNECT/SUB slow + PING，读取 PONG 后停止读取
    P->>S: 256 × 64KiB PUB slow
    S->>S: queueOutbound 累加 out.pb
    S->>C: 写队列积压，socket 发送阻塞
    S->>S: out.pb > MaxPending → markConnAsClosed(SlowConsumerPendingBytes)
    S-->>P: 继续处理 publisher
    M->>S: GET /varz
    S-->>M: max_pending=65536, slow_consumers=1
    M->>S: GET /connz?state=closed&user=slow&subs=1&auth=1
    S-->>M: reason=Slow Consumer (Pending Bytes), subscriptions_list=[slow]
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant P as 官方 async-nats 发布者
    participant S as nats-rs
    participant C as 慢读 TCP 客户端
    participant M as /varz /connz
    C->>S: CONNECT/SUB slow + PING，读取 PONG 后停止读取
    P->>S: 256 × 64KiB PUB slow
    S->>S: ClientShared::send → pending_bytes += len
    S->>C: writer 阻塞在 write_all
    S->>S: pending > max_pending → 回退当前块/slow_consumer=true/session_close
    S->>S: slow_consumers Arc +1；session 退出并 finalize
    M->>S: GET /varz
    S-->>M: max_pending=65536, slow_consumers=1
    M->>S: GET /connz?state=closed&user=slow&subs=1&auth=1
    S-->>M: reason=Slow Consumer (Pending Bytes), Subscriptions snapshot
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成测试
  `max_pending_and_slow_consumer_match_reference_nats_server`。
- 配置 `max_payload: 65536`、`max_pending: 65536`，用户 `slow` 与 `pub`。
- 慢客户端使用受控原始 TCP 连接：`socket2` 将接收缓冲设为 128 字节，读取 INFO
  与 CONNECT/SUB slow/PING 的 PONG 后停止读取；发布者使用官方 async-nats 0.53
  发布 256 条 64KiB 消息。`socket2` 仅作为测试 dev-dependency。
- 6 个 normalized events：初始 `/varz`（`max_pending=65536`、
  `slow_consumers=0`）、publisher flush 成功、slow consumer `/varz`
  （`slow_consumers=1`）、`/connz?state=closed&user=slow&subs=1&auth=1`
  （原因 `Slow Consumer (Pending Bytes)`、name `s68-slow`、
  `authorized_user=slow`、订阅列表 `["slow"]`）、慢客户端关闭后开放连接只保留
  publisher、以及重新连接/flush 成功；候选与官方逐事件一致。
- 候选还断言 `max_payload > max_pending` 时 `Server::start` 返回
  `InvalidInput` 与 `cannot be higher than max_pending` 文案。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s462-runtime`，无 WSL/Kiri；结果：Rust
  **462 passed / 0 failed**，lib **66**，WebSocket **34**，参考差分
  **310 passed / 0 failed，890 normalized events**，68 场景 / 340 图。证据在
  `artifacts/verification/v0.433.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52197833288、标签 `v0.433.0` run
  52197842067 均 completed successfully；本机 release 构建 `nats-rs 0.433.0`
  （4,226,560 字节）。

## 7. 边界

- 只实现 `max_pending` 的 `Slow Consumer (Pending Bytes)` 路径；当时未实现
  `write_deadline` 配置、write timeout 触发的
  `Slow Consumer (Write Deadline)`、S68 时 write-loop 恢复日志未实现（S80 补齐）或 writable deadline；
  write_deadline 路径随后由
  [S69](S69-write-deadline-slow-consumer.md) 补齐，本轮 S68 差分仍只覆盖
  Pending Bytes。
- `slow_consumers` 只投影为 server 总数；未实现 account 级 slow consumer 统计、
  `/accountz` 的 slow_consumers；`/varz.slow_consumer_stats` 分类型统计随后由
  [S71](S71-slow-consumer-stats.md) 补齐。
- S68 时未实现 upstream 的 stall gate（>75% max pending）、`NoFastProducerStall`、
  route/leaf/gateway 的慢消费者计数、订阅队列 stall/过期处理；默认 CLIENT plain
  psub stall gate 后续由 S75 补齐，`NoFastProducerStall`、队列组/内部投递与
  route/leaf/gateway 计数仍未实现。
- `pending_bytes` 按候选 outbound channel 中尚未写完成的字节计数；关闭快照在
  finalize 时读取，可能与 Go 的 `out.pb` 在内核缓冲/分片写入时存在时序差异。
- 本轮只对普通客户端做官方差分；WebSocket/route/leaf/gateway/MQTT 的慢消费者
  路径未覆盖。其余 P0（官方 filestore、集群/复制、JWT/operator/多账户、完整
  协议/配置/热重载等）仍未完成；**1.0 未达到，多语言矩阵、集中重构、性能 A/B
  后置门禁不启动**。
