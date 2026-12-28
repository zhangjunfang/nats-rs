# S80 慢消费者通知与重试恢复日志

**范围**：v0.445.0。上游依据：`server/client.go:handleWriteTimeout` 在首次写超时
记 `Slow Consumer Detected: WriteDeadline of %v exceeded with %d chunks of %d total
bytes.`，已处于 `isSlowConsumer` 时改记 `Slow Consumer State: ...`；`write_timeout`
为 retry 且本次有写入进展时不关闭并置位 `isSlowConsumer`，write_timeout 为 close 或
零进展时关闭。`flushOutbound` 在后续一次未发生写超时的 flush 完成时，若
`isSlowConsumer` 置位则记 `Slow Consumer Recovered: Flush took %.3fs with %d chunks
of %d total bytes.` 并清除该状态。`queueOutbound` 超过 max_pending 时记
`Slow Consumer Detected: MaxPending of %d Exceeded`。未 CONNECT 的写超时按上游
`TLSHandshakeError`/预认证路径关闭但不打印慢消费者通知、不增加慢消费者计数。
nats-rs 增加 `ClientShared.slow_consumer_retrying` 原子状态：retry 且有进展时置位，
后续完整写入批次后清除并打印恢复通知；`handle_write_timeout` 接收 write_deadline、
chunks 和 attempted，按 Detected/State 选择通知；Pending Bytes 关闭路径打印
MaxPending 通知。通知正文与 Go 格式对齐，nats-rs 沿用自身的 `[INF]` 日志前缀，
官方为 `[pid] date [INF]`；差分时双方都从 `Slow Consumer` 子串起归一化比较。

| 上游 | nats-rs |
|---|---|
| `handleWriteTimeout` 的 `isSlowConsumer`、scState `Detected`/`State` | `ClientShared.slow_consumer_retrying`；`handle_write_timeout` 的 `already_slow` 与 `slow_consumer_timeout_notice` |
| retry 且 written>0 保持连接并置位；close 或 written==0 关闭 | 同一判定：只有 Retry、已 CONNECT 且有进展时返回 true；其他进入 close 路径 |
| `flushOutbound` 成功且 isSlowConsumer 时打印 Recovered 并清除 | `write_loop` 完整批次结束后 `slow_consumer_retrying.swap(false)`，打印 `slow_consumer_recovered_notice` |
| `queueOutbound` 超 `out.mp` 时打印 MaxPending 通知 | `ClientShared::mark_slow_consumer` 打印 `slow_consumer_max_pending_notice(self.max_pending)` |
| 预认证/TLS 握手写超时不计数、不打印慢消费者通知 | `connect_received=false` 时仅标记写截止关闭，不计数、不打印通知 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["客户端停止读取，outbound 增长"] --> B{"pending 超过 max_pending?"}
    B -- "是" --> C["打印 Slow Consumer Detected: MaxPending of N Exceeded"]
    C --> D["slow_consumers 与慢消费者 clients 各加 1，关闭连接"]
    B -- "否" --> E["写批次在 write_deadline 内部分写入"]
    E --> F{"write_timeout 策略"}
    F -- "retry 且有进展" --> G["打印 Detected/State WriteDeadline 通知，保持连接"]
    G --> H["后续写批次完成"]
    H --> I["打印 Slow Consumer Recovered，清除 isSlowConsumer 状态"]
    F -- "close 或零进展" --> J["打印 Detected/State WriteDeadline 通知并关闭"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["write_loop 记录 flush_start，读取批次"] --> B["按 write_deadline 尝试写入"]
    B --> C{"超时?"}
    C -- "否" --> D["完成批次、扣减 pending"]
    C -- "是" --> E["计算 wrote_any、chunks、attempted"]
    E --> F["ClientShared.handle_write_timeout"]
    F --> G{"Retry 且 connect_received 且 wrote_any?"}
    G -- "是" --> H["slow_consumers/clients 各加 1；swap slow_consumer_retrying"]
    H --> I{"之前已置位?"}
    I -- "否" --> J["打印 Detected: WriteDeadline ..."]
    I -- "是" --> K["打印 State: WriteDeadline ..."]
    J --> L["返回 true，继续重试"]
    K --> L
    G -- "否" --> M["标记 slow_write_deadline"]
    M --> N{"connect_received?"}
    N -- "是" --> O["计数并打印 Detected/State 后关闭"]
    N -- "否" --> P["预认证关闭，不计数不打印"]
    D --> Q{"slow_consumer_retrying 置位?"}
    Q -- "是" --> R["swap false，打印 Recovered: Flush took ...s"]
    Q -- "否" --> S["静默完成"]
    L --> B
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["write_loop flush_start / batch_total / batch.len"] --> B{"超时?"}
    B -- "是" --> C["handle_write_timeout(policy, wrote_any, deadline, chunks, attempted)"]
    C --> D["slow_consumer_timeout_notice(already_slow, ...)"]
    D --> E["stderr: [INF] Slow Consumer Detected|State ..."]
    C --> F["slow_consumers / slow_consumer_clients 原子计数"]
    C --> G["slow_consumer_retrying AtomicBool"]
    B -- "成功批次" --> H["slow_consumer_retrying.swap(false)"]
    H --> I["slow_consumer_recovered_notice(elapsed, chunks, attempted)"]
    I --> J["stderr: [INF] Slow Consumer Recovered ..."]
    K["send: pending > max_pending"] --> L["slow_consumer_max_pending_notice(max_pending)"]
    L --> M["stderr: [INF] Slow Consumer Detected: MaxPending ..."]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant Q as 慢客户端
    participant S as nats-server v2.15.4
    participant P as 日志(stderr)
    participant M as /varz 与 /connz
    Q->>S: SUB slow 后停止读取
    S->>S: queueOutbound 使 pending 超过 max_pending
    S->>P: [INF] Slow Consumer Detected: MaxPending of 65536 Exceeded
    S->>S: slowConsumers++ / scStats.clients++ / markConnAsClosed(SlowConsumerPendingBytes)
    M->>S: GET /varz 与 /connz?state=closed
    S-->>M: slow_consumers=1、stats.clients=1、关闭记录 reason=Slow Consumer (Pending Bytes)
    Note over S,P: retry 写超时路径：首次 Detected，后续 State；成功 flush 后 Recovered 并清 isSlowConsumer
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant Q as 慢客户端
    participant S as nats-rs
    participant P as 日志(stderr)
    participant M as /varz 与 /connz
    Q->>S: SUB slow 后停止读取
    S->>S: send 使 pending 超过 max_pending
    S->>P: [INF] Slow Consumer Detected: MaxPending of 65536 Exceeded
    S->>S: mark_slow_consumer：slow_consumers/clients 加 1，关闭 session
    M->>S: GET /varz 与 /connz?state=closed
    S-->>M: slow_consumers=1、stats.clients=1、关闭记录 reason=Slow Consumer (Pending Bytes)
    Note over S,P: 超时重试：handle_write_timeout 按 already_slow 打印 Detected/State；write_loop 完整批次后打印 Recovered 并清除 slow_consumer_retrying
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成
  `slow_consumer_pending_notice_matches_reference_nats_server`。配置
  `max_payload=max_pending=65536`、用户 slow/pub，官方 `async-nats` 发布者发送
  256×64KiB，socket2 慢客户端接收缓冲 128 且读 PONG 后停止读取；分别启动官方
  nats-server v2.15.4 与 nats-rs 候选进程，重定向 stderr 后触发 Pending Bytes 关闭。
- **3 个 normalized events** 与官方进程一致：
  1. `slow_consumer_varz`：`slow_consumers=1`，`slow_consumer_stats` 为
     clients=1、routes/gateways/leafs=0；
  2. `closed_slow_record`：name=`s80-slow`、reason=`Slow Consumer (Pending
     Bytes)`、subscriptions=1；
  3. `slow_consumer_notices`：双方均只出现
     `Slow Consumer Detected: MaxPending of 65536 Exceeded`。
- 日志归一化：官方 stderr 行带 `[pid] date [INF]` 前缀，候选带 `[INF]` 前缀；双方
  都截取 `Slow Consumer` 起的正文后比较。WriteDeadline 的 `Detected`/`State` 与
  `Recovered` 正文由既有确定性 lib 重试单测直接断言：`write_loop` 的自定义 writer
  先写 1 字节后阻塞，触发 retry 时 `slow_consumer_retrying=true` 且计数增加，放行后
  批次完整写入、状态清除并打印 Recovered。S70 的官方进程差分继续覆盖 retry 的连接
  保持与关闭行为；本增量未对 WriteDeadline/Recovered 日志做官方进程逐行差分。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s80-runtime`，无 WSL/Kiri；结果：Rust
  **479 passed / 0 failed**，lib **71**，WebSocket **46**，参考差分
  **322 passed / 0 failed，940 normalized events**，80 场景 / 400 图。证据在
  `artifacts/verification/v0.445.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.445.0`
  （4,209,152 字节）。
- 托管 CI 原生 Windows `main` run 52276405555、标签 `v0.445.0` run
  52276385311 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 官方日志正文已对齐 MaxPending 的 Detected 路径；WriteDeadline Detected/State 与
  Recovered 仅由确定性单测验证格式和状态，不与官方进程比较具体耗时、chunks、
  attempted 字节数或日志前缀/时间戳。
- `slow_consumer_retrying` 只服务通知状态与 State/Recovered 选择；CLIENT 仍不因
  `isSlowConsumer` 关闭，关闭仅由 close/零进展或 pending/write deadline 路径触发。
- account slow stats（`acc.stats.slowConsumers`）与 routes/gateways/leafs 连接类型
  统计未实现；只区分 CLIENT 路径。TLS 握手超时短路、route/leaf/gateway 默认 retry、
  其他 listener 写超时未实现。
- 关闭记录 `pending_bytes` 的既有差异未在本增量修复；本增量不把它纳入官方差分。
  其余 Connz/TLS 缺口与 P0 未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
