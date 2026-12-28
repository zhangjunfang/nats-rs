# S69 write_deadline 与 Slow Consumer (Write Deadline)

**范围**：v0.434.0。上游依据：`server/opts.go` 的 `write_deadline` 通过
`parseDuration` 解析（字符串走 `time.ParseDuration`，旧式整数按秒解释），
`setDefaults` 把 0 归一化为 `DEFAULT_FLUSH_DEADLINE = 10s`；
`server/client.go` 把 `opts.WriteDeadline` 快照到客户端 `out.wdl`，
`flushOutbound` 在每一批 socket 写入前设置 `now + wdl` 的写截止时间。写超时进入
`handleWriteTimeout`：TLS 握手未完成的连接按 TLS 握手失败处理且不报告慢消费者；
尚未收到 CONNECT 的预认证连接记录 `SlowConsumerWriteDeadline` 但不增加
`slow_consumers`；其余路径按 server/account 统计慢消费者，CLIENT 默认策略
`WriteTimeoutPolicyClose` 会关闭连接。`monitor.go` 把原因投影为
`Slow Consumer (Write Deadline)`，`/varz.write_deadline` 投影纳秒值。

候选实现：`ServerConfig.write_deadline: Duration`（默认 10s；字符串持续时间、
旧式整数秒与非负浮点秒均支持，负数拒绝；配置 0 与程序化 `Server::start` 的 0 都归一化为
10s）；`ClientShared.slow_write_deadline` 区分写超时原因，
`mark_slow_write_deadline` 在已 CONNECT 且尚未标记慢消费者时递增共享
`slow_consumers`，然后通过 `session_close` 唤醒会话退出；`write_loop` 对每条
outbound 消息执行 `tokio::time::timeout(write_deadline, write_all)`，超时只通过
`Weak<ClientShared>` 标记，不形成强引用环，并且不把未写完的消息从
`pending_bytes` 中扣除。`ClosedReason::SlowConsumerWriteDeadline` 映射到上游
原因文本，`/varz.write_deadline` 投影配置的纳秒值。该实现只覆盖 CLIENT 默认的
关闭策略；`write_timeout` 策略与最多 1024 条消息的批次写超时随后由
[S70](S70-write-timeout-policy.md) 补齐。S69 仍不实现预认证 TLS 握手失败的特殊短路。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置 write_deadline"] --> B["服务启动把 0 归一化为 10s"]
    B --> C["客户端 CONNECT 并订阅 slow"]
    C --> D["客户端停止读取 socket"]
    D --> E["发布者发送 256 × 64KiB 消息"]
    E --> F["服务器 outbound writer 阻塞在 socket 写入"]
    F --> G{"单次写入超过 write_deadline?"}
    G -- "否" --> H["写入成功，pending_bytes 递减"]
    G -- "是" --> I["记录 Slow Consumer (Write Deadline)"]
    I --> J["已 CONNECT 则 slow_consumers +1，并关闭连接"]
    J --> K["/varz 与 /connz 投影计数与关闭原因"]
    K --> L["发布者、其他客户端和后续重连继续可用"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse config write_deadline"] --> B{"字符串或整数秒?"}
    B -- "非法" --> C["配置错误"]
    B -- "合法" --> D{"值为 0?"}
    D -- "是" --> E["使用 10s"]
    D -- "否" --> F["使用配置持续时间"]
    E --> G["Server::start 再次归一化程序化 0"]
    F --> G
    G --> H["writer 接收 outbound 消息"]
    H --> I["tokio::time::timeout(write_deadline, write_all)"]
    I -- "成功" --> J["pending_bytes -= len；继续下一条"]
    I -- "写错误" --> K["writer 退出，连接按写错误路径收尾"]
    I -- "超时" --> L["Weak::upgrade → mark_slow_write_deadline"]
    L --> M{"connect_received?"}
    M -- "否" --> N["只设置原因和 session_close，不增加 slow_consumers"]
    M -- "是" --> O{"slow_consumer 已设置?"}
    O -- "是" --> P["不重复计数"]
    O -- "否" --> Q["slow_consumer=true；slow_consumers += 1"]
    N --> R["session_close.send(true)"]
    P --> R
    Q --> R
    R --> S["read loop 退出并以 SlowConsumerWriteDeadline finalize"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["ServerConfig.write_deadline"] --> B["/varz.write_deadline (ns)"]
    A --> C["run_client_session → writer 参数"]
    D["发布者消息"] --> E["ClientShared::send → tx / pending_bytes"]
    E --> F["write_loop 单条消息 timeout"]
    F -- "超时" --> G["ClientShared.slow_write_deadline = true"]
    G --> H["session_close watch"]
    G --> I["已 CONNECT 时 slow_consumers Arc +1"]
    I --> J["/varz.slow_consumers"]
    H --> K["run_client_session 退出"]
    K --> L["ClosedReason::SlowConsumerWriteDeadline"]
    L --> M["ClosedClientRecord.reason"]
    E --> N["未写完时 pending_bytes 保留"]
    N --> O["/connz.pending_bytes（关闭快照）"]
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
    S->>S: queueOutbound 排队，flushOutbound 设置写截止时间
    S->>C: socket 写阻塞，超过 100ms write_deadline
    S->>S: handleWriteTimeout → slowConsumers++，markConnAsClosed(SlowConsumerWriteDeadline)
    S-->>P: 继续处理 publisher
    M->>S: GET /varz
    S-->>M: write_deadline=100000000, slow_consumers=1
    M->>S: GET /connz?state=closed&user=slow&subs=1&auth=1
    S-->>M: reason=Slow Consumer (Write Deadline), subscriptions_list=[slow]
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
    S->>S: ClientShared::send → pending_bytes，写入 outbound channel
    S->>C: write_loop 的 write_all 阻塞，timeout(100ms) 到期
    S->>S: Weak upgrade → slow_write_deadline=true + slow_consumers +1 + session_close
    S->>S: read loop 退出并以 SlowConsumerWriteDeadline finalize
    M->>S: GET /varz
    S-->>M: write_deadline=100000000, slow_consumers=1
    M->>S: GET /connz?state=closed&user=slow&subs=1&auth=1
    S-->>M: reason=Slow Consumer (Write Deadline), Subscriptions snapshot
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成测试
  `write_deadline_and_slow_consumer_write_deadline_match_reference_nats_server`。
- 配置 `max_payload: 65536`、`max_pending: 67108864`、
  `write_deadline: "100ms"`，用户 `slow` 与 `pub`；慢客户端使用 `socket2` 将
  接收缓冲设为 128 字节，读取 INFO 与 CONNECT/SUB slow/PING 的 PONG 后停止读取。
  发布者使用官方 async-nats 0.53 发布 256 条 64KiB 消息；排队总量 16MiB 低于
  `max_pending`，确保由 100ms 写截止时间而非 pending 上限触发关闭。
- 6 个 normalized events：初始 `/varz`（`write_deadline=100000000`、
  `max_pending=67108864`、`slow_consumers=0`）、publisher flush 成功、slow
  consumer `/varz`（`write_deadline=100000000`、`slow_consumers=1`）、
  `/connz?state=closed&user=slow&subs=1&auth=1`（原因
  `Slow Consumer (Write Deadline)`、name `s69-slow`、`authorized_user=slow`、
  订阅列表 `["slow"]`）、慢客户端关闭后开放连接只保留 publisher、以及重新连接
  后 flush 成功；候选与官方 nats-server v2.15.4 Windows 进程逐事件一致。
- 候选另验证程序化 `write_deadline = Duration::ZERO` 在 `Server::start` 归一化
  为 10s，`/varz.write_deadline` 返回 `10000000000`；配置单测扩展覆盖默认 10s、
  250ms 字符串、整数秒、配置 0 归一化，以及非法字符串、负数和错误类型的拒绝。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s463-runtime`，无 WSL/Kiri；结果：Rust
  **463 passed / 0 failed**，lib **66**，WebSocket **35**，参考差分
  **311 passed / 0 failed，896 normalized events**，69 场景 / 345 图。证据在
  `artifacts/verification/v0.434.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.434.0`
  （4,229,632 字节）。
- 托管CI：原生 Windows `main` run 52200661650、标签 `v0.434.0` run
  52200669915 均 completed successfully（未使用 WSL/Kiri）。

## 7. 边界

- 只实现默认 CLIENT 写超时关闭路径；`write_timeout` 的 close/retry、批次写超时
  与 retry 有进展保持连接随后由 [S70](S70-write-timeout-policy.md) 补齐；S69 的
  官方差分仍只覆盖默认 close。route/leaf/gateway 的连接类型策略、
  S69 时 `isSlowConsumer` 恢复日志（S80 补齐）、压缩/统计日志或 writable deadline 恢复仍未实现。
- 预认证写超时已设置专用关闭原因且不增加 `slow_consumers`，但 TLS 握手未完成先
  于写截止时间时仍沿用候选现有 TLS 超时/握手路径，不宣称已实现 upstream 的
  `handleWriteTimeout` TLS 短路或对应日志。
- `slow_consumers` 只投影为 server 总数；未实现 account slow stats、
  `/accountz.slow_consumers`；`/varz.slow_consumer_stats` 分类型计数由
  [S71](S71-slow-consumer-stats.md) 补齐。
- 写超时关闭后未写完消息仍保留在 `pending_bytes` 中作为关闭快照；候选按单条
  消息设置超时，而上游按每个最多 1024 个 vector 的批次设置超时，因此多消息
  批处理、部分写和统计时序存在已知差异。
- S69 时未实现 stall gate、`NoFastProducerStall`、订阅队列 stall/过期处理；默认
  CLIENT plain psub stall gate 后续由 S75 补齐，也未对
  WebSocket/route/leaf/gateway/MQTT 的写超时路径做官方差分。
- 其余 P0（官方 filestore、集群/复制、JWT/operator/多账户、完整协议/配置/
  热重载等）仍未完成；**1.0 未达到，多语言矩阵、集中重构、性能 A/B 后置门禁
  不启动**。
