# S70 write_timeout 策略：default / close / retry

**范围**：v0.435.0。上游依据：`server/opts.go` 的顶层 `write_timeout` 只接受
`default`、`close`、`retry`，否则报错
`write_timeout must be 'default', 'close' or 'retry'`；`server/client.go` 的
`WriteTimeoutPolicy.String()` 对 close/retry 输出 `close`/`retry`，对 default
输出空串；CLIENT 在创建时将 default 解析为 close。`flushOutbound` 最多取
`nbMaxVectorSize = 1024` 个 outbound buffer 组成一批，在每批 `WriteTo` 前设置
`now + write_deadline` 的写截止时间。超时进入 `handleWriteTimeout`：按 server
和 account 统计慢消费者，CLIENT 每次写超时都增加 `scStats.clients`；当策略为
close 或本次 flush 的 `written == 0` 时以 `SlowConsumerWriteDeadline` 关闭，
否则 retry 设置 `isSlowConsumer` 并继续下一批，后续成功 flush 会清除该标志并
打印恢复日志。`/varz.write_timeout` 投影 `opts.WriteTimeout.String()`，default
因 `omitempty` 省略，close/retry 显示对应字符串。

候选实现：`WriteTimeoutPolicy::{Default, Close, Retry}` 与
`ServerConfig.write_timeout`（默认 Default）；配置解析严格匹配三个字符串，
错误文本与上游一致；`for_client()` 将 CLIENT 的 default 解析为 close；
`varz_name()` 使 `/varz.write_timeout` 仅在 close/retry 时输出。`write_loop`
一次最多收集 1024 条 outbound 消息组成批次，对整批执行
`tokio::time::timeout(write_deadline, ...)`。超时经过
`ClientShared::handle_write_timeout`：已有 pending/write-deadline 关闭标记时
保持关闭；retry 且已 CONNECT 且本批有写入进展时，每次超时都递增
`slow_consumers`，不设置关闭原因，并从 `pending_bytes` 扣除本批已写进展；
其余情况进入 `mark_slow_write_deadline`，其中预认证路径不增加计数。新增
lib 单测使用自定义 `AsyncWrite` 先写 1 字节再阻塞，确定性验证 retry 不关闭、
继续完成批次并清零 pending。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置 write_timeout"] --> B{"default / close / retry?"}
    B -- "非法" --> C["配置错误"]
    B -- "default" --> D["CLIENT 解析为 close"]
    B -- "close" --> E["写超时即关闭"]
    B -- "retry" --> F["有进展的超时保留连接并重试"]
    D --> G["慢读客户端阻塞 outbound 批次"]
    E --> G
    F --> G
    G --> H{"本批写入超过 write_deadline?"}
    H -- "否" --> I["完成批次并扣减 pending"]
    H -- "是" --> J{"策略与批次进展"}
    J -- "close 或零进展" --> K["记录 Slow Consumer (Write Deadline) 并关闭"]
    J -- "retry 且有进展" --> L["slow_consumers +1，继续剩余数据"]
    L --> G
    K --> M["/varz.write_timeout 与 /connz 关闭记录"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse write_timeout"] --> B{"字符串值"}
    B -- "default" --> C["WriteTimeoutPolicy::Default"]
    B -- "close" --> D["WriteTimeoutPolicy::Close"]
    B -- "retry" --> E["WriteTimeoutPolicy::Retry"]
    B -- "其他" --> F["Err: write_timeout must be 'default', 'close' or 'retry'"]
    C --> G["for_client: Default -> Close"]
    D --> H["writer 接收策略"]
    E --> H
    G --> H
    H --> I["收集最多 1024 条消息为一个批次"]
    I --> J["timeout(write_deadline, 整批写入)"]
    J -- "完成" --> K["扣减批次剩余 pending"]
    J -- "写错误" --> L["关闭连接"]
    J -- "超时" --> M{"已有关闭标记?"}
    M -- "是" --> L
    M -- "否" --> N{"retry 且已 CONNECT 且有进展?"}
    N -- "是" --> O["slow_consumers += 1；扣除已写进展；继续"]
    O --> J
    N -- "否" --> P["mark_slow_write_deadline；已 CONNECT 才计数"]
    P --> L
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["ServerConfig.write_timeout"] --> B["/varz.write_timeout（default 省略）"]
    A --> C["for_client"]
    C --> D["write_loop 批次策略"]
    E["sender queue"] --> F["批次最多 1024 条消息"]
    F --> D
    D --> G{"超时且有进展"}
    G -- "retry" --> H["slow_consumers Arc +1"]
    H --> I["/varz.slow_consumers"]
    G -- "retry" --> J["pending_bytes 扣除本批已写字节"]
    J --> K["/connz.pending_bytes"]
    G -- "close/零进展" --> L["ClosedReason::SlowConsumerWriteDeadline"]
    L --> M["ClosedClientRecord.reason"]
    D --> N["完整批次 pending_bytes 归零"]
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
    S->>S: flushOutbound 组成最多 1024 vector 的批次
    S->>C: SetWriteDeadline；writev 阻塞
    S->>S: 超时：handleWriteTimeout 统计 clients 慢消费者
    S->>S: retry 且 written>0 → isSlowConsumer=true，继续；零进展 → 关闭
    S->>S: 后续零进展批次触发 markConnAsClosed(SlowConsumerWriteDeadline)
    M->>S: GET /varz
    S-->>M: write_timeout="retry", write_deadline=100000000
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
    S->>S: write_loop 收集最多 1024 条消息为一个批次
    S->>C: timeout(write_deadline, 整批 write)
    S->>S: handle_write_timeout：retry 有进展则 slow_consumers+1 并继续
    S->>S: 零进展批次 → mark_slow_write_deadline 并关闭会话
    M->>S: GET /varz
    S-->>M: write_timeout="retry", write_deadline=100000000
    M->>S: GET /connz?state=closed&user=slow&subs=1&auth=1
    S-->>M: reason=Slow Consumer (Write Deadline), Subscriptions snapshot
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成测试 `write_timeout_retry_matches_reference_nats_server`。
- 配置 `max_payload: 65536`、`max_pending: 67108864`、`write_deadline: "100ms"`、
  `write_timeout: "retry"`，用户 `slow` 与 `pub`；`socket2` 慢读客户端接收缓冲
  128 字节，读取 INFO 与 CONNECT/SUB slow/PING 的 PONG 后停止读取。官方
  async-nats 0.53 发布者发送 256 条 64KiB 消息。
- 6 个 normalized events：初始 `/varz`（`write_deadline=100000000`、
  `write_timeout="retry"`、`slow_consumers=0`）、publisher flush 成功、
  `/varz` 中 slow_consumers 变为正、`/connz?state=closed&user=slow&subs=1&auth=1`
  （原因 `Slow Consumer (Write Deadline)`、name `s70-slow`、订阅 `["slow"]`）、
  慢客户端关闭后开放连接只保留 publisher、以及新客户端重连/flush 成功；候选与
  官方 nats-server v2.15.4 Windows 进程逐事件一致。
- 新增 lib 单测
  `server::tests::write_timeout_retry_keeps_client_open_after_batch_progress`：
  自定义 `AsyncWrite` 首个写入写 1 字节后阻塞直到写超时，验证 retry 递增
  `slow_consumers`、不设置关闭标记、放行后继续写完剩余 127 字节并将
  `pending_bytes` 清零。该确定性测试覆盖真实 socket 难以稳定复现的“有进展
  retry 保持连接”路径。
- 配置单测扩展覆盖默认 Default、`retry`、`close`、`default` 解析，以及非法
  字符串和布尔值的上游错误文本。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s465-runtime`，无 WSL/Kiri；结果：Rust
  **465 passed / 0 failed**，lib **67**，WebSocket **36**，参考差分
  **312 passed / 0 failed，902 normalized events**，70 场景 / 350 图。证据在
  `artifacts/verification/v0.435.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.435.0`
  （4,234,240 字节）。

## 7. 边界

- 只实现默认 CLIENT 连接的策略；未实现 `write_timeout` 对 route/leaf/gateway
  的每连接类型默认值（上游这些类型默认 retry）与对应慢消费者统计。
- 候选批次为 `write_loop` 启动时最多收集 1024 条已入队消息；上游
  `flushOutbound` 会在写线程运行期间把新到缓冲追加到下一批，批次边界和超时
  触发时机仍为近似。`handle_write_timeout` 已按批次进展决定 retry，但没有
  S70 时 upstream 的 `isSlowConsumer` 恢复日志/状态清理（S80 补齐）或 ROUTER 只计一次的规则。
- 关闭策略下本批已写但未完成写入的字节不从 `pending_bytes` 扣除；retry 策略下
  每次非关闭超时会扣除本批已写进展，关闭后余量保留为关闭快照，与上游
  `out.pb` 的扣除时点仍可能有细微时序差。
- 预认证、TLS 握手未完成、account slow stats、stall gate、`NoFastProducerStall`、
  订阅队列 stall/过期、WebSocket/route/leaf/gateway/MQTT 写超时仍未实现或未差分；
  其中默认 CLIENT plain psub stall gate 后续由 S75 补齐，`NoFastProducerStall`、
  队列组/内部投递等仍未实现。
- 官方差分使用 retry 配置验证 `/varz.write_timeout`、慢消费者计数与最终零进展
  关闭原因；“有进展保持连接”的路径由确定性 lib 单测覆盖，未宣称真实 socket
  上所有调度时序与 Go 完全一致。
- 其余 P0（官方 filestore、集群/复制、JWT/operator/多账户、完整协议/配置/
  热重载等）仍未完成；**1.0 未达到，多语言矩阵、集中重构、性能 A/B 后置门禁
  不启动**。
