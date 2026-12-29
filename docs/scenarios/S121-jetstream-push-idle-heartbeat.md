# S121 JetStream push consumer idle heartbeat

**范围**：v0.484.0。上游依据：`server/consumer.go` 的
`hbTimer`、`sendIdleHeartbeat`、push 交付循环中的 heartbeat timer
重置，以及 `ConsumerConfig.Heartbeat`（JSON `idle_heartbeat`）语义。

## 上游行为

- push consumer 配置非零 `heartbeat`/`idle_heartbeat` 时，交付循环维护
  一个 heartbeat 定时器；每次实际投递后重置该定时器。
- 定时器到期且消费者处于 active（有 deliver subject 订阅兴趣）时，
  服务器向 deliver subject 发布空 payload 的 HMSG：
  `NATS/1.0 100 Idle Heartbeat`，并带
  `Nats-Last-Consumer: <delivered consumer seq>` 与
  `Nats-Last-Stream: <delivered stream seq>`；
  heartbeat 消息没有 reply subject。
- 尚未投递任何消息时，Last-Consumer/Last-Stream 为 0；投递并 ACK 一条
  消息后，下一次 heartbeat 报告对应的 delivered consumer/stream 序号
  （例如 1/1）。
- heartbeat 的 `Nats-Consumer-Stalled` 头仅在 flow control 阻塞时出现；
  本轮未实现 flow control，未覆盖该头。
- 该 heartbeat 与 pull 请求体中的 `idle_heartbeat` 不同：后者是每个
  pull 请求的超时/心跳语义；本轮只实现/验证 push consumer 配置心跳。

| 上游 | nats-rs |
|---|---|
| push consumer idle heartbeat 定时器 | `JsConsumer.next_push_heartbeat: Option<Instant>`；在创建时按 `idle_heartbeat` 设置；每次实际 push 投递后重置 |
| 定时发送空闲心跳 | 维护 ticker 调用 `js_push_heartbeats`；仅对存在 delivery subject 且当前有订阅兴趣的 push consumer 发送 |
| 心跳头 | `NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: {delivered_consumer_seq}\r\nNats-Last-Stream: {delivered_stream_seq}\r\n\r\n`；无 reply、空 payload |
| 每实际投递重置 | `js_push_deliver` 在 `deliveries` 非空后设置 `next_push_heartbeat = now + idle_heartbeat` |

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 S121 stream，订阅 s121deliver"] --> B["创建 push consumer P1：filter s121.in、idle_heartbeat=250ms"]
    B --> C["等待首次空闲心跳：status 100，Last-Consumer 0 / Last-Stream 0"]
    C --> D["JetStream publish one(seq1)"]
    D --> E["收到 delivery one(seq1)，ACK → ack floor 1/1"]
    E --> F["等待下一次空闲心跳：Last-Consumer 1 / Last-Stream 1"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["消费者创建"] --> B{"deliver_subject 存在且 idle_heartbeat 非零?"}
    B -- "是" --> C["next_push_heartbeat = now + idle_heartbeat"]
    B -- "否" --> D["next_push_heartbeat = None"]
    E["维护 ticker"] --> F{"heartbeat 到期?"}
    F -- "否" --> E
    F -- "是" --> G["重设 next = now + idle_heartbeat"]
    G --> H{"deliver subject 有订阅兴趣?"}
    H -- "否" --> E
    H -- "是" --> I["发送 NATS/1.0 100 Idle Heartbeat + Last-Consumer/Last-Stream"]
    J["push 实际投递"] --> K{"deliveries 非空?"}
    K -- "是" --> L["next_push_heartbeat = now + idle_heartbeat"]
    K -- "否" --> M["保持原定时器"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["async-nats push Config.idle_heartbeat=250ms"] --> B["API JSON config.idle_heartbeat（纳秒）"]
    B --> C["JsConsumer.config / next_push_heartbeat"]
    D["维护 ticker"] --> E["js_push_heartbeats"]
    C --> E
    F["consumer.delivered_consumer_seq / delivered_stream_seq"] --> E
    E --> G["HMSG: NATS/1.0 100 Idle Heartbeat\r\nNats-Last-Consumer: n\r\nNats-Last-Stream: s"]
    G --> H["deliver_subject 的官方 async-nats 订阅者"]
    I["js_push_deliver 实际投递"] --> C
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant H as push heartbeat timer
    C->>N: REQUEST CONSUMER.CREATE（push, idle_heartbeat=250ms）
    N-->>C: consumer_info_response
    Note over H: 250ms 无投递
    H-->>C: MSG s121deliver NATS/1.0 100 Idle Heartbeat<br/>Nats-Last-Consumer: 0<br/>Nats-Last-Stream: 0
    C->>N: PUB s121.in（one, seq1）
    N-->>C: MSG s121deliver one（ACK reply, seq1）
    Note over H: 实际投递后重置定时器
    C->>N: PUB ACK one
    N->>N: ack floor 1/1
    Note over H: 250ms 无投递
    H-->>C: MSG s121deliver NATS/1.0 100 Idle Heartbeat<br/>Nats-Last-Consumer: 1<br/>Nats-Last-Stream: 1
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant P as create_consumer
    participant M as js_push_maintenance_loop
    participant H as js_push_heartbeats
    participant D as js_push_deliver
    C->>P: push consumer（idle_heartbeat=250ms）
    P->>P: next_push_heartbeat = now + 250ms
    loop 10ms ticker
        M->>H: 扫描 push consumer
        H->>H: due 且存在 deliver subject 兴趣
        H-->>C: HMSG 100 Idle Heartbeat（last 0/0）
    end
    C->>D: PUB s121.in one
    D-->>C: MSG s121deliver one + ACK reply
    D->>D: 实际投递后 next_push_heartbeat = now + 250ms
    C->>D: PUB ACK one
    M->>H: 下一轮 ticker
    H-->>C: HMSG 100 Idle Heartbeat（last 1/1）
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`push_idle_heartbeat_matches_reference_nats_server`：

- 候选与官方 v2.15.4 各启动 JetStream memory server；
- 官方 async-nats 0.53.0 创建 `S121` stream（subjects `s121.>`），
  订阅 core 主题 `s121deliver`，再创建 push consumer `P1`
  （filter `s121.in`、explicit ACK、`idle_heartbeat=250ms`）；
- 3 秒窗口内收到首条消息：subject `s121deliver`、payload 空、
  `has_reply=false`、`Nats-Last-Consumer=0`、`Nats-Last-Stream=0`；
- 发布 `one`（seq1），收到 delivery `one`（stream seq1、
  `has_reply=true`），ACK 后 consumer info ack floor 1/1；
- 继续读取 s121deliver，直到收到 status 100 且 Last-Stream=1 的
  heartbeat：payload 空、`has_reply=false`、Last-Consumer=1、
  Last-Stream=1；
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52589130329、标签 `v0.484.0` run 52589140960 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅实现/验证 push consumer 配置 `idle_heartbeat` 的基础心跳：创建后
  首次心跳、实际投递后重置、ACK 后下一次心跳报告 1/1。
- 未实现/未覆盖 flow control：`$JS.FC.*`、`Nats-Consumer-Stalled` 头、
  flow control 窗口与 ACK 响应、FC v2 feature flag 的 FC 半边。
- 未覆盖 pull 请求 `idle_heartbeat` 的更多交互（既有 S109/S115 等实现
  已单独验证）、missed heartbeat/重连、暂停/priority/rate limit 与心跳
  交互、多消息批量心跳、consumer 删除/reset 后的定时器细节。
- 仅单账户 memory stream、单个 push consumer；未覆盖 file store、
  集群/leaf/gateway、API 412、多账户/tier、mirror/source、域切换、
  动态重载、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
