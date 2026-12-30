# S132 JetStream ConsumerConfig backoff 调度、AckWait 归一化与校验

**范围**：v0.495.0。上游依据：`server/consumer.go` 的
`setConsumerConfigDefaults`：非空 `BackOff` 时 `AckWait = BackOff[0]`（non-pedantic；
pedantic 要求 `AckWait == BackOff[0]`）；`checkConsumerCfg`：负 backoff →
10184、`len(BackOff) > MaxDeliver`（`MaxDeliver != -1`）→ 10116；`checkPending`
按 `rdc[seq]`（重投递次数，即 `deliveries-1`）索引 `BackOff[min(dc, len-1)]`
计算每条 pending 的重投递延迟；`trackPending` 亦按 `BackOff[bi]` 计算最小定时器。
另：push consumer 创建时若交付主题已有兴趣即绑定活跃（`o.active`），
否则先于消费者存在的订阅不会产生后续 subscribe 事件。

## 上游行为

- 创建 push consumer `BO`：`ack_policy=explicit`、`backoff=[120ms, 350ms]`、
  `max_deliver=4`、`ack_wait` 未设置 → 默认 `ack_wait=backoff[0]=120ms`。
- 发布 1 条消息后不 ACK：
  - 首次交付为 delivery count 1；
  - 等待 120ms 后重投递（count 2）；再等待 350ms 后重投递（count 3）；
  - `backoff` 用尽后保持最后一个 350ms（count 4），但本测试在 count 3 后 ACK，
    故不再重投递。
- 在 count 3 的 ACK reply 上发布 `+ACK` → floor 1/1（consumer floor 3/3）。
- 显式 `ack_wait=30s` 且 `backoff=[500ms,1s]`：归一化后 `ack_wait=500ms`；
  `backoff` 长度 2 与 `max_deliver=2` 允许创建；`max_deliver=1` 时返回 10116；
  负 backoff 返回 10184。
- 先订阅交付主题再创建 push consumer：创建时即绑定（active），
  ack_wait timer 重投递正常触发。

| 上游 | nats-rs |
|---|---|
| `AckWait = BackOff[0]` | `js_parse_consumer_config` 在 ack_wait 默认处理后：取 `backoff[0]` 覆盖 `ack_wait`（首项为 0 时移除 ack_wait 字段） |
| 负 backoff 10184 | `js_parse_consumer_config`：`backoff` 数组任一 `<0` → 400/10184（位于 flow_control 校验之前，匹配上游顺序） |
| backoff 长度 10116 | 在 flow_control 校验之后：`max_deliver != -1 && backoff.len() > max_deliver` → 400/10116 |
| 每条 pending 的 backoff 延迟 | `js_consumer_backoff_delays`/`js_pending_effective_delay`：`backoff[min(deliveries-1, len-1)]`；`js_pending_due(pending, now, config, ack_wait)` 供 push 到 due 与 push 交付使用；pull 的 pending due 判定同样使用 |
| 创建时已有交付兴趣即绑定 | `handle_js_api` 创建路径在取得 stream 可变借用前计算 `push_bound_at_creation = js_has_delivery_interest(state, deliver_subject)`，写入新 `JsConsumer.push_bound` |

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 BO：explicit、backoff=[120ms,350ms]、max_deliver=4（先订阅 s132deliver）"] --> B["CONSUMER.INFO：ack_wait=120ms、backoff=[120ms,350ms]"]
    B --> C["发布 1 条消息"]
    C --> D["首次交付 delivery count=1；创建时绑定 push_bound=true"]
    D --> E["约 120ms 后重投递 count=2"]
    E --> F["约 350ms 后重投递 count=3"]
    F --> G["在 count 3 的 ACK reply 发布 +ACK → floor 1/1"]
    G --> H["700ms 内无额外交付；delivered 1/3、num_ack_pending=0"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_consumer_config"] --> B["ack_wait 零值默认（explicit/all→30s）"]
    B --> C{"backoff 非空?"}
    C -- "是" --> D["ack_wait = backoff[0]（0 → 移除字段）"]
    C -- "否" --> E["保留已设/默认 ack_wait"]
    D --> F{"backoff 任一值 <0?"}
    E --> F
    F -- "是" --> G["400 / 10184 consumer backoff needs to be positive"]
    F -- "否" --> H["flow_control 策略校验（10218–10222）"]
    H --> I{"max_deliver != -1 且 backoff.len() > max_deliver?"}
    I -- "是" --> J["400 / 10116 max deliver is required to be > length of backoff values"]
    I -- "否" --> K["创建/更新路径（push_bound_at_creation 等）"]
    K --> L["js_pending_due：delay=backoff[min(deliveries-1, len-1)] 或 ack_wait"]
    L --> M["push 到期判定 / push 交付 / pull 重投递判定"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["CONSUMER.CREATE { ack_policy, backoff:[120ms,350ms], max_deliver:4 }"] --> B["js_parse_consumer_config：ack_wait=120ms"]
    B --> C["CONSUMER.INFO config：ack_wait 120000000、backoff [120000000,350000000]"]
    D["消息交付：pending.deliveries=1"] --> E["js_pending_effective_delay → 120ms"]
    E --> F["到期重投递：pending.deliveries=2"]
    F --> G["js_pending_effective_delay → 350ms"]
    G --> H["到期重投递：pending.deliveries=3"]
    H --> I["ACK：pending 删除、floor=1/1（consumer 3）"]
    I --> J["num_ack_pending=0、num_redelivered=0"]
    K["负 backoff"] --> L["10184"]
    M["backoff[2] + max_deliver 1"] --> N["10116"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    C->>N: SUB s132deliver（先于消费者）
    C->>N: CREATE BO（explicit、backoff=[120ms,350ms]、max_deliver=4）
    N->>N: setConsumerConfigDefaults：AckWait=120ms；消费者绑定现有兴趣
    N-->>C: CONSUMER.INFO：ack_wait=120ms、backoff=[120ms,350ms]、max_deliver=4
    C->>N: PUB s132.in（1 条）
    N-->>C: delivery count=1
    Note over N: 120ms 后 pending 到期（BackOff[0]）
    N-->>C: delivery count=2
    Note over N: 350ms 后 pending 到期（BackOff[1]）
    N-->>C: delivery count=3
    C->>N: PUB +ACK（count 3 的 reply）
    N->>N: 删除 pending；floor=(3,1)
    N-->>C: CONSUMER.INFO：delivered 1/3、floor 1/3、num_ack_pending=0
    Note over N: 700ms 内无额外 delivery
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant P as js_parse_consumer_config
    participant H as handle_js_api / push_bound_at_creation
    participant D as js_push_redeliver_due / js_push_deliver
    C->>C: SUB s132deliver（先于消费者）
    C->>H: CONSUMER.CREATE BO（explicit、backoff=[120ms,350ms]、max_deliver=4）
    H->>P: 解析与校验
    P->>P: ack_wait 默认 30s → backoff[0] 覆盖为 120ms；长度 2<=4 通过
    H->>H: push_bound_at_creation = 交付主题有订阅兴趣 → true
    H-->>C: consumer BO（push_bound=true）
    C->>D: PUB s132.in（1 条）
    D-->>C: delivery count=1；pending.deliveries=1
    D->>D: js_pending_due：backoff[min(0,1)] = 120ms，到期
    D-->>C: delivery count=2
    D->>D: js_pending_due：backoff[min(1,1)] = 350ms，到期
    D-->>C: delivery count=3
    C->>D: PUB +ACK
    D->>D: pending 删除；floor=1/1（consumer 3）
    D-->>C: 700ms 内无额外 delivery；num_ack_pending=0
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`consumer_backoff_delays_and_validation_match_reference_nats_server`：

- 官方 async-nats 创建 memory stream `S132`（subjects `s132.>`），先订阅
  `s132deliver` 再创建 typed push consumer `BO`：`ack_policy=Explicit`、
  `backoff=[120ms, 350ms]`、`max_deliver=4`、`ack_wait` 未设置。
- 事件结果：
  - `bo_config`：`ack_policy=explicit`、`ack_wait=120000000`、
    `backoff=[120000000, 350000000]`、`max_deliver=4`、`max_ack_pending=1000`；
  - 发布 1 条消息后收到 deliveries `[1,2,3]`（delivery count 来自 ACK reply token）；
    `second_delay_ok`（首次→第二次 ≥100ms）与 `third_delay_ok`（第二次→第三次
    ≥300ms）均为 true；
  - 在第三次 ACK reply 发布 `+ACK` 后 700ms 内无额外交付（`extra_after_ack=0`）；
  - `final_info`：delivered_stream_seq=1、delivered_consumer_seq=3、
    ack_floor_stream_seq=1、ack_floor_consumer_seq=3、num_pending=0、
    num_ack_pending=0、num_redelivered=0。
- 校验与归一化：
  - `backoff=[-1]` → 400/10184 `consumer backoff needs to be positive`；
  - `backoff=[1s,2s]` + `max_deliver=1` → 400/10116
    `max deliver is required to be > length of backoff values`；
  - `max_deliver=2` + 两个 backoff → 创建成功；
  - `ack_wait=30s` + `backoff=[500ms,1s]` → 创建成功且 CONSUMER.INFO
    `ack_wait=500000000`、`backoff=[500000000,1000000000]`、`max_deliver=-1`、
    `max_ack_pending=1000`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52653849167、标签 `v0.495.0` run 52653856914 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅验证 push consumer（memory、无过滤、`ack_policy=explicit`）的 2 段 backoff
  （120ms/350ms）调度、3 次交付后 ACK、AckWait 归一化与 10184/10116 校验；
  未验证 pull consumer 的 backoff 延迟、3 段以上/末段封顶重投递、
  backoff 与 max_deliver 耗尽的完整组合、backoff 与 delayed NAK/WPI 的组合、
  backoff[0]=0、pedantic 下 AckWait==BackOff[0] 检查、更新配置时 backoff 校验、
  backoff 在 file store/重启后的恢复。
- 本轮同时修复了 push consumer 创建时已有交付兴趣未绑定（`push_bound`）的问题，
  但仅验证“先订阅再创建 + ack_wait timer 重投递”路径；未验证先订阅再创建与
  heartbeat/flow control/pause/rate limit 的其他组合。
- 未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、
  删除/reset 定时器、集群/leaf/gateway、API 412、多账户/tier、mirror/source、
  域切换、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
