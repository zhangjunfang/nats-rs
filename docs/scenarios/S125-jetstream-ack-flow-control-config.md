# S125 JetStream ack_policy=flow_control 配置、默认值与 ACK 主题抑制

**范围**：v0.488.0。上游依据：`server/consumer.go` 的
`setConsumerConfigDefaults`（`AckFlowControl && !pedantic` 时
`FlowControl=true`、`Heartbeat=sourceHealthHB=1s`；AckWait 默认只给
explicit/all）、`checkConsumerCfg` 的 10218–10222 校验、创建时
`AckPolicy != AckNone && != AckFlowControl` 才订阅 ACK 主题、以及
`checkPending` 在 `AckWait==0` 时直接停止定时器。对应上游错误：
10218/10219/10220/10221/10222 与 10052（HTTP 500）。

## 上游行为

- `ack_policy="flow_control"` 非 pedantic 创建时：
  - 默认 `flow_control=true`；
  - `idle_heartbeat` 缺省为 1s；
  - `ack_wait` 保持未设置（不套用 explicit/all 的 30s 默认）；
  - `max_ack_pending` 缺省 1000，`max_deliver` 缺省 -1。
- 校验顺序与错误码：
  - 无 `deliver_subject` → 10218；
  - `flow_control=false`（需 `pedantic:true` 才能触发）→ 10219；
  - 心跳 < 1s 或 > 1m → 10052，HTTP 状态码 500；
  - `max_ack_pending <= 0` → 10220；
  - `ack_wait != 0` 或 `backoff` 非空 → 10221；
  - `max_deliver > 0` → 10222。
- `AckFlowControl` 不订阅 `$JS.ACK.*` 主题：向 ACK reply 发布 `+ACK`
  或被服务端当作空 ACK 的消息不会推进 ack floor，也不会触发重投递。
- `AckWait==0` 时 pending 定时器直接停止，不会按短间隔重投递。
- S125 只实现以上配置/抑制/无重投递行为；FC 响应头的
  `Nats-Last-Consumer`/`Nats-Last-Stream` 驱动 AckAll、pending 达
  max_ack_pending 触发 FC、EOS/心跳触发 FC 属于后续增量。

| 上游 | nats-rs |
|---|---|
| flow_control 策略默认值 | `js_parse_consumer_config`：`ack_policy=="flow_control" && !pedantic` 时写入 `flow_control=true`、`idle_heartbeat=1s` |
| ack_wait 默认只给 explicit/all | 零值 ack_wait 仅在 `explicit`/`all` 时写入 30s；none/flow_control 移除该字段 |
| 创建请求 `pedantic` 字段 | 解析顶层 `pedantic`，只作用于 flow_control 默认值 |
| 5 类校验 | 10218/10219/10052(500)/10220/10221/10222，顺序与上游一致 |
| 不订阅 ACK 主题 | `js_ack` 在 `ack_policy=="flow_control"` 时直接返回，含 `+NXT` 也不处理 |
| AckWait=0 无 pending 定时器 | `js_ack_wait_duration` 对 none/flow_control 返回 0；`js_pending_due` 在 0 时返回 false |

## 1. 业务流程图

```mermaid
flowchart LR
    A["客户端创建 push consumer：ack_policy=flow_control"] --> B{"非 pedantic?"}
    B -- "是" --> C["服务端默认：flow_control=true、idle_heartbeat=1s、ack_wait 未设置"]
    B -- "否" --> D["客户端必须显式提供全部必需字段"]
    C --> E{"校验：push / flow_control / 心跳 1s..1m / max_ack_pending>0 / 无 ack_wait 与 backoff / max_deliver<=0"}
    D --> E
    E -- "失败" --> F["返回 10218/10219/10052/10220/10221/10222"]
    E -- "通过" --> G["consumer 创建成功，按 push 交付"]
    G --> H["客户端向 ACK reply 发布 +ACK / 空 ACK"]
    H --> I["服务端不订阅 ACK 主题 → ack floor 不推进"]
    I --> J["AckWait=0 → 无重投递定时器"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_consumer_config 解析请求"] --> B["读取顶层 pedantic（缺省 false）"]
    B --> C["默认 deliver_policy/replay_policy/ack_policy/max_deliver/num_replicas"]
    C --> D{"ack_wait 为零?"}
    D -- "是" --> E{"ack_policy 为 explicit 或 all?"}
    E -- "是" --> F["ack_wait=30s"]
    E -- "否" --> G["移除 ack_wait 字段"]
    D -- "否" --> H["保留客户端值"]
    F --> I["清理零值字段（flow_control/idle_heartbeat 等）"]
    G --> I
    H --> I
    I --> J{"ack_policy=flow_control 且非 pedantic?"}
    J -- "是" --> K["flow_control=true；idle_heartbeat 缺省 1s"]
    J -- "否" --> L["保持显式配置"]
    K --> M["校验：push(10218) → flow_control(10219) → 心跳(10052,500) → max_ack_pending(10220) → ack_wait/backoff(10221) → max_deliver(10222)"]
    L --> M
    M -- "通过" --> N["创建 consumer"]
    N --> O["is_push 且 ack_policy=flow_control：不订阅 ACK 主题"]
    N --> P["js_ack_wait_duration / js_pending_due：AckWait=0 无重投递"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["请求 JSON：config + pedantic"] --> B["js_parse_consumer_config"]
    B --> C["config.flow_control=true"]
    B --> D["config.idle_heartbeat=1_000_000_000"]
    B --> E["config.ack_wait 移除 / max_ack_pending=1000 / max_deliver=-1"]
    B --> F{"校验失败?"}
    F -- "失败" --> G["api error 10052(code 500) / 10218..10222(code 400)"]
    F -- "通过" --> H["JsConsumer.config"]
    H --> I["CONSUMER.INFO 返回规范化配置"]
    H --> J["交付消息的 ACK reply：$JS.ACK.S125.ACKS.<dc>.<sseq>.<dseq>.<ts>.<pending>"]
    J --> K["客户端 PUB +ACK / 空负载到 ACK reply"]
    K --> L["js_ack：ack_policy=flow_control → return"]
    L --> M["pending 保留：num_ack_pending=2、ack_floor=0"]
    H --> N["token=0（AckWait=0）→ 不进入 pending 重投递"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    C->>N: CONSUMER.CREATE S125 DEFAULT（deliver_subject + ack_policy=flow_control）
    N->>N: setConsumerConfigDefaults：flow_control=true、Heartbeat=1s、AckWait 保持 0
    N-->>C: config：flow_control=true、idle_heartbeat=1s、max_ack_pending=1000、max_deliver=-1
    C->>N: CONSUMER.CREATE（pedantic=true 的非法配置矩阵）
    N-->>C: 10218 / 10219 / 10052(500) / 10220 / 10221 / 10222
    C->>N: CONSUMER.CREATE S125 ACKS（flow_control=true、heartbeat=1s、max_ack_pending=1000）
    C->>N: PUB s125.ack.one / s125.ack.two
    N-->>C: delivery ×2（reply=$JS.ACK.S125.ACKS...）
    C->>N: PUB +ACK 到第一条 reply；PUB 空负载到第二条 reply
    N->>N: AckFlowControl 未订阅 ACK 主题 → 忽略
    Note over N: checkPending 在 AckWait=0 时停止定时器
    N-->>C: CONSUMER.INFO：ack_floor=0/0、num_ack_pending=2、delivered=2、num_redelivered=0
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant P as js_parse_consumer_config
    participant D as js_push_deliver
    participant A as js_ack / js_pending_due
    C->>P: CONSUMER.CREATE（typed flow_control）
    P->>P: pedantic=false → flow_control=true、idle_heartbeat=1s、移除 ack_wait
    P-->>C: config 摘要与官方一致
    C->>P: CONSUMER.CREATE（pedantic=true / 非法心跳 / max_ack_pending=-1 / ack_wait / backoff / max_deliver=1）
    P-->>C: js_error 10218..10222 / 10052(500)
    C->>D: PUB s125.ack.one / s125.ack.two
    D-->>C: delivery ×2（v1 ACK reply，9 tokens）
    C->>A: PUB +ACK / 空负载到 ACK reply
    A->>A: ack_policy==flow_control → return（含 +NXT 不处理）
    A->>A: js_ack_wait_duration=0 → js_pending_due=false
    A-->>C: CONSUMER.INFO：ack_floor=0/0、num_ack_pending=2、delivered=2、num_redelivered=0
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`ack_flow_control_config_and_ack_subject_match_reference_nats_server`：

- 官方 async-nats typed `create_consumer`：仅提供 `durable_name`、
  `deliver_subject`、`ack_policy=FlowControl`；CONSUMER.INFO 返回
  `flow_control=true`、`idle_heartbeat=1s`、`max_ack_pending=1000`、
  `max_deliver=-1`，`ack_wait` 未设置。
- 原始 API 校验矩阵：
  - 无 deliver_subject → 10218；
  - `pedantic:true` + `flow_control=false` → 10219；
  - `pedantic:true` + 心跳缺省 0、非 pedantic 500ms、61s → 10052，
    HTTP code 500；
  - `max_ack_pending=-1` → 10220；
  - `ack_wait=1s`、`backoff=[1s,2s]` → 10221；
  - `max_deliver=1` → 10222。
- 成功边界：`pedantic:true` 显式全量配置创建成功；`max_deliver:0`
  规范化为 -1 创建成功。
- ACK 主题抑制：创建 `ACKS`（flow_control=true、heartbeat=1s、
  max_ack_pending=1000），发布 2 条消息，得到 9-token v1 ACK reply
  `$JS.ACK.S125.ACKS...`；向两条 reply 分别发布 `+ACK` 与空负载，
  CONSUMER.INFO 仍为 `ack_floor=0/0`、`num_ack_pending=2`、
  `delivered=2`、`num_redelivered=0`；再等待 300ms 无额外 delivery，
  信息不变。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52614708090、标签 `v0.488.0` run 52614719248 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅实现 `ack_policy=flow_control` 的配置默认值、校验、ACK 主题抑制
  与 AckWait=0 无重投递；FC 响应头 `Nats-Last-Consumer`/
  `Nats-Last-Stream` 驱动 AckAll、pending 达 max_ack_pending 触发 FC、
  EOS/心跳触发 FC 与工作队列保留语义未实现。
- 其余 ack_policy（all/none）既有语义不变；`pedantic` 仅作用于
  flow_control 默认值，未扩展到上游全部 pedantic 字段。
- 未覆盖 `backoff` 正常运行（仅校验拒绝）、动态更新/重载、删除/reset
  定时器、多消费者、file store、集群/leaf/gateway、API 412、多账户/tier、
  mirror/source、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
