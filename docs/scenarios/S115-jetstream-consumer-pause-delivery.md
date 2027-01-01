# S115 JetStream `CONSUMER.PAUSE` 交付抑制与到期恢复

**范围**：v0.478.0。上游依据：`server/consumer.go` 的
`updatePauseState`、`loopAndGatherMsgs` 暂停检查与 `initialInfo`，以及
`server/jetstream_api.go` 的 pause 请求处理。

## 上游行为

- 暂停状态由 consumer config 的 `PauseUntil`（S114）决定；当
  `now < PauseUntil` 时：
  - push consumer 的交付循环在 `getNextMsg`/发送前检查暂停，走等待路径，
    不推进 delivered/ack 状态，也不发送消息；
  - pull consumer 即使已有等待 fetch，也暂停发送；已有 pending redelivery
    在暂停期间不提前重投。
  - `updatePauseState` 在有未来 deadline 时启动 `time.AfterFunc`；到期清理
    timer 并 `signalNewMessages`，恢复 push/pull 交付；显式 resume/past
    更新时间同样触发 `signalNewMessages`。
- 暂停到期不会清除 config 的 `PauseUntil`（仍可由 Info config 看到过去时间），
  只是 `paused` 变为 false，交付恢复。
- 本 S115 验证的是：近未来 pause → 发布 push/pull 消息 → deadline 前无交付 →
  deadline 后两条均恢复且保留 ack reply；不覆盖 advisory 事件、flow control/
  ack_wait/heartbeat 的所有细节，见边界。
- 候选实现中，普通/未暂停 consumer 初始化 `pause_woken=true`；只有 pause API
  更新或创建时已带未来 pause 才为 false。这样 ticker 不会对普通 push consumer
  进行额外唤醒（该约束由 S109 push filter 回归验证：初始 false 会使非匹配发布
  窗口内多一次扫描并丢掉历史 b1）。

| 上游 | nats-rs |
|---|---|
| `loopAndGatherMsgs` 暂停时不发送 | push `js_push_deliver` 开头 `js_consumer_is_paused(snapshot)` 返回；pull `js_consumer_next` 跳过 redelivery/new selection |
| `updatePauseState` deadline timer + signal | `JsConsumer.pause_woken` + `js_wake_unpaused_consumers`；ticker 每 10ms 调用，到期/恢复后唤醒一次 push |
| 到期恢复 push/pull | `pause_woken` 在 pause API 更新后置 false；到期后 ticker 清为 true 并调用 push deliver；pull waiter 由现有 `js_service_pull_waiters_for_stream` 周期服务 |
| 暂停不清除 config | S115 不改 pause_until；S114 的过去时间语义仍保留 |
| pending redelivery 暂停抑制 | pull 端 paused 时 redelivery_keys 为空；push deliver 在暂停时直接返回 |
| 到期前不推进交付 | selection 为空时不会创建 pending/delivered；`js_consumer_json` 仍显示 paused |

## 1. 业务流程图

```mermaid
flowchart LR
    A["S115 stream subjects s115.in.>；push P1 deliver s115.deliver；pull C1"] --> B["PAUSE P1/C1 到 now+5s"]
    B --> C["发布 s115.in.push=push-one 与 s115.in.pull=pull-one"]
    C --> D["150ms 内等待 push/pull → 均无消息"]
    D --> E["到 deadline 后 push P1 收到 push-one，pull C1 收到 pull-one"]
    E --> F["两条消息均保留 ack reply"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["consumer pause_until 未来"] --> B{"now < deadline?"}
    B -- "是" --> C["push js_push_deliver 直接 return；pull selection 为空但注册/保留 waiter"]
    B -- "否" --> D["ticker：pause_woken false → true，唤醒 push；pull waiter 被服务"]
    C --> E["deadline 前 no delivery，delivered/pending 不推进"]
    D --> F["deadline 后消息发送，保留 ack reply"]
    E --> B
    G["显式 resume/过去时间"] --> H["pause API 置 pause_woken=false"]
    H --> D
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["consumer.config.pause_until"] --> B["js_consumer_is_paused / pause_deadline"]
    B --> C["push guard"]
    B --> D["pull redelivery/new selection gate"]
    C --> E["no TS delivery"]
    D --> F["waiter kept"]
    G["10ms ticker"] --> H["js_wake_unpaused_consumers"]
    H --> I["pause_woken true + js_push_deliver"]
    I --> J["push message + ack reply"]
    G --> K["js_service_pull_waiters_for_stream"]
    K --> L["pull message + ack reply"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant O as consumer P1/C1
    C->>N: PAUSE P1/C1 pause_until=now+5s
    N->>O: updatePauseState 启动 deadline timer
    C->>N: PUB s115.in.push / s115.in.pull
    C->>N: MSG.NEXT C1 batch1 expires60s
    Note over N,O: deadline 前 push/pull 都不发送，waiter 保留
    N->>O: timer 到期；signalNewMessages
    N-->>C: push-one（deliver subject + ack reply）
    N-->>C: pull-one（MSG + ack reply）
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant H as handle_js_api / ticker
    participant O as JsConsumer
    participant P as js_push_deliver
    participant W as js_consumer_next
    C->>H: PAUSE P1/C1 pause_until=now+5s
    H->>O: config.pause_until set；pause_woken=false
    C->>H: PUB s115.in.push / s115.in.pull；MSG.NEXT
    H->>P: js_push_deliver (triggered by publish)
    P->>O: js_consumer_is_paused → return
    H->>W: js_consumer_next
    W->>O: paused → redelivery_keys/new_messages empty，注册 waiter
    loop 每 10ms ticker
        H->>H: js_wake_unpaused_consumers & pull waiter service
    end
    H->>P: deadline 后 pause_woken=true；js_push_deliver
    P-->>C: push-one + ack reply
    W-->>C: pull-one + ack reply
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`consumer_pause_suppresses_then_resumes_delivery_matches_reference_nats_server`：

- `S115` memory stream（subject `s115.in.>`）；push durable `P1` 的
  deliver_subject 使用独立 `s115.deliver`，filter `s115.in.push`；pull
  durable `C1` filter `s115.in.pull`。独立 deliver subject 避免核心 NATS
  订阅直接把发布消息当作 push 交付（首版测试曾因此误报提前收到）。
- 对 `P1` 与 `C1` 发送 `pause_until = now + 5s` 的 PAUSE 请求，
  两者均返回 paused true。
- 发布 `s115.in.push=push-one` 与 `s115.in.pull=pull-one`；
  `C1` 发起 `MSG.NEXT batch=1 expires=60s` 等待请求。
- 在 150ms 窗口分别等待 push/pull 消息，记录 `early_received=false`；
- 暂停期间断言后轮询 P1/C1 的 `CONSUMER.INFO` 直到 `paused` 非 true，再向 `s115.in.push` / `s115.in.pull` 各发布一条 wake 消息触发交付循环，然后等待最多 60s：两者在 pause 到期后恢复，分别收到 `push-one`/`pull-one`，
  均保留 ack reply；记录 subject/payload/has_reply/status。
- 归一化 event 只比较暂停结果 true、提前收到 false、恢复后的 subject/
  payload/has_reply/status，不比较时间值；
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致；
  S114 pause API/Info 回归通过。
- **v0.572.1 测试稳定性**：v0.572.0 标签 CI run 53155909368 在 S115 失败（参考端 pause 到期后 60s 内未恢复交付：pull_later 408、push_later 空，候选已交付）；同提交 main CI run 53155901656 成功。参考端 `updatePauseState` 的一次性暂停定时器若在墙钟截止前触发，交付循环仍判定 paused 且不会重设定时器。测试在暂停抑制断言后轮询 INFO 直到 `paused` 非 true，再各发布一条 wake 消息触发交付循环；仍覆盖暂停期间不交付与到期后交付 pull-one/push-one，但不单独断言无外部信号的纯定时唤醒。定向连续 3 次通过（约 10.7s/次）；无生产代码变更。
- **托管CI核验（v0.572.1）**：v0.572.1 原生 Windows `main` run 53159482437、标签 `v0.572.1` run 53159490941 均 completed successfully（未使用 WSL/Kiri）。
- **托管CI核验**：原生 Windows `main` run 52541734861、标签 `v0.478.0` run 52541745845 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅单账户 memory stream，验证 push/pull 各一个 consumer 的近未来暂停
  到期恢复；未覆盖长时间 2099 pause 的持续抑制（交付前 150ms 与暂停到期
  关系已由近未来覆盖），未覆盖多个 consumer/多个消息/批量。
- 未单独差分显式 resume 对已等待 push/pull 的立即唤醒（S114 验证 API，
  但未在 pause 等待中显式 resume；ticker 逻辑已支持），未覆盖更新
  pause_until 与 ack_wait 重投、heartbeat、flow control、rate limit、
  max_ack_pending 槽位的完整交互。
- 未覆盖 no_wait/expires 竞争、客户端断开/重新订阅、push interest 变化、
  consumer delete/update 与暂停并发、pause advisory/events。
- 未覆盖 file store、集群/leaf/gateway、镜像、marker、API 412。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
