# S122 JetStream push consumer flow control 与配置校验

**范围**：v0.485.0。上游依据：`server/consumer.go` 的
`JsFlowControlMaxPending=32MB`、`setMaxPendingBytes`、`needFlowControl`、
`sendFlowControl`、`processFlowControl`、push 交付循环的 `pbytes`
窗口门控、`sendIdleHeartbeat` 的 `Nats-Consumer-Stalled` 头，以及
`checkConsumerCfg` 的 heartbeat/flow-control 校验错误。

## 上游行为

- `flow_control=true` 的 push consumer 必须有 `idle_heartbeat`；否则
  `400/10108 consumer with flow control also needs heartbeats`。
- push consumer 的 idle heartbeat 必须 `>=100ms`；否则
  `400/10083 consumer idle heartbeat needs to be >= 100ms`。
- pull consumer 配置 heartbeat 返回 `10088`，配置 flow control 返回
  `10089`（均为 400）。
- flow control 初始参数：
  - `pblimit = 32MB`；
  - `maxpb = pblimit / 16 = 2MB`；
  - `pbytes` 累计每条投递的 `pmsg.size()`：deliver subject + reply
    (ACK subject) + headers + payload 的长度；
  - 无未完成 FC 请求且 `pbytes > maxpb/2` 时向 deliver subject 发送
    `NATS/1.0 100 FlowControl Request`，reply 为
    `$JS.FC.<stream>.<consumer>.<4 位 base62 随机串>`，并记录
    `fcid=reply`、`fcsz=pbytes`；
  - `pbytes > maxpb` 时交付循环停止投递，等待 FC 响应。
- 客户端向 fcid 对应的 `$JS.FC...` subject 发送响应后：
  - 仅匹配当前 fcid 的响应有效；
  - `maxpb` 翻倍并夹到 `pblimit`；
  - `pbytes -= fcsz`（下限 0），清空 fcid/fcsz；
  - 重新唤醒投递。
- fcid 未清除时，idle heartbeat 在原 `Nats-Last-Consumer`/
  `Nats-Last-Stream` 之外附加
  `Nats-Consumer-Stalled: <fcid>`。

| 上游 | nats-rs |
|---|---|
| flow control/heartbeat 配置校验 | `js_parse_consumer_config` 增加 push heartbeat >=100ms、flow control 需 heartbeat、pull heartbeat/FC 拒绝的错误码与文案 |
| 窗口状态 | `JsConsumer.flow_control`、`flow_limit_bytes=32MB`、`flow_window_bytes=2MB`、`flow_pending_bytes`、`flow_fc_bytes`、`flow_fc_id` |
| 每消息 pbytes 与 FC 触发 | `js_push_flow_deliver_account`：按 deliver subject+ACK reply+headers+payload 累加；过半窗口发送 FC 请求并记录 fcid/fcsz |
| 窗口门控 | `js_push_deliver` 在 `flow_pending_bytes > flow_window_bytes` 时停止本次投递 |
| FC 响应 | `publish_client_message` 拦截 `$JS.FC.` → `js_flow_control`：匹配 fcid、pbytes 扣减、maxpb 翻倍、清空并调用 `js_push_deliver` |
| 心跳 stalled 头 | `js_push_heartbeats` 在 fcid 存在时附加 `Nats-Consumer-Stalled: <fcid>` |

## 1. 业务流程图

```mermaid
flowchart LR
    A["非法配置：push FC 无心跳 / 心跳 50ms / pull 心跳 / pull FC"] --> B["分别得到 10108 / 10083 / 10088 / 10089"]
    B --> C["合法 P1：flow_control=true、idle_heartbeat=250ms"]
    C --> D["发布 7 条 450,000 字节消息"]
    D --> E["pbytes 过半窗口后发送 FlowControl Request"]
    E --> F["pbytes 超 2MB 窗口后暂停在已交付 5 条"]
    F --> G["空闲心跳报告 5/5，并带 Nats-Consumer-Stalled"]
    G --> H["客户端响应 FC → maxpb 翻倍、pbytes 扣减"]
    H --> I["剩余 2 条交付完成 → ACK floor 7/7"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["consumer create/config"] --> B{"deliver_subject 存在?"}
    B -- "否" --> C{"heartbeat > 0?"}
    C -- "是" --> D["400/10088 heartbeat requires push"]
    C -- "否" --> E{"flow_control?"}
    E -- "是" --> F["400/10089 flow control requires push"]
    B -- "是" --> G{"heartbeat 在 (0,100ms)?"}
    G -- "是" --> H["400/10083 idle heartbeat needs >= 100ms"]
    G -- "否" --> I{"flow_control 且 heartbeat=0?"}
    I -- "是" --> J["400/10108 flow control needs heartbeats"]
    I -- "否" --> K["创建成功，flow_control 初始化 pblimit=32MB、maxpb=2MB"]
    K --> L["每次投递 pbytes += pmsg.size"]
    L --> M{"fcid 为空且 pbytes > maxpb/2?"}
    M -- "是" --> N["发送 100 FlowControl Request，fcid/fcsz 设置"]
    M -- "否" --> O["仅更新 pbytes"]
    P["下一轮投递"] --> Q{"pbytes > maxpb?"}
    Q -- "是" --> R["停止投递，等待 FC 响应"]
    Q -- "否" --> L
    S["收到匹配 fcid 的 $JS.FC 响应"] --> T["maxpb=min(2*maxpb,pblimit)；pbytes-=fcsz；清 fcid"]
    T --> P
    U["idle heartbeat"] --> V{"fcid 未清除?"}
    V -- "是" --> W["附加 Nats-Consumer-Stalled: fcid"]
    V -- "否" --> X["仅 Last-Consumer/Last-Stream"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["push config flow_control=true, idle_heartbeat=250ms"] --> B["JsConsumer.flow_* 状态"]
    C["每条 delivery：deliver_subject + ACK subject + headers + payload"] --> D["js_push_flow_deliver_account"]
    B --> D
    D --> E["flow_pending_bytes / flow_fc_bytes"]
    E --> F{"pbytes > 2MB/2 且无 fcid"}
    F -- "是" --> G["生成 $JS.FC.S122.P1.<4rand>，发送 100 FlowControl Request"]
    G --> H["deliver_subject 的客户端"]
    H --> I["客户端 PUB $JS.FC.S122.P1.<4rand>"]
    I --> J["js_flow_control：pbytes-=fcsz，maxpb*=2，清 fcid"]
    J --> K["js_push_deliver 恢复投递"]
    E --> L["idle heartbeat：Last-Consumer/Last-Stream + Nats-Consumer-Stalled(fcid)"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant F as push flow control loop
    C->>N: REQUEST CONSUMER.CREATE（flow_control=true, idle_heartbeat=250ms）
    N-->>C: consumer_info_response
    C->>N: PUB s122.in ×7（每条 450,000 字节）
    N-->>C: MSG delivery 1..3（ACK reply）
    F->>F: pbytes 超过 maxpb/2=1MB，发送 FC 请求
    F-->>C: MSG s122deliver NATS/1.0 100 FlowControl Request<br/>reply=$JS.FC.S122.P1.<rand>
    N-->>C: MSG delivery 4..5
    F->>F: pbytes 超过 maxpb=2MB，停止投递
    F-->>C: MSG s122deliver 100 Idle Heartbeat<br/>Last-Consumer: 5, Last-Stream: 5<br/>Nats-Consumer-Stalled: $JS.FC.S122.P1.<rand>
    C->>N: PUB $JS.FC.S122.P1.<rand>（空响应）
    F->>F: maxpb 翻倍=4MB，pbytes-=fcsz，清 fcid
    N-->>C: MSG delivery 6..7
    C->>N: PUB ACK ×7
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant P as publish_client_message
    participant D as js_push_deliver
    participant A as js_push_flow_deliver_account
    participant F as js_flow_control
    participant H as js_push_heartbeats
    C->>P: PUB s122.in ×7
    P->>D: js_push_new_messages
    D->>A: 每投递一消息累加 pbytes
    A->>A: 过半窗口生成 fcid，发布 FlowControl Request
    D->>D: snapshot.flow_pending_bytes > flow_window_bytes → return
    H-->>C: 100 Idle Heartbeat + Last 5/5 + Nats-Consumer-Stalled(fcid)
    C->>P: PUB $JS.FC.S122.P1.<rand>
    P->>F: js_flow_control
    F->>F: 匹配 fcid；pbytes-=fcsz；maxpb*=2；清 fcid
    F->>D: js_push_deliver
    D-->>C: delivery 6..7
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`push_flow_control_and_validation_match_reference_nats_server`：

- **event 1（flow_control_config_validation）**：候选与官方均返回：
  - push flow_control 无 heartbeat：400/10108
    `consumer with flow control also needs heartbeats`；
  - push heartbeat=50ms：400/10083
    `consumer idle heartbeat needs to be >= 100ms`；
  - pull flow_control：400/10089
    `consumer flow control requires a push based consumer`；
  - pull heartbeat=250ms：400/10088
    `consumer idle heartbeat requires a push based consumer`。
- **event 2（push_flow_control）**：
  - 创建合法的 `P1`（flow_control=true、idle_heartbeat=250ms、explicit ACK），
    发布 7 条 450,000 字节消息；
  - 收到 `NATS/1.0 100 FlowControl Request`：payload 空、has_reply=true、
    reply 前缀 `$JS.FC.S122.P1`、4 位 base62 随机后缀；
  - 已交付 5 条后投递停滞；stalled heartbeat：status 100、
    Last-Consumer=5、Last-Stream=5、`Nats-Consumer-Stalled` 前缀
    `$JS.FC.S122.P1`；
  - 响应 FC 后剩余消息交付，总计 7 条；最后一条 450,000 字节、stream
    seq=7；ACK 后 ack floor 7/7、num_pending=0、num_ack_pending=0。
- 共 **2 个 normalized events** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52595817117、标签 `v0.485.0` run 52595829320 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅实现/验证 push consumer `flow_control=true` + `ack_policy=explicit`
  的单窗口、单 FC 请求场景；未覆盖 `ack_policy=flow_control`（10218–10222
  校验、FC 响应中的 Last-Consumer/Last-Stream ACK、EOS 延迟 FC）。
- 未覆盖 FC v2 feature flag 的 FC 半边（`$JS.FC.<domain>.<accountHash>...`）；
  当前生成/解析为 v1。
- 窗口预算按单条 delivery 累计，测试按顺序发布使每次 `js_push_deliver`
  仅处理一条消息；未验证/未保证一次调用批量预选多条消息时的精确
  `pmsg.size` 截断以及多 FC 请求并发、窗口 ramp 到 32MB 的完整序列。
- 配置校验只差分上述四种错误；未覆盖 heartbeat 上下限之外的其他组合、
  max_ack_pending/ack_wait/max_deliver 与 ack_policy=flow_control 的校验。
- 未覆盖 missed heartbeat/重连、pause/priority/rate limit 与 FC 交互、
  多消费者、删除/reset 定时器、file store、集群/leaf/gateway、API 412、
  多账户/tier、mirror/source、域切换、动态重载、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
