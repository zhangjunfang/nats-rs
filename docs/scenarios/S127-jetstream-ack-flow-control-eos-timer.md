# S127 JetStream ack_policy=flow_control 的 EOS FlowControl 定时器

**范围**：v0.490.0。上游依据：`server/consumer.go` 的
`ackFlowControlEOSDelay = time.Second`；交付循环仅在
`AckPolicy == AckFlowControl && hbd > ackFlowControlEOSDelay` 时创建
`fct` 定时器，每次交付后 `fct.Reset(ackFlowControlEOSDelay)`；`waitForMsgs`
的 `select` 在 `<-fcc` 时，若消费者活跃、`len(pending) > 0` 且
`fcid == _EMPTY_`，调用 `sendFlowControl()` 并 `hb.Reset(hbd)`，注释为
“在较长的 idle heartbeat 之前确认 burst 结束”。

## 上游行为

- 仅当 `idle_heartbeat > 1s` 且 `ack_policy=flow_control` 时创建 EOS 定时器；
  `idle_heartbeat == 1s` 时定时器不生效，由心跳分支发送 FC（S126 已覆盖）。
- 每轮交付（包括重投递）结束都重置 EOS 定时器为 1s；若连续发布间隔小于 1s，
  FC 不会提前触发（本场景未验证该间隔行为）。
- EOS 定时器到期：
  - 只有在交付主题仍有兴趣、`pending` 非空、当前无未完成 `fcid` 时，才发送
    `100 FlowControl Request`（reply 为 `$JS.FC.*`）；
  - 发送后把 idle heartbeat 重置为一个完整 `hbd`，因此心跳延后到
    “EOS 发送时刻 + hbd”；
  - `pending` 为空或 `fcid` 已存在时，不发送 FC、不重置心跳。
- 收到 FC 响应头 AckAll 后 pending 清空，后续心跳只发送 Idle Heartbeat，
  不会再发 FC。

| 上游 | nats-rs |
|---|---|
| `fct` 仅 `hbd > 1s` 时创建 | `JsConsumer.flow_eos_deadline`；`js_push_deliver` 结束时若 `ack_policy=flow_control && heartbeat > 1s`，设为 `now + 1s` |
| 每次交付 `fct.Reset(1s)` | `js_push_deliver` 在 `delivered_any` 后重置 `flow_eos_deadline`（与心跳重置同一位置，覆盖新交付与重投递批次） |
| `<-fcc` 条件判断 | `js_push_flow_control_eos`：到期先清除 deadline；仅 `ack_policy=flow_control`、pending 非空、fcid 空且交付主题有兴趣时发送 FC |
| 发送后 `hb.Reset(hbd)` | 发送 FC 后把 `next_push_heartbeat` 设为 `now + heartbeat` |
| 维护循环调用顺序 | `js_push_maintenance_loop` 在 `js_push_heartbeats` 前调用 `js_push_flow_control_eos` |

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 EOSFC：ack_policy=flow_control、idle_heartbeat=3s、max_ack_pending=10"] --> B["发布 3 条小消息"]
    B --> C["交付 [1,2,3]；pending=3 < maxp、未过半窗口 → 交付后不发送 FC"]
    C --> D["最后一条交付后 1s：EOS 定时器到期"]
    D --> E["发送 100 FlowControl Request，reply=$JS.FC.S127.EOSFC.<rand>"]
    E --> F["客户端回 FC：Nats-Last-Consumer=3、Nats-Last-Stream=3"]
    F --> G["AckAll：floor=3/3、pending 清空、num_ack_pending=0"]
    G --> H["心跳改为 EOS+3s；到期只发送 Idle Heartbeat，无新 FC"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_push_deliver 交付完成"] --> B{"ack_policy=flow_control 且 heartbeat > 1s?"}
    B -- "否" --> C["不设置 EOS deadline"]
    B -- "是" --> D["flow_eos_deadline = now + 1s（每次交付重新计时）"]
    D --> E["维护循环每 10ms 调用 js_push_flow_control_eos"]
    E --> F{"now >= deadline?"}
    F -- "否" --> E
    F -- "是" --> G["清除 deadline"]
    G --> H{"ack_policy=flow_control 且 pending 非空 且 fcid 为空?"}
    H -- "否" --> I["不发送 FC；不重置心跳"]
    H -- "是" --> J{"交付主题仍有兴趣?"}
    J -- "否" --> I
    J -- "是" --> K["生成 FC subject；fcid/ fcsz = subject/pbytes"]
    K --> L["发送 100 FlowControl Request"]
    L --> M["next_push_heartbeat = now + heartbeat"]
    M --> N["心跳到期：仅发送 Idle Heartbeat（pending 已空则不发 FC）"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["JsConsumer.flow_eos_deadline"] --> B["js_push_flow_control_eos：now >= deadline → 清除"]
    B --> C{"config.ack_policy == flow_control"}
    C --> D{"pending 非空"}
    D --> E{"flow_fc_id 为空"}
    E --> F["js_push_flow_control_subject(ack_v2, domain, stream, consumer)"]
    F --> G["flow_fc_id = subject；flow_fc_bytes = flow_pending_bytes"]
    G --> H["publish_internal_reply(deliver_subject, reply=fc_subject, headers=100 FlowControl Request)"]
    H --> I["next_push_heartbeat = now + heartbeat"]
    I --> J["客户端回复 headers Last-Consumer/Last-Stream 3/3"]
    J --> K["js_flow_control_ack_all：floor 3/3；pending 清空"]
    K --> L["后续心跳：pending 为空 → 仅 Idle Heartbeat"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    C->>N: CREATE EOSFC（flow_control=true、ack_policy=flow_control、heartbeat=3s、max_ack_pending=10）
    C->>N: PUB s127.in ×3
    N-->>C: delivery 1、2、3（v1 ACK reply）
    Note over N: 心跳=3s > ackFlowControlEOSDelay=1s：fct 在最后交付后 1s 到期
    N-->>C: 100 FlowControl Request（reply=$JS.FC.S127.EOSFC.<rand>）
    C->>N: PUB reply，headers Nats-Last-Consumer=3, Nats-Last-Stream=3
    N->>N: processAckMsg(3,3,1) AckAll → floor 3/3；pending 空
    N->>N: hb.Reset(3s)
    N-->>C: 100 Idle Heartbeat（pending 空，不发 FC）
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant D as js_push_deliver
    participant M as js_push_flow_control_eos
    participant H as js_push_heartbeats
    C->>D: PUB s127.in ×3
    D-->>C: delivery 1、2、3
    D->>D: ack_policy=flow_control 且 heartbeat=3s > 1s → flow_eos_deadline=now+1s
    M->>M: 维护循环到期：清除 deadline；pending=3 非空且 fcid 空
    M->>M: 生成 FC subject；fcid=subject；fcsz=pending bytes
    M-->>C: 100 FlowControl Request
    M->>H: next_push_heartbeat = now + 3s
    C->>M: PUB $JS.FC...，headers 3/3
    M->>M: js_flow_control_ack_all → floor 3/3、pending 清空
    H-->>C: 100 Idle Heartbeat（pending 空 → 无 FC）
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增 `ack_flow_control_eos_flow_control_matches_reference_nats_server`：

- 官方 async-nats typed push consumer `EOSFC`：`ack_policy=FlowControl`、
  `flow_control=true`、`idle_heartbeat=3s`、`max_ack_pending=10`、
  `deliver_subject=s127deliver`；发布 3 条小消息 `s127.in`。
- 客户端对首个 FC 请求以最后已交付的 `Nats-Last-Consumer=3`/`Nats-Last-Stream=3`
  头回复；记录 FC 前的 Idle Heartbeat 数量。
- 事件结果：`deliveries=[1,2,3]`；`fc_after_deliveries=[3]`；
  `heartbeats_before_first_fc=0`；响应后 `floor_after_response=[3]`；
  `info_after_response` 为 delivered 3/3、ack_floor 3/3、num_pending=0、
  num_ack_pending=0、num_redelivered=0；ACK 之后 `fc_after_ack=0`，首个控制帧为
  `idle_heartbeat`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52627510024、标签 `v0.490.0` run 52627519496 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅实现 `idle_heartbeat > 1s` 时 1s 的 EOS FlowControl 定时器、到期条件与发送
  后心跳重置；未验证连续延迟发布下 `fct.Reset` 的间隔行为（只在单批发布中
  验证 EOS 后 1s 触发且早于心跳）。
- 未覆盖 `fcsz` 扩展/窗口半满与 pending 同时满足的精细组合、批量预选多消息的
  精确窗口截断、Interest/WorkQueue retention 下 FC AckAll 的消息移除。
- 未覆盖 pause/inactive、missed heartbeat/重连、priority/rate limit、动态更新
  与重载、删除/reset 定时器、file store、集群/leaf/gateway、API 412、
  多账户/tier、mirror/source、域切换、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
