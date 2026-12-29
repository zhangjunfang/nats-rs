# S128 JetStream ack_policy=flow_control 在 WorkQueue retention 下的 FC AckAll 消息移除

**范围**：v0.491.0。上游依据：`server/consumer.go` 的
`processFlowControl` 以响应的 `Nats-Last-Consumer`/`Nats-Last-Stream` 调用
`processAckMsg(lsseq, ldseq, 1, _EMPTY_, false)`；`processAckMsgLocked` 的
`AckAll/AckFlowControl` 分支在 `ackInPlace`（单机、retention 非 Limits）时收集
被删除的 pending 序号，随后调用 `mset.ackMsg(o, sseq)` 与对每个收集序号的
`mset.ackMsg(o, seq)`；WorkQueue retention 的 `ackMsg` 从流存储删除已确认消息。
`checkConsumerCfg` 的 WorkQueue 检查允许 `AckExplicit` 与 `AckFlowControl`。

## 上游行为

- WorkQueue stream 的消费者 `ack_policy=flow_control`：每个消息仅由一条路径消费，
  确认后立即从流中移除；未确认的前缀保留。
- FC 响应头 AckAll 的 `lsseq` 与 pending 中所有 `seq <= lsseq` 的条目都会触发
  `ackMsg`，因此 WorkQueue 中这些序号的消息被移除。
- 消费者 floor 推进到 `lsseq`（pending 清空时回落到 delivered 计数）；已删除
  消息使 stream state 的 `messages` 减少、`first_seq` 前移；全部删除后
  `first_seq = last_seq + 1`（本场景 6/5），`last_seq` 保持。
- 若 FC 响应未携带有效头，仅更新窗口，不删除任何流消息。

| 上游 | nats-rs |
|---|---|
| FC 响应头 AckAll | `js_flow_control` + `js_flow_control_ack_all`（S126） |
| `ackInPlace` 收集被删除 pending 序号 | `js_flow_control_ack_all` 返回被删除序号，`js_flow_control` 对每个序号与 `lsseq` 调用 `js_remove_interest_message_if_acked` |
| WorkQueue `mset.ackMsg` 删除消息 | `js_remove_interest_message_if_acked` 的 `Some("workqueue")` 分支 `stream.messages.remove(&seq)`，并更新 `first_seq`/`first_ts` |
| 消费者 floor 与 pending | `ack_floor_stream_seq`/`ack_floor_consumer_seq`、`pending.retain`、pending 清空回落 delivered |

## 1. 业务流程图

```mermaid
flowchart LR
    A["WorkQueue stream S128 + ACKFC：ack_policy=flow_control、max_ack_pending=2、heartbeat=1s"] --> B["发布 5 条消息"]
    B --> C["交付 1、2；FC 请求（pending=2 达 maxp）"]
    C --> D["FC 响应头 2/2 → AckAll：floor 2/2；工作队列删除消息 1、2"]
    D --> E["stream：messages=3、first=3、last=5；交付 3、4；FC 请求"]
    E --> F["FC 响应头 4/4 → floor 4/4；删除消息 3、4；messages=1、first=5"]
    F --> G["交付 5；心跳触发 FC 请求（pending=1）"]
    G --> H["FC 响应头 5/5 → floor 5/5；删除消息 5；messages=0、first=6、last=5"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["收到 FC 响应（fcid 匹配、AckFlowControl）"] --> B["窗口更新；解析 Last-Stream/Last-Consumer"]
    B --> C{"Last-Stream > 0?"}
    C -- "否" --> D["仅窗口更新；不删除消息"]
    C -- "是" --> E["js_flow_control_ack_all：floor=(ldseq 或 pending[lsseq].consumer_seq, lsseq)"]
    E --> F["收集 pending 中 seq<=lsseq 的条目并删除"]
    F --> G{"pending 为空?"}
    G -- "是" --> H["floor=delivered 计数"]
    G -- "否" --> I["floor 保留在 lsseq"]
    H --> J["retention ack：每个被删除序号 + lsseq"]
    I --> J
    J --> K["js_remove_interest_message_if_acked：retention=workqueue?"]
    K -- "是" --> L["stream.messages.remove(seq)；更新 first_seq/first_ts"]
    K -- "否" --> M["Interest/Limits 分支（本场景未触发）"]
    L --> N["js_push_deliver：投递剩余消息/新 FC"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["FC 响应 headers {Nats-Last-Consumer, Nats-Last-Stream}"] --> B["js_flow_control(state, subject, headers)"]
    B --> C["js_flow_control_ack_all(consumer, lsseq, ldseq)"]
    C --> D["consumer.pending 删除 seq<=lsseq；返回 removed"]
    D --> E["retention_acked = removed + [lsseq]"]
    E --> F["js_remove_interest_message_if_acked(stream, seq)"]
    F --> G{"stream.config.retention == workqueue?"}
    G -- "是" --> H["stream.messages.remove(seq)"]
    H --> I["first_seq = 下一个消息序号或 last_seq+1；first_ts 同步"]
    I --> J["STREAM.INFO：messages/first_seq/last_seq"]
    C --> K["CONSUMER.INFO：ack_floor、num_ack_pending、num_pending"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant S as WorkQueue stream store
    C->>N: CREATE WQFC（ack_policy=flow_control、flow_control=true、heartbeat=1s、max_ack_pending=2）
    C->>N: PUB s128.in ×5
    N-->>C: delivery 1、2
    N-->>C: 100 FlowControl Request
    C->>N: PUB reply，headers 2/2
    N->>N: processAckMsg(2,2,1) AckAll in place → floor 2/2，删除 pending 1、2
    N->>S: ackMsg(2) + ackMsg(1)
    S-->S: 移除消息 1、2；messages=3、first=3、last=5
    N-->>C: delivery 3、4
    N-->>C: 100 FlowControl Request
    C->>N: PUB reply，headers 4/4
    N->>N: AckAll floor 4/4；删除 pending 3、4
    N->>S: ackMsg(4) + ackMsg(3)
    S-->S: 移除消息 3、4；messages=1、first=5、last=5
    N-->>C: delivery 5
    N-->>C: 100 Idle Heartbeat + 100 FlowControl Request
    C->>N: PUB reply，headers 5/5
    N->>N: AckAll floor 5/5；pending 清空
    N->>S: ackMsg(5)
    S-->S: 移除消息 5；messages=0、first=6、last=5
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant D as js_push_deliver / js_push_flow_deliver_account
    participant F as js_flow_control
    participant R as js_remove_interest_message_if_acked
    C->>D: PUB s128.in ×5
    D-->>C: delivery 1、2
    D-->>C: 100 FlowControl Request（第 2 条后 pending=2 达 maxp）
    C->>F: PUB $JS.FC...，headers 2/2
    F->>F: js_flow_control_ack_all → floor 2/2；pending 删除 1、2；返回 [1,2]
    F->>R: retention ack 1、2、2
    R->>R: workqueue 分支删除 stream.messages[1]、[2]；first_seq=3
    F->>D: js_push_deliver → delivery 3、4；第 4 条后 FC
    D-->>C: 100 FlowControl Request
    C->>F: PUB $JS.FC...，headers 4/4
    F->>F: floor 4/4；pending 删除 3、4
    F->>R: workqueue 删除消息 3、4；first_seq=5
    F->>D: js_push_deliver → delivery 5（pending=1）
    D-->>C: 100 Idle Heartbeat + 心跳后 FC 请求
    C->>F: PUB $JS.FC...，headers 5/5
    F->>F: floor 5/5；pending 删除 5
    F->>R: workqueue 删除消息 5；first_seq=6，last_seq=5
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`workqueue_flow_control_ack_all_removes_messages_match_reference_nats_server`：

- 官方 async-nats 创建 WorkQueue stream `S128`（memory），push 消费者 `WQFC`：
  `ack_policy=FlowControl`、`flow_control=true`、`idle_heartbeat=1s`、
  `max_ack_pending=2`、`deliver_subject=s128deliver`；发布 5 条小消息。
- 客户端对每个 FC 请求以已交付的 `Last-Consumer`/`Last-Stream` 头回复。
- 事件结果：`deliveries=[1,2,3,4,5]`；FC 请求出现在交付 2/4/5 条后；响应后
  `floor_after_response=[2,4,5]`；`stream_messages_after_response=[3,1,0]`；
  `stream_first_after_response=[3,5,6]`；`stream_last_after_response=[5,5,5]`；
  最终 CONSUMER.INFO 为 delivered 5/5、ack_floor 5/5、num_pending=0、
  num_ack_pending=0、num_redelivered=0；最终 STREAM.INFO 为 messages=0、
  first_seq=6、last_seq=5。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52632754179、标签 `v0.491.0` run 52632763765 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅验证 WorkQueue retention、单消费者、memory、默认账户 `$G`、小消息、
  `max_ack_pending=2`、`idle_heartbeat=1s` 的 FC AckAll 消息移除；未验证
  Interest retention、多消费者/多过滤、file store、集群。
- 未覆盖 pause/inactive、missed heartbeat/重连、priority/rate limit、动态更新
  与重载、删除/reset 定时器、fcsz 精细扩展/窗口半满+pending 组合、批量预选
  精确窗口截断、集群/leaf/gateway、API 412、多账户/tier、mirror/source、
  域切换、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
