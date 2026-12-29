# S129 JetStream Interest retention 下两个 ack_policy=flow_control 消费者的 FC AckAll 消息移除

**范围**：v0.492.0。上游依据：`server/stream.go` 的 InterestPolicy
`ackMsg`/`needAck` 语义（消息仅在没有任何感兴趣的消费者仍需要 ACK 时移除）；
`server/consumer.go` 中消费者无 `FilterSubject`/`FilterSubjects` 时匹配全部主题；
`processFlowControl` 的 AckAll 通过 `processAckMsg` 在单机 `ackInPlace` 下对
`sseq` 与被删除 pending 序号调用 `mset.ackMsg`。本轮同时修复 nats-rs 中
Interest retention 的过滤匹配：空 `filter_subjects` 应匹配全部主题，而不是不匹配。

## 上游行为

- Interest retention 发布：只要有任一消费者的过滤匹配该主题（无过滤＝匹配全部），
  消息就写入流存储；否则跳过存储但推进流序号。
- Interest retention 确认：消息在所有“感兴趣消费者”都不再需要 ACK
  （`needAck == false`）后才从流中移除。
- 两个 `ack_policy=flow_control` 消费者 CA/CB（均无过滤、`max_ack_pending=10`、
  `idle_heartbeat=1s`）各收到 2 条消息；CA 通过 FC 响应头 AckAll 2/2 后，CA
  floor 2/2，但 CB 仍有 pending，消息保留（messages=2、first=1、last=2）；
  CB 再通过 FC 响应头 AckAll 2/2 后，CB floor 2/2，消息全部移除
  （messages=0、first=3、last=2）。
- 两个消费者的 CONSUMER.INFO 均为 delivered 2/2、ack_floor 2/2、
  num_pending=0、num_ack_pending=0、num_redelivered=0。

| 上游 | nats-rs |
|---|---|
| 无过滤消费者匹配全部主题 | 修复 `js_store_message` 的 `has_interest`：改用 `js_subject_matches_filters(subject, &consumer.filter_subjects)`（空过滤匹配全部） |
| Interest 移除时判断是否需要 ACK | 修复 `js_remove_interest_message_if_acked`：对每个消费者使用 `js_subject_matches_filters`，空过滤消费者视为对全部主题感兴趣 |
| FC 响应头 AckAll | `js_flow_control_ack_all`（S126）+ `js_flow_control` 对删除序号与 `lsseq` 调用 `js_remove_interest_message_if_acked` |
| 多消费者 floor/pending | 各消费者独立 `pending`/`ack_floor`；Interest 移除要求所有消费者的 `ack_floor >= seq` 或已交付且无 pending |

## 1. 业务流程图

```mermaid
flowchart LR
    A["Interest stream S129 + CA、CB 两个 flow_control 消费者（无过滤）"] --> B["发布 2 条消息 → 两消费者都可匹配，消息写入存储"]
    B --> C["CA、CB 各交付 1、2"]
    C --> D["CA 心跳后 FC 请求 → 响应头 2/2 → CA floor 2/2"]
    D --> E["CB 仍有 pending → 流消息保留：messages=2、first=1、last=2"]
    E --> F["CB 心跳后 FC 请求 → 响应头 2/2 → CB floor 2/2"]
    F --> G["两个消费者都不再需要 ACK → 移除消息 1、2"]
    G --> H["messages=0、first=3、last=2；两消费者 2/2"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["PUB s129.in：消息主题"] --> B{"存在任一 consumer 的 filter_subjects 匹配主题?"}
    B -- "否（无消费者或无匹配过滤）" --> C["兴趣跳过存储：推进 next_seq/last_seq，first=seq+1"]
    B -- "是" --> D["写入 stream.messages"]
    E["CA 的 FC 响应头 AckAll 2/2"] --> F["CA：floor 2/2、pending 清空"]
    F --> G["js_remove_interest_message_if_acked：对每条消息检查所有 consumer"]
    G --> H{"每个 consumer：不感兴趣 或 ack_floor>=seq 或 已交付且无 pending?"}
    H -- "否（CB pending 含 seq）" --> I["保留消息"]
    H -- "是" --> J["移除消息；更新 first_seq/first_ts"]
    K["CB 的 FC 响应头 AckAll 2/2"] --> L["CB：floor 2/2、pending 清空"]
    L --> G
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["stream.config.retention=interest"] --> B["js_store_message：has_interest = any js_subject_matches_filters(subject, consumer.filter_subjects)"]
    B --> C["messages[1]、messages[2]"]
    D["CA FC 响应头 2/2"] --> E["js_flow_control_ack_all(CA, 2, 2)"]
    E --> F["CA.ack_floor=2/2；CA.pending 删除 1、2"]
    F --> G["js_remove_interest_message_if_acked(seq 1、2)"]
    G --> H{"所有 consumers 均满足：空过滤→感兴趣；CA floor 2；CB pending 含 1、2"}
    H -- "CB 仍需要 ACK" --> I["messages 保留 2/1/2"]
    J["CB FC 响应头 2/2"] --> K["CB.ack_floor=2/2；CB.pending 删除 1、2"]
    K --> G
    G --> L["全部 consumer 不再需要 ACK → messages 删除 → 0/3/2"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant S as Interest stream store
    C->>N: CREATE S129 retention=interest（memory）
    C->>N: CREATE CA（ack_policy=flow_control、heartbeat=1s、max_ack_pending=10）
    C->>N: CREATE CB（同上）
    C->>N: PUB s129.in ×2
    N->>S: 两个消费者都感兴趣 → 存储消息 1、2
    N-->>C: CA delivery 1、2；CB delivery 1、2
    N-->>C: CA 100 FlowControl Request（心跳）
    C->>N: PUB CA FC reply，headers 2/2
    N->>N: AckAll floor 2/2；CA pending 清空
    N->>S: ackMsg(2)、ackMsg(1) → CB 仍需要 ACK → 保留
    N-->>C: CB 100 FlowControl Request（心跳）
    C->>N: PUB CB FC reply，headers 2/2
    N->>N: AckAll floor 2/2；CB pending 清空
    N->>S: ackMsg(2)、ackMsg(1) → 无消费者需要 ACK → 删除消息 1、2
    S-->S: messages=0、first=3、last=2
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant P as js_store_message
    participant F as js_flow_control / js_flow_control_ack_all
    participant R as js_remove_interest_message_if_acked
    C->>P: PUB s129.in ×2
    P->>P: has_interest = any js_subject_matches_filters（空过滤匹配全部）= true
    P->>P: 存储 messages[1]、messages[2]
    C->>F: CA FC 响应头 2/2
    F->>F: CA floor 2/2；CA pending 删除 1、2
    F->>R: retention ack 1、2、2
    R->>R: CA 满足；CB：空过滤匹配主题且 pending 含 1、2 → 保留
    C->>F: CB FC 响应头 2/2
    F->>F: CB floor 2/2；CB pending 删除 1、2
    F->>R: retention ack 1、2、2
    R->>R: 所有 consumer 满足 → 删除 messages[1]、[2]；first_seq=3
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`interest_flow_control_ack_all_removes_messages_match_reference_nats_server`：

- 官方 async-nats 创建 Interest retention stream `S129`（memory），两个 push 消费者
  `CA`/`CB`（`ack_policy=FlowControl`、`flow_control=true`、`idle_heartbeat=1s`、
  `max_ack_pending=10`、无过滤），发布 2 条小消息。
- 客户端先处理 CA：收到 delivery [1,2] 与心跳后的 100 FlowControl Request，以
  `Nats-Last-Consumer=2`/`Nats-Last-Stream=2` 头回复；记录 stream state；
  再处理 CB：以 2/2 头回复其 FC 请求。
- 事件结果：`a`/`b` 均为 `deliveries=[1,2]`、`fc_after_deliveries=2`、
  `floor_after_response=2`；`stream_after_a_ack` 为 messages=2、first=1、last=2；
  `stream_after_b_ack` 为 messages=0、first=3、last=2；`final_a`/`final_b` 均为
  delivered 2/2、ack_floor 2/2、num_pending=0、num_ack_pending=0、
  num_redelivered=0。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52638125527、标签 `v0.492.0` run 52638134775 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅验证两个无过滤 `flow_control` 消费者、Interest retention、memory、默认账户
  `$G`、2 条小消息、heartbeat=1s、max_ack_pending=10 的 FC AckAll 消息移除。
- 未验证不同/重叠过滤、多主题、queue 订阅、超过 2 个消费者、file store、集群。
- 未覆盖 pause/inactive、missed heartbeat/重连、priority/rate limit、动态更新
  与重载、删除/reset 定时器、fcsz 精细扩展/窗口半满+pending 组合、批量预选
  精确窗口截断、集群/leaf/gateway、API 412、多账户/tier、mirror/source、
  域切换、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
