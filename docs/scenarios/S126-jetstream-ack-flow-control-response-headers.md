# S126 JetStream ack_policy=flow_control 的 FC 响应头 AckAll 与 pending 触发 FC

**范围**：v0.489.0。上游依据：`server/consumer.go` 的
`processFlowControl`（解析 `Nats-Last-Consumer` / `Nats-Last-Stream` 后调用
`processAckMsg(lsseq, ldseq, 1, _EMPTY_, false)`）、`processAckMsgLocked` 的
AckAll 分支、`needFlowControl` 的
`fcid==empty && AckFlowControl && maxp>0 && len(pending)>=maxp` 条件，以及交付
循环心跳分支在 `AckFlowControl && len(pending)>0 && fcid==empty` 时调用
`sendFlowControl()`。对应上游常量 `JSLastConsumerSeq`/`JSLastStreamSeq`。

## 上游行为

- 只有 subject 等于当前 `o.fcid` 的 FC 响应才生效；错误 fcid 被忽略（S124 已覆盖）。
- 有效响应先做窗口更新：`maxpb` 翻倍（上限 `pblimit`）、`pbytes -= fcsz`、
  清空 `fcid/fcsz`，再唤醒交付。
- 当消费者 `AckFlowControl` 且响应头存在时：
  - `Last-Stream = parseInt64("Nats-Last-Stream")`；仅当 `> 0` 才处理 ACK；
  - `Last-Consumer = parseInt64("Nats-Last-Consumer")`；`<= 0` 时按 0 处理；
  - 以 `(lsseq, ldseq)` 执行 AckAll（`dc=1`、无 reply）。
- AckAll 语义：
  - 若 `dseq <= adflr` 或 `sseq <= asflr` → 无操作；
  - 否则 `adflr, asflr = dseq, sseq`（`dseq` 若 `pending[sseq]` 存在则取该
    pending 记录的原交付序号）；
  - 删除所有 `pending` 中 `seq <= sseq` 的条目（及对应的 redelivery 队列）；
  - 若删除后 `pending` 为空，则 floor 回落到消费者已交付位置
    `dseq-1, sseq-1`；
  - 对 Interest/WorkQueue retention，还要 ack `sseq` 以及被删除的 pending 序号，
    以移除对应消息。
- 触发条件：`needFlowControl` 除窗口半满外，`AckFlowControl` 且
  `pending.len() >= max_ack_pending` 时也会发送 FC 请求；心跳到点时若
  `pending` 非空且无未完成的 FC 请求，发送 FC 请求。
- S126 覆盖：FC 响应头 AckAll、pending 达 maxp 触发 FC、心跳触发 FC
  （`idle_heartbeat=1s` 默认）。**未覆盖**：心跳大于 1s 时独立的 1s EOS 定时器
  （`ackFlowControlEOSDelay`）、窗口半满与 pending 同时满足时的 `fcsz` 扩展、
  批量预选多消息的精确窗口截断等。

| 上游 | nats-rs |
|---|---|
| FC 响应头解析 | `publish_client_message` 把 `headers` 传给 `js_flow_control(state, subject, headers)`；`js_header_value` 解析两个头 |
| AckAll floor 推进 | `js_flow_control_ack_all`：`effective_consumer_seq` 取 `pending[sseq]` 的 consumer_seq 或头值；设置 floor；删除 `pending <= sseq`；pending 空则回落到 delivered 计数 |
| retention ack | 对被删除 pending 序号与 `lsseq` 调用 `js_remove_interest_message_if_acked` |
| pending 触发 FC | `js_push_flow_deliver_account(..., pending_after)` 用 `pending.len() - pending_after` 逐条对齐上游 `len(pending)>=maxp`，fcid 为空时发送 FC 请求 |
| 心跳触发 FC | `js_push_heartbeats` 在发送 Idle Heartbeat 后，若 `AckFlowControl`、pending 非空且 fcid 为空，发送 `100 FlowControl Request` 并设置 `flow_fc_id`/`flow_fc_bytes` |

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 ACKFC：ack_policy=flow_control、max_ack_pending=2、heartbeat=1s"] --> B["发布 5 条消息"]
    B --> C["交付 1、2；pending=2 达到 maxp → 发送 FC 请求"]
    C --> D["客户端回 FC：Nats-Last-Consumer=2、Nats-Last-Stream=2"]
    D --> E["AckAll floor=2/2；交付 3、4；再次达到 maxp → FC 请求"]
    E --> F["客户端回 FC：4/4 → floor=4/4；交付 5"]
    F --> G["pending=1 未达 maxp；心跳到点后发送 FC 请求"]
    G --> H["客户端回 FC：5/5 → floor=5/5、num_ack_pending=0"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["收到 $JS.FC.* 响应"] --> B{"subject == 当前 flow_fc_id?"}
    B -- "否" --> C["忽略：不更新窗口、不 ACK"]
    B -- "是" --> D["窗口：maxpb=min(maxpb*2, pblimit)；pbytes-=fcsz；清 fcid/fcsz"]
    D --> E{"ack_policy=flow_control 且 Last-Stream > 0?"}
    E -- "否" --> F["仅窗口更新，唤醒交付"]
    E -- "是" --> G["ldseq = Last-Consumer<=0 ? 0 : Last-Consumer"]
    G --> H{"ldseq <= ack_floor_consumer 或 lsseq <= ack_floor_stream?"}
    H -- "是" --> F
    H -- "否" --> I["floor = (ldseq 或 pending[lsseq].consumer_seq, lsseq)"]
    I --> J["删除 pending 中 seq<=lsseq 的条目"]
    J --> K{"pending 为空?"}
    K -- "是" --> L["floor = delivered 计数（dseq-1, sseq-1）"]
    K -- "否" --> M["保留 floor 在 lsseq"]
    L --> N["retention ack：lsseq + 被删除序号"]
    M --> N
    N --> O["js_push_deliver 交付剩余消息"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["客户端 PUB FC 响应：headers {Nats-Last-Consumer, Nats-Last-Stream}"] --> B["publish_client_message(headers)"]
    B --> C["js_header_value 解析两个 i64"]
    C --> D["js_flow_control(state, subject, headers)"]
    D --> E{"fcid 匹配"}
    E -- "是" --> F["窗口：flow_window_bytes*=2、flow_pending_bytes-=flow_fc_bytes、清 flow_fc_id"]
    F --> G["js_flow_control_ack_all(consumer, lsseq, ldseq)"]
    G --> H["ack_floor_consumer_seq / ack_floor_stream_seq"]
    H --> I["consumer.pending 删除 <= lsseq"]
    I --> J{"pending 空?"}
    J -- "是" --> K["floor=delivered_consumer_seq/delivered_stream_seq"]
    J -- "否" --> L["floor=(lsseq, ldseq)"]
    K --> M["js_remove_interest_message_if_acked(seq)"]
    L --> M
    M --> N["js_push_deliver → 新交付/FC 请求"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    C->>N: CREATE ACKFC（flow_control=true、ack_policy=flow_control、max_ack_pending=2、heartbeat=1s）
    C->>N: PUB s126.in ×5
    N-->>C: delivery 1、2（v1 ACK reply）
    N-->>C: 100 FlowControl Request（reply=$JS.FC.S126.ACKFC.<rand>）
    C->>N: PUB reply，headers Nats-Last-Consumer=2, Nats-Last-Stream=2
    N->>N: processFlowControl → processAckMsg(2,2,1) AckAll → floor 2/2
    N-->>C: delivery 3、4
    N-->>C: 100 FlowControl Request
    C->>N: PUB reply，headers 4/4
    N->>N: AckAll floor 4/4
    N-->>C: delivery 5
    N-->>C: 100 Idle Heartbeat（无 reply）
    N-->>C: 100 FlowControl Request（pending=1、fcid 空）
    C->>N: PUB reply，headers 5/5
    N->>N: AckAll floor 5/5，num_ack_pending=0
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant D as js_push_deliver / js_push_flow_deliver_account
    participant F as js_flow_control
    participant H as js_push_heartbeats
    C->>D: PUB s126.in ×5
    D-->>C: delivery 1、2
    D->>D: pending_after 对齐：第 2 条后 pending=2>=maxp → 生成 FC fcid
    D-->>C: 100 FlowControl Request
    C->>F: PUB $JS.FC.S126.ACKFC.<vc>，headers 2/2
    F->>F: js_flow_control_ack_all → floor 2/2；pending 清空
    F->>D: js_push_deliver → delivery 3、4；第 4 条后 FC
    D-->>C: 100 FlowControl Request
    C->>F: PUB $JS.FC...，headers 4/4 → floor 4/4
    F->>D: js_push_deliver → delivery 5（pending=1）
    H->>C: 100 Idle Heartbeat
    H->>D: flow_control && pending>0 && fcid 空 → 发送 FC，设置 flow_fc_id/flow_fc_bytes
    D-->>C: 100 FlowControl Request
    C->>F: PUB $JS.FC...，headers 5/5 → floor 5/5、num_ack_pending=0
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`ack_flow_control_response_headers_ack_all_match_reference_nats_server`：

- 官方 async-nats typed push consumer `ACKFC`：`ack_policy=FlowControl`、
  `flow_control=true`、`idle_heartbeat=1s`、`max_ack_pending=2`、`deliver_subject=s126deliver`；
  发布 5 条小消息 `s126.in`。
- 客户端订阅交付主题，收到 100 FlowControl Request 时读取已收到的最后一条
  delivery 的 stream/consumer 序号，以 `Nats-Last-Consumer`/`Nats-Last-Stream`
  头回复其 reply 主题。
- 事件结果：`deliveries=[1,2,3,4,5]`；FC 请求出现在已交付 2、4、5 条之后；
  每次响应后 `ack_floor_stream_seq` 依次为 2、4、5；最终 CONSUMER.INFO
  `delivered=5/5`、`ack_floor=5/5`、`num_pending=0`、`num_ack_pending=0`、
  `num_redelivered=0`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52620683276、标签 `v0.489.0` run 52620692373 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅实现 FC 响应头 AckAll、pending 达 `max_ack_pending` 触发 FC 与心跳触发 FC；
  **未实现**心跳大于 1s 时 1s 的 EOS 定时器（`ackFlowControlEOSDelay`）、
  `fcsz` 扩展/窗口半满与 pending 同时满足的精细组合、批量预选多消息的精确窗口截断。
- 仅验证单消费者、memory、默认账户 `$G`、小消息（未触及 2MB 窗口）、
  Limits retention；未验证 Interest/WorkQueue retention 下的 FC AckAll 消息移除。
- 未覆盖 missed heartbeat/重连、pause/priority/rate limit、动态配置更新/重载、
  删除/reset 定时器、file store、集群/leaf/gateway、API 412、多账户/tier、
  mirror/source、域切换、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
