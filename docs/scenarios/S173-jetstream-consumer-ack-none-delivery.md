# S173 JetStream 消费者 ack_policy=none 交付语义

**范围**：v0.536.0。修复 S172 测试中发现的既有差异：`ack_policy=none` 的 pull consumer 候选不交付；并修正同类的 push ack-none `ack_floor` 与"consumer 创建时已有订阅兴趣不驱动历史交付"问题：

- **pull ack-none 名额**：上游 `if o.maxp > 0 && len(o.pending) >= o.maxp`，`max_ack_pending=0` 表示无限制；候选 `available_ack_slots = max_ack_pending - active_pending` 把 0 当作零名额，导致 `ack_policy=none`（config 中 `max_ack_pending` 省略/0）的 pull consumer 永不交付。改为 `ack_policy == "none"` 时可用名额为 `usize::MAX`（其余情况维持上限计算）。
- **pull ack-none 状态**：交付时不写入 `pending`（上游 `AckNone` 不 `trackPending`）；按上游 `if ap == AckNone { o.adflr = dseq; o.asflr = seq }` 将 `ack_floor.consumer_seq/stream_seq` 置为本次交付的 consumer/stream 序号（候选此前不会更新 ack floor）；`num_pending` 由 `next_seq` 计算，交付后归零；`num_ack_pending`/`num_redelivered` 保持 0。交付消息仍携带 ACK reply subject（上游 `deliverMsg` 对 ack-none 同样预计算并设置 `pmsg.reply = ackReply`；候选沿用 `ack_reply_subject`，仅不再产生 pending）。
- **push ack-none 状态**：push 路径原本对 `ack_none` 跳过 `pending.insert`，但未更新 ack floor；现对每次 ack-none 交付同样将 `ack_floor.consumer_seq/stream_seq` 置为交付值。（上游 `deliverMsg` 中 `AckNone` 分支同步 `adflr/asflr`。）
- **push consumer 创建时已有兴趣**：上游新建 push consumer 会绑定现有 deliver_subject 订阅并开始交付已有消息；候选仅设置 `push_bound_at_creation` 后直接返回，没有调用 `js_push_deliver`，因此"先订阅、后创建 push consumer"时历史消息要等到下一次发布/信号才交付（下次信号后一次补发全部）。现创建流程在插入 consumer 后若 `push_bound_at_creation` 为真立即调用 `js_push_deliver`。
- 以上修改均在 [src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)：`js_consumer_next`（pull：ack_none 名额/交付状态）、`js_push_deliver`（push：ack none ack floor）、CONSUMER.CREATE 处理器（创建后按绑定兴趣触发交付）。

## 1. 业务流程图

```mermaid
flowchart LR
    A["pull MSG.NEXT 请求（ack_policy=none）"] --> B{"ack_policy none?"}
    B -- "是" --> C["可用名额 = usize::MAX（max_ack_pending=0 不是零名额）"]
    B -- "否" --> D["max_ack_pending - active_pending"]
    C --> E["按 next_seq 选择消息并交付"]
    D --> E
    E --> F{"ack_none?"}
    F -- "是" --> G["不写 pending；ack_floor = delivered；消息仍带 ACK reply"]
    F -- "否" --> H["写 pending 并按策略跟踪"]
    G --> I["num_pending 按 next_seq 归零；再次拉取无消息 404"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_consumer_next"] --> B["读取 consumer config ack_policy"]
    B --> C["ack_none ?"]
    C -- "是" --> D["available_ack_slots = usize::MAX"]
    C -- "否" --> E["available_ack_slots = max_ack_pending - active_pending"]
    D --> F["新消息交付循环"]
    E --> F
    F --> G["delivered_consumer_seq/stream_seq 递增"]
    G --> H{"ack_none?"}
    H -- "是" --> I["ack_floor = delivered；跳过 pending"]
    H -- "否" --> J["插入 JsPending"]
    I --> K["deliver_js_message(reply=ack_subject)"]
    J --> K
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["consumer config：ack_policy=none、max_ack_pending 省略（0）"] --> Q["js_consumer_next / js_push_deliver"]
    Q --> R["交付消息：subject/payload/reply（$JS.ACK）"]
    Q --> S["consumer 状态：delivered/ack_floor 递增，pending 为空"]
    S --> T["CONSUMER.INFO：delivered=2/2、ack_floor=2/2、num_pending=0、num_ack_pending=0"]
    R --> U["再次拉取：404 No Messages（消息不重投）"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant K as consumer
    C->>S: PUB s173a.one / s173a.two（带 reply）
    S-->>C: PubAck
    C->>S: CONSUMER.CREATE pull ack_policy=none
    S-->>C: consumer_info（num_pending=2）
    C->>S: MSG.NEXT batch=2 no_wait
    S->>K: deliverMsg（AckNone：adflr=dseq, asflr=seq；无 pending）
    K-->>C: 两条消息（original subject + reply $JS.ACK）
    C->>S: CONSUMER.INFO
    S-->>C: delivered 2/2、ack_floor 2/2、num_pending 0、num_ack_pending 0
    C->>S: MSG.NEXT batch=1 no_wait
    S-->>C: 404 No Messages
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant K as js_consumer_next
    C->>S: PUB s173a.one / s173a.two（带 reply）
    S-->>C: PubAck
    C->>S: CONSUMER.CREATE pull ack_policy=none
    S-->>C: consumer_info（num_pending=2）
    C->>S: MSG.NEXT batch=2 no_wait
    S->>K: ack_none → slots=usize::MAX；交付时 ack_floor=delivered，不写 pending
    K-->>C: 两条消息（original subject + reply $JS.ACK）
    C->>S: CONSUMER.INFO
    S-->>C: delivered 2/2、ack_floor 2/2、num_pending 0、num_ack_pending 0
    C->>S: MSG.NEXT batch=1 no_wait
    S-->>C: 404 No Messages
```

## 6. 上游依据与对应表

| 检查/行为 | nats-server v2.15.4 | nats-rs v0.536.0 |
| --- | --- | --- |
| ack-none 名额 | `o.maxp > 0 && len(o.pending) >= o.maxp` 才限流；ack none 下 `maxp=0` 无限制 | `ack_none → usize::MAX` |
| ack-none pending | `deliverMsg`: `if ap == AckNone { o.adflr = dseq; o.asflr = seq } else { trackPending }` | 不写 pending；ack_floor=delivered |
| ack-none reply | `ackReply = o.ackReply(...)` 与 ap 无关，交付消息含 reply | 沿用 `ack_reply_subject`（reply_present=true） |
| delivered/num_pending | `updateDelivered` 推进；`num_pending` 由 next_seq 计算 | 同（交付后 0） |
| 再次拉取 | next_seq 之后无消息 → 404 No Messages（状态帧 subject 为 inbox） | 同 |
| push ack-none | 交付同样推进 ack_floor，不跟踪 pending | 新增 ack_floor 更新 |
| 创建时已有兴趣 | 绑定 deliver_subject 现有订阅并立即开始交付历史消息 | 创建后 `push_bound_at_creation` 为真调用 `js_push_deliver` |
| 后续发布 | 新消息信号驱动交付 | 既有 `js_push_new_messages`/信号路径 |
| ack-none 与 WorkQueue | 上游以 500/10052 拒绝（AckNone + WorkQueue） | 既有/不在本轮探针 |

## 7. 验证

官方 async-nats 客户端（1 个 normalized event）：

- **pull ack-none（S173A / C173A）**：
  - 创建 memory stream S173A（subjects `s173a.>`），发布 `s173a.one`=`p1`、`s173a.two`=`p2`；
  - 创建 durable pull `C173A`（`deliver_policy=all`、`ack_policy=none`）；创建后 INFO：`delivered 0/0`、`ack_floor 0/0`、`num_pending 2`、`num_ack_pending 0`、`num_redelivered 0`、`num_waiting 0`、config 无 `max_ack_pending`；
  - `MSG.NEXT batch=2 no_wait` → 交付 `s173a.one/p1`、`s173a.two/p2`（均 `reply_present=true`、无 status）；
  - 交付后 INFO：`delivered 2/2`、`ack_floor 2/2`、`num_pending 0`、`num_ack_pending 0`、`num_redelivered 0`；
  - 再次 `MSG.NEXT batch=1 no_wait` → 单条 404 状态帧（`status=404`、空 payload、无 reply；subject 为随机 inbox，归一化为 null）；INFO 保持 2/2；
  - 发布 `s173a.three`=`p3` → INFO：`delivered 2/2`、`ack_floor 2/2`、`num_pending 1`；`MSG.NEXT batch=1 no_wait` → 交付 `s173a.three/p3`（`reply_present=true`）；INFO：`delivered 3/3`、`ack_floor 3/3`、`num_pending 0`。
- **push ack-none（S173B / C173B）**：
  - 创建 memory stream S173B（subjects `s173b.>`），发布 `s173b.one`=`q1`、`s173b.two`=`q2`；先订阅 deliver subject `s173deliver`，再创建 durable push `C173B`（`deliver_subject=s173deliver`、`deliver_policy=all`、`ack_policy=none`）；
  - 创建后 2 秒内交付 `s173b.one/q1`、`s173b.two/q2`（均 `reply_present=true`）；INFO：`delivered 2/2`、`ack_floor 2/2`、`num_pending 0`；
  - 发布 `s173b.three`=`q3` → 交付 `s173b.three/q3`；INFO：`delivered 3/3`、`ack_floor 3/3`、`num_pending 0`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致（INFO 比较 consumer_seq/stream_seq，忽略 `last_active` 时间戳）。
- **托管CI核验**：v0.536.0 原生 Windows `main` run 52932490985、标签 `v0.536.0` run 52932500731 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S173 及全部 581 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、memory stream、raw CREATE/INFO、官方 async-nats 核心订阅/request、durable pull 与 durable push、`ack_policy=none`、`deliver_policy=all`、`max_ack_pending` 缺省（0）；仅验证一个 pull consumer 与一个 push consumer。
- 未验证/未实现：ack-none 与 `deliver_policy=last/new/last_per_subject/by_start_*` 组合、带 filter 的 ack-none、ephemeral ack-none、ack-none + WorkQueue（上游拒绝，候选既有）、`headers_only`/headers/flow control/rate limit/idle heartbeat/priority 组与 ack-none 交互、`max_ack_pending>0` 且 ack-none 的配置错误、pull 等待（无 no_wait）与 ack-none、`+NXT` 等 ACK 类控制帧在 ack-none 下的行为、file 存储、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者。
- 未覆盖 S172/S171/S170/S169/S168/S167/S166/S165/S164/S163/S162/S161/S160/S159/S158/S157/S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
