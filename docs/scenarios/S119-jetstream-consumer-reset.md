# S119 JetStream `CONSUMER.RESET` 重置交付状态

**范围**：v0.482.0。上游依据：`server/consumer.go` 的
`processResetReq`/`resetStartingSeqLocked`/`resetLocalStartingSeq`、
`server/jetstream_api.go` 的 `JSApiConsumerResetRequest`/
`JSApiConsumerResetResponse`，以及官方 async-nats 0.53.0 的 typed
`consumer.reset()`（`server_2_14` feature）。

## 上游行为

- 消费者在 `$JS.API.CONSUMER.RESET.<stream>.<consumer>` 上提供服务；该
  订阅只在消费者存在时存在，因此缺失 stream/consumer 时请求无响应（超时）。
- 请求体可以为空；否则按 Go `json.Unmarshal` 解析为
  `JSApiConsumerResetRequest { Seq uint64 "seq" }`。未知字段忽略，
  非 JSON 或类型错误返回 `400/10025 invalid JSON: ...`。
- `seq == 0`（空体/`{}`/`null`/`{"seq":0}`）表示重置到
  `ack_floor.stream_seq + 1`；`seq > 0` 的允许性：
  - `deliver_policy=all`：总是允许；
  - `deliver_policy=by_start_sequence`：`seq >= opt_start_seq`，否则
    `invalid reset: below start seq`；
  - `deliver_policy=by_start_time`：`seq >= store.GetSeqFromTime(opt_start_time)`，
    否则 `invalid reset: below start time`；
  - 其余策略（`new`/`last`/`last_per_subject` 等）：`invalid reset: not allowed`。
- 重置序号最小为 1。重置后：
  - 清空 pending/redelivery 队列；
  - 下一个 stream 序号 = 重置序号；
  - delivered stream seq = 重置序号 - 1，delivered consumer seq = 0；
  - ack floor stream seq = 重置序号 - 1，ack floor consumer seq = 0；
  - 清空 last delivery/ack active 时间；
  - `last_per_subject` 消费者的 skip list 重新按当前 stream 计算，只保留
    “最后一条 per subject”序号中 `>= reset_seq` 的部分，resume 设为列表
    最后一项；
  - 重新计算 pending 并唤醒投递。
- 成功响应类型为
  `io.nats.jetstream.api.v1.consumer_reset_response`，包含刷新后的
  `ConsumerInfo` 字段与 `reset_seq`。错误响应使用同 type，带
  `error { code: 400, err_code: 10204, description: "invalid reset: ..." }`
  与 `reset_seq: 0`。
- 官方 async-nats `consumer.reset(Some(n))` 发送 `seq=n`；`reset(None)`
  发送 `seq=0`，成功后更新消费者缓存的 info。

| 上游 | nats-rs |
|---|---|
| `$JS.API.CONSUMER.RESET.<stream>.<consumer>` | `handle_js_api` 新增 `CONSUMER.RESET.` 分支；默认/domain API 规范化共用 |
| 空体/JSON 请求解析 | `js_parse_consumer_reset_request`：空体/`null`/缺失/零 `seq` → 0；非对象/错误字段类型 → `400/10025` |
| deliver policy 起点校验 | `js_consumer_reset_sequence`：0 → ack floor+1；all / by_start_sequence / by_start_time 校验；其余返回 not allowed；最小 1 |
| 重置交付状态 | 清空 pending、next_seq=reset_seq、delivered/ack floor 按上游重置、清空 last active、唤醒 push/pull |
| `last_per_subject` skip list | 重建当前“每个 subject 最后一条”序号，过滤 `< reset_seq`，resume 为列表末项 |
| 响应 | `js_consumer_json(..., "consumer_reset_response")` + `reset_seq`；错误 helper 带 `reset_seq: 0` |

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 S119 memory stream 并发布 one/two/three"] --> B["创建 pull C1，拉取 one 并 ACK → ack floor 1"]
    B --> C["typed reset(Some(2)) → reset_seq=2，重投 two"]
    C --> D["ACK two → ack floor 2；typed reset(None) → reset_seq=3"]
    D --> E["拉取 three 并 ACK → ack floor 3"]
    E --> F["by_start_sequence C2：reset 1 报 below start seq，reset 2 成功"]
    F --> G["new C3：显式 reset 2 报 not allowed"]
    G --> H["last_per_subject L1：拉取 a2；reset 1 报 not allowed；reset(None) 后重投 b2"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["CONSUMER.RESET 请求"] --> B{"stream/consumer 存在?"}
    B -- "否" --> C["无响应（与上游 per-consumer 订阅一致）"]
    B -- "是" --> D["解析空体/JSON seq"]
    D -- "解析错误" --> E["400/10025 invalid JSON"]
    D -- "成功" --> F{"seq == 0?"}
    F -- "是" --> G["seq = ack_floor.stream_seq + 1"]
    F -- "否" --> H{"deliver_policy"}
    H -- "all" --> I["允许"]
    H -- "by_start_sequence" --> J{"seq < opt_start_seq?"}
    J -- "是" --> K["400/10204 below start seq"]
    J -- "否" --> I
    H -- "by_start_time" --> L{"seq < GetSeqFromTime?"}
    L -- "是" --> M["400/10204 below start time"]
    L -- "否" --> I
    H -- "其他" --> N["400/10204 not allowed"]
    G --> O["seq = max(seq, 1)"]
    I --> O
    O --> P["清 pending；next_seq=seq；delivered/ack floor 重置；last active 清空"]
    P --> Q{"last_per_subject?"}
    Q -- "是" --> R["重建 skip list：保留 last-per-subject 序号 >= seq"]
    Q -- "否" --> S["skip list 清空"]
    R --> T["响应 consumer_reset_response + reset_seq；唤醒投递"]
    S --> T
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["官方 async-nats PullConsumer.reset(Some(n)/None)"] --> B["$JS.API.CONSUMER.RESET.S119.C1，payload {seq:n}"]
    B --> C["State.js_streams[S119].consumers[C1]"]
    C --> D["ack_floor_stream_seq、config.deliver_policy、opt_start_seq/time"]
    D --> E["有效 reset_seq"]
    E --> F["consumer.pending 清空；next_seq/delivered/ack_floor/last_active 设置"]
    F --> G{"last_per_subject"}
    G -- "是" --> H["stream.messages 每个 subject 最后 seq → 过滤 >= reset_seq → skip_list/skip_resume"]
    G -- "否" --> I["skip_list 空"]
    H --> J["js_consumer_json + reset_seq"]
    I --> J
    J --> K["js_push_deliver / js_service_pull_waiters_for_stream"]
    K --> L["官方客户端读取 reset_seq 与 consumer info"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant K as consumer resetStartingSeq
    C->>N: REQUEST $JS.API.CONSUMER.MSG.NEXT.S119.C1（pull one）
    N-->>C: MSG one，ACK reply
    C->>N: PUB ACK one
    N->>K: ack floor = 1/1
    C->>N: REQUEST $JS.API.CONSUMER.RESET.S119.C1 {"seq":2}
    N->>K: seq=2 允许（DeliverAll）
    K-->>N: clear pending；next_seq=2；delivered/ack floor=1/0；consumer seq=0
    N-->>C: consumer_reset_response{reset_seq:2, ConsumerInfo{...}}
    C->>N: REQUEST $JS.API.CONSUMER.MSG.NEXT.S119.C1
    N-->>C: MSG two
    C->>N: REQUEST $JS.API.CONSUMER.RESET.S119.C1 {"seq":0}
    N->>K: seq = ack floor 2 + 1 = 3
    N-->>C: consumer_reset_response{reset_seq:3}
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant H as handle_js_api CONSUMER.RESET
    participant P as js_parse_consumer_reset_request
    participant S as js_consumer_reset_sequence/state
    participant W as js_push_deliver/js_service_pull_waiters_for_stream
    C->>H: REQUEST $JS.API.CONSUMER.RESET.S119.C1 {"seq":2}
    H->>P: 解析 seq
    P-->>H: 2
    H->>S: deliver_policy=all 允许；重置 pending/next_seq/delivered/ack_floor
    H->>H: js_consumer_json(consumer_reset_response) + reset_seq=2
    H->>W: 唤醒 push/pull 投递
    H-->>C: response{reset_seq:2, ConsumerInfo{...}}
    C->>H: REQUEST ...RESET {"seq":0}
    H->>S: seq = ack_floor_stream_seq + 1
    H-->>C: response{reset_seq:3}
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`consumer_reset_and_delivery_state_match_reference_nats_server`：

- 候选与官方 v2.15.4 各启动一个 JetStream memory store 服务；官方
  async-nats 0.53.0（启用 `server_2_14` feature）创建 `S119` stream
  （subjects `s119.>`）并发布 `one/two/three`。
- **event 1（reset_flow）**：pull consumer `C1`（deliver all、explicit）：
  - 拉取 `one`（stream seq 1）并 ACK，ack floor 1/1；
  - typed `reset(Some(2))`：`reset_seq=2`，info delivered 1/0、ack floor
    1/0、num_pending 2；
  - 拉取 `two`（seq 2）并 ACK，ack floor 2/1；
  - typed `reset(None)`：`reset_seq=3`，info delivered 2/0、ack floor 2/0、
    num_pending 1；
  - 拉取 `three`（seq 3）并 ACK，ack floor 3/1、num_pending 0。
- **event 2（policy_errors）**：
  - `C2` 为 `by_start_sequence(start_sequence=2)`：原始 reset
    `{"seq":1}` → type `consumer_reset_response`、error 400/10204
    `invalid reset: below start seq`、reset_seq 0；`{"seq":2}` →
    `error_present=false`、reset_seq 2；
  - `C3` 为 `deliver_policy=new`：原始 reset `{"seq":2}` → 400/10204
    `invalid reset: not allowed`、reset_seq 0。
- **event 3（last_per_subject）**：
  - 追加 `s119.per.a` a1、`s119.per.b` b1、`s119.per.a` a2、
    `s119.per.b` b2（stream seq 4..7）；
  - `L1` 为 `last_per_subject` + filter `s119.per.>`；
  - 初始 num_pending 2；拉取 `a2`（seq 6）并 ACK，ack floor 6/1；
  - 原始 reset `{"seq":1}` → 400/10204 `invalid reset: not allowed`；
  - typed `reset(None)`：`reset_seq=7`（ack floor 6 + 1），info delivered
    6/0、ack floor 6/0、num_pending 1；拉取 `b2`（seq 7）并 ACK，ack
    floor 7/1、num_pending 0；
  - 再次 typed `reset(None)`：`reset_seq=8`，info delivered 7/0、ack floor
    7/0、num_pending 0。
- 共 **3 个 normalized events** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52571958406、标签 `v0.482.0` run 52571970066 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅验证单账户 memory stream、pull consumer 的 `CONSUMER.RESET`：deliver
  all、by_start_sequence、new、last_per_subject 的 floor reset，以及纯
  ACK 后的状态重置与后续 pull。
- 未单独验证 push consumer 的 reset 后交付；实现复用 `js_push_deliver`
  唤醒，但本轮差分只覆盖 pull consumer。
- 未验证 `by_start_time` 的 below start time、无效 JSON/字段类型错误
  响应（实现已解析但未差分）、缺失 stream/consumer 的请求超时、`null`/
  `{}`/`{"seq":0}` 等价边界、扩展 JSON、负数/超大 seq、stream identity
  响应头。
- 未覆盖 pending redelivery/ack_wait/NAK、pause/priority/rate limit
  与 reset 的交互，多 pull batch、waiters 并发、`num_waiting` 变化。
- 未覆盖 file store、集群/leaf/gateway、API level 412、多账户/tier、
  mirror/source、域切换、动态重载、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
