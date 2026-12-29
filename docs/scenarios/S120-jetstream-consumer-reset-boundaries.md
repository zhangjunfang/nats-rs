# S120 JetStream `CONSUMER.RESET` 边界与 push consumer 重投

**范围**：v0.483.0。本轮不新增生产代码，验证 S119 已实现但未差分的边界，
并补齐 push consumer reset 后重新投递的官方差分。上游依据：
`server/consumer.go` 的 `processResetReq`/`resetStartingSeqLocked`/
`resetLocalStartingSeq`、`server/jetstream_api.go` 的
`JSApiConsumerResetRequest`/`JSApiConsumerResetResponse`。

## 上游行为

- `JSApiConsumerResetRequest` 的 `seq` 是 `uint64`。空体、`{}`、`null`、
  `{"seq":0}`、`{"seq":null}` 都按 `seq=0` 处理，即重置到
  `ack_floor.stream_seq + 1`。
- 非对象 JSON（如 `[1]`）、字段类型错误（字符串/负数/小数/bool）或
  截断 JSON 返回 `400/10025`，错误描述为 Go `encoding/json` 的原文，
  同时响应仍包含 `reset_seq: 0`。
- `deliver_policy=by_start_time` 的显式 `seq` 必须
  `>= store.GetSeqFromTime(opt_start_time)`；低于该起点返回
  `400/10204 invalid reset: below start time`；等于或高于起点允许。
- 消费者/流不存在时，`CONSUMER.RESET` 的 per-consumer 订阅不存在，
  请求无响应并最终超时（不会返回 404）。
- push consumer reset 成功后上游 `signalNewMessages` 重新投递；
  pending/ack floor/delivered/dseq 重置语义与 pull consumer 相同。

| 上游 | nats-rs |
|---|---|
| 零值请求等价 | `js_parse_consumer_reset_request`：空体/`null`/`{}`/零 `seq`/`seq:null` → 0；`js_consumer_reset_sequence` → ack floor+1 |
| 无效 JSON/字段类型 | parser 返回 `400/10025`；`js_consumer_reset_error` 输出 type/error/reset_seq 0 |
| by_start_time 校验 | `js_consumer_reset_sequence` 使用 `js_msg_get_start_sequence` 计算起点；低于返回 below start time |
| 缺失 consumer/stream | `handle_js_api` RESET 分支确认 consumer 存在；缺失返回 `None`，不发布响应，与上游订阅缺失一致 |
| push reset 重投 | 重置后调用 `js_push_deliver`；push consumer 订阅仍存在时重新投递 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["S120 stream 发布 one/two/three，C1 拉取 one 并 ACK → floor 1"] --> B["零值 reset：空体 / {} / null / seq0 / seq:null → 均 reset_seq 2"]
    B --> C["无效请求：[1] / seq字符串/负数/小数/bool/截断 JSON → 400/10025，reset_seq 0"]
    C --> D["C2 by_start_time(消息2时间)：reset seq1 报 below start time；seq2 成功"]
    D --> E["缺失 consumer/stream 的 reset 请求超时"]
    E --> F["P1 push：发布 four(seq4)，ACK → floor4；reset seq4 → 再投递 four(seq4)"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["reset 请求 payload"] --> B{"空体?"}
    B -- "是" --> C["seq=0"]
    B -- "否" --> D["JSON 解析"]
    D -- "失败" --> E["400/10025 invalid JSON: Go 原文；reset_seq=0"]
    D -- "成功" --> F{"顶层类型"}
    F -- "null" --> C
    F -- "object" --> G{"seq 字段"}
    G -- "缺失/null/0" --> C
    G -- "非负整数" --> H["seq=n"]
    G -- "字符串/bool/负数/小数" --> I["400/10025 Go 字段类型原文；reset_seq=0"]
    F -- "array/string/number" --> J["400/10025 Go 顶层类型原文；reset_seq=0"]
    C --> K["seq = ack_floor.stream_seq + 1"]
    H --> L{"deliver_policy"}
    L -- "all" --> M["允许"]
    L -- "by_start_sequence" --> N{"低于 opt_start_seq?"}
    N -- "是" --> O["400/10204 below start seq"]
    N -- "否" --> M
    L -- "by_start_time" --> P{"低于 GetSeqFromTime?"}
    P -- "是" --> Q["400/10204 below start time"]
    P -- "否" --> M
    L -- "其他" --> R["400/10204 not allowed"]
    K --> S["重置状态；push 重新投递或 pull 等待者服务"]
    M --> S
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["官方 async-nats 原始 reset payload"] --> B["js_parse_consumer_reset_request"]
    B --> C["requested seq"]
    D["S120 stream 消息 / opt_start_time"] --> E["js_msg_get_start_sequence"]
    C --> F["js_consumer_reset_sequence"]
    E --> F
    F --> G["有效 reset_seq"]
    G --> H["consumer 状态：pending 清空、next_seq=reset_seq、delivered/ack floor/last_active 重置"]
    H --> I["consumer_reset_response + ConsumerInfo + reset_seq"]
    H --> J["push：js_push_deliver；pull：js_service_pull_waiters_for_stream"]
    A --> K["错误 JSON/类型 → 10025；policy → 10204；缺失 consumer → 无响应"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant K as consumer resetStartingSeq
    C->>N: REQUEST $JS.API.CONSUMER.RESET.S120.C1 {"seq":0}
    N->>K: ack floor 1 + 1 = 2
    N-->>C: consumer_reset_response{reset_seq:2}
    C->>N: REQUEST ...RESET {"seq":"x"}
    N-->>C: 400/10025 invalid JSON: json: cannot unmarshal string into Go struct field JSApiConsumerResetRequest.seq of type uint64
    C->>N: REQUEST ...RESET.S120.C2 {"seq":1}（by_start_time 起点=2）
    N-->>C: 400/10204 invalid reset: below start time
    C->>N: REQUEST ...RESET.S120.MISSING
    N--x: 无订阅/无响应，客户端超时
    C->>N: REQUEST ...RESET.S120.P1 {"seq":4}
    N->>K: 重置并 signalNewMessages
    N-->>C: MSG s120deliver four(seq4)
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant H as handle_js_api RESET
    participant P as js_parse_consumer_reset_request
    participant S as js_consumer_reset_sequence/state
    participant W as js_push_deliver
    C->>H: REQUEST ...RESET.S120.C1 {"seq":0}
    H->>P: 解析
    P-->>H: 0
    H->>S: ack floor + 1 = 2；重置状态
    H-->>C: consumer_reset_response{reset_seq:2}
    C->>H: REQUEST ...RESET {"seq":"x"}
    H->>P: 类型错误
    P-->>H: 400/10025
    H-->>C: error{...} + reset_seq:0
    C->>H: REQUEST ...RESET.S120.MISSING
    H-->>H: consumer 不存在 → None（无响应）
    C->>H: REQUEST ...RESET.S120.P1 {"seq":4}
    H->>S: 重置 C1/P1 状态
    H->>W: push 重新投递
    W-->>C: MSG s120deliver four(seq4)
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`consumer_reset_boundaries_and_push_match_reference_nats_server`：

- **event 1（zero_and_errors）**：
  - `S120` memory stream（subjects `s120.>`）发布 `one/two/three`（v0.483.1
  起相邻发布间隔 100ms，确保 Windows 时间戳严格递增）；
  - `C1` pull consumer（deliver all、explicit）拉取 `one`（seq 1）并
    ACK，ack floor 1/1；
  - 原始 reset 空体、`{}`、`null`、`{"seq":0}`、`{"seq":null}` 全部
    `error_present=false`、`reset_seq=2`；之后 info ack floor 1/0；
  - 原始 reset `[1]`、`{"seq":"x"}`、`{"seq":-1}`、`{"seq":1.5}`、
    `{"seq":true}`、截断 `{"seq":` 全部被记录；候选断言
    `400/10025`、`reset_seq=0`；与参考进程逐字段比较 Go 错误原文一致。
- **event 2（by_start_time_and_missing）**：
  - 通过 `$JS.API.STREAM.MSG.GET.S120` 读取消息 2 的 `message.time`；
  - 创建 `C2` pull consumer，`by_start_time` 起点为该时间；
  - 原始 reset `{"seq":1}` → 400/10204
    `invalid reset: below start time`、reset_seq 0；
    `{"seq":2}` → `error_present=false`、reset_seq 2；
  - 对 `S120.MISSING` 与 `MISSING.C1` 的 reset 请求使用 500ms 超时，
    候选与参考均无响应超时。
- **event 3（push_reset）**：
  - 创建 push consumer `P1`（deliver subject `s120deliver`、filter
    `s120.push`、explicit）；
  - 发布 `four`（stream seq 4），首次投递 payload `four`、seq 4，ACK；
  - typed `reset(Some(4))` → `reset_seq=4`，随后 push 再次投递
    `four`/seq 4；ACK 后 info ack floor 4/1。
- 共 **3 个 normalized events** 与官方 nats-server v2.15.4 全部一致。

## 7. 边界

- 本轮仅补跑 S119 边界与 push reset，不新增其他 JetStream 能力；生产代码
  与 v0.482.0 相同。
- 仅单账户 memory stream、pull/push 各一个消费者；未覆盖 file store、
  集群/leaf/gateway、API 412、多账户/tier、mirror/source、域切换、动态
  重载、并发。
- 未覆盖 pending redelivery/ack_wait/NAK、pause/priority/rate limit、
  多 batch/并发 waiters、stream identity 响应头、额外未知 JSON 字段、
  非 500ms 精度的缺失 consumer 延迟。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
