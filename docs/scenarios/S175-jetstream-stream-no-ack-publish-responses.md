# S175 JetStream StreamConfig no_ack 发布响应抑制

**范围**：v0.538.0。实现 `StreamConfig.no_ack` 的运行期语义（单机 memory stream）：`no_ack=true` 的流对发布请求不发送任何 JetStream 响应（成功 PubAck、重复 PubAck 与所有发布错误响应），但消息仍照常入库、核心投递与触发消费者/republish；S138–S168 仅完成 `no_ack` 配置解码、校验与更新检查。

- **上游依据**：`server/stream.go` `processJetStreamMsgWithBatch` 中 `js, jsa, doAck := mset.js, mset.jsa, !mset.cfg.NoAck`、`canAck := doAck && len(reply) > 0 && isLeader`、`canRespond := canAck && fastBatch == nil`；所有成功/错误/重复响应都受 `canRespond` 守卫，但入库、去重、计数、TTL、limits、消费者信号与 republish 不受影响。`processJetStreamAtomicBatchMsg` 使用 `canRespond := !mset.cfg.NoAck && len(reply) > 0`，`queueInbound` 的 429 丢弃响应也仅在 `rply != _EMPTY_ && !noAck` 时发送。
- **候选实现**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - `js_send_publish_error` 首先读取 `state.js_streams[stream_name].config.no_ack`，为 true 时直接返回，从而抑制计数器（10168/10170/10171）、消息大小（10054）、TTL（10165/10166）、期望流不匹配（10060）等经该 helper 发送的全部发布错误响应；流仍照常拒绝并返回。
  - 期望 last subject sequence 的两个直接响应点（10071 wrong last sequence、10193 missing sequence）在发送前读取流 `no_ack` 并跳过响应，仍拒绝入库。
  - `publish_config` 元组新增 `no_ack`；rejection（期望流 10060、期望 last sequence 10071、rollup 10111、per-subject/全局 max_msgs、max_bytes 等）与 duplicate PubAck 的响应分支改为 `!no_ack && reply 非空`。
  - 成功 PubAck（含 counter 的 `val` 字段）在入库后读取已存储流的 `no_ack`，为 true 时不调用 `publish_internal(reply, ...)`；`publish_with_responders` 对原消息的核心投递（含原 reply）保持不变，`js_push_new_messages`、`js_service_pull_waiters_for_stream`、republish 递归照常执行。
  - 去重、计数、TTL、max_msg_size/limits 等判定逻辑不变，仅响应被抑制。
- **语义**：`no_ack=true` 时带 reply 的发布在 reply inbox 上不产生任何 JetStream 帧（async-nats `request`/typed publish 会等待超时，因此差分用 `publish_with_reply` + 固定 inbox 订阅 + 300ms 观察）；`no_ack=false` 时保持原有 PubAck/error 行为。

## 1. 业务流程图

```mermaid
flowchart LR
    A["客户端发布到流 subject（带/不带 reply）"] --> B{"流配置 no_ack=true？"}
    B -- "否" --> C["正常响应：成功 PubAck / duplicate / 错误 JSON"]
    B -- "是" --> D["不发送任何 JetStream 发布响应"]
    A --> E["消息照常入库（去重/TTL/计数器/限制判定不变）"]
    E --> F["核心订阅收到原始消息（保留 reply）"]
    E --> G["消费者信号与 republish 照常"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["publish_client_message：匹配流、处理 headers、读取流配置"] --> B{"no_ack=true？"}
    B -- "是" --> C["js_send_publish_error：直接返回，无错误响应"]
    B -- "是" --> D["expected subject sequence 错误：不发 10071/10193"]
    B -- "是" --> E["rejection / duplicate：响应分支跳过"]
    B -- "是" --> F["成功：跳过 PubAck（含 counter val）"]
    B -- "否" --> G["保持既有响应路径"]
    C --> H["继续校验/拒绝/入库"]
    D --> H
    E --> H
    F --> I["js_store_message、原消息核心投递、消费者信号"]
    H --> I
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["发布：subject、reply、headers、payload"] --> Q["流匹配与配置（no_ack、限制、去重窗口）"]
    Q --> R["判定结果：入库序号/重复/拒绝原因"]
    R --> S{"no_ack"}
    S -- "true" --> T["reply inbox：无 PubAck、无 duplicate、无错误"]
    S -- "false" --> U["reply inbox：PubAck / duplicate / error JSON"]
    R --> V["流状态：messages/first_seq/last_seq 变化"]
    R --> W["核心订阅：原始消息（保留 reply）"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant I as reply inbox 订阅者
    participant O as 核心订阅者
    C->>N: PUB subject reply（HPUB 头可选）
    N->>N: processJetStreamMsgWithBatch：doAck = !NoAck
    N->>N: 去重/限制/TTL/计数检查与入库（照常）
    N-->>O: 原消息投递（保留 reply）
    N->>I: canRespond=false 时不发送任何 JetStream 响应
    Note over N,I: NoAck=true：成功、duplicate 与错误响应均静默
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant P as nats-rs publish_client_message
    participant S as js_store_message
    participant O as 核心订阅者
    participant I as reply inbox
    C->>P: PUB subject reply（HPUB）
    P->>P: 读取 no_ack；错误/rejection/duplicate/成功 ack 分支判空
    P->>S: js_store_message
    S-->>P: JsStoreOutcome{stream, seq, stored_subject, republish}
    P->>O: publish_with_responders(原消息，reply 保持)
    P->>I: no_ack=true → 不 publish_internal 任何 PubAck
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| 成功 PubAck | `canAck = !NoAck && len(reply)>0 && isLeader`；NoAck 时不响应 | 入库后读取流 `no_ack`，为 true 时跳过 `publish_internal` |
| duplicate PubAck | 同受 `canRespond` 守卫；重复仍被丢弃 | duplicate 响应分支加 `!no_ack` 守卫；去重逻辑不变 |
| 发布错误响应 | 所有错误经 `canRespond` 守卫，NoAck 时静默 | `js_send_publish_error` 集中读取 `no_ack` 后直接返回；rejection 与 expected-sequence 直发点另加守卫 |
| 入库/流状态 | 不受 NoAck 影响 | 不变 |
| 核心投递 | 原消息照常投递，reply 保持 | `publish_with_responders` 不变 |
| 消费者信号/republish | 不受 NoAck 影响 | 不变 |
| atomic/fast batch | `canRespond := !NoAck && len(reply) > 0` | 未实现（边界） |
| 入站队列限流 429 | `rply != _EMPTY_ && !noAck` | 未实现（边界） |

## 7. 验证

官方 async-nats 客户端（1 个 normalized event，raw STREAM.CREATE + 固定 reply inbox 订阅 + 300ms 无响应观察 + 核心订阅）：

- **A（S175A，`no_ack=true`）**：subjects `s175a.>`；`storage=memory`；
  - `publish_with_reply("s175a.one", "_INBOX.s175.ack", "no-ack-1")`：reply inbox 300ms 无消息（`a_reply_delivered=false`）；核心订阅 `s175a.>` 收到 `s175a.one/no-ack-1` 且 `reply_present=true`；STREAM.INFO messages=1、first=1、last=1。
  - 带 `Nats-Expected-Stream: OTHER` 的发布：reply inbox 300ms 无消息；流状态保持 messages=1（消息被拒绝且静默）。
  - 带 `Nats-Expected-Last-Subject-Sequence: 99` 的发布：reply inbox 300ms 无消息；流状态保持 messages=1。
  - 带 `Nats-Msg-Id: s175-dup` 首次发布 `s175a.two/dedup-1`：300ms 无响应；STREAM.INFO messages=2、last=2。
  - 相同 `Nats-Msg-Id` 再次发布 `s175a.two/dedup-2`：300ms 无响应（无 duplicate PubAck）；流状态保持 messages=2、last=2（重复被丢弃）。
- **B（S175B，缺省 `no_ack=false` 对照）**：subjects `s175b.>`；
  - `publish_with_reply("s175b.one", "_INBOX.s175.b", "ack-1")`：inbox 收到 PubAck `{"stream":"S175B","seq":1}`（无 duplicate/error）。
  - 带 `Nats-Expected-Stream: OTHER` 的发布：inbox 收到错误 `{"code":400,"err_code":10060,"description":"expected stream does not match","stream":"S175B","seq":0}`；流状态保持 messages=1。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- 另修正上一轮 `docs/verification.md` 的笔误：S174 小节 `tests/reference_differential.rs` 测试数 289 → 288（全量日志实为 288；总 582 中的分项和已核对一致）。
- **托管CI核验**：v0.538.0 原生 Windows `main` run 52944215251、标签 `v0.538.0` run 52944224369 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S175 及全部 583 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、memory stream、raw CREATE/INFO、官方 async-nats `publish_with_reply`/`publish_with_reply_and_headers` 与核心订阅；验证了 `no_ack=true` 的成功/重复/期望流/期望 last subject sequence 静默，以及 `no_ack=false` 的 PubAck 与错误响应对照。
- 未验证/未实现：`no_ack=false` 之外通过 `STREAM.UPDATE` 动态切换 `no_ack` 的运行期生效；计数器/TTL/max_msg_size/max_msgs/max_bytes/rollup 错误在 `no_ack` 下的逐项差分（共享 helper 守卫已覆盖，但未逐项探针）；fast batch/atomic batch 的 `no_ack` 响应语义；入站队列限流 429 的 `noAck` 抑制；`no_ack` + subjects `>` 的全局捕获与 `$JS`/`$JS.EVENT` 路由交互；`no_ack` 与 republish/消费者/WorkQueue/interest retention 的组合；file 存储、mirror/sources 运行期、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者。
- 未覆盖 S174/S173/S172/S171/S170/S169/S168/S167/S166/S165/S164/S163/S162/S161/S160/S159/S158/S157/S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
