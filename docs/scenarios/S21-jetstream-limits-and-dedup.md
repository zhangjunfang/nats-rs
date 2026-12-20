# S21 JetStream 流限额与消息去重：max_msgs、discard=new、max_msg_size、Nats-Msg-Id

**范围**：在单账户内存 JetStream 的普通发布路径上实现：
- `max_msgs`（全局消息数）与 `discard`：
  - 默认 `discard="old"`：每条消息仍获得递增 seq；存入后若 `messages.len() > max_msgs`，
    移除全局最旧消息直到不超过上限；`first_seq/first_ts` 指向剩余首条，`last_seq` 保持最新；
    例：max_msgs=3，发布 seq1..5 → ack seq1..5，state messages3/first_seq3/last_seq5；
  - `discard="new"`：当已存消息数 `>= max_msgs` 时拒绝新发布，不存消息、不推进 seq；
    回复 `{"error":{"code":503,"err_code":10077,"description":"maximum messages exceeded"},"stream":"<stream>","seq":0}`；
    例：前 3 条接受（seq1..3），第 4/5 条返回 10077，state messages3/first_seq1/last_seq3；
- `max_msg_size`：payload 字节长度 > 上限时拒绝，不存消息、不推进 seq；
  回复 `{"error":{"code":400,"err_code":10054,"description":"message size exceeds maximum allowed"},"stream":"<stream>","seq":0}`；
  等于上限允许；空 payload 允许；例：max_msg_size=5，5 字节 seq1、6 字节拒绝、0 字节 seq2；
- `duplicate_window` 与 `Nats-Msg-Id`：
  - Stream 默认 `duplicate_window` 为 120s（120_000_000_000 ns）；客户端传入 0/null/缺省时，
    服务端按默认 120s 处理（nats-py 默认 `duplicate_window=0` 的请求与参考一致）；
  - 发布 headers 含 `Nats-Msg-Id` 时，成功存储后记录 id → (seq, 发布时间）；
    在窗口内再次发布相同 id（不论 payload 是否不同）不存储，回复原 seq 与 `"duplicate":true`；
    例：id1/one → seq1；id1/two → seq1 duplicate；id2/three → seq2；id1/four → seq1 duplicate；
    state messages2/first_seq1/last_seq2；seq1 payload 仍为 one；
  - 独立 id 正常存储；窗口外的 id 会重新存储（代码按 `elapsed < duplicate_window` 过滤）；
- nats-py 2.17.0 `js.publish(..., headers={"Nats-Msg-Id":...})` 与 `StreamConfig.discard/max_msgs/
  max_msg_size/duplicate_window`、`PubAck.duplicate` 互操作。

**不包含 / 声明限制**：
- 不执行 `max_bytes`、`max_age`(TTL 到期)、`discard_new_per_subject`、`max_consumers`；
  `compression`/`storage=file`/replicas/Raft 不在范围；
- `max_msg_size` 只按 payload 长度校验（不把 subject/headers 计入）；`max_msgs` 只按当前存储消息数；
  不处理 `max_msgs=0` 等极端配置、不处理与 KV expected-last-subject-sequence/rollup 同时出现的
  复杂优先级（KV 已在 S20 单独覆盖）；
- 去重缓存仅内存、随进程/Stream 生命周期；不实现跨重启持久化、集群重复检测、
  `Nats-Msg-Id` 与其他 headers 组合的全部错误优先级；
- 不支持 max_msgs/max_bytes/max_age/discard 的完整限额执行（本版只新增 max_msgs 与 max_msg_size）、
  `discard_new_per_subject`、file/Raft/集群等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["Stream LIMITS max_msgs=3(discard=old)"] --> B["发布 lim.a 1..5 → ack seq1..5"]
    B --> C["state: messages3, first_seq3, last_seq5（旧消息自动清理）"]
    D["Stream DISCARDNEW max_msgs=3 discard=new"] --> E["发布 1..3 接受 → seq1..3"]
    E --> F["发布 4/5 → 10077 maximum messages exceeded；state 仍 1..3"]
    G["Stream SIZE max_msg_size=5"] --> H["5 字节允许 seq1；6 字节 10054 拒绝；空 payload seq2"]
    I["Stream DEDUP 默认 duplicate_window=120s"] --> J["id1 -> seq1；id1 -> seq1 duplicate；id2 -> seq2；id1 -> seq1 duplicate"]
    J --> K["state messages2；seq1 数据仍 one"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    PUB(["客户端 PUB 普通 subject（有 reply inbox）"]) --> FIND["查找目标 Stream；读取 max_msg_size/max_msgs/discard/duplicate_window"]
    FIND --> SZ{"max_msg_size>=0 且 payload.len>max_msg_size?"}
    SZ -- "是" --> E1["回 PubAck error 400/10054 message size exceeds maximum allowed；seq0；不存储"]
    SZ -- "否" --> DN{"discard=new 且 max_msgs>=0 且 messages.len>=max_msgs?"}
    DN -- "是" --> E2["回 PubAck error 503/10077 maximum messages exceeded；seq0；不存储"]
    DN -- "否" --> ID{"存在 Nats-Msg-Id 且在 duplicate_window 内命中缓存?"}
    ID -- "是" --> DUP["回 {stream, seq:原seq, duplicate:true}；不存储"]
    ID -- "否" --> STORE["js_store_message：seq++，插入消息"]
    STORE --> PRUNE["per-subject max_msgs_per_subject / rollup（S20）"]
    PRUNE --> GMAX{"max_msgs>=0 且 messages.len>max_msgs?"}
    GMAX -- "是（discard=old）" --> OLD["移除全局最旧消息直到 len<=max_msgs"]
    GMAX -- "否" --> DED
    OLD --> DED["若含 Nats-Msg-Id：缓存 id→(seq,now)"]
    DED --> ACK["回 {stream, seq}；更新 first_seq/last_seq/ts；推送 push consumer"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    CFG["Stream.config: max_msgs / max_msg_size / discard / duplicate_window"] --> CHK["publish_client_message 预检"]
    HEAD["发布 headers: Nats-Msg-Id"] --> CHK
    CHK -->|拒绝| ERR["PubAck error JSON: code/err_code/description, stream, seq:0"]
    CHK -->|通过| STORE["js_store_message(seq++)"]
    STORE --> MSG["JsStream.messages BTreeMap<seq, JsMessage>"]
    STORE --> DEDUP["JsStream.dedup HashMap<id, (seq, Instant)>"]
    MSG -->|len>max_msgs| PRUNE["移除最旧 seq；重算 first_seq/first_ts"]
    PRUNE --> STATE["state: messages/first_seq/last_seq/num_subjects/bytes_nonzero"]
    DEDUP -->|窗口内命中| DACK["PubAck {stream,seq,duplicate:true}"]
```

口径/差异：

- `max_msgs`/`max_msg_size` 的错误 JSON 字段与参考一致（顺序无关）；
  nats-py 映射为 `ServiceUnavailableError(err_code=10077)` / `BadRequestError(err_code=10054)`；
- `discard=new` 在存储前判断；拒绝的发布 `seq=0`，不推进 `next_seq`/`last_seq`；
- `discard=old` 每次存储后按全局 `messages.len()` 修剪，返回的 PubAck 仍是原始新 seq；
- `duplicate_window` 使用纳秒；创建 Stream 时对 0/null/缺省统一规范为 120_000_000_000；
- `Nats-Msg-Id` 去重只影响成功存储的消息；重复 ack 使用原消息 seq，不改变 `messages`/`last_seq`；
- state `bytes` 仍为近似值，差分只比较是否非零；created/ts/time 归一化为 `<time>`。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端
    participant S as nats-server JetStream
    participant M as Stream messages
    C->>S: STREAM.CREATE.LIMITS max_msgs=3
    loop lim.a 1..5
        C->>S: PUB lim.a
        S->>M: 存储 seq++；messages.len>3 时移除最旧
        S-->>C: PubAck {stream:LIMITS,seq:n}
    end
    C->>S: STREAM.INFO.LIMITS → messages3 first_seq3 last_seq5
    C->>S: STREAM.CREATE.DISCARDNEW max_msgs=3 discard=new
    C->>S: PUB dn.a 1..3 → seq1..3
    C->>S: PUB dn.a 4 → error 503/10077 maximum messages exceeded seq0
    C->>S: STREAM.CREATE.SIZE max_msg_size=5
    C->>S: PUB sz.a 12345 → seq1
    C->>S: PUB sz.b 123456 → error 400/10054 message size exceeds maximum allowed seq0
    C->>S: PUB sz.c empty → seq2
    C->>S: STREAM.CREATE.DEDUP（duplicate_window 默认 120s）
    C->>S: PUB dd.a one Nats-Msg-Id:id1 → seq1
    C->>S: PUB dd.a two Nats-Msg-Id:id1 → {seq:1,duplicate:true}
    C->>S: PUB dd.a three Nats-Msg-Id:id2 → seq2
    C->>S: PUB dd.a four Nats-Msg-Id:id1 → {seq:1,duplicate:true}
    C->>S: STREAM.MSG.GET.DEDUP seq1 → one
```

上游依据：`server/stream.go` 的 `maxMsgs`/`maxMsgSize`/`discard`/`duplicate_window` 处理、
`Nats-Msg-Id` 去重表、消息存储/移除；`server/jetstream_api.go` 的 publish 校验与 PubAck；
nats-py 2.17 `JetStreamContext.publish(headers=Nats-Msg-Id)`、`PubAck.duplicate`、
`StreamConfig` 默认 `duplicate_window=0` 被服务端规范为 120s。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端
    participant P as client_task PUB
    participant A as publish_client_message
    participant M as JsStream
    C->>P: PUB subject + headers Nats-Msg-Id（可选）
    P->>A: subject/reply/headers/payload
    A->>M: 读取 config 与 messages.len；检查 max_msg_size/discard=new
    alt 超限
        A-->>C: PubAck error JSON（10054 或 10077，seq0）
    else 去重窗口命中
        A-->>C: {stream,seq:原seq,duplicate:true}
    else 正常
        A->>M: js_store_message：seq++、插入、per-subject 保留、max_msgs 移除最旧
        M-->>A: (stream,seq)
        A-->>C: PubAck {stream,seq}
    end
    C->>P: STREAM.INFO / MSG.GET
    P-->>C: state / message data
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| `max_msgs` + discard old 全局驱逐，ack 仍递增 seq | stream store maxMsgs | `js_store_message` 插入后按 `messages.len()>max_msgs` 删最旧 seq | `tests/jetstream.rs` 12 个测试；`jetstream_limits.py`；`nats_py_jetstream_limits.py` |
| discard=new 满时拒绝 503/10077、seq0、不存 | stream discard new | `publish_client_message` 预检 `discard=="new" && message_count>=max_msgs` | Rust/差分 `dn.a-4/5`；nats-py `ServiceUnavailableError` err_code 10077 |
| `max_msg_size` 超限拒绝 400/10054、等于/空允许 | stream maxMsgSize | 预检 `payload.len() > max_msg_size`；错误 JSON | Rust/差分 `sz.a/b/c`；nats-py BadRequestError err_code 10054 |
| `Nats-Msg-Id` 去重、原 seq、duplicate:true | stream dedup map + duplicate_window | `JsStream.dedup` HashMap；发布成功时记录；预检窗口命中回原 seq duplicate | Rust/差分 `dd.a-one/two/three/four`；nats-py PubAck.duplicate |
| `duplicate_window` 默认/0 规范 120s | stream config 默认 | `js_parse_create` 0/null/缺省 → 120_000_000_000 | Rust config 断言；差分 stream config；nats-py `duplicate_window==120.0` |
| 隔离性/旧场景回归 | 同上 | 仅普通发布路径新增预检/修剪；KV expected/rollup 保持 | 全量 clean-test 既有 20 场景回归 |

**差分结果**：`tests/differential/jetstream_limits.py` 共 **22 个归一化事件**：
`lim.a-1..5`、`limits-state`、`dn.a-1..5`、`discardnew-state`、`sz.a-12345`、
`sz.b-123456`、`sz.c-`、`size-state`、`dd.a-one/two/three/four`、`dedup-state`、
`dedup-get-seq1`；全部与参考一致。
