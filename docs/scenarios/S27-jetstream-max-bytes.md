# S27 JetStream State.bytes 精确统计与 max_bytes 保留

**范围**：在单账户内存 JetStream 中实现上游 State.bytes 公式与 `max_bytes` 上限：
- `State.bytes` 精确统计（此前为近似 subject+payload+headers）：
  - 每条消息贡献 = `subject.len + headers.len(原始完整 header 块含 NATS/1.0 行与结尾空行) + payload.len + 16`；
  - 例：subject `bytes.a`（7）+ payload `hello`（5）+ 16 = **28**；
    再发 `bytes.a`/`hello` + headers `X: y`（原始块 `NATS/1.0\r\nX: y\r\n\r\n` 长度 18）→ +46，
    state.bytes = **74**；
    再发 `bytes.longer`（12）+ hello（5）+16=33 → state.bytes = **107**；
- `max_bytes`（纳秒无关，单位字节；默认 -1 不限制）：
  - `discard="old"`（默认）：消息写入并获得递增 seq 后，应用 max_msgs 保留，再按总 bytes
    移除全局最旧消息，直到 `bytes <= max_bytes`；
  - 例 LIMITOLD：max_bytes=50，每条 `mb.a`/`helloN` 记录大小 26（3+6+16=25? 注：subject mb.a=4、
    payload hello1=6、16 → 26）；发布 seq1..4 每次 state 均为 messages1、bytes26、
    first_seq=last_seq=新 seq（每次旧消息被淘汰）；
  - 单条大于 max_bytes 且 discard old：仍返回成功 PubAck（seq 递增），但消息立即被淘汰，
    state messages0、bytes0、first_seq=last_seq+1（TOOBIG max_bytes=10 发布 hello：seq1 成功，
    state messages0 bytes0 first_seq2 last_seq1，num_subjects 不输出）；
  - `discard="new"`：发布前预检，若 `当前 bytes + 新消息记录大小 > max_bytes` 则拒绝，
    不存消息、不推进 seq，返回
    `{"error":{"code":503,"err_code":10077,"description":"maximum bytes exceeded"},"stream":"<stream>","seq":0}`；
    例 DISCARDNEW max_bytes=50：hello1（26）接受；hello2（26+26>50）返回 10077
    "maximum bytes exceeded"；hello3 同样拒绝；state 保持 messages1 bytes26 first1 last1；
    DNTOOBIG max_bytes=10：第一条 hello（24>10）直接拒绝，state messages0 bytes0 first0 last0；
- 与 max_msgs 共用 discard old 淘汰逻辑；max_bytes 淘汰同样更新 first_seq/first_ts 且保留
  last_seq/last_ts（空流 first_seq=last_seq+1）；
- nats-py 2.17 `StreamState.bytes` 精确断言（28/74/107）、`add_stream(max_bytes=...)`、
  `discard=new` 返回 `ServiceUnavailableError(err_code=10077, description="maximum bytes exceeded")`。

**不包含 / 声明限制**：
- bytes 公式按存储的 subject/payload/原始 header 块 +16 计算；已验证无 headers 与单条普通
  header 块，未验证多行 header/重复 header/空 subject 等极端格式是否同参考；
- 只实现全局 max_bytes 的 old/new 保留/拒绝；不扩展到 per-subject bytes 限额、file store 磁盘
  占用、压缩后大小、复制/集群副本、TTL 清理与 max_bytes 组合的被动计时；
- max_msgs + max_bytes 同时超出时按 max_msgs 后 max_bytes 顺序移除（均为移除最旧，最终集合一致）；
  拒绝错误若同时超 messages/bytes 时的优先级未单独差分（候选先检查 messages）；
- 不实现后台过期 timer/max_age 主动清理、KV TTL、file/Raft/集群、MQTT、WebSocket 等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["Stream BYTES memory"] --> B["bytes.a hello（7+5+16=28）→ state.bytes=28"]
    B --> C["bytes.a hello + headers X:y（块18）→ +46 → state.bytes=74"]
    C --> D["bytes.longer hello（12+5+16=33）→ state.bytes=107"]
    E["LIMITOLD max_bytes=50，mb.a 每条约26B"] --> F["每次发布 ack seq++；state messages1 bytes26 first=last=新seq"]
    G["TOOBIG max_bytes=10，tb.a hello 24B"] --> H["ack seq1 成功但立即淘汰 → messages0 bytes0 first2 last1"]
    I["DISCARDNEW max_bytes=50 discard=new"] --> J["hello1 接受 messages1 bytes26；hello2/3 → 503/10077 maximum bytes exceeded seq0"]
    K["DNTOOBIG max_bytes=10 discard=new"] --> L["第一条 hello 即 10077；state 0/0/first0/last0"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    PUB(["发布 subject/payload/headers（有 reply）"]) --> CFG["读取目标 Stream：max_msgs/max_bytes/discard/max_msg_size/... 与 messages_bytes"]
    CFG --> SZ{"max_msg_size 超限?"}
    SZ -- "是" --> E104["400/10054 message size exceeds maximum allowed seq0"]
    SZ -- "否" --> DM{"discard=new 且 max_msgs 已满?"}
    DM -- "是" --> E107["503/10077 maximum messages exceeded seq0"]
    DM -- "否" --> DB{"discard=new 且 bytes+新记录>max_bytes?"}
    DB -- "是" --> E108["503/10077 maximum bytes exceeded seq0"]
    DB -- "否" --> STORE["js_store_message：seq++，插入 JsMessage（headers 原始块/payload/subject）"]
    STORE --> MM["若 max_msgs>=0：移除最旧直到 messages.len<=max_msgs"]
    MM --> MB["若 max_bytes>=0：total=sum(record_size)；移除最旧直到 total<=max_bytes"]
    MB --> BD["更新 last_seq/last_ts；first_seq/first_ts=剩余首条；若空 first=last+1、first_ts=None"]
    BD --> ACK["PubAck {stream,seq}（可能消息已被 old 淘汰）"]
    STATE(["js_state"]) --> SUM["bytes=sum(subject.len+headers.len+payload.len+16)"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    MSG["JsMessage：subject, headers(原始完整块含NATS/1.0), data(payload),seq,time"] --> SIZE["js_record_size = subject.len + headers.len + payload.len + 16"]
    SIZE --> SUM["js_state.bytes = sum(record_size of remaining messages)"]
    CFG["Stream.config.max_bytes / max_msgs / discard"] --> PRE["discard=new 预检：messages_bytes + new_record_size > max_bytes"]
    PRE -->|拒绝| ERR["PubAck error 503/10077 maximum bytes exceeded, seq0"]
    PRE -->|通过| STORE["js_store_message 插入"]
    STORE --> EVICT["discard old：移除 oldest 直到 sum(record_size)<=max_bytes 且 len<=max_msgs"]
    EVICT --> STATE["state {messages,bytes,first_seq,last_seq,num_subjects,num_deleted}"]
```

口径/差异：

- record_size 包含每消息 16 字节固定开销；headers 长度为存储的**原始完整 header 块**（含
  `NATS/1.0` 行和结尾空行），不是解析后的 key/value 长度；
- `State.bytes` 现在与参考在已测消息上逐字节一致；S13/S17/S20/S24 等旧差分仍只使用
  bytes_nonzero 投影，S27 直接比较精确 bytes；
- `discard old` 的淘汰在成功插入后发生，PubAck 仍报告分配到的 seq；若单条超过上限则被立即淘汰，
  state 为空并 first_seq=last_seq+1；`discard new` 相反：在插入前拒绝，seq 不推进；
- `max_bytes` 错误 code=503、err_code=10077（与 max_msgs 满相同），description 为
  `maximum bytes exceeded`（区别于 `maximum messages exceeded`）；
- 淘汰后 `last_seq`/`last_ts` 保留最后存储消息，`first_seq` 指向剩余首条（空则 last+1），
  `num_deleted` 仍按 first..last 范围缺失数推导（空/无缺口时不输出）。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端
    participant S as nats-server JetStream
    participant M as memstore messages
    C->>S: STREAM.CREATE.BYTES bytes.* memory
    C->>S: PUB bytes.a hello → seq1；state bytes 7+5+16=28
    C->>S: HPUB bytes.a hello headers X:y（块18）→ seq2；bytes += 7+5+18+16=46 → 74
    C->>S: PUB bytes.longer hello → seq3；bytes += 12+5+16=33 → 107
    C->>S: STREAM.CREATE.LIMITOLD mb.* max_bytes=50
    C->>S: PUB mb.a hello1（26B）→ seq1；state 1条/26B/first=last=1
    C->>S: PUB mb.a hello2（+26>50）→ seq2；淘汰 seq1 → state 1条/26B/first=last=2
    C->>S: STREAM.CREATE.TOOBIG tb.* max_bytes=10
    C->>S: PUB tb.a hello（24>10）→ PubAck seq1；插入后立即淘汰自身 → state 0/0/first2/last1
    C->>S: STREAM.CREATE.DISCARDNEW dn.* max_bytes=50 discard=new
    C->>S: PUB dn.a hello1 → seq1（26B 保留）
    C->>S: PUB dn.a hello2（26+26>50）→ error 503/10077 maximum bytes exceeded seq0
    C->>S: PUB dn.a hello3 → 同上拒绝；state 保持 1条/26B/first1/last1
    C->>S: STREAM.CREATE.DNTOOBIG dt.* max_bytes=10 discard=new；PUB hello → 10077，state 0/0/0/0
```

上游依据：`server/memstore.go`/`filestore.go` 的消息大小记录（subject+header+payload+固定开销）、
`StreamState.Bytes`；`server/stream.go` 的 `maxBytes`/`maxMsgs` 存储后驱逐与
`discard=new` 预检、`ErrMaxBytesExceeded`（10077 `maximum bytes exceeded`）/
`ErrMaxMsgsExceeded`（10077 `maximum messages exceeded`）；nats-py `StreamState.bytes`、
`ServiceUnavailableError`。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端
    participant P as client_task PUB
    participant A as publish_client_message
    participant S as js_store_message/is_state
    C->>P: PUB bytes.a hello
    P->>A: subject/headers/payload
    A->>S: js_store_message 插入 seq1（record_size 28）
    A-->>C: PubAck seq1
    C->>P: STREAM.INFO.BYTES
    P->>S: js_state bytes=sum(js_record_size) → 28
    C->>P: HPUB bytes.a hello + X:y
    A->>S: 插入 seq2（record_size 46），bytes=74
    C->>P: STREAM.CREATE.LIMITOLD max_bytes=50
    A->>A: 后续发布预检通过；js_store_message 插入 seq2 后 total=52>50 → 移除 seq1 → 26
    S-->>C: PubAck seq2；state messages1 bytes26 first2 last2
    C->>P: STREAM.CREATE.DISCARDNEW max_bytes=50 discard=new
    A->>A: 预检 discard=new && messages_bytes+new_record_size>max_bytes → 503/10077 maximum bytes exceeded
    A-->>C: error JSON seq0；不存/不推进 seq
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| State.bytes 公式 subject+原始 headers+payload+16 | memstore record overhead/StreamState.Bytes | `js_record_size`；`js_state` 求和；`js_store_message`/预检复用 | `tests/jetstream.rs` 18 个测试；`jetstream_max_bytes.py` 22 事件（bytes 28/74/107）；`nats_py_jetstream_max_bytes.py` |
| discard old：插入后按 max_bytes 移除最旧 | Stream store maxBytes | `js_store_message` total_bytes 循环移除 oldest 直到 <= max_bytes；与 max_msgs 同序 | Rust/差分 LIMITOLD 四状态；nats-py limitold_states 1条/26B/first=last=i |
| 单条>max_bytes discard old：ack成功但立即淘汰，空流边界 | memstore/Stream 保留后驱逐 | total_bytes>max_bytes 移除新消息；messages空→first_seq=last+1/first_ts=None | Rust/差分 TOOBIG；nats-py toobig state 0/0/2/1 |
| discard=new 预检 bytes 超限 503/10077 maximum bytes exceeded seq0 不存 | Stream publish maxBytes precheck/discard new | `publish_client_message` tuple 增加 max_bytes/messages_bytes；预检 `messages_bytes + js_record_size > max_bytes` | Rust/差分 DISCARDNEW hello2/3、DNTOOBIG hello；nats-py ServiceUnavailableError description |
| 旧场景 state bytes 投影兼容 | 上游 state bytes | 精确 bytes 值替换近似和；旧差分仍只比较 bytes_nonzero，新 S27 精确比较 | 全量 clean-test 回归（S13/S17/S20/S24 等） |

**差分结果**：`tests/differential/jetstream_max_bytes.py` 共 **22 个归一化事件**：
`bytes-pub-1/2/3`、`bytes-state-1/2/3`、`limitold-pub-1..4`、`limitold-state-1..4`、
`toobig-pub`、`toobig-state`、`discardnew-pub-1/2/3`、`discardnew-state`、
`dntoobig-pub`、`dntoobig-state`；全部与参考一致。

**互操作**：`nats_py_jetstream_max_bytes.py` 在参考与候选均通过：bytes[28,74,107]、
limitold 四状态、toobig 空流边界、discardnew 10077 maximum bytes exceeded 与 state、
dntoobig 拒绝与 0/0/0/0。
*** End Patch
