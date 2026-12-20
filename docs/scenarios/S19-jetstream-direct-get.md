# S19 JetStream Direct Get：直接返回消息与响应头

**范围**：在单账户内存 JetStream 中，对 `allow_direct: true` 的 Stream 支持：
- `$JS.API.DIRECT.GET.<stream>` + JSON 请求：
  - `{"seq": n}` 按精确 seq 取消息；
  - `{"last_by_subj":"<subject>"}` 取该 subject 最新消息；
  - `{"seq": n, "next_by_subj":"<filter>"}` 取 seq>=n 的第一条 subject 匹配消息
    （沿用 S18 的 next 语义，支持 `*`/`>`）；
- `$JS.API.DIRECT.GET.<stream>.<subject>` 空 payload 路径：按 subject 取最新消息；
- 响应不是 API JSON，而是向请求 reply inbox 直接交付一个核心 HMSG：
  - headers：`NATS/1.0` + `Nats-Stream` + `Nats-Subject` + `Nats-Sequence` + `Nats-Time-Stamp`；
  - payload：消息原始 data；
  - 交付 message 无 reply（客户端以请求 inbox 的订阅收到）；
- 未找到消息：空 data + `NATS/1.0 404 Message Not Found` 状态头；
- `allow_direct` 未开启/false：空 data + `NATS/1.0 503 No Responders` 状态头
  （nats-py 抛 `NoRespondersError`）；
- nats-py 2.17.0 `js.get_msg(..., direct=True)`、`js.get_last_msg(..., direct=True)`、
  `get_msg(seq=..., subject=..., next=True, direct=True)` 互操作。

**不包含 / 声明限制**：
- Direct Get 仅对 `allow_direct: true` 的 Stream 生效；未开启时按 503 No Responders 处理；
- 自 v0.18.0/S25 起，成功响应合并原始消息的用户 headers（用户 headers 在前，
  再追加 `Nats-*` JetStream 响应头）；S19 当时只验证了 Nats-* 基本头；
- 不支持 Direct Get 的 batch/多响应、mirror/source direct、direct get 的其他参数组合；
- 不执行 `max_msgs`/保留策略，不影响上一轮 S18 的 state/num_deleted 规则；
- 仍缺流限额执行、subjects overlap 检查、file 持久化、Raft、集群、KV/Object Store 等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员创建 allow_direct=true 的 Stream ORDERS"] --> B["写入 orders.a:one, orders.b:two, orders.a:three, orders.b:four"]
    B --> C["DIRECT.GET seq=1 → orders.a/one + Nats-* headers"]
    C --> D["DIRECT.GET seq=3 → orders.a/three"]
    B --> E["DIRECT.GET subject orders.a → 最新 seq3/three"]
    B --> F["DIRECT.GET next_by_subj orders.b seq=1 → seq2/two"]
    B --> G["DIRECT.GET seq=9 → 404 Message Not Found"]
    H["Stream allow_direct=false"] --> I["DIRECT.GET → 503 No Responders"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    API(["$JS.API.DIRECT.GET.* 请求"]) --> P["rest 中前缀 DIRECT.GET."]
    P --> SPLIT["stream_name + 可选 subject 后缀"]
    SPLIT --> FOUND{"Stream 存在?"}
    FOUND -- "否" --> NF["向 reply 回 404 Message Not Found 状态 HMSG"]
    FOUND -- "是" --> AD{"config.allow_direct == true?"}
    AD -- "否" --> NR["向 reply 回 503 No Responders 状态 HMSG"]
    AD -- "是" --> REQ["subject 后缀? last_by_subj : 解析 JSON seq/last_by_subj/next_by_subj"]
    REQ --> FIND["js_find_message：next_by_subj 优先；否则 seq/last_by_subj"]
    FIND --> HIT{"找到消息?"}
    HIT -- "否" --> NF
    HIT -- "是" --> H["构造 NATS/1.0 + Nats-Stream/Subject/Sequence/Time-Stamp headers"]
    H --> DELIVER["publish_internal_reply(reply, headers, data)；无 Nats API JSON"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    STREAM["JsStream.messages / config.allow_direct / config.name"] --> FIND["js_find_message"]
    REQ["Direct JSON 或 subject 路径"] --> FIND
    FIND --> MSG["JsMessage {subject,seq,data,time,headers?}"]
    MSG --> HDR["NATS/1.0\r\nNats-Stream: <stream>\r\nNats-Subject: <msg.subject>\r\nNats-Sequence: <seq>\r\nNats-Time-Stamp: <time>\r\n\r\n"]
    HDR --> HMSG["核心 HMSG 到请求 reply inbox：payload=msg.data，无 reply"]
    MISS["无匹配/无 direct"] --> STAT["状态 HMSG：404 Message Not Found / 503 No Responders，空 payload"]
    HMSG --> CLIENT["nats-py Msg.headers + data"]
```

响应头与错误：

- 成功 headers 固定顺序的 `Nats-Stream`、`Nats-Subject`、`Nats-Sequence`、`Nats-Time-Stamp`；
  `Nats-Time-Stamp` 是消息原始 RFC3339 时间，差分归一化为 `<time>`；
- 未找到：`Status: 404`、`Description: Message Not Found`、空 data；
- `allow_direct=false` / 未配置：`Status: 503`、`Description: No Responders`、空 data；
- direct 的 reply inbox 由客户端生成，差分只比较 data 与归一化后的响应头，不比较 inbox 随机值；
- 用户 headers 合并已由 S25 补齐（payload、用户行顺序、KV direct=true 已在那验证）。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端
    participant S as nats-server JetStream
    participant M as Stream messages
    C->>S: PUB $JS.API.DIRECT.GET.ORDERS reply=_INBOX.x {"seq":1}
    S->>M: Stream.allow_direct? get seq1
    M-->>S: orders.a seq1 data one time
    S-->>C: HMSG _INBOX.x（Nats-Stream:ORDERS, Nats-Subject:orders.a, Nats-Sequence:1, Nats-Time-Stamp:...）
    C->>S: PUB $JS.API.DIRECT.GET.ORDERS.orders.a reply=_INBOX.x（空）
    S->>M: last_by_subj orders.a → seq3
    S-->>C: HMSG data three headers seq3
    C->>S: PUB $JS.API.DIRECT.GET.ORDERS {"seq":9}
    S-->>C: 空 data HMSG Status:404 Description:Message Not Found
    C->>S: PUB $JS.API.DIRECT.GET.NODIRECT {"seq":1}
    S-->>C: 空 data HMSG Status:503 Description:No Responders
```

上游依据：`server/jetstream_api.go` 的 `jsDirectGetRequest`/`JSDirectMsgGet` 路由与
`jsDirectGetLastBySubjectPre`；`server/stream.go` 的 direct get 实现/消息 header；
nats-py 2.17 的 `get_msg(direct=True)`、`get_last_msg(direct=True)`、`get_msg(next=True,direct=True)`。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端
    participant P as client_task PUB
    participant H as handle_js_api
    participant M as State.js_streams
    participant R as publish_internal_reply
    C->>P: PUB $JS.API.DIRECT.GET.ORDERS reply=_INBOX.x {"seq":1}
    P->>H: DIRECT.GET 分支（在 API JSON 分支之前）
    H->>M: get(ORDERS)；allow_direct==true
    H->>M: js_find_message：seq=1
    M-->>H: JsMessage(orders.a,1,one,time)
    H->>R: headers Nats-Stream/Nats-Subject/Nats-Sequence/Nats-Time-Stamp + data
    R-->>C: HMSG _INBOX.x（无 reply，空则 404/503 状态头）
    C->>P: PUB ...DIRECT.GET.ORDERS {"seq":9}
    H->>M: js_find_message → None
    H->>R: empty data + NATS/1.0 404 Message Not Found
    R-->>C: HMSG 404（nats-py NotFoundError）
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| `DIRECT.GET` 按 seq 返回消息 data + Nats-Stream/Subject/Sequence/Time-Stamp | `jsDirectGetRequest` / stream direct get | `handle_js_api` 的 `DIRECT.GET` 分支、`js_find_message`、构造 headers | `tests/jetstream.rs` 10 个测试；`jetstream_direct.py`；`nats_py_jetstream_direct.py` |
| `last_by_subj` JSON 与 subject 路径 | direct get last-by-subject | `js_find_message` last_by_subj；subject 后缀构造同一查询 | Rust/差分；nats-py `get_last_msg(direct=True)` |
| `next_by_subj` direct 语义 | stream get next | 复用 S18 `js_find_message` next 分支 | Rust/差分 `direct-next-by-subj-json`；nats-py next=True direct |
| 缺失消息 404 Header | empty data HMSG 404 Message Not Found | `publish_internal_reply(..., 404 Message Not Found, empty)` | Rust header 断言；差分 `direct-missing-seq-9`；nats-py NotFoundError |
| allow_direct=false → 503 / NoRespondersError | stream direct get not enabled 时无 responder/503 | `allow_direct != true` 发送 503 No Responders HMSG | Rust 断言；差分 `direct-not-enabled-error`；nats-py NoRespondersError |
| 响应头动态时间、inbox 随机 | Nats-Time-Stamp / reply inbox | `format!("Nats-Time-Stamp: {}", msg.time)`；reply 由请求 inbox | 差分 normalize time；nats-py 断言 headers 存在且值语义正确 |

**差分结果**：`tests/differential/jetstream_direct.py` 共 **7 个归一化事件**：
`direct-seq-1`、`direct-seq-3`、`direct-last-by-subj-json`、`direct-next-by-subj-json`、
`direct-subject-path`、`direct-missing-seq-9`、`direct-not-enabled-error`；全部与参考一致。
