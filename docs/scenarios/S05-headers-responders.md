# S05 Headers、No Responders 与 Echo 控制

**范围**：`HPUB`/`HMSG`、`headers` 协商、向不通晓 headers 的订阅者剥离头部、
`no_responders` 的 503 状态帧、`echo:false` 对普通与队列投递的影响。
不包含 JetStream 的 `Nats-*` 元数据解释、header 值校验、认证、消息追踪或 TLS。

## 1. 业务流程图

```mermaid
flowchart LR
    A["请求者订阅 Inbox"] --> B["发送 HPUB：subject + reply + headers + payload"]
    B --> C{"订阅者是否协商 headers?"}
    C -- "是" --> D["收到 HMSG：原 headers + payload"]
    C -- "否" --> E["收到 MSG：只有 payload"]
    B --> F{"是否存在匹配订阅?"}
    F -- "否，且请求者支持 no_responders" --> G["收到 503 HMSG：Nats-Subject 为原主题"]
    F -- "否，未启用 no_responders" --> H["无响应帧"]
    I["客户端以 echo:false 发布"] --> J{"目标是发送者自己的订阅?"}
    J -- "是" --> K["跳过；队列组尝试下一个成员"]
    J -- "否" --> L["正常投递"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    C(["CONNECT 选项更新"]) --> H["headers = opts.headers（服务器支持 headers）"]
    H --> V{"protocol 合法?"}
    V -- "否" --> E1["-ERR 'invalid client protocol' 并关闭"]
    V -- "是" --> NR{"no_responders 且 !headers?"}
    NR -- "是" --> E2["-ERR 'no responders requires headers support' 并关闭"]
    NR -- "否" --> P(["HPUB 控制行"])
    P --> NE{"client.headers?"}
    NE -- "否" --> E3["关闭连接（无 -ERR）；不读 payload"]
    NE -- "是" --> PED{"pedantic 且 subject 非法?"}
    PED -- "是" --> PE["-ERR 'Invalid Publish Subject'；继续处理"]
    PED -- "否" --> MAX{"total_len > max_payload?"}
    PE --> MAX
    MAX -- "是" --> E4["-ERR 'Maximum Payload Violation' 并关闭"]
    MAX -- "否" --> READ["读 total_len 字节 + CRLF；按 header_len 切分"]
    READ --> MATCH["匹配订阅并按正常/队列规则选择目标"]
    MATCH --> DH{"任一目标非 echo 抑制且成功入队?"}
    DH -- "是" --> HB["普通目标：+OK 先入队，再投递"]
    HB --> T{"目标 headers?"}
    T -- "是" --> HMSG["HMSG subject sid [reply] hdr_len total_len + headers + payload"]
    T -- "否" --> MSG["MSG subject sid [reply] payload_len + payload"]
    DH -- "否" --> NR2{"didDeliver=false 且 reply 非空 且 发送者 no_responders?"}
    NR2 -- "否" --> DONE["无投递，结束"]
    NR2 -- "是" --> RS{"发送者自己有匹配 reply 的普通订阅?"}
    RS -- "否" --> DONE
    RS -- "是" --> S503["在 reply 上发 HMSG 503：Nats-Subject: 原 subject；payload 为空"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    WA["HPUB ASCII 控制行"] --> A["subject / reply / header_len / total_len"]
    WB["total_len 字节 wire data"] --> SPLIT["split_at(header_len)"]
    A --> SPLIT
    SPLIT --> HB["headers bytes（包含结尾 CRLFCRLF）"]
    SPLIT --> PB["payload bytes"]
    HB --> CAP{"目标 headers 能力"}
    PB --> CAP
    CAP -- "true" --> HF["HMSG：header_len + total_len + headers + payload"]
    CAP -- "false" --> PF["MSG：仅 payload，payload_len"]
    MATCH["无匹配且 no_responders"] --> R["查找 sender 的 reply 普通订阅 SID"]
    R --> H503["固定 32 字节头 + len(subject)<br/>NATS/1.0 503<br/>Nats-Subject: subject"]
    H503 --> F503["HMSG reply sid hdrLen hdrLen + header + 空 payload + CRLF"]
```

503 头长度按上游固定公式计算：`header_len = 32 + len(original_subject)`。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C1 as 请求者 c1
    participant C2 as headers:true 订阅者
    participant C3 as headers:false 订阅者
    participant S as nats-server

    C1->>S: CONNECT headers:true no_responders:true
    S->>S: c.headers = supportsHeaders && opts.Headers
    C1->>S: SUB foo 1；SUB _INBOX.r 9
    C2->>S: CONNECT headers:true；SUB foo 2
    C3->>S: CONNECT headers:false；SUB foo 3
    C1->>S: HPUB foo _INBOX.x 25 28 + headers + xyz
    S->>S: processHeaderPub → processInboundClientMsg
    S->>S: processMsgResults → deliverMsg
    S-->>C1: HMSG foo 1 _INBOX.x 25 28 + 原 headers + xyz
    S-->>C2: HMSG foo 2 _INBOX.x 25 28 + 原 headers + xyz
    S-->>C3: MSG foo 3 _INBOX.x 3 + xyz
    C1->>S: PUB missing _INBOX.r 3 + abc
    S->>S: Match("missing") 为空
    S-->>C1: +OK（verbose）
    S->>S: subForReply("_INBOX.r") 找到 sid 9
    S-->>C1: HMSG _INBOX.r 9 39 39<br/>NATS/1.0 503 / Nats-Subject: missing<br/>空载荷
```

源码位置：

- [`server/client.go` L2963-L3038](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L2963-L3038)：`processHeaderPub`。
- [`server/client.go` L2402-L2445](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L2402-L2445)：CONNECT 解析、`c.headers`。
- [`server/client.go` L2554-L2574](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L2554-L2574)：`no_responders` 需要 headers。
- [`server/client.go` L3903-L3916](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L3903-L3916)：`deliverMsg` 的 echo 拒绝。
- [`server/client.go` L4033-L4040](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L4033-L4040)：目标不支持 headers 时 `msg[c.pa.hdr:]`。
- [`server/client.go` L4759-L4772](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L4759-L4772)：503 no responders。
- [`server/client.go` L4777-L4786](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L4777-L4786)：`subForReply` 仅检查普通订阅。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C1 as c1 client_task
    participant C2 as c2 ClientShared
    participant C3 as c3 ClientShared
    participant S as Mutex<State>

    C1->>S: CONNECT；SUB foo / _INBOX.r
    C2->>S: CONNECT；SUB foo
    C3->>S: CONNECT headers:false；SUB foo
    C1->>C1: HPUB 控制行：检查 headers、pedantic、max_payload
    C1->>C1: read_payload：读 total_len + CRLF
    C1->>S: lock；verbose 时 +OK 入队；publish(foo, reply, headers, payload)
    S->>S: match_subject("foo")
    S->>C1: build_frame → HMSG（target.head=true）
    S->>C2: build_frame → HMSG（target.head=true）
    S->>C3: build_frame → MSG 仅 payload（target.head=false）
    S->>S: 无匹配 didDeliver=false
    C1->>S: PUB missing _INBOX.r
    S->>S: reply_sid(c1.id, "_INBOX.r") = "9"
    S->>C1: build_no_responders_frame → HMSG 503
    Note over S: 503 只发给 sender 自己匹配 reply 的普通订阅
```

## 6. 上游到 Rust 的对应与验证

| 规则 | nats-server | nats-rs | 验证 |
|---|---|---|---|
| `headers` 能力决定 HPUB 是否允许 | `processHeaderPub` 检查 `c.headers` | `Command::Hpub` 先检查 `client.headers` | Rust `hpub_without_headers_is_rejected_before_payload_consumption`；差分 S05 |
| 头部长度超总长是解析错误 | `processHeaderPub` 返回 error | `protocol::parse_command` 返回 `Malformed` | 单元 `pub_and_hpub_argument_shapes` |
| headers 透传 / 剥离 | `deliverMsg` + `msgHeader` | `build_frame(..., target_headers, headers, payload)` | 单元 `header_frames_are_stripped_for_old_clients`；Rust `headers_forward_strip_and_no_responders`；差分 S04 |
| 503 头长度与正文 | `processInboundClientMsg` 字符串格式 | `build_no_responders_frame` | 单元 `no_responders_frame_matches_upstream_constant_header`；差分 S04 |
| no_responders 与 headers 组合 | `processConnect` | `Command::Connect` 的校验 | Rust `connect_validation_errors_flush_and_close`；差分 S05 |
| echo:false 跳过自己、继续队列候选 | deliverMsg 返回 false + qsubs 循环 | `publish` 的 echo 判断 + continue | Rust `echo_false_skips_sender_for_plain_and_queue_delivery` |

**未在当前范围**：请求超时本身（由客户端实现）、JetStream 的 ACK/元数据头、header 语义解析与
重写、认证授权、消息追踪头、服务导入 header 修正。
