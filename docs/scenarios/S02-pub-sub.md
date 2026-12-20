# S02 发布订阅与通配符路由

**范围**：`SUB`/`PUB`、字面主题、`*` 与 `>` 通配符、回复主题透传、原始二进制载荷、
空载荷、echo=true 时发送者的普通订阅也收到副本。跨服务器路由、账户导入导出、主题映射和
JetStream 不在本场景的 v0.1.0 已实现范围。

## 1. 业务流程图

```mermaid
flowchart LR
    A["订阅者选择主题过滤器"] --> B["SUB subject [queue] sid"]
    B --> C["服务器登记路由兴趣"]
    D["发布者选择字面主题、可选回复、载荷"] --> E["PUB subject [reply] size"]
    E --> F["服务器按 token 匹配订阅"]
    C --> F
    F --> G["每个匹配普通订阅收到一份"]
    G --> H{"还有下一个匹配?"}
    H -- "是" --> G
    H -- "否" --> I["发布完成"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    S(["控制行"]) --> OP{"opcode"}
    OP -- "SUB" --> SV{"sid 已存在?"}
    SV -- "是" --> SD["忽略新订阅；verbose 时 +OK"]
    SV -- "否" --> VS{"主题过滤器合法?"}
    VS -- "否" --> SE["-ERR 'Invalid Subject'；连接保持"]
    VS -- "是" --> INS["insert：* → pwc；末尾 > → fwc；其余 next"]
    INS --> OK1["若 verbose：+OK"]
    OP -- "PUB" --> PA["解析 subject、reply、size"]
    PA --> PED{"pedantic 且非字面主题?"}
    PED -- "是" --> PE["-ERR 'Invalid Publish Subject'；继续读载荷"]
    PED -- "否" --> MAX{"size > max_payload?"}
    MAX -- "是" --> ME["-ERR 'Maximum Payload Violation' 并关闭"]
    MAX -- "否" --> READ["读 size 字节和 CRLF"]
    READ --> TERM{"结尾为 CRLF?"}
    TERM -- "否" --> UE["-ERR 'Unknown Protocol Operation' 并关闭"]
    TERM -- "是" --> ACK["若 verbose：+OK"]
    ACK --> M["Sublist.match_subject"]
    M --> P1["遍历 psubs"]
    P1 --> E1{"target 是发送者且 echo=false?"}
    E1 -- "是" --> SKIP["跳过该订阅"]
    E1 -- "否" --> D1["构建 MSG/HMSG 并入队 target"]
    SKIP --> P1
    D1 --> P1
    P1 --> DONE["路由结束"]
```

`>` 只有在作为最后一个 token 且是唯一字符时才是通配符；它要求至少一个剩余 token，
因此 `foo.>` 不匹配 `foo`。`foo.*bar` 中的 `*bar` 是字面 token。

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph IN["输入与解析"]
        PUB["PUB 控制行"] --> ARGS["subject / reply / size"]
        RAW["载荷 bytes + CRLF"] --> PAY["payload bytes（不含 CRLF）"]
    end
    subgraph IDX["路由索引"]
        SUB["SUB 过滤器"] --> TOK["按 '.' 拆 token"]
        TOK --> TRIE["trie: next / pwc / fwc"]
        TRIE --> IDS["psubs: Vec<subscription-id>；qsubs: 按队列名分组"]
    end
    ARGS --> MATCH["match_subject(subject)"]
    IDS --> MATCH
    PAY --> MATCH
    MATCH --> RES["MatchResult { psubs, qsubs }"]
    RES --> GUARD{"echo / headers 能力 / 队列选择"}
    GUARD --> FRAME["MSG 或 HMSG 帧"]
    FRAME --> TX["每连接 mpsc 队列"]
    TX --> SOCK["TCP bytes"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant P as 发布者
    participant S as nats-server
    participant A as Account.sl
    participant B as 订阅者

    B->>S: SUB foo.* one / SUB foo.> rest
    S->>A: Insert(subscription)
    P->>S: PUB foo.bar reply 11 + payload
    S->>S: parser.go → processPub(arg)
    S->>S: 读载荷与 CRLF
    S->>S: processInboundClientMsg
    S-->>P: +OK（若 verbose）
    S->>A: Match("foo.bar")
    A-->>S: SublistResult{psubs,qsubs}
    loop 每个 psub
        S->>S: deliverMsg → msgHeader + outbound queue
        S-->>B: MSG foo.bar sid reply 11
    end
```

源码位置：

- [`server/client.go` L3040-L3090](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L3040-L3090)：`processPub`。
- [`server/client.go` L3116-L3262](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L3116-L3262)：`parseSub`、`processSubEx`。
- [`server/client.go` L4593-L4775](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L4593-L4775)：`processInboundClientMsg`。
- [`server/client.go` L5639-L5738](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L5639-L5738)：普通订阅投递循环。
- [`server/sublist.go` L375-L460](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/sublist.go#L375-L460)：`Insert`。
- [`server/sublist.go` L555-L664](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/sublist.go#L555-L664)：`Match` 与 token 扫描。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant P as 发布者 client_task
    participant S as Mutex<State>
    participant SL as Sublist
    participant B as 订阅者 ClientShared
    participant W as 订阅者 write_loop

    B->>S: SUB foo.* one
    S->>SL: insert(id, "foo.*", None)
    S->>S: subs[id] + record.sids["one"]
    P->>P: read_control_line → parse_command → PUB
    P->>P: read_payload(size)
    P->>S: lock
    P->>P: 若 verbose：+OK 入队
    S->>SL: match_subject("foo.bar")
    SL-->>S: MatchResult
    loop 每个 psub id
        S->>S: deliver：检查 echo，构造 MSG/HMSG
        S->>B: tx.send(frame)
        B->>W: FIFO 字节
        W-->>P: （独立 socket）MSG 到达订阅者
    end
    S->>S: unlock
```

## 6. 上游到 Rust 的对应与验证

| 规则 | nats-server | nats-rs | 验证 |
|---|---|---|---|
| 主题语法与 `*`/`>` 终止规则 | `sublist.go:isValidSubject`、`Insert` | `subject.rs::is_valid_subject`、`sublist.rs::insert` | 单元 `valid_subjects_match_upstream_rules`、`literal_single_and_full_wildcards` |
| 队列外普通订阅全量投递 | `processMsgResults` 普通循环 | `State::publish` 的 `result.psubs` 循环 | Rust `wildcard_routing_delivers_exact_and_matching_filters` |
| 回复主题保留 | `msgHeader(dsubj, creply, sub)` | `build_frame(subject, reply, ...)` | 差分 S02 中带 `_INBOX.r` 的 MSG 事件 |
| 载荷为任意字节 | `msg` 切片原样复制 | `Vec<u8>` / `Bytes` 原样复制 | Rust `fragmented_pipelined_binary_payload_round_trip` |
| 空载荷 | size=0 后只读 CRLF | `read_payload(0)` 只读 CRLF | 差分 S02 的 `PUB foo 0` / `PUB other 0` |
| 非 pedantic 的非法主题 | `Sublist.Match` 空 token 返回空结果 | `match_subject` 空 token 返回空 `MatchResult` | Rust `invalid_subscription_and_pedantic_publish_errors_keep_connection_open`；差分 S05 |

**未在当前范围**：跨账户/跨服务器路由、主题映射、shadow subscription、叶节点/gateway 投递、
JetStream 服务端投递、消息追踪、权限拒绝规则、最大订阅数。
