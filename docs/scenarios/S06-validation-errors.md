# S06 主题校验、协议错误与载荷限制

**范围**：订阅/发布主题校验、pedantic 的影响、非法控制行/参数、HPUB headers 未协商、
载荷超 `/max_payload`、控制行/CONNECT 行长度上限、关闭前已入队错误的排空。
不包含配置语法校验、TLS 握手错误、认证错误、慢消费者错误、权限错误或 JetStream API 错误。

## 1. 业务流程图

```mermaid
flowchart LR
    A["收到非法订阅过滤器"] --> B["仅拒绝该 SUB；回 -ERR；连接继续可用"]
    C["pedantic 客户端发布非法主题"] --> D["回 -ERR；消费完整载荷；不投递；连接继续可用"]
    E["非 pedantic 客户端发布非法主题"] --> F["消费载荷；不报错；匹配结果为空，不投递"]
    G["协议结构错误或超限"] --> H["尽量先入队 -ERR，再关闭该连接"]
    I["ENDPOINT 资源超限"] --> J["回 Maximum Payload Violation 或控制行错误，再关闭"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    L["读取一行控制行（有最大缓冲上限）"] --> U{"UTF-8 合法且能识别 opcode?"}
    U -- "否" --> EU["-ERR 'Unknown Protocol Operation'；关闭"]
    U -- "是" --> AL{"参数长度超过对应上限?"}
    AL -- "超 CONNECT 限制" --> EL["-ERR 'maximum control line exceeded'；关闭"]
    AL -- "超普通限制" --> EL
    AL -- "否" --> AR{"命令参数形状/数字合法?"}
    AR -- "否" --> EM["关闭（process* 返回 error，通常无内联 -ERR）"]
    AR -- "是" --> OP{"命令类型"}
    OP -- "SUB" --> VS{"主题过滤器合法?"}
    VS -- "否" --> ES["-ERR 'Invalid Subject'；连接继续"]
    VS -- "是" --> ADD["登记订阅（重复 SID 时先忽略）"]
    OP -- "PUB/HPUB" --> PED{"pedantic 且非字面主题?"}
    PED -- "是" --> EP["-ERR 'Invalid Publish Subject'；连接继续"]
    PED -- "否" --> SIZE{"size/total_len > max_payload?"}
    EP --> SIZE
    SIZE -- "是" --> EMX["-ERR 'Maximum Payload Violation'；关闭"]
    SIZE -- "否" --> CR{"payload 后两位是 CRLF?"}
    CR -- "否" --> EU2["-ERR 'Unknown Protocol Operation'；关闭"]
    CR -- "是" --> ROUTE["正常 ack/路由；非法主题的空 token 匹配为空"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    RAW["TCP 字节流"] --> RL["read_control_line(max_connect+64)"]
    RL --> LIMIT{"行长度/参数长度限制"}
    LIMIT -- "超限" --> ERR1["-ERR 'maximum control line exceeded'"]
    LIMIT -- "正常" --> PARSE["protocol::parse_command"]
    PARSE --> CMD["Command 枚举"]
    PARSE --> BAD["ParseCommandError::UnknownProtocol / Malformed"]
    CMD --> PED["subject 规则检查"]
    CMD --> PAY["read_payload(size)"]
    PAY --> GOOD["载荷 Bytes"]
    PAY --> BADTERM["坏 CRLF → Unknown Protocol Operation"]
    PED --> VALID{"is_valid_literal_subject"}
    VALID -- "否" --> ESUB["Invalid Publish Subject（仍继续）"]
    VALID -- "是" --> MATCH["Sublist::match_subject；空 token 直接空结果"]
    ERR1 --> TX["每连接 mpsc 队列"]
    BAD --> TX
    ESUB --> TX
    TX --> CLOSE["关闭连接前排空队列"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant S as nats-server

    C->>S: SUB foo..bar 1
    S->>S: processSubEx → acc.sl.Insert → ErrInvalidSubject
    S-->>C: -ERR 'Invalid Subject'
    Note over C,S: 连接保持；随后 PING 仍得到 PONG
    C->>S: PUB foo..bar 3 + abc
    S->>S: processPub：pedantic 且 IsValidLiteralSubject=false
    S-->>C: -ERR 'Invalid Publish Subject'
    S->>S: 读完载荷；processInboundClientMsg
    S-->>C: +OK（verbose）
    S->>S: Sublist.Match 空 token → emptyResult
    C->>S: NONSENSE
    S-->>C: -ERR 'Unknown Protocol Operation'
    S->>S: closeConnection(ProtocolViolation)
    C->>S: PUB foo 3 + abcXX
    S-->>C: -ERR 'Unknown Protocol Operation'
    S->>S: closeConnection
    C->>S: PUB foo 1048577（仅声明）
    S-->>C: -ERR 'Maximum Payload Violation'
    S->>S: closeConnection(MaxPayloadExceeded)，不读声明载荷
```

源码位置：

- [`server/parser.go` L140-L1267](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/parser.go#L140-L1267)：状态机、`parseErr`、`authErr`、拆包载荷读取。
- [`server/client.go` L3035-L3090](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L3035-L3090)：`processPub` 的尺寸/主题校验。
- [`server/client.go` L3193-L3233](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L3193-L3233)：插入失败回 `Invalid Subject`，以及 verbose 的先后顺序。
- [`server/client.go` L1633-L1656](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L1633-L1656)：`readLoop` 对错误是否再关闭的分流。
- [`server/client.go` L2655-L2659](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L2655-L2659)：`maxPayloadViolation`。
- [`server/client.go` L1281-L1323](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L1281-L1323)：最大控制行/最大 CONNECT 行。
- [`server/sublist.go` L1338-L1396](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/sublist.go#L1338-L1396)：`isValidSubject`、`isValidLiteralSubject`。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant T as client_task
    participant P as protocol/subject
    participant S as Mutex<State>
    participant W as write_loop

    C->>T: SUB foo..bar 1
    T->>P: parse_command
    T->>P: is_valid_subject("foo..bar") == false
    T->>W: send_error("Invalid Subject")
    Note over T,W: 不 break；连接继续处理下一行
    C->>T: PUB foo..bar 3 + abc
    T->>P: parse_command → Command::Pub
    T->>P: is_valid_literal_subject == false
    T->>W: -ERR 'Invalid Publish Subject'
    T->>T: read_payload(3)
    T->>S: lock；verbose 时 +OK 入队；publish
    S->>P: match_subject 空 token → 空结果
    C->>T: NONSENSE
    T->>W: send_error("Unknown Protocol Operation")
    T->>T: break；cleanup；drop client Arc
    W-->>C: 排空 -ERR 后关闭
    C->>T: PUB foo 1048577
    T->>W: send_error("Maximum Payload Violation")
    T->>T: break（未分配/未读取载荷）
```

## 6. 错误语义对照表

以下每一行都由官方 `nats-server v2.15.4` 与 `nats-rs` 的差分 transcript 或 Rust 集成测试验证：

| 输入 | nats-server 可见结果 | nats-rs 可见结果 | 连接 |
|---|---|---|---|
| `SUB foo..bar 1`（verbose:true） | `-ERR 'Invalid Subject'`（该 SUB 无 +OK） | 相同 | 保持 |
| `PUB foo..bar 3` + abc（pedantic:true, verbose:true） | `-ERR 'Invalid Publish Subject'`，随后 `+OK`，不投递 | 相同 | 保持 |
| 同上但 pedantic:false | 无错误，+OK，载荷被消费，无投递 | 相同 | 保持 |
| `CONNECT {"protocol":2}` | `-ERR 'invalid client protocol'` 后 EOF | 相同 | 关闭 |
| `CONNECT {"no_responders":true,"headers":false}` | `-ERR 'no responders requires headers support'` 后 EOF | 相同 | 关闭 |
| `CONNECT {broken}` | EOF，无内联 `-ERR` | 相同 | 关闭 |
| `CONNECT {"verbose":"yes"}` | EOF，无内联 `-ERR` | 相同 | 关闭 |
| HPUB 而 `headers` 未协商 | EOF，无内联 `-ERR`，在消费载荷之前关闭 | 相同 | 关闭 |
| 未知 opcode `BOGUS` | `-ERR 'Unknown Protocol Operation'` 后 EOF | 相同 | 关闭 |
| `PUB foo only-two`（参数形状错） | EOF，无内联 `-ERR` | 相同 | 关闭 |
| 载荷后两位不是 CRLF | `-ERR 'Unknown Protocol Operation'` 后 EOF | 相同 | 关闭 |
| `PUB foo 1048577` 超过默认 1 MiB | `-ERR 'Maximum Payload Violation'` 后 EOF，不读载荷 | 相同 | 关闭 |
| `SUB ` 后 4100 个 `a` 再 ` 1`（超 4096 控制行） | `-ERR 'maximum control line exceeded'` 后 EOF | 相同 | 关闭 |

另一个已由差分 S01 客户端 `s01-c4` 覆盖的解析器细节：上游进入 `OP_PING`/`OP_PONG`
状态后对换行前的其他字节没有 `default` 错误分支，因此 `PING`/`PONG` 后面在同一行附加任意文本
都会被忽略（仍分别触发 PONG 或静默消费）；`SUBx`/`PUBx`/`CONNECTx` 则不是合法命令。
`protocol::parse_command` 对前四个 ASCII 字节为大小写不敏感 `PING`/`PONG` 的输入采用相同前缀规则。

**已实现范围内未观测到差异**。仍需在后续轮次补齐的更大范围错误路径包括认证/权限、
TLS、集群路由、JetStream、慢消费者和配置重载错误。
