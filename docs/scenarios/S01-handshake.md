# S01 连接握手与会话探测

**范围**：客户端 TCP 建连、初始 `INFO`、`CONNECT` 选项、默认选项、`PING`/`PONG`、
首个 `PING` 触发的异步 `connect_info`。不包含认证、TLS、WebSocket、配置重载或服务端定时心跳。

**基线**：`nats-server v2.15.4`，提交 `0045630c9d65e23d6173642b071d4c5d78d0de87`。

## 1. 业务流程图

```mermaid
flowchart LR
    A["客户端建立 TCP 连接"] --> B["接收初始 INFO"]
    B --> C{"客户端发送 CONNECT?"}
    C -- "是" --> D["增量更新连接选项"]
    C -- "否，无认证模式" --> E["使用默认选项继续"]
    D --> F["发送 PING 探测"]
    E --> F
    F --> G["接收 PONG"]
    G --> H["可进行发布与订阅"]
    H --> I{"首个 PING 且 protocol >= 1?"}
    I -- "是" --> J["额外收到 connect_info INFO"]
    I -- "否" --> K["不再有异步 INFO"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    S(["accept 新连接"]) --> I["生成 INFO：server_id、server_name、version=2.15.4、proto=1、headers=true、max_payload"]
    I --> L["循环读取控制行"]
    L --> C{"命令"}
    C -- "CONNECT" --> J["JSON 反序列化并合并到 ClientOpts"]
    J --> J1{"JSON 类型合法?"}
    J1 -- "否" --> X["关闭连接（无 -ERR）"]
    J1 -- "是" --> J2{"此前已 CONNECT?"}
    J2 -- "是" --> CL["清空该连接原订阅与 SID 索引"]
    J2 -- "否" --> P
    CL --> P{"protocol 在 0..=1?"}
    P -- "否" --> EP["发送 -ERR 'invalid client protocol' 并关闭"]
    P -- "是" --> H{"no_responders 且 !headers?"}
    H -- "是" --> EH["发送 -ERR 'no responders requires headers support' 并关闭"]
    H -- "否" --> V{"verbose?"}
    V -- "是" --> OK["发送 +OK"]
    V -- "否" --> L
    OK --> L
    C -- "PING" --> PO["发送 PONG"]
    PO --> F{"connect_received?"}
    F -- "否" --> L
    F -- "是" --> FP{"first_pong_sent 原为 false?"}
    FP -- "否" --> L
    FP -- "是" --> SET["置 first_pong_sent=true"]
    SET --> PR{"protocol >= 1?"}
    PR -- "是" --> AI["发送 INFO：connect_info=true, remote_account=$G"]
    PR -- "否" --> L
    AI --> L
    C -- "PONG" --> L
```

关键细节：字段缺失或为 `null` 时保留已有值；`CONNECT {}` 的默认值是
`verbose=true, pedantic=true, echo=true, protocol=0, headers=false, no_responders=false`
（上游 `defaultOpts`）。首个 CONNECT 后的第一次 `PING` 即使 `protocol=0` 也会消耗
`firstPongSent`，所以之后第二次 CONNECT 把 protocol 改为 1 不会再补发异步 INFO。
上游在 `OP_PING`/`OP_PONG` 状态会忽略换行前附加的任意字节；v0.1.0 的
`protocol::parse_command` 也接受 `PING`/`PONG` 后同一行的附加文本（差分 S01 `s01-c4` 验证）。

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph UP["nats-server（Go）"]
        T1["TCP bytes"] --> P1["parser.go 状态机"]
        P1 --> C1["ClientOpts 结构体"]
        P1 --> PI1["Info 结构体"]
        C1 --> X1["json.Marshal(Info)"]
        PI1 --> X1
        X1 --> O1["INFO JSON + 尾随空格 + CRLF"]
        O1 --> OUT1["client.out 写循环"]
    end
    subgraph RS["nats-rs（Rust）"]
        T2["TCP bytes"] --> P2["read_control_line → parse_command"]
        P2 --> C2["ClientOptions"]
        P2 --> PI2["InfoJson 序列化结构"]
        C2 --> X2["serde_json::to_string"]
        PI2 --> X2
        X2 --> O2["INFO JSON + 尾随空格 + CRLF"]
        O2 --> OUT2["mpsc 队列 → write_loop"]
    end
```

字段映射：

| 数据 | nats-server | nats-rs |
|---|---|---|
| 连接级选项 | `client.opts`（JSON 未出现字段保留旧值） | `ClientOptions`，同样逐字段合并 |
| 投递标志 | `c.echo/c.headers/c.opts.NoResponders` | `ClientShared` 的原子布尔字段 |
| 协议版本 | `c.opts.Protocol` | `ClientShared.protocol: AtomicI64` |
| 首个 PING 标记 | `c.flags[firstPongSent]` | `ClientShared.first_pong_sent: AtomicBool` |
| INFO 输出 | `generateClientInfoJSON` + `client.out` | `ServerShared::info_bytes` + `mpsc::UnboundedSender<Bytes>` |

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant L as TCP accept
    participant S as nats-server client.go

    C->>L: TCP connect
    L->>S: createClientEx
    S-->>C: INFO 初始块
    C->>S: CONNECT JSON
    S->>S: processConnect → json.Unmarshal(arg, &c.opts)
    S->>S: c.headers = supportsHeaders && opts.Headers
    S->>S: 校验 protocol / no_responders 组合
    S-->>C: +OK（若 verbose）
    C->>S: PING
    S->>S: processPing → sendPong
    S-->>C: PONG
    alt 首个 PING 且 protocol >= 1
        S->>S: copyInfo + connect_info/remote_account
        S-->>C: INFO connect_info
    end
    C->>S: 后续 PING
    S-->>C: PONG（无额外 INFO）
```

源码位置：

- [`server/server.go` L108-L167](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L108-L167)：`Info`。
- [`server/server.go` L4088-L4177](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L4088-L4177)：连接创建与初始 INFO。
- [`server/client.go` L682-L712](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L682-L712)：`ClientOpts` 与 `defaultOpts`。
- [`server/client.go` L2370-L2574](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L2370-L2574)：`processConnect`。
- [`server/client.go` L2804-L2821](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L2804-L2821)：带 `client_id` 的 INFO 编码。
- [`server/client.go` L2843-L2899](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L2843-L2899)：`processPing`。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant A as accept_loop
    participant T as client_task
    participant ST as Mutex<State>
    participant W as write_loop

    C->>A: TCP connect
    A->>T: spawn client_task
    T->>ST: 分配 client_id，登记 ClientRecord
    T->>W: 入队初始 INFO
    W-->>C: INFO 初始块
    C->>T: CONNECT JSON
    T->>T: parse_command → parse_connect_options
    T->>T: 若曾连接：clear_client_subs
    T->>T: store_options + connect_received=true
    T->>W: 校验后按 verbose 入队 +OK
    C->>T: PING
    T->>W: 入队 PONG
    alt connect_received 且 first_pong_sent 旧值为 false 且 protocol >= 1
        T->>T: first_pong_sent=true
        T->>W: 入队 connect_info INFO
    else 首个 PING 但 protocol == 0
        T->>T: 仍置 first_pong_sent=true
    end
    W-->>C: PONG，随后可能 INFO
```

## 6. 上游到 Rust 的对应与验证

| 规则 | nats-server | nats-rs | 验证 |
|---|---|---|---|
| 初始 INFO 字段与能力 | `createClientEx`、`generateClientInfoJSON` | `server.rs::ServerShared::info_bytes` | Rust `initial_info_advertises_target_protocol`；差分 S01 |
| 空/缺省 CONNECT 选项 | `defaultOpts` + `json.Unmarshal` | `ClientOptions::default` + `parse_connect_options` | Rust `options_use_upstream_defaults_and_partial_updates` |
| 字段类型错误被拒绝 | `encoding/json` 返回错误 | `serde_json::Value` + 显式类型校验 | Rust `connect_validation_errors_flush_and_close` |
| PONG 后异步 connect INFO 仅一次 | `processPing` | `client_task` 的 `Command::Ping` 分支 | Rust `connect_defaults_and_protocol_one_first_pong_connect_info`；差分 S01 |
| 错误协议/headers 组合 | `processConnect` | `client_task` 的 `Command::Connect` 分支 | Rust `connect_validation_errors_flush_and_close`；差分 S01 |

**已知范围外**：认证失败、JWT/nkey、TLS、profiling、monitor HTTP、`INFO` 中
`go/git_commit/api_lvl/xkey` 字段、服务端主动定时发送 `PING` 与最大未响应 PING 断连。
