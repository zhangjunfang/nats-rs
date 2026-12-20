# S07 简单身份认证：user/pass、token 与认证超时

**范围**：上游 CLI/配置中的单一 `--user`/`--pass`、`--auth` token；`INFO.auth_required`；
未认证命令门禁；CONNECT 后再次认证与凭据字段保留；默认 2 秒认证超时；
token 对 user/pass 的优先级。**不包含** nkey、JWT/operator、多用户配置、bcrypt 密码、
`no_auth_user`、TLS 证书映射、权限 allow/deny、认证 callout 或账户。

## 1. 业务流程图

```mermaid
flowchart LR
    A["运维配置 --user/--pass 或 --auth"] --> B["服务器生成 INFO：auth_required=true"]
    C["客户端连接"] --> B
    B --> D["客户端在 CONNECT 中提交凭据"]
    D --> E{"凭据匹配?"}
    E -- "是" --> F["允许发布、订阅与 PING/PONG"]
    E -- "否" --> G["-ERR 'Authorization Violation' 并关闭"]
    B --> H{"2 秒内收到 CONNECT?"}
    H -- "否" --> I["-ERR 'Authentication Timeout' 并关闭"]
    H -- "是" --> D
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    S(["启动配置"]) --> A{"username 或 auth_token 非空?"}
    A -- "否（只有 --pass）" --> N["auth_required=false；不启用认证"]
    A -- "是" --> R["auth_required=true；每个新连接启动 AuthTimeout 计时"]
    R --> E["等待首条命令"]
    N --> E
    E --> C{"第一条命令是 CONNECT?"}
    C -- "否，且认证启用" --> AV["-ERR 'Authorization Violation'；关闭"]
    C -- "是" --> T["清除认证超时计时器"]
    C -- "否，认证未启用" --> OP["进入普通协议处理"]
    T --> J["JSON 合并到当前 ClientOpts；保留未出现/为 null 的字段"]
    J --> JV{"JSON 类型合法?"}
    JV -- "否" --> CL["关闭（无内联 -ERR）"]
    JV -- "是" --> SC{"本次不是首次 CONNECT?"}
    SC -- "是" --> CLEAR["清空该连接旧订阅"]
    SC -- "否" --> CHK
    CLEAR --> CHK{"token 非空?"}
    CHK -- "是" --> TK{"client.auth_token == server token?"}
    CHK -- "否" --> U{"username 非空?"}
    U -- "是" --> UP{"client.user == server user 且<br/>client.pass == server password?"}
    U -- "否" --> OKA["认证通过（无认证配置）"]
    TK -- "否" --> AV
    TK -- "是" --> OKA
    UP -- "否" --> AV
    UP -- "是" --> OKA
    OKA --> PV["校验 protocol 0..=1、no_responders/headers"]
    PV --> VK{"verbose?"}
    VK -- "是" --> SOK["+OK"]
    VK -- "否" --> KEEP
    SOK --> KEEP["启动/重启 keepalive 计时器"]
    E --> TO{"AuthTimeout 到期?"}
    TO -- "是" --> AT["-ERR 'Authentication Timeout'；关闭"]
```

关键规则：

- 仅设置 `--pass` 不会启用认证；上游 `configureAuthorization` 只检查 `Username` 与 `Authorization` 是否非空。
- 同时存在 `--auth` 与 `--user/--pass` 时，**token 优先**：只提交正确 user/pass 而不带 token 会被拒绝。
- `CONNECT` 开始处理即清除认证超时计时器；随后若 JSON 非法则直接关闭，不再发送超时错误。
- 已认证连接的第二次 `CONNECT` 仍会重新执行认证；未出现的 `user`/`pass`/`auth_token` 字段保留上次值。
- 密码/token 比较使用常量时间字节比较，不记录明文。

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph CFG["服务器配置"]
        USER["--user → ServerConfig.username"]
        PASS["--pass → ServerConfig.password"]
        TOK["--auth → ServerConfig.auth_token"]
    end
    subgraph WIRE["客户端 CONNECT JSON"]
        JU["user"]
        JP["pass"]
        JT["auth_token"]
    end
    USER --> AUTH["credentials_match"]
    PASS --> AUTH
    TOK --> AUTH
    JU --> MERGE["ClientOptions 增量合并"]
    JP --> MERGE
    JT --> MERGE
    MERGE --> AUTH
    AUTH --> DEC{"匹配?"}
    DEC -- "否" --> ERR["-ERR 'Authorization Violation'"]
    DEC -- "是" --> FLOW["SUB/PUB/UNSUB/PING/PONG"]
    TOK -. "非空时优先" .-> AUTH
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant S as nats-server
    participant A as auth.go

    C->>S: TCP connect
    S-->>C: INFO {... auth_required:true ...}
    S->>S: setAuthTimer(AUTH_TIMEOUT)
    C->>S: CONNECT {user, pass} 或 {auth_token}
    S->>S: processConnect → clearAuthTimer
    S->>S: json.Unmarshal(arg, &c.opts)
    S->>A: checkAuthentication(c) → isClientAuthorized
    alt token 非空
        A->>A: comparePasswords(opts.Authorization, c.opts.Token)
    else username 非空
        A->>A: username 相等 且 comparePasswords(password, c.opts.Password)
    else 无认证配置
        A-->>S: true
    end
    alt 匹配
        A-->>S: true
        S-->>C: +OK（若 verbose）
    else 不匹配
        S-->>C: -ERR 'Authorization Violation'
        S->>S: closeConnection(AuthenticationViolation)
    end
    Note over S,C: 若超时前没有 CONNECT
    S-->>C: -ERR 'Authentication Timeout'
    S->>S: closeConnection(AuthenticationTimeout)
```

源码位置：

- [`server/auth.go` L320-L343](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/auth.go#L320-L343)：`configureAuthorization` 决定 `auth_required`。
- [`server/auth.go` L873-L883](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/auth.go#L873-L883)：简单认证选项复制。
- [`server/auth.go` L1325-L1339](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/auth.go#L1325-L1339)：token 优先、user/pass 检查。
- [`server/auth.go` L1811-L1827](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/auth.go#L1811-L1827)：`comparePasswords` 常量时间比较（非 bcrypt 分支）。
- [`server/client.go` L2370-L2488](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L2370-L2488)：`processConnect` 清计时器、JSON 解析、认证调用。
- [`server/client.go` L2598-L2636](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L2598-L2636)：`authTimeout` 与 `authViolation`。
- [`server/parser.go` L165-L218](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/parser.go#L165-L218)：`authSet` 在非 CONNECT 首命令前的门禁。
- [`server/opts.go` L6524-L6526](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6524-L6526)：CLI `--user`、`--pass`、`--auth`。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant T as client_task
    participant CFG as ServerConfig
    participant W as write_loop

    C->>T: TCP connect
    T->>W: 入队 INFO（若启用认证则 auth_required:true）
    T->>T: auth_deadline = now + auth_timeout；authorized=false
    C->>T: CONNECT JSON
    T->>T: 清除 auth_deadline；parse_command → Command::Connect
    T->>T: parse_connect_options 增量合并
    T->>CFG: credentials_match(user, pass, token)
    alt 匹配
        CFG-->>T: true
        T->>T: authorized=true；store_options
        T->>W: 校验 protocol/headers 后入队 +OK
        T->>T: 启动 keepalive_task
    else 不匹配
        CFG-->>T: false
        T->>W: send_error("Authorization Violation")
        T->>T: break；cleanup；关闭
    end
    Note over T,W: 超时分支直接在 select 中醒来
    T->>W: send_error("Authentication Timeout")
```

## 6. 上游到 Rust 的对应与验证

| 规则 | nats-server | nats-rs | 验证 |
|---|---|---|---|
| auth_required 判定 | `configureAuthorization` | `ServerConfig::auth_required` + `info_bytes` | Rust `userpass_auth_gate_and_failures`、`token_precedence_and_password_only_not_auth`；差分 S07 |
| token 优先 | `processClientOrLeafAuthentication` | `ServerConfig::credentials_match` | 差分 S07 `S07-token-precedence`（7 事件）；Rust 同名测试 |
| 错误凭据 | `authViolation` 发 `Authorization Violation` | `Command::Connect` 分支 | 差分 S07 userpass 27 事件 / token 10 事件 |
| 非 CONNECT 首命令被拒 | parser `authSet` | `if !authorized && !Connect` 门禁 | 差分 S07 `auth-ping-first` |
| 2 秒认证超时 | `setAuthTimer` → `authTimeout` | `auth_deadline` + `Authentication Timeout` | 差分 S07 `auth-timeout`；Rust 用 80ms 缩短验证同一分支 |
| 第二次 CONNECT 重新认证、字段保留 | `processConnect` + `json.Unmarshal` | `parse_connect_options` + `store_options` | Rust `second_connect_requires_auth_again_and_retains_old_credentials` |
| 只有 --pass 不启用认证 | `configureAuthorization` 条件 | `auth_required` 条件 | 差分 S07 `S07-password-only-not-auth`（4 事件） |

**未在当前范围**：bcrypt（`$2a$...` 密码哈希）、nkey challenge/nonce、JWT/operator/account、
多用户 `users: [...]`、`no_auth_user`、TLS 证书用户映射、认证 callout、权限与账户绑定、
认证审计事件。配置文件仅支持顶层标量子集，因而 v0.2.0 的认证配置通过上游同名的 CLI 参数触发。
