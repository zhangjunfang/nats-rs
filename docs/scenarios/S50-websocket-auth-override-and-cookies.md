# S50 WebSocket 专属认证覆盖、cookie 凭据与 auth_timeout

**范围**：v0.415.0。上游依据：`server/websocket.go` 的 `parseWebsocket`
（`authorization`/`authentication`、`no_auth_user`、`jwt_cookie`/`user_cookie`/`pass_cookie`/`token_cookie`）、
`validateWebsocketOptions` 的 users/nkeys 与 WebSocket 认证兼容性校验、
`wsConfigAuth`/`createWSClient`（`authOverride`、INFO `auth_required`、WS `AuthTimeout`）、
`server/auth.go::processClientOrLeafAuthentication` 的 WS 覆盖分支，以及
`server/client.go::processConnect` 的 cookie 回填与 `getRawAuthUser`。
候选实现：`src/config.rs`（`WebsocketConfig` 新字段/`auth_override`/`validate_websocket_auth`/
`websocket_auth_required`/`authenticate_websocket`/`parse_websocket_auth`）、
`src/websocket.rs`（`parse_cookies`/`Upgraded.cookies`）、`src/server.rs`（WS info auth_required、
session 级 auth_required/timeout、CONNECT 调用 `authenticate_websocket`）。

仅覆盖 WebSocket 专属简单认证覆盖（user/pass/token）、`no_auth_user`、user/pass/token cookie
回填和认证超时覆盖；JWT cookie 仍需 operator/trusted keys，本实现明确在启动时拒绝；
permessage-deflate、监控 WebSocket 投影等仍未实现。

## 1. 业务流程图

```mermaid
flowchart LR
    A["运维配置 authorization { users/token/user } + websocket { authorization, no_auth_user, *_cookie }"] --> B["启动校验：jwt_cookie 拒绝；global users/nkeys 与 WS username/token 互斥；WS no_auth_user 必须存在于全局 users/nkeys"]
    B -- "非法" --> X1["Server::start InvalidInput"]
    B -- "合法" --> C["TCP 客户端仍按全局认证配置"]
    B -- "合法" --> D["WebSocket 客户端：升级后读取 Cookie 头"]
    D --> E["CONNECT 缺失字段回填：user/pass/token cookie"]
    E --> F{"WS authOverride? (username/token/no_auth_user 非空)"}
    F -- "是" --> G["用 WS authorization 替换全局简单认证；仍保留全局 users/nkeys 查找"]
    F -- "否" --> H["沿用全局 users/nkeys/token/simple 配置"]
    G --> I{"认证成功?"}
    H --> I
    I -- "是" --> J["授权权限；/connz authorized_user 为用户名/用户名型 NKey"]
    I -- "否" --> X2["-ERR 'Authorization Violation' 并关闭"]
    J --> K["WS auth_timeout 非 0 覆盖全局认证超时"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse_websocket_block"] --> B["authorization/authentication → username/password/token/auth_timeout"]
    B --> C["no_auth_user / jwt_cookie / user_cookie / pass_cookie / token_cookie"]
    C --> D["WebsocketConfig.auth_override() = username|token|no_auth_user 非空（password-only 不激活）"]
    D --> E["validate_websocket_auth()"]
    E --> F{"jwt_cookie 非空?"}
    F -- "是" --> X1["trusted operators or trusted keys configuration is required for JWT authentication via cookie ..."]
    F -- "否" --> G{"global users/nkeys 非空?"}
    G -- "是" --> H{"ws.username 或 ws.token 非空?"}
    H -- "是" --> X2["websocket authentication username/token not compatible with presence of users/nkeys"]
    H -- "否" --> I["继续校验 WS no_auth_user 是否在全局 users/nkeys 中存在"]
    G -- "否" --> I
    I --> J{"存在?"}
    J -- "否" --> X3["no_auth_user present, but users/nkeys are not defined / not present as user or nkey"]
    J -- "是/空" --> K["启动监听；session 级 auth_required = global_auth_required || ws.auth_override"]
    K --> L["WS INFO auth_required = global_required || ws.auth_override；connect_info INFO = global_required"]
    K --> M["auth_timeout = ws.auth_timeout(非0) 否则 global auth_timeout"]
    M --> N["CONNECT 解析后：cookie 仅填充缺失/空字段"]
    N --> O["authenticate_websocket: 克隆 config；如 authOverride 则替换 username/password/token/no_auth_user"]
    O --> P["调用既有 authenticate_connect（users/nkeys/token/simple 顺序）"]
    P --> Q{"成功?"}
    Q -- "否" --> X4["Authorization Violation"]
    Q -- "是" --> R["设置 permissions/authorized_user；授权后继续"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph REQ["WebSocket 握手/CONNECT 输入"]
      A["HTTP Cookie: name=value; ..."] --> B["parse_cookies → HashMap（同名后值覆盖）"]
      C["CONNECT JSON username/password/token/nkey/sig/jwt"] --> D["ClientOptions 合并"]
    end
    subgraph CFG["配置"]
      E["WebsocketConfig.username/password/token"] --> G["auth_override()"]
      F["WebsocketConfig.no_auth_user/cookies/auth_timeout"] --> G
      H["Global ServerConfig users/nkey_users/username/auth_token"] --> I["clone 为有效认证配置"]
      G --> I
    end
    B --> J["缺失字段回填<br/>user_cookie/pass_cookie/token_cookie/jwt_cookie"]
    D --> J
    J --> K["authenticate_websocket"]
    I --> K
    K --> L["authenticate_connect -> permissions + authorized_user"]
    L --> M["ClientShared.permissions / authorized_user"]
    L --> N{"失败"}
    N --> O["-ERR 'Authorization Violation'"]
    M --> P["SUB/PUB/REQ 权限检查；/connz?auth=1 投影"]
    E --> Q["websocket_auth_required = global || override"]
    Q --> R["INFO auth_required / auth_deadline"]
```

## 4. nats-server v2.15.4 时序图

```mermaid
sequenceDiagram
    participant C as 官方 async-nats / 原始 WS 客户端
    participant W as websocket.go wsUpgrade/wsUpgrade 解析
    participant S as server.go createWSClient
    participant A as auth.go processClientOrLeafAuthentication
    participant M as client.go processConnect
    W->>W: 解析 Cookie 头（user/pass/token/jwt cookie 名）
    S->>S: info=s.copyInfo(); if !info.AuthRequired { info.AuthRequired=ws.authOverride }
    S->>S: authRequired=info.AuthRequired; c.nonce=info.Nonce
    S-->>C: INFO { auth_required, nonce }
    S->>S: authRequired ? setAuthTimer(ws.AuthTimeout 非0 ? ws.AuthTimeout : opts.AuthTimeout)
    C-->>M: CONNECT JSON
    M->>M: json.Unmarshal 合并 ClientOpts
    M->>M: 若 JWT/Username/Password/Token 为空，用 ws.cookie* 填充
    M->>A: authRequired 时执行认证
    A->>A: 根据 s.websocket.authOverride 选择 WS authorization 或全局 auth 配置
    A->>A: JWT -> nkeys -> users -> token/username 比较
    A-->>S: true/false；true 时 registerUser/RegisterNkeyUser
    S-->>C: 成功继续 / -ERR 'Authorization Violation'
    Note over S: global users/nkeys 存在时 validateWebsocketOptions 拒绝 WS username/token
    Note over S: WS no_auth_user 必须存在于全局 users/nkeys；可免凭据授权该身份
```

## 5. nats-rs v0.415.0 时序图

```mermaid
sequenceDiagram
    participant C as 官方 async-nats 0.53.0 / 原始 Rust WS 客户端
    participant S as server.rs websocket_client_task/run_client_session
    participant W as websocket.rs upgrade/handshake
    participant G as config.rs validate_websocket_auth/authenticate_websocket/authenticate_connect
    participant M as monitor /connz
    C->>W: HTTP Upgrade + Cookie 头（可选）
    W->>W: parse_cookies(headers) → HashMap，返回 Upgraded { io, cookies }
    S->>S: register_client; info_bytes_at(... is_websocket=true)
    S->>G: websocket_auth_required(ws) = config.auth_required() || ws.auth_override()
    S-->>C: INFO { auth_required (WS override 参与；async connect_info 仅 global), nonce }
    S->>S: session auth_deadline = now + (ws.auth_timeout 非0 ? ws.auth_timeout : global)
    C-->>S: CONNECT { user,pass,token,nkey,sig,jwt,... }
    S->>S: parse_connect_options 合并字段
    S->>G: authenticate_websocket(ws, cookies, merged credentials)
    G->>G: cookie 仅填空字段；clone config；authOverride 时替换 username/password/token/no_auth_user
    G->>G: authenticate_connect -> users/nkeys/token/username 比较（与 TCP 共用）
    G-->>S: Some((authorized_user, permissions)) / None
    alt 成功
      S->>S: set_permissions / set_authorized_user；authorized=true
      C->>S: SUB/PUB 等（权限已生效）
      C->>M: GET /connz?auth=1
      M-->>C: authorized_user（全局用户或有效 WS 用户名）
    else 失败
      S-->>C: -ERR 'Authorization Violation'，关闭
    end
```

## 6. 上游 → Rust 对应关系

| 上游 nats-server v2.15.4 | 候选 nats-rs v0.415.0 | 说明 |
|---|---|---|
| `opts.go::parseWebsocket` authorization/authentication、no_auth_user、*_cookie | `config.rs::parse_websocket_block`/`parse_websocket_auth` | WS 块内 user/username/pass/password/token/timeout、no_auth_user、jwt_cookie/user_cookie/pass_cookie/token_cookie；timeout 非数字沿用上游默认 1 秒 |
| `websocket.go::wsConfigAuth` | `WebsocketConfig::auth_override` | username 或 token 或 no_auth_user 非空即启用覆盖；password-only 不启用 |
| `websocket.go::validateWebsocketOptions` 的认证兼容检查 | `ServerConfig::validate_websocket_auth` | jwt_cookie 拒绝；global users/nkeys 与 ws username/token 互斥；ws no_auth_user 必须存在于 global users/nkeys；错误文案与上游一致 |
| `websocket.go::createWSClient` INFO/authTimer | `server.rs::info_bytes_at`（is_websocket）与 session `auth_deadline` | WS 初始 INFO auth_required = global || ws.auth_override（不因 no_auth_user 隐藏）；WS connect_info INFO = global_required；ws.auth_timeout 非零覆盖 global |
| `auth.go` WS authorization 覆盖选择 | `ServerConfig::authenticate_websocket` | 克隆有效配置，authOverride 时替换 username/password/token/no_auth_user；仍走 `authenticate_connect` 的 users/nkeys/token/username 顺序 |
| `client.go::processConnect` cookie 回填 | `websocket.rs::parse_cookies` + `authenticate_websocket` | Cookie 解析支持多 Cookie 头/分号/引号；仅当 CONNECT 字段缺失或空时填入；显式非空凭据优先 |
| `client.go::getRawAuthUser` | `authenticate_connect` 返回 authorized_user | WS 覆盖 username 成功时投影 wsusername；全局用户/NKey 保持原逻辑 |

## 7. 测试证据与边界

**已通过（v0.415.0，原生 Windows，无 WSL/Kiri；全新工作区 TEMP）**

- `tests/websocket.rs` 现有 14 个集成测试，本轮新增 4 个：
  1. `websocket_auth_override_requires_ws_credentials_without_affecting_tcp`：全局简单 user/pass + WS authorization 覆盖；TCP 只接受 global、拒绝 wsuser 与空凭据；WS 只接受 wsuser、拒绝 global/错误密码/空凭据；官方 async-nats 发布订阅并验证 `/connz?auth=1` authorized_user=wsuser；另测 WS token 覆盖 missing/wrong/correct。
  2. `websocket_cookie_credentials_fill_missing_connect_fields_only`：Cookie user/pass 填充缺失 CONNECT 字段并通过 PING→PONG 与 `/connz` authorized_user=alice；错误 cookie 拒绝；显式正确凭据覆盖错误 cookie；无 cookie 无凭据拒绝；token_cookie 正反路径。
  3. `websocket_no_auth_user_timeout_and_auth_validation`：全局 users alice + WS no_auth_user=alice 时 TCP 无凭据拒绝、WS 无凭据通过并投影 alice；WS auth_timeout=50ms 覆盖全局 2s 并出现 `Authentication Timeout`；非法组合（WS username/token + global users、unknown no_auth_user、jwt_cookie）启动失败并校验错误文案。
  4. `websocket_auth_override_and_cookies_match_reference_nats_server`：与官方 nats-server v2.15.4 Windows exe 进程用同一 global simple auth + websocket authorization + cookies 配置，比较 10 个 normalized events：TCP global pubsub/authorized_user、TCP 用 WS 凭据拒绝、WS 缺凭据/global 凭据拒绝、WS override 凭据 pubsub/authorized_user、cookie 填充 PING 与 authorized_user、错误 cookie、显式正确凭据覆盖错误 cookie、显式错误凭据不被 cookie 覆盖、无 cookie 无凭据拒绝。
- 单元测试：`config.rs` 新增 `websocket_authorization_and_cookie_options_parse`（authorization/no_auth_user/cookie 字段解析、auth_timeout、auth_override password-only 不启用）。
- 计数：库单元 56→57；WebSocket 集成 10→14；总 Rust **433 passed / 0 failed**；参考差分 **292 passed / 0 failed，725 normalized events**（raw2 + official async-nats 290，S40–S325、S47–S50）；50 场景 / 250 图。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings`、`cargo build --release --locked` 通过；证据 `artifacts/verification/v0.415.0/native-windows/`。

**明确未实现（不得宣称完整 WebSocket/认证 parity）**

- JWT/operator cookie（`jwt_cookie`）与 JWT/operator 认证本身：启动直接报 trusted operators/keys 错误；本实现没有 JWT 解析/验证。
- 复杂 Cookie 解析（引号转义、Unicode、RFC6265 完整语义）仅支持常见 `name=value; name2=value2` 与简单引号剥离；重复名后值覆盖。
- WebSocket TLSMap/verify_and_map、allowed_connection_types、proxy_required、auth_callout、非账号/Ws 的密码哈希、NKey 的 WS 专属 cookie/签名组合（cookie 只映射 user/pass/token/jwt 字段）。
- `permessage-deflate`、浏览器分帧/出站合并、WebSocket ping_interval、advertise/connect_urls、WebSocket 监控投影、MQTT/leaf-over-WS、官方 filestore/集群/JWT/operator/多账户等 P0 仍未完成。
- WS `no_auth_user` 与 JWT/operator、账号配置、NKey 组合只覆盖全局 users/nkey 与简单 auth 子集；未对 auth_timeout 精确毫秒相位、并发连接超时竞争做官方差分。

**结论**：WebSocket 专属认证覆盖、cookie 凭据回填与 auth_timeout 作为单账户安全子集已实现，并通过官方 async-nats user/pass/token 与 nats-server v2.15.4 进程 10 个事件差分；其余认证/传输/P0 能力仍缺，**1.0 未达到，多语言矩阵、集中重构、性能 A/B 后置门禁不启动**。
