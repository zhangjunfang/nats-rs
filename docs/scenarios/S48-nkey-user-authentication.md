# S48 NKey 用户认证（公钥配置 + INFO nonce + Ed25519 签名）

**范围**：v0.413.0 首个 NKey 认证子集。上游依据为
`server/opts.go` 的 `parseAuthorization`/`parseUsers`、`server/nkey.go` 的
`nonceRequired`/`generateNonce`、`server/server.go` 的 `createClientEx` 初始 INFO、
`server/auth.go` 的 `processClientOrLeafAuthentication`/`verifyAuthNonce` 与
`server/client.go` 的 `getRawAuthUser`。候选实现位于 `src/nkey.rs`、
`src/config.rs` 与 `src/server.rs`。

本文只描述已实现且经官方 async-nats 0.53.0 与官方 nats-server v2.15.4 进程差分验证的
单服务器、单账户、公钥用户 NKey 认证；**不包含 JWT/operator/多账户、creds 文件、
优先量子算法或 NKey 账户/服务端身份认证**。

## 1. 业务流程图

```mermaid
flowchart LR
    A["运维配置 authorization { users: [ { nkey: \"U...\", permissions... } ] }"] --> B["解析别名 nkey 条目；校验用户公钥/互斥用户名密码"]
    B --> C["服务器生成每连接 INFO nonce（15字符 base64url）"]
    C --> D["客户端收到 INFO { auth_required:true, nonce }"]
    D --> E["官方 async-nats 使用 NKey seed 对 nonce 字符串签名"]
    E --> F["CONNECT { nkey: \"U...\", sig: base64url(Ed25519) }"]
    F --> G{"配置中存在该 NKey 且签名通过?"}
    G -- "是" --> H["认证成功；获得该 NKey 的 publish/subscribe 权限"]
    G -- "否（缺失/伪造/未知 key）" --> X["-ERR 'Authorization Violation' 并关闭连接"]
    H --> I["正常发布订阅/请求回复；/connz?auth=1 authorized_user=U..."]
    I --> J["no_auth_user 指向 NKey 时，无凭据连接按该 NKey 授权"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["ServerConfig 解析 authorization.users 数组"] --> B{"条目含 nkey?"}
    B -- "是" --> C{"同时含 user/password?"}
    C -- "是" --> X1["配置错误: Nkey users do not take usernames or passwords"]
    C -- "否" --> D{"nkeys crate 校验 U 前缀公钥 + CRC?"}
    D -- "否" --> X2["配置错误: Not a valid public nkey for a user"]
    D -- "是" --> E["进入 nkey_users；应用 default_permissions（若未显式）"]
    B -- "否" --> F["沿用普通 user/password 解析"]
    E --> G["重复 nkey 检测: Duplicate nkey ... detected"]
    G --> H["Server 启动；requires_nonce = nkey_users 非空"]
    H --> I["register_client 生成 11字节随机数 → 无填充base64url 15字符"]
    I --> J["info_bytes_at: 仅初始 INFO 带 nonce；CONNECT后的 async INFO 不带"]
    J --> K["CONNECT 解析并合并 nkey/sig/jwt（缺失/null 保留旧值）"]
    K --> L{"jwt 非空?"}
    L -- "是" --> X3["本实现不支持 JWT/operator：认证失败"]
    L -- "否" --> M{"nkey 非空?"}
    M -- "是" --> N{"配置了 nkey_users?"}
    N -- "否" --> P["忽略 nkey，走既有 users/token/simple 认证"]
    N -- "是" --> O{"NKey 在配置中?"}
    O -- "否" --> X4["Authorization Violation"]
    O -- "是" --> Q{"NKey == no_auth_user?"}
    Q -- "是" --> R["跳过签名，授权该 NKey 权限"]
    Q -- "否" --> S["sig 先按 base64url-no-pad，再按标准base64解码"]
    S --> T{"nkeys::KeyPair::from_public_key + Ed25519 verify(nonce, sig)?"}
    T -- "否" --> X4
    T -- "是" --> R
    M -- "否" --> U{"无任何凭据且 no_auth_user 是已配置 NKey?"}
    U -- "是" --> R
    U -- "否" --> V{"仅配置 NKey 用户?"}
    V -- "是" --> X4
    V -- "否" --> P
    R --> W["authorized_user = NKey 公钥；应用权限快照"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph CFG["配置"]
      A["users[].nkey 字符串 U..."] --> B["nkeys::KeyPair::from_public_key<br/>类型必须 User"]
      B --> C["NkeyUserConfig { nkey, permissions }"]
      A --> D["default_permissions"]
      D --> C
    end
    subgraph CONN["每次连接"]
      E["11字节 rand::thread_rng 随机"] --> F["URL_SAFE_NO_PAD → 15字符 nonce"]
      F --> G["ClientShared.nonce: Option<String>"]
      F --> H["InfoJson.nonce（仅初始 INFO）"]
      H --> I["官方 async-nats nkeys::KeyPair::sign(nonce.as_bytes())"]
      I --> J["CONNECT.sig = base64url-no-pad(64B Ed25519)"]
      J --> K["ClientOptions.signature / nkey"]
      K --> L["authenticate_connect(...)"]
      G --> L
      C --> M["nkey_users 查找 (逆序，后配置优先)"]
      M --> L
      L --> N["nkeys::KeyPair.verify(nonce.as_bytes(), sig)"]
      N --> O["PermissionsConfig 快照 + authorized_user=NKey"]
      O --> P["ClientShared.permissions / authorized_user"]
      P --> Q["/connz?auth=1 authorized_user"]
    end
    L -. "失败" .-> X["-ERR 'Authorization Violation' → close"]
```

## 4. nats-server v2.15.4 时序图

```mermaid
sequenceDiagram
    participant C as 官方 async-nats (with_nkey(seed))
    participant S as nats-server v2.15.4 createClientEx / auth.go
    participant N as nkeys 库（Go）
    S->>S: s.nonceRequired(): len(s.nkeys)>0 → true
    S->>S: generateNonce: crypto/rand 11B → base64.RawURLEncoding
    S-->>C: INFO { nonce: "...", auth_required: true, ... }
    C->>C: nkeys::KeyPair::from_seed(seed).sign(nonce.as_bytes())
    C-->>S: CONNECT { nkey:"U...", sig:"<base64url>", protocol:1, ... }
    S->>S: processClientOrLeafAuthentication
    S->>S: hasNkeys ? c.opts.Nkey 查找 s.nkeys（失败立即 false）
    alt 找到 NKey 且不是 no_auth_user
      S->>S: 先 base64.RawURLEncoding，再 base64.StdEncoding 解码 sig
      S->>N: nkeys.FromPublicKey(c.opts.Nkey)
      S->>N: kp.VerifyWithContext 或（非PQ）kp.Verify(nonce, sig)
      N-->>S: OK / error
    else 未知/缺失签名/验证失败
      S-->>C: -ERR 'Authorization Violation' + close
    end
    S->>S: RegisterNkeyUser(nkey) → 权限/账户/authorized identity
    S-->>C: +OK/PONG 等正常协议
    C->>S: SUB/PUB/REQ
    S-->>C: MSG / 权限违规错误
    Note over S: /connz?auth=1 使用 getRawAuthUser(): opts.Nkey 非空返回 NKey 公钥
    Note over S: CONNECT 后的 async INFO 来自 s.copyInfo()，不携带每连接 nonce
```

## 5. nats-rs v0.413.0 时序图

```mermaid
sequenceDiagram
    participant C as 官方 async-nats 0.53.0 nkey 客户端
    participant T as TcpStream/WebSocket 传输
    participant R as server.rs register_client / run_client_session
    participant N as nkey.rs + nkeys 0.4.5
    participant A as config.rs authenticate_connect
    participant S as State/sublist/权限
    T-->>R: accept
    R->>R: config.requires_nonce() = !nkey_users.is_empty()
    R->>N: generate_nonce(): thread_rng 11B → URL_SAFE_NO_PAD
    R->>R: ClientShared { nonce: Some(15字符) }
    R->>R: info_bytes_at(... nonce, !connect_info)
    R-->>C: INFO { nonce, auth_required:true }
    C->>C: nkeys 0.4.5 sign(nonce.as_bytes()) → base64url no-pad
    C-->>R: CONNECT { nkey, sig, ... }
    R->>R: parse_connect_options 合并 nkey/signature/jwt（缺失/null 保留旧值）
    R->>A: authenticate_connect(user,pass,token,nkey,sig,jwt,nonce)
    A->>A: jwt 非空 → None；nkey_users 逆序查找；no_auth_user 特例
    A->>N: KeyPair::from_public_key(U...); verify(nonce, sig)
    N-->>A: Ok / Err
    A-->>R: Some((authorized_user=Some("U..."), permissions)) / None
    alt 失败
      R-->>C: -ERR 'Authorization Violation'，关闭会话
    else 成功
      R->>R: store_options；client.set_permissions / set_authorized_user
      R->>S: 后续 SUB/PUB/REQ 复用现有权限与路由
      R-->>C: PONG / MSG / 错误
    end
    C->>R: GET /connz?auth=1 (HTTP monitor)
    R-->>C: authorized_user = NKey 公钥
    Note over R: Ping 触发的 async INFO 调用 info_bytes(..., connect_info=true, None)，不重复下发 nonce
```

## 6. 上游 → Rust 对应关系

| 上游 nats-server v2.15.4 | 候选 nats-rs v0.413.0 | 说明 |
|---|---|---|
| `opts.go::parseAuthorization` | `config.rs::apply_config_text`/`apply_authorization` | 解析 `users` 数组、`default_permissions`；nkey 条目进入 `nkey_users` |
| `opts.go::parseUsers` | `config.rs::parse_users` | `nkey` 字段、公钥校验（U 类型+CRC）、与 user/password 互斥、默认权限 |
| `nkey.go::nonceRequired`/`generateNonce` | `config.rs::requires_nonce`、`nkey.rs::generate_nonce` | 11 字节随机 → 15 字符无填充 base64url；每连接一个 nonce |
| `server.go::createClientEx` 初始 INFO nonce | `server.rs::register_client`/`info_bytes_at` | 仅初始 INFO 携带；connect_info async INFO 不带 |
| `auth.go::processClientOrLeafAuthentication` NKey 分支 | `config.rs::authenticate_connect` | JWT 非空失败；NKey 查找/签名校验/no_auth_user 特例/普通用户回退 |
| `auth.go::verifyAuthNonce`（非后量子） | `nkey.rs::verify_user_signature` | `nkeys 0.4.5` `KeyPair::from_public_key` + `verify`；base64url-no-pad 与标准 base64 回退 |
| `client.go::getRawAuthUser` NKey 优先级 | `authenticate_connect` 返回 authorized_user | NKey 成功时 `/connz?auth=1` 返回公钥；普通用户/Token 逻辑保持原样 |
| `opts.go` no_auth_user 校验含 nkeys | `config.rs::apply_config_text` 的 no_auth_user 检查 | 允许 `no_auth_user` 指向已配置 NKey，并免签名授权该 NKey |

## 7. 测试证据与边界

**已通过（v0.413.0，原生 Windows，无 WSL/Kiri；使用全新工作区 TEMP）**

- `tests/nkey_auth.rs` 5 个集成测试：
  1. `official_async_nats_connects_with_configured_nkey_and_permissions`：官方 `async-nats 0.53.0` 启用 `nkeys` feature，`ConnectOptions::with_nkey(seed)` 连接；headers 发布订阅；`/connz?auth=1` 的 `authorized_user` 等于 NKey 公钥，`/varz` `auth_required=true`。
  2. `nkey_no_auth_user_accepts_unauthenticated_client_with_nkey_permissions`：`no_auth_user` 指向 NKey，无凭据官方客户端连接并发布订阅；`/connz` authorized_user 为 NKey 公钥。
  3. `official_async_nats_nkey_works_over_websocket_transport`：候选 TLS 未启用的 WebSocket 监听器 + NKey 配置，官方 async-nats `ConnectOptions::with_nkey(seed)` 以 `ws://` 连接、发布订阅并校验 `/connz` authorized_user 为 NKey 公钥。
  4. `nkey_rejects_missing_invalid_and_unknown_signatures_with_authorization_violation`：原始 TCP INFO nonce 长度/字符集校验；缺失签名、错误 nonce 签名、未知 NKey 均为 `-ERR 'Authorization Violation'`；nkey-only 服务器拒绝普通 user/pass。
  5. `official_async_nats_nkey_auth_matches_reference_nats_server`：官方 nats-server v2.15.4 Windows exe 进程与候选同场景逐事件一致，共 **9 个 normalized events**：info（version/proto/headers/auth_required/nonce 长度与字符集）、headers pubsub、request-reply、connz authorized_user、varz auth_required、缺失签名、错误签名、未知 NKey、nkey-only 错误 user/pass。
- 单元测试：`src/nkey.rs` 2 个（user key 签名/验证、非法/非用户公钥拒绝）；`src/config.rs` 1 个（nkey 解析、默认权限、有效/错误/缺失签名、JWT 非空拒绝、no_auth_user、非法 key、user/pass 互斥、重复 NKey）。
- 版本/计数：库单元 49→52；总 Rust **420 passed / 0 failed**；参考差分 **290 passed / 0 failed，707 normalized events**（raw2 + official async-nats 288，S40–S325、S47、S48）；48 场景 / 240 图。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings`、`cargo build --release --locked` 通过；证据见 `artifacts/verification/v0.413.0/native-windows/`。

**明确未实现（不得宣称 1.0 / 完整 nkey/JWT）**

- JWT/operator/多账户解析与账户解析器（`jwt` 非空在本实现直接认证失败）、`.creds` 文件、`creds` 自动读取、NKey seed 存储/生成配置、服务器 NKey 身份、签名回调（`signature_callback`）。
- `allowed_connection_types`、`clients`、`proxy_required`、`auth_callout`、TLS map/bcrypt/密钥算法策略（FIPS/后量子）、NKey 的账户/服务端/叶子节点认证。
- NKey 重复键与普通用户名重复的跨类型冲突、NKey 账户导入/导出、多服务器集群同步、重启/轮换密钥、nonce 重放/计时窗口（本实现 nonce 在连接生命周期内固定，随连接关闭失效）。
- WebSocket 专属 cookie/JWT 认证与 `Nats-No-Masking` 之外的 WS 选项；官方 `nats-server` 的 JWT/operator 行为未差分。

**结论**：单服务器、单账户下的 NKey 用户公钥认证与 no_auth_user 子集已实现，并与官方 async-nats 及 nats-server v2.15.4 进程核心事件一致；其余 NKey/JWT/operator/多账户能力仍属 P0 缺口，**1.0 仍未达到，多语言矩阵、集中重构、性能 A/B 后置门禁不启动**。
