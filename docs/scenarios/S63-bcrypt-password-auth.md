# S63 用户密码/Token bcrypt 认证与 connz token 脱敏

**范围**：v0.428.0。上游依据：`server/auth.go` 的 `validBcryptPrefix` 为
`^\$2[abxy]\$\d{2}\$.*`，`isBcrypt` 只对以 `$` 开头且匹配该正则的配置值返回 true；
`comparePasswords(serverPassword, clientPassword)` 在 `isBcrypt(serverPassword)` 时
调用 `bcrypt.CompareHashAndPassword(hash, clientPlaintext)`，否则用
`subtle.ConstantTimeCompare` 比较明文。该函数用于 users 的 `comparePasswords(user.Password,
c.opts.Password)`、simple auth 的 `comparePasswords(password, c.opts.Password)` 与
token 的 `comparePasswords(token, c.opts.Token)`。`client.getRawAuthUser` 对 token
客户端返回 `"[REDACTED]"`，`/connz?auth=1` 的 `authorized_user` 来自该函数
（username 客户端返回用户名，NKey 返回公钥）。候选实现：`config.rs` 的
`is_bcrypt_hash`（等价正则检查）与 `password_matches`（bcrypt 验证失败关闭，否则
常量时间明文比较）；`authenticate`/`authorized_user_name` 的 users、token、simple
password 路径改用该函数；token 成功认证且无 username 时 `authorized_user_name`
返回 `Some("[REDACTED]")`。新增直接依赖 `bcrypt 0.15.1`。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员在 users / simple authorization / token 中存 bcrypt 哈希"] --> B["客户端 CONNECT 发送明文 password 或 token"]
    B --> C{"服务端存储值匹配 bcrypt 前缀正则?"}
    C -- "是" --> D["bcrypt.CompareHashAndPassword / bcrypt::verify"]
    C -- "否" --> E["常量时间明文比较"]
    D --> F{"验证成功?"}
    E --> F
    F -- "否" --> G["AuthorizationViolation，连接失败"]
    F -- "是" --> H["授权成功，绑定权限"]
    H --> I["/connz?auth=1: users/simple 显示用户名；token 显示 [REDACTED]"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["password_matches(stored, supplied)"] --> B{"stored 是 $2[abxy]$dd$...?"}
    B -- "是" --> C["bcrypt::verify(supplied, stored)"]
    B -- "否" --> D["constant_time_eq(stored, supplied)"]
    C --> E{"Ok(true)?"}
    E -- "是" --> F["允许"]
    E -- "否/解析错误" --> G["拒绝"]
    D --> F
    D --> G
    F --> H["authenticate: users 先匹配；否则 token；否则 simple username/password"]
    H --> I["authorized_user_name"]
    I --> J{"users/simple 匹配?"}
    J -- "是" --> K["返回用户名"]
    J -- "否" --> L{"token 非空且匹配?"}
    L -- "是" --> M["username 非空返回 username，否则 [REDACTED]"]
    L -- "否" --> N["None"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["配置 password/token 字符串（bcrypt 哈希或明文）"] --> B["ServerConfig.users/password/auth_token"]
    C["客户端 CONNECT user/password/token 明文"] --> D["authenticate"]
    B --> D
    D --> E["password_matches"]
    E --> F{"bcrypt?"}
    F -- "是" --> G["bcrypt crate 解析 salt/cost 并计算校验"]
    F -- "否" --> H["常量时间字节比较"]
    G --> I["Ok / AuthorizationViolation"]
    H --> I
    I --> J["权限快照"]
    I --> K["authorized_user: 用户名或 [REDACTED]"]
    K --> L["/connz?auth=1"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats 客户端
    participant S as nats-server v2.15.4
    C->>S: CONNECT user=bcryptuser pass=bcryptpw
    S->>S: users 找到用户 → isBcrypt(user.Password)=true
    S->>S: bcrypt.CompareHashAndPassword(hash, "bcryptpw")
    S->>C: +OK（授权成功）
    Note over S: 错误密码 → bcrypt 失败 → -ERR 'Authorization Violation'
    C->>S: /connz?auth=1（经 HTTP monitor）
    S->>C: authorized_user="bcryptuser"
    Note over S: token 认证成功时 getRawAuthUser() 返回 "[REDACTED]"
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats 客户端
    participant R as nats-rs
    C->>R: CONNECT user=bcryptuser pass=bcryptpw
    R->>R: authenticate → users 命中 → password_matches
    R->>R: is_bcrypt_hash($2b$04$...) → bcrypt::verify
    R->>C: +OK（授权成功）
    Note over R: 错误密码 → 验证 false → -ERR Authorization Violation
    C->>R: /connz?auth=1
    R->>C: authorized_user="bcryptuser"
    Note over R: token 认证时 authorized_user_name 返回 "[REDACTED]"
```

## 对应关系

| 上游 nats-server v2.15.4 | nats-rs 实现 | 测试 |
| --- | --- | --- |
| `auth.go` `validBcryptPrefix` / `isBcrypt` | `config.rs::is_bcrypt_hash`（`$2[abxy]$` + 两位数字 + `$`） | 配置单元测试 + 官方差分 |
| `comparePasswords` 的 bcrypt 与常量时间明文分支 | `password_matches`：`bcrypt::verify`（0.15.1）或 `constant_time_eq` | 单元测试 + 9 events 官方差分 |
| users 密码比较 | `Users` 分支的 `password_matches(&user.password, password)` | `users_bcrypt`（`$2b$`） |
| simple authorization password | `self.password` 的 `password_matches` | `simple_bcrypt`（`$2a$`） |
| token 比较（可为 bcrypt） | `auth_token` 的 `password_matches` | `token_bcrypt`（`$2y$`） |
| 错误密码 → AuthorizationViolation | `authenticate` 返回 None → `send_error`/关闭 | 三个 case 的 wrong credential 事件 |
| `/connz?auth=1` 的 `authorized_user` | `authorized_user_name`：用户名或 token `[REDACTED]` | 三个 case 的 connz 事件 |
| `bcrypt.CompareHashAndPassword` 错误则拒绝 | `bcrypt::verify` 返回 Err → false | 单元测试 malformed hash |
| WebSocket 专属 authorization 使用同一比较函数 | `authenticate_websocket` 复用 `effective.authenticate`/`authorized_user_name` | 代码路径；官方差分覆盖 TCP |

**已通过（v0.428.0，原生 Windows，无 WSL/Kiri；全新工作区 TEMP）**

- `tests/websocket.rs` 28→29 个集成测试：新增
  `bcrypt_password_and_token_auth_match_reference_nats_server`。测试生成 bcrypt
  cost=4 的哈希：users 密码使用 `$2b$`、simple authorization 密码使用 `$2a$`、
  token 使用 `$2y$`。每种配置启动候选与官方 nats-server v2.15.4 Windows 进程，
  官方 async-nats 执行正确凭证连接、`/connz?auth=1` 查询与错误凭证连接，比较
  **9 个 normalized events**：
  1. users bcrypt：正确凭证连接成功；
  2. users bcrypt：`authorized_user="bcryptuser"`；
  3. users bcrypt：错误密码返回 `AuthorizationViolation`；
  4. simple bcrypt：正确凭证连接成功；
  5. simple bcrypt：`authorized_user="simpleuser"`；
  6. simple bcrypt：错误密码返回 `AuthorizationViolation`；
  7. token bcrypt：正确 token 连接成功；
  8. token bcrypt：`authorized_user="[REDACTED]"`（同时修正候选此前省略该投影）；
  9. token bcrypt：错误 token 返回 `AuthorizationViolation`。
- 配置单元测试：`bcrypt_passwords_and_tokens_match_upstream_auth_semantics`
  覆盖 users bcrypt 正确/错误、`$2a$`/`$2y$` 前缀变体、simple password、token、
  malformed bcrypt-like hash 失败关闭、`authorized_user_name` 用户名与
  `[REDACTED]`，以及明文密码常量时间路径不回归。
- 计数：库单元 64→65、WebSocket 集成 28→29、总 Rust **456 passed / 0 failed**；
  参考差分 **305 passed / 0 failed，834 normalized events**（raw2 + official
  async-nats 303，S40–S325、S47–S63）；63 场景 / 315 图。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings`、
  `cargo build --release --locked` 通过；证据
  `artifacts/verification/v0.428.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52179438127、标签 `v0.428.0` run
  52179444978 均 completed successfully；本机 release 构建 `nats-rs 0.428.0`
  （4,180,480 字节）。

**明确未实现（不得宣称完整认证 parity）**

- 仅 users/simple authorization/token 的 bcrypt 密码或 token；未实现 bcrypt 用于
  cluster/gateway/route/leaf 密码、operator/JWT 身份与 auth callout。
- 未实现上游 `checkAuthforWarnings` 的明文密码警告日志；未实现 `$2x$` 的独立官方
  差分（候选正则与 bcrypt crate 支持 `2x`，官方差分覆盖 `2a`/`2b`/`2y`）。
- 未实现密码强度校验、哈希成本约束/重哈希升级、动态重载与密码变更；bcrypt cost
  完全由配置哈希决定（测试使用最小 cost 4 加速，行为与生产 cost 无关）。
- WebSocket 专属 authorization 复用同一比较函数但 S63 官方差分只覆盖 TCP；JWT/
  operator/多账户、其余 P0 未完成。

**结论**：users/simple password/token 的 bcrypt 识别、正确/错误验证、
`[REDACTED]` connz 投影已与官方 nats-server v2.15.4 Windows 进程 9 个事件差分一致；
更广的认证/权限/JWT/多账户与 P0 仍未完成，**1.0 未达到，多语言矩阵、集中重构、
性能 A/B 后置门禁不启动**。
