# S30 Authorization `no_auth_user`：无凭据连接的默认用户与权限

**范围**：在 S07-S10 的 user/password/token/多用户权限认证基础上，新增上游顶层配置
`no_auth_user`：
- 配置位置/校验（`ServerConfig.apply_config_text` 解析完成后校验）：
  - 顶层 `no_auth_user: "<username>"`；
  - 空字符串等价于未设置；
  - 未配置 `users`（本版不支持 nkeys）时：
    `no_auth_user: "guest" present, but users/nkeys are not defined`；
  - 名称不在 users 中时：
    `no_auth_user: "missing" not present as user or nkey in authorization block or account configuration`；
  - 合法示例：
    ```
    authorization {
      users: [
        { user: "guest", password: "guestpw", permissions: {
            publish: { allow: ["guest.>"] }
            subscribe: { allow: ["guest.>"] }
        } }
        { user: "alice", password: "secret", permissions: {
            publish: ["alice.>"], subscribe: ["alice.>"]
        } }
      ]
    }
    no_auth_user: "guest"
    ```
- 认证/INFO/权限行为：
  - 服务器仍有 auth（`varz.auth_required=true`，仍要求 CONNECT 且受 auth timeout 约束），
    但发给客户端的 INFO **不包含** `auth_required`（nats.py `nc._server_info.get("auth_required")`
    为不存在/None），`max_payload=1048576`；
  - client CONNECT 中 username/password/token **全为空**时，服务器填充 `guest` 用户身份并
    返回 guest 的 permissions（不是默认全权限）；
    - 发布 `guest.ok` 允许（无权限错误回调）；
    - 发布 `alice.x` 拒绝：`Permissions Violation for Publish to "alice.x"`；
    - 订阅 `guest.>`/`guest.sub.>` 允许；订阅 `alice.>` 拒绝：
      `Permissions Violation for Subscription to "alice.>"`；
  - 显式提供正确 `guest/guestpw` 或 `alice/secret` 正常认证并拥有各自权限（alice 发布 alice.ok 允许）；
  - 只要 client 提供任意 user/pass/token（即使是错误凭据），**不触发** no_auth_user 回退：
    - `guest` + 错误密码 → `Authorization Violation`；
    - `nobody` + 任意密码 → `Authorization Violation`；
  - nats.py 2.17 的 `password=`（无 `user=`）不会在 CONNECT 中发送口令，因此等价于无凭据并按
    guest 处理；这不是服务端对“仅 password 非空”的回退（候选 `authenticate` 要求三个值全空才回退）；
- 验证：差分 11 个归一化事件；nats-py 互操作显式断言无凭据 guest 权限、显式 creds、错误 creds
  和两种非法配置文案；参考与候选均通过。

**不包含 / 声明限制**：
- 只支持顶层 `no_auth_user` 与 `authorization.users`（不配置 nkeys/JWT/operator/多账户）；
  不支持 websocket/mqtt/leaf/account 级 no_auth_user 覆盖；
- 仅验证 user/password 用户；未验证 nkey 用户、TLS cert-only 用户、TLS verify_and_map 交互；
- 不对比非法配置进程的退出码（参考 1、候选 2）和错误前缀（nats-server 与 nats-rs）；
  仅对比失败/成功与具体错误文案；候选配置要求带引号的 host 文本不在本场景范围；
- nats.py 无法发送“仅 password”CONNECT，因此该 wire 组合只由候选实现逻辑约束说明，未作差分；
  未验证仅 token、仅 username、空字符串字段等全部 wire 组合；
- 不支持 auth callout、allow_responses、queue-qualified 权限等；其余未实现范围同 v0.22.0
  （file/Raft/集群、MQTT/WebSocket、KV 高级、监控 `/subsz` 等）。

## 1. 业务流程图

```mermaid
flowchart LR
    A["配置 users(guest, alice) + top-level no_auth_user=guest"] --> B["客户端 INFO：无 auth_required；varz.auth_required=true"]
    B --> C["CONNECT 无 user/pass/token → 使用 guest permissions"]
    C --> D["PUB guest.ok 允许；PUB alice.x → Permissions Violation for Publish"]
    C --> E["SUB guest.> 允许；SUB alice.> → Permissions Violation for Subscription"]
    F["显式 guest/guestpw 或 alice/secret"] --> G["正常认证并匹配各自权限"]
    H["guest/wrong 或 nobody/x"] --> I["Authorization Violation（不回退）"]
    J["no_auth_user=guest 但无 users"] --> K["启动失败：present, but users/nkeys are not defined"]
    L["no_auth_user=missing 不在 users"] --> M["启动失败：not present as user or nkey ..."]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    CFG(["apply_config_text：解析顶层 no_auth_user 与 authorization.users"]) --> VAL{"no_auth_user 非空?"}
    VAL -- "否" --> DONE["配置有效（空串忽略）"]
    VAL -- "是" --> US{"users 非空?"}
    US -- "否" --> E1["Err: no_auth_user: \"<name>\" present, but users/nkeys are not defined"]
    US -- "是" --> IN{"users 中存在同名 user?"}
    IN -- "否" --> E2["Err: no_auth_user: \"<name>\" not present as user or nkey in authorization block or account configuration"]
    IN -- "是" --> DONE
    AUTH(["CONNECT 凭据 username/password/token"]) --> EMPTY{"三者都为空?"}
    EMPTY -- "是" --> NA{"no_auth_user 非空?"}
    NA -- "是" --> GUEST["查同名 user（逆序最后者优先）→ 返回其 permissions"]
    NA -- "否" --> NORMAL["继续原 users/token/simple-auth 逻辑"]
    EMPTY -- "否" --> NORMAL
    NORMAL --> OK{"匹配?"}
    OK -- "是" --> PERMS["返回对应权限 / auth ok"]
    OK -- "否" --> ERR["Authorization Violation + 关闭连接"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    C1["config: users []UserConfig, no_auth_user: Option<String>"] --> VAL["apply_config_text 末尾 validateNoAuthUser 等价校验"]
    VAL --> S["ServerConfig（auth_required() 仍 true）"]
    S --> INFO["INFO JSON：auth_required=None（省略）; max_payload"]
    S --> VARZ["varz.auth_required=true"]
    S --> AUTH["authenticate(user,pass,token)"]
    AUTH -->|"全空且 no_auth_user 命中 guest"| GP["guest.permissions: publish/subscribe allow guest.>"]
    GP --> PUB["publish check：guest.ok 通过；alice.x → 权限错误帧"]
    GP --> SUB["subscribe check：guest.> 通过；alice.> → 权限错误帧"]
    AUTH -->|"显式正确凭据"| UP["guest/alice 自身 permissions"]
    AUTH -->|"凭据非空但不匹配"| VIOL["Authorization Violation; close"]
```

口径/差异：

- `no_auth_user` 回退只发生在 CONNECT 的 username、password、token 都为空的路径；
  一旦提供了非空凭据，不再尝试默认用户；显式 guest 正确密码仍走正常 user 校验；
- 回退返回的是该配置用户的 permissions 快照，不是 `PermissionsConfig::default()` 全允许；
- INFO 不声明 auth_required（因为客户端无需预先带 credentials），但 `varz.auth_required` 仍为 true，
  内部仍保存 auth deadline；
- 候选 `no_auth_user` 为空字符串时等同于未设置；不合法配置在启动前由解析返回错误文案；
- 候选配置错误退出码/前缀与参考不同（不属于本场景比较字段）。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端
    participant S as nats-server auth
    Note over S: config users guest/alice + no_auth_user=guest
    C->>S: TCP 连接，读 INFO（无 auth_required，max_payload 1048576）
    C->>S: CONNECT {}（无 user/pass/token）
    S->>S: 三凭据均空 → 填充 guest 的 username/password → user lookup/权限
    S-->>C: +OK
    C->>S: PUB guest.ok；SUB guest.sub.> → 允许
    C->>S: PUB alice.x
    S-->>C: -ERR Permissions Violation for Publish to "alice.x"
    C->>S: SUB alice.>
    S-->>C: -ERR Permissions Violation for Subscription to "alice.>"
    C->>S: 新 CONNECT user=guest pass=wrong
    S-->>C: -ERR Authorization Violation；关闭
    C->>S: 新 CONNECT user=guest pass=guestpw（显式）
    S-->>C: 正常认证 → guest 权限可 PUB guest.ok
    C->>S: 新 CONNECT user=alice pass=secret → ALICE 权限 PUB alice.ok 允许
```

上游依据：`server/opts.go` 顶层 `no_auth_user` 解析；`server/auth.go` `validateNoAuthUser`
（users/nkeys 必需及存在性错误文案）、`isClientAuthorized` 中
`noAuthUser != "" && Username=="" && Password=="" && Token==""` 条件填充 guest 用户；
`server/server.go` generateInfoJSON 对 `AuthRequired` 的覆盖；`server/monitor.go` varz
`auth_required` 保留 true。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端
    participant CFG as config.rs apply_config_text/authenticate
    participant S as server.rs session
    Note over CFG: users(guest, alice) + no_auth_user=Some("guest")
    CFG-->>CFG: 校验 users 非空且存在 guest；否则返回文案错误
    C->>S: TCP 连接，读 INFO（InfoJson auth_required 条件隐藏；varz 仍 true）
    C->>S: CONNECT 无凭据
    S->>CFG: authenticate(None,None,None)
    CFG->>CFG: 三值全空 + no_auth_user → 逆序查找 guest → permissions
    CFG-->>S: Some(guest.permissions)
    S-->>C: +OK
    C->>S: SUB guest.sub.> / PUB guest.ok → 允许；SUB alice.> / PUB alice.x → Permissions Violation
    C->>S: 新 CONNECT guest/wrong 或 nobody/x
    S->>CFG: 凭据非空 → 不回退；users 查找/密码比较失败 → None
    S-->>C: -ERR Authorization Violation；关闭
    C->>S: 新 CONNECT guest/guestpw、alice/secret → 正常 user 权限
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| 顶层 no_auth_user 解析/空值忽略 | `opts.go` 顶层处理；`validateNoAuthUser` 空串直接通过 | `ServerConfig.no_auth_user: Option<String>`；`apply_config_text` `no_auth_user` 分支；末尾校验 nonempty | `tests/authorization.rs` 6 个测试（含 no_auth_user）；`authorization_no_auth_user.py`（11 事件）；`nats_py_authorization_no_auth_user.py` |
| 无 users 或名称不存在 → 校验失败及精确文案 | `validateNoAuthUser` `present, but users/nkeys are not defined` / `not present as user or nkey in authorization block or account configuration` | `apply_config_text` 末尾返回同文案 | Rust 断言两错误；差分/互操作 config-nousers、config-missing 的 failed+message（不比较退出码/前缀） |
| 无凭据时回退到 named user 并应用其 permissions | `noAuthUser != "" && Username=="" && Password=="" && Token==""` 填充 guest | `authenticate` 顶部 `no_credentials` + `nonempty(no_auth_user)` → `users.iter().rev().find(username == name)` → permissions | Rust guest 无凭据连接/权限帧；差分 noauth guest publish/sub、alice deny；互操作 nats-py publish/sub 回调 |
| 显式正确 creds 正常认证；错误/未知 creds 不回退 | user lookup/password compare；失败 Authorization Violation | 凭据非空不走 no_auth_user；已有 users/password 比较返回 None → Violation | Rust 显式 guest、wrong、unknown；差分 guest-creds/alice-creds、wrong-password/unknown-user；互操作显式/异常断言 |
| INFO 隐藏 auth_required，varz 保留 true | generateInfoJSON 在 no_auth_user 非空时置 AuthRequired false；varz auth_required true | `ServerShared::info_bytes` 条件 `config.auth_required() && no_auth_user 为空/缺省`；varz 未改 | Rust INFO 断言；差分 `info-noauth-auth-required`；互操作 `"auth_required" not in server_info` |
| 既有多用户/权限/认证 timeout 不回归 | S07-S10 | 原 users/token/simple-auth 路径、auth_required() 不变；仅新增空凭据分支与 INFO 隐藏 | 既有 authorization/governance 差分与 Rust 回归通过 |

**差分结果**：`tests/differential/authorization_no_auth_user.py` 共 **11 个归一化事件**：
`info-noauth-auth-required`（`<absent>`/1048576）、`noauth-guest-publish`（0 错误）、
`noauth-alice-publish-denied`（true）、`noauth-guest-subscribe`（0 错误）、
`noauth-alice-subscribe-denied`（true）、`guest-creds`、`alice-creds`（INFO `<absent>`/0 错误）、
`guest-wrong-password`、`unknown-user`（auth-error true）、
`config-nousers`、`config-missing`（failed true + 精确 message）；全部与参考一致。

**互操作**：`nats_py_authorization_no_auth_user.py` 在参考与候选均通过：无凭据 guest 的
允许/拒绝权限（publish/subscribe 回调）、显式 guest/alice、错误密码/未知用户 Authorization Violation、
两种非法配置失败文案。
*** End Patch
