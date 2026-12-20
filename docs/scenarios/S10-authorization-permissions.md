# S10 多用户认证与发布/订阅权限

**范围**：上游 `authorization { users: [...] }` 与 `permissions` 块的基础子集：
多用户名/密码、按用户的 publish/subscribe `allow`/`deny`、旧式字符串/数组写法、
`default_permissions`、authorization 块中的简单 `user/password/token/timeout`。
**不包含** nkey/JWT/operator、bcrypt、`no_auth_user`、TLS 证书映射、权限模板、
`allow_responses` 动态回复权限、queue-qualified 权限（如 `"subject queue"`）、
多账户隔离、`allowed_connection_types`、`proxy_required` 与认证 callout。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员在 authorization.users 定义用户与权限"] --> B["服务器启动时建立 users 查找表"]
    B --> C["客户端 CONNECT 提交 user/pass"]
    C --> D{"用户存在且密码匹配?"}
    D -- "否" --> E["Authorization Violation；关闭连接"]
    D -- "是" --> F["绑定该用户的 Permissions 快照"]
    F --> G{"发布到允许且未拒绝的主题?"}
    G -- "否" --> H["Permissions Violation for Publish；连接保持；不投递"]
    G -- "是" --> I["按正常规则路由和投递"]
    F --> J{"订阅过滤器被 allow 覆盖且不被 deny 覆盖?"}
    J -- "否" --> K["Permissions Violation for Subscription；连接保持"]
    J -- "是" --> L["登记订阅"]
    L --> M{"投递时的具体主题命中 subscribe.deny?"}
    M -- "是" --> N["静默丢弃该投递"]
    M -- "否" --> O["投递给订阅者"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    C(["CONNECT JSON 增量合并"]) --> A{"配置了 users?"}
    A -- "是" --> F["按 username 查 users；重复用户名后者覆盖前者"]
    F --> F1{"找到用户?"}
    F1 -- "否" --> SIMPLE{"还有简单 token/user 配置?"}
    F1 -- "是" --> PW{"常量时间密码匹配?"}
    PW -- "否" --> AV["-ERR 'Authorization Violation'；关闭"]
    PW -- "是" --> BIND["permissions = user.permissions.clone()"]
    SIMPLE -- "是" --> S1["按 S07 的 token 优先/user 规则验证"]
    SIMPLE -- "否" --> AV
    S1 --> BIND
    A -- "否" --> S2["简单 token/user 或无认证"]
    S2 --> BIND
    BIND --> SUB(["收到 SUB subject [queue] sid"])
    SUB --> SP{"subscribe allow 为空 或 至少一个<br/>allow 过滤器覆盖请求过滤器?"}
    SP -- "否" --> SE["-ERR 'Permissions Violation for Subscription to subject [using queue queue]'；连接保持"]
    SP -- "是" --> SD{"至少一个 subscribe.deny 过滤器覆盖请求过滤器?"}
    SD -- "是" --> SE
    SD -- "否" --> NEXT["继续 max_subscriptions → duplicate SID → 插入 trie"]
    PUB(["收到 PUB/HPUB 并消费完载荷"]) --> PP{"publish allow 为空 或<br/>至少一个 allow 匹配字面 subject?"}
    PP -- "否" --> PE["-ERR 'Permissions Violation for Publish to subject'；不发送 +OK；连接保持"]
    PP -- "是" --> PD{"至少一个 publish.deny 匹配 subject?"}
    PD -- "是" --> PE
    PD -- "否" --> ROUTE["正常 +OK/匹配/投递"]
    DEL(["匹配到某个订阅"]) --> DD{"target.subscribe.deny 中任一过滤器<br/>匹配具体发布 subject?"}
    DD -- "是" --> DROP["不投递该目标；队列组继续尝试下一候选"]
    DD -- "否" --> SEND["构造帧并投递"]
```

关键规则：

- **allow 为空表示没有 allow 白名单限制**；`deny` 命中时覆盖允许结果。
- 发布权限：把**字面发布主题**与 allow/deny 权限过滤器做普通通配符匹配。
- 订阅权限：把**请求的订阅过滤器**与权限过滤器做“覆盖”判断。`sub.*` 允许 `sub.ok` 和
  `sub.*`，但不允许 `sub.>`；`sub.>` 才覆盖 `sub.*` 和更深层主题。
- **投递期 deny**：`SUB sub.*` 可以被允许，但用户的 `subscribe.deny: ["sub.secret"]`
  会在投递 `sub.secret` 时丢弃该消息；其他允许的匹配订阅不受影响。
- 被拒绝的 SUB 不发送 `+OK`；被拒绝的 PUB/HPUB 在消费完整载荷后发送错误，**不发送 `+OK`**，连接保持可用。
- 权限检查顺序：SUB 先做权限，再 `max_subscriptions`、重复 SID 与主题合法性/插入；
  PUB/HPUB 在载荷读取之后、ack 与路由之前做权限。
- 用户未配置 `subscribe` 段时订阅不受限；显式 `permissions` 的 publish 配置不会让未出现的
  subscribe 段继承 `default_permissions`（仅完全没有自身 permissions 的用户使用默认值）。
- 第二次 CONNECT 清空旧订阅并用新认证用户的权限替换连接权限快照；之后重新认证失败仍关闭连接。

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph CONF["配置文件解析"]
        TOK["tokenize/parse → Value::{Map,Array,String,Int,Float,Bool}"]
        AUTH["authorization 块"]
        USERS["users: [ {user,password,permissions} ]"]
        PERM["permissions: { publish/subscribe: allow/deny 或旧式字符串/数组 }"]
        TOK --> AUTH --> USERS --> PERM
    end
    subgraph RUNTIME["连接权限快照"]
        CRED["CONNECT user/pass"] --> AUTHN["ServerConfig::authenticate"]
        USERS --> AUTHN
        AUTHN -->|成功| PC["PermissionsConfig {publish,subscribe}"]
        PC --> CLIENT["ClientShared.permissions: Mutex"]
    end
    subgraph CHECKS["路由检查"]
        CLIENT --> PUBCHK["allows_publish(literal subject)"]
        CLIENT --> SUBCHK["allows_subscribe(requested filter)"]
        CLIENT --> DENY["denies_delivery(concrete subject)"]
        PUBCHK --> ROUTE["State::publish"]
        SUBCHK --> TRIE["Sublist.insert"]
        DENY --> FRAME["deliver 是否构造输出帧"]
    end
```

配置文件示例（在支持的上游语法子集内）：

```text
authorization {
    timeout: 0.5
    users: [
        {
            user: "alice"
            password: "alicepw"
            permissions: {
                publish: { allow: ["pub.*", "req.>"], deny: ["pub.secret"] }
                subscribe: { allow: ["sub.*", "pub.*", "inbox.>"], deny: ["sub.secret"] }
            }
        }
        {
            user: "bob"
            password: "bobpw"
            permissions: { publish: ">", subscribe: ">" }
        }
        {
            user: "carol"
            password: "carolpw"
            permissions: { publish: ["only.pub"] }
        }
    ]
}
```

v0.3.0 配置解析新增：单/双引号字符串、`#` 与 `//` 注释、整数/浮点数/布尔、嵌套对象、
数组、可选逗号/分号、`authorization { ... }` 无冒号块；其他顶层块/未知键仍明确报错。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as alice 客户端
    participant S as nats-server
    participant U as Server.users
    participant SL as Account.sl
    participant B as bob

    C->>S: CONNECT {user:"alice", pass:"alicepw"}
    S->>U: processClientOrLeafAuthentication → s.users["alice"]
    U-->>S: User{Password, Permissions}
    S->>S: comparePasswords(user.Password, c.opts.Password)
    S->>S: registerUser → c.perms = user.Permissions
    S-->>C: +OK
    C->>S: SUB sub.secret s1
    S->>S: canSubscribeInternal(filter=true)
    S-->>C: -ERR 'Permissions Violation for Subscription to "sub.secret"'
    C->>S: SUB sub.* s2
    S->>SL: Insert(subscription)
    S-->>C: +OK
    C->>S: PUB pub.secret + payload
    S->>S: 读载荷；pubAllowedFullCheck → allow/deny 都失败
    S-->>C: -ERR 'Permissions Violation for Publish to "pub.secret"'（无 +OK）
    B->>S: PUB sub.secret + payload（bob 允许）
    S->>SL: Match("sub.secret") 找到 alice 的 sub.*
    S->>S: deliverMsg → checkDenySub("sub.secret") == true
    Note over S,C: 不发送 MSG；连接与订阅继续存在
    B->>S: PUB sub.ok + payload
    S->>SL: Match("sub.ok")
    S-->>C: MSG sub.ok s2 payload
```

源码位置：

- [`server/opts.go` L4770-L4855](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L4770-L4855)：`parseAuthorization`。
- [`server/opts.go` L4858-L4955](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L4858-L4955)：`parseUsers`。
- [`server/opts.go` L5040-L5274](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L5040-L5274)：权限解析、allow/deny 与旧式字符串/数组。
- [`server/auth.go` L381-L417](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/auth.go#L381-L417)：构造 users map（同名后者覆盖）。
- [`server/auth.go` L1303-L1339](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/auth.go#L1303-L1339)：用户密码匹配及简单认证回退。
- [`server/client.go` L3452-L3519](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L3452-L3519)：`canSubscribeInternal`（`MatchFilter` 覆盖语义）。
- [`server/client.go` L4339-L4398](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L4339-L4398)：`pubAllowedWithResp`。
- [`server/client.go` L3522-L3545](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L3522-L3545)：`loadMsgDenyFilterIfNeeded`。
- [`server/client.go` L3684-L3703](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L3684-L3703)：`checkDenySub` 投递期拒绝。
- [`server/client.go` L4614-L4623](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L4614-L4623)：`processInboundClientMsg` 发布权限门禁。
- [`server/client.go` L6136-L6156](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L6136-L6156)：权限错误文案。
- [`server/sublist.go` L882-L914](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/sublist.go#L882-L914)：`matchFilterLevel` 覆盖规则。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as alice client_task
    participant CF as config::ServerConfig
    participant CS as ClientShared
    participant S as Mutex<State>
    participant W as write_loop
    participant B as bob client_task

    C->>CF: authenticate(Some("alice"), Some("alicepw"), None)
    CF->>CF: users.iter().rev().find(alice) → constant_time_eq(password)
    CF-->>C: Some(PermissionsConfig)
    C->>CS: store_options；set_permissions(snapshot)；authorized=true
    C->>W: +OK；启动 keepalive
    C->>C: SUB sub.secret s1
    C->>CF: permissions_snapshot().allows_subscribe(filter)
    CF-->>C: false
    C->>W: send_error("Permissions Violation for Subscription to \"sub.secret\"")
    C->>CF: SUB sub.* s2 → allows_subscribe == true
    C->>S: lock；at_limit → duplicate → insert
    C->>W: +OK
    C->>C: PUB pub.secret（读 payload）
    C->>CF: allows_publish("pub.secret") == false
    C->>W: send_error("Permissions Violation for Publish to \"pub.secret\"")
    B->>S: lock；publish("sub.secret")
    S->>CS: target.permissions_snapshot().denies_delivery("sub.secret") == true
    Note over S,C: return false；该目标不构造帧；队列组继续下一候选
    B->>S: lock；publish("sub.ok")
    S->>CS: allows delivery；build_frame → mpsc
    CS->>W: MSG sub.ok s2
```

## 6. 上游到 Rust 的对应与验证

| 规则 | nats-server | nats-rs | 验证 |
|---|---|---|---|
| users 数组与用户查找 | `parseUsers`、`buildNkeysAndUsersFromOptions` | `conf::parse`、`ServerConfig::parse_users`、`authenticate` | 单元 `config_file_subset_parses_scalars_and_authorization_blocks`、`multi_user_auth_and_permissions_match_upstream_rules` |
| allow/deny、旧式写法、默认权限 | `parseUserPermissions`、`applyDefaultPermissions` | `parse_permissions`、`parse_subject_permission`、`PendingUser` | 单元 `default_permissions_apply_only_to_users_without_their_own`；差分 `S10-default-permissions`（24 事件） |
| 发布权限匹配与错误 | `pubAllowedWithResp`、`pubPermissionViolation` | `SubjectPermission::allows_publish`、PUB/HPUB 分支 | Rust `publish_permissions_for_pub_and_hpub_keep_connection_usable`；差分 91 事件中的 alice/carol 帧 |
| 订阅权限覆盖语义 | `canSubscribeInternal`、`MatchFilter` | `filter_covers`、`allows_subscribe` | 单元 `permission_filters_cover_only_broader_or_equal_requested_filters`；Rust `multiuser_auth_subscription_permissions_and_queue_error_text` |
| 投递期 deny | `loadMsgDenyFilterIfNeeded`、`checkDenySub` | `PermissionsConfig::denies_delivery`、`State::deliver` | Rust `allowed_wildcard_subscription_still_filters_denied_deliveries`；nats-py 确认未泄漏 |
| 队列拒绝文案 | `subPermissionViolation` | SUB 分支的 queue 分支格式化 | Rust 与差分检查 `using queue "workers"` |
| 第二次 CONNECT 权限切换 | `registerUser` / `clearAccountSubs` | `authenticate` 后 `set_permissions` | Rust `second_connect_switches_permission_set_and_still_reauthenticates`；差分 switch 帧 |
| authorization 块/timeout | `parseAuthorization` | `apply_authorization`、`parse_duration` | 单元与差分 `S10-authorization-simple-block`（14 事件） |

新增官方 nats-py 互操作：`tests/interop/nats_py_authorization.py` 验证错误凭据被拒、正确用户可往返、
被拒绝发布/订阅通过 `error_cb` 报告（nats-py 2.17.0 将服务端错误小写化）、
允许的通配符订阅不会收到被 `subscribe.deny` 拒绝的具体主题。

**明确未在 v0.3.0 范围**：queue-qualified 权限（`"foo q"`）、`allow_responses` / 动态回复权限、
权限模板、nkey/JWT/operator、bcrypt、多账户/账户解析、权限通配符的跨 route/leaf 传递、
权限重载与监控权限统计。配置文件仍不是完整 NATS conf（无变量、include、继承、env 插值）。
