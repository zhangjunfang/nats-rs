# S60 用户权限 allow_responses 动态回复权限

**范围**：v0.425.0。上游依据：`server/opts.go` 的 `parsePermissions` 接受
`allow_responses`/`publish_allow_responses`（布尔或 map，键 `max`/`max_msgs`/
`max_messages`/`max_responses` 与 `expires`/`expiration`/`ttl`）；默认
`DEFAULT_ALLOW_RESPONSE_MAX_MSGS = 1`、`DEFAULT_ALLOW_RESPONSE_EXPIRATION = 2m`；
启用时若 `Publish.Allow` 为 nil 则变成显式空列表（拒绝普通发布，仅允许动态回复）。
`server/client.go` 的 `setPermissions` 为 `Permissions.Response` 建立 `replies` map；
`deliverMsg` 在向客户端投递带 reply 的消息后，若 `replies != nil`、reply 非空、不是
JetStream API 请求且普通 publish 权限不允许该 reply，则以当前时间与计数 0 记录
reply；`pubAllowedWithResp` 在普通 allow/deny 失败后调用 `responseAllowed`：
计数 +1，超过 `MaxMsgs > 0` 或超过 `Expires > 0` 的 TTL 则删除条目并拒绝，否则允许；
失败发送 `-ERR 'Permissions Violation for Publish to "<subject>"'`。候选实现：
`SubjectPermission.allow_specified` 区分 nil 与显式空 allow；
`PermissionsConfig.allow_responses: Option<ResponsePermissionConfig>`；
`ClientShared` 的 `PermissionState { permissions, replies }`；
`allows_publish_or_response`、`track_response_permission`、`is_js_api_request`；
`State::deliver` 投递成功后记录 reply；PUB/HPUB 改为动态检查。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置用户: subscribe 服务主题 + publish deny + allow_responses"] --> B["响应方连接并订阅服务主题"]
    C["请求方发布带 reply 的请求"] --> D["服务器向响应方投递请求"]
    D --> E["deliver 成功后记录该 reply 为动态可回复主题（计数 0、时间 t）"]
    E --> F["响应方 publish(reply)"]
    F --> G{"普通 publish allow/deny 允许?"}
    G -- "是" --> H["正常发布（不消耗回复计数）"]
    G -- "否" --> I{"replies 有该主题且未超过 max/TTL?"}
    I -- "是" --> J["计数 +1 并允许发布"]
    I -- "否" --> K["-ERR Permissions Violation for Publish to reply 并拒绝"]
    H --> L["请求方收到响应"]
    J --> L
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse_permissions: allow_responses"] --> B{"值类型"}
    B -- "true" --> C["ResponsePermissionConfig default: max=1, expires=2m"]
    B -- "false" --> D["allow_responses=None"]
    B -- "map" --> E["解析 max 别名与 expires 别名；0 保持默认；负 max/负 ttl 语义"]
    C --> F{"publish.allow 是否显式配置?"}
    E --> F
    D --> G["普通 publish 规则不变"]
    F -- "否" --> H["allow_specified=true, allow=[] → 普通发布拒绝"]
    F -- "是" --> I["保留显式 allow 列表"]
    H --> J["CONNECT 后 set_permissions: PermissionState.permissions + 清空 replies"]
    I --> J
    J --> K["State::deliver 投递带 reply 的消息成功"]
    K --> L{"目标有 allow_responses 且普通权限不允许 reply 且非 $JS.API?"}
    L -- "是" --> M["replies.insert(reply, {t, 0})"]
    L -- "否" --> N["不记录"]
    M --> O["PUB/HPUB: allows_publish_or_response"]
    O --> P{"普通 allow/deny 允许?"}
    P -- "是" --> Q["允许"]
    P -- "否" --> R{"replies 中存在且 max/TTL 检查通过?"}
    R -- "是" --> S["计数+1，允许"]
    R -- "否" --> T["删除条目并返回 false → -ERR 权限拒绝"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["配置文本 allow_responses"] --> B["PermissionsConfig { publish, subscribe, allow_responses }"]
    B --> C["SubjectPermission.allow_specified 修正 nil/空 allow 语义"]
    B --> D["ClientShared.PermissionState.permissions"]
    E["请求消息带 reply"] --> F["State::deliver 目标客户端"]
    F --> G["track_response_permission → replies HashMap<Subject, {created, count}>"]
    G --> D
    H["客户端 PUB/HPUB subject"] --> I["allows_publish_or_response"]
    D --> I
    I --> J{"允许?"}
    J -- "是" --> K["发布到 State / 路由"]
    J -- "否" --> L["-ERR Permissions Violation for Publish to subject"]
    G --> M["懒清理：过期/超限 publish 时删除；set_permissions 清空"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 请求方
    participant S as nats-server v2.15.4
    participant R as 响应方（svc）
    R->>S: CONNECT + SUB svc（allow_responses）
    C->>S: PUB svc reply=_INBOX.x（请求）
    S->>R: MSG svc reply=_INBOX.x
    S->>S: deliverMsg: replies[_INBOX.x] = {t, 0}
    R->>S: PUB _INBOX.x（第 1 次）
    S->>S: 普通 allow/deny 失败 → responseAllowed: n=1 ≤ max=1
    S->>C: MSG _INBOX.x（响应）
    R->>S: PUB _INBOX.x（第 2 次，max=1）
    S->>S: responseAllowed: n=2 > max=1 → 删除条目，拒绝
    S->>R: -ERR 'Permissions Violation for Publish to "_INBOX.x"'
    R->>S: PUB forbidden（普通主题）
    S->>R: -ERR 'Permissions Violation for Publish to "forbidden"'
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats 请求方
    participant R as nats-rs
    participant S as 响应方（svc）
    S->>R: CONNECT + SUB svc
    C->>R: PUB svc reply=_INBOX.x
    R->>S: State::deliver → MSG svc reply=_INBOX.x
    R->>R: target.track_response_permission("_INBOX.x")
    S->>R: PUB _INBOX.x
    R->>R: allows_publish_or_response: 普通 false → replies n=1 ≤ 1 允许
    R->>C: MSG _INBOX.x
    S->>R: PUB _INBOX.x（第 2 次）
    R->>R: n=2 > max=1 → remove，返回 false
    R->>S: send_error("Permissions Violation for Publish to ...")
    S->>R: PUB forbidden
    R->>S: send_error("Permissions Violation for Publish to \"forbidden\"")
```

## 对应关系

| 上游 nats-server v2.15.4 | nats-rs 实现 | 测试 |
| --- | --- | --- |
| `opts.go parsePermissions` 的 `allow_responses`/`publish_allow_responses` | `src/config.rs parse_permissions/parse_allow_responses` | `allow_responses_parses_defaults_limits_and_publish_restriction` |
| `DEFAULT_ALLOW_RESPONSE_MAX_MSGS=1`、`DEFAULT_ALLOW_RESPONSE_EXPIRATION=2m` | `ResponsePermissionConfig::default` | 配置单元测试 |
| `Publish.Allow == nil` 时启用 allow_responses 后设为显式空列表 | `SubjectPermission.allow_specified` + `parse_permissions` 终态修正 | 配置单元测试与官方差分 |
| `setPermissions` 建立/重置 `replies` map | `ClientShared::set_permissions` 替换 `PermissionState` 并清空 replies | 官方差分（默认/受限/过期/显式 allow） |
| `deliverMsg` 记录动态 reply | `State::deliver` 投递成功后 `track_response_permission` | `allow_responses_permissions_match_reference_nats_server` |
| `pubAllowedWithResp`/`responseAllowed` 计数、max、TTL | `ClientShared::allows_publish_or_response` | 11 个 normalized events 官方进程差分 |
| `deliverMsg` 排除 JS API 请求 | `is_js_api_request`（`$JS.API` 与 `$JS.<domain>.API`） | 代码对照；官方差分使用普通 `_INBOX` |
| 失败错误文本 | `send_error` 生成同文本的 `-ERR` | 官方 async-nats 事件流比较归一化 violation |

**已通过（v0.425.0，原生 Windows，无 WSL/Kiri；全新工作区 TEMP）**

- `tests/websocket.rs` 25→26 个集成测试：新增
  `allow_responses_permissions_match_reference_nats_server`。配置 5 个用户：无限制
  requester、默认 `allow_responses: true` 的 `svc`、`max: 2` 的 `limited`、TTL
  `300ms` 的 `expiring`、显式 `publish.allow: ["allowed"]` 的 `combo`。官方
  async-nats 以真实 request/reply 执行，捕获服务端权限错误事件，与官方
  nats-server v2.15.4 Windows 进程比较 11 个 normalized events：
  1. `svc` 第一次回复成功，请求方收到 `first`；
  2. `svc` 第二次回复同一 reply 被拒（默认 max=1）；
  3. `svc` 向普通 `forbidden` 发布被拒；
  4. `limited` 第一次回复成功；
  5. `limited` 第二次回复成功（请求方显式订阅 reply 主题观察到 `second`）；
  6. `limited` 第三次回复被拒（max=2）；
  7. `expiring` 等待 500ms（TTL 300ms）后回复被拒；
  8. `expiring` 请求最终失败（无响应）；
  9. `combo` 向显式 allow 的 `allowed` 发布成功并送达；
  10. `combo` 向 `denied.topic` 发布被拒；
  11. `combo` 的请求/应答成功，收到 `pong`。
- 测试同步：`allow_responses_service` 在服务订阅之后追加一个被拒绝的哨兵订阅，
  等待其权限错误事件后再发起请求；哨兵错误不进入 11 个归一化事件。该屏障消除了
  “服务订阅尚未被服务端处理即发送请求”的竞态。
- 配置解析：`allow_responses_parses_defaults_limits_and_publish_restriction`
  覆盖 `allow_responses: true`（max=1、expires=120s、普通发布拒绝）、
  `max_responses`/`expiration` 别名、`max: -1`/`ttl: "1.5s"`、显式
  `publish.allow` 保留、`max: 0`/`ttl: "0s"` 保持默认。
- 计数：库单元 61→62、WebSocket 集成 25→26、总 Rust **450 passed / 0 failed**；
  参考差分 **302 passed / 0 failed，800 normalized events**（raw2 + official
  async-nats 300，S40–S325、S47–S60）；60 场景 / 300 图。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings`、
  `cargo build --release --locked` 通过；证据
  `artifacts/verification/v0.425.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52167461486、标签 `v0.425.0` run
  52167468321 均 completed successfully；本机 release 构建 `nats-rs 0.425.0`
  （4,153,856 字节）。

**明确未实现（不得宣称完整权限 parity）**

- 仅在普通客户端 `State::deliver` 投递路径记录动态 reply；JetStream push/ack、
  leaf/gateway/route、系统账户与内部客户端投递路径未覆盖。
- 未实现上游 `repliesSincePrune`/`lastReplyPrune` 的周期性 prune；候选只在实际
  publish 检查与 `set_permissions` 时清理，行为上相同但内存驻留时间可能更长。
- 未实现 queue-qualified 权限、权限模板、bcrypt、nkey/JWT/operator/多账户与跨
  route 权限传播；`allow_responses` 仅适用于已认证用户的普通客户端投递路径
  （S60 官方差分覆盖 TCP 路径）。
- 未实现响应权限的动态重载、审计/日志与监控字段投影；`allow_responses` 的
  `expires` 只接受字符串时长，非法/未知字段报错。

**结论**：`allow_responses` 的布尔/映射解析、默认 max/TTL、显式发布 allow 保留、
按投递记录动态 reply、max 与 TTL 拒绝、权限错误事件已成为真实可用子集，并通过
官方 nats-server v2.15.4 Windows 进程 11 个事件差分；其他投递路径、权限模板、
JWT/operator/多账户与更大 P0 仍未完成，**1.0 未达到，多语言矩阵、集中重构、性能
A/B 后置门禁不启动**。
