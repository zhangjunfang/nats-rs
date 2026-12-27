# S61 权限 queue-qualified subscribe allow/deny 与投递期队列 deny

**范围**：v0.426.0。上游依据：`server/opts.go` 的 `parseVariablePermissions(v,
errors, allowQueue)` 以 `allowQueue=false` 解析 publish、以 `allowQueue=true` 解析
subscribe；`checkPermSubjectArray` 在 `IsValidSubject` 失败且 `allowQueue` 时用
`strings.Fields` 要求恰好 2 个字段：subject 与 queue 都必须是合法 subject（队列名可
包含整 token 通配符，如 `workers.*`）。`setPermissions` 将订阅权限插入 sublist 的
普通 psubs 或按队列分组的 qsubs；`canSubscribeInternal` 先按 `MatchFilter` 计算 allow：
若有普通 psubs 匹配则允许；若带 queue 且存在 qsubs 匹配，则由 `queueMatches` 覆盖结果
（`queue == qname` 或 `subjectHasWildcard(qname) && subjectIsSubsetMatch(queue, qname)`）。
deny 同理：普通 psubs 命中即拒绝；仅当允许且带 queue 时用 qsubs 覆盖为拒绝。
`loadMsgDenyFilterIfNeeded` 为通配/队列订阅启用投递期 deny；`checkDenySub(subject,
queue)` 对具体消息检查 psubs，若未拒绝且带 queue 再检查 qsubs 的 `queueMatches`。
候选实现：`SubjectPermission::{allows_subscribe_with_queue, denies_delivery_with_queue}`、
`PermissionsConfig::{allows_subscribe_with_queue, denies_delivery_with_queue}`、
`permission_subject_and_queue`/`queue_pattern_matches`；`parse_subject_permission`/
`parse_subjects`/`validate_permission_subjects` 增加 `allow_queue`（publish=false、
subscribe=true）；SUB 检查传入 queue；`State::deliver` 传入 `subscription.queue`。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置 subscribe allow: [\"svc workers.*\"] 或 deny: [\"svc bad.*\"]"] --> B["客户端 CONNECT 后执行 SUB/队列订阅"]
    B --> C{"订阅带 queue?"}
    C -- "否" --> D["只用普通 psubs allow/deny（队列限定项不参与）"]
    C -- "是" --> E["allow qsubs 若能匹配该订阅 filter 且队列名命中→覆盖结果"]
    E --> F["deny qsubs 命中该队列→拒绝订阅"]
    D --> G{"订阅允许?"}
    F --> G
    G -- "否" --> H["-ERR Permissions Violation for Subscription to ... using queue ..."]
    G -- "是" --> I["消息发布，投递前 checkDenySub(concrete subject, queue)"]
    I --> J{"普通 deny psubs 命中?"}
    J -- "是" --> K["不投递"]
    J -- "否" --> L{"带 queue 且队列 deny qsubs 命中?"}
    L -- "是" --> K
    L -- "否" --> M["投递 MSG 到该订阅"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse_permissions"] --> B{"publish 还是 subscribe?"}
    B -- "publish" --> C["allow_queue=false：含空格条目报错"]
    B -- "subscribe" --> D["allow_queue=true：Fields 必须 2 项，subject/queue 各合法"]
    C --> E["SubjectPermission allow/deny 字符串列表"]
    D --> E
    E --> F["SUB 处理: allows_subscribe_with_queue(subject, queue)"]
    F --> G["allow: 普通 psubs 匹配结果"]
    G --> H{"queue 非空且 qsubs 匹配非空?"}
    H -- "是" --> I["allowed = queueMatches(queue, qsubs)"]
    H -- "否" --> J["保持 psubs 结果"]
    I --> K["deny: 普通 psubs 命中即拒绝；否则 queue 且 qsubs 命中则覆盖拒绝"]
    J --> K
    K --> L["State::deliver: denies_delivery_with_queue(subject, subscription.queue)"]
    L --> M{"普通 deny 命中?"}
    M -- "是" --> N["拒绝投递"]
    M -- "否" --> O{"queue 且队列模式命中?"}
    O -- "是" --> N
    O -- "否" --> P["投递"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["配置权限条目 \"subject queue\" / \"subject\" / \"subject queue.*\""] --> B["SubjectPermission { allow: Vec<String>, allow_specified, deny: Vec<String> }"]
    B --> C["SUB(subject, queue, sid)"]
    C --> D["permission_subject_and_queue(entry) → (subject, Option<queue>)"]
    D --> E["filter_covers / queue_pattern_matches"]
    E --> F{"允许?"}
    F -- "否" --> G["-ERR 权限拒绝，不注册订阅"]
    F -- "是" --> H["State 注册 Subscription { subject, queue, ... }"]
    I["发布消息 subject"] --> J["State::deliver(subscription, subject)"]
    J --> K["denies_delivery_with_queue(subject, subscription.queue)"]
    B --> K
    K --> L{"拒绝?"}
    L -- "是" --> M["跳过该订阅"]
    L -- "否" --> N["构建 MSG 帧并发送"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats 客户端
    participant S as nats-server v2.15.4
    participant P as 发布者
    C->>S: CONNECT（users workers: subscribe allow ["svc workers.*"]）
    C->>S: SUB svc workers.eu qsid1
    S->>S: canSubscribeInternal: allow psubs? qsubs queueMatches("workers.eu","workers.*")=true
    S->>C: +OK（允许订阅）
    C->>S: SUB svc other qsid2
    S->>S: allow psubs? qsubs matched but queueMatches("other","workers.*")=false
    S->>C: -ERR 'Permissions Violation for Subscription to "svc" using queue "other"'
    C->>S: SUB svc sid3（无 queue）
    S->>S: allow psubs? 只有 queue 限定 allow，psubs 为空 → 拒绝
    S->>C: -ERR 'Permissions Violation for Subscription to "svc"'
    P->>S: PUB svc hello
    S->>C: MSG svc qsid1 hello（仅允许的队列订阅收到）
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats 客户端
    participant R as nats-rs
    participant P as 发布者
    C->>R: CONNECT workers（subscribe allow ["svc workers.*"]）
    C->>R: SUB svc workers.eu qsid1
    R->>R: allows_subscribe_with_queue("svc", Some("workers.eu"))
    R->>C: +OK
    C->>R: SUB svc other qsid2
    R->>C: -ERR Permissions Violation for Subscription to "svc" using queue "other"
    C->>R: SUB svc sid3
    R->>C: -ERR Permissions Violation for Subscription to "svc"
    P->>R: PUB svc hello
    R->>R: State::deliver → denies_delivery_with_queue("svc", subscription.queue)
    R->>C: MSG svc qsid1 hello
```

## 对应关系

| 上游 nats-server v2.15.4 | nats-rs 实现 | 测试 |
| --- | --- | --- |
| `opts.go parseVariablePermissions(..., allowQueue)` | `parse_permissions`：publish 用 `allow_queue=false`，subscribe 用 `true` | `queue_qualified_subscribe_permissions_follow_upstream_matching` |
| `checkPermSubjectArray` 的 `strings.Fields` 两项 subject/queue 校验 | `validate_permission_subjects` 的 `allow_queue` 分支；publish 含空格条目仍报错 | 配置单元测试（合法 `"svc workers.*"`，非法 `"svc bad..queue"`、`"svc two queues"`、publish `"svc workers"`） |
| `setPermissions` 将订阅 allow/deny 写入 psubs/qsubs | `SubjectPermission` 保留原始 `"subject queue"` 字符串，匹配时用 `permission_subject_and_queue` 拆分 | 官方差分 |
| `canSubscribeInternal` 的 allow/deny 覆盖语义 | `allows_subscribe_with_queue` 的 psubs/qsubs 覆盖逻辑 | 配置单元测试 + 16 events 官方差分 |
| `queueMatches` 的字面量与通配符队列名 | `queue_pattern_matches`：相等或 `subject_matches_filter(queue, pattern)` | 官方差分 `workers.*` 匹配 `workers.eu`、拒绝 `other`/`workers` |
| `checkDenySub(subject, queue)` 投递期队列 deny | `denies_delivery_with_queue`；`State::deliver` 传入 `subscription.queue` | 官方差分：`svc.secret` 不投递给 `workers.eu` 队列，投递给 `other` 与无队列订阅 |
| `loadMsgDenyFilterIfNeeded` 的队列/通配订阅优化 | 候选每次投递按权限直接检查（懒优化未实现） | 行为一致，性能模型不在本轮范围 |

**已通过（v0.426.0，原生 Windows，无 WSL/Kiri；全新工作区 TEMP）**

- `tests/websocket.rs` 26→27 个集成测试：新增
  `queue_qualified_permissions_match_reference_nats_server`。配置 4 个用户：
  `requester`（无限制发布）、`workers`（`subscribe.allow: ["svc workers.*"]`）、
  `qdeny`（`subscribe.allow: [">"]`、`deny: ["svc bad.*"]`）、`delivery`
  （`subscribe.allow: ["svc.>"]`、`deny: ["svc.secret workers.*"]`）。官方
  async-nats 使用 `queue_subscribe`/`subscribe` 执行真实订阅与发布，并与官方
  nats-server v2.15.4 Windows 进程比较 **16 个 normalized events**：
  1. workers 队列 `other` 订阅被拒（错误文本含 `using queue "other"`）；
  2. workers 无队列 `svc` 订阅被拒（错误文本）；
  3. 队列 `workers.eu` 订阅成功并收到 `hello`；
  4. 被拒的 `other` 队列订阅无投递；
  5. 被拒的无队列订阅无投递；
  6. qdeny 队列 `bad.eu` 订阅被拒（通配队列 deny）；
  7. qdeny 队列 `good` 收到消息；
  8. qdeny 字面队列 `bad` 收到消息（`bad.*` 不匹配 `bad`）；
  9. qdeny 无队列 `svc` 收到消息（队列限定 deny 不影响无队列）；
  10. qdeny `bad.eu` 队列无投递；
  11. `svc.public` 投递给 delivery 的 `workers.eu` 队列（payload `public`）；
  12. `svc.public` 投递给 `other` 队列（payload `public`）；
  13. `svc.public` 投递给无队列订阅（payload `public`）；
  14. `svc.secret` 不投递给 `workers.eu` 队列（队列限定投递期 deny）；
  15. `svc.secret` 投递给 `other` 队列（payload `secret`）；
  16. `svc.secret` 投递给无队列订阅（payload `secret`）。
- 测试同步：qdeny 在 plain 订阅之后追加一个被拒绝的哨兵队列订阅并等待其权限错误
  事件；delivery 在所有允许订阅之后追加一个被拒绝的哨兵订阅并等待错误事件。哨兵
  错误不进入 16 个归一化事件；该屏障消除了“订阅尚未被服务端处理即发布”的竞态。
- 配置单元测试：`queue_qualified_subscribe_permissions_follow_upstream_matching`
  覆盖队列通配符、allow/deny 覆盖语义、投递期队列 deny、队列限定 allow 不影响无队列
  订阅的规则、publish 队列限定条目拒绝、非法 subject/队列/字段数量拒绝。
- 计数：库单元 62→63、WebSocket 集成 26→27、总 Rust **452 passed / 0 failed**；
  参考差分 **303 passed / 0 failed，816 normalized events**（raw2 + official
  async-nats 301，S40–S325、S47–S61）；61 场景 / 305 图。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings`、
  `cargo build --release --locked` 通过；证据
  `artifacts/verification/v0.426.0/native-windows/`。
- 托管CI与测试同步：初始标签运行 52169751463 暴露 S61 测试中 reference plain
  订阅尚未被服务端处理即发布（reference `qdeny_plain_delivery=false`、候选 true；
  生产语义一致）；commit `ddec6fa` 增加被拒绝哨兵订阅屏障（不进入 16 events）并将
  标签 `v0.426.0` 更新至 `ddec6fa`。最终原生 Windows `main` run 52172594049、
  标签 run 52172601247 均 completed successfully；本机 release 构建
  `nats-rs 0.426.0`（4,158,976 字节）。

**明确未实现（不得宣称完整权限 parity）**

- queue-qualified 权限仅实现 subscribe allow/deny 与普通客户端投递路径的队列 deny；
  publish 侧按上游（`allowQueue=false`）拒绝队列限定条目。
- 未实现上游 `loadMsgDenyFilter`/`mperms` 的按订阅懒加载缓存与性能优化；候选每次
  投递直接扫描 deny 列表，行为一致但性能模型不同。
- 未实现权限模板、bcrypt、nkey/JWT/operator/多账户、跨 route/leaf/gateway 权限传播、
  动态重载与权限监控投影；queue-qualified allow_responses 组合未单独验证。
- 其余 P0（官方 filestore、集群/复制、完整协议/配置/热重载等）仍未完成。

**结论**：queue-qualified subscribe allow/deny、通配队列名匹配、订阅覆盖语义和投递期
队列 deny 已成为真实可用子集，并通过官方 nats-server v2.15.4 Windows 进程 16 个事件
差分；缓存/权限模板/JWT/多账户等仍未完成，**1.0 未达到，多语言矩阵、集中重构、性能
A/B 后置门禁不启动**。
