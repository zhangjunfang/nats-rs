# S66 /connz 排序、订阅详情与 user/account 过滤

**范围**：v0.431.0。上游依据：`server/monitor_sort_opts.go` 定义 `cid`、`start`、
`subs`、`pending`、`msgs_to`、`msgs_from`、`bytes_to`、`bytes_from`、`last`、
`idle`、`uptime`、`stop`、`reason`、`rtt`；`Connz` 默认 `ByCid`，无效选项返回
`invalid sorting option: <value>`；`ByCid`/`ByStart` 按 cid 升序，`ByUptime` 和
`ByReason` 升序，其余选项（`subs`、`pending`、四类消息/字节、`last`、`idle`、
`stop`、`rtt`）降序；除 `cid`/`start`/`uptime`/`reason` 平局按 cid 升序外，其余
降序选项平局也按 cid 降序。`sort=stop` 或 `sort=reason` 只接受
`state=closed`，否则分别返回
`sort by stop only valid on closed connections` 和
`sort by reason only valid on closed connections`。

`server/monitor.go:decodeSubs` 将 `subs=detail`（大小写不敏感）映射为
`SubscriptionsDetail`；`SubDetail` 的 JSON 字段为 `subject`、可选 `qgroup`、
`sid`、`msgs`、可选 `max` 和 `cid`。开放连接通过 `newClientSubDetail` 从当前
`client.subs` 生成，关闭连接用关闭时保存的 `SubDetail` 快照。HTTP `user` 过滤
使用 `getRawAuthUser`（尝试用户名、token 为 `[REDACTED]`）；`acc` 过滤在开放
连接上使用账户 `$G`，关闭记录仅在非全局账户时保存 `acc`，因此单账户下
`acc=$G&state=closed` 不返回全局账户的关闭记录。

候选实现：`ConnzSort`/`decode_connz_sort`、`ConnzSubsMode`/`decode_connz_subs`、
`ConnzEntry` 及其排序键、`connz_subscription_detail`、`connz_add_subscriptions`、
`connz_open_entry`/`connz_closed_entry`、`connz_matches_filters`、
`connz_sort_entries`；`ClosedClientRecord` 保存 `ClientSubscriptionSnapshot`
（subject/queue/sid/delivered/max），从而同时支持 `subs=1` 与 `subs=detail`。
`user`/`acc` 过滤在开放和关闭记录上都执行；`acc` 对全局账户开放连接为 `$G`，
关闭记录的全局账户标记为空，与上游保持同构。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员查看 /connz"] --> B{"查询目标"}
    B -- "找高流量客户端" --> C["sort=msgs_to / bytes_to / msgs_from / bytes_from"]
    B -- "找订阅多的客户端" --> D["sort=subs"]
    B -- "查看订阅明细" --> E["subs=detail"]
    B -- "只看某用户/账户" --> F["user=... / acc=..."]
    B -- "查看关闭原因顺序" --> G["state=closed&sort=reason|stop"]
    C --> H["过滤 user/acc 与 state"]
    D --> H
    E --> H
    F --> H
    G --> H
    H --> I["排序与 cid 平局规则"]
    I --> J["按 offset/limit 分页"]
    J --> K["返回 connections / subscriptions_list_detail"]
    C --> L["非法 sort 或 stop/reason 用于非 closed"]
    L --> M["HTTP 400 文本错误"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["解析 sort/subs/offset/limit/cid/state"] --> B{"subs=detail?"}
    B -- "是" --> C["ConnzSubsMode::Detail"]
    B -- "否" --> D{"subs 布尔值"}
    D -- "true" --> E["ConnzSubsMode::List"]
    D -- "false/缺省" --> F["ConnzSubsMode::None"]
    A --> G{"sort 是有效选项?"}
    G -- "否" --> H["400 invalid sorting option: <value>"]
    G -- "是" --> I{"sort=stop 或 reason 且 state!=closed?"}
    I -- "是" --> J["400 sort by stop/reason only valid on closed connections"]
    I -- "否" --> K["枚举开放连接（state=open|any）"]
    K --> L["枚举关闭环（state=closed|any）"]
    L --> M["应用 user/acc 过滤"]
    M --> N{"sort"}
    N -- "cid/start" --> O["cid 升序"]
    N -- "uptime" --> P["uptime 升序，cid 升序平局"]
    N -- "reason" --> Q["reason 升序，cid 升序平局"]
    N -- "其他" --> R["字段降序，cid 降序平局"]
    O --> S["计算过滤后的 total，再分页"]
    P --> S
    Q --> S
    R --> S
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["query: sort/subs/user/acc/state"] --> B["ConnzSort / ConnzSubsMode / 过滤字符串"]
    C["ClientShared.raw_auth_user"] --> D["ConnzEntry.user"]
    E["开放连接账户 $G"] --> F["ConnzEntry.account=Some($G)"]
    G["关闭记录全局账户无 acc"] --> H["ConnzEntry.account=None"]
    I["ClientSubscriptionSnapshot"] --> J["subscriptions_list"]
    I --> K["subscriptions_list_detail: subject/qgroup/sid/msgs/max/cid"]
    L["in/out msgs、bytes、subscriptions、uptime、last、idle"] --> M["ConnzEntry 排序键"]
    N["关闭记录 stop/reason、start/uptime"] --> M
    B --> M
    D --> M
    F --> M
    H --> M
    M --> O["connz_sort_entries"]
    O --> P["分页 -> JSON connections"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats 客户端
    participant S as nats-server v2.15.4
    participant H as HandleConnz/Connz
    C->>S: CONNECT（carol/bob/alice）
    C->>S: SUB（普通订阅、队列订阅、UNSUB max）
    C->>S: PUB（不同消息数与字节数）
    S-->>C: MSG / PONG
    H->>S: GET /connz?sort=msgs_to&auth=1
    S->>H: 解码 sort/subs/state/user/acc
    S->>S: 过滤 open/closed，计算 total
    S->>S: 按 SortOpt 排序，平局 cid 规则
    S-->>H: 分页后的 ConnInfo + SubDetail
    H-->>H: 输出 JSON 或 400 文本
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats 客户端
    participant S as nats-rs
    participant Q as State.clients / closed_clients
    participant H as connz_json
    C->>S: CONNECT（carol/bob/alice）
    C->>S: SUB / queue_subscribe / UNSUB max
    C->>S: PUB（不同消息数与字节数）
    S-->>C: MSG / PONG
    H->>S: GET /connz?sort=msgs_to&auth=1
    S->>H: decode_connz_sort/decode_connz_subs
    H->>Q: 读取开放连接与关闭环
    Q-->>H: raw_auth_user、统计、ClientSubscriptionSnapshot
    H->>H: user/acc 过滤；ConnzEntry 排序键
    H->>H: connz_sort_entries；cid 平局规则
    H-->>H: 分页后输出 connections 或 400 文本
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成测试
  `connz_sort_subscriptions_detail_and_filters_match_reference_nats_server`。
- 配置使用官方 async-nats 0.53 的三用户 carol/bob/alice（同一密码、deny
  `s66.deny` 作为服务器处理屏障）。连接顺序 carol→bob→alice，依次创建
  1/2/3 个订阅（alice 含队列订阅，bob 的一个订阅带 `unsubscribe_after(2)`）。
  alice 向 bob 发布 3 条 5 字节消息，bob 向 carol 发布 2 条 2 字节消息，carol
  向 alice 发布 1 条 3 字节消息；等待每条主订阅实际收齐后再查询，避免异步
  处理竞态。
- 共 17 个归一化事件：`sort=cid`、`msgs_from`、`msgs_to`、`bytes_from`、
  `bytes_to`、`subs`、`uptime`、`subs=detail`、`user=alice`、`acc=$G`、
  未知 acc、非法 sort 400、open 状态 `sort=stop` 400、关闭连接的
  `subs=detail`、`sort=reason`、`sort=stop`、`closed&acc=$G`。
- 订阅详情字段与顺序归一化后比较：`subject`、`qgroup`、`sid`、`msgs`、`max`、
  `cid`；测试验证 `msgs`（bob 主订阅 3 条）、`qgroup=workers`、
  `max=2` 与关闭快照；官方 map 迭代顺序不稳定，候选使用插入顺序，比较时按
  subject 排序。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s459-runtime`，无 WSL/Kiri；结果：Rust
  **459 passed / 0 failed**，参考差分 **308 passed / 0 failed，869 normalized
  events**，66 场景 / 330 图。证据在
  `artifacts/verification/v0.431.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52190860674、标签 `v0.431.0` run
  52190865314 均 completed successfully；本机 release 构建 `nats-rs 0.431.0`
  （4,216,320 字节）。

## 7. 边界

- S66 时 `pending_bytes` 固定 0、`rtt` 字段未实现；后续 `pending_bytes` 由 S68
  补齐、`rtt` 由 S72 补齐。当时 `sort=pending`/`sort=rtt` 只按 0 值及 cid
  平局规则工作，未与官方真实待写字节/RTT 排序差分。
- `sort=last`、`sort=idle`、`sort=start` 已实现但本轮未与官方进程单独差分；
  `sort=idle` 按查询时刻的 `now-last_activity` 排序，关闭记录的展示 `idle`
  仍是关闭时冻结值。
- 订阅详情数组顺序使用候选插入顺序，上游为 Go map 迭代顺序；字段集合与值
  已差分一致，但不声明数组顺序 1:1。
- `acc` 仅支持当前单账户 `$G`；全局账户关闭记录不带 `acc` 的语义已对齐，
  但多账户/JWT/SYS 账户过滤未实现。`user` 过滤基于 `getRawAuthUser` 的当前
  开放/关闭快照，不实现 `mqtt_client`、`filter_subject` 或权限模板过滤。
- `subs=detail` 的 `account`/`account_tag` 不包含在 connz 的
  `SubDetail` 中（与上游 `newClientSubDetail` 一致）；`/subsz` 的账户详情
  逻辑不在本场景范围。
- 其余 P0（官方 filestore、集群/复制、JWT/operator/多账户、完整协议/配置/
  热重载等）仍未完成；**1.0 未达到，多语言矩阵、集中重构、性能 A/B 后置门禁
  不启动**。
