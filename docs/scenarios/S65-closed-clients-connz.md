# S65 关闭连接环形缓冲与 /connz state=closed|any

**范围**：v0.430.0。上游依据：`server/opts.go` 解析 `max_closed_clients`，
`server/const.go` 的 `DEFAULT_MAX_CLOSED_CLIENTS = 10000`，`setDefaults` 把配置的
`0` 归一化为默认值；`server/ring.go` 用固定容量 `closedRingBuffer` 保存
`closedClient`，溢出时覆盖最旧记录，并按最旧到最新返回快照；
`server/server.go:saveClosedClient` 在 `closeConnection` 后保存 `ConnInfo`、`stop`、
`reason`、订阅列表和认证/元数据快照。`server/monitor.go` 的
`decodeState` 接受 `open`、`closed`、`any`/`all`；`Connz` 的 `state=closed` 只取
关闭环形缓冲，`state=any` 合并开放与关闭连接，默认按 `cid` 排序，`cid > 0` 时把
`limit` 强制为 1，先计算过滤后的 `total` 再分页。`getRawAuthUser` 使
`/connz?auth=1` 在认证失败时仍记录 CONNECT 中尝试的用户名（token 为
`[REDACTED]`）。

上游 `State` 内的四个内部 system/account 客户端占用 cid 1–4，首个外部客户端从
cid 5 开始。候选的内部 `next_cid` 从 0 开始，因此监控显示时统一加 5，并把
`/connz?cid=` 查询值减 5 后匹配。候选实现：`ServerConfig.max_closed_clients`
（默认 10000，配置 0 回落到默认）、`State.closed_clients: VecDeque<ClosedClientRecord>`、
`ClosedReason`、`ClosedClientRecord::from_client`、
`finalize_closed_client`（先快照订阅/认证/统计，再清理订阅和移除开放记录）、
`decode_connz_state`、`connz_open_entry`、`connz_closed_entry`。开放与关闭记录
在 `subs=1` 时都只在订阅列表非空时输出 `subscriptions_list`。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置 max_closed_clients"] --> B["服务器启动并接受客户端"]
    B --> C["客户端连接、订阅、发布"]
    C --> D{"连接关闭方式"}
    D -- "正常关闭" --> E["快照 reason=Client Closed"]
    D -- "认证失败" --> F["快照 reason=Authentication Failure"]
    D -- "超过 max_connections" --> G["快照 reason=Maximum Connections Exceeded"]
    E --> H["写入固定容量关闭环"]
    F --> H
    G --> H
    H --> I{"超过容量?"}
    I -- "是" --> J["淘汰最旧记录"]
    I -- "否" --> K["保留全部记录"]
    J --> L["/connz?state=closed 或 state=any"]
    K --> L
    L --> M["按 cid 排序、过滤、分页"]
    M --> N["返回 stop/reason/subscriptions/auth 快照"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse max_closed_clients"] --> B{"值为 0?"}
    B -- "是" --> C["使用默认 10000"]
    B -- "否" --> D["使用配置值"]
    C --> E["State.closed_clients 容量"]
    D --> E
    F["finalize_closed_client"] --> G["读取 last_activity/meta/auth/stats"]
    G --> H["复制当前订阅主题列表"]
    H --> I["push_closed_client：超出容量时 pop_front"]
    I --> J["clear_client_subs + 移除 clients"]
    K["connz_json"] --> L{"state"}
    L -- "open" --> M["只取 clients"]
    L -- "closed" --> N["只取 closed_clients"]
    L -- "any/all" --> O["合并 clients 与 closed_clients"]
    M --> P{"cid > 0?"}
    N --> P
    O --> Q{"cid > 0 且开放命中?"}
    Q -- "是" --> R["仅返回命中的开放连接"]
    Q -- "否" --> S["查找关闭连接"]
    P -- "是" --> T["limit=1，按显示 cid 反查内部 cid"]
    P -- "否" --> U["保留全部，按内部 cid 排序"]
    R --> V["计算 total，再 offset/limit 分页"]
    S --> V
    T --> V
    U --> V
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["ClientShared：cid/peer/start/last/meta"] --> B["ClosedClientRecord"]
    C["ClientCredentials + authorized_user"] --> B
    D["in_msgs/out_msgs/in_bytes/out_bytes"] --> B
    E["ClientRecord.sub_order + State.subs"] --> F["subscriptions_list 快照"]
    F --> B
    B --> G["State.closed_clients（VecDeque）"]
    G --> H["max_closed_clients 淘汰"]
    H --> I["connz_closed_entry"]
    A --> J["connz_open_entry"]
    I --> K["connections 数组：stop/reason/uptime/idle"]
    J --> L["connections 数组：无 stop/reason"]
    K --> M["/connz 响应"]
    L --> M
    N["/connz?cid="] --> O["减 5 得内部 cid"]
    O --> M
    M --> P["加 5 输出显示 cid"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats 客户端
    participant S as nats-server v2.15.4
    participant R as closedRingBuffer
    participant M as /connz
    C->>S: CONNECT（用户名/密码、name）
    S->>S: 认证；分配 cid
    C->>S: SUB / PUB / PING
    S-->>C: MSG / PONG
    C->>S: 关闭 TCP
    S->>S: closeConnection(reason) → saveClosedClient
    S->>R: append(closedClient)
    Note over R: 容量满时覆盖最旧记录
    M->>S: GET /connz?state=closed&subs=1&auth=1
    S->>R: closedClients()
    R-->>S: 最旧→最新快照
    S->>S: decodeState；按 ByCid 排序；过滤；分页
    S-->>M: total/limit/connections（含 stop、reason）
    M-->>M: 输出 400：Error decoding state for bogus
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats 客户端
    participant S as nats-rs
    participant Q as State.closed_clients
    participant M as /connz
    C->>S: CONNECT（用户名/密码、name）
    S->>S: register_client；认证失败或成功
    C->>S: SUB / PUB / PING
    S-->>C: MSG / PONG
    C->>S: 关闭 TCP
    S->>S: run_client_session 退出，确定 ClosedReason
    S->>S: finalize_closed_client：复制订阅、统计、meta、raw_auth_user
    S->>Q: push_closed_client（超过容量就 pop_front）
    S->>S: clear_client_subs + clients.remove
    M->>S: GET /connz?state=closed&subs=1&auth=1
    S->>Q: 遍历关闭记录（或 state=any 同时遍历 clients）
    S->>S: cid 显示偏移 5；ByCid 排序；过滤；分页
    S-->>M: total/limit/connections（open 无 stop/reason）
    M-->>M: 非法 state 返回 400 与上游相同错误文本
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成测试
  `closed_client_ring_and_connz_state_match_reference_nats_server`，使用官方
  async-nats 0.53 客户端连接候选与官方 nats-server v2.15.4 Windows 进程。
- 差分配置一：`max_closed_clients: 2` + users 认证。覆盖连接 1/2/3 后环形保留
  2/3，订阅与消息统计快照，`state=closed`、`state=any`、`state=all`、cid 过滤、
  未知 cid、分页、认证失败后的 `Authentication Failure` 与尝试用户名、非法
  state 的 HTTP 400 文本；共 8 个 normalized events。
- 差分配置二：`max_connections: 1`、`max_closed_clients: 1`。第一个客户端保持
  开放，第二个连接被拒绝，`/connz?state=closed` 保留
  `Maximum Connections Exceeded` 记录，共 1 个 normalized event。
- 合计新增 9 个 normalized events；候选与官方逐事件一致。`cid` 从 5 起、
  关闭后 `stop`/`reason`、`subscriptions_list` 与 `authorized_user` 均一致。
- **测试稳定性（v0.454.1）**：ring-2 由 async-nats 改为原始 TCP
  `closed_connz_raw_ring2`，显式 CONNECT/SUB/PUB/PING 后直接关闭、不发送
  UNSUB，避免 `Subscriber::drop` 先入队 UNSUB 导致的订阅快照竞态；事件内容与
  计数不变，定向连续运行通过；托管 CI `main` run 52368097728 与标签
  `v0.454.1` run 52368107145 均成功。
- **测试稳定性（v0.458.1）**：`closed_connz_raw_ring2` 在读取 `PONG` 后调用
  `shutdown()` 对写半部发送干净 FIN，并读取直到服务端关闭（EOF）后再 drop，
  避免 Windows 在仍有未读接收数据时 drop 产生 RST，导致关闭原因在
  `Read Error` 与 `Client Closed` 间抖动；生产代码、事件内容与计数不变，
  S65 定向官方差分连续 10 次通过；托管 CI `main` run 52400943877 与标签
  `v0.458.1` run 52400951992 均成功。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s458-runtime`，无 WSL/Kiri；结果：Rust
  **458 passed / 0 failed**，参考差分 **307 passed / 0 failed，852 normalized
  events**，65 场景 / 325 图。证据在
  `artifacts/verification/v0.430.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52188370577、标签 `v0.430.0` run
  52188379911 均 completed successfully；本机 release 构建 `nats-rs 0.430.0`
  （4,204,544 字节）。

## 7. 边界

- 关闭原因映射当前覆盖：`Client Closed`、`Authentication Timeout`、
  `Authentication Failure`、`TLS Handshake Failure`、`Write Error`、
  `Read Error`、`Stale Connection`、`Protocol Violation`、
  `Bad Client Protocol Version`、`Maximum Connections Exceeded`、
  `Maximum Message Payload Exceeded`、`Maximum Control Line Exceeded`、
  `No Responders Requires Headers`、`Server Shutdown`。未覆盖 slow consumer
  pending/write deadline、认证过期/撤销、JWT/operator、route/gateway 等其他
  上游 `ClosedState` 来源。
- WebSocket 在 HTTP Upgrade/TLS 完成前失败、以及 WebSocket 路径的 TLS 握手失败，
  当前不会生成关闭记录；TCP TLS 握手失败、pin 失败、早期 INFO 写失败和
  `max_connections` 拒绝会生成。
- S65 时 `/connz` 的 `pending_bytes` 固定为 0（S68 补齐），`rtt` 未实现
  （S72 补齐）；TLS peer 字段后续由 S73 补齐；其余 `name_tag`、`account`、`jwt`、
  `subs=detail`、`sort`、`user`/`acc`/`mqtt_client`/`filter_subject` 过滤仍未实现；`/connz` 默认
  `ByCid` 排序已对齐。
- 关闭记录只保存在内存，不跨重启持久化；没有 `accountDisconnectEvent` 的
  `$SYS` 断连事件投影；`max_closed_clients` 静态生效，不支持动态 reload。
- 候选没有 system/account 内部客户端，cid 显示偏移 5 只对齐当前单机
  system/account 基线；集群、gateway、leaf、MQTT 等内部 cid 组成不同，未对齐。
- 其余 P0（官方 filestore、集群/复制、JWT/operator/多账户、完整协议/配置/
  热重载等）仍未完成；**1.0 未达到，多语言矩阵、集中重构、性能 A/B 后置门禁
  不启动**。
