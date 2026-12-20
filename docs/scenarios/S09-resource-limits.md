# S09 资源上限：最大连接数与每连接最大订阅数

**范围**：顶层配置 `max_connections`/`max_conn` 与 `max_subscriptions`/`max_subs`：
连接上限拒绝与关连释放名额；每连接订阅上限、错误文案、UNSUB 与自动退订释放名额；
最大订阅检查先于重复 SID 检查。**不包含** `max_payload` 以外的慢消费者/ `max_pending`、
账户级最大连接/订阅、`max_sub_tokens`、队列权重上限、每连接统计或监控端点。

## 1. 业务流程图

```mermaid
flowchart LR
    A["新客户端建立 TCP"] --> B["服务器发送初始 INFO"]
    B --> C{"已有连接数 >= max_connections?"}
    C -- "是" --> D["-ERR 'maximum connections exceeded' 并关闭"]
    C -- "否" --> E["登记连接，允许 CONNECT/SUB/PUB"]
    E --> F["客户端发送新 SID 的 SUB"]
    F --> G{"该连接有效 SID 数 >= max_subscriptions?"}
    G -- "是" --> H["-ERR 'maximum subscriptions exceeded'；连接保持"]
    G -- "否" --> I["登记订阅并回 +OK（若 verbose）"]
    I --> J["UNSUB 或达到自动退订上限"]
    J --> K["释放一个订阅名额，可再 SUB"]
    E --> L["连接断开"]
    L --> M["清理订阅并减少活跃连接数，名额释放"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A(["accept 新 TCP"]) --> B["分配 client_id；构造 ClientShared"]
    B --> C{"limit = max_connections"}
    C -- "limit < 0" --> REJ
    C -- "limit > 0 且 len(clients) >= limit" --> REJ["发 INFO 后 send_error('maximum connections exceeded')；关闭；不登记"]
    C -- "否则" --> REG["state.clients.insert；启动读写循环"]
    REG --> U(["收到 SUB sid"]) --> SL{"max_subscriptions 存在且 len(record.sids) >= limit?"}
    SL -- "是" --> E1["send_error('maximum subscriptions exceeded')；连接继续"]
    SL -- "否" --> DUP{"sid 已存在?"}
    DUP -- "是" --> OK["若 verbose：+OK；不新增兴趣"]
    DUP -- "否" --> VAL{"主题过滤器合法?"}
    VAL -- "否" --> E2["-ERR 'Invalid Subject'；连接继续"]
    VAL -- "是" --> INS["insert + subs + sids"]
    INS --> OK2["若 verbose：+OK"]
    INS --> FREE["UNSUB/自动退订/断连：remove_sub 从 sids 删除"]
    FREE --> SL
```

重要边界：

- `max_connections` 的拒绝发生在**发送初始 INFO 之后、加入 `clients` 之前**；被拒绝的 TCP 客户端仍会先看到 INFO，再看到错误并 EOF。
- 配置中 `max_connections: 0` 被上游解析为 `-1`，表示**拒绝所有**新连接；未配置时默认 65536。
- `max_subscriptions: 0` 表示无限制（内部转换为 `NoLimit`）；`max_subscriptions: 2` 限制的是该连接的有效 SID 数量。
- 达到订阅上限时，上游在检查重复 SID **之前**返回 `maximum subscriptions exceeded`；因此重复 SID 也得到该错误，而不是静默成功。
- 退订未知 SID 仍回 `+OK`（verbose）；不会改变名额。
- 自动退订先投递最后一条，再移除订阅并释放名额。

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph CFG["配置标量子集"]
        MC["max_connections: 2"]
        MS["max_subscriptions: 2"]
        PI["ping_interval; ping_max"]
        MP["max_payload; max_control_line; max_connect_line"]
        HOST["host; port; server_name"]
    end
    MC --> CCOUNT["State.clients.len()"]
    CCOUNT --> ACCEPT{"连接门禁"}
    ACCEPT -- "通过" --> CLIENT["ClientRecord { shared, sids: HashMap }"]
    MS --> SLIM["sids.len()"]
    CLIENT --> SLIM
    SLIM --> SUBGATE{"订阅门禁"}
    SUB["SUB 行"] --> SUBGATE
    SUBGATE -- "通过" --> TRIE["State.sublist + subs + sids"]
    UNSUB["UNSUB/自动退订/断连"] --> REMOVE["State.remove_sub"] --> SLIM
```

v0.2.0 支持的配置文件顶层键（块和未列出的键明确报错）：

| 键 | 语义 |
|---|---|
| `host` / `net` | 绑定 IP |
| `port` | -1 → 随机端口；0 → 默认 4222；1..65535 → 固定端口 |
| `server_name` | INFO 名称 |
| `max_payload` | 最大载荷字节 |
| `max_control_line` / `max_connect_line` | 最大控制行/CONNECT 行参数长度 |
| `max_connections` / `max_conn` | 最大连接数；0 → -1（全部拒绝） |
| `max_subscriptions` / `max_subs` | 每连接最大订阅数；0 → 无限制 |
| `ping_interval` | 引号内整数单位 Go duration 子集；未加引号整数按秒 |
| `ping_max` | 最大 outstanding PING 数；0 → 2 |

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C1 as 客户端 1
    participant C3 as 客户端 3
    participant S as nats-server
    participant ST as Server.clients / client.subs

    C1->>S: TCP connect（limit=2，已用=0）
    S-->>C1: INFO
    S->>ST: clients[cid]=c1
    C3->>S: TCP connect（已用=2）
    S-->>C3: INFO
    S->>S: createClientEx 检查 opts.MaxConn > 0 && len(clients) >= MaxConn
    S-->>C3: -ERR 'maximum connections exceeded'
    S->>S: closeConnection(MaxConnectionsExceeded)
    C1->>S: SUB one a；SUB two b（max_subs=2）
    S->>ST: Insert，subs[sid]=...
    C1->>S: SUB three c
    S->>S: processSubEx：subsAtLimit() == true
    S-->>C1: -ERR 'maximum subscriptions exceeded'
    C1->>S: UNSUB a
    S->>ST: delete subs["a"]；Remove
    C1->>S: SUB three c
    S->>ST: Insert 成功
```

源码位置：

- [`server/server.go` L4080-L4084](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L4080-L4084)：`maxSubs` 初始化（0 → -1）。
- [`server/server.go` L4170-L4210](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L4170-L4210)：先 enqueue INFO，再检查 MaxConn。
- [`server/client.go` L2638-L2653](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L2638-L2653)：`maxConnExceeded`、`maxSubsExceeded`。
- [`server/client.go` L3153-L3238](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L3153-L3238)：`processSubEx` 中先 `subsAtLimit` 再 duplicate/Insert。
- [`server/client.go` L940-L943](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L940-L943)：`subsAtLimit`。
- [`server/opts.go` L1439-L1450](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L1439-L1450)：配置键解析。
- [`server/opts.go` L6245-L6253](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6245-L6253)：0 值归一化。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant T as client_task
    participant S as Mutex<State>
    participant W as write_loop

    C->>T: TCP connect
    T->>S: lock；分配 cid；检查 max_connections 与 clients.len
    alt 超过或拒绝所有
        T->>W: INFO（带 client_id）
        T->>W: send_error("maximum connections exceeded")
        T->>T: drop client；等待 writer 排空；EOF
    else 有余量
        T->>S: clients.insert(cid, ClientRecord)
        T->>W: INFO
        C->>T: SUB three c
        T->>S: lock；检查 max_subscriptions 与 record.sids.len
        alt 达到上限
            T->>W: send_error("maximum subscriptions exceeded")
        else 未达到
            T->>S: duplicate → subject → sublist.insert → subs/sids
            T->>W: +OK（若 verbose）
        end
        C->>T: UNSUB a / 发布达到 max
        T->>S: remove_sub；sids.remove；名额释放
    end
```

## 6. 上游到 Rust 的对应与验证

| 规则 | nats-server | nats-rs | 验证 |
|---|---|---|---|
| INFO 后检查连接上限 | `createClientEx` L4170-L4210 | `client_task` 的 `rejected` 路径 | 差分 S09 connection：13 事件，含 INFO/ERR/EOF、关闭后新连接成功 |
| 连接上限错误与关闭 | `maxConnExceeded` | `send_error("maximum connections exceeded")` | Rust `max_connections_rejects_after_info_and_slot_is_released_on_close` |
| 每连接订阅计数与错误 | `maxSubsExceeded`、`subsAtLimit` | `at_limit` + `record.sids.len()` | Rust `max_subscriptions_precedes_duplicate_sid_and_unsub_frees_slots` |
| 上限先于重复 SID | `processSubEx` 检查顺序 | `at_limit` 检查在 `duplicate` 前 | 同一 Rust 测试；差分 S09 subscription 24 事件 |
| UNSUB 释放名额 | `processUnsub` → `unsubscribe` | `State::remove_sub` | 同一测试与差分 |
| 达到 max 自动退订释放名额 | `deliverMsg` defer unsubscribe | `deliver` 后 `remove_sub` | 同一测试与差分 |
| 配置键与 0 值归一化 | `opts.go` | `ServerConfig::apply_config_text` | 单元 `config_file_subset_parses_upstream_scalar_names`、`zero_values_follow_upstream_normalization` |

**未在当前范围**：`max_pending` 与慢消费者、账户级限制、每账户连接数、订阅主题 token 上限、
服务器内部保留订阅、连接关闭竞态下监控统计中的累计总数细节、权限拒绝、
配置文件块/数组/变量/包含/重载。`max_connections` 的默认 65536 已配置，但 v0.2.0 不实现
`/varz` 等监控上报。
