# S12 HTTP 健康检查与连接监控

**范围**：`-m/--http_port` 与配置 `http_port`/`monitor_port`（0 关闭，-1 随机端口）；
独立 HTTP 监听上的 `GET /healthz`、`/varz`（声明字段子集）、`/connz`（默认连接列表、
`subs=1|true|false`、`offset`、`limit`、`cid`）；应用层健康状态、服务器/客户端计数、
订阅列表、JSON 响应头 `Content-Type: application/json` 与
`Access-Control-Allow-Origin: *`。HTTP 不启用 TLS（HTTPSPort）、不实现其它端点。

**不包含**：`/subsz`、`/routez`、`/gatewayz`、`/leafz`、`/accountz`、`/accstatz`、`/jsz`、
`/stacksz`、`/ipqueuesz`、根监控页面；`/connz` 的 `auth`/`user`/`acc`/`state`/`sort`/`subs=detail`
等过滤；`/varz` 的 cluster/gateway/leaf/mqtt/websocket/jetstream 子对象、Go/运行时/磁盘统计；
HTTPS 监控、HTTP 认证和热重载。

## 1. 业务流程图

```mermaid
flowchart LR
    A["运维配置 -m HTTP 端口"] --> B["启动客户端监听与独立 HTTP 监听"]
    B --> C["GET /healthz"]
    B --> D["GET /varz"]
    B --> E["GET /connz"]
    C --> F["返回 200 application/json {status:ok}"]
    D --> G["服务端配置、连接/消息计数、订阅数、请求计数"]
    E --> H["当前客户端列表：cid/IP/计数/名称/订阅"]
    G --> I["运维读取 JSON，构建监控面板"]
    H --> I
    F --> I
    I --> J["未知路径返回 404 / 非 GET 返回 405"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    S(["RunningServer::start"]) --> P{"config.http_port"}
    P -- "0" --> N["不创建 HTTP 监听"]
    P -- "-1" --> R["绑定同 host 的临时端口"]
    P -- "1..65535" --> B["绑定指定端口"]
    R --> M["monitor_addr 记录实际端口"]
    B --> M
    M --> L["monitor_loop：accept 并并发处理连接"]
    L --> Q{"method / path"}
    Q -- "非 GET" --> M405["405"]
    Q -- "/healthz" --> C["http_req_stats[healthz]++；{status:ok}"]
    Q -- "/varz" --> V["http_req_stats[varz]++；采样 State 计数"]
    Q -- "/connz" --> Z["解析 query；超时/编码错误 → 400"]
    Z --> Z2["按 cid 排序；过滤 cid；offset/limit 分页"]
    Z2 --> Z3["按记录构造 ConnInfo；subs 时附订阅列表"]
    Q -- "其它" --> N404["404 page not found"]
    C --> O["JSON + Content-Type + CORS + Connection: close"]
    V --> O
    Z3 --> O
```

服务端默认值修正：普通非 operator 服务器的 `max_connect_line` 默认等于
`max_control_line`（4096），而不是 65536；`/varz` 暴露该值。

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph LIVE["ClientShared / State"]
        CC["每条连接：peer、start、last_in、名称/lang/version"]
        ST["原子计数：in/out msgs/bytes"]
        GS["State：连接数、累计连接、活动订阅、订阅顺序"]
        HT["http_req_stats: endpoint → 次数"]
    end
    CONN["NATS CONNECT/SUB/PUB/MSG"] --> ST
    CONN --> GS
    CC --> VS["/varz 采样"]
    ST --> VS
    GS --> VS
    HT --> VS
    GS --> CS["/connz 快照（排序/分页）"]
    CC --> CS
    VS --> J["serde_json Value → pretty JSON"]
    CS --> J
    J --> HTTP["HTTP/1.1 响应：状态行 + Content-Length + 空行 + JSON"]
```

计数口径：`in_msgs/in_bytes` 在 PUB/HPUB 载荷读完后、权限校验前累加；HPUB 字节数包含
header+payload。`out_msgs/out_bytes` 每成功向一个客户端订阅投递一帧累加，字节数为
header+payload（不包含协议控制行）。`/connz` 的 `pending_bytes` 当前恒为 0。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant O as 运维
    participant H as net/http Monitor
    participant S as Server
    participant T as Stats counters
    O->>H: GET /healthz
    H->>S: healthz()（无 JS/leaf/operator 依赖时为 ok）
    S-->>H: 200 {"status":"ok"}，Content-Type application/json
    O->>H: GET /varz
    H->>S: RLock + createVarz / updateVarzRuntimeFields
    S->>T: 读取 connections/in/out/subscriptions/http_req_stats
    T-->>H: JSON（omitempty 字段省略）
    O->>H: GET /connz?subs=1&offset=&limit=
    H->>S: Connz(opts)
    S->>S: 选择 open clients；cid 过滤；排序；分页
    S-->>H: Connz{total,offset,limit,connections[]}
    H-->>O: 200 pretty JSON (2 空格缩进)
```

上游依据：`server/monitor.go` 的 `HandleHealthz`、`HandleVarz`、`Varz`、`createVarz`、
`HandleConnz`、`Connz`、`handleResponse`；`server/server.go` 的 `StartMonitoring`；
`server/opts.go` 的 `HTTPPort`、`http_port` 配置、CLI `-m/--http_port`；
`server/client.go` 的 in/out 统计与 `server/opts.go:setBaselineOptions` 的
`max_connect_line=4096` 默认值。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant O as 运维
    participant M as monitor_loop / monitor_connection
    participant S as ServerShared + Mutex<State>
    participant C as ClientShared atomics
    O->>M: TCP connect + GET /varz HTTP/1.1
    M->>M: 读取直到 CRLFCRLF；解析 method/path/query
    M->>S: count_http_request("/varz")；lock state
    S->>C: 读取每条客户端统计（仅在 /connz 遍历）
    S-->>M: 构造 Value（声明字段）
    M-->>O: 200 application/json + CORS + Content-Length
    O->>M: GET /connz?subs=1&offset=0&limit=1
    M->>S: 解析 subs/offset/limit/cid
    S-->>M: cid 排序、过滤、分页、ConnInfo 列表
    M-->>O: 200 pretty JSON
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| HTTP 端口 0 关闭/-1 随机/正数指定 | `StartMonitoring` / `startMonitoring` | `RunningServer::start` + `monitor_loop` | Rust `varz_reports_optional_auth_flag_and_http_is_disabled_by_default`、`health_varz_and_connz_track_live_server_and_client_statistics`；差分 `monitoring.py` |
| healthz 状态/头/JSON | `HandleHealthz` / `handleResponse` | `monitor_connection` `/healthz`、`write_http_response` | 差分 `http-healthz`；Rust 断言 |
| varz 配置与运行计数 | `createVarz`、`updateVarzRuntimeFields`、`updateVarzConfigReloadableFields` | `varz_json` + `ServerStats` + `ClientShared` 原子计数 | 差分 `http-varz-before-connz`、`http-varz-after-connz`（声明字段） |
| connz 列表/排序/分页/订阅 | `HandleConnz`、`Connz`、`newSubsList` | `connz_json` + `State.clients/sub_order` | 差分 `http-connz`、`http-connz-subs-pagination`；Rust 断言 |
| 订阅顺序、消息计数、名称/lang/version | `newSubsList` 按 client.subs 顺序；`ClientOpts` 保存 | `ClientRecord.sub_order`；`ClientMeta` 保存 CONNECT 字符串 | 差分与 Rust 断言 `["foo.*","bar"]`、计数 3/1 |
| `http_req_stats` | `s.httpReqStats[Path]++` | `ServerShared.http_req_stats` | 差分前后两次 `/varz`；Rust 断言 `{"/healthz":1,"/varz":2,"/connz":2}` |
| 未知端点 | `http.NotFound` | 404 `404 page not found\n` | Rust 断言；差分不比较错误文本 |

**声明差异**：`/varz.subscriptions`、`/connz` 中上游存在的内部 `$G/$SYS` 系统账户服务和
Go 运行时/cluster/gateway 等字段不属于本子集；差分只比较上表声明的字段。
`/varz` 的 `server_id/port/http_port/start/now/uptime/mem/cores/gomaxprocs/cpu/config_load_time`
是动态值，双方归一化为 `<dynamic>`。`/connz` 的 `cid`、客户端本地端口、时间与 uptime/idle
同样归一化；`rtt` 字段未实现并从投影中排除。
