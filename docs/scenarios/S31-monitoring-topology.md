# S31 单节点空拓扑监控：`/routez`、`/gatewayz`、`/leafz`

**范围**：在 S12/S29 monitoring HTTP 基础上新增三个上游端点的单节点空拓扑响应：
- `GET /routez`（含 `?subs=1`、`?route=1` 等查询在空拓扑下无额外字段）→ HTTP 200、
  `application/json`、pretty JSON：
  - `server_id`：本服务器 ID（非空，动态）；
  - `server_name`：配置的服务器名（`-n`/`server_name`）；
  - `now`：当前时间 RFC3339（带 Z，动态）；
  - `num_routes: 0`；
  - `routes: []`（JSON 数组，非 null）；
- `GET /gatewayz`（含 `?accs=1`）→ HTTP 200、`application/json`、pretty JSON：
  - `server_id`、`now`；
  - `outbound_gateways: {}`；
  - `inbound_gateways: {}`；
  - **没有** `server_name` 字段（与参考一致）；
- `GET /leafz`（含 `?subs=1`）→ HTTP 200、`application/json`、pretty JSON：
  - `server_id`、`now`；
  - `leafnodes: 0`；
  - `leafs: []`（JSON 数组，非 null）；
  - **没有** `server_name` 字段（与参考一致）；
- 端点 HTTP 请求计数：候选为 `/routez`、`/gatewayz`、`/leafz` 分别增加 `httpReqStats` 计数
  （不纳入响应差分；与既有 `/healthz`、`/varz`、`/connz` 并存）；
- 验证：
  - 差分 `monitoring_topology.py` 对参考/候选各请求 7 个路径：
    `/routez`、`/routez?subs=1`、`/routez?route=1`、`/gatewayz`、`/gatewayz?accs=1`、
    `/leafz`、`/leafz?subs=1`；将 `server_id`/`now` 归一化为 `<server_id>`/`<now>` 后
    比较状态码、Content-Type、JSON 字典，共 **7 个事件一致**；
  - nats-py 2.17 互操作先连接并发布 `topology.check`，再 HTTP 获取三个端点，断言：
    - 200、application/json；
    - `server_id` 非空字符串、`now` 以 Z 结尾；
    - `/routez` 投影 `{server_name: interop-topology, num_routes:0, routes:[], server_id:<id>, now:<now>}`；
    - `/gatewayz` 投影 `{outbound_gateways:{}, inbound_gateways:{}, server_id:<id>, now:<now>}`；
    - `/leafz` 投影 `{leafnodes:0, leafs:[], server_id:<id>, now:<now>}`；
    参考/候选均通过（3 个检查）。

**不包含 / 声明限制**：
- 只实现**单节点、无 routes/gateway/leaf 连接**时的空拓扑骨架与查询无效果；
  不支持实际 route/gateway/leaf 拓扑、连接统计、订阅列表、账户列表、TLS/慢消费者字段等；
- `?subs=1`、`?route=1`、`?accs=1` 在当前空拓扑下与无查询结果相同（参考亦然）；候选忽略查询；
  对非空拓扑或未知查询参数的错误行为未验证；
- `server_id` 与 `now` 为动态字段：差分/互操作归一化比较，不要求候选与参考同一 ID/时间；
- 只比较 JSON 语义字段，不比较 pretty 缩进/键顺序；不校验 `httpReqStats` 数值（varz 未测这些键）；
- 仍不实现 routes/gateway/leafnode 业务；仍缺 `/subsz`、`/jsz`、`/accountz`、`/routez` 非空细节、
  HTTPS/HTTP auth、file/Raft/集群、MQTT/WebSocket、nkey/JWT/operator、多账户等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["单节点 nats-server/nats-rs，-m HTTP监控端口，-n server-name"] --> B["GET /routez → 200 {server_id,server_name,now,num_routes:0,routes:[]}"]
    A --> C["GET /gatewayz → 200 {server_id,now,outbound_gateways:{},inbound_gateways:{}}"]
    A --> D["GET /leafz → 200 {server_id,now,leafnodes:0,leafs:[]}"]
    B --> E["?subs=1 / ?route=1 空拓扑无额外字段"]
    C --> F["?accs=1 空拓扑无额外字段"]
    D --> G["?subs=1 空拓扑无额外字段"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    R(["monitor_connection HTTP GET path?query"]) --> MATCH{"path"}
    MATCH -- "/routez" --> RZ["count_http_request('/routez')；JSON: server_id, server_name, now, num_routes=0, routes=[]；200 application/json"]
    MATCH -- "/gatewayz" --> GZ["count_http_request('/gatewayz')；JSON: server_id, now, outbound_gateways={}, inbound_gateways={}；200"]
    MATCH -- "/leafz" --> LZ["count_http_request('/leafz')；JSON: server_id, now, leafnodes=0, leafs=[]；200"]
    MATCH -- "其它" --> OTHER["既有 /healthz /varz /connz 或 404"]
    RZ --> OUT["serde_json::to_vec_pretty + write_http_response(json=true)"]
    GZ --> OUT
    LZ --> OUT
```

## 3. 数据流程图

```mermaid
flowchart LR
    CFG["ServerShared: server_id, server_name, start_wall"] --> ROUTEZ["routez 数据 {server_id, server_name, now, num_routes:0, routes:[]}"]
    NOW["SystemTime::now → format_rfc3339"] --> ROUTEZ
    NOW --> GATEWAYZ["gatewayz 数据 {server_id, now, outbound_gateways:{}, inbound_gateways:{}}"]
    NOW --> LEAFZ["leafz 数据 {server_id, now, leafnodes:0, leafs:[]}"]
    CFG --> GATEWAYZ
    CFG --> LEAFZ
    ROUTEZ --> RESP["HTTP 200 application/json pretty bytes"]
    GATEWAYZ --> RESP
    LEAFZ --> RESP
```

口径/差异：

- `/routez` 独有 `server_name`、`num_routes`、`routes`；
  `/gatewayz` 只有 outbound/inbound 两个空对象；
  `/leafz` 独有 `leafnodes` 数字与 `leafs` 空数组；
- 空集合类型：`routes`/`leafs` 为 `[]`，gatewayz 的两个 map 为 `{}`；
- 不返回 `connections`/`routes` 条目/leaf 条目，也不生成 `server_name` 到 gatewayz/leafz；
- 动态字段 `server_id`/`now` 归一化；`server_name` 通过双方 `-n topology-diff`/`-n interop-topology`
  设定后直接比较；
- 候选与参考的 JSON 键顺序与空白由 serde_json pretty 与 Go json.MarshalIndent 各自决定，
  差分按解析后的对象比较。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端/HTTP 脚本
    participant S as nats-server monitoring
    participant M as Monitor/Server
    C->>S: CONNECT（nats-py）+ PUB topology.check
    S-->>C: PONG/PubAck（正常连接）
    C->>S: GET /routez?subs=1 HTTP/1.1
    S->>M: 读取 server_id/server_name；now=time.Now
    S-->>C: 200 application/json {server_id,server_name,now,num_routes:0,routes:[]}（subs 空无额外字段）
    C->>S: GET /gatewayz?accs=1
    S-->>C: 200 {server_id,now,outbound_gateways:{},inbound_gateways:{}}
    C->>S: GET /leafz?subs=1
    S-->>C: 200 {server_id,now,leafnodes:0,leafs:[]}
```

上游依据：`server/monitor.go` 的 `HandleRoutez`/`HandleGatewayz`/`HandleLeafz` 与
`Routez`/`Gatewayz`/`Leafz` 响应结构（空 routes/leafs slice 非 nil → []；gateway maps 初始化空 map）；
`server/monitor.go` 路由 `http.ServeMux` 注册。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py/HTTP 客户端
    participant S as monitor_connection
    participant SH as ServerShared/Info
    C->>S: GET /routez（或 ?subs=1 / ?route=1）
    S->>SH: count_http_request("/routez")；读取 shared.server_id/server_name
    S->>S: format_rfc3339(SystemTime::now())；构造 {num_routes:0,routes:[]}
    S-->>C: 200 application/json pretty
    C->>S: GET /gatewayz（或 ?accs=1）
    S->>SH: count_http_request("/gatewayz")；读取 server_id
    S-->>C: 200 {server_id,now,outbound_gateways:{},inbound_gateways:{}}
    C->>S: GET /leafz（或 ?subs=1）
    S->>SH: count_http_request("/leafz")；读取 server_id
    S-->>C: 200 {server_id,now,leafnodes:0,leafs:[]}
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| /routez 空拓扑骨架（server_id/server_name/now/num_routes0/routes[]） | `HandleRoutez`/Routez 响应 | `monitor_connection` `/routez`：shared.server_id/server_name、format_rfc3339(now)、0、[]；pretty JSON；count_http_request | `tests/monitoring.rs` 4 个测试；`monitoring_topology.py` 7 事件；`nats_py_monitoring_topology.py` |
| /gatewayz 空拓扑骨架（两个空 map，无 server_name） | `HandleGatewayz`/Gatewayz 响应 | `/gatewayz` 四字段 JSON；outbound_gateways/inbound_gateways 空对象；不输出 server_name | Rust 断言对象仅4键/无 server_name；差分网关两路径；互操作 skeleton |
| /leafz 空拓扑骨架（leafnodes0/leafs[]，无 server_name） | `HandleLeafz`/Leafz 响应 | `/leafz` 四字段 JSON；leafnodes0、leafs[]；不输出 server_name | Rust 断言对象4键/无 server_name；差分 leaf 两路径；互操作 skeleton |
| 空拓扑下查询参数 subs/route/accs 不增加字段 | 对应 handler 查询仅在非空结构填充 | 路由只看 path，不解析这些 query；输出固定骨架 | Rust 每端点带查询断言；差分 7 路径包含 subs/route/accs |
| 动态字段归一化/server_name 比较 | server_id 随机、now 当前；server_name 配置 | 同语义；差分将 server_id/now→占位符；`-n` 同名 | 差分 transcript 统一占位；互操作断言 .server_id 非空、now 以 Z；server_name=interop-topology |
| 既有健康/监控端点不回归 | S12/S29 | `/healthz` `/varz` `/connz` 分支未改；只新增 match 分支 | 既有 Rust monitoring 3+新增1；clean-test 既有 monitoring/healthz 差分 |

**差分结果**：`tests/differential/monitoring_topology.py` 共 **7 个归一化事件**：
`/routez`、`/routez?subs=1`、`/routez?route=1`、`/gatewayz`、`/gatewayz?accs=1`、
`/leafz`、`/leafz?subs=1`；全部与参考一致。

**互操作**：`nats_py_monitoring_topology.py` 在参考与候选均通过：nats-py 连接发布后，
HTTP `/routez`、`/gatewayz`、`/leafz` 均 200 application/json，动态字段非空/Z 结尾，
归一化骨架与上面一致。
*** End Patch
