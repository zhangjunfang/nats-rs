# S29 `/healthz` 查询参数校验与 JetStream 健康错误

**范围**：在 S12 的默认 `/healthz` 返回 `{"status":"ok"}` 基础上，补齐上游 HTTP
`HandleHealthz` 的查询解析/参数校验与错误 JSON（主要改变来自 monitor 健康检查路径）：
- 布尔查询参数按上游顺序解析：
  `js-enabled`（已弃用，仍接受）、`js-enabled-only`、`js-server-only`、`js-meta-only`、
  `leaf-remotes-connected`、`operators-valid`、`details`；
  - 接受 Go `strconv.ParseBool` 拼写：`1,t,T,TRUE,true,True` 与 `0,f,F,FALSE,false,False`；
  - 任一个值非法（例 `maybe`）→ HTTP **400**、`Content-Type: text/plain; charset=utf-8`，
    body 精确为
    `Error decoding boolean for '<key>': strconv.ParseBool: parsing "<value>": invalid syntax`
    （无换行；按上述键顺序遇到第一个非法值即返回）；
  - 合法时 `details=1/true` 等仅改变错误响应结构，健康时仍为 `{"status":"ok"}`；
- account/stream/consumer 映射校验（即使 JetStream 未开启也执行）：
  - `stream` 非空且 `account` 为空 → HTTP **400**、JSON：
    - details 关闭：`{"status":"error","error":"\"account\" must not be empty when checking stream health"}`；
    - details 开启：`{"status":"error","errors":[{"type":"BAD_REQUEST","error":"..."}]}`；
  - `consumer` 非空且 `stream` 为空 → HTTP **400**、JSON：
    - details 关闭：`{"status":"error","error":"\"stream\" must not be empty when checking consumer health"}`；
    - details 开启：同 BAD_REQUEST 结构，error 为上述 consumer/stream 文案；
- JetStream 开启（单服务器、单默认账户 `$G`）：
  - `account` 非空且不是 `$G`（例 `BAD`）→ HTTP **404**：
    - details 关闭：`{"status":"unavailable","error":"JetStream account \"BAD\" not found"}`；
    - details 开启：
      `{"status":"error","errors":[{"type":"ACCOUNT","account":"BAD","error":"JetStream account \"BAD\" not found"}]}`；
  - `account=$G` 且 `stream` 非空：上游单服务器 JS 健康检查会扫描磁盘 account/stream 目录；
    参考在**仅内存 stream** 场景（包括已创建的 ORD memory stream）仍返回 HTTP **404**：
    - details 关闭：`{"status":"unavailable","error":"JetStream stream \"<name>\" not found on account \"$G\""}`；
    - details 开启：
      `{"status":"error","errors":[{"type":"STREAM","account":"$G","stream":"<name>","error":"JetStream stream \"<name>\" not found on account \"$G\""}]}`；
  - `account=$G` 无 stream → HTTP **200** `{"status":"ok"}`；
  - `account` 为空（无 stream/consumer）→ HTTP **200** `{"status":"ok"}`；
- JetStream 关闭：布尔/关系校验通过后跳过 account/stream/consumer JS 检查；
  `account=$G&stream=missing`、`account=BAD` 等均返回 **200** `{"status":"ok"}`；
- 单服务器上 `js-enabled-only=true`、`js-server-only=true`、`js-meta-only=true`、
  `leaf-remotes-connected=true`、`operators-valid=true`、`details=true`、`js-enabled=1`
  在无额外配置时均返回 200 ok（无 leaf/operators 等检查目标）；
- nats-py 创建内存 stream ORD 后，HTTP `/healthz` 互操作验证上述 400/404/200 结构、
  text/plain 与 application/json 类型、错误文案与 details 结构（11 个检查），参考/候选均通过。

**不包含 / 声明限制**：
- 仅实现 `/healthz` 的查询解析、参数校验与单账户 `$G`/内存 stream 场景的错误投影；
- 不执行真实磁盘 account/stream 恢复扫描或 file store；候选只有内存 JetStream，因此所有
  `account=$G&stream=<name>` 均按参考“内存 stream 不在磁盘 → not found”返回 404；
  **不覆盖参考存在 file stream/consumer 时的健康扫描、consumer 缺失/离线检测、账户限制/
  离线 stream/consumer 检查**；
- `js-enabled` 的 deprecated 警告仅日志，不返回响应；不生成实际 warning 文本；
- 不覆盖 cluster/leafnode/operator/route 等真实健康检查（本机无这些拓扑；对应布尔开关仅接受）；
- 未验证所有 ParseBool 拼写/重复参数/URL 编码的完整差异；已测 1/true/maybe 等；
- 仍缺 `/subsz`、`/jsz`、`/routez` 等其它监控端点、HTTP 认证、file/Raft/集群等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["GET /healthz?js-enabled-only=maybe"] --> B["400 text/plain：Error decoding boolean for 'js-enabled-only': strconv.ParseBool: parsing \"maybe\": invalid syntax"]
    C["GET /healthz?stream=X"] --> D["400 JSON：\"account\" must not be empty when checking stream health"]
    E["GET /healthz?consumer=C&details=true"] --> F["400 JSON：errors[0].type=BAD_REQUEST，\"stream\" must not be empty..."]
    G["JetStream on；/healthz?account=BAD"] --> H["404：JetStream account \"BAD\" not found；details=true → type ACCOUNT"]
    I["JetStream on；/healthz?account=$G&stream=ORD（内存）"] --> J["404：JetStream stream \"ORD\" not found on account \"$G\"；details=true → type STREAM"]
    K["JetStream off；/healthz?account=BAD&stream=missing"] --> L["200 {\"status\":\"ok\"}"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    R(["HTTP GET /healthz?query"]) --> BOOL["按顺序取 7 个布尔键：js-enabled, js-enabled-only, js-server-only, js-meta-only, leaf-remotes-connected, operators-valid, details"]
    BOOL --> BOK{"值可被 Go ParseBool 解析?"}
    BOK -- "否" --> B400["400 text/plain 精确错误文案；立即返回"]
    BOK -- "是" --> REL{"stream非空 && account空?"}
    REL -- "是" --> E400A["400 JSON：account must not be empty when checking stream health（details→BAD_REQUEST）"]
    REL -- "否" --> REL2{"consumer非空 && stream空?"}
    REL2 -- "是" --> E400S["400 JSON：stream must not be empty when checking consumer health（details→BAD_REQUEST）"]
    REL2 -- "否" --> JS{"config.jetstream?"}
    JS -- "否" --> OK["200 {\"status\":\"ok\"}"]
    JS -- "是" --> ACC{"account非空 && account != '$G'?"}
    ACC -- "是" --> E404A["404 JSON：account not found（details→errors[type=ACCOUNT,account]）"]
    ACC -- "否" --> STR{"stream非空?"}
    STR -- "是" --> E404S["404 JSON：stream not found on account $G（details→errors[type=STREAM,account,stream]）"]
    STR -- "否" --> OK
```

## 3. 数据流程图

```mermaid
flowchart LR
    Q["HTTP path /healthz + raw_query"] --> PQ["parse_query：percent_decode + HashMap"]
    PQ --> BOOLS["布尔选项：js-enabled* / js-server-only / js-meta-only / leaf-remotes-connected / operators-valid / details → parse_go_bool"]
    PQ --> ARGS["account / stream / consumer 字符串"]
    BOOLS --> ERR["错误结构：details=false → {status,error}；details=true → {status,error,errors[{type,error,...}]}"]
    ARGS --> REL["关系校验（400 BAD_REQUEST）"]
    ARGS --> JSCFG["shared.config.jetstream + 默认账户 $G"]
    JSCFG --> JSERR["ACCOUNT / STREAM 404 错误投影"]
    REL --> OUT["(status,reason,JSON bytes) → write_http_response"]
    ERR --> OUT
    JSERR --> OUT
    OK["健康：{\"status\":\"ok\"}"] --> OUT
```

口径/差异：

- 非法布尔值是 **text/plain** 而不是 JSON；关系错误和 JS 错误是 **application/json**；
- details=false 的 JS 失败 status 为 `"unavailable"`，details=true 的 status 为 `"error"`，
  错误信息进入 `errors` 数组并带 type（BAD_REQUEST/ACCOUNT/STREAM）及 account/stream 字段；
- details 对成功响应无影响（仍 `{"status":"ok"}`）；
- JS 关闭时关系校验仍执行（stream 无 account/consumer 无 stream →400），但 account/stream
  健康查询直接 ok（不做 JS 扫描）；
- account 优先级高于 stream：`account=BAD&stream=x` 返回 ACCOUNT 404；
  `account=$G&stream=ORD` 返回 STREAM 404（内存 stream 不在磁盘，参考/候选一致）；
- 候选响应键顺序与参考 Go JSON 不同，但差分按 JSON 解析比较语义字段（文本 400 逐字节比较）；
- 参考请求统计 `httpReqStats["/healthz"]` 在参数校验前递增；候选也在入口计数（不作为响应字段比较）。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 客户端/脚本
    participant S as nats-server monitoring
    participant J as JetStream/存储
    U->>S: GET /healthz?js-enabled-only=maybe
    S-->>U: 400 text/plain Error decoding boolean for 'js-enabled-only': strconv.ParseBool: parsing "maybe": invalid syntax
    U->>S: GET /healthz?stream=X&details=true
    S-->>U: 400 application/json {"status":"error","errors":[{"type":"BAD_REQUEST","error":"\"account\" must not be empty..."}]}
    U->>S: GET /healthz?consumer=C&details=true
    S-->>U: 400 application/json BAD_REQUEST stream must not be empty...
    U->>S: GET /healthz?account=BAD&details=true（JetStream on）
    S-->>U: 404 {"status":"error","errors":[{"type":"ACCOUNT","account":"BAD","error":"JetStream account \"BAD\" not found"}]}
    U->>S: GET /healthz?account=$G&stream=ORD（ORD 为内存 stream）
    S->>J: 单服务器健康扫描 store_dir 下 account/stream 目录（内存 stream 不落盘）
    S-->>U: 404 {"status":"unavailable","error":"JetStream stream \"ORD\" not found on account \"$G\""}
    U->>S: GET /healthz?account=$G&stream=ORD&details=true
    S-->>U: 404 errors[type=STREAM,account=$G,stream=ORD]
    U->>S: GET /healthz?account=$G（无 stream）
    S-->>U: 200 {"status":"ok"}
    U->>S: GET /healthz?account=BAD（JetStream off）
    S-->>U: 200 {"status":"ok"}
```

上游依据：`server/monitor.go` 的 `HandleHealthz`（`decodeBool` 7 个布尔参数，顺序对应）、
`healthz`（account/stream 关系校验在 ready/leaf/operators 前，随后 `sopts.JetStream` 检查、
单服务器 store_dir 扫描、`HealthzError` type/account/stream 字段、`StatusCode` 映射）、
`server/events.go` `HealthzOptions/HealthStatus`。nats-py 用于在互操作中创建内存 stream ORD。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 客户端/脚本
    participant H as monitor_connection /healthz
    participant P as parse_go_bool/parse_query
    participant C as ServerShared/ServerConfig
    U->>H: GET /healthz?js-enabled-only=maybe
    H->>P: query 解析；按顺序 parse_go_bool
    P-->>H: None → 400 text/plain 文案
    H-->>U: 400 text/plain 原文
    U->>H: GET /healthz?stream=X&details=true
    H->>P: details=true；stream=X account空
    H->>H: 关系校验 → BAD_REQUEST errors JSON
    H-->>U: 400 application/json
    U->>H: GET /healthz?account=BAD&details=true
    H->>C: config.jetstream=true；account=BAD != $G
    H-->>U: 404 ACCOUNT errors JSON
    U->>H: GET /healthz?account=$G&stream=ORD&details=true
    H->>C: config.jetstream=true；account=$G 命中；内存 stream 无 file 扫描→STREAM not found
    H-->>U: 404 STREAM errors JSON
    U->>H: GET /healthz?account=$G
    H->>C: stream/consumer空；JS 检查跳过
    H-->>U: 200 {"status":"ok"}
    U->>H: GET /healthz?account=BAD（config.jetstream=false）
    H->>C: JS 关闭→跳过 account 检查
    H-->>U: 200 {"status":"ok"}
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| 7 个布尔参数按序解析；非法值 400 text/plain 精确文案 | `monitor.go` HandleHealthz `decodeBool`；Go `strconv.ParseBool` | `monitor_connection` `/healthz`：keys 数组顺序；`parse_go_bool` 接受 1/t/T/true/True/0/f/F/false/False；非法 `write_http_response` 400 text | `tests/monitoring.rs` 3 个测试；`monitoring_healthz.py`（36 事件）；`nats_py_monitoring_healthz.py` 11 检查 |
| stream 无 account / consumer 无 stream →400 JSON，details 改 errors | healthz 开头关系校验 | 同一分支构造 bad_request JSON（BAD_REQUEST） | Rust 断言两种 details；差分 nojs/js cases；HTTP interop |
| JS on：account≠$G →404 ACCOUNT（details/error 结构） | `healthz` 账户扫描/HealthzError ACCOUNT | `/healthz`：config.jetstream && account非空 && account != "$G" → 404 JSON | Rust/差分 nojs vs js；interop account=BAD |
| JS on：account=$G + stream（内存 ORD）→404 STREAM；details 结构 | 单服务器 store_dir 扫描；内存 stream 不落盘 | `/healthz`：config.jetstream && account=$G && stream非空 → 404 STREAM（不读取内存 state） | Rust/差分 stream=missing、ORD；interop 创建 ORD memory 后仍 404 |
| JS off：account/stream 校验通过后 200 ok（即使 BAD 账户/missing stream） | `sopts.JetStream` false 提前 return health ok | `/healthz`：config.jetstream false 跳过 ACCOUNT/STREAM 分支 | Rust? config.jetstream true only; 差分 nojs 16 cases 覆盖 |
| 健康默认/合法 flags →200 {"status":"ok"} | HealthStatus status ok | 无 failure → json status ok | Rust/差分/interop default、details=1、js-enabled=1、js-server-only=1、account=$G |
| 既有 `/healthz`/`/varz`/`/connz` 回归 | S12 | 保持不变；`/healthz` 默认路径仍同；`/varz` `/connz` 未改 | 既有 monitoring 测试 + S12 clean-test 差分 |

**差分结果**：`tests/differential/monitoring_healthz.py` 共 **36 个归一化事件**（no-js 16 + js 20）：
默认/合法布尔、非法 `js-enabled-only=maybe`/`details=maybe`、stream/consumer 缺失关系（含 details）、
account `$G`/BAD、stream missing/ORD（内存）404（含 details）、consumer 参数组合与健康 account；
JSON 按字典比较、text/plain 逐字符比较，全部与参考一致。

**互操作**：`nats_py_monitoring_healthz.py` 在参考与候选均通过 11 个 HTTP 检查：
默认 200；非法布尔 text/plain 400 原文；stream/consumer BAD_REQUEST；account BAD 404（两种详情）；
内存 stream ORD 404（两种详情）；missing+consumer 404；account=$G 200 ok。
*** End Patch
