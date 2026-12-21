# S38 `/jsz`：JetStream 关闭投影与查询校验子集

**范围**：补齐 nats-server v2.15.4 `GET /jsz` 在 **JetStream 关闭、单节点、明文 HTTP** 下的 disabled `JSInfo` 投影、查询参数解码顺序与错误路径。上游来源：`server/monitor.go` `HandleJsz`/`Jsz`、`JSInfo`、`JetStreamStats`/`JetStreamAPIStats`/`JetStreamConfig`；`jetstream.go` 的零值统计结构；`errors.go` 的 `errSkipZreq` 文案。

## 已对齐行为

- 路由 `/jsz`；每次请求首先 `http_req_stats["/jsz"]++`（包括随后 400/501），与 `HandleJsz` 一致。
- 查询参数按 `HandleJsz` **固定解码顺序**：
  1. `accounts`、`streams`、`consumers`、`direct-consumers`、`config`（布尔）；
  2. `offset`、`limit`（整数）；
  3. `leader-only`（布尔）；
  4. `raft`、`stream-leader-only`（布尔）。
  多个参数同时非法时仅返回顺序最靠前的错误；例如 `accounts=maybe&offset=maybe` 报 `accounts`，`raft=maybe&stream-leader-only=maybe` 报 `raft`。
- 布尔解码与 Go `decodeBool` 一致：缺省或空串为 false；接受 `1/t/T/TRUE/true/True` 与 `0/f/F/FALSE/false/False`；否则 400 `Error decoding boolean for '<key>': strconv.ParseBool: parsing "<value>": invalid syntax`。
- 整数解码与 Go `decodeInt`/`strconv.Atoi` 一致：缺省或空串为 0；非数字 400 `Error decoding int for '<key>': strconv.Atoi: parsing "<value>": invalid syntax`；溢出 400 相同前缀且原因 `value out of range`。JS off 的 `/jsz` 不使用 offset/limit，但非法值仍先报错。
- `leader-only=1/true`：JetStream 关闭时进入 `Jsz` 的 `if opts.LeaderOnly { return nil, fmt.Errorf("%w: not leader", errSkipZreq) }` 分支，返回 **400** `text/plain; charset=utf-8`，正文 `filtered response: not leader`。`leader-only=0/false/空` 不触发。
- JetStream 关闭时的 200 JSON 精确投影（`server_id`/`now` 动态归一化）：

```json
{
  "server_id": "<id>",
  "now": "<RFC3339>",
  "memory": 0, "storage": 0, "reserved_memory": 0, "reserved_storage": 0,
  "accounts": 0, "ha_assets": 0,
  "api": {"total": 0, "errors": 0, "level": 0},
  "disabled": true,
  "config": {"max_memory": 0, "max_storage": 0},
  "streams": 0, "consumers": 0, "messages": 0, "bytes": 0, "total": 0
}
```

字段口径对应 Go 结构：

- 嵌入 `JetStreamStats` 的非 omitempty 字段 `memory/storage/reserved_memory/reserved_storage/accounts/ha_assets/api` 均输出零值；`JetStreamAPIStats{Total:0,Errors:0,Level:0}` 嵌套输出；
- `ID→server_id`、`Now→now`（RFC3339Nano 动态归一化）；
- `Disabled:true` 输出 `"disabled":true`；`Config` 是结构体，`omitempty` 不省略整个 config，但零值子字段 `store_dir/sync_interval/strict` 按各自 omitempty 省略，保留非 omitempty 的 `max_memory:0,max_storage:0`；
- `Limits` 是指针零值省略；`streams_leader/consumers_leader/meta_cluster/account_details` omitempty 省略；`streams/consumers/messages/bytes/total` 均输出 0；
- 合法查询参数对 disabled 投影没有影响：`accounts/streams/consumers/direct-consumers/config/raft/stream-leader-only=1`、`offset/limit` 任意值、`leader-only=false`、`acc=$G/$SYS/NOPE` 都返回同一 disabled JSON（仅 server_id/now 变化）。

## 验证

- Rust 总 **96 通过，0 失败**（库单元 32 + core15 + governance8 + authorization6 + TLS3 + monitoring **13** + JetStream19）；新增：
  - `jsz_disabled_projection_query_validation_and_error_order`：8 个合法路径投影完整相等（含全 flags、空值、acc、truthy 变体、leader-only=false），15 个 400 错误（10 类 bool/int/overflow、2 个顺序、leader-only 1/true、JS off filtered 文案），`varz.http_req_stats["/jsz"]==23`；
  - `jsz_enabled_is_explicitly_unsupported_after_query_validation`：JS on `/jsz` 与带 flags 返回 501 `jetstream /jsz is not supported`；非法 accounts/limit 仍先 400；leader-only=1 在 JS on 也返回 501（参数合法后被未实现范围拦截）；
- 差分 `tests/differential/monitoring_jsz.py`：**25 个归一化事件一致**：10 个合法 disabled 事件（默认/all-flags/空值/acc-g/acc-unknown/acc-sys/leader-false/truthy 变体/offset-and-limit/config-and-direct）+15 个错误事件（accounts/streams/consumers/direct-consumers/config/offset/limit/leader-only/raft/stream-leader-only maybe、limit overflow、两个顺序、leader-only 1/true）；`server_id/now` 归一化，完整 JSON 精确比较，错误比较状态/Content-Type/原文；
- HTTP interop `tests/interop/monitoring_jsz.py`：对参考与候选分别断言 **25 个检查**（10 个完整 disabled JSON 相等、15 个 400 原文与类型），均 PASS；
- 额外探测（不入库）JS on `/jsz`：返回动态 machine limits（max_memory/max_storage/store_dir）、`limits.default_max_consumers`、`api.level:5`、`accounts:1`、`total:1`、`acc=$G`/`accounts=1` 时额外 `account_details`，以及不同 acc 的过滤规则；据此划定未实现边界；
- clean-test 从 61 步扩为 **63 步**；S38 差分日志 `88-monitoring-jsz-differential.log`，interop 候选/参考日志 `89/90-interop-monitoring-jsz-*.log`；证据目录 `artifacts/verification/v0.33.0/`；版本检查 **38 场景/190 图**。

## 不包含 / 明确未对齐（不计为一致）

- `/jsz` 只在 **JetStream 关闭**时对齐；JetStream 开启时所有参数合法的请求返回 **501** `jetstream /jsz is not supported`（参考 200 完整动态 JSInfo），参数非法仍先按解码顺序 400；
- JS on 的 machine-specific `config.max_memory/max_storage/store_dir/sync_interval/strict`、`limits`、`api.level/total/errors`、`accounts/account_details`、`streams/consumers/messages/bytes`、`meta_cluster` 等未实现；
- JS on 的 `leader-only` 集群过滤、`raft`/`stream-leader-only` 输出、`acc`/`accounts`/`offset`/`limit` 实际分页/筛选、`streams`/`consumers`/`direct-consumers`/`config` 详情展开均未实现；无集群、无 Raft meta；
- 仍缺 `$SYS` 动态详情、`/subsz` 活动后 aggregate/`$SYS` 与 `$SYS` 详情、`$accountz` JS on、`/jsz` JS on、非空 topology、HTTP auth/HTTPS、file/Raft/集群、MQTT/WebSocket、nkey/JWT/operator、多账户、完整配置/热重载等（见 `docs/verification.md`）。

## 1. 业务流程图

```mermaid
flowchart LR
    A["监控脚本 GET /jsz?..."] --> B["http_req_stats[/jsz]++"]
    B --> C{"按固定顺序解码参数"}
    C -- "布尔/整数非法或溢出" --> E400["400 text/plain Go 精确文案；不解码后续参数"]
    C -- "全部合法且 JS off" --> L{"leader-only=true?"}
    L -- "是" --> F400["400 text/plain filtered response: not leader"]
    L -- "否" --> J200["200 application/json：disabled:true 的零值 JSInfo（stats/config/streams/...全0）"]
    C -- "全部合法且 JS on" --> U501["501 jetstream /jsz is not supported（参考 200 动态详情，未对齐）"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    S(["GET /jsz"]) --> CNT["count_http_request('/jsz')"]
    CNT --> B1["decodeBool accounts"]
    B1 --> B2["decodeBool streams"]
    B2 --> B3["decodeBool consumers"]
    B3 --> B4["decodeBool direct-consumers"]
    B4 --> B5["decodeBool config"]
    B5 --> I1["decodeInt offset"]
    I1 --> I2["decodeInt limit"]
    I2 --> B6["decodeBool leader-only"]
    B6 --> B7["decodeBool raft"]
    B7 --> B8["decodeBool stream-leader-only"]
    B1 -. "任一非法→Err" .-> E400["400 text/plain；保留首个错误"]
    B2 -.-> E400
    B3 -.-> E400
    B4 -.-> E400
    B5 -.-> E400
    I1 -.-> E400
    I2 -.-> E400
    B6 -.-> E400
    B7 -.-> E400
    B8 -.-> E400
    B8 --> JS{"config.jetstream?"}
    JS -- "true" --> U501["501 jetstream /jsz is not supported"]
    JS -- "false" --> LO{"leader_only?"}
    LO -- "true" --> F400["400 filtered response: not leader"]
    LO -- "false" --> DIS["构造 JSInfo{ID,Now,Disabled:true} 与零值 stats/config"]
    DIS --> OUT["pretty JSON 200，字段省略规则按 Go omitempty"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    Q["HTTP query map（parse_query/percent_decode）"] --> D["按顺序 decode_query_bool×8 / decode_query_i64×2"]
    D -- "first Err" --> T400["纯文本 Error decoding boolean/int for ...；/jsz 计数已增加"]
    D -- "Ok（值在 JS off 未被使用）" --> G{"shared.config.jetstream"}
    G -- "true" --> T501["纯文本 jetstream /jsz is not supported"]
    G -- "false" --> L{"leader_only"}
    L -- "true" --> F["纯文本 filtered response: not leader"]
    L -- "false" --> OBJ["零值 JSInfo：server_id,now + JetStreamStats零值(api嵌套) + disabled:true + config{max_memory0,max_storage0} + counters0"]
    OBJ --> JSON["200 application/json pretty"]
```

**口径**：

- `api` 三层字段必须存在 `total/errors/level` 均为 0；JS off 的零值 `JetStreamAPIStats.Level=0`（JS on 时参考为 5）。
- `config` 不作为整体省略，只有 `omitempty` 子字段 `store_dir/sync_interval/strict` 因零值省略；`limits/meta_cluster/account_details/streams_leader/consumers_leader` 全部省略。
- `acc`、`offset`、`limit`、`streams` 等合法参数在 JS off 下不改变输出，也不做额外校验（acc 原样忽略）；但整数语法仍校验。
- 所有错误响应 Content-Type 为 `text/plain; charset=utf-8`，无 JSON 包装；200 为 `application/json`。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 监控脚本
    participant H as HandleJsz (monitor.go)
    participant J as Jsz
    participant Q as decodeBool/decodeInt
    U->>H: GET /jsz?accounts=1&offset=-2&leader-only=0&raft=1
    H->>H: httpReqStats["/jsz"]++
    loop 固定顺序
        H->>Q: decodeBool accounts,streams,consumers,direct-consumers,config；decodeInt offset,limit；decodeBool leader-only,raft,stream-leader-only
        Q-->>H: 空值→false/0；合法值原样返回
    end
    H->>J: Jsz(&JSzOptions{...})
    J->>J: getJetStream()==nil → opts.LeaderOnly? 否 → jsi.Disabled=true
    J-->>H: &JSInfo{ID,Now,Disabled:true, 零值 JetStreamStats/Config}
    H->>H: json.MarshalIndent(jsi,"","  ")
    H-->>U: 200 application/json：memory/storage/.../api全部0, config{max_memory0,max_storage0}, streams/consumers/messages/bytes/total 0, disabled true
    U->>H: GET /jsz?leader-only=1（JS off）
    H->>H: httpReqStats++；全部参数合法
    H->>J: Jsz(opts.LeaderOnly=true)
    J-->>H: error(errSkipZreq:"not leader") → fmt.Errorf("%w: not leader") = "filtered response: not leader"
    H-->>U: 400 text/plain filtered response: not leader
    U->>H: GET /jsz?accounts=maybe&offset=maybe
    H->>Q: decodeBool(accounts) → ParseBool error
    Q-->>H: error
    H-->>U: 400 text/plain Error decoding boolean for 'accounts': ...（不解析 offset）
    U->>H: GET /jsz?raft=maybe&stream-leader-only=maybe
    H-->>U: 400 Error decoding boolean for 'raft': ...（顺序先于 stream-leader-only）
    U->>H: GET /jsz?acc=$G&streams=1（JS on，参考）
    H->>J: Jsz(opts.Streams=true)
    J-->>H: 200 JSInfo：Limits/Config(机器相关)/Accounts/API level5/Streams.../AccountDetails 等
    H-->>U: 200 动态 JSON（本候选 JS on 返回 501，未对齐）
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 监控脚本
    participant M as monitor_connection /jsz 分支
    participant S as jsz_json
    participant D as decode_query_bool / decode_query_i64
    U->>M: GET /jsz?...
    M->>M: count_http_request(shared,"/jsz")
    M->>S: jsz_json(shared,&query)
    S->>D: accounts,streams,consumers,direct-consumers,config (bool, in order)
    S->>D: offset,limit (i64, empty→0, overflow→value out of range)
    S->>D: leader-only (bool)
    S->>D: raft,stream-leader-only (bool)
    alt decoder returns Err
        S-->>M: Err((400, Go message))
        M-->>U: 400 Bad Request text/plain; charset=utf-8
    else all valid && shared.config.jetstream
        S-->>M: Err((501,"jetstream /jsz is not supported"))
        M-->>U: 501 Not Implemented text/plain
    else all valid && !jetstream && leader_only
        S-->>M: Err((400,"filtered response: not leader"))
        M-->>U: 400 Bad Request text/plain
    else disabled projection
        S->>S: serde_json::json!{server_id, now, memory..ha_assets=0, api{0,0,0}, disabled:true, config{0,0}, streams/consumers/messages/bytes/total=0}
        S-->>M: Ok(Value)
        M->>M: serde_json::to_vec_pretty
        M-->>U: 200 OK application/json
    end
    U->>M: GET /varz
    M-->>U: http_req_stats["/jsz"] 包含此前所有成功/失败请求计数
    Note over M,S: JS on 时参考 200 动态详情；候选明确 501。参数校验仍先于 501。
```

## 6. 追踪与验证

| 规则 | nats-server v2.15.4 | nats-rs | 测试 / 证据 |
|---|---|---|---|
| 请求计数先于参数解码 | `HandleJsz` 首先 `httpReqStats[JszPath]++` | `/jsz` 分支先 `count_http_request("/jsz")` | Rust `varz.http_req_stats["/jsz"]==23`（含 15 个失败）；varz |
| 参数解码顺序 | accounts,streams,consumers,direct-consumers,config,offset,limit,leader-only,raft,stream-leader-only | `jsz_json` 同顺序调用 `decode_query_bool`/`decode_query_i64`；`?` 立即返回 | 差分/Rust `order-accounts-before-offset`、`order-raft-before-stream-leader`；25 事件 |
| bool/int 空值/非法/溢出 | `decodeBool`/`decodeInt` Go 精确文本 | 共用 helper：空值 false/0；溢出 value out of range；`Error decoding boolean/int for` | 差分 10 类 maybe + overflow；interop 原文；Rust 断言 |
| JetStream 关闭 enabled 判断与 disabled JSInfo | `Jsz`：`js==nil` → 若 LeaderOnly 报错；否则 `jsi.Disabled=true`，返回零值 struct 经 json Marshal | `jsz_json`：JS on→501；leader_only true→400；否则返回 `disabled:true` 固定零值对象 | Rust 8 个合法路径完整相等；差分 10 合法事件；interop 10 完整对象 |
| Go omitempty / 嵌套零值字段 | 嵌入 JetStreamStats 非 omitempty；Config 结构体整体不省略；Limits/可选字段省略 | `json!` 完整 17 个 keys，config 仅 max_memory/max_storage，api 三字段，无 limits | 差分/互操作完整 JSON 精确比较（不是子集断言） |
| leader-only JS off | `errSkipZreq` wrap →400 `filtered response: not leader` | leader_only 在 jetstream off 检查后返回 Err400 同文案 | Rust 两种 true 形式；差分 `leader-only-one/true`；interop |
| JS on 未实现路径 | 200 动态 JSInfo（limits/config/API level/accounts/details/streams...） | 参数校验后 501 `jetstream /jsz is not supported` | Rust `jsz_enabled_is_explicitly_unsupported_after_query_validation`（合法路径/leader-only 501；非法参数仍400）；文档明确未对齐 |
| 请求统计/回归 | S12 varz；S37 `/subsz`；S38 `/jsz` 独立端点 | 新 `/jsz` 分支不影响 `/subsz`、`/accountz`、`/connz` 等 | Rust 96 通过；clean-test 63 步全回归 |

**差分结果**：`tests/differential/monitoring_jsz.py` 与参考 **25 个归一化事件一致**（10 合法 disabled 投影 + 15 错误/leader-only）。

**HTTP interop**：`tests/interop/monitoring_jsz.py` 参考/候选各通过 **25 个断言检查**；完整 disabled JSON、Content-Type、400 原文均通过。
