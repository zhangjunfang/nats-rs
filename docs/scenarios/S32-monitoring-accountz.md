# S32 Monitoring `/accountz` 默认账户列表与未知账户错误

**范围**：在 S12/S29/S31 monitoring HTTP 基础上新增 `GET /accountz` 的默认账户列表场景：
- `GET /accountz`（及 `?include_unused=true`，单默认配置、无额外账户）：
  - HTTP 200、`application/json`；
  - JSON：`{server_id, now, system_account: "$SYS", accounts: ["$SYS", "$G"]}`；
  - 参考 `accounts` 来自内部账户 map 迭代，顺序不保证；差分/互操作将 `accounts` 按字典序排序后
    与 `["$G","$SYS"]` 比较，候选实际输出 `["$SYS","$G"]`；
  - `server_id`、`now` 为动态字段，归一化为 `<server_id>`/`<now>`；
  - `include_unused=true` 在当前仅默认账户（`$G` 与系统账户 `$SYS`）时与无查询结果相同；
- 未知账户错误：
  - `GET /accountz?acc=BAD` → HTTP **400**、`Content-Type: text/plain; charset=utf-8`，
    body 精确 `Account BAD does not exist`（无换行）；
  - 该错误在 nats-py 客户端连接/发布后仍保持一致；
- 有效账户详情（`?acc=$G` 或 `?acc=$SYS`）**本版未实现**：
  - 候选返回 HTTP **501**、text/plain `account detail is not supported`；
  - 参考返回 HTTP 200 的 `account_detail`（含 `account_name/update_time/expired/complete/
    jetstream_enabled/leafnode_connections/client_connections/subscriptions/imports/
    name_tag/sublist_stats` 等；`$SYS` 还有 exports/is_system、系统订阅计数与 cache 统计）；
    这是明确未对齐范围，不在差分/互操作中当作一致事件；
- 验证：
  - 差分 `monitoring_accountz.py` 3 个事件：`/accountz`、`/accountz?include_unused=true`、
    `/accountz?acc=BAD`；参考/候选相同（accounts 排序归一化）；
  - nats-py 互操作先连接并发布 `accountz.check`，再 HTTP 断言上述 3 个事件：
    列表 system_account `$SYS`、accounts 集合 `{$G,$SYS}`、server_id 非空、now 以 Z 结尾；
    未知账户 400 text/plain 精确文案；
  - Rust monitoring 测试：单客户端连接后的列表结构、未知账户错误、`$G/$SYS` 详情 501 文本。

**不包含 / 声明限制**：
- **有效账户详情未实现**：`?acc=$G`、`?acc=$SYS` 候选返回 501，而参考返回 200 的完整详情；
  不覆盖 imports/exports、update_time、sublist_stats、cache 统计、client/leaf/subscription 动态计数、
  JetStream enabled 状态等；
- `accounts` 列表顺序来自 Go map，不稳定；差分/互操作排序后比较，不比较原始顺序；
- `include_unused` 在只有默认账户的参考中无差异；不覆盖未使用账户/多账户/operator/JWT 账户；
- 不比较 pretty JSON 键顺序/缩进与 httpReqStats 数值；不覆盖 `?acc=` 空值/重复参数/URL 编码差异；
- 仍缺 `/subsz`、`/jsz`、非空 `/routez` 等监控细节、HTTP auth/HTTPS、file/Raft/集群、MQTT、
  WebSocket、nkey/JWT/operator、多账户、完整配置/热重载等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["单节点默认账户：$SYS 系统账户 + $G 默认客户端账户"] --> B["GET /accountz → 200 {server_id,now,system_account:'$SYS',accounts:{$G,$SYS}}"]
    B --> C["GET /accountz?include_unused=true → 当前默认账户无额外项，同列表"]
    B --> D["GET /accountz?acc=BAD → 400 text/plain 'Account BAD does not exist'"]
    B --> E["GET /accountz?acc=$G / $SYS → 参考 200 完整详情；候选 501 account detail is not supported（未实现）"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    R(["monitor_connection GET /accountz?query"]) --> CNT["count_http_request('/accountz')"]
    CNT --> ACC{"query.acc 非空?"}
    ACC -- "否" --> LIST["JSON: server_id, now, system_account=$SYS, accounts=['$SYS','$G']；200"]
    ACC -- "是" --> KNOWN{"acc == '$G' 或 '$SYS'?"}
    KNOWN -- "否" --> ERR["400 text/plain: Account <acc> does not exist"]
    KNOWN -- "是" --> NI["501 text/plain: account detail is not supported（候选未实现详情）"]
    LIST --> OUT["write_http_response(200/400/501, text or JSON)"]
    ERR --> OUT
    NI --> OUT
```

## 3. 数据流程图

```mermaid
flowchart LR
    CFG["ServerShared.server_id；SystemTime::now → format_rfc3339"] --> LIST["accountz 列表数据 {server_id, now, system_account:'$SYS', accounts:['$SYS','$G']}"]
    Q["raw_query → parse_query"] --> ACC["query.acc"]
    ACC --> VAL["account != '$G' && != '$SYS' → 'Account <acc> does not exist'"]
    ACC --> MODEL["known account → 501 'account detail is not supported'（候选）"]
    LIST --> RESP["HTTP 200 application/json"]
    VAL --> ERR["HTTP 400 text/plain; charset=utf-8"]
    MODEL --> NI["HTTP 501 text/plain"]
    REF["参考已知账户：状态/订阅/导入导出/sublist 统计详情"] -. "未实现" .-> MODEL
```

口径/差异：

- 默认账户列表（单账户配置）候选固定 `accounts:["$SYS","$G"]`；参考 map 迭代可能为任意顺序，
  差分/互操作按集合（排序）比较；集合内容 `{$G,$SYS}`、`system_account:"$SYS"` 与动态字段语义一致；
- `now` 用 `format_rfc3339(SystemTime::now())`；`server_id` 用本候选 server_id；
- 未知 acc 错误是 **text/plain** 400 而非 JSON，且该错误在参考中发生于账户读取前；
- 有效 acc 详情是已知的**未对齐差异**（候选 501 vs 参考 200），不得将其计为一致；
- `include_unused` 当前被忽略；仅默认 `$G`/`$SYS` 账户存在，参考结果与无查询相同；
- 候选 `/accountz` 请求计入 httpReqStats；不比较计数。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端/HTTP 脚本
    participant S as nats-server monitoring
    participant A as Accounts registry
    C->>S: nats-py CONNECT + PUB accountz.check
    S-->>C: PONG/PubAck
    C->>S: GET /accountz
    S->>A: 遍历账户 map（含 $SYS 与 $G）
    S-->>C: 200 {server_id,now,system_account:"$SYS",accounts:[$G,$SYS]（顺序不保证）}
    C->>S: GET /accountz?include_unused=true
    S-->>C: 200 同上（单默认账户无额外项）
    C->>S: GET /accountz?acc=BAD
    S->>A: 查找 BAD 失败
    S-->>C: 400 text/plain Account BAD does not exist
    C->>S: GET /accountz?acc=$G（参考详情，候选未覆盖）
    S-->>C: 200 account_detail（imports/sublist_stats/订阅计数等）
```

上游依据：`server/monitor.go` 的 `HandleAccountz`/`accountz` 响应（默认列表字段、system_account、
accounts map 扫描、未知账户 text/plain 错误、`acc` 详情结构 AccountDetail/AccountStat/
sublist stats/imports/exports）；`server/accounts.go` 默认 `$SYS`/`$G` 账户。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py/HTTP 客户端
    participant S as monitor_connection
    participant SH as ServerShared
    C->>S: GET /accountz（或 ?include_unused=true）
    S->>SH: count_http_request("/accountz")；读取 server_id；now=format_rfc3339(now)
    S-->>C: 200 application/json {server_id,now,system_account:"$SYS",accounts:["$SYS","$G"]}
    C->>S: GET /accountz?acc=BAD
    S->>S: acc 非空且非 $G/$SYS → message "Account BAD does not exist"
    S-->>C: 400 text/plain; charset=utf-8 精确 message（无换行）
    C->>S: GET /accountz?acc=$G 或 $SYS
    S-->>C: 501 text/plain account detail is not supported（本版未实现详情）
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| 默认列表字段/值（system_account $SYS、accounts 含 $G/$SYS） | `HandleAccountz` 默认路径读取账户 map | `monitor_connection` `/accountz` 默认分支：server_id/now/system_account/accounts 固定；pretty JSON 200 | `tests/monitoring.rs` 5 个测试；`monitoring_accountz.py` 3 事件；`nats_py_monitoring_accountz.py` 3 检查 |
| accounts 顺序不稳定 → 集合归一化 | Go map 迭代，顺序不保证 | 候选固定 ["$SYS","$G"]；比较时排序 | 差分 `payload["accounts"]=sorted`；互操作 normalized sorted；Rust 集合 contains 断言 |
| include_unused=true 单默认账户无额外项 | 同默认列表 | 忽略 include_unused，输出同列表 | Rust 两路径；差分/互操作 `/accountz?include_unused=true` |
| acc=BAD →400 text/plain 精确文案 | 账户不存在 text 错误 | `query.acc` 非 $G/$SYS → `Account {account} does not exist`，write_http_response text | Rust/差分/互操作 `?acc=BAD` 400/CT/body |
| 有效 acc 详情（$G/$SYS）| 200 account_detail 完整统计/imports/exports | **未实现**：501 text `account detail is not supported` | Rust 仅断言候选 501（不计为对齐）；差分/互操作不查询有效详情，文档声明差异 |
| 动态字段 server_id/now | 随机/当前 | 同语义；归一化比较 | 差分 normalize；互操作断言非空/Z 结尾；Rust 断言 |
| 既有健康/其它监控不回归 | S12/S29/S31 | healthz/varz/connz/routez/gatewayz/leafz 分支未改 | Rust monitoring 4+新增1；clean-test 既有 monitoring 差分 |

**差分结果**：`tests/differential/monitoring_accountz.py` 共 **3 个归一化事件**：
`/accountz`、`/accountz?include_unused=true`（JSON、accounts 排序、server_id/now 占位）、
`/accountz?acc=BAD`（400 text/plain `Account BAD does not exist`）；参考/候选一致。
**有效账户详情未在差分中**（候选 501 vs 参考 200）。

**互操作**：`nats_py_monitoring_accountz.py` 在参考与候选均通过：nats-py 连接并发布后，
`/accountz` 与 `?include_unused=true` 的归一化列表、`?acc=BAD` 的 400 文本均一致。
参考 `?acc=$G/$SYS` 的详情候选未实现。
*** End Patch
