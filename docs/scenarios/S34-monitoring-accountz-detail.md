# S34 `/accountz?acc=$G`：默认账户详情基础（空闲 / 已订阅未发布）

**范围**：在 S32 `/accountz` 默认列表与未知账户错误基础上，补齐 **JetStream 关闭、默认单账户 `$G`** 的详情字段基础。S34 重点覆盖空闲无客户端与“客户端已连接并 SUB、尚未 PUB”的状态；**发布后的动态 `sublist_stats` 与缓存规则由 S36 扩展并对齐**（[S36](S36-monitoring-accountz-dynamic-sublist.md)）。

> **版本演进说明**：本页（含五张图）描述 S34/S36 的 **JetStream 关闭**路径。自 v0.35.0 起 JetStream 开启的 `$G` 动态详情（seed5/imports5/普通应用主题）与 `$SYS` 原始基线已由 [S40](S40-monitoring-accountz-jetstream.md) 扩展；下文涉及“JS on→501”的描述仅适用于 S34/S36 当时（JS off 路径不变），JS on 当前边界以 S40 为准。

- 当前分支条件：`account == "$G"` 且 `!config.jetstream`。不再要求无客户端连接或无发布；S34 文档描述空闲/未发布时与参考一致的字段投影，S36 负责发布后的动态值。
- `GET /accountz?acc=$G`（及 `?acc=$G&include_unused=true`）→ 200 `application/json`：
  - 顶层 `{server_id, now, system_account:"$SYS", account_detail:{...}}`；
  - `account_name:"$G"`、`update_time`（候选为 `start_wall` RFC3339，动态归一化）；
  - `expired:false`、`complete:true`、`jetstream_enabled:false`；
  - `leafnode_connections:0`；`client_connections = state.clients.len()`（空闲 0、一个订阅客户端 1）；
  - `subscriptions` 与 `sublist_stats.num_subscriptions` = 默认 4 条服务导入 + 当前客户端订阅数（空闲 4、`SUB foo` 后 5）；
  - `imports` 四条默认 system service imports：
    - `$SYS.REQ.ACCOUNT.$G.STATZ` → `$SYS.REQ.ACCOUNT.PING.STATZ`（share:false）
    - `$SYS.REQ.USER.$G.INFO` → `$SYS.REQ.USER.INFO`（share:true）
    - `$SYS.REQ.ACCOUNT.$G.CONNZ` → `$SYS.REQ.ACCOUNT.PING.CONNZ`（share:false）
    - `$SYS.REQ.ACCOUNT.$G.CONNZ` → `$SYS.REQ.SERVER.PING.CONNZ`（share:false）
    每条含 `subject/account:"$SYS"/to/local_subject/type:"service"/invalid:false/share/tracking:false`；参考 imports 顺序不保证（Go map 遍历），差分/互操作按 `(to,subject)` 排序；
  - `name_tag:"$G"`；
  - `sublist_stats` 是真实 sublist 统计（S36）：空闲为 `num_subscriptions4,num_cache0,num_inserts4,num_removes0,num_matches0,cache_hit_rate0,max_fanout0,avg_fanout0`；一个 `SUB foo` 且尚未 PUB 时为 `5/0/5/0/0/0/0/0`；发布后的值见 S36；
- 验证：
  - 差分 `monitoring_accountz_detail.py` 总计 **22 个归一化事件**（S34–S36 共用）：S34 自身包括空闲 `$G` 两条和 subscribed-before-publish `$G` 两条；S36 另有 8 个动态状态 × 2 条；S35 另有空闲 `$SYS` 两条；
  - HTTP 互操作 `monitoring_accountz_detail.py` 总计 **13 个检查**：S34 空闲 `$G` 两条 + subscribed-before-publish 1 条，其余为 `$SYS` 与 S36；
  - Rust monitoring **17 个测试**（总 101，含1 Rust external reference differential；含 S37 `/subsz`2、S38 `/jsz`2、S40 accountz JS-on、S41 subsz JS-on、S42 jsz dynamic与S44 redelivery测试）：`accountz_idle_default_account_detail_subset`、`accountz_g_detail_counts_subscribed_client_before_any_publish`、`accountz_g_detail_tracks_publish_l1_cache_hits_and_removals` 等；
  - server_id/now/update_time 归一化，imports 按 (to,subject) 排序后比较完整 JSON；参考/候选一致。

**不包含 / 声明限制**：
- S34/S36 自身只对齐 **JetStream 关闭**路径；JetStream 开启的 `$G` 由 S40 扩展为普通应用主题动态（API 活动后仍501）、`$SYS` JS on 原始基线58订阅/5 exports也见 S40；活动后 `$SYS` 动态仍501未对齐；
- `$G` 的四条 imports 为默认配置固定投影；不实现真实 `$SYS` 服务、imports/exports 动态、系统账户统计动态或 `jetstream_enabled:true` 详情；
- `update_time` 动态归一化；imports 原始顺序不比较；不比较 pretty 缩进/键顺序与 `httpReqStats`；不覆盖多账户/operator/JWT；
- `/subsz` 已由 S37 对齐 JS-off 的 `$G` 统计/详情与原始基线子集；活动后 aggregate/`$SYS` 动态与 `$SYS` 详情等仍缺。`/jsz` 仅由 S38 对齐 JetStream 关闭的 disabled 投影，JS on 动态详情仍缺。仍缺非空 topology、HTTP auth/HTTPS、file/Raft/集群、MQTT、WebSocket、nkey/JWT/operator、完整配置/热重载等（见验证文档）。

## 1. 业务流程图

```mermaid
flowchart LR
    A["单节点 JS off，默认账户 $G"] --> B["客户端状态：空闲 / 已连接 / 已 SUB 未 PUB / 已 PUB（S36）"]
    B --> C["GET /accountz?acc=$G 或 include_unused=true"]
    C --> D["200 account_detail：account_name $G、expired false、complete true、jetstream_enabled false"]
    D --> E["client_connections=当前连接数；subscriptions 与 sublist_stats 随客户端订阅动态"]
    D --> F["imports 四条默认 system service；leafnode_connections 0；name_tag $G"]
    F --> G["S34：空闲与未发布字段/计数；S36：发布后 matches/cache/fanout 等动态值"]
    H["JetStream 开启"] --> I["候选 501 account detail is not supported（未对齐）"]
    J["acc=$SYS"] --> K["仅空闲 JS off 固定投影；有客户端/JS on 仍 501（S35）"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    R(["GET /accountz?acc=<name>"]) --> KNOWN{"acc 为 $G 或 $SYS?"}
    KNOWN -- "否" --> E400["400 text/plain: Account <name> does not exist"]
    KNOWN -- "是" --> G1{"acc==$G 且 !config.jetstream?"}
    G1 -- "是" --> DETAIL["加锁取 clients.len() 与 sublist.stats()；构造 account_detail 固定字段/imports 四条/动态统计"]
    DETAIL --> OUT["200 OK application/json pretty"]
    G1 -- "否（$G 且 JS on）" --> E501["501 text/plain: account detail is not supported"]
    G1 -- "否（acc=$SYS）" --> G2{"!config.jetstream 且 clients.is_empty()?"}
    G2 -- "是" --> SYS["构造空闲 $SYS 固定投影（S35）"] --> OUT
    G2 -- "否" --> E501
```

## 3. 数据流程图

```mermaid
flowchart LR
    CFG["ServerShared：server_id,start_wall；config.jetstream=false"] --> GATE["account==$G && !config.jetstream"]
    STATE["State：clients、subs、sublist"] --> GATE
    GATE --> NOW["now=SystemTime::now；update_time=start_wall"]
    GATE --> CNT["client_connections=clients.len()；sublist.stats(): count/inserts/removals/matches/cache/hits/fanout"]
    GATE --> CONST["固定字段：account_name $G、expired false、complete true、jetstream_enabled false、leafnode_connections 0、name_tag $G"]
    GATE --> IMP["imports 四条（subject/account:$SYS/to/local_subject/type service/invalid false/share/tracking）"]
    CNT --> JSON["{server_id,now,system_account:$SYS,account_detail:{...}}"]
    CONST --> JSON
    IMP --> JSON
    NOW --> JSON
```

口径/差异：

- `account_detail` 在 JS-off `$G` 路径输出；未知 acc 走 400；`$SYS` 仅空闲 JS-off 输出固定投影，其它情况 501；
- imports 在参考中顺序不稳定（Go map），候选固定顺序；测试排序 imports；
- `update_time` 候选为服务器启动 wall time，参考为账户更新/启动时间；不比较实际值；
- `now`/`server_id` 动态归一化；整数值/浮点 JSON 形态与 Go 最短表示一致（S36 `json_number_like_go`）。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 脚本
    participant C as 原始 TCP 客户端
    participant S as nats-server monitoring/accounts
    U->>S: GET /accountz?acc=$G（JS off，无客户端）
    S->>S: 查找 $G account；accountInfo：numLocalConnections/sl.Count/sl.Stats/imports4
    S-->>U: 200 {server_id,now,system_account:$SYS,account_detail:{account_name:$G,client_connections:0,subscriptions:4,imports:[4],sublist_stats:{4,0,4,0,0,0,0,0}}}
    C->>S: CONNECT；SUB foo 1；PING
    S->>S: processSubEx → acc.sl.Insert(foo)：count5 inserts5 genid++
    S-->>C: PONG
    U->>S: GET /accountz?acc=$G&include_unused=true
    S->>S: accountInfo：client_connections=1、subscriptions=sl.Count=5、sl.Stats matches0/cache0
    S-->>U: 200 account_detail.client_connections1/subscriptions5/sublist_stats{5,0,5,0,0,0,0,0}
    U->>S: GET /accountz?acc=$SYS（有客户端）
    S-->>U: 200 真实动态 $SYS 详情（本候选未实现 → 501）
```

上游依据：`server/monitor.go` `HandleAccountz`/`AccountInfo`/`ExtImport`/`sublist_stats` 映射；`server/accounts.go` 默认 `$G` 四条系统服务 imports；`server/client.go` `processSubEx`；`server/sublist.go` `Insert`/`Count`/`Stats`。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 脚本
    participant M as monitor_connection /accountz
    participant SH as ServerShared
    participant ST as State
    participant SL as Sublist
    U->>M: GET /accountz?acc=$G（JS off）
    M->>SH: 检查 account==$G；
    M->>ST: lock_state；clients.len()、sublist.stats()
    ST->>SL: stats()（空闲 count4/inserts4/cache0/matches0）
    SL-->>M: SublistStats
    M->>M: 构造固定 account_detail/imports 四条 + 动态统计/连接数；serde_json pretty
    M-->>U: 200 application/json
    participant C as 原始 TCP 客户端
    C->>ST: CONNECT；SUB foo 1；PING
    ST->>SL: insert(1,"foo",None) → count5 inserts5 refresh cache(empty) genid++
    ST-->>C: PONG
    U->>M: GET /accountz?acc=$G&include_unused=true
    M->>ST: lock_state；clients.len()=1
    ST->>SL: stats() → count5 inserts5 matches0 cache0
    SL-->>M: SublistStats 5/0/5/0/0/0/0/0
    M-->>U: 200 account_detail.client_connections1、subscriptions5
    U->>M: GET /accountz?acc=$G（已 PUB，S36）
    M->>ST: stats() 含 matches/cache/fanout → 200 动态详情（见 S36 时序）
    U->>M: GET /accountz?acc=$SYS（有客户端）
    M-->>U: 501 account detail is not supported（未对齐）
```

## 6. 追踪与验证

| 规则 | nats-server v2.15.4 | nats-rs | 测试 |
|---|---|---|---|
| JS-off `$G` 详情 200 与字段集合 | `HandleAccountz` → `accountInfo`/AccountInfo → AccountDetail | `/accountz`：`account==$G && !jetstream` → JSON 200 | `tests/monitoring.rs` 14 个测试；差分 22 事件（S34 空闲/未发布 `$G` 各两条）；HTTP interop 13 检查 |
| imports 四条及字段 | `$G` 默认 imports 四条（STATZ/INFO/CONNZ×2） | 固定四个对象：subject/account/to/local_subject/type service/invalid/share/tracking | Rust 断言 4 条目的地/字段；差分/互操作排序 imports 后比较完整对象 |
| client_connections/subscriptions 动态 | `numLocalConnections()` / `sl.Count()` | `clients.len()` / `sublist.stats().num_subscriptions`（=4+客户端订阅） | Rust 空闲0/4、订阅未发布1/5；差分同；HTTP interop |
| sublist_stats 初始/订阅未发布值与发布后扩展 | `sl.Stats()`：空闲4/0/4/0/0/0/0/0；一个 SUB 后5/0/5/0/0/0/0/0；发布后动态见 S36 | `State::new` 预置4；Sublist 计数/cache/fanout；`stats()` | Rust monitoring 空闲、订阅、发布后动态；单元统计测试；差分/HTTP interop |
| update_time/now/server_id 动态归一化 | 账户更新/当前时间/随机 ID | `format_rfc3339(start_wall/now)`/候选 ID；`update_time` 归一化 | 差分 normalize 三键；互操作断言类型/非空；Rust 断言 Z 结尾 |
| imports 顺序与 JSON 数值形态 | Go map 顺序不定；float64 最短表示，整值无小数 | 固定 imports 顺序；`json_number_like_go` 将有限非负整值输出为整数 | 差分/互操作 imports 排序；统计值字典精确比较 |
| JetStream 开启的 `$G`、有客户端/JS on 的 `$SYS` | 200 真实动态详情 | 候选 501 text | `accountz_default_list_unknown_account_and_sys_detail_not_implemented`；明确未对齐 |
| 既有 list/未知 acc/其它监控不回归 | S12/S29/S31–S40 | 无 acc、未知 acc、connz auth、healthz/topology 分支不变 | clean-test 既有差分与 97 Rust 测试全部通过 |

**差分结果**：`tests/differential/monitoring_accountz_detail.py` 总计 **22 个归一化事件**（本场景负责空闲 `$G` 两条、已订阅未发布 `$G` 两条；`$SYS` 两条见 S35，动态 16 条见 S36）。

**HTTP 互操作**：`monitoring_accountz_detail.py` 参考/候选均通过 **13 个检查**（本场景负责空闲 `$G` 两条和 subscribed-before-publish 一条，其余见 S35/S36）。
