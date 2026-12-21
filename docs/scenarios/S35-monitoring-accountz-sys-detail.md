# S35 `/accountz?acc=$SYS`：空闲系统账户详情子集

**范围**：在 S34 `$G` 详情基础上补齐 **无客户端连接（空闲）且 JetStream 关闭** 时 `$SYS` 系统账户的固定投影详情。`$G` 的发布后动态统计见 [S36](S36-monitoring-accountz-dynamic-sublist.md)。

> **版本演进说明**：本页（含五张图）描述 S35/S36 的 **JetStream 关闭** `$SYS` 固定投影。自 v0.35.0 起 JetStream 开启且 `$G` 仍为 JS-on baseline5 且无 API 活动时的 `$SYS` 原始基线（58订阅/5 exports，含 `$JS.API.>` Singleton）由 [S40](S40-monitoring-accountz-jetstream.md) 补充；有客户端 PUB/SUB 或 API 活动后的 `$SYS` 动态仍501未对齐。下文“JS on→501”仅描述 S35 当时。

- 当前分支条件：`account == "$SYS" && !config.jetstream && state.clients.is_empty()`；任一不满足返回 501 `account detail is not supported`（参考为动态详情，未对齐）。
- `GET /accountz?acc=$SYS`（及 `?acc=$SYS&include_unused=true`）→ 200 `application/json`：
  - 顶层 `{server_id, now, system_account:"$SYS", account_detail:{...}}`；
  - `account_name:"$SYS"`、`update_time`（候选 `start_wall`，动态归一化）、`name_tag:"$SYS"`；
  - `is_system:true`、`expired:false`、`complete:true`、`jetstream_enabled:false`；
  - `leafnode_connections:0`、`client_connections:0`、`subscriptions:56`；
  - `exports` 四条：
    - `$SYS.REQ.ACCOUNT.*.CONNZ`（type service、response_type Streamed）
    - `$SYS.REQ.ACCOUNT.*.STATZ`（type service、response_type Streamed）
    - `$SYS.DEBUG.SUBSCRIBERS`（type service、response_type Singleton）
    - `$SYS.REQ.USER.*.INFO`（type service、response_type Singleton）
  - `imports` 一条：`subject:"$SYS.REQ.USER.$SYS.INFO"`，`account:"$SYS"`，`to/local_subject:"$SYS.REQ.USER.INFO"`，`type:"service"`，`invalid:false`，`share:true`，`tracking:false`；
  - `sublist_stats:{num_subscriptions:56, num_cache:4, num_inserts:56, num_removes:0, num_matches:5, cache_hit_rate:0.2, max_fanout:1, avg_fanout:0.75}`。
- 验证：
  - 差分 `monitoring_accountz_detail.py` 总计 **22 个归一化事件**（S34–S36 共用）：S35 负责空闲 `$SYS` 与 `?acc=$SYS&include_unused=true` 两条；
  - HTTP 互操作 `monitoring_accountz_detail.py` 总计 **13 个检查**：S35 负责空闲 `$SYS` 两条；断言 account_name/name_tag `$SYS`、is_system true、subscriptions56、exports 4 条 subject 集合、imports 1 条 share true、完整 sublist_stats；
  - Rust monitoring **17 个测试**（总 102，含2 Rust external reference differential；含 S37 `/subsz`2、S38 `/jsz`2、S40 accountz JS-on、S41 subsz JS-on、S42 jsz dynamic与S44 redelivery测试）：`accountz_idle_default_account_detail_subset` 包含 `$SYS` 固定断言；`accountz_g_detail_tracks_publish_l1_cache_hits_and_removals` 等覆盖 `$G` 动态；差分中 `$SYS` 空闲状态与参考一致。

**不包含 / 声明限制**：
- S35 自身仅支持**无客户端连接 + JetStream 关闭**的 `$SYS` 固定投影；JS on 原始基线由 S40 补充为58订阅/5 exports；任何客户端 PUB/SUB 或 API 活动后的 `$SYS` 动态仍返回501（参考200动态详情，未对齐）；
- `$SYS` 的 subscriptions56/imports/exports/sublist_stats 为固定常量投影，不实现真实系统订阅、`$SYS` 服务、exports/imports 动态、client/leaf 计数动态或 cache/fanout 实际计算；
- `$G` 的 JS-off 详情见 S34/S36；JS on 后普通应用主题动态 `$G` 见 S40（API 活动后仍501）；
- update_time 动态归一化；imports 与 exports 顺序归一化（参考 Go map 不定）；不比较 pretty 缩进/键顺序或 `httpReqStats`；不覆盖多账户/operator/JWT/未使用账户；
- `/subsz` 仅由 S37 对齐 JS-off `$G` 子集与原始基线，活动后 `$SYS`/aggregate 动态、`subs=1&acc=$SYS` 等仍缺；`/jsz` 仅由 S38 对齐 JetStream 关闭的 disabled 投影，JS on 动态详情仍缺；仍缺非空 `/routez` 等监控、HTTP auth/HTTPS、file/Raft/集群、MQTT、WebSocket、nkey/JWT/operator、多账户、完整配置/热重载等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["单节点 JS off，无客户端连接"] --> B["GET /accountz?acc=$SYS → 200 account_detail"]
    B --> C["is_system true；subscriptions 56；exports 4（Streamed×2、Singleton×2）"]
    B --> D["imports 1（$SYS.REQ.USER.INFO，share true）；sublist_stats 56/4/56/0/5/0.2/1/0.75"]
    B --> E["name_tag $SYS；update_time 动态；client/leaf 连接 0"]
    F["有客户端连接或 JetStream 开启"] --> G["候选 501 account detail is not supported（未对齐）"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    R(["GET /accountz?acc=<name>"]) --> KNOWN{"acc 是 $G 或 $SYS?"}
    KNOWN -- "否" --> E400["400 text/plain Account <name> does not exist"]
    KNOWN -- "是" --> DG{"acc==$G?"}
    DG -- "是" --> GATE{"!config.jetstream?"}
    GATE -- "否" --> E501["501 account detail is not supported"]
    GATE -- "是" --> G["真实 sublist stats（S36）+ 固定字段/imports 的 $G 详情"] --> OUT["200 application/json pretty"]
    DG -- "否（$SYS）" --> HP{"!config.jetstream && state.clients.is_empty()?"}
    HP -- "否" --> E501
    HP -- "是" --> SYS["固定 $SYS 详情：is_system/exports4/imports1/统计 56..."] --> OUT
```

## 3. 数据流程图

```mermaid
flowchart LR
    CFG["ServerShared.server_id/start_wall；config.jetstream=false；State.clients空"] --> GATE["$SYS 空闲 JS-off 路径"]
    GATE --> CONST["常量：account_name $SYS、is_system true、expired false、complete true、jetstream false、leaf/client 0、subscriptions 56、name_tag $SYS"]
    GATE --> EXP["exports 4 条（ACCOUNT.*.CONNZ/STATZ Streamed；DEBUG.SUBSCRIBERS/USER.*.INFO Singleton）"]
    GATE --> IMP["imports 1 条（subject $SYS.REQ.USER.$SYS.INFO；to/local_subject $SYS.REQ.USER.INFO；share true）"]
    GATE --> STATS["固定 sublist_stats：56/4/56/0/5/0.2/1/0.75"]
    GATE --> TIME["now=SystemTime::now；update_time=start_wall"]
    CONST --> JSON["{server_id,now,system_account:$SYS,account_detail:{...}}"]
    EXP --> JSON
    IMP --> JSON
    STATS --> JSON
    TIME --> JSON
```

口径/差异：`$SYS` 详情仅在空闲 JS-off 输出；有客户端或 JS on 返回 501；exports/imports/统计为固定投影；动态时间/ID 归一化；imports/exports 排序后比较。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 脚本
    participant S as nats-server monitoring/accounts
    U->>S: GET /accountz?acc=$SYS（无客户端、JS off）
    S->>S: 查找系统账户；accountInfo：is_system、exports/imports、sl.Count/Stats
    S-->>U: 200 {server_id,now,system_account:$SYS,account_detail:{account_name:$SYS,is_system:true,subscriptions:56,exports:[4],imports:[1],sublist_stats:{...}}}
    U->>S: GET /accountz?acc=$SYS&include_unused=true
    S-->>U: 200 同详情
    U->>S: 有客户端连接时 GET /accountz?acc=$SYS
    S-->>U: 200 动态 $SYS 详情（本候选未实现 → 501）
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 脚本
    participant M as monitor_connection /accountz
    participant SH as ServerShared/State
    U->>M: GET /accountz?acc=$SYS
    M->>SH: lock_state；config.jetstream=false && clients.is_empty()（true）
    M->>M: 构造固定 $SYS account_detail（常量 4 exports/1 import/统计 56）
    M-->>U: 200 application/json pretty
    U->>M: GET /accountz?acc=$SYS&include_unused=true
    M-->>U: 200 同详情
    U->>M: 有客户端连接或 JS on 时 GET /accountz?acc=$SYS
    M->>SH: gate 为 false
    M-->>U: 501 text/plain account detail is not supported（未对齐）
```

## 6. 追踪与验证

| 规则 | nats-server v2.15.4 | nats-rs | 测试 |
|---|---|---|---|
| 空闲 JS-off `$SYS` 详情 200 与字段 | `HandleAccountz`/`accountInfo`/`AccountInfo`（is_system/exports/imports/Count/Stats） | `/accountz`：`account=="$SYS" && !config.jetstream && clients.is_empty()` → 固定 detail JSON 200 pretty | Rust monitoring 9（含 idle `$SYS` 断言）；差分 22 事件中 `$SYS` 两条；HTTP interop 13 检查中 `$SYS` 两条 |
| exports 4 条与 response_type | `$SYS.REQ.ACCOUNT.*.CONNZ/STATZ` Streamed；`$SYS.DEBUG.SUBSCRIBERS`/`$SYS.REQ.USER.*.INFO` Singleton | 固定四对象 subject/type service/response_type | Rust 断言 len4/subject 集合；差分完整对象（排序）；互操作 subject 集合 |
| imports 1 条 share true 与统计 | USER.$SYS.INFO → USER.INFO share true；sublist_stats 56/4/56/0/5/0.2/1/0.75 | 固定 import 对象与常量 sublist_stats | Rust 断言 to/share/len/统计；差分完整对象；互操作 |
| 动态字段与顺序归一化 | update_time/now/server_id 动态；imports/exports 顺序 map 不定 | format_rfc3339(now/start_wall)、候选 server_id；比较时归一化/排序 | 差分 normalize；互操作 normalize；Rust 断言 Z 结尾 |
| 有客户端/JS on 的 `$SYS` 与 JS on 的 `$G` | 200 真实/动态详情 | 候选 501 text | 既有 accountz Rust 测试；本版只对声明子集对齐；其余明确未对齐 |
| 其它 list/未知 acc/监控端点不回归 | S12/S29/S31–S40 | 既有分支不变 | clean-test 差分与 97 Rust 测试 |

**差分结果**：`tests/differential/monitoring_accountz_detail.py` 共 **22 个归一化事件**（S34–S36 共用）；本场景负责空闲 `$SYS` 与 `?acc=$SYS&include_unused=true` 两条；排序 imports/exports 后完整 JSON 一致。

**HTTP 互操作**：`tests/interop/monitoring_accountz_detail.py` 参考/候选均通过 **13 个检查**（S34–S36 共用）；本场景负责 `$SYS` 两条，断言 status/Content-Type/固定详情。
