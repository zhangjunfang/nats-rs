# S40 `/accountz`：JetStream 开启的 `$G` 动态详情与 `$SYS` 原始基线

**范围**：补齐 JetStream 开启时 `/accountz?acc=$G` 的账户详情与 `sublist_stats` 动态（普通应用主题客户端操作），以及 `$SYS` 在原始空闲 JS-on 状态的固定投影。上游：`server/accounts.go` 默认账户/JetStream 服务导入；`server/jetstream.go` `enableJetStream` 给 `$G` 增加 `$JS.API.>` service import 与 `$SYS` 内部订阅；`server/monitor.go` `accountInfo`/`AccountInfo`/`AccountDetail`；`server/sublist.go` `Stats`；`server/client.go` 客户端 L1 `in.results`/`genid` 与 `processSub/processUnsub/clearAccountSubs`（S36 已对齐）。

## 已对齐行为

### 1. JS-on `$G` baseline 与 imports

- `ServerConfig.jetstream=true` 启动时 `$G` sublist 预置 **5** 条 service-import 订阅（JS off 为4）：原四条 + `$JS.API.>`；空闲 stats：`num_subscriptions5,num_cache0,num_inserts5,num_removes0,num_matches0,cache_hit_rate0,max_fanout0,avg_fanout0`，`subscriptions:5`。
- `/accountz?acc=$G`（及 `include_unused=true`）JS on 返回200 application/json：
  - `account_name:"$G"`、`name_tag:"$G"`、`expired:false`、`complete:true`、**`jetstream_enabled:true`**、`leafnode_connections:0`；
  - `client_connections = state.clients.len()`；`subscriptions` 与 `sublist_stats.num_subscriptions` 为 `5 + 客户端当前订阅数`；
  - `imports` 5条（每条 `subject/account:"$SYS"/to/local_subject/type:"service"/invalid:false/share/tracking:false`）：原4条 +
    - `subject:"$JS.API.>"`, `account:"$SYS"`, `to:"$JS.API.>"`, `local_subject:"$JS.API.>"`, `type:"service"`, `invalid:false`, **`share:true`**, `tracking:false`；
    参考 imports 顺序来自 Go map 不稳定，差分/互操作按 `(to,subject)` 排序归一化；
  - `update_time` 候选 `start_wall`，动态归一化；顶层 `server_id/now/system_account:"$SYS"` 同 S34。

### 2. JS-on `$G` 动态计数（普通应用主题子集）

采用与 S36 完全相同的真实 `Sublist` 计数/front cache与客户端 L1，只是 baseline seed=5 且 imports 多一条。差分覆盖的九态：

| 状态（`$G`） | clients | num_subscriptions | num_cache | num_inserts | num_removes | num_matches | cache_hit_rate | max_fanout | avg_fanout |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| idle（无客户端） | 0 | 5 | 0 | 5 | 0 | 0 | 0 | 0 | 0 |
| after-subs（A: `SUB foo 1`、`SUB work q1 2`） | 1 | 7 | 0 | 7 | 0 | 0 | 0 | 0 | 0 |
| A 首次 `PUB foo x` | 1 | 7 | 1 | 7 | 0 | 1 | 0 | 1 | 1 |
| A 再次 `PUB foo y`（同客户端 L1 命中） | 1 | 7 | 1 | 7 | 0 | 1 | 0 | 1 | 1 |
| B 首次 `PUB foo z`（第二客户端 L1失效，共享 cache 命中） | 2 | 7 | 1 | 7 | 0 | 2 | 0.5 | 1 | 1 |
| B `SUB bar 3`（genid++；未发布前不改变 cache/fanout） | 2 | 8 | 1 | 8 | 0 | 2 | 0.5 | 1 | 1 |
| A 在 genid 变化后 `PUB foo w`（L1清空→账户 cache hit） | 2 | 8 | 1 | 8 | 0 | 3 | 2/3 | 1 | 1 |
| B `UNSUB 3` 移除 bar（字面量删精确 cache key？此 foo 缓存保留） | 2 | 7 | 1 | 8 | 1 | 3 | 2/3 | 1 | 1 |
| A 断开（RemoveBatch 清空 `$G` cache，移除 foo/work 两条） | 1 | 5 | 0 | 8 | 3 | 3 | 2/3 | 0 | 0 |
| B 断开（无订阅，无统计变化） | 0 | 5 | 0 | 8 | 3 | 3 | 2/3 | 0 | 0 |

**要点**：

- 合法 miss（包括空兴趣）写入 front cache；同客户端重复主题 L1 命中不调用账户 `Match`；
- `Insert` 刷新被新过滤器覆盖的既有缓存结果并递增 genid；`UNSUB` 字面量删精确 key；`RemoveBatch`（断开/二次 CONNECT）清空整个账户 cache，逐条 removes++并只递增一次 genid；
- `cache_hit_rate = cache_hits / num_matches` 在清 cache 后保持历史值（上表末态 2/3，表示 3 次 matches 中2次 hit），`avg_fanout` 在新 cache 为空时归0；
- 3 次 `$G` match 的 fanout 均1（foo只匹配1个普通订阅；work队列组不匹配foo；bar不匹配foo），故 max1/avg1；A断开后清空为0/0。

### 3. JS-on `$SYS` 原始基线

- 仅当 `shared.config.jetstream == true`、`$G` sublist 仍为 JS-on baseline `5/0/5/0/0/0/0/0`（num_subscriptions/cache/inserts/removes/matches）且 `!State.js_api_activity` 时返回200固定投影：
  - 顶层/详情同 S35：`account_name:"$SYS"`, `name_tag:"$SYS"`, `is_system:true`, `jetstream_enabled:false`, `expired:false`, `complete:true`, `leafnode_connections:0`, `client_connections:0`；
  - `subscriptions:58`；`sublist_stats:{num_subscriptions58,num_cache4,num_inserts58,num_removes0,num_matches5,cache_hit_rate0.2,max_fanout1,avg_fanout0.75}`；
  - `exports` 5条（原4条 + `{subject:"$JS.API.>",type:"service",response_type:"Singleton"}`）：`$JS.API.>` Singleton、`$SYS.DEBUG.SUBSCRIBERS` Singleton、`$SYS.REQ.ACCOUNT.*.CONNZ` Streamed、`$SYS.REQ.ACCOUNT.*.STATZ` Streamed、`$SYS.REQ.USER.*.INFO` Singleton；
  - `imports` 1条 `$SYS.REQ.USER.$SYS.INFO`→`$SYS.REQ.USER.INFO` share true；
  - `update_time` 动态归一化；imports/exports 排序归一化（参考 Go map）。
- `$SYS` 在 JS on 下仍 `jetstream_enabled:false`（参考：JetStream 是 `$G` 的能力，不把系统账户标记为 JS enabled）。
- JS-off `$SYS` 仍按 S35：无客户端连接+JS off 返回56订阅/4 exports投影；JS-on baseline 与 JS-off 的 exports/subscriptions/imports 不同，候选按 `config.jetstream` 分支。

## 验证

- Rust 总 **97 通过，0 失败**（库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring **14** + JetStream19）；新增 `accountz_jetstream_on_g_dynamic_and_sys_pristine`（monitoring13→14）：
  - idle JS-on `$G` 完整字段/5 imports/JS API import；idle `$SYS` 58 stats/5 exports/JS API export；
  - A/B 两客户端的 SUB/PUB/L1/缓存命中/插入/UNSUB/断开 RemoveBatch 全链路 stats（见上表）；
  - 活动后 `/accountz?acc=$SYS` 返回501 `account detail is not supported`；
  - S39 的 `jsz_enabled_pristine_projection_option_rules_and_unsupported_states` 中补断言 API 活动后 `/accountz?acc=$G` 501；
- 差分 `tests/differential/monitoring_accountz_jetstream.py`：参考/候选以相同 `--jetstream --store_dir <workdir>/accountz-js-store` 启动，**13 个归一化事件一致**：idle `$G`, idle `$SYS`, idle `$G&include_unused=true`, idle `$SYS&include_unused=true` + `$G` 九动态状态；normalize server_id/now/update_time、imports按(to,subject)、exports按subject排序；
- HTTP interop `tests/interop/monitoring_accountz_jetstream.py`：参考/候选各通过 **13 个检查**，逐事件完整 body（server_id/now/update_time只做占位归一化）；G imports5及SYS exports5全对象精确；
- 参考探测（不入库）同时确认 JS-on baseline `$G`5/`$SYS`58、A/B全链路 G stats 同表；并观察到 `$SYS` 在客户端活动后的内部动态（after-subs matches6/cache5/avg0.6；after-second-client 7 hits2 rate0.2857；after-A-close9/cache7 rate0.2222；after-B-close10/cache7 rate0.3）不在对齐范围；
- S40 引入时 clean-test 从65步扩为67步，当前共 **68步**（v0.36 增加 Kiri 容器检查第68步/97日志）；S40 差分日志 `94-monitoring-accountz-jetstream-differential.log`，interop 候选/参考日志 `95/96-interop-monitoring-accountz-jetstream-*.log`；当前证据目录 `artifacts/verification/v0.36.0/`；版本检查 **40 场景/200 图**。

## 不包含 / 明确未对齐（不计为一致）

- JS-on `$G` 仅对齐**普通应用主题**（foo/bar.*/work 等）的客户端操作与动态 stats；不模拟真实 `$JS.API.>` service import 订阅在匹配 `$JS.API.*` 主题时的额外 fanout/响应/shadow；`State.js_api_activity=true` 时 `/accountz?acc=$G` 明确返回501 `account detail is not supported`（参考200动态统计），直接发布 `$JS.API.*`/系统导入主题不在对齐范围；
- JS-on `$SYS` 仅对齐 `$G` 为 JS-on baseline 且无 API 活动的原始空闲投影；**任何客户端 PUB/SUB 或 API 活动后**真实 `$SYS` 内部订阅/matches/cache 动态变化（参考200动态值），候选返回501 `account detail is not supported`；
- `$G` JS-on imports 5条固定投影、`$SYS` exports5/imports1/统计固定投影；不实现真实 `$SYS` 服务、JS API 响应导入、动态 imports/exports、真实 system订阅、leaf counts、file/Raft/集群健康；
- JS-on `/subsz`（仍501）、`/jsz` 有 stream/API活动（仍501）、`$G` accountz JS-on 在 API 活动后的动态统计、stream/consumer 统计、operator/JWT/多账户、HTTP auth/HTTPS、MQTT/WebSocket、完整配置/重载等未实现（见验证文档）。

## 1. 业务流程图

```mermaid
flowchart LR
    A["客户端证书/运维 GET /accountz?acc=$G 或 $SYS（--jetstream）"] --> B{"账户"}
    B -- "$G 且无 $JS.API.* 活动" --> G["200 account_detail：jetstream_enabled true、imports5（含 $JS.API.>）、subscriptions/stats 来自真实 sublist(seed5+客户端)"]
    G --> GD["普通应用主题 SUB/UNSUB/PUB/断开：S36 动态统计（L1/cache/insert/remove/RemoveBatch）"]
    B -- "$G 且 js_api_activity=true" --> E501A["501 account detail is not supported（参考200动态，未对齐）"]
    B -- "$SYS 且 JS-on baseline & 无API活动" --> S["200 固定投影：subscriptions58、exports5（含$JS.API.> Singleton）、stats58/4/58/0/5/0.2/1/0.75、jetstream_enabled false"]
    B -- "$SYS 非baseline/客户端活动后" --> E501B["501 account detail is not supported（参考200动态系统统计，未对齐）"]
    J["JS off"] --> OFF["S34-S36 原路径：G seed4/imports4；SYS idle56订阅4 exports"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    R(["GET /accountz?acc=<name>"]) --> K{"acc"}
    K -- "其它" --> E400["400 Account <name> does not exist"]
    K -- "$G" --> API{"config.jetstream && state.js_api_activity?"}
    API -- "是" --> U501["501 account detail is not supported"]
    API -- "否" --> GS["lock_state: clients.len(), sublist.stats()；imports=4条(+JS.API.> if jetstream)；jetstream_enabled=config.jetstream"]
    GS --> OUTG["200 account_detail + sublist_stats（真实S36统计）"]
    K -- "$SYS" --> SYSC{"config.jetstream?"}
    SYSC -- "false" --> OFF{"state.clients.is_empty()?"}
    OFF -- "否" --> U501
    OFF -- "是" --> FIX56["stats=idle_sys(56), exports4"]
    SYSC -- "true" --> JP{"g_sublist_is_jetstream_pristine(stats) && !js_api_activity?"}
    JP -- "否" --> U501
    JP -- "是" --> FIX58["stats=idle_sys_jetstream(58), exports5(+JS.API.> Singleton)"]
    FIX56 --> OUTS["200 固定 $SYS detail（is_system true, jetstream_enabled false）"]
    FIX58 --> OUTS
```

## 3. 数据流程图

```mermaid
flowchart LR
    CFG["ServerConfig.jetstream / store_dir / config"] --> SEED["Server start: g_sublist_seed = jetstream ? 5 : 4 → Sublist.seed_virtual_subscriptions(seed)"]
    SEED --> SUB["State.sublist count/inserts/genid baseline"]
    CLI["客户端 SUB/UNSUB/PUB/HPUB/断开"] --> SUB
    SUB --> STATS["sublist.stats()：cache/front cache/matches/hits/fanout"]
    SUB --> GIMPS["G imports：4条固定默认 + if jetstream: {$JS.API.>, share true}"]
    STATS --> GDETAIL["account_detail: account_name $G, jetstream_enabled=jetstream, client_connections=clients.len, subscriptions=stats.num_subscriptions, imports=GIMPS, sublist_stats=JSON(stats)"]
    GDETAIL --> RESP["200 accountz JSON（server_id/now/update_time动态）"]
    CFG --> SYSN["$SYS branch：if JS off clients.empty → idle_sys(56/4/56/0/5/0.2/1/0.75)/exports4；if JS on g pristine5 && !api_activity → idle_sys_jetstream(58/4/58/0/5/0.2/1/0.75)/exports5"]
    SYSN --> SDETAIL["$SYS account_detail：is_system true, jetstream_enabled false, imports1, exports4/5, sublist_stats固定"]
    SDETAIL --> RESP
    APIACT["handle_js_api 进入 → State.js_api_activity=true"] --> GUARD["G accountz →501；$SYS失去JS-on pristine资格→501"]
```

**口径**：

- `jetstream_enabled` 仅对 `$G` 为 `config.jetstream`；`$SYS` 始终 false。
- G stats JS on baseline 为5（4 imports + JS API import），JS off为4；`subscriptions` 与 stats `num_subscriptions` 始终一致。
- `$SYS` stats 中的 `num_cache/num_matches/cache_hit_rate/max_fanout/avg_fanout` 即使固定投影也输出参考非零基线（4/5/0.2/1/0.75），而 `$G` 的空闲这些为0。
- `js_api_activity=true` 后 G/SYS 均不走普通动态，明确501；不输出猜测值。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 脚本
    participant S as nats-server accounts/monitor
    participant G as Account $G / sl
    participant Y as System $SYS
    U->>S: GET /accountz?acc=$G（JS on, idle）
    S->>S: accountInfo($G)：a.js!=nil → JetStream:true；sl.Count=5、sl.Stats=5/0/5/0/0/0/0/0；EXTS imports含$JS.API.>(share)
    S-->>U: 200 account_detail{jetstream_enabled:true,subscriptions5,imports5,sublist_stats baseline5}
    U->>S: GET /accountz?acc=$SYS（JS on, idle）
    S->>Y: accountInfo($SYS)：isSystem；sl.Count58/Stats58/4/58/0/5/0.2/1/0.75；exports5（+JS.API.> Singleton）
    S-->>U: 200 account_detail{is_system:true,jetstream_enabled:false,subscriptions58,exports5,...}
    participant A as 客户端A
    participant B as 客户端B
    A->>G: SUB foo1 / SUB work q1 2 → Insert ×2(count/inserts7,genid+2)
    U->>S: GET /accountz?acc=$G
    S-->>U: clients1, subscriptions7, stats 7/0/7/0/0/0/0/0
    A->>G: PUB foo x → Match foo miss(cache1,matches1,fanout1)
    U->>S: GET /accountz?acc=$G → stats7/1/7/0/1/0/1/1
    A->>G: PUB foo y → c.in.results[f](genid未变) L1命中，不调用sl.Match
    B->>S: CONNECT；PUB foo z
    B->>G: B.in.genid旧→clear；Match foo命中cache（matches2,hits1,rate0.5）
    U->>S: GET /accountz?acc=$G → clients2, stats7/1/7/0/2/0.5/1/1
    B->>G: SUB bar3 → Insert(count8/inserts8,genid++)
    A->>G: PUB foo w → A.in.genid旧→clear；Match foo命中（matches3,hits2,rate2/3）
    U->>S: GET → stats8/1/8/0/3/0.6667/1/1
    B->>G: UNSUB3 → Remove(bar)(count7,removes1；literal删cache['bar']，foo缓存保留)
    U->>S: GET → 7/1/8/1/3/0.6667/1/1
    A--xA: 关闭 TCP
    G->>G: clearAccountSubs→RemoveBatch(foo,work)：count5,removes3,cache全清,genid++；hits/matches保留
    U->>S: GET → clients1, stats5/0/8/3/3/0.6667/0/0
    B--xA: 关闭 TCP（无订阅）
    U->>S: GET → clients0, stats不变
    U->>S: GET /accountz?acc=$SYS（活动后）
    S->>Y: 内部订阅/matches/cache已动态变化（如matches7-10/cache5-7）
    S-->>U: 200 动态 $SYS 详情（候选未实现，返回501）
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 脚本
    participant M as monitor /accountz
    participant SH as ServerShared/State
    participant SL as Sublist
    participant C as 客户端A/B
    Note over SH: Server::start：g_sublist_seed = config.jetstream ? 5 : 4；State::new(seed)→seed_virtual_subscriptions(seed)
    U->>M: GET /accountz?acc=$G（JS on）
    M->>SH: config.jetstream && state.js_api_activity？（false）
    M->>SH: lock_state：clients.len=0、sublist.stats()=5/0/5/0/0/0/0/0
    M->>M: imports4条固定 + if jetstream push $JS.API.>{share:true}
    M->>M: json!{jetstream_enabled:config.jetstream=true, subscriptions=stats.num_subscriptions, sublist_stats=sublist_stats_json}
    M-->>U: 200 account_detail
    U->>M: GET /accountz?acc=$SYS（JS on idle）
    M->>SH: lock_state：g_sublist_is_jetstream_pristine(stats5..)&&!js_api_activity（true）
    M->>M: stats=idle_sys_jetstream(58), exports4+JS.API.> Singleton, jetstream_enabled:false
    M-->>U: 200 account_detail
    C->>SL: SUB foo1/work、PUB foo（publish_with_responders L1）/SUB bar/UNSUB/断开 clear_client_subs→remove_batch
    SL->>SL: count/cache/matches/hits/genid/fanout 动态（S36同一实现）
    U->>M: GET /accountz?acc=$G（各状态）
    M->>SL: stats()
    SL-->>M: 7/0/7/0/0… → … → 5/0/8/3/3/0.6667/0/0
    M-->>U: 200 account_detail 对应 stats（见上表）
    U->>M: GET /accountz?acc=$SYS（客户端活动后）
    M->>SH: g stats非JS-on baseline（cache/matches等变化）→allowed=false
    M-->>U: 501 text/plain account detail is not supported（未实现动态$SYS）
    C->>SH: PUB $JS.API.STREAM.INFO.MISSING _INBOX.jsz {}
    SH->>SH: publish_client_message→handle_js_api: js_api_activity=true（Match也可能改G stats）
    U->>M: GET /accountz?acc=$G
    M->>SH: config.jetstream && js_api_activity=true → 跳过G支持分支
    M-->>U: 501 account detail is not supported（API活动后未对齐）
```

## 6. 追踪与验证

| 规则 | nats-server v2.15.4 | nats-rs | 测试 / 证据 |
|---|---|---|---|
| JS on G baseline5/imports5 | JetStream account `$G` 初始化添加`$JS.API.>` service import → sl.Count5/inserts5；EXTS imports5 share true | `g_sublist_seed=if jetstream{5}else{4}`；State::new seed；G imports array push JS.API if jetstream | Rust idle G/imports5；差分/互操作 idle G完整；参考探测 |
| G `jetstream_enabled` | Account.jetStreamStats / a.js!=nil → true；`$SYS`.js nil→false | G json `shared.config.jetstream`；SYS固定false | Rust/差分/互操作完整对象 |
| G 动态 L1/cache/Insert/Remove/RemoveBatch | S36 源码路径（sublist/client.go） | S36 同一代码；baseline seed5 | Rust S40测试全链路；差分/互操作9态（stats精确） |
| G imports排序与字段 | Go map 顺序不稳定；5条字段/ share规则 | 固定4+JS.API.>；normalize按(to,subject)排序；完整对象断言 | 差分 normalize；interop G_IMPORTS5精确 |
| SYS JS on baseline58/exports5 | enableJetStream给系统账户+2 subs、exports加JS.API.> Singleton；Stats58/4/58/0/5/0.2/1/0.75；jetstream_enabled false | `idle_sys_jetstream_sublist_stats`；exports Vec4+JS.API.> Singleton；条件g pristine5 && !api_activity | Rust SYS idle；差分/互操作 idle SYS两事件完整 |
| SYS JS off保持S35 | 56 subs/4 exports | JS off分支`clients.is_empty()` + idle_sys56 + exports4 | 既有 S35 Rust/差分测试继续通过 |
| SYS JS on活动后 | 参考200动态统计（内部matches/cache/fanout变化） | allowed=false →501 `account detail is not supported` | Rust 活动后 SYS501；S40文档明确未对齐，不列入差分 |
| API活动后 G | 参考200动态（含JS API虚拟import fanout等） | `config.jetstream && js_api_activity` → G分支不进入→501 | Rust S39测试API后G501；文档明确未对齐 |
| 回归/统计同步 | S34–S39；Rust/clean | State seed仅按jetstream切换，JS off路径完全不变 | Rust97通过；clean-test68步（含Kiri） |

**差分结果**：`tests/differential/monitoring_accountz_jetstream.py` 参考/候选 **13 个归一化事件一致**（JS on idle `$G`/`$SYS`+include_unused + `$G`九动态状态；仅 server_id/now/update_time/imports/exports顺序归一化）。

**HTTP interop**：`tests/interop/monitoring_accountz_jetstream.py` 参考/候选各通过 **13 个检查**（完整顶层/account_detail、G imports5、SYS exports5、动态 stats 精确）。
