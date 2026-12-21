# S40 `/accountz`：JetStream 开启的 `$G` 动态详情（附 `$SYS` 漂移修正）

**范围**：对齐 JetStream 开启时 `/accountz?acc=$G`（及 `include_unused=true`）的账户详情与 `sublist_stats` 动态（普通应用主题客户端操作）。上游：`server/accounts.go` 默认账户与 JetStream service import；`server/jetstream.go` `enableJetStream` 给 `$G` 增加 `$JS.API.>`；`server/monitor.go` `accountInfo`；`server/sublist.go` `Stats`；`server/client.go` L1/SUB/UNSUB/RemoveBatch（S36 同源）。

> **v0.37.0 修正**：v0.35.0 曾同时声明 JetStream-on `$SYS` 的固定“58订阅/5 exports”原始基线。后续重复探测发现参考 `$SYS.sublist_stats` **在没有客户端活动时也会于启动后异步漂移**：同一探测顺序观测到 `num_matches/num_cache/cache_hits` 从 `5/4/1` 变为 `6/4/2` 或 `6/5/1`（rate .2→.3333/.1667，avg .75→.8）。因此固定投影不能稳定1:1，v0.37.0 **移除** JS-on `$SYS` 支持：`/accountz?acc=$SYS` 在 JetStream 开启时始终501 `account detail is not supported`（参考200动态值，未实现）。S40 最终仅保留稳定的 `$G` JS-on 动态；差分 13→**11事件**、interop 13→**11检查**。

## 已对齐行为（JS-on `$G`）

- 启动：`config.jetstream=true` → `$G` sublist seed **5**（默认4条服务导入 + `$JS.API.>`）；JS off 保持 seed4。
- `/accountz?acc=$G`（含 `include_unused=true`）在 `!(config.jetstream && State.js_api_activity)` 时返回200：
  - `account_name/name_tag:"$G"`、`update_time`（候选 start_wall，动态归一化）；`expired:false`、`complete:true`、**`jetstream_enabled:true`**、`leafnode_connections:0`；
  - `client_connections=clients.len()`；`subscriptions=stats.num_subscriptions`（baseline5+客户端当前订阅）；
  - `imports` 5条（排序归一化）：默认 STATZ/INFO/CONNZ×2 + `{"subject":"$JS.API.>","account":"$SYS","to":"$JS.API.>","local_subject":"$JS.API.>","type":"service","invalid":false,"share":true,"tracking":false}`；
  - `sublist_stats` 来自 S36 同一真实 Sublist 计数/L1/cache；普通应用主题（foo/bar.*/work 等）全链路：
    - idle `5/0/5/0/0/0/0/0`；
    - A `SUB foo1` + `SUB work q1 2` → clients1, subscriptions7, stats `7/0/7/0/0/0/0/0`；
    - A 首次 `PUB foo x` → miss 缓存 fanout1：`7/1/7/0/1/0/1/1`；
    - A 再次 `PUB foo y` → 同客户端 L1 命中不增 match：stats不变；
    - B 首次 `PUB foo z` → B L1失效，共享cache命中：clients2, `7/1/7/0/2/0.5/1/1`；
    - B `SUB bar 3` → genid++：`8/1/8/0/2/0.5/1/1`；
    - A 在 genid 变化后 `PUB foo w` → A L1失效后账户cache命中：`8/1/8/0/3/2/3/1/1` (rate=2/3)；
    - B `UNSUB bar` → 字面量删精确cache key：`7/1/8/1/3/2/3/1/1`；
    - A 断开 RemoveBatch → 清整个 `$G` cache、逐条removes、genid一次：clients1, `5/0/8/3/3/2/3/0/0`（rate保留2/3）；
    - B 断开（无订阅）→ clients0，stats不变。
- `State.js_api_activity`：任何带 reply 的 `$JS.API.*` 进入 `handle_js_api` 即置位；此后 `/accountz?acc=$G` 返回 **501** `account detail is not supported`（参考200动态，虚拟 `$JS.API.>` 在系统/API主题上的 fanout/响应/shadow 不建模）。
- JS off S34–S36 路径保持：seed4、imports4、`jetstream_enabled:false`、`$SYS` idle无客户端固定56订阅/4 exports。

## 验证

- Rust 总 **106 通过，0 失败**（库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring **17** + JetStream20）；`accountz_jetstream_on_g_dynamic_and_sys_unsupported`：
  - idle `$G` 完整字段/imports5（含 `$JS.API.>`）/stats5；JS-on `$SYS` idle与活动后均501；
  - A/B两客户端全链路stats（对应上面状态）；S39 enabled测试补 API活动后 `/accountz?acc=$G` 501；
- 差分 `tests/differential/monitoring_accountz_jetstream.py`：参考/候选 **11 个归一化事件一致**：idle `$G`、idle `$G&include_unused=true` + `$G` 九动态状态（after-subs/first-pub/same-client-l1/second-client-cache-hit/subscribe-bar/pub-following-insert/unsub-bar/first-disconnect/second-disconnect）；normalize server_id/now/update_time、imports按(to,subject)排序；其余完整JSON；
- HTTP interop `tests/interop/monitoring_accountz_jetstream.py`：参考/候选各 **11 个检查**，逐事件完整顶层/account_detail（imports5精确、jetstream_enabled、计数/stats）；
- 参考探测（不入库）确认 JS-on `$G` 全链路稳定；同时几次独立运行观察到 JS-on `$SYS` 异步漂移（5/4、6/4、6/5），因此不将其列为通过/失败用例，而是从候选明确501；
- clean-test **77步**；S40差分日志94/interop95–96；当前证据 `artifacts/verification/v0.44.0/`；版本检查 **44场景/220图**。

## 不包含 / 明确未对齐

- JS-on `$G` 仅普通应用主题（foo/bar.*/work 等）客户端操作且 `js_api_activity=false`；API/系统主题或 API活动后的动态统计候选501（参考200），真实 `$JS.API.>` 虚拟导入 fanout/响应/shadow 未建模；
- JS-on `$SYS` 全部返回501：参考内部系统统计启动后异步漂移（没有客户端也会变化），不输出猜测固定值；JS-off `$SYS` idle无客户端固定投影仍见S35；
- `$G` JS-on imports为固定5条投影；不模拟真实系统服务/动态 imports/exports/leaf counts；
- JS-on `/subsz` 的 `$G` 已由 S41 对齐（普通应用主题），`$SYS`/aggregate仍未实现；有 stream/API活动的 `/jsz`、真实 stream/consumer 详情、多账户、集群/file/Raft、MQTT/WebSocket、nkey/JWT/operator、HTTP auth/HTTPS、完整配置热重载等仍缺。

## 1. 业务流程图

```mermaid
flowchart LR
    A["GET /accountz?acc=$G（--jetstream）"] --> B{"State.js_api_activity?"}
    B -- "true" --> X["501 account detail is not supported（参考200动态，未对齐）"]
    B -- "false" --> C["200：jetstream_enabled true、imports5（含$JS.API.>）、baseline stats5"]
    C --> D["普通主题 SUB/PUB/L1/UNSUB/RemoveBatch → S36同源真实动态 stats"]
    E["GET /accountz?acc=$SYS（JS on）"] --> Y["501 account detail is not supported（参考$SYS异步漂移，固定投影不可靠）"]
    F["JetStream off"] --> G["S34-S36路径：seed4/imports4；SYS idle无客户端56/4exports"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    R(["GET /accountz?acc=<name>"]) --> K{"acc"}
    K -- "其它" --> E400["400 Account <name> does not exist"]
    K -- "$G" --> API{"config.jetstream && state.js_api_activity?"}
    API -- "是" --> U501["501 account detail is not supported"]
    API -- "否" --> GS["lock_state: clients.len, sublist.stats; imports4 + if jetstream push $JS.API.>"]
    GS --> OUTG["200 account_detail: jetstream_enabled=config.jetstream; stats JSON"]
    K -- "$SYS" --> SJ{"config.jetstream?"}
    SJ -- "true" --> U501
    SJ -- "false" --> OFF{"clients.is_empty()?"}
    OFF -- "否" --> U501
    OFF -- "是" --> S56["idle_sys_sublist_stats56 + exports4 → 200固定is_system详情"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    CFG["config.jetstream"] --> SEED["Server::start seed=jetstream?5:4 → Sublist.seed_virtual_subscriptions"]
    SEED --> SL["State.sublist：count/inserts/matches/cache/genid/front cache"]
    CMD["客户端普通主题 SUB/UNSUB/PUB/HPUB/断开"] --> SL
    SL --> ST["sublist.stats()"]
    CFG --> IMP["G imports：4条固定默认 + if jetstream {$JS.API.> share:true}"]
    ST --> DETAIL["account_detail：account_name $G, jetstream_enabled, client_connections=clients.len, subscriptions=stats.num_subscriptions, imports, name_tag, sublist_stats"]
    DETAIL --> RESP["200 accountz JSON（server_id/now/update_time动态）"]
    API["handle_js_api → js_api_activity=true"] --> GUARD["G accountz →501；$SYS JS-on始终501"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP脚本
    participant S as accounts/monitor
    participant G as $G / sl
    U->>S: GET /accountz?acc=$G（JS on idle）
    S->>G: accountInfo：a.js!=nil→JetStream true；Count5/Stats5/0/5/0/0/0/0/0；imports5含$JS.API.>
    S-->>U: 200 account_detail{jetstream_enabled:true,subscriptions5,imports5,stats baseline5}
    participant A as 客户端A
    participant B as 客户端B
    A->>G: SUB foo1,SUB work q1 2 → Insert×2(count7,genid+2)
    U->>S: GET /accountz?acc=$G → clients1,stats7/0/7/0/0/0/0/0
    A->>G: PUB foo x → miss cache1 fanout1；foo nm1
    U->>S: GET → 7/1/7/0/1/0/1/1
    A->>G: PUB foo y → L1命中不调Match；foo nm2
    B->>G: PUB foo z → B L1失效→cache命中(matches2,hits1,rate.5)
    U->>S: GET → clients2,7/1/7/0/2/0.5/1/1
    B->>G: SUB bar3 → Insert(count8/genid++)
    A->>G: PUB foo w → A L1失效→cache命中(matches3,hits2,rate2/3)
    U->>S: GET → 8/1/8/0/3/0.6667/1/1
    B->>G: UNSUB bar → Remove(count7,removes1；literal清cache['bar'])
    U->>S: GET → 7/1/8/1/3/0.6667/1/1
    A--xA: 断开 → RemoveBatch(foo,work)：count5,removes3,cache清,genid++；hits/matches保留
    U->>S: GET → clients1,5/0/8/3/3/0.6667/0/0
    U->>S: GET /accountz?acc=$SYS（JS on）
    S->>G: 参考 $SYS 内部 stats 启动后异步漂移（无客户端也变化）
    S-->>U: 200 动态值（本候选501，未对齐）
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP脚本
    participant M as monitor /accountz
    participant SH as ServerShared/State
    participant SL as Sublist
    Note over SH: Server::start seed=jetstream?5:4；State::new(seed)
    U->>M: GET /accountz?acc=$G（JS on）
    M->>SH: lock_state：config.jetstream&&js_api_activity? false
    SH->>SL: stats() → 5/0/5/0/0/0/0/0；clients.len0
    M->>M: json account_detail + imports(4 + JS.API.>) + jetstream_enabled true
    M-->>U: 200 JSON
    participant A as 客户端A/B
    A->>SH: SUB foo/work、PUB foo x/y、SUB bar、UNSUB bar、断开→clear_client_subs→remove_batch
    SH->>SL: S36 L1/cache/insert/remove/counters动态
    U->>M: GET /accountz?acc=$G（各状态）
    M->>SH: lock_state clients.len + stats()
    SH-->>M: 7/0/7/0/0…→…→5/0/8/3/3/0.6667/0/0
    M-->>U: 200 对应account_detail
    U->>M: GET /accountz?acc=$SYS（JS on，idle或活动后）
    M->>SH: account=="$SYS"；allowed=!config.jetstream && clients.is_empty() → false
    M-->>U: 501 account detail is not supported
    A->>SH: PUB $JS.API.STREAM.INFO.MISSING _INBOX 2 {}
    SH->>SH: handle_js_api→js_api_activity=true
    U->>M: GET /accountz?acc=$G
    M->>SH: config.jetstream&&js_api_activity → 不走G分支
    M-->>U: 501 account detail is not supported
```

## 6. 追踪与验证

| 规则 | nats-server v2.15.4 | nats-rs | 测试/证据 |
|---|---|---|---|
| JS on G baseline5/imports5 | enableJetStream安装 `$JS.API.>` import；Count/inserts5 | seed5；imports4+JS.API.> share true；jetstream_enabled true | Rust idle G；差分/互操作 idle G与include_unused；S41 `/subsz`共用seed |
| G动态L1/cache/LS | S36源码路径 | S36同一实现 | Rust两客户端全链路；差分/互操作九动态态 |
| JS on `$SYS` | 内部统计启动后异步漂移（观测5/4、6/4、6/5…） | 始终501 `account detail is not supported`，不输出固定猜测值 | Rust idle/活动后501；S40文档修正；差分不再包含SYS |
| JS on G API活动后 | 参考200动态（虚拟import fanout等） | `js_api_activity=true`→501 | Rust S39 API测试；文档明确未对齐 |
| JS off S34-S36回归 | seed4/imports4；SYS idle固定56 | 未改 | Rust/S36/S37旧差分继续通过 |
| 统计/文档同步 | v0.41.0 | 44场景/220图；Rust106；clean-test77步；Rust外部参考差分通过 | clean-test/version/Kiri |

**差分结果**：`monitoring_accountz_jetstream.py` 参考/候选 **11 事件一致**（G only）。

**HTTP interop**：参考/候选各 **11检查**（G only，完整对象）。
