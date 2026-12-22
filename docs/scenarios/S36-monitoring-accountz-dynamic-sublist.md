# S36 `/accountz?acc=$G`：发布后的动态 sublist 统计与缓存

**范围**：在 S34/S35 的账户详情基础上，补齐 **JetStream 关闭、默认单账户 `$G`、已发生客户端 PUB 或 HPUB** 时的动态 `sublist_stats`。账户详情不再以 `in_msgs == 0` 为前提；只要 JetStream 关闭，普通的客户端 SUB/UNSUB/PUB/HPUB 与断开连接都会反映在 `GET /accountz?acc=$G`（以及 `include_unused=true`）的 200 JSON 中。

> **版本演进说明**：本页（含五张图）描述 S36 的 **JetStream 关闭**动态路径（seed4/imports4）。自 v0.35.0 起该真实 sublist 动态/客户端 L1 逻辑也用于 JetStream 开启 `$G`（seed5/imports5含 `$JS.API.>`、普通应用主题），见 [S40](S40-monitoring-accountz-jetstream.md)；下文“JS on→501”仅描述 S36 当时。JS-off 路径保持不变。

对齐字段与语义（只列动态部分；账户固定字段仍见 S34/S35）：

- `client_connections`：`state.clients.len()`，即当前已连接客户端数；
- `subscriptions`：`Account.sl.Count()`，等于默认 `$G` 的四条服务导入订阅加当前客户端订阅数；
- `sublist_stats.num_subscriptions`：与 `subscriptions` 同一计数；
- `num_inserts`：初始 4 条服务导入订阅 + 每次成功的客户端 SUB（重复 SID、权限拒绝、无效主题不计）；
- `num_removes`：成功 UNSUB、自动退订（达到 `UNSUB sid max`）或断开/二次 CONNECT 批量移除的订阅数；
- `num_matches`：`Account.sl.Match` 调用次数。一次合法发布通常会调用，但同客户端的 L1 结果缓存命中会绕过它；`no_responders` 的回复主题查找会额外调用一次；
- `num_cache`：账户 sublist 前端缓存中的 literal subject 结果集数；合法但无兴趣的发布也会缓存一个空结果，无效多 token 主题（如 `foo..bar`）不会缓存；
- `cache_hit_rate`：`cache_hits / num_matches`，`num_matches == 0` 时为 0；
- `max_fanout` / `avg_fanout`：对当前每个缓存结果计算 `len(psubs) + len(qsubs)`（一个队列组只计 1，不按成员数计），`max` 为最大值，`avg = fanout 总和 / num_cache`；缓存为空或 fanout 总和为 0 时两者均为 0；
- `imports`、`name_tag`、`account_name`、`expired`、`complete`、`jetstream_enabled`、`leafnode_connections`、`update_time` 等保持 S34 投影。

**关键源码对应**：

- `server/monitor.go` `accountInfo`：`SubCnt: a.sl.Count()`、`Sublist: a.sl.Stats()`；
- `server/sublist.go`：`Sublist.Insert`（`count++`、`inserts++`、`addToCache`、`genid++`）、`removeFromCache`、`remove`（`removes++`、字面量删精确 key、通配符删覆盖 key、`genid++`）、`RemoveBatch`（清空整个 cache、逐条计数、`genid++` 一次）、`Stats`（遍历 cache 计算 max/avg fanout 和 hit rate）、`match`（合法 miss 也缓存结果；空 token 提前返回不缓存）；
- `server/client.go` `processInboundClientMsg`：先查客户端本地 `in.results`（以账户 `genid` 失效），命中不调用 `acc.sl.Match`；L1 只记录非空结果；`processSub`/`processUnsub` 维护账户 sublist；`clearAccountSubs` 使用 `RemoveBatch` 处理断开与二次 CONNECT；`subForReply` 在 `no_responders` 分支额外调用 `acc.sl.Match(reply)`。

**验证**：

- Rust 测试 **111 通过，0 失败**（v0.31.0 引入时为92；v0.32.0 +2 `/subsz`→94；v0.33.0 +2 `/jsz`→96、monitoring 13；v0.35.0 +1 accountz JS-on→97、monitoring 14；v0.37.0 +1 subsz JS-on→98、monitoring 17）：29 单元中的 `sublist` 测试增加 3 个（共 32 个库单元测试），S36 当时 monitoring 8→9；新增 `accountz_g_detail_tracks_publish_l1_cache_hits_and_removals`，并更新已有 `accountz_default_list_unknown_account_and_sys_detail_not_implemented` 为“有 PUB 后 `$G` 为 200、`$SYS` 仍 501”；
- 差分 `tests/differential/monitoring_accountz_detail.py` 扩为 **22 个归一化事件**：原 S34/S35 的空闲 `$G/$SYS` 6 事件保留，另加 `$G` 在 8 个连续状态下的 16 条事件；
- HTTP 互操作 `tests/interop/monitoring_accountz_detail.py` 扩为 **13 个检查**：原空闲 `$G/$SYS` 4 条加 subscribed-before-publish 1 条，再加 8 个动态状态检查；参考与候选均通过；
- 另外用独立参考/候选探测脚本覆盖（不作为 clean-test 产物）：同一客户端重复 PUB 的 L1 复用、第二客户端共享缓存命中、无兴趣发布的空缓存、通配符 `foo.*`/`>`、队列组（同组多成员只计 1、多个队列组分别计数）、自动退订、字面量与通配符 `UNSUB` 的缓存失效、`no_responders` 额外匹配、无效发布、多客户端断开 `RemoveBatch`。这些探测的统计输出（除故意构造错误 HPUB 的客户端断开差异外）参考与候选一致；
- 版本验证脚本自 v0.35.0 起预期 40 个场景文档、200 张 Mermaid 图（每场景 5 张，含 2 张时序图）；S36 引入时为 36/180，v0.33 时为 38/190。

**不包含 / 声明限制**：

- S36 自身仅对齐 **JetStream 关闭的默认单账户 `$G`**；JS on 后普通应用主题动态 `$G` 由 S40 扩展（API 活动后仍501）；`$SYS` JS on 原始基线见 S40，活动后动态仍501未对齐；
- `$G` 的 `imports` 仍是 S34 四条固定投影；不模拟真实 `$SYS` 服务、系统账户统计动态或导入导出动态；
- 账户 sublist 的 **1024 项缓存扫描/逐出（`reduceCacheCount` 异步降到 256）** 未实现：本实现 cache 无上限，不覆盖超过 1024 个 literal 缓存键的长期压力场景；`no_sublist_cache` 选项也未实现；
- 不覆盖多账户、operator/JWT/account resolver、routes/gateway/leafnode，以及集群内跨账户匹配统计；不覆盖 TLS/HTTPS/HTTP auth 监控、非空 topology、file/Raft 存储、MQTT、WebSocket、完整配置热重载等（见验证文档的全局未实现范围）；`/subsz` 另见 S37 的 JS-off 对齐子集（活动后 aggregate/`$SYS`、`$SYS` 详情与 JS on 仍不支持）；`/jsz` 另见 S38 的 JetStream 关闭 disabled 投影（JS on 动态详情未实现）；
- 请求/响应式 `$SYS` 服务导入触发的动态响应导入、shadow subscription、真实 `$SYS` 监控主题上的匹配不计入本场景对齐；只承诺上述默认 `$G` 普通客户端协议子集的统计一致性。

## 1. 业务流程图

```mermaid
flowchart LR
    A["单节点，JetStream 关闭，默认账户 $G"] --> B["客户端 CONNECT 后执行 SUB / UNSUB / PUB / HPUB，或断开"]
    B --> C["账户 sublist 维护：订阅计数、插入/移除计数、匹配计数、front cache"]
    C --> D["GET /accountz?acc=$G（或 include_unused=true）"]
    D --> E["200 application/json：client_connections / subscriptions 动态"]
    E --> F["sublist_stats 返回当前 num_subscriptions/num_cache/num_inserts/num_removes/num_matches/cache_hit_rate/max_fanout/avg_fanout"]
    G["已有 PUB 的 $G / 多客户端 / 断开"] -.->|"旧版本候选 501"| H["S36 起 200 动态详情（本场景）"]
    I["JetStream 开启"] --> J["候选仍 501 account detail is not supported（未对齐）"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    M["客户端命令"] --> K{"命令类型"}
    K -- "SUB" --> I1["sublist.insert：count++、inserts++、刷新被新过滤器覆盖的缓存结果、genid++"]
    K -- "UNSUB 立即 / 达上限自动退订" --> R1["sublist.remove：count--、removes++、按字面量或通配符删缓存 key、genid++"]
    K -- "断开 / 二次 CONNECT 清理" --> B1["sublist.remove_batch：逐条移除并 removes++，cache 全清空，genid++ 一次"]
    K -- "PUB / HPUB" --> L1{"客户端 L1 的 in_genid == sl.genid 且 in_results 含 subject？"}
    L1 -- "是" --> BYPASS["直接复用客户端本地结果，不调用 sl.Match，不增加账户 matches/hits"]
    L1 -- "否（genid 变化则先清空本地表）" --> SL["sl.match_subject：matches++"]
    SL --> HIT{"账户 cache 已有该 literal subject？"}
    HIT -- "是" --> CH["cache_hits++，返回缓存 MatchResult"]
    HIT -- "否" --> VAL{"主题 token 合法（无空 token）？"}
    VAL -- "否" --> EMPTY["返回空结果，不写 cache"]
    VAL -- "是" --> STORE["计算结果（可为空），写入 cache[subject]；非空结果还会写入客户端 L1"]
    CH --> OUT["publish_with_responders 按 psubs/qsubs 投递；无兴趣且 no_responders 时可能再 sl.Match(reply)"]
    STORE --> OUT
    BYPASS --> OUT
    EMPTY --> OUT
    D0["HTTP GET /accountz?acc=$G"] --> GATE{"account == $G 且 !config.jetstream？"}
    GATE -- "否" --> E501["$SYS 动态或无客户端条件不满足 → 501（未对齐部分）"]
    GATE -- "是" --> SNAP["加锁取 clients.len() 与 sublist.stats()：遍历 cache 计算 max/avg fanout；hit_rate = hits/matches"]
    SNAP --> J200["200 pretty JSON"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    CMD["客户端帧字节"] --> PARSE["解析 CONNECT / SUB / UNSUB / PUB / HPUB"]
    PARSE --> SUB["Subscription{id,client_id,sid,subject,queue,max,delivered}"]
    PARSE --> MSG["subject + reply + headers + payload"]

    SUB --> INS["Sublist.insert"] --> TRIE["token trie（psubs / qsubs）"]
    INS --> CNT["count、inserts、genid"]
    INS --> REFRESH["已有 cache[key] 中 key 被新过滤器覆盖者：从 trie 重算 MatchResult"]
    REM["UNSUB / 自动退订 / RemoveBatch"] --> COURT["count、removes、genid、cache key 删除规则"]

    MSG --> L1{"每客户端 in_results + in_genid"}
    L1 -- "命中" --> RESULT["MatchResult"]
    L1 -- "未命中" --> MATCH["Sublist.match_subject：matches++，cache lookup/cache_hits++ 或 trie 匹配后 cache.insert"]
    MATCH --> CACHE["HashMap<literal subject, MatchResult{psubs, qsubs}>"]
    MATCH --> RESULT
    TRIE --> MATCH

    RESULT --> DELIVER["psubs 逐条投递 + 每个 qsubs 队列组选一条"]
    CACHE --> STATS["stats()：num_cache=len(cache)；每个缓存项 fanout=len(psubs)+len(qsubs)；max、tot、avg；hit_rate=cache_hits/matches"]
    CNT --> STATS
    COURT --> STATS
    STATS --> JSON["account_detail.sublist_stats JSON（f64 整值按 Go 风格输出为整数；0.5/1/3 等保持最短浮点）"]
    DELIVER --> URL["VARZ/connz 共用同一 State.sublist 与订阅表"]
```

**口径**：缓存项数包含空结果缓存；`avg_fanout` 只在 fanout 总和 > 0 时除以 `num_cache`；`cache_hit_rate` 在 `num_matches > 0` 时始终为 `cache_hits / num_matches`，即使 cache 已被清空；`RemoveBatch` 会清掉其他客户端共享的缓存项但不清理其订阅。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端（原始 TCP）
    participant S as nats-server client readLoop
    participant A as Account.sl (Sublist)
    participant M as monitoring /accountz
    C->>S: CONNECT（verbose:false, headers:true）
    C->>S: SUB foo 1 / PING
    S->>A: Insert(sub foo) → count5 inserts5 addToCache(no entry) genid++
    S-->>C: PONG
    C->>S: PUB foo 1 x / PING
    S->>S: processInboundClientMsg：c.in.results 为空且 genid 不同 → 重置 L1
    S->>A: Match("foo") → matches1、miss、cache["foo"]=result、genid 仅插入时变化
    S->>S: L1 记录 foo（结果非空）
    S->>C: MSG foo 1 1 x；PONG
    C->>S: 再次 PUB foo 1 y / PING
    S->>S: c.in.genid == genid 且 L1 命中 → 不调用 A.Match（账户统计不变）
    S->>C: MSG；PONG
    participant C2 as 第二客户端
    C2->>S: CONNECT；PUB foo 1 z / PING
    S->>A: C2 L1 失效 → Match("foo") → matches2、cacheHits1、复用缓存结果
    S->>C: MSG z；S-->>C2: PONG
    C2->>S: PUB bar 1 q / PING
    S->>A: Match("bar") → matches3、miss、缓存空结果（bar 无订阅）
    S-->>C2: PONG
    C2->>S: SUB bar 1 / PING
    S->>A: Insert → count6 inserts6、addToCache 刷新 bar 结果 fanout1、genid++
    S-->>C2: PONG
    C->>S: PUB foo 1 w / PING
    S->>S: genid 已变 → 清空 C 的 L1 后重查
    S->>A: Match("foo") → matches4、cacheHits2
    S->>C: MSG w；PONG
    C2->>S: UNSUB 1 / PING
    S->>A: Remove(bar) → count5 removes1、字面量删除 cache["bar"]、genid++
    S-->>C2: PONG
    M->>A: accountInfo → a.sl.Count() / a.sl.Stats()
    A-->>M: 5 / {num_cache:1, num_matches:4, cache_hits:2, rate:0.5, fanout foo:1}
    M-->>C2: 200 account_detail.sublist_stats
    C2--xS: 关闭 TCP（此客户端已无订阅）
    C--xS: 关闭 TCP（仍有 foo 订阅）
    S->>A: clearAccountSubs → RemoveBatch([foo])：count4 removes2 cache 全清 genid++ 一次
    M->>A: Stats()
    A-->>M: {num_subscriptions:4, num_cache:0, num_inserts:6, num_removes:2, num_matches:4, cache_hit_rate:0.5, max_fanout:0, avg_fanout:0}
    M-->>C2: 若仍有 HTTP 观察者 → 200 动态详情（本图末态 client_connections=0）
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端（原始 TCP）
    participant T as client_task / protocol 解析
    participant ST as State（Mutex）
    participant SL as Sublist
    participant L as ClientRecord L1（in_genid + in_results）
    participant M as monitor_connection /accountz
    C->>T: CONNECT；SUB foo 1；PING
    T->>ST: lock_state
    T->>SL: insert(id,"foo",None) → count++ inserts++ refresh_cache(genid 未变前) genid++
    ST-->>T: 保存 Subscription、record.sids/sub_order
    T-->>C: PONG
    C->>T: PUB foo 1 x；PING
    T->>ST: publish_client_message → publish_with_responders
    ST->>SL: generation()
    ST->>L: in_genid != generation → clear()、in_genid = generation；查 in_results
    ST->>SL: match_subject("foo") → matches++；无缓存 → compute_match → cache.insert("foo")
    ST->>L: 非空结果插入 in_results
    ST->>ST: deliver 到 state.subs 中的订阅（分发 MSG）
    T-->>C: writer task 发 MSG foo 1 1 x；PONG
    C->>T: 再次 PUB foo 1 y；PING
    ST->>L: generation 相同且 in_results 含 foo → L1 hit
    ST->>SL: cached_result("foo")（克隆，不触碰 matches/cache_hits）
    T-->>C: MSG；PONG
    participant C2 as 第二客户端
    C2->>ST: CONNECT；PUB foo 1 z
    ST->>L: C2 的 in_genid=0 过期 → clear、in_genid=generation
    ST->>SL: match_subject("foo") → num_matches++，命中 cache → cache_hits++
    ST-->>C: MSG z；ST-->>C2: PONG
    C2->>ST: PUB bar 1 q
    ST->>SL: match_subject("bar") → misses，cache.insert(empty MatchResult)
    C2->>ST: SUB bar 1
    ST->>SL: insert → refresh_cache_after_insert：重算被 "bar" 覆盖的 cache["bar"]；genid++
    C->>ST: PUB foo 1 w（经过旧 L1）
    ST->>L: in_genid 过期 → clear；重新 match_subject("foo") → hit，matches4 hits2
    C2->>ST: UNSUB 1
    ST->>ST: remove_sub → SL.remove(id,"bar",None) → removes1、remove_from_cache(literal) 删 "bar"、genid++
    M->>ST: lock_state；account==" $G" 且 !config.jetstream
    ST->>SL: stats()：count、cache.len()、cache_hits/matches；遍历 cache 汇总 max/avg fanout
    SL-->>M: SublistStats
    M->>M: json_number_like_go(rate/avg)；写 200 application/json
    M-->>C2: account_detail.sublist_stats
    C2--xT: publisher.close()
    T->>ST: clear_client_subs(C2)：sub_order 空 → 不调用 remove_batch
    C--xT: subscriber.close()
    T->>ST: clear_client_subs(C)：收集 foo → SL.remove_batch → count4 removes2 cache.clear genid++ once
    M->>SL: stats()
    SL-->>M: {4,0,6,2,4,0.5,0,0}
    M-->>C2: 200 /accountz?acc=$G（末态 client_connections=0）
```

## 6. 追踪与验证

| 规则 | nats-server v2.15.4 | nats-rs | 测试 / 证据 |
|---|---|---|---|
| `$G` 有发布/多客户端后仍返回详情 | `HandleAccountz` → `accountInfo` → `AccountDetail`（JetStream 关闭） | `/accountz`：`account == "$G" && !config.jetstream` 即构造详情，不再要求 `in_msgs == 0` | Rust 14 monitoring（空闲/订阅未发布/发布后/动态缓存 + S37 两测试）；差分 22 事件含 8 动态状态 |
| 订阅与插入计数 | `Insert`: `count++`, `inserts++`；初始 4 条 `$SYS` 服务导入 | `State::new` 调 `seed_virtual_subscriptions(4)`；`ClientRecord.sids` 每次成功 SUB 对应 `Sublist.insert` | Rust 单元 `stats_follow_upstream_cache_insert_remove_accounting`；monitoring 5→6→… |
| match/cache 计数与空结果缓存 | `match`: `atomic.AddUint64(&s.matches,1)`；合法 miss 写入 `cache[subject]`（含空结果）；cache hit 增 `cacheHits` | `Sublist.match_subject`: `matches++`；合法 miss `cache.insert`；hit `cache_hits++` 并克隆缓存结果；无效 token 直接返回不缓存 | 差分事务 `after-pub-once`/`after-no-interest-pub`/`after-pub-following-insert`；Rust 测试 `cache_hit_rate`/`avg_fanout` 0.5 与 1/3 |
| 客户端 L1 结果缓存 | `processInboundClientMsg`: `c.in.genid == genid && c.in.results[subject]` 命中则跳过 `acc.sl.Match`；只记录非空结果 | `publish_with_responders`: `ClientRecord.in_genid/in_results`，genid 过期清空；命中用 `cached_result()` 不增计数 | Rust `accountz_g_detail_tracks_publish_l1_cache_hits_and_removals`（重复 PUB 统计不变后第二客户端 hit）；差分 `after-pub-same-client-l1` |
| 插入刷新缓存与 genid 失效 | `Insert` → `addToCache` 更新已有缓存结果，`genid++` | `insert` → `refresh_cache_after_insert` 从 trie 重算被覆盖 key；`genid++`；L1 下次发布因 genid 变化失效 | Rust monitoring `after-subscribe-bar` 后 `after-pub-following-insert`；差分 `after-subscribe-bar`/`after-pub-following-insert` |
| 单条移除与字面量/通配符缓存失效 | `Remove`: `removes++`；`removeFromCache` 字面量删该 key、通配符删所有被匹配 key；`genid++` | `Sublist.remove` 成功才计数；`remove_from_cache` 用 `subject_is_literal` 或 `literal_matches_filter` 删 key；`genid++` | Rust monitoring `after-unsub-bar`；单元 `stats_follow_upstream_cache_insert_remove_accounting`；独立探测 `unsub wildcard`/`unsub one of two` |
| 断开/二次 CONNECT 的批量移除 | `clearAccountSubs` → `RemoveBatch`：逐条 `remove`，`cache=nil` 清空后重建，`genid++` 一次 | `clear_client_subs` 收集 `sub_order` 后 `Sublist.remove_batch`：逐条移除计数、`cache.clear()`、`genid++` 一次；空批不改变 | Rust monitoring 末态 removes2/cache0/avg0；差分 `after-disconnect-remove-batch`；独立探测多客户端断开 |
| fanout 统计与队列组 | `Stats` 遍历 cache，`l=len(psubs)+len(qsubs)`，`maxFanout`、`totFanout/cacheCnt`、`cacheHits/matches` | `Sublist.stats` 遍历 `cache` 用 `MatchResult::fanout`；队列组在 `MatchResult.qsubs` 中按 queue name 合并；返回 `SublistStats` | 单元 queue 合并与统计测试；独立探测 queue q1/q2/plain 得 fanout3、两 queue 成员同组 fanout1；Rust monitoring max1/avg1 |
| f64 JSON 形态与零值 | Go `encoding/json` 输出 `1`、`0`、`0.5`、`0.3333333333333333` | `json_number_like_go`: 有限非负整数值输出 JSON 整数，其余最短 f64 | 参考/候选 report JSON 完整相等（22 事件）；HTTP interop 13 检查 |
| `cache > 1024` 的扫描逐出 | `match` 在 `n > slCacheMax` 时异步 `reduceCacheCount` 降到 256 | **未实现**（cache 无上限） | 不在 S36 对齐范围；见上“不包含 / 声明限制” |

**差分结果**：`tests/differential/monitoring_accountz_detail.py` 共 **22 个归一化事件**一致：原空闲 `$G`/`$SYS` 各两路径 4 条 + subscribed-before-publish `$G` 两路径 2 条 + S36 八个状态（`after-pub-once`、`after-pub-same-client-l1`、`after-second-client-cache-hit`、`after-no-interest-pub`、`after-subscribe-bar`、`after-pub-following-insert`、`after-unsub-bar`、`after-disconnect-remove-batch`）各两条。

**HTTP 互操作**：`tests/interop/monitoring_accountz_detail.py` 参考与候选均通过 **13 个检查**：4 个空闲 `$G/$SYS`、1 个 subscribed-before-publish、8 个 S36 动态状态；逐项断言 status、Content-Type、client_connections、subscriptions、完整 sublist_stats 字典（含浮点 1/3 与 0.5）。
