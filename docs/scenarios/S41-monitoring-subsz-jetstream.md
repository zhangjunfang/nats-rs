# S41 `/subsz`：JetStream 开启的 `$G` 动态统计与订阅详情

**范围**：在 S37（JetStream 关闭）与 S40（JetStream 开启 `$G` seed5/imports5）基础上，补齐 JetStream 开启时 `/subsz?acc=$G` 的 `subs=false` 聚合统计与 `subs=1` 订阅详情（普通应用主题客户端操作）。上游：`server/monitor.go` `HandleSubsz`/`Subsz`；`server/accounts.go` `$G` JetStream service import；`server/jetstream.go` `enableJetStream` 给 `$G` 安装 `$JS.API.>`；`server/sublist.go` `Stats`/`localSubs`；`server/client.go` SUB/UNSUB/L1/RemoveBatch（S36/S40）。

## 已对齐行为

- 启动：`ServerConfig.jetstream=true` → `g_sublist_seed=5`；`$G` sublist baseline stats `5/0/5/0/0/0/0/0`。
- `GET /subsz?acc=$G`（`subs=false`）JetStream on：
  - idle 返回 stats baseline、`total=0`、`offset/limit` 按 S37 规范化，无 `subscriptions_list`；
  - 客户端普通 SUB/PUB/UNSUB/断开后返回 S40/S36 的真实 `$G` stats；`js_api_activity=true` 时明确 **501** `subsz is not supported in this state`（API/系统主题虚拟 import fanout 不建模）。
- `GET /subsz?subs=1&acc=$G` JetStream on：
  - 内部服务导入 **5** 条固定投影（`cid:4`、`msgs:0`、`account/account_tag:"$G"`、按 `(cid,sid字符串,subject)` 排序）：
    - sid1 `$SYS.REQ.ACCOUNT.PING.CONNZ`
    - sid2 `$SYS.REQ.SERVER.PING.CONNZ`
    - sid3 `$SYS.REQ.ACCOUNT.PING.STATZ`
    - sid4 `$SYS.REQ.USER.INFO`
    - **sid5 `$JS.API.>`**（JetStream 新增；与 S40 `/accountz` 的第五 import 对应）
  - 客户端详情沿用 S37：`cid=原始ClientShared.id+5`、`sid` 原文、`subject` 原文、`msgs=delivered`、`max`仅在>0、`qgroup`仅队列；`test`合法literal过滤（如 `foo`/`work`/`bar.x`）、`offset/limit`分页、`total`过滤后计数、空页省略列表；
  - 参考内部 account client cid 可能因启动顺序为3或4；差分/互操作只将 cid<5 的内部详情规范为4，外部客户端 cid（首个5）与其余字段精确比较。
- 差分覆盖状态（`subs=1&acc=$G`，工作负载为 `SUB foo 1`、`SUB work q1 2`）：

| 状态 | num_subscriptions | num_cache | num_inserts | num_removes | num_matches | cache_hit_rate | max/avg fanout | total | 详情要点 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| idle | 5 | 0 | 5 | 0 | 0 | 0 | 0/0 | 5 | 5 条内部导入（含 `$JS.API.>` sid5） |
| after-subs | 7 | 0 | 7 | 0 | 0 | 0 | 0/0 | 7 | 内部5 + foo sid1 cid5 + work q1 sid2 cid5 |
| after-first-pub foo | 7 | 1 | 7 | 0 | 1 | 0 | 1/1 | 7 | foo msgs1；work msgs0 qgroup q1；JS.API msgs0 |
| after-second-pub foo | 7 | 1 | 7 | 0 | 1 | 0 | 1/1 | 7 | 同客户端 L1 命中，matches不增；foo msgs2 |
| after-unsub foo | 6 | 0 | 7 | 1 | 1 | 0 | 0/0 | 6 | foo 移除并清 literal cache；仅 work+内部5 |
| after-close | 5 | 0 | 7 | 2 | 1 | 0 | 0/0 | 5 | RemoveBatch 清整个 cache，仅内部5；matches/inserts历史保留 |

- 其它已对齐：
  - `offset=1&limit=6` idle → total5、列表 sid2..5（4条）；`test=foo` idle → total0无列表；`offset=-3&limit=0` → offset0/limit1024；`subs=1&acc=BAD` → 全零 stats、total0；
  - after-subs `offset=4&limit=10` → total7、列表为 `$JS.API.>`（cid4 sid5）、foo、work；
  - after-first-pub `test=foo` → total1 列表 foo msgs1；`test=work` → total1 列表 work qgroup q1 msgs0。
- **JS-on `$SYS` / 聚合 / `subs=1&acc=$SYS` 明确501**：参考 `$SYS` 内部统计在 JetStream 启动后即使没有客户端活动也会异步漂移（见 S40 修正记录：观测 5/4、6/4、6/5 等），因此不输出固定猜测投影。
- JS off S37 路径保持：seed4、`subs=1&acc=$G` 内部4条、无 `$JS.API.>`；JS-off `$SYS`/聚合原始 baseline 56/60订阅仍支持。

## 验证

- Rust 总 **114 通过，0 失败**（库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring **17** + JetStream20）；新增 `subsz_jetstream_on_g_details_and_sys_aggregate_unsupported`：
  - idle G stats/details5（含 `$JS.API.>` sid5/cid4）、page/test/offset；
  - A 客户端 SUB foo/work、首次/第二次 PUB foo、test过滤、UNSUB、断开后 stats/details 全链路，对应上表；
  - JS-on `/subsz`、`/subsz?acc=$SYS`、`/subsz?subs=1&acc=$SYS`（idle 与活动后）均501；未知账户仍200零投影；
  - S39 API活动测试额外断言 `/subsz?acc=$G` 返回501；
- 差分 `tests/differential/monitoring_subsz_jetstream.py`：参考/候选 **19 个归一化事件一致**（idle 6：idle-stats,idle-details,idle-page,idle-test-miss,idle-offset-limit-defaults,idle-unknown；after-subs 3；after-first-pub 4；after-second 2；after-unsub 2；after-close 2；合计19）；normalize server_id/now、cid<5→4；其余完整 JSON 精确；
- HTTP interop `tests/interop/monitoring_subsz_jetstream.py`：参考/候选各通过 **19 个检查**，对每事件断言完整8项 stats、total/offset/limit、完整 `subscriptions_list` 对象（cid/sid/subject/qgroup/msgs/account等）；
- 参考探测（不入库）同时观察 JS-on `$SYS` 漂移；定位到固定投影不稳定后从候选与测试中移除，而非容忍 flake；
- clean-test **77步**（S41自身第69/70步、日志98–100；v0.38新增S42第71/72步/日志101–103；第68 Kiri步骤现9检查）：当前证据 `artifacts/verification/v0.52.0/`；版本检查 **44 场景/220 图**。

## 不包含 / 明确未对齐

- 仅 JetStream on、`$G`、普通应用主题（foo/work/bar.* 等）且从未处理 `$JS.API.*`；真实 `$JS.API.>` 虚拟import在 API/系统主题上的 fanout、响应、shadow 未建模；`State.js_api_activity=true` 后 `/subsz?acc=$G` 明确501（参考200动态）；
- JS-on `$SYS`、无acc聚合及 `$SYS` 详情始终501；参考启动后/后台异步内部统计漂移不模拟；JS off S37 的 raw baseline 仅限制无客户端活动；
- `subs=1&acc=$G` 的5条内部导入是固定投影：cid4、sid1..5、msgs0；不模拟真实系统服务请求递增其 msgs 或响应导入；
- 有 stream/API活动的 `/jsz`、真实 stream/consumer 详情、多账户、routes/gateway/leafnode、file/Raft/集群、MQTT/WebSocket、nkey/JWT/operator、HTTP auth/HTTPS、完整配置热重载等仍未实现（见验证文档）。

## 1. 业务流程图

```mermaid
flowchart LR
    A["GET /subsz?acc=$G&subs=0/1（JetStream on，应用主题）"] --> B["$G sublist seed5：默认4导入 + $JS.API.>"]
    B --> C{"subs?"}
    C -- "false" --> D["200：真实 $G SublistStats + total0 + offset/limit"]
    C -- "true" --> E["200：stats + subscriptions_list（内部5条 cid4 sid1..5 含 $JS.API.> + 客户端详情）"]
    E --> F["test过滤→(cid,sid字符串,subject)排序→total→分页；qgroup/max条件输出；msgs=delivered"]
    G["客户端普通 SUB/PUB/L1/UNSUB/RemoveBatch"] --> B
    H["曾处理 $JS.API.* / js_api_activity=true"] --> X["501 subsz is not supported in this state（未对齐动态API import）"]
    I["JS on $SYS / 无acc聚合 / acc=$SYS subs=1"] --> Y["501 subsz is not supported in this state（参考内部系统统计异步漂移，未对齐）"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    S(["GET /subsz?"]) --> P["S37 参数校验：subs/offset/limit/test；规范化 offset/max(0), limit<=0→1024"]
    P --> SUB{"subs true?"}
    SUB -- "true" --> AG{"acc == $G?"}
    AG -- "否，未知非空" --> Z["zero stats,total0,无列表"]
    AG -- "否，$SYS/空/JS on限制" --> U501["501"]
    AG -- "是" --> LOCK["lock_state：if jetstream && js_api_activity → Err501"]
    LOCK --> DEETS["stats=state.sublist.stats(); details=virtual_g_sub_details(jetstream)（4或5条）+ live client subs"]
    DEETS --> FILTER["if test: subject_matches_filter(test,subject)"] --> SORT["sort_by (cid,&sid,&subject); total=len"]
    SORT --> PAG["minoffset/maxoffset切片；非空→subscriptions_list"]
    SUB -- "false" --> AG2{"acc"}
    AG2 -- "$G" --> G1["lock_state；if jetstream && js_api_activity→501；stats=sublist.stats()"]
    AG2 -- "$SYS/空 且 JS off" --> OFF["g_sublist_is_pristine(4) ? idle_sys/aggregate56/60 :501"]
    AG2 -- "$SYS/空 且 JS on" --> U501
    AG2 -- "未知非空" --> Z
    G1 --> OUT["JSON: server_id,now + stats8 + total + offset + limit (+list)"]
    FILTER --> OUT
    OFF --> OUT
    PAG --> OUT
    Z --> OUT
```

## 3. 数据流程图

```mermaid
flowchart LR
    CFG["config.jetstream=true"] --> SEED["Server::start seed5 → Sublist count/inserts/genid baseline5"]
    SEED --> SL["State.sublist：trie/cache/counters/matches/hits"]
    CMD["客户端 SUB foo/work、PUB foo x/y、UNSUB foo、断开"] --> SL
    SL --> STATS["sublist.stats()"]
    SL --> LIVE["state.subs live：Subscription{sid,subject,queue,delivered,max,client_id}"]
    JET["config.jetstream"] --> VIRT["virtual_g_sub_details(true)：4条默认 + sid5 $JS.API.>（cid4,msgs0）"]
    VIRT --> DETAILS["details = 内部5 + Live clients(cid=client.id+5,msgs=delivered,qgroup,max?)"]
    LIVE --> DETAILS
    DETAILS --> FILTER["test过滤（subject_matches_filter）"] --> SORT["(cid,sid str,subject)排序；total"]
    SORT --> PAGE["offset/limit分页；Vec<SubszDetail> serde JSON（qgroup/max省略规则）"]
    STATS --> JSON["{server_id,now,stats8,total,offset,limit,subscriptions_list?}"]
    PAGE --> JSON
    JSON --> RESP["200 application/json pretty"]
    API["handle_js_api → State.js_api_activity=true"] --> GUARD["G paths返回501"]
    REFDRIFT["参考 $SYS 内部异步统计漂移"] --> GUARD2["JS-on $SYS/aggregate返回501（不猜测）"]
```

**口径**：

- `num_subscriptions`/`num_inserts`/`num_matches`等的真实动态与 S40 `/accountz?acc=$G` 同一份 `State.sublist`；`subs=false` 的 `total` 恒为0（参考只在详情分支写 total）；
- `subs=1` 的 total 是 test 过滤后详情数；5条内部投影始终计入总数（除非 test 不匹配它们，如 `foo`/`work`）；
- 内部 `$JS.API.>` 是 virtual 条目，不参与 Rust trie 实际匹配；普通 foo/work 发布 fanout1，只有 API/系统主题会匹配参考虚拟导入（未对齐，API活动后501）；
- `UNSUB foo` 清空 literal cache，`avg/max fanout`归0；`cache_hit_rate=0` 因 matches1/hits0；断开后 `inserts7,removes2,matches1` 历史保留，sub回到5。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 脚本
    participant H as HandleSubsz/Subsz
    participant G as Account $G / sl
    U->>H: GET /subsz?subs=1&acc=$G（JS on）
    H->>H: httpReqStats++；decode subs=true offset/limit/test
    H->>G: sl.Stats() + localSubs(false)
    G-->>H: Stats5/0/5/0/0/0/0/0；内部 imports5：4默认 + sid5 $JS.API.>（account client cid3/4）
    H->>H: newSubDetail各订阅（cid/sid/subject/msgs/max/qgroup/account）；排序(cid,sid,subject)
    H-->>U: 200 stats+total5+subscriptions_list[5]
    participant C as 客户端
    C->>G: SUB foo 1；SUB work q1 2 → Insert×2（count/inserts7）
    U->>H: GET /subsz?subs=1&acc=$G
    H-->>U: 200 total7：内部5 + cid5 sid1 foo + cid5 sid2 work qgroup q1
    C->>G: PUB foo x → Match foo miss cache fanout1→foo nm1
    U->>H: GET /subsz?acc=$G
    H-->>U: 200 stats7/1/7/0/1/0/1/1,total0
    U->>H: GET /subsz?subs=1&acc=$G&test=foo
    H-->>U: 200 total1 仅 foo cid5 sid1 msgs1
    U->>H: GET /subsz?subs=1&acc=$G&test=work
    H-->>U: 200 total1 仅 work qgroup q1 msgs0
    C->>G: PUB foo y → L1命中不调Match；foo nm2
    U->>H: GET /subsz?subs=1&acc=$G
    H-->>U: 200 stats不变（matches1/cache1/fanout1），foo msgs2
    C->>G: UNSUB foo → Remove(foo)（count6,removes1；literal删cache['foo']）
    U->>H: GET /subsz?acc=$G
    H-->>U: 200 stats6/0/7/1/1/0/0/0,total0
    C--xA: 关闭连接 → RemoveBatch(work)（count5,removes2,cache清）
    U->>H: GET /subsz?subs=1&acc=$G
    H-->>U: 200 stats5/0/7/2/1/0/0/0,total5，仅内部5含 $JS.API.>
    U->>H: GET /subsz?acc=$SYS / GET /subsz（JS on）
    H->>G: $SYS 异步内部计数漂移（5/4、6/4、6/5…）；聚合随之
    H-->>U: 200 动态值（候选未实现，返回501）
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 脚本
    participant M as monitor /subsz
    participant S as subsz_json
    participant ST as State（Mutex）
    participant SL as Sublist
    U->>M: GET /subsz?subs=1&acc=$G（JS on）
    M->>M: count_http_request("/subsz")
    M->>S: subsz_json(shared,&query)
    S->>S: decode subs/offset/limit/test；offset=max(0),limit<=0?1024
    S->>ST: lock_state：jetstream && js_api_activity?（false）
    ST->>SL: stats() → 5/0/5/0/0/0/0/0
    S->>S: g_subsz_details(&state, true)=virtual_g_sub_details(true)（sid1..5 cid4）+state.subs live
    S->>S: drop(state)；test retain；sort_by(cid,&sid,&subject)；total5；切片
    S-->>M: Ok(Value)
    M-->>U: 200 application/json pretty
    participant C as Client（Rust tests/raw）
    C->>ST: SUB foo1 / SUB work q1 2 / PUB foo x
    ST->>SL: insert×2、match foo miss cache1 fanout1、deliver foo msgs1
    U->>M: GET /subsz?acc=$G
    M->>S: stats() → 7/1/7/0/1/0/1/1；total0
    M-->>U: 200 JSON
    C->>ST: PUB foo y（同客户端L1） / UNSUB foo / 断开 RemoveBatch
    ST->>SL: L1跳过Match；msg2；Remove字面量清cache；RemoveBatch清cache removes2
    U->>M: GET /subsz?subs=1&acc=$G
    S->>ST: stats+details → 内部5（含JS.API sid5,msgs0）+work q1; stats5/0/7/2/1/0/0/0
    M-->>U: 200 total5
    U->>M: GET /subsz?acc=$G（API活动后：State.js_api_activity=true）
    S-->>M: Err(501,"subsz is not supported in this state")
    M-->>U: 501 text/plain
    U->>M: GET /subsz?acc=$SYS 或 /subsz（JS on）
    S->>S: subscriptions=false 分支 $SYS/空且 jetstream → Err501
    M-->>U: 501 text/plain（不输出漂移的固定猜测值）
```

## 6. 追踪与验证

| 规则 | nats-server v2.15.4 | nats-rs | 测试 / 证据 |
|---|---|---|---|
| JS on G baseline5 | enableJetStream 添加 `$JS.API.>` import → sl5/inserts5 | seed5；subsz G stats真实Sublist | Rust idle；差分/互操作 idle stats/details；S40同一seed |
| 内部5条详情 | localSubs 含 sid1..4 默认 + sid5 `$JS.API.>`，internal account client cid（3/4不稳定） | `virtual_g_sub_details(true)` 固定5条cid4；normalize cid<5→4 | Rust完整列表；差分/互操作 idle-details/page；Kiri `subsz-g-jetstream-on-stats` |
| 客户端详情/排序/分页/test | newSubDetail字段、cmp cid/sid/subject、matchLiteral过滤、offset/limit | S37同实现，cid=client.id+5，qgroup/max条件省略，test过滤后total | Rust after-subs/page/test；差分/互操作19事件完整对象 |
| G stats动态/L1/RemoveBatch | S36/S40 同源 | 与S40共享State.sublist；S41读取stats | Rust全链路；差分after-first/second/unsub/close stats |
| JS-on SYS/aggregate | 参考内部统计异步漂移（无客户端也5/4→6/4→6/5…） | 明确501 `subsz is not supported in this state` | Rust idle/after activity 501；S40修正记录；不纳入差分 |
| JS-on G API活动后 | 参考200动态（JS API虚拟import fanout等） | `js_activity=true`→501 | Rust S39 API测试 `subsz?acc=$G` 501；未对齐 |
| JS off S37回归 | seed4/内部4条/per-account baseline | 未变 | Rust/S37旧差分40事件仍通过 |
| 跨工具回归 | Kiri容器 / WSL clean | 候选与官方nats2.15.4容器Kiri 9检查 | `kiri-smoke-report.json`、`97-kiri-smoke.log` |

**差分结果**：`tests/differential/monitoring_subsz_jetstream.py` 参考/候选 **19 个归一化事件一致**（G only；仅server_id/now与内部cid 3/4→4归一化）。

**HTTP interop**：`tests/interop/monitoring_subsz_jetstream.py` 参考/候选各通过 **19 个检查**（G only，完整stats/详情/错误）。
