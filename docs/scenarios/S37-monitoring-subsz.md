# S37 `/subsz`：统计聚合、订阅详情与查询校验子集

**范围**：补齐 nats-server v2.15.4 的 `GET /subsz` 在 **单节点、明文 HTTP、JetStream 关闭、默认单账户** 下的已声明对齐子集。来源为 `server/monitor.go` 的 `Subsz`/`HandleSubsz`（v2.15.4 新增 `SubszOptions.{Offset,Limit,Subscriptions,Account,Test}` 与 `SubDetail` 字段）及 `server/sublist.go` 的 `Stats`、`localSubs`。

## 对齐行为

- 路径 `/subsz`；每个请求（包括随后 400 或 501 的请求）先把 `http_req_stats["/subsz"]` 加一，与 `HandleSubsz` 在参数解析前计数的顺序一致。
- 查询参数：
  - `subs`：Go `decodeBool` 语义。缺省或空字符串 `subs=` 为 false；接受 `1/t/T/TRUE/true/True` 与 `0/f/F/FALSE/false/False`；其它值返回 400 `text/plain; charset=utf-8`，正文 `Error decoding boolean for 'subs': strconv.ParseBool: parsing "<value>": invalid syntax`；
  - `offset`、`limit`：Go `decodeInt`/`strconv.Atoi` 语义。缺省或空字符串为 0；非法整数返回 400 `Error decoding int for '<key>': strconv.Atoi: parsing "<value>": invalid syntax`；溢出返回相同前缀且原因为 `value out of range`；
  - `offset < 0` 归一化为 0；`limit <= 0` 归一化为 1024（`DefaultSubListSize`）；响应回显归一化后的 `offset`/`limit`；
  - `test`：非空时必须通过 `IsValidLiteralSubject`；`foo.*`、`foo..bar` 等返回 400 纯文本 `invalid test subject, must be valid publish subject: <value>`。合法 literal 仅过滤详情列表（`matchLiteral(test, subscription.subject)`，即 `subject_matches_filter`）；`subs=false` 时仍校验但不改变统计/分页字段。
- 响应 JSON 字段：`server_id: string`、`now: RFC3339 UTC`、嵌入的 `SublistStats`（`num_subscriptions/num_cache/num_inserts/num_removes/num_matches/cache_hit_rate/max_fanout/avg_fanout`，Go 最短浮点 JSON 形态）、`total: int`、`offset: int`、`limit: int`；详情非空时才有 `subscriptions_list`。

### 已对齐的投影矩阵

| 请求形态 | 候选行为（JS off） | 参考行为 |
|---|---|---|
| `subs=false`（缺省/0/false/空）且 `acc=$G` | 200：`$G` 真实 `SublistStats`（与 S36 同一份 sublist）；`total=0`，无详情列表 | 相同 |
| 同上且 `acc` 为未知账户（如 `BAD`） | 200：全零 `SublistStats`（8 字段 0），`total=0`，无列表；保留归一化的 offset/limit | 相同（过滤后无账户） |
| 同上且 `acc=$SYS` 或 `acc` 缺省，**原始基线** | 200：`$SYS` `56/4/56/0/5/0.2/1/0.75` 或 `$G+$SYS` 聚合 `60/4/60/0/5/0.2/1/0.75`；`total=0` | 相同（仅无客户端 PUB/SUB 活动前） |
| `subs=true/1` 且 `acc=$G` | 200：`$G` 实时 stats + `subscriptions_list`（内部 4 条固定服务导入详情 + 客户端真实订阅）；`total` 为过滤后详情数，按 `(cid,sid 字符串,subject)` 排序并分页 | 相同（JS off，本场景覆盖的普通客户端/服务导入 `msgs=0`） |
| `subs=true` 且 `acc` 未知账户 | 200：全零 stats、`total=0`、无列表，回显查询 offset/limit | 相同 |
| `subs`/`offset`/`limit`/`test` 非法 | 400 `text/plain; charset=utf-8` 精确 Go 文案 | 相同 |
| 任意 `acc` 过滤无匹配 | 即使 `subs=true` 也是 200 全零 stats，无列表 | 相同 |

**详情字段**：

- 内部 4 条服务导入详情固定在 `acc=$G` 列表前部（规范化 cid=4）：`sid=1 subject=$SYS.REQ.ACCOUNT.PING.CONNZ`、`sid=2 subject=$SYS.REQ.SERVER.PING.CONNZ`、`sid=3 subject=$SYS.REQ.ACCOUNT.PING.STATZ`、`sid=4 subject=$SYS.REQ.USER.INFO`；每条 `account/account_tag="$G"`、`msgs=0`，无 `qgroup`/`max`。**参考不稳定项**：参考这 4 条内部订阅所属的内部 account client cid 取决于启动 goroutine 顺序，实测在干净/负载运行中为 **3**、本机探测为 **4**；外部客户端首个 cid 始终为 5。因此差分/互操作规范化函数只把 subject 以 `$SYS.REQ.` 开头的内部详情 cid 规范为 4，外部客户端 cid 不做归一化；候选固定输出 cid=4；
- 客户端订阅：`account/account_tag="$G"`、`cid = 原始 Rust ClientShared.id + 5`（参考启动时有 4 个内部客户端先占用 cid，首个外部客户端为 5，之后每次 accept 递增；`State.next_cid` 从 0 递增）、`sid` 为客户端 SID 原文字符串、`subject` 为订阅过滤器原文、`msgs = subscription.delivered`、`max` 仅在 UNSUB 已设置且 `max>0` 时输出、`qgroup` 仅队列订阅输出；字段省略规则分别对应 Go `omitempty`；
- 排序：`(cid 数值, sid 字符串字典序, subject)`。例如同一客户端的 `sid="1","10","2"` 顺序为 `1,10,2`，不是数值顺序；
- 分页：先按 `acc` 收集、按 `test` 过滤、排序，`total = len(filtered)`；`minoff = min(max(offset,0), total)`；`maxoff = minoff + min(limit, total-minoff)`；切片为空时省略 `subscriptions_list`，`total` 仍为过滤后总数。`offset=99` 超过 `total` 时返回空页但保留 `offset:99`；`offset<0` 回 0；`limit<=0` 回 1024；
- `msgs` 随实际投递递增（普通、队列选中、通配符订阅）；达到 `UNSUB sid max` 上限的那条先收最后一条消息，再自动退订并从列表消失、`num_removes++`；`UNSUB sid max` 且 `max>已投递数` 只更新 `max`，订阅保留；
- 断开连接/二次 CONNECT 触发 `RemoveBatch`：剩余客户端订阅消失、详情只剩 4 条内部项、整个 `$G` 前缓存清空、`num_removes` 增加剩余订阅数、`num_matches` 与 `cache_hit_rate` 保持历史值，`max_fanout/avg_fanout` 因缓存清空归 0。

## 验证

- Rust 总 **110 通过，0 失败**（库单元 32 + core15 + governance8 + authorization6 + TLS3 + monitoring **17** + JetStream20；v0.32.0 时为94/11）；新增：
  - `subsz_pristine_aggregates_query_validation_and_g_details`：基线 aggregate/`$G`/`$SYS`、4 条内部详情、`test` 未命中空列表、未知账户零投影与 offset/limit、空参数、负数/默认值、6 种 400 文案、`varz.http_req_stats["/subsz"]` 计数（16）；
  - `subsz_g_tracks_live_subscriptions_messages_filters_and_removals`：多 SID/队列/UNSUB max 详情排序、`qgroup`/`max`/`msgs` 字段、`test` 过滤、`subs=true` 与编码值、分页/负值/超出末页、无匹配；首次 PUB 缓存 miss 与 fanout3、第二次同客户端 L1 命中与 sid1 达上限自动退订、通配符 `bar.*` 投递、`UNSUB 10 100` 保留 max100、`RemoveBatch` 后统计/详情终态；并断言不支持状态返回 501 文案与未知账户仍为 200 零投影；
- 差分 `tests/differential/monitoring_subsz.py`：**40 个归一化事件一致**（仅比较已对齐子集；`server_id/now` 归一化；参考内部 4 条 `$SYS.REQ.*` 详情的 cid 3/4 不稳定，规范化为 4；外部客户端 cid、msgs、max、排序等保持精确；每次 HTTP 路径/标签、状态码、Content-Type、完整 JSON 或错误原文参与比较）。覆盖基线 3 个投影、内部详情、20 个查询/校验事件、客户端订阅详情（排序、test、分页、encoding）、首次/第二次 PUB、bar.*、UNSUB max100、断开终态；
- HTTP interop `tests/interop/monitoring_subsz.py`：复用同一受控 40 事件会话，对参考与候选分别断言 **40 个检查**（与事件一一对应）：完整 8 项 `SublistStats`、`total/offset/limit`、完整 `subscriptions_list` 精确对象（含省略字段）、400 原文；参考/候选均 PASS；
- 额外独立探测（不入库）覆盖：`test=bar.xyz` 仍匹配 `bar.*`、`test=nomatch`、`qgroup`、`max` 字段显示/省略、negative/zero/large offset/limit、URL 编码的 `$G`/`.*`、未知账户带分页、`subs` 大小写变体、`$SYS`/聚合在客户端活动前后的参考漂移（用于确定明确未对齐边界）；
- clean-test 当前共 **77 步**（S37 引入时为 61 步；S38 增加 88–90 日志；S39 增加 91–93 日志；S40 增加 94–96 日志；v0.36 Kiri 为第68步/97日志，v0.37 更新为9检查；S41 增加第69/70步/日志98–100；S42 增加第71/72步/日志101–103）；S37 差分日志 `85-monitoring-subsz-differential.log`，interop 候选/参考日志 `86/87-interop-monitoring-subsz-*.log`；证据目录 `artifacts/verification/v0.32.0/`（S37 版本）；当前版本检查 40 场景/200 图。

## 不包含 / 明确未对齐（不计为一致）

- `/subsz` 的 `acc=$G` 路径仅在 **JetStream 关闭**时对齐；JetStream 开启时返回 501 `subsz is not supported in this state`（参考 200 动态详情）；
- 聚合（无 `acc`）与 `acc=$SYS` 仅在**原始基线**对齐：只要 `$G` sublist 发生过任何客户端 `PUB/SUB` 活动（`matches/cache/inserts` 改变），真实 `$SYS` 账户的 matches/cache 会随内部系统事件变化，候选未模拟该动态，返回 **501**；连接后仅 PING/空闲（未 PUB/SUB）仍属于基线；
- `subs=1` 的 `$SYS` 详情与无 `acc` 聚合详情始终返回 501：参考包含真实系统/账户内部客户端、随机 inbox、基于 server id 的动态 SID 与 56 条内部订阅；候选未实现；JetStream 开启时 `$G` 详情也 501；
- `acc=$G&subs=1` 的 4 条内部服务导入详情为固定投影（候选 cid4、sid1..4、`msgs=0`；参考内部 cid 3/4 不稳定，比较时规范为4）；不模拟向 `$SYS.REQ.*` 发起真实服务请求时其 `msgs`/响应导入/shadow 订阅的变化；只覆盖 `foo/bar.*/work` 等普通客户端主题；
- 客户端 cid 偏移 +5 只适用于默认 JS-off 单节点启动（4 个内部客户端）；不覆盖多账户、routes/gateway/leafnode、operator/JWT、file/Raft/集群；
- `/jsz` 另见 S38：仅对齐 JetStream 关闭的 disabled 投影与查询校验，JS on 动态详情仍未实现；非空 topology、HTTP auth/HTTPS、MQTT/WebSocket、nkey/JWT/operator、完整配置/热重载等全局未实现项仍缺（见 `docs/verification.md`）。

## 1. 业务流程图

```mermaid
flowchart LR
    A["运维/监控客户端 GET /subsz?..."] --> B{"查询校验"}
    B -- "subs/offset/limit 非法或 test 非 literal" --> E400["400 text/plain Go 精确文案；http_req_stats[/subsz] 已 +1"]
    B -- "合法" --> C{"subs=true/1?"}
    C -- "否" --> D1{"acc"}
    D1 -- "$G 且 JS off" --> R1["200：$G 真实 SublistStats + total0 + offset/limit"]
    D1 -- "未知账户" --> R0["200：全零 stats + total0 + offset/limit"]
    D1 -- "$SYS 或空 acc 且原始基线" --> R2["200：$SYS 或聚合基线 stats"]
    D1 -- "$SYS 或空 acc 非基线 / $G JS on" --> E501["501 subsz is not supported in this state（未对齐）"]
    C -- "是" --> F{"acc"}
    F -- "$G 且 JS off" --> R3["200：$G 实时 stats + 内部4条+客户端详情（test过滤→排序→分页）"]
    F -- "未知账户" --> R0
    F -- "$SYS / 空 acc / $G JS on" --> E501
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    S(["HTTP GET /subsz"]) --> CNT["count_http_request('/subsz')"]
    CNT --> B["decode subs(bool, 空=false)"]
    B --> O["decode offset(int, 空=0)"]
    O --> L["decode limit(int, 空=0)"]
    L --> N["offset=max(raw,0)；limit=raw<=0 ? 1024 : raw"]
    N --> T{"test 非空且 !IsValidLiteralSubject?"}
    T -- "是" --> E400["400 invalid test subject ..."]
    T -- "否" --> SB{"subs?"}
    SB -- "true" --> A
    A{"acc"}
    A -- "$G && !jetstream" --> G1["锁 State：stats=sublist.stats()；details=4条虚拟导入+客户端订阅"]
    G1 --> FIL{"test 非空?"} -- "是" --> F1["retain subject_matches_filter(test, detail.subject)"] --> SORT
    FIL -- "否" --> SORT["sort by (cid, sid字符串, subject)；total=len"]
    SORT --> PAGE["minoff=min(offset,total)；maxoff=minoff+min(limit,total-minoff)；非空切片→subscriptions_list"]
    A -- "acc 未知非空" --> Z["zero stats, total=0, 无列表"]
    A -- "$SYS/空acc/$G JS on" --> U["Err 501"]
    SB -- "false" --> C
    C{"acc"}
    C -- "$G && !jetstream" --> G2["stats=$G SublistStats；total=0"]
    C -- "$G && jetstream" --> U
    C -- "$SYS 或空 && !jetstream" --> P{"$G SublistStats == 原始 4/0/4/0/0/0/0/0?"}
    P -- "是" --> FIX["$SYS 56/4/56/0/5/0.2/1/0.75 或 aggregate 60/4/60/0/5/0.2/1/0.75"]
    P -- "否" --> U
    C -- "$SYS 或空 && jetstream" --> U
    C -- "其它 acc" --> Z
    G2 --> OUT["Map: server_id,now + stats 8字段 + total,offset,limit (+list)"]
    FIX --> OUT
    Z --> OUT
    PAGE --> OUT
    OUT --> J["200 JSON pretty；f64 整值输出整数"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    Q["HTTP raw query"] --> PQ["parse_query + percent_decode"]
    PQ --> BOOL["decode_query_bool: 缺省/空→false；Go ParseBool 集合；否则 Go 文案"]
    PQ --> INT["decode_query_i64: 缺省/空→0；Pos/NegOverflow→value out of range；其它→invalid syntax"]
    PQ --> TEST["test: is_valid_literal_subject"]
    PQ --> ACC["acc 原文字符串"]

    BOOL --> SEL{"subs"}
    INT --> NORM["offset=max(0)；limit=<=0?1024:value"]
    NORM --> OUTMETA["offset、limit"]
    SEL --> STATE["lock_state State"]

    STATE --> GSTATS["sublist.stats(): counts/genid/matches/cache_hits + cache fanout"]
    GSTATS --> STATJSON["sublist_stats_json → Go 数值形态"]
    STATE --> DETAILS["g_subsz_details: 4 条虚拟导入 + for each subs: Subscription{id,client_id,sid,subject,queue,delivered,max}; cid=client.id+5"]
    DETAILS --> TESTF["if test: subject_matches_filter(test, subject)"]
    TESTF --> SORT["sort (cid,sid,subject)；total"]
    SORT --> SLICE["slice [min(offset,total) .. +min(limit,剩余)]"]
    SLICE --> LIST["Vec<SubszDetail> → JSON（qgroup/max 条件省略）"]

    CONST["基线常量：$SYS 56/4/56/0/5/0.2/1/0.75；aggregate 60/4/60/0/5/0.2/1/0.75"] --> STATJSON
    ZERO["zero SublistStats"] --> STATJSON
    STATJSON --> RESP["{server_id,now,stats...,total,offset,limit,subscriptions_list?}"]
    OUTMETA --> RESP
    LIST --> RESP
    RESP --> HTTP200["200 application/json pretty"]
    STATS_ERR["400 text/plain 或 501 text/plain"] --> HTTPERR["非 JSON 响应；/subsz 请求计数已增加"]
```

**关键口径**：

- 详情排序中的 `sid` 是字符串字典序（`"1" < "10" < "2"`）；`cid` 是数值；`subject` 作为第三键打破相同 `(cid,sid)` 的重复订阅；
- `total` 对 `subs=false` 永远是 0（上游 `Subsz` 只在详情分支写入），即使 `num_subscriptions` 非零；对 `subs=true` 是过滤后的详情总数，不是全局订阅总数；
- `num_matches/cache_hit_rate` 保持历史：断开/清 cache 后 `cache_hit_rate = cache_hits/num_matches` 不归零；`avg_fanout` 仅在 fanout 总和 >0 时 `tot/num_cache`，否则 0；
- 聚合基线 `SublistStats.add`：订阅 4+56=60、cache 0+4=4、inserts 60、matches 0+5=5、hits 0+1=1 → rate=1/5=0.2、max=max(0,1)=1、totFanout=0+3=3、avg=3/4=0.75。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 监控脚本
    participant H as HandleSubsz / Subsz (monitor.go)
    participant A as Account.sl ($G / $SYS)
    participant C as client(s)
    U->>H: GET /subsz?subs=1&acc=$G&offset=4&limit=2
    H->>H: httpReqStats["/subsz"]++
    H->>H: decodeBool(subs)=true；decodeInt(offset)=4；decodeInt(limit)=2；test 空
    H->>A: acc=$G：slStats.add(acc.sl.Stats())；acc.sl.localSubs(&subs,false)
    A-->>H: count/inserts/matches/cache/fanout；4 条内部 imports + 客户端订阅
    H->>C: 读 sub.client.cid/sid/subject/queue/nm/max（newSubDetail）
    C-->>H: SubDetail{account:$G,account_tag:$G,cid,sid,subject,qgroup?,msgs,max?,…}
    H->>H: 排序 (Cid,Sid字符串,Subject)；total=len；切片 [4,6)
    H-->>U: 200 JSON：8项SublistStats + total + offset4 + limit2 + subscriptions_list[2]
    U->>H: GET /subsz?subs=1&acc=$G&test=bar.x
    H->>H: IsValidLiteralSubject("bar.x")通过；localSubs后 matchLiteral("bar.x", sub.subject)
    H-->>U: 200：仅 bar.* 详情；total1
    U->>H: GET /subsz?limit=999999999999999999999999&acc=$G
    H->>H: httpReqStats++；strconv.Atoi → value out of range
    H-->>U: 400 text/plain Error decoding int for 'limit': … value out of range
    U->>H: GET /subsz?subs=1&acc=BAD
    H->>H: accounts.Range 无匹配 → slStats 全零；details 空；Total未写入详情分支→0
    H-->>U: 200 全零 stats + total0，省略 subscriptions_list
    participant C2 as 外部客户端
    C2->>A: CONNECT(cid5)；SUB foo 1 / SUB foo 2 / SUB foo 10 / UNSUB 1 2
    A->>A: Insert count/inserts/genid++；UNSUB max2设置 sub.max
    U->>H: GET /subsz?subs=1&acc=$G
    H->>A: Stats + localSubs
    A-->>H: num_subscriptions8/cache0/matches0；foo三订阅（sid字典序1,10,2）
    H-->>U: 200 total8：内部4条 + 客户端4条（max2/5仅在sid1/2）
    C2->>A: PUB foo x：Match("foo") miss，cache fanout3
    C2->>C2: 三个 foo 订阅各投递一次，nm++
    U->>H: GET /subsz?subs=1&acc=$G
    H-->>U: 200 num_matches1/cache1/max3/avg3；三条foo msgs1
    C2->>A: PUB foo y：同客户端L1命中不调Match；sid1数量达max2→Remove(sid1)
    A->>A: count--/removes++；removeFromCache("foo")删cache；genid++；foo仍有2订阅但cache空
    U->>H: GET /subsz?subs=1&acc=$G
    H-->>U: 200 num_subscriptions7/removals1/matches1/cache0/max0；sid1消失，其余msgs2
    C2->>A: PUB bar.x z：genid已变→Match("bar.x") miss→cache fanout1；bar.* nm++
    U->>H: GET /subsz?subs=1&acc=$G
    H-->>U: 200 matches2/cache1/max1/avg1；bar.* msgs1
    C2->>A: UNSUB 10 100：100>nm2→仅设置max100
    U->>H: GET /subsz?subs=1&acc=$G
    H-->>U: 200 列表含 max100 sid10、max5 sid2、bar.*、work q1
    C2--xA: 关闭 TCP
    A->>A: clearAccountSubs→RemoveBatch：移除剩余4条，removes共5；cache清空；genid++一次
    U->>H: GET /subsz?subs=1&acc=$G
    H-->>U: 200 仅内部4条，inserts9/removes5/matches2/cache0/avg0；cache_hit_rate保持0/2=0
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 监控脚本
    participant M as monitor_connection /subsz 分支
    participant S as subsz_json
    participant D as decode_query_{bool,i64} / is_valid_literal_subject
    participant ST as State（Mutex）
    participant SL as Sublist
    U->>M: GET /subsz?...
    M->>M: count_http_request(shared,"/subsz")
    M->>S: subsz_json(shared,&query)
    S->>D: decode_query_bool("subs")：None/""→false；非法→Err 400文案
    S->>D: decode_query_i64("offset"/"limit")：None/""→0；overflow→value out of range；非法→invalid syntax
    S->>S: offset=max(raw,0)；limit=raw<=0?1024:raw
    S->>D: test 非空→is_valid_literal_subject；失败→Err(400 invalid test subject…)
    alt subs=true && acc=$G && !jetstream
        S->>ST: lock_state
        ST->>SL: stats() → SubListStats（同S36）
        ST->>ST: g_subsz_details：virtual_g_sub_details(4条 cid4) + 遍历 subs：cid=client.id+5、msgs=delivered、max=(>0)、qgroup=queue
        S->>S: drop(state)；if test: retain(subject_matches_filter)；sort_by (cid,&sid,&subject)；total
        S->>S: minoffset/maxoffset；切片；serde_json::to_value(SubszDetail)→Vec<Value>
    else subs=true && acc未知非空
        S->>S: zero_sublist_stats(), total=0, 无列表
    else subs=true 其它
        S-->>M: Err(501,"subsz is not supported in this state")
    else subs=false
        S->>ST: match acc：$G→lock_state/sublist.stats()；$SYS或空→g_stats并检查原始基线；未知→zero
        alt $SYS/空 且 g_stats非基线 或 $G且JS on
            S-->>M: Err(501,…)
        end
    end
    S->>S: sublist_stats_json(stats)；组装 Map{server_id,now,stats8,total,offset,limit,subscriptions_list?}
    S-->>M: Ok(Value)
    M-->>U: 200 application/json pretty（200才JSON）
    U->>M: GET /subsz?subs=maybe&acc=$G
    M->>M: count_http_request已+1
    M->>S: decode_query_bool Err("Error decoding boolean ...")
    S-->>M: Err((400,message))
    M-->>U: 400 text/plain; charset=utf-8 原文
    participant C as RawClient（Rust tests）
    C->>ST: CONNECT/SUB/UNSUB/PUB/HPUB
    ST->>SL: insert/remove/remove_batch/match_subject 更新计数与front cache（S36同一路径）
    U->>M: GET /subsz?subs=1&acc=$G&offset=4&limit=2
    M->>S: lock_state取实时stats+详情
    S-->>M: 切片[4,6) → 列表2条；完整 stats/msgs/max
    M-->>U: 200 JSON
    Note over S,M: 客户端活动后访问无acc/$SYS 聚合：g_stats不再原始→501；未知acc仍200全零
```

## 6. 追踪与验证

| 规则 | nats-server v2.15.4 | nats-rs | 测试 / 证据 |
|---|---|---|---|
| 请求先计数 | `HandleSubsz` 开头 `httpReqStats[SubszPath]++`，随后才 decode | `/subsz` 分支第一行 `count_http_request("/subsz")` | Rust `subsz_pristine...` 断言 16 次（含6个400）；varz |
| 布尔/整型解码与空串/溢出 | `decodeBool`/`decodeInt`：Get 空→false/0；`strconv.Atoi` 溢出 `value out of range` | `decode_query_bool`（空→false）、`decode_query_i64`（空→0、IntErrorKind溢出文案）；均为 `Error decoding boolean/int for` | 差分/互操作 6 个错误事件 + 空参数/默认事件；Rust 断言原文 |
| offset/limit 规范化 | `offset<0→0`；`limit<=0→DefaultSubListSize=1024` | `subsz_json` 同一规则；输出 i64 | 差分 `offset-negative-limit-zero`、`offset-positive-limit-negative`、`offset-and-limit`；Rust |
| `test` 校验与过滤 | `IsValidLiteralSubject(test)`，否则 400；`matchLiteral(test,sub.subject)` 过滤 localSubs | `is_valid_literal_subject`；`subject_matches_filter(test,&detail.subject)`；在总数/分页前过滤 | 差分 `test-wildcard/empty-token` 400、`test=foo`、`bar.x`、`nomatch`、encoded；Rust 动态 test 与 sids |
| `acc=$G` 聚合 stats | `Subsz` no detail：`slStats.add(acc.sl.Stats())` | `state.sublist.stats()`（与 `/accountz` 共用） | 差分 stats after-subs/after-foo/after-auto/after-bar/after-disconnect；Rust 两测试 |
| 原始基线 `$SYS`/aggregate | 无客户端活动：`$SYS` 56/4/56/0/5/0.2/1/0.75；`add` 后 60/4/60/0/5/0.2/1/0.75 | `idle_sys_sublist_stats`/`idle_aggregate_sublist_stats`，仅 `g_sublist_is_pristine` 时使用 | 差分/互操作 idle 三投影；Rust pristine；明确活动后未对齐 |
| 未知账户零投影 | `accounts.Range` 无匹配；`Total` 仅详情分支写入为0；空 details 被 omitempty | `acc` 非空且非 `$G/$SYS`：zero stats、total0、无列表（含 subs=1、带 offset/limit） | 差分 unknown-acc、unknown-acc-subs-offset-limit、after-subs-unknown-acc；Rust |
| `subs=1` 内部4条 | `acc.sl.localSubs` 包含 4 条服务导入；`newSubDetail` 内部 account client cid（启动调度使然为3或4，外部首个恒5）、sid1..4、本地投递 subject、msgs0 | `virtual_g_sub_details` 固定4条（规范 cid4） + `g_subsz_details` 遍历 live subs；差分/互操作仅对内部 `$SYS.REQ.*` cid 规范为4 | 差分 idle-g-subs、after-disconnect-details；interop 完整对象；Rust `internal_g_sub_details` |
| 客户端详情/排序/条件字段 | `SubDetail{Account,AccountTag,Subject,Queue omitempty,Sid,Msgs,Max omitempty,Cid}`；`newSubDetail` 字段填充；`slices.SortFunc(cid, sid string, subject)` | `SubszDetail` serde rename `qgroup`/skip None、max仅在>0；`cid=client.id+5`（4内部客户端偏移）；`(cid,&sid,&subject)` sort | 差分/互操作 `after-subs-details` 完整9对象（含max/msgs/qgroup）、多次 offset/test；Rust 动态完整/字段断言 |
| msgs/max 生命周期 | `nm` 每次投递递增；`UNSUB sid max` 大于 nm 设置 max，达上限强制退订；RemoveBatch 清 cache | `Subscription.delivered` 由 `deliver` 递增；`UNSUB` 更新 max 或 remove；`remove_batch` 清账户 cache | Rust 首次/第二次PUB、UNSUB 10 100、断开终态；差分 after-first/auto/bar/unsubmax/after-disconnect |
| 分页/空页 | `minoff=min(max(offset,0),total)`；`maxoff=minoff+min(limit,total-minoff)`；空 slice omitempty | 同公式 `usize::try_from` 安全转换；仅非空写 `subscriptions_list` | 差分 offset4/1/99/-5 与 limit2/-1/1024/0；Rust page/past_end/defaults |
| 聚合/$SYS 动态、`$SYS` 详情、JS on | 参考 200 动态值/真实系统详情 | **未实现**：`g_sublist_is_pristine` 失败或 JS on →501 `subsz is not supported in this state`；`$SYS`/aggregate subs=true 501 | Rust 动态末态 4 条 501 断言；差分/互操作仅覆盖声明子集；文档明确未对齐 |
| 校验/回归 | S12/S29/S31–S40，全部 HTTP 行为 | 新分支只在 `/subsz`；现有 `/accountz`、`/connz`、`/varz`、S36 缓存逻辑不变 | Rust 110 通过；clean-test 77 步全回归（含 Kiri 9检查） |

**差分结果**：`tests/differential/monitoring_subsz.py` 与参考 **40 个归一化事件一致**（基线投影/内部详情/查询校验/动态详情与统计）。

**HTTP 互操作**：`tests/interop/monitoring_subsz.py` 参考/候选分别通过 **40 个断言检查**；完整 stats 8 字段、total/offset/limit、`subscriptions_list` 精确对象与 400 文案均通过。
