# S42 `/jsz`：JetStream 开启的动态用量、API 计数与 stream_detail 摘要

> **v0.39.0 更新**：S43 已补齐 `consumers=1` 且已有 consumer 时的 `consumer_detail`（pull/ACK、last_active、config target）。下文中“consumer_detail 未实现/501”的说明是 S42（v0.38.0）当时边界，现以 [S43](S43-monitoring-jsz-consumer-detail.md) 为准；S42 的顶层动态/API counters/stream_detail/config/raft 范围保持。

**范围**：在 S39（JetStream-on 原始空账户）与既有内存 JetStream API（stream/consumer create/info/publish）基础上，补齐单节点内存 stream 场景的 `/jsz` 动态投影：顶层 `JetStreamStats`/API counters、`account_details` 用量，以及 `streams=1` 的 `stream_detail` 摘要（可选 `config=1`、`raft=1`）。上游：`server/monitor.go` `JSInfo`/`Jsz`/`accountDetail`/`StreamDetail`/`StreamState`；`server/jetstream.go` `jsAccount.apiTotal/apiErrors`/`usageStats`/`storageTotals`；`server/stream.go` `state()`、`targetStreamConfig`；`server/jetstream_api.go` API 响应计数。

## 已对齐行为

### 1. 动态顶层统计与 API counters

- `State` 新增 `js_api_total/js_api_errors/js_api_metrics_exact`：每个带 reply 的 `$JS.API.*` 请求 wrapper 递增 total；返回 JSON 含 `error` 时 errors++；`DIRECT.GET.*` 的 header-only 内部回复将 exact=false（该状态动态 `/jsz` 仍501，不猜测计数）。
- `/jsz`（JS on、显式 `--store_dir`）不再只支持原始空账户，改为从 `State.js_streams` 实时汇总：
  - `accounts:1`、`total:1`（JetStream accounts 数）、`ha_assets:0`；
  - `streams=len(js_streams)`、`consumers=Σstream.consumers.len()`、`messages=Σmessages.len()`；
  - `bytes=memory=Σjs_record_size(subject,headers,payload)`（subject+payload+headers+16；例如 `orders.new` payload5 →31，payload7 →33），`storage:0`；
  - `reserved_memory/reserved_storage:0`、`limits.default_max_consumers:1000`、`api.level:5`；
  - `config.max_memory/max_storage` 候选固定0（参考为机器相关，差分/互操作归一化）；`config.store_dir=<store_dir>/jetstream`、`strict:true`、`sync_interval:120000000000` 精确。
- `api.total/errors` 动态实测（全部 G/单内存账户）：
  - 无 API：0/0；
  - 一次 `$JS.API.STREAM.INFO.MISSING {}` →404 `stream not found`/10059，`/jsz` api `1/1`，streams/consumers/messages/bytes/memory 全0；
  - `$JS.API.STREAM.CREATE.ORDERS`（subjects `orders.>`, storage memory）→ `2/1`，streams1；
  - `$JS.API.CONSUMER.CREATE.ORDERS.C1` → `3/1`，consumers1；
  - `STREAM.INFO.ORDERS` → `4/1`；`CONSUMER.INFO.ORDERS.C1` → `5/1`；
  - 对 `orders.new` 的普通 core PUB 不增加 API total（仍2/1），但 messages/bytes/memory 增加：1条→31，2条→64（31+33）。

### 2. `account_details` 动态用量

- 原始空账户 S39 尾随字段/分页规则不变；进入非 pristine 后：
  - `GET /jsz` 默认不含 `account_details`；`?accounts=1`、`?streams=1`、`?consumers=1`、`?acc=$G` 等按 S39 派生规则包含；
  - 每个 account detail：`name/id:"$G"`、`memory=<本账户内存stream bytes>`、`storage:0`、`reserved_memory/reserved_storage=u64::MAX`、`accounts:0`、`ha_assets:0`；
  - `api:{total,errors,level:0}` 与顶层 counters 同值；`stream_detail` 仅在 `streams=1` 且存在 stream 时输出，否则省略。
- `?accounts=1&offset/limit` 的账户排序/分页与 S39 一致（仅一个 `$G`）。

### 3. `stream_detail` 摘要、config 与 raft flags

- `?streams=1`（或 `?consumers=1` 且尚无 consumer）为每个 stream 输出：
  - `name`、`created`（动态时间戳，归一化）；
  - `cluster:{leader:<server_name>}`（单节点 leader 为当前配置 server name）；
  - `state = js_state(stream)`：`bytes,consumer_count,first_seq,first_ts,last_seq,last_ts,messages`；空 stream first_seq/last_seq0、first_ts/last_ts `0001-01-01T00:00:00Z`、无 `num_subjects`；有消息时 `num_subjects` 为不同 subject 数；删除后 `num_deleted`/seq边界仍由同一 `js_state` 提供；
  - 普通 `?streams=1` 不带 `config`。
- `?streams=1&config=1` 的 `stream_detail[].config` 是 **JSz target 配置投影**：保留 create/config 中显式配置及 `metadata._nats.req.level:"0"` 和用户 metadata，但剥离 server-generated `_nats.level`、`_nats.ver`（create/info API response 本身仍保留完整 metadata）；其余 allow_*/consumer_limits/deny_*/discard/retention/limits/storage/subjects 等与 create 响应配置一致。
- `?config=1` 单独使用不触发 streams/accounts；不影响顶层计数与 config。
- `?raft=1`：单节点内存 stream 每个 stream/consumer 均 leader；有 stream(s) 时顶层 `streams_leader=<streams>`，有 consumer(s) 时 `consumers_leader=<consumers>`（omitempty：0时省略）；无 `meta_cluster`/`raft_group`/`consumer_raft_groups`（单节点内存无 raft group）；`?streams=1&raft=1` 仍含摘要列表。
- `?streams=1` 多 stream 的参考 Go map 顺序不稳定，差分/互操作按 `stream_detail.name` 排序归一化；单 stream 测试顺序无关。
- 原始空账户 S39 全部路径与查询校验继续通过；JS off S38 disabled 投影/错误顺序不变。

### 4. 明确未对齐

- `?consumers=1` 且存在至少一个 consumer：S42当时未实现；v0.39 S43 已对这组 pull consumer create→pull→explicit ACK 序列对齐 `consumer_detail`（S43文档；push/redelivery/wait等仍未实现）。
- `DIRECT.GET.*` header-only 回复后的动态 `/jsz` 返回501（API counters 子集未覆盖该路径）；stream/consumer 删除/更新/purge 等 API 的 counters 虽被通用 wrapper 计入，但动态投影的 stream 摘要仅保证本场景 create/info/publish/consumer create 序列；不实现真实 API error payload 之外的重试计数细节。
- 仅 storage memory、单节点、单账户、单 stream 语义已测；file/Raft 集群、replicas/peer/meta、mirror/source、consumer/direct consumer 详情、stream config 热更新/删除后的完整详情等未实现。
- 真实系统服务/多账户、routes/gateway/leafnode、MQTT/WebSocket、operator/JWT、HTTP auth/HTTPS、完整配置热重载、性能负载等未实现。

## 验证

- Rust 总 **108 通过，0 失败**（库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring **17** + JetStream20）；新增 `jsz_dynamic_usage_api_counters_and_stream_details`：
  - missing INFO API 1/1；create后 top2/1、accounts detail无 stream_detail；streams1 details空 state；config选项 metadata剥离；raft flags；
  - 两条普通 publish 后 messages/bytes/memory 与 stream state；consumer create后 top3/1、consumers_leader1、stream state consumer_count1；STREAM/CONSUMER INFO后 top5/1；存在 consumer 时 `?consumers=1` 返回 consumer_detail（S43补齐）；
  - S39测试更新：missing INFO后动态200/1/1、accounts usage而非旧501，consumer detail仍501；
- 差分 `tests/differential/monitoring_jsz_dynamic.py`：参考/候选 **22 个归一化事件一致**：missing API后3 + create后7 + 第一消息2 + 第二消息2 + consumer后3 + STREAM INFO后1 + CONSUMER INFO后3 + 断开后1；normalize server_id/now/config max_memory/max_storage/store_dir/所有 RFC3339时间戳/多stream排序；
- HTTP interop `tests/interop/monitoring_jsz_dynamic.py`：参考/候选各 **22 检查**，逐事件完整顶层字段、account_details、stream_detail/state/config（程序化构造预期，覆盖上述全部键与值）；
- clean-test **77步**：第71 S42差分/日志101，第72 S42 interop/日志102–103；v0.39新增S43第73/74步/日志104–106；Kiri仍第68步/日志97；当前证据 `artifacts/verification/v0.46.0/`；版本检查 **44 场景/220 图**。

## 1. 业务流程图

```mermaid
flowchart LR
    A["客户端 $JS.API.STREAM.INFO/CREATE、CONSUMER.CREATE/INFO、普通 PUB 到 stream subject"] --> B["State.js_streams（内存消息/consumer）+ apiTotal/apiErrors"]
    B --> C["GET /jsz（显式 --store_dir，JS on）"]
    C --> D["200 顶层动态 stats：streams/consumers/messages/bytes/memory/api total+errors"]
    C --> E{"选项"}
    E -- "accounts/acc=$G" --> F["account_details：memory=stream bytes, api counters, reserved=MAX"]
    E -- "streams=1" --> G["account_details + stream_detail：name/created/cluster/state；可选 config 投影"]
    E -- "raft=1" --> H["顶层 streams_leader/consumers_leader；无 raft_group"]
    E -- "consumers=1 且已有 consumer" --> X["200 consumer_detail（S43补齐；pull/ACK/last_active见S43）"]
    E -- "DIRECT.GET 活动后 exact=false" --> X2["501 未对齐计数子集"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    S(["GET /jsz"]) --> V["S38/S39 参数固定顺序解码与错误"]
    V --> J{"JS enabled?"}
    J -- "no" --> OFF["disabled投影 or leader-only400"]
    J -- "yes" --> P{"store_dir显式?"}
    P -- "no" --> E501a["501 requires explicit store_dir"]
    P -- "yes" --> L["lock State：pristine? exact? has_consumers?"]
    L --> G{"非pristine且(exact=false 或 consumers_option&&has_consumers)?"}
    G -- "yes" --> E501b["501 with streams or API activity"]
    G -- "no" --> M["统计 streams/consumers/messages/bytes/memory/api total/errors; 排序streams生成摘要; config选项剥离metadata"]
    M --> OPT["S39选项派生 accounts/streams/consumers→accounts; acc/offset/limit"]
    OPT --> OUT["JSON top stats/config/limits; optional account_details(detail api+usage+stream_detail)"]
    OUT --> OK["200 application/json pretty"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    API["$JS.API 请求带reply"] --> WRAP["wrapper: js_api_total++; Some(response) JSON error? js_api_errors++; None→exact=false"]
    API --> ST["State.js_streams：JsStream{messages,consumers,config,created,seq,ts}"]
    ST --> JS["js_state(stream)：messages/bytes/seq/ts/consumer_count/num_subjects/num_deleted"]
    WRAP --> TOP["Jsz: api{total,errors,level5}, accounts1,total1,streams,consumers,messages,bytes,memory"]
    ST --> TOP
    JS --> SD["stream_detail item：name,created,state,cluster.leader"]
    ST --> CFG["config_option? jsz_target_stream_config：metadata仅保留非_nats.* + _nats.req.level"]
    CFG --> SD
    TOP --> RESP["JSON /jsz"]
    SD --> AD["account_details[$G]: memory, storage0, reserved MAX, api level0, optional stream_detail"]
    AD --> RESP
    RAFT["raft=1: streams_leader=streams, consumers_leader=consumers"] --> RESP
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as 原始NATS客户端
    participant API as jsAPIRouter/jsAccount
    participant ST as stream/consumer内存状态
    participant U as HTTP脚本
    participant M as Jsz/accountDetail
    C->>API: REQUEST $JS.API.STREAM.INFO.MISSING {}
    API->>API: apiTotal++；错误404 → apiErrors++
    API-->>C: error 404 stream not found /10059
    U->>M: GET /jsz
    M->>API: usageStats(): streams0... api 1/1
    M-->>U: 200 accounts1/api{1,1,level5}/streams0
    C->>API: REQUEST STREAM.CREATE.ORDERS memory subjects[orders.>]
    API->>ST: 建 stream storageTotals memory0；apiTotal2
    API-->>C: did_create:true config含_nats.level/req.level/ver
    U->>M: GET /jsz?streams=1&config=1
    M->>ST: state() messages0 bytes0；targetStreamConfig剥离_nats.level/_nats.ver
    M-->>U: 200 account_details[$G]{memory0,api level0 total2/errors1,stream_detail[{name,created,cluster.leader,state,config}]}
    C->>ST: PUB orders.new hello / world!!（普通消息）
    ST->>ST: state bytes31→64, messages1→2, first/last seq/ts,num_subjects1
    U->>M: GET /jsz
    M-->>U: 200 api仍2/1,messages2,bytes64,memory64,storage0
    C->>API: REQUEST CONSUMER.CREATE.ORDERS.C1 explicit/durable
    API->>ST: consumers存储；state consumer_count1；apiTotal3
    U->>M: GET /jsz?consumers=1
    M->>ST: accountDetail optStreams+optConsumers → stream_detail[].consumer_detail[C1]
    M-->>U: 200 含 consumer_detail（S43补齐；候选=参考）
    C->>API: REQUEST STREAM.INFO.ORDERS / CONSUMER.INFO.ORDERS.C1
    API->>API: apiTotal4→5
    U->>M: GET /jsz
    M-->>U: 200 api{total5,errors1,level5},streams1,consumers1,messages2,bytes64
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP脚本
    participant M as monitor /jsz
    participant F as jsz_json
    participant ST as State（Mutex）
    participant API as handle_js_api / wrapper
    participant C as 测试客户端
    U->>M: GET /jsz（JS on）
    M->>F: jsz_json(shared,query)
    F->>F: S38固定顺序解码；JS on；store_dir检查
    F->>ST: lock：pristine? js_api_metrics_exact? has_consumers?
    ST-->>F: counters/streams/consumers/messages/bytes；构造stream_details（sort names；target config去metadata）
    F-->>M: Ok(Value)；M->>U: 200动态JSON
    C->>API: PUB $JS.API... reply inbox payload
    API->>API: render handle_js_api_impl：js_api_activity=true；state.js_api_total++；Some(response)含error? errors++
    API->>C: publish_internal(reply,response)
    C->>ST: PUB orders.new hello/world!!（普通core消息）
    ST->>ST: js_streams序列/消息追加（js_record_size bytes31+33=64）
    U->>M: GET /jsz?streams=1&config=1
    F->>ST: stats/messages/bytes/memory；stream_detail state=js_state；config=jsz_target_stream_config
    F-->>U: 200 account_details+stream_detail
    C->>API: CONSUMER.CREATE.ORDERS.C1 → state consumers1；api_total3
    U->>M: GET /jsz?consumers=1
    F->>ST: has_consumers true（存在consumer）
    F-->>M: Err(501,"jetstream /jsz with streams or API activity is not supported")
    M-->>U: 200 consumer_detail（S43补齐；pull/ACK/last_active见S43）
    C->>API: DIRECT.GET.ORDERS... → handle返回None（header-only reply）
    API->>ST: js_api_metrics_exact=false
    U->>M: GET /jsz
    F-->>U: 501（DIRECT.GET counters不在对齐子集）
```

## 6. 追踪与验证

| 规则 | nats-server v2.15.4 | nats-rs | 测试/证据 |
|---|---|---|---|
| API total/errors | apiTotal每个API处理递增；error响应 errors++ | wrapper每次带reply调用 total++；response JSON error errors++；DIRECT.GET None→exact=false | Rust missing/create/consumer/info计数；差分/互操作22事件 api精确 |
| 顶层streams/consumers/messages/bytes/memory | Jsz累加各stream.state；usageStats bytes/memory；storage0 | State.js_streams实时计算；js_record_size subject+headers+payload+16 | Rust 0→31→64；差分/互操作全部top |
| account_details动态用量 | accountDetail storageTotals/apiTotal/errors；reserved MAX | 同State bytes；api counters；storage0；reserved u64MAX；include规则S39 | Rust accounts/acc/streams/consumers无详情；差分/互操作 |
| stream_detail摘要 | StreamDetail name/created/state/cluster leader；optCfg target config；optRaft flags | sort names；js_state；cluster leader=server_name；target config剥离_nats.level/_nats.ver | Rust config/raft；差分/互操作 streams/config/raft完整 |
| consumer detail | consumers=1且已有consumer →200含consumer_detail | S43补齐（v0.38当时501）；pull/ACK/last_active/config target见S43 | Rust S42测试扩展断言；S43 diff12/interop12 |
| DIRECT.GET counters | 参考内部header-only reply计入其API统计 | exact=false→动态501 | Rust wrapper；文档明确未对齐 |
| JS off/原始空账户回归 | S38 disabled、S39 pristine | 原路径保持，S39测试更新为动态1/1 | Rust16 monitoring全通过；旧差分/互操作clean回归 |

**差分结果**：`monitoring_jsz_dynamic.py` 参考/候选 **22 个归一化事件一致**。

**HTTP interop**：`monitoring_jsz_dynamic.py` 参考/候选各 **22 检查**通过（完整top/account/stream_detail/state/config）。
