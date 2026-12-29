# S43 `/jsz`：JetStream-on `consumer_detail`、pull 交付/ACK 与 last_active

**范围**：补齐 S42 明确未实现的 `/jsz?consumers=1` consumer_detail（已有 consumer 时）。上游：`server/monitor.go` `JSInfo`/`accountDetail`：`opts.Consumer→opts.Streams=true`，`accountDetail` 对每个 stream 的 public consumers 取 `consumer.info()`，`!optCfg` 时置 `Config=nil`；`server/consumer.go` `infoWithSnapAndReply()` 的 `ConsumerInfo`/`SequenceInfo{Consumer,Stream,Last}`；`Delivered/AckFloor` 的 `LastActive`；`NumAckPending/NumPending/NumRedelivered/NumWaiting`；`server/jetstream_api.go` `CONSUMER.MSG.NEXT` pull 请求不计入 `apiTotal/apiErrors`，ACK 也不计。

## 已对齐行为

### 1. consumers=1 的 stream/consumer 上下文

- `consumers_option` 隐含 streams 与 accounts：`/jsz?consumers=1`、`?streams=1&consumers=1`、`?acc=$G&consumers=1` 都返回 `account_details[$G].stream_detail[]`，每个 stream 内有 `consumer_detail[]`（按 name 排序归一化；单 consumer）。
- 原始无 stream/无 consumer 的 `consumers=1` 仍与 S42 相同：空账户投影、无 `stream_detail`；S39 原始空账户规则保持。
- `offset=0&limit=1` 等账户分页规则与 S42 一致；acc=G targeted 覆盖分页。

### 2. consumer_detail 字段（C1 durable explicit filter orders.>）

- 无 `config=1`、无 JSON 时：
  - `stream_name:"ORDERS"`、`name:"C1"`、`created`（RFC3339，归一化）；
  - `delivered:{consumer_seq,stream_seq[,last_active]}`；
  - `ack_floor:{consumer_seq,stream_seq[,last_active]}`；
  - `num_ack_pending`、`num_redelivered`（候选 `pending.deliveries>1` 数量）、`num_waiting:0`、`num_pending`（filter匹配且 seq>=consumer.next_seq）；
  - `ts`（收集时刻，RFC3339，归一化）；
  - 不输出 `type`、不输出 `config`。
- `config=1` 时额外包含 target consumer config：`durable_name/name:"C1"`、`deliver_policy:"all"`、`ack_policy:"explicit"`、`ack_wait:30000000000`、`max_deliver:-1`、`filter_subject:"orders.>"`、`replay_policy:"instant"`、`max_waiting:512`、`max_ack_pending:1000`、`num_replicas:0`、`metadata`；与 S42 target stream config 一样，JSz 投影 metadata **仅保留 `_nats.req.level:"0"`**，剥离 `_nats.level/_nats.ver`（`CONSUMER.INFO` create/info API response 仍保留完整 metadata）。
- `delivered.last_active`：仅在发生首次交付后出现；后续交付/重投更新；候选在 JsConsumer `last_active:Option<String>` 记录 `js_now()`。
- `ack_floor.last_active`：仅在 ACK 推进 floor 后出现；候选在 `js_ack` 成功移除 pending并推进 floor 时记录 `ack_last_active:Some(js_now())`；无 ACK前省略。两个 last_active 独立。
- `consumers=1` 与 `config=1` 均不影响流/消息/账户 top 计数；`num_ack_pending/num_pending/num_redelivered/num_waiting` 来自同一状态机。

### 3. pull + explicit ACK 状态序列（12事件）

| 状态（查询 `/jsz?consumers=1`，除标注 config） | delivered | ack_floor | num_ack_pending | num_pending | 备注 |
|---|---|---|---|---:|---:|---|
| after-create | 0/0 | 0/0 | 0 | 2 | 无 last_active；config=1时新增 stream/consumer target config |
| after-create 各 options（streams+consumers、acc=$G、offset0/limit1） | 0/0 | 0/0 | 0 | 2 | 同一投影，consumer_detail 在 stream_detail 内 |
| after-deliver-first-unacked（`CONSUMER.MSG.NEXT.ORDERS.C1 {"batch":1}`，收到 hello） | 1/1 + delivered.last_active | 0/0 | 1 | 1 | API total仍2/errors0；ACK subject `$JS.ACK.ORDERS.C1...` |
| after-ack-first（`PUB $JS.ACK... 0` 空payload） | 1/1 + last_active | 1/1 + ack_floor.last_active | 0 | 1 | ACK 不计 API 次数；config=1 同状态也覆盖 |
| after-deliver-second-unacked（第二次 pull 收到 world!!） | 2/2 + last_active | 1/1 + last_active | 1 | 0 | delivered推进，ack_floor保持 |
| after-ack-second | 2/2 + last_active | 2/2 + last_active | 0 | 0 | streams+consumers+config=1 也覆盖 |
| after-disconnect | 2/2 + last_active | 2/2 + last_active | 0 | 0 | 断开不改变已确认/待ACK状态 |

所有上述状态 top：`streams1, consumers1, messages2, bytes64, memory64, storage0, reserved0, accounts/total1, api{total2,errors0,level5}`；stream state `messages2,bytes64,first_seq1,last_seq2,consumer_count1,num_subjects1`；account detail 同 S42。

### 4. API counters 修正

- S42 wrapper 之前对所有 `handle_js_api` 返回 None 都增加 total并 exact=false；S43 修正为：
  - 仅 `Some(response)`（JSON响应）才 `js_api_total++`，并检测 `error` 响应 `js_api_errors++`；
  - `CONSUMER.MSG.NEXT.*` pull 返回 None（实际交付消息）**不计 total/errors，也不使 exact=false**；
  - 仅 `$JS.API.DIRECT.GET.*` 返回 None 时 `js_api_metrics_exact=false`（该状态动态 `/jsz` 仍501）。
- 因此 consumer pull/ACK 全序列 API counters 保持 2/0；S42 的 missing/info/create counters 回归不变。

### 5. 明确未实现

- `num_waiting` 仅为已对齐 pull 完成后0；不模拟持久等待请求、pull no_wait 超时、fetch heartbeat 等复杂等待；
- `num_redelivered` 只保证候选现有 pending.deliveries>1 计数公式与不重投序列0；不把 NAK/ack_wait 重投后的 Jsz consumer_detail 列为已对齐（未在本场景差分覆盖）；
- push consumer、deliver_subject、flow control、idle heartbeat、direct consumers/consumer_detail、consumer config 更新、pause、priority groups、cluster/replicas、multiple consumers ordering（归一化排序）、consumer delete 后详情未列为1:1；
- file/Raft、mirror/source、meta_cluster、DIRECT.GET counters、多账户等仍未实现；
- `/jsz?consumers=1` 仅在有内存 stream/consumer 的单节点单账户 `$G` 场景对齐；top/account/stream 摘要与 S42 相同边界。

## 验证

- Rust 总 **114 通过，0 失败**（库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring **17** + JetStream20）；S42 的 `jsz_dynamic_usage_api_counters_and_stream_details` 扩展（monitoring 测试数仍16）：
  - consumer_detail 结构/字段、config target metadata、delivered/ack_floor last_active；
  - 两次 raw pull+ACK：delivered/pending/ack_floor/num_ack_pending/num_pending 与 last_active 断言；API counters 保持5/1（该测试里 consumer detail在后续STREAM/CONSUMER INFO之后查询）；
- 差分 `tests/differential/monitoring_jsz_consumer_detail.py`：参考/候选 **12 个归一化事件一致**（构造2消息+durable consumer后 create options5 + pull首条未ACK + ACK首条+config + pull次条未ACK + ACK次条+streams/config + 断开共12）；
- HTTP interop `tests/interop/monitoring_jsz_consumer_detail.py`：参考/候选各 **12 检查**；逐事件完整 top/account_details/stream_detail/state/consumer_detail，含 config target与可选 last_active；
- S42差分22/interop22回归通过；Rust JetStream20回归通过；Kiri9保持；
- clean-test **77步**：第73 S43差分/日志104，第74 S43 interop/日志105–106；Kiri仍第68步/日志97；当前证据 `artifacts/verification/v0.52.0/`；版本检查 **44 场景/220 图**。
- **测试稳定性（v0.462.1）**：Rust 参考差分 `run_s43_suite` 在两次
  `raw.ack` 后轮询 `/jsz?consumers=1`，等待 `ack_floor` 达到 1/1、2/2，
  `num_ack_pending=0`，`num_pending` 为 1/0 后再记录正式事件，消除官方异步
  ACK 处理与 `/jsz` 快照竞态；S43 定向官方差分连续 10 次通过，事件与计数不变；
  托管 CI `main` run 52427725882 与标签 `v0.462.1` run 52427732816 均成功。

## 1. 业务流程图

```mermaid
flowchart LR
    A["/jsz?consumers=1（单节点内存stream+durable pull consumer）"] --> B["opts.Consumer→Streams=true；accountDetail遍历stream.consumers"]
    B --> C["200 top动态用量 + account_details.stream_detail[] + consumer_detail[]"]
    C --> D["无config=1：consumer_detail去type/config"]
    C --> E["config=1：stream target config + consumer target config（metadata仅_nats.req.level）"]
    F["pull CONSUMER.MSG.NEXT → delivered seq推进 + delivered.last_active；API total不增"] --> C
    G["PUB $JS.ACK...空payload → ACK移除pending/floor推进 + ack_floor.last_active；API total不增"] --> C
    H["无consumer时consumers=1=S42 streams投影"] --> C
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    S(["GET /jsz?"]) --> D["解码参数；JS on；显式store_dir；State锁"]
    D --> P{"pristine?"}
    P -- "yes" --> OLD["S39空账户路径（S42 included）"]
    P -- "no" --> E{"js_api_metrics_exact?"}
    E -- "no" --> X["501 with streams or API activity"]
    E -- "yes" --> M["汇总streams/messages/bytes/API counters"]
    M --> SORT["遍历按name排序的streams"]
    SORT --> ITEM["item={name,created,cluster,state}; config_option→target stream config"]
    ITEM --> CQ{"consumers_option且stream有consumer?"}
    CQ -- "no" --> PUSH
    CQ -- "yes" --> CD["name排序遍历consumer：js_consumer_json→删type；!config_option删config；config_option→target consumer config"]
    CD --> PUSH["push stream_detail"]
    PUSH --> OUT["account_details(streams_option||consumers_option时)；S42 accounts派生/分页"]
    OUT --> OK["200 JSON"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    API["CONSUMER.CREATE→JsConsumer{config,created,next_seq,delivered/ack floor,...}"] --> ST["JsConsumer：last_active:Option, ack_last_active:Option, pending BTreeMap"]
    PULL["handle_js_api CONSUMER.MSG.NEXT返回None交付"] --> DEL["delivered_stream/consumer_seq++, last_active=js_now()"]
    ACK["$JS.ACK→js_ack移除pending"] --> ACKF["ack_floor seq=max, ack_last_active=Some(js_now())"]
    DEL --> ST
    ACKF --> ST
    ST --> INFO["js_consumer_json：name/created/stream_name/delivered(+last_active)/ack_floor(+last_active)/pending counts/ts"]
    INFO --> PROJ["Jsz projection：remove type；config absent or target filtered metadata"]
    INFO --> APIINFO["CONSUMER.INFO response保留type/config full metadata"]
    PROJ --> SD["stream_detail[].consumer_detail[]"]
    SD --> RESP["/jsz JSON"]
    WRAP["JS API wrapper：Some→total++/error→errors++；NEXT None不计数；DIRECT.GET None→exact=false"] --> RESP
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as RawClient
    participant A as JetStream API/consumer
    participant ST as stream/consumer状态
    participant U as HTTP脚本
    participant M as Jsz/accountDetail
    C->>A: STREAM.CREATE ORDERS + PUB hello/world!! + CONSUMER.CREATE C1
    A->>ST: messages2 bytes64; consumer delivered0/pending0; apiTotal2/errors0
    U->>M: GET /jsz?consumers=1
    M->>ST: accountDetail optStreams=true,optConsumers=true,optCfg=false; consumer.info()
    ST-->>M: ConsumerInfo{stream_name,name,created,delivered0/0,ack_floor0/0,no last_active,num_pending2,num_ack_pending0,...}; Config后置nil
    M-->>U: 200 stream_detail[].consumer_detail[C1]无config
    U->>M: GET /jsz?consumers=1&config=1
    M->>ST: consumer.info() Config full→target consumer config
    M-->>U: 200 consumer_detail.config metadata {_nats.req.level:"0"}
    C->>A: PUB $JS.API.CONSUMER.MSG.NEXT.ORDERS.C1 _INBOX {"batch":1}
    A->>ST: 交付hello，delivered1/1,last_active=now,pending seq1,next_seq2
    A-->>C: MSG orders.new reply=$JS.ACK.ORDERS.C1... payload hello
    U->>M: GET /jsz?consumers=1
    M->>ST: consumer.info(): delivered{1,1,last_active}; ack_floor{0,0}省略last_active; num_ack_pending1,num_pending1; apiTotal仍2
    M-->>U: 200
    C->>A: PUB $JS.ACK.ORDERS.C1... 0（空payload）
    A->>ST: pending移除；ack_floor1/1,last_active=now；apiTotal仍2
    U->>M: GET /jsz?consumers=1
    M-->>U: 200 ack_floor{1,1,last_active}; num_ack_pending0,num_pending1
    C->>A: 第二次MSG.NEXT/ACK world!!
    A->>ST: delivered2/2 + last_active；ack_floor2/2 + last_active；pending0
    U->>M: GET /jsz?streams=1&consumers=1&config=1
    M-->>U: 200 完整stream_detail+consumer_detail含target config与last_active
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP脚本
    participant F as jsz_json
    participant ST as State/JsConsumer
    participant P as publish_client_message/handle_js_api
    participant C as RawClient
    C->>P: STREAM.CREATE/2×PUB orders.new/CONSUMER.CREATE
    P->>ST: api_total2 errors0；JsStream messages2 bytes64；JsConsumer fields last_active=None,ack_last_active=None
    U->>F: GET /jsz?consumers=1
    F->>ST: streams_option||consumers_option→生成stream_detail；consumer_detail per consumer
    F->>F: js_consumer_json克隆→remove type/config；sort names；jsz_target_stream_config仅保留_nats.req.level
    F-->>U: 200 consumer_detail{delivered0/0,ack_floor0/0,pending2}
    C->>P: PUB $JS.API.CONSUMER.MSG.NEXT.ORDERS.C1 _INBOX {"batch":1}
    P->>ST: handle_js_api_impl返回None（交付hello）；状态delivered1/1,last_active=Some(js_now());next_seq2
    P->>P: wrapper：response None且subject非DIRECT.GET → 不total++、不exact=false
    U->>F: GET /jsz?consumers=1
    F->>ST: js_consumer_json→delivered含last_active; ack_floor无last_active;num_ack_pending1,num_pending1
    F-->>U: 200
    C->>ST: PUB $JS.ACK.ORDERS.C1... 0
    ST->>ST: js_ack pending.remove→ack_floor1/1;ack_last_active=Some(js_now())
    U->>F: GET /jsz?consumers=1&config=1
    F->>ST: consumer.config clone→jsz_target_stream_config过滤metadata；stream.config同投影
    F-->>U: 200 consumer_detail.config metadata仅_nats.req.level；ack_floor.last_active
    C->>ST: 第二次pull/ACK world!!
    ST->>ST: delivered2/2,last_active；ack_floor2/2,ack_last_active；pending空
    U->>F: GET /jsz?streams=1&consumers=1&config=1
    F-->>U: 200 完整consumer_detail/state/config，API counters仍2/0
```

## 6. 追踪与验证

| 规则 | nats-server v2.15.4 | nats-rs | 测试/证据 |
|---|---|---|---|
| consumers隐含streams/账户 | Jsz opts.Consumer→Streams；Streams无acc→Accounts；accountDetail optConsumers循环public consumers | gather条件 `(streams_option\|\|consumers_option)`；include规则S42；按name排序 | Rust S42测试dynamic consumers断言；差分/互操作12事件完整 stream_detail+consumer_detail |
| ConsumerInfo字段/条件config | consumer.info() → ConsumerInfo；!optCfg Config=nil；Jsz去type？JSON字段无type | js_consumer_json→remove type；!config_option remove config；字段/delivered/ack_floor/pending/ts | Rust字段断言；差分/互操作完整对象 |
| target consumer config metadata | optCfg true保留o.cfg；Jsz生成metadata仅_nats.req.level | consumer.config clone→jsz_target_stream_config过滤_nats.*除req.level | Rust expected config；差分 after-create config event |
| delivered.last_active | infoWithSnap: delivered last active首次交付后出现并更新 | JsConsumer.last_active:Option；三处交付循环赋值js_now；js_consumer_json条件输出 | Rust pull后断言；差分事件5/6/8/9/10/11 |
| ack_floor.last_active | ack推进adflr/asflr时更新Last | JsConsumer.ack_last_active:Option；js_ack移除pending并推进floor时赋值；条件输出 | Rust ACK后断言；差分事件6…；interop完整 |
| pending计数 | NumAckPending=len(pending)；NumPending=filter匹配seq>=next_seq；NumRedelivered=rdc；NumWaiting pull waiting | js_consumer_json同源公式；num_waiting0（本序列pull完成） | Rust交付/ACK后num_ack_pending/num_pending；差分/互操作各状态 |
| API counters pull/ACK | CONSUMER.MSG.NEXT不计apiTotal/errors；ACK不计 | wrapper仅Some response total++；NEXT None不计数/exact保持；DIRECT.GET None exact=false | Rust S42测试API total仍5/1（info后）；S43 diff top api2/0全12事件；Rust pull后 counters隐含通过top未变断言？ interop精确 |
| 回归 | S38/S39/S40/S41/S42/S44 | JS off/原始空账户/top动态/stream detail/config/raft/redelivery保持 | Rust114全通过；S42 diff22/interop22；S43 diff12/interop12；S44 diff10/interop10 |

**差分结果**：`monitoring_jsz_consumer_detail.py` 参考/候选 **12 个归一化事件一致**（仅 server_id/now/config.max_*/store_dir/RFC3339时间戳、stream/consumer名排序归一化）。

**HTTP interop**：`monitoring_jsz_consumer_detail.py` 参考/候选各 **12 检查**通过（完整对象，含 last_active占位与 target config）。
