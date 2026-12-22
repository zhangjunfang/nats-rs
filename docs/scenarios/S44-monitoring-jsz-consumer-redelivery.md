# S44 `/jsz`：JetStream-on consumer_detail 的 NAK 重投、last_active 与 num_redelivered

**范围**：在 S43（consumer_detail create→pull→explicit ACK）基础上，对齐同一 durable pull consumer 收到 `-NAK` 后的重投动态，以及随后 ACK/下一条交付时的 `delivered/ack_floor/num_redelivered/num_ack_pending/num_pending/last_active`。上游：`server/monitor.go` `accountDetail`/`consumer.info()`；`server/consumer.go` `infoWithSnapAndReply` 的 `ConsumerInfo`/`Delivered`/`AckFloor`/`NumRedelivered`/`NumAckPending`/`NumPending`；`server/consumer.go` 重投 pending/redelivery state；`server/jetstream_api.go` `CONSUMER.MSG.NEXT` 与 ACK dispatch（不计 API counters）。候选实现沿用 S43 的 `JsConsumer.last_active/ack_last_active`、`pending.deliveries` 重投计数、`js_ack` 的 `-NAK`分支；S44 主要新增正式追踪/差分/互操作/测试锁定。

## 已对齐行为

### 1. 场景前置与 S43 兼容

- 单节点、JetStream on、默认 `$G`、storage memory；创建 stream `ORDERS` subjects `orders.>`，发布两条普通消息 `orders.new`: `hello` 与 `world!!`；创建 durable pull consumer `C1`，ack_policy explicit，filter `orders.>`。
- 初始 `/jsz?consumers=1` 与 S43 相同：`delivered:{0,0}`、`ack_floor:{0,0}`、`num_ack_pending0`、`num_redelivered0`、`num_pending2`、`num_waiting0`，无 last_active。
- `config=1` 的 stream/consumer target config metadata 仅 `_nats.req.level:"0"`；无 config 时 consumer_detail 无 type/config。top stats/API counts 与 S43一致：streams1/consumers1/messages2/bytes64/memory64、api `{total2,errors0,level5}`。

### 2. NAK 重投状态表（10 差分事件）

| 事件（`/jsz?consumers=1`，除标注 config） | delivered(consumer/stream) | ack_floor(consumer/stream) | num_ack_pending | num_redelivered | num_pending | 备注 |
|---|---|---|---|---:|---:|---:|---|
| after-create | 0/0 | 0/0 | 0 | 0 | 2 | 无 last_active |
| after-first-delivery（pull 收到 hello，reply `$JS.ACK.ORDERS.C1.1.1.1...`） | 1/1 + last_active | 0/0（无last_active） | 1 | 0 | 1 | 首条 delivered |
| after-nak-before-redelivery（`PUB $JS.ACK... 4\r\n-NAK\r\n` 尚未再次pull） | 1/1 + last_active | 0/0 | 1 | 0 | 1 | NAK标记待重投，未改变已交付计数 |
| after-nak-redelivery（再次 pull 收到 hello；reply `$JS.ACK.ORDERS.C1.2.1.2...`） | **2/1** + last_active更新 | 0/0 | 1 | **1** | 1 | 同stream seq1重投，consumer_seq推进；num_redelivered1 |
| after-nak-redelivery-config（`&config=1`） | 同上 | 同上 | 1 | 1 | 1 | consumer target config出现，metadata仅req.level |
| after-ack-redelivery（ACK 重投reply） | 2/1 + last_active | **2/1** + ack_floor.last_active | 0 | **0** | 1 | ACK清除重投pending，redelivered回0；floor consumer2/stream1 |
| after-second-delivery（pull 收到 world!!，reply `$JS.ACK.ORDERS.C1.1.2.3...`） | **3/2** + last_active更新 | 2/1 + last_active | 1 | 0 | 0 | delivered consumer3/stream2，下一消息正常交付 |
| after-ack-second | 3/2 + last_active | **3/2** + last_active | 0 | 0 | 0 | ACK推进floor到consumer3/stream2 |
| after-ack-second-streams-consumers-config | 同上 | 同上 | 0 | 0 | 0 | config=1同时含stream target与consumer target config |
| after-disconnect-consumers | 同上 | 同上 | 0 | 0 | 0 | 断开不改变已确认/pending |

- 全序列 top/api counters **保持 total2/errors0**：`CONSUMER.MSG.NEXT` pull 交付、`-NAK`、ACK 都不计入 `js_api_total/js_api_errors`；`js_api_metrics_exact` 保持 true（非 DIRECT.GET）。
- `num_redelivered`：候选 `pending.values().filter(deliveries>1).count()`；首次交付 deliveries1→0，NAK重投 deliveries2→1，ACK移除pending→0；第二次新消息 deliveries1→0。与参考 `len(o.rdc)` 在已测序列一致。
- `delivered.last_active` 在首条交付、NAK重投、第二条交付时更新；`ack_floor.last_active` 仅在 ACK重投/ACK第二条推进 floor 时更新；两个时间戳独立且归一化为占位符比较。
- `num_ack_pending`：未ACK首条/重投/第二条分别1；ACK重投后0；第二条未ACK1；ACK后0。`num_pending`：初始2→首条交付后1→NAK未改变1→重投仍1→ACK重投仍1（下一条world未交付）→第二条交付后0→ACK后0。

### 3. 明确未实现 / 边界

- 仅单节点、单账户、单 durable pull consumer 的 NAK 立即重投子集；不覆盖 ack_wait 超时自动重投时序、多次连续 NAK/重投、max_deliver 达上限、NAK 带延迟、重投后 `num_redelivered` 在多条 pending 的聚合差异（本测试一条 pending）；
- v0.47.0补充：官方 async-nats 客户端 S45 已覆盖 ack_wait 到期后下一次pull按需重投的 lazy 子集（详见 [nats-rs-client-testing.md](../nats-rs-client-testing.md)）；仍不覆盖持续waiting后台定时主动推送、push/heartbeat、多次连续超时/NAK、延迟NAK等。
- v0.48.0补充：S46 进一步覆盖两条pending同时ack_wait到期后的按序批量重投、num_redelivered聚合为2及逐条ACK；仍不覆盖持续waiting主动定时推送/push、延迟NAK、max_deliver、乱序ACK等。
- v0.49.0补充：S47覆盖同一消息连续两次lazy ack_wait超时重投；delivered consumer_seq递增1→2→3但num_redelivered保持1（唯一被重投消息数，不是重投次数）；仍不覆盖持续waiting主动timer推送/push、max_deliver、延迟NAK、乱序ACK等。
- v0.50.0补充：S48覆盖官方delayed NAK(AckKind::Nak(Some(300ms)))到期后下一次pull按需重投；发现并修复候选旧只识别精确`-NAK`而忽略`-NAK {"delay":<nanos>}`的问题；仍不覆盖无pull后台主动timer推送、持续waiting/push、多次连续NAK/max_deliver等。
- v0.51.0补充：S49已实现并验证max_deliver=2：同一消息第2次交付后达上限，到期不再重投；exhausted记录保留redelivered统计但从ack_pending剔除，下一条新消息正常交付及ACK。仍不覆盖max_deliver1、0/负值特殊语义、多pending部分耗尽混合、耗尽后手动ACK/DELETE、持续waiting主动timer/push等。
- v0.52.0补充：S50覆盖max_deliver=1：首次交付即耗尽，到期不再重投且从未redelivered（redelivered保持0），下一次pull直接交付下一条。仍不覆盖max_deliver0/负值特殊语义、多pending部分耗尽混合、耗尽后手动ACK/DELETE、持续waiting主动timer/push等。
- 不覆盖 push consumer、deliver_subject、flow control、idle heartbeat、持续 num_waiting 请求、pull no_wait 超时/heartbeat、consumer pause/priority_groups、direct consumers、consumer 更新/删除后的详情；
- file/Raft 集群、mirror/source、replicas/meta_cluster、多账户、DIRECT.GET counters、JS-on `$SYS`、多stream/多consumer排序之外的语义仍未实现；仅对已测状态/字段声明1:1；
- 版本v0.40.0未修改Rust服务端算法：S44验证的是S43已加入的 `last_active/ack_last_active` 与既有 `pending.deliveries` 计数在NAK重投路径上的正确性；新增正式Rust测试、差分、interop、文档/clean步骤。

## 验证

- Rust 总 **114 通过，0 失败**（库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring **17** + JetStream20 + **Rust external reference differential13**）；新增 `jsz_consumer_detail_tracks_nak_redelivery`（monitoring16→17）：
  - 初始 consumer_detail状态；首条pull/`delivered.last_active`；`-NAK`后待重投状态不变；重投delivered2/1、num_redelivered1、config target metadata；
  - ACK重投后floor2/1、redelivered0、pending1；第二条pull/ACK delivered3/2、floor3/2、pending0；全序列 `/jsz` API total2/errors0；S43既有 `jsz_dynamic_usage_api_counters_and_stream_details` 继续通过；
- 差分 `tests/differential/monitoring_jsz_consumer_redelivery.py`：参考/候选 **10 个归一化事件一致**（create + 首交付 + NAK未重投 + NAK重投/重投config + ACK重投 + 第二交付 + ACK第二 + 第二ACK后streams/consumers/config + 断开）；
- HTTP interop `tests/interop/monitoring_jsz_consumer_redelivery.py`：参考/候选各 **10 检查**，逐事件完整顶层/account_details/stream_detail/state/consumer_detail/config/last_active/num_redelivered；
- 既有S43差分12/interop12、S42差分22/interop22继续通过；Kiri 9/9最后实测在v0.39.0，本版v0.40 clean run因Docker Hub镜像拉取网络挂起，`KIRI_TIMEOUT=120`超时后按设计skipped（无报告、summary `kiri_smoke=null`），WSL路径全部通过；
- clean-test **77步**：第75 S44差分/日志107，第76 S44 interop/日志108–109；**第77 Rust外部参考差分/日志110**（`tests/reference_differential.rs`，纯Rust启动参考+候选，10 normalized events实际PASS；详见[rust-testing.md](../rust-testing.md)）；Kiri仍68/日志97（v0.41本次clean run以KIRI_SKIP=1诚实跳过，最后9/9实测v0.39.0）；证据 `artifacts/verification/v0.52.0/`；版本检查 **44 场景/220 图**。

## 1. 业务流程图

```mermaid
flowchart LR
    A["JetStream on: stream ORDERS orders.> 两条消息；durable pull consumer C1 explicit"] --> B["/jsz?consumers=1：初始 delivered0/0 ackfloor0/0 pending2"]
    B --> C["pull #1 收到 hello → delivered1/1+last_active ackpending1 pending1"]
    C --> D["PUB ACK回复 -NAK → 标记待重投；尚未变化：delivered1/1 redelivered0 pending1"]
    D --> E["pull #2 重投 hello → delivered2/1+last_active redelivered1 ackpending1 pending1"]
    E --> F["ACK重投 → ack_floor2/1+last_active redelivered0 ackpending0 pending1"]
    F --> G["pull #3 新消息 world!! → delivered3/2+last_active ackpending1 pending0 redelivered0"]
    G --> H["ACK第二条 → ack_floor3/2+last_active ackpending0 pending0"]
    E --> I["config=1：consumer_detail.config target metadata仅_nats.req.level"]
    H --> J["断开：已确认状态不变；API计数器全序列2/0"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    R(["GET /jsz?consumers=1"]) --> P["S43: consumers隐含streams/accounts；State锁；js_api_metrics_exact"]
    P --> C["按name排序stream/consumer，取consumer.config/created/filter_subject/next_seq/delivered/ack_floor/pending"]
    C --> D["js_consumer_json：delivered{seq,seq,last_active?}, ack_floor{seq,seq,last_active?}"]
    D --> Q{"config_option?"}
    Q -- "no" --> RM["remove type/config"]
    Q -- "yes" --> CF["config=jsz_target_stream_config(consumer.config)：metadata仅req.level/用户"]
    RM --> RD["num_redelivered=Σ pending.deliveries>1；num_ack_pending=pending.len；num_pending=filter/seq>=next_seq"]
    CF --> RD
    RD --> OUT["200 JSON：top/account/stream_detail+state/consumer_detail"]
    N["-NAK（js_ack）：pending.redeliver_at=now，不推进floor、不删除pending"] --> S["下一次pull选择redelivery；pending.deliveries++、delivered sequence推进、last_active更新"]
    S --> RD
    A["空ACK/+ACK js_ack：pending.remove→floor推进→ack_last_active"] --> RD
```

## 3. 数据流程图

```mermaid
flowchart LR
    MSG["JsStream messages seq1 hello, seq2 world!!"] --> PEND["JsPending{seq1,consumer_seq1,deliveries1,delivered_at,redeliver_at}"]
    PULL["pull NAK后 redelivery_messages"] --> DLV["delivered_stream_seq1; delivered_consumer_seq2; pending.deliveries2; pending.consumer_seq2; last_active=js_now()"]
    PULL --> ACKSUB["ACK subject deliveries2/stream1/consumer2..."]
    NAK["$-NAK payload"] --> PEND
    DLV --> DETAIL["js_consumer_json: delivered2/1+last_active; num_ack_pending1; num_redelivered1; num_pending1"]
    ACK["空ACK重投 reply"] --> REM["pending.remove(seq1)→ack_floor2/1;ack_last_active=js_now();num_redelivered0"]
    REM --> DETAIL2["js_consumer_json: delivered2/1+last_active; ack_floor2/1+last_active; num_ack_pending0; num_redelivered0; num_pending1"]
    DETAIL --> RESP["/jsz?consumers=1 200"]
    DETAIL2 --> RESP
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as RawClient
    participant A as consumer/stream
    participant U as HTTP脚本
    participant M as Jsz/consumer.info
    C->>A: CONSUMER.MSG.NEXT ORDERS.C1 {"batch":1}
    A-->>C: MSG hello reply=$JS.ACK.ORDERS.C1.1.1.1...
    U->>M: GET /jsz?consumers=1
    M->>A: info(): delivered{1,1,last_active},ack_floor{0,0},num_pending1,num_ack_pending1,rdc空
    M-->>U: 200 consumer_detail num_redelivered0
    C->>A: PUB $JS.ACK... 4\r\n-NAK\r\n
    A->>A: 将seq1标为可立即重投（pending保留，deliveries仍1）
    U->>M: GET /jsz?consumers=1
    M-->>U: 200 仍delivered1/1,num_ack_pending1,num_redelivered0,num_pending1
    C->>A: 再次CONSUMER.MSG.NEXT ORDERS.C1 {"batch":1}
    A->>A: 重投同seq1：delivered ConsumerSeq++→2,deliveries→2；rdc记录重投
    A-->>C: MSG hello reply=$JS.ACK.ORDERS.C1.2.1.2...
    U->>M: GET /jsz?consumers=1 / &config=1
    M->>A: info(): delivered{2,1,last_active},ack_floor{0,0},num_redelivered=len(rdc)=1,num_ack_pending1,num_pending1; Config(nil/full)
    M-->>U: 200 num_redelivered1；config=1 target metadata仅req.level
    C->>A: PUB 重投ACK reply 0
    A->>A: 确认seq1→ack_floor{2,1,last_active};清除pending/rdc
    U->>M: GET /jsz?consumers=1
    M-->>U: 200 delivered2/1,ack_floor2/1+last_active,num_redelivered0,num_ack_pending0,num_pending1,api仍2/0
    C->>A: MSG.NEXT → world!! reply=$JS.ACK.ORDERS.C1.1.2.3...
    U->>M: GET → delivered3/2+last_active,ack_floor2/1+last_active,num_ack_pending1,num_pending0,num_redelivered0
    C->>A: ACK第二条 reply 0
    U->>M: GET /jsz?streams=1&consumers=1&config=1
    M-->>U: 200 delivered3/2,ack_floor3/2+last_active,num_ack_pending0,num_pending0,num_redelivered0；API total2/errors0
    C--xA: 断开
    U->>M: GET /jsz?consumers=1 → 200 已确认状态不变
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP脚本
    participant F as jsz_json/js_consumer_json
    participant ST as JsConsumer/JsStream
    participant P as handle_js_api/js_ack/raw交付
    participant C as RawClient
    C->>ST: STREAM.CREATE + 2×PUB + CONSUMER.CREATE C1
    P->>ST: api_total2 errors0；pending空，delivered/ack_floor0
    U->>F: GET /jsz?consumers=1
    F-->>U: 200 delivered0/0,ack_floor0/0,num_redelivered0,num_pending2
    C->>P: CONSUMER.MSG.NEXT ORDERS.C1 {"batch":1}
    P->>ST: new_messages hello → pending{seq1,consumer_seq1,deliveries1,delivered_at}; next_seq2; delivered1/1; last_active=Some(js_now())
    P-->>C: MSG hello reply=$JS.ACK.ORDERS.C1.1.1.1...
    U->>F: GET /jsz?consumers=1
    F->>ST: js_consumer_json delivered含last_active，pending len1，redelivered(>1)0，num_pending1
    F-->>U: 200
    C->>P: PUB $JS.ACK... 4 -NAK
    P->>ST: js_ack payload=="-NAK" → pending.redeliver_at=now；不remove、不推进floor
    U->>F: GET /jsz?consumers=1
    F-->>U: 200 状态不变：delivered1/1,num_redelivered0,num_ack_pending1,num_pending1
    C->>P: 再次 CONSUMER.MSG.NEXT {"batch":1}
    P->>ST: redelivery_messages含seq1→pending.deliveries++→2;delivered_consumer_seq2;last_active再次=now；new_messages为空
    P-->>C: MSG hello reply=$JS.ACK.ORDERS.C1.2.1.2...
    U->>F: GET /jsz?consumers=1&config=1
    F->>ST: num_redelivered pending.deliveries>1→1；delivered2/1+last_active；config→metadata仅req.level
    F-->>U: 200
    C->>P: PUB 重投ACK reply 0
    P->>ST: js_ack pending.remove→ack_floor consumer2/stream1；ack_last_active=Some(now)
    U->>F: GET /jsz?consumers=1
    F-->>U: 200 delivered2/1,ack_floor2/1+last_active,num_ack_pending0,num_redelivered0,num_pending1,api2/0
    C->>ST: 第三次pull world!! → 新pending deliveries1, delivered consumer3/stream2,last_active
    U->>F: GET → 200 num_ack_pending1,num_pending0,num_redelivered0,ack_floor2/1+last_active
    C->>P: ACK第二条空payload
    P->>ST: pending.remove→ack_floor3/2,ack_last_active；pending空
    U->>F: GET /jsz?streams=1&consumers=1&config=1
    F-->>U: 200 delivered3/2,ack_floor3/2+last_active,num_ack_pending0,num_pending0,num_redelivered0；api仍2/0
    C--xA: 断开
    U->>F: GET /jsz?consumers=1 → 200 状态保持
```

## 6. 追踪与验证

| 规则 | nats-server v2.15.4 | nats-rs | 测试/证据 |
|---|---|---|---|
| `-NAK`前 | pending保留，delivered/pending计数不变 | js_ack `-NAK`仅pending.redeliver_at=now并return | Rust after-nak断言；差分/互操作事件2 |
| NAK重投 | 同stream seq重投，delivered consumer_seq++、deliveries++、rdc→NumRedelivered1、last_active更新 | redelivery_messages路径 delivered_consumer_seq++、pending.deliveries++、last_active=js_now | Rust重投后delivered2/1,num_redelivered1；差分/互操作事件3/4 |
| ACK重投 | ack_floor consumer2/stream1 + last_active，pending/rdc清除，num_redelivered0 | js_ack remove→ack_floor seq.max、ack_last_active=Some；pending空→num_redelivered0 | Rust ACK重投后floor2/1/redelivered0；差分/互操作事件5 |
| 第二条新消息/ACK | delivered3/2、floor3/2、pending0、num_ack_pending0，last_active独立更新 | 新消息 deliveries1；js_ack remove；同S43 | Rust第二pull/ACK断言；差分/互操作事件6/7/8/9 |
| API counters不变 | pull/NAK/ACK不计apiTotal/errors | handle返回None但NEXT非DIRECT.GET→不加total/exact保持；ACK路径不触及JS API wrapper | Rust重投后及最终 `/jsz` api total2/errors0；差分/互操作top所有事件2/0 |
| 配置投影 | optCfg时consumer.config metadata仅req.level/用户 | jsz_target_stream_config过滤metadata | Rust重投config断言；差分config事件；interop完整 |
| 回归 | S42/S43/S38/S39 | 原有状态机未新增分支；S43 last_active与js_ack路径复用 | Rust114（含13 Rust external differential实际PASS，其中11个官方async-nats客户端）；S42/S43差分/互操作回归；Kiri最后9/9实测v0.39.0，v0.40/v0.41因镜像拉取网络问题skipped |

**差分结果**：`monitoring_jsz_consumer_redelivery.py` 参考/候选 **10 个归一化事件一致**（仅server_id/now/config.max_*/store_dir/RFC3339时间戳/排序归一化）。

**HTTP interop**：`monitoring_jsz_consumer_redelivery.py` 参考/候选各 **10 检查**通过（完整对象，含 num_redelivered/config/last_active）。
