# S23 KV keys/history/watch：ordered consumer、last_per_subject 与剩余数 metadata

**范围**：在单账户内存 JetStream / KV 上实现 nats-py KV 查询路径所需的 ordered push consumer 子集：
- 无名称 ephemeral consumer 创建 `CONSUMER.CREATE.<stream>`：生成唯一名称
  `ephemeral_<n>`（响应 name/config.name 使用该名称；参考为随机名，差分不比较随机名）；
- ordered consumer 配置保留：
  - `deliver_subject`（随机 inbox）、`filter_subject`、`headers_only`、
    `flow_control`、`idle_heartbeat`、`inactive_threshold`、`deliver_policy`；
  - nats-py ordered 创建时传入 `ack_policy=none`、`max_deliver=1`、`flow_control=true`、
    `idle_heartbeat=5s`、`max_deliver` 等；候选保留这些配置；
- 推送交付：
  - `deliver_policy=last_per_subject`：对 seq>=next_seq 且匹配 filter 的消息，按**精确 subject**
    只保留最后一条，再按 seq 升序交付；`all` 交付全部匹配消息；
  - `ack_policy=none`：不插入 pending、不等待 ACK，`num_ack_pending=0`、ack_floor 保持 0，
    delivered consumer/stream seq 仍按交付递增；
  - `headers_only=true`：交付空 payload，但保留原始消息用户 headers（如 `KV-Operation: DEL`）；
  - `$JS.ACK.<stream>.<consumer>.<deliveries>.<stream_seq>.<consumer_seq>.<timestamp>.<pending>`
    的最后一个 token 为**剩余待交付消息数**（当前批次 total - index - 1），
    对应 nats-py `msg.metadata.num_pending` / KV Entry `delta`；
    例：history a 的 v1/v2/v3 delta=2/1/0；watchall 的 a delta=1、b DEL delta=0；
- KV 查询（bucket `CFG`，`history=3`，内存）：
  - 写入 a=v1/v2/v3（rev1..3）、b=bee（rev4）、delete b（DEL 墓碑 rev5）；
  - `kv.keys()`：通过 watchall(ignore_deletes=True, meta_only=True) 得到 `["a"]`
    （b 的 DEL 墓碑被忽略）；
  - `kv.history("a")`：`[(a,v1,rev1,delta2,op None),(a,v2,rev2,delta1),(a,v3,rev3,delta0)]`；
  - `kv.history("b")`：`[(b,bee,rev4,op None,delta1),(b,b"",rev5,op DEL,delta0)]`；
  - `kv.watch("a")`（last_per_subject）：初始仅 `(a,v3,rev3,None,delta0)`；
  - `kv.watch("b")`：初始仅 DEL 墓碑 `(b,b"",rev5,DEL,delta0)`；
  - `kv.watchall()`：`(a,v3,rev3,None,delta1)`、`(b,b"",rev5,DEL,delta0)`；
  每个 watcher 在收到 `meta.num_pending==0` 的末条消息后收到 nats-py 的 None 终止标记。

**不包含 / 声明限制**：
- 只实现 KV 初始快照所需的 ordered consumer 子集；**不发送**
  flow control 请求响应帧、idle heartbeat 消息、`Nats-Last-Consumer`/`Nats-Consumer-Stalled` 等
  全部头部，也不实现 ordered consumer 断点重置/自动重建；长时间存活、慢消费者、掉线重连后
  watch 的完整行为不在范围；
- `inactive_threshold` 只保留配置，不做空闲 consumer 清理；ephemeral consumer 不会自动 GC；
  ephemeral 名称生成规则与参考随机名不同；
- 只验证 KV history=1/3 的初始 keys/history/watch；不保证 watch 持续接收后续更新超过初始终止逻辑、
  no_wait/flow-control 等通用 ordered consumer 全部语义；
- 不执行 KV TTL/max_age/max_bytes/deny_delete/deny_purge/direct=true KV；
  不实现 object store、file/Raft/集群；
- 仍不支持 max_bytes/max_age、CONSUMER.PAUSE/RESUME/GET/RESET、consumer 历史持久化等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["create_key_value CFG history=3 memory"] --> B["put a=v1/v2/v3 → rev1/2/3；put b=bee → rev4；delete b → DEL rev5"]
    B --> C["kv.keys() → ['a']（忽略 b 的 DEL 墓碑）"]
    B --> D["kv.history('a') → v1 rev1 delta2、v2 rev2 delta1、v3 rev3 delta0"]
    B --> E["kv.history('b') → bee rev4 delta1、DEL 空值 rev5 delta0"]
    B --> F["kv.watch('a') → 仅最新 v3 rev3 delta0"]
    B --> G["kv.watch('b') → 仅 DEL rev5 delta0"]
    B --> H["kv.watchall() → a v3 delta1、b DEL delta0"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    W(["kv.keys()/history()/watch()"]) --> S["js.subscribe(ordered_consumer=True, flow_control=True, ack_policy=none...)"]
    S --> C{"CONSUMER.CREATE.<stream> 路径有名称?"}
    C -- "否（ephemeral）" --> N["生成 ephemeral_N 名称；解析 config；创建 JsConsumer"]
    C -- "是" --> N
    N --> SUB["客户端 SUB deliver_subject"]
    SUB --> TRIG["js_trigger_push_for_subject → js_push_deliver"]
    TRIG --> DP{"deliver_policy=last_per_subject?"}
    DP -- "是" --> LP["按精确 subject 保留最高 seq 的消息；按 seq 升序"]
    DP -- "否" --> ALL["交付所有匹配且 seq>=next_seq 的消息"]
    LP --> H{"ack_policy=none?"}
    ALL --> H
    H -- "是" --> NP["不插入 pending；num_ack_pending 保持0；递减 pending token=剩余交付数"]
    H -- "否" --> AP["插入 pending（S16 语义）"]
    NP --> HO{"headers_only?"}
    HO -- "是" --> EMPTY["payload 置空；保留原始 headers（KV-Operation 可见）；ACK reply 仍带 metadata"]
    HO -- "否" --> DATA["原 payload + headers"]
    EMPTY --> M["nats-py 解析 metadata：sequence/delta/num_pending；末条 pending=0 发 None 终止标记"]
    DATA --> M
```

## 3. 数据流程图

```mermaid
flowchart LR
    MSG["JsStream.messages：a seq1/2/3、b seq4 + DEL seq5"] --> SEL["js_push_deliver：filter + seq>=next_seq + last_per_subject"]
    SEL --> DELIV["JsDelivery：subject、headers、ACK reply、payload"]
    ACK["ack_reply_subject：deliveries, stream_seq, consumer_seq, timestamp, pending_token"] --> META["nats-py Msg.Metadata / KV Entry.delta"]
    DELIV --> CLIENT["KV watcher：Entry(key,value,revision,operation,delta,created)"]
    MSG --> CINFO["JsConsumer：next_seq/delivered_*/ack_floor/pending"]
    CINFO --> INFO["CONSUMER.INFO：delivered/ack_floor/num_ack_pending/num_pending"]
    SEL --> HEADERS["headers_only=true 时空 payload + 原 headers：KV-Operation=DEL"]
    HEADERS --> KEYS["keys/watch：ignore_deletes 判断"]
```

关键口径：

- ACK reply 的最后 token 为 current batch 剩余交付数，不是 ack pending 数量；对 ordered
  consumer（ack none）没有 pending，末条为 0，使 nats-py 在初始快照完成后终止；
- `last_per_subject` 每个精确 subject 只交付最高 seq 的当前消息，墓碑也作为该 subject 的最新消息
  交付（由客户端按 ignore_deletes/op 处理）；
- `history` 使用 deliver_policy 默认 all（filter 为单 key 的 `$KV.CFG.<key>`），
  按 stream seq 递增交付所有保留 revision；`history=3` 使 a 保留三条；
- `watch/watchall/keys` 使用 last_per_subject：watchall 先 a 后 b（seq 3 < 5），
  delta 分别为 1、0；
- 动态创建/ts 不计入差分；事件仅比较 keys、history/watch 的
  key/value/revision/operation/delta 列表。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py KV 客户端
    participant S as nats-server JetStream
    participant M as Stream KV_CFG
    C->>S: create_key_value CFG history=3 memory
    C->>S: put a v1/v2/v3, put b bee, delete b（DEL 墓碑）
    C->>S: CONSUMER.CREATE.KV_CFG ordered（deliver_policy=last_per_subject, ack_policy=none, headers_only=true, flow_control=true...）
    S-->>C: ConsumerInfo(name=随机 ephemeral, deliver_subject=_INBOX.x)
    C->>S: SUB _INBOX.x
    S-->>C: MSG $KV.CFG.a(空 payload, metadata pending1) / HMSG $KV.CFG.b(KV-Operation:DEL, pending0)
    C->>S: CONSUMER.INFO / metadata 判定 num_pending==0 → watcher 终止
    C->>S: CONSUMER.CREATE.KV_CFG ordered history（deliver_policy=all, filter=$KV.CFG.a）
    S-->>C: MSG a v1(pending2) / v2(pending1) / v3(pending0) → history 列表
    C->>S: CONSUMER.CREATE.KV_CFG ordered watchall（last_per_subject）
    S-->>C: a v3(pending1) / b DEL(pending0) → watchall 列表
```

上游依据：`server/consumer.go` 的 ordered/ephemeral consumer、`last_per_subject` 交付、
`ack_policy=none` 不跟踪 pending、`headers_only` 空 payload 保留 headers、ACK reply metadata
（num_pending 为剩余待交付数）、`inactive_threshold`/heartbeat/flow-control（本版仅保留配置）；
nats-py 2.17 `KeyValue.keys/history/watch/watchall` 的 ordered consumer 创建、
`Msg.Metadata` 解析与 None 终止标记。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py KV 客户端
    participant P as client_task PUB/SUB
    participant H as handle_js_api/consumer create
    participant D as js_push_deliver
    participant M as State.js_streams/KV_CFG
    C->>P: PUB $JS.API.CONSUMER.CREATE.KV_CFG（无名称 ephemeral）
    P->>H: 生成 ephemeral_N；js_parse_consumer_config 保留 ordered 配置；创建 JsConsumer
    H-->>C: consumer_create_response name=ephemeral_N config=...
    C->>P: SUB _INBOX.deliver
    P->>D: js_trigger_push_for_subject
    D->>M: 匹配 filter；last_per_subject 按精确 subject 取最高 seq；ack_policy=none 不入 pending
    D-->>C: MSG/HMSG（headers_only data空；ACK reply pending_token=剩余数）
    C->>P: metadata pending=0 → watcher 终止，kv.keys/watch/history 返回
    C->>P: CONSUMER.INFO ephemeral_N → num_ack_pending0，delivered递增，num_pending0
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| ephemeral consumer 创建（无名称）与 ordered 配置保留 | `jsConsumerCreateRequest` 无名称生成随机消费者名；ConsumerConfig | consumer create 无 tail 分支：检查 stream、生成 `ephemeral_N` 唯一名、调用 js_parse_consumer_config；保留 deliver_subject/filter/flow_control/idle_heartbeat/headers_only/ack_policy=none 等 | `tests/jetstream.rs` 14 个测试；`jetstream_kv_watch.py`；`nats_py_jetstream_kv_watch.py` |
| last_per_subject 交付 | consumer deliver last_per_subject | `js_push_deliver`：按精确 subject 取最高 seq，再按 seq 排序 | Rust watchall/keys 断言；差分 `kv-watch-a/b/watchall`；nats-py watch/watchall/keys |
| ack_policy=none 不计 pending | consumer ack none | `js_push_deliver` 的 ack_none 分支不 insert pending；delivered/next_seq 仍递增 | Rust consumer info num_ack_pending0/ack_floor0；nats-py keys/history/watch 通过 |
| ACK reply pending token=剩余数、metadata delta | ACK reply token num_pending | `pending_token=total_messages-index-1` 传给 ack_reply_subject；nats-py metadata.delta | Rust 断言 ack last token 1/0、history 2/1/0；差分 history/watch delta；nats-py history_a/watchall 断言 |
| headers_only=true 空 payload 保留原 headers | consumer headers_only | `js_push_deliver` data 置空、headers 保留；b DEL 墓碑以 HMSG 交付 | Rust Hmsg headers 包含 KV-Operation: DEL；nats-py keys ignore_deletes；差分 keys/history/watch |
| KV keys/history/watch 初始快照 | nats-py KeyValue.keys/history/watch 走 ordered subscribe | ephemeral consumer + 上述交付；history=3 的 max_msgs_per_subject 保留三条 revision | Rust；差分 6 事件；nats-py KV watch/history 互操作 |

**差分结果**：`tests/differential/jetstream_kv_watch.py` 共 **6 个归一化事件**：
`kv-keys`、`kv-history-a`、`kv-history-b`、`kv-watch-a`、`kv-watch-b`、`kv-watchall`；
全部与参考一致（条目列表逐字段 key/value/revision/operation/delta）。
