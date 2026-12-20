# S22 JetStream Consumer 管理：CONSUMER.LIST / NAMES 与 deliver_policy=new 初始状态

**范围**：在单账户内存 JetStream 中实现 Consumer 管理 API：
- `CONSUMER.LIST.<stream>`：
  - 请求 `{}`、空 payload 或 `{"offset":n}`；
  - 按 Consumer 名称字典序排序；`total` 为总数；`limit=256`；
    offset 超过总数时钳制为 `total`（返回空数组但 `offset=total`）；
  - 响应 `consumer_list_response {total,offset,limit,consumers:[...]}`；
  - 每个条目由 consumer info 去掉 `type` 并投影：
    `stream_name,name,created,config,delivered,ack_floor,num_ack_pending,num_redelivered,num_waiting,num_pending,ts`；
  - LIST 的 `config.metadata` 只保留 `{"_nats.req.level":"0"}`（不含 level/ver）；
- `CONSUMER.NAMES.<stream>`：
  - 请求 `{}`/空 payload/`{"offset":n}`；按名称排序，`total`、`limit=1024`；
    offset 超过总数钳制为 total；`consumers` 为名称字符串数组；
  - 响应 `consumer_names_response {total,offset,limit,consumers:[...]}`；
- 缺失 Stream：两类响应均返回错误体
  `{type,error:{code:404,err_code:10059,description:"stream not found"},total:0,offset:0,limit:0,consumers:[]}`；
- deliver_policy 初始状态：
  - `all`：`next_seq = first_seq`（新流从 1 起），delivered/ack_floor stream_seq=0，
    num_pending 为 filter 匹配的所有消息数；
  - `new`：创建时跳过历史，`next_seq = last_seq+1`、`delivered.stream_seq = last_seq`、
    `ack_floor.stream_seq = last_seq`（consumer_seq 仍 0），`num_pending=0`；
  - 例：Stream 3 条消息，alpha(all) pending3；beta(new, filter orders.b) delivered/ack_floor=3、
    pending0；zeta push(all) pending3；
- nats-py 2.17.0 `js.consumers_info(stream)`、`js.consumers_info(stream, offset=1/10)`；
  `CONSUMER.NAMES` 用原始 API 请求验证。

**不包含 / 声明限制**：
- LIST/NAMES 只支持 offset；不支持 limit/过滤/其它请求字段（未知字段返回 400/10025，
  与参考有效路径一致；服务端偏移/排序已验证）；不实现 CONSUMER.PAUSE/RESUME/GET/RESET/
  priority/pinned 等管理操作；
- 只验证 deliver_policy all 与 new 的初始化；不完整实现 last/last_per_subject/
  by_start_sequence/by_start_time 的初始/恢复语义（ordered KV watcher 依赖项仍未实现）；
- Consumer LIST 条目不做 push_bound 动态字段跟踪；不迁移/持久化 consumer；不执行 max_deliver/
  max_ack_pending；不改变 S14/S15/S16 的消费语义；
- 仍无 file/Raft/集群、KV history/watch/keys、jetstream limits max_bytes/max_age 等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 Stream ORDERS 并发布 3 条：orders.a/one、orders.b/two、orders.a/three"] --> B["创建消费者 alpha(all)、beta(new, orders.b)、zeta(push all)"]
    B --> C["CONSUMER.LIST：alpha/beta/zeta 排序返回"]
    C --> D["验证 alpha pending3、beta pending0 且 delivered/ack_floor stream_seq3、zeta pending3"]
    D --> E["LIST offset1 → beta/zeta；offset10 → offset3 空数组"]
    B --> F["CONSUMER.NAMES：alpha/beta/zeta，offset10 → offset3 空"]
    G["CONSUMER.LIST.MISSING"] --> H["404/10059 stream not found，total0/offset0/limit0/consumers[]"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    API(["$JS.API.CONSUMER.*"]) --> K{"子命令"}
    K -- "CONSUMER.LIST" --> L0["取 stream；缺失→404 error 响应带 total0/offset0/limit0/consumers[]"]
    L0 --> L1["解析 offset（空 payload→0）；未知字段→400/10025"]
    L1 --> L2["names=consumers.keys 排序；total；offset=min(requested,total)；limit=256"]
    L2 --> L3["取 slice；每项 js_consumer_json 去 type；config.metadata→{req.level:0}；输出"]
    K -- "CONSUMER.NAMES" --> N0["同样的 stream/offset 校验"]
    N0 --> N1["names 排序；limit=1024；slice 为字符串数组"]
    N1 --> NR["consumer_names_response {total,offset,limit,consumers}"]
    K -- "CONSUMER.CREATE deliver_policy=new" --> C0["next_seq=last_seq+1；delivered.stream_seq=last_seq；ack_floor.stream_seq=last_seq；consumer_seq=0"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    STATE["State.js_streams[ORDERS].consumers: BTree/HashMap<name, JsConsumer>"] --> SORT["名称排序"]
    SORT --> LIST["CONSUMER.LIST：consumer→json 去 type/metadata 投影；limit256；offset clamp"]
    SORT --> NAMES["CONSUMER.NAMES：仅名称数组；limit1024；offset clamp"]
    CFG["Consumer.config: deliver_policy / filter_subject / metadata"] --> INFO["js_consumer_json：config 全字段（info/create 保留 level/ver）"]
    STATE2["JsConsumer: next_seq, delivered/ack_floor seqs, pending"] --> CALC["num_pending：stream.messages 中 seq>=next_seq 且匹配 filter 的数量"]
    CALC --> INFO
    INFO --> LISTITEM["LIST item：stream_name,name,created,config,delivered,ack_floor,num_*,ts"]
```

口径/差异：

- Consumer 名称排序为字典序（alpha、beta、zeta）；offset 超出总数时返回 `offset=total`、
  空 `consumers`，`total` 不变；
- LIST 的 config 与 consumer INFO 的 config 字段相同（包含 ack_wait/max_ack_pending/num_replicas 等），
  但 LIST 的 metadata 只保留 `_nats.req.level:"0"`；created/ts 动态值归一化为 `<time>`；
- beta 为 `deliver_policy=new`：参考/候选一致为 delivered.stream_seq=3、ack_floor.stream_seq=3、
  delivered.consumer_seq=0、ack_floor.consumer_seq=0、num_pending=0；
- alpha/zeta 为 all：delivered/ack_floor 全 0，num_pending=3；
- 缺失 Stream 错误保留完整响应骨架（非仅 error 字段）；未知字段/错误 400/10025 候选同样返回
  骨架；有效 offset/名称数组逐字段比较。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 管理客户端
    participant S as nats-server JetStream
    C->>S: STREAM.CREATE.ORDERS orders.* memory
    C->>S: PUB orders.a one / orders.b two / orders.a three
    C->>S: CONSUMER.CREATE.ORDERS.alpha.orders.* deliver_policy=all
    C->>S: CONSUMER.CREATE.ORDERS.beta.orders.b deliver_policy=new
    C->>S: CONSUMER.CREATE.ORDERS.zeta.orders.* deliver_subject=_INBOX.zeta
    C->>S: CONSUMER.LIST.ORDERS {}
    S-->>C: consumer_list_response total3 offset0 limit256 [alpha,beta,zeta]
    C->>S: CONSUMER.LIST.ORDERS {"offset":1}
    S-->>C: offset1 [beta,zeta]；offset10 → offset3 []
    C->>S: CONSUMER.NAMES.ORDERS {}
    S-->>C: consumer_names_response total3 offset0 limit1024 [alpha,beta,zeta]
    C->>S: CONSUMER.NAMES.ORDERS {"offset":1}
    S-->>C: offset1 [beta,zeta]；offset10 → offset3 []
    C->>S: CONSUMER.LIST.MISSING {}
    S-->>C: 404/10059 stream not found + total0/offset0/limit0/consumers[]
```

上游依据：`server/jetstream_api.go` 的 `jsConsumerListRequest`/`jsConsumerNamesRequest` 与
consumer 创建请求；`server/consumer.go` 的 deliver_policy/new 初始 delivered/ack_floor 状态；
nats-py 2.17 `JetStreamManager.consumers_info(offset)`（`$JS.API.CONSUMER.LIST`）、
`ConsumerInfo.from_response`。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 管理客户端
    participant P as client_task PUB
    participant H as handle_js_api
    participant M as State.js_streams
    C->>P: PUB $JS.API.CONSUMER.LIST.ORDERS reply=_INBOX {"offset":1}
    P->>H: CONSUMER.LIST 分支（在 CONSUMER.CREATE 之前）
    H->>M: get(ORDERS)；names.sort；total3；offset=min(1,3)；slice(1..)
    H->>M: js_consumer_list_item：js_consumer_json 去 type；metadata→{req.level:0}
    H-->>C: consumer_list_response total3 offset1 limit256 [beta,zeta]
    C->>P: PUB $JS.API.CONSUMER.NAMES.ORDERS {"offset":10}
    H->>M: names.sort；offset=min(10,3)=3；slice → []
    H-->>C: consumer_names_response total3 offset3 limit1024 []
    C->>P: PUB $JS.API.CONSUMER.CREATE...beta deliver_policy=new
    H->>M: next_seq=last_seq+1；delivered/ack_floor stream_seq=last_seq
    C->>P: CONSUMER.LIST/NAMES.MISSING
    H-->>C: 404/10059 stream not found + 空骨架
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| CONSUMER.LIST 排序/offset/limit256/条目投影 | `jsConsumerListRequest`；consumer list 序列化 | `CONSUMER.LIST` 分支、`js_consumer_list_item`、metadata 投影、offset clamp | `tests/jetstream.rs` 13 个测试；`jetstream_consumer_admin.py`；`nats_py_jetstream_consumer_admin.py` |
| CONSUMER.NAMES 排序/offset/limit1024 | `jsConsumerNamesRequest` | `CONSUMER.NAMES` 分支、名称排序、offset clamp | Rust/差分；nats-py 原始 CONSUMER.NAMES |
| 缺失 Stream 错误骨架 | 404/10059 stream not found + total0/offset0/limit0/consumers[] | 两分支相同错误 JSON | Rust/差分 `consumer-list-missing`/`consumer-names-missing`；nats-py 原始请求断言 |
| deliver_policy=new 初始状态 | `Consumer` new policy：delivered/ack_floor stream_seq=last_seq、next=last+1 | consumer 创建初始化：new 分支赋值；num_pending 按 next_seq 计算 | Rust/差分 beta state；nats-py `delivered.stream_seq==3`/`ack_floor.stream_seq==3`/`num_pending==0` |
| LIST config metadata 仅 req.level；create/info 保留 level/ver | list 响应投影 | `js_consumer_list_item` 覆盖 metadata；`js_consumer_json` 其它路径保留完整 metadata | Rust/差分 config 全字段；nats-py metadata 断言 |

**差分结果**：`tests/differential/jetstream_consumer_admin.py` 共 **8 个归一化事件**：
`consumer-list`、`consumer-list-offset-1`、`consumer-list-offset-10`、
`consumer-names`、`consumer-names-offset-1`、`consumer-names-offset-10`、
`consumer-list-missing`、`consumer-names-missing`；全部与参考一致。
