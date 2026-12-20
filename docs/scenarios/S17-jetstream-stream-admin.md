# S17 JetStream Stream 管理与消息删除

**范围**：在单账户内存 JetStream 基础上增加管理 API：
- `STREAM.UPDATE.<name>`：请求必须有匹配 `name` 的 JSON config；将请求字段合并进现有
  Stream config（如 `description`、`max_msgs`、`subjects`、`storage` 等）；保留已有
  `created`、messages/seq 状态；响应类型 `stream_update_response`（config/created/state/ts）；
  缺少或错误的 `name` 返回 `error.code=500, err_code=10052`，描述与上游相同；
- `STREAM.LIST`：支持 `{}` 或 `{"offset":n}`，按 Stream 名称排序，`total` 为总数，
  `limit=256`，默认返回分页后的 Stream 列表；每个条目包含 config/created/state/ts；
  LIST 的 config.metadata 仅保留 `_nats.req.level:"0"`（上游 list 投影行为）；
- `STREAM.NAMES`：支持 `{}` 或 `{"offset":n}`，按名称排序，`total`、`limit=1024`、
  名称数组分页；
- `STREAM.MSG.DELETE.<name>`：请求 `{"seq":n}`，成功 `success:true` 并移除该消息；
  Stream state：`messages` 减少、`num_deleted` 增加、`first_seq`/`last_seq`/`last_ts`
  保持、`num_subjects` 按剩余消息重算；已删除 seq 的 MSG.GET 返回
  `404 / err_code 10037 / "no message found"`；
- nats-py 2.17.0 `js.update_stream`、`js.streams_info()`、`js.streams_info(offset=...)`、
  `js.delete_msg`、`js.get_msg` 互操作；`STREAM.NAMES` 用原始 API 请求验证。

**不包含 / 声明限制**：
- 不执行 `max_msgs`/`max_bytes`/`max_msg_size`/`max_age`/`discard` 等限额策略；
  UPDATE 只更新 config 并保留当前内存状态，不追回/驱逐历史消息；
- 不检查 subjects 与其它 Stream 的重叠（上游重叠会返回 10065；候选接受配置）；
- STREAM.LIST 只支持 `offset`；STREAM.NAMES 自 v0.19.0/S26 起额外支持 `subject`、
  offset clamp 与空 `streams:null`（见 S26）；两者携带 `limit` 等未知字段返回 400/10025
  `invalid JSON: json: unknown field "limit"`；`limit` 固定为 256/1024；
- `STREAM.UPDATE` 不验证不可变字段/consumer 状态迁移；不实现 consumer 配置变更；
- `STREAM.MSG.DELETE` 不支持 `no_erase`/secure delete 选项（仅 seq 删除）；
  删除不重写 `first_seq/last_seq`，不做 tombstone 的 `deleted` 列表输出（只输出 `num_deleted`）；
- 仍缺 `DIRECT.GET`、带 `seq/filter/keep` 参数的 PURGE、STREAM.MSG.GET 的 next_by_subj、
  流限额执行、去重窗口、TTL/rollup、file 存储、Raft、KV/Object Store 等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["运维创建 ORDERS/AUDIT 两个内存 Stream"] --> B["STREAM.UPDATE.ORDERS：description=updated, max_msgs=100"]
    B --> C["配置更新，3 条已存消息和 seq 状态保留"]
    C --> D["STREAM.LIST / STREAM.NAMES：查看排序后的 Stream 与分页"]
    D --> E["STREAM.MSG.DELETE.ORDERS seq=2"]
    E --> F["state: messages2,num_deleted1,first_seq1,last_seq3,num_subjects1"]
    F --> G["GET seq2 → 404/10037 no message found；GET seq3 仍可得 again"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    API(["$JS.API.STREAM.* 请求"]) --> K{"子命令"}
    K -- "STREAM.UPDATE" --> U1{"请求 name == 路径名?"}
    U1 -- "否" --> UERR["stream_update_response error 500/10052"]
    U1 -- "是" --> U2["取现有 JsStream.config；合并请求字段；重注入 metadata；更新 subjects"]
    U2 --> U3["响应 config/created/state/ts，state 不清空"]
    K -- "STREAM.LIST" --> L1["解析 offset；未知字段→400/10025"]
    L1 --> L2["按 name 排序；total；slice(offset..offset+256)；条目 config.metadata 仅 req.level"]
    K -- "STREAM.NAMES" --> N1["按 name 排序；total；slice(offset..offset+1024)"]
    K -- "STREAM.MSG.DELETE" --> D1["解析 seq；messages.remove(seq)；num_deleted++"]
    D1 --> D2["响应 success:true 或 404/10037 no message found"]
    K -- "STREAM.MSG.GET 已删除" --> GERR["流 msg_get_response error 404/10037 no message found"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    REQ["UPDATE 请求 JSON"] --> CFG["JsStream.config（合并字段）"]
    CFG --> STREAM["JsStream.subjects / messages / num_deleted"]
    STATE["state: messages / bytes(approx) / first_seq / last_seq / num_subjects / num_deleted / consumer_count"] --> RESP["UPDATE/INFO/LIST 的 state"]
    STREAM --> LIST["STREAM.LIST：按 name 排序 + offset，limit256；config.metadata 清理"]
    STREAM --> NAMES["STREAM.NAMES：按 name 排序 + offset，limit1024"]
    DREQ["{\"seq\":2}"] --> DEL["messages.remove(2)；num_deleted += 1"]
    DEL --> STATE
    DEL --> GETERR["MSG.GET seq2 → error 404/10037 no message found"]
```

口径/差异：

- UPDATE 响应无 `total/offset/limit/cluster/did_create`；config 中 metadata 重新注入
  `_nats.level/_nats.req.level/_nats.ver`。
- LIST 条目没有 `type/total/offset/limit/cluster`；LIST 的 config.metadata 只保留
  `_nats.req.level:"0"`；`limit=256`。
- NAMES 的 streams 是排序后的名称数组，不返回 config；`limit=1024`。
- `state.bytes` 仍为近似值，差分只比较是否非零；created/ts/msg time 归一化为 `<time>`；
  `state.num_deleted` 在非零时输出。
- LIST/NAMES 默认 `offset=0`；STREAM.LIST offset 大于总数返回空数组、total 仍总数；
  STREAM.NAMES 自 S26 起 offset 钳制到 total、空结果 streams 为 null（见 S26）。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 管理员
    participant S as nats-server JetStream
    participant M as Stream store
    C->>S: PUB $JS.API.STREAM.UPDATE.ORDERS {"name":"ORDERS",...}
    S->>M: validate name；merge config；保留 messages/created
    S-->>C: stream_update_response {config,created,state,ts}
    C->>S: PUB $JS.API.STREAM.LIST {"offset":0}
    S->>M: sorted names [AUDIT,ORDERS]；total2；limit256
    S-->>C: stream_list_response {total2,offset0,limit256,streams[]}
    C->>S: PUB $JS.API.STREAM.NAMES {"offset":1}
    S->>M: sorted names slice → [ORDERS]
    S-->>C: stream_names_response {total2,offset1,limit1024,streams:[ORDERS]}
    C->>S: PUB $JS.API.STREAM.MSG.DELETE.ORDERS {"seq":2}
    S->>M: remove seq2；num_deleted+1；保留 first_seq/last_seq
    S-->>C: stream_msg_delete_response {"success":true}
    C->>S: PUB $JS.API.STREAM.MSG.GET.ORDERS {"seq":2}
    S-->>C: msg_get_response error {404,10037,"no message found"}
    C->>S: PUB $JS.API.STREAM.MSG.GET.ORDERS {"seq":3}
    S-->>C: msg_get_response {subject,seq,data,time}
```

上游依据：`server/jetstream_api.go` 的 `jsStreamUpdateRequest`、`jsStreamListRequest`、
`jsStreamNamesRequest`、`jsMsgDeleteRequest`；`server/stream.go` 的 `update`、
`getMsg`/`deleteMsg`、stream list/names 处理；`server/monitor` 无关；nats-py 2.17
`update_stream`、`streams_info`、`delete_msg`、`get_msg`。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 管理员
    participant P as client_task PUB
    participant A as handle_js_api
    participant M as State.js_streams
    participant R as publish_internal
    C->>P: PUB $JS.API.STREAM.UPDATE.ORDERS
    P->>A: STREAM.UPDATE branch
    A->>M: get_mut(ORDERS)；merge config；注入 metadata；更新 subjects
    A-->>P: response bytes
    P->>R: publish_internal(reply, response)
    R-->>C: MSG reply stream_update_response
    C->>P: PUB $JS.API.STREAM.LIST {"offset":0}
    P->>A: STREAM.LIST branch
    A->>M: 收集并排序 names；取 JsStream；js_stream_list_item(metadata清理)
    A-->>C: stream_list_response {total,offset,limit256,streams[]}
    C->>P: PUB $JS.API.STREAM.NAMES {"offset":1}
    A-->>C: stream_names_response {total,offset1,limit1024,streams:[ORDERS]}
    C->>P: PUB $JS.API.STREAM.MSG.DELETE.ORDERS {"seq":2}
    A->>M: messages.remove(2)；num_deleted++
    A-->>C: stream_msg_delete_response {success:true}
    C->>P: MSG.GET seq2
    A-->>C: stream_msg_get_response error {404,10037,"no message found"}
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| UPDATE 需要匹配 name、合并 config、保留 state | `jsStreamUpdateRequest`、`Stream.Update` | `STREAM.UPDATE` 分支；现有 config 合并、metadata 注入、subjects 更新 | `tests/jetstream.rs` 8 个测试；`jetstream_admin.py`；`nats_py_jetstream_admin.py` |
| LIST 排序/offset/limit256/config metadata 投影 | `jsStreamListRequest` | `STREAM.LIST` 分支、`js_stream_list_item` | Rust 断言 AUDIT→ORDERS、offset1、metadata；差分 `stream-list*`；nats-py `streams_info(offset=1)` |
| NAMES 排序/offset/limit1024 | `jsStreamNamesRequest` | `STREAM.NAMES` 分支 | Rust；差分 `stream-names*`；nats-py 原始 API 请求 |
| MSG.DELETE state/num_deleted/seq 保持 | `jsMsgDeleteRequest`、`Stream.deleteMsg` | `STREAM.MSG.DELETE` 分支；`JsStream.num_deleted` | Rust/差分/ nats-py `delete_msg` + `stream_info` |
| 删除后 GET 404/10037/no message found | `jsMsgGetRequest` | `js_get_message` 失败时错误描述修正为 `no message found` | Rust；差分 `msg-get-deleted-error`；nats-py `get_msg` 异常 |
| 不执行流限额、不检查 subjects overlap、无 DIRECT.GET/带参数 PURGE | 上游有更完整执行 | v0.10 明示范围外 | 文档范围；不伪造等价 |

**差分结果**：`tests/differential/jetstream_admin.py` 共 **9 个归一化事件**：
`stream-update`、`stream-list`、`stream-list-offset-1`、`stream-names`、`stream-names-offset-1`、
`msg-delete-2`、`stream-info-after-delete`、`msg-get-deleted-error`、`msg-get-seq-3`；
全部与参考一致。
