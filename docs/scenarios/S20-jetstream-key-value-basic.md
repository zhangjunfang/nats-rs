# S20 JetStream Key/Value 基础：内存 bucket、put/get、DEL/PURGE 与乐观并发

**范围**：在单账户、内存 JetStream 上实现 nats-py 2.17 `create_key_value` 的默认
`history=1` 内存 bucket，并支持点级操作：
- bucket `CONFIG` 映射为 Stream `KV_CONFIG`，subjects `$KV.CONFIG.>`；
  nats-py 传入的 config 被保留：`allow_rollup_hdrs=true`、`allow_msg_ttl=true`、
  `deny_delete=true`、`discard=new`、`max_msgs_per_subject=1`、`duplicate_window=120s`、
  `storage=memory`、`allow_direct=false`；metadata 注入 `_nats.req.level`：
  `allow_msg_ttl=true` 时上游要求 API level 1，候选同样返回 `"1"`；
- `max_msgs_per_subject` 在存储时执行 per-subject 保留：同一 subject 超过 N 条时移除最旧；
  因此 KV 默认 history=1 的旧 revision 被清理，Stream state `first_seq/last_seq/messages`
  与参考一致（只保留最新值/墓碑）；
- `allow_rollup_hdrs=true` 且发布 headers 含 `Nats-Rollup: sub` 时，先清理该 subject 的旧消息
  再存新消息（KV purge 路径）；
- 乐观并发：发布 headers 含 `Nats-Expected-Last-Subject-Sequence` 时与实际该 subject
  最大 seq 比较；不一致不存消息，回复
  `{"error":{"code":400,"err_code":10071,"description":"wrong last sequence: <actual>"},"stream":"KV_CONFIG","seq":0}`；
- KV 点级操作：
  - `put` = JetStream publish -> revision；
  - `get` = `MSG.GET last_by_subj` 取最新消息 data+hdrs；若 headers 的 `KV-Operation`
    为 `DEL`/`PURGE`，nats-py 抛 `KeyNotFoundError`，entry revision 为墓碑 seq、op 对应；
  - `delete` 发布 headers `KV-Operation: DEL`、空 payload；
  - `purge` 发布 headers `KV-Operation: PURGE` + `Nats-Rollup: sub`、空 payload；
  - `create`/`update(last=N)` 使用 expected-last-subject-sequence：create 先 last=0；
    若当前是已删除墓碑，nats-py 取墓碑 revision 后重试 last=墓碑 seq；当前活跃 key 或
    update 的 last 与最新 seq 不符时得到 `KeyWrongLastSequenceError`；
- nats-py 2.17.0 `create_key_value(config=KeyValueConfig(bucket="CONFIG",storage="memory"))`、
  `kv.put/get/delete/create/update/purge`、`stream_info` 互操作。

**不包含 / 声明限制**：
- 仅默认 `history=1` 的点级 KV；不支持 `history>1` 的完整历史、`kv.history/watch/watchall/keys`、
  `kv.purge_deletes`、bucket 绑定/列举、KV 删除后重建的全部语义；
- `allow_msg_ttl`/`max_age`/`max_msg_size`/`max_bytes`/`max_msgs`/`discard` 等策略仅保留配置字段，
  **不执行** TTL 到期、大小/数量驱逐、`deny_delete/deny_purge` 权限策略；
- 仅 nats-py 默认 `allow_direct=false` 路径；KV `direct=true`（依赖 DIRECT.GET 合并用户 headers）
  不在本版；DIRECT.GET 仍只合并 Nats-* 响应头；
- 无 KV 持久化/file 存储、Raft/集群、KV 密钥编码/键名校验扩展、消息 TTL、object store；
- 仍无流限额通用执行（只实现 `max_msgs_per_subject` 与 rollup sub 两个存储规则）、
  subjects overlap 检查、去重窗口、TTL/rollup 其他模式、file 持久化、Raft、集群等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["create_key_value(CONFIG, memory) → Stream KV_CONFIG $KV.CONFIG.>"] --> B["put db.host=localhost rev1 → get 1/localhost"]
    B --> C["put db.host=remote rev2 → 旧值被 per-subject 清理 → get 2/remote"]
    C --> D["delete → DEL 墓碑 rev3 → get 抛 KeyNotFound(op=DEL,rev3)"]
    D --> E["create db.host=new：exp0失败 → 取墓碑 rev3 → exp3成功 rev4 → get 4/new"]
    E --> F["create 已存在 / update(last=1) → wrong last sequence: 4"]
    F --> G["update(last=4, version5) → rev5 → get 5/version5"]
    G --> H["purge → PURGE+rollup sub rev6 → get 抛 KeyNotFound(op=PURGE,rev6)"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    PUB["客户端 PUB $KV.CONFIG.key（可选 headers）"] --> H{"headers?"}
    H --> E{"Nats-Expected-Last-Subject-Sequence?"}
    E -- "有" --> CMP{"expected == 该 key 当前最大 seq?"}
    CMP -- "否" --> ERR["回复 PubAck error 10071 wrong last sequence: actual；不存储"]
    CMP -- "是" --> ROLL
    E -- "无" --> ROLL{"Nats-Rollup: sub 且 allow_rollup_hdrs?"}
    ROLL -- "是" --> R1["删除该 subject 旧消息"]
    ROLL -- "否" --> LIM
    R1 --> LIM["max_msgs_per_subject=N：移除该 subject 最旧消息直到数量<N"]
    LIM --> STORE["next_seq++；插入 JsMessage；更新 first_seq/first_ts/last_seq/last_ts；推送 push consumer"]
    STORE --> ACK["PubAck {stream,seq}"]
    GET["KV get(key)"] --> MG["STREAM.MSG.GET last_by_subj $KV.CONFIG.key"]
    MG --> DATA["message{data,hdrs(base64 原始 headers)}"]
    DATA --> OP{"hdrs 中 KV-Operation?"}
    OP -- "DEL/PURGE" --> KN["KeyNotFoundError(entry.revision=墓碑seq, op)"]
    OP -- "无" --> VAL["KeyValue.Entry(value, revision)"]
    UPD["create/update(last)"] --> H
```

## 3. 数据流程图

```mermaid
flowchart LR
    BFG["bucket config"] --> STREAM["JsStream KV_CONFIG：config.allow_rollup_hdrs/allow_msg_ttl/max_msgs_per_subject=1"]
    PUB["$KV.CONFIG.db.host + payload"] --> JS["js_store_message：expected-last-subject-seq 检查"]
    JS --> MSG["JsMessage {subject,seq,data,headers,time}"]
    JRR["headers: Kv-Operation / Nats-Rollup / Nats-Expected-Last-Subject-Sequence"] --> MSG
    MSG --> PRUNE["rollup: 删除同 subject 旧消息；max_msgs_per_subject: 保留最后 N 条"]
    PRUNE --> STATE["state messages/first_seq/last_seq/num_subjects；num_deleted=range-len(0)"]
    MSG --> GET["MSG.GET last_by_subj → message{data,hdrs}"]
    GET --> ENTRY["nats-py KeyValue.Entry / KeyNotFoundError / KeyWrongLastSequenceError"]
```

口径/差异：

- 发布校验 `Nats-Expected-Last-Subject-Sequence` 针对**该 exact subject 当前最大 seq**；
  不匹配时 `stream` 为所属 Stream，`seq=0`，错误 `code=400, err_code=10071`，
  description 精确为 `wrong last sequence: <actual>`；不使用上一条全局 seq。
- 匹配后正常存储并返回 `{"stream":"KV_CONFIG","seq":新seq}`；`nats-py` 将其映射为 revision。
- `max_msgs_per_subject=1` 使旧 revision 被删，state `first_seq` 指向剩余的首条消息；
  墓碑是消息，仍受 per-subject 保留，所以 delete/purge 会替换之前的 value。
- `KV-Operation`、`Nats-Rollup` 等用户 headers 原样存入消息；MSG.GET 以 base64 `hdrs`
  返回完整原始 header 块，由 nats-py 解码。
- `num_deleted` 由 `[first_seq,last_seq]` 范围缺失数推导；per-subject 修剪后只剩最新 seq，
  state 不输出 num_deleted。
- metadata `_nats.req.level` 由 config 的 `allow_msg_ttl`/`subject_delete_marker_ttl` 推导
  （本版识别 level 1 条件；KV stream 为 "1"）。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py KV 客户端
    participant S as nats-server JetStream
    participant M as Stream KV_CONFIG
    C->>S: STREAM.CREATE.KV_CONFIG (allow_rollup_hdrs=true, allow_msg_ttl=true, max_msgs_per_subject=1...)
    S-->>C: StreamInfo（metadata req.level=1）
    C->>S: PUB $KV.CONFIG.db.host "localhost" → PubAck seq1
    C->>S: STREAM.MSG.GET last_by_subj → message(seq1,data,headers)
    C->>S: PUB ... "remote" → seq2；per-subject 清理 seq1
    C->>S: PUB ... headers KV-Operation:DEL → seq3；清理 seq2
    C->>S: STREAM.MSG.GET last_by_subj → seq3 空 data + hdrs DEL → KeyNotFound(DEL,rev3)
    C->>S: PUB ... headers Expected-Last-Subject-Sequence:0 → error 10071 wrong last sequence:3
    C->>S: PUB ... headers Expected-Last-Subject-Sequence:3 "new" → seq4
    C->>S: PUB ... Expected:0 "again" → error 10071 wrong last sequence:4
    C->>S: PUB ... Expected:1 "stale" → error 10071 wrong last sequence:4
    C->>S: PUB ... Expected:4 "version5" → seq5（清理 seq4）
    C->>S: PUB ... headers KV-Operation:PURGE,Nats-Rollup:sub → seq6（清理 seq5）
    C->>S: STREAM.MSG.GET last_by_subj → seq6 空 data + PURGE → KeyNotFound(PURGE,rev6)
```

上游依据：`server/jetstream_api.go` 的 `jsStreamCreateRequest`/`jsMsgGetRequest`；
`server/stream.go` 的 per-subject `max_msgs_per_subject`/rollup `Nats-Rollup` 处理、
`Nats-Expected-Last-Subject-Sequence` 校验；`server/jetstream_versioning.go` 的 required API level；
nats-py 2.17 `KeyValue` 的 `create_key_value/put/get/delete/create/update/purge`。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py KV 客户端
    participant P as client_task PUB/SUB
    participant H as handle_js_api
    participant M as JsStream KV_CONFIG
    participant S as js_store_message
    C->>P: STREAM.CREATE.KV_CONFIG
    P->>H: js_parse_create；metadata required level=1；JsStream
    C->>P: PUB $KV.CONFIG.db.host (headers possible)
    P->>S: expected-last-subject-seq / rollup / max_msgs_per_subject
    S->>M: seq++；插入；per-subject 保留；更新 first_seq/last_seq
    P-->>C: PubAck {"stream":"KV_CONFIG","seq":N}
    C->>P: STREAM.MSG.GET last_by_subj
    P->>H: js_get_message → body data + hdrs(base64 headers)
    H-->>C: message{data,hdrs} → nats-py KV 解析 DEL/PURGE
    C->>P: PUB Expected-Last-Subject-Sequence mismatch
    P->>S: js_last_subject_sequence → actual
    P-->>C: {"error":{"code":400,"err_code":10071,"description":"wrong last sequence: actual"},"stream":"KV_CONFIG","seq":0}
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| KV bucket Stream 配置/保留字段/req.level | `create_key_value` config；`setStaticStreamMetadata` | `js_parse_create` 保留 config；`js_required_api_level` 由 allow_msg_ttl 推导 1 | `tests/jetstream.rs` 11 个测试；`jetstream_kv.py`；`nats_py_jetstream_kv.py` |
| per-subject `max_msgs_per_subject` 保留 | `Stream` per-subject 保留 | `js_store_message` 移除同 subject 最旧直到 `<limit` | Rust 断言 first_seq/last_seq；差分 `kv-stream-config`、get/state；nats-py stream_info + state |
| `Nats-Rollup: sub` 清理旧 revision | rollup sub | `js_store_message` allow_rollup_hdrs + header 检查 retain 其它 subject | Rust purge marker 后 state messages1 seq6；nats-py purge |
| expected-last-subject-sequence 校验/错误 | 发布路径 last-subject-seq 检查 | `js_last_subject_sequence`、`js_header_value`、错误 JSON 10071 | Rust expected错误/成功；差分 create/update错误；nats-py KeyWrongLastSequenceError description |
| put/get/DEL/PURGE/墓碑 revision | JetStream publish + MSG.GET hdrs | `js_store_message`、`js_get_message`、`JS message hdrs`；nats.py KeyValue 解析 | Rust 断言 seq/data/hdrs；差分 16 事件；nats-py put/get/delete/create/update/purge |
| KV 点级 revision 与最终 state | 1..6 revision；last value/marker | per-subject 保留后 state messages1 first/last 对应墓碑 | Rust/差分 final-state；nats-py summary |

**差分结果**：`tests/differential/jetstream_kv.py` 共 **16 个归一化事件**：
`kv-stream-config`、`put-1-revision`、`get-1-entry`、`put-2-revision`、`get-2-entry`、
`delete-result`、`get-deleted-error`、`create-after-delete-revision`、`get-after-create-entry`、
`create-existing-error`、`update-stale-error`、`update-ok-revision`、`get-5-entry`、
`purge-result`、`get-purged-error`、`final-stream-state`；全部与参考一致。
