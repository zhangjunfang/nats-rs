# S25 DIRECT.GET 用户 Headers 合并与 KV `direct=true` 读取

**范围**：在 S19 DIRECT.GET 基础上补齐原始消息用户 headers：
- DIRECT.GET 成功响应头顺序与上游一致：
  1. `NATS/1.0` 状态行；
  2. 原始消息的用户 headers（去掉原 `NATS/1.0` 行，保留所有非空 header 行）；
  3. JetStream 响应头 `Nats-Stream`、`Nats-Subject`、`Nats-Sequence`、`Nats-Time-Stamp`；
  4. 空行结束；
- 例：
  - Stream ORDERS（allow_direct=true）发布 orders.a=one，headers `X-Test: abc`、`X-More: 123`；
    发送 `{"seq":1}` 的 DIRECT.GET，收到 HMSG headers 按顺序包含
    `X-Test`、`X-More`、`Nats-Stream`、`Nats-Subject`、`Nats-Sequence`、`Nats-Time-Stamp`；
  - 发布 orders.a=two，headers `KV-Operation: DEL`；DIRECT.GET seq2 或 subject 路径
    `$JS.API.DIRECT.GET.ORDERS.orders.a` 返回 headers 先 `KV-Operation: DEL` 再 Nats-*，
    payload=two；
- KV `direct=true`：
  - `create_key_value(KeyValueConfig(bucket="DCFG", storage="memory", direct=True))`；
  - Stream config `allow_direct=true`；nats-py KeyValue 客户端 direct=True；
  - `put("a",v1)` → rev1，`get` → v1；`put("a",v2)` → rev2，`get` → v2；
  - `delete("a")` → DEL 墓碑 rev3，`get` 抛 `KeyNotFoundError(op=DEL, entry.revision=3)`；
  - `purge("a")` → PURGE+rollup 墓碑 rev4，`get` 抛
    `KeyNotFoundError(op=PURGE, entry.revision=4)`；
  - 默认 history=1 时 `history("a")` 在 purge 后仅返回
    `[(value=b"", revision=4, operation="PURGE", delta=0)]`；
- nats-py 2.17.0 `js.get_msg(..., direct=True)`（读取用户 headers）、
  `KeyValue` direct=true 的 `put/get/delete/purge/history` 互操作。

**不包含 / 声明限制**：
- 仅 DIRECT.GET 成功响应合并用户 headers；普通 `MSG.GET` 的 `hdrs` 行为保持不变；
  未实现 mirror/source direct、batch/多响应、其他 direct 参数扩展；
- 用户 headers 与 Nats-* 同名冲突、重复 header 合并顺序/覆盖规则未验证/未特殊处理
  （实现为按原顺序追加用户行，再追加 Nats-*）；
- KV `direct=true` 只验证点级 put/get/delete/purge/history（history=1）；
  不覆盖 KV TTL/max_bytes/deny_delete/deny_purge、object store、file/Raft/集群；
- 仍缺 ordered consumer 完整 flow-control/heartbeat/重置、`CONSUMER.PAUSE/RESUME/GET/RESET`、
  max_bytes、后台 TTL timer 等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["Stream ORDERS allow_direct=true"] --> B["发布 orders.a=one headers X-Test/X-More"]
    B --> C["DIRECT.GET seq=1"]
    C --> D["HMSG data=one；headers 先 X-Test/X-More，再 Nats-Stream/Subject/Sequence/Time-Stamp"]
    B --> E["发布 orders.a=two headers KV-Operation:DEL"]
    E --> F["DIRECT.GET subject 路径 → data=two；headers 先 KV-Operation:DEL，再 Nats-*"]
    G["KV bucket DCFG direct=True memory history1"] --> H["put a=v1 rev1 → get v1；put a=v2 rev2 → get v2"]
    H --> I["delete → KeyNotFound(op DEL, rev3)"]
    I --> J["purge → KeyNotFound(op PURGE, rev4)；history=[PURGE rev4 delta0]"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    D(["$JS.API.DIRECT.GET.<stream>[.<subject>] 请求"]) --> R["stream 存在且 allow_direct=true；解析 seq/last_by_subj/next_by_subj"]
    R --> F["js_find_message 找到 JsMessage"]
    F --> H0["headers = NATS/1.0 + CRLF"]
    H0 --> U{"message.headers 存在?"}
    U -- "是" --> U1["UTF-8 文本逐行 skip(1)；非空用户 header 行依次追加 + CRLF"]
    U -- "否" --> N
    U1 --> N["追加 Nats-Stream/Nats-Subject/Nats-Sequence/Nats-Time-Stamp + 空行"]
    N --> S["state.deliver/reply：HMSG 用户+Nats headers + payload"]
    KV(["KV direct=true get(key)"]) --> G["nats-py 发送 DIRECT.GET.KV_<bucket>.<subject>（last_by_subject 路径）"]
    G --> D
    S --> OP{"headers 中 KV-Operation?"}
    OP -- "DEL/PURGE" --> ERR["KeyNotFoundError(op=DEL/PURGE, entry.revision=墓碑 seq)"]
    OP -- "无" --> OK["KeyValue.Entry(value, revision)"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    USER["PUB/HPUB 用户 headers: X-Test, X-More, KV-Operation..."] --> MSG["JsMessage.headers 原始字节块 NATS/1.0 行 + 用户行 + CRLF"]
    MSG --> GET["DIRECT.GET：message.headers 原始字节 + subject/seq/data/time"]
    GET --> MERGE["响应 headers：用户行（原顺序）→ Nats-Stream → Nats-Subject → Nats-Sequence → Nats-Time-Stamp"]
    MERGE --> HMSG["HMSG payload=data；nats-py Msg.headers dict 保留插入顺序"]
    HMSG --> KVGET["KV direct get：检查 KV-Operation；返回 value/revision 或 KeyNotFound"]
    KV["KV direct=true：delete 发布 KV-Operation:DEL；purge 发布 KV-Operation:PURGE + Nats-Rollup:sub"] --> MSG
```

口径/差异：

- 参考响应头字典顺序即用户 headers 在前、Nats-* 在后；候选字符串顺序与之一致，
  差分比较 label→value 映射（Nats-Time-Stamp 归一化 `<time>`）；
- 普通 MSG.GET 响应 JSON 的 `hdrs` 仍是 base64 原始完整 header 块，不受影响；
- KV direct=true 的 `get` 在 headers 含 `KV-Operation: DEL/PURGE` 时由 nats-py 抛对应错误；
  delete/purge 的 revision 来自 Nats-Sequence 与墓碑 seq；
- KV history=1 经 purge 后仅剩 PURGE 墓碑；history=3 历史是 S23 单独场景；
- created/ts 不比较；Nats-Time-Stamp 比较存在性并归一化。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端
    participant S as nats-server JetStream
    participant M as Stream messages
    C->>S: STREAM.CREATE.ORDERS allow_direct=true
    C->>S: HPUB orders.a one headers X-Test:abc, X-More:123 → PubAck seq1
    C->>S: DIRECT.GET.ORDERS {"seq":1} reply=_INBOX
    S->>M: 查 seq1 JsMessage（headers 原始块）
    S-->>C: HMSG _INBOX：X-Test/X-More + Nats-Stream/Subject/Sequence/Time-Stamp；data one
    C->>S: HPUB orders.a two headers KV-Operation:DEL → PubAck seq2
    C->>S: DIRECT.GET.ORDERS {"seq":2} / DIRECT.GET.ORDERS.orders.a（空 payload）
    S-->>C: HMSG KV-Operation:DEL + Nats-*；data two
    C->>S: create_key_value DCFG direct=True
    C->>S: put a v1/v2（rev1/2）；get（DIRECT.GET subject 路径）
    S-->>C: 无用户 headers 时也返回 Nats-*；get v1/v2
    C->>S: delete a（KV-Operation:DEL）→ rev3；get → DIRECT.GET headers KV-Operation:DEL
    S-->>C: KeyNotFound(op DEL, rev3)
    C->>S: purge a（KV-Operation:PURGE, Nats-Rollup:sub）→ rev4；get/history
    S-->>C: KeyNotFound(op PURGE, rev4)；history=[PURGE rev4 delta0]
```

上游依据：`server/jetstream_api.go` 的 `jsDirectGetRequest`/直接读取响应头构造；
`server/stream.go` 的 direct get 返回消息（用户 headers + JetStream 元数据 headers）；
nats-py `RawStreamMsg.headers`、`KeyValue._get` 对 `KV-Operation` 的判断。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端
    participant P as client_task PUB
    participant H as handle_js_api DIRECT.GET
    participant M as JsStream
    participant Q as State 回复路径
    C->>P: PUB $JS.API.DIRECT.GET.ORDERS reply=_INBOX {"seq":1}
    P->>H: stream allow_direct 检查；js_find_message 命中 seq1
    H->>M: 读取 message.headers（原始用户 header 块）
    H->>Q: 构造 headers=NATS/1.0 + 用户行(跳过原第一行) + Nats-Stream/Subject/Sequence/Time-Stamp
    Q-->>C: HMSG data=one
    C->>P: PUB ...DIRECT.GET.ORDERS.orders.a（空）→ message seq2
    H->>Q: KV-Operation:DEL 用户行在前 + Nats-* → HMSG data=two
    Q-->>C: KV get 检查 headers：DEL/PURGE → KeyNotFound；否则 Entry
    C->>P: PUB $KV.DCFG.a（delete/purge headers）
    P->>M: js_store_message 存墓碑（KV-Operation 保留在 JsMessage.headers）
    C->>P: 后续 DIRECT.GET subject 路径 → H 合并 headers → KV get 得到 op/revision
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| DIRECT.GET 响应 headers 顺序：用户 headers 先、Nats-* 后 | stream direct get header 生成 | `handle_js_api` DIRECT.GET：NATS/1.0 + `message.headers` 非首行 + Nats-Stream/Subject/Sequence/Time-Stamp + 空行 | `tests/jetstream.rs` 16 个测试；`jetstream_direct_headers.py`；`nats_py_jetstream_direct_kv.py` |
| seq/last/subject 路径均合并用户 headers | direct get 查询类型 | 同一响应构造路径（`js_find_message` 后克隆 message）；用户 header 行逐行追加 | Rust 断言 X-Test/X-More 位于 Nats-Stream 前、KV-Operation:DEL 存在；差分 3 事件；nats-py raw.headers |
| KV direct=true 读取墓碑 op/revision | KeyValue direct path | `allow_direct=true` 配置；DIRECT.GET 响应 `KV-Operation` + `Nats-Sequence` 被 nats-py 解析 | Rust headers；差分 seq1/seq2/subject；nats-py KeyNotFound(op DEL rev3, PURGE rev4)，history=[PURGE rev4 delta0] |
| 普通 MSG.GET hdrs 不回归 | JS MSG.GET 返回 base64 hdrs | 既有 `stream_msg_get_response` 未改动；S20/S23/S24 回归 | 既有 KV/S23/TTL clean-run 差分与互操作通过 |
| 响应头动态时间归一化 | Nats-Time-Stamp 动态 | `format!("Nats-Time-Stamp: {}", message.time)` | 差分将 Nats-Time-Stamp→`<time>`；nats-py 断言存在 |

**差分结果**：`tests/differential/jetstream_direct_headers.py` 共 **3 个归一化事件**：
`direct-user-headers-seq1`、`direct-user-headers-seq2`、`direct-user-headers-subject-path`；
全部与参考一致。`nats_py_jetstream_direct_kv.py` 在参考与候选均通过。
