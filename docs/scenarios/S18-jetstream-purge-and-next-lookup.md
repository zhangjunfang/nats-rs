# S18 JetStream 条件 PURGE 与 next_by_subj 查询

**范围**：在单账户内存 JetStream 中实现：

- `STREAM.PURGE.<name>` 的请求选项：
  - `seq`：**排他上界**，仅清理 `message.seq < seq` 的消息（例如 5 条中 seq=2 清理 seq1，共1条）；
  - `filter`：按 subject filter 匹配要清理的消息（支持 NATS subject filter 的 `*`/`>`）；
  - `keep`：保留匹配消息中最后 N 条（最高 seq），清理更早的 N 之前的消息；
  - 选项可组合：先按 `filter` 和 `seq<limit` 筛选 eligible，再按 `keep` 保留最高 seq 的 N 条，
    其余 eligible 清理；响应 `stream_purge_response {success:true,purged:N}`；
  - 清理后 state：`messages` 更新、`first_seq` 为首条剩余消息 seq（空时为 last_seq+1）、
    `first_ts` 为首条剩余消息时间（空时为 `0001-01-01T00:00:00Z`）、`last_ts` 为最后剩余消息时间
    （全空保留原 last_ts）、`last_seq` 保持历史最大 seq、`num_deleted` 由
    `[first_seq,last_seq]` 范围内缺失 seq 数计算、`num_subjects` 按剩余消息重算；
- `STREAM.MSG.GET.<name>`：
  - `next_by_subj`：从 `seq`（缺省 0）起找第一条 `seq>=start` 且 subject 匹配 filter 的消息，
    支持 `*`/`>`；`seq` 与 `next_by_subj` 同时给出时以 next 查询为准；
  - `last_by_subj`（已有行为）返回该 subject 的最新一条；
  - `seq`（已有行为）精确查找；无匹配返回 `404 / err_code 10037 / "no message found"`；
- nats-py 2.17.0 `js.purge_stream(name, seq=?, subject=?, keep=?)`、`js.get_msg(..., next=True)` 互操作。

**不包含 / 声明限制**：
- PURGE 不执行保留策略（max_msgs/max_bytes 等）；不提供 `no_erase`/secure delete；
- `keep` 语义按“每个 filter 匹配集合保留最后 N 条”实现；不保证与上游在所有异常组合/坏类型
  输入上的行为完全相同（有效整数/字符串输入已覆盖）；
- 不实现 `DIRECT.GET`、`MSG.GET` 的其他 next 形式（`next_by_subj` 仅此子集）、
  `purge` 与 consumer 状态/ack pending 的交互（删除/清理不通告/不迁移 consumer）；
- 仍缺流限额执行、去重窗口、TTL/rollup、file 存储、Raft、集群、KV/Object Store 等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["Stream ORDERS 存 5 条：a1,b2,a3,b4,a5"] --> B["PURGE seq=2 → 清理 seq1，剩 2,3,4,5"]
    B --> C["PURGE filter=orders.b → 清理 seq2,4，剩 3,5，first_seq=3,last_seq=5,num_deleted=1"]
    C --> D["PURGE keep=1 → 保留最后一条 seq5，messages=1,first_seq=5"]
    A --> E["ORDERS2 5 条 → PURGE filter=orders2.a,keep=1 → 清理 a1,a3，剩 b2,b4,a5，num_deleted=1"]
    A --> F["LOOKUP 4 条 → next_by_subj lookup.b seq=1 → 返回 seq2/two；seq=3 → seq4/four"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    P(["STREAM.PURGE 请求"]) --> R["解析 seq/filter/keep（可选）"]
    R --> E["eligible = messages 中"]
    E --> F{"filter 存在?"}
    F -- "是" --> F1["只保留 subject_matches_filter(subject, filter)"]
    F -- "否" --> F2["全部"]
    F1 --> S{"seq 存在?"}
    F2 --> S
    S -- "是" --> S1["只保留 seq < seq_limit"]
    S -- "否" --> S2["不限制"]
    S1 --> K{"keep 存在?"}
    S2 --> K
    K -- "是" --> K1["按 seq 升序；清除前 len-keep 条 eligible（保留最后 keep）"]
    K -- "否" --> K2["全部 eligible 清理"]
    K1 --> X["messages.remove(seq)；重新计算 first_seq/first_ts/last_ts/num_deleted"]
    K2 --> X
    X --> RESP["stream_purge_response {success:true,purged}"]
    G(["MSG.GET 请求"]) --> N{"next_by_subj 存在?"}
    N -- "是" --> N1["start=seq 或0；找首条 seq>=start 且 subject 匹配 filter"]
    N -- "否" --> L{"last_by_subj?"}
    L -- "是" --> L1["该 subject 最新消息"]
    L -- "否" --> Q["按 seq 精确查找"]
    N1 --> MISS{"找到?"}
    L1 --> MISS
    Q --> MISS
    MISS -- "否" --> ERR["msg_get_response error 404/10037 no message found"]
    MISS -- "是" --> MSG["msg_get_response {subject,seq,data,time}"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    REQ["{\"seq\":2}" ] --> ELIG["eligible seq 集合"]
    REQ2["{\"filter\":\"orders.b\"}"] --> ELIG
    REQ3["{\"filter\":\"orders2.a\",\"keep\":1}"] --> ELIG
    ELIG --> REMOVE["JsStream.messages.remove(seq)"]
    REMOVE --> STATE["state 重算：messages, first_seq, last_seq, first_ts, last_ts, num_deleted, num_subjects"]
    STATE --> INFO["STREAM.INFO / PURGE response"]
    REQ4["{\"seq\":1,\"next_by_subj\":\"lookup.b\"}"] --> LOOK["从 seq 起按 subject filter 查找"]
    STREAM["stream.messages BTreeMap<seq,JsMessage>"] --> LOOK
    LOOK --> GETRESP["MSG.GET response {message:{subject,seq,data,time}} 或 404"]
```

关键口径：

- `seq` 是排他上界：`message.seq < seq` 才可清理；5 条中 `seq=2` 只清 seq1。
- `filter` 使用 NATS subject filter（`*`/`>` 通配）；`keep` 只保留 eligible 中最高 seq 的最后 N 条。
- 删除后 `num_deleted` 定义为 `max(0, last_seq - first_seq + 1 - messages.len())`（要求 first_seq>0、
  last_seq>=first_seq）；全清时 `first_seq=last_seq+1`，不输出 num_deleted。
- `next_by_subj` 起点 `seq` 缺省 0（含首条）；匹配消息无需连续，取第一个满足条件的。
- `state.bytes` 仍为近似值，只比较是否非零；created/ts/time 在差分中归一化为 `<time>`。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 管理员
    participant S as nats-server JetStream
    participant M as Stream store
    C->>S: PUB $JS.API.STREAM.PURGE.ORDERS {"seq":2}
    S->>M: eligible seq<2；remove seq1；first_seq=2
    S-->>C: stream_purge_response {success:true,purged:1}
    C->>S: INFO.ORDERS
    S-->>C: state messages4 first_seq2 last_seq5
    C->>S: PURGE {"filter":"orders.b"}
    S->>M: eligible subject=orders.b（seq2,4）；remove；first_seq=3
    S-->>C: purged2
    C->>S: INFO.ORDERS
    S-->>C: messages2 first_seq3 last_seq5 num_deleted1 num_subjects1
    C->>S: PURGE {"keep":1}
    S->>M: eligible messages；保留最后1（seq5）；purge1
    S-->>C: purged1；后续 INFO messages1 first_seq5 last_seq5
    C->>S: MSG.GET.LOOKUP {"seq":1,"next_by_subj":"lookup.b"}
    S->>M: find first seq>=1 && subject lookup.b → seq2/two
    S-->>C: msg_get_response message{subject:lookup.b,seq:2,data:two}
```

上游依据：`server/jetstream_api.go` 的 `jsStreamPurgeRequest`（Seq/Filter/Keep 解码与调用）、
`server/stream.go` 的 `Purge`/`GetMsg`（next_by_subj 过滤）；
nats-py 2.17 `purge_stream(seq, subject, keep)`、`get_msg(next=True, seq=..., subject=...)`。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 管理员
    participant P as client_task PUB
    participant H as handle_js_api
    participant M as JsStream.messages
    participant R as publish_internal
    C->>P: PUB $JS.API.STREAM.PURGE.ORDERS {"filter":"orders.b"}
    P->>H: PURGE branch
    H->>M: eligible filter+seq；应用 keep 截断；remove
    H->>M: 重算 first_seq/first_ts/last_ts/num_deleted(js_state 推导)
    H-->>P: stream_purge_response bytes
    P->>R: publish_internal(reply,response)
    R-->>C: stream_purge_response {success:true,purged:2}
    C->>P: PUB $JS.API.STREAM.MSG.GET.LOOKUP {"seq":1,"next_by_subj":"lookup.b"}
    P->>H: MSG.GET branch；js_get_message
    H->>M: next_by_subj 路径：seq>=start 且 subject_matches_filter
    H-->>C: msg_get_response {message} 或 error 404/10037
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| PURGE `seq` 排他上界、`purged` 数量、first_seq 更新 | `Stream.Purge` 选项解码 | `STREAM.PURGE` 分支 seq_limit 过滤 `seq<limit` | `tests/jetstream.rs` 9 个测试；`jetstream_cleanup.py`；`nats_py_jetstream_cleanup.py` |
| PURGE `filter` subject 匹配与 state | `Stream.Purge` filter | `subject_matches_filter`；移除匹配；重算 first/last/ts | Rust 断言；差分 `purge-filter-orders-b` + info；nats-py `purge_stream(subject=...)` |
| PURGE `keep` 最后 N 条与 filter+keep | `Purge` keep 语义 | eligible 升序截断前 len-keep 条 | Rust/差分 `purge-keep-1`、`purge-filter-keep`；nats-py keep/subject+keep |
| `num_deleted` 范围缺失数计算 | stream state | `js_state` 计算 first..last 范围减 messages.len | Rust/差分 INFO；nats-py `StreamState.num_deleted` |
| MSG.GET next_by_subj 起点/通配/无结果 | `Stream.GetMsg` next 查询 | `js_get_message` next 分支、seq 默认0、subject_matches_filter、404/10037 no message found | Rust/差分 6 个 lookup 事件；nats-py `get_msg(next=True)` |
| 全量空 PURGE 保留 last_ts、first_seq=last+1 | `Stream.Purge` | 空 messages 分支 | 既有 S13 purge 差分 + S18 逻辑 |

**差分结果**：`tests/differential/jetstream_cleanup.py` 共 **14 个归一化事件**：
`purge-seq-2`、`info-after-purge-seq-2`、`purge-filter-orders-b`、`info-after-purge-filter`、
`purge-keep-1`、`info-after-purge-keep-1`、`purge-filter-keep`、`info-after-purge-filter-keep`、
`next-seq-1-subj-b`、`next-seq-2-subj-b`、`next-seq-3-subj-b`、`next-no-seq-subj-a`、
`next-wildcard`、`next-none`；全部与参考一致。
