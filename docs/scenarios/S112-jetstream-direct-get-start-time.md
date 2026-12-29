# S112 JetStream `DIRECT.GET` start_time 选择与 batch 时间起点

**范围**：v0.475.0。上游依据：`server/jetstream_api.go` 的
`JSApiMsgGetRequest`，`server/stream.go` 的 `processDirectGetRequest`/
`getDirectRequest`，以及 `server/memstore.go` 的 `GetSeqFromTime`。

## 上游行为

- `start_time` 为 RFC3339 时间；通过 `json.Unmarshal` 解析，格式/类型错误
  → DIRECT.GET `408 Malformed Request`；与 `seq`/`last_by_subj` 冲突由
  S109 校验返回 `408 Bad Request`。
- `getDirectRequest` 在 `StartTime != nil` 时以 `seq =
  store.GetSeqFromTime(*StartTime)` 覆盖请求的 `Seq`，否则使用 `req.Seq`。
- memory store `GetSeqFromTime(t)`：
  - 空流 → `last_seq + 1`；
  - `t.UnixNano() <= first_msg.ts` → `first_seq`；
  - 找到最后一条存在的消息，若 `t == last.ts` → 该消息 seq；
  - `t > last.ts` → `last_seq + 1`；
  - 否则在 `first_seq..=last_seq` 二分查找首个存在且 `msg.ts >= t` 的消息，
    跳过内部删除空洞。
- 单消息 `batch == 0`：
  - 以获得的 seq 直接 `LoadMsg(seq)`；若为 `last_seq+1` 或不存在 → 404；
  - 若同时设置 `next_by_subj`，则以该 seq 为起点按 subject 过滤查找下一条
    匹配消息；
  - `no_hdr=true` 仍仅发送 payload。
- batch 模式（S111）：`start_time` 提供起始 seq，随后按 `batch`/`next_by_subj`/
  删除跳过/`max_bytes`/dgb pending 与 last headers/204 EOB 发送；起始
  `last_seq+1` 时首条查找失败 → 404 且无 EOB。
- 上游 `GetSeqFromTime` 是毫秒/纳秒级内部 `ts` 比较，不依赖 map 迭代顺序。

| 上游 | nats-rs |
|---|---|
| `StartTime` 解析与坏时间 408 | 复用 `js_msg_get_time_field` 校验，S109 `js_parse_direct_get_request` |
| `GetSeqFromTime` 起点 | `js_msg_get_start_sequence`：空流 last+1、首条比较、首个 `time >= start`、否则 last+1 |
| 单消息按时间查找 | 单消息路径在 batch=0 且 multi_last 为空时用 `start_time` 计算 lookup seq |
| start_time + next_by_subj | lookup seq 作为 `js_find_message` 的 next 起点 |
| batch start_time | S111 `js_direct_get_batch_selection` 已使用 `js_msg_get_start_sequence` |
| 时间之后无消息 | seq=last+1 → `js_find_message` 返回 None → 404 Message Not Found |
| 用户 headers/no_hdr | 复用 S109/S111 header 组装与省略逻辑 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 S112 allow_direct memory stream"] --> B["依次发布 s112.a/b/a/b/a 五条，每条 flush + 5ms"]
    B --> C["STREAM.MSG.GET 读取每条的 message.time t1..t5"]
    C --> D["单消息 start_time=t1/t2/t3/t5 → 对应 seq 的 payload"]
    D --> E["start_time=t2+next s112.a、t3+next s112.b → 下一条匹配"]
    E --> F["start_time=t3+no_hdr → 仅 payload"]
    F --> G["start_time=2099 → 404；坏时间 → 408 Malformed"]
    G --> H["batch+start_time t1/t4/t5 → 消息 + EOB；t3+no_hdr → 无头消息 + EOB"]
    H --> I["batch+start_time=2099 → 404 无 EOB"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["DIRECT.GET 请求通过 S109 选择器/冲突校验"] --> B{"start_time 设置?"}
    B -- "否" --> C["seq = req.seq"]
    B -- "是" --> D["解析 RFC3339；失败由 S109 返回 408"]
    D --> E["GetSeqFromTime：首条/最后/二分首个 >= start/空洞跳过/last+1"]
    E --> C
    C --> F{"batch==0 且 multi_last 空?"}
    F -- "是" --> G["lookup seq=start 结果；next 过滤；last/seq 路径"]
    G --> H{"找到消息?"}
    H -- "是" --> I["dg 或 no_hdr payload"]
    H -- "否" --> J["404 Message Not Found"]
    F -- "否(batch)" --> K["S111 batch selection：start_time 起点+过滤/删除跳过"]
    K --> L{"selection 空且 batch>0?"}
    L -- "是" --> J
    L -- "否" --> M["dgb/无头消息 + max_bytes + EOB"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["JSApiMsgGetRequest：start_time、seq、next_by_subj、batch、no_hdr"] --> B["js_parse_direct_get_request"]
    B --> C["start_time RFC3339 字符串"]
    C --> D["js_msg_get_start_sequence(stream,start)"]
    D --> E["起始 seq：first/二分首个 time>=start/last+1"]
    E --> F{"batch==0"}
    F -- "是" --> G["lookup {seq,last_by_subj,next_by_subj}"]
    F -- "否" --> H["js_direct_get_batch_selection"]
    G --> I["js_find_message + dg/no_hdr"]
    H --> J["dgb/无头消息 + max_bytes + 204 EOB"]
    I --> K["官方 async-nats 单帧结果"]
    J --> L["官方 async-nats 多帧结果"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant S as stream direct handler
    participant M as memory store
    C->>N: REQUEST DIRECT.GET.S112 + start_time[/batch]
    N->>S: allow_direct subscription
    S->>S: S109 校验；getDirectRequest
    S->>M: GetSeqFromTime(start_time)
    M-->>S: first / 首个 >= start / last+1
    alt batch==0
        S->>M: LoadMsg(seq) 或 next_by_subj 查找
        alt 找到
            S-->>C: dg/no_hdr + payload
        else 无
            S-->>C: 404 Message Not Found
        end
    else batch!=0
        S->>M: selection + pending
        alt selection 空且 batch>0
            S-->>C: 404 Message Not Found
        else 有消息
            S-->>C: dgb/无头消息...
            S-->>C: 204 EOB
        end
    end
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant H as handle_js_api DIRECT.GET
    participant Q as js_parse_direct_get_request
    participant T as js_msg_get_start_sequence
    participant B as js_direct_get_batch_selection
    participant R as publish_internal_reply
    C->>H: REQUEST DIRECT.GET.S112 + start_time[/batch]
    H->>Q: payload、subject_suffix
    Q-->>H: JsDirectGetRequest
    alt batch==0 且 multi_last 空
        H->>T: stream、start_time
        T-->>H: 起始 seq
        H->>R: dg 或 no_hdr payload / 404
    else batch!=0
        H->>B: stream、request
        B->>T: start_time
        B-->>H: selected + pending
        H->>R: dgb/无头消息 + max_bytes + 204 EOB
    end
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`direct_get_start_time_matches_reference_nats_server`，使用官方
`async-nats 0.53.0`：

- 创建 `S112` memory stream（`allow_direct=true`，subject `s112.>`），发布
  `s112.a=one`、`s112.b=two`、`s112.a=three`、`s112.b=four`、
  `s112.a=five`；每条发布后 flush 并间隔 5ms，确保参考服务器为每条消息
  分配可区分的时间戳；
- 通过 `$JS.API.STREAM.MSG.GET.S112` 读取每条消息的 `message.time`，作为
  后续 `start_time` 请求的精确输入；
- 9 个单消息请求：
  - 精确 t1/t2/t3/t5 → seq1/2/3/5 的 payload；
  - `t2 + next_by_subj=s112.a` → seq3；`t3 + next=s112.b` → seq4；
  - `t3 + no_hdr` → payload three 且无 headers/seq 元数据；
  - `2099-01-01T00:00:00Z` → 404 Message Not Found；
  - `not-time` → 408 Malformed Request；
- 5 个 batch 请求：
  - t1+batch2 → seq1、seq2 + EOB；
  - t4+batch2 → seq4、seq5 + EOB；
  - t5+batch2 → seq5 + EOB；
  - t3+batch2+no_hdr → 无头 seq3、seq4 + EOB；
  - 2099+batch2 → 404 且无 EOB；
- 归一化单帧/多帧仅比较 status/description/payload/has_headers/Nats-*，
  排除运行时 `Nats-Time-Stamp`；
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52516739814、标签 `v0.475.0` run 52516752563 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅单账户 memory stream；`multi_last` 与 `up_to_seq`/`up_to_time` 的 multi
  响应仍未实现；单消息 `start_time + multi_last` 不覆盖。
- 测试使用每条 flush + 5ms 产生不同消息时间；未覆盖同一时间戳多消息、
  亚毫秒/纳秒精度差异、时区偏移表示、非法时区/leap second、超大时间值。
- 未覆盖删除/过期/TTL 导致的空洞在 `GetSeqFromTime` 下的复杂边界、并发写删、
  start_time 与 last_by_subj/seq 冲突（S109 校验，不在此轮重测）、极大 batch、
  max_bytes 默认 MaxPending 精确边界、负 max_bytes。
- 未覆盖 file store 的时间索引/恢复、集群/leaf/gateway、镜像、subject delete
  markers、API level 412、required api level。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
