# S113 JetStream `DIRECT.GET` `multi_last` 多消息响应

**范围**：v0.476.0。上游依据：`server/stream.go` 的 `getDirectMulti`、
`genDirectGetHeader`、batch/EOB 格式与 `server/memstore.go` 的
`MultiLastMsgs`/`multiLastSeqsLocked`。

## 上游行为

- `multi_last` 非空时优先于 batch/单消息路径进入 `getDirectMulti`：
  - 每个 filter（支持通配符）匹配当前 store 的 concrete subjects；
  - 对每个 subject 取序列不超过 `upToSeq` 的最后一条消息；
  - 多个 filter 匹配同一 subject/seq 时按 seq 去重，最终按 seq 升序；
  - filter 过程中累计超过 1024 个结果 → `413 Too Many Results` 并返回；
  - 结果为空 → `404 No Results`。
- `upToSeq`：
  - 初始为 `req.UpToSeq`；
  - 设置 `up_to_time` 时用 `store.GetSeqFromTime(time)`，若结果
    `<= first_seq` → `404 No Results`；否则 `upToSeq--`；
  - `upToSeq==0` → store 的 `last_seq`。
- 消息发送：
  - 对选出的 seq 逐个：若 np>0 先递减，再跳过 `< req.Seq` 的消息；
  - 满足下限的消息用 dgb 发送，带 `Nats-Stream/Subject/Sequence/Time-Stamp/
    Num-Pending/Last-Sequence`；
  - `lseq` 是上一条实际发送消息 seq（首条前为 0）；
  - `no_hdr` 在 multi 路径被忽略（仍发送 headers）；
  - `batch > 0` 时限制实际发送条数；`batch <= 0` 不限制；
  - 每条发送后累计 `storedSubject + storedHeaders + payload`，≥ `max_bytes`
    时中止（0 使用服务器 MaxPending）。
- 发送循环结束后发送 EOB：
  - `NATS/1.0 204 EOB` + `Nats-Num-Pending` + `Nats-Last-Sequence` +
    `Nats-UpTo-Sequence`。
  - `Req.Seq` 下限跳过所有消息时仍发送 EOB（np=0、last=0、upTo 保留）。
- `start_time` 在 `getDirectMulti` 中不使用；`up_to_time` 才参与上限计算。

| 上游 | nats-rs |
|---|---|
| `multi_last` filter 匹配 + subject 末条 | `js_direct_get_multi_selection`：BTreeMap subject→最后 seq、按 seq 去重 |
| 结果排序/1024 上限 | `sequences.sort_unstable`；每 filter 后 >1024 → 413 |
| `up_to_seq`/`up_to_time` | `up_to_time` 用 `js_msg_get_start_sequence`、`<=first` → 404 No Results、退一；0 → last_seq |
| `seq` 下限与 pending | 统计 skipped，返回首条前 pending；handler 逐条先递减再发送 |
| dgb + user headers | 复用 `js_direct_get_message_headers` |
| batch/max_bytes/no_hdr | `batch>0` 实际发送限制；按 stored 字段累计；multi 忽略 no_hdr |
| EOB + UpTo | `204 EOB` + 三个 headers；上限/无消息/下限跳过均保留 upTo |
| 404/413 错误 | No Results/Too Many Results 固定 status headers |

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 S113 allow_direct memory stream"] --> B["发布 a/b/a/c/b/c/d.one/d.two 八条，flush+5ms"]
    B --> C["multi_last s113.> → last a3/b5/c6/d.one7/d.two8 + EOB UpTo8"]
    C --> D["multi_last s113.* → 仅 a/b/c 末条；重复 filter 去重"]
    D --> E["seq=6 下限跳过 3/5；seq=99 全部跳过仍 EOB 0/0/8"]
    E --> F["batch1/2 与 max_bytes8 截断 + EOB pending/last"]
    F --> G["no_hdr 被忽略；start_time 被忽略"]
    G --> H["up_to_seq/up_to_time 上限；2000 时间 → 404 No Results"]
    H --> I["无匹配 → 404 No Results"]
    I --> J["S113B 1025 subjects → 413 Too Many Results"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["DIRECT.GET 通过 S109 校验"] --> B{"multi_last 非空?"}
    B -- "否" --> C["batch 或单消息路径"]
    B -- "是" --> D{"up_to_time 设置?"}
    D -- "是" --> E["GetSeqFromTime；<=first → 404 No Results"]
    E --> F["upToSeq--"]
    D -- "否" --> G["upToSeq=req.up_to_seq"]
    F --> H{"upToSeq==0?"}
    G --> H
    H -- "是" --> I["upToSeq=last_seq"]
    H -- "否" --> J["保留"]
    I --> K["每 filter 求各 subject 最后 seq<=upTo；去重"]
    J --> K
    K --> L{">1024?"}
    L -- "是" --> M["413 Too Many Results"]
    L -- "否" --> N{"结果为空?"}
    N -- "是" --> O["404 No Results"]
    N -- "否" --> P["按 seq 升序；统计 skipped(<seq)"]
    P --> Q["逐条先递减 pending、跳过<seq、dgb 发送"]
    Q --> R{"batch>0 达到发送数或 max_bytes?"}
    R -- "是" --> S["停止发送"]
    R -- "否" --> Q
    Q --> T["204 EOB + pending/last/upTo"]
    S --> T
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["JSApiMsgGetRequest：multi_last/seq/up_to_seq/up_to_time/batch/max_bytes"] --> B["JsDirectGetRequest"]
    B --> C["js_direct_get_multi_selection"]
    C --> D["upToSeq：up_to_seq/GetSeqFromTime-1/last_seq"]
    C --> E["filters → subject→last seq → 去重 → 升序"]
    E --> F["total、skipped、pending_before_first、messages"]
    F --> G["js_direct_get_message_headers：dgb + user headers"]
    G --> H["pending/last 递减与更新；batch/max_bytes 截断"]
    H --> I["204 EOB + Nats-UpTo-Sequence"]
    I --> J["官方 async-nats 多帧订阅收集"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant S as getDirectMulti
    participant M as memory store
    C->>N: REQUEST DIRECT.GET.S113 + multi_last/up_to...
    N->>S: allow_direct stream
    S->>M: up_to_time 时 GetSeqFromTime；FastState
    S->>M: MultiLastMsgs(filters,minSeq,upToSeq,1024,cb)
    alt >1024 结果
        S-->>C: 413 Too Many Results
    else 无结果
        S-->>C: 404 No Results
    else 有结果
        S->>S: np/lseq；跳过 seq<minSeq；dgb/no_hdr 忽略
        loop 到 batch/max_bytes 或结束
            S-->>C: HMSG dgb + payload
        end
        S-->>C: 204 EOB（pending/last/UpTo-Sequence）
    end
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant H as handle_js_api DIRECT.GET
    participant Q as js_parse_direct_get_request
    participant M as js_direct_get_multi_selection
    participant R as publish_internal_reply
    C->>H: REQUEST DIRECT.GET.S113 + multi_last/up_to...
    H->>Q: payload、subject_suffix
    Q-->>H: JsDirectGetRequest
    H->>M: stream、request
    M->>M: upToSeq/过滤/去重/1024/minSeq skipped
    M-->>H: messages、pending、upToSeq 或 404/413
    alt 错误
        H->>R: 404 No Results / 413 Too Many Results
    else 正常
        loop messages，受 batch/max_bytes 限制
            H->>R: dgb headers + payload
        end
        H->>R: 204 EOB + pending/last/upToSeq
    end
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`direct_get_multi_last_matches_reference_nats_server`，使用官方
`async-nats 0.53.0` 多帧订阅：

- `S113` memory stream 发布 `s113.a=a1`、`s113.b=b1`、`s113.a=a2`、
  `s113.c=c1`、`s113.b=b2`、`s113.c=c2`、`s113.d.one=d1`、
  `s113.d.two=d2`，每条 flush+5ms；并创建 `S113B`，发布 1025 个
  `s113b.sN` subject；
- 16 个请求：
  - `s113.>` → a3/b5/c6/d.one7/d.two8 + EOB；
  - `s113.*` → a/b/c 末条；重复 filter `s113.a + s113.>` 去重；
  - `seq=6` 下限跳过 3/5；`seq=99` 全跳过仍 EOB 0/0/8；
  - `batch=1/2`；`max_bytes=8`；
  - `no_hdr` 被忽略；`start_time` 被忽略；
  - `up_to_seq=2` 选 a1；`up_to_seq=4` 选 b1/a2/c1；
  - `up_to_time`（seq5 的时间）退一后 upTo4；
  - `up_to_time=2000` → 404 No Results；
  - 无匹配 filter → 404 No Results；
  - S113B 1025 subjects → 413 Too Many Results；
- 逐帧归一化 status/description/payload/has_headers/Nats-Stream/Subject/
  Sequence/Num-Pending/Last-Sequence/UpTo/X-S111，排除运行时
  `Nats-Time-Stamp`；
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52522684357、标签 `v0.476.0` run 52522695131 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅单账户 memory stream；未覆盖 file store、集群/leaf/gateway 直读、镜像、
  subject delete markers、真实索引/恢复与并发写入/删除。
- 未覆盖 1024 恰好边界（本轮验证 1025 → 413）、重复 filter 更多组合、
  `up_to_time` 与首条/末条/同一时间戳的复杂边界、`up_to_time` 与首条相等
  以外的 `No Results` 路径。
- 已实现未全部差分：`max_bytes` 与 batch 同时命中时的优先级、默认 MaxPending
  精确边界、负 `max_bytes`、负 batch。
- 未覆盖消息加载失败的 404 Message Not Found/500 路径、并发删改导致
  selection 后消息消失、API level 412、required api level、无 reply 请求。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
