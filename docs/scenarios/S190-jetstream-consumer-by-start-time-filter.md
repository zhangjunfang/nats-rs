# S190 JetStream 消费者 by_start_time 的 filter 起始序列前推

**范围**：v0.553.0。修复 `deliver_policy=by_start_time` 的起始序列边界：候选此前仅按时间找到第一条消息的 seq 后直接返回，完全忽略 filter 的提前量；上游 `selectStartingSeqNo` 在 `GetSeqFromTime` 之后还会对每个 filter 取全流最早匹配 seq，并在满足 `sseq <= first < LastSeq` 时将起点前推到这些最早匹配中的最小值。该优化会直接反映在 CONSUMER.INFO 的 `delivered.stream_seq`/`ack_floor.stream_seq` 与待处理数量。S190 按上游条件实现并新增 A–D 官方 async-nats 差分。

- **上游依据**：`consumer.go selectStartingSeqNo` 的 `OptStartTime != nil` 分支先 `sseq = GetSeqFromTime(optStartTime)`，然后当 `len(o.subjf) > 0` 时令 `nseq = state.LastSeq`，对每个 filter 取 `FilteredState(state.FirstSeq, filter.subject).First`；仅当 `ss.First >= sseq && ss.First < nseq` 时更新 `nseq`。循环结束后仅在 `nseq > sseq && nseq < state.LastSeq` 时设置 `sseq = nseq`。因此：最早匹配消息若正好是 `LastSeq` 不前推；若该 filter 的全流最早匹配早于 `sseq` 也不前推（不会改为寻找下一条匹配）；多 filter 时取满足条件的最小值。后续 `dseq=1`、`adflr=0`、`asflr=sseq-1`，CONSUMER.INFO 从该 `sseq` 投影。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：`js_select_starting_sequence` 的 `by_start_time` 分支保留按消息时间查找首个 `>= start_time` 的 seq（无则 `last_seq+1`）；之后新增与上游等价的前推：`nseq=last_seq`，遍历 `filter_subjects`，取各 filter 的全流最早匹配 seq，仅当 `first >= next_seq && first < nseq` 时更新 `nseq`；仅在 `nseq > next_seq && nseq < last_seq` 时令 `next_seq=nseq`。`all`、`last`、`new`、`last_per_subject`、`by_start_sequence` 分支不变。
- **结果**：S190A `by_start_time` + filter `s190a.match`（start 早于所有消息）：首匹配 seq3、LastSeq=4，参考/修复后起始 seq=3，初始 INFO **delivered.stream_seq=2、ack_floor.stream_seq=2、num_pending=1**（修复前候选为 0/0）；拉取 payload `match` 并 ACK 后为 **delivered 1/3、ack_floor 1/3、num_pending 0**。S190B 首匹配正好是 LastSeq=3，起始保持 seq1，初始 INFO 为 0/0、pending=1；S190C filter_subjects `["s190c.a","s190c.b"]` 的首匹配 seq2/seq4、LastSeq=5，起始 seq2，初始 delivered/ack_floor stream=1、pending=2，拉取 `a2`（seq2）后 `b2`（seq4）；S190D filter 最早匹配 seq1 早于时间起点 seq2，起始保持 seq2，只拉取较晚匹配 seq3 的 `late`。

## 1. 业务流程图

```mermaid
flowchart LR
    A["流内有不同时间与 subject 的消息"] --> B["创建 durable pull consumer：by_start_time + filter(s)"]
    B --> C["GetSeqFromTime 找到时间起点 seq"]
    C --> D{"存在 filter？"}
    D -- "否" --> E["起始 = 时间起点 seq"]
    D -- "是" --> F["每个 filter 取全流最早匹配 seq"]
    F --> G["仅 first>=seq 且 first<nseq 时更新 nseq（初始 LastSeq）"]
    G --> H{"nseq > seq 且 nseq < LastSeq？"}
    H -- "是" --> I["起始前推到 nseq（最早合格匹配）"]
    H -- "否" --> J["保持时间起点 seq（首匹配为 LastSeq 或早于 seq）"]
    I --> K["CONSUMER.INFO delivered/ack_floor = 起点-1"]
    J --> K
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_select_starting_sequence / by_start_time"] --> B["next_seq = 第一条 time >= OptStartTime 的 seq"]
    B --> C{"filter_subjects 为空？"}
    C -- "是" --> D["返回 next_seq"]
    C -- "否" --> E["nseq = stream.last_seq"]
    E --> F["对每个 filter：取全流最早匹配 seq first"]
    F --> G{"first >= next_seq 且 first < nseq？"}
    G -- "是" --> H["nseq = first"]
    G -- "否" --> I["保持 nseq"]
    H --> J{"还有 filter？"}
    I --> J
    J -- "是" --> F
    J -- "否" --> K{"nseq > next_seq 且 nseq < last_seq？"}
    K -- "是" --> L["next_seq = nseq"]
    K -- "否" --> M["next_seq 不变"]
    L --> N["sseq=next_seq；dseq=1；adflr=0；asflr=sseq-1"]
    M --> N
    D --> N
    N --> O["CONSUMER.INFO 与拉取从 sseq 开始"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["S190A：other1 seq1、other2 seq2、match seq3、tail seq4；start 早于全部；filter s190a.match"] --> B["sseq=1，首匹配 3<4 → 前推到 3；初始 delivered 0/2、ack 0/2、pending 1"]
    B --> C["拉取 match（seq3）并 ACK → delivered 1/3、ack 1/3、pending 0"]
    D["S190B：other1 seq1、other2 seq2、match seq3（LastSeq=3）"] --> E["首匹配=LastSeq，不前推；sseq=1；初始 0/0、pending 1；拉取 seq3"]
    F["S190C：x1 seq1、a seq2、x3 seq3、b seq4、tail seq5；filters a/b"] --> G["nseq=5→a 首匹配2→b 首匹配4 不小于2；2<5 前推；sseq=2；pending 2"]
    G --> H["pull batch=2：a2（seq2）、b2（seq4）；ACK 后 delivered 2/4、ack 2/4"]
    I["S190D：early match seq1；start 在 seq1 后；other seq2、late match seq3、tail seq4"] --> J["GetSeqFromTime=2；filter 全流首匹配 seq1<2 被忽略，sseq 保持 2；pending 1"]
    J --> K["拉取 late（seq3）并 ACK → delivered 1/3"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant K as consumer
    participant S as stream/store
    C->>N: 创建 S190A 并发布 seq1..seq4（start 早于全部）
    C->>N: CONSUMER.CREATE S190A/C190A（by_start_time、filter s190a.match）
    N->>K: selectStartingSeqNo
    K->>S: GetSeqFromTime(start) → seq1
    K->>S: FilteredState(FirstSeq, filter).First → seq3
    K->>K: nseq 从 LastSeq=4 更新为 3；3>1 且 3<4 → sseq=3
    K-->>C: INFO delivered.stream_seq=2、ack_floor.stream_seq=2、num_pending=1
    C->>N: CONSUMER.MSG.NEXT batch=1 no_wait
    N->>K: 从 sseq=3 扫描，seq3 匹配
    K-->>C: subject s190a.match、payload match、reply
    C->>N: ACK reply
    K-->>C: INFO delivered 1/3、ack_floor 1/3、num_pending 0
    Note over K,S: S190B 首匹配=LastSeq 不前推；S190C 多 filter 取最小合格 first；S190D 首匹配早于 sseq 不前推
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant M as js_create_consumer
    participant F as js_select_starting_sequence
    participant D as CONSUMER.INFO
    participant P as pull/ACK
    C->>M: CONSUMER.CREATE C190A（by_start_time、filter s190a.match）
    M->>F: 按 OptStartTime 找第一条消息 → next_seq=1
    F->>F: nseq=4；filter 全流首匹配=3 → nseq=3
    F->>F: nseq>next_seq 且 nseq<last_seq → next_seq=3
    F-->>M: sseq=3、initial floor=2
    M->>D: delivered.stream_seq=2、ack_floor.stream_seq=2、num_pending=1
    C->>M: CONSUMER.MSG.NEXT batch=1 no_wait
    M->>P: 交付 seq3 match 并记录 pending
    C->>M: ACK
    M->>D: delivered 1/3、ack_floor 1/3、num_pending 0
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| by_start_time 起点 | `GetSeqFromTime(optStartTime)` | 第一条 `message.time >= start_time` 的 seq |
| 无消息/时间在全部之后 | 起点 `LastSeq+1` | `last_seq.saturating_add(1)` |
| filter 提前量 | 每个 filter 取 `< nseq` 的全流首位匹配 | 修复后逐一取全流首位匹配并维护 nseq |
| 首匹配恰为 LastSeq | 不满足 `< LastSeq`，不前推 | 修复后不满足 `nseq < last_seq`，不前推 |
| 首匹配早于时间起点 | 不满足 `first >= sseq`，不前推 | 修复后不满足 `first >= next_seq`，不前推 |
| 多 filter | nseq 取合格 first 的最小值 | 修复后同样维护最小值 |
| 起始投影 | dseq=1、adflr=0、asflr=sseq-1 | CONSUMER.INFO 同 helper 投影 |
| 其他策略 | last/new/last_per_subject/by_start_sequence 保持各自规则 | 本轮未修改 |

## 7. 验证

官方 async-nats 0.53.0（1 个 normalized event，memory stream，raw CREATE，raw CONSUMER.CREATE，CONSUMER.INFO 轮询，raw `CONSUMER.MSG.NEXT` + `no_wait`，raw reply ACK）：

- **S190A（by_start_time + 无匹配前缀 filter）**：CREATE `S190A` subjects `s190a.>`、memory；start_time 取当前时间减 2s；发布 `s190a.other1` seq1 payload o1、`s190a.other2` seq2 payload o2、`s190a.match` seq3 payload match、`s190a.tail` seq4 payload tail；创建 durable pull `C190A`（filter `s190a.match`、deliver_policy `by_start_time`、opt_start_time 上述时间、ack_policy explicit）。初始 INFO **delivered.stream_seq=2、ack_floor.stream_seq=2、num_pending=1**（修复前候选 0/0）；拉取 batch1 得到 subject `s190a.match`、payload `match`、reply 存在并 ACK，最终 INFO **delivered 1/3、ack_floor 1/3、num_pending 0**。
- **S190B（by_start_time + 首匹配为 LastSeq）**：CREATE `S190B` subjects `s190b.>`；发布 `s190b.other1` seq1、`s190b.other2` seq2、`s190b.match` seq3（LastSeq=3）；start_time 早于全部；创建 `C190B`（filter `s190b.match`、by_start_time、explicit）；首匹配 seq3 等于 LastSeq，起点保持 seq1，初始 INFO delivered/ack_floor stream=0、pending=1；拉取到 payload `match`（seq3），ACK 后为 1/3。
- **S190C（by_start_time + filter_subjects 数组）**：CREATE `S190C` subjects `s190c.>`；发布 x1 seq1、a seq2 payload a2、x3 seq3、b seq4 payload b2、tail seq5；start_time 早于全部；创建 `C190C`（`filter_subjects: ["s190c.a","s190c.b"]`、by_start_time、explicit）；初始 INFO delivered/ack_floor stream=1、pending=2；`MSG.NEXT batch=2 no_wait` 依次得到 `a2`（subject `s190c.a`）与 `b2`（subject `s190c.b`），ACK 两条后 delivered consumer_seq=2/stream_seq=4、ack_floor 2/4、pending=0。
- **S190D（by_start_time + 最早匹配早于时间起点）**：CREATE `S190D` subjects `s190d.>`；先发布 `s190d.match` seq1 payload early；等待 1100ms 后以当前时间作为 `opt_start_time`；再等待 1100ms 后发布 `s190d.other` seq2、`s190d.match` seq3 payload late、`s190d.tail` seq4；创建 `C190D`（filter `s190d.match`、by_start_time、explicit）。GetSeqFromTime 得到 seq2，但 filter 的全流最早匹配是 seq1（早于 seq2，被忽略），起点保持 seq2；初始 INFO delivered/ack_floor stream=1、pending=1；拉取到 payload `late`（seq3），ACK 后为 delivered 1/3、ack_floor 1/3。
- **敏感性验证**：临时把最终前推条件改为 `false && ...` 后运行 S190，立即出现 `a_info_initial`、`c_info_initial` 差异（A 需要前推、C 需要多 filter 前推）；B（首匹配 LastSeq）与 D（首匹配早于起点）按上游不前推，仍与参考一致。恢复条件后 S190 与 39 项 consumer 回归全部通过。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部比较字段一致。
- **托管CI核验**：v0.553.0 原生 Windows `main` run 53050968253、标签 `v0.553.0` run 53050975377 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S190 及全部 599 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、memory stream、raw CREATE、raw CONSUMER.CREATE、durable pull consumer、ack_policy=explicit、单个 filter_subject 或 filter_subjects 数组、`deliver_policy=by_start_time`；仅 `opt_start_time` 早于全部消息、消息时间跨度约 2.2s 的四个场景；未验证 `deliver_policy=by_start_sequence` 的 filter 组合、时间边界等于消息时间/毫秒/纳秒/RFC3339 精度、时区、闰秒、极端年份、删除/过期/purge 后的 FilteredState、ephemeral、push、ack_policy none、deliver group、消费者重启恢复、file 存储、集群/复制、typed async-nats 完整路径。
- 未验证 CONSUMER.INFO 的全部字段；S190 仅比较既有 helper 投影的 delivered/ack_floor/num_pending/num_ack_pending/num_redelivered/num_waiting/ack_policy/max_ack_pending。S190 的 filter 前推仅在本 S190 的 A–D 组合验证，未覆盖全部 filter 交集/重叠/通配符组合。
- 其余 S189–S143 消费者/调度与 JetStream 边界、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
