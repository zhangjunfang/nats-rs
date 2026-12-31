# S189 JetStream 消费者 deliver_policy 起始位置（last / new / last_per_subject）

**范围**：v0.552.0。修复 `js_select_starting_sequence` 的 `deliver_policy=last` 边界：带 filter 且当前没有匹配消息时，候选此前回退到 `last_seq`，而上游 `selectStartingSeqNo` 将 `sseq` 留在 0 后钳制到 `FirstSeq`。这会直接造成 CONSUMER.INFO 的 `delivered.stream_seq`/`ack_floor.stream_seq` 差异（候选 1，参考 0）。S189 将回退改为 `first_seq.max(1)`，并新增官方 async-nats 差分覆盖 `last`（无匹配/有匹配）、`new`、`last_per_subject` 四种投递起点。

- **上游依据**：`consumer.go selectStartingSeqNo` 在 `OptStartSeq==0` 时：`DeliverAll` 取 `FirstSeq`；`DeliverLast` 无 filter 取 `LastSeq`，有 filter 时遍历过滤器把 `sseq` 更新为匹配消息的最大 seq，若都无匹配则保持初始 0，随后 `sseq < FirstSeq` 分支把它钳制为 `FirstSeq`；`DeliverNew` 取 `LastSeq+1`；`DeliverLastPerSubject` 用 `MultiLastSeqs` 取各匹配 subject 的最后一条，设置 `lss` skip list 并由首条开始交付。空流由 `FirstSeq==0` 规整为 `sseq=1`，未来序列钳制回 `LastSeq+1`。`dseq=1`、`adflr=0`、`asflr=sseq-1`，ConsumerInfo 的 `delivered.stream_seq`/`ack_floor.stream_seq` 反映该起始位置。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：`js_select_starting_sequence` 的 `last` 分支保留“匹配消息最大 seq”逻辑，过滤器无匹配时由 `unwrap_or(stream.last_seq.max(1))` 改为 `unwrap_or(stream.first_seq.max(1))`；空流返回 1，非空流返回 `FirstSeq`。`new`、`last_per_subject`、by_start_sequence、by_start_time 分支不变。
- **结果**：S189A `last` + filter `s189a.match`、流中只有 `s189a.other1`/`s189a.other2`：修复后 CONSUMER.INFO 为 **delivered 0/0、ack_floor 0/0、num_pending 0**（修复前候选为 0/1、0/1，参考始终 0/0）；发布匹配消息 seq3 后 pending=1，拉取得到 payload `match`，ACK 后 **delivered 1/3、ack_floor 1/3、num_pending 0**。S189B `last` + `s189b.match.*` 匹配 seq1/seq3，拉取只得到 seq3 的 `m2`；S189C `new` 跳过已有 seq1/seq2，仅拉取新消息 seq3 的 `new`；S189D `last_per_subject` + `s189d.*` 从 a/b 各取最后一条，拉取顺序为 seq3 `a2`、seq4 `b2`。

## 1. 业务流程图

```mermaid
flowchart LR
    A["流已有若干消息（可能均不匹配 filter）"] --> B["创建 durable pull consumer，指定 deliver_policy"]
    B --> C{"策略"}
    C -- "last 且有匹配" --> D["起始 = 匹配消息最大 seq；INFO 反映该起点"]
    C -- "last 但无匹配" --> E["起始回落到 FirstSeq（空流 1）；不是 LastSeq"]
    C -- "new" --> F["起始 = LastSeq+1；只交付之后的新消息"]
    C -- "last_per_subject" --> G["起始 = 各匹配 subject 最后一条中最小 seq；带 skip list"]
    D --> H["拉取/ACK 后 delivered/ack_floor 前进"]
    E --> H
    F --> H
    G --> H
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["selectStartingSeqNo / js_select_starting_sequence"] --> B{"deliver_policy"}
    B -- "all" --> C["next_seq = FirstSeq（空流 1）"]
    B -- "last" --> D["按 filter 取匹配消息最大 seq"]
    D --> E{"存在匹配？"}
    E -- "是" --> F["next_seq = 最大匹配 seq"]
    E -- "否" --> G["next_seq = first_seq.max(1)"]
    B -- "new" --> H["next_seq = LastSeq+1"]
    B -- "by_start_sequence" --> I["OptStartSeq.max(FirstSeq)"]
    B -- "by_start_time" --> J["首条 >= OptStartTime 的 seq；无匹配 LastSeq+1"]
    B -- "last_per_subject" --> K["各匹配 subject 最后一条排序；设置 skip list 与 skip_resume"]
    F --> L["sseq=next_seq；dseq=1；adflr=0；asflr=sseq-1"]
    G --> L
    H --> L
    I --> L
    J --> L
    K --> L
    L --> M["CONSUMER.INFO 的 delivered/ack_floor/num_pending"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["S189A：other1 seq1、other2 seq2；C189A last + filter s189a.match"] --> B["修复后 INFO：delivered 0/0、ack_floor 0/0、pending 0；修复前 0/1、0/1"]
    B --> C["发布 s189a.match seq3 → pending 1；pull 得到 match；ACK → delivered 1/3、ack_floor 1/3、pending 0"]
    D["S189B：match.one seq1、other seq2、match.two seq3；C189B last + filter s189b.match.*"] --> E["仅拉取 seq3 的 m2；ACK 后 INFO 与参考一致"]
    F["S189C：old1 seq1、old2 seq2；C189C new + filter s189c.>"] --> G["初始 pending 0；发布 s189c.new seq3 后 pending 1；pull 得到 new"]
    H["S189D：a seq1、b seq2、a seq3、b seq4；C189D last_per_subject + filter s189d.*"] --> I["初始 skip list 指向 seq3/seq4；pull 顺序 a2（seq3）、b2（seq4）；ACK 两条"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant K as consumer
    participant S as stream/store
    C->>N: STREAM.CREATE S189A + 发布 other1 seq1、other2 seq2
    C->>N: CONSUMER.CREATE S189A/C189A（last、filter s189a.match）
    N->>K: selectStartingSeqNo：sseq=0，无匹配
    K->>K: sseq < FirstSeq → sseq=FirstSeq=1
    K-->>C: INFO delivered.stream_seq=0、ack_floor.stream_seq=0、num_pending=0
    C->>N: 发布 s189a.match seq3
    C->>N: CONSUMER.MSG.NEXT（batch=1, no_wait）
    N->>K: 从 sseq 扫描，seq3 匹配
    K-->>C: 消息 subject s189a.match、payload match、reply
    C->>N: ACK reply
    K-->>C: INFO delivered 1/3、ack_floor 1/3、num_pending 0
    Note over C,S: S189B 有匹配时取最大匹配 seq；S189C new 取 LastSeq+1；S189D last_per_subject 使用 skip list
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant M as js_create_consumer
    participant F as js_select_starting_sequence
    participant K as JsConsumer
    participant D as CONSUMER.INFO
    C->>M: CONSUMER.CREATE C189A（last、filter s189a.match）
    M->>F: 选择起始序列
    F->>F: 匹配消息为空 → unwrap_or(first_seq.max(1))=1
    F-->>M: next_seq=1、initial_floor=0
    M->>K: 初始化 delivered/ack_floor 为 sseq-1
    K->>D: delivered.stream_seq=0、ack_floor.stream_seq=0、num_pending=0
    C->>M: 发布 s189a.match seq3
    C->>M: CONSUMER.MSG.NEXT batch=1
    M->>K: 拉取 seq3、记录 pending
    C->>M: ACK
    M->>K: delivered 1/3、ack_floor 1/3
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| last 有 filter 有匹配 | 取各匹配消息最大 seq；`dseq=1`、`asflr=sseq-1` | `messages.filter(...).max()` |
| last 有 filter 无匹配 | `sseq=0` → 钳制到 `FirstSeq`（空流 1） | 修复后 `unwrap_or(first_seq.max(1))`；修复前 `last_seq` |
| last 无 filter | `sseq=LastSeq`；空流为 1 | 匹配全部消息取最大；空流 1 |
| new | `sseq=LastSeq+1` | `last_seq.saturating_add(1)` |
| last_per_subject | `MultiLastSeqs(filters)` 设置 skip list、resume=LastSeq；无匹配回落 LastSeq | `latest_per_subject` 排序设置 `skip_list`/`skip_resume` |
| by_start_sequence/time | OptStartSeq 或 GetSeqFromTime；无匹配 LastSeq+1 | 对应分支保持既有实现 |
| CONSUMER.INFO 起点 | delivered.stream=sseq-1、ack_floor.stream=asflr | 消费者快照同步该字段 |

## 7. 验证

官方 async-nats 0.53.0（1 个 normalized event，memory stream，raw CREATE，raw CONSUMER.CREATE，CONSUMER.INFO 轮询，raw `CONSUMER.MSG.NEXT` + `no_wait`，raw reply ACK）：

- **S189A（last + 无匹配 filter）**：CREATE `S189A` subjects `s189a.>`；发布 `s189a.other1` seq1、`s189a.other2` seq2；创建 durable pull `C189A`（filter `s189a.match`、deliver_policy `last`、ack_policy `explicit`）。INFO 初始 **delivered 0/0、ack_floor 0/0、num_pending 0**；修复前候选为 delivered 0/1、ack_floor 0/1（参考始终 0/0）。发布 `s189a.match`（payload `match`）→ seq3；INFO pending=1；`MSG.NEXT batch=1 no_wait` 拉取到 subject `s189a.match`、payload `match`、reply 存在；ACK 后 INFO **delivered 1/3、ack_floor 1/3、num_pending 0**。
- **S189B（last + 有匹配 filter）**：CREATE `S189B` subjects `s189b.>`；发布 `s189b.match.one` seq1 payload m1、`s189b.other` seq2 payload other、`s189b.match.two` seq3 payload m2；创建 `C189B`（filter `s189b.match.*`、last、explicit）；只拉取到 payload `m2`（seq3），ACK 后 INFO 与参考一致。
- **S189C（new）**：CREATE `S189C` subjects `s189c.>`；发布 `s189c.old1` seq1、`s189c.old2` seq2；创建 `C189C`（filter `s189c.>`、new、explicit）；初始 INFO delivered/ack_floor 与参考一致、pending=0；发布 `s189c.new` seq3 后 pending=1；拉取到 payload `new`，ACK 后与参考一致。
- **S189D（last_per_subject）**：CREATE `S189D` subjects `s189d.>`；发布 a seq1 payload a1、b seq2 b1、a seq3 a2、b seq4 b2；创建 `C189D`（filter `s189d.*`、last_per_subject、explicit）；初始 INFO 与参考一致；`MSG.NEXT batch=2 no_wait` 按 seq 顺序拉取到 payload `a2`（subject `s189d.a`）与 `b2`（subject `s189d.b`），ACK 两条后 INFO 与参考一致。
- **敏感性验证**：临时恢复 `unwrap_or(last_seq.max(1))` 后运行 S189，立即出现 `a_info_initial`、`a_info_pending` 差异（候选 delivered/ack_floor stream_seq=1，参考为 0）；恢复 `first_seq` 后 A–D 与 38 项 consumer 回归全部通过。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部比较字段一致。
- **托管CI核验**：v0.552.0 原生 Windows `main` run 53045374864、标签 `v0.552.0` run 53045409551 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S189 及全部 598 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、memory stream、raw CREATE、raw CONSUMER.CREATE、durable pull consumer、ack_policy=explicit、单 filter subject 或通配符 filter；仅 `last`（无匹配/有匹配）、`new`、`last_per_subject`；未验证 ephemeral、deliver group/queue、push 消费者、ack_policy none、`filter_subjects` 数组重叠、subject transform/permissions、`deliver_policy=by_start_sequence/by_start_time` 的完整边界（候选已有分支但未在本 S189 重新差分）、`last_per_subject` 与 `max_msgs_per_subject=1`、删除/过期/purge 后的起始序列、消费者重启恢复、file 存储、集群/复制、typed async-nats 完整路径。
- 未验证 CONSUMER.INFO 的所有字段（ephemeral/durable、pause、rate limit、object store、KV 等组合）；S189 只比较既有 helper 投影的 delivered/ack_floor/num_pending/num_ack_pending/num_redelivered/num_waiting/ack_policy/max_ack_pending。
- 其余 S188–S143 调度/消费者与 JetStream 边界、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
