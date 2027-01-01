# S192 JetStream last_per_subject 在 max_msgs_per_subject=1 时的起始序列

**范围**：v0.555.0。修复 `deliver_policy=last_per_subject` 在 `max_msgs_per_subject=1` 时的起始序列：上游 `selectStartingSeqNo` 在这一配置下把消费者视为普通消费者，直接从 `state.FirstSeq` 开始且不建立 last-per-subject skip list；候选此前仍按各 subject 最后一条构造 skip list。结果是：当 filter 的首个匹配不在 `FirstSeq` 时，候选初始 `delivered.stream_seq`/`ack_floor.stream_seq` 比参考大；当 filter 当前完全无匹配时，候选回退到 `LastSeq`，参考仍为 `FirstSeq`。S192 复刻该优化分支并新增官方 async-nats 差分。

- **上游依据**：`consumer.go selectStartingSeqNo` 的 `DeliverLastPerSubject` 分支先读取 `mset.cfg.MaxMsgsPer = mmp`；若 `mmp == 1` 则直接 `o.sseq = state.FirstSeq`，不创建 `o.lss`；否则按过滤器列表调用 `store.MultiLastSeqs(filters, 0, 0)`，无匹配时 `o.sseq = state.LastSeq`，有匹配时 `o.sseq = lss.seqs[0]`，并把 `lastSeqSkipList{resume: state.LastSeq, seqs}` 赋给 `o.lss`。`mmp=1` 时每个 subject 最多保留一条消息，`last_per_subject` 与按 filter 的普通交付等价，因此跳过 skip list 重算；后续新消息按普通 `sseq` 前进交付。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：`js_select_starting_sequence` 的 `last_per_subject` 分支先读取 stream config 的 `max_msgs_per_subject`（缺失默认 -1）。若为 1，直接返回 `stream.first_seq.max(1)`（空流为 1，非空为 FirstSeq），保持 `skip_list` 为空、`skip_resume=0`；否则保持原逻辑：`skip_resume=last_seq`，按 `filter_subjects` 收集每个 subject 最后一条 seq并排序；有匹配时以最小 seq 起始并设置 skip list，无匹配回退 `last_seq`（空流 1）。`all`、`last`、`new`、`by_start_time`、`by_start_sequence` 分支不变。
- **结果**：S192A（`S192A` mmp=1；other seq1、target seq2、tail seq3；filter `s192a.target`、last_per_subject）：起始为 **FirstSeq=1**，初始 INFO **delivered.stream_seq=0、ack_floor.stream_seq=0、num_pending=1**（修复前候选起始为 seq2，delivered/ack_floor stream_seq=1）；拉取 target seq2 并 ACK 后为 **delivered 1/2、ack_floor 1/2、num_pending 0**；再发布同 subject 的 target2 seq4 后可正常拉取并交付。S192B（mmp=1；other1 seq1、other2 seq2；filter `s192b.match` 无匹配）：起始 FirstSeq=1，初始 INFO **0/0、ack_floor 0/0、num_pending 0**（修复前回退 LastSeq=2，流位置为 1）；发布 match seq3 后 pending=1，拉取并 ACK 后 **delivered 1/3、ack_floor 1/3**。S192C（mmp=2 对照；other seq1、target seq2、tail seq3；filter target）：仍走 skip-list 路径，起始 seq2，初始 **delivered.stream_seq=1、ack_floor.stream_seq=1、num_pending=1**，拉取并 ACK 后 **1/2、1/2**。

## 1. 业务流程图

```mermaid
flowchart LR
    A["Stream 配置 max_msgs_per_subject 与过滤消息"] --> B["创建 last_per_subject consumer"]
    B --> C{"max_msgs_per_subject == 1？"}
    C -- "是" --> D["视为普通消费者：sseq=FirstSeq，无 skip list"]
    C -- "否" --> E["按 filter 取各 subject 最后一条 seq；建立 skip list"]
    D --> F["INFO 起点 = FirstSeq-1；后续按 filter 正常交付"]
    E --> G["有匹配：起点=最小最后 seq；无匹配：LastSeq"]
    F --> H["拉取/ACK：delivered 与 ack_floor 按实际消息前进"]
    G --> H
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_select_starting_sequence：last_per_subject"] --> B["校验 filter_subjects 非空"]
    B --> C["读取 max_msgs_per_subject（缺省 -1）"]
    C --> D{"mmp == 1？"}
    D -- "是" --> E["next_seq = first_seq.max(1)；skip_list 空；skip_resume=0"]
    D -- "否" --> F["skip_resume = last_seq"]
    F --> G["对匹配消息按 subject 取最大 seq"]
    G --> H{"集合非空？"}
    H -- "是" --> I["skip_list=排序后的最后 seq 集合；next_seq=最小值"]
    H -- "否" --> J["next_seq = last_seq（空流 1）"]
    E --> K["initial_floor=next_seq-1"]
    I --> K
    J --> K
    K --> L["CONSUMER.INFO 的 delivered/ack_floor 与 num_pending"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["S192A：mmp=1；other seq1、target seq2、tail seq3；filter s192a.target"] --> B["sseq=FirstSeq=1；初始 delivered 0/0、ack 0/0、pending1"]
    B --> C["拉取 target seq2 并 ACK → delivered 1/2、ack 1/2、pending0"]
    C --> D["发布 target2 seq4 → INFO pending1；pull 得到 target2；ACK 后 delivered 2/4"]
    E["S192B：mmp=1；other1 seq1、other2 seq2；filter s192b.match 无匹配"] --> F["sseq=1；初始 delivered 0/0、ack 0/0、pending0"]
    F --> G["发布 match seq3 → pending1；pull 得到 match；ACK 后 delivered 1/3"]
    H["S192C：mmp=2；other seq1、target seq2、tail seq3；filter target"] --> I["走 skip-list 路径：sseq=2；初始 delivered 1/2、ack 1/2、pending1；pull/ACK 后 1/2"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant K as consumer
    participant S as stream/store
    C->>N: CREATE S192A（max_msgs_per_subject=1）并发布 seq1..seq3
    C->>N: CONSUMER.CREATE C192A（last_per_subject、filter s192a.target）
    N->>K: selectStartingSeqNo
    K->>S: 读取 mmp=1
    K->>K: mmp == 1 → sseq = FirstSeq = 1，不建立 lss
    K-->>C: INFO delivered.stream_seq=0、ack_floor.stream_seq=0、pending=1
    C->>N: CONSUMER.MSG.NEXT batch=1
    N->>K: filter 扫描从 sseq=1，交付 seq2 target
    C->>N: ACK
    K-->>C: delivered 1/2、ack_floor 1/2、pending=0
    C->>N: 发布 s192a.target seq4
    N->>K: mmp=1 替换旧 seq2；新 seq4 按普通路径交付
    Note over K,S: S192B mmp=1 + 无匹配 filter 仍从 FirstSeq；S192C mmp=2 使用 skip list 与匹配起点
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant M as js_create_consumer
    participant F as js_select_starting_sequence
    participant K as JsConsumer
    participant D as CONSUMER.INFO
    C->>M: CONSUMER.CREATE C192A（last_per_subject、filter s192a.target）
    M->>F: 选择起始序列
    F->>F: 读取 max_msgs_per_subject=1
    F-->>M: next_seq=first_seq.max(1)=1；skip_list 空
    M->>K: delivered/ack_floor=sseq-1=0
    K->>D: delivered 0/0、ack 0/0、pending1
    C->>M: CONSUMER.MSG.NEXT batch=1
    M->>K: 按 filter 交付 seq2 target
    C->>M: ACK
    M->>K: delivered 1/2、ack_floor 1/2
    C->>M: 发布 s192a.target seq4
    M->>K: mmp=1 覆盖旧 subject seq2；新 seq4 交付
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| `last_per_subject` + mmp=1 | `o.mset.cfg.MaxMsgsPer == 1` → `o.sseq=FirstSeq`，不创建 `o.lss` | 读取 stream config mmp；为 1 时 `next_seq=first_seq.max(1)`，skip_list 空 |
| `last_per_subject` + mmp≠1 有匹配 | `MultiLastSeqs(filters)`；`sseq=lss.seqs[0]`，带 skip list | 取各 subject 最后 seq、排序，首值起始并设置 skip_list |
| `last_per_subject` + mmp≠1 无匹配 | `sseq=LastSeq` | 回退 `last_seq`（空流 1） |
| mmp=1 新消息 | 普通 consumer 路径按 sseq 前进，过滤匹配后交付 | skip_list 空，走 else 分支按 next_seq/filters 交付 |
| mmp=1 num_pending | 普通 NumPending 语义 | `js_consumer_num_pending` 因 skip_list 为空走 else 分支 |
| 其他策略 | all/last/new/by_start 保持原规则 | 本轮未修改 |

## 7. 验证

官方 async-nats 0.53.0（1 个 normalized event，memory stream，raw CREATE，raw CONSUMER.CREATE，CONSUMER.INFO，raw `CONSUMER.MSG.NEXT` + `no_wait`，raw reply ACK）：

- **S192A（mmp=1 + filter 首匹配不在 FirstSeq）**：CREATE `S192A` subjects `s192a.>`、memory、`max_msgs_per_subject:1`；发布 `s192a.other` seq1 payload other、`s192a.target` seq2 payload target1、`s192a.tail` seq3 payload tail；创建 `C192A`（filter `s192a.target`、last_per_subject、explicit）。初始 INFO **delivered.stream_seq=0、ack_floor.stream_seq=0、num_pending=1**（修复前候选起始 seq2，delivered/ack_floor stream_seq=1）；拉取 batch1 得到 subject `s192a.target`、payload `target1`、reply 存在并 ACK，INFO **delivered 1/2、ack_floor 1/2、num_pending=0**。发布 `s192a.target` seq4 payload target2（mmp=1 替换旧 subject 消息），INFO pending=1，拉取 batch1 得到 `target2`，ACK 后 INFO 与参考一致（2/4、2/4、pending0）。
- **S192B（mmp=1 + filter 无匹配）**：CREATE `S192B`、mmp=1；发布 `s192b.other1` seq1、`s192b.other2` seq2；创建 `C192B`（filter `s192b.match`、last_per_subject、explicit）。初始 INFO **delivered.stream_seq=0、ack_floor.stream_seq=0、num_pending=0**（修复前回退 LastSeq=2，流位置为 1）；发布 `s192b.match` seq3 后 pending=1；拉取到 payload `match` 并 ACK 后 **delivered 1/3、ack_floor 1/3、pending=0**。
- **S192C（mmp=2 对照）**：CREATE `S192C`、mmp=2；发布 `s192c.other` seq1、`s192c.target` seq2、`s192c.tail` seq3；创建 `C192C`（filter `s192c.target`、last_per_subject、explicit）。仍走 skip-list 路径，初始 INFO **delivered.stream_seq=1、ack_floor.stream_seq=1、num_pending=1**；拉取 target seq2 并 ACK 后 **1/2、1/2、pending=0**。
- **敏感性验证**：临时将 `if max_msgs_per_subject == 1` 改为 `false && ...` 后运行 S192，立即出现 `a_info_initial`、`b_info_initial`、`b_info_pending` 差异；恢复后 S192 与 41 项 consumer 回归全部通过。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部比较字段一致。
- **托管CI核验**：v0.555.0 原生 Windows `main` run 53061842504、标签 `v0.555.0` run 53061850265 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S192 及全部 601 项测试。

## 8. 边界

- 仅验证单机、单账户 `$G`、memory stream、durable pull、ack_policy=explicit、单 filter_subject、last_per_subject、mmp=1 与 mmp=2 对照；未验证 mmp=1 下 filter_subjects 数组、删除/过期/purge 后的起点、mmp 与 rollup/discard/limits/TTL 组合、消费者重启恢复、file、集群/复制、typed async-nats 完整路径。
- 仅比较既有 INFO helper 投影的字段；未验证 ephememal、push、ack_policy none、deliver group、direct sourcing、max_ack_pending 等组合。
- mmp=1 优化分支只对齐上游 `selectStartingSeqNo` 的起始序列是否建立 skip list；候选仍不实现上游存储层 THW、inflight、时间轮等内部结构（与本消费者策略无关）。
- 其余 S191–S143 消费者/调度与 JetStream 边界、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
