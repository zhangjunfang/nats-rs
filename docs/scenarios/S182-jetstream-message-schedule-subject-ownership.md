# S182 JetStream 消息调度 Subject 最后一条消息所有权

**范围**：v0.545.0。修复 S180/S181 扫描式调度的语义缺口：上游按 subject 跟踪调度，只有该 subject 的**最后一条消息**可以持有调度；其后若存入普通消息，`trackMsgSchedule` 调用 `removeSubject` 取消调度，若存入新的调度则替换旧调度。候选此前扫描流内所有消息，会错误触发已被同 subject 普通消息覆盖的旧调度。S182 在 `js_fire_due_schedules` 扫描时加入最后一条消息校验，并差分验证同 subject 取消、同 subject 替换与不同 subject 不取消。

- **上游依据**：`memstore.go`/`filestore.go` 的 `trackMsgSchedule(seq, subj, hdr, ts)` 对每条存储消息：若 `nextMessageSchedule(hdr, ts)` 成功且非零则 `fs.scheduling.add(seq, copyString(subj), schedule.UnixNano())`，否则 `fs.scheduling.removeSubject(subj)`；注释明确“Any other message replaces the schedule, also one a schedule produced”。`scheduler.go` `MsgScheduling.getScheduledMessages` 遍历到期项：按 `ms.seqToSubj[seq]` 找 subject，若 `sm.seq != seq` 则 `sm = nil`，即该 subject 最后一条消息已不是原调度消息时不触发；`sm == nil` 时 `ms.remove(seq)`。因此同 subject 的普通消息/新调度会取消旧调度，而其他 subject 的消息不影响该 subject 的调度。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：`js_fire_due_schedules` 在扫描每条消息时，先在同流 `stream.messages.values().rfind(|other| other.subject == message.subject)` 取该 subject 的最后一条消息；若其 `seq` 不等于当前消息 `seq` 则跳过。该检查位于 `Nats-Schedule`/`@at` 解析之前，确保被覆盖的旧调度不会进入 due 列表；当前 subject 最后一条仍是调度时继续现有 S181 source/TTL/rollup 触发流程。该逻辑镜像上游 `loadLast(subj)` + `sm.seq != seq`。
- **结果**：S182A 发布调度 seq1（@at T+2s、target `s182a.work`）后，再向同 subject `s182a.jobs` 发布普通消息 seq2；T+2s 之后无目标消息，流保持 `messages=2 first=1 last=2`，seq1 调度消息仍存、seq2 为普通消息（修复前候选会触发目标并清除 seq1/seq2）。S182B 发布调度 seq1（@at T+2s）后再发布同 subject 新调度 seq2（@at T+1h），auto rollup 删除 seq1，流 `messages=1 first=2 last=2`，无目标消息。S182C 发布调度 seq1 后再向不同 subject `s182c.other` 发布普通消息 seq2，调度按 T+2s 正常触发：目标 seq3 subject `s182c.work`、payload `still-scheduled`、`Nats-Scheduler: s182c.jobs`、`Nats-Schedule-Next: purge`，调度 seq1 被清除、seq2 保留，流 `messages=2 first=2 last=3`。

## 1. 业务流程图

```mermaid
flowchart LR
    A["发布调度消息 seq1（@at T+2s，subject J）"] --> B["J 的最后一条消息是调度 seq1"]
    B --> C{"之后向 J 发布什么？"}
    C -- "普通消息 seq2" --> D["J 最后一条变为普通消息；trackMsgSchedule(removeSubject) 取消调度"]
    C -- "新调度 seq2" --> E["J 最后一条变为新调度；auto rollup 删除 seq1；调度替换"]
    C -- "其他 subject 发布" --> F["J 最后一条仍是 seq1；调度不受影响"]
    D --> G["T+2s 到期：getScheduledMessages 的 loadLast(J).seq 与 seq1 不同 → 不再触发"]
    E --> H["seq1 已删除且过期时间已过 → 无目标；新调度等待 T+1h"]
    F --> I["T+2s 到期：最后一条仍是 seq1 → 触发目标并清除 J 上调度"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_fire_due_schedules 扫描流内 messages"] --> B["对该消息 subject 执行 rfind(subject == message.subject)"]
    B --> C{"最后一条消息 seq == 当前消息 seq？"}
    C -- "否" --> D["跳过：旧调度已被覆盖或取消"]
    C -- "是" --> E["读取 Nats-Schedule / @at / target / source / TTL / rollup"]
    E --> F{"到期且 target 非空？"}
    F -- "否" --> G["跳过"]
    F -- "是" --> H["构建目标内容与目标头（S181）"]
    H --> I["js_store_message(target)"]
    I --> J["Nats-Schedule-Next: purge → 清除调度 subject、重算首尾、js_purge_stream_consumers"]
    J --> K["js_push_new_messages"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["S182A：seq1 调度 s182a.jobs（@at T+2s、target s182a.work、payload scheduled）"] --> B["seq2 普通消息 s182a.jobs（payload plain-later）"]
    B --> C["到期后无目标；S182A messages=2 first=1 last=2；seq1 保留调度头/Nats-Rollup sub，seq2 为普通消息"]
    D["S182B：seq1 调度 @at T+2s"] --> E["seq2 新调度 s182b.jobs（@at T+1h、target s182b.work、payload new-schedule）"]
    E --> F["auto rollup 删除 seq1；到期后无目标；S182B messages=1 first=2 last=2；seq2 为新调度"]
    G["S182C：seq1 调度 s182c.jobs"] --> H["seq2 普通消息 s182c.other（不同 subject）"]
    H --> I["T+2s 触发目标 seq3：subject s182c.work、payload still-scheduled、Nats-Scheduler s182c.jobs、Nats-Schedule-Next purge"]
    I --> J["清除 seq1；S182C messages=2 first=2 last=3（seq2 other、seq3 target）"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant S as stream/memStore
    participant T as MsgScheduling
    C->>N: PUB J（@at T+2s、target W）
    N->>S: StoreMsg seq1
    S->>T: trackMsgSchedule(seq1, J, hdr) → nextMessageSchedule 非零 → add(seq1, J, T+2s)
    C->>N: PUB J（普通消息，无 Nats-Schedule）
    N->>S: StoreMsg seq2
    S->>T: trackMsgSchedule(seq2, J, hdr) → removeSubject(J)
    T->>S: 到期 getScheduledMessages 轮（若仍登记）：loadLast(J) → seq2，sm.seq != seq1 → sm=nil，不触发
    S->>S: 流保持 messages=2 first=1 last=2；无目标、无清除
    Note over C,T: 若 seq2 是新的未来调度，则 add(seq2, J, T+1h) 替换并 rollup 删除 seq1
    Note over C,T: 若 seq2 位于其他 subject，J 的调度不变，到期仍触发
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant M as js_store_message
    participant B as 10ms 后台 tick
    participant F as js_fire_due_schedules
    C->>M: PUB s182a.jobs（@at T+2s、target s182a.work）
    M->>M: 存储 seq1（自动 Nats-Rollup: sub）
    C->>M: PUB s182a.jobs（普通消息 plain-later）
    M->>M: 存储 seq2；同 subject 旧 rollup 规则不作用于普通消息
    B->>F: tick 扫描 S182A
    F->>F: 对 seq1：rfind(subject == s182a.jobs) → seq2；last.seq != message.seq → 跳过
    F->>F: 对 seq2：无 Nats-Schedule → 跳过
    F-->>B: 不触发目标，S182A 保持 messages=2 first=1 last=2
    Note over B,F: S182C 的 rfind 返回 seq1 → 正常触发目标 seq3 并清除 seq1
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| 调度归属 | `trackMsgSchedule` 以 subject 为键：有效调度 `add(seq, subj, ts)`，其他消息 `removeSubject(subj)` | 每 tick 扫描流消息，通过该 subject 的最后一条消息判断归属 |
| 到期校验 | `getScheduledMessages` 对到期项 `loadLast(subj)`；`sm != nil && sm.seq != seq` 则 `sm = nil` 不触发 | `rfind(subject == message.subject)`；最后一条 `seq != message.seq` 则跳过 |
| 同 subject 普通消息 | 后者替换调度并取消旧到期项 | 最后一条 seq 为普通消息，当前调度 seq 被跳过 |
| 同 subject 新调度 | 有效调度 `add` 替换旧调度；auto rollup sub 删除旧调度消息 | auto rollup sub 删除旧消息，新调度为最后一条；扫描只看到新调度 |
| 不同 subject 消息 | 不影响该 subject 的调度 | `rfind` 仅匹配同 subject；其他 subject 消息不影响 |
| 调度清除 | 触发后目标存储 → `processJetStreamMsgWithRollup` 对 `Nats-Scheduler` subject `purgeLocked` | `js_store_message` 的 `Nats-Schedule-Next: purge` 分支清除调度 subject 并 `js_purge_stream_consumers` |
| 触发机制 | `MsgScheduling` 时间轮与 `seqToSubj` 状态 | 10ms tick 全流扫描 + last-message 校验（性能/延迟特征不同） |

## 7. 验证

官方 async-nats 0.53.0（1 个 normalized event，memory stream，raw STREAM.CREATE，request 发布，typed `get_raw_message`，STREAM.INFO 轮询）：

- **A（S182A，同 subject 普通消息取消调度）**：CREATE `S182A` subjects `s182a.>`、memory、`allow_msg_schedules=true`；发布 `s182a.jobs` 调度（`@at T+2s`、target `s182a.work`、payload `scheduled`）→ seq1；向同 subject 发布普通消息 payload `plain-later` → seq2。另一场景 `S182C` 在 T+2s 正常触发后（确认已过到期时间），`S182A` 仍无目标：STREAM.INFO **messages=2 first=1 last=2**；seq1 仍为调度消息（`Nats-Schedule` 为 `@at` 开头、target `s182a.work`、自动 `Nats-Rollup: sub`、payload `scheduled`），seq2 为普通消息（无调度头/rollup、payload `plain-later`）。修复前候选触发目标并清除 seq1/seq2，三条字段均不同。
- **B（S182B，同 subject 新调度替换）**：CREATE `S182B` subjects `s182b.>`、memory、`allow_msg_schedules=true`；发布调度 seq1（`@at T+2s`、target `s182b.work`、payload `old-schedule`），再发布同 subject 新调度 seq2（`@at T+1h`、target `s182b.work`、payload `new-schedule`）；auto rollup 删除 seq1。到期时间过去后 STREAM.INFO **messages=1 first=2 last=2**；seq2 为新调度（`Nats-Schedule` 为 `@at` 开头、target `s182b.work`、`Nats-Rollup: sub`、payload `new-schedule`），无目标消息。
- **C（S182C，不同 subject 不取消并正常触发）**：CREATE `S182C` subjects `s182c.>`、memory、`allow_msg_schedules=true`；发布 `s182c.jobs` 调度（`@at T+2s`、target `s182c.work`、payload `still-scheduled`）→ seq1，再向 `s182c.other` 发布普通消息 seq2（payload `other`）。到期后 STREAM.INFO **messages=2 first=2 last=3**；目标 seq3 subject `s182c.work`、payload `still-scheduled`、`Nats-Scheduler: s182c.jobs`、`Nats-Schedule-Next: purge`；调度 seq1 被清除，`s182c.other` seq2 保留。
- **1 个 normalized event** 与官方 nats-server v2.15.4 完全一致；修复前仅 A 的 `a_state`/`a_stored_schedule`/`a_stored_plain` 不同，B/C 已一致。
- **托管CI核验**：v0.545.1 原生 Windows `main` run 52996707656、标签 `v0.545.1` run 52996715461 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S113 及全部 590 项测试。v0.545.0 标签 run 52990678883 attempt 1/2 在既有 S113 `direct_get_multi_last` 的 2s 等待超时处失败（S182 测试两次通过），v0.545.1 仅扩大 S113 单帧等待窗口后转绿。

## 8. 边界

- 仅验证单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request 发布、typed `get_raw_message`、STREAM.INFO 轮询；S182 未创建消费者；仅一次性 `@at <RFC3339>`、UTC。
- S182 验证了同 subject 普通消息取消、同 subject 未来调度替换、不同 subject 不取消与正常触发；未验证同 subject 消息在到期同一 tick 内到达的竞态、普通消息经 sourced/republish/内部路径写入同 subject、调度 subject 被 STREAM.PURGE/DELETE/limits/rollup 移除后的状态、源消息在调度到期前被删除/覆盖、多个调度并发、@every/cron 重复调度的 subject 归属与重新登记、file 存储/重启恢复、时间轮持久化。
- 候选仍以 10ms tick 全流扫描替代上游时间轮，并在每条候选消息上执行 `rfind`；正确性按上述场景验证，性能/延迟特征不同。
- 未覆盖 S181–S143 其余调度与消费者边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
