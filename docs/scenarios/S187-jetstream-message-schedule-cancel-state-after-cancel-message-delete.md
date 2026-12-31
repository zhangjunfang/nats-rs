# S187 JetStream 调度取消状态在取消消息删除后的保留

**范围**：v0.550.0。修复 S186 记录的边界：普通消息发布到调度 subject 会取消调度，但候选此前仅从 `schedule_next` 删除该 subject；若随后用 `STREAM.MSG.DELETE` 删除这条取消消息，旧调度消息重新成为该 subject 的最后一条消息，扫描回退到最新目标/初始到期并把已取消调度复活。上游 `trackMsgSchedule` 对任何非调度消息调用 `MsgScheduling.removeSubject(subj)`，调度状态被永久移除，删除取消消息不会恢复它。S187 将 `schedule_next` 的值改为显式状态 `Active(time) | Removed`，普通消息写入 `Removed`，扫描遇到显式移除直接跳过；新的有效调度或目标的 `Nats-Schedule-Next` 会重新写入 `Active`，保持可重新激活语义。

- **上游依据**：`memstore.go`/`filestore.go` 的 `trackMsgSchedule` 对有效 `Nats-Schedule` 调用 `scheduling.add(seq, subj, next)`，其他消息（包括 `@every`/cron 产生的目标）调用 `scheduling.removeSubject(subj)`；非 purge 的 `Nats-Schedule-Next` 时间戳调用 `scheduling.update(scheduler, next)`。`MsgScheduling.removeSubject` 删除 `schedules[subj]`、`seqToSubj[seq]` 与 `inflight[subj]`；`getScheduledMessages` 在到期时按 `loadLast(subj)` 确认调度消息仍是该 subject 的最后消息，否则移除调度。因此“普通消息取消 + 取消消息删除”后调度保持取消，不会因旧调度消息重新成为最后一条而恢复。新调度消息调用 `add`，重新建立该 subject 的活动调度。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：`JsStream.schedule_next: HashMap<String, JsScheduleState>`，其中 `JsScheduleState` 为 `Active(time::OffsetDateTime)` 或 `Removed`。`js_store_message` 在消息成功保留后：有效调度头写入 `Active(next)`；普通消息或无效调度写入 `Removed`；目标消息的可解析 `Nats-Schedule-Next` 时间戳对 `Nats-Scheduler` 写入 `Active(next)`；目标 purge 对 scheduler 写入 `Removed`。`STREAM.MSG.DELETE` 不修改映射。`js_fire_due_schedules` 对每个最后一条调度消息查询映射：`Active` 使用保存的到期时间；`Removed` 直接跳过；只有映射缺失（载入既有流时的回退）才使用最新目标/初始到期。新的有效调度会把 `Removed` 覆盖为 `Active`。
- **结果**：S187A `@every 2s`（seq1 调度、target `s187a.work`、payload `job`、`X-Keep: every`）首次触发目标 seq2；向 `s187a.jobs` 发布普通消息 seq3（subject `s187a.jobs`、payload `cancel`、无调度/目标/scheduler 头）；等待 2500ms 后流为 **messages=2 first=1 last=3**；删除 seq3 后再等待 2500ms，流仍为 **messages=2 first=1 last=3**，seq1 调度消息仍在但不再触发。随后在同一 subject 发布新调度 seq4（`@every 2s`、target `s187a.work`、`X-Keep: renewed`），新调度首次触发目标 seq5，最终流为 **messages=4 first=1 last=5**。S187B `*/2 * * * * *`（target `s187b.work`、`X-Keep: cron`）同样在普通取消消息 seq3 删除后两次检查均为 **messages=2 first=1 last=3**。

## 1. 业务流程图

```mermaid
flowchart LR
    A["发布 @every/cron 调度 seq1（target s187.work）"] --> B["首次到期：存储目标 seq2；调度状态记录 next"]
    B --> C["向调度 subject 发布普通消息 seq3（payload cancel）"]
    C --> D["上游 removeSubject / 候选写入 Removed：取消调度"]
    D --> E["STREAM.MSG.DELETE 删除取消消息 seq3"]
    E --> F{"删除后是否恢复调度？"}
    F -- "上游/修复后候选：否" --> G["等待 2500ms：不产生目标；state 保持 messages=2 first=1 last=3"]
    F -- "修复前候选：是" --> H["旧调度重新成为最后消息，回退到期并立即补发目标"]
    G --> I["同一 subject 发布新调度 seq4"]
    I --> J["新调度生效：目标 seq5；state messages=4 first=1 last=5"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_store_message 存储有效 Nats-Schedule"] --> B["schedule_next[subject] = Active(next)"]
    C["存储普通消息/无效调度"] --> D["schedule_next[subject] = Removed"]
    E["存储目标 Nats-Schedule-Next=时间戳"] --> F["schedule_next[Nats-Scheduler] = Active(next)"]
    G["存储目标 Nats-Schedule-Next=purge"] --> H["schedule_next[Nats-Scheduler] = Removed"]
    I["STREAM.MSG.DELETE 删除任何消息"] --> J["不修改 schedule_next"]
    K["js_fire_due_schedules 遍历最后一条调度消息"] --> L{"schedule_next[subject]"}
    L -- "Active(next)" --> M["known_due = next"]
    L -- "Removed" --> N["跳过：调度已被普通消息取消"]
    L -- "缺失" --> O["回退最新目标时间戳或初始到期"]
    M --> P{"due <= now？"}
    O --> P
    P -- "否" --> Q["等待"]
    P -- "是" --> R["存储目标；按 next_after 更新调度状态"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["S187A：seq1 调度 @every 2s（target s187a.work、payload job、X-Keep every）"] --> B["首次目标 seq2：subject s187a.work、payload job、Nats-Scheduler s187a.jobs、Next=timestamp；state messages=2 first=1 last=2"]
    B --> C["普通取消 seq3：subject s187a.jobs、payload cancel、无调度头；state messages=3 first=1 last=3"]
    C --> D["等待 2500ms：state messages=2 first=1 last=3（seq1 调度 + seq2 目标），无新目标"]
    D --> E["STREAM.MSG.DELETE seq3 成功"]
    E --> F["等待 2500ms：state 仍为 messages=2 first=1 last=3；seq1 调度仍存在"]
    F --> G["新调度 seq4（@every 2s、X-Keep renewed）→ 新目标 seq5；state messages=4 first=1 last=5"]
    H["S187B：seq1 调度 */2 * * * * *（target s187b.work、X-Keep cron）"] --> I["首次目标 seq2；普通取消 seq3；等待 2500ms messages=2 first=1 last=3"]
    I --> J["删除 seq3；再等待 2500ms 仍为 messages=2 first=1 last=3"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant S as memStore
    participant T as MsgScheduling
    C->>N: PUB s187a.jobs（@every 2s、target s187a.work）seq1
    N->>S: StoreMsg seq1；trackMsgSchedule 有效调度
    S->>T: add(seq1, s187a.jobs, next1)
    T->>S: next1 到期 StoreMsg 目标 seq2；trackMsgSchedule 更新 scheduler next2
    C->>N: PUB s187a.jobs payload cancel（无 Nats-Schedule）seq3
    N->>S: StoreMsg seq3；trackMsgSchedule 非调度
    S->>T: removeSubject(s187a.jobs)
    C->>N: STREAM.MSG.DELETE.S187A seq3
    N->>S: RemoveMsg seq3；不恢复已移除调度
    Note over S,T: 旧调度 seq1 虽重新成为最后消息，但 T 中无对应调度项
    C->>N: PUB s187a.jobs（@every 2s、X-Keep renewed）seq4
    N->>S: StoreMsg seq4；trackMsgSchedule 有效调度
    S->>T: add(seq4, s187a.jobs, new_next)
    T->>S: new_next 到期 StoreMsg 目标 seq5
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant M as js_store_message
    participant S as JsStream.schedule_next
    participant F as js_fire_due_schedules
    C->>M: 存储调度 seq1（@every/cron）
    M->>S: Active(next1) 写入 schedule_next[subject]
    F->>S: tick 读取 Active(next1)；到期存储目标 seq2
    M->>S: 目标 Next=next2 → Active(next2)[scheduler]
    C->>M: 存储普通取消 seq3（无调度头）
    M->>S: schedule_next[subject] = Removed
    C->>M: STREAM.MSG.DELETE seq3
    M-->>S: 不修改 schedule_next（Removed 保留）
    F->>F: tick 扫描：Removed → 跳过，不补发
    C->>M: 存储新调度 seq4（有效 Nats-Schedule）
    M->>S: Active(next4) 覆盖 Removed
    F->>M: next4 到期存储目标 seq5
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| 调度建立 | `trackMsgSchedule` 有效调度 → `scheduling.add(seq, subj, next)` | 有效 `Nats-Schedule` → `schedule_next[subject] = Active(next)` |
| 普通消息取消 | `trackMsgSchedule` 非调度 → `scheduling.removeSubject(subj)` | 普通/无效调度 → `schedule_next[subject] = Removed` |
| 取消消息删除 | `RemoveMsg` 不恢复 `MsgScheduling.schedules` / `seqToSubj` | `STREAM.MSG.DELETE` 不修改 `schedule_next`；`Removed` 保留 |
| 扫描最后消息 | `getScheduledMessages` 按 THW 调度项；只接受最后一条仍为调度 seq 的 subject | 先检查最后一条调度消息，再查询 `schedule_next`；`Removed` 跳过 |
| 回退边界 | 上游无“从消息回退重建已移除调度”；状态以 `MsgScheduling` 为准 | 仅映射缺失（载入既有流）时回退；显式 `Removed` 不触发 |
| 重新激活 | 新调度 `add` 覆盖旧 map（若存在先移除旧项） | 新有效调度写 `Active(next)`，覆盖 `Removed` |
| 目标后续时间 | 目标 `Nats-Schedule-Next` 时间戳 → `update(scheduler,next)` | 非 purge 时间戳 → `Active(next)[scheduler]` |
| 一次性清除 | `@at` 目标 purge 清除调度 subject | purge → `Removed`（候选） |
| 持久化 | memory 进程内；file `sched.db` | **仅内存 `schedule_next`（含 `Removed`）**，未写入自定义 file snapshot |

## 7. 验证

官方 async-nats 0.53.0（1 个 normalized event，memory stream，raw CREATE，request 发布，typed `get_raw_message`，STREAM.INFO 轮询，raw `STREAM.MSG.DELETE`）：

- **S187A（`@every 2s` 取消后删除取消消息）**：CREATE `S187A` subjects `s187a.>`、memory、`allow_msg_schedules=true`；发布 `s187a.jobs`（`@every 2s`、target `s187a.work`、`X-Keep: every`、payload `job`）→ seq1；等待首次目标（messages=2、last_seq≥2）并读取 seq2（subject `s187a.work`、payload `job`、Nats-Scheduler `s187a.jobs`、Next 为可解析时间戳）。发布普通消息到 `s187a.jobs`（payload `cancel`、无头）→ seq3，读取 seq3 确认 subject `s187a.jobs`、payload `cancel`、无 Nats-Schedule/Target/Scheduler/Rollup/TTL。等待 2500ms：STREAM.INFO **messages=2 first=1 last=3**（seq1 调度 + seq2 目标，无新目标）。`STREAM.MSG.DELETE` seq3 成功；再等待 2500ms：STREAM.INFO 仍为 **messages=2 first=1 last=3**；读取 seq1 仍为调度消息（subject `s187a.jobs`、payload `job`、Nats-Schedule `@every 2s`、target `s187a.work`、X-Keep `every`）。随后发布新调度 seq4（`@every 2s`、target `s187a.work`、X-Keep `renewed`、payload `renew`），等待新目标（messages=4、last_seq≥5）并读取 seq5（目标形态、Next 为时间戳）；最终 STREAM.INFO **messages=4 first=1 last=5**。
- **S187B（`*/2 * * * * *` 取消后删除取消消息）**：CREATE `S187B` subjects `s187b.>`、memory、allow true；发布 `s187b.jobs`（`*/2 * * * * *`、target `s187b.work`、`X-Keep: cron`、payload `job`）→ seq1；首次目标 seq2（目标形态）后发布普通消息到 `s187b.jobs`（payload `cancel`、无头）→ seq3，读取 seq3 确认普通消息形态；等待 2500ms：STREAM.INFO **messages=2 first=1 last=3**；删除 seq3 后再等待 2500ms：STREAM.INFO 仍为 **messages=2 first=1 last=3**。
- **敏感性验证**：临时把普通消息分支恢复为 `schedule_next.remove(subject)`（仅用于验证测试有效性）后运行 S187，立即出现 `a_after_delete`、`b_after_delete` 差异（候选在取消消息删除后恢复触发），并连带出现 `a_pub_again`、`a_reactivated_target` 序号差异；恢复 `Removed` 状态后差分通过。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部比较字段一致。
- **托管CI核验**：v0.550.0 原生 Windows `main` run 53028286796、标签 `v0.550.0` run 53028293892 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S187 及全部 596 项测试。

## 8. 边界

- 仅验证单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed `get_raw_message`、STREAM.INFO 轮询与 raw `STREAM.MSG.DELETE`；仅 `@every 2s` 与 `*/2 * * * * *`，单流单调度；未组合消费者、source、TTL、rollup、limits。
- 未验证：首次触发前的普通取消、取消消息与新调度并发/交错、取消消息被 rollup/TTL/PURGE/limits 删除、调度消息本身删除、多个重复调度、错过多个周期/长暂停、时钟跳变、DST/非 UTC、半秒/边界取整、极大 duration/溢出、`STREAM.UPDATE` 切换调度配置、file 存储/重启/`sched.db`。
- `schedule_next` 仅内存且未写入自定义 file snapshot；`Active`/`Removed` 状态在重启后丢失，file 重启可能回退到旧目标/初始到期并触发已被取消的调度，属于明确边界；上游 memory 同样仅在进程内，但 file 的 `sched.db` 会恢复调度状态。
- `Removed` 状态按 subject 保留到被新状态覆盖或进程结束；未实现上游 `seqToSubj`/THW/`inflight` 的完整时间轮结构，候选仍以 10ms 全流扫描实现。
- 其余 S186–S143 调度与 JetStream 边界、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
