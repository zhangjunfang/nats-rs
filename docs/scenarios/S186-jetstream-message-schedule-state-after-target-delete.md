# S186 JetStream 重复调度状态在目标消息删除后的保留

**范围**：v0.549.0。修复 S183/S184 记录的边界：重复调度（`@every`/cron）的下一次触发时间此前只从最新目标消息的 `Nats-Schedule-Next` 推导；目标消息被 `STREAM.MSG.DELETE` 删除后，候选丢失下一次时间，回退到调度消息时间并以过去到期时间立即补发一次，而上游 `MsgScheduling` 的 per-subject 调度状态独立于目标消息，仍按原定下一次时间触发。S186 在 `JsStream` 增加内存 `schedule_next`，在 `js_store_message` 按上游 `trackMsgSchedule` 更新/清除，触发时优先使用该状态，从而在目标删除后保持原定下一次触发。修复后 `@every 2s` 与 `*/2 * * * * *` 的差分均与参考一致。

- **上游依据**：`memstore.go`/`filestore.go` 的 `trackMsgSchedule(seq, subj, hdr, ts)`：有效调度 `scheduling.add(seq, subj, next)`，其他消息 `removeSubject(subj)`；目标消息的 `Nats-Schedule-Next` 时间戳再 `scheduling.update(scheduler, next)`。`MsgScheduling` 按 subject 保存下一触发时间，独立于目标消息；`stream.deleteMsg` 删除目标消息不会删除调度 subject 的 scheduler 时间。`MsgScheduling.getScheduledMessages` 到期时按调度状态时间再次 `parseMsgSchedule`，`@every` 的下一时间为 `round(ts)+duration`、cron 为 `parseCron(pattern, loc, ts)`；若早于 now 则从 now 重算。内存存储的调度状态仅在进程内，file 存储另有 `sched.db` 持久化。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：`JsStream` 新增 `schedule_next: HashMap<String, time::OffsetDateTime>`（scheduler subject → 下一触发时间），新建/载入流时初始化为空。新增 `js_schedule_initial_next`：存储调度消息时按 `@at` 固定时间、`@every` `round(message time)+duration`、cron `next_after(message time)` 计算首次触发，重复模式若早于 now 则从 `round(now)` 重算。`js_store_message` 在消息成功保留后更新状态：有有效 `Nats-Schedule` 头则写入该 subject 的下一时间；其他消息/无效调度清除该 subject 状态；带非 purge 的 `Nats-Schedule-Next` 时间戳则更新 `Nats-Scheduler` subject 的下一时间；`Nats-Schedule-Next: purge` 则清除 scheduler subject 状态。`js_fire_due_schedules` 对重复调度优先读取 `stream.schedule_next[message.subject]`，仅当缺失时回退到最新目标消息/初始到期；`STREAM.MSG.DELETE` 只删除消息不触碰该映射，因此目标删除后下一次触发时间保留。`@at` 仍使用固定到期并 `purge` 清除调度 subject。
- **结果**：S186A `@every 2s`（seq1 调度、target `s186a.work`、payload `job`、`X-Keep: every`）首次触发目标 seq2（subject `s186a.work`、payload `job`、`X-Keep: every`、`Nats-Scheduler: s186a.jobs`、`Nats-Schedule-Next` 为可解析时间戳）；删除 seq2 后立即检查（300ms 窗口）流仍为 **messages=1 first=1 last=2**（仅调度 seq1），不再立即补发；原定下一次到期后生成目标 seq3（同目标形态），流 **messages=2 first=1 last=3**。S186B `*/2 * * * * *`（target `s186b.work`、`X-Keep: cron`）同样：首目标 seq2 删除后 300ms 内流 **messages=1 first=1 last=2**，下一次 cron 到期生成目标 seq3，最终 **messages=2 first=1 last=3**。

## 1. 业务流程图

```mermaid
flowchart LR
    A["发布 @every/cron 调度 seq1（target s186.work）"] --> B["调度状态记录下一次到期 next=N"]
    B --> C["N 到期：存储目标 seq2；调度状态更新为 next=M"]
    C --> D["客户端 STREAM.MSG.DELETE 删除目标 seq2"]
    D --> E{"调度状态是否保留？"}
    E -- "上游/修复后候选：是" --> F["等待原定 next=M；期间不立即补发"]
    E -- "修复前候选：否" --> G["丢失 M；回退调度消息时间（过去）→ 立即补发一次 seq3"]
    F --> H["M 到期：存储目标 seq3；state messages=2 first=1 last=3"]
    G --> I["错误：300ms 内已出现 seq3，state messages=2 first=1 last=3 提前"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_store_message 存储调度消息"] --> B["js_schedule_initial_next 计算首次到期"]
    B --> C["schedule_next[subject]=initial_due"]
    D["存储目标消息（Nats-Schedule-Next=next 时间戳）"] --> E["schedule_next[Nats-Scheduler]=next"]
    F["保存普通消息/无效调度"] --> G["schedule_next[subject] 清除"]
    H["STREAM.MSG.DELETE 删除目标"] --> I["不修改 schedule_next[scheduler]（保留 next）"]
    J["js_fire_due_schedules 扫描最后一条调度消息"] --> K{"schedule_next[subject] 存在？"}
    K -- "是" --> L["known_due = schedule_next"]
    K -- "否" --> M["回退最新目标 Nats-Schedule-Next 或初始到期"]
    L --> N{"due <= now？"}
    M --> N
    N -- "否" --> O["等待，不补发"]
    N -- "是" --> P["计算 next_after(due)；目标写入 Nats-Schedule-Next=时间戳；更新 schedule_next"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["S186A：seq1 调度 @every 2s（target s186a.work、payload job、X-Keep every）"] --> B["首次目标 seq2：subject s186a.work、payload job、X-Keep every、Nats-Scheduler s186a.jobs、Next=timestamp；state messages=2 first=1 last=2"]
    B --> C["STREAM.MSG.DELETE seq2 成功"]
    C --> D["300ms 后：messages=1 first=1 last=2（仅 seq1）；修复前候选在此立即变成 messages=2 last=3"]
    D --> E["原定下一次到期：目标 seq3（同形态）；最终 messages=2 first=1 last=3"]
    F["S186B：seq1 调度 */2 * * * * *（target s186b.work、payload job、X-Keep cron）"] --> G["首次目标 seq2；删除后 300ms messages=1 first=1 last=2"]
    G --> H["下一 cron 到期：目标 seq3；最终 messages=2 first=1 last=3"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant S as stream/memStore
    participant T as MsgScheduling
    C->>N: PUB s186a.jobs（@every 2s、target s186a.work）
    N->>S: StoreMsg seq1
    S->>T: scheduling.add(seq1, s186a.jobs, next1)
    T->>S: next1 到期 StoreMsg 目标 seq2；trackMsgSchedule 更新 scheduler next2
    C->>N: DELETE seq2（STREAM.MSG.DELETE.S186A）
    N->>S: RemoveMsg seq2
    N-->>C: delete response；S 仍为 messages=1 first=1 last=2
    Note over S,T: target 删除不删除 scheduler next2
    T->>S: next2 到期 StoreMsg 目标 seq3；scheduler 更新 next3
    S->>S: messages=2 first=1 last=3
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant M as js_store_message
    participant S as JsStream.schedule_next
    participant F as js_fire_due_schedules
    C->>M: 存储调度 seq1（@every/cron）
    M->>S: js_schedule_initial_next → schedule_next[subject]=next1
    F->>S: tick 读取 next1；到期触发目标 seq2
    M->>M: 存储目标 seq2（Nats-Schedule-Next=next2）
    M->>S: schedule_next[scheduler]=next2
    C->>M: STREAM.MSG.DELETE seq2
    M-->>S: 不修改 schedule_next[scheduler]（next2 保留）
    F->>F: 300ms 内 tick：due=next2 > now → 等待（不补发）
    F->>M: next2 到期存储目标 seq3；M 更新 schedule_next=next3
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| 调度状态存储 | `MsgScheduling` 按 subject 保存下一时间；有效调度 `scheduling.add(seq, subj,next)` | `JsStream.schedule_next: HashMap<subject, OffsetDateTime>`；调度消息存储时 `js_schedule_initial_next` |
| 后续触发时间更新 | 目标 `Nats-Schedule-Next` 时间戳 → `scheduling.update(scheduler,next)` | `js_store_message` 解析非 purge 时间戳并写 `schedule_next[Nats-Scheduler]` |
| 普通消息取消 | 非调度消息 `removeSubject(subj)` | 非有效调度消息从 `schedule_next.remove(subject)` |
| 一次性清除 | `@at` 目标 `Nats-Schedule-Next: purge` 后调度 subject 被清除 | `js_store_message` 对 purge 分支移除消息并清除 scheduler 状态 |
| 目标删除 | `stream.deleteMsg` 只删消息，不删 scheduler 时间 | `STREAM.MSG.DELETE` 不修改 `schedule_next`；下一次 tick 使用保留的 next |
| 到期计算 | `parseMsgSchedule` 从调度状态时间计算下一次；早于 now 则从 now 重算 | 优先 `schedule_next`；否则最新目标/初始到期；`next_after` 与 now 跳时同前 |
| 持久化 | memory 进程内；file `sched.db` | **仅内存 `schedule_next`**，未写入自定义 file snapshot（file/重启边界） |

## 7. 验证

官方 async-nats 0.53.0（1 个 normalized event，memory stream，raw CREATE，request 发布，typed `get_raw_message`，STREAM.INFO 轮询，raw `STREAM.MSG.DELETE`）：

- **S186A（`@every 2s` 目标删除）**：CREATE `S186A` subjects `s186a.>`、memory、`allow_msg_schedules=true`；发布 `s186a.jobs`（`@every 2s`、target `s186a.work`、`X-Keep: every`、payload `job`）→ seq1；等待首次目标（last_seq≥2 且 messages=2）后读取 seq2：subject `s186a.work`、payload `job`、`X-Keep: every`、`Nats-Scheduler: s186a.jobs`、`Nats-Schedule-Next` 为可解析 RFC3339 时间戳、无调度头/rollup/TTL。删除 seq2 后 300ms：STREAM.INFO **messages=1 first=1 last=2**；继续等待原定下一次到期（last_seq≥3 且 messages=2）后读取 seq3（同目标形态、Next 为时间戳）；最终 STREAM.INFO **messages=2 first=1 last=3**。
- **S186B（`*/2 * * * * *` 目标删除）**：CREATE `S186B`、allow true；发布 `s186b.jobs`（`*/2 * * * * *`、target `s186b.work`、`X-Keep: cron`、payload `job`）→ seq1；首次目标 seq2（同目标形态）后删除；300ms 后 STREAM.INFO **messages=1 first=1 last=2**；下一 cron 到期生成目标 seq3，最终 **messages=2 first=1 last=3**。
- **敏感性验证**：临时让到达计算忽略 `schedule_next`（仅用于验证测试有效性）后运行 S186，立即出现 `a_after_delete` 与 `b_after_delete` 差异（候选在 300ms 内提前补发）；恢复映射优先后差分通过。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部比较字段一致。
- **托管CI核验**：v0.549.0 原生 Windows `main` run 53022564751、标签 `v0.549.0` run 53022573571 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S186 及全部 595 项测试。

## 8. 边界

- 仅验证单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed `get_raw_message`、STREAM.INFO 轮询与 raw `STREAM.MSG.DELETE`；仅 `@every 2s` 与 `*/2 * * * * *`，单流单调度；未组合消费者、source、TTL、rollup、limits。
- 未验证：目标被 TTL/PURGE/limits/rollup 删除（映射会保留，但未逐项差分）、调度消息本身删除、多个重复调度并发/交错、错过多个周期/长暂停、时钟跳变、DST/非 UTC、半秒/边界取整、极大 duration/溢出、`STREAM.UPDATE` 切换调度配置、file 存储/重启/`sched.db` 持久化。
- `schedule_next` 仅内存，不写入自定义 file snapshot；内存调度状态随进程消失（上游 memory 同样仅在进程内，但 file 的 `sched.db` 会恢复）。file 存储重启后候选回退最新目标/初始时间，可能与上游 `sched.db` 不同，属于明确边界。
- 普通消息取消后若该消息随后被删除，候选回退初始到期可能恢复触发（映射已被清除但回退路径存在）；上游 `removeSubject` 不恢复，此边界未在本轮修复。
- 其余 S185–S143 调度与 JetStream 边界、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
