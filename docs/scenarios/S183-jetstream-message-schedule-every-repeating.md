# S183 JetStream 消息调度 @every 重复触发

**范围**：v0.546.0。在 S180–S182 的一次性 `@at` 调度基础上，新增 `@every <Go duration>` 重复调度子集：间隔至少 1 秒、不接受时区头；首次到期时间按上游 `round(schedule message time) + duration` 计算，触发后目标消息的 `Nats-Schedule-Next` 写入下一次 RFC3339 时间戳（非 `purge`），保留调度消息并继续触发；后续到期从最新目标消息的 `Nats-Schedule-Next` 推导，若下一次时间已早于当前时间则按上游跳到 `round(now) + duration`。cron、非 UTC 时区与外部时间轮仍未实现。

- **上游依据**：`server/scheduler.go` `parseMsgSchedule` 对 `@every `：`strings.HasPrefix` 后若 `loc != nil` 返回无效；`time.ParseDuration(pattern[7:])` 失败或 `dur.Seconds() < 1` 返回无效；`next := time.Unix(0, ts).UTC().Round(time.Second).Add(dur)`，若 `next.Before(now)` 则 `next = now.Round(time.Second).Add(dur)`，返回 `repeat=true`。`MsgScheduling.getScheduledMessages` 到期时以调度状态中的时间 `ts` 再次调用 `parseMsgSchedule`，若 `!repeat` 追加 `Nats-Schedule-Next: purge`，否则追加 `next.Format(time.RFC3339Nano)`；目标消息存储后 `trackMsgSchedule` 发现 `Nats-Schedule-Next` 非空且非 `purge`，解析为时间并 `fs.scheduling.update(scheduler, next.UnixNano())`，调度消息本身保留。`checkMsgHeaders` 对无效 `@every` 模式返回 `JSMessageSchedulesPatternInvalidError`（400/10189），对禁用调度的有效模式返回 `JSMessageSchedulesDisabledError`（400/10188）。
- **候选实现**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：新增 `JsSchedulePattern { At(OffsetDateTime), Every(i64) }` 与 `js_parse_schedule_pattern`，接受 `@at <RFC3339>` 与 `@every <duration>`；`@every` 使用已有 `js_parse_go_duration`（Go `time.ParseDuration` 语义），要求 `>= 1s` 且无时区头，失败返回 `Err(())`，发布校验沿用 10189/10188 分支。新增 `js_schedule_round_second` 复刻 Go `Round(time.Second)`。`js_fire_due_schedules` 在每个流内先扫描消息构建 `latest_repeat_next: HashMap<scheduler_subject, (seq, OffsetDateTime)>`（来自带 `Nats-Scheduler` 与可解析 `Nats-Schedule-Next` 时间戳的消息）；对 subject 最后一条调度消息解析 `@every`：初次到期为 `round(message.time)+duration`；若存在 `seq > schedule.seq` 的最新重复目标则以其 `Nats-Schedule-Next` 作为当前到期；只有 `due <= now` 才触发；下一次触发为 `round(due)+duration`，若早于 `now` 则改用 `round(now)+duration`。目标头 `Nats-Schedule-Next` 写入该时间戳（`@at` 仍写 `purge`），其余 source/TTL/rollup/头剥离逻辑不变；`js_store_message` 对非 `purge` 的时间戳不执行调度清除，因此调度消息保留。
- **结果**：S183A 发布 `@every 2s` 调度（seq1，target `s183a.work`、payload `tick`、`X-Keep: repeat`）后连续触发两次：目标 seq2 与 seq3 均为 subject `s183a.work`、payload `tick`、`X-Keep: repeat`、`Nats-Scheduler: s183a.jobs`、`Nats-Schedule-Next` 为可解析 RFC3339 时间戳、无 `Nats-Schedule`/`Nats-Rollup`/`Nats-TTL`；调度 seq1 保留（`Nats-Schedule` 为 `@every` 开头、target `s183a.work`、`Nats-Rollup: sub`、payload `tick`、`X-Keep: repeat`），流最终 `messages=3 first=1 last=3`。S183B `@every 500ms`、S183C `@every 0s`、S183D `@every 2s` + `Nats-Schedule-Time-Zone: UTC` 均返回 `400/10189 message schedules pattern is invalid` 且 messages=0；S183E 未启用 `allow_msg_schedules` + `@every 2s` 返回 `400/10188 message schedules is disabled` 且 messages=0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["发布带 @every 2s 的调度消息（seq1）"] --> B["允许调度且无时区头：存储调度；自动补 Nats-Rollup: sub"]
    B --> C["初次到期 = round(调度消息时间) + 2s"]
    C --> D["到期：生成目标（Nats-Scheduler=调度 subject；Nats-Schedule-Next=下一次 RFC3339 时间戳）"]
    D --> E["存储目标 seq2；不执行调度清除（Next 非 purge）；调度消息 seq1 保留"]
    E --> F["下一次到期从目标 seq2 的 Nats-Schedule-Next 读取"]
    F --> G["再次到期：存储目标 seq3；Nats-Schedule-Next 再次写入下一时间戳"]
    H["@every 500ms / 0s"] --> I["400/10189 message schedules pattern is invalid；不入流"]
    J["@every 2s + Time-Zone: UTC"] --> I
    K["未启用 allow_msg_schedules + @every 2s"] --> L["400/10188 message schedules is disabled；不入流"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_fire_due_schedules 扫描流"] --> B["构建 latest_repeat_next：带 Nats-Scheduler + 可解析 Nats-Schedule-Next 时间戳的消息 → (seq, next)"]
    B --> C["对 subject 最后一条调度消息：js_parse_schedule_pattern"]
    C --> D{"@every 的 duration >= 1s？"}
    D -- "否/时区头存在" --> E["发布期 10189 或 10188（禁用时）；不触发"]
    D -- "是" --> F["initial_due = round(message.time) + duration"]
    F --> G{"latest_repeat_next 有 seq > schedule.seq 的条目？"}
    G -- "是" --> H["due = 目标 Nats-Schedule-Next"]
    G -- "否" --> I["due = initial_due"]
    H --> J{"due <= now？"}
    I --> J
    J -- "否" --> K["跳过，等待后续 tick"]
    J -- "是" --> L["next = round(due) + duration；若 next < now 则 next = round(now) + duration"]
    L --> M["目标头：Nats-Scheduler=调度 subject；Nats-Schedule-Next=next RFC3339 时间戳"]
    M --> N["js_store_message(target)：无 purge 分支，调度消息保留"]
    N --> O["js_push_new_messages；下一 tick 读取新目标的下一次时间"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["S183A：seq1 调度 s183a.jobs（@every 2s、target s183a.work、payload tick、X-Keep repeat）"] --> B["首次目标 seq2：s183a.work、payload tick、X-Keep repeat、Nats-Scheduler s183a.jobs、Nats-Schedule-Next=timestamp"]
    B --> C["第二次目标 seq3：s183a.work、payload tick、X-Keep repeat、Nats-Scheduler s183a.jobs、Nats-Schedule-Next=timestamp"]
    C --> D["S183A messages=3 first=1 last=3；seq1 调度仍保留 @every 头/Nats-Rollup sub"]
    E["S183B @every 500ms / S183C @every 0s / S183D @every 2s + UTC 时区"] --> F["400/10189 message schedules pattern is invalid；messages=0"]
    G["S183E allow_msg_schedules=false + @every 2s"] --> H["400/10188 message schedules is disabled；messages=0"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant S as stream/memStore
    participant T as MsgScheduling
    C->>N: PUB s183a.jobs（@every 2s、target s183a.work）
    N->>N: checkMsgHeaders：parseMsgSchedule 校验 @every、无时区；自动补 Nats-Rollup: sub
    N->>S: StoreMsg seq1
    S->>T: trackMsgSchedule(seq1, s183a.jobs, hdr) → nextMessageSchedule = round(ts)+2s → add(seq1, subject, due)
    T->>S: 到期 getScheduledMessages：loadLast 确认最后一条仍是 seq1
    T->>T: parseMsgSchedule(@every 2s, loc=nil, ts=due) → next = round(due)+2s（若早于 now 则 now+2s），repeat=true
    T->>S: 目标 inMsg(subj=s183a.work, Nats-Scheduler=s183a.jobs, Nats-Schedule-Next=next RFC3339Nano)
    S->>S: StoreMsg seq2；trackMsgSchedule 更新 scheduler 下次时间；调度 seq1 保留
    T->>S: 第二次到期 → 生成目标 seq3（Nats-Schedule-Next=新的 next）
    S->>S: messages=3 first=1 last=3
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant P as js_validate_publish_schedule
    participant M as js_store_message
    participant B as 10ms 后台 tick
    participant F as js_fire_due_schedules
    C->>P: PUB s183a.jobs（@every 2s、target s183a.work）
    P->>P: js_parse_schedule_pattern(Every(2s))；has_time_zone=false；allow=true；补 Nats-Rollup sub
    C->>M: 存储 seq1；PubAck seq1
    B->>F: tick 扫描 S183A
    F->>F: latest_repeat_next 为空；initial_due = round(message.time)+2s；due <= now 时触发
    F->>F: next = round(due)+2s（或 now+2s）；Nats-Schedule-Next=next 时间戳
    F->>M: js_store_message(s183a.work, headers, tick)
    M->>M: 存储 seq2；Nats-Schedule-Next 非 purge → 不清除调度 subject
    F->>F: 下一 tick：latest_repeat_next = (seq2, next)；due=next；到期后生成 seq3
    M->>M: 存储 seq3；再写新的 Nats-Schedule-Next 时间戳
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| `@every` 模式 | `time.ParseDuration`；`dur.Seconds() < 1` 或 `loc != nil` 无效；`@at`/cron 之外支持 | `js_parse_schedule_pattern` 使用 `js_parse_go_duration`，`duration >= 1s` 且无时区头；cron 仍未实现 |
| 初次到期 | `time.Unix(0, ts).UTC().Round(time.Second).Add(dur)` | `js_schedule_round_second(message.time) + duration` |
| 触发后下一次 | `parseMsgSchedule` 使用调度状态 `ts`，`round(ts)+dur`；早于 now 则 `now.Round(sec)+dur` | `round(due)+duration`；早于 now 则 `round(now)+duration` |
| 下一次状态来源 | `trackMsgSchedule` 解析目标 `Nats-Schedule-Next` 并 `scheduling.update(scheduler, next)` | 从带 `Nats-Scheduler` 与可解析 `Nats-Schedule-Next` 时间戳的目标消息构建 `latest_repeat_next`（取 seq > 调度 seq 的最新目标） |
| 目标头 | 重复：`Nats-Schedule-Next: next.Format(RFC3339Nano)`；一次性：`purge` | 重复：RFC3339 时间戳；`@at`：`purge` |
| 调度消息保留 | 非 purge 的 `Nats-Schedule-Next` 不触发 `purgeLocked(Scheduler)`，调度消息保留；目标存储更新调度状态 | `js_store_message` 只对 `Nats-Schedule-Next == purge` 清除调度 subject；时间戳不触发，调度消息保留 |
| 头剥离/透传 | 目标内容仍从 source 或调度消息取，剥离 `Nats-Schedule*`/`Nats-Expected-*`/Msg-Id/TTL/Rollup，追加 Scheduler/Next 与调度 TTL/rollup | 同 S181/S182 逻辑；Next 值按重复/一次性选择 |
| 无效/禁用 | 无效模式在允许调度时 10189；禁用调度且有效/无效模式按 `checkMsgHeaders` 分支返回 10188 | `js_validate_publish_schedule` 相同分支；S183 B–E 验证 |

## 7. 验证

官方 async-nats 0.53.0（1 个 normalized event，memory stream，raw CREATE，request 发布，typed `get_raw_message`，STREAM.INFO 轮询；目标 `Nats-Schedule-Next` 的绝对时间因两进程当前时间不同而不逐字比较，仅比较可解析 RFC3339 时间戳这一语义）：

- **A（S183A，`@every 2s` 重复两次）**：CREATE `S183A` subjects `s183a.>`、memory、`allow_msg_schedules=true`；发布 `s183a.jobs`（`@every 2s`、target `s183a.work`、`X-Keep: repeat`、payload `tick`）→ PubAck seq1。等待首次目标（last_seq≥2 且 messages=2）后读取 seq2：subject `s183a.work`、payload `tick`、`X-Keep: repeat`、`Nats-Scheduler: s183a.jobs`、`Nats-Schedule-Next` 为 `timestamp`（可解析 RFC3339）、无 `Nats-Schedule`/`Nats-Rollup`/`Nats-TTL`。继续等待第二次目标（last_seq≥3 且 messages=3）后读取 seq3：同一目标形态、`Nats-Schedule-Next` 为 `timestamp`。最终读取 seq1：仍为调度消息（`Nats-Schedule` 为 `@every`、target `s183a.work`、`Nats-Rollup: sub`、payload `tick`、`X-Keep: repeat`）；STREAM.INFO **messages=3 first=1 last=3**。
- **B（S183B，间隔小于 1s）**：CREATE `S183B` subjects `s183b.>`、memory、`allow_msg_schedules=true`；发布 `@every 500ms`、target `s183b.work` → `error.code=400`、`err_code=10189`、`description=message schedules pattern is invalid`；messages=0。
- **C（S183C，零间隔）**：CREATE `S183C` subjects `s183c.>`、memory、`allow_msg_schedules=true`；发布 `@every 0s`、target `s183c.work` → 400/10189 同描述；messages=0。
- **D（S183D，`@every` 携带 UTC 时区）**：CREATE `S183D` subjects `s183d.>`、memory、`allow_msg_schedules=true`；发布 `@every 2s`、`Nats-Schedule-Time-Zone: UTC`、target `s183d.work` → 400/10189；messages=0。
- **E（S183E，调度禁用）**：CREATE `S183E` subjects `s183e.>`、memory（`allow_msg_schedules=false`）；发布 `@every 2s`、target `s183e.work` → `400/10188 message schedules is disabled`；messages=0。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部比较字段一致。
- **托管CI核验**：v0.546.0 原生 Windows `main` run 53003160856、标签 `v0.546.0` run 53003171719 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S183 及全部 591 项测试。

## 8. 边界

- 仅验证单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request 发布、typed `get_raw_message`、STREAM.INFO 轮询；S183 未创建消费者；仅 `@every` 固定间隔（测试为 2s），未实现 cron、`@yearly` 等预定义 cron 模式、非 UTC 时区或 DST。
- 仅验证连续两次正常触发与四个发布期错误；未验证错过多个周期/长暂停后的跳时、`next` 恰好等于 now、取整边界（半秒）、极大 duration/时间溢出、目标消息被 TTL/PURGE/DELETE/limits/rollup 删除后的下一次状态、调度 subject 被移除、source 消息在重复触发间更新、多重复调度并发/交错、重复目标 rollup 对既有目标 subject 消息/消费者的影响、file 存储/重启、时间轮持久化、消费者/ack 策略、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者。
- 候选仍以 10ms 全流扫描与从最新目标消息推导重复状态替代上游 `MsgScheduling` 时间轮/`sched.db`；目标消失、调度持久化与性能/延迟特征不同。真实 `Nats-Schedule-Next` 的绝对时间戳未逐字比较（仅比较其可解析 RFC3339 语义），重复触发间隔按两次目标到达与状态计数验证。
- 其余 S182–S143 调度与 JetStream 边界、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
