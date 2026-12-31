# S180 JetStream 消息调度（allow_msg_schedules）与一次性 @at 触发

**范围**：v0.543.0。新增 `allow_msg_schedules` 的发布期调度头校验与一次性 `@at` 调度执行。客户端发布带 `Nats-Schedule: @at <RFC3339>` 的消息时，候选按上游 `checkMsgHeaders` 的消息调度分支校验配置、模式、目标、TTL、rollup、时区、source 与 scheduler 头，并自动补 `Nats-Rollup: sub`；调度到期后由后台扫描生成目标消息（剥离调度头、补充 `Nats-Scheduler` 与 `Nats-Schedule-Next: purge`、透传调度 TTL/rollup），存储目标消息后清除调度消息并执行消费者 purge。`@every`、cron 与 `Nats-Schedule-Source` 内容解析未实现，见边界。

- **上游依据**：`stream.go` 定义 `JSSchedulePattern`（`Nats-Schedule`）、`JSScheduleTimeZone`、`JSScheduleTTL`、`JSScheduleRollup`、`JSScheduleTarget`、`JSScheduleSource`、`JSScheduler`（`Nats-Scheduler`）、`JSScheduleNext`（`Nats-Schedule-Next`）与 `JSScheduleNextPurge = "purge"`。`checkMsgHeaders` 的消息调度分支：`getMessageSchedule`（`nextMessageSchedule` → `loadMessageScheduleLocation` + `parseMsgSchedule`）校验模式与时区；调度非零且未允许调度返回 `JSMessageSchedulesDisabledError`；随后校验 `getMessageScheduleTTL`（`NewJSMessageSchedulesTTLInvalidError`）、rollup 只能为空或 `sub`（`NewJSMessageSchedulesRollupInvalidError`）、TTL 存在时要求 `AllowMsgTTL`（`NewJSMessageTTLDisabledError`）、目标必须非空、有效发布 subject、不同于发布 subject 且与流 subjects 冲突匹配（`NewJSMessageSchedulesTargetInvalidError`）、source 非空时不得等于目标或发布 subject、需为有效发布 subject 且与流 subjects 匹配（`NewJSMessageSchedulesSourceInvalidError`）；无 `Nats-Rollup` 时自动 `genHeader(hdr, JSMsgRollup, JSMsgRollupSubject)`，已有值必须为 `sub`。`Nats-Schedule-Next` 非空时客户端只能使用 `purge`，且必须带非空、不同于发布 subject、有效的 `Nats-Scheduler`，要求 `AllowMsgSchedules`；若调度 subject 的最后一条消息存在但无 `Nats-Schedule` 头则报 `NewJSMessageSchedulesSchedulerInvalidError`；单独出现 `Nats-Scheduler` 也报同一错误。
- **上游触发**：`memStore.runMsgScheduling` / `fileStore` 的定时轮驱动 `MsgScheduling.getScheduledMessages`。对每个到期调度，仅当该 subject 的最后一条消息仍是该调度消息时才触发；读取并校验模式、`Nats-Schedule-TTL`、目标与 source；复制 headers/payload，调用 `removeHeaderIfPrefixPresent(hdr, "Nats-Schedule")` 剥离 `Nats-Schedule` 与 `Nats-Schedule-*`（含 `Nats-Scheduler`）、`Nats-Expected-`，再 `removeHeaderIfPresent` 去掉 `Nats-Msg-Id`、`Nats-TTL`、`Nats-Rollup`；随后 `genHeader` 追加 `Nats-Scheduler: <调度 subject>`、`Nats-Schedule-Next: purge`（一次性）与可选 `Nats-TTL`、`Nats-Rollup`（来自调度头原始值），生成 `subj = scheduleTarget` 的 `inMsg`。存储该目标消息时 `processJetStreamMsgWithRollup` 发现 `Nats-Schedule-Next: purge`，对 `Nats-Scheduler` 指定的 subject 执行 `purgeLocked(&JSApiStreamPurgeRequest{Subject: scheduler})`，即删除调度消息并驱动 `consumer.purge`。
- **候选实现**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：新增 `js_validate_publish_schedule`、`js_parse_schedule_at`、`js_schedule_zone_supported`、`js_header_exists`、`js_remove_headers_with_prefix`、`js_fire_due_schedules`。发布路径在 subject delete marker TTL 钳制之后、`Nats-Expected-*` 序号校验之前调用 `js_validate_publish_schedule`，成功且需自动 rollup 时以 `js_set_header` 补 `Nats-Rollup: sub`，错误经 `js_send_publish_error` 返回。`js_store_message` 在 rollup sub 消费者 purge 之后处理 `Nats-Schedule-Next: purge`：移除同流中除新消息外 subject 等于 `Nats-Scheduler` 的消息，重算 `first_seq/first_ts/last_ts`，并调用 S178 抽取的 `js_purge_stream_consumers(stream, scheduler)`，等价上游 `purgeLocked(subject: scheduler)` 的存储后清除与消费者推进。后台 10ms tick 在 `js_expire_streams_background` 之后调用 `js_fire_due_schedules`，并按 `expired || fired || ...` 触发文件持久化。
- **结果**：有效 `@at` 调度消息存为 seq1（保留 `Nats-Schedule`/`Nats-Schedule-Target`/`X-Keep`，自动补 `Nats-Rollup: sub`）；到期后目标消息 seq2 subject 为 `s180a.work`、payload 保持 `job1`、`X-Keep: keep` 保留、`Nats-Scheduler: s180a.jobs`、`Nats-Schedule-Next: purge`，所有 `Nats-Schedule*` 与 `Nats-Rollup` 已剥离，调度消息被删除，流状态 messages=1、first=2、last=2。禁用/无效模式/无效目标/无效 TTL/无效 rollup/无效时区/无效 source/无效 scheduler 分别返回 10188/10189/10190/10191/10192/10223/10203/10212，且消息不入流。`Nats-Schedule-Next: purge` + `Nats-Scheduler` 的客户端发布也可清除既有调度（流状态 messages=1、first=2、last=2）。

## 1. 业务流程图

```mermaid
flowchart LR
    A["客户端发布带 Nats-Schedule 的消息"] --> B{"allow_msg_schedules？"}
    B -- "否" --> C["拒绝：10188 message schedules is disabled"]
    B -- "是" --> D["校验 @at RFC3339、时区、目标、TTL、rollup、source、scheduler"]
    D --> E{"全部有效？"}
    E -- "否" --> F["按上游错误码拒绝且不入流"]
    E -- "是" --> G["无 Nats-Rollup 时补 Nats-Rollup: sub"]
    G --> H["存储调度消息（同 subject 旧调度被 rollup 清除）"]
    H --> I["到期：生成目标消息（剥离调度头，追加 Nats-Scheduler 与 Nats-Schedule-Next: purge）"]
    I --> J["存储目标消息；按 Nats-Scheduler 清除调度 subject；驱动 consumer.purge"]
    J --> K["流仅保留目标消息；调度消息消失"]
    L["客户端发布 Nats-Schedule-Next: purge + Nats-Scheduler"] --> J
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["发布路径 stream_target 块"] --> B["js_validate_publish_schedule(state, stream_name, subject, headers)"]
    B --> C["读取 allow_msg_schedules / allow_msg_ttl"]
    C --> D["js_parse_schedule_at：仅 @at + RFC3339，无时区头"]
    D --> E["校验 schedule TTL/rollup、目标、source；无 rollup 时 add_rollup"]
    E --> F["校验 Nats-Schedule-Next / Nats-Scheduler 与流中最后一条调度消息"]
    F --> G["Ok(updated) → js_headers 应用自动 rollup；Err → js_send_publish_error 返回"]
    H["后台 10ms tick"] --> I["js_fire_due_schedules 扫描流中 @at 到期消息"]
    I --> J["js_store_message(target, stripped_headers, payload)"]
    J --> K{"Nats-Schedule-Next == purge？"}
    K -- "是" --> L["移除同流 subject == Nats-Scheduler 的旧消息并重算首尾"]
    L --> M["js_purge_stream_consumers(stream, scheduler)"]
    K -- "否" --> N["结束"]
    M --> N
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["发布 s180a.jobs，Nats-Schedule=@at T+2s，Target=s180a.work，X-Keep=keep"] --> B["S180A：seq1，messages=1 first=1 last=1；Nats-Rollup: sub 自动补；调度头与 X-Keep 保留"]
    B --> C["到期扫描：seq1 到期，目标 s180a.work，payload job1"]
    C --> D["目标头：剥离 Nats-Schedule*；追加 Nats-Scheduler=s180a.jobs 与 Nats-Schedule-Next=purge；保留 X-Keep=keep"]
    D --> E["存储目标 seq2；清除 subject=s180a.jobs 的 seq1"]
    E --> F["S180A：messages=1 first=2 last=2；seq2=@at 布尔否、Nats-Scheduler=s180a.jobs、Nats-Schedule-Next=purge"]
    G["J：先存未来调度 seq1，再发布 s180j.purge（Nats-Schedule-Next=purge、Nats-Scheduler=s180j.jobs）"] --> H["seq2 入流并清除 seq1；messages=1 first=2 last=2；seq2 保留 scheduler/next purge 头"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant T as MsgScheduling 定时轮
    participant S as stream/memStore
    C->>N: PUB s180a.jobs（Nats-Schedule: @at T，Target s180a.work）
    N->>N: checkMsgHeaders：allow_msg_schedules、parseMsgSchedule、目标/TTL/rollup/source 校验
    N->>N: 无 Nats-Rollup → genHeader(Nats-Rollup: sub)
    N->>S: StoreMsg seq1（schedule 头保留；rollup sub 生效）
    N-->>C: PubAck seq1
    T->>S: 到期 getScheduledMessages：调度消息仍为该 subject 最后一条
    T->>T: 复制 headers/payload；剥离 Nats-Schedule*、Nats-Expected-*、Nats-Msg-Id、Nats-TTL、Nats-Rollup
    T->>S: inMsg(subj=s180a.work, hdr 含 Nats-Scheduler=s180a.jobs、Nats-Schedule-Next=purge)
    S->>S: StoreMsg seq2；processJetStreamMsgWithRollup：purgeLocked(Subject=s180a.jobs)
    S->>S: 删除 seq1；consumer.purge；流 messages=1 first=2 last=2
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant P as js_validate_publish_schedule
    participant M as js_store_message
    participant B as 10ms 后台 tick
    participant F as js_fire_due_schedules
    participant H as js_purge_stream_consumers
    C->>P: PUB s180a.jobs（Nats-Schedule: @at T）
    P->>P: allow_msg_schedules、@at RFC3339、目标/TTL/rollup/source/scheduler 校验；add_rollup=true
    P-->>C: Ok(Some(headers + Nats-Rollup: sub)) / Err(10188…)
    C->>M: 存储 seq1（schedule 头保留，rollup sub 分支）
    M-->>C: PubAck seq1
    B->>F: tick：扫描所有流 messages 的 @at 到期项
    F->>F: 捕获 TTL/rollup 原始值；剥离 Nats-Schedule*、Nats-Expected-*、Msg-Id、TTL、Rollup
    F->>F: 追加 Nats-Scheduler=s180a.jobs、Nats-Schedule-Next=purge 与可选 TTL/Rollup
    F->>M: js_store_message(s180a.work, target_headers, job1)
    M->>M: 插入 seq2、更新 last_seq/first_seq/last_ts/dedup
    M->>M: Nats-Schedule-Next purge → 移除 subject=s180a.jobs 的 seq1；重算 first/last
    M->>H: js_purge_stream_consumers(stream, s180a.jobs)
    H-->>M: 消费者 next_seq/delivered/ack_floor/pending 推进
    F->>F: js_push_new_messages(stream, stored_subject)
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| 调度总开关 | `AllowMsgSchedules` / `NewJSMessageSchedulesDisabledError`（10188） | `allow_msg_schedules` 配置；禁用返回 `(400, 10188, "message schedules is disabled")` |
| 模式解析 | `parseMsgSchedule`（`@at`、`@every`、cron 等） | `js_parse_schedule_at` 仅 `@at <RFC3339>`；其它非空前缀/无效解析返回 10189 |
| 时区 | `time.LoadLocation`；空或未知 zone 返回 TimeZoneInvalid（10223） | 仅接受 `UTC`；未知/空返回 10223；`@at` 携带时区头返回 10189（上游对 `@at` 同样判无效模式） |
| 调度 TTL | `getMessageScheduleTTL` → `parseMessageTTL`；无效 10191；存在但 `AllowMsgTTL=false` → 10166 | `js_message_ttl` 探针校验；无效 10191；`allow_msg_ttl=false` 返回 10166 |
| 调度 rollup | 仅空或 `sub`；否则 10192；`Nats-Rollup` 已有值非 `sub` 同样 10192 | 与上游相同；无 `Nats-Rollup` 时通过 `js_set_header` 自动追加 `sub` |
| 目标/source | 目标非空、有效发布 subject、非自身、与流 subjects `SubjectsCollide`；source 额外不得等于目标/发布 subject；错误 10190/10203 | `is_valid_subject`、`contains_wildcard`、`js_subjects_collide` 与相同错误码 |
| 调度清除头 | 客户端只能 `Nats-Schedule-Next: purge`；`Nats-Scheduler` 非空、非自身、有效、`allow_msg_schedules`；目标 subject 最后一条存在时须有 `Nats-Schedule`；错误 10212 | 同左；最后一条使用 `messages.values().rfind(subject == scheduler)` |
| 定时触发 | `MsgScheduling` 时间轮到期后仅在调度 subject 最后一条仍是该消息时触发；按 seq 排序 | 每 10ms 扫描流内全部消息；`@at <= now` 且目标非空；按流内序号顺序触发（每轮收集快照后顺序存储） |
| 目标头变换 | `removeHeaderIfPrefixPresent("Nats-Schedule")`、`removeHeaderIfPrefixPresent("Nats-Expected-")`、`removeHeaderIfPresent(Msg-Id/TTL/Rollup)`；`genHeader` 追加 `Nats-Scheduler`、`Nats-Schedule-Next: purge`、可选原始 TTL/Rollup | `js_remove_headers_with_prefix` 两次 + `js_remove_header` 三次；`js_set_header` 追加同名字段；一次性统一 `Nats-Schedule-Next: purge` |
| 调度清除与消费者 | 目标消息 `processJetStreamMsgWithRollup`：`purgeLocked(Subject=scheduler)`（keep=0）→ `consumer.purge` | `js_store_message` 删除 subject=scheduler 旧消息、重算首尾时间与 `first_seq`，调用 `js_purge_stream_consumers`；S180 未创建消费者，helper 的消费者效果由既有 S178/S179 差分覆盖 |
| 目标消息通知 | `sigq.push(newCMsg(subject, seq))` | `js_push_new_messages` |

## 7. 验证

官方 async-nats 0.53.0（1 个 normalized event，memory stream，raw `$JS.API.STREAM.CREATE`，`client.request` / `request_with_headers` 发布，typed `get_raw_message` 读取存储消息）：

- **A（S180A，一次性 @at 触发）**：subjects `s180a.>`、`allow_msg_schedules=true`（未启用 `allow_rollup_hdrs`）；发布 `s180a.jobs`，`Nats-Schedule: @at T+2s`、`Nats-Schedule-Target: s180a.work`、`X-Keep: keep`，payload `job1`。
  - PubAck seq1；`get_raw_message(1)`：subject `s180a.jobs`、payload `job1`、`Nats-Schedule` 为 `@at` 开头、target `s180a.work`、**自动补 `Nats-Rollup: sub`**、`X-Keep: keep`，无 TTL/rollup/source/scheduler 头；STREAM.INFO messages=1、first=1、last=1。
  - 到期后（等待 last_seq≥2 且 messages=1）：seq2 subject `s180a.work`、payload `job1`、`Nats-Scheduler: s180a.jobs`、`Nats-Schedule-Next: purge`、`X-Keep: keep`，**无任何 `Nats-Schedule*` 头、无 `Nats-Rollup`**；流 messages=1、first=2、last=2（调度消息被清除）。
- **B（S180B，调度禁用）**：未设置 `allow_msg_schedules`；发布 `Nats-Schedule: @at T+1h`、target `s180b.work` → `error.code=400`、`err_code=10188`、`description=message schedules is disabled`；流 messages=0。
- **C（S180C，无效模式）**：`Nats-Schedule: bogus`、target `s180c.work` → 10189 `message schedules pattern is invalid`；messages=0。
- **D（S180D，目标不在流 subjects）**：target `outside.subject` → 10190 `message schedules target is invalid`；messages=0。
- **E（S180E，无效调度 TTL）**：`Nats-Schedule-TTL: bad` → 10191 `message schedules invalid per-message TTL`；messages=0。
- **F（S180F，无效调度 rollup）**：`Nats-Schedule-Rollup: all` → 10192 `message schedules invalid rollup`；messages=0。
- **G（S180G，无效时区）**：`Nats-Schedule-Time-Zone: No/Such` → 10223 `message schedules time zone is invalid`；messages=0。
- **G2（S180G2，`@at` 携带时区）**：`Nats-Schedule-Time-Zone: UTC` + `@at` → 10189 `message schedules pattern is invalid`；messages=0。
- **H（S180H，无效 source）**：`Nats-Schedule-Source: outside.source` → 10203 `message schedules source is invalid`；messages=0。
- **I（S180I，无效 scheduler）**：`Nats-Schedule-Next: nope`、`Nats-Scheduler: s180i.jobs` → 10212 `message schedules invalid scheduler`；messages=0。
- **J（S180J，客户端清除调度）**：先发布未来 `@at T+1h`、target `s180j.work` 的调度（seq1）；再发布 `s180j.purge`，`Nats-Schedule-Next: purge`、`Nats-Scheduler: s180j.jobs`（seq2）。流 messages=1、first=2、last=2；seq2 保留 `Nats-Scheduler: s180j.jobs` 与 `Nats-Schedule-Next: purge`；调度 seq1 被清除。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部字段一致。
- **托管CI核验**：v0.543.0 原生 Windows `main` run 52978151592、标签 `v0.543.0` run 52978161052 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S180 及全部 588 项测试。

## 8. 边界

- 仅验证单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats `client.request` / `request_with_headers` 发布、typed `get_raw_message` 读取、STREAM.INFO 轮询。S180 未创建消费者；目标消息的消费者推进仅由既有 S178/S179 覆盖的 `js_purge_stream_consumers` 路径推断，未在 S180 直接观察。
- 仅实现并验证一次性 `@at <RFC3339>`：`@every`、cron 模式、`Nats-Schedule-Next` 重复时间戳（`trackMsgSchedule` 的重复调度注册）与 `fileStore`/`memStore` 时间轮未实现；候选以 10ms 全流扫描替代，触发延迟与性能特征不同于上游定时轮。
- 时区仅支持 `UTC`（候选无 IANA tzdb，其它有效 zone 也按 10223 拒绝）；`Nats-Schedule-Source` 只做发布期校验，触发时不从 source subject 加载最后一条消息作为内容；有效 `Nats-Schedule-TTL`/`Nats-Schedule-Rollup` 的目标头透传已实现但**未在 S180 探针中验证**；调度 TTL 与 `allow_msg_ttl`、调度 rollup 与 `allow_rollup_hdrs` 的配置组合未覆盖。
- 未覆盖同 subject 多条调度、同流多调度到期顺序与并发、调度与 subject delete marker/TTL 钳制/limits/dedup/republish/no_ack/sealed 的组合、`STREAM.UPDATE` 切换 `allow_msg_schedules`、恢复/重启后的调度持久化、file 存储、消费者（filter/ack 策略/workqueue/interest/headers_only/redelivery/ack_wait/NAK）、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者。
- 未覆盖 S179/S178/S177/S176/S175/S174/S173/S172/S171/S170/S169/S168/S167/S166/S165/S164/S163/S162/S161/S160/S159/S158/S157/S156/S155/S154/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
