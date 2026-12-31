# S181 JetStream 消息调度 Source 内容读取与 TTL/Rollup 透传

**范围**：v0.544.0。修复 S180 记录的边界：`Nats-Schedule-Source` 此前只做发布期校验，触发时未读取 source subject 的最后一条消息；S181 按上游 `MsgScheduling.getScheduledMessages` 改造 `js_fire_due_schedules`：先捕获调度消息的 target/TTL/rollup/source，source 非空时在同一流查找该 subject 的最后一条消息并以它的 headers/payload 作为目标内容；source 不存在则回退调度消息自身内容。同时验证有效 `Nats-Schedule-TTL: 1h` 与 `Nats-Schedule-Rollup: sub` 透传为目标 `Nats-TTL: 1h` 与 `Nats-Rollup: sub`，以及 `allow_msg_ttl=false` 时调度 TTL 发布返回 `400/10166 per-message TTL is disabled`。

- **上游依据**：`server/scheduler.go` `MsgScheduling.getScheduledMessages` 对到期调度先确认该 subject 的最后一条消息仍是该调度消息；读取 `ttl := getMessageScheduleTTL(sm.hdr)`、`target := getMessageScheduleTarget(sm.hdr)`、`rollup := getMessageScheduleRollup(sm.hdr)` 与 `source := getMessageScheduleSource(sm.hdr)`；若 `source != _EMPTY_` 则 `loadLast(source, &srcSmv)`，`srcSm != nil` 时 `sm = srcSm`（缺失/已删除则保留调度消息本身）。随后 `hdr, msg := copyBytes(sm.hdr), copyBytes(sm.msg)` 取所选消息的 headers/payload；`removeHeaderIfPrefixPresent(hdr, "Nats-Schedule")`（覆盖 `Nats-Schedule`、`Nats-Schedule-*` 与 `Nats-Scheduler`）、`removeHeaderIfPrefixPresent(hdr, "Nats-Expected-")`、`removeHeaderIfPresent(JSMsgId)`、`removeHeaderIfPresent(JSMessageTTL)`、`removeHeaderIfPresent(JSMsgRollup)`；`genHeader(hdr, JSScheduler, subj)` 使用调度 subject（替换 `sm` 前保存的 `subj`），一次性调度追加 `Nats-Schedule-Next: purge`；仅当调度 `ttl`/`rollup` 非空时追加原始 `Nats-TTL`/`Nats-Rollup`，最终生成 `subj = target` 的 `inMsg`。目标消息存储时 `processJetStreamMsgWithRollup` 以 `Nats-Schedule-Next: purge` 对 `Nats-Scheduler` subject 执行 `purgeLocked`，清除调度消息。
- **候选实现**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：`JsDueSchedule` 元组扩展为 `(调度 subject, target, source, 调度 headers, 调度 payload)`；`js_fire_due_schedules` 从调度消息捕获 `Nats-Schedule-TTL` 与 `Nats-Schedule-Rollup` 原始值后，若 `source` 非空则在 `stream.messages.values()` 中 `rfind(subject == source)` 取最后一条消息的 `headers/data`，否则使用调度消息自身 `headers/payload`；对所选内容执行与上游相同的 `Nats-Schedule*`、`Nats-Expected-*`、`Msg-Id`、`TTL`、`Rollup` 删除，再以调度 subject 追加 `Nats-Scheduler`、`Nats-Schedule-Next: purge` 与可选调度原始 TTL/rollup；经 `js_store_message` 存入目标并 `js_push_new_messages`。`js_store_message` 的 `Nats-Schedule-Next: purge` 分支移除 subject 等于 `Nats-Scheduler` 的其他消息、重算 `first_seq/first_ts/last_ts` 并调用 `js_purge_stream_consumers(stream, scheduler)`。
- **结果**：S181A 发布 source v1（seq1）、带 source 的调度（seq2）、随后更新的 source v2（seq3）；到期后目标 seq4 subject `s181a.work`、payload `source-v2`、`X-Keep: source`（来自 source v2，而非调度的 `X-Keep: sched`）、`Nats-Scheduler: s181a.jobs`、`Nats-Schedule-Next: purge`、无调度头/TTL/rollup，调度 seq2 被清除，流 `messages=3 first=1 last=4`。S181B source 缺失时目标 payload 为调度自身 `own-content`、保留 `X-Keep: own`，流 `messages=1 first=2 last=2`。S181C 目标保留调度 `Nats-TTL: 1h` 与 `Nats-Rollup: sub`，流 `messages=1 first=2 last=2`。S181D 返回 `400/10166 per-message TTL is disabled` 且不入流。

## 1. 业务流程图

```mermaid
flowchart LR
    A["发布 source subject 消息（可多次）"] --> B["发布带 Nats-Schedule-Source 的 @at 调度消息"]
    B --> C["到期：从调度消息读取 target/TTL/rollup/source"]
    C --> D{"source 非空且存在该 subject 的最后一条消息？"}
    D -- "是" --> E["以 source 最后一条消息的 headers/payload 为目标内容"]
    D -- "否" --> F["回退调度消息自身的 headers/payload"]
    E --> G["剥离 Nats-Schedule*/Nats-Expected-*/Msg-Id/TTL/Rollup；追加 Nats-Scheduler、Nats-Schedule-Next: purge 与调度 TTL/rollup"]
    F --> G
    G --> H["存储目标（subject=Nats-Schedule-Target）"]
    H --> I["按 Nats-Scheduler 清除调度 subject；驱动 consumer.purge"]
    I --> J["流保留 source 消息与目标消息；调度消息消失"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["10ms tick → js_fire_due_schedules"] --> B["扫描到期 @at，捕获 scheduler_subject/target/source 与调度 headers/payload"]
    B --> C["从调度 headers 读取原始 Nats-Schedule-TTL 与 Nats-Schedule-Rollup"]
    C --> D{"source 为空？"}
    D -- "是" --> E["content_headers=调度 headers；content_payload=调度 payload"]
    D -- "否" --> F["stream.messages.values().rfind(subject == source)"]
    F --> G{"找到 source 消息？"}
    G -- "是" --> H["content_headers=source headers；content_payload=source payload"]
    G -- "否" --> E
    E --> I["剥离调度/期望头与 Msg-Id/TTL/Rollup"]
    H --> I
    I --> J["追加 Nats-Scheduler=调度 subject、Nats-Schedule-Next=purge、可选调度 TTL/Rollup"]
    J --> K["js_store_message(target, target_headers, content_payload)"]
    K --> L["Nats-Schedule-Next: purge → 移除同流 scheduler subject 旧消息；重算首尾；js_purge_stream_consumers"]
    L --> M["js_push_new_messages"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["S181A：source s181a.src v1（seq1，X-Source v1）"] --> B["调度 s181a.jobs（seq2；@at T+2s；target s181a.work；source s181a.src；X-Keep sched；payload schedule-own）"]
    B --> C["source v2（seq3；X-Source v2；X-Keep source；payload source-v2）"]
    C --> D["到期：source 最后一条为 seq3"]
    D --> E["目标 seq4：subject s181a.work、payload source-v2、X-Keep source、Nats-Scheduler s181a.jobs、Nats-Schedule-Next purge"]
    E --> F["清除调度 seq2；S181A messages=3 first=1 last=4（seq1 source v1、seq3 source v2、seq4 target）"]
    G["S181B：source s181b.missing 不存在"] --> H["回退调度自身：目标 seq2 payload own-content、X-Keep own；messages=1 first=2 last=2"]
    I["S181C：调度 TTL 1h、rollup sub"] --> J["目标 seq2：Nats-TTL 1h、Nats-Rollup sub、payload forwarded；messages=1 first=2 last=2"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant S as stream/memStore
    participant T as MsgScheduling 定时轮
    C->>N: PUB s181a.jobs（@at T；Target s181a.work；Source s181a.src；X-Keep sched）
    N->>N: 校验并自动补 Nats-Rollup: sub；StoreMsg seq2
    N-->>C: PubAck seq2
    T->>S: 到期 getScheduledMessages：确认 subject 最后一条仍为 seq2
    T->>T: 捕获 target=s181a.work、ttl/rollup 空、source=s181a.src
    T->>S: loadLast(s181a.src) → source v2 seq3
    T->>T: 复制 seq3 headers/payload；剥离 Nats-Schedule*/Nats-Expected-*/Msg-Id/TTL/Rollup
    T->>T: 追加 Nats-Scheduler=s181a.jobs、Nats-Schedule-Next=purge
    T->>S: inMsg(subj=s181a.work, payload=source-v2, X-Keep=source)
    S->>S: StoreMsg seq4；processJetStreamMsgWithRollup → purgeLocked(Subject=s181a.jobs) 删除 seq2
    S->>S: messages=3 first=1 last=4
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
    C->>P: PUB s181a.jobs（@at T；Target s181a.work；Source s181a.src）
    P->>P: 校验 source 与流 subjects 冲突；add_rollup=true
    P-->>C: Ok(headers + Nats-Rollup: sub)
    C->>M: 存储 seq2；PubAck seq2
    B->>F: tick：扫描 @at 到期项
    F->>F: 捕获 scheduler_subject=s181a.jobs、target=s181a.work、source=s181a.src、调度 TTL/rollup
    F->>F: rfind(subject == s181a.src) → source v2 seq3（headers/payload）
    F->>F: 剥离 Nats-Schedule*/Nats-Expected-*/Msg-Id/TTL/Rollup；追加 Nats-Scheduler 与 Nats-Schedule-Next=purge
    F->>M: js_store_message(s181a.work, target_headers, source-v2)
    M->>M: 插入 seq4、更新 last_seq/first_seq/last_ts/dedup
    M->>M: Nats-Schedule-Next purge → 移除 subject=s181a.jobs 的 seq2；重算首尾
    M->>H: js_purge_stream_consumers(stream, s181a.jobs)
    H-->>M: 消费者状态推进
    F->>F: js_push_new_messages(stream, stored_subject)
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| source 是否存在 | `source != _EMPTY_` 时 `loadLast(source)`；找到则 `sm = srcSm`，否则保留调度消息 | `source` 非空时 `stream.messages.values().rfind(subject == source)`；否则回退调度消息 |
| 调度字段来源 | target/TTL/rollup/source 在替换 `sm` 前从调度消息读取 | 在查找 source 前从调度 headers 读取 target/TTL/rollup/source |
| 目标内容 | `copyBytes(sm.hdr), copyBytes(sm.msg)`，`sm` 可以是 source 最后一条消息 | `content_headers`/`content_payload` 取 source 最后一条消息；缺失回退调度内容 |
| 调度头剥离 | 删除所有 `Nats-Schedule` 前缀头（含 `Nats-Scheduler`）、所有 `Nats-Expected-` 前缀头，再删 Msg-Id/TTL/Rollup | `js_remove_headers_with_prefix` 两次 + `js_remove_header` 三次 |
| 目标头追加 | `genHeader(Nats-Scheduler, 调度 subject)`、一次性 `Nats-Schedule-Next: purge`、可选原始调度 TTL/rollup | 同名 `js_set_header`，TTL/rollup 使用调度原始字符串 |
| 调度清除 | `processJetStreamMsgWithRollup` 对 `Nats-Scheduler` subject `purgeLocked`（keep=0）→ `consumer.purge` | `js_store_message` 移除 scheduler subject 旧消息、重算首尾、调用 `js_purge_stream_consumers`；S181 未创建消费者 |
| 目标通知 | `sigq.push(newCMsg(subject, seq))` | `js_push_new_messages` |
| 调度 TTL 校验 | `getMessageScheduleTTL` 有效；存在 TTL 但 `AllowMsgTTL=false` → `NewJSMessageTTLDisabledError`（10166） | `js_validate_publish_schedule`：`js_message_ttl` 探针 + `allow_msg_ttl` 检查 400/10166 |

## 7. 验证

官方 async-nats 0.53.0（1 个 normalized event，memory stream，raw STREAM.CREATE，request/request_with_headers 发布，typed `get_raw_message` 读取，STREAM.INFO 轮询）：

- **A（S181A，source 内容与触发时最后一条）**：CREATE `S181A` subjects `s181a.>`、memory、`allow_msg_schedules=true`（STREAM.CREATE 归一化 `allow_msg_ttl=false`、`allow_rollup_hdrs=true`）。
  - 发布 `s181a.src` v1（`X-Source: v1`、payload `source-v1`）→ PubAck seq1；
  - 发布 `s181a.jobs`（`Nats-Schedule: @at T+2s`、target `s181a.work`、source `s181a.src`、`X-Keep: sched`、payload `schedule-own`）→ PubAck seq2；
  - 发布 `s181a.src` v2（`X-Source: v2`、`X-Keep: source`、payload `source-v2`）→ PubAck seq3；
  - 到期后等待 last_seq=4 且 messages=3；`get_raw_message(4)`：subject `s181a.work`、payload `source-v2`、**`X-Keep: source`**（证明 headers 来自 source v2，而非调度的 `sched`）、`Nats-Scheduler: s181a.jobs`、`Nats-Schedule-Next: purge`，无调度头、无 TTL/rollup；STREAM.INFO **messages=3 first=1 last=4**（调度 seq2 已清除，source v1/v2 保留）。
- **B（S181B，source 缺失回退）**：CREATE `S181B` subjects `s181b.>`、memory、`allow_msg_schedules=true`；发布 `s181b.jobs`（@at T+2s、target `s181b.work`、source `s181b.missing`、`X-Keep: own`、payload `own-content`）→ seq1；到期后 seq2 subject `s181b.work`、payload `own-content`、`X-Keep: own`、`Nats-Scheduler: s181b.jobs`、`Nats-Schedule-Next: purge`；STREAM.INFO **messages=1 first=2 last=2**。
- **C（S181C，有效调度 TTL/rollup 透传）**：CREATE `S181C` subjects `s181c.>`、memory、`allow_msg_schedules=true`、`allow_msg_ttl=true`、`allow_rollup_hdrs=true`；发布 `s181c.jobs`（@at T+2s、target `s181c.work`、`Nats-Schedule-TTL: 1h`、`Nats-Schedule-Rollup: sub`、`X-Keep: ttl`、payload `forwarded`）→ seq1；到期后 seq2 subject `s181c.work`、payload `forwarded`、**`Nats-TTL: 1h`、`Nats-Rollup: sub`**、`Nats-Scheduler: s181c.jobs`、`Nats-Schedule-Next: purge`；STREAM.INFO **messages=1 first=2 last=2**。
- **D（S181D，调度 TTL 但流禁用 TTL）**：CREATE `S181D` subjects `s181d.>`、memory、`allow_msg_schedules=true`（`allow_msg_ttl=false`）；发布 `s181d.jobs`（@at T+1h、target `s181d.work`、`Nats-Schedule-TTL: 1h`）→ `error.code=400`、`err_code=10166`、`description=per-message TTL is disabled`；STREAM.INFO messages=0。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部字段一致。
- **托管CI核验**：v0.544.0 原生 Windows `main` run 52984583928、标签 `v0.544.0` run 52984595185 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S181 及全部 589 项测试。

## 8. 边界

- 仅验证单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request/request_with_headers 发布、typed `get_raw_message`、STREAM.INFO 轮询；S181 未创建消费者，消费者语义仅由既有 S178/S179 的 `js_purge_stream_consumers` 路径覆盖。
- S181 验证了同一流内 source 最后一条消息、source 在调度发布后更新、source 缺失回退、目标保留调度原始 TTL/rollup 字符串，以及 `allow_msg_ttl=false` 拒绝 10166；未验证 source 消息自身的 `Nats-TTL`/`Nats-Rollup`/`Nats-Msg-Id`/`Nats-Expected-*`/`Nats-Schedule*` 是否按上游全部剥离并替换，source 消息到期或删除后的回退，source 与 TTL/rollup/republish/dedup 交互，source 在调度到期前被 rollup/max_msgs 驱逐，同流多调度共享 source，以及目标 rollup 对既有目标 subject 消息与消费者的影响。
- 仅实现一次性 `@at <RFC3339>`；`@every`、cron、重复 `Nats-Schedule-Next` 时间戳与时间轮持久化未实现；候选以 10ms 全流扫描替代上游定时轮；时区仅 UTC；有效 source 仅同流精确 subject 最后一条消息，不跨流、不按通配符。
- 未覆盖 S180–S143 其余调度边界（`@every`/cron、非 UTC、scheduler 失效、source 非法后的重试、消费者/ack 策略、file/重启、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者）以及其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
