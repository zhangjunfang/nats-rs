# S184 JetStream 消息调度 cron 六字段与预定义别名

**范围**：v0.547.0。在 S183 `@every` 基础上新增上游六字段 cron 调度与预定义别名：`second minute hour day-of-month month day-of-week`，支持 `*`/`?`、范围、逗号列表、`/step`、`N/step`、月份/星期英文名称与 `@yearly`/`@annually`/`@monthly`/`@weekly`/`@daily`/`@midnight`/`@hourly` 别名；UTC（无时区头或 `Nats-Schedule-Time-Zone: UTC`）下按上游 `parseCron` 算法计算下一次时间，重复目标写 `Nats-Schedule-Next` 时间戳并保留调度消息。非 UTC IANA 时区/DST 与 cron 的本地时区语义仍未实现。

- **上游依据**：`server/cron.go` `parseCron` 要求 6 个字段；`getField` 按逗号拆分，`getRange` 支持 `number | number-number | number/step | number-number/step`、`*`/`?`（设置 `starBit`）、`N/step` 表示 `N-max/step`、`/0` 非法；字段范围 seconds/minutes 0–59、hours 0–23、dom 1–31、months 1–12（jan–dec 不区分大小写）、dow 0–6（sun–sat 不区分大小写）；`getBits` 设置区间位。`dayMatches` 在 dom 或 dow 任一含 `starBit` 时要求 `domMatch && dowMatch`，否则 `domMatch || dowMatch`。`parseCron` 以 `ts` 起始、`Truncate(Second)+1s` 为准，从月份、日期、小时、分钟、秒逐级递增并在回绕时重检，最多向后搜索 5 年（`pattern exceeds maximum range`）。`server/scheduler.go` `parseMsgSchedule` 先将 `@yearly`/`@annually` 映射为 `0 0 0 1 1 *`、`@monthly` 为 `0 0 0 1 * *`、`@weekly` 为 `0 0 0 * * 0`、`@daily`/`@midnight` 为 `0 0 0 * * *`、`@hourly` 为 `0 0 * * * *`，再调用 `parseCron`；无效模式返回 `JSMessageSchedulesPatternInvalidError`（400/10189），禁用调度返回 `JSMessageSchedulesDisabledError`（400/10188，且在 `getMessageSchedule` 出错时优先覆盖为禁用错误）。重复调度的 `Nats-Schedule-Next` 时间戳、`trackMsgSchedule` 更新与调度消息保留与 S183 相同。
- **候选实现**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：新增 `JsCronSchedule`、`js_cron_parse`/`js_cron_parse_field`/`js_cron_parse_value`/`js_cron_parse_uint`、`js_cron_add_one_month`/`js_cron_timestamp`/`js_cron_days_in_month` 与 `JsCronSchedule::next_after`。字段解析复刻 `getField/getRange/getBits`（逗号列表、星号问号 starBit、连字符范围、斜杠步长、N/step、名称映射、边界与步长校验）；`day_matches` 复刻 starBit 的 OR/AND 规则；`next_after` 复刻月份/日期/小时/分钟/秒递增与回绕、`truncated` 单次重置、闰年日期归一化与 5 年上限。`js_parse_schedule_pattern` 新增 `Cron` 变体、预定义别名映射，cron 允许已校验的 UTC 时区头；`@at`/`@every` 仍拒绝任何时区头。发布校验在 `Cron` 解析后用 `next_after(now)` 检查可达性，失败按允许/禁用分支返回 10189/10188；`@at`/`@every` 逻辑不变。`js_fire_due_schedules` 抽出 `js_schedule_repeat_result`，`@every` 与 cron 共用最新目标状态/下一次时间推导；cron 目标 `Nats-Schedule-Next` 写入 RFC3339 时间戳，`js_store_message` 非 purge 不清除调度消息，源/TTL/rollup/头剥离沿用 S181–S183。
- **结果**：S184A `*/2 * * * * *`（target `s184a.work`、payload `cron-tick`、`X-Keep: cron`）连续触发目标 seq2/seq3：均为 subject `s184a.work`、payload `cron-tick`、`X-Keep: cron`、`Nats-Scheduler: s184a.jobs`、`Nats-Schedule-Next` 为可解析 RFC3339 时间戳、无调度头/rollup/TTL；调度 seq1 保留（`Nats-Schedule` 为 cron 表达式、target `s184a.work`、`Nats-Rollup: sub`、payload `cron-tick`、`X-Keep: cron`），流 `messages=3 first=1 last=3`。S184B `@yearly`、S184C `0 0 0 1 jan *`、S184D `0 0 12 * * *`+`Nats-Schedule-Time-Zone: UTC` 均成功存储（messages=1，B 的调度类型为 alias，C/D 为 cron，D 保留 `UTC` 时区头）。S184E `* * * * *`、S184F `60 * * * * *`、S184G `0 0 0 * * 7`、S184H `*/0 * * * * *`、S184I `0 0 0 31 4 *` 均返回 400/10189 `message schedules pattern is invalid` 且 messages=0；S184J 禁用调度 + 有效 cron、S184K 禁用调度 + 无效 cron 均返回 400/10188 `message schedules is disabled` 且 messages=0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["发布 Nats-Schedule cron 表达式或 @别名"] --> B{"6 字段/别名解析与字段范围/步长/名称有效？"}
    B -- "否" --> C["允许调度：400/10189 message schedules pattern is invalid；禁用：400/10188"]
    B -- "是" --> D["parseCron 从存储时间计算下一次（最多向后 5 年）；无时区或 UTC"]
    D --> E{"允许调度？"}
    E -- "否" --> F["400/10188 message schedules is disabled；不入流"]
    E -- "是" --> G["存储调度 seq1；自动补 Nats-Rollup: sub"]
    G --> H["到期：生成目标，Nats-Schedule-Next=下一次 RFC3339 时间戳"]
    H --> I["存储目标；不清除调度 subject；调度 seq1 保留并继续触发"]
    J["@yearly/@monthly/@weekly/@daily/@hourly 等别名"] --> B
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_validate_publish_schedule"] --> B["js_parse_schedule_pattern"]
    B --> C{"@at / @every / 别名 / 6 字段"}
    C -- "@at/@every 带时区头" --> X["Err → 10189/10188"]
    C -- "cron/别名" --> D["js_cron_parse：6 字段、逗号、范围、步长、名称、边界、starBit"]
    D -- "解析失败" --> X
    D -- "成功" --> E["JsCronSchedule::next_after(now) 可达性（5 年上限）"]
    E -- "不可达" --> X
    E -- "可达" --> F["允许则 has_schedule=true；禁用则 10188"]
    G["js_fire_due_schedules"] --> H["解析 `Nats-Schedule`；对 cron 调 next_after(message.time)"]
    H --> I["最新目标 seq > 调度 seq 时取目标 Nats-Schedule-Next 为 due"]
    I --> J{"due <= now？"}
    J -- "否" --> K["跳过"]
    J -- "是" --> L["next=next_after(due)；若 next < now 则 next=next_after(round(now))"]
    L --> M["目标 Nats-Schedule-Next=next 时间戳；js_store_message；调度消息保留"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["S184A：seq1 调度 `*/2 * * * * *`（target s184a.work、payload cron-tick、X-Keep cron）"] --> B["目标 seq2：s184a.work、payload cron-tick、X-Keep cron、Nats-Scheduler s184a.jobs、Nats-Schedule-Next=timestamp"]
    B --> C["目标 seq3：同形态，Nats-Schedule-Next=timestamp"]
    C --> D["S184A messages=3 first=1 last=3；seq1 调度保留 cron 头/Nats-Rollup sub"]
    E["S184B @yearly / S184C 0 0 0 1 jan * / S184D 0 0 12 * * * + UTC"] --> F["均成功存储 seq1，messages=1；B=alias，C/D=cron，D 保留 UTC"]
    G["S184E 5 字段 / S184F 60 秒 / S184G dow=7 / S184H step=0"] --> H["400/10189 message schedules pattern is invalid；messages=0"]
    I["S184I 0 0 0 31 4 *（不可达）"] --> H
    J["S184J 禁用+有效 cron / S184K 禁用+无效 cron"] --> K["400/10188 message schedules is disabled；messages=0"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant S as stream/memStore
    participant T as MsgScheduling
    C->>N: PUB s184a.jobs（Nats-Schedule: */2 * * * * *、target s184a.work）
    N->>N: checkMsgHeaders → parseMsgSchedule → parseCron(pattern, UTC, now) 验证；自动补 Nats-Rollup sub
    N->>S: StoreMsg seq1
    S->>T: trackMsgSchedule(seq1, s184a.jobs, hdr, msg.ts) → parseCron 从 msg.ts 得 next；add(seq1, subject, next)
    T->>S: 到期：loadLast(subj) 仍是 seq1
    T->>T: parseCron(pattern, UTC, ts=due) → next；重复模式
    T->>S: 目标 inMsg(subj=s184a.work、Nats-Scheduler=s184a.jobs、Nats-Schedule-Next=next RFC3339Nano)
    S->>S: StoreMsg seq2；trackMsgSchedule 更新 scheduler 下一次；调度 seq1 保留
    T->>S: 下一次到期 → 存储目标 seq3 并再次写入下一时间戳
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
    C->>P: PUB s184a.jobs（*/2 * * * * *）
    P->>P: js_parse_schedule_pattern → JsCronSchedule；next_after(now) 可达；补 Nats-Rollup sub
    C->>M: 存储 seq1；PubAck seq1
    B->>F: tick 扫描；latest_repeat_next（若无目标）
    F->>F: js_parse_schedule_pattern → Cron；next_after(message.time) 得初始 due；due <= now 时触发
    F->>F: js_schedule_repeat_result：next_after(due)（若早于 now 则 next_after(round(now))）
    F->>M: js_store_message(s184a.work, Nats-Scheduler=s184a.jobs, Nats-Schedule-Next=next 时间戳, cron-tick)
    M->>M: 存储 seq2；Next 非 purge → 不清除调度 subject
    F->>F: 下一 tick：latest_repeat_next=(seq2,next)；到期后生成 seq3
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| 字段数与范围 | 6 字段；0–59/0–59/0–23/1–31/1–12/0–6 | `js_cron_parse` 相同字段与边界 |
| 字段语法 | `*`/`?`、逗号列表、范围、`/step`、`N/step=N-max/step`；`step=0` 非法 | `js_cron_parse_field` 同规则；星号分支忽略额外连字符与上游一致，非星号多于两个连字符报错 |
| 名称 | 月份 jan–dec、星期 sun–sat，大小写不敏感 | `JS_CRON_MONTH_NAMES`/`JS_CRON_DOW_NAMES` + `eq_ignore_ascii_case` |
| starBit OR/AND | dom 或 dow 含 starBit 时 `domMatch && dowMatch`，否则 `domMatch || dowMatch` | `JsCronSchedule::day_matches` 同逻辑 |
| next 算法 | `Truncate(sec)+1s` 起始；月/日/时/分/秒递增与回绕；`truncated` 只置一次；5 年上限 | `next_after` 逐字段同序，`js_cron_add_one_month` 复刻 AddDate 日期归一化，`year_limit=year+5` |
| 预定义别名 | `@yearly`/`@annually`→`0 0 0 1 1 *`；`@monthly`→`0 0 0 1 * *`；`@weekly`→`0 0 0 * * 0`；`@daily`/`@midnight`→`0 0 0 * * *`；`@hourly`→`0 0 * * * *` | `js_parse_schedule_pattern` 同映射 |
| 时区 | `parseMsgSchedule` 的 cron 接受 `loc`；`@at`/`@every` 拒绝时区；cron 无时区默认 UTC | 候选仅支持 UTC（无头或 UTC 头）；`@at`/`@every` 拒绝时区头；其他 IANA zone 在 header 校验处 10223（边界） |
| 无效/禁用 | 解析失败在允许时 10189；`allowMsgSchedules=false` 优先返回 10188 | `valid` 检查与 `!allow_schedules` 分支；S184E–K 验证 |
| 重复调度状态 | 目标 `Nats-Schedule-Next` 为下一次时间戳，`trackMsgSchedule` 更新 scheduler；调度消息保留 | `js_schedule_repeat_result` 与最新目标推导；非 purge 不清除调度 subject；S183/S184 一致 |

## 7. 验证

官方 async-nats 0.53.0（1 个 normalized event，memory stream，raw CREATE，request 发布，typed `get_raw_message`，STREAM.INFO 轮询）：

- **A（S184A，cron 重复触发）**：CREATE `S184A` subjects `s184a.>`、memory、`allow_msg_schedules=true`；发布 `s184a.jobs`（`Nats-Schedule: */2 * * * * *`、target `s184a.work`、`X-Keep: cron`、payload `cron-tick`）→ PubAck seq1。等待首次目标（last_seq≥2 且 messages=2）后读取 seq2：subject `s184a.work`、payload `cron-tick`、`X-Keep: cron`、`Nats-Scheduler: s184a.jobs`、`Nats-Schedule-Next` 为 `timestamp`（可解析 RFC3339）、无 `Nats-Schedule`/`Nats-Rollup`/`Nats-TTL`；等待第二次目标（last_seq≥3 且 messages=3）后读取 seq3 同形态；seq1 仍为调度（`Nats-Schedule` 为 cron 表达式、target `s184a.work`、`Nats-Rollup: sub`、payload `cron-tick`、`X-Keep: cron`）；STREAM.INFO **messages=3 first=1 last=3**。
- **B（S184B，`@yearly` 别名）**：CREATE `S184B`、allow true；发布 `@yearly` target `s184b.work` payload `yearly`；存储 seq1 的调度类型为 alias、`Nats-Rollup: sub`、target `s184b.work`、payload `yearly`、无 Next；STREAM.INFO messages=1。
- **C（S184C，命名月份字段）**：CREATE `S184C`、allow true；发布 `0 0 0 1 jan *` target `s184c.work` payload `jan`；存储 seq1 为 cron、`Nats-Rollup: sub`、target `s184c.work`；messages=1。
- **D（S184D，UTC 时区头）**：CREATE `S184D`、allow true；发布 `0 0 12 * * *`、`Nats-Schedule-Time-Zone: UTC`、target `s184d.work` payload `tz`；存储 seq1 为 cron、`nats_schedule_time_zone=UTC`、`Nats-Rollup: sub`；messages=1。
- **E/F/G/H/I（无效 cron）**：`* * * * *`（5 字段）、`60 * * * * *`（秒越界）、`0 0 0 * * 7`（dow 越界）、`*/0 * * * * *`（step 0）、`0 0 0 31 4 *`（April 31 不可达/5 年上限）均返回 `400/10189 message schedules pattern is invalid`，messages=0。
- **J/K（禁用优先级）**：`allow_msg_schedules=false` + 有效 `0 0 * * * *`（J）或无效 `* * * * *`（K）均返回 `400/10188 message schedules is disabled`，messages=0。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部比较字段一致。
- **lib 单测**：`cron_schedule_parser_and_next_match_upstream_vectors` 使用 Go 1.27.5 直接运行上游 `server/cron.go` 生成的 26 组 next-time 向量 + 7 组别名向量（含秒/分/时/日/月/星期、范围、步长、逗号、名称、`?`/starBit OR/AND、闰年、跨年、分数秒截断），并断言 4 种解析错误、April 31 5 年不可达与 @at/@every 时区拒绝；lib 79→80。
- **托管CI核验**：v0.547.0 原生 Windows `main` run 53010052057、标签 `v0.547.0` run 53010060087 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S184 及全部 593 项测试。

## 8. 边界

- 仅验证单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed `get_raw_message`、STREAM.INFO 轮询；S184 未创建消费者；仅实现/验证 UTC cron（无时区头或 `Nats-Schedule-Time-Zone: UTC`）；**非 UTC IANA 时区与 DST 未实现**（候选无 tzdb，非 UTC zone 仍返回 10223），预定义别名与六字段 cron 均已实现。
- cron 的 next 算法用 Go 生成向量单测覆盖完整字段语法/日期遍历/5 年上限，但官方进程差分仅运行 `*/2 * * * * *`、`@yearly`、`0 0 0 1 jan *`、`0 0 12 * * *`+UTC 及 5 种无效/不可达模式；未对分钟/小时/日/月/年实际跨度的真实触发等待、DST 切换、系统时钟跳变、半秒/边界取整、极大年份/duration 溢出、多个 cron 并发/交错、source 在重复触发间更新、目标被 TTL/PURGE/DELETE/limits/rollup 删除后的状态、调度 subject 移除、file 存储/重启、时间轮/`sched.db` 持久化、消费者/ack 策略、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者。
- 候选仍以 10ms 全流扫描 + 最新目标消息推导替代上游 `MsgScheduling` 时间轮，真实 `Nats-Schedule-Next` 绝对时间未逐字比较；目标消失、重启恢复与性能/延迟特征不同。
- 其余 S183–S143 调度与 JetStream 边界、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
