# S188 JetStream 消息调度状态的文件快照持久化与重启恢复

**范围**：v0.551.0。修复 S186/S187 记录的文件边界：`schedule_next`（`Active`/`Removed`）此前仅存在内存，file stream 的自定义快照只保存消息与消费者状态，重启后映射为空，扫描回退会把“目标删除后保留的下一时间”和“取消消息删除后已移除的调度”恢复成旧时间并重新触发。S188 将调度状态写入自定义 file snapshot，在载入时恢复，旧快照通过缺省字段兼容。修复后 `@every` 目标删除后的下一到期与普通取消后的移除状态在 file 重启后均与 nats-server v2.15.4 一致。

- **上游依据**：`filestore.go` 的 `writeMsgSchedulingState` 把 `MsgScheduling.schedules` 编码为 `msgs/sched.db`，stamp 为 `LastSeq + 1`；`recoverMsgSchedulingState` 解码后从 stamp 起线性扫描并逐条 `trackMsgSchedule`。`removeSubject`/取消不产生独立 tombstone，而是通过更晚的 sched.db stamp 表示“旧消息不再重放”；完整索引写入只在强制 `forceWriteFullState`、关闭、compact/full purge 等路径发生，带 subject filter 的 `PurgeEx` 不强制写。候选自定义快照不实现上游 `sched.db` 二进制格式，而是保存等价的每 subject 状态。
- **候选实现**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：`PersistedFileStream` 新增 `#[serde(default)] schedule_next: Vec<PersistedFileScheduleState>`；每项为 `{subject, next}`，`Active` 写 RFC3339 时间戳、`Removed` 写 `null`。保存时只保留当前消息中仍存在 `Nats-Schedule` 消息的 subject，按 subject 排序；载入时 `Removed` 恢复为 `JsScheduleState::Removed`，可解析时间恢复为 `Active`，旧快照缺失字段则映射为空并继续使用既有回退扫描。载入/新建流时不再强制清空调度状态；`js_fire_due_schedules` 对 `Active` 使用保存时间、`Removed` 跳过、缺失才回退。
- **结果**：S188A file stream `S188A`（`@every 8s`、target `s188a.work`）先存两条哑消息 seq1/seq2，再存调度 seq3；首目标 seq4；`STREAM.PURGE {"seq":3}` 压缩 seq1/seq2（purged=2），流 messages=2/first=3/last=4；删除目标 seq4 后为 **messages=1/first=3/last=4**。重启后立即与 500ms 后均为 **messages=1/first=3/last=4**；原定下一到期生成目标 seq5，最终 **messages=2/first=3/last=5**。S188B 先存哑消息 seq1/seq2、调度 seq3（`@every 2s`、target `s188b.work`）、普通取消 seq4；删除 seq4、压缩 seq3 后为 **messages=1/first=3/last=4**；重启后立即、500ms、等待 S188A 下一目标后及额外 2500ms 均为 **messages=1/first=3/last=4**，不触发。

## 1. 业务流程图

```mermaid
flowchart LR
    A["file stream 存储调度消息；schedule_next=Active(next)"] --> B["首次目标到期；更新 Active(next2)"]
    B --> C["删除目标消息；状态仍为 Active(next2)"]
    C --> D["通过无关消息 compact 强制完整索引写入（测试 checkpoint）"]
    D --> E["关闭并重启 file server"]
    E --> F{"自定义快照是否恢复调度状态？"}
    F -- "修复后候选：是" --> G["载入 Active(next2)；重启后不立即补发，原定 next2 到期生成目标"]
    F -- "修复前候选：否" --> H["映射为空；回退初始到期（过去）→ 重启后立即补发"]
    I["普通取消消息删除后 Removed 状态"] --> J["checkpoint 后重启"]
    J --> K{"Removed 是否持久化？"}
    K -- "修复后：是" --> L["重启后继续跳过，不触发"]
    K -- "修复前：否" --> M["回退初始到期 → 复活触发"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_store_message 更新 schedule_next（Active/Removed）"] --> B["persist_file_streams → PersistedFileStream"]
    B --> C["收集当前含 Nats-Schedule 消息的 subject 集合"]
    C --> D["过滤 schedule_next；Active 格式化 RFC3339，Removed→null"]
    D --> E["按 subject 排序写入 JSON 快照"]
    F["重启 load_file_snapshot"] --> G{"旧快照含 schedule_next 字段？"}
    G -- "否（旧版本）" --> H["serde(default) → 空映射；保留回退扫描"]
    G -- "是" --> I["null → Removed；时间 → Active；无法解析则跳过"]
    I --> J["JsStream.schedule_next 恢复"]
    J --> K["js_fire_due_schedules：Active 用保存时间；Removed 跳过；缺失回退"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["S188A：哑消息 seq1/seq2 → 调度 seq3（@every 8s、target s188a.work）"] --> B["首目标 seq4（目标形态、Next=timestamp）"]
    B --> C["STREAM.PURGE seq=3 → purged=2；messages=2/first=3/last=4"]
    C --> D["DELETE seq4 → messages=1/first=3/last=4"]
    D --> E["重启 → 立即/500ms 均 1/3/4；原定 next 生成 target seq5 → 2/3/5"]
    F["S188B：哑消息 seq1/seq2 → 调度 seq3（@every 2s、target s188b.work）→ 普通取消 seq4"] --> G["DELETE seq4 + PURGE seq=3 → messages=1/first=3/last=4"]
    G --> H["重启 → 立即/500ms/等待 A 后/额外 2500ms 均 1/3/4，不触发"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant F as fileStore/MsgScheduling
    C->>N: 存储调度 seq3（@every 8s）
    F->>F: scheduling.add(seq3, next1)
    N->>F: next1 到期存储目标 seq4；update(next2)
    C->>N: STREAM.PURGE.S188A seq=3（compact）
    N->>F: 删除 seq1/seq2；forceWriteFullState → index.db + sched.db（Active next2）
    C->>N: STREAM.MSG.DELETE.S188A seq4
    N->>F: 删除目标；不修改 sched.db 中的 next2
    Note over N,F: 进程停止后以同一 store 重启
    F->>F: recover sched.db；stamp=5 > LastSeq=4，不重放 seq3
    F->>F: next2 到期；存储目标 seq5；state 2/3/5
    Note over C,F: S188B 中取消后的空 schedules 也随 forceWriteFullState 写入 sched.db
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant M as js_store_message
    participant S as JsStream.schedule_next
    participant P as persist_file_streams
    participant L as load_file_snapshot
    C->>M: 存储调度 seq3（@every 8s）
    M->>S: Active(next1)
    M->>P: 消息/API 后持久化快照
    M->>S: 首目标 seq4 的 Next → Active(next2)
    C->>M: STREAM.PURGE seq=3（compact）
    M->>P: 快照保存 Active(next2)（仅保留仍含调度消息的 subject）
    C->>M: DELETE 目标 seq4
    M->>S: 不修改 Active(next2)
    M->>P: 保存 Active(next2)
    Note over P: 重启
    L->>S: 恢复 Active(next2)
    C->>M: 普通取消 seq4 删除后 Removed
    M->>P: 保存 {"subject": ..., "next": null}
    L->>S: 重启恢复 Removed → 扫描跳过
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| 调度状态载体 | `MsgScheduling` map；file 写 `sched.db`，含 stamp=LastSeq+1 | 内存 `JsStream.schedule_next` + 自定义 JSON snapshot 的 `schedule_next` 数组 |
| 活动调度 | sched.db 编码 subject/ts/seq | `Active(OffsetDateTime)` → RFC3339 字符串 |
| 取消/移除 | `removeSubject`；sched.db 只保存活动项，stamp 负责阻止旧消息重放 | `Removed` → JSON `null`；载入后扫描遇到即跳过 |
| 旧状态兼容 | sched.db 不存在/旧 stamp 时线性扫描重建 | 旧 snapshot 无字段 → `serde(default)` 空映射；保留回退 |
| 写入时机 | 周期 `writeFullState`、graceful close、forceWriteFullState（compact/purge 等） | 消息发布、API、调度触发后立即 `persist_file_streams`；写入失败重试 |
| 重启恢复 | recover sched.db，再从 stamp 起逐条 track | 载入对象并解析 Active/Removed |
| 文件格式 | nats-server 二进制 filestore（`index.db`/`sched.db`/blocks） | 候选自定义 `nats-rs-state-v1.json`，非上游格式 |

## 7. 验证

官方 async-nats 0.53.0（1 个 normalized event，file stream，raw CREATE，request 发布，typed `get_raw_message`，STREAM.INFO 轮询，raw `STREAM.MSG.DELETE`，raw `STREAM.PURGE`，候选与参考各启动两次使用同一 `store_dir`）：

- **S188A（`@every 8s` 目标删除后 file 重启）**：CREATE `S188A` subjects `s188a.>`、`storage:file`、`allow_msg_schedules=true`；发布 `s188a.keep1` seq1、`s188a.keep2` seq2，再发布 `s188a.jobs`（`@every 8s`、target `s188a.work`、X-Keep every、payload job）→ seq3；等待首目标（messages=4、last_seq≥4）并读取 seq4（subject `s188a.work`、payload job、Nats-Scheduler `s188a.jobs`、Next=timestamp）。发送 `STREAM.PURGE.S188A` `{"seq":3}` → purged=2，流 **messages=2/first=3/last=4**；`STREAM.MSG.DELETE.S188A` seq4 后 **messages=1/first=3/last=4**。停止并以同一 store 启动第二阶段：立即与 500ms 后均 **messages=1/first=3/last=4**；等待原定下一到期后读取 seq5（目标形态），最终 STREAM.INFO **messages=2/first=3/last=5**。
- **S188B（`@every 2s` 取消后 file 重启）**：CREATE `S188B` subjects `s188b.>`、`storage:file`、allow true；发布哑消息 seq1/seq2，再发布 `s188b.jobs`（`@every 2s`、target `s188b.work`、X-Keep cancelled、payload job）→ seq3；向 `s188b.jobs` 发布普通取消 seq4（payload cancel、无调度头），读取 seq4 确认普通消息形态；`STREAM.MSG.DELETE.S188B` seq4 → seq4 删除；`STREAM.PURGE.S188B` `{"seq":3}` → purged=2，流 **messages=1/first=3/last=4**。重启后立即与 500ms 后均 **messages=1/first=3/last=4**；等待 S188A 下一目标后与额外 2500ms 后仍为 **messages=1/first=3/last=4**，无新目标。
- **测试 checkpoint 说明**：上游 file `sched.db` 只在 forceWriteFullState/关闭等路径写入；S188 使用公开 API 的 compact 触发完整索引写入，确保 `sched.db` 在测试进程停止前落盘，同时保留调度 seq3。候选在每次消息/API 操作后立即写自定义快照。测试进程按现有参考差分惯例终止，未实现上游进程崩溃时的 2 分钟脏索引窗口。
- **敏感性验证**：临时把快照载入改为 `schedule_next: HashMap::new()`（仅用于验证测试有效性）后运行 S188，立即出现 `a_after_restart`、`a_after_restart_quiet`、`b_final_state` 差异（候选重启后提前补发）；恢复载入后差分通过。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部比较字段一致。
- **托管CI核验**：v0.551.1 原生 Windows `main` run 53039740090、标签 `v0.551.1` run 53039748510 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S188 及全部 597 项测试。v0.551.0 主分支 run 53036158572 成功，标签 run 53036167628 在既有 S115 pause 测试窗口失败，已由 v0.551.1 修复。

## 8. 边界

- 仅验证单机、单账户 `$G`、file stream、raw CREATE、官方 async-nats request、typed `get_raw_message`、STREAM.INFO 轮询、raw `STREAM.MSG.DELETE`/`STREAM.PURGE`；仅 `@every 8s` 与 `@every 2s`、单流单调度、一次重启；未组合消费者、source/TTL/rollup/limits。
- 未验证：cron 的 file/重启、`@at` 的 file/重启、目标被 TTL/PURGE/limits/rollup 删除后的重启、取消与替换调度交错、首次触发前取消、调度消息本身删除、多个调度并发、错过周期/长暂停、时钟跳变、DST/非 UTC、极大 duration/溢出、`STREAM.UPDATE` 切换、重启后的消费者交付、连续多次重启、集群/复制。
- 候选快照不是上游 filestore 格式：不读写 `index.db`/`sched.db`/`.blk`，不实现上游 `trackMsgSchedule` 的完整 per-block `schedules` 计数、THW、`inflight`、2 分钟脏索引窗口或强制/延迟写入阈值；因此进程崩溃窗口内的表现可能与上游不同，只在显式 checkpoint/正常操作的快照语义上对齐。
- 自定义快照为兼容旧版本保留 version 1，`schedule_next` 为可选字段；旧快照无该字段时仍按既有回退扫描，不保证旧版本已经丢失的调度状态可恢复。快照仅保存当前仍含 `Nats-Schedule` 消息的 subject，调度消息本身被删除后对应状态不再持久化。
- 其余 S187–S143 调度与 JetStream 边界、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
