# S78 默认等待模式的队列组 stall 规划

**范围**：v0.443.0。上游依据：`server/client.go:deliverMsg` 对 queue group 选中
目标同样检查 `out.stc`，在未启用 `NoFastProducerStall` 时调用 `stalledWait`；
队列组只向一个成员投递，若该成员关闭或投递失败才尝试下一成员。候选在 S75/S76
中默认等待只预检 plain subscription；本增量把默认等待扩展到 queue group：
`Sublist::preview_match` 使用纯 `compute_match` 预览匹配，不增加 matches、
cache_hits，不写缓存、不改 genid；`State::stall_plan` 对 preview 的每个 psub
收集停滞目标，并对每个 qsub group 只抽取一次 `fastrand` 起点，按实际投递顺序
跳过缺失订阅、echo 禁止的发送者自身和目标权限拒绝的候选；选中首个可投递成员时，
若其 `stall_snapshot()` 存在则加入等待列表，然后停止该组，否则直接停止该组。
`publish_with_responders` 接收同一组 `QueueChoice {group, start}`，按 group 内容
查找并复用预选起点，避免等待前后重新随机选到另一成员；若订阅集合变化导致 group
不再匹配，则退回现场随机选择。默认等待仍只由 CLIENT `PUB`/`HPUB` 触发，内部
`publish_internal_reply`/`deliver_js_message` 不等待。`no_fast_producer_stall=true`
仍跳过等待并由 `deliver` 丢弃停滞目标，队列组继续下一候选。

| 上游 | nats-rs |
|---|---|
| `deliverMsg` 对选中 qsub 目标执行 `stalledWait` | `State::stall_plan` 预选每队列组目标并收集其 gate |
| 队列组随机选一个成员，失败/关闭才换下一个 | 一次 `fastrand` 起点；计划阶段按相同跳过规则找首个可投递成员，实际投递复用 `QueueChoice.start` |
| `acc.sl.Match` 的统计/缓存副作用 | `Sublist::preview_match` 纯预览，不改变 matches/cache_hits/cache/genid |
| `NoFastProducerStall` 对选中目标不等待并返回 false | S76 的 `drop_if_stalled` 仍在 `deliver` 中处理，qsubs 继续下一候选 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["慢消费者使用队列订阅 slow workers"] --> B["发布者发送 880x64KiB"]
    B --> C["队列组只有一个成员，outbound 超过 75%"]
    C --> D["gate 建立"]
    D --> E["下一次发布为队列组预选该成员"]
    E --> F["检测 gate，等待 2ms/5ms"]
    F --> G["实际投递复用同一成员"]
    G --> H["慢消费者 stalls 与 /varz.stalled_clients 增加"]
    B --> I["flush 完成"]
    I --> J["open /connz 显示 stalls 非零、pending 超 75%"]
    C --> K["慢消费者关闭"]
    K --> L["关闭记录 stalls 非零"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["CLIENT PUB/HPUB 且 no_fast=false"] --> B["State::stall_plan 使用 preview_match"]
    B --> C["遍历 psubs，收集有 gate 的目标"]
    B --> D["遍历每个 qsub group"]
    D --> E["fastrand 抽取一次 start，保存 QueueChoice"]
    E --> F["按 start 轮转候选，跳过缺失/echo 禁止/权限拒绝"]
    F --> G{"候选可投递?"}
    G -- "是" --> H{"候选有 stall gate?"}
    H -- "是" --> I["加入 StallWait 并停止该组"]
    H -- "否" --> J["停止该组，无等待"]
    G -- "否" --> F
    C --> K["释放状态锁"]
    I --> K
    J --> K
    K --> L["stall_fast_producer 等待，2ms/5ms、10ms 预算"]
    L --> M["重新取状态锁并 publish_client_message"]
    M --> N["按相同 group/start 选择成员并投递"]
    N --> O["目标仍停滞则记录 stalls/stalled_clients"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["subject"] --> B["Sublist.preview_match"]
    B --> C["psubs 列表"]
    B --> D["qsubs: Vec<Vec<sub_id>>"]
    D --> E["每 group 一次 fastrand → QueueChoice{group,start}"]
    C --> F["psub StallWait 列表"]
    E --> G["选中候选的 gate"]
    G --> F
    F --> H["stall_fast_producer"]
    E --> I["publish_with_responders 的 qsub_choices"]
    I --> J["实际 group 按 choice.group 查找 start"]
    J --> K["选同一成员投递"]
    H --> L["目标 stalls 与服务端 stalled_clients"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant P as 发布者 CLIENT
    participant S as nats-server v2.15.4
    participant Q as 慢队列订阅者 CLIENT
    participant M as /varz 与 /connz
    P->>S: SUB slow workers / PUB slow x 880
    S->>Q: queueOutbound，pending 超 75% 后建立 out.stc
    P->>S: 后续 PUB
    S->>S: 选定 queue group 成员 Q
    S->>Q: deliverMsg 检测 out.stc
    S->>S: Q.stalls++，服务端 stalled_clients++
    S->>S: stalledWait 2ms/5ms，单 readLoop 最多 10ms
    S->>Q: 等待后继续投递
    P->>S: PING / flush
    M->>S: GET /varz 与 /connz
    S-->>M: stalled_clients>0，Q.stalls>0，pending>75%，slow_consumers=0
    Q-->>S: 关闭
    M->>S: GET /connz?state=closed&user=slow
    S-->>M: 关闭记录 stalls>0
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant P as 发布者 CLIENT
    participant S as nats-rs
    participant Q as 慢队列订阅者 CLIENT
    participant M as /varz 与 /connz
    P->>S: SUB slow workers / PUB slow x 880
    S->>Q: send 入队，StallGate 在 pending 超 75% 后建立
    P->>S: 后续 PUB
    S->>S: stall_plan: preview_match + 每 group 一次 start
    S->>S: 选中 Q，记录 StallWait 与 QueueChoice
    S->>S: 释放状态锁，stall_fast_producer 等待 2ms/5ms
    S->>S: publish_with_responders 复用同一 QueueChoice.start
    S->>Q: 等待后继续投递
    P->>S: PING / flush
    M->>S: GET /varz 与 /connz
    S-->>M: stalled_clients>0，Q.stalls>0，pending>75%，slow_consumers=0
    Q-->>S: 关闭
    S->>S: finalize_closed_client 快照 stalls
    M->>S: GET /connz?state=closed&user=slow
    S-->>M: 关闭记录 stalls>0
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成 `queue_group_stall_gate_matches_reference_nats_server`。
  复用 S75 慢消费者场景（max_payload=65536、max_pending=67108864、
  write_deadline=60s、socket2 接收缓冲 128、880×64KiB），慢客户端发送
  `SUB slow workers 1`，队列组仅一个成员；发布者发送到 `slow`。
- 3 个 normalized events 与官方 nats-server v2.15.4 Windows 进程一致：初始
  `/varz` 的 `stalled_clients=0`；发布后 `/varz` 为 `stalled_clients>0`、
  `slow_consumers=0`，`/connz` 中慢消费者 `stalls>0`、pending 超 75%，发布者无
  stalls；关闭慢消费者后 `/connz?state=closed&user=slow&auth=1` 记录
  `stalls>0`。候选 S75 默认等待原先只预检 plain psub，本场景会没有 stall；S78
  规划后与官方一致。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s477-runtime`，无 WSL/Kiri；结果：Rust
  **477 passed / 0 failed**，lib **71**，WebSocket **44**，参考差分
  **320 passed / 0 failed，928 normalized events**，78 场景 / 390 图。证据在
  `artifacts/verification/v0.443.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.443.0`
  （4,206,592 字节）。
- 托管 CI 原生 Windows `main` run 52261441543、标签 `v0.443.0` run
  52261449684 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 官方差分只覆盖队列组单成员；代码对多成员组保存一次随机起点并复用，但计划阶段
  与实际发布之间若发生订阅插入/删除，`QueueChoice.group` 失配时会回退现场随机，
  可能重新选择其他成员；权限变化、发送队列关闭等竞态同样可能使计划目标与最终
  目标不同。这与上游“锁内选定并立即检查”的严格原子性仍有差距。
- `preview_match` 只用于 stall 规划；实际发布仍走原有 L1/sublist `match_subject`
  统计与缓存逻辑。计划阶段跳过缺失订阅、echo 禁止的发送者自身与目标权限拒绝候选，
  但不发送 frame，因此无法预知 `tx.send` 失败等写侧竞态。
- 内部 `publish_internal_reply`、`deliver_js_message`、system/route/leaf/gateway
  投递仍不执行默认 stall 等待；no_fast_producer_stall 的 qsub 丢弃路径保持 S76。
- 其余慢消费者 P0（account slow stats、日志恢复（S80 补齐）、其他 listener）与 Connz 剩余
  字段未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、
  集中重构、性能 A/B 后置门禁不启动。
