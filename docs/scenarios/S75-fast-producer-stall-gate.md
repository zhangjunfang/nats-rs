# S75 Fast producer stall gate 与 stalls 监控

> 历史说明：本文记录 v0.440.0 当时实现；S78 将默认等待的目标规划重构为
> `State::stall_plan` 与 `QueueChoice`，S76 的 no_fast 丢弃路径保持。文中的
> `psub_stall_targets` 为当时名称，其余行为边界按当时版本理解。

**范围**：v0.440.0。上游依据：`server/client.go` 的
`stallClientMinDuration=2ms`、`stallClientMaxDuration=5ms`、
`stallTotalAllowed=10ms`；`queueOutbound` 在 `c.out.pb > c.out.mp/4*3` 且
`c.out.stc == nil` 时创建 stall channel；`deliverMsg` 对 CLIENT producer 且目标
`out.stc != nil` 时调用 `client.stalledWait(c)`，默认等待 channel 关闭或超时
（`pb >= mp` 用 5ms，否则 2ms，producer 单次 readLoop 累计最多 10ms）。
`stalledWait` 给**慢消费者**的 `stalls` 和服务端 `stalls` 各加 1。
`flushOutbound` 在写完本次 attempted 或 `pb < mp/4*3` 时关闭并清空 stall
channel；连接关闭时也立即关闭。`monitor.go` 把客户端 `stalls` 投影为
`/connz[].stalls`（零值省略），把服务端累计值投影为
`/varz.stalled_clients`（始终输出）；`saveClosedClient` 的 `ConnInfo.fill`
也会快照 `Stalls`。上游另有 `no_fast_producer_stall` 选项，启用时对已停滞目标
直接不交付而不是等待。

候选实现：`ClientShared` 新增 `stalls: AtomicU64`、
`stalled_clients: Arc<AtomicU64>` 与 `stall_gate: Mutex<Option<Arc<StallGate>>>`。
`send` 在成功入队后、pending 严格超过 `max_pending/4*3` 时建立 watch gate；
`write_loop` 在 pending 降到阈值以下或退出时关闭 gate；慢消费者/写截止关闭路径
也会关闭 gate。CLIENT 的 `PUB`/`HPUB` 在取得状态锁前对匹配的 plain
subscription 目标预检 gate，释放状态锁后调用 `stall_fast_producer` 等待：上限
10ms/readLoop buffer、2ms 或 5ms/目标，成功后给目标的 `stalls` 与
`stalled_clients` 加 1。`/connz` 开放/关闭记录在非零时输出 `stalls`，
`/varz.stalled_clients` 读取服务端累计值；`ClosedClientRecord` 在 finalize 时
快照 `stalls`。

| 上游 | nats-rs |
|---|---|
| `stallClientMinDuration` / `stallClientMaxDuration` / `stallTotalAllowed` | `stall_fast_producer` 的 2ms/5ms/10ms 常量与 per-read-buffer 预算 |
| `queueOutbound` 的 `pb > mp/4*3` gate 建立 | `ClientShared::maybe_open_stall_gate`，`send` 入队成功后检查 |
| `deliverMsg` / `stalledWait` | CLIENT `PUB`/`HPUB` 的 `psub_stall_targets` 预检与异步 gate 等待 |
| `flushOutbound` gate 关闭 | `write_loop` 的 `maybe_close_stall_gate`、退出关闭与慢消费者关闭路径 |
| `client.stalls` / `s.stalls` | `stalls` / `stalled_clients` 原子计数；`/connz.stalls`、`/varz.stalled_clients` |
| `saveClosedClient` 的 `ConnInfo.Stalls` | `ClosedClientRecord.stalls` 快照与关闭记录投影 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员设置 max_pending 64MiB"] --> B["慢消费者订阅 slow 后停止读取"]
    B --> C["发布者连续发送 880x64KiB"]
    C --> D["慢消费者 outbound 超过 75% 阈值"]
    D --> E["建立 stall gate"]
    E --> F["后续发布在投递前等待"]
    F --> G["慢消费者 stalls 增加"]
    F --> H["/varz.stalled_clients 增加"]
    C --> I["发布者 flush 完成"]
    I --> J["/connz 显示慢消费者 pending 超过 75% 且 stalls 非零"]
    B --> K["慢消费者关闭"]
    K --> L["关闭记录保留 stalls 非零"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["ClientShared.send 成功入队"] --> B{"pending > max_pending/4*3 ?"}
    B -- "是" --> C{"已有 gate ?"}
    C -- "否" --> D["创建 StallGate，closed=false"]
    C -- "是" --> E["保持现有 gate"]
    B -- "否" --> F["保持无 gate"]
    D --> G["PUB/HPUB 匹配 plain subscription"]
    G --> H{"目标 gate 存在且非慢消费者?"}
    H -- "否" --> I["正常发布"]
    H -- "是" --> J["目标 stalls++，服务端 stalled_clients++"]
    J --> K["等待 gate 关闭或 2ms/5ms；累计预算 10ms"]
    K --> I
    F --> I
    I --> L["write_loop 写 socket 并扣减 pending"]
    L --> M{"pending < 75% 或写循环结束?"}
    M -- "是" --> N["关闭 gate，唤醒等待者"]
    M -- "否" --> L
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["max_pending"] --> B["75% 阈值"]
    C["ClientShared.send 的 pending"] --> D["StallGate 打开条件"]
    B --> D
    D --> E["Arc<StallGate> / watch closed"]
    F["State 匹配 plain subscription"] --> G["psub_stall_targets"]
    E --> G
    G --> H["stall_fast_producer 等待"]
    H --> I["目标 ClientShared.stalls"]
    H --> J["ServerShared.stalled_clients"]
    I --> K["/connz.stalls"]
    J --> L["/varz.stalled_clients"]
    I --> M["ClosedClientRecord.stalls"]
    M --> N["关闭记录 /connz[].stalls"]
    O["write_loop 扣减 pending"] --> P["maybe_close_stall_gate"]
    P --> E
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant P as 发布者 CLIENT
    participant S as nats-server v2.15.4
    participant L as 慢消费者 CLIENT
    participant M as /varz 与 /connz
    P->>S: PUB slow x 880
    S->>L: queueOutbound，pending 超过 75%
    L->>L: out.stc 创建
    P->>S: 后续 PUB
    S->>L: deliverMsg 检测 out.stc
    S->>S: 慢消费者 stalls++，服务端 stalled_clients++
    S->>S: stalledWait 2ms 或 5ms，单 readLoop 最多 10ms
    S->>L: 继续投递
    P->>S: PING / flush
    S->>P: PONG
    M->>S: GET /varz 和 /connz
    S-->>M: stalled_clients 非零；慢消费者 stalls 非零且 pending 超过 75%
    L-->>S: 连接关闭
    S->>S: ConnInfo.Stalls 快照保存
    M->>S: GET /connz?state=closed
    S-->>M: 慢消费者关闭记录 stalls 非零
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant P as 发布者 CLIENT
    participant S as nats-rs
    participant L as 慢消费者 CLIENT
    participant M as /varz 与 /connz
    P->>S: PUB slow x 880
    S->>L: send 入队，pending 超过 75%
    L->>L: maybe_open_stall_gate 创建 StallGate
    P->>S: 后续 PUB
    S->>S: psub_stall_targets 预检 gate
    S->>S: 目标 stalls++，服务端 stalled_clients++
    S->>S: 释放状态锁后等待 gate/2ms/5ms，预算 10ms
    S->>L: publish_client_message 投递
    P->>S: PING / flush
    S->>P: PONG
    M->>S: GET /varz 和 /connz
    S-->>M: stalled_clients 非零；慢消费者 stalls 非零且 pending 超过 75%
    L-->>S: 连接关闭
    S->>S: finalize_closed_client 快照 stalls
    M->>S: GET /connz?state=closed
    S-->>M: 慢消费者关闭记录 stalls 非零
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成 `fast_producer_stall_gate_matches_reference_nats_server`。
  配置 `max_payload=65536`、`max_pending=67108864`、`write_deadline="60s"` 与
  slow/pub 两个用户；`socket2` 慢消费者接收缓冲 128 字节，读完 PONG 后停止读取；
  官方 async-nats 发布者连续发送 880×64KiB 后 flush。
- 3 个 normalized events：初始 `/varz`（`stalled_clients=0`、`slow_consumers=0`）；
  发布后 `/varz` 与 `/connz?auth=1`（`slow_consumers=0`、`stalled_clients>0`、
  慢消费者 `stalls>0` 且 `pending_bytes>max_pending/4*3`，发布者无 stalls/pending
  低于阈值）；关闭慢消费者后
  `/connz?state=closed&user=slow&auth=1`（慢消费者关闭记录 `stalls>0`）。
  官方 nats-server v2.15.4 Windows 进程与候选一致。stall 次数本身受调度影响，
  归一化只比较零/非零与阈值关系；候选单次运行观察到的计数可能少于官方。
- 新增 lib 单测 `server::tests::stall_gate_opens_above_three_quarters_and_closes_below`，
  验证阈值严格 `>` 建立、恰好 75% 不建立、`<75%` 关闭且 watch gate 状态更新。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s473-runtime`，无 WSL/Kiri；结果：Rust
  **473 passed / 0 failed**，lib **70**，WebSocket **41**，参考差分
  **317 passed / 0 failed，920 normalized events**，75 场景 / 375 图。证据在
  `artifacts/verification/v0.440.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.440.0`
  （4,193,792 字节）。
- 托管 CI 原生 Windows `main` run 52238180626、标签 `v0.440.0` run
  52238187978 均 `completed successfully`（无 WSL/Kiri）。
- v0.440.1 为 CI 测试稳定性补丁，仅扩大 S65/monitor 差分等待窗口并改进失败注解，
  S75 事件内容与生产代码不变；本机构建 `nats-rs 0.440.1`（4,196,864 字节），
  托管 CI `main` run 52243242624 与标签 `v0.440.1` run 52243249938 均成功。

## 7. 边界

- 仅实现默认 stall：CLIENT producer 的普通 `PUB`/`HPUB` 对 plain subscription
  目标预检 gate；队列组目标的随机选择、JetStream 内部/ACK 投递、system/route/
  leaf/gateway 触发的投递未纳入 stall 等待。S75 时 `no_fast_producer_stall` 选项尚未解析（后续由 S76 补齐），
  上游启用时“对停滞目标直接不交付”的行为未实现。
- gate 打开/关闭按 75% 阈值与 pending 回落实现；上游 `flushOutbound` 在“本次
  attempted 全部写完”时也会关闭 gate，候选主要由 pending 回落到 `<75%` 或写循环
  结束时关闭，极端分批/内核缓冲差异下释放时机可能不同。
- stall 等待在释放全局状态锁后、实际 `publish_client_message` 前执行，避免阻塞其他
  客户端；这是候选并发架构下的等价子集，不保证与 Go 锁内等待在连接关闭/退订竞态上逐
  指令相同。每次 2ms/5ms 与单 readLoop buffer 10ms 预算采用 tokio 计时。
- 官方差分只比较 `stalls`/`stalled_clients` 是否非零、pending 是否超过 75% 与
  `slow_consumers=0`，不比较计时精度或具体停滞次数；未覆盖无任何 stall 时
  `stalls` 字段省略之外的详细 JSON 顺序。
- 未实现 `/connz` name_tag/account/mqtt_client/filter_subject/jwt 等其余字段；
  其余慢消费者 P0（account slow stats、其他 listener 类型、S75 时 stdout/日志恢复等（S80 补齐慢消费者通知与重试恢复））未完成；
  **不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、
  性能 A/B 后置门禁不启动。
