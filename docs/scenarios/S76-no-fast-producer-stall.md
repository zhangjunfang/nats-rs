# S76 no_fast_producer_stall 丢弃停滞目标

> 历史说明：S76 时默认等待仅处理 plain psub；S78 补齐队列组等待并重构为
> `State::stall_plan`/`QueueChoice`，S76 的 no_fast 丢弃路径保持。文中的
> `psub_stall_targets` 为当时名称，其余行为边界按当时版本理解。

**范围**：v0.441.0。上游依据：`server/opts.go` 的顶层布尔选项
`no_fast_producer_stall`（默认 false）；`server/client.go` 的 `deliverMsg` 在
producer 为 CLIENT、目标已有 `out.stc` stall gate 时，若该选项为 true，先记录
trace 事件并 **直接返回 false，不进入 `stalledWait`，也不把消息入队**；因此该路径
不增加慢消费者 `stalls` 或服务端 `stalled_clients`。队列组投递循环在 `deliverMsg`
返回 false 后会尝试下一个候选；普通 psub 仅丢弃当前目标。候选实现：S75 的
`StallGate` 和 pending 75% 阈值保持不变；`ServerConfig.no_fast_producer_stall`
默认 false 并严格解析顶层布尔值。`publish_with_responders` 将配置作为
`drop_if_stalled` 传给 `State::deliver`；当目标 `stall_snapshot()` 存在且
`drop_if_stalled=true` 时，在权限检查后返回 false，不构造/入队 frame、不增加
out 统计与订阅 delivered。`publish_client_message` 的普通与 JetStream 原始消息
发布路径都传递该配置；S76 时默认等待模式下 session 预检仍只处理 plain psub（S78 补齐队列组），启用
`no_fast_producer_stall` 时跳过预检和等待，由 `deliver` 完成丢弃。队列组在丢弃后
继续尝试下一候选；`publish_internal_reply` 与 `deliver_js_message` 的内部投递不
应用该丢弃。

| 上游 | nats-rs |
|---|---|
| `opts.go` 顶层 `no_fast_producer_stall`（默认 false） | `ServerConfig.no_fast_producer_stall`，严格布尔解析 |
| `deliverMsg` 在 `NoFastProducerStall` 下跳过停滞目标并返回 false | `State::deliver` 的 `drop_if_stalled` 检查 `target.stall_snapshot()` |
| 默认 `stalledWait`（2ms/5ms、10ms budget） | 开启选项时跳过 `psub_stall_targets` 与 `stall_fast_producer` |
| 队列组投递失败后尝试下一候选 | qsubs 循环在 `deliver` 返回 false 后继续下一候选 |
| 停滞丢弃不增加 `stalls`/`stalled_clients` | 丢弃路径不调用计数逻辑；`/connz.stalls` 与 `/varz.stalled_clients` 保持零/既有值 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员启用 no_fast_producer_stall"] --> B["慢消费者停止读取并超过 75% pending"]
    B --> C["stall gate 建立"]
    C --> D["发布者继续发送消息"]
    D --> E["服务端检测到目标停滞"]
    E --> F["不等待，不为该目标入队"]
    F --> G["队列组尝试下一候选"]
    G --> H["发布者不产生 stall 计数"]
    C --> I["慢消费者 stalls 保持 0"]
    C --> J["/varz.stalled_clients 保持 0"]
    I --> K["Connz pending 仍超过 75%"]
    J --> K
    K --> L["慢消费者关闭后关闭记录 stalls 为 0"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["解析 no_fast_producer_stall"] --> B{"布尔值?"}
    B -- "否" --> C["返回 no_fast_producer_stall must be a boolean"]
    B -- "是" --> D["ServerConfig.no_fast_producer_stall"]
    D --> E{"发布者 CLIENT PUB/HPUB"}
    E -- "false" --> F["预检 plain psub gate 并 stall_fast_producer 等待"]
    E -- "true" --> G["跳过预检等待，deliver 带 drop_if_stalled=true"]
    H["目标 stall gate 存在?"] --> I{"drop_if_stalled 且 gate 存在?"}
    I -- "是" --> J["返回 false：不入队、不增加 stalls"]
    I -- "否" --> K["构造 frame 并 send 入队"]
    J --> L{"队列组还有候选?"}
    L -- "是" --> H
    L -- "否" --> M["本次发布该组未交付"]
    K --> N["正常增加 out 统计与 delivered"]
    F --> K
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["no_fast_producer_stall=true"] --> B["publish_with_responders 参数 drop_if_stalled"]
    C["目标 stall_gate"] --> D["target.stall_snapshot()"]
    B --> E["State::deliver"]
    D --> E
    E --> F{"丢弃?"}
    F -- "是" --> G["返回 false；无 frame、无 out_msgs/out_bytes、无 stalls"]
    F -- "否" --> H["frame 入队，pending 增加"]
    G --> I["qsubs 下一候选"]
    G --> J["/connz.stalls 与 /varz.stalled_clients 不变"]
    H --> K["正常 CLIENT 投递"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant P as 发布者 CLIENT
    participant S as nats-server v2.15.4
    participant L as 慢消费者 CLIENT
    participant M as /varz 与 /connz
    Note over S: no_fast_producer_stall=true
    P->>S: PUB slow x 880
    S->>L: out.stc 在 pending 超过 75% 后建立
    P->>S: 后续 PUB
    S->>L: deliverMsg 检测 out.stc
    S->>S: NoFastProducerStall，返回 false，不 stalledWait
    S->>S: 慢消费者 stalls 与 stalled_clients 不增加
    P->>S: PING / flush
    S->>P: PONG
    M->>S: GET /varz 与 /connz
    S-->>M: slow_consumers=0，stalled_clients=0，慢消费者 stalls 缺失，pending 超 75%
    L-->>S: 关闭
    M->>S: GET /connz?state=closed
    S-->>M: 关闭记录 stalls 缺失
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant P as 发布者 CLIENT
    participant S as nats-rs
    participant L as 慢消费者 CLIENT
    participant M as /varz 与 /connz
    Note over S: no_fast_producer_stall=true
    P->>S: PUB slow x 880
    S->>L: send 入队，StallGate 在 pending 超过 75% 后建立
    P->>S: 后续 PUB
    S->>S: 跳过 psub_stall_targets 与 stall_fast_producer
    S->>L: deliver(drop_if_stalled=true) 检测 stall_snapshot
    S->>S: 返回 false，不入队，不增加 stalls/stalled_clients
    P->>S: PING / flush
    S->>P: PONG
    M->>S: GET /varz 与 /connz
    S-->>M: slow_consumers=0，stalled_clients=0，慢消费者 stalls 缺失，pending 超 75%
    L-->>S: 关闭
    S->>S: finalize_closed_client 快照 stalls=0
    M->>S: GET /connz?state=closed
    S-->>M: 关闭记录 stalls 缺失
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成 `no_fast_producer_stall_matches_reference_nats_server`。
  复用 S75 慢客户端场景但配置增加 `no_fast_producer_stall: true`：
  `max_payload=65536`、`max_pending=67108864`、`write_deadline="60s"`；socket2
  慢客户端接收缓冲 128 并在 PONG 后停止读取；官方 async-nats 发送 880×64KiB 后
  flush。候选加载配置后断言 `ServerConfig.no_fast_producer_stall == true`。
- 3 个 normalized events 与官方 nats-server v2.15.4 Windows 进程一致：初始
  `/varz`（`stalled_clients=0`、`slow_consumers=0`）；发布后 `/varz` 为
  `stalled_clients=0`、`slow_consumers=0`，`/connz?auth=1` 中慢消费者
  `stalls` 缺失/零、发布者无 stalls；关闭慢消费者后的关闭记录 `stalls` 缺失/零。
  即启用该选项后不再出现 S75 默认路径的停滞计数。no_fast 下 outbound pending 会
  围绕 75% gate 阈值振荡（入队→gate 打开→丢弃→写循环回落到 75% 以下→gate 关闭），
  v0.448.0 起测试把该瞬时 `pending_above_75_percent` 布尔值归一化为 `null` 不参与
  比较，保留确定性的 stalled_clients/stalls 零值断言。
- 新增 lib 单测
  `config::tests::no_fast_producer_stall_defaults_false_and_parses_boolean`，覆盖默认
  false、`true`/`false` 解析及非布尔报错。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s475-runtime`，无 WSL/Kiri；结果：Rust
  **475 passed / 0 failed**，lib **71**，WebSocket **42**，参考差分
  **318 passed / 0 failed，923 normalized events**，76 场景 / 380 图。证据在
  `artifacts/verification/v0.441.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.441.0`
  （4,198,400 字节）。
- 托管 CI 原生 Windows `main` run 52247744215、标签 `v0.441.0` run
  52247754266 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- `no_fast_producer_stall=true` 的丢弃路径覆盖 `publish_with_responders` 的 CLIENT
  普通/JetStream 原始发布投递（含 psubs 与 qsubs 候选）；Queue group 丢弃后会继续
  下一候选。S76 时默认等待模式的 stall 预检仍只针对 plain psub，queue group 的默认等待（后续由 S78 补齐）
  仍未实现。
- 内部 `publish_internal_reply`、`deliver_js_message` 及 system/route/leaf/gateway
  投递不应用该丢弃；`no_fast_producer_stall` 也不改变 gate 建立/释放阈值或写路径。
- 丢弃发生时返回 false，不增加 out_msgs/out_bytes、订阅 delivered、慢消费者
  `stalls` 或服务端 `stalled_clients`；与 S75 默认等待路径的具体停滞次数/计时一样，
  S76 当时官方差分比较零/非零与 pending 阈值；v0.448.0 起 no_fast 的瞬时 pending
  阈值归一化为 `null`，只比较零/非零计数，不比较内核缓冲/调度决定的具体交付字节数。
- 其余慢消费者 P0（account slow stats、其他 listener、日志恢复（S80 补齐））与 Connz 剩余字段
  未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、
  性能 A/B 后置门禁不启动。
