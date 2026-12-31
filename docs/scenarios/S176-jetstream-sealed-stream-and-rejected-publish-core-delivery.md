# S176 JetStream StreamConfig sealed 运行期与拒绝发布的核心投递

**范围**：v0.539.0。实现 `StreamConfig.sealed` 的发布拒绝运行期语义，并修正 JetStream 处理与核心订阅投递的耦合。上游 `processInboundClientMsg` 对普通订阅与流的内部订阅独立匹配并调用 `processMsgResults`，因此即使 JetStream 拒绝消息（limits、headers、duplicate、sealed、no_ack 错误）或判定为重复，原消息仍会到达核心订阅者；候选此前在 JetStream 校验拒绝/重复时提前 `return`，跳过了原消息的核心投递：

- **sealed 发布拒绝**：上游 `processJetStreamMsgWithBatch` 在文件存储大小检查与批次识别之后执行 `if canConsistencyCheck && isSealed { if canRespond { resp.Error = JSStreamSealedErr ... }; return ApiErrors[JSStreamSealedErr] }`，错误为 400/10109 `invalid operation on sealed stream`，`canRespond` 受 `!NoAck && len(reply) > 0` 控制。候选在流匹配后、计数器/TTL/期望序号校验前检查流 `sealed`，调用 `js_send_publish_error(state, reply, &stream_name, 400, 10109, "invalid operation on sealed stream")` 并返回；消息不入库，`no_ack=true` 时错误静默（共享 helper 守卫），原消息仍核心投递。
- **核心投递解耦**：`publish_client_message` 在 `js_expire_for_subject` 与 headers 清理后计算 `stream_target = (name, allow_counter, allow_ttl, sealed)`；只要 `stream_target.is_some()` 就在任何 JetStream 校验之前调用一次 `publish_with_responders(client, subject, reply, headers, payload, false, no_fast_producer_stall, qsub_choices)`（`allow_no_responders=false`，保持原 reply/headers/payload，因流内部订阅存在故上游 `didDeliver=true`、不产生 503）。成功入库路径移除原先的第二次核心投递；拒绝、duplicate、sealed、interest-retention 跳过与 `no_ack` 路径均不再重复或遗漏核心投递。
- **既有 sealed 语义本轮差分复核**（S168 等已完成配置校验）：`STREAM.UPDATE` 设置 `sealed:true` 时强制 `max_age=0`、`discard=new`、`deny_delete=true`、`deny_purge=true`、`allow_rollup_hdrs=false`；sealed 流 `STREAM.MSG.DELETE` → 400/10109、`STREAM.PURGE` → 400/10109、解封 `STREAM.UPDATE` → 400/10052 `stream configuration update can not unseal a sealed stream`；`STREAM.MSG.GET` 仍可读取已存消息（上游未对读取路径加 sealed 检查）；`STREAM.CREATE` 带 `sealed:true` 的既有 400/10052 拒绝保持。
- **顺序边界**：上游 sealed 检查位于文件存储大小检查与批次识别之后、`max_msg_size` 与 header/TTL/计数器校验之前；候选未建模 file 存储与 fast/atomic batch，sealed 在 counter/TTL/expected-sequence 之前检查，与上游对 memory stream 的顺序一致。

## 1. 业务流程图

```mermaid
flowchart LR
    A["客户端发布到流 subject（可带 reply/headers）"] --> B["核心订阅独立匹配：原消息投递（与 JetStream 结果无关）"]
    B --> C{"流 sealed=true？"}
    C -- "是" --> D["拒绝：不入库；带 reply 且 !no_ack 回 400/10109"]
    C -- "否" --> E["JetStream 校验（counter/TTL/期望序号/limits/去重）"]
    E -- "拒绝/重复" --> F["不入库或丢弃重复；响应按规则（no_ack 静默）"]
    E -- "接受" --> G["入库、消费者信号、republish；成功 PubAck（no_ack 静默）"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["publish_client_message"] --> B["js_expire_for_subject；headers 去状态行/Nats-Request-Info"]
    B --> C["stream_target = 匹配流（name, allow_counter, allow_ttl, sealed）"]
    C --> D{"stream_target 存在？"}
    D -- "是" --> E["publish_with_responders：原消息核心投递一次"]
    D -- "否" --> F["末尾 fallback publish"]
    E --> G{"sealed？"}
    G -- "是" --> H["js_send_publish_error 400/10109；return"]
    G -- "否" --> I["counter/TTL/expected-sequence 校验"]
    I --> J["publish_config：rejection/duplicate 判定"]
    J --> K["js_store_message（成功）"]
    K --> L["republish 递归、消费者信号、成功 PubAck（no_ack 跳过）"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["入站：subject、reply、headers、payload"] --> Q["核心订阅投递副本（与 JetStream 结果无关）"]
    P --> R["JetStream 匹配流与 sealed/no_ack/limits/去重"]
    R --> S["sealed → 400/10109（no_ack 静默）；不入库"]
    R --> T["limits/headers 拒绝 → 错误响应（no_ack 静默）；不入库"]
    R --> U["duplicate → duplicate PubAck（no_ack 静默）；不入库"]
    R --> V["接受 → 入库、消费者/republish、成功 PubAck（no_ack 静默）"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant O as 核心订阅者
    participant J as JetStream 流
    C->>N: PUB subject reply（headers）
    N->>O: 核心订阅投递原消息（独立于 JetStream）
    N->>J: 内部订阅处理 processJetStreamMsgWithBatch
    J->>J: sealed 检查（文件大小/批次之后）→ 400/10109
    J-->>C: PubAck 错误（reply 非空且 !NoAck）
    Note over J,O: 拒绝/重复仍不影响核心投递
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant P as nats-rs publish_client_message
    participant O as 核心订阅者
    participant S as js_store_message
    C->>P: PUB subject reply（HPUB）
    P->>P: 匹配流（含 sealed）并读取 no_ack
    P->>O: publish_with_responders 原消息一次
    P->>P: sealed → js_send_publish_error(400,10109) 后 return
    P->>S: 非 sealed：校验/入库/重复判定
    S-->>P: JsStoreOutcome 或拒绝
    P-->>C: PubAck/错误/duplicate（no_ack 时为静默）
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| 流匹配与核心投递 | `processInboundClientMsg` 独立匹配核心订阅与流内部订阅；核心投递不依赖 JS 结果 | `stream_target` 存在时校验前 `publish_with_responders` 一次；成功路径不再重复 |
| sealed 发布 | `processJetStreamMsgWithBatch` 在批次/文件大小检查后 `isSealed` → 400/10109；`canRespond` 受 NoAck/reply 控制 | 匹配流 sealed → `js_send_publish_error` 400/10109（no_ack helper 静默）；不存储 |
| sealed 更新 | `cfg.Sealed` 强制 `max_age=0`、`discard=new`、`deny_delete/deny_purge=true`、`allow_rollup=false`；不可解封 | 既有更新路径（本轮差分验证） |
| sealed 删除/清除/读取 | `STREAM.PURGE`/`MSG.DELETE` 400/10109；`MSG.GET` 可读；解封 10052 | 既有（本轮差分验证） |
| limits/headers 拒绝 | 不存储，仍核心投递，错误响应受 `canRespond` | 校验前已核心投递；错误经 helper/直接响应（no_ack 守卫） |
| duplicate | duplicate PubAck，不重复入库，原消息仍核心投递 | 校验前已核心投递；duplicate 响应保留 |
| no_ack | 所有响应静默，核心投递保持 | S175 守卫 + 核心投递提前 |
| file 大小/批次的 sealed 优先级 | 文件大小检查先于 sealed；sealed 先于 `max_msg_size`/header 校验 | file/batch 未建模；sealed 先于 counter/TTL/expected-sequence（边界） |

## 7. 验证

官方 async-nats 客户端（1 个 normalized event）：

- **A（S176A，sealed 运行期与读取/修改）**：memory stream subjects `s176a.>`；
  - 创建并订阅核心 `s176a.>`；`client.request` 发布 `s176a.one/stored-1` → PubAck stream=S176A、seq=1、无 error；核心订阅收到 `s176a.one/stored-1`（reply_present=true）；STREAM.INFO messages=1、first=1、last=1。
  - `STREAM.UPDATE` 发送 `{"name":"S176A","subjects":["s176a.>"],"storage":"memory","sealed":true}` → 响应 config：`sealed=true`、`deny_delete=true`、`deny_purge=true`、`discard="new"`、`max_age=0`、`allow_rollup_hdrs=false`，无 error。
  - 以 `client.request` 发布 `s176a.two/sealed-blocked` → PubAck 为错误（`error_present=true`、stream=S176A、seq=0；上游错误 400/10109 `invalid operation on sealed stream`，`no_ack=false` 故返回）；核心订阅仍收到 `s176a.two/sealed-blocked`（reply_present=true）；STREAM.INFO 保持 messages=1、first=1、last=1。
  - `STREAM.MSG.GET` seq=1 成功，message.subject=`s176a.one`（sealed 仍可读）；`STREAM.MSG.DELETE` seq=1 → 400/10109；`STREAM.PURGE` `{}` → 400/10109；`STREAM.UPDATE sealed:false` → 400/10052 `stream configuration update can not unseal a sealed stream`；最终 STREAM.INFO messages=1、first=1、last=1。
- **B（S176B，duplicate 的核心投递）**：memory stream subjects `s176b.>`；
  - 带 `Nats-Msg-Id: s176-dup` 发布 `s176b.one/dup-1` → PubAck stream=S176B、seq=1；核心订阅收到 `s176b.one/dup-1`。
  - 相同 `Nats-Msg-Id` 发布 `s176b.one/dup-2` → duplicate PubAck（seq=1）；**核心订阅仍收到 `s176b.one/dup-2`（reply_present=true）**；STREAM.INFO messages=1、first=1、last=1（重复未入库）。
- **C（S176C，max_msg_size 拒绝的核心投递）**：memory stream subjects `s176c.>`、`max_msg_size=4`；
  - 发布 `s176c.one/too-large`（9 字节）→ PubAck 错误（`error_present=true`、stream=S176C、seq=0；上游 400/10054 `message size exceeds maximum allowed`）；**核心订阅仍收到 `s176c.one/too-large`（reply_present=true）**；STREAM.INFO messages=0、first=0、last=0。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致；修复前候选在 sealed 发布时误入库（messages=2）、duplicate 与 max_msg_size 拒绝时核心订阅读不到原消息。
- **托管CI核验**：v0.539.0 原生 Windows `main` run 52950755538、标签 `v0.539.0` run 52950764790 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S176 及全部 584 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、memory stream、raw CREATE/UPDATE/MSG.DELETE/PURGE/MSG.GET、官方 async-nats 核心订阅与 `request`/`request_with_headers`；验证了 sealed 发布拒绝（400/10109 存在、入库停止、核心仍投递）、sealed 更新强制字段、sealed 删除/清除/解封错误与读取，以及 duplicate 与 `max_msg_size` 拒绝时的核心投递。
- 未验证/未实现：sealed + `no_ack=true` 组合（错误静默由 S175 守卫覆盖但未在 sealed 场景探针）；sealed 的 file 存储大小检查顺序与 fast/atomic batch 优先级；sealed 流的消费者拉取/push 交付、DIRECT.GET、mirror/sources 运行期与重启恢复；`STREAM.UPDATE` 同时改 sealed 与其他字段的完整组合；核心投递与 queue 订阅者/`no_echo`/权限的交互；source/mirror 内部发布的核心投递；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
