# S118 JetStream ACK v2 回复主题（`js_ack_fc_v2`）与 v1/v2 ACK 解析

**范围**：v0.481.0。上游依据：`server/feature_flags.go` 的
`FeatureFlagJsAckFormatV2 = "js_ack_fc_v2"`、`server/consumer.go` 的
`ackReply`/`ackReplyInfo`、`server/events.go` 的 `getHash`/`getHashSize`
以及 `server/consumer.go` 的 ACK 订阅与 workqueue ACK 语义。

## 上游行为

- `feature_flags.js_ack_fc_v2` 默认 `false`。该 flag 控制服务器生成
  ACK/FC 回复主题时使用 v1 还是 v2；ACK/FC 两代的解析始终同时支持。
- v1 ACK 主题：
  `$JS.ACK.<stream>.<consumer>.<delivered>.<streamSeq>.<consumerSeq>.<timestamp>.<pending>`
  （恰好 9 个 token）。
- v2 ACK 主题：
  `$JS.ACK.<domain>.<accountHash>.<stream>.<consumer>.<delivered>.<streamSeq>.<consumerSeq>.<timestamp>.<pending>`
  （11 个 token，允许更多扩展 token）。
  - domain 为空时使用 `_` 作为 token；
  - accountHash 为 `getHash(accountName)`：对账户名做 SHA-256，取前 8 个
    字节分别按 `byte % 62` 映射到
    `0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz`；
    默认账户 `$G` 的哈希为 `szMpdrwD`。
- 解析 ACK 时上游 `ackReplyInfo` 只看 token 数量：恰好 9 个按 v1 解析
  （offset 2），至少 11 个按 v2 解析（offset 4）；10 个 token 视为无效。
  这与生成 flag 无关，因此开启 v2 后仍能处理 v1 ACK，反之亦然。
- ACK 处理仍按 stream/consumer/streamSeq 定位 pending 并更新 ack floor；
  对 workqueue stream，成功 ACK 会删除对应消息。
- 本轮只实现/验证 ACK 主题的 v2 生成与 v1/v2 解析；`$JS.FC.*` 的 v2
  主题属于同一 flag 的 FC 半边，候选尚未实现 flow control 发布，故不在
  本轮覆盖范围。

| 上游 | nats-rs |
|---|---|
| `js_ack_fc_v2` 决定 ACK 主题代次 | 启动时把 `feature_flags["js_ack_fc_v2"]` 缓存到 `State.js_ack_format_v2`；默认 false |
| v2 主题包含 domain + account hash | `ack_reply_subject` 在 flag 开启时使用 `jetstream_domain`（空则 `_`）与 `js_account_hash("$G")`；v1 分支保持原格式 |
| 账户哈希算法 | `js_account_hash` 用 SHA-256 前 8 字节按 62 字符表取模 |
| ACK 解析兼容 v1/v2 | `js_ack_fields` 校验 token 数为 9 或 >=11，并按 offset 2/4 取 stream/consumer/streamSeq；`js_ack`/`js_ack_inner` 复用 |
| workqueue ACK 移除消息 | ACK 解析后的 stream/streamSeq 传给 `js_remove_interest_message_if_acked`；v2 主题不再误用 domain token |

## 1. 业务流程图

```mermaid
flowchart LR
    A["配置 feature_flags.js_ack_fc_v2=true + jetstream.domain=s118-domain"] --> B["官方 async-nats 创建 S118 limits stream 与 push consumer"]
    B --> C["发布消息并接收 delivery"]
    C --> D["观察回复主题为 v2：$JS.ACK.s118-domain.szMpdrwD.S118.C1..."]
    D --> E["发布 ACK 到 v2 主题 → ack floor 1/1、num_ack_pending=0"]
    E --> F["S118WQ workqueue 同样 v2 ACK → state.messages=0、first_seq=2"]
    F --> G["flag 默认关闭场景 → v1 9-token 主题与 ACK 同样一致"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["生成 ACK 回复主题"] --> B{"js_ack_format_v2?"}
    B -- "是" --> C{"jetstream_domain 为空?"}
    C -- "是" --> D["domain token = _"]
    C -- "否" --> E["domain token = 配置值"]
    D --> F["$JS.ACK.<domain>.<hash($G)>.<stream>.<consumer>.<dc>.<sseq>.<cseq>.<ts>.<pending>"]
    E --> F
    B -- "否" --> G["$JS.ACK.<stream>.<consumer>.<dc>.<sseq>.<cseq>.<ts>.<pending>"]
    H["接收 ACK subject"] --> I{"token 数"}
    I -- "恰好 9" --> J["offset=2：v1 stream/consumer/sseq"]
    I -- ">= 11" --> K["offset=4：v2 stream/consumer/sseq"]
    I -- "其他" --> L["忽略：无 ack 字段"]
    J --> M["更新 pending/ack floor；workqueue 移除消息"]
    K --> M
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["feature_flags.js_ack_fc_v2 / jetstream.domain"] --> B["State.js_ack_format_v2 / jetstream_domain"]
    B --> C["ack_reply_subject"]
    G["固定账户 $G"] --> H["js_account_hash：SHA256 前 8 字节 % 62"]
    H --> C
    C --> D["delivery replies：v2 或 v1 ACK subject"]
    D --> E["官方 async-nats 读取 message.reply 并归一化时间戳"]
    E --> F["客户端发布 ACK 到该 subject"]
    F --> I["js_ack_fields：v1 9 / v2 >=11 token"]
    I --> J["js_ack_inner：按 stream/consumer/sseq 更新 ack floor"]
    I --> K["workqueue：js_remove_interest_message_if_acked 移除消息"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant K as consumer/ackReplyInfo
    C->>N: REQUEST $JS.API.CONSUMER.CREATE...（push consumer）
    N-->>C: consumer_info_response
    C->>N: PUB s118.in
    N->>K: ackReply（flag 开启时 v2）
    K-->>C: MSG s118deliver reply=$JS.ACK.s118-domain.szMpdrwD.S118.C1...
    C->>N: PUB $JS.ACK.s118-domain.szMpdrwD.S118.C1...（空 ACK）
    N->>K: ackReplyInfo 按 11 token 解析
    K-->>N: ack floor=1/1，workqueue 删除消息
    C->>N: REQUEST $JS.API.CONSUMER.INFO.S118.C1
    N-->>C: ack_floor 1/1，num_ack_pending=0
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant P as publish_client_message
    participant D as js_push_deliver/ack_reply_subject
    participant A as js_ack/js_ack_fields
    C->>P: PUB s118.in
    P->>D: js_push_new_messages
    D->>D: 读取 State.js_ack_format_v2 与 jetstream_domain
    alt flag=true
        D-->>C: reply=$JS.ACK.s118-domain.szMpdrwD.S118.C1.1.1.1.<ts>.0
    else flag=false
        D-->>C: reply=$JS.ACK.S118.C1.1.1.1.<ts>.0
    end
    C->>A: PUB ACK（空 payload）
    A->>A: token 数 9→offset 2；>=11→offset 4
    A-->>A: 更新 ack floor；workqueue 移除消息
    C->>P: REQUEST $JS.API.CONSUMER.INFO.S118.C1
    P-->>C: ack_floor 1/1，num_ack_pending=0
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`ack_v2_subject_and_ack_processing_match_reference_nats_server`：

- 两组配置，各自启动候选与官方 v2.15.4：
  1. `feature_flags { js_ack_fc_v2: true }` 且
     `jetstream.domain = "s118-domain"`；
  2. 不设置 feature flag、不设置 domain（默认 v1）。
- 每组都使用官方 `async-nats 0.53.0`：
  - 创建 `S118` limits memory stream 与 durable push consumer `C1`；
  - 订阅 core 主题 `s118deliver`，发布 `s118.in` 后读取
    `message.reply` 的 ACK 主题；
  - 只把时间戳 token 归一化为 `<ts>`，其余 token 逐个比较；
  - 发布空 payload ACK 到该主题，轮询
    `$JS.API.CONSUMER.INFO.S118.C1` 直到 ack floor 为 1/1；
  - 创建 `S118WQ` workqueue memory stream 与 push consumer `W1`，
    发布 `w118.in` 并 ACK，轮询
    `$JS.API.STREAM.INFO.S118WQ` 直到 `state.messages=0`。
- 候选断言：
  - v2 场景回复主题为
    `$JS.ACK.s118-domain.szMpdrwD.S118.C1.1.1.1.<ts>.0`；
    workqueue 为
    `$JS.ACK.s118-domain.szMpdrwD.S118WQ.W1.1.1.1.<ts>.0`；
  - v1 场景回复主题为 `$JS.ACK.S118.C1.1.1.1.<ts>.0`；
    workqueue 为 `$JS.ACK.S118WQ.W1.1.1.1.<ts>.0`；
  - ACK 后 ack floor 1/1、delivered 1/1、num_ack_pending=0、
    num_pending=0；workqueue `messages=0`、`first_seq=2`、`last_seq=1`。
- 共 **4 个 normalized events**（v2 limits、v2 workqueue、v1 limits、
  v1 workqueue）与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52563884541、标签 `v0.481.0` run 52563893978 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅验证 feature flag `js_ack_fc_v2` 对 ACK 回复主题生成的影响，以及
  v1/v2 纯 ACK（空 payload）对 ack floor 与 workqueue 消息移除的效果。
- 未实现/未覆盖 `$JS.FC.*` flow control 的 v2 主题（候选尚无 flow
  control 发布），因此不声称该 flag 的 FC 半边完成。
- 未覆盖 `+NXT` ACK 后继续拉取、NAK/TERM/WPI、ack_wait 重投、delivery
  重试次数、`@deliver` 后缀、超 11 token 的扩展 ACK 主题、v1/v2 混合
  客户端并发、动态 feature flag 重载。
- 仅单账户（`$G`）memory stream、limits/workqueue 各一个 push consumer；
  未覆盖多账户/不同账户哈希、tier、mirror/source、域切换。
- 未覆盖 file store、集群/leaf/gateway、API 412、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
