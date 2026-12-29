# S101 JetStream 消息计数器（`Nats-Incr`）与累计值

**范围**：v0.466.0。上游依据：`server/stream.go` 的计数流配置
`allow_msg_counter`、发布检查 `getMessageIncr`、计数累计与
`PubAck.Value`：

- 创建计数流要求 `allow_msg_counter=true`，且不能使用 `discard_new`、
  `allow_msg_ttl`、`allow_msg_schedules` 或非 `limits` retention；
  更新时不能改变计数器开关；候选在 S92 相关配置工作中已有这些校验。
- 发布时：
  - `Nats-Incr` 缺失或空值：`incr == nil`。若流允许计数器，稍后返回
    400/10169/"message counter increment is missing"；
  - 非空值由 `big.Int.SetString(value, 10)` 解析：仅 ASCII 十进制数字，
    可有前导 `+`/`-`，不允许空白或其他字符；解析失败返回
    400/10171/"message counter increment is invalid"；
  - 合法增量但流未启用计数器返回 400/10168/"message counters is disabled"；
  - 有合法增量但 payload 非空返回 400/10170/"message counter has payload"；
  - 有合法增量时以下 header 任一项非空即返回 400/10171：
    `Nats-Rollup`、`Nats-Expected-Stream`、`Nats-Expected-Last-Msg-Id`、
    `Nats-Expected-Last-Subject-Sequence`、其 `-Subject`、`Nats-Expected-Last-Sequence`；
  - 流已启用计数时，每条非 sourced 消息必须带增量。
- 累计值：
  - 以同 subject 最新已存储消息的 payload（`{"val":"..."}`）作为初始值；
    该 JSON 不能解析或 `val` 不是字符串时返回
    400/10172/"message counter is broken"；
  - `initial += increment` 使用任意精度有符号整数；
  - 生成规范 payload `{"val":"<total>"}`；不把原始空 payload 存进去；
  - 原始 `Nats-Incr` header 保留；不改变去重 header；
  - 成功 PubAck 在 `seq` 之外带 `"val":"<total>"`；重复消息的 ack 仍为
    `duplicate:true`，不返回 `val`。

候选实现：

- `JsCounterNumber` 实现任意精度有符号十进制解析、比较、加法；
  解析规则对齐 `big.Int.SetString(..., 10)`，输出规范十进制字符串。
- 发布入口在比较期望 header 之前先解析 `Nats-Incr`：解析失败 10171、
  关闭时 10168、payload 非空 10170、互斥 header 10171；无增量时在现有
  rollup/期望检查之后返回 10169。
- 去重命中时返回原有 duplicate ack；未命中且流启用计数器时，用
  `js_counter_next_total` 读取同 subject 最新消息并累加，生成 JSON payload，
  按上游再次检查流 `max_msg_size`（400/10054），再调用 `js_store_message`。
- 成功 ack 增加 `val` 字段；存储消息的 headers 保留原始 `Nats-Incr`，
  payload 为生成的累计 JSON。

| 上游 | nats-rs |
|---|---|
| 任意精度 `big.Int` 十进制 parse/add | `JsCounterNumber` 字符串十进制解析、比较、加减、规范化 |
| 缺失/空 `Nats-Incr` → 计数流 10169 | `counter_increment` 为 `None`，计数流在期望/rollup 检查后返回 10169 |
| 非数字增量 → 10171 | `JsCounterNumber::parse` 失败，先于 disabled/payload 检查返回 10171 |
| 关闭计数器的合法增量 → 10168 | `!allow_counter` → 10168 |
| 合法增量 + 非空 payload → 10170 | `!payload.is_empty()` → 10170 |
| 计数器增量与期望/rollup header 互斥 → 10171 | `js_counter_headers_incompatible` 检查六个 header → 10171 |
| 读同 subject 最新 payload 并累加 | `js_counter_next_total` 读取 `stream.messages` 中该 subject 最大 seq |
| 新 payload `{"val":"total"}`，PubAck `val` | 生成 JSON payload 存储，成功 ack 带 `val` |
| `Nats-Msg-Id` 去重先于累计 | 现有 dedup 分支先返回 duplicate ack，不改变累计值 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["S101D 未启用计数器"] --> B["普通发布 → seq1"]
    B --> C["Nats-Incr: 1 → 10168，带 payload 仍先报 10168"]
    D["S101 启用计数器"] --> E["缺 Nats-Incr → 10169"]
    E --> F["Nats-Incr: bogus → 10171"]
    F --> G["Nats-Incr: 1 + payload → 10170"]
    G --> H["Nats-Incr 1 叠加期望/rollup header → 10171"]
    H --> I["所有拒绝不改变 messages/last_seq"]
    I --> J["+1→1，+2→3，-3→0，+1→1，-1→0"]
    J --> K["Nats-Msg-Id 去重：重复 ack 不增量"]
    K --> L["大整数 +1 保持任意精度"]
    L --> M["最终 messages=9 first_seq=1 last_seq=9"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["发布 subject 命中流"] --> B{"有非空 Nats-Incr?"}
    B -- "否" --> C{"计数流?"}
    C -- "是" --> D["稍后检查期望/rollup → 10169"]
    C -- "否" --> E["普通 JetStream 发布"]
    B -- "是" --> F{"十进制 parse 成功?"}
    F -- "否" --> G["10171 increment invalid"]
    F -- "是" --> H{"流允许计数器?"}
    H -- "否" --> I["10168 counters disabled"]
    H -- "是" --> J{"payload 为空?"}
    J -- "否" --> K["10170 has payload"]
    J -- "是" --> L{"期望/rollup header 互斥?"}
    L -- "是" --> M["10171 increment invalid"]
    L -- "否" --> N["后续 rollup/期望/大小/去重检查"]
    N --> O{"Nats-Msg-Id 已存在?"}
    O -- "是" --> P["duplicate ack，无 val"]
    O -- "否" --> Q["读取同 subject 最新 payload 并累加"]
    Q --> R{"payload 可解析?"}
    R -- "否" --> S["10172 counter broken"]
    R -- "是" --> T["生成 {\"val\":\"total\"}，重查 max_msg_size"]
    T --> U{"大小允许?"}
    U -- "否" --> V["10054"]
    U -- "是" --> W["存储并 ack {stream,seq,val}"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["Nats-Incr ASCII 十进制约"] --> B["JsCounterNumber {sign,digits}"]
    C["同 subject 最新消息 payload"] --> D["JSON {\"val\":\"...\"}"]
    D --> E["CounterValue.val 字符串 → 起始值"]
    B --> F["任意精度有符号加法"]
    E --> F
    F --> G["规范 total 字符串"]
    G --> H["新消息 payload {\"val\":\"total\"}"]
    G --> I["成功 PubAck val"]
    H --> J["流 messages / bytes / 消费者可见"]
    K["Nats-Incr header"] --> L["原始 headers 保留在存储消息"]
    M["Nats-Msg-Id"] --> N["dedup 命中 → duplicate ack，不重算"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats PublishMessage
    participant M as processJetStreamMsgWithBatch
    participant H as getMessageIncr
    participant S as store.LoadLastMsg
    C->>M: Nats-Incr: 1，无 payload
    M->>H: 解析 Nats-Incr
    H-->>M: big.Int(1)
    M->>M: 检查 allowMsgCounter、payload 与互斥 header
    C->>M: Nats-Expected-Stream 或 Nats-Rollup 与增量同时出现
    M-->>C: 400/10171 message counter increment is invalid
    C->>M: Nats-Incr: 1（无互斥 header）
    M->>S: 取同 subject 最新消息
    S-->>M: payload {"val":"0"}
    M->>M: initial += incr
    M-->>C: PubAck seq1 val="1"
    C->>M: 重发相同 Nats-Msg-Id
    M-->>C: duplicate ack，无 val
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats PublishMessage
    participant P as publish_client_message
    participant N as JsCounterNumber
    participant V as js_counter_headers_incompatible
    participant T as js_counter_next_total
    C->>P: Nats-Incr: 1
    P->>N: parse("1")
    N-->>P: {sign:+, digits:"1"}
    P->>V: 检查期望/rollup header
    V-->>P: false（或 true → 10171）
    P->>P: 现有 rollup/期望/大小 rejection 检查；计数流缺失时 10169
    P->>T: dedup 未命中，读取同 subject 最新消息
    T->>T: JSON val → JsCounterNumber；add(increment)
    T-->>P: total="1"
    P->>P: 生成 {"val":"1"}；重查 max_msg_size
    P->>P: js_store_message(生成 payload，原始 headers)
    P-->>C: ack {stream:"S101", seq:1, val:"1"}
```

## 6. 官方差分与结果

- 新增 websocket 集成 `jetstream_message_counter_matches_reference_nats_server`：
  候选加载 `jetstream { store_dir }`，官方进程加载等价配置，双方独立 store。
- 官方 async-nats typed 客户端创建：
  - `S101D` memory stream（未启用计数器）；
  - `S101` memory stream（`allow_msg_counter=true`、`allow_direct=true`）。
- 差分的 1 个 normalized event 覆盖：
  1. `S101D` 普通发布接受 seq1；`Nats-Incr: 1` 以及带 payload 的增量均返回
     10168，状态保持 `messages=1 / last_seq=1`；
  2. `S101` 缺失增量（空 payload 与非空 payload）返回 10169；
     `bogus` 返回 10171；`1` + payload 返回 10170；
  3. 增量与 `Nats-Expected-Stream`、`Nats-Expected-Last-Sequence`、
     `Nats-Expected-Last-Msg-Id`、`Nats-Expected-Last-Subject-Sequence`、
     其 `-Subject`、`Nats-Rollup` 分别同时出现时均返回 10171，且不存储；
  4. 正常累计 `+1 → 1`、`+2 → 3`、`-3 → 0`、`+1 → 1`、`-1 → 0`；
  5. `Nats-Incr: 1` + `Nats-Msg-Id: s101-dedup` 首次 seq6 val=1；重发
     `duplicate=true`、seq6、`val` 缺失；随后 `+1` 得到 seq7 val=2；
  6. `+123456789012345678901234567890`（seq8）后 `+1`（seq9）保持
     `123456789012345678901234567893`；
  7. `DIRECT.GET` seq1 payload 为 `{"val":"1"}`、seq9 payload 为
     `{"val":"123456789012345678901234567893"}`，原始 `Nats-Incr` header
     保留；最终状态 `messages=9 / first_seq=1 / last_seq=9`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致；候选直接断言
  所有错误码/描述、成功 seq/val、duplicate ack、存储 payload/header 和最终状态。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s104-runtime`，无 WSL/Kiri；结果：Rust
  **504 passed / 0 failed**，lib **75**，WebSocket **67**，参考差分
  **343 passed / 0 failed，982 normalized events**（official async-nats
  **340** + raw/进程 3），101 场景 / 505 图。证据在
  `artifacts/verification/v0.466.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.466.0`
  （4,284,928 字节）。
- 托管 CI 原生 Windows `main` run 52451555339、标签 `v0.466.0` run
  52451563176 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅单账户 memory stream 的 typed `PublishMessage` 与 `Nats-Incr` ASCII
  十进制值；覆盖前导 `+`/`-`、负增量、零、大整数，但未覆盖空字符串以外的
  畸形 header、Unicode/非 UTF-8、重复 `Nats-Incr`。
- 未覆盖 sourced 消息、`Nats-Counter-Sources`、跨账户/集群/副本、file
  store 重启、trace、atomic/batch 发布；集群中重复 ack 语义不同，本轮仅单机。
- 未通过官方差分制造存储损坏来验证 10172；候选实现了 JSON 损坏与
  `val` 非字符串时的 broken 分支，并保留来源消息的通用读取逻辑。
- 计数器与 max_msgs/max_bytes 淘汰后的累计恢复、rollup 之后的重算、
  计数器与 subject delete marker/调度/TTL 的交互未差分；本轮只覆盖普通写入与
  去重，配置冲突校验沿用既有实现。
- 其余 limits、JetStream 业务与 P0/Connz/TLS/JWT/operator/多账户/慢消费者
  缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0
  未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
