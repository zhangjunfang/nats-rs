# S95 JetStream 发布期望 header：`Nats-Expected-Stream` 与 `Nats-Expected-Last-Sequence`

**范围**：v0.460.0。上游依据：`server/stream.go:processJetStreamMsgWithBatch` 在
`maxMsgSize` 与 rollup/header 检查之后校验期望 header：

- `Nats-Expected-Stream`（`getExpectedStream`）：非空且不等于目标 stream 名称时，
  返回 `NewJSStreamNotMatchError()`（code=400、err_code=10060、description=
  "expected stream does not match"）；
- `Nats-Expected-Last-Sequence`（`getExpectedLastSeq`）：header 存在且非空时，将
  十进制值转换为 uint64；若与 stream 当前 `mset.lseq` 不相等，返回
  `NewJSStreamWrongLastSequenceError(mlseq)`（code=400、err_code=10071、
  description="wrong last sequence: {mlseq}"，参数为 stream 实际最后序列）。
- 校验失败时不存储消息、不推进 stream 序列；有 reply 时返回官方错误 PubAck。

此前 nats-rs 仅处理 `Nats-Expected-Last-Subject-Sequence`，没有执行
`Nats-Expected-Stream` 或 `Nats-Expected-Last-Sequence`。现有实现在
`publish_client_message` 的 stream 预检查中补充：

- `publish_config` 元组增加 `stream.last_seq`；
- 使用 S94 过滤后的 `js_headers` 读取期望 header；
- 新增 `expected_rejection`：
  - `Nats-Expected-Stream` 非空且 != 当前匹配的 stream 名称 → 400/10060；
  - 否则读取 `Nats-Expected-Last-Sequence`：helper 将空值视为未设置，非空十进制
    解析为 u64，解析失败回退 `u64::MAX`（对齐 Go 无效值 `parseInt64=-1` 再转
    uint64 的简单情况）；若 != `last_seq` → 400/10071/
    `wrong last sequence: {last_seq}`；
- `expected_rejection` 在 rollup 校验之后、discard-new 检查之前进入统一
  rejection 链；错误时回复 ack error 并直接 return，不调用 `js_store_message`。

| 上游 | nats-rs |
|---|---|
| `getExpectedStream(hdr)` 非空才检查；不等于 stream name → 10060 | `js_header_value(js_headers,"Nats-Expected-Stream")` 过滤空值；!= stream_name → 400/10060 |
| `getExpectedLastSeq` 存在且非空；!= `mset.lseq` → 10071，描述含实际 seq | `js_expected_u64_header`；!= 新增元组 `last_seq` → 400/10071/"wrong last sequence: {last_seq}" |
| 失败不存储、不推进序列 | rejection 链在 `js_store_message` 之前 return |
| 错误经 reply 发送 `JSPubAckResponse.error` | 复用统一 ack error 生成，stream 名与 seq=0 |
| 期望 last msg ID / last subject sequence 扩展 / 不兼容 header 组合 | 本增量未改动；last msg ID 与旧 last-subject-sequence 无 reply 语义后续由 S96 补齐 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 S95 memory stream"] --> B["首条普通发布 → seq1"]
    B --> C["expected_stream=S95 → 接受 seq2"]
    C --> D["expected_stream=OTHER → 400/10060"]
    D --> E["expected_last_sequence=2 → 接受 seq3"]
    E --> F["再次 expected_last_sequence=2 → 400/10071 wrong last sequence: 3"]
    F --> G["最终 messages=3 first_seq=1 last_seq=3"]
    G --> H["与官方 nats-server 对比 1 normalized event"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["匹配 stream 并生成 publish_config（含 last_seq）"] --> B["读取 js_headers"]
    B --> C{"Nats-Expected-Stream 非空?"}
    C -- "是" --> D{"等于当前 stream 名?"}
    D -- "否" --> E["400 / 10060 / expected stream does not match"]
    D -- "是" --> F["继续"]
    C -- "否" --> F
    F --> G{"Nats-Expected-Last-Sequence 非空?"}
    G -- "是" --> H{"解析值 == last_seq?"}
    H -- "否" --> I["400 / 10071 / wrong last sequence: last_seq"]
    H -- "是" --> J["继续 rollup / discard / dedup"]
    G -- "否" --> J
    J --> K["js_store_message → seq 递增"]
    E --> L["回复 error，不存储、不推进"]
    I --> L
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["HPUB headers"] --> B["js_headers_without_request_info"]
    B --> C["Nats-Expected-Stream 字符串"]
    B --> D["Nats-Expected-Last-Sequence 十进制"]
    E["State.js_streams[S95].last_seq"] --> F["期望比较"]
    C --> F
    D --> F
    F -- "不匹配" --> G["PubAck error 10060/10071"]
    F -- "通过" --> H["rollup/discard/Nats-Msg-Id"]
    H --> I["js_store_message 分配新 seq"]
    G --> J["stream 状态不变"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats PublishMessage typed
    participant M as processJetStreamMsgWithBatch
    participant S as stream state mset.lseq
    C->>M: publish expected_stream=S95
    M->>M: getExpectedStream 比较 stream name
    M-->>C: PubAck seq2
    C->>M: publish expected_stream=OTHER
    M-->>C: error 400/10060 expected stream does not match
    C->>M: publish expected_last_sequence=2
    M->>S: 读取 mset.lseq=2
    M-->>C: PubAck seq3
    C->>M: publish expected_last_sequence=2（实际 3）
    M->>S: 读取 mset.lseq=3
    M-->>C: error 400/10071 wrong last sequence: 3
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats PublishMessage typed
    participant P as publish_client_message
    participant H as js_expected_u64_header
    participant S as publish_config / State.js_streams
    C->>P: send_publish(expected_stream=S95)
    P->>S: 收集 stream 元数据（含 last_seq）
    P->>P: js_header_value("Nats-Expected-Stream") 比较 stream_name
    P->>S: js_store_message → seq2
    P-->>C: PubAck seq2
    C->>P: send_publish(expected_stream=OTHER)
    P-->>C: error 400/10060（直接 return）
    C->>P: send_publish(expected_last_sequence=2)
    P->>H: 解析十进制 2
    P->>S: last_seq=2 比较 → js_store_message seq3
    P-->>C: PubAck seq3
    C->>P: send_publish(expected_last_sequence=2)
    P->>H: 解析十进制 2
    P->>S: last_seq=3 比较
    P-->>C: error 400/10071 wrong last sequence: 3
```

## 6. 官方差分与结果

- 新增 websocket 集成
  `jetstream_expected_stream_and_last_sequence_match_reference_nats_server`：
  候选加载 `jetstream { store_dir }`，官方进程加载等价配置；双方独立 store 目录。
- 官方 async-nats typed 客户端创建 `S95` memory stream，使用
  `PublishMessage::build().expected_stream(...)` 与
  `.expected_last_sequence(...)` 发布：
  1. 普通发布 `one` → seq1；
  2. `expected_stream("S95")` → 接受 seq2；
  3. `expected_stream("OTHER")` → 400/10060/"expected stream does not match"，
     不推进序列；
  4. `expected_last_sequence(2)` → 接受 seq3；
  5. 再次 `expected_last_sequence(2)`（实际 last_seq=3）→ 400/10071/
     "wrong last sequence: 3"，不推进序列；
  6. 最终状态 `messages=3 / first_seq=1 / last_seq=3`。
- **1 个 normalized event** 比较首次与四次期望发布的成功/seq/错误字符串与最终
  stream 状态；候选与官方全部一致；候选直接断言 10060/10071 描述与状态。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s97-runtime`，无 WSL/Kiri；结果：Rust
  **498 passed / 0 failed**，lib **75**，WebSocket **61**，参考差分
  **337 passed / 0 failed，976 normalized events**（official async-nats
  **334** + raw/进程 3），95 场景 / 475 图。证据在
  `artifacts/verification/v0.460.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.460.0`
  （4,257,280 字节）。
- 托管 CI 原生 Windows `main` run 52412152463、标签 `v0.460.0` run
  52412161049 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅覆盖单账户、普通客户端 PUB/HPUB（typed `send_publish` 带 reply）到 memory
  stream 的 `Nats-Expected-Stream` 与 `Nats-Expected-Last-Sequence` 校验。
- `Nats-Expected-Last-Sequence` 仅验证官方 typed 客户端的十进制 u64 值；非数字、
  空值、溢出或带多余空白等畸形 header 未做官方差分。
- `Nats-Expected-Last-Msg-Id` 与既有 `Nats-Expected-Last-Subject-Sequence` 无
  reply 的 mismatch 语义后续由 S96 补齐；未实现
  `Nats-Expected-Last-Subject-Sequence-Subject` 覆盖（后续由 S97 补齐）、
  incompatible-header（rollup/expected/increment）组合校验。
- 未覆盖 sourced/mirror/跨账户/集群提议/atomic batch/file stream 重启/trace；
  其他 limits 执行、JetStream 业务与 P0/Connz/TLS/JWT/operator/多账户/慢消费者
  缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
