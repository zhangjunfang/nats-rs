# S96 JetStream `Nats-Expected-Last-Msg-Id` 与无 reply `Nats-Expected-Last-Subject-Sequence`

**范围**：v0.461.0。上游依据：

- `server/stream.go:processJetStreamMsgWithBatch` 读取
  `Nats-Expected-Last-Msg-Id`（`getExpectedLastMsgId`）。header 非空时与
  `mset.lmsgId`（stream 最后存储消息的 `Nats-Msg-Id`，可为空）比较；不相等时返回
  `NewJSStreamWrongLastMsgIDError(last)`（code=400、err_code=10070、description=
  "wrong last msg ID: {last}"，参数是 stream 实际最后消息 ID，可能为空）。
- `mset.lmsgId` 在每次成功存储消息后更新为当前消息的 `Nats-Msg-Id`；无
  `Nats-Msg-Id` 的消息会把它置空。Interest 无兴趣跳过存储路径同样更新
  `lmsgId`。启动重建时从最后一条存储消息的 header 恢复。
- `Nats-Expected-Last-Subject-Sequence` 的 mismatch 无论是否有 reply 都应拒绝并
  返回；只有 `canRespond`（有 reply）时才发送错误 PubAck。此前 nats-rs 的该检查
  在 reply 为空时不会拒绝，存在差异。

nats-rs 在 S96 中补齐：

- `JsStream` 新增 `last_msg_id: String`；
  - 新建 stream 初始为空；
  - `js_store_message` 正常存储后设为当前消息的 `Nats-Msg-Id`（缺省为空）；
  - Interest 无兴趣跳过存储分支同样设置；
  - 自定义 file snapshot 的 `PersistedFileStream` 新增
    `#[serde(default)] last_msg_id: Option<String>`；新快照写入 `Some`；
    旧快照缺字段时按最后一条存储消息的 `Nats-Msg-Id` 回退，否则为空。
- `publish_config` 元组增加 `last_msg_id`；在 `expected_rejection` 中，期望
  stream 与期望 last sequence 检查之后增加：
  - `Nats-Expected-Last-Msg-Id` 非空且 != `last_msg_id` → 400/10070/
    `wrong last msg ID: {last_msg_id}`；
- `Nats-Expected-Last-Subject-Sequence` 改用 `js_expected_u64_header`，mismatch
  时无论 reply 是否存在都 return（不存储、不推进序列）；仅在 reply 非空时发送
  10071 错误 ack。

| 上游 | nats-rs |
|---|---|
| `mset.lmsgId` 为最后存储消息的 `Nats-Msg-Id`，无 ID 时为空 | `JsStream.last_msg_id`，存储/跳过路径按当前 header 更新；快照持久化与旧格式回退 |
| `getExpectedLastMsgId` 非空才检查；!= mset.lmsgId → 10070，描述含实际 ID | `js_header_value("Nats-Expected-Last-Msg-Id")` 过滤空值；!= last_msg_id → 400/10070/`wrong last msg ID: {last_msg_id}` |
| mismatch 不存储、不推进 | 在 rejection 链中返回，未调用 `js_store_message` |
| expected-last-subject-sequence 无 reply 时也拒绝；有 reply 才发错误 ack | 去掉条件中的 reply 限制，仅发送 ack 受 reply 控制 |
| 启动重建 lmsgId、purge/删除/集群恢复语义 | 自定义 file 快照持久化与旧快照从末条消息回退；未完整对齐 purge/删除/集群 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["S96 首条 message_id=id-1 → seq1"] --> B["expected_last_message_id=id-1 + message_id=id-2 → seq2"]
    B --> C["expected_last_message_id=id-1（实际 id-2）→ 400/10070"]
    C --> D["expected_last_message_id=id-2，无新 message id → seq3，last_msg_id 置空"]
    D --> E["expected_last_message_id=id-2（实际为空）→ 400/10070"]
    E --> F["无 reply Nats-Expected-Last-Subject-Sequence=0（实际 3）→ 拒绝，状态仍 3/1/3"]
    F --> G["无 reply Nats-Expected-Last-Subject-Sequence=3 → 接受 seq4"]
    G --> H["最终 messages=4 first_seq=1 last_seq=4"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["PUB/HPUB 入站"] --> B["js_headers 过滤"]
    B --> C{"Nats-Expected-Last-Subject-Sequence 存在?"}
    C -- "是" --> D{"等于 subject 最后 seq?"}
    D -- "否" --> E["return；有 reply 时回 10071，无 reply 静默拒绝"]
    D -- "是" --> F["匹配 stream"]
    C -- "否" --> F
    F --> G["expected stream / last sequence 检查"]
    G --> H{"Nats-Expected-Last-Msg-Id 非空?"}
    H -- "是" --> I{"等于 stream.last_msg_id?"}
    I -- "否" --> J["400/10070/wrong last msg ID: 实际值；不存储"]
    I -- "是" --> K["rollup/discard/dedup"]
    H -- "否" --> K
    K --> L["js_store_message；last_msg_id = 当前 Nats-Msg-Id 或空"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["Nats-Msg-Id header（seq1 id-1）"] --> B["JsStream.last_msg_id=id-1"]
    B --> C{"expected_last_message_id 比较"}
    D["Nats-Expected-Last-Msg-Id header"] --> C
    C -- "不匹配" --> E["PubAck error 400/10070 + 实际 ID"]
    C -- "匹配" --> F["js_store_message"]
    F --> G["last_msg_id = 当前消息 Nats-Msg-Id 或空"]
    G --> H["自定义 file snapshot last_msg_id"]
    I["无 reply 的 Nats-Expected-Last-Subject-Sequence"] --> J["js_last_subject_sequence 比较"]
    J -- "不匹配" --> K["静默 return，不存储不推进"]
    J -- "匹配" --> F
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats typed / core
    participant M as processJetStreamMsgWithBatch
    participant S as mset.lmsgId / store last seq
    C->>M: PublishMessage message_id=id-1
    M->>S: 存储 seq1，lmsgId=id-1
    M-->>C: PubAck seq1
    C->>M: expected_last_message_id=id-1 + message_id=id-2
    M->>S: 比较 lmsgId=id-1 通过，存储 seq2，lmsgId=id-2
    M-->>C: PubAck seq2
    C->>M: expected_last_message_id=id-1
    M-->>C: error 400/10070 wrong last msg ID: id-2
    C->>M: expected_last_message_id=id-2（无 message_id）
    M->>S: 存储 seq3，lmsgId 置空
    M-->>C: PubAck seq3
    C->>M: 无 reply expected-last-subject-sequence=0（实际3）
    M->>S: LoadLastSeq=3 比较失败 → 静默拒绝
    C->>M: 无 reply expected-last-subject-sequence=3
    M->>S: 比较通过，存储 seq4
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats typed / core
    participant P as publish_client_message
    participant S as State.js_streams[S96]
    C->>P: message_id=id-1
    P->>S: js_store_message → seq1，last_msg_id=id-1
    P-->>C: PubAck seq1
    C->>P: expected_last_message_id=id-1 + message_id=id-2
    P->>S: expected_rejection 读 last_msg_id=id-1 通过
    P->>S: js_store_message → seq2，last_msg_id=id-2
    P-->>C: PubAck seq2
    C->>P: expected_last_message_id=id-1
    P-->>C: error 400/10070 wrong last msg ID: id-2
    C->>P: expected_last_message_id=id-2（无 message_id）
    P->>S: js_store_message → seq3，last_msg_id 置空
    P-->>C: PubAck seq3
    C->>P: 无 reply expected-last-subject-sequence=0
    P->>S: js_last_subject_sequence=3，mismatch → return（不存储）
    C->>P: 无 reply expected-last-subject-sequence=3
    P->>S: 匹配 → js_store_message seq4
```

## 6. 官方差分与结果

- 新增 websocket 集成
  `jetstream_expected_last_msg_id_and_no_reply_subject_sequence_match_reference_nats_server`：
  候选加载 `jetstream { store_dir }`，官方进程加载等价配置；双方独立 store 目录。
- 官方 async-nats typed 客户端创建 `S96` memory stream：
  1. `message_id("id-1")` 发布 → seq1；
  2. `expected_last_message_id("id-1")` + `message_id("id-2")` → 接受 seq2；
  3. `expected_last_message_id("id-1")`（实际 id-2）→ 400/10070/
     "wrong last msg ID: id-2"，不推进；
  4. `expected_last_message_id("id-2")` 且无新 message id → 接受 seq3，
     `last_msg_id` 置空；
  5. 再次 `expected_last_message_id("id-2")`（实际为空）→ 400/10070/
     "wrong last msg ID: "，不推进；
  6. 无 reply 核心发布带 `Nats-Expected-Last-Subject-Sequence: 0`（此时 subject
     last seq=3）→ 应静默拒绝，stream 状态保持 messages3/first1/last3；
  7. 无 reply 核心发布带 `Nats-Expected-Last-Subject-Sequence: 3` → 接受 seq4，
     最终 messages4/first1/last4。
- **1 个 normalized event** 比较五次期望/普通发布结果、三个阶段 stream 状态
  （msg-id 测试后、无 reply mismatch 后、最终）；候选与官方全部一致；候选直接
  断言 10070 描述、空 last id 错误和无 reply mismatch 未存储。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s98-runtime`，无 WSL/Kiri；结果：Rust
  **499 passed / 0 failed**，lib **75**，WebSocket **62**，参考差分
  **338 passed / 0 failed，977 normalized events**（official async-nats
  **335** + raw/进程 3），96 场景 / 480 图。证据在
  `artifacts/verification/v0.461.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.461.0`
  （4,259,328 字节）。
- 托管 CI 原生 Windows `main` run 52417897236、标签 `v0.461.0` run
  52417905417 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅覆盖单账户、memory stream、普通客户端带/不带 reply 发布的
  `Nats-Expected-Last-Msg-Id` 与无 reply `Nats-Expected-Last-Subject-Sequence`；
  未覆盖 sourced/mirror/跨账户/集群提议/atomic batch/trace。
- `last_msg_id` 覆盖创建、正常存储、Interest 无兴趣跳过与自定义 file 快照
  持久化/旧快照回退；未单独官方差分 purge、消息删除、rollup 删除后或 file
  stream 重启恢复的 `lmsgId` 语义。
- `Nats-Expected-Last-Msg-Id` 的检查顺序在本增量中紧随 expected stream/
  last sequence；上游位于 dedup/rollup 之后的组合错误优先级未逐项对比。
- `Nats-Expected-Last-Subject-Sequence-Subject` 覆盖（后续由 S97 补齐）、
  incompatible-header 组合校验未实现；未验证非数字/空白/超限 numeric header 的
  畸形输入。
- 其余 limits、JetStream 业务与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口
  未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
