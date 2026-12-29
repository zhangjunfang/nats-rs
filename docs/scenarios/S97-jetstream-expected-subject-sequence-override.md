# S97 JetStream `Nats-Expected-Last-Subject-Sequence-Subject` 覆盖与 10193

**范围**：v0.462.0。上游依据：`server/stream.go` 定义
`JSExpectedLastSubjSeq = "Nats-Expected-Last-Subject-Sequence"` 与
`JSExpectedLastSubjSeqSubj = "Nats-Expected-Last-Subject-Sequence-Subject"`。
`processJetStreamMsgWithBatch` 在期望 stream 检查之后执行：

- 若 `Nats-Expected-Last-Subject-Sequence` 存在且非空：
  - `seqSubj := subject`，如果 `Nats-Expected-Last-Subject-Sequence-Subject`
    非空则 `seqSubj = optSubj`；
  - `fseq, err := store.LoadLastSeq(seqSubj)`；
  - 若 `err == ErrStoreMsgNotFound && seq == 0`，则 `fseq = 0, err = nil`；
  - `err != nil || fseq != seq` 时返回
    `NewJSStreamWrongLastSequenceError(fseq)`（code=400、err_code=10071、
    description="wrong last sequence: {fseq}"）；
- 否则若只存在 Subj 覆盖 header（没有对应 sequence header）：
  - 返回 `NewJSStreamExpectedLastSeqPerSubjectInvalidError()`（code=400、
    err_code=10193、description="missing sequence for expected last sequence per
    subject"）；
- 失败不存储、不推进序列；有 reply 时发送错误 PubAck。

此前 nats-rs 只读取 `Nats-Expected-Last-Subject-Sequence` 并使用当前发布 subject
与“首个匹配 subject 的 stream”计算 last seq，不支持覆盖 subject，也没有 10193
错误。S97 实现：

- 新增 `State.js_last_sequence_for_subject_in_stream(stream_name, subject)`：
  在已匹配的当前 stream 内按精确 subject 取最大消息 seq，缺失为 0（对应上游
  `LoadLastSeq` 的 0/fseq 语义）；
- 在 `publish_client_message` 预先解析：
  - `expected_subject_sequence = js_expected_u64_header("Nats-Expected-Last-Subject-Sequence")`；
  - `sequence_subject_override = js_header_value("Nats-Expected-Last-Subject-Sequence-Subject")`
    过滤空值；
- 当 sequence 或 override 任一存在，且当前发布 subject 能匹配 stream 时：
  - 由原始发布 subject 找到 stream 名称；
  - sequence 存在：`sequence_subject = override.unwrap_or(subject)`，在该 stream
    内取 `actual`，与 expected 不等 → 400/10071/"wrong last sequence: {actual}"；
  - 只有 override（sequence 缺失/空）→ 400/10193/"missing sequence for expected
    last sequence per subject"；
  - 无论 reply 是否存在都 return；仅 reply 非空时发送 ack error。

| 上游 | nats-rs |
|---|---|
| 覆盖 header 精确名称 `Nats-Expected-Last-Subject-Sequence-Subject` | 同一精确 header 名，`js_header_value` 空值过滤 |
| 默认使用发布 subject，override 非空时改为该 subject | `override.unwrap_or(subject)` |
| 在当前 stream 的 store 中 `LoadLastSeq(seqSubj)` | `js_last_sequence_for_subject_in_stream(stream_name, seqSubj)`，未出现 subject 为 0 |
| 不匹配返回 10071，描述含实际 fseq | 400/10071/"wrong last sequence: {actual}" |
| 只有 override 无 sequence 返回 10193 | sequence helper 返回 None 且 override 存在 → 400/10193/缺失 sequence 描述 |
| 失败不存储、不推进 | 在匹配 stream 后立即 return，未进入 `js_store_message` |

## 1. 业务流程图

```mermaid
flowchart LR
    A["S97: s97.a seq1"] --> B["s97.b seq2"]
    B --> C["s97.a seq3"]
    C --> D["s97.a 发布，override=s97.b，expected=3"]
    D --> E["s97.b 实际 seq=2 → 400/10071 wrong last sequence: 2"]
    E --> F["s97.a 发布，override=s97.b，expected=2 → 接受 seq4"]
    F --> G["s97.b 发布，仅 override=s97.a 无 expected → 400/10193"]
    G --> H["s97.b 发布，override=s97.c，expected=1 → 10071 wrong last sequence: 0"]
    H --> I["最终 messages4 first_seq1 last_seq4"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["发布进入 JetStream 分支"] --> B["解析 expected-last-subject-sequence 与 override"]
    B --> C{"sequence 或 override 存在?"}
    C -- "否" --> G["继续后续期望/存储检查"]
    C -- "是" --> D{"原始 subject 匹配 stream?"}
    D -- "否" --> G
    D -- "是" --> E{"sequence 存在?"}
    E -- "否" --> F["400/10193/missing sequence for expected last sequence per subject"]
    E -- "是" --> H["seqSubj = override 或原始 subject"]
    H --> I["当前 stream 内按精确 seqSubj 取 last seq，缺失 0"]
    I --> J{"actual == expected?"}
    J -- "否" --> K["400/10071/wrong last sequence: actual"]
    J -- "是" --> G
    F --> L["有 reply 才发送 error ack；无 reply 静默；return 不存储"]
    K --> L
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["Nats-Expected-Last-Subject-Sequence header"] --> C["expected u64"]
    B["Nats-Expected-Last-Subject-Sequence-Subject header"] --> D["seqSubj 覆盖"]
    E["原始 publish subject"] --> F["匹配 stream_name"]
    F --> G["State.js_streams[stream_name]"]
    D --> H["精确 subject 最后 seq（缺失 0）"]
    G --> H
    C --> I["比较"]
    H --> I
    I -- "不等" --> J["PubAck error 400/10071 actual"]
    D --> K{"有无 sequence?"}
    K -- "无" --> L["PubAck error 400/10193"]
    I -- "相等" --> M["继续其余检查并存储"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats PublishMessage typed
    participant M as processJetStreamMsgWithBatch
    participant S as stream store
    C->>M: s97.a expected-last-subject-seq=3 + override Subj=s97.b
    M->>S: LoadLastSeq("s97.b") = 2
    M-->>C: error 400/10071 wrong last sequence: 2
    C->>M: s97.a expected=2 + override s97.b
    M->>S: LoadLastSeq("s97.b") = 2 → store seq4
    M-->>C: PubAck seq4
    C->>M: s97.b 仅 override=s97.a 无 sequence
    M-->>C: error 400/10193 missing sequence for expected last sequence per subject
    C->>M: s97.b expected=1 + override s97.c（不存在）
    M->>S: LoadLastSeq("s97.c") 未找到且 seq!=0 → fseq=0
    M-->>C: error 400/10071 wrong last sequence: 0
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats PublishMessage typed
    participant P as publish_client_message
    participant S as State.js_streams[S97]
    C->>P: s97.a expected=3 + override Subj=s97.b
    P->>S: js_last_subject_sequence("s97.a") → stream S97
    P->>S: js_last_sequence_for_subject_in_stream("S97","s97.b") = 2
    P-->>C: error 400/10071 wrong last sequence: 2（return）
    C->>P: s97.a expected=2 + override s97.b
    P->>S: actual=2 == expected → js_store_message seq4
    P-->>C: PubAck seq4
    C->>P: s97.b 仅 override=s97.a
    P->>S: expected None + override Some → 400/10193
    P-->>C: error 400/10193
    C->>P: s97.b expected=1 + override s97.c
    P->>S: actual=0 → mismatch
    P-->>C: error 400/10071 wrong last sequence: 0
```

## 6. 官方差分与结果

- 新增 websocket 集成
  `jetstream_expected_subject_sequence_override_matches_reference_nats_server`：
  候选加载 `jetstream { store_dir }`，官方进程加载等价配置；双方独立 store 目录。
- 官方 async-nats typed 客户端创建 `S97` memory stream：
  1. `s97.a` 普通发布 → seq1；`s97.b` 普通发布 → seq2；`s97.a` 普通发布 → seq3；
  2. `s97.a` 发布，`expected_last_subject_sequence(3)` +
     `Nats-Expected-Last-Subject-Sequence-Subject: s97.b`：
     默认原始 subject s97.a 最后 seq=3 本会匹配，但 override 后 s97.b 实际
     seq=2 → 400/10071/"wrong last sequence: 2"，证明覆盖生效；
  3. `s97.a` 发布，`expected_last_subject_sequence(2)` + override `s97.b` →
     接受 seq4；
  4. `s97.b` 发布，仅 override `s97.a`、无 expected sequence → 400/10193/
     "missing sequence for expected last sequence per subject"；
  5. `s97.b` 发布，`expected_last_subject_sequence(1)` + override `s97.c`
     （stream 内不存在）→ 400/10071/"wrong last sequence: 0"；
  6. 最终状态 `messages=4 / first_seq=1 / last_seq=4`。
- **1 个 normalized event** 比较三次普通发布、四次覆盖/错误发布与最终状态；
  候选与官方全部一致；候选直接断言 10071 实际 seq=2/0 与 10193 描述。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s99-runtime`，无 WSL/Kiri；结果：Rust
  **500 passed / 0 failed**，lib **75**，WebSocket **63**，参考差分
  **339 passed / 0 failed，978 normalized events**（official async-nats
  **336** + raw/进程 3），97 场景 / 485 图。证据在
  `artifacts/verification/v0.462.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.462.0`
  （4,262,912 字节）。
- 托管 CI 原生 Windows `main` run 52422236727、标签 `v0.462.0` run
  52422246053 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅覆盖单账户 memory stream、普通客户端带 reply 发布的
  `Nats-Expected-Last-Subject-Sequence` 与 `Nats-Expected-Last-Subject-Sequence-Subject`
  覆盖；未覆盖 sourced/mirror/跨账户/集群提议/atomic batch/trace。
- 只验证 typed `PublishMessage` 生成的精确十进制 expected 与 clean override
  subject；空值/非法数字/越界、override 指向包含通配或非法 subject、override
  subject 同时存在于另一个 stream 的情况未单独差分。
- 未验证无 reply 发布下的覆盖/10193 组合（与 S96 无 reply last-subject-sequence
  拒绝逻辑共用同一 block）；未覆盖 file stream 重启恢复。
- 未实现 incompatible-header（rollup/expected/increment）组合校验、其他保留
  header 或命令式 API 的完整语义；其余 limits、JetStream 业务与
  P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；
  **不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、
  性能 A/B 后置门禁不启动。
