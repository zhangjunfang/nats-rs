# S99 JetStream `Nats-Rollup` 大小写规范化

**范围**：v0.464.0。上游依据：`server/stream.go` 的 `getRollup`：

```go
r := getHeader(JSMsgRollup, hdr)
if len(r) == 0 {
    return _EMPTY_
}
return strings.ToLower(string(r))
```

`JSMsgRollup = "Nats-Rollup"`。`processJetStreamMsgWithBatch` 对 rollup 值：

- 非空且 `!allowRollupPurge && !sourced` →
  `NewJSStreamRollupFailedError("rollup not permitted")`（code=500、
  err_code=10111、description="rollup not permitted"）；
- 小写化后为 `"sub"` → `rollupSub=true`；
- 小写化后为 `"all"` → `rollupAll=true`；
- 其他值 → `rollup value invalid: %q`（使用小写化后的值）→ 500/10111；
- `sub` 在实际存储前清除同一 subject 的旧消息，`all` 清除整个 stream 的旧消息，
  然后存储新消息并推进序列。

此前 nats-rs 在发布预检查和 `js_store_message` 中都用原始 header 值精确比较
`"sub"`/`"all"`，因此：

- `Nats-Rollup: SUB`/`ALL` 被误判为非法值（500/10111）而不是执行对应 rollup；
- `Nats-Rollup: BOGUS` 的错误描述保留原始大小写 `"BOGUS"`，而上游使用 `"bogus"`。

S99 新增 `js_rollup_value(headers) -> Option<String>`：

```rust
js_header_value(headers, "Nats-Rollup")
    .filter(|value| !value.is_empty())
    .map(str::to_lowercase)
```

- `publish_client_message` 的预检查 `rollup_rejection` 改用该 helper 进行
  allow_rollup/deny_purge、`sub`/`all` 合法性与错误描述判断；
- `js_store_message` 改用该 helper 决定 `sub`/`all` 的清除动作；
- `discard_new_per_subject` 的“是否存在非空 Nats-Rollup”判断保持原样。

| 上游 | nats-rs |
|---|---|
| `getRollup` 空值返回空串，非空做 `strings.ToLower` | `js_rollup_value` 过滤空值并 `to_lowercase` |
| `!allowRollupPurge` 时 500/10111/"rollup not permitted" | 预检查 `rollup_rejection` 对 !allow_rollup/deny_purge 返回相同 |
| `switch`: `sub`/`all` 分支，其他值返回 `rollup value invalid: %q`（小写值） | 预检查用小写字符串匹配与格式化；非法值 500/10111 |
| 实际 rollup 动作在存储前执行 | `js_store_message` 用小写值执行 `sub` 按 subject 清除、`all` 清空 stream |
| `SUB`/`ALL` 应执行 rollup | 规范化后同样执行；`BOGUS` 描述为 `"bogus"` |

## 1. 业务流程图

```mermaid
flowchart LR
    A["S99 allow_rollup allow_direct memory"] --> B["a1 seq1 / b1 seq2 / a2 seq3"]
    B --> C["s99.a + Nats-Rollup: SUB + payload a3"]
    C --> D["小写 sub → 清除 s99.a 旧消息 → 接受 seq4"]
    D --> E["状态 messages=2 first_seq=2 last_seq=4"]
    E --> F["s99.b + Nats-Rollup: ALL + payload b2"]
    F --> G["小写 all → 清空 stream → 接受 seq5"]
    G --> H["状态 messages=1 first_seq=5 last_seq=5"]
    H --> I["s99.a + Nats-Rollup: BOGUS"]
    I --> J["500/10111 rollup value invalid: bogus，不存储"]
    J --> K["最终状态保持 messages=1 first=5 last=5"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["HPUB 入站 → status / Nats-Request-Info 过滤"] --> B["读取 Nats-Rollup"]
    B --> C{"非空?"}
    C -- "否" --> F["无 rollup"]
    C -- "是" --> D["strings.ToLower / js_rollup_value"]
    D --> E{"allow_rollup && !deny_purge?"}
    E -- "否" --> G["500/10111 rollup not permitted，不存储"]
    E -- "是" --> H{"小写值 == sub?"}
    H -- "是" --> I["rollupSub：存储前清除同 subject 消息"]
    H -- "否" --> J{"小写值 == all?"}
    J -- "是" --> K["rollupAll：存储前清空 stream 消息"]
    J -- "否" --> L["500/10111 rollup value invalid: \"小写值\""]
    F --> M["其余大小/discard/dedup 检查与存储"]
    I --> M
    K --> M
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["Nats-Rollup header 原始值"] --> B["js_rollup_value：trim/空值过滤/to_lowercase"]
    B --> C{"sub / all / 其他"}
    C -- "sub" --> D["rollup_rejection 通过；js_store_message 清同 subject"]
    C -- "all" --> E["rollup_rejection 通过；js_store_message 清全 stream"]
    C -- "其他" --> F["与 allow_rollup/deny_purge 一起决定 10111 错误"]
    G["stream.messages"] --> D
    G --> E
    D --> H["存储新消息，seq+1，state 更新"]
    E --> H
    F --> I["PubAck error 500/10111，不存储"]
    H --> J["/stream info state"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats PublishMessage
    participant M as processJetStreamMsgWithBatch
    participant S as stream state/store
    C->>M: s99.a Nats-Rollup=SUB payload a3
    M->>M: getRollup → strings.ToLower("SUB")="sub"
    M->>S: allowRollupPurge true → rollupSub
    M->>S: 清除 s99.a 旧消息，存储 a3 → seq4
    M-->>C: PubAck seq4
    C->>M: s99.b Nats-Rollup=ALL payload b2
    M->>M: getRollup → "all" → rollupAll
    M->>S: 清空 stream，存储 b2 → seq5
    M-->>C: PubAck seq5
    C->>M: s99.a Nats-Rollup=BOGUS payload bad
    M->>M: getRollup → "bogus"；非法
    M-->>C: error 500/10111 rollup value invalid: "bogus"
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats PublishMessage
    participant P as publish_client_message
    participant R as js_rollup_value
    participant S as State.js_streams[S99]
    C->>P: s99.a Nats-Rollup=SUB payload a3
    P->>R: js_headers（status/request-info 过滤后）
    R-->>P: Some("sub")
    P->>P: rollup_rejection: allow_rollup true、sub 合法 → None
    P->>S: js_store_message：rollup=Some("sub")，清 s99.a 旧消息 → seq4
    P-->>C: PubAck seq4
    C->>P: s99.b Nats-Rollup=ALL payload b2
    P->>R: Some("all") → rollup_rejection None
    P->>S: rollup=Some("all")，清空 stream → seq5
    P-->>C: PubAck seq5
    C->>P: s99.a Nats-Rollup=BOGUS payload bad
    P->>R: Some("bogus") → invalid
    P-->>C: error 500/10111 rollup value invalid: "bogus"（不存储）
```

## 6. 官方差分与结果

- 新增 websocket 集成
  `jetstream_rollup_header_case_normalization_matches_reference_nats_server`：
  候选加载 `jetstream { store_dir }`，官方进程加载等价配置；双方独立 store 目录。
- 官方 async-nats typed 客户端创建 `S99` memory stream：
  `allow_rollup=true`（wire 字段 `allow_rollup_hdrs`）、`allow_direct=true`；
  请求配置中设置 `allow_rollup_hdrs: true` 由官方进程等价加载。
- 执行：
  1. `s99.a` → seq1、`s99.b` → seq2、`s99.a` → seq3；
  2. `s99.a` + `Nats-Rollup: SUB` + payload a3 → 小写 `sub`，清除同 subject
     seq1/seq3，接受 seq4；状态 `messages=2 / first_seq=2 / last_seq=4`；
  3. `s99.b` + `Nats-Rollup: ALL` + payload b2 → 小写 `all`，清空 stream，
     接受 seq5；状态 `messages=1 / first_seq=5 / last_seq=5`；
  4. `s99.a` + `Nats-Rollup: BOGUS` + payload bad → 500/10111/
     `rollup value invalid: "bogus"`，不存储；最终状态保持
     `messages=1 / first_seq=5 / last_seq=5`。
- **1 个 normalized event** 比较三次普通发布、两次大写 rollup 结果、非法大写
  值错误与三个阶段 stream 状态；候选与官方全部一致；候选直接断言 seq4/5、
  状态与 10111 小写错误描述。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s102-runtime`，无 WSL/Kiri；结果：Rust
  **502 passed / 0 failed**，lib **75**，WebSocket **65**，参考差分
  **341 passed / 0 failed，980 normalized events**（official async-nats
  **338** + raw/进程 3），99 场景 / 495 图。证据在
  `artifacts/verification/v0.464.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.464.0`
  （4,273,664 字节）。
- 托管 CI 原生 Windows `main` run 52441018555、标签 `v0.464.0` run
  52441025600 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅覆盖单账户 memory stream、typed `PublishMessage` 的 `allow_rollup_headers`
  场景下 `SUB`、`ALL`、`BOGUS` 三个 ASCII 大写值；未覆盖混合大小写/Unicode/
  空白值、`allow_rollup_hdrs=false` 的 "rollup not permitted" 专项、审计
  细节或其他 header 组合。
- 只验证 store state 的 messages/first_seq/last_seq，未额外读取每条被清除消息
  或 consumer pending 的完整效果（由既有 lower-case rollup 测试覆盖）；未覆盖
  sourced/mirror/跨账户/集群提议/atomic batch/file 重启/trace。
- 未实现/未差分消息 TTL/schedule、incompatible-header 组合、其他 limits 业务；
  其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
