# S102 JetStream 消息级 TTL（`Nats-TTL`）

**范围**：v0.467.0。上游依据：`server/stream.go` 的
`AllowMsgTTL`、`getMessageTTL`/`parseMessageTTL` 与
`server/memstore.go` 的 TTL 定时与 `expireMsgs`：

- `Nats-TTL` 通过 exact-case `getHeader` 读取，空值/缺失为 `0`（无消息级 TTL）；
- 大小写不敏感 `never` 返回 `-1`，表示永不过期；
- 先按 Go `time.ParseDuration` 解析：
  - 小于 1 秒（含 `500ms`、`0`、`1.5s` 之外的短 duration）→
    400/10165/"invalid per-message TTL"；
  - 合法且 ≥1 秒 → `int64(dur.Seconds())`，小数秒向下截断
    （如 `1.5s` → 1 秒、`1500ms` → 1 秒）；
- duration 解析失败时回退到上游自定义 `parseInt64`（仅 ASCII 数字、无符号、
  允许前导零）；结果为负数或解析失败 → 10165，数字 `0`/`00` 表示无 TTL；
- 合法非零 TTL（正数或 `never`）在 `allow_msg_ttl=false` 的流上 →
  400/10166/"per-message TTL is disabled"；无效 TTL 仍为 10165，而不是 10166；
- 存储时保留原始 `Nats-TTL` header；正 TTL 在发布后 N 秒到期，
  `never` 不受 stream `max_age` 影响；普通消息和正 TTL 消息同时受
  `max_age` 约束，取更早到期者；
- 到期删除消息并更新 `messages/first_seq/last_seq`，同时终止该消息对应的
  pending consumer 记录。

候选实现：

- `js_expire_stream` 不再在 `max_age==0` 时直接返回，而是逐消息读取
  `js_message_ttl`：
  - `ttl < 0` → 永不过期（跳过 `max_age`）；
  - `allow_msg_ttl` 为真且 `ttl > 0` → 超过该整秒数即过期；
  - 任何其他情况按 stream `max_age` 判断。
- 发布入口用过滤后的 headers 调用 `js_message_ttl`：
  - 非零正/负 TTL 且流未启用时，先按上游优先级检查 expected stream，再返回 10166；
  - 无效 TTL 延迟到期望/rollup/去重/计数器检查之后、存储之前返回 10165。
- 新增 `js_parse_int64_decimal_wrapping` 镜像上游 `parseInt64` 的数字与回绕语义。
- 新增 lib 单测 `message_ttl_parser_matches_upstream_examples` 覆盖 duration、
  整数秒、`never` 大小写、前导零、前导空格、尾随空格、短 duration、负数、
  无效整数、缺省/空值与小写 key 忽略。

| 上游 | nats-rs |
|---|---|
| exact-case `Nats-TTL`，缺失/空 → 0 | `js_header_value` + 空值过滤 → `Ok(0)` |
| `strings.ToLower(ttl)=="never"` → -1 | `eq_ignore_ascii_case("never")` → `Ok(-1)` |
| `time.ParseDuration` 成功但 `<1s` → 10165 | `js_parse_go_duration` 后 `<1s` → `Err` |
| duration 秒数取整 | `duration / 1_000_000_000` |
| duration 失败回退 `parseInt64`（数字回绕） | `js_parse_int64_decimal_wrapping` |
| 合法非零 TTL 禁用 → 10166，无效 → 10165 | 提前 10166（expected stream 优先）；无效延迟 10165 |
| `StoreMsg(..., ttl)` 注册 TTL 定时 | 不新增字段；从保留 header 解析 TTL，由 10ms 维护循环到期 |
| `ttl<0` 跳过 `max_age` | `js_expire_stream` 对 `ttl<0` 直接返回未过期 |
| 正 TTL 与 `max_age` 取更早者 | 两个条件分别判断，任一满足即删除 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["S102D 未启用 TTL"] --> B["普通发布 → seq1"]
    B --> C["Nats-TTL 1s / NEVER / 1 → 10166"]
    C --> D["500ms / something / 0 / 带尾随空格 → 10165"]
    D --> E["Nats-TTL 00 → 无 TTL，接受 seq2"]
    F["S102 启用 TTL"] --> G["500ms / something / 0 / -1 / -1s → 10165"]
    G --> H["普通 seq1；1s seq2；1 seq3；1.5s seq4；3s seq5"]
    H --> I["约 1s 后 seq2/3/4 到期，剩 seq1 与 seq5"]
    I --> J["约 3s 后 seq5 到期，仅剩普通消息 seq1"]
    K["S102N allow_msg_ttl + max_age=1s"] --> L["seq1 Nats-TTL never；seq2 普通；seq3 Nats-TTL 5s"]
    L --> M["1s 后普通与 5s 均受 max_age 到期，only never 保留"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["读取 exact-case Nats-TTL"] --> B{"缺失或空?"}
    B -- "是" --> C["Ok(0) 无消息级 TTL"]
    B -- "否" --> D{"忽略大小写等于 never?"}
    D -- "是" --> E["Ok(-1) 永不过期"]
    D -- "否" --> F{"Go duration 解析成功?"}
    F -- "是" --> G{"<1s?"}
    G -- "是" --> H["Err → 10165"]
    G -- "否" --> I["整秒 TTL = duration/1e9"]
    F -- "否" --> J["parseInt64 数字回绕"]
    J --> K{"结果<0?"}
    K -- "是" --> H
    K -- "否" --> L["Ok(整数值，0 表示无 TTL)"]
    I --> M{"TTL 非零且 allow_msg_ttl=false?"}
    L --> M
    E --> M
    H --> N["延迟到去重/计数器之后返回 10165"]
    M -- "是" --> O["expected stream 先检查；否则 10166"]
    M -- "否" --> P["存储消息并保留 header"]
    P --> Q["js_expire_stream：never 跳过；正 TTL 与 max_age 任一到期则删除"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["Nats-TTL header value"] --> B["js_message_ttl"]
    B --> C["0 / -1 / 正整数秒"]
    B --> D["Err → 10165"]
    C --> E{"allow_msg_ttl 与零值"}
    E --> F["禁用且非零 → 10166"]
    E --> G["接受：存储消息 headers 原样保留 TTL 文本"]
    G --> H["js_expire_stream 10ms tick"]
    H --> I["从 headers 再解析 TTL"]
    I --> J["0：仅 max_age"]
    I --> K["-1：永不过期，绕过 max_age"]
    I --> L["正数：elapsed ≥ TTL 秒 或 ≥ max_age"]
    L --> M["删除消息、终止 pending、更新 first/last seq"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats PublishMessage
    participant M as processJetStreamMsgWithBatch
    participant T as getMessageTTL
    participant S as store.StoreMsg
    C->>M: Nats-TTL: 1s，allow_msg_ttl=false
    M->>T: parseMessageTTL
    T-->>M: ttl=1
    M-->>C: 400/10166 per-message TTL is disabled
    C->>M: Nats-TTL: something
    M->>T: 构造阶段解析失败（忽略，ttl=0）
    M->>M: 期望/rollup/去重检查通过
    M->>T: 存储前再次解析
    T-->>M: error
    M-->>C: 400/10165 invalid per-message TTL
    C->>M: Nats-TTL: 1s，allow_msg_ttl=true
    M->>S: StoreMsg(hdr, msg, ttl=1)
    S-->>M: 注册 1s TTL / 返回 seq2
    M-->>C: PubAck seq2
    S->>S: expireMsgs：正 TTL 到期删除；never 跳过 max_age
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats PublishMessage
    participant P as publish_client_message
    participant T as js_message_ttl
    participant E as js_expire_stream
    C->>P: Nats-TTL: 1s，allow_msg_ttl=false
    P->>T: 解析
    T-->>P: Ok(1)
    P-->>C: 10166 per-message TTL is disabled
    C->>P: Nats-TTL: something
    P->>T: 解析失败
    P->>P: 期望/rollup/去重/计数器检查
    P-->>C: 10165 invalid per-message TTL
    C->>P: Nats-TTL: 1s，allow_msg_ttl=true
    P->>P: js_store_message（保留原始 header）
    P-->>C: PubAck seq2
    loop 每 10ms 维护 tick
        E->>T: 逐消息解析 Nats-TTL
        T-->>E: 0 / -1 / 正数 / Err
        E->>E: never 不变；正 TTL 或 max_age 到期则删除
    end
```

## 6. 官方差分与结果

- 新增 lib 单测 `message_ttl_parser_matches_upstream_examples`：
  `1s/1.5s/1500ms/2s/1m` → 1/1/1/2/60 秒，`1` → 1，`00` → 0，
  `never/NEVER/Never` → -1，前导空格合法，`500ms/0/something/-1/-1s/尾随空格`
  无效，缺失/空值/小写 key 为 0。
- 新增 websocket 官方差分 `jetstream_message_ttl_matches_reference_nats_server`：
  - `S102D` 未启用 TTL：普通发布 seq1；`1s`、`NEVER`、`1` 返回 10166；
    `500ms`、`something`、`0`、`"1s "` 返回 10165；`00` 接受 seq2，
    状态 `2/1/2`；
  - `S102` 启用 TTL：`500ms`、`something`、`0`、`-1`、`-1s` 均 10165 且不存储；
    普通 seq1、`1s` seq2、`1` seq3、`1.5s` seq4、`3s` seq5；
    立即状态 `5/1/5`；`DIRECT.GET` seq2 payload `ttl-one`、原 header `1s`；
    等待到 `messages=2` 时 seq2/3/4 已不存在、seq5 存在，状态 `2/1/5`；
    再等待到 `messages=1` 时 seq1 存在、seq5 不存在，最终 `1/1/5`；
  - `S102N` 启用 TTL 且 `max_age=1s`：`never` seq1、普通 seq2、
    `5s` seq3 立即状态 `3/1/3`；1 秒后仅 seq1 存在（`1/1/3`），
    证明 `never` 绕过 `max_age`、普通消息与正 TTL 受 `max_age` 约束。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致；候选直接断言
  所有错误、TTL 到期阶段、DIRECT.GET 存储 header 与最终状态。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s105-runtime`，无 WSL/Kiri；结果：Rust
  **506 passed / 0 failed**，lib **76**，WebSocket **68**，参考差分
  **344 passed / 0 failed，983 normalized events**（official async-nats
  **341** + raw/进程 3），102 场景 / 510 图。证据在
  `artifacts/verification/v0.467.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.467.0`
  （4,286,976 字节）。
- 托管 CI 原生 Windows `main` run 52456006652、标签 `v0.467.0` run
  52456015101 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅单账户 memory stream typed `PublishMessage` 的 `Nats-TTL`；未覆盖
  sourced/mirror 流中 TTL 原样转发后由启用/禁用更新触发的到期、跨账户、集群、
  file store 重启/恢复、trace、atomic/batch。
- 未覆盖 subject delete marker、`subject_delete_marker_ttl` 对 TTL 的最小值
  抬升与 marker 生成；未覆盖 message scheduling 的
  `Nats-Schedule-TTL`/`Nats-Scheduler` 语义。
- 未覆盖 TTL 到期对 push consumer、pull pending、`max_deliver`、
  `ack_wait` 重投递的完整影响；仅在删除路径调用既有 pending 终止 helper。
- 未覆盖 TTL 与 `max_msgs`/`max_bytes`/rollup/去重窗口清理的复杂交互，
  也未官方差分 `10165` 与 `10166` 同其他拒绝 header 的所有优先级组合。
- 其余 limits、JetStream 业务与 P0/Connz/TLS/JWT/operator/多账户/慢消费者
  缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0
  未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
