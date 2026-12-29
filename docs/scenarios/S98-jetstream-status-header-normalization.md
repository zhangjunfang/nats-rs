# S98 JetStream 入站 header 状态行规范化（`removeHeaderStatusIfPresent`）

**范围**：v0.463.0。上游依据：`server/stream.go:processInboundJetStreamMsg` 在
`msgParts(copyBytes(rmsg))` 之后、`queueInbound` 之前调用
`removeHeaderStatusIfPresent(hdr)`；之后 `processJetStreamMsgWithBatch` 才做
`removeHeaderIfPresent(hdr, ClientInfoHdr)` 与 `maxMsgSize` 等检查。
`server/client.go` 实现：

```go
k := []byte("NATS/1.0")
kl, i := len(k), bytes.IndexByte(hdr, '\r')
if !bytes.HasPrefix(hdr, k) || i <= kl {
    return hdr
}
hdr = append(hdr[:kl], hdr[i:]...)
if len(hdr) == len(emptyHdrLine) {
    return nil
}
return hdr
```

即：

- 只处理以 `NATS/1.0` 开头且第一个 CR 位于 `NATS/1.0` 之后的 header；
- 删除状态行中 `NATS/1.0` 之后到第一个 CR 之间的内容（如 ` 200 OK`），保留
  `NATS/1.0` 与后续用户 headers；
- 规范化后正好等于 `NATS/1.0\r\n\r\n`（12 字节）时返回 nil；
- 核心订阅收到原始 header（包含状态行），该处理只作用于 JetStream 入站副本。

此前 nats-rs 没有实现该状态行去除，带 `NATS/1.0 200 OK` 的 HPUB 在
`max_msg_size`/64KiB header 计算和存储中会保留状态文本。S98 新增
`js_headers_without_status(headers)`（借用/复制 `Cow`），并在
`publish_client_message` 的 JetStream 分支中先于
`js_headers_without_request_info` 调用：

```rust
let status_headers = js_headers_without_status(headers);
let js_headers = js_headers_without_request_info(status_headers.as_deref());
```

过滤链结果用于所有 JetStream 期望 header、rollup、大小限制、去重与
`js_store_message`；核心投递 `publish_with_responders` 仍使用原始 `headers`。

| 上游 | nats-rs |
|---|---|
| 只处理以 `NATS/1.0` 开头且第一个 CR 在 prefix 之后的 header | `js_headers_without_status` 用 `position(b'\r')` 并检查 `cr <= prefix.len()`，否则借用原值 |
| 删除 prefix 后到第一个 CR 的 status 文本，保留原换行与 user headers | 拼接 `hdr[..8] + hdr[cr..]`，`Cow::Owned` |
| 规范化后长度等于 `NATS/1.0\r\n\r\n` 返回 nil | 相等时返回 `None` |
| 状态行去除后才进行 maxMsgSize/64KiB/存储 | 新过滤链先 status，再 request-info，之后进入既有判定/存储 |
| 核心订阅保留原始状态行 | `publish_with_responders` 仍传原始 `headers` |
| 标准 `NATS/1.0\r\n` 不变 | `cr == 8` 时直接借用原 header |

## 1. 业务流程图

```mermaid
flowchart LR
    A["S98 max_msg_size=24 allow_direct"] --> B["raw HPUB: NATS/1.0 200 OK + X-Keep:v，空 payload"]
    B --> C["header 30B → 规范化 23B"]
    C --> D["官方/候选接受 seq1"]
    D --> E["核心订阅: status=200 description=OK X-Keep=v"]
    D --> F["DIRECT.GET 存储: X-Keep=v"]
    G["raw HPUB: 仅 NATS/1.0 200 OK"] --> H["规范化后 nil → 接受 seq2"]
    H --> I["核心订阅 status=200 description=OK"]
    H --> J["DIRECT.GET 存储无 X-Keep"]
    F --> K["最终 messages=2 first_seq=1 last_seq=2"]
    J --> K
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["JetStream 分支收到原始 headers"] --> B{"以 NATS/1.0 开头且 CR>8?"}
    B -- "否" --> C["原 header 不变（标准 NATS/1.0 或无前缀）"]
    B -- "是" --> D["删除 prefix 后到第一个 CR 的状态文本"]
    D --> E{"规范化后长度 == 12?"}
    E -- "是" --> F["js_headers = None"]
    E -- "否" --> G["js_headers = Owned(规范化字节)"]
    C --> H["移除 Nats-Request-Info（S94）"]
    F --> I["后续 max_msg_size/64KiB/rollup/dedup/store"]
    G --> I
    H --> I
    I --> J["核心 publish_with_responders 用原始 headers"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["HPUB 原始 header 字节"] --> B["原始 headers 分支 → 核心订阅（200 OK 保留）"]
    A --> C["JetStream 入站 header 副本"]
    C --> D["定位第一个 CR；prefix=NATS/1.0"]
    D --> E["拼接 prefix + 原 CR 之后字节"]
    E --> F{"len == 12?"}
    F -- "是" --> G["None（空 header line）"]
    F -- "否" --> H["去状态行的 header 字节"]
    G --> I["Nats-Request-Info 过滤"]
    H --> I
    I --> J["header_len / max_msg_size / 64KiB / 存储"]
    J --> K["JsMessage.headers"]
    K --> L["DIRECT.GET 返回（仅用户 X-Keep）"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant R as raw TCP HPUB
    participant S as stream.processInboundJetStreamMsg
    participant M as processJetStreamMsgWithBatch
    participant K as core subscriber
    R->>S: HPUB s98.status (NATS/1.0 200 OK + X-Keep:v, 30B)
    S->>S: msgParts(copyBytes) → removeHeaderStatusIfPresent → 23B
    S->>M: queueInbound(hdr=23B, msg=0B)
    M->>M: removeHeaderIfPresent(Nats-Request-Info) → maxMsgSize 23<=24 → store
    M-->>R: PubAck {"stream":"S98","seq":1}
    S-->>K: 原始 header（status 200 OK + X-Keep:v）
    R->>S: HPUB s98.only (NATS/1.0 200 OK + CRLF)
    S->>M: removeHeaderStatusIfPresent → nil
    M-->>R: PubAck seq2（无用户 headers 存储）
    S-->>K: 原始 header（status 200 OK）
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant R as raw TCP HPUB
    participant P as publish_client_message
    participant N as js_headers_without_status
    participant H as js_headers_without_request_info
    participant S as State.js_streams
    R->>P: HPUB headers (NATS/1.0 200 OK + X-Keep:v)
    P->>N: status_headers = js_headers_without_status(headers)
    N-->>P: Cow::Owned(23B)
    P->>H: js_headers_without_request_info(status_headers)
    H-->>P: Cow::Borrowed(23B)
    P->>P: header_len=23 <= max_msg_size=24
    P->>S: js_store_message(js_headers) → seq1
    P->>P: publish_with_responders(原始 headers) → 核心订阅 200/OK
    P-->>R: PubAck seq1
    R->>P: HPUB 仅 NATS/1.0 200 OK
    P->>N: 规范化后 len=12 → None
    P->>H: None
    P->>S: js_store_message(None) → seq2
    P-->>R: PubAck seq2
```

## 6. 官方差分与结果

- 新增 websocket 集成
  `jetstream_status_header_normalization_matches_reference_nats_server`：
  候选加载 `jetstream { store_dir }`，官方进程加载等价配置；双方独立 store 目录。
- 官方 async-nats typed 客户端创建 `S98` memory stream：
  `max_message_size=24`、`allow_direct=true`、`subjects=["s98.>"]`，并创建核心
  订阅 `s98.>`；raw TCP HPUB 带 reply inbox 发布并读取 PubAck。
- 两条消息：
  1. `NATS/1.0 200 OK\r\nX-Keep: v\r\n\r\n`（30 字节 header）+ 空 payload：
     规范化后 23 字节 ≤24 → 接受 seq1；核心订阅 `status=200`、`description=OK`、
     `X-Keep=v`；DIRECT.GET 存储 `X-Keep=v`；
  2. 仅 `NATS/1.0 200 OK\r\n\r\n`（19 字节）→ 规范化后等于空 header line，
     存储 nil header，接受 seq2；核心订阅 `status=200`、`description=OK`、
     无 `X-Keep`；DIRECT.GET 无 `X-Keep`；
  3. 最终状态 `messages=2 / first_seq=1 / last_seq=2`。
- **1 个 normalized event** 比较两次 PubAck、核心订阅收到的 status/description/
  用户 header 与 DIRECT.GET 的用户 header、最终状态；候选与官方全部一致；
  候选直接断言 30B→23B 下 `max_msg_size=24` 的接受、核心 200/OK 与存储用户
  header。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s101-runtime`，无 WSL/Kiri；结果：Rust
  **501 passed / 0 failed**，lib **75**，WebSocket **64**，参考差分
  **340 passed / 0 failed，979 normalized events**（official async-nats
  **337** + raw/进程 3），98 场景 / 490 图。证据在
  `artifacts/verification/v0.463.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.463.0`
  （4,263,936 字节）。
- 托管 CI 原生 Windows `main` run 52432659036、标签 `v0.463.0` run
  52432667612 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 只验证 `NATS/1.0 200 OK` 状态行加/不加用户 header、空 payload 的 raw HPUB；
  未覆盖其他状态码/描述、无 CR、畸形状态行、状态行与 `Nats-Request-Info`
  同时出现等情况。
- 仅覆盖单账户 memory stream 普通客户端 HPUB；未覆盖 sourced/mirror/跨账户/
  集群提议/atomic batch/file 重启/trace。
- 核心订阅只比较 status/description 与 `X-Keep`，未比较完整 header map 或
  DIRECT.GET 全部系统 header。
- 未实现/未差分其他 header 预处理（如 message TTL/schedule、incompatible
  header 组合）及 limits 业务；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/
  JetStream 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，
  1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
