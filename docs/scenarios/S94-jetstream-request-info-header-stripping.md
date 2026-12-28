# S94 JetStream 入站移除 `Nats-Request-Info` header

**范围**：v0.459.0。上游依据：`server/accounts.go` 定义
`ClientInfoHdr = "Nats-Request-Info"`；`server/stream.go` 的
`processJetStreamMsgWithBatch` 在序列检查之后、`maxMsgSize` 检查之前执行：

```go
if len(hdr) > 0 {
    hdr = removeHeaderIfPresent(hdr, ClientInfoHdr)
}
```

`server/client.go:removeHeaderIfPresent` 循环查找精确大小写的 key：

- 要求 key 前有 CRLF、紧跟 `:`，并从 key 起查找行尾 CRLF；
- 删除整行（包含行尾 CRLF）；
- 如果剩余 header 长度 `<= len(emptyHdrLine)`（`NATS/1.0\r\n\r\n`，12 字节），
  返回 nil。

该剥离作用于 `processInboundJetStreamMsg` 复制出的 JetStream 入站消息；普通核心
订阅仍收到原始 header。移除后的 header 才参与 `max_msg_size`、64KiB header
上限、rollup、`Nats-Msg-Id` 去重与 stream 存储。

此前 nats-rs 在 JetStream 发布预检查与存储前未移除该 header，会把它计入
`max_msg_size` 并存入 stream。现有实现在 `publish_client_message` 的
JetStream 分支新增：

- `js_headers_without_request_info(headers)`：先检测是否存在有效
  `Nats-Request-Info` 行；不存在则借用原始字节（`Cow::Borrowed`），存在则复制
  并逐行删除；全部 header 行被删光后返回 `None`；
- 使用过滤后的 `js_headers` 进行 `Nats-Expected-Last-Subject-Sequence`、rollup、
  `max_msg_size`、header 64KiB、discard-new `max_bytes` 记录大小与
  `Nats-Msg-Id` 去重判断，并传入 `js_store_message`；
- 核心投递调用 `publish_with_responders` 仍使用原始 `headers`，不改变普通
  订阅者收到的 header。

| 上游 | nats-rs |
|---|---|
| `ClientInfoHdr` 为精确字符串 `Nats-Request-Info` | `header_key_index` 精确匹配同一 key |
| 要求 key 位于 CRLF 行首且紧跟 `:` | 同一字节检查，并保留 Go 的相对偏移 `<2` 语义 |
| 删除整行含 CRLF，循环移除所有出现 | `drain` 删除行尾 CRLF，循环直到无有效匹配 |
| 剩余 header 长度 <=12 返回 nil | 过滤后只余 `NATS/1.0\r\n\r\n` 时返回 `None` |
| 剥离后才做 `max_msg_size`/64KiB/存储 | pre-check、`js_store_message` 使用 `js_headers` |
| 核心订阅保留原始 header | `publish_with_responders` 使用原始 `headers` |
| 跨账户导入、sourced/mirror、集群/批量路径 | 候选仅单账户普通 PUB/HPUB 入站 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 S94 max_msg_size=30 allow_direct"] --> B["发布 header: Nats-Request-Info(60B) + X-Keep:v，空 payload"]
    B --> C["原始 header 104B，剥离后 23B"]
    C --> D["官方与候选均接受 seq1"]
    D --> E["核心订阅收到原始两个 header"]
    D --> F["DIRECT.GET 存储消息仅有 X-Keep:v"]
    G["发布仅 Nats-Request-Info header"] --> H["剥离后无 header → 接受 seq2"]
    H --> I["核心订阅仍含 Nats-Request-Info"]
    H --> J["DIRECT.GET 存储消息不含 Nats-Request-Info"]
    F --> K["最终 messages=2 first=1 last=2"]
    J --> K
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["HPUB 匹配 stream"] --> B["复制/借用 header 并移除 Nats-Request-Info"]
    B --> C{"过滤后仅余 NATS/1.0 空 header?"}
    C -- "是" --> D["js_headers = None"]
    C -- "否" --> E["js_headers = 过滤后的 header 字节"]
    D --> F["按 max_msg_size / 65535 检查"]
    E --> F
    F -- "超限" --> G["返回 10054 / 10097，不存储"]
    F -- "合法" --> H["rollup / discard-new / Nats-Msg-Id 检查"]
    H --> I["js_store_message 存过滤后的 headers"]
    I --> J["核心 publish_with_responders 用原始 headers"]
    J --> K["发送 PubAck"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["HPUB 原始字节"] --> B["原始 headers 分支 → 核心订阅"]
    A --> C["JetStream 入站 headers"]
    C --> D["header_key_index 定位 Nats-Request-Info 行"]
    D --> E["删除行（含 CRLF）直至无匹配"]
    E --> F{"剩余长度 <= 12?"}
    F -- "是" --> G["None（无 headers）"]
    F -- "否" --> H["过滤后 header 字节"]
    G --> I["header_len=0 + payload"]
    H --> J["header_len + payload"]
    I --> K["大小/rollup/discard/dedup 判断"]
    J --> K
    K --> L["存储的 JsMessage.headers"]
    L --> M["DIRECT.GET 返回移除后的用户 headers"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats typed
    participant S as stream.processInboundJetStreamMsg
    participant M as processJetStreamMsgWithBatch
    participant K as core subscriber
    C->>S: HPUB s94.header (Nats-Request-Info 60 + X-Keep:v)
    S->>S: copyBytes → msgParts → queueInbound
    S->>M: hdr(104B), msg(0B)
    M->>M: removeHeaderIfPresent(hdr, "Nats-Request-Info")
    M->>M: len(hdr)=23 <= MaxMsgSize 30 → store
    M-->>C: PubAck seq1
    S-->>K: 原始 header（Nats-Request-Info + X-Keep）
    C->>M: 仅 Nats-Request-Info 的 HPUB
    M->>M: 移除后返回 nil；store without headers
    M-->>C: PubAck seq2
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats typed
    participant P as publish_client_message
    participant H as js_headers_without_request_info
    participant S as State.js_streams
    C->>P: HPUB with headers
    P->>H: headers
    H-->>P: Cow::Owned(过滤后 23B) / Cow::Borrowed / None
    P->>P: header_len=23，max_msg_size=30 检查
    P->>S: js_store_message(js_headers)
    S-->>P: (S94, seq1)
    P->>P: publish_with_responders(原始 headers) → 核心订阅
    P-->>C: PubAck seq1
    C->>P: 仅 Nats-Request-Info 的 HPUB
    P->>H: 过滤后返回 None
    P->>S: js_store_message(None)
    P-->>C: PubAck seq2
```

## 6. 官方差分与结果

- 新增 websocket 集成
  `jetstream_request_info_header_stripped_matches_reference_nats_server`：
  候选加载 `jetstream { store_dir }`，官方进程加载等价配置；双方独立 store 目录。
- 官方 async-nats typed 客户端创建 `S94` memory stream：
  `max_message_size=30`、`allow_direct=true`、`subjects=["s94.>"]`。
- 先创建核心订阅 `s94.>`，发布带 headers 的消息：
  1. 第一条：`Nats-Request-Info` 值 60 字节 + `X-Keep: v`，空 payload。
     原始 header 块 104 字节（>30），移除该行后 23 字节（<=30），应被接受；
     DIRECT.GET seq1 有 `X-Keep=v` 且无 `Nats-Request-Info`；核心订阅收到两个
     原始 header，seq1。
  2. 第二条：仅 `Nats-Request-Info`（60 字节），空 payload。移除后 header 为空，
     应被接受 seq2；核心订阅仍收到原始 header；DIRECT.GET seq2 不含
     `Nats-Request-Info`。
  3. 最终 stream 状态 `messages=2 / first_seq=1 / last_seq=2`。
- **1 个 normalized event** 比较两次发布的成功/seq/错误、核心订阅收到的
  `Nats-Request-Info` 与 `X-Keep`、DIRECT.GET 存储消息的对应 header、最终状态；
  候选与官方全部一致；候选直接断言过滤后的存储结果与核心原始 header。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s96-runtime`，无 WSL/Kiri；结果：Rust
  **497 passed / 0 failed**，lib **75**，WebSocket **60**，参考差分
  **336 passed / 0 failed，975 normalized events**（official async-nats
  **333** + raw/进程 3），94 场景 / 470 图。证据在
  `artifacts/verification/v0.459.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.459.0`
  （4,256,768 字节）。
- 托管 CI 原生 Windows `main` run 52406842888、标签 `v0.459.0` run
  52406852927 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅覆盖精确大小写的 `Nats-Request-Info` 行，与 Go `getHeaderKeyIndex` 一致；
  `nats-request-info` 等不同大小写不剥离。
- 仅覆盖单账户普通客户端 PUB/HPUB 到 memory stream 的 JetStream 入站路径；
  未覆盖账户导入/跨账户生成、sourced/mirror、集群提议、atomic batch、file
  stream 重启恢复、trace 等路径。
- 只比较核心订阅和 DIRECT.GET 中 `Nats-Request-Info`/`X-Keep` 两个用户 header，
  不比较 DIRECT.GET 全部系统 header 或其他 header 顺序/规范化。
- 不影响 `max_msg_size`/64KiB 之外的 limits 执行范围；其余 JetStream 业务、
  P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；
  **不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、
  性能 A/B 后置门禁不启动。
