# S93 JetStream `max_msg_size` 包含 headers 与 64KiB header 上限

**范围**：v0.458.0。上游依据：`server/client.go:msgParts` 把 HPUB 的
`c.pa.hdr` 字节原样作为 `hdr`（包含 `NATS/1.0\r\n...\r\n\r\n`），其余作为
`msg`；`server/stream.go:processInboundJetStreamMsg` 调用 `msgParts` 后交给
`queueInbound`。在 `processJetStreamMsgWithBatch` 中先检查：

- `maxMsgSize >= 0 && (len(hdr) > maxMsgSize || len(msg) > maxMsgSize-len(hdr))`
  → 返回 `NewJSStreamMessageExceedsMaximumError()`：code=400、err_code=10054、
  description="message size exceeds maximum allowed"；
- 随后 `len(hdr) > math.MaxUint16`（65535）→
  `NewJSStreamHeaderExceedsMaximumError()`：code=400、err_code=10097、
  description="header size exceeds maximum allowed of 64k"；
- 被拒绝的消息不写入 stream、不推进序列号。

此前 nats-rs 的普通发布路径只检查 `payload.len() > max_msg_size`，没有把 HPUB
的 header 字节计入 `max_msg_size`，也没有实现 64KiB header 上限。

nats-rs 在 `publish_client_message` 的 stream 预检查中补齐：

- `header_len = headers.map_or(0, <[u8]>::len)`，与官方 `len(hdr)` 同义；
- `max_msg_size >= 0` 时，`header_len > max_msg_size` 或
  `payload.len() > max_msg_size - header_len` → 返回
  `code=400 / err_code=10054 / "message size exceeds maximum allowed"`；
- `header_len > u16::MAX`（65535）→ 返回
  `code=400 / err_code=10097 / "header size exceeds maximum allowed of 64k"`；
- 错误通过 reply subject 返回，不存储消息，不推进 stream 序列号。

| 上游 | nats-rs |
|---|---|
| `len(hdr)` 包含 `NATS/1.0` 状态行、用户 headers 与结尾 CRLFCRLF | `headers` 为 HPUB `header_len` 原始切片，`header_len` 直接取长度 |
| `max_msg_size` 按 header + payload 合计判断 | 同一比较逻辑，使用减法避免溢出 |
| 超过 `max_msg_size` 返回 10054 | `publish_client_message` 返回同一 400/10054/描述 |
| `len(hdr) > 65535` 返回 10097 | `header_len > usize::from(u16::MAX)` 返回同一 400/10097/描述 |
| 拒绝时不存储/不推进序列 | 预检查在 `js_store_message` 之前，直接 return |
| 账户导入产生的 `Nats-Request-Info` 在长度检查前被剥离 | 候选仅单账户，未实现该剥离路径（后续由 S94 补齐普通入站路径） |

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 stream S93 max_msg_size=20"] --> B["纯 payload 20B → 接受 seq1"]
    B --> C["纯 payload 21B → 10054"]
    C --> D["header X-K:v（20B header）+ 空 payload → 接受 seq2"]
    D --> E["同 header + 1B payload → 合计 21B → 10054"]
    E --> F["header-only 超限 → 10054"]
    G["创建 stream S93H 默认 max_msg_size=-1"] --> H["header 65535B → 接受 seq1"]
    H --> I["header 65536B → 10097"]
    F --> J["stream 状态 messages/first_seq/last_seq 与官方对比"]
    I --> J
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["普通 PUB/HPUB 匹配 stream"] --> B["取 headers 与 payload"]
    B --> C["header_len = headers 长度"]
    C --> D{"max_msg_size >= 0?"}
    D -- "否" --> E{"header_len > 65535?"}
    D -- "是" --> F{"header_len > max_msg_size 或 payload > max_msg_size - header_len?"}
    F -- "是" --> G["400 / 10054 / message size exceeds maximum allowed"]
    F -- "否" --> E
    E -- "是" --> H["400 / 10097 / header size exceeds maximum allowed of 64k"]
    E -- "否" --> I["继续 rollup/discard 检查"]
    I --> J["js_store_message 存储并推进 seq"]
    G --> K["回复 error，seq=0，不存储"]
    H --> K
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["HPUB 原始字节"] --> B["headers: NATS/1.0 + entries + CRLF"]
    A --> C["payload 字节"]
    B --> D["header_len"]
    C --> E["payload_len"]
    D --> F["max_msg_size 合计比较"]
    E --> F
    D --> G["64KiB header 比较"]
    F -- "超限" --> H["PubAck error 400/10054"]
    G -- "超限" --> I["PubAck error 400/10097"]
    F -- "合法" --> J["消息入 stream，seq 递增"]
    H --> K["状态不变"]
    I --> K
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats typed
    participant CP as client.processInboundClientMsg
    participant ST as stream.processInboundJetStreamMsg
    participant M as processJetStreamMsgWithBatch
    C->>CP: HPUB s93.header X-K:v 20 20 / 1
    CP->>ST: msgParts → hdr=20B, msg=0/1B
    ST->>M: queueInbound
    M->>M: len(hdr)=20 与 MaxMsgSize 比较
    alt headers+payload > MaxMsgSize
        M-->>C: PubAck error 400/10054
    else 合法
        M-->>C: PubAck seq
    end
    C->>CP: S93H HPUB 65535/65536 header
    CP->>M: hdr 长度
    alt len(hdr) > MaxUint16
        M-->>C: PubAck error 400/10097
    else 合法
        M-->>C: PubAck seq
    end
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats typed
    participant P as publish_client_message
    participant S as State.js_streams
    C->>P: HPUB with headers (async-nats HeaderMap)
    P->>S: 匹配 stream，读取 max_msg_size
    P->>P: header_len = headers.len()
    alt max_msg_size >= 0 且 headers+payload 超限
        P-->>C: reply error 400/10054，直接 return
    else header_len > 65535
        P-->>C: reply error 400/10097，直接 return
    else 合法
        P->>S: js_store_message 分配 seq
        S-->>P: (stream, seq)
        P-->>C: PubAck stream/seq
    end
```

## 6. 官方差分与结果

- 新增 websocket 集成
  `jetstream_stream_message_and_header_size_limits_match_reference_nats_server`：
  候选加载 `jetstream { store_dir }`，官方进程加载等价配置；双方独立 store 目录。
- 官方 async-nats typed 客户端执行两个事件：
  1. `S93` stream `max_msg_size=20`：纯 payload 20B 接受、21B 返回 10054；
     `X-K: v` 序列化为 20B header 块，空 payload 接受、1B payload 合计 21B
     返回 10054；`X-Long: 1234567890` header-only 超限返回 10054；最终
     messages=2、first_seq=1、last_seq=2；
  2. `S93H` stream 默认 `max_msg_size=-1`：header 块 65535B 接受 seq1，
     65536B 返回 10097；最终 messages=1、first_seq=1、last_seq=1。
- **2 个 normalized event** 比较每次发布的成功/seq/错误字符串与最终 stream 状态，
  候选与官方全部一致；候选直接断言 10054/10097 描述与计数。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s94-runtime`，无 WSL/Kiri；结果：Rust
  **496 passed / 0 failed**，lib **75**，WebSocket **59**，参考差分
  **335 passed / 0 failed，974 normalized events**（official async-nats
  **332** + raw/进程 3），93 场景 / 465 图。证据在
  `artifacts/verification/v0.458.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.458.0`
  （4,254,208 字节）。
- 托管 CI 原生 Windows `main` run 52393754019、标签 `v0.458.0` run
  52393764813 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅覆盖单账户、无 sourced/mirror 的普通客户端 PUB/HPUB 发布预检查；
  `Nats-Request-Info` 剥离（后续由 S94 补齐）、跨账户导入、集群提议路径、atomic batch、mirror/
  sourcing、headers 状态行规范化等未覆盖。
- 只验证 memory stream 与默认 discard；未覆盖 max_msg_size 在 file stream、
  重启恢复、消息 trace、direct get 等其他路径中的表现。
- header 64KiB 上限只验证 HPUB 原始长度 65535/65536 边界；未覆盖 header 解析
  错误、状态行、重复 header、大小写规范化与其他协议上限。
- 其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 业务缺口未完成；
  `domain`/`strict`/`compress_ok` 仍仅投影；limits 其他字段仅配置/监控；
  `/varz.cpu` 仍固定 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
