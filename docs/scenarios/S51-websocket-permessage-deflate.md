# S51 WebSocket permessage-deflate 压缩

**范围**：v0.416.0。上游依据：`server/websocket.go` 的
`wsUpgrade`（`Compression` 配置 + `Sec-Websocket-Extensions` 探测 + 固定
`permessage-deflate; server_no_context_takeover; client_no_context_takeover` 响应）、
`wsPMCExtensionSupport`、`wsDecompressAndParse`（压缩分片累积 + `compressLastBlock` + flate）、
`wsMaxMessageSize`（max_payload×8 上限 64MiB）、`wsCollapsePtoNB`（累计缓冲 >64 字节才压缩、
BestSpeed、flush 后剥掉 4 字节同步尾、RSV1 标记）。候选实现：`src/websocket.rs` 的
`offers_permessage_deflate`、`deflate_message`/`inflate_message`、`read_frames` 压缩分支、
`write_data_frame` 压缩输出；`src/server.rs` 移除 compression 启动拒绝并把 `max_payload`
传入 `UpgradeOptions`。依赖新增 `flate2`（Cargo.lock 同步）。

本场景只实现 **无上下文接管** 的 permessage-deflate 协商、入站解压与出站压缩；
不实现 permessage-deflate 参数协商细节（窗口位数/客户端最大窗口）、浏览器 4096 分帧、
上游按 flush 批次合并压缩、或压缩相关监控字段。

## 1. 业务流程图

```mermaid
flowchart LR
    A["运维配置 websocket { compression: true }"] --> B["启动校验通过，绑定监听"]
    B --> C["客户端原始 WebSocket 握手（可带 Sec-WebSocket-Extensions: permessage-deflate）"]
    C --> D{"服务端 compression=true 且客户端提供 permessage-deflate?"}
    D -- "是" --> E["101 响应附加 Sec-WebSocket-Extensions: permessage-deflate; server_no_context_takeover; client_no_context_takeover"]
    E --> F["后续客户端可发 RSV1 压缩消息；服务端大出站帧 RSV1 压缩"]
    D -- "否" --> G["不协商扩展；双方按未压缩帧交互（官方 async-nats 默认无压缩仍兼容）"]
    G --> H["若客户端仍发 RSV1 压缩帧 → 协议错误 Close 1002"]
    F --> I["压缩/解压后仍是同一 NATS 字节流，复用 run_client_session 与权限/JetStream 业务"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse_websocket_block compression/compress: bool"] --> B["RunningServer::start 不再因 compression=true 拒绝"]
    B --> C["upgrade_options(websocket, tls, max_payload) → UpgradeOptions { compression, max_payload }"]
    C --> D["handshake 校验基本头/Origin 后：compress = options.compression && offers_permessage_deflate(headers)"]
    D --> E{"compress?"}
    E -- "是" --> F["101 加入固定扩展响应头"]
    E -- "否" --> G["不加入扩展响应头"]
    F --> H["read_frames(compress=true, max_payload) + write pump(compress=true)"]
    G --> I["read_frames(compress=false, max_payload)；RSV1 帧直接协议错误"]
    H --> J["读帧：RSV1 仅在首数据帧；控制帧/续帧 RSV1 非法；控制帧可交织"]
    J --> K{"compressed_message?"}
    K -- "否" --> L["未压缩数据流式写入 inbound duplex"]
    K -- "是" --> M["累积压缩 payload（新消息清空），上限 min(max_payload*8, 64MiB)"]
    M --> N{"FIN 且帧 payload 读完?"}
    N -- "否" --> O["等待后续 continuation 帧/后续读"]
    N -- "是" --> P["追加 compressLastBlock 0x0000ffff010000ffff，DeflateDecoder 解压，限制 max_payload"]
    P --> Q["解压字节写入 inbound duplex"]
    H --> R["写泵读 16KiB 块；compress && len>64 → DeflateEncoder(fast) flush → 剥 4 字节同步尾 → RSV1+FIN binary 帧"]
    R --> S["len≤64 → 普通未压缩 FIN binary 帧"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph IN["入站"]
      A["WS 帧首字节 FIN/RSV1/opcode"] --> B["read_frames 状态机"]
      C["masked 压缩 payload（分片）"] --> D["逐块 unmask/累积 compressed_buffer（≤max_payload*8 上限）"]
      B --> D
      D --> E["append 0x00 0x00 0xff 0xff 0x01 0x00 0x00 0xff 0xff"]
      E --> F["flate2 DeflateDecoder (raw deflate) take(max_payload+1)"]
      F --> G["解压 NATS 字节流"]
      G --> H["duplex(64KiB) → BufReader → NATS 协议解析"]
      F -. "超过 max_payload" .-> X["协议错误/连接关闭"]
    end
    subgraph CFG["协商"]
      I["compression: bool"] --> J["UpgradeOptions.compression"]
      K["Sec-WebSocket-Extensions 头"] --> L["offers_permessage_deflate"]
      J --> M["101 响应头：permessage-deflate; server_no_context_takeover; client_no_context_takeover"]
      L --> M
    end
    subgraph OUT["出站"]
      N["NATS 出站字节 → duplex 读 16KiB"] --> O{"compress && len>64?"}
      O -- "是" --> P["DeflateEncoder(Compression::fast) write_all+flush；剥 0x0000ffff"]
      P --> Q["WS binary 帧 RSV1=1 FIN=1 未掩码"]
      O -- "否" --> R["WS binary 帧 RSV1=0 FIN=1 未掩码"]
    end
    M --> O
```

## 4. nats-server v2.15.4 时序图

```mermaid
sequenceDiagram
    participant C as 原始 WebSocket 客户端
    participant W as websocket.go wsUpgrade
    participant R as wsReadLoop/wsDecompressAndParse
    participant O as wsCollapsePtoNB
    participant N as NATS 会话解析
    C->>W: GET Upgrade + Sec-WebSocket-Extensions: permessage-deflate
    W->>W: opts.Websocket.Compression && wsPMCExtensionSupport(checkPMCOnly)
    W-->>C: 101 + Sec-WebSocket-Extensions: permessage-deflate; server_no_context_takeover; client_no_context_takeover
    C-->>R: binary frame FIN=0 RSV1=1（压缩首片）
    C-->>R: continuation FIN=1 RSV1=0（压缩尾片）
    R->>R: 校验 RSV1 仅首帧/续帧与拼接；累积压缩 payload（≤ wsMaxMessageSize=min(mpay*8,64MiB)）
    R->>R: 追加 compressLastBlock；flate.NewReader(flate) 解压，LimitedReader mpay+1
    R->>N: c.parse(解压后的 NATS 字节)
    N-->>O: PONG / INFO / MSG 等出站缓冲
    O->>O: 累计 pending 字节；>64 字节时压缩器 BestSpeed Flush，剥最后 4 字节，RSV1=1
    O-->>C: binary 压缩帧（≤64 字节批次不压缩）
    C-->>R: 无扩展/未协商而发 RSV1 → wsHandleProtocolError → Close 1002
    C->>N: 未协商时普通未压缩帧正常工作
```

## 5. nats-rs v0.416.0 时序图

```mermaid
sequenceDiagram
    participant C as 官方 async-nats / 原始 Rust 客户端
    participant S as server.rs upgrade_options/websocket_client_task
    participant W as websocket.rs handshake/read_frames/write pump
    participant F as flate2 DeflateEncoder/DeflateDecoder
    participant N as run_client_session
    C->>S: HTTP Upgrade +（可选）Sec-WebSocket-Extensions: permessage-deflate
    S->>W: upgrade_options(compression, max_payload)
    W->>W: offers_permessage_deflate(headers)
    alt 配置开启且客户端提供
      W-->>C: 101 + 固定扩展响应头
      W->>W: 读泵压缩模式 + 写泵压缩模式
    else 未配置或客户端未提供
      W-->>C: 101（无扩展头）
      W->>W: 读泵未压缩模式；RSV1 帧 → Close 1002
    end
    C-->>W: masked binary/continuation 帧（RSV1 仅首帧）
    W->>W: RSV1/续帧/控制帧校验；unmask；累积 compressed_buffer
    W->>F: 追加 compressLastBlock；DeflateDecoder take(max_payload+1)
    F-->>W: 解压字节（超过上限报错）
    W->>N: 写入 inbound duplex → NATS 协议
    N->>W: 出站字节（duplex 16KiB 块）
    W->>F: 块长>64 → DeflateEncoder fast write_all + flush，剥同步尾
    F-->>W: 压缩 payload
    W-->>C: 未掩码 binary 帧 RSV1=1；小块/阈值以下 RSV1=0
    Note over C,N: 官方 async-nats 默认不提供扩展时继续未压缩兼容；压缩双端测试使用原生 Rust 客户端
```

## 6. 上游 → Rust 对应关系

| 上游 nats-server v2.15.4 | 候选 nats-rs v0.416.0 | 说明 |
|---|---|---|
| `websocket.go::wsUpgrade` compression 协商 | `websocket.rs::handshake` + `offers_permessage_deflate` + `UpgradeOptions.compression` | 仅当服务端 compression=true 且客户端扩展列表含 permessage-deflate 时协商；固定响应 `permessage-deflate; server_no_context_takeover; client_no_context_takeover` |
| `websocket.go::wsDecompressAndParse` | `websocket.rs::read_frames` 压缩分支 + `inflate_message` | 仅首帧 RSV1 可压缩、续帧/控制帧不得压缩；累积压缩 payload；追加 compressLastBlock 解压；限制 max_payload；支持分片压缩消息 |
| `websocket.go::wsMaxMessageSize` | `read_frames` 的 `compressed_limit = min(max_payload*8, 64MiB)` | 压缩消息累积上限；解压输出上限 max_payload（超出报错）。边界关闭码为当前实现的协议错误，不保证与 Go 逐字节相同 |
| `websocket.go::wsCollapsePtoNB` 压缩 | `write_data_frame` + `deflate_message` | 出站块 >64 字节才压缩；flate2 `Compression::fast`，flush 后剥 4 字节同步尾；RSV1=1 FIN=1；无上下文接管（每块新 encoder） |
| 未协商时拒绝压缩帧 | `read_frames` 的 RSV1 && !compress → protocol error | 服务端回 Close 1002；官方客户端无 offer 时按普通帧通信 |
| 官方 async-nats 0.53.0 默认不提供压缩 | 未协商路径保持未压缩 | 既有 ws/wss 测试全部继续通过；压缩数据路径由原始 Rust 客户端（flate2）验证 |

## 7. 测试证据与边界

**已通过（v0.416.0，原生 Windows，无 WSL/Kiri；全新工作区 TEMP）**

- `tests/websocket.rs` 现有 16 个集成测试，本轮新增/调整：
  1. `websocket_startup_requires_tls_or_no_tls_and_allows_compression`：无 TLS 且 no_tls=false 仍启动失败；compression=true 现在可正常启动。
  2. `websocket_compression_negotiates_only_when_offered_and_supported`：compression=true + 客户端 offer 时 101 含固定扩展响应头；压缩 INFO 帧 RSV1=1 且解压可读；客户端发送压缩 CONNECT+PING（单消息）与服务端 PONG；客户端发送压缩分片（首帧 RSV1=1、续帧 RSV1=0）PING 与服务端 PONG；compression=true 但客户端未 offer 时不协商、INFO 未压缩，官方 async-nats 无 offer 发布订阅成功；compression=false 时即使 offer 也不协商，发送 RSV1 压缩帧收到 Close 1002。
  3. `websocket_compression_matches_reference_nats_server`：与官方 nats-server v2.15.4 Windows exe 进程（compression=true）比较 **5 个 normalized events**：negotiated INFO（固定扩展响应头值、version、帧 RSV1 列表）、压缩 CONNECT+PING→PONG 帧列表、压缩分片 PING→PONG、无 offer 时不协商且 INFO 未压缩、官方 async-nats 无 offer roundtrip payload。
- 单元测试：`src/websocket.rs` 新增 `permessage_deflate_offer_detection_and_roundtrip`（扩展名匹配、压缩比、往返解压、超 max_payload 拒绝）。
- 计数：库单元 57→58；WebSocket 集成 14→16；总 Rust **436 passed / 0 failed**；参考差分 **293 passed / 0 failed，730 normalized events**（raw2 + official async-nats 291，S40–S325、S47–S51）；51 场景 / 255 图。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings`、`cargo build --release --locked` 通过；证据 `artifacts/verification/v0.416.0/native-windows/`。

**明确未实现（不得宣称完整压缩 parity）**

- permessage-deflate 参数协商细节：`client_max_window_bits`/`server_max_window_bits`/context takeover 协商分支（上游这里也只回固定 no_context_takeover 响应，但候选未实现扩展头参数完整解析/拒绝语义）；压缩帧错误文案与 Go 逐字节一致；压缩超限关闭码/错误帧的官方差分。
- 出站压缩批次与上游 `wsCollapsePtoNB` 的 flush 合并语义不同：候选对每个 16KiB duplex 读出块独立压缩（阈值 64），上游对 flush 时累计 pending 缓冲统一压缩；NATS 字节流等价但 WebSocket 帧边界/压缩效率可能不同。
- 浏览器 User-Agent 4096 分帧、`wsFrameSizeForBrowsers`、压缩器复用/上下文策略、压缩相关监控字段、WebSocket ping_interval、advertise/connect_urls、MQTT/leaf-over-WS、JWT/operator/多账户、官方 filestore/集群等未完成。
- 官方 async-nats 0.53.0 默认不启用压缩，因此压缩数据路径主要由 Rust 原始客户端与 flate2 验证；官方客户端只覆盖未协商兼容性。

**结论**：WebSocket permessage-deflate 的协商、入站解压（含分片）与出站压缩已成为真实可用子集，并通过官方 nats-server v2.15.4 进程 5 个事件差分；其余压缩边界、WebSocket 外围与更大 P0（官方 filestore、集群/复制、JWT/operator/多账户、完整协议/配置/监控）仍未完成，**1.0 未达到，多语言矩阵、集中重构、性能 A/B 后置门禁不启动**。
