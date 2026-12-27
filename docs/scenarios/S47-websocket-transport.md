# S47 WebSocket 传输（ws/wss）：HTTP 升级、帧与 NATS 会话

**范围**：v0.412.0 首个 WebSocket 客户端监听器实现。

- 上游依据：`server/websocket.go`（`wsUpgrade`、`wsReadLoop`、`wsHandleControlFrame`、`wsCollapsePtoNB`）、`server/opts.go`（`parseWebsocket`、`validateWebsocketOptions`）、`server/server.go`（`startWebsocketServer`、INFO host/port）。
- 候选实现：`src/websocket.rs`（握手与帧）、`src/config.rs`（`websocket {}` 解析）、`src/server.rs`（`websocket_accept_loop`、`websocket_client_task`、`run_client_session`）。
- 本文描述的是**已实现子集**：ws/wss 客户端连接、标准 RFC 6455 握手、掩码帧、分片、Ping/Pong/Close、NATS INFO/CONNECT/SUB/PUB/HPUB/PING 等全部复用现有 NATS 会话逻辑。不是 WebSocket 全部上游选项的 1:1。

## 1. 业务流程图

```mermaid
flowchart LR
    A["运维配置 websocket { host, port, no_tls, handshake_timeout }"] --> B{"start 校验"}
    B -- "有 TLS 或 no_tls=true，且未启用 compression" --> C["绑定独立 WebSocket 监听端口"]
    B -- "无 TLS 且 no_tls=false" --> X1["启动失败: websocket requires TLS configuration"]
    B -- "compression=true" --> X2["启动失败: 不支持 per-message-deflate"]
    C --> D["客户端 (ws:// 或 wss://)"]
    D --> E["HTTP Upgrade 握手"]
    E -- "校验通过" --> F["WebSocket 帧 ↔ NATS 协议字节流"]
    F --> G["复用同一 NATS 会话: INFO/认证/发布订阅/JetStream/监控连接表"]
    E -- "升级请求非法" --> X3["HTTP 400/405 及 Sec-Websocket-Version: 13"]
    G --> H["/varz /connz 计入连接；/ws 监听器与其他连接共享 shutdown"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["websocket_accept_loop accept TcpStream"] --> B{"配置了 TLS?"}
    B -- "是 (即使 no_tls=true)" --> C["TLS acceptor 握手（超时 tls.timeout）"]
    B -- "否（仅 no_tls=true）" --> D["明文 HTTP"]
    C --> E["websocket::upgrade 读 HTTP 请求头（handshake_timeout 可选）"]
    D --> E
    E --> F{"GET + Host + Upgrade + Connection + 16字节 Key + Version 13?"}
    F -- "否" --> X["写 HTTP 错误并关闭"]
    F -- "是" --> G["写 101 / Sec-WebSocket-Accept（SHA1+Base64）"]
    G --> H{"请求头 Nats-No-Masking: true?"}
    H -- "是" --> I["响应同头；读端接受未掩码帧"]
    H -- "否" --> J["读端要求 client 帧 mask bit=1"]
    I --> K["register_client → INFO(host/port 为 websocket 监听)"]
    J --> K
    K --> L{"达到 max_connections?"}
    L -- "是" --> M["帧内发送 INFO + -ERR max connections 后关闭"]
    L -- "否" --> N["run_client_session 复用 TCP 客户端状态机"]
    N --> O["读泵: 解帧/解掩码/分片重组 → NATS 字节流"]
    N --> P["写泵: NATS 字节流 → 未掩码二进制帧"]
    O --> Q{"Ping/Pong/Close 控制帧"}
    Q -- "Ping" --> R["写 Pong 同 payload"]
    Q -- "Close" --> S["回显合法 close code/body；非法 code 或 1 字节 payload → 协议错误"]
    Q -- "RSV1 或非法分片/未掩码" --> T["关闭码 1002 + 原因"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph TCP["TLS 或明文 TCP"]
      A["HTTP 请求字节"] --> B["read_request_head<br/>CRLFCRLF 分界，禁止握手前数据"]
      C["客户端 WS 帧<br/>masked / 可选 unmasked"] --> D["read_frames<br/>校验 FIN/RSV/opcode/长度"]
      D --> E["unmask(4字节 key 按偏移 XOR)"]
      E --> F["按续帧拼成连续 NATS 字节流"]
    end
    B --> G["handshake 校验与 101 响应"]
    F --> H["duplex(64KiB) 入站"]
    H --> I["现有 NATS 协议解析器<br/>CONNECT/SUB/PUB/HPUB/PING/..."]
    I --> J["现有状态机/子列表/JetStream"]
    J --> K["出站队列 Bytes"]
    K --> L["duplex(64KiB) 出站"]
    L --> M["write_data_frame<br/>未掩码 binary FIN=1，≤16KiB/次"]
    M --> N["TCP/TLS 字节"]
    I -. "Pong/Close" .-> O["控制帧通道（无界队列，优先写）"]
    O --> M
```

## 4. nats-server v2.15.4 时序图

```mermaid
sequenceDiagram
    participant C as 客户端 (async-nats ws/wss)
    participant H as Go net/http Server
    participant W as server/websocket.go
    participant S as createWSClient / client.go
    participant N as nats-server 会话状态机
    C->>H: GET / HTTP/1.1<br/>Upgrade: websocket<br/>Connection: Upgrade<br/>Sec-WebSocket-Key: 16字节Base64<br/>Sec-WebSocket-Version: 13
    H->>W: Handler("/") → wsUpgrade(w,r)
    W->>W: 校验 GET/Host/Upgrade/Connection/Key(解16B)/Version 13<br/>checkOrigin
    W->>W: 判断 compression: permessage-deflate 支持
    W->>W: Hijack 连接；客户端握手前数据则拒绝
    W-->>C: 101 Switching Protocols<br/>Sec-WebSocket-Accept=Base64(SHA1(key+GUID))
    opt Nats-No-Masking: true
        W-->>C: Nats-No-Masking: true
    end
    H->>S: createWSClient(conn, ws)
    S->>N: 创建 client，注册连接/发送 INFO(host,port=ws.host,ws.port)
    N-->>C: WS binary 帧: INFO {...}
    C->>W: binary 帧 (默认 masked) 携带 CONNECT/SUB/PUB
    W->>W: wsReadLoop: 校验 mask/RSV/opcode，控制帧本地处理
    W->>N: parse(payload)（分片/压缩流式送入）
    N-->>W: PONG / MSG / +OK 等出站字节
    W->>W: wsCollapsePtoNB 合并、压缩（若协商）、加帧头
    W-->>C: binary 帧（server 一般 unmasked）
    opt 控制帧
        C->>W: Ping / Close
        W-->>C: Pong / Close 回显
    end
```

## 5. nats-rs v0.412.0 时序图

```mermaid
sequenceDiagram
    participant C as 客户端 (官方 async-nats 0.53.0 ws/wss)
    participant A as websocket_accept_loop / websocket_client_task
    participant T as Tokio TLS (若配置)
    participant P as websocket::upgrade
    participant R as read_frames 读泵任务
    participant W as write pump 写泵任务
    participant N as run_client_session + 现有 NATS 状态机
    C->>A: TCP connect (ws) / TLS connect (wss)
    A->>T: tls_acceptor.accept（wss；超时 tls.timeout）
    A->>P: upgrade(read_half, write_half, {handshake_timeout})
    C->>P: HTTP GET ... Sec-WebSocket-Key/Version
    P->>P: read_request_head 校验；计算 ws_accept_key (sha1 crate)
    P-->>C: 101 + Sec-WebSocket-Accept (+ Nats-No-Masking)
    P->>R: tokio::spawn 读泵（入站 duplex 64KiB）
    P->>W: tokio::spawn 写泵（出站 duplex 64KiB + 控制帧 mpsc）
    A->>N: register_client；INFO 以 websocket host/真实端口入队
    N-->>C: WS binary 帧 INFO（写泵）
    C->>R: masked binary 帧 CONNECT/SUB/PUB/HPUB/PING
    R->>R: read_frames 校验/解掩码/分片 → inbound.write_all
    R->>N: BufReader 读取连续 NATS 字节流
    N->>N: 原 TCP 客户端同一逻辑：认证、权限、路由、JetStream
    N->>W: 出站队列 → 出站 duplex
    W-->>C: 未掩码 binary 帧（≤16KiB/次；FIN=1）
    C->>R: Ping → W: Pong；Close → W: Close 回显；协议错误 → Close 1002
    N->>N: write_loop.shutdown → outbound EOF
    W-->>C: Close 1000 + 底层 shutdown；WsIo drop 停止读泵
```

## 6. 上游 → Rust 对应关系

| 上游 nats-server v2.15.4 | 候选 nats-rs v0.412.0 | 说明 |
|---|---|---|
| `opts.go::parseWebsocket` | `config.rs::parse_websocket_block` | host/net、port、no_tls、compression/compress、handshake_timeout；其他键明确拒绝 |
| `websocket.go::validateWebsocketOptions` | `RunningServer::start` 校验 | 无 TLS 且 `no_tls=false` 报 `websocket requires TLS configuration`；compression 显式拒绝 |
| `server.go::startWebsocketServer` | `websocket_accept_loop` | 独立 TcpListener；TLS 存在时优先 WSS（忽略 no_tls） |
| `websocket.go::wsUpgrade`/`wsAcceptKey` | `websocket.rs::handshake`/`ws_accept_key` | 101、Sec-WebSocket-Accept、Nats-No-Masking、Sec-Websocket-Version 错误头 |
| `websocket.go::wsReadLoop` | `websocket.rs::read_frames` | FIN/RSV/opcode/长度/掩码校验、分片、控制帧、Close 状态校验 |
| `websocket.go::wsHandleControlFrame` | `read_frames` 的 0x8/0x9/0xA 分支 + `write_control_frame` | Ping→Pong；Close 回显/UTF-8/1 字节校验 |
| `websocket.go::wsCollapsePtoNB` | `websocket.rs` 写泵 `write_data_frame` | 未掩码二进制帧；不做压缩/4096 浏览器分帧/合并优化 |
| `client.go::createWSClient` / INFO | `websocket_client_task` + `register_client` + `run_client_session` | INFO host/port 使用 websocket 监听器配置 host 与实际端口 |
| `client.go` 认证/权限/路由/JetStream | `src/server.rs` 原有 `run_client_session` | 与 TCP 客户端共用，不重复实现业务逻辑 |

## 7. 测试证据与边界

**已通过（v0.412.0，原生 Windows，无 WSL/Kiri）**

- `tests/websocket.rs` 6 个用例：
  1. `official_async_nats_websocket_pubsub_request_reply_and_large_payload`：官方 async-nats `ws://` 连接，headers 发布订阅、600000 字节大载荷、request/reply、no responders、flush 后优雅关闭。
  2. `websocket_startup_requires_tls_or_no_tls_and_rejects_compression`：无 TLS 且 no_tls=false 与 compression=true 启动错误。
  3. `raw_websocket_handshake_rejects_invalid_requests_and_unmasked_frames`：缺失 Upgrade/错误 version/非法 key → 400；POST → 405；默认不接受未掩码帧 → Close 1002 `mask bit missing`；RFC 6455 示例 accept key。
  4. `raw_websocket_supports_no_masking_fragmentation_ping_and_close`：Nats-No-Masking 响应头、未掩码分片文本帧拼接为 PING→PONG、Ping→Pong 同 payload、Close 1000 回显。
  5. `official_async_nats_websocket_client_matches_reference_nats_server`：官方 nats-server v2.15.4 进程（Windows 官方 exe，SHA256 `11285f3f…c380eec29`）与候选同场景逐事件比较：pubsub/header、request/reply、no responders、300000 字节大载荷（长度/校验和/首尾字节）；4 个 normalized events 全一致。
  6. `official_async_nats_wss_client_uses_tls_websocket_listener`：候选 TLS 配置 + websocket，官方 async-nats `wss://` 连接并发布订阅成功。
- 配置单测：`websocket_block_parses_supported_subset_and_rejects_unsupported_fields`。
- 单元测试：`rfc6455_accept_key_example`、`close_status_validation_matches_rfc_reserved_codes`。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings` 通过；完整测试结果见 `artifacts/verification/v0.412.0/native-windows/`。

**明确未实现（不得宣称全量 1:1）**

- `permessage-deflate` 压缩协商与压缩帧解压；配置 `compression=true` 启动直接报错，不会静默协商关闭。
- `allowed_origins`/`same_origin`/Origin 校验、`headers` 自定义响应头、`jwt_cookie`/`user_cookie`/`pass_cookie`/`token_cookie`、`no_auth_user`/`username`/`password`/`token`/`auth_timeout` WebSocket 专属认证覆盖、`advertise`/`connect_urls`。
- MQTT-over-WebSocket、LeafNode-over-WebSocket、WebSocket 专属 `ping_interval`、浏览器 4096 分帧、出站压缩合并、`ws_connect_urls` 与 `/varz` WebSocket 配置对象、`/connz` 的 websocket 标志。
- 握手错误的逐字节文本与 Go `net/http` 完全一致（状态码/核心响应头一致，正文为当前实现的简版状态文本）。
- 负载上限保护：单帧 payload 上限 64 MiB，超过按协议错误处理；上游对未压缩帧由 NATS `max_payload`/缓冲策略约束。

**结论**：WebSocket 传输作为真实可用传输子集引入，官方 async-nats Rust 客户端 ws/wss 与参考 nats-server 的核心业务事件一致；其余上游 WebSocket 外围选项和配置仍属缺口，**1.0 未达到，多语言矩阵/重构/性能 A/B 仍后置**。
