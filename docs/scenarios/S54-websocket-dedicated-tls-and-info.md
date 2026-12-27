# S54 WebSocket 专属 TLS 与 INFO TLS/地址投影

**范围**：v0.419.0。上游依据：`server/opts.go::parseWebsocket` 的 `tls` 分支（独立
`WebsocketOpts.TLSConfig`，不是全局 `Options.TLSConfig`）、
`server/websocket.go::validateWebsocketOptions`（WebSocket 自身 TLS 或 `no_tls` 必须成立）、
`startWebsocketServer` 使用 `ws.TLSConfig` 包装 WebSocket 监听器，以及
`server/client.go::generateClientInfoJSON` 对 WebSocket 客户端设置
`host/port = websocket.host/websocket.port`、`TLSRequired/TLSAvailable = ws.tls`。
候选实现：`src/config.rs` 的 `WebsocketConfig.tls` 与 `parse_websocket_block` 的 `tls` 分支；
`src/server.rs` 的独立 `websocket_tls: Option<BuiltTls>`、监听器接入与
`info_bytes/info_bytes_at` 的 WS/TCP TLS 选择。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置全局 tls（TCP）与 websocket.tls（WSS）"] --> B["启动时分别构建 TCP TLS 与 WebSocket TLS"]
    B --> C["TCP 客户端使用全局证书连接"]
    B --> D["WebSocket 客户端使用 WSS 专属证书连接"]
    E["管理员仅配置全局 tls，未配置 websocket.tls 且 no_tls=false"] --> F["启动失败：websocket requires TLS configuration"]
    G["管理员配置 no_tls:true 且无 websocket.tls"] --> H["启动明文 ws 监听器"]
    C --> I["TCP INFO 使用 TCP host/port；tls_required 由全局 TLS 决定"]
    D --> J["WS INFO 使用 WebSocket host/port；tls_required=tls_available=true"]
    D --> K["WSS 客户端发布订阅、headers 与 NATS 会话正常"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse_websocket_block: tls { cert_file,key_file,... }"] --> B["parse_tls_block → WebsocketConfig.tls"]
    B --> C{"websocket.port != 0?"}
    C -- "否" --> D["不创建 WS 监听器；不构建 WS TLS"]
    C -- "是" --> E["validate_websocket_options"]
    E --> F{"websocket.tls 存在 或 no_tls=true?"}
    F -- "否" --> G["InvalidInput: websocket requires TLS configuration"]
    F -- "是" --> H["绑定 WebSocket 监听端口"]
    H --> I{"websocket.tls 存在?"}
    I -- "是" --> J["build_tls(websocket.tls) → ServerShared.websocket_tls"]
    I -- "否" --> K["websocket_tls=None → 明文 ws"]
    J --> L["websocket_client_task 使用 websocket_tls.accept"]
    K --> L
    M["全局 config.tls"] --> N["build_tls → ServerShared.tls，仅供 TCP accept_loop/client_task"]
    L --> O["upgrade_options.tls = websocket_tls.is_some（Origin 默认端口判断）"]
    O --> P["INFO: host/port = websocket.host / 实际 ws 端口"]
    P --> Q{"is_websocket 且 websocket_tls 存在?"}
    Q -- "是" --> R["tls_required=true, tls_available=true, tls_verify 按 WS TLS"]
    Q -- "否" --> S["WS 无 TLS 字段；TCP 仍按全局 TLS 确定 tls_required/tls_verify"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph CFG["配置数据"]
      A["全局 tls 块（证书 A）"] --> B["TlsConfig → ServerShared.tls"]
      C["websocket.tls 块（证书 B）"] --> D["WebsocketConfig.tls → ServerShared.websocket_tls"]
      E["websocket.no_tls"] --> F["仅决定是否允许无 websocket.tls 的监听"]
    end
    subgraph CONN["连接与 INFO"]
      G["TCP client_task"] --> B
      B --> H["TCP INFO: tcp host/port；tls_required 来自全局 TLS"]
      I["WebSocket client_task"] --> J["websocket_tls.accept（证书 B）"]
      J --> K["WS INFO: ws host/port；tls_required=tls_available=true"]
      L["首次 PONG 后异步 INFO"] --> M["info_bytes 选择 WS host/port 与 websocket_tls"]
      M --> K
    end
    subgraph TEST["证书隔离验证"]
      N["全局证书 A 信任"] --> O["TCP 成功；WSS 证书验证失败"]
      P["WebSocket 证书 B 信任"] --> Q["WSS 成功；TCP 证书验证失败"]
    end
```

## 4. nats-server v2.15.4 时序图

```mermaid
sequenceDiagram
    participant A as 管理员
    participant P as opts.go parseWebsocket
    participant W as websocket.go startWebsocketServer
    participant C as client.go generateClientInfoJSON
    participant T as TCP/WS 客户端
    A->>P: websocket { tls { cert_file, key_file }；全局 tls { ... } }
    P->>P: parseTLS → WebsocketOpts.TLSConfig（独立于 Options.TLSConfig）
    P->>W: validateWebsocketOptions：TLSConfig==nil 且 !NoTLS → 失败
    W->>W: 使用 ws.TLSConfig 包装 WebSocket listener
    T->>W: TCP 客户端（全局 TLS）或 WSS 客户端（WebSocket TLS）
    W->>C: 生成 INFO（WebSocket 客户端）
    C->>C: Host/Port = websocket.host/port；TLSRequired=TLSAvailable=ws.tls
    C-->>T: 初始 INFO（WS TLS 字段与 ws 地址）
    T->>C: CONNECT + PING
    C-->>T: PONG + connect_info 异步 INFO（同样使用 ws host/port 与 TLS 状态）
    Note over W,C: TCP INFO 的 host/port 与 TLS 字段仍来自全局 Options
```

## 5. nats-rs v0.419.0 时序图

```mermaid
sequenceDiagram
    participant A as 管理员
    participant P as config.rs parse_websocket_block
    participant S as server.rs start/websocket_client_task
    participant I as INFO 生成
    participant C as 官方 async-nats 客户端
    A->>P: websocket { tls { ... } } + 可选全局 tls
    P->>P: parse_tls_block → WebsocketConfig.tls
    S->>S: validate websocket.tls/no_tls；绑定监听
    S->>S: build_tls(globals) 与 build_tls(websocket.tls) 分别保存
    C->>S: nats:// TCP + 全局证书 A
    S-->>C: TCP INFO host/port、tls_required 来自全局 TLS
    C->>S: wss:// WebSocket + 证书 B
    S->>S: websocket_tls.accept → HTTP Upgrade → run_client_session
    S->>I: info_bytes(..., is_websocket=true)
    I-->>C: host/port=WS 实际地址；tls_required/tls_available=true
    C->>I: 首次 PONG 后异步 connect_info
    I-->>C: 仍使用 WS host/port 与 WS TLS 字段
    Note over S,C: 用 A 连接 WSS 或用 B 连接 TCP 均证书验证失败；候选与官方事件一致
```

## 6. 上游 → Rust 对应关系

| 上游 nats-server v2.15.4 | 候选 nats-rs v0.419.0 | 说明 |
|---|---|---|
| `opts.go::parseWebsocket` 的 `tls` 分支 | `config.rs::WebsocketConfig.tls` + `parse_tls_block` | 支持 `cert_file/key_file/ca_file/verify/timeout/handshake_first` 子集；不再把全局 `tls` 当作 WebSocket TLS |
| `validateWebsocketOptions` | `server.rs::start` 的监听器校验 | 仅在 `websocket.port != 0` 时检查；缺少 `websocket.tls` 且 `no_tls=false` 返回 `websocket requires TLS configuration`，即使全局 TLS 已存在 |
| `startWebsocketServer` 的 `ws.TLSConfig` listener | `ServerShared.websocket_tls` + `websocket_client_task` | 独立构建/持有 TLS acceptor；TCP `accept_loop/client_task` 继续使用 `ServerShared.tls` |
| `generateClientInfoJSON` 的 WS Host/Port/TLS 覆盖 | `info_bytes` + `info_bytes_at` 的 `active_tls` | 所有 WS INFO（初始与异步）使用 WS host 与实际端口；WS TLS 存在时输出 `tls_required:true` 与 `tls_available:true`；TCP 行为不变 |
| WebSocket TLS 的 `map`/pinned certs/OCSP 等 | 未实现 | `map`、fixed pin、OCSP/CRL、`insecure`、`allow_non_tls` 与认证证书映射仍在边界内 |

## 7. 测试证据与边界

**已通过（v0.419.0，原生 Windows，无 WSL/Kiri；全新工作区 TEMP）**

- `tests/websocket.rs` 19→20 个集成测试：
  1. `websocket_dedicated_tls_and_info_fields_match_reference_nats_server`：两套独立自签证书（全局证书 A、WebSocket 证书 B），先断言候选，再与官方 nats-server v2.15.4 Windows 进程比较 **4 个 normalized events**：TCP+A 成功（INFO 报告 TCP host/port、`tls_required=true`、`tls_available=false`）、TCP+B 证书不匹配失败、WSS+B 成功（INFO 报告 WS host/port、`tls_required=tls_available=true`）、WSS+A 证书不匹配失败。
  2. `official_async_nats_wss_client_uses_tls_websocket_listener`：改为在 `WebsocketConfig.tls` 配置证书；官方 async-nats 客户端通过 `wss://localhost` 发布订阅，并通过 `server_info()` 断言 WS host/port、`tls_required` 与 `tls_available`。
  3. `websocket_startup_requires_tls_or_no_tls_and_allows_compression`：更新断言，全局 TLS 存在但 `websocket.tls` 缺失且 `no_tls=false` 仍启动失败。
- 单元测试：`websocket_block_parses_supported_subset_and_rejects_unsupported_fields` 增加 WebSocket 内嵌 `tls` 块解析断言（cert/key/ca/verify/timeout）。
- 计数：库单元 60、WebSocket 集成 19→20、总 Rust **442 passed / 0 failed**；参考差分 **296 passed / 0 failed，751 normalized events**（raw2 + official async-nats 294，S40–S325、S47–S54）；54 场景 / 270 图。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings`、`cargo build --release --locked` 通过；证据 `artifacts/verification/v0.419.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52153642173、标签 `v0.419.0` run 52153648385 均 completed successfully；本机 release 构建 `nats-rs 0.419.0`（3,901,952 字节）。

**明确未实现（不得宣称完整 WebSocket TLS parity）**

- `websocket.tls.map`、客户端证书 subject/email 映射、固定证书 pin、OCSP/CRL、`insecure`、`allow_non_tls` 与 TLS 版本/密码套件策略未实现。
- WebSocket 专属 TLS 的手动 `handshake_first` 字段可解析，但 WSS 连接始终先做 TLS 握手；`no_tls` 与 TLS 并存时的优先级未覆盖全部上游边界。
- 仅单节点 TCP/WebSocket；`advertise`/`ws_connect_urls`、TLSMap/认证 callout、JWT/operator/多账户、MQTT/leaf、配置热重载、官方 filestore/集群等 P0 仍未完成。
- 官方 async-nats 只验证连接与 INFO/发布订阅；不提供证书错误文案的逐字节同构保证，只验证两端行为与错误结果一致。

**结论**：WebSocket 专属 TLS 配置、独立证书路径、WSS INFO 的 `tls_required/tls_available` 与 WS host/port 投影已成为真实可用子集，并通过官方 nats-server v2.15.4 Windows 进程 4 个事件差分；其余 TLS 高级选项、拓扑/认证/持久化与集群等仍未完成，**1.0 未达到，多语言矩阵、集中重构、性能 A/B 后置门禁不启动**。
