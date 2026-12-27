# S58 TLS allow_non_tls 明文/TLS 共用 TCP 监听

**范围**：v0.423.0。上游依据：`server/opts.go` 的顶层 `allow_non_tls`；
`server/server.go` 的 `createClient` 在已发送 INFO 后读取/窥探连接首字节，首字节为
`0x16`（TLS handshake record）则执行 TLS，否则按明文 NATS 继续；`server.go` 初始化 INFO
时 `TLSRequired = tlsReq && !AllowNonTLS`，在允许非 TLS 时 `TLSAvailable=true`；
`handshake_first` 会覆盖 `allow_non_tls`（TLS First 仍强制 TLS）。候选实现：
`ServerConfig.allow_non_tls`、`info_bytes_at` 的 TCP/TLS 可选标志、`client_task` 的
`TcpStream::peek` 首字节分流、varz 的 `tls_required` 投影。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置 tls { ... } 且 allow_non_tls: true"] --> B["同一 TCP 端口同时接受明文与 TLS"]
    B --> C["连接建立后发送 INFO: tls_required=false, tls_available=true"]
    C --> D{"客户端首字节是 TLS record 0x16?"}
    D -- "否（明文 CONNECT 等）" --> E["按明文 NATS 解析，允许发布订阅"]
    D -- "是（TLS ClientHello）" --> F["执行 TLS 握手（按 CA/verify/pin）"]
    F --> G["TLS 成功后进入 NATS 会话"]
    E --> H["/varz.tls_required 省略；验证连接可用"]
    G --> H
    I["未配置 allow_non_tls 或配置 tls.handshake_first"] --> J["强制 TLS，明文不进入 NATS 解析"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["apply_config_text: allow_non_tls"] --> B["ServerConfig.allow_non_tls bool"]
    B --> C["info_bytes_at TCP"]
    C --> D{"tls 存在 且 (!allow_non_tls 或 handshake_first)?"}
    D -- "是" --> E["INFO tls_required=true, tls_available 省略"]
    D -- "否" --> F{"tls 存在?"}
    F -- "是" --> G["INFO tls_required 省略, tls_available=true"]
    F -- "否" --> H["无 TLS 字段"]
    I["client_task TLS 分支非 handshake_first"] --> J["发送明文 INFO"]
    J --> K{"allow_non_tls?"}
    K -- "是" --> L["TcpStream::peek 读取首字节（tlstimeout）"]
    L --> M{"count>0 且首字节==0x16?"}
    M -- "是" --> N["TLS acceptor.accept；used_tls=true"]
    M -- "否" --> O["明文 split；used_tls=false"]
    K -- "否" --> N
    N --> P["pin 检查（仅 used_tls）；peer cert 存储"]
    O --> Q["不执行 TLS pin；继续 NATS 会话"]
    R["varz_json"] --> S["allow_non_tls=true 时不输出 tls_required"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph CFG["配置"]
      A["allow_non_tls"] --> B["ServerConfig"]
      C["tls 证书/私钥/verify/pins"] --> D["ServerShared.tls"]
    end
    subgraph CONN["连接数据"]
      B --> E["INFO: tls_required/tls_available"]
      E --> F["TCP 客户端/async-nats"]
      F --> G["首字节观察（peek 不消费）"]
      G --> H{"0x16?"}
      H -- "是" --> I["TLS 握手 → 解密 NATS 字节流"]
      H -- "否" --> J["原始 NATS 字节流"]
      I --> K["pin/peer cert/CONNECT"]
      J --> L["CONNECT/SUB/PUB"]
    end
    subgraph MON["监控"]
      B --> M["/varz: tls_required 省略"]
      D --> N["/varz: tls_verify（global required verify）"]
    end
```

## 4. nats-server v2.15.4 时序图

```mermaid
sequenceDiagram
    participant A as 管理员
    participant P as opts.go
    participant C as client.go createClient
    participant T as TCP listener
    participant N as NATS 解析
    A->>P: allow_non_tls: true + tls { cert_file, key_file }
    P->>C: 信息初始化 TLSRequired=false, TLSAvailable=true
    T-->>C: TCP accept
    C-->>T: 初始明文 INFO（tls_required 省略，tls_available=true）
    C->>T: 读取/窥探首字节（TLSTimeout）
    alt 首字节 0x16
      C->>T: TLS handshake（verify/pin 等）
      C->>N: 解密后的 NATS 字节流
    else 明文
      C->>N: 原始 NATS 字节流
    end
    note over C: handshake_first 时忽略 allow_non_tls，仍强制 TLS
```

## 5. nats-rs v0.423.0 时序图

```mermaid
sequenceDiagram
    participant C as 官方 async-nats 客户端
    participant P as config.rs
    participant S as server.rs client_task
    participant T as TLS acceptor
    participant N as run_client_session
    C->>P: 配置 allow_non_tls=true + tls
    P->>S: ServerConfig
    S-->>C: 明文 INFO（tls_required 省略，tls_available=true）
    S->>S: stream.peek 首字节（tlstimeout）
    alt 客户端使用 nats:// 明文
      S->>N: split plaintext，used_tls=false
    else 客户端使用 tls://
      S->>T: acceptor.accept(stream)
      T-->>S: TLS stream
      S->>S: used_tls=true；pin/peer cert 处理
      S->>N: split TLS stream
    end
    N-->>C: CONNECT/PUB/SUB 或 PONG
    Note over S,V: /varz 顶层 tls_required 在 allow_non_tls=true 时省略
```

## 6. 上游 → Rust 对应关系

| 上游 nats-server v2.15.4 | 候选 nats-rs v0.423.0 | 说明 |
|---|---|---|
| `opts.go` 顶层 `allow_non_tls` | `ServerConfig.allow_non_tls` + `apply_config_text` | 仅接受布尔值，默认 false |
| `server.go` 初始化 Info 的 `TLSRequired = tlsReq && !AllowNonTLS` | `info_bytes_at` 的 TCP 可选标志 | `allow_non_tls=true` 且非 handshake_first 时 `tls_required` 省略、`tls_available=true`；WS 仍由 `websocket_tls` 决定 required/available |
| `createClient` 首字节 0x16 分流 | `client_task` 的 `TcpStream::peek` + `tls.acceptor.accept` | 仅 `!handshake_first && allow_non_tls` 时窥探；窥探不消费字节；超时/非 0x16 走明文；握手失败关闭连接 |
| `handshake_first` 覆盖 `allow_non_tls` | `client_task` handshake_first 分支始终 accept TLS；`info_bytes_at` 将 TCP handshake_first 的 `tls_required=true` | 与上游 `tlsHandshakeFirstOnly` 的强制 TLS 语义一致 |
| `doTLSHandshake` 的 pin/peer cert 仅 TLS 路径 | `used_tls` 标志控制 `pinned_certificate_matches` | 明文连接在 allow_non_tls 下不执行 TLS pin 校验；TLS 连接继续执行 S57 的 SPKI pin |
| `monitor.go::Varz.TLSRequired` 来自 Info | `varz_json` 在 allow_non_tls=true 时省略 `tls_required` | `tls_verify` 仍由全局 TLS 验证配置决定 |

## 7. 测试证据与边界

**已通过（v0.423.0，原生 Windows，无 WSL/Kiri；全新工作区 TEMP）**

- `tests/websocket.rs` 23→24 个集成测试：
  `allow_non_tls_tcp_listener_matches_reference_nats_server` 使用同一自签服务器证书与错误 CA 证书，配置 `allow_non_tls: true`，用官方 async-nats 执行明文 `nats://`、正确根 CA 的 `tls://`、错误根 CA 的 `tls://`，并与官方 nats-server v2.15.4 Windows 进程比较 **4 个 normalized events**：
  1. 明文连接成功，INFO `tls_required=false`、`tls_available=true`；
  2. TLS 连接成功，INFO `tls_required=false`、`tls_available=true`；
  3. TLS 使用错误根 CA：证书失败；
  4. `/varz`：顶层 `tls_required` 与 `tls_verify` 均省略（Value null）。
- 配置解析：`config_file_subset_parses_scalars_and_authorization_blocks` 增加 `allow_non_tls: true` 解析断言。
- 计数：库单元 60、WebSocket 集成 23→24、总 Rust **446 passed / 0 failed**；参考差分 **300 passed / 0 failed，785 normalized events**（raw2 + official async-nats 298，S40–S325、S47–S58）；58 场景 / 290 图。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings`、`cargo build --release --locked` 通过；证据 `artifacts/verification/v0.423.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52162558734、标签 `v0.423.0` run 52162565244 均 completed successfully；本机 release 构建 `nats-rs 0.423.0`（4,143,104 字节）。

**明确未实现（不得宣称完整 TLS/传输 parity）**

- 仅首字节 `0x16` 的 TLS 识别与 TCP 端口复用；未实现 PROXY protocol 前置嗅探、TLS First fallback 延迟（`handshake_first` fallback）、TLS 1.3 以外的特殊协商、TLS 版本/密码套件策略。
- `allow_non_tls` 影响 TCP 客户端监听器；WebSocket 使用独立 `no_tls`/`websocket.tls` 规则；MQTT、leaf、gateway 等 listeners 未实现。
- TLS 证书 pin 仅全局 TCP 执行；WebSocket 入站 pin 按上游实测不执行；OCSP/CRL、`verify_cert_and_check_known_urls`、动态 reload 未实现。
- JWT/operator/creds、完整 LDAP DN 映射、auth callout、proxy_required、官方 filestore/集群/多账户、完整协议/配置/热重载仍未完成。

**结论**：`allow_non_tls` 的明文/TLS 共用 TCP 监听、首字节分流、INFO `tls_required/tls_available` 和 `/varz` 投影已成为真实可用子集，并通过官方 nats-server v2.15.4 Windows 进程 4 个事件差分；TLS First fallback、PROXY protocol、高级 TLS 与更大 P0 仍未完成，**1.0 未达到，多语言矩阵、集中重构、性能 A/B 后置门禁不启动**。
