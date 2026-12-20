# S11 TLS 传输、客户端证书校验与 TLS Handshake First

**范围**：普通客户端端口上的 TLS；默认“先发送明文 INFO，再升级 TLS”的握手顺序；
`tls { handshake_first: true }` 的 TLS 先握手模式；由 CA 校验的 mTLS 客户端证书；
TLS 握手超时与失败关闭；CLI `--tls/--tlscert/--tlskey/--tlsverify/--tlscacert`
以及配置块 `tls { cert_file, key_file, ca_file, verify, timeout, handshake_first }`。
**不包含** `allow_non_tls` 混合监听、`verify: optional`、`verify_and_map`、
TLS 证书到用户名映射、cipher/curve 白名单、pinned certs、OCSP/CRL、TLS 1.3 early data、
Route/Leaf/Gateway/WebSocket 的 TLS、客户端主动 TLS（出站）以及热重载证书。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员提供服务器证书、私钥与可选客户端 CA"] --> B["启动服务器并建立 TLS 监听配置"]
    B --> C{"握手顺序"}
    C -- "默认" --> D["TCP 上发送明文 INFO（tls_required=true）"]
    D --> E["客户端发起 TLS 握手"]
    C -- "handshake_first" --> F["客户端必须先发起 TLS 握手"]
    F --> G["TLS 握手成功后，在加密信道上发送 INFO"]
    E --> H{"TLS 握手成功?"}
    G --> H
    H -- "否" --> I["关闭连接（无 NATS -ERR）"]
    H -- "是" --> J{"启用 verify?"}
    J -- "否" --> K["进入 NATS CONNECT / 发布订阅"]
    J -- "是" --> L{"客户端证书由受信 CA 签发?"}
    L -- "否" --> I
    L -- "是" --> K
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    S(["Server::start"]) --> L["加载 PEM 证书/私钥；verify 时加载 CA"]
    L --> B{"证书、私钥与 CA 合法?"}
    B -- "否" --> FAIL["启动失败，返回错误"]
    B -- "是" --> A["构建 rustls ServerConfig 与 TlsAcceptor"]
    A --> T["accept TcpStream；分配 client_id；检查最大连接数"]
    T --> M{"超过 max_connections?"}
    M -- "是" --> R["按握手模式发送 INFO/错误并关闭；不登记"]
    M -- "否" --> Q{"TLS 已配置?"}
    Q -- "否" --> P["明文连接：INFO → 协议循环"]
    Q -- "是" --> F{"handshake_first?"}
    F -- "是" --> HF["在超时内 acceptor.accept(stream)（不先发 INFO）"]
    F -- "否" --> N["明文直接 write INFO（tls_required=true）"]
    N --> HN["在超时内 acceptor.accept(stream)"]
    HF --> OK{"握手成功?"}
    HN --> OK
    OK -- "否/超时" --> X["移除临时 client 记录；关闭连接"]
    OK -- "是" --> TQ["split TLS 流；启动写任务与读循环"]
    TQ --> H["若 handshake_first：在 TLS 流上发送 INFO"]
    H --> P
    P --> AUTH["TLS 握手完成后才开始认证超时计时"]
    AUTH --> C{"CONNECT / 认证 / 权限"}
    C --> V["正常发布订阅（帧在 TLS 流内加密）"]
```

INFO 字段：

- 仅配置 TLS 时：`tls_required: true`。
- `--tlsverify` / `tls.verify: true` 时额外有 `tls_verify: true`。
- 因为没有实现 `allow_non_tls`，不发送 `tls_available`；没有 TLS 时两个字段都省略。

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph FILES["磁盘 PEM 输入"]
        CERT["server.pem：X.509 证书链"]
        KEY["server.key：私钥 PKCS#8/PKCS#1/EC"]
        CA["ca.pem：受信客户端 CA"]
    end
    subgraph BUILD["src/tls.rs"]
        LOAD["rustls_pemfile 解析"]
        VER["verify_client? WebPkiClientVerifier(RootCertStore)"]
        CFG["rustls::ServerConfig → tokio_rustls::TlsAcceptor"]
    end
    CERT --> LOAD
    KEY --> LOAD
    CA --> VER
    LOAD --> CFG
    VER --> CFG
    CFG --> ACC["TlsAcceptor.accept(TcpStream)"]
    subgraph WIRE["连接字节"]
        TCP["TCP 字节流"]
        PLAIN["可选明文初始 INFO"]
        TLS["TLS 记录：CONNECT/SUB/PUB/MSG/HMSG/PING/PONG/-ERR"]
    end
    TCP --> ACC
    ACC -->|成功| TLS
    TCP --> PLAIN
    PLAIN -->|仅默认顺序，随后升级| TLS
    TLS --> S["BufReader<BoxedRead> / write_loop<BoxedWrite>"]
```

TLS 记录内的 NATS 协议与明文协议完全相同：`INFO/CONNECT/SUB/PUB/HPUB/UNSUB/PING/PONG/MSG/HMSG`
的状态机和输出帧由现有路由/认证/权限代码处理，传输层不解释这些内容。

配置示例：

```text
tls {
    cert_file: "/etc/nats/server.pem"
    key_file: "/etc/nats/server.key"
    ca_file: "/etc/nats/ca.pem"
    verify: true
    timeout: "2s"
    handshake_first: false
}
```

CLI 示例：

```bash
nats-rs -a 127.0.0.1 -p 4222 \
  --tls --tlscert server.pem --tlskey server.key \
  --tlsverify --tlscacert ca.pem
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant S as nats-server createClientEx
    participant T as crypto/tls

    C->>S: TCP connect
    alt 默认 TLS（非 handshake_first）
        S-->>C: 明文 INFO {tls_required:true, tls_verify?:true}
    else handshake_first
        Note over S,C: 不发送 INFO；等待 ClientHello
    end
    C->>T: ClientHello
    T->>T: 服务器证书（及 verify 时的客户端证书校验）
    T-->>C: ServerHello / Certificate / Finished
    C-->>T: 密钥交换与 Finished（mTLS 时发送 Certificate）
    T-->>S: doTLSHandshake 成功（超时/校验失败则关闭）
    opt handshake_first
        S-->>C: 在 TLS 上 INFO
    end
    S->>S: 启动认证计时器；readLoop 解析 TLS 解密后的 NATS 命令
    C->>S: CONNECT / SUB / PUB / PING（TLS 密文）
    S-->>C: +OK / MSG / PONG（TLS 密文）
    Note over S,C: 对端发送明文 PING 或坏 TLS 记录 → 握手失败并断开
```

源码位置：

- [`server/server.go` L108-L125](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L108-L125)：INFO 的 `tls_required`、`tls_verify`、`tls_available`。
- [`server/server.go` L4144-L4177](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L4144-L4177)：TLS 参数与普通顺序的初始 INFO 发送。
- [`server/server.go` L4203-L4210](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L4203-L4210)：握手前 MaxConn 检查。
- [`server/server.go` L4345-L4371](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L4345-L4371)：TLS 握手、handshake-first 延迟发送 INFO。
- [`server/server.go` L4381-L4385](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L4381-L4385)：认证计时器推迟到 TLS 握手后启动。
- [`server/client.go` L7009-L7080](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L7009-L7080)：`doTLSServerHandshake` / `doTLSHandshake`。
- [`server/opts.go` L5329-L5553](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L5329-L5553)：`parseTLS`（证书、verify、timeout、handshake_first）。
- [`server/opts.go` L6558-L6573](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/opts.go#L6558-L6573)：CLI TLS 参数。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant T as client_task
    participant A as TlsAcceptor（rustls）
    participant R as 协议读循环 / write_loop

    C->>T: TCP connect
    T->>T: 分配 cid；登记 ClientRecord；检查 max_connections
    alt handshake_first
        T->>A: timeout(tls.timeout, accept(stream))
        A-->>C: 服务器证书、TLS 握手（可选客户端证书校验）
        C-->>A: ClientHello/Finished
        A-->>T: TlsStream
        T->>R: split → BoxedRead/BoxedWrite；tx 入队 INFO
    else 默认 TLS
        T-->>C: stream.write_all(明文 INFO)
        T->>A: timeout(tls.timeout, accept(stream))
        A-->>C: TLS 握手（可选 mTLS）
        A-->>T: TlsStream
        T->>R: split → BoxedRead/BoxedWrite
    end
    opt 握手失败/超时
        T->>T: remove_client_record；drop tx/client；关闭
    end
    T->>T: 启动 auth_deadline、keepalive 与正常协议循环
    C->>R: CONNECT/SUB/PUB/PING（TLS 密文）
    R-->>C: +OK/MSG/PONG（TLS 密文）
```

## 6. 上游到 Rust 的对应与验证

| 规则 | nats-server | nats-rs | 验证 |
|---|---|---|---|
| 普通 TLS 先明文 INFO 再握手 | `createClientEx` + `doTLSServerHandshake` | `client_task` 的 `!handshake_first` 分支直接 `write_all(info)` 后 `accept` | Rust `normal_tls_sends_plaintext_info_then_encrypts_nats_session`；差分 `S11-tls-basic`（10 事件）；nats-py normal |
| handshake-first 不先发 INFO | `tlsFirst` | `client_task` 的 `handshake_first` 分支先 `accept`，INFO 经 outbound 队列 | Rust `handshake_first_expects_tls_before_sending_info`；差分 `S11-tls-handshake-first`（10 事件）；nats-py `tls_handshake_first` |
| `tls_required` / `tls_verify` INFO | `Info` 与 `NewServer` | `InfoJson` + `ServerShared::info_bytes` | 差分 INFO 归一化相等；Rust 测试断言字段 |
| mTLS 客户端证书 CA 校验 | `tls.Config.ClientCAs` / `ClientAuth` | `WebPkiClientVerifier::builder_with_provider` + `ca_file` | Rust `mtls_requires_trusted_client_certificate`；差分 `S11-mtls-client-certificates`；nats-py mTLS |
| 不受信服务器证书被客户端拒绝 | Go 客户端校验 | rustls/openssl 客户端测试 | 差分 `untrusted_server_rejected` 不变量；nats-py |
| 握手/明文错协议被拒 | TLS 服务端握手失败关闭 | `acceptor.accept` 错误/超时清理记录并关闭 | 差分 plaintext/bad CA/no client cert/rogue client cert 不变量 |
| 认证计时器在 TLS 后启动 | `setAuthTimer` 位于握手后 | `auth_deadline` 在 `client_task` 传输建立后创建 | Rust TLS 测试；代码追踪 |
| 配置/CLI 参数 | `parseTLS`、`--tls*` flags | `parse_tls_block`、`TlsConfig`、clap flags | 单元 `tls_block_parses_supported_subset_and_rejects_unsupported_fields`；差分 handshake-first 使用配置块 |

**明确未在 v0.4.0 范围**：`allow_non_tls`/`tls_available` 混合监听、`verify: optional`、
`verify_and_map`、`verify_and_cert_and_check_known_urls`、cipher suites/curves 配置、
pinned certs、OCSP、CRL/deny lists、route/leaf/gateway/websocket TLS、客户端出站 TLS、
TLS 会话票据/early data 策略、证书热重载与监控 TLS 配置；TLS 版本/密码套件的默认偏好由
rustls 与 Go crypto/tls 各自实现，不把具体协商套件或握手字节逐字节相同作为等价条件。
