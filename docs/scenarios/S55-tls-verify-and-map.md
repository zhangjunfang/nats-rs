# S55 TLS verify_and_map 证书用户映射

**范围**：v0.420.0。上游依据：`server/opts.go::parseTLS` 的 `verify_and_map`（同时设置
`Verify=true`/`Map=true`）、`server/auth.go::isClientAuthorized` 在 `users` 存在且非 NKey
路径启用 `TLSMap` 的证书映射，以及 `checkClientTLSCertSubject` 的 email SAN、DNS SAN、
URI SAN、subject/RDN/LDAP DN 匹配顺序。候选实现：
`TlsConfig.map`、`parse_tls_block` 的 `verify_and_map`、`ServerShared` 捕获 rustls peer
certificate、`ServerConfig::authenticate_tls_map`、`tls_map_enabled`，以及与
`allowed_connection_types` 的组合检查和 `/varz.websocket.tls_map`。

本场景实现 **email/DNS/URI SAN 精确匹配、Go
`Subject.ToRDNSequence().String()` subject 字符串精确匹配** 的 `verify_and_map`
子集；S74 后续补齐标准 RDN 的固定顺序/RFC2253 转义，并确认非标准属性不参与
`ToRDNSequence().String()`。完整 LDAP DN 相等/属性重排与
`verify_cert_and_check_known_urls` 等高级选项未实现。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置 TLS verify_and_map 与 users"] --> B["客户端提供受信任的客户端证书"]
    B --> C["TLS 握手校验客户端证书链"]
    C --> D["从客户端证书读取 email/DNS/URI SAN 与 subject"]
    D --> E{"身份匹配 users 且 allowed_connection_types 允许当前传输?"}
    E -- "是" --> F["映射到该用户与权限，连接成功"]
    E -- "否" --> G["Authorization Violation，不回退到 CONNECT user/pass"]
    H["CONNECT 中提供有效 NKey"] --> I["上游优先 NKey 分支，跳过 users TLS map"]
    I --> J["按 NKey 认证"]
    K["无客户端证书"] --> L["TLS 握手失败"]
    F --> M["/varz websocket.tls_map=true；/connz 反映映射用户"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse_tls_block: verify_and_map: true"] --> B["TlsConfig.map=true，verify_client=true"]
    B --> C["build_tls 强制启用客户端证书验证器"]
    C --> D["TLS accept 后保存第一张 peer certificate DER"]
    D --> E["CONNECT: users 非空且 tls_map_enabled(is_websocket)"]
    E --> F{"CONNECT nkey 非空且 nkey_users 非空?"}
    F -- "是" --> G["走原 NKey 分支"]
    F -- "否" --> H["authenticate_tls_map(certificate_der, is_websocket)"]
    H --> I["x509-parser 解析第一张证书"]
    I --> J["按顺序收集 email SAN → DNS SAN → URI SAN → Go RDN subject 字符串"]
    J --> K["逐个精确查找 users（后定义重复用户优先）"]
    K --> L{"connection_type_allowed(list, is_websocket)?"}
    L -- "是" --> M["返回 (username, permissions)"]
    L -- "否" --> N["继续下一个身份；全部失败返回 None"]
    N --> O["无回退：Authorization Violation"]
    P["WebSocket TLSMap = websocket.tls.map；TCP TLSMap = tls.map"] --> E
    Q["websocket_varz_json"] --> R{"websocket.tls.map?"}
    R -- "是" --> S["输出 tls_map:true"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph TLS["TLS 与证书"]
      A["TLS handshake"] --> B["rustls peer_certificates()[0]"]
      B --> C["ClientShared.peer_certificate Mutex<Option<Vec<u8>>>"]
      D["CA 文件"] --> A
    end
    subgraph MAP["身份映射"]
      C --> E["CONNECT 时读取 DER"]
      E --> F["x509_parser::parse_x509_certificate"]
      F --> G["email SAN / DNS SAN / URI SAN / subject string"]
      G --> H["users 精确匹配"]
      H --> I["allowed_connection_types 检查"]
      I --> J["PermissionsConfig + authorized_user"]
    end
    subgraph MON["监控"]
      K["WebsocketConfig.tls.map"] --> L["/varz websocket.tls_map"]
      M["ServerConfig.tls.map"] --> N["build_tls verify_client"]
    end
    N --> A
    J --> O["run_client_session 继续"]
```

## 4. nats-server v2.15.4 时序图

```mermaid
sequenceDiagram
    participant C as TLS 客户端
    participant T as TLS listener
    participant A as auth.go isClientAuthorized
    participant S as checkClientTLSCertSubject
    participant U as users map
    C->>T: TLS ClientHello + 客户端证书
    T->>T: verify_and_map：Verify 客户端证书链
    C->>A: CONNECT（无 user/pass 或带 nkey）
    A->>A: hasUsers && nkey==nil && tlsMap
    A->>S: checkClientTLSCertSubject
    S->>S: cert.EmailAddresses → DNSNames → URIs → Subject/RDN
    S->>U: 按身份查找用户并调用 connectionTypeAllowed
    alt 映射成功
      U-->>A: user + permissions
      A-->>C: 认证通过
    else 映射失败/类型不允许
      U-->>A: false
      A-->>C: -ERR Authorization Violation
    end
    Note over A: 如提供有效 NKey，则跳过 users TLS map 分支；无 users 时也不使用 TLS map
```

## 5. nats-rs v0.420.0 时序图

```mermaid
sequenceDiagram
    participant C as 官方 async-nats 客户端
    participant T as server.rs TLS/WS TLS
    participant S as run_client_session
    participant M as config.rs authenticate_tls_map
    participant V as websocket_varz_json
    C->>T: TLS ClientHello + 客户端证书（CA 签名）
    T->>T: websocket_tls/global tls verify_client 校验链
    T->>T: 保存 peer_certificates()[0] 到 ClientShared
    C->>S: CONNECT
    S->>S: tls_map_required = users 非空 && tls_map_enabled
    alt users + TLS map，非 NKey 分支
      S->>M: certificate_der, is_websocket
      M->>M: x509-parser → email/DNS/URI SAN → Go RDN subject 字符串
      M->>M: users 精确匹配 + allowed_connection_types
      M-->>S: Option<(username, permissions)>
      alt 成功
        S->>S: set_permissions/set_authorized_user
      else 失败
        S-->>C: Authorization Violation
      end
    else 有效 NKey 或普通配置
      S->>S: authenticate_connect/authenticate_websocket 既有流程
    end
    V->>V: websocket.tls.map=true → tls_map:true
```

## 6. 上游 → Rust 对应关系

| 上游 nats-server v2.15.4 | 候选 nats-rs v0.420.0 | 说明 |
|---|---|---|
| `opts.go::parseTLS` 的 `verify_and_map` | `TlsConfig.map` + `parse_tls_block` | `verify_and_map:true` 同时设置 `verify_client` 与 `map`；`verify:false` 不会关闭 map 的强制验证 |
| `auth.go::isClientAuthorized` 的 `hasUsers && nkey==nil && tlsMap` | `server.rs` CONNECT 分支 + `config.rs::tls_map_enabled` | users 非空且当前传输 TLS map 启用时，除有效 NKey 分支外只接受证书映射；映射失败不回退到 user/pass。WS 使用 `websocket.tls.map`，TCP 使用全局 `tls.map` |
| `auth.go::checkClientTLSCertSubject` 的 email/DNS/URI SAN 精确查找 | `authenticate_tls_map` + `x509-parser` | 保存并解析第一张 peer cert；按 email SAN、DNS SAN、URI SAN、Go `Subject.ToRDNSequence().String()` 顺序匹配（S74 补齐 RDN 顺序/转义与未知属性排除）；每个候选身份都重新检查 `allowed_connection_types` |
| subject DN 的 LDAP DN Equal/重排与多形式 | 仅 exact subject 字符串 | 未实现 go-ldap DN 语义；证书只读第一张 peer cert（与上游一致） |
| `monitor.go::WebsocketOptsVarz.TLSMap` | `websocket_varz_json` 的 `tls_map` | `websocket.tls.map=true` 时输出；`no_tls` 仅按配置标志输出 |

## 7. 测试证据与边界

**已通过（v0.420.0，原生 Windows，无 WSL/Kiri；全新工作区 TEMP）**

- `tests/websocket.rs` 20→21 个集成测试：
  `tls_verify_and_map_and_allowed_connection_types_match_reference_nats_server` 生成 CA、服务器证书和 email SAN 为 `alice@example.com`/`bob@example.com`/`charlie@example.com` 的客户端证书。users 配置为 alice 允许 `STANDARD,WEBSOCKET`、bob 仅允许 `WEBSOCKET`、charlie 仅允许 `STANDARD`。官方 async-nats 进行 TCP/WSS 与无客户端证书连接，先断言候选，再与官方 nats-server v2.15.4 Windows 进程比较 **9 个 normalized events**：
  1. TCP alice 成功（INFO `auth_required=true`、`tls_required=true`）；
  2. TCP bob 认证失败（类型不允许）；
  3. TCP charlie 成功；
  4. WSS alice 成功；
  5. WSS bob 成功；
  6. WSS charlie 认证失败（类型不允许）；
  7. TCP 无客户端证书 TLS 失败；
  8. WSS 无客户端证书 TLS 失败；
  9. `/varz`：`websocket.tls_map=true`、`websocket` 无 `no_tls` 字段、顶层 `tls_verify=true`。
- 单元测试/解析：现有 `websocket_block_parses_supported_subset_and_rejects_unsupported_fields` 增加 `verify_and_map` 解析及 `TlsConfig.map` 断言。
- 计数：库单元 60、WebSocket 集成 20→21、总 Rust **443 passed / 0 failed**；参考差分 **297 passed / 0 failed，760 normalized events**（raw2 + official async-nats 295，S40–S325、S47–S55）；55 场景 / 275 图。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings`、`cargo build --release --locked` 通过；证据 `artifacts/verification/v0.420.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52155870829、标签 `v0.420.0` run 52155876133 均 completed successfully；本机 release 构建 `nats-rs 0.420.0`（4,120,064 字节）。

**明确未实现（不得宣称完整 TLS map parity）**

- 仅 email/DNS/URI SAN 精确匹配和 Go `Subject.ToRDNSequence().String()` 字符串精确匹配；S74 已补齐标准 RDN 顺序/转义与非标准属性排除；go-ldap 的 DN Equal/RDN 重排、domainComponent 后缀、raw Subject 的多种字符串表示、重复 RDN 语义未实现。
- `verify` 的 `"optional"`、`verify_cert_and_check_known_urls`、TLS map 与 JWT/operator/多账户、TLSMap 的 MQTT/leaf 路径未实现。
- TLS 固定证书 pin、OCSP/CRL、TLS 版本/密码套件、`insecure`、`allow_non_tls`、NKey 证书映射未实现。
- NKey 分支按上游优先于 users TLS map；无 users 或未启用 map 时不进行证书映射；候选不会在映射失败后回退到 CONNECT user/pass。
- 单节点 TCP/WebSocket；JWT/operator/creds、其他传输、官方 filestore/集群/多账户、配置热重载仍未完成。

**结论**：`verify_and_map` 的 email/DNS/URI SAN 映射、TCP/WSS 客户端证书捕获、NKey 分支优先、`allowed_connection_types` 组合与 `/varz.websocket.tls_map` 已成为真实可用子集，并通过官方 nats-server v2.15.4 Windows 进程 9 个事件差分；完整 LDAP DN/高级 TLS/认证与持久化仍缺失，**1.0 未达到，多语言矩阵、集中重构、性能 A/B 后置门禁不启动**。
