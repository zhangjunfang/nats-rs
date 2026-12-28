# S73 Connz TLS 元数据与 peer 证书

**范围**：v0.438.0。上游依据：`server/monitor.go` 的 `ConnInfo` 定义
`tls_version`、`tls_cipher_suite`、`tls_peer_certs`、`tls_first` 四个字段；
`ConnInfo.fill(client, nc, now, auth)` 仅在客户端置位 `handshakeComplete` 且底层
连接为 `*tls.Conn` 时读取 `ConnectionState()`，用 `tlsVersion` 和
`tls.CipherSuiteName` 投影协议版本与套件；只有 `auth=true` 且
`len(cs.PeerCertificates)>0` 时才调用 `makePeerCerts` 生成
`subject`/`spki_sha256`/`cert_sha256`；`TLSFirst` 来自 `didTLSFirst` 标志。
`makePeerCerts` 分别对 `RawSubjectPublicKeyInfo` 与完整证书 `Raw` 做 SHA-256 并输出
小写十六进制，`subject` 使用 Go `x509.Certificate.Subject.String()`。
`saveClosedClient` 以 `fill(..., false)` 建立关闭快照，因此关闭记录保留 TLS
版本、套件与 TLS-first，但不保留也不投影 peer 证书链；`/connz?auth=1` 对关闭记录
只补 `authorized_user`/`account`/`jwt` 等认证字段。

候选实现：`ClientShared` 保存 `TlsConnInfo { version, cipher, peer_certificates,
tls_first }`；`capture_tls_info` 在 rustls TLS accept 成功后读取协议版本、
协商套件和完整 peer 证书链。`client_task` 的两个 TLS 握手分支以及
`websocket_client_task` 都在握手完成后快照该信息；CLIENT 路径以
`used_tls && !send_info_before_tls` 写入 `tls_first`，普通先 INFO 后 TLS 的连接为
false，TLS-first 为 true，明文连接不保存 TLS 元数据。
`connz_add_tls_fields` 始终投影 `tls_version`/
`tls_cipher_suite`，仅在 `tls_first=true` 时投影 `tls_first`，仅在 `auth=true` 且
证书链非空时投影 `tls_peer_certs`。`ClosedClientRecord` 快照主动清除证书链，
关闭记录按上游 `auth=false` 的条件投影，仅保留版本、套件与 TLS-first。
`verify_and_map` 与 `pinned_certs` 仍使用证书链第一张证书。

| 上游 | nats-rs |
|---|---|
| `ConnInfo.TLSVersion` / `TLSCipher` | `capture_tls_info` → `TlsConnInfo.version` / `cipher` → `connz_add_tls_fields` |
| `ConnInfo.TLSPeerCerts`（`auth && len>0`） | `TlsConnInfo.peer_certificates` → `tls_peer_cert_info` → `tls_peer_certs` |
| `makePeerCerts` 的 SHA-256/小写 hex | `tls_peer_cert_info` 的 `spki_sha256`/`cert_sha256` |
| `didTLSFirst` / `ConnInfo.TLSFirst` | `TlsConnInfo.tls_first`（TLS 在 INFO 之前完成时为真） |
| `saveClosedClient` 的 `fill(..., false)` | 关闭快照清除证书链，`connz_closed_entry` 传 `auth=false` |

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员开启 TLS optional + handshake_first: auto"] --> B["普通 TLS 客户端 alice 连接"]
    A --> C["TLS-first 客户端 bob 连接"]
    A --> D["明文客户端连接"]
    B --> E["TLS 握手完成并认证"]
    C --> E
    D --> F["明文 CONNECT，无 TLS 元数据"]
    E --> G["GET /connz?auth=0"]
    G --> H["仅版本/套件/TLS-first，无证书链"]
    E --> I["GET /connz?auth=1"]
    I --> J["再输出 tls_peer_certs 证书摘要"]
    B --> K["断开连接"]
    C --> K
    K --> L["GET /connz?state=closed&auth=1"]
    L --> M["保留版本/套件/TLS-first，证书链为空"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["TLS accept 成功"] --> B{"ConnectionState 可读?"}
    B -- "否" --> C["不写 TLS 字段"]
    B -- "是" --> D["protocol_version → 1.2/1.3"]
    D --> E["negotiated_cipher_suite → Go 名称或 0xXXXX"]
    E --> F["peer_certificates → DER 链"]
    F --> G{"INFO 是否在 TLS 前发送?"}
    G -- "否，TLS-first" --> H["tls_first = true"]
    G -- "是，普通 TLS" --> I["tls_first = false"]
    H --> J["ClientShared.set_tls_info"]
    I --> J
    J --> K{"开放 /connz 请求"}
    K -- "auth=false" --> L["版本 + 套件（可选 tls_first）"]
    K -- "auth=true 且证书链非空" --> M["版本 + 套件 + tls_peer_certs（可选 tls_first）"]
    J --> N["finalize_closed_client"]
    N --> O["ClosedClientRecord.tls_info 清除证书链"]
    O --> P["关闭 /connz：版本 + 套件 + 可选 tls_first，无证书链"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["rustls ServerConnection"] --> B["protocol_version / negotiated_cipher_suite"]
    A --> C["peer_certificates: DER 证书链"]
    B --> D["TlsConnInfo.version / cipher"]
    C --> E["TlsConnInfo.peer_certificates"]
    F["used_tls 与 send_info_before_tls"] --> G["TlsConnInfo.tls_first"]
    D --> H["ClientShared.tls_info"]
    E --> H
    G --> H
    C --> I["第一张 DER → verify_and_map / pinned_certs"]
    H --> J["connz_open_entry"]
    H --> K["关闭快照：清除证书链"]
    J --> L["/connz JSON"]
    K --> M["/connz?state=closed JSON"]
    E --> N["tls_peer_cert_info：subject + SPKI SHA256 + cert SHA256"]
    N --> L
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant N as 普通 TLS 客户端
    participant F as TLS-first 客户端
    participant P as 明文客户端
    participant S as nats-server v2.15.4
    participant M as /connz
    N->>S: TLS 握手 + 客户端证书 alice
    S->>N: TLS 完成，随后 INFO
    F->>S: 先发 TLS 握手 + 客户端证书 bob
    S->>F: TLS 完成，随后 INFO
    P->>S: 明文连接并 CONNECT
    S->>S: 普通 TLS 的 didTLSFirst=false，TLS-first 为 true
    M->>S: GET /connz?auth=0
    S-->>M: version/cipher/TLS-first，无 peer certs
    M->>S: GET /connz?auth=1
    S-->>M: 普通 TLS 与 TLS-first 各含 makePeerCerts 摘要，明文无 TLS 字段
    N-->>S: 关闭
    F-->>S: 关闭
    P-->>S: 关闭
    S->>S: saveClosedClient → fill(..., false) 不保存证书链
    M->>S: GET /connz?state=closed&auth=1
    S-->>M: 保留 version/cipher/TLS-first，无 tls_peer_certs
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant N as 普通 TLS 客户端
    participant F as TLS-first 客户端
    participant P as 明文客户端
    participant S as nats-rs
    participant M as /connz
    N->>S: TLS 握手 + 客户端证书 alice
    S->>S: capture_tls_info → tls_first=false
    F->>S: 先发 TLS 握手 + 客户端证书 bob
    S->>S: capture_tls_info → tls_first=true
    P->>S: 明文连接并 CONNECT
    M->>S: GET /connz?auth=0
    S-->>M: connz_add_tls_fields(auth=false)：version/cipher/可选 tls_first
    M->>S: GET /connz?auth=1
    S-->>M: tls_peer_cert_info(subject/SPKI/cert) 仅对 TLS 连接输出
    N-->>S: 关闭
    F-->>S: 关闭
    P-->>S: 关闭
    S->>S: finalize_closed_client 清除证书链
    M->>S: GET /connz?state=closed&auth=1
    S-->>M: 仅 version/cipher/可选 tls_first，无 tls_peer_certs
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成
  `connz_tls_fields_match_reference_nats_server`。候选与官方使用同一份配置：
  `allow_non_tls: true`、`tls.verify: "optional"`、`tls.handshake_first: auto`，
  证书来自测试内生成的 CA、服务器证书、alice/bob 客户端证书。
- 三个官方 `async-nats 0.53.0` 客户端：`s73-normal` 普通 TLS（alice）、
  `s73-first` 启用 `.tls_first()`（bob）、`s73-plain` 明文。三类连接都存在后，
  依次请求 `/connz?auth=0&sort=cid`、`/connz?auth=1&sort=cid`，关闭三者后轮询
  `/connz?state=closed&auth=1&sort=cid`。
- 3 个 normalized events 与官方 nats-server v2.15.4 Windows 进程一致：
  `connz_no_auth` 中三类连接均无 `tls_peer_certs`；`connz_auth` 中普通 TLS 与
  TLS-first 均输出与官方完全一致的 `tls_version="1.3"`、
  `tls_cipher_suite="TLS_AES_128_GCM_SHA256"` 和 alice/bob 的 peer 证书摘要，
  仅 TLS-first 有 `tls_first=true`，明文连接无任何 TLS 字段；`closed_connz_auth`
  保留版本、套件与 TLS-first，**不输出 `tls_peer_certs`**。归一化仅保留
  `s73-*` 客户端并按 name 排序。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s469-runtime`，无 WSL/Kiri；结果：Rust
  **469 passed / 0 failed**，lib **68**，WebSocket **39**，参考差分
  **315 passed / 0 failed，915 normalized events**，73 场景 / 365 图。证据在
  `artifacts/verification/v0.438.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.438.0`
  （4,247,552 字节）。
- 托管 CI 原生 Windows `main` run 52222574616、标签 `v0.438.0` run
  52222580288 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- TLS 元数据实现覆盖 rustls 的 TCP 客户端与 WebSocket 入站路径；官方差分只使用
  TCP 普通 TLS、TCP TLS-first 与明文三类连接。WebSocket 路径未单独做 TLS 元数据
  差分，其 `tls_first` 当前固定为 false。
- `tls_peer_certs` 仅在开放连接的 `auth=1` 且客户端提供证书时输出；`auth=0`
  不输出。关闭记录与官方一致不保留/不输出 peer 证书链。没有客户端证书的 TLS
  连接不输出空的 `tls_peer_certs` 数组。
- 协议版本只覆盖 rustls 可协商的 TLS 1.2/1.3；套件名称映射当前 9 个受支持
  AEAD 套件，其他值使用 `0xXXXX` 后备表示；不支持 Go CBC/insecure 套件、TLS1.0/1.1。
  S73 当时 `subject` 差分只验证 `CN=alice`/`CN=bob`；SPKI 与证书 DER 的 SHA-256
  为完整小写 hex。多属性/未知 OID 的 Go `pkix.Name.String()` 顺序与转义后续由 S74
  补齐。
- 未实现 `name_tag`、`account`、`mqtt_client`、`filter_subject`、`jwt` 等其余
  Connz 字段；未实现 `$SYS` 事件、PROXY protocol、TLS 1.0/1.1、OCSP/CRL、
  curve_preferences、TLS 动态 reload 或 route/leaf/gateway/MQTT TLS。
- 其余 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
