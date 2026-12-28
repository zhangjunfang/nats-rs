# S74 Connz TLS peer subject 与 TLS map 的 Go RDN 字符串

**范围**：v0.439.0。上游依据：`server/monitor.go` 的 `makePeerCerts` 用
`x509.Certificate.Subject.String()` 生成 `tls_peer_certs[].subject`；
`server/auth.go` 的 `checkClientTLSCertSubject` 在尝试 email SAN、DNS SAN、URI
SAN 后，对证书 subject 使用
`cert.Subject.ToRDNSequence().String()` 作为 TLS map 的精确用户名候选，并可继续尝试
LDAP DN Equal/重排和 `$SYS` 的 domainComponent 后缀。官方 nats-server v2.15.4
Windows 二进制由 Go 1.27.5 构建。

Go 的 `pkix.Name.String()` 先把解析到的 RDN 属性归入 `Country`、`Province`、
`Locality`、`StreetAddress`、`PostalCode`、`Organization`、
`OrganizationalUnit`、`CommonName`、`SerialNumber`，再把非标准字符串属性放入
`Names`；`ToRDNSequence` 按 C、ST、L、STREET、POSTALCODE、O、OU、CN、
SERIALNUMBER 的顺序构造 RDN，`RDNSequence.String` 反向输出，因此最终可见顺序为
SERIALNUMBER、CN、OU、O、POSTALCODE、STREET、L、ST、C。非标准字符串属性只在
`pkix.Name.String()` 中按证书原始顺序反向追加到末尾；
`ToRDNSequence().String()` 不包含这些只存在于 `Names` 的属性。两者都使用 Go 的
RFC2253 转义规则：逗号、加号、双引号、反斜杠、尖括号和分号始终转义；首尾空格与
首字符 `#` 转义。

候选实现：`tls::go_name_string` 将解析到的属性按 Go 规则归类和重排，并用
`go_escape_rdn_value` 完成转义；`go_subject_string` 保留非标准字符串属性，供
`tls_peer_cert_info` 生成 Connz `tls_peer_certs[].subject`；
`go_rdn_sequence_string` 排除非标准属性，供 `authenticate_tls_map` 生成 TLS map
用户名候选。标准属性支持多个值（按 `+` 连接），`CN`/`SERIALNUMBER` 保留最后一个
值，与 Go `FillFromRDNSequence` 一致。TLS map 仍未实现 LDAP DN Equal/重排或
domainComponent 后缀。

| 上游 | nats-rs |
|---|---|
| `pkix.Name.String()` / `ConnInfo` 的 `Subject.String()` | `go_subject_string` → `tls_peer_cert_info` → `tls_peer_certs[].subject` |
| `Subject.ToRDNSequence().String()` 的 TLS map 候选 | `go_rdn_sequence_string` → `authenticate_tls_map` |
| RDN 固定顺序 C/ST/L/STREET/POSTALCODE/O/OU/CN/SERIALNUMBER | `go_name_string` 的类型归并、反向输出与 `CN`/`SERIALNUMBER` 末值规则 |
| RFC2253 特殊字符、首尾空格、首字符 `#` 转义 | `go_escape_rdn_value`，按 UTF-8 字节偏移判断首尾 |
| 解析后的 `Names` 保留非标准属性 | `go_subject_string` 包含、`go_rdn_sequence_string` 排除 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置 verify_and_map 与 users"] --> B["客户端提供含多 RDN 的证书"]
    B --> C["服务端解析 subject 中的标准和非标准属性"]
    C --> D["/connz?auth=1 输出 peer 证书 subject"]
    C --> E["verify_and_map 用 ToRDNSequence 字符串匹配用户"]
    D --> F["标准字段按 Go 固定顺序，未知字符串属性排在末尾"]
    E --> G["仅标准字段，未知属性不参与 TLS map 用户名"]
    F --> H["与官方 subject 一致"]
    G --> I["复杂用户映射成功，connz authorized_user 一致"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["解析 X.509 subject"] --> B["按原始 RDN 顺序读取属性"]
    B --> C{"OID 属于 C/ST/L/STREET/POSTALCODE/O/OU/CN/SERIALNUMBER?"}
    C -- "是" --> D["写入对应类型字段"]
    C -- "否" --> E["写入 unknown 列表"]
    D --> F["ToRDNSequence 构造标准 RDN"]
    E --> G{"生成 Connz subject?"}
    G -- "是" --> H["unknown 放在标准 RDN 前，整体反向输出"]
    G -- "否，TLS map" --> I["忽略 unknown，仅输出标准 RDN"]
    F --> H
    F --> I
    H --> J["转义后写入 tls_peer_certs[].subject"]
    I --> K["转义后作为 TLS map 用户名候选"]
    K --> L["匹配 users 并设置 authorized_user"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["证书 DER"] --> B["x509-parser 属性"]
    B --> C["标准字段向量与 CN/SERIALNUMBER 末值"]
    B --> D["未知字符串属性列表"]
    C --> E["RDN 序列"]
    D --> F["Connz 专用 unknown RDNs"]
    E --> G["反向渲染 + RFC2253 转义"]
    F --> G
    G --> H["tls_peer_certs[].subject"]
    E --> I["仅标准字段渲染 + 转义"]
    I --> J["TLS map 用户名候选"]
    J --> K["users 匹配结果"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 复杂证书客户端
    participant S as nats-server v2.15.4
    participant M as /connz
    C->>S: TLS 握手，证书含标准属性与未知 OID
    S->>S: x509 解析，FillFromRDNSequence 写入 Named 字段与 Names
    S->>S: verify_and_map 取 Subject.ToRDNSequence().String()
    S->>S: 与 users 比较，忽略未知 OID
    S->>S: 认证成功，设置 authorized_user
    M->>S: GET /connz?auth=1
    S->>S: makePeerCerts 使用 Subject.String()
    S-->>M: subject 含标准字段与末尾未知字符串属性
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 复杂证书客户端
    participant S as nats-rs
    participant M as /connz
    C->>S: TLS 握手，证书含标准属性与未知 OID
    S->>S: go_name_string 归类属性
    S->>S: go_rdn_sequence_string 排除未知属性
    S->>S: authenticate_tls_map 匹配 users 并设置 authorized_user
    M->>S: GET /connz?auth=1
    S->>S: tls_peer_cert_info → go_subject_string
    S-->>M: subject 含标准字段与末尾未知字符串属性
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成
  `connz_tls_peer_subject_matches_reference_nats_server`。测试内生成 CA、服务器证书、
  alice（email SAN）客户端证书和 complex 客户端证书；complex 证书的 DN 以乱序
  插入 CN、C、两个未知 OID、带特殊字符与尾随空格的 O、SERIALNUMBER、ST、L、
  STREET、POSTALCODE、OU，覆盖全部 Go 标准 RDN 类型、转义和未知字符串属性顺序。
- 候选与官方使用同一份配置：`verify_and_map: true`，users 包含
  `complex` 证书的 `Subject.ToRDNSequence().String()` 用户名与
  `alice@example.com`。官方 async-nats 0.53.0 的 `s74-complex` 用 complex 证书、
  `s74-alice` 用 alice 证书连接；`/connz?auth=0` 与 `/connz?auth=1` 为 2 个
  normalized events，逐一比较 `tls_version`、`tls_cipher_suite`、
  `tls_peer_certs` 与 `authorized_user`。
- 两个 events 与官方 nats-server v2.15.4 Windows 进程一致：
  `auth=0` 无 peer 证书与授权用户；`auth=1` 时 complex 的 Connz subject 包含末尾
  `1.2.3.4.6=custom-two,1.2.3.4.5=custom-one`，但 TLS map 的
  `authorized_user` 是不含未知属性的标准 RDN 字符串，alice 通过 email SAN 映射，
  SPKI 与证书 SHA-256 也逐字段一致。新增 lib 单测
  `tls::tests::go_subject_string_orders_escapes_and_renders_unknown_rdns`
  同时断言 `pkix.Name.String` 与 `ToRDNSequence().String` 两种输出。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s471-runtime`，无 WSL/Kiri；结果：Rust
  **471 passed / 0 failed**，lib **69**，WebSocket **40**，参考差分
  **316 passed / 0 failed，917 normalized events**，74 场景 / 370 图。证据在
  `artifacts/verification/v0.439.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.439.0`
  （4,183,040 字节）。
- 托管 CI 原生 Windows `main` run 52230027707、标签 `v0.439.0` run
  52230034668 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 格式化覆盖字符串类型的 RDN 值：UTF8String、PrintableString、IA5String、
  NumericString、T61String（按 Go 的 Latin-1 映射）与 BMPString；标准属性值按
  Go 的类型字段规则归类，未知 OID 的字符串值按 Go `Names` 规则输出。
- 未覆盖未知 OID 的非字符串 ASN.1 值（例如 OCTET STRING/INTEGER/TIME 的 Go
  `asn1.Marshal` 十六进制形式），也未覆盖畸形 UTF-8/PrintableString 的拒绝路径。
- Connz peer subject 与 TLS map 用户名候选都只在 TCP TLS 差分中验证；WebSocket
  TLS 复用同一解析函数，但未单独增加 WSS 复杂 subject 差分。
- TLS map 只对齐 `ToRDNSequence().String()` 精确匹配；LDAP DN Equal/属性重排、
  domainComponent 后缀及多形式 subject 回退仍未实现。Connz 仍无
  name_tag/account/mqtt_client/filter_subject/jwt 等其余字段。
- 未实现 PROXY protocol、TLS1.0/1.1、CBC/insecure 套件、OCSP/CRL、
  curve_preferences、TLS 动态 reload 或 route/leaf/gateway/MQTT TLS；其余 P0 未完成。
  **不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、
  性能 A/B 后置门禁不启动。
