# S67 TLS cipher_suites 配置与 TLS 1.2/1.3 协商

**范围**：v0.432.0。上游依据：`server/opts.go` 的 `tls.cipher_suites`
解析字符串数组；空数组报错 `error parsing tls config, 'cipher_suites' cannot be
empty`；每个名称经 `parseCipher` 精确匹配 Go `tls.CipherSuites()` 和
`tls.InsecureCipherSuites()`，未知名称报 `unrecognized cipher <name>`。
`allow_insecure_cipher_suites` 必须是布尔值；未设置时配置 insecure 套件会在
`validateTLSConfig` 中报
`insecure cipher suites configured without 'allow_insecure_cipher_suites' option
set: <names>`。Go 1.27.5 的默认 `tls.CipherSuites()` 含 3 个 TLS 1.3、4 个
CBC 和 6 个 AEAD（ECDSA/RSA × AES128-GCM/AES256-GCM/CHACHA20）套件；
`tls.Config.CipherSuites` 只影响 TLS 1.2，TLS 1.3 固定使用
`defaultCipherSuitesTLS13`（AES-GCM 硬件优先时顺序为 AES128、AES256、
CHACHA20），且 Go 服务端忽略客户端 cipher 顺序、按自身偏好选择。

候选实现：`TlsCipherSuite` 枚举 9 个 rustls ring 支持的 AEAD 名称（3 个 TLS 1.3
与 6 个 TLS 1.2），`TlsConfig.cipher_suites: Option<Vec<TlsCipherSuite>>` 和
`allow_insecure_cipher_suites: bool`；`parse_tls_block` 精确匹配上游名称，
拒绝空列表、未知名称、非字符串条目，以及 rustls 不支持的 4 个 CBC 和 12 个
insecure 名称。`build_tls` 将 provider 的 TLS 1.3 套件按 Go AES-GCM 偏好排序为
AES128、AES256、CHACHA20，再按 Go AES-GCM 偏好排列其支持的 6 个 TLS 1.2 AEAD
套件；配置 `cipher_suites` 时只过滤 TLS 1.2，TLS 1.3 始终保留全部默认套件。
`server_config.ignore_client_order = true` 使 rustls 服务端按 provider 顺序选择，
对齐 Go 忽略客户端顺序的行为。`websocket.tls` 复用同一 builder。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置 tls.cipher_suites"] --> B["服务器解析 TLS 块"]
    B --> C{"配置合法?"}
    C -- "空列表/未知/不支持" --> D["启动配置失败"]
    C -- "合法" --> E["构建 TLS listener provider"]
    E --> F["TLS1.2 客户端只提供匹配套件"]
    F --> G["握手成功，协商配置套件"]
    E --> H["TLS1.2 客户端只提供不匹配套件"]
    H --> I["握手失败"]
    E --> J["TLS1.3 客户端"]
    J --> K["使用 Go 默认 TLS1.3 偏好，忽略 cipher_suites"]
    G --> L["官方 async-nats 与直接 rustls 探测一致"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse_tls_block cipher_suites"] --> B{"是数组且非空?"}
    B -- "否" --> C["返回上游空列表/类型错误"]
    B -- "是" --> D["逐项 parse exact name"]
    D --> E{"名称类别"}
    E -- "rustls 支持的 AEAD" --> F["加入 TlsCipherSuite 列表"]
    E -- "Go 的 CBC secure" --> G["记录 unsupported backend 名称"]
    E -- "Go 的 insecure" --> H["记录 insecure 名称"]
    E -- "未知" --> I["unrecognized cipher <name>"]
    F --> J["循环后校验 insecure/allow 标志"]
    G --> J
    H --> J
    J --> K{"存在不支持名称?"}
    K -- "insecure 且未 allow" --> L["上游 insecure 报错"]
    K -- "insecure 已 allow 或 CBC" --> M["候选后端不支持错误"]
    K -- "否" --> N["TlsConfig 保存列表与标记"]
    N --> O["build_tls: 默认 Go 顺序 9 套件"]
    O --> P{"cipher_suites 已配置?"}
    P -- "否" --> Q["保留全部 3 TLS1.3 + 6 TLS1.2"]
    P -- "是" --> R["保留全部 TLS1.3，只保留配置的 TLS1.2"]
    Q --> S["ignore_client_order=true"]
    R --> S
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["cipher_suites 名称数组"] --> B["TlsCipherSuite 枚举"]
    C["allow_insecure_cipher_suites 布尔"] --> D["TlsConfig 校验"]
    B --> D
    E["Go CBC/insecure/unknown 名称"] --> D
    D --> F["配置错误或 TlsConfig"]
    F --> G["build_tls provider"]
    H["3 个 TLS1.3 默认套件（Go 顺序）"] --> G
    I["6 个 TLS1.2 AEAD（Go 顺序）"] --> G
    G --> J["rustls ServerConfig.ignore_client_order"]
    J --> K["TLS1.2 客户端: 从配置中匹配"]
    J --> L["TLS1.3 客户端: 使用 Go 顺序的 TLS1.3 套件"]
    K --> M["协商 cipher 名称"]
    L --> M
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant A as 管理员/配置
    participant S as nats-server v2.15.4
    participant G as Go crypto/tls
    participant C as rustls 探测客户端
    A->>S: tls { cipher_suites: ["TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256"] }
    S->>S: parseCipher 精确名称；校验空列表/未知/insecure
    S->>G: tls.Config.CipherSuites = 配置 TLS1.2 列表
    C->>G: TLS1.2 ClientHello（仅 AES128 ECDSA）
    G-->>C: ServerHello，cipher=AES128 ECDSA
    C->>G: TLS1.2 ClientHello（仅 AES256 ECDSA）
    G-->>C: handshake_failure（配置只含 AES128）
    C->>G: TLS1.3 ClientHello
    G-->>C: TLS1.3 握手，使用 AES-GCM 优先默认套件
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant A as 管理员/配置
    participant S as nats-rs
    participant D as TlsCipherSuite/TlsConfig
    participant R as rustls ring provider
    participant C as rustls 探测客户端
    A->>S: tls { cipher_suites: ["TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256"] }
    S->>D: parse_tls_block 名称映射/校验
    D-->>S: Option<Vec<TlsCipherSuite>> + allow bool
    S->>R: build_tls：Go 顺序 TLS1.3/TLS1.2 列表
    S->>R: 配置 cipher_suites 时只过滤 TLS1.2
    S->>R: server_config.ignore_client_order = true
    C->>R: TLS1.2 仅 AES128 ECDSA
    R-->>C: 成功，协商配置套件
    C->>R: TLS1.2 仅 AES256 ECDSA
    R-->>C: 失败
    C->>R: TLS1.3
    R-->>C: 成功，使用 Go 顺序的 TLS1.3 套件
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成测试 `tls_cipher_suites_match_reference_nats_server`，
  使用自签名 ECDSA 服务器证书；每个 case 启动候选与官方 nats-server v2.15.4
  Windows 进程。官方 async-nats 0.53 连接验证普通 TLS 路径；实验性探测使用
  直接 rustls TLS1.2/TLS1.3 客户端（与 S62 相同的限制说明：async-nats 0.53
  无公开 cipher/version 选项，且其平台根证书路径在本机不可用）。
- 四个配置 case：
  - `cipher_ecdsa_aes128`：配置 `TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256`；
    TLS1.2 客户端仅提供 AES128 成功且协商该套件，仅提供 AES256 失败，TLS1.3 成功。
  - `cipher_ecdsa_aes256`：配置 AES256；TLS1.2 仅 AES256 成功，仅 AES128 失败，TLS1.3 成功。
  - `cipher_ecdsa_chacha`：配置 CHACHA20；TLS1.2 仅 CHACHA20 成功，仅 AES128 失败，TLS1.3 成功。
  - `cipher_tls13_name_only`：只配置 TLS1.3 名称 `TLS_AES_128_GCM_SHA256`；
    TLS1.2 失败（Go 忽略 TLS1.3 名称作为 TLS1.2 套件），TLS1.3 与 async-nats 成功。
- 合计 15 个 normalized events；候选与官方逐事件一致，包括 TLS1.3 协商出的
  AES128 与 TLS1.2 单套件成功/失败结果。
- 新增 lib 单元测试
  `config::tests::tls_cipher_suites_parse_supported_aead_suites_and_reject_unsupported`，
  覆盖默认 None/false、支持套件去重与顺序、空列表、未知名称、CBC、insecure
  未 allow/已 allow、非布尔 allow 标志和非数组 cipher_suites。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s461-runtime`，无 WSL/Kiri；结果：Rust
  **461 passed / 0 failed**，lib **66**，WebSocket **33**，参考差分
  **309 passed / 0 failed，884 normalized events**，67 场景 / 335 图。证据在
  `artifacts/verification/v0.432.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52194237377、标签 `v0.432.0` run
  52194245485 均 completed successfully；本机 release 构建 `nats-rs 0.432.0`
  （4,231,680 字节）。

## 7. 边界

- rustls ring 不支持 Go 的 4 个安全 CBC 套件和 12 个 insecure 套件；候选在配置
  解析阶段明确拒绝，不能像 Go 一样实际协商这些套件。`allow_insecure_cipher_suites:
  true` 仅在未列出 insecure 套件时有效；列出时会返回候选后端不支持错误。
- Go 默认 secure 列表包含 4 个 CBC，候选默认只包含 9 个 AEAD；因此客户端只
  提供 CBC 时官方可能成功而候选默认失败，属于已知差异。
- 套件偏好使用 Go 当前 AES-GCM 硬件优先路径的顺序；不动态检测无 AES 硬件时
  Go 的 CHACHA 优先顺序，也不支持 FIPS 分支。TLS1.2 只覆盖 rustls 支持的
  6 个 AEAD；未差分 RSA 证书下的 RSA 套件、多套件偏好、CBC/insecure 实际协商。
- `cipher_suites` 只影响 TLS1.2；TLS1.3 固定保留 3 个套件并按 Go AES-GCM
  顺序排列。`ignore_client_order` 使候选按服务端 preference 选择，与 Go 一致。
- `websocket.tls` 复用 builder，但本轮官方差分只覆盖 TCP 客户端监听；未实现
  `curve_preferences`、OCSP/CRL、TLS1.0/1.1、动态 reload 或 route/leaf/gateway/
  MQTT 的其他 TLS 组合。
- 其余 P0（官方 filestore、集群/复制、JWT/operator/多账户、完整协议/配置/
  热重载等）仍未完成；**1.0 未达到，多语言矩阵、集中重构、性能 A/B 后置门禁
  不启动**。
