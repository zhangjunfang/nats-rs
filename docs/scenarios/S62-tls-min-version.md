# S62 TLS min_version 协议版本下限

**范围**：v0.427.0。上游依据：`server/opts.go` 的 `parseTLS` 在 `min_version`
分支调用 `parseTLSVersion`，只接受字符串并交给 `tlsVersionFromString` 映射
`"1.0"`/`"1.1"`/`"1.2"`/`"1.3"`；`parseTLSVersion` 对小于 TLS 1.2 的结果返回
`unsupported TLS version`，未知字符串返回 `unknown version`，非字符串返回
`'min_version' wrong type`。`tc.MinVersion` 在 `buildTLSConfig` 中仅大于 0 时写入
`tls.Config.MinVersion`；未配置时使用 Go `crypto/tls` 默认下限（TLS 1.2）。候选实现：
`TlsConfig.min_version: Option<TlsMinVersion>`；`parse_tls_block` 只接受字符串
`"1.2"`/`"1.3"`，对 `"1.0"`/`"1.1"`/未知版本/非字符串报错；`build_tls` 用
`RustlsServerConfig::builder_with_provider(...).with_protocol_versions(...)`：
`Tls13` 时仅 `TLS13`，其余（`Tls12` 或未配置）为 `[TLS12, TLS13]`。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置 tls { min_version: \"1.3\" }"] --> B["服务器只接受 TLS 1.3"]
    A2["管理员配置 min_version: \"1.2\" 或省略"] --> B2["服务器接受 TLS 1.2 与 TLS 1.3"]
    B --> C["客户端发起 TLS 握手"]
    B2 --> C
    C --> D{"客户端支持的协议版本与服务端下限相交?"}
    D -- "是" --> E["握手成功，进入 NATS INFO/CONNECT"]
    D -- "否（如仅 1.2 客户端对 min=1.3）" --> F["握手失败，连接不可用"]
    E --> G["发布/订阅/监控正常"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse_tls_block: min_version"] --> B{"值类型是字符串?"}
    B -- "否" --> C["报错 'tls.min_version must be a string'"]
    B -- "是" --> D{"字符串值"}
    D -- "\"1.2\"" --> E["Some(TlsMinVersion::Tls12)"]
    D -- "\"1.3\"" --> F["Some(TlsMinVersion::Tls13)"]
    D -- "\"1.0\"/\"1.1\"" --> G["报错 unsupported TLS version"]
    D -- "其他" --> H["报错 unknown version"]
    E --> I["build_tls: versions = [TLS12, TLS13]"]
    F --> J["build_tls: versions = [TLS13]"]
    K["min_version 缺失"] --> L["None → versions = [TLS12, TLS13]（Go/rustls 默认下限 TLS1.2）"]
    I --> M["TlsAcceptor 只按所选协议版本握手"]
    J --> M
    L --> M
    M --> N{"ClientHello 版本可协商?"}
    N -- "是" --> O["TLS 握手成功"]
    N -- "否" --> P["protocol version alert / 握手失败"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["配置文本 min_version"] --> B["TlsConfig.min_version: Option<TlsMinVersion>"]
    B --> C["build_tls"]
    C --> D["rustls ServerConfig with_protocol_versions"]
    D --> E["BuiltTls.acceptor"]
    F["客户端 ClientHello supported_versions"] --> E
    E --> G{"交集非空?"}
    G -- "是" --> H["TLS ServerHello/Finished；INFO 后 CONNECT"]
    G -- "否" --> I["握手错误，无 NATS 会话"]
    J["upstream tc.MinVersion"] --> K["Go tls.Config.MinVersion"]
    K --> E
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C12 as TLS1.2-only 客户端
    participant C13 as TLS1.3 客户端
    participant S as nats-server v2.15.4（min_version: "1.3"）
    S->>C12: TCP accept（默认先发明文 INFO）
    C12->>S: ClientHello supported_versions=[TLS1.2]
    S->>S: tls.Config.MinVersion=TLS1.3 拒绝
    S->>C12: alert protocol_version / 关闭
    S->>C13: TCP accept + 明文 INFO
    C13->>S: ClientHello supported_versions=[TLS1.3]
    S->>C13: ServerHello/Certificate/Finished（TLS1.3）
    C13->>S: CONNECT/PING（TLS 内）
    S->>C13: INFO/CONNECT 响应
    Note over S: min_version 未配置或 "1.2" 时 TLS1.2 客户端握手成功
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C12 as rustls TLS1.2-only 探测客户端
    participant C13 as rustls TLS1.3 探测客户端
    participant R as nats-rs（min_version: "1.3"）
    R->>C12: TCP accept（明文 INFO）
    C12->>R: ClientHello supported_versions=[TLS1.2]
    R->>R: ServerConfig protocol_versions=[TLS13]
    R->>C12: protocol version 错误 / 握手失败
    R->>C13: TCP accept + 明文 INFO
    C13->>R: ClientHello supported_versions=[TLS1.3]
    R->>C13: TLS1.3 ServerHello/Certificate/Finished
    C13->>R: TLS 握手完成
    Note over R: min_version None/"1.2" 时 versions=[TLS12,TLS13]；官方 async-nats 标准客户端在三种配置下均连接成功
```

## 对应关系

| 上游 nats-server v2.15.4 | nats-rs 实现 | 测试 |
| --- | --- | --- |
| `opts.go parseTLS` 的 `min_version`（仅字符串） | `parse_tls_block` 的 `"min_version"` 分支 | `tls_min_version_parses_supported_versions_and_rejects_older` |
| `tlsVersionFromString` 的 `"1.0"`/`"1.1"`/`"1.2"`/`"1.3"` 映射 | `"1.2"`/`"1.3"` 映射为 `TlsMinVersion`；`"1.0"`/`"1.1"` 报不支持 | 配置单元测试 |
| `parseTLSVersion` 拒绝 `< TLS1.2` | 候选拒绝 `"1.0"`/`"1.1"`/`"1.4"`/`"TLS1.2"`/空串与非字符串 | 配置单元测试 |
| `buildTLSConfig` 的 `config.MinVersion` | `build_tls` 的 `with_protocol_versions` | 官方差分（9 events） |
| 未配置时 Go 默认 TLS1.2 下限 | 未配置时 `[TLS12, TLS13]` | 官方差分 default_versions 用例 |
| `min_version: "1.3"` 拒绝 TLS1.2 | 仅 `TLS13` | 官方差分 + rustls 探测 |
| `min_version: "1.2"` 接受 TLS1.2/1.3 | `[TLS12, TLS13]` | 官方差分 |
| WebSocket 专属 `websocket.tls` 经同一 `parseTLS` 支持 min_version | `websocket.tls` 复用 `TlsConfig`/`build_tls`，因此同样接受该字段 | 仅代码路径；官方差分覆盖 TCP 客户端端口 |

**已通过（v0.427.0，原生 Windows，无 WSL/Kiri；全新工作区 TEMP）**

- `tests/websocket.rs` 27→28 个集成测试：新增
  `tls_min_version_matches_reference_nats_server`。三种配置：
  `min_version: "1.3"`、`min_version: "1.2"`、未配置 `default_versions`。
  每种配置分别启动候选与官方 nats-server v2.15.4 Windows 进程，执行：
  1. 官方 async-nats 标准客户端 `tls://` 连接成功，INFO `tls_required=true`；
  2. 直接 rustls TLS1.2-only 探测握手；
  3. 直接 rustls TLS1.3-only 探测握手。
  与官方进程比较 **9 个 normalized events**：`min13` 的 TLS1.2 探测失败、
  TLS1.3 探测成功；`min12` 与 default 的 TLS1.2、TLS1.3 探测均成功；标准客户端
  在三种配置下均成功。
- 说明：async-nats 0.53 的官方连接器没有公开的 min/max TLS 版本选项；其
  `tls_client_config()` 路径还会预先加载平台根证书，在本机账户下因 Windows
  “当前用户证书存储”拒绝访问（os error 5）而不可用。因此版本探测使用直接 rustls
  `TlsConnector`，NATS 实际连接仍由官方 async-nats 完成；探测只观察握手是否成功，
  不发送 NATS 命令。
- 配置单元测试：`tls_min_version_parses_supported_versions_and_rejects_older`
  覆盖 `"1.2"`/`"1.3"` 解析、`"1.0"`/`"1.1"`/`"1.4"`/`"TLS1.2"`/空串与非字符串拒绝。
- 计数：库单元 63→64、WebSocket 集成 27→28、总 Rust **454 passed / 0 failed**；
  参考差分 **304 passed / 0 failed，825 normalized events**（raw2 + official
  async-nats 302，S40–S325、S47–S62）；62 场景 / 310 图。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings`、
  `cargo build --release --locked` 通过；证据
  `artifacts/verification/v0.427.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52175884081、标签 `v0.427.0` run
  52175891069 均 completed successfully；本机 release 构建 `nats-rs 0.427.0`
  （4,164,096 字节）。

**明确未实现（不得宣称完整 TLS parity）**

- 仅 `min_version` 的 `"1.2"`/`"1.3"` 下限；未实现 `cipher_suites`、
  `curve_preferences`、`allow_insecure_cipher_suites`、`min_version` 动态 reload、
  `max_version`（上游无此配置项）等；rustls 不支持 TLS1.0/1.1，候选按上游拒绝配置。
- WebSocket 专属 `websocket.tls.min_version` 复用同一 builder 但未单独官方差分；
  route/leaf/gateway/MQTT TLS 未实现；OCSP/CRL、`verify_cert_and_check_known_urls`、
  pin 动态 reload 未实现。
- 默认 TLS 版本下限与 Go 的默认值一致（TLS1.2），但 TLS1.2 套件、ALPN、扩展行为
  由 rustls 决定，不保证与 Go `crypto/tls` 的握手字节/cipher 顺序完全相同。
- 其余 P0（官方 filestore、集群/复制、JWT/operator/多账户、完整协议/配置/热重载等）
  仍未完成。

**结论**：`min_version` 的配置解析、`"1.2"`/`"1.3"` 下限限制、未配置默认值与
TLS1.2/1.3 握手行为已成为真实可用子集，并通过官方 nats-server v2.15.4 Windows 进程
9 个事件差分；高级 TLS 策略、WebSocket 专项差分与更大 P0 仍未完成，**1.0 未达到，
多语言矩阵、集中重构、性能 A/B 后置门禁不启动**。
