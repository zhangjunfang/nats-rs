# S56 TLS verify optional 与 WebSocket INFO tls_verify

**范围**：v0.421.0。上游依据：`server/opts.go::parseTLS` 的 `verify: "optional"`
（`VerifyOptional=true`）与 `GenTLSConfig` 的 `tls.VerifyClientCertIfGiven`；
`verify`/`verify_and_map` 与 optional 不能同时启用；`server/client.go::generateClientInfoJSON`
只覆盖 WebSocket 的 `TLSRequired/TLSAvailable`，不覆盖 `TLSVerify`，所以 WebSocket INFO
的 `tls_verify` 仍来自服务器全局 TLS 验证配置。候选实现：
`TlsConfig.verify_optional`、`parse_tls_block` 的 `verify: "optional"`、`build_tls` 的
`WebPkiClientVerifier::allow_unauthenticated()`，以及 `info_bytes_at` 的全局 `tls_verify`
投影。

本场景实现客户端证书可选校验（客户端不提供证书也允许连接；提供证书时仍按 CA 校验）
与 WebSocket INFO 的全局 TLSVerify 语义；不实现 `verify_cert_and_check_known_urls`、
证书 pin/OCSP、证书到用户的自动映射（该功能由 `verify_and_map` 显式开启）。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置 tls { verify: \"optional\" }"] --> B["服务端 TLS：VerifyClientCertIfGiven"]
    B --> C["客户端连接"]
    C --> D{"是否提供客户端证书?"}
    D -- "否" --> E["允许 TLS 连接，进入 NATS CONNECT"]
    D -- "是" --> F["按 ca_file 校验证书链"]
    F -- "有效" --> E
    F -- "无效/不受信任" --> G["TLS 握手失败"]
    E --> H["若配置 verify_and_map 则额外映射用户；optional 本身不映射"]
    H --> I["全局 TLS verify true 时所有 INFO tls_verify=true；optional 时该字段不输出"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse_tls_block: verify"] --> B{"值类型"}
    B -- "bool true/false" --> C["verify_client 设置"]
    B -- "字符串 optional（忽略大小写）" --> D["verify_optional=true, verify_client=false"]
    C --> E["verify_and_map=true?"]
    E -- "是" --> F["verify_client=true；若与 optional 同时存在 → 配置错误"]
    E -- "否" --> G["继续"]
    D --> F
    F --> G
    G --> H["build_tls"]
    H --> I{"verify_client?"}
    I -- "是" --> J["WebPkiClientVerifier required"]
    I -- "否" --> K{"verify_optional?"}
    K -- "是" --> L["WebPkiClientVerifier.allow_unauthenticated()（必须 ca_file）"]
    K -- "否" --> M["with_no_client_auth"]
    J --> N["INFO tls_required 由 active TLS 决定；WS tls_available=true"]
    L --> N
    M --> N
    N --> O["INFO tls_verify 仅由全局 self.tls.verify_client 决定"]
    O --> P["WebSocket TLS 的 required/optional 不改变 INFO tls_verify"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph CFG["配置"]
      A["全局 tls.verify"] --> C["TlsConfig.verify_client/verify_optional"]
      B["websocket.tls.verify"] --> D["WebsocketConfig.tls.verify_client/verify_optional"]
    end
    subgraph TLS["TLS 数据路径"]
      C --> E["ServerShared.tls / TCP acceptor"]
      D --> F["ServerShared.websocket_tls / WS acceptor"]
      E --> G["TLS peer certificate（可选或无）"]
      F --> H["TLS peer certificate（可选或无）"]
      G --> I["ClientShared.peer_certificate（若有）"]
      H --> I
    end
    subgraph INFO["INFO 与监控"]
      E --> J["全局 TLSVerify 标志"]
      F --> K["WS TLS 标志：tls_required/tls_available"]
      J --> L["TCP/WS INFO tls_verify；/varz tls_verify"]
      K --> M["WS INFO host/port/tls_required/tls_available"]
    end
    I --> N["仅 verify_and_map 时进入 cert→user 映射"]
```

## 4. nats-server v2.15.4 时序图

```mermaid
sequenceDiagram
    participant A as 管理员
    participant P as opts.go parseTLS/GenTLSConfig
    participant T as TLS listener
    participant C as 客户端
    participant I as generateClientInfoJSON
    A->>P: tls { verify: "optional"; ca_file }
    P->>P: VerifyOptional=true → ClientAuth=tls.VerifyClientCertIfGiven
    P->>P: 若 Verify 与 VerifyOptional 同时为真 → 配置错误
    C->>T: TLS ClientHello（可无客户端证书）
    T->>T: 无证书放行；有证书则按 CA 校验，无效拒绝
    T-->>C: TLS established
    C->>I: CONNECT + 初始/异步 INFO
    I->>I: 全局 Info.TLSVerify 保留；WebSocket 只覆盖 TLSRequired/TLSAvailable/host/port
    I-->>C: optional 全局 verify 时 tls_verify 不输出
```

## 5. nats-rs v0.421.0 时序图

```mermaid
sequenceDiagram
    participant C as 官方 async-nats 客户端
    participant P as config.rs parse_tls_block
    participant T as tls.rs build_tls
    participant S as server.rs info_bytes_at
    participant M as /varz
    C->>P: 配置 tls { verify: "optional" / true }
    P->>P: verify_optional/verify_client/verify_and_map 冲突校验
    P->>T: TlsConfig
    T->>T: required → WebPki required；optional → allow_unauthenticated；none → no_client_auth
    C->>T: TCP 或 WSS，连接时选择是否携带客户端证书
    T-->>C: 无证书在 optional 放行；有效证书成功；无效证书握手失败
    C->>S: 初始 INFO / 首次 PONG 后的异步 INFO
    S-->>C: tls_required/tls_available 取当前传输 TLS；tls_verify 取全局 TLS
    M->>M: varz.tls_verify 仅反映全局 required verify
```

## 6. 上游 → Rust 对应关系

| 上游 nats-server v2.15.4 | 候选 nats-rs v0.421.0 | 说明 |
|---|---|---|
| `opts.go::parseTLS` 的 `verify: "optional"` / `VerifyOptional` | `TlsConfig.verify_optional` + `parse_tls_block` | 支持不区分大小写的 `"optional"`；可选模式设置 `verify_client=false`、`verify_optional=true`；bool `verify` 仍支持 |
| `verify` 与 `verify_and_map`/required 的冲突校验 | `parse_tls_block` 与 `build_tls` 双重拒绝 | 同一配置同时要求 required 与 optional 返回 `cannot enable both required and optional client certificate verification` |
| `GenTLSConfig` 的 `VerifyClientCertIfGiven` | `build_tls` 的 `WebPkiClientVerifier.allow_unauthenticated()` | optional 仍要求 `ca_file`；无证书放行，提供的证书必须通过 CA 校验；无效/不受信任证书导致 TLS 失败 |
| `generateClientInfoJSON` 不覆盖 `TLSVerify` | `info_bytes_at` 的 `tls_verify` | `tls_required/tls_available` 由当前 TCP/WS TLS 决定；`tls_verify` 始终来自全局 `ServerShared.tls.verify_client`，WebSocket TLS 的 required/optional 不影响该字段 |
| `monitor.go::Varz` 的 `TLSVerify` | `varz_json` 的 `tls_verify` | optional 时 JSON 省略（false），全局 required verify 时输出 true |

## 7. 测试证据与边界

**已通过（v0.421.0，原生 Windows，无 WSL/Kiri；全新工作区 TEMP）**

- `tests/websocket.rs` 21→22 个集成测试：
  `tls_optional_verify_and_monitor_match_reference_nats_server` 使用同一 CA、服务器证书、有效客户端证书和 rogue 自签客户端证书，跑两种配置模式：
  1. `global_optional_websocket_required`：全局 TCP 为 optional，WebSocket TLS 为 required；TCP 无证书成功、有效证书成功、rogue 失败；WSS 无证书失败、有效证书成功、rogue 失败。
  2. `global_required_websocket_optional`：全局 TCP 为 required，WebSocket TLS 为 optional；TCP 无证书失败、有效证书成功、rogue 失败；WSS 无证书成功、有效证书成功、rogue 失败。
  每种模式还比较 `/varz` 的 `tls_required=true` 与全局 `tls_verify`（optional 模式省略/false，required 模式 true）。两种模式共 **14 个 normalized events**，全部与官方 nats-server v2.15.4 Windows 进程一致。
- 单元测试/解析：`websocket_block_parses_supported_subset_and_rejects_unsupported_fields` 增加 `verify: "optional"` 解析、`verify_optional=true`/`verify_client=false` 断言，以及 optional 与 verify_and_map 冲突拒绝。
- 计数：库单元 60、WebSocket 集成 21→22、总 Rust **444 passed / 0 failed**；参考差分 **298 passed / 0 failed，774 normalized events**（raw2 + official async-nats 296，S40–S325、S47–S56）；56 场景 / 280 图。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings`、`cargo build --release --locked` 通过；证据 `artifacts/verification/v0.421.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52158166444、标签 `v0.421.0` run 52158173992 均 completed successfully；本机 release 构建 `nats-rs 0.421.0`（4,120,064 字节）。

**明确未实现（不得宣称完整 TLS 验证 parity）**

- `verify_cert_and_check_known_urls`、证书固定 pin、OCSP/CRL、`insecure`、`allow_non_tls`、TLS 版本/密码套件策略未实现。
- `verify: "optional"` 仅校验客户端证书链；不会自动把证书身份映射到用户；用户映射仍必须显式启用 `verify_and_map`（required）。
- 未实现 TLSMap 的 LDAP DN Equal/RDN 重排、完整 subject 多形式、JWT/operator 证书路径、MQTT/leaf 的 optional 验证。
- WebSocket INFO 的 `tls_verify` 全局语义已对齐；但未覆盖 cluster/lame-duck/async INFO 中所有上游字段。
- JWT/operator/creds、TLSMap 其他传输、auth callout、proxy_required、官方 filestore/集群/多账户、配置热重载仍未完成。

**结论**：`verify: "optional"` 的客户端证书可选校验、required/optional 冲突校验、TCP/WSS 连接矩阵与 `/varz`/INFO 的全局 `tls_verify` 语义已成为真实可用子集，并通过官方 nats-server v2.15.4 Windows 进程 14 个事件差分；高级 TLS、JWT/operator/其他传输与持久化仍缺失，**1.0 未达到，多语言矩阵、集中重构、性能 A/B 后置门禁不启动**。
