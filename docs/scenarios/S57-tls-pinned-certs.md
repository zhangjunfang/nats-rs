# S57 TLS pinned_certs 证书公钥固定

**范围**：v0.422.0。上游依据：`server/opts.go::parseTLS` 的 `pinned_certs`
（64 位十六进制列表，转小写）、`server/server.go::validatePinnedCerts`、
`server/auth.go::matchesPinnedCert`（对客户端证书 DER `SubjectPublicKeyInfo` 做
SHA256 并检查 key ID）以及 `server/client.go::doTLSHandshake` 对客户端 TLS 握手的
pin 检查。`server/websocket.go` 解析并校验 `Websocket.TLSPinnedCerts`，`monitor.go`
将其投影到 `/varz.websocket.tls_pinned_certs`；实测 official nats-server v2.15.4
对入站 WSS 握手并不调用 `matchesPinnedCert`。候选实现：
`TlsConfig.pinned_certs`、`parse_tls_block`、`tls::pinned_certificate_matches`、
`ServerShared.tls.pinned_certs` 的 TCP 检查与 `websocket_varz_json` 投影。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置 tls.pinned_certs（SPKI SHA256 十六进制列表）"] --> B["启动解析并校验 64 位十六进制"]
    B --> C["TCP TLS 握手后获取第一张客户端证书"]
    C --> D{"证书 SPKI SHA256 命中 pin 集合?"}
    D -- "是" --> E["TCP 连接继续进入 NATS 会话"]
    D -- "否/无证书" --> F["连接关闭（认证前/INFO 之后的握手阶段）"]
    G["websocket.tls.pinned_certs"] --> H["/varz.websocket.tls_pinned_certs 投影"]
    H --> I["v2.15.4 入站 WSS 不执行 pin 检查；候选保持一致"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse_tls_block: pinned_certs"] --> B{"值为 array?"}
    B -- "否" --> X["配置错误"]
    B -- "是" --> C["逐项转小写、去重"]
    C --> D{"长度 64 且全部为十六进制?"}
    D -- "否" --> X
    D -- "是" --> E["TlsConfig.pinned_certs"]
    E --> F["build_tls 保存到 BuiltTls / ServerShared"]
    G["TCP client_task: TLS accept"] --> H["保存 peer_certificate（第一张）"]
    H --> I["pinned_certificate_matches(pins, DER)"]
    I --> J{"pins 为空?"}
    J -- "是" --> K["通过"]
    J -- "否" --> L{"有证书且 SPKI SHA256 在集合?"}
    L -- "是" --> K
    L -- "否" --> M["remove_client_record 并关闭连接"]
    N["WebSocket client_task: TLS accept"] --> O["保存 peer_certificate 用于 verify_and_map"]
    O --> P["v2.15.4 不调用 matchesPinnedCert；候选不检查 WS pin"]
    Q["websocket_varz_json"] --> R{"websocket.tls.pinned_certs 非空?"}
    R -- "是" --> S["输出 tls_pinned_certs 数组"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph CFG["配置"]
      A["tls.pinned_certs 数组"] --> B["小写 64 hex 列表"]
      C["websocket.tls.pinned_certs 数组"] --> D["WebSocket TLS pin 列表"]
    end
    subgraph TCP["TCP 数据路径"]
      B --> E["BuiltTls.pinned_certs / ServerShared.tls"]
      F["TLS peer cert DER SPKI"] --> G["SHA256 → hex key ID"]
      E --> H["pinned_certificate_matches"]
      G --> H
      H --> I{"命中?"}
      I -- "是" --> J["继续 CONNECT"]
      I -- "否" --> K["关闭"]
    end
    subgraph WS["WSS 与监控"]
      D --> L["WebSocket TLS pin 列表"]
      L --> M["/varz.websocket.tls_pinned_certs"]
      L -. "v2.15.4 入站 WS 未执行" .-> N["WSS 证书验证仅按 CA/verify 规则"]
    end
```

## 4. nats-server v2.15.4 时序图

```mermaid
sequenceDiagram
    participant A as 管理员
    participant P as opts.go parseTLS
    participant T as TCP TLS listener
    participant C as client.go doTLSHandshake
    participant W as websocket.go startWebsocketServer
    participant V as monitor.go
    A->>P: tls { verify:true; ca_file; pinned_certs:[hash] }
    P->>P: validate 64 hex → TLSPinnedCerts map
    A->>P: websocket { tls { pinned_certs:[hash] } }
    P->>W: 解析/校验 Websocket.TLSPinnedCerts
    C->>T: TCP TLS ClientHello + 客户端证书
    T->>T: CA 校验（verify）
    C->>C: matchesPinnedCert：SHA256(SPKI) 命中?
    alt TCP pin 命中
      C-->>T: 进入 NATS 会话
    else pin 不命中或无证书
      C-->>T: 关闭连接
    end
    V->>V: Varz.Websocket.TLSPinnedCerts = getPinnedCertsAsSlice
    Note over W,V: 入站 WSS 的 HTTP/TLS 握手没有 matchesPinnedCert 调用；pinned_certs 仅解析、校验和投影
```

## 5. nats-rs v0.422.0 时序图

```mermaid
sequenceDiagram
    participant A as 管理员
    participant P as config.rs parse_tls_block
    participant T as server.rs TLS accept
    participant C as client_task
    participant W as websocket_client_task
    participant V as websocket_varz_json
    A->>P: 全局/WebSocket tls pinned_certs
    P->>P: array、64 hex、小写、去重校验
    P->>T: TlsConfig.pinned_certs
    A->>C: TCP + 客户端证书
    T->>C: TLS accept 成功，读取第一张 peer cert
    C->>C: pinned_certificate_matches(global pins, DER)
    alt 全局 pin 命中
      C-->>A: 认证/发布订阅继续
    else 不命中或无证书
      C-->>A: remove_client_record + close
    end
    A->>W: WSS + 客户端证书
    T->>W: WebSocket TLS accept（verify 规则）
    W->>W: 保存 peer cert 供 verify_and_map 使用；不执行 pinned_certs 检查
    V->>V: websocket.tls.pinned_certs → /varz tls_pinned_certs
```

## 6. 上游 → Rust 对应关系

| 上游 nats-server v2.15.4 | 候选 nats-rs v0.422.0 | 说明 |
|---|---|---|
| `parseTLS` 的 `pinned_certs` 与 `validatePinnedCerts` | `parse_tls_block` 的 `pinned_certs` | 仅接受数组；每项必须为 64 位十六进制，转小写并去重；非法值报错 |
| `auth.go::matchesPinnedCert` | `tls::pinned_certificate_matches` | 读取第一张 peer cert 的 DER `SubjectPublicKeyInfo`，SHA256 后转小写 hex 与列表比较；空列表不做限制；无证书或无法解析视为失败 |
| `client.go::doTLSHandshake` 的 pin 检查 | `server.rs::client_task` TLS accept 后 | 仅全局 TCP TLS 连接执行；pin 失败关闭连接且不进入会话；pin 检查不依赖 `verify` 是否启用（客户端证书必须存在） |
| `websocket.go` 解析/校验但无入站 WSS pin 检查 | `websocket_client_task` 不做 pin 检查 | 与 official nats-server v2.15.4 实测一致；候选不擅自扩大安全行为，避免与官方差分不一致 |
| `monitor.go::WebsocketOptsVarz.TLSPinnedCerts` | `websocket_varz_json` 的 `tls_pinned_certs` | `websocket.tls.pinned_certs` 非空时输出数组；单个 pin 的差分值稳定 |

## 7. 测试证据与边界

**已通过（v0.422.0，原生 Windows，无 WSL/Kiri；全新工作区 TEMP）**

- `tests/websocket.rs` 22→23 个集成测试：
  `tls_pinned_certificates_match_reference_nats_server` 使用 CA、服务器证书、alice/bob 客户端证书（email SAN），计算 alice/bob 证书 SPKI SHA256，配置全局 `pinned_certs=[alice_pin]`、WebSocket `pinned_certs=[bob_pin]`，执行官方 async-nats TCP/WSS 连接并与官方 nats-server v2.15.4 进程比较 **7 个 normalized events**：
  1. TCP alice 证书命中 pin：成功；
  2. TCP bob 证书 CA 有效但不在全局 pin 集合：失败；
  3. TCP 无客户端证书：失败；
  4. WSS alice 证书（WebSocket pin 为 bob）：成功；
  5. WSS bob 证书：成功；
  6. WSS 无客户端证书：失败（verify required）；
  7. `/varz`：`websocket.tls_pinned_certs` 为 `[bob_pin]`、顶层 `tls_verify=true`。
- 单元测试/解析：`tls_block_parses_supported_subset_and_rejects_unsupported_fields` 增加大写 pin 归一断言与非法 pin 拒绝。
- 计数：库单元 60、WebSocket 集成 22→23、总 Rust **445 passed / 0 failed**；参考差分 **299 passed / 0 failed，781 normalized events**（raw2 + official async-nats 297，S40–S325、S47–S57）；57 场景 / 285 图。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings`、`cargo build --release --locked` 通过；证据 `artifacts/verification/v0.422.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52160348682、标签 `v0.422.0` run 52160356861 均 completed successfully；本机 release 构建 `nats-rs 0.422.0`（4,137,984 字节）。

**明确未实现（不得宣称完整 TLS 固定证书 parity）**

- 仅第一张客户端证书的 SPKI SHA256；不支持按 CA 链中中间证书、多个 peer cert 或证书撤销状态进行固定。
- WebSocket 入站 `pinned_certs` 仅解析/校验/varz，按 upstream v2.15.4 实测不执行；这是上游行为差异，不应被误读为候选额外支持 WS pin 强制。
- `verify_cert_and_check_known_urls`、OCSP/CRL、证书 pin 的动态 reload、JWT/operator 证书身份、MQTT/leaf pin 路径未实现。
- 仅单节点 TCP/WebSocket；TLS 高级策略、auth callout、proxy_required、官方 filestore/集群、配置热重载仍未完成。

**结论**：全局 TCP TLS 的 SPKI `pinned_certs` 校验、配置校验以及 WebSocket `tls_pinned_certs` 的 `/varz` 投影已成为真实可用子集，并通过官方 nats-server v2.15.4 Windows 进程 7 个事件差分；入站 WSS pin 按上游实测不强制执行，其他 TLS/认证/持久化仍缺失，**1.0 未达到，多语言矩阵、集中重构、性能 A/B 后置门禁不启动**。
