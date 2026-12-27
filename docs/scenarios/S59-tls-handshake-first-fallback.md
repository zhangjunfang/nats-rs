# S59 TLS handshake_first auto/fallback 与首包等待

**范围**：v0.424.0。上游依据：`server/opts.go` 的 `parseTLS` 接受
`handshake_first`/`first`/`immediate` 为布尔或字符串（`true`/`on`、`false`/`off`、
`auto`/`auto_fallback`、Go duration）；`auto` 使用
`DEFAULT_TLS_HANDSHAKE_FIRST_FALLBACK_DELAY = 50ms`；`server/server.go` 的
`createClient` 在 `TLSHandshakeFirst` 时把 INFO 的 `TLSRequired` 置为 true，若
`TLSHandshakeFirstFallback > 0` 则在发送 INFO 前等待客户端数据：收到任意字节则进行
TLS 握手，超时则恢复原始 `TLSRequired`、重建 `infoBytes`、发送 INFO 并关闭
`tlsFirst` 标志，之后才进入 `allow_non_tls` 的首字节嗅探。上游 `Info.TLSAvailable`
在 `tls && !TLSRequired` 初始化，TLS-first 只覆盖 `TLSRequired`，不会清除
`TLSAvailable`。候选实现：`TlsConfig.handshake_first_fallback`、
`BuiltTls.handshake_first_fallback`、`info_bytes_at` 的 `tls_first_override` 参数、
`client_task` 的 fallback 首包等待与 INFO 重建；`info_bytes` 的异步 connect-info
路径不使用 TLS-first 覆盖。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置 tls { handshake_first: auto / 300ms }"] --> B["TLS 监听器先等待客户端数据"]
    B --> C{"fallback 延迟内收到任意字节?"}
    C -- "是（TLS-first 客户端立即发 ClientHello）" --> D["执行 TLS 握手，再发送 INFO"]
    D --> E["INFO: tls_required=true；allow_non_tls 时 tls_available=true"]
    C -- "否（legacy TLS 或明文客户端先等 INFO）" --> F["发送恢复原始 TLSRequired 的明文 INFO"]
    F --> G{"配置 allow_non_tls?"}
    G -- "是" --> H["嗅探首字节 0x16：TLS 或明文"]
    G -- "否" --> I["按 TLS 升级（legacy TLS 客户端）"]
    H --> J["进入 NATS 会话（发布/订阅/监控）"]
    I --> J
    E --> J
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["apply_config_text: tls.handshake_first"] --> B{"值类型"}
    B -- "bool" --> C["handshake_first=value, fallback=0"]
    B -- "true/on" --> D["handshake_first=true, fallback=0"]
    B -- "false/off" --> E["handshake_first=false, fallback=0"]
    B -- "auto/auto_fallback" --> F["handshake_first=true, fallback=50ms"]
    B -- "duration string" --> G["parse_duration; handshake_first=true, fallback=duration（负值按 0 处理）"]
    F --> H["BuiltTls.handshake_first_fallback"]
    G --> H
    H --> I["client_task: tls.handshake_first?"]
    I -- "否" --> J["发送 INFO；allow_non_tls 时首字节嗅探"]
    I -- "是且 fallback=0" --> K["直接 TLS accept，之后队列发送 INFO（tls_first_override=true）"]
    I -- "是且 fallback>0" --> L["timeout(fallback, TcpStream::peek)"]
    L -- "收到数据" --> K
    L -- "超时" --> M["info_bytes(..., tls_first_override=false) 重建 INFO"]
    M --> J
    J --> N{"allow_non_tls?"}
    N -- "是且首字节 0x16" --> O["TLS accept；used_tls=true"]
    N -- "否" --> O
    N -- "是且非 0x16" --> P["明文 split；used_tls=false"]
    O --> Q["pin 校验/peer cert；进入会话"]
    P --> Q
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["TlsConfig: handshake_first, handshake_first_fallback"] --> B["build_tls → BuiltTls"]
    B --> C["client_task 传输选择"]
    C --> D["fallback 等待结果"]
    D --> E["TLS-first 成功: info(tls_first_override=true)"]
    D --> F["fallback 超时: info(tls_first_override=false)"]
    E --> G["INFO JSON: tls_required / tls_available / tls_verify"]
    F --> G
    F --> H["allow_non_tls 嗅探"]
    H --> I["TLS stream 或 TcpStream split"]
    G --> J["run_client_session 队列 INFO"]
    I --> K["used_tls / peer_certificate / pinned_certs"]
    K --> J
    J --> L["/varz 等监控投影（不暴露 fallback 字段）"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as NATS 客户端
    participant S as nats-server v2.15.4
    C->>S: TCP 连接
    alt handshake_first 且 fallback > 0
        S->>S: ReadFull(4 bytes) 最长等待 fallback
        alt 收到数据 n > 0
            S->>C: TLS 服务端握手
            S->>C: INFO（TLSRequired=true；allow_non_tls 时 TLSAvailable=true）
        else 超时 n == 0
            S->>S: 恢复 orgInfoTLSReq 并重建 infoBytes
            S->>C: 明文 INFO（原始 TLSRequired/TLSAvailable）
            alt allow_non_tls
                S->>S: 以 TLSTimeout 嗅探首字节
            end
            alt 首字节 0x16 或 TLS 必需
                C->>S: ClientHello
                S->>S: TLS 握手
            else 明文
                C->>S: CONNECT/PING
            end
        end
    else handshake_first 且 fallback == 0
        S->>C: 先完成 TLS 握手，再发 INFO（TLSRequired=true）
    else 未启用 handshake_first
        S->>C: 明文 INFO
        S->>S: allow_non_tls 时嗅探首字节
    end
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant R as nats-rs client_task
    C->>R: TCP 连接
    alt handshake_first 且 handshake_first_fallback > 0
        R->>R: timeout(fallback, TcpStream::peek)
        alt 检查到数据
            R->>C: TLS accept（ClientHello 仍在 socket）
            R->>C: 握手后队列发送 INFO（tls_first_override=true）
        else 超时
            R->>R: info_bytes(..., tls_first_override=false)
            R->>C: 明文 INFO
            alt allow_non_tls
                R->>R: timeout(tls.timeout, peek 首字节)
            end
            alt TLS 路径
                C->>R: ClientHello
                R->>R: accept_client_tls
            else 明文
                C->>R: CONNECT/PING
            end
        end
    else handshake_first 且 fallback == 0
        R->>C: 先 accept_client_tls 再发送 INFO
    else 未启用 handshake_first
        R->>C: 明文 INFO
        R->>R: allow_non_tls 时 peek 首字节
    end
    R->>R: used_tls 时检查 pinned_certs，保存 peer_certificate
    R->>R: run_client_session，异步 connect-info INFO 使用 tls_first_override=false
```

## 对应关系

| 上游 nats-server v2.15.4 | nats-rs 实现 | 测试 |
| --- | --- | --- |
| `opts.go parseTLS` 的 `handshake_first`/`first`/`immediate` 布尔或字符串 | `src/config.rs parse_tls_block`：bool、on/off、auto/auto_fallback、duration、符号和非法值拒绝 | `tls_handshake_first_parses_auto_fallback_and_durations` |
| `DEFAULT_TLS_HANDSHAKE_FIRST_FALLBACK_DELAY = 50ms` | `auto`/`auto_fallback` 映射为 `Duration::from_millis(50)` | 配置单元测试 |
| `TLSHandshakeFirstFallback` 等待首包，收到数据走 TLS、超时恢复 INFO | `client_task` 的 `handshake_first_fallback` peek 等待；`info_bytes_at` 的 `tls_first_override` | `handshake_first_fallback_matches_reference_nats_server` |
| `tlsFirst` 设置 `TLSRequired=true` 但保留 `TLSAvailable` | `info_bytes_at` 的 TCP `tls_required`/`tls_available` 组合 | S58/S59 官方进程差分 |
| fallback 超时后重新生成 INFO 并进入 `allow_non_tls` 嗅探 | `send_info_before_tls` 路径与 `info_bytes(..., tls_first_override=false)` | S59 官方进程差分 |
| `TLSHandshakeFirstFallback` 不进入 varz | 候选同样不投影 fallback 字段 | 现有 `/varz` 断言 |

**已通过（v0.424.0，原生 Windows，无 WSL/Kiri；全新工作区 TEMP）**

- `tests/websocket.rs` 24→25 个集成测试：新增
  `handshake_first_fallback_matches_reference_nats_server`。同一配置
  `allow_non_tls: true`、`tls { handshake_first: auto }`，官方 async-nats 以
  `tls_first()` 连接、默认 `tls://`（等待 fallback 后升级）、`nats://` 明文连接，
  以及错误根 CA 的 TLS-first 连接；与官方 nats-server v2.15.4 Windows 进程比较
  4 个 normalized events：
  1. TLS-first 成功，INFO `tls_required=true`、`tls_available=true`；
  2. 默认 `tls://` 等待 fallback 超时后走 legacy TLS 成功，INFO
     `tls_required=false`、`tls_available=true`；
  3. 明文 `nats://` 等待 fallback 后成功，INFO `tls_required=false`、
     `tls_available=true`；
  4. TLS-first 使用错误根 CA 失败。
- 配置解析：`tls_handshake_first_parses_auto_fallback_and_durations` 覆盖
  bool、`on`/`off`、`auto`/`auto_fallback`（50ms）、`300ms`、`1.5s`、
  `+250ms`、`-250ms` 与非法字符串拒绝；`parse_duration` 支持 Go 风格小数单位。
- 计数：库单元 60→61、WebSocket 集成 24→25、总 Rust **448 passed / 0 failed**；
  参考差分 **301 passed / 0 failed，789 normalized events**（raw2 + official
  async-nats 299，S40–S325、S47–S59）；59 场景 / 295 图。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings`、
  `cargo build --release --locked` 通过；证据
  `artifacts/verification/v0.424.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52164977898、标签 `v0.424.0` run
  52164986605 均 completed successfully；本机 release 构建 `nats-rs 0.424.0`
  （4,144,128 字节）。

**明确未实现（不得宣称完整 TLS/传输 parity）**

- 仅 TCP 客户端监听器的 handshake-first fallback；WebSocket/MQTT/leaf/gateway
  的 TLS 握手顺序、`first` 的 leaf 远程语义未实现。
- PROXY protocol 前置嗅探仍未实现；fallback 使用 `peek` 检测任意首字节，未按
  上游先读 4 字节（对合法 TLS 握手行为等价）。
- TLS 版本/密码套件策略、OCSP/CRL、`verify_cert_and_check_known_urls`、动态 reload
  未实现；pin 仍仅全局 TCP。
- 负数或带符号的 duration 仅 `handshake_first` 按上游语义处理；其他 duration
  选项仍拒绝符号；Go duration 支持的纳秒以下精度被截断。
- JWT/operator/creds、完整 LDAP DN 映射、auth callout、proxy_required、官方
  filestore/集群/多账户、完整协议/配置/热重载仍未完成。

**结论**：`handshake_first` 的自动 fallback、显式时长解析、TLS-first/legacy TLS
共存、`allow_non_tls` 组合及 INFO `tls_required/tls_available` 语义已成为真实可用
子集，并通过官方 nats-server v2.15.4 Windows 进程 4 个事件差分；其他 listener、
PROXY protocol、高级 TLS 与更大 P0 仍未完成，**1.0 未达到，多语言矩阵、集中重构、
性能 A/B 后置门禁不启动**。
