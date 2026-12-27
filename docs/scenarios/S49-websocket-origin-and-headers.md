# S49 WebSocket Origin 校验与自定义响应头

**范围**：v0.414.0 的 WebSocket 配置安全子集。上游依据为
`server/websocket.go` 的 `checkOrigin`、`wsGetHostAndPort`、`wsSetHeadersOptions`、
`wsUpgrade`（101 响应 rawHeaders 与 403 `wsReturnHTTPError`）、`validateWebsocketOptions`
和 `server/opts.go` 的 `parseWebsocket`（`same_origin`、`allowed_origins` 家族、`headers`）。
候选实现位于 `src/config.rs`（`WebsocketConfig`/`parse_websocket_block`）与
`src/websocket.rs`（`Origin`、`UpgradeOptions::check_origin`、`validate_websocket_options`、
`upgrade_options`、`handshake` 403/101 分支）。

本场景只覆盖握手阶段 Origin 允许/拒绝和 101 响应头；不包含 WebSocket 专属认证、
cookie、JWT、permessage-deflate 压缩或监控投影。

## 1. 业务流程图

```mermaid
flowchart LR
    A["运维配置 websocket { same_origin, allowed_origins, headers }"] --> B["启动前校验 origins 语法与 headers 黑名单"]
    B -- "非法" --> X1["Server::start 返回 InvalidInput，不启动"]
    B -- "合法" --> C["握手时读取 Origin / Sec-Websocket-Origin"]
    C --> D{"Origin 缺失?"}
    D -- "是" --> P["按上游行为直接允许（不检查列表）"]
    D -- "否" --> E{"same_origin 开启?"}
    E -- "是" --> F{"Origin 的 scheme/host/port 与请求 Host 一致?"}
    F -- "否" --> X2["403 Forbidden + Sec-Websocket-Version: 13"]
    F -- "是" --> G{"allowed_origins 非空?"}
    E -- "否" --> G
    G -- "是" --> H{"Origin 在允许列表?"}
    H -- "否" --> X2
    H -- "是" --> P
    G -- "否" --> P
    P --> I["101 Switching Protocols"]
    I --> J["写入配置的自定义 headers（禁止 Host/Connection/Upgrade/Content-Length/Nats-No-Masking/Sec-WebSocket-*）"]
    J --> K["官方 async-nats 等正常 WebSocket 连接继续"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse_websocket_block"] --> B["same_origin: bool"]
    A --> C["allowed_origins 字符串或字符串数组 → Vec<String>（去重不处理）"]
    A --> D["headers map → Vec<(name,value)>；同名键（忽略大小写）后值覆盖前值"]
    B --> E["validate_websocket_options（port != 0 时启动检查）"]
    C --> E
    D --> E
    E --> F{"每个 allowed origin 解析为 http/https + host + port?"}
    F -- "否" --> X1["unable to parse allowed origin ..."]
    F -- "是" --> G{"header name 是 RFC token 且不在禁止列表?"}
    G -- "否" --> X2["websocket: invalid header ...（或 Sec-WebSocket- 前缀错误）"]
    G -- "是" --> H{"header value 不含 CR/LF?"}
    H -- "否" --> X3["websocket: invalid header ... value"]
    H -- "是" --> I["绑定监听；每连接构造 UpgradeOptions（含 tls 标记）"]
    I --> J["handshake 校验 GET/Host/Upgrade/Key/Version 后调用 check_origin"]
    J --> K{"same_origin 或 allowed_origins 非空?"}
    K -- "否" --> Y["跳过 Origin 校验"]
    K -- "是" --> L["取 Origin；缺失则直接通过（即使配置了 allowed_origins）"]
    L --> M["parse_origin_url：分离 scheme://authority[/path]，默认端口 http=80/https=443"]
    M --> N["parse_host_header：按 tls 选择默认 443/80；host 小写，支持 IPv6 方括号"]
    N --> O{"same_origin 比较相等?"}
    O -- "否" --> Z["403；不写自定义 headers"]
    O -- "是" --> P{"allowed list 包含该 origin?"}
    P -- "否" --> Z
    P -- "是/列表为空" --> Q["101：标准头 + Nats-No-Masking（可选）+ 自定义 headers"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph CFG["配置数据"]
      A["websocket.same_origin bool"] --> G["UpgradeOptions"]
      B["allowed_origins: Vec<String>"] --> C["parse_origin_url → Origin{https,host,port}"]
      C --> G
      D["headers: Vec<(name,value)>"] --> E["validate_websocket_options<br/>token/黑名单/CRLF 检查"]
      E --> G
      F["tls 是否配置"] --> G
    end
    H["HTTP 请求头 Origin / Sec-Websocket-Origin / Host"] --> I["check_origin"]
    G --> I
    I --> J{"通过?"}
    J -- "否" --> K["HTTP 403 Forbidden<br/>Sec-Websocket-Version: 13<br/>Content-Type: text/plain; charset=utf-8"]
    J -- "是" --> L["HTTP 101 Switching Protocols<br/>Upgrade/Connection/Sec-WebSocket-Accept"]
    G --> M["response_headers"] --> L
    L --> N["WebSocket 帧/NATS 会话（后续 S47 路径）"]
```

## 4. nats-server v2.15.4 时序图

```mermaid
sequenceDiagram
    participant C as 原始 WebSocket 客户端 (Rust 测试)
    participant H as Go net/http Server
    participant W as server/websocket.go
    participant V as validateWebsocketOptions / parseWebsocket
    V->>V: same_origin / allowed_origins(url.ParseRequestURI, scheme=http/https, host, port) / headers 黑名单
    C->>H: GET / Upgrade:websocket + Origin + Host + Sec-WebSocket-Key/Version
    H->>W: Handler("/") → wsUpgrade(w,r)
    W->>W: GET/Host/Upgrade/Connection/Key(16B)/Version 13
    alt checkOrigin 启用且 Origin 非空
      W->>W: url.ParseRequestURI(origin)；wsGetHostAndPort(scheme, origin.Host)
      alt same_origin
        W->>W: wsGetHostAndPort(r.TLS != nil, r.Host)；比较 host/port/scheme
        Note over W: 不一致 → error "not same origin"
      end
      alt allowed_origins 非空
        W->>W: 按 host 查 allowed map；比较 scheme 与 port
        Note over W: 不在列表 → error "not in the allowed list"
      end
    end
    alt 校验失败
      W-->>C: 403 Forbidden；Sec-Websocket-Version:13；Content-Type:text/plain
      Note over W: 不写配置的自定义 headers
    else 通过
      W->>W: Hijack；拼 101 响应头 + wsAcceptKey + rawHeaders(headers map)
      W-->>C: 101 Switching Protocols + 自定义 headers
    end
    Note over W: HTTP 错误响应由 http.Error 生成，未显式写 Connection: close
```

## 5. nats-rs v0.414.0 时序图

```mermaid
sequenceDiagram
    participant C as 原始 WebSocket 客户端 (Rust 测试)
    participant S as server.rs RunningServer::start / websocket_client_task
    participant W as websocket.rs
    participant G as config.rs
    S->>G: parse_websocket_block：same_origin/allowed_origins/headers
    S->>W: validate_websocket_options(websocket)
    W-->>S: Ok / Err(InvalidInput)
    S->>S: 绑定 websocket 监听器 + TLS/握手超时
    C->>S: TCP/TLS 连接 + HTTP GET/Origin/Host/Key/Version
    S->>W: upgrade_options(config, tls) → parse_origin_url / response_headers
    S->>W: upgrade(read, write, options)
    W->>W: 基本头校验 → check_origin(headers)
    alt Origin 不通过
      W->>W: send_http_error(403)：状态行 + Sec-Websocket-Version + Content-Type + X-Content-Type-Options + Content-Length
      W-->>C: 403 Forbidden，无自定义 headers，关闭
    else 通过
      W->>W: 计算 Sec-WebSocket-Accept + 追加 response_headers
      W-->>C: 101 Switching Protocols + 标准头 + 自定义 headers
      W->>S: 返回 WebSocketIo，进入 run_client_session
    end
    S->>S: 官方 async-nats 无 Origin 连接：Origin 缺失 → 101 → 正常 NATS 会话
```

## 6. 上游 → Rust 对应关系

| 上游 nats-server v2.15.4 | 候选 nats-rs v0.414.0 | 说明 |
|---|---|---|
| `opts.go::parseWebsocket` same_origin/allowed_origins/headers | `config.rs::parse_websocket_block` | 配置键与别名、字符串/数组 origins、headers map 后值覆盖、布尔类型检查 |
| `websocket.go::validateWebsocketOptions` | `websocket.rs::validate_websocket_options` | 启动前校验 origin 为 http/https 绝对 URL、host 必填、port 有效；headers 非法名称/值、禁止 Host/Connection/Upgrade/Content-Length/Nats-No-Masking、Sec-WebSocket- 前缀 |
| `websocket.go::wsSetHeadersOptions`/`wsUpgrade` rawHeaders | `UpgradeOptions.response_headers` + `handshake` 101 响应拼接 | 自定义 headers 只出现在 101，不出现在 403 错误响应 |
| `websocket.go::checkOrigin` | `websocket.rs::UpgradeOptions::check_origin` | 仅当配置 same_origin 或 allowed list 时生效；Origin 缺失直接允许；Origin 优先 `Origin` 再 `Sec-Websocket-Origin` |
| `websocket.go::wsGetHostAndPort` | `websocket.rs::parse_authority/parse_host_header/parse_origin_url` | 默认端口 http=80、https=443；大小写不敏感 host；IPv6 `[::1]`；Host 端口与 TLS 决定相同来源比较 |
| `wsReturnHTTPError` + `http.Error` | `websocket.rs::send_http_error` | 403 `Forbidden\n`，带 `Sec-Websocket-Version: 13`、Content-Type/text、X-Content-Type-Options、Content-Length；不写自定义 headers |

## 7. 测试证据与边界

**已通过（v0.414.0，原生 Windows，无 WSL/Kiri；干净工作区 TEMP）**

- `tests/websocket.rs` 现有 10 个集成测试，其中本轮新增 4 个：
  1. `websocket_same_origin_requires_origin_to_match_request_host`：Host `127.0.0.1:port`；相同 Origin 101，端口/scheme/host 不同的 Origin 403，无 Origin 101。
  2. `websocket_allowed_origins_match_scheme_host_and_port`：allowed.example 默认/显式 80 端口 101，错误端口、错误 scheme、evil host、错误 host 的 403；`Sec-Websocket-Origin` 回退 403；无 Origin 101。
  3. `websocket_custom_headers_are_emitted_and_invalid_config_is_rejected`：101 含 `X-Custom`/`Server` 自定义头；403 不带该头；`Connection` 头、`Sec-WebSocket-*` 前缀、非法 origin 配置均在启动失败。
  4. `websocket_origin_and_custom_headers_match_reference_nats_server`：与官方 nats-server v2.15.4 Windows exe 进程用同一配置（allowed_origins + headers）比较 6 个 Origin 变体、`Sec-Websocket-Origin` 回退、官方 async-nats 无 Origin 连接并发布订阅，共 **8 个 normalized events** 全一致；并验证官方 async-nats 0.53.0 在启用 Origin 配置时仍可正常无 Origin 连接。
- 单元测试：`websocket.rs` 新增 3 个（origin/same_origin 解析、allowed list 匹配、header 校验）；`config.rs` 新增 1 个（same_origin/allowed_origins/headers 解析、别名、大小写去重）。
- 计数：库单元 52→56；WebSocket 集成测试 6→10；总 Rust **428 passed / 0 failed**；参考差分 **291 passed / 0 failed，715 normalized events**（raw2 + official async-nats 289，S40–S325、S47、S48、S49）；49 场景 / 245 图。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings`、`cargo build --release --locked` 通过；证据 `artifacts/verification/v0.414.0/native-windows/`。

**明确未实现（不得宣称完整 WebSocket 1:1）**

- WebSocket 专属认证覆盖 `authorization { user/pass/token/timeout }`、`no_auth_user`、cookie 映射（user/pass/token，JWT cookie 仍不支持）、`auth_timeout` 的每连接行为；`allowed_origins` 的 URL 解析仅实现 core http/https/host/port 规则（复杂 URL/IDNA/百分号编码/用户信息未逐一兼容 Go `url.ParseRequestURI`）。
- `permessage-deflate` 压缩、浏览器 4096 分帧、出站合并、WebSocket `ping_interval`、`advertise`/`connect_urls`、监控 WebSocket 投影、MQTT/leaf-over-WebSocket。
- Origin 校验错误原因仅写日志，HTTP 响应状态/核心头与参考一致；候选 `send_http_error` 不含 Go `http.Error` 可能附带的其他动态头；配置校验错误文案为当前实现的清晰文本，不保证与 Go 配置错误逐字节相同。
- 未覆盖 TLS/wss 下的 same-origin（默认 443）差分、多 Origin 头、通配 origin、IPv6 Host 原始连接、Origin 包含路径/userinfo 的差异。

**结论**：WebSocket Origin 校验与自定义响应头作为真实安全/配置子集已实现，并通过官方 async-nats 正常连接与 nats-server v2.15.4 进程差分。其余 WebSocket 认证/压缩/监控及更广泛 P0（官方 filestore、集群/复制、JWT/operator/多账户、完整协议/配置/监控）仍未完成，**1.0 未达到，多语言矩阵、集中重构、性能 A/B 后置门禁不启动**。
