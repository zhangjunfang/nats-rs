# S52 WebSocket ping_interval 与监控投影

**范围**：v0.417.0。上游依据：`server/opts.go` 的 `WebsocketOpts.PingInterval` 与
`parseWebsocket` 对 `ping_interval` 的 `parseDuration`；`server/client.go` 的
`processPingTimer`、`setFirstPingTimer`、`setPingTimer` 在 WebSocket 连接且
`opts.Websocket.PingInterval > 0` 时用其覆盖全局 `opts.PingInterval`；`server/monitor.go`
的 `Varz` 构造 `WebsocketOptsVarz`（`websocket` 为结构值，未配置时 JSON 仍为 `{}`），
`ConnInfo.fill` 用 `client.clientTypeString()` 将 WebSocket 客户端标为 `type: "websocket"`。
候选实现：`src/config.rs` 的 `WebsocketConfig.ping_interval` 与解析；
`src/server.rs` 的 `run_client_session` 有效心跳选择、`websocket_varz_json`、`varz_json`
以及 `ClientShared.is_websocket` 和 `connz_json` 的 `type` 投影。

本场景补齐 WebSocket 专属心跳覆盖、`/varz` 的 `websocket` 配置对象和 `/connz` 的
`type` 类型；不实现 `advertise`/`ws_connect_urls`、TLSMap/TLS 固定证书/OCSP 监控字段、
配置热重载、leaf-over-WebSocket 或 `/connz` 的 `websocket` 布尔字段（上游客户端
`ConnInfo` 没有该字段，`websocket: true` 只属于 `/leafz` 的 `LeafInfo`）。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置 websocket.ping_interval 与全局 ping_interval"] --> B["启动校验并绑定 TCP、WebSocket、监控监听"]
    B --> C["WebSocket 客户端连接"]
    B --> D["TCP 客户端连接"]
    C --> E["WebSocket 生效心跳 = 非零 WS 覆盖值，否则全局值"]
    D --> F["TCP 继续使用全局 ping_interval"]
    E --> G["NATS PING/PONG 维持连接并探测失活"]
    F --> G
    G --> H["/connz 中该客户端 type=websocket（TCP 为 nats），无 websocket 布尔字段"]
    B --> I["/varz 输出 websocket 配置对象；未配置时为 {}"]
    I --> J["运维读取配置、监听端口与压缩/认证等选项"]
    H --> J
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse_websocket_block: ping_interval"] --> B{"值类型"}
    B -- "字符串" --> C["parse_duration 解析 ns/us/ms/s/m/h 或 0"]
    B -- "整数" --> D["Duration::from_secs(seconds)，负数拒绝"]
    C --> E["WebsocketConfig.ping_interval"]
    D --> E
    F["run_client_session: is_websocket = websocket_session.is_some()"] --> G{"is_websocket 且 WS ping_interval 非零?"}
    G -- "是" --> H["生效 ping_interval = WS 覆盖值"]
    G -- "否" --> I["生效 ping_interval = config.ping_interval（TCP 或零值回退）"]
    H --> J["keepalive_task: 首次 min(interval,2s)+0..20% 抖动；后续 interval"]
    I --> J
    J --> K["last_in 超过间隔或 RTT 未测时发送 PING；PONG 清除待答计数"]
    L["register_client 接收 transport 标记"] --> M["ClientShared.is_websocket"]
    M --> N{"connz_json: is_websocket?"}
    N -- "是" --> O["连接 type = websocket"]
    N -- "否" --> P["连接 type = nats"]
    Q["varz_json"] --> R["websocket_varz_json: 无配置返回 {}"]
    R --> S["配置存在：host；port（-1 取实际绑定端口）；no_auth_user/jwt_cookie；handshake_timeout(ns)；auth_timeout(秒)；no_tls；same_origin；allowed_origins；compression"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph CFG["配置数据"]
      A["config 文本: websocket.ping_interval=200ms; ping_interval=60s"] --> B["WebsocketConfig.ping_interval / ServerConfig.ping_interval"]
      B --> C["run_client_session 仅在 WS 且非零时选择 WS 值"]
    end
    subgraph RUN["心跳运行时"]
      C --> D["keepalive_task(ping_interval, max_pings_out)"]
      D --> E["sleep 首次截断+抖动 / 后续间隔"]
      E --> F["outbound Bytes PING 或 Stale Connection"]
      G["客户端 PONG"] --> H["清除 outstanding，记录 RTT"]
      H --> D
    end
    subgraph MON["监控投影"]
      I["ServerShared.config.websocket"] --> J["websocket_varz_json"]
      K["ServerShared.websocket_addr 实际端口"] --> J
      J --> L["/varz JSON: websocket = {} 或字段对象；ping_interval 不投影"]
      M["ClientShared.is_websocket"] --> N["connz_json type: websocket / nats"]
      O["updateVarz: websocket 配置"] --> L
      P["/connz 客户端记录"] --> N
    end
    C --> I
    C --> M
```

## 4. nats-server v2.15.4 时序图

```mermaid
sequenceDiagram
    participant A as 管理员/运维
    participant P as opts.go parseWebsocket
    participant C as client.go 连接
    participant T as 心跳定时器
    participant M as HTTP monitoring
    A->>P: websocket { ping_interval: "200ms"; authorize... }
    P->>P: parseDuration("ping_interval") → Websocket.PingInterval
    A->>C: WebSocket Upgrade + CONNECT
    C->>T: setFirstPingTimer()
    T->>T: d = opts.PingInterval；若 isWebsocket 且 ws.PingInterval>0 则 d=ws 值
    T->>T: 首次客户端 d=min(d, firstClientPingInterval=2s)，加 0..20% 随机延迟
    T-->>C: NATS PING（200ms 覆盖值下约 200–240ms）
    C-->>T: NATS PONG
    T->>T: 后续 setPingTimer 重复 WS 覆盖值；未及时 PONG 超过 MaxPingsOut → Stale Connection
    A->>M: GET /varz
    M->>M: Varz.Websocket = WebsocketOptsVarz{host,port,...}；未配置结构值为 {}
    M-->>A: websocket 对象（不包含 ping_interval）
    A->>M: GET /connz
    M->>M: ConnInfo.fill: Type = client.clientTypeString()
    M-->>A: WebSocket 客户端 type="websocket"；ConnInfo 无 websocket 字段
```

## 5. nats-rs v0.417.0 时序图

```mermaid
sequenceDiagram
    participant C as 官方 async-nats / 原始 Rust 客户端
    participant G as config.rs parse_websocket_block
    participant S as server.rs register_client/run_client_session
    participant T as keepalive_task
    participant M as HTTP monitoring
    G->>G: ping_interval 字符串/秒数 → WebsocketConfig.ping_interval
    C->>S: WebSocket Upgrade + CONNECT
    S->>S: register_client(..., is_websocket=true) → ClientShared
    S->>S: is_websocket=true；WS 非零覆盖值否则全局 ping_interval
    S->>T: spawn keepalive_task(有效间隔, max_pings_out)
    T->>T: 首次 min(interval,2s)+0..20% 抖动；后续按 interval
    T-->>C: outbound NATS PING
    C-->>T: NATS PONG（session 清除 outstanding/RTT）
    Note over T,C: 官方 async-nats 在缩短心跳下持续响应；超过 max_pings_out 发送 Stale Connection
    M->>S: GET /varz → varz_json
    S-->>M: websocket_varz_json: {host,port,handshake_timeout,auth_timeout,no_tls,same_origin,allowed_origins,compression}
    M->>S: GET /connz → connz_json
    S-->>M: type = is_websocket ? "websocket" : "nats"；不添加 websocket 布尔字段
```

## 6. 上游 → Rust 对应关系

| 上游 nats-server v2.15.4 | 候选 nats-rs v0.417.0 | 说明 |
|---|---|---|
| `opts.go::WebsocketOpts.PingInterval` / `parseWebsocket` | `config.rs::WebsocketConfig.ping_interval` / `parse_websocket_block` | 支持 duration 字符串和整数秒；`0` 表示回退全局，负值/非法字符串报错 |
| `client.go::processPingTimer/setFirstPingTimer/setPingTimer` | `server.rs::run_client_session` + `keepalive_task` | 仅 WS 且非零 WS 值覆盖全局；TCP 不受影响；首次保持候选既有 2s 截断与 0..20% 抖动，后续使用有效间隔 |
| `monitor.go::Varz` 的 `WebsocketOptsVarz` | `server.rs::websocket_varz_json` 被 `varz_json` 调用 | 始终输出 `websocket`（无配置为 `{}`）；host、实际 port、no_auth_user、jwt_cookie、handshake_timeout(ns)、auth_timeout(秒)、no_tls、same_origin、allowed_origins、compression；上游 `WebsocketOptsVarz` 没有 ping_interval，故不输出 |
| `monitor.go::ConnInfo.fill` 的 `Type` | `server.rs::connz_json` + `ClientShared.is_websocket` | WS 客户端 `type:"websocket"`、TCP 为 `"nats"`；候选未给 ConnInfo 添加不存在的 `websocket` 字段 |
| `monitor.go::LeafInfo.Websocket` | 未实现 | `/leafz` 的 `websocket:true` 属于 leaf 连接，不是 `/connz` 客户端；候选 leaf 支持仍为单节点空拓扑，不伪造该标记 |

## 7. 测试证据与边界

**已通过（v0.417.0，原生 Windows，无 WSL/Kiri；全新工作区 TEMP）**

- `tests/websocket.rs` 16→18 个集成测试：
  1. `websocket_ping_interval_overrides_only_websocket_and_varz_projects_options`：全局 ping_interval=60s、WS=200ms；原始 WS 客户端收到至少两次 PING；官方 async-nats WebSocket 客户端跨越多次缩短心跳后仍可发布订阅；原始 TCP 客户端 700ms 内不收到 PING；`/varz` 的 `websocket` 对象字段与实际监听端口；`/connz` 显示 `type:"websocket"` 且没有 `websocket` 布尔字段。
  2. `websocket_ping_interval_and_varz_monitor_match_reference_nats_server`：与官方 nats-server v2.15.4 Windows 进程比较 **3 个 normalized events**：WS 覆盖心跳至少两次、`/varz` websocket 对象与 `/connz` websocket 类型/无布尔字段、TCP 继续保持全局 60s（700ms 内无 PING 且 PONG 正常）。
- 单元测试：`src/config.rs` 新增 `websocket_ping_interval_parses_duration_and_integer_seconds`（250ms、7 秒、0、非法字符串和负数拒绝）；`tests/monitoring.rs` 的健康统计测试增加无 WebSocket 配置时 `/varz.websocket == {}` 断言。
- 计数：库单元 58→59；WebSocket 集成 16→18；总 Rust **439 passed / 0 failed**；参考差分 **294 passed / 0 failed，733 normalized events**（raw2 + official async-nats 292，S40–S325、S47–S52）；52 场景 / 260 图。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings`、`cargo build --release --locked` 通过；证据 `artifacts/verification/v0.417.0/native-windows/`。

**明确未实现（不得宣称完整 WebSocket/监控 parity）**

- Go `time.ParseDuration` 的带小数/负号时间字符串及 warning 语义未逐项实现：候选 `parse_duration` 只接受整数单位（ns/us/ms/s/m/h）与 `0`，负数/非法字符串直接报错；上游接受小数和负号，负值因 `> 0` 条件实际不覆盖全局。整数单位秒、`ms` 等已测格式及 `0` 回退已实现。
- `websocket.advertise`、`advertise`、`ws_connect_urls`、集群拓扑与 leaf WebSocket 路径未实现；因此没有 `/varz.ws_connect_urls` 差分证据。
- `WebsocketOptsVarz` 中 `advertise`、`tls_map`、`tls_pinned_certs`、`tls_ocsp_peer_verify`、`tls_cert_not_after` 对应配置能力未实现，候选不输出相应字段。
- 配置热重载、动态调整 `ping_interval`、`disable_short_first_ping`、router/gateway/leaf 的心跳优先级未实现；当前只覆盖单节点 TCP/WebSocket 客户端。
- S52 时 `/connz` 的订阅列表 detail、TLS peer certs、压缩/代理/MQTT 字段以及
  `/leafz` WebSocket 连接标记未实现；TLS peer certs 后续由 S73 补齐。
- 官方 async-nats 客户端只验证 WebSocket 正常连接和缩短心跳下的发布订阅；心跳间隔的细粒度计时由原始 Rust 客户端和官方 nats-server 进程差分验证。

**结论**：`websocket.ping_interval` 的解析/仅 WS 生效覆盖、`/varz` 的 websocket 配置对象（含空对象、实际端口与字段省略）以及 `/connz` 的 WebSocket `type` 已成为真实可用子集，并通过官方 nats-server v2.15.4 Windows 进程 3 个事件差分；其余 WebSocket 监控/拓扑、压缩边界和更大 P0（官方 filestore、集群/复制、JWT/operator/多账户、完整协议/配置/热重载/监控）仍未完成，**1.0 未达到，多语言矩阵、集中重构、性能 A/B 后置门禁不启动**。
