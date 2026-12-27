# S64 WebSocket advertise 配置、启动校验与 /varz 投影

**范围**：v0.429.0。上游依据：`server/opts.go` 的 `websocket` 块接受字符串
`advertise`；`server/websocket.go` 的 `wsStart` 在监听器绑定后调用
`s.websocket.connectURLs, err = s.getConnectURLs(o.Advertise, o.Host, o.Port)`，
错误时 `Fatalf("Unable to get websocket connect URLs: %v", err)`。`getConnectURLs`
在 `advertise != ""` 时调用 `parseHostPort(advertise, port)`（`host` 或
`host:port`；缺少端口补配置端口；端口 `0`/`-1` 使用配置端口），否则对
`0.0.0.0`/`::` 枚举非本地接口 IP，对其他 host 使用 `host:port`。这些 URL 存入
`s.websocket.connectURLs`，用于集群/route 传播；单机无 route 时
`s.info.WSConnectURLs` 为空，`generateClientInfoJSON` 对 WS 客户端设置的
`ClientConnectURLs = info.WSConnectURLs` 因而为空——实测官方单机 WS 客户端 INFO
没有 `connect_urls`/`ws_connect_urls`。`/varz.websocket.advertise` 直接投影
`ws.Advertise`。候选实现：`WebsocketConfig.advertise: Option<String>` 与
`parse_websocket_block` 的 `"advertise"` 字符串解析；`Server::start` 在 WS 监听器
绑定后调用 `websocket_connect_urls(websocket, actual_port)` 做上游等价的
`host[:port]` 校验（`websocket_advertise_url`/`join_host_port`），非法则返回
`InvalidInput`；单机不向 TCP/WS 客户端 INFO 添加 `connect_urls`（与官方实测一致）；
`websocket_varz_json` 输出 `advertise`。候选当前没有 route/leaf/cluster 传播，因此
校验结果不会被存储或发送到路由 INFO。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置 websocket { advertise: \"ws.example.test\" }"] --> B["服务器启动 WebSocket 监听器"]
    B --> C["按 advertise/监听端口计算连接 URL 并校验"]
    C -- "非法 host:port" --> D["启动失败（InvalidInput）"]
    C -- "合法" --> E["/varz.websocket.advertise 输出配置值"]
    E --> F["官方 async-nats 以 ws:// 直连监听地址"]
    F --> G["单机 INFO 无 connect_urls（官方行为）"]
    G --> H["订阅/发布/监控正常"]
    I["未配置 advertise"] --> J["仍校验 host/port；/varz 省略 advertise"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse_websocket_block"] --> B{"advertise 存在?"}
    B -- "否" --> C["advertise=None"]
    B -- "是" --> D{"值类型是字符串?"}
    D -- "否" --> E["解析错误"]
    D -- "是" --> F["advertise=Some(text)"]
    C --> G["Server::start: WS port != 0?"]
    F --> G
    G -- "否" --> H["不计算"]
    G -- "是" --> I["websocket_connect_urls(ws, actual_port)"]
    I --> J{"advertise 非空?"}
    J -- "是" --> K["websocket_advertise_url: host[:port] / [IPv6][:port]"]
    K -- "无效" --> L["InvalidInput 启动失败"]
    K -- "有效" --> M["返回规范化 host:port（仅校验，单机不发布）"]
    J -- "否" --> N{"host 是 0.0.0.0/::?"}
    N -- "是" --> O["候选返回空（上游枚举非本地 IP，未实现）"]
    N -- "否" --> P["host:actual_port"]
    M --> Q["/varz.websocket.advertise = 原始 advertise"]
    P --> Q
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["websocket.advertise 字符串"] --> B["WebsocketConfig.advertise"]
    B --> C["Server::start 校验（websocket_connect_urls）"]
    C --> D{"校验通过?"}
    D -- "否" --> E["Server::start Err(InvalidInput)"]
    D -- "是" --> F["监听器可用"]
    B --> G["/varz.websocket.advertise"]
    B --> H["单机 WS/TCP INFO 不添加 connect_urls（官方实测）"]
    I["未来 route/leaf 传播（未实现）"] -.-> J["ws_connect_urls / route INFO"]
    B -.-> J
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant A as 管理员/配置文件
    participant S as nats-server v2.15.4
    participant V as /varz 监控
    participant C as 官方 async-nats（ws://）
    A->>S: websocket { advertise: "ws.example.test" }
    S->>S: wsStart → getConnectURLs(advertise, host, port)
    S->>S: parseHostPort 补端口/校验，存入 s.websocket.connectURLs
    Note over S: 单机无 route，s.info.WSConnectURLs 为空
    C->>S: WebSocket Upgrade（直连 127.0.0.1:ws）
    S->>C: INFO（无 connect_urls、无 ws_connect_urls）
    V->>S: GET /varz
    S->>V: websocket.advertise = "ws.example.test"
    Note over S: 非法 advertise → Fatalf，启动失败
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant A as 管理员/配置文件
    participant R as nats-rs
    participant V as /varz 监控
    participant C as 官方 async-nats（ws://）
    A->>R: websocket { advertise: "ws.example.test" }
    R->>R: parse_websocket_block → WebsocketConfig.advertise
    R->>R: Server::start 绑定监听器后 websocket_connect_urls(...)
    R->>R: websocket_advertise_url: 补端口/校验 host[:port]
    alt advertise 非法
        R-->>A: Server::start Err(InvalidInput)
    else 合法
        R->>C: 接受 ws:// 连接
        R->>C: INFO（单机无 connect_urls）
        V->>R: GET /varz
        R->>V: websocket.advertise = 配置值（未配置则省略）
    end
```

## 对应关系

| 上游 nats-server v2.15.4 | nats-rs 实现 | 测试 |
| --- | --- | --- |
| `opts.go` WebSocket 块 `advertise` 字符串 | `parse_websocket_block` 的 `"advertise"`（非字符串报错） | `websocket_block_parses_supported_subset_and_rejects_unsupported_fields` |
| `getConnectURLs(o.Advertise, o.Host, o.Port)` | `websocket_connect_urls`（`advertise` 非空时解析；否则 host:actual_port；unspecified host 返回空） | 启动校验 + 官方差分 |
| `parseHostPort`：缺省端口补配置端口，`0`/`-1` 使用配置端口 | `websocket_advertise_url`：`host`、`host:port`、`[IPv6]`、`[IPv6]:port`；端口 0/-1 用实际端口 | 官方差分 host-only/host:port；候选 invalid 启动失败 |
| `wsStart` 错误 `Fatalf("Unable to get websocket connect URLs: ...")` | `Server::start` 返回 `InvalidInput`（不绑定成功） | 测试 `ws.example.test:notaport` 启动失败 |
| `monitor.go` `WebsocketOptsVarz.Advertise` | `websocket_varz_json` 写 `advertise`（空/未配置省略） | 官方差分 `/varz` |
| 单机 `s.info.WSConnectURLs` 为空，WS INFO 不携带 `connect_urls` | 候选 InfoJson 不含 `connect_urls` | 官方差分 WS/TCP INFO 均空 |
| 集群/route `WSConnectURLs` 传播 | 未实现（候选无 route/leaf/cluster） | 明确边界 |

**已通过（v0.429.0，原生 Windows，无 WSL/Kiri；全新工作区 TEMP）**

- `tests/websocket.rs` 29→30 个集成测试：新增
  `websocket_advertise_and_varz_match_reference_nats_server`。三种配置：
  `advertise: "ws.example.test"`、`advertise: "ws.example.test:9443"`、未配置。
  每种配置启动候选与官方 nats-server v2.15.4 Windows 进程，执行：
  1. 官方 async-nats WS 客户端连接，读取 `server_info().connect_urls`；
  2. 官方 async-nats TCP 客户端连接，读取 `server_info().connect_urls`；
  3. `GET /varz` 查询 `websocket.advertise`、顶层 `ws_connect_urls`、`connect_urls`。
  与官方进程比较 **9 个 normalized events**：三种配置的 WS/TCP `connect_urls`
  均为空；`websocket.advertise` 分别为 `"ws.example.test"`、
  `"ws.example.test:9443"`、省略（Null）；顶层 `ws_connect_urls`/`connect_urls`
  均为 Null。另断言非法 `advertise: "ws.example.test:notaport"` 使候选启动返回
  `InvalidInput`。
- 配置测试扩展：WebSocket 块接受 `advertise` 字符串并保留到
  `WebsocketConfig.advertise`；`advertise: 123` 被拒绝。
- 计数：库单元保持 65、WebSocket 集成 29→30、总 Rust **457 passed / 0 failed**；
  参考差分 **306 passed / 0 failed，843 normalized events**（raw2 + official
  async-nats 304，S40–S325、S47–S64）；64 场景 / 320 图。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings`、
  `cargo build --release --locked` 通过；证据
  `artifacts/verification/v0.429.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52184638146、标签 `v0.429.0` run
  52184644159 均 completed successfully；本机 release 构建 `nats-rs 0.429.0`
  （4,184,576 字节）。

**明确未实现（不得宣称完整 WebSocket advertise/集群 parity）**

- 候选没有 route/leaf/cluster 传播，因此 `websocket.advertise` 仅做配置、启动校验
  和 `/varz.websocket.advertise` 投影；不产生/不发送 `ws_connect_urls` 到 route/leaf
  INFO，也不做集群去重/引用计数。
- 未实现 host 为 `0.0.0.0`/`::` 时的非本地接口 IP 枚举（上游
  `getNonLocalIPsIfHostIsIPAny`）；候选该情况下不产生连接 URL。测试只覆盖显式
  `127.0.0.1` 与 `advertise`。
- 未实现 `ws_connect_urls`/`connect_urls` 的异步 INFO 更新、lame-duck 清除与
  `/connz`/`/routez`/`/leafz` 的集群 URL 投影；未实现 `no_advertise` 对 WS 的
  单独开关（WebSocket 配置上游无该键）。
- 其余 P0（官方 filestore、集群/复制、JWT/operator/多账户、完整协议/配置/热重载等）
  仍未完成。

**结论**：`websocket.advertise` 的字符串解析、启动校验、`/varz` 投影与单机
WS/TCP INFO 行为已成为真实可用子集，并通过官方 nats-server v2.15.4 Windows 进程
9 个事件差分；集群/route 传播与接口 IP 枚举等仍未完成，**1.0 未达到，多语言矩阵、
集中重构、性能 A/B 后置门禁不启动**。
