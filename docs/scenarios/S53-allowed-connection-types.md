# S53 用户/NKey allowed_connection_types 连接类型限制

**范围**：v0.418.0。上游依据：`server/opts.go::parseUsers` 的
`allowed_connection_types`/`connection_types`/`clients` 分支与
`parseAllowedConnectionTypes`、`server/client.go::convertAllowedConnectionTypes` 与
`connectionTypeAllowed`、`server/auth.go::isClientAuthorized` 对 NKey、普通用户和
`no_auth_user` 的检查。上游把字符串/数组统一转为大写并限制为
`STANDARD`、`WEBSOCKET`、`LEAFNODE`、`LEAFNODE_WS`、`MQTT`、`MQTT_WS`、`IN_PROCESS`；
TCP 客户端按 `STANDARD`、WebSocket 客户端按 `WEBSOCKET` 匹配，列表为空表示全部允许。
候选实现：`src/config.rs` 的 `UserConfig/NkeyUserConfig.allowed_connection_types`、
`parse_allowed_connection_types`、`connection_type_allowed`、
`authenticate_connect_for_transport` 及 WebSocket 包装 `authenticate_websocket`。

本场景只实现普通用户、NKey 用户在单节点 TCP/WebSocket 客户端上的连接类型限制；
MQTT、leaf、in-process 等连接类型名称可解析但对应传输尚未实现，`LEAFNODE_WS` 等不会匹配
当前 TCP/WebSocket 客户端。

## 1. 业务流程图

```mermaid
flowchart LR
    A["管理员配置 user/NKey 的 allowed_connection_types"] --> B["配置解析：别名、字符串/数组、大写校验"]
    B --> C["启动候选，保留每个用户/NKey 的限制列表"]
    C --> D["客户端携带凭据连接 TCP 或 WebSocket"]
    D --> E{"用户/NKey 列表为空?"}
    E -- "是" --> G["允许该连接类型"]
    E -- "否" --> F{"列表包含当前连接类型 STANDARD/WEBSOCKET?"}
    F -- "是" --> G
    F -- "否" --> H["Authorization Violation，连接关闭"]
    G --> I["继续 CONNECT、权限、发布订阅流程"]
    J["no_auth_user 回退"] --> K{"回退用户的列表允许当前传输?"}
    K -- "是" --> I
    K -- "否" --> H
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["parse_users: 用户条目"] --> B{"字段名"}
    B -- "allowed_connection_types / connection_types / clients" --> C["parse_allowed_connection_types"]
    C --> D{"string 或 array<string>"}
    D -- "否" --> X["配置错误"]
    D -- "是" --> E["逐项 to_ascii_uppercase，去重"]
    E --> F{"属于 7 个已知连接类型?"}
    F -- "否" --> X
    F -- "是" --> G["写入 UserConfig；NKey 条目复制到 NkeyUserConfig"]
    G --> H["authenticate_connect_for_transport(is_websocket)"]
    H --> I["NKey 分支：匹配 nkey 后检查列表"]
    H --> J["no_auth_user NKey：检查列表后跳过签名"]
    H --> K["普通用户：authenticate + authorized_user_name 匹配后检查用户条目"]
    I --> L{"connection_type_allowed: 空列表或包含 STANDARD/WEBSOCKET?"}
    J --> L
    K --> L
    L -- "否" --> M["返回 None → Authorization Violation"]
    L -- "是" --> N["返回身份与权限；写入 /connz authorized_user"]
    O["authenticate_websocket: 构造 effective 后调用 for_transport(..., true)"] --> H
    P["TCP client_task: authenticate_connect 默认 for_transport(..., false)"] --> H
```

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph CFG["配置状态"]
      A["用户配置文本 allowed_connection_types: [\"WEBSOCKET\"]"] --> B["parse_allowed_connection_types → Vec<String>"]
      B --> C["UserConfig.allowed_connection_types"]
      B --> D["NkeyUserConfig.allowed_connection_types"]
      E["no_auth_user: \"tcp\""] --> F["ServerConfig.no_auth_user"]
    end
    subgraph AUTH["认证数据流"]
      G["INFO/CONNECT: user/pass/nkey/signature"] --> H["run_client_session: is_websocket"]
      H --> I["TCP authenticate_connect(false) 或 WS authenticate_websocket(true)"]
      C --> J["connection_type_allowed(list, is_websocket)"]
      D --> J
      I --> K["NKey 匹配 / no_auth_user 回退 / 普通用户密码匹配"]
      K --> J
      M["no_auth_user 命中用户列表"] --> J
    end
    subgraph OUT["结果"]
      J --> N{"允许?"}
      N -- "是" --> O["PermissionsConfig + authorized_user → 会话继续"]
      N -- "否" --> P["send_error Authorization Violation → 关闭"]
    end
    F --> M
```

## 4. nats-server v2.15.4 时序图

```mermaid
sequenceDiagram
    participant A as 管理员配置
    participant P as opts.go parseUsers
    participant C as client.go CONNECT
    participant U as auth.go isClientAuthorized
    participant T as connectionTypeAllowed
    A->>P: users { user/nkey, allowed_connection_types: [...] }
    P->>P: parseAllowedConnectionTypes → convertAllowedConnectionTypes（大写、校验 7 类）
    P->>P: 同时写入 user.AllowedConnectionTypes 与 nkey.AllowedConnectionTypes
    C->>U: TCP/WS 客户端 CONNECT（user/pass 或 nkey/sig）
    U->>U: 选择 nkey、普通 user 或 no_auth_user 回退
    U->>T: c.connectionTypeAllowed(allowed map)
    T->>T: clientType: NATS→STANDARD；WS→WEBSOCKET
    alt 列表为空或包含当前类型
      T-->>U: true
      U-->>C: 认证通过，继续权限与会话
    else 不包含当前类型
      T-->>U: false
      U-->>C: -ERR 'Authorization Violation'
    end
    Note over U,T: MQTT/leaf/in-process 名字可配置，但只有对应传输存在时才可能匹配；列表为空表示全部允许
    A->>P: no_auth_user: "tcp"
    C->>U: 无凭据 TCP/WS 连接
    U->>T: 使用回退用户的 AllowedConnectionTypes 检查当前 clientType
```

## 5. nats-rs v0.418.0 时序图

```mermaid
sequenceDiagram
    participant A as 管理员配置
    participant P as config.rs parse_users
    participant S as server.rs run_client_session
    participant Auth as authenticate_connect_for_transport
    participant H as connection_type_allowed
    A->>P: users[{ user/nkey, allowed_connection_types / connection_types / clients }]
    P->>P: string/array → 大写去重 → 7 类校验
    P->>P: 写入 UserConfig；NKEY 条目复制到 NkeyUserConfig
    S->>S: WS 路径 authenticate_websocket / TCP 路径 authenticate_connect
    S->>Auth: is_websocket=true 或 false
    Auth->>Auth: NKey 分支 / no_auth_user 分支 / 普通用户匹配
    Auth->>H: allowed_connection_types, is_websocket
    H-->>Auth: 空列表或含 STANDARD/WEBSOCKET
    alt 允许
      Auth-->>S: (authorized_user, PermissionsConfig)
      S->>S: set_permissions；set_authorized_user；会话继续
    else 拒绝
      Auth-->>S: None
      S-->>S: Authorization Violation；break
    end
    Note over S,Auth: WebSocket 覆盖保留全局 users/nkey 的限制；/connz authorized_user 只对已认证会话出现
```

## 6. 上游 → Rust 对应关系

| 上游 nats-server v2.15.4 | 候选 nats-rs v0.418.0 | 说明 |
|---|---|---|
| `opts.go::parseUsers` 的 `allowed_connection_types`/`connection_types`/`clients` | `config.rs::parse_users` + `parse_allowed_connection_types` | 支持字符串或字符串数组；半角/大小写不敏感；不接受非字符串项；空列表保留为空（允许全部） |
| `client.go::convertAllowedConnectionTypes` | `ALLOWED_CONNECTION_TYPES` + 大写去重 | 7 个已知名称；未知名称报 `invalid connection types`，不静默忽略 |
| `client.go::connectionTypeAllowed` 的 NATS/WS 映射 | `connection_type_allowed` | 当前单节点仅存在 TCP/WebSocket：`STANDARD` 对应 TCP，`WEBSOCKET` 对应 WS；空列表为全部允许 |
| `auth.go::isClientAuthorized` 中 nkey、user、no_auth_user | `authenticate_connect_for_transport` + `authenticate_websocket` | NKey 分支和 NKey no_auth_user 分支在签名/返回前检查；普通用户在凭据与用户名匹配后检查其记录；WebSocket auth override 克隆配置后传入 `true` |
| `proxy_required` 与 TLS 证书映射用户 | 未实现 | `proxy_required` 仍报不支持；TLSMap/证书 subject/email 映射不在本轮范围 |
| MQTT/leaf/in-process 连接类型 | 仅解析和存储 | 对应传输/监听器未实现；允许列表只含这些类型时，当前 TCP/WS 客户端都会被拒绝，均为可解释行为而非静默放宽 |

## 7. 测试证据与边界

**已通过（v0.418.0，原生 Windows，无 WSL/Kiri；全新工作区 TEMP）**

- `tests/websocket.rs` 18→19 个集成测试：
  `allowed_connection_types_restrict_transport_and_match_reference_nats_server` 先对候选执行官方 `async-nats 0.53.0` 客户端矩阵，再在设置官方 nats-server v2.15.4 Windows exe 时比较 **14 个 normalized events**：
  1. `both`（`STANDARD`,`WEBSOCKET`）：TCP/WS 均成功；
  2. `ws`（字符串 `"WEBSOCKET"`）：TCP 拒绝、WS 成功；
  3. `tcp`（`connection_types:["STANDARD"]`）：TCP 成功、WS 拒绝；
  4. `mqtt`（`clients:["MQTT"]`）：TCP/WS 均拒绝；
  5. `mixed`（小写 `"mqtt","websocket"`）：TCP 拒绝、WS 成功；
  6. NKey 用户（`allowed_connection_types:["WEBSOCKET"]`）：TCP 拒绝、WS 成功；
  7. 全局 `no_auth_user:"tcp"` 匿名连接：TCP 成功、WS 拒绝。
- 单元测试：`src/config.rs` 新增 `allowed_connection_types_parse_and_gate_users_and_nkeys`，覆盖字符串/数组及三个别名、大小写归一、NKey 字段、TCP/WS 判定、NKey `no_auth_user` 与非法类型拒绝。
- 计数：库单元 59→60；WebSocket 集成 18→19；总 Rust **441 passed / 0 failed**；参考差分 **295 passed / 0 failed，747 normalized events**（raw2 + official async-nats 293，S40–S325、S47–S53）；53 场景 / 265 图。
- `cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings`、`cargo build --release --locked` 通过；证据 `artifacts/verification/v0.418.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52151623990、标签 `v0.418.0` run 52151629880 均 completed successfully；本机 release 构建 `nats-rs 0.418.0`（3,899,392 字节）。

**明确未实现（不得宣称完整认证 parity）**

- 仅支持单账户、普通密码用户和 NKey 公钥用户；JWT/operator/account resolver/creds、TLS 证书映射用户、bcrypt、auth callout 未实现。
- `proxy_required`、TLSMap/verify_and_map、客户端证书 subject/email 映射、连接类型与 `no_auth_user` 的 TLS 映射组合未实现。
- `MQTT`、`MQTT_WS`、`LEAFNODE`、`LEAFNODE_WS`、`IN_PROCESS` 名称仅作为配置合法值存储；没有对应监听器/集群/leaf/MQTT/in-process 认证路径，不能把这些名称的接受误称为这些传输已实现。
- 配置热重载、动态权限变更、用户列表中未支持的其他 JWT 字段与账户级限制未实现。

**结论**：普通用户/NKey 的 `allowed_connection_types` 解析和 TCP/WebSocket 限制已成为真实可用功能，并通过官方 nats-server v2.15.4 进程 14 个事件差分；JWT/operator/TLS 映射/其他传输及更大 P0（官方 filestore、集群/复制、多账户等）仍未完成，**1.0 未达到，多语言矩阵、集中重构、性能 A/B 后置门禁不启动**。
