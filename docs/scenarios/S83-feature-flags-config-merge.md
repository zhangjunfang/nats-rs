# S83 `feature_flags` 配置覆盖与 `/varz` 合并

**范围**：v0.448.1（v0.448.0 引入，v0.448.1 仅测试稳定性补丁）。上游依据：`server/opts.go` 的配置分支 `"feature_flags"` 要求
值是 `map[string]any`，每个标志值必须是 `bool`，否则返回
`error parsing feature flag "<name>": expected bool, got <type>`；配置解析器把键
小写化后存入 `Options.FeatureFlags`（未知标志也允许存储）。
`server/feature_flags.go:getMergedFeatureFlags()` 以默认四个标志
`js_ack_fc_v2=false`、`js_api_reply_v2=false`、`js_raft_delete_range=true`、
`js_snapshot_sources=false` 为基线，仅用 `Options.FeatureFlags` 中**受支持**的键
覆盖；未知标志被忽略。`/varz.feature_flags` 输出合并结果。

nats-rs 在 `ServerConfig` 增加 `feature_flags: HashMap<String, bool>`：配置分支解析
`feature_flags` 映射，要求每个值为 `bool`（错误文本使用 Go 风格类型名），标志名
小写化；未知标志保存在配置中但 `varz_json` 只覆盖四个已知默认键。`varz_json`
先构造默认映射，再用 `config.feature_flags` 中受支持的键替换对应布尔值，未知键
不输出。启动时上游的 `printFeatureFlags` 日志尚未实现（后续由 S84 补齐）。

| 上游 | nats-rs |
|---|---|
| `opts.go` 的 `case "feature_flags"`：映射、值 bool、键小写 | `apply_config_text` 的 `"feature_flags"` 分支；`feature_flags: HashMap<String,bool>` |
| 值类型错误文本 `error parsing feature flag ... expected bool, got ...` | `go_config_type` 提供 string/int64/float64/bool/array/map 的 Go 风格类型名 |
| `getMergedFeatureFlags()` 默认四项 + 受支持配置覆盖，未知忽略 | `varz_json` 默认 JSON 映射，按 `config.feature_flags` 中已存在键覆盖 |
| `Varz.FeatureFlags` 输出合并映射 | `/varz.feature_flags` 输出四项布尔 |
| `printFeatureFlags` 启动日志（含 unsupported 记录） | S83 时未实现启动日志（后续由 S84 补齐），仅配置解析与 `/varz` 投影 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["配置文件 feature_flags 块"] --> B["解析为映射，键小写化，值必须 bool"]
    B --> C["Options/ServerConfig 保存用户覆盖（含未知键）"]
    C --> D["启动时构造默认四项"]
    D --> E["对每个受支持键应用用户布尔值"]
    E --> F["GET /varz.feature_flags 输出四项"]
    C --> G["未知键保存但不进入合并输出"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["apply_config_text: case feature_flags"] --> B{"值是 Map?"}
    B -- "否" --> C["返回 error parsing feature flags: unsupported type ..."]
    B -- "是" --> D["遍历键值对"]
    D --> E{"值为 Bool?"}
    E -- "否" --> F["返回 error parsing feature flag ... expected bool, got ..."]
    E -- "是" --> G["HashMap 插入 key.to_ascii_lowercase() -> bool"]
    G --> H["结束解析"]
    I["varz_json"] --> J["默认映射四项"]
    J --> K["遍历 config.feature_flags 已有键"]
    K --> L["覆盖对应布尔值"]
    L --> M["输出 feature_flags"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["feature_flags { js_ack_fc_v2: true ... }"] --> B["conf::Value::Map"]
    B --> C["HashMap<String,bool> 小写标志名"]
    C --> D["受支持键: js_ack_fc_v2/js_api_reply_v2/js_raft_delete_range/js_snapshot_sources"]
    C --> E["未知键: 保留在配置，合并时忽略"]
    F["默认 feature flags"] --> G["varz_json 合并"]
    D --> G
    G --> H["/varz.feature_flags 四项"]
    E -.->|"不输出"| H
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 配置文件
    participant O as Options.processConfigFile
    participant S as nats-server
    participant V as Varz
    C->>O: feature_flags 映射
    O->>O: 逐个校验 bool，键小写化，写入 Options.FeatureFlags
    O-->>S: 未知键也保留
    S->>S: getMergedFeatureFlags() 默认四项 + 受支持覆盖
    V->>S: Varz.FeatureFlags
    S-->>V: 四项合并布尔（未知键不出现）
    Note over S,V: 启动日志 printFeatureFlags 记录 configured/unsupported，HTTP 投影只含受支持键
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 配置文件
    participant A as ServerConfig.apply_config_text
    participant F as feature_flags HashMap
    participant V as varz_json
    C->>A: feature_flags 映射
    A->>A: 校验 Map/bool，键小写化
    A->>F: 插入已知/未知键值
    V->>F: 读取配置覆盖
    V->>V: 默认四项 + 只覆盖受支持键
    V-->>V: feature_flags JSON 四项
    Note over V: 未知键被忽略；无启动 logger 输出
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成
  `varz_feature_flags_config_override_matches_reference_nats_server`。
  配置包含：
  `js_ack_fc_v2: true`、`js_api_reply_v2: true`、`js_raft_delete_range: false`、
  `js_snapshot_sources: true`、`unknown_flag: true`。
- **2 个 normalized events** 与官方 nats-server v2.15.4 Windows 进程一致：
  1. `feature_flags_initial`：`feature_flags` 为四个受支持键的
     `{js_ack_fc_v2:true, js_api_reply_v2:true, js_raft_delete_range:false,
     js_snapshot_sources:true}`，未知键不出现；
  2. `feature_flags_with_client`：官方 async-nats 客户端连接后 `connections=1`，
     feature flags 保持不变。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s83-runtime`，无 WSL/Kiri；结果：Rust
  **483 passed / 0 failed**，lib **72**，WebSocket **49**，参考差分
  **325 passed / 0 failed，946 normalized events**，83 场景 / 415 图。证据在
  `artifacts/verification/v0.448.1/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.448.1`
  （4,226,048 字节）。
- 托管 CI 原生 Windows `main` run 52315032530、标签 `v0.448.1` run
  52315041924 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅实现配置解析与 `/varz.feature_flags` 合并；不实现四个 feature flag 的实际业务
  语义（v2 ACK/API reply 格式、raft delete range、snapshot sources），也不输出上游
  启动日志 `printFeatureFlags` 的 configured/unsupported 记录。
- 非法类型错误文本按 Go 风格类型名构造；官方差分只覆盖有效 bool 配置，未对每种
  非法类型的完整错误文本逐字差分。未知标志可解析保存但不会出现在合并输出中。
- `/varz.cpu` 仍固定 0，`config_digest` 已由 S82 实现；其余 P0、Connz/TLS、
  JWT/operator/多账户、慢消费者与 JetStream 缺口未完成；**不是完整 nats-server
  v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
