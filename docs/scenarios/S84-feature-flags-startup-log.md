# S84 `feature_flags` 启动日志 `printFeatureFlags`

**范围**：v0.449.0。上游依据：`server/server.go` 的 `Start()` 在打印 Version/Git/
Name/ID 之后、`Server is ready` 之前调用 `printFeatureFlags(opts)`。
`server/feature_flags.go` 只在 `Options.FeatureFlags` 非空时输出三行 Noticef：
`  Feature flags:`、`    Configured:    <list>`，以及存在未知标志时的
`    Unsupported:   <list>`。键按字典序排序；受支持标志按默认值与配置值分类为
`enabled`（默认 true 且配置 true）、`opt-out`（默认 true 且配置 false）、
`opt-in`（默认 false 且配置 true）、`disabled`（默认 false 且配置 false）；
未知标志列入 Unsupported 且不出现在 Configured。若没有受支持标志则 Configured
输出 `none`，两个列表都用 `", "` 连接。

nats-rs 在 `main.rs` 实现 `feature_flag_log_lines`：遍历已解析的
`ServerConfig.feature_flags`（键已在配置解析时小写化），按字典序排序，用相同默认
四项分类，构造与上游相同的消息正文；`main()` 在 `Server::start` 后、打印
`Server is ready` 前，对非空 map 逐行以 `[INF]` 前缀写入 stderr。日志正文去掉
`[INF]` 前的进程/时间戳前缀与上游一致。

| 上游 | nats-rs |
|---|---|
| `Server.Start` 调用 `printFeatureFlags(opts)`，非空才输出 | `main()` 在 `Server::start` 后对非空 `feature_flags` 调用 `feature_flag_log_lines` |
| `Noticef("  Feature flags:")` | `eprintln!("[INF]  Feature flags:")`（行首保留两空格） |
| Configured 按默认值分类 enabled/opt-out/opt-in/disabled，键排序 | `feature_flag_log_lines` 的 `DEFAULTS` 分类与 `keys.sort()` |
| 未知键进入 Unsupported 排序列表 | `unsupported` 列表按同一排序，仅非空时输出 |
| 无受支持键时 Configured=`none` | 相同 `configured_text` 逻辑 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["启动配置含非空 feature_flags"] --> B["解析并小写化标志键"]
    B --> C["按默认四项分类支持标志"]
    C --> D["未知标志进入 Unsupported"]
    D --> E["按字典序构造 Feature flags/Configured/Unsupported 三行"]
    E --> F["启动期写入日志（在 Server is ready 之前）"]
    G["feature_flags 为空"] --> H["不输出 Feature flags 日志"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["feature_flag_log_lines(flags)"] --> B{"flags 为空?"}
    B -- "是" --> C["返回空列表"]
    B -- "否" --> D["keys.sort()"]
    D --> E["遍历 key"]
    E --> F{"key 在默认四项?"}
    F -- "否" --> G["push unsupported"]
    F -- "是" --> H{"default 与 value"}
    H --> I["true/true→enabled; true/false→opt-out; false/true→opt-in; false/false→disabled"]
    I --> J["format: key (state)"]
    G --> E
    J --> E
    E --> K["configured 为空? none : join(', ')"]
    K --> L["输出 Feature flags + Configured + 可选 Unsupported"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["HashMap<String,bool>"] --> B["Vec<String> 排序键"]
    B --> C["受支持项: key (enabled|opt-out|opt-in|disabled)"]
    B --> D["未知项: key"]
    C --> E["Configured: list 或 none"]
    D --> F["Unsupported: list（非空才输出）"]
    E --> G["stderr [INF] 行"]
    F --> G
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant A as nats-server Start
    participant O as Options.FeatureFlags
    participant L as 日志
    A->>L: Version/Git/Name/ID
    A->>O: printFeatureFlags(opts)
    alt map 非空
        O->>O: keys 排序，受支持项分类，未知项归 Unsupported
        O-->>L:   Feature flags:
        O-->>L:     Configured:    ...
        O-->>L:     Unsupported:   ...（仅未知项存在）
    else 空
        O-->>A: 不输出
    end
    A->>L: Server is ready
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant M as main
    participant C as ServerConfig
    participant S as Server::start
    participant L as 日志(stderr)
    M->>C: config_from_cli 解析 feature_flags
    M->>M: 克隆 feature_flags
    M->>S: Server::start(config)
    S-->>M: RunningServer
    M->>L: [INF] Starting/Listening
    M->>L: feature_flag_log_lines（非空时逐行 [INF]...）
    M->>L: [INF] Server is ready
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成 `feature_flags_startup_log_matches_reference_nats_server`。
  分别启动官方 nats-server v2.15.4 与 nats-rs 候选二进制，**捕获 stderr**；配置
  `js_ack_fc_v2:true`、`js_api_reply_v2:true`、`js_raft_delete_range:false`、
  `js_snapshot_sources:true`、`unknown_flag:true`。
- 从双方 stderr 中截取 `Feature flags:`/`Configured:`/`Unsupported:` 起的正文，
  **1 个 normalized event** 完全一致：
  - `Feature flags:`
  - `Configured:    js_ack_fc_v2 (opt-in), js_api_reply_v2 (opt-in), js_raft_delete_range (opt-out), js_snapshot_sources (opt-in)`
  - `Unsupported:   unknown_flag`
- 候选侧还直接断言同样的期望三行（即使未设置参考二进制也能校验格式）。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s84-runtime`，无 WSL/Kiri；结果：Rust
  **484 passed / 0 failed**，lib **72**，WebSocket **50**，参考差分
  **326 passed / 0 failed，947 normalized events**，84 场景 / 420 图。证据在
  `artifacts/verification/v0.449.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.449.0`
  （4,235,776 字节）。
- 托管 CI 原生 Windows `main` run 52323380047、标签 `v0.449.0` run
  52323392219 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅在 CLI `main` 的启动期输出；库调用 `Server::start` 不自动写启动日志；配置热重载
  尚未实现，因此没有 reload 后的 Feature flags 日志。
- 日志前缀继续使用 nats-rs 的 `[INF]`，与官方 `[pid] date [INF]` 不逐字比较；只比较
  三方正文。官方日志级别/时间戳与 stdout/stderr 重定向行为不在本增量范围。
- 验证只覆盖一组非空配置（受支持四项 + 一个未知标志）；空配置不输出、多个未知项
  排序、仅未知项时 `Configured: none` 由同一格式化函数逻辑覆盖但未另做进程差分。
- `/varz.cpu` 仍固定 0；feature flag 实际业务语义、Connz/TLS、JWT/operator/多账户、
  慢消费者与 JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
