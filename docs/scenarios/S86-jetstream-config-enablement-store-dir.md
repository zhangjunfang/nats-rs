# S86 JetStream 配置启用与 `store_dir` 解析

**范围**：v0.451.0。上游依据：`server/opts.go` 的 `parseJetStream` 接受 bool、
字符串或 map。字符串大小写不敏感：`enabled`/`enable` 启用，`disabled`/`disable`
禁用，其他值报 `Expected 'enabled' or 'disabled' for string value, got '<value>'`。
map 默认启用，`enable`/`enabled` 严格布尔可覆盖；`store`/`store_dir`/`storedir`
设置 `Options.StoreDir`，若已有非空 `StoreDir` 则报
`Duplicate 'store_dir' configuration`。顶层 `store_dir`/`storedir` 也设置同一字段
并执行相同重复检查。上游 map 还支持 `strict`、`sync`/`sync_interval`、
`max_memory_store`/`max_mem_store`/`max_mem`、`max_file_store`/`max_file`、
`domain`、`limits`、加密键、TPM 等；这些仍不在本增量实现范围。

nats-rs 在 `config.rs` 新增 `apply_jetstream_config`，把 bool/字符串/map 归一化为
`ServerConfig.jetstream` 与 `ServerConfig.store_dir`：顶层和 map 内的 store
别名都受支持，空字符串归一化为 `None`（交给默认临时路径），重复非空 store_dir
返回与上游相同的错误。map 只接受 `enabled`/`enable` 与三个 store 别名；其他键
显式报“不支持”，不会静默忽略。`varz.jetstream` 与 `/jsz` 继续读取同一个
`store_dir`/`jetstream` 配置，因此配置文件和 CLI/库配置共用同一投影路径。

| 上游 | nats-rs |
|---|---|
| `jetstream: true/false` | `Value::Bool` 直接设置 `ServerConfig.jetstream` |
| `jetstream: "enabled"/"enable"/"disabled"/"disable"` | `Value::String` 大小写不敏感映射；非法字符串返回上游同文错误 |
| `jetstream { ... }` 默认启用 | `Value::Map` 的 `enabled` 初值 true |
| map `enable`/`enabled` 严格 bool | 非 bool 返回 `Expected 'true' or 'false' for bool value, got '...'` |
| map/顶层 `store`、`store_dir`、`storedir` | 设置 `ServerConfig.store_dir`；顶层只接受顶层 `store_dir`/`storedir` |
| 已有非空 `StoreDir` 时再次设置 → `Duplicate 'store_dir' configuration` | `self.store_dir.is_some()` 时返回同一错误；空字符串视为未设置 |
| map 未知字段进入配置错误 | 本实现显式返回 `unsupported jetstream configuration key ...`（子集边界） |

## 1. 业务流程图

```mermaid
flowchart LR
    A["启动/加载配置文件"] --> B["conf::parse 生成配置映射"]
    B --> C["apply_config_text 按键分派"]
    C --> D{"jetstream 值类型"}
    D -- "bool" --> E["直接启用/禁用"]
    D -- "字符串" --> F["enabled/enable 或 disabled/disable"]
    D -- "map" --> G["默认启用；enabled/enable 可覆盖"]
    G --> H["读取 store/store_dir/storedir"]
    I["顶层 store_dir/storedir"] --> H
    H --> J{"已有非空 store_dir?"}
    J -- "是" --> K["Duplicate 'store_dir' configuration"]
    J -- "否" --> L["保存 ServerConfig.store_dir"]
    E --> M["Server::start 使用配置"]
    F --> M
    L --> M
    M --> N["/varz.jetstream 与 /jsz 投影 store_dir"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["apply_jetstream_config(value)"] --> B{"Value 类型"}
    B -- "Bool" --> C["jetstream = value"]
    B -- "String" --> D["lowercase"]
    D --> E{"enabled/enable?"}
    E -- "是" --> F["jetstream = true"]
    E -- "否 disabled/disable?" --> G["jetstream = false"]
    E -- "否" --> H["错误 Expected 'enabled' or 'disabled' ..."]
    B -- "Map" --> I["enabled = true"]
    I --> J["遍历键（小写化）"]
    J --> K{"store/store_dir/storedir?"}
    K -- "是" --> L["读取字符串；检查已有 store_dir；保存或报重复"]
    K -- "否" --> M{"enabled/enable?"}
    M -- "是" --> N["严格 bool；更新 enabled"]
    M -- "否" --> O["不支持键错误"]
    L --> P["处理下一键"]
    N --> P
    O --> Q["返回错误"]
    P --> R{"遍历结束?"}
    R -- "否" --> J
    R -- "是" --> S["jetstream = enabled"]
    B -- "其他" --> T["Expected map, bool or string ..."]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["配置文本"] --> B["conf::parse"]
    B --> C["jetstream: Bool/String/Map"]
    B --> D["store_dir / storedir: String"]
    C --> E["apply_jetstream_config"]
    D --> F["顶层 store_dir 分支"]
    E --> G["ServerConfig.jetstream"]
    E --> H["ServerConfig.store_dir"]
    F --> H
    H --> I["<store_dir>/jetstream 或 <temp>/nats/jetstream"]
    G --> J["varz.jetstream 条件：启用/{}"]
    I --> K["/varz.jetstream.config.store_dir"]
    I --> L["/jsz.config.store_dir"]
    G --> M["Server::start JetStream/持久化路径"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 配置文件
    participant P as opts.go Parse/parseJetStream
    participant O as Options
    participant S as Server.Start
    participant V as /varz.jetstream
    C->>P: jetstream { store_dir / enabled } 或顶层 store_dir
    P->>O: 设置 JetStream=true/false 与 StoreDir
    P-->>C: 重复 store_dir / 非法值/类型返回错误
    S->>O: 读取 JetStream 与 StoreDir
    S->>S: dynJetStreamConfig 规范化路径
    S-->>V: JetStreamVarz.config.store_dir
    Note over P,C: map 还支持 strict/sync/max/domain/limits 等（S86 未对齐；后续由 S87 补齐 strict/sync/max/domain/limits.default_max_consumers）
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 配置文件
    participant L as ServerConfig::load_config_file
    participant A as apply_config_text
    participant J as apply_jetstream_config
    participant S as Server::start
    participant V as /varz.jetstream
    C->>L: 读取配置文本
    L->>A: 解析根映射并分派顶层键
    A->>A: store_dir/storedir → ServerConfig.store_dir
    A->>J: jetstream 值
    J->>J: Bool/String/Map、enabled 与 store 别名、重复检查
    J-->>A: ServerConfig.jetstream/store_dir
    L->>L: 记录 config_digest
    S->>S: 读取配置并启动 JetStream 子集
    S-->>V: 使用同一 store_dir 投影
```

## 6. 官方差分与结果

- 新增 lib 单测 `jetstream_enablement_and_store_dir_forms_parse`：覆盖 map
  `store_dir` 默认启用、`store` 别名 + `enabled`、顶层 `store_dir` +
  `jetstream: true`、顶层 `storedir` + 字符串启用、map `enabled: false`、
  字符串禁用、空 store_dir 后可再次设置、重复 store_dir 错误、非法字符串/
  类型/布尔值以及未支持 map 键错误。
- 新增 websocket 集成
  `jetstream_config_file_enablement_and_store_dir_match_reference_nats_server`：
  候选进程内调用 `load_config_file` 加载配置，官方 nats-server v2.15.4
  进程加载等价配置；每个变体都使用独立的 store 目录和异步官方 async-nats
  客户端连接。三个变体各产生 2 个 normalized events：
  1. `map_store_dir`：`jetstream { store_dir: ... }`，初始与连接后；
  2. `top_level_string_enable`：顶层 `store_dir` + `jetstream: "enabled"`；
  3. `map_disabled`：`jetstream { enabled: false, store_dir: ... }`，双方均为
     `jetstream: {}`。
- 比较前将 `config.store_dir` 归一化为 `<store_dir>` 并记录 `store_dir_ok`；
  启用变体的完整 `config`/`stats`/`limits` 与 S85 一致，禁用变体的
  `/varz.jetstream` 为 `{}`。S85/S86 的官方进程测试在 TCP readiness 探测后
  显式等待 `/varz.connections=0`，避免把探测连接计入初始事件。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s86-runtime`，无 WSL/Kiri；结果：Rust
  **487 passed / 0 failed**，lib **73**，WebSocket **52**，参考差分
  **328 passed / 0 failed，955 normalized events**（official async-nats
  **325** + raw/进程 3），86 场景 / 430 图。证据在
  `artifacts/verification/v0.451.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.451.0`
  （4,247,040 字节）。
- 托管 CI 原生 Windows `main` run 52340159593、标签 `v0.451.0` run
  52340171718 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 只实现 JetStream 的启用语义与 store_dir 解析；map 中的 `strict`、
  `sync`/`sync_interval`、`max_memory_store`/`max_file_store`、`domain`、
  `limits`、加密/TPM/unique_tag 等字段在 S86 时尚未支持，遇到时会显式报不支持（后续由 S87 补齐 strict/sync/max/domain/limits.default_max_consumers；其余仍未支持）。
- 顶层只支持 `store_dir`/`storedir`；不实现配置变量、include、环境插值、
  热重载或其他顶层 JetStream 选项。
- 官方字符串/布尔/重复错误文本用于候选单测，但不做逐字进程差分；官方 map
  其他字段接受而候选拒绝的差异保留为边界。
- 默认（未配置 store_dir）时 `/varz.jetstream` 的临时路径未做进程差分；真实
  filestore 格式/统计、`/jsz` 的 max_memory/max_storage、`/varz.cpu`、其余
  P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；**不是完整
  nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B
  后置门禁不启动。
