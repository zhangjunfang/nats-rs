# S82 `/varz.config_digest` 配置规范 JSON 哈希

**范围**：v0.447.0。上游依据：`conf.ParseFileWithChecksDigest` 读取并解析配置文件后，
调用 `configDigest(m)`：以 `sha256.New()` 建立哈希，`json.NewEncoder(digest).Encode(m)`
序列化解析得到的配置映射，最后输出 `sha256:%x`。Go 的 `encoding/json` 对映射按
**原始键名大小写**的字节序排序；`configDigest` 发生在 `Options.processConfigFile`
把键转小写之前。编码器默认转义 HTML 字符（`<`→`\u003c`、`>`→`\u003e`、`&`→`\u0026`）
与 U+2028/U+2029，控制字符按 `\u00xx`（`\n/\r/\t` 使用短转义），并在末尾写入换行。
因此注释、空白、键顺序与端口覆盖不改变 digest（只要解析后的映射相同）。

nats-rs 在 `ServerConfig` 增加 `config_digest: String`：`load_config_file` 成功解析后，
使用 `append_go_canonical_json` 按 Go 规则序列化 `conf::Value`（保留原始键名、排序、
HTML 转义、U+2028/U+2029/控制字符、整数与浮点格式、数组顺序），追加换行后计算
SHA-256 并保存为 `sha256:<hex>`；`varz_json` 输出 `config_digest`。未从文件加载的
程序化配置保持空字符串，与上游 `ProcessConfigString` 不改写 digest 的行为一致。

| 上游 | nats-rs |
|---|---|
| `ParseFileWithChecksDigest` → `conf.configDigest(m)` | `ServerConfig::load_config_file` 解析后调用 `config_digest_for_value` |
| `json.NewEncoder(digest).Encode(m)` 的映射排序/HTML 转义/换行 | `append_go_canonical_json` 的 BTreeMap 排序、`go_json_escape`、末尾 `\n` |
| 解析映射键保留原始大小写，后续选项处理才小写化 | canonical JSON 保留 `conf::Value` 原始键名；`apply_config_text` 查找时大小写不敏感 |
| `Varz.ConfigDigest` 输出 `opts.configDigest` | `varz_json["config_digest"] = config.config_digest` |
| 程序化 `ProcessConfigString` 不设置文件 digest | `apply_config_text` 不写入 `config_digest`，文件加载才设置 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["启动时加载配置文件"] --> B["conf 解析得到配置映射"]
    B --> C["保留原始键大小写的规范 JSON 序列化"]
    C --> D["追加换行并 SHA-256"]
    D --> E["ServerConfig.config_digest = sha256:hex"]
    E --> F["GET /varz 输出 config_digest"]
    G["重新排序、注释、空白变化但映射相同"] --> B
    H["端口通过 CLI/程序化覆盖，不进入配置文件映射"] --> F
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["load_config_file"] --> B["fs::read_to_string"]
    B --> C["apply_config_text 解析并应用选项"]
    C --> D["conf::parse 再次得到 root"]
    D --> E["append_go_canonical_json"]
    E --> F["Map: BTreeMap 按原始键排序；键/值按 Go 字符串规则转义"]
    E --> G["Array: 保序；Int/Float/Bool 按 Go JSON 数值/字面量"]
    F --> H["追加换行"]
    G --> H
    H --> I["SHA-256"]
    I --> J["config_digest = sha256:hex"]
    C --> K["Options 处理时将键按大小写不敏感匹配"]
    J --> L["varz_json 投影"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["配置文件文本"] --> B["conf::Value::Map(Vec<(key, value)>)"]
    B --> C["BTreeMap<String, &Value> 原键排序"]
    C --> D["规范 JSON 字节流 + \n"]
    D --> E["SHA-256"]
    E --> F["sha256:<64 hex>"]
    F --> G["ServerConfig.config_digest"]
    G --> H["/varz.config_digest"]
    I["字符串 < > & 与控制/行分隔字符"] --> D
    J["整数/浮点/Bool/数组"] --> D
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant A as nats-server 启动
    participant C as conf.ParseFileWithChecksDigest
    participant J as encoding/json
    participant H as SHA-256
    participant V as Varz
    A->>C: 读取配置文件
    C->>C: 解析为 map[string]any（保留原始键大小写）
    C->>J: NewEncoder(digest).Encode(m)
    J-->>C: 排序后的 JSON + 换行（默认 HTML 转义）
    C->>H: 写入字节
    H-->>C: digest bytes
    C-->>A: "sha256:<hex>"
    A->>V: opts.configDigest
    Note over A,V: client 连接、动态统计更新后 config_digest 保持不变
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant A as nats-rs ServerConfig
    participant P as conf::parse
    participant J as append_go_canonical_json
    participant H as SHA-256
    participant V as varz_json
    A->>P: load_config_file 读取文本并解析
    P-->>A: Value::Map（原键大小写）
    A->>J: 遍历 Value
    J-->>A: 排序 + Go 字符串/数值转义 + 换行
    A->>H: Sha256::digest
    H-->>A: hex
    A->>A: config_digest = "sha256:<hex>"
    A->>V: config.config_digest
    Note over A,V: 官方 async-nats 客户端连接后 connections=1，digest 保持不变
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成 `varz_config_digest_matches_reference_nats_server`。
  配置文件包含注释、原始大写的 `Host` 键、`server_name: "s82-<&>"` 与
  `write_deadline: "10s"`；端口通过 nats-rs 程序化覆盖和官方 `-p`/`-m` CLI 覆盖，
  不进入配置文件映射。
- **2 个 normalized events** 与官方 nats-server v2.15.4 Windows 进程一致：
  1. `config_digest_initial`：`/varz.config_digest` 相同；
  2. `config_digest_with_client`：官方 async-nats 客户端连接后 `connections=1`，
     digest 仍保持不变且相同。
- 单元测试 `config_digest_matches_go_canonical_json`：对
  `host/port/http_port/max_payload` 小写配置断言官方已知 digest
  `sha256:33fcc532262294d21dfddc7996328f1bd3bfb440f9bf0137bfaa6e466d58240c`；
  并断言 `<&>` 的 HTML 转义、键排序与 `write_deadline: 1.5` 的规范 JSON。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s82-runtime`，无 WSL/Kiri；结果：Rust
  **482 passed / 0 failed**，lib **72**，WebSocket **48**，参考差分
  **324 passed / 0 failed，944 normalized events**，82 场景 / 410 图。证据在
  `artifacts/verification/v0.447.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.447.0`
  （4,222,464 字节）。
- 托管 CI 原生 Windows `main` run 52301905657、标签 `v0.447.0` run
  52301916287 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- `config_digest` 只覆盖 nats-rs 已支持的配置子集（无 variables/include/环境变量/
  完整 HOCON）；非标准浮点极值、重复键、手工构造 `Value` 等边界未逐一官方差分。
- 保留原始键大小写是上游 `conf` 解析映射的行为；`apply_config_text` 选项应用仍按
  大小写不敏感查找。程序化 `apply_config_text` 不写 digest；只有 `load_config_file`
  设置，延续上游 `ProcessConfigString`/`ProcessConfigFile` 的差异。
- `varz.cpu` 仍固定为 0（官方为真实 PDH 进程 CPU 百分比），本轮未修复；`config_digest`
  已从空字符串变为真实文件哈希。
- 其余 P0、Connz/TLS、JWT/operator/多账户、慢消费者与 JetStream 缺口未完成；
  **不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B
  后置门禁不启动。
