# S87 JetStream `strict`/`sync`/max/`domain`/`limits` 配置与监控投影

**范围**：v0.452.0。上游依据：`server/opts.go` 的 `parseJetStream` map 分支支持
`strict`、`sync`/`sync_interval`、`max_memory_store`/`max_mem_store`/`max_mem`、
`max_file_store`/`max_file`、`domain` 与 `limits`。`strict` 反转后存为
`NoJetStreamStrict`；`sync` 为 `always` 时设置 `SyncAlways=true` 并保留 2 分钟
默认间隔，否则解析 Go duration（整数按秒）；大小字段接受 int64 或带 K/M/G/T
后缀的字符串；`domain` 为字符串；`limits` 为映射，其中
`default_max_consumers` 为整数（0 最终回落 1000）。

上游 `setDefaults` 默认 `SyncInterval=2m`、`DefaultMaxConsumers=1000`；
`JetStreamConfig` 的 `strict`、`sync_interval`、`sync_always`、`domain`、
`compress_ok` 均带 `omitempty`。`Server.Start` 构造配置时 `CompressOK=true`；
`EnableJetStream` 在 max_memory 或 max_storage 不大于 0 时走动态配置（动态配置
不保留 `CompressOK`），两者均显式为正时保留 `compress_ok=true`。因此
`/varz.jetstream.config` 中：`strict=false` 省略、`sync_interval=0` 省略、
`sync_always` 仅 true 输出、`domain` 仅非空输出、`compress_ok` 仅两个 max 均
显式为正值时输出。

nats-rs 在 `ServerConfig` 增加：
`jetstream_strict`（默认 true）、`jetstream_sync_interval`（默认 120s）、
`jetstream_sync_always`、`jetstream_domain`、`jetstream_max_memory: Option<i64>`、
`jetstream_max_storage: Option<i64>`、`jetstream_default_max_consumers`（默认
1000）。`apply_jetstream_config` 解析上述 map 字段，`max_memory`/`max_storage`
在显式非负值时覆盖默认的物理内存 `/4*3` 与 1 TiB；负值保持动态默认。
`/varz.jetstream.config` 按上游 omitempty 规则投影，`limits.default_max_consumers`
使用配置值；`/jsz.config` 同样投影 strict/sync/always/domain/compress_ok 与
limits，但为保持既有 S38/S39/S42 合同，`/jsz` 的 `max_memory`/`max_storage` 仍为 0。
这些字段当前只影响监控投影与配置保存，不代表 JetStream domain 路由、严格
payload 解析或压缩算法语义已实现。

| 上游 | nats-rs |
|---|---|
| `strict` bool 反转存 `NoJetStreamStrict` | `jetstream_strict`；false 时 `/varz`、`/jsz` 的 config 省略 strict |
| `sync`/`sync_interval`：`always`、Go duration、整数秒 | `jetstream_sync_interval` + `jetstream_sync_always`；0 省略 sync_interval，`always` 输出 120s 与 sync_always=true |
| `max_memory_store`/`max_mem_store`/`max_mem`：int64 或 K/M/G/T 字符串 | `jetstream_max_memory: Option<i64>`，`parse_storage_size`；非负覆盖 `/varz` max_memory，负值回退动态值 |
| `max_file_store`/`max_file` | `jetstream_max_storage: Option<i64>`；非负覆盖 `/varz` max_storage，负值回退 1TiB |
| `domain` 字符串 | `jetstream_domain`；非空才输出 config.domain（仅投影，无域路由） |
| `limits.default_max_consumers`，0 → 1000 | `jetstream_default_max_consumers`；默认/0 为 1000，负值保留 |
| `CompressOK=true`，动态配置时不保留；两 max 均显式正值时 varz 输出 | 仅 `jetstream_max_memory` 与 `jetstream_max_storage` 均 `Some(>0)` 时输出 `compress_ok=true` |

## 1. 业务流程图

```mermaid
flowchart LR
    A["jetstream <- { ... } 配置映射"] --> B["apply_jetstream_config 解析字段"]
    B --> C["strict / sync / max_memory / max_file / domain / limits"]
    C --> D["ServerConfig JetStream 运行时字段"]
    D --> E["Server::start 启动 JetStream 子集"]
    E --> F["/varz.jetstream.config 与 limits"]
    E --> G["/jsz.config 与 limits（max 仍 0 子集）"]
    F --> H["监控 JSON 投影"]
    G --> H
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["Map 字段分发"] --> B{"键"}
    B -- "strict" --> C["严格 bool → jetstream_strict"]
    B -- "sync / sync_interval" --> D{"字符串 always?"}
    D -- "是" --> E["sync_always=true；间隔 120s"]
    D -- "否" --> F["parse_duration 或整数秒；非法报错"]
    B -- "max_memory_store 别名" --> G["parse_storage_size → Option<i64>"]
    B -- "max_file_store 别名" --> H["parse_storage_size → Option<i64>"]
    B -- "domain" --> I["字符串 → jetstream_domain"]
    B -- "limits" --> J["映射；default_max_consumers 整数；0→1000；其他键报不支持"]
    C --> K["ServerConfig"]
    E --> K
    F --> K
    G --> K
    H --> K
    I --> K
    J --> K
    K --> L["varz 投影：非负覆盖/负值回退默认；omitempty 字段按条件输出"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["配置文本 jetstream { ... }"] --> B["conf::Value::Map"]
    B --> C["strict / sync_interval / max_memory_store / max_file_store / domain / limits"]
    C --> D["ServerConfig 运行时字段"]
    D --> E["/varz.jetstream.config"]
    D --> F["/varz.jetstream.limits.default_max_consumers"]
    D --> G["/jsz.config（max_memory/max_storage 保持 0）"]
    D --> H["物理默认 max_memory 与 1TiB 默认 max_storage"]
    E --> I["监控 JSON"]
    F --> I
    G --> I
    H --> E
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 配置文件
    participant P as opts.go parseJetStream / setDefaults
    participant O as Options
    participant S as Server.Start / EnableJetStream
    participant V as /varz.jetstream
    C->>P: strict、sync、max_memory_store、max_file_store、domain、limits
    P->>O: 解析字段并应用默认值
    S->>O: 读取 JetStreamMaxMemory/JetStreamMaxStore/Sync/Domain/Limits
    alt 两个 max 均显式 > 0
        S->>S: 保留 CompressOK=true；StoreDir 追加 jetstream
    else 任一 max <= 0
        S->>S: dynJetStreamConfig（CompressOK 不保留）
    end
    S-->>V: JetStreamVarz.config 与 limits
    Note over V: false/0/空字符串字段按 omitempty 省略
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 配置文件
    participant L as load_config_file
    participant A as apply_jetstream_config
    participant F as ServerConfig 运行时字段
    participant S as Server::start
    participant V as varz/jsz JSON
    C->>L: jetstream { strict/sync/max/domain/limits }
    L->>A: 解析 map 字段
    A->>F: strict、sync_interval、sync_always、max 值、domain、limits
    A-->>L: 错误或成功
    S->>F: 读取字段并启动 JetStream 子集
    S->>V: 生成 varz.jetstream.config 与 limits
    S->>V: 生成 jsz.config（保留 max=0 子集）
    V-->>C: 监控 JSON
```

## 6. 官方差分与结果

- 新增 lib 单测 `jetstream_runtime_fields_and_limits_parse`：覆盖全量配置
  （strict=false、sync_interval=5s、max_memory_store=1G、max_file_store=2G、
  domain、limits.default_max_consumers=17）、`max_mem`/`max_file`/`sync=always`/
  default=0 别名、sync 整数秒、零值 max、负消费者限制、非法 duration/size、
  limits 非映射、非整数消费者限制、未知 limits 键与 strict 非 bool。
- 新增 websocket 集成
  `jetstream_runtime_config_fields_match_reference_nats_server`：候选进程内
  `load_config_file`，官方进程加载等价配置；3 个变体各 2 个 normalized events，
  共 **6 events**：
  1. `all_overrides`：全字段覆盖，验证 strict 省略、1G/2G、5s、domain、
     sync_always 省略、compress_ok=true 与 default_max_consumers=17；
  2. `sync_always`：验证 sync_always=true、默认 120s 与默认 limits；
  3. `zero_overrides`：max=0、sync=0、limits=0，验证 sync_interval 省略、
     max_memory/max_storage=0、default_max_consumers=1000。
- 每个变体都使用独立 store 目录和官方 async-nats 客户端连接；比较前仅归一化
  `config.store_dir`。S85/S86/S87 的官方进程测试均等待 readiness 探测连接数归零。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s87-runtime`，无 WSL/Kiri；结果：Rust
  **489 passed / 0 failed**，lib **74**，WebSocket **53**，参考差分
  **329 passed / 0 failed，961 normalized events**（official async-nats
  **326** + raw/进程 3），87 场景 / 435 图。证据在
  `artifacts/verification/v0.452.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.452.0`
  （4,252,672 字节）。
- 托管 CI 原生 Windows `main` run 52346746823、标签 `v0.452.0` run
  52346757995 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- S87 时只支持 `limits.default_max_consumers`；`max_ack_pending`、`max_ha_assets`、
  `max_request_batch`、`duplicate_window`、`batch` 等 limits 字段未实现并显式报错
  （后续由 S88 补齐其余 JSLimitOpts）。
- 仍不支持 `key`/加密、`prev_key`、`cipher`、`tpm`、`unique_tag`、`extension_hint`、
  `max_outstanding_catchup`、`max_buffered_size` 等其他 map 字段。
- `domain` 仅配置与监控投影，不是 domain 路由；`strict` 仅投影，不改变候选
  JSON stream 解析策略；`compress_ok` 仅按上游动态/显式配置条件投影，不表示
  压缩实现。
- `/jsz` 的 `max_memory`/`max_storage` 仍固定 0；默认 `store_dir` 临时路径、
  非 Windows 物理内存探测、配置 include/变量/热重载、真实 filestore stats 未完成。
- 官方差分只比较 `/varz.jetstream`；`/jsz.config` 的 strict/sync/always/domain/
  compress_ok/limits 新字段由代码投影且默认配置回归通过，但未做 override 的
  官方进程差分（其 max_memory/max_storage 仍保持 0 子集）。
- `/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/
  JetStream 业务缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
