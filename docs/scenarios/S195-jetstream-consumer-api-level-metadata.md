# S195 JetStream 消费者 API level 静态元数据与 pause/update/LIST 投影

**范围**：v0.558.0。修复消费者 `config.metadata._nats.req.level` 始终写死为 `0` 的问题。上游 `setStaticConsumerMetadata` 会按消费者实际使用的特性计算所需 API level：非零 `pause_until`、任意 priority policy/pinned TTL/priority group 需要级别 1；`ack_policy=flow_control` 需要级别 4。候选此前在创建和启动路径都固定写入 0，且 `CONSUMER.LIST` 再次硬编码 0，导致创建响应、INFO、暂停接口、暂停后更新及 LIST 的 metadata 与参考不一致。

- **上游依据**：
  - `jetstream_versioning.go setStaticConsumerMetadata` 计算 `requiredApiLevel = max(features)`：`PauseUntil != nil && !PauseUntil.IsZero()` → 1；`PriorityPolicy != PriorityNone || PinnedTTL != 0 || len(PriorityGroups) > 0` → 1；`AckPolicy == AckFlowControl` → 4；写入 `cfg.Metadata["_nats.req.level"] = strconv.Itoa(requiredApiLevel)`。
  - `jetstream_api.go jsConsumerCreateRequest` 在创建/更新前调用 `setStaticConsumerMetadata(&req.Config)`；若消费者已存在，还会把现有 `PauseUntil` 保留到请求配置后再计算，因此普通更新不会清除暂停所需级别。
  - `jsConsumerPauseRequest` 在暂停或恢复后更新本地配置并调用 `setStaticConsumerMetadata`，所以 PAUSE 接口会重新计算 `_nats.req.level`。
  - 创建与 INFO 响应通过 `setDynamicConsumerInfoMetadata` 增加 `_nats.level`、`_nats.ver`；`CONSUMER.LIST` 使用存储配置的 `info()`，只输出持久化的 `_nats.req.level`，不包含动态版本字段。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - 新增 `js_consumer_required_api_level`，按有效配置计算 pause/priority/flow-control 的最大级别；零时间 `0001-01-01T00:00:00Z` 的 pause 不算非零。
  - 创建解析的 metadata 投影使用计算结果代替固定 `0`；创建/INFO 仍保留 `_nats.level=5` 与 `_nats.ver=2.15.4`。
  - `CONSUMER.LIST` 从存储 metadata 读取 `_nats.req.level`，不再固定写 `0`，并继续过滤动态字段。
  - 消费者更新在应用字段后重新计算静态 metadata，保留既有 `pause_until` 及其所需级别。
  - PAUSE 接口在写入/移除 `pause_until` 后重新计算静态 metadata。
- **测试**：[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>) 新增 `consumer_api_level_metadata_matches_reference_nats_server`（S195，1 normalized event）。同一条 `S195` memory stream 上覆盖：
  - **A（普通显式 ACK pull）**：要求级别 0，创建响应与 INFO 的 `_nats.req.level="0"`、动态字段 `_nats.level="5"`/`_nats.ver="2.15.4"`。
  - **B（创建时 `pause_until=2099-01-01T00:00:00Z`）**：要求级别 1。
  - **C（`priority_policy=overflow` + `priority_groups=["g1"]`）**：要求级别 1。
  - **D（`ack_policy=flow_control` 的 push 消费者，heartbeat 1s、max_ack_pending 10）**：要求级别 4。
  - **E（暂停接口生命周期）**：普通消费者经 `CONSUMER.PAUSE` 暂停到 2099 后 INFO `_nats.req.level=1`；恢复为零时间后 INFO 回到 0。
  - **F（暂停后更新）**：先暂停到 2099，再以 `action=update` 提交不含 pause 的配置并修改 description。参考保留原有暂停并保持 `_nats.req.level=1`；更新响应与 INFO 均应保留该级别。候选修复前更新路径会重新得到 0（或沿用创建时 0）。
  - **CONSUMER.LIST**：列表按名称排序，逐个比较 6 个消费者的 `config.metadata`，仅包含 `_nats.req.level`，且各级别与创建/暂停/更新后状态一致。
- **结果与敏感性**：
  - 修复前运行 S195，失败于 10 个事件键：`b_create`、`b_info`、`c_create`、`c_info`、`d_create`、`d_info`、`e_info_paused`、`f_update`、`f_info`、`list`。A、`e_info_resumed` 等其他事件一致（均为级别 0）。
  - 临时令 `js_consumer_required_api_level` 的返回值始终为 0，S195 重新出现同样的 10 个差异；恢复后 S195 与全部 44 项 consumer 相关 websocket 回归通过，clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory stream、durable pull（flow-control 场景为 push）、无消息交付、官方 async-nats 原始请求；未验证带时区偏移的 pause 时间、暂停定时器自然到期后的 metadata、priority 运行期 pin、其他资源类型的 version metadata、动态字段在持久化快照中的分离、消费者/服务器重启、file、limits、集群复制、typed async-nats 完整 Config 路径。只比较 metadata 中 `_nats.req.level`、`_nats.level`、`_nats.ver` 及 LIST 投影，不扩展为完整 versioning 语义。
- 其余 JetStream、调度、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## 1. 业务流程图

```mermaid
flowchart LR
    A["消费者创建/更新/PAUSE 请求"] --> B["校验与默认值"]
    B --> C["setStaticConsumerMetadata 等价计算"]
    C --> D{"特性所需最大 API level"}
    D -- "普通消费者" --> E0["_nats.req.level=0"]
    D -- "非零 pause 或 priority" --> E1["_nats.req.level=1"]
    D -- "ack_policy=flow_control" --> E4["_nats.req.level=4"]
    E0 --> F["存储消费者配置"]
    E1 --> F
    E4 --> F
    F --> G["CREATE/UPDATE/INFO 响应：加动态 _nats.level/_nats.ver"]
    F --> H["CONSUMER.LIST：只输出持久化 _nats.req.level"]
    F --> I["PAUSE 接口重算 req.level"]
    I --> F
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_consumer_required_api_level(config)"] --> B["required=0"]
    B --> C{"pause_until 非零?"}
    C -- "是" --> D["required=max(required,1)"]
    C -- "否" --> E{"priority_policy != none 或 timeout != 0 或 groups 非空?"}
    D --> E
    E -- "是" --> F["required=max(required,1)"]
    E -- "否" --> G{"ack_policy == flow_control?"}
    F --> G
    G -- "是" --> H["required=max(required,4)"]
    G -- "否" --> I["返回 required"]
    H --> I
    I --> J["写入 config.metadata._nats.req.level"]
    J --> K["CREATE/INFO 保留动态字段；LIST 仅保留 req.level"]
    J --> L["PAUSE 后重算；UPDATE 后基于保留的 pause 重算"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["消费者配置与特性"] --> B["pause_until（非零 UTC 时间）"]
    A --> C["priority_policy/priority_timeout/priority_groups"]
    A --> D["ack_policy=flow_control"]
    B --> E["required API level"]
    C --> E
    D --> E
    E --> F["config.metadata._nats.req.level"]
    F --> G["存储配置"]
    G --> H["CREATE 响应：req.level + level=5 + ver=2.15.4"]
    G --> I["CONSUMER.INFO：同动态投影"]
    G --> J["CONSUMER.LIST：仅 req.level"]
    G --> K["CONSUMER.PAUSE：更新 pause_until 后重算"]
    K --> G
    G --> L["UPDATE：保留已有 pause 后重算"]
    L --> G
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant M as 消费者存储配置
    C->>S: CONSUMER.CREATE pause_until=2099
    S->>S: setStaticConsumerMetadata → req.level=1
    S->>M: 存储 pause_until 与 metadata
    S-->>C: consumer_create_response（动态字段已添加）
    C->>S: CONSUMER.CREATE ack_policy=flow_control
    S->>S: setStaticConsumerMetadata → req.level=4
    S->>M: 存储 flow_control 消费者
    S-->>C: consumer_create_response
    C->>S: CONSUMER.PAUSE 2099
    S->>S: 更新 pause_until 后重算
    S->>M: 保存 req.level=1
    C->>S: CONSUMER.INFO
    S-->>C: config.metadata.req.level=1（含动态字段）
    C->>S: CONSUMER.CREATE action=update（不含 pause）
    S->>S: 先保留既有 pause，再计算 req.level=1
    S->>M: 更新 description 与其他字段
    S-->>C: 更新响应（req.level=1）
    C->>S: CONSUMER.LIST
    S-->>C: 各消费者 metadata 仅有持久化 req.level
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.558.0
    participant P as js_parse_consumer_config_with_limits
    participant M as JsConsumer.config
    C->>S: CONSUMER.CREATE pause_until=2099
    S->>P: 解析并校验
    P->>P: js_consumer_required_api_level → 1
    P->>M: metadata.req.level=1，另存动态 level/ver
    S-->>C: consumer_create_response
    C->>S: CONSUMER.CREATE ack_policy=flow_control
    S->>P: 解析并校验
    P->>P: js_consumer_required_api_level → 4
    S->>M: metadata.req.level=4
    S-->>C: consumer_create_response
    C->>S: CONSUMER.PAUSE 2099
    S->>M: 写入 pause_until 后重算 req.level=1
    C->>S: CONSUMER.INFO
    S-->>C: config.metadata.req.level=1
    C->>S: CONSUMER.CREATE action=update（不含 pause）
    S->>M: 应用字段后保留 pause 并重算 req.level=1
    S-->>C: 更新响应
    C->>S: CONSUMER.LIST
    S-->>C: 读取存储 req.level，过滤 level/ver
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `setStaticConsumerMetadata` | `js_consumer_required_api_level` | pause/priority→1，flow_control→4，否则 0 |
| 创建/更新前 `setStaticConsumerMetadata` | 消费者解析 metadata 投影 | CREATE/UPDATE 响应与 INFO 使用计算值 |
| `jsConsumerPauseRequest` 本地分支 | `CONSUMER.PAUSE` 处理器 | pause 后更新 `_nats.req.level` |
| 更新时保留现有 `PauseUntil` | `js_apply_consumer_update` 末尾重算 | 更新不清除暂停所需级别 |
| `setDynamicConsumerInfoMetadata` | 消费者配置动态 metadata 投影 | CREATE/INFO 含 `_nats.level`/`_nats.ver` |
| CONSUMER.LIST `o.info()` | `js_consumer_list_item` | LIST 只保留持久化 `_nats.req.level` |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.558.0。
- **覆盖**：S195A 普通消费者级别 0、B pause 创建级别 1、C priority 创建级别 1、D flow_control 创建级别 4、E PAUSE/恢复级别切换、F 暂停后更新保留级别、最终 CONSUMER.LIST 全量 metadata。
- **未覆盖**：见上方边界；不将本场景扩展为完整消费者 versioning、priority 运行期、持久化快照、集群或完整 JetStream。
- **托管CI核验**：v0.558.0 原生 Windows `main` run 53079196013、标签 `v0.558.0` run 53079202353 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S195 及全部 604 项测试。

- **结论**：消费者 `_nats.req.level` 现按 pause/priority/flow_control 计算，CREATE/INFO/PAUSE/UPDATE/LIST 投影一致；修复前 10 个事件差异，强制级别为 0 可重现。该增量是消费者 version metadata 的局部对齐，**不代表完整 nats-server v2.15.4 1:1 或 1.0**。
