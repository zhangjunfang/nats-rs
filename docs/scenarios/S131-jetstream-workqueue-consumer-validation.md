# S131 JetStream WorkQueue consumer 校验（ack/deliver 策略与唯一性）

**范围**：v0.494.0。上游依据：`server/consumer.go` 的 `checkConsumerCfg`：
push 分支在 `MaxAckPending > 0 && AckPolicy == AckNone` 时返回 10082；
pull 分支在 `AckPolicy == AckNone && cfg.Retention == WorkQueuePolicy` 时返回 10084；
`addConsumerWithAssignmentAndMode` 在 WorkQueue 且非 Direct/Sourcing 时强制
`AckPolicy ∈ {AckExplicit, AckFlowControl}`（10098）与 `DeliverPolicy == DeliverAll`（10101）；
已有消费者时（`numLimitableConsumers() > 0`）要求新消费者带过滤且与既有过滤唯一：
无过滤 → 10099，重叠 → 10100；`partitionUnique` 对既有无过滤消费者（`subjf == nil`）
直接返回不唯一。更新已有消费者时：无过滤且消费者数 > 1 → 10099；
`!partitionUnique`（含既有无过滤消费者）→ 10100。

## 上游行为

- 校验顺序：`setConsumerConfigDefaults` → `checkConsumerCfg`（push 10082、pull 10084
  等）→ add 路径的 WorkQueue 检查（10098 → 10101 → 10099/10100）→ 更新已有消费者时
  的 WorkQueue 过滤唯一性检查（10099/10100）→ `updateConfig`。
- 错误码与描述：
  - 10082 `consumer requires ack policy for max ack pending`（push、ack=none、
    max_ack_pending>0）；
  - 10084 `consumer in pull mode requires explicit ack policy on workqueue stream`
    （pull、ack=none、stream=workqueue）；
  - 10098 `workqueue stream requires explicit ack`；
  - 10101 `consumer must be deliver all on workqueue stream`；
  - 10099 `multiple non-filtered consumers not allowed on workqueue stream`；
  - 10100 `filtered consumer not unique on workqueue stream`。
- 既有无过滤消费者与新过滤消费者重叠 → 10100；更新为无过滤且存在其他消费者 → 10099；
  更新为不相交过滤（如 `s131f.c`）→ 成功。

| 上游 | nats-rs |
|---|---|
| push 分支 10082 | `handle_js_api` consumer 创建路径：`config_is_push && ack_policy=="none" && max_ack_pending>0` → 10082（先于 WorkQueue 检查） |
| pull 分支 10084 | WorkQueue 创建块内：`!config_is_push && ack_policy=="none"` → 10084 |
| WorkQueue ack 策略 10098 | 创建块内：`ack_policy` 非 explicit/flow_control → 10098 |
| WorkQueue deliver 策略 10101 | 创建块内：`deliver_policy != "all"` → 10101 |
| 创建多无过滤/重叠 10099/10100 | 创建块：已有消费者且 `new_filters.is_empty()` → 10099；任一既有消费者无过滤或其过滤与 `new_filters` 相交 → 10100 |
| 更新唯一性 10099/10100 | 更新块：`new_filters.is_empty() && stream.consumers.len() > 1` → 10099；其余消费者无过滤或过滤相交 → 10100 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["CONSUMER.CREATE/UPDATE on WorkQueue stream"] --> B["默认值与通用解析（S125 已有）"]
    B --> C{"push + ack=none + max_ack_pending>0?"}
    C -- "是" --> D["400 / 10082"]
    C -- "否" --> E{"pull + ack=none?"}
    E -- "是" --> F["400 / 10084"]
    E -- "否" --> G{"ack_policy explicit 或 flow_control?"}
    G -- "否" --> H["400 / 10098"]
    G -- "是" --> I{"deliver_policy == all?"}
    I -- "否" --> J["400 / 10101"]
    I -- "是" --> K{"已有消费者?"}
    K -- "否" --> L["创建成功"]
    K -- "是" --> M{"新消费者无过滤?"}
    M -- "是" --> N["400 / 10099"]
    M -- "否" --> O{"与既有过滤相交 或 既有消费者无过滤?"}
    O -- "是" --> P["400 / 10100"]
    O -- "否" --> L
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["handle_js_api: CONSUMER.CREATE"] --> B["js_parse_consumer_config 默认值与通用校验"]
    B --> C{"push 且 ack=none 且 max_ack_pending>0?"}
    C -- "是" --> C1["10082"]
    C -- "否" --> D{"retention == workqueue?"}
    D -- "否" --> Z["普通创建/更新路径"]
    D -- "是" --> E{"pull 且 ack=none?"}
    E -- "是" --> E1["10084"]
    E -- "否" --> F{"ack_policy ∉ {explicit, flow_control}?"}
    F -- "是" --> F1["10098"]
    F -- "否" --> G{"deliver_policy ≠ all?"}
    G -- "是" --> G1["10101"]
    G -- "否" --> H{"action == update 且 consumer 已存在?"}
    H -- "否（创建）" --> I{"stream.consumers 非空?"}
    I -- "否" --> OK["创建成功（示例 BASE/FA/FB）"]
    I -- "是" --> J{"new_filters 为空?"}
    J -- "是" --> J1["10099"]
    J -- "否" --> K{"任一既有消费者无过滤或过滤相交?"}
    K -- "是" --> K1["10100"]
    K -- "否" --> OK
    H -- "是（更新）" --> L{"new_filters 为空且 consumers.len()>1?"}
    L -- "是" --> L1["10099"]
    L -- "否" --> M{"其他消费者无过滤或过滤相交?"}
    M -- "是" --> M1["10100"]
    M -- "否" --> U["js_apply_consumer_update 成功（示例 s131f.c）"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["ConsumerCreateRequest { config, action }"] --> B["js_parse_consumer_config → config（ack_policy / deliver_policy / max_ack_pending / filter_subjects）"]
    B --> C["stream.config.retention"]
    C --> D{"workqueue?"}
    D -- "否" --> E["现有通用校验"]
    D -- "是" --> F["config_is_push + ack_policy + deliver_policy + stream.consumers"]
    F --> G["js_error 10082 / 10084 / 10098 / 10101 / 10099 / 10100"]
    F --> H["filter_subjects 列表 与 既有 consumer.filter_subjects"]
    H --> I["js_filters_overlap 相交判断"]
    I --> J{"重叠或既有过滤为空"}
    J -- "是" --> K["10100 filtered consumer not unique"]
    J -- "否" --> L["创建/更新消费者"]
    L --> M["返回 consumer_create_response（无 error）"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats / 原始 API
    participant N as nats-server
    C->>N: CONSUMER.CREATE S131 NONEPUSH（ack=none，push 默认 max_ack_pending=0）
    N-->>C: 400 / 10098 workqueue stream requires explicit ack
    C->>N: CONSUMER.CREATE S131 NONEMAX（ack=none、max_ack_pending=5）
    N-->>C: 400 / 10082 consumer requires ack policy for max ack pending
    C->>N: CONSUMER.CREATE S131 PULLNONE（ack=none、pull）
    N-->>C: 400 / 10084 consumer in pull mode requires explicit ack policy on workqueue stream
    C->>N: CONSUMER.CREATE S131 LAST（deliver_policy=last）
    N-->>C: 400 / 10101 consumer must be deliver all on workqueue stream
    C->>N: CONSUMER.CREATE S131 BASE（explicit、all、无过滤）
    N-->>C: 创建成功
    C->>N: CONSUMER.CREATE S131 SECOND（无过滤）
    N-->>C: 400 / 10099 multiple non-filtered consumers not allowed on workqueue stream
    C->>N: CONSUMER.CREATE S131 FILTERED（filter s131.a）
    N-->>C: 400 / 10100 filtered consumer not unique on workqueue stream（既有 BASE 无过滤）
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats / 原始 API
    participant H as handle_js_api
    participant P as js_parse_consumer_config
    participant S as S131/S131F stream.consumers
    C->>P: CONSUMER.CREATE NONEPUSH / NONEMAX / PULLNONE / LAST
    P-->>C: 默认值与通用解析（S131 用例均通过）
    C->>H: 进入创建块
    H->>H: config_is_push、ack_policy、max_ack_pending 判定 → 10082
    H->>H: retention=workqueue：pull+none → 10084；ack → 10098；deliver → 10101
    H->>S: 检查 stream.consumers 是否为空
    C->>H: CONSUMER.CREATE BASE → 创建；SECOND → new_filters 空 → 10099
    C->>H: CONSUMER.CREATE FILTERED（s131.a）→ 既有 BASE filter_subjects 空 → 10100
    C->>H: CONSUMER.UPDATE FA（action=update）filter s131f.> → 与 FB 相交 → 10100
    C->>H: CONSUMER.UPDATE FA 无过滤且 consumers.len()>1 → 10099
    C->>H: CONSUMER.UPDATE FA filter s131f.c → 与 FB 不相交 → js_apply_consumer_update 成功
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增 `workqueue_consumer_validation_matches_reference_nats_server`：

- 官方 async-nats 创建 WorkQueue stream `S131`（subjects `s131.>`）与 `S131F`
  （subjects `s131f.>`），均为 memory storage。
- `S131` 创建用例与错误：
  - `NONEPUSH`（push、ack none、默认 max_ack_pending=0）→ 10098；
  - `ALLPUSH`（ack all）→ 10098；
  - `NONEMAX`（ack none、max_ack_pending=5）→ 10082；
  - `PULLNONE`（pull、ack none）→ 10084；
  - `LAST`/`NEW`/`START`（deliver last/new/by_start_sequence）→ 10101；
  - `BASE`（explicit、all、无过滤）→ 成功；
  - `SECOND`（无过滤）→ 10099；
  - `FILTERED`（filter `s131.a`，既有 BASE 无过滤）→ 10100。
- `S131F` 创建与更新用例：
  - `FA`（filter `s131f.a`）、`FB`（filter `s131f.b`）→ 成功；
  - `FOVER`（filter `s131f.>`）→ 10100；
  - `FUNFILTERED`（无过滤）→ 10099；
  - 更新 `FA` 为 `s131f.>` → 10100；更新 `FA` 为无过滤 → 10099；
    更新 `FA` 为 `s131f.c` → 成功。
- 全部错误响应 `error.code=400`、`err_code` 与 `description` 与官方一致；
  成功响应无 `error`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52648351997、标签 `v0.494.0` run 52648359654 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅验证 WorkQueue stream（memory）、非 Direct/Sourcing、消费者创建与更新校验：
  10082/10084/10098/10101/10099/10100；未验证 Direct/Sourcing consumer、
  sourcing consumers、`max_consumers` 限额、账户/流 consumer limits、rate limit 等
  其他通用校验、不同 `action` 组合、`pedantic` 交互。
- 未验证这些校验与 file store、集群（恢复/迁移）、多账户/tier 的交互。
- 未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、
  删除/reset 定时器、flow control 窗口、rate limit/sample、集群/leaf/gateway、
  API 412、mirror/source、域切换、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
