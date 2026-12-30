# S148 JetStream 消费者 API action 语义

**范围**：v0.511.0。实现上游 `CreateConsumerRequest.Action`（`ConsumerAction`）的 JSON 枚举与创建/更新语义：

- `ConsumerAction.UnmarshalJSON` 只接受空字符串 `""`（`create_or_update`）、`"create"`、
  `"update"`；其他原始 JSON 值在 API 解码阶段返回 **400/10025
  `invalid JSON: unknown consumer action: <raw JSON>`**。
- `action="update"` 且消费者不存在 → **400/10149 `consumer does not exist`**。
- `action="create"` 且消费者已存在：
  - 规范化配置相同 → 返回既有消费者成功；
  - 配置不同 → **400/10148 `consumer already exists`**（上游比较前先
    `copyConsumerMetadata` 复制版本元数据）。
- action 缺省（Go 零值）或显式 `""` 为 `create_or_update`：消费者存在则更新，不存在则创建。

## 1. 业务流程图

```mermaid
flowchart LR
    A["消费者 API 请求 action"] --> B{"action 枚举合法?"}
    B -- "否" --> E1["400/10025 invalid JSON: unknown consumer action: <raw>"]
    B -- "create" --> C{"消费者存在?"}
    C -- "否" --> G["创建成功"]
    C -- "是" --> D{"配置相同?"}
    D -- "是" --> G
    D -- "否" --> E2["400/10148 consumer already exists"]
    B -- "update" --> F{"消费者存在?"}
    F -- "否" --> E3["400/10149 consumer does not exist"]
    F -- "是" --> H["更新成功"]
    B -- "缺省/空字符串" --> I{"消费者存在?"}
    I -- "是" --> H
    I -- "否" --> G
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_consumer_config_with_limits（action JSON 检查）"] --> B{"action ∈ {\"\", create, update}"}
    B -- "否" --> E1["400/10025 unknown consumer action"]
    B -- "是" --> C["handle_js_api: action 解析"]
    C --> D["update_action = action 为空 或 update"]
    D --> E{"update_action"}
    E -- "是" --> F{"消费者存在?"}
    F -- "是" --> G["js_apply_consumer_update → 成功"]
    F -- "否" --> H{"action == update?"}
    H -- "是" --> E2["400/10149 consumer does not exist"]
    H -- "否（create_or_update）" --> I["创建"]
    E -- "否（action=create）" --> J{"消费者存在?"}
    J -- "否" --> I
    J -- "是" --> K{"existing.config == config?"}
    K -- "否" --> E3["400/10148 consumer already exists"]
    K -- "是" --> L["返回既有消费者成功"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["请求 action 原始值（缺省=零值 create_or_update）"] --> A["JSON 枚举校验"]
    A -- "非法" --> E1["400/10025：unknown consumer action + 原始值"]
    A -- "create/update/空" --> B["action 字符串"]
    B --> C{"消费者名字查找"}
    C -- "存在 + create" --> D["比较规范化 config（含版本 metadata 复制）"]
    D -- "不同" --> E2["400/10148"]
    D -- "相同" --> F["成功响应"]
    C -- "缺省 + 存在" --> G["update → 成功"]
    C -- "update + 不存在" --> E3["400/10149"]
    C -- "缺省 + 不存在" --> H["创建成功"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant API as JSON decode/createConsumer
    C->>S: PUB $JS.API.CONSUMER.CREATE.S148.<name>（action=...）
    S->>API: json.Unmarshal(CreateConsumerRequest)
    alt action 枚举非法
        API-->>C: 400/10025 invalid JSON: unknown consumer action: ...
    else action=update 且不存在
        API-->>C: 400/10149 consumer does not exist
    else action=create 且已存在但配置不同
        API-->>C: 400/10148 consumer already exists
    else 合法创建/更新/create_or_update
        API-->>C: consumer_create_response（无 error）
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant H as handle_js_api
    participant P as js_parse_consumer_config_with_limits
    C->>S: PUB $JS.API.CONSUMER.CREATE.S148.<name>（action=...）
    S->>H: $JS.API 处理器
    H->>P: 传入 payload（含 action）
    P->>P: action 枚举检查 → 非法 10025
    H->>H: update_action = 空或 update；create 分支比较配置
    alt update 且不存在
        H-->>C: 400/10149
    else create 且已存在且 config 不同
        H-->>C: 400/10148
    else 合法
        H-->>C: consumer_create_response（无 error）
    end
```

## 6. 上游依据与对应表

| 上游逻辑 | nats-server v2.15.4 | nats-rs v0.511.0 |
| --- | --- | --- |
| action 枚举解码 | `ConsumerAction.UnmarshalJSON`：`""`→ActionCreateOrUpdate、`"update"`、`"create"`；其他 `unknown consumer action: %v` → API 10025 | parse 顶部检查 action 为 `""`/`create`/`update`，非法 → 400/10025 `invalid JSON: unknown consumer action: <raw>` |
| action 缺省 | Go 零值 ActionCreateOrUpdate | action 缺失 → `""` → update_action=true |
| 已存在 + update/create_or_update | `eo.updateConfig(config)` | `js_apply_consumer_update` 更新并返回 |
| 已存在 + create | `copyConsumerMetadata` 后 `reflect.DeepEqual`；不同 → 10148，相同 → 成功 | 比较 existing.config 与 config；不同 → 400/10148，相同 → 返回既有 |
| 不存在 + update | 10149 | 400/10149 `consumer does not exist` |
| 不存在 + create/create_or_update | 创建 | 创建 |

## 7. 验证

官方 async-nats 创建 memory stream `S148`（subjects `s148.>`），raw 请求序列：

- `DURABLE.CREATE.S148.C1`、`action="create"`、`max_deliver=2` → 成功；
- 同配置再次 `action="create"` → 成功；
- `action="create"`、`max_deliver=3` → 400/10148 `consumer already exists`；
- `DURABLE.CREATE.S148.M1`、`action="update"`（消费者不存在）→ 400/10149 `consumer does not exist`；
- `action="update"`、`max_deliver=4` → 成功，INFO `max_deliver=4`；
- action 缺省、`max_deliver=5`（create_or_update）→ 成功，INFO `max_deliver=5`；
- `CREATE.S148.ACTBAD`、`action="bogus"` → 400/10025 `invalid JSON: unknown consumer action: "bogus"`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.511.0 原生 Windows `main` run 52770383480、标签 `v0.511.0` run 52770400375 均 completed successfully（无 WSL/Kiri），全部 554 项测试通过。

## 8. 边界

- 仅 memory stream、raw create/update、durable push、explicit、单账户 `$G`、单机。
- 仅验证 action `create`/`update`/缺省/`bogus`；未验证显式空字符串 `""`、数字/null/带转义
  字符串的 `unknown consumer action` 文案、create 相同配置但 metadata 仅动态键差异、
  `copyConsumerMetadata` 版本字段细节、ephemeral 名称/create_or_update 创建、workqueue/
  interest retention、update 各不可变字段与 action 组合、删除/离线消费者、集群 ActionCreate/
  ActionUpdate 路径。
- 未覆盖 S147 ack_wait 与 BackOff/pedantic/flow_control 组合、S146 其余 policy 值、S145 空
  token/`foo*bar`/数字 policy、S144 subject filter 组合、S143 多字节/update、Direct 合法语义、
  Sourcing、priority 完整功能、filter 与 stream subjects 包含关系、no_responders、file store/
  重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、集群/leaf/gateway/API 412、
  mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/
  operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
