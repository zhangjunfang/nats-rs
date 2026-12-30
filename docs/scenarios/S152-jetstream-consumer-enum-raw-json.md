# S152 JetStream 消费者枚举与 action 的原始 JSON 字节保真

**范围**：v0.515.0。对齐上游消费者创建请求中枚举的自定义 `UnmarshalJSON` 语义：上游直接对
**原始 JSON 字节**做 `switch`，而不是先解码成字符串再比较：

- `ConsumerAction.UnmarshalJSON` 只接受原始字节 `""`、`"create"`、`"update"`；其他原始值返回
  `unknown consumer action: <raw JSON>`（如 `"bogus"`、`"Create"`、`"create "`、`1`、`null`、
  以及转义写法 `"\u0063reate"`）。
- `AckPolicy`、`ReplayPolicy`、`DeliverPolicy`（`store.go`）各自按原始字节匹配；不匹配返回
  `can not unmarshal <Go %q 原始字节>`。`DeliverPolicy` 的原始值 `"undefined"` 映射为 `all`。
- `PriorityPolicy.UnmarshalJSON` 按原始字节匹配 `"none"`、`"overflow"`、`"pinned_client"`、
  `"prioritized"`；不匹配返回 `unknown priority policy: <raw JSON>`。
- 因此 `"expl\u0069cit"`、`"a\u006cl"` 等转义写法虽然解码后与合法名称相同，仍会被上游拒绝；
  错误文案保留原始反斜杠转义。候选此前先经 `serde_json` 解析再比较/重新序列化，会误接受这些
  转义写法并丢失原始文案；本轮改为基于 `JsOrderedJsonObject` 的 RAW 值校验。

## 1. 业务流程图

```mermaid
flowchart LR
    A["消费者创建 payload 枚举字段"] --> B{"原始 JSON 字节精确匹配?"}
    B -- "action: 空串/create/update" --> C["ConsumerAction 解码成功"]
    B -- "ack/replay/deliver 合法原始值" --> D["枚举解码成功"]
    B -- "priority 合法原始值" --> E["PriorityPolicy 解码成功"]
    B -- "转义写法/大小写/尾随空格/数字/null/..." --> F["400/10025 invalid JSON <原始字节文案>"]
    C --> G{"业务语义"}
    G -- "update 且消费者不存在" --> H["400/10149 consumer does not exist"]
    G -- "create 或 create_or_update" --> I["consumer_create_response"]
    D --> I
    E --> I
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_consumer_config_with_limits"] --> B["JsOrderedJsonObject 取 action/config 的 RAW 值"]
    B --> C["action：精确匹配原始字节空串/create/update"]
    C -- "否" --> E1["400/10025 unknown consumer action: 原始值"]
    C -- "是" --> D["config ack/replay/deliver：精确匹配原始字节集合"]
    D -- "否" --> E2["400/10025 can not unmarshal Go %q 原始值"]
    D -- "是" --> F["deliver_policy 原始 undefined → all"]
    F --> G{"priority_policy 存在?"}
    G -- "是且原始值合法" --> H["通过"]
    G -- "是且原始值非法" --> E3["400/10025 unknown priority policy: 原始值"]
    G -- "否" --> H
    H --> I["既有 config/action 业务语义（如 update 不存在 10149）"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["payload bytes"] --> Q["serde_json Value（逻辑值）"]
    P --> R["JsOrderedJsonObject RAW（原始字节）"]
    R --> S["action RAW 校验与错误文案"]
    R --> T["ack/replay/deliver RAW 校验与 %q 文案"]
    R --> U["priority_policy RAW 校验与文案"]
    Q --> V["后续归一化：undefined→all、既有校验、创建/更新"]
    S --> W["通过后才进入业务语义"]
    T --> W
    U --> W
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant D as json.Decoder
    participant M as UnmarshalJSON
    participant H as jsConsumerCreateRequest
    C->>D: payload（含转义字符串）
    D->>M: 原始 JSON 字节 data
    alt 原始字节不在枚举 switch
        M-->>C: 400/10025 unknown consumer action/priority 或 can not unmarshal
    else 原始字节匹配
        M-->>D: 枚举值
        D-->>H: CreateConsumerRequest
        H-->>C: consumer_create_response（或 10149 等业务错误）
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant P as js_parse_consumer_config_with_limits
    participant R as JsOrderedJsonObject
    C->>S: PUB CONSUMER.CREATE（含转义字符串）
    S->>P: payload
    P->>R: 解析原始 RAW 值
    R-->>P: action/config 原始字节
    alt RAW 不匹配枚举
        P-->>C: 400/10025 原文（保留反斜杠转义）
    else RAW 匹配
        P->>P: undefined→all 与既有业务校验
        P-->>C: consumer_create_response / 10149
    end
```

## 6. 上游依据与对应表

| 上游逻辑 | nats-server v2.15.4 | nats-rs v0.515.0 |
| --- | --- | --- |
| `ConsumerAction` | `UnmarshalJSON` 对 `string(data)` 精确 switch；失败 `unknown consumer action: %v` | 读取 RAW action，精确匹配空串/create/update；错误使用 RAW 文本 |
| `AckPolicy` | `store.go` 原始字节 switch；失败 `can not unmarshal %q` | RAW 匹配 none/all/explicit/flow_control；错误用 Go `%q` 原始字节 |
| `ReplayPolicy` | 原始字节 switch instant/original；失败 `can not unmarshal %q` | 同 |
| `DeliverPolicy` | 原始字节 switch；`"undefined"` → all；失败 `can not unmarshal %q` | 同；后续仍归一化 undefined→all |
| `PriorityPolicy` | `UnmarshalJSON` 原始字节 switch none/overflow/pinned_client/prioritized；失败 `unknown priority policy: %v` | RAW 匹配与 RAW 错误文案 |
| 转义写法 | 解码后相同但 RAW 不同 → 拒绝 | 修复前误接受/文案被规范化；本轮按 RAW 拒绝并保留原文 |

## 7. 验证

官方 async-nats 创建 memory stream `S152`（subjects `s152.>`），发送 28 个
`$JS.API.CONSUMER.CREATE.S152.<name>` 原始请求：

- **6 个成功**：`ok`（ack explicit）、`action=""`、`action="create"`、`ack_policy="none"`、
  `deliver_policy="undefined"`、`priority_policy="none"`。
- **22 个错误**：`action="update"` 对不存在消费者返回 10149（原始 action 合法，进入业务语义）；
  10 个 action 原始值错误（转义 create/update/bogus、`"Create"`、`"create "`、`1`、`null`、`true`、
  `[]`、`{}`）；6 个 ack_policy 错误（转义 explicit、转义 none、`bogus`、`Explicit`、`null`、`1`）；
  1 个 replay_policy 转义错误；1 个 deliver_policy 转义错误；3 个 priority_policy 错误
  （转义 pinned_client、转义 none、`bogus`）。全部 10025 文案保留原始 JSON 字节/转义。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.515.0 原生 Windows `main` run 52802791486、标签 `v0.515.0` run 52802803061 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S152 及全部 559 项测试。

## 8. 边界

- 仅 memory stream `S152`、单机、单账户 `$G`、raw 新式 `CONSUMER.CREATE`、默认 strict 配置。
- 仅验证上述 28 个探针；未验证转义字段名、重复的枚举键、多个枚举错误或未知字段同时存在时的
  错误优先级/键序、其余合法枚举值（ack all/flow_control、replay original、deliver
  last/new/by_start_sequence/by_start_time/last_per_subject、priority overflow/pinned_client/
  prioritized）的创建、非 ASCII 转义、action update/create 成功路径、DURABLE.CREATE/旧式路由、
  API level 412、typed async-nats、集群/leaf/gateway。
- 未实现/未覆盖 S151 的嵌套未知字段、连续多 JSON 值、update/typed 组合；S150 的真实 pinned id
  解除、unpinned advisory、`signalNewMessages`；S149 起始位置选择与交付序列、S148 其余 action 值、
  S147 ack_wait 组合、S146 policy 解码其他值、S145 空 token/`foo*bar`/数字 policy、S144 subject
  filter 组合、S143 多字节/update、Direct 合法语义、Sourcing、priority 完整功能、filter 与 stream
  subjects 包含关系、no_responders、file store/重启恢复、pause/inactive、heartbeat/重连、
  动态更新/重载、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与
  P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，
  1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
