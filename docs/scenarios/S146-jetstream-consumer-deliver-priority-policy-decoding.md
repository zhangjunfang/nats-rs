# S146 JetStream 消费者 deliver_policy/priority_policy 枚举解码

**范围**：v0.509.0。补齐上游 `ConsumerConfig` 中另外两个自定义 JSON 枚举的解码语义：

- `DeliverPolicy.UnmarshalJSON` 接受 `all`、`last`、`new`、`by_start_sequence`、
  `by_start_time`、`last_per_subject`、`undefined`；其中 `undefined` 映射为
  `DeliverAll`（`all`）。其他原始 JSON 值在 API 解码阶段被拒绝，返回 **400/10025
  `invalid JSON: can not unmarshal "<raw>"`**（Go `%q` 形式）。
- `PriorityPolicy.UnmarshalJSON` 接受 `none`、`overflow`、`pinned_client`、
  `prioritized`；其他值返回 **400/10025
  `invalid JSON: unknown priority policy: <raw JSON>`**（错误文本附带原始 JSON 值，
  字符串保留引号，例如 `invalid JSON: unknown priority policy: "bogus"`）。

## 1. 业务流程图

```mermaid
flowchart LR
    A["消费者创建请求 JSON"] --> B{"deliver_policy 枚举合法?"}
    B -- "否" --> E1["400/10025 invalid JSON: can not unmarshal ..."]
    B -- "是（undefined）" --> C["规范化为 all"]
    B -- "是（其他）" --> D["保留原值"]
    C --> F{"priority_policy 枚举合法?"}
    D --> F
    F -- "否" --> E2["400/10025 invalid JSON: unknown priority policy: <raw>"]
    F -- "是" --> G["其他消费者校验"]
    G --> H["创建成功；INFO deliver_policy 投影"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_consumer_config_with_limits"] --> B["ack/replay/deliver 枚举检查（10025）"]
    B -- "deliver 非法" --> E1["invalid JSON: can not unmarshal ..."]
    B -- "合法" --> C{"deliver_policy == undefined"}
    C -- "是" --> D["config.deliver_policy = all"]
    C -- "否" --> E["保留"]
    D --> F["priority_policy ∈ {none, overflow, pinned_client, prioritized}"]
    E --> F
    F -- "否" --> E2["invalid JSON: unknown priority policy: <raw>"]
    F -- "是" --> G["S145 deliver 通配符、S144/S143/S142/S141/S140 等"]
    G --> H["成功"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["请求 config JSON"] --> Q["deliver_policy 原始值"]
    Q --> R{"字符串且属于 7 个枚举值?"}
    R -- "否" --> E1["400/10025 can not unmarshal %q"]
    R -- "undefined" --> S["config = all"]
    R -- "其他合法" --> T["保留输出值"]
    P --> U["priority_policy 原始值"]
    U --> V{"字符串且属于 4 个枚举值?"}
    V -- "否" --> E2["400/10025 unknown priority policy: <raw>"]
    V -- "是" --> W["继续"]
    S --> X["成功 / INFO deliver_policy=all"]
    T --> X
    W --> X
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant API as JSON decode
    C->>S: PUB $JS.API.CONSUMER.CREATE.S146.<name>
    S->>API: json.Unmarshal(CreateConsumerRequest)
    alt deliver_policy 不在枚举
        API-->>C: 400/10025 invalid JSON: can not unmarshal ...
    else priority_policy 不在枚举
        API-->>C: 400/10025 invalid JSON: unknown priority policy: ...
    else deliver_policy = undefined
        API->>API: DeliverPolicy = DeliverAll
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
    C->>S: PUB $JS.API.CONSUMER.CREATE.S146.<name>
    S->>H: $JS.API 处理器
    H->>P: 传入 config/名称上下文/limits
    P->>P: deliver_policy 枚举检查 + undefined→all
    P->>P: priority_policy 枚举检查
    alt 枚举非法
        P-->>H: 400/10025（对应 Go 文案）
    else 合法
        P-->>H: (config, consumer_name)
        H-->>C: consumer_create_response（无 error）
    end
```

## 6. 上游依据与对应表

| 上游逻辑 | nats-server v2.15.4 | nats-rs v0.509.0 |
| --- | --- | --- |
| deliver_policy 解码 | `DeliverPolicy.UnmarshalJSON` 接受 7 值，`undefined`→`DeliverAll`，其他 `can not unmarshal %q` → API 10025 | 枚举检查包含 7 值；非法 → 400/10025 `invalid JSON: can not unmarshal <raw %q>`；`undefined` 规范化为 `all` |
| priority_policy 解码 | `PriorityPolicy.UnmarshalJSON` 接受 4 值，其他 `unknown priority policy: %v` → API 10025 | 4 值检查；非法 → 400/10025 `invalid JSON: unknown priority policy: <raw JSON>` |
| 顺序 | JSON 解码先于 checkConsumerCfg | 两个检查位于 parse 顶部、S145 通配符与 S144 subject filter 等之前 |

## 7. 验证

官方 async-nats 创建 memory stream `S146`（subjects `s146.>`），raw create 请求：

- **2 个错误**（均 400/10025）：
  - `CREATE.S146.DELBAD`、`deliver_policy="bogus"` → `invalid JSON: can not unmarshal "\"bogus\""`；
  - `CREATE.S146.PRIBAD`、`priority_policy="bogus"` → `invalid JSON: unknown priority policy: "bogus"`。
- **1 个成功 + CONSUMER.INFO 投影**：
  - `CREATE.S146.DELUNDEF`、`deliver_policy="undefined"` → 成功，INFO `deliver_policy="all"`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.509.0 原生 Windows `main` run 52754650764、标签 `v0.509.0` run 52754661774 均 completed successfully（无 WSL/Kiri），全部 552 项测试通过。

## 8. 边界

- 仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机。
- deliver_policy 仅字符串 `bogus` 与 `undefined`；未验证数字/null/空字符串/带转义字符串的解码文案、
  其余 6 个合法值的创建语义（既有 S85/S79 等已覆盖部分基线）、`undefined` 在更新路径、
  DeliverPolicy 与 opt_start_seq/opt_start_time 冲突的优先级。
- priority_policy 仅字符串 `bogus`；未验证数字/null/空字符串的 `unknown priority policy` 文案、
  其余 3 个合法值的优先级校验组合、`priority_groups` 类型错误、更新路径。
- 未覆盖 S145 的空 token deliver subject/`foo*bar`/数字 policy、S144 subject filter 更多组合、
  S143 多字节/update、Direct 合法语义、Sourcing、priority 完整功能、filter 与 stream subjects
  包含关系、no_responders、file store/重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、
  集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余
  JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整
  nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
