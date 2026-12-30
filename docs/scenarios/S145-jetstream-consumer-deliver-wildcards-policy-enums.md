# S145 JetStream 消费者 deliver 通配符与 ack/replay policy 枚举

**范围**：v0.508.0。实现上游的两种消费者配置校验：

- push 模式的 `deliver_subject` 必须是字面 subject：token 级 `*` 或 `>` 通配符 →
  **400/10079 `consumer deliver subject has wildcards`**。上游在
  `!IsValidSubject || isReservedDestination`（10112）和循环检查（10081）之前执行
  `subjectIsLiteral`；该检查只把完整 token 的 `*`/`>` 视为通配符，`foo*bar` 仍是字面量。
- `ack_policy`/`replay_policy` 在上游是带自定义 `UnmarshalJSON` 的枚举；JSON 中出现
  枚举外值会在 `checkConsumerCfg` 之前被解码器拒绝，返回 **400/10025
  `invalid JSON: can not unmarshal "<raw value>"`**（Go `%q` 形式；例如 `"bogus"` 显示为
  `"\"bogus\""`）。

## 1. 业务流程图

```mermaid
flowchart LR
    A["消费者创建请求 JSON"] --> B{"ack_policy/replay_policy 枚举合法?"}
    B -- "否" --> E1["400/10025 invalid JSON: can not unmarshal ..."]
    B -- "是" --> C["解析 config 与默认值"]
    C --> D{"push deliver_subject 含 token 级 * 或 >?"}
    D -- "是" --> E2["400/10079 consumer deliver subject has wildcards"]
    D -- "否" --> E["基础 subject 有效性/保留前缀 10112、循环 10081 等"]
    E --> F["创建成功"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_consumer_config_with_limits"] --> B["ack_policy ∈ {none, all, explicit, flow_control}"]
    B -- "否" --> E1["400/10025"]
    B -- "是" --> C["replay_policy ∈ {instant, original}"]
    C -- "否" --> E1
    C -- "是" --> D["S144/S143/S142/S141/S140 等校验"]
    D --> E{"isPush && contains_wildcard(deliver_subject)"}
    E -- "是" --> E2["400/10079"]
    E -- "否" --> F["!is_valid_subject || reserved → 10112"]
    F --> G["与 stream subjects 循环 → 10081"]
    G --> H["max_waiting/heartbeat/flow_control/limits"]
    H --> I["成功"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["请求 payload config JSON"] --> Q["ack_policy 字符串"]
    Q --> R{"枚举匹配?"}
    P --> S["replay_policy 字符串"]
    S --> T{"枚举匹配?"}
    R -- "否" --> E1["400/10025 + Go unmarshal 文案"]
    T -- "否" --> E1
    R -- "是" --> U["继续"]
    T -- "是" --> U
    U --> V["push 模式 deliver_subject 字符串"]
    V --> W["按 token 拆分，检查 * / >"]
    W -- "存在" --> E2["400/10079"]
    W -- "不存在" --> X["10112/10081 等后续校验"]
    X --> Y["成功 / INFO 投影 deliver_subject、ack_policy、replay_policy"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant API as consumer API/JSON decode
    C->>S: PUB $JS.API.CONSUMER.CREATE.S145.<name>
    S->>API: json.Unmarshal(CreateConsumerRequest)
    alt ack/replay 枚举非法
        API-->>C: 400/10025 invalid JSON: can not unmarshal ...
    else 枚举合法
        API->>API: checkConsumerCfg deliver_subject subjectIsLiteral
        alt 含 token 级通配符
            API-->>C: 400/10079 consumer deliver subject has wildcards
        else 字面 subject
            API-->>C: consumer_create_response（无 error）
        end
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant H as handle_js_api
    participant P as js_parse_consumer_config_with_limits
    C->>S: PUB $JS.API.CONSUMER.CREATE.S145.<name>
    S->>H: $JS.API 处理器
    H->>P: 传入 config/名称上下文/limits
    P->>P: ack_policy/replay_policy 枚举检查（10025）
    P->>P: push 分支 contains_wildcard(deliver_subject) → 10079
    alt 校验失败
        P-->>H: 10025 / 10079
    else 合法
        P-->>H: (config, consumer_name)
        H-->>C: consumer_create_response（无 error）
    end
```

## 6. 上游依据与对应表

| 上游逻辑 | nats-server v2.15.4 | nats-rs v0.508.0 |
| --- | --- | --- |
| ack_policy 枚举解码 | `AckPolicy.UnmarshalJSON` 仅接受 `none`/`all`/`explicit`/`flow_control`，否则 `can not unmarshal %q` → API 10025 | parse 顶部逐字段检查，非法 → 400/10025，文案 `invalid JSON: can not unmarshal "<raw>"` |
| replay_policy 枚举解码 | `ReplayPolicy.UnmarshalJSON` 仅接受 `instant`/`original` → API 10025 | 同上 |
| deliver_subject 通配符 | `subjectIsLiteral` 仅 token 级 `*`/`>` 为通配符 → 400/10079 | `contains_wildcard(deliver_subject)` → 400/10079 |
| 顺序 | JSON 解码先于 checkConsumerCfg；通配符检查先于 10112/10081 | 枚举检查在 parse 顶部；通配符检查在 10112/10081 之前 |

## 7. 验证

官方 async-nats 创建 memory stream `S145`（subjects `s145.>`），raw create 请求：

- **4 个错误**：
  - `CREATE.S145.DELSTAR`、`deliver_subject="s145.*"` → 400/10079；
  - `CREATE.S145.DELGT`、`deliver_subject="s145.>"` → 400/10079；
  - `CREATE.S145.ACKBAD`、`ack_policy="bogus"` → 400/10025 `invalid JSON: can not unmarshal "\"bogus\""`；
  - `CREATE.S145.REPLAYBAD`、`ack_policy="explicit"` + `replay_policy="bogus"` → 400/10025 同一文案。
- **1 个成功 + CONSUMER.INFO 投影**：
  - `CREATE.S145.DELOK`、`deliver_subject="s145deliver"`（不在 `s145.>` 循环内）、`ack_policy="explicit"` → 成功，INFO `deliver_subject="s145deliver"`、`ack_policy="explicit"`、`replay_policy="instant"`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。

## 8. 边界

- 仅 memory stream、raw create、push/pull、explicit/默认值、单账户 `$G`、单机。
- deliver 通配符仅完整 token `*`/`>` 各一例；未验证含空 token 的非法 subject（10112）、
  通配符与循环/保留前缀同时出现的优先级、`foo*bar` 字面量、`deliver_policy` 枚举、
  更新路径、typed async-nats 客户端校验。
- ack/replay 枚举仅字符串 `bogus` 各一例；未验证数字/null/空字符串/带转义字符串的解码文案、
  缺失字段默认值、`deliver_policy` 的 JSON 解码、有效 `replay_policy="original"`、更新路径。
- 未覆盖 S144 subject filter 的更多组合、S143 多字节/update、Direct 合法语义、Sourcing、
  priority、filter 与 stream subjects 包含关系、no_responders、file store/重启恢复、
  pause/inactive、heartbeat/重连、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、
  域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口
  未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、
  集中重构、性能 A/B 后置门禁不启动。
