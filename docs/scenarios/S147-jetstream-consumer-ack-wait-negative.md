# S147 JetStream 消费者 ack_wait 负值校验

**范围**：v0.510.0。实现上游 `checkConsumerCfg` 的 `AckWait < 0` 校验：

- `setConsumerConfigDefaults` 仅在 `AckWait == 0`（explicit/all）时补 30s，或在 BackOff
  非空时用 `backoff[0]` 覆盖；负值不会被视为 0。
- `checkConsumerCfg` 在 BackOff 负值（10184）之后检查 `AckWait < 0` →
  **400/10183 `consumer ack wait needs to be positive`**。
- 候选修正 `ack_wait_zero`：仅缺失/0 走默认或删除；负值保留到校验，随后返回
  400/10183，符合上游顺序。

## 1. 业务流程图

```mermaid
flowchart LR
    A["消费者创建请求 config"] --> B{"ack_wait == 0 且 ack_policy explicit/all?"}
    B -- "是" --> C["默认 ack_wait=30s"]
    B -- "否" --> D["保留原值（含负数）"]
    C --> E["backoff 非空则以 backoff[0] 覆盖"]
    D --> E
    E --> F{"AckWait < 0?"}
    F -- "是" --> E1["400/10183 consumer ack wait needs to be positive"]
    F -- "否" --> G["继续 ack flow control/描述/subject 等校验"]
    G --> H["创建成功"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_consumer_config_with_limits"] --> B["ack_wait_zero = 缺失或 0"]
    B --> C["explicit/all 且 0 → 30s；其他 0 移除"]
    C --> D["pedantic first backoff 与 AckWait 比较"]
    D --> E["backoff 非空 → AckWait = backoff[0]"]
    E --> F["BackOff 任一 <0 → 400/10184"]
    F --> G{"AckWait < 0"}
    G -- "是" --> E1["400/10183"]
    G -- "否" --> H["ack_policy=flow_control 等后续校验"]
    H --> I["成功"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["请求 config JSON"] --> Q["ack_wait（i64 纳秒）"]
    Q --> R{"缺失/0?"}
    R -- "是" --> S["显式：补 30s 或移除；随后可能被 backoff[0] 覆盖"]
    R -- "否（含负值）" --> T["保留 ack_wait"]
    S --> U["进入 checkConsumerCfg 等价校验"]
    T --> U
    U --> V{"ack_wait < 0?"}
    V -- "是" --> E1["400/10183 consumer ack wait needs to be positive"]
    V -- "否" --> W["成功 / INFO ack_wait 投影"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant CFG as setConsumerConfigDefaults/checkConsumerCfg
    C->>S: PUB $JS.API.CONSUMER.CREATE.S147.NEG
    S->>CFG: 解析 config，AckWait=-1
    CFG->>CFG: AckWait != 0 不补默认；BackOff 为空
    CFG->>CFG: BackOff 负值检查、AckWait < 0 检查
    CFG-->>C: 400/10183 consumer ack wait needs to be positive
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant H as handle_js_api
    participant P as js_parse_consumer_config_with_limits
    C->>S: PUB $JS.API.CONSUMER.CREATE.S147.NEG
    S->>H: $JS.API 处理器
    H->>P: 传入 config/名称/limits
    P->>P: ack_wait_zero 仅缺失/0；负值保留
    P->>P: BackOff 负数 10184 → ack_wait<0 10183
    alt ack_wait < 0
        P-->>H: 400/10183
    else 正数/合法
        P-->>H: (config, consumer_name)
        H-->>C: consumer_create_response（无 error）
    end
```

## 6. 上游依据与对应表

| 上游逻辑 | nats-server v2.15.4 | nats-rs v0.510.0 |
| --- | --- | --- |
| AckWait 默认 | `setConsumerConfigDefaults`: `AckWait == 0 && (explicit/all)` → 30s；backoff 非空 → `Backoff[0]` | `ack_wait_zero` 仅缺失/0；explicit/all 补 30s；backoff[0] 覆盖 |
| BackOff 负数 | `checkConsumerCfg`: 遍历 Backoff，任一项 <0 → 400/10184 | 既有 400/10184 |
| AckWait 负数 | `checkConsumerCfg`: `AckWait < 0` → `NewJSConsumerAckWaitNegativeError` 400/10183 | 新检查 → 400/10183 `consumer ack wait needs to be positive` |
| 顺序 | BackOff 负值检查先于 AckWait 负值 | 10184 之后、ack flow control 之前 |

## 7. 验证

官方 async-nats 创建 memory stream `S147`（subjects `s147.>`），raw create 请求：

- **2 个错误**：
  - `CREATE.S147.NEG`、`ack_wait=-1`、`ack_policy="explicit"` → 400/10183 `consumer ack wait needs to be positive`；
  - `CREATE.S147.NEGNONE`、`ack_wait=-5`、`ack_policy="none"` → 400/10183 同一文案。
- **1 个成功 + CONSUMER.INFO 投影**：
  - `CREATE.S147.POS`、`ack_wait=100000000`、`ack_policy="explicit"` → 成功，INFO `ack_wait=100000000`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.510.0 原生 Windows `main` run 52761005300、标签 `v0.510.0` run 52761016697 均 completed successfully（无 WSL/Kiri），全部 553 项测试通过。

## 8. 边界

- 仅 memory stream、raw create、pull、单账户 `$G`、单机。
- 仅验证 `ack_wait=-1`（explicit）与 `-5`（none）及正数 `100000000`；未验证负数与
  BackOff/pedantic 的组合（BackOff 覆盖后的优先级）、`ack_policy=flow_control` 下负数、
  `ack_wait` 极端 i64 值、缺失/null/字符串类型、更新路径、typed async-nats 客户端。
- 未覆盖 S146 policy 解码其余值、S145 空 token/`foo*bar`/数字 policy、S144 subject filter
  更多组合、S143 多字节/update、Direct 合法语义、Sourcing、priority 完整功能、filter 与
  stream subjects 包含关系、no_responders、file store/重启恢复、pause/inactive、
  heartbeat/重连、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、
  多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、
  性能 A/B 后置门禁不启动。
