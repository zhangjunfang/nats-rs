# S135 JetStream pedantic 消费者配置的 backoff/AckWait 一致性校验

**范围**：v0.498.0。生产修复 `js_parse_consumer_config`：在 pedantic 模式下，
`ConsumerConfig` 的 `ack_wait`（含 explicit/all 默认 30s 后的值）必须等于
`backoff[0]`，否则返回 400/10157 `pedantic mode: first backoff value has to
equal batch AckWait`；非 pedantic 时仍由 `backoff[0]` 覆盖 `ack_wait`（S132 已实现）。
上游依据：`server/consumer.go` 的 `setConsumerConfigDefaults`（先为 explicit/all
的空 `AckWait` 补 30s 默认，再在 `len(config.BackOff) > 0` 时执行
`if pedantic && config.AckWait != config.BackOff[0] { return
NewJSPedanticError(errors.New("first backoff value has to equal batch AckWait")) }`，
随后 `config.AckWait = config.BackOff[0]`）；该步骤在 `checkConsumerCfg` 的
负 backoff（10184）、flow_control 校验与 `len(BackOff) > MaxDeliver`（10116）之前。
创建与更新请求都走 `addConsumerWithAction(&req.Config, req.Action, req.Pedantic)`，
因此两路径均应用同一校验。

## 上游行为

- pedantic 是 `CreateConsumerRequest` 顶层的 `pedantic` 字段（不是 consumer config 内字段）。
- 创建/更新顺序：
  1. explicit/all 且 `ack_wait` 缺省或 0 → `ack_wait = 30s`；
  2. `backoff` 非空且 `pedantic=true`：`ack_wait != backoff[0]` → 400/10157；
  3. `backoff` 非空 → `ack_wait = backoff[0]`（覆盖）；
  4. 后续 `checkConsumerCfg`：负 backoff 10184、长度超过 max_deliver 10116 等。
- 因此 `backoff=[120ms,250ms]`、`ack_wait` 缺省、pedantic=true → 默认 30s ≠ 120ms → 10157；
  `backoff=[30s,60s]`、`ack_wait` 缺省、pedantic=true → 30s == 30s → 成功且 `ack_wait=30s`；
  非 pedantic 时 `ack_wait=30s`、`backoff=[120ms,250ms]` 成功且 `ack_wait` 被覆盖为 120ms。

| 上游 | nats-rs |
|---|---|
| pedantic 顶层字段 | `js_parse_consumer_config` 读取 `request["pedantic"]`（S132 前已支持） |
| 默认 `AckWait=30s` 后做一致性校验 | 在 `ack_wait` 默认块之后、backoff 覆盖之前插入：若 pedantic 且 backoff 非空（取首元素 `as_i64`），比较 `config["ack_wait"]` 与 `backoff[0]`，不等返回 `js_error("consumer_create_response", 400, 10157, "pedantic mode: first backoff value has to equal batch AckWait")` |
| 非 pedantic 时 backoff 覆盖 ack_wait | 既有逻辑：`first_backoff == 0` 移除 `ack_wait`，否则写入 `backoff[0]`（S132） |
| 更新路径同校验 | 创建与更新共用 `js_parse_consumer_config`，`action=update` 同样执行该校验 |
| 错误文案 | `pedantic mode: first backoff value has to equal batch AckWait`（与 `NewJSPedanticError` 的 `"pedantic mode: {err}"` 模板一致） |

## 1. 业务流程图

```mermaid
flowchart LR
    A["客户端 CREATE/UPDATE consumer（顶层 pedantic=true、backoff 非空）"] --> B["explicit/all 且 ack_wait 缺省 → 30s"]
    B --> C{"ack_wait == backoff[0]?"}
    C -- "否" --> D["400/10157 pedantic mode: first backoff value has to equal batch AckWait"]
    C -- "是" --> E["ack_wait = backoff[0]；继续后续校验"]
    E --> F["成功创建/更新；CONSUMER.INFO 投影 ack_wait=backoff[0]"]
    G["非 pedantic（缺省）"] --> H["ack_wait 30s 与 backoff[0] 不等也成功，被覆盖为 backoff[0]"]
    I["pedantic=true 但 backoff 为空"] --> J["不做一致性校验；按普通 ack_wait 处理"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_consumer_config 请求解析"] --> B["ack_wait 默认处理：explicit/all 空→30s；其他策略移除"]
    B --> C{"pedantic && backoff 数组非空?"}
    C -- "否" --> G["跳过一致性校验"]
    C -- "是" --> D["first_backoff = backoff[0]（as_i64）"]
    D --> E{"ack_wait（as_i64，缺省 0）== first_backoff?"}
    E -- "否" --> F["Err js_error(400, 10157, pedantic mode: first backoff value has to equal batch AckWait)"]
    E -- "是" --> G
    G --> H["backoff 非空：first_backoff==0 则移除 ack_wait，否则 ack_wait=first_backoff"]
    H --> I["后续校验：负 backoff 10184、flow_control、长度 10116 等"]
    I --> J["返回 (config, consumer_name)；创建或更新路径继续"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["请求 JSON：config{ack_policy, ack_wait?, backoff?} + 顶层 pedantic"] --> B["ack_wait 默认/移除"]
    B --> C["一致性比较：ack_wait vs backoff[0]（nanos，int64）"]
    C --> D["不匹配 → 错误响应 error{code:400, err_code:10157, description}"]
    C --> E["匹配/非 pedantic → ack_wait=backoff[0]"]
    E --> F["CONSUMER.INFO：config.ack_wait=120ms/250ms/400ms/30s；backoff 或省略"]
    E --> G["更新路径：js_apply_consumer_update 复制/清除 backoff（S133）"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats（raw request）
    participant N as nats-server v2.15.4
    C->>N: CREATE PDN（pedantic=true、explicit、backoff=[120ms,250ms]、无 ack_wait）
    N->>N: ack_wait 默认 30s；pedantic 比较 30s != 120ms
    N-->>C: 400/10157 first backoff value has to equal batch AckWait
    C->>N: CREATE PDN（pedantic=true、ack_wait=200ms、backoff=[120ms,250ms]）
    N-->>C: 400/10157（200ms != 120ms）
    C->>N: CREATE PDN（pedantic=true、ack_wait=120ms、backoff=[120ms,250ms]）
    N->>N: 相等 → ack_wait=120ms；checkConsumerCfg 通过
    N-->>C: 成功响应
    C->>N: CONSUMER.INFO S135 PDN
    N-->>C: ack_wait=120ms、backoff 2 段、max_deliver=-1、max_ack_pending=1000
    C->>N: UPDATE PDN（action=update、pedantic=true、ack_wait=250ms、backoff=[120ms,250ms]）
    N-->>C: 400/10157（250ms != 120ms）
    C->>N: UPDATE PDN（action=update、pedantic=true、ack_wait=250ms、backoff=[250ms,500ms]）
    N-->>C: 成功；CONSUMER.INFO ack_wait=250ms、backoff=[250ms,500ms]
    C->>N: UPDATE PDN（action=update、pedantic=true、ack_wait=400ms、无 backoff）
    N-->>C: 成功；CONSUMER.INFO ack_wait=400ms、backoff 省略
    C->>N: UPDATE PDN（action=update、非 pedantic、ack_wait=30s、backoff=[120ms,250ms]）
    N-->>C: 成功；CONSUMER.INFO ack_wait=120ms、backoff=[120ms,250ms]
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats（raw request）
    participant H as js_handle_api / consumer create/update 处理
    participant P as js_parse_consumer_config
    participant U as js_apply_consumer_update
    C->>H: CREATE PDN（pedantic=true、explicit、backoff=[120ms,250ms]、无 ack_wait）
    H->>P: 解析 payload
    P->>P: ack_wait 默认 30s；pedantic 比较 30s != 120ms
    P-->>H: Err js_error(400, 10157, pedantic mode: first backoff value has to equal batch AckWait)
    H-->>C: 错误响应（类型 consumer_create_response）
    C->>H: CREATE PDN（pedantic=true、ack_wait=120ms、backoff=[120ms,250ms]）
    H->>P: 解析
    P->>P: 120ms == 120ms → ack_wait=120ms
    P-->>H: Ok(config, "PDN")
    H-->>C: 成功；后续 CONSUMER.INFO ack_wait=120ms、backoff 2 段
    C->>H: UPDATE PDN（action=update、pedantic=true、ack_wait=250ms、backoff=[120ms,250ms]）
    H->>P: 解析
    P-->>H: 400/10157（250ms != 120ms）
    H-->>C: 错误响应
    C->>H: UPDATE PDN（action=update、pedantic=true、ack_wait=250ms、backoff=[250ms,500ms]）
    H->>P: 解析；250ms == 250ms
    H->>U: 复制 ack_wait/backoff 等可变字段（S133）
    U-->>H: 更新完成
    H-->>C: 成功；CONSUMER.INFO ack_wait=250ms、backoff=[250ms,500ms]
    C->>H: UPDATE PDN（action=update、pedantic=true、ack_wait=400ms、无 backoff）
    H->>P: 解析：backoff 为空 → 跳过一致性校验
    H->>U: 移除 backoff；ack_wait=400ms
    H-->>C: 成功；CONSUMER.INFO ack_wait=400ms、backoff 省略
    C->>H: UPDATE PDN（非 pedantic、ack_wait=30s、backoff=[120ms,250ms]）
    H->>P: 解析：backoff 覆盖 ack_wait → 120ms
    H-->>C: 成功；CONSUMER.INFO ack_wait=120ms、backoff=[120ms,250ms]
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增 `pedantic_backoff_ack_wait_validation_matches_reference_nats_server`：

- 官方 async-nats 创建 memory stream `S135`（subjects `s135.>`），使用 raw request
  （`$JS.API.CONSUMER.CREATE.S135.<name>`，payload 为 `stream_name`、`config`、
  可选 `action` 与顶层 `pedantic`）：
  - 创建 `PDN`（explicit、backoff=[120ms,250ms]）：
    - `pedantic=true`、`ack_wait` 缺省 → 400/10157；
    - `pedantic=true`、`ack_wait=200ms` → 400/10157；
    - `pedantic=true`、`ack_wait=120ms` → 成功，CONSUMER.INFO `ack_wait=120ms`、backoff 2 段、max_deliver=-1、max_ack_pending=1000；
  - 创建 `PD30`（explicit、pedantic=true、`ack_wait` 缺省、backoff=[30s,60s]）→ 成功，
    CONSUMER.INFO `ack_wait=30s`（默认 30s 与 backoff[0] 相等）；
  - 创建 `NPD`（非 pedantic、explicit、`ack_wait=30s`、backoff=[120ms,250ms]）→ 成功，
    CONSUMER.INFO `ack_wait=120ms`（被 backoff[0] 覆盖）；
  - 更新 `PDN`（`action=update`）：
    - pedantic=true、`ack_wait=250ms`、backoff=[120ms,250ms] → 400/10157；
    - pedantic=true、`ack_wait=250ms`、backoff=[250ms,500ms] → 成功，
      CONSUMER.INFO `ack_wait=250ms`、backoff=[250ms,500ms]；
    - pedantic=true、`ack_wait=400ms`、无 backoff → 成功（无一致性校验），
      CONSUMER.INFO `ack_wait=400ms`、backoff 省略；
    - 非 pedantic、`ack_wait=30s`、backoff=[120ms,250ms] → 成功，
      CONSUMER.INFO `ack_wait=120ms`、backoff=[120ms,250ms]。
- 错误响应断言：type=`io.nats.jetstream.api.v1.consumer_create_response`、
  code=400、err_code=10157、description=`pedantic mode: first backoff value has to
  equal batch AckWait`；成功响应 `error_present=false`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52668469694、标签 `v0.498.0` run 52668476569 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅验证 memory stream、raw consumer 创建/更新请求、explicit ack policy、单主题
  push consumer 的 pedantic backoff/AckWait 一致性校验与 `ack_wait` 投影。
- 未验证 pedantic 的其他错误（`max_deliver < -1`、`max_waiting < 0`、
  `max_ack_pending < -1`、`max_batch/max_expires/max_bytes/idle_heartbeat/
  inactive_threshold/priority_timeout` 负数、stream limits 相关 pedantic 校验、
  flow_control 默认行为）；未验证 `ack_wait` 为负值或 `backoff[0]=0` 的 pedantic 组合、
  `backoff` 首元素非整数/类型错误、负 backoff 与 pedantic 同时出现时的错误优先级、
  更新时存在 pending 的调度变化、并发创建/更新竞争。
- 未覆盖 pull consumer 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后的
  CONSUMER.INFO floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、
  file store/重启恢复。
- 未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、
  删除/reset 定时器、集群/leaf/gateway、API 412、多账户/tier、mirror/source、
  域切换、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
