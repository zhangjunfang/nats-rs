# S136 JetStream 消费者配置越界字段的 pedantic 校验与归一化

**范围**：v0.499.0。生产修复 `js_parse_consumer_config`：按上游
`setConsumerConfigDefaults` 对 `max_deliver`、`max_waiting`、`max_ack_pending`、
`max_batch`、`max_expires`、`max_bytes`、`idle_heartbeat`、`inactive_threshold`、
`priority_timeout` 执行越界校验/归一化。pedantic 模式下越界返回 400/10157，
错误文案按字段；非 pedantic 模式下 `max_deliver`/`max_ack_pending` 归为 `-1`，
`max_waiting` 归为 0（随后 pull 默认 512、push 省略），六个时长/请求限制字段
负值归为 0 并在 CONSUMER.INFO 省略（与 Go `omitempty` 一致），显式 0 同样省略。

## 上游行为

`setConsumerConfigDefaults` 开头按固定顺序检查（`consumer.go`）：

| 字段 | 条件 | pedantic 错误（10157，`pedantic mode: …`） | 非 pedantic |
|---|---|---|---|
| max_deliver | `< -1` | `max_deliver must be set to -1` | `-1` |
| max_waiting | `< 0` | `max_waiting must not be negative` | `0` |
| max_ack_pending | `< -1` | `max_ack_pending must be set to -1` | `-1` |
| max_batch | `< 0` | `max_batch must not be negative` | `0` |
| max_expires | `< 0` | `max_expires must not be negative` | `0` |
| max_bytes | `< 0` | `max_bytes must not be negative` | `0` |
| idle_heartbeat | `< 0` | `idle_heartbeat must not be negative` | `0` |
| inactive_threshold | `< 0` | `inactive_threshold must not be negative` | `0` |
| priority_timeout | `< 0` | `priority_timeout must not be negative` | `0` |

随后：pull consumer 且 `max_waiting == 0` → 512；explicit/all 且 `ack_wait` 为空 → 30s；
backoff/AckWait 校验（S135）与 backoff 覆盖；`max_ack_pending` 默认 1000；
`normalizeConsumerConfig` 将临时消费者 `inactive_threshold == 0` 设为 5s；
`max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout`
为 0 时因 `omitempty` 不进入 CONSUMER.INFO。上述越界检查先于负 backoff
（10184）与 `backoff` 长度（10116）校验。

## 1. 业务流程图

```mermaid
flowchart LR
    A["raw CREATE 请求（字段值越界，如负数）"] --> B{"pedantic=true?"}
    B -- "是" --> C["400/10157 pedantic mode &lt;字段对应文案&gt;（不创建消费者）"]
    B -- "否" --> D["归一化：max_deliver/max_ack_pending=-1；max_waiting=0；其余六字段=0/省略"]
    D --> E["后续默认：pull max_waiting=512；explicit max_ack_pending=1000；临时 inactive=5s"]
    E --> F["成功创建；CONSUMER.INFO 省略零值/负值归一化字段"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_consumer_config 解析 config"] --> B["max_deliver &lt; -1?"]
    B -- "是" --> C{"pedantic?"}
    C -- "是" --> X["Err js_error(400, 10157, pedantic mode: max_deliver must be set to -1)"]
    C -- "否" --> D["写入 max_deliver=-1"]
    B -- "否" --> E["max_waiting &lt; 0?"]
    D --> E
    E -- "是" --> F["pedantic → 10157；否则 max_waiting=0"]
    E -- "否" --> G["max_ack_pending &lt; -1?"]
    F --> G
    G -- "是" --> H["pedantic → 10157；否则 max_ack_pending=-1"]
    G -- "否" --> I["遍历 max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout"]
    H --> I
    I --> J{"字段值 &lt; 0?"}
    J -- "是" --> K["pedantic → 10157（字段文案）；否则 remove 字段"]
    J -- "否" --> L["后续默认与省略零值（含显式 0）"]
    K --> M["成功路径继续"]
    L --> M
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["请求 config：max_deliver=-2 / max_waiting=-1 / max_ack_pending=-2 / 六字段=-1"] --> B["pedantic 错误响应：type=consumer_create_response、code=400、err_code=10157、description=pedantic mode: …"]
    A --> C["非 pedantic 归一化"]
    C --> D["MD/MAP: -1；MW: 0→pull 512/push 省略；六字段: 0/省略"]
    D --> E["CONSUMER.INFO 投影：max_deliver=-1 或 max_ack_pending=-1、max_waiting=512 或省略、六字段缺失"]
    F["显式零值（max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout=0）"] --> E
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats（raw request）
    participant N as nats-server v2.15.4
    C->>N: CREATE MD（pedantic=true、max_deliver=-2）
    N->>N: setConsumerConfigDefaults：max_deliver < -1 → 10157
    N-->>C: 400/10157 pedantic mode: max_deliver must be set to -1
    C->>N: CREATE MD（pedantic=false、max_deliver=-2）
    N->>N: MaxDeliver = -1
    N-->>C: 成功；CONSUMER.INFO max_deliver=-1、max_ack_pending=1000
    C->>N: CREATE MW（push、pedantic=true、max_waiting=-1）
    N-->>C: 400/10157 pedantic mode: max_waiting must not be negative
    C->>N: CREATE MW（push、max_waiting=-1）；CREATE MWP（pull、max_waiting=-1）
    N->>N: MaxWaiting = 0；pull 再补默认 512；push 省略
    N-->>C: 成功；CONSUMER.INFO MW 省略 max_waiting；MWP max_waiting=512
    C->>N: CREATE MAP（pedantic=true、max_ack_pending=-2）→ 400/10157 max_ack_pending must be set to -1
    C->>N: 六字段分别以 -1 发 pedantic=true 请求
    N-->>C: 各返回 400/10157，文案分别为 max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout must not be negative
    C->>N: 同六个请求 pedantic=false
    N->>N: 负值归一化为 0（omitempty）
    N-->>C: 成功；CONSUMER.INFO 六字段省略
    C->>N: CREATE ZERO（六字段显式 0）
    N-->>C: 成功；CONSUMER.INFO 六字段省略
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats（raw request）
    participant P as js_parse_consumer_config
    participant S as JsConsumer 配置存储/INFO 投影
    C->>P: CREATE MD（pedantic=true、max_deliver=-2）
    P->>P: as_i64 < -1 且 pedantic → 10157
    P-->>C: 错误响应（consumer_create_response）
    C->>P: CREATE MD（pedantic=false、max_deliver=-2）
    P->>P: 写入 max_deliver=-1
    P->>S: 后续 max_ack_pending 默认 1000
    S-->>C: 成功；CONSUMER.INFO max_deliver=-1
    C->>P: CREATE MW/MWP（max_waiting=-1，pedantic=true）→ 10157
    C->>P: CREATE MW（push）/MWP（pull）pedantic=false
    P->>P: max_waiting=0；push 删除字段；pull 补 512
    P-->>C: 成功；CONSUMER.INFO MW 省略 / MWP 512
    C->>P: CREATE MAP（pedantic=true、max_ack_pending=-2）→ 10157
    C->>P: 六字段 -1、pedantic=true
    P-->>C: 各 10157（字段对应文案）
    C->>P: 六字段 -1、pedantic=false
    P->>P: remove(field)（等价 0）
    P-->>C: 成功；CONSUMER.INFO 六字段缺失
    C->>P: CREATE ZERO（六字段 0）
    P->>P: 零值移除（generic zero-removal）
    P-->>C: 成功；CONSUMER.INFO 六字段缺失
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`consumer_field_negative_pedantic_and_normalization_match_reference_nats_server`：

- 官方 async-nats 创建 memory stream `S136`（subjects `s136.>`），用 raw request
  （`stream_name`/`config`/顶层 `pedantic`）逐字段测试：
  - `max_deliver=-2`：pedantic → 400/10157 `pedantic mode: max_deliver must be set to -1`；
    非 pedantic 成功，CONSUMER.INFO `max_deliver=-1`、`max_ack_pending=1000`、`max_waiting` 省略。
  - `max_waiting=-1`：push pedantic → 400/10157 `max_waiting must not be negative`；
    push 非 pedantic 成功且 `max_waiting` 省略；pull 非 pedantic 成功且 `max_waiting=512`。
  - `max_ack_pending=-2`：pedantic → 400/10157 `max_ack_pending must be set to -1`；
    非 pedantic 成功且 `max_ack_pending=-1`。
  - `max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout=-1`：
    各 pedantic → 400/10157，文案分别为
    `pedantic mode: max_batch must not be negative`、
    `max_expires must not be negative`、`max_bytes must not be negative`、
    `idle_heartbeat must not be negative`、`inactive_threshold must not be negative`、
    `priority_timeout must not be negative`；各非 pedantic 成功且对应字段省略。
  - 显式 0：`max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout=0`
    创建成功且 CONSUMER.INFO 六字段省略。
- 10 个 pedantic 错误响应断言 type=`io.nats.jetstream.api.v1.consumer_create_response`、
  code=400、err_code=10157 与逐字段 description；11 个成功响应 `error_present=false`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52673852320、标签 `v0.499.0` run 52673860641 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅验证 memory stream、raw 创建请求、durable push 与无过滤 pull consumer、
  explicit ack policy 的九个字段负数 pedantic/归一化与零值省略。
- 未验证这些字段在更新（action=update）路径的校验/归一化、临时消费者
  `inactive_threshold` 负值归一化后的 5s 默认、stream/account/server limits 相关的
  pedantic 校验（`max_ack_pending`/`inactive_threshold`/`max_request_batch` 未设置）、
  `max_expires` 非零但 `<1ms`、`max_batch` 超过 server 上限、`max_bytes` 上限、
  `max_waiting` 在 push 上显式正值的投影、`max_ack_pending=0` 与 ack none 的组合、
  多个越界字段同时出现时的错误优先级、字段类型错误（浮点/字符串/负数超范围）与
  未知字段、并发创建/更新竞争。
- 未覆盖 pull fetch 请求超出 consumer `max_batch/max_expires/max_bytes` 的 409
  响应（S137 候选范围）、pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后的
  CONSUMER.INFO floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发
  NAK/ACK 竞争、file store/重启恢复。
- 未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、
  删除 reset 定时器、集群/leaf/gateway、API 412、多账户/tier、mirror/source、
  域切换、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
