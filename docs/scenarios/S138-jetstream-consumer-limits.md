# S138 JetStream 消费者 server/stream limits 默认与校验

**范围**：v0.501.0。生产实现 `JsConsumerLimitContext` 与
`js_parse_consumer_config_with_limits`，并在 `handle_js_api` 传入
`shared.config.jetstream_max_ack_pending`/`jetstream_max_request_batch` 与
stream 的 `consumer_limits`（`max_ack_pending`/`inactive_threshold`）。
上游依据：`setConsumerConfigDefaults` 在 AckWait/BackOff 之后应用
`streamCfg.ConsumerLimits`（`max_ack_pending` 0→stream 限制；`inactive_threshold`
0→stream 限制；pedantic 且 stream 限制 >0 而字段为 0 → 10157
`max_ack_pending must be set if it's configured in stream limits` /
`inactive_threshold must be set if it's configured in stream limits`），随后
`normalizeConsumerConfig` 给临时消费者补 5s；explicit/all 且 `max_ack_pending`
仍为 0 → 1000，但被 server（与 account）`max_ack_pending` 限制压小（仅当限制
< 1000）；pull 且 `max_batch` 为 0 且 server `max_request_batch > 0` → pedantic
10157 `max_request_batch must be set if it's JetStream limits are set`，否则
`max_batch = server max_request_batch`。`checkConsumerCfg` 再校验：pull 且
`max_expires != 0 && < 1ms` → 10115；pull 且 server `max_request_batch > 0 &&
max_batch > 限制` → 10125；server `max_ack_pending > 0 && max_ack_pending > 限制`
→ 10121；stream `consumer_limits.max_ack_pending > 0 && max_ack_pending > 限制`
→ 10121；stream `inactive_threshold > 0 && inactive_threshold > 限制` → 10153
（描述中的 limit 为 Go duration 字符串）。`max_ack_pending` 为 0 且 ack none
时因 Go `omitempty` 在 CONSUMER.INFO 省略。

## 1. 业务流程图

```mermaid
flowchart LR
    A["server limits: max_request_batch=5、max_ack_pending=50"] --> B["stream consumer_limits: max_ack_pending=7、inactive_threshold=2s"]
    B --> C["创建 pull consumer（无 max_ack_pending/max_batch/inactive_threshold）"]
    C --> D["默认：max_ack_pending=7、max_batch=5、inactive_threshold=2s（durable）；push 省略 max_batch/max_waiting"]
    B --> E["显式超限：max_ack_pending=8 → 10121 of 7；=60 → 10121 of 50（server 先）"]
    B --> F["inactive_threshold=3s → 10153 of 2s；max_batch=6 → 10125 of 5；max_expires=0.5ms → 10115"]
    B --> G["pedantic 且字段为 0：stream 限制 → 10157 must be set；pull 无 max_batch 且 server 限制 → 10157"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_consumer_config_with_limits(subject, filter, payload, limits)"] --> B["S136 负数 pedantic/归一化"] --> C["max_deliver=0→-1；pull max_waiting 默认 512；ack_wait 30s/backoff 处理"]
    C --> D{"max_ack_pending == 0?"}
    D -- "是" --> E{"pedantic && stream_max_ack_pending > 0?"}
    E -- "是" --> E1["10157 pedantic mode: max_ack_pending must be set if it's configured in stream limits"]
    E -- "否" --> F["若 stream 限制 >0 → max_ack_pending=stream 限制"]
    D -- "否" --> G
    F --> G{"inactive_threshold == 0?"}
    G -- "是" --> H{"pedantic && stream 限制 > 0?"}
    H -- "是" --> H1["10157 pedantic mode: inactive_threshold must be set if it's configured in stream limits"]
    H -- "否" --> I["若 stream 限制 >0 → inactive_threshold=stream 限制"]
    G -- "否" --> J
    I --> J["临时且仍为 0 → inactive_threshold=5s"]
    J --> K{"!ack_none && max_ack_pending == 0?"}
    K -- "是" --> L["默认 1000；若 server 限制 >0 且 <1000 → 取 server 限制"]
    K -- "否" --> M
    L --> M{"ack_none && max_ack_pending == 0?"} -- "是" --> M1["移除字段（omitempty）"]
    M -- "否" --> N
    M1 --> N{"pull 且 max_batch == 0 且 server 限制 > 0?"}
    N -- "是" --> O{"pedantic?"}
    O -- "是" --> O1["10157 pedantic mode: max_request_batch must be set if it's JetStream limits are set"]
    O -- "否" --> P["max_batch = server max_request_batch"]
    N -- "否" --> Q["后续 flow_control/pull/push 校验"]
    P --> Q
    Q --> R["pull: max_expires <1ms → 10115；max_batch > server 限制 → 10125"]
    R --> S["server max_ack_pending 超限 → 10121；stream max_ack_pending 超限 → 10121；stream inactive_threshold 超限 → 10153"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["server config jetstream.limits{max_request_batch:5,max_ack_pending:50}"] --> C["JsConsumerLimitContext"]
    B["stream consumer_limits{max_ack_pending:7,inactive_threshold:2s}"] --> C
    C --> D["js_parse_consumer_config_with_limits"]
    E["请求 config：max_ack_pending/max_batch/max_expires/inactive_threshold + 顶层 pedantic"] --> D
    D --> F["CONSUMER.INFO 投影：max_ack_pending=7/50；max_batch=5；max_waiting=512；inactive_threshold=2s；push 省略 max_batch/max_waiting"]
    D --> G["错误：10115 / 10125 / 10121 / 10153 / 10157 逐字段 description"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats（raw request）
    participant N as nats-server v2.15.4
    Note over N: 启动配置 jetstream { limits { max_request_batch:5, max_ack_pending:50 } }
    C->>N: CREATE S138L（stream consumer_limits max_ack_pending=7、inactive_threshold=2s 已建）
    C->>N: CREATE LD（pull、explicit，无 max_ack_pending/max_batch/inactive_threshold）
    N->>N: setConsumerConfigDefaults：stream 限制 → max_ack_pending=7、inactive_threshold=2s；pull max_batch 默认 5
    N-->>C: 成功；INFO max_ack_pending=7、inactive_threshold=2s、max_batch=5、max_waiting=512
    C->>N: CREATE LEPH（ephemeral、无 inactive_threshold）
    N->>N: stream inactive_threshold=2s（先于临时 5s 默认）
    N-->>C: 成功；INFO max_ack_pending=7、inactive_threshold=2s
    C->>N: CREATE LMAPOVER（push、max_ack_pending=8）→ 400/10121 of 7
    C->>N: CREATE LMAP60（push、max_ack_pending=60）→ 400/10121 of 50（server 限制先检查）
    C->>N: CREATE LITOVER（push、max_ack_pending=7、inactive_threshold=3s）→ 400/10153 of 2s
    C->>N: CREATE LPEDACK（push、pedantic、inactive=2s、无 max_ack_pending）→ 400/10157 pedantic mode: max_ack_pending must be set if it's configured in stream limits
    C->>N: CREATE LPEDIT（push、pedantic、max_ack_pending=7、无 inactive）→ 400/10157 pedantic mode: inactive_threshold must be set if it's configured in stream limits
    C->>N: CREATE PEDNOBATCH（S138P、pull、pedantic、max_ack_pending=50、无 max_batch）→ 400/10157 pedantic mode: max_request_batch must be set if it's JetStream limits are set
    C->>N: CREATE EXPSMALL（pull、max_expires=0.5ms）→ 400/10115 consumer max request expires needs to be >= 1ms
    C->>N: CREATE MBOVER（pull、max_batch=6）→ 400/10125 consumer max request batch exceeds server limit of 5
    C->>N: CREATE ZEROACK（push、max_ack_pending=0）→ 成功；INFO max_ack_pending=50
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats（raw request）
    participant H as handle_js_api
    participant P as js_parse_consumer_config_with_limits
    C->>H: CREATE LD（S138L）
    H->>H: 读取 stream.config.consumer_limits 与 shared.config.jetstream_max_*
    H->>P: parse(payload, JsConsumerLimitContext{50,5,7,2s})
    P->>P: max_ack_pending 0→7；inactive_threshold 0→2s；!ack_none 且仍 0→1000 被 server 50 压小；pull max_batch 0→5
    P-->>H: Ok(config,"LD") → 存储/INFO 投影
    H-->>C: 成功；CONSUMER.INFO max_ack_pending=7、inactive_threshold=2s、max_batch=5
    C->>H: CREATE LAPOVER
    P-->>H: 8 > stream 7 → 400/10121 "consumer max ack pending exceeds system limit of 7"
    H-->>C: 错误响应
    C->>H: CREATE LMAP60
    P-->>H: 60 > server 50 → 400/10121 "... of 50"
    C->>H: CREATE LITOVER
    P-->>H: 3s > stream 2s → 400/10153 "consumer inactive threshold exceeds system limit of 2s"（js_go_duration_string）
    C->>H: CREATE LPEDACK / LPEDIT / PEDNOBATCH
    P-->>H: 10157 pedantic mode: ...（各字段 must be set 文案）
    C->>H: CREATE EXPSMALL / MBOVER
    P-->>H: 10115 / 10125（pull 校验块）
    C->>H: CREATE ZEROACK（max_ack_pending=0）
    P->>P: 0→1000 被 server 50 压小 → 50
    H-->>C: 成功；INFO max_ack_pending=50
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`consumer_server_and_stream_limits_match_reference_nats_server`：

- 候选/官方均以配置 `jetstream { store_dir, limits { max_request_batch: 5,
  max_ack_pending: 50 } }` 启动；官方 async-nats 创建 memory stream `S138P`
  （subjects `s138p.>`）与 `S138L`（subjects `s138l.>`，consumer_limits
  `max_ack_pending=7`、`inactive_threshold=2s`）。
- S138P（无 stream consumer_limits）raw create：
  - `PD`（pull、explicit、无限制字段）→ 成功；CONSUMER.INFO `max_ack_pending=50`、
    `max_batch=5`、`max_waiting=512`、`max_expires`/`inactive_threshold`/`deliver_subject` 省略；
  - `PUSH`（push、explicit）→ 成功；`max_ack_pending=50`，`max_batch`/`max_waiting` 省略；
  - `MAPOVER`（push、`max_ack_pending=51`）→ 400/10121
    `consumer max ack pending exceeds system limit of 50`；`MAPEDGE`（50）成功；
  - `MBOVER`（pull、`max_batch=6`）→ 400/10125
    `consumer max request batch exceeds server limit of 5`；`MBEDGE`（5）成功；
  - `EXPSMALL`（pull、`max_expires=500000`）→ 400/10115
    `consumer max request expires needs to be >= 1ms`；`EXPMIN`（`1000000`）成功且
    CONSUMER.INFO `max_expires=1000000`、`max_batch=5`；
  - `PEDNOBATCH`（pull、pedantic、`max_ack_pending=50`、无 `max_batch`）→ 400/10157
    `pedantic mode: max_request_batch must be set if it's JetStream limits are set`；
  - `PEDBATCH`（pull、pedantic、`max_batch=2`、`max_ack_pending=50`）→ 成功，
    INFO `max_batch=2`；
  - `PEDACK`（push、pedantic、`max_ack_pending=10`）→ 成功，INFO `max_ack_pending=10`；
  - `ZEROACK`（push、`max_ack_pending=0`）→ 成功，INFO `max_ack_pending=50`。
- S138L（stream consumer_limits）raw create：
  - `LD`（pull、durable）→ 成功，INFO `max_ack_pending=7`、`inactive_threshold=2000000000`、
    `max_batch=5`、`max_waiting=512`；
  - `LEPH`（ephemeral、无 `inactive_threshold`）→ 成功，INFO `max_ack_pending=7`、
    `inactive_threshold=2000000000`（stream 限制先于临时 5s 默认）；
  - `LMAPOVER`（push、`max_ack_pending=8`）→ 400/10121 `of 7`；`LMAP60`（60）→
    400/10121 `of 50`（server 限制先于 stream 限制）；
  - `LITOVER`（push、`max_ack_pending=7`、`inactive_threshold=3s`）→ 400/10153
    `consumer inactive threshold exceeds system limit of 2s`；`LITEDGE`（2s）成功；
  - `LPEDACK`（push、pedantic、`inactive_threshold=2s`、无 `max_ack_pending`）→
    400/10157 `pedantic mode: max_ack_pending must be set if it's configured in stream limits`；
  - `LPEDIT`（push、pedantic、`max_ack_pending=7`、无 `inactive_threshold`）→
    400/10157 `pedantic mode: inactive_threshold must be set if it's configured in stream limits`；
  - `LPEDOK`（push、pedantic、7 与 2s 都显式）→ 成功，INFO 保持 7/2s；
  - `LZEROACK`（push、`max_ack_pending=0`、`inactive_threshold=2s`）→ 成功，INFO
    `max_ack_pending=7`。
- 错误响应断言 type=`consumer_create_response`、code=400、逐字段 err_code 与
  description；成功响应 `error_present=false`；**1 个 normalized event** 与官方
  nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52689295478、标签 `v0.501.0` run 52689304358 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅验证 memory stream、raw 创建请求、explicit ack policy、durable push 与
  无过滤 pull、单账户 `$G`、server limits 仅 `max_request_batch`/`max_ack_pending`、
  stream consumer_limits 仅 `max_ack_pending`/`inactive_threshold`（固定 7/2s）。
- 未验证更新（action=update）路径的 limits 默认/校验、account 级
  `max_ack_pending` 限制、server `max_ack_pending > 1000` 时默认保持 1000 的边界、
  ack none 的 `max_ack_pending=0` 省略投影、`max_batch/max_bytes` 超过 account
  限制、jetstream `default_max_consumers` 与 limits 的组合、stream 更新
  consumer_limits 后既有消费者的重算、临时消费者 stream 限制缺失时的 5s、
  `max_expires` 为 0/负数（S136 已覆盖负数归一化）、`max_expires` 与
  `max_batch` 同时越界时的错误优先级、`max_ack_pending` 与 `inactive_threshold`
  同时越界、`max_batch` 负值（10114，归一化后不可达）、`max_batch` 服务器限制
  与消费者请求限制的运行时 409 交互（S137 已覆盖固定 consumer 限制）、
  server limits 为 0 时无 pedantic 默认检查、多账户/tier。
- 未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后的 floor/num_redelivered
  投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、
  pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset
  定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
