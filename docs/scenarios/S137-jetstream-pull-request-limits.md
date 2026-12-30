# S137 JetStream pull 请求的 max_batch / max_expires / max_bytes 限制

**范围**：v0.500.0。补齐 pull 请求级限制的官方差分，并修复 `max_expires` 超限
错误文案中的 Go 时长格式化。上游 `processNextMsgRequest` 在解析
`nextReqFromMsg` 后先检查请求是否超过 consumer 配置的 `MaxRequestBatch`、
`MaxRequestExpires`、`MaxRequestMaxBytes`，超限时向请求 reply 主题发送仅含
状态行的消息 `NATS/1.0 409 <description>\r\n\r\n`（无 payload），顺序为
batch → expires → bytes，且先于 priority 组校验与任何等待/交付。
`MaxRequestExpires` 的描述由 Go `fmt.Sprintf("Exceeded MaxRequestExpires of %v",
o.cfg.MaxRequestExpires)` 生成，即 `time.Duration.String()`（如 `1500ms`→`1.5s`、
`90s`→`1m30s`）。

## 上游行为

- `nextReqFromMsg`：空 payload → batch=1；纯数字 payload（`strconv.Atoi`）→ batch=n；
  JSON `{"batch":...}` 缺省 batch=0；`expires` 为相对当前的时长；
  `max_bytes` 为请求字节上限。
- 限制检查：
  1. `MaxRequestBatch > 0 && batchSize > MaxRequestBatch` →
     `409 Exceeded MaxRequestBatch of <MaxRequestBatch>`；
  2. `!expires.IsZero() && MaxRequestExpires > 0 && expires.After(now + MaxRequestExpires)` →
     `409 Exceeded MaxRequestExpires of <Go duration>`；
  3. `maxBytes > 0 && MaxRequestMaxBytes > 0 && maxBytes > MaxRequestMaxBytes` →
     `409 Exceeded MaxRequestMaxBytes of <MaxRequestMaxBytes>`。
- 这些检查发生在等待队列/交付之前；超限请求不改变 `delivered`、`ack_floor` 或
  `num_pending`。等于限制的请求被接受并正常交付。

| 上游 | nats-rs |
|---|---|
| 409 状态行响应到 reply、空 payload | `js_consumer_next` 用 `publish_internal_reply(reply, None, Some(b"NATS/1.0 409 ...\r\n\r\n"), b"")` |
| batch → expires → bytes 顺序 | `js_consumer_next` 的 `request_limits` 检查顺序一致（batch、expires、max_bytes），在 priority 校验之前 |
| `%v` 时长格式 | `js_go_duration_string(limit_expires_ns)`；本轮重写为 Go `time.Duration.String()` 的非负实现：<1s 用 ns/µs/ms（µs/ms 至多 3/6 位小数、去尾零），≥1s 用 h/m/s 且秒小数至多 9 位、去尾零（`1m30s`、`1.5s`、`1.5ms`） |
| `%v` 字节数 | `format!("Exceeded MaxRequestMaxBytes of {limit_bytes}")`（整数） |

## 1. 业务流程图

```mermaid
flowchart LR
    A["pull MSG.NEXT 请求（reply 主题、batch/expires/max_bytes）"] --> B{"batch &gt; max_batch?"}
    B -- "是" --> E1["409 Exceeded MaxRequestBatch of N（空 payload）"]
    B -- "否" --> C{"expires &gt; max_expires?"}
    C -- "是" --> E2["409 Exceeded MaxRequestExpires of Go duration"]
    C -- "否" --> D{"max_bytes &gt; max_bytes 配置?"}
    D -- "是" --> E3["409 Exceeded MaxRequestMaxBytes of N"]
    D -- "否" --> F["正常交付（或等待/超时）；限制等值被接受"]
    E1 --> G["不改变 delivered/floor/num_pending"]
    E2 --> G
    E3 --> G
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["nextReqFromMsg：空→batch=1；数字→batch=n；JSON→batch 缺省 0"] --> B["MaxRequestBatch > 0 且 batch > 限制?"]
    B -- "是" --> X1["sendErr(409, Exceeded MaxRequestBatch of …)；return"]
    B -- "否" --> C["请求 expires 非零 且 MaxRequestExpires > 0 且 expires > now+MaxRequestExpires?"]
    C -- "是" --> X2["sendErr(409, Exceeded MaxRequestExpires of Go duration)；return"]
    C -- "否" --> D["maxBytes > 0 且 MaxRequestMaxBytes > 0 且 maxBytes > 限制?"]
    D -- "是" --> X3["sendErr(409, Exceeded MaxRequestMaxBytes of …)；return"]
    D -- "否" --> E["priority 组/策略校验 → 加入等待队列或立即交付"]
    X1 --> F["仅状态行响应：NATS/1.0 409 desc + 空 payload"]
    X2 --> F
    X3 --> F
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["请求配置：MaxRequestBatch=2 / MaxRequestExpires=1s / MaxRequestMaxBytes=1000"] --> B["请求 JSON 字段"]
    B --> C["比较：batch=3 → batch 错误；expires=2s → expires 错误；max_bytes=1001 → bytes 错误"]
    C --> D["响应：status=409、description 逐字段、payload_len=0"]
    E["等值请求：batch=2、expires=1s、max_bytes=1000"] --> F["被接受；投递 m1/m2（ACK reply 形状 $JS.ACK.S137.OK.1.1.1 / .1.2.2）"]
    G["CONSUMER.INFO：over-limit LALL delivered 0/0、pending 2；OK delivered 2/2、floor 2/2、pending 0"] --> H["超限不消费、等值请求正常消费并 ACK"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats（raw request）
    participant N as nats-server v2.15.4
    C->>N: NEXT S137.LALL {"batch":3,"expires":1s,"max_bytes":1000}
    N->>N: batchSize=3 > MaxRequestBatch=2
    N-->>C: NATS/1.0 409 Exceeded MaxRequestBatch of 2（空 payload）
    C->>N: NEXT LALL {"batch":3,"expires":2s,"max_bytes":2000}
    N-->>C: 409 Exceeded MaxRequestBatch of 2（batch 优先）
    C->>N: NEXT LALL {"batch":2,"expires":2s,"max_bytes":1000}
    N-->>C: 409 Exceeded MaxRequestExpires of 1s
    C->>N: NEXT LALL {"batch":2,"expires":2s,"max_bytes":2000}
    N-->>C: 409 Exceeded MaxRequestExpires of 1s（expires 优先于 bytes）
    C->>N: NEXT LALL {"batch":2,"expires":1s,"max_bytes":1001}
    N-->>C: 409 Exceeded MaxRequestMaxBytes of 1000
    C->>N: NEXT LB {"batch":3} / 纯数字 "3"
    N-->>C: 409 Exceeded MaxRequestBatch of 2
    C->>N: NEXT LE/LE15/LE500/LE90/LE1MS/LE1500US 超限 expires
    N-->>C: 409 Exceeded MaxRequestExpires of 1s / 1.5s / 500ms / 1m30s / 1ms / 1.5ms
    C->>N: NEXT LBY {"max_bytes":11}
    N-->>C: 409 Exceeded MaxRequestMaxBytes of 10
    C->>N: CONSUMER.INFO LALL
    N-->>C: delivered 0/0、floor 0/0、num_pending=2、num_ack_pending=0、num_redelivered=0
    C->>N: NEXT S137.OK {"batch":2,"expires":1s,"max_bytes":1000,"no_wait":true}（reply s137ok）
    N-->>C: delivery m1（reply $JS.ACK…1.1.1…）
    N-->>C: delivery m2（reply $JS.ACK…1.2.2…）
    C->>N: +ACK ×2
    C->>N: CONSUMER.INFO OK
    N-->>C: delivered 2/2、floor 2/2、num_pending=0、num_ack_pending=0、num_redelivered=0
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats（raw request）
    participant J as js_consumer_next
    participant R as publish_internal_reply
    C->>J: NEXT LALL batch=3（expires=1s、max_bytes=1000）
    J->>J: request_limits：limit_batch=2 → batch > limit
    J->>R: NATS/1.0 409 Exceeded MaxRequestBatch of 2
    R-->>C: 空 payload、status=409
    C->>J: NEXT LALL batch=2、expires=2s、max_bytes=1000
    J->>R: limit_expires_ns=1s → js_go_duration_string(1s)="1s"
    R-->>C: 409 Exceeded MaxRequestExpires of 1s
    C->>J: NEXT LE15 expires=2s（max_expires=1.5s）
    J->>J: js_go_duration_string(1_500_000_000)="1.5s"（Go 语义，非 "1500ms"）
    J->>R: 409 Exceeded MaxRequestExpires of 1.5s
    R-->>C: status=409
    C->>J: NEXT LE90 expires=100s（max_expires=90s）
    J->>R: "1m30s"
    R-->>C: 409 Exceeded MaxRequestExpires of 1m30s
    C->>J: NEXT LALL batch=2、expires=1s、max_bytes=1001
    J->>R: 409 Exceeded MaxRequestMaxBytes of 1000
    R-->>C: status=409
    C->>J: NEXT OK 等值请求（batch=2、expires=1s、max_bytes=1000、no_wait）
    J->>J: 全部通过 → 交付 m1、m2（ACK reply 含 stream/consumer/delivered/sseq/cseq、时间戳、pending）
    C->>J: +ACK ×2 → CONSUMER.INFO OK delivered 2/2、floor 2/2
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增 `pull_request_limits_match_reference_nats_server`：

- 官方 async-nats 创建 memory stream `S137`（subjects `s137.>`），发布 `m1`、`m2`；
  创建 typed pull consumers `LALL`（max_batch=2、max_expires=1s、max_bytes=1000）、
  `LB`（max_batch=2）、`LE`（max_expires=1s）、`LE15`（1.5s）、`LE500`（500ms）、
  `LE90`（90s）、`LE1MS`（1ms）、`LE1500US`（1.5ms）、`LBY`（max_bytes=10）、
  `OK`（三限制同值）。
- 10 个超限请求（组合与单字段）断言 status=409、逐字段 description、payload_len=0：
  - `LALL`：batch=3（其余等值）→ `Exceeded MaxRequestBatch of 2`；
    batch=3+expires=2s+max_bytes=2000 → batch 优先；
    batch=2+expires=2s+max_bytes=1000 → `Exceeded MaxRequestExpires of 1s`；
    batch=2+expires=2s+max_bytes=2000 → expires 优先于 bytes；
    batch=2+expires=1s+max_bytes=1001 → `Exceeded MaxRequestMaxBytes of 1000`；
  - `LB`：JSON `{"batch":3}` 与纯数字 `3` → `Exceeded MaxRequestBatch of 2`；
  - `LE`：`{"expires":2s}` → `Exceeded MaxRequestExpires of 1s`；
  - `LE15` → `1.5s`；`LE500` → `500ms`；`LE90` → `1m30s`；`LE1MS` → `1ms`；
    `LE1500US` → `1.5ms`；
  - `LBY`：`{"max_bytes":11}` → `Exceeded MaxRequestMaxBytes of 10`。
- 超限后 `LALL` CONSUMER.INFO：delivered 0/0、floor 0/0、num_pending=2、
  num_ack_pending=0、num_redelivered=0（未消费）。
- `OK` 等值请求（batch=2、expires=1s、max_bytes=1000、no_wait=true）被接受：收到
  payload `["m1","m2"]`、无状态行；ACK reply 形状归一化为
  `$JS.ACK.S137.OK.1.1.1.<ts>.<pending>` 与 `$JS.ACK.S137.OK.1.2.2.<ts>.<pending>`；
  ACK 后 delivered 2/2、floor 2/2、num_pending=0、num_ack_pending=0、num_redelivered=0。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows 标签 `v0.500.0` run 52679114831 `completed successfully`；`main` run 52679104649 attempt 1 failure（S223 文件存储重启后 8s 就绪超时），attempt 2 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅验证 memory stream、单账户 `$G`、durable pull consumer（无过滤、explicit）对
  `max_batch`/`max_expires`/`max_bytes` 的 409 文案、顺序、空 payload、等值边界与
  单次 `no_wait` 请求的简单 ACK 投影。
- 未验证超限检查与 heartbeat/expires 超时、priority 组请求（`min_pending`/
  `min_ack_pending`/`id`/`group`）组合时的优先级、`batch=0`/负 batch/非 JSON 文本、
  batch 超过上限 1000 与 consumer max_batch≥1000 的组合、max_expires 配置小于 1ms 的
  创建报错（10131 候选 S138）、max_batch/max_bytes 超过 server/account 限制、
  push consumer 上 MSG.NEXT 的 409（"Consumer is push based" 已由其他测试覆盖）、
  等待队列满、JSON 未知字段/类型错误、多消息批量大负载与 max_bytes 精确扣减、
  `+NXT`/多 waiter/队列组/priority 交互；未覆盖 pull 的 delayed NAK/backoff 耗尽、
  max_deliver 耗尽后的 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、
  并发 NAK/ACK 竞争、file store/重启恢复。
- 未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、
  删除 reset 定时器、集群/leaf/gateway、API 412、多账户/tier、mirror/source、
  域切换、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
