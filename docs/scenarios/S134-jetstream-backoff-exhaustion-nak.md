# S134 JetStream backoff 与 max_deliver 耗尽、delayed NAK 的交互

**范围**：v0.497.0。生产代码沿用 v0.496.0；补齐 `ConsumerConfig.backoff` 与
`max_deliver` 耗尽、以及 delayed NAK 覆盖 backoff 后红投递索引推进的官方差分。
上游依据：`server/consumer.go` 的 `hasMaxDeliveries`（`dc = rdc[seq]+1`，
`dc >= max_deliver` 时删除 pending、`updateDelivered(p.Sequence, seq, dc+1, ...)`、
`moveAckFloor`、记录 `rdc[seq]=dc`，此后不再重投递）；`processNak` 以 NAK 的
delay 安排下一次重投递（覆盖 AckWait/backoff 定时器）；红投递后
`incDeliveryCount` 增加 `rdc`，下一次 `checkPending`/`trackPending` 以
`BackOff[min(rdc, len-1)]` 选择延迟。

## 上游行为

- `EXH`：push consumer（`backoff=[120ms,200ms]`、`max_deliver=3`、explicit）
  收到 1 条消息后：
  - 交付 count 1（立即）、count 2（约 120ms 后）、count 3（约 200ms 后）；
  - 第三次交付后不 ACK；下一次 pending 到期执行 `hasMaxDeliveries`：
    `dc = rdc+1 = 3 >= max_deliver` → 删除 pending、移动 floor、记录
    `rdc[3]`，不再投递 count 4。
- `NAKBK`：push consumer（`backoff=[500ms,900ms]`、`max_deliver` 未设置、
  explicit）收到 1 条消息后：
  - 交付 count 1；
  - 客户端在该 delivery 的 ACK reply 上发布 `-NAK {"delay":100000000}`（100ms）；
  - 约 100ms 后交付 count 2（NAK delay 优先于 backoff[0]=500ms 的定时器）；
  - 不 ACK；第二次交付后的 pending 到期按 `BackOff[min(rdc=1, len-1)]=BackOff[1]=900ms`
    计算 → 约 900ms 后交付 count 3（而不是 500ms）；
  - 在 count 3 的 ACK reply 上 `+ACK`：final delivered stream 2（`s134.nak`
    在本 stream 中为第 2 条消息）、delivered consumer 3、floor 2/3、
    num_pending=0、num_ack_pending=0、num_redelivered=0。

| 上游 | nats-rs |
|---|---|
| `dc = rdc+1 >= max_deliver` 时耗尽 | `js_push_deliver` 的 `pending.deliveries >= max_deliver` → 标 `pending.exhausted`、不再选为重投递候选（S49–S77 已有语义，本轮与 backoff 组合验证） |
| delayed NAK 覆盖 AckWait/backoff | `js_ack_inner` 的 `-NAK` 分支按 payload 的 `delay`（JSON nanos 或 Go duration）设置 `pending.redeliver_at`；`js_pending_due` 优先使用 `redeliver_at` |
| 红投递后 backoff 索引推进 | 重投递时 `pending.deliveries` 递增；下一次 `js_pending_effective_delay` 取 `backoff[min(deliveries-1, len-1)]` |
| 第三次交付后 ACK 的 floor | `js_ack_inner` 删除 pending、`js_recompute_ack_floor` 回落到 delivered 计数（3,2） |

## 1. 业务流程图

```mermaid
flowchart LR
    A["EXH：backoff=[120ms,200ms]、max_deliver=3"] --> B["发布 s134.exh；交付 count 1"]
    B --> C["约 120ms 后 count 2"]
    C --> D["约 200ms 后 count 3"]
    D --> E["不 ACK；下次到期 dc=3>=3 → 耗尽，不再交付"]
    E --> F["NAKBK：backoff=[500ms,900ms]；发布 s134.nak；交付 count 1"]
    F --> G["-NAK {delay:100ms} → 约 100ms 后 count 2"]
    G --> H["不 ACK；下次延迟=BackOff[1]=900ms → 约 900ms 后 count 3"]
    H --> I["+ACK count 3 → delivered 3/2、floor 3/2、num_ack_pending=0"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["交付 count=1；pending.deliveries=1"] --> B{"收到 -NAK?"}
    B -- "是" --> C["pending.redeliver_at = now + delay；立即唤醒若 delay=0"]
    B -- "否" --> D["等待 js_pending_due"]
    C --> E["到期重投递：deliveries=2"]
    D --> E
    E --> F["js_pending_due：优先 redeliver_at；否则 delay=backoff[min(deliveries-1,len-1)]"]
    F --> G["交付：deliveries 再 +1；redeliver_at 清空"]
    G --> H{"deliveries >= max_deliver?（max_deliver != -1）"}
    H -- "是" --> I["标记 exhausted；不再选为重投递候选"]
    H -- "否" --> F
    G --> J["收到 +ACK：删除 pending、floor=delivered 计数"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["EXH 配置：backoff [120ms,200ms]、max_deliver=3"] --> B["pending.deliveries 1→2→3"]
    B --> C["max_deliver 判定：3 >= 3 → pending.exhausted=true；extra=0"]
    D["NAKBK 配置：backoff [500ms,900ms]"] --> E["NAK payload -NAK {delay:100000000}"]
    E --> F["pending.redeliver_at = now + 100ms"]
    F --> G["重投递 deliveries=2；redeliver_at=None"]
    G --> H["下一次 delay = backoff[min(1,1)] = 900ms"]
    H --> I["重投递 deliveries=3；ACK → floor=(3,2)、num_ack_pending=0"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    C->>N: CREATE EXH（explicit、backoff=[120ms,200ms]、max_deliver=3）
    C->>N: PUB s134.exh
    N-->>C: delivery count 1
    Note over N: 120ms（BackOff[0]）后到期
    N-->>C: delivery count 2
    Note over N: 200ms（BackOff[1]）后到期
    N-->>C: delivery count 3
    N->>N: 再次到期：dc=rdc+1=3 >= max_deliver → 删除 pending、记录 rdc、不再投递
    C->>N: CREATE NAKBK（explicit、backoff=[500ms,900ms]）
    C->>N: PUB s134.nak
    N-->>C: delivery count 1
    C->>N: PUB -NAK {"delay":100000000}（count 1 的 reply）
    Note over N: 100ms（NAK delay）后到期
    N-->>C: delivery count 2
    Note over N: 本次无 NAK：BackOff[min(1,1)]=900ms 后到期
    N-->>C: delivery count 3
    C->>N: PUB +ACK（count 3 的 reply）
    N-->>C: CONSUMER.INFO：delivered 3/2、floor 3/2、num_pending=0、num_ack_pending=0、num_redelivered=0
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant D as js_push_deliver / js_push_redeliver_due
    participant P as js_pending_due / js_pending_effective_delay
    participant A as js_ack_inner
    C->>D: CREATE EXH + PUB s134.exh
    D-->>C: delivery count 1
    D->>P: 到期判定：backoff[min(0,1)] = 120ms → 重投递
    D-->>C: delivery count 2
    D->>P: backoff[min(1,1)] = 200ms → 重投递
    D-->>C: delivery count 3
    D->>D: pending.deliveries=3 >= max_deliver=3 → 标 exhausted，不再投递
    C->>A: CREATE NAKBK + PUB s134.nak → delivery count 1
    C->>A: PUB -NAK {"delay":100000000}
    A->>A: pending.redeliver_at = now + 100ms
    D->>P: redeliver_at 优先 → 100ms 后重投递
    D-->>C: delivery count 2；redeliver_at 清空
    D->>P: 无 redeliver_at → backoff[min(1,1)] = 900ms
    D-->>C: delivery count 3
    C->>A: PUB +ACK
    A->>A: 删除 pending；js_recompute_ack_floor → floor=(3,2)
    A-->>C: delivered 3/2、num_ack_pending=0、num_redelivered=0
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`backoff_exhaustion_and_delayed_nak_match_reference_nats_server`：

- 官方 async-nats 创建 memory stream `S134`（subjects `s134.>`），分别订阅
  `s134exh`/`s134nak` 并创建：
  - `EXH`：push、filter `s134.exh`、explicit、backoff=[120ms,200ms]、max_deliver=3；
  - `NAKBK`：push、filter `s134.nak`、explicit、backoff=[500ms,900ms]、max_deliver 未设置。
- EXH：发布 1 条消息后收到 delivery count `[1,2,3]`；
  `exh_second_delay_ok`（≥100ms）与 `exh_third_delay_ok`（≥180ms）为 true；
  之后 600ms 内无额外交付（`exh_extra_after_exhaust=0`）。
- NAKBK：发布 1 条消息，收到 count 1 后发布 `-NAK {"delay":100000000}`：
  - 约 100ms 后 count 2（`nak_first_ok`：≥70ms）；
  - 不 ACK；约 900ms 后 count 3（`nak_second_ok`：≥800ms）；
  - 对 count 3 发布 `+ACK` 后 `final_nak`：delivered_stream_seq=2、
    delivered_consumer_seq=3、ack_floor_stream_seq=2、ack_floor_consumer_seq=3、
    num_pending=0、num_ack_pending=0、num_redelivered=0。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52663719519、标签 `v0.497.0` run 52663727786 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅验证 push consumer（memory、filter 单主题、explicit）的
  `backoff + max_deliver=3` 耗尽停止与 `-NAK` delay 覆盖 backoff 后索引推进；
  未验证 pull consumer 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后的
  CONSUMER.INFO floor/num_redelivered 投影（本测试只断言不再投递）、
  term/WPI/ACK 与 backoff 交互、backoff[0]=0、pedantic、并发 NAK/ACK 竞争、
  file store/重启恢复。
- 未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、
  删除/reset 定时器、集群/leaf/gateway、API 412、多账户/tier、mirror/source、
  域切换、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
