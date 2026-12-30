# S133 JetStream Pull consumer backoff 调度（3 段 + 末段封顶）与更新配置校验

**范围**：v0.496.0。上游依据：`server/consumer.go` 的 `checkPending` 使用
`BackOff[min(rdc[seq], len-1)]` 计算每条 pending 的下一次重投递延迟（pull 与
push 共用 pending/检查逻辑）；`setConsumerConfigDefaults` 以 `BackOff[0]` 覆盖
`AckWait`；`checkConsumerCfg` 与 `updateConfig` 校验
`len(BackOff) > MaxDeliver`（`MaxDeliver != -1`）→ 10116、负 backoff → 10184；
更新配置以请求中的 `BackOff` 替换旧值（缺省即清除）。本轮在 S132 已有 push
backoff 调度基础上，验证 pull 重投递路径，并修复候选更新配置时未复制/清除
`backoff` 的缺口。

## 上游行为

- Pull consumer `PBO`：`ack_policy=explicit`、`backoff=[120ms,250ms,400ms]`、
  `ack_wait` 未设置 → CONSUMER.INFO `ack_wait=120ms`、`backoff` 原样、
  `max_deliver=-1`、`max_ack_pending=1000`。
- 发布 1 条消息后连续 fetch 5 次（每次 max_messages=1）：
  - delivery count 1（立即）、2（约 120ms 后）、3（约 250ms 后）、
    4（约 400ms 后）、5（约 400ms 后，末段封顶）；
  - ACK 第 5 次交付后：delivered stream 1、delivered consumer 5、
    ack_floor 1/5、num_pending=0、num_ack_pending=0、num_redelivered=0。
- 更新配置（原始 API `action: update`）：
  - 创建 `UPD`：`backoff=[1s,2s]`、`max_deliver=2` → 成功；
  - 更新 `max_deliver=1` + 两个 backoff → 400/10116；
  - 更新 `max_deliver=2` + 三个 backoff → 400/10116；
  - 更新 `backoff=[-1]` → 400/10184；
  - 更新 `backoff=[90ms,180ms,270ms]` + `max_deliver=3` → 成功，CONSUMER.INFO
    显示 `ack_wait=90ms`、`backoff` 新值、`max_deliver=3`；
  - 更新不带 `backoff`（`max_deliver=3`）→ 成功，CONSUMER.INFO `backoff` 消失、
    `ack_wait=30s`（explicit 默认）。

| 上游 | nats-rs |
|---|---|
| pull 重投递按 `BackOff[min(rdc,len-1)]` | S132 的 `js_pending_effective_delay` 已用于 pull 的 pending due 判定（`ack_wait` 非零时）；本轮用官方差分验证 |
| 更新配置校验 10184/10116 | `js_parse_consumer_config` 在更新请求解析时执行（负值 10184、长度 10116） |
| 更新替换/清除 `BackOff` | `js_apply_consumer_update` 新增：`new_config` 有 `backoff` 则写入，否则移除；`ack_wait` 已随新配置复制 |
| `AckWait = BackOff[0]` | S132 归一化（更新请求同样经过解析） |

## 1. 业务流程图

```mermaid
flowchart LR
    A["Pull PBO：explicit、backoff=[120ms,250ms,400ms]"] --> B["发布 1 条消息"]
    B --> C["fetch #1 → delivery count 1"]
    C --> D["fetch #2 → 约 120ms 后 delivery count 2"]
    D --> E["fetch #3 → 约 250ms 后 delivery count 3"]
    E --> F["fetch #4 → 约 400ms 后 delivery count 4"]
    F --> G["fetch #5 → 约 400ms 后 delivery count 5（末段封顶）"]
    G --> H["ACK #5 → delivered 1/5、floor 1/5、num_ack_pending=0"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["CONSUMER.CREATE/UPDATE（backoff）"] --> B["js_parse_consumer_config：AckWait=BackOff[0]"]
    B --> C{"backoff 任一 <0?"}
    C -- "是" --> D["400 / 10184"]
    C -- "否" --> E{"max_deliver != -1 且 len(backoff) > max_deliver?"}
    E -- "是" --> F["400 / 10116"]
    E -- "否" --> G{"action=update 且消费者存在?"}
    G -- "是" --> H["js_apply_consumer_update：复制 ack_wait/max_deliver 等；有 backoff 写入、否则移除"]
    G -- "否" --> I["创建消费者"]
    H --> J["js_pending_due(pending, now, config, ack_wait)"]
    I --> J
    J --> K["delay = backoff[min(deliveries-1, len-1)]"]
    K --> L["pull 服务等待者：到期后交付重投递"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["PBO config：backoff [120ms,250ms,400ms]"] --> B["pending.deliveries=1"]
    B --> C["delay=backoff[0]=120ms → 重投递 deliveries=2"]
    C --> D["delay=backoff[1]=250ms → deliveries=3"]
    D --> E["delay=backoff[2]=400ms → deliveries=4"]
    E --> F["delay=backoff[min(3,2)]=400ms → deliveries=5"]
    F --> G["ACK：pending 删除、floor=1/5（consumer 5）"]
    H["UPD update：backoff=[90ms,180ms,270ms]、max_deliver=3"] --> I["CONSUMER.INFO：ack_wait=90ms、backoff 新值、max_deliver=3"]
    J["UPD update：无 backoff、max_deliver=3"] --> K["CONSUMER.INFO：backoff 缺失、ack_wait=30s"]
    L["UPD update：max_deliver=1/2 + 超长 backoff"] --> M["10116"]
    N["UPD update：backoff=[-1]"] --> O["10184"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    C->>N: CREATE PBO（pull、explicit、backoff=[120ms,250ms,400ms]）
    N-->>C: CONSUMER.INFO：ack_wait=120ms、backoff 3 段、max_deliver=-1
    C->>N: PUB s133.in（1 条）
    C->>N: fetch #1 → delivery count 1
    C->>N: fetch #2（等待）→ 约 120ms 后 delivery count 2
    C->>N: fetch #3（等待）→ 约 250ms 后 delivery count 3
    C->>N: fetch #4（等待）→ 约 400ms 后 delivery count 4
    C->>N: fetch #5（等待）→ 约 400ms 后 delivery count 5
    C->>N: ACK #5
    N-->>C: delivered 1/5、floor 1/5、num_ack_pending=0
    C->>N: UPDATE UPD max_deliver=1 + backoff=[1s,2s]
    N-->>C: 400 / 10116
    C->>N: UPDATE UPD backoff=[-1]
    N-->>C: 400 / 10184
    C->>N: UPDATE UPD backoff=[90ms,180ms,270ms]、max_deliver=3
    N-->>C: 成功；CONSUMER.INFO ack_wait=90ms、backoff 新值
    C->>N: UPDATE UPD 无 backoff、max_deliver=3
    N-->>C: 成功；CONSUMER.INFO backoff 缺失、ack_wait=30s
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant H as handle_js_api / js_apply_consumer_update
    participant W as js_service_pull_waiters
    participant D as js_pending_due / js_pending_effective_delay
    C->>H: CREATE PBO（pull、explicit、backoff=[120ms,250ms,400ms]）
    H-->>C: CONSUMER.INFO：ack_wait=120ms、backoff 3 段
    C->>H: PUB s133.in（1 条）
    C->>W: fetch #1 → 立即交付 count 1
    C->>W: fetch #2.. #5（等待）→ 每次调用 js_pending_due
    W->>D: delay=backoff[min(deliveries-1,2)]
    D-->>W: 120ms、250ms、400ms、400ms（末段封顶）
    W-->>C: delivery count 2、3、4、5
    C->>H: ACK #5 → floor 1/5；delivered 1/5
    C->>H: UPDATE UPD max_deliver=1 + backoff=[1s,2s] → 400/10116
    C->>H: UPDATE UPD backoff=[-1] → 10184
    C->>H: UPDATE UPD backoff=[90ms,180ms,270ms] + max_deliver=3 → 成功
    H->>H: 复制 ack_wait=90ms、backoff 新值
    H-->>C: CONSUMER.INFO ack_wait=90ms、backoff 新值、max_deliver=3
    C->>H: UPDATE UPD 无 backoff + max_deliver=3 → 成功
    H->>H: 移除 backoff；复制 ack_wait=30s
    H-->>C: CONSUMER.INFO backoff 缺失、ack_wait=30s
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`pull_backoff_schedule_and_update_validation_match_reference_nats_server`：

- 官方 async-nats 创建 memory stream `S133`（subjects `s133.>`）与 typed pull
  `PBO`：`ack_policy=Explicit`、`backoff=[120ms,250ms,400ms]`、`ack_wait` 未设置。
- `pbo_config`：`ack_policy=explicit`、`ack_wait=120000000`、
  `backoff=[120000000,250000000,400000000]`、`max_deliver=-1`、`max_ack_pending=1000`。
- 发布 1 条消息后连续 fetch 5 次：`delivery_counts=[1,2,3,4,5]`；
  `second_delay_ok`（≥100ms）、`third_delay_ok`（≥230ms）、
  `fourth_delay_ok`（≥380ms）、`fifth_delay_ok`（≥380ms，末段封顶）均为 true。
- ACK 第 5 次交付后 `final_pbo`：delivered_stream_seq=1、
  delivered_consumer_seq=5、ack_floor_stream_seq=1、ack_floor_consumer_seq=5、
  num_pending=0、num_ack_pending=0、num_redelivered=0。
- 更新用例：
  - 创建 `UPD`（backoff=[1s,2s]、max_deliver=2）成功；
  - `upd_short`（max_deliver=1 + 两段 backoff）→ 10116；
  - `upd_long`（max_deliver=2 + 三段 backoff）→ 10116；
  - `upd_negative`（backoff=[-1]）→ 10184；
  - `upd_valid`（backoff=[90ms,180ms,270ms]、max_deliver=3）成功，
    `upd_config_valid` 为 `ack_wait=90000000`、
    `backoff=[90000000,180000000,270000000]`、`max_deliver=3`、
    `max_ack_pending=1000`；
  - `upd_clear`（无 backoff、max_deliver=3）成功，`upd_config_clear` 为
    `ack_wait=30000000000`、`backoff=null`、`max_deliver=3`、
    `max_ack_pending=1000`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52658707998、标签 `v0.496.0` run 52658717693 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅验证 pull consumer（memory、无过滤、explicit）单消息、串行 fetch 的 3 段
  backoff（120/250/400ms）与末段封顶、第 5 次交付后 ACK；未验证并发 pull
  waiter/批量 fetch 与 backoff 的组合、backoff 与 max_deliver 耗尽、delayed
  NAK/WPI 组合、backoff[0]=0、pedantic、更新时存在 pending 的调度变化、
  超过 3 段、file store/重启恢复。
- 更新 backoff 的复制/清除仅验证空闲消费者（无 pending）的配置投影；未验证
  更新 backoff 后既有 pending 使用新/旧延迟的细节。
- 未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、
  删除/reset 定时器、集群/leaf/gateway、API 412、多账户/tier、mirror/source、
  域切换、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
