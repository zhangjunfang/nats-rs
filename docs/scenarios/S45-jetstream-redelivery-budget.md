# S45 JetStream durable pull：等待请求的 redelivery 与 `max_bytes` 精确预算

**范围与依据**：S309–S325，官方 `async-nats 0.53.0` 对官方 `nats-server v2.15.4`
Windows exe 与本仓库候选 exe 的参考差分。Memory WorkQueue `JOBS`，默认 policy，
durable pull consumer `W1`。S309/S310 由 `ack_wait` 到期触发；S311 是到期后恰好耗尽；
S312/S313 是显式立即 `-NAK`；S314 是重投后仍未满足 batch；S315/S316 是 JSON
`delay` 300ms；S317 是 JSON `delay=0` 立即重投；S318/S319 是首交后约300ms
发送一次 `+WPI` 续期，随后分别验证余预算恰耗尽与超预算；S320/S321 是带／不带
`max_bytes` 的 pull 请求在 `expires=300ms` 到期时发 408 与 pending headers；
S322–S325 对首交 pending 发送显式 `+TERM`，验证移除 pending／推进 floor 后未满
waiter 保留余额继续等待，随后新消息分别超出余额、在余额内完成、恰好耗尽余额完成。
本文描述已被这些差分证明的当前子集，
不是完整 JetStream 规范或全量生产实现声明。

## 1. 业务流程图

```mermaid
flowchart LR
    A["两个已入队 pull waiter<br/>均需 batch 条且各有字节预算"] --> B["服务器发布 jobs.one / jobs.two<br/>每条首次交付计费"]
    B --> C{"本轮 budget 是否可容纳该消息?"}
    C -- "否" --> X["409 Message Size Exceeds MaxBytes<br/>带 pending 计数并移除该 waiter"]
    C -- "是" --> D["交付原 subject/payload + 新 ACK reply<br/>扣费、remaining-1"]
    D --> E{"remaining=0 或 budget=0?"}
    E -- "是" --> F["该 waiter 正常完成并移除<br/>不额外发送终止状态"]
    E -- "否" --> G["保留剩余预算与 remaining<br/>继续等待"]
    G --> H{"消费者业务决定"}
    H -- "暂不 ACK，等待超时" --> I["ack_wait 到期标记可重投"]
    H -- "处理中 +WPI" --> WPI["刷新 pending 交付期限<br/>原到期点不再重投；从刷新起重新计时"] --> G
    H -- "显式 -NAK" --> J{"delay"}
    J -- "缺省或0" --> I
    J -- ">0" --> K["delay 到期前不可重投<br/>到期后标记可重投"]
    H -- "不再投递 +TERM" --> TERM["删除 pending并推进ack_floor<br/>waiter仍保留剩余预算与remaining"]
    TERM --> NEW{"后续新消息成本 vs 剩余预算"}
    NEW -- "成本 ≤ 余额" --> N2["新消息交付；扣费并减少remaining"]
    N2 --> E
    NEW -- "成本 > 余额" --> X
    I --> L["下一次服务轮次优先取原未ACK消息<br/>不推进 stream delivered 序号"]
    L --> M{"重投消息能否放入剩余预算?"}
    M -- "是" --> N["带新 ACK reply 再次交付<br/>再扣费、remaining-1"]
    N --> E
    M -- "否" --> X
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    P["+ACK 回复收到控制载荷"] --> Q{"前缀/内容"}
    Q -- "-NAK；可选 JSON delay 纳秒" --> R["pending.redeliver_at = now + max(0,delay)<br/>不删除 pending，不推进 ack_floor"]
    R --> S{"delay == 0?"}
    S -- "是" --> T["立即标记可重投"]
    S -- "否" --> U["等待定时器/服务轮次到达到期时刻"]
    Q -- "空 / +ACK / +OK" --> V["删除 pending；重算存储序列 ack_floor<br/>后续等待请求可继续被服务"]
    Q -- "+TERM" --> V
    Q -- "+WPI" --> WPI["pending.delivered_at=now；清除redeliver_at<br/>刷新后ack_wait到期才可重投"]
    Q -- "其他（本族未验证）" --> W["不在本族断言范围"]
    T --> W1["服务 pull waiter"]
    U --> W1
    WPI --> W1
    EXP["请求达到expires"] --> ST408["408 Request Timeout；移除等待请求<br/>Nats-Pending-Messages=remaining<br/>Nats-Pending-Bytes=预算余量（未设max_bytes时显式0）"]
    W1 --> Y{"队首 waiter 是否满足 batch/字节预算?"}
    Y -- "否，非阻塞阈值原因" --> Z["本轮停止；随后请求不能越队"]
    Y -- "是" --> AA["选择到期重投候选（优先于新消息）<br/>bounded by waiter remaining batch 与实际余量"]
    AA --> AB["按候选完整计费大小计算<br/>subject+ACK reply+headers+payload"]
    AB --> AC{"大小 > waiter 剩余字节?"}
    AC -- "是" --> AD["409 状态；Nats-Pending-Messages=remaining<br/>Nats-Pending-Bytes=剩余预算；移除 waiter"]
    AC -- "否" --> AE["扣减 waiter.remaining_bytes 与 remaining<br/>+1 delivered.consumer_seq；pending.deliveries+1"]
    AE --> AF{"remaining==0?"}
    AF -- "是" --> AG["正常完成，无额外状态帧"]
    AF -- "否" --> AH["若还有未完成 waiter 则轮转保留<br/>否则继续等待；num_waiting 反映保留请求"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph REF["参考 nats-server v2.15.4（官方 Windows 进程）"]
      RS["JOBS messages<br/>seq, subject,payload,headers"] --> RP["per-waiter budget<br/>remaining, remaining_bytes"]
      RP --> RC["full delivery size<br/>= subject + generated ACK reply + headers + payload"]
      RC --> RD["deliver / consume bytes"]
      RD --> RM["ConsumerInfo<br/>delivered stream/consumer,<br/>ack_floor, ack_pending, redelivered,<br/>pending, waiting"]
    end
    subgraph CAND["候选 nats-rs（独立原生进程）"]
      CS["JOBS messages<br/>相同字段语义"] --> CP["JsPullWaiter<br/>remaining, remaining_bytes"]
      CP --> CC["js_consumer_next 计费<br/>含新 ACK reply 长度"]
      CC --> CD["扣费并更新 pending/deliveries"]
      CD --> CM["同形 ConsumerInfo 监控字段"]
    end
    IN["官方 async-nats 0.53.0<br/>raw JSON NEXT 请求 / -NAK 控制帧"] --> REF
    IN --> CAND
    RM --> EQ["规范化快照相等<br/>随机 inbox subject 归一化"]
    CM --> EQ
    EQ --> EV["S309–S325 各 1 normalized event PASS"]
```

数据不变量：原交付与 redelivery 共用同一 stream `seq` 与 pending 项；重投增加
`delivered.consumer_seq` 与 `pending.deliveries`，不把 `delivered.stream_seq` 推进为新序号。
`num_redelivered` 是已经重投的 pending 条数。S310/S313/S316 中超预算状态发出后，原消息仍
`ackpending`，但不再有待交付 stream 消息，因此两边 `num_pending=0`。S318/S319 的 `+WPI`
刷新原交付期限，观察至原到期点之后仍无 redelivery；刷新到期后重投仍按原预算计费。
S320/S321 是另一条数据出口：等待请求到期，输出 `408 Request Timeout`、remaining条数与
预算余量（字节预算未设时显式 `0`）并移除等待请求；原消息继续 pending ACK。
S322–S325 中 `+TERM` 删除原 pending 并推进 floor，但不删除仍未满足 batch 的 waiter：
其剩余预算保留给后续新消息；新消息成本高于余额则409并移除，低于或恰好等于余额则
交付、扣费、满足 remaining 后正常完成（S324/S325）。

## 4. nats-server v2.15.4 时序图

```mermaid
sequenceDiagram
    participant C as 官方 async-nats 测试客户端
    participant R as nats-server v2.15.4（参考）
    C->>R: NEXT JOBS.W1 inbox1 batch B max_bytes M
    C->>R: NEXT JOBS.W1 inbox2 batch B max_bytes M
    C->>R: PUB jobs.one / jobs.two
    R-->>C: one(seq1) → first；two(seq2) → second；各带 ACK reply
    alt ACK 等待超时 S309/S310/S311
      C->>R: 不 ACK，等待 ack_wait
      R-->>C: 到期后各原消息可重投
    else 立即显式 NAK S312/S313/S314
      C->>R: 对两首交 reply PUB -NAK
      R-->>C: 立即重投原 one/two（新 ACK reply）
    else JSON delay=300ms S315/S316
      C->>R: 对两首交 reply PUB -NAK {"delay":300000000}
      Note over R: 前200ms窗口不重投；到期再重投
      R-->>C: 到期后原 one/two（新 ACK reply）
      C->>R: flush 后读取 extras，核对未提前
    else JSON delay=0 S317
      C->>R: 对两首交 reply PUB -NAK {"delay":0}
      R-->>C: 立即重投原 one/two（新 ACK reply）
    else 一次 +WPI 续期 S318/S319
      C->>R: 首交约300ms后向两reply PUB +WPI 并flush
      Note over R: ack_wait=500ms；观察后续300ms覆盖原到期点，不提前重投
      R-->>C: 刷新后到期才重投原 one/two（新 ACK reply）
    else 请求 expires=300ms S320/S321
      C->>R: 不强求 ACK；观察请求inbox到期响应
      R-->>C: 408 Request Timeout；pending messages1；pending bytes54或显式0；移除等待请求
    else 显式 +TERM S322/S323/S324/S325
      C->>R: 首交后向两reply PUB +TERM 并flush
      R-->>C: 移除原pending，floor2/2，ackpending0；未满waiter保留余额继续等待
      C->>R: 发布新jobs.three/four
      alt 新消息成本超余额 S323
        R-->>C: 409 Message Size Exceeds MaxBytes pending messages1 bytes54；移除waiters
      else 新消息成本≤余额 S324/S325
        R-->>C: 各正常交付一条带新ACK reply；remaining1满足后完成（S325余额恰尽）
      end
    end
    alt 重投可放入余预算 S311/S315/S317/S318 及 S309 宽余量
      R-->>C: 正常完成；无额外状态帧；delivered stream2/consumer4
    else 重投超出余预算 S310/S313/S316/S319
      R-->>C: 409 Message Size Exceeds MaxBytes，pending headers，移除请求
    else batch3 重投后仍缺1条 S314
      R-->>C: 保持等待，num_waiting=2，redelivered=2
    end
    C->>R: GET ConsumerInfo W1
    R-->>C: 规范化状态与事件
    Note over C,R: 比较前已规范化随机 inbox subject；每个S309–S325各记1 normalized event PASS
```

## 5. nats-rs v0.392.0 时序图

```mermaid
sequenceDiagram
    participant C as 官方 async-nats 测试客户端
    participant K as nats-rs（候选）
    C->>K: NEXT JOBS.W1 inbox1 batch B max_bytes M
    C->>K: NEXT JOBS.W1 inbox2 batch B max_bytes M
    K->>K: js_consumer_next 登记两个 JsPullWaiter（remaining/remaining_bytes）
    C->>K: PUB jobs.one / jobs.two
    K->>K: js_service_pull_waiters 逐条轮转、按交付大小扣减预算并保留 waiter
    K-->>C: one(seq1) → first；two(seq2) → second；各带 ACK reply
    alt ACK 等待超时 S309/S310/S311
      C->>K: 不 ACK，等待 ack_wait
      K->>K: js_push_redeliver_due 到期产生 redelivery
      K-->>C: 到期后各原消息可重投
    else 立即显式 NAK S312/S313/S314
      C->>K: 对两首交 reply PUB -NAK
      K->>K: js_ack 移除 pending；service 立即重投
      K-->>C: 立即重投原 one/two（新 ACK reply）
    else JSON delay=300ms S315/S316
      C->>K: 对两首交 reply PUB -NAK {"delay":300000000}
      K->>K: 按 Go duration 解析设置 redeliver_at；等待期内不交付
      K-->>C: 到期后原 one/two（新 ACK reply）
    else JSON delay=0 S317
      C->>K: 对两首交 reply PUB -NAK {"delay":0}
      K-->>C: 立即重投原 one/two（新 ACK reply）
    else 一次 +WPI 续期 S318/S319
      C->>K: 首交约300ms后向两reply PUB +WPI 并flush
      K->>K: 重设 delivery deadline，等待期内不提前重投
      K-->>C: 刷新后到期才重投原 one/two（新 ACK reply）
    else 请求 expires=300ms S320/S321
      C->>K: 不发 ACK；js_expire_pull_waiters 到期检查
      K-->>C: 408 Request Timeout；pending messages1；pending bytes54或显式0；移除等待请求
    else 显式 +TERM S322/S323/S324/S325
      C->>K: 首交后向两reply PUB +TERM 并flush
      K->>K: js_ack_inner 移除原pending/推进floor；保留未满waiter预算
      K-->>C: ackpending0；waiter继续等待
      C->>K: 发布新jobs.three/four
      alt 新消息成本超余额 S323
        K-->>C: 409 Message Size Exceeds MaxBytes pending messages1 bytes54；移除waiters
      else 新消息成本≤余额 S324/S325
        K-->>C: 各正常交付一条带新ACK reply；remaining1满足后完成（S325余额恰尽）
      end
    end
    alt 重投可放入余预算 S311/S315/S317/S318 及 S309 宽余量
      K-->>C: 正常完成；无额外状态帧；delivered stream2/consumer4
    else 重投超出余预算 S310/S313/S316/S319
      K-->>C: 409 Message Size Exceeds MaxBytes，pending headers，移除请求
    else batch3 重投后仍缺1条 S314
      K-->>C: 保持等待，num_waiting=2，redelivered=2
    end
    C->>K: GET ConsumerInfo W1
    K-->>C: 规范化状态与事件
    Note over C,K: 与参考同场景逐事件比较；S309–S325 每个各有1 normalized event PASS
```
### 已覆盖的判定表

| 测试 | 触发 | batch / max_bytes | 结果 |
|---|---|---|---|
| S309 | ack_wait 500ms | 2 / 1000 | 各重投原 one/two，余量足，正常完成；redelivered2 |
| S310 | ack_wait 500ms | 2 / 60 | 首交后各余6，重投超限；409 pending1 bytes6，移除等待 |
| S311 | ack_wait 500ms | 2 / 108 | 首交54余54，重投54恰尽；正常完成（107 双方409） |
| S312 | 立即显式 -NAK | 2 / 108 | 同恰尽，不需等待；正常完成 |
| S313 | 立即显式 -NAK | 2 / 60 | 同超余6；409 pending1 bytes6，移除等待 |
| S314 | 立即显式 -NAK | 3 / 1000 | 原交+重投共2/3仍不满足；pending0 waiting2 redelivered2 |
| S315 | -NAK delay300ms | 2 / 108 | 前200ms不提前；到期重投恰尽；正常完成 |
| S316 | -NAK delay300ms | 2 / 60 | 前200ms不提前；到期超余6；409 pending1 bytes6 |
| S317 | -NAK delay0 | 2 / 108 | 明确立即重投恰尽；正常完成 |
| S318 | 首交后一次 +WPI，ack_wait500ms | 2 / 108 | 原期限后观察仍无重投；刷新后到期重投恰尽；正常完成 |
| S319 | 首交后一次 +WPI，ack_wait500ms | 2 / 60 | 原期限后观察仍无重投；刷新后到期超余6；409 pending1 bytes6 |
| S320 | 请求 expires300ms | 2 / 108 | 到期408 Request Timeout；pending messages1 bytes54；移除等待 |
| S321 | 请求 expires300ms，无 max_bytes | 2 / 未设 | 到期408；pending messages1 **bytes0显式**；移除等待 |
| S322 | 显式 +TERM | 2 / 108 | pending移除、floor2/2、ackpending0；无redelivery；waiter仍各1/2，保留余额54，waiting2 |
| S323 | +TERM后新消息 | 2 / 108 | 首交后余54；新消息成本58超余量；409 pending1 bytes54；移除；新消息未交付 |
| S324 | +TERM后新消息 | 2 / 200 | 首交后余146；新消息成本58≤146；各交付一条，remaining归零，正常完成；delivered stream4/consumer4、ackpending2、num_pending0 |
| S325 | +TERM后新消息 | 2 / 112 | 首交后余58；新消息成本58恰好耗尽余额并满足remaining1；正常完成无额外状态 |

### 限制

上述图仅描述 S309–S325 的实际差分覆盖。未证明所有 redelivery 与新消息混合顺序、
多 waiter 不同预算、ACK/INPROGRESS、TERM reason、多次+WPI或与NAK delay混合、
负/超大/Go duration delay、请求过期后再次pull、push consumer、
真实持久盘崩溃恢复、其他 priority policy、路由/集群或通用性能。不得据此宣称全量 1:1 或 1.0。
