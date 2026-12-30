# S130 JetStream ack_policy=flow_control 窗口半满触发 FC 与响应头 AckAll

**范围**：v0.493.0。生产代码沿用 v0.492.0；补齐 `ack_policy=flow_control` 下由
窗口半满路径触发的 FC 与响应头 AckAll 的组合验证。上游依据：
`server/consumer.go` 的 `needFlowControl(sz)`：`fcid` 为空且 `pbytes > maxpb/2`
时发送 `100 FlowControl Request`（`fcsz=pbytes`、`fcid=fcReply`）；`fcid` 已存在
且 `pbytes - fcsz >= maxpb` 时 `fcsz += sz`；`processFlowControl` 在响应时
`maxpb=min(maxpb*2, pblimit)`、`pbytes-=fcsz`、清空 `fcid/fcsz`，并对
`AckFlowControl` 消费者按响应头执行 AckAll；交付循环在 `pbytes > maxpb` 时停滞。
初始 `maxpb=2MB`、`pblimit=32MB`。

## 上游行为

- 发布 6 条 450,000 字节消息；消费者 `ack_policy=flow_control`、
  `idle_heartbeat=1s`、`max_ack_pending=10`（不触发 pending 上限与 EOS 定时器）。
- 每条消息计费约为 `deliver_subject + ACK reply + payload ≈ 450,0xx` 字节；
  交付 1、2、3 后 `pbytes > 1MB`（2MB 窗口的一半）→ 在交付 3 条后发送 FC 请求。
- 客户端回 FC：`Nats-Last-Consumer=3`、`Nats-Last-Stream=3`：
  - `maxpb` 翻倍到 4MB、`pbytes -= fcsz`、`fcid` 清空；
  - AckFlowControl 头 → AckAll `(3,3)`：`ack_floor=3/3`、pending 清空；
  - 继续交付 4、5、6（新窗口半满阈值为 2MB，剩余累计约 1.35MB，不再触发窗口 FC）。
- 交付 6 后 pending=3（<10）；最后交付后 1s 的心跳触发 FC（`pending>0`、
  `fcid` 空）；客户端回 `6/6` → AckAll `(6,6)`，floor=6/6、pending 清空。
- 两个 FC 请求出现在已交付 3 条与 6 条之后；响应后 floor 依次 3、6。

| 上游 | nats-rs |
|---|---|
| 初始 `maxpb=2MB`、`pblimit=32MB` | `JsConsumer.flow_window_bytes=32MB/16`、`flow_limit_bytes=32MB`（S122） |
| `fcid` 空且 `pbytes > maxpb/2` 发送 FC | `js_push_flow_deliver_account` 每交付累计 `flow_pending_bytes`；过半窗口生成 FC subject、设置 `flow_fc_id`/`flow_fc_bytes`（S122） |
| 响应后 `maxpb` 翻倍、`pbytes-=fcsz`、清 `fcid/fcsz` | `js_flow_control` 在 fcid 匹配时 `flow_window_bytes*=2`（上限 `flow_limit_bytes`）、`flow_pending_bytes-=flow_fc_bytes`、清空字段（S122–S124） |
| AckFlowControl 响应头 AckAll | `js_flow_control_ack_all` 以 `Nats-Last-Consumer`/`Nats-Last-Stream` 推进 floor、删除 pending（S126） |
| 心跳触发尾批 FC | `js_push_heartbeats` 心跳后对 pending>0、fcid 空的 AckFlowControl 消费者发送 FC（S126） |
| `pbytes > maxpb` 停滞与 `fcsz` 扩展 | 现有窗口停滞与 fcid 存在时 `flow_fc_bytes += message_size`（本场景未触及 fcid 存在时的 `pbytes-fcsz>=maxpb` 扩展，见边界） |

## 1. 业务流程图

```mermaid
flowchart LR
    A["WINFC：ack_policy=flow_control、heartbeat=1s、max_ack_pending=10、窗口 2MB"] --> B["发布 6×450,000 字节消息"]
    B --> C["交付 1、2、3；pbytes≈1.35MB > 1MB 窗口半满 → FC 请求"]
    C --> D["客户端 FC 响应头 3/3 → AckAll floor 3/3；maxpb→4MB、pbytes-=fcsz"]
    D --> E["交付 4、5、6；pbytes≈1.35MB < 2MB 半满阈值，不再窗口 FC"]
    E --> F["pending=3 < maxp；最后交付后 1s 心跳 → FC 请求"]
    F --> G["客户端 FC 响应头 6/6 → AckAll floor 6/6；pending 清空"]
    G --> H["delivered 6/6、num_ack_pending=0、num_pending=0"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["每次交付：message_size 计入 flow_pending_bytes"] --> B{"fcid 存在?"}
    B -- "是" --> C{"(pbytes - fcsz) >= maxpb?"}
    C -- "是" --> D["fcsz += message_size"]
    C -- "否" --> E["不扩展"]
    B -- "否" --> F{"pbytes > maxpb/2?"}
    F -- "是" --> G["生成 FC subject：fcid=subject、fcsz=pbytes；发送 FlowControl Request"]
    F -- "否" --> H["本 MESSAGE 不触发 FC"]
    G --> I["收到匹配 fcid 的 FC 响应"]
    I --> J["maxpb=min(maxpb*2, pblimit)；pbytes-=fcsz；fcid/fcsz 清零"]
    J --> K{"ack_policy=flow_control 且 Last-Stream>0?"}
    K -- "是" --> L["js_flow_control_ack_all：floor=(ldseq, lsseq)、删除 pending、回落 delivered"]
    K -- "否" --> M["仅窗口更新"]
    L --> N["js_push_deliver 交付剩余消息；心跳后 pending>0 再发 FC"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["消息大小：deliver_subject + ACK reply + payload（6×450,000）"] --> B["flow_pending_bytes 逐交付累计"]
    B --> C["交付 3 后：pbytes≈1.35MB > 1MB"]
    C --> D["js_push_flow_control_subject → $JS.FC.S130.WINFC.<rand>"]
    D --> E["flow_fc_id=subject；flow_fc_bytes=flow_pending_bytes"]
    E --> F["FlowControl Request（reply=fcid）"]
    F --> G["客户端 PUB reply：headers Last-Consumer=3, Last-Stream=3"]
    G --> H["js_flow_control：窗口翻倍、pbytes-=fcsz、清 fcid"]
    H --> I["js_flow_control_ack_all → floor 3/3、pending 清空"]
    I --> J["交付 4、5、6；pbytes≈1.35MB、pending=3"]
    J --> K["心跳 → FlowControl Request（fcid 新随机值）"]
    K --> L["客户端 PUB reply：headers 6/6 → floor 6/6、pending 清空"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    C->>N: CREATE WINFC（ack_policy=flow_control、heartbeat=1s、max_ack_pending=10）
    C->>N: PUB s130.in ×6（450,000 字节）
    N-->>C: delivery 1、2、3（累计 pbytes > 1MB）
    N-->>C: 100 FlowControl Request（needFlowControl 半满）
    N-->>C: delivery 4、5（pbytes 超 2MB 后停滞等待 FC）
    C->>N: PUB reply，headers 3/3
    N->>N: maxpb=4MB；pbytes-=fcsz；AckAll(3,3) → floor 3/3
    N-->>C: delivery 6
    Note over N: pending=3 < maxp，最后交付后 1s 心跳
    N-->>C: 100 Idle Heartbeat + 100 FlowControl Request
    C->>N: PUB reply，headers 6/6
    N->>N: AckAll(6,6) → floor 6/6、pending 清空
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant D as js_push_deliver / js_push_flow_deliver_account
    participant F as js_flow_control / js_flow_control_ack_all
    participant H as js_push_heartbeats
    C->>D: PUB s130.in ×6（450,000 字节）
    D-->>C: delivery 1、2、3
    D->>D: flow_pending_bytes≈1.35MB > flow_window_bytes/2 → 生成 FC subject；fcid/fcsz 设置
    D-->>C: 100 FlowControl Request
    D-->>C: delivery 4、5、6（批次交付）
    C->>F: PUB $JS.FC...，headers 3/3
    F->>F: 窗口 4MB；pbytes-=fcsz；清 fcid/fcsz
    F->>F: js_flow_control_ack_all → floor 3/3；pending 删除 1..3
    F->>D: js_push_deliver（无剩余新消息）
    H->>C: 100 Idle Heartbeat
    H->>D: pending=3>0 且 fcid 空 → 发送 FC 并设置 fcid/fcsz
    D-->>C: 100 FlowControl Request
    C->>F: PUB $JS.FC...，headers 6/6
    F->>F: 窗口 8MB（cap 32MB）；pbytes-=fcsz；floor 6/6；pending 清空
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`ack_flow_control_window_trigger_and_headers_match_reference_nats_server`：

- 官方 async-nats 创建 stream `S130`（memory）与 push 消费者 `WINFC`：
  `ack_policy=FlowControl`、`flow_control=true`、`idle_heartbeat=1s`、
  `max_ack_pending=10`、`deliver_subject=s130deliver`；发布 6 条 450,000 字节消息。
- 客户端对每个 FC 请求以已交付的 `Last-Consumer`/`Last-Stream` 头回复；
  记录 FC 出现时的交付计数与响应后的 floor。
- 事件结果：`deliveries=[1,2,3,4,5,6]`；`last_payload_len=450000`；
  `fc_after_deliveries=[3,6]`；`floor_after_response=[3,6]`；最终
  CONSUMER.INFO 为 delivered 6/6、ack_floor 6/6、num_pending=0、
  num_ack_pending=0、num_redelivered=0。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52643095865、标签 `v0.493.0` run 52643104384 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅验证 2MB 初始窗口、窗口半满触发一次 FC、AckAll 响应清除 pending、窗口翻倍到
  4MB 后继续交付、心跳触发尾批 FC；未验证 fcid 存在期间
  `(pbytes-fcsz) >= maxpb` 的 `fcsz` 扩展路径、多次 FC 持续 ramp 到 32MB、
  批量预选多消息的精确窗口截断、交付顺序与停滞点的精确时序。
- 未覆盖 dsubj/ack reply 长度变化导致不同触发消息索引、最大消息大小、headers_only、
  rate limit/sample、file store、集群。
- 未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、
  删除/reset 定时器、集群/leaf/gateway、API 412、多账户/tier、mirror/source、
  域切换、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
