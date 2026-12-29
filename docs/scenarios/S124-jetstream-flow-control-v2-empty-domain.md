# S124 JetStream flow control v2 空 domain 与错误 fcid 响应

**范围**：v0.487.0。本轮不新增生产代码，补齐 S123 的边界：v2 flag 下
未配置 domain 时的 `_` token、v2 ACK 空 domain 前缀，以及错误 fcid
的 FC 响应被忽略、投递保持停滞、正确 fcid 响应才恢复。上游依据：
`server/consumer.go` 的 `domain = getOpts().JetStreamDomain; if empty { domain = "_" }`、
`fcReply`、`processFlowControl` 中的 `if subj != o.fcid { return }`。

## 上游行为

- `js_ack_fc_v2=true` 且 `jetstream.domain` 为空时：
  - FC reply 为 `$JS.FC._.<accountHash>.<stream>.<consumer>.<4 位 base62>`；
  - ACK reply 为 `$JS.ACK._.<accountHash>.<stream>.<consumer>...`；
  - 默认账户 `$G` 的 accountHash 为 `szMpdrwD`。
- `processFlowControl` 只处理 subject 等于当前 `o.fcid` 的响应；其他
  `$JS.FC.*` 响应被忽略，不会扣减 pbytes、不会翻倍窗口、不会恢复投递。
- 正确响应到达后，`maxpb` 翻倍、`pbytes -= fcsz`、清空 fcid 并唤醒交付；
  停滞消息继续交付，ACK floor 更新。
- S124 只验证 FC v2 空 domain 与错误 fcid 行为；不改 S122/S123 的窗口
  算法和 v2 主题生成。

| 上游 | nats-rs |
|---|---|
| 空 domain 的 v2 FC/ACK token | `js_push_flow_control_subject` 使用 `_`；`ack_reply_subject` 使用 `_`；账户哈希 `szMpdrwD` |
| 错误 fcid 响应忽略 | `js_flow_control` 解析 subject 后仅当 `flow_fc_id.as_deref() == Some(subject)` 才更新窗口/恢复 |
| 正确响应恢复 | 清空 fcid、扣减 fcsz、maxpb 翻倍；`js_push_deliver` 交付剩余消息 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["配置 js_ack_fc_v2=true、domain 为空"] --> B["P1：flow_control=true、idle_heartbeat=250ms、explicit ACK"]
    B --> C["发布 6×450,000 字节消息"]
    C --> D["FC 请求 reply=$JS.FC._.szMpdrwD.S124.P1.<4字符>"]
    D --> E["交付 5 条后 pbytes 超 2MB 窗口，停滞"]
    E --> F["发送错误 fcid 响应 → 400ms 内无第 6 条交付"]
    F --> G["发送正确 fcid 响应 → 第 6 条交付"]
    G --> H["ACK floor 6/6、num_pending=0"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["v2 FC reply 生成"] --> B{"domain 为空?"}
    B -- "是" --> C["domain token = _"]
    B -- "否" --> D["domain token = 配置值"]
    C --> E["$JS.FC._.szMpdrwD.S124.P1.<4base62>"]
    D --> F["$JS.FC.<domain>.szMpdrwD.S124.P1.<4base62>"]
    G["收到 $JS.FC... 响应"] --> H{"tokens 长度"}
    H -- "5（v1）" --> I["取 stream/consumer"]
    H -- "7（v2）" --> J["取 tokens[4]/tokens[5]"]
    I --> K{"subject == 当前 fcid?"}
    J --> K
    K -- "否（错误 fcid）" --> L["忽略；pbytes/maxpb/fcid 不变；投递继续停滞"]
    K -- "是" --> M["pbytes-=fcsz；maxpb*=2；清 fcid；恢复投递"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["js_ack_fc_v2=true / domain 空"] --> B["State.jetstream_domain=\"\""]
    B --> C["js_push_flow_control_subject → $JS.FC._.szMpdrwD.S124.P1.<rand>"]
    B --> D["ack_reply_subject → $JS.ACK._.szMpdrwD.S124.P1..."]
    C --> E["FlowControl Request reply"]
    E --> F["错误 fcid：$JS.FC._.szMpdrwD.S124.P1.0000"]
    F --> G["js_flow_control：subject != flow_fc_id → return"]
    E --> H["正确 fcid：FlowControl Request 的 reply 原值"]
    H --> I["js_flow_control：匹配 → pbytes-=fcsz、maxpb*=2、清 fcid"]
    I --> J["js_push_deliver 交付第 6 条"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant F as flow control v2
    C->>N: CONSUMER.CREATE（flow_control=true, heartbeat=250ms）
    C->>N: PUB s124.in ×6（450,000 字节）
    N-->>C: MSG delivery 1..5（ACK reply=$JS.ACK._.szMpdrwD.S124.P1...）
    F-->>C: MSG s124deliver 100 FlowControl Request<br/>reply=$JS.FC._.szMpdrwD.S124.P1.<actual>
    C->>N: PUB $JS.FC._.szMpdrwD.S124.P1.<wrong>
    F->>F: subj != fcid → 忽略
    Note over C,F: 400ms 内无第 6 条 delivery
    C->>N: PUB $JS.FC._.szMpdrwD.S124.P1.<actual>
    F->>F: 匹配 fcid → pbytes-=fcsz、maxpb*=2、恢复
    N-->>C: MSG delivery 6（payload 450,000，seq6）
    C->>N: PUB ACK ×6
    N-->>C: ACK floor 6/6
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant P as publish_client_message
    participant D as js_push_flow_deliver_account/js_push_deliver
    participant F as js_flow_control
    C->>P: PUB s124.in ×6
    P->>D: 累计 pbytes；交付 5 条后 stalled
    D-->>C: 100 FlowControl Request reply=$JS.FC._.szMpdrwD.S124.P1.<actual>
    C->>P: PUB $JS.FC._.szMpdrwD.S124.P1.<wrong>
    P->>F: js_flow_control
    F->>F: subject != flow_fc_id → return
    Note over D,C: 400ms 无第 6 条 delivery
    C->>P: PUB $JS.FC._.szMpdrwD.S124.P1.<actual>
    P->>F: js_flow_control
    F->>F: 匹配 fcid；pbytes-=fcsz；maxpb*=2；清 fcid
    F->>D: js_push_deliver
    D-->>C: delivery 6（payload 450,000，seq6）
    C->>P: PUB ACK ×6
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`push_flow_control_v2_empty_domain_and_wrong_fcid_match_reference_nats_server`：

- 候选与官方均配置 `feature_flags { js_ack_fc_v2: true }`，不配置
  `jetstream.domain`；
- 官方 async-nats 创建 `S124` stream、订阅 `s124deliver`、创建 push
  `P1`（flow_control=true、idle_heartbeat=250ms、explicit ACK），发布
  6 条 450,000 字节消息；
- `100 FlowControl Request`：payload 空、has_reply=true、reply 前缀
  `$JS.FC._.szMpdrwD.S124.P1`、4 位 base62 后缀；
- 第一条 delivery 的 ACK 为 v2，前缀
  `$JS ACK _ szMpdrwD S124 P1 1 1 1`；
- 交付 5 条后停滞；发送错误 fcid 响应（同前缀、不同 4 位后缀）后
  400ms 内 deliveries 仍为 5；
- 发送正确 FC reply 后第 6 条交付（450,000 字节、seq6）；ACK 后
  ACK floor 6/6、num_pending=0、num_ack_pending=0；
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52608182832、标签 `v0.487.0` run 52608192716 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 生产代码不改；仅补 S123 的空 domain `_` 与错误 fcid 响应边界。
- 仅验证 `js_ack_fc_v2=true`、空 domain、账户 `$G`；未覆盖其他账户哈希、
  v1 客户端收到 v2 FC 主题、domain 切换/动态重载。
- 仅 push flow_control=true + ack_policy=explicit、单窗口单 FC 请求；未覆盖
  ack_policy=flow_control（FC 响应 ACK/EOS、心跳范围校验）、批量预选多消息
  精确窗口截断、多 FC 并发/window ramp 到 32MB。
- 未覆盖 missed heartbeat/重连、pause/priority/rate limit、多消费者、
  删除/reset 定时器、file store、集群/leaf/gateway、API 412、多账户/tier、
  mirror/source、域切换、动态重载、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
