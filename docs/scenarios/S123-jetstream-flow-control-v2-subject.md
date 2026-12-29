# S123 JetStream flow control v2 subject（`js_ack_fc_v2`）

**范围**：v0.486.0。上游依据：`server/feature_flags.go` 的
`FeatureFlagJsAckFormatV2 = "js_ack_fc_v2"`、`server/consumer.go` 的
`fcPre`/`fcReply`/`jsFlowControlV2`（`$JS.FC.%s.%s.%s.%s.*`）以及
`$JS.ACK.%s.%s.%s.%s.*.*.*.*.*` 的 v2 ACK 主题。

## 上游行为

- `feature_flags.js_ack_fc_v2` 同时控制 ACK 与 FC 回复主题的代次；
  默认 false 使用 v1：`$JS.FC.<stream>.<consumer>.*`。
- flag 开启时 FC reply：
  `$JS.FC.<domain>.<accountHash>.<stream>.<consumer>.<4 位 base62>`；
  domain 为空使用 `_`，accountHash 为
  `getHash(accountName)`（默认 `$G` = `szMpdrwD`）。
- flag 开启时 ACK reply 为 11-token v2：
  `$JS.ACK.<domain>.<accountHash>.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<ts>.<pending>`。
- 客户端在 FC reply 上发送响应（subject 必须匹配当前 fcid）后，
  服务器清空 fcid、扣减 pbytes、翻倍 maxpb 并恢复投递；FC 请求/响应
  与 ACK 的 v2 主题格式必须一致。
- S123 只验证 push flow control 在 v2 flag 下的 FC reply 与 ACK 前缀；
  未改变 flow control 窗口算法（S122）。

| 上游 | nats-rs |
|---|---|
| `js_ack_fc_v2` 控制 FC reply 代次 | `State.js_ack_format_v2` 缓存现状；`js_push_flow_control_subject` 在开启时生成 v2 FC reply，否则 v1 |
| v2 FC reply domain/account | `jetstream_domain`（空用 `_`）+ `js_account_hash("$G")`；4 位 base62 随机 suffix |
| v2 FC 解析 | `js_flow_control` 同时接受 5-token v1 与 7-token v2 FC subject；v2 取 tokens[4]/tokens[5] 为 stream/consumer |
| v2 ACK | 既有 S118 `js_ack`/`ack_reply_subject` 输出 v2 ACK；S123 验证与 FC v2 同一 flag/domain 下组合 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["配置 feature_flags.js_ack_fc_v2=true + jetstream.domain=s123-domain"] --> B["创建 S123 stream，订阅 s123deliver"]
    B --> C["创建 push P1：flow_control=true、idle_heartbeat=250ms"]
    C --> D["发布 4×450,000 字节消息"]
    D --> E["收到 FlowControl Request：reply=$JS.FC.s123-domain.szMpdrwD.S123.P1.<4字符>"]
    E --> F["客户端 PUB 到该 v2 FC reply"]
    F --> G["4 条 delivery 的 ACK reply 为 v2：$JS.ACK.s123-domain.szMpdrwD.S123.P1..."]
    G --> H["ACK floor 4/4，num_pending=0"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["生成 FlowControl Request reply"] --> B{"js_ack_format_v2?"}
    B -- "否" --> C["$JS.FC.<stream>.<consumer>.<4base62>"]
    B -- "是" --> D{"jetstream_domain 为空?"}
    D -- "是" --> E["domain token = _"]
    D -- "否" --> F["domain token = 配置值"]
    E --> G["$JS.FC.<domain>.szMpdrwD.<stream>.<consumer>.<4base62>"]
    F --> G
    H["客户端响应 $JS.FC..."] --> I{"tokens 长度"}
    I -- "5（v1）" --> J["stream=tokens[2]，consumer=tokens[3]"]
    I -- "7（v2）" --> K["domain=tokens[2]，hash=tokens[3]，stream=tokens[4]，consumer=tokens[5]"]
    J --> L["匹配当前 fcid 后扣减/翻倍/恢复"]
    K --> L
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["feature_flags.js_ack_fc_v2=true / jetstream.domain=s123-domain"] --> B["State.js_ack_format_v2 / jetstream_domain"]
    B --> C["ack_reply_subject → v2 ACK"]
    B --> D["js_push_flow_control_subject → v2 FC reply"]
    D --> E["FC request reply=$JS.FC.s123-domain.szMpdrwD.S123.P1.<rand>"]
    E --> F["客户端响应 subject"]
    F --> G["js_flow_control：len7 解析，匹配 fcid"]
    G --> H["窗口状态更新并恢复投递"]
    C --> I["delivery ACK reply=$JS.ACK.s123-domain.szMpdrwD.S123.P1..."]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant F as push flow control v2
    C->>N: REQUEST CONSUMER.CREATE（flow_control=true, idle_heartbeat=250ms）
    N-->>C: consumer_info_response
    C->>N: PUB s123.in ×4（450,000 字节）
    N-->>C: MSG delivery（ACK reply=$JS.ACK.s123-domain.szMpdrwD.S123.P1...）
    F-->>C: MSG s123deliver 100 FlowControl Request<br/>reply=$JS.FC.s123-domain.szMpdrwD.S123.P1.<rand>
    C->>N: PUB $JS.FC.s123-domain.szMpdrwD.S123.P1.<rand>
    N->>F: 匹配 fcid，pbytes-=fcsz、maxpb*=2
    N-->>C: MSG delivery 4 条完成
    C->>N: PUB ACK（v2 reply）×4
    N-->>C: info ACK floor 4/4
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant P as publish_client_message
    participant D as js_push_deliver/js_push_flow_deliver_account
    participant F as js_flow_control
    C->>P: PUB s123.in ×4
    P->>D: push 投递并累计 pbytes
    D->>D: ack_v2=true, domain=s123-domain → 生成 v2 FC reply
    D-->>C: 100 FlowControl Request reply=$JS.FC.s123-domain.szMpdrwD.S123.P1.<rand>
    C->>P: PUB $JS.FC.s123-domain.szMpdrwD.S123.P1.<rand>
    P->>F: js_flow_control
    F->>F: tokens len7 → stream=S123, consumer=P1；匹配 fcid
    F->>F: pbytes-=fcsz、maxpb*=2、清 fcid
    F->>D: js_push_deliver 恢复
    D-->>C: v2 ACK delivery（前缀 $JS.ACK.s123-domain.szMpdrwD.S123.P1）
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`push_flow_control_v2_subject_matches_reference_nats_server`：

- 候选与官方均配置 `feature_flags { js_ack_fc_v2: true }` 与
  `jetstream.domain = "s123-domain"`；
- 官方 async-nats 创建 `S123` stream、订阅 `s123deliver`、创建 push
  `P1`（flow_control=true、idle_heartbeat=250ms、explicit ACK），发布
  4 条 450,000 字节消息；
- 收到 `100 FlowControl Request`：payload 空、has_reply=true、
  reply 前缀 `$JS.FC.s123-domain.szMpdrwD.S123.P1`、4 位 base62 后缀；
- 第一条 delivery 的 ACK reply 为 v2 格式，前 9 token 为
  `$JS ACK s123-domain szMpdrwD S123 P1 1 1 1`；
- 响应 FC reply 后总计交付 4 条，最后一条 450,000 字节、stream seq=4；
  ACK floor 4/4、num_pending=0、num_ack_pending=0；
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52601893548、标签 `v0.486.0` run 52601905169 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅验证 `js_ack_fc_v2=true` 且 domain 非空、账户 `$G` 下的 FC v2 reply
  与 v2 ACK 组合；未覆盖 domain 为空（`_`）时的 v2 FC/ACK、其他账户哈希。
- 仅 push flow_control=true + ack_policy=explicit、单窗口单 FC 请求；
  未覆盖 ack_policy=flow_control（FC v2 响应 ACK/EOS）、批量预选多消息
  精确窗口截断、多 FC 并发/窗口 ramp 到 32MB。
- 未覆盖 v1/v2 混合客户端、动态 feature flag 重载、missed heartbeat/
  重连、pause/priority/rate limit、多消费者、删除/reset 定时器。
- 未覆盖 file store、集群/leaf/gateway、API 412、多账户/tier、
  mirror/source、域切换、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
