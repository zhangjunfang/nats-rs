# S114 JetStream `CONSUMER.PAUSE` 请求、配置与 ConsumerInfo 投影

**范围**：v0.477.0。上游依据：`server/jetstream_api.go` 的
`jsConsumerPauseRequest`、`JSApiConsumerPauseRequest`/`Response`，以及
`server/consumer.go` 的 `initialInfo` paused 字段与 `updatePauseState`。

> **后续状态**：v0.478.0 的 S115 已补齐暂停期间 push/pull 交付抑制与到期唤醒；
> 本页第 7 节中"未实现交付抑制"是 v0.477.0 当时的历史边界，当前行为见
> [S115-jetstream-consumer-pause-delivery.md](S115-jetstream-consumer-pause-delivery.md)。

## 上游行为

- 仅在 `isJSONObjectOrArray(msg)` 时解析请求；空体、纯文本、`null` 等
  不是对象/数组，按 `pause_until` 零值处理（即恢复）。
- `JSApiConsumerPauseRequest.PauseUntil time.Time`：
  - strict 未知字段、JSON 数组、截断、字段类型错误返回 400/10025；
  - `pause_until` 缺省/null → 零值；
  - 请求 body 为空/非 JSON 不解析，等价零值。
- 解析先于 stream/consumer lookup；错误响应类型
  `consumer_pause_response`，且结构体固定输出 `paused:false` 与零值
  `pause_until:"0001-01-01T00:00:00Z"`。
- 查找 stream/consumer：
  - 缺失 stream → 404/10059 `stream not found`；
  - 缺失 consumer → 404/10014 `consumer not found`。
- 更新 consumer config 的 `pause_until`：
  - `pause_until` 为零值 → 清除（nil）；
  - 非零（含过去时间）→ 保存规范 UTC 时间；
  - 更新响应 `pause_until` 始终返回（零值也返回零时间字符串）；
  - `paused = now.Before(pauseUntil)`；只有 paused 为真时才带
    `pause_remaining`（纳秒 duration，omitempty）。
- ConsumerInfo：
  - `config.pause_until` 保存/清除后的值；
  - 当 `now < pause_until` 时顶层 `paused:true` 与
    `pause_remaining`（duration 纳秒）；否则两者省略（omitempty）。
- 上游交付循环在 paused 且未到期时停止发送（push/pull），到期后恢复并
  signal waiter；S114（v0.477.0）只实现 API、配置更新与 Info 投影，当时未实现候选
  交付抑制/定时恢复；该缺口已由 v0.478.0 S115 补齐。

| 上游 | nats-rs |
|---|---|
| `isJSONObjectOrArray` 才解析 | `js_parse_consumer_pause_request` 先检查 |
| strict 未知字段/数组/截断/类型错误 | 复用 JSON 语法 detail 与 Go 类型文案；pause_until 类型错误 `JSApiConsumerPauseRequest.pause_until of type time.Time` |
| 空体/非 JSON → 零值恢复 | parser 返回 None，handler 清除 config |
| 解析先于 lookup | handler 先解析，再按 stream/consumer 查找 |
| 错误含 paused/零 pause_until | `js_consumer_pause_error` 固定输出类型/error/paused false/零时间 |
| 非零保存 UTC、零值清除 | `js_time_utc_string` 规范化后 insert/remove config.pause_until |
| paused/remaining | `now < deadline` 时响应带 pause_remaining；仅 paused 才 include |
| ConsumerInfo paused/pause_remaining | `js_consumer_json` 基于 config.pause_until 投影 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["S114 memory stream + durable pull C1"] --> B["PAUSE 2099 → paused true，pause_until 2099，remaining"]
    B --> C["CONSUMER.INFO → config.pause_until 2099，paused true + remaining"]
    C --> D["PAUSE 2000 → paused false，config 保留过去时间，remaining 省略"]
    D --> E["PAUSE 2099 后空体/{} /零时间/非 JSON → 清除 config，paused false"]
    E --> F["再次 paused 后发送 unknown/类型/数组/截断 → 10025，状态不变"]
    F --> G["非 JSON 恢复 → config 清除，Info 无 paused"]
    G --> H["缺失 stream/consumer → 404；缺失 stream+坏 JSON → 10025 优先"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["CONSUMER.PAUSE.<stream>.<consumer>"] --> B{"JSON 首字符 { 或 [?"}
    B -- "否" --> C["pause_until = None（恢复）"]
    B -- "是" --> D["serde JSON 解析"]
    D -- "失败" --> E["400/10025 + paused false/零时间"]
    D -- "成功" --> F{"strict 未知字段/数组?"}
    F -- "是" --> E
    F -- "否" --> G{"pause_until 类型?"}
    G -- "缺省/null" --> C
    G -- "字符串" --> H["RFC3339 解析 → OffsetDateTime"]
    G -- "其他" --> I["400/10025 time.Time 类型错误 + paused false/零时间"]
    H --> J["stream/consumer lookup"]
    C --> J
    J -- "缺失" --> K["404/10059 或 10014（响应含 paused false/零时间）"]
    J -- "存在" --> L{"canonical == 零时间?"}
    L -- "是/None" --> M["config.remove pause_until"]
    L -- "否" --> N["config.insert pause_until=canonical"]
    M --> O["paused=false，pause_until 零，无 remaining"]
    N --> P{"now < deadline?"}
    P -- "是" --> Q["paused=true，pause_remaining>0"]
    P -- "否" --> R["paused=false，pause_until 保留过去时间，无 remaining"]
    O --> S["返回 consumer_pause_response"]
    Q --> S
    R --> S
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["官方 async-nats request payload"] --> B["js_parse_consumer_pause_request"]
    B --> C["Option<OffsetDateTime>"]
    C --> D["js_time_utc_string → canonical UTC"]
    D --> E{"零值?"}
    E -- "是" --> F["remove consumer.config.pause_until"]
    E -- "否" --> G["insert canonical pause_until"]
    F --> H["paused=false；响应零时间"]
    G --> I["now/deadline 比较 → paused、pause_remaining ns"]
    H --> J["consumer_pause_response JSON"]
    I --> J
    I --> K["js_consumer_json：config.pause_until + paused/pause_remaining"]
    K --> L["CONSUMER.INFO 归一化事件"]
    J --> M["官方 async-nats 响应归一化"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant H as jsConsumerPauseRequest
    participant O as consumer
    C->>N: REQUEST CONSUMER.PAUSE.S114.C1 + pause_until
    N->>H: pause request
    H->>H: isJSONObjectOrArray → unmarshalRequest(strict)
    alt 解析失败
        H-->>C: 400/10025 + paused false/零 pause_until
    else 成功
        H->>O: lookup stream/consumer
        alt 缺失
            H-->>C: 404 stream/consumer not found
        else 存在
            H->>O: clone config；zero 清除/非零保存 UTC pause_until
            H->>O: updateConfig → updatePauseState（仅 timer/metadata）
            H-->>C: paused=now<deadline；pause_until；remaining（若 paused）
        end
    end
    Note over C,O: 上游交付循环在暂停期间停止 push/pull；S114 当时未实现，S115 已补齐
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant H as handle_js_api CONSUMER.PAUSE
    participant Q as js_parse_consumer_pause_request
    participant O as JsConsumer
    participant R as response JSON
    C->>H: REQUEST CONSUMER.PAUSE.S114.C1 + payload
    H->>Q: payload、strict
    Q-->>H: Option<OffsetDateTime> 或 400/10025
    alt 解析失败
        H->>R: js_consumer_pause_error
    else 成功
        H->>O: js_streams.get_mut → consumers.get_mut
        alt 缺失
            H->>R: 404 stream/consumer not found（含 paused false/零时间）
        else 存在
            H->>O: canonical==zero → remove；否则 insert pause_until
            H->>R: paused/now<deadline + pause_until + remaining
        end
    end
    H-->>C: consumer_pause_response JSON
    Note over C,O: S114 时交付路径尚未检查 pause_until；S115 已补齐
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`consumer_pause_request_and_info_match_reference_nats_server`：

- 创建 `S114` memory stream 与 durable pull `C1`；
- **25 个归一化结果**（17 个 PAUSE 请求 + 8 个 CONSUMER.INFO）：
  - 暂停到 2099 → paused true、pause_until 2099、pause_remaining 存在；
    Info 的 config.pause_until 2099、paused true、remaining 存在；
  - 暂停到 2000 → paused false、保留 config 时间、remaining 省略；
  - 2099 后分别用空体、`{}`、零时间字符串、非 JSON 恢复 → config 清除，
    Info 无 paused/pause_remaining；
  - 暂停状态下 unknown 字段、`pause_until:1`、数组、截断 → 400/10025 且
    后续 Info 仍为 paused 2099；
  - 缺失 stream/consumer → 404/10059、404/10014；
  - 缺失 stream + 坏 JSON → 10025 优先于 404；
  - 错误响应含 paused false 与零值 pause_until；
- 归一化 pause 响应只比较 type/error/paused/pause_until/
  pause_remaining 是否存在；Info 只比较 type/name/stream_name/
  config.pause_until/paused/paused_present/pause_remaining_present；
  不比较数值型 pause_remaining；
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52529141661、标签 `v0.477.0` run 52529149784 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- **v0.477.0 当时关键缺口（v0.478.0 S115 已补齐交付抑制/到期唤醒）**：
  S114 当时 paused 的候选 consumer 仍会交付；`notify`/pause advisory 事件、
  updatePauseState 定时器/恢复后 signal waiter、暂停与 ack_wait 重投递/
  heartbeat/flow control 的交互当时均未实现。当前交付行为见 S115。
- 未覆盖 direct/pull/push 各类型在暂停状态下的实际 fetch/push 差分；
  本轮只验证 PAUSE 请求/响应与 ConsumerInfo 投影，不能视为完整暂停语义。
- 未覆盖带时区/小数秒 pause_until 的精确格式、非法 time string 的完整 Go
  错误文案（仅测试 number 类型错误）、`pause_until` 为 null/缺省在已有
  pause 时的恢复组合（通过空体/{} /零时间/非 JSON 覆盖）。
- 未覆盖新的 consumer create 直接携带 pause_until 的 paused Info；候选
  config 接受该字段，但本轮未做官方差分。
- 未覆盖 consumer update/pause 并发、consumer 删除竞态、clustering、
  file store、advisory/events、account limits、API level 412。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
