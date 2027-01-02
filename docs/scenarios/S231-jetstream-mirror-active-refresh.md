# S231 JetStream mirror active 的运行期心跳刷新

**范围**：v0.594.0。S226 补齐顶层 `mirror`/`sources` 状态时，候选把 `active` 近似为“距 mirror 流创建时间”；S231 修正 mirror 的 `active`：上游 `sourceInfo.Active = time.Since(si.last)`，`mirror.last` 在内部 consumer setup 开始时写入，并在每次投递回调（含空闲心跳控制消息）中刷新；mirror consumer 配置 `Heartbeat = sourceHealthHB = 1s`。因此健康 mirror 空闲时 `active` 也持续小于约 1 秒，消息到达时重置到接近 0，之后心跳继续每秒刷新。候选此前 `active` 随时间增长超过 1 秒且不随消息重置。

- **上游依据**：
  - `trySetupMirrorConsumer` 请求的 `ConsumerConfig` 含 `Heartbeat: sourceHealthHB`（`sourceHealthHB = 1 * time.Second`）、`FlowControl: true`、`Direct: true`、`DeliverPolicy: DeliverByStartSequence` 等；`processMirrorMsgs` 启动时 `mirror.last.Store(time.Now().UnixNano())`。
  - mirror deliver subject 的内部订阅回调在 `queueInbound` 后执行 `mirror.last.Store(time.Now().UnixNano())`；该回调同时接收普通消息与空闲心跳控制消息，因此空闲心跳也刷新 `last`。
  - `sourceInfo` 的 `active` 在 `last == 0` 时为 -1，否则为 `time.Since(time.Unix(0, last))` 的纳秒时长。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - `JsStream` 新增运行期字段 `mirror_last_active: Option<tokio::time::Instant>` 与 `mirror_activity_origin: Option<tokio::time::Instant>`；文件加载与新建流初始化为 None（文件流未运行期恢复 mirror 时 `active=-1`）。
  - STREAM.CREATE 中，非 external mirror 且 origin 存在、完成 `js_mirror_backfill` 后，将 `mirror_last_active` 与 `mirror_activity_origin` 均设为当前时刻，模拟内部 consumer setup 完成（`active` 开始非负）。
  - `js_propagate_mirrors` 在 `js_mirror_copy_message` 成功复制后更新 `mirror_last_active = now`，不改变保存心跳相位的 `mirror_activity_origin`；过滤未投递/过期忽略不更新。
  - 新增 `js_mirror_active_ns`：两个时刻都存在时，返回 `min(距 last_active 的纳秒数, (距 activity_origin 的纳秒数 % 1_000_000_000))`；否则 -1。取模模拟每 1 秒的空闲心跳刷新。
  - `js_stream_source_status(stream, source, mirror)` 增加 mirror 标志：mirror 使用 `js_mirror_active_ns`，sources 仍保留原有的创建时间近似（source 运行期尚未实现，行为不变）。
  - 仅修改 `active` 投影与内部运行期字段；消息存储、序号、limits、lag、消费者唤醒与其他 API 不变。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_mirror_active_resets_on_message_matches_reference_nats_server`（S231，1 normalized event，6 个事件键）：
  - 创建 origin `S231O`（subjects `s231o.>`、memory）与 mirror `S231M`（mirror S231O、memory）；等待 1300ms 后读取 mirror INFO 作为 `before_state`；发布 `s231o.one` payload `one`，轮询 mirror messages=1 后读取 `after_state`；再等待 1200ms 读取 `idle_after_state`。
  - 摘要字段：`error_present`、`state_messages`、`mirror_name`、`lag`、`active_is_integer`、`active_non_negative`、`active_over_1s`（`active >= 1_000_000_000`）。事件键：`origin_create`、`mirror_create`、`before_state`、`publish`、`after_state`、`idle_after_state`。
  - 参考实测 `active`：空闲 1.3 秒后约 174ms、收到消息后约 0.5ms、再空闲 1.2 秒后约 216ms；三个时点 `active_over_1s` 均为 false。候选修复前分别约 1.3s、1.3s+、2.5s，三个 `active_over_1s` 均为 true。
- **结果与敏感性**：修复前 **3 个事件键差异**（`before_state`、`after_state`、`idle_after_state`）；用 `HEAD`（v0.593.0）源码重跑重现同样 3 个差异。修复后参考与候选均 `active_over_1s=false`、`active_non_negative=true`，S231 零差异；77 项 `stream_` 测试（含 S155–S170、S201–S230）通过。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream、默认 strict、同账户无 external mirror；仅验证健康 mirror 在空闲 1.3 秒、一条消息后、再空闲 1.2 秒三个时点的 `active` 是否小于 1 秒与消息/状态摘要。未覆盖亚秒级心跳相位精确性、心跳缺失/停滞/消费者重试、多条消息与高频率发布、mirror opt_start 起点后的首次活动、source 的 `active` 运行期刷新（仍为创建时间近似）、文件加载后的 mirror active 恢复、外部 mirror、内部 mirror consumer 可见性、mirror 流 interest retention、mirror direct、alternates、file store、集群/重启与 typed async-nats 完整路径；mirror 目标流 republish/rollup/schedules/TTL/msg-id 去重与 `Nats-Expected-*`/`Nats-Batch-*` 头未覆盖。候选 CREATE 响应前同步追赶与参考异步消费者建立的时机差异仍在；`active` 本身是动态时长，测试用“<1 秒”布尔归一化而非精确纳秒比较；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：mirror `active` 现按“距最近消息/内部 consumer setup 活动时间”与“距 consumer 心跳相位的 1 秒取模”两者较小值计算，健康空闲时持续小于 1 秒并在消息到达时重置；修复前 3 个事件键差异，回退 v0.593.0 源码可重现；该增量不代表完整 mirror/source 运行期或完整 nats-server v2.15.4 1:1/1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 origin 与 mirror"] --> B["mirror 内部 consumer setup（last=now）"]
    B --> C["空闲：每 1 秒心跳刷新 last"]
    C --> D["INFO active = 距最近活动，持续 <1s"]
    D --> E["发布消息并复制到 mirror（last=now）"]
    E --> F["active 重置到接近 0"]
    F --> G["继续空闲：心跳恢复，active 仍 <1s"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.CREATE mirror（无 external 且 origin 存在）"] --> B["js_mirror_backfill"]
    B --> C["last_active=now；activity_origin=now"]
    D["js_mirror_copy_message 成功复制"] --> E["last_active=now（origin 不变）"]
    C --> F["js_mirror_active_ns"]
    E --> F
    F --> G{"last_active 与 activity_origin 均存在？"}
    G -- "否" --> H["active=-1"]
    G -- "是" --> I["since_last = now-last_active"]
    I --> J["heartbeat_phase = (now-activity_origin) % 1s"]
    J --> K["active = min(since_last, heartbeat_phase)"]
    K --> L["mirror.active 输出 ns"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["JsStream.mirror_last_active（setup 或成功复制时刻）"] --> C["js_mirror_active_ns"]
    B["JsStream.mirror_activity_origin（consumer setup 时刻）"] --> C
    C --> D["active 纳秒：min(距 last, 距 origin 的 1s 取模)"]
    E["mirror 配置 filter/transform/opt_start"] --> F["影响哪些消息触发 last_active 更新"]
    F --> A
    D --> G["StreamInfo.mirror.active"]
    H["sources（运行期未实现）"] --> I["仍使用创建时间近似 active"]
    I --> J["StreamInfo.sources[].active"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant O as origin S231O
    participant M as mirror S231M
    C->>S: CREATE origin S231O 与 mirror S231M
    S->>M: 建立 mirror consumer（Heartbeat=1s、FlowControl）
    M->>M: processMirrorMsgs 启动 last.Store(now)
    loop 空闲每秒
        S-->>M: 心跳控制消息投递
        M->>M: 订阅回调 last.Store(now)
    end
    C->>S: INFO S231M（空闲 1.3s 后）
    S-->>C: active 约 174ms（<1s）
    C->>S: 发布 s231o.one
    O-->>M: 投递消息
    M->>M: 存储消息，last.Store(now)
    C->>S: INFO S231M
    S-->>C: active 约 0.5ms
    Note over S,M: 再空闲 1.2s 后心跳继续刷新，active 约 216ms
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.594.0
    participant A as js_mirror_active_ns
    participant M as mirror S231M
    C->>S: CREATE S231O 与 S231M
    S->>S: js_mirror_backfill；last_active=now；activity_origin=now
    C->>S: 等待 1.3s 后 INFO
    S->>A: 读取 last_active 与 activity_origin
    A-->>S: active=min(since_last, 1s 相位)
    S-->>C: active <1s
    C->>S: 发布 s231o.one
    S->>S: js_propagate_mirrors 成功复制；last_active=now
    C->>S: INFO
    S->>A: now-last_active 接近 0
    A-->>S: active 接近 0（<1s）
    S-->>C: messages=1、active <1s
    C->>S: 再等待 1.2s 后 INFO
    S->>A: last_active 未变，但 activity_origin 的 1s 相位刷新
    A-->>S: active <1s
    S-->>C: active <1s（与参考一致）
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `processMirrorMsgs` 启动 `last.Store(now)` | CREATE 完成回填后设置两个时刻 | consumer setup 初始活动 |
| 订阅回调每次投递 `last.Store(now)` | 成功复制后更新 `mirror_last_active` | 消息到达重置 active |
| consumer `Heartbeat=sourceHealthHB=1s` 的空闲心跳同样刷新 last | `activity_origin` 的 1 秒取模 | 健康空闲 active 持续 <1s |
| `sourceInfo.Active = time.Since(last)` / -1 | `js_mirror_active_ns`（min 两项，缺失为 -1） | active 纳秒输出 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.594.0。
- **覆盖**：6 个事件键；创建 mirror 后空闲 1.3 秒、发布一条消息并复制后、再空闲 1.2 秒三个时点的 `active_over_1s` 与 active 类型/非负、messages、mirror name、lag，及 origin/mirror 创建与发布结果。
- **未覆盖**：见上方边界；不宣称亚秒级心跳相位、心跳停滞/重试、多消息、source active 运行期、file/集群/重启已差分。
- **托管CI核验**：v0.594.0 原生 Windows `main` run 53281265416、标签 `v0.594.0` run 53281272132 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：mirror `active` 在空闲心跳与消息到达时都会刷新，三个验证时点均与参考一样小于 1 秒；修复前 3 个事件键差异，回退 v0.593.0 源码可重现；该增量不代表完整 mirror/source 运行期或完整 nats-server v2.15.4 1:1/1.0。
