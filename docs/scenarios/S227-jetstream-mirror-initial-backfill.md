# S227 JetStream mirror 流创建时的初始追赶

**范围**：v0.590.0。上游在创建 mirror 流后由 `setupMirrorConsumer` 在 origin 流上建立内部消费者（默认 `deliver_policy=all`，或按 mirror 的 `opt_start_seq`/`opt_start_time` 起始），把 origin 已存在的消息逐条复制进 mirror 流；`processInboundMirrorMsg` 以 `processJetStreamMsg(subj, hdr, msg, sseq-1, ts)` 存储，保留 subject、headers、payload 与 origin 时间戳，目标流分配自己的连续序号。候选此前完全未实现运行期 mirror 复制：origin 已有消息时创建 mirror，候选 mirror 一直为空，参考侧则在异步消费者建立后出现全部消息。本场景只补齐 mirror 流创建时的初始追赶（backfill）。

- **上游依据**：
  - `checkStreamCfg` 要求 mirror 流无 `subjects`/`sources`，因此 mirror 不是通过普通 subject 匹配接收消息，而是由内部 mirror consumer 投递。
  - `trySetupMirrorConsumer` 根据 mirror 的 `opt_start_seq`/`opt_start_time` 或默认 `DeliverAll` 创建 origin 消费者；消费者建立有约 100–200ms 的异步延迟，因此 STREAM.CREATE 响应中 mirror 状态可能仍为空，随后 INFO 才出现追赶后的消息。
  - `processInboundMirrorMsg` 按 origin 序列顺序存储，应用 mirror 的 subject transform，目标流本地序号连续递增；`ts` 取自 origin 的 ACK 元数据，即复制消息保留 origin 存储时间。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - 新增 `js_mirror_backfill(mirror_stream, origin, mirror)`：按 origin `messages` 的序号顺序遍历，跳过 `seq < opt_start_seq` 或时间早于 `opt_start_time` 的消息；按 `filter_subject` 过滤；对 `subject_transforms` 依次尝试，首个匹配用 `js_transform_subject` 变换 subject。
  - 复制消息的 subject/data/headers/time/published_at，目标本地序号从 mirror 的 `next_seq`（新建流为 1）连续分配；支持基础 `max_msgs_per_subject`、`max_msgs`、`max_bytes`（按目标流 storage 的记录大小）淘汰最旧消息；最终重算 `first_seq`/`first_ts`/`last_seq`/`last_ts` 并更新 `next_seq`。
  - 在 STREAM.CREATE 构造 `JsStream` 后、生成响应与插入 state 之前，仅当 config.mirror 为对象、无 external 前缀且 origin 流存在时调用；不存在/带 external 时保持空流。普通流的创建、校验、消费者、后续 publish 路径不变。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_mirror_initial_backfill_matches_reference_nats_server`（S227，1 normalized event，6 个事件键）：
  - 创建 origin `S227O`（subjects `s227o.>`、memory），发布 3 条：`s227o.a` payload `one`、`s227o.b` payload `two`（header `X-Keep: v`）、`s227o.a` payload `three`；`origin_info` 轮询至 messages=3。
  - 在 origin 有 3 条消息之后创建 mirror `S227M`（mirror name `S227O`、memory、无 filter）；轮询 mirror INFO 至 messages=3；再用 STREAM.MSG.GET 读取 mirror seq 1..3（移除易变 time）。
  - 事件键：`origin_create`、`publishes`、`origin_info`、`mirror_create`（只比较 error/presence/name，不比较参考异步追赶前的状态）、`mirror_info`（state messages/first_seq/last_seq/bytes 与顶层 mirror 对象）、`mirror_messages`（seq、subject、base64 data 与 hdrs）。
- **结果与敏感性**：修复前 **2 个事件键差异**：`mirror_info`（候选 messages=0，参考=3）与 `mirror_messages`（候选无消息，参考 3 条内容）；`origin_create/publishes/origin_info/mirror_create` 匹配。用 `HEAD`（v0.589.0）源码重跑重现同样 2 个差异；恢复后 S227 与 73 项 `stream_` 测试（含 S155–S170、S201–S226）通过。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream、默认 strict、同账户且无 external 的 mirror、origin 已存在；仅实现 **mirror 创建时对既有 origin 消息的初始追赶**，未实现后续新发布的实时 mirror 复制、source 初始追赶/运行期溯源、内部 mirror consumer 及其在 CONSUMER.LIST/NAMES 中的可见性、消费者 flow control/重试、mirror direct 订阅、外部流镜像、alternates、file store、集群/重启与 typed async-nats 完整路径。`opt_start_seq`/`opt_start_time`、filter_subject、subject_transforms 与 max_msgs/max_bytes 行为的实现未在本场景做独立差分（测试为无过滤、无 transform、默认 limits）。候选在 CREATE 响应前已同步完成追赶（参考在异步消费者建立后完成），测试不比较 mirror CREATE 状态而轮询 INFO；带 `Nats-Expected-*`/`Nats-Batch-*` 头、subject delete marker、调度或 per-message TTL 的既有消息复制未覆盖。其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：在 origin 已有消息后创建 mirror 时，候选现已像参考一样完成初始追赶并保留 subject、payload、headers 与时间戳；修复前 2 个事件键差异，回退 v0.589.0 源码可重现；该增量不代表完整 mirror 运行期或完整 nats-server v2.15.4 1:1/1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["origin S227O 已有 3 条消息"] --> B["STREAM.CREATE mirror S227M"]
    B --> C{"origin 存在且非 external？"}
    C -- "是" --> D["初始追赶：遍历 origin 既有消息"]
    C -- "否" --> E["mirror 保持空流"]
    D --> F["mirror 本地 seq1..3，保留 subject/payload/headers/time"]
    F --> G["STREAM.INFO 轮询到 messages=3"]
    G --> H["STREAM.MSG.GET 1..3 与参考一致"]
    E --> I["边界：无追赶"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.CREATE 构造 JsStream"] --> B{"config.mirror 为对象且无 external？"}
    B -- "否" --> C["跳过追赶"]
    B -- "是" --> D{"origin 流存在？"}
    D -- "否" --> C
    D -- "是" --> E["js_mirror_backfill 遍历 origin.messages"]
    E --> F{"opt_start_seq/time 满足？"}
    F -- "否" --> E
    F -- "是" --> G{"filter_subject 匹配？"}
    G -- "否" --> E
    G -- "是" --> H["应用首个匹配的 subject_transform"]
    H --> I["写入 mirror，本地 seq 递增，复制 headers/data/time"]
    I --> E
    E --> J["按 max_msgs_per_subject/max_msgs/max_bytes 淘汰"]
    J --> K["重算 first/last seq 与时间、next_seq"]
    K --> L["生成 CREATE 响应并插入 state"]
    C --> L
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["origin.messages（seq、subject、data、headers、time）"] --> B["opt_start_seq / opt_start_time 过滤"]
    B --> C["filter_subject 过滤"]
    C --> D["subject_transforms 首个匹配"]
    D --> E["JsMessage：本地 seq、变换后 subject、data/headers/time 复制"]
    F["mirror.config：max_msgs/max_msgs_per_subject/max_bytes"] --> G["目标流 limits 淘汰"]
    E --> G
    G --> H["first_seq/first_ts/last_seq/last_ts/next_seq"]
    H --> I["STREAM.INFO state 与 STREAM.MSG.GET"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant O as origin S227O
    participant M as mirror S227M
    C->>S: CREATE S227O（subjects s227o.>）
    C->>S: 发布 one、two(X-Keep:v)、three（3 条 ACK）
    C->>S: CREATE S227M mirror S227O
    S->>M: 初始化 mirror 状态，异步安排 setupMirrorConsumer
    S-->>C: CREATE 响应（state 可能仍为 0）
    S->>O: 100-200ms 后创建内部 mirror consumer（DeliverAll）
    O-->>M: 按序投递 seq1..3
    S->>M: processInboundMirrorMsg 复制 subject/data/headers/time
    C->>S: 轮询 STREAM.INFO S227M
    S-->>C: state messages=3、first_seq=1、last_seq=3
    C->>S: STREAM.MSG.GET S227M seq1..3
    S-->>C: 保留原始 subject、payload 与 X-Keep header
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.590.0
    participant H as js_mirror_backfill
    participant M as mirror S227M
    C->>S: CREATE S227O、发布 3 条消息
    C->>S: CREATE S227M mirror S227O（memory）
    S->>S: JS 配置校验与默认归一化
    S->>H: config.mirror 无 external，origin S227O 存在
    H->>M: 遍历 origin.messages，复制 3 条为本地 seq1..3
    H->>M: 设置 first_seq=1、last_seq=3、next_seq=4、bytes
    S-->>C: CREATE 响应（state 已含 3 条）
    C->>S: 轮询 STREAM.INFO S227M
    S-->>C: state messages=3、first_seq=1、last_seq=3、bytes 与参考一致
    C->>S: STREAM.MSG.GET S227M seq1..3
    S-->>C: subject、base64 data、hdrs 与参考一致
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| mirror 流 `setupMirrorConsumer` DeliverAll | `js_mirror_backfill` 遍历既有消息 | 初始追赶 |
| `opt_start_seq`/`opt_start_time` | 遍历前过滤 | 起始位置（未独立差分） |
| mirror filter | `filter_subject` | 仅匹配消息复制（未独立差分） |
| `processInboundMirrorMsg` subject transform | `js_transform_subject` 首个匹配 | subject 变换（未独立差分） |
| `processJetStreamMsg(subj, hdr, msg, sseq-1, ts)` | 复制 subject/data/headers/time，本地 seq 连续 | 内容与本地序号 |
| 目标流 limits 淘汰 | `max_msgs_per_subject`/`max_msgs`/`max_bytes` | 基础淘汰（未独立差分） |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.590.0。
- **覆盖**：6 个事件键；origin 3 条消息后创建 memory mirror，轮询至 messages=3，比较 state（messages/first_seq/last_seq/bytes）、mirror 顶层对象与 seq1..3 的 subject、base64 data、hdrs（含 X-Keep）。
- **未覆盖**：见上方边界；不宣称实时 mirror 复制、source 复制、内部 mirror consumer 可见性、file/集群/重启、opt_start/filter/transform/limits 行为已差分。
- **托管CI核验**：v0.590.0 原生 Windows `main` run 53260880384、标签 `v0.590.0` run 53260886858 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：mirror 初始追赶与参考一致；修复前 2 个事件键差异，回退 v0.589.0 源码可重现；该增量不代表完整 mirror 运行期或完整 nats-server v2.15.4 1:1/1.0。
