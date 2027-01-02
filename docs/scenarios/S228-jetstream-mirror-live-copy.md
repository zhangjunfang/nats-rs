# S228 JetStream mirror 后续发布的实时复制

**范围**：v0.591.0。S227 只补齐 mirror 流创建时对 origin 既有消息的初始追赶；在 mirror 已存在之后新发布到 origin 的消息，候选仍未复制。上游的内部 mirror consumer 持续订阅 origin，每条新消息都经 `processInboundMirrorMsg` 存入 mirror，保留原 subject、headers、payload 与 origin 时间戳，并分配 mirror 本地连续序号。本场景补齐 mirror 存在期间的实时复制。

- **上游依据**：
  - `setupMirrorConsumer` 建立的内部 mirror consumer 长期运行；origin 每次存储新消息后按序投递，`processInboundMirrorMsg` 校验 delivery sequence，应用 mirror 的 subject transform，然后调用 `processJetStreamMsg(m.subj, _EMPTY_, m.hdr, m.msg, sseq-1, ts, ...)` 存储。
  - 复制消息保留 origin 的 subject/headers/payload 与 ACK 元数据中的时间戳（`ts`）；mirror 流为目标消息分配自己的本地连续序号，`first_seq`/`last_seq`/`first_ts`/`last_ts`、`next_seq` 按存储结果更新，目标流 limits 淘汰最旧消息。
  - 若 mirror 流本身又被另一个 mirror 引用，链式 mirror 会在各自内部消费者上继续复制。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - 抽取 `js_trim_stream_limits(stream)`：对 `max_msgs_per_subject`、`max_msgs`、`max_bytes`（按目标 storage 的记录大小）淘汰最旧消息，移除消息时调用 `js_terminate_pending_for_removed_message`；由 S227 的 `js_mirror_backfill` 与本轮实时复制共用。
  - 新增 `js_mirror_copy_message(stream, origin_name, subject, headers, payload, time)`：确认目标流为非 external mirror 且 `mirror.name == origin_name`；应用 `filter_subject` 与首个匹配的 `subject_transforms`；以镜像流 `next_seq` 分配本地序号存入副本（复制 data/headers/time，`published_at` 取当前时刻），更新 `last_seq`/`last_ts`，执行 limits 修剪并重算 `first_seq`/`first_ts`；返回实际存储的 subject 供链式传播。
  - 新增 `js_propagate_mirrors(state, origin, subject, headers, payload, time)`：以 `(source, subject, headers, payload, time)` 队列广度优先传播，`visited` 防止重复/循环，最多 64 项；每步选取 `config.mirror` 为非 external 且 `name == source` 的流，复制成功后用 `js_push_new_messages` 唤醒 mirror 消费者并用 `js_service_pull_waiters_for_stream` 服务 pull waiter，再把目标流作为新的 source 入队支持链式 mirror。
  - 在 `js_store_message` 成功存储消息、构造 `JsStoreOutcome` 后调用 `js_propagate_mirrors`，再返回 outcome。origin 的 republish、rollup、schedules、dedup、limits、消费交付与兴趣保留（interest）提前返回路径不变；mirror 复制的消费者唤醒在传播路径内完成。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_mirror_live_copy_matches_reference_nats_server`（S228，1 normalized event，6 个事件键）：
  - 先创建 origin `S228O`（subjects `s228o.>`、memory），随后创建 mirror `S228M`（mirror name `S228O`、memory），此后再发布 3 条：`s228o.a` payload `one`、`s228o.b` payload `two`（header `X-Keep: v`）、`s228o.a` payload `three`。
  - 轮询 `origin_info` 和 `mirror_info` 至 messages=3；用 STREAM.MSG.GET 读取 mirror seq 1..3（移除易变 time）。
  - 事件键：`origin_create`、`mirror_create`（只比较 error/presence/name）、`publishes`、`origin_info`、`mirror_info`（state 与顶层 mirror 对象）、`mirror_messages`（subject/base64 data/hdrs）。
- **结果与敏感性**：修复前 **2 个事件键差异**：`mirror_info`（候选 messages=0，参考=3）与 `mirror_messages`（候选无消息，参考 3 条）；`origin_create/mirror_create/publishes/origin_info` 匹配。用 `HEAD`（v0.590.0）源码重跑重现同样 2 个差异；恢复后 S228 与 74 项 `stream_` 测试（含 S155–S170、S201–S227）通过。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream、默认 strict、同账户且无 external 的 mirror；仅覆盖 mirror 已存在后通过候选 `js_store_message` 存储的 origin 消息实时复制。未实现 source 运行期溯源、内部 mirror consumer 及其在 CONSUMER.LIST/NAMES 的可见性、镜像流 retention=interest（候选无内部消费者，interest 判断看不到 mirror 兴趣）、mirror direct、alternates、external 镜像、file store、集群/重启与 typed async-nats 完整路径。`filter_subject`、`subject_transforms`、`max_msgs`/`max_bytes` 修剪与链式 mirror 传播已实现但未在本场景独立差分（测试为无过滤、无 transform、默认 limits、单级 mirror）；mirror 目标流的 republish、rollup、schedules、per-message TTL 与 Nats-Msg-Id 去重未覆盖；带 `Nats-Expected-*`/`Nats-Batch-*` 头的 origin 消息复制未覆盖。候选 CREATE 响应前同步追赶/复制与参考异步消费者建立的时机差异仍在；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：mirror 已存在后发布到 origin 的消息现会实时复制到 mirror，subject、payload、headers、时间戳与本地序号一致；修复前 2 个事件键差异，回退 v0.590.0 源码可重现；该增量不代表完整 mirror/source 运行期或完整 nats-server v2.15.4 1:1/1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["origin S228O 与 mirror S228M 已存在"] --> B["客户端向 origin 发布 3 条消息"]
    B --> C["origin 成功存储消息"]
    C --> D["查找引用 origin 的非 external mirror"]
    D --> E["mirror 复制消息：本地 seq、原 subject/headers/payload/time"]
    E --> F["mirror 消费者/pull waiter 被唤醒"]
    E --> G["轮询 INFO messages=3"]
    G --> H["STREAM.MSG.GET seq1..3 与参考一致"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_store_message 成功存储 origin 消息"] --> B["构造 JsStoreOutcome"]
    B --> C["js_propagate_mirrors：队列初始化 (origin, subject, headers, payload, time)"]
    C --> D{"队列未空且 <64 项？"}
    D -- "否" --> M["返回 outcome"]
    D -- "是" --> E["查找 config.mirror.name == source 的非 external 流"]
    E --> F{"目标已 visited？"}
    F -- "是" --> D
    F -- "否" --> G["js_mirror_copy_message"]
    G --> H{"filter_subject 匹配且变换成功？"}
    H -- "否" --> D
    H -- "是" --> I["分配本地 seq，复制内容，更新 last_seq，limits 修剪，重算 first_seq"]
    I --> J["js_push_new_messages + js_service_pull_waiters_for_stream"]
    J --> K["目标流入队（链式 mirror）"]
    K --> D
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["origin 存储消息：subject、headers、payload、origin time"] --> B["js_propagate_mirrors 队列"]
    B --> C["js_mirror_copy_message"]
    D["mirror.config：filter_subject、subject_transforms、max_msgs/max_msgs_per_subject/max_bytes"] --> C
    C --> E["mirror.next_seq → 本地 seq"]
    E --> F["JsMessage：subject（可变换）、data、headers、time"]
    F --> G["js_trim_stream_limits 淘汰最旧消息"]
    G --> H["first_seq/first_ts/last_seq/last_ts"]
    H --> I["mirror consumer/pull waiter"]
    H --> J["STREAM.INFO 与 STREAM.MSG.GET"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant O as origin S228O
    participant M as mirror S228M
    C->>S: CREATE origin S228O、CREATE mirror S228M
    S->>O: 异步建立内部 mirror consumer（DeliverAll）
    C->>S: 发布 one、two(X-Keep:v)、three（3 条 ACK）
    S->>O: 存储 seq1..3
    O-->>M: 内部 consumer 按序投递 seq1..3
    S->>M: processInboundMirrorMsg 复制 subject/data/headers/time
    S->>M: 本地 seq1..3、first=1、last=3、next=4
    C->>S: 轮询 STREAM.INFO S228M
    S-->>C: messages=3、bytes 与 mirror lag=0
    C->>S: STREAM.MSG.GET S228M seq1..3
    S-->>C: subject、base64 data、hdrs 保留
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.591.0
    participant P as js_propagate_mirrors
    participant M as mirror S228M
    C->>S: CREATE S228O 与 S228M；发布 3 条
    S->>S: js_store_message 存储 origin 消息
    S->>P: (origin=S228O, subject, headers, payload, time)
    P->>M: 查找引用 S228O 的非 external mirror
    P->>M: js_mirror_copy_message：本地 seq、复制 data/headers/time
    M-->>P: 存储成功并更新 first/last/next_seq
    P->>M: js_push_new_messages + pull waiters
    S-->>C: 发布 ACK
    C->>S: 轮询 INFO S228M
    S-->>C: messages=3、bytes 与参考一致
    C->>S: STREAM.MSG.GET S228M seq1..3
    S-->>C: subject、base64 data、hdrs 与参考一致
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| 内部 mirror consumer 持续投递 | `js_store_message` 成功后 `js_propagate_mirrors` | 后续发布实时触发 |
| mirror filter / subject transform | `js_mirror_copy_message` 内过滤与首个匹配变换 | source 变换（未独立差分） |
| `processJetStreamMsg(subj, hdr, msg, sseq-1, ts)` | 复制 subject/data/headers/time，mirror 本地连续 seq | 内容与本地序号 |
| 目标流 limits 淘汰 | `js_trim_stream_limits`（含 pending 终结） | 基础淘汰（未独立差分） |
| 消费者收到新消息 | `js_push_new_messages` / `js_service_pull_waiters_for_stream` | mirror 消费者唤醒 |
| 链式 mirror | 队列 + visited 递归传播 | 多级镜像（未独立差分） |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.591.0。
- **覆盖**：6 个事件键；mirror 已存在后 origin 发布 3 条（含 X-Keep:v），轮询至 messages=3，比较 state（messages/first_seq/last_seq/bytes）、mirror 顶层对象与 MSG.GET seq1..3 的 subject/base64 data/hdrs。
- **未覆盖**：见上方边界；不宣称 source 运行期、内部 mirror consumer 可见性、interest retention、链式 mirror、filter/transform/limits、file/集群/重启或 typed 路径已差分。
- **托管CI核验**：v0.591.0 原生 Windows `main` run 53266800535、标签 `v0.591.0` run 53266805995 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：mirror 实时复制与参考一致；修复前 2 个事件键差异，回退 v0.590.0 源码可重现；该增量不代表完整 mirror/source 运行期或完整 nats-server v2.15.4 1:1/1.0。
