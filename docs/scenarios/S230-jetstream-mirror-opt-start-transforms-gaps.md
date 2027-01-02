# S230 JetStream mirror 的 opt_start、多 transform 与 origin 删除空洞

**范围**：v0.593.0。S229 已修正 mirror 序号对齐 origin、transform 源作为消费者过滤、limits 与链式复制；本轮验证此前未覆盖的 mirror 起始位置与多 transform 语义：`opt_start_seq`、`opt_start_time`、多个 `subject_transforms`、origin 已删除消息形成的空洞，以及初始追赶后的实时复制。**无生产源码改动**：v0.592.0 源码在归一化动态时间字段后直接通过本差分。

- **上游依据**：
  - `trySetupMirrorConsumer` 在 mirror 首次建立（或 mirror 状态为空）时使用 `opt_start_seq`/`opt_start_time`：前者设置 `DeliverPolicy=DeliverByStartSequence` 与 `OptStartSeq`，后者设置 `DeliverByStartTime` 与 `OptStartTime`（由 origin store 的时间索引选择起始序列）。
  - 首条投递消息的 origin 序号若大于 1，`processJetStreamMsg(..., sseq-1, ts, ...)` 在空 store 上按 `lseq` 调整起始序号（`Compact(lseq+1)`），因此 mirror 的 `first_seq` 即首条匹配消息的 origin 序号；`state.messages` 只统计实际存储的消息，删除/过滤位置留下空洞。
  - origin 已删除的消息不会投递；后续投递的 `sseq` 跳变时 mirror 通过 `skipMsgs` 跳过空洞，`last_seq` 仍推进到实际投递的 origin 序号。
  - `subject_transforms` 的全部 `src` 组成内部消费者过滤器，只有匹配某个源的消息才被投递；命中后按配置顺序取首个匹配 transform 重写 subject。后续新发布消息继续经同一消费者按相同过滤/变换投递。
- **候选核对**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)，无改动）：
  - S229 的 `js_mirror_backfill` 已按 origin 序号存储、按 `opt_start_seq`/`opt_start_time` 跳过起点之前消息、按 transform 源过滤并变换、对 limits 修剪后重算首末；`js_propagate_mirrors` 已以 origin 序号实时复制后续消息，并支持多级链式。
  - 本轮对上述已有行为做参考差分，未新增或修改生产代码。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_mirror_opt_start_transforms_deleted_gaps_match_reference_nats_server`（S230，1 normalized event，10 个事件键）：
  - 创建 origin `S230O`（subjects `s230o.>`、memory），发布 5 条：`s230o.a.one` t1、`s230o.a.two` t2、`s230o.b.one` t3、`s230o.c.one` t4、`s230o.a.three` t5；用 STREAM.MSG.DELETE 删除 seq2，轮询 origin state messages=4/first=1/last=5；读取 origin seq3 的 time 字符串。
  - 创建三个 mirror：`S230S`（`opt_start_seq:3`）、`S230T`（subject_transforms：`s230o.a.*`→`s230x.a`、`s230o.b.*`→`s230x.b`）、`S230U`（`opt_start_time` 等于 origin seq3 的时间）。
  - 再发布第 6 条 `s230o.b.two` t6；轮询三个 mirror 均 messages=4/last_seq=6；记录最终 state、顶层 mirror 对象与 MSG.GET seq1..6 的内容。
  - 事件键：`origin_create`、`publishes`、`delete_second`、`origin_info`、`mirror_creates`、`publish_sixth`、`final_states`、`opt_seq_messages`、`transform_messages`、`opt_time_messages`。`mirror_creates.opt_time.mirror.opt_start_time` 归一化为非空布尔（候选/参考各自 seq3 时间戳不同，字符串本身是动态值）。
- **结果与敏感性**：首次探针仅 `mirror_creates` 因动态 `opt_start_time` 字符串不同而差异；归一化后 **0 个差异**。参考与候选最终均为：`S230S` 存 seq3/4/5/6（seq1/2 缺失）、`S230T` 存 seq1→`s230x.a`、seq3→`s230x.b`、seq5→`s230x.a`、seq6→`s230x.b`（seq2 删除、seq4 不匹配 transform 源）、`S230U` 存 seq3/4/5/6；三者 messages=4、last_seq=6。S230 与既有 75 项 `stream_` 测试（含 S155–S170、S201–S229）通过；因无生产代码改动，v0.592.0 源码即为通过版本。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream、默认 strict、同账户无 external mirror；仅验证 `opt_start_seq=3`、`opt_start_time` 等于既有 seq3 时间、两个互不重叠的具体目标 transform、单个 origin 删除空洞（seq2）与追赶后一条实时消息。未覆盖 `opt_start_seq` 超过 last_seq、`opt_start_time` 位于两条消息之间/未来/精度边界、transform 的通配符映射函数（`$1`、`split`、`slice` 等）、重叠 transform 的优先级、多个 origin 删除/尾部删除、已被 mirror 复制的 origin 消息在 origin 删除后的 mirror 行为、`max_msgs_per_subject`/`max_bytes`、source 运行期溯源、内部 mirror consumer 可见性、mirror 流 interest retention、mirror direct、alternates、external、file store、集群/重启与 typed async-nats 完整路径；mirror 目标流 republish/rollup/schedules/TTL/msg-id 去重与 `Nats-Expected-*`/`Nats-Batch-*` 头未覆盖。候选 CREATE 响应前同步追赶与参考异步消费者建立的时机差异仍在；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：mirror 的 opt_start_seq、opt_start_time、多 subject_transforms、origin 删除空洞与后续实时复制均与参考一致；本轮无生产源码改动，v0.592.0 源码直接通过；该增量不代表完整 mirror/source 运行期或完整 nats-server v2.15.4 1:1/1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["origin S230O 发布 seq1..5"] --> B["删除 seq2"]
    B --> C["创建 S230S opt_start_seq=3"]
    B --> D["创建 S230T 多 transform"]
    B --> E["创建 S230U opt_start_time=seq3 时间"]
    C --> F["发布第 6 条 s230o.b.two"]
    D --> F
    E --> F
    F --> G["三个 mirror 最终 messages=4、last_seq=6"]
    G --> H["MSG.GET seq1..6 比较空洞、起始位置与变换后 subject"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["mirror 创建"] --> B{"配置 opt_start_seq / opt_start_time？"}
    B -- "是" --> C["跳过起点之前的 origin 消息"]
    B -- "否" --> D["从现有消息开始"]
    C --> E["按 transform 源过滤（无 transform 则全部）"]
    D --> E
    E --> F["首个匹配 transform 重写 subject"]
    F --> G["以 origin seq 存储；被删除/过滤位置留下空洞"]
    G --> H["后续 origin 发布：实时复制并复用同一过滤/变换"]
    H --> I["最终 state 与 MSG.GET 内容"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    O["origin 存储：seq1..5（seq2 被删除）"] --> B["js_mirror_backfill"]
    B --> P["opt_start_seq=3 过滤"]
    B --> T["transform 源过滤 + 目标 subject"]
    B --> U["opt_start_time=seq3 时间过滤"]
    P --> M["mirror S230S：seq3,4,5"]
    T --> N["mirror S230T：seq1 x.a / seq3 x.b / seq5 x.a"]
    U --> V["mirror S230U：seq3,4,5"]
    S["第 6 条 origin 消息 seq6"] --> L["js_propagate_mirrors(seq=6)"]
    L --> M
    L --> N
    L --> V
    M --> R["state 与 MSG.GET"]
    N --> R
    V --> R
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant O as origin S230O
    participant M as mirror S230S/T/U
    C->>S: CREATE S230O，发布 seq1..5
    C->>S: DELETE S230O seq2
    O-->>S: state messages=4、first=1、last=5
    C->>S: CREATE S230S opt_start_seq=3；S230T 多 transform；S230U opt_start_time=seq3 time
    S->>M: 异步建立内部 mirror consumer
    O-->>M: DeliverByStartSequence / DeliverByStartTime / FilterSubjects
    S->>M: 按 origin seq 存储；删除 seq2 与 transform 不匹配位置保留空洞
    C->>S: 发布 seq6 s230o.b.two
    O-->>M: 实时投递 seq6；S230T 变换为 s230x.b
    C->>S: 轮询 INFO 与 MSG.GET seq1..6
    S-->>C: 三者 messages=4、last=6；内容与空洞一致
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.593.0
    participant B as js_mirror_backfill
    participant P as js_propagate_mirrors
    participant M as mirror S230S/T/U
    C->>S: CREATE S230O、发布 seq1..5、删除 seq2
    C->>S: CREATE S230S/S230T/S230U
    S->>B: 传入 origin.messages、opt_start、transform 配置
    B->>M: S230S 存 seq3/4/5；S230T 存 seq1/3/5（过滤/变换）；S230U 存 seq3/4/5
    C->>S: 发布 seq6
    S->>P: js_store_message 成功后 origin seq=6
    P->>M: S230S 存 seq6；S230T 变换存 s230x.b seq6；S230U 存 seq6
    C->>S: 轮询 INFO / MSG.GET seq1..6
    S-->>C: 与参考一致：messages=4、last=6、空洞与变换 subject 相同
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `OptStartSeq` + `DeliverByStartSequence` | `js_mirror_backfill` 跳过 `seq < opt_start_seq` | 起始位置与 first_seq |
| `OptStartTime` + `DeliverByStartTime` | 跳过时间早于 `opt_start_time` 的消息 | 起始时间（等于消息时间包含） |
| transform 源作为 consumer filter | transforms 非空时要求至少一个匹配 | 仅匹配消息复制 |
| transform 首个匹配替换 subject | `js_transform_subject` 首个成功 | 多 transform 目标 subject |
| origin 删除带来的 seq 跳变 | 按 origin seq 存储、允许 map 空洞 | state.messages 与 first/last |
| 后续新发布消息 | `js_propagate_mirrors` 携带 origin seq | 实时复制与变换 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.593.0（生产源码与 v0.592.0 相同）。
- **覆盖**：10 个事件键；origin 删除 seq2 后 mirror 的 opt_start_seq=3、opt_start_time=seq3 时间、两个非重叠 transform、追赶后 seq6 实时复制，以及三个 mirror 的 state 与 MSG.GET seq1..6。
- **未覆盖**：见上方边界；不宣称 opt_start 越界、时间精度边界、复杂 transform 映射、重叠 transform、max_msgs_per_subject/max_bytes、source 运行期、内部消费者可见性或 file/集群/重启已差分。
- **托管CI核验**：v0.593.0 原生 Windows `main` run 53276261214、标签 `v0.593.0` run 53276267268 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：mirror 起始位置、多 transform、origin 删除空洞与实时复制在验证范围内与参考一致；本轮无生产源码改动，v0.592.0 源码直接通过；该增量不代表完整 mirror/source 运行期或完整 nats-server v2.15.4 1:1/1.0。
