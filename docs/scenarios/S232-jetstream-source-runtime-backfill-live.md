# S232 JetStream source 流的初始追赶与实时溯源

**范围**：v0.595.0。S226 只补齐顶层 `sources[]` 状态，候选此前没有 source 运行期复制。上游在创建带 `sources` 的流后为每个 source 建立内部消费者，按起始序号投递 origin 既有消息与后续新消息；`processInboundSourceMsg` 生成 `Nats-Stream-Source` 头、应用 source subject transform，并调用 `processJetStreamMsg(..., 0, 0, ...)` 存入目标流（目标流本地连续序号、当前时间）。本场景实现单个简单 source 的初始追赶与实时复制。

- **上游依据**：
  - `trySetupSourceConsumer` 为 source 创建内部消费者：`Name = JS_SRC_<hash>`、`DeliverSubject = syncSubject("$JS.S")`、`AckPolicy = AckNone`、`Heartbeat = sourceHealthHB = 1s`、`FlowControl = true`、`Direct = true`、`Sourcing = true`、`InactiveThreshold = sourceHealthCheckInterval`；初始 `seq = si.sseq + 1 = 1` 走 `DeliverByStartSequence`（或按 source 的 `opt_start_seq`/`opt_start_time`）。
  - 每条投递：解析 ACK 回复中的 origin `sseq`；若有 header，先移除 `Nats-Stream-Source`、所有 `Nats-Expected-*`、所有 `Nats-Batch-*`；然后 `hdr = genHeader(hdr, "Nats-Stream-Source", si.genSourceHeader(orig=m.subj, reply, ident))`。头格式为 `<inamePart0> <seq> <inamePart1> <inamePart2> <orig> [<ident>]`；简单 source 的 `iname = "<originName> > >"`。`ident = getHash(origin.createdTime RFC3339Nano)`：sha256 前 8 字节各对 62 取模映射到 `0-9A-Za-z`。
  - 生成头后应用 source 的 `filter_subject`/`subject_transforms`；存储使用 `processJetStreamMsg(subj, _EMPTY_, hdr, msg, 0, 0, ...)`，因此目标流使用自己的连续本地序号、时间戳为存储时刻（不是 origin 时间）。
  - memory store 会从 `Nats-Stream-Source` 头解析 index name、origin seq 与 ident 更新 `SourcesState`；`sourcesInfo` 在 ident 匹配时输出 `sources[].seq`（无消息时 Seq=0 因 omitempty 省略）。
- **候选实现**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - `JsStream` 新增运行期字段 `source_seq: HashMap<String, u64>`（文件加载/新建为空）；`js_stream_source_status` 对 source 在 `source_seq[name] > 0` 时输出 `seq`。
  - 新增 `js_go_hash8` 复现 Go `getHash` 的 8 字符 base62 sha256；`js_source_output_subject` 实现 source 的 `filter_subject` 匹配与 `subject_transforms` 首个匹配（有 transform 但均不匹配则不投递）。
  - `js_source_header_value` 生成 `orig` 为变换前 subject 的头值：`<originName> <originSeq> <srcField> <destField> <orig> <ident8>`，无 filter/transform 时两个字段均为 `>`；`js_source_storage_headers` 先移除 `Nats-Stream-Source`/`Nats-Expected-*`/`Nats-Batch-*`，再用 `js_set_header` 追加 `Nats-Stream-Source`。
  - `js_source_store_message`：应用 source 过滤/变换，构造头，以目标流 `next_seq` 连续分配本地序号、存储 data/headers、时间戳取当前时刻，记录 `source_seq[originName]=originSeq`，执行 `js_trim_stream_limits` 并重算 first/last。
  - `js_source_backfill`：STREAM.CREATE 中在 mirror 处理之后，对非 external、无 `consumer`、origin 存在的 source 遍历 `origin.messages`，按 `opt_start_seq`/`opt_start_time` 跳过起点之前消息，再调用 `js_source_store_message`；目标流在 CREATE 响应前同步完成初始追赶。
  - `js_propagate_sources`：`js_store_message` 成功存储（mirror 传播之后）调用，查找 `config.sources` 中引用当前 origin 的非 external/无 consumer 目标流，逐条复制，成功后用 `js_push_new_messages` 与 `js_service_pull_waiters_for_stream` 唤醒目标流消费者；同一条 origin 消息若匹配目标流多个 source 声明则只取第一个匹配（本场景单 source）。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_source_runtime_backfill_and_live_copy_match_reference_nats_server`（S232，1 normalized event，7 个事件键）：
  - 创建 origin `S232O`（subjects `s232o.>`、memory），发布 2 条初始消息：`s232o.a` one（seq1）、`s232o.b` two 带 `X-Keep: v`（seq2）；创建 source 流 `S232D`（`sources:[{"name":"S232O"}]`、memory）；轮询 `backfill_state` 至 messages=2。
  - 再发布 2 条实时消息：`s232o.a` three（seq3）、`s232o.c` four（seq4）；轮询 `final_state` 至 messages=4。
  - 用官方 async-nats `get_raw_message(seq)` 读取 source 流 seq1..4，解析 `Nats-Stream-Source` 头并归一化动态 ident：比较 origin、seq、filter、transform、orig、ident 是否存在及长度、总分段数；同时比较 `state`（messages/first_seq/last_seq/bytes）、顶层 `sources[]`（name、lag、seq、active 非负）与消息 subject/payload/X-Keep。事件键：`origin_create`、`publishes_initial`、`source_create`、`backfill_state`、`publishes_live`、`final_state`、`source_messages`。
- **结果与敏感性**：修复前 **3 个事件键差异**：`backfill_state`（候选 messages=0、无 sources seq）、`final_state`（候选 messages=0、无 sources seq）与 `source_messages`（候选全部 no message found）；`origin_create/publishes_initial/source_create/publishes_live` 匹配。用 `HEAD`（v0.594.0）源码重跑重现同样 3 个差异；修复后参考与候选均为：回填后 messages=2/first=1/last=2、`sources[0].seq=2`，最终 messages=4/first=1/last=4、`sources[0].seq=4`；消息 seq1..4 为 `s232o.a/b/a/c`、one/two/three/four，仅 seq2 保留 `X-Keep:v`，每条 `Nats-Stream-Source` 为 `S232O <originSeq> > > <origSubject> <ident8>`。S232 与 78 项 `stream_` 测试（含 S155–S170、S201–S231）通过。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream、默认 strict；仅验证单个简单 source（同账户、无 external、无 durable consumer、无 filter_subject、无 subject_transforms、无 opt_start_seq/time）的初始回填与后续实时复制。未覆盖 source filter/transform 行为差分、opt_start、多 source/同名多过滤、external/跨账户、durable consumer source、source 删除/保留与目标 limits 交互、多层 source/mirror 链（目标流再被 mirror/source 引用时不继续传播）；未实现内部 source consumer 及其在 CONSUMER.LIST/NAMES 的可见性、source `lag` 运行期推进（始终 0）、source `active` 心跳刷新（仍为创建时间近似）、文件恢复 source 运行期、`source_seq` 按 origin 名记录的同一流多 source 冲突、集群/重启与 typed async-nats 完整路径。候选 CREATE 响应前同步回填与参考异步消费者建立的时机差异仍在；mirror/source 目标流 republish/rollup/schedules/TTL/msg-id 去重与 subject delete marker 未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：简单 source 的初始追赶、实时复制、`Nats-Stream-Source` 头（8 字符 ident、源序号、orig subject）与 `sources[].seq` 现与参考一致；修复前 3 个事件键差异，回退 v0.594.0 源码可重现；该增量不代表完整 source 运行期或完整 nats-server v2.15.4 1:1/1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["origin S232O 发布 seq1..2"] --> B["创建 source 流 S232D（sources:[S232O]）"]
    B --> C["初始追赶：origin 既有 seq1..2 进入 S232D"]
    A --> D["后续发布 seq3..4"]
    D --> E["实时复制：seq3..4 进入 S232D"]
    C --> F["S232D state messages=2、sources[0].seq=2"]
    E --> G["S232D state messages=4、sources[0].seq=4"]
    F --> H["MSG.GET：本地 seq1..4 + Nats-Stream-Source 头"]
    G --> H
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.CREATE 含 sources[]"] --> B{"source 非 external、无 consumer、origin 存在？"}
    B -- "否" --> C["跳过（后续再评估）"]
    B -- "是" --> D["js_source_backfill：遍历 origin.messages"]
    D --> E{"opt_start 过滤"}
    E --> F["js_source_store_message"]
    F --> G{"filter_subject/transforms 匹配？"}
    G -- "否" --> D
    G -- "是" --> H["构造 Nats-Stream-Source 头（移除旧 Source/Expected/Batch）"]
    H --> I["目标流 next_seq 连续本地序号，time=now"]
    I --> J["source_seq[origin]=originSeq；limits 修剪；重算 first/last"]
    K["js_store_message 存储 origin 消息"] --> L["js_propagate_sources"]
    L --> M["对引用 origin 的目标流执行 js_source_store_message"]
    M --> N["js_push_new_messages + js_service_pull_waiters_for_stream"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["origin 消息：seq、subject、headers、data"] --> B["js_source_output_subject（filter/transform）"]
    B --> C["js_source_header_value：originName、originSeq、srcField、destField、orig、ident8"]
    D["原始 headers（可能含 X-Keep、Nats-Expected-* 等）"] --> E["移除 Nats-Stream-Source/Nats-Expected-*/Nats-Batch-*"]
    E --> F["追加 Nats-Stream-Source 头"]
    C --> F
    F --> G["目标 JsMessage：本地 next_seq、data、headers、time=now"]
    G --> H["state messages/first/last/bytes"]
    B --> I["source_seq[origin] → sources[].seq"]
    G --> J["STREAM.MSG.GET：subject/payload/headers"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant O as origin S232O
    participant D as source 流 S232D
    C->>S: CREATE S232O，发布 seq1..2（seq2 带 X-Keep:v）
    C->>S: CREATE S232D sources:[S232O]
    S->>O: 异步建立内部 source consumer（JS_SRC_hash，DeliverByStartSequence 1）
    O-->>D: 投递 seq1..2
    S->>D: genSourceHeader 追加 Nats-Stream-Source；本地 seq1..2、time=now
    D->>D: memstore 解析头更新 SourcesState Seq=2
    C->>S: INFO S232D
    S-->>C: messages=2、first=1、last=2、sources[0].seq=2
    C->>S: 发布 s232o.a three、s232o.c four
    O-->>D: 实时投递 seq3..4
    S->>D: 本地 seq3..4；SourcesState Seq=4；X-Keep 保留
    C->>S: INFO + MSG.GET seq1..4
    S-->>C: messages=4、sources[0].seq=4；头 "S232O <seq> > > <orig> <ident8>"
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.595.0
    participant B as js_source_backfill
    participant P as js_propagate_sources
    participant D as source 流 S232D
    C->>S: CREATE S232O，发布 seq1..2；CREATE S232D
    S->>B: origin 存在、非 external、无 consumer
    B->>D: 对 seq1..2 调用 js_source_store_message
    D->>D: 本地 seq1..2、时间=now、Nats-Stream-Source、source_seq=2
    C->>S: 发布 s232o.a three、s232o.c four
    S->>P: js_store_message 成功后 origin seq=3/4
    P->>D: 匹配 sources 引用 S232O，复制本地 seq3/4、source_seq=4
    D->>D: 唤醒消费者；limits 修剪；重算 first/last
    C->>S: INFO + get_raw_message(1..4)
    S-->>C: state messages=4、sources[0].seq=4；头字段与参考一致
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| 内部 source consumer 初始投递已有消息 | CREATE 时 `js_source_backfill` 遍历 origin.messages | 初始追赶 |
| 后续 origin 新消息经 source consumer 投递 | `js_store_message` 后 `js_propagate_sources` | 实时复制 |
| `genSourceHeader` 格式与 `getHash` ident | `js_go_hash8` + `js_source_header_value` | 头结构、8 字符 ident |
| 移除 `Nats-Stream-Source`/`Nats-Expected-*`/`Nats-Batch-*` 后 `genHeader` | `js_source_storage_headers`（复用 `js_remove_*`/`js_set_header`） | 头读写 |
| `processJetStreamMsg(..., 0, 0, ...)` 本地 seq、现在时间 | `next_seq` 连续分配、`time = js_now()` | 目标序号与时间语义 |
| memstore `SourcesState` → `sources[].seq` | `JsStream.source_seq` → `js_stream_source_status` | `sources[].seq` |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.595.0。
- **覆盖**：7 个事件键；初始 seq1..2 回填、实时 seq3..4 复制；state（messages/first/last/bytes）、`sources[0]`（name/lag/seq/active 非负）、4 条消息的 subject/payload/X-Keep 与 `Nats-Stream-Source` 头（origin/seq/filter/transform/orig/ident 存在与长度/分段数）。
- **未覆盖**：见上方边界；不宣称 source filter/transform、opt_start、多 source、external、durable consumer、内部消费者可见性、source lag/active 运行期、file/集群/重启已差分。
- **托管CI核验**：待补（提交后回填 run ID）。

- **结论**：简单 source 的初始追赶、实时复制、`Nats-Stream-Source` 头与 `sources[].seq` 与参考一致；修复前 3 个事件键差异，回退 v0.594.0 源码可重现；该增量不代表完整 source 运行期或完整 nats-server v2.15.4 1:1/1.0。
