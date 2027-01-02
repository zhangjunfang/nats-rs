# S229 JetStream mirror 的 filter、subject_transforms、limits 与链式复制

**范围**：v0.592.0。S227/S228 实现了 mirror 初始追赶与实时复制，但用连续本地序号存储、并对 transform mirror 复制了所有消息。上游 `processInboundMirrorMsg` 以 `processJetStreamMsg(subj, _EMPTY_, hdr, msg, sseq-1, ts, ...)` 存储，期望的 last sequence 为 origin `sseq-1`，因此 mirror 消息序号对齐 origin 序列；消费者过滤或 origin 删除造成的空洞会被跳过（`skipMsgs`），`state.messages` 可小于 `last_seq-first_seq+1`。此外 `trySetupMirrorConsumer` 在未显式设置 filter 且存在 subject_transforms 时，把 transform 的源 subject 设置为内部消费者 filter，因此只有匹配某个 transform 源的消息才会进入 mirror。候选此前把过滤后的消息压缩为连续本地序号，并把不匹配 transform 的消息原样复制，与参考不符。

- **上游依据**：
  - `trySetupMirrorConsumer`：`FilterSubject` 直接作为消费者过滤；无显式 filter 且 `SubjectTransforms` 非空时，用各 transform 的 `Source` 作为 `FilterSubject`/`FilterSubjects`。
  - `processInboundMirrorMsg`：`sseq` 为 origin 序列；当 `sseq > mirror.sseq+1` 时调用 `skipMsgs` 跳过空洞，随后以 `processJetStreamMsg(subj, _EMPTY_, hdr, msg, sseq-1, ts, ...)` 存储。因此 mirror 的本地序号即 origin 序号，过滤/删除位置留下空洞；`state.messages` 为实际消息数，`first_seq`/`last_seq` 反映首末存储序号。
  - mirror 的 subject transform 循环在存储前执行：依次尝试 `tr.Match(subj)`，首个成功者替换 subject；消费者已按 transform 源过滤，因此不匹配任何 transform 源的消息根本不会被投递。
  - 目标流 `max_msgs`/`max_msgs_per_subject`/`max_bytes` 等 limits 仍生效并淘汰最旧消息；mirror 的消息可继续被引用它的下一级 mirror 复制（链式）。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - `js_mirror_backfill`：改为以 `message.seq`（origin 序号）作为 mirror 存储序号；transform 列表非空时必须至少一个 `js_transform_subject` 成功，否则跳过该消息；`next_seq = origin seq + 1`；保留空洞，按目标 limits 修剪后从剩余消息重算 `first_seq`/`first_ts`/`last_seq`/`last_ts`。
  - `js_mirror_copy_message`：新增 `origin_seq` 参数；`origin_seq < stream.next_seq` 时忽略（过期/重复）；transform 列表非空时若无匹配则返回 None（不复制）；以 `origin_seq` 作为目标序号存储并令 `next_seq = origin_seq + 1`，更新 `last_seq`/`last_ts`，执行 `js_trim_stream_limits` 并从剩余消息重算首末。
  - `js_propagate_mirrors` 与 `JsMirrorQueueItem` 携带 `seq`；`js_store_message` 传入自身存储的 origin 序号；链式 mirror 以同样的序号继续传播，副本内容与序号都对齐到 origin。
  - S227/S228 的无过滤 mirror 在 origin 序号 1..N 时序号仍与连续本地编号一致，因此既有测试不受影响；本轮修正了一般语义（过滤/transform/删除空洞与序号对齐）。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_mirror_filter_transform_limits_and_chain_match_reference_nats_server`（S229，1 normalized event，11 个事件键）：
  - origin `S229O`（subjects `s229o.>`、memory）；创建 filter mirror `S229F`（filter `s229o.f.>`）、transform mirror `S229T`（`s229o.t.*` → `s229t.out`）、limit mirror `S229L`（`max_msgs:2`）、链式源 `S229C1`（mirror S229O）。
  - 发布 5 条：`s229o.f.one` f1、`s229o.g.one` g1、`s229o.f.two` f2、`s229o.t.three` t3、`s229o.f.three` f3；轮询 C1 messages=5；创建 `S229C2`（mirror S229C1）并轮询初始 messages=5；再发布第 6 条 `s229o.f.four` f4。
  - 事件键：`creates`（5 个创建配置摘要）、`publishes`、`chain_after_five`、`chain_destination_create`、`chain_destination_initial`、`publish_sixth`、`final_states`（F/T/L/C1/C2 的 state 与顶层 mirror 对象）、`filter_messages`（F seq1..4）、`transform_messages`（T seq1..6）、`limit_messages`（L seq5..6）、`chain_messages`（C2 seq1..6）。
  - 参考期望：F messages=4、first=1、last=6（seq1/3/5/6 存在，seq2/4 缺失）；T messages=1、first=4、last=4（仅 seq4 存储为 `s229t.out`）；L messages=2、first=5、last=6；C1/C2 各处 messages=6。
- **结果与敏感性**：修复前 **3 个事件键差异**：`filter_messages`（候选在 seq2/4 有消息，参考无）、`transform_messages`（候选 6 条，参考仅 seq4 的 `s229t.out`）、`final_states`（F last_seq、T messages/first/last；其余状态匹配）。用 `HEAD`（v0.591.0）源码重跑重现同样 3 个差异；修复后 S229 与 75 项 `stream_` 测试（含 S155–S170、S201–S228）通过。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream、默认 strict、同账户无 external mirror；仅验证单级 filter、单 transform、`max_msgs` 与两级链式 mirror 的回填/实时复制。未覆盖 `opt_start_seq`/`opt_start_time`、多 transform、`max_msgs_per_subject`/`max_bytes` 独立差分、origin 已删除消息形成的空洞、多个 mirror 同时引用同一 origin 的顺序、source 运行期溯源、内部 mirror consumer 可见性、mirror 流 interest retention、mirror direct、alternates、external、file store、集群/重启与 typed async-nats 完整路径；mirror 目标流 republish/rollup/schedules/TTL/msg-id 去重、`Nats-Expected-*`/`Nats-Batch-*` 头与 subject delete marker 未覆盖。候选 CREATE 响应前的同步初始追赶/复制与参考异步消费者建立的时机差异仍在；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：mirror 序号现已对齐 origin 序列并保留过滤/transform 空洞，transform 源同时作为消费者过滤器，limits 淘汰与链式 mirror 复制与参考一致；修复前 3 个事件键差异，回退 v0.591.0 源码可重现；该增量修正了 S227/S228 的 mirror 序号与 transform 语义，但仍不代表完整 mirror/source 运行期或完整 nats-server v2.15.4 1:1/1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["origin S229O 发布 6 条消息"] --> B["F: filter s229o.f.>"]
    A --> C["T: transform s229o.t.* → s229t.out"]
    A --> D["L: max_msgs=2"]
    A --> E["C1: 无过滤 mirror"]
    E --> F["C2: mirror C1（先回填 5 条，再实时复制第 6 条）"]
    B --> G["mirror 存储：序号对齐 origin，过滤空洞保留"]
    C --> G
    D --> H["limits 淘汰最旧，保留 seq5/6"]
    E --> G
    F --> G
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_store_message 成功存储 origin 序号 S"] --> B["js_propagate_mirrors：队列项含 source/subject/headers/payload/time/seq=S"]
    B --> C{"查找 config.mirror.name == source 的非 external 流"}
    C --> D["js_mirror_copy_message(..., origin_seq=S)"]
    D --> E{"S < mirror.next_seq？"}
    E -- "是" --> X["忽略"]
    E -- "否" --> F{"filter_subject 匹配且 transforms 为空或至少一个匹配？"}
    F -- "否" --> X
    F -- "是" --> G["以 seq=S 存储副本（不重排为本地连续序号），next_seq=S+1"]
    G --> H["js_trim_stream_limits 淘汰最旧"]
    H --> I["从剩余消息重算 first/last"]
    I --> J["唤醒 mirror 消费者并携带 seq=S 入队下一级 mirror"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["origin 消息：seq S、原 subject、data、headers、time"] --> B["filter_subject 检查"]
    B --> C{"subject_transforms 非空？"}
    C -- "否" --> E["target subject = 原 subject"]
    C -- "是" --> D["仅首个匹配 transform；无匹配则丢弃"]
    D --> E
    E --> F["JsMessage.seq = origin S；next_seq = S+1"]
    F --> G["js_trim_stream_limits（max_msgs_per_subject/max_msgs/max_bytes）"]
    G --> H["state：messages、first_seq、last_seq、bytes（允许空洞）"]
    H --> I["STREAM.INFO / STREAM.MSG.GET / 下一级 mirror"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant O as origin S229O
    participant F as F(filter)
    participant T as T(transform)
    participant L as L(max_msgs=2)
    participant C1 as C1/C2(chain)
    C->>S: CREATE O/F/T/L/C1，发布 5 条
    S->>O: 存储 seq1..5
    O-->>F: 仅 f 匹配 seq1,3,5（seq2,4 被过滤）
    O-->>T: transform 源过滤，仅 seq4 投递
    O-->>L: 全部 5 条，max_msgs=2 → 保留 seq4,5
    O-->>C1: 全部 5 条，seq1..5
    C->>S: CREATE C2 mirror C1（此时 C1 有 5 条）
    S->>C1: 异步建立内部 mirror consumer
    C1-->>C2: 回填 seq1..5
    C->>S: 发布第 6 条 s229o.f.four
    S->>O: seq6
    O-->>F: seq6 存储；F 空洞 seq2,4
    O-->>T: seq6 不匹配 transform 源 → 不投递
    O-->>L: seq6 存储并淘汰 seq4 → 保留 seq5,6
    O-->>C1: seq6
    C1-->>C2: seq6 实时复制
    C->>S: FINAL INFO 与 MSG.GET
    S-->>C: F 4 条(1,3,5,6)、T 仅 seq4、L seq5,6、C2 6 条
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.592.0
    participant P as js_propagate_mirrors
    participant M as mirror 目标
    C->>S: CREATE origin/mirrors，发布 seq1..5
    S->>P: js_store_message 成功后携带 origin seq
    P->>M: F：filter 匹配才复制，seq 对齐 origin（1,3,5）
    P->>M: T：transform 源不匹配则跳过（仅 seq4 变换存储）
    P->>M: L：seq 1..5 存储后 max_msgs=2 淘汰 → seq4,5
    P->>M: C1：seq1..5
    C->>S: CREATE C2 mirror C1
    S->>M: js_mirror_backfill 复制 C1 既有 seq1..5 到 C2
    C->>S: 发布第 6 条（origin seq6）
    S->>P: 传播 seq6
    P->>M: F 存 seq6；T 跳过；L 存 seq6 淘汰 seq4；C1 存 seq6
    P->>M: C1 入队 seq6 → C2 实时存 seq6
    C->>S: FINAL INFO / MSG.GET
    S-->>C: 空洞、limits 与链式结果与参考一致
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `FilterSubject` 作为 mirror consumer 过滤 | `js_mirror_copy_message`/backfill 的 `filter_subject` 检查 | 仅匹配消息存储，序号保留 origin 空洞 |
| transform 源作为 consumer filter | transforms 非空时要求至少一个匹配 | 不匹配的消息不复制 |
| `processJetStreamMsg(..., sseq-1, ts)` | 以 `origin_seq` 存储、`next_seq = origin_seq+1` | mirror 序号对齐 origin |
| `skipMsgs` 跳过空洞 | 持久化时以 origin seq 为键，首末 seq 由剩余消息重算 | `messages` 可小于序号区间 |
| 目标流 limits 淘汰 | `js_trim_stream_limits` | max_msgs 等淘汰最旧 |
| 下一级 mirror 复制 | 队列携带 `seq` 继续传播 | 链式 mirror 序号与内容一致 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.592.0。
- **覆盖**：11 个事件键；filter（4 条，序号 1/3/5/6）、transform（仅 seq4 为 `s229t.out`）、max_msgs=2（seq5/6）、两级链式 mirror（先回填 5 条、第 6 条实时复制）的状态与消息内容。
- **未覆盖**：见上方边界；不宣称 opt_start、多 transform、max_bytes、origin 删除空洞、source 运行期、内部消费者可见性、file/集群/重启已差分。
- **托管CI核验**：v0.592.0 原生 Windows `main` run 53271250466、标签 `v0.592.0` run 53271257012 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：mirror 序号对齐 origin、transform 源过滤、limits 与链式复制与参考一致；修复前 3 个事件键差异，回退 v0.591.0 源码可重现；该增量不代表完整 mirror/source 运行期或完整 nats-server v2.15.4 1:1/1.0。
