# S174 JetStream StreamConfig republish 运行期重新发布

**范围**：v0.537.0。实现 `StreamConfig.republish` 的运行期重新发布（单机 memory stream）：消息入库后按 republish transform 改写 subject，附加 Nats-* 头并重新发布到核心订阅与其他流的正常捕获路径；S166–S168 仅完成 republish 配置解码/校验。

- **接入点**：`js_store_message` 在按原始 subject 找到流并应用输入 `subject_transform` 得到存储 subject 后，读取 `stream.config.republish`，调用现有 `js_transform_subject(src, dest, stored_subject)` 计算 `tsubj`；仅当 `tsubj` 是合法发布 subject（`is_valid_subject && !contains_wildcard`）且不是保留目标（`js_reserved_deliver_subject`，覆盖 `$JS.API/ACK/FC/SNAPSHOT/EVENT`、域限定 API 及 `_R_.`/`_GR_.`/`$GR.`）时才重发布，否则抑制重发布但消息仍入库（上游 `mset.tr.Match(subject)` 后 `!IsValidPublishSubject(tsubj) || isReservedDestination(tsubj)` → `tsubj = ""`，仅记录告警）。
- **Nats-Last-Sequence**：上游在存储前 `store.LoadLastSeq(subject)`，返回该精确 subject 最后一条仍存在消息的序号（无消息或上一条已被删除 → 0，`ErrStoreMsgNotFound`）。候选在存储/rollup/limits 处理前取当前流内 `message.subject == stored_subject` 消息的最大 seq（无则 0）。
- **头字段**（`js_republish_headers`）：`Nats-Stream: {name}`、`Nats-Subject: {stored_subject}`、`Nats-Sequence: {seq}`、`Nats-Time-Stamp: {message.time}`、`Nats-Last-Sequence: {last_seq}`；`headers_only=true` 时追加 `Nats-Msg-Size: {payload 字节数}` 且重发布 payload 为空（上游 `htho` 模板 + `rpMsg=nil`）。原用户/协议头保留在 Nats-* 字段之前（去掉原末尾空行后追加），重发布消息无 reply。
- **发布路径**：新增 `js_internal_publish_client`（伪 `ClientShared`，id `u64::MAX`，任何真实订阅者都不会命中 echo 过滤）并以 `publish_client_message` 递归发布重发布消息；该路径完成核心订阅投递，并让其他流按正常规则捕获（含 republish 头再次入库、计数器/TTL/去重等既有入站处理）。`headers_only` 时递归发布的 payload 为空。
- **返回结构**：`js_store_message` 由 `(stream, seq, stored_subject)` 改为 `JsStoreOutcome { stream, seq, stored_subject, republish: Option<JsRepublish> }`；interest retention 无兴趣跳过路径仍返回 `republish: None`（上游在 republish 之前返回）。
- 修改在 [src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)：`JsRepublish`/`JsStoreOutcome`、`js_store_message`、`js_republish_headers`、`js_internal_publish_client` 与 `publish_client_message` 调用方。

## 1. 业务流程图

```mermaid
flowchart LR
    A["消息发布到流 subjects"] --> B["JetStream 入库（输入 subject_transform 后存储 subject）"]
    B --> C{"配置 republish？"}
    C -- "否" --> D["原消息核心投递 + 消费者信号"]
    C -- "是" --> E["按 republish src/dest 变换存储 subject"]
    E --> F{"目标为合法发布 subject 且非保留目标？"}
    F -- "否" --> G["抑制重发布（消息仍入库）"]
    F -- "是" --> H["读取同 subject 上一条序号 Nats-Last-Sequence"]
    H --> I["构造 Nats-* 头（headers_only：Nats-Msg-Size + 空 payload）"]
    I --> J["内部发布路径重新发布（无 reply）"]
    J --> K["核心订阅收到重发布消息"]
    J --> L["其他流按正常发布规则捕获"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_store_message(subject, headers, payload)"] --> B["按原始 subject 找流；应用输入 subject_transform"]
    B --> C["读取 config.republish；target = js_transform_subject(src, dest, stored_subject)"]
    C --> D{"target 存在且合法发布 subject 且非保留目标？"}
    D -- "否" --> E["republish = None"]
    D -- "是" --> F["republish_last_seq = 存储前同 subject 仍存在消息最大 seq（无则 0）"]
    F --> G["存储/rollup/limits；得到 seq 与 time"]
    G --> H["js_republish_headers：保留原头 + 追加 Nats-* 字段；headers_only 追加 Nats-Msg-Size"]
    H --> I["JsRepublish { subject: target, headers, payload(空或原 payload) }"]
    I --> J["返回 JsStoreOutcome"]
    E --> J
    J --> K["原消息 publish_with_responders"]
    K --> L["内部发送者递归 publish_client_message(republish)"]
    L --> M["核心订阅 + 其他流捕获"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["入站：subject、用户 headers、payload"] --> Q["存储消息：subject（输入变换后）、seq、time"]
    Q --> R["republish 配置：src/dest/headers_only"]
    R --> S["重发布：目标 subject + Nats-* 头 + payload（headers_only 为空）"]
    S --> T["内部发布：reply=None"]
    T --> U["核心订阅：subject=目标、headers=Nats-* + 用户头"]
    T --> V["其他流存储：subject=目标、头保留 Nats-* 与用户头"]
    R --> W["抑制：不匹配 src、非法发布 subject、保留目标（无重发布消息）"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant O as 核心订阅者
    participant T as 其他流
    C->>N: PUB/HPUB subject（用户头 + payload）
    N->>N: processJetStreamMsg：输入 transform、LoadLastSeq、存储
    N->>N: mset.tr.Match(subject) 得 tsubj；非法/保留则抑制
    N->>N: 追加 Nats-Stream/Subject/Sequence/Time-Stamp/Last-Sequence（headers_only 加 Nats-Msg-Size）
    N->>O: outq.send 经内部 JS 客户端重发布（无 reply）
    N->>T: 正常发布路径捕获（subject 匹配）
    N-->>C: PubAck（stream/seq）
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant P as nats-rs publish_client_message
    participant S as js_store_message
    participant I as 内部发送者 ClientShared(u64::MAX)
    participant O as 核心订阅者
    participant T as 其他流
    C->>P: PUB/HPUB subject
    P->>S: 输入变换、republish target/last_seq、存储
    S-->>P: JsStoreOutcome{stream, seq, stored_subject, republish}
    P->>O: publish_with_responders(原消息)
    P->>I: publish_client_message(republish.subject, None, headers, payload)
    I->>O: 核心订阅收到重发布消息
    I->>T: 再次 js_store_message 捕获
    P-->>C: PubAck
```

## 6. 上游依据与对应表

上游依据：`server/stream.go` `processJetStreamMsgWithBatch` 中 `mset.tr.Match(subject)`、`!IsValidPublishSubject(tsubj) || isReservedDestination(tsubj)` 抑制、`store.LoadLastSeq(subject)`、`processJetStreamMsgWithRollup` 后 `outq.send(newJSPubMsg(tsubj, _EMPTY_, _EMPTY_, hdr, rpMsg, nil, seq))` 与 `ht`/`htho` 头模板；`server/subject_transform.go` `Match`/`TransformTokenizedSubject`；`server/memstore.go` `LoadLastSeq`/`lastSeqLocked`。

| 行为 | 上游 | 候选 |
|---|---|---|
| 目标计算 | `mset.tr.Match(subject)`（输入变换后的存储 subject） | `js_transform_subject(src, dest, stored_subject)` |
| 非法/保留目标 | `IsValidPublishSubject` 失败或 `isReservedDestination` → 抑制 | `is_valid_subject && !contains_wildcard && !js_reserved_deliver_subject` → None |
| Nats-Last-Sequence | 存储前 `store.LoadLastSeq(subject)`，只报告仍存在消息 | 存储前同 subject 仍存在消息最大 seq（无则 0） |
| 头构造 | 保留原头并对 Nats-* 追加，`headers_only` 加 `Nats-Msg-Size` | `js_republish_headers` 同序 |
| headers_only | payload 为空，`Nats-Msg-Size=len(msg)` | 同 |
| 发布 | `outq.send` 经内部 JS 客户端（无 reply） | 伪内部 `ClientShared` 递归 `publish_client_message`（reply=None） |
| 核心订阅 | 全部匹配订阅者收到 | `publish_with_responders` 同一投递逻辑 |
| 其他流捕获 | 正常入站路径捕获 | 递归调用完成捕获 |
| Interest retention 无兴趣 | 在 republish 前提前返回 | `republish: None` 提前返回 |
| 入站变换顺序 | 输入 transform 先于 republish transform | 同 |

## 7. 验证

官方 async-nats 客户端（1 个 normalized event，raw STREAM.CREATE + 核心订阅）：

- **A（S174A，基本变换/用户头/精确 subject 上一条序号）**：subjects `s174a.>`、republish `src=s174a.>`、`dest=s174r.a.>`；发布 `s174a.one/p1`（`X-S174: first`）、`s174a.two/p2`、`s174a.one/p3`；重发布 3 条：
  - `s174r.a.one/p1`：Nats-Stream `S174A`、Nats-Subject `s174a.one`、Nats-Sequence 1、Nats-Last-Sequence 0、`X-S174: first`；
  - `s174r.a.two/p2`：Nats-Subject `s174a.two`、Nats-Sequence 2、Nats-Last-Sequence 0（按精确 subject 而非流上一条）、无用户头；
  - `s174r.a.one/p3`：Nats-Sequence 3、Nats-Last-Sequence 1、无用户头；
  - 均 reply 为空、status 为空；Nats-Time-Stamp 存在且等于对应存储消息（STREAM.MSG.GET）的 time；流messages=3/first=1/last=3。
- **B（S174B，headers_only）**：subjects `s174b.>`、`dest=s174r.b.>`、`headers_only=true`；发布 `s174b.one/hello`（5B，`X-S174: header-only`）与 `s174b.one/worldwide`（9B）；重发布 payload 均为空、Nats-Msg-Size 5→9、Nats-Last-Sequence 0→1、用户头仅首条保留、Nats-Sequence 1/2。
- **C（S174C，src 不匹配）**：subjects `s174c.one`/`s174c.two`、republish `src=s174c.one`→`dest=s174r.c`；发布 `s174c.two/skip` 后 250ms 内无重发布；发布 `s174c.one/after` 交付一条 `after` 且无多余消息；流 messages=2/last=2。
- **D（S174D，非法发布 subject 抑制）**：subjects `s174d.one`、`dest` 含 CRLF 注入 `uno\r\nPUB hijack.subject 8\r\nhijacked!\r\n`；创建成功；发布 `s174d.one/payload` 后 `uno` 与 `hijack.subject` 均无消息（250ms）；消息仍入库（messages=1）。
- **E（S174E，保留目标抑制）**：subjects `s174e.one`、`dest=$JS.API.S174E`；创建成功；发布后 `$JS.API.S174E` 订阅者无消息（250ms）；消息仍入库（messages=1）。
- **F（S174F，空源默认 `>` + dest 尾部 `>`）**：subjects `s174f.foo`/`s174f.bar`、仅 `dest=s174r.f.>`（src 省略归一为 `>`）；发布 `s174f.foo/fx`、`s174f.bar/fy`；重发布 subject 为 `s174r.f.s174f.foo`、`s174r.f.s174f.bar`（上游 fwc 尾部从源 `>` 位置起拼接全部源 tokens），Nats-Subject 分别为 `s174f.foo`/`s174f.bar`、Nats-Sequence 1/2、Nats-Last-Sequence 0/0。
- **G（S174G，映射函数运行期）**：subjects `s174g.*`、republish `src=s174g.*`→`dest=s174r.g.{{right(1,3)}}`；发布 `s174g.abcdef/map` 重发布 subject `s174r.g.def`，Nats-Subject `s174g.abcdef`。
- **H（S174H→S174CAP，跨流捕获）**：流 S174H subjects `s174h.>`、republish `dest=s174cap.>`；流 S174CAP subjects `s174cap.>`；发布 `s174h.one/cap`（`X-S174: from-h`）；`s174cap.>` 观察者收到 subject `s174cap.one`、payload `cap`、Nats-Stream `S174H`、X-S174 `from-h`；S174CAP 状态 messages=1/first=1/last=1，存储消息 subject `s174cap.one`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致；Nats-Time-Stamp 值归一化为与存储消息 time 是否相等（不同进程时间戳必然不同），不比较 RFC3339Nano 小数位格式。
- **托管CI核验**：v0.537.0 原生 Windows `main` run 52939005293、标签 `v0.537.0` run 52939015455 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S174 及全部 582 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、memory stream、raw CREATE/INFO、官方 async-nats 核心订阅与 request；仅验证源 subject 覆盖的 republish 目标变换（literal、通配符、`>` 尾部、`{{right(1,3)}}` 映射函数）、`headers_only`、不匹配 src、非法/保留目标抑制与单跳跨流捕获。
- 未验证/未实现：`STREAM.UPDATE` 切换 republish 的运行期生效；输入 `subject_transform` 与 republish 同时配置（隐式 republish 运行期）、其他映射函数（partition/wildcard/split/slice/left/random/fwc 组合）在 republish 的运行期结果（引擎由 S172 输入变换验证）；同一重发布 subject 同时匹配多个流（候选仍只入库首个匹配流）；其他流对 republish 头中 `Nats-Incr`/`Nats-TTL`/`Nats-Rollup`/`Nats-Msg-Id` 的再次入站处理；republish 目标流的 limits/rollup/interest/WorkQueue；Nats-Request-Info 或状态行头参与 republish；queue 订阅者与随机选择；file 存储、mirror/sources 运行期、集群/leaf/gateway、多账户/tier、typed async-nats 完整路径、慢消费者。
- 未覆盖 S173/S172/S171/S170/S169/S168/S167/S166/S165/S164/S163/S162/S161/S160/S159/S158/S157/S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
