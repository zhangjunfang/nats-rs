# S172 JetStream StreamConfig subject_transform 运行期输入变换

**范围**：v0.535.0。实现 `StreamConfig.subject_transform` 的运行期输入变换（单机 memory stream）：消息经流 subjects 匹配进入流后，按 transform 改写 subject 再存储、进入 interest/rollup/max_per_subject 与消费者信号；核心订阅仍收到原始发布 subject（`republish` 运行期、strict import 变换等见边界）：

- **接入点**：`js_store_message`（唯一消息入库路径）在按原始 subject 找到流后读取 `stream.config.subject_transform` 并调用新增 `js_stream_input_subject`；变换结果作为后续存储、`max_msgs_per_subject`、`allow_rollup_hdrs` 的 subject 匹配、Interest retention 的 `has_interest`、推送消费者信号（`js_push_new_messages`）以及 `STREAM.MSG.GET`/消费者交付的 subject。调用方的 `publish_with_responders` 仍使用原始 subject，因此核心订阅看到的 subject 不变。
- **匹配（`js_transform_subject`，复刻 `subjectTransform.Match`）**：
  - `dest` 为空 → 不创建 transform（Go `NewSubjectTransform` 返回 nil）→ subject 不变；
  - `src` 为空按 `>`；
  - `src == ">" && dest == ">"` → 原样返回；
  - 发布 subject 必须为合法字面量（非空、无 `*`/`>` token）；
  - `src != ">"` 时用 `js_subject_is_subset_match(subject, src)` 判断，不匹配 → subject 不变（Go `Match` 返回 ErrNoTransforms）。
- **`js_transform_tokenized_subject`（复刻 `TransformTokenizedSubject`）**：
  - dest token 若为无函数普通 token：`>` 为 fwc 断点（不写出），其他原样写出；各 dest token 之间写 `.`；
  - `$N`/`{{wildcard(i)}}`：输出源第 i 个 pwc 所对应的发布 token（i 从 1 计，映射到 src token 位置）；
  - `{{partition(n[, i...])}}`：key 为指定源 token 顺序拼接（未指定时全部 token 用 `.` 连接），结果 = FNV-1a 32-bit(`0x811c9dc5`/`0x01000193`) mod n，n=0 → `0`；
  - `{{splitFromLeft(i, p)}}`：从左侧按字节位置 p 拆分 token，插入 `.`（p ≤ 0 或 p ≥ token 长度时原样）；`{{splitFromRight(i, p)}}` 从右侧计 p；
  - `{{sliceFromLeft(i, n)}}`/`{{sliceFromRight(i, n)}}`：按 n 字节分块并以 `.` 连接（余块处理复刻上游循环）；
  - `{{split(i, delim)}}`：按 delim 拆分并依上游空段规则以 `.` 连接（delim 为空时按字符拆分）；
  - `{{left(i, n)}}`/`{{right(i, n)}}`：取前/后 n 字节；
  - `{{random(n)}}`：`fastrand::i32 % n`（n=0 → `0`；随机值不在差分中比较）；
  - dest 末 token 为 `>` 时，额外从源 token 位置 `len(src tokens)-1` 起追加发布 token（以 `.` 连接），复刻上游 fwc 尾部保留；
  - 字节切片，最终以 `String::from_utf8_lossy` 还原（与 Go 可含任意字节的字符串仅在合法 UTF-8 输入下一致）。
- **辅助修改**：`JsMappingFunction` 扩充 `int_arg`/`string_arg` 以支撑运行期；同时修正 `splitFromRight`/`sliceFromRight` 名称匹配的词首大小写位置（`r` 索引 9，原误写为 10；影响 `SplitFromRight`/`SliceFromRight` 等大小写组合的配置校验）。
- **核心订阅/ACK**：发布经 `client.request`（带 reply）→ PubAck 仍按原始入库序返回；`STREAM.INFO`/`MSG.GET` 与消费者交付使用变换后的 subject。

## 1. 业务流程图

```mermaid
flowchart LR
    A["客户端发布 original subject/payload（带 reply）"] --> B{"匹配流 subjects?"}
    B -- "否" --> C["普通核心投递"]
    B -- "是" --> D["按流 subject_transform 计算变换后 subject"]
    D -- "dest 空 / src 不匹配 / 非字面量" --> E["保持 original"]
    D -- "匹配" --> F["TransformTokenizedSubject"]
    E --> G["js_store_message 存储/去重/限额/rollup"]
    F --> G
    G --> H["PubAck 回复（seq）"]
    H --> I["核心订阅收到 original subject"]
    G --> J["消费者信号/交付使用变换后 subject"]
    J --> K["STREAM.MSG.GET 返回变换后 subject"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["publish_client_message"] --> B["按流 subjects 找到目标流"]
    B --> C["js_store_message：读取 stream.config.subject_transform"]
    C --> D["js_stream_input_subject → js_transform_subject"]
    D --> E{"transform 适用?"}
    E -- "是" --> F["js_transform_tokenized_subject(tokens)"]
    E -- "否" --> G["subject 保持不变"]
    F --> H["存储 JsMessage.subject = 变换后 subject"]
    G --> H
    H --> I["max_per_subject / rollup / interest / 消费者信号使用该 subject"]
    I --> J["publish_with_responders 使用 original subject（核心订阅）"]
    I --> K["返回 (stream, seq, stored_subject)"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["PUB/HPUB original subject + payload + reply"] --> Q["流 subjects 匹配"]
    Q --> R["subject_transform {src,dest}"]
    R --> S["发布 token（字面量）"]
    S --> T["匹配 src / 展开 dest token：$N、wildcard、partition、split、slice、left、right、random、fwc 尾部"]
    T --> U["JsMessage{subject=变换后, headers, data}"]
    U --> V["MSG.GET / DIRECT.GET / 消费者交付 subject=变换后"]
    P --> W["PubAck（原始 seq）"]
    P --> X["核心订阅 subject=original"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant K as stream.processJetStreamMsg
    participant T as subjectTransform
    C->>S: PUB original subject + reply
    S->>S: 流 subjects 匹配
    S->>K: 处理消息
    K->>T: Match(original subject)
    T-->>K: 变换后 subject 或 ErrNoTransforms
    K->>K: 使用变换后 subject 存储/限额/rollup/信号
    K-->>C: PubAck
    S-->>C: 核心订阅收到 original subject
    C->>S: STREAM.MSG.GET
    S-->>C: message.subject = 变换后 subject
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant P as publish_client_message
    participant K as js_store_message
    participant T as js_transform_subject
    C->>S: PUB original subject + reply
    S->>P: subject、reply、payload
    P->>K: js_store_message(original)
    K->>T: src/dest/ original tokens
    T-->>K: 变换后 subject
    K->>K: 用变换后 subject 存储/限额/rollup/信号
    K-->>P: (stream, seq, stored_subject)
    P->>P: publish_with_responders(original)
    P-->>C: PubAck
    C->>S: STREAM.MSG.GET（seq）
    S-->>C: message.subject = stored_subject
```

## 6. 上游依据与对应表

| 检查/算法 | nats-server v2.15.4 | nats-rs v0.535.0 |
| --- | --- | --- |
| 接入 | `processJetStreamMsg` 顶部 `mset.itr.Match(subject)`，err 为 nil 才替换 subject | `js_store_message` 在找到流后调用 `js_stream_input_subject` |
| 特殊不变量 | `(src==">"\|\|src=="") && (dest==">"\|\|dest=="")` 返回原 subject；dest 空 → transform nil | 同 |
| 匹配 | 发布 subject 令牌化、`isValidLiteralSubject`、`isSubsetMatch(tokens, src)`（src 空/`>` 匹配所有） | `js_subject_is_subset_match` + 字面量检查 |
| 无函数 dest | `dtokmftypes` 全 NoTransform 时逐 token 写出（`>` 为断点），分隔 `.` | 同 |
| `$N`/wildcard | `$N` 与 `{{wildcard(i)}}` → 源第 i 个 pwc token；越界保护 | 同（词首大小写规则沿用 S168） |
| partition | FNV-1a 32-bit 哈希（key=指定 token 拼接或全部 token 以 `.` 连接），mod n；n=0 → `0` | 同 |
| splitFromLeft/Right | 按字节位置从左/右拆分并插入 `.`；非法位置原样 | 同 |
| sliceFromLeft/Right | 按字节大小分块并以 `.` 连接，余块规则复刻 | 同 |
| split | 按分隔符拆分并按空段规则以 `.` 连接 | 同（空分隔符按字符拆分差异见边界） |
| left/right | 前/后 n 字节 | 同 |
| random | Go `rand.Int32()%n`（n=0 → `0`） | `fastrand::i32 % n`（随机值不比较） |
| fwc 尾部 | dest 末 token 为 `>` 时，从 `len(stoks)-1` 起追加源发布 token | 同 |
| 核心订阅 | 使用原始发布 subject 投递客户端 | `publish_with_responders` 仍传原始 subject |
| republish 运行期 | 存储后按 RePublish 再发布及头/`headers_only` | 未实现（边界） |

## 7. 验证

官方 async-nats 客户端对每个用例：raw CREATE（memory、subjects 前缀 `s172x.>`、对应 `subject_transform`）→ 在 original subject 上核心订阅 → `client.request(original, payload)` 带 reply 发布（等待 PubAck）→ 核心订阅收到 original subject/payload → raw `STREAM.MSG.GET {seq:1}` 读取存储 subject/payload；共 15 个用例：

- `S172A`：`{"src":"s172a.*","dest":"s172a.out"}`，发布 `s172a.one` → 存储/交付 `s172a.out`，核心 `s172a.one`；
- `S172B`：`{"src":"s172b.*.*","dest":"s172b.{{wildcard(2)}}.{{wildcard(1)}}"}`，发布 `s172b.one.two` → `s172b.two.one`；
- `S172C`：`{"src":"s172c.*.*","dest":"s172c.$2.$1"}`，发布 `s172c.alpha.beta` → `s172c.beta.alpha`；
- `S172D`：`{"src":"s172d.*","dest":"s172d.{{partition(4,1)}}"}`，发布 `s172d.key` → `s172d.<FNV-1a("key")%4>`；
- `S172E`：`{"src":"s172e.*.*","dest":"s172e.{{partition(3)}}"}`，发布 `s172e.alpha.beta` → `s172e.<FNV-1a("alpha.beta")%3>`；
- `S172F`：`{{splitFromLeft(1,3)}}`，发布 `s172f.abcdef` → `s172f.abc.def`；
- `S172G`：`{{splitFromRight(1,2)}}`，发布 `s172g.abcdef` → `s172g.abcd.ef`；
- `S172H`：`{{sliceFromLeft(1,2)}}`，发布 `s172h.abcde` → `s172h.ab.cd.e`；
- `S172I`：`{{sliceFromRight(1,2)}}`，发布 `s172i.abcde` → `s172i.a.bc.de`；
- `S172J`：`{{left(1,3)}}`，发布 `s172j.abcde` → `s172j.abc`；
- `S172K`：`{{right(1,3)}}`，发布 `s172k.abcde` → `s172k.cde`；
- `S172L`：`{{split(1,_)}}`，发布 `s172l.ab_cd_ef` → `s172l.ab.cd.ef`；
- `S172M`：`{"src":"s172m.a.>","dest":"s172m.out.>"}`，发布 `s172m.a.x.y` → `s172m.out.x.y`；
- `S172N`：`{"src":"s172n.a.*","dest":"s172n.out"}`，发布 `s172n.b.two`（不匹配 src）→ 原样 `s172n.b.two`；
- `S172O`：`{"src":"s172o.*.*","dest":"s172o.fixed"}`，发布 `s172o.one.two` → `s172o.fixed`。
- **pull consumer 交付**：S172A 上创建 durable `C172A`（`deliver_policy=all`、`ack_policy=explicit`、`replay_policy=instant`），`CONSUMER.MSG.NEXT` 交付 subject `s172a.out`、payload `a1`（参考与候选一致）。
- **1 个 normalized event**（每个用例含 create_error、ack_stream/ack_seq、核心 subject/payload、存储 subject/payload，加 consumer_delivery）与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.535.0 原生 Windows `main` run 52926077423、标签 `v0.535.0` run 52926086340 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S172 及全部 580 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats 核心订阅/request/raw MSG.GET、explicit ACK durable pull consumer；只验证单流匹配与单节点。
- 仅实现**输入** `subject_transform` 运行期；**`republish` 运行期（存储后按 RePublish 变换并附加 Nats-Stream/Nats-Subject/Nats-Sequence/Nats-Time-Stamp/Nats-Last-Sequence/Nats-Msg-Size 头、headers_only）未实现**；strict import 变换未实现。
- 未验证/已知边界：`{{random(n)}}` 运行期使用 `fastrand`（Go `rand.Int32` 不同随机序列，仅格式语义，不差分比较）；非 ASCII 字节切片的 Go 任意字节字符串语义（候选最终 lossy UTF-8）；`split` 空分隔符精确 Go 语义；源 subject 含非法字节；多流同时匹配同一发布 subject（候选只入库首个匹配流）；file 存储、集群/leaf/gateway、多账户/tier、慢消费者、typed async-nats 运行时路径；`STREAM.UPDATE` 后变换配置切换（候选通过 config 读取，需后续差分确认）。
- **测试中发现的既有差异（本轮未修复）**：pull consumer 在 `ack_policy=none` 且 `max_ack_pending=0` 时，候选 `js_max_ack_pending_slots(0)` 返回 0，导致可交付名额为 0 而不交付（参考正常交付）；本轮 S172 消费交付使用 `ack_policy=explicit` 验证，该 ack-none 差异记录为后续修复项。
- 未覆盖 S171/S170/S169/S168/S167/S166/S165/S164/S163/S162/S161/S160/S159/S158/S157/S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
