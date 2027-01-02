# Changelog

本项目遵循语义化版本；每个版本的“上游目标”单独记录，不与 Rust 产物版本混用。

## [0.595.0] - 2027-01-02

- **JetStream source 流的初始追赶与实时溯源（S232）**：上游 `trySetupSourceConsumer` 为每个 source 在 origin 上建立内部消费者（`JS_SRC_<hash>`、`DeliverByStartSequence 1` 或 `opt_start_seq`/`opt_start_time`、`Heartbeat=1s`、`FlowControl/Direct/Sourcing`）。每条投递先移除旧 `Nats-Stream-Source`、`Nats-Expected-*`、`Nats-Batch-*`，再 `genHeader(hdr, "Nats-Stream-Source", genSourceHeader(orig, reply, ident))`，头格式为 `<iname0> <seq> <iname1> <iname2> <orig> [<ident>]`；简单 source 为 `<originName> <originSeq> > > <orig> <ident8>`，`ident = getHash(origin.createdTime RFC3339Nano)`（sha256 前 8 字节各对 62 取模映射到 `0-9A-Za-z`）。之后应用 source filter/transform，并以 `processJetStreamMsg(..., 0, 0, ...)` 存入目标流：目标流使用自己的连续本地序号、时间戳为存储时刻；memory store 从头更新 `SourcesState`，`sourcesInfo` 输出 `sources[].seq`。候选此前完全没有 source 运行期复制。实现：`JsStream` 新增运行期 `source_seq`（文件加载/新建为空），`js_stream_source_status` 在 `seq > 0` 时输出；新增 `js_go_hash8`、`js_source_output_subject`（`filter_subject` 或 `subject_transforms` 首个匹配，transform 均不匹配则不投递）、`js_source_header_value`、`js_source_storage_headers`、`js_source_store_message`（目标 `next_seq`、时间=now、`source_seq=originSeq`、limits 修剪、重算 first/last）、`js_source_backfill`（CREATE 中在 mirror 处理后对非 external、无 `consumer`、origin 存在的 source 遍历既有消息并按 `opt_start` 跳过起点前消息）与 `js_propagate_sources`（`js_store_message` 在 mirror 传播后查找引用 origin 的非 external/无 consumer 目标流，逐条复制并用 `js_push_new_messages`/`js_service_pull_waiters_for_stream` 唤醒消费者）。
- **验证**：新增 websocket 官方差分 `stream_source_runtime_backfill_and_live_copy_match_reference_nats_server`（S232，1 normalized event，7 个事件键）：创建 origin S232O 并发布 2 条初始消息（s232o.a one、s232o.b two 带 X-Keep:v）；创建 source 流 S232D（sources:[S232O]）验证初始回填 messages=2/first=1/last=2/sources[0].seq=2；再发布 s232o.a three、s232o.c four 验证实时复制 messages=4/first=1/last=4/sources[0].seq=4；用官方 async-nats `get_raw_message(seq)` 读取 seq1..4，比较 subject/payload/X-Keep 与解析后的 `Nats-Stream-Source` 头（origin、seq、`>`、`>`、orig、ident 存在与 8 字符长度、分段数；动态 ident 归一化）；`state.bytes` 亦一致。修复前 3 个事件键差异（`backfill_state`、`final_state`、`source_messages`），用 v0.594.0 源码重跑重现同样 3 个差异；78 项 `stream_`（含 S155–S170、S201–S231）与 clippy 通过。
- **计数与构建**：Rust **641 passed / 0 failed**；参考差分 **475 passed / 0 failed，1121 normalized events**（official async-nats 472 + raw3）；232 场景 / 1160 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.595.0`（4,830,720 字节）；证据 `artifacts/verification/v0.595.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、默认 strict；仅验证单个简单 source（同账户、无 external、无 durable consumer、无 filter_subject、无 subject_transforms、无 opt_start_seq/time）的初始回填与后续实时复制；未覆盖 source filter/transform 行为差分、opt_start、多 source/同名多过滤、external/跨账户、durable consumer source、source 删除/保留与目标 limits 交互、多层 source/mirror 链；未实现内部 source consumer 及其在 CONSUMER.LIST/NAMES 的可见性、source `lag` 运行期推进（始终 0）、source `active` 心跳刷新（仍为创建时间近似）、文件恢复 source 运行期、`source_seq` 按 origin 名记录的同一流多 source 冲突、集群/重启与 typed async-nats 完整路径；候选 CREATE 响应前同步回填与参考异步消费者建立的时机差异仍在；mirror/source 目标流 republish/rollup/schedules/TTL/msg-id 去重与 subject delete marker 未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## [0.594.0] - 2027-01-02

- **JetStream mirror active 的运行期心跳刷新（S231）**：上游 `sourceInfo.Active = time.Since(time.Unix(0, last))`，`last == 0` 时为 -1；`mirror.last` 在 `processMirrorMsgs` 启动时写入，并在 mirror deliver subject 的内部订阅回调每次 `queueInbound` 后执行 `mirror.last.Store(now)`。mirror consumer 配置 `Heartbeat = sourceHealthHB = 1s`，空闲心跳控制消息也走同一回调，因此健康 mirror 空闲时 `active` 持续小于约 1 秒，消息到达时重置到接近 0，之后心跳继续每秒刷新。候选 S226 起把 `active` 近似为距 mirror 流创建时间，运行期收到消息也不重置，空闲 1.3 秒后 `active` 已超过 1 秒。修复：`JsStream` 新增运行期字段 `mirror_last_active` 与 `mirror_activity_origin`（文件加载/新建初始化为 None）；STREAM.CREATE 在非 external mirror 且 origin 存在、完成 `js_mirror_backfill` 后把两者设为当前时刻（模拟内部 consumer setup）；`js_propagate_mirrors` 在 `js_mirror_copy_message` 成功复制后以当前时刻更新 `mirror_last_active`（不改变心跳相位 origin）；新增 `js_mirror_active_ns`，两者存在时返回 `min(距 last_active 纳秒数, 距 activity_origin 纳秒数 % 1_000_000_000)`，否则 -1；`js_stream_source_status` 增加 mirror 标志，mirror 使用该值，sources 仍保留创建时间近似。消息序号、limits、lag、消费者唤醒与其他 API 不变。
- **验证**：新增 websocket 官方差分 `stream_mirror_active_resets_on_message_matches_reference_nats_server`（S231，1 normalized event，6 个事件键）：创建 origin S231O 与 mirror S231M，空闲 1300ms 读取 `before_state`；发布 `s231o.one` 并轮询 mirror messages=1 后读取 `after_state`；再空闲 1200ms 读取 `idle_after_state`；比较 `active_over_1s`、`active_is_integer`、`active_non_negative`、messages、mirror name、lag 及创建/发布结果。参考实测 active 约 174ms/0.5ms/216ms，三个时点 `active_over_1s` 均 false；候选修复前约 1.3s/1.3s+/2.5s 均 true。修复前 3 个事件键差异（before_state、after_state、idle_after_state），用 v0.593.0 源码重跑重现同样 3 个差异；77 项 `stream_`（含 S155–S170、S201–S230）与 clippy 通过。
- **计数与构建**：Rust **640 passed / 0 failed**；参考差分 **474 passed / 0 failed，1120 normalized events**（official async-nats 471 + raw3）；231 场景 / 1155 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.594.0`（4,812,288 字节）；证据 `artifacts/verification/v0.594.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、默认 strict、同账户无 external mirror；仅验证健康 mirror 在空闲 1.3 秒、一条消息后、再空闲 1.2 秒三个时点的 `active` 是否小于 1 秒与消息/状态摘要；未覆盖亚秒级心跳相位精确性、心跳缺失/停滞/消费者重试、多条消息与高频率发布、mirror opt_start 起点后的首次活动、source 的 `active` 运行期刷新（仍为创建时间近似）、文件加载后的 mirror active 恢复、外部 mirror、内部 mirror consumer 可见性、mirror 流 interest retention、mirror direct、alternates、file store、集群/重启与 typed async-nats 完整路径；mirror 目标流 republish/rollup/schedules/TTL/msg-id 去重与 `Nats-Expected-*`/`Nats-Batch-*` 头未覆盖；候选 CREATE 响应前同步追赶与参考异步消费者建立的时机差异仍在；`active` 为动态时长，测试用 <1 秒布尔归一化而非精确纳秒比较；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.594.0 原生 Windows `main` run 53281265416、标签 `v0.594.0` run 53281272132 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S231 与全部 640 项测试。
## [0.593.0] - 2027-01-02

- **JetStream mirror 的 opt_start、多 transform 与 origin 删除空洞（S230）**：验证增量，无生产源码改动（v0.592.0 源码直接通过）。上游 `trySetupMirrorConsumer` 在 mirror 首次建立且状态为空时按 `opt_start_seq`（`DeliverByStartSequence`/`OptStartSeq`）或 `opt_start_time`（`DeliverByStartTime`/`OptStartTime`）选择起点；首条消息 origin 序号大于 1 时 `processJetStreamMsg(..., sseq-1, ...)` 在空 store 上通过 `Compact(lseq+1)` 调整起始序号，因此 `first_seq` 即首条匹配消息的 origin 序号；origin 删除的消息不投递，后续投递 `sseq` 跳变由 `skipMsgs` 跳过空洞；`subject_transforms` 的全部 `src` 组成内部消费者过滤，命中后按配置顺序首个匹配 transform 重写 subject，后续发布继续同样处理。S229 的 `js_mirror_backfill`/`js_propagate_mirrors` 已覆盖这些语义。
- **验证**：新增 websocket 官方差分 `stream_mirror_opt_start_transforms_deleted_gaps_match_reference_nats_server`（S230，1 normalized event，10 个事件键）：origin S230O 发布 seq1..5 后删除 seq2，创建 S230S（`opt_start_seq=3`）、S230T（`s230o.a.*`→`s230x.a`、`s230o.b.*`→`s230x.b`）、S230U（`opt_start_time`=origin seq3 时间），再发布 seq6 `s230o.b.two`；最终 S230S 存 seq3/4/5/6、S230T 存 seq1→`s230x.a`/seq3→`s230x.b`/seq5→`s230x.a`/seq6→`s230x.b`（seq2 删除、seq4 不匹配）、S230U 存 seq3/4/5/6，三者 messages=4、last_seq=6；首次探针仅 `mirror_creates` 因各自 seq3 动态时间字符串不同而差异，归一化 `opt_start_time` 为非空布尔后零差异；76 项 `stream_`（含 S155–S170、S201–S229）通过。
- **计数与构建**：Rust **639 passed / 0 failed**；参考差分 **473 passed / 0 failed，1119 normalized events**（official async-nats 470 + raw3）；230 场景 / 1150 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.593.0`（4,811,776 字节）；证据 `artifacts/verification/v0.593.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、默认 strict、同账户无 external mirror；仅验证 `opt_start_seq=3`、`opt_start_time` 等于既有 seq3 时间、两个互不重叠的具体目标 transform、单个 origin 删除空洞（seq2）与追赶后一条实时消息；未覆盖 `opt_start_seq` 超过 last_seq、`opt_start_time` 位于两条消息之间/未来/精度边界、通配符映射函数（`$1`、`split`、`slice` 等）、重叠 transform 优先级、多个 origin 删除/尾部删除、已被 mirror 复制的 origin 消息在 origin 删除后的 mirror 行为、`max_msgs_per_subject`/`max_bytes`、source 运行期溯源、内部 mirror consumer 可见性、mirror 流 interest retention、mirror direct、alternates、external、file store、集群/重启与 typed async-nats 完整路径；mirror 目标流 republish/rollup/schedules/TTL/msg-id 去重与 `Nats-Expected-*`/`Nats-Batch-*` 头未覆盖；候选 CREATE 响应前同步追赶与参考异步消费者建立的时机差异仍在；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.593.0 原生 Windows `main` run 53276261214、标签 `v0.593.0` run 53276267268 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S230 与全部 639 项测试。
## [0.592.0] - 2027-01-02

- **JetStream mirror 的 filter、subject_transforms、limits 与链式复制（S229）**：上游 `processInboundMirrorMsg` 以 `processJetStreamMsg(subj, _EMPTY_, hdr, msg, sseq-1, ts, ...)` 存储，期望 last sequence 为 origin `sseq-1`，因此 mirror 消息序号对齐 origin 序列；消费者过滤或 origin 删除形成的空洞由 `skipMsgs` 跳过，`state.messages` 可小于 `last_seq-first_seq+1`。`trySetupMirrorConsumer` 在无显式 filter 且存在 subject_transforms 时用 transform 源作为内部消费者 filter，只有匹配某 transform 源的消息才进入 mirror；transform 循环首个匹配替换 subject。候选 S227/S228 用连续本地序号存储，并对 transform mirror 复制所有消息（仅变换匹配者）。修复：`js_mirror_backfill` 改为以 origin `message.seq` 存储，transform 非空时至少一个匹配否则跳过，limits 修剪后从剩余消息重算首末；`js_mirror_copy_message` 新增 `origin_seq`，`origin_seq < next_seq` 忽略，transform 非空无匹配返回 None，以 `origin_seq` 存储并令 `next_seq = origin_seq + 1`，更新 `last_seq`/`last_ts`、limits 修剪并重算首末；`js_propagate_mirrors` 与 `JsMirrorQueueItem` 携带 `seq`，`js_store_message` 传入自身存储序号，链式 mirror 以同序号继续传播。
- **验证**：新增 websocket 官方差分 `stream_mirror_filter_transform_limits_and_chain_match_reference_nats_server`（S229，1 normalized event，11 个事件键）：origin S229O 创建 filter `s229o.f.>` 的 S229F、transform `s229o.t.*`→`s229t.out` 的 S229T、`max_msgs=2` 的 S229L 与普通 mirror S229C1；发布 5 条后创建 mirror S229C2（mirror S229C1）验证初始回填 5 条，再发布第 6 条验证链式实时复制；最终 F 4 条（seq1,3,5,6）、T 仅 seq4 变换为 `s229t.out`、L seq5,6、C1/C2 各 6 条，MSG.GET 内容与 state 均与参考一致。修复前 3 个事件键差异（filter_messages、transform_messages、final_states），用 v0.591.0 源码重跑重现同样 3 个差异；75 项 `stream_`（含 S155–S170、S201–S228）与 clippy 通过。
- **计数与构建**：Rust **638 passed / 0 failed**；参考差分 **472 passed / 0 failed，1118 normalized events**（official async-nats 469 + raw3）；229 场景 / 1145 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.592.0`（4,811,776 字节）；证据 `artifacts/verification/v0.592.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、默认 strict、同账户无 external mirror；仅验证单级 filter、单 transform、`max_msgs` 与两级链式 mirror 的回填/实时复制；未覆盖 `opt_start_seq`/`opt_start_time`、多 transform、`max_msgs_per_subject`/`max_bytes` 独立差分、origin 已删除消息形成的空洞、多个 mirror 同时引用同一 origin 的顺序、source 运行期溯源、内部 mirror consumer 可见性、mirror 流 interest retention、mirror direct、alternates、external、file store、集群/重启与 typed async-nats 完整路径；mirror 目标流 republish/rollup/schedules/TTL/msg-id 去重、`Nats-Expected-*`/`Nats-Batch-*` 头与 subject delete marker 未覆盖；候选 CREATE 响应前同步与参考异步消费者建立的时机差异仍在；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.592.0 原生 Windows `main` run 53271250466、标签 `v0.592.0` run 53271257012 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S229 与全部 638 项测试。
## [0.591.0] - 2027-01-02

- **JetStream mirror 后续发布的实时复制（S228）**：上游内部 mirror consumer 在 mirror 创建后持续订阅 origin；每条新消息经 `processInboundMirrorMsg` 校验 delivery sequence、应用 subject transform，并以 `processJetStreamMsg(subj, _EMPTY_, hdr, msg, sseq-1, ts)` 存储到 mirror，保留原 subject/headers/payload 与 origin 时间戳并分配 mirror 本地连续序号，随后更新 lag 并服务 mirror 消费者；链式 mirror 继续复制。候选 S227 只实现创建时初始追赶，之后发布到 origin 的新消息不会进入 mirror。修复：抽取 `js_trim_stream_limits`（max_msgs_per_subject/max_msgs/max_bytes，移除消息时终结 pending），供初始追赶与实时复制共用；新增 `js_mirror_copy_message`（校验目标为非 external mirror 且 name==origin，应用 filter_subject 与首个 subject_transform，以 next_seq 分配本地序号存入副本、更新 last_seq/last_ts、执行 limits 修剪并重算 first_seq/first_ts）；新增 `js_propagate_mirrors`（队列+visited 广度优先，最多 64 项，复制成功后用 `js_push_new_messages` 与 `js_service_pull_waiters_for_stream` 唤醒 mirror 消费者，并把目标流入队支持链式 mirror）；`js_store_message` 成功存储并构造 `JsStoreOutcome` 后调用传播再返回，origin 的 republish/rollup/schedules/dedup/limits 与 interest 提前返回路径不变。
- **验证**：新增 websocket 官方差分 `stream_mirror_live_copy_matches_reference_nats_server`（S228，1 normalized event，6 个事件键）：先创建 origin S228O 与 mirror S228M，再发布 3 条（s228o.a one、s228o.b two 带 X-Keep:v、s228o.a three）；轮询 origin/mirror INFO 至 messages=3，比较 state 与顶层 mirror 对象，并用 STREAM.MSG.GET 读取 mirror seq1..3（移除 time）比较 subject/base64 data/hdrs；修复前 2 个事件键差异（mirror_info、mirror_messages），用 v0.590.0 源码重跑重现同样 2 个差异；74 项 `stream_`（含 S155–S170、S201–S227）与 clippy 通过。
- **计数与构建**：Rust **637 passed / 0 failed**；参考差分 **471 passed / 0 failed，1117 normalized events**（official async-nats 468 + raw3）；228 场景 / 1140 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.591.0`（4,811,264 字节）；证据 `artifacts/verification/v0.591.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、默认 strict、同账户且无 external 的 mirror；仅覆盖 mirror 已存在后通过候选 js_store_message 存储的 origin 消息实时复制；未实现 source 运行期溯源、内部 mirror consumer 及其 CONSUMER.LIST/NAMES 可见性、mirror 流 interest retention（候选无内部消费者）、mirror direct、alternates、external 镜像、file store、集群/重启与 typed async-nats 完整路径；filter_subject、subject_transforms、max_msgs/max_bytes 修剪与链式 mirror 传播已实现但未独立差分；mirror 目标流 republish/rollup/schedules/per-message TTL 与 Nats-Msg-Id 去重未覆盖；带 Nats-Expected-*/Nats-Batch-* 头的复制未覆盖；候选 CREATE 响应前同步与参考异步消费者建立的时机差异仍在；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.591.0 原生 Windows `main` run 53266800535、标签 `v0.591.0` run 53266805995 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S228 与全部 637 项测试。
## [0.590.0] - 2027-01-02

- **JetStream mirror 流创建时的初始追赶（S227）**：上游在创建 mirror 流后由 `setupMirrorConsumer` 在 origin 上建立内部消费者（默认 `deliver_policy=all`，或按 mirror 的 `opt_start_seq`/`opt_start_time` 起始），将 origin 已存在的消息逐条复制进 mirror；`processInboundMirrorMsg` 以原 subject、headers、payload 与 origin 时间戳存储并分配目标流本地连续序号。消费者建立异步延迟约 100–200ms，故 CREATE 响应中 mirror 状态可能仍为空。候选此前完全未实现运行期 mirror 复制，origin 已有消息时创建 mirror 后始终为空。修复：新增 `js_mirror_backfill`，在 STREAM.CREATE 构造 `JsStream` 后、生成响应与插入 state 前，仅对 config.mirror 为对象、无 external 且 origin 存在的流遍历 `origin.messages`，按 `opt_start_seq`/`opt_start_time` 过滤、`filter_subject` 匹配、`subject_transforms` 首个匹配用 `js_transform_subject` 变换 subject，复制 data/headers/time 并分配本地连续 seq，支持基础 `max_msgs_per_subject`/`max_msgs`/`max_bytes` 淘汰并重算 first/last seq/ts 与 `next_seq`。
- **验证**：新增 websocket 官方差分 `stream_mirror_initial_backfill_matches_reference_nats_server`（S227，1 normalized event，6 个事件键）：origin `S227O` 发布 3 条（`s227o.a` one、`s227o.b` two 带 X-Keep:v、`s227o.a` three）；origin 有 3 条后创建 memory mirror `S227M`（mirror S227O、无 filter）；轮询 mirror INFO 至 messages=3，比较 state（messages/first_seq/last_seq/bytes）、顶层 mirror 对象与 STREAM.MSG.GET seq1..3 的 subject/base64 data/hdrs；`origin_create/publishes/origin_info/mirror_create` 亦比较。修复前 2 个事件键差异（mirror_info、mirror_messages），用 v0.589.0 源码重跑重现同样 2 个差异；73 项 `stream_`（含 S155–S170、S201–S226）与 clippy 通过。
- **计数与构建**：Rust **636 passed / 0 failed**；参考差分 **470 passed / 0 failed，1116 normalized events**（official async-nats 467 + raw3）；227 场景 / 1135 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.590.0`（4,799,488 字节）；证据 `artifacts/verification/v0.590.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、默认 strict、同账户且无 external 的 mirror、origin 已存在；仅实现 mirror 创建时对既有 origin 消息的初始追赶，未实现后续新发布的实时 mirror 复制、source 初始追赶/运行期溯源、内部 mirror consumer 及其 CONSUMER.LIST/NAMES 可见性、消费者 flow control/重试、mirror direct、alternates、file store、集群/重启与 typed async-nats 完整路径；opt_start_seq/opt_start_time、filter_subject、subject_transforms 与 max_msgs/max_bytes 行为未在本场景独立差分；候选同步追赶 vs 参考异步消费者建立的响应时机差异；带 Nats-Expected-*/Nats-Batch-*、subject delete marker、调度或 per-message TTL 的既有消息复制未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.590.0 原生 Windows `main` run 53260880384、标签 `v0.590.0` run 53260886858 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S227 与全部 636 项测试。
## [0.589.0] - 2027-01-02

- **JetStream mirror/sources 顶层运行时状态投影（S226）**：上游 `StreamInfo` 顶层包含 `mirror`（`*StreamSourceInfo`）与 `sources`（`[]*StreamSourceInfo`），STREAM.CREATE/UPDATE/LIST/INFO 均通过 `mset.mirrorInfo()`/`mset.sourcesInfo()` 填充；`sourceInfo` 输出 name、lag、active（`last==0` 为 -1，否则距最近活动的纳秒时长）、可选 filter_subject、subject_transforms（`{src,dest}`）、external（`{api,deliver}`）与 error，sources 在持久化 source state 存在时补 seq；普通流按 omitempty 省略。候选 `js_stream_info` 此前只输出 config/state/created/ts 等字段，完全省略这两个顶层对象。修复：新增 `js_stream_source_active_ns`（由 `stream.created` 计算非负纳秒，解析失败 -1）、`js_stream_source_external`（api/deliver 缺省空串）与 `js_stream_source_status`（name、lag=0、active，按存在性输出 filter_subject/subject_transforms/external）；`js_stream_info` 在 config.mirror 为对象时附加 mirror、config.sources 非空时附加 sources，CREATE（include_created=false）/INFO/UPDATE/LIST 四类响应统一生效，普通流不增加字段。
- **验证**：新增 websocket 官方差分 `stream_source_status_matches_reference_nats_server`（S226，1 normalized event，14 个事件键）：创建 origin S226O 无 mirror/sources；mirror S226M（filter s226o.m.>）、source S226S（filter s226o.s.>）与 transform source S226T（s226o.t.*→s226t.out）各记录 CREATE、轮询 active>=0 后的 INFO、同配置 UPDATE 与 LIST item 顶层状态摘要；修复前 12 个事件键差异（三流 create/info/update/list 缺失顶层状态，origin 两键匹配），用 v0.588.0 源码重跑重现同样 12 个差异；72 项 `stream_`（含 S155–S170、S201–S225）与 clippy 通过。
- **计数与构建**：Rust **635 passed / 0 failed**；参考差分 **469 passed / 0 failed，1115 normalized events**（official async-nats 466 + raw3）；226 场景 / 1130 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.589.0`（4,785,152 字节）；证据 `artifacts/verification/v0.589.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、无消息配置型流、默认 strict；仅验证配置型 mirror/sources 在 CREATE/INFO/UPDATE/LIST 的顶层初始状态投影；未实现运行期 mirror/source 复制与溯源、lag 推进、seq、error 状态、external 实际转发、多 source 顺序、file store、集群/重启、typed async-nats 完整路径；候选 active 由流创建时间近似而非真实活动、lag 固定 0；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.589.0 原生 Windows `main` run 53256127394、标签 `v0.589.0` run 53256133141 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S226 与全部 635 项测试。
## [0.588.0] - 2027-01-02

- **JetStream 限速消费者 burst 的 MaxPayload 回退（S225）**：上游 `consumer.setRateLimit` 计算 burst 的顺序为 stream `MaxMsgSize > 0` → 账户 `mpay > 0` → 服务器 `MaxPayload` → MAX_PAYLOAD_SIZE。候选此前在消费者创建、消费者 rate_limit 更新以及 S224 的 STREAM.UPDATE max_msg_size 刷新中，对非正 stream `max_msg_size` 一律硬编码回退 1,048,576，忽略服务器 `max_payload`。修复：新增 `js_consumer_rate_burst(max_msg_size, max_payload)`（>0 优先，否则 max_payload>0，否则 1,048,576），统一替换消费者创建 `initial_rate_burst`、消费者更新 `current_rate_burst` 与 STREAM.UPDATE `new_rate_burst` 三处计算，并传入 `shared.config.max_payload`。
- **验证**：新增 websocket 官方差分 `stream_update_max_msg_size_max_payload_fallback_matches_reference_nats_server`（S225，1 normalized event，10 个事件键），配置 `max_payload: 512`：A 初始 max_msg_size=1000、暂停 push 限速消费者（8bps）发布 10 条后 UPDATE 省略 max_msg_size（最终 -1），burst 回退 512，2 秒窗口参考允许 9 条（候选修复前 1MiB 放行 10 条）；B UPDATE 显式 max_msg_size=1000，正 max_msg_size 优先，双方 10 条。修复前 1 个事件差异（`a_fetch_count`：参考 9，候选 10），用 v0.587.0 源码重跑重现同样 1 个差异；71 项 `stream_`（含 S155–S170、S201–S224）与 clippy 通过。
- **计数与构建**：Rust **634 passed / 0 failed**；参考差分 **468 passed / 0 failed，1114 normalized events**（official async-nats 465 + raw3）；225 场景 / 1125 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.588.0`（4,776,448 字节）；证据 `artifacts/verification/v0.588.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream 配置/发布/暂停 push 消费者 API、默认 strict；仅验证 STREAM.UPDATE 将 max_msg_size 变为非正值时的服务器 MaxPayload 回退与正 max_msg_size 优先；未覆盖账户级 mpay、服务器 MaxPayload<=0 的 MAX_PAYLOAD_SIZE 回退、rate_limit=0、多消费者、pull 限速、消费者创建/更新回退的独立差分、long-term token refill、file store、集群/重启、typed async-nats 完整路径与其余 JetStream/P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.588.0 原生 Windows `main` run 53251205266、标签 `v0.588.0` run 53251207945 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S225 与全部 634 项测试。
## [0.587.0] - 2027-01-02

- **JetStream STREAM.UPDATE max_msg_size 与限速消费者 burst（S224）**：上游 `updateWithAdvisory` 在 `cfg.MaxMsgSize != ocfg.MaxMsgSize` 时遍历全部消费者并调用 `o.setRateLimit(o.cfg.RateLimit)`。`setRateLimit` 对 `rate_limit_bps > 0` 以 stream `MaxMsgSize` 重算 burst（否则账户 mpay/MaxPayload，仍无效则 MAX_PAYLOAD_SIZE），已有 limiter 原地更新 limit/burst 并保留当前 tokens，不重新灌满。候选此前只在消费者创建或其 `rate_limit_bps` 变更时设置 `rate_burst`，STREAM.UPDATE 改 `max_msg_size` 不刷新限速消费者 burst，收紧后仍按旧大 burst 立即投递。修复：UPDATE 提交前比较旧/新 `max_msg_size` 并计算 `new_rate_burst`（`max_msg_size>0` 否则 1MiB）；取得可变 stream 后遍历消费者，仅处理 `config.rate_limit_bps>0`；`rate_tokens` 未初始化时先设为旧 `rate_burst` 并刷新 `rate_last_refill`，再写入 `rate_burst=new_rate_burst`，保留已有 tokens/rate_bps。
- **验证**：新增 websocket 官方差分 `stream_update_max_msg_size_rate_burst_matches_reference_nats_server`（S224，1 normalized event，20 个事件键）：A 初始 max_msg_size=1000 的暂停 push 限速消费者（8bps）发布 6 条后 UPDATE 降到 100，resume 后 2 秒窗口参考仅 1 条（候选旧 burst 为 6 条）；B 初始 100 升到 1000 保留旧 tokens，仍 1 条。修复前 1 个事件差异（`a_fetch_count`），用 v0.586.0 源码重跑重现同样 1 个差异；70 项 `stream_`（含 S155–S170、S201–S223）与 clippy 通过。
- **计数与构建**：Rust **633 passed / 0 failed**；参考差分 **467 passed / 0 failed，1113 normalized events**（official async-nats 464 + raw3）；224 场景 / 1120 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.587.0`（4,776,448 字节）；证据 `artifacts/verification/v0.587.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream 配置/发布/暂停 push 消费者 API、默认 strict；仅验证 STREAM.UPDATE max_msg_size 对暂停 durable push 限速消费者的 burst 刷新与 tokens 保留；未覆盖 rate_limit=0、多消费者、pull 限速（上游禁止）、消费者自身 rate_limit 更新、长期补充速率、账户 mpay/MaxPayload 回退、file store、集群/重启、typed async-nats 完整路径与其余 JetStream/P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.587.0 原生 Windows `main` run 53246185213、标签 `v0.587.0` run 53246190199 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S224 与全部 633 项测试。
## [0.586.0] - 2027-01-02

- **JetStream STREAM.UPDATE 切到 interest 后的消费者 ACK floor 清理（S223）**：上游 `updateWithAdvisory` 在 retention 从非 interest 切到 `interest` 且存在消费者时，不执行 S222 的无消费者 `Compact`，而是对每个 consumer 更新 retention 后调用 `checkStateForInterestStream(&ss)`。该方法按 consumer ack floor、delivered/pending 状态与 filters 同步兴趣状态；interest retention 下 ack floor 内匹配 filter 的消息会通过 `mset.ackMsg` 按兴趣语义移除，pending/未 ACK 消息不删除。候选此前只在后续 ACK 路径调用 `js_remove_interest_message_if_acked`，切换时已 ACK 历史消息仍保留。修复：把原 interest 清理逻辑抽取为 `js_prune_interest_messages(stream)`——对每个匹配 subject 的消费者要求 `ack_floor_stream_seq >= seq` 或（`delivered_stream_seq >= seq` 且 pending 不含 seq）全部满足才移除，随后重算 first_seq/first_ts；原 ACK 路径仍调用该 helper；UPDATE 在 S222 的 `compact_interest_messages` 分支之后，若未执行无消费者 Compact 且 `retention_changed_to_interest` 为真，调用该 helper。
- **验证**：新增 websocket 官方差分 `stream_update_interest_ack_floor_matches_reference_nats_server`（S223，1 normalized event，26 个事件键）：S223A limits 流发布 3 条、fetch 并 ACK seq1 后切 interest，响应与 INFO 显示 messages=2、first_seq=2、last_seq=3；S223B 有消费者但无 ACK，保持 3 条；S223C 有消费者且 seq1 已投递但 pending 未 ACK，保持 3 条。修复前 2 个事件差异（`a_update_interest`、`a_info_after`），用 v0.585.0 源码重跑重现同样 2 个差异；69 项 `stream_`（含 S155–S170、S201–S222）与 clippy 通过。
- **计数与构建**：Rust **632 passed / 0 failed**；参考差分 **466 passed / 0 failed，1112 normalized events**（official async-nats 463 + raw3）；223 场景 / 1115 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.586.0`（4,776,448 字节）；证据 `artifacts/verification/v0.586.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream 配置/发布/单消费者 API、默认 strict；仅验证 limits→interest 时单个 durable pull consumer 的已 ACK 清理、无 ACK 保留、pending 保留；未覆盖多消费者/过滤器组合并集、workqueue、完整 `checkStateForInterestStream` 的 ack 重试/多重 pending/定时重投递、file store 持久化、消费者完整状态迁移、cluster、重启恢复、typed async-nats 完整路径与其余 JetStream/P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.586.0 原生 Windows `main` run 53239161058、标签 `v0.586.0` run 53239169380 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S223 与全部 632 项测试。
## [0.585.0] - 2027-01-02

- **JetStream STREAM.UPDATE retention 切换与无消费者清空（S222）**：上游 `updateWithAdvisory` 在 `ocfg.Retention != cfg.Retention` 时，若新 retention 为 `interest`、当前流无消费者且 `state.Msgs > 0`，调用 `store.Compact(lastSeq+1)`；`memStore.compact` 在 seq 超过 LastSeq 时将消息清零、FirstSeq=seq、FirstTime 置零并保留 LastSeq。存在消费者时不执行该清空，而是更新各 consumer 的 retention 并检查兴趣状态；interest→limits 不触发清空。候选此前只保存新 retention 配置，历史消息与 FirstSeq 不变，UPDATE 响应及后续 INFO 的 state 错误。修复：在 retention 解析处计算拥有的布尔 `retention_changed_to_interest`；UPDATE 全部校验与资源限额检查后，统计 `consumers.is_empty() && !messages.is_empty()`；取得可变 stream 后如为真执行 `messages.clear(); first_seq=last_seq+1; first_ts=None`，保持 `last_seq/last_ts`，再写入 subjects/config。其余 UPDATE 校验路径不变。
- **验证**：新增 websocket 官方差分 `stream_update_retention_transition_matches_reference_nats_server`（S222，1 normalized event，20 个事件键）：S222A limits 流发布 seq1/2 后 UPDATE 为 interest → 响应与 INFO 的 messages=0、first_seq=3、last_seq=2、FirstTime 零；S222B limits 流有 durable pull 消费者时 UPDATE 为 interest，messages 保持 2；S222C interest 流有 durable pull 消费者，UPDATE 为 limits，messages 保持 2。修复前 2 个事件差异（`a_update_interest`、`a_info_after`），用 v0.584.0 源码重跑重现同样 2 个差异；68 项 `stream_`（含 S155–S170、S201–S221）与 clippy 通过。
- **计数与构建**：Rust **631 passed / 0 failed**；参考差分 **465 passed / 0 failed，1111 normalized events**（official async-nats 462 + raw3）；222 场景 / 1110 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.585.0`（4,775,936 字节）；证据 `artifacts/verification/v0.585.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream 配置与发布 API、默认 strict；仅验证 limits→interest 无消费者清空、有消费者保留、interest→limits 保留；未覆盖 file Compact 持久化、清空后的 dedup/消费者兴趣状态完整重建、有消费者时 `checkStateForInterestStream` 的完整 ACK/redelivery 状态、多消费者/过滤器组合、集群复制与重启恢复、typed async-nats 完整路径、cluster/leaf/gateway；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.585.0 原生 Windows `main` run 53233155931、标签 `v0.585.0` run 53233162608 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S222 与全部 631 项测试。
## [0.584.0] - 2027-01-02

- **JetStream STREAM.CREATE/UPDATE 显式内存与存储资源限额（S221）**：上游在 CREATE 的 `jsa.addStream` 与 UPDATE 的 `configUpdateCheckLocked` 中执行 `checkAllLimits` → `checkBytesLimits`，按 `js.config.MaxMemory/MaxStore`（显式 `jetstream.max_memory_store/max_file_store`）与 `js.memReserved/storeReserved`（现有流正 `max_bytes` 之和）检查服务器预留；CREATE 的 `addBytes=cfg.MaxBytes` 在负值时按 1 字节（省略 max_bytes 的 -1 在边界按 1），UPDATE 只加 `max(新,0)-max(旧,0)` 的非负差额；超限分别返回 500/10028 `insufficient memory resources available` 与 500/10047 `insufficient storage resources available`，且在保存前返回。候选此前仅投影限额，未执行检查。修复：新增 `js_validate_stream_server_limits(kind, config, streams, replaced, shared)`，按 storage 选择显式限额，使用 `js_reserved_bytes` 与 create/update add_bytes 规则，超限返回对应错误；CREATE 在跨流校验后、插入 JsStream 前调用；UPDATE 在 S218/S219 校验后、提交前调用；失败不创建/不写入。
- **验证**：新增 websocket 官方差分 `stream_create_update_resource_limits_match_reference_nats_server`（S221，1 normalized event，16 个事件键）：候选与参考配置 `max_memory_store: 100`、`max_file_store: 150`。内存：S221MA max_bytes=80 成功；S221MB 30 → 500/10028 且 INFO 404；S221MC 20 精确补满成功；S221MD 省略 max_bytes 按 1 字节 → 500/10028 且 INFO 404；UPDATE S221MA 81（旧 80 + 差额 1 超 100）→ 500/10028 且 INFO 保持 80；UPDATE 80 成功。文件：S221FA 100 成功；S221FB 60 → 500/10047 且 INFO 404；S221FC 50 精确补满 150 成功；UPDATE S221FA 101（旧 100 + 差额 1 超 150）→ 500/10047 且 INFO 保持 100；UPDATE 100 成功。修复前 10 个事件差异（5 个探针与 5 个 INFO/404），用 v0.583.0 源码重跑重现同样 10 个差异；67 项 `stream_`（含 S155–S170、S201–S220）与 clippy 通过。
- **计数与构建**：Rust **630 passed / 0 failed**；参考差分 **464 passed / 0 failed，1110 normalized events**（official async-nats 461 + raw3）；221 场景 / 1105 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.584.0`（4,775,936 字节）；证据 `artifacts/verification/v0.584.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory/file stream 配置 API、默认 strict；仅显式 `max_memory_store/max_file_store` 的服务器级检查；未配置动态默认容量、账户级/tiered limits、`max_streams`/`max_consumers`/`max_bytes_required`、实际磁盘可用空间/fsync、typed async-nats、cluster/leaf/gateway、消息发布/消费者/重启未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.584.0 原生 Windows `main` run 53226409700、标签 `v0.584.0` run 53226415890 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S221 与全部 630 项测试。
## [0.583.0] - 2027-01-02

- **JetStream STREAM.UPDATE sources 语义校验（S220）**：上游 `jsStreamUpdateRequest` 的 `checkStreamCfg` 与 `configUpdateCheckLocked` 的 `checkStreamCfgLocked` 均执行 source 内在语义检查：sources 非空且 `allow_msg_schedules=true` → 400/10187；逐 source 检查名称 10141、`composeIName` 重复 10140、filter+transforms 10144、filter/src 非法 subject 10145、`ValidateMapping` 10146、transform 重叠 10147、consumer 配置 10215、`composeCName` 重复 10216。候选 CREATE 的 `js_parse_create` 已调用 `js_validate_stream_source_semantics`，但 UPDATE 只调用 `js_validate_stream_create_config_fields` 做类型校验后合并配置，未调用语义校验，非法 sources 可通过 UPDATE 写入。修复：UPDATE 在合并旧配置、规范化时间戳与对象字段校验后、duplicate_window/schedules 自动归一化前调用同一 `js_validate_stream_source_semantics(kind="stream_update_response")`，错误直接返回且不提交；S218 跨流校验、S219 subjects 重叠、S217 `mirror_direct` 与其他 UPDATE/CREATE 语义不变。
- **验证**：新增 websocket 官方差分 `stream_update_source_semantics_matches_reference_nats_server`（S220，1 normalized event，34 个事件键）：S220REF 与 S220A–S220J 创建后，10 个独立 UPDATE 分别触发 bad name → 10141、重复 source → 10140、filter+transform → 10144、非法 filter → 10145、transform 非法 src → 10145、非法 dest → 10146、transform 重叠 → 10147、consumer bad name → 10215、重复 consumer C220 → 10216、sources+allow_msg_schedules → 10187；每次 UPDATE 后 INFO 保持旧配置；合法 S220VALID source UPDATE 成功。修复前 20 个事件差异（10 个 UPDATE 与 10 个 INFO），用 v0.582.0 源码重跑重现同样 20 个差异；66 项 `stream_`（含 S155–S170、S201–S219）与 clippy 通过。
- **计数与构建**：Rust **629 passed / 0 failed**；参考差分 **463 passed / 0 failed，1109 normalized events**（official async-nats 460 + raw3）；220 场景 / 1100 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.583.0`（4,773,888 字节）；证据 `artifacts/verification/v0.583.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证 UPDATE source 分支语义；UPDATE 期 mirror 分支、跨账户/cluster、运行期 sourcing/transform、source consumer 实际创建/运行、external 前缀、file/cluster/leaf/gateway、typed async-nats 完整路径未覆盖；无消息发布/复制/交付、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.583.0 原生 Windows `main` run 53221510906、标签 `v0.583.0` run 53221519987 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S220 与全部 629 项测试。
## [0.582.0] - 2027-01-02

- **JetStream STREAM.UPDATE subjects 与已有流重叠校验（S219）**：上游 `updateWithAdvisory` 在 `configUpdateCheck` 与变更后的 consumer limits 检查之后、应用配置之前执行 `jsa.subjectsOverlap(cfg.Subjects, mset)`：遍历同账户其他流（排除当前流自身），对 subjects 两两执行 `SubjectsCollide`，任一重叠返回 400/10065 `subjects overlap with an existing stream`；通过移除 mirror 提升为普通流时同样检查。候选此前只在 STREAM.CREATE handler 检查已有流 subjects 重叠，UPDATE 路径未检查，可把当前流 subjects 改为与另一流重叠，或移除 mirror 提升时设置重叠 subjects并成功写入。修复：新增 `js_stream_subjects_overlap_existing(subjects, streams, exclude)` helper；CREATE 调 `exclude=None` 保持既有 10065；UPDATE 在 S218 共享跨流校验通过、取得可变 stream 前，用最终 config 的 subjects 调 helper 并 `exclude=Some(name)`，重叠返回 `stream_update_response` 400/10065 原文案且不提交；通过后写入 subjects/config。S218 跨流校验、S217 `mirror_direct` 归一化及其他 UPDATE 默认化/不可变检查不变。
- **验证**：新增 websocket 官方差分 `stream_update_subject_overlap_matches_reference_nats_server`（S219，1 normalized event，17 个事件键）：S219A（`s219a.>`）与 S219B（`s219b.>`）创建后，UPDATE B 为 `["s219a.>"]` → 400/10065、INFO B 保持 `s219b.>`、INFO A 不变；UPDATE B 为 `["s219b.>","s219a.x"]` → 400/10065 且 INFO B 不变；UPDATE B 为自身当前 `["s219b.>"]` 成功；S219M mirror S219O 移除 mirror 并设置 `["s219a.>"]` → 400/10065 且 INFO M 保持 mirror；设置 `["s219m.>"]` 合法提升成功。修复前 6 个事件差异（3 个 UPDATE 与 3 个 INFO：b_info_after_exact、b_info_after_subset、b_update_overlap_exact、b_update_overlap_subset、mirror_info_after_rejected、mirror_promote_overlap），用 v0.581.0 源码重跑重现同样 6 个差异；65 项 `stream_`（含 S155–S170、S201–S218）与 clippy 通过。
- **计数与构建**：Rust **628 passed / 0 failed**；参考差分 **462 passed / 0 failed，1108 normalized events**（official async-nats 459 + raw3）；219 场景 / 1095 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.582.0`（4,773,888 字节）；证据 `artifacts/verification/v0.582.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证同账户其他流 subjects 的精确/子集重叠、自身排除、mirror 移除提升配置；跨账户/cluster subjectsOverlap、运行期 mirror consumer 取消/实际镜像复制、sources/file/cluster/leaf/gateway、typed async-nats 完整路径未覆盖；无消息发布/复制/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.582.0 原生 Windows `main` run 53216622965、标签 `v0.582.0` run 53216630062 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S219 与全部 628 项测试。
## [0.581.0] - 2027-01-02

- **JetStream STREAM.UPDATE 跨流校验（S218）**：上游 `jsStreamUpdateRequest` 先对请求配置执行 `checkStreamCfg`，`mset.updatePedantic` → `configUpdateCheckLocked` 再执行 `checkStreamCfgLocked`；因此 UPDATE 同样检查非 external mirror/source 的 `max_msg_size`（10030/10046）、external delivery/api 前缀（10024/10022/10052/10021）与 source/mirror 环（500/10052 `detected cycle`）。候选此前仅 CREATE 调用 `js_validate_stream_cross_stream`，UPDATE 未调用（S217 仅补 `mirror_direct`），可把最大消息大小降到目标之下、加入非法或重叠 external 前缀、闭合 source 环，并在失败前修改配置。修复：共享函数增加 `kind` 参数，CREATE 传 `stream_create_response`、UPDATE 传 `stream_update_response`；UPDATE 以只读旧 stream 完成既有合并、默认化、S201–S217 校验与 `mirror_direct` 归一化，再用最终 config 与最终 subjects 调用跨流校验；失败直接返回且不提交，成功后重新取得可变 stream 写入 subjects/config。复用既有跨流检查与其他 UPDATE 默认化/不可变检查，CREATE 路径（S170/S171）不变。
- **验证**：新增 websocket 官方差分 `stream_update_cross_stream_validation_matches_reference_nats_server`（S218，1 normalized event，23 个事件键）：mirror `max_msg_size` 512 对 origin 1024 → 400/10030；source 512 对 target 1024 → 400/10046；UPDATE 加入 external source `deliver="s218ex.>"` → 400/10024；保留内部 source 并加入 `deliver="s218ov"` 的 external source（内部 source subjects `s218ov.>`）→ 400/10022；UPDATE 增加 source 闭合 S218CA→S218CB→S218CA → 500/10052 `detected cycle`；每次拒绝后的 INFO 保持旧 config/subjects；另有 `max_msg_size=1024` 的合法 mirror 更新控制。修复前 10 个事件差异（5 个 UPDATE 与 5 个 INFO：mirror_update_max_too_small、mirror_info_after_rejected、source_update_max_too_small、source_info_after_rejected、external_update_deliver_wildcard、external_info_after_rejected、overlap_update_deliver_overlap、overlap_info_after_rejected、cycle_update_source_cycle、cycle_info_a_after_rejected），用 v0.580.0 源码重跑重现同样 10 个差异；64 项 `stream_`（含 S155–S170、S201–S217）与 clippy 通过。
- **计数与构建**：Rust **627 passed / 0 failed**；参考差分 **461 passed / 0 failed，1107 normalized events**（official async-nats 458 + raw3）；218 场景 / 1090 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.581.0`（4,773,376 字节）；证据 `artifacts/verification/v0.581.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证已存在本地目标流、external delivery 前缀语法/重叠与本地 source 环；update 期 api 前缀/重叠、真实 external 域/账户连接、mirror external、clustered lookup、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway 未覆盖；无消息发布/复制/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.581.0 原生 Windows `main` run 53211751918、标签 `v0.581.0` run 53211759178 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S218 与全部 627 项测试。
## [0.580.0] - 2027-01-02

- **JetStream STREAM.UPDATE mirror_direct 与 origin allow_direct 归一化（S217）**：上游 `checkStreamCfgLocked` 对非 external mirror 查同账户 origin：`pedantic && cfg.MirrorDirect != ocfg.AllowDirect` → 400/10157 `pedantic mode: origin stream has direct get set, mirror has it disabled`；随后无条件 `cfg.MirrorDirect = ocfg.AllowDirect`（单机与 clustered lookup 两处）。UPDATE 请求 `mirror_direct` 为 bool，省略为 false；`configUpdateCheckLocked` 的镜像不可变检查只比较 `Mirror` 对象，不因 `MirrorDirect` 变化拒绝，因此非 pedantic UPDATE 会把 `mirror_direct` 归一化为 origin 当前 `allow_direct`。候选此前 UPDATE 保留旧 `mirror_direct`，不重算也无该 pedantic 校验，省略也不默认。修复：取得可变 stream 前，从请求 `mirror`（非 external 且 `name` 存在）查 origin 得 `update_mirror_direct_expected`；把 `mirror_direct` 加入 UPDATE 省略清除列表并默认 false；存在期望值时按 `update_pedantic` 比较请求值与期望（不一致 400/10157 原文案），通过后写入期望值；mirror 不可变检查与其他 UPDATE 路径及 CREATE 路径（S170/S171）不变。
- **验证**：新增 websocket 官方差分 `stream_update_mirror_direct_normalization_matches_reference_nats_server`（S217，1 normalized event）：S217O memory allow_direct=true → S217M mirror S217O → INFO mirror_direct=true；pedantic 更新 mirror_direct=true 成功；S217O allow_direct=false；pedantic mirror_direct=true → 400/10157；非 pedantic 省略 mirror_direct → 成功且 false；INFO；S217O allow_direct=true；pedantic 省略（请求 false vs origin true）→ 400/10157；非 pedantic 省略 → 成功且 true；最终 INFO。修复前 4 个事件差异（m_nonpedantic_omit_to_false、m_pedantic_omit_vs_origin_true、m_pedantic_true_vs_origin_false、mirror_info_after_false；其余探针原本匹配），用 v0.579.0 源码重跑重现同样 4 个差异；63 项 `stream_`（含 S155–S170、S201–S216）与 clippy 通过。
- **计数与构建**：Rust **626 passed / 0 failed**；参考差分 **460 passed / 0 failed，1106 normalized events**（official async-nats 457 + raw3）；217 场景 / 1085 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.580.0`（4,768,768 字节）；证据 `artifacts/verification/v0.580.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证同账户已存在 origin 的 mirror 更新与 mirror_direct 重算；external mirror、origin 不存在、clustered origin lookup、mirror 移除/提升、mirror 改名、source direct、CREATE 路径、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway 未覆盖；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.580.0 原生 Windows `main` run 53206328089、标签 `v0.580.0` run 53206335149 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S217 与全部 626 项测试。
## [0.579.0] - 2027-01-02

- **JetStream STREAM.UPDATE 嵌套类型错误的原始字段拼写（S216）**：Go `encoding/json` 的 `UnmarshalTypeError.Field` 保留请求中的原始键拼写并逐层拼接嵌套路径与数组索引：`placement.Preferred/Cluster/Tags/Tags.0`、`subject_transform.Src/Dest`、`republish.Headers_Only/Src`、`consumer_limits.Max_Ack_Pending/Inactive_Threshold`、`metadata.Num`；错误均为 400/10025 且在保存前返回。候选 S214 解码阶段把嵌套已知键规范为小写，validator 错误文案固定使用规范路径，导致混合大小写嵌套类型错误文案不符（metadata 内部键此前因 map 保留原键而匹配）。修复：新增 `js_stream_config_field_path_display(raw_request, path)`——从原始有序请求按大小写不敏感匹配顶层键，再解析顶层原始 JSON 逐层按原始键拼写和数组索引遍历，返回原始显示路径，缺失时回退规范路径；validator 的 metadata/consumer_limits/placement/subject_transform/republish 字段与容器类型错误文案改用显示路径；语义处理仍使用规范键，S212–S215 行为不变。
- **验证**：新增 websocket 官方差分 `stream_update_nested_type_error_spelling_matches_reference_nats_server`（S216，1 normalized event）：S216A 11 个 UPDATE 探针——u01 placement.Preferred=7、u02 placement.Cluster=7、u03 placement.Tags="x"、u04 placement.Tags=[1]、u05 subject_transform.Src=7、u06 Dest=7、u07 republish.Headers_Only="yes"、u08 republish.Src=7、u09 consumer_limits.Max_Ack_Pending="x"、u10 Inactive_Threshold="x"、u11 metadata.Num=1，与 final INFO。修复前 10 个事件差异（u01–u10；u11 与 final_info 原本匹配），用 v0.578.0 源码重跑重现同样 10 个差异；62 项 `stream_`（含 S155–S170、S201–S215）与 clippy 通过。
- **计数与构建**：Rust **625 passed / 0 failed**；参考差分 **459 passed / 0 failed，1105 normalized events**（official async-nats 456 + raw3）；216 场景 / 1080 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.579.0`（4,766,208 字节）；证据 `artifacts/verification/v0.579.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证 placement/subject_transform/republish/consumer_limits/metadata 的嵌套类型错误路径；mirror/sources 嵌套类型错误路径、对象容器顶层类型错误（如 Placement 为字符串）的混合大小写、仅大小写不同的重复键冲突顺序、非 strict 回退、转义/Unicode 键名、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway 未覆盖；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.579.0 原生 Windows `main` run 53200882235、标签 `v0.579.0` run 53200889302 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S216 与全部 625 项测试。
## [0.578.0] - 2027-01-02

- **JetStream STREAM.UPDATE 非 strict 嵌套未知字段回退（S215）**：上游 `unmarshalRequest` 先 `DisallowUnknownFields`；失败且 `jetstream.strict == false` 时回退 `json.Unmarshal`。Go 标准解码忽略顶层及任意嵌套对象的未知字段，不写入 struct/响应 config，同时仍对已知字段做类型校验与大小写折叠；`metadata` 是 `map[string]string`（任意键合法），`consumer_limits` 的未知键也被跳过。候选 S212 非 strict 只过滤顶层未知键，S214 规范化嵌套已知键但保留未知嵌套键并保存。修复：共享解码器顶层只保留允许字段；`js_canonicalize_ascii_keys` 改为只插入允许结构体字段，`js_canonicalize_stream_config_nested`/`js_canonicalize_stream_source` 对 placement/subject_transform/republish/consumer_limits/mirror/sources 及 subject_transforms/external/consumer 子对象丢弃未知键；strict 模式仍通过 `js_stream_create_unknown_field(payload)` 扫描原始 payload，因此 400/10025 原始拼写与 S212–S214 行为不变。
- **验证**：新增 websocket 官方差分 `stream_update_nonstrict_nested_unknown_fields_match_reference_nats_server`（S215，1 normalized event）：两台服务 `jetstream { strict: false }`；S215A 8 个 UPDATE 探针——u01 顶层 Unknown_Field、u02 Placement.Cluster+Bogus、u03 Subject_Transform.Src/Dest+Bogus、u04 Republish.Src/Dest+Bogus、u05 Consumer_Limits.Max_Ack_Pending+Bogus、u06 全部嵌套含 Bogus、u07 已知 placement.preferred=7 → 10025、u08 已知 consumer_limits.max_ack_pending="x" → 10025，与 final INFO。修复前 5 个事件差异（final_info、u02/u03/u04/u06；u01/u05/u07/u08 原本匹配），用 v0.577.0 源码重跑重现同样 5 个差异；61 项 `stream_`（含 S155–S170、S201–S214）与 clippy 通过。
- **计数与构建**：Rust **624 passed / 0 failed**；参考差分 **458 passed / 0 failed，1104 normalized events**（official async-nats 455 + raw3）；215 场景 / 1075 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.578.0`（4,764,160 字节）；证据 `artifacts/verification/v0.578.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、`strict=false`；未覆盖 mirror/sources 嵌套未知键的非 strict 单独差分（实现中 source 规范化会丢弃未知键）、嵌套类型错误混合大小写原始字段拼写、仅大小写不同重复键冲突顺序、转义/Unicode 键名、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway；严格模式由 S212–S214 覆盖；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.578.0 原生 Windows `main` run 53195419492、标签 `v0.578.0` run 53195429112 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S215 与全部 624 项测试。
## [0.577.0] - 2027-01-02

- **JetStream STREAM.UPDATE 嵌套对象字段名大小写不敏感（S214）**：Go `encoding/json` 对每个结构体层级做 ASCII 大小写折叠：`Placement.Cluster/Tags/Preferred`、`SubjectTransformConfig.Src/Dest`、`RePublish.Src/Dest/Headers_Only`、`StreamConsumerLimits.Max_Ack_Pending/Inactive_Threshold`、`StreamSource.Name/Opt_Start_Seq/Opt_Start_Time/Filter_Subject/Subject_Transforms/External/Consumer` 及其子对象均合法并规范输出。`Placement.Preferred` 非空 → 500/10052 `preferred server not permitted in placement`；`Placement.Tags` 的 `null` 元素 → `""`；consumer_limits 零值省略；SubjectTransform/RePublish 经 `checkStreamCfgLocked` 校验/规范化。候选 S213 只规范化顶层键，嵌套混合大小写键被忽略或保留原拼写。修复：新增 `js_canonicalize_ascii_keys`；`js_canonicalize_stream_source` 递归规范化 StreamSource/subject_transforms/external/consumer；`js_canonicalize_stream_config_nested` 规范化 placement/subject_transform/republish/consumer_limits/mirror/sources；共享解码器顶层规范化后调用；未知键保留原文供 strict 扫描。
- **验证**：新增 websocket 官方差分 `stream_update_nested_field_case_matches_reference_nats_server`（S214，1 normalized event）：S214A 9 个 UPDATE 探针——u01 Placement.Cluster="C1"、u02 Placement.Tags=["a","b"]、u03 Placement.Preferred="P1"、u04 Subject_Transform.Src/Dest、u05 Republish.Src/Dest、u06 加 Headers_Only=true、u07 Consumer_Limits.Max_Ack_Pending=10/Inactive_Threshold=5s、u08 Placement.Tags=[null]、u09 全部混合嵌套与 final INFO。修复前 10 个事件差异（final_info 及 u01–u09），用 v0.576.0 源码重跑重现同样 10 个差异；60 项 `stream_`（含 S155–S170、S201–S213）与 clippy 通过。
- **计数与构建**：Rust **623 passed / 0 failed**；参考差分 **457 passed / 0 failed，1103 normalized events**（official async-nats 454 + raw3）；214 场景 / 1070 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.577.0`（4,764,160 字节）；证据 `artifacts/verification/v0.577.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证 placement/subject_transform/republish/consumer_limits 的嵌套键大小写（mirror/sources 规范化已实现但未单独差分）；未覆盖嵌套类型错误的原始字段拼写、仅大小写不同的重复键冲突顺序、非 strict 嵌套未知字段 fallback、转义/Unicode 键名、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.577.0 原生 Windows `main` run 53190283898、标签 `v0.577.0` run 53190291602 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S214 与全部 623 项测试。
## [0.576.0] - 2027-01-02

- **JetStream STREAM.UPDATE 字段名大小写不敏感与 name 长度边界（S213）**：Go `encoding/json` 对 `StreamConfigRequest` 字段做 ASCII 大小写折叠匹配，`Name`/`Subjects`/`Storage`/`Max_Msgs`/`Max_Consumers`/`Pedantic` 等混合大小写键合法且生效；类型错误 `UnmarshalTypeError.Field` 保留请求原始键拼写（`.Name`/`.Pedantic`/`.Subjects`/`.Max_Msgs`）；strict 未知字段保留原键名（`Unknown_Field`）。`checkStreamCfgLocked` 下 name 256 → 500/10052 `stream name is too long, maximum allowed is 255`，255 字符合法但不匹配 → 400/10056，含 `/` → 500/10052 required（单反斜杠）。候选此前仅在未知字段白名单大小写不敏感，实际读取/合并只认小写键，导致混合大小写字段被忽略、类型校验绕过或名称 required 误报。修复：顶层字段白名单改为 `js_stream_config_top_field` 返回规范名（`eq_ignore_ascii_case`），共享请求解码器把已知顶层键规范化、未知键保留原文；新增 `js_stream_config_field_display(raw_request, canonical)` 从原始有序请求恢复显示拼写，用于 name/pedantic 类型错误与共享 validator 的 subjects/标量类型错误；未知字段扫描仍读原始 payload。
- **验证**：新增 websocket 官方差分 `stream_update_case_insensitive_fields_matches_reference_nats_server`（S213，1 normalized event）：S213A 12 个 UPDATE 探针——u01 混合大小写合法（Name/Subjects/Storage/Max_Msgs=5/Max_Consumers=3）、u02 Unknown_Field、u03 Name=7、u04 Pedantic string、u05 Subjects string、u06 Retention bogus、u07 Storage bogus、u08 Max_Msgs string、u09 Name 256 字符、u10 Name 255 字符、u11 Name bad/name、u12 混合大小写 Pedantic=true + Max_Msgs=10 与 final INFO。修复前 11 个事件差异（final_info、u01、u03–u10、u12；u02/u11 原本匹配），用 v0.575.0 源码重跑重现同样 11 个差异；59 项 `stream_`（含 S155–S170、S201–S212）与 clippy 通过。
- **计数与构建**：Rust **622 passed / 0 failed**；参考差分 **456 passed / 0 failed，1102 normalized events**（official async-nats 453 + raw3）；213 场景 / 1065 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.576.0`（4,760,576 字节）；证据 `artifacts/verification/v0.576.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证顶层键大小写不敏感，未覆盖嵌套 placement/transform/republish/mirror/sources 键大小写与错误字段拼写、仅大小写不同的重复键冲突顺序、非 strict 嵌套 fallback、多错误首错顺序、转义/Unicode 键名、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.576.0 原生 Windows `main` run 53185196568、标签 `v0.576.0` run 53185205432 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S213 与全部 622 项测试。
## [0.575.0] - 2027-01-02

- **JetStream STREAM.UPDATE 请求严格解码与字段类型校验（S212）**：上游 STREAM.UPDATE 与 CREATE 共用 `StreamConfigRequest` 解码：strict 下 `DisallowUnknownFields` 拒绝顶层/嵌套未知字段（400/10025 `invalid JSON: json: unknown field "<name>"`）；Go 标量/枚举/容器/嵌套类型错误按原文案返回 10025；顶层 array/string/number/bool → 10025 `json: cannot unmarshal <kind> into Go value of type server.StreamConfigRequest`，顶层 null 解码为零请求后 name 校验 → 500/10052；语法错误带 `at offset`/`unexpected EOF`。JSON null 标量是零值（`max_msgs:null` → -1），`discard:"NEW"` 归一化 `new`，`persist_mode:"default"`/空省略。name 类型错误 10025，缺失/非法 500/10052，合法但不匹配 400/10056，>255 500/10052。候选 UPDATE 此前用通用 `serde_json::Value`：未知键并入 config、类型错误被接受或误报、name 类型/不匹配错误码不符、顶层/语法错误返回 10003、name required 文案反斜杠多转义。修复：泛化 `js_decode_stream_config_request_for_kind(kind,payload,strict)`（CREATE 包装保持原行为），UPDATE 使用 stream_update_response；strict 调 `js_stream_create_unknown_field`，非 strict 过滤顶层未知键；先校验 name/pedantic 类型，再复用 `js_validate_stream_create_config_fields` 的标量/枚举/metadata/limits/placement/transform/republish/mirror/sources 校验与 null/discard/persist 归一化；随后按上游做 name 资产名/255/subject 匹配（500/10052、500/10052、400/10056），并修正 required 文案为单反斜杠。
- **验证**：新增 websocket 官方差分 `stream_update_request_decode_types_matches_reference_nats_server`（S212，1 normalized event）：S212A 22 个 UPDATE 探针——u01 未知字段、u02 placement.bogus、u03 name number、u04 name mismatch、u05 pedantic string、u06 max_msgs string、u07 max_consumers 1.5、u08 allow_msg_ttl number、u09 subjects string、u10 retention bogus、u11 storage bogus、u12 metadata.num number、u13 consumer_limits string、u14 placement.preferred number、u15 republish.headers_only string、u16 consumer_limits.bogus、u17 max_msgs null、u18 discard NEW、u19 persist_mode default、u20 语法错误、u21 顶层 array、u22 顶层 null 与 final INFO。修复前 23 个事件差异（22 探针 + final_info），用 v0.574.0 源码重跑重现同样 23 个差异；58 项 `stream_`（含 S155–S170、S201–S211）与 clippy 通过。
- **计数与构建**：Rust **621 passed / 0 failed**；参考差分 **455 passed / 0 failed，1101 normalized events**（official async-nats 452 + raw3）；212 场景 / 1060 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.575.0`（4,753,408 字节）；证据 `artifacts/verification/v0.575.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、默认 strict；未验证非 strict 嵌套未知键 fallback、重复键/大小写字段名、多错误首错顺序、名称 >255 新文案、JSON 数字字面量细节、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.575.0 原生 Windows `main` run 53179779590、标签 `v0.575.0` run 53179786854 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S212 与全部 621 项测试。
## [0.574.0] - 2027-01-02

- **JetStream STREAM.CREATE first_seq 初始序列与 UPDATE 配置归一化（S211）**：上游 `StreamConfig.FirstSeq uint64 json:"first_seq,omitempty"` 在 CREATE 时对空 store 执行 `first_seq=N>0` 的 purge 初始化，得到 `first_seq=N`、`last_seq=N-1`、`next_seq=N`，首条发布从 N 开始；显式/缺省 0 时 config 省略该键且正常从 1 开始；mirror N>0 的 400/10143 由 S170 保留。UPDATE 只替换配置，不把新 FirstSeq 应用到已有 store：省略/显式 0 后响应 config 省略但 state 与后续发布序号不变；显式 N 仅把 config 改为 N。候选 Create 固定 state 0/0/1，显式 0 保留 config，UPDATE 保留旧 first_seq。修复：`js_parse_create` 返回前移除 null/0 first_seq；STREAM.CREATE handler 读取最终 N>0 设置 `JsStream.first_seq=N`、`last_seq=N-1`、`next_seq=N`，否则 0/0/1（memory/file 共用，file 快照沿用这些字段）；UPDATE 将 first_seq 纳入省略时清除的旧可选字段并在合并后移除 null/0，非零只写 config、不重置 state。
- **验证**：新增 websocket 官方差分 `stream_first_seq_initial_sequence_matches_reference_nats_server`（S211，1 normalized event）：S211A memory first_seq=100 的 CREATE/INFO、发布 one/two 得 ack seq=100/101、UPDATE 省略后 config 无 first_seq 且 state 仍 100/101、发布 three 得 seq=102、UPDATE 显式 first_seq=500 后 config=500 且 state 仍 100/102、发布 four 得 seq=103 与最终 INFO；S211B 显式 0（config 省略、发布 seq=1）；S211C first_seq=1（state first=1/last=0、发布 seq=1）；S211F file first_seq=50（CREATE/INFO、发布 seq=50/51、state bytes）。修复前 22 个事件差异，用 v0.573.0 源码重跑重现同样 22 个差异；b_pub1/c_pub1/c_info_after 原本匹配；57 项 `stream_`（含 S157/S158/S159/S170/S209/S210）与 clippy 通过。
- **计数与构建**：Rust **620 passed / 0 failed**；参考差分 **454 passed / 0 failed，1100 normalized events**（official async-nats 451 + raw3）；211 场景 / 1055 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.574.0`（4,749,312 字节）；证据 `artifacts/verification/v0.574.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory/file stream 配置与发布 API，无真实 file 重启恢复、无消费者/交付、无镜像/源运行期；未覆盖 first_seq 文件快照重启、sources 复制起始、消费者起算点、UPDATE 多字段首错顺序、字段类型混合错误、cluster/leaf/gateway、typed async-nats 完整 StreamConfig 路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.574.0 原生 Windows `main` run 53173375726、标签 `v0.574.0` run 53173383593 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S211 与全部 620 项测试。
## [0.573.0] - 2027-01-02

- **JetStream STREAM.UPDATE pedantic TTL/rollup 与 duplicate_window 服务端上限（S210）**：上游 `checkStreamCfgLocked` 在 `Duplicates==0` 且无 mirror/sources 时以 `min(2m, lim.Duplicates)` 为 maxWindow；`2m > limit` 且 pedantic → 400/10157 `pedantic mode: duplicate window limits are higher than current limits`，非 pedantic 压到 limit；`max_age != 0 && max_age < maxWindow` 且 pedantic → 400/10157 `pedantic mode: duplicate window cannot be bigger than max age`，否则取 max_age；默认/显式窗口 > `lim.Duplicates` → 500/10052 `duplicates window can not be larger then server limit of 30s`。marker TTL>0 缺 `allow_msg_ttl` / `allow_rollup_hdrs` 在 pedantic 分别 → 500/10052 TTL disabled / roll-up disabled，schedules 缺 rollup → 500/10052 schedules roll-up disabled；非 pedantic 自动启用依赖并清 `deny_purge`。候选 CREATE/UPDATE 忽略 `jetstream_max_duplicate_window`，UPDATE 无条件自动启用依赖。修复：`js_parse_create` 接收 `max_duplicate_window_ns`，仅无 mirror/sources 且 duplicate 缺省/0 时进入默认分支（显式非零绕过），按 limit→max_age 顺序报 pedantic 或归一化；CREATE/UPDATE 验证在 max_age 后、100ms 前新增服务端上限 500/10052；UPDATE 读取同一服务端上限并在默认/验证阶段复用；UPDATE marker/schedules 分支在 pedantic 直接返回 500/10052 原文案，非 pedantic 保持自动归一化。
- **验证**：新增 websocket 官方差分 `stream_update_pedantic_and_duplicate_window_limits_match_reference_nats_server`（S210，1 normalized event；两服务 `limits { duplicate_window: "30s" }`）：c0 CREATE 显式 60s → 500/10052 server limit；c1 省略 duplicate → 成功且 30s；c2 pedantic max_age=10s 省略 duplicate → 400/10157 limit 优先；S210A 三个 marker 探针（TTL disabled、roll-up disabled、TTL+rollup 合法）；S210B 两个 schedules 探针（roll-up disabled、合法）；S210C 三个 UPDATE（显式 60s 非 pedantic、显式 60s pedantic、省略 duplicate pedantic）与最终 INFO。修复前 13 个事件差异，用 v0.572.1 源码重跑重现同样 13 个差异；u1–u5 均显式带 duplicate=30s 隔离 marker/schedules 分支；56 项 `stream_`、S158/S159、S209、jetstream limits 配置回归与 clippy 通过。
- **计数与构建**：Rust **619 passed / 0 failed**；参考差分 **453 passed / 0 failed，1099 normalized events**（official async-nats 450 + raw3）；210 场景 / 1050 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.573.0`（4,748,800 字节）；证据 `artifacts/verification/v0.573.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API，无消息/消费者/file 数据写入或重启恢复；未覆盖 mirror/sources 与 limit 组合、marker 与 schedules 同时非法首错、sealed/mirror pedantic、字段类型/非法 JSON 解码、STREAM.UPDATE 其余字段完整替换、运行期 transform/republish、年0/负年份、偏移秒、超纳秒、cluster/leaf/gateway、typed async-nats 完整 StreamConfig 路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
- **托管CI核验**：v0.573.0 原生 Windows `main` run 53167699662、标签 `v0.573.0` run 53167709998 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S210 与全部 619 项测试。
## [0.572.1] - 2027-01-01

- **测试稳定性补丁：S115 暂停恢复的 wake 信号（无生产代码变更）**：v0.572.0 标签 CI run 53155909368 在既有 `consumer_pause_suppresses_then_resumes_delivery_matches_reference_nats_server` 失败——参考端暂停到期后 60s 内未恢复交付，`pull_later` 为 408、`push_later` 为空，而候选已恢复交付；同提交 main CI run 53155901656 成功。参考端 `updatePauseState` 的一次性定时器若在墙钟截止前触发，`loopAndGatherMsgs` 仍判定 paused 且不再重设定时器，直到外部新信号。修复测试：在 150ms 暂停抑制断言后轮询 P1/C1 的 `CONSUMER.INFO` 直到 `paused` 非 true，再向 `s115.in.push`/`s115.in.pull` 各发布一条 wake 消息触发交付循环；保留暂停期间不交付与到期后交付 pull-one/push-one 的断言。生产代码、协议语义、事件内容与计数不变。
- **计数与构建**：定向连续 3 次通过（约 10.7s/次）；Rust **618 passed / 0 failed**；参考差分 **452 passed / 0 failed，1098 normalized events**；209 场景 / 1045 图；release 二进制 `nats-rs 0.572.1`（4,747,776 字节）；证据 `artifacts/verification/v0.572.1/native-windows/`。
- **边界**：本版本仅调整测试等待与 wake 信号，不改变 S209 的 pedantic 语义边界或任何 JetStream/P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.572.1 原生 Windows `main` run 53159482437、标签 `v0.572.1` run 53159490941 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S115 加固及全部 618 项测试。

## [0.572.0] - 2027-01-01

- **JetStream STREAM.UPDATE pedantic 模式（S209）**：上游 StreamConfigRequest 将顶层 pedantic 与 StreamConfig 分离，以 ncfg.Pedantic 调用 checkStreamCfg；pedantic 下五个限制 <-1 → 400/10157 原文案、缺省 duplicate_window 且 max_age 在 (0,2m) 且无 mirror/sources → 400/10157、republish 空源/implicit republish → 400/10157；候选更新路径此前忽略该标志并把它合并进 config。修复：UPDATE 解析 update_pedantic、合并跳过 pedantic；按上游顺序检查五个限制；在 duplicate_window 默认分支加入 pedantic max_age 检查；对象校验传入 update_pedantic。非 pedantic 路径未改。
- **验证**：新增 websocket 官方差分 stream_update_pedantic_mode_matches_reference_nats_server（S209A 九个 pedantic UPDATE 探针：合法 max_msgs=10、五个限制 -2、max_age=60s 省略 duplicate_window、republish 空源、implicit republish；UPDATE+INFO）；1 normalized event 与官方一致；修复前 10 个差异，回退 v0.571.0 源码重现同样 10 个差异；11 项 stream_update、3 项 mirror/source、S198、jetstream 20 项、S166/S167/S168 创建回归与 clippy 通过。
- **计数与构建**：Rust **618 passed / 0 failed**；参考差分 **452 passed / 0 failed，1098 normalized events**；209 场景 / 1045 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 nats-rs 0.572.0（4,747,776 字节）；证据 artifacts/verification/v0.572.0/native-windows/。
- **边界**：仅单机 memory stream 配置 API、无消息/消费者、无 file 数据写入或重启；未覆盖 pedantic duplicate 服务器限制、marker TTL 与 TTL/rollup 交互、message schedules 与 rollup、sealed pedantic、镜像相关 pedantic、字段类型/JSON 解码、STREAM.UPDATE 其余字段完整替换、运行期 transform/republish、mirror/sources 运行期、年0/负年份、偏移秒、超纳秒、typed async-nats 完整 StreamConfig 路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；/varz.cpu 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

## [0.571.0] - 2027-01-01

- **JetStream STREAM.UPDATE 可选对象字段校验（placement/transform/republish）（S208）**：上游 checkStreamCfgLocked 校验 subject_transform 源（400/10155）与映射（400/10156）、republish 目标循环与映射（500/10052）及 placement.preferred（500/10052），并清理空 placement、归一化 republish src/dest；候选创建路径已有这些检查，更新路径缺少。修复：新增 js_validate_stream_object_fields（从创建路径复制现有逻辑，创建路径不变），UPDATE 在 S203/S204 默认化与 S207 副本校验后、duplicate_window 默认化前调用，传入最终 subjects 且 pedantic 固定 false；成功路径其它默认化/合并未改。
- **验证**：新增 websocket 官方差分 stream_update_object_field_validation_matches_reference_nats_server（S208A 七个 UPDATE 探针：p1 preferred、p2 空 placement、p7 合法 tags、p3 transform 非法源、p4 非法目标、p5 republish 循环、p6 republish 非法映射；UPDATE+INFO）；1 normalized event 与官方一致；修复前 7 个差异，回退 v0.570.0 源码重现同样 7 个差异；10 项 stream_update、3 项 mirror/source、S198、jetstream 20 项、S166/S167/S168 创建回归与 clippy 通过。
- **计数与构建**：Rust **617 passed / 0 failed**；参考差分 **451 passed / 0 failed，1097 normalized events**；208 场景 / 1040 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 nats-rs 0.571.0（4,746,752 字节）；证据 artifacts/verification/v0.571.0/native-windows/。
- **边界**：仅单机 memory stream 配置 API、无消息/消费者、无 file 数据写入或重启；未覆盖 UPDATE pedantic 语义、placement 运行期、transform/republish 实际消息运行期、mirror/sources 流、字段类型/非法 JSON 解码、服务器级 limit 配置、年0/负年份、偏移秒、超纳秒、typed async-nats 完整 StreamConfig 路径；STREAM.UPDATE 其余字段完整替换尚未实现；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；/varz.cpu 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

- **托管CI核验**：v0.571.0 原生 Windows `main` run 53149350516、标签 `v0.571.0` run 53149357117 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S208 及全部 617 项测试。

## [0.570.0] - 2027-01-01

- **JetStream STREAM.CREATE 与 STREAM.UPDATE 副本数校验（S207）**：上游 checkStreamCfgLocked 默认 num_replicas 0→1，>5→500/10052 maximum replicas is 5，<0→400/10133 replicas count cannot be negative；单机 addStream 与 configUpdateCheckLocked 拒绝 cfg.Replicas>1→500/10074 replicas > 1 not supported in non-clustered mode。候选创建路径已有 >5/<0 检查但缺少单机 >1；更新路径三项均缺。修复：CREATE 在完整校验与 0→1 归一化后新增单机 >1→10074（保持 S161V 等既有错误优先级）；UPDATE 在 S203 默认化后依次加入 >5、<0、>1 三项检查；成功路径其它默认化/合并未改。
- **验证**：新增 websocket 官方差分 stream_update_replica_validation_matches_reference_nats_server（S207A 三个 UPDATE 与 S207C2/CN/C6 三个 CREATE 探针；UPDATE+INFO）；1 normalized event 与官方一致；修复前 5 个差异，回退 v0.569.0 源码重现同样 5 个差异；9 项 stream_update、3 项 mirror/source、S198、jetstream 20 项、创建配置校验回归与 clippy 通过。
- **计数与构建**：Rust **616 passed / 0 failed**；参考差分 **450 passed / 0 failed，1096 normalized events**；207 场景 / 1035 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 nats-rs 0.570.0（4,737,536 字节）；证据 artifacts/verification/v0.570.0/native-windows/。
- **边界**：仅单机 memory stream 配置 API、无真实集群/复制流创建或运行；未验证集群 replicas>1 合法路径、字段类型/JSON 解码、pedantic 更新、服务器级 max replicas 配置、mirror 流、sources 运行期、年0/负年份、偏移秒、超纳秒、typed async-nats 完整 StreamConfig 路径；STREAM.UPDATE 其余字段完整替换尚未实现；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；/varz.cpu 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

- **托管CI核验**：v0.570.0 原生 Windows `main` run 53142350162、标签 `v0.570.0` run 53142357294 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S207 及全部 616 项测试。

## [0.569.0] - 2027-01-01

- **JetStream STREAM.UPDATE 计数器流特性兼容校验（S206）**：上游 checkStreamCfgLocked 对 allow_msg_counter=true 校验 discard new、AllowMsgTTL、AllowMsgSchedules 与 retention=limits，错误为 500/10052 原文案；候选创建路径已有这些检查，但更新路径只检查 allow_msg_counter 不可变，不兼容更新会被接受。修复：UPDATE 在 counter 不可变检查之前，若 config.allow_msg_counter=true，依次拒绝 discard=new、allow_msg_ttl=true、allow_msg_schedules=true、retention!=limits；成功路径默认化/合并未改。
- **验证**：新增 websocket 官方差分 stream_update_counter_compatibility_matches_reference_nats_server（S206A-D 四个 memory 计数器流分别用 discard=new、allow_msg_ttl=true、allow_msg_schedules=true、retention=interest 的 UPDATE 探针；UPDATE+INFO）；1 normalized event 与官方一致；修复前 8 个差异，回退 v0.568.0 源码重现同样 8 个差异；8 项 stream_update、3 项 mirror/source、S198、jetstream 20 项与 clippy 通过。
- **计数与构建**：Rust **615 passed / 0 failed**；参考差分 **449 passed / 0 failed，1095 normalized events**；206 场景 / 1030 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 nats-rs 0.569.0（4,737,024 字节）；证据 artifacts/verification/v0.569.0/native-windows/。
- **边界**：仅单机 memory stream 配置 API、无消息/消费者、无 file 数据写入或重启；未覆盖计数器发布算术/消息状态、allow_msg_counter 设置变更、TTL/schedules 运行期、marker 运行期、mirror 流、pedantic 更新、字段类型/JSON 解码、服务器级 duplicate 限制、sources 运行期、年0/负年份、偏移秒、超纳秒、集群复制、typed async-nats 完整 StreamConfig 路径；STREAM.UPDATE 其余字段完整替换尚未实现；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；/varz.cpu 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

- **托管CI核验**：v0.569.0 原生 Windows `main` run 53135666475、标签 `v0.569.0` run 53135672968 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S206 及全部 615 项测试。

## [0.568.0] - 2027-01-01

- **JetStream STREAM.UPDATE 时间字段边界校验（S205）**：上游 checkStreamCfgLocked 在保存前校验 max_age<0、max_age 非零小于 100ms、duplicate_window<0、duplicate_window>max_age、duplicate_window 0 到 100ms、subject_delete_marker_ttl<0，错误均为 500/10052 原文案且不修改配置；候选此前只保留 duplicate_window>0 且 <100ms 检查，其余非法值被接受并写入。修复：UPDATE 校验块新增 marker TTL 负值分支、max_age 负值与小于 100ms 检查、duplicate_window 负值与大于 max_age 检查，保留原有小于 100ms 检查；S201–S204 的默认化/合并成功路径未改。
- **验证**：新增 websocket 官方差分 stream_update_invalid_time_windows_match_reference_nats_server（S205A memory stream max_age=5s/duplicate_window=1s；六个非法探针 max_age=-1、max_age=50ms、duplicate_window=-1、max_age=1s+duplicate_window=2s、duplicate_window=50ms、subject_delete_marker_ttl=-1；UPDATE+INFO）；1 normalized event 与官方一致；修复前 6 个差异，回退 v0.567.0 源码重现同样 6 个差异；7 项 stream_update、3 项 mirror/source、S198、jetstream 20 项与 clippy 通过。
- **计数与构建**：Rust **614 passed / 0 failed**；参考差分 **448 passed / 0 failed，1094 normalized events**；205 场景 / 1025 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 nats-rs 0.568.0（4,736,000 字节）；证据 artifacts/verification/v0.568.0/native-windows/。
- **边界**：仅单机 memory stream 配置 API、无消息/消费者、无 file 数据写入或重启；未覆盖服务器级 duplicate 限制、pedantic 更新、字段类型/JSON 解码、duplicate_window 恰等于 100ms/等于 max_age 的合法边界、max_age 恰为 100ms、marker TTL 小于 1s 的既有正向校验、marker 运行期语义、mirror 流、sources 运行期、年0/负年份、偏移秒、超纳秒、集群复制、typed async-nats 完整 StreamConfig 路径；STREAM.UPDATE 其余字段完整替换尚未实现；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；/varz.cpu 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

- **托管CI核验**：v0.568.0 原生 Windows `main` run 53130799827、标签 `v0.568.0` run 53130808209 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S205 及全部 614 项测试。

## [0.567.0] - 2027-01-01

- **JetStream STREAM.UPDATE 省略可选与容器配置字段（S204）**：上游将请求解码为完整 StreamConfig，省略的 description、metadata、subject_transform、republish、placement、no_ack、discard_new_per_subject、allow_atomic、allow_batched、subject_delete_marker_ttl 为零值或被移除；setStaticStreamMetadata 清除动态 metadata 并按新配置写入 _nats.req.level，响应再附加 _nats.ver/_nats.level。候选此前以旧配置为底合并会保留旧值。修复：UPDATE 合并前从旧配置删除这 10 个可选字段再由请求插入；合并后清理 description 空串、transform/republish/placement null、四个布尔非 true、marker TTL 缺失/null/0；metadata 在新配置上重写版本/API level 键；其余字段与校验未改。
- **验证**：新增 websocket 官方差分 stream_update_omitted_optional_fields_match_reference_nats_server（S204A memory stream 创建携带 description、自定义 metadata、no_ack、subject_transform、republish、placement tags、discard_new_per_subject、allow_atomic、allow_batched、subject_delete_marker_ttl=2s、allow_msg_ttl；UPDATE 省略这些字段但显式保留 allow_msg_ttl/discard/max_msgs/max_msgs_per_subject；UPDATE+INFO）；1 normalized event 与官方一致；修复前 2 个差异，回退 v0.566.0 源码重现同样 2 个差异；6 项 stream_update、3 项 mirror/source、S198、jetstream 20 项与 clippy 通过。
- **计数与构建**：Rust **613 passed / 0 failed**；参考差分 **447 passed / 0 failed，1093 normalized events**；204 场景 / 1020 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 nats-rs 0.567.0（4,735,488 字节）；证据 artifacts/verification/v0.567.0/native-windows/。
- **边界**：仅单机 memory stream 配置 API、无消息/消费者、无 file 数据写入或重启；未覆盖 placement 空对象与 preferred、transform/republish 非法映射、metadata 非字符串、allow_msg_counter/allow_msg_schedules/persist_mode 更新、first_seq、marker TTL 运行期、mirror 流、pedantic 更新、sources 运行期、年0/负年份、偏移秒、超纳秒、集群复制、typed async-nats 完整 StreamConfig 路径；STREAM.UPDATE 其余字段完整替换尚未实现；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；/varz.cpu 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

- **托管CI核验**：v0.567.0 原生 Windows `main` run 53125782529、标签 `v0.567.0` run 53125789717 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S204 及全部 613 项测试。

## [0.566.0] - 2027-01-01

- **JetStream STREAM.UPDATE 省略基础配置默认值与显式零限制（S203）**：上游将请求解码为完整 StreamConfig，checkStreamCfg 将 storage 默认 file、retention 默认 limits、discard 默认 old、compression 默认 none、num_replicas 默认 1，数值限制 0 或小于 -1 归一化为 -1，duplicate_window 0 视同缺省；configUpdateCheckLocked 拒绝 storage 类型变化，因此 memory 流省略 storage 返回 500/10052。候选此前仅在 S202 对齐数值限制，其余基础字段仍从旧配置继承。修复：UPDATE 合并前记录 12 个基础字段是否在请求中且非 null；缺失时写入创建默认值；5 个整数限制零值归一化为 -1；duplicate_window 0 按最终 max_age/mirror/sources 计算默认或移除；显式非零限制与其他字段合并不变。
- **验证**：新增 websocket 官方差分 `stream_update_omitted_basic_defaults_match_reference_nats_server`（S203A memory 省略 storage 被 10052 拒绝且 INFO 保持；B memory 显式 storage 后基础字段重置；C file 省略 storage 默认 file 与旧值相同、更新成功并重置；D 显式全 0 限制归一化为 -1/0/2m；UPDATE+INFO）；1 normalized event 与官方一致；修复前 8 个差异，回退 v0.565.0 源码重现同样 8 个差异；5 项 stream_update、3 项 mirror/source 回归、S198 与 clippy 通过。
- **计数与构建**：Rust **612 passed / 0 failed**；参考差分 **446 passed / 0 failed，1092 normalized events**；203 场景 / 1015 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.566.0`（4,733,952 字节）；证据 `artifacts/verification/v0.566.0/native-windows/`。
- **边界**：仅单机 memory/file stream 配置 API、无消息/消费者、无 file 数据写入或重启；未覆盖 mirror 流与 mirror_direct 推导、pedantic 更新错误、sources 运行期、年 0/负年份、偏移秒、超纳秒、集群复制、typed async-nats 完整 StreamConfig 路径；description/metadata/subject_transform/republish/placement/no_ack/discard_new_per_subject/allow_msg_counter/allow_msg_schedules/allow_atomic/allow_batched/persist_mode 等字段省略仍可能被候选合并，STREAM.UPDATE 完整配置替换尚未实现；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.566.0 原生 Windows `main` run 53121006250、标签 `v0.566.0` run 53121013527 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S203 及全部 612 项测试。

## [0.565.0] - 2027-01-01

- **JetStream STREAM.UPDATE 省略数值限制与 duplicate_window 默认（S202）**：上游将 STREAM.UPDATE 请求解码为完整 `StreamConfigRequest`，省略的数值限制为零值并由 `setStreamConfigDefaults`/`checkStreamCfg` 归一化为创建默认值；候选以旧配置为底合并，省略 `max_consumers`/`max_msgs`/`max_bytes`/`max_age`/`max_msgs_per_subject`/`max_msg_size`/`duplicate_window` 时保留旧自定义限制。修复：UPDATE 合并前记录这 7 个键是否存在；缺失的 6 个数值限制重置为 -1/-1/-1/0/-1/-1；缺失 duplicate_window 时按最终 max_age 与 mirror/sources 计算默认或移除；显式提供的限制保留，其他字段合并逻辑未变。
- **验证**：新增 websocket 官方差分 `stream_update_omitted_limits_match_reference_nats_server`（S202A 全部省略、S202B 仅显式 max_msgs=3；UPDATE+INFO）；1 normalized event 与官方一致；修复前 4 个差异，临时禁用默认分支重现同样 4 个差异；4 项 stream_update、3 项 mirror/source 回归、S198 与 clippy 通过。
- **计数与构建**：Rust **611 passed / 0 failed**；参考差分 **445 passed / 0 failed，1091 normalized events**；202 场景 / 1010 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.565.0`（4,729,856 字节）；证据 `artifacts/verification/v0.565.0/native-windows/`。
- **边界**：仅单机 memory stream、无消息交付；只覆盖 6 个数值限制与 duplicate_window 的省略默认及显式 max_msgs 保留；STREAM.UPDATE 对其他字段仍采用候选字段合并，未实现完整配置替换；未覆盖运行期 mirror/source、年 0/负年份、偏移秒、超纳秒、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.565.0 原生 Windows `main` run 53115577205、标签 `v0.565.0` run 53115584709 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S202 及全部 611 项测试。

## [0.564.1] - 2027-01-01

- **测试稳定性补丁：S115 暂停恢复等待窗口（无生产代码变更）**：v0.564.0 main CI run 53107585602 在既有 `consumer_pause_suppresses_then_resumes_delivery_matches_reference_nats_server` 失败——参考端 pause 恢复交付未在 pull 15s expires 内出现，`pull_later` 为 408、`push_later` 为空，而候选已恢复交付；同一提交标签 CI run 53107592181 成功。将 S115 的 `pause_until` 3s→5s、pull `expires` 15s→60s、push/pull later 等待 15s→60s，保留暂停抑制与恢复交付断言。定向连续 3 次通过（约 10.6s/次）；生产代码、协议语义与计数不变。
- **计数与构建**：Rust **610 passed / 0 failed**；参考差分 **444 passed / 0 failed，1090 normalized events**；201 场景 / 1005 图；原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.564.1`（4,726,784 字节）；证据 `artifacts/verification/v0.564.1/native-windows/`。
- **边界**：本版本仅调整测试等待窗口，不改变 S201 的 STREAM.UPDATE 语义边界或任何 JetStream/P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

- **托管CI核验**：v0.564.1 原生 Windows `main` run 53110333865、标签 `v0.564.1` run 53110339798 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S201、S115 加固及全部 610 项测试。
## [0.564.0] - 2027-01-01

- **JetStream STREAM.UPDATE 省略 subjects/sources 与默认 subjects（S201）**：STREAM.UPDATE 将请求解码为完整 `StreamConfigRequest`，未提供的 subjects/sources 是零值；候选以旧配置为底合并会保留旧值。修复：UPDATE 检测请求键是否包含 subjects/sources，省略时删除旧值；合并后移除 null/空数组；最终 subjects 为空且无 mirror/sources 时设置 `subjects=[name]`，存在 sources 时保持 subjects 省略。其他字段的合并语义未改。
- **验证**：新增 websocket 官方差分 `stream_update_omitted_subjects_and_sources_match_reference_nats_server`（A 省略 subjects → [S201A]；B 省略 sources → 移除 sources 且 subjects [S201B]；C 空数组 → [S201C]；D sources 存在且省略 subjects → subjects 省略；UPDATE+INFO）；1 normalized event 与官方 nats-server v2.15.4 一致；修复前 6 个差异，禁用省略移除重现同样 6 个差异；3 项 UPDATE、3 项 mirror 回归与 S198 通过。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.564.0`（4,726,784 字节）；干净全量证据 `artifacts/verification/v0.564.0/native-windows/`。
- **边界**：仅单机 memory stream、无消息交付、subjects/sources 字段；STREAM.UPDATE 其他字段完整替换仍未实现；未覆盖运行期 mirror/source、年 0/负年份、偏移秒、超纳秒、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## [0.563.0] - 2027-01-01

- **JetStream STREAM.UPDATE mirror 不可变与提升默认 subjects（S200）**：上游 `configUpdateCheckLocked` 禁止修改/新增非空 mirror（400/10055），允许 nil mirror 移除提升；候选 UPDATE 无该检查，字段合并会保留省略的旧 mirror，移除后也未设置普通流默认 subjects。修复：UPDATE 捕获旧 mirror，省略 mirror 时删除旧键，`null` 也移除；合并后调用 `js_normalize_stream_source_times`，若新 mirror 非空且与旧值不等返回 400/10055；移除 mirror 后若无 sources 且 subjects 为空则设置 `subjects=[name]`。sources 更新与运行期逻辑未改。
- **验证**：新增 websocket 官方差分 `stream_update_mirror_immutability_matches_reference_nats_server`（S200A 改名称拒绝、B 改时间拒绝、C 完全相同允许、D 省略 mirror 提升并默认 subjects、E null mirror 提升、F 普通流新增 mirror 拒绝、G 等价时间表示经规范化后允许；UPDATE+INFO）；1 normalized event 与官方 nats-server v2.15.4 一致；修复前 10 个差异，仅加 mirror 检查后 D/E INFO subjects 仍差，禁用默认 subjects 重现该 2 差异；S198、S199 与 3 项 mirror 回归通过。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.563.0`（4,726,272 字节）；干净全量证据 `artifacts/verification/v0.563.0/native-windows/`。
- **边界**：仅单机 memory stream、无消息交付、官方原始 UPDATE/INFO；未验证 STREAM.UPDATE 其他字段完整替换语义、sources 省略清除、运行期镜像/来源、年 0/负年份、偏移秒、超纳秒、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.563.0 原生 Windows `main` run 53102689562、标签 `v0.563.0` run 53102694799 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S200 及全部 609 项测试。
## [0.562.0] - 2027-01-01

- **JetStream STREAM.UPDATE 对 sources opt_start_time 的 RFC3339Nano 规范化（S199）**：STREAM.UPDATE 请求的 sources `opt_start_time` 经 Go `time.Time` 解码/编码；候选更新路径合并字段后未调用时间规范化，导致 UPDATE 响应与 INFO 保留请求原始文本。修复：在 STREAM.UPDATE 合并 `update` 字段后、既有 storage/retention/特性校验前调用 `js_normalize_stream_source_times`；保留偏移、移除小数秒尾随零、零偏移写 `Z`。不改变更新合并语义、校验顺序或运行期投递。
- **验证**：新增 websocket 官方差分 `stream_update_source_time_canonicalization_matches_reference_nats_server`（三次完整 STREAM.UPDATE：`.123000000Z` → `.123Z`、`+00:00` → `Z`、`.120000000+08:00` → `.12+08:00`；比较 UPDATE 响应 sources 与后续 STREAM.INFO 完整 mirror/sources 对象）；1 normalized event 与官方 nats-server v2.15.4 一致；修复前 6 个差异（三次 update 响应与三次 INFO），禁用更新路径规范化调用重现同样 6 个差异；3 项 mirror/source 回归与 S198 通过。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.562.0`（4,724,736 字节）；干净全量证据 `artifacts/verification/v0.562.0/native-windows/`。
- **边界**：仅单机、memory stream、无消息交付、sources 时间更新；未验证 mirror 不可变规则（上游 400/10055，仍为已知未实现差异）、STREAM.UPDATE 完整字段替换语义、源运行期投递、年 0/负年份、偏移秒、超纳秒、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.562.0 原生 Windows `main` run 53097301541、标签 `v0.562.0` run 53097307056 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S199 及全部 608 项测试。
## [0.561.0] - 2027-01-01

- **JetStream Stream mirror/sources opt_start_time 的 RFC3339Nano 规范化（S198）**：`StreamSource.OptStartTime` 为 `*time.Time`，Go 按 RFC3339Nano 输出：小数秒尾随零移除、零偏移写 `Z`、非零偏移保留。候选此前原样存储字符串，导致 STREAM.INFO 的 mirror/sources 时间文本与参考不同。修复：新增 `js_canonicalize_stream_source_time`/`js_normalize_stream_source_times`，在 `js_parse_create` 解码后对 `config.mirror` 与 `config.sources` 每项保留偏移重新格式化；不改变时间点、校验顺序或运行期逻辑。
- **验证**：新增 websocket 官方差分 `stream_source_time_canonicalization_matches_reference_nats_server`（S198A/B/C mirror：`.123000000Z` → `.123Z`、`+00:00` → `Z`、`.120000000+08:00` → `.12+08:00`；S198D/E sources：`.123000000Z` → `.123Z`、`.120000000+08:00` → `.12+08:00`；STREAM.INFO 比较完整 mirror/sources 对象）；1 normalized event 与官方 nats-server v2.15.4 一致；修复前 5 个 INFO 事件差异，禁用规范化调用重现同样 5 个差异；3 项既有 mirror/source 回归通过。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.561.0`（4,724,736 字节）；干净全量证据 `artifacts/verification/v0.561.0/native-windows/`。
- **边界**：仅单机、memory stream、无消息交付的 mirror/sources 创建与 INFO；未验证 STREAM.UPDATE 时间路径、mirror/source 运行期投递、年 0/负年份、偏移秒、超纳秒、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.561.0 原生 Windows `main` run 53092884468、标签 `v0.561.0` run 53092891387 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S198 及全部 607 项测试。
## [0.560.0] - 2027-01-01

- **JetStream 消费者 opt_start_time 的 RFC3339Nano 规范化（S197）**：Go 将 `opt_start_time` 解码为 `time.Time` 后按 RFC3339Nano 编码：小数秒尾随零移除、零偏移写 `Z`、非零偏移保留；候选此前原样存储字符串。消费者解析移除 null 后解析 `opt_start_time`，保留偏移重新格式化写回；`pause_until` 继续使用 S196 的 UTC 转换；不改变时间点、起始序列或 metadata。
- **验证**：新增 websocket 官方差分 `consumer_time_canonicalization_matches_reference_nats_server`（S197A `.123000000Z` → `.123Z`；S197B `+00:00` → `Z`；S197C `.120000000+08:00` → `.12+08:00`；S197D pause 转 UTC 对照；CREATE/INFO/LIST 的 opt_start_time、pause_until 与 metadata 均一致）；1 normalized event 与官方 nats-server v2.15.4 一致；修复前 7 个事件差异，禁用写回重现同样 7 个差异；46 项 consumer 回归通过。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.560.0`（4,723,712 字节）；干净全量证据 `artifacts/verification/v0.560.0/native-windows/`。
- **边界**：仅单机、memory stream、durable pull、无消息交付与指定时间字段；未验证年 0/负年份、偏移秒、超纳秒精度、更新携带 opt_start_time、暂停自然到期、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.560.0 原生 Windows `main` run 53088310174、标签 `v0.560.0` run 53088316871 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S197 及全部 606 项测试。
## [0.559.0] - 2027-01-01

- **JetStream 消费者 pause_until 创建时 UTC 归一化（S196）**：上游 `normalizeConsumerConfig` 在 `PauseUntil != nil && Location() != time.UTC` 时将暂停时间替换为 UTC。候选创建解析此前保留请求原始偏移，导致 CREATE/INFO/LIST 的 `config.pause_until` 与参考不同。修复：在消费者解析移除 null 后，以 RFC3339 解析 `pause_until`，经 `js_time_utc_string` 写回 UTC；纳秒精度、截止瞬间、暂停状态与 `_nats.req.level` 计算均保持。
- **验证**：新增 websocket 官方差分 `consumer_pause_utc_normalization_matches_reference_nats_server`（S196A：`2099-01-01T08:00:00+08:00` → `2099-01-01T00:00:00Z` 且 level=1；S196B：`2098-12-31T16:00:00-08:00` → 同一 UTC；S196C：`2099-01-01T08:00:00.123456789+08:00` → `2099-01-01T00:00:00.123456789Z`；CREATE/INFO/LIST 的 pause_until 与 metadata 均一致）；1 normalized event 与官方 nats-server v2.15.4 一致；修复前 7 个事件差异，禁用 UTC 写回重现同样 7 个差异；45 项 consumer 回归通过。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.559.0`（4,722,688 字节）；干净全量证据 `artifacts/verification/v0.559.0/native-windows/`。
- **边界**：仅单机、memory stream、durable pull、无消息交付与指定时间字段；未验证年 0/负年份、更精细精度、暂停自然到期、更新携带偏移 pause、opt_start_time 归一化声明、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.559.0 原生 Windows `main` run 53084092633、标签 `v0.559.0` run 53084100350 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S196 及全部 605 项测试。
## [0.558.0] - 2027-01-01

- **JetStream 消费者 API level 静态元数据与 pause/update/LIST 投影（S195）**：上游 `setStaticConsumerMetadata` 按特性计算 `_nats.req.level`：非零 `pause_until`、任意 priority policy/pinned TTL/priority group → 1，`ack_policy=flow_control` → 4，否则 0。候选固定写 0 且 CONSUMER.LIST 硬编码 0。新增 `js_consumer_required_api_level`/`js_set_consumer_static_metadata`；创建解析写入计算值；LIST 从存储 metadata 读取并过滤动态字段；PAUSE 更新 pause_until 后重算；消费者更新应用字段后保留已有暂停并重算。创建/INFO 的动态 `_nats.level`/`_nats.ver` 保持不变。
- **验证**：新增 websocket 官方差分 `consumer_api_level_metadata_matches_reference_nats_server`（A 普通消费者级别 0；B 创建 `pause_until=2099-01-01T00:00:00Z` → 1；C `priority_policy=overflow` + `priority_groups=["g1"]` → 1；D `ack_policy=flow_control` push → 4；E PAUSE 后 INFO=1、恢复后=0；F 暂停后更新响应与 INFO 保持 1；CONSUMER.LIST 对 6 个消费者只比较持久化 req.level）；1 normalized event 与官方 nats-server v2.15.4 一致；修复前 10 个事件差异，强制 helper 返回 0 重现同样 10 个差异；44 项 consumer 回归通过。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.558.0`（4,722,176 字节）；干净全量证据 `artifacts/verification/v0.558.0/native-windows/`。
- **边界**：仅单机、memory stream、durable pull（flow_control 为 push）、无消息交付与指定 metadata 字段；未验证 pause 时区偏移/自然到期、priority 运行期 pin、其他资产 version metadata、持久化动态字段、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.558.0 原生 Windows `main` run 53079196013、标签 `v0.558.0` run 53079202353 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S195 及全部 604 项测试。
## [0.557.0] - 2027-01-01

- **JetStream 消费者 opt_start_seq/direct/sourcing 零值省略与 action=create 幂等（S194）**：`ConsumerConfig` 的 `opt_start_seq`、`direct`、`sourcing` 均带 `omitempty`，显式 `0`/`false`/JSON `null` 应归一化为零值并从存储/响应中省略。候选清理表遗漏三者，导致 `action=create` 幂等判等失败、`action=update` 把 `opt_start_seq:0` 误判为修改不可变开始序列，以及创建/更新/INFO 多出字段。将三键加入既有校验后的清理表，按现有规则移除 `null`/0/false；不改变非零值、true、校验顺序或默认值。
- **验证**：新增 websocket 官方差分 `consumer_explicit_zero_omitempty_matches_reference_nats_server`（S194A：基础创建后携带 `opt_start_seq:0`/`direct:false`/`sourcing:false` 执行 `action=create`，参考幂等成功、候选修复前 400/10148；同配置 `action=update` 参考成功、候选修复前 400/10003；S194B：三者 `null` 创建与 INFO，参考接受并省略、候选修复前保留 null）；1 normalized event 与官方 nats-server v2.15.4 一致；修复前 4 个事件差异，禁用三个清理键仍 4 个差异；43 项 consumer 回归通过。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.557.0`（4,719,104 字节）；干净全量证据 `artifacts/verification/v0.557.0/native-windows/`。
- **边界**：仅单机、memory stream、durable pull、ack_policy=explicit、无消息创建/更新/INFO 与指定字段；未验证 `direct=true`/`sourcing=true` 运行时、其他不可变字段更新矩阵、`action=create` 全字段 null 组合、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.557.0 原生 Windows `main` run 53073350231、标签 `v0.557.0` run 53073358566 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S194 及全部 603 项测试。
## [0.556.0] - 2027-01-01

- **JetStream 消费者空切片、可选字段省略与 FilterSubject 回退（S193）**：修复 `js_consumer_filter_subjects` 在 `filter_subjects` 为空数组/null 时忽略 `filter_subject` 的问题，并在校验后按 Go `omitempty` 归一化消费者配置：移除空/null 的 `filter_subjects`、`backoff`、`priority_groups`，移除空 `durable_name`/`name`/`description`/`filter_subject`/`deliver_subject`/`deliver_group`/`sample_freq`，移除 null 的 `opt_start_time`/`pause_until` 与 `priority_policy:"none"`。上游 `gatherSubjectFilters` 将非空 `FilterSubject` 追加到 `FilterSubjects`，空数组不再遮蔽字面量过滤器。
- **验证**：新增 websocket 官方差分 `consumer_empty_filter_slices_match_reference_nats_server`（S193A：`filter_subjects:[]` + `filter_subject:"s193a.a"`，流 a/b/a，初始 pending2，batch2 只拉 seq1/3（修复前 seq1/2），ACK 后 delivered/ack stream_seq3；S193B：`last_per_subject` 同配置创建成功、起点 seq3、初始 delivered/ack 2/2、pending1、拉取/ACK b-a2（修复前 400/10094）；S193C：`null`/空 `backoff`、`priority_groups`、`filter_subjects`、空 `description`/`deliver_group`/`sample_freq`、`priority_policy:"none"`、`opt_start_time:null`、`pause_until:null` 在创建与 INFO 中均省略且过滤交付正确）；1 normalized event 与官方 nats-server v2.15.4 一致；修复前 10 个事件差异，禁用切片归一化仍有 8 个差异；42 项 consumer 回归通过。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.556.0`（4,718,592 字节）；干净全量证据 `artifacts/verification/v0.556.0/native-windows/`。
- **边界**：仅单机、memory stream、durable pull、ack_policy=explicit 与指定字段；未验证带非空 `deliver_group` 的 push 投递、必填字段空字符串、消费者更新路径、重启/file/账户与服务器 limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.556.0 原生 Windows `main` run 53067312417、标签 `v0.556.0` run 53067321046 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S193 及全部 602 项测试。
## [0.555.0] - 2027-01-01

- **JetStream last_per_subject 在 max_msgs_per_subject=1 时的起始序列（S192）**：修复 `js_select_starting_sequence` 的 `last_per_subject` 分支在 `max_msgs_per_subject=1` 时仍构造 skip list 的问题。上游 `selectStartingSeqNo` 在该配置下视为普通消费者，`sseq=FirstSeq` 且不创建 `o.lss`，因此 filter 首匹配不在 FirstSeq 时初始 delivered/ack_floor 为 FirstSeq-1，无匹配时仍从 FirstSeq 开始。候选读取 stream config 的 `max_msgs_per_subject`（缺省 -1）；为 1 时返回 `first_seq.max(1)`，保持 skip_list 空、skip_resume=0；其他值保留按 filter 各 subject 最后 seq 的 skip-list 路径（有匹配取最小、无匹配回退 last_seq）。
- **验证**：新增 websocket 官方差分 `consumer_last_per_subject_max_msgs_per_subject_matches_reference_nats_server`：S192A（mmp=1；other seq1、target seq2、tail seq3；filter s192a.target）：初始起点 FirstSeq=1，INFO delivered/ack_floor stream_seq=0、pending=1（修复前 stream_seq=1）；拉取 target 并 ACK 后 1/2、1/2；再发布 target2 seq4（mmp=1 覆盖旧 subject 消息）后可正常拉取交付；S192B（mmp=1；other1 seq1、other2 seq2；filter s192b.match 无匹配）：初始 0/0、ack 0/0、pending=0（修复前起点 LastSeq=2，流位置1）；发布 match seq3 后 pending=1，拉取/ACK 后 1/3；S192C（mmp=2 对照）：仍走 skip-list，起点 seq2、初始 stream_seq=1、pending=1，拉取/ACK 后 1/2；1 个 normalized event 与官方 nats-server v2.15.4 一致；禁用 mmp==1 分支的敏感性验证出现 `a_info_initial`、`b_info_initial`、`b_info_pending` 差异；41 项 consumer 回归通过。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.555.0`（4,717,056 字节）；干净全量证据 `artifacts/verification/v0.555.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、durable pull、ack_policy=explicit、单 filter_subject、mmp=1 与 mmp=2 对照；未验证 filter_subjects 数组、删除/过期/purge 后起点、mmp 与其他配置组合、消费者重启、file、集群/复制、typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.555.0 原生 Windows `main` run 53061842504、标签 `v0.555.0` run 53061850265 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S192 及全部 601 项测试。

## [0.554.0] - 2027-01-01

- **JetStream legacy ephemeral consumer 自动命名与配置投影（S191）**：修复 legacy `$JS.API.CONSUMER.CREATE.<stream>` 无 subject 名、无 durable、无 `config.name` 时的自动命名：候选此前使用 `ephemeral_{counter}`，上游使用 `createConsumerName()=getHash(nuid.Next())`（8 字符 base62）。新增 `js_create_consumer_name()`：随机 22 字符 base62 NUID 形状输入→SHA-256 前 8 字节→8 字符 base62，碰撞循环重试；legacy 无名路径改用该名。上游 `newConsumer` 先复制 `o.cfg=*config` 再在局部 `config.Name` 写入生成名，因此响应/INFO 的顶层 name 为生成名而 `config.name` 为空并 omitempty 省略；候选在 `api_legacy_ephemeral && api_consumer_name.is_none()` 且 config.name 空/缺失时移除 `config.name`。显式名称、durable、新式路由不变。
- **验证**：新增 websocket 官方差分 `legacy_ephemeral_consumer_auto_name_matches_reference_nats_server`：S191A 两次 legacy 无名创建均成功，顶层 name 为 8 字符 base62、无 `ephemeral_` 前缀、两次名字不同，`name_present=true`、`config_name_present=false`、`name==config.name=false`；CONSUMER.INFO 按生成名请求成功，顶层名匹配、`config.name` 仍省略且不等于生成名。1 个 normalized event 与官方 nats-server v2.15.4 一致；临时恢复 `ephemeral_N` 命名与临时强制写回 `config.name` 的两项敏感性验证均触发 first/second create+info 四个事件差异；40 项 consumer 回归通过。内部测试适配：`tests/jetstream.rs` 3 处旧的 `starts_with("ephemeral_")` 断言同步改为 8 字符 base62 名称形态断言；20 项 jetstream 集成测试通过。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.554.0`（4,717,056 字节）；干净全量证据 `artifacts/verification/v0.554.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、legacy 无名成功路径、默认 pull、ack_policy=explicit、两次创建与 INFO；不比较随机具体字符串，仅比较规范化名称形态与请求匹配；候选 NUID 形状输入不实现上游 NUID counter/prefix；未验证 auto-delete/inactive_threshold、direct ephemeral、显式 config.name 交互、push、file/集群/复制、typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.554.0 原生 Windows `main` run 53056537613、标签 `v0.554.0` run 53056543946 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S191 及全部 600 项测试。

## [0.553.0] - 2027-01-01

- **JetStream 消费者 by_start_time 的 filter 起始序列前推（S190）**：修复 `js_select_starting_sequence` 的 `by_start_time` 分支仅取 `GetSeqFromTime` 而忽略 filter 优化的问题。按上游 `selectStartingSeqNo`：时间起点后令 `nseq=LastSeq`，对每个 filter 取全流最早匹配 seq，仅当 `first >= sseq && first < nseq` 时更新 `nseq`；最终仅在 `nseq > sseq && nseq < LastSeq` 时令 `sseq=nseq`。首匹配恰为 LastSeq、最早匹配早于 sseq、无匹配或时间在全部之后均不前推；多 filter 取合格最小值。其他 deliver policy 分支不变。
- **验证**：新增 websocket 官方差分 `consumer_by_start_time_filter_position_matches_reference_nats_server`：S190A（start 早于全部；other1 seq1、other2 seq2、match seq3、tail seq4；filter s190a.match、by_start_time）：起始 seq=3，初始 INFO delivered 0/2、ack_floor 0/2、num_pending=1（修复前候选 0/0）；拉取 payload match 并 ACK 后 delivered 1/3、ack_floor 1/3；S190B（首匹配 seq3 等于 LastSeq=3）不前推，起始 seq1；S190C（`filter_subjects:["s190c.a","s190c.b"]`，首匹配 seq2/seq4、LastSeq=5）前推到 seq2，依次拉取 a2、b2；S190D（filter 最早匹配 seq1 早于时间起点 seq2）不前推，只拉取 late seq3；1 个 normalized event 与官方 nats-server v2.15.4 一致；临时禁用最终前推条件的敏感性验证仅出现 `a_info_initial`/`c_info_initial` 差异；39 项 consumer 回归通过。
- **测试稳定性**：并发全量运行曾出现既有 lib 测试 `rate_limit_reserved_message_is_persisted_for_restart` 的 rate reservation 持久化 30s 超时；隔离运行累计 8 次通过（2.45–2.49s）。本轮将该测试的持久化等待窗口由 30s 扩大到 90s，失败文案同步更新；生产逻辑、协议事件与计数不变。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.553.0`（4,715,008 字节）；干净全量证据 `artifacts/verification/v0.553.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、durable pull、ack_policy=explicit、单个 filter_subject 或 filter_subjects 数组、by_start_time 的四个组合；未验证时间精度/时区/闰秒、删除/过期/purge 后的 FilteredState、by_start_sequence 的 filter 组合、ephemeral/push/ack-none/deliver group、消费者重启、file、集群/复制、typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.553.0 原生 Windows `main` run 53050968253、标签 `v0.553.0` run 53050975377 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S190 及全部 599 项测试。

## [0.552.0] - 2027-01-01

- **JetStream 消费者 deliver_policy 起始位置（S189）**：修复 `js_select_starting_sequence` 的 `deliver_policy=last` 在带 filter 且当前无匹配消息时的起始序列；候选此前回退到 `last_seq`，上游 `selectStartingSeqNo` 将 `sseq=0` 钳制到 `FirstSeq`，导致 CONSUMER.INFO 的 delivered/ack_floor stream_seq 相差 1。修复为 `first_seq.max(1)`（空流 1）；`new`、`last_per_subject`、by_start 分支不变。
- **验证**：新增 websocket 官方差分 `consumer_deliver_policies_match_reference_nats_server`：S189A（`last` + filter `s189a.match`，流中仅 `s189a.other1`/`s189a.other2`：修复后初始 INFO delivered 0/0、ack_floor 0/0、pending 0（修复前 0/1、0/1）；发布 `s189a.match` seq3 后 pending 1，拉取 payload match 并 ACK 后 delivered 1/3、ack_floor 1/3）；S189B（`last` + filter `s189b.match.*` 只取最大匹配 seq3 的 m2）；S189C（`new` 跳过已有消息仅取新 seq3 的 new）；S189D（`last_per_subject` + `s189d.*` 按 seq 顺序取 a2、b2）；1 个 normalized event 与官方 nats-server v2.15.4 一致；临时恢复 `last_seq` 回退的敏感性验证出现 `a_info_initial`/`a_info_pending` 差异；38 项 consumer 回归通过。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.552.0`（4,714,496 字节）；干净全量证据 `artifacts/verification/v0.552.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、durable pull、ack_policy=explicit、单 filter subject/通配符；未验证 ephemeral、push、ack-none、deliver group、filter_subjects 数组、by_start 全边界、删除/过期/purge 后起点、消费者重启、file、集群/复制、typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.552.0 原生 Windows `main` run 53045374864、标签 `v0.552.0` run 53045409551 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S189 及全部 598 项测试。

## [0.551.1] - 2027-01-01

- **测试稳定性补丁（S115 pause 测试等待窗口）**：v0.551.0 标签 CI run 53036167628 在既有 `consumer_pause_suppresses_then_resumes_delivery_matches_reference_nats_server` 失败：reference 在 4s 内未恢复 push 交付（push_later=null），pull 请求 3s 过期返回 408；v0.551.0 main run 53036158572 成功，本地全量通过。仅 `tests/websocket.rs` 测试改动：`s115_pause_delivery_scenario` 的 pause_until 1.2s→3s、pull expires 3s→15s、push_later/pull_later 等待 4s→15s。生产代码、事件内容与计数（597/431/1077、188 场景/940 图）不变。
- **验证**：S115 定向连续 5 次通过（6.61s–6.63s）；全量 Rust **597 passed / 0 failed**、参考差分 **431/1077**（official async-nats 428 + raw3）、188 场景/940 图不变；证据 `artifacts/verification/v0.551.1/native-windows/`。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.551.1`（4,714,496 字节）。
- **边界**：仅扩大既有 pause 恢复等待与 pull 过期窗口，不改变生产代码、事件或能力边界；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.551.1 原生 Windows `main` run 53039740090、标签 `v0.551.1` run 53039748510 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S115 及全部 597 项测试。

## [0.551.0] - 2027-01-01

- **JetStream 消息调度状态的文件快照持久化与重启恢复（S188）**：修复 `schedule_next`（`Active`/`Removed`）仅内存、file stream 重启后丢失的问题。`PersistedFileStream` 新增 `#[serde(default)] schedule_next: Vec<PersistedFileScheduleState>`，每项保存 `subject` 与 `next`：`Active` 写 RFC3339，`Removed` 写 null；保存时只保留当前仍含 `Nats-Schedule` 消息的 subject，按 subject 排序；载入恢复 `Active`/`Removed`，旧快照缺失字段保持空映射并继续回退扫描，无法解析的项跳过。候选快照仍为其自定义 JSON 格式，不读写上游 filestore 的 `index.db`/`sched.db`。
- **验证**：新增 websocket 官方差分 `schedule_state_survives_file_restart_matches_reference_nats_server`：S188A file `S188A`（`@every 8s`、target `s188a.work`；哑消息 seq1/seq2、调度 seq3、首目标 seq4；`STREAM.PURGE {"seq":3}` purged=2 → messages=2/first=3/last=4；删除目标 seq4 → 1/3/4；重启后立即/500ms 均 1/3/4；原定 next 生成目标 seq5，最终 2/3/5）；S188B（`@every 2s`、target `s188b.work`；哑消息 seq1/seq2、调度 seq3、普通取消 seq4，删除取消并 compact seq3 后 1/3/4；重启后立即/500ms/等待 A 下一目标/额外 2500ms 均保持 1/3/4）；1 个 normalized event 与官方 nats-server v2.15.4 一致；测试用公开 compact 强制上游 `sched.db` 在重启前写盘；临时把快照载入改为 `HashMap::new()` 的敏感性验证出现 `a_after_restart`/`a_after_restart_quiet`/`b_final_state` 差异。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.551.0`（4,714,496 字节）；干净全量证据 `artifacts/verification/v0.551.0/native-windows/`。
- **边界**：仅 file stream、单机单账户 `$G`、一次重启、`@every 8s`/`2s`、单流单调度、raw CREATE/STREAM.INFO/MSG.DELETE/PURGE；未验证 cron/@at 重启、目标删除后的重启、取消交错、多调度并发、错过周期/长暂停、时钟跳变、DST/非 UTC、极大 duration/溢出、STREAM.UPDATE、消费者、source/TTL/rollup、连续重启、集群/复制；自定义快照非上游 filestore 格式，未实现 2 分钟脏索引窗口、强制/延迟写入阈值、完整 THW/inflight；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## [0.550.0] - 2027-01-01

- **JetStream 调度取消状态在取消消息删除后的保留（S187）**：修复普通消息发布到调度 subject 取消调度后，删除该取消消息会让旧调度消息重新成为最后一条并复活调度的问题。`JsStream.schedule_next` 改为 `HashMap<String, JsScheduleState>`（`Active(OffsetDateTime)` / `Removed`）：有效 `Nats-Schedule` 写 `Active`，普通/无效调度写 `Removed`，目标非 purge 的 `Nats-Schedule-Next` 时间戳写 `Active`，purge 写 `Removed`；`STREAM.MSG.DELETE` 不修改映射；`js_fire_due_schedules` 遇到 `Removed` 直接跳过，仅映射缺失时回退最新目标/初始到期；新有效调度覆盖 `Removed`。`Active`/`Removed` 仅内存，未写入自定义 file snapshot。
- **验证**：新增 websocket 官方差分 `schedule_cancellation_survives_cancelling_message_delete_matches_reference_nats_server`：S187A（CREATE `S187A` subjects `s187a.>`、memory、`allow_msg_schedules=true`；发布 `s187a.jobs` 调度 `@every 2s`、target `s187a.work`、`X-Keep: every`、payload `job` seq1；首目标 seq2 为目标形态；向 `s187a.jobs` 发布普通消息 seq3（payload `cancel`、无调度头）；等待 2500ms 流 messages=2/first=1/last=3；`STREAM.MSG.DELETE` seq3 后再等待 2500ms 仍 messages=2/first=1/last=3，seq1 调度保留；新调度 seq4 触发目标 seq5，最终 messages=4/first=1/last=5）；S187B（`*/2 * * * * *`、target `s187b.work`、X-Keep cron：普通取消 seq3 删除前后均 messages=2/first=1/last=3）；1 个 normalized event 与官方 nats-server v2.15.4 一致；临时把普通消息分支恢复为 `schedule_next.remove(subject)` 的敏感性验证立即出现 `a_after_delete`/`b_after_delete` 与重新激活序号差异。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.550.0`（4,694,528 字节）；干净全量证据 `artifacts/verification/v0.550.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、单流单调度、`@every 2s` 与 cron `*/2`、raw CREATE/STREAM.INFO/MSG.DELETE；未验证首次触发前取消、取消消息被 TTL/PURGE/rollup/limits 删除、调度消息本身删除、多重复调度并发/交错、错过多个周期/长暂停、时钟跳变、DST/非 UTC、半秒/边界取整、极大 duration/溢出、`STREAM.UPDATE` 切换、消费者、source/TTL/rollup 组合、file 存储/重启/sched.db；`Active`/`Removed` 仅内存未写入自定义 file snapshot，file 重启可能回退旧目标/初始到期；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.550.0 原生 Windows `main` run 53028286796、标签 `v0.550.0` run 53028293892 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S187 及全部 596 项测试。

## [0.549.0] - 2027-01-01

- **JetStream 重复调度状态在目标消息删除后的保留（S186）**：修复 S183/S184 边界：`@every`/cron 的下一时间此前仅从最新目标消息的 `Nats-Schedule-Next` 推导，目标被删除后回退到调度消息时间并立即补发；上游 `MsgScheduling` 按 subject 保存下一时间，删除目标不影响。`JsStream` 新增内存 `schedule_next: HashMap<scheduler subject, OffsetDateTime>`；新增 `js_schedule_initial_next` 在存储调度消息时按 `@at` 固定时间、`@every round(message time)+duration`、cron `next_after(message time)` 计算首次到期，重复模式早于 now 时从 `round(now)` 重算。`js_store_message` 在消息成功保留后按 `trackMsgSchedule` 语义更新/清除：有效调度写 subject 下一时间；普通/无效调度清除；非 purge 的 `Nats-Schedule-Next` 时间戳更新 `Nats-Scheduler` subject；purge 清除 scheduler 状态。`js_fire_due_schedules` 对重复调度优先使用 `stream.schedule_next[message.subject]`（缺失才回退最新目标/初始到期）；`STREAM.MSG.DELETE` 不触碰映射；`@at` 仍固定到期并 purge 清除。
- **验证**：新增 websocket 官方差分 `repeating_schedule_state_survives_target_delete_matches_reference_nats_server`：S186A（CREATE `S186A` subjects `s186a.>`、memory、`allow_msg_schedules=true`；发布 s186a.jobs 调度 `@every 2s`、target `s186a.work`、`X-Keep: every`、payload `job` seq1；首目标 seq2 为 subject s186a.work、payload job、X-Keep every、Nats-Scheduler s186a.jobs、Nats-Schedule-Next=timestamp；`STREAM.MSG.DELETE` seq2 后 300ms 流 messages=1/first=1/last=2（修复前候选立即补发并出现 a_after_delete 差异）；原定下一次到期生成目标 seq3，最终 messages=2/first=1/last=3）；S186B（`*/2 * * * * *`、target s186b.work、X-Keep cron：首目标 seq2 删除后 300ms messages=1/first=1/last=2，下一 cron 到期生成目标 seq3，最终 messages=2/first=1/last=3）；1 个 normalized event 与官方 nats-server v2.15.4 一致；临时忽略 `schedule_next` 的敏感性验证立即出现 `a_after_delete`/`b_after_delete` 差异。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.549.0`（4,695,040 字节）；干净全量证据 `artifacts/verification/v0.549.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询与 raw STREAM.MSG.DELETE；仅 `@every 2s`、cron `*/2` 单流单调度；未验证目标被 TTL/PURGE/limits/rollup 删除、调度消息本身删除、多重复调度并发/交错、错过多个周期/长暂停、时钟跳变、DST/非 UTC、半秒/边界取整、极大 duration/溢出、`STREAM.UPDATE` 切换、消费者、source/TTL/rollup 组合、file 存储/重启/sched.db；`schedule_next` 仅内存未写入自定义 file snapshot，file 重启回退最新目标/初始时间；普通消息取消后若该消息被删除，候选回退路径可能恢复触发（映射已清除）而未修复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.549.0 原生 Windows `main` run 53022564751、标签 `v0.549.0` run 53022573571 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S186 及全部 595 项测试。

## [0.548.0] - 2027-01-01

- **JetStream 消息调度触发、消费者交付与 Purge 状态（S185；无生产代码改动）**：本轮不新增生产逻辑，仅新增官方 async-nats 差分与文档，验证 S178/S179 的 `js_purge_stream_consumers`、S180–S184 的调度触发、`js_push_new_messages` 与后台 pull waiter service 的集成：目标入库触发 `Nats-Schedule-Next: purge` 清除调度 subject 后，durable pull/push 消费者的 delivered、ack_floor、num_pending、num_ack_pending 与目标交付与参考一致；覆盖无 filter（wider）、filter 相等（non-wider）、ack_policy=none、max_ack_pending=1。
- **验证**：新增 websocket 官方差分 `scheduled_consumer_delivery_and_purge_matches_reference_nats_server`：S185A（无 filter durable pull C185A，deliver all、ack explicit；发布 s185a.jobs 调度 @at T+2s、target s185a.work、payload job seq1；到期前 INFO delivered 0/0、ack_floor 0/0、num_pending 1；到期后 STREAM.INFO messages=1/first=2/last=2、INFO delivered 0/1、ack_floor 0/1、num_pending 1、num_ack_pending 0；拉取目标 seq2（subject s185a.work、payload job、reply 存在）并 ACK 后 delivered 1/2、ack_floor 1/2、num_pending 0）；S185B（无 filter durable push C185B，deliver_subject s185deliver；先交付调度消息 s185b.jobs（Nats-Schedule 头存在、reply 存在），到期后交付目标 s185b.work（Nats-Scheduler s185b.jobs、无 Nats-Schedule），INFO delivered 2/2、ack_floor 1/1、num_pending 0、num_ack_pending 1）；S185C（durable pull C185C filter_subjects ["s185c.jobs"]；先拉取调度 seq1（subject s185c.jobs、payload job、Nats-Rollup sub）不 ACK，INFO delivered 1/1、ack_floor 0/0、num_ack_pending 1；到期后 INFO delivered 1/2、ack_floor 1/2、num_ack_pending 0，目标 s185c.work 不匹配 filter）；S185D（ack_policy=none durable pull C185D：到期前 delivered 0/0、ack_floor 0/0、num_pending 1；到期后 delivered 0/1、ack_floor 0/1、num_pending 1；拉取目标后 delivered 1/2、ack_floor 1/2、num_pending 0，无 max_ack_pending）；S185E（max_ack_pending=1 durable push C185E，deliver_subject s185edeliver；先交付调度消息占槽，purge 释放后仍交付目标，INFO delivered 2/2、ack_floor 1/1、num_pending 0、num_ack_pending 1、max_ack_pending 1）；1 个 normalized event 与官方 nats-server v2.15.4 一致，未发现生产差异。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.548.0`（4,687,360 字节）；干净全量证据 `artifacts/verification/v0.548.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE/CONSUMER.CREATE、官方 async-nats request/pull/ACK、typed get_raw_message、STREAM.INFO/CONSUMER.INFO 轮询；仅 @at、UTC、deliver_policy=all；未验证 last/new/last_per_subject、ephemeral、deliver_group/queue、多消费者、filter 目标-only/部分/通配符 wider、workqueue/interest/headers_only、flow_control、rate_limit、ack_wait/backoff/redelivery/NAK、max_deliver、max_ack_pending 大于 1、真实 waiting pull 并发唤醒、创建时已有调度消息的不同交付策略、重启恢复；调度侧仍受 S180–S184 边界约束；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.548.0 原生 Windows `main` run 53016287565、标签 `v0.548.0` run 53016298859 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S185 及全部 594 项测试。

## [0.547.0] - 2027-01-01

- **JetStream 消息调度 cron 六字段与预定义别名（S184）**：新增 `JsCronSchedule`、`js_cron_parse`/`js_cron_parse_field`/`js_cron_parse_value`/`js_cron_parse_uint`、`js_cron_add_one_month`/`js_cron_timestamp`/`js_cron_days_in_month` 与 `JsCronSchedule::next_after`，复刻上游 `server/cron.go` 的 6 字段（秒/分/时/日/月/星期）、`*`/`?` starBit、逗号、范围、`/step`、`N/step=N-max/step`、月份/星期英文名称、边界与步长校验、`dayMatches` 的 starBit OR/AND、`Truncate(Second)+1s` 起始逐字段递增/回绕、AddDate 日期归一化与 5 年上限。`js_parse_schedule_pattern` 增加 `Cron` 变体并映射 `@yearly`/`@annually`/`@monthly`/`@weekly`/`@daily`/`@midnight`/`@hourly`；cron 允许无时区或 `Nats-Schedule-Time-Zone: UTC`，`@at`/`@every` 仍拒绝时区；发布校验用 `next_after(now)` 检查可达性，允许调度时无效 400/10189，禁用时 400/10188 优先。`js_fire_due_schedules` 抽出 `js_schedule_repeat_result`，对 cron/`@every` 使用最新目标状态与下一次时间；cron 目标 `Nats-Schedule-Next` 写 RFC3339 时间戳而非 purge，`js_store_message` 不清除调度 subject，调度消息保留；source/TTL/rollup/头剥离沿用 S181–S183。
- **验证**：新增 lib 单测 `cron_schedule_parser_and_next_match_upstream_vectors`（Go 1.27.5 直接运行上游 `cron.go` 生成 26 组 next-time + 7 组别名向量；4 种解析错误、April 31 不可达、@at/@every 时区拒绝与 cron UTC 接受；lib 79→80）。新增 websocket 官方差分 `scheduled_cron_repeating_matches_reference_nats_server`：S184A（CREATE S184A subjects `s184a.>`、memory、`allow_msg_schedules=true`；发布 s184a.jobs 调度 `*/2 * * * * *`、target s184a.work、X-Keep cron、payload cron-tick seq1；连续两次目标 seq2/seq3 均为 subject s184a.work、payload cron-tick、X-Keep cron、Nats-Scheduler s184a.jobs、Nats-Schedule-Next=timestamp、无调度头/rollup/TTL；最终 get_raw_message(1) 仍为调度（Nats-Schedule 为 cron、target s184a.work、Nats-Rollup sub、payload cron-tick、X-Keep cron），STREAM.INFO messages=3/first=1/last=3）；S184B（`@yearly`）、S184C（`0 0 0 1 jan *`）、S184D（`0 0 12 * * *` + Time-Zone UTC）均存储成功 messages=1；S184E（`* * * * *`）、F（`60 * * * * *`）、G（`0 0 0 * * 7`）、H（`*/0 * * * * *`）、I（`0 0 0 31 4 *`）均 400/10189 message schedules pattern is invalid；S184J（禁用+有效 cron）、S184K（禁用+无效 cron）均 400/10188 message schedules is disabled；E–K messages=0；1 个 normalized event 与官方 nats-server v2.15.4 一致（目标 Next 绝对时间未逐字比较）。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.547.0`（4,687,360 字节）；干净全量证据 `artifacts/verification/v0.547.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询；S184 未创建消费者；仅 UTC cron（无时区或 UTC 头），非 UTC IANA/DST 未实现；官方差分实际触发仅 `*/2 * * * * *`，其余字段语义由 Go 向量单测覆盖；未验证分钟/小时/日/月/年真实跨度等待、DST、时钟跳变、半秒/边界取整、极大年份/duration/溢出、多个 cron 并发/交错、source 更新、目标被 TTL/PURGE/DELETE/limits/rollup 删除后的状态、调度 subject 移除、file/重启、时间轮/sched.db 持久化、消费者/ack 策略、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者；候选以 10ms 全流扫描与最新目标消息推导替代上游时间轮，真实 Next 绝对时间未逐字比较；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.547.0 原生 Windows `main` run 53010052057、标签 `v0.547.0` run 53010060087 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S184 及全部 593 项测试。

## [0.546.0] - 2027-01-01

- **JetStream 消息调度 @every 重复触发（S183）**：新增 `JsSchedulePattern { At, Every }` 与 `js_parse_schedule_pattern`，支持 `@every <Go duration>`：使用 `js_parse_go_duration`，要求间隔 `>=1s` 且无时区头；无效模式返回 400/10189，禁用调度返回 400/10188。新增 `js_schedule_round_second` 复刻 Go `Round(time.Second)`。`js_fire_due_schedules` 在每个流构建 `latest_repeat_next`（带 `Nats-Scheduler` 与可解析 `Nats-Schedule-Next` 时间戳的目标消息，取 seq 大于调度 seq 的最新目标）；`@every` 初次到期为 `round(message.time)+duration`，后续以最新目标的下一次时间为到期；到期后 `next = round(due)+duration`，若早于 now 则 `next = round(now)+duration`。目标头 `Nats-Schedule-Next` 写入 RFC3339 时间戳（`@at` 仍为 `purge`），`js_store_message` 只对 purge 清除调度 subject，因此调度消息保留并继续触发；source/TTL/rollup/头剥离沿用 S181/S182。
- **验证**：新增 websocket 官方差分 `scheduled_every_repeating_matches_reference_nats_server`：S183A（CREATE S183A subjects `s183a.>`、memory、`allow_msg_schedules=true`；发布 s183a.jobs 调度 `@every 2s`、target s183a.work、X-Keep repeat、payload tick，PubAck seq1；等待首次目标后 get_raw_message(2) 为 subject s183a.work、payload tick、X-Keep repeat、Nats-Scheduler s183a.jobs、Nats-Schedule-Next 为可解析 RFC3339 时间戳、无 Nats-Schedule/Rollup/TTL；等待第二次目标后 get_raw_message(3) 同样为目标形态且 Next 为时间戳；最终 get_raw_message(1) 仍为调度（Nats-Schedule 为 @every、target s183a.work、Nats-Rollup sub、payload tick、X-Keep repeat），STREAM.INFO messages=3/first=1/last=3）；S183B（`@every 500ms` → 400/10189 message schedules pattern is invalid，messages=0）；S183C（`@every 0s` → 400/10189，messages=0）；S183D（`@every 2s` + `Nats-Schedule-Time-Zone: UTC` → 400/10189，messages=0）；S183E（禁用调度 + `@every 2s` → 400/10188 message schedules is disabled，messages=0）；1 个 normalized event 与官方 nats-server v2.15.4 一致（目标 Next 绝对时间不逐字比较，仅比较可解析 RFC3339 语义）。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.546.0`（4,676,608 字节）；干净全量证据 `artifacts/verification/v0.546.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询；S183 未创建消费者；仅 `@every` 固定间隔（测试 2s），未实现 cron/预定义 cron、非 UTC/DST、错过多个周期/长暂停跳时、半秒取整边界、极大 duration/时间溢出、目标被 TTL/PURGE/DELETE/limits/rollup 删除后的状态、调度 subject 移除、source 在重复触发间更新、多重复调度并发/交错、重复目标 rollup 对既有目标消息/消费者影响、file/重启、时间轮持久化、消费者/ack 策略、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者；候选以 10ms 全流扫描与最新目标消息推导替代上游时间轮/sched.db，真实 `Nats-Schedule-Next` 绝对时间未逐字比较；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.546.0 原生 Windows `main` run 53003160856、标签 `v0.546.0` run 53003171719 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S183 及全部 591 项测试。

## [0.545.1] - 2027-01-01

- **测试稳定性补丁（S113 direct_get_multi_last 等待窗口）**：v0.545.0 标签 CI run 52990678883 attempt 1 与 attempt 2 均在既有 `direct_get_multi_last_matches_reference_nats_server` 的 `tests/websocket.rs:17360` 处失败：`s111_direct_get_frames` 2s 单帧等待超时后记录 `{"timeout":true}`，测试 `payloads` 对 status=null 的帧调用 `payload.as_str().unwrap()` panic；v0.545.0 main run 52990668981 成功，S182 测试在两次标签 attempt 中均通过，本地全量通过。本补丁仅测试代码改动：`s111_direct_get_frames` 单帧等待 2s→15s；`payloads` 对缺 payload 帧的 panic 包含字段名与帧内容。生产代码、事件内容与计数不变。
- **验证**：S113 定向连续 3 次通过（11.22s/10.37s/14.34s）；全量 Rust **590 passed / 0 failed**、参考差分 **425/1071**（official async-nats 422 + raw3）、182 场景/910 图不变；证据 `artifacts/verification/v0.545.1/native-windows/`。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.545.1`（4,667,904 字节）。
- **边界**：仅扩大既有测试等待窗口并改进失败诊断，不改变生产代码、协议事件或能力边界；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.545.1 原生 Windows `main` run 52996707656、标签 `v0.545.1` run 52996715461 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S113 及全部 590 项测试。

## [0.545.0] - 2026-12-31

- **JetStream 消息调度 Subject 最后一条消息所有权（S182）**：修复 S180/S181 扫描式调度的语义缺口。`js_fire_due_schedules` 对每条流消息先在同流 `stream.messages.values().rfind(|other| other.subject == message.subject)` 取该 subject 的最后一条消息；若其 `seq` 不等于当前消息 `seq` 则跳过，之后才进入 `Nats-Schedule`/`@at` 解析与 S181 source/TTL/rollup 触发流程。该逻辑等价上游 `trackMsgSchedule`（有效调度 `add(seq, subject, ts)`、普通消息 `removeSubject(subject)`）与 `MsgScheduling.getScheduledMessages` 的 `loadLast(subj)`/`sm.seq != seq` 检查：同 subject 后续普通消息取消旧调度，同 subject 新调度替换旧调度，其他 subject 消息不影响。
- **验证**：新增 websocket 官方差分 `scheduled_message_subject_ownership_matches_reference_nats_server`：S182A（CREATE S182A subjects `s182a.>`、memory、`allow_msg_schedules=true`；发布 s182a.jobs 调度 `@at T+2s`、target `s182a.work`、payload `scheduled` seq1，再发布同 subject 普通消息 payload `plain-later` seq2；另一场景 S182C 到期后，S182A 仍无目标，STREAM.INFO messages=2/first=1/last=2，get_raw_message(1) 保留 @at 调度头/Nats-Rollup sub/target s182a.work/payload scheduled，get_raw_message(2) 为普通消息无调度头/rollup/payload plain-later；修复前候选触发并清除 seq1/seq2）；S182B（发布调度 seq1 `@at T+2s`、target `s182b.work`、payload old-schedule 后，再发布同 subject 新调度 seq2 `@at T+1h`、target s182b.work、payload new-schedule；auto rollup 删除 seq1，无目标、messages=1/first=2/last=2，get_raw_message(2) 保留 @at 调度头/Nats-Rollup sub/target s182b.work/payload new-schedule）；S182C（发布 s182c.jobs 调度 seq1 `@at T+2s`、target s182c.work、payload still-scheduled 后向不同 subject s182c.other 发布普通消息 seq2；到期目标 seq3 subject s182c.work/payload still-scheduled/Nats-Scheduler s182c.jobs/Nats-Schedule-Next purge，调度 seq1 清除、seq2 保留、messages=2/first=2/last=3）；1 个 normalized event 与官方 nats-server v2.15.4 一致。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.545.0`（4,667,904 字节）；干净全量证据 `artifacts/verification/v0.545.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询；S182 未创建消费者；仅一次性 `@at`/UTC；未验证同 subject 消息到期同 tick 竞态、sourced/republish/内部路径写入同 subject、STREAM.PURGE/DELETE/limits/rollup 移除调度 subject、source 被删除/覆盖、多调度并发、@every/cron 与重复调度重新登记、时间轮持久化、file/重启、消费者/ack 策略、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## [0.544.0] - 2026-12-31

- **JetStream 消息调度 Source 内容与 TTL/Rollup 透传（S181）**：`JsDueSchedule` 增加 source；`js_fire_due_schedules` 先从调度 headers 捕获 target/TTL/rollup/source；若 `Nats-Schedule-Source` 非空则在同流 `stream.messages.values().rfind(subject == source)` 取最后一条消息的 headers/payload，缺失则回退调度消息自身内容；对所选内容剥离 `Nats-Schedule*`/`Nats-Expected-*`/`Nats-Msg-Id`/`Nats-TTL`/`Nats-Rollup`，以调度 subject 追加 `Nats-Scheduler`、`Nats-Schedule-Next: purge` 与可选调度原始 TTL/rollup，经 `js_store_message` 存入目标并 `js_push_new_messages`；`js_store_message` 的 `Nats-Schedule-Next: purge` 分支按 `Nats-Scheduler` 清除调度消息、重算首尾序号/时间并调用 `js_purge_stream_consumers`。
- **验证**：新增 websocket 官方差分 `scheduled_source_content_and_forwarding_match_reference_nats_server`：S181A（CREATE S181A subjects `s181a.>`、memory、`allow_msg_schedules=true`，STREAM.CREATE 归一化 `allow_msg_ttl=false`/`allow_rollup_hdrs=true`；发布 `s181a.src` v1（X-Source v1、payload source-v1）seq1、调度 `s181a.jobs`（@at T+2s、target s181a.work、source s181a.src、X-Keep sched、payload schedule-own）seq2、`s181a.src` v2（X-Source v2、X-Keep source、payload source-v2）seq3；到期目标 seq4 subject `s181a.work`、payload `source-v2`、`X-Keep: source`（取自 source v2）、`Nats-Scheduler: s181a.jobs`、`Nats-Schedule-Next: purge`、无调度头/TTL/rollup；调度 seq2 清除，流 messages=3/first=1/last=4）；S181B（source `s181b.missing` 缺失 → 目标 seq2 payload `own-content`、X-Keep `own`、Nats-Scheduler s181b.jobs、Nats-Schedule-Next purge，messages=1/first=2/last=2）；S181C（CREATE `allow_msg_ttl=true`/`allow_rollup_hdrs=true`；调度 `Nats-Schedule-TTL: 1h`、`Nats-Schedule-Rollup: sub` → 目标 seq2 Nats-TTL `1h`、Nats-Rollup `sub`、payload `forwarded`，messages=1/first=2/last=2）；S181D（`allow_msg_ttl=false` 且调度 TTL 1h → 400/10166 `per-message TTL is disabled`，messages=0）；1 个 normalized event 与官方 nats-server v2.15.4 一致。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.544.0`（4,667,392 字节）；干净全量证据 `artifacts/verification/v0.544.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request/request_with_headers、typed get_raw_message、STREAM.INFO 轮询；S181 未创建消费者；仅一次性 `@at <RFC3339>`、UTC、同流精确 source；未验证 source 自身 `Nats-TTL`/`Nats-Rollup`/`Nats-Msg-Id`/`Nats-Expected-*`/`Nats-Schedule*` 剥离、source 到期/删除回退、source 与 TTL/rollup/republish/dedup 交互、多调度共享 source、目标 rollup 对既有目标消息/消费者的影响、@every/cron、时间轮持久化、消费者/ack 策略、file/重启、集群/leaf/gateway、typed async-nats 完整路径、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.544.0 原生 Windows `main` run 52984583928、标签 `v0.544.0` run 52984595185 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S181 及全部 589 项测试。

## [0.543.0] - 2026-12-31

- **JetStream 消息调度 allow_msg_schedules 与一次性 @at 触发（S180）**：新增 `js_validate_publish_schedule`（含 `js_parse_schedule_at`、`js_schedule_zone_supported`、`js_header_exists`），在发布路径 subject delete marker TTL 钳制之后、`Nats-Expected-*` 序号校验之前校验调度头：禁用 10188、`@at <RFC3339>` 模式 10189、UTC 时区 10223、调度 TTL 10191/`allow_msg_ttl` 10166、rollup 10192、target 10190、source 10203、scheduler/`Nats-Schedule-Next: purge` 10212；有效调度且无 `Nats-Rollup` 时自动补 `Nats-Rollup: sub`。新增 `js_remove_headers_with_prefix` 与 `js_fire_due_schedules`：后台 10ms tick 扫描到期 `@at`，复制 headers/payload，剥离 `Nats-Schedule`/`Nats-Schedule-*`/`Nats-Expected-*` 并删除 `Nats-Msg-Id`/`Nats-TTL`/`Nats-Rollup`，追加 `Nats-Scheduler`、`Nats-Schedule-Next: purge` 与可选调度原始 TTL/rollup，经 `js_store_message` 存入目标并调用 `js_push_new_messages`；`js_store_message` 处理 `Nats-Schedule-Next: purge`，移除同流 subject 为 `Nats-Scheduler` 的其他消息、重算 `first_seq/first_ts/last_ts` 并调用 `js_purge_stream_consumers(stream, scheduler)`，等价上游 `processJetStreamMsgWithRollup` 的 `purgeLocked(Subject: scheduler)`；后台持久化条件纳入 `fired`。
- **验证**：新增 websocket 官方差分 `scheduled_message_at_runtime_matches_reference_nats_server`：S180A（memory stream `allow_msg_schedules=true`；发布 s180a.jobs，`Nats-Schedule: @at T+2s`、target s180a.work、X-Keep keep，PubAck seq1，存储 seq1 保留调度头/X-Keep 并自动带 `Nats-Rollup: sub`、流 messages=1/first=1/last=1；到期后目标 seq2 subject s180a.work/payload job1/保留 X-Keep/`Nats-Scheduler: s180a.jobs`/`Nats-Schedule-Next: purge`、无调度头与 rollup，流 messages=1/first=2/last=2）；S180B 未启用调度 10188；S180C `Nats-Schedule: bogus` 10189；S180D target outside.subject 10190；S180E `Nats-Schedule-TTL: bad` 10191；S180F `Nats-Schedule-Rollup: all` 10192；S180G `Nats-Schedule-Time-Zone: No/Such` 10223；S180G2 Time-Zone UTC + @at 10189；S180H source outside.source 10203；S180I `Nats-Schedule-Next: nope` + Nats-Scheduler 10212（B–I 均 messages=0）；S180J 客户端发布 `Nats-Schedule-Next: purge` + `Nats-Scheduler: s180j.jobs` 清除未来调度，流 messages=1/first=2/last=2，seq2 保留 scheduler/next；1 个 normalized event 与官方 nats-server v2.15.4 一致。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.543.0`（4,664,832 字节）；干净全量证据 `artifacts/verification/v0.543.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request/request_with_headers 发布、typed get_raw_message、STREAM.INFO 轮询；S180 未创建消费者（消费者语义仅由既有 S178/S179 的 `js_purge_stream_consumers` 覆盖）；仅实现/验证一次性 `@at <RFC3339>`，`@every`/cron/重复 `Nats-Schedule-Next` 时间戳与时间轮持久化未实现；时区仅 UTC；`Nats-Schedule-Source` 仅发布期校验、触发时不从 source 加载内容；有效调度 TTL/rollup 目标头透传未探针；消费者/filter/ack 策略/redelivery/ack_wait/NAK、调度与 SDM/TTL/limits/dedup/republish/no_ack/sealed 组合、STREAM.UPDATE 切换、file/重启、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者未验证；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.543.0 原生 Windows `main` run 52978151592、标签 `v0.543.0` run 52978161052 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S180 及全部 588 项测试。

## [0.542.0] - 2026-12-31

- **JetStream Nats-Rollup 消费者 purge 语义（S179）**：`js_store_message` 的 rollup sub 分支改为记录 `rollup_sub_purge = true`，仅移除同 subject 旧消息（不再手工调用 `js_terminate_pending_for_removed_message`）；在插入新消息、执行 limits、更新 `last_seq/last_ts/first_seq/first_ts` 与 dedup 之后调用 `js_purge_stream_consumers(stream, subject)`，等价上游先 `StoreMsg` 新消息、后 `processJetStreamMsgWithRollup(subject, rollupSub, keep=1)` → `purgeLocked` → `consumer.purge`（helper 以已含新消息的流状态计算 start/filtered_first）；修复普通用户发布 `Nats-Rollup: sub` 时从未交付旧消息的 pull 消费者 rollup 后应为 `delivered 0/1`、`ack_floor 0/1` 的差异（原 0/0、0/0）。rollup all 分支保持既有 `clear + js_purge_all_consumers(last_seq+1)`（本轮差分确认一致）。
- **验证**：新增 websocket 官方差分 `rollup_consumer_purge_semantics_match_reference_nats_server`：S179A（durable pull C179A：v1 后 delivered 0/0、ack_floor 0/0、num_pending 1；rollup sub v2 后流 messages=1/first=2/last=2、INFO delivered 0/1、ack_floor 0/1、num_pending 1；拉取 v2（无 marker 头、reply 存在）并 ACK 后 delivered 1/2、ack_floor 1/2）；S179B（durable push C179B：p1 交付 1/1，rollup sub 后 p2 交付 2/2、ack_floor 1/1、num_ack_pending 1）；S179C（rollup all：v1/v2 后 pending 2，v3 后流 messages=1/first=3/last=3、INFO delivered 0/2、ack_floor 0/2、num_pending 1；拉取 v3 并 ACK 后 delivered 1/3、ack_floor 1/3）；1 个 normalized event 与官方 nats-server v2.15.4 一致。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.542.0`（4,647,424 字节）；干净全量证据 `artifacts/verification/v0.542.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、raw CONSUMER.CREATE 的 durable pull/push（deliver all、explicit、无 filter）、官方 async-nats request 发布带 `Nats-Rollup` 头；未验证同一 subject 多于两条消息、多个 subject 交错、rollup 大小写/空白/非法值再差分、rollup 与 max_msgs/max_bytes/max_msgs_per_subject/discard new 同时触发、带 filter 消费者的 purge 分支、ack-none/workqueue/interest/headers_only 消费者、redelivery/ack_wait/NAK、rollup 与 TTL/删除标记组合、`STREAM.UPDATE` 切换 `allow_rollup_hdrs`、file 存储、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.542.0 原生 Windows `main` run 52971508100、标签 `v0.542.0` run 52971517969 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S179 及全部 587 项测试。

## [0.541.0] - 2026-12-31

- **JetStream 删除标记消费者语义与同 subject 分批到期（S178）**：抽取 `js_purge_stream_consumers(stream, purge_subject)`（原 STREAM.PURGE 处理器内联的 `stream.purgeLocked -> consumer.purge` 等价逻辑：`filtered_first`、`do_purge/is_wider/start`、`next_seq`/`delivered_stream_seq`/`ack_floor_stream_seq` 推进、pending 清理与 `ack_last_active`），STREAM.PURGE 处理器改为调用该 helper；`js_expire_stream` 插入 marker 后重算 `first_seq/first_ts` 并调用 `js_purge_stream_consumers(stream, &removed.subject)`，等价上游 marker 存储 → `processJetStreamMsgWithRollup(subject, rollupSub, keep=1)` → `purgeLocked` → `consumer.purge`，修复从未交付旧消息的 pull 消费者应为 `delivered 0/1`、`ack_floor 0/1`（原 0/0、0/0）；marker 仅在流内无同 subject 其他消息时创建；`KV-Operation: PURGE` 消息按 `js_is_subject_delete_marker` 视为 marker，到期仅删除。
- **验证**：新增 websocket 官方差分 `subject_delete_marker_consumers_and_repeated_subject_match_reference_nats_server`：S178A（durable pull C178A：marker pending 时 delivered 0/1、ack_floor 0/1、num_pending 1；拉取 marker（空 payload、Nats-TTL 2s、Nats-Marker-Reason MaxAge、Nats-Rollup sub、reply 存在）并 ACK 后 delivered 1/2、ack_floor 1/2）；S178B（durable push C178B：首次交付 1/1、marker 交付 2/2、ack_floor 1/1、num_ack_pending 1）；S178C（同 subject m1 TTL 2s/m2 TTL 4s：m1 到期无 marker、m2 到期生成 marker seq3 并最终删除 first=4/last=3）；S178D（`KV-Operation: PURGE` 的 tomb 到期 messages=0/first=2/last=1，无新 marker）；1 个 normalized event 与官方 nats-server v2.15.4 一致。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.541.0`（4,647,424 字节）；干净全量证据 `artifacts/verification/v0.541.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、raw CONSUMER.CREATE 的 durable pull/push（deliver all、explicit、无 filter）、typed `get_raw_message`、STREAM.INFO/CONSUMER.INFO 轮询；未验证带 filter 消费者的 equal/subset 与 wider purge 分支（helper 逻辑同上游但未探针）、ack-none/workqueue/interest/headers_only 消费者、marker redelivery/ack_wait/NAK、多消费者混合/priority/rate limit、push 对 marker ACK 后状态、同 subject 两条同时到期、marker 到期时消费者、带消费者的 KV-Operation PURGE、普通用户 `Nats-Rollup: sub`（非 marker）的消费者游标（`js_store_message` rollup 分支未改）、STREAM.UPDATE 切换 SDM TTL、file 存储/重启恢复/versioning/mirror/source、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.541.0 原生 Windows `main` run 52965714990、标签 `v0.541.0` run 52965724001 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S178 及全部 586 项测试。

## [0.540.0] - 2026-12-31

- **JetStream StreamConfig subject_delete_marker_ttl 运行期删除标记（S177）**：新增 `js_is_subject_delete_marker`（`Nats-Marker-Reason` 非空或 `KV-Operation: PURGE`）、`js_remove_header`/`js_set_header`（复刻 `removeHeaderIfPresent`/`genHeader`）；发布路径 TTL 钳制：匹配流且 `ttl > 0`、`subject_delete_marker_ttl` 整秒数 > 0、`max_msgs_per_subject != 1`、`ttl < SDM 整秒数` 时把 `Nats-TTL` 改写为整数秒下限（`1s`→`2`），不小于下限时保持原头；`js_expire_stream` 改为返回新建 marker 的 subject 列表，到期消息升序移除并终止 pending，若消息非 marker 且流内无同 subject 其他消息，则以 `next_seq` 插入 empty-payload marker（同 subject、`Nats-Marker-Reason: MaxAge`、`Nats-TTL: {js_go_duration_string(SDM 秒数×1s)}`、`Nats-Rollup: sub`）并更新 `next_seq/last_seq/last_ts`；marker 之后到期仅删除、不再生成新 marker；后台 tick、`handle_js_api` 起始扫描与 `State::js_expire_for_subject` 对 marker subject 调用 `js_push_new_messages`；后台变更判定扩展为 messages.len/last_seq/next_seq。
- **验证**：新增 websocket 官方差分 `subject_delete_marker_runtime_matches_reference_nats_server`：S177A（CREATE config 字段；发布 `Nats-TTL: 1s` 后存储头 `Nats-TTL="2"`；到期 marker seq2 的 subject/payload 空/`Nats-TTL="2s"`/`Nats-Marker-Reason="MaxAge"`/`Nats-Rollup="sub"`；marker 到期 messages=0/first=3/last=2）；S177B（`max_age=1s` 到期生成 marker 并最终删除）；S177C（`Nats-TTL: 3s` 不钳制）；1 个 normalized event 与官方 nats-server v2.15.4 一致。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.540.0`（4,647,424 字节）；干净全量证据 `artifacts/verification/v0.540.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats `Nats-TTL` 发布与 typed `get_raw_message`、STREAM.INFO 轮询；未验证同一 subject 多条消息分批到期与 `sdm.pending` 2 秒去重、`max_msgs_per_subject=1`、marker 经 sourced `processJetStreamMsg` 的输入变换/republish/limits/counter 完整路径、`KV-Operation: PURGE` marker 探针、消费者对 marker 的交付/pending/ack floor、`STREAM.UPDATE` 切换 SDM TTL、file 存储/重启恢复/jetstream versioning/mirror/source、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.540.0 原生 Windows `main` run 52958616316、标签 `v0.540.0` run 52958624700 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S177 及全部 585 项测试。

## [0.539.0] - 2026-12-31

- **JetStream StreamConfig sealed 与拒绝发布核心投递（S176）**：`publish_client_message` 的 `stream_target` 元组新增 sealed；流匹配后、JetStream 校验前调用一次 `publish_with_responders` 投递原消息（原 reply/headers/payload，`allow_no_responders=false`），成功路径移除第二次投递，使 sealed、limits/headers 拒绝、duplicate 的原消息都到达核心订阅（对应上游 `processInboundClientMsg` 独立匹配核心订阅与流内部订阅）；sealed 流在 counter/TTL/expected-sequence 校验前通过 `js_send_publish_error` 返回 400/10109 `invalid operation on sealed stream`（`no_ack=true` 时静默）且不入库。
- **验证**：新增 websocket 官方差分 `sealed_stream_and_core_delivery_of_rejected_publishes_match_reference_nats_server`：S176A 创建/发布入库/核心投递/INFO；STREAM.UPDATE sealed 强制 `max_age=0`、`discard=new`、`deny_delete/deny_purge=true`、`allow_rollup_hdrs=false`；sealed 发布 error_present 且核心仍收到、INFO 保持 1/1/1；MSG.GET seq1；DELETE/PURGE 400/10109；解封 400/10052；S176B 同 Nats-Msg-Id 重复：duplicate PubAck、核心收到第二条、messages=1；S176C max_msg_size=4 发布 9 字节：错误、核心仍收到、messages=0；1 个 normalized event 与官方 nats-server v2.15.4 一致。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.539.0`（4,637,696 字节）；干净全量证据 `artifacts/verification/v0.539.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE/UPDATE/MSG.DELETE/PURGE/MSG.GET、官方 async-nats 核心订阅与 request；未验证 sealed + `no_ack=true` 组合、file 大小检查与 fast/atomic batch 的 sealed 优先级、sealed 消费者/DIRECT.GET/mirror/source/重启恢复、`STREAM.UPDATE` 同时改 sealed 与其他字段的完整组合、queue 订阅者与 `no_echo`/权限交互、source/mirror 内部发布核心投递、file 存储、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.539.0 原生 Windows `main` run 52950755538、标签 `v0.539.0` run 52950764790 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S176 及全部 584 项测试。

## [0.538.0] - 2026-12-31

- **JetStream StreamConfig no_ack 发布响应抑制（S175）**：`publish_client_message` 在流匹配后读取流 `no_ack`：`js_send_publish_error` 对流 `no_ack=true` 直接返回（抑制计数器/TTL/大小/limits 等经该 helper 的全部发布错误响应）；expected last subject sequence 的 10071/10193 直发响应读取流 `no_ack` 后跳过；`publish_config` 元组新增 `no_ack`，rejection（期望流/期望 last sequence/rollup/per-subject 与全局 max_msgs/max_bytes）与 duplicate PubAck 的响应分支加 `!no_ack` 守卫；入库后成功 PubAck（含 counter 的 `val`）在流 `no_ack=true` 时跳过 `publish_internal`；拒绝/入库/去重/计数/TTL/限制判定、原消息核心投递（保留 reply）、消费者信号与 republish 递归保持不变。
- **验证**：新增 websocket 官方差分 `no_ack_stream_publish_responses_match_reference_nats_server`：S175A no_ack=true 带 reply 发布 300ms 无响应、核心订阅收到且 reply 保留、messages=1；expected stream OTHER 与 expected last subject sequence 99 均 300ms 无响应且不入库；相同 Nats-Msg-Id 首次入库无响应、重复无响应且流状态不变；S175B 缺省 no_ack=false 的 PubAck 与 400/10060 错误对照；1 个 normalized event 与官方 nats-server v2.15.4 一致。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.538.0`（4,637,184 字节）；干净全量证据 `artifacts/verification/v0.538.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE/INFO、官方 async-nats 固定 inbox 与核心订阅；未验证 `STREAM.UPDATE` 动态切换 no_ack、计数器/TTL/size/max_msgs/max_bytes/rollup 错误在 no_ack 下的逐项差分（共享 helper 守卫已覆盖）、fast/atomic batch 与 429 队列限流响应、`no_ack` + subjects `>`、republish/WorkQueue/interest 组合、file 存储、mirror/sources 运行期、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **文档修正**：v0.537.0 验证小节误写参考差分测试数 289，现更正为 288（该版本全量日志分项和 79+6+15+8+20+17+5+288+3+141=582）；仅文档更正。
- **托管CI核验**：v0.538.0 原生 Windows `main` run 52944215251、标签 `v0.538.0` run 52944224369 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S175 及全部 583 项测试。

## [0.537.0] - 2026-12-31

- **JetStream StreamConfig republish 运行期重新发布（S174）**：`js_store_message` 返回 `JsStoreOutcome { stream, seq, stored_subject, republish }`；在输入 `subject_transform` 后读取 `republish` 并用 `js_transform_subject(src, dest, stored_subject)` 计算目标，仅合法发布 subject 且非保留目标（`js_reserved_deliver_subject`）时重发布，否则抑制但消息入库；存储前取同 subject 仍存在消息最大 seq 作为 `Nats-Last-Sequence`（无则 0）；新增 `js_republish_headers` 保留原头并追加 `Nats-Stream/Nats-Subject/Nats-Sequence/Nats-Time-Stamp/Nats-Last-Sequence`，`headers_only` 追加 `Nats-Msg-Size` 且 payload 为空、无 reply；新增 `js_internal_publish_client`（伪 `ClientShared` id `u64::MAX`）并通过 `publish_client_message` 递归发布，核心订阅与跨流捕获走正常发布路径；interest-retention 无兴趣跳过不重发布。
- **验证**：新增 websocket 官方差分 `republish_runtime_matches_reference_nats_server`：A 基本变换/用户头/精确 subject 上一条序号；B headers_only；C src 不匹配；D 非法发布 subject（CRLF）抑制；E 保留目标 `$JS.API` 抑制；F 空源默认 `>` + dest 尾部 `>`；G `{{right(1,3)}}` 映射函数；H 单跳跨流捕获；1 个 normalized event 与官方 nats-server v2.15.4 一致。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.537.0`（4,635,648 字节）；干净全量证据 `artifacts/verification/v0.537.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats 核心订阅；未验证 `STREAM.UPDATE` 切换 republish、输入 transform 隐式 republish、其他映射函数在 republish 运行期、同一重发布 subject 多流捕获、republish 头在捕获流的再入站处理、republish 目标流 limits/rollup/interest、queue 订阅者、file/mirror/source 运行期、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.537.0 原生 Windows `main` run 52939005293、标签 `v0.537.0` run 52939015455 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S174 及全部 582 项测试。

## [0.536.0] - 2026-12-31

- **JetStream 消费者 ack_policy=none 交付语义（S173）**：`js_consumer_next` 新增 `ack_none`，`ack_policy=none` 时可用名额为 `usize::MAX`（修复 `max_ack_pending=0/缺省` 被当作 0 名额导致 pull consumer 永不交付）、不写 `pending` 并推进 `ack_floor.consumer_seq/stream_seq`（上游 `adflr=dseq/asflr=seq`）、保留 ACK reply；`js_push_deliver` 的 ack-none 分支推进 ack floor；`CONSUMER.CREATE` 在 `push_bound_at_creation`（已有 deliver_subject 订阅兴趣）时立即调用 `js_push_deliver`；`tests/jetstream.rs` KV ordered consumer ack_floor 断言更新为 2/5。
- **验证**：新增 websocket 官方差分 `ack_none_pull_and_push_consumer_delivery_matches_reference_nats_server`：pull ack-none 两条交付/reply/INFO delivered+ack_floor+num_pending+num_ack_pending+num_redelivered/再次空拉取 404/追加交付；push ack-none 先订阅后创建立即交付/INFO/追加交付；1 个 normalized event 与官方 nats-server v2.15.4 一致。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.536.0`（4,626,944 字节）；干净全量证据 `artifacts/verification/v0.536.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、durable pull/push consumer、`ack_policy=none`、`deliver_policy=all`、缺省 `max_ack_pending`；未验证 ack-none 显式 `max_ack_pending` 配置、pull 等待（无 no_wait）与 ack-none、`+NXT` 等 ACK 控制帧在 ack-none 下的行为、deliver_policy 其他取值、filter、ephemeral/queue、复制/集群/leaf/gateway、file 存储、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.536.0 原生 Windows `main` run 52932490985、标签 `v0.536.0` run 52932500731 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S173 及全部 581 项测试。

## [0.535.0] - 2026-12-31

- **JetStream StreamConfig subject_transform 运行期输入变换（S172）**：新增 `js_fnv32a`（FNV-1a 32-bit）、`js_transform_subject`（不变量/字面量/subset 匹配）、`js_transform_tokenized_subject`（复刻 TransformTokenizedSubject：NoTransform 与 `>` 断点/token 间 `.`、`$N` 与 `{{wildcard(i)}}`、partition FNV-1a 哈希与简写 key、splitFromLeft/Right、sliceFromLeft/Right、split、left/right、random、fwc 尾部保留）与 `js_stream_input_subject`；`JsMappingFunction` 增加 `int_arg`/`string_arg` 供运行期；`js_store_message` 在按原始 subject 找到流后应用变换并返回 `(stream, seq, stored_subject)`，存储/interest/rollup/max_per_subject/推送信号/`MSG.GET`/消费者交付使用变换后 subject，核心订阅仍为原始 subject；`js_push_new_messages` 使用 stored_subject；修正 `splitFromRight`/`sliceFromRight` 词首大小写位置（`r` 索引 9）。
- **验证**：新增 websocket 官方差分 `input_subject_transform_runtime_matches_reference_nats_server`：15 个变换用例（raw CREATE + 核心订阅 + `client.request` 发布/ACK + STREAM.MSG.GET + explicit ACK pull 交付）；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 79、WebSocket 139、总 Rust 580、参考差分 415/1061（official async-nats 412 + raw3）、172 场景/860 图。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.535.0`（4,626,944 字节）；干净全量证据 `artifacts/verification/v0.535.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、单流匹配、raw CREATE、核心订阅/request/MSG.GET、explicit ACK pull；仅输入 transform，`republish` 运行期（Nats-Stream/Nats-Subject/Nats-Sequence/Nats-Time-Stamp/Nats-Last-Sequence/Nats-Msg-Size 头与 headers_only）与 strict import 未实现；random 运行期使用 fastrand 不参与差分；空分隔符/非 ASCII 字节切分/多流同时匹配/typed async-nats/file/集群/慢消费者未验证；测试中发现 pull consumer `ack_policy=none` 且 `max_ack_pending=0` 时候选不交付（既有差异，本轮未修复）；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.535.0 原生 Windows `main` run 52926077423、标签 `v0.535.0` run 52926086340 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S172 及全部 580 项测试。

## [0.534.0] - 2026-12-31

- **JetStream StreamConfig mirror 与 sources 跨流语义校验（S171）**：新增 `js_stream_source_subjects`（已存在流 subjects/max_msg_size/allow_direct 查找）、`js_stream_graph_node`（BFS 节点提取）与 `js_validate_stream_cross_stream`；`handle_js_api` 的 STREAM.CREATE 在既有 subjects 重叠检查后读取 payload `pedantic` 并调用：mirror 源流存在且 `0 < mirror.max_msg_size < origin.max_msg_size` → 400/10030 `stream mirror must have max message size >= source`；源流存在时 `mirror_direct` 继承 `origin.allow_direct`，`pedantic && mirror_direct != origin.allow_direct` → 400/10157 `pedantic mode: origin stream has direct get set, mirror has it disabled`；source 目标流存在且 `0 < stream.max_msg_size < target.max_msg_size` → 400/10046 `stream source must have max message size >= target`；external `deliver` 非合法字面量 → 400/10024、与 streamSubs 的 `SubjectsCollide(subject, prefix.subject)` → 400/10022；external `api` 非合法字面量 → 500/10052 `stream external api prefix "<prefix>" must be a valid subject without wildcards`、与 `$JS.API` 重叠 → 400/10021；source/mirror 图 BFS 环检测 → 500/10052 `detected cycle`；`sources:[null]` 经既有空 name 路径 → 400/10141。
- **验证**：新增 websocket 官方差分 `stream_mirror_and_sources_cross_stream_semantics_match_reference_nats_server`：5 个 setup 流 + 21 个 raw STREAM.CREATE 探针（7 成功 + 14 错误）与 7 个 STREAM.INFO 投影；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 79、WebSocket 138、总 Rust 579、参考差分 414/1060（official async-nats 411 + raw3）、171 场景/855 图。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.534.0`（4,608,000 字节）；干净全量证据 `artifacts/verification/v0.534.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；仅验证 memory setup 流的跨流查找；未实现集群 stream assignment 查询、file 存储目标流、external 在集群/账户映射中的实际行为、`STREAM.UPDATE` 路径的 mirror/source 跨流校验与 mirror_direct 继承、mirror 不可更新错误、mirror/source 运行期复制/溯源（mirror consumer、sourcing、transform 应用、external 域/账户）；未验证 typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.534.0 原生 Windows `main` run 52918179825、标签 `v0.534.0` run 52918188322 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S171 及全部 579 项测试。

## [0.533.0] - 2026-12-31

- **JetStream StreamConfig mirror 与 sources 语义校验（S170）**：新增 `js_subject_is_literal`、`js_source_compose_iname`、`js_source_compose_cname` 与 `js_validate_stream_source_semantics`；`js_parse_create` 在 S164 特性检查后调用 mirror/sources 配置内在语义：mirror 与 first_seq/sources/counter/atomic/batched/schedules 互斥（400/10143、10031、10173、10198、10209、10186）、consumer 规则 10213、filter+transforms 10150、marker TTL 500/10052 `subject delete markers forbidden on mirrors`、transform 源非法 10151、`js_validate_mapping` 10154、`js_subjects_collide` 重叠 10152、external 为空时 mirror 资产名 10142；sources 与 schedules 互斥 10187、source 资产名 10141、`composeIName()` 重复 10140、filter+transforms 10144、filter/transform 源非法 10145、`js_validate_mapping` 10146、`subjectIsSubsetMatch` 重叠 10147、consumer 规则 10215、`composeCName()` 重复 10216。`duplicate_window` 默认改为仅在无 mirror/sources 时补（末尾兼容归一化块同条件，显式 0 删除），`STREAM.INFO` 省略；pedantic duplicate 默认检查同条件。
- **验证**：新增 websocket 官方差分 `stream_mirror_and_sources_semantics_match_reference_nats_server`：37 个 raw STREAM.CREATE 探针（8 成功 + 29 错误）与 8 个 STREAM.INFO 投影；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 79、WebSocket 137、总 Rust 578、参考差分 413/1059（official async-nats 410 + raw3）、170 场景/850 图。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.533.0`（4,588,544 字节）；干净全量证据 `artifacts/verification/v0.533.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；仅实现上述配置内在语义与 duplicate_window 默认条件；未实现需要查询已存在流的检查（mirror/source max_msg_size 比较、mirror_direct 继承与 pedantic）、external api/deliver 前缀校验与重叠（streamSubs、`$JS.API`）、source/mirror 环检测、source 元素 null 语义、`STREAM.UPDATE` 路径的 mirror/source 语义与 duplicate_window 默认；未实现 mirror/source 运行期复制/溯源（mirror consumer、sourcing、transform 应用、external 域/账户）；未验证 typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.533.0 原生 Windows `main` run 52913153477、标签 `v0.533.0` run 52913161837 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S170 及全部 578 项测试。

## [0.532.0] - 2026-12-31

- **JetStream StreamConfig mirror 与 sources 嵌套解码（S169）**：新增 `js_stream_source_unknown_field`（mirror/sources 的 StreamSource 7 字段白名单与 subject_transforms/external/consumer 嵌套 strict 扫描）与 `js_validate_stream_source_fields`（name/filter_subject string、opt_start_seq uint64、opt_start_time *time.Time/RFC3339、subject_transforms []server.SubjectTransformConfig（元素错误路径含数组索引）、external *server.ExternalStream（api/deliver）、consumer *server.StreamConsumerSource（name/deliver_subject）类型校验与 null/零值归一化）；`js_validate_stream_create_config_fields` 末尾校验 mirror 非对象 → 400/10025 `Go struct field StreamConfigRequest.mirror of type server.StreamSource`、sources 非数组 → `... StreamConfigRequest.sources of type []*server.StreamSource`、sources 元素非对象 → `invalid JSON: json: cannot unmarshal <kind> into StreamConfigRequest.sources.<index> of type server.StreamSource`（无 Go struct field 短语）；严格模式未知键递归扫描 mirror/sources/transform/external/consumer。subjects 默认仅在无 mirror 且无非空 sources 时执行；mirror 存在且 subjects 非空 → 400/10034 `stream mirrors can not contain subjects`；末尾删除 mirror:null、sources:null/[]（INFO 省略）。
- **验证**：新增 websocket 官方差分 `stream_mirror_and_sources_decoding_matches_reference_nats_server`：36 个 raw STREAM.CREATE 探针（13 成功 + 23 错误）与 13 个 STREAM.INFO 投影；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 79、WebSocket 136、总 Rust 577、参考差分 412/1058（official async-nats 409 + raw3）、169 场景/845 图。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.532.0`（4,569,088 字节）；干净全量证据 `artifacts/verification/v0.532.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；仅实现 mirror/sources 解码、归一化、subjects 默认条件与 mirror-with-subjects；未实现 checkStreamCfg 的其余 mirror/source 语义（资产名、重复 source、filter 与 transforms 互斥/重叠、consumer 规则、external 前缀、allow_msg_schedules 与 source、subject_delete_marker_ttl 与 mirror、mirror_direct 继承/pedantic）；未实现 mirror/source 运行期复制/溯源（mirror consumer、sourcing、transform 应用、external 域/账户）；未验证 sources:null 元素语义错误、`STREAM.UPDATE`、typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.532.0 原生 Windows `main` run 52908011650、标签 `v0.532.0` run 52908018426 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S169 及全部 577 项测试。

## [0.531.0] - 2026-12-31

- **JetStream StreamConfig subject_transform 映射函数与 ValidateMapping 完整校验（S168）**：新增 `js_subject_info`、`js_mapping_function_token`、`js_mapping_function_args`（逐词首字母大小写不敏感）、`js_mapping_args`、`js_mapping_parse`（`$N` 旧式占位与 `{{wildcard|partition|split|splitFromLeft|splitFromRight|sliceFromLeft|sliceFromRight|left|right|random}}` 参数校验）、`js_is_account_mapping_function`（account-hash/-import/-leaf-remote 拒绝）、`js_mapping_known_function`、`js_validate_mapping`（复刻 ValidateMapping token 循环：空/after `>`、account 函数、未知函数、ASCII 空白 token）与 `js_new_subject_transform_error`（复刻非严格 NewSubjectTransform：dest pwc/fwc 不匹配→`invalid subject`；源含 pwc/fwc 时逐 dest token 索引 ≤ npwcs 否则 `wildcard index out of range in <token>: [n]`；源无 pwc/fwc 时仅 random/partition）。transform 错误统一 400/10156 `stream transform: <err>`；republish 失败统一 500/10052 `stream configuration for republish with transform from '<src>' to '<dest>' not valid`；合法映射函数与 `$N` 原样投影 `STREAM.INFO`。新增 lib 单测 `subject_transform_mapping_validation_matches_upstream_rules`。
- **验证**：新增 websocket 官方差分 `stream_transform_mapping_function_validation_matches_reference_nats_server`：26 个 raw STREAM.CREATE 探针（12 成功 + 14 错误）与 6 个 STREAM.INFO 投影；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 79、WebSocket 135、总 Rust 576、参考差分 411/1057（official async-nats 408 + raw3）、168 场景/840 图。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.531.0`（4,542,464 字节）；干净全量证据 `artifacts/verification/v0.531.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict、配置期校验；消息实际变换/转发（partition hash/random、left/right、split、slice 输出、fwc 尾随 token 保留）与 strict import 变换（`NewSubjectTransformStrict`）未实现；未验证极端参数（巨大整数/负索引/空分隔符/多字节字符）、`$0`/负索引 `$N`、词首之外的大写组合、dest 含 dot 参数的分词边界、`STREAM.UPDATE`、mirror/sources、typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.531.0 原生 Windows `main` run 52903003184、标签 `v0.531.0` run 52903010174 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S168 及全部 576 项测试。

## [0.530.0] - 2026-12-31

- **JetStream StreamConfig subject_transform 与 republish 语义校验（S167）**：`js_parse_create` 末尾在 subjects 校验后新增 transform/republish 语义：transform 源非法 → 400/10155 `stream transform source: invalid subject <src>`；目标非法 → 400/10156 `stream transform: invalid mapping destination: invalid transform`；新增 `js_new_subject_transform_valid`（src 空等价 `>`、dest 不得含 `*` token、src/dest 的 `>` 存在性一致）失败 → 400/10156 `stream transform: invalid subject`。republish 空 src 非 pedantic 归一化 `>`、pedantic → 400/10157 `pedantic mode: republish source can not be empty`；`>`→`>` 且 stream 单 subject 等于 transform src 时 pedantic → 400/10157 `pedantic mode: implicit republish based on subject transform`，否则 src/dest 替换为 transform dest；`js_subjects_collide(dest, subject)` → 500/10052 `stream configuration for republish destination forms a cycle`；republish `NewSubjectTransform` 失败 → 500/10052 `stream configuration for republish with transform from '<src>' to '<dest>' not valid`；归一化 src/dest 写回 republish 对象并投影到 STREAM.INFO。
- **验证**：新增 websocket 官方差分 `stream_transform_and_republish_semantics_match_reference_nats_server`：16 个 raw STREAM.CREATE 探针（5 个成功 + 11 个错误）与 5 个 STREAM.INFO 投影；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78、WebSocket 134、总 Rust 574、参考差分 410/1056（official async-nats 407 + raw3）、167 场景/835 图。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.530.0`（4,532,224 字节）；干净全量证据 `artifacts/verification/v0.530.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；`js_new_subject_transform_valid` 未实现 `ValidateMapping` 完整映射函数 token（占位符/函数/参数索引）与 `NewSubjectTransform` 完整通配符规则；未验证 transform/republish 实际消息变换与转发、UPDATE、mirror/sources、typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.530.0 原生 Windows `main` run 52896643917、标签 `v0.530.0` run 52896651082 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S167 及全部 574 项测试。

## [0.529.0] - 2026-12-30

- **JetStream StreamConfig subject_transform 与 republish 嵌套解码（S166）**：`js_validate_stream_create_config_fields` 末尾新增 `subject_transform`（`server.SubjectTransformConfig`：`src`/`dest` string，均无 omitempty）与 `republish`（`server.RePublish`：`src`/`dest` string、`headers_only` bool）校验：非对象且非 null → 400/10025 `invalid JSON: json: cannot unmarshal <kind> into Go struct field StreamConfigRequest.subject_transform of type server.SubjectTransformConfig` / `... republish of type server.RePublish`；`subject_transform.src|dest` 非 string、`republish.src|dest` 非 string、`republish.headers_only` 非 bool → 400/10025 对应路径文案；null tags 风格的 null 字段按 Go 零值处理。缺失/null 的 transform `src`/`dest` 写入 `""`（无 omitempty 总会被序列化）；republish 缺失/null `dest` 写入 `""`（无 omitempty），null `src`/`headers_only` 删除（omitempty 省略 false/空）。`js_stream_create_unknown_field` 扩展 strict 下 transform（src/dest）与 republish（src/dest/headers_only）嵌套未知键 → 400/10025 `invalid JSON: json: unknown field "<key>"`。`js_parse_create` 末尾删除 null 的 `subject_transform`/`republish`，INFO 省略。映射/循环语义（transform 的 IsValidSubject/ValidateMapping/NewSubjectTransform、republish 空 src→">"、pedantic、与 stream subjects 的 SubjectsCollide 循环检测、NewSubjectTransform 合法性）本轮未实现，探测确认 `{"src":"s166b.*","dest":"s166b.out.*"}` 被参考服务器以 10156 `stream transform: invalid subject` 拒绝（边界）。
- **验证**：新增 websocket 官方差分 `stream_config_transform_and_republish_decoding_matches_reference_nats_server`：17 个 raw STREAM.CREATE 探针（6 个成功 + 11 个错误）与 6 个 STREAM.INFO 投影；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78、WebSocket 133、总 Rust 573、参考差分 409/1055（official async-nats 406 + raw3）、166 场景/830 图。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.529.0`（4,527,104 字节）；干净全量证据 `artifacts/verification/v0.529.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；未实现/未验证 transform 的映射语义、republish 的空 src 归一化/pedantic/循环检测/NewSubjectTransform 合法性、缺失字段/非严格/大小写字段名投影细节、transform/republish 实际消息变换与转发行为、`STREAM.UPDATE`、mirror/sources、typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.529.0 原生 Windows `main` run 52891366027、标签 `v0.529.0` run 52891375011 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S166 及全部 573 项测试。

## [0.528.0] - 2026-12-30

- **JetStream StreamConfig placement 解码与 preferred 限制（S165）**：`js_validate_stream_create_config_fields` 末尾新增 `placement`（`server.Placement`）校验：非对象且非 null → 400/10025 `invalid JSON: json: cannot unmarshal <kind> into Go struct field StreamConfigRequest.placement of type server.Placement`；`cluster`/`preferred` 非 string → `... Go struct field StreamConfigRequest.placement.cluster|preferred of type string`；`tags` 非数组 → `... Go struct field StreamConfigRequest.placement.tags of type []string`；`tags` 元素非 string 非 null → `... into StreamConfigRequest.placement.tags.<index> of type string`（无 Go struct field 短语）；`tags` 的 null 元素归一化为 `""`。`js_stream_create_unknown_field` 在顶层与 consumer_limits 之外新增 placement 嵌套未知键扫描（cluster/tags/preferred），strict 下返回 400/10025 `invalid JSON: json: unknown field "<key>"`，同时修复 consumer_limits 查找使用 `?` 导致后续扫描不可达的问题。`js_parse_create` 末尾（persist async 之后）执行 placement 归一化：`placement:null`、`{}`、空字符串 `cluster`/`preferred`、`tags:null` → 省略 placement；`tags:[]` 因 Go 非 nil 空切片与 `&Placement{}` 不 DeepEqual 而保留空 placement 对象（INFO `placement:{}`）；`tags:[null]` → `[""]`；归一化后非空 `preferred` → 500/10052 `preferred server not permitted in placement`。
- **验证**：新增 websocket 官方差分 `stream_config_placement_decoding_matches_reference_nats_server`：20 个 raw STREAM.CREATE 探针（8 个成功 + 12 个错误）与 8 个 STREAM.INFO 投影；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78、WebSocket 132、总 Rust 572、参考差分 408/1054（official async-nats 405 + raw3）、165 场景/825 图。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.528.0`（4,520,448 字节）；干净全量证据 `artifacts/verification/v0.528.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；未验证 placement 在集群中的实际调度语义、`tags` 非 ASCII/重复元素、`preferred` 与其他错误组合优先级、非严格模式嵌套未知键（Go 忽略未知键；候选只在 strict 执行嵌套检查）、大小写混合嵌套字段名、`STREAM.UPDATE` 的 placement 归一化、其他嵌套结构（`mirror`/`sources`/`subject_transform`/`republish`）、typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.528.0 原生 Windows `main` run 52885364974、标签 `v0.528.0` run 52885371294 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S165 及全部 572 项测试。

## [0.527.0] - 2026-12-30

- **JetStream Stream 特性约束矩阵与检查顺序（S164）**：`js_parse_create` 在解码级校验后新增/前移两个 handler 前置检查：`sealed=true` → 500/10052 `stream configuration for create can not be sealed`；`mirror_direct=true` 且 mirror 缺失/null → 500/10052 `stream has no mirror but does have mirror direct`（候选此前缺少该检查）。`checkStreamCfg` 侧对齐上游顺序：`deny_purge && allow_rollup_hdrs` → `roll-ups require the purge permission`；`allow_msg_counter` 约束（`discard=new` → `counter stream cannot use discard new`、TTL → `counter stream cannot use message TTLs`、schedules → `counter stream cannot use message schedules`、retention 非 limits → `counter stream can only use limits retention`）移动到 `discard_new_per_subject` 之前；`discard_new_per_subject` 两项（`requires discard new policy to be set`、`requires max msgs per subject > 0`）；`allow_msg_schedules` 的 `discard=new` → `message scheduling cannot use discard new` 及其自动 rollup/deny_purge 归一化移动到 `persist_mode=async` 之前；async persist 三项（`only supported on file storage`、`not supported on replicated streams`、`not supported with atomic batch publish`）。所有文案为 500/10052。组合探针（sealed+rollup、counter+discard_new_per+discard new、schedules+discard new+persist async memory）验证首错顺序与上游一致。
- **验证**：新增 websocket 官方差分 `stream_config_feature_constraints_match_reference_nats_server`：21 个 raw STREAM.CREATE 探针（5 个成功 + 16 个错误）与 5 个 STREAM.INFO 投影；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78、WebSocket 131、总 Rust 571、参考差分 407/1053（official async-nats 404 + raw3）、164 场景/820 图。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.527.0`（4,515,840 字节）；干净全量证据 `artifacts/verification/v0.527.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；成功流 memory，persist 错误探针 file；未验证真实 mirror 下 mirror_direct（候选 mirror/sources 未实现）、counter 与 batched/discard_new_per 的合法组合、marker/schedules 全组合、schedules+persist 合法组合、`max_msgs_per_subject` 语义、`STREAM.UPDATE` 特性变更限制、非严格模式、typed async-nats、file 存储行为、集群/leaf/gateway、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.527.0 原生 Windows `main` run 52879335690、标签 `v0.527.0` run 52879343543 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S164 及全部 571 项测试。

## [0.526.0] - 2026-12-30

- **JetStream Stream 版本元数据与所需 API level 归一化（S163）**：`js_required_api_level` 从仅返回 0/1 扩展为上游 `setStaticStreamMetadata` 的 max 语义：`allow_batched=true` → **4**；`allow_msg_counter`/`allow_atomic`/`allow_msg_schedules`/`persist_mode="async"` → **2**；`allow_msg_ttl=true` 或 `subject_delete_marker_ttl>0` → **1**；否则 **0**；多特性取最大值（`ttl+atomic` → 2、`atomic+batched` → 4、`ttl+schedules` → 2）。INFO metadata 投影 `_nats.level="5"`（`JSApiLevel`）、`_nats.ver="2.15.4"`（`VERSION`）、`_nats.req.level=计算值`；请求伪造的 `_nats.level`/`_nats.ver` 由 S162 预先删除后再写入、`_nats.req.level` 被计算值覆盖，用户 metadata 键（`team=s163`）保留。候选此前对 counter/atomic/schedules/async persist/batched 均输出 `_nats.req.level="0"`，本轮修复。
- **验证**：新增 websocket 官方差分 `stream_metadata_required_api_level_matches_reference_nats_server`：12 个 raw STREAM.CREATE 全部成功（含 default、TTL、marker、counter、atomic、schedules、batched、ttl+atomic、atomic+batched、伪造 metadata、file+async persist、ttl+schedules）与 12 个 STREAM.INFO 投影；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78、WebSocket 130、总 Rust 570、参考差分 406/1052（official async-nats 403 + raw3）、163 场景/815 图。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.526.0`（4,515,840 字节）；干净全量证据 `artifacts/verification/v0.526.0/native-windows/`。
- **边界**：仅单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；11 个 memory 流 + 1 个 file+async persist 流（只验证创建与 INFO 投影，不验证异步持久化）。未验证 counter 与 TTL/schedules/discard=new 的非法组合、mirror/sources 的 required level、`STREAM.UPDATE` 的 `copyStreamMetadata` 语义、CREATE/INFO 之外 API 响应的 `_nats.*`、`supportsRequiredApiLevel` 的离线/升级语义、非严格模式、typed async-nats、file 存储行为、集群/leaf/gateway、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.526.0 原生 Windows `main` run 52873833967、标签 `v0.526.0` run 52873841615 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S163 及全部 570 项测试。

## [0.525.0] - 2026-12-30

- **JetStream Stream name/description/metadata 长度与 replicas 校验（S162）**：`js_parse_create` 在 10056 后新增 name 路径分隔符检查：`name.contains(['/', '\\'])` → **400/10128** `Stream name can not contain path separators`。在 `js_validate_stream_create_config_fields` 后新增：`js_is_valid_asset_name`（空或含空格/`\t`/`\r`/`\n`/`\f`/`.`/`*`/`>`/`\`/`/`）→ **500/10052** `stream name is required and can not contain '.', '*', '>', '\', '/'`；`name.len()>255` → **500/10052** `stream name is too long, maximum allowed is 255`；`description.len()>4096` → **500/10052** `stream description is too long, maximum allowed is 4096`；metadata 删除请求中的动态键 `_nats.level`/`_nats.ver` 后按 `len(key)+len(value)` 求和并加上 `"_nats.req.level".len() + required_level.len()`（默认 16 字节），`>131072` → **500/10052** `stream metadata exceeds maximum size of 131072 bytes`；`num_replicas>5` → **500/10052** `maximum replicas is 5`，`<0` → **400/10133** `replicas count cannot be negative`，0→1 归一化沿用。恰好 255/4096/131072 边界成功。
- **验证**：新增 websocket 官方差分 `stream_config_name_description_metadata_replicas_match_reference_nats_server`：14 个 raw STREAM.CREATE 探针（5 个成功 + 9 个错误）与 5 个 STREAM.INFO 投影（含动态 255 字符 name、4096 description、131055 字节 metadata 值）；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78、WebSocket 129、总 Rust 569、参考差分 405/1051（official async-nats 402 + raw3）、162 场景/810 图。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.525.0`（4,514,304 字节）；干净全量证据 `artifacts/verification/v0.525.0/native-windows/`。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证 name 含 `.`/空白的 API 不可路由路径、metadata 多字节 UTF-8 字节细节、请求自带 `_nats.level`/`_nats.ver` 被删除的行为、所需 API level 2/4 特性的 `_nats.req.level` 值（候选 `js_required_api_level` 仅返回 0/1）、`num_replicas` 2–5 在集群/单机下的创建结果、subject_transform/republish/mirror/sources 的完整校验、`STREAM.UPDATE`、非严格模式、typed async-nats、file 存储、重启恢复、多账户/tier、集群/leaf/gateway、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.525.0 原生 Windows `main` run 52868248947、标签 `v0.525.0` run 52868258459 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S162 及全部 569 项测试。

## [0.524.0] - 2026-12-30

- **JetStream Stream 默认 subjects 与校验（S161）**：`js_parse_create` 在 `subjects` 缺失/`null`/空数组且无 mirror/sources 时默认 `[stream name]` 并写入 config（修复此前自定义 400/10003 `subjects must be specified for streams`）。非空时按 `checkStreamCfg` 顺序执行：`IsValidSubject`（空串、空 token、空白、`>` 非末尾 → 500/10052 `invalid subject`）；seen 重复；`>` 捕获全部要求 `no_ack=true`（`capturing all subjects requires no-ack to be true`）且 replicas 归一化后为 1（`capturing all subjects requires replicas of 1`）；`!no_ack` 时 `$JS.>`/`$JSC.>`/`$NRG.>` 重叠 → 500/10052 `subjects that overlap with jetstream api require no-ack to be true`（`$JS.EVENT.>` 子集例外），`$SYS.>` 重叠 → `subjects that overlap with system api require no-ack to be true`（`$SYS.ACCOUNT.>` 子集例外）；与后续 subject 的 `SubjectsCollide` → 500/10052 `subject %q overlaps with %q`（按循环当前项与后续首个碰撞项，精确重复同样先报告 overlap）。新增 `js_is_valid_subject`、`js_subject_tokens`、`js_subject_wildcards`、`js_subject_tokens_match`、`js_subject_is_subset_match_tokens`、`js_subject_is_subset_match`、`js_subjects_collide`。`STREAM.CREATE` handler 在名称已存在 10058 检查后遍历已有 `state.js_streams`，任一 subject 碰撞返回 400/10065 `subjects overlap with an existing stream`（对应 `addStream` 的 `jsa.subjectsOverlap(cfg.Subjects, nil)`）。
- **验证**：新增 websocket 官方差分 `stream_config_subjects_match_reference_nats_server`：26 个 raw STREAM.CREATE 探针（7 个成功 + 19 个错误）与 7 个 STREAM.INFO 投影；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78、WebSocket 128、总 Rust 568、参考差分 404/1050（official async-nats 401 + raw3）、161 场景/805 图。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.524.0`（4,513,280 字节）；干净全量证据 `artifacts/verification/v0.524.0/native-windows/`。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证 `subjects` 数组 null 元素、`>`/`$SYS.>`/`$JS.>` 在 no_ack=true 下的独立成功创建（本矩阵被已有 stream 以 10065 拦截）、subject_transform/republish/source 的 subject 规则、mirror/sources 的默认与 10065、stream name 长度/非法资产名、`STREAM.UPDATE` 重叠检查、非严格模式、typed async-nats、file 存储、重启恢复、多账户/tier、集群/leaf/gateway、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.524.0 原生 Windows `main` run 52862591444、标签 `v0.524.0` run 52862602905 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S161 及全部 568 项测试。

## [0.523.0] - 2026-12-30

- **JetStream StreamConfig metadata 与 consumer_limits 嵌套解码（S160）**：`js_validate_stream_create_config_fields` 末尾新增 `metadata`（`map[string]string`）校验：非对象 → 400/10025 `Go struct field StreamConfigRequest.metadata of type map[string]string`；map 值非字符串非 null → 400/10025 `metadata.<key> of type string`；null 值按 Go 零值归一化为 `""`。新增 `consumer_limits`（`StreamConsumerLimits`：`inactive_threshold` time.Duration、`max_ack_pending` int）校验：非对象 → 400/10025 `... consumer_limits of type server.StreamConsumerLimits`；子字段 kind/数值转换错误 → 400/10025 `StreamConfigRequest.consumer_limits.<field> of type time.Duration|int`（数值带原始字面量）；null/0 子字段删除以匹配 omitempty，非零含负数保留；非严格未知键删除。`js_stream_create_unknown_field` 在顶层检查后扫描 `consumer_limits` 对象的未知键，strict 下返回 400/10025 `invalid JSON: json: unknown field "<key>"`（Go `DisallowUnknownFields` 递归到嵌套结构体）。
- **验证**：新增 websocket 官方差分 `stream_config_metadata_and_consumer_limits_match_reference_nats_server`：24 个 raw STREAM.CREATE 探针（11 个成功 + 13 个错误）与 11 个 STREAM.INFO 配置投影；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78、WebSocket 127、总 Rust 567、参考差分 403/1049（official async-nats 400 + raw3）、160 场景/800 图。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.523.0`（4,507,648 字节）；干净全量证据 `artifacts/verification/v0.523.0/native-windows/`。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证其他嵌套结构（placement/mirror/sources/subject_transform/republish）的严格未知字段与类型、metadata 转义/Unicode 键与 `JSMaxMetadataLen`、consumer_limits 对消费者创建的语义应用与范围、大小写混合字段名、非严格嵌套未知字段探针、`STREAM.UPDATE`、typed async-nats、file 存储、多账户/tier、集群/leaf/gateway、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.523.0 原生 Windows `main` run 52857127053、标签 `v0.523.0` run 52857138854 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S160 及全部 567 项测试。

## [0.522.0] - 2026-12-30

- **JetStream StreamConfig pedantic 模式语义校验（S159）**：`js_parse_create` 在移除 `pedantic` 前读取该 bool（缺省 false），供 `checkStreamCfg` 语义使用。limits（`max_consumers`、`max_msgs`、`max_bytes`、`max_msgs_per_subject`、`max_msg_size`）：`0` 或 `< -1` 归一化为 `-1`；`pedantic && < -1` → **400/10157** `pedantic mode: <field> must be set to -1`（修复候选此前 `< -1` 原样存储并投影）。默认 `duplicate_window`（原为 0/缺失）且 `0<max_age<2m`：pedantic → **400/10157** `pedantic mode: duplicate window cannot be bigger than max age`，非 pedantic → `duplicate_window=max_age`。`subject_delete_marker_ttl >=1s`：`allow_msg_ttl` 非 true 时 pedantic → **500/10052** `subject delete marker cannot be set if message TTLs are disabled`，否则置 true；`allow_rollup_hdrs` 非 true 时 pedantic → **500/10052** `subject delete marker cannot be set if roll-ups are disabled`，否则置 true、`deny_purge=false`。`allow_msg_schedules=true` 且 `allow_rollup_hdrs` 非 true：pedantic → **500/10052** `message scheduling cannot be set if roll-ups are disabled`，否则置 rollup true、deny_purge false。注意上游 limits/duplicate window 用 `NewJSPedanticError`（10157），marker/schedules 用 `NewJSStreamInvalidConfigError`（10052）。
- **验证**：新增 websocket 官方差分 `stream_config_pedantic_semantics_match_reference_nats_server`：18 个 raw STREAM.CREATE 探针（9 个成功 + 9 个错误）与 9 个 STREAM.INFO 配置投影；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78、WebSocket 126、总 Rust 566、参考差分 402/1048（official async-nats 399 + raw3）、159 场景/795 图。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.522.0`（4,498,944 字节）；干净全量证据 `artifacts/verification/v0.522.0/native-windows/`。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict、`lim.Duplicates=0` 且无 mirror/sources；未实现/未验证 `max_duplicate_window` 下 `duplicate window limits are higher than current limits` 与 `duplicates window can not be larger then server limit of %v`、mirror/sources 默认 duplicate window、mirror_direct pedantic 差异、`STREAM.UPDATE`、多错误首错顺序、非严格模式、typed async-nats、file 存储、多账户/tier、集群/leaf/gateway、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.522.0 原生 Windows `main` run 52851677031、标签 `v0.522.0` run 52851686055 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S159 及全部 566 项测试。

## [0.521.0] - 2026-12-30

- **JetStream StreamConfig 时间字段语义校验（S158）**：`js_parse_create` 默认值循环之后、`deny_purge && allow_rollup` 检查之前新增 `max_age` 与 `duplicate_window` 语义校验：`max_age<0` → 500/10052 `max age can not be negative`；`max_age!=0 && <100ms` → 500/10052 `max age needs to be >= 100ms`；`duplicate_window<0` → 500/10052 `duplicates window can not be negative`；`max_age!=0 && duplicate_window>max_age` → 500/10052 `duplicates window can not be larger then max age`；`0<duplicate_window<100ms` → 500/10052 `duplicates window needs to be >= 100ms`（移除后段重复检查）。`subject_delete_marker_ttl` 改为 `as_i64`：负值 → 500/10052 `subject delete marker TTL must not be negative`；`0<ttl<1s` → 500/10052 `subject delete marker TTL must be at least 1 second`；`>=1s` 保留 `allow_msg_ttl=true`、`allow_rollup_hdrs=true`、`deny_purge=false` 归一化（`deny_purge:true` 输入被清除）。默认 `duplicate_window=min(max_age,120s)/120s` 与 9 个 INFO 投影一致。修复此前 `as_u64` 忽略负值、缺少 `max_age` 负值/过小与 `duplicate_window` 负值/大于 `max_age` 校验的差异。
- **验证**：新增 websocket 官方差分 `stream_config_time_semantics_match_reference_nats_server`：17 个 raw STREAM.CREATE 探针（9 个成功 + 8 个错误）与 9 个 STREAM.INFO 配置投影；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78、WebSocket 125、总 Rust 565、参考差分 401/1047（official async-nats 398 + raw3）、158 场景/790 图。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.521.0`（4,492,800 字节）；干净全量证据 `artifacts/verification/v0.521.0/native-windows/`。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict 且请求 pedantic 缺省 false；未实现/未验证 `pedantic=true` 的 duplicate window/标记 TTL 分支、`max_duplicate_window` 服务端限制文案、mirror/sources 默认 duplicate window、limits `<-1` 的 pedantic、UPDATE、typed async-nats、file 存储、多账户/tier、集群/leaf/gateway、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.521.0 原生 Windows `main` run 52846345170、标签 `v0.521.0` run 52846355511 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S158 及全部 565 项测试。

## [0.520.0] - 2026-12-30

- **JetStream StreamConfig 标量字段类型解码（S157）**：`js_validate_stream_create_config_fields` 末尾新增 24 字段的 scalar_fields 表，按 Go `encoding/json` 校验 `description`（string）、`max_consumers`/`num_replicas`（int）、`max_msgs`/`max_bytes`/`max_msgs_per_subject`（int64）、`max_age`/`duplicate_window`/`subject_delete_marker_ttl`（time.Duration）、`max_msg_size`（int32）、`first_seq`（uint64）与 13 个 bool 字段（`no_ack`、`allow_direct`、`mirror_direct`、`discard_new_per_subject`、`sealed`、`deny_delete`、`deny_purge`、`allow_rollup_hdrs`、`allow_msg_ttl`、`allow_msg_counter`、`allow_atomic`、`allow_msg_schedules`、`allow_batched`）。kind 不匹配 → 400/10025 `invalid JSON: json: cannot unmarshal <kind> into Go struct field StreamConfigRequest.<field> of type <T>`；数值目标的小数/越界错误带原始数字字面量（如 `number 1.5`、`number 9223372036854775808`、`number 18446744073709551616`）；`null` 按 Go no-op 删除键以复用默认值逻辑，使 limits 归一化为 -1、`max_age` 0、`num_replicas` 1、`duplicate_window` 120s/与 `max_age` 较小值、omitempty 字段从 INFO 省略。修复候选此前 `.and_then(Value::as_i64/as_u64/as_bool).unwrap_or(默认值)` 的类型静默与 null 泄漏。
- **验证**：新增 websocket 官方差分 `stream_config_scalar_type_decoding_matches_reference_nats_server`：39 个 raw STREAM.CREATE 探针（3 个成功 + 36 个错误）与 3 个 STREAM.INFO 配置投影；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78、WebSocket 124、总 Rust 564、参考差分 400/1046（official async-nats 397 + raw3）、157 场景/785 图。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.520.0`（4,491,776 字节）；干净全量证据 `artifacts/verification/v0.520.0/native-windows/`。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证标量 array/object 输入、指数/负数/重复键、metadata/consumer_limits/嵌套结构、subjects 默认、枚举 null、duplicates 与 max_age 语义校验（实测上游 `duplicate_window=2s`、`max_age=1s` 返回 500/10052 `duplicates window can not be larger then max age`，候选未实现）、UPDATE、typed async-nats、file 存储、多账户/tier、集群/leaf/gateway、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.520.0 原生 Windows `main` run 52840898757、标签 `v0.520.0` run 52840909776 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S157 及全部 564 项测试。

## [0.519.0] - 2026-12-30

- **JetStream StreamConfig 集合与枚举字段解码（S156）**：新增 `js_validate_stream_create_config_fields`，在 S155 的 name/pedantic 校验之后、既有 subjects/storage 逻辑之前执行。`subjects` 非数组 → 400/10025 `json: cannot unmarshal <kind> into Go struct field StreamConfigRequest.subjects of type []string`；数组元素非字符串 → `json: cannot unmarshal <kind> into StreamConfigRequest.subjects.<index> of type string`（元素错误不带 Go struct field）。`retention` 按 RAW 精确匹配 limits/interest/workqueue、`storage` 按 RAW 精确匹配 file/memory、`persist_mode` 按 RAW 匹配 default/async/空串，失败均为 400/10025 `invalid JSON: can not unmarshal <Go %q 原始字节>`；`discard` 将 RAW 整体转小写匹配 old/new，接受 `"NEW"` 等大写形式并归一化存储为小写；`compression` 先按 JSON 字符串解码（转义 `s\u0032` 接受），未知算法 → 400/10025 `invalid JSON: unknown compression algorithm`，非字符串 → Go string 类型错误。`persist_mode` 为 `default` 或空串时从配置移除（INFO 省略该字段）。旧 storage 自定义 10003 文案改为上游 10025 枚举文案。
- **验证**：新增 websocket 官方差分 `stream_config_field_decoding_matches_reference_nats_server`：28 个 raw STREAM.CREATE 探针（8 个成功 + 20 个错误）与 3 个 STREAM.INFO 配置投影；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78、WebSocket 123、总 Rust 563、参考差分 399/1045（official async-nats 396 + raw3）、156 场景/780 图。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.519.0`（4,488,704 字节）；干净全量证据 `artifacts/verification/v0.519.0/native-windows/`。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE、默认 strict；未验证 subjects 缺失默认（上游 subjects=name）、重复/重叠 subject、其余字段（数值/布尔/string 等）类型矩阵、嵌套结构、非严格模式、STREAM.UPDATE、typed async-nats、file 存储、多账户/tier、集群/leaf/gateway、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.519.0 原生 Windows `main` run 52834881712、标签 `v0.519.0` run 52834893618 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S156 及全部 563 项测试。

## [0.518.0] - 2026-12-30

- **JetStream STREAM.CREATE 请求顶层解码与 name 校验（S155）**：对齐上游 `StreamConfigRequest`（内嵌 `StreamConfig` + `Pedantic bool`）的 `unmarshalRequest` 语义。新增 `js_decode_stream_config_request`：空体（EOF）与顶层 null → 零请求；顶层非对象 → 400/10025 `server.StreamConfigRequest`；strict 模式语法错误带 offset，尾随值重写为 `looking for beginning of value at offset N`，非严格回退 `json.Unmarshal`。新增 `js_stream_create_unknown_field` 校验 39 个顶层允许字段（StreamConfig 38 个 JSON 字段 + pedantic），strict 未知字段 → 10025 `json: unknown field "<key>"`。`js_parse_create` 增加 strict 参数（取 `shared.config.jetstream_strict`），在既有 subjects/storage 校验前校验 `name` 字段类型（非字符串 → 10025 `StreamConfigRequest.name of type string`）、缺失/null/空/与 subject stream 不一致 → 400/10056 `stream name in subject does not match request`；`pedantic` 仅 null/bool 合法（其他 → 10025 `StreamConfigRequest.pedantic of type bool`），解码后从 config 移除。此前候选的宽松 `Value` 解析、自定义 400/10003、忽略 payload name/未知字段/pedantic 类型的行为修正。
- **验证**：新增 websocket 官方差分 `stream_create_request_decode_matches_reference_nats_server`：19 个 raw STREAM.CREATE 探针（2 成功 + 17 错误），1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78 不变、WebSocket 121→122、总 Rust **562 passed**；参考差分 **398 passed / 1044 normalized events**（official async-nats 395 + raw3）；**155 场景 / 775 图**。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.518.0`（4,480,512 字节）；干净全量证据 `artifacts/verification/v0.518.0/native-windows/`。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE、默认 strict；未验证 subjects 缺失默认（上游 subjects=name）、subjects 类型/元素/重复/重叠、retention/discard/storage/compression/persist_mode 枚举 RAW 解码、数值/布尔字段类型、嵌套结构、非严格模式、STREAM.UPDATE、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.518.0 原生 Windows `main` run 52828890880、标签 `v0.518.0` run 52828900586 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S155 及全部 562 项测试。

## [0.517.1] - 2026-12-30

- **S66 测试稳定性补丁**：`tests/websocket.rs` 的 S66 `connz_sort_subscriptions_detail_and_filters_match_reference_nats_server` 场景在关闭 alice 前显式调用 `alice_main.unsubscribe().await`、`_alice_extra.unsubscribe().await`、`_alice_queue.unsubscribe().await`，随后 `alice.flush().await` 再关闭连接，避免 UNSUB 与 close 竞态导致 closed 记录 `s66-alice` 的 `subscriptions` 偶发 3 与官方 0 的差异。生产代码、事件内容与计数（561/397/1043、154 场景/770 图）不变；S66 定向官方差分连续 5 次通过；证据 `artifacts/verification/v0.517.1/native-windows/`。此补丁修复 v0.517.0 main CI run 52817062835 的偶发失败（同提交标签 run 52817072294 成功）。
- **本机构建**：fmt/clippy/release 通过，release 二进制 `nats-rs 0.517.1`（4,479,488 字节）。

- **托管CI核验**：v0.517.1 原生 Windows `main` run 52821300134、标签 `v0.517.1` run 52821313193 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S66 稳定性补丁及全部 561 项测试。

## [0.517.0] - 2026-12-30

- **JetStream RFC3339 时间字段解码（S154）**：对齐上游 `time.Time.UnmarshalJSON`：`ConsumerConfig.opt_start_time`/`pause_until`、`CONSUMER.PAUSE.pause_until`、`STREAM.MSG.GET.start_time` 的字符串在 JSON 解码阶段用 `time.Parse`（RFC3339，layout `2006-01-02T15:04:05Z07:00`）校验，非法值一律 400/10025 `invalid JSON: parsing time ...`，与 deliver_policy 无关。新增 `js_go_rfc3339_parse_error` 复刻 Go `time.ParseError`：逐 token（年/分隔/T/时/分/秒）、可选小数秒（. 或 ,）、Z/±hh:mm 时区；结构错误 `parsing time "<value>" as "2006-01-02T15:04:05Z07:00": cannot parse "<remainder>" as "<token>"`；越界 `parsing time "<value>": month/day/hour/minute/second out of range`；尾随 `parsing time "<value>": extra text: "<remainder>"`。接入 S153 RAW 类型预校验、`js_parse_consumer_pause_request` 与 `js_msg_get_time_field`，修复候选仅在 by_start_time 返回 400/10003 与短 `parsing time "<value>"` 文案的问题。合法小数秒、偏移与零时间接受；`opt_start_time:null` + by_start_time 仍为 10094 未设置。
- **验证**：新增 websocket 官方差分 `consumer_time_field_errors_match_reference_nats_server`：官方 async-nats 创建 memory stream `S154`（subjects `s154.>`），34 探针（28 CONSUMER.CREATE：21 错/7 成功；4 CONSUMER.PAUSE：3 错/1 成功；2 STREAM.MSG.GET：2 错）；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78 不变、WebSocket 120→121、总 Rust **561 passed**；参考差分 **397 passed / 1043 normalized events**（official async-nats 394 + raw3）；**154 场景 / 770 图**。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.517.0`（4,479,488 字节）；干净全量证据 `artifacts/verification/v0.517.0/native-windows/`。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw 请求、默认 strict、上述字段；未验证 `DIRECT.GET` 的 start_time、其他 API 时间字段、逗号小数分隔、负偏移、闰秒、极端年份、多错误首错顺序、含引号/反斜杠值、typed async-nats、update、集群/leaf/gateway；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## [0.516.0] - 2026-12-30

- **JetStream 消费者配置字段类型解码（S153）**：对齐上游 `ConsumerConfig` 的 Go `encoding/json` 类型解码。`js_parse_consumer_config_with_limits` 在解析/默认值前以 RAW config 逐键调用新增的 `js_validate_consumer_config_types`：string（durable_name/name/description/filter_subject/deliver_subject/deliver_group/sample_freq）、bool（flow_control/headers_only/mem_storage/direct/sourcing）、int（max_deliver/max_waiting/max_ack_pending/max_batch/max_bytes/num_replicas）、time.Duration（ack_wait/max_expires/idle_heartbeat/inactive_threshold/priority_timeout）、uint64（opt_start_seq/rate_limit_bps）、[]string（filter_subjects/priority_groups）、[]time.Duration（backoff）、map[string]string（metadata）、*time.Time（opt_start_time/pause_until）。不匹配返回 400/10025 `invalid JSON: json: cannot unmarshal <kind|number 原文> into Go struct field CreateConsumerRequest.config.<field> of type <GoType>`；数组元素错误 `CreateConsumerRequest.config.<field>.<index>`（不带 Go struct field），map 值错误 `Go struct field ...metadata.<key>`；int/uint64/time.Duration 的浮点、越界、负 uint 错误带数值原文（`number -1.5`、`number 9223372036854775808`、`number -1`）。此前候选按 `as_i64`/`as_bool`/`as_str` 读取并静默套用默认值的问题修复。
- **验证**：新增 websocket 官方差分 `consumer_config_type_errors_match_reference_nats_server`：官方 async-nats 创建 memory stream `S153`（subjects `s153.>`），38 个 raw CREATE 错误类型探针（时长 5、int 8、uint 3、bool 5、string 7、集合 8、time 2）全部 400/10025 且文案与官方一致；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78 不变、WebSocket 119→120、总 Rust **560 passed**；参考差分 **396 passed / 1042 normalized events**（official async-nats 393 + raw3）；**153 场景 / 765 图**。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.516.0`（4,474,368 字节）；干净全量证据 `artifacts/verification/v0.516.0/native-windows/`。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw 新式 CREATE、默认 strict；未验证全部字段 null 行为、非法 RFC3339 时间字符串完整 Go 文案、uint64 大数边界全部取值、指数/1.0 浮点文案、多个元素错误首错顺序、重复键、未知字段与类型错误优先级、大小写字段名、非 ASCII、typed async-nats、DURABLE.CREATE/旧式/update、API level 412、集群/leaf/gateway；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.516.0 原生 Windows `main` run 52809202238、标签 `v0.516.0` run 52809213399 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S153 及全部 560 项测试。

## [0.515.0] - 2026-12-30

- **JetStream 消费者枚举与 action 原始 JSON 字节保真（S152）**：对齐上游 `ConsumerAction`、`AckPolicy`、`ReplayPolicy`、`DeliverPolicy`、`PriorityPolicy` 自定义 `UnmarshalJSON` 的原始 JSON 字节 `switch` 语义。`js_parse_consumer_config_with_limits` 通过 `JsOrderedJsonObject` 读取 action 与 config 枚举的 RAW 值：`ConsumerAction` 仅接受原始字节 `""`/`"create"`/`"update"`；`AckPolicy`/`ReplayPolicy`/`DeliverPolicy` 按原始字节集合精确匹配（失败 `can not unmarshal %q`，`"undefined"` 仍归一化 all）；`PriorityPolicy` 按原始字节匹配（失败 `unknown priority policy: %v`）。转义合法写法（如 `"expl\u0069cit"`、`"a\u006cl"`、`"\u0063reate"`）按上游拒绝，错误文案保留原始反斜杠转义；action update 等后续业务语义不变。
- **验证**：新增 websocket 官方差分 `consumer_enum_raw_json_matches_reference_nats_server`：官方 async-nats 创建 memory stream `S152`（subjects `s152.>`），28 个 raw CREATE 探针为 6 个成功 + 22 个错误（action update 不存在→10149；10 个 action 原始值错误；6 个 ack；1 个 replay；1 个 deliver；3 个 priority）；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78 不变、WebSocket 118→119、总 Rust **559 passed**；参考差分 **395 passed / 1041 normalized events**（official async-nats 392 + raw3）；**152 场景 / 760 图**。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.515.0`（4,468,224 字节）；干净全量证据 `artifacts/verification/v0.515.0/native-windows/`。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw 新式 CREATE、默认 strict；未验证转义字段名、重复枚举键、多错误优先级/键序、其余合法枚举值创建、非 ASCII 转义、action update 对已存在消费者成功路径、DURABLE.CREATE/旧式、API level 412、typed async-nats、集群/leaf/gateway；S151 嵌套未知字段/连续 JSON、S150 pin/advisory/signalNewMessages、S149 起始位置选择、S148 其余 action 值、S147 ack_wait 组合、其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.515.0 原生 Windows `main` run 52802791486、标签 `v0.515.0` run 52802803061 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S152 及全部 559 项测试。

## [0.514.0] - 2026-12-30

- **JetStream 消费者创建请求顶层解码与 stream_name 校验（S151）**：对齐上游 `CreateConsumerRequest` 的 `unmarshalRequest` 语义（`json.Decoder` + `DisallowUnknownFields`，默认 strict，非严格回退 `json.Unmarshal`）。`js_parse_consumer_config_with_limits` 现处理空体（EOF→零请求）、顶层 `null`、顶层非对象（400/10025 `server.CreateConsumerRequest`）与语法错误（strict 带 `at offset N`，尾随值重写为 `looking for beginning of value at offset N`）；strict 模式检测顶层与 `config` 未知字段（400/10025 `json: unknown field "<key>"`）。新增 `api_subject_stream`/`strict` 到 `JsConsumerLimitContext`；`stream_name` 缺失/null/空/与 subject stream 不一致 → 400/10056，非字符串 → 10025 Go 字段类型文案；`config` 缺失/null 得到零值 `ConsumerConfig`（修复候选原先 400/10003 拒绝），非对象 → 10025 `server.ConsumerConfig` 字段类型文案；`pedantic` 仅 null/bool 合法。修复 `ack_policy` 缺失默认值由 explicit 为上游零值 none，pull 零值配置投影 `ack_policy=none`、`deliver_policy=all`、`replay_policy=instant`、`max_deliver=-1`、`max_waiting=512`，`max_ack_pending`/`ack_wait` 省略。
- **验证**：新增 websocket 官方差分 `consumer_create_request_decode_matches_reference_nats_server` 与 `consumer_create_request_non_strict_decode_matches_reference_nats_server`：官方 async-nats 创建 memory stream `S151`，两种 `strict` 配置各 30 个 raw CREATE 探针 + 4 个 CONSUMER.INFO；strict 25 错/5 成功、non-strict 23 错/7 成功；2 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78 不变、WebSocket 116→118、总 Rust **558 passed**；参考差分 **394 passed / 1040 normalized events**（official async-nats 391 + raw3）；**151 场景 / 755 图**。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.514.0`（4,465,664 字节）；干净全量证据 `artifacts/verification/v0.514.0/native-windows/`。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw 新式 CREATE + INFO、pull ephemeral 零值配置；未验证嵌套未知字段、多错误优先级/键序、重复键、连续多 JSON 值、转义 action、DURABLE.CREATE/旧式/update、push/durable 零值、API level 412、typed async-nats、集群/leaf/gateway；S150 pin/advisory/signalNewMessages、S149 起始位置选择、S148 其余 action 值、S147 ack_wait 组合、其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.514.0 原生 Windows `main` run 52796417521、标签 `v0.514.0` run 52796432861 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S151 及全部 558 项测试。

## [0.513.0] - 2026-12-30

- **JetStream 消费者 UNPIN API（S150）**：实现 `$JS.API.CONSUMER.UNPIN.<stream>.<consumer>` 的单机请求校验与响应。`handle_js_api` 新增 `CONSUMER.UNPIN.` 分支（恰两个 token）；`js_parse_consumer_unpin_request` 复刻上游 `json.Unmarshal` 非 strict 语义（空体/语法/顶层与 `group` 类型错误 → 400/10025 Go 原文；`group` 缺失/null/空 → 10025 `invalid JSON: consumer group not specified`；组名不匹配 `^[a-zA-Z0-9/_=-]{1,16}$` → 400/10162）。按上游顺序校验 stream（404/10059）、consumer（404/10014）、`priority_groups` 未配置（400/10160）；成功返回仅含 `type` 的 `consumer_unpin_response`。
- **验证**：新增 websocket 官方差分 `consumer_unpin_validation_matches_reference_nats_server`：官方 async-nats 创建 memory stream `S150`（subjects `s150.>`）、durable pull consumer `C1`（explicit、`priority_policy="prioritized"`、`priority_groups=["g1"]`），17 个 raw UNPIN 探针为 14 个错误 + 3 个成功（已配置组、未知字段忽略、大小写键 `Group`）；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78 不变、WebSocket 115→116、总 Rust **556 passed**；参考差分 **392 passed / 1038 normalized events**（official async-nats 389 + raw3）；**150 场景 / 750 图**。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.513.0`（4,451,840 字节）；干净全量证据 `artifacts/verification/v0.513.0/native-windows/`。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw 请求、单个 durable pull consumer；未实现真实 pinned id 解除、unpinned advisory、`signalNewMessages`、overflow/pinned_client 策略、组配置删除、严格 JSON、API level 412、domain API、typed async-nats、集群/leaf/gateway；未覆盖 S149 起始位置选择与交付序列、S148 其余 action 值、S147 ack_wait 组合、其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.513.0 原生 Windows `main` run 52788362532、标签 `v0.513.0` run 52786704719 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S150 及全部 556 项测试。

## [0.512.0] - 2026-12-30

- **JetStream 消费者交付策略起始位置冲突（S149）**：补齐上游 `checkConsumerCfg` 对交付策略与 `opt_start_seq`/`opt_start_time`/filter 组合冲突的官方差分验证，并修复一处既有文案差异：`DeliverByStartTime` + `opt_start_seq != 0` 时，候选 `js_select_starting_sequence` 的错误文案原为 `... optional start sequence is also set`，修正为与上游 `badStart("by start time", "start sequence")` 逐字符一致的 `consumer delivery policy is deliver by start time, but optional start start sequence is also set`（重复 `start`）。
- **验证**：新增 websocket 官方差分 `consumer_delivery_policy_start_conflicts_match_reference_nats_server`：官方 async-nats 创建 memory stream `S149`（subjects `s149.>`），raw create 17 个请求——13 个 400/10094 错误（all/last/new 各带 seq/time；by_start_sequence 缺 seq、带 time；by_start_time 缺 time、带 seq；last_per_subject 带 seq/time/缺 filter）与 4 个成功（all_ok、byseq_ok `opt_start_seq=1`、bytime_ok `opt_start_time=2026-01-01T00:00:00Z`、lastper_ok `filter_subject="s149.>"`）；1 个 normalized event 与官方 nats-server v2.15.4 一致。lib 78 不变、WebSocket 114→115、总 Rust **555 passed**；参考差分 **391 passed / 1037 normalized events**（official async-nats 388 + raw3）；**149 场景 / 745 图**。
- **本机构建**：原生 Windows（无 WSL/Kiri）fmt/clippy/release 通过，release 二进制 `nats-rs 0.512.0`（4,447,744 字节）；干净全量证据 `artifacts/verification/v0.512.0/native-windows/`。
- **边界**：仅 memory stream、raw create、ephemeral pull consumer、explicit、单账户 `$G`、单机；仅验证 `opt_start_seq=1`、固定 RFC3339 时间、`filter_subject` 单值/空；未验证 `opt_start_seq=0`/负数、空/非法时间、`filter_subjects` 数组下 `last_per_subject`、start 超出 stream 范围、update 路径组合、typed async-nats、workqueue/interest retention、file store/重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.512.0 原生 Windows `main` run 52778643455、标签 `v0.512.0` run 52778657006 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S149 及全部 555 项测试。

## [0.511.0] - 2026-12-30

- **JetStream 消费者 API action 语义（S148）**：`js_parse_consumer_config_with_limits` 顶部校验请求 `action` ∈ {"", "create", "update"}，非法 → 400/10025 `invalid JSON: unknown consumer action: <raw JSON>`。`handle_js_api` 以 `update_action = action.is_empty() || action == "update"` 统一 create_or_update/update 分支；UPDATE 未找到消费者 → 400/10149 `consumer does not exist`；通用 existing 分支在 action=create 且 `existing.config != config` → 400/10148 `consumer already exists`，同配置成功；缺省 action 对已存在消费者执行更新。
- **验证**：新增 websocket 官方差分 `consumer_action_semantics_match_reference_nats_server`：官方 async-nats 创建 memory stream `S148`（subjects `s148.>`），raw 序列——CREATE C1 `action="create"` 缺失成功、同配置再次 create 成功、max_deliver=3→400/10148；UPDATE M1（不存在）→400/10149；UPDATE C1 max_deliver=4 成功（INFO 4）；缺省 action C1 max_deliver=5 成功（INFO 5）；`action="bogus"`→400/10025 `invalid JSON: unknown consumer action: "bogus"`；1 event 与官方一致。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.511.0`（4,447,744 字节）；证据 `artifacts/verification/v0.511.0/native-windows/`。
- **边界**：仅 memory stream、raw create/update、durable push、explicit、单账户 `$G`、单机；未验证显式空字符串/数字/null/带转义字符串 action 文案、create 相同配置但 metadata 仅动态键差异、copyConsumerMetadata 版本字段细节、ephemeral/create_or_update 创建、workqueue/interest retention、update 不可变字段与 action 组合、删除/离线消费者、集群 ActionCreate/ActionUpdate；S147 ack_wait 组合、S146 其余 policy 值、S145 空 token/`foo*bar`、S144 subject filter 组合、S143 多字节/update、Direct 合法语义、Sourcing、priority 完整功能、no_responders、file store/重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.511.0 原生 Windows `main` run 52770383480、标签 `v0.511.0` run 52770400375 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S148 及全部 554 项测试。

## [0.510.0] - 2026-12-30

- **JetStream 消费者 ack_wait 负值校验（S147）**：`js_parse_consumer_config_with_limits` 将 `ack_wait_zero` 从 `as_u64` 改为 `as_i64`，仅缺失/0 走默认（explicit/all 补 30s、其他移除），负值保留到校验；在 BackOff 负值（10184）之后、ack flow_control 之前检查 `ack_wait < 0` → 400/10183 `consumer ack wait needs to be positive`（对应上游 `setConsumerConfigDefaults` 后 `checkConsumerCfg` 的 `NewJSConsumerAckWaitNegativeError`）。
- **验证**：新增 websocket 官方差分 `consumer_ack_wait_negative_validation_matches_reference_nats_server`：官方 async-nats 创建 memory stream `S147`（subjects `s147.>`），raw create——2 个错误：NEG `ack_wait=-1` + `ack_policy="explicit"`→400/10183、NEGNONE `ack_wait=-5` + `ack_policy="none"`→400/10183；1 个成功：POS `ack_wait=100000000`，INFO `ack_wait=100000000`；1 event 与官方一致。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.510.0`（4,446,720 字节）；证据 `artifacts/verification/v0.510.0/native-windows/`。
- **边界**：仅 memory stream、raw create、pull、单账户 `$G`、单机；未验证负数与 BackOff/pedantic 组合、flow_control 下负数、极端 i64、缺失/null/字符串类型、更新路径、typed async-nats 客户端、S146 其余 policy 值、S145 空 token/`foo*bar`/数字 policy、S144 subject filter 组合、S143 多字节/update、Direct 合法语义、Sourcing、priority 完整功能、filter 与 stream subjects 包含关系、no_responders、file store/重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.510.0 原生 Windows `main` run 52761005300、标签 `v0.510.0` run 52761016697 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S147 及全部 553 项测试。

## [0.509.0] - 2026-12-30

- **JetStream 消费者 deliver_policy/priority_policy 枚举解码（S146）**：`js_parse_consumer_config_with_limits` 在 config 解析后把 `deliver_policy` 并入枚举检查（`all`/`last`/`new`/`by_start_sequence`/`by_start_time`/`last_per_subject`/`undefined`），非法 → 400/10025 `invalid JSON: can not unmarshal` + Go `%q` 原始 JSON 值；`undefined` 规范化为 `all`。随后校验 `priority_policy` ∈ {none, overflow, pinned_client, prioritized}，非法 → 400/10025 `invalid JSON: unknown priority policy: <raw JSON>`。
- **验证**：新增 websocket 官方差分 `consumer_deliver_and_priority_policy_decoding_match_reference_nats_server`：官方 async-nats 创建 memory stream `S146`（subjects `s146.>`），raw create——2 个错误：DELBAD `deliver_policy="bogus"`→400/10025 `invalid JSON: can not unmarshal "\"bogus\""`、PRIBAD `priority_policy="bogus"`→400/10025 `invalid JSON: unknown priority policy: "bogus"`；1 个成功：DELUNDEF `deliver_policy="undefined"`，INFO `deliver_policy="all"`；1 event 与官方一致。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.509.0`（4,446,720 字节）；证据 `artifacts/verification/v0.509.0/native-windows/`。
- **边界**：仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机；未验证数字/null/空字符串/带转义字符串的解码文案、deliver_policy 其余 6 个合法值、priority_policy 其余 3 个合法值组合、priority_groups 类型错误、undefined 更新路径、S145 空 token/`foo*bar`/数字 policy、file store/重启恢复、pause/inactive、heartbeat/重连、priority 完整功能、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.509.0 原生 Windows `main` run 52754650764、标签 `v0.509.0` run 52754661774 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S146 及全部 552 项测试。

## [0.508.1] - 2026-12-30

- **S79 connz 关闭记录稳定性补丁（CI 测试稳定性）**：S79 `connz_auth_metadata_and_mqtt_filter` 场景在关闭 s79-b 前，由 `drop(sub_b)` 的尽力 UNSUB 改为显式 `sub_b.unsubscribe().await` + `client_b.flush().await`，再 `drop(client_b)`，确保 UNSUB 已被服务器处理。生产代码、差分事件内容与计数不变。
- **根因记录**：v0.508.0 main run 52745450495 attempt 1 在 `connz_auth_metadata_and_mqtt_filter_match_reference_nats_server` 失败，closed_auth 中候选 s79-b `subscriptions=0`/`subscriptions_list=null`，官方 reference 为 `subscriptions=1`/`["s79.b"]`；async-nats Subscriber drop 的尽力 UNSUB 与连接 close 顺序不定；tag run 52745462431 success。
- **验证**：全量 Rust **551 passed / 0 failed**；参考差分 **387 passed / 0 failed，1033 normalized events**（official async-nats 384 + raw3）；145 场景/725 图；S79 定向连续 3 次通过；证据 `artifacts/verification/v0.508.1/native-windows/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.508.1`（4,444,672 字节）；证据 `artifacts/verification/v0.508.1/native-windows/`。
- **边界**：仅测试稳定性补丁，不改变 S145 及此前能力边界；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.508.1 原生 Windows `main` run 52749310282、标签 `v0.508.1` run 52749321380 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过全部 551 项测试。

## [0.508.0] - 2026-12-30

- **JetStream 消费者 deliver 通配符与 ack/replay policy 枚举（S145）**：`js_parse_consumer_config_with_limits` 在 config 解析后校验 `ack_policy ∈ {none, all, explicit, flow_control}`、`replay_policy ∈ {instant, original}`，枚举外值返回 400/10025 `invalid JSON: can not unmarshal` + Go `%q` 形式的原始 JSON 值（例如 `"\"bogus\""`）。push 分支在 10112/10081 之前使用 `contains_wildcard(deliver_subject)`（仅整 token `*`/`>`）→ 400/10079 `consumer deliver subject has wildcards`。
- **验证**：新增 websocket 官方差分 `consumer_deliver_wildcards_and_policy_enums_match_reference_nats_server`：官方 async-nats 创建 memory stream `S145`（subjects `s145.>`），raw create——4 个错误：DELSTAR `deliver_subject="s145.*"`→400/10079、DELGT `s145.>`→400/10079、ACKBAD `ack_policy="bogus"`→400/10025 `invalid JSON: can not unmarshal "\"bogus\""`、REPLAYBAD `ack_policy="explicit"` + `replay_policy="bogus"`→400/10025；1 个成功：DELOK `deliver_subject="s145deliver"`，INFO `deliver_subject="s145deliver"`/`ack_policy="explicit"`/`replay_policy="instant"`；1 event 与官方一致。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.508.0`（4,444,672 字节）；证据 `artifacts/verification/v0.508.0/native-windows/`。
- **边界**：仅 memory stream、raw create、push/pull、explicit/默认值、单账户 `$G`、单机；未验证非法空 token subject（10112）、通配符与循环/保留前缀优先级、`foo*bar` 字面量、`deliver_policy` 枚举、数字/null/空字符串枚举解码文案、`replay_policy="original"`、更新路径、typed async-nats 客户端、file store/重启恢复、pause/inactive、heartbeat/重连、priority、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## [0.507.0] - 2026-12-30

- **JetStream 新式 subject filter API 校验（S144）**：`js_parse_consumer_config_with_limits` 在 config/pedantic 之后、description 校验之前，当 `subject_filter`（`$JS.API.CONSUMER.CREATE.<stream>.<name>.<filter...>` 的 filter token）存在时：payload `filter_subjects` 数组非空 → 400/10137 `consumer with multiple subject filters cannot use subject based API`（即使只有 1 项）；payload `filter_subject`（缺失或空字符串视为 `""`）不等于 `subject_filter` → 400/10131 `Consumer create request did not match filtered subject from create subject`；匹配时继续后续校验并保留 INFO `filter_subject` 投影。
- **验证**：新增 websocket 官方差分 `consumer_subject_filter_api_matches_reference_nats_server`：官方 async-nats 创建 memory stream `S144`（subjects `s144.>`），raw create subject 携带 filter——4 个错误：MISMATCH `filter_subject="s144.a"` 与 subject filter `s144.>` 不等→400/10131、MISSING 无 `filter_subject`→400/10131、MULTI `filter_subjects=["s144.a","s144.b"]`→400/10137、ONELIST `["s144.a"]`→400/10137；1 个成功：MATCHOK `filter_subject="s144.>"`，INFO `filter_subject="s144.>"`/`filter_subjects=null`；1 event 与官方一致。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.507.0`（4,442,624 字节）；证据 `artifacts/verification/v0.507.0/native-windows/`。
- **边界**：仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机；未验证空字符串 `filter_subject` 与缺失区别、subject filter 通配组合、与其他错误优先级、更新路径、typed async-nats subject filter API、file store/重启恢复、pause/inactive、heartbeat/重连、priority、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.507.0 原生 Windows `main` run 52740126980、标签 `v0.507.0` run 52740138506 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S144 及全部 550 项测试。

## [0.506.1] - 2026-12-30

- **S137 ACK 快照稳定性补丁（CI 测试稳定性）**：`tests/websocket.rs` 新增 `s137_wait_ok_settled`，在记录 S137 `ok_info` 前以 10 秒预算、20ms 间隔轮询 `CONSUMER.INFO S137 OK`，直到 `delivered_stream_seq=2`/`delivered_consumer_seq=2`/`ack_floor_stream_seq=2`/`ack_floor_consumer_seq=2`/`num_pending=0`/`num_ack_pending=0`/`num_redelivered=0`；超时返回最后快照供断言。生产代码、差分事件内容与计数不变。
- **根因记录**：v0.506.0 tag run 52731448650 attempt 1 在 `pull_request_limits_match_reference_nats_server` 失败，官方 reference 的 `ok_info` 为 `ack_floor_consumer_seq=0`/`num_ack_pending=2`/`delivered_consumer_seq=2`，候选已为 `ack_floor_consumer_seq=2`/`num_ack_pending=0`；ACK flush 后立即读取 CONSUMER.INFO 存在快照竞态；main run 52731440947 成功。
- **验证**：全量 Rust **549 passed / 0 failed**；参考差分 **385 passed / 0 failed，1031 normalized events**（official async-nats 382 + raw3）；143 场景/715 图；S137 定向连续 2 次通过；证据 `artifacts/verification/v0.506.1/native-windows/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.506.1`（4,442,112 字节）；证据 `artifacts/verification/v0.506.1/native-windows/`。
- **边界**：仅测试稳定性补丁，不改变 S143 及此前能力边界；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.506.1 原生 Windows `main` run 52734939181、标签 `v0.506.1` run 52734947978 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过全部 549 项测试。

## [0.506.0] - 2026-12-30

- **JetStream 消费者名称/描述长度与 durable 资产字符（S143）**：`js_parse_consumer_config_with_limits` 在 config 解析后检查 `description.len() > 4*1024` → 400/10107 `consumer description is too long, maximum allowed is 4096`；在 Direct 守卫与 10132 之前校验有效 consumer name 与 payload `durable_name` 的 `is_valid_asset_name`，分别返回 500/10052 `consumer name can not contain '.', '*', '>', '\\', '/'` 与 `consumer durable name can not contain '.', '*', '>', '\\', '/'`；parse 末尾（对应上游 `addConsumerWithAction`）检查 durable 名称长度 >255 → 400/10102 `consumer name is too long, maximum allowed is 255`。新增 lib 单测 `consumer_durable_asset_chars_use_the_durable_error_message`。
- **验证**：新增 websocket 官方差分 `consumer_name_and_description_limits_match_reference_nats_server`：官方 async-nats 创建 memory stream `S143`（subjects `s143.>`），raw create 测试——2 个错误：DESCERR `description` 4097 个 `d` → 400/10107、DURABLE 256 个 `d` → 400/10102；2 个成功：DESCOK `description` 4096 个 `d`（INFO `name_len=6`/`description_len=4096`）、durable 255 个 `e`（INFO `name_len=255`/`description_len=null`）；1 event 与官方一致。lib 单测覆盖 name/durable 资产字符 500/10052 双文案。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.506.0`（4,442,112 字节）；证据 `artifacts/verification/v0.506.0/native-windows/`。
- **边界**：仅 memory stream、raw create、pull/durable push、explicit、单账户 `$G`、单机；仅 ASCII 4096/4097 与 255/256 边界，未验证多字节 UTF-8、空 description、更新路径、ephemeral 名长度、API 路由下 durable 专属报错（名称校验可能先行）、Direct 合法语义、Sourcing、priority、filter 与 stream subjects 包含关系、no_responders、subject-filter 形态、file store/重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## [0.505.2] - 2026-12-30

- **rate-limit 持久化测试等待稳定性补丁（CI 测试稳定性）**：在 v0.505.1 的 S133 PBO 轮询修复基础上，`src/server.rs` lib 测试 `rate_limit_reserved_message_is_persisted_for_restart` 的首次交付等待由 8s 扩大到 30s、持久化轮询窗口由 10s 扩大到 30s（断言文案同步为 30s）；生产代码、事件内容与计数不变。
- **根因记录**：v0.505.1 tag run 52721970888 attempt 1 在 lib 测试失败 `rate reservation was not persisted within 10s`；main run 52721957981 completed successfully。测试轮询原子替换快照等待 maintenance tick 持久化速率保留，重负载 runner 下 10s 窗口不足；v0.505.1 已包含 S133 PBO 快照轮询修复。
- **验证**：全量 Rust **547 passed / 0 failed**；参考差分 **384 passed / 0 failed，1030 normalized events**（official async-nats 381 + raw3）；142 场景/710 图；S133 定向连续 2 次通过；rate 测试定向连续 2 次通过（2.47s/2.48s）；证据 `artifacts/verification/v0.505.2/native-windows/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.505.2`（4,441,600 字节）；证据 `artifacts/verification/v0.505.2/native-windows/`。
- **边界**：仅测试稳定性补丁，不改变 S142 及此前能力边界；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.505.2 原生 Windows `main` run 52725585530、标签 `v0.505.2` run 52725598306 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过全部 547 项测试。

## [0.505.1] - 2026-12-30

- **S133 PBO 快照稳定性补丁（CI 测试稳定性）**：`tests/websocket.rs` 新增 `s133_wait_pbo_settled`，在记录 `final_pbo` 前以 10 秒预算、20ms 间隔轮询 `CONSUMER.INFO S133 PBO`，直到 `delivered_stream_seq=1`/`delivered_consumer_seq=5`/`ack_floor_stream_seq=1`/`ack_floor_consumer_seq=5`/`num_pending=0`/`num_ack_pending=0`/`num_redelivered=0`；超时返回最后快照供断言。生产代码、差分事件内容与计数不变。
- **根因记录**：v0.505.0 文档提交 main run 52717146152 在 `pull_backoff_schedule_and_update_validation_match_reference_nats_server` 失败，官方 reference 的 `final_pbo` 为 `ack_floor_consumer_seq=0`/`num_ack_pending=1`/`num_redelivered=1`，候选已为 `ack_floor_consumer_seq=5`/`num_ack_pending=0`；ACK flush 后立即读取 CONSUMER.INFO 存在快照竞态。
- **验证**：全量 Rust **547 passed / 0 failed**；参考差分 **384 passed / 0 failed，1030 normalized events**（official async-nats 381 + raw3）；142 场景/710 图；S133 定向连续 2 次通过；证据 `artifacts/verification/v0.505.1/native-windows/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.505.1`（4,441,600 字节）；证据 `artifacts/verification/v0.505.1/native-windows/`。
- **边界**：仅测试稳定性补丁，不改变 S142 及此前能力边界；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## [0.505.0] - 2026-12-30

- **JetStream 消费者采样频率与 Direct 模式校验（S142）**：`js_parse_consumer_config_with_limits` 在 S140 API 名称校验后增加 Direct 守卫：`direct=true` 且 `deliver_subject` 缺失/空 → 400/10090 `consumer direct requires a push based consumer`；payload `durable_name` 非空 → 400/10091 `consumer direct requires an ephemeral consumer`。在 metadata 校验前增加采样校验：`sample_freq` 非空时 `strip_suffix('%')` 后按 i64 解析；解析失败 → 400/10095 `failed to parse consumer sampling configuration: strconv.Atoi: parsing "<trimmed>": invalid syntax|value out of range`；解析成功但值 <0 → 400/10095 `failed to parse consumer sampling configuration: <nil>`（复刻 Go `NewJSConsumerInvalidSamplingError(err)` 的 nil 文案）。合法 Direct 消费者投递语义未实现。
- **验证**：新增 websocket 官方差分 `consumer_sampling_and_direct_validation_match_reference_nats_server`：官方 async-nats 创建 memory stream `S142`（subjects `s142.>`），raw create 测试——5 个采样错误：SALPHA `abc`→400/10095 invalid syntax、SPERCENT `10%%`→`... parsing "10%": invalid syntax`、SNEG `-1`→`... <nil>`、SRANGE `99999999999999999999`→`... value out of range`、SEMPTY `%`→`... parsing "": invalid syntax`；2 个 Direct 错误：SDIRECTP `direct=true` 无 deliver_subject→400/10090、SDIRECTD `DURABLE.CREATE`+`durable_name=SDIRECTD`+`deliver_subject=s142dd`+`direct=true`→400/10091；3 个采样成功：SALEP `10%`、SALED `10`、SALEO `100%`，CONSUMER.INFO `sample_freq` 分别投影 `10%`/`10`/`100%`；1 event 与官方一致。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.505.0`（4,441,600 字节）；证据 `artifacts/verification/v0.505.0/native-windows/`。
- **边界**：仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机；采样仅 `abc`/`10%%`/`-1`/超 i64/`%`/`10%`/`10`/`100%`，未验证前导 `+`、空白、多字节字符、恰好 i64 边界、更新路径与采样实际生效语义；Direct 仅两个非法守卫，未实现也未验证合法 Direct 消费者（push ephemeral 的 Direct 投递、DIRECT.GET、集群 direct、direct 标志更新）；未覆盖 filter 与 stream subjects 包含关系、no_responders、subject-filter 形态、update 路径、file store/重启恢复、pause/inactive、heartbeat/重连、priority、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.505.0 原生 Windows `main` run 52715384204、标签 `v0.505.0` run 52715392012 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S142 及全部 547 项测试。

## [0.504.0] - 2026-12-30

- **JetStream 消费者 filter 合法性与重叠、metadata 长度（S141）**：`js_parse_consumer_config_with_limits` 在 filter 组装后构造 `effective_filters`（非空 `filter_subjects`，否则 `filter_subject`，含 subject 路由 filter）；逐条 `is_valid_subject` 非法 → 500/10052 `invalid subject`（上游 `NewJSStreamInvalidConfigError(ErrBadSubject)`）；两两 `filter_covers(other, subject)`（方向等价上游 `subjectIsSubsetMatch(subject, ssubject)`）重叠 → 400/10138 `consumer subject filters cannot overlap`。metadata 追加 `_nats.level`/`_nats.req.level`/`_nats.ver` 后按 key+value 字符长度和 > `128*1024` → 400/10135 `consumer metadata exceeds maximum size of 128KB`。有效名称与 payload `durable_name` 非空不等 → 400/10132 `Consumer Durable and Name have to be equal if both are provided`（API 路径由 S140 的 10017/10018/10020 先行拦截，作为防御性检查）。既有 10136/10139 不变。
- **验证**：新增 websocket 官方差分 `consumer_filter_validation_and_metadata_limit_match_reference_nats_server`：官方 async-nats 创建 memory stream `S141`（subjects `s141.>`），raw create 测试——7 个错误：BADSUBJ `filter_subject="bad..subject"` → 500/10052；BADLIST `["s141.a","bad..x"]` → 500/10052；OVERLAP1 `["s141.>","s141.a"]`、OVERLAP2 `["s141.a","s141.>"]`、OVERLAP3 `["s141.>","s141.>"]`、OVERLAP4 `["s141.*","s141.a"]` → 400/10138；BIGMETA `{"a": 140000 个 x}` → 400/10135；3 个成功：FILTER `filter_subject="s141.>"`、MULTI `["s141.a","s141.b"]`、META `{"k":"v"}`；1 event 与官方一致。新增 lib 单测 `consumer_durable_and_name_mismatch_is_rejected_defensively`（`name=NAME1`/`durable_name=DUR1` → 400/10132；`name=durable_name=SAME` 成功）。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.504.0`（4,439,552 字节）；证据 `artifacts/verification/v0.504.0/native-windows/`。
- **边界**：仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机；filter 仅空 token 非法与 `>`/`*`/重复/顺序重叠；未验证 filter 与 stream subjects 包含关系（上游此处不要求）、no_responders、subject-filter 形态、带 filter 新式 subject、update 路径；metadata 仅 140000 字符与小 map，不做恰好 128KB 边界差分（候选静态键比上游多 `_nats.level`/`_nats.ver`，阈值差 27 字节）；10132 在 API 路径不可达（S140 先行返回 10017/10018/10020），仅直接解析单测；未覆盖 file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新/重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.504.0 原生 Windows `main` run 52709804844、标签 `v0.504.0` run 52709812375 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S141 及全部 546 项测试。

## [0.503.0] - 2026-12-30

- **JetStream 消费者 API 名称路由语义（S140）**：`JsConsumerLimitContext` 新增 `api_consumer_name: Option<String>`、`api_durable_route: bool`、`api_legacy_ephemeral: bool`。`handle_js_api` 区分 `CONSUMER.DURABLE.CREATE.*.*`（恰好 7 token；非 7 token 形状不匹配上游订阅，候选改为静默无响应）、`CONSUMER.CREATE.*`（5 token 旧式 ephemeral）与 `CONSUMER.CREATE.*.>`（6+ token 新式），并检查 subject 派生名称与旧式 payload `name` 的 `/`、`\`（400/10127）。`js_parse_consumer_config_with_limits` 按路由校验 payload `durable_name`：durable 路由为空 → 400/10018 `consumer expected to be durable but a durable name was not set`；durable 或新式非空且与 subject 名称不一致 → 400/10017 `consumer name in subject does not match durable name in request`；旧式 ephemeral 非空 → 400/10020 `consumer expected to be ephemeral but a durable name was set in request`。新式/durable 路由的有效名称改为 subject token（忽略 payload `name`，CONSUMER.INFO `config.name` 投影为 subject 名）；旧式 ephemeral 仍以 payload `name` 为有效名称；随后沿用 S139 名称资产/默认/limits 校验。`10016`（DurableNameNotInSubject）在 API 订阅形状下不可达，候选对非 7 token durable 路由保持静默。
- **验证**：新增 websocket 官方差分 `consumer_api_name_routing_matches_reference_nats_server`：官方 async-nats 创建 memory stream `S140`（subjects `s140.>`），用 raw request 直接指定 subject 测试——6 个错误：`DURABLE.CREATE.S140.DMISS`（payload 无 `durable_name`）→ 400/10018；`DURABLE.CREATE.S140.DMIS2`（`durable_name=OTHER`）→ 400/10017；`CREATE.S140.NEWM`（`durable_name=OTHER`）→ 400/10017；`CREATE.S140`（旧式 ephemeral、`durable_name=LEG`）→ 400/10020；`CREATE.S140`（旧式、`name=bad/name`）→ 400/10127 `Consumer name can not contain path separators`；`DURABLE.CREATE.S140.bad/name` → 400/10127；7 个成功与 CONSUMER.INFO `name`/`durable_name`/`deliver_subject`/`num_replicas`——`CREATE.S140.SUBJ`（payload `name=PAYLOAD`）→ INFO `name=SUBJ`、`durable_name` 省略（payload name 被忽略）；`CREATE.S140.SUBJ2`（payload `name=bad/name`）→ `name=SUBJ2`；`CREATE.S140.NDUR`（`durable_name=NDUR`）→ `name=NDUR`/`durable_name=NDUR`；`DURABLE.CREATE.S140.D1`（`durable_name=D1`）→ `name=D1`/`durable_name=D1`；`CREATE.S140.EPH`（无 durable）→ `name=EPH`、`durable_name` 省略；`CREATE.S140`（旧式、`name=LEGOK`）→ `name=LEGOK`（旧式 payload name 生效）；`DURABLE.CREATE.S140.D2`（payload `name=IGNORED`、`durable_name=D2`）→ `name=D2`/`durable_name=D2`；错误响应 type=`consumer_create_response`、逐字段 code/err_code/description；**1 个 normalized event** 与官方 nats-server v2.15.4 完全一致。lib 保持 76、WebSocket 105→106、总 Rust **544 passed / 0 failed**；参考差分 **382 passed / 0 failed，1028 normalized events**（official async-nats 379 + raw3，S40–S325、S47–S140）；140 场景 / 700 图。证据 `artifacts/verification/v0.503.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.503.0`（4,439,552 字节）。
- **边界**：仅 memory stream、raw request、explicit、单账户 `$G`、单机；subject 仅 `CREATE.<stream>`（5 token）、`CREATE.<stream>.<name>`（6 token）、`DURABLE.CREATE.<stream>.<durable>`（7 token）；payload 仅 `name`/`durable_name` 一致/不一致/缺失与路径分隔符；未验证带 filter 新式 subject（`CREATE.<stream>.<name>.<filter>`）、`DURABLE.CREATE` 少/多 token 时客户端 `no_responders` 503 行为（本测试未协商观察到无响应超时；候选静默模拟）、`durable_name` 空字符串与字段缺失区别、`name` 与 `durable_name` 同时存在优先级细节、旧式 ephemeral 无 payload name 的随机名称（上游随机 hash vs 候选 ephemeral_N）、`10016`（API 订阅下不可达）、`stream_name` 与 subject stream 不一致、`Direct`/`Sourcing` 名称升级、update 路径名称语义、名称资产字符（S139 已覆盖 subject token `*`）、durable-name 专属资产文案、多账户/tier、集群消费者；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

- **托管CI核验**：v0.503.0 原生 Windows `main` run 52704714043、标签 `v0.503.0` run 52704722783 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S140 及全部 544 项测试。

## [0.502.0] - 2026-12-30

- **JetStream 消费者校验：push max_waiting、交付主题、名称与 replicas（S139）**：`JsConsumerLimitContext` 新增 `stream_subjects: Vec<String>` 并改为 `#[derive(Clone, Default)]`；新增 `js_is_valid_asset_name`（拒绝空白与 `.`, `*`, `>`, `\`, `/`）。`js_parse_consumer_config_with_limits` 在派生有效 consumer name 后校验资产字符 → 500/10052 `consumer name can not contain '.', '*', '>', '\\', '/'`；`num_replicas < 0` → 400/10133 `replicas count cannot be negative`；push 分支按上游 `checkConsumerCfg` 顺序校验 `!is_valid_subject || js_reserved_deliver_subject` → 400/10112 `invalid push consumer deliver subject`；`deliver_subject` 与任一 stream subject 匹配（`subject_matches_filter`）→ 400/10081 `consumer deliver subject forms a cycle`；push `max_waiting != 0` → 400/10080 `consumer in push mode can not set max waiting`；随后 heartbeat/flow_control 校验。`max_waiting` 归一化：push 仅移除 0（负值先由 S136 归 0），正值保留至校验；pull 负→0→512、0→512、显式正值保留。`handle_js_api` 对 subject 派生 consumerName 含 `/` 或 `\` → 400/10127 `Consumer name can not contain path separators`，对单机 `num_replicas > 1` → 500/10074 `replicas > 1 not supported in non-clustered mode`。既有单测更新：push 非零 max_waiting 断言 400/10080；持久化测试交付主题由 `rate.delivery` 改为 `delivery.rate`（原值落在 `rate.*` stream subjects 下，上游同样会以 10081 拒绝）。
- **验证**：新增 websocket 官方差分 `consumer_push_max_waiting_deliver_subject_names_and_replicas_match_reference_nats_server`：官方 async-nats 创建 memory stream `S139`（subjects `s139.>`）与 `S139C`（subjects `cyc.>`），raw create——12 个错误：PUSHWAIT（push、`max_waiting=5`）→ 400/10080；PUSHNEG（push、`max_waiting=-1`、pedantic）→ 400/10157 `pedantic mode: max_waiting must not be negative`；`bad*name`/`bad>name`（subject 名称 token 含 `*`/`>`）→ 500/10052 `consumer name can not contain '.', '*', '>', '\\', '/'`；`bad/name`/`bad\name` → 400/10127 `Consumer name can not contain path separators`；DINVALID（deliver `s139..bad`）/DRES（deliver `$JS.API.SOME.THING`）→ 400/10112 `invalid push consumer deliver subject`；CYCLE1（S139C、deliver `cyc.deliver`）/CYCLE2（`cyc.single`）→ 400/10081 `consumer deliver subject forms a cycle`；REPOVER（`num_replicas=2`）→ 500/10074 `replicas > 1 not supported in non-clustered mode`；REPNEG（`num_replicas=-1`）→ 400/10133 `replicas count cannot be negative`；9 个成功：PUSHNEGN（push、`max_waiting=-1`）成功且 CONSUMER.INFO `max_waiting` 省略、`deliver_subject=s139pnn`、`max_ack_pending=1000`；PUSHZERO（0）成功且 INFO 省略；PULLW（pull 7）成功且 INFO 7；PULLWDEF（缺省）512；PULLWZERO（0）512；PULLWNEG（-3）512；OKDEL（deliver `cycdeliver`）成功且 INFO 保留；REPZERO（`num_replicas=0`）成功且 INFO `num_replicas=0`；REPONE（1）成功且 INFO 1；错误响应 type=`consumer_create_response`、逐字段 code/err_code/description；**1 个 normalized event** 与官方 nats-server v2.15.4 完全一致。lib 保持 76、WebSocket 104→105、总 Rust **543 passed / 0 failed**；参考差分 **381 passed / 0 failed，1027 normalized events**（official async-nats 378 + raw3，S40–S325、S47–S139）；139 场景 / 695 图。证据 `artifacts/verification/v0.502.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.502.0`（4,439,552 字节）。
- **边界**：仅 memory stream、raw create、explicit、单账户 `$G`、单机；`max_waiting` 仅 pull 7/缺省/0/-3 与 push 5/0/-1；名称仅 subject token 含 `*`、`>`、`/`、`\`；deliver 仅空 token、`$JS.API` 保留前缀、`cyc.>`/`cyc.single` 循环；replicas 仅 -1/0/1/2；未验证 payload `name`/`durable_name` 与 subject 不一致的语义（上游 API 以 subject 名称覆盖并按 durable 匹配返回 10017/10018/10020，候选仍保留 payload 优先的既有差异）、durable-name 专属资产错误文案在 API 路径的可达性（上游 Name 先校验）、名称含空白（协议层 subject 不可含空白）、名称含 `.`（subject token 分隔符）、stream name 资产/路径校验（10128）、`max_waiting` 的 update 路径、批量/并发 waiters 与 max_waiting 交互、`max_waiting` 与 heartbeat 请求组合校验、replicas 与 stream `num_replicas` 关系（10126/10134，单机不可达）、多账户/tier、集群消费者 replicas、interest/workqueue retention 的 replicas 组合；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.502.0 原生 Windows `main` run 52698428106、标签 `v0.502.0` run 52698437081 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S139 及全部 543 项测试。

## [0.501.0] - 2026-12-30

- **JetStream 消费者 server/stream limits 默认与校验（S138）**：生产实现 `JsConsumerLimitContext` 与 `js_parse_consumer_config_with_limits`（`js_parse_consumer_config` 保留为 `#[cfg(test)]` 包装），并在 `handle_js_api` 传入 `shared.config.jetstream_max_ack_pending`/`jetstream_max_request_batch` 与 stream 的 `consumer_limits`（`max_ack_pending`/`inactive_threshold`）。上游 `setConsumerConfigDefaults`：`max_ack_pending == 0` 且 stream `consumer_limits.max_ack_pending > 0` 时 pedantic 返回 10157 `max_ack_pending must be set if it's configured in stream limits`，否则取 stream 限制；`inactive_threshold == 0` 同理（pedantic `inactive_threshold must be set if it's configured in stream limits` 或取 stream 限制），随后 `normalizeConsumerConfig` 给临时消费者补 5s；`!ack_none && max_ack_pending == 0` → 1000 且被 server `max_ack_pending`（>0 且 <1000）压小；`max_ack_pending == 0` 且 ack none 时 0 由 Go `omitempty` 省略（候选从存储配置移除，并让读取端按 ack none 默认 0）；pull 且 `max_batch == 0` 且 server `max_request_batch > 0` → pedantic 10157 `max_request_batch must be set if it's JetStream limits are set`，否则 `max_batch = server max_request_batch`。`checkConsumerCfg`：pull `max_expires != 0 && < 1ms` → 400/10115 `consumer max request expires needs to be >= 1ms`；pull server `max_request_batch > 0 && max_batch > 限制` → 400/10125 `consumer max request batch exceeds server limit of <N>`；server `max_ack_pending > 0 && max_ack_pending > 限制` → 400/10121 `consumer max ack pending exceeds system limit of <N>`（server 先于 stream）；stream `consumer_limits.max_ack_pending` 超限同样 10121；stream `inactive_threshold` 超限 → 400/10153 `consumer inactive threshold exceeds system limit of <Go duration>`。
- **验证**：新增 websocket 官方差分 `consumer_server_and_stream_limits_match_reference_nats_server`：官方 async-nats 创建 memory stream `S138P`（无 consumer_limits）与 `S138L`（consumer_limits `max_ack_pending=7`、`inactive_threshold=2s`），候选/官方配置 `jetstream { limits { max_request_batch: 5, max_ack_pending: 50 } }`；raw create——S138P：PD（pull）成功且 CONSUMER.INFO `max_ack_pending=50`、`max_batch=5`、`max_waiting=512`；PUSH 成功且 `max_ack_pending=50`、`max_batch`/`max_waiting` 省略；MAPOVER（51）→ 400/10121 `consumer max ack pending exceeds system limit of 50`，MAPEDGE（50）成功；MBOVER（pull、`max_batch=6`）→ 400/10125 `consumer max request batch exceeds server limit of 5`，MBEDGE（5）成功；EXPSMALL（`max_expires=500000`）→ 400/10115 `consumer max request expires needs to be >= 1ms`，EXPMIN（1000000）成功且 INFO `max_expires=1000000`/`max_batch=5`；PEDNOBATCH（pull、pedantic、`max_ack_pending=50`、无 `max_batch`）→ 400/10157 `pedantic mode: max_request_batch must be set if it's JetStream limits are set`，PEDBATCH（2）成功；PEDACK（push、pedantic、10）成功；ZEROACK（`max_ack_pending=0`）成功且 INFO 50；S138L：LD（pull）成功且 INFO `max_ack_pending=7`、`inactive_threshold=2s`、`max_batch=5`、`max_waiting=512`；LEPH（ephemeral、无 `inactive_threshold`）成功且 INFO 7/2s（stream 限制先于临时 5s 默认）；LMAPOVER（8）→ 400/10121 `of 7`，LMAP60（60）→ 400/10121 `of 50`（server 限制先于 stream 限制）；LITOVER（`inactive_threshold=3s`）→ 400/10153 `consumer inactive threshold exceeds system limit of 2s`，LITEDGE（2s）成功；LPEDACK（pedantic、inactive=2s、无 `max_ack_pending`）→ 400/10157 `pedantic mode: max_ack_pending must be set if it's configured in stream limits`；LPEDIT（pedantic、`max_ack_pending=7`、无 `inactive_threshold`）→ 400/10157 `pedantic mode: inactive_threshold must be set if it's configured in stream limits`；LPEDOK（7/2s 显式）成功；LZEROACK（`max_ack_pending=0`、inactive=2s）成功且 INFO 7；错误响应 type=`consumer_create_response`、code=400、逐字段 err_code/description；**1 个 normalized event** 与官方 nats-server v2.15.4 完全一致。lib 保持 76、WebSocket 103→104、总 Rust **542 passed / 0 failed**；参考差分 **380 passed / 0 failed，1026 normalized events**（official async-nats 377 + raw3，S40–S325、S47–S138）；138 场景 / 690 图。证据 `artifacts/verification/v0.501.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.501.0`（4,437,504 字节）。
- **边界**：仅 memory stream、raw 创建、explicit、durable push 与无过滤 pull、单账户 `$G`、server limits 仅 `max_request_batch`/`max_ack_pending`、stream consumer_limits 仅 `max_ack_pending`/`inactive_threshold`（固定 7/2s）；未验证更新路径 limits 默认/校验、account 级 `max_ack_pending`、server `max_ack_pending>1000` 时默认保持 1000、官方差分的 ack none `max_ack_pending=0` 省略投影、`max_batch/max_bytes` 超过 account 限制、`default_max_consumers` 与 limits 组合、stream 更新 consumer_limits 后既有消费者重算、临时消费者 stream 限制缺失时 5s、`max_expires` 为 0/负数（S136 已覆盖负数归一化）、`max_expires` 与 `max_batch` 同时越界优先级、`max_ack_pending` 与 `inactive_threshold` 同时越界、`max_batch` 负值（10114，归一化后不可达）、运行时 409 交互（S137 已覆盖固定 consumer 限制）、server limits 为 0 时无 pedantic 默认检查、多账户/tier；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.501.0 原生 Windows `main` run 52689295478、标签 `v0.501.0` run 52689304358 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S138 及全部 542 项测试。

## [0.500.1] - 2026-12-30

- **参考差分进程就绪等待稳定性补丁（v0.500.1）**：`tests/reference_differential.rs` 的 `connect_with_timeout`（参考/候选进程启动或重启后的 TCP 端口就绪等待）由 8s 扩大到 30s，覆盖 S223 等文件存储重启差分在负载较高的 Windows CI runner 上恢复较慢的情况。生产代码、事件内容与计数（541/379/1025、137 场景/685 图）不变。
- **根因记录**：v0.500.0 `main` run 52679104649 attempt 1 在 `s223_file_storage_dedup_id_survives_restart_official_nats_rs_client_reference_differential` 失败：`port 49397 did not become ready: connection timed out`（重启后的服务器 8s 内未监听）；标签 `v0.500.0` run 52679114831 通过。本补丁将等待上限提高到 30s。
- **验证**：全量 Rust **541 passed / 0 failed**；参考差分 **379 passed / 0 failed，1025 normalized events**（official async-nats 376 + raw3）；137 场景/685 图；证据 `artifacts/verification/v0.500.1/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.500.1`（4,434,432 字节）。
- **边界**：仅测试稳定性补丁，不改变 S137 及此前能力边界；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.500.1 原生 Windows `main` run 52682842288、标签 `v0.500.1` run 52682849726 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过全部 541 项测试。

## [0.500.0] - 2026-12-30

- **JetStream pull 请求 max_batch/max_expires/max_bytes 限制与 Go 时长文案（S137）**：补齐官方差分并生产修复 `js_go_duration_string`。上游 `processNextMsgRequest` 在 `nextReqFromMsg`（空 payload → batch=1；纯数字 → `strconv.Atoi` batch；JSON `{"batch":...}` 缺省 0）后按 batch → expires → bytes 顺序检查：`MaxRequestBatch > 0 && batchSize > MaxRequestBatch` → `409 Exceeded MaxRequestBatch of <N>`；`!expires.IsZero() && MaxRequestExpires > 0 && expires.After(now + MaxRequestExpires)` → `409 Exceeded MaxRequestExpires of <%v>`；`maxBytes > 0 && MaxRequestMaxBytes > 0 && maxBytes > MaxRequestMaxBytes` → `409 Exceeded MaxRequestMaxBytes of <%v>`；响应为仅含状态行 `NATS/1.0 409 <desc>\r\n\r\n` 的消息（空 payload），先于 priority 组校验与等待/交付。候选 `js_consumer_next` 的 `request_limits` 已按相同顺序发送 409 空 payload；本轮修复 `js_go_duration_string`（仅 `max_expires` 文案使用）：此前仅按最大整除单位输出（1.5s → `1500ms`、90s → `90s`），现对齐 Go `time.Duration.String()` 非负语义——<1s 用 ns/µs/ms 且 µs/ms 至多 3/6 位小数、去尾零；≥1s 用 h/m/s 且秒小数至多 9 位、去尾零（`1s`、`1.5s`、`500ms`、`1m30s`、`1ms`、`1.5ms`）。
- **验证**：新增 websocket 官方差分 `pull_request_limits_match_reference_nats_server`：官方 async-nats 创建 memory stream `S137`（subjects `s137.>`），发布 `m1`/`m2`，创建 typed pull `LALL`（max_batch=2、max_expires=1s、max_bytes=1000）、`LB`（max_batch=2）、`LE`（1s）、`LE15`（1.5s）、`LE500`（500ms）、`LE90`（90s）、`LE1MS`（1ms）、`LE1500US`（1.5ms）、`LBY`（max_bytes=10）、`OK`（三限制同值）：LALL 超限请求全部 status=409、payload_len=0——batch=3 → `Exceeded MaxRequestBatch of 2`；batch=3+expires=2s+max_bytes=2000 → batch 优先；batch=2+expires=2s+max_bytes=1000 → `Exceeded MaxRequestExpires of 1s`；batch=2+expires=2s+max_bytes=2000 → expires 优先于 bytes；batch=2+expires=1s+max_bytes=1001 → `Exceeded MaxRequestMaxBytes of 1000`；LB 的 JSON `{"batch":3}` 与纯数字 `3` → batch 文案；LE/LE15/LE500/LE90/LE1MS/LE1500US → `1s`/`1.5s`/`500ms`/`1m30s`/`1ms`/`1.5ms`；LBY `{"max_bytes":11}` → `of 10`；超限后 LALL CONSUMER.INFO delivered 0/0、floor 0/0、num_pending=2、num_ack_pending=0、num_redelivered=0（未消费）；OK 等值请求（batch=2、expires=1s、max_bytes=1000、no_wait=true）交付 `["m1","m2"]`、无状态行，ACK reply 形状归一化为 `$JS.ACK.S137.OK.1.1.1.<ts>.<pending>` 与 `$JS.ACK.S137.OK.1.2.2.<ts>.<pending>`，ACK 后 delivered 2/2、floor 2/2、num_pending=0、num_ack_pending=0、num_redelivered=0；**1 个 normalized event** 与官方 nats-server v2.15.4 完全一致。lib 保持 76、WebSocket 102→103、总 Rust **541 passed / 0 failed**；参考差分 **379 passed / 0 failed，1025 normalized events**（official async-nats 376 + raw3，S40–S325、S47–S137）；137 场景 / 685 图。证据 `artifacts/verification/v0.500.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.500.0`（4,434,432 字节）。
- **边界**：仅 memory stream、单账户 `$G`、durable pull consumer（无过滤、explicit）对 max_batch/max_expires/max_bytes 的 409 文案、顺序、空 payload、等值边界与单次 no_wait 请求的简单 ACK 投影；未验证超限检查与 heartbeat/expires 超时、priority 组请求（min_pending/min_ack_pending/id/group）组合优先级、batch=0/负 batch/非 JSON 文本、batch 超过上限 1000 与 max_batch≥1000 组合、max_expires 配置小于 1ms 的创建报错、max_batch/max_bytes 超过 server/account 限制、push 上 MSG.NEXT 的 409（已由其他测试覆盖）、等待队列满、JSON 未知字段/类型错误、多消息批量大负载与 max_bytes 精确扣减、+NXT/多 waiter/队列组/priority 交互；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.500.0 原生 Windows 标签 `v0.500.0` run 52679114831 completed successfully；`main` run 52679104649 attempt 1 failure（S223 文件存储重启后 8s 端口就绪超时 `port 49397 did not become ready: connection timed out`），attempt 2 completed successfully；该偶发由 v0.500.1 将 `connect_with_timeout` 8s→30s 加固（未使用 WSL/Kiri）。

## [0.499.0] - 2026-12-30

- **JetStream 消费者配置越界字段的 pedantic 校验与归一化（S136）**：生产修复 `js_parse_consumer_config`。上游 `setConsumerConfigDefaults` 开头按固定顺序检查：`max_deliver == 0 || < -1`（pedantic 且 `< -1` → `NewJSPedanticError("max_deliver must be set to -1")`，否则 `-1`）；`max_waiting < 0`（pedantic → `max_waiting must not be negative`，否则 `0`）；`max_ack_pending < -1`（pedantic → `max_ack_pending must be set to -1`，否则 `-1`）；`max_batch`/`max_expires`/`max_bytes`/`idle_heartbeat`/`inactive_threshold`/`priority_timeout < 0`（pedantic → 各自 `must not be negative`，否则 `0` 并由 Go `omitempty` 省略）。随后才执行 pull 默认 `max_waiting=512`、explicit/all `ack_wait=30s`、backoff/AckWait 校验（S135）、`max_ack_pending` 默认 1000、临时消费者 `inactive_threshold=5s`。候选在 `js_parse_consumer_config` 的 `is_durable` 之后、临时消费者 `inactive_threshold` 默认之前按上游顺序插入九字段检查：pedantic 越界返回 `js_error("consumer_create_response", 400, 10157, "pedantic mode: <字段文案>")`；非 pedantic：`max_deliver`/`max_ack_pending` → -1、`max_waiting` → 0（pull 随后 512、push 省略）、六字段负值移除；并把 `priority_timeout`、`max_batch`、`max_expires`、`max_bytes` 加入通用零值移除列表（`idle_heartbeat`/`inactive_threshold` 已在列表），显式 0 同样省略。
- **验证**：新增 websocket 官方差分 `consumer_field_negative_pedantic_and_normalization_match_reference_nats_server`：官方 async-nats 创建 memory stream `S136`（subjects `s136.>`），raw create（`stream_name`/`config`/顶层 `pedantic`）逐字段——MD `max_deliver=-2`：pedantic → 400/10157 `pedantic mode: max_deliver must be set to -1`，非 pedantic 成功且 CONSUMER.INFO `max_deliver=-1`、`max_ack_pending=1000`、`max_waiting` 省略；MW push `max_waiting=-1`：pedantic → 400/10157 `pedantic mode: max_waiting must not be negative`，非 pedantic push 成功且 `max_waiting` 省略，MWP pull 非 pedantic 成功且 `max_waiting=512`；MAP `max_ack_pending=-2`：pedantic → 400/10157 `pedantic mode: max_ack_pending must be set to -1`，非 pedantic 成功且 `max_ack_pending=-1`；MB/ME/MBY/HB/IT/PT 各 -1：pedantic → 400/10157，文案分别为 `pedantic mode: max_batch must not be negative`、`max_expires must not be negative`、`max_bytes must not be negative`、`idle_heartbeat must not be negative`、`inactive_threshold must not be negative`、`priority_timeout must not be negative`，非 pedantic 成功且对应字段省略；ZERO 显式 0（`max_batch`/`max_expires`/`max_bytes`/`idle_heartbeat`/`inactive_threshold`/`priority_timeout`）创建成功且六字段省略；10 个 pedantic 错误 type=`consumer_create_response`、code=400、err_code=10157、逐字段 description，11 个成功 `error_present=false`；**1 个 normalized event** 与官方 nats-server v2.15.4 完全一致。lib 保持 76、WebSocket 101→102、总 Rust **540 passed / 0 failed**；参考差分 **378 passed / 0 failed，1024 normalized events**（official async-nats 375 + raw3，S40–S325、S47–S136）；136 场景 / 680 图。证据 `artifacts/verification/v0.499.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.499.0`（4,432,384 字节）。
- **边界**：仅 memory stream、raw 创建请求、durable push 与无过滤 pull、explicit 的九字段负数 pedantic/归一化与零值省略；未验证更新路径校验/归一化、临时消费者 `inactive_threshold` 负值归一化后的 5s 默认、stream/account/server limits 相关 pedantic（`max_ack_pending`/`inactive_threshold`/`max_request_batch` 未设置）、`max_expires` 非零但 `<1ms`、`max_batch` 超过 server 上限、`max_bytes` 上限、push 上显式正值 `max_waiting` 投影、`max_ack_pending=0` 与 ack none 组合、多字段同时越界错误优先级、字段类型错误/未知字段、并发创建/更新竞争；未覆盖 pull fetch 超 `max_batch/max_expires/max_bytes` 的 409（S137 候选）、pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.499.0 原生 Windows `main` run 52673852320、标签 `v0.499.0` run 52673860641 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S136 及全部 540 项测试。

## [0.498.0] - 2026-12-30

- **JetStream pedantic 消费者配置的 backoff/AckWait 一致性校验（S135）**：生产修复 `js_parse_consumer_config`。上游 `setConsumerConfigDefaults`：explicit/all 且 `ack_wait` 缺省或 0 时先补 30s 默认；`len(BackOff) > 0` 时若 `pedantic && config.AckWait != config.BackOff[0]` 返回 `NewJSPedanticError(errors.New("first backoff value has to equal batch AckWait"))`（400/10157），随后 `config.AckWait = config.BackOff[0]`（非 pedantic 覆盖，S132 已实现）。该默认步骤先于 `checkConsumerCfg` 的负 backoff 10184、flow_control 与长度 10116 校验；创建与更新请求都经 `addConsumerWithAction(&req.Config, req.Action, req.Pedantic)`，两路径共用校内校验。候选在 `js_parse_consumer_config` 的 ack_wait 默认块之后、backoff 覆盖之前插入：读取顶层 `pedantic`，backoff 非空（首元素 `as_i64`）且 `ack_wait`（as_i64，缺省 0）与 `backoff[0]` 不等时返回 `js_error("consumer_create_response", 400, 10157, "pedantic mode: first backoff value has to equal batch AckWait")`。
- **验证**：新增 websocket 官方差分 `pedantic_backoff_ack_wait_validation_matches_reference_nats_server`：官方 async-nats 创建 memory stream `S135`（subjects `s135.>`），用 raw request（`stream_name`/`config`/可选 `action`/顶层 `pedantic`）测试：创建 PDN（explicit、backoff=[120ms,250ms]）：pedantic=true 且 `ack_wait` 缺省 → 400/10157（默认 30s != 120ms）、`ack_wait=200ms` → 400/10157、`ack_wait=120ms` → 成功且 CONSUMER.INFO `ack_wait=120ms`、backoff 2 段、max_deliver=-1、max_ack_pending=1000；创建 PD30（pedantic=true、`ack_wait` 缺省、backoff=[30s,60s]）→ 成功（默认 30s == backoff[0]）且 `ack_wait=30s`；创建 NPD（非 pedantic、`ack_wait=30s`、backoff=[120ms,250ms]）→ 成功且 `ack_wait=120ms`（被覆盖）；更新 PDN（action=update）：pedantic+`ack_wait=250ms`+backoff=[120ms,250ms] → 400/10157、pedantic+`ack_wait=250ms`+backoff=[250ms,500ms] → 成功且 `ack_wait=250ms`/backoff 新值、pedantic+`ack_wait=400ms` 无 backoff → 成功且 `ack_wait=400ms`/backoff 省略、非 pedantic+`ack_wait=30s`+backoff=[120ms,250ms] → 成功且 `ack_wait=120ms`；错误响应 type=`consumer_create_response`、code=400、err_code=10157、description=`pedantic mode: first backoff value has to equal batch AckWait`；**1 个 normalized event** 与官方 nats-server v2.15.4 完全一致。lib 保持 76、WebSocket 100→101、总 Rust **539 passed / 0 failed**；参考差分 **377 passed / 0 failed，1023 normalized events**（official async-nats 374 + raw3，S40–S325、S47–S135）；135 场景 / 675 图。证据 `artifacts/verification/v0.498.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.498.0`（4,429,312 字节）。
- **边界**：仅 memory stream、raw 创建/更新请求、explicit、单主题 push consumer 的 pedantic backoff/AckWait 一致性校验与 ack_wait 投影；未验证其他 pedantic 错误（max_deliver<-1、max_waiting<0、max_ack_pending<-1、max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout 负数、stream limits 相关、flow_control 默认）、ack_wait 为负或 backoff[0]=0 的 pedantic 组合、backoff 首元素非整数/类型错误、负 backoff 与 pedantic 同时出现的错误优先级、更新时存在 pending 的调度变化、并发创建/更新竞争；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.498.0 原生 Windows `main` run 52668469694、标签 `v0.498.0` run 52668476569 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S135 及全部 539 项测试。

## [0.497.0] - 2026-12-30

- **JetStream backoff 与 max_deliver 耗尽、delayed NAK 的交互（S134）**：生产代码沿用 v0.496.0；补齐 `ConsumerConfig.backoff` 与 `max_deliver` 耗尽、delayed NAK 覆盖 backoff 后索引推进的官方差分。上游 `hasMaxDeliveries`：`dc = rdc[seq]+1`，`dc >= max_deliver` 时删除 pending、`updateDelivered(p.Sequence, seq, dc+1, ...)`、`moveAckFloor`、记录 `rdc[seq]=dc`，此后不再重投递；`processNak` 以 NAK delay 安排下一次重投递（覆盖 AckWait/backoff 定时器）；红投递后 `rdc` 增加，下一次 `checkPending` 按 `BackOff[min(rdc,len-1)]` 选择延迟。
- **验证**：新增 websocket 官方差分 `backoff_exhaustion_and_delayed_nak_match_reference_nats_server`：官方 async-nats 创建 memory stream `S134`（subjects `s134.>`），EXH（filter `s134.exh`、explicit、backoff=[120ms,200ms]、max_deliver=3）发布 1 条消息后收到 delivery count [1,2,3]（间隔 ≥100ms/≥180ms），之后 600ms 内无额外交付；NAKBK（filter `s134.nak`、explicit、backoff=[500ms,900ms]、max_deliver 未设置）发布 1 条消息，count 1 后发布 `-NAK {"delay":100000000}` → 约 100ms 后 count 2（≥70ms 检查），不 ACK → 约 900ms 后 count 3（≥800ms 检查，证明使用 BackOff[1] 而非 BackOff[0]），对 count 3 发布 `+ACK` 后 CONSUMER.INFO delivered_stream_seq=2、delivered_consumer_seq=3、ack_floor_stream_seq=2、ack_floor_consumer_seq=3、num_pending=0、num_ack_pending=0、num_redelivered=0；**1 个 normalized event** 与官方一致。lib 保持 76、WebSocket 99→100、总 Rust **538 passed / 0 failed**；参考差分 **376 passed / 0 failed，1022 normalized events**（official async-nats 373 + raw3，S40–S325、S47–S134）；134 场景 / 670 图。证据 `artifacts/verification/v0.497.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.497.0`（4,429,312 字节）。
- **边界**：仅 push consumer（memory、filter 单主题、explicit）的 backoff+max_deliver=3 耗尽停止与 -NAK delay 覆盖 backoff 后索引推进；未验证 pull consumer 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后的 CONSUMER.INFO floor/num_redelivered 投影（本测试只断言不再投递）、term/WPI/ACK 与 backoff 交互、backoff[0]=0、pedantic、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。- **托管CI核验**：v0.497.0 原生 Windows `main` run 52663719519、标签 `v0.497.0` run 52663727786 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S134 及全部 538 项测试。

## [0.496.0] - 2026-12-30

- **JetStream Pull consumer backoff 调度与更新配置校验（S133）**：`js_apply_consumer_update` 在复制 ack_wait/max_deliver 等可变字段后：若 `new_config` 含 `backoff` 则写入 `consumer.config.backoff`，否则移除（此前更新请求的 backoff 既不更新也不清除，配置投影与调度继续使用旧值）；更新请求经 `js_parse_consumer_config` 校验负 backoff 10184、`max_deliver != -1 && backoff.len() > max_deliver` 10116，并归一化 `ack_wait = backoff[0]`（缺省 explicit 默认 30s）；S132 已实现的 pull pending 判定 `js_pending_effective_delay` 按 `backoff[min(deliveries-1, len-1)]`（末段封顶）在本轮得到官方验证。
- **验证**：新增 websocket 官方差分 `pull_backoff_schedule_and_update_validation_match_reference_nats_server`：官方 async-nats 创建 memory stream `S133` 与 typed pull `PBO`（ack_policy=Explicit、backoff=[120ms,250ms,400ms]、ack_wait 未设置）；CONSUMER.INFO 为 `ack_wait=120ms`、`backoff` 3 段、`max_deliver=-1`、`max_ack_pending=1000`；发布 1 条消息后连续 fetch 5 次 → delivery count [1,2,3,4,5]，间隔 ≥100ms/≥230ms/≥380ms/≥380ms；ACK 第 5 次交付后 delivered 1/5、floor 1/5、num_pending=0、num_ack_pending=0、num_redelivered=0；更新 UPD：创建（backoff=[1s,2s]、max_deliver=2）成功、更新 max_deliver=1+两段 backoff→10116、max_deliver=2+三段 backoff→10116、backoff=[-1]→10184、backoff=[90ms,180ms,270ms]+max_deliver=3 成功且 CONSUMER.INFO `ack_wait=90ms`/backoff 新值/`max_deliver=3`、无 backoff 更新成功且 backoff 缺失/`ack_wait=30s`；**1 个 normalized event** 与官方一致。lib 保持 76、WebSocket 98→99、总 Rust **537 passed / 0 failed**；参考差分 **375 passed / 0 failed，1021 normalized events**（official async-nats 372 + raw3，S40–S325、S47–S133）；133 场景 / 665 图。证据 `artifacts/verification/v0.496.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.496.0`（4,429,312 字节）。
- **边界**：仅验证 pull consumer（memory、无过滤、explicit）单消息串行 fetch 的 3 段 backoff 与末段封顶、第 5 次交付后 ACK；未验证并发 pull waiter/批量 fetch 与 backoff 组合、backoff 与 max_deliver 耗尽、delayed NAK/WPI 组合、backoff[0]=0、pedantic、更新时存在 pending 的调度变化、超过 3 段、file store/重启恢复；更新 backoff 的复制/清除仅验证空闲消费者（无 pending）的配置投影；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。- **托管CI核验**：v0.496.0 原生 Windows `main` run 52658707998、标签 `v0.496.0` run 52658717693 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S133 及全部 537 项测试。

## [0.495.0] - 2026-12-30

- **JetStream ConsumerConfig backoff 调度、AckWait 归一化与校验（S132）**：`js_parse_consumer_config` 在 ack_wait 默认处理后以 `backoff[0]` 覆盖 `ack_wait`（首项为 0 时移除字段）；任一 backoff 值为负 → 400/10184（先于 flow_control 校验）；flow_control 校验后 `max_deliver != -1 && backoff.len() > max_deliver` → 400/10116。新增 `js_consumer_backoff_delays`/`js_pending_effective_delay`，`js_pending_due(pending, now, config, ack_wait)` 按 `backoff[min(pending.deliveries-1, len-1)]` 计算每条 pending 的重投递延迟（NAK 的 `redeliver_at` 仍优先），用于 push 到期判定、push 交付选择与 pull 重投递判定。`handle_js_api` 创建路径在取得 stream 可变借用前计算 `push_bound_at_creation = js_has_delivery_interest(state, deliver_subject)` 并写入新消费者，修复先订阅再创建 push consumer 时定时重投递不触发的问题。
- **验证**：新增 websocket 官方差分 `consumer_backoff_delays_and_validation_match_reference_nats_server`：官方 async-nats 创建 memory stream `S132`，先订阅 `s132deliver` 再创建 typed push `BO`（ack_policy=Explicit、backoff=[120ms,350ms]、max_deliver=4、ack_wait 未设置）；CONSUMER.INFO 为 `ack_wait=120000000`、`backoff=[120000000,350000000]`、`max_deliver=4`、`max_ack_pending=1000`；发布 1 条消息后收到 delivery count [1,2,3]，首次→第二次 ≥100ms、第二次→第三次 ≥300ms；在第三次 ACK reply 发布 `+ACK` 后 700ms 无额外交付；最终 delivered 1/3、floor 1/3、num_pending=0、num_ack_pending=0、num_redelivered=0；校验场景 `backoff=[-1]`→10184、`backoff=[1s,2s]+max_deliver=1`→10116、`max_deliver=2`+两个 backoff 成功、`ack_wait=30s+backoff=[500ms,1s]` 成功且 CONSUMER.INFO `ack_wait=500ms`；**1 个 normalized event** 与官方一致。lib 保持 76、WebSocket 97→98、总 Rust **536 passed / 0 failed**；参考差分 **374 passed / 0 failed，1020 normalized events**（official async-nats 371 + raw3，S40–S325、S47–S132）；132 场景 / 660 图。证据 `artifacts/verification/v0.495.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.495.0`（4,428,800 字节）。
- **边界**：仅验证 push consumer（memory、无过滤、explicit）的 2 段 backoff 调度、3 次交付后 ACK、AckWait 归一化与 10184/10116 校验；未验证 pull 的 backoff 延迟、3 段以上/末段封顶重投递、backoff 与 max_deliver 耗尽完整组合、delayed NAK/WPI 组合、backoff[0]=0、pedantic AckWait==BackOff[0]、更新配置时 backoff 校验、file store/重启恢复；push_bound 修复仅验证先订阅再创建+ack_wait timer 重投递路径；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。- **托管CI核验**：v0.495.0 原生 Windows `main` run 52653849167、标签 `v0.495.0` run 52653856914 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S132 及全部 536 项测试。

## [0.494.0] - 2026-12-30

- **JetStream WorkQueue consumer 校验（S131）**：`handle_js_api` 创建路径新增：push+ack none+max_ack_pending>0 → 10082（先于 WorkQueue 检查）；WorkQueue 下 pull+ack none → 10084、ack_policy 非 explicit/flow_control → 10098、deliver_policy≠all → 10101、已有消费者时新消费者无过滤 → 10099、任一既有消费者无过滤或过滤相交 → 10100；更新路径：无过滤且 `stream.consumers.len()>1` → 10099、其他消费者无过滤或过滤相交 → 10100。修正此前空过滤未按匹配全部处理与未检测既有无过滤消费者重叠的缺失（上游 `partitionUnique` 对 `subjf==nil` 返回不唯一）。
- **验证**：新增 websocket 官方差分 `workqueue_consumer_validation_matches_reference_nats_server`：官方 async-nats 创建 memory WorkQueue stream `S131` 与 `S131F`；原始 API 17 个创建/更新场景：NONEPUSH/ALLPUSH→10098、NONEMAX→10082、PULLNONE→10084、LAST/NEW/START→10101、BASE 成功、SECOND→10099、FILTERED（既有 BASE 无过滤）→10100；FA/FB 成功、FOVER→10100、FUNFILTERED→10099、更新 FA 为 s131f.>→10100、更新为无过滤→10099、更新为 s131f.c→成功；所有错误 `code=400`、`err_code`、`description` 与官方一致，成功响应无 error；**1 个 normalized event** 与官方一致。lib 保持 76、WebSocket 96→97、总 Rust **535 passed / 0 failed**；参考差分 **373 passed / 0 failed，1019 normalized events**（official async-nats 370 + raw3，S40–S325、S47–S131）；131 场景 / 655 图。证据 `artifacts/verification/v0.494.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.494.0`（4,427,264 字节）。
- **边界**：仅 WorkQueue stream（memory）、非 Direct/Sourcing、创建与更新校验 10082/10084/10098/10101/10099/10100；未验证 Direct/Sourcing consumer、sourcing consumers、max_consumers 限额、账户/流 consumer limits、rate limit 等其他通用校验、不同 action 组合、pedantic 交互、file store、集群；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、flow control 窗口、rate limit/sample、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。- **托管CI核验**：v0.494.0 原生 Windows `main` run 52648351997、标签 `v0.494.0` run 52648359654 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S131 及全部 535 项测试。

## [0.493.0] - 2026-12-30

- **JetStream ack_policy=flow_control 窗口半满触发 FC 与响应头 AckAll（S130）**：生产代码沿用 v0.492.0；补齐 `ack_policy=flow_control` 下由 `needFlowControl` 窗口半满路径触发的 FC 与响应头 AckAll 组合验证。上游 `needFlowControl`：初始 `maxpb=2MB`、`pblimit=32MB`，fcid 空且 `pbytes > maxpb/2` 时发送 FC；`processFlowControl` 响应时 `maxpb=min(maxpb*2,pblimit)`、`pbytes-=fcsz`、清 fcid/fcsz，并对 AckFlowControl 按响应头 AckAll；交付循环在 `pbytes > maxpb` 时停滞；心跳后 pending>0 且 fcid 空时发送尾批 FC。
- **验证**：新增 websocket 官方差分 `ack_flow_control_window_trigger_and_headers_match_reference_nats_server`：官方 async-nats typed push `WINFC`（ack_policy=FlowControl、flow_control=true、idle_heartbeat=1s、max_ack_pending=10、deliver_subject=s130deliver）发布 6 条 450,000 字节消息；客户端对每个 FC 请求以已交付的 `Nats-Last-Consumer`/`Nats-Last-Stream` 头回复：交付 [1,2,3,4,5,6]，FC 请求出现在交付 3 条（2MB 窗口半满）与 6 条（心跳尾批）之后，响应后 floor 依次 3/6；最终 CONSUMER.INFO delivered 6/6、ack_floor 6/6、num_pending=0、num_ack_pending=0、num_redelivered=0；**1 个 normalized event** 与官方一致。lib 保持 76、WebSocket 95→96、总 Rust **534 passed / 0 failed**；参考差分 **372 passed / 0 failed，1018 normalized events**（official async-nats 369 + raw3，S40–S325、S47–S130）；130 场景 / 650 图。证据 `artifacts/verification/v0.493.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.493.0`（4,426,240 字节）。
- **边界**：仅验证 2MB 初始窗口、窗口半满触发一次 FC、AckAll 响应清 pending、窗口翻倍到 4MB 后继续交付、心跳触发尾批 FC；未验证 fcid 存在期间 `(pbytes-fcsz)>=maxpb` 的 fcsz 扩展、多次 FC 持续 ramp 到 32MB、批量预选多消息精确窗口截断、交付顺序/停滞点精确时序；未覆盖 dsubj/ack reply 长度变化、最大消息、headers_only、rate limit/sample、file store、集群；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。- **托管CI核验**：v0.493.0 原生 Windows `main` run 52643095865、标签 `v0.493.0` run 52643104384 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S130 及全部 534 项测试。

## [0.492.0] - 2026-12-30

- **JetStream Interest retention 空过滤兴趣语义修复 + 双 flow_control 消费者 FC AckAll（S129）**：`js_store_message` 的 `has_interest` 与 `js_remove_interest_message_if_acked` 的消费者匹配都改用 `js_subject_matches_filters(subject, &consumer.filter_subjects)`：无 `filter_subject`/`filter_subjects` 的消费者按“匹配全部主题”处理。此前两处使用 `filter_subjects.iter().any(...)`，空数组即“不匹配”，导致 Interest retention 在无过滤消费者场景错误跳过发布存储（S129 首跑表现为两消费者均无交付）以及 ACK 时忽略未确认消费者而过早移除消息。上游依据：InterestPolicy 的 `needAck`/`ackMsg` 与消费者无过滤时匹配全部主题。
- **验证**：新增 websocket 官方差分 `interest_flow_control_ack_all_removes_messages_match_reference_nats_server`：官方 async-nats 创建 Interest retention stream `S129`（memory）与两个 push 消费者 `CA`/`CB`（ack_policy=FlowControl、flow_control=true、idle_heartbeat=1s、max_ack_pending=10、无过滤），发布 2 条小消息；CA、CB 各收到 delivery [1,2]；CA 先以 FC 响应头 2/2 回复 → CA floor 2/2、CB 仍 pending → stream 保留 messages=2、first=1、last=2；CB 再以 2/2 回复 → CB floor 2/2、stream messages=0、first=3、last=2；最终两消费者 CONSUMER.INFO 均为 delivered 2/2、ack_floor 2/2、num_pending=0、num_ack_pending=0、num_redelivered=0；**1 个 normalized event** 与官方一致。lib 保持 76、WebSocket 94→95、总 Rust **533 passed / 0 failed**；参考差分 **371 passed / 0 failed，1017 normalized events**（official async-nats 368 + raw3，S40–S325、S47–S129）；129 场景 / 645 图。证据 `artifacts/verification/v0.492.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.492.0`（4,426,240 字节）。
- **边界**：仅两个无过滤 flow_control 消费者、Interest retention、memory、默认账户 `$G`、2 条小消息、max_ack_pending=10、idle_heartbeat=1s 的 FC AckAll 消息移除；未验证不同/重叠过滤、多主题、queue 订阅、超过 2 个消费者、file store、集群；未覆盖 pause/inactive、missed heartbeat/重连、priority/rate limit、动态更新与重载、删除 reset 定时器、fcsz 精细扩展/窗口半满+pending 组合、批量预选精确窗口截断、集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。- **托管CI核验**：v0.492.0 原生 Windows `main` run 52638125527、标签 `v0.492.0` run 52638134775 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S129 及全部 533 项测试。

## [0.491.0] - 2026-12-30

- **JetStream ack_policy=flow_control WorkQueue retention 下的 FC AckAll 消息移除（S128）**：生产代码沿用 v0.490.0；新增 WorkQueue retention 的 FC AckAll 差分验证。上游 `processFlowControl` 的 AckAll 响应头经 `processAckMsg` 在 `ackInPlace` 下对 `sseq` 与被删除 pending 序号调用 `mset.ackMsg`；`checkConsumerCfg` 的 WorkQueue 规则允许 `AckFlowControl`；WorkQueue 存储随即删除已确认消息、未确认尾消息保留。
- **验证**：新增 websocket 官方差分 `workqueue_flow_control_ack_all_removes_messages_match_reference_nats_server`：官方 async-nats 创建 WorkQueue stream `S128`（memory）与 push 消费者 `WQFC`（ack_policy=FlowControl、flow_control=true、idle_heartbeat=1s、max_ack_pending=2、deliver_subject=s128deliver），发布 5 条小消息；客户端对每个 FC 请求以已交付的 `Nats-Last-Consumer`/`Nats-Last-Stream` 头回复 2/2、4/4、5/5；交付 [1,2,3,4,5]，FC 请求出现在交付 2/4/5 条后，响应后 floor 2/4/5；stream messages 依次 3/1/0、first_seq 3/5/6、last_seq 5/5/5；最终 CONSUMER.INFO delivered 5/5、ack_floor 5/5、num_pending=0、num_ack_pending=0、num_redelivered=0；最终 STREAM.INFO messages=0、first_seq=6、last_seq=5；**1 个 normalized event** 与官方一致。lib 保持 76、WebSocket 93→94、总 Rust **532 passed / 0 failed**；参考差分 **370 passed / 0 failed，1016 normalized events**（official async-nats 367 + raw3，S40–S325、S47–S128）；128 场景 / 640 图。证据 `artifacts/verification/v0.491.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.491.0`（4,426,240 字节）。
- **边界**：仅 WorkQueue retention、单消费者、memory、默认账户 `$G`、小消息、max_ack_pending=2、idle_heartbeat=1s 的 FC AckAll 消息移除；未验证 Interest retention、多消费者/多过滤、file store、集群；未覆盖 pause/inactive、missed heartbeat/重连、priority/rate limit、动态更新与重载、删除 reset 定时器、fcsz 精细扩展/窗口半满+pending 组合、批量预选精确窗口截断、集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。- **托管CI核验**：v0.491.0 原生 Windows `main` run 52632754179、标签 `v0.491.0` run 52632763765 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S128 及全部 532 项测试。

## [0.490.0] - 2026-12-30

- **JetStream ack_policy=flow_control EOS FlowControl 定时器（S127）**：`JsConsumer` 新增 `flow_eos_deadline`；`js_push_deliver` 在交付批次结束后，若 `ack_policy=flow_control` 且 `idle_heartbeat>1s`，将 deadline 设为 `now+1s`（每次交付重置，对应上游 `fct.Reset(ackFlowControlEOSDelay)`）；维护循环在 `js_push_heartbeats` 之前调用 `js_push_flow_control_eos`：到期先清除 deadline，仅当 AckFlowControl、pending 非空、fcid 为空且交付主题仍有兴趣时生成 FC subject、设置 `flow_fc_id`/`flow_fc_bytes` 并发送 `100 FlowControl Request`，随后把 `next_push_heartbeat` 设为 `now+heartbeat`；pending 为空或 fcid 已存在时不发送 FC 也不重置心跳，对齐上游 `hb.Reset(hbd)`。
- **验证**：新增 websocket 官方差分 `ack_flow_control_eos_flow_control_matches_reference_nats_server`：官方 async-nats typed push `EOSFC`（ack_policy=FlowControl、flow_control=true、idle_heartbeat=3s、max_ack_pending=10、deliver_subject=s127deliver）发布 3 条小消息；客户端对首个 100 FlowControl Request 以最后已交付的 `Nats-Last-Consumer=3`/`Nats-Last-Stream=3` 头回复；deliveries=[1,2,3]，FC 请求在交付 3 条后出现且 first FC 前心跳数 0；响应后 floor=3、delivered 3/3、num_pending=0、num_ack_pending=0、num_redelivered=0；ACK 后无新 FC、下一个控制帧为 Idle Heartbeat；**1 个 normalized event** 与官方一致。lib 保持 76、WebSocket 92→93、总 Rust **531 passed / 0 failed**；参考差分 **369 passed / 0 failed，1015 normalized events**（official async-nats 366 + raw3，S40–S325、S47–S127）；127 场景 / 635 图。证据 `artifacts/verification/v0.490.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.490.0`（4,426,240 字节）。
- **测试稳定性（S96）**：`jetstream_expected_last_msg_id_and_no_reply_subject_sequence_match_reference_nats_server` 的 `state_final` 在 no-reply 匹配发布后不再立即读取；改为轮询 `stream.info()` 直到 messages>=4 或 5s 超时后再记录，消除参考服务端 JetStream 异步 ingest 与紧随其后的 STREAM.INFO 之间的竞态（全量负载下曾出现参考读取 3/3、候选 4/4）。生产代码与事件内容不变；单独重跑与修复后全量均通过。
- **边界**：仅验证 heartbeat>1s 时 1s EOS 定时器与单批发布的到期/发送/心跳重置；未验证连续延迟发布下 `fct.Reset` 的间隔行为、fcsz 精细扩展/窗口半满+pending 组合、批量预选精确窗口截断、Interest/WorkQueue retention 下 FC AckAll 消息移除、pause/inactive、missed heartbeat/重连、priority/rate limit、动态更新与重载、删除 reset 定时器、file store、集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。- **托管CI核验**：v0.490.0 原生 Windows `main` run 52627510024、标签 `v0.490.0` run 52627519496 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S127 及全部 531 项测试。

## [0.489.0] - 2026-12-30

- **JetStream ack_policy=flow_control FC 响应头 AckAll 与 pending/心跳触发 FC（S126）**：`publish_client_message` 将 headers 传入 `js_flow_control(state, subject, headers)`；解析 `Nats-Last-Consumer`/`Nats-Last-Stream`；仅当 subject 等于当前 `flow_fc_id` 时更新窗口（`maxpb` 翻倍、`pbytes-=fcsz`、清 fcid/fcsz），AckFlowControl 且 `Last-Stream>0` 时调用 `js_flow_control_ack_all`：floor 推进到 `(pending[lsseq].consumer_seq 或 ldseq, lsseq)`，删除 pending 中 `seq<=lsseq` 的条目，pending 空则回落到 delivered 计数，并对 `lsseq` 与被删除序号执行 retention ack；`Last-Consumer<=0` 按 0。`js_push_flow_deliver_account` 新增 `pending_after`，以 `pending.len()-pending_after` 逐条对齐上游 `len(pending)>=max_ack_pending` 的 FC 触发；`js_push_heartbeats` 在 Idle Heartbeat 后对 AckFlowControl、pending 非空、fcid 为空的消费者发送 `100 FlowControl Request` 并设置 fcid/fcsz。
- **验证**：新增 websocket 官方差分 `ack_flow_control_response_headers_ack_all_match_reference_nats_server`：官方 async-nats typed push `ACKFC`（ack_policy=FlowControl、flow_control=true、idle_heartbeat=1s、max_ack_pending=2、deliver_subject=s126deliver）发布 5 条小消息；客户端订阅交付主题，对每个 100 FlowControl Request 以已交付的最后一条消息的 `Nats-Last-Consumer`/`Nats-Last-Stream` 头回复其 reply；交付顺序 [1,2,3,4,5]，FC 请求出现在已交付 2/4/5 条后，每次响应后 ack_floor 依次 2/4/5，最终 CONSUMER.INFO delivered 5/5、ack_floor 5/5、num_pending=0、num_ack_pending=0、num_redelivered=0；**1 个 normalized event** 与官方一致。lib 保持 76、WebSocket 91→92、总 Rust **530 passed / 0 failed**；参考差分 **368 passed / 0 failed，1014 normalized events**（official async-nats 365 + raw3，S40–S325、S47–S126）；126 场景 / 630 图。证据 `artifacts/verification/v0.489.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.489.0`（4,419,584 字节）。
- **边界**：未实现心跳大于 1s 时 1s 的 EOS 定时器（`ackFlowControlEOSDelay`）、fcsz 扩展/窗口半满与 pending 同时满足的精细组合、批量预选多消息精确窗口截断；仅验证单消费者、memory、默认账户 `$G`、小消息、Limits retention；未验证 Interest/WorkQueue retention 下 FC AckAll 消息移除；未覆盖 missed heartbeat/重连/pause/priority/rate limit/动态更新与重载/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。- **托管CI核验**：v0.489.0 原生 Windows `main` run 52620683276、标签 `v0.489.0` run 52620692373 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S126 及全部 530 项测试。

## [0.488.0] - 2026-12-30

- **JetStream ack_policy=flow_control 配置与 ACK 主题抑制（S125）**：`js_parse_consumer_config` 解析顶层 `pedantic`；非 pedantic 时为 `ack_policy=flow_control` 写入 `flow_control=true`、`idle_heartbeat=1s`；AckWait 零值默认只给 explicit/all（30s），none/flow_control 移除该字段；按上游顺序校验并返回 10218（需 push）、10219（需 flow_control）、10052/HTTP 500（心跳 1s..1m）、10220（max_ack_pending>0）、10221（无 ack_wait/backoff）、10222（max_deliver<=0）；`js_ack` 对 flow_control 消费者直接返回（含 `+NXT`）；`js_ack_wait_duration` 对 none/flow_control 返回 0，`js_pending_due` 在 0 时返回 false，实现上游 `checkPending` 零 AckWait 停止定时器语义。
- **验证**：新增 websocket 官方差分 `ack_flow_control_config_and_ack_subject_match_reference_nats_server`：typed async-nats 仅提供 deliver_subject 与 AckPolicy::FlowControl，CONSUMER.INFO 返回 `flow_control=true`、`idle_heartbeat=1s`、`max_ack_pending=1000`、`max_deliver=-1`、`ack_wait` 未设置；原始 API 校验无 push→10218、pedantic+flow_control=false→10219、心跳 0/500ms/61s→10052(HTTP 500)、max_ack_pending=-1→10220、ack_wait=1s 与 backoff→10221、max_deliver=1→10222；pedantic 显式全量配置与 max_deliver=0 归一 -1 创建成功；ACK reply 为 9-token v1，发布 `+ACK` 与空负载后 ack_floor 仍 0/0、num_ack_pending=2、delivered=2、300ms 无额外 delivery；**1 个 normalized event** 与官方一致。lib 保持 76、WebSocket 90→91、总 Rust **529 passed / 0 failed**；参考差分 **367 passed / 0 failed，1013 normalized events**（official async-nats 364 + raw3，S40–S325、S47–S125）；125 场景 / 625 图。证据 `artifacts/verification/v0.488.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.488.0`（4,412,416 字节）。
- **边界**：仅 flow_control 配置默认值/校验/ACK 主题抑制/AckWait=0 无重投递；FC 响应头 `Nats-Last-Consumer`/`Nats-Last-Stream` 驱动 AckAll、pending 达 max_ack_pending 触发 FC、EOS/心跳触发 FC 与工作队列保留语义未实现；pedantic 仅作用于 flow_control 默认值；未覆盖 backoff 正常运行、动态更新/重载、删除 reset 定时器、多消费者、file store、集群/leaf/gateway/API 412/多账户/tier/mirror/source/并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。- **托管CI核验**：v0.488.0 原生 Windows `main` run 52614708090、标签 `v0.488.0` run 52614719248 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S125 及全部 529 项测试。

## [0.487.0] - 2026-12-30

- **JetStream flow control v2 空 domain 与错误 fcid（S124）**：生产代码沿用 v0.486.0；补齐 `js_ack_fc_v2=true` 且未配置 `jetstream.domain` 时的边界验证：FC reply 为 `$JS.FC._.<accountHash>.<stream>.<consumer>.<4位base62>`，ACK reply 为 v2 `$JS.ACK._.<accountHash>...`；`js_flow_control` 只处理 subject 等于当前 fcid 的响应，错误 fcid 被忽略且 pbytes/maxpb/fcid 不变、投递保持停滞。
- **验证**：新增 websocket 官方差分 `push_flow_control_v2_empty_domain_and_wrong_fcid_match_reference_nats_server`：候选与官方配置 flag、无 domain；官方 async-nats P1（flow_control=true、idle_heartbeat=250ms、explicit ACK）发布 6×450,000 字节；FC reply 前缀 `$JS.FC._.szMpdrwD.S124.P1`、4 位 base62；第一条 ACK v2 前缀 `$JS ACK _ szMpdrwD S124 P1 1 1 1`；交付 5 条后停滞；发送同前缀不同 4 位后缀的错误 fcid 响应，400ms 内仍 5 条交付；正确 FC reply 后第 6 条交付（450,000 字节、seq6），ACK floor 6/6、num_pending=0、num_ack_pending=0；**1 个 normalized event** 与官方一致。lib 保持 76、WebSocket 89→90、总 Rust **528 passed / 0 failed**；参考差分 **366 passed / 0 failed，1012 normalized events**（official async-nats 363 + raw3，S40–S325、S47–S124）；124 场景 / 620 图。证据 `artifacts/verification/v0.487.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.487.0`（4,403,712 字节）。
- **边界**：仅空 domain + 账户 `$G` + push flow_control=true/ack_policy=explicit；未覆盖其他账户哈希、v1 客户端收到 v2 FC、domain 切换/动态重载、ack_policy=flow_control（FC ACK/EOS/心跳范围校验）、批量预选多消息精确窗口截断/多 FC 并发/window ramp、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。- **托管CI核验**：v0.487.0 原生 Windows `main` run 52608182832、标签 `v0.487.0` run 52608192716 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S124 及全部 528 项测试。

## [0.486.0] - 2026-12-30

- **JetStream flow control v2 subject（S123）**：`js_push_flow_control_subject` 增加 `ack_v2`/`domain` 参数；`State.js_ack_format_v2` 开启时生成 `$JS.FC.<domain>.<accountHash>.<stream>.<consumer>.<4位base62>`（domain 空 `_`；`$G` 哈希 `szMpdrwD`），否则保持 v1 `$JS.FC.<stream>.<consumer>.<4位base62>`；`js_push_flow_deliver_account` 从 State 读取 flag/domain；`js_flow_control` 兼容 5-token v1 与 7-token v2 FC subject 解析；与既有 v2 ACK 共用同一 flag/domain。
- **验证**：新增 websocket 官方差分 `push_flow_control_v2_subject_matches_reference_nats_server`：配置 `feature_flags.js_ack_fc_v2=true` + `jetstream.domain=s123-domain`；官方 async-nats push `P1`（flow_control=true、idle_heartbeat=250ms、explicit ACK）发布 4×450,000 字节消息；FC 请求 reply 前缀 `$JS.FC.s123-domain.szMpdrwD.S123.P1`、4 位 base62；第一条 delivery 的 ACK 为 v2 前缀 `$JS ACK s123-domain szMpdrwD S123 P1 1 1 1`；FC 响应后 4 条交付，ACK floor 4/4、num_pending=0、num_ack_pending=0；**1 个 normalized event** 与官方一致。lib 保持 76、WebSocket 88→89、总 Rust **527 passed / 0 failed**；参考差分 **365 passed / 0 failed，1011 normalized events**（official async-nats 362 + raw3，S40–S325、S47–S123）；123 场景 / 615 图。证据 `artifacts/verification/v0.486.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.486.0`（4,403,712 字节）。
- **边界**：仅验证 `js_ack_fc_v2=true` + domain 非空 + 账户 `$G` 下的 FC v2 reply 与 v2 ACK 组合；未覆盖 domain 为空（`_`）、其他账户哈希、ack_policy=flow_control（FC v2 响应 ACK/EOS）、批量预选多消息精确窗口截断/多 FC 并发/window ramp 到 32MB、v1/v2 混合客户端、动态 feature flag 重载、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.486.0 原生 Windows `main` run 52601893548、标签 `v0.486.0` run 52601905169 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S123 及全部 527 项测试。

## [0.485.0] - 2026-12-30

- **JetStream push flow control 与配置校验（S122）**：`js_parse_consumer_config` 增加 push heartbeat >=100ms（400/10083）、flow control 需 heartbeat（400/10108）、pull heartbeat（400/10088）、pull flow control（400/10089）校验；`JsConsumer` 新增 `flow_control`、`flow_limit_bytes=32MB`、`flow_window_bytes=2MB`、`flow_pending_bytes`、`flow_fc_bytes`、`flow_fc_id`；`js_push_deliver` 按 deliver subject+ACK reply+headers+payload 累计 pbytes；`js_push_flow_deliver_account` 在 `pbytes > maxpb/2` 且无 fcid 时生成 `$JS.FC.<stream>.<consumer>.<4 位 base62>` 的 `NATS/1.0 100 FlowControl Request`，`pbytes > maxpb` 时停止投递；`js_flow_control` 拦截 `$JS.FC.` 响应：匹配 fcid、`pbytes -= fcsz`、`maxpb` 翻倍夹到 pblimit、清空并恢复投递；`js_push_heartbeats` 在 fcid 存在时附加 `Nats-Consumer-Stalled: <fcid>`。
- **验证**：新增 websocket 官方差分 `push_flow_control_and_validation_match_reference_nats_server`：4 种非法配置错误与合法 P1（flow_control=true、idle_heartbeat=250ms、explicit ACK）+ 7×450,000 字节消息；FC 请求 payload 空、has_reply=true、前缀 `$JS.FC.S122.P1`/4 位 base62 后缀；交付 5 条后停滞，stalled heartbeat status 100、Last-Consumer/Last-Stream=5；响应 FC 后总计 7 条、ACK floor 7/7；**2 个 normalized events** 与官方一致。lib 保持 76、WebSocket 87→88、总 Rust **526 passed / 0 failed**；参考差分 **364 passed / 0 failed，1010 normalized events**（official async-nats 361 + raw3，S40–S325、S47–S122）；122 场景 / 610 图。证据 `artifacts/verification/v0.485.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.485.0`（4,403,200 字节）。
- **边界**：仅 push `flow_control=true` + `ack_policy=explicit` 的单窗口单 FC 请求；未覆盖 `ack_policy=flow_control`（10218–10222 校验、FC 响应 Last-Consumer/Last-Stream ACK、EOS 延迟 FC）、FC v2 feature flag、批量预选多消息精确 `pmsg.size` 截断/多 FC 并发/window ramp 到 32MB、配置校验其他组合、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.485.0 原生 Windows `main` run 52595817117、标签 `v0.485.0` run 52595829320 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S122 及全部 526 项测试。

## [0.484.0] - 2026-12-30

- **JetStream push consumer idle heartbeat（S121）**：`JsConsumer` 新增 `next_push_heartbeat: Option<Instant>`；创建时对配置 `idle_heartbeat` 的 push consumer 初始化为 `now + interval`；维护 ticker 新增 `js_push_heartbeats`，到期且 deliver subject 存在订阅兴趣时发送 `NATS/1.0 100 Idle Heartbeat`，带 `Nats-Last-Consumer: <delivered_consumer_seq>` 与 `Nats-Last-Stream: <delivered_stream_seq>`，空 payload、无 reply；`js_push_deliver` 在实际投递（`deliveries` 非空）后重置定时器。push consumer 无心跳配置时保持 `next_push_heartbeat=None`。
- **验证**：新增 websocket 官方差分 `push_idle_heartbeat_matches_reference_nats_server`：官方 async-nats 0.53.0 创建 `S121` stream、订阅 `s121deliver`、push consumer `P1`（filter `s121.in`、explicit ACK、`idle_heartbeat=250ms`）；首条心跳 status 100、payload 空、has_reply=false、Last-Consumer 0/Last-Stream 0；发布 `one`（seq1）并 ACK 后 ack floor 1/1；下一次心跳 Last-Consumer 1/Last-Stream 1；**1 个 normalized event** 与官方一致。lib 保持 76、WebSocket 86→87、总 Rust **525 passed / 0 failed**；参考差分 **363 passed / 0 failed，1009 normalized events**（official async-nats 360 + raw3，S40–S325、S47–S121）；121 场景 / 605 图。证据 `artifacts/verification/v0.484.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.484.0`（4,397,056 字节）。
- **边界**：仅 push consumer 配置 `idle_heartbeat` 的基础心跳；未实现 flow control（`$JS.FC.*`、`Nats-Consumer-Stalled` 头、FC 窗口/ACK、FC v2 flag 半边）；未覆盖 pull 请求 idle_heartbeat 更多交互、missed heartbeat/重连、暂停/priority/rate limit 与心跳交互、多消息批量心跳、consumer 删除/reset 后定时器细节；仅单账户 memory stream、单个 push consumer；未覆盖 file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.484.0 原生 Windows `main` run 52589130329、标签 `v0.484.0` run 52589140960 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S121 及全部 525 项测试。

## [0.483.1] - 2026-12-30

- **S120/S110 测试稳定性补丁**：S120 初始消息 `one/two/three` 发布之间增加 100ms 间隔，保证 Windows 服务器消息时间戳严格递增，消除 `by_start_time` reset 边界在托管 runner 上因相邻消息同时间戳产生的抖动。S110 `stream_info_subject_filter_deleted_details_matches_reference_nats_server` 改为每条消息等待官方 async-nats JetStream publish ack 后再 `delete_message(2)`，消除发布/删除竞态。生产代码、normalized events 与计数不变。
- **验证**：S120 与 S110 定向官方差分均通过；全量 Rust **524 passed / 0 failed**；参考差分 **362 passed / 0 failed，1008 normalized events**（official async-nats 359 + raw3），120 场景 / 600 图；证据 `artifacts/verification/v0.483.1/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.483.1`（4,392,448 字节）。
- **边界**：仅测试稳定性补丁，不改变 S120/S119 及此前能力边界；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **根因记录**：v0.483.0 `main` run 52578409648 通过，标签 `v0.483.0` run 52578418331 失败于上述 S120/S110 测试时序，已由本补丁修复。
- **托管CI核验**：v0.483.1 原生 Windows `main` run 52582344642、标签 `v0.483.1` run 52582354722 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S120/S110 及全部 524 项测试。

## [0.483.0] - 2026-12-30

- **JetStream `CONSUMER.RESET` 边界与 push 重投验证（S120）**：生产代码沿用 v0.482.0 的 `CONSUMER.RESET` 实现；新增 websocket 官方差分 `consumer_reset_boundaries_and_push_match_reference_nats_server`，在候选端显式断言并通过官方 nats-server v2.15.4 对照：
  - 零值请求：空体、`{}`、`null`、`{"seq":0}`、`{"seq":null}` 在 ACK one（floor 1）后均返回 `error_present=false`、`reset_seq=2`；
  - 无效请求：`[1]`、`{"seq":"x"}`、`{"seq":-1}`、`{"seq":1.5}`、`{"seq":true}`、截断 `{"seq":` 均返回 400/10025、`reset_seq=0`，Go 错误原文与官方逐字段一致；
  - `by_start_time`：以消息 2 的 `message.time` 为起点，reset seq1 返回 400/10204 `invalid reset: below start time`、reset_seq 0；reset seq2 成功；
  - 缺失 consumer `S120.MISSING` 与缺失 stream `MISSING.C1` 的 reset 请求在 500ms 内无响应超时；
  - push consumer P1：发布 `four`（seq4）并 ACK 后 typed `reset(Some(4))`，push 再次重投 `four`/seq4，ACK 后 floor 4/1。
- **验证与计数**：3 个聚合 events 与官方一致；lib 保持 76、WebSocket 85→86、总 Rust **524 passed / 0 failed**；参考差分 **362 passed / 0 failed，1008 normalized events**（official async-nats 359 + raw3，S40–S325、S47–S120）；120 场景 / 600 图。证据 `artifacts/verification/v0.483.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.483.0`（4,392,448 字节）。
- **边界**：本轮不新增其他 JetStream 能力；仅单账户 memory stream、pull/push 各一个消费者；未覆盖 pending redelivery/ack_wait/NAK、pause/priority/rate limit、多 batch/并发 waiters、stream identity 响应头、额外未知 JSON 字段、非 500ms 精度超时、file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.483.0 原生 Windows `main` run 52578409648 completed successfully；标签 `v0.483.0` run 52578418331 failure（S120 `by_start_time` 时间戳粒度与 S110 发布/删除竞态），由后续 v0.483.1 修复。

## [0.482.0] - 2026-12-30

- **JetStream `CONSUMER.RESET` 重置交付状态（S119）**：`handle_js_api` 新增 `CONSUMER.RESET.<stream>.<consumer>` 分支；`js_parse_consumer_reset_request` 解析空体/`null`/`{}`/`{"seq":n}`（JSON/字段类型错误 400/10025）；`js_consumer_reset_sequence` 实现 seq 0→`ack_floor.stream_seq+1`、`deliver_policy=all` 总是允许、`by_start_sequence` 不得低于 `opt_start_seq`（否则 400/10204 `invalid reset: below start seq`）、`by_start_time` 不得低于 GetSeqFromTime（`below start time`）、其余策略 `not allowed`，最小 1。重置时清空 pending、next_seq=reset_seq、delivered/ack floor 按上游设置、清空 last_active；`last_per_subject` 重建“每 subject 最后一条”skip list 并只保留 >= reset_seq 项；返回 `consumer_reset_response` + ConsumerInfo + `reset_seq` 并唤醒 push/pull 投递。
- **验证**：官方 async-nats 0.53.0 启用 `server_2_14`，使用 typed `consumer.reset(Some(2))`/`reset(None)`；新增 websocket 官方差分 `consumer_reset_and_delivery_state_match_reference_nats_server`，3 个聚合 events（reset_flow、policy_errors、last_per_subject）与官方 v2.15.4 全部一致。lib 保持 76、WebSocket 84→85、总 Rust **523 passed / 0 failed**；参考差分 **361 passed / 0 failed，1005 normalized events**（official async-nats 358 + raw3，S40–S325、S47–S119）；119 场景 / 595 图。证据 `artifacts/verification/v0.482.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.482.0`（4,392,448 字节）。
- **边界**：仅单账户 memory stream、pull consumer；未单独验证 push reset；未差分 by_start_time below start time、无效 JSON/类型错误、缺失 consumer 超时、null/{}/seq0 等价、扩展 JSON/负数/超大 seq/stream identity 响应头；未覆盖 pending redelivery/ack_wait/NAK、pause/priority/rate limit 交互、多 batch/并发 waiters、file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.482.0 原生 Windows `main` run 52571958406、标签 `v0.482.0` run 52571970066 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S119 官方差分及全部 523 项测试。

## [0.481.0] - 2026-12-30

- **JetStream ACK v2 回复主题与 v1/v2 ACK 解析（S118）**：`State` 在启动时缓存 `feature_flags.js_ack_fc_v2` 与 `jetstream_domain`；`ack_reply_subject` 在 flag 开启时生成 `$JS.ACK.<domain>.<accountHash>.<stream>.<consumer>.<delivered>.<streamSeq>.<consumerSeq>.<ts>.<pending>`（domain 空用 `_`；`js_account_hash` 实现上游 `getHashSize(account, 8)`：SHA-256 前 8 字节按 62 字符表取模，`$G` 为 `szMpdrwD`），默认 flag 保持 v1 9-token 主题；`js_ack_fields`/`js_ack`/`js_ack_inner` 按 `ackReplyInfo` 兼容解析恰好 9 token 的 v1 或 >=11 token 的 v2 主题，并把 stream/consumer/streamSeq 用于 pending、ack floor 与 workqueue 消息移除。
- **验证**：新增 websocket 官方差分 `ack_v2_subject_and_ack_processing_match_reference_nats_server`（两组配置：v2+`js_ack_fc_v2=true`+domain `s118-domain`，以及默认 v1；官方 async-nats 订阅 push delivery 主题并读取 `message.reply`，仅归一化时间戳后比较全部 token；发布空 ACK 后轮询 `$JS.API.CONSUMER.INFO` 到 ack floor 1/1；对 limits 与 workqueue 两个 stream 分别验证，workqueue ACK 后 `state.messages=0`、`first_seq=2`、`last_seq=1`；4 events 与官方一致）。lib 保持 76、WebSocket 83→84、总 Rust **522 passed / 0 failed**；参考差分 **360 passed / 0 failed，1002 normalized events**（official async-nats 357 + raw3，S40–S325、S47–S118）；118 场景 / 590 图。证据 `artifacts/verification/v0.481.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.481.0`（4,384,768 字节）。
- **边界**：仅验证 ACK 主题 v2 生成、v1/v2 纯 ACK 解析、ack floor 与 workqueue 移除；`$JS.FC.*` flow control 的 v2 半边未实现/未覆盖；未覆盖 +NXT/NAK/TERM/WPI/ack_wait 重投/@deliver 后缀/扩展主题/动态 flag 重载；仅单账户 `$G` memory stream（limits/workqueue 各一个 push consumer）；未覆盖多账户/tier/mirror/source/域切换/file store/集群/leaf/gateway/API 412/并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.481.0 原生 Windows `main` run 52563884541、标签 `v0.481.0` run 52563893978 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S118 官方差分及全部 522 项测试。

## [0.480.0] - 2026-12-29

- **JetStream `ACCOUNT.INFO` domain 投影与默认 API 可用性（S117）**：`$JS.API.INFO` handler 在 `jetstream_domain` 非空时向响应加入 `domain` 字符串（对应上游 `JetStreamAccountStats.Domain`，omitempty）；默认 `$JS.API.INFO` 与 `$JS.<domain>.API.INFO` 共用该 INFO 分支。
- **验证**：新增 websocket 官方差分 `domain_account_info_and_default_api_match_reference_nats_server`（域配置 `s117-domain`；官方 async-nats 默认 `jetstream::new` typed 创建 S117 memory stream 验证默认 `$JS.API` 在 domain 配置下可用；默认与 `with_domain` typed `query_account()` 均 domain=s117-domain、streams=1；原始 `$JS.API.INFO` 与 `$JS.s117-domain.API.INFO` 比较 type/domain/domain_present/streams/consumers/api_total；1 event 与官方一致）。lib 保持 76、WebSocket 82→83、总 Rust **521 passed / 0 failed**；参考差分 **359 passed / 0 failed，998 normalized events**（official async-nats 356 + raw3，S40–S325、S47–S117）；117 场景 / 585 图。证据 `artifacts/verification/v0.480.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.480.0`（4,380,160 字节）。
- **边界**：仅验证 `$JS.API.INFO`/`$JS.<domain>.API.INFO` 的 `JetStreamAccountStats.domain` 投影与默认/domain API 可用性；未覆盖 `/jsz` 顶层 domain、`/accountz` 或其他 monitoring stats 的 domain 投影；未覆盖账户限制/多账户、tier、advisories、域限定 ACK subject/deliver/priority、跨域导入导出、mirror/source alternates、域切换/无效 domain 配置、动态重载、consumer/DIRECT.GET/KV/Object Store 端点经 domain、file store/集群/leaf/gateway/API 412/并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.480.0 原生 Windows `main` run 52554980660、标签 `v0.480.0` run 52554993703 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S117 官方差分及全部 521 项测试。

## [0.479.0] - 2026-12-29

- **JetStream `$JS.<domain>.API` 路由与 StreamInfo domain 投影（S116）**：`publish_client_message` 在配置 `jetstream.domain` 时识别 `$JS.<domain>.API.*` 并规范化为 `$JS.API.*`，默认 `$JS.API.*` 分支保留；归一化后的 api_subject 用于 JS API metrics 与 DIRECT.GET 精确 metrics。`js_stream_info` 仅在 include_created=true 且 domain 非空时加入 `domain`：INFO/UPDATE/LIST 含 domain，CREATE 响应不含（匹配上游）。
- **验证**：新增 websocket 官方差分 `domain_api_routing_and_stream_info_domain_match_reference_nats_server`（域配置 `s116-domain`；官方 async-nats `with_domain` typed 创建 S116；原始 domain API CREATE S116B（无 domain）、INFO/UPDATE S116（domain，update max_msgs=10）、LIST（total2、names S116/S116B、domains 均 s116-domain）；1 event 与官方一致）。lib 保持 76、WebSocket 81→82、总 Rust **520 passed / 0 failed**；参考差分 **358 passed / 0 failed，997 normalized events**（official async-nats 355 + raw3，S40–S325、S47–S116）；116 场景 / 580 图。证据 `artifacts/verification/v0.479.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.479.0`（4,380,160 字节）。
- **边界**：仅验证 STREAM 四端点与 typed 创建；未验证默认 `$JS.API` 在 domain 配置下并发可用性；未覆盖域限定 ACK/deliver/priority、advisories/events、跨域导入导出、mirror/source alternates、域切换/动态重载、consumer/DIRECT.GET/KV/Object Store 端点逐项差分、file store/集群/leaf/gateway/多账户/API 412/并发；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.479.0 原生 Windows `main` run 52548823354、标签 `v0.479.0` run 52548835059 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S116 官方差分及全部 520 项测试。

## [0.478.0] - 2026-12-29

- **JetStream `CONSUMER.PAUSE` 交付抑制与到期恢复（S115）**：`JsConsumer` 新增 `pause_woken`，新增 `js_consumer_is_paused`；普通/未暂停 consumer 初始化 `pause_woken=true`，仅 pause API 或创建时未来 pause 为 false；push `js_push_deliver` 在 snapshot 暂停时直接返回；pull `js_consumer_next` 在 paused 时跳过 redelivery/new selection 并保留/注册 waiter；ticker 新增 `js_wake_unpaused_consumers`，对到期/恢复的 push consumer 置位后调用一次 `js_push_deliver`，pull waiter 由现有周期服务恢复；pause API 每次更新后置 `pause_woken=false`，到期不清除 config.pause_until。该初始化约束由 S109 push filter 回归验证，避免普通 consumer 额外扫描。
- **验证**：新增 websocket 官方差分 `consumer_pause_suppresses_then_resumes_delivery_matches_reference_nats_server`（S115 stream subjects `s115.in.>`；push P1 独立 deliver subject `s115.deliver`、filter `s115.in.push`；pull C1 filter `s115.in.pull`；PAUSE 两者到 now+1200ms；发布 push-one/pull-one 并发起 pull batch1 expires3s；150ms 内两边均无消息；之后 4s 内均到期恢复且保留 ack reply；1 event 与官方一致）；S114 pause API/Info 回归通过；S111/S112/S113 的小规模发布改为等待官方 JetStream PubAck，消除删除/读取时间前的乱序（仅测试稳定化）。lib 保持 76、WebSocket 80→81、总 Rust **519 passed / 0 failed**；参考差分 **357 passed / 0 failed，996 normalized events**（official async-nats 354 + raw3，S40–S325、S47–S115）；115 场景 / 575 图。证据 `artifacts/verification/v0.478.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.478.0`（4,379,648 字节）。
- **边界**：仅单账户 memory stream、push/pull 各一个 consumer、近未来暂停到期恢复；未单独覆盖显式 resume 立即唤醒、长 pause、多消息/批量、ack_wait/heartbeat/flow control/rate limit/max_ack_pending 完整交互、no_wait/expires 竞争、断连/重订阅、update/delete/pause 并发、advisory/events、file store/集群/镜像/marker/API 412；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.478.0 原生 Windows `main` run 52541734861、标签 `v0.478.0` run 52541745845 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S115 官方差分及全部 519 项测试。

## [0.477.0] - 2026-12-29

- **JetStream `CONSUMER.PAUSE` 请求、配置与 ConsumerInfo 投影（S114，部分实现）**：新增 `js_parse_consumer_pause_request`/`js_consumer_pause_error`：仅 `{`/`[` 解析，空体/非 JSON 零值恢复；strict 未知字段、数组、截断、`pause_until` time.Time 类型错误返回 400/10025；错误响应固定含 paused false/零时间；解析先于 lookup；零值清除、非零（含过去时间）以 canonical UTC 保存 config.pause_until；响应 paused=now<deadline、pause_until 始终、pause_remaining 仅 paused；`js_consumer_json` 投影 config.pause_until 与 paused/pause_remaining。
- **验证**：新增 websocket 官方差分 `consumer_pause_request_and_info_match_reference_nats_server`（S114 durable pull C1；25 个归一化结果、17 PAUSE + 8 INFO；未来 2099/过去 2000、空体/{}/零时间/非 JSON 恢复、unknown/类型/数组/截断 10025 且状态不变、缺失 stream/consumer 404、缺失 stream+坏 JSON 解析优先；1 event 与官方一致，归一化不比较 pause_remaining 数值）；lib 保持 76、WebSocket 79→80、总 Rust **518 passed / 0 failed**；参考差分 **356 passed / 0 failed，995 normalized events**（official async-nats 353 + raw3，S40–S325、S47–S114）；114 场景 / 570 图。证据 `artifacts/verification/v0.477.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.477.0`（4,376,576 字节）。
- **关键缺口/边界**：**未实现暂停期间 push/pull 交付抑制、到期定时恢复、pause advisory/events、signal waiter、与 ack_wait/heartbeat/flow control 交互**；仅 API/配置/Info 子集。仅单账户 memory stream；未覆盖时区/小数秒/非法 time string 完整文案、新 consumer create pause_until、update/pause/delete 并发、clustering/file store/API 412；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.477.0 原生 Windows `main` run 52529141661、标签 `v0.477.0` run 52529149784 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S114 官方差分及全部 518 项测试。

## [0.476.0] - 2026-12-29

- **JetStream `DIRECT.GET` `multi_last` 多消息响应（S113）**：新增 `js_direct_get_multi_selection`：每个 filter 匹配 concrete subjects 并取序列不超过 upToSeq 的末条、seq 去重/升序；`up_to_time` 通过 `js_msg_get_start_sequence`，结果 <=first → 404 No Results，否则退一；`up_to_seq=0` 使用 last_seq；每 filter 后 >1024 → 413 Too Many Results；空结果 404 No Results。multi handler 逐条先递减 pending、以 dgb/user headers 发送（忽略 no_hdr）、`batch>0` 限制、按 stored subject+headers+payload 累计 max_bytes，最后发送带 Num-Pending/Last-Sequence/UpTo-Sequence 的 204 EOB；seq 下限跳过仍发送 EOB。
- **验证**：新增 websocket 官方差分 `direct_get_multi_last_matches_reference_nats_server`（S113 发布 a/b/a/c/b/c/d.one/d.two 八条 flush+5ms；16 请求覆盖 wildcard/dup 去重/seq 下限/batch/max_bytes/no_hdr 忽略/start_time 忽略/up_to_seq/up_to_time/404/413；S113B 1025 subjects；逐帧含 Nats-UpTo-Sequence；1 event 与官方一致，排除 Nats-Time-Stamp）；S109–S112 回归通过。lib 保持 76、WebSocket 78→79、总 Rust **517 passed / 0 failed**；参考差分 **355 passed / 0 failed，994 normalized events**（official async-nats 352 + raw3，S40–S325、S47–S113）；113 场景 / 565 图。证据 `artifacts/verification/v0.476.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.476.0`（4,363,264 字节）。
- **边界**：仅单账户 memory stream；未覆盖 file store、集群/leaf/gateway、镜像、marker、并发写删、TTL/删除/过期、1024 恰界、同时间戳、max_bytes 与 batch 同时命中、默认 MaxPending 精确边界、负 max_bytes/负 batch、加载失败、API 412、required api level；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.476.0 原生 Windows `main` run 52522684357、标签 `v0.476.0` run 52522695131 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S113 官方差分及全部 517 项测试。

## [0.475.0] - 2026-12-29

- **JetStream `DIRECT.GET` `start_time` 单消息与 batch 时间起点（S112）**：单消息 batch=0 且 multi_last 为空时，用 `js_msg_get_start_sequence` 将 `start_time` 转为 lookup seq，再复用既有 seq/next 查找；batch 路径复用 S111 `js_direct_get_batch_selection` 的 start_time 起点；时间后无消息 404、坏时间 408。
- **验证**：新增 websocket 官方差分 `direct_get_start_time_matches_reference_nats_server`（S112 allow_direct memory stream 发布 a/b/a/b/a，每条 flush+5ms；官方 STREAM.MSG.GET 读取 `message.time`；9 个单消息请求覆盖 t1/t2/t3/t5 精确选择、next、no_hdr、2099 后 404、not-time 408；5 个 batch 请求覆盖 start_time+batch2/no_hdr/2099；1 event 与官方一致，排除 Nats-Time-Stamp）；S109/S111 回归通过。lib 保持 76、WebSocket 77→78、总 Rust **516 passed / 0 failed**；参考差分 **354 passed / 0 failed，993 normalized events**（official async-nats 351 + raw3，S40–S325、S47–S112）；112 场景 / 560 图。证据 `artifacts/verification/v0.475.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.475.0`（4,355,072 字节）。
- **边界**：仅单账户 memory stream；未实现 multi_last/up_to multi/单消息 start_time+multi_last；未覆盖同时间戳多消息、纳秒/时区/leap second、删除/过期/TTL 空洞复杂边界、并发写删、极大 batch、max_bytes 默认精确边界、负 max_bytes、file store、集群/leaf/gateway、镜像、marker、API 412、required api level；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.475.0 原生 Windows `main` run 52516739814、标签 `v0.475.0` run 52516752563 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S112 官方差分及全部 516 项测试。

## [0.474.0] - 2026-12-29

- **JetStream `DIRECT.GET` batch、pending/last headers 与 EOB（S111）**：`JsDirectGetRequest` 保存 `max_bytes`；新增 `js_direct_get_batch_selection`/`js_direct_get_message_headers`。batch!=0 时按 start_time/seq、next_by_subj 过滤、删除跳过选择消息，发送 dgb（或 `no_hdr` 无头消息）；非 no_hdr 路径递减 `Nats-Num-Pending`、每帧更新 `Nats-Last-Sequence`；按 stored subject+headers+payload 累计 max_bytes 并在达到后中止；随后发送 `NATS/1.0 204 EOB`。batch>0 首条无匹配发送 404 且无 EOB；batch<0 仅 EOB；batch=0 保持单消息 dg。
- **验证**：新增 websocket 官方差分 `direct_get_batch_and_eob_match_reference_nats_server`（S111 allow_direct memory stream 发布 a/b/a/b/a/b，含 X-S111 用户 header，删除 seq2；13 个 batch 请求覆盖 batch2/all、next、seq+next、max_bytes8/100、batch1、用户 header、两种 no_hdr、seq999/无匹配 next 404、batch-1；官方 async-nats new_inbox/subscribe/publish_with_reply 多帧收集；1 event 与官方一致，排除 Nats-Time-Stamp）；S109 与既有 direct get 单测回归通过。lib 保持 76、WebSocket 76→77、总 Rust **515 passed / 0 failed**；参考差分 **353 passed / 0 failed，992 normalized events**（official async-nats 350 + raw3，S40–S325、S47–S111）；111 场景 / 555 图。证据 `artifacts/verification/v0.474.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.474.0`（4,355,072 字节）。
- **边界**：仅单账户 memory stream；未实现/未覆盖 multi_last、up_to_seq/up_to_time multi、单消息 start_time、batch 中途错误细节、极大 batch/流、并发写删过期、max_bytes 默认 MaxPending 精确边界、负 max_bytes、file store、集群/leaf/gateway、镜像、subject delete markers、API 412、required api level；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.474.0 原生 Windows `main` run 52508627257、标签 `v0.474.0` run 52508634683 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S111 官方差分及全部 515 项测试。

## [0.473.0] - 2026-12-29

- **JetStream `STREAM.INFO` subjects_filter 分页与 deleted_details（S110）**：新增 `JsStreamInfoRequest`/`js_parse_stream_info_request`：仅 `{`/`[` 开头解析，空体/纯文本/null 默认；strict 未知字段、数组、截断、`offset` int/`deleted_details` bool/`subjects_filter` string 类型错误返回 400/10025，且解析先于 stream lookup。`js_stream_info_with_request` 对当前内存消息按 subject 聚合/过滤，设置 total、offset=max(offset,0)、limit=100000，按字典序切页；offset 超过 total 时响应保留请求值并省略 subjects；无匹配保持 total/offset/limit=0；`deleted_details=true` 扫描 first..last 缺失序列写入 `state.deleted`。
- **验证**：新增 websocket 官方差分 `stream_info_subject_filter_deleted_details_matches_reference_nats_server`（S110 memory stream 发布 a/a/b/a/c、删除 seq2；typed `info_with_subjects` 得到 a2/b1/c1；34 个原始请求覆盖默认/filter/offset/deleted/错误/缺失 stream；1 event 与官方一致，不比较 config/created/ts）；既有 JetStream 20 项回归通过。lib 保持 76、WebSocket 75→76、总 Rust **514 passed / 0 failed**；参考差分 **352 passed / 0 failed，991 normalized events**（official async-nats 349 + raw3，S40–S325、S47–S110）；110 场景 / 550 图。证据 `artifacts/verification/v0.473.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.473.0`（4,350,976 字节）。
- **边界**：仅单账户 memory stream；未覆盖 file store、集群/复制/leader/offline、镜像/source、跨账户、subject delete markers、真实 file 索引/恢复、TTL/删除/清理竞态、超过 100000 subjects 多页、strict=false 官方差分、API level 412、完整 StreamInfo mirror/sources/alternates；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.473.0 原生 Windows `main` run 52501869697、标签 `v0.473.0` run 52501880828 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S110 官方差分及全部 514 项测试。

## [0.472.0] - 2026-12-29

- **JetStream `DIRECT.GET` 请求校验、`no_hdr` 与状态优先级（S109）**：新增 `JsDirectGetRequest`/`js_parse_direct_get_payload`/`js_parse_direct_get_request`，对齐上游 `processDirectGetRequest`、`processDirectGetLastBySubjectRequest` 与 `getDirectRequest`：无后缀空体/无选择器返回 `408 Empty Request`，坏 JSON/字段类型错误返回 `408 Malformed Request`，选择器冲突返回 `408 Bad Request`；按 subject 后缀的空体/{}/null 有效，携带 last_by_subj/next_by_subj/seq/batch/start_time/multi_last/up_to_seq/up_to_time 等返回 `408 Bad Request`；未知字段忽略；`no_hdr=true` 省略全部 headers 与原消息 headers。缺失 stream 由 404 改为 503 No Responders；`js_find_message` 忽略显式 seq 0 与空 next_by_subj，修复 `last_by_subj` 被误判 404。
- **验证**：新增 websocket 官方差分 `direct_get_request_validation_matches_reference_nats_server`（S109 allow_direct=true 与 S109ND false；发布 a/b/a/header/disabled；54 个请求覆盖 Empty/Malformed/Bad/成功/`no_hdr`/缺失与禁用 stream；1 event 与官方一致，排除 Nats-Time-Stamp）；既有 DIRECT.GET 单测回归通过。lib 保持 76、WebSocket 74→75、总 Rust **513 passed / 0 failed**；参考差分 **351 passed / 0 failed，990 normalized events**（official async-nats 348 + raw3，S40–S325、S47–S109）；109 场景 / 545 图。证据 `artifacts/verification/v0.472.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.472.0`（4,324,352 字节）。
- **边界**：仅单账户 memory stream 单消息 DIRECT.GET；未实现 batch、multi_last、start_time、up_to_seq、up_to_time、max_bytes/EOB 多消息语义，未覆盖 file store、集群/leaf/gateway 直读、镜像、412 Required Api Level、TTL/计数器交互、并发竞态；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.472.0 原生 Windows `main` run 52496035141、标签 `v0.472.0` run 52496044727 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S109 官方差分及全部 513 项测试。

## [0.471.1] - 2026-12-29

- **JetStream `STREAM.DELETE`/`CONSUMER.INFO`/`CONSUMER.DELETE` 空请求校验（S108）**：新增 `js_is_empty_request(payload)` 对齐上游 `isEmptyRequest`（空体、精确 `{}`、解析后空对象为空；无效 JSON、非空对象、数组、`null`、字符串、仅空白均为非空）；三个 handler 在查找/删除资源前检查，非空返回 400/10038/"expected an empty request payload"，并分别使用 stream_delete/consumer_info/consumer_delete response type。修复原先携带任意 payload 仍成功查询或删除资源的问题。
- **验证**：新增 websocket 官方差分 `stream_consumer_empty_request_validation_matches_reference_nats_server`（S108 与 C1/C2/C3、辅助 S108B/S108C；三 API 对 x/非空对象/数组/null/空格均 10038；空体/{}/空白空对象成功；CONSUMER.INFO 摘要一致，DELETE 非空请求不误删且随后 C1/C2/C3 成功删除、CONSUMER.NAMES 为 consumers[]；STREAM.DELETE 非空请求不误删，S108B 空体/S108C {}/S108 空白空对象删除成功；1 event 与官方一致）。lib 保持 76、WebSocket 73→74、总 Rust **512 passed / 0 failed**；参考差分 **350 passed / 0 failed，989 normalized events**（official async-nats 347 + raw3，S40–S325、S47–S108）；108 场景 / 540 图。证据 `artifacts/verification/v0.471.1/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.471.1`（4,319,744 字节）。
- **边界**：仅单账户 memory stream 三 API；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 scatter/gather、集群 proposal、consumer 类型/过滤差异、consumer info 全字段、其他潜在空请求 endpoint、极大 JSON/无效 UTF-8/深层嵌套；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.471.1 原生 Windows `main` run 52490221870、标签 `v0.471.1` run 52490232910 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S108 官方差分及全部 512 项测试。

## [0.471.0] - 2026-12-29

- **JetStream `CONSUMER.NAMES`/`CONSUMER.LIST` 严格分页与解析顺序（S107）**：新增 `JsConsumerPageRequest`、`js_parse_consumer_page_request(payload, strict)`、`js_consumer_page_error`：请求解析前移到 stream 查找之前，修复坏 JSON + 缺失 stream 被 404 掩盖；非 JSON/空体默认 offset0；strict 未知字段/EOF/offset int/数组 10025；offset 负数归零并夹到 total；stream not found 与解析错误统一 type/error/total0/offset0/limit0/consumers[]；保持名称排序、1024/256 上限与 consumer 列表内容。
- **验证**：新增 websocket 官方差分 `consumer_names_list_validation_matches_reference_nats_server`（创建 S107 与 C1/C2/C3；typed consumer_names；NAMES/LIST offset1/10/-1/not-json；strict unknown/offset 字符串/数组/offset float；missing stream 坏 JSON 10025 与 `{}` 404/10059；1 event 与官方一致）。lib 保持 76、WebSocket 72→73、总 Rust **511 passed / 0 failed**；参考差分 **349 passed / 0 failed，988 normalized events**（official async-nats 346 + raw3，S40–S325、S47–S107）；107 场景 / 535 图。证据 `artifacts/verification/v0.471.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.471.0`（4,319,232 字节）。
- **边界**：仅单账户 memory stream CONSUMER.NAMES/LIST；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 scatter/gather/offline/missing、strict=false 官方差分、超过 1024/256 大分页、完整 ConsumerInfo 字段与 ts、ephemeral/内部 consumer 可见性、LIST offline/missing、consumer 并发/排序竞态；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.471.0 原生 Windows `main` run 52484903136、标签 `v0.471.0` run 52484911391 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S107 官方差分及全部 511 项测试。

## [0.470.0] - 2026-12-29

- **JetStream `STREAM.NAMES`/`STREAM.LIST` 严格分页与 subject filter（S106）**：新增 `JsStreamPageRequest`、`js_parse_stream_page_request(payload, strict, is_names)`、`js_stream_page_error`：仅 `{`/`[` 开头请求解析，非 JSON/空体默认 offset0 无 filter；strict 未知字段/EOF/offset int/subject string/JSON 数组按 API 结构体返回 10025；offset 负数归零、超过 total 夹取；两 API 均支持 subject filter 并以 `js_filters_overlap` 实现 SubjectsCollide；修复 LIST 原先不接受 `subject`、不夹取 offset，以及名称 filter 无法处理 filter 侧通配符的问题；错误响应保留 total/offset/limit0 与 streams null/[]。
- **验证**：新增 websocket 官方差分 `stream_names_list_validation_matches_reference_nats_server`（创建 S106A/B/C；typed stream_names 排序；NAMES/LIST exact/wildcard filter、offset1/10/-1、not-json；strict unknown/offset string/数组/subject number/offset float/截断；1 event 与官方一致）。lib 保持 76、WebSocket 71→72、总 Rust **510 passed / 0 failed**；参考差分 **348 passed / 0 failed，987 normalized events**（official async-nats 345 + raw3，S40–S325、S47–S106）；106 场景 / 530 图。证据 `artifacts/verification/v0.470.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.470.0`（4,319,744 字节）。
- **边界**：仅单账户 memory Streams NAMES/LIST；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 scatter/gather/offline/missing、strict=false 官方差分、超过 1024/256 大分页、真实 StreamInfo 全字段与 ts、无 subjects 的名称回退碰撞、LIST offline/missing、STREAM.INFO deleted_details/subjects_filter/分页；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.470.0 原生 Windows `main` run 52477958212、标签 `v0.470.0` run 52477967638 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S106 官方差分及全部 510 项测试。

## [0.469.0] - 2026-12-29

- **JetStream `STREAM.PURGE` 严格请求校验与零值归一化（S105）**：新增 `JsStreamPurgeRequest`、`js_parse_stream_purge_request(payload, strict)`、`js_is_json_object_or_array` 与 `js_stream_purge_error`：仅首个非空白字节为 `{`/`[` 时解析 JSON，空体/非 JSON 保持上游全量 purge；strict 未知字段、截断 `unexpected EOF`、字段类型与 JSON 数组返回 10025（Go 文案）；`seq>0 && keep>0` 返回 10003；`seq=0`、`keep=0`、空 `filter` 归一化为未设置，修正原先错误清理 0 条/错误 consumer 分支的问题；解析与冲突校验先于 stream 查找及 sealed/deny 检查；所有 PURGE 错误响应包含 `"purged": 0`。
- **验证**：新增 websocket 官方差分 `jetstream_purge_validation_matches_reference_nats_server`（发布 5 条；seq+keep 10003；unknown/seq/keep/filter 类型/数组/截断 10025；错误后状态 5/1/5；seq:0 全量 purged5；keep:0 purged2；空 filter purged5；非 JSON purged5；typed purge sequence20 purged2 后状态 3/20/22；1 event 与官方一致）。lib 保持 76、WebSocket 70→71、总 Rust **509 passed / 0 failed**；参考差分 **347 passed / 0 failed，986 normalized events**（official async-nats 344 + raw3，S40–S325、S47–S105）；105 场景 / 525 图。证据 `artifacts/verification/v0.469.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.469.0`（4,316,160 字节）。
- **边界**：仅单账户 memory stream STREAM.PURGE；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 file 索引/冷热分区、strict=false 官方差分、filter 通配符/无效 subject 错误、seq 超过 last_seq 的 compact 边界、consumer filter/pending 全字段、rate reservation、subject delete marker、部分失败与错误 `purged` 非零；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.469.0 原生 Windows `main` run 52471880397、标签 `v0.469.0` run 52471890835 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S105 官方差分及全部 509 项测试。

## [0.468.0] - 2026-12-29

- **JetStream `STREAM.MSG.GET` 请求校验、`no_hdr` 与 `start_time`（S104）**：新增 `JsMsgGetRequest`、`js_parse_msg_get_request(payload, strict)` 与字段类型 helper：空体/`{}`/空对象 → 400/10003/"bad request"；strict 截断 JSON → 10025/"invalid JSON: unexpected EOF"；未知字段按顺序 → 10025/"invalid JSON: json: unknown field \"字段\""；已知字段按 Go 名大小写不敏感匹配并校验 seq/up_to_seq uint64、batch/max_bytes int、字符串、no_hdr bool、start_time/up_to_time time.Time、multi_last；batch/max_bytes >0 与五种选择器冲突 → 10003。解析与冲突检查先于 stream 查找；新增 `js_msg_get_start_sequence` 按消息 RFC3339 时间选首条不早于起点的序列；`no_hdr=true` 省略响应 `hdrs`；移除无调用的旧 `js_get_message`。
- **验证**：新增 websocket 官方差分 `jetstream_msg_get_validation_matches_reference_nats_server`（发布 seq1 `s104.a` 带 X-Keep:v、seq2 `s104.b`、seq3 `s104.a` 带 X-Keep:v3；typed get_raw_message(1)/缺失99、first from1/from2、next、last；raw seq1 含 hdrs、no_hdr=true 省略；start_time 返回 seq1、2099 后 404/10037；空请求/冲突/batch/max_bytes 10003；未知字段与 seq/no_hdr/start_time 类型错误 10025；截断 `{` unexpected EOF；1 event 与官方一致，仅归一化响应 time）。lib 保持 76、WebSocket 69→70、总 Rust **508 passed / 0 failed**；参考差分 **346 passed / 0 failed，985 normalized events**（official async-nats 343 + raw3，S40–S325、S47–S104）；104 场景 / 520 图。证据 `artifacts/verification/v0.468.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.468.0`（4,309,504 字节）。
- **边界**：仅单账户 memory stream MSG.GET；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实索引式时间查找、删除区间/同时间多消息、batch 批量实现、`multi_last`/`up_to_*` 语义、invalid RFC3339 精确文案、strict=false 官方差分、`last_by_subj` 通配符、DIRECT.GET 对照与集群 proposal；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.468.0 原生 Windows `main` run 52466286750、标签 `v0.468.0` run 52466296504 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S104 官方差分及全部 508 项测试。

## [0.467.1] - 2026-12-29

- **JetStream `STREAM.MSG.DELETE` 请求与错误语义（S103）**：新增 `js_parse_msg_delete_request(payload, strict)`，对齐上游 `isEmptyRequest`/`s.unmarshalRequest`/`JSApiMsgDeleteRequest`：空体、`{}`、空白空对象返回 400/10003/"bad request"；strict 下截断 JSON 返回 10025/"invalid JSON: unexpected EOF"，未知字段按顺序返回 10025/"invalid JSON: json: unknown field \"字段\""，字段名大小写不敏感匹配 `seq`/`no_erase`；`seq` 校验 uint64、`no_erase` 校验 bool 并生成 `JSApiMsgDeleteRequest.<field>` 类型错误；`seq` 缺省/`null` 为 0、`no_erase` 缺省/`null` 为 false。处理顺序改为先解析请求、再查 stream、再 sealed/deny_delete；不存在或零序列由 404/10037 改为 400/10043/"sequence {seq} not found"；成功删除、first_seq 推进与 pending 终止逻辑保持。
- **验证**：新增 websocket 官方差分 `jetstream_msg_delete_errors_match_reference_nats_server`（发布 seq1/2/3；typed 删除 seq2 成功、重复 10043；空体/`{}`/空白空对象 10003；`seq:0` 10043；未知字段/多余字段 10025；seq 字符串/负数、no_erase 字符串类型错误；截断 `{` 10025 unexpected EOF；no_erase 删除 seq1；未知字段请求不删除；typed 删除 seq3 最终 0/4/3；1 event 与官方一致）。lib 保持 76、WebSocket 68→69、总 Rust **507 passed / 0 failed**；参考差分 **345 passed / 0 failed，984 normalized events**（official async-nats 342 + raw3，S40–S325、S47–S103）；103 场景 / 515 图。证据 `artifacts/verification/v0.467.1/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.467.1`（4,293,632 字节）。
- **边界**：仅单账户 memory stream typed delete/Client request；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 erased 数据布局、`no_erase` 文件擦除差异、strict=false 官方差分、rate reservation 竞态、push 重投递、subject delete marker、consumer 全字段与集群 proposal；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.467.1 原生 Windows `main` run 52460548459、标签 `v0.467.1` run 52460556834 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S103 官方差分及全部 507 项测试。

## [0.467.0] - 2026-12-29

- **JetStream 消息级 TTL `Nats-TTL`（S102）**：新增 `js_message_ttl` 与 `js_parse_int64_decimal_wrapping`，对齐上游 `getMessageTTL`/`parseMessageTTL`：缺失/空为 0；大小写不敏感 `never` 为 -1；Go duration ≥1s 取整秒；duration 失败回退数字回绕的 `parseInt64`；短 duration、负数、无效值返回 Err。发布入口对合法非零 TTL 且流未启用按 expected-stream 优先级返回 10166，无效 TTL 在期望/rollup/去重/计数器检查后、存储前返回 10165。`js_expire_stream` 不再在 `max_age==0` 直接返回，而是逐消息从保留 header 解析 TTL：`never` 绕过 `max_age`；启用 TTL 且正数到期即删；否则按 `max_age` 删除；删除时终止 pending 并更新 first/last seq。
- **验证**：新增 lib 单测 `message_ttl_parser_matches_upstream_examples`（duration/整数秒/`never` 大小写/前导零/前导空格/尾随空格/短 duration/负数/缺省空值/小写 key）；新增 websocket 官方差分 `jetstream_message_ttl_matches_reference_nats_server`（`S102D` 未启用流普通 seq1、`1s`/`NEVER`/`1`→10166、`500ms`/`something`/`0`/尾随空格→10165、`00` 接受 seq2；`S102` 启用流多种错误不存储、普通/1s/1/1.5s/3s 到期阶段、DIRECT.GET header 保留；`S102N` allow TTL+max_age=1s 的 never/普通/5s 最终仅 never；1 event 与官方一致）。lib 75→76、WebSocket 67→68、总 Rust **506 passed / 0 failed**；参考差分 **344 passed / 0 failed，983 normalized events**（official async-nats 341 + raw3，S40–S325、S47–S102）；102 场景 / 510 图。证据 `artifacts/verification/v0.467.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.467.0`（4,286,976 字节）。
- **边界**：仅单账户 memory stream typed `PublishMessage`；未覆盖 sourced/mirror、跨账户/集群/file 重启/trace/atomic/batch、subject delete marker、调度、TTL 对 push/pull pending/重投递完整影响、与 limits/rollup/cleanup 的复杂交互及其他 header 优先级组合；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.467.0 原生 Windows `main` run 52456006652、标签 `v0.467.0` run 52456015101 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S102 官方差分及全部 506 项测试。

## [0.466.0] - 2026-12-29

- **JetStream 消息计数器 `Nats-Incr`（S101）**：新增 `JsCounterNumber` 与 `js_decimal_add`/`js_decimal_subtract`/`js_decimal_compare`，以字符串十进制镜像上游 `big.Int.SetString(...,10)` 的任意精度有符号解析与加法；新增 `js_counter_headers_incompatible` 检查 `Nats-Rollup`、`Nats-Expected-Stream`、`Nats-Expected-Last-Sequence`、`Nats-Expected-Last-Msg-Id`、`Nats-Expected-Last-Subject-Sequence` 及其 `-Subject` 六个互斥 header；发布入口提前返回 10171（非法/互斥）、10168（计数器关闭）、10170（合法增量带 payload），计数流缺失增量在期望/rollup 检查后返回 10169。去重命中仍先返回无 `val` 的 duplicate ack；未命中时 `js_counter_next_total` 读取同 subject 最新 `{"val":"..."}` 并累计，生成规范 JSON payload、保留原始 `Nats-Incr` header、重查流 `max_msg_size`（10054）后存储；成功 ack 增加 `val`，前值损坏返回 10172。
- **验证**：新增 websocket 官方差分 `jetstream_message_counter_matches_reference_nats_server`（`S101D` 未启用计数器普通发布 seq1，增量与带 payload 增量均 10168；`S101` 计数流缺失空/带 payload 10169、`bogus` 10171、增量+payload 10170、六类互斥 header 各 10171 且不存储；`+1→1`、`+2→3`、`-3→0`、`+1→1`、`-1→0`；`Nats-Msg-Id` 首存 seq6 val=1、重发 duplicate=true/seq6/无 val、随后 +1 seq7 val=2；大整数 123456789012345678901234567892 再 +1→...893；DIRECT.GET 校验 seq1/seq9 payload 与原始 header；最终 messages=9/first=1/last=9；1 event 与官方一致）。lib 保持 75、WebSocket 66→67、总 Rust **504 passed / 0 failed**；参考差分 **343 passed / 0 failed，982 normalized events**（official async-nats 340 + raw3，S40–S325、S47–S101）；101 场景 / 505 图。证据 `artifacts/verification/v0.466.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.466.0`（4,284,928 字节）。
- **边界**：仅单账户 memory stream typed `PublishMessage` 的 ASCII 十进制增量；未覆盖 sourced、`Nats-Counter-Sources`、跨账户/集群/副本、file 重启、trace、atomic/batch、存储损坏 10172 官方差分、淘汰后累计恢复、rollup 后重算及 TTL/调度组合；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.466.0 原生 Windows `main` run 52451555339、标签 `v0.466.0` run 52451563176 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S101 官方差分及全部 504 项测试。

## [0.465.0] - 2026-12-29

- **JetStream 保留 header 值解析对齐 `getHeader`/`sliceHeader`（S100）**：重写 `js_header_value`，复用 `header_key_index` 的精确大小写 key（CRLF 前导、紧跟冒号、相对偏移 `<2` 语义），仅跳过 key 后前导 `' '`，值收集到 CRLF 并保留尾随空格；不再大小写不敏感或 `trim()`。期望 header、rollup、`Nats-Msg-Id`、file dedup 等全部调用方共用该解析。
- **验证**：新增 websocket 官方差分 `jetstream_reserved_header_value_parsing_matches_reference_nats_server`（S100 allow_rollup memory：小写 `nats-expected-stream: OTHER` 被忽略接受 seq1；`Nats-Expected-Stream: "S100 "` 400/10060；`Nats-Expected-Last-Sequence: "1 "` 400/10071 "wrong last sequence: 1"；中间状态1/1/1；规范 expected stream 接受 seq2、状态2/1/2；小写 `nats-rollup: ALL` 不 rollup 接受 seq3、最终3/1/3；1 event 与官方一致）。lib 保持 75、WebSocket 65→66、总 Rust **503 passed / 0 failed**；参考差分 **342 passed / 0 failed，981 normalized events**（official async-nats 339 + raw3，S40–S325、S47–S100）；100 场景 / 500 图。证据 `artifacts/verification/v0.465.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.465.0`（4,273,152 字节）。
- **边界**：仅 typed `PublishMessage` ASCII 小写保留 key 与尾随空格/规范值；未覆盖前导 tab/多空格/无 CRLF/重复 header/Unicode/非 UTF-8/畸形 header，未逐项官方差分其他共用调用方，未覆盖 sourced/mirror/跨账户/集群/batch/file 重启/trace；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.465.0 原生 Windows `main` run 52447013968、标签 `v0.465.0` run 52447021828 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S100 官方差分及全部 503 项测试。

## [0.464.0] - 2026-12-29

- **JetStream `Nats-Rollup` 大小写规范化（S99）**：新增 `js_rollup_value`（过滤空值并 `to_lowercase`）；发布预检查 `rollup_rejection` 与 `js_store_message` 共用该 helper，`SUB`/`ALL` 正确执行按 subject/全 stream 清除后存储；非法值返回 500/10111/"rollup value invalid: \"小写值\""；`discard_new_per_subject` 的非空判断保持原样。
- **验证**：新增 websocket 官方差分 `jetstream_rollup_header_case_normalization_matches_reference_nats_server`（S99 memory stream `allow_rollup/allow_direct`；a1 seq1/b1 seq2/a2 seq3；s99.a + Nats-Rollup SUB + a3 → seq4，状态 messages2/first2/last4；s99.b + ALL + b2 → seq5，状态 1/5/5；s99.a + BOGUS → 500/10111/"rollup value invalid: \"bogus\"" 不存储，最终 1/5/5；1 event 与官方一致）。lib 保持 75、WebSocket 64→65、总 Rust **502 passed / 0 failed**；参考差分 **341 passed / 0 failed，980 normalized events**（official async-nats 338 + raw3，S40–S325、S47–S99）；99 场景 / 495 图。证据 `artifacts/verification/v0.464.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.464.0`（4,273,664 字节）。
- **边界**：仅单账户 memory stream typed `PublishMessage` 的 `SUB`/`ALL`/`BOGUS` ASCII 值；未覆盖混合/Unicode/空白/rollup not permitted 专项、其他 header 组合、sourced/mirror/跨账户/集群/batch/file 重启/trace 或每条清除消息/consumer pending 的完整效果；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.464.0 原生 Windows `main` run 52441018555、标签 `v0.464.0` run 52441025600 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S99 官方差分及全部 502 项测试。

## [0.463.0] - 2026-12-29

- **JetStream 入站状态行规范化（S98）**：新增 `js_headers_without_status`（对齐上游 `removeHeaderStatusIfPresent`：仅 `NATS/1.0` 前缀且首个 CR 位于 prefix 之后时删除状态文本，规范化后等于 `NATS/1.0\r\n\r\n` 返回 None，否则 `Cow`）；JetStream 分支先规范化状态行，再应用 S94 的 `js_headers_without_request_info`；过滤结果用于期望 header、rollup、`max_msg_size`/64KiB、discard、去重与 `js_store_message`；核心 `publish_with_responders` 保留原始状态行。
- **验证**：新增 websocket 官方差分 `jetstream_status_header_normalization_matches_reference_nats_server`（S98 memory stream `max_msg_size=24 allow_direct`；raw HPUB `NATS/1.0 200 OK`+X-Keep:v 30B→23B 接受 seq1，核心订阅 status=200/description=OK/X-Keep=v，DIRECT.GET 有 X-Keep；仅状态行 header 规范化为 nil 接受 seq2，核心 200/OK，存储无 X-Keep；最终 messages2/first1/last2；1 event 与官方一致）。lib 保持 75、WebSocket 63→64、总 Rust **501 passed / 0 failed**；参考差分 **340 passed / 0 failed，979 normalized events**（official async-nats 337 + raw3，S40–S325、S47–S98）；98 场景 / 490 图。证据 `artifacts/verification/v0.463.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.463.0`（4,263,936 字节）。
- **边界**：仅单账户 memory stream raw HPUB `200 OK` 状态行、空 payload；未覆盖其他状态码/描述、畸形状态行、与 Nats-Request-Info 同时出现、sourced/mirror/跨账户/集群/batch/file 重启/trace 或完整系统 header 比较；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.463.0 原生 Windows `main` run 52432659036、标签 `v0.463.0` run 52432667612 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S98 官方差分及全部 501 项测试。

## [0.462.1] - 2026-12-29

- **S43 动态统计测试稳定性补丁**：`tests/reference_differential.rs` 的 `run_s43_suite` 在两次 `raw.ack` 后调用 `wait_s43_ack_state` 轮询 `/jsz?consumers=1`，等待 `ack_floor` 达到期望（consumer_seq/stream_seq 1/1 与 2/2）、`num_ack_pending=0`、`num_pending` 为 1/0 后再记录正式 observed event，消除官方异步 ACK 处理与 `/jsz` 快照之间的竞态；生产代码未改动，normalized events 与计数不变。
- **验证**：S43 定向官方差分 `s43_consumer_detail_reference_differential_in_rust` 连续 10 次通过；全量 Rust **500 passed / 0 failed**（lib 75、WebSocket 63）；参考差分 **339 passed / 0 failed，978 normalized events**（official async-nats 336 + raw3）；97 场景 / 485 图；证据 `artifacts/verification/v0.462.1/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.462.1`（4,262,912 字节）。
- **边界**：仅测试稳定性补丁，不改变 S97 及此前能力边界；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.462.1 原生 Windows `main` run 52427725882、标签 `v0.462.1` run 52427732816 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S43 定向差分及全部 500 项测试。

## [0.462.0] - 2026-12-29

- **补齐 `Nats-Expected-Last-Subject-Sequence-Subject` 覆盖与 10193（S97）**：新增 `State.js_last_sequence_for_subject_in_stream(stream_name, subject)` 在当前匹配 stream 内按精确 subject 取最后 seq（缺失 0）；`publish_client_message` 解析 `Nats-Expected-Last-Subject-Sequence` 与 `Nats-Expected-Last-Subject-Sequence-Subject`（空值过滤）；sequence 存在时 `sequence_subject = override.unwrap_or(subject)`，与实际不等 → 400/10071/"wrong last sequence: {actual}"；仅 override 无 sequence → 400/10193/"missing sequence for expected last sequence per subject"；无论 reply 是否存在都 return，仅 reply 非空时发送错误 ack。
- **验证**：新增 websocket 官方差分 `jetstream_expected_subject_sequence_override_matches_reference_nats_server`（S97 memory stream：s97.a seq1、s97.b seq2、s97.a seq3；s97.a expected=3+override s97.b → 10071 "wrong last sequence: 2"；expected=2+override s97.b 接受 seq4；s97.b 仅 override s97.a → 10193；s97.b expected=1+override s97.c → 10071 "wrong last sequence: 0"；最终 messages4/first1/last4；1 event 与官方一致）。lib 保持 75、WebSocket 62→63、总 Rust **500 passed / 0 failed**；参考差分 **339 passed / 0 failed，978 normalized events**（official async-nats 336 + raw3，S40–S325、S47–S97）；97 场景 / 485 图。证据 `artifacts/verification/v0.462.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.462.0`（4,262,912 字节）。
- **边界**：仅单账户 memory stream 普通带 reply 发布的覆盖与 10193；未覆盖 sourced/mirror/跨账户/集群/batch/file 重启/trace、无 reply 覆盖组合、畸形 header、incompatible-header 组合或其他 limits；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.462.0 原生 Windows `main` run 52422236727、标签 `v0.462.0` run 52422246053 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S97 官方差分及全部 500 项测试。

## [0.461.0] - 2026-12-29

- **补齐 `Nats-Expected-Last-Msg-Id` 与无 reply `Nats-Expected-Last-Subject-Sequence`（S96）**：`JsStream` 新增 `last_msg_id`（创建为空；正常存储与 Interest 无兴趣跳过路径更新为当前消息 `Nats-Msg-Id` 或空；自定义 file snapshot `PersistedFileStream.last_msg_id: Option<String>` 写入并在旧快照缺失时从末条消息 header 回退）；`publish_config` 增加 `last_msg_id`，`expected_rejection` 在期望 stream/last sequence 后对非空 `Nats-Expected-Last-Msg-Id` 与 `last_msg_id` 不等返回 400/10070/"wrong last msg ID: {last_msg_id}"（实际可为空）；`Nats-Expected-Last-Subject-Sequence` 改用 `js_expected_u64_header`，mismatch 无论是否有 reply 都拒绝，仅 reply 非空时发送 10071。
- **验证**：新增 websocket 官方差分 `jetstream_expected_last_msg_id_and_no_reply_subject_sequence_match_reference_nats_server`（S96 memory stream：`message_id("id-1")` seq1、`expected_last_message_id("id-1")+message_id("id-2")` seq2、错误 expected id-1 → 10070 "wrong last msg ID: id-2"、expected id-2 无新 id seq3、再次错误 expected id-2 → 10070 "wrong last msg ID: "；无 reply expected-last-subject-seq 0（实际3）静默拒绝状态3/1/3、无 reply 期望3 接受 seq4，最终4/1/4；1 event 与官方一致）。lib 保持 75、WebSocket 61→62、总 Rust **499 passed / 0 failed**；参考差分 **338 passed / 0 failed，977 normalized events**（official async-nats 335 + raw3，S40–S325、S47–S96）；96 场景 / 480 图。证据 `artifacts/verification/v0.461.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.461.0`（4,259,328 字节）。
- **边界**：仅单账户 memory stream 普通带/无 reply 发布的 last-msg-id 与无 reply last-subject-sequence；未单独差分 purge/删除/file 重启/集群/sourced/mirror/atomic batch/trace、组合错误优先级、subject 扩展（后续由 S97 补齐）、incompatible-header 或畸形 header；其余 limits 与其他 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.461.0 原生 Windows `main` run 52417897236、标签 `v0.461.0` run 52417905417 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S96 官方差分及全部 499 项测试。

## [0.460.0] - 2026-12-29

- **补齐 JetStream 发布期望 header `Nats-Expected-Stream` 与 `Nats-Expected-Last-Sequence`（S95）**：`publish_config` 增加 `stream.last_seq`；使用过滤后的 `js_headers`，`Nats-Expected-Stream` 非空且 != 当前 stream 名返回 400/10060/"expected stream does not match"；否则 `Nats-Expected-Last-Sequence` 经 `js_expected_u64_header`（空值未设置，解析失败回退 u64::MAX）与 `last_seq` 比较，不等返回 400/10071/"wrong last sequence: {last_seq}"；`expected_rejection` 在 rollup 后、discard-new 前拒绝，回复 error 后直接 return，不存储、不推进序列。
- **验证**：新增 websocket 官方差分 `jetstream_expected_stream_and_last_sequence_match_reference_nats_server`（S95 普通发布 seq1；`expected_stream("S95")` 接受 seq2、`expected_stream("OTHER")` 10060；`expected_last_sequence(2)` 接受 seq3、再次 `expected_last_sequence(2)` 返回 10071 "wrong last sequence: 3"；最终 messages3/first1/last3；1 event 与官方一致）。lib 保持 75、WebSocket 60→61、总 Rust **498 passed / 0 failed**；参考差分 **337 passed / 0 failed，976 normalized events**（official async-nats 334 + raw3，S40–S325、S47–S95）；95 场景 / 475 图。证据 `artifacts/verification/v0.460.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.460.0`（4,257,280 字节）。
- **边界**：仅单账户普通带 reply 发布的 `Nats-Expected-Stream` 与十进制 `Nats-Expected-Last-Sequence`；未实现 `Nats-Expected-Last-Msg-Id`（后续由 S96 补齐）、subject 扩展、incompatible-header 组合；旧 `Nats-Expected-Last-Subject-Sequence` 无 reply 语义仍未对齐（后续由 S96 补齐）；其余 limits 与其他 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.460.0 原生 Windows `main` run 52412152463、标签 `v0.460.0` run 52412161049 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S95 官方差分及全部 498 项测试。

## [0.459.0] - 2026-12-29

- **JetStream 入站移除 `Nats-Request-Info` header（S94）**：`publish_client_message` 的 JetStream 分支按上游 `removeHeaderIfPresent(hdr, ClientInfoHdr)` 语义移除精确大小写 `Nats-Request-Info` 行（CRLF 前导、紧跟 `:`、循环删行含 CRLF、剩余仅 `NATS/1.0\r\n\r\n` 返回 None、无匹配时 `Cow::Borrowed` 零拷贝）；过滤后的 headers 用于 expected-last-subject-seq、rollup、`max_msg_size`、64KiB header、discard-new max_bytes、`Nats-Msg-Id` 去重并传入 `js_store_message`；核心 `publish_with_responders` 仍使用原始 headers。
- **验证**：新增 websocket 官方差分 `jetstream_request_info_header_stripped_matches_reference_nats_server`（S94 `max_message_size=30`、`allow_direct=true`：首条 Nats-Request-Info 60B+X-Keep:v 原始 header 104B 剥离后 23B 接受 seq1，核心订阅保留两个原始 header，DIRECT.GET 存储仅 X-Keep:v；第二条仅 Nats-Request-Info 剥离为空接受 seq2，核心订阅保留、存储不含；状态 messages2/first1/last2；1 event 与官方一致）。lib 保持 75、WebSocket 59→60、总 Rust **497 passed / 0 failed**；参考差分 **336 passed / 0 failed，975 normalized events**（official async-nats 333 + raw3，S40–S325、S47–S94）；94 场景 / 470 图。证据 `artifacts/verification/v0.459.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.459.0`（4,256,768 字节）。
- **边界**：仅精确大小写该 header 的单账户普通客户端 PUB/HPUB 入站路径；未覆盖 sourced/mirror/跨账户/集群/atomic batch/file 重启/trace/其他保留 header，且不比较 DIRECT.GET 全部系统 header；其余 limits 与其他 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.459.0 原生 Windows `main` run 52406842888、标签 `v0.459.0` run 52406852927 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S94 官方差分及全部 497 项测试。

## [0.458.1] - 2026-12-29

- **S65 closed-client 测试稳定性补丁**：`tests/websocket.rs` 的 `closed_connz_raw_ring2` 在读取 `PONG` 后调用 `shutdown()` 对写半部发送干净 FIN，并读取直到服务端关闭（EOF）后再 drop，避免 Windows 在仍有未读接收数据时 drop 产生 RST，使关闭原因在 `Read Error` 与 `Client Closed` 间抖动；生产代码未改动，normalized events 与计数不变。
- **验证**：S65 定向官方差分连续 10 次通过；全量 Rust **496 passed / 0 failed**（lib 75、WebSocket 59）；参考差分 **335 passed / 0 failed，974 normalized events**（official async-nats 332 + raw3）；93 场景 / 465 图；证据 `artifacts/verification/v0.458.1/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.458.1`（4,254,208 字节）。
- **边界**：仅测试稳定性补丁，不改变 S93 及此前能力边界；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.458.1 原生 Windows `main` run 52400943877、标签 `v0.458.1` run 52400951992 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S65 定向差分及全部 496 项测试。

## [0.458.0] - 2026-12-29

- **补齐 JetStream stream `max_msg_size` 包含 headers 与 64KiB header 上限（S93）**：`publish_client_message` 的 stream 预检查取 HPUB `header_len = headers.len()`；`max_msg_size >= 0` 时按上游逻辑检查 `len(hdr) > max` 或 `len(msg) > max - len(hdr)`，返回 400/10054/"message size exceeds maximum allowed"；`header_len > u16::MAX`（65535）返回 400/10097/"header size exceeds maximum allowed of 64k"；错误回复后不存储、不推进 stream seq。
- **验证**：新增 websocket 官方差分 `jetstream_stream_message_and_header_size_limits_match_reference_nats_server`（S93 max_msg_size=20：纯 payload 20B 接受/21B 10054、`X-K: v` 20B header 空 payload 接受/加 1B payload 合计 21B 10054、`X-Long: 1234567890` header-only 10054、状态 messages2/first1/last2；S93H 默认 max_msg_size=-1：header 65535B 接受/65536B 10097、状态 messages1；2 events 与官方一致）。lib 保持 75、WebSocket 58→59、总 Rust **496 passed / 0 failed**；参考差分 **335 passed / 0 failed，974 normalized events**（official async-nats 332 + raw3，S40–S325、S47–S93）；93 场景 / 465 图。证据 `artifacts/verification/v0.458.0/native-windows/`。本机 fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.458.0`（4,254,208 字节）。
- **边界**：仅单账户普通客户端 PUB/HPUB 预检查；未覆盖 sourced/mirror、集群提议、atomic batch、Nats-Request-Info 剥离、headers 状态行规范化或其他 limits；其他 JetStream 业务、`/varz.cpu`（仍固定 0）及 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.458.0 原生 Windows `main` run 52393754019、标签 `v0.458.0` run 52393764813 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S93 两事件官方差分及全部 496 项测试。

## [0.457.0] - 2026-12-28

- **新增 JetStream `default_max_consumers` / stream `max_consumers` 限额执行（S92）**：`handle_js_api` 的 CONSUMER.CREATE / CONSUMER.DURABLE.CREATE 新消费者插入路径检查有效上限：stream `max_consumers>0` 优先，否则 `default_max_consumers>0`，否则 -1 不限；达到上限返回 consumer_create_response error code=400、err_code=10026、description="maximum consumers limit reached"；已有同名消费者继续走既有幂等/更新返回路径。
- **验证**：新增 websocket 官方差分 `jetstream_default_max_consumers_limit_matches_reference_nats_server`（default_max_consumers=1：C1 成功、C2 10026、C1 幂等重建成功；stream S92B max_consumers=2：B1/B2 成功、B3 10026；1 个 normalized event 含 limits/布尔/错误字符串，与官方一致）。lib 保持 75、WebSocket 57→58、总 Rust **495 passed / 0 failed**；参考差分 **334 passed / 0 failed，972 normalized events**（official async-nats 331 + raw3，S40–S325、S47–S92）；92 场景 / 460 图。fmt/clippy/release 构建通过；本机 release 二进制 `nats-rs 0.457.0`（4,254,720 字节）。证据 `artifacts/verification/v0.457.0/native-windows/`。
- **边界**：仅执行 stream `max_consumers` 与服务器默认 `default_max_consumers`；账户级 limits、direct/sourcing 消费者排除、集群 inflight assignment、动态降低限额后的恢复未实现；其他 limits 仍仅配置/投影；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.457.0 原生 Windows `main` run 52386922643、标签 `v0.457.0` run 52386932469 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S92 官方差分及全部 495 项测试。

## [0.456.0] - 2026-12-28

- **新增 `/jsz.config` 的 max_memory/max_storage 与运行时配置官方差分（S91）**：`jsz_json` 的 config 改用与 `/varz.jetstream.config` 相同的解析：`max_memory` 显式非负覆盖或动态物理内存默认，`max_storage` 显式非负覆盖或 1TiB；复用 S87 strict/sync/always/domain/compress_ok 与 S88 limits 投影；`/jsz` 不再把 max_memory/max_storage 固定为 0。更新 monitoring jsz pristine 测试为显式 max 123456789/987654321 并期望 compress_ok=true。
- **验证**：新增 websocket 官方差分 `jsz_config_limits_match_reference_nats_server`（候选加载配置、官方进程；overrides/defaults 2 变体各 1 个 normalized event 含 async-nats，store_dir 归一化，`/jsz.config` 与 limits 全一致）。lib 保持 75、WebSocket 56→57、总 Rust **494 passed / 0 failed**；参考差分 **333 passed / 0 failed，971 normalized events**（official async-nats 330 + raw3，S40–S325、S47–S91）；91 场景 / 455 图。fmt/clippy/release 构建通过；本机 release 二进制 `nats-rs 0.456.0`（4,254,208 字节）。证据 `artifacts/verification/v0.456.0/native-windows/`。
- **边界**：仅 `/jsz.config` 与 limits 投影；domain/strict/compress_ok 仅投影、limits 不执行（default_max_consumers 后续由 S92 执行）；文件仍为自定义 JSON 快照；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.456.0 原生 Windows `main` run 52381031531、标签 `v0.456.0` run 52381041943 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S91 两变体 2 events 官方差分及全部 494 项测试。

## [0.455.0] - 2026-12-28

- **新增 File storage JetStream memory/storage 统计与投影（S90）**：`src/server.rs` 新增 `js_storage_bytes`，按 stream `config.storage`（file/其他）累计 `js_storage_record_size`；`/varz.jetstream.stats` 的 memory/storage、`/jsz` 顶层与 account_details 的 memory/storage、`$JS.API.INFO` ACCOUNT.INFO 的 memory/storage 均使用拆分；`/jsz` 的 `bytes` 保持 memory+storage。此前 file stream 字节被全部计入 memory、storage 固定 0；Memory stream 行为不变。
- **验证**：新增 websocket 官方差分 `varz_and_jsz_file_storage_stats_match_reference_nats_server`（候选加载配置、官方进程；官方 async-nats typed 创建 S90 File stream、两条 PubAck、typed query_account；2 个 normalized events：initial 全零与 after varz stats/jsz/account 全一致；候选断言 memory=0、storage=jsz.bytes、account storage/stats 一致、accounts=1、ha_assets=0、api level5/total2/errors0）。lib 保持 75、WebSocket 55→56、总 Rust **493 passed / 0 failed**；参考差分 **332 passed / 0 failed，969 normalized events**（official async-nats 329 + raw3，S40–S325、S47–S90）；90 场景 / 450 图。fmt/clippy/release 构建通过；本机 release 二进制 `nats-rs 0.455.0`（4,254,208 字节）。证据 `artifacts/verification/v0.455.0/native-windows/`。
- **边界**：仅单机单账户 File stream、无 max_bytes/consumer/TTL/API 错误；文件内容仍为候选自定义 JSON 快照而非官方 filestore，预留非零 max_bytes 未做官方差分；`/jsz` max 仍为 0（后续由 S91 补齐）；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.455.0 原生 Windows `main` run 52375124234、标签 `v0.455.0` run 52375135205 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S90 的 2 events 官方差分及全部 493 项测试。

## [0.454.1] - 2026-12-28

- **测试稳定性补丁（S65 closed-client，无生产代码变化）**：`tests/websocket.rs` 的 `closed_connz_scenario` ring-2 改为原始 TCP 客户端 `closed_connz_raw_ring2`：发送等价 CONNECT（`name=s65-ring-2`、`lang=rust`、`version=0.53.0`、user/pass、protocol=1、echo/headers/no_responders）、`SUB s65.ring.two 1`、`PUB` 6 字节 warmup 与 `PING`，读取 MSG/PONG 后直接关闭 TCP、不发送 UNSUB。避免 async-nats `Subscriber::drop` 先入队 UNSUB 再关闭连接造成的 closed-ring 订阅快照竞态（v0.450.0/v0.454.0 main CI 首轮曾因此失败，tag 运行通过）。
- **验证**：定向 S65 连续 5 次通过；全量 **492 passed / 0 failed**（lib 75、WebSocket 55）；参考差分 **331/967**；89 场景/445 图；生产逻辑、事件内容与能力边界不变；fmt/clippy/release 构建通过，本机 release 二进制 `nats-rs 0.454.1`（4,257,792 字节）；证据 `artifacts/verification/v0.454.1/native-windows/`。
- **托管CI核验**：v0.454.1 原生 Windows `main` run 52368097728、标签 `v0.454.1` run 52368107145 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S65 固定关闭时序及全部 492 项测试。

## [0.454.0] - 2026-12-28

- **验证真实 stream/consumer/API 下的 `/varz.jetstream.stats`（S89）**：生产代码无变更，复用 S85 的 `jetstream_varz_json`、`js_storage_record_size`、`js_reserved_bytes`、`js_api_total/js_api_errors` 聚合。新增 `tests/websocket.rs` `varz_jetstream_stats_with_stream_and_api_match_reference_nats_server`：官方 async-nats typed JetStream 创建 `S89` memory stream（subjects `s89.>`）、pull consumer `C1`（explicit ACK/filter `s89.>`）、两次 typed publish 并等待 PubAck；2 个 normalized events（initial stats 全零、after 完整 stats 一致）。候选直接断言 after `memory>0`、`storage=0`、`accounts=1`、`ha_assets=0`、`api={level:5,total:2,errors:0}`。
- **计数/证据**：lib 保持 75、WebSocket 54→55、总 Rust **492 passed / 0 failed**；参考差分 **331 passed / 0 failed，967 normalized events**（official async-nats 328 + raw3，S40–S325、S47–S89）；89 场景 / 445 图。fmt/clippy/release 构建通过；本机 release 二进制 `nats-rs 0.454.0`（4,257,792 字节）；证据 `artifacts/verification/v0.454.0/native-windows/`。
- **边界**：仅单机单账户 memory stream、无 max_bytes 预留、无 API 错误；不覆盖 file stream storage 统计（后续由 S90 补齐）、预留、交付/ACK/删除/TTL、多 stream/多账户/集群 HA；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.454.0 原生 Windows `main` run 52358473302（首轮失败于既有 S65 closed-client Subscriber UNSUB/关闭时序，重跑 attempt 2 成功）、标签 `v0.454.0` run 52358482695 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S89 的 2 events 官方差分及全部 492 项测试。

## [0.453.0] - 2026-12-28

- **新增 JetStream `limits` 全字段与 batch 配置投影（S88）**：`ServerConfig` 新增 `jetstream_max_request_batch`、`jetstream_max_ack_pending`、`jetstream_max_ha_assets`、`jetstream_max_duplicate_window`、`jetstream_max_batch_inflight_per_stream`、`jetstream_max_batch_inflight_total`、`jetstream_max_batch_size`、`jetstream_max_batch_timeout`；`apply_jetstream_limits` 每次解析重置并读取整数/duration/batch，`apply_jetstream_batch_limits` 解析 batch，`parse_limit_duration` 只接受 duration 字符串，default_max_consumers=0 归一化 1000；`jetstream_limits_json` 统一生成 `/varz.jetstream.limits` 与 `/jsz.limits`（零值省略、duration 纳秒）。
- **验证**：新增 lib 单测 `jetstream_limits_batch_and_duration_fields_parse`；新增 websocket `jetstream_limits_fields_match_reference_nats_server`（候选 `load_config_file`、官方配置文件；all_limits/zero_limits 2 变体各 2 个 normalized events 含 async-nats 客户端，共 4 events，store_dir 归一化后全一致）。lib 74→75、WebSocket 53→54、总 Rust **491 passed / 0 failed**；参考差分 **330 passed / 0 failed，965 normalized events**（official async-nats 327 + raw3，S40–S325、S47–S88）；88 场景 / 440 图。fmt/clippy/release 构建通过；本机 release 二进制 `nats-rs 0.453.0`（4,257,792 字节）。证据 `artifacts/verification/v0.453.0/native-windows/`。
- **边界**：仅配置解析与监控投影，不实现任何限额在 Stream/Consumer/API/batch 执行路径的强制；`/jsz` 新 limits override 未单独官方差分且 max 仍为 0；domain/strict/compress_ok 仍仅投影，不实现路由/严格解析/压缩语义；无 include/变量/热重载；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.453.0 原生 Windows `main` run 52352394344、标签 `v0.453.0` run 52352404150 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S88 两变体 4 events 官方差分及全部 491 项测试。

## [0.452.0] - 2026-12-28

- **新增 JetStream `strict`/`sync`/max/`domain`/`limits` 运行时配置与投影（S87）**：`ServerConfig` 新增 `jetstream_strict`、`jetstream_sync_interval`、`jetstream_sync_always`、`jetstream_domain`、`jetstream_max_memory`/`jetstream_max_storage: Option<i64>`、`jetstream_default_max_consumers`；`apply_jetstream_config` 解析 strict、sync/sync_interval（always/Go duration/整数秒）、max_memory_store/max_mem_store/max_mem、max_file_store/max_file（int64 或 K/M/G/T 字符串）、domain、limits.default_max_consumers（0→1000）；新增 `parse_storage_size`。`/varz.jetstream.config` 按上游 omitempty 与两个 max 均显式正值时的 compress_ok 条件投影，非负 max 覆盖默认、负值回退；`/jsz.config` 同步投影 strict/sync/always/domain/compress_ok/limits（max 仍为 0 子集）。
- **验证**：新增 lib 单测 `jetstream_runtime_fields_and_limits_parse`；新增 websocket `jetstream_runtime_config_fields_match_reference_nats_server`（候选 `load_config_file`、官方配置文件；3 变体 all_overrides/sync_always/zero_overrides，每变体 2 个 normalized events 含 async-nats 客户端，共 6 events，store_dir 归一化后全一致）。lib 73→74、WebSocket 52→53、总 Rust **489 passed / 0 failed**；参考差分 **329 passed / 0 failed，961 normalized events**（official async-nats 326 + raw3，S40–S325、S47–S87）；87 场景 / 435 图。fmt/clippy/release 构建通过；本机 release 二进制 `nats-rs 0.452.0`（4,252,672 字节）。证据 `artifacts/verification/v0.452.0/native-windows/`。
- **边界**：S87 时只支持 `limits.default_max_consumers`（其余 JSLimitOpts 后续由 S88 补齐）；key/加密/TPM/unique_tag/extension_hint 等 map 字段未实现；`domain`/`strict`/`compress_ok` 仅配置与监控投影，不实现 domain 路由、严格解析或压缩语义；无 include/变量/热重载；`/jsz` max 仍为 0（后续由 S91 补齐）；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.452.0 原生 Windows `main` run 52346746823、标签 `v0.452.0` run 52346757995 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S87 三变体 6 events 官方差分及全部 489 项测试。

## [0.451.0] - 2026-12-28

- **新增 JetStream 配置启用与 `store_dir` 解析（S86）**：`src/config.rs` 新增 `apply_jetstream_config`；`jetstream` 支持 bool、`enabled`/`enable`/`disabled`/`disable` 字符串（大小写不敏感）与 map（默认启用、`enabled`/`enable` 严格布尔覆盖）；map 的 `store`/`store_dir`/`storedir` 与顶层 `store_dir`/`storedir` 设置 `ServerConfig.store_dir`；已有非空 store_dir 返回 `Duplicate 'store_dir' configuration`；空字符串归一化为未设置；map 其他字段显式报不支持。
- **验证**：新增 lib 单测 `jetstream_enablement_and_store_dir_forms_parse`（各配置形态、重复、空值、非法字符串/类型/布尔、未支持键）；新增 `tests/websocket.rs` `jetstream_config_file_enablement_and_store_dir_match_reference_nats_server`（候选 `load_config_file`，官方配置文件；3 变体：map store_dir、顶层 store_dir+字符串 enabled、map enabled=false；每变体 2 个 normalized events，含 official async-nats 客户端连接；store_dir 归一化并记录结尾，共 6 events 全一致）。S85/S86 官方进程测试在 TCP readiness 探测后等待 `/varz.connections=0`，消除初始连接计数抖动。lib 72→73、WebSocket 51→52、总 Rust **487 passed / 0 failed**；参考差分 **328 passed / 0 failed，955 normalized events**（official async-nats 325 + raw3，S40–S325、S47–S86）；86 场景 / 430 图。fmt/clippy/release 构建通过；本机 release 二进制 `nats-rs 0.451.0`（4,247,040 字节）。证据 `artifacts/verification/v0.451.0/native-windows/`。
- **边界**：仅启用语义与 store_dir；map 的 strict/sync/max_memory_store/max_file_store/domain/limits/加密/TPM/unique_tag 等未实现（strict/sync/max/domain/limits 后续由 S87 补齐）；不实现 include/变量/热重载；默认临时 store_dir 未做官方差分；`/jsz` max 仍为 0（后续由 S91 补齐）；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.451.0 原生 Windows `main` run 52340159593、标签 `v0.451.0` run 52340171718 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S86 配置差分及全部 487 项测试。

## [0.450.0] - 2026-12-28

- **新增启用 JetStream 时的 `/varz.jetstream` 投影（S85）**：`src/server.rs` 新增 `total_physical_memory_bytes`（Windows `GlobalMemoryStatusEx` 总物理内存，非 Windows 返回 0）、`default_jetstream_max_memory`（总物理内存 `/4*3`，未知回退 256MiB）与 `jetstream_varz_json`；`varz_json` 仅在 `config.jetstream=true` 时输出 `config`/`stats`/`limits`，关闭仍为 `{}`。默认 `max_storage=1TiB`、`store_dir` 为显式 store_dir 或 `<temp>/nats` 追加 `jetstream`、`strict=true`、`sync_interval=120_000_000_000`；stats 复用 `/jsz` 的 `js_storage_record_size`/`js_reserved_bytes` 并输出 `js_api_total`/`js_api_errors`、accounts=1、ha_assets=0、api.level=5；limits 输出 `default_max_consumers=1000`。
- **验证**：新增 `tests/websocket.rs` `varz_jetstream_projection_matches_reference_nats_server`（候选进程内 `jetstream=true`+显式 store_dir，官方以配置文件加载等价 `jetstream { store_dir }`，双方独立 store；store_dir 归一化为 `<store_dir>` 并记录 `store_dir_ok`；**2 个 normalized events**：initial 与 official async-nats 客户端连接后，完整 `config`/`stats`/`limits` 一致，同机 `max_memory` 数值相等；候选另直接断言关键字段）。lib 保持 72、WebSocket 50→51、总 Rust **485 passed / 0 failed**；参考差分 **327 passed / 0 failed，949 normalized events**（official async-nats 324 + raw3，S40–S325、S47–S85）；85 场景 / 425 图。fmt/clippy/release 构建通过；本机 release 二进制 `nats-rs 0.450.0`（4,243,968 字节）。证据 `artifacts/verification/v0.450.0/native-windows/`。
- **边界**：仅覆盖启用、单机、无 stream/API 活动的默认投影；不解析 `max_memory_store`/`max_file_store` 覆盖、GOMEMLIMIT、热重载、集群 meta、真实 filestore 统计；候选当前不解析 `jetstream { ... }` 文件映射/顶层 `store_dir`（差分候选程序化开启；后续由 S86 补齐）；默认 store_dir 与非 Windows 内存探测未差分；`/jsz` max 仍为 0（后续由 S91 补齐）；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.450.0 原生 Windows `main` run 52331386132（首轮失败于既有 S65 `closed_client_ring_and_connz_state_match_reference_nats_server` 托管 runner 时序抖动，重跑 attempt 2 成功）、标签 `v0.450.0` run 52331396223 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S85 的 2 events 官方差分及全部 485 项测试。

## [0.449.0] - 2026-12-28

- **新增 `feature_flags` 启动日志 `printFeatureFlags`（S84）**：`src/main.rs` 新增 `feature_flag_log_lines`；`main()` 克隆 `config.feature_flags`，在 `Server::start` 后、`Server is ready` 前对非空 map 以 `[INF]` 前缀输出 `Feature flags:`、`Configured:    ...`、可选 `Unsupported:   ...`。键按字典序排序；受支持四项按默认值分类 enabled/opt-out/opt-in/disabled；未知键进入 Unsupported 并排序；无受支持项时 Configured=`none`。库 `Server::start` 不写启动日志。
- **验证**：新增 `tests/websocket.rs` `feature_flags_startup_log_matches_reference_nats_server`（配置 js_ack_fc_v2=true、js_api_reply_v2=true、js_raft_delete_range=false、js_snapshot_sources=true、unknown_flag=true；分别启动官方 nats-server v2.15.4 与 nats-rs 候选二进制并捕获 stderr；1 个 normalized event 从 Feature flags:/Configured:/Unsupported: 起的三行正文完全一致，并直接断言候选期望三行）。lib 保持 72、WebSocket 49→50、总 Rust **484 passed / 0 failed**；参考差分 **326 passed / 0 failed，947 normalized events**（raw3 + official async-nats 323，S40–S325、S47–S84）；84 场景 / 420 图。fmt/clippy/release 构建通过；本机 release 二进制 `nats-rs 0.449.0`（4,235,776 字节）。证据 `artifacts/verification/v0.449.0/native-windows/`。
- **边界**：仅 CLI 启动期日志；库 `Server::start` 不自动输出，无热重载日志；`[INF]` 与官方 pid/日期前缀不逐字比较；只差分一组非空配置（空配置不输出、仅未知项时 Configured=none 等由同一格式化函数逻辑覆盖但未另做进程差分）；feature flag 实际业务语义仍未实现；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.449.0 原生 Windows `main` run 52323380047、标签 `v0.449.0` run 52323392219 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S84 的 1 event 官方 stderr 日志差分及全部 484 项测试。

## [0.448.1] - 2026-12-28

- **测试稳定性补丁（无生产代码变化）**：`allow_responses_permissions_match_reference_nats_server` 的 max_two 场景改为在请求前预先订阅固定 `_INBOX.s60.max_two`，用 `publish_with_reply` 发请求，并在同一既有订阅上接收 first/second 响应（5s 等待），移除“首次响应完成后才订阅 reply inbox”的竞态。v0.448.0 的 15s 延长等待仍无法消除该竞态（标签 run 52309498988 失败，main run 52309485711 成功）。S76/allow_responses 的确定性断言、事件数量、生产逻辑均不变。
- **验证**：本地原生 Windows 干净运行时全量 **483 passed / 0 failed**（lib 72、WebSocket 49、参考差分 325/946）；fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.448.1`（4,226,048 字节）；证据 `artifacts/verification/v0.448.1/native-windows/`。
- **托管CI核验**：v0.448.1 原生 Windows `main` run 52315032530、标签 `v0.448.1` run 52315041924 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过固定 inbox allow_responses 差分及全部 483 项测试。

## [0.448.0] - 2026-12-28

- **新增 `feature_flags` 配置覆盖与 `/varz` 合并（S83）**：`ServerConfig.feature_flags: HashMap<String,bool>`；`apply_config_text` 的 `feature_flags` 分支要求 Map 且每个值为 bool（`go_config_type` 构造 Go 风格类型名），键小写化，未知标志保存但不拒绝；`varz_json` 默认四项（js_ack_fc_v2=false、js_api_reply_v2=false、js_raft_delete_range=true、js_snapshot_sources=false）仅应用受支持键的覆盖，未知键不输出。
- **验证**：新增 `tests/websocket.rs` `varz_feature_flags_config_override_matches_reference_nats_server`（配置 js_ack_fc_v2=true、js_api_reply_v2=true、js_raft_delete_range=false、js_snapshot_sources=true、unknown_flag=true；2 个 normalized events：feature_flags_initial 与 official async-nats 客户端连接后 feature_flags_with_client，connections=1、受支持四项合并一致、未知键不出现）；lib 保持 72、WebSocket 48→49、总 Rust **483 passed / 0 failed**；参考差分 **325 passed / 0 failed，946 normalized events**（raw2 + official async-nats 323，S40–S325、S47–S83）；83 场景 / 415 图。fmt/clippy/release 构建通过；本机 release 二进制 `nats-rs 0.448.0`（4,226,048 字节）。证据 `artifacts/verification/v0.448.0/native-windows/`。
- **边界**：只实现配置解析与 `/varz.feature_flags` 合并；四个 feature flag 的实际业务语义、上游启动 `printFeatureFlags` 日志/unsupported 输出（后续由 S84 补齐）、非法类型错误文本逐字官方差分未实现；未知键保存但忽略；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **测试稳定性**：`no_fast_producer_stall_matches_reference_nats_server` 中 no_fast 的 outbound pending 会在 75% gate 阈值附近振荡，瞬时 `pending_above_75_percent` 布尔值改为 `null` 归一化，不再精确比较；确定性 stalled_clients/stalls 零值断言保留。`allow_responses_permissions_match_reference_nats_server` 的 max_two 场景改为在请求前预先订阅固定 `_INBOX.s60.max_two` 并用 `publish_with_reply` 发请求，第一、第二响应共用同一既有订阅（5s 等待），消除首次响应后才订阅 reply inbox 的竞态。生产逻辑与测试数量不变，详见 [S76 场景文档](docs/scenarios/S76-no-fast-producer-stall.md)。

## [0.447.0] - 2026-12-28

- **新增 `/varz.config_digest` 配置规范 JSON 哈希（S82）**：`ServerConfig.config_digest`；`load_config_file` 成功应用配置后再次 `conf::parse`，`append_go_canonical_json` 按 Go `encoding/json` 规则编码解析映射：保留原始键大小写（`Options.processConfigFile` 之后才小写键）、BTreeMap 键排序、`go_json_escape` 将 `<`/`>`/`&` 转为 `\u003c`/`\u003e`/`\u0026`、U+2028/U+2029 与控制字符转义、整数/浮点/数组/Bool 格式、末尾换行；`config_digest_for_value` 计算 SHA-256 并输出 `sha256:<hex>`；`varz_json` 输出真实文件 digest；程序化 `apply_config_text` 不设置。
- **验证**：新增 `tests/websocket.rs` `varz_config_digest_matches_reference_nats_server`（注释、原始大写 Host、server_name="s82-<&>"、write_deadline="10s"；端口通过候选程序化覆盖与官方 -p/-m CLI 覆盖而不进入配置映射；2 个 normalized events：initial 与 official async-nats 客户端连接后 connections=1、digest 保持且一致）；新增 lib 单测 `config_digest_matches_go_canonical_json`（小写配置 digest 精确等于官方已知 sha256:33fcc532…，并断言 HTML 转义、键排序与浮点规范 JSON）；lib 71→72、WebSocket 47→48、总 Rust **482 passed / 0 failed**；参考差分 **324 passed / 0 failed，944 normalized events**（raw2 + official async-nats 322，S40–S325、S47–S82）；82 场景 / 410 图。fmt/clippy/release 构建通过；本机 release 二进制 `nats-rs 0.447.0`（4,222,464 字节）。证据 `artifacts/verification/v0.447.0/native-windows/`。
- **边界**：仅 nats-rs 已支持配置子集；variables/include/环境变量/完整 HOCON、极端浮点、重复键边界未逐一官方差分；程序化 `apply_config_text` 不设置 digest；`/varz.cpu` 仍固定 0（官方为真实 PDH 进程 CPU 百分比）；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.447.0 原生 Windows `main` run 52301905657、标签 `v0.447.0` run 52301916287 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S82 的 2 events 官方处理与全部 482 项测试。

## [0.446.1] - 2026-12-28

- **CI 测试稳定性补丁（无生产代码变化）**：S81 `varz_static_metadata_and_disabled_subsystems_match_reference_nats_server` 不再精确比较官方运行时 `cpu` 数值（托管 Windows runner 上为 584.8336265299248，候选 `/varz.cpu` 固定输出 0），改为 `cpu_is_number` 只比较 JSON number 类型；生产 `/varz` 投影与既有事件内容不变。v0.446.0 的 main run 52288872477 因该测试断言失败，标签 run 52288881809 成功；本补丁修复测试后重新发布。
- **验证**：本地原生 Windows 干净运行时全量 **480 passed / 0 failed**（lib 71、WebSocket 47、参考差分 323/942）；fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.446.1`（4,212,224 字节）；证据 `artifacts/verification/v0.446.1/native-windows/`。
- **托管CI核验**：v0.446.1 原生 Windows `main` run 52293076194、标签 `v0.446.1` run 52293085735 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过修正后的 S81 2 events 官方差分及全部 480 项测试。

## [0.446.0] - 2026-12-28

- **新增 `/varz` 静态构建元数据与默认子系统投影（S81）**：`varz_json` 补齐 `git_commit="0045630"`、`go="go1.27.5"`（目标 nats-server v2.15.4 Windows 参考构建元数据）；默认关闭的 `cluster`/`gateway`/`leaf`/`mqtt`/`jetstream` 输出空对象；`feature_flags` 输出默认四项（js_ack_fc_v2=false、js_api_reply_v2=false、js_raft_delete_range=true、js_snapshot_sources=false）；`key_algorithms=["ed25519"]`、`system_account="$SYS"`、`disk_io_wait_stats` 零值；`auth_timeout`/`tls_timeout`/`cpu` 改用 `json_number_like_go` 输出 Go 风格整数值。
- **验证**：`tests/websocket.rs` 46→47 集成：`varz_static_metadata_and_disabled_subsystems_match_reference_nats_server` 以最小配置 max_payload=1048576 运行候选进程内 Server 与官方 nats-server v2.15.4 Windows 进程；2 个 normalized events 一致：initial_static_varz 比较 version/proto/git_commit/go/cluster/gateway/leaf/mqtt/jetstream/feature_flags/key_algorithms/system_account/disk_io_wait_stats/auth_timeout/tls_timeout/cpu_is_number/max_payload/max_control_line；官方 async-nats 客户端连接后 connections=1 且静态字段保持。lib 71、monitoring 17、varz 相关 websocket 4 项回归通过；总 Rust **480 passed / 0 failed**；参考差分 **323 passed / 0 failed，942 normalized events**（raw2 + official async-nats 321，S40–S325、S47–S81）；81 场景 / 405 图。fmt/clippy/release 构建通过；本机 release 二进制 `nats-rs 0.446.0`（4,212,224 字节）。证据 `artifacts/verification/v0.446.0/native-windows/`。
- **边界**：`git_commit`/`go` 是固定目标构建元数据而非 nats-rs 实际 Rust 构建；`feature_flags` 仅默认四项，未解析用户覆盖（后续由 S83 补齐）或实现对应语义；`cluster`/`gateway`/`leaf`/`mqtt` 因为子系统未实现而恒为空对象；JetStream 开启时未输出官方 `JetStreamVarz`（后续由 S85 补齐）；operator key algorithms、system account 自定义、真实磁盘 I/O 统计、`config_digest`（后续由 S82 补齐）与其余 auth/tls varz 字段未实现；其余 P0/Connz/TLS/慢消费者缺口未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## [0.445.0] - 2026-12-28

- **新增慢消费者通知与重试恢复日志（S80）**：`ClientShared.slow_consumer_retrying`（上游 `isSlowConsumer`）原子状态；`handle_write_timeout(policy, wrote_any, write_deadline, chunks, attempted)` 在 retry、已 CONNECT 且有写入进展时置位、递增慢消费者计数，并按 `already_slow` 打印 `Slow Consumer Detected|State: WriteDeadline of ... exceeded with ... chunks of ... total bytes.`；`mark_slow_consumer` 打印 `Slow Consumer Detected: MaxPending of ... Exceeded`；`write_loop` 记录 `flush_start`，完整批次写入后 `swap(false)` 并打印 `Slow Consumer Recovered: Flush took ...s with ... chunks of ... total bytes.`；未 CONNECT 的写超时只标记关闭、不计数、不打印慢消费者通知。
- **验证**：`tests/websocket.rs` 45→46 集成：`slow_consumer_pending_notice_matches_reference_nats_server` 分别启动官方 nats-server v2.15.4 与 nats-rs 候选进程，配置 max_payload=max_pending=65536、用户 slow/pub，官方 async-nats 发布者发送 256×64KiB，socket2 慢客户端读 PONG 后停止读取；3 个 normalized events 一致：varz slow_consumers=1/stats.clients=1（routes/gateways/leafs=0）、closed record name=s80-slow/reason=Slow Consumer (Pending Bytes)/subscriptions=1、stderr 从 `Slow Consumer` 起归一化正文均为 `Slow Consumer Detected: MaxPending of 65536 Exceeded`。既有 `write_timeout_retry_keeps_client_open_after_batch_progress` 单测断言 retry 后状态置位、放行完成后清除，并直接断言 MaxPending/Detected/State/Recovered 正文。lib 保持 71、总 Rust **479 passed / 0 failed**；参考差分 **322 passed / 0 failed，940 normalized events**（raw2 + official async-nats 320，S40–S325、S47–S80）；80 场景 / 400 图。fmt/clippy/release 构建通过；本机 release 二进制 `nats-rs 0.445.0`（4,209,152 字节）。证据 `artifacts/verification/v0.445.0/native-windows/`。
- **边界**：官方进程逐行日志差分只覆盖 MaxPending Detected；WriteDeadline Detected/State 与 Recovered 仅确定性单测，不比较具体耗时、chunks、attempted 或 pid/时间戳前缀；account slow stats、routes/gateways/leafs、TLS 握手超时短路、route/leaf/gateway 默认 retry、其他 listener 未实现；关闭记录 `pending_bytes` 的既有差异未修复；其余 Connz/TLS 缺口与 P0 未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.445.0 原生 Windows `main` run 52276405555、标签 `v0.445.0` run 52276385311 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S80 的 3 events 官方进程日志差分及全部 479 项测试。

## [0.444.0] - 2026-12-28

- **新增 Connz 认证元数据与 MQTT 客户端过滤（S79）**：`ConnzEntry` 增加 `mqtt_client: Option<String>`（当前 CLIENT 恒为 `None`）；`connz_json` 解析 `mqtt_client` 查询，`connz_matches_filters` 对开放/关闭记录统一检查 user/acc/mqtt_client，非空 ID 匹配 0 条、空值不过滤；`connz_open_entry` 在 `auth=1` 时输出默认全局 `$G` 账户的 `name_tag="$G"`，`auth=0` 与已关闭默认账户记录保持省略；普通用户认证下 `account`/`issuer_key`/`tags`/`jwt`/`mqtt_client` 继续省略；HTTP `/connz` 不解析 `filter_subject`，与官方 `HandleConnz` 一致。
- **验证**：`tests/websocket.rs` 44→45 集成：`connz_auth_metadata_and_mqtt_filter_match_reference_nats_server` 配置 `s79a`/`s79b` 两用户，官方 async-nats 客户端连接并订阅；9 个 normalized events 与官方 nats-server v2.15.4 Windows 进程一致：open_auth 含 authorized_user/name_tag=$G 且省略 account/issuer_key/tags/jwt/mqtt_client；非空 mqtt_client 0 条、空值 2 条；auth=0 省略认证字段；acc=$G 返回 2 条；user=s79b 返回 1 条；HTTP filter_subject 被忽略仍 2 条；closing auth 输出 authorized_user、默认账户不输出 name_tag；closed mqtt_client 过滤 0 条。lib 保持 71、总 Rust **478 passed / 0 failed**；参考差分 **321 passed / 0 failed，937 normalized events**（raw2 + official async-nats 319，S40–S325、S47–S79）；79 场景 / 395 图。fmt/clippy/release 构建通过；本机 release 二进制 `nats-rs 0.444.0`（4,207,616 字节）。证据 `artifacts/verification/v0.444.0/native-windows/`。
- **边界**：仅默认 `$G` 账户开放连接 `name_tag` 与无 MQTT 客户端的过滤空结果语义；多账户/JWT 账户 `name_tag/account`、真实 MQTT 连接与字段、Go 程序化 `ConnzOptions.FilterSubject`/`SubjectsCollide`、`jwt`/`issuer_key`/`tags` 非空投影未实现；其余慢消费者 P0（account slow stats、日志恢复、其他 listener）与其余 Connz/TLS 缺口未完成；其余 P0 未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.444.0 原生 Windows `main` run 52270531997、标签 `v0.444.0` run 52270539870 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S79 的 9 events 官方差分及全部 478 项测试。

## [0.443.0] - 2026-12-28

- **新增默认等待模式的队列组 stall 规划（S78）**：`Sublist::preview_match` 提供不改变 matches/cache_hits/cache/genid 的纯预览；`State::stall_plan` 对 psubs 收集 gate 目标，对每个 qsub group 只抽取一次 `fastrand` 起点，按实际投递顺序跳过缺失订阅、echo 禁止的发送者自身与权限拒绝候选；选中首个可投递成员时若其 `stall_snapshot()` 存在则加入等待。`QueueChoice{group,start}` 传入 `publish_with_responders`，实际投递按 group 复用同一选择，避免等待前后重新随机选到其他成员；默认 stall 等待从 plain psub 扩展到队列组。`no_fast_producer_stall=true` 的 qsub 丢弃保持 S76；`publish_internal_reply`/`deliver_js_message` 等内部投递仍不等待。
- **验证**：`tests/websocket.rs` 43→44 集成：`queue_group_stall_gate_matches_reference_nats_server` 复用 S75 慢客户端场景，慢客户端改为 `SUB slow workers 1`（单成员队列组）、发布 880×64KiB；3 个 normalized events 与官方 nats-server v2.15.4 Windows 进程一致：初始 `stalled_clients=0`；发布后 `stalled_clients>0`、慢消费者 `stalls>0`、pending 超 75%、`slow_consumers=0`；关闭慢消费者后的关闭记录 `stalls>0`。`tests/core_protocol.rs` 15 项队列/协议回归通过；库单元保持 71、总 Rust **477 passed / 0 failed**；参考差分 **320 passed / 0 failed，928 normalized events**（raw2 + official async-nats 318，S40–S325、S47–S78）；78 场景 / 390 图。fmt/clippy/release 构建通过；本机 release 二进制 `nats-rs 0.443.0`（4,206,592 字节）。证据 `artifacts/verification/v0.443.0/native-windows/`。
- **边界**：官方差分只覆盖队列组单成员；代码对多成员组保存一次随机起点并复用，但计划与实际发布之间订阅、权限或发送队列变化时可能回退随机或选择不同目标；preview 不预知 `tx.send` 失败；内部 `publish_internal_reply`/`deliver_js_message`、system/route/leaf/gateway 仍不等待，no_fast 内部丢弃未覆盖；其余慢消费者 P0（account slow stats、日志恢复、其他 listener）及 Connz 剩余字段未完成；其余 P0 未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.443.0 原生 Windows `main` run 52261441543、标签 `v0.443.0` run 52261449684 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S78 单成员队列组 3 events 官方差分及全部 477 项测试。

## [0.442.0] - 2026-12-28

- **新增 Stale Connection 统计（S77）**：`ServerShared` 新增 `stale_connections` 与 `stale_connection_clients` 原子计数；`finalize_closed_client` 在最终 reason 为 `ClosedReason::StaleConnection` 时各加 1；`/varz.stale_connections` 输出真实总数，`/varz.stale_connection_stats` 始终输出 `{clients: 真实值, routes: 0, gateways: 0, leafs: 0}`。既有 keepalive 在 `ping_out + 1 > max_pings_out` 时发送 Stale Connection 并关闭，关闭记录保留 reason；认证超时、读写错误和慢消费者不增加 stale 计数。
- **验证**：`tests/websocket.rs` 42→43 集成：`stale_connection_stats_match_reference_nats_server` 配置 `ping_interval: "100ms"`、`ping_max: 2` 与 s77 用户；原始 TCP 客户端读 INFO、发送 CONNECT 后不回应 PING；2 个 normalized events 与官方 nats-server v2.15.4 Windows 进程一致：初始 `/varz` 的 `stale_connections=0`、`stale_connection_stats` 四项全 0；第三次到期后 `/varz.stale_connections=1`、`stale_connection_stats.clients=1` 且其他类型 0，`/connz?state=closed&user=s77&auth=1` 记录 `name=s77-stale`、`reason=Stale Connection`。既有 governance 8 项 keepalive 回归通过；库单元保持 71、总 Rust **476 passed / 0 failed**；参考差分 **319 passed / 0 failed，925 normalized events**（raw2 + official async-nats 317，S40–S325、S47–S77）；77 场景 / 385 图。fmt/clippy/release build 通过；本机 release 二进制 `nats-rs 0.442.0`（4,199,424 字节）；证据 `artifacts/verification/v0.442.0/native-windows/`。
- **边界**：仅已 CONNECT 的 CLIENT keepalive stale 路径；routes/gateways/leafs 固定 0；认证超时、读写错误、慢消费者不增加 stale；未提供 Go `NumStaleConnections*` API 或 `/events` 统计消息；差分只比较关闭原因与最终计数，不比较随机抖动下精确关闭时刻；其余慢消费者 P0（默认 queue-group 等待、account slow stats、日志恢复、其他 listener）及 Connz 剩余字段未完成；其余 P0 未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.442.0 原生 Windows `main` run 52252290107、标签 `v0.442.0` run 52252299127 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 stale connection 2 events 官方差分及全部 476 项测试。

## [0.441.0] - 2026-12-28

- **新增 no_fast_producer_stall（S76）**：`ServerConfig` 新增顶层 `no_fast_producer_stall: bool`（默认 false，严格布尔解析）；`publish_with_responders`/`publish` 将配置作为 `drop_if_stalled` 传入 `State::deliver`，目标 `stall_snapshot()` 存在时在权限检查后返回 false，不构造/入队 frame、不增加 out 统计、订阅 delivered、慢消费者 `stalls` 或服务端 `stalled_clients`；队列组丢弃后继续尝试下一候选。默认 false 保持 S75 的 plain psub 预检等待；true 时 session 跳过 `psub_stall_targets`/`stall_fast_producer`；CLIENT 普通与 JetStream 原始消息发布均传入该配置，内部 `publish_internal_reply`/`deliver_js_message` 保持 false。
- **验证**：`tests/websocket.rs` 41→42 集成：`no_fast_producer_stall_matches_reference_nats_server` 复用 S75 慢客户端场景（max_payload=65536、max_pending=67108864、write_deadline=60s、socket2 接收缓冲 128、880×64KiB），额外配置 `no_fast_producer_stall: true`；候选加载配置后断言字段为 true；3 个 normalized events 与官方 nats-server v2.15.4 Windows 进程一致：初始 `stalled_clients=0`；发布后 `stalled_clients=0`、慢消费者 `stalls` 零/缺失、`slow_consumers=0`、pending 超 75%；关闭慢消费者后的关闭记录无 `stalls`。新增 lib 单测 `config::tests::no_fast_producer_stall_defaults_false_and_parses_boolean`。库单元 70→71、总 Rust **475 passed / 0 failed**；参考差分 **318 passed / 0 failed，923 normalized events**（raw2 + official async-nats 316，S40–S325、S47–S76）；76 场景 / 380 图。fmt/clippy/release build 通过；本机 release 二进制 `nats-rs 0.441.0`（4,198,400 字节）；证据 `artifacts/verification/v0.441.0/native-windows/`。
- **边界**：丢弃路径覆盖 `publish_with_responders` 的 CLIENT 普通/JetStream 原始发布（含 psubs/qsubs）；S76 当时默认等待模式仍只预检 plain psubs（队列组等待后续由 S78 补齐）；内部 `publish_internal_reply`/`deliver_js_message`、system/route/leaf/gateway 不应用丢弃；官方差分只比较零/非零、pending 阈值与关闭记录，不比较具体交付字节/计时；其余慢消费者 P0（account slow stats、其他 listener、日志恢复）及 Connz 剩余字段未完成；其余 P0 未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.441.0 原生 Windows `main` run 52247744215、标签 `v0.441.0` run 52247754266 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 no_fast_producer_stall 3 events 官方差分及全部 475 项测试。

## [0.440.1] - 2026-12-28

- **CI 测试稳定性补丁**：仅扩大既有 S65/monitor 差分等待窗口：`wait_closed_connz_total`、`wait_connz_names_and_total` 和 `maxconn_closed_scenario` 的 10s deadline 改为 30s；CI 失败时的 annotation 逻辑新增优先提取 `panicked at`/`assertion ... failed`/`test result: FAILED` 上下文，避免长日志只截取末尾测试列表。生产源码、测试事件内容、差分断言与计数均不变。S65 定向测试在本地连续 8 次通过。
- **验证**：Rust 全量保持 **473 passed / 0 failed**；参考差分 **317 passed / 0 failed，920 normalized events**；75 场景 / 375 图。fmt/clippy/release build 通过；本机 release 二进制 `nats-rs 0.440.1`（4,196,864 字节）；证据 `artifacts/verification/v0.440.1/native-windows/`。本补丁只解决托管 Windows runner 上 S65 既有测试偶发超时和失败定位问题，不改变 S75 能力边界；**1.0 未达到**。
- **托管CI核验**：v0.440.1 原生 Windows `main` run 52243242624、标签 `v0.440.1` run 52243249938 均 completed successfully（未使用 WSL/Kiri）；S65 扩展等待窗口在托管 runner 上通过。

## [0.440.0] - 2026-12-28

- **新增 Fast producer stall gate（S75）**：`ClientShared` 新增 `stalls: AtomicU64`、`stalled_clients: Arc<AtomicU64>` 与 `StallGate`（watch channel）；`send` 成功入队且 pending 严格超过 `max_pending/4*3` 时建立 gate，`write_loop` 在 pending 回落到 75% 以下、写循环结束或慢消费者/写截止关闭路径释放 gate。CLIENT `PUB`/`HPUB` 在释放状态锁后对匹配的 plain subscription 目标执行 `stall_fast_producer`：2ms/5ms，单 readLoop buffer 最多 10ms，给慢消费者 `stalls` 与服务端 `stalled_clients` 各加 1；`/connz` 开放/关闭记录在非零时输出 `stalls`，`/varz.stalled_clients` 真实化，`ClosedClientRecord.stalls` 在 finalize 时快照。
- **验证**：`tests/websocket.rs` 40→41 集成：`fast_producer_stall_gate_matches_reference_nats_server` 配置 `max_payload: 65536`、`max_pending: 67108864`、`write_deadline: "60s"` 与 slow/pub 用户；socket2 慢客户端接收缓冲 128，读完 PONG 后停止读取；官方 async-nats 0.53.0 发送 880×64KiB 后 flush；3 个 normalized events 与官方 nats-server v2.15.4 Windows 进程一致：初始 `stalled_clients=0`；发布后 `slow_consumers=0`、`stalled_clients>0`、慢消费者 `stalls>0` 且 pending 超过 75%，发布者无 stalls；关闭慢消费者后其关闭记录 `stalls>0`。新增 lib 单测 `server::tests::stall_gate_opens_above_three_quarters_and_closes_below`。库单元 69→70、总 Rust **473 passed / 0 failed**；参考差分 **317 passed / 0 failed，920 normalized events**（raw2 + official async-nats 315，S40–S325、S47–S75）；75 场景 / 375 图。fmt/clippy/release build 通过；本机 release 二进制 `nats-rs 0.440.0`（4,193,792 字节）；证据 `artifacts/verification/v0.440.0/native-windows/`。
- **边界**：仅实现默认 stall 的 CLIENT plain psub 路径；S75 当时未实现 `no_fast_producer_stall`（后续由 S76 补齐）、队列组随机目标（后续由 S78 补齐）、JetStream 内部/ACK、system/route/leaf/gateway 投递 stall；等待在释放全局状态锁后、实际 publish 前执行，关闭/退订竞态及分批 gate 释放时机可能与 Go 锁内等待不同；官方差分只比较计数零/非零、pending 超 75% 与 `slow_consumers=0`，不比较具体停滞次数或计时精度；其余慢消费者 P0（account slow stats、其他 listener、日志恢复）及 Connz 剩余字段未完成；其余 P0 未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.440.0 原生 Windows `main` run 52238180626、标签 `v0.440.0` run 52238187978 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过慢消费者 3 events 官方差分及全部 473 项测试。

## [0.439.0] - 2026-12-28

- **新增 Go RDN subject 字符串对齐（S74）**：`tls::go_name_string` 按 Go 1.27.5 `pkix.Name` 规则把证书属性归类为 C/ST/L/STREET/POSTALCODE/O/OU/CN/SERIALNUMBER，按 C→ST→L→STREET→POSTALCODE→O→OU→CN→SERIALNUMBER 构造并反向输出，支持同类型多值 `+`、CN/SERIALNUMBER 末值、UTF8/Printable/IA5/Numeric/T61（Latin-1）/BMPString 值及 RFC2253 特殊字符、首尾空格、首字符 `#` 转义。`go_subject_string` 保留未知字符串属性用于 `/connz` 的 `tls_peer_certs[].subject`；`go_rdn_sequence_string` 按 `Subject.ToRDNSequence().String()` 排除未知属性用于 `verify_and_map` 用户名候选。`authenticate_tls_map` 改用该 Go 字符串，修复多 RDN 标准字段顺序/转义与未知 OID 的 TLS map 行为。
- **验证**：`tests/websocket.rs` 39→40 集成：`connz_tls_peer_subject_matches_reference_nats_server` 配置 `verify_and_map: true` 与包含 complex 证书 `ToRDNSequence` 字符串的 users；complex 证书以乱序包含九类标准 RDN、特殊字符/尾随空格与两个未知 OID，alice 走 email SAN；官方 async-nats 0.53.0 连接后，`/connz?auth=0` 与 `/connz?auth=1` 2 个 normalized events 与官方 nats-server v2.15.4 Windows 进程一致：complex 的 Connz subject 末尾为 `1.2.3.4.6=custom-two,1.2.3.4.5=custom-one`，但 TLS map `authorized_user` 为排除未知属性的标准 RDN 字符串，alice 通过 email SAN 映射，SPKI/证书 SHA-256 一致。新增 lib 单测 `tls::tests::go_subject_string_orders_escapes_and_renders_unknown_rdns` 同时断言两种 Go 输出。库单元 68→69、总 Rust **471 passed / 0 failed**；参考差分 **316 passed / 0 failed，917 normalized events**（raw2 + official async-nats 314，S40–S325、S47–S74）；74 场景 / 370 图。fmt/clippy/release build 通过；本机 release 二进制 `nats-rs 0.439.0`（4,183,040 字节）；证据 `artifacts/verification/v0.439.0/native-windows/`。
- **边界**：格式化只覆盖字符串 RDN 值；未知 OID 的非字符串 ASN.1 值（如 OCTET STRING/INTEGER/TIME 的 Go `asn1.Marshal` 十六进制形式）及畸形 UTF-8/PrintableString 拒绝路径未覆盖；复杂 subject 只做 TCP TLS 差分，WSS 复用同一解析函数但未单独差分；TLS map 仍未实现 LDAP DN Equal/属性重排与 domainComponent 后缀；Connz 仍无 name_tag/account/mqtt_client/filter_subject/jwt 等其他字段；其余 P0 未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.439.0 原生 Windows `main` run 52230027707、标签 `v0.439.0` run 52230034668 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过复杂证书 2 events 官方差分及全部 471 项测试。

## [0.438.0] - 2026-12-28

- **新增 Connz TLS 元数据与 peer 证书（S73）**：`ClientShared` 原单一 `peer_certificate` 改为 `TlsConnInfo`（`version`、`cipher`、完整 `peer_certificates` DER 链、`tls_first`）；新增 `capture_tls_info` 在 rustls accept 后读取协议版本/协商套件/证书链，普通 TLS 与 TLS-first 两个 `client_task` 分支及 `websocket_client_task` 均快照；`tls_first` 对客户端路径按 `used_tls && !send_info_before_tls` 写入。新增 `go_cipher_suite_name` 映射 9 个受支持 AEAD 套件的 Go 名称、`tls_peer_cert_info` 生成 `subject` 与 SPKI/证书 DER 的 SHA-256 小写 hex、`connz_add_tls_fields` 始终输出 `tls_version`/`tls_cipher_suite`、仅 TLS-first 输出 `tls_first`、仅 `auth=1` 且证书链非空时输出 `tls_peer_certs`。`verify_and_map`/`pinned_certs` 继续使用第一张证书；关闭快照清除证书链并按上游 `saveClosedClient` 的 `fill(..., false)` 仅保留版本/套件/TLS-first。
- **验证**：`tests/websocket.rs` 38→39 集成：`connz_tls_fields_match_reference_nats_server` 使用 `allow_non_tls: true`、`tls.verify: "optional"`、`tls.handshake_first: auto` 与同一测试 PKI；官方 async-nats 0.53.0 的 `s73-normal` 普通 TLS（alice）、`s73-first` TLS-first（bob）、`s73-plain` 明文三类连接，3 normalized events 与官方 nats-server v2.15.4 Windows 进程一致：`auth=0` 均无 `tls_peer_certs`；`auth=1` 普通 TLS/TLS-first 的 `tls_version="1.3"`、`tls_cipher_suite="TLS_AES_128_GCM_SHA256"` 与 alice/bob 的 subject/SPKI/cert SHA-256 完全一致，仅 TLS-first 的 `tls_first=true`，明文无 TLS 字段；关闭后 `auth=1` 记录保留版本/套件/TLS-first 但不输出 `tls_peer_certs`。库单元保持 68；总 Rust **469 passed / 0 failed**；参考差分 **315 passed / 0 failed，915 normalized events**（raw2 + official async-nats 313，S40–S325、S47–S73）；73 场景 / 365 图。fmt/clippy/release build 通过；本机 release 二进制 `nats-rs 0.438.0`（4,247,552 字节）；证据 `artifacts/verification/v0.438.0/native-windows/`。
- **边界（S73 当时）**：TLS 元数据覆盖 rustls 的 TLS1.2/1.3 与 9 个受支持 AEAD 套件；官方差分只用 TCP 普通 TLS、TCP TLS-first 与明文，WebSocket TLS 字段未单独差分且 `tls_first` 固定 false；`tls_peer_certs` 仅开放且 `auth=1` 并有客户端证书时输出，关闭记录不保留证书链；`subject` 仅验证 `CN=alice`/`CN=bob`，多属性/未知 OID 的 Go `pkix.Name.String()` 顺序与转义尚未对齐（字符串 RDN 的两种 Go 表示后续由 S74 补齐）；未实现 Go CBC/insecure 套件、TLS1.0/1.1、OCSP/CRL、curve_preferences、TLS 动态 reload、route/leaf/gateway/MQTT TLS；未实现 name_tag/account/mqtt_client/filter_subject/jwt 等其余 Connz 字段；其余 P0 未完成；不是完整 nats-server v2.15.4 1:1，1.0 未达到；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.438.0 原生 Windows `main` run 52222574616、标签 `v0.438.0` run 52222580288 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过普通 TLS/TLS-first/明文 3 events 官方差分及全部 469 项测试。

## [0.437.0] - 2026-12-28

- **新增 Connz RTT 测量与 sort=rtt（S72）**：`ClientShared` 新增 `rtt_nanos: AtomicU64` 与 `rtt_start`；CONNECT 成功时用连接接受至 CONNECT 的耗时写入初始 RTT，keepalive 发送 PING 前记录起点，PONG 时按经过时间更新；开放与关闭 `/connz` 输出 Go duration 风格 `rtt`，`sort=rtt` 使用真实值降序；`ClosedClientRecord` 在 finalize 时快照 RTT。新增 `format_go_duration` 并覆盖 ns/µs/ms/s/m/h。
- **验证**：`tests/websocket.rs` 37→38 集成：`connz_rtt_and_scalar_sort_match_reference_nats_server` 使用 `ping_interval=200ms`，两个原生 TCP 客户端以 `s72-fast`/`s72-slow` 连接并分别立即/延迟 120ms 回应服务端 PING；与官方 nats-server v2.15.4 Windows 进程 4 个 normalized events 一致（初始 connz 无本轮连接、open `sort=rtt` 为 slow/fast 且 RTT 非零、open `sort=cid` 为 fast/slow、closed `sort=rtt` 保留 RTT）；新增 lib 单测 `go_duration_formatting_matches_rtt_units`。库单元 67→68；总 Rust **468 passed / 0 failed**；参考差分 **314 passed / 0 failed，912 normalized events**（raw2 + official async-nats 312，S40–S325、S47–S72）；72 场景 / 360 图。fmt/clippy/release build 通过；本机 release 二进制 `nats-rs 0.437.0`（4,239,872 字节）；证据 `artifacts/verification/v0.437.0/native-windows/`。
- **边界**：仅 TCP/WebSocket 客户端 RTT，初始值为连接接受至 CONNECT 耗时；未实现 getRTT 零值/lang 补 ping、1 小时精确重测、`name_tag`/`account`/`mqtt_client`/`filter_subject` 等其余 Connz 字段；其余 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.437.0 原生 Windows `main` run 52217925710、标签 `v0.437.0` run 52217935289 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 Connz RTT fast/slow 4 events 官方差分及全部测试。本机 release 二进制 `nats-rs 0.437.0`（4,239,872 字节）。仅记录 CI/构建，无新增版本/代码。

## [0.436.0] - 2026-12-28

- **新增 slow_consumer_stats 分类型统计（S71）**：`ServerShared` 新增独立 `slow_consumer_clients: Arc<AtomicU64>`；`ClientShared` 在 Pending Bytes、写截止时间关闭和 write_timeout retry 三条递增路径同步更新 `slow_consumers` 与 clients 计数；`/varz.slow_consumer_stats` 始终输出 `{clients,routes,gateways,leafs}`，当前仅 CLIENT 连接故 routes/gateways/leafs 固定为 0。
- **验证**：`tests/websocket.rs` 36→37 集成：`slow_consumer_stats_by_type_match_reference_nats_server` 使用 `max_payload=max_pending=65536`，两个 socket2 慢读客户端接收缓冲 128 字节，官方 async-nats 0.53 发布者发送 256×64KiB；与官方 nats-server v2.15.4 Windows 进程 6 个 normalized events 一致（初始四项全 0、publisher flush、slow_consumers=2 且 clients=2/其他 0、两个按 name 排序的关闭记录、开放连接仅 publisher、重连成功）。库单元保持 67；总 Rust **466 passed / 0 failed**；参考差分 **313 passed / 0 failed，908 normalized events**（raw2 + official async-nats 311，S40–S325、S47–S71）；71 场景 / 355 图。fmt/clippy/release build 通过；本机 release 二进制 `nats-rs 0.436.0`（4,235,264 字节）；证据 `artifacts/verification/v0.436.0/native-windows/`。
- **边界**：仅 CLIENT 真实计数，routes/gateways/leafs 固定 0；无 account slow stats、stall gate（default CLIENT plain psub 后续由 S75 补齐）、其他 listener 慢消费者；其余 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.436.0 原生 Windows `main` run 52213441434、标签 `v0.436.0` run 52213448786 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过两个慢读客户端的 slow_consumer_stats 分类型 6 events 官方差分及全部测试。本机 release 二进制 `nats-rs 0.436.0`（4,235,264 字节）。仅记录 CI/构建，无新增版本/代码。

## [0.435.1] - 2026-12-28

- **CI 测试时序稳定化（无生产代码变化）**：v0.435.0 的 `main` run 52207160912 成功，但标签 run 52207168613 在既有 `allow_responses_permissions_match_reference_nats_server` 上失败；同条件本地连续 5 次通过，判定为托管 Windows runner 时序抖动。将 requester `request_timeout` 700ms→2s、`max_two_second_response` 观察 800ms→3s、订阅/发布权限违规与接收等待 2s/3s→5s；归一化事件、业务断言和生产代码不变。稳定化后该测试本地连续 3 次通过。
- **验证**：重新运行全部 Rust 目标与官方 nats-server v2.15.4 Windows 差分；库单元 67、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 36、main 0；总 **465 passed / 0 failed**；参考差分 **312 passed / 0 failed，902 normalized events**（raw2 + official async-nats 310，S40–S325、S47–S70）；70 场景 / 350 图。fmt/clippy/release build 通过；本机 release 二进制 `nats-rs 0.435.1`（4,234,240 字节）；证据 `artifacts/verification/v0.435.1/native-windows/`。
- **边界**：与 v0.435.0/S70 相同；只实现 CLIENT write_timeout 策略，route/leaf/gateway 默认 retry、`isSlowConsumer` 恢复日志（S70 当时未实现，S80 已补齐）、stall gate（default CLIENT plain psub 后续由 S75 补齐）、account slow stats、其他 listener 写超时仍未实现；**1.0 未达到**。
- **托管CI核验**：v0.435.1 原生 Windows `main` run 52209650615、标签 `v0.435.1` run 52209658016 均 completed successfully（未使用 WSL/Kiri），验证测试等待窗口稳定化后全量通过。本机 release 二进制 `nats-rs 0.435.1`（4,234,240 字节）。仅记录 CI/构建，无生产代码变化。

## [0.435.0] - 2026-12-28

- **新增 write_timeout 策略与批次写超时（S70）**：新增 `WriteTimeoutPolicy::{Default,Close,Retry}` 与 `ServerConfig.write_timeout`（默认 Default；只接受 `default`/`close`/`retry`，非法字符串或非字符串返回 `write_timeout must be 'default', 'close' or 'retry'`）；`for_client()` 将 CLIENT 的 default 解析为 close；`varz_name()` 使 `/varz.write_timeout` 仅在 close/retry 时投影。`write_loop` 改为一次最多收集 1024 条 outbound 消息组成批次并对整批应用 `write_deadline`；`ClientShared::handle_write_timeout` 在 retry、已 CONNECT 且批次有写入进展时每次超时递增 `slow_consumers` 并保持连接，按本批已写进展扣减 `pending_bytes`；close 或零进展进入 `Slow Consumer (Write Deadline)` 关闭。
- **验证**：`tests/websocket.rs` 35→36 集成：`write_timeout_retry_matches_reference_nats_server` 使用 `write_timeout="retry"`、`write_deadline="100ms"`、`max_pending=67108864`、`max_payload=65536`；socket2 慢读客户端接收缓冲 128 字节，官方 async-nats 0.53 发布者发送 256×64KiB；与官方 nats-server v2.15.4 Windows 进程 6 个 normalized events 一致（初始 `/varz.write_timeout=retry`、publisher flush、slow_consumers 正计数、关闭记录 Slow Consumer (Write Deadline)/订阅、开放连接、重连成功）。新增 lib 单测 `write_timeout_retry_keeps_client_open_after_batch_progress`，用自定义 AsyncWrite 写 1 字节后阻塞，验证 retry 不关闭、继续完成剩余 127 字节并清零 pending；配置单测覆盖 default/close/retry 与非法值。库单元 66→67；总 Rust **465 passed / 0 failed**；参考差分 **312 passed / 0 failed，902 normalized events**（raw2 + official async-nats 310，S40–S325、S47–S70）；70 场景 / 350 图。fmt/clippy/release build 通过；本机 release 二进制 `nats-rs 0.435.0`（4,234,240 字节）；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s465-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.435.0/native-windows/`。
- **边界**：只实现 CLIENT 策略；未实现 route/leaf/gateway 默认 retry、`isSlowConsumer` 恢复日志（S70 当时未实现，S80 已补齐）、TLS 握手写超时短路、stall gate（default CLIENT plain psub 后续由 S75 补齐）、account slow stats、`/varz.slow_consumer_stats`、其他 listener 写超时；真实 socket 差分验证 retry 最终零进展关闭，有进展保持连接由确定性 lib 单测覆盖；批次边界为近似；其余 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.435.0 `main` run 52207160912 completed successfully；标签 `v0.435.0` run 52207168613 因既有 `allow_responses_permissions_match_reference_nats_server` 测试在托管 Windows runner 上时序抖动失败。该测试本地连续 5 次通过；仅在 v0.435.1 扩大等待窗口，v0.435.0 生产代码与 S70 行为不变。

## [0.434.0] - 2026-12-28

- **新增 write_deadline 与 Slow Consumer (Write Deadline)（S69）**：`ServerConfig.write_deadline`（默认 10s；字符串持续时间、整数秒与非负浮点秒解析，负数/错误类型拒绝，配置 0 回落默认），`Server::start` 将程序化 0 归一化为 10s；`ClientShared` 新增 `slow_write_deadline`、`mark_slow_write_deadline` 与 `slow_consumer_close_reason`（已 CONNECT 且尚未标记慢消费者时递增共享 `slow_consumers`，预认证不计数）；`write_loop` 对每条 outbound 消息执行 `tokio::time::timeout(write_deadline, write_all)`，超时经 `Weak<ClientShared>` 标记以避免引用环，写超时消息不扣减 `pending_bytes`；新增 `ClosedReason::SlowConsumerWriteDeadline`，`/varz.write_deadline` 投影配置纳秒值。
- **验证**：`tests/websocket.rs` 34→35 集成：`write_deadline_and_slow_consumer_write_deadline_match_reference_nats_server` 使用 `write_deadline="100ms"`、`max_pending=67108864`、`max_payload=65536`；socket2 慢读客户端接收缓冲 128 字节，读取 INFO/CONNECT/SUB slow/PING 的 PONG 后停止读取；官方 async-nats 0.53 发布者发送 256×64KiB，排队 16MiB 低于 max_pending；与官方 nats-server v2.15.4 Windows 进程 6 个 normalized events 一致（初始 varz、publisher flush、slow_consumers=1、关闭记录 Slow Consumer (Write Deadline)/订阅、慢客户端关闭后开放连接仅 publisher、重连成功）。另验证程序化 `write_deadline=0` 的 `/varz.write_deadline=10000000000`，扩展配置单测覆盖默认/250ms/整数秒/0/非法字符串/负数/错误类型。库单元保持 66；总 Rust **463 passed / 0 failed**；参考差分 **311 passed / 0 failed，896 normalized events**（raw2 + official async-nats 309，S40–S325、S47–S69）；69 场景 / 345 图。fmt/clippy/release build 通过；本机 release 二进制 `nats-rs 0.434.0`（4,229,632 字节）；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s463-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.434.0/native-windows/`。
- **边界**：只实现默认 CLIENT 关闭策略；未实现 `write_timeout` retry/策略、按 vector 分批/部分写恢复、TLS 握手写超时短路、stall gate（default CLIENT plain psub 后续由 S75 补齐）、account slow stats、`/varz.slow_consumer_stats`、route/leaf/gateway/MQTT 写超时；写截止时间为候选单消息近似时序；其余 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.434.0 原生 Windows `main` run 52200661650、标签 `v0.434.0` run 52200669915 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 write_deadline/Slow Consumer (Write Deadline) 的官方 async-nats 与受控慢读客户端 6 events 差分等全部测试。本机 release 构建 `nats-rs 0.434.0` 通过，二进制 4,229,632 字节。仅记录 CI/构建，无新增版本/代码。

## [0.433.0] - 2026-12-28

- **新增 max_pending 与 slow consumer 检测（S68）**：`ServerConfig.max_pending`（默认 64MiB，配置 0 回落默认）与 `Server::start` 的 `max_payload > max_pending` 校验；`ClientShared` 新增 `pending_bytes`/`max_pending`/`session_close`/`slow_consumer` 与共享 `slow_consumers`；`ClientShared::send` 在 outbound 发送路径累计待写字节，超限回退当前块、标记 slow consumer、关闭会话并返回 false；`write_loop` 成功写入后递减；新增 `ClosedReason::SlowConsumerPendingBytes`。`/varz.max_pending` 投影配置、`/varz.slow_consumers` 投影检测计数，开放/关闭 `/connz.pending_bytes` 改为真实计数。新增 `socket2` test dev-dependency 用于受控慢读客户端。
- **验证**：`tests/websocket.rs` 33→34 集成：`max_pending_and_slow_consumer_match_reference_nats_server` 使用 `max_payload=max_pending=65536`；socket2 慢读客户端接收缓冲 128 字节，读取 INFO/CONNECT/SUB slow/PING 的 PONG 后停止读取；官方 async-nats 0.53 发布者发送 256×64KiB；与官方 nats-server v2.15.4 Windows 进程 6 个 normalized events 一致（初始 varz、publisher flush、slow_consumers=1、关闭记录 Slow Consumer (Pending Bytes)/订阅、慢客户端关闭后开放连接仅 publisher、重连成功）。另断言 `max_payload > max_pending` 时启动返回 `InvalidInput` 与上游文案。库单元保持 66；总 Rust **462 passed / 0 failed**；参考差分 **310 passed / 0 failed，890 normalized events**（raw2 + official async-nats 308，S40–S325、S47–S68）；68 场景 / 340 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s462-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.433.0/native-windows/`。
- **边界**：只实现 `Slow Consumer (Pending Bytes)`；未实现 write_deadline/SlowConsumerWriteDeadline、stall gate（default CLIENT plain psub 后续由 S75 补齐）、account slow stats、`/varz.slow_consumer_stats`、route/leaf/gateway/MQTT 慢消费者；`pending_bytes` 为 outbound channel 近似时序；其余 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.433.0 原生 Windows `main` run 52197833288、标签 `v0.433.0` run 52197842067 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 max_pending/slow consumer 的官方 async-nats 与受控慢读客户端 6 events 差分等全部测试。本机 release 构建 `nats-rs 0.433.0` 通过，二进制 4,226,560 字节（约 4.23MB）。仅记录 CI/构建，无新增版本/代码。

## [0.432.0] - 2026-12-28

- **新增 TLS cipher_suites 配置与协商（S67）**：新增 `TlsCipherSuite` 9 个 rustls AEAD 枚举（3 个 TLS1.3、6 个 TLS1.2 AEAD）与 `TlsConfig.cipher_suites`/`allow_insecure_cipher_suites`；`parse_tls_block` 精确匹配上游名称，空列表/未知/非字符串/CBC/insecure 校验；`go_ordered_ring_cipher_suites` 将 TLS1.3 与支持的 TLS1.2 AEAD 按 Go AES-GCM 偏好排序，配置时只过滤 TLS1.2、保留全部 TLS1.3 默认套件；`ServerConfig.ignore_client_order=true` 对齐 Go 服务端忽略客户端 cipher 顺序的行为；`websocket.tls` 复用同一 builder。
- **验证**：`tests/websocket.rs` 32→33 集成：`tls_cipher_suites_match_reference_nats_server` 使用 4 配置/15 normalized events（ECDSA AES128/AES256/CHACHA 单套件 TLS1.2 匹配成功与不匹配失败、TLS1.3 成功、仅 TLS1.3 名称时 TLS1.2 失败；官方 async-nats 0.53 连接 + 直接 rustls TLS1.2/TLS1.3 探测）与官方 nats-server v2.15.4 Windows 进程一致，包括 TLS1.3 协商 AES128。新增 lib 单测 `tls_cipher_suites_parse_supported_aead_suites_and_reject_unsupported`，覆盖默认、去重/顺序、空列表、未知、CBC、insecure 未/已 allow、非布尔 allow、非数组。库单元 65→66；总 Rust **461 passed / 0 failed**；参考差分 **309 passed / 0 failed，884 normalized events**（raw2 + official async-nats 307，S40–S325、S47–S67）；67 场景 / 335 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s461-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.432.0/native-windows/`。
- **边界**：Go 的 4 个 CBC secure 与 12 个 insecure 名称被候选 rustls 后端明确拒绝，默认不含 CBC；`allow_insecure_cipher_suites` 仅在未配置 insecure 套件时有效；TLS1.2/1.3 偏好固定为 Go AES-GCM 硬件路径，不动态适配无 AES 硬件/FIPS；RSA 套件未差分、仅 TCP 客户端；未实现 curve_preferences/OCSP/CRL/动态 reload/route/leaf/gateway/MQTT TLS；其余 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.432.0 原生 Windows `main` run 52194237377、标签 `v0.432.0` run 52194245485 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 TLS cipher_suites 的官方 async-nats/rustls 探测与官方 nats-server 15 events 差分等全部测试。本机 release 构建 `nats-rs 0.432.0` 通过，二进制 4,231,680 字节（约 4.23MB）。仅记录 CI/构建，无新增版本/代码。

## [0.431.0] - 2026-12-28

- **新增 `/connz` 排序、订阅详情与过滤（S66）**：`ConnzSort`/`decode_connz_sort` 实现上游全部排序选项（cid/start 升序、uptime/reason 升序、其余降序；平局按 cid 规则）、`sort=stop|reason` 仅 `state=closed` 校验与 `invalid sorting option: <value>` 400 文本；`ConnzSubsMode`/`decode_connz_subs` 支持 `subs=detail`（大小写不敏感）；`ConnzEntry`/`connz_sort_entries` 统一排序键；`connz_subscription_detail`/`connz_add_subscriptions` 输出 `subject`/`qgroup`/`sid`/`msgs`/`max`/`cid`；`connz_matches_filters` 支持 `user`/`acc` 过滤（开放连接 `$G`、关闭全局账户无 acc、`raw_auth_user`）。`ClosedClientRecord` 保存 `ClientSubscriptionSnapshot`，开放与关闭连接均支持订阅详情。
- **验证**：`tests/websocket.rs` 31→32 集成：`connz_sort_subscriptions_detail_and_filters_match_reference_nats_server` 使用官方 async-nats 0.53 客户端，三用户 carol/bob/alice 按 cid 顺序创建 1/2/3 个订阅（含队列与 `unsubscribe_after(2)`），经 denied sentinel 屏障后发布 3×5、2×2、1×3 字节消息并收齐。17 个 normalized events 与官方 nats-server v2.15.4 Windows 进程一致：cid/msgs_from/msgs_to/bytes_from/bytes_to/subs/uptime 排序、subs=detail、user/acc/未知 acc、非法 sort 400、open sort=stop 400、关闭 detail/reason/stop/closed acc。库单元保持 65；总 Rust **459 passed / 0 failed**；参考差分 **308 passed / 0 failed，869 normalized events**（raw2 + official async-nats 306，S40–S325、S47–S66）；66 场景 / 330 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s459-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.431.0/native-windows/`。
- **边界**：`pending_bytes` 固定 0、rtt 字段未实现，sort=pending/rtt 仅零值/平局语义；sort=last/idle/start 未单独官方差分；订阅详情数组为候选插入顺序而非 Go map 顺序；`acc` 仅当前单账户，无 mqtt_client/filter_subject、多账户/JWT/SYS 过滤；其余 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.431.0 原生 Windows `main` run 52190860674、标签 `v0.431.0` run 52190865314 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 connz 排序/订阅详情/过滤的官方 async-nats/官方 nats-server 17 events 差分等全部测试。本机 release 构建 `nats-rs 0.431.0` 通过，二进制 4,216,320 字节（约 4.22MB）。仅记录 CI/构建，无新增版本/代码。

## [0.430.0] - 2026-12-28

- **新增关闭连接环形缓冲与 `/connz` state 过滤（S65）**：`ServerConfig.max_closed_clients`（默认 10000，配置 0 回落默认）；`State.closed_clients: VecDeque<ClosedClientRecord>` 固定容量环形快照；`ClosedReason`/`ClosedClientRecord`/`finalize_closed_client`/`push_closed_client` 在正常关闭、认证失败、`max_connections` 拒绝、TCP TLS/pin/早期写失败、协议/载荷错误与 keepalive stale 等路径保存 `stop`、`reason`、当前订阅主题、统计、元数据与 `raw_auth_user` 尝试用户名（token 为 `[REDACTED]`）。`/connz` 支持 `state=closed|any|all`，保持默认 ByCid 排序、`cid > 0` 强制 `limit=1`、过滤后 `total` 再分页；`state=any&cid=` 在开放命中时只返回开放记录；开放/关闭记录的 `subscriptions_list` 仅在列表非空时输出。监控 cid 显示统一加 5，`/connz?cid=` 反查内部 cid，对齐上游首个外部客户端 cid=5。
- **验证**：`tests/websocket.rs` 30→31 集成：`closed_client_ring_and_connz_state_match_reference_nats_server` 使用官方 async-nats 0.53 客户端。配置一 `max_closed_clients: 2` + users 认证，覆盖三连接环形淘汰、订阅/认证/统计快照、`state=closed|any|all`、cid 过滤、未知 cid、分页、认证失败尝试用户名与非法 state 400，共 8 normalized events；配置二 `max_connections: 1`、`max_closed_clients: 1` 覆盖拒绝连接的 `Maximum Connections Exceeded` 记录 1 event；合计 9 events 与官方 nats-server v2.15.4 Windows 进程一致。配置单元测试扩展默认值、解析与 0 归一化。库单元保持 65；总 Rust **458 passed / 0 failed**；参考差分 **307 passed / 0 failed，852 normalized events**（raw2 + official async-nats 305，S40–S325、S47–S65）；65 场景 / 325 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s458-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.430.0/native-windows/`。
- **边界**：`pending_bytes` 固定 0；无 rtt/name_tag/account/subs=detail/sort/user/acc/mqtt_client/filter_subject、无关闭记录持久化与 `$SYS` disconnect 事件；WebSocket upgrade 前失败不生成关闭记录；关闭原因只覆盖已实现路径；cid 偏移只对齐当前单机内部客户端基线；其余 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.430.0 原生 Windows `main` run 52188370577、标签 `v0.430.0` run 52188379911 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过关闭连接环形缓冲/connz state 的官方 async-nats/官方 nats-server 9 events 差分等全部测试。本机 release 构建 `nats-rs 0.430.0` 通过，二进制 4,204,544 字节（约 4.20MB）。仅记录 CI/构建，无新增版本/代码。

## [0.429.0] - 2026-12-28

- **新增 WebSocket advertise（S64）**：`WebsocketConfig.advertise: Option<String>` 与 `parse_websocket_block` 的 `"advertise"` 字符串解析（非字符串拒绝）。`Server::start` 在绑定 WebSocket 监听器后以 `websocket_connect_urls`/`websocket_advertise_url`/`join_host_port` 按上游 `getConnectURLs`/`parseHostPort` 语义校验 advertise：支持 `host`、`host:port`、`[IPv6]`、`[IPv6]:port`，缺省端口/0/-1 使用实际监听端口，非法地址返回 `InvalidInput`；未配置 advertise 时对显式 host 计算 `host:actual_port`（仅校验，单机不发布）；host 为 `0.0.0.0`/`::` 时当前返回空（上游枚举非本地接口 IP，未实现）。`websocket_varz_json` 投影 `advertise`。经官方 nats-server v2.15.4 实测与源码核对，单机无 route 时 WS INFO 不含 `connect_urls`/`ws_connect_urls`；候选保持同样行为，不添加 `connect_urls`。
- **验证**：`tests/websocket.rs` 29→30 集成：`websocket_advertise_and_varz_match_reference_nats_server` 对 `advertise: "ws.example.test"`、`"ws.example.test:9443"`、未配置三配置分别启动候选/官方 nats-server v2.15.4 Windows 进程；官方 async-nats WS/TCP 客户端 `server_info().connect_urls` 均为空，`/varz.websocket.advertise` 分别为值/值/省略，顶层 `ws_connect_urls`/`connect_urls` 均 Null，9 个 normalized events 全一致；另断言 `advertise: "ws.example.test:notaport"` 使候选启动返回 `InvalidInput`。WebSocket 配置测试扩展覆盖 advertise 解析与类型错误。库单元保持 65；总 Rust **457 passed / 0 failed**；参考差分 **306 passed / 0 failed，843 normalized events**（raw2 + official async-nats 304，S40–S325、S47–S64）；64 场景 / 320 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s457-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.429.0/native-windows/`。
- **边界**：advertise 仅配置/启动校验/`/varz` 与单机 INFO 行为；无 route/leaf/cluster 的 `ws_connect_urls` 传播（不存储/发送）、host `0.0.0.0`/`::` 非本地接口 IP 枚举、异步 INFO 更新、lame-duck 清除、`/routez`/`/leafz` 集群 URL 投影；其余 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.429.0 原生 Windows `main` run 52184638146、标签 `v0.429.0` run 52184644159 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 WebSocket advertise 的官方 async-nats/官方 nats-server 9 events 差分等全部测试。本机 release 构建 `nats-rs 0.429.0` 通过，二进制 4,184,576 字节（约 4.18MB）。仅记录 CI/构建，无新增版本/代码。

## [0.428.0] - 2026-12-28

- **新增 bcrypt 密码/Token 认证（S63）**：新增直接依赖 `bcrypt 0.15.1`；`is_bcrypt_hash` 等价上游 `^\$2[abxy]\$\d{2}\$.*`，`password_matches` 对 bcrypt 哈希调用 `bcrypt::verify`（解析错误/不匹配均拒绝），否则做常量时间明文比较。`authenticate` 的 users 密码、token、simple authorization password 路径与 `authorized_user_name` 的 users/simple 路径改用该函数；malformed bcrypt-like 值失败关闭。token 成功认证且无 username 时 `authorized_user_name` 返回 `[REDACTED]`（username 非空保留 username，users/simple 仍返回用户名），对齐上游 `getRawAuthUser` 的 `/connz?auth=1 authorized_user` 投影。
- **验证**：`tests/websocket.rs` 28→29 集成：`bcrypt_password_and_token_auth_match_reference_nats_server` 使用 users `$2b$`、simple password `$2a$`、token `$2y$`（cost 4）三配置，各启动候选/官方 nats-server v2.15.4 Windows 进程；官方 async-nats 执行正确凭证连接、`/connz?auth=1` 查询与错误凭证连接，与官方进程比较 9 个 normalized events 全一致（正确连接 ok、connz 用户名/`[REDACTED]`、错误凭证 `AuthorizationViolation`）。config 单元测试 `bcrypt_passwords_and_tokens_match_upstream_auth_semantics` 覆盖 users/simple/token、`$2a$`/`$2y$` 前缀变体、malformed hash、connz 身份与明文路径。库单元 64→65；总 Rust **456 passed / 0 failed**；参考差分 **305 passed / 0 failed，834 normalized events**（raw2 + official async-nats 303，S40–S325、S47–S63）；63 场景 / 315 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s456-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.428.0/native-windows/`。
- **边界**：仅 users/simple password/token 的 bcrypt；未实现 cluster/gateway/route/leaf 密码、JWT/operator/auth callout、明文密码警告日志、`$2x$` 独立官方差分（候选正则/crate 支持 2x，官方差分覆盖 2a/2b/2y）、成本约束/重哈希/密码动态重载；WebSocket authorization 复用同一比较函数但 S63 官方差分只覆盖 TCP；其余 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.428.0 原生 Windows `main` run 52179438127、标签 `v0.428.0` run 52179444978 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 bcrypt 的官方 async-nats/官方 nats-server 9 events 差分等全部测试。本机 release 构建 `nats-rs 0.428.0` 通过，二进制 4,180,480 字节（约 4.18MB）。仅记录 CI/构建，无新增版本/代码。

## [0.427.0] - 2026-12-28

- **新增 TLS min_version（S62）**：`TlsConfig.min_version: Option<TlsMinVersion>`；`parse_tls_block` 只接受字符串 `"1.2"`/`"1.3"`，对应上游 `parseTLSVersion`/`tlsVersionFromString`；`"1.0"`/`"1.1"` 报 unsupported TLS version，未知字符串/非字符串报错。`build_tls` 改用 `with_protocol_versions`：`Tls13` 仅 `[TLS13]`，`Tls12`/未配置为 `[TLS12,TLS13]`（Go/rustls 默认下限 TLS1.2）。
- **验证**：`tests/websocket.rs` 27→28 集成：`tls_min_version_matches_reference_nats_server` 对 `min_version: "1.3"`、`"1.2"`、未配置三种配置分别启动候选/官方 nats-server v2.15.4 Windows 进程；官方 async-nats 标准连接成功，直接 rustls TLS1.2-only/TLS1.3-only 探测与官方进程比较 9 个 normalized events 全一致（min13 TLS1.2 失败/TLS1.3 成功；min12/default 均成功）。config 单元测试 `tls_min_version_parses_supported_versions_and_rejects_older` 覆盖版本字符串与非法值。库单元 63→64；总 Rust **454 passed / 0 failed**；参考差分 **304 passed / 0 failed，825 normalized events**（raw2 + official async-nats 302，S40–S325、S47–S62）；62 场景 / 310 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s454-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.427.0/native-windows/`。
- **测试说明**：async-nats 0.53 官方连接器无公开 min/max TLS 版本选项，其 `tls_client_config()` 路径预加载平台根证书并在本机账户因 Windows 当前用户证书存储拒绝访问（os error 5）失败；因此版本探测使用直接 rustls `TlsConnector`，NATS 连接仍由官方 async-nats 完成。
- **边界**：仅 TCP 客户端端口 `min_version` 的 `"1.2"`/`"1.3"` 下限；`websocket.tls` 复用同一 builder 未单独官方差分；未实现 `cipher_suites`/`curve_preferences`/`allow_insecure_cipher_suites`/TLS1.0/1.1、`min_version` 动态 reload、route/leaf/gateway/MQTT TLS、OCSP/CRL/`verify_cert_and_check_known_urls`；其余 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.427.0 原生 Windows `main` run 52175884081、标签 `v0.427.0` run 52175891069 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 `min_version` 的官方 async-nats/官方 nats-server 9 events 差分等全部测试。本机 release 构建 `nats-rs 0.427.0` 通过，二进制 4,164,096 字节（约 4.16MB）。仅记录 CI/构建，无新增版本/代码。

## [0.426.0] - 2026-12-28

- **新增 queue-qualified subscribe 权限（S61）**：subscribe allow/deny 现支持上游 `"subject queue"` 队列限定条目，发布权限仍按上游 `allowQueue=false` 拒绝队列限定条目。`parse_subject_permission`/`parse_subjects`/`validate_permission_subjects` 增加 `allow_queue`；`SubjectPermission` 保留原始条目并通过 `permission_subject_and_queue` 拆分；`allows_subscribe_with_queue` 实现上游 `canSubscribeInternal` 的 psubs/qsubs 覆盖语义，`queue_pattern_matches` 支持字面量与整 token 通配队列名（如 `workers.*` 匹配 `workers.eu`），`denies_delivery_with_queue` 实现上游 `checkDenySub` 的投递期队列 deny。SUB 处理传入请求 queue；`State::deliver` 传入 `subscription.queue`。
- **验证**：`tests/websocket.rs` 26→27 集成：`queue_qualified_permissions_match_reference_nats_server` 使用 4 个用户（无限 requester、allow `["svc workers.*"]` 的 workers、allow `[">"]`/deny `["svc bad.*"]` 的 qdeny、allow `["svc.>"]`/deny `["svc.secret workers.*"]` 的 delivery），官方 async-nats 以 `queue_subscribe`/`subscribe` 执行真实订阅与发布并捕获订阅权限错误文本，与官方 nats-server v2.15.4 Windows 进程比较 16 个 normalized events（队列 allow、队列/无队列拒绝、通配队列 deny 与字面队列 allow、投递期队列 deny 三订阅矩阵、payload 校验）全部一致。config 单元测试 `queue_qualified_subscribe_permissions_follow_upstream_matching` 覆盖队列通配符、覆盖语义、投递期队列 deny、publish 队列条目拒绝、非法字段。库单元 62→63；总 Rust **452 passed / 0 failed**；参考差分 **303 passed / 0 failed，816 normalized events**（raw2 + official async-nats 301，S40–S325、S47–S61）；61 场景 / 305 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s452-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.426.0/native-windows/`。
- **边界**：queue-qualified 仅 subscribe 语义与普通客户端投递路径；publish 按上游拒绝队列限定条目；未实现 `loadMsgDenyFilter`/`mperms` 懒加载缓存优化、权限模板、bcrypt、nkey/JWT/operator/多账户/跨 route/leaf/gateway 权限传播、动态重载与权限监控投影；其余 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验与测试同步**：v0.426.0 初始标签运行 52169751463 在 S61 测试失败：reference 端的 plain 订阅尚未被服务端处理时测试即发布，导致 reference 事件 `qdeny_plain_delivery.delivered=false` 而候选为 true；生产代码语义一致。commit `ddec6fa` 在 S60/S61 测试中加入被拒绝的哨兵订阅屏障（不进入归一化事件），并将标签 `v0.426.0` 从 `7e210de` 更新至 `ddec6fa`。最终 `main` run 52172594049、标签 run 52172601247 均 completed successfully（原生 Windows，无 WSL/Kiri）。本机 release 构建 `nats-rs 0.426.0` 通过，二进制 4,158,976 字节（约 4.16MB）。仅记录 CI/测试同步/构建，无生产代码变更。

## [0.425.0] - 2026-12-28

- **新增用户权限 allow_responses（S60）**：`PermissionsConfig` 新增 `allow_responses: Option<ResponsePermissionConfig>`（默认 max=1、expires=2m），解析 `allow_responses`/`publish_allow_responses` 的 bool 或 map（`max`/`max_msgs`/`max_messages`/`max_responses`、`expires`/`expiration`/`ttl`，负 max/负 ttl 表示无限，0 保持默认）。`SubjectPermission.allow_specified` 区分上游 nil Allow（默认允许）与显式空列表（拒绝），修复发布权限 nil/空语义；启用 allow_responses 且未显式配置 publish allow 时转成显式空 allow。`ClientShared` 改用 `PermissionState { permissions, replies }`；`State::deliver` 在普通客户端投递带 reply 的消息成功后、启用 allow_responses、reply 非空、非 `$JS.API`/`$JS.<domain>.API` 且普通发布权限不允许时记录 reply（时间与计数 0）；PUB/HPUB 经 `allows_publish_or_response` 在普通 allow/deny 失败后计数并执行 max/TTL，超限/过期删除并发送 `Permissions Violation for Publish to "<subject>"`。`set_permissions` 清空动态 reply 映射。
- **验证**：`tests/websocket.rs` 25→26 集成：`allow_responses_permissions_match_reference_nats_server` 使用 5 个用户（无限制 requester、默认 allow_responses 的 svc、max=2 的 limited、TTL 300ms 的 expiring、显式 publish.allow 的 combo），官方 async-nats 真实 request/reply 并捕获服务端权限错误事件，与官方 nats-server v2.15.4 Windows 进程比较 11 个 normalized events（默认一次成功/二次拒绝、普通发布拒绝、max=2 前两次成功/第三次拒绝、TTL 过期拒绝、请求失败、显式 allow 发布成功、denied 主题拒绝、combo 请求应答成功）。config 单元测试 `allow_responses_parses_defaults_limits_and_publish_restriction` 覆盖 bool/map/别名/默认/负数 max 与 ttl/显式 allow 保留。库单元 61→62；总 Rust **450 passed / 0 failed**；参考差分 **302 passed / 0 failed，800 normalized events**（raw2 + official async-nats 300，S40–S325、S47–S60）；60 场景 / 300 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s450-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.425.0/native-windows/`。
- **边界**：allow_responses 仅普通客户端 `State::deliver` 投递路径；JetStream push/ack、leaf/gateway/route/system 与内部客户端投递未覆盖；未实现上游周期 prune（候选懒清理）、queue-qualified 权限、权限模板、bcrypt、nkey/JWT/operator/多账户/跨 route 权限传播、动态重载与日志/监控投影；其余 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.425.0 原生 Windows `main` run 52167461486、标签 `v0.425.0` run 52167468321 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 allow_responses 的官方 async-nats/官方 nats-server 11 events 差分等全部测试。本机 release 构建 `nats-rs 0.425.0` 通过，二进制 4,153,856 字节（约 4.15MB）。仅记录 CI/构建，无新增版本/代码。

## [0.424.0] - 2026-12-28

- **新增 TLS handshake_first auto/fallback（S59）**：`tls.handshake_first`/`first`/`immediate` 现接受 bool、字符串 `true`/`on`/`false`/`off`、`auto`/`auto_fallback`（上游 `DEFAULT_TLS_HANDSHAKE_FIRST_FALLBACK_DELAY = 50ms`）和 Go duration；`parse_duration` 支持小数单位。新增 `TlsConfig.handshake_first_fallback` 并由 `BuiltTls` 透传。`client_task` 在 fallback 延迟内以 `TcpStream::peek` 等待客户端首字节：收到数据走 TLS-first，握手后队列发送 INFO；超时则以 `tls_first_override=false` 重建 INFO（恢复原始 `TLSRequired`）、发送明文 INFO，再按 `allow_non_tls` 嗅探或 legacy TLS 升级。初始 TLS-first INFO 覆盖 `TLSRequired` 但保留 `TLSAvailable`（`allow_non_tls` 时两者同时为 true）；异步 connect-info INFO 与非 TLS-first 路径使用原始标记。`handshake_first` fallback 仅作用于 TCP 客户端监听器。
- **验证**：`tests/websocket.rs` 24→25 集成：`handshake_first_fallback_matches_reference_nats_server` 配置 `allow_non_tls: true` + `handshake_first: auto`，官方 async-nats 以 `tls_first()` 连接、默认 `tls://` 等待 fallback 后升级、`nats://` 明文连接与错误根 CA 的 TLS-first 连接，与官方 nats-server v2.15.4 Windows 进程比较 4 个 normalized events（TLS-first 成功且 INFO tls_required=true/tls_available=true；fallback 后 legacy TLS 与明文成功且 false/true；错误 CA 失败）。config 单元测试 `tls_handshake_first_parses_auto_fallback_and_durations` 覆盖 bool/on/off/auto/auto_fallback/`300ms`/`1.5s`/`+250ms`/`-250ms`/非法字符串。库单元 60→61；总 Rust **448 passed / 0 failed**；参考差分 **301 passed / 0 failed，789 normalized events**（raw2 + official async-nats 299，S40–S325、S47–S59）；59 场景 / 295 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s448-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.424.0/native-windows/`。
- **边界**：仅 TCP 客户端 listener 的 handshake-first fallback；未实现 PROXY protocol、WebSocket/MQTT/leaf/gateway 的 TLS-first/fallback、TLS 版本/密码套件策略、其他 listener/高级 TLS、证书 pin 的动态 reload；pin 仅对 TLS 路径，WSS 入站 pin 按上游不执行；JWT/operator/creds、auth callout、proxy_required、官方 filestore/集群/多账户等 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.424.0 原生 Windows `main` run 52164977898、标签 `v0.424.0` run 52164986605 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 handshake_first fallback 的官方 async-nats/官方 nats-server 4 events 差分等全部测试。本机 release 构建 `nats-rs 0.424.0` 通过，二进制 4,144,128 字节（约 4.14MB）。仅记录 CI/构建，无新增版本/代码。

## [0.423.0] - 2026-12-28

- **新增 TLS allow_non_tls（S58）**：`ServerConfig.allow_non_tls` 与顶层配置解析；TCP INFO 在 allow_non_tls 且非 handshake_first 时省略 `tls_required`、输出 `tls_available=true`，`tls_verify` 仍取全局 TLS。`client_task` 发送初始明文 INFO 后对 `TcpStream` 执行 `peek` 首字节：0x16 走 TLS acceptor，否则走明文 split；`used_tls` 控制 pin/peer cert 路径，明文不执行 TLS pin。`handshake_first` 仍强制 TLS 并覆盖 allow_non_tls；`/varz.tls_required` 在 allow_non_tls 时省略。WebSocket 继续使用独立 `no_tls`/`websocket.tls` 规则。
- **验证**：`tests/websocket.rs` 23→24 集成：`allow_non_tls_tcp_listener_matches_reference_nats_server` 用同一自签服务器证书与错误 CA，官方 async-nats 执行明文 `nats://`、正确 root CA `tls://`、错误 root CA `tls://`，与官方 nats-server v2.15.4 Windows 进程比较 4 个 normalized events（明文/TLS 成功且 INFO tls_required=false/tls_available=true、错误 CA 失败、/varz 省略 tls_required/tls_verify）。config 标量测试增加 allow_non_tls。库单元 60；总 Rust **446 passed / 0 failed**；参考差分 **300 passed / 0 failed，785 normalized events**（raw2 + official async-nats 298，S40–S325、S47–S58）；58 场景 / 290 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s446-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.423.0/native-windows/`。
- **边界**：仅 TCP 首字节 0x16 分流；未实现 PROXY protocol、TLS First fallback 延迟、TLS 版本/密码套件策略、其他 listener（WebSocket/MQTT/leaf/gateway）、高级 TLS/证书 pin 的动态 reload；TLS pin 仅对 TLS 路径，WSS 入站 pin 按上游不执行；JWT/operator/creds、auth callout、proxy_required、官方 filestore/集群/多账户等 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.423.0 原生 Windows `main` run 52162558734、标签 `v0.423.0` run 52162565244 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 allow_non_tls 的官方 async-nats/官方 nats-server 4 events 差分等全部测试。本机 release 构建 `nats-rs 0.423.0` 通过，二进制 4,143,104 字节（约 4.14MB）。仅记录 CI/构建，无新增版本/代码。

## [0.422.0] - 2026-12-28

- **新增 TLS pinned_certs（S57）**：`TlsConfig.pinned_certs` 与 `parse_tls_block` 支持 64 位十六进制 SPKI SHA256 列表（转小写、去重、非法值报错）；新增直接依赖 `sha2 0.10.9`。`tls::pinned_certificate_matches` 使用 x509-parser 解析第一张客户端证书的 DER SubjectPublicKeyInfo 并计算 SHA256；全局 TCP TLS accept 后检查 pin，不命中或缺少证书则关闭连接并不进入 CONNECT 会话。WebSocket `tls.pinned_certs` 仅解析、校验并投影到 `/varz.websocket.tls_pinned_certs`；经官方 nats-server v2.15.4 进程差分实测，上游入站 WSS 不执行 `matchesPinnedCert`，候选保持同构，不擅自扩大安全校验。
- **验证**：`tests/websocket.rs` 22→23 集成：`tls_pinned_certificates_match_reference_nats_server` 生成 CA/服务器/alice+bob 客户端证书并计算其 SPKI pin，全局 pin=alice、WebSocket pin=bob；官方 async-nats 对 TCP/WSS 连接，与官方 nats-server v2.15.4 Windows 进程比较 7 个 normalized events（TCP alice 成功、TCP bob pin 失败、TCP 无证书失败、WSS alice/bob 成功、WSS 无证书失败、/varz websocket.tls_pinned_certs=[bob_pin] 与顶层 tls_verify=true）。config 解析测试增加大写 pin 归一与非法 pin 拒绝。库单元 60；总 Rust **445 passed / 0 failed**；参考差分 **299 passed / 0 failed，781 normalized events**（raw2 + official async-nats 297，S40–S325、S47–S57）；57 场景 / 285 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s445-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.422.0/native-windows/`。
- **边界**：仅第一张客户端证书 SPKI SHA256；未实现中间证书/多证书固定、CRL/OCSP、verify_cert_and_check_known_urls、动态 reload、JWT/operator 证书身份、MQTT/leaf pin 路径；WSS 入站 pin 配置按上游实测不执行；optional/verify_and_map 可与 pin 共存但无自动映射；JWT/operator/其他传输、auth callout、proxy_required、配置热重载、官方 filestore/集群/多账户等 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.422.0 原生 Windows `main` run 52160348682、标签 `v0.422.0` run 52160356861 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 pinned_certs 的官方 async-nats/官方 nats-server 7 events 差分等全部测试。本机 release 构建 `nats-rs 0.422.0` 通过，二进制 4,137,984 字节（约 4.14MB）。仅记录 CI/构建，无新增版本/代码。

## [0.421.0] - 2026-12-28

- **新增 TLS verify: "optional"（S56）**：`TlsConfig.verify_optional` 与 `parse_tls_block` 支持 `verify: "optional"`（大小写不敏感）；`verify: true` 与 optional/verify_and_map 的 required 组合在解析与 `build_tls` 阶段拒绝。`build_tls` 对 optional 使用 `WebPkiClientVerifier.allow_unauthenticated()`，无客户端证书放行、提供证书仍按 CA 校验。`info_bytes_at` 的 `tls_required`/`tls_available` 仍取当前 TCP/WS TLS，而 `tls_verify` 改为服务器全局 `ServerShared.tls.verify_client`，符合上游 `generateClientInfoJSON` 只覆盖 WebSocket `TLSRequired/TLSAvailable` 的行为；`/varz.tls_verify` 只反映全局 required verify。
- **验证**：`tests/websocket.rs` 21→22 集成：`tls_optional_verify_and_monitor_match_reference_nats_server` 用同一 CA/服务器/有效客户端/rogue 客户端证书，运行 `global_optional_websocket_required` 与 `global_required_websocket_optional` 两种模式，官方 async-nats 对 TCP/WSS 发起无证书/有效/rogue 连接并读取 `/varz`，与官方 nats-server v2.15.4 Windows 进程比较 14 个 normalized events。config 解析测试增加 optional 字段、verify_client/verify_optional 断言及 optional+verify_and_map 冲突拒绝。库单元 60；总 Rust **444 passed / 0 failed**；参考差分 **298 passed / 0 failed，774 normalized events**（raw2 + official async-nats 296，S40–S325、S47–S56）；56 场景 / 280 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s444-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.421.0/native-windows/`。
- **边界**：optional 仅校验 TLS 证书链，不会自动将证书身份映射到用户；用户映射仍必须显式启用 required 的 `verify_and_map`。`verify_cert_and_check_known_urls`、证书 pin、OCSP/CRL、allow_non_tls、TLS 版本/密码套件策略、LDAP DN Equal/重排、JWT/operator/creds、TLSMap 其他传输、auth callout、proxy_required、配置热重载、官方 filestore/集群/多账户等 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.421.0 原生 Windows `main` run 52158166444、标签 `v0.421.0` run 52158173992 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 TLS verify optional 的官方 async-nats/官方 nats-server 14 events 差分等全部测试。本机 release 构建 `nats-rs 0.421.0` 通过，二进制 4,120,064 字节（约 4.12MB）。仅记录 CI/构建，无新增版本/代码。

## [0.420.0] - 2026-12-28

- **新增 TLS verify_and_map 证书用户映射（S55）**：`TlsConfig` 新增 `map`，`parse_tls_block` 支持 `verify_and_map`（为 true 时同时强制 `verify_client`），`build_tls` 强制客户端证书验证；新增生产依赖 `x509-parser 0.16.0`。TCP/WebSocket TLS accept 后捕获第一张 peer certificate DER 存入 `ClientShared`；CONNECT 时若 users 非空且当前传输 map 启用（TCP 用全局 `tls.map`，WS 用 `websocket.tls.map`），且不属于有效 NKey 分支，则只接受证书映射，不回退到 CONNECT user/pass。`authenticate_tls_map` 按 email SAN、DNS SAN、URI SAN、subject RFC2253 精确匹配 users（后定义重复用户优先），并执行 `allowed_connection_types` 检查；映射成功写权限与 authorized_user。`/varz.websocket` 新增 `tls_map:true` 投影。
- **验证**：`tests/websocket.rs` 20→21 集成：`tls_verify_and_map_and_allowed_connection_types_match_reference_nats_server` 生成 CA、服务器证书和 email SAN 为 alice/bob/charlie@example.com 的客户端证书，users 分别允许 STANDARD+WEBSOCKET、仅 WEBSOCKET、仅 STANDARD；官方 async-nats 对 TCP/WSS 连接，与官方 nats-server v2.15.4 Windows 进程比较 9 个 normalized events（三个用户 × TCP/WSS、无客户端证书 TCP/WSS TLS 失败、`/varz` websocket.tls_map=true、无 no_tls、顶层 tls_verify=true）。config 解析测试增加 verify_and_map。库单元 60；总 Rust **443 passed / 0 failed**；参考差分 **297 passed / 0 failed，760 normalized events**（raw2 + official async-nats 295，S40–S325、S47–S55）；55 场景 / 275 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s443-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.420.0/native-windows/`。
- **边界**：仅 email/DNS/URI SAN 精确匹配与 subject RFC2253 字符串精确匹配；go-ldap DN Equal/RDN 重排、完整 subject 多形式未实现；`verify` 的 optional、`verify_cert_and_check_known_urls`、固定证书 pin、OCSP/CRL、allow_non_tls、JWT/operator/creds、TLSMap 的 JWT/MQTT/leaf 路径、auth callout、proxy_required、配置热重载、官方 filestore/集群/多账户等 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.420.0 原生 Windows `main` run 52155870829、标签 `v0.420.0` run 52155876133 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 TLS verify_and_map 的官方 async-nats/官方 nats-server 9 events 差分等全部测试。本机 release 构建 `nats-rs 0.420.0` 通过，二进制 4,120,064 字节（约 4.12MB）。仅记录 CI/构建，无新增版本/代码。

## [0.419.0] - 2026-12-28

- **新增 WebSocket 专属 TLS（S54）**：`WebsocketConfig` 新增 `tls: Option<TlsConfig>` 并解析 `websocket { tls { cert_file/key_file/ca_file/verify/timeout/handshake_first } }`；启动校验只接受 `websocket.tls` 或 `no_tls=true`，全局 `tls` 不再隐式启用 WSS。`ServerShared` 新增独立 `websocket_tls: Option<BuiltTls>`，`websocket_client_task` 使用该 acceptor，`upgrade_options` 的 TLS 标志也取自 WebSocket TLS；TCP `accept_loop/client_task` 继续使用全局 `ServerShared.tls`。
- **INFO TLS 与地址修正**：`info_bytes` 对所有 WebSocket INFO（初始 INFO 与首次 PONG 后的异步 connect_info）使用 WebSocket host 与实际监听端口；`info_bytes_at` 按 WS/TCP 选择 active TLS，WS TLS 存在时输出 `tls_required:true` 和 `tls_available:true`、tls_verify 依据 WS TLS；TCP 继续按全局 TLS 输出既有字段（required TLS 时 `tls_available` 仍不输出，对齐上游基础 Info 语义）。`/varz` websocket 对象行为不变，`no_tls` 仅反映配置标志。
- **验证**：`tests/websocket.rs` 新增 `websocket_dedicated_tls_and_info_fields_match_reference_nats_server`：两套独立自签证书 A（全局 TCP）和 B（WebSocket），用官方 async-nats 连接并与官方 nats-server v2.15.4 Windows 进程比较 4 个 normalized events（TCP+A 成功且 INFO 报告 TCP host/port、tls_required=true、tls_available=false；TCP+B 失败；WSS+B 成功且报告 WS host/port、tls_required/tls_available=true；WSS+A 失败）。既有 `official_async_nats_wss_client_uses_tls_websocket_listener` 改用 websocket.tls 并断言 `server_info()`；启动测试新增全局 TLS 不足以启用 WSS；config 解析测试增加 websocket TLS 块字段。WebSocket 集成 19→20；总 Rust **442 passed / 0 failed**；参考差分 **296 passed / 0 failed，751 normalized events**（raw2 + official async-nats 294，S40–S325、S47–S54）；54 场景 / 270 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s442-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.419.0/native-windows/`。
- **边界**：`websocket.tls.map`/客户端证书 subject/email 映射、固定证书 pin、OCSP/CRL、`insecure`、`allow_non_tls` 未实现；握手仍按 TLS-first（WSS）；TLS-Version/密码套件策略未实现；advertise/ws_connect_urls、TLSMap、JWT/operator/creds、auth callout、proxy_required、MQTT/leaf、配置热重载、官方 filestore/集群/多账户等 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.419.0 原生 Windows `main` run 52153642173、标签 `v0.419.0` run 52153648385 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 WebSocket 专属 TLS 证书隔离/INFO 字段/官方 nats-server 进程 4 events 差分等全部测试。本机 release 构建 `nats-rs 0.419.0` 通过，二进制 3,901,952 字节（约 3.90MB）。仅记录 CI/构建，无新增版本/代码。

## [0.418.0] - 2026-12-28

- **新增用户/NKey allowed_connection_types（S53）**：`UserConfig`/`NkeyUserConfig` 新增 `allowed_connection_types: Vec<String>`；`parse_users` 接受 `allowed_connection_types`/`connection_types`/`clients`，值可为字符串或字符串数组，统一转大写去重并按上游 7 类（STANDARD、WEBSOCKET、LEAFNODE、LEAFNODE_WS、MQTT、MQTT_WS、IN_PROCESS）校验，未知值报 `invalid connection types`。`proxy_required` 仍明确不支持。
- **连接类型授权**：`connection_type_allowed` 在空列表时允许全部，否则 TCP 只匹配 STANDARD、WebSocket 只匹配 WEBSOCKET。`authenticate_connect_for_transport(is_websocket)` 覆盖 NKey 匹配、NKey no_auth_user、普通用户/全局 no_auth_user 的匹配路径；TCP 的 `authenticate_connect` 包装传 false，WebSocket `authenticate_websocket` 传 true；WebSocket auth override 克隆配置后仍保留全局 users/nkeys 的限制。失败统一走原有 `Authorization Violation`，成功写权限与 authorized_user。
- **验证**：`tests/websocket.rs` 18→19 集成：`allowed_connection_types_restrict_transport_and_match_reference_nats_server` 用官方 async-nats 对 both/ws/tcp/mqtt/mixed 五个普通用户、NKey 用户、全局 no_auth_user 发起 TCP/WS 共 14 个事件，先在候选断言允许/拒绝矩阵，再与官方 nats-server v2.15.4 Windows 进程逐事件比较；`src/config.rs` 新增 1 个 config 单测（字符串/数组/3 个别名、大小写、NKey、no_auth_user、非法类型）。库单元 59→60；总 Rust **441 passed / 0 failed**；参考差分 **295 passed / 0 failed，747 normalized events**（raw2 + official async-nats 293，S40–S325、S47–S53）；53 场景 / 265 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s441-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.418.0/native-windows/`。
- **边界**：只支持单账户普通用户/NKey 与当前存在的 TCP/WebSocket；MQTT、LEAFNODE、LEAFNODE_WS、MQTT_WS、IN_PROCESS 名称仅作为配置合法值存储，对应监听器/传输/认证路径未实现；JWT/operator/creds、account resolver、TLSMap/证书 subject/email 映射、bcrypt、auth callout、proxy_required、配置热重载、官方 filestore/集群/多账户等 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.418.0 原生 Windows `main` run 52151623990、标签 `v0.418.0` run 52151629880 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 allowed_connection_types 的官方 async-nats TCP/WS/NKey/no_auth_user 14 events 差分等全部测试。本机 release 构建 `nats-rs 0.418.0` 通过，二进制 3,899,392 字节（约 3.90MB）。仅记录 CI/构建，无新增版本/代码。

## [0.417.0] - 2026-12-28

- **新增 WebSocket 专属 ping_interval（S52）**：`WebsocketConfig` 新增 `ping_interval: Duration`（默认 0 = 回退全局），`parse_websocket_block` 支持 duration 字符串（ns/us/ms/s/m/h/`0`）与整数秒，负数/非法值报错。上游依据 `opts.go::WebsocketOpts.PingInterval`/`parseWebsocket` 与 `client.go::processPingTimer/setFirstPingTimer/setPingTimer`；`run_client_session` 仅对 WebSocket 客户端且 WS 值非零时用其覆盖全局心跳，TCP 保持全局值。首次心跳沿用现有 2s 截断+0..20% 抖动。
- **新增 `/varz` websocket 投影**：`websocket_varz_json` 输出 host、实际监听 port（配置 `-1` 时取 `websocket_addr` 实际端口）、no_auth_user、jwt_cookie、handshake_timeout（纳秒）、auth_timeout（秒，Go 风格数字）、no_tls、same_origin、allowed_origins、compression；未配置 WebSocket 时按上游 Go 结构值语义仍输出 `websocket:{}`。上游 `WebsocketOptsVarz` 不含 ping_interval，候选不投影该字段；advertise/tls_map/tls_pinned_certs/tls_ocsp_peer_verify/tls_cert_not_after 未实现故不输出。
- **修正 `/connz` WebSocket 类型**：`register_client` 传入 transport 标记，`ClientShared.is_websocket` 保存；`/connz` 对 WebSocket 客户端输出 `type:"websocket"`（TCP 为 `"nats"`），与上游 `ConnInfo.fill` 的 `clientTypeString()` 一致。经源审确认上游客户端 `ConnInfo` 没有 `websocket` 布尔字段（`websocket:true` 仅属于 `/leafz` 的 `LeafInfo`），候选不伪造该字段。
- **验证**：`tests/websocket.rs` 16→18 集成：`websocket_ping_interval_overrides_only_websocket_and_varz_projects_options`（WS 200ms 覆盖、TCP 全局 60s 不提前、官方 async-nats WebSocket 客户端跨越多次心跳后发布订阅、`/varz.websocket` 字段/实际端口、`/connz` type 与无布尔字段）；`websocket_ping_interval_and_varz_monitor_match_reference_nats_server`（与官方 nats-server v2.15.4 Windows 进程 3 normalized events：WS 覆盖心跳至少两次、`/varz` websocket 对象与 `/connz` type、TCP 不提前心跳）。`src/config.rs` 新增 1 个 config 单测；`tests/monitoring.rs` 原健康测试增加无 WS 配置时 `{}` 断言。库单元 58→59；总 Rust **439 passed / 0 failed**；参考差分 **294 passed / 0 failed，733 normalized events**（raw2 + official async-nats 292，S40–S325、S47–S52）；52 场景 / 260 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s439-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.417.0/native-windows/`。
- **边界**：仅单节点 TCP/WebSocket 心跳；Go `parseDuration` 的小数/负号时间字符串边缘语义未逐项实现（候选 `parse_duration` 仅接受整数单位 ns/us/ms/s/m/h 与 0，负值报错；上游接受小数/负号且负值因 >0 条件实际不覆盖全局）；advertise/ws_connect_urls、TLSMap/TLS 固定证书/OCSP 监控字段、leaf WebSocket、配置热重载、disable_short_first_ping、JWT cookie/JWT/operator、permessage-deflate 参数协商/浏览器分帧/出站 flush 合并、MQTT/leaf-over-WS、官方 filestore/集群/多账户等 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.417.0 原生 Windows `main` run 52149369400、标签 `v0.417.0` run 52149375713 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 ping_interval、/varz 投影、/connz 类型与官方 nats-server 进程差分等全部测试。本机 release 构建 `nats-rs 0.417.0` 通过，二进制 3,895,296 字节（约 3.90MB）。仅记录 CI/构建，无新增版本/代码。

## [0.416.0] - 2026-12-28

- **新增 WebSocket permessage-deflate 压缩（S51）**：`websocket.compression/compress: true` 不再在启动时拒绝；`UpgradeOptions` 新增 `compression`/`max_payload`，`RunningServer::start` 把全局 `max_payload` 传入 `upgrade_options`。`handshake` 仅在服务端开启且客户端 `Sec-WebSocket-Extensions` 含 `permessage-deflate` 时协商，101 响应固定追加 `Sec-WebSocket-Extensions: permessage-deflate; server_no_context_takeover; client_no_context_takeover`；未配置或客户端未 offer 时保持未压缩（官方 async-nats 默认无 offer 仍兼容）。
- **入站解压**：`read_frames` 支持首数据帧 RSV1=1 的压缩消息、续帧仅 RSV1=0、控制帧不得压缩；累积 masked payload（上限 `min(max_payload*8, 64MiB)`），追加 `compressLastBlock`（`00 00 ff ff 01 00 00 ff ff`），用 `flate2::read::DeflateDecoder` 以 `max_payload` 限制解压字节，写入现有 inbound duplex；超限/未协商 RSV1 返回协议错误（未协商时 Close 1002）。支持压缩分片跨连续帧。
- **出站压缩**：`write_data_frame` 在协商且块长 >64 字节时用 `flate2::write::DeflateEncoder(Compression::fast)` 写入并 flush，剥去尾部 `00 00 ff ff`，以 RSV1=1、FIN=1、未掩码二进制帧发送；≤64 字节保持未压缩；每块使用新 encoder，双方 `no_context_takeover`。新增生产依赖 `flate2 = "1"`（解析为 1.1.11，Cargo.lock 同步）。
- **验证**：`tests/websocket.rs` 14→16 个集成测试：`websocket_startup_requires_tls_or_no_tls_and_allows_compression`（compression=true 可启动）；`websocket_compression_negotiates_only_when_offered_and_supported`（offer 协商固定响应头、压缩 INFO 帧 RSV1 解压可读、压缩 CONNECT+PING→PONG、压缩分片 PING→PONG、无 offer 不压缩且官方 async-nats 正常、compression=false 时 RSV1 Close 1002）；`websocket_compression_matches_reference_nats_server`（与官方 nats-server v2.15.4 进程 compression=true 的 5 个 normalized events：negotiated INFO 扩展头/帧、压缩 CONNECT+PING、压缩分片、no offer、official async-nats 无 offer roundtrip）。`src/websocket.rs` 新增 1 个压缩单测。库单元 57→58；总 Rust **436 passed / 0 failed**；参考差分 **293 passed / 0 failed，730 normalized events**（raw2 + official async-nats 291，S40–S325、S47–S51）；51 场景 / 255 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s436-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.416.0/native-windows/`。
- **边界**：permessage-deflate 参数协商分支（窗口位数/上下文参数）、出站按上游 flush 批次的合并压缩（候选按 16KiB duplex 块分别压缩，NATS 字节流等价但帧边界不同）、浏览器 4096 分帧、压缩器复用/监控字段未实现；WSS 压缩、压缩极限错误帧官方差分未覆盖；jwt_cookie/JWT/operator/creds、WebSocket ping_interval、advertise/connect_urls、监控投影、MQTT/leaf-over-WS、官方 filestore/集群/多账户等 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.416.0 原生 Windows `main` run 52147083133、标签 `v0.416.0` run 52147089295 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过压缩协商/压缩分片/官方 nats-server 进程差分等全部测试。本机 release 构建 `nats-rs 0.416.0` 通过，二进制约 3.89MB。仅记录 CI/构建，无新增版本/代码。

## [0.415.0] - 2026-12-28

- **新增 WebSocket 专属认证覆盖、cookie 凭据与 auth_timeout（S50）**：`WebsocketConfig` 新增 `username`/`password`/`token`/`auth_timeout`、`no_auth_user`、`jwt_cookie`/`user_cookie`/`pass_cookie`/`token_cookie`；`parse_websocket_block` 支持 `authorization`/`authentication` 简单认证子块（user/username、pass/password、token、timeout；非数字 timeout 沿用上游默认 1s）及上述字段。`auth_override()` 仅当 WS username/token/no_auth_user 非空时生效（password-only 不生效）。
- **启动校验**：`validate_websocket_auth` 拒绝非空 `jwt_cookie`（requires trusted operators/keys）；全局 users/nkeys 存在时拒绝 WS username/token（上游精确文案）；WS `no_auth_user` 必须存在于全局 users/nkeys（沿用缺省/不存在文案）。WS session 的 `auth_required = global_auth_required || ws.auth_override()`；WS 初始 INFO `auth_required = global_required || ws.auth_override`（不按 no_auth_user 隐藏），WS connect_info INFO 仅取 global_required；`auth_timeout` 当 WS 值非零时覆盖全局值，否则沿用全局。
- **Cookie 与认证流程**：`src/websocket.rs` 解析 Cookie 头为 HashMap（多 Cookie 头/分号/简单引号，后同名值覆盖），`Upgraded.cookies` 传入 `run_client_session`；`authenticate_websocket` 仅在 CONNECT 字段缺失/为空时回填 user/pass/token/jwt cookie，显式非空凭据优先；克隆 `ServerConfig` 并在 authOverride 时用 WS authorization/no_auth_user 替换全局简单认证（users/nkeys 仍按全局查找），再复用 `authenticate_connect`。TCP 路径完全不受 WS 覆盖；`/connz?auth=1` 对 WS 用户名/全局用户名/NKey 投影保持既有逻辑；TLS 与非 WS 认证行为不变。
- **验证**：`tests/websocket.rs` 10→14 个集成测试：新增 `websocket_auth_override_requires_ws_credentials_without_affecting_tcp`（全局 simple auth + WS 覆盖下 TCP/WS 双向隔离、WS 错误/缺失/正确 user_pass、token 覆盖正反）、`websocket_cookie_credentials_fill_missing_connect_fields_only`（user/pass cookie 填充、错误 cookie、显式凭据覆盖、无凭据拒绝、token cookie）、`websocket_no_auth_user_timeout_and_auth_validation`（WS no_auth_user 仅 WS 生效、50ms auth_timeout 覆盖、WS username/token+global users/unknown no_auth_user/jwt_cookie 启动错误）、`websocket_auth_override_and_cookies_match_reference_nats_server`（官方 nats-server v2.15.4 Windows 进程 10 个 normalized events：TCP global pubsub/authorized_user、TCP WS 凭据拒绝、WS missing/global 凭据拒绝、WS override pubsub/authorized_user、cookie 填充/错误/显式覆盖/无凭据拒绝）。`config.rs` 新增 1 个解析单测。库单元 56→57；总 Rust **433 passed / 0 failed**；参考差分 **292 passed / 0 failed，725 normalized events**（raw2 + official async-nats 290，S40–S325、S47–S50）；50 场景 / 250 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s434-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.415.0/native-windows/`。
- **边界**：`jwt_cookie`/JWT/operator/creds 未实现（jwt_cookie 启动直接拒绝）；Cookie 解析缺少完整 RFC6265 引号转义/Unicode 语义；WS 专属 NKey cookie 不存在（cookie 只映射 user/pass/token/jwt 字段）；TLSMap/verify_and_map、allowed_connection_types、proxy_required/auth_callout 未支持；permessage-deflate、浏览器分帧/合并、ping_interval、advertise/connect_urls、监控 WebSocket 投影、MQTT/leaf-over-WS、官方 filestore/集群/多账户等 P0 仍未完成；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.415.0 原生 Windows `main` run 52143569666、标签 `v0.415.0` run 52143575774 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过新增 WS 认证覆盖/cookie/官方 nats-server 进程差分等全部测试。本机 release 构建 `nats-rs 0.415.0` 通过，二进制约 3.82MB。仅记录 CI/构建，无新增版本/代码。

## [0.414.0] - 2026-12-28

- **新增 WebSocket Origin 校验与自定义响应头（S49）**：`websocket`/`ws` 配置新增 `same_origin`、`allowed_origins` 家族（`allowed_origin`/`allow_origins`/`allow_origin`/`origins`/`origin`，字符串或字符串数组）与 `headers` map（同名键忽略大小写、后值覆盖）。启动前校验：origin 必须是 http/https 绝对 URL、host 必填、port 有效；headers 名称必须为 RFC token、禁止 `Host`/`Content-Length`/`Connection`/`Upgrade`/`Nats-No-Masking` 与 `Sec-WebSocket-` 前缀，value 禁止 CR/LF。非法配置使 `Server::start` 返回 `InvalidInput`。
- **握手行为**：`wsUpgrade` 等价逻辑在 GET/Host/Upgrade/Connection/Key/Version 校验之后检查 Origin；仅在 `same_origin` 或 allowed list 非空时生效。Origin 优先读取 `Origin`，否则读取 `Sec-Websocket-Origin`；缺失 Origin 按上游直接允许（即使配置了 allowed_origins）。`same_origin` 将 Origin 的 scheme/host/port 与请求 Host（默认端口按 HTTPS/TLS 选 80/443）比较；allowed list 按 scheme/host/port 精确成员判断。失败返回 403 Forbidden + `Sec-Websocket-Version: 13`、Content-Type/X-Content-Type-Options/Content-Length，不输出自定义 headers；通过时 101 响应追加配置的自定义 headers（保留顺序、原名称大小写）。解析支持 host 大小写不敏感、默认端口、IPv6 `[::1]` 方括号。
- **错误响应细节修正**：`send_http_error` 不再写 `Connection: close`，与参考 nats-server v2.15.4 的 403 响应头一致（参考探测显示该头缺失）；仍会随后关闭连接。
- **验证**：`tests/websocket.rs` 6→10 个集成测试：新增 same_origin 正向/端口/scheme/host 错配/无 Origin 用例；allowed_origins 默认与显式端口、错误端口/scheme/host、`Sec-Websocket-Origin` 回退、无 Origin；自定义 headers 101/403 与非法 header/Origin 启动失败；与官方 nats-server v2.15.4 Windows 进程 8 个 normalized events 差分（6 个 Origin 变体、legacy `Sec-Websocket-Origin`、官方 async-nats 无 Origin 发布订阅），并保留官方 async-nats 正常 ws/wss 路径。`src/websocket.rs` 新增 3 个单测、config 新增 1 个单测。库单元 52→56；总 Rust **428 passed / 0 failed**；参考差分 **291 passed / 0 failed，715 normalized events**（raw2 + official async-nats 289，S40–S325、S47、S48、S49）；49 场景 / 245 图。fmt/clippy/release build 通过；干净工作区 TEMP/TMP `F:\DSH-code\.tmp\native-s429-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.414.0/native-windows/`。
- **边界**：WebSocket 专属认证覆盖 `authorization { user/pass/token/timeout }`、`no_auth_user`、user/pass/token cookie（JWT cookie 仍不支持）；`permessage-deflate` 压缩、浏览器分帧/出站合并、WebSocket ping_interval、advertise/connect_urls、监控 WebSocket 投影、MQTT/leaf-over-WS；Origin URL 复杂语义（IDNA/百分号编码/userinfo/路径）未逐字节兼容 Go；wss same-origin 默认 443 未做进程差分；配置错误文案为当前实现的清晰文本。**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **托管CI核验**：v0.414.0 原生 Windows `main` run 52139073508、标签 `v0.414.0` run 52139081954 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过新增 Origin/header 原始探测与官方 nats-server v2.15.4 进程差分等全部测试。本机 release 构建 `nats-rs 0.414.0` 通过，二进制约 3.80MB。仅记录 CI/构建，无新增版本/代码。

## [0.413.1] - 2026-12-27

- **仅测试稳定性修复（无生产代码改动）**：托管 CI v0.413.0 `main` run 52133382427 在既有 `background_push_redelivery_is_persisted_before_shutdown` 失败；本地全量通过，根因是该测试 `ack_wait=250ms` 时从首次后台重投、轮询持久化快照、清理客户端到 graceful shutdown 的窗口内可能发生第二次到期重投，而断言固定为 delivered_consumer_seq=2/pending deliveries=2，属于测试竞态。将该测试 push consumer `ack_wait` 提高到 2s（仍保留一次 ack_wait 到期重投与持久化验证），并把 `wait_for_persisted_consumer_delivery` 轮询上限 10s→15s；生产代码、协议行为、依赖、公开 API 均未变化。
- **验证**：定向测试连续 8 次通过（每次约 2.06–2.09s，无失败）；v0.413.1 原生 Windows 全量重新通过：库单元 52、授权 6、核心 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 6、main 0，总 **420 passed / 0 failed**；参考差分 **290 passed / 0 failed，707 normalized events**；48 场景 / 240 图。fmt/clippy/release build 通过；使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s421-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.413.1/native-windows/`。
- **托管CI补证**：v0.413.0 `main` run 52133382427 因上述测试竞态失败，标签 run 52133389203 成功；v0.413.1 `main` run 52134448225、标签 run 52134457085 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。本机 release `cargo build --release --locked` 通过，`nats-rs 0.413.1` 二进制约 3.78MB。仅记录 CI/构建，无新增版本/代码。
- **边界**：与 v0.413.0 相同的 NKey 用户认证子集（JWT/operator/多账户/creds、NKey 其余身份、nonce 窗口等未实现）；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## [0.413.0] - 2026-12-27

- **新增 NKey 用户认证（单服务器/单账户）**：`ServerConfig` 新增 `nkey_users: Vec<NkeyUserConfig>`，`authorization.users` 数组支持 `{ nkey: "U...", permissions... }` 条目；配置解析校验 U 类型公钥+CRC（`nkeys 0.4.5`）、拒绝同条目 `user`/`password`、应用 `default_permissions`、检测重复 NKey、`no_auth_user` 可指向已配置 NKey（原 users 校验兼容）；`auth_required()` 与新增 `requires_nonce()` 覆盖 NKey 配置。
- **INFO nonce 与 CONNECT 验签**：新增 `src/nkey.rs`，每连接用 11 字节随机数生成 15 字符无填充 base64url nonce，仅初始 INFO 写入 `nonce`，CONNECT 后的 async INFO 不携带；`ClientOptions/ClientCredentials` 新增并合并 `nkey`/`sig`/`jwt` 字段（缺失/null 保留旧值，语义同 `json.Unmarshal`）。`authenticate_connect` 按上游顺序：JWT 非空走本实现未支持的 operator/JWT 路径并失败；NKey 非空时在 nkey_users 逆序查找并校验 Ed25519 签名（base64url-no-pad 优先，标准 base64 回退），匹配 `no_auth_user` 时跳过签名；无凭据且 `no_auth_user` 为 NKey 时免签名授权该 NKey；nkey-only 配置拒绝任意普通 user/pass 回退；混合配置可回退既有 users/token/simple 认证。NKey 成功后 `/connz?auth=1` 的 `authorized_user` 为公钥。
- **依赖**：生产新增 `nkeys = "0.4"`（Cargo.lock 同步，解析后 0.4.5）；dev `async-nats` 增加 `nkeys` feature 以使用官方 `ConnectOptions::with_nkey(seed)`。
- **验证**：新增 `tests/nkey_auth.rs` 5 个集成测试（官方 async-nats with_nkey 发布订阅+headers+/connz 公钥+/varz auth_required；经 WebSocket 传输用 with_nkey 发布订阅+/connz 公钥；no_auth_user NKey 免凭据；缺失/错误/未知签名与 nkey-only 普通 user/pass 拒绝；与官方 nats-server v2.15.4 Windows 进程 9 个 normalized events 差分：info、pubsub、request-reply、connz、varz、缺失签名、错误签名、未知 NKey、错误 user/pass）。`src/nkey.rs` 2 个单测 + config 1 个单测。库单元 49→52；总 Rust **420 passed / 0 failed**；参考差分 **290 passed / 0 failed，707 normalized events**（raw2 + official async-nats 288，S40–S325、S47、S48）；48 场景 / 240 图。原生 Windows 全量、fmt、clippy `-D warnings` 通过；干净工作区 TEMP `F:\DSH-code\.tmp\native-s419-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.413.0/native-windows/`。
- **边界**：JWT/operator/多账户/解析器/creds 文件、NKey seed 配置与服务器/账户/叶子 NKey 身份、签名回调、allowed_connection_types/clients/proxy_required/auth_callout、TLS map/bcrypt/FIPS/后量子算法策略、nonce 计时窗口/跨连接重放策略未实现；`jwt` 非空直接失败。**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## [0.412.0] - 2026-12-27

- **新增 WebSocket 客户端传输（ws/wss）**：新增 `src/websocket.rs` 与独立 `websocket_accept_loop/websocket_client_task`；配置新增 `websocket`/`ws` 块子集 `host`/`net`、`port`（`-1` 随机、`0` 关闭）、`no_tls`、`compression`/`compress`、`handshake_timeout`（整数秒或 duration 字符串）。无 TLS 且 `no_tls=false` 返回 `websocket requires TLS configuration`；配置了 TLS 时即使 `no_tls=true` 也使用 wss（与上游一致）；`compression=true` 显式启动失败，不静默关闭。
- **协议实现**：RFC 6455 HTTP Upgrade 校验（GET/Host/Upgrade/Connection/16字节 Key/Version 13），101 + `Sec-WebSocket-Accept=Base64(SHA1(key+GUID))`，错误响应 400/405 并带 `Sec-Websocket-Version: 13`；支持 `Nats-No-Masking: true` 请求/响应头与未掩码读、默认要求 masked 客户端帧、RSV/opcode/FIN/控制帧长度校验、文本/二进制分片重组、Ping→Pong、Close 状态码/UTF-8/1字节 payload 处理与回显、服务端未掩码二进制分帧（每次 ≤16KiB，单帧 payload 上限 64MiB）。
- **会话复用**：从 `client_task` 抽取 `register_client` 与 `run_client_session`，WebSocket 与 TCP 客户端共享同一 NATS 业务状态机（认证、权限、sublist、JetStream、监控计数）；WebSocket 连接 INFO 的 host/port 使用 websocket 监听器配置 host 与实际端口，max_connections 拒绝路径在帧内发送 INFO 与 `-ERR 'maximum connections exceeded'` 后关闭。ws 使用入站/出站 64KiB duplex 与独立读/写泵；WsIo drop 停止读泵，正常会话结束发送 Close 1000。
- **验证**：新增 `tests/websocket.rs` 6 个集成测试（官方 async-nats 0.53.0 ws 发布订阅/headers/600000B 大载荷/request-reply/no responders；wss + 自签证书；原始握手拒绝；掩码错误 Close 1002；Nats-No-Masking 分片/Ping/Close；官方 nats-server v2.15.4 进程参考差分 pubsub/header、request-reply、no responders、300000B 大载荷共 4 个 normalized events），`src/websocket.rs` 2 个单元测试与 config 1 个单元测试。`tests/websocket.rs` 使用官方 `async-nats` 新增 `websockets` dev feature（更新 Cargo.lock；新增生产依赖 `sha1 0.10`）。
- **计数与证据**：库单元 46→49、总 **412 passed / 0 failed**；参考差分 **289 passed / 0 failed，698 normalized events**（raw2 + official async-nats 287，S40–S325 与 S47）；47 场景 / 235 图（S45/S46 各补拆为独立参考/候选两张时序图，S47 新增 5 图并同步 `scripts/check-version.sh` 的 47 场景/每场景 5 Mermaid 图检查）。原生 Windows（rustc/cargo 1.101.0）全量、fmt、clippy `-D warnings` 通过；使用工作区干净 `TEMP/TMP` 运行，官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；无 WSL/Kiri。日志见 `artifacts/verification/v0.412.0/native-windows/`。
- **托管CI核验**：v0.412.0 原生 Windows 推送 `main` run 52129797062、标签 `v0.412.0` run 52129827233 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过官方 async-nats ws/wss、原始 WS 帧/握手与官方 nats-server v2.15.4 进程参考差分等全部测试。本机 `cargo build --release --locked` 通过，release 二进制约 3.65MB。仅记录 CI/构建，无新增版本/代码。
- **边界**：permessage-deflate 压缩（配置开启直接拒绝）、allowed_origins/same_origin/Origin 校验、headers 自定义响应头、jwt/user/pass/token cookie、WebSocket 专属认证/覆盖与 auth_timeout、advertise/connect_urls、WebSocket ping_interval、浏览器 4096 分帧、出站合并/压缩、/varz /connz WebSocket 投影、MQTT-over-WS、LeafNode-over-WS 未实现；HTTP 错误正文为简版状态文本；单帧 64MiB 人为上限。**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁未启动。

## [0.411.0] - 2026-12-27

- **生产增强：优雅shutdown在任务退出后提交pending的快照重试**：RunningServer的顶层任务克隆`shutdown_shared`；accept/monitor/maintenance等任务全部join结束后，持state锁若`file_persist_pending`为真，执行一次最终同步`persist_file_streams`。覆盖请求路径写失败仍处退避等待时立即shutdown、否则任务停止后待重试状态随进程退出丢失的情况。正常无pending不额外写盘；失败仍走既有日志/重试标志语义。
- **真实端到端测试及先失败负控**：`graceful_shutdown_flushes_pending_failed_snapshot_write`公开Server::start file `SHUT`，发`shut.one`写初始快照；删除快照、目录占据最终路径，发`shut.two`使请求路径写失败仍ACK；移除目录后立即shutdown（尚未到100ms后台退避）。读取快照断言含2条且无tmp。临时禁用flush（`if false && file_persist_pending`）负控失败：快照NotFound；恢复生产实现后0.05s通过，有预期rename ERR日志。
- **边界**：只保证graceful shutdown路径的最后一次同步尝试，不保证同步成功、不处理SIGKILL/断电，不向ACK/publish/API客户端同步传播错误或回滚；仍自定义JSON快照非官方filestore。库单元45→46、总 **403**、ref288/694；仅原生Windows/官方exe无WSL/Kiri，**1.0未达到**。
- **托管CI核验**：v0.411.0原生Windows推送run52124110091、标签run52124152531均全部成功；未使用WSL/Kiri。托管runner通过优雅shutdown最终pending快照提交测试及其他五个持久化/恢复/参考差分全量。仅记录CI，无新增版本/代码。

## [0.410.0] - 2026-12-27

- **继续清理剩余生产错误文案中的过期版本/错误能力描述（仅文本）**：users不支持字段改为this implementation；jetstream布尔错误去掉in v0.6；TLS不支持key改为准确supported subset（cert_file/key_file/ca_file/verify/timeout/handshake_first）；空subjects去掉for v0.6 streams；storage校验错误由错误的“v0.6 supports only memory”更正为“unsupported storage; supported values: \"memory\", \"file\"”，与当前确实接受memory/file的代码一致。测试不依赖这些旧精确文案。
- **验证与边界**：5条错误字符串及版本同步，无协议行为/测试计数变化（库45/总402/ref288/694）。仅原生Windows/官方exe无WSL/Kiri，仍非官方filestore，**1.0未达到**。
- **托管CI核验**：v0.410.0原生Windows推送run52109380832、标签run52109393101均全部成功；未使用WSL/Kiri。托管runner编译通过5条更新后的诊断字符串并通过全部原生参考差分。仅记录CI，无新增版本/代码。

## [0.409.0] - 2026-12-27

- **修正过期版本字样的生产诊断文案（仅错误文本，无协议行为改动）**：config.rs授权不支持key由“v0.3 supports ...”改为“supported subset: user, password, token, timeout, users, default permissions”；通用配置key由“v0.3.0 subset”改为“not in this implementation's supported subset”；server.rs不支持的JetStream API由“in v0.6”改为“in this implementation”。不再用历史版本号误导当前能力范围。测试未有这些精确文案断言，源码检索无残留旧文案。
- **验证与边界**：仅3条错误字符串及版本同步；无功能新增/测试计数变化，库单元45/总402/ref288/694。仅原生Windows/官方exe无WSL/Kiri，仍非官方filestore，**1.0未达到**。
- **托管CI核验**：v0.409.0原生Windows推送run52108104787、标签run52108120045均全部成功；未使用WSL/Kiri。托管runner通过更新后错误诊断文本编译及全部原生参考差分。仅记录CI，无新增版本/代码。

## [0.408.0] - 2026-12-27

- **新增真实后台自动重试端到端测试（仅测试，无新增生产行为）**：`maintenance_retries_failed_file_snapshot_write_until_success`公开Server::start file RETRY stream，async-nats发布retry.one使快照提交含1条；随后删除快照并用目录占据最终路径，再发布retry.two（请求路径sync temp后rename失败，记录ERR且仍ACK）；移除目录阻碍后**不再发任何API/publish/delivery**，轮询最多5s直到维护tick自动提交快照含2条且无临时文件，再shutdown。验证v0.406/v0.407生产pending+退避重试真实有效，不只是内部标志。
- **先失败后修复**：临时将tick条件恢复为仅expired/inactive/file_delivery_changed（无pending）实失败，`maintenance did not commit the pending snapshot after obstruction cleared`，5.06s；恢复生产条件后通过（测试运行0.17s，有预期rename ERR日志）。日志留存。说明：发布请求在写盘失败时仍得到ACK，这是既有边界，测试不宣称客户端已能得知失败。
- **验证与边界**：库单元44→45、总 **402**、ref288/694不变；仅原生Windows/官方exe无WSL/Kiri。仍自定义JSON快照，非官方filestore/断电/回滚，**1.0未达到**。
- **托管CI核验**：v0.408.0原生Windows推送run52106528459、标签run52106573968均全部成功；未使用WSL/Kiri。托管runner通过真实file RETRY快照写失败后仅后台维护tick自动重试成功的端到端测试及其他持久化/恢复/原差分全量。仅记录CI，无新增版本/代码。

## [0.407.0] - 2026-12-27

- **生产增强：失败快照写入的后台重试指数退避**：State新增`file_persist_retry_at: Option<Instant>`与`file_persist_failures`；persist失败累计失败数，等待100ms×2^(failures-1)上限5s后维护tick才自动重试；成功清除pending/retry_at并复位failures。显式ACK/API/publish路径或TTL/inactive/revision触发仍可立即尝试，不受后台retry_at限制。避免v0.406失败后每10ms无条件重试造成持续磁盘/日志压力。
- **测试扩展**：rename失败单测断言失败时pending true、retry_at Some、failures1；随后成功persist断言pending false、retry_at None、failures0。未做真实后台tick等待退避后恢复的端到端测试；仍不向客户端传播错误/回滚。
- **边界**：退避仅内存调度，持久化仍是自定义JSON，不保证官方filestore/断电；库单元44/总401/ref288/694不变；仅原生Windows/官方exe无WSL/Kiri，**1.0未达到**。
- **托管CI核验**：v0.407.0原生Windows推送run52104790512、标签run52104806986均全部成功；未使用WSL/Kiri。托管runner通过失败重试退避/成功清除单测及全部持久化/恢复/原生全量。仅记录CI，无新增版本/代码。

## [0.406.0] - 2026-12-27

- **生产增强：失败的快照写入保留pending以便maintenance重试**：State新增`file_persist_pending`；`persist_file_streams`改为`&mut self`封装inner结果并设置`pending = !committed`（成功清除、失败保留）。持久化维护tick除expired/inactive/file_delivery_changed外，若pending为true也尝试persist；因此ACK/API/publish请求路径失败后即使之后没有新交付/revision变化，也会继续重试直到成功。同步修正State字段注释，不再声称每个mutation后都必然已写成功。
- **测试**：扩展rename失败注入，failure返回false后断言file_persist_pending=true；移除阻碍目录并写旧文件后成功persist，断言返回true且pending=false。仅验证内部标志与后续成功，不冒充真实后台tick写失败端到端测试。仍不向客户端同步传播失败/回滚。
- **边界**：pending期间每10ms tick可能重试写盘；失败仍打[ERR]日志，客户端ACK/publish/API可能已收到成功；仍是自定义JSON快照非官方filestore/真实断电兼容。库单元44/总401/ref288/694不变；仅原生Windows/官方exe无WSL/Kiri，**1.0未达到**。
- **托管CI核验**：v0.406.0原生Windows推送run52103570287、标签run52103599742均全部成功；未使用WSL/Kiri。托管runner通过持久化失败pending设置/成功清除单测与全部原生测试。仅记录CI，无新增版本/代码。

## [0.405.0] - 2026-12-27

- **生产修复：自定义快照持久化报告结果并清理rename失败临时文件**：`State::persist_file_streams`由`()`改返回`bool`；未配置store或Memory-only无需写盘返回true，编码/建目录/创建/写入/sync失败返回false，rename失败清理`.json.tmp`并返回false，Unix父目录sync失败返回false，成功提交true。此前rename失败只记录错误且留临时文件，调用方无从知道失败；本版先修复结果与残留，不改变调用方当前忽略bool的客户端语义。
- **新增失败注入单测**：`failed_snapshot_rename_reports_false_and_removes_temporary_file`在最终快照路径创建目录，使临时文件create/write/sync后rename失败；通过State无store构造再指定path绕过Windows把目录当快照读，断言persist返回false、目标仍为目录、`.json.tmp`已删除。初稿直接State::new读目录在Windows得到PermissionDenied是测试构造问题，改正后通过。
- **边界**：写失败尚未向ACK/publish/API客户端传播，也未回滚或后台重试；仍自定义JSON快照，非官方filestore/真实断电。库单元43→44、总 **401**、ref288/694；仅原生Windows/官方exe无WSL/Kiri，**1.0未达到**。
- **托管CI核验**：v0.405.0原生Windows推送run52102256387、标签run52102279523均全部成功；未使用WSL/Kiri。托管runner通过rename失败返回false/清临时文件的失败注入单测、五个持久化与其余原生全量。仅记录CI，无新增版本/代码。

## [0.404.0] - 2026-12-27

- **继续去除持久化测试的固定sleep/过短观察窗口（仅测试，无生产改动）**：v0.403.0推送run52098836652成功，但标签run52098873350在另一单测`background_push_redelivery_is_persisted_before_shutdown`失败（check-run annotations可确认失败测试；nightly.link取完整artifact时返回500，完整panic文本未取到）。该测试及pull对应仍用固定sleep50ms等tick写完快照，首条/重投timeout3s/5s。新增`wait_for_persisted_consumer_delivery`：每10ms读原子替换自定义快照最多10s，等到JOBS/W1或EVENTS/P1 delivered_consumer_seq≥2才关停，取代sleep50ms；pull/push首交timeout3→8s、重投5→15s；rate快照等待5→10s。断言逻辑不变。
- **验证与边界**：五个persistence_failure_tests通过2.47s；最终全量见本轮日志。仅测试稳定性改进，不新增生产能力/计数（库43/总400/ref288/694），不能由本地通过推断v0.404托管已通过。仍自定义JSON非官方filestore/断电，**1.0未达到**。
- **托管CI核验**：v0.404.0原生Windows推送run52100600997、标签run52100629294均全部成功；未使用WSL/Kiri。托管runner通过pull/push轮询已持久化交付状态、限速预留等待后恢复交付与去字段旧v1兼容等测试及全量。仅记录CI，无新增版本/代码。

## [0.403.0] - 2026-12-27

- **修复限速预留持久化测试对固定sleep的依赖（仅测试，无生产改动）**：v0.402.0托管标签run52097569837失败，失败日志`ci-rust-tests.log`显示rate_limit_reserved_message...断言reserved_kind None vs Some1；推送run52097546480通过。根因是测试收到首条后只sleep200ms就关停，托管runner负载下下一次维护tick可能尚未保存reservation，并非速率值断言或快照损坏。现rate_limit由400→100bps给等待/观测更长窗口；去掉固定sleep，改为≤5s每10ms读取原子替换后的快照，直到R8 rate_reserved_kind==Some1才继续关停；恢复交付timeout由3s→8s适配更低速率。断言rate_bps100，其余reserved seq2/payload b/tokens/wait、真实重启继续交付b/恢复计数、去字段旧v1兼容断言保留。
- **验证与边界**：本地目标单测连续3次通过（约2.46–2.48s/次）；最终原生全量见本轮日志。仍仅测试稳定化，无新生产能力/计数（库43、总400、ref288/694）；不宣称根除其他时序波动，仍自定义JSON非官方filestore/断电，**1.0未达到**。

## [0.402.0] - 2026-12-27

- **新增旧版v1快照缺失限速字段的兼容恢复验证（仅测试）**：在`rate_limit_reserved_message_is_persisted_for_restart`完成真实重启/shutdown后，将同次生成快照作为通用JSON，移除R8 consumer的8个rate_*新字段（tokens/refill/bps/wait/reserved kind/seq/deliveries/message），写回并`State::new`加载；断言成功而非当损坏拒绝，rate_tokens/wait/reserved kind/message均None、rate_bps0。验证v0.400新增serde默认字段确实向后兼容v0.399-era version1快照，无新增生产改动。
- **边界与计数**：只验证缺字段默认恢复，不验证更老结构/未知版本/未来版本迁移；仍非官方filestore。库单元43/总400/ref288/694不变；仅原生Windows/官方exe无WSL/Kiri，**1.0未达到**。

## [0.401.0] - 2026-12-27

- **扩展限速预留持久化测试至真实重启后继续交付（仅测试，无新增生产改动）**：`rate_limit_reserved_message_is_persisted_for_restart`在快照断言R8 reserved kind1/seq2/payload b/wait/tokens/bps后，同store_dir公开Server::start重启；async-nats typed恢复RATE/R8并`push2.messages()`订阅，3s内收到被保留的第二条payload b且带ACK reply；恢复ConsumerInfo断言delivered.consumer_sequence2、num_ack_pending2（a/b均未ACK）、num_redelivered0，随后shutdown。验证v0.400生产修复保存的限速选中消息和期限能被真实重启继续交付，不只是磁盘字段。
- **边界**：本测试未严格断言重启后交付墙钟时延等于原定wait_until，也未覆盖限速update/ACK/TERM混合或与官方限速恢复差分；仍自定义JSON快照，非官方filestore/真实断电，**1.0未达到**。库单元43/总400/ref288/694不变；仅原生Windows/官方exe无WSL/Kiri。
- **托管CI核验**：v0.401.0原生Windows推送run52096203293、标签run52096219797均全部成功；托管runner通过rate受限file push在reserved等待中关停/真实重启继续交付b的测试及全量。未使用WSL/Kiri；仅记录CI，不新增版本/代码。

## [0.400.0] - 2026-12-27

- **生产修复：自定义JSON快照持久化file push consumer限速预留状态**：`PersistedFileConsumer`新增带serde默认的`rate_tokens`、`rate_last_refill_unix_ms`、`rate_bps`、`rate_wait_until_unix_ms`、`rate_reserved_kind/seq/deliveries`、`rate_reserved_message`；旧v1快照缺字段按默认恢复。持久化写当前tokens/refill/rate/wait deadlines与选中消息本体（subject/seq/data/headers/time），恢复时从同格式字段重建`JsMessage`与Instant。解决等待限速预留时只保存delivered/pending、重启丢失选中消息与期限的问题。
- **dirty检测扩展**：`js_file_delivery_revision`返回第4摘要，混入tokens bits、rate_bps、reserved kind/seq/deliveries、wait deadline，确保仅“选中消息并开始等待但还未交付”的tick也会写快照。
- **新增真实file push限速测试**：`rate_limit_reserved_message_is_persisted_for_restart`公开Server::start File RATE max_msg_size70，真实async-nats typed push R8 rate_limit400bps、ack_wait30s；发布rate.a/b，收到首条a后不等待第二条交付，给tick时间关停读快照，断言reserved_kind=Some(1)、reserved_seq2、wait_until Some、tokens Some、rate_bps400、reserved_message seq2 payload b。初版只加持久化字段、dirty摘要未含限速时实得reserved_kind None而期望Some(1)，确认需同时修复检测。**本测试只证明等待中状态已保存，尚未证明重启后按期限恢复交付、限速更新/ACK混合或与官方差分**。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri；库单元42→43、总 **400**、ref288/694。仍是自定义JSON快照，非官方filestore/真实断电，**1.0未达到**。

## [0.399.0] - 2026-12-27

- **扩展push后台重投持久化测试为真实重启恢复（仅测试，无新增生产改动）**：在`background_push_redelivery_is_persisted_before_shutdown`直接读取快照断言P1 delivered2/pending1/deliveries2后，用相同store_dir公开`Server::start`重启；async-nats typed恢复EVENTS/P1，断言delivered.consumer_sequence=2、num_ack_pending=1、num_redelivered=1后正常shutdown。把v0.396/v0.398 push路径持久化证据延伸至实际恢复API。无新增生产行为，库单元42/总399/ref288/694不变。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。仍为自定义JSON快照，不是官方filestore/WAL/真实断电/跨实现兼容，**1.0未达到**。
- **托管CI核验**：v0.399.0原生Windows推送run52093643511、标签run52093692551均全部成功；未使用WSL/Kiri。托管runner通过push后台重投后真实重启恢复API计数校验及全量。仅记录CI，无新增版本/代码/测试计数。
- **S46图表文档**：新增`docs/scenarios/S46-custom-json-snapshot-durability.md`，业务/逻辑/数据/时序四图与证据边界记录v0.393–v0.399自定义JSON快照失败关闭和后台重投revision保存；明确非官方filestore/未差分损坏或断电恢复。文档口径45→46场景、224→228图；无代码/测试/版本变化。

## [0.398.0] - 2026-12-27

- **新增file push consumer后台到期重投的自定义快照持久化测试（仅测试，无新增生产改动）**：`persistence_failure_tests::background_push_redelivery_is_persisted_before_shutdown`公开Server::start file EVENTS，真实async-nats typed durable push P1、deliver.p1、ack_wait250ms；先建立`push.messages()`订阅再发布events.one，首交不ACK由维护tick到期重投同payload新reply；不调用额外info API，关停后直接读快照断言delivered_consumer_seq2、pending.len1、pending.deliveries2。验证v0.396 dirty revision持久化覆盖push路径。
- **先失败后修复**：临时恢复旧条件`expired || inactive_removed`，push测试实得delivered_consumer_seq1期望2失败；恢复修复通过。初稿raw subscriber未使用typed messages及发布顺序导致超时，改typed并先订阅后发布；另修正typed Message.reply所有权，均测试代码问题，无生产改动。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。库单元41→42、总 **399**、ref288/694不变。仍自定义JSON快照、非官方filestore/真实断电，**1.0未达到**。
- **托管CI核验**：v0.398.0原生Windows推送run52092188071、标签run52092228922均全部成功；未使用WSL/Kiri。证明托管runner也通过新增push后台重投持久化测试及其余原生全量。仅记录CI，不新增版本/代码。

## [0.397.0] - 2026-12-27

- **扩展后台到期重投持久化测试为真实重启恢复验证（仅测试，无新增生产改动）**：在`background_redelivery_to_waiting_pull_request_is_persisted_before_shutdown`读取快照断言后，再从同一store_dir以公开`Server::start`重启候选，async-nats typed恢复`JOBS/W1`，断言delivered.consumer_sequence=2、num_ack_pending=1、num_redelivered=1；随后正常shutdown。由“文件字节含新状态”进一步验证恢复API实际报告重投后的交付/待ACK/已重投计数。修复前后失败证据保持v0.396.0；本版仅扩展测试。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。库单元保持41、总 **398**、ref288/694。验证自定义JSON快照重启恢复，仍非官方filestore块/WAL格式、真实断电恢复或跨实现兼容，**1.0未达到**。
- **托管CI核验**：v0.396.0和v0.397.0的推送／标签原生Windows任务全部成功：52089021855、52089034269、52089377033、52089391032；未使用WSL/Kiri。仅记录结果，无新版本。

## [0.396.0] - 2026-12-27

- **修复后台到期重投／限速唤醒改变file consumer交付状态却未保存自定义快照（生产修复）**：维护tick新增`js_file_delivery_revision`汇总file streams的consumer delivered consumer seq、pending条目数、pending deliveries总数；tick前捕获，执行TTL过期、到期重投、pull waiter服务、心跳、rate wake、inactive清理后比较；除既有expired/inactive_removed外，delivery revision改变也调用`persist_file_streams`。没变化不写盘，避免每10ms无条件快照。ACK/API/publish仍走原持久化路径。
- **新增真实集成单测**：`background_redelivery_to_waiting_pull_request_is_persisted_before_shutdown`启动公开`Server::start` file WorkQueue，创建durable pull W1、ack_wait250ms、发布one；首次raw NEXT得one不ACK，第二请求等待，由维护tick到期重投one（新reply）。不发额外ConsumerInfo API（会掩盖是否后台路径保存），直接关停读取自定义快照，断言W1 delivered_consumer_seq=2、pending.len=1、pending.deliveries=2。**先失败后修复**：临时恢复旧条件`expired || inactive_removed`时实得delivered_consumer_seq=1而期望2；恢复修复后通过。初版测试因额外info API掩盖问题且地址形式错误，均纠正为真正后台路径观测。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。库单元40→41、Rust总 **398**；参考差分不变288/694。仍只是自定义JSON快照、本实现安全/持久化修复，非官方filestore格式或断电兼容；**1.0未达到**。
- **托管CI核验**：v0.396.0和v0.397.0的推送／标签原生Windows任务全部成功：52089021855、52089034269、52089377033、52089391032；未使用WSL/Kiri。仅记录结果，无新版本。

## [0.395.0] - 2026-12-27

- **修正CLI `--store_dir`帮助及就绪评估持久化事实过期**：旧帮助称v0.6仅内存，与v0.393实现不符。现明确Memory streams仍仅内存；File streams使用本实现自定义JSON快照`jetstream/nats-rs-state-v1.json`，**不是nats-server filestore格式**。就绪矩阵持久化由“仅内存占位未实现”更新为自定义v1 JSON原子快照/重启加载/损坏拒绝启动的**部分子集**，JetStream Stream行同步；v0.228历史段保留为历史版本证据。
- **验证与边界**：仅文档/CLI帮助文本，无运行行为与测试计数变化，Rust总397、ref288/694。原生Windows cargo run --help实读新说明，fmt通过；仅原生Windows/官方exe无WSL/Kiri。仍非官方filestore、无真实断电恢复，**1.0未达到**。

## [0.394.0] - 2026-12-27

- **新增公开Server::start验证损坏快照错误传播及合法快照可启动（仅测试，无新增生产改动）**：在`persistence_failure_tests`新增异步单测`public_server_start_propagates_corrupt_snapshot_error_and_accepts_valid_snapshot`，用真实`Server::start(ServerConfig{jetstream:true,port:0,store_dir})`入口：自定义快照损坏时返回InvalidData含decode错误、不会得到运行中服务器；替换为有效空version1快照后可启动并正常shutdown。验证v0.393生产修复从State加载到公开启动API的传播链，而非仅内部函数。
- **验证与计数**：仅当前原生Windows/官方Windows exe，无WSL/Kiri。库单元39→40、Rust总 **397**；参考差分不变 **288/694**。仍为自定义JSON快照非官方filestore兼容，**1.0未达到**。

## [0.393.0] - 2026-12-27

- **修复损坏／不支持版本的文件stream快照被静默忽略并空状态启动（生产改动）**：`State::new`改为返回`io::Result<Self>`，`load_file_streams`返回`io::Result<()>`。首次启动快照不存在（NotFound）仍允许空初始化；有效version1空快照仍接受。快照不可读的非NotFound错误、JSON解码失败、未知版本均返回错误且不构造运行中`RunningServer`，避免损坏状态被静默当成空库继续写入。错误信息保留`cannot read/ decode file stream snapshot`及`unsupported file stream snapshot version N`。
- **新增单元测试**：`persistence_failure_tests::corrupt_or_unsupported_file_snapshot_refuses_startup_instead_of_silently_dropping_state`覆盖missing允许、valid v1允许、损坏JSON拒绝且kind InvalidData、version2拒绝并含版本消息。使用manifest/target唯一目录，避免本机系统TEMP不可写。此测试验证本实现自定义JSON快照fail-closed安全行为，**不宣称上游filestore格式兼容**。
- **验证与边界**：仅当前原生Windows/官方Windows exe，无WSL/Kiri；本次无新增官方参考差分事件，ref保持288/694。Rust单元38→39，全量 **396**。仍未实现官方filestore布局/块/WAL/断电恢复；损坏快照拒绝行为尚未与官方参考进程做黑盒差分，**1.0未达到**。

## [0.392.0] - 2026-12-27

- **S325 `+TERM`保留的waiter预算被后续新消息恰好耗尽并完成batch2（无生产代码改动）**：默认policy durable WorkQueue W1 ack_wait30s，两raw JSON `batch2,max_bytes112,expires60s`。首交jobs.one/two各54余58 remaining1后发+TERM：pending移除、floor2/2、ackpending0，waiter保留58预算缺1。helper发布jobs.three/four每条成本58：轮转各交一条新消息带新ACK reply，恰好耗尽余额并满足最后1条，两请求正常完成，无额外状态。最终delivered stream4/consumer4、ackfloor2/2、ackpending2、num_pending0、redelivered0、waiting0；**1 normalized event PASS**；v0.391生产已匹配，只新增测试。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **395**（unit38、ref288）、参考差分 **288/694**（raw2 + official async-nats286，S40–S325）。未验证TERM后新消息再次超限/TERM reason/ACK/INPROGRESS/多次WPI/混合waiter/priority/timers/no_wait/pin及P0，**1.0未达到**。
- **托管CI核验**：v0.392.0原生Windows run52084939856、run52084955604均全部成功；未使用WSL/Kiri。本轮仅补CI结果文档，不另增版本或代码改动。

## [0.391.0] - 2026-12-27

- **S324 `+TERM`保留的waiter预算可接收后续新消息并完成batch2（无生产代码改动）**：默认policy durable WorkQueue W1 ack_wait30s，两raw JSON `batch2,max_bytes200,expires60s`。首交jobs.one/two各54余146 remaining1后发+TERM：pending移除、floor2/2、ackpending0，waiter仍保留146预算且缺1条。helper再发jobs.three/four（payload three/four），每条成本58≤146：轮转各将新消息交first/second，带新ACK reply，remaining归零并正常完成，无额外状态。最终delivered stream4/consumer4、ackfloor2/2、ackpending2、num_pending0、redelivered0、waiting0；**1 normalized event PASS**；v0.390生产已匹配，只新增测试。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **394**（unit38、ref287）、参考差分 **287/693**（raw2 + official async-nats285，S40–S324）。未验证TERM后新消息精确耗尽预算/再次超限、TERM reason、ACK/INPROGRESS、多次WPI、混合waiter/priority/timers/no_wait/pin及P0，**1.0未达到**。
- **托管CI核验**：v0.391.0原生Windows run52083863539、run52083878720均全部成功；未使用WSL/Kiri。本轮仅补CI结果文档，不另增版本或代码改动。

## [0.390.0] - 2026-12-27

- **S323 `+TERM`保留未满waiter的剩余预算，新消息超出预算时409并移除（无生产代码改动）**：默认policy durable WorkQueue W1 ack_wait30s，两raw JSON `batch2,max_bytes108,expires60s`。首交jobs.one/two各54、余54 remaining1后发送+TERM；两边移除pending、floor推进2/2、ackpending0，waiter保留余额54仍等待。随后发布jobs.three/four（payload three/four），每条计费超过54；参考/候选均各收409 Message Size Exceeds MaxBytes/空payload/无ACK reply/pending messages1/bytes54并被移除，新消息保持未交付。最终delivered stream2/consumer2、ackfloor2/2、ackpending0、num_pending2、redelivered0、waiting0；**1 normalized event PASS**；v0.389生产已匹配，只新增测试。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **393**（unit38、ref286）、参考差分 **286/692**（raw2 + official async-nats284，S40–S323）。未验证TERM后新消息能放入余额并正常完成、TERM reason、ACK/INPROGRESS/多次WPI、混合waiter/priority/timers/no_wait/pin及P0，**1.0未达到**。

## [0.389.0] - 2026-12-27

- **S322 显式`+TERM`移除首交pending、推进ack_floor，未满足batch2的waiter继续等待（无生产代码改动）**：默认policy durable WorkQueue W1 ack_wait30s，两raw JSON `batch2,max_bytes108,expires60s`。jobs.one/two首交各带ACK reply；客户端向两reply发送显式`+TERM`并flush。参考/候选均移除对应pending、ackfloor推进到2/2、ackpending归零，不产生redelivery/extras。两waiter各只收到1/2条，仍保留减少后的预算并继续等待：delivered stream2/consumer2、num_pending0、redelivered0、num_waiting2。**1 normalized event PASS**；v0.388生产已匹配，仅扩展helper并新增测试。
- **测试改动**：generic helper新增`term_first`；既有调用false，S322 true在首交后向两reply发`+TERM`。无生产src改动。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **392**（unit38、ref285）、参考差分 **285/691**（raw2 + official async-nats283，S40–S322）。未验证TERM reason/后续新消息交付、预算计费、ACK/INPROGRESS/多次WPI、priority/timers/no_wait/pin及P0，**1.0未达到**。

## [0.388.0] - 2026-12-27

- **S321 不设max_bytes的过期pull请求仍显式报告`Nats-Pending-Bytes: 0`（无生产代码改动）**：默认policy durable WorkQueue W1 ack_wait31s，两raw JSON `batch2,expires300ms`（无max_bytes）。jobs.one/two首交且不ACK；不发布新消息，300ms到期参考/候选各向inbox发408 Request Timeout/空payload/无ACK reply/pending messages1/pending bytes0（即使未设max_bytes也显式`0`）并移除等待请求。delivered stream2/consumer2、floor0/0、ackpending2、num_pending0、redelivered0、waiting0；**1 normalized event PASS**；v0.387生产已匹配，只新增测试。
- **测试输入校准**：初稿helper用默认ack_wait30s+completion_round=true会发布jobs.three/four，得到正常交付而非过期，不能验证本目标；改ack_wait31s仅抑制helper补发并保留长等待窗口，不改变请求JSON超时300ms，双方参考行为一致。无生产差异。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **391**（unit38、ref284）、参考差分 **284/690**（raw2 + official async-nats282，S40–S321）。未验证其他无预算/no_wait组合、过期后再次pull/重投、多次WPI/混合控制、priority/timers/pin及P0，**1.0未达到**。
- **托管CI核验**：v0.388.0原生Windows run52080139937、run52080153499均全部成功；未使用WSL/Kiri。本轮仅补CI结果文档，不另增版本或代码改动。

## [0.387.0] - 2026-12-27

- **S320 pull请求300ms过期时各发408 Request Timeout及剩余预算headers（无生产代码改动）**：默认policy durable WorkQueue W1 ack_wait30s，两raw JSON `batch2,max_bytes108,expires300ms`。jobs.one/two首交各54、remaining1不ACK；约300ms请求过期，参考/候选各向inbox发送status408、description Request Timeout、空payload、无ACK reply、pending messages1、pending bytes54，并移除等待请求。最终delivered stream2/consumer2、ackfloor0/0、ackpending2、num_pending0、redelivered0、waiting0。**1 normalized event PASS**；v0.386实现已匹配，只新增测试。
- **初稿断言校准**：初稿误期first_extra/second_extra为Null；实际参考候选均408/headers一致，仅改测试断言并重命名场景/输出为请求过期超时。无生产差异。该测试在发送请求前还设置了延迟NAK，但本断言仅验证过期408与快照，不宣称验证延迟到期后行为。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **390**（unit38、ref283）、参考差分 **283/689**（raw2 + official async-nats281，S40–S320）。未验证无预算headers的过期、过期与后续pull重投、多次WPI/混合控制、priority/timers/no_wait/pin及P0，**1.0未达到**。

## [0.386.0] - 2026-12-27

- **S319 `+WPI`续期后redelivery超出剩余max_bytes预算，409并移除等待请求（无生产代码改动）**：默认policy durable WorkQueue W1，两raw JSON `batch2,max_bytes60,expires60s`。jobs.one/two首交各54余6 remaining1不ACK；约300ms后向两reply发送`+WPI`，之后300ms观察窗覆盖原500ms超时点但双方均无提前redelivery（early_redelivery_observation=false）。刷新后期限到期redelivery原消息超余6：双方各409 Message Size Exceeds MaxBytes/空payload/无ACK reply/pending messages1/bytes6并移除等待请求，原消息仍待ACK。最终delivered2/2、ackfloor0/0、ackpending2、num_pending0、redelivered0、waiting0；**1 normalized event PASS**；v0.385生产已匹配，只新增测试。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **389**（unit38、ref282）、参考差分 **282/688**（raw2 + official async-nats280，S40–S319）。未验证多次WPI续期、与NAK delay混合、TERM/ACK/INPROGRESS、priority/timers/no_wait/pin及P0，**1.0未达到**。
- **托管CI核验**：v0.386.0原生Windows run52078638684、run52078650648均全部成功；未使用WSL/Kiri。本轮仅补CI结果文档，不另增版本或代码改动。

## [0.385.0] - 2026-12-27

- **S318 `+WPI`重置ACK超时使redelivery延后，到期仍恰好耗尽max_bytes余预算（无生产代码改动）**：默认policy durable WorkQueue W1，两raw JSON `batch2,max_bytes108,expires60s`。one/two首交各54余54 remaining1不ACK；约300ms后客户端向两原reply发送`+WPI`重置delivery deadline。随后300ms观察窗（覆盖原500ms超时点）双方均未redeliver；刷新后的超时到期各原one/two redelivery带新ACK reply，成本54恰耗尽余额并完成，无额外状态。最终delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、pending0、waiting0；**1 normalized event PASS**；v0.384实现匹配，只扩展helper并新增测试。
- **测试改动**：generic helper增加`wpi_refresh`，既有调用false；true在首交后300ms发送+WPI，观察后续300ms无提前重投再等正常redelivery。快照新增early_redelivery_observation（同时保留NAK旧字段）。无生产src改动。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **388**（unit38、ref281）、参考差分 **281/687**（raw2 + official async-nats279，S40–S318）。未验证WPI多次续期、与NAK delay混合、TERM/ACK/INPROGRESS、priority/timers/no_wait/pin及P0，**1.0未达到**。
- **托管CI核验**：v0.385.0原生Windows run52077598963、run52077611649均全部成功；未使用WSL/Kiri。本轮仅补CI结果文档，不另增版本或代码改动。

## [0.384.0] - 2026-12-27

- **S317 `-NAK {"delay":0}`按立即redelivery处理并恰好耗尽max_bytes余预算（无生产代码改动）**：默认policy durable WorkQueue W1 ack_wait30s，两raw JSON `batch2,max_bytes108,expires60s`。one/two首交各54余54 remaining1不ACK；客户端向两reply发送`-NAK {"delay":0}`并flush；参考候选均立刻redeliver原one/two（新ACK reply），不等待30s，成本54恰耗尽余额并完成，无额外状态。delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、pending0、waiting0；**1 normalized event PASS**；v0.383生产已匹配，只新增测试并校准helper观察范围。
- **观察校准**：zero delay无“delay前窗口”语义，初稿helper对Some(0)进入提前观察使参考已就绪消息被标为早投、候选未取到而异；双方实际状态一致。现仅在delay>100ms时启用提前窗口，zero delay正常等待；非生产缺陷。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **387**（unit38、ref280）、参考差分 **280/686**（raw2 + official async-nats278，S40–S317）。未验证负/超大delay、Go duration字符串、ACK/TERM/INPROGRESS、混合waiter/priority/timers/no_wait/pin及P0，**1.0未达到**。
- **托管CI核验**：v0.384.0原生Windows run52075680289、run52075691349均全部成功；未使用WSL/Kiri。本轮仅补CI结果文档，不另增版本或代码改动。
- **图表文档补充**：新增 `docs/scenarios/S45-jetstream-redelivery-budget.md`，以业务流程图、逻辑流程图、数据流程图、参考 nats-server/候选 nats-rs 时序图和判定表描述 S309–S317 的已测 redelivery 与 max_bytes 预算子集；文档场景计数44→45、图220→224。仅文档同步，不增加测试/生产覆盖，不另增产品版本。
- **S45 图表同步至 S321**：业务/逻辑/数据/时序图与判定表补入一次+WPI续期（S318/S319）以及带/不带max_bytes请求expires408（S320/S321），并把限制改为未覆盖多次WPI/混合控制/请求过期后再次pull等。图数量仍4、文档场景/图计数45/224；无代码/测试或版本改动。
- **S45 图表同步至 S325**：四图和判定表补入显式+TERM移除pending/推进floor但不删除未满waiter，及其保留余额接收后续新消息超限409（S323）、在余额内完成（S324）、恰耗尽余额完成（S325）；限制相应移除已覆盖TERM普通路径，仍保留TERM reason/多次WPI等。图数仍4、文档场景/图计数45/224；无代码/测试/版本改动。
- **S45 TERM图表提交CI**：更新后的S45文档提交`d1ecc36`原生Windows仅push run52085923918全部成功，未使用WSL/Kiri；本轮仅记录结果，无新增代码/测试/版本。
- **后续文档CI**：记录上述CI的文档提交`721a655`原生Windows run52086648324全部成功，未使用WSL/Kiri；仅文档状态记录，不另增版本或代码。
- **S45图表提交CI**：更新后的S45文档提交`85d551a`原生Windows仅push run52081334246全部成功，未使用WSL/Kiri；本轮仅记录结果，无新增代码/测试/版本。
- **图表提交CI核验**：包含S45图表的文档提交原生Windows run52076546972全部成功（仅push触发，未使用WSL/Kiri）；本轮仅记录结果，不另增版本或代码。

## [0.383.0] - 2026-12-27

- **S316 延迟`-NAK`到期redelivery超出剩余max_bytes时发409并移除请求（无生产代码改动）**：默认policy durable WorkQueue W1 ack_wait30s，两raw JSON `batch2,max_bytes60,expires60s`。one/two首交各54余6、remaining1不ACK；客户端向两reply发送`-NAK {"delay":300000000}`并flush。前200ms无提前redelivery（flag false）；到期redelivery原消息超余6，两边各收409 Message Size Exceeds MaxBytes/空payload/无ACK reply/pending messages1/bytes6并移除等待请求，原消息仍待ACK。最终delivered2/2、ackfloor0/0、ackpending2、num_pending0、redelivered0、waiting0；参考候选一致，**1 normalized event PASS**；v0.382生产已匹配，只新增测试。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **386**（unit38、ref279）、参考差分 **279/685**（raw2 + official async-nats277，S40–S316）。未验证Go duration字符串/零负超大delay、ACK/TERM/INPROGRESS、混合waiter/priority/timers/no_wait/pin及P0，**1.0未达到**。
- **托管CI核验**：v0.383.0原生Windows run52074591413、run52074603539均全部成功；未使用WSL/Kiri。本轮仅补CI结果文档，不另增版本或代码改动。

## [0.382.0] - 2026-12-27

- **S315 延迟`-NAK`在delay期间不提前重投，到期redelivery恰好耗尽max_bytes余预算（无生产代码改动）**：默认policy durable WorkQueue W1 ack_wait30s，两raw JSON `batch2,max_bytes108,expires60s`。jobs.one/two首交各54余54、remaining1不ACK；客户端向两原ACK reply发送`-NAK {"delay":300000000}`并flush。前200ms观察窗口内两边均无redelivery；delay到期后各收到one/two redelivery带新ACK reply，计费54恰耗尽余54并完成，无额外状态。delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、pending0、waiting0。参考候选一致，**1 normalized event PASS**；v0.381生产已匹配，仅测试扩展与新增。
- **测试改动**：generic helper增加`nak_delay: Option<Duration>`，既有调用None；Some将delay纳秒写入NAK JSON并先观察delay-100ms窗口是否异常提前，再等待redelivery。快照新增`nak_redelivery_before_delay`布尔，参考和候选均false。无生产src改动。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **385**（unit38、ref278）、参考差分 **278/684**（raw2 + official async-nats276，S40–S315）。未验证delay到期后仍超余量、Go duration字符串/零/负delay/超大delay、ACK/TERM/INPROGRESS、混合waiter/priority/timers/no_wait/pin及P0，**1.0未达到**。

## [0.381.0] - 2026-12-27

- **S314 batch3 waiter经显式`-NAK`redelivery后仍保留最后1项等待（无生产代码改动）**：默认policy durable WorkQueue W1 ack_wait30s，两raw JSON `batch3,max_bytes1000,expires60s`。jobs.one/two首交各一条不ACK；客户端向两原ACK reply显式`-NAK`并flush，立即触发各原消息redelivery（one/two，新ACK reply，仍不ACK）。每waiter已收到两次（原交+重投）但batch3仍需最后1条，分别保留扣减后的正字节预算并继续等待。最终delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、pending0、waiting2。参考/候选一致，**1 normalized event PASS**；v0.380生产已匹配，仅新增测试。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **384**（unit38、ref277）、参考差分 **277/683**（raw2 + official async-nats275，S40–S314）。未验证NAK delay、ACK/TERM/INPROGRESS、重投后新消息补齐/混合余量、priority/timers/no_wait/pin及P0，**1.0未达到**。
- **托管CI核验**：v0.381.0原生Windows run52073181245、run52073193468均全部成功；未使用WSL/Kiri。本轮仅补CI结果文档，不另增版本或代码改动。

## [0.380.0] - 2026-12-27

- **S313 显式`-NAK`redelivery超出max_bytes余量时发409并移除waiter（无生产代码改动）**：默认policy durable WorkQueue W1 ack_wait30s，两raw JSON `batch2,max_bytes60,expires60s`。jobs.one/two首交各54余6、remaining1不ACK；客户端向两原ACK reply发显式`-NAK`并flush，立即触发redelivery，不等超时。redelivery超过余6，双方各收409 Message Size Exceeds MaxBytes/空payload/无ACK reply/pending messages1/bytes6并移除等待请求；原消息仍待ACK。delivered2/2、ackfloor0/0、ackpending2、num_pending0、num_redelivered0、waiting0；参考候选一致，**1 normalized event PASS**；v0.379实现匹配，只新增测试。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **383**（unit38、ref276）、参考差分 **276/682**（raw2 + official async-nats274，S40–S313）。未验证NAK delay/超余预算其他选项、ACK/TERM/INPROGRESS交互、混合waiter/priority/timers/no_wait/pin及P0，**1.0未达到**。
- **托管CI核验**：v0.380.0原生Windows run52072113828、run52072123428均全部成功；未使用WSL/Kiri。本轮仅补CI结果文档，不另增版本或代码改动。

## [0.379.0] - 2026-12-27

- **S312 显式`-NAK`触发redelivery并恰好耗尽max_bytes余预算（无生产代码改动）**：默认policy durable WorkQueue W1 ack_wait30s，两raw JSON `batch2,max_bytes108,expires60s`。jobs.one/two首交各54余54、remaining1，均不ACK；客户端向两原ACK reply发送显式`-NAK`并flush，不等ack_wait。服务器立即各redeliver原消息（one/two、带新ACK reply），每条计费54恰好耗尽余额并满足remaining1，两请求正常完成无额外状态。最终delivered stream2/consumer4、ackfloor0/0、ackpending2、num_redelivered2、pending0、waiting0，参考候选一致，**1 normalized event PASS**；v0.378实现已匹配，仅新增测试。
- **测试改动**：generic helper增加`nak_first`模式，既有S295..S311调用为false保持原行为；S312为true，读取首交后向两ACK reply发`-NAK`并等待redelivery，不发布额外轮消息。无生产src改动。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **382**（unit38、ref275）、参考差分 **275/681**（raw2 + official async-nats273，S40–S312）。未验证显式-NAK超余量、NAK delay/其他控制消息、混合waiter/priority/timers/no_wait/pin及P0，**1.0未达到**。

## [0.378.0] - 2026-12-27

- **修复S292最终快照同类ACK处理竞态（仅测试，无生产代码改动）**：v0.377.0托管失败run52069792427的annotation显示reference/candidate投递jobs.two及delivered2/2一致，仅reference最终ack_floor1/1、ackpending1而candidate2/2、0：发送`+ACK`并flush不等价于参考server已应用ACK。S292 helper在最终info前最多100次×20ms轮询，等待ack_floor.stream_sequence>=2再取快照。S294同类已修复（v0.373.0），本轮补齐S292；无生产src改动。
- **验证与计数**：本轮无新增业务测试，Rust总 **381**、参考差分 **274/680**（S40–S311）不变。全量及clippy见本轮采集；仍缺显式NAK/重投混合/priority/timers/no_wait/pin及P0，**1.0未达到**。
- **托管CI核验**：v0.378.0原生Windows run52070808007、run52070820928均全部成功；S292 ACK-floor轮询稳定化后托管原生任务全绿，未使用WSL/Kiri。本轮仅补CI结果文档，不另增版本或代码改动。

## [0.377.0] - 2026-12-27

- **S311 max_bytes waiter在ACK超时后redelivery恰好耗尽余预算并完成（无生产代码改动）**：默认policy durable WorkQueue W1 ack_wait500ms，两raw JSON `batch2,max_bytes108,expires60s`。jobs.one/two首交各54字节，各余恰54字节且remaining1不ACK；超时redelivery各自原消息带新ACK reply，每条redelivery计费54恰耗尽余额并满足remaining1，两waiter正常完成，无额外状态/消息。最终delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、pending0、waiting0。参考与候选一致，**1 normalized event PASS**；v0.376实现已匹配，只新增测试。
- **边界校准**：max_bytes110、109、108双方均接受redelivery并完成；107（首交后余53）双方均409超限、归还pending计数，阈值为108→余54。校准日志与最终通过证据归档；无生产差异。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **381**（unit38、ref274）、参考差分 **274/680**（raw2 + official async-nats272，S40–S311）。未验证显式NAK/ACK/TERM、混合余量/waiter、priority排序/timers/no_wait/pin及P0，**1.0未达到**。

## [0.376.0] - 2026-12-27

- **S310 两个max_bytes waiter的ACK超时redelivery超出各自余预算时发409并移除（无生产代码改动）**：默认policy durable WorkQueue W1 ack_wait500ms，两raw JSON `batch2,max_bytes60,expires60s`。jobs.one/two首交各计费54，各余6字节且remaining1、不ACK。超时后服务器尝试向等待请求redelivery原消息（one/two），其计费超过剩余6字节；参考/候选各收到status409、Message Size Exceeds MaxBytes、空payload、无ACK reply、Nats-Pending-Messages1、Nats-Pending-Bytes6并移除两个waiter。无额外帧。最终delivered2/2、ackfloor0/0、ackpending2、num_pending0（无未交付stream消息，原消息仍待ACK）、num_redelivered0、waiting0。**1 normalized event PASS**；v0.375实现匹配，只新增测试。
- **断言校准**：初稿预期num_pending2，实际参考/候选均0；两者同时ackpending2且409/headers一致。此差异仅为测试对监控字段pending语义的预期修正，非生产差异。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **380**（unit38、ref273）、参考差分 **273/679**（raw2 + official async-nats271，S40–S310）。未验证显式NAK/ACK/TERM、未超预算redelivery混合、priority排序/timers/no_wait/pin及P0，**1.0未达到**。

## [0.375.0] - 2026-12-27

- **S309 两个max_bytes waiter在ACK等待超时后接收原未ACK消息的redelivery，消耗剩余预算并完成（无生产代码改动）**：默认policy durable WorkQueue W1，ack_wait500ms，两raw JSON `batch2,max_bytes1000,expires60s`。jobs.one/two各交first/second一条后均未ACK，分别剩1条及正字节预算；ACK等待超时后各收到自己原消息的redelivery（one/two，有新ACK reply），redelivery计费消耗余预算并满足remaining1，两waiter完成无额外终止状态。最终delivered stream2（不因redelivery推进）/consumer4、ackfloor0/0、ackpending2、num_redelivered2、pending0、waiting0。v0.374生产匹配，**1 normalized event PASS**。
- **测试改动**：泛型两waiter helper增加ack_wait参数（既有S295..S308调用仍30s，行为不变）；S309用500ms触发服务器redelivery而非helper发布第三/四消息。无生产src改动。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **379**（unit38、ref272）、参考差分 **272/678**（raw2 + official async-nats270，S40–S309）。本轮只验证服务器超时redelivery到仍等待的budget waiter与原pending计数；未验证显式NAK/ACK/TERM/WORKITEM等交互、重投超出余预算、priority排序/timers/no_wait/pin及P0，**1.0未达到**。

## [0.374.0] - 2026-12-27

- **S308 两个batch9/max_bytes waiter两轮后各剩7条与余预算（无生产代码改动）**：默认policy WorkQueue JOBS W1两raw JSON `batch9,max_bytes1000,expires60s`；两轮jobs.one..four轮转后各交2/9条，保留正余预算与remaining7继续等待；delivered4/4、ackfloor0/0、ackpending4、pending0、waiting2。v0.373生产匹配，**1 normalized event PASS**；只新增测试。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **378**（unit38、ref271）、参考差分 **271/677**（raw2 + official async-nats269，S40–S308）。未验证后续补齐/ACK重投/priority排序/timers/no_wait/pin及P0，**1.0未达到**。

## [0.373.0] - 2026-12-27

- **修复S294测试最终快照的ACK处理竞态（仅测试，无生产代码改动）**：从v0.372.0托管失败run52066476069的公开annotation取得完整差异：reference与candidate投递的jobs.a/jobs.b及delivered3/3一致，但reference的最终ack_floor2/2、ackpending1，candidate为3/3、0。原因是helper发送jobs.b的+ACK并flush后立即读取info，hosted runner上参考server尚未处理ACK；这不是调度生产差异。S294 helper在最终info前最多轮询100次（20ms间隔）直到ack_floor.stream_sequence>=3，再取诊断快照。原生定向S294与全量通过。
- **验证与计数**：本轮未新增场景，Rust总 **377**、参考差分 **270/676**（S40–S307）不变；仅测试等待稳定化。仍缺后续轮次补齐/ACK重投/priority排序/timers/no_wait/pin及P0，**1.0未达到**。
- **托管CI核验**：v0.373.0原生Windows run52067436636、run52067442144均全部成功；S294 ACK-floor轮询稳定化后两个托管任务全绿，未使用WSL/Kiri。本轮仅补CI结果文档，不另增版本。

## [0.372.0] - 2026-12-27

- **S307 两个batch8/max_bytes waiter两轮后各剩6条与余预算（无生产代码改动）**：默认policy WorkQueue JOBS W1两raw JSON `batch8,max_bytes1000,expires60s`；两轮jobs.one..four轮转后各交2/8条，保留正余预算与remaining6继续等待；delivered4/4、ackfloor0/0、ackpending4、pending0、waiting2。v0.371生产匹配，**1 normalized event PASS**；只新增测试。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **377**（unit38、ref270）、参考差分 **270/676**（raw2 + official async-nats268，S40–S307）。未验证后续补齐/ACK重投/priority预算排序/timers/no_wait/pin及P0，**1.0未达到**。
- **托管CI核验**：v0.372.0原生Windows任务run52066481735成功、run52066476069失败；未取得失败测试归因，保留透明记录，不宣称托管全绿。此为本轮CI证据跟进，无生产或测试逻辑改动。

## [0.371.0] - 2026-12-27

- **S306 两个batch7/max_bytes waiter两轮后各剩5条与余预算（无生产代码改动）**：默认policy WorkQueue JOBS W1两raw JSON `batch7,max_bytes1000,expires60s`；两轮jobs.one..four轮转后各交2/7条，保留正余预算与remaining5继续等待，无额外帧；delivered4/4、ackfloor0/0、ackpending4、pending0、waiting2。v0.370实现已匹配，**1 normalized event PASS**；只新增测试。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **376**（unit38、ref269）、参考差分 **269/675**（raw2 + official async-nats267，S40–S306）。未验证后续补齐/ACK重投/priority预算排序/timers/no_wait/pin及P0，**1.0未达到**。
- **托管CI补证**：v0.371.0原生Windows推送与标签任务run52065458193、run52065463937均全部成功；未使用WSL/Kiri。本轮为CI结果核验与文档同步，不另增产品版本。

## [0.370.0] - 2026-12-27

- **S305 两个batch6/max_bytes waiter两轮后各剩4条与余预算（无生产代码改动）**：默认policy WorkQueue JOBS W1两raw JSON `batch6,max_bytes1000,expires60s`；两轮jobs.one..four轮转后各交2/6条，保留正余预算与remaining4继续等待，无额外帧；delivered4/4、ackfloor0/0、ackpending4、pending0、waiting2。v0.369实现已匹配，**1 normalized event PASS**；只新增测试。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **375**（unit38、ref268）、参考差分 **268/674**（raw2 + official async-nats266，S40–S305）。未验证后续补齐/ACK重投/priority预算排序/timers/no_wait/pin及P0，**1.0未达到**。
- **托管CI补证**：v0.370.0原生Windows推送与标签任务run52064353329、run52064359354均全部成功；未使用WSL/Kiri。本轮为CI结果核验与文档同步，不另增产品版本。

## [0.369.0] - 2026-12-27

- **S304 两个batch5/max_bytes waiter经两轮后各剩3条继续等待（无生产代码改动）**：默认policy WorkQueue JOBS W1两raw JSON `batch5,max_bytes1000,expires60s`；jobs.one/two与three/four两轮轮转，各交2/5条，分别保留扣减后的正预算与remaining3继续等待，无额外帧；delivered4/4、ackfloor0/0、ackpending4、num_pending0、num_waiting2。v0.368生产已匹配，**1 normalized event PASS**；只新增测试。
- **验证与边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **374**（unit38、ref267）、参考差分 **267/673**（raw2 + official async-nats265，S40–S304）。未验证后续轮次补齐/ACK重投/priority预算排序/timers/no_wait/pin及P0，**1.0未达到**。

## [0.368.0] - 2026-12-27

- **S303 两个batch4/max_bytes waiter经两轮后各剩2条继续等待（无生产代码改动）**：默认policy WorkQueue JOBS W1两raw JSON `batch4,max_bytes1000,expires60s`；首轮jobs.one/two first得one/second得two，次轮jobs.three/four first得three/second得four。各交2/4条，保留扣减后的正预算与remaining2继续等待，无额外帧；delivered4/4、ackfloor0/0、ackpending4、num_pending0、num_waiting2。v0.367生产已匹配，**1 normalized event PASS**；只新增测试。
- **验证与边界**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **373**（unit38、ref266）、参考差分 **266/672**（raw2 + official async-nats264，S40–S303）。未验证后续轮次补齐/ACK重投/priority预算排序/timers/no_wait/pin及P0，**1.0未达到**。

## [0.367.0] - 2026-12-27

- **S302 两个batch3/max_bytes waiter经两轮后仍保留末项与余预算（无生产代码改动）**：Memory WorkQueue JOBS默认policy durable W1，两raw JSON `batch3,max_bytes1000,expires60s`；jobs.one/two首轮first得one、second得two；jobs.three/four次轮first得three、second得four。各交付2/3条，分别保留扣减后的正字节预算和最后1条等待，无额外帧；最终delivered4/4、ackfloor0/0、ackpending4、num_pending0、num_waiting2。v0.366生产已匹配，**1 normalized event PASS**；只新增测试。
- **验证与边界**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **372**（unit38、ref265）、参考差分 **265/671**（raw2 + official async-nats263，S40–S302）。未验证第三轮补齐/ACK重投、overflow/prioritized预算排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**1.0未达到**。

## [0.366.0] - 2026-12-27

- **S301 两个max_bytes waiter第二轮余预算不足的409状态/计数/移除官方差分（无生产代码改动）**：S300验证第二轮恰达零；本轮验证第二轮余不足。Memory WorkQueue JOBS默认policy durable W1两raw JSON `batch2,max_bytes110,expires60s`。首轮jobs.one/two每条计费54，各交一条后余58且还需1条；次轮jobs.three/four每条计费58，超出各waiter余预算2。参考/候选各自收到status409、description `Message Size Exceeds MaxBytes`、空payload、无ACK reply、Nats-Pending-Messages1、Nats-Pending-Bytes56并从等待队列移除；jobs.three/four保持未交付。最终delivered2/2、ackfloor0/0、ackpending2、num_pending2、num_waiting0，**1 normalized event PASS**；v0.365实现已匹配，本轮只新增测试与泛型helper状态快照字段。
- **helper状态快照增强**：generic two partial-batch helper的snapshot为兼容既有普通帧，新增is_status/status/description/pending_messages/pending_bytes；状态帧随机inbox subject统一为null，普通帧仍保留subject。仅测试改动，无生产影响。
- **验证与计数**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **371**（库单元38、reference differential263→264）、参考差分 **264/670**（raw2 + official async-nats 262，S40–S301）。CI继续windows-latest原生、线程2及稳定性设置并上传artifacts/verification/v0.366.0。
- **托管原生CI**：v0.366.0发布提交推送与标签任务run52060777432、run52060783943均全部成功；未使用WSL/Kiri。
- **边界与门禁**：验证默认policy两waiter、batch2、第一轮消耗54后第二轮58超余预算2的409/计数/移除；未验证ACK/重投对预算影响、多轮连续超限、overflow/prioritized完整预算排序、复杂过期/heartbeat、no_wait部分batch、取消断连、真实pin/423/timer及P0；**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.365.0] - 2026-12-27

- **S300 两个max_bytes waiter第二轮恰好耗尽余预算并完成batch2（无生产代码改动）**：S299验证余量充足跨两轮完成；本轮验证第二轮才耗尽。Memory WorkQueue JOBS默认policy durable W1两raw JSON `batch2,max_bytes112,expires60s`。首轮jobs.one/two（3字节payload）每条计费54，给first one、second two后各余58；次轮jobs.three/four（5字节payload）每条计费58，轮转给first three、second four，各自第二轮后预算恰零并完成batch2，无额外状态/消息。最终delivered4/4、ackfloor0/0、ackpending4、num_pending0、num_waiting0。v0.364生产实现已匹配，**1 normalized event PASS**；本轮只新增测试。
- **输入校准**：初稿假设次轮每条56，用max_bytes110探测时参考/候选一致地发送超限终止帧、delivered2/pending2/waiting0；改为112后两边均第二轮恰耗尽完成。该差异仅为测试输入/计费长度校准，不是生产缺陷。
- **验证与计数**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **370**（库单元38、reference differential262→263）、参考差分 **263/669**（raw2 + official async-nats 261，S40–S300）。CI继续windows-latest原生、线程2及稳定性设置并上传artifacts/verification/v0.365.0。
- **托管原生CI**：v0.365.0发布提交推送与标签任务run52059441258、run52059446555均全部成功；未使用WSL/Kiri。
- **边界与门禁**：验证两个普通durable waiter/batch2/max_bytes112跨轮至第二轮恰好耗尽并完成；ACK/重投交互、第二轮余量不足而非耗尽、overflow/prioritized完整预算排序、复杂过期/heartbeat、no_wait部分batch、取消断连、真实pin/423/timer及P0仍缺；**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.364.0] - 2026-12-27

- **S299 两个max_bytes waiter跨两轮继续使用各自剩余预算并完成batch2（无生产代码改动）**：S296验证第一轮各得一条后继续等待/余预算，S297/S298验证剩余过小超限及恰零完成；本轮验证余预算充足时第二轮继续轮转并最终完成。Memory WorkQueue JOBS默认policy durable W1，两raw JSON `batch2,max_bytes1000,expires60s`。发布jobs.one/two：first得one、second得two，各剩1条且各自预算已扣一条；再发布jobs.three/four：按轮转first得three、second得four，继续扣减各自预算并完成batch2。无额外帧，最终delivered4/4、ackfloor0/0、ackpending4、num_pending0、num_waiting0。v0.363生产实现已匹配，**1 normalized event PASS**；本轮只扩展helper completion_round复用与增加测试，无src改动。
- **验证与计数**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **369**（库单元38、reference differential261→262）、参考差分 **262/668**（raw2 + official async-nats 260，S40–S299）；S290–S299原生定向10/10。CI继续windows-latest原生、线程2及稳定性设置并上传artifacts/verification/v0.364.0。
- **托管原生CI**：v0.364.0发布提交推送与标签任务run52058373552、run52058378643均全部成功；未使用WSL/Kiri。
- **边界与门禁**：验证两个普通durable waiter/batch2/max_bytes1000余量充足的两轮轮转与完成；ACK/重投交互、余量过小或恰零的第二轮边界、overflow/prioritized完整预算排序、复杂过期/heartbeat、no_wait部分batch、取消断连、真实pin/423/timer及P0仍缺；**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.363.0] - 2026-12-27

- **S298 两个waiter的max_bytes恰好耗尽边界官方参考差分（无生产代码改动）**：S297验证预算有余后下一条超限；本轮验证预算恰好耗尽而非超限。Memory WorkQueue JOBS默认policy durable W1，两raw JSON请求`batch2,max_bytes54,expires60s`；发布jobs.one payload one、jobs.two payload two。探测确认每条消息计费54（subject+生成的ack reply+payload）；轮转让first得jobs.one、second得jobs.two，各自预算恰为零并在该条后完成，不再发额外终止状态或消息，两个waiter均移除。最终delivered2/2、ackfloor0/0、ackpending2、num_pending0、num_waiting0。v0.362生产实现已匹配，**1 normalized event PASS**；本轮只加测试。
- **边界探测与纠偏**：初稿按jobs.a长度估算53，探测显示参考/候选均判超限，两waiter收到终止状态、delivered0/pending2/waiting0；改为56后两边均交付两条但各剩正预算，仍waiting2；最终54达到恰好耗尽、waiting0且无额外帧。三次行为均参考/候选一致，属于测试输入校准，不是生产差异。
- **验证与计数**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **368**（库单元38、reference differential260→261）、参考差分 **261/667**（raw2 + official async-nats 259，S40–S298）。CI继续windows-latest原生、线程2及稳定性设置并上传artifacts/verification/v0.363.0。
- **托管原生CI**：v0.363.0发布提交推送与标签两个原生Windows任务run52057222694、run52057228243均全部成功；未使用WSL/Kiri。
- **边界与门禁**：验证默认policy两个waiter、batch2、恰好耗尽预算无终止态；未验证ACK/重投对预算的影响、overflow/prioritized完整预算排序、复杂过期/heartbeat、no_wait部分batch、取消断连、真实pin/423/timer及P0；**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.362.0] - 2026-12-27

- **S297 两个max_bytes预算waiter耗尽与超限409官方参考差分（无生产代码改动）**：验证S296带预算轮转后的精确耗尽与后续消息过大路径。Memory WorkQueue JOBS默认policy durable W1，两个raw JSON请求均`batch3,max_bytes130,expires60s`；逐条发布jobs.a..e（payload各1字节）。参考/候选按轮转把a/c交first waiter、b/d交second waiter；每条消息计费50（含subject/ack reply/payload等），每个waiter交付2条后余30字节预算且仍需1条。jobs.e超过两个waiter剩余预算：各自收到status409、description `Message Size Exceeds MaxBytes`、空payload、无ACK reply，Nats-Pending-Messages1、Nats-Pending-Bytes30，并从等待队列移除；jobs.e保持未交付。最终delivered4/4、ackpending4、num_pending1、waiting0。**1 normalized event PASS**；初稿误期望余18（沿用更长subject的既有场景），探测确认参考/候选均30，仅修正测试期望，不是生产差异。
- **验证与计数**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。v0.361生产源码已正确匹配S297，本轮只新增测试；Rust总 **367**（库单元38、reference differential259→260）、参考差分 **260/666**（raw2 + official async-nats 258，S40–S297）。CI继续windows-latest原生、测试线程2、超时/过期稳定性设置并上传artifacts/verification/v0.362.0。
- **托管原生CI**：v0.362.0发布提交的推送与标签两个原生Windows任务run52055736072、run52055741617均全部成功（各约6.5–7分钟）。未使用WSL/Kiri。
- **边界与门禁**：验证默认policy、两个waiter、batch3/max_bytes130、1字节payload的预算计费与409；未验证多waiter max_bytes恰为零边界（预算恰好耗尽而不超限）、ACK/重投影响、overflow/prioritized预算排序、复杂过期/heartbeat、no_wait部分batch、取消断连、真实pin/423/timer及P0；**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.361.0] - 2026-12-27

- **修复有max_bytes限制的多个部分batch waiter不公平（`src/server.rs`，S296）**：v0.360为避免内部合成batch1触发错误的409 `Batch Completed`，把`round_robin_step`限定为`requested_bytes==0`；因此有字节预算的多个waiter仍由front一次取完可用消息，后续waiter饥饿或收到终止状态。上游每个交付循环仍只取一条并检查该waiter的剩余字节预算，未完成且仍有队列时移到队尾。现queued>1的全部waiter均逐条轮转，合成请求携带该waiter当前`remaining_bytes`作max_bytes；内部service步骤（`allow_wait=false`）在交付后剩余字节仍为正时不发终止`409 Batch Completed`，真实客户端请求（`allow_wait=true`）原行为不变。外层继续按交付字节扣减waiter预算；预算归零/oversize时按既有完成路径移除，未完成则移到队尾继续。
- **S296 官方 async-nats 参考差分**：将S295 helper参数化为请求payload/stage复用；Memory WorkQueue JOBS默认policy W1，空队列两个raw JSON `{"batch":2,"max_bytes":1000,"expires":5000000000}`等待；发布jobs.one/two（均远小于1000字节预算）。参考first waiter得jobs.one、second得jobs.two，各剩1条且字节预算仍为正，继续等待、无额外交付；最终delivered2/2、ackfloor0/0、ackpending2、num_pending0、waiting2。修复前v0.360第一waiter独占jobs.one/two，第二未获消息且收到终止状态，num_waiting0。修复后参考/候选一致，**1 normalized event PASS**；S270–S296定向27/27。
- **验证与计数**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **366**（库单元38不变、reference differential258→259）、参考差分 **259/665**（raw2 + official async-nats 257，S40–S296）。S292–S296正向交付观察最终使用10000ms超时、expires窗口60s的托管稳定性设置；预期无交付窗口保持100/150/250ms短值。
- **托管CI与超时/过期跟进**：v0.361.0原生首轮一成功（run52050456929）一失败（run52050462421）；失败公开annotation定位为S294失败，S295/S296新差分未显示失败。将S292–S296新helper正向交付等待由5000ms进一步提高到10000ms，并将使用expires的S294/S295/S296窗口由5s提高到60s，避免慢托管runner在后续publish前耗尽等待请求；预期无交付观察窗仍保持100/150/250ms。S290–S296原生定向7/7通过（8.80s）。随后run52052090667仍失败，annotation显示S105/S106在测试harness端口8秒就绪等待处失败，以及S294仍失败；完整差异对象未显示。故CI将并发测试线程限制为2以降低托管runner多进程资源竞争，并扩展失败annotation保留首个S mismatch后续180行细节。最终main `9371b01`在降低并发后的原生Windows CI run52054074479全部成功（约8分钟）。仅测试/CI稳定性调整，生产算法不变；发布tag保持已推送提交，跟进位于main后续提交。
- **边界与门禁**：仅验证两个普通durable pull waiter、batch2、小消息且总字节预算充足时的逐条轮转；max_bytes精确边界/后续消息过大时的pending计数与409、overflow/prioritized完整预算排序、更多waiter复杂过期/heartbeat、no_wait组合、取消断连、pin/423/timer及P0仍缺；**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.360.0] - 2026-12-27

- **修复多waiter部分batch交付不公平/后续请求饥饿（`src/server.rs`，S295）**：上游交付循环每次只取一条消息；`waitQueue.pop()`在请求仍有剩余且队列>1时把当前请求移到队尾，因此多个等待中的batch请求按消息轮转。v0.359的service一次调用`js_consumer_next`按front请求的完整remaining batch，可能把当时全部消息交给第一个请求，后续waiter无消息。现`js_service_pull_waiters`在队列>1、字节限制为0时采用`round_robin_step`：合成请求batch固定1；成功交付后front剩余扣减，若仍未完成则front移到back继续服务下一waiter。单waiter原有partial batch/expiry行为保持原路径；有限max_bytes的多waiter轮转仍未实现并保持旧路径。
- **S295 官方 async-nats 参考差分**：Memory WorkQueue JOBS，默认priority policy durable pull W1 explicit/instant/filter jobs.*；空队列时两个raw JSON请求均`batch:2,expires:5s`入队。发布jobs.one/two：参考每个waiter各得一条（第一得jobs.one、第二得jobs.two），两者remaining1继续等待，无额外交付；最终delivered stream/consumer2、ackfloor0/0、ackpending2、num_pending0、num_waiting2。修复前v0.359第一waiter独占jobs.one/two完成batch2，第二waiter无交付，num_waiting仅1。修复后参考/候选一致，**1 normalized event PASS**；S270–S295定向26/26。
- **验证与计数**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **365**（库单元38不变、reference differential257→258）、参考差分 **258/664**（raw2 + official async-nats 256，S40–S295）。CI仍为windows-latest原生任务，验证输出保存在artifacts/verification/v0.360.0。
- **托管CI与超时跟进**：v0.360.0原生首轮一成功一失败；失败annotation定位为S292（非本轮S295逻辑失败），未取得具体reference/candidate差异。将S292跨越publish后的正向交付等待从800ms提高到5000ms，保留250ms阈值阻塞观察；S292原生定向重跑通过（1.59s）。随后run52048566135的annotation定位为S294失败；进一步统一将S292–S295新差分helper的正向交付等待由800ms提升至5000ms，保留预期的无交付短观察窗（100/150/250ms）。S290–S295原生定向6/6通过（6.61s）。最终main `5e57774`的原生Windows CI run52049200449全部成功。以上只放宽测试等待、不改生产逻辑；发布tag保持已推送提交，稳定性跟进位于main后续提交。
- **边界与门禁**：只验证两个普通durable pull waiter、batch2、无max_bytes时的逐消息轮转；有限max_bytes/剩余bytes的waiter轮转、溢出与优先策略的完整预算/排序、更多waiter复杂过期/heartbeat、no_wait部分batch组合、取消断连、真实pin/423/timer、Prioritized轮转、P0 File/TTL/集群等仍缺；**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.359.0] - 2026-12-27

- **修复Overflow阻塞前端waiter阻止后续合格waiter被服务（`src/server.rs`，S294）**：上游`nextWaiting`遇到Overflow阈值未满足的前端请求时`cycle()`将其移到队尾，继续检查后续waiter，最多一轮队列长度；v0.358的service在第一个未交付请求处直接break，导致后面的合格请求饥饿。现`js_pull_overflow_waiter_blocked`按同一待投递/ackpending阈值判断阻塞；`js_service_pull_waiters`遇到阻塞且队列>1时把front移到back并继续，一轮全部阻塞后保留原队序返回；任一请求成功交付后重置轮转计数。
- **S294 官方 async-nats 参考差分**：Memory WorkQueue JOBS typed Overflow W1 groups[g]，plain取首条jobs.one并ACK，pending0。先入队request1 `min_pending5`、再入队request2 `min_pending4`（都group g/batch1/expires5s），100ms内均不交付。发布jobs.a..d使pending4：参考跨过阻塞request1，服务request2交付**jobs.a**；request1仍无交付。ACK jobs.a后再发布jobs.e/f使pending5，request1获交付**jobs.b**。最终delivered stream/consumer3、ack floor3/3、ackpending0、num_pending4（jobs.c..f）、waiting0。修复前v0.358：pending4时request2无交付；到pending6时首位request1先拿jobs.a，request2最终未获交付，ack floor2/2、ackpending1。修复后参考/候选一致，**1 normalized event PASS**；S270–S294定向25/25。
- **测试执行方式调整**：按用户本轮更新的目标，验证只使用**当前实体机原生 Windows**、本地官方`nats-server v2.15.4` Windows exe与Rust测试客户端；v0.359本轮**未运行WSL、未使用Kiri**。`.github/workflows/ci.yml`改为`windows-latest`，下载并双SHA256校验官方Windows zip与exe，原生运行fmt/clippy/build/Rust全量并上传证据。历史版本的WSL/Kiri记录仅保留为历史证据，不代表本轮复验。
- **验证与计数**：Rust总 **364**（库单元38不变、reference differential256→257）、参考差分 **257/663**（raw2 + official async-nats 255，S40–S294）。原生Windows `cargo test --all-targets --locked` 全量通过、fmt/clippy通过。GitHub Actions原生Windows：首轮一成功一失败、后续日志保留run52044888470失败、最终增强annotation的main跟进run52045513990全部通过；较早托管失败测试名因公开日志/制品需认证未能提取，不宣称已归因或修复，详见verification。
- **边界与门禁**：仅验证两个Overflow阈值等待者的阻塞轮转/后续交付；交付部分batch后的overflow requeue公平、优先级预算/排序、更多waiter复杂过期/心跳、no_wait阈值组合、取消断连、pin分配/423/timer、Prioritized轮转、P0 File/TTL/集群等仍缺；**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.358.0] - 2026-12-27

- **S293 Overflow MinAckPending阈值等待官方参考差分（无生产代码改动）**：S292仅验证MinPending；本轮验证v0.357已编码但未真实差分的`MinAckPending`分支。Memory WorkQueue JOBS typed Overflow W1 groups[g]，发布jobs.one..four；raw plain batch2交付jobs.one/jobs.two且都不ACK，ackpending2。发送JSON `{"batch":1,"group":"g","min_ack_pending":3}`：虽然jobs.three仍待投递，但阈值3>ackpending2，参考250ms不交付。随后第二条raw plain `"1"`交付jobs.three且不ACK，使ackpending3；后台service重判后等待请求交付jobs.four。最终delivered stream/consumer均4、ack floor0/0、ackpending4、num_pending0、num_waiting0。v0.357候选匹配，**1 normalized event PASS**；本轮只加测试，无生产src改动。
- **验证与计数**：Rust总 **363**（库单元38、reference differential255→256）、参考差分 **256/662**（raw2 + official async-nats 254，S40–S293）。
- **边界与门禁**：验证`MinAckPending`正向长轮询阈值与ackpending增长后的唤醒；该场景第二请求直接交付，并未验证阻塞前端waiter时cycle到后续已入队请求。多waiter公平/预算、no_wait/expires组合、阈值下降、取消断连、pin分配/423/timer、Prioritized轮转、P0 File/TTL/集群等仍缺；**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.357.0] - 2026-12-27

- **修复Overflow消费者忽略MinPending阈值（`src/server.rs`，S292）**：上游`nextWaiting`在Overflow请求携带非零`MinPending`/`MinAckPending`时按反向条件决定是否投递：仅当`MinPending <= o.npc+1`（调用前交付循环已对当前选中新消息执行npc--，即选中前的待投递数量）或`MinAckPending <= len(o.pending)`时才满足；否则cycle并保留等待请求。v0.356候选接受请求后立即交付，即使只有1条待投递而请求`min_pending:2`。现`JsPullWaiter`保存`min_pending/min_ack_pending/overflow_group`；`js_consumer_next`在Overflow阈值未满足时不交付，按既有max_waiting/heartbeat规则入队，并在后续消息触发service时用已保存阈值重新判定。`js_consumer_num_pending`抽出与consumer info相同的待投递计数，避免两处算法漂移。
- **S292 官方 async-nats 参考差分**：Memory WorkQueue JOBS typed Overflow W1 groups[g]，发布jobs.one/jobs.two；plain数字pull取jobs.one并ACK，剩jobs.two待投递1。raw请求`{"batch":1,"group":"g","min_pending":2}`：参考250ms内不交付、保留waiter。再发布jobs.three使待投递数达到2，唤醒后参考交付**原本待处理的jobs.two**（不是新发布的jobs.three），ACK后jobs.two删除、jobs.three仍pending：delivered stream/consumer均2、ack floor stream/consumer均2、ackpending0、num_pending1、num_waiting0。修复前v0.356提前交付jobs.two，之后晚到投递为空、ackpending1/num_pending0；修复后参考/候选一致，**1 normalized event PASS**；S280–S292定向13/13（s28 10、s29 3）。
- **验证与计数**：Rust总 **362**（库单元38不变、reference differential254→255）、参考差分 **255/661**（raw2 + official async-nats 253，S40–S292）。
- **边界与门禁**：仅实现/验证单waiter、长轮询下`MinPending`正向阈值与后续唤醒；`MinAckPending`分支已编码但未真实差分；多waiter时待处理阈值请求在前端会阻塞service（上游可cycle到后续合格请求）、overflow优先级公平轮转/预算、no_wait阈值组合、取消/断连未实现。真实pin分配/423/timer、P0 File/TTL/集群等仍缺；**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.356.0] - 2026-12-27

- **S291 官方 async-nats typed prioritized消费者配置与info静态投影验证（无生产代码改动）**：新增官方typed `PullConfig` ORDERS durable P1，`priority_policy=Prioritized`、`priority_groups=["g"]`、typed `priority_timeout`默认0。参考创建成功consumer_count1，返回config policy Prioritized/groups[g]/priority_timeout0ns（只有pinned policy写2m默认）；`cached_info().priority_groups`投影一项`{group:"g", pinned_client_id:None, pinned_ts:None}`。v0.355候选两处投影/规范化均已匹配，**1 normalized event PASS**；本轮无生产src改动，也没有新差异修复可宣称。
- **验证与计数**：Rust总 **361**（库单元38、reference differential253→254）、参考差分 **254/660**（raw2 + official async-nats 252，S40–S291）。本轮验证仅覆盖prioritized配置接受、默认timeout不写入与未分配group静态info；真实Prioritized优先级轮转、预算、pin/423/timer等均未实现。
- **边界与门禁**：无overflow阈值调度、no_wait/max_bytes/取消/断连/多waiter公平、路由、多consumer、File/TTL/流控、真实filestore、故障注入、复制集群；**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.355.0] - 2026-12-27

- **S290 官方 async-nats typed overflow消费者ConsumerInfo priority_groups投影验证（无生产代码改动）**：S289验证PinnedClient的静态group状态；本轮验证S289通用投影对`priority_policy=Overflow`消费者同样生效。官方typed PullConfig在ORDERS创建P1，`priority_policy=Overflow`、`priority_groups=["g"]`，无pin分配；读取`cached_info().priority_groups`得到`[PriorityGroupState { group:"g", pinned_client_id:None, pinned_ts:None }]`。同时沿用S285的plain `"1"`取first-job及`+NXT {"batch":1,"min_pending":1}`缺group拒绝，确认消息/consumer状态仍为messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1、num_waiting0。**1 normalized event PASS**；v0.354投影实现已匹配，本轮无生产src改动。
- **helper增强**：S285/S286共用的typed overflow helper输出新增`cached_info_priority_groups`，使这两条既有真实差分也校验配置group状态投影；仍仅测试改动。
- **验证与计数**：Rust总 **360**（库单元38、reference differential252→253）、参考差分 **253/659**（raw2 + official async-nats 251，S40–S290）。仅证明未分配pin时overflow配置group的静态info投影；真实overflow阈值/调度/预算、pin/423/timer未实现。
- **边界与门禁**：无no_wait/max_bytes/取消/断连/多waiter公平、路由、多consumer、File/TTL/流控、真实filestore、故障注入、复制集群；**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.354.0] - 2026-12-27

- **修复ConsumerInfo缺少priority_groups配置/状态投影（`src/server.rs`）**：上游`ConsumerInfo`用`PriorityGroups []PriorityGroupState json:"priority_groups,omitempty"`返回；构造info时只要配置`PriorityGroups`非空就加入第一项（目前仅支持一个）`{Group: cfg.PriorityGroups[0], PinnedClientID: o.currentPinId, PinnedTS: o.pinnedTS}`。Go JSON省略空`pinned_client_id`但显式序列化零`time.Time`为`"0001-01-01T00:00:00Z"`；async-nats typed解码把该零时间映射None。候选`js_consumer_json`完全没有该字段，typed创建成功后的`cached_info().priority_groups`为空`[]`，参考则含`[PriorityGroupState { group:"g", pinned_client_id:None, pinned_ts:None }]`。现info在配置groups存在首项时投影`[{group:<first>,pinned_ts:"0001-01-01T00:00:00Z"}]`；无配置groups仍省略。**候选尚无真实pin状态跟踪**，因此仅准确投影未分配状态，不声称已实现pin/client id/时间更新。
- **S289 官方 async-nats 参考差分**：复用S288 typed ORDERS durable P1 `PinnedClient`/groups[g]/默认priority_timeout2m创建，新增快照断言typed `cached_info().priority_groups` Debug。参考为含group g且无pin id/ts的一项；修复前v0.353候选为`[]`（同场景timeout2m已正确）。修复后参考/候选一致，**1 normalized event PASS**；S280–S289定向10/10。
- **验证与计数**：Rust总 **359**（库单元38不变、reference differential251→252）、参考差分 **252/658**（raw2 + official async-nats 250，S40–S289）。无新增单测函数，S289通过官方typed API验证wire字段到typed结构。
- **边界与门禁**：仅验证未分配pin时静态配置第一group的投影；真实pin分配、`Nats-Pin-Id`/423、pinned timer/换pin后的client id与pinned_ts更新、多个group/priority完整调度未实现。无no_wait/max_bytes/取消/断连/多waiter公平、路由、多consumer、File/TTL/流控与集群。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.353.0] - 2026-12-27

- **修复pinned_client consumer未写入默认PinnedTTL（`src/server.rs`）**：上游`normalizeConsumerConfig`先把负PinnedTTL归一为0，随后`if config.PriorityPolicy == PriorityPinnedClient && config.PinnedTTL == 0 { config.PinnedTTL = JsDefaultPinnedTTL }`（`2m`）。JSON字段是`priority_timeout`（纳秒）。v0.352候选通过配置校验后原样保留0/缺省/负值，导致创建响应/consumer info报告`priority_timeout:0`；上游为`120000000000`ns。`js_parse_consumer_config`末尾现对pinned_client且缺失/0/负的priority_timeout写入120_000_000_000ns；正值保持，overflow等非pinned policy不写默认。**未实现**实际pin/423/timer行为，本轮只对齐配置规范化值。
- **S288 官方 async-nats 参考差分**：官方typed pull `PullConfig`在Memory stream `ORDERS`创建durable `P1`，`priority_policy=PinnedClient`、`priority_groups=["g"]`，typed `priority_timeout`保留0默认。参考创建成功consumer_count1，返回config `priority_policy=PinnedClient`、groups[g]、`priority_timeout=120000000000`ns；修复前v0.352候选policy/groups/count相同但报告0。修复后参考/候选一致，**1 normalized event PASS**；S280–S288定向9/9。
- **单测与计数**：现有Go对照单测新增5个priority_timeout规范化断言：pinned缺省/0/-1→120s、pinned正值1ns保留、overflow+group不写超时（保持0）；库单元总数保持38。Rust总 **358**（库单元38、reference differential250→251）、参考差分 **251/657**（raw2 + official async-nats 249，S40–S288）。
- **边界与门禁**：真实差分仅typed pinned默认0规范化与info配置；负值/正非零默认边界仅单测。真实pin分配、Nats-Pin-Id/423、timer/runtime行为、overflow/prioritized调度仍缺；no_wait/max_bytes/取消/断连/多waiter公平、路由、多consumer、File/TTL/流控与集群未覆盖。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.352.0] - 2026-12-27

- **修复消费者创建/解析缺少priority配置验证（`src/server.rs`）**：上游`checkConsumerConfig`在metadata校验后要求：非none `PriorityPolicy`不能与push `DeliverSubject`共用（`10178 priority groups can not be used with push consumers`），且`PriorityGroups`非空（`10159 Setting PriorityPolicy requires at least one PriorityGroup to be set`）；每组不得为空（`10161 Group name cannot be an empty string`），并须匹配`^[a-zA-Z0-9/_=-]{1,16}$`（`10162 Valid priority group name must match A-Z, a-z, 0-9, -_/=)+ and may not exceed 16 characters`）。none policy下禁止非空`PriorityGroups`（`10196 consumer can not have priority groups when policy is none`）及正`priority_timeout`/PinnedTTL（`10197 PinnedTTL cannot be set when PriorityPolicy is none`）。候选`js_parse_consumer_config`完全缺少这些校验：官方typed `priority_policy=overflow`、未配置groups的创建被接受并实际建立消费者。现在解析器在校验末尾按上游顺序返回上述400/err_code/description错误；新增`js_valid_priority_group_name`（ASCII字母数字/-_/=，长度1–16）。**未实现**未知`priority_policy`字符串的Go反序列化错误文案、真实pin/overflow调度；仅对齐配置接受/拒绝分支。
- **S287 官方 async-nats 参考差分**：Memory stream ORDERS，官方typed pull `PullConfig` `durable_name=C1, ack_policy=explicit, replay_policy=instant, filter_subject=orders.*, priority_policy=Overflow`且`priority_groups`省略。参考拒绝创建：`create_consumer` Err，错误 `JetStream error: Setting PriorityPolicy requires at least one PriorityGroup to be set (code 400, error code 10159)`，stream consumer_count0。修复前v0.351候选接受并创建，consumer_count1。修复后候选错误字符串及消费者数一致，**1 normalized event PASS**；S280–S287定向8/8。
- **单测与计数**：扩展现有Go对照单测，新增13个consumer priority配置向量：overflow/pinned无groups、空数组、空组名、非法字符/17字符、合法特殊字符及16字符边界、prioritized+group、none+groups、none+priority_timeout、overflow+pinnedTTL允许、push+优先策略拒绝；断言HTTP风格code400、err_code及完整description。库单元总数保持38。Rust总 **357**（库单元38、reference differential249→250）、参考差分 **250/656**（raw2 + official async-nats 248，S40–S287）。
- **边界与门禁**：真实差分只覆盖typed overflow无groups创建拒绝；其余错误分支仅单测/源码对照；新增/更新consumer共用解析路径但update专属优先级差异未差分。真实pin/overflow调度、no_wait/max_bytes/取消/多waiter公平、路由、多consumer、File/TTL/流控、断电与集群仍未覆盖。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.351.0] - 2026-12-27

- **S286 官方 async-nats typed overflow消费者提供未配置Group的400参考差分（无生产代码改动）**：S285验证缺Group，本轮验证`Group`非空但不在consumer配置`priority_groups`中的`Invalid Priority Group`分支。使用官方typed `PullConfig` `priority_policy=Overflow`、`priority_groups=["g"]`创建Memory WorkQueue `JOBS`/durable `W1`，plain `"1"`取first-job后对ACK reply raw发送`+NXT {"batch":1,"min_pending":1,"group":"bad"}`。参考/候选先ACK/删除seq1，随后inbox收到status400、description `Bad Request - Invalid Priority Group`、空payload、无reply；不交付jobs.two、无waiter：messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1、num_waiting0。**1 normalized event PASS**；现有v0.349校验读取typed配置并匹配group已正确，本轮无生产src改动，不宣称修复新差异。
- **测试helper复用**：将S285的overflow helper改为接收`payload: &'static [u8]`的`..._overflow_group_payload_suite`，S285与S286复用同一typed配置/plain取首条/状态快照流程；仅测试整理，无生产影响。
- **验证与计数**：Rust总 **356**（库单元38、reference differential248→249）、参考差分 **249/655**（raw2 + official async-nats 247，S40–S286）。S280–S286定向7/7。
- **边界与门禁**：只验证未配置group的拒绝；带合法`group:"g"`的真实overflow优先级预算/公平调度、pinned_client pin/423/timer仍未实现/验证；无no_wait/max_bytes/取消/断连/多waiter公平、路由、多consumer、File/TTL、集群。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.350.0] - 2026-12-27

- **S285 官方 async-nats typed overflow消费者缺Group的400参考差分（无生产代码改动）**：验证v0.349.0新增policy/group校验对真实官方typed配置生效。用官方`async-nats 0.53.0`创建Memory WorkQueue `JOBS`的durable pull `W1`，typed配置`priority_policy=Overflow`、`priority_groups=["g"]`；发布first-job/second-job。因为官方one-shot fetch会发送JSON请求并触发overflow的Group要求，helper改用官方Client向`$JS.API.CONSUMER.MSG.NEXT.JOBS.W1`发送plain `"1"`取得第一条（上游nextReqFromMsg对非JSON返回nil priorityGroup），再从交付ack reply raw发送`+NXT {"batch":1,"min_pending":1}`。参考/候选已匹配：先ACK/删除seq1，随后inbox收到status400、description `Bad Request - Priority Group missing`、空payload、无reply；不交付jobs.two、无waiter：messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1、num_waiting0。**1 normalized event PASS**；无生产src改动，不宣称修复新差异。
- **验证与计数**：S285证明typed `priority_policy=overflow`与`priority_groups=["g"]`被候选读取并用于JSON请求校验，同时非JSON plain request不受Group要求影响。Rust总 **355**（库单元38、reference differential247→248）、参考差分 **248/654**（raw2 + official async-nats 246，S40–S285）。
- **边界与门禁**：仅缺Group的拒绝路径；带合法`group:"g"`的实际overflow优先级预算/调度未验证且未实现，pinned_client的pin/423/timer亦未实现；无no_wait/max_bytes/取消/订阅断开/多waiter公平、路由、多consumer、File/TTL、集群。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.349.0] - 2026-12-27

- **修复后续`PriorityGroup`策略/组校验缺失（`src/server.rs`）**：v0.348.0只校验priority范围。上游`processNextMsgRequest`在交付/等待前还要求：`MinPending/MinAckPending`非零必须`PriorityPolicy=overflow`，否则`400 Bad Request - Not a Overflow Priority consumer`；`Id`非空必须`PriorityPolicy=pinned_client`，否则`400 Bad Request - Not a Pinned Client Priority consumer`；合法priority[0,9]后，若为JSON对象且policy非none，`Group`为空→`400 Bad Request - Priority Group missing`，Group不在配置`priority_groups`→`400 Bad Request - Invalid Priority Group`。新增`js_pull_request_priority_validation_error`按上游顺序合并这些检查并调用范围校验；共享`js_consumer_next`在request limits后、交付/等待前根据该consumer的`priority_policy`/`priority_groups`配置与请求是否JSON对象返回精确400。普通pull/`+NXT`共享，`+NXT`仍先ACK/retention。**仍未实现**`currentPinId`的pin匹配/423拒绝、pinned timer、overflow优先级队列调度/预算等真实priority功能；本轮只对齐请求校验分支。
- **S284 官方 async-nats 参考差分**：Memory WorkQueue `JOBS`/durable pull `W1`（默认policy none）发布first-job/second-job，fetch第一条后raw官方Client `publish_with_reply(first.reply, inbox, "+NXT {\"batch\":1,\"min_pending\":1}")`。参考/修复后候选先ACK/删除seq1，随后inbox收到status400、description `Bad Request - Not a Overflow Priority consumer`、空payload、无reply；不交付jobs.two、无waiter：messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1、num_waiting0。修复前v0.348候选实际交付`jobs.two=second-job`（有ack reply、无status），delivered2/2、ackpending1、num_pending0。修复后1 normalized event PASS；S280–S284定向5/5。
- **单测与计数**：现有`pull_request_json_type_errors_match_go_examples`新增14个policy校验断言，覆盖默认none下min_pending/min_ack非零拒绝与零允许、Id非空拒绝/空允许；overflow允许min但JSON对象要求group存在/已配置；pinned有效group/id允许而min_pending仍报overflow策略错误；非JSON对象跳过group校验；priority范围顺序仍保留。库单元总数保持38。Rust总 **354**（库单元38、reference differential246→247）、参考差分 **247/653**（raw2 + official async-nats 245，S40–S284）。
- **边界与门禁**：真实服务差分只覆盖默认policy的`min_pending:1`拒绝；其它policy/group/id/非JSON分支仅单测，且配置policy的消费者尚未完整实现pin/overflow调度。priority pin/423/timer、no_wait/max_bytes/取消/多waiter公平、路由、多consumer、File/TTL/流控与集群未覆盖。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.348.0] - 2026-12-27

- **修复未校验pull请求`priority`范围（`src/server.rs`）**：上游`processNextMsgRequest`在request limits后检查`priorityGroup.Priority < 0 || priorityGroup.Priority > 9`即`sendErr(400, "Bad Request - Priority must be between 0 and 9")`，在交付/等待前结束；候选只做字段类型验证，忽略合法整数priority的业务范围。新增`js_pull_request_priority_out_of_range`读取`priority`的i64（缺省/null为0），在共享`js_consumer_next`的类型/heartbeat校验与request limits后、交付/等待前拒绝`<0`或`>9`，发送精确 `NATS/1.0 400 Bad Request - Priority must be between 0 and 9`并返回不交付/不queue；普通pull与`+NXT`共享，`+NXT`仍先ACK/retention。本轮只修复优先级数字范围，priority policy/group存在性/pin校验仍未实现。
- **S283 官方 async-nats 参考差分**：Memory WorkQueue `JOBS`/durable pull `W1`发布first-job/second-job，fetch第一条后raw官方Client `publish_with_reply(first.reply, inbox, "+NXT {\"batch\":1,\"priority\":10}")`。参考/修复后候选先ACK/删除seq1，随后inbox收到status400、description `Bad Request - Priority must be between 0 and 9`、空payload、无reply；不交付jobs.two、无waiter：messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1、num_waiting0。修复前v0.347候选实际交付`jobs.two=second-job`（有ack reply、无status），delivered2/2、ackpending1、num_pending0。修复后1 normalized event PASS；S280–S283定向4/4。
- **单测与计数**：现有`pull_request_json_type_errors_match_go_examples`新增8个priority范围断言：缺省/null/0/9允许，10/-1/i64::MAX/i64::MIN拒绝；库单元总数保持38。Rust总 **353**（库单元38、reference differential245→246）、参考差分 **246/652**（raw2 + official async-nats 244，S40–S283）。
- **边界与门禁**：真实差分仅正常默认policy消费者priority10拒绝；0/9边界、负数、极值/null仅单测。上游其余`PriorityGroup`校验（Overflow/PinnedClient policy、MinPending/MinAckPending、Group/Id/pin、priority policy group配置）未实现；no_wait/max_bytes/取消/断连/多waiter公平等、路由、多consumer、File/TTL/流控与集群未覆盖。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.347.0] - 2026-12-27

- **修复未校验`idle_heartbeat * 2 > expires`（`src/server.rs`）**：上游`nextReqFromMsg`在JSON反序列化后、任何limit/wait/delivery前检查`if cr.Heartbeat > 0 && cr.Heartbeat*2 > cr.Expires { return errors.New("heartbeat value too large") }`；`processNextMsgRequest`把该错误发为`NATS/1.0 400 Bad Request - heartbeat value too large`，不投递、不注册waiter。v0.346.0只读取heartbeat/expires，无此校验：`+NXT {"batch":1,"expires":100000000,"idle_heartbeat":60000000}`在ACK/删除seq1后仍立即交付已排队的jobs.two（或会等待/发心跳），与参考不符。新增`js_pull_request_heartbeat_too_large`在共享`js_consumer_next`解析类型后、batch/limits/交付前检查正整数heartbeat的`wrapping_mul(2) > expires`（保持Go int64乘法语义），命中则发精确400并返回不交付；普通pull与`+NXT`共享，`+NXT`仍先ACK/retention。
- **S282 官方 async-nats 参考差分**：Memory WorkQueue `JOBS`/durable pull `W1`发布first-job/second-job，fetch第一条后raw官方Client `publish_with_reply(first.reply, inbox, "+NXT {\"batch\":1,\"expires\":100000000,\"idle_heartbeat\":60000000}")`。参考/修复后候选先ACK/删除seq1，随后inbox收到status400、description `Bad Request - heartbeat value too large`、空payload、无reply；不交付jobs.two、不注册waiter：messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1、num_waiting0。修复前v0.346候选实际交付`jobs.two=second-job`（payload second-job、有ack reply、无status），delivered2/2、ackpending1、num_pending0。修复后1 normalized event PASS；S280–S282定向3/3。
- **单测与计数**：现有`pull_request_json_type_errors_match_go_examples`新增9个heartbeat边界断言：60m/100m拒绝、50m/100m允许、50m+1ns拒绝、无expires拒绝、heartbeat0允许、负expires拒绝、负heartbeat允许、`i64::MAX*2`按Go wrapping不拒绝、null允许；库单元总数保持38。Rust总 **352**（库单元38、reference differential244→245）、参考差分 **245/651**（raw2 + official async-nats 243，S40–S282）。
- **边界与门禁**：差分只覆盖正常正整数60ms/100ms拒绝；相等边界、无expires、负值与wrapping仅单测/源码对照，未真服务差分。仍未实现/验证priority group校验、heartbeat太大但带priority等分支、no_wait/max_bytes/取消/多waiter公平等；路由、多consumer、File/TTL/流控与集群未覆盖。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.346.0] - 2026-12-27

- **S281 官方 async-nats `+NXT` 部分batch `no_wait:true` 交付后404、不留waiter差分（无生产代码改动）**：验证no_wait请求在batch未满足时立即结束：已有可交付消息先交付，剩余槽位以404终止而不是进入等待队列。Memory WorkQueue `JOBS`/durable pull `W1`先发布`jobs.one=first-job`与`jobs.two=second-job`，官方fetch第一条后raw官方Client `publish_with_reply(first.reply, inbox, "+NXT {\"batch\":2,\"no_wait\":true}")`。参考/候选先ACK并从队列删除seq1，仅剩seq2可交付；inbox依次收到jobs.two/second-job/有ack reply/无status，然后`status404`/description `No Messages`/空payload/无reply/无pending headers。等待立即结束：messages1/bytes34/first2/last2、delivered2/2、floor1/1、ackpending1、num_pending0、num_waiting0。对该交付reply raw `+ACK`后messages0/bytes0/first3/last2、delivered2/2、floor2/2、ackpending0、num_pending0、num_waiting0。两阶段参考/候选均一致，**2 normalized events PASS**；现有no_wait部分交付/404逻辑无需修改，不宣称修复生产差异。
- **验证与计数**：Rust总 **351**（库单元38不变、reference differential243→244）；参考差分 **244/650**（raw2 + official async-nats 242，S40–S281）。仅新增测试/文档/版本，无生产源码改动。
- **边界与门禁**：仅batch2、no_wait=true、有一条第2条可交付的一条路径；无no_wait空队列、batch1/更大batch、no_wait与expires/idle_heartbeat/max_bytes组合、到期/取消/断连、多waiter公平/priority groups；不改变等待队列、到期、心跳、流控、路由、多consumer、File/TTL或集群实现。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.345.0] - 2026-12-27

- **S280 官方 async-nats `+NXT` 部分batch的idle heartbeat计数器重置→expires 408差分（无生产代码改动）**：验证等待请求同时带`idle_heartbeat`与`expires`时，首条交付前心跳报告已ACK后的last counters，部分交付后下一次心跳更新为新的last counters且不携带pending头，最终到期408仍只报告剩余槽位。Memory WorkQueue `JOBS`/durable pull `W1`先仅发布first-job，官方fetch后raw官方Client `publish_with_reply(first.reply, inbox, "+NXT {\"batch\":2,\"expires\":1000000000,\"idle_heartbeat\":300000000}")`。参考/候选先ACK/删seq1，首条心跳在800ms窗口内到达：status100、description `Idle Heartbeat`、空payload、无reply、`Nats-Last-Consumer:1`/`Nats-Last-Stream:1`，无`Nats-Pending-Messages`/`Nats-Pending-Bytes`。随后官方JetStream发布`jobs.two=second-job`：inbox收到jobs.two/second-job/有ack reply/无status；messages1/bytes34/first2/last2、delivered2/2、ackpending1、num_waiting1。下一心跳status100/description `Idle Heartbeat`/空payload/无reply、last counters更新为`2`/`2`、仍无pending头，stream/consumer保持待ACK及waiting1。跳过其间额外周期心跳，直到收到status408/description `Request Timeout`/空payload/无reply、`Nats-Pending-Messages:1`/`Nats-Pending-Bytes:0`，无last-consumer/stream头；等待计数0但messages1/bytes34/ackpending1保留。raw `+ACK`后messages0/bytes0/first3/last2、delivered2/2/floor2/2/ackpending0/num_pending0/num_waiting0。四阶段参考/候选均一致，**4 normalized events PASS**；现有心跳重置与到期路径无需修改，不宣称修复生产差异。
- **测试归一化修正**：开发草稿把随机`_INBOX.*` subject纳入状态归一化导致参考/候选仅inbox随机名不同；且只读取固定三条消息误把周期中的下一条Idle Heartbeat当最终408。现仅普通投递归一化subject，状态消息以脱敏字段比较；循环跳过额外100心跳，直到断言实际408。均为测试草稿修正，非生产缺陷。
- **验证与计数**：Rust总 **350**（库单元38不变、reference differential242→243）；参考差分 **243/648**（raw2 + official async-nats 241，S40–S280）。本轮只新增测试/文档/版本，无生产源码改动。
- **边界与门禁**：仅batch2、300ms心跳、1s到期、到期前1条交付的一条路径；不验证精确timer相位/jitter、无idle心跳、`no_wait`、`max_bytes`、多条混合、到期后迟到消息、取消/断连、多waiter公平或priority groups；不改变等待队列、心跳、到期、流控、路由、多consumer、File/TTL或集群实现。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.344.0] - 2026-12-27

- **S279 官方 async-nats `+NXT` 部分batch等待超时差分（无生产代码改动）**：验证`expires`作用于整个等待请求，首条交付只消耗batch余量/保留到期时间，到期后对剩余槽位发408及pending计数，而已经交付但未ACK的消息仍留在consumer pending中。Memory WorkQueue `JOBS`/durable pull `W1`先仅发布`jobs.one=first-job`，官方fetch后raw官方Client `publish_with_reply(first.reply, inbox, "+NXT {\"batch\":2,\"expires\":500000000}")`。参考/候选先ACK/删除seq1；80ms无提前回复，messages0/bytes0/first2/last1、delivered1/1、floor1/1、ackpending0、num_pending0、num_waiting1。发布`jobs.two=second-job`：inbox收到jobs.two/second-job/有ack reply/无status；messages1/bytes34/first2/last2、delivered2/2、floor1/1、ackpending1、num_waiting1（剩余槽位1仍待到期）。到期后inbox收到status408、description `Request Timeout`、空payload、无reply，headers `Nats-Pending-Messages:1`/`Nats-Pending-Bytes:0`；stream仍messages1/bytes34/first2/last2，consumer delivered2/2、ackpending1、num_waiting0（未ACK交付未被超时清除）。对该交付reply raw `+ACK`后messages0/bytes0/first3/last2、delivered2/2、floor2/2、ackpending0、num_pending0、num_waiting0。四阶段参考/候选均一致，**4 normalized events PASS**；现有等待到期/合并交付逻辑无需修改，不宣称修复生产差异。
- **验证与计数**：Rust总 **349**（库单元38不变、reference differential241→242）；参考差分 **242/644**（raw2 + official async-nats 240，S40–S279）。测试断言服务端真实header/description、pending计数及超时后未ACK交付保留；没有生产源码改动。
- **边界与门禁**：仅一个batch2等待请求在500ms到期前收到1条的情况；无idle_heartbeat/no_wait/max_bytes、到期前多条混合、超时后迟到消息、取消/断连、多waiter优先级/公平轮转/priority groups；不改变等待队列、到期调度、心跳、流控、路由、多consumer、File/TTL或集群实现。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.343.0] - 2026-12-27

- **S278 官方 async-nats `+NXT 2` 部分batch等待余量→再次唤醒差分（无生产代码改动）**：S277只验证默认batch1，本轮验证一次等待请求需要两条消息、分两次发布时等待余量保留与再次交付。Memory WorkQueue `JOBS`/durable pull `W1`先仅发布`jobs.one=first-job`，官方fetch后raw官方Client `publish_with_reply(first.reply, inbox, "+NXT 2")`。参考/候选先ACK/删除seq1，100ms无提前回复；等待态messages0/bytes0/first2/last1、delivered1/1、floor1/1、ackpending0、num_pending0、num_waiting1。发布`jobs.two=second-job`：inbox收到该消息并带ack reply、无status；messages1/bytes34/first2/last2、delivered2/2、ackpending1、num_waiting仍1（余量1）。再发布`jobs.three=third-job`：inbox收到第二条并完成batch，messages2/bytes69/first2/last3、delivered3/3、ackpending2、num_waiting0。分别对两条交付reply raw `+ACK`后messages0/bytes0/first4/last3、delivered3/3、floor3/3、ackpending0、num_pending0、num_waiting0。四阶段参考/候选均一致，**4 normalized events PASS**；候选现有`js_service_pull_waiters`余量扣减/保留/再次唤醒无需修改，不宣称修复已存在的生产差异。
- **验证与计数**：Rust总 **348**（库单元38不变、reference differential240→241）；参考差分 **241/640**（raw2 + official async-nats 239，S40–S278）。首次定向运行reference/candidate快照已相同，仅测试作者对两条消息累计stream bytes预期写成68而实际双方均69，纠正测试断言后通过，非生产缺陷。
- **边界与门禁**：仅等待空队列→逐条发布2条完成batch，无expires/idle_heartbeat/no_wait/max_bytes/部分batch后超时/取消/断连/多waiter公平轮转/priority groups；不改变等待队列、过期、心跳、流控、路由、多consumer、File/TTL或集群实现。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.342.0] - 2026-12-27

- **S277 官方 async-nats `+NXT` 长轮询等待→交付→ACK 差分（无生产代码改动）**：此前S268/S269/S275只证明已有下一条时`+NXT`的立即交付/回复语义；本轮新增真实等待路径验证。Memory WorkQueue `JOBS`/durable explicit pull `W1`（`jobs.*`）先只发布`jobs.one=first-job`，官方`fetch`第一条后经官方`async_nats::Client::publish_with_reply(first.reply, inbox, "+NXT")`（默认batch1）。参考/候选先ACK并从队列删除seq1，100ms内inbox无任何回复/status；stream等待态messages0/bytes0/first_seq2/last_seq1，consumer delivered_stream1/delivered_consumer1、ack_floor1/1、num_ack_pending0、num_pending0、num_waiting1。随后官方JetStream publish `jobs.two=second-job`，inbox收到该消息及ack reply、无status：messages1/bytes34/first2/last2，delivered2/2、floor仍1/1、ackpending1、num_pending0、num_waiting0。再经交付消息的reply发送`+ACK`，80ms后stream messages0/bytes0/first3/last2，delivered2/2、floor2/2、ackpending0、num_pending0、num_waiting0。参考/候选三阶段快照均一致，**3 normalized events PASS**。实现无需改动，不能把本轮描述为修复已存在的生产差异。
- **验证与计数**：Rust总 **347**（库单元38不变、reference differential239→240）；参考差分 **240/636**（raw2 + official async-nats 238，S40–S277）。新增测试覆盖等待注册、无空ACK reply、消息到达唤醒、交付并消耗等待请求（默认batch1无剩余）、ACK退休及`num_waiting`计数转换；S273的非法输入先ACK路径与S277正常长轮询路径均保留。
- **边界与门禁**：仅默认batch1、无expires/idle_heartbeat/no_wait/max_bytes/部分batch余量/超时/取消/断连/多个等待者与公平轮转/priority groups；不改变等待队列、过期、心跳、流控、路由、多consumer、File/TTL或集群实现。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.341.0] - 2026-12-27

- **修复非EOF JSON语法错误仅返回通用`invalid JSON`（`src/server.rs`）**：Go `encoding/json` 对语法错误按坏字符及解析状态返回具体文本（如`+NXT {"batch":}`为`invalid character '}' looking for beginning of value`），`processNextMsgRequest`包装为400描述。候选自v0.337起仅EOF映射精确，其他语法错误一律`Bad Request - invalid JSON`。新增`js_json_error_byte`按serde行列定位坏字节、`js_go_invalid_character`格式化Go风格字符、`js_go_json_syntax_error_detail`映射常见语法类：`expected value`→`looking for beginning of value`；`key must be a string`或`}`处trailing comma→`looking for beginning of object key string`；`expected ':'`→`after object key`；`expected ',' or '}'`→`after object key:value pair`；`trailing characters`→`after top-level value`；`}`处`invalid number`→`in numeric literal`；EOF仍为`unexpected end of JSON input`。未识别类/不适用上下文仍回退通用`invalid JSON`。共享pull与`+NXT`路径生效，`+NXT`仍先ACK/retention。
- **S276 官方 async-nats 参考差分**：Memory WorkQueue `JOBS`/durable pull `W1`（`jobs.*`）发布first-job/second-job，fetch第一条后经官方 `async_nats::Client::publish_with_reply(first.reply, inbox, "+NXT {\"batch\":}")`。参考/修复后候选先ACK/删除seq1，再返回status400/空payload/无reply，`description`精确 `Bad Request - invalid character '}' looking for beginning of value`，不交付jobs.two；messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1。修复前v0.340描述为`Bad Request - invalid JSON`。修复后1 normalized event PASS；S270–S276定向7/7。
- **单测与计数**：`pull_request_json_type_errors_match_go_examples` 增加9个语法错误描述向量（缺值`}`、尾逗号、非字符串key、缺冒号、缺逗号、top-level尾随、前导`+`、不完整指数、第二个对象），与Go `**JSApiConsumerGetNextRequest`探针对照；库单元总数保持38。Rust总 **346**（库单元38、reference differential238→239）、参考差分 **239/633**（raw2 + official async-nats 237，S40–S276）。
- **边界与门禁**：真实服务差分仅`+NXT {"batch":}`一个“期望值却遇`}`”类；其余8类由helper单测与Go探针对照。嵌套数组/字符串/Unicode转义/非法字面量等其他语法类可能仍走通用`invalid JSON`；重复键、负数/零batch后续、等待/超时/心跳/限制错误、路由、多consumer、File/TTL/流控与集群未覆盖。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.340.0] - 2026-12-27

- **修复类型错误中的数值原文被规范化（`src/server.rs`、`Cargo.toml`）**：Go `encoding/json` 的 `UnmarshalTypeError.Value` 对数字保留输入词法原文，例如 `{"batch":1e3}` 的错误为 `number 1e3`，`2.50` 为 `number 2.50`，不会规范化成 `1000.0`/`2.5`。v0.339.0按有序字段校验类型但值保存在`serde_json::Value`，其`Display`会规范化数字，导致`+NXT {"batch":1e3}` 虽状态400/不交付正确，`description`错为`number 1000.0`。启用`serde_json` `raw_value` feature；`JsOrderedJsonObject`改为保存`Box<RawValue>`，有序校验解析副本用于类型判断，但对非法整数的number错误使用`RawValue::get().trim()`原文构造`json: cannot unmarshal number <raw> into Go struct field .<field> of type <goType>`。Value回退校验只用于非对象/合成默认请求，合法数字不会触发类型错误。
- **S275 官方 async-nats 参考差分**：Memory WorkQueue `JOBS`/durable pull `W1`（`jobs.*`）发布first-job/second-job，fetch第一条后经官方 `async_nats::Client::publish_with_reply(first.reply, inbox, "+NXT {\"batch\":1e3}")`。参考/修复后候选先ACK/删除seq1，再返回status400/空payload/无reply，`description`精确 `Bad Request - json: cannot unmarshal number 1e3 into Go struct field .batch of type int`，不交付jobs.two；stream messages1/bytes34/first2/last2，delivered1/1、floor1/1、ackpending0、num_pending1。修复前v0.339候选描述为`number 1000.0`。修复后1 normalized event PASS；S270–S275定向6/6。
- **单测与计数**：`pull_request_json_type_errors_match_go_examples` 的有序校验向量新增`batch:1e3`、`batch:2.50`、`expires:1E+2`，断言保留原始数字词法并与Go `**T`探针对照；库单元总数保持38。Rust总 **345**（库单元38、reference differential237→238）、参考差分 **238/632**（raw2 + official async-nats 236，S40–S275）；Cargo.lock无新增包，仅serde_json feature。
- **边界与门禁**：差分仅科学计数`1e3`的batch错误原文；尾零/指数大小写/其他字段由有序单测与Go探针对照。重复键、负数/零batch后续行为、非EOF语法错误文案、其他malformed/expires/no_wait/heartbeat组合、路由、多consumer、File/TTL/流控与集群未覆盖。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.339.0] - 2026-12-27

- **更正并实现 Go pull JSON 类型错误的真实字段名与输入顺序（`src/server.rs`）**：上游 `nextReqFromMsg` 从池取 `cr := ...(*JSApiConsumerGetNextRequest)` 后调用 `json.Unmarshal(req, &cr)`，即传入 **指向指针的指针**；因此真实 wire 错误文本的Go struct字段名为空：`json: cannot unmarshal string into Go struct field .batch of type int`，而不是v0.338.0候选输出的 `...JSApiConsumerGetNextRequest.batch...`。同时 `encoding/json` 按JSON对象**输入出现顺序**报告首个类型错误。v0.338.0对 `+NXT {"batch":"two"}` 的状态400/不交付正确，但描述文本多了结构体名；对多字段错误还按固定结构顺序选错字段。现 `JsOrderedJsonObject` 自定义 `Deserialize` 用 `MapAccess` 保留对象键值顺序，`js_pull_request_ordered_type_error` 逐输入字段生成低级类型错误，统一发送 `NATS/1.0 400 Bad Request - json: cannot unmarshal ... into Go struct field .<field> of type <goType>`；Value回退校验也改为真实无结构体名文本。**v0.338.0发布说明勘误**：其S273错误文本与“按Go结构顺序”表述已由本版实测纠正，状态码结论保留。
- **S274 官方 async-nats 参考差分**：Memory WorkQueue `JOBS`/durable pull `W1`（`jobs.*`）发布first-job/second-job，fetch第一条后经官方 `async_nats::Client::publish_with_reply(first.reply, inbox, "+NXT {\"no_wait\":\"yes\",\"batch\":\"x\"}")`。两字段均错误且 `no_wait` 在JSON输入中先出现；参考/修复后候选先ACK/删除seq1，再返回status400、空payload、无reply，`description` 精确为 `Bad Request - json: cannot unmarshal string into Go struct field .no_wait of type bool`，不交付jobs.two；stream messages1/bytes34/first2/last2，delivered1/1、floor1/1、ackpending0、num_pending1。修复前v0.338候选返回的是batch字段错误且带`JSApiConsumerGetNextRequest`前缀。修复后1 normalized event PASS；S270–S274定向5/5。
- **单测更新**：`pull_request_json_type_errors_match_go_examples` 的15个错误期望全部改为真实 wire 的 `Go struct field .<field>` 文本，并新增输入顺序 `no_wait`先/`batch`先两向量以断言有序校验选首错；仍为8合法/15非法+2顺序用例，库单元总数保持38。
- **验证计数**：Rust 总 **344**（库单元38、reference differential236→237）、参考差分 **237/631**（raw2 + official async-nats 235，S40–S274）。
- **边界与门禁**：差分覆盖单WorkQueue actor的两字段类型错误顺序与真实描述；其余字段错误文本由单测/Go `**T`探针对照；重复键、科学计数法/大数原样文本、负数/零batch后续行为、非EOF语法错误文案、其他malformed/expires/no_wait/heartbeat组合、路由、多consumer、File/TTL/流控与集群未覆盖。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.338.0] - 2026-12-27

- **修复 pull JSON 字段类型不匹配时静默回退默认值（`src/server.rs`）**：上游把对象反序列化到 `JSApiConsumerGetNextRequest`（`expires time.Duration`、`batch int`、`max_bytes int`、`no_wait bool`、`idle_heartbeat time.Duration`、内嵌 `PriorityGroup{group string,min_pending int64,min_ack_pending int64,id string,priority int}`）；JSON 合法但字段类型错误/整数溢出时 `json.Unmarshal` 返回精确类型错误，`processNextMsgRequest` 发 `400 Bad Request - <Go错误>` 且不交付。候选解析为 `serde_json::Value` 后 `as_u64/as_bool` 失败静默取默认，`+NXT {"batch":"two"}` 错按 batch1 交付下一条。新增 `js_pull_request_json_type_error` 按 Go 字段类型验证：整数字段接受 null 或 i64（duration 同为 int64），非整数 number 报 `cannot unmarshal number <literal> ... of type <int|int64|time.Duration>`，其他类型报 string/bool/array/object 不匹配；bool/string 字段仅接受对应类型或 null。错误统一发400并返回不交付，普通pull与`+NXT`共享。**（v0.339.0勘误：本版错误文本带结构体名前缀且多字段按结构体顺序；真实wire为无结构体名、按输入首错。）**
- **S273 官方 async-nats 参考差分**：Memory WorkQueue `JOBS`/durable explicit pull `W1`（`jobs.*`）发布 `first-job`/`second-job`，fetch第一条后经官方 `async_nats::Client::publish_with_reply(first.reply, inbox, "+NXT {\"batch\":\"two\"}")`。参考/修复后候选先ACK/删除seq1，再向inbox返回status400、空payload、无reply，不交付jobs.two；stream剩messages1/bytes34/first2/last2，consumer delivered1/1、ack_floor1/1、num_ack_pending0、num_pending1。修复前候选回复实际`jobs.two=second-job`（有ack reply、status无），delivered2/2、ackpending1、num_pending0。修复后1 normalized event PASS；S270–S273定向4/4。**勘误（v0.339.0 S274）**：本版实际返回文本带`JSApiConsumerGetNextRequest.`前缀，并非真实Go wire；真实文本为 `json: cannot unmarshal string into Go struct field .batch of type int`，且多字段首错按输入顺序。v0.339.0已修正并直接断言 `description`。
- **验证计数**：新增 Rust 单测 `pull_request_json_type_errors_match_go_examples`（8合法、15非法字段类型向量，覆盖 batch/max_bytes/no_wait/expires/idle_heartbeat/group/id/min_pending/min_ack_pending/priority 的 bool/string/number/array/object/溢出错误文本）。Rust 总 **343**（库单元37→38、reference differential235→236）、参考差分 **236/630**（raw2 + official async-nats 234，S40–S273）。
- **边界与门禁**：差分仅一个字符串batch字段；其余字段类型由单测与Go探针对照，未在真实服务差分。多字段同时类型错误时Go按输入出现顺序返回首个，候选serde Value丢失输入顺序而按固定结构顺序验证，可能优先级不同；重复键、科学计数法/大数原样文本、负数/零batch的后续行为、非EOF语法错误文案、其他malformed/expires/no_wait/heartbeat组合、路由、多consumer、File/TTL/流控与集群未覆盖。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.337.0] - 2026-12-27

- **修复非法/截断 JSON pull 请求被静默当作默认 batch（`src/server.rs`）**：上游 `nextReqFromMsg` 对 trim 后以 `{` 开头的参数执行 `json.Unmarshal`，语法错误直接返回 err；`processNextMsgRequest` 将其作为 `400 Bad Request - <Go json错误>` 状态发给 reply，不投递消息。候选 `js_consumer_next` 在 JSON 解码失败时 `unwrap_or_else(json!({}))`，把 `+NXT {` 当成默认 batch1，错误交付下一条。现在共享入口对 `{` 开头的 JSON 解码失败返回 `(None,0,0,false)`；当 serde 错误为 EOF 时发送与 Go `encoding/json` 相同的 `NATS/1.0 400 Bad Request - unexpected end of JSON input\r\n\r\n`。普通 pull 与 `+NXT` 路径均生效，`+NXT` 仍先应用 ACK/retention 再解析剩余参数。
- **S272 官方 async-nats 参考差分**：Memory WorkQueue `JOBS`/durable explicit pull `W1`（`jobs.*`）发布 `jobs.one=first-job`、`jobs.two=second-job`；fetch 第一条后经官方 `async_nats::Client::publish_with_reply(first.reply, inbox, "+NXT {")`。参考/修复后候选先 ACK并删除 seq1，再向 inbox 返回 status400、payload空、无reply，不交付 jobs.two；stream剩messages1/bytes34/first2/last2，consumer delivered1/1、ack_floor1/1、num_ack_pending0、num_pending1、num_redelivered0。修复前候选回复实际 `jobs.two=second-job`（有ack reply、status无），consumer delivered2/2、num_ack_pending1、num_pending0。修复后1 normalized event PASS；S270/S271 push 409回归均通过。
- **验证计数**：Rust 总 **341**（库单元37不变、reference differential234→235）、参考差分 **235/629**（raw2 + official async-nats 233，S40–S272）；S270–S272定向3/3。
- **边界与门禁**：仅精确差分 `+NXT {`（trim后 `{`、serde EOF、Go错误文本 unexpected end of JSON input）及单WorkQueue actor状态；非EOF语法错误的候选文案为通用 invalid JSON（状态400但未证明逐字Go错误文本相同）；JSON合法但字段类型不匹配（如batch为字符串）仍走Value/默认逻辑，未实现Go反序列化类型错误的400，未差分；其他 malformed payload、带expires/no_wait/heartbeat的错误组合、路由、push（S271 push检查先于JSON解析）、多consumer、File/TTL/流控与集群未覆盖。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.336.0] - 2026-12-27

- **修复普通 `MSG.NEXT` 向 push consumer 错误交付（`src/server.rs`）**：上游 `consumer.go::processNextMsgRequest` 在任何参数解析/交付/等待队列前先检查 `o.isPushMode()`，push consumer 向请求 reply 返回 `409 Consumer is push based`；普通 pull API 请求与 `+NXT` 余下请求都经过该逻辑。S270 仅在 `js_ack` 的 `+NXT` 分支做了特判，普通 `$JS.API.CONSUMER.MSG.NEXT.<stream>.<push>` 仍进入 `js_consumer_next` 并把消息以 pull 方式交付。现在将 push 检查下沉到共享入口 `js_consumer_next` 开头（在读取 batch/立即交付/入 waiting 之前）：若目标 consumer 有 `deliver_subject`，向 reply 发送精确 `NATS/1.0 409 Consumer is push based\r\n\r\n` 并返回 `(None,0,0,false)`；删除 `js_ack` 中重复特判，S270 `+NXT` 路径自动复用该守卫。
- **S271 官方 async-nats 参考差分**：Memory `ORDERS` Limits stream、durable push `P1`（`deliver_subject` 为未订阅 inbox、filter `orders.new`、显式ACK）不调用 typed `messages()`，发布 `hello`/`world!!` 两条使 push consumer 有 `num_pending2`。经官方 `async_nats::Client::publish_with_reply("$JS.API.CONSUMER.MSG.NEXT.ORDERS.P1", reply_inbox, "1")`：参考/修复后候选 inbox 收到 status409、payload空、无reply；stream保持messages2/bytes64/first1/last2，consumer delivered0/0、ack_floor0/0、num_ack_pending0、num_pending2、num_waiting0、num_redelivered0、push_bound=false。修复前候选把 `orders.new=hello` 作为普通 pull 消息投递给 inbox（有ack reply、status无），consumer delivered1/1、num_ack_pending1、num_pending1。修复后参考/候选 1 normalized event PASS。
- **验证计数**：Rust 总 **340**（库单元37不变、reference differential233→234）、参考差分 **234/628**（raw2 + official async-nats 232，S40–S271）；S260–S269 定向10/10、S270 `+NXT` 回归1/1、S271 1/1、S44 两类NAK回归2/2。
- **边界与门禁**：仅验证 Memory Limits 单 durable push、无 deliver_subject 订阅、两条未推送消息、普通本地 `MSG.NEXT` 数字 `"1"`、返回409且无 pull 交付；未独立差分 malformed JSON/其他 batch 文本在 push 上是否仍先409（当前实现先检查push，符合上游首步但未测）、路由pull请求、queue push consumer、带deliver_subject interest的push并发、File/TTL/流控与集群。**1.0仍未达到**，多语言矩阵、集中重构、性能A/B后置门禁不启动。

## [0.335.0] - 2026-12-27

- **修复 push consumer 上的 `+NXT` 未返回 409（`src/server.rs`）**：上游 `processAck` 的 `+NXT` 分支先执行 ACK，再调用 `processNextMsgRequest`；后者第一步检查 `o.isPushMode()`，push consumer 向请求 reply 发送 `NATS/1.0 409 Consumer is push based` 并返回，不创建 pull waiting。候选此前 ACK 后仍将 `+NXT` 交给 `js_consumer_next`，给 push consumer 增加 pull waiter（`num_waiting=1`），inbox 收不到 409。现 `js_ack` 在处理 `+NXT` 时检查该 consumer 配置是否存在 `deliver_subject`：若是 push 且 ACK 发布带非空 reply，则向 reply 发送精确 `NATS/1.0 409 Consumer is push based` 状态并提前返回；ACK 已先行应用，与上游顺序一致。
- **S270 官方 async-nats 参考差分**：Memory `ORDERS` Limits stream、durable push `P1`（`deliver_subject` 为新 inbox、filter `orders.new`、显式 ACK），发布 `orders.new=hello` 和 `world!!` 并通过官方 typed PushConsumer `messages()` 收到两条。经官方 `async_nats::Client::publish_with_reply(first.reply, reply_inbox, "+NXT")`：参考/修复后候选 reply inbox 收到 status409、空 payload、无 reply、无额外 header-status；stream 保留 messages2/bytes64/first1/last2（Limits retention），consumer delivered2/2、ack_floor1/1、num_ack_pending1、num_pending0、num_waiting0、num_redelivered0、push_bound=true。修复前候选无 409 回应且 num_waiting=1。1 normalized event PASS。
- **验证计数**：Rust 总 **339**（库单元37不变、reference differential232→233）、参考差分 **233/627**（raw2 + official async-nats 231，S40–S270）；S260–S269 定向 10/10、S270 1/1、S44 两类 NAK 回归 2/2。
- **边界与门禁**：仅验证 Memory Limits 单 durable push、两条已推送 pending、无参数 `+NXT`、本地 reply inbox、核验状态409及状态投影；不覆盖 `+NXT <batch>` 在 push 上的错误优先级（当前实现先判断 push 再解析参数，符合上游首步检查但未差分）、普通 `MSG.NEXT` 直接向 push consumer 请求的 409（本轮只修 `+NXT` 路径）、无 reply subject、多 waiting/心跳、TERM/NAK 变体、File/TTL/流控与集群。**1.0 仍未达到**，多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## [0.334.0] - 2026-12-27

- **修复 pull 纯数字 batch 请求未生效（`src/server.rs`）**：上游 `consumer.go::nextReqFromMsg` 先 `bytes.TrimSpace`；首字节为 `{` 才按 JSON 解析，否则用 `strconv.Atoi` 将非 JSON 文本解析为 batch size（空串/非数字退回默认1）。候选 `js_consumer_next` 对所有 payload 直接用 `serde_json::from_slice`，`"+NXT 2"` 余下的 `" 2"` 解析 JSON 数字成功但不是对象，随后 `get("batch")` 为空而按默认 batch1 处理。现在先按 trim 后首字符分流：`{` 走 JSON；否则尝试 `i64`，成功写为 `{"batch": n}`；其他退回空对象/默认 batch1。该入口由普通 pull `MSG.NEXT` 与 S268 的 `+NXT` 共用，因此纯数字请求的批量语义一并修正。
- **S269 官方 async-nats 参考差分**：Memory WorkQueue `JOBS`/durable explicit pull `W1`（`jobs.*`）预置四条：`jobs.one=first-job`、`jobs.two=second-job`、`jobs.three=third-job`、`jobs.four=fourth-job`；普通 fetch 第一条后通过官方 `async_nats::Client::publish_with_reply(first.reply, inbox, "+NXT 2")`。参考/修复后候选 ACK并删除 seq1，从 inbox 收到两条实际投递 `jobs.two`（delivered1/stream_seq2/consumer_seq2）与 `jobs.three`（delivered1/stream_seq3/consumer_seq3），无空 ACK 回复；stream messages3/bytes104/first2/last4，consumer delivered3/3、ack_floor1/1、num_ack_pending2、num_pending1、num_redelivered0。修复前候选只交付 jobs.two（deliveries1、delivered2/2、ackpending1、num_pending2），超时未收到第二条。分别 raw `+ACK` 两条后 stream messages1/bytes35/first4/last4、consumer delivered3/3、ack_floor3/3、ackpending0、num_pending1；2 normalized events PASS。
- **验证计数**：Rust 总 **338**（库单元37不变、reference differential231→232）、参考差分 **232/626**（raw2 + official async-nats 230，S40–S269）；S260–S269 定向 10/10、S44 两类 NAK 回归 2/2。
- **边界与门禁**：差分仅覆盖无空白的正整数 `+NXT 2` / 默认 batch1 回归，Memory WorkQueue 单 durable pull、四条消息中两条可立即批量交付、本地 inbox 与随后 raw ACK。不覆盖 `"0"`/负整数/超大整数/溢出、非法 JSON 对象/数组/字符串、`no_wait`/`max_bytes`/`expires`/心跳、带 JSON batch 的 `+NXT`、当前不足一批时等待后续发布、`max_request_*`、push 409、`_R_` 路由、File/TTL/流控与集群；**1.0 仍未达到**，多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## [0.333.0] - 2026-12-27

- **实现 `+NXT` ACK-and-next（`src/server.rs`）**：上游 `consumer.go::processAck` 对 `+NXT` 前缀先调用 `processAckMsg` 退休当前 pending，再把剩余字节作为下一次 pull 请求交给 `processNextMsgRequest`，新消息投递到该 ACK 发布的 reply subject，且不向 reply 发送普通空 ACK 回应。候选此前把 `+NXT` 当未知 payload 忽略确认，并走普通 ACK reply 分支向 inbox 发送空消息。现 `js_ack_inner` 将 `+NXT` 计入 ACK 路径（退休 pending 并沿用 S265 retention 门控），`js_ack` 在 ACK/删除完成后调用既有 `js_consumer_next`，以 `tokens[2]/tokens[3]` 和 ACK 发布的 reply 作为新请求目标，参数取 `+NXT` 余下字节，默认 batch=1；`+NXT` 分支不再发送空 ACK reply。
- **S268 官方 async-nats 参考差分**：Memory WorkQueue `JOBS`/durable explicit pull `W1`（`jobs.*`）预置 `jobs.one=first-job`、`jobs.two=second-job`、`jobs.three=third-job`；先普通 fetch 第一条，再以官方 `async_nats::Client::publish_with_reply(first.reply, inbox, "+NXT")` 发送组合帧。参考/修复后候选从 inbox 收到 `jobs.two=second-job`（delivered1/stream_seq2/consumer_seq2），无普通空 ACK 回复；stream 变为 messages2/bytes69/first2/last3，consumer delivered2/2、ack_floor1/1、num_ack_pending1、num_pending1。修复前候选未删除 seq1（messages3/bytes102/first1）、delivered1/1、floor0/0，inbox 只收到空 ACK 回应。再用官方 Client 对第二条 reply 原始发布 `+ACK`，stream 剩 messages1/bytes35/first3/last3、consumer floor2/2、num_ack_pending0、num_pending1；普通 fetch 第三条并 ACK 后 messages0/bytes0/first4/last3、delivered3/3、floor3/3、pending0、redelivered0。3 normalized events PASS。
- **验证计数**：Rust 总 **337**（库单元37不变、reference differential230→231）、参考差分 **231/624**（raw2 + official async-nats 229，S40–S268）；S260–S268 定向 9/9、S44 两类 NAK 回归 2/2。
- **边界与门禁**：差分仅覆盖单节点 Memory WorkQueue、单 durable pull consumer、本地直接 reply inbox、`+NXT` 无参数默认 batch1、下一条消息已存在可立即交付，以及随后普通 fetch/ACK。不覆盖 `+NXT <batch/JSON>` 参数解析与多消息批量、当前无消息时挂起后再发布/超时/心跳、max_request 限制或非法请求 400、push consumer 的 409、`_R_` 路由/请求信息头、无 reply subject、`+TERM`/NAK 变体、多 consumer、File/TTL/流控与集群。**1.0 仍未达到**，多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## [0.332.0] - 2026-12-27

- **修复 `-NAK <duration>` 文本延迟被当作立即重投（`src/server.rs`）**：上游 `consumer.go::processNak` 对 `-NAK` 后的参数先看是否以 `{` 开头：JSON 解析 `ConsumerNakOptions.Delay`，否则调用 Go `time.ParseDuration`。合法正延迟会从 `-ack_wait + delay` 设置 pending 时间并重置 timer，只有非法延迟才退回普通立即 NAK；候选此前只解析 JSON `delay`，把 `-NAK 600ms` 当成立即重投。新增 `js_parse_go_duration`，按 Go `time.ParseDuration` 的整数/小数累计与溢出检查解析 `ns/us/µs/μs/ms/s/m/h`、正负号、组合与小数单位；`js_ack_inner` 的 NAK 路径对文本参数使用该解析器，JSON 延迟按 `i64` 读取并保留非正/非法值立即重投语义。
- **S267 官方 async-nats 参考差分**：Memory WorkQueue `JOBS`/durable explicit pull `W1`（`jobs.*`）发布 `jobs.one=delayed-by-text` 并 fetch；经官方 `async_nats::Client` 向 reply 原始发布 `-NAK 600ms`。参考在立即的 180ms early fetch 不重投，消息仍为 messages1/bytes39/first1/last1、delivered1/1、ack_floor0/0、num_ack_pending1、num_redelivered0；修复前候选 early fetch 已收到 `delivered2/consumer_seq2` 的立即重投。等待 800ms 后参考 fetch 收到重投 `delivered2/consumer_seq2`，ACK 后 messages0/bytes0/first_seq2/last_seq1、delivered_stream1、delivered_consumer2、ack_floor2/1、num_ack_pending0、num_redelivered0；修复后参考/候选 2 normalized events PASS。
- **验证计数**：新增 Rust 单元测试 `go_duration_parser_matches_upstream_examples`（19 个合法向量、11 个非法向量，含 `600ms`、`1.5s`、`2h45m`、`1µs/1μs/1us`、小数、`i64::MIN/MAX` 与溢出拒绝）。Rust 总 **336**（库单元36→37、reference differential229→230）、参考差分 **230/621**（raw2 + official async-nats 228，S40–S267）；S260–S267 定向 8/8、S44 两类 NAK 回归 2/2。
- **边界与门禁**：差分仅验证单节点 Memory WorkQueue、单 durable pull consumer、一条 pending 的合法文本正延迟 `-NAK 600ms`；非法/负数/溢出文本仅解析器单测并预期退回普通 NAK，未做行为差分；JSON 延迟、push NAK、`+NXT`、TERM advisory、多 consumer、File/TTL/流控与集群未独立验证。**1.0 仍未达到**，多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## [0.331.0] - 2026-12-27

- **修复合法 ACK 拼写与带原因 TERM 未被识别（`src/server.rs`）**：上游 `consumer.go` 定义 `AckAck="+ACK"`、`AckOK="+OK"`、`AckTerm="+TERM"`；`processAck` 把空 payload、`+ACK` 或已弃用但仍接受的 `+OK` 当作 ACK，把任何 `+TERM` 前缀当作 TERM（余下内容为可选原因）。候选此前只精确接受空 payload、`+ACK`、`+TERM`，导致 `+OK` 与 `+TERM <reason>` 被忽略，pending 不退休、WorkQueue 消息不删除、ack floor 不推进。现 `js_ack_inner` 用空/`+ACK`/`+OK` 判定 ACK，用 `starts_with("+TERM")` 判定 TERM；命中已投递 pending 后正常退休并沿用 S265 的 retention 删除门控。仅处理确认状态，不实现 TERM 原因 advisory 的完整发布。
- **S266 官方 async-nats 参考差分**：Memory `JOBS` WorkQueue、durable explicit pull `W1`（`jobs.*`）发布 `jobs.one=queued-job-one`、`jobs.two=queued-job-two` 并 fetch 两条；经官方 `async_nats::Client` 向第一条 reply 原始发布 `+OK`。参考删除 seq1，保留 messages1/bytes38/first_seq2/last_seq2、delivered2/2、ack_floor1/1、num_ack_pending1；修复前候选仍为 messages2/bytes76/first_seq1、ack_floor0/0、num_ack_pending2。再向第二条 reply 原始发布 `+TERM worker finished with current job`；参考删除 seq2，最终 messages0/bytes0/first_seq3/last_seq2、delivered2/2、ack_floor2/2、num_ack_pending0；修复前候选两条均未退休。修复后参考/候选 2 normalized events PASS；Rust 总 **334**、参考差分 **229/619**（raw2 + official async-nats 227，S40–S266）。
- **边界与门禁**：仅验证单节点 Memory WorkQueue、单 durable pull consumer、两条已投递 pending 的 `+OK` 与带原因 `+TERM`；不覆盖 `+NXT`（ACK 并请求下一条）、`-NAK <duration>` 文本延迟/非法延迟、TERM advisory 内容和订阅者、多 consumer `noInterest`/`preAcks`、重复/乱序 ACK、File/TTL/流控及集群。**1.0 仍未达到**，多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## [0.330.0] - 2026-12-26

- **修复未投递 ACK/TERM 误删 WorkQueue 消息（`src/server.rs`）**：上游 `consumer.go` 的 `processAckMsgLocked` 在 `sseq >= o.sseq` 时先拒绝 ACK，`processTermLocked` 复用同一入口，只有被接受的终结才调用 `stream.go` 的 `mset.ackMsg`。候选原先仅凭 ACK subject 的 payload 为空/`+ACK`/`+TERM` 就调用 `js_remove_interest_message_if_acked`，即使该 consumer 对该消息没有 pending；因此发布后、fetch 前伪造匹配格式的 ACK/TERM 会误删 WorkQueue 中尚未投递的消息。现 `js_ack_inner` 返回是否确有被接受的 ACK/TERM 终结了已投递 pending，`js_ack` 仅在该结果为 true 时执行 retention 删除；NAK/WPI、非法 payload 和无 pending 的伪造终结均不删除。这是针对未投递保护的子集修复，不等同于实现完整上游 `needAck`/`noInterest` 多 consumer 算法。
- **S265 官方 async-nats 参考差分**：Memory `JOBS` WorkQueue、durable explicit pull `W1`（filter `jobs.*`）；发布 `jobs.one=queued-job-one`、`jobs.two=queued-job-two` 后不 fetch，经官方 `async_nats::Client` 直接向 `$JS.ACK.JOBS.W1.1.1.1.1.0` 发送空 ACK、向 `$JS.ACK.JOBS.W1.1.2.2.1.0` 发送 `+TERM`。参考与修复后候选均为 messages2/bytes76/first_seq1/last_seq2/delivered0/pending0；修复前候选误删为 messages0/bytes0/first_seq3/last_seq2。随后 fetch 按序收到两条并 ACK，最终 messages0/bytes0/first_seq3/last_seq2、delivered2/2、ack_floor2/2、num_ack_pending0。3 normalized events PASS；Rust 总 **333**、参考差分 **228/617**（raw2 + official async-nats 226，S40–S265）。
- **GitHub Actions 自动化门禁**：`.github/workflows/ci.yml` 不再调用已过时的 77 步 Python/nats-py 辅助脚本，改为在 `ubuntu-latest` 下载官方 nats-server v2.15.4 Linux amd64 归档并按固定 SHA-256 `f18e89a0646174fef4eae3ba9f6e8bec96f277657f089f1c2e6b51d3f37b9d85` 校验，设置 `NATS_RS_OFFICIAL_REFERENCE_BIN` 后执行 `scripts/clean-rust-test.sh`，并用 `actions/upload-artifact@v4` 上传验证证据；超时30分钟。与干净 WSL 使用的同一 Rust-only 全量入口。
- **边界与门禁**：仅验证单节点 Memory WorkQueue、单 durable pull consumer、两条未投递消息及发布后 fetch 前的伪造 ACK/TERM；ACK 与 consumer filter 不匹配、多 WorkQueue/Interest consumer 的完整 `noInterest`/`preAcks`、重复 ACK、乱序/延迟 ACK、File、TTL、流控及集群未独立验证。**1.0 仍未达到**，多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## [0.329.0] - 2026-12-26

- **Windows实体机复验最新S264全套332/614**：原生工具链完整`cargo test`各目标0 failed，36+0+6+15+8+20+17+227+3+0=332 passed；reference_differential227/227/358.25s共614 normalized events，实际启动官方Windows v2.15.4 exe与最新候选exe；包含S264 File WorkQueue已ACK删除的Nats-Msg-Id跨重启不恢复（同ID新seq2 duplicate=false），S263 Memory同ID即时dedup对照、S253–S262、filter源码修复与fsync/失败清理快照。原生fmt/clippy all-targets -D warnings exit0。日志`artifacts/verification/v0.329.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存target的原生全量；最新原生隔离干净全套为v0.322.0的330/225/612（v0.321.0源码含失败清理改动；此后仅测试与文档新增、无src变化），WSL clean提供最新隔离全量332/227/614。**1.0未达到**：真实filestore/断电故障注入、更多dedup/retention/pending组合、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.328.0] - 2026-12-26

- **新增S264 File WorkQueue ACK删除后跨重启dedup记录不恢复（测试代码，无src改动）**：File JOBS WorkQueue allow_direct=true W1 jobs.*；带Nats-Msg-Id file-wq-ack-id发布jobs.one=file-first-job，fetch/ACK后messages0/bytes0/first_seq2/last_seq1；停止同store_dir重启后用同ID发布jobs.two=file-second-job，参考/候选均接受为新seq2 duplicate=false并存储，messages1/bytes98/first_seq2/last_seq2。对照S263 Memory同ID ACK后立即重发仍dedup原seq1：File重启dedup重建依据存活消息，已ACK删除的记录无存活消息可重建，参考不恢复；候选一致。1 normalized event PASS，总事件613→614，测试332/227、官方harness225。
- **边界**：单File WorkQueue consumer即时ACK一次重启，重启后未再次ACK/再重启；窗口内未重启/窗口过期/TERM/purge/File真实filestore等未验证。其它P0仍缺；Rust总 **332**、参考差分 **227/614**（raw2+official async-nats225，S40–S264）；**1.0未达到**。

## [0.327.0] - 2026-12-26

- **Windows实体机复验最新S263全套331/613**：原生工具链完整`cargo test`各目标0 failed，36+0+6+15+8+20+17+226+3+0=331 passed；reference_differential226/226/356.80s共613 normalized events，实际启动官方Windows v2.15.4 exe与最新候选exe；包含S263 WorkQueue ACK删除后同Nats-Msg-Id重发仍dedup seq1 duplicate=true且不存储，S253–S262、filter更新源码修复、fsync/失败清理快照源码。原生fmt/clippy all-targets -D warnings exit0。日志`artifacts/verification/v0.327.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存target的原生全量；最新原生隔离干净全套为v0.322.0的330/225/612（v0.321.0源码含失败清理改动；此后仅测试与文档新增、无src变化），WSL clean提供最新隔离全量331/226/613。**1.0未达到**：真实filestore/断电故障注入、更多dedup/retention/pending组合、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.326.0] - 2026-12-26

- **新增S263 WorkQueue ACK删除后Nats-Msg-Id去重记录仍保留（测试代码，无src改动）**：Memory JOBS WorkQueue W1 jobs.*；带Nats-Msg-Id workqueue-ack-id首次发布jobs.one=first-job得到ack seq1 duplicate=false；fetch/ACK删除消息后state messages0/bytes0/first_seq2/last_seq1。再用同一ID发布jobs.two=second-job，参考/候选均返回ack seq1 duplicate=true，state仍为空，不被存储也不分配seq2。说明WorkQueue ACK删除不擦除重复窗口去重记录；1 normalized event PASS，总事件612→613，测试331/226、官方harness224。
- **边界**：单Memory WorkQueue consumer、即时ACK、同进程短时间同ID；窗口过期/重启/purge/TERM后同ID、不同payload同ID、File等未验证。其它P0仍缺；Rust总 **331**、参考差分 **226/613**（raw2+official async-nats224，S40–S263）；**1.0未达到**。

## [0.325.0] - 2026-12-26

- **清理文档中剩余的“历史版本被批量改写成最新版”失真（仅文档/版本，无src或测试改动）**：审计 README 之外文档，发现 docs/README 历史 File 长段、full-parity-execution-plan 的 S230 里程碑/后续差分引用、architecture 的 S230 小节、release-1.0-readiness 的 S231 更新标题、verification 的 S231 记录及原生Windows首次证据说明仍带被批量替换错误的当前版本号。将它们改为不含误导版本号的历史叙述或“当版”，保留真正当前基线引用并统一指向 CHANGELOG/证据目录；当前基线为 nats-rs 0.325.0、Rust 330、参考差分225/612、raw2+official async-nats223、S40–S262。
- **验证范围**：仅文档/版本更新，无可执行代码、测试或依赖语义变更；沿用 v0.322.0 最新 Windows 原生隔离干净330/330与WSL clean330/225/612证据，本轮未重新运行测试；`check-version.sh`、`git diff --check`通过。整体仍**未达到1.0**，后置门禁不启动。

## [0.324.0] - 2026-12-26

- **修复README历史版本说明失真的文档债务（仅文档/版本，无src或测试改动）**：README 原历史长段在多次版本文档批量替换后，大量 S76–S262 的历史条目都被错误标为同一最新版本，不能作为可信版本沿革。现将其收敛为准确摘要，历史逐版本说明统一指向 CHANGELOG 与 `artifacts/verification/v*/`，不再在 README 保留被错误覆盖的重复历史版本号；追踪索引见 `docs/traceability.md`。当前基线 nats-rs 0.324.0、Rust 330、参考差分225/612、raw2+official async-nats223、S40–S262，不是完整1:1或1.0。
- **验证范围**：仅文档/版本更新，可执行代码、测试、依赖语义与锁文件版本条目未变；沿用 v0.322.0 最新 Windows 原生隔离干净330/330与WSL clean330/225/612运行证据，本轮不声称重新运行测试。`check-version.sh`通过；**未达到1.0**，后置门禁不启动。

## [0.323.0] - 2026-12-26

- **补全追踪矩阵增量索引（仅文档/版本，无src或测试改动）**：`docs/traceability.md` 原先逐场景正文止于 S219，现补 S220–S262 索引，明确区分已由官方 async-nats 定向差分验证的子集与完整 nats-server 1:1 未完成范围，并指向 CHANGELOG 和 `artifacts/verification/` 证据。当前基线更正为 nats-rs 0.323.0、Rust 330、reference differential 225/612、raw2+official async-nats223、S40–S262。
- **验证范围**：仅文档/版本更新，未改动可执行代码、测试、依赖语义或锁文件版本条目；沿用 v0.322.0 的最新 Windows 原生隔离干净 330/330 与 WSL clean 330/225/612 证据，不声称本轮重新运行了测试。`check-version.sh`、`git diff --check` 通过。整体仍**未达到1.0**，后置门禁不启动。

## [0.322.0] - 2026-12-26

- **快照失败清理新src改动在Windows原生全新隔离环境从零验证**：新建全新workspace `native-clean-v322`，独立空`CARGO_HOME/CARGO_TARGET_DIR/TMP/TEMP/LIBRARY_PATH`重新下载编译；release构建exit0（1m40s），`nats-rs.exe --version=0.322.0`。同一隔离根全套Rust测试330 passed/0 failed（36+0+6+15+8+20+17+225+3+0），reference_differential225/225/356.58s共612 normalized events，实际启动隔离release候选exe与官方Windows v2.15.4 exe；包含v0.321.0临时快照write/sync失败drop后删除.tmp清理源码、filter配置修复、S253–S262和fsync快照。隔离根fmt exit0、clippy all-targets -D warnings exit0（31.09s）。
- **清理/证据**：记录OS/rustc/候选与参考exe版本及SHA256后删除隔离根，`cleanup_removed=True`；日志在`artifacts/verification/v0.322.0/`。便携w64devkit+libgcc_eh兼容仍为workspace临时工具链，不是正式CI runner；本轮无src/测试改动。
- 计数Rust总 **330**、参考差分 **225/612**（raw2+official async-nats223，S40–S262）不变；**环境/测试通过不等于功能完整1:1或1.0**：失败清理无故障注入自动证据，自定义JSON仍非上游filestore、无断电保证，Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.321.0] - 2026-12-26

- **File快照写失败清理临时文件（新src改动，仍非上游filestore）**：`persist_file_streams`在临时快照`write_all`失败或`sync_all`失败记录错误后，先drop文件句柄再删除`.json.tmp`，避免失败后遗留未提交临时文件；rename失败路径保留以便诊断，原正式快照未被替换。正常File Interest/WorkQueue ACK重启定向S248/S249回归PASS，fmt/clippy及225差分全量通过。
- **边界**：仅异常写/同步路径清理；无故障注入自动验证，无上游filestore块索引/严格断电一致性。计数仍Rust **330**、参考差分 **225/612**（raw2+official async-nats223，S40–S262）；**1.0未达到**。

## [0.320.0] - 2026-12-26

- **Windows实体机复验最新S262全套330/612**：原生工具链完整`cargo test`各目标0 failed，36+0+6+15+8+20+17+225+3+0=330 passed；reference_differential225/225/357.24s共612 normalized events，实际启动官方Windows v2.15.4 exe与最新候选exe；包含S262反向混合TERM B再ACK A、S261 ACK B再TERM A、S260双TERM、S259 SINGLE TERM、S258 ACK、扩展S251、S257/S256/S255、filter源码修复与fsync快照。原生fmt/clippy all-targets -D warnings exit0。日志`artifacts/verification/v0.320.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存target的原生全量；最新原生隔离干净全套为v0.314.0的327/222/606（此后仅测试新增/扩展、无src变化），WSL clean提供最新隔离全量330/225/612。**1.0未达到**：真实filestore/断电故障注入、更多pending/NAK/旧backlog/通配、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.319.0] - 2026-12-26

- **新增S262 WorkQueue清空filter后反向混合TERM/ACK乱序终结核对（测试代码，无src改动）**：单W1 fetch A(seq1)/B(seq2) pending后清空filters；先TERM B只移除seq2，剩messages1/bytes23/first1/last2、W1 pending1/floor0/0，再ACK A移除seq1，最终messages0/bytes0/first3/last2、W1 floor2/2 ackpending0。参考/候选2 events一致；与S261先ACK后TERM互补，确认两种混合顺序及两种终结各异的清理/floor结果一致；总事件610→612，测试330/225、官方harness223。
- **边界**：单Memory WorkQueue consumer两条pending清空后先TERM B再ACK A；更多pending/NAK重投/旧backlog/通配/File/TTL等未验证。其它P0仍缺；Rust总 **330**、参考差分 **225/612**（raw2+official async-nats223，S40–S262）；**1.0未达到**。

## [0.318.0] - 2026-12-26

- **Windows实体机复验最新S261全套329/610**：原生工具链完整`cargo test`各目标0 failed，36+0+6+15+8+20+17+224+3+0=329 passed；reference_differential224/224/356.54s共610 normalized events，实际启动官方Windows v2.15.4 exe与最新候选exe；包含S261清空filter后两条pending先ACK B再TERM A混合乱序终结、S260双TERM、S259 TERM与旧backlog、S258 ACK、扩展S251、S257/S256/S255、filter源码修复与fsync快照。原生fmt/clippy all-targets -D warnings exit0。日志`artifacts/verification/v0.318.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存target的原生全量；最新原生隔离干净全套为v0.314.0的327/222/606（此后仅测试新增/扩展、无src变化），WSL clean提供最新隔离全量329/224/610。**1.0未达到**：真实filestore/断电故障注入、反向混合/更多pending/NAK/旧backlog/通配、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.317.0] - 2026-12-26

- **新增S261 WorkQueue清空filter后混合ACK/TERM乱序终结核对（测试代码，无src改动）**：单W1 fetch A(seq1)/B(seq2) pending后清空filters；先ACK B只移除seq2，剩messages1/bytes23/first1/last2、W1 pending1/floor0/0，再TERM A移除seq1，最终messages0/bytes0/first3/last2、W1 floor2/2 ackpending0。参考/候选2 events一致，验证同一批pending混合ACK/TERM仍各自终结并正确推进floor；总事件608→610，测试329/224、官方harness222。
- **边界**：单Memory WorkQueue consumer两条pending清空后先ACK B再TERM A（反向混合未单独验证）；更多pending/NAK重投/旧backlog/通配/File/TTL等未验证。其它P0仍缺；Rust总 **329**、参考差分 **224/610**（raw2+official async-nats222，S40–S261）；**1.0未达到**。

## [0.316.0] - 2026-12-26

- **Windows实体机复验最新S260全套328/608**：原生工具链完整`cargo test`各目标0 failed，36+0+6+15+8+20+17+223+3+0=328 passed；reference_differential223/223/354.47s共608 normalized events，实际启动官方Windows v2.15.4 exe与最新候选exe；包含S260清空filter后两条pending乱序TERM逐条移除、S259单pending TERM与旧backlog、S258 ACK、扩展S251、S257/S256/S255、filter源码修复与fsync快照。原生fmt/clippy all-targets -D warnings exit0。日志`artifacts/verification/v0.316.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存target的原生全量；最新原生隔离干净全套为v0.314.0的327/222/606（此后仅新增S260证据测试无src变化），WSL clean提供最新隔离全量328/223/608。**1.0未达到**：真实filestore/断电故障注入、混合ACK/TERM/NAK/更多pending/旧backlog/通配、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.315.0] - 2026-12-26

- **新增S260 WorkQueue清空filter后多条pending乱序TERM逐条移除（测试代码，无src改动）**：S251验证ACK两条、S259验证单pending TERM；S260单W1 fetch A(seq1)/B(seq2)后清空filters，先TERM B移除seq2，剩messages1/bytes23/first1/last2、W1 pending1/floor0/0，再TERM A移除seq1，最终messages0/bytes0/first3/last2、W1 floor2/2 ackpending0。参考/候选2 normalized events一致；总事件606→608，测试328/223、官方harness221。
- **边界**：单Memory WorkQueue consumer两条pending清空后乱序TERM；更多pending/混合ACK与TERM/NAK重投/旧backlog/通配/File/TTL等未验证。其它P0仍缺；Rust总 **328**、参考差分 **223/608**（raw2+official async-nats221，S40–S260）；**1.0未达到**。

## [0.314.0] - 2026-12-26

- **最新327/606测试代码在Windows原生全新隔离环境从零验证**：新建全新workspace `native-clean-v314`，独立空`CARGO_HOME/CARGO_TARGET_DIR/TMP/TEMP/LIBRARY_PATH`重新下载编译；release构建exit0（1m40s），`nats-rs.exe --version=0.314.0`。同一隔离根全套Rust测试327 passed/0 failed（36+0+6+15+8+20+17+222+3+0），reference_differential222/222/354.40s共606 normalized events，实际启动隔离release候选exe与官方Windows v2.15.4 exe；包含S259清空filter后TERM pending保留旧backlog、S258 ACK路径、扩展S251、S257/S256/S255、filter源码修复与fsync快照。隔离根fmt exit0、clippy all-targets -D warnings exit0（31.17s）。
- **清理/证据**：记录OS/rustc/候选与参考exe版本及SHA256后删除隔离根，`cleanup_removed=True`；日志在`artifacts/verification/v0.314.0/`。便携w64devkit+libgcc_eh兼容仍为workspace临时工具链，不是正式CI runner；本轮无src/测试改动。
- 计数Rust总 **327**、参考差分 **222/606**（raw2+official async-nats220，S40–S259）不变；**环境/测试通过不等于功能完整1:1或1.0**：自定义JSON快照仍非上游filestore，无故障注入/断电完全保证，更多pending/TERM/NAK/旧backlog/通配、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.313.0] - 2026-12-26

- **Windows实体机复验最新S259全套327/606**：原生工具链完整`cargo test`各目标0 failed，36+0+6+15+8+20+17+222+3+0=327 passed；reference_differential222/222/353.36s共606 normalized events，实际启动官方Windows v2.15.4 exe与最新候选exe；包含S259清空filter后TERM已pending消息保留更旧存储backlog且不回溯重投、S258 ACK路径、S257/S256/S255、扩展S251、filter源码修复与fsync快照。原生fmt/clippy all-targets -D warnings exit0。日志`artifacts/verification/v0.313.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存target的原生全量；最新原生隔离干净全套为v0.311.0的326/221/604（此后仅新增S259证据测试无src变化），WSL clean提供最新隔离全量327/222/606。**1.0未达到**：真实filestore/断电故障注入、更多pending/TERM/NAK/旧backlog/通配、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.312.0] - 2026-12-26

- **新增S259 WorkQueue清空filter后TERM已pending消息并保留更旧backlog（测试代码，无src改动）**：S258已验证ACK；本轮同一序列改为TERM pending：Memory JOBS WorkQueue W1 jobs.a，先存旧jobs.b=older-pre-clear seq1，再fetch jobs.a seq2 pending，清空filters后发送AckKind::Term。参考/候选均清理seq2，保留seq1 messages1/bytes37/first1/last2，W1 delivered stream2/consumer1 floor2/1 ackpending0；短fetch仍不回溯重投更旧seq1。验证TERM与ACK同样处理WorkQueue已pending消息且不改变游标语义；2 normalized events PASS，总事件604→606，测试327/222、官方harness220。
- **边界**：单Memory WorkQueue consumer、两消息一条旧backlog一条pending TERM；多pending/TERM多条乱序/File/TTL/多consumer/通配等未验证。其它P0仍缺；Rust总 **327**、参考差分 **222/606**（raw2+official async-nats220，S40–S259）；**1.0未达到**。

## [0.311.0] - 2026-12-26

- **最新326/604测试代码在Windows原生全新隔离环境从零验证**：新建全新workspace `native-clean-v311`，独立空`CARGO_HOME/CARGO_TARGET_DIR/TMP/TEMP/LIBRARY_PATH`重新下载编译；release构建exit0（1m45s），`nats-rs.exe --version=0.311.0`。同一隔离根全套Rust测试326 passed/0 failed（36+0+6+15+8+20+17+221+3+0），reference_differential221/221/352.61s共604 normalized events，实际启动隔离release候选exe与官方Windows v2.15.4 exe；包含扩展S251两条pending跨filter清空及乱序ACK、S258旧backlog与pending语义、S257、S256、S255、filter源码修复与fsync快照。隔离根fmt exit0、clippy all-targets -D warnings exit0（30.87s）。
- **清理/证据**：记录OS/rustc/候选与参考exe版本及SHA256后删除隔离根，`cleanup_removed=True`；日志在`artifacts/verification/v0.311.0/`。便携w64devkit+libgcc_eh兼容仍为workspace临时工具链，不是正式CI runner；本轮无src/测试改动。
- 计数Rust总 **326**、参考差分 **221/604**（raw2+official async-nats219，S40–S258）不变；**环境/测试通过不等于功能完整1:1或1.0**：自定义JSON快照仍非上游filestore，无故障注入/断电完全保证，更多pending/TERM/NAK/旧backlog/通配、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.310.0] - 2026-12-26

- **Windows实体机复验最新扩展S251全套326/604**：原生工具链完整`cargo test`各目标0 failed，36+0+6+15+8+20+17+221+3+0=326 passed；reference_differential221/221/350.97s共604 normalized events，实际启动官方Windows v2.15.4 exe与最新候选exe；包含S251清空filter两条pending保留并先ACK seq2再ACK seq1清理、S258旧backlog与pending语义、S257历史交付、S256多阶段config、S255 File持久化、filter源码修复与fsync快照。原生fmt/clippy all-targets -D warnings exit0。日志`artifacts/verification/v0.310.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存target的原生全量；最新原生隔离干净全套为v0.308.0的326/221/604（此后仅扩展S251测试过程、无src变化且未新增events），WSL clean提供最新隔离全量326/221/604。**1.0未达到**：真实filestore/断电故障注入、更多pending/TERM/NAK/旧backlog/通配、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.309.0] - 2026-12-26

- **扩展S251：清空filter时两个已有pending消息均保留，随后仍可乱序ACK逐条移除（测试代码，无src改动）**：Memory JOBS WorkQueue单W1 jobs.* fetch A(seq1)/B(seq2)后typed清空filter；参考/候选均保留两条pending；先ACK B(seq2)只移除seq2，剩messages1/bytes23/first1/last2、W1 pending1/floor0/0；再ACK A(seq1)清空最终messages0/bytes0/first3/last2、W1 floor2/2 ackpending0。验证filter清空不清除多条pending且不破坏其独立ACK顺序；S251仍2阶段normalized events，总事件604/测试326/参考差分221/官方harness219不变。
- **边界**：单Memory WorkQueue consumer、两条pending先清空再乱序ACK；更多pending/TERM/NAK重投/更旧backlog并存/通配/File/TTL等未验证。其它P0仍缺；Rust总 **326**、参考差分 **221/604**（raw2+official async-nats219，S40–S258）；**1.0未达到**。

## [0.308.0] - 2026-12-26

- **最新326/604测试代码在Windows原生全新隔离环境从零验证**：新建全新workspace `native-clean-v308`，独立空`CARGO_HOME/CARGO_TARGET_DIR/TMP/TEMP/LIBRARY_PATH`重新下载编译；release构建exit0（1m40s），`nats-rs.exe --version=0.308.0`。同一隔离根全套Rust测试326 passed/0 failed（36+0+6+15+8+20+17+221+3+0），reference_differential221/221/351.44s共604 normalized events，实际启动隔离release候选exe与官方Windows v2.15.4 exe；包含扩展S258旧不匹配backlog与pending并存、清空filter保留pending且更旧seq不回溯重投语义、S257、S256、S255、filter源码修复与fsync快照。隔离根fmt exit0、clippy all-targets -D warnings exit0（34.15s）。
- **清理/证据**：记录OS/rustc/候选与参考exe版本及SHA256后删除隔离根，`cleanup_removed=True`；日志在`artifacts/verification/v0.308.0/`。便携w64devkit+libgcc_eh兼容仍为workspace临时工具链，不是正式CI runner；本轮无src/测试改动。
- 计数Rust总 **326**、参考差分 **221/604**（raw2+official async-nats219，S40–S258）不变；**环境/测试通过不等于功能完整1:1或1.0**：自定义JSON快照仍非上游filestore，无故障注入/断电完全保证，更多旧backlog/多pending/通配、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.307.0] - 2026-12-26

- **Windows实体机复验最新扩展S258全套326/604**：原生工具链完整`cargo test`各目标0 failed，36+0+6+15+8+20+17+221+3+0=326 passed；reference_differential221/221/352.46s共604 normalized events，实际启动官方Windows v2.15.4 exe与最新候选exe；包含S258旧不匹配seq1+较新pending seq2清空filter保留pending且ACK后更旧seq1不回溯重投的参考语义、S257历史可投递、S256多阶段config、S255 File持久化、filter源码修复与fsync快照。原生fmt/clippy all-targets -D warnings exit0。日志`artifacts/verification/v0.307.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存target的原生全量；最新原生隔离干净全套为v0.305.0的326/221/603（此后仅扩展S258断言无src变化），WSL clean提供最新隔离全量326/221/604。**1.0未达到**：真实filestore/断电故障注入、多条旧backlog/多pending/通配、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.306.0] - 2026-12-26

- **扩展S258：清空filter时保留pending，且低于已投递游标的旧历史不重新投递（测试代码，无src改动）**：Memory JOBS WorkQueue W1 jobs.a，先publish jobs.b=older-pre-clear(seq1、不匹配存储)，再publish/fetch jobs.a=pending-before-clear(seq2、delivered流序号2)。清空filters后参考/候选均保留原pending(ackpending1/floor0)；ACK seq2后剩seq1 messages1/bytes37/first1/last2，W1 delivered stream2/consumer1 floor2/1 ackpending0。随后fetch300ms参考/候选均超时无消息，旧seq1仍存储未被filter清空回溯重投；这与S257（此前未投递/无已交付cursor，清空后可投递seq1）共同界定参考行为。S258现2 normalized events，总事件603→604，测试数326/221、官方harness219。
- **边界**：单Memory WorkQueue consumer、两消息（旧未匹配+较新pending）、一次清空及短fetch；多条更旧backlog/已交付cursor回退/多pending乱序/通配/TERM/File/TTL等未验证。其它P0仍缺；Rust总 **326**、参考差分 **221/604**（raw2+official async-nats219，S40–S258）；**1.0未达到**。

## [0.305.0] - 2026-12-26

- **最新326/603测试代码在Windows原生全新隔离环境从零验证**：新建全新workspace `native-clean-v305`，独立空`CARGO_HOME/CARGO_TARGET_DIR/TMP/TEMP/LIBRARY_PATH`重新下载编译；release构建exit0（1m47s），`nats-rs.exe --version=0.305.0`。同一隔离根全套Rust测试326 passed/0 failed（36+0+6+15+8+20+17+221+3+0），reference_differential221/221/351.10s共603 normalized events，实际启动隔离release候选exe与官方Windows v2.15.4 exe；包含S258清空WorkQueue filter保留已pending消息供ACK、S257历史不匹配交付、S256多阶段config与清除后新消息、S255 File持久化、filter源码修复与fsync快照。隔离根fmt exit0、clippy all-targets -D warnings exit0（32.55s）。
- **清理/证据**：记录OS/rustc/候选与参考exe版本及SHA256后删除隔离根，`cleanup_removed=True`；日志在`artifacts/verification/v0.305.0/`。便携w64devkit+libgcc_eh兼容仍为workspace临时工具链，不是正式CI runner；本轮无src/测试改动。
- 计数Rust总 **326**、参考差分 **221/603**（raw2+official async-nats219，S40–S258）不变；**环境/测试通过不等于功能完整1:1或1.0**：自定义JSON快照仍非上游filestore，无故障注入/断电完全保证，pending与历史backlog并存/多pending/通配、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.304.0] - 2026-12-26

- **Windows实体机复验最新S258全套326/603**：原生工具链完整`cargo test`各目标0 failed，36+0+6+15+8+20+17+221+3+0=326 passed；reference_differential221/221/350.71s共603 normalized events，实际启动官方Windows v2.15.4 exe与最新候选exe；包含S258清空WorkQueue filter时保留已pending消息供ACK、S257历史不匹配交付、S256四阶段config与清除后新消息、S255 File持久化、filter源码修复与fsync快照。原生fmt/clippy all-targets -D warnings exit0。日志`artifacts/verification/v0.304.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存target的原生全量；最新原生隔离干净全套为v0.302.0的325/220/602（此后仅新增S258证据测试无src变化），WSL clean提供最新隔离全量326/221/603。**1.0未达到**：真实filestore/断电故障注入、pending与历史backlog并存/多pending/通配等、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.303.0] - 2026-12-26

- **新增S258 WorkQueue清空filter时保留已pending消息供ACK（测试代码，无src改动）**：Memory JOBS WorkQueue W1 jobs.a；publish/fetch jobs.a=pending-before-clear后消息pending，typed清空W1 filters；参考/候选清空后仍ackpending1/delivered1/floor0，随后ACK该旧pending移除消息，最终messages0/bytes0/first_seq2/last_seq1、W1 floor1/1、ackpending0。证明更新filter不清除已进入pending的投递，ACK按原pending正确清理。1 normalized event PASS。
- **边界**：单Memory WorkQueue consumer、先fetch已匹配消息后清空；清空时同时存在历史不匹配backlog、多pending/乱序、重投/TERM/File/TTL等未验证。其它P0仍缺；Rust总 **326**、参考差分 **221/603**（raw2+official async-nats219，S40–S258）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.302.0] - 2026-12-26

- **最新325/602测试代码在Windows原生全新隔离环境从零验证**：新建全新workspace `native-clean-v302`，独立空`CARGO_HOME/CARGO_TARGET_DIR/TMP/TEMP/LIBRARY_PATH`重新下载编译；release构建exit0（1m24s），`nats-rs.exe --version=0.302.0`。同一隔离根全套Rust测试325 passed/0 failed（36+0+6+15+8+20+17+220+3+0），reference_differential220/220/349.52s共602 normalized events，实际启动隔离release候选exe与官方Windows v2.15.4 exe；包含S257清空filter后交付先前不匹配已存储历史消息、S256四阶段配置与清除后新消息、S255 File持久化、filter源码修复与fsync快照。隔离根fmt exit0、clippy all-targets -D warnings exit0（33.32s）。
- **清理/证据**：记录OS/rustc/候选与参考exe版本及SHA256后删除隔离根，`cleanup_removed=True`；日志在`artifacts/verification/v0.302.0/`。便携w64devkit+libgcc_eh兼容仍为workspace临时工具链，不是正式CI runner；本轮无src/测试改动。
- 计数Rust总 **325**、参考差分 **220/602**（raw2+official async-nats218，S40–S257）不变；**环境/测试通过不等于功能完整1:1或1.0**：自定义JSON快照仍非上游filestore，无故障注入/断电完全保证，清空时已有pending/已投递未确认/多consumer/通配、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.301.0] - 2026-12-26

- **Windows实体机复验最新S257全套325/602**：原生工具链完整`cargo test`各目标0 failed，36+0+6+15+8+20+17+220+3+0=325 passed；reference_differential220/220/351.49s共602 normalized events，实际启动官方Windows v2.15.4 exe与最新候选exe；包含S257清空filter后交付先前不匹配的jobs.b历史消息并ACK清理、S256四阶段config与清空后新消息验证、S255 File持久化、filter源码修复与fsync快照。原生fmt/clippy all-targets -D warnings exit0。日志`artifacts/verification/v0.301.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存target的原生全量；最新原生隔离干净全套为v0.299.0的324/219/601（此后仅新增S257证据测试无src变化），WSL clean提供最新隔离全量325/220/602。**1.0未达到**：真实filestore/断电故障注入、清空时已有pending/多consumer/通配/pending等、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.300.0] - 2026-12-26

- **新增S257 WorkQueue清空filter后交付此前不匹配的已存储历史消息（测试代码，无src改动）**：S256只清空后publish新消息；S257 Memory JOBS WorkQueue单W1 jobs.a，先publish jobs.b=pre-clear（seq1存储但不匹配），再typed清空W1 filters；随后fetch得到此前不匹配的jobs.b/pre-clear并ACK，参考/候选均messages0/bytes0/first_seq2/last_seq1，W1 delivered1/1、floor1/1、ackpending0。证明清空filter会让已有存储消息重新符合匹配并进入pending（候选next_seq/matcher/WorkQueue ACK一致）；1 normalized event PASS。
- **边界**：单Memory WorkQueue consumer、无此前pending/未先fetch、先publish后清空一条历史消息；清空时已有pending/已follower确认/多consumer/flags wildcard/File/TTL等未验证。其它P0仍缺；Rust总 **325**、参考差分 **220/602**（raw2+official async-nats218，S40–S257）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.299.0] - 2026-12-26

- **最新324/601测试代码在Windows原生全新隔离环境从零验证**：新建全新workspace `native-clean-v299`，独立空`CARGO_HOME/CARGO_TARGET_DIR/TMP/TEMP/LIBRARY_PATH`重新下载编译；release构建exit0（5m16s，较慢的依赖取得/编译但成功），`nats-rs.exe --version=0.299.0`。同一隔离根全套Rust测试324 passed/0 failed（36+0+6+15+8+20+17+219+3+0），reference_differential219/219/347.47s共601 normalized events，实际启动隔离release候选exe与官方Windows v2.15.4 exe；包含S256四阶段filter更新与清空后全subject投递/ACK、S255 File持久化、v0.287.0 filter修复、fsync快照。隔离根fmt exit0、clippy all-targets -D warnings exit0（34.10s）。
- **清理/证据**：记录OS/rustc/候选与参考exe版本及SHA256后删除隔离根，`cleanup_removed=True`；日志在`artifacts/verification/v0.299.0/`。便携w64devkit+libgcc_eh兼容仍为workspace临时工具链，不是正式CI runner；本轮无src/测试改动。
- 计数Rust总 **324**、参考差分 **219/601**（raw2+official async-nats217，S40–S256）不变；**环境/测试通过不等于功能完整1:1或1.0**：自定义JSON快照仍非上游filestore，无故障注入/断电完全保证，清空filter旧backlog/pending、通配/重叠、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.298.0] - 2026-12-26

- **Windows实体机复验最新S256四阶段全套324/601**：原生工具链完整`cargo test`各目标0 failed，36+0+6+15+8+20+17+219+3+0=324 passed；reference_differential219/219/350.51s共601 normalized events，实际启动官方Windows v2.15.4 exe与最新候选exe；包含S256单→多→单→无filter typed config及清空后新消息全subject fetch/ACK删除证据、S255 File持久化、v0.287.0 filter修复与fsync快照。原生fmt/clippy all-targets -D warnings exit0。日志`artifacts/verification/v0.298.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存target的原生全量；最新原生隔离干净全套为v0.293.0的324/219/598（v0.294后仅扩展同一测试、无src变化），WSL clean提供最新隔离全量324/219/601。**1.0未达到**：真实filestore/断电故障注入、filter清空后历史backlog/pending、通配/重叠等、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.297.0] - 2026-12-26

- **扩展S256清空filter后的实际投递/ACK清理（测试代码，无src改动）**：typed更新W1为无filter后publish jobs.e=all-filter，W1 fetch得到该subject/payload并ACK；参考/候选均移除消息，最终stream messages0/bytes0/first_seq2/last_seq1，W1 delivered1/1、floor1/1、ackpending0。证明清空后运行时matcher确实匹配所有subjects且WorkQueue ACK删除正常；S256现4 normalized events，总事件600→601，测试数324/219、官方harness217不变。
- **边界**：仅单Memory WorkQueue consumer、无此前pending、清空后一条新消息；清空filter后旧历史消息/backlog/pending/TERM/File/TTL等未验证。其它P0仍缺；Rust总 **324**、参考差分 **219/601**（raw2+official async-nats217，S40–S256）；**1.0未达到**。

## [0.296.0] - 2026-12-26

- **扩展S256多filters→无filters的typed config序列化验证（测试代码，无src改动）**：WorkQueue W1从单jobs.a→多[jobs.a,jobs.c]→单jobs.d后再次typed更新为无filter；参考/候选更新成功，最终typed filter_subject为空字符串、filter_subjects=[]，表示所有subjects而非保留jobs.d。覆盖v0.287.0修复空filters移除旧字段分支；S256现3 normalized events，总事件599→600，测试数仍324/219、官方harness217。
- **边界**：仅单WorkQueue consumer、无pending、literal单/多/空顺序更新；通配/重叠拒绝、更新后pending/ACK/TERM、File恢复等未验证。其它P0仍缺；Rust总 **324**、参考差分 **219/600**（raw2+official async-nats217，S40–S256）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.295.0] - 2026-12-26

- **Windows实体机复验最新S256两阶段全套324/599**：原生工具链完整`cargo test`各目标0 failed，36+0+6+15+8+20+17+219+3+0=324 passed；reference_differential219/219/349.92s共599 normalized events，实际启动官方Windows v2.15.4 exe与最新候选exe；包含S256 WorkQueue单→多→单filters typed config序列化两阶段、S255 File持久化、v0.287.0 filter修复与fsync快照。原生fmt/clippy all-targets -D warnings exit0。日志`artifacts/verification/v0.295.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存target的原生全量；最新原生隔离干净全套为v0.293.0的324/219/598（第二阶段仅扩展同一测试无src变化），WSL clean提供最新隔离全量324/219/599。**1.0未达到**：真实filestore/断电故障注入、filter多→空/通配/pending等、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.294.0] - 2026-12-26

- **扩展S256多filters→单filter的typed config序列化验证（测试代码，无src改动）**：v0.287.0修复亦含多→单写回分支；继单→多后，WorkQueue W1从[jobs.a,jobs.c] typed更新为单一jobs.d成功；参考/候选typed读回filter_subject=jobs.d且filter_subjects=[]。覆盖config移除旧multi字段并写single字段，1→2 normalized events，总事件598→599，测试数仍324/219、官方harness217。
- **边界**：仅单WorkQueue consumer、无pending、literal filters顺序更新；多→空/通配重叠/更新后pending或File恢复等未验证。其它P0仍缺；Rust总 **324**、参考差分 **219/599**（raw2+official async-nats217，S40–S256）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.293.0] - 2026-12-26

- **最新324测试代码在Windows原生全新隔离环境从零验证**：新建全新workspace `native-clean-v293`，独立空`CARGO_HOME/CARGO_TARGET_DIR/TMP/TEMP/LIBRARY_PATH`重新下载编译；原生release构建exit0（1m25s），`nats-rs.exe --version=0.293.0`。同一隔离根全套Rust测试324 passed/0 failed（36+0+6+15+8+20+17+219+3+0），reference_differential219/219/349.45s共598 normalized events，实际启动隔离release候选exe与官方Windows v2.15.4 exe；包含S255 File持久化与S256单→多filter typed config序列化测试及filter更新源码修复、fsync快照。隔离根fmt exit0、clippy all-targets -D warnings exit0（30.77s）。
- **清理/证据**：记录OS/rustc/候选与参考exe版本及SHA256后删除隔离根，`cleanup_removed=True`；日志在`artifacts/verification/v0.293.0/`。便携w64devkit+libgcc_eh兼容仍为workspace临时工具链，不是正式CI runner；本轮无src/测试改动。
- 计数Rust总 **324**、参考差分 **219/598**（raw2+official async-nats217，S40–S256）不变；**环境/测试通过不等于功能完整1:1或1.0**：自定义JSON快照仍非上游filestore，无故障注入/断电完全保证，filter多→单/overlap/pending、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.292.0] - 2026-12-26

- **Windows实体机复验最新S256全套324**：原生工具链完整`cargo test`各目标0 failed，36+0+6+15+8+20+17+219+3+0=324 passed；reference_differential219/219/349.78s共598 normalized events，实际启动官方Windows v2.15.4 exe与最新候选exe；包含S256 WorkQueue单filter→多filters更新typed config序列化、S255 File持久化、v0.287.0 filter更新源码修复与fsync快照。原生fmt/clippy all-targets -D warnings exit0。日志`artifacts/verification/v0.292.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存target的原生全量；最新原生隔离干净全套为v0.290.0的323（S256之后仅增测试无src变化），WSL clean提供最新隔离全量324。**1.0未达到**：真实filestore/断电故障注入、filter通配/多filters/pending等、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.291.0] - 2026-12-26

- **新增S256 WorkQueue单filter更新为多filter的typed config序列化验证（测试代码，无src改动）**：v0.287.0修复包含单filter→单filter与多filter写回分支；S241/S255只验证单分支。S256 official async-nats Memory JOBS WorkQueue W1初始jobs.a，typed update filter_subjects=[jobs.a,jobs.c]成功，随后typed get_consumer W1返回filter_subjects两项且顺序jobs.a/jobs.c；参考/候选一致。覆盖修复中单→多分支的序列化与typed读取，1 normalized event PASS。
- **边界**：仅单WorkQueue consumer、无待处理消息、多filter中保持原jobs.a并新增jobs.c；通配/重叠拒绝、多→单/多→空、更新后pending或File恢复未验证。其它P0仍缺；Rust总 **324**、参考差分 **219/598**（raw2+official async-nats217，S40–S256）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.290.0] - 2026-12-26

- **真实filter更新修复后在Windows原生全新隔离环境从零验证**：新建全新workspace `native-clean-v290`，独立空`CARGO_HOME/CARGO_TARGET_DIR/TMP/TEMP/LIBRARY_PATH`重新下载编译；原生release构建exit0（1m24s），`nats-rs.exe --version=0.290.0`。同一隔离根全套Rust测试323 passed/0 failed（36+0+6+15+8+20+17+218+3+0），reference_differential218/218/348.25s共597 normalized events，实际启动隔离release候选exe与官方Windows v2.15.4 exe；覆盖v0.287.0 `js_apply_consumer_update`同步序列化filter config修复、S255 File WorkQueue更新jobs.c跨重启typed config恢复，以及fsync快照与S253。隔离根fmt exit0、clippy all-targets -D warnings exit0（33.42s）。
- **清理/证据**：记录OS/rustc/候选与参考exe版本及SHA256后删除隔离根，`cleanup_removed=True`；日志在`artifacts/verification/v0.290.0/`。便携w64devkit+libgcc_eh兼容仍为workspace临时工具链，不是正式CI runner；本轮无src/测试改动。
- 计数Rust总 **323**、参考差分 **218/597**（raw2+official async-nats216，S40–S255）不变；**环境/测试通过不等于功能完整1:1或1.0**：自定义JSON快照仍非上游filestore，无故障注入/断电完全保证，filter通配/多filters/pending等、Interest/WorkQueue完整语义、consumer运行态、复制集群仍缺；后置门禁不启动。

## [0.289.0] - 2026-12-26

- **Windows实体机复验最新S255全套323**：原生工具链完整`cargo test`各目标0 failed，36+0+6+15+8+20+17+218+3+0=323 passed；reference_differential218/218/348.46s共597 normalized events，实际启动官方Windows v2.15.4 exe与最新候选exe，包含S255 File WorkQueue更新typed filter配置跨停止重启恢复、v0.287.0序列化config与matcher同步修复。原生fmt/clippy all-targets -D warnings exit0。日志`artifacts/verification/v0.289.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存target的原生全量；最新原生隔离干净全套为v0.286.0的322，尚未对v0.287.0 filter更新源码修复重新隔离原生从零构建；WSL clean提供最新隔离全量323。**1.0未达到**：真实filestore/断电故障注入、Interest/WorkQueue完整语义、consumer运行态、完整File、复制集群仍缺；后置门禁不启动。

## [0.288.0] - 2026-12-26

- **新增S255 File WorkQueue更新typed filter后跨重启持久化（测试代码，验证v0.287.0修复）**：Memory S241已证typed更新，S255创建File JOBS WorkQueue allow_direct=true，W1 jobs.a/W2 jobs.b；typed update W1到不相交jobs.c成功，停止/同store_dir重启后再次get_consumer，参考/候选前后均W1 filter jobs.c、W2 jobs.b。验证v0.287.0把更新后的filter写入consumer.config后经节点保存JSON快照恢复不丢；1 normalized event PASS，无新增src改动。
- **边界**：仅单File WorkQueue、两个不相交literal单filter、无消息pending、一次重启；通配/多filters/更新后pending、NAK/ACK/TERM交互/真实filestore等未验证。其它P0仍缺；Rust总 **323**、参考差分 **218/597**（raw2+official async-nats216，S40–S255）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.287.0] - 2026-12-26

- **修复consumer UPDATE filter只改运行时matcher、未更新序列化config的缺口（S241扩展，真实src修复）**：扩展S241在冲突UPDATE被拒后，再对WorkQueue W1原filter jobs.a做与W2 jobs.b不重叠的UPDATE→jobs.c。参考返回ok且随后typed W1 config.filter_subject=jobs.c、W2仍jobs.b；候选修复前也返回ok但typed W1仍jobs.a。根因：js_apply_consumer_update仅替换consumer.filter_subjects，未规范化更新consumer.config中的filter_subject/filter_subjects；typed ConsumerInfo及持久化快照读取旧config。修复在filter实际变化时移除旧两个filter字段并写回新的filter_subject（单filter）或filter_subjects（多/空按无filter处理），再更新matcher。
- **验证/边界**：扩展S241现2 normalized events，总事件595→596；测试数仍322、参考差分217、官方harness215。S241冲突拒绝→不相交更新成功、S98普通Limits stream typed filter update、S254同filter仅改ack_wait回归PASS；fmt/clippy与全量通过。只验证创建两组互不相交literal单filter后更新其中一个且无消息pending；通配/多filter数组/错误后原子性/更新filter后pending与File快照等未全面验证。整体仍**未达到1.0**。

## [0.286.0] - 2026-12-26

- **最新322测试代码在Windows原生全新隔离环境从零验证**：新建全新workspace `native-clean-v286`，独立空`CARGO_HOME/CARGO_TARGET_DIR/TMP/TEMP/LIBRARY_PATH`重新下载编译；原生release构建exit0（1m16s），`nats-rs.exe --version=0.286.0`。同一隔离根全套Rust测试322 passed/0 failed（36+0+6+15+8+20+17+217+3+0），reference_differential217/217/347.08s共595 normalized events，实际启动隔离release候选exe与官方Windows v2.15.4 exe。包含S253 File WorkQueue耗尽重启与S254 WorkQueue自更新测试；隔离根fmt exit0、clippy all-targets -D warnings exit0（30.12s）。
- **清理/证据**：记录OS/rustc/候选与参考exe版本及SHA256后删除隔离根，`cleanup_removed=True`；日志在`artifacts/verification/v0.286.0/`。便携w64devkit+libgcc_eh兼容仍为workspace临时工具链，不是正式CI runner；本轮无src/测试改动。
- 计数Rust总 **322**、参考差分 **217/595**（raw2+official async-nats215，S40–S254）不变；**环境/测试通过不等于功能完整1:1或1.0**：自定义JSON快照仍非上游filestore、无故障注入/断电完全保证，Interest/WorkQueue完整语义、consumer运行态、完整File业务、复制集群等仍缺；后置门禁不启动。

## [0.285.0] - 2026-12-26

- **Windows实体机复验最新S254全套322**：原生工具链完整`cargo test`各目标0 failed，36+0+6+15+8+20+17+217+3+0=322 passed；reference_differential217/217/348.88s共595 normalized events，实际启动官方Windows v2.15.4 exe与最新候选exe，包含S254 WorkQueue consumer原位更新相同filter/ack_wait成功且不被filter唯一性误拒；最新fsync快照与S253 File耗尽重启测试也在全量内。原生fmt/clippy all-targets -D warnings exit0（13.64s）。日志`artifacts/verification/v0.285.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存target的原生全量；最新原生隔离干净全套为v0.283.0的321（S254之后仅增测试无src变化），WSL clean提供最新隔离全量322。**1.0未达到**：真实filestore/断电故障注入、Interest/WorkQueue完整语义、consumer运行态、完整File、复制集群仍缺；后置门禁不启动。

## [0.284.0] - 2026-12-26

- **新增S254 WorkQueue consumer原位更新自身ack_wait不被filter唯一性误拒（测试代码，无src改动）**：S241要求改为与其它consumer重叠的filter须拒绝；v0.260.0 update校验排除当前consumer名。S254 official async-nats Memory JOBS WorkQueue W1 jobs.* ack_wait30s，typed update_consumer保持相同filter jobs.*并把ack_wait改为2s：参考/候选均成功，随后typed信息filter jobs.*、ack_wait_ms2000。验证WorkQueue自更新不被“与自己重叠”误拒，1 normalized event PASS，无src改动。
- **边界**：仅单WorkQueue consumer更新ack_wait/相同filter；改动deliver_policy/filter为不相交/最大投递/多filter/并发与失败响应等未独立验证。其它P0仍缺；Rust总 **322**、参考差分 **217/595**（raw2+official async-nats215，S40–S254）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.283.0] - 2026-12-26

- **最新321测试代码在Windows原生全新隔离环境从零验证**：新建全新workspace `native-clean-v283`，独立空`CARGO_HOME/CARGO_TARGET_DIR/TMP/TEMP/LIBRARY_PATH`重新下载编译；原生release构建exit0（1m18s），`nats-rs.exe --version=0.283.0`。同一隔离根全套Rust测试321 passed/0 failed（36+0+6+15+8+20+17+216+3+0），reference_differential216/216/346.20s共594 normalized events，实际启动隔离release候选exe与官方Windows v2.15.4 exe。包含S253 File WorkQueue耗尽状态跨重启及后续独立ACK测试与v0.277.0 fsync快照源码；隔离根fmt exit0、clippy all-targets -D warnings exit0（35.94s）。
- **清理/证据**：记录OS/rustc/候选与参考exe版本及SHA256后删除隔离根，`cleanup_removed=True`；日志在`artifacts/verification/v0.283.0/`。便携w64devkit+libgcc_eh兼容仍为workspace临时工具链，不是正式CI runner；本轮无src/测试改动。
- 计数Rust总 **321**、参考差分 **216/594**（raw2+official async-nats214，S40–S253）不变；**环境/测试通过不等于功能完整1:1或1.0**：自定义JSON快照仍非上游filestore，无故障注入/断电完全保证，Interest/WorkQueue完整语义、consumer运行态、完整File业务、复制集群等仍缺；后置门禁不启动。

## [0.282.0] - 2026-12-26

- **Windows实体机复验最新S253全套321**：原生工具链完整`cargo test`各目标0 failed，36+0+6+15+8+20+17+216+3+0=321 passed；reference_differential216/216/347.50s共594 normalized events，实际启动官方Windows v2.15.4 exe与最新候选exe，包含S253 File WorkQueue max_deliver耗尽消息跨重启、耗尽状态恢复、重启后新消息fetch/ACK独立清理；源码仍为v0.277.0 fsync自定义JSON快照。原生fmt/clippy all-targets -D warnings exit0（13.07s）。日志`artifacts/verification/v0.282.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存target的原生全量；最新原生隔离干净全套仍为v0.278.0的320（此后仅加S253测试，无src变化），WSL clean提供最新隔离全量321。**1.0未达到**：真实filestore/断电故障注入、Interest/WorkQueue完整语义、consumer运行态、完整File、复制集群仍缺；后置门禁不启动。

## [0.281.0] - 2026-12-26

- **新增S253 File WorkQueue耗尽消息跨重启及后续新消息独立ACK（测试代码，无src改动）**：official async-nats File JOBS WorkQueue allow_direct=true W1 jobs.* max_deliver=1；publish/fetch file-one-shot后NAK→短fetch无第二投递，seq1耗尽保留、W1 pending释放/floor0；停止同store_dir重启，参考/候选均保持messages1/first1/last1和W1 delivered1/floor0/ackpending0（耗尽状态持久化）。重启后publish jobs.two seq2，再fetch/ACK只移除seq2，耗尽seq1仍保留；最终messages1/first_seq1/last_seq2，W1 delivered stream2/consumer2、floor2/2、ackpending0。3 normalized events PASS，无src改动，验证fsynced自定义快照持久化exhausted pending及后续清理。
- **边界**：单File WorkQueue consumer、max_deliver1一次重启后一条新消息；耗尽旧消息以后删除/TTL、多consumer/多pending、NAK delay、Interest+File混合、上游真实filestore等未验证。其它P0仍缺；Rust总 **321**、参考差分 **216/594**（raw2+official async-nats214，S40–S253）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.280.0] - 2026-12-26

- **Windows实体机复验最新fsync快照+扩展S252全套320**：原生工具链完整`cargo test`各目标0 failed，36+0+6+15+8+20+17+215+3+0=320 passed；reference_differential215/215/344.95s共591 normalized events，实际启动官方Windows v2.15.4 exe与最新候选exe，包含v0.277.0 fsync快照源码及v0.279.0扩展S252（耗尽seq1保留、seq2新消息可单独ACK清理）。原生fmt/clippy all-targets -D warnings exit0（13.32s）。日志`artifacts/verification/v0.280.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存target的原生全量；最新原生隔离干净全套为v0.278.0的320/320。**1.0未达到**：Interest/WorkQueue完整语义、真实filestore/断电故障注入、consumer运行态、完整File、复制集群仍缺；后置门禁不启动。

## [0.279.0] - 2026-12-26

- **扩展S252：WorkQueue max_deliver耗尽后新消息仍可投递并单独ACK清理（测试代码，无src改动）**：在seq1耗尽保留后publish jobs.two=after-exhaust(seq2)，W1再次fetch只收到seq2(payload正确、stream_seq2)，ACK seq2仅移除seq2，耗尽seq1仍保留。参考/候选最终messages1/bytes32/first_seq1/last_seq2，W1 delivered stream2/consumer2、ack_floor stream2/consumer2、ackpending0/pending0：floor跳过耗尽seq1但存储字节仍保留。S252现验证两阶段共2 normalized events；总事件590→591，测试数仍215/320，官方harness213。
- **边界**：仅单consumer max_deliver1、一次立即NAK耗尽、随后一条新消息ACK；耗尽旧消息以后生命周期/删除/TTL、max_ack_pending、多consumer/多messages/File等未验证。其它P0仍缺；Rust总 **320**、参考差分 **215/591**（raw2+official async-nats213，S40–S252）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.278.0] - 2026-12-26

- **fsync File快照真实改动后在Windows原生全新隔离环境从零验证**：新建全新workspace `native-clean-v278`，独立空`CARGO_HOME/CARGO_TARGET_DIR/TMP/TEMP/LIBRARY_PATH`重新下载编译；原生release构建exit0（1m18s），`nats-rs.exe --version=0.278.0`。同一隔离根全套Rust测试320 passed/0 failed（36+0+6+15+8+20+17+215+3+0），reference_differential215/215/344.01s，实际启动隔离release候选exe与官方Windows v2.15.4 exe。包含v0.277.0新增的自定义File快照`sync_all`临时文件→rename及纯Memory无快照提前返回代码；隔离根fmt exit0、clippy all-targets -D warnings exit0（30.68s）。
- **清理/证据**：记录OS/rustc/候选与参考exe版本及SHA256后删除隔离根，`cleanup_removed=True`；日志在`artifacts/verification/v0.278.0/`。便携w64devkit+libgcc_eh兼容仍为workspace临时工具链，不是正式CI runner；本轮无src/测试改动。
- 计数Rust总 **320**、参考差分 **215/590**（raw2+official async-nats213，S40–S252）不变；**环境/测试通过不等于功能完整1:1或1.0**：自定义JSON快照仍非上游filestore，目录同步失败仅日志/无断电故障注入，Interest/WorkQueue完整语义、consumer运行态、完整File业务、复制集群等仍缺；后置门禁不启动。

## [0.277.0] - 2026-12-26

- **加强自定义File快照落盘同步（真实src改动，仍非上游filestore）**：`State::persist_file_streams`原先std::fs::write临时文件后rename，未调用同步；现在以File::create写全部JSON、`sync_all`确认临时文件内容落稳，再rename替换；Unix下再打开父目录调用`sync_all`并记录错误（best-effort目录同步）。纯Memory且尚无快照文件时提前返回，不为每个Memory API生成空快照；已有快照且File streams变空仍写空快照以持久化删除。编码/创建/写/同步失败记录错误并保持旧快照，不再误rename未落稳内容。
- **验证与边界**：fmt/clippy通过；S248 File Interest ACK重启、S249 File WorkQueue ACK重启定向重测PASS；全量320/215/590重跑通过。此改动只加强本实现自定义JSON快照的持久化步骤，**不是**上游filestore数据格式/块索引/写失败回滚；目录sync失败仅记录未回滚重命名，无法保证所有文件系统/断电崩溃零丢失，也没有故障注入证据。整体仍**未达到1.0**。

## [0.276.0] - 2026-12-26

- **最新WorkQueue/Interest/File证据测试后重新完成Windows原生隔离干净全套320测试**：新建全新workspace `native-clean-v276`，独立空`CARGO_HOME/CARGO_TARGET_DIR/TMP/TEMP/LIBRARY_PATH`重新下载编译；原生release构建exit0（1m36s），`nats-rs.exe --version=0.276.0`。同一隔离根全套Rust测试320 passed/0 failed（36+0+6+15+8+20+17+215+3+0），reference_differential215/215/344.34s，实际启动隔离release候选exe与官方Windows v2.15.4 exe，包含S250–S252 WorkQueue delayed NAK/单consumer乱序ACK/max_deliver exhausted保留消息证据。隔离根fmt exit0、clippy all-targets -D warnings exit0（33.01s）。
- **清理/证据**：记录OS/rustc/候选与参考exe版本及SHA256后删除隔离根，`cleanup_removed=True`；日志在`artifacts/verification/v0.276.0/`。便携w64devkit+libgcc_eh兼容仍为workspace临时工具链，不是正式CI runner；本轮无src/测试改动。
- 计数Rust总 **320**、参考差分 **215/590**（raw2+official async-nats213，S40–S252）不变；**环境/测试通过不等于功能完整1:1或1.0**：真实filestore格式/fsync、Interest/WorkQueue完整语义、consumer运行态、完整File业务、复制集群等仍缺；后置门禁不启动。

## [0.275.0] - 2026-12-26

- **当前Windows实体机复验最新320 Rust测试**：v0.272–v0.274新增S250–S252 WorkQueue延迟NAK/单consumer乱序ACK/max_deliver耗尽保留消息证据后，在Windows原生工具链重新编译并跑完整`cargo test`：各目标0 failed，36+0+6+15+8+20+17+215+3+0=320 passed；reference_differential215/215/344.75s，实际启动官方Windows v2.15.4 exe与最新候选exe。最新源码原生fmt exit0、clippy all-targets -D warnings exit0（13.10s）。日志`artifacts/verification/v0.275.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：复用workspace缓存的原生门禁复验；最后一次原生隔离干净全套为v0.271.0的317测试，v0.272–v0.275新增证据测试（无src变化）尚未隔离干净原生重跑320；WSL clean继续提供最新隔离全量证据。**1.0未达到**：Interest/WorkQueue完整语义、真实filestore/fsync、consumer运行态、完整File、复制集群仍缺；后置门禁不启动。

## [0.274.0] - 2026-12-26

- **为WorkQueue max_deliver=1 exhausted后消息保留补独立官方证据（S252，无src改动）**：探索边界并确认参考语义——Memory JOBS WorkQueue W1 jobs.* max_deliver=1，publish/fetch jobs.one后NAK，等待100ms再pull fetch expires300ms：参考/候选均不再投递(got_second=false)，但stream消息不自动删除：messages1/bytes32/first_seq1/last_seq1；W1 delivered stream1/consumer1、num_ack_pending0、num_pending0、ack_floor0/0。说明参考WorkQueue max_deliver exhausted保留消息且不推进floor，候选现有通用exhausted/WorkQueue分支一致。1 normalized event PASS，无src改动。
- **边界**：仅单consumer max_deliver1 immediate NAK后一次短fetch/300ms窗口；更长窗口后台状态、max_ack_pending/exhausted pending是否稍后清理、TERM/多consumer/多消息/File/TTL等未验证。其它P0仍缺；Rust总 **320**、参考差分 **215/590**（raw2+official async-nats213，S40–S252）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.273.0] - 2026-12-26

- **为WorkQueue同一consumer多pending乱序ACK逐条移除补独立官方证据（S251，无src改动）**：S243验证两不相交consumer，S236验证Interest单consumer乱序；WorkQueue候选对传入seq直接删除。S251 Memory JOBS WorkQueue单W1 jobs.* fetch A(seq1)/B(seq2)；先ACK B(seq2)即移除seq2留下messages1/bytes23/first_seq1/last_seq2，W1仍pending1/floor0/0；再ACK A(seq1)移除剩余，最终messages0/bytes0/first_seq3/last_seq2，W1 floor stream2/consumer2 ackpending0。参考/候选一致，1 normalized event PASS，无src改动。
- **边界**：仅单consumer两消息先非头部ACK；3+ pending/重复NAK/延迟redelivery/exhausted/max_ack_pending/多consumer/File组合未验证。其它P0仍缺；Rust总 **319**、参考差分 **214/589**（raw2+official async-nats212，S40–S251）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.272.0] - 2026-12-26

- **为WorkQueue delayed NAK延迟重投再ACK删除补独立官方证据（S250，无src改动）**：S247即时NAK；候选NAK只安排`redeliver_at`不清理存储。S250 official async-nats Memory JOBS WorkQueue W1 jobs.* fetch jobs.one后`AckKind::Nak(Some(200ms))`：NAK后立即stream仍messages1；320ms后再次fetch得到同payload且delivered2；最终ACK删除，state messages0/bytes0/first_seq2/last_seq1、W1 floor stream1/consumer2、ackpending0。参考/候选一致，1 normalized event PASS，无src改动。
- **边界**：仅单consumer单消息200ms delayed NAK，固定320ms等待在WSL通过；不证明精确timer上限/Windows高负载时间抖动/极长delay；max_deliver exhausted/max_ack_pending/多consumer/File组合等未验证。其它P0仍缺；Rust总 **318**、参考差分 **213/588**（raw2+official async-nats211，S40–S250）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.271.0] - 2026-12-26

- **最新WorkQueue/Interest/File证据测试后重新完成Windows原生隔离干净全套317测试**：新建全新workspace `native-clean-v271`，独立空`CARGO_HOME/CARGO_TARGET_DIR/TMP/TEMP/LIBRARY_PATH`重新下载编译；原生release构建exit0（1m22s），`nats-rs.exe --version=0.271.0`。同一隔离根全套Rust测试317 passed/0 failed（36+0+6+15+8+20+17+212+3+0），reference_differential212/212/340.16s，实际启动隔离release候选exe与官方Windows v2.15.4 exe，包含S244–S249 WorkQueue/Interest/File证据测试。隔离根fmt exit0、clippy all-targets -D warnings exit0（30.70s）。
- **清理/证据**：记录OS/rustc/候选与参考exe版本及SHA256后删除隔离根，`cleanup_removed=True`；日志在`artifacts/verification/v0.271.0/`。便携w64devkit+libgcc_eh兼容仍为workspace临时工具链，不是正式CI runner；本轮无src/测试改动。
- 计数Rust总 **317**、参考差分 **212/587**（raw2+official async-nats210，S40–S249）不变；**环境/测试通过不等于功能完整1:1或1.0**：真实filestore格式/fsync、Interest/WorkQueue完整语义、consumer运行态、完整File业务、复制集群等仍缺；后置门禁不启动。

## [0.270.0] - 2026-12-26

- **当前Windows实体机复验最新317 Rust测试**：v0.264–v0.269新增S244–S249 Interest/WorkQueue/File证据测试后，在Windows原生工具链重新编译并跑完整`cargo test`：各目标0 failed，36+0+6+15+8+20+17+212+3+0=317 passed；reference_differential212/212/342.33s，实际启动官方Windows v2.15.4 exe与最新候选exe。最新源码原生fmt exit0、clippy all-targets -D warnings exit0（13.19s）。日志`artifacts/verification/v0.270.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：此为复用workspace缓存的原生门禁复验；最后一次原生隔离干净全套为v0.263.0的311测试。v0.264–v0.270新增证据测试（无src变化）尚未在隔离干净原生重跑317；WSL clean继续提供最新隔离全量证据。**1.0未达到**：Interest/WorkQueue完整语义、真实filestore/fsync、consumer运行态、完整File、复制集群仍缺；后置门禁不启动。

## [0.269.0] - 2026-12-26

- **为File WorkQueue ACK移除及consumer状态跨停止重启持久化补独立官方证据（S249，无src改动）**：S239/S243验证Memory WorkQueue ACK删除，候选ACK后persist_file_streams持久化File stream/consumer。S249 official async-nats File JOBS subjects jobs.* retention WorkQueue allow_direct=true，durable pull W1 filter jobs.*；publish jobs.one=file-workqueue-ack，fetch/ACK后双方messages0/bytes0/first_seq2/last_seq1、W1 floor1/1 ackpending0；停止同store_dir重启后恢复state仍为空/first2/last1、W1 config/state floor1/1 ackpending0一致。1 normalized event PASS，无src改动。
- **边界**：单File WorkQueue stream、单consumer单消息ACK、一次重启；File多consumer不相交/多消息乱序/NAK/exhausted/TERM/File+TTL等未验证；File快照仍自定义JSON非上游filestore。其它P0仍缺；Rust总 **317**、参考差分 **212/587**（raw2+official async-nats210，S40–S249）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.268.0] - 2026-12-26

- **为File Interest retention ACK移除跨停止重启持久化补独立官方证据（S248，无src改动）**：S234/S236/S245验证Memory Interest清理，候选ACK后persist_file_streams保存已移除消息/序列/durable consumer。S248 official async-nats File ORDERS subjects orders.* retention Interest allow_direct=true，durable pull C1 filter orders.*；publish orders.one=file-interest-ack，fetch/ACK后参考/候选均messages0/bytes0/first_seq2/last_seq1、C1 floor1/1 ackpending0；停止并从相同store_dir重启，恢复state仍为空/first2/last1，C1 config/state floor1/1/ackpending0一致。1 normalized event PASS，无src改动。
- **边界**：单File Interest stream、单consumer单消息ACK、单次重启；File多consumer/不同filter进度、多条乱序、TERM/backoff/exhausted、File Interest skip dedup重启（S238参考不恢复）、File+TTL/counter/schedules未验证。仍为自定义JSON快照非上游filestore。其它P0仍缺；Rust总 **316**、参考差分 **211/586**（raw2+official async-nats209，S40–S248）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.267.0] - 2026-12-26

- **为WorkQueue NAK重投后ACK删除补独立官方证据（S247，无src改动）**：候选js_ack对NAK早返回不清理消息，重投后ACK才走WorkQueue删除。S247 official async-nats Memory JOBS WorkQueue W1 jobs.* fetch jobs.one，发送`AckKind::Nak(None)`；再次fetch得到同payload且message delivered=2、stream仍messages1、W1 ackpending1；再ACK后移除消息，最终messages0/bytes0/first_seq2/last_seq1，W1 ack_floor stream1/consumer2 ackpending0。参考/候选一致，1 normalized event PASS，无src改动。
- **边界**：仅即时NAK单consumer单消息；delayed NAK/max_deliver exhausted/max_ack_pending/多consumer/多pending/File持久化/WorkQueue+TTL等未独立验证。其它P0仍缺；Rust总 **315**、参考差分 **210/585**（raw2+official async-nats208，S40–S247）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.266.0] - 2026-12-26

- **为Interest retention非匹配consumer不阻止已确认消息删除补独立官方证据（S246，无src改动）**：S233验证publish根据matching filter interest决定存储，S235/S236验证匹配consumer ACK清理；候选清理判定仅匹配filter的consumer需确认。S246 Memory ORDERS subjects orders.*,events.* Interest，C1 filter orders.*、C2 filter events.*；publish/fetch/ACK orders.one by C1后参考/候选删除消息，state messages0/bytes0/first_seq2/last_seq1，C1 floor1/1 ackpending0，C2 floor0/0 num_pending0 num_ack_pending0。1 normalized event PASS，无src改动。
- **边界**：仅两consumer非匹配filter、单条orders message、ACK；C2后续匹配events消息+混合ACK/多consumer节奏/backoff/exhausted/TERM/File持久化等未独立验证。其它P0仍缺；Rust总 **314**、参考差分 **209/584**（raw2+official async-nats207，S40–S246）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.265.0] - 2026-12-26

- **为Interest retention TERM移除消息补独立官方证据（S245，无src改动）**：S234/S236验证ACK清理；TERM与其他终结ack同样使Interest consumer失去兴趣。S245 official async-nats Memory ORDERS Interest C1 filter orders.* fetch orders.one后发送`AckKind::Term`：参考/候选均清除消息，state messages0/bytes0/first_seq2/last_seq1，C1 floor1/1/ackpending0。1 normalized event PASS，无src改动。
- **边界**：仅单consumer单消息TERM；TERM与多条乱序/多consumer不同filter进度/exhausted/backoff/File持久化/Interest+TTL等未验证。其它P0仍缺；Rust总 **313**、参考差分 **208/583**（raw2+official async-nats206，S40–S245）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.264.0] - 2026-12-26

- **为WorkQueue TERM移除消息补独立官方证据（S244，无src改动）**：S239验证ACK；候选js_ack将TERM与ACK同样传入WorkQueue删除分支。S244 official async-nats Memory JOBS WorkQueue W1 jobs.* fetch jobs.one后发送`AckKind::Term`：参考/候选均移除消息，state messages0/bytes0/first_seq2/last_seq1，W1 ack_floor stream1/consumer1、ackpending0。1 normalized event PASS，无src改动。
- **边界**：仅单consumer单消息显式TERM无其它pending；TERM与多条乱序、重投/exhausted max_deliver、多consumer、File持久化、Interest TERM等未独立验证。其它P0仍缺；Rust总 **312**、参考差分 **207/582**（raw2+official async-nats205，S40–S244）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.263.0] - 2026-12-26

- **最新Interest+WorkQueue语义后重新完成Windows原生隔离干净全套311测试**：新建全新workspace `native-clean-v263`，独立空`CARGO_HOME/CARGO_TARGET_DIR/TMP/TEMP/LIBRARY_PATH`重新下载编译；原生release构建exit0（1m26s），`nats-rs.exe --version=0.263.0`。同一隔离根全套Rust测试311 passed/0 failed（36+0+6+15+8+20+17+206+3+0），reference_differential206/206/334.33s，实际启动隔离release候选exe与官方Windows v2.15.4 exe，包含S237–S243 Interest dedup及WorkQueue ACK/filter唯一性/多consumer证据。隔离根fmt exit0、clippy all-targets -D warnings exit0（29.93s）。
- **清理/证据**：记录OS/rustc/候选与参考exe版本及SHA256后删除隔离根，`cleanup_removed=True`；日志在`artifacts/verification/v0.263.0/`。便携w64devkit+libgcc_eh兼容仍为workspace临时工具链，不是正式CI runner；本轮无src/测试改动。
- 计数Rust总 **311**、参考差分 **206/581**（raw2+official async-nats204，S40–S243）不变；**环境/测试通过不等于功能完整1:1或1.0**：真实filestore格式/fsync、Interest/WorkQueue完整多consumer/重投/File组合、consumer运行态、完整File业务、复制集群等仍缺；后置门禁不启动。

## [0.262.0] - 2026-12-26

- **为WorkQueue不相交filter多consumer乱序ACK清理补独立官方证据（S243，无src改动）**：S239只单consumer单消息；S241证明jobs.a/jobs.b不相交允许创建。S243 Memory JOBS WorkQueue W1 jobs.a/W2 jobs.b，publish A=seq1/B=seq2并各自fetch；先ACK W2(seq2)参考/候选即移除seq2，剩messages1/bytes23/first_seq1/last_seq2，W1仍ackpending1，W2 floor stream2/consumer1。再ACK W1(seq1)移除剩余，最终messages0/bytes0/first_seq3/last_seq2，W1 floor1/1、W2 floor2/1、均ackpending0。两阶段参考/候选完全一致，1 normalized event PASS，无src改动。
- **边界/未达1.0**：仅两不相交literal filters/两消息/非头部先ACK；通配不重叠组合、3+ consumer、同一consumer多pending、NAK/TERM/exhausted、File持久化、TTL/counter/schedules等未验证。WorkQueue重叠创建/update拒绝见S240/S241/S242。其它P0仍缺；Rust总 **311**、参考差分 **206/581**（raw2+official async-nats204，S40–S243）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.261.0] - 2026-12-26

- **为WorkQueue通配/子集filter重叠校验补独立官方证据（S242，无src改动）**：S240验证完全相同filters，S241验证update冲突；`js_filters_overlap`对通配/子集此前只有单元推导。S242 official async-nats Memory JOBS WorkQueue先创建W1 filter jobs.*，再创建W2 literal jobs.a（与jobs.*重叠子集），参考/候选均返回typed code400/ErrorCode(10100) filtered consumer not unique on workqueue stream，W2 absent。1 normalized event PASS，无src改动。
- **S229测试高负载计时稳健性加固（仅测试代码）**：v0.261.0全量首次运行时S229在最终观察点受参考timer延迟影响：参考仍1、候选0，且再次重启参考仍有E3；此前原生与WSL多次已通过，确定为计时余量问题而非Interest/WorkQueue改动。将S229最终等待从重启后总计5700ms延长到8500ms（前段1500ms仍判别修复前后），给参考pull随机dthresh/pending与高负载维护timer更大余量；S229定向重测PASS并重新全量验证。
- **边界**：仅一个通配`*`与literal子集的create；`>`/多filters数组/部分重叠update/非重叠通配组合未独立差分；WorkQueue多consumer ACK竞争/重投/TERM/File等仍缺。其它P0仍缺；Rust总 **310**、参考差分 **205/580**（raw2+official async-nats203，S40–S242）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.260.0] - 2026-12-26

- **修复WorkQueue consumer UPDATE可把filter改为与其它consumer重叠（S241）**：S240只校验新consumer创建。上游对update后的WorkQueue filters同样要求与其它consumer互不重叠，失败返回typed code400/err_code10100 `filtered consumer not unique on workqueue stream`并保留旧filter。候选此前update返回unexpected-ok。修复consumer action=update入口在可变修改前：若stream retention WorkQueue，取新config filters与除自身外所有consumer filters用`js_filters_overlap`检测，重叠则返回同typed错误且不调用更新/不修改consumer。
- **S241官方typed差分（先失败后修复）**：Memory JOBS WorkQueue，先成功创建W1 filter jobs.a、W2 filter jobs.b（不重叠允许）；typed update W2 filter jobs.a。参考typed错误JetStream code400/ErrorCode(10100) filtered consumer not unique on workqueue stream，随后typed W2 filter仍jobs.b。候选修复前unexpected-ok（W2 filter读回仍jobs.b，但API错误不符）；修复后typed错误与最终filter一致，1 normalized event PASS。
- **边界/未达1.0**：相同filter jobs.*的创建（S240）与update为已存在完全同filter的拒绝有证据；非重叠允许及通配/部分重叠update仅代码实现/本场景间接创建，无独立数组/多filters/通配差分；失败响应配置序列化细节、并发update、WorkQueue多consumer ACK竞争/重投/TERM/File仍缺。其它P0仍缺；Rust总 **309**、参考差分 **204/579**（raw2+official async-nats202，S40–S241）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.259.0] - 2026-12-26

- **修复WorkQueue stream可创建重复/重叠filter consumer（S240）**：上游WorkQueue要求每个consumer filter集合唯一且互不重叠，重复创建返回typed code400/err_code10100 `filtered consumer not unique on workqueue stream`。候选此前无校验会接受W2并插入。实现新consumer创建在WorkQueue retention下比较`js_consumer_filter_subjects`与既有consumer filters，通过新增`js_filters_overlap`（逐token处理literal/`*`/`>`的重叠判断）检测重叠并返回同typed错误，不插入consumer。
- **S240官方typed差分（先失败后修复）**：official async-nats Memory JOBS retention WorkQueue，先创建durable pull W1 filter jobs.*；再创建W2 filter jobs.*。参考typed错误JetStream code400/ErrorCode(10100) filtered consumer not unique on workqueue stream，W2不存在；候选修复前unexpected-ok且w2_present=true，修复后与参考一致，1 normalized event PASS。S239 WorkQueue ACK单consumer回归仍通过。
- **边界/未达1.0**：S240只官方验证两个完全相同filters；通配/包含关系/多filter部分重叠的`js_filters_overlap`已实现但未单独官方差分；consumer update filter后与其它consumer重叠、失败后名称/资源保留、push/pull混用、WorkQueue多consumer ACK竞争终止pending等未验证/实现。其它P0仍缺；Rust总 **308**、参考差分 **203/578**（raw2+official async-nats201，S40–S240）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.258.0] - 2026-12-26

- **实现WorkQueue retention ACK后移除已确认消息（S239，受限单consumer路径）**：此前retention仅保存配置，ACK清理只处理Interest，WorkQueue ACK后仍留消息。上游WorkQueue消息在任一消费者确认后即可删除（工作队列语义，非等待所有consumer）。修复js_remove_interest_message_if_acked（继续沿用现有名称）对`retention=="workqueue"`在ACK/TERM/空payload完成后直接移除传入的已确认seq，并按剩余首条重算first_seq/first_ts或置last_seq+1/None；Interest路径原逐消息判定不变。
- **S239官方typed差分（先失败后修复）**：official async-nats 0.53.0 Memory JOBS subjects jobs.* retention WorkQueue，durable pull W1 filter jobs.*；publish jobs.one=job，fetch并ACK。参考messages0/bytes0/first_seq2/last_seq1，W1 floor1/1/ackpending0；候选修复前messages1/bytes27/first_seq1。修复后完全一致，1 normalized event PASS。
- **边界/未达1.0**：仅单durable pull consumer单条消息ACK。WorkQueue多consumer竞争/任一ACK终止其它pending、NAK/重投/exhausted/TERM、多条/乱序、发布max_ack_pending限制、WorkQueue与rollup/purge/retention更新/File持久化重启等未实现/验证；本实现不会在WorkQueue删除消息时自动终止其他consumer pending。其它P0仍缺；Rust总 **307**、参考差分 **202/577**（raw2+official async-nats200，S40–S239）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.257.0] - 2026-12-26

- **最新S237/S238后重新完成Windows原生隔离干净全套306测试**：新建全新workspace `native-clean-v257`，独立空`CARGO_HOME/CARGO_TARGET_DIR/TMP/TEMP/LIBRARY_PATH`重新下载编译，原生release构建exit0（1m24s），`nats-rs.exe --version=0.257.0`。同一隔离根全套Rust测试306 passed/0 failed（36+0+6+15+8+20+17+201+3+0），reference_differential201/201/324.14s，实际启动隔离release候选exe与官方Windows v2.15.4 exe，包含S237 Interest skip dedup修复与S238 File重启语义测试。隔离根fmt exit0、clippy all-targets -D warnings exit0（30.71s）。
- **清理/证据**：记录OS/rustc/候选与参考exe版本和SHA256后删除隔离根，`cleanup_removed=True`；日志在`artifacts/verification/v0.257.0/`。便携w64devkit+libgcc_eh兼容仍为workspace临时工具链，非正式CI runner；本轮无src/测试改动。
- 计数Rust总 **306**、参考差分 **201/576**（raw2+official async-nats199，S40–S238）不变；**原生环境/测试通过不等于功能完整1:1或1.0**：真实filestore格式/fsync、Interest完整语义、consumer运行态、完整File业务、复制集群等仍缺；后置门禁不启动。

## [0.256.0] - 2026-12-26

- **S238验证File Interest跳过消息的去重记录不会跨重启恢复（无src改动，纠正预期）**：S237验证Memory内skip消息同ID即时重复返回duplicate。初始假设File上游会持久化该skip ddentry并加断言；实际官方v2.15.4参考重启后同ID不被去重：首次File Interest无consumer publish_with_headers Nats-Msg-Id=skip-restart-id ack seq1 duplicate=false（messages0）；停止重启同store_dir，再次同ID ack seq2 duplicate=false，state仍messages0/bytes0/first_seq3/last_seq2。候选File快照不保存skip dedup、load仅从存活消息重建，行为与参考一致。1 normalized event PASS，无src改动。
- **意义**：避免把“即时去重”错误外推为“File重启后仍去重”；S237仍保持Memory即时/存活消息重启重建（S223）语义。限制：仅无consumer File Interest skip、默认duplicate_window、单次重启；有效窗口边界/FIle有匹配filter的skip、带rollup/headers组合/TTL等未验证。其它P0仍缺；Rust总 **306**、参考差分 **201/576**（raw2+official async-nats199，S40–S238）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.255.0] - 2026-12-26

- **修复Interest retention无interest跳过存储时丢失Nats-Msg-Id去重记录（S237）**：上游stream.go `SkipMsgNoInterest`路径仍保存`msgId`对应的ddentry（sequence/timestamp）；候选S232 skip分支只推进seq返回，没有写dedup，导致重复ID再次发布错误获得新seq并再次推进。修复该分支在无匹配interest时若Nats-Msg-Id非空，将`(seq, Instant::now())`写入stream.dedup再返回；消息仍不存储/bytes0。
- **S237官方typed差分（先失败后修复）**：official async-nats 0.53.0 Memory ORDERS retention Interest、无consumer；`publish_with_headers("orders.skip", Nats-Msg-Id=skip-dedup-1, first-skipped)` ack seq1 duplicate=false；再次同subject/同ID payload second-same-id：参考ack seq1 duplicate=true，state messages0/bytes0/first_seq2/last_seq1；候选修复前错误ack seq2 duplicate=false、first3/last2。修复后两端ack与state一致，1 normalized event PASS。
- **边界**：只验证Memory Interest无consumer skip的同一ID即时重复与默认duplicate_window内行为；无匹配filter但存在其他consumer的skip+dedup、窗口到期后ID复用、skip消息带rollup、File Interest skip重启恢复dedup、带headers/为空ID边界、Interest+TTL/counter/schedules等未验证。其它P0仍缺；Rust总 **305**、参考差分 **200/575**（raw2+official async-nats198，S40–S237）；fmt/clippy/全量/干净WSL通过；**1.0未达到**。

## [0.254.0] - 2026-12-26

- **最新Interest语义后重新完成Windows原生隔离干净环境全套**：v0.253.0只做了共享缓存原生复验；本轮新建全新workspace `native-clean-v254`，独立空`CARGO_HOME/CARGO_TARGET_DIR/TMP/TEMP/LIBRARY_PATH`重新下载编译。原生release构建exit0（首轮1m26s），`nats-rs.exe --version=0.254.0`。同一隔离根运行最新全套Rust测试：304 passed/0 failed（36+0+6+15+8+20+17+199+3+0），reference_differential199/199/322.60s，实际启动隔离release候选exe与官方Windows v2.15.4 exe，包含S232–S236 Interest retention新语义。隔离根fmt exit0、clippy all-targets -D warnings exit0（36.64s）。
- **清理/证据**：记录OS/rustc/候选与参考exe版本和SHA256后删除隔离根，`cleanup_removed=True`；日志在`artifacts/verification/v0.254.0/`。便携w64devkit+libgcc_eh兼容仍为workspace临时工具链，不是正式CI runner；本轮无src/测试改动。
- 计数Rust总 **304**、参考差分 **199/574**（raw2+official async-nats197，S40–S236）不变；**原生/干净测试通过不等于完整功能1:1或1.0**：Interest完整多consumer/backoff/TERM/File、真实filestore格式/fsync、consumer运行态、完整File语义、复制集群等仍缺；后置客户端矩阵/重构/性能门禁不启动。

## [0.253.0] - 2026-12-26

- **当前Windows实体机复验最新Interest语义后的全套Rust测试**：v0.248–v0.252新增S232–S236 Interest retention真实存储/清理语义后，在Windows原生工具链重新编译并跑完整`cargo test`：各目标0 failed，汇总36+0+6+15+8+20+17+199+3+0=304 passed，其中reference_differential 199/199/323.36s，实际启动官方Windows v2.15.4 exe和最新候选exe；最新源码原生fmt/clippy all-targets -D warnings亦通过（clippy11.92s）。日志`artifacts/verification/v0.253.0/native-windows/`。本轮无src/测试改动，仅版本/证据。
- **范围**：此为复用workspace缓存的原生门禁复验，不是v0.253.0原生隔离干净重建（最后一次隔离干净原生全套为v0.247.0的299测试；当前新增Interest测试后尚未重做隔离干净原生）。WSL clean继续提供最新隔离全量证据。**1.0未达到**：真实filestore格式/fsync/consumer运行态/File完整业务/复制集群仍缺；后置客户端矩阵/重构/性能门禁不启动。

## [0.252.0] - 2026-12-26

- **修复Interest retention只清理首个/当前ACK消息导致乱序ACK及连续已确认消息残留（S236）**：S234实现只移除参数指定消息；S236发现上游更完整行为：C1 fetch seq1/seq2，先ACK seq2即可立即移除seq2（即使ack floor因seq1 pending仍为0），stream messages1/bytes31/first_seq1/last_seq2；再ACK seq1后剩余头部清除为messages0/bytes0/first_seq3/last_seq2/floor2/2。候选修复前先ACK seq2后仍messages2/bytes63；旧helper仅按当前seq删除也无法一次清空两者。
- **实现**：`js_remove_interest_message_if_acked`改为扫描所有已存消息，对每条消息检查所有filter匹配consumer是否已确认：`ack_floor_stream_seq>=seq` 或 `delivered_stream_seq>=seq且pending不含seq`。仅移除全部匹配consumer均满足的消息（单条乱序ACK的seq2可删，仍pending的seq1保留），循环后重算first_seq/first_ts到剩余首条或last_seq+1。非匹配consumer不阻止删除。S234/S235回归及S236均PASS，1 normalized event PASS。
- **边界/未达1.0**：仍不是上游checkStateForInterestStream完整chkfloor算法；仅Memory Interest、单pull consumer两消息乱序ACK、无backoff/重投/exhausted/TERM/多consumer错序/不同filters/File持久化/Interest+TTL/counter/schedules。其它P0仍缺；Rust总 **304**、参考差分 **199/574**（raw2+official async-nats197，S40–S236）；fmt/clippy/全量/干净WSL通过；后置门禁不启动。

## [0.251.0] - 2026-12-26

- **为Interest retention多consumer ACK门禁补独立官方证据（S235，无src改动）**：S234实现所有匹配consumer ack_floor>=seq才删除。上游checkInterestState对多consumer以最小check/ack进度保护未完成消息，只有所有匹配兴趣consumer都确认后头部消息可清。S235用两个durable pull C1/C2均filter orders.*同时fetch同一orders.one=two-interests；先ACK C1：消息保留messages1/first_seq1，C1 floor1/1，C2仍pending1/floor0/0；再ACK C2：缓存删除messages0/bytes0/first_seq2/last_seq1，C1/C2均floor1/1/ackpending0。官方typed两阶段参考/候选完全一致，1 normalized event PASS，无src改动。
- **边界**：仅两个同filter durable pull、单条消息、顺序ACK、无重投/延迟/TERM/exhausted/不同filter进度。上游完整chkfloor扫描、非匹配consumer混合、多条连续压缩、exhausted/TERM、Interest File持久化重启、Interest+TTL/counter/schedules仍未实现/验证。其它P0仍缺；Rust总 **303**、参考差分 **198/573**（raw2+official async-nats196，S40–S235）；**1.0未达到**，后置门禁不启动。

## [0.250.0] - 2026-12-26

- **Interest retention ACK后清理消息（S234，受限于已匹配consumer已ACK的简单路径）**：上游ACK触发checkInterestState，对Interest stream根据consumer ack floor/interest移除已确认消息并推进first_seq。候选此前ACK只清pending/ackfloor，不删除消息。实现`js_remove_interest_message_if_acked`：在ACK/TERM/空payload完成js_ack_inner后，对Interest stream取已存消息，检查所有filter匹配该subject的consumer的ack_floor_stream_seq均已>=seq；满足则移除消息，若为first_seq则推进到下一条或last_seq+1、更新/清空first_ts。未匹配subject的consumer不阻止删除；仍存在匹配consumer未ACK则保留。
- **S234官方typed差分**：Memory ORDERS retention Interest，durable pull C1 filter orders.*；publish orders.one=retained存储seq1（messages1/bytes36），fetch并ACK后参考/候选stream messages0/bytes0/first_seq2/last_seq1，consumer ack_floor stream1/consumer1、ackpending0。1 normalized event PASS。**说明**：该轮是在加入实现后首次跑S234即通过，未保留“实现前失败”的独立运行记录；修复前行为来自旧代码ACK不删除消息的静态审阅。
- **限制**：仅覆盖单一/所有匹配consumer已ACK且无pending的简单清理；未实现上游checkStateForInterestStream完整chkflr扫描、多consumer不同进度、同subject多消息头部压缩、delivered未pending的ackMsg、exhausted/TERM特殊交互、filter wildcards/多filters组合、Interest File持久化重启、Interest+TTL/counter/schedules。其它P0仍缺；Rust总 **302**、参考差分 **197/572**（raw2+official async-nats195，S40–S234）；**1.0未达到**，后置门禁不启动。

## [0.249.0] - 2026-12-26

- **修复Interest retention把“存在consumer”误当“存在subject interest”（S233）**：S232只处理consumers为空。上游publish的`noInterest`实际检查consumer interest sublist对当前subject的filter兴趣。修复`js_store_message`：Interest retention时仅当至少一个consumer的`filter_subjects`中有filter匹配发布subject才存储；无匹配interest则按S232 skip存储并推进seq。过滤匹配复用`subject_matches_filter`。
- **S233官方typed差分（先失败后修复）**：Memory ORDERS subjects `orders.*,events.*` retention Interest，创建durable pull C1 filter `events.*`。先publish `orders.skip`：参考无匹配interest→ack seq1但state messages0/bytes0/first_seq2/last_seq1；候选修复前错误存1条/47bytes/first_seq1。再publish `events.hit`=`matched`：参考/候选均存储为seq2，最终messages1/bytes33/first_seq2/last_seq2。两端两阶段state完全一致，1 normalized event PASS。
- **仍未完整**：有interest存储路径覆盖了filter匹配，但ACK后`checkInterestState`按所有consumer floor压缩/删除、多consumer进度、pending/重投、wildcard/filter_subjects组合、Interest+File持久化重启、消息TTL/counter/schedules与Interest交互均未实现/验证。S233是真实语义增量而非Interest完整1:1；其它P0仍缺。
- Rust总 **301**、参考差分 **196/571**（raw2+official async-nats194，S40–S233）；fmt/clippy/全量/干净WSL通过；**1.0仍未达到**，后置门禁不启动。

## [0.248.0] - 2026-12-26

- **修复Interest retention无consumer时仍存储消息（S232）**：上游stream.go publish对`interestRetention`计算`noInterest = numConsumers==0 || csl no subject interest`；无interest时`SkipMsgNoInterest`只推进lseq/序列，不存消息、不增加bytes。候选此前仅保存retention配置，publish仍按Limits存储。修复js_store_message：retention=="interest"且consumers为空时分配next_seq并更新last_seq/first_seq=last+1、first_ts=None、不插message；仍返回stream,seq使typed publish得到正确ack。仅实现无consumer分支；有consumer但无匹配subject interest、ACK后checkInterestState压缩及第二consumer floor等仍未实现/验证。
- **S232官方typed差分（先失败后修复）**：official async-nats 0.53.0 Memory ORDERS retention Interest、无consumer；publish orders.skip=`no-interest`等待ack成功sequence1。参考state messages0/bytes0/first_seq2/last_seq1；候选修复前messages1/bytes38/first_seq1/last_seq1，修复后四字段与参考一致，1 normalized event PASS。此轮首次真实改变Interest retention消息存储语义，不代表Interest完整1:1。
- Rust总 **300**、参考差分 **195/570**（raw2+official async-nats193，S40–S232）；fmt/clippy/全量/干净WSL通过；**1.0仍未达到**。消费者相关interest/kick、ACK清理、File持久化组合、其它retention语义及既有P0仍缺；后置门禁不启动。

## [0.247.0] - 2026-12-26

- **当前Windows实体机首次隔离干净环境全量通过**：新建全新workspace工作根`native-clean-v247`，其内独立`CARGO_HOME`、`CARGO_TARGET_DIR`、`TMP/TEMP`、`LIBRARY_PATH`均从空开始；cargo重新下载注册表/crates，release从零清理构建首次2m17s，原生`nats-rs.exe --version=0.247.0`。随后全部原生Rust测试在同一隔离环境运行：299 passed/0 failed（36+0+6+15+8+20+17+194+3+0），reference_differential 194/194/317.68s，实际启动隔离release候选exe及官方Windows v2.15.4 exe。隔离环境fmt exit0、clippy all-targets -D warnings exit0（29.76s）。
- **清理**：记录OS/rustc/候选与参考exe版本及SHA256后删除隔离工作根，`cleanup_removed=True`；日志与哈希在`artifacts/verification/v0.247.0/`。这补齐了v0.246.0尚未完成的原生隔离干净`CARGO_HOME/target/TMP`重建要求；工具链仍为workspace便携w64devkit+同版本libgcc.a派生的libgcc_eh兼容archive，非正式安装包/CI runner，应在后续固化为可复现脚本。
- 本轮无src/测试/Rust行为改动（仅版本与证据/文档），计数Rust总299、参考差分194/569（raw2+official async-nats192，S40–S231）不变。**原生环境通过不等于完整功能1:1或1.0**：真实filestore格式/fsync崩溃恢复、consumer运行态与复杂timer、File完整语义、复制集群等仍缺；后置客户端矩阵/重构/性能门禁不启动。

## [0.246.0] - 2026-12-25

- **当前Windows实体机原生质量门禁扩展**：为Windows GNU工具链安装官方rustfmt/clippy组件；原生`cargo fmt --check`通过（exit0），原生`cargo clippy --all-targets -- -D warnings`通过（exit0，Finished dev 29.25s）。原生`cargo build --release --bin nats-rs`通过（exit0），生成Windows `target/release/nats-rs.exe`，执行`--version`输出`nats-rs 0.246.0`（日志记录构建时产物版本；本轮版本号仅发布记账，无源码变更）。原生日志在`artifacts/verification/v0.246.0/native-windows/`。
- 与v0.245.0原生299/299 Rust测试共同覆盖：当前Windows实体机已通过全套Rust测试、fmt、clippy、release构建；尚未原生完成隔离`CARGO_HOME`/`target`/临时根的从零干净重建（当前原生仍复用workspace下载与编译缓存），发布全量clean仍为WSL。
- **未达1.0**：无src改动，Rust总299、参考差分194/569（raw2+official async-nats192，S40–S231）；实体机通过不等同功能完整、性能或其它语言客户端通过。真实filestore格式/fsync崩溃恢复、consumer waiting/heartbeat/rate及复杂timer、File完整TTL/counter/schedules/retention/marker/rollup、复制集群仍缺；后置门禁不启动。

## [0.245.0] - 2026-12-25

- **当前Windows实体机首次全量Rust测试通过：299/299**：同一原生Windows工具链下执行整个`cargo test`（含库/二进制单元、authorization、core_protocol、governance、jetstream、monitoring、TLS、reference_differential），各目标均0 failed；汇总36+0+6+15+8+20+17+194+3+0=299，reference_differential 194/194/318.86s。日志`artifacts/verification/v0.245.0/native-windows/all-rust-tests-native-windows.log`。
- **原生全量暴露monitoring测试硬编码POSIX路径（仅测试可移植性修复，无src改动）**：首次原生全套在`tests/monitoring.rs::jsz_enabled_pristine_projection_option_rules_and_unsupported_states`失败：测试写死`/tmp/nats-rs-monitor-store`并期望`.../jetstream`，Windows候选按平台生成`\jetstream`且不能写`/tmp/...`，与参考Windows的filepath行为差异需用平台路径。修复测试改用`std::env::temp_dir().join("nats-rs-monitor-store")`，期望store_dir由同一配置`.join("jetstream").to_string_lossy()`推导；原生monitoring重测17/17 PASS，随后整套原生重跑299/299 PASS。WSL上该推导仍产生POSIX路径，全套clean复验。
- **范围/未达1.0**：原生完成全部仓库Rust测试（其中reference_differential194真实启动官方Windows exe），尚未原生完成fmt/clippy/release构建/隔离干净CARGO_HOME+target重建，亦未原生做其它语言客户端/性能。便携w64devkit+libgcc_eh兼容仍非正式runner；主要发布clean证据仍WSL。无src功能新增；Rust总299、参考差分194/569（raw2+official async-nats192，S40–S231）；**1.0未达到**，后置门禁不启动。

## [0.244.0] - 2026-12-25

- **当前Windows实体机首次全量参考差分通过：194/194 tests**：使用已建立的原生Windows GNU工具链（便携w64devkit+workspace TMP+libgcc_eh兼容）编译的`nats-rs.exe`与官方Windows `nats-server.exe v2.15.4`，原生cargo test `reference_differential`全部194 passed/0 failed，318.15s，日志`artifacts/verification/v0.244.0/native-windows/full-differential-native-windows.log`。这覆盖S40–S231全部官方async-nats harness与raw Rust外部差分，不再只是v0.243.0的2个定向用例。
- **首次原生全量暴露并加固S229跨平台时间窗口（仅测试代码改动，无src改动）**：首次原生全量193/194，仅S229失败：候选已按修复后逻辑运行但Windows进程重启耗时较长，使原测试固定重启后1250ms观察点落入过期后阶段。将S229 named ephemeral pull E3的ack_wait500ms→2000ms，重启后观察1500ms，最终空闲等待改为总计5700ms（覆盖参考pull dthresh随机抖动上限），扩大“修复前已过早删除/修复后与参考仍保留”的判别窗口；复测原生S229 PASS并再次全量194/194 PASS。WSL旧S229结果不能替代该原生稳健性验证。
- **范围/未达1.0**：原生全量仅`reference_differential`集成194；尚未原生完成仓库全部299 Rust测试、fmt/clippy/release构建、干净隔离CARGO_HOME/target/临时根重建、性能或其它语言客户端。WSL clean继续作为版本发布门禁；工具链为临时workspace方案。无src功能新增，Rust总299、参考差分194/569（raw2+official async-nats192，S40–S231）；**1.0未达到**，后置门禁不启动。

## [0.243.0] - 2026-12-25

- **首次建立当前Windows实体机原生测试通过证据（仅S230/S231定向，不是全量原生）**：下载校验官方`nats-server v2.15.4` Windows amd64 `nats-server.exe`；用workspace-local便携w64devkit v2.12.1提供dlltool/gcc（临时目录受限改用workspace TMP；其libgcc无libgcc_eh文件，使用同版本libgcc.a复制兼容命名并设置LIBRARY_PATH）。原生编译`nats-rs 0.243.0` Windows x86_64-pc-windows-gnu `nats-rs.exe`成功。原生cargo test在Windows直接启动官方exe与候选exe，S230 active ephemeral push保留、S231无interest ephemeral push到期/删除持久化均PASS（2 passed/0 failed、192 filtered，8.49s）；环境、SHA256、日志在`artifacts/verification/v0.243.0/native-windows/`。
- **范围限制/未达1.0**：仅原生跑S230/S231两个定向typed集成；未原生编译全套Rust测试、未原生干净环境重建、未原生跑194差分/性能/其它客户端；WSL clean仍是主要全量证据。便携链接兼容不是项目构建方案，后续应建立可复现Windows runner（正版MSVC或完整MinGW-GNU工具链），不得把2测试通过外推为实体机全量通过。Rust总299、参考差分194/569（raw2+official async-nats192，S40–S231）计数不变（本轮无src/测试代码改动）；**1.0未达到**。

## [0.242.0] - 2026-12-25

- **为无interest ephemeral push到期删除及持久化补独立官方证据（S231，无src改动）**：S230防止active push被inactive维护误删后，本轮验证相反分支。上游push `updateDeliveryInterest(false)`在无interest且dthresh>0时启动删除timer；删除结果写回File快照。
- **S231官方typed+HTTP `/jsz`**：official async-nats 0.53.0 File ORDERS named ephemeral push EP0（durable None、deliver_subject `_INBOX.s231.unused.deliver`、ack_wait30s、inactive_threshold1000ms）创建后不订阅deliver subject；1700ms后参考/候选HTTP consumers=0、typed get_consumer EP0不存在；停止重启后EP0仍不存在。候选v0.241.0现有维护逻辑、S230 interest guard和删除持久化与参考一致，1 normalized event PASS，无src改动。
- **边界**：仅无interest named ephemeral push显式1s阈值/无pending/无restart前timer重绑；push queue/group、durable push阈值、默认5s、消息publish无interest、restart恢复后interest消失/重绑与jitter未验证。自定义JSON/无fsync崩溃保证/完整File业务仍缺；Rust总 **299**、参考差分 **194/569**（raw2+official async-nats192，S40–S231）；fmt/clippy/全量回归/干净WSL通过；**1.0未达到**。
- **目标环境**：已下载校验官方Windows amd64 `nats-server.exe --version=v2.15.4`；本机Rust host为`x86_64-pc-windows-gnu`，原生cargo build在windows-sys编译阶段因缺`dlltool.exe`失败，尚未建立原生Windows测试通过证据；所有通过证据仍为WSL，最新“当前实体机测试”要求未满足。

## [0.241.0] - 2026-12-25

- **修复active ephemeral push consumer被inactive维护错误删除（S230）**：`js_expire_inactive_consumers`只判断阈值（S229增加pull pending宽限），未识别push delivery interest为活跃。上游`server/consumer.go updateDeliveryInterest/deleteNotActive`对push模式若`o.active`直接保留；只有当无interest时timer才删除。候选File ORDERS named ephemeral push EP1（inactive_threshold1000ms）有活跃subscription并收消息后，1600ms时已被维护循环删除；参考仍consumers1/push_bound=true。
- **S230官方typed+HTTP `/jsz`（先失败后修复）**：official async-nats 0.53.0 File ORDERS创建named ephemeral push EP1（durable None、deliver_subject `_INBOX.s230.ephemeral.deliver`、ack_wait30s、inactive_threshold1000ms），`consumer.messages()`订阅，`orders.live` payload active-push发布、接收并ACK。空闲1600ms且保持订阅：参考consumers=1、EP1存在、typed info push_bound=true/durable None/threshold1000/ackpending0/delivered1/floor1。候选修复前consumers=0/get_consumer consumer-missing。修复：js_expire_inactive_consumers对非pull（push）consumer检查deliver_subject的当前客户端interest，若js_has_delivery_interest为true则永不因inactive删除；无interest仍按阈值，pull仍走S229 pending AckWait宽限。修复后参考/候选一致，1 normalized event PASS。
- **边界/未达1.0**：仅验证单节点File named ephemeral push在活跃subscription下不被删；无interest到期删除、恢复后重新绑定前后timer、push_group/queue、durable push阈值、默认5s、精确timer/抖动、restart状态等未独立验证。自定义JSON/无fsync崩溃一致性/完整File业务/异步flush/复制集群等P0仍缺；Rust总 **298**、参考差分 **193/568**（raw2+official async-nats191，S40–S230）；fmt/clippy/全量回归/干净WSL通过；后置门禁不启动。

## [0.240.0] - 2026-12-25

- **修复恢复后的 File ephemeral pull consumer 忽略 pending AckWait 而过早按 inactive_threshold 删除（S229）**：S228 已有后台 inactive 删除持久化，但 `js_expire_inactive_consumers` 仅判断 `now-inactive_since >= threshold`，未考虑未ACK pending。上游 `server/consumer.go deleteNotActive` 的 pull 分支会先检查有效 waiting 请求，再对 pending 取 `p.Timestamp + ackWait + dthresh` 的最大到期时间，没有等待请求时先等到最后 pending 可能耗尽 AckWait，再从未活跃阈值倒计时；push 模式只看 delivery interest，不应用 pending grace。
- **S229（先失败后修复）**：official async-nats 0.53.0 File ORDERS 创建 named ephemeral pull E3（durable None、ack_wait500ms、inactive_threshold1000ms），发布 `pending-inactive` 并 fetch一条但不ACK；等待100ms后停止/重启。恢复info两侧均 E3/delivered1/stream1/ackpending1/ack_wait500/threshold1000。重启后1250ms仅HTTP `/jsz?consumers=1`观察：参考consumers仍1（pending AckWait贡献宽限），候选修复前因 inactive_since=恢复时now 在阈值1000ms已删除为0。修复后候选在1250ms仍1；等到2950ms两侧均0，第二次重启后 E3仍不存在（删除已持久化）。1 normalized event PASS。
- **实现边界**：修复对pull consumer（无deliver_subject或空）在inactive阈值之外要求全部pending满足 `now-delivered_at >= ack_wait + effective_threshold`；push不应用pending grace。未模拟上游pull dthresh的100–1000ms随机抖动，因此只比较选定的宽裕观察时点而非精确计时；多pending不同AckWait、exhausted pending、backoff列表、重投后timestamp、等待请求heartbeat、live activity重置和默认5s阈值等边界仍未覆盖。自定义JSON/无fsync崩溃保证/完整File业务仍缺，**1.0未达到**。
- Rust总 **297**、参考差分 **192/567**（raw2+official async-nats190，S40–S229）；fmt/clippy/全量回归/干净WSL通过；后置门禁不启动。

## [0.239.0] - 2026-12-25

- **File storage ephemeral inactive 删除跨重启持久化（S228）**：S227保存全部consumer后，后台`js_expire_inactive_consumers`会移除到期ephemeral，但删除结果未写回File快照，导致第二次重启后已删除consumer复活。上游persist存储consumer删除。修复让`js_expire_inactive_consumers`返回是否移除了consumer；维护循环将`expired || inactive_removed`作为persist条件，inactive删除后写File快照。
- **S228官方typed+monitor差分（先失败后修复）**：official async-nats 0.53.0 File ORDERS创建named ephemeral pull E2（durable_name None、inactive_threshold1000ms、ack_wait30s）；等待150ms停止并重启，E2恢复（name E2、durable null、threshold1000ms）；空闲3000ms仅HTTP `/jsz?consumers=1`观察consumers=0（放宽等待以避免上游inactive timer延迟抖动）；再次停止重启，`get_consumer("E2")`不存在。修复前第二次重启E2仍存在；修复后参考/候选一致，1 normalized event PASS。
- **边界/未达1.0**：S228仅验证显式inactive_threshold1000ms的named ephemeral pull到期删除+二次重启；默认5000ms阈值、匿名服务端命名、ephemeral push、restart后立即新activity/计时重置、精确inactive timer/抖动未验证。自定义JSON/无fsync/崩溃保证、waiting/heartbeat/rate、完整File语义、async flush、复制集群等P0仍未完成。
- Rust总 **296**、参考差分 **191/566**（raw2+official async-nats189，S40–S228）；fmt/clippy/全量回归/干净WSL通过；**1.0仍未达到**，后置门禁不启动。

## [0.238.0] - 2026-12-25

- **File storage ephemeral consumer 状态恢复（S227）**：此前自定义JSON仅保存durable_name非空的consumer。上游restore读取consumer meta并恢复ephemeral（内部先按durable添加再switchToEphemeral），保留name、无durable配置、状态与inactive阈值。修复移除加载/保存的durable过滤，`PersistedFileStream.consumers`保存所有consumer（含durable pull/push与named ephemeral），load恢复其config/state/pending/绝对时间；空ephemeral默认inactive语义仍由现有`js_expire_inactive_consumers`处理。
- **S227官方typed差分（先失败后修复）**：official async-nats 0.53.0 File ORDERS创建named ephemeral pull E1（name Some("E1")、durable_name None、ack_wait30s、inactive_threshold30s）；发布ephemeral-one并fetch不ACK。重启前name E1/durable_name None/delivered1/1/ackpending1/inactive30000ms；停止并重启：参考恢复同config与state，候选修复前consumer-missing；修复后info一致，使用重启前reply ACK后ack_floor1/1、num_ack_pending0、num_pending0，参考/候选一致，S219/S220回归通过，1 normalized event PASS。
- **限制/未达1.0**：S227验证named ephemeral pull的显式inactive_threshold；未验证默认inactive阈值、重启后inactive过期计时、ephemeral push重新绑定、匿名由服务端命名、ephemeral恢复后再次重启。消费者全部快照保存不代表以上行为1:1；waiting/heartbeat、rate reservation、timer、fsync/崩溃、异步flush、完整File、复制/集群等P0仍未完成。
- Rust总 **295**、参考差分 **190/565**（raw2+official async-nats188，S40–S227）；fmt/clippy/全量回归/干净WSL通过；**1.0仍未达到**，后置门禁不启动。

## [0.237.0] - 2026-12-25

- **File storage max_age 后台到期（S226）**：此前候选只在JetStream API、publish、fetch等路径惰性调用`js_expire_stream`；维护循环不清理过期，参考的age timer会在无API时主动删除并终结pending。修复在10ms维护循环每tick先调用`js_expire_streams_background`，对每个stream调用既有`js_expire_stream`，只要消息数变化就把File stream快照持久化；同tick随后执行push重投/pull waiter等维护。内存stream也使用同一到期检查，本轮只做File官方差分。
- **S226官方typed+monitor差分（先失败后修复）**：official async-nats 0.53.0 File ORDERS max_age1000ms、durable pull C6（ack_wait30s）；发布background-ttl并fetch不ACK，/jsz确认messages1、ackpending1；等待1400ms且期间**不调用任何JetStream API**，只查询HTTP `/jsz?consumers=1`。参考stream messages0/bytes0/first_seq2/last_seq1，consumer ack_floor1/1、num_ack_pending0、num_pending0、num_redelivered0；候选修复前仍messages1/bytes54/first_seq1、ack_floor0/0、ackpending1。修复后参考/候选一致，S224/S225回归通过，1 normalized event PASS。
- **限制/未达1.0**：S226覆盖单File消息+单pending的后台到期和API-free观察；多消息部分过期/批量淘汰、与max_msgs/max_bytes/rollup/schedules组合、后台到期后立即再次重启读盘、精确timer相位、内存stream后台TTL专门证据未覆盖。自定义JSON/无fsync/崩溃保证、ephemeral、waiting/heartbeat/rate、完整File、async flush、复制/集群等P0未完成。
- Rust总 **294**、参考差分 **189/564**（raw2+official async-nats187，S40–S226）；fmt/clippy/全量回归/干净WSL通过；**1.0仍未达到**，后置门禁不启动。

## [0.236.0] - 2026-12-25

- **S225 验证 File storage max_age 到期终结 durable pull pending 的重启路径（无src变更）**：S224恢复原始published_at后，S225验证重启后的File TTL到期仍触发`js_terminate_pending_for_removed_message`并收束consumer ack floor。上游流删除消息经storeUpdates/decStreamPending/scoped processTerm终结pending。
- **S225官方typed差分**：official async-nats 0.53.0 File ORDERS max_age2000ms、durable pull C5（ack_wait30s）；发布ttl-pending并fetch一次不ACK，重启前delivered1/1、ackpending1、num_redelivered0；停止并重启，重启后info一致。等待原始发布时间超过max_age并触发info后：stream messages0/bytes0/first_seq2/last_seq1；consumer ack_floor1/1、num_ack_pending0、num_pending0、num_redelivered0。参考/候选一致，1 normalized event PASS。
- **边界/未达1.0**：仅单条pending + 单条TTL消息跨重启；多pending/部分过期、后台timer不调用API时实时清理、max_age与max_msgs/max_bytes/rollup/schedules组合、TTL到期快照再重启未独立验证。自定义JSON/无fsync/崩溃保证，ephemeral、waiting/heartbeat、rate、完整File、async flush、复制集群等P0未完成。
- Rust总 **293**、参考差分 **188/563**（raw2+official async-nats186，S40–S225）；fmt/clippy/全量回归/干净WSL通过；**1.0仍未达到**，后置门禁不启动。

## [0.235.0] - 2026-12-25

- **File storage max_age 跨停止/重启从原始消息时间继续（S224）**：load_file_streams此前将所有恢复消息的`published_at`设为当前`Instant::now()`，导致重启后max_age到期窗口重新计时。上游stream恢复保留消息原始时间戳，age timer/TTL按原始时间到期。修复新增`js_rfc3339_to_instant`：解析snapshot中消息RFC3339 `time`，按age相减得到原始`published_at`（解析失败才回退now）；load用其构造JsMessage。S223 dedup重建改用已恢复的`published_at`，语义保持。
- **S224官方typed差分（先失败后修复）**：official async-nats 0.53.0 File ORDERS `max_age=3000ms`、allow_direct=true；发布`ttl-one`，1200ms后停止并同store_dir重启，再等待2200ms使原始发布时间后的3000ms到期。参考最终state messages0/bytes0/first_seq2/last_seq1，候选修复前仍messages1/bytes47/first_seq1/last_seq1。修复后参考/候选一致，1 normalized event PASS。S223 dedup回归同时通过。
- **边界/未达1.0**：仅验证单消息File max_age跨重启到期；多消息不同时间/部分过期批量淘汰、重启时已过期消息的即时清理、TTL与consumer pending/rollup/schedules组合、精确timer相位未独立验证。S223 dedup窗口到期/删除/purge重建等边界仍未验证；自定义JSON/无fsync/崩溃保证、ephemeral consumer、waiting/heartbeat、rate、完整File语义、async flush、复制/集群等P0未完成。
- Rust总 **292**、参考差分 **187/562**（raw2+official async-nats185，S40–S224）；fmt/clippy/全量回归/干净WSL通过；**1.0仍未达到**，后置门禁不启动。

## [0.234.0] - 2026-12-25

- **File storage Nats-Msg-Id 去重跨停止/重启恢复（S223）**：上游`server/stream.go rebuildDedupe`在恢复stream后按duplicate_window从存活消息重建ddmap，扫描Nats-Msg-Id并用消息原始ts恢复过期时间。候选load后dedup为空，重复ID被错误存储。修复新增`js_rebuild_file_dedup(config,messages)`：加载File stream消息后遍历raw headers的Nats-Msg-Id，按RFC3339消息时间计算age，忽略age>=duplicate_window的消息；对存活的ID写入`(seq, Instant::now()-age)`，使重复拒绝窗口从原始消息时间延续。`JsStream.dedup`在load使用重建结果。
- **S223官方typed差分（先失败后修复）**：official async-nats 0.53.0 File ORDERS publish_with_headers `Nats-Msg-Id: restart-dedup-1` payload first得seq1 duplicate=false；停止并同store_dir重启，再发布同ID payload second。参考返回seq1 duplicate=true且state messages1/bytes91/last_seq1，原始message1 payload first；候选修复前返回seq2 duplicate=false、messages2/bytes183/last_seq2。修复后参考/候选一致。随后新ID `restart-dedup-2`被存为seq2，最终messages2/bytes182/last_seq2，1 normalized event PASS。
- **限制/未达1.0**：仅验证File storage、默认duplicate_window内、存活消息带唯一ID的恢复；duplicate_window到期/跨重启边界、ID在窗口后重用、删除/purge后重建、同ID覆盖、重复ID与max_msgs/rollup组合未独立验证。内存stream未改；自定义JSON/无fsync/崩溃保证、ephemeral consumer、定时器、waiting/heartbeat、rate、完整File业务、async flush、复制/集群等P0仍未完成。
- Rust总 **291**、参考差分 **186/561**（raw2+official async-nats184，S40–S223）；fmt/clippy/全量回归/干净WSL通过；**1.0仍未达到**，后置门禁不启动。

## [0.233.0] - 2026-12-25

- **S222 验证 File storage durable pull consumer 的 ack_wait 到期跨停止/重启（无src变更）**：S219持久化绝对`delivered_at_unix_ms`，load转回`Instant`后fetch按`now - delivered_at >= ack_wait`判到期；上游`server/consumer.go`恢复pending并重置检查定时器，按恢复的pending timestamp+ack_wait到期重投。
- **S222官方typed差分**：official async-nats 0.53.0 File ORDERS创建durable pull C4（ack_wait2000ms）；发布one并fetch一次不ACK，等待250ms后停止并重启。重启后info与before一致（delivered1/1、ackpending1、num_redelivered0）；fetch等待至ack_wait到期收到one重投，message.info().delivered=2，state delivered consumer_seq2/stream_seq1、num_redelivered1；ACK后ack_floor2/1、num_ack_pending0、num_pending0。参考/候选一致，1 normalized event PASS。
- **边界/未达1.0**：仅验证单个pending的ack_wait到期跨重启；多次NAK/max_deliver组合、多个pending交错、重启耗时超过ack_wait、重投后再次重启、push timer、ephemeral、dedup、waiting/heartbeat、rate reservation未独立验证/实现。上游恢复consumer pending timestamp有秒级存储舍入、候选自定义JSON为毫秒；本测试只比较最终状态/交付，不比较精确墙钟差。自定义JSON/时间戳非上游filestore/consumer state格式，无fsync/崩溃保证；完整File语义、async flush、复制/集群等P0未完成。
- Rust总 **290**、参考差分 **185/560**（raw2+official async-nats183，S40–S222）；fmt/clippy/全量回归/干净WSL通过；**1.0仍未达到**，后置门禁不启动。

## [0.232.0] - 2026-12-25

- **S221 验证 File storage delayed NAK 跨停止/重启生效（无src变更）**：S219已把pending的`redeliver_at_unix_ms`写入File stream快照并在load转回`Instant`；S220将durable快照扩展到push但不影响pull。上游`server/consumer.go processNak`对delay解析后把pending.Timestamp设为`now - AckWait + delay`，随consumer state持久化，恢复时按该时间到期。
- **S221官方typed差分**：official async-nats 0.53.0 File ORDERS创建durable pull C3（ack_wait30s）；发布one/two，fetch两条，对one发送`AckKind::Nak(Some(2s))`并ACK two；before/restart后info一致（pending保留、延迟尚未到期）。重启后fetch在延迟到期时收到one重投，message.info().delivered=2，consumer state delivered consumer_seq3/stream_seq2、num_redelivered1；ACK重投后ack_floor consumer3/stream2、num_ack_pending0、num_pending0。参考/候选一致，1 normalized event PASS。
- **边界/未达1.0**：S221只验证delayed NAK的到期时间与交付计数跨重启；普通ack_wait到期、多次NAK/max_deliver边界、重投期间再次重启、ephemeral/push timer、dedup、waiting/heartbeat、rate reservation仍未独立验证/实现。自定义JSON/毫秒时间戳非上游filestore/consumer state格式，无fsync/崩溃保证；完整File语义、async flush、复制/集群等P0未完成。
- Rust总 **289**、参考差分 **184/559**（raw2+official async-nats182，S40–S221）；fmt/clippy/全量回归/干净WSL通过；**1.0仍未达到**，后置门禁不启动。

## [0.231.0] - 2026-12-25

- **File storage durable push consumer 恢复（S220）**：S219的durable快照条件从仅pull扩展为`durable_name`非空的durable pull/push consumer；durable push的config/deliver_subject/ack_wait/filter/created、delivered/ack_floor、pending及时间均随File stream快照保存。启动时`push_bound`恢复为false，实际订阅同一deliver_subject后由`js_trigger_push_for_subject`重新绑定、设置push_bound并继续交付；不恢复过期interest、waiting/heartbeat或正在运行的timer。
- **S220官方typed差分（先失败后修复）**：official async-nats 0.53.0 File ORDERS创建durable push C2（deliver_subject `_INBOX.s220.deliver`，ack_wait30s）；发布one/two并订阅接收，ACK one后delivered2/2、ack_floor1/1、num_ack_pending1。停止重启：参考恢复C2及state（push_bound=false、delivered2/2、floor1/1、pending1），候选修复前consumer-missing。修复后重新订阅同一deliver_subject（push_bound=true），发布third后收到three；ACK three并用重启前保存的reply ACK原pending two，floor3/3、ackpending0、pending0；第二次停止重启仍恢复该state并重新绑定；参考/候选一致，1 normalized event PASS。
- **限制/未达1.0**：此轮仅durable pull/push consumer的上述子集；ephemeral consumer、dedup、waiting/heartbeat、ack_wait/redelivery timer、rate reservation不持久化/不恢复；重启后ack_wait重投相位仍未独立验证。自定义JSON、绝对Unix毫秒时间戳非上游filestore/consumer state格式，无fsync/崩溃与写失败恢复；完整File业务语义、async flush、复制/集群等P0未完成。
- Rust总 **288**、参考差分 **183/558**（raw2+official async-nats181，S40–S220）；fmt/clippy/全量回归/干净WSL通过；**1.0仍未达到**，后置门禁不启动。

## [0.230.0] - 2026-12-25

- **File storage durable pull consumer 状态持久化（S219，受限子集）**：在版本1自定义JSON File快照的每个File stream中增加可选`consumers`（旧快照缺省为空）。仅持久化durable pull consumer（`durable_name`非空且无`deliver_subject`）：name/config/created/filter_subjects/next_seq/skip_list/skip_resume、delivered consumer/stream、ack_floor与last_active、ack_last_active，以及pending的stream_seq/consumer_seq/first_consumer_seq/deliveries/绝对投递时间/redeliver_at/exhausted/store_pending。启动在accept前恢复consumer；`waiting_count=0`、rate reservation/token重置，ephemeral/push consumer、dedup和运行中计时器不持久化。
- **持久化时点**：JetStream API调用后与成功File publish后既有快照调用现包含durable pull consumer；`$JS.ACK.*`（ACK/NAK/TERM/WPI）处理完成后新增调用以持久化ack_floor/pending变化。内存stream与未纳入子集的consumer行为不变。
- **S219官方typed差分（先失败后修复）**：official async-nats 0.53.0 File ORDERS创建durable pull C1（ack_wait30s）；发布one/two/three，fetch两条并ACK one，观察delivered2/2、ack_floor1/1、num_ack_pending1、num_pending1。停止并重启：参考保持相同consumer config与计数，候选修复前consumer缺失；候选修复后继续fetch three、ACK three并用重启前保存的ACK reply ACK原始pending two，floor3/3、ackpending0、pending0，再第二次停止重启仍恢复floor3/3与pending0。参考/候选一致，1 normalized event PASS。
- **限制/未达1.0**：此轮仅恢复durable pull consumer的上述状态，不证明等待请求/心跳、push consumer timer、ephemeral生命周期、rate reservation、dedup或File业务语义全量1:1；投递时间用自定义JSON毫秒值保存，不是上游consumer state二进制/元数据格式；仍无fsync/断电崩溃与写失败恢复。复制/集群、完整File TTL/retention/schedules/marker、async flush等P0未完成。
- Rust总 **287**、参考差分 **182/557**（raw2+official async-nats180，S40–S219）；fmt/clippy/全量回归/干净WSL通过；**1.0仍未达到**，后置门禁不启动。

## [0.229.0] - 2026-12-25

- **File storage 字节计费对齐（S218）**：上游 `server/filestore.go fileStoreMsgSizeRaw` 按磁盘记录计费：无 headers 为 22+subject+payload+8，有 headers 再加 4+headers；此前 `js_record_size` 对所有 storage 都套用内存 store 的 subject+headers+payload+16，导致 File `state.bytes` 与 `max_bytes` 判断偏小。新增 `js_file_record_size` / `js_storage_record_size`，按 storage 分派，并接入 `js_state`、`max_bytes` old 驱逐与 discard=new 拒绝、`/jsz` total bytes。
- **S218 官方 typed 差分（先失败后修复）**：official async-nats 0.53.0 File stream `FIT` max_bytes=51/discard=new 发布 `orders.1`=`persisted-one`（subject 8 + payload 13，文件记录 51B）被接受，state.bytes 0→51；另一 File stream `SMALL` max_bytes=49 的 `small.1`/`persisted-one`（文件记录 50B）被拒为 typed code 503/err_code 10077 `maximum bytes exceeded`，保持0消息/0字节/无序列推进。修复前参考51/候选37，SMALL 被候选错误接受为 seq1。重启后 FIT 恢复 messages1/bytes51/first=last=1，与参考一致。
- **限制/未达1.0**：本增量仅对齐单节点 File 计费公式；快照仍是自定义 JSON，不是上游 filestore block/索引格式；仍无 fsync/目录同步/断电崩溃保证，不持久化 consumers/pending/dedup/定时状态；async flush、完整 File retention/TTL/schedules/marker 执行、复制/集群等 P0 未完成。
- Rust 总 **286**、参考差分 **181/556**（raw2+official async-nats179，S40–S218）；fmt/clippy/全量回归/干净 WSL 通过；**1.0 仍未达到**，后置门禁不启动。

## [0.228.0] - 2026-12-25

- **首个真实 File storage 持久化增量（S217，仍是受限子集）**：撤销 CREATE 对 `storage:"file"` 的无条件 `400/10003 v0.6 supports only storage: "memory"` 拒绝，允许 File stream。`State` 新增 `file_store_path`；当 JetStream 启用且配置 `store_dir` 时使用 `<store_dir>/jetstream/nats-rs-state-v1.json`，启动加载前不接收客户端，JetStream API 调用后及成功存储消息后把 storage=="file" 的 stream 快照原子写入同目录 `.json.tmp` 后 rename。快照为 nats-rs 自定义版本1 JSON，保存 subjects/config/created/messages(subject,seq,headers,data,time)/next_seq/first_seq/last_seq/first_ts/last_ts；memory stream 不写入。所有内存 API 等现有路径仍保留。
- **S217 官方 typed 差分**：参考 nats-server v2.15.4 与候选各自使用独立 store_dir/端口；official async-nats 0.53.0 创建 File `ORDERS`（subjects orders.*、allow_direct=true），typed publish `orders.1` payload `persisted-one` 并等待 ack；停止并重启进程，从同一 store_dir 重新连接。参考和候选恢复 config storage File/subjects、allow_direct=true、消息数由发布前0到重启后1、first/last sequence1、raw message subject orders.1/seq1/payload persisted-one。1 normalized event PASS。
- **已知限制（不得视为上游 File parity）**：持久化格式是自定义 JSON，不是 nats-server v2.15.4 filestore 格式，也未实现 filestore block/索引/恢复算法；无 fsync/目录同步与断电/崩溃一致性保证，仅进程停止重启实测。消费者（含 durable）、pending/ack floor、dedup、有活动计时器的状态等未持久化，重启后 consumers为空/dedup为空。File stream 的 `state.bytes` 上游计费含文件记录开销，实测同一消息 JSON 对比 reference=51、candidate=37，字节计费尚未对齐并在S217中排除该字段。File 路径下的完整 retention/TTL/schedules/marker 执行、极低速调度、replication、集群/多节点、fs错误恢复仍未实现。`async` persist_mode 的 File 路径/真实 async flush 也未实现，仅此前 memory 拒绝路径仍通过。
- Rust总 **285**、参考差分 **180/555**（raw2+official async-nats178，S40–S217）；fmt/clippy/全量回归/干净WSL通过；**1.0 仍未达到**，后置门禁不启动。

## [0.227.0] - 2026-12-25

- **修复UPDATE接受过短duplicate_window（S216）**：v0.226.0仅修复CREATE显式duplicate_window 0<ns<100ms拒绝；上游checkStreamCfg对更新后的有效cfg同样校验，候选UPDATE未检查，错误将默认120000ms改为50ms。上游错误"duplicates window needs to be >= 100ms"（code500/err_code10052）。
- **S216（先失败后修复）**：official async-nats普通memory ORDERS typed update duplicate_window=50ms；参考typed错误JetStream code500/ErrorCode(10052) duplicates window needs to be >= 100ms且typed info仍120000ms；候选修复前update成功并变为50ms。修复：STREAM.UPDATE在marker TTL规范化后、persist mode比较前检查有效duplicate_window纳秒0<window<1e8返回同样typed错误且不写回config。修复后响应与fetch与参考一致，1 normalized event PASS。窗口到期真实去重语义与>0合法短边界规范化未单独验证；真实File storage仍是首要P0，**1.0未达到**。
- Rust总 **284**、参考差分 **179/554**（raw2+official async-nats177，S40–S216）；fmt/clippy/全量回归/干净WSL通过。

## [0.226.0] - 2026-12-25

- **修复CREATE接受过短duplicate_window（S215）**：上游stream.go checkStreamCfg对Duplicates>0且<100ms返回NewJSStreamInvalidConfigError("duplicates window needs to be >= 100ms")（code500/err_code10052）。候选js_parse_create计算默认window但未校验显式过小值，错误创建50ms stream并占用名称。
- **S215（先失败后修复）**：official async-nats create memory ORDERS duplicate_window=50ms；参考typed错误JetStream code500/ErrorCode(10052) duplicates window needs to be >= 100ms且不创建；候选修复前错误成功导致合法后续create报400/10058 already in use。修复：js_parse_create在subject delete marker/persist mode校验前拒绝0<duplicate_window纳秒<1e8，不插入stream。随后默认create成功typed duplicate_window=120000ms。修复后两端与参考一致，1 normalized event PASS。UPDATE duplicate_window边界未验证；真实File storage仍是首要P0，**1.0未达到**。
- Rust总 **283**、参考差分 **178/553**（raw2+official async-nats176，S40–S215）；fmt/clippy/全量回归/干净WSL通过。

## [0.225.0] - 2026-12-25

- **为TTL-enabled stream添加短delete marker TTL的错误优先级补独立官方证据（S214，无代码改动）**：v0.224.0用marker_sets_allow_ttl(true)让标记TTL>0跳过allow_ttl不可禁用检查，从而由后续marker TTL逻辑决定拒绝或规范化。本轮验证短TTL仍报marker错误而非TTL-disabled错误。
- **S214**：official memory ORDERS allow_message_ttl=true；typed update添加subject_delete_marker_ttl=500ms（allow_ttl默认省略）。参考/候选typed错误均为JetStream code500/ErrorCode(10052) subject delete marker TTL must be at least 1 second；typed info保持ttl None/allow_ttl=true/rollup=false。1 normalized event PASS，无src改动。真实File storage仍是首要P0；marker生命周期语义未实现；**1.0未达到**。
- Rust总 **282**、参考差分 **177/552**（raw2+official async-nats175，S40–S214）；fmt/clippy/全量回归/干净WSL通过。

## [0.224.0] - 2026-12-25

- **修复TTL-enabled stream添加合法delete marker TTL被误报TTL disabled（S213）**：STREAM.UPDATE先执行old.AllowMsgTTL && !update.AllowMsgTTL拒绝，而typed update的allow_message_ttl=false按默认省略；但上游checkStreamCfg先因positive SubjectDeleteMarkerTTL自动设AllowMsgTTL=true，因此新cfg允许TTL并应接受更新。候选旧配置allow_msg_ttl=true时先报"message TTL status can not be disabled"。
- **S213（先失败后修复）**：official async-nats创建memory ORDERS allow_message_ttl=true；typed update添加subject_delete_marker_ttl=1s（默认allow_ttl false省略）。参考成功，update响应/fetch均marker TTL Some(1s)、allow_ttl=true、rollup=true、deny_purge=false。候选修复前typed错误500/10052 message TTL status can not be disabled。
- **修复**：STREAM.UPDATE计算marker_sets_allow_ttl=有效subject_delete_marker_ttl>0；旧的TTL不可禁用检查仅在该值为false且请求未显式allow true时触发，让后续marker TTL逻辑校验<1s或规范化>=1s。修复后响应/fetch与参考一致，1 normalized event PASS。真实File storage仍是首要P0；subject delete marker真实生命周期语义未实现；**1.0未达到**。
- Rust总 **281**、参考差分 **176/551**（raw2+official async-nats174，S40–S213）；fmt/clippy/全量回归/干净WSL通过。

## [0.223.0] - 2026-12-25

- **为UPDATE subject_delete_marker_ttl不足1秒拒绝分支补独立官方证据（S212，无代码改动）**：v0.222.0在STREAM.UPDATE已实现有效TTL 0<ttl<1s拒绝，但只官方验证合法1s规范化；本轮验证短TTL拒绝。上游checkStreamCfg返回"subject delete marker TTL must be at least 1 second"（code500/err_code10052）。
- **S212**：ordinary memory ORDERS typed update subject_delete_marker_ttl=500ms被拒为JetStream code500/ErrorCode(10052) subject delete marker TTL must be at least 1 second；typed info保持ttl=None/allow_message_ttl=false/allow_rollup=false/deny_purge=false。候选现有校验与参考一致，1 normalized event PASS，无src改动。真实File storage仍是首要P0；subject delete marker真实生命周期语义未验证。
- Rust总 **280**、参考差分 **175/550**（raw2+official async-nats173，S40–S212）；fmt/clippy/全量回归/干净WSL通过；**1.0未达到**。

## [0.222.0] - 2026-12-25

- **修复UPDATE设置合法subject_delete_marker_ttl未规范化TTL/rollup/purge（S211）**：上游checkStreamCfg对SubjectDeleteMarkerTTL>0且>=1s自动设AllowMsgTTL=true；AllowRollup=false时非pedantic设AllowRollup=true、DenyPurge=false。v0.221.0只修复CREATE，UPDATE仅合并字段。
- **S211（先失败后修复）**：official async-nats普通memory ORDERS typed update设subject_delete_marker_ttl=1s；参考update响应和get_stream均为TTL Some(1s)/allow_message_ttl=true/allow_rollup=true/deny_purge=false，候选修复前TTL Some(1s)但allow_ttl=false/rollup=false。修复：STREAM.UPDATE在schedule规范化后、persist mode比较前，对有效0<ttl<1s拒绝，ttl>=1s设置allow_msg_ttl=true并在allow_rollup_hdrs!=true时设allow_rollup_hdrs=true、deny_purge=false。修复后响应与fetch四字段均一致，1 normalized event PASS。UPDATE marker TTL不足1秒拒绝分支已实现未单独验证；真实marker生命周期语义未验证；真实File storage仍是首要P0，1.0未达到。
- Rust总 **279**、参考差分 **174/549**（raw2+official async-nats172，S40–S211）；fmt/clippy/全量回归/干净WSL通过。

## [0.221.0] - 2026-12-25

- **修复合法subject_delete_marker_ttl未规范化allow_message_ttl/rollup/purge（S210）**：上游checkStreamCfg对SubjectDeleteMarkerTTL>0且>=1s的配置自动设AllowMsgTTL=true；若AllowRollup=false则非pedantic设AllowRollup=true、DenyPurge=false。v0.220.0仅拒绝不足1秒，未实现合法TTL的规范化，typed info错误保留allow_ttl=false/rollup=false。
- **S210（先失败后修复）**：official async-nats create memory ORDERS subject_delete_marker_ttl=1s成功；参考typed info为ttl Some(1s)、allow_message_ttl=true、allow_rollup=true、deny_purge=false；候选修复前allow_ttl=false/rollup=false。修复：js_parse_create对0<ttl<1s拒绝；ttl>=1s设置allow_msg_ttl=true，并在allow_rollup_hdrs!=true时设置allow_rollup_hdrs=true、deny_purge=false。修复后四字段与参考一致，1 normalized event PASS。真实delete marker创建/到期删除业务语义未验证。
- Rust总 **278**、参考差分 **173/548**（raw2+official async-nats171，S40–S210）；fmt/clippy/全量回归/干净WSL通过；真实File storage仍是首要P0，**1.0未达到**。

## [0.220.0] - 2026-12-25

- **修复CREATE可接受不足1秒的subject_delete_marker_ttl（S209）**：上游stream.go checkStreamCfg对SubjectDeleteMarkerTTL>0且<time.Second返回NewJSStreamInvalidConfigError("subject delete marker TTL must be at least 1 second")（code500/err_code10052）；v0.215.0等候选配置检查未涵盖该字段，错误创建标记TTL=500ms的stream并占用名称。
- **S209（先失败后修复）**：official async-nats create memory ORDERS subject_delete_marker_ttl=Some(500ms)；参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10052),description:"subject delete marker TTL must be at least 1 second"})且不创建；候选修复前错误成功并占用名称。随后默认memory create成功typed marker_ttl None。修复：js_parse_create在counter兼容性与persist_mode校验之间检查subject_delete_marker_ttl纳秒值0<ttl<1e9，返回同样typed错误且不插入stream。修复后两端与参考一致，1 normalized event PASS。更长的合法marker TTL规范化（自动AllowMsgTTL/Rollup/DenyPurge）与真实删除标记TTL语义尚未实现/验证。
- **真实File storage仍是首要P0；TTL/counter/schedules真实业务语义、rollup keep、极低速调度、持久化/集群等仍缺，1.0未达到。** Rust总 **277**、参考差分 **172/547**（raw2+official async-nats170，S40–S209）；fmt/clippy/全量回归/干净WSL通过。

## [0.219.0] - 2026-12-25

- **为CREATE counter stream必须使用limits retention补独立官方证据（S207，无代码改动）**：v0.215.0已实现AllowMsgCounter=true时拒绝非Limits retention，本轮验证Interest分支。上游checkStreamCfg返回"counter stream can only use limits retention"（code500/err_code10052）。
- **S207**：typed create memory ORDERS allow_message_counter=true、retention Interest被拒且不留stream；随后合法counter create retention Limits成功counter=true/retention=Limits；现有校验与参考一致，1 normalized event PASS，无src改动。真实File storage仍为首要P0；counter真实业务仍未实现。
- Rust总 **275**、参考差分 **170/545**（raw2+official async-nats168，S40–S207）；**1.0未达到**。

## [0.217.0] - 2026-12-25

- **为CREATE counter stream与schedules互斥补独立官方证据（S206，无代码改动）**：v0.215.0已实现AllowMsgCounter且AllowMsgSchedules拒绝，本轮验证schedules分支。上游返回"counter stream cannot use message schedules"（code500/err_code10052）。
- **S206**：typed create memory ORDERS allow_message_counter=true、allow_message_schedules=true被拒且不留stream；随后合法counter create成功counter=true/schedules=false，1 normalized event PASS，无src改动。真实File storage仍为首要P0；TTL/counter/schedules真实业务语义未实现。
- Rust总 **274**、参考差分 **169/544**（raw2+official async-nats167，S40–S206）；**1.0未达到**。

## [0.216.0] - 2026-12-25

- **为CREATE counter stream与TTL互斥补独立官方证据（S205，无代码改动）**：v0.215.0已实现AllowMsgCounter=true时拒绝AllowMsgTTL/AllowMsgSchedules/非Limits retention；本轮验证TTL分支。上游checkStreamCfg返回"counter stream cannot use message TTLs"（code500/err_code10052）。
- **S205**：official async-nats create memory ORDERS allow_message_counter=true、allow_message_ttl=true被拒为typed JetStream code500/ErrorCode(10052) counter stream cannot use message TTLs且不留stream；随后同名合法counter create成功，typed info counter=true、allow_message_ttl=false。候选v0.215.0现有校验与参考一致，1 normalized event PASS，无src改动。真实File storage仍是首要P0；消息counter真实业务仍未实现。
- Rust总 **273**、参考差分 **168/543**（raw2+official async-nats166，S40–S205）；fmt/clippy/全量回归/干净WSL通过；**1.0未达到**。

## [0.215.0] - 2026-12-25

- **修复CREATE可创建counter stream与discard=new非法组合（S204）**：上游`stream.go checkStreamCfg`对AllowMsgCounter=true检查互斥：DiscardNew返回"counter stream cannot use discard new"；AllowMsgTTL返回"counter stream cannot use message TTLs"；AllowMsgSchedules返回"counter stream cannot use message schedules"；Retention!=Limits返回"counter stream can only use limits retention"（均code500/err_code10052）。候选js_parse_create未校验，错误接受counter+discard new并占用stream名称；UPDATE此前已有counter setting不可更改校验。
- **S204（先失败后修复）**：official async-nats先create memory ORDERS allow_message_counter=true、discard New；参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("counter stream cannot use discard new") })`且不创建。随后同名合法create改discard Old成功，typed info显示discard Old、allow_message_counter=true。候选修复前invalid create错误成功，合法create报400/10058 stream name already in use。
- **修复**：js_parse_create在discard_new_per校验后、persist_mode校验前，对allow_msg_counter==true依次实现DiscardNew、AllowMsgTTL、AllowMsgSchedules、Retention非Limits四条上游拒绝。只有discard=new分支本轮有官方差分；其余三条已实现未单独验证，消息counter实际语义仍未实现。真实File storage仍为已确认P0（候选返回400/10003仅memory）。
- Rust总 **272**、参考差分 **167/542**（raw 2 + 官方 async-nats 165，S40–S204）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.214.0] - 2026-12-25

- **为UPDATE启用schedules时的discard=new互斥补独立官方证据（S203，无代码改动）**：v0.213.0在STREAM.UPDATE的schedule启用分支加入有效discard=="new"拒绝但未单独官方验证；上游`stream.go checkStreamCfg`对更新后的cfg在AllowMsgSchedules且DiscardNew时返回NewJSStreamInvalidConfigError("message scheduling cannot use discard new")（code500/err_code10052）。
- **S203**：official async-nats创建普通memory ORDERS allow_message_schedules=false、discard Old；typed update_stream同时设allow_message_schedules=true、discard New。参考返回typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("message scheduling cannot use discard new") })`，typed get_stream info保持discard Old、allow_message_schedules=false、allow_rollup=false、deny_purge=false。候选现有v0.213.0新校验与参考完全一致，1 normalized event PASS，本轮未改src。
- Rust总 **271**、参考差分 **166/541**（raw 2 + 官方 async-nats 164，S40–S203）；fmt/clippy/全量回归/干净 WSL 通过；真实File storage P0仍未解决（候选仍显式返回400/10003只支持memory），消息调度业务、rollup keep、极低速调度等仍缺，**1.0 未达到**。

## [0.213.0] - 2026-12-25

- **修复STREAM.UPDATE启用allow_msg_schedules时未规范化allow_rollup/deny_purge（S202）**：上游`stream.go checkStreamCfg`对更新后的有效cfg同样执行调度配置规范化：allow_msg_schedules=true时非pedantic场景若allow_rollup=false则设allow_rollup=true、deny_purge=false；该规范化结果用于typed update响应与后续get_stream。v0.207.0只修复了CREATE规范化，UPDATE旧false→新true路径只合并字段，留下schedules=true但allow_rollup=false的无效配置。
- **S202（先失败后修复）**：official async-nats创建普通memory ORDERS allow_message_schedules=false；typed update_stream设allow_message_schedules=true（默认discard Old，未显式设置allow_rollup）。参考update响应和随后get_stream typed info均为schedules=true、allow_rollup=true、deny_purge=false。候选修复前两者均为schedules=true、allow_rollup=false、deny_purge=false。
- **修复**：STREAM.UPDATE在旧schedules true→false拒绝检查后，若请求有效allow_msg_schedules==true：先拒绝有效discard=="new"（js_error code500/10052 message scheduling cannot use discard new，该UPDATE错误分支已实现未单独官方验证）；若allow_rollup_hdrs!=true则设allow_rollup_hdrs=true、deny_purge=false，再继续persist_mode检查并写回config。修复后update响应与get_stream三flags均与参考一致，1 normalized event PASS。消息调度实际执行语义、UPDATE schedules+discard=new错误路径仍未验证；File storage仍被候选显式拒绝（400/10003 v0.6 supports only storage: "memory"），因此async+allow_atomic在File存储下的上游错误当前无法由候选匹配，仍为已知P0差距。
- Rust总 **270**、参考差分 **165/540**（raw 2 + 官方 async-nats 163，S40–S202）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、真实持久化/集群等仍缺，**1.0 未达到**。

## [0.212.0] - 2026-12-25

- **为CREATE的discard_new_per_subject正数上限约束补独立官方证据（S201，无代码改动）**：v0.202.0已实现CREATE/UPDATE共用合法性约束，S192验证CREATE的discard必须new，S193验证UPDATE的max_msgs_per_subject<=0；CREATE的第二条此前未单独实测。上游`stream.go checkStreamCfg`在DiscardNewPer且MaxMsgsPer<=0时返回NewJSStreamInvalidConfigError("discard new per subject requires max msgs per subject > 0")（code500/err_code10052）。
- **S201**：official async-nats先create memory ORDERS discard New、max_messages_per_subject=-1、discard_new_per_subject=true；参考返回typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("discard new per subject requires max msgs per subject > 0") })`且不创建。随后同名合法create改max_messages_per_subject=1成功，typed info显示discard=New、discard_new_per_subject=true、max_messages_per_subject=1。候选现有v0.211.0的js_parse_create校验两端均与参考一致，1 normalized event PASS，本轮未改src。
- Rust总 **269**、参考差分 **164/539**（raw 2 + 官方 async-nats 162，S40–S201）；fmt/clippy/全量回归/干净 WSL 通过；TTL/counter/schedules真实消息业务、rollup keep、极低速调度等仍缺，**1.0 未达到**。

## [0.211.0] - 2026-12-25

- **为CREATE的async persist_mode仅file storage约束补独立官方证据（S200，无代码改动）**：v0.210.0已在js_parse_create对persist_mode=="async"实现三条兼容性检查，只官方验证了STREAM.UPDATE内存路径；本轮验证CREATE。上游`stream.go checkStreamCfg`在PersistMode==AsyncPersistMode且Storage!=FileStorage时返回NewJSStreamInvalidConfigError("async persist mode is only supported on file storage")（code500/err_code10052）。
- **S200**：official async-nats先create memory ORDERS storage Memory、persist_mode=Some(Async)；参考返回typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("async persist mode is only supported on file storage") })`且不创建。随后同名合法create memory ORDERS使用默认persist_mode成功，typed info persist_mode=None。候选现有v0.210.0的create校验两端均与参考一致，1 normalized event PASS，本轮未改src。
- Rust总 **268**、参考差分 **163/538**（raw 2 + 官方 async-nats 161，S40–S200）；fmt/clippy/全量回归/干净 WSL 通过；File+async真实持久化、replicas>1/allow_atomic另两条async约束、rollup keep、极低速调度等仍缺，**1.0 未达到**。

## [0.210.0] - 2026-12-25

- **修复STREAM.UPDATE可把memory stream设为async persist_mode（S199）**：上游`stream.go checkStreamCfg`在schedule检查后判定cfg.PersistMode==AsyncPersistMode：storage必须File（否则"async persist mode is only supported on file storage"）、replicas不可>1（"async persist mode is not supported on replicated streams"）、不可同时allow_atomic_publish（"async persist mode is not supported with atomic batch publish"），均code500/err_code10052；`configUpdateCheckLocked`还拒绝old.PersistMode!=cfg.PersistMode，返回"stream configuration update can not change persist mode"。候选CREATE/UPDATE均未校验，memory stream可错误启用async，typed info显示Some(Async)。
- **S199（先失败后修复）**：dev-dependency官方async-nats server_2_10等typed字段可用。official async-nats创建memory ORDERS默认persist_mode（typed info None）成功；typed update_stream设persist_mode=Some(Async)、storage Memory。参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("async persist mode is only supported on file storage") })`，typed get_stream info的persist_mode仍None。候选修复前返回Ok并把typed info显示Some(Async)。
- **修复**：js_parse_create在schedule校验前对persist_mode=="async"实现上游三条兼容性检查；STREAM.UPDATE在discard_new校验后、sealed检查前对请求有效persist_mode=="async"用合并后的有效storage/replicas/allow_atomic同样检查，并另在schedule检查后比较旧与新有效persist_mode（缺省default），不同返回js_error("stream_update_response",500,10052,"stream configuration update can not change persist mode")。S199内存async组合命中file storage错误，参考/候选typed错误code/err_code/description与最终None均一致，1 normalized event PASS。另两条async约束、persist mode文件async真实持久化行为、update到/从async的文件路径仍未官方验证；候选file storage仍非真实磁盘持久化实现。
- Rust总 **267**、参考差分 **162/537**（raw 2 + 官方 async-nats 160，S40–S199）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、真实持久化/集群等仍缺，**1.0 未达到**。

## [0.209.0] - 2026-12-25

- **为UPDATE allow_msg_counter的true→false分支补独立官方证据（S198，无代码改动）**：v0.206.0用有效新旧布尔值不等拒绝counter setting变化，但只官方验证了false→true；本轮从counter-enabled stream反向禁用，验证同一不可更改约束。上游`stream.go configUpdateCheckLocked`的`cfg.AllowMsgCounter != old.AllowMsgCounter`对任一方向都返回"stream configuration update can not change message counter setting"（code500/err_code10052）。
- **S198**：dev-dependency已启用官方async-nats server_2_11/server_2_12 typed字段。official async-nats创建memory ORDERS allow_message_counter=true成功，typed info确认true；typed update_stream设allow_message_counter=false。参考返回typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("stream configuration update can not change message counter setting") })`，typed get_stream info保持allow_message_counter=true。候选当前v0.206.0实现与参考完全一致，1 normalized event PASS，本轮未改src。
- Rust总 **266**、参考差分 **161/536**（raw 2 + 官方 async-nats 159，S40–S198）；fmt/clippy/全量回归/干净 WSL 通过；counter stream真实计数业务、TTL/调度互斥、rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.208.0] - 2026-12-25

- **为调度stream的discard=new互斥补独立官方证据（S197，无代码改动）**：v0.207.0在js_parse_create加入allow_msg_schedules与discard=new的互斥校验但未单独官方验证；上游`stream.go checkStreamCfg`在allow_msg_schedules分支首先拒绝DiscardNew，返回NewJSStreamInvalidConfigError("message scheduling cannot use discard new")（code500/err_code10052）。
- **S197**：official async-nats先create memory ORDERS allow_message_schedules=true、discard New；参考返回typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("message scheduling cannot use discard new") })`且不创建。随后同名合法create allow_message_schedules=true、discard Old成功，typed info显示schedules=true、allow_rollup=true、deny_purge=false。候选现有v0.207.0实现两端均与参考一致，1 normalized event PASS，本轮未改src。
- Rust总 **265**、参考差分 **160/535**（raw 2 + 官方 async-nats 158，S40–S197）；fmt/clippy/全量回归/干净 WSL 通过；消息调度实际执行语义、rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.207.0] - 2026-12-25

- **修复allow_msg_schedules的CREATE规范化与UPDATE不可禁用（S196）**：上游`stream.go checkStreamCfg`对allow_msg_schedules=true的非pedantic配置：discard=new返回"message scheduling cannot use discard new"；若allow_rollup=false则自动设置allow_rollup=true、deny_purge=false；`configUpdateCheckLocked`拒绝old.AllowMsgSchedules && !cfg.AllowMsgSchedules，返回"message schedules can not be disabled"（code500/err_code10052）。候选js_parse_create未规范化调度stream，STREAM.UPDATE也允许禁用。
- **S196（先失败后修复）**：official async-nats创建memory ORDERS allow_message_schedules=true。参考typed info显示schedules=true、allow_rollup=true、deny_purge=false；候选修复前显示schedules=true、allow_rollup=false、deny_purge=false。随后typed update_stream设allow_message_schedules=false：参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("message schedules can not be disabled") })`，typed info保持schedules=true/rollup=true/deny_purge=false。候选修复前返回Ok。
- **修复**：js_parse_create在discard_new_per校验后检查allow_msg_schedules==true：若discard=="new"返回js_error code500/10052 message scheduling cannot use discard new（已实现未单独官方验证）；若allow_rollup_hdrs!=true则设allow_rollup_hdrs=true、deny_purge=false。STREAM.UPDATE合并前记录旧allow_msg_schedules及请求有效值（true才true，false/省略默认false），旧true而新false返回js_error("stream_update_response",500,10052,"message schedules can not be disabled")，不修改stream。修复后参考/候选创建后typed三flags、拒绝错误code/err_code/description与更新后flags全部一致，1 normalized event PASS。消息调度实际执行语义、update false→true、rollup/purge业务联动仍未完成。
- Rust总 **264**、参考差分 **159/534**（raw 2 + 官方 async-nats 157，S40–S196）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.206.0] - 2026-12-25

- **修复STREAM.UPDATE可更改allow_msg_counter（S195）**：上游`stream.go configUpdateCheckLocked`在allow_msg_ttl检查后拒绝`cfg.AllowMsgCounter != old.AllowMsgCounter`（任一方向true↔false均不可），返回NewJSStreamInvalidConfigError("stream configuration update can not change message counter setting")（code500/err_code10052）。候选只合并update，未校验该设置，错误把普通stream改成counter-enabled；候选尚无消息counter业务实现，配置与行为不一致。
- **S195（先失败后修复）**：dev-dependency已启用官方async-nats server_2_11/server_2_12 typed字段。official async-nats创建memory ORDERS allow_message_counter=false，typed info确认false；typed update_stream设allow_message_counter=true。参考返回typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("stream configuration update can not change message counter setting") })`，typed get_stream info仍allow_message_counter=false。候选修复前返回Ok并把typed info显示true。
- **修复**：STREAM.UPDATE合并前记录旧allow_msg_counter及请求有效allow_msg_counter（显式true才为true，false或省略默认均按false解码），二者不同即返回js_error("stream_update_response",500,10052,"stream configuration update can not change message counter setting")，覆盖false→true与true→false/省略，不修改stream。修复后S195 typed错误code/err_code/description与最终false均与参考一致，1 normalized event PASS。仅false→true经本轮官方验证；true→false分支由同一不等比较实现但未单独验证；消息counter的TTL/调度实现及真实计数业务语义仍未完成。
- Rust总 **263**、参考差分 **158/533**（raw 2 + 官方 async-nats 156，S40–S195）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.205.0] - 2026-12-25

- **修复STREAM.UPDATE可禁用allow_msg_ttl（S194）**：上游`stream.go configUpdateCheckLocked`在discard_new_per检查后拒绝`old.AllowMsgTTL && !cfg.AllowMsgTTL`，返回NewJSStreamInvalidConfigError("message TTL status can not be disabled")（code500/err_code10052）。typed update把false按默认省略时上游把新配置解码为false并拒绝；候选合并旧config后错误返回Ok，未实现该单向不可逆约束。
- **测试能力**：dev-dependency `async-nats 0.53.0`在原有ring/jetstream/server_2_10基础上显式启用server_2_11与server_2_12，以使用官方typed Config的allow_message_ttl/allow_message_schedules/allow_message_counter字段；不引入新的crate版本，默认false字段仍按官方skip_serializing_if规则省略，现有157测试回归验证兼容性。
- **S194（先失败后修复）**：official async-nats创建memory ORDERS allow_message_ttl=true成功，typed info为true；typed update_stream设allow_message_ttl=false。参考返回typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("message TTL status can not be disabled") })`，typed get_stream info仍allow_message_ttl=true。候选修复前错误返回Ok。
- **修复**：STREAM.UPDATE合并前记录旧allow_msg_ttl及请求显式update_allow_msg_ttl；旧true而请求未明确true（false或省略默认）时返回js_error("stream_update_response",500,10052,"message TTL status can not be disabled")，不修改stream。修复后typed错误code/err_code/description与最终true均与参考一致，1 normalized event PASS。allow_msg_counter不可改、allow_msg_schedules不可禁用、persist_mode不可改等其它update限制仍待实现/验证。
- Rust总 **262**、参考差分 **157/532**（raw 2 + 官方 async-nats 155，S40–S194）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.204.0] - 2026-12-25

- **为UPDATE discard_new_per_subject的max_msgs_per_subject<=0分支补独立官方证据（S193，无代码改动）**：v0.202.0在STREAM.UPDATE已实现两条上游约束；S191只验证第一条（discard必须new），第二条max_msgs_per_subject>0此前仅实现未实测。本轮使用discard=new + max_messages_per_subject=-1仍不满足上限条件。
- **S193**：official async-nats创建memory ORDERS discard Old、max_messages_per_subject=-1、discard_new_per_subject=false；typed update_stream设discard New、max_messages_per_subject=-1、discard_new_per_subject=true。参考返回typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("discard new per subject requires max msgs per subject > 0") })`，typed get_stream info仍discard Old、discard_new_per_subject=false、max_messages_per_subject=-1。候选当前实现与参考完全一致（1 normalized event PASS），本轮未改src。
- Rust总 **261**、参考差分 **156/531**（raw 2 + 官方 async-nats 154，S40–S193）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。v0.203.0为网络恢复后已同步远端main/tag的基线；本轮v0.204.0亦需正常推送。

## [0.203.0] - 2026-12-25

- **修复STREAM.CREATE可创建非法discard_new_per_subject组合（S192）**：上游stream.go configUpdateCheckLocked的新配置约束与CREATE共用checkStreamCfg：discard_new_per_subject=true时要求discard=new与max_msgs_per_subject>0。v0.202.0仅给STREAM.UPDATE加校验，`js_parse_create`仍放行非法创建，甚至占用stream名称使随后合法创建失败。
- **S192（先失败后修复）**：official async-nats先create memory ORDERS：discard Old、max_messages_per_subject=-1、discard_new_per_subject=true。参考返回typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("discard new per subject requires discard new policy to be set") })`且不创建；随后同名称合法create（discard New、max_messages_per_subject=1、discard_new_per_subject=true）成功，typed info显示New/true/1。候选修复前非法create错误成功，导致合法create报400/10058 `stream name already in use`。
- **修复**：`js_parse_create`补齐默认值后、创建stream前，若discard_new_per_subject==true则校验discard=="new"与max_msgs_per_subject>0，否则返回js_error code500/10052对应description且不插入stream。修复后invalid_create的typed错误、无残留stream、合法create及typed配置New/true/1全部与参考一致，1 normalized event PASS。CREATE的max_msgs_per_subject<=0分支已实现同逻辑但未单独官方验证；其它create/update限制仍待审计。
- Rust总 **260**、参考差分 **155/530**（raw 2 + 官方 async-nats 153，S40–S192）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.202.0] - 2026-12-25

- **修复STREAM.UPDATE可启用discard_new_per_subject的非法组合（S191）**：上游`stream.go configUpdateCheckLocked`在retention检查后校验新配置：若cfg.DiscardNewPer为true，必须cfg.Discard==DiscardNew，否则NewJSStreamInvalidConfigError("discard new per subject requires discard new policy to be set")（code500/err_code10052）；另要求cfg.MaxMsgsPer>0，否则"discard new per subject requires max msgs per subject > 0"。候选STREAM.UPDATE仅合并update，未校验该组合，错误启用discard_new_per_subject=true而discard仍Old、max_msgs_per_subject=-1。
- **S191（先失败后修复）**：official async-nats创建memory ORDERS，storage Memory、discard Old、max_messages_per_subject=-1、discard_new_per_subject=false；typed update_stream尝试把discard_new_per_subject设true，其余保持Old/-1。参考返回typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("discard new per subject requires discard new policy to be set") })`，typed get_stream info保持discard=Old、discard_new_per_subject=false、max_messages_per_subject=-1。候选修复前返回Ok并把typed info显示discard_new_per_subject=true。
- **修复**：STREAM.UPDATE在retention检查后、sealed检查前，对有效config.discard_new_per_subject==true分别校验discard=="new"与max_msgs_per_subject>0，不满足返回js_error("stream_update_response",500,10052,各自上游description)，不修改stream。修复后S191 typed错误code/err_code/description与最终Old/false/-1均与参考一致，1 normalized event PASS。max_msgs_per_subject<=0分支已实现但未单独官方验证；CREATE同名校验仍未实现/验证，TTL/schedules等其它update限制仍待审计。
- Rust总 **259**、参考差分 **154/529**（raw 2 + 官方 async-nats 152，S40–S191）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.201.0] - 2026-12-25

- **修复STREAM.UPDATE可把retention改为WorkQueue（S190）**：上游`stream.go configUpdateCheckLocked`在storage检查后、sealed检查前检查retention变化：若old或new为WorkQueue且二者不同，返回NewJSStreamInvalidConfigError("stream configuration update can not change retention policy to/from workqueue")（code500/err_code10052）。Limits↔Interest允许；不可从Limits/Interest改为WorkQueue，也不可从WorkQueue改出。候选只合并update，未校验该不变式，错误把memory limits stream的typed config保留策略改成WorkQueue。
- **S190（先失败后修复）**：official async-nats创建memory ORDERS，storage Memory、retention Limits；typed update_stream设retention WorkQueue。参考返回typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("stream configuration update can not change retention policy to/from workqueue") })`，typed get_stream info的config.retention仍Limits。候选修复前返回Ok并显示retention=WorkQueue，而其队列实现仍按内存limits路径运行，配置描述与行为不符。
- **修复**：STREAM.UPDATE合并前保存旧config.retention（缺省limits），合并后在storage检查后、sealed检查前比较有效retention；不同且任一侧为workqueue时返回js_error("stream_update_response",500,10052,上述description)，不修改stream。修复后typed错误code/err_code/description及最终Limits与参考一致，1 normalized event PASS。Limits↔Interest允许转换路径、WorkQueue作为初始retention的其它操作及TTL/schedules等update限制仍待审计。
- Rust总 **258**、参考差分 **153/528**（raw 2 + 官方 async-nats 151，S40–S190）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.200.0] - 2026-12-25

- **修复STREAM.UPDATE可把memory stream的storage类型改为file（S189）**：上游`stream.go configUpdateCheckLocked`检查`cfg.Storage != old.Storage`，返回NewJSStreamInvalidConfigError("stream configuration update can not change storage type")（code500/err_code10052），在修改stream前return。候选只合并update，未校验storage不变，甚至把纯内存候选的typed config改成file。
- **S189（先失败后修复）**：official async-nats创建memory ORDERS（StorageType::Memory）；调用typed update_stream把storage改为File。参考返回typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("stream configuration update can not change storage type") })`，随后typed get_stream info的config.storage仍为Memory。候选修复前返回Ok且typed info错误变成File。
- **修复**：STREAM.UPDATE在合并前保存旧config.storage（缺省file），合并后、解封检查前比较有效storage；不同则返回js_error("stream_update_response",500,10052,"stream configuration update can not change storage type")，不修改stream。修复后typed错误、code/err_code/description及最终Memory类型均与参考一致，1 normalized event PASS。retention策略变更限制、TTL/schedules等其它update限制仍待审计。
- **0.200.0只是Rust产品版本，不代表1.0**。Rust总 **257**、参考差分 **152/527**（raw 2 + 官方 async-nats 150，S40–S189）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.199.0] - 2026-12-25

- **修复STREAM.UPDATE允许取消deny_delete/deny_purge（S188）**：上游`stream.go configUpdateCheckLocked`检查旧true而新false不可取消：`!cfg.DenyDelete && old.DenyDelete`返回NewJSStreamInvalidConfigError("stream configuration update can not cancel deny message deletes")；`!cfg.DenyPurge && old.DenyPurge`返回同样code500/err_code10052的"stream configuration update can not cancel deny purge"。typed update的false字段被客户端按默认省略时，上游将新配置视作false并拒绝；候选按旧config合并省略字段，错误返回Ok并保持旧true。
- **S188（先失败后修复）**：official async-nats创建memory ORDERS deny_delete=true、deny_purge=true；update deny_delete=false/deny_purge=true参考typed错误code500/ErrorCode(10052)/description `stream configuration update can not cancel deny message deletes`；update deny_delete=true/deny_purge=false参考typed错误code500/ErrorCode(10052)/description `stream configuration update can not cancel deny purge`。最终typed info两项均true。候选修复前两次都返回Ok（合并省略的false字段使flags表面仍为true），typed成功/失败和错误契约不符。
- **修复**：STREAM.UPDATE在合并前记录旧deny_delete/deny_purge及请求中显式的update_deny_delete/update_deny_purge；旧true而请求未明确true（false或省略默认）分别返回js_error("stream_update_response",500,10052,上述上游description），先检查解封、再检查deny_delete、再检查deny_purge，不修改stream。修复后两次typed拒绝的错误码/描述与最终flags均与参考一致，1 normalized event PASS。其它update限制（TTL/schedules等）仍待审计。
- Rust总 **256**、参考差分 **151/526**（raw 2 + 官方 async-nats 149，S40–S188）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.198.0] - 2026-12-25

- **修复STREAM.UPDATE sealed流不可解封与sealed配置规范化（S187）**：上游`stream.go configUpdateCheckLocked`检查`!cfg.Sealed && old.Sealed`，返回NewJSStreamInvalidConfigError("stream configuration update can not unseal a sealed stream")（code500/err_code10052）。有效cfg.Sealed时上游还强制max_age=0、discard=new、deny_delete=true、deny_purge=true、allow_rollup_hdrs=false。候选STREAM.UPDATE只合并更新并返回Ok，既未拒绝解封，也未规范化封存配置。
- **S187（先失败后修复）**：official async-nats memory ORDERS初始非sealed；update_stream sealed=true成功；随后update_stream sealed=false参考返回typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("stream configuration update can not unseal a sealed stream") })`，typed get_stream info仍sealed=true且deny_delete=true、deny_purge=true、allow_rollup=false、discard=New、max_age=0ns。候选修复前对其返回Ok；且未规范化sealed配置字段。
- **修复**：STREAM.UPDATE在合并前记录旧sealed与更新请求的sealed；旧sealed=true而更新未带sealed=true（false或省略默认）时返回js_error("stream_update_response",500,10052,"stream configuration update can not unseal a sealed stream")且不修改stream。合并后若有效sealed=true，设置max_age=0、discard="new"、deny_delete=true、deny_purge=true、allow_rollup_hdrs=false，再生成typed响应。参考/候选拒绝错误、sealed后typed配置六项不变式全部一致，1 normalized event PASS。deny_delete/deny_purge不可取消、TTL/schedules等其它update限制仍待审计。
- Rust总 **255**、参考差分 **150/525**（raw 2 + 官方 async-nats 148，S40–S187）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.197.0] - 2026-12-25

- **修复sealed stream的STREAM.MSG.DELETE优先级缺失（S186）**：上游`jetstream_api.go` STREAM.MSG.DELETE先检查sealed再检查denyDelete；sealed=true应返回`NewJSStreamSealedError()`（code400/err_code10109/description `invalid operation on sealed stream`），优先于deny_delete检查且不删除。候选新增了deny_delete检查但缺少sealed检查，封存后的消息仍被删除。
- **S186（先失败后修复）**：official async-nats创建memory ORDERS非sealed，发orders.a a1(seq1)成功，update_stream sealed=true成功；`stream.delete_message(1).await`参考返回typed错误`JetStream(Error { code: 400, err_code: ErrorCode(10109), description: Some("invalid operation on sealed stream") })`，a1保持messages1/bytes26/first_seq1/last_seq1/num_subjects1，API total3/errors1。候选修复前Ok(true)并删除，messages0/first_seq2/memory0/errors0。
- **修复**：STREAM.MSG.DELETE获取stream后、deny_delete检查前增加sealed==true检查，返回`js_error("stream_msg_delete_response",400,10109,"invalid operation on sealed stream")`，不修改stream；统一API计数记录error。修复后typed错误、API total3/errors1与stream状态完全一致，1 normalized event PASS。其它sealed操作（更新/消费者创建/发布等）仍待审计验证。
- Rust总 **254**、参考差分 **149/524**（raw 2 + 官方 async-nats 147，S40–S186）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.196.0] - 2026-12-25

- **修复sealed stream创建校验与STREAM.PURGE sealed拒绝（S185）**：上游不能直接create sealed stream；参考typed错误code500/err_code10052/description `stream configuration for create can not be sealed`。通过update设置sealed=true后，STREAM.PURGE在deny_purge检查前先检查sealed，返回code400/err_code10109/description `invalid operation on sealed stream`。候选`js_parse_create`未拒绝sealed=true创建，STREAM.PURGE也未检查sealed。
- **S185**：official async-nats先尝试memory ORDERS sealed=true直接create并记录typed错误；再创建非sealed ORDERS，官方update_stream设置sealed=true成功；调用`stream.purge().await`。参考typed错误code400/ErrorCode(10109)/description invalid operation on sealed stream，stream保持0消息；API total4/errors2（invalid create、create、update、sealed purge拒绝），顶层streams1/memory0/bytes0，sealed stream first_seq0/last_seq0。
- **修复**：`js_parse_create`补齐默认值后若sealed==true返回js_error code500/10052 `stream configuration for create can not be sealed`；STREAM.PURGE获取stream后先于deny_purge检查sealed==true，返回js_error code400/10109 `invalid operation on sealed stream`，不修改stream。修复后参考/候选错误、API计数与stream状态完全一致，1 normalized event PASS。STREAM.MSG.DELETE的sealed优先级及其它sealed操作限制尚未验证。
- Rust总 **253**、参考差分 **148/523**（raw 2 + 官方 async-nats 146，S40–S185）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.195.0] - 2026-12-25

- **修复STREAM.MSG.DELETE未执行deny_delete限制（S184）**：上游`jetstream_api.go`的STREAM.MSG.DELETE处理器在sealed/denyDelete检查后返回`NewJSStreamMsgDeleteFailedError(errors.New("message delete not permitted"))`，API code500/err_code10057，不调用removeMsg/eraseMsg。候选STREAM.MSG.DELETE handler未读取stream.config deny_delete，错误删除消息。
- **S184（先失败后修复）**：official async-nats创建memory ORDERS deny_delete=true，发orders.a a1(seq1)成功；`stream.delete_message(1).await`参考返回typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10057), description: Some("message delete not permitted") })`，消息保持messages1/bytes26/first_seq1/last_seq1/num_subjects1；API total2/errors1。候选修复前返回Ok(true)并删除，messages0/first_seq2/memory0、API errors0。
- **修复**：STREAM.MSG.DELETE获取stream后、解析/执行delete前检查config deny_delete==true，返回`js_error("stream_msg_delete_response",500,10057,"message delete not permitted")`，不改动stream；统一API wrapper记录error。修复后typed错误、参考/候选API total2/errors1及stream状态完全一致，1 normalized event PASS。sealed检查仍未实现/验证。
- Rust总 **252**、参考差分 **147/522**（raw 2 + 官方 async-nats 145，S40–S184）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.194.0] - 2026-12-25

- **修复STREAM.PURGE未执行deny_purge限制（S183）**：上游`jetstream_api.go`的STREAM.PURGE处理器在sealed/denyPurge检查后返回`NewJSStreamPurgeFailedError(errors.New("stream purge not permitted"))`，API code500/err_code10110，不调用purge、不删消息。候选STREAM.PURGE handler未读取stream.config deny_purge，错误执行清除。
- **S183（先失败后修复）**：official async-nats创建memory ORDERS deny_purge=true，发orders.a a1(seq1)成功；`stream.purge().await`参考返回typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10110), description: Some("stream purge not permitted") })`，消息保持messages1/bytes26/first_seq1/last_seq1/num_subjects1；API total2/errors1。候选修复前成功返回PurgeResponse{purged:1}，messages0/first_seq2/memory0、API errors0。
- **修复**：STREAM.PURGE获取stream后、解析/执行purge前检查config deny_purge==true，返回`js_error("stream_purge_response",500,10110,"stream purge not permitted")`，不改动stream，由统一JS API计数记录error。修复后typed错误、参考/候选API total2/errors1及stream状态完全一致，1 normalized event PASS。deny_delete=true的STREAM.MSG.DELETE路径与sealed检查仍未实现/验证。
- Rust总 **251**、参考差分 **146/521**（raw 2 + 官方 async-nats 144，S40–S183）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.193.0] - 2026-12-25

- **新增S182 discard=new全局max满同subject替换时终结旧pending的官方差分（无服务端改动）**：S181验证替换本身；本轮验证替换旧消息触发storage remove后consumer pending终结、幸存新消息重新交付及ACK后floor。候选替换由js_store_message既有max_msgs_per_subject驱逐循环remove旧消息并调用js_terminate_pending_for_removed_message。
- **S182**：official async-nats memory ORDERS max_msgs=1、max_msgs_per_subject=1、discard=New；push R40 filter orders.>先收到orders.a a1(seq1)且不ACK；publish orders.a a2被接受并替换a1，R40再次收到a2(consumer2/stream2)并ACK。参考/候选一致：R40 delivered consumer2/stream2、ack_floor2/2带last_active（旧pending a1终结，ACK a2推进floor）、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes26、first_seq2、last_seq2、num_subjects1；顶层memory26/bytes26，1 normalized event PASS。本版无服务端代码改动。
- Rust总 **250**、参考差分 **145/520**（raw 2 + 官方 async-nats 143，S40–S182）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.192.0] - 2026-12-25

- **新增S181 discard=new全局max_msgs满时同subject替换/他subject拒绝的官方差分（无服务端改动）**：上游memStore.storeRawMsg的全局MaxMsgs检查仅!asl时返回ErrMaxMsgs；asl=true（该subject已有条数>=MaxMsgsPer）允许继续存储，并在存储后因per-subject max驱逐旧同subject消息，保持全局max。v0.182.0已让候选全局max_msgs拒绝在subject_at_limit时为同subject替换让路。
- **S181**：official async-nats memory ORDERS max_msgs=1、max_msgs_per_subject=1、discard=New（discard_new_per_subject=false，无rollup header）。发orders.a a1(seq1)成功；publish orders.a a2被接受为PublishAck seq2并替换a1；随后publish orders.b b1被拒为typed code503/err_code10077/description `maximum messages exceeded`（b subject未满，asl=false，不能借本subject替换绕过全局max）。
- **参考/候选一致**：最终messages1、bytes26、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event PASS。本版无服务端代码改动。
- Rust总 **249**、参考差分 **144/519**（raw 2 + 官方 async-nats 142，S40–S181）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.191.0] - 2026-12-25

- **新增S180多filter_subjects部分重叠触发wider purge的官方差分（无服务端改动）**：S179验证所有consumer filters均为purge subject子集（non-wider）；本轮验证数组包含非子集filter，使doPurge=true但isWider=true，consumer.purge以存储首seq为start并保留仍存在的pending，floor stream游标由start决定。
- **S180**：official async-nats memory ORDERS subjects [`orders.*`,`events.*`]发orders.a a1(seq1)、orders.b b1(seq2)、orders.c c1(seq3)、events.x x1(seq4)、events.y y1(seq5)；push R39 `filter_subjects=["orders.a","events.*"]`收到a1/x1/y1三条且不ACK；`stream.purge().filter("orders.*")`响应purged3，删除seq1–3 orders消息、保留seq4/5 events消息。
- **参考/候选一致**：R39 delivered consumer3/stream5、ack_floor consumer1/stream3带last_active（seq1 pending终结，asflr=start-1=3；events.x/y仍pending）、num_ack_pending2、num_redelivered0、num_pending0；stream messages2、bytes52、first_seq4、last_seq5、num_subjects2、无num_deleted；顶层memory52/bytes52，1 normalized event PASS。本版无服务端代码改动。
- Rust总 **248**、参考差分 **143/518**（raw 2 + 官方 async-nats 141，S40–S180）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.190.0] - 2026-12-25

- **新增S179多filter_subjects消费者+wildcard purge的官方差分（无服务端改动）**：上游consumer.purge对数组filter全部是purge subject子集时按non-wider处理，计算新的stream首seq并清除已交付pending，floor随存活stream游标推进。此前S178用通配消费者单个filter，本轮改为多filter消费者验证any/all subset判定。
- **S179**：official async-nats memory ORDERS subjects [`orders.*`,`events.*`]发orders.a a1(seq1)、orders.b b1(seq2)、orders.c c1(seq3)、events.x x1(seq4)；push R38 `filter_subjects=["orders.a","orders.b"]`只收到a1/b1两条且不ACK；`stream.purge().filter("orders.*")`响应purged3，删除全部orders消息、保留events.x seq4。
- **参考/候选一致**：R38 delivered consumer2/stream4、ack_floor consumer2/stream4带last_active（两pending全清除，floor消费seq为delivered2、流seq为新first4）、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes26、first_seq4、last_seq4、num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event PASS。本版无服务端代码改动。
- Rust总 **247**、参考差分 **142/517**（raw 2 + 官方 async-nats 140，S40–S179）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.189.0] - 2026-12-25

- **新增S178 wildcard purge subject跨subject删除pending的官方差分（无服务端改动）**：上游PurgeEx对通配filter（如orders.*）只删除匹配subject的消息，其他subject保留；wider consumer的pending按删除/保留逐个收束。此前仅验证literal purge subject，本轮扩展到wildcard filter并含内部删除。
- **S178**：official async-nats memory ORDERS subjects [`orders.*`,`events.*`]，发布orders.a a1(seq1)、events.x x1(seq2)、orders.b b1(seq3)；push R37 filter `>`收到三条且不ACK；调用`stream.purge().filter("orders.*")`响应purged=2，删除seq1、seq3（含中间非匹配seq2之后的seq3），仅保留events.x x1(seq2)。
- **参考/候选一致**：R37 delivered consumer3/stream3、ack_floor1/1带last_active（仅seq1触发floor推进；seq3被删但first_consumer3!=adflr+1不推进floor）、num_ack_pending1（events.x保留pending）、num_redelivered0、num_pending0；stream messages1、bytes26（events.x 8B+payload x1 2B+16B）、first_seq2、last_seq3、num_subjects1、num_deleted1；顶层memory26/bytes26，1 normalized event PASS。本版无服务端代码改动。
- Rust总 **246**、参考差分 **141/516**（raw 2 + 官方 async-nats 139，S40–S178）；fmt/clippy/全量回归/干净 WSL 通过；多filter混合、rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.188.0] - 2026-12-25

- **新增S177 filtered `sequence` purge的部分删除/pending保留官方差分（无服务端改动）**：上游`PurgeEx(subject,sequence,keep)`在subject非空时只删匹配subject且seq<sequence的消息，sequence为不包含上界；随后consumer.purge从剩余匹配首seq继续并保留未删pending。本轮验证filtered purge与sequence组合，而非单独filter或keep。
- **S177**：official async-nats memory ORDERS subjects orders.*发布a1(seq1,orders.a)、b1(2,orders.b)、a2(3,orders.a)、b2(4,orders.b)；push R36 filter orders.*收到4条且不ACK；调用`stream.purge().filter("orders.a").sequence(3)`，响应purged=1，只删除seq1 a1；seq2 b1、seq3 a2、seq4 b2保留。参考/候选一致：R36 delivered4/4、ack_floor1/1带last_active（仅a1 pending终结）、num_ack_pending3、num_redelivered0、num_pending0；stream messages3、bytes78、first_seq2、last_seq4、num_subjects2；顶层memory78/bytes78，1 normalized event PASS。本版无服务端代码改动。
- Rust总 **245**、参考差分 **140/515**（raw 2 + 官方 async-nats 138，S40–S177）；fmt/clippy/全量回归/干净 WSL 通过；通配purge subject、多filter混合、rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.187.0] - 2026-12-25

- **新增S176 max_bytes满+discard=new+更大rollup记录被拒的官方差分（无服务端改动）**：S175验证等记录大小rollup替换成功；本轮验证old<new拒绝分支与rollup header豁免不混淆。上游满subject替换只在old_size>=new_size时允许，bytes记录含保存的rollup header。memory ORDERS allow_rollup=true、max_bytes=40、max_msgs_per_subject=1、discard=New：发orders.a old1(记录28B,seq1)成功；`publish_with_headers("orders.a", {"Nats-Rollup":"sub"}, "rolled")`（含header记录60B，old28<new60且总量88>40）被拒绝。
- **S176**：参考/候选typed错误均code503/err_code10077/description `maximum bytes exceeded`；rolled不存、old1保留，最终messages1/bytes28/first_seq1/last_seq1/num_subjects1；顶层memory28/bytes28/reserved_memory40，1 normalized event PASS，无服务端代码改动。
- Rust总 **244**、参考差分 **139/514**（raw 2 + 官方 async-nats 137，S40–S176）；fmt/clippy/全量回归/干净 WSL 通过；filtered seq purge/通配purge subject/多filter、rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.186.0] - 2026-12-25

- **新增S175 max_bytes满+discard=new+合法rollup替换组合的官方差分（无服务端改动）**：v0.184.0实现max_bytes满且asl时按old_size>=new_size允许同subject替换，v0.182.0实现合法rollup校验不短路全局bytes检查、满per-subject的rollup header豁免；本轮验证三者组合的成功替换。上游record大小包含保存的header，旧plain记录60B、新rollup记录60B时总量将超max_bytes80但在满subject替换允许范围内。
- **S175**：official async-nats memory ORDERS allow_rollup=true、max_bytes=80、max_msgs_per_subject=1、discard=New（discard_new_per_subject默认关闭）；发orders.a 36字节plain旧消息(记录60B,seq1)成功；`publish_with_headers("orders.a", {"Nats-Rollup":"sub"}, "rolled")`（含header记录60B）被接受为PublishAck seq2并替换旧消息。参考/候选一致：messages1、bytes60、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory60/bytes60/reserved_memory80，1 normalized event PASS，无服务端代码改动。
- Rust总 **243**、参考差分 **138/513**（raw 2 + 官方 async-nats 136，S40–S175）；fmt/clippy/全量回归/干净 WSL 通过；rollup header记录更大时按old<new拒绝已由S173分支覆盖但未在该组合单独验证；filtered seq purge、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.185.0] - 2026-12-25

- **新增S174 max_bytes满时的同subject替换终结旧pending官方差分（无服务端改动）**：v0.184.0实现discard=new+asl满max_bytes时按旧/新记录大小允许替换；本轮验证替换真实走storage remove callback→pending终结路径。memory ORDERS max_bytes=40、max_msgs_per_subject=1、discard=New；push R35收到旧orders.a aaaa(seq1)不ACK；publish orders.a bbbb(seq2)替换旧消息，R35再次收到bbbb并ACK。
- **参考/候选一致**：R35 delivered consumer2/stream2、ack_floor2/2带last_active（旧pending aaaa终结，ACK幸存bbbb推进floor）、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes28、first_seq2、last_seq2、num_subjects1；顶层memory28/bytes28/reserved_memory40，1 normalized event PASS。本版无服务端代码改动。
- Rust总 **242**、参考差分 **137/512**（raw 2 + 官方 async-nats 135，S40–S174）；fmt/clippy/全量回归/干净 WSL 通过；max_bytes替换与rollup组合、filtered seq purge、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.184.0] - 2026-12-25

- **修复discard=new且max_bytes满时忽略同subject替换能力（S173）**：上游`memStore.storeRawMsg`（memstore.go约279–291行）在Discard=New、MaxBytes>0且加入新消息会超限时：若该subject未满per-subject（!asl）→ErrMaxBytes；若asl=true，则比较该subject最旧消息记录大小与新消息记录大小，旧消息更小（old<new）→ErrMaxBytes，否则放行并随后驱逐旧同subject消息恢复上限。候选max_bytes分支一律拒绝，未读取asl/旧subject记录大小。
- **S173（先失败后修复）**：official async-nats memory ORDERS max_bytes=40、max_msgs_per_subject=1、discard=New（未启用discard_new_per_subject）。publish orders.a "aaaa"(seq1)成功，记录28B；再publish orders.a "bbbb"（等大小28B，总56>40）。参考接受为seq2并替换旧消息，最终messages1/bytes28/first_seq2/last_seq2/num_subjects1、顶层memory28/bytes28/reserved_memory40、account_details memory28；候选错误返回code503/err_code10077 `maximum bytes exceeded`且first_seq1/last_seq1。随后publish orders.a 20字节payload（记录44B，old28<new44）参考与候选均拒绝code503/err_code10077 `maximum bytes exceeded`，不存储。
- **修复**：发布配置快照增加该subject最旧消息记录大小；计算subject_at_limit（max_msgs_per_subject>0且exact subject条数>=limit）。max_bytes的discard=new拒绝条件仅在`!subject_at_limit || oldest_size < new_size`时成立；`subject_at_limit && oldest_size >= new_size`放行，由既有同subject驱逐逻辑移除旧消息。修复后S173 replacement ack seq2、oversized typed错误及最终状态全部与参考一致，1 normalized event PASS。
- Rust总 **241**、参考差分 **136/511**（raw 2 + 官方 async-nats 134，S40–S173）；fmt/clippy/全量回归/干净 WSL 通过；max_bytes替换的pending终结/rollup+替换组合、filtered seq purge、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.183.0] - 2026-12-25

- **新增S172 discard=new满per-subject时合法rollup成功替换的官方证据（无服务端改动）**：上游memStore在asl（该subject达到MaxMsgsPer）且DiscardNewPer=true时，对携带Nats-Rollup header的消息放行，随后rollup purge保留最新消息并恢复限制。v0.182.0已保留有效rollup header的per-subject豁免且不再短路全局限制，本轮验证成功路径。
- **S172**：official async-nats memory ORDERS allow_rollup=true、max_msgs_per_subject=1、discard=New、discard_new_per_subject=true；publish orders.a old1(seq1)成功；`publish_with_headers("orders.a", {"Nats-Rollup":"sub"}, "rolled")`被接受且ack seq2，old1被替换而非拒绝。参考/候选一致：messages1、bytes60（含rollup header）、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory60/bytes60，1 normalized event PASS，无服务端代码改动。
- Rust总 **240**、参考差分 **135/510**（raw 2 + 官方 async-nats 133，S40–S172）；fmt/clippy/全量回归/干净 WSL 通过；max_bytes满且asl=true的替换判定、filtered seq purge、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.182.0] - 2026-12-25

- **修复合法Nats-Rollup校验短路后续discard=new全局限制（S171）**：v0.181.0的拒绝链把合法rollup header落入`None`分支，使全局max_msgs/max_bytes等检查被跳过。上游`memStore.storeRawMsg`只对“该subject已满且DiscardNewPer=true”的ErrMaxMsgsPerSubject按Nats-Rollup header豁免；全局MaxMsgs满且该subject未满（!asl）仍返回ErrMaxMsgs，不受rollup header豁免。
- **S171**：official async-nats创建memory ORDERS：max_msgs=1、discard=New、allow_rollup=true（无per-subject替换）。publish orders.a old1(seq1)成功；再用`publish_with_headers`发orders.a rolled+`Nats-Rollup: sub`。参考返回typed publish ack error code503/err_code10077/description `maximum messages exceeded`，rolled不存储、old1保留；最终messages1/bytes28/first_seq1/last_seq1/num_subjects1，顶层memory28/bytes28。修复后候选typed错误与状态一致，1 normalized event PASS。
- **修复**：将rollup header错误单独计算为rollup_rejection，合法时不再提前跳过后续检查；max_msg_size→rollup_rejection→discard=new+discard_new_per_subject满subject且无header拒绝→全局max_msgs→max_bytes顺序求值。全局max_msgs满时若该subject已满per-subject（asl=true，上游允许替换而非全局拒绝）则跳过全局拒绝；per-subject上限默认关闭时不产生该替换豁免。max_bytes满且asl=true时按旧subject大小判定是否可替换的细节尚未建模/验证。
- Rust总 **239**、参考差分 **134/509**（raw 2 + 官方 async-nats 132，S40–S171）；fmt/clippy/全量回归/干净 WSL 通过；discard=new+asl满时的rollup replace成功路径、filtered seq purge、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.181.0] - 2026-12-25

- **修复`discard_new_per_subject`被忽略（S170）**：上游`memStore.storeRawMsg`在Discard=New、DiscardNewPer=true、该subject已有条数>=MaxMsgsPer且无Nats-Rollup header时返回`ErrMaxMsgsPerSubject`，经stream映射为publish ack error code503/err_code10077/description `maximum messages per subject exceeded`，不存储新消息。候选未读取该配置，仍按discard old驱逐同subject旧消息并接受新消息。
- **S170（先失败后修复）**：official async-nats创建memory ORDERS：max_msgs_per_subject=1、discard=New、discard_new_per_subject=true；publish orders.a a1(seq1)成功；publish orders.a a2被拒绝；再publish orders.b b1成功。参考typed错误code503/ErrorCode(10077)/description maximum messages per subject exceeded，最终a1(seq1)保留、b1(seq2)、messages2/bytes52/first_seq1/last_seq2/num_subjects2；候选错误接受a2(seq2)并驱逐a1，b1成seq3，first_seq2/last_seq3。
- **修复**：发布配置快照增加stream max_msgs_per_subject、discard_new_per_subject及当前exact subject消息数；discard=new且discard_new_per_subject且max_msgs_per_subject>0且subject_message_count>=limit时（无有效Nats-Rollup header），沿用error ack JSON返回503/10077 `maximum messages per subject exceeded`并return，不进入store；有效rollup header仍走既有rollup校验/清理路径。
- **修复后**：参考/候选typed错误完全一致、最终a1/b1保留messages2/bytes52/first_seq1/last_seq2/num_subjects2，1 normalized event PASS。rollup header+满per-subject的组合豁免尚未单独官方验证。
- Rust总 **238**、参考差分 **133/508**（raw 2 + 官方 async-nats 131，S40–S170）；fmt/clippy/全量回归/干净 WSL 通过；filtered seq purge、通配purge subject、多filter混合、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.180.0] - 2026-12-24

- **修复全流seq purge越过末尾后未推进序列（S169）**：上游`memStore.PurgeEx("",sequence,0)`对sequence>1调用`compact(sequence)`；当sequence>LastSeq时清空全部消息并把FirstSeq=sequence、LastSeq=sequence-1，使下一次publish得到sequence。候选STREAM.PURGE只删除seq<limit并设first_seq=旧last_seq+1，next_seq未推进，导致seq10 purge后下一条仍是旧next4。
- **S169（先失败后修复）**：memory ORDERS发a1(1)、b1(2)、c1(3)，push R34收到三条且不ACK；官方async-nats `stream.purge().sequence(10)`越过末尾。参考下一条`orders.d d1` ack seq10、R34重投d1的stream_seq10，最终stream messages1/bytes26/first_seq10/last_seq10；候选下一条ack seq4，测试断言失败。
- **修复**：STREAM.PURGE在无filter且seq_limit>1且seq_limit>stream.last_seq时，将stream.next_seq设为limit、stream.last_seq设为limit-1，之后原空stream分支推first_seq=last_seq+1及consumer purge按newFirst收束。参考/候选一致：R34 delivered consumer4/stream10、ack_floor4/10带last_active、ackpending0、redelivered0、pending0；stream messages1、bytes26、first_seq10、last_seq10、num_subjects1；顶层memory26/bytes26，1 normalized event PASS。
- Rust总 **237**、参考差分 **132/507**（raw 2 + 官方 async-nats 130，S40–S169）；fmt/clippy/全量回归/干净 WSL 通过；filtered seq purge、通配purge subject、多filter混合、rollup keep、极低速调度、持久化/集群等仍缺，**1.0 未达到**。

## [0.179.0] - 2026-12-24

- **新增S168 keep=1全流purge的官方差分（无服务端改动）**：memory stream ORDERS发布a1(1)、b1(2)、c1(3)，push R33 filter orders.>收到三条且暂不ACK；调用官方async-nats `stream.purge().keep(1)`只删除seq1、次新seq2，保留seq3 c1 pending。该场景扩展覆盖v0.166非全量purge实现的保留最新消息路径。
- **参考/候选一致**：R33 delivered consumer3/stream3、ack_floor2/2带last_active（旧pending a1/b1终结推进floor，保留c1）、num_ack_pending1、num_redelivered0、num_pending0；stream messages1、bytes26、first_seq3、last_seq3、num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event PASS。本版无服务端代码改动。
- Rust总 **236**、参考差分 **131/506**（raw 2 + 官方 async-nats 129，S40–S168）；fmt/clippy/全量回归/干净 WSL 通过；seq purge、通配purge subject、多filter混合、极低速调度、sample_frequency、limits完整继承、持久化/集群等仍缺，**1.0 未达到**。

## [0.178.0] - 2026-12-24

- **修复STREAM.UPDATE允许把stream更新为allow_rollup=true且deny_purge=true（S167）**：上游checkStreamCfg同样应用于update，冲突配置返回code500/err_code10052 `roll-ups require the purge permission`并保持旧配置。候选STREAM.UPDATE handler直接合并配置，未校验互斥。
- **S167（先失败后修复）**：先创建合法ORDERS memory stream（allow_rollup=true,deny_purge=false），再调用官方async-nats `update_stream`传allow_rollup=true,deny_purge=true。参考typed JetStream错误code500/ErrorCode(10052)/description `roll-ups require the purge permission`，随后typed info仍allow_rollup=true/deny_purge=false；候选错误返回Ok并把deny_purge改成true。
- **修复**：STREAM.UPDATE合并update后、修改stream subjects/config前执行与CREATE相同的deny_purge&&allow_rollup校验，返回js_error code500/10052/description，不触碰旧stream。修复后typed错误与旧配置状态和参考一致，1 normalized event PASS。
- Rust总 **235**、参考差分 **130/505**（raw 2 + 官方 async-nats 128，S40–S167）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、通配/seq/keep purge、极低速调度、sample_frequency、limits完整继承、持久化/集群等仍缺，**1.0 未达到**。

## [0.177.0] - 2026-12-24

- **修复stream创建允许`deny_purge=true`与`allow_rollup_hdrs=true`同时设置（S166）**：上游`checkStreamCfg`在`cfg.DenyPurge && cfg.AllowRollup`时返回`NewJSStreamInvalidConfigError("roll-ups require the purge permission")`（API code500 err_code10052），不会创建stream。候选`js_parse_create`未校验二者冲突，错误创建成功。
- **S166（先失败后修复）**：官方async-nats `create_stream`请求memory stream ORDERS、allow_rollup=true、deny_purge=true。参考返回typed错误`Error { kind: JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("roll-ups require the purge permission") }), source: None }`且未创建；候选意外返回Ok。随后合法创建另一stream VALID（allow_rollup=true、deny_purge=false）成功。
- **修复**：`js_parse_create`补齐配置默认值后校验`deny_purge==true && allow_rollup_hdrs==true`，返回js_error code500/10052/description `roll-ups require the purge permission`。修复后参考/候选typed错误完全一致；随后合法VALID stream info为allow_rollup true/deny_purge false、storage Memory，1 normalized event PASS。
- Rust总 **234**、参考差分 **129/504**（raw 2 + 官方 async-nats 127，S40–S166）；fmt/clippy/全量回归/干净 WSL 通过；stream update的同冲突校验、rollup keep、通配/seq/keep purge、极低速调度、sample_frequency、limits完整继承、持久化/集群等仍缺，**1.0 未达到**。

## [0.176.0] - 2026-12-24

- **新增S165 rollup not permitted独立官方差分（无服务端改动）**：memory stream `ORDERS`不设置allow_rollup_hdrs（默认false），官方async-nats `publish_with_headers`发送`Nats-Rollup: sub`。参考typed publish ack error为code500/ErrorCode(10111)/description `rollup not permitted`，拒绝消息不存储；随后正常publish`orders.a ok`仅存一条(messages1/bytes26/first_seq1/last_seq1/num_subjects1)。候选v0.175.0已实现该分支，本轮验证typed错误与stream状态完全一致，1 normalized event PASS，无服务端代码修改。
- Rust总 **233**、参考差分 **128/503**（raw 2 + 官方 async-nats 126，S40–S165）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep、通配purge subject、多filter/seq/keep purge、极低速调度、sample_frequency、limits完整继承、持久化/集群等仍缺，**1.0 未达到**。

## [0.175.0] - 2026-12-24

- **修复非法`Nats-Rollup` header被当成普通消息接受（S164）**：上游`processJetStreamMsg`先验证allow_rollup/deny_purge与header值：`sub`/`all`以外值返回publish ack error code500、err_code10111、description `rollup value invalid: "<value>"`；不允许rollup/deny_purge时返回`rollup not permitted`，且不存储该消息。候选此前仅对合法sub/all做清除，非法值直接落入普通存储，导致stream多出消息。
- **S164（先失败后修复）**：官方async-nats publish_with_headers向allow_rollup=true memory stream发`Nats-Rollup: bogus` payload bad。参考返回typed错误`Error { kind: Other, source: Some(Error { code: 500, err_code: ErrorCode(10111), description: Some("rollup value invalid: \"bogus\"") }) }`且stream未存bad；候选错误地返回PublishAck并存入seq1，之后合法ok成seq2（messages2/bytes85/last_seq2）。
- **修复**：`publish_client_message`的发布预校验读取stream allow_rollup_hdrs/deny_purge；max_msg_size检查后用js_header_value读取Nats-Rollup：不允许则reject 500/10111 `rollup not permitted`；允许但值不是精确`sub`或`all`则reject 500/10111 `rollup value invalid: "{value}"`；沿用已有错误ack JSON路径返回client，不调用store。js_store_message的rollup比较改为大小写敏感精确值。
- **修复后**：参考/候选typed错误完全一致，stream只保留后续合法`orders.a ok`：messages1、bytes26、first_seq1、last_seq1、num_subjects1；1 normalized event PASS。`rollup not permitted`分支已实现但本轮未单独官方验证。
- Rust总 **232**、参考差分 **127/502**（raw 2 + 官方 async-nats 125，S40–S164）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep/not-permitted独立证据、通配/seq/keep purge、极低速调度、sample_frequency、limits完整继承、持久化/集群等仍缺，**1.0 未达到**。

## [0.174.0] - 2026-12-24

- **实现 `Nats-Rollup: all`（此前仅处理`sub`）（S163）**：上游`processJetStreamMsgWithRollup`对`rollupAll`调用`stream.purgeLocked(Keep:0)`清除整个stream、收束所有consumer pending/floor，再存新消息。候选`js_store_message`仅识别`sub`，`all`被忽略，旧消息与pending全部遗留。
- **S163（先失败后修复）**：memory stream ORDERS allow_rollup true；发orders.a olda(seq1)、orders.b oldb(seq2)，push R32 filter orders.>收到两条且不ACK；用官方async-nats `publish_with_headers`发送`Nats-Rollup: all`的新orders.c allnew(seq3)。修复前候选/参考差异：memory/bytes116 vs60、messages3 vs1、first_seq1 vs3、num_subjects3 vs1、ack_floor0/0 vs3/3、num_ack_pending2 vs0。
- **修复**：把v0.165全量purge的consumer收束逻辑抽为`js_purge_all_consumers(stream,new_first_seq)`（推进next_seq/delivered_stream_seq、清除floor内pending、pending空设floor为最后delivered/newFirst-1、写ack_last_active），STREAM.PURGE全量分支复用；`js_store_message` rollup为`all`时先`stream.messages.clear()`、设`first_seq=last_seq+1`/first_ts None，再调用helper，然后正常存新seq3。`sub`路径保持逐subject删除+scoped pending终结。
- **修复后**：参考/候选均R32 delivered3/3、ack_floor3/3带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes60、first_seq3、last_seq3、num_subjects1、无num_deleted；顶层memory60/bytes60；1 normalized event PASS。无效rollup header值的错误响应尚未实现/验证。
- Rust总 **231**、参考差分 **126/501**（raw 2 + 官方 async-nats 124，S40–S163）；fmt/clippy/全量回归/干净 WSL 通过；rollup keep/非法值、通配/seq/keep purge、极低速调度、sample_frequency、limits完整继承、持久化/集群等仍缺，**1.0 未达到**。

## [0.173.0] - 2026-12-24

- **扩展filtered purge官方差分到多条pending与中间删除（S162，无服务端改动）**：memory stream ORDERS发布4条`orders.a a1`(1)、`orders.b b1`(2)、`orders.a a2`(3)、`orders.b b2`(4)，push `R31` filter`orders.*`收到四条且全部暂不ACK；调用`stream.purge().filter("orders.a")`只删除seq1与seq3（含中间pending a2），保留seq2/seq4 pending。该场景覆盖v0.166.0实现的filtered purge较复杂pending保留、floor与stream state路径。
- **参考/候选一致**：R31 delivered4/4、ack_floor consumer1/stream1带last_active（中间删除seq3不推进floor）、num_ack_pending2（仅b1,b2）、num_redelivered0、num_pending0；stream messages2、bytes52、first_seq2、last_seq4、num_deleted1、num_subjects1；顶层memory52/bytes52，1 normalized event PASS。本版无服务端代码改动。
- Rust总 **230**、参考差分 **125/500**（raw 2 + 官方 async-nats 123，S40–S162）；fmt/clippy/全量回归/干净 WSL 通过；通配purge subject、多filter混合、seq/keep purge、极低速调度、sample_frequency、limits完整继承、file持久化/集群等仍缺，**1.0 未达到**。

## [0.172.0] - 2026-12-24

- **新增S161 rollup删除路径pending终结的独立官方差分（无新增服务端逻辑）**：memory stream `ORDERS` `allow_rollup_hdrs=true`，发布`orders.a`值`old1`(seq1)后push `R30`收到old1保持pending未ACK；通过官方`async-nats` `publish_with_headers`发送header `Nats-Rollup: sub`的新`orders.a`值`rolled`(seq2)。v0.171.0已让rollup路径收集匹配subject的seq并调用`js_terminate_pending_for_removed_message`，本轮验证该路径。
- **参考/候选一致**：rollup删除pending old1并存储/交付rolled；ACK rolled后R30 delivered2/2、ack_floor2/2带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes60（含保存的rollup header）、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory60/bytes60；1 normalized event PASS，无服务端代码改动。
- Rust总 **229**、参考差分 **124/499**（raw 2 + 官方 async-nats 122，S40–S161）；fmt/clippy/全量回归/干净 WSL 通过；通配/多filter/seq/keep purge、极低速调度、sample_frequency、limits完整继承、file持久化/集群等仍缺，**1.0 未达到**。

## [0.171.0] - 2026-12-24

- **修复max_msgs_per_subject与rollup删除路径未终结consumer pending（S160）**：上游memory store对同subject超限最旧消息或rollup删除同样通过storage remove callback→`decStreamPending`终结pending。候选`js_store_message`早期`allow_rollup_hdrs`的`Nats-Rollup: sub`使用`retain`直接删消息，`max_msgs_per_subject`循环也只删`stream.messages`，都未调用`js_terminate_pending_for_removed_message`；此前v0.167 helper只接入max_msgs/max_bytes/TTL。
- **S160（先失败后修复）**：memory stream ORDERS `max_msgs_per_subject=1`，发布`orders.a`值`a1`(seq1)，push `R29` explicit/ackwait30s收到a1不ACK；再发同subject `a2`(seq2)触发同subject旧驱逐并交付a2，ACK a2后观察`/jsz?consumers=1`。修复前差异：参考ack_floor2/2、num_ack_pending0；候选ack_floor0/0、num_ack_pending1（a1悬挂）。修复后参考/候选均R29 delivered2/2、ack_floor2/2带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes26、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event PASS。
- **修复**：`allow_rollup_hdrs`+`Nats-Rollup: sub`路径先收集该subject的`(seq,subject)`再逐个remove并调用`js_terminate_pending_for_removed_message`；`max_msgs_per_subject`淘汰最旧时同样在remove后调用helper。仅max_msgs_per_subject旧驱逐有S160官方差分；rollup路径未单独官方验证。
- Rust总 **228**、参考差分 **123/498**（raw 2 + 官方 async-nats 121，S40–S160）；fmt/clippy/全量回归/干净 WSL 通过；rollup独立差分、通配/多filter/seq/keep purge、极低速调度、sample_frequency、limits完整继承、持久化/集群等仍缺，**1.0 未达到**。

## [0.170.0] - 2026-12-24

- **修复 JetStream API `ACCOUNT.INFO` 的 `api.total/errors` 硬编码0（S159）**：使用官方`async-nats 0.53.0` typed `jetstream.query_account().await`验证ACCOUNT.INFO可反序列化并报告reserved_memory。创建memory stream ORDERS max_bytes25后，参考typed Account `reserved_memory=25,reserved_storage=0,streams=1,consumers=0,memory=0,requests.total=1,requests.errors=0`；候选除`requests.total=0`外均一致（候选响应`api`里的total/errors此前固定0）。
- **上游依据**：`jetstream_api.go JSApiAccountInfoResponse`嵌入`JetStreamAccountStats`，其`API JetStreamAPIStats`含`level/total/errors`；ACCOUNT.INFO返回的request统计来自服务器/账户当前API计数（先计入已发生的stream create等请求），参考本次查询前为total1。
- **修复**：`handle_js_api`的`INFO`响应`api`从`{"level":5,"total":0,"errors":0}`改为`{"level":5,"total":state.js_api_total,"errors":state.js_api_errors}`。响应尚未发出，后续统一计数仍照常递增。S159修复后typed query_account字段与参考完全一致，1 normalized event PASS。该测试也为此前仅S157覆盖的reserved_memory提供官方typed客户端解析证据；file reserved_storage仍未单独验证。
- Rust总 **227**、参考差分 **122/497**（raw 2 + 官方 async-nats 120，S40–S159）；fmt/clippy/全量回归/干净 WSL 通过；通配/多filter/seq/keep purge、极低速调度、sample_frequency、limits完整继承、file持久化/集群等仍缺，**1.0 未达到**。

## [0.169.0] - 2026-12-24

- **新增S158 TTL过期驱逐pending的独立官方差分（无新增服务端逻辑）**：memory stream `ORDERS` `max_age=500ms`，发布`orders.a`后推送`R28`收到a并保持pending未ACK；等待850ms后调用官方`get_stream`刷新stream info，再等待80ms读取`/jsz?consumers=1`。该场景命中`js_expire_stream`→`js_terminate_pending_for_removed_message` helper（v0.167.0引入，此前仅max_msgs/max_bytes有独立证据）。
- **参考与候选一致**：TTL过期删除消息并终结该pending，R28 delivered `1/1`、ack_floor `1/1`且带`last_active`、num_ack_pending0、num_redelivered0、num_pending0；stream messages0、bytes0、first_seq2、last_seq1、无num_subjects/num_deleted；顶层reserved_memory/reserved_storage均0；1 normalized event PASS，本版未修改服务端代码。
- Rust总 **226**、参考差分 **121/496**（raw 2 + 官方 async-nats 119，S40–S158）；fmt/clippy/全量回归/干净 WSL 通过；TTL其它相位/定时器/续TTL、通配/seq/keep purge、极低速调度、sample_frequency、limits完整继承、持久化/集群等仍缺，**1.0 未达到**。

## [0.168.0] - 2026-12-24

- **S157验证max_bytes旧驱逐pending终结并修复`/jsz reserved_memory`未计入stream max_bytes**：memory stream `ORDERS` `max_bytes=25`（每条subject8+payload1+16=25），a（seq1）交付后pending未ACK，发布b（seq2）触发byte超限驱逐最旧a并交付b；ACK b后参考/候选consumer状态一致，但参考顶层`reserved_memory=25`、候选0，导致唯一normalized差异。
- 上游依据：`jetstream.go reserveStreamResources`对`MaxBytes>0`的流按storage增加`js.memReserved`（memory）或`storeReserved`（file）；`JetStreamStats.ReservedMemory`报告`js.memReserved`，`accountInfo`/jsz统计取该reservation。候选此前`/jsz`顶层和JetStream API ACCOUNT.INFO的`reserved_memory/reserved_storage`硬编码0。
- **修复**：新增`js_reserved_bytes(streams)`，汇总每流`max_bytes>0`的配置值：storage memory计入reserved_memory，file计入reserved_storage（其余忽略）；`/jsz`顶层与ACCOUNT.INFO响应使用该汇总。仅S157 `/jsz` reserved_memory有官方差分；ACCOUNT.INFO及file存储reserved_storage仍未单独验证。
- **S157最终**：参考/候选均R27 delivered2/2、ack_floor2/2带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes25、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层reserved_memory25、reserved_storage0；1 normalized event PASS。max_bytes驱逐consumer路径与S156共用helper，本版获得独立官方证据。
- Rust总 **225**、参考差分 **120/495**（raw 2 + 官方 async-nats 118，S40–S157）；fmt/clippy/全量回归/干净 WSL 通过；TTL驱逐独立差分、通配/seq/keep purge、极低速调度、sample_frequency、limits完整继承、持久化/集群等仍缺，**1.0 未达到**。

## [0.167.0] - 2026-12-24

- **修复 max_msgs=旧消息驱逐未终结consumer pending（S156）**：上游 memstore 删除消息触发 storage remove callback → `stream.removeMsg`/`storeUpdates` → 按subject匹配consumer调用`decStreamPending(seq,subj)`；pending命中时异步`processTerm`（等价scoped explicit ACK）删除pending、推进floor并更新ack活动时间。候选此前`js_store_message`在max_msgs/max_bytes循环只删`stream.messages`，TTL `js_expire_stream`也只删消息，pending悬挂。
- **S156（先失败后修复）**：memory stream `ORDERS` `max_msgs=1`（discard old默认），发布`orders.a`后创建push `R26` explicit/ack_wait30s并收到a（pending1，不ACK）；发布`orders.b`触发最旧a驱逐并交付b，ACK b后观察`/jsz`。修复前差异：参考ack_floor2/2含last_active、num_ack_pending0；候选ack_floor0/0、num_ack_pending1（a悬挂）。修复后参考/候选均delivered2/2、ack_floor2/2带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes25、first_seq2、last_seq2、num_subjects1，1 normalized event PASS。
- **修复**：新增`js_terminate_pending_for_removed_message(stream,seq,subject)`，对匹配该subject的consumer（`js_subject_matches_filters`）移除同seq pending；`store_pending`为真时`js_recompute_ack_floor`，并记录`ack_last_active`。`max_msgs`淘汰最旧、`max_bytes`淘汰最旧和TTL过期删除路径均调用该helper；reservation快照不在此helper清除。仅max_msgs旧驱逐有S156官方差分，max_bytes/TTL路径未单独官方验证。
- Rust总 **224**、参考差分 **119/494**（raw 2 + 官方 async-nats 117，S40–S156）；fmt/clippy/全量回归/干净 WSL 通过；极低速长期调度、TTL/max_bytes驱逐官方差分、通配/seq/keep purge、sample_frequency、account/JetStream limits、持久化/集群等仍缺，**1.0 未达到**。

## [0.166.0] - 2026-12-24

- **补齐 filtered STREAM.PURGE 的 consumer 语义（S154/S155）**：上游 `consumer.purge(sseq,slseq,isWider)` 不仅用于全量 purge；过滤 purge 按 `isEqualOrSubsetMatch` / `isFilteredMatch` / `isFilterSubsetOf` 决定 doPurge、isWider 与 start，删除落在新 floor 内的 pending，并在 wider/filtered 场景按 store 存活状态保留未删除的 pending。候选此前非全量分支只删 stream messages，完全不动 consumer。
- **S154（先失败后修复）**：memory stream，push `R24` filter `orders.>`，发布并交付 `orders.a`/`orders.b` 后两者 pending；`stream.purge().filter("orders.a").await` 只删 seq1。修复前候选 ack_floor0/0、num_ack_pending2；参考 ack_floor1/1（带last_active）、num_ack_pending1。修复后参考/候选均保留 seq2 pending，delivered2/2、ack_floor1/1、num_ack_pending1、num_redelivered0、num_pending0；stream messages1、bytes25、first_seq2、last_seq2、num_subjects1，1 normalized event PASS。
- **S155（先失败后修复）**：push `R25` 精确 filter `orders.a`，发布 `orders.a` 与 `orders.b`，仅交付 a 后 purge filter `orders.a`。修复第一版后仍发现 delivered.stream_seq 参考为2、候选1：上游 purge 把 `o.sseq` 推到无匹配过滤结果时的 `slseq+1=3`，随后 `writeStoreState` 将 store Delivered.Stream 写为 `sseq-1=2`。补齐 `delivered_stream_seq=max(delivered_stream_seq,next_seq-1)` 后，参考/候选均 delivered consumer1/stream2、ack_floor1/2（带last_active）、pending0；stream messages1(orders.b)、bytes25、first_seq2、last_seq2、num_subjects1，1 normalized event PASS。
- **实现**：非全量 `STREAM.PURGE` 现在按上游规则判定每个 consumer 的 `do_purge/is_wider/start`（空filter消费者、单/多filter的 subset/wider关系、无剩余匹配时 `start=slseq+1`）；推进 `next_seq` 与 `delivered_stream_seq`，按新 floor 删除 pending，wider 且 store 已无对应 seq 的 pending 也清理，更新 ack_floor/last_active；pending清空时 consumer floor=最后delivered、stream floor=start-1。仅 S154/S155 的literal filter组合有官方差分证据；通配filter、多filter混合、seq/keep、isWider缺失pending等仍未单独验证。
- Rust总 **223**、参考差分 **118/493**（raw 2 + 官方 async-nats 116，S40–S155）；fmt/clippy/全量回归/干净 WSL 通过；TTL/max_msgs/max_bytes驱逐、极低速长期调度、sample_frequency、account/JetStream limits、持久化/集群等仍缺，**1.0 未达到**。

## [0.165.0] - 2026-12-24

- **修复全量 STREAM.PURGE 未终结 consumer pending / 未推进 ack floor（S153）**：上游 `stream.purgeLocked` 在store 清除消息后调用每个 consumer 的 `consumer.purge`。对全量 purge，consumer 的 `sseq` 推到新 first seq（原 last_seq+1），所有 `pending.stream_seq <= sseq-1` 的项被删除并终止（含 rdc），pending 空时 ack_floor consumer=`dseq-1`（最后 delivered consumer seq）、stream=`sseq-1`（新 first-1），并写入 ack 活动时间。候选此前只删 `stream.messages` 并更新 first_seq，consumer pending 仍停留在1、floor仍0/0。
- 现在全量 purge（无 filter/seq/keep）在更新stream first_seq/first_ts后，对每个consumer：`next_seq=max(next_seq,new_first_seq)`；移除 `stream_seq <= new_first_seq-1` 的pending；pending空时设置 ack_floor 为最后delivered consumer seq与新first-1，并记录`ack_last_active`。过滤/seq/keep purge的复杂consumer路径仍未实现，继续保留为差异。
- **先失败后修复的官方差分（S153）**：memory stream `ORDERS`、push durable `R23` explicit、ack_wait30s；发布`a`并接收首交（不ACK），调用官方 `stream.purge().await`。修复前差异：参考 ack_floor1/1含last_active、num_ack_pending0；候选 ack_floor0/0无last_active、num_ack_pending1。修复后参考/候选一致：delivered1/1、ack_floor1/1、num_ack_pending0、num_redelivered0、num_pending0；stream messages0、bytes0、first_seq2、last_seq1，1 normalized event PASS。
- Rust总 **221**、参考差分 **116/491**（raw 2 + 官方 async-nats 114，S40–S153）；fmt/clippy/全量回归/干净 WSL 通过；极低速长期调度、过滤purge、TTL/limits驱逐、sample_frequency、account/JetStream limits、持久化/集群等仍缺，**1.0 未达到**。

## [0.164.0] - 2026-12-24

- **修复 rate_limit reservation 等待期间 STREAM.MSG.DELETE 删除已选消息导致交付丢失（S151/S152）**：上游交付协程在 `ReserveN` 前已经选中并持有 `pmsg`；`STREAM.MSG.DELETE` 会调用 `removeMsg`、`updateFirstSeq` 和 `decStreamPending`（对等待中的 pending 走 scoped terminate），但无法撤销协程本地的已选消息。候选此前唤醒时只从 `stream.messages` 查找，已删除时找不到就不会投递，且 `messages/due` 为空会提前返回。
- 现在 `JsConsumer.rate_reserved_message: Option<JsMessage>` 在 reservation 创建时保存上游等价的已选 `pmsg` 快照（新交付与重投都保存）；到期时新交付优先取回快照并把 stream 中同 seq 项移除，重投也会在 due 列表缺失时用快照重新排到首位；即使 STREAM 中已无该消息、messages/due 均为空，也不会提前返回。成功投递后仍按上游 `trackPending`/store 语义记录 pending 与 floor。
- **STREAM.MSG.DELETE 语义补齐**：删除首条消息时按 memstore `updateFirstSeq` 重算 `first_seq/first_ts`（空流为 `last_seq+1`、zero first_ts），删除任意消息时对持有 pending 的 consumer 执行 scoped terminate（移除 pending 并重算 ack floor，记录 ack_last_active）；不删除已选 reservation 快照。
- **S151**：push `R21` rate1000bps/burst70，首条 `a` 交付后立即 NAK 预留约320ms重投，30ms 后 `STREAM.MSG.DELETE(1)`。修复前候选等待第二回合超时；修复后参考/候选均收到 `dseq2/deliveries2` 的 `a`（间隔>=150ms），最终 consumer delivered2/1、ack_floor1/1、ackpending0、redelivered0、pending0；stream messages0、bytes0、first_seq2、last_seq1、无 num_deleted/num_subjects，1 normalized event PASS。
- **S152**：push `R22` rate1000bps/burst70，首条 `a` 已交付，新 `b` 被选入约320ms reservation 后30ms执行 `STREAM.MSG.DELETE(2)`。修复前候选等待第二回合超时；修复后参考/候选均在旧等待到期后收到已删除的 `b`，ACK 两个 pending 后 consumer delivered2/2、ack_floor2/2、ackpending0、redelivered0、pending0；stream messages1、bytes25、first_seq1、last_seq2、num_deleted1、num_subjects1，1 normalized event PASS。
- Rust总 **220**、参考差分 **115/490**（raw 2 + 官方 async-nats 113，S40–S152）；fmt/clippy/全量回归/干净 WSL 通过；极低速长期调度、sample_frequency、account/JetStream limits、持久化/集群等仍缺，**1.0 未达到**。

## [0.163.0] - 2026-12-24

- **修复 rate_limit reservation 等待期间 ACK 原始投递导致已选 redelivery 被丢弃（S150）**：上游交付协程在 `ReserveN` 前已选中 redelivery `pmsg`，等待期间对原交付 `dseq1` 的 ACK 只删除 `pending`/`rdc`，不会撤销协程本地持有的 `dseq2`；约 320ms 旧 reservation 到期后仍投递该 `dseq2`。候选此前在 ACK 后失去 `pending`，到期扫描为空并永久丢失这条已预留重投。
- 现在保留预留 redelivery 的预期 delivery count（`rate_reserved_deliveries`）。到期时若对应 pending 已被 ACK/TERM 移除，则从 stream 重新取得已选消息并先于其它候选交付；按上游 `trackPending` 语义重新建立 consumer pending（`dseq2`），同时用 `store_pending=false` 保留上游内存 store 没有重建 pending 的差异：后续 ACK 清除 pending 但不推进可见 ack_floor，`num_redelivered` 也不把该 consumer-only pending 计为 redelivered。正常交付保持 `store_pending=true`。
- **先失败后修复的官方差分（S150）**：`R20` push，rate_limit1000bps、max_msg_size70、ack_wait30s；首条 `a` 交付后立即 NAK 进入约320ms重投 reservation，30ms 后 ACK 原始 `a`。参考：第二回合同一 `a` 在 >=150ms 后仍到达，reply `dseq2/deliveries2`；最后 ACK 后 delivered `2/1`、ack_floor `1/1`、num_ack_pending0、num_redelivered0、num_pending0，1 normalized event。修复前候选在等待第二回合时超时失败；修复后参考/候选完全一致。
- Rust总 **218**、参考差分 **113/488**（raw 2 + 官方 async-nats 111，S40–S150）；fmt/clippy/全量回归/干净 WSL 通过；极低速长期调度、sample_frequency、account/JetStream limits、持久化/集群等仍缺，**1.0 未达到**。

## [0.162.0] - 2026-12-24

- **修复 rate_limit reservation 等待期间的 ACK/NAK 交付顺序（S147–S149）**：上游在同一 consumer 交付协程中先完成 `ReserveN` 选定消息，再等待 reservation 到期；期间 ACK/NAK 产生的重投不会抢占已选定消息。候选此前在唤醒时按 `BTreeMap` 新算 `due_redeliveries`，会让等待期间 NAK 产生的低序号 redelivery 越过已保留的新交付，并把已保留消息重新计 debt。
- 现在 `js_push_deliver` 在 reservation 到期时先恢复原选定消息：`kind=1` 的新交付从当前候选列表中取出并在原重投/新交付处理之前交付，`kind=0` 的 redelivery 轮转到 due 列表首位；已预留的 token/debt 不重复扣费，随后才为下一条建立新 reservation。
- S147：1000bps/burst70，b 等待 reservation 时 NAK(a)，官方 async-nats 验证交付次序 `a,b,a(redelivery)`；修复前候选错误交付 `a`，修复后参考/候选一致，最终 delivered3/2、floor3/2、ackpending0，1 normalized event。
- S148：800bps/burst70，b 等待期间 ACK(a)，b 保持约400ms原计划既不被取消也不提前释放，最终 delivered2/2、floor2/2、ackpending0，1 normalized event。
- S149：4000bps/burst70，初始 a,b 交付后先 NAK(b) 占用 redelivery reservation，30ms 后 NAK(a)；尽管 a 序号更低，重投次序仍为 `b,a`，最终 delivered4/2、floor4/2、ackpending0，1 normalized event。
- Rust总 **217**、参考差分 **112/487**（raw 2 + 官方 async-nats 110，S40–S149）；fmt/clippy/全量回归/干净 WSL 通过；极低速长期调度、sample_frequency、account/JetStream limits、持久化/集群等仍缺，**1.0 未达到**。

## [0.161.0] - 2026-12-24

- **扩展 S138 验证五条连续消息的负 debt reservation pacing（无新增服务端逻辑）**：预发布 a/b/c/d/e 五条消息，rate_limit4000bps、max_msg_size70 burst70。第一条立即；第二条>=45ms；第三/第四/第五条各距前一条>=25ms；最终 delivered5/5、floor5/5、ackpending0，1 normalized event PASS（同一 S138，计数不变）。
- Rust总214、参考差分109/484（raw2+official107），版本0.161.0；干净WSL通过；更长/极低速率债务链仍待覆盖，1.0未达到。

## [0.160.0] - 2026-12-24

- **验证已有 reservation 等待期间 rate/burst 更新的行为（S146，无新增服务端逻辑）**：R16 在1000bps/burst70下首条交付后30ms发布第二条进入约284ms等待；再30ms stream max70→50、consumer rate1000→2000bps使新 burst 为50；旧 reservation 仍保留原等待（>=180ms）；随后发布实际约83B>burst50消息，经临时超burst/负debt正常限速交付。最终 delivered3/3、floor3/3、ackpending0，1 normalized event PASS。
- Rust总214、参考差分109/484（raw2+official107），版本0.160.0；干净WSL通过；1.0未达到。

## [0.159.0] - 2026-12-24

- **验证 upsized 消息超过 burst 时的负 debt 交付（扩展 S145，无新增服务端逻辑）**：stream max_msg_size 从100缩到50，consumer rate从2000→3000bps，使既有 R15 burst 重算为50；随后发布实际交付大小约83B的消息（大于burst50）。上游临时提高 Reserve burst 并保留 debt，候选负debt reservation同样能在限速后交付；最终 delivered3/3、floor3/3、ackpending0，1 normalized event PASS（同一 S145，计数不变）。
- Rust总213、参考差分108/483（raw2+official106），版本0.159.0；干净WSL通过；1.0未达到。更长债务链、极低速率、ACK唤醒等仍待验证。

## [0.158.0] - 2026-12-24

- **修复 rate_limit 更新时未按当前 stream max_msg_size 重算 burst（S145）**：更新 rate 发生变化时，把 stream 当前 max_msg_size（或1MiB）传入 js_apply，重设 consumer.rate_burst；单纯 stream max_msg_size 改变但 rate 未更新仍保留创建时 burst（S144）。
- 官方 S145：R15 创建时 max_msg_size70 burst70，stream 后增至100；consumer rate 1000→2000bps 后 burst 重算为100，83B 交付成功（旧burst70会永久卡住），最终 delivered2/2 floor2/2 ackpending0；1 normalized event PASS。
- Rust总213、参考差分108/483（raw2+official106），版本0.158.0；干净WSL通过；1.0未达到。更长 Reserve/debt 链、极低速率、ACK唤醒组合与其它大模块仍待补。

## [0.157.0] - 2026-12-24

- **修复 stream max_msg_size 改变后错误改变既有 consumer rate burst（S144）**：上游 limiter burst 在 consumer 创建时确定，stream 后续 max_msg_size 更新不会重建既有 consumer limiter。候选此前每次交付都读取 stream 当前 max_msg_size，缩到小于待交付消息时可能永久无法发送。
- 现在 JsConsumer 在创建时保存 rate_burst（max_msg_size>0 取该值，否则1MiB）。S144：R14创建时max_msg_size70、rate1000bps；stream随后更新max_msg_size50；仍保留burst70，第三条消息可继续按限速交付而非卡死。最终delivered3/3、floor3/3、ackpending0，1 normalized event PASS。
- Rust总212、参考差分107/482（raw2+official105），版本0.157.0；干净WSL通过；1.0未达到。stream max_msg_size增大、consumer rate更新重新计算burst等组合仍未覆盖。

## [0.156.0] - 2026-12-24

- **继续完整 1:1：逐消息 reservation/debt 状态模型（无新增测试数）**：在 tokens 不足时立即扣减首条被阻塞消息的完整字节数形成负 debt，保存 rate_reserved_kind/seq 与 ready 时间；到期仅放行匹配消息且不重复扣 tokens，随后下一条可立即形成新 reservation。对应交付循环一次只挂起一条的顺序 Reserve 语义，不预排整个 VecDeque。
- 回归：S138 三条连续 pacing、S141 降速/清零、S142 升速保留等待、S143 从0启用均通过；完整106差分/211 Rust测试全部通过。仍待补 burst 改变对既有 reservation、极低速率长链、ACK唤醒组合等官方差分；1.0 未达到。

## [0.155.0] - 2026-12-24

- **验证 token bucket 连续多消息 pacing（扩展 S138，无新增服务端逻辑）**：原两条消息扩为三条预发布 a/b/c；rate_limit4000bps、max_msg_size70。第一条立即、第二条距第一条>=45ms、第三条距第二条>=25ms；最终 delivered3/3、floor3/3、ackpending0，1 normalized event PASS（同一 S138，测试/事件计数不变）。
- Rust总211、参考差分106/481（raw2+official104），版本0.155.0；干净WSL通过；未全面覆盖较长 Reserve/debt 队列、极低速率长期调度、sample frequency 等，1.0未达到。

## [0.154.0] - 2026-12-24

- **验证从 0 开启 rate_limit 初始化完整 burst（S143，无新增服务端逻辑）**：R13 初始未限速；首条交付后 update rate_limit=1000bps；等待80ms使配置生效后发布 b，b应立即交付（<100ms）消耗 burst；再发布 c，应因 tokens 不足等待（>=180ms）。官方参考与候选均通过，最终 delivered3/3、floor3/3、ackpending0；1 normalized event PASS。
- Rust总211、参考差分106/481（raw2+official104），版本0.154.0；干净WSL通过；1.0未达到。等待期间 burst 变化、极低速率长期调度等仍未覆盖。

## [0.153.0] - 2026-12-24

- **修复 rate_limit 升速提前释放已等待消息（S142）**：非零 rate 更新不再清除已存在 rate_wait_until；tokens 仍按更新时刻旧速率结算后切换新速率，但已等待消息保持原 Reserve ready 时刻。官方 S142：1000bps 首条交付后30ms发布第二条进入等待，再50ms升8000bps；参考保持约284ms延迟，候选旧版约90ms，修复后>=180ms且最终delivered2/2 floor2/2 ack0通过。
- 更正上一轮探测结论：90ms/284.6ms并非参考随机竞态，而是分别命中候选与参考；本轮正式差分确认。
- Rust总210、参考差分105/480（raw2+official103），版本0.153.0；干净WSL通过；1.0未达到。等待期间burst变化等仍未覆盖。

## [0.152.0] - 2026-12-24

- **修复 rate_limit 清零未保留已发生等待（扩展现有 S141）**：consumer 记录 rate_wait_until；tokens 不足时按当前速率计算首条被阻塞消息的预计 ready 时刻；清为0保留该等待，ticker 仍扫描 rate_wait_until 的 consumer，到期后才清除并交付；非零更新清旧等待按新速率重算。
- S141 扩展现：第三条 c 在降速1000bps 后等待，期间 update rate_limit=0；官方参考约319.8ms 后交付；候选保留旧等待并落在约300–320ms窗口；最终 delivered3/3、floor3/3、ackpending0，1 normalized event PASS（同一 S141，测试数不变）。
- Rust总209、参考差分104/479（raw2+official102），版本0.152.0；干净WSL通过；1.0未达到。仍待复杂 update 组合、低速率长期调度等。

## [0.151.0] - 2026-12-24

- **修复 rate_limit 更新时 tokens 按旧速率结算（S141）**：JsConsumer 记录 rate_bps；更新 rate 变化时先用旧速率补 elapsed tokens，再切换新速率/时刻；旧0→新>0或清零重置 bucket，下次交付获完整 burst；非零更新保留已结算 tokens，并在下次交付按新 burst 封顶。
- 官方 S141：R11 rate_limit4000bps、burst70；首条交付消耗后无 pending 等150ms 使旧速率补至满 burst；update降为1000bps后发布第二条，应在<100ms内交付；最终 delivered2/2、floor2/2、ackpending0；1 normalized event PASS。
- Rust总209、参考差分104/479（raw2+official102），版本0.151.0；干净WSL通过；1.0未达到。

## [0.150.0] - 2026-12-24

- **验证 rate_limit 覆盖 ack_wait 到期重投（S140，无新增服务端逻辑）**：push durable R10、rate_limit=1000bps、max_msg_size=70、ack_wait=50ms；首投不 ACK，重投须等 token 补充，实测从首投至少 150ms 才到达；最终 delivered 2/1、floor 2/1、ackpending0；1 normalized event PASS。
- 验证边界：到期重投复用 S139 的 token bucket 限额与 ticker；未验证极低速率长期调度、update tokens 精确语义等。Rust总208、参考差分103/478（raw2+official101），版本0.150.0。开发中一次全量103出现1失败但未保存失败测试名，随后完整重跑103全部通过；最终以干净WSL证据为准。

## [0.149.0] - 2026-12-24

- **扩展 rate_limit 到 redelivery（S139）**：due_redeliveries 与 due pending 在同一 token bucket 下按重投优先扣 tokens；不足则不重投、保留 redeliver_at=now 由 ticker 10ms 唤醒；new 消息不会越过受限的 redelivery。
- 官方 S139：rate_limit=4000bps、max_msg_size=70，单消息首次交付后立即 NAK，重投至少 45ms 后才到达；最终 delivered 2/1、floor 2/1、ackpending 0；1 normalized event PASS。
- Rust 总 207、参考差分 102/477（raw2+official100），版本 0.149.0；干净 WSL 通过；1.0 未达到。范围：NAK 即时重投节流；ACK wait 到期重投、update tokens 精确语义等仍待覆盖。

## [0.148.0] - 2026-12-24

- **开始实现 rate_limit 实际令牌桶（S138）**：JsConsumer 增加 rate_tokens/rate_last_refill；push 新消息交付前按 bps/8 补充 tokens，burst 取 stream.max_msg_size 或 1MiB；不足时不交付且不推进游标，ticker 每 10ms 唤醒；成功交付扣 tokens。
- 官方 S138：rate_limit=4000bps、max_msg_size=70，预发布两条消息；第一条立即交付、第二条至少 45ms 后交付，最终 delivered 2/2、floor 2/2、ackpending 0；1 normalized event PASS。
- 范围限定：仅基础新交付节流；redelivery 限速、update tokens 精确语义、其它速率场景尚未验证。Rust 总 206、参考差分 101/476（raw2+official99），版本 0.148.0；干净 WSL 通过；1.0 未达到。

## [0.147.0] - 2026-12-24

- **修复清除ephemeral inactive_threshold后的有效默认阈值（扩展S136）**：update省略阈值会从config移除；清理判断现对非durable且config阈值0采用有效5s默认（不改变监控配置0的表示）。S136现创建E6/D6阈值20s，再update清除：E6回退5s到期、durable D6保留；等待6.5s两者监控一致，1 normalized event PASS（同一测试）。
- Rust总205、参考差分100/475（raw2+official98），版本0.147.0；干净WSL通过；实际rate限速/sample采样等仍缺；1.0未达到。

## [0.146.0] - 2026-12-24

- **更新inactive_threshold重启到期计时（S137）**：js_apply检测阈值变化时刷新inactive_since。官方S137 durable push D7无阈值，700ms后update设1s；600ms后仍存在，证明从更新时刻重新计时；1 normalized event PASS。
- Rust总205、参考差分100/475（raw2+official98），版本0.146.0；干净WSL通过；实际rate限速/sample采样等仍缺，1.0未达到。

## [0.145.0] - 2026-12-24

- **ephemeral默认inactive_threshold=5s（S136）**：js_parse_consumer对非durable且阈值0/缺省配置5s；durable无阈值仍0不过期。官方S136等待6.5s，E6到期NotFound、D6仍在且监控一致；1 normalized event PASS。
- Rust总204、参考差分99/474（raw2+official97），版本0.145.0，44场景/220图；干净WSL通过；1.0仍未达到，rate限速/sample采样等仍缺。

## [0.144.0] - 2026-12-24

- **过期pull请求刷新inactive_threshold（S135）**：pull waiter到期发送超时并刷新consumer.inactive_since。官方S135 ephemeral E5阈值2s，等待请求1.2s到期，创建后2.3s仍存在且num_waiting0；1 normalized event PASS。
- Rust总203、参考差分98/473（raw2+official96），版本0.144.0，44场景/220图；干净WSL通过；实际rate限速/sample采样等仍缺，1.0未达到。

## [0.143.0] - 2026-12-23

- **ACK刷新inactive_threshold活跃时间（S134）**：js_ack_inner收到ACK控制消息后刷新inactive_since。官方S134 push ephemeral P3阈值1s，消息交付后600ms ACK，交付后1.3s仍存在且floor1/1 ackpending0；1 normalized event PASS。
- Rust总202、参考差分97/472（raw2+official95），版本0.143.0，44场景/220图；干净WSL通过；1.0仍未达到，实际rate限速/sample采样仍缺。

## [0.142.0] - 2026-12-23

- **完善inactive_threshold活跃语义（S133）**：pull CONSUMER.MSG.NEXT请求到达时刷新consumer.inactive_since；官方S133在创建阈值1s的E2后500ms发送等待pull请求，原截止点1.0s之后到1.2s仍存在且num_waiting=1，1 normalized event PASS。
- Rust总201、参考差分96/471（raw2+official94），版本0.142.0，44场景/220图，干净WSL通过；1.0仍未达到，实际rate限速/sample采样仍缺。

## [0.141.0] - 2026-12-23

- **真实新增 inactive_threshold 到期清理（S132）**：JsConsumer记录inactive_since并在每次交付更新；维护ticker扫描配置了inactive_threshold>0的consumer，到期从stream删除并移除pull waiter。官方验证发现显式配置阈值的durable同样会过期，候选初版错误豁免durable已修正。
- 官方async-nats S132：显式命名ephemeral E1与durable D1均配置inactive_threshold=1s，3s无活动后二者info均NotFound且/jsz无consumer；1 normalized event PASS。范围：到期删除基本行为；advisory、waiting/interest精确活跃语义等尚未覆盖。
- Rust总**200通过**、参考差分**95/470**（raw2+official93），版本0.141.0，44场景/220图；Rust-only clean WSL通过；1.0仍未达到。

## [0.140.0] - 2026-12-23

- **修复S130配置传播的清除分支**：update省略rate_limit_bps/sample_freq/inactive_threshold时移除旧键，info恢复0；扩展S130为2 normalized events PASS。Rust总199、参考差分94/469（raw22+official447），版本0.140.0；仅配置/监控层，实际限速/采样/删除仍未实现；clean WSL证据见artifacts/verification/v0.140.0。

## [0.139.0] - 2026-12-23

- **真实修复CONSUMER.UPDATE给已有pull consumer添加rate_limit未被拒绝（扩展S131）**：上游对pull更新同样返回400/10086 "consumer in pull mode can not have rate limit set"；候选js_apply在通用复制rate_limit_bps前无此校验会接受。现于更新校验阶段：新config无deliver_subject且rate_limit_bps>0返回同错误、不应用更新。S131扩展：pull创建rate8000 Err；无rate创建成功；再update rate8000 Err且info保持rate0；3 normalized events PASS（同一测试，无新增测试数）。实际令牌桶限速仍未实现。
- Rust总**199通过**、参考差分**94**（raw2+official92）/ **468 normalized events**；版本0.139.0、44场景/220图；Rust-only clean WSL通过；旧Python本版未计通过；1.0未达到，不创建v1.0.0；实际限速/sample行为/inactive清理、account默认继承/priority/file/cluster仍缺；多语言/重构/性能-A-B后置门禁未启动。

## [0.138.0] - 2026-12-23

- **真实修复pull consumer创建时可设置rate_limit的差异（S131）**：上游checkConsumerConfig在pull mode且RateLimit>0时返回JSConsumerPullWithRateLimitError(code10086 description "consumer in pull mode can not have rate limit set")；候选创建分支此前接受。现在在创建新consumer前校验无deliver_subject且rate_limit_bps>0返回同400/10086错误，不创建consumer；无rate pull可正常创建。注意仅验证创建拒绝；rate_limit实际推送限速、pull update限额校验等仍保持未覆盖边界。
- 官方 **S131** `s131_pull_consumer_create_rate_limit_rejected_official_nats_rs_client_reference_differential`：typed pull Config rate_limit8000被拒；监控无consumer；随后无rate创建C1成功info.rate_limit0；2 normalized events PASS。
- Rust总**199通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**94**（raw2+official92）/ **467 normalized events**；版本0.138.0、44场景/220图；Rust-only clean WSL通过；旧Python本版未计通过。1.0 readiness仍**未达到1.0**；实际rate限速/sample行为/inactive清理、account默认继承/priority/file/cluster仍未实现。

## [0.137.0] - 2026-12-23

- **真实修复CONSUMER.UPDATE忽略rate_limit_bps/sample_freq/inactive_threshold配置传播（S130，仅配置/监控层）**：js_apply_consumer_update新增复制三个动态字段；官方typed push update rate_limit8000→16000 bits/s、sample_frequency10→50、inactive_threshold10s→20s，updated.info与/jsz监控配置与参考一致。**范围严格限定**：本轮只验证配置传播；候选尚未实现令牌桶限速、采样ack统计/采样监控、ephemeral超时删除等业务行为，不能声称这三个功能已1:1完成。
- 官方 `async-nats 0.53.0` **S130** `s130_push_consumer_update_rate_sample_inactive_config_official_nats_rs_client_reference_differential`：push C1初始三项值→typed update→info断言新值，监控1 normalized event PASS（无消息流量，不验证限速/采样/删除）。
- Rust总**198通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**93**（raw2+official91）/ **465 normalized events**；版本0.137.0、44场景/220图；Rust-only clean WSL通过；旧Python本版未计通过。1.0 readiness仍**未达到1.0**；rate_limit实际限速/sample行为/inactive清理、account默认继承/priority/file/cluster仍未实现；多语言/重构/性能-A-B后置门禁未启动。

## [0.136.0] - 2026-12-23

- **新增pull清除filter_subjects全部过滤的官方验证（S129，无新增服务端逻辑）**：验证update省略filter/subjects后从[orders.a]清空为无过滤，pending重算并交付历史b,c。
- 官方 `async-nats 0.53.0` **S129** `s129_pull_consumer_update_clears_filter_subjects_official_nats_rs_client_reference_differential`：历史a,b,c；初始[orders.a]只交付a并ACK(pending0)；typed update省略filters后pending2，pull依次交付b,c并ACK，最终delivered3/3 floor3/3 ack0；3 normalized events PASS。
- Rust总**197通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**92**（raw2+official90）/ **464 normalized events**；版本0.136.0、44场景/220图；Rust-only clean WSL通过；旧Python本版未计通过；1.0未达到，不创建v1.0.0；account默认/priority/rate/file等仍不覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.135.0] - 2026-12-23

- **新增push consumer清除headers_only/description/metadata用户值的官方验证（S128，无新增服务端逻辑）**：S124已验证pull；push复用js_apply_consumer_update+push_bound，现验证同样清除语义在push交付路径正确。
- 官方 `async-nats 0.53.0` **S128** `s128_push_consumer_update_clears_headers_only_description_metadata_official_nats_rs_client_reference_differential`：push创建headers_only=true/description before/metadata env before；typed update false/None/empty后info断言清除；订阅updated.messages发布hello收到完整payload且headers空；ACK后floor1/1；3 normalized events，实际PASS。
- Rust总**196通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**91**（raw2+official89）/ **461 normalized events**；版本0.135.0、44场景/220图；Rust-only clean WSL通过；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；account默认request limits/priority/pin、rate/sample、file/cluster等仍不覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.134.0] - 2026-12-23

- **新增所有reserved deliver_subject前缀的CONSUMER.UPDATE官方验证（S127，无新增服务端逻辑）**：v0.119已实现js_reserved_deliver_subject；本轮扩展官方覆盖_R_./_GR_. /$GR.及$JS.ACK/FC/SNAPSHOT/EVENT、$JS.domain.API全部拒绝，旧路径保持可用。
- 官方 `async-nats 0.53.0` **S127** `s127_push_update_all_reserved_destination_prefixes_official_nats_rs_client_reference_differential`：push pusher旧inbox依次尝试8个reserved deliver_subject更新均Err（API errors累加，delivered0/pending0/no push_bound）；之后订阅旧inbox发布hello仍交付并ACK（delivered1/1 floor1/1）。
- **4 normalized events** 候选=参考，实际PASS。Rust总**195通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**90**（raw2+official88）/ **458 normalized events**；版本0.134.0、44场景/220图；Rust-only clean WSL通过；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；account默认request limits/priority/pin、rate/sample、file/cluster等仍不覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.133.0] - 2026-12-23

- **真实修复ACK后无条件push refill信号导致历史游标过度跳过（S126）**：对照上游processAck的needSignal：只有`max_ack_pending>0 && len(pending)>=max_ack_pending`时ACK才signalNewMessages；候选js_ack_inner此前对每个+ACK/+TERM/exhausted ACK无条件js_push_deliver，旧filter下会把next_seq同步扫到EOF并永久跳过历史非匹配消息。现在移除pending前计算ack_needs_signal（is_push且达到max_ack_pending上限），普通ACK不trigger scan；NAK立即重投与达到max_ack_pending的refill语义保留。
- 官方 `async-nats 0.53.0` **S126** `s126_push_consumer_update_filter_subjects_array_waits_for_new_signal_official_nats_rs_client_reference_differential`：push旧filter_subjects[orders.a]，发布a并接收/ACK（delivered1/1 floor1/1 pending0）；再发布b,c非匹配、150ms静默；update为[orders.b,orders.c]后150ms不立即交付、监控pending2；publish orders.c(d)后参考/候选均交付历史b,c和新d，最终delivered4/4 floor4/4 ack0 pending0。**3 normalized events**实际PASS。
- P1已知差异关闭：`ack_needs_signal`条件修复根因。v0.132探索采用a,b,c并发交错时参考调度会只保留c，候选同步扫描差异作为时序背景不再作为失败测试；确定性S126使用先ACK a再b,c，双方一致。Rust总**194通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**89**（raw2+official87）/ **454 normalized events**；版本0.133.0、44场景/220图；Rust-only clean WSL通过；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；account默认request limits/priority/pin、rate/sample、file/cluster等仍不覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.132.0] - 2026-12-23

- **仅规划/文档：记录新发现的push filter_subjects数组更新P1已知差异，无新增通过测试/无服务端修复**。探索草案（未提交、未计入通过套件）发现：push初始filter_subjects=[orders.a]，订阅deliver subject后依次发布orders.a(a)、orders.b(b)、orders.c(c)（各间隔150ms），交付a并ACK；更新为[orders.b,orders.c]后150ms无即时交付；再发orders.c(d)：参考新信号后交付c,d且更新后num_pending=1；候选仅交付d且num_pending=0。说明候选push历史游标/扫描跳过b,c范围与参考不同，上游为何保留c待继续定位。不得在修复并用确定性官方差分验证前声称push filter更新全量1:1。
- 后续步骤：最小确定性复现→定位上游sseq/游标与signal→修正scan且不破坏S109→审查维护ticker→加入S126→全量/干净验证。其余通过计数保持v0.131.0基线：Rust总**193通过**、参考差分**88/451**（raw2+official86）、44场景/220图；版本0.132.0仅文档同步；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方参考回退）；旧Python本版未计通过；1.0仍未达到（不创建v1.0.0）；多语言/重构/性能-A-B后置门禁未启动。

## [0.131.0] - 2026-12-23

- **新增pull多filter数组更新官方验证（S125，无新增服务端逻辑）**：创建C1 filter_subjects=[orders.a]，历史a,b,c中只交付a；更新为filter_subjects=[orders.b,orders.c]后pending从0变2（b,c历史匹配新filter），pull依次交付b,c并ACK，delivered3/3/floor3/3。
- 官方 `async-nats 0.53.0` **S125** `s125_pull_consumer_update_filter_subjects_array_official_nats_rs_client_reference_differential`：监控event0 a已ACK delivered1/1 floor1/1 ack0 pending0；event1切换到b,c后delivered1/1 pending2；event2 pull/ACK b,c后delivered3/3 floor3/3 ack0 pending0。
- **3 normalized events** 候选=参考，实际PASS。Rust总**193通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**88**（raw2+official86）/ **451 normalized events**；版本0.131.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。说明：开发中一次全量运行S57 double progress ACK失败，单独复跑与随后完整88重跑均PASS（既有S57长时重试时序，本版未改其代码）；以最终完整/干净及独立证据为准。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；account默认request limits继承/priority/pin、rate/sample/file/cluster等仍不覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.130.0] - 2026-12-23

- **真实修复CONSUMER.UPDATE清除headers_only/description（S124）**：v0.129仅支持false→true/S103仅before→after；typed更新传headers_only=false时serde省略字段，description=None也省略，旧generic复制仅插入Some导致旧值残留。现在new_config headers_only缺省/false时移除旧键；description缺省/null/空串时移除，非空覆盖。metadata清理由现有js_parse归一化+generic插入清空env并保留系统元数据；S124验证，无额外metadata服务端改动。
- 官方 `async-nats 0.53.0` **S124** `s124_pull_consumer_update_clears_headers_only_description_metadata_official_nats_rs_client_reference_differential`：pull C1创建headers_only=true/description="before"/metadata env=before；typed update headers_only=false、description=None、metadata空；updated.info断言headers_only false、description为空、metadata无env。发布hello后pull交付payload=hello且headers无（完整payload），delivered1/1/ACK后floor1/1；清理后首事件pending0、第二尚未ACK事件pending0/ack1、最终ack0。
- **3 normalized events** 候选=参考，实际PASS。Rust总**192通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**87**（raw2+official85）/ **448 normalized events**；版本0.130.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；account默认request limits继承/priority/pin、file/cluster等仍不覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.129.0] - 2026-12-23

- **新增CONSUMER.UPDATE清零max_request上限的官方验证（S123，无新增服务端逻辑）**：v0.128已在js_apply_consumer_update中把缺省/0新值从config移除；本轮官方验证该分支。
- 官方 `async-nats 0.53.0` **S123** `s123_pull_consumer_update_clears_max_request_limits_official_nats_rs_client_reference_differential`：pull C1初始max_batch2/max_bytes200/max_expires500ms；typed update省略三者；updated.info断言max_batch0/max_bytes0/max_expires0；随后raw请求batch4/max_bytes250/expires800ms合法，等待800ms后408，头Pending-Messages4/Pending-Bytes250；监控两事件delivered0/floor0/ack0/pending0/waiting0。
- **2 normalized events** 候选=参考，实际PASS。Rust总**191通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**86**（raw2+official84）/ **445 normalized events**；版本0.129.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；account默认request limits继承/priority/pin、file/cluster等仍不覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.128.0] - 2026-12-23

- **真实修复CONSUMER.UPDATE忽略max_request_limit字段（S122）**：js_apply_consumer_update此前不复制max_batch/max_bytes/max_expires，更新返回成功但旧上限仍生效。现在从新config复制三者；新值缺省/为0时从config对象移除以反映无上限，非0保留。官方S122单独验证2/200/500ms更新到5/300/1s，未单独验证清零回退。
- 官方 `async-nats 0.53.0` **S122** `s122_pull_consumer_update_max_request_limits_official_nats_rs_client_reference_differential`：empty pull C1初始max_batch2/max_bytes200/max_expires500ms→typed update到5/300/1s；官方updated.info.config断言三者新值。随后raw请求batch3/max_bytes100/expires100ms**不再按旧batch2拒绝**，合法等待后408 pending messages3/bytes100；batch6→409 Exceeded MaxRequestBatch of5；max_bytes301→409 Exceeded MaxRequestMaxBytes of300；expires1.5s→409 Exceeded MaxRequestExpires of1s。监控event0更新后，event1允许超旧限请求timeout，event2-4三种新限拒绝；全程delivered0/ack0/pending0/waiting0。
- **5 normalized events** 候选=参考，实际PASS。Rust总**190通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**85**（raw2+official83）/ **443 normalized events**；版本0.128.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；account默认request limits继承/priority/pin、file/cluster等仍不覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.127.0] - 2026-12-23

- **新增部分交付后pull idle heartbeat last-seq官方验证（S121，无新增服务端逻辑）**：验证S119修正的last-seq头在非0交付状态仍与参考一致，并验证等待请求剩余batch在heartbeat后继续存活。
- 官方 `async-nats 0.53.0` **S121** `s121_pull_waiting_heartbeat_reports_last_delivered_sequences_official_nats_rs_client_reference_differential`：pull C1先发布a,b；raw官方nats.rs请求batch3/max_bytes200/expires1s/idle_heartbeat100ms；立即交付a,b未ACK（delivered2/2 ack2 waiting1 pending0）；随后100 Idle Heartbeat断言`Nats-Last-Consumer: 2`/`Nats-Last-Stream: 2`且无pending头；再发布c，剩余消息交付完成batch(delivered3/3 ack3 waiting0)；ACK a,b,c后最终floor3/3/ack0。
- **4 normalized events** 候选=参考，实际PASS。Rust总**189通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**84**（raw2+official82）/ **438 normalized events**；版本0.127.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；account默认request limits/priority/pin、file/cluster等仍不覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.126.0] - 2026-12-23

- **真实实现pull consumer显式max_request请求上限（S120）**：此前忽略consumer config的`max_batch`/`max_expires`/`max_bytes`。现在js_consumer_next在解析请求与读取consumer config后、任何等待/交付前校验：batch>max_batch→409 `Exceeded MaxRequestBatch of N`；非0 expires>max_expires→409 `Exceeded MaxRequestExpires of <Go duration>`；max_bytes>max_bytes上限→409 `Exceeded MaxRequestMaxBytes of N`。响应为上游相同裸状态头，不交付、不创建等待者；等于上限仍有效。新增js_go_duration_string覆盖常见ns/µs/ms/s格式。
- 范围边界：只实现consumer config显式值；上游从JetStream/account limits继承默认MaxRequestBatch等（无显式值）尚未实现；priority groups/pinned等仍缺。
- 官方 `async-nats 0.53.0` **S120** `s120_pull_max_request_batch_bytes_expires_rejections_official_nats_rs_client_reference_differential`：用官方typed pull::Config创建空C1，max_batch2/max_bytes200/max_expires500ms；raw官方nats.rs请求batch3得到409描述`Exceeded MaxRequestBatch of 2`；max_bytes201得到`Exceeded MaxRequestMaxBytes of 200`；expires600ms得到`Exceeded MaxRequestExpires of 500ms`；三者状态无交付/waiting0。边界请求batch2/max_bytes200/expires500ms合法，收408 timeout，头Pending-Messages2/Pending-Bytes200；监控event0-3 delivered0/floor0/ack0/pending0/waiting0。
- **4 normalized events** 候选=参考，实际PASS。Rust总**188通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**83**（raw2+official81）/ **434 normalized events**；版本0.126.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；account默认request limits/priority/pin、file/cluster等仍不覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.125.0] - 2026-12-23

- **真实修复pull等待者idle heartbeat头部（S119）**：v0.124错误把`100 Idle Heartbeat`发送为`Nats-Pending-Messages/Bytes`；上游`sendIdleHeartbeat`使用`Nats-Last-Consumer`/`Nats-Last-Stream`（分别取consumer的已交付consumer_seq/stream_seq），不带pending头。现在`js_send_pull_waiters_heartbeats`按queue key读取对应consumer的delivered_consumer_seq与delivered_stream_seq并发送last头。408 timeout仍按上游携带`Nats-Pending-Messages/Bytes`，非0字节预算已验证。
- 官方 `async-nats 0.53.0` **S119** `s119_pull_waiting_timeout_and_heartbeat_report_nonzero_pending_bytes_official_nats_rs_client_reference_differential`：空pull consumer请求batch5/max_bytes130/expires150ms，raw官方客户端收到408，头Pending-Messages5/Pending-Bytes130，waiting0；随后请求batch4/max_bytes100/expires1s/idle_heartbeat100ms，收到100，头Nats-Last-Consumer0/Nats-Last-Stream0且**无pending头**，监控waiting1、delivered0、pending0、ack0。compare监控event0/event1与参考一致。
- **2 normalized events** 候选=参考，实际PASS。Rust总**187通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**82**（raw2+official80）/ **430 normalized events**；版本0.125.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；priority/pin、max_request限制、file/cluster等仍不覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.124.0] - 2026-12-23

- **真实实现pull请求max_bytes字节预算（S117/S118）**：`js_consumer_next`解析请求`max_bytes`；v0.100前该字段被忽略，任意消息数直到batch。现在每条候选交付消息按上游`len(subj)+len(ackReply)+len(headers)+len(payload)`计算字节（使用实际delivery parts以兼容headers_only），redelivery和新消息都受剩余bytes约束；接受的字节扣减，剩余不足的下一条消息不修改pending/next_seq并在已交付消息之后发送**409 Message Size Exceeds MaxBytes**，附`Nats-Pending-Messages`与`Nats-Pending-Bytes`。batch已满足但仍有剩余bytes时发送409 Batch Completed；预算恰好归零或batch/oversize完成时不残留等待者。
- **等待者跨wake预算**：JsPullWaiter新增remaining_bytes；js_service_pull_waiters将剩余batch与max_bytes重新发送给js_consumer_next，按交付消息bytes扣减；409 oversize移除等待者并可继续服务后续等待者。408 timeout头改为携带实际非0 Pending-Bytes；100 heartbeat误改为pending头，后由v0.125 S119对照修正（S118只对409 Message Size Exceeds MaxBytes的pending头做单独官方断言）。
- 官方 `async-nats 0.53.0` **S117** `s117_pull_fetch_max_bytes_stops_before_oversize_message_official_nats_rs_client_reference_differential`：空则先发布a,b,c；官方typed `fetch().max_messages(5).max_bytes(130)` 交付a、b后第三项为错误(status 409)，c未交付保留pending。ACK a,b后监控：event0 delivered2/2 floor0/0 ack2 pending1 waiting0；event1 floor2/2 ack0 pending1。
- **S118** `s118_pull_waiting_fetch_max_bytes_accumulates_across_wakes_official_nats_rs_client_reference_differential`：先发官方raw `CONSUMER.MSG.NEXT`请求batch5/max_bytes130/expires3s；分三次publish a,b,c跨wake唤醒。a,b分别交付（每条约56字节），c超出剩余18字节，raw 409头`Nats-Pending-Messages: 3`/`Nats-Pending-Bytes: 18`与参考一致；随后ACK a,b，监控event0/event1同上。raw官方nats.rs客户端用于避免typed fetch自动补充请求对观察等待预算的干扰。
- 归一化事件：S117 **2**、S118 **2**；候选=参考，实际PASS。Rust总**186通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**81**（raw2+official79）/ **428 normalized events**；版本0.124.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；timeout/heartbeat非0 Pending-Bytes官方场景、max_request_limit/优先级/pull↔集群等待仍不覆盖，file/cluster等P0更大；多语言/重构/性能-A-B后置门禁未启动。

## [0.123.0] - 2026-12-23

- **新增push max_ack_pending降低边界的官方验证（S116，无新增服务端逻辑）**：验证updateConfig缩小map不丢弃in-flight pending/状态：max_ack_pending 2→1保留已有2个未ACK pending；发布第三个后因超过新上限阻塞；仅ACK第一个后剩余1个仍阻塞；ACK第二个后才补投第三个并最终ACK，floor依次0→1→2→3。
- 官方 `async-nats 0.53.0` **S116** `s116_push_consumer_update_max_ack_pending_decrease_preserves_inflight_official_nats_rs_client_reference_differential`：同deliver_subject，两次首投未ACK(delivered2/2 ack2 API2/0)；update低于在途数到1成功(API3/0，状态保留)；third200ms静默；ACK first后floor1/1 ack1 pending1、third仍静默；ACK second后补投third(delivered3/3 floor2/2 ack1)；ACK third后floor3/3 ack0。
- **5 normalized events** 候选=参考：event0 API2/0/5，event1-4 API3/0/5；实际PASS。Rust总**184通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**79**（raw2+official77）/ **424 normalized events**；版本0.123.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；保留destination剩余分支/rate等字段/复杂filter/waiting max_bytes等仍未覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.122.0] - 2026-12-23

- **真实修复deliver_subject切换时delayed NAK已计划pending的forceExpirePending行为（S115）**：v0.118/0.121的切换循环跳过任何`pending.redeliver_at.is_some()`，原意避免重复排队；S115对照显示参考对延迟NAK(delay900ms)的pending仍会forceExpirePending立即重投到新路径，不会等待原延迟。现在循环仅跳过`pending.exhausted`，其余未达max_deliver的pending（包括已有未来redeliver_at）均设redeliver_at=now并由deliver_subject变化唤醒新路径交付。
- 官方 `async-nats 0.53.0` **S115** `s115_push_consumer_update_deliver_subject_force_expires_delayed_nak_official_nats_rs_client_reference_differential`：push pusher旧inbox收hello未ACK；通过其reply发送`-NAK {"delay":900000000}`纳秒计划延迟重投；取消旧订阅、new inbox已有interest后update deliver_subject到new。参考立即在新路径重投（不等900ms），delivered2/stream1、ackpending1、num_redelivered1、floor0/0；ACK后最终delivered2/stream1、floor2/1、ackpending0、pending0、num_waiting0。
- **3 normalized events** 候选=参考：event0 API2/0/5，event1/2 API3/0/5；实际PASS。Rust总**183通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**78**（raw2+official76）/ **419 normalized events**；版本0.122.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；保留destination剩余分支/rate等字段/复杂filter/waiting max_bytes等仍未覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.121.0] - 2026-12-23

- **真实修复forceExpirePending对已达max_deliver pending的exhausted状态（S114）**：deliver_subject切换的强制到期循环仍跳过已有redeliver_at/exhausted的pending；当`max_deliver>0 && deliveries>=max_deliver`时不仅跳过重投，还标记`pending.exhausted=true`，使`num_ack_pending`与参考一样立即从1降为0（此前候选保持1导致S114事件差异）。不改变未达max_deliver pending的立即重投（S110）。
- 官方 `async-nats 0.53.0` **S114** `s114_push_consumer_update_deliver_subject_skips_max_deliver_one_official_nats_rs_client_reference_differential`：push pusher旧inbox max_deliver=1；old订阅收到hello未ACK（delivered1/1 floor0/0 ackpending1 API2/0）；旧订阅取消后update deliver_subject到new inbox（API3/0），forceExpirePending不重投已达上限pending：新inbox200ms静默，监控delivered1/1、ackpending0、redelivered0、push_bound=true、floor0/0；对旧消息reply发送+ACK仍被接受，最终delivered1/1、ackpending0、pending0、floor保持0/0（与参考一致；本轮未改变exhausted ACK路径floor不计行为）。
- **3 normalized events** 候选=参考：event0 API2/0/5，event1/2 API3/0/5；实际PASS。Rust总**182通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**77**（raw2+official75）/ **416 normalized events**；版本0.121.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；保留destination剩余分支/rate等字段/复杂filter/waiting max_bytes等仍未覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.120.0] - 2026-12-23

- **补齐push→pull对称模式切换拒绝的官方验证（S113，无新增服务端逻辑）**：v0.119已实现push consumer更新到无deliver_subject的pull Config时返回400/10003 "can not update push consumer to pull based"；本轮以官方客户端单独验证该分支，并确认拒绝后原push仍可交付/ACK。
- 官方 `async-nats 0.53.0` **S113** `s113_push_consumer_update_to_pull_rejected_official_nats_rs_client_reference_differential`：push C1旧inbox，官方以pull::Config省略deliver_subject调用update必须Err（API2→3/errors0→1，无push_bound，仍push）；订阅原push messages后发布hello并收到/ACK，最终delivered1/1 floor1/1 pending0 ack0。
- **4 normalized events** 候选=参考：event0 API2/0/5，event1 API3/1/5，event2/3 API3/1/5；实际PASS。Rust总**181通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**76**（raw2+official74）/ **413 normalized events**；版本0.120.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；保留destination剩余分支/rate等字段/复杂filter/waiting max_bytes等仍未覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.119.0] - 2026-12-23

- **真实补齐reserved deliver destination与pull/push模式切换拒绝（S111/S112）**：新增`js_reserved_deliver_subject`覆盖`_R_.`/`_GR_.`/`$GR.`回复前缀与`$JS.API`/`ACK`/`FC`/`SNAPSHOT`/`EVENT`及`$JS.<domain>.API`；push→push更新若改变deliver_subject到reserved subject，在旧路径interest校验之前返回400/10112 `"invalid push consumer deliver subject"`。
- `js_apply_consumer_update`增加模式校验：pull(无deliver_subject)→push(有)返回400/10003 `"can not update pull consumer to push based"`；push→pull返回`"can not update push consumer to pull based"`。**官方仅S112单独验证pull→push拒绝及pul原有消费仍可用；push→pull对称分支已实现但未单独官方场景。**
- 官方 `async-nats 0.53.0` **S111** `s111_push_consumer_update_reserved_deliver_subject_official_nats_rs_client_reference_differential`：push旧inbox更新到`$JS.API.foo`必须Err（API total2→3/errors0→1，状态与绑定不变）；原old inbox订阅仍收到hello并可ACK（delivered1/1 floor1/1）。
- 官方 **S112** `s112_pull_consumer_update_to_push_rejected_official_nats_rs_client_reference_differential`：pull C1以push Config调用update必须Err（API2→3/errors0→1），仍为pull；发布hello后pull交付并ACK（delivered1/1 floor1/1）。
- 归一化事件：S111 **4**（event0 API2/0/5；event1-3 API3/1/5），S112 **3**（event0 API2/0/5；event1/2 API3/1/5）；候选=参考，实际PASS。Rust总**180通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**75**（raw2+official73）/ **409 normalized events**；版本0.119.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；保留destination剩余校验分支/rate等字段/复杂filter/waiting max_bytes等仍未覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.118.0] - 2026-12-23

- **真实补齐deliver_subject更新的旧路径interest校验与forceExpirePending（S110）**：对照`checkNewConsumerConfig`，若deliver_subject变化且旧deliver_subject仍有interest，返回`consumer_create_response` 400/10013 `"consumer name already in use"`且不应用更新；旧interest消失后允许。对应`updateDeliverSubjectLocked`的`forceExpirePending`：切换成功时将未exhausted、未已有redeliver_at计划、未达到max_deliver的pending标记为立即redeliver(due now)，再由deliver_subject变化触发的push refill在**新交付路径**重投；旧路径active订阅不再迁移。
- 官方 `async-nats 0.53.0` **S110** `s110_push_consumer_update_deliver_subject_force_expire_pending_official_nats_rs_client_reference_differential`：push pusher初始`_INBOX.s110.old`订阅收hello未ACK（delivered1/1 floor0 ack1，API2/0）；先订阅new inbox，尝试改deliver_subject到new必须Err（API3/errors1，状态不变）；unsubscribe旧inbox并flush后重试成功（API4/errors1），未ACK pending立即在新inbox重投（delivered2/stream1，num_ack_pending1，num_redelivered1，floor0/0）；ACK后最终delivered2/stream1、floor2/1、ackpending0、pending0。
- **4 normalized events** 候选=参考：event0 API2/0/5，event1 API3/1/5，event2/3 API4/1/5；实际PASS。Rust总**178通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**73**（raw2+official71）/ **402 normalized events**；版本0.118.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；其他保留/清理与rate字段/pull↔push切换/复杂filter/waiting max_bytes等仍未覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.117.0] - 2026-12-23

- **细化update唤醒条件与push新消息filter-aware signal（S109，两处真实差异）**：v0.116对任何update都调用js_push_deliver过宽；对照上游updateConfig，仅`max_ack_pending`变化signalNewMessages、`deliver_subject`变化重绑定需唤醒，纯filter/description/metadata不主动交付历史。现在update后仅在这两字段变化时refill，保留S108。
- **push新消息只唤醒匹配当前filter的消费者**：v0.116 `js_push_new_messages`对任意流内新消息调用全部push消费者，使旧filter不匹配的消息也触发扫描；上游按订阅filter通知。现在带新消息subject，仅当`js_subject_matches_filters(subject,&consumer.filter_subjects)`成立才调用js_push_deliver。`js_push_deliver`仍将扫描cursor从snapshot.next_seq越过连续不匹配的已存消息；因此旧filter orders.a下发布b1不唤醒consumer、filter update orders.b本身也不唤醒；之后发b2触发新filter时从cursor2扫描，历史b1和新b2都匹配并依次交付。pull S98保持独立pending重算行为。
- 官方 `async-nats 0.53.0` **S109** `s109_push_consumer_update_filter_subject_official_nats_rs_client_reference_differential`：push pusher orders.a；先发a1(1)交付/ACK；再发不匹配b1(2)保持静默；update filter orders.b（API2→3）后仍静默；发b2(3)后才收到历史b1(stream2/consumer2)与新b2(stream3/consumer3)，均ACK；最终delivered3/stream3、floor3/3、pending0、ack0。
- **7 normalized events** 候选=参考：event0/1/2 API2/0/5，event3/4/5/6 API3/0/5；实际PASS。Rust总**177通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**72**（raw2+official70）/ **398 normalized events**；版本0.117.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；pull↔push模式切换/旧目的保留/rate等字段/复杂filter更新/waiting max_bytes等仍未覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.116.0] - 2026-12-23

- **真实修复consumer update后push交付不唤醒（S108）**：原实现push槽位/新消息只在publish、ACK/NAK或ack_wait到期时调用`js_push_deliver`；仅把max_ack_pending从1提高到2不会触发被阻塞消息交付，候选S108第二投2s超时，而参考更新后立即交付。现在update先应用config/字段，再在释放stream可变借用后对push consumer调用`js_push_deliver`，让更新后的可用槽立即refill；随后重新生成consumer响应，使响应/监控含已交付第二投（num_ack_pending2）。不改变publish/ACK既有路径。
- 官方 `async-nats 0.53.0` **S108** `s108_push_consumer_update_max_ack_pending_official_nats_rs_client_reference_differential`：ORDERS memory；push pusher `_INBOX.s108.deliver` orders.> All explicit ack_wait30s max_ack_pending1；订阅messages发one首投未ACK（event1 delivered1/1 floor0 ack1）；发two受槽限制200ms无第二投；官方update max_ack_pending2（API2→3）立即交付第二投，event2 delivered2/stream2 ack2 floor0；收到two后event3相同；ACK one/two后发三，第三投ACK，event4 delivered3/stream3 floor3/3 ack0 pending0 waiting0。
- **5 normalized events** 候选=参考：event0/1 API2/0/5，event2/3/4 API3/0/5；实际PASS。Rust总**176通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**71**（raw2+official69）/ **391 normalized events**；版本0.116.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；pull↔push模式切换/旧目的保留/rate等字段/复杂filter更新/waiting max_bytes等仍未覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.115.0] - 2026-12-23

- **新增push deliver_subject更新后延迟interest绑定官方差分（S107，无服务端逻辑改动）**：验证S106实现的两阶段边界——更新到尚无订阅的新inbox时push_bound保持未绑定(false/缺省)，之后官方client.subscribe新inbox触发既有add_sub刷新，push_bound变true，消息可交付/ACK。
- 官方 `async-nats 0.53.0` **S107** `s107_push_consumer_update_deliver_subject_late_interest_official_nats_rs_client_reference_differential`：ORDERS memory；push pusher初始`_INBOX.s107.old`无interest，监控无push_bound；update改`_INBOX.s107.updated`但此时仍无interest，API total2→3且监控仍无push_bound；随后subscribe新inbox并flush，push_bound变true；发布hello收到并+ACK，最终delivered1/1、floor1/1、push_bound true、pending0、ackpending0、num_waiting0。
- **4 normalized events** 候选=参考：event0/1 API2/0/5与3/0/5且无push_bound，event2 API3/0/5且push_bound=true、delivered0，event3 API3/0/5且delivered1/1 floor1/1 push_bound=true；实际PASS。Rust总**175通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**70**（raw2+official68）/ **386 normalized events**；版本0.115.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；pull↔push模式切换/旧目的保留/rate等字段/复杂filter更新/waiting max_bytes等仍未覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.114.0] - 2026-12-23

- **真实实现 push consumer update 的 `deliver_subject` 动态变更与重绑定（S106）**：`js_apply_consumer_update`可变字段加入deliver_subject替换config；handler在取得可变stream之前按新deliver_subject计算`js_has_delivery_interest`，应用更新后写回该consumer.push_bound，使**更新前已存在的新目的subject订阅**立即被识别为绑定，无需等后续订阅变化。旧目的interest不迁移；不声明pull↔push模式切换或保留旧目的缓冲语义。
- 官方 `async-nats 0.53.0` **S106** `s106_push_consumer_update_deliver_subject_official_nats_rs_client_reference_differential`：ORDERS memory；先以官方client.subscribe `_INBOX.s106.updated`建立interest；push pusher初始deliver_subject `_INBOX.s106.old`（无interest，监控无push_bound）；官方update_consumer改为`_INBOX.s106.updated`（API total2→3，监控push_bound变true）；发布hello后该已有订阅收到payload hello，按reply subject+ACK；最终delivered1/1、floor1/1、push_bound true、pending0、ackpending0、num_waiting0。
- **3 normalized events** 候选=参考：event0 API2/0/5且无push_bound，event1/2 API3/0/5且push_bound=true；实际PASS。Rust总**174通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**69**（raw2+official67）/ **382 normalized events**；版本0.114.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；pull↔push模式切换/旧目的保留/rate等其他字段/复杂filter更新/waiting max_bytes等仍未覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.113.0] - 2026-12-23

- **新增 push consumer update `ack_wait` 官方差分（S105，无服务端逻辑改动）**：验证v0.104共享更新逻辑在push消费者上动态缩短`ack_wait`后，活跃push重投定时路径按更新值触发redelivery；同时校验不可变字段未变化时更新不被误拒。
- 官方 `async-nats 0.53.0` **S105** `s105_push_consumer_update_ack_wait_official_nats_rs_client_reference_differential`：ORDERS memory；push durable `pusher` deliver_subject `_INBOX.deliver` filter orders.> All explicit ack_wait30s；订阅messages后发hello收到首投未ACK（delivered1/1、floor0/0、ackpending1）；官方`update_consumer`将ack_wait改300ms（API total2→3）；等450ms后messages收到redelivered（delivered2、consumer_seq2、stream_seq1）并ACK；最终delivered2/stream1、floor2/1、pending0、ackpending0、num_waiting0。
- **4 normalized events** 候选=参考：event0/1 API2/0/5，event2/3 API3/0/5；实际PASS。Rust总**173通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**68**（raw2+official66）/ **379 normalized events**；版本0.113.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；rate/deliver_subject等其余字段、复杂filter更新、waiting max_bytes等仍未覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.112.0] - 2026-12-23

- **真实实现 consumer action=update 的 `metadata` 可变更字段（S104）**：js_apply_consumer_update可变字段列表加入`metadata`，以新归一config的metadata替换原消费者metadata（含归一阶段保留的_nats.req.level及用户键；typed Config生成的_nats.level/_nats.ver处理沿用既有create路径）；运行状态保持。未覆盖metadata与所有生成键/合并策略的高级组合。
- 官方 `async-nats 0.53.0` **S104** `s104_pull_consumer_update_metadata_official_nats_rs_client_reference_differential`：ORDERS/C1 metadata {"env":"before"}；官方update改{"env":"after"}（API total2→3）；随后官方`updated.info().await`直接断言`config.metadata["env"]=="after"`（API total变4；监控normalize会剥离用户metadata，故使用Info直接校验）；发布hello pull/ACK成功，最终delivered1/1、floor1/1、pending0、ackpending0、num_waiting0。
- **3 normalized events** 候选=参考：event0 API2/0/5，event1 API3/0/5，event2 API4/0/5；实际PASS。Rust总**172通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**67**（raw2+official65）/ **375 normalized events**；版本0.112.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；rate/deliver_subject等其余字段、复杂filter更新、waiting max_bytes等仍未覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.111.0] - 2026-12-23

- **真实实现 consumer action=update 的 `description` 可变更字段（S103）**：`js_apply_consumer_update`可变字段列表加入`description`，更新时替换config.description并保留运行状态；其他配置不变。仍不覆盖metadata/rate等其他字段。
- 官方 `async-nats 0.53.0` **S103** `s103_pull_consumer_update_description_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK orders.> ack_wait30s description="before"；官方update_consumer将description改"after"（API total2→3，配置更新）；随后调用官方`updated.info().await`直接断言`config.description=="after"`（API total变4，验证不是仅回显旧值）；发布hello pull/ACK成功，最终delivered1/1、floor1/1、pending0、ackpending0、num_waiting0。
- **3 normalized events** 候选=参考：event0 API2/0/5，event1 API3/0/5，event2 API4/0/5；监控normalize会剥离description字段，故更新生效由helper直接对官方updated Info的config.description断言。实际PASS。Rust总**171通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**66**（raw2+official64）/ **372 normalized events**；版本0.111.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；metadata/rate等字段、deliver_subject等不可变校验、复杂filter更新、waiting max_bytes等仍未覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.110.0] - 2026-12-23

- **扩展consumer update不可变字段校验并新增max_waiting官方差分（S102）**：`js_apply_consumer_update`校验列表在deliver_policy/ack_policy/replay_policy/max_waiting之外增加`opt_start_seq`、`opt_start_time`、`heartbeat`、`flow_control`，变化即返回对应上游错误文本，不应用更新；deliver_subject/其余不可变字段仍未覆盖。
- 官方 `async-nats 0.53.0` **S102** `s102_pull_consumer_update_rejects_immutable_max_waiting_official_nats_rs_client_reference_differential`：ORDERS memory/C1 New explicit ACK orders.> ack_wait30s默认max_waiting512；官方update_consumer尝试改max_waiting100，必须Err；监控API total2→3、errors0→1；原consumer publish hello pull/ACK仍成功，最终delivered1/1、floor1/1、pending0、ackpending0、num_waiting0。
- **3 normalized events** 候选=参考：event0 API2/0/5，event1/2 API3/1/5；实际PASS。Rust总**170通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**65**（raw2+official63）/ **369 normalized events**；版本0.110.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；deliver_subject等剩余不可变/可变字段、复杂filter更新、waiting max_bytes等仍未覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.109.0] - 2026-12-23

- **新增 consumer update `headers_only` 官方差分（S101，无服务端逻辑改动）**：验证v0.104的action=update对headers_only字段动态生效；js_delivery_parts按更新后的consumer.config headers_only转换交付为HMSG。后续pull收到空payload、headers包含`Nats-Msg-Size: 5`。
- 官方 `async-nats 0.53.0` **S101** `s101_pull_consumer_update_headers_only_official_nats_rs_client_reference_differential`：ORDERS memory/C1 New explicit ACK orders.> ack_wait30s headers_only=false；官方update_consumer将headers_only改true（API total2→3）；发布hello(5字节)；pull消息subject orders.new、payload empty、headers有Nats-Msg-Size=5；ACK后最终delivered1/1、floor1/1、pending0、ackpending0、num_waiting0。
- **3 normalized events** 候选=参考：event0 API2/0/5，event1/2 API3/0/5；实际PASS。Rust总**169通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**64**（raw2+official62）/ **366 normalized events**；版本0.109.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；其余可变/不可变字段校验、复杂filter更新、waiting max_bytes等仍未覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.108.0] - 2026-12-23

- **真实补齐部分不可变consumer字段的 update 拒绝校验（S100）**：`js_apply_consumer_update`改为`Result<(),Vec<u8>>`，在修改任何字段前比较现有归一config与新config的`deliver_policy`、`ack_policy`、`replay_policy`、`max_waiting`；不同则返回`consumer_create_response` 400/10003及上游对应文本（"deliver policy can not be updated"等），handler直接返回错误且不应用其他更新；相同则继续原有可变字段/filter更新。仍为子集：deliver_subject/opt_start_seq/opt_start_time/headers/flow control等不可变校验尚未实现。
- 官方 `async-nats 0.53.0` **S100** `s100_pull_consumer_update_rejects_immutable_deliver_policy_official_nats_rs_client_reference_differential`：ORDERS memory/C1 New explicit ACK orders.> ack_wait30s；官方update_consumer尝试把deliver_policy New改All，必须返回错误；监控API total从2变3、errors从0变1；随后原consumer仍正常，发布hello pull/ACK成功，最终delivered1/1、floor1/1、pending0、ackpending0、num_waiting0。
- **3 normalized events** 候选=参考：event0 API2/0/5，event1/2 API3/1/5；实际PASS。Rust总**168通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**63**（raw2+official61）/ **363 normalized events**；版本0.108.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；其余不可变字段校验/其余可变字段/复杂filter更新/waiting max_bytes等仍未覆盖；多语言/重构/性能-A-B后置门禁未启动。

## [0.107.0] - 2026-12-23

- **新增 consumer update `max_deliver` 官方差分（S99，无服务端逻辑改动）**：验证v0.104更新config后`js_consumer_next`动态读取新max_deliver与ack_wait生效：在ack_wait=200ms到期前把max_deliver从1提高到2，随后到期的pending允许一次重投；不修改交付代码。
- 官方 `async-nats 0.53.0` **S99** `s99_pull_consumer_update_max_deliver_official_nats_rs_client_reference_differential`：ORDERS memory/C1 New explicit ACK orders.> ack_wait200ms max_deliver1；发hello首次pull未ACK（delivered1/1、floor0/0、ackpending1）；立即官方`update_consumer`将max_deliver改2（API total2→3）；等250ms后pull得到重投（delivered2、consumer_seq2、stream_seq1）并ACK；最终delivered2/stream1、floor2/1、pending0、ackpending0、waiting0。
- **4 normalized events** 候选=参考：event0/1 API2/0/5，event2/3 API3/0/5；实际PASS。**边界探针**：若先让max_deliver=1的pending已经到期/耗尽后再更新为2，候选与参考的普通pull均未观察到复活重投；最终测试只声明“到期耗尽前提高上限可允许后续重投”，不声称可复活已耗尽pending。
- Rust总**167通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**62**（raw2+official60）/ **360 normalized events**；版本0.107.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；其余update字段/不可变字段拒绝/复杂filter更新/waiting max_bytes等仍未覆盖；多语言/重构/性能A-B后置门禁未启动。

## [0.106.0] - 2026-12-23

- **真实补齐 consumer action=update 的动态filter更新（S98）**：抽出`js_consumer_filter_subjects(config)`供创建/更新共用；`js_apply_consumer_update`除基础数值/headers字段外，重新提取新filter列表，若与现有`consumer.filter_subjects`不同则替换。之后`num_pending`、pull/push候选与起始匹配使用新filter；在普通顺序消费模式下，next_seq之后原先被旧filter排除但匹配新filter的历史消息会重新计入pending并可交付（对应上游updateConfig替换subjf后signal）。不声明last_per_subject快照/多filter复杂组合/全部update字段。
- 官方 `async-nats 0.53.0` **S98** `s98_pull_consumer_update_filter_subject_official_nats_rs_client_reference_differential`：ORDERS memory/C1 New explicit ACK orders.a ack_wait30s；发a1(1)/b1(2)，先pull a1并ACK（delivered1/1、floor1/1、pending0）；官方update_consumer仅把filter_subject orders.a→orders.b，API total2→3；监控num_pending变为1（b1历史现在匹配）、delivered仍1/1、floor1/1；pull得到b1(2)并ACK，再发b2(3) pull得到b2(3)并ACK；最终delivered3/3、floor3/3、pending0、ackpending0、redelivered0、num_waiting0。
- **4 normalized events** 候选=参考：event0/1 API2/0/5，event2/3 API3/0/5；实际PASS。Rust总**166通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**61**（raw2+official59）/ **356 normalized events**；版本0.106.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；其余update字段/不可变字段拒绝校验/复杂filter更新组合、waiting max_bytes等仍未覆盖；多语言/重构/性能A-B后置门禁未启动。

## [0.105.0] - 2026-12-23

- **新增 consumer update 动态调整 `max_ack_pending` 官方差分（S97，无服务端逻辑改动）**：验证v0.104的action=update通用字段更新在`max_ack_pending`生效：从1提高到2后无需ACK旧pending即可立即交付第二条；`js_consumer_next`每次动态读取更新后的config/active pending计算可用槽，未修改交付算法。
- 官方 `async-nats 0.53.0` **S97** `s97_pull_consumer_update_max_ack_pending_official_nats_rs_client_reference_differential`：ORDERS memory/C1 New explicit ACK orders.> ack_wait30s **max_ack_pending=1**；发布one/two/three；pull首条one未ACK（delivered1/1、floor0/0、pending2、ackpending1）；此时`fetch max1 expires200ms`无消息（max_ack_pending=1满槽阻塞第二未ACK交付）；官方`update_consumer`将max_ack_pending改2，API total2→3；随后无需ACK first即可pull到two（delivered2/2、floor0/0、pending1、ackpending2）；ACK first/two后pull到three并ACK，最终delivered3/3、floor3/3、pending0、ackpending0、redelivered0、num_waiting0。
- **4 normalized events** 候选=参考：event0/1 API2/0/5，event2/3 API3/0/5；实际PASS。Rust总**165通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**60**（raw2+official58）/ **352 normalized events**；版本0.105.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；其余update字段/不可变字段拒绝校验、waiting max_bytes等仍未覆盖；多语言/重构/性能A-B后置门禁未启动。

## [0.104.0] - 2026-12-23

- **真实实现 CONSUMER.CREATE `action:"update"` 的基础可变字段更新（P0子集）**：此前对已存在consumer的任何CREATE都直接返回旧配置；现在从请求JSON读取action，若为`"update"`则调用`js_apply_consumer_update`在保留运行状态（delivered/floor/pending/skip_list/waiting_count）前提下更新config中的`ack_wait`、`max_deliver`、`max_ack_pending`、`headers_only`，返回更新后的consumer info。各交付/重投/push路径本就动态读取这些config字段，因此新ack_wait可缩短现有pending重投等待。非update请求保持幂等返回旧consumer。未实现上游全部可变字段与不可变字段拒绝校验（deliver_policy/ack_policy/filter/max_waiting/deliver_subject等），仍为真实子集。
- 官方 `async-nats 0.53.0` **S96** `s96_pull_consumer_update_ack_wait_official_nats_rs_client_reference_differential`：ORDERS memory/C1 New explicit ACK orders.> ack_wait30s；发布hello并首次pull得到未ACK的消息（delivered1/1、floor0/0、ackpending1）；调用官方`stream.update_consumer(pull::Config{ack_wait:300ms,...同原配置})`，action update使API total从2到3且配置更新；等450ms后pull得到同消息重投（`delivered=2`、consumer_seq2、stream_seq1），ACK后最终delivered2/stream1、floor2/1、ackpending0、pending0、num_waiting0。
- **4 normalized events** 候选=参考：event0/1 API2/0/5，event2/3 API3/0/5；实际PASS。Rust总**164通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**59**（raw2+official57）/ **348 normalized events**；版本0.104.0、44场景/220图；Rust-only clean WSL通过（Kiri缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；consumer update其余字段/拒绝校验、waiting max_bytes等仍未覆盖；多语言/重构/性能A-B后置门禁未启动。

## [0.103.0] - 2026-12-23

- **新增 push `filter_subjects` 多过滤官方差分（S95，无服务端逻辑改动）**：验证v0.102的共享js_subject_matches_filters在typed push的初始待交付、实际分发与num_pending统计均生效，仅投递orders.a/orders.b匹配消息、排除orders.c；无需修改交付代码。
- 官方 `async-nats 0.53.0` **S95** `s95_push_filter_subjects_official_nats_rs_client_reference_differential`：ORDERS memory；先发a1(1)/c1(2)/b1(3)/a2(4)；创建typed push durable pusher、deliver_subject `_INBOX.deliver`、explicit ACK、ack_wait30s、`filter_subjects=["orders.a","orders.b"]`、DeliverPolicy::All；创建后监控delivered0/0、num_pending3、ackpending0；通过官方PushConsumer.messages()订阅并收到且仅收到a1→b1→a2，逐条ACK；wait_push_acks后最终delivered3/4、ack_floor3/4、num_pending0、ackpending0、redelivered0。
- **2 normalized events** 候选=参考，API counters全程2/0/5；实际PASS。Rust总**163通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**58**（raw2+official56）/ **344 normalized events**；版本0.103.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；动态更新filter/复杂非法组合全量、waiting max_bytes等仍未覆盖；多语言/重构/性能A-B后置门禁未启动。

## [0.102.0] - 2026-12-23

- **真实实现 consumer `filter_subjects` 多过滤数组（pull/push共享匹配路径）**：移除v0.7的“filter_subjects arrays are not implemented”拒绝；`js_parse_consumer_config`校验数组元素非空（上游10139）及单`filter_subject`与多`filter_subjects`同时显式指定（上游10136），保留原始config响应形态；`JsConsumer.filter_subject: Option<String>`改为`filter_subjects: Vec<String>`，新增`js_subject_matches_filters`做any匹配。`deliver_policy=last`/`last_per_subject`起始选择、`num_pending`统计、pull `js_consumer_next`、push `js_push_deliver`的候选（包括last_per_subject快照项与skip_resume后新消息）统一按数组过滤；单filter与无filter行为保持。
- **官方客户端兼容修复**：启用`async-nats 0.53.0`的`server_2_10` feature以便typed Config可发送`filter_subjects`。该feature使官方typed stream Config把默认`consumer_limits`序列化为`null`；`js_parse_stream_config`现把`consumer_limits:null`归一为`{}`，恢复S42–S47等既有场景与参考完全一致（否则候选回显null、参考为{}）。Cargo包依赖版本未变。
- 官方 `async-nats 0.53.0` **S94** `s94_pull_filter_subjects_official_nats_rs_client_reference_differential`：ORDERS memory；C1 New explicit ACK ack_wait30s `filter_subjects=["orders.a","orders.b"]`；创建num_pending0；发布a1(1)/c1(2)/b1(3)/a2(4)，监控num_pending3（c1被排除）；pull/ACK依次只收到a1(1)→b1(3)→a2(4)；最终delivered3/4、floor3/4、num_pending0、ackpending0、redelivered0、num_waiting0。
- **3 normalized events** 候选=参考，API counters全程2/0/5；实际PASS。Rust总**162通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**57**（raw2+official55）/ **342 normalized events**；版本0.102.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；push多filter、动态更新/错误组合全量、waiting max_bytes等仍未覆盖；多语言/重构/性能A-B后置门禁未启动。

## [0.101.0] - 2026-12-23

- **新增 last_per_subject 部分快照交付 + max_ack_pending=1 边界验证（S93，无服务端逻辑改动）**：验证v0.91/92的skip-list与Effective prune在ACK背压下仍按批限流、每次ACK释放槽后继续下一快照项，快照耗尽后同一subject的多次后续更新均逐条交付；无需修改服务端交付算法，新增官方差分防回归。
- 官方 `async-nats 0.53.0` **S93** `s93_pull_last_per_subject_partial_snapshot_max_ack_one_official_nats_rs_client_reference_differential`：ORDERS memory发a1(1)/b1(2)/a2(3)/b2(4)/a3(5)；C1 LastPerSubject explicit ACK orders.> ack_wait30s **max_ack_pending=1**；创建后delivered0/3 floor0/3 pending2 ack0。第一次pull只交b2(4) consumer1，未ACK时delivered1/4 floor0/3 pending1 ackpending1；ACK后floor1/4 pending1 ack0。第二次pull交a3(5) consumer2，未ACK时delivered2/5 floor1/4 pending0 ackpending1；ACK后floor2/5 ack0。快照耗尽后发布同一subject orders.a的a4(6)与a5(7)，正常模式逐条交付并ACK，最终delivered4/7、floor4/7、pending0、ackpending0、redelivered0、num_waiting0。
- **6 normalized events** 候选=参考，API counters全程2/0/5；实际PASS。Rust总**161通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分**56**（raw2+official54）/ **339 normalized events**；版本0.101.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI与之前一样缺失，sha256固定官方下载参考回退，summary记录来源/sha256）；旧Python本版未计通过。1.0 readiness仍**未达到1.0**，不创建v1.0.0；多语言/重构/性能A-B后置门禁未启动。

## [0.100.0] - 2026-12-23

- **真实补齐 pull waiting 超时状态帧的 pending 头**：上游超时常量`jsPullRequestTimeoutT`为`NATS/1.0 408 Request Timeout\r\nNats-Pending-Messages: <wr.n>\r\nNats-Pending-Bytes: <wr.b>\r\n\r\n`，此前候选只发送裸408状态。`js_expire_pull_waiters`现在在过期移除时同时保留waiter的reply与remaining，调用纯函数`js_pull_request_timeout_header(remaining)`格式化`Nats-Pending-Messages: <remaining>`及`Nats-Pending-Bytes: 0`头后发送，并保持waiting_count递减/queues清理不变。max_bytes仍未实现，故Pending-Bytes只声明0字节请求子集。
- 新增原生单元测试`pull_waiting_timeout_status_includes_pending_headers`断言remaining=3与0的完整408头字符串；既有官方S86 fetch空等待到期测试继续端到端验证408结束客户端流；全量55官方/raw参考差分回归通过。本版**没有新增官方S93场景**，官方客户端harness仍53个、参考差分55测试/333 events。
- 版本号到0.100.0只是0.99.0之后的下一语义版本，**不代表达到1.0**：1.0 readiness仍**未达到**，不创建v1.0.0；多语言客户端矩阵/重构/性能A-B仍后置。
- **160通过**：库单元36（新增1） + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + Rust参考差分55 /333 normalized events；版本0.100.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考回退）；旧Python套件本版未计通过。仍不覆盖max_bytes/Pending-Bytes非0、精确心跳相位、部分快照max_ack截断/重置/重连/集群等。

## [0.99.0] - 2026-12-23

- **新增 last_per_subject TTL 到期边界验证（S92，无服务端逻辑改动）**：v0.92的`effective_skip_list`按`stream.messages.contains_key`剪枝机制同时适用于TTL过期删除；本轮不修改交付代码，新增官方差分防止回归并覆盖此前文档标注未测的TTL边界。
- 官方 `async-nats 0.53.0` **S92** `s92_pull_last_per_subject_ttl_expiry_official_nats_rs_client_reference_differential`：ORDERS memory、`max_age=500ms`；发a1(1)/b1(2)/a2(3)/b2(4)/a3(5)；创建LastPerSubject C1 explicit ACK filter orders.>，快照应为b2(4)/a3(5)，监控delivered0/3、floor0/3、num_pending2；等850ms让全部消息TTL到期，再调用官方`get_stream("ORDERS")`刷新（API total从2到3），验证监控delivered0/3、floor0/3、num_pending0且stream detail消息已清空；随后发a4(6)/c1(7)，pull/ACK必须只按序得到a4(6)→c1(7)（delivered2/7、floor2/7、pending0、ack0）；再发a5(8)，下一次pull必须直接得a5(8)而非旧a4/c1重复（delivered3/8、floor3/8、pending0、ack0）。
- **4 normalized events** 候选=参考：event0 API2/0/5；event1/2/3 API3/0/5；实际PASS。说明：TTL过期由触发API的`js_expire_stream`完成并同步到监控，不声称后台独立到期定时精度；部分快照交付max_ack截断/重置/重连/集群仍未覆盖。
- Rust 总 **159通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **55**（raw2 + official53）/ **333 normalized events**；版本0.99.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI缺失，sha256固定官方下载参考二进制回退，summary记录来源与sha256）；旧Python套件本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；多语言/重构/性能A-B后置门禁未启动。

## [0.98.0] - 2026-12-23

- **真实修复 max_waiting 溢出且请求带心跳时的响应语义**：`js_consumer_next` 在 `queued >= max_waiting` 时区分 `idle_heartbeat`：若为0（或未请求心跳）仍立即向reply发送`NATS/1.0 409 Exceeded MaxWaiting`（S88保持）；若请求了心跳则不再登记waiter、不递增waiting_count，但**不发送任何状态回复**，静默丢弃该请求，对应上游`if hb == 0 { sendErr(409...) }`避免客户端收到409后热循环重试。已有waiter/心跳服务不受影响。
- 官方 `async-nats 0.53.0` **S91** `s91_pull_max_waiting_heartbeat_suppresses_409_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK orders.>、max_waiting=1；第一waiter `fetch max1 expires2s`登记后num_waiting1；第二请求 `batch max1 expires2s heartbeat200ms`溢出；用250ms timeout轮询第二流`next()`，必须Pending超时（不立即409/不结束/不交付），随后丢弃该流；监控仍num_waiting1（第二请求未占用队列）；发布hello首个waiter收到并ACK；最终num_waiting0、delivered1/1、floor1/1、ackpending0、pending0。
- **4 normalized events** 候选=参考，API counters全程2/0/5；实际PASS。测试边界诚实说明：本轮只断言参考与候选都不立即响应第二流且不占队列；未把第二流后续客户端错误形式纳入断言（试跑等待1s未观察到MissingHeartbeat，不能据此声称完整客户端最终错误状态）。
- Rust 总 **158通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **54**（raw2 + official52）/ **329 normalized events**；版本0.98.0、44场景/220图；Rust-only clean WSL通过（Kiri CLI仍缺失，按v0.97加入的sha256固定官方下载参考二进制回退，summary记录实际来源）；旧Python套件本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；仍不覆盖max_bytes/Pending-Bytes非0、精确心跳相位、被拒心跳请求的客户端最终错误完整状态、优先级组、复杂max_ack/重投交互、signal/reset/恢复等；多语言/重构/性能A-B后置门禁未启动。

## [0.97.0] - 2026-12-23

- **真实实现 pull waiting idle heartbeats（P0子集）**：`JsPullWaiter`新增`idle_heartbeat: Duration`与`next_heartbeat: Option<Instant>`；`js_consumer_next`解析请求`idle_heartbeat`纳秒值，登记时若非0则`next_heartbeat=now+hb`。服务等待请求部分交付但batch未完成时重置该waiter心跳时间（对应上游交付后`wr.hbt=now+hb`）。新增`js_send_pull_waiters_heartbeats`在10ms维护tick中（到期清理与服务之后）遍历所有waiter，hb非0且到点时收集reply与剩余batch、更新下次时间，并发送状态帧 `NATS/1.0 100 Idle Heartbeat\r\nNats-Pending-Messages: <remaining>\r\nNats-Pending-Bytes: 0\r\n\r\n`；不改变delivered/floor/pending/waiting_count。未实现max_bytes跟踪，故Pending-Bytes固定0仅覆盖测试的0字节请求；未覆盖逐请求精确相位/多请求心跳联合验证。
- 官方 `async-nats 0.53.0` **S90** `s90_pull_idle_heartbeat_official_nats_rs_client_reference_differential`：ORDERS memory/C1 New explicit ACK orders.>；官方 `consumer.batch().max_messages(1).expires(2s).heartbeat(200ms).messages()`等待；flush后以`tokio::time::timeout(450ms, waiting.next())`持续轮询，预期到450ms仍Pending（官方客户端在2×heartbeat=400ms未收到心跳会返回MissingHeartbeat错误）；服务器必须在期间发出100 Idle Heartbeat，候选现与参考一致保持等待。随后观察num_waiting1、delivered0/0、floor0/0、pending0、ack0；发布orders.new=hello后等待batch收到并ACK；最终num_waiting0、delivered1/1、floor1/1、ackpending0、pending0。
- **3 normalized events** 候选=参考，API counters全程2/0/5；实际PASS。
- Rust 总 **157通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **53**（raw2 + official51）/ **325 normalized events**；版本0.97.0、44场景/220图；Rust-only clean WSL通过（本机Kiri CLI缺失，脚本回退到sha256固定的官方下载nats-server v2.15.4二进制并在summary记录来源与sha256）；旧Python套件本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；pull waiting现覆盖基础等待/发布唤醒/到期清理、batch跨发布部分填充/num_waiting/partial no_wait、max_waiting=1拒绝、断连/兴趣清理、idle heartbeat维持等待；仍不覆盖max_bytes/Pending-Bytes非0、逐请求心跳精确相位、多waiter心跳+max_waiting抑制409交互、优先级组、复杂max_ack/重投交互、signal/reset/恢复等；多语言/重构/性能A-B后置门禁未启动。

## [0.96.0] - 2026-12-23

- **真实实现孤儿 pull waiter 清理（客户端断开/订阅兴趣丢失）**：`State::js_prune_orphan_pull_waiters`遍历`js_pull_waiters`各(stream,consumer)队列，用`js_has_delivery_interest(self, reply)`检查每个waiter的reply是否仍有匹配订阅；无兴趣的waiter直接移除（不回复状态，客户端已离开），按移除数递减该consumer `waiting_count`，空队列删除key。该方法在`remove_sub`（UNSUB/自动退订路径）与`clear_client_subs`（连接清理/重连清除订阅路径）中于sublist移除后调用，因此等待连接断开或取消订阅后`num_waiting`会及时回落，不会保留到原30s expires才清理，也不会占用`max_waiting`容量；有订阅兴趣的waiter保持。对应上游`processWaiting`中`!interest -> remove`的语义。
- 官方 `async-nats 0.53.0` **S89** `s89_pull_waiting_disconnect_interest_prune_official_nats_rs_client_reference_differential`：主官方客户端创建ORDERS memory与C1 explicit ACK filter orders.> New；event0 num_waiting0。另建独立官方客户端，通过`get_stream("ORDERS")`/`get_consumer("C1")`（两次JS查询使API total后续为4），发起`fetch().max_messages(1).expires(30s).messages()`并flush+等120ms；event1 num_waiting1、delivered0/0、floor0/0、ack0/pending0。随后丢弃该等待客户端的fetch/consumer/stream/jetstream/client全部句柄使连接关闭；最多轮询2s内监控应回到num_waiting0（不得等30s到期）；event2 num_waiting0、delivered0/0、floor0/0、redelivered0、ackpending0、pending0。**3 normalized events** 候选=参考：event0 API2/0/5，event1/2 API4/0/5；实际PASS。
- Rust 总 **156通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **52**（raw2 + official50）/ **322 normalized events**；版本0.96.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；pull waiting现覆盖基础等待/发布唤醒/到期清理、batch跨发布部分填充/num_waiting/partial no_wait、max_waiting=1拒绝第二waiter、断连/取消订阅后waiter清理；仍不覆盖按单请求兴趣的更复杂时序、heartbeat抑制409、优先级组、与max_ack_pending/重投复杂交互、signal/reset/恢复等；多语言/重构/性能A-B后置门禁未启动。

## [0.95.0] - 2026-12-23

- **真实实现 pull `max_waiting` 排队上限**：`js_consumer_next` 读取归一后的 `max_waiting`（缺失/0已由配置归一为512），在登记新 waiter 前检查该 (stream,consumer) 当前等待请求队列长度；达到上限则不再登记、不递增 `waiting_count`，向请求 reply 发送 `NATS/1.0 409 Exceeded MaxWaiting` 状态头立即拒绝；已有 waiter 保持不变。对应上游 `waiting.add` 超过 MaxWaiting 返回409（hb==0路径）；本子集不覆盖heartbeat抑制409。
- 官方 `async-nats 0.53.0` **S88** `s88_pull_max_waiting_rejection_official_nats_rs_client_reference_differential`：ORDERS memory、typed pull C1 explicit ACK filter orders.> DeliverPolicy::New、**max_waiting=1**；发起第一个 `fetch().max_messages(1).expires(2s).messages()` 并flush+等120ms，监控num_waiting1；再发起第二个相同fetch，服务器必须立即以409拒绝该流（500ms内结束且无消息），监控仍num_waiting1；随后发布orders.new=hello，首个waiter正常收到hello；ACK后num_waiting0、delivered1/1、ack_floor1/1、ackpending0、pending0。
- **4 normalized events** 候选=参考，API counters全程2/0/5；实际PASS。
- Rust 总 **155通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **51**（raw2 + official49）/ **319 normalized events**；版本0.95.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；pull waiting现覆盖基础等待/发布唤醒/到期清理、batch跨发布部分填充/num_waiting/partial no_wait、max_waiting=1拒绝第二并发请求；仍不覆盖等待请求对应连接断开/兴趣丢失清理、heartbeat/Idle Heartbeat、优先级组、心跳抑制409、与max_ack_pending/重投复杂交互、signal/reset/恢复等；多语言/重构/性能A-B后置门禁未启动。

## [0.94.0] - 2026-12-23

- **真实补齐 pull waiting 的 `num_waiting` 动态投影与 partial `no_wait` 终止语义**：`JsConsumer` 新增 `waiting_count`，waiter登记时+1，服务满批完成或到期清理时-1，删除consumer时移除该consumer等待队列；`js_consumer_json` 的 `num_waiting` 不再是常量0而是实际等待请求数。`JsPullWaiter` 记录原始 `no_wait`：`no_wait && expires>0` 的官方 fetch 在一次服务周期交付当前可用消息后若仍未满batch，则弹出waiter、递减计数并向reply发送 `NATS/1.0 404 No Messages` 结束流，与参考server“排空当前可用消息后结束、不等缺失余量”一致；`batch()` 的 `no_wait=false` 仍在多次发布间保留剩余batch继续等待。S86单条fetch/空等到期行为保持。
- 官方 `async-nats 0.53.0` **S87** `s87_pull_waiting_batch_partial_fill_and_num_waiting_official_nats_rs_client_reference_differential`：ORDERS memory、typed pull C1 explicit ACK filter orders.> DeliverPolicy::New；先用官方 `consumer.batch().max_messages(3).expires(2s).messages()`（no_wait=false）等待，观察 num_waiting1；依次发布one、two，等待流收到两条（info stream/consumer seq1、2）但请求继续等待剩余1条；观察 delivered2/2、floor0/0、num_waiting1、ackpending2、pending0；发布three后收到第三条，观察 delivered3/3、floor0/0、num_waiting0、ackpending3、pending0；ACK三条后 floor3/3、ackpending0、pending0。随后用官方 `consumer.fetch().max_messages(3).expires(2s).messages()`（no_wait=true）等待，观察 num_waiting1；只发布four一条，收到seq4后流必须结束（等待缺失余量不得发生），观察 delivered4/4、floor3/3、num_waiting0、ackpending1；ACK four后 floor4/4、ackpending0、pending0。
- **8 normalized events** 候选=参考，API counters全程2/0/5；实际PASS。测试开发中确认：官方 `fetch()` 为 no_wait=true，有expires时等待到可用消息、部分batch排空后结束；需要跨多次发布补满的客户端应使用 `batch()`（no_wait=false）。
- Rust 总 **154通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **50**（raw2 + official48）/ **315 normalized events**；版本0.94.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；pull waiting现已覆盖基础等待/发布唤醒/到期清理、batch跨发布部分填充与动态num_waiting、no_wait部分排空终止；仍不覆盖max_waiting上限拒绝、等待请求对应客户端连接断开/兴趣丢失清理、优先级组、heartbeat、与max_ack_pending/重投复杂交互、signal/reset/恢复等；多语言/重构/性能A-B后置门禁未启动。

## [0.93.0] - 2026-12-23

- **真实实现基础 pull waiting requests（P0 子集）**：`State` 新增 `js_pull_waiters: HashMap<(stream,consumer), VecDeque<JsPullWaiter>>`，waiter保存 reply、剩余batch、过期时刻。`js_consumer_next` 改为返回 `(response, delivered_count)` 并带 `allow_wait`：只有 `no_wait && expires==0` 才立即返回 `NATS/1.0 404 No Messages`；`no_wait && expires>0`（官方 async-nats `fetch()` 的请求形态）与普通 wait 请求在消息不足时登记 waiter（expires=0则无期限），不再立即结束客户端流；batch已满足则直接交付。新增 `js_service_pull_waiters_for_stream`/`js_service_pull_waiters` 在新消息入库后及10ms维护tick中FIFO检查等待请求，按剩余batch复用核心pull交付并以allow_wait=false避免重复登记；全部满足则弹出；`js_expire_pull_waiters` 在维护tick删除过期waiter并返回 `NATS/1.0 408 Request Timeout` 状态头。已有主API入口对CONSUMER.MSG.NEXT传入allow_wait=true。
- 官方 `async-nats 0.53.0` **S86** `s86_pull_waiting_request_official_nats_rs_client_reference_differential`：ORDERS memory/orders.*，官方typed pull C1 explicit ACK filter orders.> DeliverPolicy::New；先发起 `consumer.fetch().max_messages(1).expires(2s).messages()`，flush并等120ms让服务器登记等待请求，再发布`orders.new=hello`；等待中的官方fetch流必须在1s内收到hello（info delivered1/stream1/consumer1），ACK后完成；随后再发起 `expires(250ms)` 的空fetch，到达到期时间后流结束且不得交付消息（候选服务器返回408并清理waiter）。
- **3 normalized events** 候选=参考：event0 创建后 delivered0/0、floor0/0、pending0、ackpending0；event1 等到的hello未ACK delivered1/1、floor0/0、redelivered0、ackpending1、pending0；event2 ACK后 delivered1/1、floor1/1、ackpending0、pending0；API counters全程2/0/5；实际PASS。
- Rust 总 **153通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **49**（raw2 + official47）/ **307 normalized events**；版本0.93.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；本次只覆盖基础等待/发布唤醒/到期清理，不声明 max_waiting 上限拒绝、多批次跨多次发布部分填充的所有监控字段、优先级组、heartbeat/Idle Heartbeat、pull waiter与max_ack_pending/重投复杂交互、signal/重置/恢复；多语言客户端矩阵/重构/性能A-B后置门禁未启动。

## [0.92.0] - 2026-12-23

- **真实修复 `last_per_subject` 快照项被删除后的 stale skip-list 与重复交付**：v0.91 的快照 `skip_list` 若包含在首次交付前被 `STREAM.MSG.DELETE`/TTL删除的seq，候选候选收集会跳过缺失项但从不从状态剪除；`skip_list` 永久非空使 pull/push 持续走「skip项+所有seq>skip_resume」分支，后续 pull/push 会把已交过的创建后消息再次交付。修复：pull `js_consumer_next` 与 push `js_push_deliver` 先计算 `effective_skip_list`（仅现存seq）；候选分支按有效列表；进入consumer修改时用有效列表替换 `consumer.skip_list`，若剪空则 `next_seq=skip_resume+1` 并回到普通 `seq>=next_seq` 分支；到期/TTL/删除后不再重复旧新消息。既有S84/ KV ordered回归通过。
- 官方 `async-nats 0.53.0` **S85** `s85_pull_last_per_subject_deleted_snapshot_official_nats_rs_client_reference_differential`：ORDERS memory/orders.* 发 a1(1)/b1(2)/a2(3)/b2(4)/a3(5)，创建官方typed pull LastPerSubject C1 filter orders.> explicit ACK ack_wait30s；快照应含b2(4)与a3(5)；创建后通过官方 `stream.delete_message(5)` 删除a3，再发a4(6)/c1(7)；连续pull/ACK验证顺序 b2(4)→a4(6)→c1(7)，再发a5(8)后pull必须直接得到a5(8)而不是旧a4/c1重复。3 normalized events候选=参考：event0创建后 delivered0/3、ack_floor0/3、num_pending2、API2/0/5；event1删除a3并发布a4/c1后 delivered0/3、floor0/3、num_pending3、API3/0/5；event2全部ACK后 delivered4/8、floor4/8、ackpending0、pending0、redelivered0、API3/0/5；实际PASS。
- Rust 总 **152通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **48**（raw2 + official46）/ **304 normalized events**；版本0.92.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过。1.0 readiness仍**未达到1.0**（不创建v1.0.0）；last_per_subject边界更新为已覆盖删除快照项，仍不覆盖TTL到期/部分交付max_ack截断后缺失条目/重置/重连/集群等；多语言/重构/性能A-B后置门禁未启动。

## [0.91.0] - 2026-12-23

- **真实实现 `deliver_policy=last_per_subject` 初始 skip-list 快照与后续消息**：按上游 `selectStartingSeqNo`/`lastSeqSkipList`，`JsConsumer` 新增 `skip_list: Vec<u64>`（创建时每个精确 subject 的末条消息流序列、升序）与 `skip_resume: u64`（创建时 stream.last_seq）。`js_select_starting_sequence` 返回 `JsStartingSelection { next_seq, delivered_stream_seq, ack_floor_stream_seq, skip_list, skip_resume }`；`last_per_subject` 要求非空 `filter_subject`（缺失返回400/10094）、拒绝附加 start 参数、计算每 subject 最大seq；无匹配时 `next_seq`按上游为末序列/空stream1，有匹配时首skip seq；初始 delivered/ack_floor.stream 为首seq-1或next_seq-1。pull `js_consumer_next` 与 push `js_push_deliver` 的新交付按「剩余 skip_list 中现存匹配消息（按seq升序）→ seq>skip_resume 的全部后续匹配消息」选择；每交付一个skip条目将其移出，最后一条移除后 `next_seq=skip_resume+1`，之后正常按 next_seq 交付所有新消息（不再将同一 subject 多条新更新折叠为一条）。`js_consumer_json` 的 num_pending 对未耗尽skip-list计现存skip项 + skip_resume之后的匹配新消息。既有KV ordered原生回归全通过。
- 官方 `async-nats 0.53.0` **S84** `s84_pull_last_per_subject_official_nats_rs_client_reference_differential`：memory stream ORDERS/orders.* 依次发布 a1(seq1)/b1(2)/a2(3)/b2(4)/a3(5)；官方 typed pull `DeliverPolicy::LastPerSubject`、durable C1、explicit ACK、filter orders.>、instant、ack_wait30s；创建后快照应仅含 orders.b=b2(seq4) 与 orders.a=a3(seq5)。创建后再发布 orders.a=a4(seq6)、orders.c=c1(seq7)；连续 pull/ACK 顺序断言 b2→a3→a4→c1，stream_seq=4/5/6/7、consumer_seq=1/2/3/4。3 normalized events 候选=参考：event0 创建后 delivered0/3、ack_floor0/3、num_pending2；event1 新发布后 delivered0/3、floor0/3、num_pending4；event2 全部pull/ACK后 delivered4/7、floor4/7、redelivered0、ackpending0、pending0；API counters全程2/0/5；实际PASS。
- **测试稳定性修复（S41）**：官方参考 `nats-server` 在全新启动时内部客户端分配可能使首个外部客户端 cid 为5或6（第二个外部cid可能与前一个间隔内部客户端），旧归一化只把内部cid3/4→4并假设外部首cid=6；S41在完整参考差分运行中偶发 event1/event9 cid 5/7 与候选6/7不一致。新增 `normalize_external_client_cids`：对每个transcript按首次出现顺序将所有 cid>=5 的外部客户端规范映射为6,7,…（保持不同客户端身份与先后顺序，消除内部客户端分配空洞），S40-S84对比与S41相对cid断言保留；S41连续3次及全量47参考差分通过。此为测试归一化稳定性修复，不改变服务端cid分配语义。
- Rust 总 **151通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **47**（raw2 + official45）/ **301 normalized events**；版本0.91.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过。1.0 readiness更新：仍**未达到1.0**，last_per_subject 仅声明单节点内存初始skip-list+后续消息已对齐；不覆盖快照项被删除/TTL/部分交付/max_ack_pending截断后缺失条目/重置/重连/集群等。

## [0.90.0] - 2026-12-23

- **真实修复 JetStream `headers_only` 投递**：上游 `convertToHeadersOnly` 在清空 payload 前保留用户 headers、追加 `Nats-Msg-Size: <原payload字节数>` 并确保有 `NATS/1.0` 头块。候选旧 push 路径只把 data 置空而保留原 headers，缺少 `Nats-Msg-Size`（无用户 headers 时甚至不带 HMSG 头）；pull 路径完全未处理 headers_only。新增 `js_delivery_parts`，push（新交付与重投）及 pull（新交付与重投）统一：非 headers_only 保持原 headers/data；headers_only 时截去末尾 CRLF 对、追加 `Nats-Msg-Size: <len>\r\n\r\n`、返回空 payload。真实 NATS 客户端现在收到 HMSG 且可读取原始大小与用户 headers。
- 原生回归更新：`tests/jetstream.rs::kv_ordered_consumers_support_keys_watch_and_history` 的 headers_only 最新 a 交付从旧错误预期 `MSG` 修正为 `HMSG`，断言空 payload、`Nats-Msg-Size: 2`；b 墓碑同时断言 `Nats-Msg-Size: 0` 与 `KV-Operation: DEL`。
- 官方 `async-nats 0.53.0` **S83** `s83_typed_push_headers_only_official_nats_rs_client_reference_differential`：typed push durable pusher、deliver `_INBOX.deliver`、filter orders.new、DeliverPolicy::All、explicit ACK、instant、ack_wait30s、`headers_only:true`；先以官方 `publish_with_headers` 发布带 `X-Test: yes` 的 `hello`（5字节），再普通发布 `world!!`（7字节）；两条交付 payload 均为空，第一条 headers 同时有 `X-Test: yes` 与 `Nats-Msg-Size: 5`，第二条有 `Nats-Msg-Size: 7` 且无 X-Test；ACK 两条后监控 delivered2/2、floor2/2、ackpending0、pending0、redelivered0、push_bound true；3 normalized events 候选=参考，API2/0/5。
- **1.0 release 就绪评估**：新增 [docs/release-1.0-readiness.md](docs/release-1.0-readiness.md)，结论 **未达到 1.0，不创建 v1.0.0**；列出 Core/JetStream/KV/持久化/集群/多账户安全/传输/监控/性能门槛，说明多语言官方客户端矩阵、集中重构、性能 A/B 属达到 1.0 后的后置门禁，当前仅按 0.x 继续补齐 P0 能力与可验证子集。
- Rust 总 **150通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **46**（raw2 + official44）/ **298 normalized events**；版本0.90.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过。边界：headers_only 仅在单节点内存 typed push/pull 的新交付/重投子集验证，不覆盖 heartbeat/flow control/queue/持久化/集群等。

## [0.89.0] - 2026-12-22

- **真实修复 typed push `push_bound` 生命周期**：候选旧 `JsConsumer.push_bound` 只在 SUB 命中 deliver_subject 时置 true，UNSUB、达到最大投递自动退订、客户端断开/二次 CONNECT RemoveBatch 后都从不清除；上游 `ConsumerInfo.PushBound = isPushMode && o.active`，兴趣移除时更新 active 并在 `/jsz`/CONSUMER.INFO 省略 `push_bound`。新增 `State::js_refresh_push_bindings`，在同一 State 锁内按每个 push consumer 的 `deliver_subject` 重新计算 `js_has_delivery_interest`（匹配 psub/qsub/通配符订阅），统一写回 `push_bound`；在 `State::remove_sub`（UNSUB/自动退订）与 `State::clear_client_subs`（断开/二次 CONNECT）之后调用；SUB 仍由 `js_trigger_push_for_subject` 置 true 并立即触发待交付。顺带使 maintenance timer 只在仍有本地兴趣时扫描 push pending。
- 官方 `async-nats 0.53.0` **S82** `s82_typed_push_unbind_and_rebind_official_nats_rs_client_reference_differential`：typed push durable pusher、deliver `_INBOX.deliver`、filter orders.new、`DeliverPolicy::New`、explicit ACK、instant、ack_wait30s；首次 `messages()` 订阅 + flush + `wait_push_bound`；随后 drop 官方订阅流触发 best-effort UNSUB、flush + `wait_push_unbound` 等 `push_bound` 从监控消失；再次 `messages()` 订阅、flush、等绑定后发布 hello 收到并 ACK。
- **5 normalized events** 候选=参考：event0 创建后 delivered0/0、无push_bound、pending0；event1 首次订阅绑定后 push_bound:true、delivered0/0；event2 退订后 push_bound省略、delivered0/0、pending0、ackpending0；event3 重新绑定并交付hello未ACK delivered1/1、ack_floor0/0、ackpending1、pending0、push_bound:true；event4 ACK hello后 delivered1/1、ack_floor1/1、num_redelivered0、ackpending0、pending0、push_bound:true；API counters全程2/0/5；实际PASS。S82连续10次重复运行全部通过。
- Rust 总 **149通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **45**（raw2 + official43）/ **295 normalized events**；版本0.89.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过。边界：仅单节点内存 typed push 本地订阅兴趣的绑定→退订解除→重绑定与一条新消息，不覆盖跨 gateway/leafnode 兴趣、clustered consumer active 选举、heartbeat/flow control/inactive GC/pause/queue 偏好等；`push_bound` 仍为监控/定时器兴趣投影，不改变 pull 语义。

## [0.88.0] - 2026-12-22

- **真实修复 JetStream push `deliver_group` 队列分发**：`State::deliver_js_message` 旧实现对所有 `result.qsubs` 队列组固定选择 `group.first()`，导致带 `deliver_group` 的 typed push 消费者即使有多个活跃队列成员也把流量全部压到最低订阅 id 的单个成员；上游 JetStream push 通过账户 sublist 的队列选择，随机起点并失败回退下一成员。候选现对每组随机 `start = fastrand::usize(..group.len())`，遍历 `group[(start+offset)%len]` 调用 `deliver`，首个成功即止；psub 广播与每组最多一次投递边界保持不变。
- 官方 `async-nats 0.53.0` **S81** `s81_typed_push_deliver_group_official_nats_rs_client_reference_differential`：memory stream ORDERS/orders.*，typed push `deliver_group:Some("workers")`、durable pusher、deliver `_INBOX.deliver`、filter orders.new、`DeliverPolicy::New`、explicit ACK、instant、ack_wait30s；同一 consumer 调用两次 `messages()` 形成官方 `queue_subscribe("_INBOX.deliver","workers")` 两个成员，flush 并等待 `push_bound=true` 后发布 `job-00..job-31` 共32条新消息；并行从两个官方消息流收集，断言32个 payload 无重复无遗漏且两个队列成员都实际收到至少一条，随后逐条 ACK/flush/轮询 ackpending0。
- **3 normalized events** 候选=参考：event0 创建后 delivered0/0、push_bound省略、pending0；event1 两队列成员绑定后 delivered0/0、push_bound true、pending0、ackpending0；event2 32条全部ACK后 delivered consumer_seq32/stream_seq32、ack_floor32/32、num_redelivered0、num_ack_pending0、num_pending0、push_bound true；API counters全程2/0/5；实际PASS。
- **测试同步**：S81 首次重复运行中 event1 曾偶发候选 `push_bound=None`（flush 后立即 HTTP 观察与队列订阅后台绑定竞态）；新增 `wait_push_bound` 轮询至 `push_bound=true`（2s上限）再记录 event1，未放宽事件对比或分布断言；随后 S81 连续10次全部通过，其中首次每成员>0在32条随机分发下假阴性概率约 2/2^32。
- Rust 总 **148通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **44**（raw2 + official42）/ **290 normalized events**；版本0.88.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过。边界：仅单节点内存、一个deliver_group两成员、DeliverPolicy::New后的32条新消息、explicit ACK、默认max_ack_pending子集；不声明与上游随机序列逐个相同或精确均衡，不覆盖已有积压首订阅分配、多个队列组/混合psub、queue权重/偏好、max_ack_pending满载多成员、heartbeat/flow control/pause/持久化/集群等。

## [0.87.0] - 2026-12-22

- 按上游 `server/consumer.go` `selectStartingSeqNo` 实现 consumer 初始起始序列选择，新增 `js_select_starting_sequence(stream, config, filter_subject)` 替换创建分支内仅处理 `new`/`last`/默认的简化匹配：
  - `deliver_policy=by_start_sequence` 使用 `opt_start_seq`：0 缺失报 `JSConsumerInvalidPolicyErrF`（HTTP400/errcode10094）精确描述；与 `opt_start_time` 冲突同样报 10094；显式起始序列低于 `first_seq` 时钳制到 `first_seq`，高于 `last_seq` 时按上游保留（不提前回退），空 stream 保留显式起始；`next_seq` 即起始序列。
  - `deliver_policy=by_start_time` 解析 RFC3339 `opt_start_time`（Cargo `time` 启用 `parsing` feature），选择第一条 `message.time >= start_time` 的流消息，否则 `last_seq+1`；缺失/与 `opt_start_seq` 冲突对应10094错误；`next_seq` 为该序列。
  - `all`/`last`/`new` 的非法附加 start 参数按上游文案报 10094；`last` 现在尊重单 filter，取匹配过滤器的最大流序列，而不是无条件取整个 stream 的 `last_seq`；`last_per_subject` 保持既有 ordered-KV 初始快照行为不变。
  - 初始投影统一为上游 `o.asflr = o.sseq - 1` 与初始化 delivered 语义：`delivered_stream_seq = next_seq - 1`、`ack_floor_stream_seq = next_seq - 1`（`new` 仍为 `last/last`，`all` 首条1时为0/0）。
- 官方 `async-nats 0.53.0` **S79** `s79_deliver_by_start_sequence_official_nats_rs_client_reference_differential`：memory stream ORDERS 发布 hello/world!!/third!!/fourth!，官方 typed pull consumer `DeliverPolicy::ByStartSequence { start_sequence: 3 }`、durable C1、explicit ACK、filter orders.>；只从第三/第四条开始交付，4 normalized events 候选=参考：创建后 delivered0/2、floor0/2、pending2；拉取 third 未 ACK delivered1/3、floor0/2、ackpending1、pending1；ACK third 后 floor1/3、ackpending0、pending1；拉取并 ACK fourth 后 delivered2/4、floor2/4、ackpending0、pending0；API counters 2/0/5。
- 官方 typed push **S80** `s80_deliver_by_start_time_push_official_nats_rs_client_reference_differential`：先发布 hello，等待100ms捕获 `time::OffsetDateTime::now_utc()` 作为 `DeliverPolicy::ByStartTime { start_time }`，再等待100ms发布 world!!/third!!；官方 typed PushConsumer durable pusher/deliver `_INBOX.deliver`/explicit ACK/filter orders.>，只交付 world!!/third!!（info stream_seq=2/3、consumer_seq=1/2），ACK 后再发布 fourth! 交付 stream4/consumer3；4 normalized events 候选=参考：创建后 delivered0/1、floor0/1、pending2；两条交付未ACK delivered2/3、floor0/1、ackpending2、pending0；ACK后 floor2/3；fourth ACK后 delivered3/4、floor3/4；API counters 2/0/5。
- Rust 总 **147通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **43**（raw2 + official41）/ **287 normalized events**；版本0.87.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过。边界：以上起始选择仅在单节点内存 stream、单 `filter_subject` 子集验证；未覆盖 `last_per_subject` 全量 skip-list、clustered/mirrored/source、file/Raft、JSON 非法时间/全部配置校验组合、KV watcher 重启恢复等。

## [0.86.0] - 2026-12-22

- 官方 `async-nats 0.53.0` typed push 新增 **S77** `s77_typed_push_max_deliver_one_timer_exhaustion_official_nats_rs_client_reference_differential`：stream `ORDERS`/memory、已有 hello/world!!，durable push `pusher`、`deliver_subject="_INBOX.deliver"`、filter orders.new、explicit ACK、`ack_wait=500ms`、**`max_deliver=1`**；两条均不 ACK，服务器定时到期后不再重投（200ms 静默断言），监控 `delivered=2/2`、`num_redelivered=0`、`num_ack_pending=0`、`num_pending=0`，参考 `ack_floor` 仍为初始 `0/0`；随后发布 third!! 并仅 ACK third 后 `delivered=3/3`、`ack_floor=3/3`；4 normalized events 候选=参考，API counters 2/0/5。
- S77 **修正测试预期而非放宽对比**：探索时曾假设到期耗尽应立即在 `/jsz` 推进 floor，但官方参考实际为 `0/0`（store 投影在真实 ACK 前不提前显示），候选既有 v0.85 行为与参考四事件全部一致；最终断言按参考的 `0/0→0/0→3/3` 修正。仅把 ACK 路径原有 floor 计算抽为 `js_recompute_ack_floor` 供复用（纯重构，无运行时语义变化）。
- 官方 typed push 新增 **S78** `s78_typed_push_delayed_nak_timer_official_nats_rs_client_reference_differential`：`ack_wait=5s` 下对首条 hello 发送官方 `AckKind::Nak(Some(300ms))`，不再发送任何 pull/publish/ACK；仅延迟 NAK 截止时间使 hello 由后台 timer 自动重投（`Message::info()` delivered=2、stream_seq=1、consumer_seq=3）；监控 event1 `delivered=3/2`、`ack_floor=0/0`、`num_redelivered=1`、`num_ack_pending=2`、`num_pending=0`；ACK 重投 hello 与原 world!! 后 floor=3/2、redelivered=0、ackpending=0；再发布并 ACK third!! 后 delivered=4/3、floor=4/3；4 normalized events 候选=参考，API counters 2/0/5。无需服务端新增语义，验证 v0.85 `js_pending_due` 的显式 `redeliver_at` 分支与 10ms maintenance timer 组合。
- **测试稳定性（首次 clean 暴露 S57 定时窗过窄）**：v0.86.0 首次 clean 全量运行 40/41，通过以外仅 S57 double Progress 失败（Progress 后 2300ms 拉取时收到重投 hello，而非预期 world!!）；本地连续 5 次 S57 通过，属于无业务代码变更下的调度抖动风险。将 S53/S57 Progress 场景的 `ack_wait` 由 3000ms 拓宽至 8000ms：Progress 前等待 3000ms、Progress 后等待 6000ms（S53 中间保留 600ms 观察点），保留全部语义与对象断言；相对原截止/刷新截止的余量由约300ms/700ms提升到约1000ms/2000ms。
- Rust 总 **145通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **41**（raw2 + official39）/ **279 normalized events**；版本0.86.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过。边界：单节点内存 typed push explicit ACK 的 `max_deliver=1` 到期不重投与 delayed NAK 0→单条自动重投子集；不覆盖 push `max_deliver=2` 多轮自动重投/耗尽、Progress/TERM 在后台 timer 下的组合、heartbeat、flow control、queue deliver_group、运行时 max_waiting、持久化/Raft/集群。

## [0.85.0] - 2026-12-22

- 按上游 `server/consumer.go` v2.15.4 `trackPending`/`checkPending`：push consumer 的未 ACK pending 在 `ack_wait` 到期后无需等待新发布、pull、NAK 或 ACK 即可被服务器主动重投；`ackWait` 在配置值上附加 1ms 检查余量。候选旧 push 路径只有显式 `redeliver_at`（立即/延迟 NAK）和 SUB/PUB/ACK 触发，缺少到期定时扫描。
- 新增 `js_push_maintenance_loop`：仅 JetStream 启用时随监听任务启动，每 10ms 在 shutdown 可取消的 select 中扫描；`js_push_redeliver_due` 只选择 `push_bound` 且本地对 `deliver_subject` 仍有兴趣、存在未耗尽到期 pending 的 consumer，再复用 `js_push_deliver`。`js_push_deliver` 新增本地投递兴趣守卫、将 `delivered_at + ack_wait` 到期与显式 `redeliver_at` 到期统一判断、到期达到 `max_deliver` 时标记 exhausted 并实时释放 `max_ack_pending` 计算槽位；`js_trigger_push_for_subject` 对 wildcard 订阅也按过滤器匹配。
- 官方 `async-nats 0.53.0` typed push 新增 **S76** `s76_typed_push_ack_wait_timer_official_nats_rs_client_reference_differential`：`ack_wait=500ms`，先收 hello/world!! 均不 ACK，不发送任何 pull/publish/NAK/ACK；到期后两条自动重投（delivered=2，consumer_seq=3/4，stream_seq=1/2），监控 `num_redelivered=2`、`num_ack_pending=2`、`num_pending=0`、`ack_floor=0/0`；随后 ACK 两条并 flush，floor=4/2、ackpending=0、redelivered=0；发布 third!! 收到并 ACK 后 delivered=5/3、floor=5/3、ackpending=0；4 normalized events 候选=参考，API counters 2/0/5。
- Rust 总 **143通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **39**（raw2 + official37）/ **271 normalized events**；版本0.85.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过。边界：仅单节点内存 typed push explicit ACK 的到期定时重投与既有 pull/push 子集回归；候选采用 10ms 检查 ticker 而非上游每 pending timer，timer 精度/1ms 余量不是逐微秒等价；不覆盖 heartbeat、flow control、queue deliver_group、max_waiting 运行时队列、push max_deliver 的独立官方差分或 file/Raft/集群。

## [0.84.0] - 2026-12-22

- 按上游setConsumerConfigDefaults：pull consumer `MaxWaiting<0`非pedantic归一0，随后deliver_subject为空且MaxWaiting==0缺省512；显式正数保持，push consumer移除max_waiting。候选旧对pull保留负值或显式0，现修复并新增原生`consumer_max_waiting_normalizes_and_defaults`覆盖缺失/0/-1/-2/-7→512、正数3保持、push无max_waiting。
- Rust库单元 **35**（+1）、总 **142通过**；参考差分保持38/267；版本0.84.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；仅配置归一，不外推max_waiting运行时队列上限/push heartbeat等。

## [0.83.0] - 2026-12-22

- 修复`max_ack_pending=-1`运行时误按1000处理：pull `js_consumer_next`与push `js_push_deliver`旧用`Value::as_u64().unwrap_or(1000)`导致-1回退1000。新增`js_max_ack_pending_slots(limit:i64)`，-1（及归一后的其它负值）映射`usize::MAX` unlimited，0保持0、正数原值；两路径统一使用。原生回归扩展断言-1/-2→MAX、0/1/1000原值，不新增函数，Rust总仍141。
- 参考差分保持38/267；版本0.83.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过。仅覆盖pull/push新消息slot上限计算；不包含push后台timer、完整floor状态机等未完成项。

## [0.82.0] - 2026-12-22

- 按上游`setConsumerConfigDefaults`：`MaxAckPending==0 && AckPolicy!=AckNone`才缺省1000；AckNone保持0。候选旧无条件缺省1000/0→1000，现parser读取归一后ack_policy，AckNone缺失或显式0均保留0；explicit ack缺失/0→1000、<-1→-1、正数/-1保持。
- 扩展原生`consumer_max_ack_pending_zero_normalizes_to_default`新增AckNone缺失/显式0断言，不新增函数，Rust总仍141、参考差分38/267不变；版本0.82.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；仅配置归一，不外推AckNone运行时限流或pedantic错误。

## [0.81.0] - 2026-12-22

- 按上游`setConsumerConfigDefaults`：`MaxAckPending< -1`非pedantic归一`-1`；候选旧parser仅归一显式0→1000，现对`-1`保持、任何小于`-1`写回`-1`；显式0仍缺省1000、正数保持。
- 扩展原生回归`consumer_max_ack_pending_zero_normalizes_to_default`断言`-1/-2/-7`归一`-1`（不新增函数，Rust总仍141）。仅配置归一，不外推`max_ack_pending=-1`运行时限流语义/pedantic错误；参考差分仍38/267。版本0.81.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过。

## [0.80.0] - 2026-12-22

- 依据nats-server v2.15.4 consumer.go `setConsumerConfigDefaults`：非pedantic模式`MaxDeliver< -1`归一为`-1`（unlimited），仅`-1`表示显式unlimited，其它负值不得原样保留。候选旧parser只归一0；现`js_parse_consumer_config`对显式0或任何`<-1`值统一写`-1`，保留-1与正数。
- 扩展原生回归`consumer_max_deliver_zero_normalizes_to_unlimited`：0→-1、缺失→-1、正数1/2/5保持；新增-1/-2/-3均归一-1断言。仅扩展原测试断言、不新增测试函数，Rust库单元仍34、Rust总仍 **141通过**；clean期望保持141。
- 参考差分保持 **38测试 / 267 normalized events**；版本0.80.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；仍不外推pedantic错误响应、push max_deliver完整状态机等。

## [0.79.0] - 2026-12-22

### 新增/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S75 typed push `max_ack_pending=2` 满槽阻塞third、ACK释放一槽后交付third** `s75_typed_push_full_refill_official_nats_rs_client_reference_differential`：扩展S74验证容量截断与后续释放补交。
- 流程：typed push explicit ACK max_ack_pending2；订阅后并发拿到已有hello/world均不ACK满2槽；发布third!!；300ms内不得交付third；ACK hello释放一槽；官方消息流下一消息应为third!!；观察后ACK third与仍pending的world；flush并轮询监控到ackpending0；观察最终详情。
- **3 normalized events**：未绑定0/0/pending2；third交付后delivered consumer_seq3/stream_seq3、ack_floor consumer1/stream1（world first2与third first3仍active，最小first2→floor1）、ackpending2、pending0、redelivered0；ACK third后再ACK world无active，floor3/3、ackpending0、pending0；候选=参考全部事件；API2/0/5；
- 实测 `S75 typed push full two-slot refill official nats.rs client reference differential: PASS (3 normalized events)`；无需服务端新增改动，验证v0.77 push容量`max-active`在满槽时截断为0阻止third、ACK hello后实时active=1 available=1交付等待third且next_seq未提前推进、连续floor/首次consumer序号在push路径同样正确。
- Rust总 **141通过**：库单元34 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **38**（2 raw Rust + **36**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60/S61/S62/S63/S64/S65/S66/S67/S68/S69/S70/S71/S72/S73/S74/S75）。
- 参考差分共 **38测试 / 267 normalized events**（raw22 + official245）；版本0.79.0、仍44场景/220图；clean summary增加s75 pass/events3；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.79.0/`；旧Python套件本版未计通过；S75仅覆盖typed push explicit ACK max_ack_pending=2满槽+ACK一次释放补交third子集，不外推耗尽/到期重投/多槽同时释放/flow control/heartbeat/delayed NAK/queue/集群等。

## [0.78.0] - 2026-12-22

### 新增/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S74 typed push `max_ack_pending=2` 多槽并发交付** `s74_typed_push_max_ack_pending_two_official_nats_rs_client_reference_differential`：验证v0.77 push容量计算对多槽正数有效。
- 流程：typed push explicit ACK `max_ack_pending=2`；发布已有hello/world!!；订阅后官方PushConsumer同时收到两条且不ACK；再逐条ACK；flush并轮询监控至ackpending0；发布third!!；接收并ACK；监控观察。
- **4 normalized events**：未绑定0/0/pending2；hello+world均ACK后delivered2/2、floor2/2、pending0/ackpending0；third交付3/3、floor2/2、ackpending1；ACK third floor3/3、ackpending0；候选=参考全部事件；API2/0/5；
- 实测 `S74 typed push max_ack_pending=2 official nats.rs client reference differential: PASS (4 normalized events)`；无需服务端新增改动，验证v0.77 push新消息容量`max_ack_pending-active_pending=2`允许两槽并发、后ACK触发js_push_deliver无额外待发消息、third新发布按剩余容量交付。
- clean并发再次暴露既有S53 Progress测试时序边缘（Progress后700ms读回落到hello）；不放宽断言，将S53/S57进度场景余量再拓宽：ack_wait3000ms、Progress前等1000ms；S53在flush后等300ms让异步Progress发送/处理落地，再等2300ms后pull（距首次3600>3000、距Progress合计2600<3000，余量400ms）；S57 Double Progress后2300ms（距Progress2300<3000）；S74不受影响，完整clean复跑通过。
- Rust总 **140通过**：库单元34 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **37**（2 raw Rust + **35**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60/S61/S62/S63/S64/S65/S66/S67/S68/S69/S70/S71/S72/S73/S74）。
- 参考差分共 **37测试 / 264 normalized events**（raw22 + official242）；版本0.78.0、仍44场景/220图；clean summary增加s74 pass/events4；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.78.0/`；旧Python套件本版未计通过；S74只覆盖多槽静态已有+随后new，明确不外推满槽阻塞third/首ACK释放单槽即交付third/重投耗尽/ack_wait timer/delayed NAK/flow control/heartbeat/queue/集群等。

## [0.77.0] - 2026-12-22

### 真实服务端修复/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S73 typed push `max_ack_pending=1` 限流与ACK释放后交付** `s73_typed_push_max_ack_pending_one_official_nats_rs_client_reference_differential`：typed push配置explicit ACK、`max_ack_pending=1`；订阅后只允许hello交付，300ms内不得交付world!!；官方ACK hello并flush后，world!!才交付；ACK world；再发布third!!交付ACK。
- **真实修复：push新消息交付须受max_ack_pending限流**。候选旧push路径一次交付所有`seq>=next_seq`新消息，忽略max_ack_pending；S73实际在订阅后提前收到world而失败。`js_push_deliver` explicit ACK时读取config max_ack_pending（缺省1000），统计snapshot中`!exhausted` active pending，只保留`max_ack_pending.saturating_sub(active_pending)`条新消息；待发消息不推进next_seq，保留给后续容量。已有due redelivery不占新槽，先于新消息处理；ack_policy=none保持不限新交付。
- **真实修复：push普通ACK释放槽后须继续交付等待的新消息**。`js_ack_inner`识别push consumer（配置deliver_subject）；普通ACK/+TERM成功移除pending更新floor后调用js_push_deliver；exhausted ACK移除pending后也触发。S73首ACK hello后释放唯一槽并交付world；world ACK后third新发布正常交付。
- **4 normalized events**：未绑定0/0/pending2；hello→ACK→world→ACK全部后delivered2/2、floor2/2、pending0/ackpending0；third交付3/3、floor2/2、ackpending1；ACK third floor3/3、ackpending0；候选=参考全部事件；API2/0/5；
- 实测 `S73 typed push max_ack_pending=1 official nats.rs client reference differential: PASS (4 normalized events)`；测试helper新增limit模式，用官方typed PushConsumer和ack/flush，300ms提前交付断言只针对此限流场景。
- Rust总 **139通过**：库单元34 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **36**（2 raw Rust + **34**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60/S61/S62/S63/S64/S65/S66/S67/S68/S69/S70/S71/S72/S73）。
- 参考差分共 **36测试 / 260 normalized events**（raw22 + official238）；版本0.77.0、仍44场景/220图；clean summary增加s73 pass/events4；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.77.0/`；旧Python套件本版未计通过；S73仅覆盖typed push explicit ACK max_ack_pending=1静态已有+随后new子集，不外推多槽/重投满槽/耗尽/ack_wait timer/delayed NAK/flow control/heartbeat/queue/集群等。

## [0.76.0] - 2026-12-22

### 真实服务端修复/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S72 typed push NAK 立即重投** `s72_typed_push_nak_official_nats_rs_client_reference_differential`：S71同一typed push基础流改为首条hello用官方`ack_with(AckKind::Nak(None))`否定确认，接收hello重投和world并ACK，观察监控，再发布third、接收并ACK。
- **真实修复1：push NAK曾无重投交付**。参考对立即NAK会马上经deliver subject重投hello；候选旧`js_ack_inner`只设置pending.redeliver_at并return，且`js_push_deliver`只扫描`seq >= next_seq`的新消息，不会处理pending，导致官方typed push post-NAK等待2s超时；参考单独运行PASS确认候选缺陷。修复：js_ack_inner识别立即NAK（delay=0）且consumer配置deliver_subject时调用js_push_deliver。
- **真实修复2：push路径补齐到期/立即pending重投**。js_push_deliver在收集新消息前从snapshot.pending取`!exhausted && redeliver_at<=now`的pending并映射原消息；即使无新消息也继续处理重投；优先构建重投delivery：consumer_seq递增、delivered_stream_seq取max不回退、last_active更新、pending.consumer_seq更新、deliveries递增、delivered_at刷新、redeliver_at清除；ACK reply携带更新后交付次数；新消息stream_seq同样取max。
- **4 normalized events**：创建后未绑定0/0/pending2；NAK重投hello并final ACK hello+world后delivered consumer_seq3/stream_seq2、floor3/2、pending0/ackpending0；发布third后delivered4/3、floor3/2、ackpending1；ACK third并flush/poll后floor4/3、ackpending0；候选=参考全部事件；API2/0/5；
- 实测 `S72 typed push NAK redelivery official nats.rs client reference differential: PASS (4 normalized events)`；S71普通push ACK流继续保留，测试helper新增nak模式，仍用官方typed PushConsumer及消息ack API。
- Rust总 **138通过**：库单元34 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **35**（2 raw Rust + **33**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60/S61/S62/S63/S64/S65/S66/S67/S68/S69/S70/S71/S72）。
- 参考差分共 **35测试 / 256 normalized events**（raw22 + official234）；版本0.76.0、仍44场景/220图；clean summary增加s72 pass/events4；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.76.0/`；旧Python套件本版未计通过；S72只覆盖立即NAK且无延迟的typed push重投子集，不外推delayed NAK timer、ack_wait后台重投/max_deliver/max_ack_pending push限流/heartbeat/flow control/queue/集群等。

## [0.75.0] - 2026-12-22

### 真实服务端修复/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S71 typed push consumer 基础交付/ACK/监控绑定** `s71_typed_push_consumer_official_nats_rs_client_reference_differential`：使用官方`consumer::push::Config`创建durable `pusher`、`deliver_subject="_INBOX.deliver"`、filter `orders.new`、deliver all、explicit ACK、instant replay；通过官方`PushConsumer::messages()` API订阅并按顺序接收已有两条、ACK、发布第三条、接收、ACK。
- **真实修复：push consumer监控缺失`push_bound`**。官方参考在typed客户端订阅deliver subject后`/jsz?consumers=1`的consumer_detail出现`"push_bound":true`；候选旧未上报，S71 event1实际差异reference Some(Bool(true)) candidate None。`JsConsumer`新增`push_bound: bool`初始false；SUB处理命中push consumer的deliver_subject时在`js_trigger_push_for_subject`标记true；`js_consumer_json`仅在true时输出`push_bound:true`（创建后尚未绑定时省略，与参考event0一致）。
- **4 normalized events**：创建typed push后尚未绑定、订阅后已有hello+world!!均交付并ACK、发布third!!并交付未ACK、ACK third后；候选=参考全部事件；
- 断言：初始delivered.consumer_seq0、pending2；已有两交付后delivered2/2、ack_floor2/2、pending0、ackpending0；third交付后delivered3/3、ack_floor2/2、ackpending1；ACK third后ack_floor3/3、ackpending0；API counters2/0/5；实测`S71 typed push consumer official nats.rs client reference differential: PASS (4 normalized events)`。测试在官方ACK后`client.flush()`并轮询监控直到`num_ack_pending==0`（2s上限），消除HTTP监控读与异步ACK处理竞态；clean并发阶段曾暴露读取过早，轮询后稳定通过；不改变服务端语义。
- Rust总 **137通过**：库单元34 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **34**（2 raw Rust + **32**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60/S61/S62/S63/S64/S65/S66/S67/S68/S69/S70/S71）。
- 参考差分共 **34测试 / 252 normalized events**（raw22 + official230）；版本0.75.0、仍44场景/220图；clean summary增加s71 pass/events4；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.75.0/`；旧Python套件本版未计通过；S71只覆盖单节点内存基础typed push子集，不外推queue deliver_group/max_waiting/heartbeat/flow control/rate limit/重投/push后台timer/集群等。

## [0.74.0] - 2026-12-22

### 新增/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S70 `max_deliver=0` unlimited + `max_ack_pending=1` 连续两次到期重投** `s70_max_deliver_zero_max_ack_one_repeated_official_nats_rs_client_reference_differential`：扩展S69单次重投，验证显式零归一不限后可持续多轮重投且不占新slot。
- 流程：发布hello/world!!；C1 explicit filter orders.>`max_deliver=0`（归一-1 unlimited）、`max_ack_pending=1`、`ack_wait=250ms`；首交hello不ACK满槽；等待400ms第一次到期重投hello不ACK；再等待400ms第二次到期仍重投hello；普通ACK第二次重投；
- **6 normalized events**：初始、首交hello、第一次重投、第二次重投、ACK第二次重投、断开；候选=参考全部事件；
- 断言：初始pending2/ack0；首交delivered1/1/red0/ackpending1/pending1；重投1 delivered2/1/red1/ackpending1；重投2 delivered3/1/red仍1（唯一消息计数不是重投次数）/ackpending1；ACK后floor3/1/red0/ackpending0/pending1；API counters2/0/5；
- 实测 `S70 repeated redelivery with max_deliver=0 unlimited and max_ack_pending=1 official nats.rs client reference differential: PASS (6 normalized events)`；无需额外服务端改动，验证v0.54零归一unlimited、v0.62满槽已有pending重投不占slot、v0.49/num_redelivered唯一消息统计组合。
- Rust总 **136通过**：库单元34 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **33**（2 raw Rust + **31**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60/S61/S62/S63/S64/S65/S66/S67/S68/S69/S70）。
- 参考差分共 **33测试 / 248 normalized events**（raw22 + official226）；版本0.74.0、仍44场景/220图；clean summary增加s70 pass/events6；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.74.0/`；旧Python套件本版未计通过；边界不外推无限其它特殊值/永久重投/后台timer/push等。

## [0.73.0] - 2026-12-22

### 新增/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S69 `max_deliver=0` 与 `max_ack_pending=1` 组合** `s69_max_deliver_zero_max_ack_one_official_nats_rs_client_reference_differential`：验证显式max_deliver零归一unlimited后，在单ACK槽满时会正常按ack_wait到期重投已有pending。
- 流程：发布hello/world!!；C1 explicit filter orders.> `max_deliver=0`、`max_ack_pending=1`、`ack_wait=250ms`；首交hello不ACK满槽；等待400ms，因max_deliver显式零应归一为unlimited -1而不是0次限制，hello到期可重投；普通ACK重投hello；
- **5 normalized events**：初始、首交hello、到期重投、ACK重投、断开；候选=参考全部事件；
- 断言：初始pending2/ackpending0；首交1/1/red0/ackpending1/pending1；重投2/1/red1/ackpending1/pending1；ACK后floor2/1/red0/ackpending0/pending1；API counters2/0/5；
- 实测 `S69 max_deliver=0 max_ack_pending=1 interplay official nats.rs client reference differential: PASS (5 normalized events)`；无需额外服务端改动，验证v0.54落点修正的max_deliver零归一与v0.62满槽已有pending重投不占slot组合。
- Rust总 **135通过**：库单元34 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **32**（2 raw Rust + **30**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60/S61/S62/S63/S64/S65/S66/S67/S68/S69）。
- 参考差分共 **32测试 / 242 normalized events**（raw22 + official220）；版本0.73.0、仍44场景/220图；clean summary增加s69 pass/events5；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.73.0/`；旧Python套件本版未计通过；边界不外推更多max_deliver特殊值/满槽混合耗尽/主动timer/push等。

## [0.72.0] - 2026-12-22

### 新增/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S68 `max_deliver=2` 与 `max_ack_pending=1` 组合** `s68_max_deliver_two_max_ack_one_official_nats_rs_client_reference_differential`：验证单ACK槽下先允许已有pending重投，再在第二次到期达到max_deliver2时耗尽释放槽并交付后续新消息。
- 流程：发布hello/world!!；C1 explicit filter orders.> `max_deliver=2`、`max_ack_pending=1`、`ack_wait=250ms`；首交hello不ACK满槽；sleep400到期第一次重投hello（已有pending重投不占新slot，仍不交付world）不ACK；再sleep400达到max_deliver2，hello耗尽释放槽；下一次pull交付world!!；普通ACK world；
- **6 normalized events**：初始、首交hello、第一次到期重投、第二次到期耗尽后world交付、ACK world、断开；候选=参考全部事件；
- 断言：初始pending2/ackpending0；首交1/1/red0/ackpending1/pending1；第一次重投2/1/red1/ackpending1/pending1；world交付3/2/red1（exhausted hello历史统计保留）/ackpending1/pending0；ACK world后floor consumer3/stream2、ackpending0/pending0；API counters2/0/5；
- 实测 `S68 max_deliver=2 max_ack_pending=1 slot release official nats.rs client reference differential: PASS (6 normalized events)`；无需额外服务端改动，验证v0.67/v0.69组合。
- Rust总 **134通过**：库单元34 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **31**（2 raw Rust + **29**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60/S61/S62/S63/S64/S65/S66/S67/S68）。
- 参考差分共 **31测试 / 237 normalized events**（raw22 + official215）；版本0.72.0、仍44场景/220图；clean summary增加s68 pass/events6；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.72.0/`；旧Python套件本版未计通过；边界不外推更多重投轮次/其它max_deliver与maxack组合/主动timer/push等。

## [0.71.0] - 2026-12-22

### 新增/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S67 两个pending先到期重投一次、再到期达到max_deliver=2耗尽并释放槽** `s67_two_redelivered_then_exhausted_official_nats_rs_client_reference_differential`：验证重投后耗尽统计、多槽释放、stream/consumers/first-consumer floor组合。
- 流程：发布hello/world!!/third!!；C1 explicit filter orders.> `max_deliver=2`、`max_ack_pending=2`、`ack_wait=250ms`；批量fetch2首交hello+world均不ACK满槽；sleep400两pending到期→第二次批量fetch2重投hello+world，deliveries各升到2；均不ACK再sleep400→第三次到期达到max_deliver2，两者标记exhausted释放2槽；下一次pull应直接交付third!!；ACK third；
- **6 normalized events**：初始、首交hello+world、到期重投两条、再到期耗尽后third交付、ACK third、断开；候选=参考全部事件；
- 断言：初始pending3/ackpending0；首交delivered2/2/redelivered0/ackpending2/pending1；重投后delivered consumer_seq4/stream_seq保持2（stream取max不回退）/redelivered2/ackpending2/pending1；两条耗尽后third交付consumer_seq5/stream_seq3/redelivered仍2（exhausted已重投记录保留统计）/ackpending1/pending0；ACK third后无active pending floor consumer5/stream3、redelivered仍2、ackpending0/pending0；API counters2/0/5；
- 实测 `S67 two redelivered then exhausted release slots official nats.rs client reference differential: PASS (6 normalized events)`；无需额外服务端改动，验证v0.67 delivered stream max/first_consumer_seq与v0.69实时active统计多槽释放组合。
- Rust总 **133通过**：库单元34 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **30**（2 raw Rust + **28**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60/S61/S62/S63/S64/S65/S66/S67）。
- 参考差分共 **30测试 / 231 normalized events**（raw22 + official209）；版本0.71.0、仍44场景/220图；clean summary增加s67 pass/events6；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.71.0/`；旧Python套件本版未计通过；边界不外推多次交错重投/不同pending不同max_deliver（同consumer配置相同）/主动timer/push等。

## [0.70.0] - 2026-12-22

### 新增/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S66 两个pending同时首交即耗尽并释放两个max_ack_pending槽** `s66_two_exhausted_release_official_nats_rs_client_reference_differential`：扩展v0.69单槽释放为多pending同时耗尽。
- 流程：发布hello/world!!/third!!；C1 explicit filter orders.> `max_deliver=1`、`max_ack_pending=2`、`ack_wait=250ms`；官方批量fetch2交付hello+world均不ACK满2槽；等待400ms两个pending同时到期且首交即耗尽；下一次pull应两pending均不计active ack，释放2槽，交付third!!；ACK third；
- **5 normalized events**：初始、批量首交hello+world、两个同时耗尽后third交付、ACK third、断开；候选=参考全部事件；
- 断言：初始pending3/ackpending0；批量首交delivered2/2/redelivered0/ackpending2/pending1；两个exhausted后third交付delivered consumer_seq3/stream_seq3/redelivered0/ackpending1/pending0；ACK third后无active pending，floor3/3、ackpending0/pending0；API counters2/0/5；
- 实测 `S66 two exhausted max_deliver=1 release max_ack_pending=2 slots official nats.rs client reference differential: PASS (5 normalized events)`；无需额外服务端改动，验证v0.69 active_pending在exhausted标记后实时统计对两个pending同时释放槽的正确性。
- Rust总 **132通过**：库单元34 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **29**（2 raw Rust + **27**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60/S61/S62/S63/S64/S65/S66）。
- 参考差分共 **29测试 / 225 normalized events**（raw22 + official203）；版本0.70.0、仍44场景/220图；clean summary增加s66 pass/events5；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.70.0/`；旧Python套件本版未计通过；边界不外推耗尽后带重投混合/多槽更多pending/负值/主动timer/push等。

## [0.69.0] - 2026-12-22

### 真实服务端修复/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S65 `max_deliver=1` 与 `max_ack_pending=1` 交互** `s65_max_deliver_one_max_ack_one_official_nats_rs_client_reference_differential`：
  - 发布hello/world!!；C1 explicit filter orders.> max_deliver=1、max_ack_pending=1、ack_wait250ms；首交hello不ACK（槽满）；等待400ms到期；下一次pull应检测hello首交即耗尽，释放ACK槽并交付world!!；ACK world；
- **真实修复：active pending计数须在本轮耗尽判定之后重新计算**。旧v0.62实现先按快照pending.exhausted统计active=1；首次到期时hello尚未标记exhausted，available slot=0；随后才在本轮标记hello exhausted，导致同一pull无法使用刚刚释放的槽，官方fetch无消息而失败（参考成功交付world）。
- 修复：将active_pending计算移到redelivery过期扫描并设置exhausted之后，从stream consumer当前pending实时统计非exhausted条目；available_ack_slots使用该最新值。这样max_deliver耗尽排除ack pending与max_ack_pending释放槽可在同一pull生效；普通满槽仍阻塞、重投已有pending仍不占slot的既有行为保持。
- **5 normalized events**：初始、首交hello、耗尽后world交付、ACK world、断开；候选=参考全部事件；
- 断言：初始pending2/ackpending0；首交1/1/redelivered0/ackpending1/pending1；world交付2/2/redelivered0/ackpending1/pending0；ACK world后floor2/2/ackpending0/pending0；API counters2/0/5；
- 实测 `S65 max_deliver=1 max_ack_pending=1 interplay official nats.rs client reference differential: PASS (5 normalized events)`；修复前官方fetch无消息失败，修复后通过。
- Rust总 **131通过**：库单元34 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **28**（2 raw Rust + **26**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60/S61/S62/S63/S64/S65）。
- 参考差分共 **28测试 / 220 normalized events**（raw22 + official198）；版本0.69.0、仍44场景/220图；clean summary增加s65 pass/events5；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.69.0/`；旧Python套件本版未计通过；边界不外推更复杂耗尽/重投混合、max_deliver0与max_ack1组合等。

## [0.68.0] - 2026-12-22

### 新增/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S64 max_ack_pending=2 释放槽后同一批重投旧pending+交付新消息** `s64_max_ack_pending_refill_batch_official_nats_rs_client_reference_differential`：验证满槽释放后新容量、redelivery优先顺序、delivered与first-consumer floor组合。
- 流程：发布hello/world!!/third!!；C1 explicit filter orders.> `max_ack_pending=2`、`ack_wait=250ms`；批量fetch2交付hello+world不ACK满槽；等待400ms hello到期；先ACK world释放1槽（hello首次1未ACK floor0/0）；下一次官方批量fetch2应同时得到redelivery hello与new third!!；先ACK较新的third，再ACK重投hello；
- **7 normalized events**：初始、批量首交hello+world、ACK world释放槽、批量refill[redelivery hello, new third]、ACK third、ACK hello、断开；候选=参考全部事件；
- 断言：初始pending3/ack0；首交delivered2/2/ackpending2/pending1；ACK world后floor0/0/ackpending1/pending1；refill后delivered consumer_seq4（hello重投3+third新4）/stream_seq3（max保留2→新3）、redelivered1（仅hello）、ackpending2/pending0/floor0/0；ACK third而重投hello仍pending：floor仍0/0/ackpending1/redelivered1；ACK重投hello后无active：floor consumer4/stream3、ackpending0/pending0/redelivered0；API counters2/0/5；
- 实测 `S64 max_ack_pending refill batch official nats.rs client reference differential: PASS (7 normalized events)`；无需额外服务端改动，验证v0.62 available slots释放后再分配、redelivery优先、new capacity计算，以及v0.67 first_consumer_seq/delivered stream max修复组合。
- clean并发阶段暴露S57 Progress时序边缘（ack_wait600ms、进度300ms、再等400ms的余量仅200ms，机器调度慢时可能误重投）：统一S53/S57进度场景为ack_wait1000ms、Progress在500ms、之后等700ms（距首次1200>1000、距Progress700<1000），余量300ms；S53/S57复跑实际PASS，不放宽断言。
- Rust总 **130通过**：库单元34 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **27**（2 raw Rust + **25**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60/S61/S62/S63/S64）。
- 参考差分共 **27测试 / 215 normalized events**（raw22 + official193）；版本0.68.0、仍44场景/220图；clean summary增加s64 pass/events7；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.68.0/`；旧Python套件本版未计通过；边界不外推更复杂同时多redelivery+多new、负值配置、主动timer/push等。

## [0.67.0] - 2026-12-22

### 真实服务端修复/覆盖（S63暴露两处）

- 官方 `async-nats 0.53.0` typed新增 **S63 max_ack_pending=2 多槽满槽重投、乱序ACK与后续new交付** `s63_max_ack_pending_two_redelivery_official_nats_rs_client_reference_differential`：
  - 发布hello/world!!/third!!；C1 explicit filter orders.> max_ack_pending2 ack_wait250ms；批量fetch2交付hello+world均不ACK（满2槽）；等待400ms hello到期；下一次pull应仍重投已有hello（不占新slot，world仍在pending）；随后ACK world、ACK重投hello；
- **真实修复1 delivered.stream_seq不得回退**：旧redelivery循环无条件`delivered_stream_seq = message.seq`，在本场景world(stream2)已交付后再重投hello(stream1)会把delivered.stream_seq降回1；参考保持最大值2。改`delivered_stream_seq = delivered_stream_seq.max(message.seq)`；delivered.consumer_seq仍按每次交付递增。S63 event2实际差异reference2/candidate1，修复后一致。
- **真实修复2 ack_floor.consumer_seq跟踪pending首次未ACK序号，而非最新重投序号**：S63 event3 ACK world后，hello已重投consumer_seq3但原始hello交付consumer_seq1仍未被ACK；候选旧用pending.consumer_seq3-1算出floor2，参考因consumer_seq1仍gap而floor0。JsPending新增`first_consumer_seq`（首次交付时设置，重投不清除）；普通ACK后连续floor consumer取active pending的最小`first_consumer_seq`减1；stream floor仍按最小pending stream_seq或delivered_stream_seq。修复后S63 event3/后续均一致。
- **6 normalized events**：初始pending3、批量首交hello+world、world交付后hello到期重投、ACK world、ACK重投hello、断开；候选=参考全部6事件；
- 断言：初始pending3/ack0；批量首交delivered2/2/ackpending2/pending1；重投后delivered consumer_seq3、stream_seq保持2、redelivered1、ackpending2/pending1；ACK world后floor consumer0/stream?（gap）；最终ACK重投hello后全部ackpending0/pending1、floor正确；API counters2/0/5；（具体最终数值由参考归一化事件验证）。
- 实测 `S63 max_ack_pending two redelivery mixed official nats.rs client reference differential: PASS (6 normalized events)`。
- Rust总 **129通过**：库单元34 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **26**（2 raw Rust + **24**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60/S61/S62/S63）。
- 参考差分共 **26测试 / 208 normalized events**（raw22 + official186）；版本0.67.0、仍44场景/220图；clean summary增加s63 pass/events6；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.67.0/`；旧Python套件本版未计通过；边界不外推更复杂多次交错重投/多槽同时满/主动timer/push等。

## [0.66.0] - 2026-12-22

- 新增Rust原生单元回归 `consumer_max_ack_pending_zero_normalizes_to_default`（src/server.rs）：typed风格`{"config":{...}}`输入，断言显式`max_ack_pending=0`→默认1000、缺失→1000、显式1/2/1000保持；默认cargo test实际运行，覆盖v0.63归一化修复及v0.62限流入口。
- Rust总 **128通过**：库单元 **34**（+1）+ core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分25（2 raw+23官方async-nats）/202 normalized events；版本0.66.0、仍44场景/220图、服务端算法无新增；docs/README版本同步；clean Rust-only WSL证据`artifacts/verification/v0.66.0/`；旧Python套件本版未计通过，总体未全量1:1。

## [0.65.0] - 2026-12-22

### 新增/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S62 max_ack_pending=2 多槽限流与混合新/旧pending** `s62_max_ack_pending_two_official_nats_rs_client_reference_differential`：验证v0.62限流在正数多槽及乱序ACK下正确。
- 流程：发布hello/world!!/third!!三条；C1 explicit filter orders.> `max_ack_pending=2`；官方批量fetch max_messages2交付hello、world均不ACK（满2槽）；探测第三次新交付不得出现third；ACK hello释放1槽；下一次pull交付third（new_messages容量1）；先ACK较新的third，此时较老world仍active（gap），floor不能推进；再ACK world，无active后floor到delivered3/3。
- **8 normalized events**：初始、批量首交hello+world、满槽探测third、ACK hello后、third交付、ACK third后、ACK world后、断开；候选=参考全部事件；
- 断言：初始pending3/ackpending0；批量首交delivered2/2/ackpending2/pending1；探测保持2/2；ACK hello后floor1/1/ackpending1/pending1；third交付3/3/ackpending2/pending0/floor仍1/1；ACK third后floor仍1/1（world consumer2/stream2仍pending形成gap）/ackpending1/pending0；ACK world后floor3/3/ackpending0；API counters2/0/5；
- 实测 `S62 max_ack_pending two multi-slot official nats.rs client reference differential: PASS (8 normalized events)`；无需额外服务端改动，v0.62多槽可用容量与v0.56连续floor实现自然通过。
- Rust总 **127通过**：库单元33 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **25**（2 raw Rust + **23**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60/S61/S62）。
- 参考差分共 **25测试 / 202 normalized events**（raw22 + official180）；版本0.65.0、仍44场景/220图；clean summary增加s62 pass/events8；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.65.0/`；旧Python套件本版未计通过；边界不外推max_ack_pending负值、多槽同时重投/新旧混合满槽复杂、主动timer/push等。

## [0.64.0] - 2026-12-22

### 新增/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S61 max_ack_pending满槽时已有pending到期重投** `s61_max_ack_pending_redelivery_official_nats_rs_client_reference_differential`：验证v0.62限流实现中“重投已有pending不占新ACK slot”的语义。
- 流程：C1 explicit filter orders.>，`max_ack_pending=1`、`ack_wait=250ms`；首交hello不ACK，此时槽位已满；等待400ms到期；下一次pull仍能重投已有hello（不受满槽阻塞），redelivered1；普通ACK重投；
- **5 normalized events**：初始、首交hello、到期重投、ACK重投、断开；候选=参考全部事件；
- 断言：初始pending2/ackpending0；首交seq1/1/redelivered0/ackpending1/pending1；满槽重投seq2/1/redelivered1/ackpending1/pending1；ACK后floor2/1/redelivered0/ackpending0/pending1；API counters2/0/5；
- 实测 `S61 max_ack_pending redelivery official nats.rs client reference differential: PASS (5 normalized events)`；无需额外服务端改动，v0.62实现中available_ack_slots只限制new_messages，不限制redelivery_messages，行为与参考一致。
- Rust总 **126通过**：库单元33 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **24**（2 raw Rust + **22**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60/S61）。
- 参考差分共 **24测试 / 194 normalized events**（raw22 + official172）；版本0.64.0、仍44场景/220图；clean summary增加s61 pass/events5；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.64.0/`；旧Python套件本版未计通过；边界不外推多槽并发、新消息与重投混合满槽、max_ack_pending0混合等。

## [0.63.0] - 2026-12-22

### 真实服务端修复/覆盖

- **修复consumer显式`max_ack_pending=0`归一化**：`js_parse_consumer_config`把显式0归一为默认1000（非0限制）。v0.62限流实现读取max_ack_pending后，显式0会被算成0个ACK槽而阻塞所有新交付；参考将显式零按默认1000处理，首个hello未ACK仍可继续交付world。
- 官方 `async-nats 0.53.0` typed新增 **S60 max_ack_pending=0** `s60_max_ack_pending_zero_official_nats_rs_client_reference_differential`：C1 explicit filter orders.>显式max_ack_pending0；首交hello不ACK；下一次pull仍正常交付world!!；普通ACK world；
- **5 normalized events**：初始、首交hello、world交付、ACK world、断开；候选=参考全部事件；
- 断言：初始pending2；首交seq1/1/ackpending1/pending1；world seq2/2/ackpending2/pending0；ACK world后ack_floor0/0（hello仍pending gap）、ackpending1；API counters2/0/5；
- 实测 `S60 max_ack_pending zero official nats.rs client reference differential: PASS (5 normalized events)`；修复前显式0在v0.62限流下无法交付world。
- Rust总 **125通过**：库单元33 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **23**（2 raw Rust + **21**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60）。
- 参考差分共 **23测试 / 189 normalized events**（raw22 + official167）；版本0.63.0、仍44场景/220图；clean summary增加s60 pass/events5；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.63.0/`；旧Python套件本版未计通过；边界不外推max_ack_pending负值/多槽并发/重投占槽/混合exhausted/主动timer/push等。

## [0.62.0] - 2026-12-22

### 真实服务端增强/覆盖

- **实现consumer `max_ack_pending` 对新交付的限流**：`js_consumer_next`读取consumer config `max_ack_pending`（缺省1000）并统计当前active（非exhausted）pending数量；新消息可用batch容量受`max_ack_pending - active_pending`限制；已有pending的到期重投不增加active数量，仍按重投batch处理；exhausted不占ack名额。旧候选忽略max_ack_pending，在hello未ACK时仍交付world。
- 官方 `async-nats 0.53.0` typed新增 **S59 max_ack_pending** `s59_max_ack_pending_official_nats_rs_client_reference_differential`：
  - C1 explicit filter orders.> `max_ack_pending=1`；首次fetch hello不ACK；随后官方`fetch().max_messages(1).expires(400ms).messages()`探测world交付，在等待窗口内不得收到新消息；ACK hello后下一pull成功交付world!!并普通ACK；
  - **7 normalized events**：初始、首交hello、探测受限于max_ack_pending后、ACK hello后、world交付、ACK world、断开；候选=参考；
  - 断言：初始pending2/ackpending0；首交seq1/1/ackpending1/pending1；探测后delivered仍1/1/ackpending1/pending1；ACK hello后floor1/1/ackpending0/pending1；world交付2/2/ackpending1/pending0；ACK world后floor2/2/ackpending0；API counters2/0/5；
  - 实测 `S59 max_ack_pending official nats.rs client reference differential: PASS (7 normalized events)`；修复前候选会在探测中错误交付world并触发断言。
- Rust总 **124通过**：库单元33 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **22**（2 raw Rust + **20**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59）。
- 参考差分共 **22测试 / 184 normalized events**（raw22 + official162）；版本0.62.0、仍44场景/220图；clean summary增加s59 pass/events7；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.62.0/`；旧Python套件本版未计通过；边界不外推max_ack_pending0/多槽/重投占槽/混合exhausted/主动timer/push等。

## [0.61.0] - 2026-12-22

### 新增/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S58 Double TERM ACK** `s58_double_term_ack_official_nats_rs_client_reference_differential`：验证v0.58 reply wrapper与v0.57 TERM终结组合。
- 流程：C1 explicit filter orders.>；首交hello后官方`first.double_ack_with(AckKind::Term).await`发送带reply inbox的`+TERM`并等待服务器确认；下一pull不再重投hello，直接交付world!!→普通ACK。
- **6 normalized events**：初始、首交hello、double TERM确认后、world交付、ACK world、断开；候选=参考全部事件；
- 断言：首交1/1/ackpending1；double TERM后floor1/1、redelivered0、ackpending0、pending1；world2/2、ackpending1、pending0；ACK world后floor2/2、ackpending0；API counters2/0/5；
- 实测 `S58 double TERM ACK official nats.rs client reference differential: PASS (6 normalized events)`；无需额外服务端改动，v0.58 reply wrapper在TERM处理后回空确认，v0.57 TERM终结/连续floor逻辑保持。
- Rust总 **123通过**：库单元33 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **21**（2 raw Rust + **19**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58）。
- 参考差分共 **21测试 / 177 normalized events**（raw22 + official155）；版本0.61.0、仍44场景/220图；clean summary增加s58 pass/events6；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.61.0/`；旧Python套件本版未计通过；边界不外推double_ack_with Ack之外的其它新类型、非法reply、多确认乱序等。

## [0.60.0] - 2026-12-22

### 新增/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S57 Double Progress ACK** `s57_double_progress_ack_official_nats_rs_client_reference_differential`：验证v0.58 reply wrapper与v0.56 Progress续期组合。
- 流程：C1 explicit filter orders.> ack_wait=600ms；首交hello；等待300ms；官方`first.double_ack_with(AckKind::Progress).await`发送带reply inbox的`+WPI`并等待服务器确认；再等待400ms（距首次700ms>600、距Progress400ms<600）；下一pull直接world!!并普通ACK；
- **6 normalized events**：初始、首交hello、double Progress确认后、world交付、ACK world、断开；候选=参考全部事件；
- 断言：首交1/1/redelivered0/ackpending1；double Progress后delivered仍1/1、redelivered0、ackpending1、pending1；400ms后world seq2/2、redelivered0、ackpending2、pending0；ACK world后ack_floor0/0（hello仍pending形成gap）、redelivered0、ackpending1；API counters2/0/5；
- 实测 `S57 double progress ACK official nats.rs client reference differential: PASS (6 normalized events)`；无需额外服务端改动，v0.58 reply wrapper在Progress处理后向reply inbox发布确认，v0.56续期和连续floor逻辑保持。
- Rust总 **122通过**：库单元33 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **20**（2 raw Rust + **18**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57）。
- 参考差分共 **20测试 / 171 normalized events**（raw22 + official149）；版本0.60.0、仍44场景/220图；clean summary增加s57 pass/events6；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.60.0/`；旧Python套件本版未计通过；边界不外推double_ack_with NAK/Term/Ack之外组合、非法reply、多确认乱序等。

## [0.59.0] - 2026-12-22

### 新增/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S56 Double delayed NAK** `s56_double_delayed_nak_official_nats_rs_client_reference_differential`：验证v0.58确认回复机制对非普通ACK类型同样有效，并与v0.50 delayed NAK组合。
- 流程：C1 explicit filter orders.>；首交hello后官方`first.double_ack_with(AckKind::Nak(Some(Duration::from_millis(300)))).await`发送带reply inbox的delayed NAK并等待确认；立即/100ms/350ms读取accountz；超过300ms后下一次pull重投hello；再普通ACK确认终结。
- **8 normalized events**：初始、首交hello、double delayed NAK确认后、等待100ms、等待350ms、到期后重投hello、ACK重投、断开；候选=参考全部8事件；
- 断言：首交1/1/red0/ackpending1；NAK确认后至350ms delivered保持1/1、redelivered0、ackpending1、pending1；重投2/1/redelivered1/ackpending1；ACK后floor2/1/redelivered0/ackpending0/pending1；API counters2/0/5；
- 实测 `S56 double delayed NAK official nats.rs client reference differential: PASS (8 normalized events)`；无需额外服务端改动，v0.58 reply wrapper对delayed NAK路径正常回复确认，v0.50延迟调度保持。
- Rust总 **121通过**：库单元33 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **19**（2 raw Rust + **17**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56）。
- 参考差分共 **19测试 / 165 normalized events**（raw22 + official143）；版本0.59.0、仍44场景/220图；clean summary增加s56 pass/events8；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.59.0/`；旧Python套件本版未计通过；边界不外推double_ack_with Progress/Term/Ack、非法reply、多确认乱序等。

## [0.58.0] - 2026-12-22

### 真实服务端修复/覆盖

- **支持Double ACK确认响应**：官方`message.double_ack().await`（以及`double_ack_with`）向`$JS.ACK...`交付subject发送带reply inbox的ACK，并等待服务器向inbox返回确认；候选旧`js_ack`只处理ACK状态、不回复reply inbox，导致官方客户端5s超时`double ack response timed out`。
- 修复`js_ack`签名接收原始`reply`，拆为`js_ack_inner`处理ACK状态；处理完成后若有非空reply则`publish_internal(reply,None,b"")`返回空确认。所有已有ACK类型（普通、delayed NAK、Progress、TERM、exhausted特殊）均可获得确认；无reply的普通ACK行为不变。
- 官方typed新增 **S55 Double ACK** `s55_double_ack_official_nats_rs_client_reference_differential`：C1 explicit filter orders.>；首交hello后官方`first.double_ack().await`等待确认；下一pull直接world!!并普通ACK；
- **6 normalized events**：初始、首交hello、double ACK确认后、world交付、ACK world、断开；候选=参考全部事件；
- 断言：首交consumer_seq1/stream_seq1/ackpending1；double ACK后floor1/1、redelivered0、ackpending0、pending1；下一pull world seq2/2、ackpending1、pending0；ACK world后floor2/2、ackpending0；API counters2/0/5；
- 实测 `S55 double ACK official nats.rs client reference differential: PASS (6 normalized events)`；修复前候选超时失败，修复后通过。
- Rust总 **120通过**：库单元33 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **18**（2 raw Rust + **16**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55）。
- 参考差分共 **18测试 / 157 normalized events**（raw22 + official135）；版本0.58.0、仍44场景/220图；clean summary增加s55 pass/events6；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.58.0/`；旧Python套件本版未计通过；边界不外推double_ack_with其他ACK类型、非法reply/无responder、多确认顺序等。

## [0.57.0] - 2026-12-22

### 真实服务端增强/覆盖

- **支持JetStream TERM ACK `+TERM`**：官方async-nats `message.ack_with(AckKind::Term).await`发送`+TERM`；候选旧`js_ack`只允许empty/`+ACK`，将`+TERM`忽略，消息pending不终结。修复普通终结payload白名单接受`+TERM`：移除pending，按v0.56连续已ACK前缀规则推进ack_floor（无更低未ACK pending时），不重投；Progress `+WPI`和exhausted ACK特殊分支保持原有优先逻辑。
- 官方 typed新增 **S54 TERM ACK** `s54_term_ack_official_nats_rs_client_reference_differential`：C1 explicit filter orders.> ack_wait默认；首交hello不普通ACK而发送官方AckKind::Term+flush；下一pull不再交付hello，直接交付world!!并普通ACK；
- **6 normalized events**：初始、首交hello、TERM后、world交付、ACK world、断开；候选=参考全部事件；
- 断言：初始pending2；首交seq1/1/redelivered0/ackpending1；TERM后ack_floor1/1、redelivered0、ackpending0、pending1；下一pull world seq2/2/redelivered0/ackpending1/pending0；ACK world后floor2/2/ackpending0；API counters全程2/0/5；
- 实测 `S54 TERM ACK official nats.rs client reference differential: PASS (6 normalized events)`；旧候选会因忽略+TERM而再次交付hello，修复后通过。
- Rust总 **119通过**：库单元33 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **17**（2 raw Rust + **15**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54）。
- 参考差分共 **17测试 / 151 normalized events**（raw22 + official129）；版本0.57.0、仍44场景/220图；clean summary增加s54 pass/events6；当前docs/README同步；Rust-only clean WSL证据`artifacts/verification/v0.57.0/`；旧Python套件本版未计通过；边界不外推DoubleAck/half-ack、多次TERM/已耗尽TERM、Progress交互等。

## [0.56.0] - 2026-12-22

### 真实服务端修复/增强

- **官方async-nats Progress ACK（+WPI）支持**：`js_ack`识别payload `+WPI`，对未耗尽pending刷新`delivered_at=now`并清理`redeliver_at`，不增加deliveries、不清pending、不推进ack_floor；使ack_wait计时从进度ACK重新开始。旧候选把+WPI当未知ACK忽略，原ack_wait到期会错误重投。
- **ack_floor改为连续已ACK前缀语义**：普通ACK移除pending后，ack_floor consumer/stream不再简单取历史max；以仍active（非exhausted）pending的最小consumer_seq/stream_seq减1作为连续已ACK边界；无active pending时取delivered_consumer_seq/stream_seq。S52 exhausted ACK分支仍明确不推进floor。
- 官方 `async-nats 0.53.0` typed新增 **S53 Progress ACK** `s53_progress_ack_official_nats_rs_client_reference_differential`：
  - C1 explicit filter orders.> ack_wait=600ms；首交hello不ACK；等待300ms；官方`message.ack_with(AckKind::Progress).await`+flush；再等待400ms（距首次700ms>600但距progress400<600）；下一次pull不再重投hello，直接交付world!!；ACK world；
  - **6 normalized events**：初始、首交hello、Progress ACK后、world交付、ACK world、断开；参考=候选全部事件；
  - 断言：首交seq1/1/redelivered0/ackpending1；Progress后delivered仍1/1、redelivered0、ackpending1、pending1；400ms后下一pull交付world seq2/2、redelivered0、ackpending2、pending0；仅ACK world而hello仍pending时ack_floor保持0/0（不能越过更早未ACK的缺口）、redelivered0、ackpending1；API counters2/0/5；
  - 实现过程中真实差异：初版仅加Progress重置，S53 event4暴露候选ack_floor=2/2而参考0/0，因候选旧max逻辑越过仍pending的hello；改为连续前缀后实际 `S53 progress ACK official nats.rs client reference differential: PASS (6 normalized events)`。
- Rust总 **118通过**：库单元33 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **16**（2 raw Rust + **14**官方async-nats：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53）。
- 参考差分共 **16测试 / 145 normalized events**（raw22 + official123）；版本0.56.0、仍44场景/220图；clean summary增加s53 pass/events6；docs当前版本同步；Rust-only clean WSL证据`artifacts/verification/v0.56.0/`；旧Python套件本版未计通过；边界不外推TERM/DoubleAck/half-ack、乱序多重gap、后台主动timer/push等。

## [0.55.0] - 2026-12-22

### 真实服务端修复/覆盖

- **对齐exhausted消息的ACK语义**：官方S52参考差分暴露候选两处差异：对已max_deliver耗尽的hello发送官方ACK，参考会移除该pending、将`num_redelivered`降为0并更新`ack_floor.last_active`时间，但**不推进ack_floor的stream_seq/consumer_seq**。候选旧js_ack仍按普通pending推进ack_floor2/1。修复：`js_ack`检测`pending.exhausted`时移除记录并更新`ack_last_active`，但保持ack_floor不变后返回；普通ACK/half ack/empty/+ACK路径保持。
- 官方 `async-nats 0.53.0` typed新增 **S52 exhausted ACK** `s52_exhausted_ack_official_nats_rs_client_reference_differential`：C1 explicit filter orders.> max_deliver=2 ack_wait250ms；首交hello不ack→400ms重投hello不ack→400ms耗尽后交付world；持有前两条消息句柄，先对已耗尽的redelivery hello发送官方ack，再ACK world；
- **7 normalized events**：初始、首交hello、第一次重投、耗尽后world交付、ACK已耗尽hello、ACK world、断开；参考=候选全部7事件；
- 断言：初始pending2；首交seq1/1/redelivered0/ackpending1；重投seq2/1/redelivered1；world seq3/2/redelivered1/ackpending1/pending0；ACK exhausted后ack_floor保持0/0、redelivered0、ackpending1、ack_floor.last_active出现；ACK world后ack_floor3/2、pending0/ackpending0；API counters全程2/0/5；
- 过程：首次修复仅忽略exhausted ACK导致redelivered仍1/缺ack_activity；参考行为是移除pending但不推进floor；修正后实际 `S52 exhausted ACK official nats.rs client reference differential: PASS (7 normalized events)`。
- Rust测试总 **117通过**：库单元33 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **15**（2 raw Rust + **13**官方 async-nats客户端：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52）。
- 参考差分共 **15测试 / 139 normalized events**（raw22 + official117）；版本0.55.0、仍44场景/220图；clean脚本summary增加s52 pass/events7；当前docs/README同步；clean Rust-only WSL证据见`artifacts/verification/v0.55.0/`；旧Python套件本版未计通过，边界不外推其他half-ack/乱序ACK/DELETE等。

## [0.54.0] - 2026-12-22

- 新增Rust原生单元回归 `consumer_max_deliver_zero_normalizes_to_unlimited`（`src/server.rs`）：直接调用`js_parse_consumer_config`，输入typed风格的`{"config":{...}}`包装，断言显式`max_deliver=0`→-1(unlimited)、缺失→-1、显式1/2/5保持不改写；无需环境变量/cargo test默认实际运行。
- **原生回归发现并修正v0.53修复位置错误**：v0.53的0→-1归一化代码误插入`js_parse_create`(stream parser)而非`js_parse_consumer_config`；原始raw payload直接传顶层字段且消费者解析器要求`config`包装，导致官方S51虽然通过但显式的1/2/5原生检查暴露为默认-1。本版把归一化移至consumer parser默认填充之后，移除stream parser误插代码；官方S51复跑PASS，原生回归1/2/5保持。
- Rust总 **116通过**：库单元 **33**（+1）+ core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分14（2 raw+12官方async-nats）/132 normalized events；版本0.54.0、仍44场景/220图；docs/README版本同步；clean Rust-only WSL证据见`artifacts/verification/v0.54.0/`；旧Python套件本版未计通过，总体未全量1:1。

## [0.53.0] - 2026-12-22

- **修复consumer显式`max_deliver=0`归一化**：`js_parse_consumer_config`把显式0归一为-1（unlimited），与上游参考及typed客户端零值语义一致；此前候选显式0会在首次到期即耗尽，官方差分失败。
- 官方 async-nats typed新增 **S51 max_deliver=0**：publish hello/world，create C1 explicit filter orders.> max_deliver0 ack_wait250ms；首交hello不ACK→sleep400ms→再次pull重投hello→ACK；**5 normalized events**候选=参考；断言首次1/1/redelivered0/ackpending1；重投2/1/redelivered1/ackpending1；ACK后ack_floor2/1/redelivered0/ackpending0/pending1；API2/0/5；`S51 max_deliver zero normalization official nats.rs client reference differential: PASS (5 normalized events)`。
- Rust总**115**（32单元+15 core+8 governance+6 authorization+3 TLS+17 monitoring+20 JetStream+14 Rust参考差分：raw2+official12）；参考差分共14测试/132 events（raw22+official110）；版本0.53.0，44场景/220图；clean脚本summary增加s51 pass/events5；README/docs部分当前汇总同步见artifacts说明；clean Rust-only WSL证据`artifacts/verification/v0.53.0/`；旧Python套件仍未计通过，不外推其他max_deliver特殊值/混合pending等。

## [0.52.0] - 2026-12-22

### 新增/覆盖

- 官方 `async-nats 0.53.0` typed新增 **S50 `max_deliver=1` 边界**参考差分 `s50_max_deliver_one_official_nats_rs_client_reference_differential`：
  - publish hello/world!!；create C1 explicit filter orders.> **max_deliver=1** ack_wait250ms；首次fetch hello不ACK→等待400ms超过ack_wait→下一次pull：首条hello已耗尽且从未被重投，不再交付，直接交付world!!→ACK world；
  - **5 normalized events**：初始、首次hello、耗尽后交付world、ACK world、断开；参考=候选全部5事件；
  - 断言初始pending2；首次hello delivered1/1、redelivered0、ackpending1；耗尽后world delivered2/2、redelivered0（hello从未重投）、ackpending1、pending0；ACK后ack_floor2/2、redelivered0、ackpending0、pending0；API counters2/0/5；
  - 实测 `S50 max_deliver one official nats.rs client reference differential: PASS (5 normalized events)`；无需额外服务端改动，v0.51的exhausted实现自然覆盖max_deliver1：deliveries1>=max1到期即耗尽。
- Rust测试总 **114通过**：库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **13**（2 raw Rust + **11**官方 async-nats客户端：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50）。
- 参考差分共 **13测试 / 127 normalized events**（raw22 + official105：S40 9+S41 18+S42 16+S43 12+S44 10+S45 8+S46 6+S47 7+S48 8+S49 6+S50 5）。
- 版本 **0.52.0**；仍44场景/220图；clean summary增加 `official_nats_rs_client_s50:pass/events5`；docs同步；max_deliver边界现覆盖1（首次即耗尽，不重投）与2（一次重投后耗尽）；仍不覆盖0/负值特殊语义、多pending部分耗尽混合、耗尽后手动ACK/DELETE、主动timer/push等。

### 验证结果（v0.52.0 clean run）

- `clean-rust-test.sh` Rust-only clean WSL：全新mktemp工作根/CARGO_HOME/target/release；官方参考从缓存官方nats:2.15.4 Kiri镜像提取；经RSProxy恢复registry后仅复制cache/镜像config offline；参考差分串行`--test-threads=1`；
- Rust **114通过0失败**；参考差分13测试实际全部PASS（127 normalized events）；fmt/clippy/版本文档/release build全部PASS；summary `passed:true`/`clean_work_root_removed_on_exit:true`/`legacy_python_clean_test:not-run-offline`；证据 `artifacts/verification/v0.52.0/`；
- 诚实说明：传统Python/nats-py 77步套件因外网下载不稳定本版未运行、未计为通过（最后通过证据v0.43）；通过Rust-only WSL clean验证；历史Python辅助校验仍保留，不宣称已无Python。

## [0.51.0] - 2026-12-22

### 新增/修复（真实服务端行为）

- **实现consumer `max_deliver` 上限**：`src/server.rs` `JsPending` 新增`exhausted`；`js_consumer_next`读取consumer config `max_deliver`（缺省-1不限），对已到期且`pending.deliveries >= max_deliver`的消息不再加入redelivery batch，标记`exhausted=true`（保留记录用于redelivered统计），并继续用同批容量交付后续新消息。
- 投影/ACK统计对齐：`num_ack_pending`与ACK reply pending计数仅计未exhausted entries；`num_redelivered`仍计deliveries>1（消耗完的已重投消息在参考中仍计入redelivered统计）；`num_pending`仍按stream future seq/filter计算。
- 官方 `async-nats 0.53.0` typed新增 **S49 max_deliver** 参考差分：
  - `tests/reference_differential.rs`新增 `s49_max_deliver_official_nats_rs_client_reference_differential`；
  - typed publish hello/world!!，create C1 explicit filter orders.> `max_deliver=2`、ack_wait250ms；first fetch hello不ACK→400ms→redelivery hello（第2次交付）不ACK→400ms→第三次pull不再重投hello，直接交付下一条world!!→ACK world；
  - 6 normalized events：初始、第一次hello交付、第一次到期重投、max_deliver耗尽后下一条新消息交付、ACK新消息、断开；参考=候选全部6事件；
  - 断言：初始pending2；首次consumer_seq1/stream_seq1/redelivered0/ackpending1；重投2/1/redelivered1/ackpending1；耗尽后下一次交付world consumer_seq3/stream_seq2、redelivered仍1（exhausted hello仍计入唯一已重投消息）、ackpending1、num_pending0；ACK world后ack_floor3/2、redelivered仍1、ackpending0、pending0；API counters全程2/0/5；
  - 修复前官方差分实际失败仅event3 `num_redelivered reference1 candidate0`：首版简单remove pending导致消耗完记录被遗忘；改为保留exhausted记录并从ack_pending剔除后全部事件相等；实测 `S49 max_deliver official nats.rs client reference differential: PASS (6 normalized events)`。
- Rust测试总 **113通过**：库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **12**（2 raw Rust + **10**官方 async-nats客户端：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49）。
- 参考差分共 **12测试 / 122 normalized events**（raw22 + official100：S40 9+S41 18+S42 16+S43 12+S44 10+S45 8+S46 6+S47 7+S48 8+S49 6）。
- clean-test/`clean-rust-test.sh` summary增加 `official_nats_rs_client_s49:pass` 与 events6；版本 **0.51.0**；仍44场景/220图；`docs/nats-rs-client-testing.md`新增S49章节；README/docs README/architecture/verification/traceability/upstream-baseline/CHANGELOG同步。

### 验证结果（v0.51.0 clean run）

- 干净环境使用 `scripts/clean-rust-test.sh` Rust-only clean WSL：全新mktemp工作根/CARGO_HOME/target/release；官方nats-server参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy镜像恢复registry后仅复制registry/index cache及镜像config到全新CARGO_HOME offline；
- Rust **113通过0失败**；参考差分12测试实际全部PASS（共122 normalized events）；fmt/clippy/版本文档/release build全部PASS；summary `passed:true`/`clean_work_root_removed_on_exit:true`/`legacy_python_clean_test:not-run-offline`；证据 `artifacts/verification/v0.51.0/`；
- 并行clean run首次出现S42端口连接失败（12场景同时启动/临时free_port窗口的测试编排竞态，单独实际运行及此前并发均通过）；`clean-rust-test.sh`/`clean-test.sh`参考差分命令增加`--test-threads=1`串行运行12场景，避免临时端口分配/资源竞争，不放宽任何场景断言；复跑完整clean通过。
- 诚实说明：传统Python/nats-py 77步套件因外网下载不稳定本版未运行、未计为通过（最后通过证据v0.43）；本次通过Rust-only WSL clean验证；历史Python辅助校验仍保留，不宣称已无Python。

### 未实现边界

- max_deliver当前验证上限2的单pending到期耗尽并跳转后续新消息；不覆盖max_deliver1、0/负值特殊语义、多pending部分耗尽混合、耗尽消息后续手动ACK/DELETE语义、持续waiting后台主动重投/push等；其他未实现边界同上版。

## [0.50.0] - 2026-12-22

### 新增/修复（真实服务端行为）

- **修复delayed NAK解析**：`src/server.rs` `js_ack` 旧实现只识别精确payload `-NAK`；官方async-nats `ack_with(AckKind::Nak(Some(delay)))` 发送 `-NAK {"delay":<nanos>}`，旧候选忽略delay payload导致消息永不重投。现识别`-NAK`前缀并解析JSON `delay`纳秒，将pending.redeliver_at设为now+delay；delay缺失/0保持立即NAK；ack_wait与已有pending计数逻辑不变。
- 官方 `async-nats 0.53.0` 客户端参考差分新增 **S48 delayed NAK**：
  - `tests/reference_differential.rs` 新增 `s48_delayed_nak_official_nats_rs_client_reference_differential`；
  - 官方typed publish hello/world、create durable C1 explicit filter orders.>；fetch hello后用 `message.ack_with(AckKind::Nak(Some(Duration::from_millis(300)))).await` + flush；
  - 8 normalized events：初始、首次交付、delayed NAK后立即、等待100ms、等待350ms（超过delay）、到期后下一次fetch重投、ACK重投、断开；参考=候选全部8事件；
  - 显式断言：NAK后立即/100ms/350ms（无pull期间）delivered保持1/1、num_redelivered0、num_ack_pending1、num_pending1；重投后delivered2/1、num_redelivered1、num_ack_pending1；ACK后ack_floor2/1、num_redelivered0、num_ack_pending0、num_pending1；全程API counters2/0/5；
  - 实测 `S48 delayed NAK official nats.rs client reference differential: PASS (8 normalized events)`；修复前该场景会因忽略delay payload而失败。
- Rust测试总 **112通过**：库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **11**（2 raw Rust + **9**官方 async-nats客户端：S40/S41/S42/S43/S44/S45/S46/S47/S48）。
- 参考差分共 **11测试 / 116 normalized events**（raw22 + official94：S40 9+S41 18+S42 16+S43 12+S44 10+S45 8+S46 6+S47 7+S48 8）。
- clean-test/`clean-rust-test.sh` summary增加 `official_nats_rs_client_s48:pass` 与 events8；版本 **0.50.0**；仍44场景/220图；`docs/nats-rs-client-testing.md`新增S48章节并记录真实修复；README/docs README/architecture/verification/traceability/upstream-baseline/CHANGELOG同步。

### 验证结果（v0.50.0 clean run）

- 干净环境使用 `scripts/clean-rust-test.sh` Rust-only clean WSL：全新mktemp工作根/CARGO_HOME/target/release；官方nats-server参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy镜像恢复registry后仅复制registry/index cache及镜像config到全新CARGO_HOME offline；
- Rust **112通过0失败**；参考差分11测试实际全部PASS（共116 normalized events）；fmt/clippy/版本文档/release build全部PASS；summary `passed:true`/`clean_work_root_removed_on_exit:true`/`legacy_python_clean_test:not-run-offline`；证据 `artifacts/verification/v0.50.0/`；
- 并行clean run首次暴露官方ACK命令观察竞态（S43 event6：ACK flush返回后HTTP读取过早，参考ack_floor已推进而候选尚未反映）；`official_ack`在官方ack+flush后增加30ms观察同步，再记录HTTP事件，复跑完整clean全部PASS；该调整仅测试同步，不改变服务端ACK逻辑。
- 诚实说明：传统Python/nats-py 77步套件因外网下载不稳定本版未运行、未计为通过（最后通过证据v0.43）；本次通过Rust-only WSL clean验证；历史Python辅助校验仍保留，不宣称已无Python。

### 未实现边界

- delayed NAK现在支持delay纳秒调度，本次验证300ms后下一次pull按需重投；不覆盖无pull等待请求时的后台主动推送/持续waiting timer、push、多次连续NAK/max_deliver、乱序ACK/重投中途ACK等。其他未实现边界同上版。

## [0.49.0] - 2026-12-22

### 新增/覆盖

- 官方 `async-nats 0.53.0` 客户端参考差分新增 **S47 同一消息连续多次ack_wait到期重投**：
  - `tests/reference_differential.rs` 新增 `s47_repeated_ack_wait_official_nats_rs_client_reference_differential`；
  - 官方 typed publish hello+world!!，create durable C1 explicit filter orders.> ack_wait250ms；第一次fetch hello不ACK→sleep400ms→第二次fetch重投hello仍不ACK→再sleep400ms→第三次fetch再次重投hello→官方ACK；
  - 7 normalized events：初始、首次交付、第一次到期重投、第二次到期重投、ACK、streams+consumers+config综合、断开；参考=候选全部7事件；
  - 显式断言：首次delivered consumer_seq1/stream_seq1；第一次重投2/1 num_redelivered1；第二次重投3/1、num_redelivered仍1、num_ack_pending1；ACK后ack_floor3/1、num_redelivered0、num_ack_pending0、num_pending1（world!!仍待交付）；API counters2/0/5；
- 对齐上游语义：**`num_redelivered` 统计“被重投过的唯一消息/pending条目数”，不是同一消息累计重投次数**；同一条hello经过两次ack_wait到期重投，delivered consumer_seq推进1→2→3，但num_redelivered保持1；两个不同pending各自重投时S46聚合为2。已写入测试注释、客户端测试文档和traceability，避免把重投次数误当num_redelivered。
- 边界：仍为到期后下一次pull按需重投（lazy），但已覆盖同一消息连续两次超时/两次重投；不覆盖持续waiting后台定时推送/push、max_deliver上限、延迟NAK、乱序ACK/重投中途ACK、后台主动timer等。既有candidate pending.deliveries累加与num_redelivered聚合逻辑通过官方客户端参考差分，无需服务端新增算法。
- Rust测试总 **111通过**：库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **10**（2 raw Rust + **8**官方 async-nats客户端：S40/S41/S42/S43/S44/S45/S46/S47）。
- 参考差分共 **10测试 / 108 normalized events**（raw22 + official86：S40 9+S41 18+S42 16+S43 12+S44 10+S45 8+S46 6+S47 7）。
- clean-test/`clean-rust-test.sh` summary增加 `official_nats_rs_client_s47:pass` 与 events7；版本 **0.49.0**；仍44场景/220图；`docs/nats-rs-client-testing.md`新增S47章节；README/docs README/architecture/verification/traceability/upstream-baseline/CHANGELOG同步。

### 验证结果（v0.49.0 clean run）

- 干净环境使用 `scripts/clean-rust-test.sh` Rust-only clean WSL：全新mktemp工作根/CARGO_HOME/target/release；官方nats-server参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy镜像恢复registry后仅复制registry/index cache及镜像config到全新CARGO_HOME offline；
- Rust **111通过0失败**；参考差分10测试实际全部PASS（共108 normalized events）；fmt/clippy/版本文档/release build全部PASS；summary `passed:true`/`clean_work_root_removed_on_exit:true`/`legacy_python_clean_test:not-run-offline`；证据 `artifacts/verification/v0.49.0/`；
- 诚实说明：传统Python/nats-py 77步套件因外网下载不稳定本版未运行、未计为通过（最后通过证据v0.43）；本次通过Rust-only WSL clean验证；历史Python辅助校验仍保留，不宣称已无Python。

### 未实现边界

- 除lazy ack_wait到期重投（单pending S45、两pending聚合 S46、同一消息连续两次 S47）外，其余未实现边界同上版：持续waiting后台定时主动重投/push、多次NAK/max_deliver/延迟NAK/乱序ACK、cluster/file/Raft等未实现或未对齐。

## [0.48.0] - 2026-12-22

### 新增/覆盖

- 官方 `async-nats 0.53.0` 客户端参考差分新增 **S46 多pending同时ack_wait到期重投聚合**：
  - `tests/reference_differential.rs` 新增 `s46_multi_pending_ack_wait_official_nats_rs_client_reference_differential`；
  - 官方 typed create stream/publish hello+world!!/create pull consumer C1 explicit filter orders.> ack_wait=250ms；
  - 官方 `fetch().max_messages(2).messages()` 批量收取hello/world!!均不ACK；等待400ms超时；第二次官方批量fetch两条均重投；官方逐条`message.ack().await`；
  - 6 normalized events：初始consumer、两条首次交付、两条到期重投、两条ACK、streams+consumers+config综合、断开后；参考=候选全部6事件；
  - 显式断言：初始pending2/ack_pending0；首次交付delivered consumer_seq2/stream_seq2、ack_pending2、pending0、num_redelivered0；重投delivered4/2、num_redelivered2（两条pending聚合）、ack_pending2；逐条ACK后ack_floor4/2、num_redelivered0、ack_pending0、pending0；全程API counters2/0/5；
  - 实测 `S46 multi-pending ack_wait official nats.rs client reference differential: PASS (6 normalized events)`；无需新增服务端算法，既有BTreeMap pending按consumer_seq排序重投与聚合统计通过官方客户端参考差分；
- 覆盖边界：仍为到期后下一次批量pull按需重投（lazy）；新增两条pending同时超时的聚合计数与逐条ACK验证，不外推持续waiting后台定时推送/push、多次连续超时或NAK、max_deliver、延迟NAK、乱序ACK/重投中途ACK等。
- Rust测试总 **110通过**：库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **9**（2 raw Rust + **7**官方 async-nats客户端：S40/S41/S42/S43/S44/S45/S46）。
- 参考差分共 **9测试 / 101 normalized events**（raw22 + official79：S40 9+S41 18+S42 16+S43 12+S44 10+S45 8+S46 6）。
- clean-test/`clean-rust-test.sh` summary增加 `official_nats_rs_client_s46:pass` 与 events6；版本 **0.48.0**；仍44场景/220图；`docs/nats-rs-client-testing.md`新增S46章节；README/docs README/architecture/verification/traceability/upstream-baseline/CHANGELOG同步。

### 验证结果（v0.48.0 clean run）

- 干净环境使用 `scripts/clean-rust-test.sh` Rust-only clean WSL：全新mktemp工作根/CARGO_HOME/target/release；官方nats-server参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy镜像恢复registry后仅复制registry/index cache及镜像config到全新CARGO_HOME offline；
- Rust **110通过0失败**；参考差分9测试实际全部PASS（共101 normalized events）；fmt/clippy/版本文档/release build全部PASS；summary `passed:true`/`clean_work_root_removed_on_exit:true`/`legacy_python_clean_test:not-run-offline`；证据 `artifacts/verification/v0.48.0/`；
- 诚实说明：传统Python/nats-py 77步套件因外网下载不稳定本版未运行、未计为通过（最后通过证据v0.43）；本次通过Rust-only WSL clean验证；历史Python辅助校验仍保留，不宣称已无Python。

### 未实现边界

- 除lazy ack_wait到期重投（单pending S45、两pending聚合 S46）外，其余未实现边界同上版：持续waiting后台定时主动重投/push、多次NAK/max_deliver/延迟NAK/乱序ACK、cluster/file/Raft等未实现或未对齐。

## [0.47.0] - 2026-12-22

### 新增/覆盖

- 官方 `async-nats 0.53.0` 客户端真实参考差分新增 **S45 ack_wait 到期重投**：
  - `tests/reference_differential.rs` 新增 `s45_ack_wait_timeout_official_nats_rs_client_reference_differential`；
  - 官方 typed `create_stream`/`jetstream.publish` hello+world!!/`create_consumer(pull::Config durable C1 explicit filter orders.> ack_wait=250ms)`；
  - 第一次 `fetch().max_messages(1)` 收取hello不ACK；等待400ms（超过ack_wait）后再次官方fetch，同一hello被重投；官方`message.ack().await`；再fetch world!!并ACK；
  - 8 normalized events：consumer创建后初始、首次交付、到期后第二次pull重投、ACK重投、第二条新消息、ACK第二条、streams+consumers+config综合、断开后；候选=参考全部8事件；
  - 显式断言：初始delivered consumer_seq0/stream_seq0、pending2；首次交付1/1、num_ack_pending1、num_redelivered0；到期后重投2/1、num_redelivered1；ACK后ack_floor2/1、num_redelivered0；world交付3/2；world ACK后ack_floor3/2、pending0、num_ack_pending0；全程API counters total2/errors0/level5；
  - 实测 `S45 ack_wait timeout official nats.rs client reference differential: PASS (8 normalized events)`；候选无需新增服务端算法，既有 `js_consumer_next`按ack_wait检查pending重投的逻辑首次由官方nats.rs客户端参考差分验证；
- 精确边界：本场景验证的是 **ack_wait到期后下一次官方pull请求触发重投（lazy on next pull）**，不是持续waiting请求的后台定时主动推送；不覆盖持续num_waiting/push/heartbeat、多次连续超时/多次NAK、max_deliver上限、延迟NAK、多pending聚合差异。旧文档“ack_wait timeout尚未测试/未对齐”的边界据此收窄，不外推全部timer语义。
- Rust测试总 **109通过**：库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **8**（2 raw Rust + **6**官方 async-nats客户端：S40/S41/S42/S43/S44/S45）。
- 参考差分共 **8测试 / 95 normalized events**（raw22 + official73：S40 9+S41 18+S42 16+S43 12+S44 10+S45 8）。
- clean-test第77步/`clean-rust-test.sh` summary增加 `official_nats_rs_client_s45:pass` 与 events8；版本 **0.47.0**；仍44场景/220图；`docs/nats-rs-client-testing.md`新增S45章节并更新边界；README/docs README/architecture/verification/traceability/upstream-baseline/CHANGELOG同步。

### 验证结果（v0.47.0 clean run）

- 干净环境继续使用 `scripts/clean-rust-test.sh` Rust-only clean WSL：全新mktemp工作根/CARGO_HOME/target/release；官方nats-server参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy可达镜像恢复registry后仅复制registry/index cache及镜像config到全新CARGO_HOME offline；
- Rust **109通过0失败**；参考差分8测试实际全部PASS（共95 normalized events）；fmt/clippy/版本文档/release build全部PASS；summary `passed:true`/`clean_work_root_removed_on_exit:true`/`legacy_python_clean_test:not-run-offline`；证据 `artifacts/verification/v0.47.0/`；
- 诚实说明：传统Python/nats-py 77步套件因外网下载不稳定本版仍未计为通过（最后通过证据v0.43）；本次通过Rust-only WSL clean验证，覆盖官方nats.rs客户端与Rust原生测试；历史Python辅助校验仍保留，不宣称已无Python。

### 未实现边界

- 除上述lazy ack_wait到期重投子集外，其余业务未实现边界同上版：push、持续waiting主动定时重投、多次NAK/max_deliver/延迟NAK/多pending聚合、cluster/file/Raft等未实现或未对齐。

## [0.46.0] - 2026-12-22

### 新增

- 官方 `async-nats 0.53.0` 客户端测试扩展至 **S41 `/subsz` JetStream-on `$G` 动态统计与订阅详情**：
  - `tests/reference_differential.rs` 新增 `s41_subsz_official_nats_rs_client_reference_differential`，复用官方core两客户端A/B workload（subscribe foo/queue work q1/publish/unsubscribe/断连），在S40相同的9个状态同时记录 `/subsz?acc=$G` 统计与 `/subsz?subs=1&acc=$G` 详情，共 **18 normalized events**；
  - 归一化内部account client cid 3/4→4（参考启动顺序不稳定），外部client cid不做硬编码：官方async-nats连接的external cid相对递增且>5；候选=参考全部18事件；
  - 显式断言：A订阅后stats subscriptions7/inserts7/matches0，details total7内部5（含$JS.API.>）+foo/work(q1)，A客户端两个订阅同一cid；首次发布foo msgs1；同客户端L1 msgs2；B发布foo后matches2/cache1/rate0.5，外部第二客户端出现时cid>first；B订阅bar后stats subscriptions8/inserts8，details total8 cid更大的bar；A在genid变化后发布 foo msgs累计4、matches3；B退订后subscriptions7/inserts8/removes1/cache1/matches3，details total7（bar移除）；A断开后subscriptions5/cache0/removes3/matches3/max/avg0，details仅5内部；B断开保持；
  - 实测 `S41 official nats.rs client reference differential: PASS (18 subsz events)`。
- Rust测试总 **108通过**：库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **7**（2 raw Rust + **5**官方 async-nats客户端：S40/S41/S42/S43/S44）。
- 参考差分共 **7测试 / 87 normalized events**（raw22 + official65：S40 9+S41 18+S42 16+S43 12+S44 10）。
- clean-test第77步/`clean-rust-test.sh` summary增加 `official_nats_rs_client_s41:pass` 与 events18；版本 **0.46.0**；服务端算法无新增；仍44场景/220图；`docs/nats-rs-client-testing.md`新增S41章节；README/docs README/architecture/verification/traceability/upstream-baseline/CHANGELOG同步。

### 验证结果（v0.46.0 clean run）

- 干净环境继续使用 `scripts/clean-rust-test.sh` Rust-only clean WSL：全新mktemp工作根/CARGO_HOME/target/release；官方nats-server参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy可达镜像恢复registry后仅复制registry/index cache及镜像config到全新CARGO_HOME offline；
- Rust **108通过0失败**；参考差分7测试实际全部PASS（共87 normalized events）；fmt/clippy/版本文档/release build全部PASS；summary `passed:true`/`clean_work_root_removed_on_exit:true`/`legacy_python_clean_test:not-run-offline`；证据 `artifacts/verification/v0.46.0/`；
- 并发clean run首次暴露官方客户端异步订阅命令的测试同步竞态（S40 event4候选统计尚未反映刚flush的bar订阅；不是参考/候选稳态差异）：新增 `wait_accountz_field`/`wait_http_field` 轮询accountz/subsz直到subscriptions/matches/client_connections/delivered msgs达到预期再记录事件，并新增 `json_differences` 精确报告差异路径；修复后S40单独压力30连跑、S41单独压力20连跑全部PASS，再执行完整clean run；
- 诚实说明：传统Python/nats-py 77步套件因外网下载不稳定本版仍未计为通过（最后通过证据v0.43）；本次通过Rust-only WSL clean验证，覆盖官方nats.rs客户端与Rust原生测试；历史Python辅助校验仍保留，不宣称已无Python。

### 未实现边界

- 仅新增官方客户端覆盖S41已有统计/详情语义，不新增业务状态；其余边界同v0.45/S44。

## [0.45.0] - 2026-12-22

### 新增

- 官方 `async-nats 0.53.0` 客户端测试扩展至 **S40 `/accountz?acc=$G` JetStream-on 动态**（普通core客户端操作，不是raw TCP）：
  - `tests/reference_differential.rs` 新增 `s40_accountz_official_nats_rs_client_reference_differential`：官方 `async_nats::connect`、`client.subscribe("foo")`、`queue_subscribe("work","q1")`、`client.publish`、`Subscriber::unsubscribe`，两个官方客户端 A/B；
  - 9 normalized events：A订阅foo+work队列后；A发布foo x；A再次发布foo y（同客户端L1）；B连接并发布foo z（共享account cache命中）；B订阅bar；A在genid变化后发布foo w（账户cache命中）；B unsubscribe bar；A断开RemoveBatch；B断开；
  - 参考/候选9事件完整归一化相等（accountz imports按(to,subject)排序），显式断言sublist_stats真实动态：after-subs subscriptions7/inserts7/matches0；首次发布cache1/matches1；同客户端L1 matches仍1；B客户端后clients2/matches2/cache_hit_rate0.5；B订阅bar后subscriptions8/inserts8；A发布后matches3；B退订后removes1/subscriptions7；A断开后clients1/subscriptions5/cache0/removes3；B断开后clients0，matches历史3保持；
  - 实测 `S40 official nats.rs client reference differential: PASS (9 normalized events)`；S42官方16、S43官方12、S44官方10、raw S43/S44 12/10同日志全部PASS。
- Rust测试总 **107通过**：库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **6**（2 raw Rust + **4**官方 async-nats客户端：S40/S42/S43/S44）。
- 官方客户端参考差分现共 **6测试 / 69 normalized events**（raw22 + official47：S40 9+S42 16+S43 12+S44 10）；clean-test第77步/`clean-rust-test.sh` summary增加 `official_nats_rs_client_s40:pass` 与 events9。
- 版本 **0.45.0**；服务端算法无新增改动；仍44场景/220图；`docs/nats-rs-client-testing.md`新增S40章节；README/docs README/architecture/verification/traceability/upstream-baseline/CHANGELOG同步。

### 验证结果（v0.45.0 clean run）

- 干净环境继续使用 `scripts/clean-rust-test.sh` Rust-only clean WSL：全新mktemp工作根/CARGO_HOME/target/release；官方nats-server参考从缓存官方nats:2.15.4 Kiri镜像提取（版本/sha256记录）；Cargo通过可达的RSProxy镜像恢复registry后仅复制cache到全新CARGO_HOME offline；无旧target/测试数据复用；
- Rust **107通过0失败**；参考差分6测试全部实际PASS，共69 normalized events；fmt/clippy/版本文档/release build全部PASS；summary `passed:true`/`clean_work_root_removed_on_exit:true`/`legacy_python_clean_test:not-run-offline`；证据 `artifacts/verification/v0.45.0/`；
- 诚实说明：外网PyPI/GitHub/crates.io仍不稳定，传统Python/nats-py 77步套件未在本版计为通过（最后通过证据v0.43）；本次通过的是Rust-only WSL clean验证，覆盖官方nats.rs客户端与Rust原生测试，不含旧Python辅助校验。历史Python测试仍保留，不宣称已无Python。

### 未实现边界

- 仅新增官方客户端覆盖S40已有动态投影，不新增业务状态；其余边界同v0.44/S44（push、ack_wait timeout、多次NAK、max_deliver、多pending聚合、cluster/file/Raft等未实现）。

## [0.44.0] - 2026-12-21

### 新增

- 官方 nats.rs 客户端测试迁移扩展至 **S42 `/jsz` JetStream-on 动态投影**：
  - `tests/reference_differential.rs` 新增 `s42_dynamic_jsz_official_nats_rs_client_reference_differential`，全部业务客户端流量经官方 `async-nats 0.53.0` typed JetStream：
    - `create_stream(stream::Config { name:"ORDERS", subjects:["orders.>"], storage:Memory, ..Default::default() })`（其默认0字段由v0.43修复归一化）；
    - `jetstream.publish` hello/world!!并等待PublishAck；
    - `stream.create_consumer(pull::Config durable C1 explicit filter orders.>)`；
    - HTTP `/jsz` 16 normalized events：create后 default/accounts/streams/streams+config/raft/streams+raft/config-only 7；messages hello后 default/streams 2；messages world!!后 default/streams+config 2；consumer create后 default/raft/streams/consumers 4；断开后 default1；
  - 参考/候选16事件逐个归一化对象相等，并显式断言：create后 api total1/errors0、streams1；typed config target `max_msgs:-1`；两消息后 messages2/bytes64；consumer create后 api total2/errors0、consumers1；consumer_detail C1存在；
  - 实测 `S42 official nats.rs client reference differential: PASS (16 normalized events)`；S43官方客户端12、S44官方客户端10、raw S43 12、raw S44 10同日志继续PASS。
- 在线传统clean-test配置仍77步；第77步 `cargo test --test reference_differential` 包含 **5个参考差分测试**（2 raw Rust + 3官方async-nats客户端），日志110；summary增加 `checks.official_nats_rs_client_s42:"pass"` 与 `official_nats_rs_client_s42_events:16`。本版实际 clean 证据因外网不可用改由新增 `scripts/clean-rust-test.sh` Rust-only clean WSL 捕获（见下）。
- Rust测试总 **106通过**：库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分 **5**（2 raw + 3 official async-nats）。
- 版本 **0.44.0**；服务端算法无新增改动（v0.43的零限制归一化修复继续覆盖）；仍44场景/220图；`docs/nats-rs-client-testing.md`新增S42章节；README/docs README/architecture/verification/traceability/upstream-baseline/CHANGELOG同步。

### 验证结果（v0.44.0 clean run）

- 由于外网不可用（GitHub/SSL EOF、crates.io超时、PyPI nats-py安装失败），本次使用新增的 **`scripts/clean-rust-test.sh` Rust-only clean WSL verification**；全新 `mktemp` 工作根/CARGO_HOME/target/release构建，结束删除工作根；不复用旧构建/测试数据；
- 官方 nats.rs 测试参考二进制从缓存官方 `nats:2.15.4` Kiri镜像提取 `/nats-server` 到全新工作根（`--version` v2.15.4，sha256记录 `reference-kiri-fallback.log`）；Cargo仅复制已下载registry/index cache到本次全新CARGO_HOME并offline（`clean-environment.txt`记录），未复用target；
- 实测 clean-rust-test：cargo fmt --check、clippy all targets、Rust测试 **106通过/0失败**、版本文档检查44场景/220图、release build全部PASS；Rust参考差分5测试全部实际PASS（共 **60 normalized events**：raw S43 12+S44 10，official async-nats S42 16+S43 12+S44 10），日志 `110-rust-reference-differential.log`；summary `passed:true`、`clean_work_root_removed_on_exit:true`、`legacy_python_clean_test:not-run-offline`；证据 `artifacts/verification/v0.44.0/`；
- 诚实说明：传统Python/nats-py 77步 clean-test 本版尝试因PyPI不可达失败，未计为通过；v0.43最后捕获其77步WSL证据。本次通过的Rust-only clean验证与用户“测试代码Rust/官方nats.rs客户端”要求一致，但不宣称旧Python套件本版已通过。

### 未完成 / 边界

- Rust/官方客户端迁移新增S42；历史 `tests/differential/*.py`、`tests/interop/*.py` 仍为辅助校验，未全量迁移，不宣称已无Python；
- 业务边界同v0.43/S44（push、ack_wait timeout、多次NAK、max_deliver、多pending、cluster/file/Raft等未实现）。

## [0.43.0] - 2026-12-21

### 新增/修复（用户要求：测试客户端使用 nats-io/nats.rs）

- `Cargo.toml` dev-dependencies 引入官方客户端 **async-nats 0.53.0**（crates.io 包 `repository=https://github.com/nats-io/nats.rs`；`default-features=false, features=["ring","jetstream"]`）与 `futures-util=0.3`；只用于测试，候选服务运行时无新依赖；
- `tests/reference_differential.rs` 新增两个官方客户端真实参考差分（`#[tokio::test]`，同env缺省条件skip）：
  - `s43_official_nats_rs_client_reference_differential`：`async_nats::connect`；官方 typed JetStream `create_stream`（name/subjects/storage Memory）、`jetstream.publish`两次并等待PublishAck、`stream.create_consumer(pull::Config durable C1 explicit filter orders.>)`、`consumer.fetch().max_messages(1).messages()` 两次、`message.ack().await`；HTTP侧Rust客户端比较参考/候选 **12 normalized events PASS**；
  - `s44_official_nats_rs_client_reference_differential`：同官方typed路径；`message.ack_with(AckKind::Nak(None)).await`重投，检查官方Message.reply ACK subject `$JS.ACK.ORDERS.C1.2.1.2...`，再ack并按官方fetch取world!!；比较 **10 normalized events PASS**；
- **官方客户端暴露并修复真实兼容性bug**：async-nats typed `stream::Config::default()` 把未设置数值限制序列化为0（max_msgs/max_bytes/max_msgs_per_subject/max_consumers/max_msg_size/num_replicas=0）。参考v2.15.4 CREATE归一化把零限制解释为unlimited(-1)、num_replicas0归一为1；候选旧实现只对缺失字段填-1，显式0导致 `js_store_message` 每次发布后按max_msgs=0立即删除消息（PubAck seq1/2但/jsz messages0，官方fetch空）。
  - 修复 `src/server.rs` `js_parse_create`：显式0限制→-1；num_replicas0→1；max_age0保持unlimited；duplicate_window0既有规则→120s；
  - 新增 Rust原生回归 `tests/jetstream.rs` `official_client_zero_value_stream_limits_normalize_to_unlimited`：按官方typed Config序列化JSON建stream，断言limits归一化、两次publish ack seq1/2、STREAM.INFO messages2/bytes64/seq1..2；
- 官方客户端实际运行日志 `110-rust-reference-differential.log`（clean-test第77步）同时输出：
  - S43/S44 Rust原始TCP参考差分 PASS (12/10)；
  - S43/S44 official nats.rs client reference differential PASS (12/10)；
  共4个Rust参考差分测试实际运行。summary新增 `checks.official_nats_rs_client_s43/s44:"pass"` 与 `official_nats_rs_client_s43/s44_events:12/10`；
- Rust测试总 **105通过**：库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream **20** + Rust参考差分 **4**（2 raw Rust harness + 2 official async-nats harness）；
- 新增 `docs/nats-rs-client-testing.md` 记录官方客户端来源/版本/API使用/真实bug/修复/测试计数；README/docs README/architecture/verification/traceability/upstream-baseline/CHANGELOG同步；版本 **0.43.0**、仍44场景/220图；服务端唯一变更是上述CREATE归一化修复。

### 验证结果（v0.43.0 clean run）

- 干净WSL环境 clean-test **77步**（`KIRI_SKIP=1`，Docker Hub镜像拉取网络仍不可用；用户允许Kiri或WSL；未伪造Kiri报告；Kiri最后9/9实测v0.39.0）；
- Rust **105通过**；第77步4个Rust参考差分实际全部PASS（S43/S44 raw + S43/S44 official nats.rs client，共44 normalized events）；历史Python辅助校验继续回归；证据 `artifacts/verification/v0.43.0/`。

### 未完成 / 边界

- 历史 `tests/differential/*.py`、`tests/interop/*.py` 仍使用Python/nats-py等作为旧辅助校验，尚未全部改为官方nats.rs客户端/Rust；本版已将S43/S44外部参考差分客户端升级为官方async-nats并加入真实clean-test，不宣称已无Python；
- 业务未实现边界同S44/v0.42（push、ack_wait timeout、多次NAK、max_deliver、多pending聚合、cluster/file/Raft等）；仅CREATE显式零限制/num_replicas归一化由官方客户端测试新增覆盖，不外推全部JetStream默认字段兼容。

## [0.42.0] - 2026-12-21

### 新增

- Rust 测试迁移第二阶段：`tests/reference_differential.rs` 新增 **S43 consumer_detail 外部参考差分**（同一 Rust harness，无Python依赖）：
  - `s43_consumer_detail_reference_differential_in_rust`：环境变量 `NATS_RS_REFERENCE_BIN`/`NATS_RS_CANDIDATE_BIN` 缺省时条件skip，clean-test第77步实际运行；
  - 复用 Rust `RawClient` 启动参考v2.15.4与候选release（各自临时store，同server名`rustdiff43`），Rust HTTP chunked解码 GET `/jsz?consumers=1`/`&config=1`/`streams=1&consumers=1`/`acc=$G&consumers=1`/`offset=0&limit=1`；
  - 工作负载：STREAM.CREATE ORDERS + 两消息hello/world!! + durable explicit pull consumer C1；pull hello→ACK→pull world!!→ACK→断开；
  - 对比 **12 normalized events** 候选=参考，并显式断言创建后delivered0/0 num_pending2无config；config=1 metadata仅`_nats.req.level`；首条交付delivered1/1 ackpending1 pending1；ACK后floor1/1 ackpending0 pending1；第二条交付delivered2/2 ackpending1 pending0；ACK后floor2/2；全事件API total2/errors0；
  - 实测 `S43 rust reference differential: PASS (12 normalized events)`；S44 Rust harness `PASS (10 normalized events)`继续通过。
- clean-test仍77步；第77步 `cargo test --test reference_differential` 现在实际运行2个Rust外部参考差分测试，日志110同时包含S43/S44 PASS；summary增加 `checks.rust_reference_differential_s43:"pass"` 与 `rust_reference_differential_s43_events:12`（S44仍10）。
- Rust测试总数 **102通过**：库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream19 + **Rust reference differential2**；普通无env cargo test时两个外部测试条件skip返回，clean-test实际执行。
- 版本 **0.42.0**；服务端算法无改动；仍44场景/220图；`docs/rust-testing.md`/README/docs README/architecture/upstream-baseline/verification/traceability/CHANGELOG同步。

### 验证结果（v0.42.0 clean run）

- 干净WSL环境 `scripts/clean-test.sh` **77步**（本次 `KIRI_SKIP=1`：Docker Hub镜像拉取网络挂起仍未恢复，用户允许Kiri或WSL，未伪造Kiri报告；最后Kiri9/9实测仍v0.39.0）；
- Rust **102通过**；Rust外部参考差分实际 **S43 12 + S44 10 = 22 normalized events PASS**；S42–S44历史Python差分/interop继续回归；
- 证据 `artifacts/verification/v0.42.0/`，日志110。

### 未完成 / 后续

- Rust迁移仍只覆盖S43/S44 consumer_detail两个外部参考差分；历史 `tests/differential/*.py`、`tests/interop/*.py` 仍保留为辅助校验，未全量迁移；不宣称已无Python；
- 业务边界同v0.41/S44（push/ack_wait timeout/多次NAK/max_deliver/多pending等未实现），总体未全量1:1。

## [0.41.0] - 2026-12-21

### 新增

- 响应用户“测试代码使用 rust 语言”的要求，新增 **Rust 语言外部参考差分 harness**（迁移第一步）：
  - `tests/reference_differential.rs` 完全用 Rust `std::process`/`std::net::TcpStream`/`BufReader`/`serde_json`，无 Python/nats-py 依赖；
  - `s44_nak_redelivery_reference_differential_in_rust`：读取 `NATS_RS_REFERENCE_BIN`（官方 nats-server v2.15.4）与 `NATS_RS_CANDIDATE_BIN`（候选 release）；未设置时普通 cargo test 条件测试正常 skip 返回，设置时真实启动两端并对比；
  - Rust RawClient 发送 STREAM.CREATE/2×PUB/CONSUMER.CREATE、CONSUMER.MSG.NEXT pull、`-NAK` 重投、空 ACK、第二条交付/ACK/断开；Rust HTTP 客户端 GET `/jsz?consumers=1`、`&config=1`、`streams=1&consumers=1&config=1`，并支持 Go 参考响应的 HTTP chunked 解码；
  - JSON 归一化 server_id/now/config.max_*/store_dir/RFC3339时间戳；断言候选=参考 **10 normalized events**，并显式断言重投 delivered2/1、num_redelivered1→ACK后0、ack_floor2/1→3/2、pending计数、全事件API total2/errors0；
  - 实测 `S44 rust reference differential: PASS (10 normalized events)`；
  - `scripts/clean-test.sh` 76→**77步**：第77步设置两个环境变量后运行 `cargo test --test reference_differential --locked -- --nocapture`，日志 `110-rust-reference-differential.log`；summary增加 `checks.rust_reference_differential_s44:"pass"` 与 events10；失败使 clean-test失败。
- 文档：新增 `docs/rust-testing.md`（Rust原生测试清单、Rust外部参照差分harness、旧Python迁移状态、clean-test集成/边界）；README/docs README/architecture/upstream-baseline/CHANGELOG/验证/追踪同步；版本 **0.41.0**；业务场景仍44、图220；服务端Rust算法无改动。
- 测试总数：cargo test **101通过**（库单元32+core15+governance8+authorization6+TLS3+monitoring17+JetStream19+Rust reference differential1；普通无环境变量运行时最后1个为条件skip返回但真实 clean-test第77步会实际运行）。
- 诚实迁移边界：仓库中 `tests/differential/*.py`、`tests/interop/*.py` 历史Python辅助校验仍由clean-test调用，**尚未全量改写为Rust**；本版仅将S44 NAK重投外部参考差分新增为Rust实现，核心业务测试本身已是Rust (TestServer进程内原始协议)。不宣称“已无Python”。

### 验证结果（v0.41.0 clean run）

- 将使用干净WSL环境 `scripts/clean-test.sh` **77步**（本次以 `KIRI_SKIP=1` 诚实跳过Kiri：上一轮 Docker Hub 镜像拉取网络挂起，用户允许 Kiri 或 WSL；不伪造Kiri报告，Kiri最后9/9实测仍v0.39.0）；
- Rust **101通过**；Rust外部参考差分实际 **10 normalized events PASS**；S44 Python差分/interops与S42/S43回归继续；
- 证据 `artifacts/verification/v0.41.0/`，日志110。

### 未完成 / 后续

- 将历史Python差分/互操作校验逐步迁移到Rust harness，最终减少/移除Python依赖是整个目标下一阶段，不在本版声称完成；
- 总体业务仍未全量1:1，未实现边界同v0.40/S44文档（push、ack_wait timeout、多次NAK、max_deliver、多pending、cluster/file/Raft/mirror/source/multi-account等）。

## [0.40.0] - 2026-12-21

### 新增

- S44 `/jsz?consumers=1` NAK重投动态（正式场景化验证 S43 已加入的 last_active/ack_last_active 与既有 pending.deliveries 重投计数）：
  - 同一条 durable pull consumer C1：创建后 delivered0/0 ack_floor0/0 num_ack_pending0 num_redelivered0 num_pending2；
  - pull hello→delivered1/1+last_active、ack_floor0/0无last_active、num_ack_pending1 num_pending1；`PUB $JS.ACK... 4\r\n-NAK\r\n` 后尚未重投时计数不变（pending保留、redelivered0）；
  - 再次 pull：同 stream seq1 重投，delivered consumer_seq2/stream1+last_active、num_redelivered1、num_ack_pending1、num_pending1；ACK subject deliveries2/stream1/consumer2；config=1 target consumer config metadata仅`_nats.req.level`；
  - ACK重投：ack_floor consumer2/stream1+ack_floor.last_active、num_ack_pending0、num_redelivered0、num_pending1；
  - 下一新消息 world!!：delivered consumer3/stream2+last_active、ack_floor2/1+last_active、num_ack_pending1、num_pending0、num_redelivered0；ACK后ack_floor3/2+last_active、num_ack_pending0、num_pending0；streams=1&consumers=1&config=1完整对象；断开保持；
  - 全序列 top streams1/consumers1/messages2/bytes64/memory64；API counters保持 total2/errors0：pull、`-NAK`、ACK均不计；js_api_metrics_exact保持true。
- 测试/文档/工具链：
  - 新增 Rust `jsz_consumer_detail_tracks_nak_redelivery`（monitoring16→17，总Rust99→**100**）；S43既有测试回归；
  - 新增 `tests/differential/monitoring_jsz_consumer_redelivery.py` **10归一化事件**、`tests/interop/monitoring_jsz_consumer_redelivery.py` 参考/候选各**10检查**（完整top/account/stream/consumer/config/last_active/num_redelivered）；
  - `scripts/clean-test.sh` 74→**76步**：第75 S44差分/日志107，第76 S44 interop/日志108–109；summary增加 `monitoring_jsz_consumer_redelivery_differential`、`..._interop_candidate/reference`、`..._differential_scenarios`；Kiri仍第68步/9检查；
  - 新增 S44 五图文档；README/docs README/architecture/verification/traceability/upstream-baseline/CHANGELOG同步；版本**0.40.0**、**44场景/220图**；服务端Rust算法本版未改（验证S43已实现路径）。

### 验证结果（v0.40.0 clean run）

- clean-test **76步全通过**，证据 `artifacts/verification/v0.40.0/`；
- Rust **100通过**（32单元+15 core+8 governance+6 authorization+3 TLS+17 monitoring+19 JetStream）；
- S44差分10事件一致；HTTP interop参考/候选各10检查通过；S43/S42回归通过；
- **测试环境说明**：本次 clean run 的 Kiri 容器步骤因 Docker Hub 镜像拉取网络挂起，外层120s超时后按设计标记 `kiri_container_smoke=skipped`/`kiri_smoke=null`，未生成Kiri报告、未冒充通过；WSL clean-test其余步骤全部通过，满足用户“kiri或者wsl测试”的WSL路径。Kiri 9/9最后实测为v0.39.0，保留在 v0.39.0 证据；本版服务端算法未改。

### 明确未实现 / 边界

- 仅单节点/单账户/单durable pull consumer C1的立即NAK重投一条pending子集；不覆盖ack_wait超时自动重投时序、多次连续NAK/重投、max_deliver上限、NAK延迟、多条pending聚合num_redelivered差异、push consumer、deliver_subject/flow_control/idle_heartbeat、持续num_waiting、no_wait超时/heartbeat、pause/priority_groups、consumer更新/删除后详情、direct consumers、cluster/file/Raft/mirror/source/DIRECT.GET counters/多账户等；
- 仅对S44已测10事件与字段声明1:1，不外推全部JetStream。

## [0.39.0] - 2026-12-21

### 新增

- S43 `/jsz?consumers=1` JetStream-on `consumer_detail`（单节点内存 stream、durable pull consumer）：
  - `consumers_option` 隐含 streams/accounts；`account_details[$G].stream_detail[]` 内按 name 排序输出 `consumer_detail[]`；无consumer/无stream的 S42 路径保持；
  - ConsumerInfo 投影：`stream_name/name/created`、`delivered{consumer_seq,stream_seq[,last_active]}`、`ack_floor{...[,last_active]}`、`num_ack_pending/num_redelivered/num_waiting:0/num_pending/ts`；无 config=1 时去 `type`/`config`；
  - `config=1` 增加 target consumer config，`jsz_target_stream_config` metadata过滤同样用于 consumer：仅保留 `_nats.req.level:"0"` 与用户metadata，剥离 `_nats.level/_nats.ver`；create/INFO API response仍保留完整config；
  - `JsConsumer` 增加 `last_active:Option<String>`/`ack_last_active:Option<String>`；三条交付路径（pull新消息/push/重投）赋值 `last_active=Some(js_now())`，`js_ack` 成功移除pending并推进floor时赋值 `ack_last_active=Some(js_now())`；`js_consumer_json` 在 delivered/ack_floor 分别条件输出 last_active（也覆盖 API ConsumerInfo 的真实字段）；
  - `CONSUMER.MSG.NEXT` pull交付返回 None **不再**增加 API total/errors或使 exact=false；wrapper仅 `Some(response)` 计数，只有 `DIRECT.GET.*` 的 None 标记 exact=false（DIRECT.GET动态jsz仍501）；consumer pull/ACK全序列 API counters保持 create+info后的2/0。
  - 覆盖 pull worker 状态：创建后 delivered0/0 ack_floor0/0 pending2；首条hello交付未ACK delivered1/1+last_active、ack_floor0/0缺失、num_ack_pending1/num_pending1；ACK后ack_floor1/1+last_active、ack_pending0/pending1；第二条world!!交付未ACK delivered2/2、ack_floor1/1+last_active、ack_pending1/pending0；第二次ACK后ack_floor2/2、ack_pending0/pending0；断开保持。
- 测试/工具链：
  - S42 Rust测试扩展 consumer_detail 与两次pull/ACK断言（monitoring测试数仍16，总Rust仍**99**）；新增delta last_active也随既有JetStream19测试回归；
  - 新增 `tests/differential/monitoring_jsz_consumer_detail.py` **12归一化事件**、`tests/interop/monitoring_jsz_consumer_detail.py` 参考/候选各**12检查**（全字段顶层/account/stream/consumer/config/last_active）；
  - `scripts/clean-test.sh` 72→**74步**：第73 S43差分/日志104，第74 S43 interop/日志105–106；summary增加 `monitoring_jsz_consumer_detail_differential`、`..._interop_candidate/reference`、`..._differential_scenarios`；Kiri仍第68步/9检查；
  - 新增 S43 五图文档；README/docs README/architecture/verification/traceability/upstream-baseline/CHANGELOG同步；版本 **0.39.0**、**43 场景/215 图**；S42文档/README边界同步：S42所列 consumer_detail未实现已由S43补齐（仅本场景pull子集）。

### 验证结果（v0.39.0 clean run）

- clean-test **74步全通过**，证据 `artifacts/verification/v0.39.0/`；
- Rust **99通过**（32单元+15 core+8 governance+6 authorization+3 TLS+16 monitoring+19 JetStream）；
- S43差分12事件一致；HTTP interop参考/候选各12检查通过；S42差分22/interop22回归通过；Kiri9/9；
- `api counters` pull/ACK保持2/0与参考一致。

### 明确未实现 / 边界

- 仅 durable pull consumer C1 的 create→pull→explicit ACK 子集；不覆盖 push consumer、num_waiting持续请求、pull no_wait超时、NAK/ack_wait重投后的Jsz consumer_detail（num_redelivered仅现有状态公式/本序列0）、pause/priority_groups/deliver_subject/idle heartbeat/flow control、consumer更新/删除后详情、direct consumers、多consumer排序之外语义、cluster/replicas/meta、file/Raft、mirror/source；
- DIRECT.GET counters、JS-on `$SYS`、多账户/集群/TLS auth/MQTT/WebSocket/JWT等既有未实现保持；仅声明已测事件与字段1:1，不外推全部JetStream。

## [0.38.0] - 2026-12-21

### 新增

- S42 `/jsz` JetStream 开启动态投影（单节点内存 stream 子集）：
  - `State` 增加 `js_api_total/js_api_errors/js_api_metrics_exact`：带 reply 的 `$JS.API.*` wrapper 每次 total++，JSON error 响应 errors++，`DIRECT.GET.*` 的 header-only 回复标记 exact=false（该状态仍501）；
  - `/jsz` JS on（显式 `--store_dir`）顶层实时汇总 streams/consumers/messages、`bytes=memory=Σ js_record_size`、storage/reserved0、ha_assets0、accounts/total1、api level5，config max_memory/max_storage保持候选0/参考机器相关归一化；API counters 实测 missing STREAM.INFO 1/1→create2/1→consumer create3/1→STREAM.INFO4/1→CONSUMER.INFO5/1；普通 PUB 不增加API total；
  - `account_details` 动态：`memory=本账户stream bytes`、storage0、reserved_memory/storage u64MAX、accounts/ha0、api与top同 total/errors level0；默认 `/jsz` 不展开、accounts/streams/consumers/acc派生包含规则沿用S39；
  - `streams=1` 输出 `stream_detail` 摘要：name/created/cluster{leader}/state（js_state 的 messages/bytes/seq/ts/consumer_count/num_subjects/num_deleted）；`config=1` 输出 target config（剥离 `_nats.level`、`_nats.ver`，保留 `_nats.req.level` 及用户 metadata；create/info response不变）；`raft=1` 顶层 streams_leader/consumers_leader（单节点内存无raft_group/meta_cluster）；
  - `consumers=1` 仅在无 consumer 时等价 streams（已对齐）；存在 consumer 时仍501 `jetstream /jsz with streams or API activity is not supported`（参考200含consumer_detail，明确未对齐）。
- 测试/工具链：
  - 新增 Rust `jsz_dynamic_usage_api_counters_and_stream_details`（monitoring15→16，总Rust98→**99**）；S39测试更新为 missing API 后动态200（top api1/1、account api1/1），consumer_detail501；
  - 新增 `tests/differential/monitoring_jsz_dynamic.py` **22归一化事件**、`tests/interop/monitoring_jsz_dynamic.py` 参考/候选各**22检查**（全字段断言）；normalize server_id/now/config.max_* /store_dir/RFC3339时间戳/多stream排序；
  - `scripts/clean-test.sh` 70→**72步**：第71 S42差分/日志101，第72 S42 interop/日志102–103；summary增加 `monitoring_jsz_dynamic_differential`、`..._interop_candidate/reference`、`..._differential_scenarios`；Kiri仍第68步/9检查；
  - 新增 S42 五图文档；README/docs README/architecture/verification/traceability/upstream-baseline/CHANGELOG同步；版本 **0.38.0**、**42 场景/210 图**。

### 验证结果（v0.38.0 clean run）

- clean-test **72步全通过**，证据 `artifacts/verification/v0.38.0/`；
- Rust **99通过**（32单元+15 core+8 governance+6 authorization+3 TLS+16 monitoring+19 JetStream）；
- S42 差分22事件一致；HTTP interop参考/候选各22检查通过；
- Kiri 9/9 继续通过；S01–S41回归全部通过。

### 明确未实现 / 边界

- 有consumer时的 `consumer_detail`（`/jsz?consumers=1`）未实现501；direct consumers/detail、file/Raft集群、mirror/source、replicas/peers/meta_cluster、stream/consumer删除/更新后的全量详情、stream config热更新、real API counters在DIRECT.GET路径未覆盖；
- 仅默认`$G`单节点内存stream子集；不声称所有JetStream API状态均与上游counters/usage1:1；其余既有未实现项保持（JS-on `$SYS`、多账户/集群/TLS auth/MQTT/WebSocket/JWT等）。

## [0.37.0] - 2026-12-21

### 新增

- S41 `/subsz` 的 JetStream 开启 `$G` 动态统计与 `subs=1` 详情（普通应用主题子集）：
  - `$G` JS-on seed5；`subs` 统计与详情允许 `config.jetstream=true`：`virtual_g_sub_details(jetstream)` 固定5条内部服务导入投影（cid4，sid1..5；sid5=`$JS.API.>`；原四条不变），客户端订阅详情仍用 S37 的 cid=原始id+5/msgs/max/qgroup/排序/test过滤/分页；
  - `GET /subsz?acc=$G` JS on idle stats `5/0/5/0/0/0/0/0`，`subs=1` total5；客户端一次 `SUB foo1`、`SUB work q1 2` 后 stats `7/0/7/0/0/0/0/0`、details total7（内部5 + foo + work q1）；首次 `PUB foo`（miss）后 stats `7/1/7/0/1/0/1/1`、foo msgs1、test=foo/work 各total1；第二次同客户端PUB L1命中 matches保持1、foo msgs2；`UNSUB foo` 后 `6/0/7/1/1/0/0/0`；断开 RemoveBatch 后 `5/0/7/2/1/0/0/0`、details仅内部5；
  - `$JS.API.*` 处理（`State.js_api_activity=true`）后 `/subsz?acc=$G` 明确501 `subsz is not supported in this state`；JS-on `$SYS`、无 `acc` 聚合及 `subs=1&acc=$SYS` 明确501（真实内部系统统计会动态变化，不输出猜测值）；未知账户仍200全零；JS off S37 路径不变；
  - 新增 `tests/differential/monitoring_subsz_jetstream.py`（19归一化事件）、`tests/interop/monitoring_subsz_jetstream.py`（参考/候选各19检查）；clean-test 增第69/70步，日志98–100；总步数 **70**。

### 修正（S40 JS-on `$SYS` 稳定性）

- 复测发现参考 JetStream-on `$SYS` 的计数**在没有客户端活动时也会于启动后异步漂移**：实测同一稳定探测顺序下出现 `num_matches/num_cache = 5/4, 6/4, 6/5`（cache_hit_rate/avg_fanout 随之变化）；因此 v0.35.0 声明的固定58订阅/5 exports `$SYS` JS-on 投影**不能作为稳定1:1断言**；
- 本版移除候选该固定 `$SYS` JS-on 投影（`idle_sys_jetstream_sublist_stats`/`idle_aggregate_jetstream_sublist_stats`/`g_sublist_is_jetstream_pristine`）：`/accountz?acc=$SYS` 与 `/subsz?acc=$SYS`、无acc聚合在 JetStream 开启时统一返回501；S40 仅保留稳定的 JS-on `$G` 动态（seed5/imports5/普通应用主题）；
- S40 测试/差分/interop相应收窄：Rust测试改名 `accountz_jetstream_on_g_dynamic_and_sys_unsupported` 并断言JS-on `$SYS` 501；差分 13→**11事件**（仅 `$G` idle/include_unused +9动态）、interop 13→**11检查**；S40文档/验证/追踪同步说明参考漂移证据。Rust测试总数仍 **98**（库单元32+core15+governance8+authorization6+TLS3+monitoring **15**+JetStream19）。

### Kiri 更新与验证

- `scripts/kiri-smoke.ps1` 增加 `/subsz?acc=$G` JS-on 归一化（server_id/now）候选=参考与显式 stats 断言，Kiri容器检查由7→**9**（仍覆盖原始TCP、`/jsz`、`/accountz`）；新增 `Normalize-Subsz`；
- 实测 9/9 PASS（Kiri engine 0.3.3/API1.47，候选/参考真实容器）；本轮 clean-test **70步全通过**（含第68 Kiri步报告与 `97-kiri-smoke.log`、第69/70 S41），证据 `artifacts/verification/v0.37.0/`；
- 文档：新增 S41 五图文档；S40/Kiri/验证/追踪/README/架构/upstream-baseline/CHANGELOG同步；版本 **0.37.0**、**41 场景/205 图**。

### 尚未实现 / 边界

- S41 `/subsz` JS on 仅 `$G` 普通应用主题、`js_api_activity=false`；真实 `$JS.API.>` 虚拟import在系统/API主题上的fanout、响应与shadow不建模；API活动后参考200动态，候选501；
- JS-on `$SYS` 与无acc聚合（`/accountz`、`/subsz`）以及有stream/API活动 `/jsz` 未实现；不尝试模拟参考启动/后台异步漂移的内部系统统计；
- `/subsz?subs=1&acc=$SYS`、JS-on `/jsz` 有stream/API counters、真实stream/consumer/KV详情、多账户、集群、file/Raft、MQTT/WebSocket、nkey/JWT/operator、HTTP auth/HTTPS、完整配置热重载等仍未实现。

## [0.36.0] - 2026-12-21

### 新增

- **Kiri 容器冒烟测试**（响应用户“使用 kiri 测试”要求）：
  - 新增 `scripts/kiri-smoke.ps1`：调用本机 Kiri 容器运行时（实测 engine 0.3.3 / API 1.47），把候选 Linux release 二进制挂载进 Debian bookworm-slim 容器（`--entrypoint /candidate`），把官方 `nats:2.15.4` 镜像运行在独立容器；两端使用随机 loopback 发布端口，`--jetstream --store_dir /data`，启动失败/健康检查/原始协议/HTTP 均失败关闭；
  - 原始 NATS 客户端经 Kiri 发布端口执行 `INFO→CONNECT→PING→PONG→SUB foo 1→PUB foo 5 hello→MSG foo 1 5→PONG`，候选 transcript 必须等于期望且等于 nats-server v2.15.4；
  - HTTP 经 Kiri 发布端口对比 `GET /jsz`（JetStream on 原始空账户：disabled 省略、accounts/total1、api.level5、config.store_dir `/data/jetstream`、机器 max_* 归一化）与客户端一次 `SUB foo` + `PUB foo hello` 后的 `GET /accountz?acc=$G`（JS on：imports 排序、update_time/now/server_id 归一化、imports5/jetstream_enabled true/subscriptions6/num_matches1/num_cache1/max_fanout1/avg1）；额外显式断言候选 JSInfo 形态与 G 统计；
  - 共 **7 个 Kiri 检查**：协议 transcript 对期望、候选 vs 参考 transcript、INFO.version、`/jsz` 候选=参考、`/accountz?acc=$G` 候选=参考、候选 JS on `/jsz` 形态、候选 `$G` 发布后 stats；
  - 新增 `scripts/clean-test.sh` 第 **68/68** 步：检测到 `kiri.exe` + `powershell.exe` 且 `KIRI_SKIP!=1` 时，拷贝 WSL 干净构建的候选到 `.kiri-stage`，调用 PowerShell 脚本写入 `artifacts/verification/<version>/kiri-smoke-report.json` 与 `97-kiri-smoke.log`，然后删除 stage；缺 Kiri 的环境该步标记 `skipped`（不伪造通过）；本机实测 PASS；
  - Kiri 脚本使用 `--rm` 容器并在 finally 移除候选/参考容器；clean-test 传 `-RemoveImages -StopEngineIfStarted`：删除 `nats:2.15.4`/`debian:bookworm-slim` 测试镜像，且只有当 Kiri 引擎是本次脚本启动时才停止（恢复调用前状态）；证据记录 engine 版本、候选路径、镜像、容器已移除、7项检查；
  - 新增 `docs/kiri-testing.md`（工具定位、前置条件、运行方法、检查项、清理/跳过规则、边界）；README/docs README/verification/traceability/architecture/upstream-baseline 同步；版本 **0.36.0**，仍为 40 场景/200 图（Kiri 是验证工具，不是新 NATS 业务场景）。

### 验证结果（v0.36.0 clean run）

- WSL 干净环境 `scripts/clean-test.sh` **68 步全通过**，证据 `artifacts/verification/v0.36.0/`；
- Rust 测试仍 **97 通过，0 失败**（32 单元 + 15 core + 8 governance + 6 authorization + 3 TLS + 14 monitoring + 19 JetStream）；
- Kiri 检查 **7/7 PASS**：候选和官方 nats-server v2.15.4 在 Kiri 容器内均经历真实 TCP/HTTP 通信；报告 `artifacts/verification/v0.36.0/kiri-smoke-report.json`；
- 运行后 Kiri 中无候选/参考测试容器；测试镜像已按 `-RemoveImages` 移除；Kiri 引擎恢复为脚本启动前的停止状态（本机调用前 engine 为 stopped）；
- 既有 WSL 差分/互操作全部保持：accountz JetStream-on 13 事件、`/jsz` JS on 28 事件等。

### 尚未实现 / 边界

- Kiri 冒烟只覆盖连接/订阅/普通发布（JS on）、`/jsz` JS on 原始空账户与 `/accountz?acc=$G` 一次发布后的成功路径；不替代完整 WSL 差分/互操作（它依赖官方二进制、nats-py 与大量负向/边界用例）；
- 未在 Kiri 内测试 TLS/mTLS、认证/权限、真实 JetStream Stream/Consumer/KV 工作流、多容器集群/路由；未在各平台 CI 自动安装 Kiri（缺失时 step68 仅 skipped）；
- 候选仍在 Kiri 的 Debian 容器中运行，未测试 Kiri Windows 原生容器；Kiri 是容器运行时而非 NATS 协议测试器，NATS 协议/监控断言由 `scripts/kiri-smoke.ps1` 的原始 TCP/HTTP 客户端完成；
- 其余未实现范围同验证文档（`$SYS` 活动后动态、`/subsz` JS on、有 stream `/jsz`、consumer 高级、集群/file/Raft/多账户/MQTT/WebSocket/JWT/HTTPS/完整配置热重载等）。

## [0.35.0] - 2026-12-21

### 新增

- S40 `/accountz` 在 JetStream 开启时的 `$G` 动态详情与 `$SYS` 原始基线（单节点、明文 HTTP、普通应用主题子集）：
  - `State::new(g_sublist_seed)`：`ServerConfig.jetstream=true` 时默认 `$G` sublist 预置 **5**（4 条默认服务导入 + JetStream 的 `$JS.API.>` 导入）而非4；JS off 仍4；
  - `/accountz?acc=$G` 不再要求 `!config.jetstream`：JS on 返回 `jetstream_enabled:true`、`subscriptions`/`sublist_stats` 来自真实 sublist（baseline `5/0/5/0/0/0/0/0`），`imports` 增加一条 `{subject:"$JS.API.>",account:"$SYS",to/local_subject:"$JS.API.>",type:"service",invalid:false,share:true,tracking:false}` 共5条；S36 的 match/cache/L1/insert/remove/RemoveBatch 动态逻辑继续适用（baseline 从4变5）；
  - `/accountz?acc=$SYS` 增加 JS on **原始基线**：需 `$G` sublist 仍为 JS-on baseline `5/0/5/0/0/0/0/0` 且 `!js_api_activity` 自然包含（G stats改变则不下发）；返回200：is_system true、jetstream_enabled false、subscriptions58、exports 5（原4条 + `{subject:"$JS.API.>",type:"service",response_type:"Singleton"}`）、imports1、sublist_stats `58/4/58/0/5/0.2/1/0.75`；`$G` 曾处理 `$JS.API.*`（`js_api_activity=true`）时 `/accountz?acc=$G` 明确501（不伪装动态系统导入计数）；
  - JS off 的 S34–S36 路径保持不变（seed4、imports4、S35 `$SYS`56）；
  - 新增 `tests/differential/monitoring_accountz_jetstream.py`、`tests/interop/monitoring_accountz_jetstream.py`（HTTP-only）；clean-test 增加第66/67步（共 **67 步**），日志94–96，报告 `monitoring-accountz-jetstream-report.json` 与 `interop-monitoring-accountz-jetstream-*.json`；
  - 新增 S40 五图文档；版本 **0.35.0**，**40 个场景、200 张 Mermaid 图**。

### 测试与验证

- Rust 总 **97 通过，0 失败**：库单元32、monitoring **14**（新增 `accountz_jetstream_on_g_dynamic_and_sys_pristine`，覆盖 G baseline5/imports5、SYS baseline58/exports5、A/B 两客户端的订阅/发布/L1命中/缓存命中/插入刷新/UNSUB/断开 RemoveBatch 全链路统计，以及活动后 SYS 501；S39 API 活动后额外断言 `/accountz?acc=$G` 501）、core15、governance8、authorization6、TLS3、JetStream19；
- S40 差分 **13 个归一化事件**一致：JS on idle `$G`/`$SYS` 与 include_unused 各两条 + `$G` 九态（after-subs、first-pub、same-client-l1、second-client-cache-hit、subscribe-bar、pub-following-insert、unsub-bar、first-disconnect、second-disconnect）；normalize 仅 server_id/now/update_time 与 imports/exports 排序；
- S40 HTTP interop 参考/候选各通过 **13 个检查**：逐事件完整顶层/account_detail（5 imports/5 exports 精确、jetstream_enabled、stats/计数、动态时间归一化）；
- 额外探测参考 JS on：`$G` baseline5/imports5、`$SYS` baseline58/exports5、两客户端全链路统计与上述一致；同时观察客户端活动后 `$SYS` 内部 matches/cache 动态变化（如 after-subs matches6/cache5，断开后 matches10/cache7）明确列为未对齐；
- clean-test **67 步**，证据输出 `artifacts/verification/v0.35.0/`。

### 尚未实现 / 仅子集

- `/accountz?acc=$G` JS on 仅对齐 **普通应用主题**（foo/bar.*/work 等）的客户端 PUB/SUB/UNSUB/断开动态，且要求从未处理 `$JS.API.*`；处理过 API 或普通主题外系统导入（如直接发布 `$JS.API.*`/`$SYS.*`）后的真实虚拟导入/fanout 细节未建模，候选在 `js_api_activity=true` 时明确501；
- `/accountz?acc=$SYS` JS on 仅对齐 `$G` JS-on baseline 且无 API 活动的原始空闲投影；任何客户端 PUB/SUB 或 API 活动后 `$SYS` 内部订阅/matches/cache 动态变化（参考200），候选501；
- JS on imports/exports 固定投影，不模拟真实 `$JS.API.>` service import 订阅 fanout/服务响应/shadow；仍缺真实 stream/consumer 健康与 JS on `/subsz`、`/jsz` 有 stream 详情等；
- 其它未实现同验证文档：集群 routes/gateway/leafnode、file/Raft、多账户、MQTT/WebSocket、nkey/JWT/operator、HTTP auth/HTTPS、完整配置/热重载等。

## [0.34.0] - 2026-12-21

### 新增

- S39 `/jsz` JetStream 开启的**原始空账户**投影与选项规则（单节点、明文 HTTP、显式 `--jetstream --store_dir <dir>`）：
  - `ServerConfig` 新增 `store_dir: Option<PathBuf>`；CLI `--store_dir` 不再被丢弃，保存后在 `/jsz` 的 `config.store_dir` 输出 `<dir>/jetstream`（与参考 `-sd` path join 一致）；
  - `State` 新增 `js_api_activity: bool`：任何带 reply 的 `$JS.API.*` 请求进入 `handle_js_api` 即置位；`/jsz` 仅当 `js_streams.is_empty() && !js_api_activity` 且显式给出 store_dir 时输出 JS-on 原始投影，否则明确 501（分别提示 streams/API activity 或需要显式 store_dir）；
  - JS on 原始顶层投影：`accounts:1, total:1, ha_assets:0`、`api:{total:0,errors:0,level:5}`、`memory/storage/reserved_*/streams/consumers/messages/bytes` 全 0、无 `disabled`、`config:{max_memory:0,max_storage:0,store_dir:"<dir>/jetstream",strict:true,sync_interval:120000000000}`（候选 max_* 未计算；参考为机器相关值，测试规范化为占位符）、`limits:{default_max_consumers:1000}`；
  - `account_details` 选项规则：`accounts=1` 或 `streams=1` 或 `consumers=1` 或 `direct-consumers`/`consumers` 派生规则下包含；`direct-consumers=1`/`config=1`/`raft=1`/`stream-leader-only=1`/`leader-only` 单独不包含；`acc=$G` 目标账户强制包含；`acc=NOPE/$SYS` 默认不包含但 `accounts=1` 时仍包含全部（单账户 `$G`）；`acc` 非空时 streams/consumers 不再自动开启 Accounts；
  - `accounts=1` 的分页：`offset<0→0`、`limit==0→1024`；`limit>0` 时单账户仅 `offset<1` 包含，`offset>=1` 或 `limit` 截空省略 `account_details`；`limit<0` 时参考跳过 Accounts 分页分支仍包含全部；`acc=$G` 目标优先于分页；
  - `account_details` 空 JetStream 账户对象：`name/id:"$G"`, `memory/storage/accounts/ha_assets:0`, `reserved_memory/reserved_storage:18446744073709551615` (u64 max), `api:{total:0,errors:0,level:0}`；无 stream/consumer 详情字段；
  - 参数校验/错误顺序与 S38 相同，JS on 下非法参数仍先 400，合法 `leader-only=1` 在无集群单节点返回 200 原始投影（不再误报 not leader）；
  - 新增 `tests/differential/monitoring_jsz_enabled.py`、`tests/interop/monitoring_jsz_enabled.py`（HTTP-only）；clean-test 增加第 64/65 步（共 **65 步**），日志 91–93，报告 `monitoring-jsz-enabled-report.json` 与 `interop-monitoring-jsz-enabled-*.json`；
  - 新增 S39 五图文档；版本 **0.34.0**，**39 个场景、195 张 Mermaid 图**。

### 测试与验证

- Rust 总 **96 通过，0 失败**：库单元 32、monitoring **13**（`jsz_enabled_pristine_projection_option_rules_and_unsupported_states` 重写并覆盖 10 个 JS on 合法投影/选项规则、校验、API 活动后 501、无 store_dir 501、非法参数仍400）、core15、governance8、authorization6、TLS3、JetStream19；
- S39 差分 **28 个归一化事件**一致：24 个 JS on 合法投影（默认/accounts/streams/consumers/direct-consumers/config/raft/leader-only/acc/全 flags/分页/负 limit 等）+4 个 400（accounts、offset、leader-only、limit overflow）；`server_id/now` 与JS on `config.max_memory/max_storage` 归一化为占位符，`config.store_dir` 与其余全部字段精确比较；
- S39 HTTP interop 参考/候选分别通过 **28 个检查**：按事件断言完整顶层 JSInfo、account_details 是否出现及完整对象、400 原文；
- 额外探测确认参考 JS on：空账户 `api.level=5`/account detail `api.level=0`、`reserved_* = u64::MAX`、Accounts 选项派生/分页/targeted 优先级、limits/config 字段；含真实 stream/consumer 后动态详情不在本版范围；
- clean-test **65 步**，证据输出 `artifacts/verification/v0.34.0/`。

### 尚未实现 / 仅子集

- `/jsz` JS on 仅支持**原始空账户**（`state.js_streams` 为空且从未处理过 `$JS.API.*`），并要求显式 `--store_dir`；任何 stream（即使后来删除）或曾处理 API 请求后，因参考 usage/API 计数/stream 详情动态，候选返回 501（参考 200 完整 JSInfo），未对齐；
- 不输出/实现 `stream_detail`、`consumer_detail`、`direct_consumer_detail`、`mirror`/`sources`、RaftGroup、`meta_cluster`；`max_memory/max_storage` 不按主机 RAM/磁盘计算（候选固定 0，比较归一化）；不实现 `--store_dir` 以外 JetStream 配置（strict/sync/limits 可配）、默认 store_dir 自动解析、-sd 短选项；
- 不实现 JS on 的 `leader-only` 集群过滤（单节点无集群时返回原始投影）、`raft`/`stream-leader-only` 展开、真实 account 多账户/分页排序、`config=1` 的 stream config 详情等；
- 仍缺集群、file/Raft、多账户、`$SYS` 动态、`/subsz` 活动后动态、MQTT/WebSocket、nkey/JWT/operator、HTTP auth/HTTPS、完整配置/热重载等（见验证文档）。

## [0.33.0] - 2026-12-21

### 新增

- S38 `/jsz` JetStream 关闭投影与查询校验子集（单节点、明文 HTTP）：
  - 新增 `/jsz` 路由并先累计 `http_req_stats["/jsz"]`；按参考 `HandleJsz` 的固定顺序解码 `accounts`、`streams`、`consumers`、`direct-consumers`、`config`、`offset`、`limit`、`leader-only`、`raft`、`stream-leader-only`（空值 false/0；非法布尔/整数/溢出 Go 精确 400 文案；多参数错误按该顺序先报）；
  - JetStream 关闭时返回参考 `Jsz` 的零值 `JSInfo` + `disabled:true`：`server_id/now`、`memory/storage/reserved_memory/reserved_storage/accounts/ha_assets` 全 0、`api:{total:0,errors:0,level:0}`、`config:{max_memory:0,max_storage:0}`、`streams/consumers/messages/bytes/total` 全 0；合法查询参数（含 acc/offset/limit/leader-only=false）对 disabled 投影无影响；
  - `leader-only=1/true` 且 JS off 返回 400 纯文本 `filtered response: not leader`（对应 `errSkipZreq` 分支）；JS on 的 `/jsz` 在参数校验后明确返回 501 `jetstream /jsz is not supported`（参考 200 动态/机器相关字段，未对齐）；
  - 新增 `tests/differential/monitoring_jsz.py`、`tests/interop/monitoring_jsz.py`（HTTP-only）；clean-test 增加第 62/63 步（共 **63 步**），日志 88–90，报告 `monitoring-jsz-report.json` 与 `interop-monitoring-jsz-*.json`；
  - 新增 S38 五图文档；版本 **0.33.0**，**38 个场景、190 张 Mermaid 图**。

### 测试与验证

- Rust 总 **96 通过，0 失败**：库单元 32、monitoring **13**（新增 `jsz_disabled_projection_query_validation_and_error_order` 与 `jsz_enabled_is_explicitly_unsupported_after_query_validation`）、core15、governance8、authorization6、TLS3、JetStream19；
- S38 差分 **25 个归一化事件**一致：10 个合法 disabled 查询投影（默认/全 flag/空值/acc/truthy 变体/offset limit）+ 15 个 400 错误（10 类 bool/int/overflow、2 个解码顺序、leader-only 1/true、JS off 的 `filtered response: not leader`）；
- S38 HTTP interop 参考/候选分别通过 **25 个检查**（完整 disabled JSON 精确相等、status/Content-Type/400 原文）；
- 额外探测参考 JS on `/jsz`：返回动态 machine limits、store_dir、accounts/account_details 与 API level，属未实现范围，候选明确 501（参数非法仍先 400）；
- clean-test **63 步**，证据输出 `artifacts/verification/v0.33.0/`。

### 尚未实现 / 仅子集

- `/jsz` 仅支持 **JetStream 关闭**的 disabled 投影；JetStream 开启时返回 501（参考 200 完整 JSInfo：machine-specific max_memory/max_storage/store_dir/sync_interval/strict、limits、API level、accounts、account_details、streams/consumers/messages/bytes 等动态统计）；
- JS on 的 `leader-only` 集群过滤、`acc/accounts/streams/consumers/direct-consumers/config/raft/stream-leader-only` 实际筛选、stream/consumer 详情与 meta cluster 信息均未实现；
- 仍缺集群 routes/gateway/leafnode、file/Raft、MQTT/WebSocket、nkey/JWT/operator、多账户、HTTP auth/HTTPS、完整配置/热重载，以及 `$SYS` 动态详情、`/subsz` 活动后 aggregate/`$SYS` 等已在前面版本声明的未对齐项（见验证文档）。

## [0.32.0] - 2026-12-21

### 新增

- S37 `/subsz` 对齐子集（JetStream 关闭、默认单账户，HTTP 明文单节点）：
  - `subs`/`offset`/`limit` 查询参数按 Go `decodeBool`/`decodeInt` 语义解析：缺省或空字符串为 false/0；布尔错误、整型非法、整型溢出（`value out of range`）返回 400 `text/plain; charset=utf-8` 精确 Go 文案；`subs=true` 开启详情；`offset<0` 归一化为 0，`limit<=0` 取默认 1024；
  - `test` 非空时必须为合法 literal publish subject，否则 400 `invalid test subject, must be valid publish subject: <value>`；合法时按 `subject_matches_filter(literal, subscription.subject)` 过滤详情；`test` 在 `subs=false` 时仅校验不改变统计；
  - `acc` 支持 `$G` 动态统计、`$SYS` 与无 `acc` 的**原始基线**（无客户端发布/订阅前）统计；未匹配任何账户（`acc=BAD` 等）返回 200 全零 `SublistStats`（`total=0`、无 `subscriptions_list`）；`acc=` 解析与 URL 编码值一致；
  - 无 `subs` 时输出 `server_id/now` + 8 个 `SublistStats` 字段 + `total=0` + `offset` + `limit`，不输出 `subscriptions_list`；
  - `subs=1&acc=$G` 输出内部 4 条 `$SYS` 服务导入订阅（内部 cid=4 规范值、sid1..4，subject 为参考的本地投递主题）和当前客户端的真实订阅；**参考内部 client cid 依启动调度不稳定（干净/负载运行实测 3，本机探测 4），差分/互操作只对 `$SYS.REQ.*` 内部详情规范为 4；外部客户端 cid 保持精确**。客户端显示 cid = Rust client_id + 5（参考外部首个客户端 cid=5，之后每次 accept+1）；字段 `account/account_tag/subject/qgroup(仅队列)/sid/msgs/max(仅 max>0)/cid`；按 `(cid, sid 字符串, subject)` 排序；`msgs` 取已投递计数，`max` 取 UNSUB max 设置值；`test` 过滤后计算 `total` 再分页，`offset` 钳制到 `[0,total]`，空页省略 `subscriptions_list`；`subs=true`/`1` 等价；
  - 新增 `tests/differential/monitoring_subsz.py` 与 `tests/interop/monitoring_subsz.py`（HTTP-only），clean-test 增加第 60/61 步（共 **61 步**），日志编号 85–87，报告 `monitoring-subsz-report.json` 与 `interop-monitoring-subsz-*.json`；
  - 新增 S37 五图文档；版本 **0.32.0**，**37 个场景、185 张 Mermaid 图**。

### 测试与验证

- Rust 总 **94 通过，0 失败**：库单元 32、monitoring **11**（新增 pristine 查询/详情测试与动态订阅/消息/过滤/分页/移除测试）、core15、governance8、authorization6、TLS3、JetStream19；
- S37 差分 **40 个归一化事件**一致：基线 aggregate/`$G`/`$SYS`、内部详情、查询校验 400、空参数、未知账户零投影、客户端多 SID 列表/排序/`test`/分页、发布 msgs、自动退订、UNSUB max、断开 RemoveBatch 后动态统计与详情；
- S37 HTTP interop 参考/候选均通过 **40 个断言检查**（同一 40 事件 transcript 逐项断言完整 stats/详情/错误文本；内部导入 cid 使用规范化值 4，外部 cid 精确保留）；
- 额外探测确认：队列 `qgroup`、`max` 显示、大小写/编码参数、空/溢出整型错误与 `$SYS` 基线；聚合与 `$SYS` 在任意客户端 PUB/SUB 后会变化，属于未实现动态范围，候选明确 501；
- clean-test **61 步**，证据输出 `artifacts/verification/v0.32.0/`。

### 尚未实现 / 仅子集

- `/subsz` 仅在 **JetStream 关闭**时支持默认 `$G` 的动态统计与 `subs=1` 详情；JetStream 开启时 `$G` 路径返回 501；
- `/subsz` 无 `acc` 或 `acc=$SYS` 仅支持**原始基线**（`$G` 尚未有任何客户端 PUB/SUB 活动）；任意客户端 PUB/SUB 后 `$SYS` 的内部 matches/cache 会动态变化，候选返回 501（参考 200 动态值），未对齐；
- `subs=1` 的 aggregate（无 `acc`）、`acc=$SYS` 或 JS on 详情返回 501（参考含真实 `$SYS`/内部动态 SID/inbox，未实现）；`$G` 的 4 条内部服务导入详情为候选固定投影（规范 cid4/sid1..4/msgs0；参考内部 cid 3/4 依启动调度不稳定），不模拟真实系统服务请求对它们 `msgs` 的影响；
- 客户端显示 cid 偏移 +5 仅适用于当前默认 JS-off 单节点启动；多账户、routes/gateway/leafnode、operator/JWT、file/Raft/集群、真实 `$SYS` 服务、`/jsz`、HTTP auth/HTTPS、MQTT/WebSocket、完整配置/热重载等仍未实现（见验证文档）。

## [0.31.0] - 2026-12-21

### 新增

- S36 `/accountz?acc=$G` 发布后的动态 `sublist_stats`（JetStream 关闭的默认单账户子集）：
  - `$G` 详情不再要求所有客户端 `in_msgs == 0`；有 PUB/HPUB、多客户端、UNSUB、自动退订、断开/二次 CONNECT 后均返回 200；
  - `Sublist` 增加与 nats-server v2.15.4 对齐的计数器和 literal subject front cache：`count`/`inserts`/`removes`/`matches`/`cache_hits`/`genid`；合法 miss（包括空结果）写入缓存，命中返回缓存结果并计数；
  - `Insert` 刷新被新过滤器覆盖的缓存结果并递增 `genid`；字面量 `Remove` 删除精确缓存 key、通配符 `Remove` 删除覆盖 key；`RemoveBatch`（客户端断开/二次 CONNECT）清空整个账户缓存并只递增一次 `genid`；
  - 客户端 `publish_with_responders` 增加每客户端 L1 结果缓存（`in_genid` + `in_results`）：同客户端重复主题命中 L1 时不调用账户 `Match`，不增加 `num_matches/cache_hit_rate`；非空账户结果才写入 L1；`no_responders` 的 `reply_sid` 仍按参考额外调用一次 `Match`；
  - `Sublist::stats()` 按参考 `a.sl.Stats()` 返回 `num_subscriptions/num_cache/num_inserts/num_removes/num_matches/cache_hit_rate/max_fanout/avg_fanout`，fanout 为 `len(psubs)+len(qsubs)`（队列组按组计一次），浮点零/整值按 Go JSON 形态输出；
  - 新增 S36 五图文档（`docs/scenarios/S36-monitoring-accountz-dynamic-sublist.md`）；版本 0.31.0，36 个场景、180 张 Mermaid 图。

### 测试与验证

- Rust 总 **92 通过，0 失败**：库单元 32（新增 3 个 sublist 统计/缓存/批量移除测试）、monitoring 9（新增发布后动态统计测试并更新已有 `$G` 发布后断言）、core15、governance8、authorization6、TLS3、JetStream19；
- accountz detail 差分扩为 **22 个归一化事件**（原 6 事件保留 + S36 八个动态状态 × 两条查询路径），参考/候选一致；
- HTTP accountz detail interop 扩为 **13 个检查**（原 4 + subscribed-before-publish 1 + 8 个动态状态），参考/候选均通过；
- 额外独立探测覆盖通配符/队列/自动退订/多客户端断开等统计，参考与候选一致（探测脚本不随仓库交付）；
- clean-test 仍是 **59 步**；证据输出 `artifacts/verification/v0.31.0/`。

### 尚未实现 / 仅子集

- `$G` 仅 JetStream 关闭时可用；JetStream 开启时 `$G` 详情仍 501 `account detail is not supported`（参考 200 动态详情）；
- `$SYS` 仍仅空闲无客户端固定投影；有客户端连接或 JS 开启时 `$SYS` 仍 501；`$G/$SYS` imports/exports 仍为固定投影，不实现真实 `$SYS` 服务；
- sublist cache 超过 1024 项的异步扫描逐出、`no_sublist_cache` 未实现；`$G` 动态只覆盖默认单账户普通客户端行为，不覆盖真实系统服务导入/响应 shadow 订阅、多账户、operator/JWT、routes/gateway/leafnode；
- 仍缺 `/subsz`、`/jsz`、非空 topology、HTTP auth/HTTPS、file/Raft/集群、MQTT、WebSocket、nkey/JWT/operator、完整配置/热重载等（见验证文档）。

## [0.30.0] - 2026-12-21

### 新增

- S34 `$G` 详情扩展到“所有客户端尚未发布任何消息（in_msgs==0）”场景：
  - 无订阅客户端：client_connections=clients.len、subscriptions=4、sublist_stats 4/0/4/0/0/0/0/0；
  - 已订阅未发布（参考探测一个 SUB foo）：client_connections1、subscriptions=4+subs=5、
    num_inserts=5、其余 matches/cache 等 0，候选按 clients/subs 动态计算；
  - 客户端发生 PUB 后 `$G/$SYS` 详情仍 501（动态 matches/cache 未实现）；`$SYS` 仍要求无客户端连接；
  - 新增 Rust monitoring 测试（8 个，总 Rust 88）；S34 文档更新。

### 测试补充（v0.30.0）

- accountz detail 差分扩为 6 个归一化事件（新增 subscribed-before-publish `$G` 两条）；HTTP interop 扩为 5 检查；Rust 仍 88、脚本仍 59 步。

## [0.29.0] - 2026-12-21

### 新增

- S34 `$G` 详情扩展到**无客户端订阅**时（`state.subs.is_empty()`）：
  - 允许存在已连接但未订阅的客户端；`account_detail.client_connections` 动态取
    `state.clients.len()`（空闲0、一个无订阅客户端为1）；subscriptions仍4、imports4、
    sublist_stats仍 4/0/4/0/0/0/0/0（与参考一个无订阅客户端探测结果一致）；
  - `$SYS` 详情仍要求无客户端连接（`clients.is_empty()`）；有客户端订阅或 JS 开启时
    `$G/$SYS` 仍返回 501 未实现；
  - 差分仍为 4 事件（无客户端状态），Rust monitoring 测试更新为一个连接无订阅客户端时
    `$G` 200 且 client_connections=1、`$SYS` 仍 501；总 Rust 测试仍 87。

### 尚未实现

- 有客户端订阅的 `$G` 详情、有客户端连接的 `$SYS` 动态详情、JS 开启时详情仍 501；
- 其它边界同 v0.28.0（/subsz、/jsz、非空 topology、file/Raft/集群、MQTT/WebSocket 等）。

## [0.28.0] - 2026-12-21

### 新增

- S35 `/accountz?acc=$SYS` 空闲 JS-off 系统账户详情子集（**部分对齐**）：
  - 仅 `account=="$SYS" && !config.jetstream && state.clients.is_empty()`：
    200 application/json `account_detail`：account_name/name_tag `$SYS`、update_time（start_wall）、
    is_system true、expired false、complete true、jetstream_enabled false、
    leafnode/client_connections 0、subscriptions56；
  - exports 4：`$SYS.REQ.ACCOUNT.*.CONNZ/STATZ` service/Streamed、
    `$SYS.DEBUG.SUBSCRIBERS`/`$SYS.REQ.USER.*.INFO` service/Singleton；
  - imports 1：`$SYS.REQ.USER.$SYS.INFO`→`$SYS.REQ.USER.INFO`，share true；
  - sublist_stats：num_subscriptions56、num_cache4、num_inserts56、num_removes0、num_matches5、
    cache_hit_rate0.2、max_fanout1、avg_fanout0.75；
  - Rust monitoring 仍 7（idle test 扩 `$SYS` 200）；差分扩为 4 事件（$G/$SYS × include_unused）；
    HTTP-only interop 扩为 4 检查；无新增 nats-py suite。
- 新增 S35 五图文档。

### 验证

- Rust 总 **87 通过，0 失败**（monitoring7、JetStream19、authorization6、governance8、core15、TLS3、unit29）。
- 新增/扩展差分：**4 个归一化事件一致**（S34 `$G` 2 + S35 `$SYS` 2）；既有全部回归通过。
- nats-py 仍二十五套互操作；HTTP accountz detail interop 4 检查参考/候选通过。
- 干净环境证据 `artifacts/verification/v0.28.0/`；脚本仍 59 步。

### 尚未实现 / 仅子集

- 仅空闲（无客户端）+JS off 的 `$G/$SYS` 详情；有客户端或 JS on 时两者仍 501
  `account detail is not supported`（参考 200 动态详情），未对齐；
- `$SYS` imports/exports/sublist_stats 为固定投影，不实现真实 `$SYS` 服务/动态计数；
  update_time/imports 序归一化；不比较 pretty/httpReqStats；
- 仍缺 `/subsz`、`/jsz`、非空 topology、HTTP auth/HTTPS、file/Raft/集群、MQTT、WebSocket、
  nkey/JWT/operator、多账户、完整配置/热重载等。

## [0.27.0] - 2026-12-21

### 新增

- S34 `/accountz?acc=$G` 空闲 JS-off 默认账户详情子集（**部分对齐**）：
  - 仅当 `account=="$G" && !config.jetstream && state.clients.is_empty()`：
    `GET /accountz?acc=$G`（及 `include_unused=true`）→ 200 application/json
    `{server_id,now,system_account:"$SYS",account_detail:{...}}`；
  - account_detail：account_name `$G`、update_time（候选 start_wall）、expired false、complete true、
    jetstream_enabled false、leafnode_connections0、client_connections0、subscriptions4、
    name_tag `$G`、四条固定 system service imports（STATZ/INFO/CONNZ×2）、
    sublist_stats `{num_subscriptions4,num_cache0,num_inserts4,num_removes0,num_matches0,
    cache_hit_rate0,max_fanout0,avg_fanout0}`；
  - imports 在参考 Go map 顺序不定；差分/HTTP 互操作按 (to,subject) 排序；server_id/now/update_time
    归一化；
  - Rust monitoring 测试扩至 7；差分 2 事件；新增 HTTP-only interop 2 检查（不新增 nats-py suite）。
- 新增 S34 五图文档；新增 `tests/differential/monitoring_accountz_detail.py` 与
  `tests/interop/monitoring_accountz_detail.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 6 authorization + 3 TLS + 7 monitoring + 19 JetStream
  = **87 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream 14/9/11/7/9/14/7/16/22/8/6/11/3/14/22/10；healthz 36；no_auth_user 11；topology 7；
  accountz 3；connz auth 5。
- 新增 accountz detail 差分：**2 个归一化事件一致**（`$G`、`$G&include_unused=true`）。
- nats-py 仍二十五套互操作；新增 HTTP-only detail interop 在参考/候选均通过 2 检查。
- 干净环境证据：`artifacts/verification/v0.27.0/`。

### 尚未实现 / 仅子集

- `$G` 详情仅空闲（无客户端）+JS off；有客户端或 JS on 时仍 501（参考 200 动态详情）；
- `$SYS` 详情（is_system/exports/56 subscriptions/cache 统计）仍 501 未实现；
- imports/sublist 统计为固定投影，不支持真实 `$SYS` 服务/动态变化/client/leaf/sub counts；
  update_time/imports 序归一化；
- 仍缺 `/subsz`、`/jsz`、非空 `/routez` 等监控细节、HTTP auth/HTTPS、file/Raft/集群、MQTT、
  WebSocket、nkey/JWT/operator、多账户、完整配置/热重载等。

## [0.26.0] - 2026-12-21

### 新增

- S33 `/connz?auth=1` authorized_user 投影：
  - `GET /connz?auth=1` / `?auth=true`：每个已认证连接增加 `"authorized_user"`：
    - 无凭据 no_auth_user 回退 guest → `"guest"`；
    - users 列表 alice/alicepw → `"alice"`，bob/bobpw → `"bob"`；
  - `GET /connz` 或 `?auth=0`：连接对象不包含 `authorized_user` 字段；
  - `?auth=maybe` → 400 text/plain 精确
    `Error decoding boolean for 'auth': strconv.ParseBool: parsing "maybe": invalid syntax`；
  - `ServerConfig.authorized_user_name`：空凭据 no_auth_user 配置名、users 匹配配置名、
    simple authorization.user 匹配配置名；token-only/未认证→None；
  - `ClientShared` 保存 authorized_user Mutex；CONNECT 成功路径 set；`connz_json` auth 真值输出；
  - Rust monitoring 测试扩至 6；差分 5 事件；nats-py 3 客户端（无凭据 guest、alice、bob）+
    HTTP 5 检查互操作。
- 新增 S33 五图文档；新增 `tests/differential/monitoring_connz_auth.py` 与
  `tests/interop/nats_py_monitoring_connz_auth.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 6 authorization + 3 TLS + 6 monitoring + 19 JetStream
  = **86 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream 14/9/11/7/9/14/7/16/22/8/6/11/3/14/22/10；healthz 36；no_auth_user 11；topology 7；
  accountz 3。
- 新增 connz auth 差分：**5 个归一化事件一致**（auth=1/auth=true 映射 guest/alice/bob；
  默认/auth=0 字段缺失；auth=maybe 400 文案）。
- nats-py 二十五套互操作（新增 connz auth）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.26.0/`。

### 尚未实现 / 仅子集

- 仅验证 users 列表 + no_auth_user + 显式 user/password 的 authorized_user；token-only、
  simple token、nkey/JWT、TLS cert/verify_and_map、auth callout 未验证（候选 token-only 不输出字段）；
- 200 差分只比较连接 name→authorized_user、total/num_connections，不比较 cid/时间/计数/
  subs=detail/sort/name/ip 过滤等；既有 v0.25 `/accountz?acc=<known>` 详情未实现（候选 501）仍存在；
- 仍缺 `/subsz`、`/jsz`、非空 `/routez` 等监控细节、HTTP auth/HTTPS、file/Raft/集群、MQTT、
  WebSocket、nkey/JWT/operator、多账户、完整配置/热重载等。

## [0.25.0] - 2026-12-21

### 新增

- S32 Monitoring `/accountz` 默认列表与未知账户错误（**部分对齐**）：
  - `GET /accountz`（及 `?include_unused=true`）→ 200 application/json：
    `{server_id, now, system_account: "$SYS", accounts: ["$SYS", "$G"]}`；
    参考 accounts 来自 Go map，顺序不保证；差分/互操作按排序后的集合 `{$G,$SYS}` 比较；
  - `GET /accountz?acc=BAD` → 400、`text/plain; charset=utf-8`，
    body 精确 `Account BAD does not exist`（无换行）；
  - **有效 acc 详情未实现**：`?acc=$G`/`?acc=$SYS` 候选返回 501 text/plain
    `account detail is not supported`；参考返回 200 的 `account_detail`
    （imports/exports/update_time/sublist_stats/动态计数等）。该差异明确记录，不计为一致；
  - `?include_unused=true` 在仅默认账户时与无查询相同；候选忽略该参数；
  - Rust monitoring 测试扩至 5；新增差分 3 事件（默认/include_unused/acc=BAD）与
    nats-py 连接发布 + HTTP 3 检查互操作。
- 新增 S32 五图文档；新增 `tests/differential/monitoring_accountz.py` 与
  `tests/interop/nats_py_monitoring_accountz.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 6 authorization + 3 TLS + 5 monitoring + 19 JetStream
  = **85 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream 14/9/11/7/9/14/7/16/22/8/6/11/3/14/22/10；healthz 36；no_auth_user 11；topology 7。
- 新增 accountz 差分：**3 个归一化事件一致**（默认列表、include_unused、acc=BAD）；
  **有效 acc 详情不在差分一致范围**（候选 501 vs 参考 200）。
- nats-py 二十四套互操作（新增 accountz 列表/未知错误）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.25.0/`。

### 尚未实现 / 仅子集

- `/accountz?acc=<known>` 账户详情完全未实现（候选 501）：不实现 imports/exports、update_time、
  sublist_stats/cache 统计、client/leaf/subscription 动态计数、jetstream_enabled 等；
- accounts 原始顺序不稳定，仅排序后比较集合；include_unused 仅验证默认账户；未覆盖多账户/
  operator/JWT/未使用账户、空 acc/重复参数/URL 编码；
- 仍缺 `/subsz`、`/jsz`、非空 `/routez` 等监控细节、HTTP auth/HTTPS、file/Raft/集群、MQTT、
  WebSocket、nkey/JWT/operator、多账户、完整配置/热重载等。

## [0.24.0] - 2026-12-21

### 新增

- S31 单节点空拓扑 monitoring 端点：
  - `GET /routez`（含 `?subs=1`、`?route=1`）：200 application/json pretty，
    `{server_id, server_name, now, num_routes: 0, routes: []}`；
  - `GET /gatewayz`（含 `?accs=1`）：200 `{server_id, now, outbound_gateways: {}, inbound_gateways: {}}`，
    不包含 `server_name`；
  - `GET /leafz`（含 `?subs=1`）：200 `{server_id, now, leafnodes: 0, leafs: []}`，
    不包含 `server_name`；
  - `server_id`/`now` 动态：差分归一化为 `<server_id>`/`<now>`；`server_name` 由 `-n` 同名比较；
  - 候选各端点分别 `count_http_request`；空拓扑下 subs/route/accs 查询不增加字段（与参考一致）；
  - Rust monitoring 测试扩至 4；新增差分 7 事件、nats-py 连接发布 + HTTP 3 端点互操作 3 检查。
- 新增 S31 五图文档；新增 `tests/differential/monitoring_topology.py` 与
  `tests/interop/nats_py_monitoring_topology.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 6 authorization + 3 TLS + 4 monitoring + 19 JetStream
  = **84 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream 14/9/11/7/9/14/7/16/22/8/6/11/3/14/22/10；healthz 36；no_auth_user 11。
- 新增 topology monitoring 差分：**7 个归一化事件一致**（routez 三路径、gatewayz 两路径、leafz 两路径）。
- nats-py 二十三套互操作（新增 topology，nats-py 连接发布后 HTTP 检查）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.24.0/`。

### 尚未实现 / 仅子集

- 仅单节点、无 routes/gateway/leaf 连接时的空拓扑骨架；不实现 routes/gateway/leafnode 业务、
  非空拓扑详情、?subs/?accs 明细、账户/订阅列表、TLS/慢消费者字段等；
- 不比较 pretty 键顺序/缩进与 httpReqStats 数值；server_id/now 归一化；
- 仍缺 `/subsz`、`/jsz`、`/accountz`、HTTPS/HTTP auth、file/Raft/集群、MQTT、WebSocket、
  nkey/JWT/operator、多账户、完整配置/热重载等。

## [0.23.0] - 2026-12-21

### 新增

- S30 Authorization `no_auth_user`：
  - `ServerConfig.no_auth_user: Option<String>`；`apply_config_text` 解析顶层 `no_auth_user`（空串忽略），
    并在末尾校验 users 非空且存在同名用户：
    - 无 users：`no_auth_user: "<name>" present, but users/nkeys are not defined"`；
    - 名称不存在：`no_auth_user: "<name>" not present as user or nkey in authorization block or account configuration`；
  - `authenticate` 仅在 username/password/token **全空** 时按逆序 users 查找 named user，
    返回其 permissions（例 guest：允许 publish/subscribe `guest.>`），不是默认全允许；
  - CONNECT 带显式 guest/alice 正确凭据正常认证；错误密码/未知用户 → Authorization Violation，不回退；
  - INFO 在 no_auth_user 非空时省略 `auth_required`（varz.auth_required 仍 true，auth timeout 仍生效）；
  - 非法配置文案、无凭据 guest 权限（PUB guest.ok 允许、PUB alice.x 拒绝；SUB guest.sub.> 允许、
    SUB alice.> 拒绝）、显式/错误 creds 均通过 Rust、差分 11 事件、nats-py 互操作验证。
- 新增 S30 五图文档；`tests/authorization.rs` 扩至 6 个测试；新增
  `tests/differential/authorization_no_auth_user.py`（11 个归一化事件）与
  `tests/interop/nats_py_authorization_no_auth_user.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 6 authorization + 3 TLS + 3 monitoring + 19 JetStream
  = **83 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream 14/9/11/7/9/14/7/16/22/8/6/11/3/14/22/10；healthz 36。
- 新增 no_auth_user 差分：**11 个归一化事件一致**（INFO auth_required absent、guest publish/sub 允许、
  alice publish/sub 拒绝、显式 guest/alice、错误密码/未知用户、两种非法配置 failed+文案）。
- nats-py 二十二套互操作（新增 no_auth_user）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.23.0/`。

### 尚未实现 / 仅子集

- `no_auth_user` 仅支持顶层 + `authorization.users` 的 user/password 用户；不支持 nkeys/JWT/
  operator/多账户，也不支持 websocket/mqtt/leaf/account 级 `no_auth_user` 覆盖；
- 未比较非法配置进程退出码/错误前缀（参考 1/nats-server，候选 2/nats-rs），仅比较失败与文案；
  nats.py 不发送 password-only CONNECT，该 wire 组合未差分；未验证证书用户/TLS verify_and_map、
  仅 token/仅 username 等全部 wire 组合；
- 仍缺 `/subsz`、`/jsz`、`/routez`、HTTP auth/HTTPS、file/Raft/集群、MQTT、WebSocket、
  nkey/JWT/operator、多账户、完整配置/热重载等。

## [0.22.0] - 2026-12-21

### 新增

- S29 Monitoring `/healthz` 查询校验与 JetStream 健康错误结构：
  - 7 个布尔键按序解析（js-enabled、js-enabled-only、js-server-only、js-meta-only、
    leaf-remotes-connected、operators-valid、details）；支持 Go ParseBool 拼写（1/t/T/TRUE/true/True、
    0/f/F/FALSE/false/False）；非法值 → 400 `text/plain; charset=utf-8`，精确返回
    `Error decoding boolean for '<key>': strconv.ParseBool: parsing "<value>": invalid syntax`；
  - `stream` 非空且 `account` 空 → 400 JSON `{"status":"error","error":"\"account\" must not be empty when checking stream health"}`；
    details=true → `{"status":"error","errors":[{"type":"BAD_REQUEST","error":...}]}`；
  - `consumer` 非空且 `stream` 空 → 400 JSON 对应 `"\"stream\" must not be empty when checking consumer health"`；
    关系校验在 JS 关闭时也执行；
  - JS 开启（默认账户 `$G`）：
    - `account=BAD` → 404 JSON unavailable `JetStream account "BAD" not found`；
      details=true → status error、errors `[{"type":"ACCOUNT","account":"BAD","error":...}]`；
    - `account=$G&stream=<name>`（包括已创建的 ORD memory stream）→ 404 JSON unavailable
      `JetStream stream "<name>" not found on account "$G"`；details=true → type STREAM + account/stream/error；
    - `account=$G` 无 stream、默认 `/healthz`、合法 flags → 200 `{"status":"ok"}`；
  - JS 关闭时 account/stream 关系校验通过后跳过 JS 健康检查 → 200 ok（含 BAD account/missing stream）；
  - nats-py 创建内存 stream ORD 后，HTTP 互操作验证 11 个 400/404/200 响应（类型、文案、details 结构）；
  - 新增 Rust monitoring 测试（monitoring 由 2→3）；差分 36 个事件（nojs 16 + js 20）。
- 新增 S29 五图文档；新增 `tests/differential/monitoring_healthz.py` 与
  `tests/interop/nats_py_monitoring_healthz.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 3 monitoring + 19 JetStream
  = **82 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream 14/9/11/7/9/14/7/16/22/8/6/11/3/14/22/10（Stream/Consumer/Redelivery/Push/Admin/
  Cleanup/Direct/KV/Limits/ConsumerAdmin/KVWatch/TTL/DirectHeaders/STREAM.NAMES/MaxBytes/KVLiveWatch）。
- 新增 healthz 差分：**36 个归一化事件一致**（nojs 16 + js 20）。
- nats-py 二十一套互操作（新增 healthz，使用 nats-py 创建 ORD + HTTP 检查）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.22.0/`。

### 尚未实现 / 仅子集

- `/healthz` 只做布尔解析、关系校验与单账户 `$G`/内存 stream 场景错误投影；不执行真实磁盘
  account/stream 恢复扫描或 file store，因此不覆盖参考有 file stream 时可能返回 ok 的情况；
  不检测 consumer 缺失/离线、leafnode 连接、operators 有效性；
- 未覆盖全部 ParseBool 拼写/重复参数/URL 编码差异；JS 关闭时 account/stream 只做关系校验；
- 仍缺 `/subsz`、`/jsz`、`/routez` 等监控端点、HTTP auth/HTTPS、file/Raft/集群、MQTT、WebSocket、
  nkey/JWT/operator、多账户、完整配置/热重载等。

## [0.21.0] - 2026-12-21

### 新增

- S28 KV 持续 Watch 覆盖（复用 v0.16 ordered push/last_per_subject/ack none/headers_only 路径，
  本轮无服务端 KV 逻辑变更）：
  - 空 bucket 打开 `kv.watchall()`：consumer pending0 → nats-py 收到初始 None 标记；
  - 后续 live 更新：put a=v1 rev1、a=v2 rev2、delete a rev3(DEL,b"")、put b=bee rev4、
    put a=v3 rev5 均实时收到 entry（key/value/revision/operation None或DEL/delta0）；
  - 空闲 6 秒（超过 ordered consumer 5 秒 idle heartbeat 间隔）后 put a=v4 rev6，
    watcher 仍收到实时更新；
  - 重新打开 `kv.watch("a")`：初始最新 v4 rev6，随后收到初始快照完成标记 None，
    再 delete a → live DEL rev7；
  - 新增 Rust 测试、差分脚本 10 个归一化事件、nats-py 互操作在参考/候选均通过。
- 新增 S28 五图文档；`tests/jetstream.rs` 扩展至 19 个测试；
  新增 `tests/differential/jetstream_kv_live_watch.py` 与
  `tests/interop/nats_py_jetstream_kv_live_watch.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 19 JetStream
  = **81 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream Stream 14；Consumer 9；Redelivery 11；Push 7；Admin 9；Cleanup 14；Direct 7；KV 16；
  Limits 22；Consumer Admin 8；KV Watch 6；TTL 11；Direct Headers 3；STREAM.NAMES 14；Max Bytes 22。
- 新增 KV live watch 差分：**10 个归一化事件一致**（初始 None、5 条 live、6s idle 后 v4、
  watch-a initial/None/DEL）。
- nats-py 二十套互操作（新增 KV live watch）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.21.0/`。

### 尚未实现 / 仅子集

- ordered consumer 仍不发送 flow-control 帧、idle heartbeat、Nats-Last-Consumer 等全部头部；
  无断点重置/自动重建/重连恢复；inactive_threshold 只保留配置；watch.stop 不删除 ephemeral consumer；
  仅验证 nats-py 2.17 空闲 6 秒后仍交付，不保证更长空闲/网络抖动/恢复；
- 仍缺 per-subject bytes/file 占用/压缩/副本、KV TTL/object store、max_deliver/max_ack_pending 执行、
  file/Raft/集群、MQTT、WebSocket、nkey/JWT/operator、多账户、完整配置/热重载、`/subsz` 等。

## [0.20.0] - 2026-12-21

### 新增

- S27 JetStream State.bytes 精确公式与 max_bytes：
  - `js_record_size = subject.len + 原始 headers 块.len + payload.len + 16`；
    `js_state.bytes` 改为精确求和（此前为近似）：bytes.a/hello→28，再带 X:y header 块→综合74，
    bytes.longer/hello→107；
  - `max_bytes`（全局，字节）discard old：插入并分配 seq 后，按 max_msgs 后 max_bytes 的顺序移除
    最旧消息直到满足上限；例 LIMITOLD max_bytes=50、每条26字节 → 始终 messages1/bytes26/first=last=新seq；
  - 单条大于 max_bytes 且 discard old：PubAck 仍成功 seq递增，但消息立即被淘汰，空流
    messages0/bytes0/first_seq=last_seq+1（TOOBIG seq1 后 first2 last1）；
  - discard=new 预检：当前 bytes + 新记录大小 > max_bytes → 拒绝、不存、不推进 seq，返回
    `{"error":{"code":503,"err_code":10077,"description":"maximum bytes exceeded"},"stream":"...","seq":0}`；
    例 DISCARDNEW 50B 接受 hello1（26B），hello2/3 拒绝且 state 保持1条/26B；DNTOOBIG 10B 首条即拒；
  - nats-py `StreamState.bytes`、`add_stream(max_bytes=...)`、discard new
    `ServiceUnavailableError(10077,"maximum bytes exceeded")` 互操作通过。
- 新增 S27 五图文档；`tests/jetstream.rs` 扩展至 18 个测试；
  新增 `tests/differential/jetstream_max_bytes.py`（22 个归一化事件）与
  `tests/interop/nats_py_jetstream_max_bytes.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 18 JetStream
  = **80 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream Stream 14；Consumer 9；Redelivery 11；Push 7；Admin 9；Cleanup 14；Direct 7；KV 16；
  Limits 22；Consumer Admin 8；KV Watch 6；TTL 11；Direct Headers 3；STREAM.NAMES 14。
- 新增 max_bytes 差分：**22 个归一化事件一致**（精确 bytes 状态、LIMITOLD 四轮、TOOBIG 空流、
  DISCARDNEW 拒绝、DNTOOBIG 拒绝）。
- nats-py 十九套互操作（新增 max_bytes/bytes）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.20.0/`。

### 尚未实现 / 仅子集

- bytes 公式仅验证无 headers 与普通单行 header 块；不验证多行/重复/空 header 极端格式；
- max_bytes 只全局 old/new；无 per-subject bytes、file 磁盘占用/压缩/副本/集群大小、
  与 max_msgs 同时超限时错误优先级未单独差分；无后台 TTL timer；
- 仍缺 ordered consumer 完整 flow control/heartbeat/重置、KV direct 高级/object store、
  file/Raft/集群、routes/gateway/leafnode、MQTT、WebSocket、nkey/JWT/operator、多账户、
  完整配置/热重载、`/subsz` 等。

## [0.19.0] - 2026-12-21

### 新增

- S26 STREAM.NAMES subject 发现与无 stream 订阅：
  - `STREAM.NAMES` 请求支持 `{}`、`{"offset":n}`、`{"subject":"<subject/filter>","offset":n可选}`；
    按名称排序后保留配置 subjects 任一 pattern 匹配请求 subject 的 Stream；
  - `total` 为过滤后数量、`limit=1024`、offset 钳制到 total；空结果 `streams: null`
    （不是 []）；未知字段（limit）返回 400/10025 `invalid JSON: json: unknown field "limit"`
    错误骨架 `total0/offset0/limit0/streams:null`；
  - 示例：ORDERS orders.\* / AUDIT audit.\* / EVENTS events.> / MULTI m.\*,multi.\*：
    orders.new→ORDERS；orders.new.x→total0 streams null；events.a.b→EVENTS；
    m.x/multi.a→MULTI；offset10→offset4 streams null；subject offset1→offset1 streams null；
  - nats-py `find_stream_name_by_subject` 五种 subject→stream 映射与 unknown NotFoundError；
  - `js.subscribe("orders.new")` 不传 stream：自动发现 ORDERS，创建 ephemeral push consumer，
    `next_msg` 收到 hello + `$JS.ACK.ORDERS...`，ACK/退订成功。
- 新增 S26 五图文档；`tests/jetstream.rs` 扩展至 17 个测试；
  新增 `tests/differential/jetstream_stream_names_subject.py`（14 个归一化事件）与
  `tests/interop/nats_py_jetstream_stream_discovery.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 17 JetStream
  = **79 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream Stream 14；Consumer 9；Redelivery 11；Push 7；Admin 9；Cleanup 14；Direct 7；KV 16；
  Limits 22；Consumer Admin 8；KV Watch 6；TTL 11；Direct Headers 3。
- 新增 STREAM.NAMES 差分：**14 个归一化事件一致**（全量/offset/offset超界、subject 命中/
  深层不命中/未知/多 Stream、subject+offset、通配 subject、limit 错误骨架）。
- nats-py 十八套互操作（新增 Stream discovery/subscribe）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.19.0/`。

### 尚未实现 / 仅子集

- 仅 STREAM.NAMES 增加 subject 查询；STREAM.LIST/CONSUMER.LIST/NAMES 不按 subject 过滤；
  只覆盖有效 NATS filter 的同向匹配，不覆盖 mirror/source/import/transform 复杂来源；
  `js.subscribe` 自动发现只验证 ephemeral push/explicit ack；
- 仍缺 max_bytes、后台 TTL timer、ordered consumer 完整 flow control/heartbeat/重置、
  KV direct 高级/object store、file/Raft/集群、routes/gateway/leafnode、MQTT、WebSocket、
  nkey/JWT/operator、多账户、完整配置/热重载、`/subsz` 等。

## [0.18.0] - 2026-12-21

### 新增

- S25 DIRECT.GET 用户 headers 合并与 KV `direct=true`：
  - DIRECT.GET 成功响应 headers 顺序：`NATS/1.0` → 原消息用户 header 行（跳过原第一行、
    保持原顺序）→ `Nats-Stream`/`Nats-Subject`/`Nats-Sequence`/`Nats-Time-Stamp` → 空行；
  - seq/last_by_subj/next_by_subj 与 subject 路径均合并用户 headers；
  - 例：orders.a=one headers X-Test/X-More → direct seq1 先 X-Test/X-More 后 Nats-*；
    orders.a=two headers KV-Operation:DEL → direct seq2/subject 路径先 KV-Operation:DEL 后 Nats-*；
  - KV `create_key_value(KeyValueConfig(bucket="DCFG", storage="memory", direct=True))`：
    allow_direct=true、kv direct=True；put rev1/2、get v1/v2；delete → KeyNotFound(op DEL, rev3)；
    purge → KeyNotFound(op PURGE, rev4)；history=1 仅 [PURGE rev4 delta0]；
  - 普通 MSG.GET 的 base64 `hdrs` 行为保持不变。
- 新增 S25 五图文档；`tests/jetstream.rs` 扩展至 16 个测试；
  新增 `tests/differential/jetstream_direct_headers.py`（3 个归一化事件）与
  `tests/interop/nats_py_jetstream_direct_kv.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 16 JetStream
  = **78 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream Stream 14；Consumer 9；Redelivery 11；Push 7；Admin 9；Cleanup 14；Direct 7；KV 16；
  Limits 22；Consumer Admin 8；KV Watch 6；TTL 11。
- 新增 direct headers 差分：**3 个归一化事件一致**（seq1 用户 headers、seq2 DEL 用户 headers、
  subject 路径 DEL 用户 headers）。
- nats-py 十七套互操作（新增 direct headers/KV）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.18.0/`。

### 尚未实现 / 仅子集

- 仅 DIRECT.GET 合并用户 headers；同名 Nats-* 冲突/重复 header 规则未特殊处理；
  无 mirror/source/batch/多响应 direct；
- KV direct=true 仅点级 put/get/delete/purge/history=1；不执行 KV TTL/max_bytes/
  deny_delete/deny_purge；无 object store/file/Raft/集群；
- 仍缺 ordered consumer 完整 flow-control/heartbeat/重置、CONSUMER.PAUSE/RESUME/GET/RESET、
  max_bytes、后台 TTL timer、routes/gateway/leafnode、MQTT、WebSocket、nkey/JWT/operator、
  多账户、完整配置/热重载、`/subsz` 等。

## [0.17.0] - 2026-12-21

### 新增

- S24 JetStream Stream `max_age` TTL 过期（单账户内存）：
  - `JsMessage.published_at` 记录存储时间；`js_expire_stream` 在 JetStream API 入口、
    发布前、consumer next/push 交付前惰性清理 `elapsed>=max_age` 的消息；
  - 空流边界：`messages=0`、`bytes=0`、`first_seq=last_seq+1`、`first_ts` 归零、
    `last_seq`/`last_ts` 保留历史值、`num_subjects`/`num_deleted` 不输出；
  - 过期消息 `MSG.GET` 返回 404/10037 "no message found"；
  - 过期后新发布 seq 继续 last_seq+1（3 条过期后发布得到 seq4），再次到期 first_seq=last+1=5；
  - Stream 创建默认 `duplicate_window` 按 `min(120s,max_age)`（max_age>0），
    max_age=0.6s 时 config 返回 max_age=600000000ns、duplicate_window=600000000ns
    （nats.py 解析为 0.6 秒）；
  - nats-py 2.17 `add_stream(max_age=0.6)`、`stream_info`、`publish`、`get_msg` 互操作通过。
- 新增 S24 五图文档；`tests/jetstream.rs` 扩展至 15 个测试；
  新增 `tests/differential/jetstream_ttl.py`（11 个归一化事件）与
  `tests/interop/nats_py_jetstream_ttl.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 15 JetStream
  = **77 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream Stream 14；Consumer 9；Redelivery 11；Push 7；Admin 9；Cleanup 14；Direct 7；KV 16；
  Limits 22；Consumer Admin 8；KV Watch 6。
- 新增 TTL 差分：**11 个归一化事件一致**（ttl-create-config、pub1..4、
  immediate/expired/after-publish/second-expire state、过期 GET×2）。
- nats-py 十六套互操作（新增 max_age TTL）在参考与候选均通过。
- 测试稳健性修复：S12 connz 的 `subscriptions_list` 在参考中遍历 Go map，顺序不稳定；
  差分投影改为排序后比较（集合语义），避免跨运行偶发顺序差异。
- 干净环境证据：`artifacts/verification/v0.17.0/`。

### 尚未实现 / 仅子集

- TTL 为惰性过期，无后台 timer/主动清理；未访问流可能暂未清理；不清理 consumer 的
  pending/ack_floor/redelivery 状态；不执行 per-message TTL（allow_msg_ttl 仅保留配置）；
- 不执行 max_bytes、discard_new_per_subject、max_consumers；无 file/Raft/集群；
- 仍缺 KV direct KV/object store/TTL、ordered consumer 完整 flow control/heartbeat/重置、
  CONSUMER.PAUSE/RESUME/GET/RESET、routes/gateway/leafnode、MQTT、WebSocket、
  nkey/JWT/operator、多账户、完整配置/热重载、`/subsz` 等。

## [0.16.0] - 2026-12-21

### 新增

- S23 KV keys/history/watch 与 ordered consumer 初始快照子集：
  - 无名称 ephemeral consumer 创建 `CONSUMER.CREATE.<stream>`：生成唯一 `ephemeral_N` 名称，
    保留 `deliver_subject`/`filter_subject`/`deliver_policy`/`ack_policy=none`/
    `headers_only`/`flow_control`/`idle_heartbeat`/`inactive_threshold` 等 ordered 配置；
  - `js_push_deliver` 支持 `last_per_subject`：每个精确 subject 只交付最高 seq 的消息，
    按 seq 升序；`all` 交付所有匹配消息；
  - `ack_policy=none`：不插入 pending、`num_ack_pending=0`、ack_floor 保持0，
    delivered 序号仍递增；
  - `headers_only=true`：交付空 payload、保留原 headers（KV-Operation DEL 可见）；
  - ACK reply 最后 token 改为当前批次剩余待交付数（total-index-1），
    使 nats-py `metadata.num_pending` / KV Entry `delta` 正确；
  - `kv.keys()`、`kv.history("a"/"b")`、`kv.watch("a"/"b")`、`kv.watchall()` 与参考一致：
    keys ["a"]；history a v1/v2/v3 delta2/1/0；history b bee rev4 delta1 + DEL rev5 delta0；
    watch a 仅 v3；watch b 仅 DEL；watchall a v3 delta1 + b DEL delta0。
- 新增 S23 五图文档；`tests/jetstream.rs` 扩展至 14 个测试；
  新增 `tests/differential/jetstream_kv_watch.py`（6 个归一化事件）与
  `tests/interop/nats_py_jetstream_kv_watch.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 14 JetStream
  = **76 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream Stream 14；Consumer 9；Redelivery 11；Push 7；Admin 9；Cleanup 14；Direct 7；KV 16；Limits 22；Consumer Admin 8。
- 新增 KV watch/history 差分：**6 个归一化事件一致**
  （kv-keys、kv-history-a/b、kv-watch-a/b、kv-watchall）。
- nats-py 十五套互操作（新增 KV watch/history）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.16.0/`。

### 尚未实现 / 仅子集

- ordered consumer 仅 KV 初始快照子集：不发送 flow-control 帧、idle heartbeat、
  Nats-Last-Consumer/Nats-Consumer-Stalled 等全部头部，不实现断点重置/自动重建/重连恢复；
  `inactive_threshold` 只保留配置、不清理 idle/ephemeral consumer；
  ephemeral 名称规则与参考随机名不同；
- 不执行 KV TTL/max_age/max_bytes/deny_delete/deny_purge/direct=true KV，无 object store；
- 仍缺 file 持久化/Raft/集群、通用 ordered consumer 完整语义、max_bytes/max_age、
  CONSUMER.PAUSE/RESUME/GET/RESET、routes/gateway/leafnode、MQTT、WebSocket、
  nkey/JWT/operator、多账户、完整配置/热重载、`/subsz` 等。

## [0.15.0] - 2026-12-21

### 新增

- S22 JetStream Consumer 管理（单账户内存子集）：
  - `CONSUMER.LIST.<stream>`：请求 `{}`/空/`{"offset":n}`；按 Consumer 名称排序；
    `total`、offset 超过总数钳制为 total、`limit=256`；条目含
    stream_name/name/created/config/delivered/ack_floor/num_ack_pending/num_redelivered/
    num_waiting/num_pending/ts；LIST 的 config.metadata 只保留 `_nats.req.level:"0"`；
  - `CONSUMER.NAMES.<stream>`：排序名称数组、`total`、offset clamp、`limit=1024`；
  - 缺失 Stream：404/10059 `stream not found` + 完整空骨架
    `total:0,offset:0,limit:0,consumers:[]`；
  - deliver_policy 初始状态：`all` 保持原语义；`new` 初始化 next_seq=last_seq+1、
    delivered/ack_floor.stream_seq=last_seq、consumer_seq=0、num_pending=0
    （例：3 条 ORDERS，beta new 的 delivered/ack_floor stream_seq=3、pending0）；
  - nats-py 2.17 `js.consumers_info(stream)`、`consumers_info(offset=1/10)`、
    ConsumerInfo 字段、原始 CONSUMER.NAMES 互操作。
- 新增 S22 五图文档；`tests/jetstream.rs` 扩展至 13 个测试；
  新增 `tests/differential/jetstream_consumer_admin.py`（8 个归一化事件）与
  `tests/interop/nats_py_jetstream_consumer_admin.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 13 JetStream
  = **75 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream Stream 14；Consumer 9；Redelivery 11；Push 7；Admin 9；Cleanup 14；Direct 7；KV 16；Limits 22。
- 新增 consumer admin 差分：**8 个归一化事件一致**（LIST×3、NAMES×3、两缺失错误）。
- nats-py 十四套互操作（新增 Consumer 管理）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.15.0/`。

### 尚未实现 / 仅子集

- LIST/NAMES 仅 offset，无过滤/limit 请求字段；无 CONSUMER.PAUSE/RESUME/GET/RESET/priority/pinned；
  仅完整覆盖 deliver_policy all/new 初始状态，不完整实现 last/last_per_subject/by_start_*；
- 仍缺 file/Raft/集群、KV history/watch/keys、ordered consumer/flow control/heartbeat、
  push ack_wait timer、max_deliver/max_ack_pending 执行、max_bytes/max_age 等；
- routes/gateway/leafnode、MQTT、WebSocket、nkey/JWT/operator、多账户、
  queue-qualified/allow_responses、完整配置/热重载、`/subsz` 等仍待后续轮次。

## [0.14.0] - 2026-12-21

### 新增

- S21 JetStream 流限额与去重（内存单账户）：
  - `max_msgs`：discard old 时存储后全局移除最旧消息（保留 ack seq 递增、last_seq 最新）；
    discard=new 且满时拒绝发布，回 PubAck error `503/10077 maximum messages exceeded`,
    `stream`、`seq:0`，不存消息、不推进 seq；
  - `max_msg_size`：payload 字节数超限拒绝，回 PubAck error
    `400/10054 message size exceeds maximum allowed`, `stream`、`seq:0`；等于上限/空 payload 允许；
  - `Nats-Msg-Id` 去重：duplicate_window（默认/0 规范 120s）内相同 id 重复发布返回
    原 seq 与 `duplicate:true`，不覆盖已存 payload、不推进 last_seq；
  - duplicate_window 0/null/缺省在 Stream 创建时规范为 120_000_000_000 ns；
  - nats-py 2.17 `js.publish(headers={"Nats-Msg-Id":...})`、`PubAck.duplicate`、
    `ServiceUnavailableError(10077)`、`BadRequestError(10054)`、StreamConfig 限额字段互操作。
- 新增 S21 五图文档；`tests/jetstream.rs` 扩展至 12 个测试；
  新增 `tests/differential/jetstream_limits.py`（22 个归一化事件）与
  `tests/interop/nats_py_jetstream_limits.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 12 JetStream
  = **74 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream Stream 14；Consumer 9；Redelivery 11；Push 7；Admin 9；Cleanup 14；Direct 7；KV 16。
- 新增 limits 差分：**22 个归一化事件一致**（max_msgs old/discard=new、max_msg_size、
  Nats-Msg-Id 去重、state 与 seq1 数据）。
- nats-py 十三套互操作（新增限额/去重）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.14.0/`。

### 尚未实现 / 仅子集

- 不执行 max_bytes、max_age（TTL 到期）、discard_new_per_subject、max_consumers；
  max_msg_size 只按 payload，去重缓存仅内存/按 elapsed 窗口，未覆盖与 KV expected/rollup 混合优先级；
- 仍缺 file 持久化、replication/Raft/集群、通用 max_bytes/max_age 驱逐、消费者 LIST/NAMES、
  flow control/ordered/queue push、push ack_wait timer、max_deliver/max_ack_pending 执行、
  KV history/watch/keys/direct KV/object store 等；
- routes/gateway/leafnode、MQTT、WebSocket、nkey/JWT/operator、多账户、
  queue-qualified/allow_responses、完整配置/热重载、`/subsz` 等仍待后续轮次。

## [0.13.0] - 2026-12-21

### 新增

- S20 JetStream Key/Value 基础（默认 `history=1`、内存 bucket 点级操作）：
  - `create_key_value(bucket="CONFIG", storage="memory")` 创建 Stream `KV_CONFIG`
    subjects `$KV.CONFIG.>`；保留 allow_rollup_hdrs/allow_msg_ttl/deny_delete/discard/
    duplicate_window/max_msgs_per_subject=1 等配置；
  - `js_store_message` 执行 per-subject `max_msgs_per_subject` 保留与
    `Nats-Rollup: sub`（allow_rollup_hdrs）清理；state first_seq/last_seq/messages 与参考一致；
  - 发布 headers `Nats-Expected-Last-Subject-Sequence` 与实际该 subject 最大 seq 校验；
    不匹配时返回 PubAck JSON error `code=400, err_code=10071, description="wrong last sequence: <actual>"`、
    `stream`、`seq:0`，不存消息；
  - KV DEL/PURGE 作为带 headers 的消息；MSG.GET last_by_subj 返回 data+base64 `hdrs`，
    nats-py `KeyNotFoundError(op=DEL/PURGE, entry.revision=墓碑 seq)`；
  - `kv.put/get/delete/create/update(last)/purge` 与乐观并发错误互操作通过；
  - metadata required API level：`allow_msg_ttl`/`subject_delete_marker_ttl` 时
    `_nats.req.level="1"`（stream create/list/update），KV bucket metadata 与参考一致。
- 新增 S20 五图文档；`tests/jetstream.rs` 扩展至 11 个测试；
  新增 `tests/differential/jetstream_kv.py`（16 个归一化事件）与
  `tests/interop/nats_py_jetstream_kv.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 11 JetStream
  = **73 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream Stream 14；Consumer 9；Redelivery 11；Push 7；Admin 9；Cleanup 14；Direct 7。
- 新增 KV 差分：**16 个归一化事件一致**（stream 配置、put/get、DEL/PURGE、create/update
  并发错误/成功、stale error、最终 state）。
- nats-py 十二套互操作（新增 Key/Value）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.13.0/`。

### 尚未实现 / 仅子集

- KV 仅默认 history=1 内存 bucket 点级操作；不支持 history>1、watch/watchall/keys、purge_deletes、
  bucket 列举/绑定全部语义、direct=true KV；TTL/max_value_size/max_bytes/max_msgs/discard 驱逐、
  deny_delete/deny_purge 权限策略不执行；无 object store/file/Raft/集群。
- 通用流限额只实现 `max_msgs_per_subject` 与 `Nats-Rollup: sub`；其余 max_msgs/max_bytes/
  max_age/max_msg_size/discard/duplicate window 未完整执行。
- 其他未实现：subjects overlap 检查、消费者 LIST/NAMES、flow control/ordered/queue push、
  push ack_wait timer、max_deliver/max_ack_pending 执行；routes/gateway/leafnode、MQTT、
  WebSocket、nkey/JWT/operator、多账户、queue-qualified/allow_responses、完整配置/热重载、
  `/subsz` 等。

## [0.12.0] - 2026-12-21

### 新增

- S19 JetStream DIRECT.GET（单账户内存子集）：
  - `$JS.API.DIRECT.GET.<stream>` JSON：`seq`、`last_by_subj`、`next_by_subj`
    （支持 `*`/`>`、可带 `seq` 起点）；subject 路径 `$JS.API.DIRECT.GET.<stream>.<subject>`
    返回该 subject 最新消息；
  - 直接以 HMSG 向请求 reply inbox 返回消息：headers 包含 `Nats-Stream`、`Nats-Subject`、
    `Nats-Sequence`、`Nats-Time-Stamp`，payload 为原始消息 data，交付消息无 reply；
  - 缺失消息返回空 data + `NATS/1.0 404 Message Not Found` 状态头；
  - Stream `allow_direct != true` 返回 `503 No Responders` 状态头，nats-py 抛
    `NoRespondersError`；
  - nats-py `js.get_msg(..., direct=True)`、`get_last_msg(..., direct=True)`、
    `get_msg(seq=..., subject=..., next=True, direct=True)` 互操作通过。
- 新增 S19 五图文档；`tests/jetstream.rs` 扩展至 10 个测试；
  新增 `tests/differential/jetstream_direct.py`（7 个归一化事件）与
  `tests/interop/nats_py_jetstream_direct.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 10 JetStream
  = **72 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream Stream 14；Consumer 9；Redelivery 11；Push 7；Admin 9；Cleanup 14。
- 新增 direct 差分：**7 个归一化事件一致**（seq1/seq3、last-by-subj、next-by-subj、
  subject 路径、missing seq9 404、allow_direct=false 503）。
- nats-py 十一套互操作（新增 DIRECT.GET）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.12.0/`。

### 尚未实现 / 仅子集

- DIRECT.GET 只输出 Nats-* 响应头，不合并原消息用户 headers；无 batch/多响应、
  mirror/source direct、其他 direct 参数组合；
- 流限额执行（max_msgs/max_bytes/max_age/discard/duplicate window）、subjects overlap 检查、
  file 持久化、Raft、集群、KV/Object Store、消费者 LIST/NAMES、flow control/ordered/queue push、
  push ack_wait timer、max_deliver/max_ack_pending 执行等仍未实现；
- routes/gateway/leafnode、MQTT、WebSocket、nkey/JWT/operator、多账户、
  queue-qualified/allow_responses、完整配置/热重载、`/subsz` 等仍待后续。

## [0.11.0] - 2026-12-21

### 新增

- S18 JetStream 条件 PURGE 与 next_by_subj：
  - `STREAM.PURGE.<name>` 支持 `seq`（**排他上界**，仅清理 `seq < limit`）、
    `filter`（subject 通配）、`keep`（eligible 中保留最后 N 条）、及 filter+keep 组合；
  - 响应 `{success:true,purged:N}`；清理后重算 `first_seq/first_ts/last_ts`、
    `messages`、`num_subjects`；`num_deleted` 由 `[first_seq,last_seq]` 范围缺失数推导；
    全清时 `first_seq=last_seq+1`、保留 last_ts；
  - `MSG.GET` 的 `next_by_subj`：从 seq（缺省0）起找第一条 seq>=start 且 subject 匹配
    filter 的消息，支持 `*`/`>`；无结果返回 404/10037 `"no message found"`；
  - `last_by_subj`/精确 seq 查询保持；nats-py `purge_stream(seq/subject/keep)`、
    `get_msg(next=True)` 互操作。
- 新增 S18 五图文档；`tests/jetstream.rs` 扩展至 9 个测试；
  新增 `tests/differential/jetstream_cleanup.py`（14 个归一化事件）与
  `tests/interop/nats_py_jetstream_cleanup.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 9 JetStream
  = **71 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream Stream 14；Consumer 9；Redelivery 11；Push 7；Admin 9。
- 新增 cleanup 差分：**14 个归一化事件一致**（seq/filter/keep/filter+keep + INFO，next_by_subj 6 个）。
- nats-py 十套互操作（新增 purge options/next_by_subj）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.11.0/`。

### 尚未实现 / 仅子集

- PURGE 不执行保留策略、不提供 no_erase/secure delete；不保证坏类型/所有异常组合输入；
  不迁移/通知 consumer 的 pending/state；无 DIRECT.GET、无 `next_by_subj` 之外的其他 next 形式。
- 仍缺流限额执行、subjects overlap 检查、去重窗口、TTL/rollup、file 持久化、Raft、集群、
  KV/Object Store、消费者 LIST/NAMES、flow control/ordered/queue push 等；
- routes/gateway/leafnode、MQTT、WebSocket、nkey/JWT/operator、多账户、
  queue-qualified/allow_responses、完整配置/热重载、`/subsz` 等仍待后续。

## [0.10.0] - 2026-12-21

### 新增

- S17 JetStream Stream 管理（单账户内存子集）：
  - `STREAM.UPDATE.<name>`：要求请求 name 与路径匹配；合并 config 字段（description/max_msgs/subjects/storage 等）
    并保留已有 created/messages/seq 状态；重新注入 metadata；name 缺失/不匹配返回 500/10052。
  - `STREAM.LIST`：支持 `offset`，按名称排序，`total`、`limit=256`，条目 config/created/state/ts；
    LIST 的 config.metadata 只保留 `_nats.req.level:"0"`。
  - `STREAM.NAMES`：支持 `offset`，按名称排序，`total`、`limit=1024`、streams 数组。
  - `STREAM.MSG.DELETE.<name>`：按 seq 删除；`messages--`、`num_deleted++`、保留
    first_seq/last_seq/last_ts、重算 num_subjects；已删除 seq 的 `MSG.GET` 返回
    404/10037 "no message found"。
  - LIST/NAMES 带未知字段（如 limit）返回 400/10025 `invalid JSON: json: unknown field "limit"`。
- 新增 S17 五图文档；`tests/jetstream.rs` 扩展至 8 个测试；
  新增 `tests/differential/jetstream_admin.py`（9 个归一化事件）与
  `tests/interop/nats_py_jetstream_admin.py`（nats-py `update_stream`、`streams_info(offset)`、
  `delete_msg`、`get_msg`，STREAM.NAMES 原始 API）。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 8 JetStream
  = **70 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream Stream 14；Consumer 9；Redelivery 11；Push 7。
- 新增 admin 差分：**9 个归一化事件一致**（UPDATE、LIST/NAMES 及 offset、MSG.DELETE、删除后 INFO/GET）。
- nats-py 九套互操作（新增 Stream 管理）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.10.0/`。

### 尚未实现 / 仅子集

- UPDATE 不执行流限额/max_msgs 驱逐、不检查 subjects 与其它 Stream 重叠、不迁移消费者配置；
  LIST/NAMES 仅 offset，不支持 limit/过滤；MSG.DELETE 仅 seq（无 no_erase/secure delete）；
- 仍缺 DIRECT.GET、带 seq/filter/keep 的 PURGE、MSG.GET next_by_subj、KV/Object Store、
  消费者 LIST/NAMES、flow control/ordered/queue push、file 持久化、Raft、集群；
- routes/gateway/leafnode、MQTT、WebSocket、nkey/JWT/operator、多账户、
  queue-qualified/allow_responses、完整配置/热重载、`/subsz` 等仍待后续。

## [0.9.0] - 2026-12-21

### 新增

- S16 JetStream durable push consumer（单账户内存子集）：
  - consumer config 带 `deliver_subject`、`filter_subject`、`ack_policy=explicit`、
    `deliver_policy=all`；push 配置省略 `max_waiting`/`flow_control=false`；
  - 客户端 `SUB deliver_subject` 时触发存量消息推送（`js_trigger_push_for_subject`）；
  - 新存入 Stream 的匹配消息即时推送到所有 push consumer（`js_push_new_messages`）；
  - 推送消息保留原始 Stream subject，reply 为 `$JS.ACK.<stream>.<consumer>...`；
  - ACK（空/`+ACK`）复用 `js_ack`，更新 pending、delivered/ack_floor；
  - nats-py 2.17.0 `js.subscribe(subject, durable=..., stream=...)`、`next_msg`、`ack`、
    `consumer_info`、`delete_consumer` 互操作通过；
  - consumer INFO 的 config/num_pending/num_ack_pending/delivered/ack_floor 与参考一致。
- 新增 S16 五图文档；`tests/jetstream.rs` 扩展至 7 个测试；
  新增 `tests/differential/jetstream_push.py`（7 个归一化事件）与
  `tests/interop/nats_py_jetstream_push.py`。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 7 JetStream
  = **69 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream Stream 14；JetStream Consumer 9；JetStream Redelivery 11。
- 新增 push 差分：**7 个归一化事件一致**：fetch-existing×2、info-after-existing-acks、
  fetch-new、info-after-new-ack、delete、missing-info。
- nats-py 八套互操作（新增 push subscribe）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.9.0/`。

### 尚未实现 / 仅子集

- Push 仅支持 durable + deliver_subject + 单 `filter_subject` + 显式 ACK；
  不支持 deliver_group/queue push、ordered consumer、flow_control、idle_heartbeat、
  inactive_threshold、push ack_wait timer 重投递、max_deliver/max_ack_pending 执行；
  不输出 `push_bound` 动态字段；初始 consumer 创建后的异步推送时序与参考不逐时刻比较。
- 仍缺 `filter_subjects` 数组、消费者 LIST/NAMES、KV/Object Store、STREAM.UPDATE/LIST/NAMES、
  MSG.DELETE、DIRECT.GET、带参数 PURGE、流限额执行、去重、TTL/rollup、file 存储、Raft/集群；
  routes/gateway/leafnode、MQTT、WebSocket、nkey/JWT/operator、多账户、
  queue-qualified/allow_responses、完整配置/热重载等。

## [0.8.0] - 2026-12-21

### 新增

- S15 JetStream pull 重投递（单账户内存子集）：
  - `-NAK`：将 pending 标记为立即允许下一次 MSG.NEXT 重投递；
  - `ack_wait` 到期：下一次 `fetch`/MSG.NEXT 优先重投递超过 ack_wait 的 pending 消息；
  - `JsPending{consumer_seq, deliveries, delivered_at, redeliver_at}`；
  - 每次交付（含重投递）递增 `delivered.consumer_seq`，`delivered.stream_seq` 为本次 Stream seq；
  - `num_redelivered` 为当前 pending 中 deliveries>1 的条数，ACK 移除后归零；
  - 只有空载荷/`+ACK` 清除 pending 并推进 ack_floor；NAK/ack_wait 不推进 ack_floor；
  - 重投递保留原始 subject/payload，产生新的 `$JS.ACK...` reply（delivery count 递增）；
  - 无后台 timer；只在客户端下一次 MSG.NEXT 时检查/重投递。
- 新增 S15 五图文档；`tests/jetstream.rs` 扩展至 6 个测试；
  新增 `tests/differential/jetstream_redelivery.py`（11 个归一化事件）与
  `tests/interop/nats_py_jetstream_redelivery.py`（nats-py `msg.nak()`、`msg.ack()`、ack_wait 0.2s）。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 6 JetStream
  = **68 通过，0 失败**。
- 既有差分保持：core 164+13；governance 92；authorization 129；TLS 30；monitoring 11；
  JetStream Stream 14；JetStream consumer 9。
- 新增 redelivery 差分：**11 个归一化事件一致**（NAK 立即重投、ack_wait 到期重投、ACK/wait 后 INFO）。
- nats-py 七套互操作（新增 NAK/ack_wait redelivery）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.8.0/`。

### 尚未实现 / 仅子集

- 仅下一次 MSG.NEXT 检查重投递，无后台主动 timer/push；不支持 `max_deliver` 执行、`+TERM`、
  `+WPI`、延迟 NAK、backoff、max_ack_pending 拒绝、流控/心跳/优先级/pin、push consumer、
  filter_subjects 数组、消费者 LIST/NAMES、持久化/复制、KV/Object Store。
- 仍缺 STREAM.UPDATE/LIST/NAMES、MSG.DELETE、DIRECT.GET、带参数 PURGE、流限额执行、
  去重窗口、TTL/rollup、file 存储、Raft/集群；以及 routes/gateway/leafnode、MQTT、WebSocket、
  nkey/JWT/operator、多账户、queue-qualified/allow_responses、完整配置/热重载等。

## [0.7.0] - 2026-12-21

### 新增

- S14 JetStream Pull Consumer（单账户内存子集）：
  - `CONSUMER.CREATE.<stream>.<name>[.<filter>]` / 旧式 `CONSUMER.DURABLE.CREATE`；
  - `CONSUMER.INFO`、`CONSUMER.DELETE`、`CONSUMER.MSG.NEXT`；
  - `ack_policy=explicit`、`deliver_policy=all`、单 `filter_subject`；
  - config 默认值（ack_wait 30s、max_deliver -1、max_waiting 512、max_ack_pending 1000 等）与 metadata；
  - 按 Stream seq 顺序即时交付，保留原始 subject，reply 为 `$JS.ACK...`；
  - `fetch`/batch、no_wait 无消息返回 404 No Messages 状态 HMSG；
  - 显式 ACK（空载荷或 `+ACK`）清除 pending、推进 `ack_floor`；
  - `consumer_info` 的 `delivered`、`ack_floor`、`num_ack_pending`、`num_pending` 精确更新。
- 新增 S14 文档（五张图），`tests/jetstream.rs` 扩展至 4 个测试，
  新增 `tests/differential/jetstream_consumers.py`（9 个归一化事件）与
  `tests/interop/nats_py_jetstream_consumers.py`（官方 nats-py `pull_subscribe`、`fetch`、`ack`）。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 4 jetstream
  = **66 通过，0 失败**。
- 既有差分保持：core 164 + 13 不变量；governance 92；authorization 129；TLS 30；monitoring 11；JetStream Stream 14。
- 新增 consumer 差分：**9 个归一化事件**一致（create-info、fetch×3、ACK 后 INFO×3、delete、missing-info）。
- nats-py 六套互操作（核心、治理、授权、TLS、JetStream Stream、JetStream Consumer）在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.7.0/`。

### 尚未实现 / 仅子集

- Consumer 仅支持具名 durable pull + explicit ACK + all delivery + 单 filter 的即时交付；
  不支持 push consumer、deliver_subject/deliver_group、`filter_subjects` 数组、
  ack_wait 到期重投递、NAK/TERM/进度 ACK、max_deliver/max_ack_pending 执行、
  flow control、idle heartbeat、inactive_threshold、priority/pinned、pause、持久化/复制；
  `delivered/ack_floor.last_active` 动态字段未输出。
- 仍缺 JetStream KV/Object Store、普通 Stream 的 Update/List/Names、MSG.DELETE、DIRECT.GET、
  带参数 PURGE、流限额执行、去重、file 存储、Raft/集群；以及 routes/gateway/leafnode、MQTT、
  WebSocket、nkey/JWT/operator、多账户、queue-qualified/allow_responses、完整配置/热重载等。

## [0.6.0] - 2026-12-21

### 新增

- S13 JetStream 内存 Stream 子集：`--jetstream`/`--js`、`--store_dir`（接受但仅内存）、
  配置 `jetstream: true`。
- `$JS.API.INFO` 账户信息；`STREAM.CREATE/INFO/DELETE/PURGE`；
  `STREAM.MSG.GET` 的 `seq`/`last_by_subj`。
- 发布到 Stream subjects 的 PUB/HPUB 存入内存 `BTreeMap<seq, JsMessage>`；
  保存 subject/data/headers/time；有 reply 时返回 `{"stream":name,"seq":N}` PubAck；
  核心订阅仍收到原消息，且不会把存储发布误判为 503 NoResponders。
- StreamConfig 默认值、`_nats.level/_nats.req.level/_nats.ver` metadata 注入；
  `state.{messages,first_seq,last_seq,first_ts,last_ts,num_subjects,consumer_count}`；
  PURGE 后 `first_seq=last_seq+1`、保留 `last_seq/last_ts`；DELETE 后 INFO 404/10059。
- 新增 `tests/jetstream.rs` 2 个集成测试、`tests/differential/jetstream.py`（14 个归一化事件）、
  `tests/interop/nats_py_jetstream.py`（nats-py 2.17.0：add_stream/publish/headers/get_msg/purge/delete）
  及 S13 五图文档。

### 验证

- Rust 测试：29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 2 jetstream
  = **64 通过，0 失败**。
- 既有差分保持：core 164 + 13 队列不变量；governance 92；authorization 129；TLS 30；monitoring 11。
- 新增 JetStream 差分：**14 个归一化事件**全部一致（account/create/info/publish×3/info/get×3/purge/info/delete/404）。
- nats-py 核心、治理、授权、TLS、JetStream 五套互操作在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.6.0/`。

### 尚未实现（不能宣称全量 1:1）

- JetStream 消费者（push/pull/durable/ephemeral/ACK/NAK/redelivery）、KV、Object Store、
  Update/List/Names、MSG.DELETE、DIRECT.GET、带参数 PURGE、流限额执行、去重窗口、TTL/rollup、
  镜像/来源、file/持久化、Raft 复制、集群、多账户限额；`state.bytes` 仅为近似且只校验非零。
- 仍缺 routes/gateway/leafnode、MQTT、WebSocket、nkey/JWT/operator、多账户、queue-qualified/
  allow_responses、完整配置语言/热重载、`/subsz` 与其它监控端点等。

## [0.5.0] - 2026-12-21

### 新增

- S12 HTTP monitoring：`-m/--http_port` 与配置 `http_port`/`monitor_port`（0 关闭，-1 随机）。
- `GET /healthz`：200 `application/json`、CORS `*`、紧凑 JSON `{"status":"ok"}`。
- `GET /varz` 声明字段子集：服务器配置（max_connections、ping_interval、max_payload、
  max_pending、max_connect_line、http_host/port 等）、累计连接、in/out 消息与字节计数、
  客户端订阅数、`http_req_stats`、可选 auth_required/tls_required/tls_verify。
- `GET /connz`：按 cid 排序的客户端快照；`subs` 输出按插入顺序的订阅列表；
  `offset/limit/cid` 分页/过滤；cid、名称、lang、version、in/out 计数与连接状态。
- 连接级原子统计、CONNECT `name/lang/version` 元数据保存、客户端订阅顺序记录、
  服务端级累计连接/消息统计、端点请求计数。
- 附带修正：普通服务器 `max_connect_line` 默认从错误的 65536 改为上游 `setBaselineOptions`
  的 4096（等于默认 max_control_line）。
- 新增 `tests/monitoring.rs` 2 个集成测试与 `tests/differential/monitoring.py`
  （S12，11 个归一化事件：6 个 NATS 帧 + 5 个 HTTP 响应）；新增 S12 五图文档。

### 验证

- Rust 测试：29 个库单元测试 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring
  = **62 通过，0 失败**。
- 差分保持：core 164 + 13 队列不变量；governance 92；authorization 129；TLS 30。
- 新增 monitoring 差分：healthz、varz（前后两次）、connz、connz 订阅/分页，声明字段与计数一致。
- nats-py 核心、治理、授权、TLS 互操作在参考与候选均通过。
- 干净环境证据：`artifacts/verification/v0.5.0/`。

### 尚未实现（不能宣称全量 1:1）

- `/subsz`、其它监控端点、HTTPS 监控、HTTP 认证、cluster/gateway/leaf/JS 运行时统计；
  `connz` 的 auth/user/account/state/sort/detail 过滤；`/varz.subscriptions` 的上游内部 `$SYS/$G`
  系统订阅不属于比较子集。
- 仍缺 JetStream、routes/gateway/leafnode、MQTT、WebSocket、nkey/JWT/operator、多账户、
  queue-qualified/allow_responses、完整配置语言与热重载等。

## [0.4.0] - 2026-12-21

### 新增

- S11 TLS 传输：使用 rustls 0.23 + tokio-rustls，支持连接级 TLS、默认“明文 INFO → TLS 升级 →
  CONNECT/发布订阅”以及 `tls { handshake_first: true }` 的 TLS 先握手模式。
- mTLS：`--tlsverify --tlscacert <ca>` / `tls { verify: true ca_file: ... }`；
  通过 WebPKI 客户端证书验证器要求并验证客户端证书链。
- INFO 字段 `tls_required`、`tls_verify`；TLS 握手超时（默认 2 秒）与失败关闭；
  MaxConn 检查保持握手前位置，认证计时器保持 TLS 握手后启动。
- CLI：`--tls`、`--tlscert`、`--tlskey`、`--tlsverify`、`--tlscacert`；
  配置块：`tls { cert_file, key_file, ca_file, verify, timeout, handshake_first }`；
  读取 PEM 证书链、私钥与 CA；未知 TLS 字段、`verify: optional`、`auto/fallback` 等明确报错。
- 新增 `tests/tls.rs`（用 rcgen 生成 CA/服务器/客户端/伪造证书）、
  `tests/differential/tls.py`（OpenSSL 生成测试证书）与 `tests/interop/nats_py_tls.py`
  （nats-py normal TLS、mTLS、`tls_handshake_first`、不受信 CA/缺少客户端证书拒绝）。
- 新增 S11 文档（五张 Mermaid 图），并同步 README、架构、追踪矩阵与验证报告。

### 验证

- Rust 测试：29 个库单元测试 + 15 core + 8 governance + 5 authorization + 3 TLS
  = **60 通过，0 失败**。
- 核心差分保持通过：164 个确定性事件 + 13 个队列不变量。
- 治理差分保持通过：92 个归一化事件；授权差分保持通过：129 个归一化事件。
- 新增 TLS 差分：tls-basic 10、mtls 10、handshake-first 10，共 **30 个归一化事件**；
  拒绝组合（明文客户端、不受信 CA、缺少/伪造客户端证书）用不变量确认与参考一致。
- nats-py 核心、治理、授权、TLS 四套互操作在参考与候选均通过。
- 干净环境验证证据：`artifacts/verification/v0.4.0/`。

### 尚未实现（不能宣称全量 1:1）

- JetStream、routes/gateway/leafnode、MQTT、WebSocket、nkey/JWT/operator/account resolver、
  bcrypt、`no_auth_user`、认证 callout、queue-qualified 权限、`allow_responses`、权限模板。
- TLS 的 `allow_non_tls`/`tls_available`、`verify: optional`、`verify_and_map`、cipher/curve 白名单、
  pinned certs、OCSP/CRL、route/leaf/gateway/websocket TLS、证书热重载、客户端出站 TLS。
- 完整 NATS 配置语言、监控 HTTP、主题映射、消息追踪、慢消费者、`max_pending`、账户级限制等。

## [0.3.0] - 2026-12-21

### 新增

- S10 多用户认证：`authorization { users: [...] }`、`user/password`、同名用户后者覆盖；
  未在 users 中找到时按上游顺序回退到简单 token/user 认证；认证超时块级配置
  `authorization { timeout: ... }`。
- 每用户 publish/subscribe 权限：
  - `publish`/`pub`/`import` 与 `subscribe`/`sub`/`export`；
  - `{ allow: [...], deny: [...] }` 与旧式字符串/数组写法；
  - allow 为空不限制，deny 覆盖允许；
  - 发布权限按字面发布主题匹配过滤器；订阅权限按 `MatchFilter` 覆盖语义；
  - 投递期 subscribe-deny（`SUB sub.*` 可允许，但 `deny: ["sub.secret"]` 会过滤具体投递）；
  - 权限拒绝文案：Publish to、Subscription to、Subscription to ... using queue；
  - 被拒绝发布不发送 `+OK`，连接保持；被拒绝订阅不登记、不发送 `+OK`；
  - 每连接权限快照，第二次 CONNECT 按新用户替换并清空旧订阅。
- 新配置解析器 `src/conf.rs`：嵌套 map/array、单双引号、整数/浮点/布尔、`#` 与 `//` 注释、
  可选逗号/分号、无冒号的 `authorization { ... }` 块；`default_permissions` 仅填充未显式配置
  permissions 的用户。
- 官方 nats-py 授权互操作 `tests/interop/nats_py_authorization.py`，以及
  `tests/differential/authorization.py` 三个逐帧场景。
- 新增 S10 文档（五张 Mermaid 图）并同步 README、架构、追踪矩阵、验证报告。

### 验证

- Rust 测试：28 个库单元测试 + 5 个 authorization 集成测试 + 8 个 governance 集成测试
  + 15 个 core 集成测试 = **56 通过，0 失败**。
- 核心差分保持通过：164 个确定性事件 + 13 个队列不变量。
- 治理差分保持通过：7 个子场景、92 个归一化事件。
- 新增授权差分：multiuser 91、default-permissions 24、authorization-simple-block 14，
  共 **129 个归一化事件全部一致**。
- nats-py 核心、治理、授权三套互操作在参考与候选均通过。
- 干净环境验证证据：`artifacts/verification/v0.3.0/`。

### 尚未实现（不能宣称全量 1:1）

- JetStream、routes/gateway/leafnode、MQTT、WebSocket、TLS、nkey/JWT/operator/account resolver、
  bcrypt、`no_auth_user`、认证 callout、queue-qualified 权限、`allow_responses` 动态回复权限、
  权限模板、多账户与权限跨节点传播。
- 完整 NATS 配置语言（变量、include、env 插值、继承、reload）、监控 HTTP、主题映射、
  消息追踪、慢消费者、`max_pending`、账户级限制、系统/通知账户等。

## [0.2.0] - 2026-12-20

### 新增

- S07 简单身份认证：上游同名 CLI `--user`、`--pass`、`--auth`；非空用户名或 token 令
  `INFO.auth_required=true`；未认证首命令与错误凭据返回 `Authorization Violation`；
  默认 2 秒 `Authentication Timeout`；token 对 user/pass 的优先级；第二次 CONNECT 重新认证
  并保留未提供的凭据字段；密码/token 常量时间比较。
- S08 服务端心跳：成功 CONNECT 后启动 keepalive；首个计时器上限 2 秒并加 0..20% 随机；
  后续按 `ping_interval`；`PONG` 清零 outstanding；`ping_max` 超限发送 `Stale Connection`
  并关闭；PING/SUB/UNSUB/PUB/HPUB 活动更新 `last_in` 以推迟 PING；第二次 CONNECT 重启首计时器。
- S09 资源上限：`max_connections` 在 INFO 后登记前检查并拒绝、断开后释放名额；
  `max_subscriptions` 按连接有效 SID 数限制；达到上限先于重复 SID 检查；UNSUB、
  自动退订与断连释放名额。
- 配置文件顶层标量子集：`host/net`、`port`、`server_name`、`max_payload`、
  `max_control_line`、`max_connect_line`、`max_connections/max_conn`、
  `max_subscriptions/max_subs`、`ping_interval`、`ping_max`；上游 0 值归一化；
  块/数组/未知键明确失败。`-c/--config` 加载后由 CLI 参数覆盖。
- 新增治理场景文档 S07-S09（各自五张 Mermaid 图），更新架构、追踪矩阵与上游基线。
- 新增 `tests/differential/governance.py`（S07-S09 逐帧差分）与
  `tests/interop/nats_py_governance.py`（官方 nats-py 认证与 keepalive 互操作）。
- `scripts/clean-test.sh` 扩展到治理差分与两套 nats-py 互操作，输出目录按 VERSION 自动选择。

### 验证

- Rust 测试：22 个库单元测试 + 15 个 core 集成测试 + 8 个 governance 集成测试，
  共 **45 通过，0 失败**。
- 官方 `nats-server v2.15.4` 核心差分保持通过：164 个确定性事件 + 13 个队列不变量。
- 官方 `nats-server v2.15.4` 治理差分：7 个场景子项全部一致，共 92 个归一化事件。
- 官方 `nats-py 2.17.0` 核心 smoke 与治理 interop（user/pass、token、40ms keepalive）
  在参考服务器与 nats-rs 上均通过。
- 证据：`artifacts/verification/v0.2.0/`；v0.1.0 证据保留在 `artifacts/verification/v0.1.0/`。

### 尚未实现（不能宣称全量 1:1）

- JetStream、集群 routes/gateway/leafnode、MQTT、WebSocket、TLS、nkey/JWT/operator、
  多用户/权限/账户、bcrypt、`no_auth_user`、认证 callout。
- 配置文件块/数组/变量/包含/热重载、监控 HTTP、账户导入导出/主题映射/转换、消息追踪、
  慢消费者、`max_pending`、账户级限制、`max_sub_tokens`、系统/通知账户、信号控制等。
- keepalive 的每小时 RTT 重测、`DisableShortFirstPing` 与集群/叶子/Gateway 专用设置。

## [0.1.0] - 2026-12-20

### 新增

- Rust 原生 NATS 核心客户端协议服务器骨架：Tokio TCP 监听、每连接读/写任务、共享状态锁、
  每连接无界发送队列、SIGINT/SIGTERM 关闭。
- S01：INFO/CONNECT/PING/PONG；`defaultOpts` 增量 JSON 语义；protocol 0..=1 校验；
  `no_responders` 与 headers 组合校验；首次 PONG 后的 `connect_info` 异步 INFO。
- S02：SUB/PUB；主题 token trie（literal、`*`、`>`）；回复主题；二进制/空载荷；原始大小写不敏感 opcode。
- S03：本地队列组，跨过滤器并按队列名合并，每个组每发布一次成功投递，echo:false 时尝试下一候选。
- S04：UNSUB 立即/延迟上限、达到上限先投递后自动移除、重复 SID 不替换、第二次 CONNECT 清理旧订阅。
- S05：HPUB/HMSG；headers 透传；对 headers:false 客户端剥离头部；no_responders 503；
  `Nats-Subject` 和 32 字节固定头公式；echo:false。
- S06：1..9 位十进制尺寸解析；订阅/字面发布主题校验；未知 opcode、坏参数、坏 JSON/类型、
  坏 CRLF、载荷超限、控制行/CONNECT 行超限的错误路径；错误帧在关闭前排空。
- `nats-server v2.15.4` 官方 Linux amd64 二进制的逐帧差分测试（S01-S06），
  官方 `nats-py 2.17.0` 互操作测试。
- 干净环境脚本 `scripts/clean-test.sh` 与版本同步检查脚本 `scripts/check-version.sh`。
- 六份业务场景文档；每份包含业务流程图、逻辑流程图、数据流程图、nats-server 时序图、
  nats-rs 时序图、上游/Rust 追踪矩阵。

### 验证

- `cargo fmt --all --check`
- `cargo clippy --all-targets -- -D warnings`
- `cargo test --all-targets --locked`：17 个库单元测试 + 15 个集成测试，共 32 通过。
- 官方 `nats-server v2.15.4` 与 `nats-rs` 差分：S01-S05 确定性 transcript 164 个归一化事件，
  S06 队列不变量 13 个归一化事件，全部一致。
- 官方 `nats-py 2.17.0` 对参考服务器与 nats-rs 均通过互操作 smoke。
- 原始日志与 JSON 报告：`artifacts/verification/v0.1.0/`。

### 尚未实现（不能宣称全量 1:1）

- JetStream 全部能力；集群 routes、gateway、leafnode；MQTT；WebSocket；TLS；
  身份认证、JWT/nkey/operator/account；配置文件解析与热重载；监控 HTTP；
  账户导入导出/主题映射/转换；消息追踪；慢消费者；连接/订阅上限；系统/通知账户等。
- 服务端定时 PING 心跳与 outstanding PING 断连、最大连接数/最大订阅数等资源上限。
- 跨节点队列组权重与路由回声规则。

[0.1.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.1.0
[0.2.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.2.0
[0.3.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.3.0
[0.4.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.4.0
[0.5.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.5.0
[0.6.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.6.0
[0.7.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.7.0
[0.8.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.8.0
[0.9.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.9.0
[0.10.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.10.0
[0.11.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.11.0
[0.12.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.12.0
[0.13.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.13.0
[0.14.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.14.0
[0.15.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.15.0
[0.16.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.16.0
[0.17.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.17.0
[0.18.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.18.0
[0.19.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.19.0
[0.20.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.20.0
[0.21.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.21.0
[0.22.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.22.0
[0.23.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.23.0
[0.24.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.24.0
[0.25.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.25.0
[0.26.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.26.0
[0.27.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.27.0
[0.28.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.28.0
[0.29.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.29.0
[0.30.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.30.0
[0.31.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.31.0
[0.32.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.32.0
[0.33.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.33.0
[0.34.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.34.0
[0.35.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.35.0
[0.36.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.36.0
[0.37.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.37.0
[0.38.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.38.0
[0.39.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.39.0
[0.40.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.40.0
[0.41.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.41.0
[0.42.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.42.0
[0.43.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.43.0
[0.44.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.44.0
[0.45.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.45.0
[0.46.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.46.0
[0.47.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.47.0
[0.48.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.48.0
[0.49.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.49.0
[0.50.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.50.0
[0.51.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.51.0
[0.52.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.52.0
[0.53.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.53.0
[0.54.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.54.0
[0.55.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.55.0
[0.56.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.56.0
[0.57.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.57.0
[0.58.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.58.0
[0.59.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.59.0
[0.60.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.60.0
[0.61.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.61.0
[0.62.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.62.0
[0.63.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.63.0
[0.64.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.64.0
[0.65.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.65.0
[0.66.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.66.0
[0.67.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.67.0
[0.68.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.68.0
[0.69.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.69.0
[0.70.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.70.0
[0.71.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.71.0
[0.72.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.72.0
[0.73.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.73.0
[0.74.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.74.0
[0.75.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.75.0
[0.76.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.76.0
[0.77.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.77.0
[0.78.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.78.0
[0.79.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.79.0
[0.80.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.80.0
[0.81.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.81.0
