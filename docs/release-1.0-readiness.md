# nats-rs 1.0 release 就绪评估

评估日期：2027-01-02（Asia/Shanghai）
评估基线：`nats-rs v0.595.0`，对照 `nats-server v2.15.4`（提交 `0045630c9d65e23d6173642b071d4c5d78d0de87`）
评估目的：判断是否已达到发布 `v1.0.0` 的门槛；只有达到门槛才进入官方多语言客户端测试、全面重构与性能 A/B 阶段。

## v0.595.0 状态更新：JetStream source 流的初始追赶与实时溯源（S232）

- **缺口与实现**：上游 `trySetupSourceConsumer` 为每个 source 在 origin 上建立内部消费者（`JS_SRC_<hash>`、`DeliverByStartSequence 1` 或 `opt_start_seq`/`opt_start_time`、`Heartbeat=1s`、`FlowControl/Direct/Sourcing`）。每条投递先移除旧 `Nats-Stream-Source`、`Nats-Expected-*`、`Nats-Batch-*`，再 `genHeader(hdr, "Nats-Stream-Source", genSourceHeader(orig, reply, ident))`，头格式为 `<iname0> <seq> <iname1> <iname2> <orig> [<ident>]`；简单 source 为 `<originName> <originSeq> > > <orig> <ident8>`，`ident = getHash(origin.createdTime RFC3339Nano)`（sha256 前 8 字节各对 62 取模映射到 `0-9A-Za-z`）。之后应用 source filter/transform，并以 `processJetStreamMsg(..., 0, 0, ...)` 存入目标流：目标流使用自己的连续本地序号、时间戳为存储时刻；memory store 从头更新 `SourcesState`，`sourcesInfo` 输出 `sources[].seq`。候选此前完全没有 source 运行期复制。实现：`JsStream` 新增运行期 `source_seq`（文件加载/新建为空），`js_stream_source_status` 在 `seq > 0` 时输出；新增 `js_go_hash8`、`js_source_output_subject`（`filter_subject` 或 `subject_transforms` 首个匹配，transform 均不匹配则不投递）、`js_source_header_value`、`js_source_storage_headers`、`js_source_store_message`（目标 `next_seq`、时间=now、`source_seq=originSeq`、limits 修剪、重算 first/last）、`js_source_backfill`（CREATE 中在 mirror 处理后对非 external、无 `consumer`、origin 存在的 source 遍历既有消息并按 `opt_start` 跳过起点前消息）与 `js_propagate_sources`（`js_store_message` 在 mirror 传播后查找引用 origin 的非 external/无 consumer 目标流，逐条复制并用 `js_push_new_messages`/`js_service_pull_waiters_for_stream` 唤醒消费者）。
- **验证**：新增 websocket 官方差分 `stream_source_runtime_backfill_and_live_copy_match_reference_nats_server`（S232，1 normalized event，7 个事件键）：创建 origin S232O 并发布 2 条初始消息（s232o.a one、s232o.b two 带 X-Keep:v）；创建 source 流 S232D（sources:[S232O]）验证初始回填 messages=2/first=1/last=2/sources[0].seq=2；再发布 s232o.a three、s232o.c four 验证实时复制 messages=4/first=1/last=4/sources[0].seq=4；用官方 async-nats `get_raw_message(seq)` 读取 seq1..4，比较 subject/payload/X-Keep 与解析后的 `Nats-Stream-Source` 头（origin、seq、`>`、`>`、orig、ident 存在与 8 字符长度、分段数；动态 ident 归一化）；`state.bytes` 亦一致。修复前 3 个事件键差异（`backfill_state`、`final_state`、`source_messages`），用 v0.594.0 源码重跑重现同样 3 个差异；78 项 stream_（含 S155–S170、S201–S231）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.595.0`（4,830,720 字节）。
- **边界**：仅单机、单账户 `$G`、memory stream、默认 strict；仅验证单个简单 source（同账户、无 external、无 durable consumer、无 filter_subject、无 subject_transforms、无 opt_start_seq/time）的初始回填与后续实时复制；未覆盖 source filter/transform 行为差分、opt_start、多 source/同名多过滤、external/跨账户、durable consumer source、source 删除/保留与目标 limits 交互、多层 source/mirror 链；未实现内部 source consumer 及其在 CONSUMER.LIST/NAMES 的可见性、source `lag` 运行期推进（始终 0）、source `active` 心跳刷新（仍为创建时间近似）、文件恢复 source 运行期、`source_seq` 按 origin 名记录的同一流多 source 冲突、集群/重启与 typed async-nats 完整路径；候选 CREATE 响应前同步回填与参考异步消费者建立的时机差异仍在；mirror/source 目标流 republish/rollup/schedules/TTL/msg-id 去重与 subject delete marker 未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.594.0 状态更新：JetStream mirror active 的运行期心跳刷新（S231）

- **缺口与实现**：上游 `sourceInfo.Active = time.Since(time.Unix(0, last))`，`last == 0` 时为 -1；`mirror.last` 在 `processMirrorMsgs` 启动时写入，并在 mirror deliver subject 的内部订阅回调每次 `queueInbound` 后执行 `mirror.last.Store(now)`。mirror consumer 配置 `Heartbeat = sourceHealthHB = 1s`，空闲心跳控制消息也走同一回调，因此健康 mirror 空闲时 `active` 持续小于约 1 秒，消息到达时重置到接近 0，之后心跳继续每秒刷新。候选 S226 起把 `active` 近似为距 mirror 流创建时间，运行期收到消息也不重置，空闲 1.3 秒后 `active` 已超过 1 秒。修复：`JsStream` 新增运行期字段 `mirror_last_active` 与 `mirror_activity_origin`（文件加载/新建初始化为 None）；STREAM.CREATE 在非 external mirror 且 origin 存在、完成 `js_mirror_backfill` 后把两者设为当前时刻（模拟内部 consumer setup）；`js_propagate_mirrors` 在 `js_mirror_copy_message` 成功复制后以当前时刻更新 `mirror_last_active`（不改变心跳相位 origin）；新增 `js_mirror_active_ns`，两者存在时返回 `min(距 last_active 纳秒数, 距 activity_origin 纳秒数 % 1_000_000_000)`，否则 -1；`js_stream_source_status` 增加 mirror 标志，mirror 使用该值，sources 仍保留创建时间近似。消息序号、limits、lag、消费者唤醒与其他 API 不变。
- **验证**：新增 websocket 官方差分 `stream_mirror_active_resets_on_message_matches_reference_nats_server`（S231，1 normalized event，6 个事件键）：创建 origin S231O 与 mirror S231M，空闲 1300ms 读取 `before_state`；发布 `s231o.one` 并轮询 mirror messages=1 后读取 `after_state`；再空闲 1200ms 读取 `idle_after_state`；比较 `active_over_1s`、`active_is_integer`、`active_non_negative`、messages、mirror name、lag 及创建/发布结果。参考实测 active 约 174ms/0.5ms/216ms，三个时点 `active_over_1s` 均 false；候选修复前约 1.3s/1.3s+/2.5s 均 true。修复前 3 个事件键差异（before_state、after_state、idle_after_state），用 v0.593.0 源码重跑重现同样 3 个差异；77 项 stream_（含 S155–S170、S201–S230）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.594.0`（4,812,288 字节）。
- **托管CI**：`main` run 53281265416、标签 `v0.594.0` run 53281272132 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream、默认 strict、同账户无 external mirror；仅验证健康 mirror 在空闲 1.3 秒、一条消息后、再空闲 1.2 秒三个时点的 `active` 是否小于 1 秒与消息/状态摘要；未覆盖亚秒级心跳相位精确性、心跳缺失/停滞/消费者重试、多条消息与高频率发布、mirror opt_start 起点后的首次活动、source 的 `active` 运行期刷新（仍为创建时间近似）、文件加载后的 mirror active 恢复、外部 mirror、内部 mirror consumer 可见性、mirror 流 interest retention、mirror direct、alternates、file store、集群/重启与 typed async-nats 完整路径；mirror 目标流 republish/rollup/schedules/TTL/msg-id 去重与 `Nats-Expected-*`/`Nats-Batch-*` 头未覆盖；候选 CREATE 响应前同步追赶与参考异步消费者建立的时机差异仍在；`active` 为动态时长，测试用 <1 秒布尔归一化而非精确纳秒比较；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.593.0 状态更新：JetStream mirror 的 opt_start、多 transform 与 origin 删除空洞（S230）

- **验证目标与实现核对**：本轮为验证增量，**无生产源码改动**（v0.592.0 源码直接通过）。上游 `trySetupMirrorConsumer` 在 mirror 首次建立且状态为空时按 `opt_start_seq`（`DeliverByStartSequence`/`OptStartSeq`）或 `opt_start_time`（`DeliverByStartTime`/`OptStartTime`）选择起点；首条消息的 origin 序号大于 1 时，`processJetStreamMsg(..., sseq-1, ...)` 在空 store 上通过 `Compact(lseq+1)` 调整起始序号，因此 `first_seq` 即首条匹配消息的 origin 序号；origin 删除的消息不投递，后续投递 `sseq` 跳变由 `skipMsgs` 跳过空洞；`subject_transforms` 的全部 `src` 组成内部消费者过滤，命中后按配置顺序首个匹配 transform 重写 subject，后续发布继续同样处理。S229 的 `js_mirror_backfill`/`js_propagate_mirrors` 已覆盖这些语义。
- **验证**：新增 websocket 官方差分 `stream_mirror_opt_start_transforms_deleted_gaps_match_reference_nats_server`（S230，1 normalized event，10 个事件键）：origin S230O 发布 seq1..5 后删除 seq2，创建 S230S（`opt_start_seq=3`）、S230T（`s230o.a.*`→`s230x.a`、`s230o.b.*`→`s230x.b`）、S230U（`opt_start_time`=origin seq3 时间），再发布 seq6 `s230o.b.two`；最终 S230S 存 seq3/4/5/6、S230T 存 seq1→`s230x.a`/seq3→`s230x.b`/seq5→`s230x.a`/seq6→`s230x.b`（seq2 删除、seq4 不匹配）、S230U 存 seq3/4/5/6，三者 messages=4、last_seq=6；首次探针仅 `mirror_creates` 因各自 seq3 动态时间字符串不同而差异，归一化 `opt_start_time` 为非空布尔后零差异；76 项 stream_（含 S155–S170、S201–S229）通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.593.0`（4,811,776 字节）。
- **托管CI**：`main` run 53276261214、标签 `v0.593.0` run 53276267268 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream、默认 strict、同账户无 external mirror；仅验证 `opt_start_seq=3`、`opt_start_time` 等于既有 seq3 时间、两个互不重叠的具体目标 transform、单个 origin 删除空洞（seq2）与追赶后一条实时消息；未覆盖 `opt_start_seq` 超过 last_seq、`opt_start_time` 位于两条消息之间/未来/精度边界、通配符映射函数（`$1`、`split`、`slice` 等）、重叠 transform 优先级、多个 origin 删除/尾部删除、已被 mirror 复制的 origin 消息在 origin 删除后的 mirror 行为、`max_msgs_per_subject`/`max_bytes`、source 运行期溯源、内部 mirror consumer 可见性、mirror 流 interest retention、mirror direct、alternates、external、file store、集群/重启与 typed async-nats 完整路径；mirror 目标流 republish/rollup/schedules/TTL/msg-id 去重与 `Nats-Expected-*`/`Nats-Batch-*` 头未覆盖；候选 CREATE 响应前同步追赶与参考异步消费者建立的时机差异仍在；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.592.0 状态更新：JetStream mirror 的 filter、subject_transforms、limits 与链式复制（S229）

- **缺口与实现**：上游 `processInboundMirrorMsg` 以 `processJetStreamMsg(subj, _EMPTY_, hdr, msg, sseq-1, ts, ...)` 存储，期望 last sequence 为 origin `sseq-1`，因此 mirror 消息序号对齐 origin 序列；消费者过滤或 origin 删除形成的空洞由 `skipMsgs` 跳过，`state.messages` 可小于 `last_seq-first_seq+1`。`trySetupMirrorConsumer` 在无显式 filter 且存在 subject_transforms 时用 transform 源作为内部消费者 filter，只有匹配某 transform 源的消息才进入 mirror；transform 循环首个匹配替换 subject。候选 S227/S228 用连续本地序号存储，并对 transform mirror 复制所有消息（仅变换匹配者）。修复：`js_mirror_backfill` 改为以 origin `message.seq` 存储，transform 非空时至少一个匹配否则跳过，limits 修剪后从剩余消息重算首末；`js_mirror_copy_message` 新增 `origin_seq`，`origin_seq < next_seq` 忽略，transform 非空无匹配返回 None，以 `origin_seq` 存储并令 `next_seq = origin_seq + 1`，更新 `last_seq`/`last_ts`、limits 修剪并重算首末；`js_propagate_mirrors` 与 `JsMirrorQueueItem` 携带 `seq`，`js_store_message` 传入自身存储序号，链式 mirror 以同序号继续传播。
- **验证**：新增 websocket 官方差分 `stream_mirror_filter_transform_limits_and_chain_match_reference_nats_server`（S229，1 normalized event，11 个事件键）：origin S229O 创建 filter `s229o.f.>` 的 S229F、transform `s229o.t.*`→`s229t.out` 的 S229T、`max_msgs=2` 的 S229L 与普通 mirror S229C1；发布 5 条后创建 mirror S229C2（mirror S229C1）验证初始回填 5 条，再发布第 6 条验证链式实时复制；最终 F 4 条（seq1,3,5,6）、T 仅 seq4 变换为 `s229t.out`、L seq5,6、C1/C2 各 6 条，MSG.GET 内容与 state 均与参考一致。修复前 3 个事件键差异（filter_messages、transform_messages、final_states），用 v0.591.0 源码重跑重现同样 3 个差异；75 项 stream_（含 S155–S170、S201–S228）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.592.0`（4,811,776 字节）。
- **托管CI**：`main` run 53271250466、标签 `v0.592.0` run 53271257012 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream、默认 strict、同账户无 external mirror；仅验证单级 filter、单 transform、`max_msgs` 与两级链式 mirror 的回填/实时复制；未覆盖 `opt_start_seq`/`opt_start_time`、多 transform、`max_msgs_per_subject`/`max_bytes` 独立差分、origin 已删除消息形成的空洞、多个 mirror 同时引用同一 origin 的顺序、source 运行期溯源、内部 mirror consumer 可见性、mirror 流 interest retention、mirror direct、alternates、external、file store、集群/重启与 typed async-nats 完整路径；mirror 目标流 republish/rollup/schedules/TTL/msg-id 去重、`Nats-Expected-*`/`Nats-Batch-*` 头与 subject delete marker 未覆盖；候选 CREATE 响应前同步与参考异步消费者建立的时机差异仍在；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.591.0 状态更新：JetStream mirror 后续发布的实时复制（S228）

- **缺口与实现**：上游内部 mirror consumer 在 mirror 创建后持续订阅 origin；每条新消息经 `processInboundMirrorMsg` 校验 delivery sequence、应用 subject transform，并以 `processJetStreamMsg(subj, _EMPTY_, hdr, msg, sseq-1, ts)` 存储到 mirror，保留原 subject/headers/payload 与 origin 时间戳并分配 mirror 本地连续序号，随后更新 lag 并服务 mirror 消费者；链式 mirror 继续复制。候选 S227 只实现创建时初始追赶，之后发布到 origin 的新消息不会进入 mirror。修复：抽取 `js_trim_stream_limits`（max_msgs_per_subject/max_msgs/max_bytes，移除消息时终结 pending），供初始追赶与实时复制共用；新增 `js_mirror_copy_message`（校验目标为非 external mirror 且 name==origin，应用 filter_subject 与首个 subject_transform，以 next_seq 分配本地序号存入副本、更新 last_seq/last_ts、执行 limits 修剪并重算 first_seq/first_ts）；新增 `js_propagate_mirrors`（队列+visited 广度优先，最多 64 项，复制成功后用 `js_push_new_messages` 与 `js_service_pull_waiters_for_stream` 唤醒 mirror 消费者，并把目标流入队支持链式 mirror）；`js_store_message` 成功存储并构造 `JsStoreOutcome` 后调用传播再返回，origin 的 republish/rollup/schedules/dedup/limits 与 interest 提前返回路径不变。
- **验证**：新增 websocket 官方差分 `stream_mirror_live_copy_matches_reference_nats_server`（S228，1 normalized event，6 个事件键）：先创建 origin S228O 与 mirror S228M，再发布 3 条（s228o.a one、s228o.b two 带 X-Keep:v、s228o.a three）；轮询 origin/mirror INFO 至 messages=3，比较 state 与顶层 mirror 对象，并用 STREAM.MSG.GET 读取 mirror seq1..3（移除 time）比较 subject/base64 data/hdrs；修复前 2 个事件键差异（mirror_info、mirror_messages），用 v0.590.0 源码重跑重现同样 2 个差异；74 项 stream_（含 S155–S170、S201–S227）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.591.0`（4,811,264 字节）。
- **托管CI**：`main` run 53266800535、标签 `v0.591.0` run 53266805995 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream、默认 strict、同账户且无 external 的 mirror；仅覆盖 mirror 已存在后通过候选 `js_store_message` 存储的 origin 消息实时复制；未实现 source 运行期溯源、内部 mirror consumer 及其 CONSUMER.LIST/NAMES 可见性、mirror 流 interest retention（候选无内部消费者）、mirror direct、alternates、external 镜像、file store、集群/重启与 typed async-nats 完整路径；filter_subject、subject_transforms、max_msgs/max_bytes 修剪与链式 mirror 传播已实现但未独立差分；mirror 目标流 republish/rollup/schedules/per-message TTL 与 Nats-Msg-Id 去重未覆盖；带 Nats-Expected-*/Nats-Batch-* 头的复制未覆盖；候选 CREATE 响应前同步与参考异步消费者建立的时机差异仍在；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.590.0 状态更新：JetStream mirror 流创建时的初始追赶（S227）

- **缺口与实现**：上游在创建 mirror 流后由 `setupMirrorConsumer` 在 origin 上建立内部消费者（默认 `deliver_policy=all`，或按 mirror 的 `opt_start_seq`/`opt_start_time` 起始），将 origin 已存在的消息逐条复制进 mirror；`processInboundMirrorMsg` 以原 subject、headers、payload 与 origin 时间戳存储并分配目标流本地连续序号。消费者建立异步延迟约 100–200ms，故 CREATE 响应中 mirror 状态可能仍为空。候选此前完全未实现运行期 mirror 复制，origin 已有消息时创建 mirror 后始终为空。修复：新增 `js_mirror_backfill`，在 STREAM.CREATE 构造 `JsStream` 后、生成响应与插入 state 前，仅对 config.mirror 为对象、无 external 且 origin 存在的流遍历 `origin.messages`，按 `opt_start_seq`/`opt_start_time` 过滤、`filter_subject` 匹配、`subject_transforms` 首个匹配用 `js_transform_subject` 变换 subject，复制 data/headers/time 并分配本地连续 seq，支持基础 `max_msgs_per_subject`/`max_msgs`/`max_bytes` 淘汰并重算 first/last seq/ts 与 `next_seq`。
- **验证**：新增 websocket 官方差分 `stream_mirror_initial_backfill_matches_reference_nats_server`（S227，1 normalized event，6 个事件键）：origin `S227O` 发布 3 条（s227o.a one、s227o.b two 带 X-Keep:v、s227o.a three）；origin 有 3 条后创建 memory mirror `S227M`（mirror S227O、无 filter）；轮询 mirror INFO 至 messages=3，比较 state（messages/first_seq/last_seq/bytes）、顶层 mirror 对象与 STREAM.MSG.GET seq1..3 的 subject/base64 data/hdrs；`origin_create/publishes/origin_info/mirror_create` 亦比较。修复前 2 个事件键差异（mirror_info、mirror_messages），用 v0.589.0 源码重跑重现同样 2 个差异；73 项 stream_（含 S155–S170、S201–S226）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.590.0`（4,799,488 字节）。
- **托管CI**：`main` run 53260880384、标签 `v0.590.0` run 53260886858 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream、默认 strict、同账户且无 external 的 mirror、origin 已存在；仅实现 mirror 创建时对既有 origin 消息的初始追赶，未实现后续新发布的实时 mirror 复制、source 初始追赶/运行期溯源、内部 mirror consumer 及其 CONSUMER.LIST/NAMES 可见性、消费者 flow control/重试、mirror direct、alternates、file store、集群/重启与 typed async-nats 完整路径；`opt_start_seq`/`opt_start_time`、filter_subject、subject_transforms 与 max_msgs/max_bytes 行为未在本场景独立差分；候选在 CREATE 响应前同步完成追赶（参考异步完成），测试不比较 mirror CREATE 状态；带 Nats-Expected-*/Nats-Batch-*、subject delete marker、调度或 per-message TTL 的既有消息复制未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.589.0 状态更新：JetStream mirror/sources 顶层运行时状态投影（S226）

- **缺口与实现**：上游 `StreamInfo` 顶层包含 `mirror`（`*StreamSourceInfo`）与 `sources`（`[]*StreamSourceInfo`），STREAM.CREATE/UPDATE/LIST/INFO 都通过 `mset.mirrorInfo()`/`mset.sourcesInfo()` 填充；`sourceInfo` 输出 name、lag、active（未收到活动时 -1，否则距最近活动的纳秒时长）、可选 filter_subject、subject_transforms（`{src,dest}`）、external（`{api,deliver}`）与 error，sources 在持久化 source state 存在时补 seq；普通流按 omitempty 省略。候选 `js_stream_info` 此前只输出 config/state/created/ts 等字段，配置了 mirror/sources 的流完全缺少这两个顶层状态对象。修复：新增 `js_stream_source_active_ns`（由 `stream.created` 计算非负纳秒，解析失败 -1）、`js_stream_source_external`（api/deliver 缺省空串）、`js_stream_source_status`（name、lag=0、active，按存在性输出 filter_subject/subject_transforms/external）；`js_stream_info` 在 mirror 为对象时附加 mirror、config.sources 非空时附加 sources，CREATE（include_created=false）/INFO/UPDATE/LIST 四类响应统一生效，普通流保持省略。
- **验证**：新增 websocket 官方差分 `stream_source_status_matches_reference_nats_server`（S226，1 normalized event，14 个事件键）：创建 origin S226O（无 mirror/sources）、mirror S226M（filter s226o.m.>）、source S226S（filter s226o.s.>）、transform source S226T（s226o.t.*→s226t.out）；各记录 CREATE、轮询 active>=0 后的 INFO、同配置 UPDATE、LIST item 顶层状态摘要；修复前 12 个事件键差异，用 v0.588.0 源码重跑重现同样 12 个差异；72 项 stream_（含 S155–S170、S201–S225）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.589.0`（4,785,152 字节）。
- **托管CI**：`main` run 53256127394、标签 `v0.589.0` run 53256133141 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream、无消息配置型流、默认 strict；仅补齐顶层状态初始投影，未实现运行期 mirror/source 复制/溯源、lag 推进、seq、error 状态、external 实际转发、多 source 顺序、file store、集群/重启与 typed async-nats 完整路径；候选 active 由创建时间近似而非真实消费者 setup/消息活动，lag 固定 0；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.588.0 状态更新：JetStream 限速消费者 burst 的 MaxPayload 回退（S225）

- **缺口与实现**：上游 `consumer.setRateLimit` 计算 burst 的顺序为 stream `MaxMsgSize > 0` → 账户 `mpay > 0` → 服务器 `MaxPayload` → MAX_PAYLOAD_SIZE。候选此前在消费者创建、消费者 rate_limit 更新以及 S224 的 STREAM.UPDATE max_msg_size 刷新中，对非正 stream `max_msg_size` 一律硬编码回退 1,048,576，忽略服务器 `max_payload`。修复：新增 `js_consumer_rate_burst(max_msg_size, max_payload)`（>0 优先，否则 max_payload>0，否则 1,048,576），统一替换消费者创建 `initial_rate_burst`、消费者更新 `current_rate_burst` 与 STREAM.UPDATE `new_rate_burst` 三处计算，并传入 `shared.config.max_payload`。
- **验证**：新增 websocket 官方差分 `stream_update_max_msg_size_max_payload_fallback_matches_reference_nats_server`（S225，1 normalized event，10 个事件键），配置 `max_payload: 512`：A 初始 max_msg_size=1000、暂停 push 限速消费者（8bps）发布 10 条后 UPDATE 省略 max_msg_size（最终 -1），burst 回退 512，2 秒窗口参考 9 条；B UPDATE 显式 max_msg_size=1000，正 max_msg_size 优先，双方 10 条。修复前 1 个事件差异（`a_fetch_count`：参考 9，候选 10），用 v0.587.0 源码重跑重现同样 1 个差异；71 项 `stream_`（含 S155–S170、S201–S224）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.588.0`（4,776,448 字节）。
- **托管CI**：`main` run 53251205266、标签 `v0.588.0` run 53251207945 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置/发布/暂停 push 消费者 API、默认 strict；仅验证 STREAM.UPDATE 将 max_msg_size 变为非正值时的服务器 MaxPayload 回退与正 max_msg_size 优先；未覆盖账户级 mpay、服务器 MaxPayload<=0 的 MAX_PAYLOAD_SIZE 回退、rate_limit=0、多消费者、pull 限速、消费者创建/更新回退的独立差分、long-term token refill、file store、集群/重启、typed async-nats 完整路径与其余 JetStream/P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
## v0.587.0 状态更新：JetStream STREAM.UPDATE max_msg_size 与限速消费者 burst（S224）

- **缺口与实现**：上游 `updateWithAdvisory` 在 `cfg.MaxMsgSize != ocfg.MaxMsgSize` 时遍历全部消费者并调用 `o.setRateLimit(o.cfg.RateLimit)`。`setRateLimit` 对 `rate_limit_bps > 0` 以 stream `MaxMsgSize` 重算 burst（否则账户 mpay/MaxPayload，仍无效则 MAX_PAYLOAD_SIZE），已有 limiter 原地更新 limit/burst 并保留当前 tokens，不重新灌满。候选此前只在消费者创建或其 `rate_limit_bps` 变更时设置 `rate_burst`，STREAM.UPDATE 改 `max_msg_size` 不刷新限速消费者 burst，收紧后仍按旧大 burst 立即投递。修复：UPDATE 提交前比较旧/新 `max_msg_size` 并计算 `new_rate_burst`（`max_msg_size>0` 否则 1MiB）；取得可变 stream 后遍历消费者，仅处理 `config.rate_limit_bps>0`；`rate_tokens` 未初始化时先设为旧 `rate_burst` 并刷新 `rate_last_refill`，再写入 `rate_burst=new_rate_burst`，保留已有 tokens/rate_bps。
- **验证**：新增 websocket 官方差分 `stream_update_max_msg_size_rate_burst_matches_reference_nats_server`（S224，1 normalized event，20 个事件键）：A 初始 max_msg_size=1000 的暂停 push 限速消费者（8bps）发布 6 条后 UPDATE 降到 100，resume 后 2 秒窗口参考仅 1 条（候选旧 burst 为 6 条）；B 初始 100 升到 1000 保留旧 tokens，仍 1 条。修复前 1 个事件差异（`a_fetch_count`），用 v0.586.0 源码重跑重现同样 1 个差异；70 项 `stream_`（含 S155–S170、S201–S223）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.587.0`（4,776,448 字节）。
- **托管CI**：`main` run 53246185213、标签 `v0.587.0` run 53246190199 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置/发布/暂停 push 消费者 API、默认 strict；仅验证 STREAM.UPDATE max_msg_size 对暂停 durable push 限速消费者的 burst 刷新与 tokens 保留；未覆盖 rate_limit=0、多消费者、pull 限速（上游禁止）、消费者自身 rate_limit 更新、长期补充速率、账户 mpay/MaxPayload 回退、file store、集群/重启、typed async-nats 完整路径与其余 JetStream/P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
## v0.586.0 状态更新：JetStream STREAM.UPDATE 切到 interest 后的消费者 ACK floor 清理（S223）

- **缺口与实现**：上游 `updateWithAdvisory` 在 retention 从非 interest 切到 `interest` 且存在消费者时，不执行 S222 的无消费者 `Compact`，而是对每个 consumer 更新 retention 后调用 `checkStateForInterestStream(&ss)`。该方法按 consumer ack floor、delivered/pending 状态与 filters 同步兴趣状态；interest retention 下 ack floor 内匹配 filter 的消息会通过 `mset.ackMsg` 按兴趣语义移除，pending/未 ACK 消息不删除。候选此前只在后续 ACK 路径调用 `js_remove_interest_message_if_acked`，切换时已 ACK 历史消息仍保留。修复：把原 interest 清理逻辑抽取为 `js_prune_interest_messages(stream)`——对每个匹配 subject 的消费者要求 `ack_floor_stream_seq >= seq` 或（`delivered_stream_seq >= seq` 且 pending 不含 seq）全部满足才移除，随后重算 first_seq/first_ts；原 ACK 路径仍调用该 helper；UPDATE 在 S222 的 `compact_interest_messages` 分支之后，若未执行无消费者 Compact 且 `retention_changed_to_interest` 为真，调用该 helper。
- **验证**：新增 websocket 官方差分 `stream_update_interest_ack_floor_matches_reference_nats_server`（S223，1 normalized event，26 个事件键）：S223A limits 流发布 3 条、fetch 并 ACK seq1 后切 interest，响应与 INFO 显示 messages=2、first_seq=2、last_seq=3；S223B 有消费者但无 ACK，保持 3 条；S223C 有消费者且 seq1 已投递但 pending 未 ACK，保持 3 条。修复前 2 个事件差异（`a_update_interest`、`a_info_after`），用 v0.585.0 源码重跑重现同样 2 个差异；69 项 `stream_`（含 S155–S170、S201–S222）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.586.0`（4,776,448 字节）。
- **托管CI**：`main` run 53239161058、标签 `v0.586.0` run 53239169380 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置/发布/单消费者 API、默认 strict；仅验证 limits→interest 时单个 durable pull consumer 的已 ACK 清理、无 ACK 保留、pending 保留；未覆盖多消费者/过滤器组合并集、workqueue、完整 `checkStateForInterestStream` 的 ack 重试/多重 pending/定时重投递、file store 持久化、消费者完整状态迁移、cluster、重启恢复、typed async-nats 完整路径与其余 JetStream/P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
## v0.585.0 状态更新：JetStream STREAM.UPDATE retention 切换与无消费者清空（S222）

- **缺口与实现**：上游 `updateWithAdvisory` 在 `ocfg.Retention != cfg.Retention` 时，若新 retention 为 `interest`、当前流无消费者且 `state.Msgs > 0`，调用 `store.Compact(lastSeq+1)`；`memStore.compact` 在 seq 超过 LastSeq 时将消息清零、FirstSeq=seq、FirstTime 置零并保留 LastSeq。存在消费者时不执行该清空，而是更新各 consumer 的 retention 并检查兴趣状态；interest→limits 不触发清空。候选此前只保存新 retention 配置，历史消息与 FirstSeq 不变，UPDATE 响应及后续 INFO 的 state 错误。修复：在 retention 解析处计算拥有的布尔 `retention_changed_to_interest`；UPDATE 全部校验与资源限额检查后，统计 `consumers.is_empty() && !messages.is_empty()`；取得可变 stream 后如为真执行 `messages.clear(); first_seq=last_seq+1; first_ts=None`，保持 `last_seq/last_ts`，再写入 subjects/config。其余 UPDATE 校验路径不变。
- **验证**：新增 websocket 官方差分 `stream_update_retention_transition_matches_reference_nats_server`（S222，1 normalized event，20 个事件键）：S222A limits 流发布 seq1/2 后 UPDATE 为 interest → 响应与 INFO 的 messages=0、first_seq=3、last_seq=2、FirstTime 零；S222B limits 流有 durable pull 消费者时 UPDATE 为 interest，messages 保持 2；S222C interest 流有消费者，UPDATE 为 limits，messages 保持 2。修复前 2 个事件差异（`a_update_interest`、`a_info_after`），用 v0.584.0 源码重跑重现同样 2 个差异；68 项 `stream_`（含 S155–S170、S201–S221）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.585.0`（4,775,936 字节）。
- **托管CI**：`main` run 53233155931、标签 `v0.585.0` run 53233162608 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置与发布 API、默认 strict；仅验证 limits→interest 无消费者清空、有消费者保留、interest→limits 保留；未覆盖 file Compact 持久化、清空后的 dedup/消费者兴趣状态完整重建、有消费者时 `checkStateForInterestStream` 的完整 ACK/redelivery 状态、多消费者/过滤器组合、集群复制与重启恢复、typed async-nats 完整路径、cluster/leaf/gateway；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
## v0.584.0 状态更新：JetStream STREAM.CREATE/UPDATE 显式内存与存储资源限额（S221）

- **缺口与实现**：上游在 CREATE 的 `jsa.addStream` 与 UPDATE 的 `configUpdateCheckLocked` 中执行 `checkAllLimits` → `checkBytesLimits`，按 `js.config.MaxMemory/MaxStore`（显式 `jetstream.max_memory_store/max_file_store`）与 `js.memReserved/storeReserved`（现有流正 `max_bytes` 之和）检查服务器预留；CREATE 的 `addBytes=cfg.MaxBytes` 在负值时按 1 字节（省略 max_bytes 的 -1 在边界按 1），UPDATE 只加 `max(新,0)-max(旧,0)` 的非负差额；超限分别返回 500/10028 `insufficient memory resources available` 与 500/10047 `insufficient storage resources available`，且在保存前返回。候选此前仅投影限额，未执行检查。修复：新增 `js_validate_stream_server_limits(kind, config, streams, replaced, shared)`，按 storage 选择显式限额，使用 `js_reserved_bytes` 与 create/update add_bytes 规则，超限返回对应错误；CREATE 在跨流校验后、插入 JsStream 前调用；UPDATE 在 S218/S219 校验后、提交前调用；失败不创建/不写入。
- **验证**：新增 websocket 官方差分 `stream_create_update_resource_limits_match_reference_nats_server`（S221，1 normalized event，16 个事件键）：配置 memory 100/file 150，覆盖 CREATE 超限、精确补满、省略 max_bytes 按 1 字节、UPDATE 上调差额拒绝与 INFO 不变、同值更新控制。修复前 10 个事件差异（5 个探针与 5 个 INFO/404），用 v0.583.0 源码重跑重现同样 10 个差异；67 项 `stream_`（含 S155–S170、S201–S220）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.584.0`（4,775,936 字节）。
- **托管CI**：`main` run 53226409700、标签 `v0.584.0` run 53226415890 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory/file stream 配置 API、默认 strict；仅显式 `max_memory_store/max_file_store` 的服务器级检查；未配置动态默认容量、账户级/tiered limits、`max_streams`/`max_consumers`/`max_bytes_required`、实际磁盘可用空间/fsync、typed async-nats、cluster/leaf/gateway、消息发布/消费者/重启未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
## v0.583.0 状态更新：JetStream STREAM.UPDATE sources 语义校验（S220）

- **缺口与实现**：上游 `jsStreamUpdateRequest` 的 `checkStreamCfg` 与 `configUpdateCheckLocked` 的 `checkStreamCfgLocked` 均执行 source 内在语义检查：sources 非空且 `allow_msg_schedules=true` → 400/10187；逐 source 检查名称 10141、`composeIName` 重复 10140、filter+transforms 10144、filter/src 非法 subject 10145、`ValidateMapping` 10146、transform 重叠 10147、consumer 配置 10215、`composeCName` 重复 10216。候选 CREATE 的 `js_parse_create` 已调用 `js_validate_stream_source_semantics`，但 UPDATE 只调用 `js_validate_stream_create_config_fields` 做类型校验后合并配置，未调用语义校验，非法 sources 可通过 UPDATE 写入。修复：UPDATE 在合并旧配置、规范化时间戳与对象字段校验后、duplicate_window/schedules 自动归一化前调用同一 `js_validate_stream_source_semantics(kind="stream_update_response")`，错误直接返回且不提交；S218 跨流校验、S219 subjects 重叠、S217 `mirror_direct` 与其他 UPDATE/CREATE 语义不变。
- **验证**：新增 websocket 官方差分 `stream_update_source_semantics_matches_reference_nats_server`（S220，1 normalized event，34 个事件键）：10 个独立 memory 流各测一类非法 source UPDATE（bad name、重复 source、filter+transform、非法 filter、transform 非法 src/dest、transform 重叠、consumer bad name、重复 consumer、sources+schedules），每次拒绝后 INFO 保持旧配置；合法 `S220VALID` source UPDATE 成功。修复前 20 个事件差异（10 个 UPDATE 与 10 个 INFO），用 v0.582.0 源码重跑重现同样 20 个差异；66 项 `stream_`（含 S155–S170、S201–S219）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.583.0`（4,773,888 字节）。
- **托管CI**：`main` run 53221510906、标签 `v0.583.0` run 53221519987 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证 UPDATE source 分支语义；UPDATE 期 mirror 分支、跨账户/cluster、运行期 sourcing/transform、source consumer 实际创建/运行、external 前缀、file 持久化、typed async-nats 完整路径、cluster/leaf/gateway 未覆盖；无消息发布/复制/交付、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
## v0.582.0 状态更新：JetStream STREAM.UPDATE subjects 与已有流重叠校验（S219）

- **缺口与实现**：上游 `updateWithAdvisory` 在 `configUpdateCheck` 与变更后的 consumer limits 检查之后、应用配置之前执行 `jsa.subjectsOverlap(cfg.Subjects, mset)`：遍历同账户其他流（排除当前流自身），对 subjects 两两执行 `SubjectsCollide`，任一重叠返回 400/10065 `subjects overlap with an existing stream`；通过移除 mirror 提升为普通流时同样检查。候选此前只在 STREAM.CREATE 检查已有流 subjects 重叠，UPDATE 未检查，可把当前流 subjects 改为与另一流重叠，或移除 mirror 提升时设置重叠 subjects 并成功写入。修复：新增 `js_stream_subjects_overlap_existing(subjects, streams, exclude)` helper；CREATE 调 `exclude=None` 保持既有 10065；UPDATE 在 S218 共享跨流校验通过、取得可变 stream 前，用最终 config 的 subjects 调 helper 并 `exclude=Some(name)`，重叠返回 `stream_update_response` 400/10065 原文案且不提交；通过后写入 subjects/config。其余 UPDATE 路径与 S218/S217 语义不变。
- **验证**：新增 websocket 官方差分 `stream_update_subject_overlap_matches_reference_nats_server`（S219，1 normalized event，17 个事件键）：S219A/S219B memory 流；UPDATE B subjects 改为 `["s219a.>"]` 或 `["s219b.>","s219a.x"]` 均返回 400/10065 且 INFO 不变；UPDATE B 为自身当前 subjects 成功控制；S219M mirror S219O 移除 mirror 并设置 `["s219a.>"]` 返回 400/10065 且 INFO 保持 mirror；设置 `["s219m.>"]` 合法提升成功。修复前 6 个事件差异（3 个 UPDATE 与 3 个 INFO），用 v0.581.0 源码重跑重现同样 6 个差异；65 项 `stream_`（含 S155–S170、S201–S218）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.582.0`（4,773,888 字节）。
- **托管CI**：`main` run 53216622965、标签 `v0.582.0` run 53216630062 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证同账户其他流 subjects 的精确/子集重叠、自身排除、mirror 移除提升配置；跨账户/cluster `subjectsOverlap`、运行期 mirror consumer 取消/实际镜像复制、sources/file/cluster/leaf/gateway、typed async-nats 完整 StreamConfig 路径未覆盖；无消息发布/复制/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
## v0.581.0 状态更新：JetStream STREAM.UPDATE 跨流校验（S218）

- **缺口与实现**：上游 `jsStreamUpdateRequest` 先对请求配置执行 `checkStreamCfg`，`mset.updatePedantic` → `configUpdateCheckLocked` 再执行 `checkStreamCfgLocked`；因此 UPDATE 同样检查非 external mirror/source 的 `max_msg_size`（10030/10046）、external delivery/api 前缀（10024/10022/10052/10021）与 source/mirror 环（500/10052 `detected cycle`）。候选此前仅 CREATE 调用 `js_validate_stream_cross_stream`，UPDATE 未调用（S217 仅补 `mirror_direct`），可把最大消息大小降到目标之下、加入非法或重叠 external 前缀、闭合 source 环，并在失败前修改配置。修复：共享函数增加 `kind` 参数，CREATE 传 `stream_create_response`、UPDATE 传 `stream_update_response`；UPDATE 以只读旧 stream 完成既有合并、默认化、S201–S217 校验与 `mirror_direct` 归一化，再用最终 config 与 subjects 调用跨流校验；失败直接返回且不提交，成功后重新取得可变 stream 写入 subjects/config。其他 UPDATE 默认化、不可变检查与 CREATE 路径不变。
- **验证**：新增 websocket 官方差分 `stream_update_cross_stream_validation_matches_reference_nats_server`（S218，1 normalized event，23 个事件键）：mirror `max_msg_size` 512 对 origin 1024 → 400/10030、source 512 对 target 1024 → 400/10046、external delivery 通配 → 400/10024、external delivery 与内部 source subjects 重叠 → 400/10022、source 环 → 500/10052 `detected cycle`；每次拒绝后查询 INFO 验证旧配置不变，另有 `max_msg_size=1024` 的合法 mirror 更新控制。修复前 10 个事件差异（5 个 UPDATE 与 5 个 INFO），用 v0.580.0 源码重跑重现同样 10 个差异；64 项 `stream_`（含 S155–S170、S201–S217）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.581.0`（4,773,376 字节）。
- **托管CI**：`main` run 53211751918、标签 `v0.581.0` run 53211759178 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证已存在本地目标流、external delivery 前缀语法/重叠与本地 source 环；update 期 api 前缀/重叠、真实 external 域/账户连接、mirror external、clustered lookup、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway 未覆盖；无消息发布/复制/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
## v0.580.0 状态更新：JetStream STREAM.UPDATE mirror_direct 与 origin allow_direct 归一化（S217）

- **缺口与实现**：上游 `checkStreamCfgLocked` 对非 external mirror 查询同账户 origin：`pedantic && cfg.MirrorDirect != ocfg.AllowDirect` → 400/10157 `pedantic mode: origin stream has direct get set, mirror has it disabled`；随后无条件 `cfg.MirrorDirect = ocfg.AllowDirect`（单机与 clustered lookup 两处）。UPDATE 请求 `mirror_direct` 为 bool（省略为 false）；`configUpdateCheckLocked` 的镜像不可变检查只比较 `Mirror` 对象，不因 `MirrorDirect` 变化拒绝，因此非 pedantic UPDATE 会把 `mirror_direct` 归一化为 origin 当前 `allow_direct`。候选此前 UPDATE 保留旧 `mirror_direct`，不重算也无该 pedantic 校验，省略也不默认。修复：取得可变 stream 前，从请求 `mirror`（非 external 且 `name` 存在）查 origin 得 `update_mirror_direct_expected`；把 `mirror_direct` 加入 UPDATE 省略清除列表并默认 false；存在期望值时按 `update_pedantic` 比较请求值与期望（不一致 400/10157 原文案），通过后写入期望值；mirror 不可变检查与其他 UPDATE 路径及 CREATE 路径不变。
- **验证**：新增 websocket 官方差分 `stream_update_mirror_direct_normalization_matches_reference_nats_server`（S217，1 normalized event）：S217O memory `allow_direct=true` → S217M mirror S217O → INFO `mirror_direct=true`；pedantic 更新 `mirror_direct=true` 成功；S217O `allow_direct=false`；pedantic `mirror_direct=true` → 400/10157；非 pedantic 省略 `mirror_direct` → 成功 false；INFO；S217O `allow_direct=true`；pedantic 省略 `mirror_direct`（请求 false vs origin true）→ 400/10157；非 pedantic 省略 → 成功 true；最终 INFO。修复前 4 个事件差异（`m_nonpedantic_omit_to_false`、`m_pedantic_omit_vs_origin_true`、`m_pedantic_true_vs_origin_false`、`mirror_info_after_false`；其余探针原本匹配），用 v0.579.0 源码重跑重现同样 4 个差异；63 项 `stream_`（含 S155–S170、S201–S216）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.580.0`（4,768,768 字节）。
- **托管CI**：`main` run 53206328089、标签 `v0.580.0` run 53206335149 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证同账户已存在 origin 的 mirror 更新与 mirror_direct 重算；external mirror、origin 不存在、clustered origin lookup、mirror 移除/提升、mirror 改名、source direct、CREATE 路径（S170/S171）、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway 未覆盖；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
## v0.579.0 状态更新：JetStream STREAM.UPDATE 嵌套类型错误的原始字段拼写（S216）

- **缺口与实现**：Go `encoding/json` 的 `UnmarshalTypeError.Field` 保留请求中的原始键拼写，并逐层拼接嵌套路径与数组索引：`placement.Preferred`、`placement.Cluster`、`placement.Tags`、`placement.Tags.0`、`subject_transform.Src/Dest`、`republish.Headers_Only/Src`、`consumer_limits.Max_Ack_Pending/Inactive_Threshold`、`metadata.Num`；错误均为 `400/10025` 且在保存前返回。候选 S214 解码阶段把嵌套已知键规范为小写，validator 错误文案固定使用规范路径，导致混合大小写嵌套类型错误路径不符（metadata 内部键此前因 map 保留原键而匹配）。修复：新增 `js_stream_config_field_path_display(raw_request, path)`——从原始有序请求按大小写不敏感匹配顶层键，再解析顶层原始 JSON 逐层按原始键拼写和数组索引遍历，返回原始显示路径，缺失时回退规范路径；validator 的 metadata/consumer_limits/placement/subject_transform/republish 字段与容器类型错误文案改用显示路径；语义处理仍使用规范键，S212–S215 行为不变。
- **验证**：新增 websocket 官方差分 `stream_update_nested_type_error_spelling_matches_reference_nats_server`（S216，1 normalized event）：S216A 11 个 UPDATE 探针——u01 `placement.Preferred=7`、u02 `placement.Cluster=7`、u03 `placement.Tags="x"`、u04 `placement.Tags=[1]`、u05 `subject_transform.Src=7`、u06 `.Dest=7`、u07 `republish.Headers_Only="yes"`、u08 `.Src=7`、u09 `consumer_limits.Max_Ack_Pending="x"`、u10 `.Inactive_Threshold="x"`、u11 `metadata.Num=1`；final INFO。修复前 10 个事件差异（u01–u10；u11 与 final_info 原本匹配），用 v0.578.0 源码重跑重现同样 10 个差异；62 项 `stream_`（含 S155–S170、S201–S215）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.579.0`（4,766,208 字节）。
- **托管CI**：`main` run 53200882235、标签 `v0.579.0` run 53200889302 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证 placement/subject_transform/republish/consumer_limits/metadata 的嵌套类型错误路径；mirror/sources 嵌套类型错误路径、对象容器顶层类型错误（如 Placement 为字符串）的混合大小写、仅大小写不同的重复键冲突顺序、非 strict 回退、转义/Unicode 键名、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway 未覆盖；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
## v0.578.0 状态更新：JetStream STREAM.UPDATE 非 strict 嵌套未知字段回退（S215）

- **缺口与实现**：上游 `unmarshalRequest` 在 `DisallowUnknownFields` 解码失败且 `jetstream.strict == false` 时回退 `json.Unmarshal`；Go 标准解码忽略顶层和任意嵌套对象的未知字段，不写入 struct/响应 config，同时仍对已知字段做类型校验与大小写折叠。`metadata` 是 `map[string]string`，任意键合法；`consumer_limits` 的未知键也被跳过。候选 S212 非 strict 只过滤顶层未知键，S214 规范化嵌套已知键但保留未知嵌套键并保存。修复：共享解码器顶层只保留允许字段；`js_canonicalize_ascii_keys` 改为只插入允许结构体字段，`js_canonicalize_stream_config_nested`/`js_canonicalize_stream_source` 对 placement/subject_transform/republish/consumer_limits/mirror/sources 及 subject_transforms/external/consumer 子对象丢弃未知键；strict 模式仍通过 `js_stream_create_unknown_field(payload)` 扫描原始 payload，因此 400/10025 原始拼写与 S212–S214 行为不变。
- **验证**：新增 websocket 官方差分 `stream_update_nonstrict_nested_unknown_fields_match_reference_nats_server`（S215，1 normalized event）：两台服务 `strict: false`；S215A 8 个 UPDATE 探针——u01 顶层 Unknown_Field、u02 Placement.Cluster+Bogus、u03 Subject_Transform.Src/Dest+Bogus、u04 Republish.Src/Dest+Bogus、u05 Consumer_Limits.Max_Ack_Pending+Bogus、u06 全部嵌套含 Bogus、u07 已知 placement.preferred=7 → 10025、u08 已知 consumer_limits.max_ack_pending="x" → 10025；final INFO。修复前 5 个事件差异（final_info、u02/u03/u04/u06；u01/u05/u07/u08 原本匹配），用 v0.577.0 源码重跑重现同样 5 个差异；61 项 `stream_`（含 S155–S170、S201–S214）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.578.0`（4,764,160 字节）。
- **托管CI**：`main` run 53195419492、标签 `v0.578.0` run 53195429112 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、`strict=false`；未覆盖 mirror/sources 嵌套未知键的非 strict 单独差分（实现中 source 规范化会丢弃未知键）、嵌套类型错误混合大小写原始字段拼写、仅大小写不同重复键冲突顺序、转义/Unicode 键名、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway；严格模式由 S212–S214 覆盖；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
## v0.577.0 状态更新：JetStream STREAM.UPDATE 嵌套对象字段名大小写不敏感（S214）

- **缺口与实现**：Go `encoding/json` 对每个结构体层级做 ASCII 大小写折叠：`Placement.Cluster/Tags/Preferred`、`SubjectTransformConfig.Src/Dest`、`RePublish.Src/Dest/Headers_Only`、`StreamConsumerLimits.Max_Ack_Pending/Inactive_Threshold`，以及 `StreamSource` 的 `Name/Opt_Start_Seq/Opt_Start_Time/Filter_Subject/Subject_Transforms/External/Consumer` 及其子对象均应识别；响应按 JSON 标签小写规范输出。`Placement.Preferred` 非空 → 500/10052 `preferred server not permitted in placement`；`Placement.Tags` 的 `null` 元素 → `""`；consumer_limits 零值省略；SubjectTransform/RePublish 经 `checkStreamCfgLocked` 校验/规范化。候选 S213 只规范化顶层键，嵌套对象大小写混合键被忽略或保留原拼写。修复：新增 `js_canonicalize_ascii_keys`；`js_canonicalize_stream_source` 递归规范化 StreamSource 及 subject_transforms/external/consumer；`js_canonicalize_stream_config_nested` 规范化 placement/subject_transform/republish/consumer_limits/mirror/sources，并在共享解码器顶层规范化后调用；未知键保留原文供 strict 扫描，非 strict 过滤场景保持。
- **验证**：新增 websocket 官方差分 `stream_update_nested_field_case_matches_reference_nats_server`（S214，1 normalized event）：S214A 9 个 UPDATE 探针——u01 `Placement.Cluster="C1"`、u02 `Placement.Tags=["a","b"]`、u03 `Placement.Preferred="P1"` → 500/10052、u04 `Subject_Transform.Src/Dest`、u05 `Republish.Src/Dest`、u06 加 `Headers_Only=true`、u07 `Consumer_Limits.Max_Ack_Pending=10/Inactive_Threshold=5s`、u08 `Placement.Tags=[null]` → `[""]`、u09 全部混合嵌套 → 规范 config；final INFO。修复前 10 个事件差异（final_info 及 u01–u09），用 v0.576.0 源码重跑重现同样 10 个差异；60 项 `stream_`（含 S155–S170、S201–S213）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.577.0`（4,764,160 字节）。
- **托管CI**：`main` run 53190283898、标签 `v0.577.0` run 53190291602 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证 placement/subject_transform/republish/consumer_limits 的嵌套键大小写（mirror/sources 规范化已实现但未单独差分）；未覆盖嵌套类型错误的原始字段拼写（如 Placement.Preferred 数字）、仅大小写不同的重复键冲突顺序、非 strict 嵌套未知字段 fallback、转义/Unicode 键名、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
## v0.576.0 状态更新：JetStream STREAM.UPDATE 字段名大小写不敏感与 name 长度边界（S213）

- **缺口与实现**：Go `encoding/json` 对 `StreamConfigRequest` 字段做 ASCII 大小写折叠匹配：`Name`/`Subjects`/`Storage`/`Max_Msgs`/`Max_Consumers`/`Pedantic` 等混合大小写键合法且生效；类型错误 `UnmarshalTypeError.Field` 保留请求原始拼写（`StreamConfigRequest.Name`/`.Pedantic`/`.Subjects`/`.Max_Msgs`）；strict 未知字段保留原键名（`Unknown_Field`）。`checkStreamCfgLocked` 下 name 256 → 500/10052 `stream name is too long, maximum allowed is 255`，255 字符合法但不匹配 → 400/10056，含 `/` → 500/10052 required（单反斜杠）。候选此前仅在未知字段白名单大小写不敏感，实际读取/合并只认小写键，导致混合大小写字段被忽略、类型校验绕过或名称 required 误报。修复：顶层字段白名单改为 `js_stream_config_top_field` 返回规范名（`eq_ignore_ascii_case`），共享请求解码器把已知顶层键规范化、未知键保留原文；新增 `js_stream_config_field_display(raw_request, canonical)` 从原始有序请求恢复显示拼写，用于 name/pedantic 类型错误与共享 validator 的 subjects/标量类型错误；未知字段扫描仍读原始 payload，因此 `Unknown_Field` 原文报错。
- **验证**：新增 websocket 官方差分 `stream_update_case_insensitive_fields_matches_reference_nats_server`（S213，1 normalized event）：S213A 12 个 UPDATE 探针——u01 `Name/Subjects/Storage/Max_Msgs=5/Max_Consumers=3` 成功并生效；u02 `Unknown_Field` → 10025 原文；u03 `Name=7` → `.Name of type string`；u04 `Pedantic="yes"` → `.Pedantic of type bool`；u05 `Subjects="..."` → `.Subjects of type []string`；u06 `Retention="bogus"`/u07 `Storage="bogus"` → can not unmarshal；u08 `Max_Msgs="1"` → `.Max_Msgs of type int64`；u09 Name 256 字符 → 500/10052 too long；u10 Name 255 字符 → 400/10056 mismatch；u11 Name `bad/name` → 500/10052 required；u12 混合大小写 `Pedantic=true`+`Max_Msgs=10` 成功；final INFO。修复前 11 个事件差异（final_info、u01、u03–u10、u12；u02/u11 原本匹配），用 v0.575.0 源码重跑重现同样 11 个差异；59 项 `stream_`（含 S155–S170、S201–S212）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.576.0`（4,760,576 字节）。
- **托管CI**：`main` run 53185196568、标签 `v0.576.0` run 53185205432 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证顶层键大小写不敏感，未覆盖嵌套 placement/transform/republish/mirror/sources 键大小写与错误字段拼写、仅大小写不同的重复键冲突顺序、非 strict 嵌套 fallback、多错误首错顺序、转义/Unicode 键名、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
## v0.575.0 状态更新：JetStream STREAM.UPDATE 请求严格解码与字段类型校验（S212）

- **缺口与实现**：上游 `StreamConfigRequest` 解码使用 `DisallowUnknownFields`，strict 下顶层/嵌套未知字段 → 400/10025 `invalid JSON: json: unknown field "<name>"`；顶层 array/string/number/bool → 10025 `json: cannot unmarshal <kind> into Go value of type server.StreamConfigRequest`；顶层 null 解码为零请求，随后 name 校验 → 500/10052；语法错误带 `at offset`/`unexpected EOF`。Go 标量/枚举/容器/嵌套类型错误按原文案返回 10025（name number→string、max_msgs string→int64、max_consumers 1.5→number 1.5 int、allow_msg_ttl 1→bool、subjects string→[]string、retention/storage bogus→`can not unmarshal`、metadata 值 number→map[string]string、consumer_limits string→server.StreamConsumerLimits、placement.preferred number→string、republish.headers_only string→bool；strict consumer_limits.bogus → unknown field）。JSON null 标量是零值（max_msgs:null→-1），`discard:"NEW"` 归一化 `new`，`persist_mode:"default"`/空省略。name 类型错误 10025，缺失/非法 500/10052，合法但不匹配 400/10056，>255 500/10052。候选 UPDATE 此前用通用 `serde_json::Value`：未知键并入 config、错误类型接受或误报、name 类型/不匹配错误码不符、顶层/语法错误返回 10003、name required 文案反斜杠多转义。修复：泛化 `js_decode_stream_config_request_for_kind(kind,payload,strict)`（CREATE 包装保持原行为），UPDATE 使用 `stream_update_response`；strict 调 `js_stream_create_unknown_field`，非 strict 过滤顶层未知键；先校验 name/pedantic 类型，再复用 `js_validate_stream_create_config_fields` 的标量/枚举/metadata/limits/placement/transform/republish/mirror/sources 类型校验与 null/discard/persist 归一化；随后 name 资产名/255/subject 匹配并按上游错误码返回，同时修正 required 文案为单反斜杠。
- **验证**：新增 websocket 官方差分 `stream_update_request_decode_types_matches_reference_nats_server`（S212，1 normalized event）：S212A 22 个 UPDATE 探针——u01 unknown_field、u02 placement.bogus、u03 name number、u04 name mismatch、u05 pedantic string、u06 max_msgs string、u07 max_consumers 1.5、u08 allow_msg_ttl number、u09 subjects string、u10 retention bogus、u11 storage bogus、u12 metadata.num number、u13 consumer_limits string、u14 placement.preferred number、u15 republish.headers_only string、u16 consumer_limits.bogus、u17 max_msgs null、u18 discard NEW、u19 persist_mode default、u20 语法错误、u21 顶层 array、u22 顶层 null 与 final INFO。修复前 23 个事件差异（22 探针 + final_info），用 v0.574.0 源码重跑重现同样 23 个差异；58 项 `stream_`（含 S155–S170、S201–S211）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.575.0`（4,753,408 字节）。
- **托管CI**：`main` run 53179779590、标签 `v0.575.0` run 53179786854 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API、默认 strict；未验证非 strict 嵌套未知键 fallback、重复键/大小写字段名、多错误首错顺序、名称超 255 的新文案、JSON 数字字面量细节、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
## v0.574.0 状态更新：JetStream STREAM.CREATE first_seq 初始序列与 UPDATE 配置归一化（S211）

- **缺口与实现**：上游 `StreamConfig.FirstSeq`（`uint64`，`omitempty`）在 CREATE 时对空 store 执行 `first_seq=N>0` 的 purge 初始化：`first=N`、`last=N-1`、`next=N`，首条发布从 N 开始；显式/缺省 0 时 config 省略该键、默认从 1 开始；UPDATE 只替换配置，不把新 first_seq 应用到已有 store，显式/省略 0 后 config 省略而 state 与后续序号不变；mirror `N>0` 返回 `400/10143`（S170 已覆盖）。候选 Create 固定 state 为 0/0/1，显式 0 保留在 config，UPDATE 保留旧 first_seq。修复：`js_parse_create` 返回前移除 null/0 first_seq；STREAM.CREATE handler 读取最终 N>0 设置 `JsStream.first_seq=N`、`last_seq=N-1`、`next_seq=N`（memory 与 file 共用，file 快照沿用这些字段），否则 0/0/1；UPDATE 将 first_seq 纳入省略时清除的旧可选字段并在合并后移除 null/0，非零仅写 config、不重置 state。
- **验证**：新增 websocket 官方差分 `stream_first_seq_initial_sequence_matches_reference_nats_server`（S211，1 normalized event）：S211A memory first_seq=100 的 CREATE/INFO、发布 one/two 的 ack seq=100/101、UPDATE 省略后 config 无 first_seq 且 state 仍 100/101、发布 three seq=102、UPDATE 显式 first_seq=500 后 config=500 且 state 仍 100/102、发布 four seq=103 与最终 INFO；S211B 显式 0（config 省略、发布 seq=1）；S211C first_seq=1（state first=1/last=0、发布 seq=1）；S211F file first_seq=50（CREATE/INFO、发布 seq=50/51、state bytes）。修复前 22 个事件差异，用 v0.573.0 源码重跑重现同样 22 个差异；b_pub1/c_pub1/c_info_after 原本匹配；57 项 `stream_`（含 S157/S158/S159/S170/S209/S210）与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.574.0`（4,749,312 字节）。
- **托管CI**：`main` run 53173375726、标签 `v0.574.0` run 53173383593 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory/file stream 配置与发布 API，无真实 file 重启恢复、无消费者/交付、无镜像/源运行期；未覆盖 first_seq 文件快照重启、sources 复制起始、消费者起算点、UPDATE 同时改 first_seq 与 max_age 等字段的首错顺序、字段类型混合错误、cluster/leaf/gateway、typed async-nats 完整 StreamConfig 路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
## v0.573.0 状态更新：JetStream STREAM.UPDATE pedantic TTL/rollup 与 duplicate_window 服务端上限（S210）

- **缺口与实现**：上游 `checkStreamCfgLocked` 在 pedantic 下拒绝 `subject_delete_marker_ttl>0` 缺 `allow_msg_ttl`（500/10052 TTL disabled）、缺 `allow_rollup_hdrs`（500/10052 roll-up disabled）及 `allow_msg_schedules=true` 缺 rollup（500/10052 schedules roll-up disabled）；非 pedantic 自动启用依赖并清 `deny_purge`。服务端 `jetstream.limits.duplicate_window` 使默认 `2m` 先压到 limit：`2m > limit` 且 pedantic → 400/10157 `duplicate window limits are higher than current limits`，否则取 limit；随后 `max_age < maxWindow` 且 pedantic → 400/10157 `duplicate window cannot be bigger than max age`，否则取 max_age；显式/默认窗口 > limit → 500/10052 `duplicates window can not be larger then server limit of 30s`。候选 CREATE/UPDATE 忽略该 limit，UPDATE marker/schedules 无条件自动启用。修复：`js_parse_create` 接收 `max_duplicate_window_ns`，CREATE 仅在无 mirror/sources 且 duplicate 缺省/0 进入默认分支（显式非零不进），建立 limit→max_age 的上游顺序并在验证阶段加入服务端上限；UPDATE 读取同一服务端上限，在缺省/0 默认分支按同序处理并在验证中加入上限错误；UPDATE marker TTL 与 schedules 分支按 pedantic 直接返回 500/10052 原文案，非 pedantic 保持自动归一化。
- **验证**：新增 websocket 官方差分 `stream_update_pedantic_and_duplicate_window_limits_match_reference_nats_server`（S210，1 normalized event）：两台服务 `limits { duplicate_window: "30s" }`；c0 CREATE 显式 60s 非 pedantic → 500/10052 server limit；c1 CREATE 省略 duplicate → 成功且 30s；c2 CREATE pedantic max_age=10s 省略 duplicate → 400/10157 limit 优先于 max_age；S210A 三个 pedantic UPDATE（marker 5s 缺 TTL、再缺 rollup、TTL+rollup 合法）；S210B 两个 pedantic UPDATE（schedules 缺 rollup、schedules+rollup 合法）；S210C 三个 UPDATE（显式 60s 非 pedantic、显式 60s pedantic、省略 duplicate pedantic）与最终 INFO。修复前 13 个事件差异，用 v0.572.1 源码重跑重现同样 13 个差异；u1–u5 显式带 duplicate=30s 隔离 marker/schedules 分支；56 项 `stream_`、S158/S159、S209、jetstream limits 配置回归与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.573.0`（4,748,800 字节）。
- **托管CI**：`main` run 53167699662、标签 `v0.573.0` run 53167709998 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API，无消息、无消费者、无 file 数据写入或重启恢复；未覆盖 mirror/sources 与 limit 组合、marker 与 schedules 同时非法首错、sealed/mirror pedantic、字段类型/非法 JSON 解码、STREAM.UPDATE 其余字段完整替换、运行期 transform/republish、年0/负年份、偏移秒、超纳秒、cluster/leaf/gateway、typed async-nats 完整 StreamConfig 路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
## v0.572.1 状态更新：S115 暂停恢复测试稳定性（无生产变更）

- **补丁原因**：v0.572.0 标签 CI run 53155909368 在既有 `consumer_pause_suppresses_then_resumes_delivery_matches_reference_nats_server` 失败：参考端暂停到期后 60s 内未恢复交付，`pull_later` 为 408、`push_later` 为空，而候选已恢复交付；同一提交 main CI run 53155901656 成功。参考端 `updatePauseState` 的一次性定时器若在墙钟截止前触发，`loopAndGatherMsgs` 仍判定 paused 且不再重设定时器，直到外部新信号。
- **补丁内容**：S115 测试在 150ms 暂停抑制断言后轮询 P1/C1 的 `CONSUMER.INFO` 直到 `paused` 非 true，再向 `s115.in.push`/`s115.in.pull` 各发布一条 wake 消息触发交付循环；保留“暂停期间不交付、到期后 push 与 pull 均恢复交付 pull-one/push-one”的断言；生产代码、协议语义、事件内容与计数不变。
- **验证**：定向连续 3 次通过（每次约 10.7s）；全量仍为 Rust **618 passed / 0 failed**、参考差分 **452 passed / 0 failed，1098 normalized events**、**209 场景 / 1045 图**。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.572.1`（4,747,776 字节）。
- **托管CI**：`main` run 53159482437、标签 `v0.572.1` run 53159490941 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。

## v0.572.0 状态更新：JetStream STREAM.UPDATE pedantic 模式（S209）

- **缺口与实现**：上游 StreamConfigRequest 将顶层 pedantic 与 StreamConfig 分离，以 ncfg.Pedantic 调用 checkStreamCfg；pedantic 下五个限制 <-1 → 400/10157 原文案、缺省 duplicate_window 且 max_age 在 (0,2m) 且无 mirror/sources → 400/10157、republish 空源/implicit republish → 400/10157；候选更新路径此前忽略该标志并把它合并进 config。修复：UPDATE 解析 update_pedantic、合并跳过 pedantic；按上游顺序检查五个限制；在 duplicate_window 默认分支加入 pedantic max_age 检查；对象校验传入 update_pedantic。非 pedantic 路径未改。
- **验证**：新增 websocket 官方差分 `stream_update_pedantic_mode_matches_reference_nats_server`（S209，1 normalized event）：S209A 九个 pedantic UPDATE 探针 u1 合法 max_msgs=10、u2-u6 五个限制 -2、u7 max_age=60s 省略 duplicate_window、u8 republish 空源、u9 implicit republish；修复前 10 个事件差异（u1-u9 UPDATE 与最终 INFO），用 v0.571.0 源码重跑重现同样 10 个差异；11 项 stream_update、3 项 mirror/source、S198、jetstream 20 项、S166/S167/S168 创建回归与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.572.0`（4,747,776 字节）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API，无消息、无消费者、无 file 数据写入或重启恢复；仅实现上述 UPDATE pedantic 子集；未覆盖 pedantic duplicate window 服务器 limit、subject delete marker TTL 与 TTL/rollup 交互、message schedules 与 rollup、sealed pedantic、镜像相关 pedantic、字段类型/非法 JSON 解码、STREAM.UPDATE 其余字段完整替换、运行期 transform/republish、mirror/sources 运行期、年0/负年份、偏移秒、超纳秒、typed async-nats 完整 StreamConfig 路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

## v0.571.0 状态更新：JetStream STREAM.UPDATE 可选对象字段校验（placement/transform/republish）（S208）

- **缺口与实现**：上游 checkStreamCfgLocked 校验 subject_transform 源（400/10155）与映射（400/10156）、republish 目标循环与映射（500/10052）及 placement.preferred（500/10052），并清理空 placement、归一化 republish src/dest；候选创建路径已有这些检查，更新路径缺少。修复：新增 `js_validate_stream_object_fields`（从创建路径复制现有逻辑，创建路径不变），UPDATE 在 S203/S204 默认化与 S207 副本校验后、duplicate_window 默认化前调用，传入最终 subjects 且 pedantic 固定 false；成功路径其它默认化/合并未改。
- **验证**：新增 websocket 官方差分 `stream_update_object_field_validation_matches_reference_nats_server`（S208，1 normalized event）：S208A 七个 UPDATE 探针 p1 placement.preferred、p2 placement={}、p7 placement tags、p3 transform 非法源、p4 transform 非法目标映射、p5 republish 循环、p6 republish 非法映射；修复前 7 个事件差异（p1-p6 UPDATE 与最终 INFO），p7 匹配；用 v0.570.0 源码重跑重现同样 7 个差异；10 项 stream_update、3 项 mirror/source、S198、jetstream 20 项、S166/S167/S168 创建校验回归与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.571.0`（4,746,752 字节）。
- **托管CI**：`main` run 53149350516、标签 `v0.571.0` run 53149357117 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API，无消息发布/交付、无消费者、无 file 数据写入或重启恢复；未覆盖 UPDATE pedantic 语义、placement 运行期、transform/republish 实际消息运行期、mirror/sources 流、字段类型/非法 JSON 解码、服务器级 limit 配置、年0/负年份、偏移秒、超纳秒、typed async-nats 完整 StreamConfig 路径；STREAM.UPDATE 其余字段完整替换未实现；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

## v0.570.0 状态更新：JetStream STREAM.CREATE 与 STREAM.UPDATE 副本数校验（S207）

- **缺口与实现**：上游 checkStreamCfgLocked 默认 num_replicas 0→1，>5→500/10052 `maximum replicas is 5`，<0→400/10133 `replicas count cannot be negative`；单机 addStream 与 configUpdateCheckLocked 拒绝 cfg.Replicas>1→500/10074 `replicas > 1 not supported in non-clustered mode`。候选创建路径已有 >5/<0 检查但缺少单机 >1；更新路径三项均缺。修复：CREATE 在完整校验与 0→1 归一化后新增单机 >1→10074（保持 S161V 等既有错误优先级）；UPDATE 在 S203 默认化后依次加入 >5、<0、>1 三项检查；成功路径其它默认化/合并未改。
- **验证**：新增 websocket 官方差分 `stream_update_replica_validation_matches_reference_nats_server`（S207，1 normalized event）：S207A memory stream 正常创建；CREATE 探针 S207C2(2)、S207CN(-1)、S207C6(6)；UPDATE 探针 num_replicas=2/-1/6；比较错误码/文案与最终 INFO。修复前 5 个事件差异（S207C2_create、三个 UPDATE、S207A_info_after），CN/C6 CREATE 候选原本已匹配；用 v0.569.0 源码重跑重现同样 5 个差异；9 项 stream_update、3 项 mirror/source、S198、jetstream 20 项、S156/S157/S161/S162/S164/S165 创建配置校验回归与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.570.0`（4,737,536 字节）。
- **托管CI**：`main` run 53142350162、标签 `v0.570.0` run 53142357294 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API，无真实集群/复制流创建或运行；未验证集群模式下 replicas>1 的合法路径；未覆盖字段类型/JSON 解码、pedantic 更新、服务器级 max replicas 配置、mirror 流、sources 运行期、年0/负年份、偏移秒、超纳秒、typed async-nats 完整 StreamConfig 路径；STREAM.UPDATE 其余字段完整替换未实现；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

## v0.569.0 状态更新：JetStream STREAM.UPDATE 计数器流特性兼容校验（S206）

- **缺口与实现**：上游 checkStreamCfgLocked 对 allow_msg_counter=true 校验 discard new、AllowMsgTTL、AllowMsgSchedules 与 retention=limits，错误为 500/10052 原文案；候选创建路径已有这些检查，但更新路径只检查 allow_msg_counter 不可变，不兼容更新会被接受。修复：UPDATE 在 counter 不可变检查之前，若 config.allow_msg_counter=true，依次拒绝 discard=new、allow_msg_ttl=true、allow_msg_schedules=true、retention!=limits；成功路径默认化/合并未改。
- **验证**：新增 websocket 官方差分 `stream_update_counter_compatibility_matches_reference_nats_server`（S206，1 normalized event）：创建四个 memory 计数器流 S206A-D；UPDATE 分别携带 discard=new、allow_msg_ttl=true、allow_msg_schedules=true、retention=interest，均与上游一致返回 500/10052 且 INFO 保持原配置。修复前 8 个事件差异（四个 UPDATE 与四个 INFO after），用 v0.568.0 源码重跑重现同样 8 个差异；8 项 stream_update、3 项 mirror/source、S198、jetstream 20 项与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.569.0`（4,737,024 字节）。
- **托管CI**：`main` run 53135666475、标签 `v0.569.0` run 53135672968 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API，无消息、无消费者、无 file 数据写入或重启恢复；仅验证计数器兼容性四个错误探针；未覆盖计数器发布算术/消息状态、allow_msg_counter 设置变更、TTL/schedules 运行期、marker 运行期、mirror 流、pedantic 更新、字段类型/JSON 解码、服务器级 duplicate 限制、sources 运行期、年0/负年份、偏移秒、超纳秒、集群复制、typed async-nats 完整 StreamConfig 路径；STREAM.UPDATE 其余字段完整替换未实现；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

## v0.568.0 状态更新：JetStream STREAM.UPDATE 时间字段边界校验（S205）

- **缺口与实现**：上游 checkStreamCfgLocked 在保存前校验 max_age<0、max_age 非零小于 100ms、duplicate_window<0、duplicate_window>max_age、duplicate_window 0 到 100ms、subject_delete_marker_ttl<0，错误均为 500/10052 原文案且不修改配置；候选此前只保留 duplicate_window>0 且 <100ms 检查，其余非法值被接受并写入。修复：UPDATE 校验块新增 marker TTL 负值分支、max_age 负值与小于 100ms 检查、duplicate_window 负值与大于 max_age 检查，保留原有小于 100ms 检查；S201–S204 的默认化/合并成功路径未改。
- **验证**：新增 websocket 官方差分 `stream_update_invalid_time_windows_match_reference_nats_server`（S205，1 normalized event）：S205A memory stream max_age=5s/duplicate_window=1s；六个非法探针 u1 max_age=-1、u2 max_age=50ms、u3 duplicate_window=-1、u4 max_age=1s+duplicate_window=2s、u5 duplicate_window=50ms、u6 subject_delete_marker_ttl=-1；修复前 6 个事件差异（u1/u2/u3/u4/u6 的 UPDATE 与最终 INFO），u5 原本匹配；用 v0.567.0 源码重跑重现同样 6 个差异；7 项 stream_update、3 项 mirror/source、S198、jetstream 20 项与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.568.0`（4,736,000 字节）。
- **托管CI**：`main` run 53130799827、标签 `v0.568.0` run 53130808209 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API，无消息、无消费者、无 file 数据写入或重启恢复；仅验证上述六个时间探针；未覆盖服务器级 duplicate 限制、pedantic 更新、字段类型/JSON 解码、duplicate_window 恰等于 100ms/等于 max_age 的合法边界、max_age 恰为 100ms、marker TTL 小于 1s 的既有正向校验、marker 运行期语义、mirror 流、sources 运行期、年0/负年份、偏移秒、超纳秒、集群复制、typed async-nats 完整 StreamConfig 路径；STREAM.UPDATE 其余字段完整替换未实现；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

## v0.567.0 状态更新：JetStream STREAM.UPDATE 省略可选与容器配置字段（S204）

- **缺口与实现**：STREAM.UPDATE 解码为完整 StreamConfig，省略的 description、metadata、subject_transform、republish、placement、no_ack、discard_new_per_subject、allow_atomic、allow_batched、subject_delete_marker_ttl 在上游为零值/被移除；候选以旧配置为底合并会保留旧值。修复：UPDATE 合并前从旧配置删除这 10 个可选字段再由请求插入；合并后清理 description 空串、transform/republish/placement null、四个布尔非 true、marker TTL 缺失/null/0；metadata 在新配置上重写 `_nats.level`/`_nats.req.level`/`_nats.ver`；其余字段与校验未改。
- **验证**：新增 websocket 官方差分 `stream_update_omitted_optional_fields_match_reference_nats_server`（S204，1 normalized event）：S204A memory stream 创建时携带 description、自定义 metadata、no_ack、subject_transform、republish、placement tags、discard_new_per_subject、allow_atomic、allow_batched、subject_delete_marker_ttl=2s、allow_msg_ttl；UPDATE 省略这些字段但显式 allow_msg_ttl=true、discard=new、max_msgs=10、max_msgs_per_subject=1；UPDATE 与 INFO 中旧可选字段全部清除，metadata 仅保留 `_nats.req.level`（1）、`_nats.ver`、`_nats.level`。修复前 2 个事件差异，用 v0.566.0 源码重跑重现同样 2 个差异；6 项 stream_update、3 项 mirror/source、S198、jetstream 20 项与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.567.0`（4,735,488 字节）。
- **托管CI**：`main` run 53125782529、标签 `v0.567.0` run 53125789717 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API，无消息、无消费者、无 file 数据写入或重启恢复；未覆盖 placement 空对象与 preferred 错误、transform/republish 非法映射、metadata 非字符串、allow_msg_counter/allow_msg_schedules/persist_mode 更新、first_seq、marker TTL 运行期、mirror 流、pedantic 更新、sources 运行期、年0/负年份、偏移秒、超纳秒、集群复制、typed async-nats 完整 StreamConfig 路径；STREAM.UPDATE 其余字段完整替换未实现；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

## v0.566.0 状态更新：JetStream STREAM.UPDATE 省略基础配置默认值与显式零限制（S203）

- **缺口与实现**：STREAM.UPDATE 把请求解码为完整 StreamConfig，checkStreamCfg 对缺省字段应用创建默认值并归一化零值；候选此前只对齐了 S202 数值限制，storage/retention/discard/compression/num_replicas/allow_direct/allow_rollup_hdrs/consumer_limits/sealed/deny_delete/deny_purge/allow_msg_ttl 仍从旧配置继承。修复：UPDATE 合并前记录这 12 个字段是否存在且非 null；缺失时写入 file/limits/old/1/none/false/{}；5 个整数限制 0 或小于 -1 归一化为 -1；duplicate_window 为 0 时视同缺省，按最终 max_age/mirror/sources 计算默认或移除。显式非零限制、subjects、mirror/sources 与其他字段合并语义未改。
- **验证**：新增 websocket 官方差分 `stream_update_omitted_basic_defaults_match_reference_nats_server`（S203，1 normalized event）：A memory 流省略 storage → 参考 500/10052 storage type 拒绝且 INFO 保持；B memory 流显式 storage 后基础字段重置；C file 流省略 storage（默认 file 与旧值相同）成功并重置；D 显式全 0 限制 → 5 个整数限制 -1、max_age 0、duplicate_window 2m。修复前 8 个事件差异（A/B/C/D 的 UPDATE 与 INFO），用 v0.565.0 源码重跑重现同样 8 个差异；5 项 stream_update、3 项 mirror/source、S198 与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.566.0`（4,733,952 字节）。
- **托管CI**：`main` run 53121006250、标签 `v0.566.0` run 53121013527 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory/file stream 配置 API，无消息、无消费者、无 file 数据写入或重启恢复；未覆盖 mirror 流、mirror_direct 推导、pedantic 更新错误、sources 运行期、年 0/负年份、偏移秒、超纳秒、集群复制、typed async-nats 完整 StreamConfig 路径；description/metadata/subject_transform/republish/placement/no_ack/discard_new_per_subject/allow_msg_counter/allow_msg_schedules/allow_atomic/allow_batched/persist_mode 等字段的省略仍可能被候选合并，未实现完整配置替换；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

## v0.565.0 状态更新：JetStream STREAM.UPDATE 省略数值限制与 duplicate_window 默认（S202）

- **缺口与实现**：STREAM.UPDATE 将请求解码为完整 `StreamConfigRequest`，未提供的数值限制为零值，上游随后归一化为创建默认值；候选以旧配置为底合并，省略 `max_consumers`、`max_msgs`、`max_bytes`、`max_age`、`max_msgs_per_subject`、`max_msg_size`、`duplicate_window` 时保留旧自定义限制。修复：UPDATE 合并前记录这 7 个键是否存在；省略的 6 个数值限制重置为创建默认值（`max_consumers=-1`、`max_msgs=-1`、`max_bytes=-1`、`max_age=0`、`max_msgs_per_subject=-1`、`max_msg_size=-1`）；省略的 `duplicate_window` 在无 mirror 且无 sources 时按最终 `max_age>0 ? min(max_age,120s) : 120s` 计算，存在 mirror/sources 时移除。请求显式提供的限制值保留；其他字段合并逻辑未改。
- **验证**：新增 websocket 官方差分 `stream_update_omitted_limits_match_reference_nats_server`（S202，1 normalized event）：A 省略全部限制 → 全部重置且 duplicate_window=2m；B 仅提供 `max_msgs=3` → 保留 3，其余重置且 duplicate_window=2m；UPDATE 响应与 INFO 一致。修复前 4 个差异（两次 UPDATE 与两次 INFO），临时禁用默认化与 duplicate_window 分支重现同样 4 个差异；4 项 `stream_update`、3 项 mirror/source 回归、S198 与 clippy 通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.565.0`（4,729,856 字节）。
- **托管CI**：`main` run 53115577205、标签 `v0.565.0` run 53115584709 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 `$G`、memory stream、无消息交付、官方 raw STREAM.UPDATE/INFO；只覆盖上述 6 个数值限制与 duplicate_window 的省略默认、以及显式提供 max_msgs 的保留。STREAM.UPDATE 对其他字段（retention/discard/compression/persist_mode/subject_transform/republish 等）仍采用候选字段合并，未实现完整配置替换；运行期 mirror/source 投递、年0/负年份、偏移秒、超纳秒、file 存储、limits 组合、重启、集群复制、typed async-nats 完整 StreamConfig 路径未验证；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

## v0.564.1 状态更新：S115 暂停恢复测试稳定性（无生产变更）

- **补丁原因**：v0.564.0 main CI run 53107585602 在既有 `consumer_pause_suppresses_then_resumes_delivery_matches_reference_nats_server` 失败：参考端 pause 恢复交付未在 pull 15s expires 内出现，`pull_later` 为 408、`push_later` 为空，而候选已恢复交付；同一提交标签 CI run 53107592181 成功。属 15s 窗口内时序抖动。
- **补丁内容**：将 S115 的 `pause_until` 3s→5s、pull `expires` 15s→60s、push/pull later 等待 15s→60s，保留“暂停期间不交付、到期后 push 与 pull 均恢复交付”的断言；生产代码、协议语义、场景数与事件数不变。
- **验证**：定向连续 3 次通过（每次约 10.6s）；全量仍为 Rust **610 passed / 0 failed**、参考差分 **444 passed / 0 failed，1090 normalized events**、**201 场景 / 1005 图**。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.564.1`（4,726,784 字节）。
- **托管CI**：`main` run 53110333865、标签 `v0.564.1` run 53110339798 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。

## v0.564.0 状态更新：JetStream STREAM.UPDATE 省略 subjects/sources 与默认 subjects（S201）

- **缺口与实现**：STREAM.UPDATE 将请求解码为完整 `StreamConfigRequest`，未提供的 subjects/sources 是零值；候选以旧配置为底合并，会保留旧 subjects/sources。修复：UPDATE 检测请求键是否包含 subjects/sources，省略时删除旧值；合并后移除 null/空数组；最终 subjects 为空且无 mirror/sources 时设置 `subjects=[name]`，存在 sources 时保持 subjects 省略。其他字段的合并语义未改。
- **验证**：新增 websocket 官方差分 `stream_update_omitted_subjects_and_sources_match_reference_nats_server`（S201）：A 省略 subjects → `[S201A]`；B 省略 sources → sources 移除且 subjects `[S201B]`；C 显式 `subjects:[]` → `[S201C]`；D sources 存在且省略 subjects → sources 保留、subjects 省略。1 normalized event 与参考 nats-server v2.15.4 一致；修复前 6 个差异（A/B/D 的 UPDATE 与 INFO），禁用省略移除重现同样 6 个差异；3 项 STREAM.UPDATE、3 项 mirror/source 回归与 S198 通过。
- **边界**：仅单机、单账户 `$G`、memory stream、无消息交付、官方 raw STREAM.UPDATE/INFO；只覆盖 subjects/sources 的省略/null/空数组与默认 subjects 交互。STREAM.UPDATE 对其他字段仍采用候选字段合并，未实现完整配置替换；运行期 mirror/source、年 0/负年份、偏移秒、超纳秒、重启/file/limits/集群复制、typed async-nats 完整 StreamConfig 路径未验证；其他 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.564.0`（4,726,784 字节）。

## v0.563.0 状态更新：JetStream STREAM.UPDATE mirror 不可变与提升默认 subjects（S200）

- **缺口与实现**：上游 `configUpdateCheckLocked` 禁止修改/新增非空 mirror（`400/10055 stream mirror configuration can not be updated`），允许 nil mirror 移除提升；候选 UPDATE 无该检查且字段合并会保留省略的旧 mirror。候选移除 mirror 后也未设置普通流默认 subjects。修复：UPDATE 捕获旧 mirror，请求省略 mirror 时删除旧键，`null` 也移除；合并后调用 `js_normalize_stream_source_times`，再判断新 mirror 非空且不等旧值则 400/10055；移除 mirror 后若无 sources 且 subjects 为空，设置 `subjects=[name]`。sources 更新及运行期逻辑未改。
- **验证**：新增 websocket 官方差分 `stream_update_mirror_immutability_matches_reference_nats_server`（S200）：A 改 mirror 名称 → 400/10055、INFO 保留旧 mirror；B 改 mirror 时间 → 400/10055；C 完全相同 mirror → 成功；D 省略 mirror → 成功提升且 subjects 默认 `[S200D]`；E 显式 `mirror:null` → 成功提升且 subjects `[S200E]`；F 普通流新增 mirror → 400/10055；G mirror 时间 `.123000000Z` 等价于旧 `.123Z` → 成功保留规范时间。1 normalized event 与参考 nats-server v2.15.4 一致；修复前 10 个事件差异（A/B/D/E/F 的更新响应与 INFO），仅加入 mirror 检查后 D/E INFO subjects 仍差，禁用默认 subjects 分支重现该 2 个差异；S198、S199 与 3 项 mirror/source 回归通过。
- **边界**：仅单机、单账户 `$G`、memory stream、无消息交付、官方原始 STREAM.UPDATE/INFO；未验证 STREAM.UPDATE 其他字段的完整替换语义、sources 省略清除、镜像/来源运行期投递、年 0/负年份、偏移秒、超纳秒、重启/file/limits/集群复制、typed async-nats 完整 StreamConfig 路径；其他 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.563.0`（4,726,272 字节）。
- **托管CI**：`main` run 53102689562、标签 `v0.563.0` run 53102694799 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。

## v0.562.0 状态更新：JetStream STREAM.UPDATE 对 sources opt_start_time 的 RFC3339Nano 规范化（S199）

- **缺口与实现**：STREAM.UPDATE 请求的 sources `opt_start_time` 经 Go `time.Time` 解码/编码；候选更新路径合并字段后未规范化，UPDATE 响应与 INFO 保留请求原文。修复：在 UPDATE 合并字段后、既有 storage/retention/特性校验前调用 `js_normalize_stream_source_times`；保留偏移、移除小数秒尾随零、零偏移写 `Z`。不改变更新合并语义、校验顺序或运行期投递。
- **验证**：新增 websocket 官方差分 `stream_update_source_time_canonicalization_matches_reference_nats_server`（S199）：初始创建 sources 时间 `.123Z`；三次完整 STREAM.UPDATE 分别使用 `.123000000Z`、`+00:00`、`.120000000+08:00`，UPDATE 响应与后续 INFO 中 sources 应为 `.123Z`、`Z`、`.12+08:00`。1 normalized event 与参考 nats-server v2.15.4 一致；修复前 6 个差异（三次 update 响应与三次 INFO），禁用更新路径规范化调用重现同样 6 个差异；3 项 mirror/source 回归与 S198 通过。
- **边界**：仅单机、单账户 `$G`、memory stream、无消息交付、sources 时间更新；未验证 mirror 不可变规则（上游 400/10055，仍是候选已知未实现差异）、STREAM.UPDATE 完整字段替换语义、源运行期投递、年 0/负年份、偏移秒、超过纳秒精度、重启/file/limits/集群复制、typed async-nats 完整 StreamConfig 路径；其他 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.562.0`（4,724,736 字节）。
- **托管CI**：`main` run 53097301541、标签 `v0.562.0` run 53097307056 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。

## v0.561.0 状态更新：JetStream Stream mirror/sources opt_start_time 的 RFC3339Nano 规范化（S198）

- **缺口与实现**：`StreamSource.OptStartTime` 为 `*time.Time`，Go 按 RFC3339Nano 输出：去小数秒尾随零、零偏移写 `Z`、保留非零偏移。候选此前原样存储字符串，导致 STREAM.INFO 的 mirror/sources 时间与参考不同。修复：`js_parse_create` 解码后调用 `js_normalize_stream_source_times`，对 `config.mirror` 及 `config.sources` 每项应用 `js_canonicalize_stream_source_time`，保留偏移重新格式化；不改变时间点、校验顺序或运行期逻辑。
- **验证**：新增 websocket 官方差分 `stream_source_time_canonicalization_matches_reference_nats_server`（S198）：A mirror `.123000000Z` → `.123Z`；B mirror `+00:00` → `Z`；C mirror `.120000000+08:00` → `.12+08:00`；D sources `.123000000Z` → `.123Z`；E sources `.120000000+08:00` → `.12+08:00`；STREAM.INFO 比较完整 mirror/sources 对象。1 normalized event 与参考 nats-server v2.15.4 一致；修复前 5 个 INFO 事件差异（A–E），禁用规范化调用重现同样 5 个差异；3 项既有 mirror/source 回归通过。
- **边界**：仅单机、单账户 `$G`、memory stream、无消息交付的 mirror/sources 创建与 STREAM.INFO；未验证 STREAM.UPDATE 时间路径、mirror/source 运行期投递语义、年 0/负年份、偏移秒、超过纳秒精度、重启/file/limits/集群复制、typed async-nats 完整 StreamConfig 路径；其他 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.561.0`（4,724,736 字节）。
- **托管CI**：`main` run 53092884468、标签 `v0.561.0` run 53092891387 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。

## v0.560.0 状态更新：JetStream 消费者 opt_start_time 的 RFC3339Nano 规范化（S197）

- **缺口与实现**：Go 将 `opt_start_time` 解码为 `time.Time`，编码时使用 RFC3339Nano：小数秒尾随零移除、零偏移写 `Z`、非零偏移保留；候选此前原样存储字符串，导致 CREATE/INFO/LIST 与参考不同。修复：消费者解析移除 null 后解析 `opt_start_time`，保留偏移重新格式化写回；`pause_until` 继续使用 S196 的 UTC 转换；不改变时间点、起始序列或 metadata。
- **验证**：新增 websocket 官方差分 `consumer_time_canonicalization_matches_reference_nats_server`（S197）：A `2026-01-01T00:00:00.123000000Z` → `2026-01-01T00:00:00.123Z`；B `2026-01-01T00:00:00+00:00` → `2026-01-01T00:00:00Z`；C `2026-01-01T08:00:00.120000000+08:00` → `2026-01-01T08:00:00.12+08:00`；D 以 pause_until 转 UTC 作对照；CREATE/INFO/LIST 的 opt_start_time、pause_until 与 metadata 均一致。1 normalized event 与参考 nats-server v2.15.4 一致；修复前 7 个事件差异（A/B/C 创建与 INFO、LIST），临时禁用规范化写回重现同样 7 个差异；46 项 consumer 相关回归通过。
- **边界**：仅单机、单账户 `$G`、memory stream、durable explicit-ACK pull、无消息交付、官方 async-nats 原始请求；未验证年 0/负年份、偏移秒、超过纳秒精度、更新携带 opt_start_time、by_start_time 与删除/过期组合、暂停自然到期、重启/file/limits/集群复制、typed async-nats 完整 Config 路径；其他 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.560.0`（4,723,712 字节）。
- **托管CI**：`main` run 53088310174、标签 `v0.560.0` run 53088316871 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。

## v0.559.0 状态更新：JetStream 消费者 pause_until 创建时 UTC 归一化（S196）

- **缺口与实现**：上游 `normalizeConsumerConfig` 在 `PauseUntil` 位置非 UTC 时替换为 UTC；候选创建解析保留请求原始偏移，导致 CREATE/INFO/LIST 的 `config.pause_until` 与参考不同。修复：在消费者解析完成 null 清理后，用 RFC3339 解析 `pause_until`，经 `js_time_utc_string` 转为 UTC 写回；保留纳秒精度、截止瞬间、暂停状态与 metadata req.level 计算。
- **验证**：新增 websocket 官方差分 `consumer_pause_utc_normalization_matches_reference_nats_server`（S196）：A `2099-01-01T08:00:00+08:00` → `2099-01-01T00:00:00Z` 且 req.level=1；B `2098-12-31T16:00:00-08:00` → 同一 UTC；C `2099-01-01T08:00:00.123456789+08:00` → `2099-01-01T00:00:00.123456789Z`；CREATE、INFO、LIST 的 pause_until 与仅含 req.level 的 metadata 全部一致。1 normalized event 与参考 nats-server v2.15.4 一致；修复前 7 个事件差异（A/B/C 创建与 INFO、LIST），临时禁用 UTC 写回重现同样 7 个差异；45 项 consumer 相关回归通过。
- **边界**：仅单机、单账户 `$G`、memory stream、durable explicit-ACK pull、无消息交付、官方 async-nats 原始请求；未验证年 0/负年份、超过纳秒精度、暂停自然到期、PAUSE 接口更新、更新请求携带偏移 pause、`opt_start_time` 归一化声明、重启/file/limits/集群复制、typed async-nats 完整 Config 路径；其他 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.559.0`（4,722,688 字节）。
- **托管CI**：`main` run 53084092633、标签 `v0.559.0` run 53084100350 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。

## v0.558.0 状态更新：JetStream 消费者 API level 静态元数据与 pause/update/LIST 投影（S195）

- **缺口与实现**：上游 `setStaticConsumerMetadata` 按特性计算 `config.metadata._nats.req.level`：非零 `pause_until`、任意 priority policy/pinned TTL/priority group → 1；`ack_policy=flow_control` → 4；否则 0。候选此前在创建与启动路径固定写 0，`CONSUMER.LIST` 再次固定 0；PAUSE 接口与更新路径也未维护级别。修复：新增 `js_consumer_required_api_level` 计算有效级别；创建解析写入该值；LIST 从存储 metadata 读取并继续过滤动态字段；PAUSE 更新后重算；消费者更新应用字段后重算并保留已有暂停。
- **验证**：新增 websocket 官方差分 `consumer_api_level_metadata_matches_reference_nats_server`（S195）：A 普通显式 ACK pull 为 0；B 创建时 `pause_until=2099-01-01T00:00:00Z` 为 1；C `priority_policy=overflow` + `priority_groups=["g1"]` 为 1；D `ack_policy=flow_control` push 为 4；E PAUSE 暂停后 INFO 为 1、恢复后为 0；F 暂停后更新保留已有暂停并保持 1；最终 CONSUMER.LIST 对 6 个消费者只比较持久化 `_nats.req.level`。1 normalized event 与参考 nats-server v2.15.4 一致；修复前 10 个事件差异（B/C/D 创建与 INFO、E 暂停后 INFO、F 更新与 INFO、LIST），强制 helper 返回 0 重现同样 10 个差异；44 项 consumer 相关回归通过。
- **边界**：仅单机、单账户 `$G`、memory stream、durable pull（flow_control 为 push）、无消息交付、官方 async-nats 原始请求；未验证带时区偏移的 pause 时间、暂停定时器自然到期后的 metadata、priority 运行期 pin、其他资产类型的 version metadata、动态字段与持久化快照的分离、重启/file/limits/集群复制、typed async-nats 完整 Config 路径；其他 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.558.0`（4,722,176 字节）。
- **托管CI**：`main` run 53079196013、标签 `v0.558.0` run 53079202353 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。

## v0.557.0 状态更新：JetStream 消费者 opt_start_seq/direct/sourcing 零值省略与 action=create 幂等（S194）

- **缺口与实现**：`ConsumerConfig` 的 `opt_start_seq`、`direct`、`sourcing` 均带 `omitempty`，显式 `0`/`false`/JSON `null` 最终应成为零值并从存储及响应省略。候选清理表遗漏三者，导致 `action=create` 的规范化配置判等失败、`action=update` 把 `opt_start_seq:0` 误判为修改不可变开始序列，以及创建/更新/INFO 多出字段。修复：将三者加入既有校验后的 `omitempty` 清理表，按现有规则移除 `null`/0/false；不改变非零 `opt_start_seq`、`direct=true`/`sourcing=true`、校验顺序或默认值。
- **验证**：新增 websocket 官方差分 `consumer_explicit_zero_omitempty_matches_reference_nats_server`（S194）：A 先以 `durable_name=C194A`/`filter_subject=s194.a`/`ack_policy=explicit` 创建，再携带 `opt_start_seq:0`/`direct:false`/`sourcing:false` 执行 `action=create`，参考幂等成功，候选修复前返回 400/10148；同配置 `action=update` 参考成功，候选修复前因开始序列键差异返回 400/10003；B 以三者 `null` 创建 `C194B`，参考接受并省略，候选修复前在创建响应/INFO 保留 null。1 normalized event 与参考 nats-server v2.15.4 一致；修复前 4 个事件差异，禁用三个清理键仍 4 个差异；43 项 consumer 相关 websocket 回归通过。
- **边界**：仅单机、memory stream、durable pull、`ack_policy=explicit`、无消息创建/更新/INFO 与官方 async-nats 原始请求；未验证 `direct=true`/`sourcing=true` 完整运行时、其他不可变字段更新矩阵、`action=create` 携带全部字段 null 的组合、重启/file/limits/集群复制、typed async-nats 完整 Config 路径；其他 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.557.0`（4,719,104 字节）。
- **托管CI**：`main` run 53073350231、标签 `v0.557.0` run 53073358566 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。

## v0.556.0 状态更新：JetStream 消费者空切片、可选字段省略与 FilterSubject 回退（S193）

- **缺口与实现**：上游 `gatherSubjectFilters` 会追加非空 `FilterSubject`；候选 `js_consumer_filter_subjects` 在 `filter_subjects` 键存在（即使空数组/null）时不再查看 `filter_subject`，导致普通消费者匹配全部消息、`last_per_subject` 误报缺少过滤器。`ConsumerConfig` 的 `backoff`、`filter_subjects`、`priority_groups` 与可选字符串/时间指针/零 priority policy 带 `omitempty`，候选此前保留显式空值/null。修复：helper 先收集数组再追加字面量过滤器；校验后移除 null/空切片、空可选字符串、null 时间指针与 `priority_policy:"none"`；其他校验与运行时默认不变。
- **验证**：新增 websocket 官方差分 `consumer_empty_filter_slices_match_reference_nats_server`（S193）：A `filter_subjects:[]` + `filter_subject:"s193a.a"`，初始 pending2，一次 batch2 只拉取 seq1/3（修复前 seq1/2），ACK 后 delivered/ack stream_seq3；B `last_per_subject` 同配置创建成功、初始 delivered/ack 2/2、pending1、拉取/ACK seq3（修复前 400/10094）；C `null`/空 `backoff`、`priority_groups`、`filter_subjects`、空 `description`/`deliver_group`/`sample_freq`、`priority_policy:"none"`、`opt_start_time:null`、`pause_until:null` 在创建与 INFO 中均省略且过滤交付正确。1 normalized event 与参考 nats-server v2.15.4 一致；修复前 10 个事件差异，禁用切片归一化仍 8 个差异；42 项 consumer 相关 websocket 回归通过。
- **边界**：仅单机、memory stream、durable pull、`ack_policy=explicit` 与指定字段；未验证带非空 `deliver_group` 的 push 投递、必填空字符串、消费者更新路径、重启/file/账户与服务器 limits/集群复制、typed async-nats 完整 Config 路径；其他 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.556.0`（4,718,592 字节）。
- **托管CI**：`main` run 53067312417、标签 `v0.556.0` run 53067321046 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。

## v0.555.0 状态更新：JetStream last_per_subject 在 max_msgs_per_subject=1 时的起始序列（S192）

- **缺口与实现**：上游 `selectStartingSeqNo` 对 `DeliverLastPerSubject` 读取 stream `MaxMsgsPer`；若为 1 则视为普通消费者，`sseq=FirstSeq` 且不创建 skip list；否则用 `MultiLastSeqs` 建立 skip list。候选此前始终按 filter 各 subject 最后 seq 构造 skip list，导致 filter 首匹配不在 FirstSeq 时初始 delivered/ack_floor stream_seq 偏大，filter 无匹配时回退 LastSeq。修复：`last_per_subject` 分支读取 `max_msgs_per_subject`（缺省 -1）；为1时返回 `first_seq.max(1)`，保持 skip_list 空、skip_resume=0；其他值保留既有 skip-list 路径。
- **验证**：新增 websocket 官方差分 `consumer_last_per_subject_max_msgs_per_subject_matches_reference_nats_server`（S192A mmp=1、filter `s192a.target` 首匹配 seq2：初始起点 FirstSeq=1，delivered/ack_floor stream_seq=0、pending1（修复前 stream_seq=1）；拉取/ACK 后 1/2，再发布 target2 seq4 可交付；S192B mmp=1、filter 无匹配：初始 0/0、pending0（修复前起点 LastSeq=2），发布 match seq3 后 pending1，拉取/ACK 1/3；S192C mmp=2 对照：仍 skip-list 起点 seq2、初始 stream_seq=1、pending1，拉取/ACK 1/2）；1 normalized event 与官方 nats-server v2.15.4 一致；禁用 mmp==1 分支的敏感性验证出现 a_info_initial、b_info_initial、b_info_pending 差异；41 项 consumer 回归通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.555.0`（4,717,056 字节）。
- **托管CI**：`main` run 53061842504、标签 `v0.555.0` run 53061850265 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 $G、memory stream、durable pull、ack_policy=explicit、单 filter_subject、mmp=1/2；未验证 filter_subjects 数组、删除/过期/purge 后起点、mmp 与其他配置组合、消费者重启、file、集群/复制、typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.554.0 状态更新：JetStream legacy ephemeral consumer 自动命名与配置投影（S191）

- **缺口与实现**：legacy `CONSUMER.CREATE.<stream>` 无名且无 durable/config.name 时，候选此前生成 `ephemeral_{counter}`；上游 `createConsumerName()=getHash(nuid.Next())` 生成 8 字符 base62。候选新增 `js_create_consumer_name()`（随机 22 字符 base62 NUID 形状输入→SHA-256 前 8 字节→8 字符 base62，碰撞重试），并改用该名。上游 `newConsumer` 先复制 `o.cfg=*config` 再在局部 `config.Name` 写入生成名，所以顶层 name 为生成名而 config.name 为空并 omitempty 省略；候选在 `api_legacy_ephemeral && api_consumer_name.is_none() && config.name 空/缺失` 时移除 config.name。
- **验证**：新增 websocket 官方差分 `legacy_ephemeral_consumer_auto_name_matches_reference_nats_server`（S191A 两次 legacy 无名创建：顶层 name 为 8 字符 base62、无 ephemeral_ 前缀、彼此不同、name_present=true、config_name_present=false、name==config.name=false；按生成名 INFO 匹配且 config.name 仍省略）；1 normalized event 与官方 nats-server v2.15.4 一致；改回 ephemeral_N 与强制写回 config.name 的两项敏感性验证均触发 first/second create+info 四个差异；40 项 consumer 回归通过。内部测试适配：`tests/jetstream.rs` 3 处旧的 `starts_with("ephemeral_")` 断言同步改为 8 字符 base62 名称形态断言；20 项 jetstream 集成测试通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.554.0`（4,717,056 字节）。
- **托管CI**：`main` run 53056537613、标签 `v0.554.0` run 53056543946 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅 memory stream、单机单账户 $G、legacy 无名成功路径、默认 pull、ack_policy=explicit、两次创建与 INFO；不比较随机具体字符串；候选 NUID 形状输入不实现上游 NUID counter/prefix；未验证 auto-delete/inactive_threshold、direct ephemeral、显式 config.name 交互、push、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.553.0 状态更新：JetStream 消费者 by_start_time 的 filter 起始序列前推（S190）

- **缺口与实现**：`by_start_time` 分支此前仅取 `GetSeqFromTime`，忽略上游在 `OptStartTime` 之后按 filter 前推起始序列的优化。按 `selectStartingSeqNo` 实现：`nseq=LastSeq`，对每个 filter 取全流最早匹配 seq，仅当 `first >= sseq && first < nseq` 时更新；最终仅在 `nseq > sseq && nseq < LastSeq` 时令 `sseq=nseq`。首匹配为 LastSeq、最早匹配早于 sseq、无匹配或时间在全部之后均不前推；多 filter 取合格最小值。
- **验证**：新增 websocket 官方差分 `consumer_by_start_time_filter_position_matches_reference_nats_server`（S190A 首匹配 seq3/LastSeq4 → 起点3，初始 delivered stream_seq=2、ack_floor stream_seq=2、pending1，修复前 0/0；S190B 首匹配=LastSeq 起点1；S190C filter_subjects=["s190c.a","s190c.b"] 起点2、拉取 a2/b2；S190D 首匹配 seq1 早于时间起点 seq2 不前推、只取 late seq3）；1 normalized event 与官方 nats-server v2.15.4 一致；禁用前推条件的敏感性验证仅 A/C 初始 INFO 差异；39 项 consumer 回归通过。
- **测试稳定性**：并发全量运行曾出现既有 lib 测试 `rate_limit_reserved_message_is_persisted_for_restart` 的 rate reservation 持久化 30s 超时；隔离运行累计 8 次通过（2.45–2.49s）。本轮将该测试的持久化等待窗口由 30s 扩大到 90s，失败文案同步更新；生产逻辑、协议事件与计数不变。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.553.0`（4,715,008 字节）。
- **托管CI**：`main` run 53050968253、标签 `v0.553.0` run 53050975377 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅 memory stream、单机单账户 $G、durable pull、explicit ACK、单个/数组 filter、by_start_time 四个组合；未验证时间精度/时区/闰秒、删除/过期/purge 后的 FilteredState、by_start_sequence 的 filter 组合、ephemeral/push/ack-none/deliver group、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.552.0 状态更新：JetStream 消费者 deliver_policy 起始位置（S189）

- **缺口与实现**：`js_select_starting_sequence` 的 `deliver_policy=last` 在带 filter 且当前无匹配消息时回退到 `last_seq`；上游 `selectStartingSeqNo` 让 `sseq=0` 后钳制到 `FirstSeq`，导致 CONSUMER.INFO 的 delivered/ack_floor stream_seq 相差 1。S189 将回退改为 `first_seq.max(1)`（空流为 1）；`new`、`last_per_subject`、by_start 分支不变。
- **验证**：新增 websocket 官方差分 `consumer_deliver_policies_match_reference_nats_server`（S189A last+filter 无匹配：初始 INFO delivered 0/0、ack_floor 0/0、pending 0，修复前 0/1、0/1；发布 match seq3 后拉取 payload match，ACK 后 delivered 1/3、ack_floor 1/3；S189B last 有匹配只取 seq3 m2；S189C new 仅取新 seq3 new；S189D last_per_subject 按 seq 顺序取 a2/b2）；1 normalized event 与官方 nats-server v2.15.4 一致；恢复 `last_seq` 回退的敏感性验证出现 a_info_initial/a_info_pending 差异；38 项 consumer 回归通过。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.552.0`（4,714,496 字节）。
- **托管CI**：`main` run 53045374864、标签 `v0.552.0` run 53045409551 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 $G、memory stream、durable pull、ack_policy=explicit、单 filter subject/通配符；未验证 ephemeral、push、ack-none、deliver group、filter_subjects 数组、by_start 全边界、删除/过期/purge 后起点、消费者重启、file、集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.551.1 补丁：S115 pause 测试等待窗口

- **问题**：v0.551.0 标签 CI run 53036167628 在既有 `consumer_pause_suppresses_then_resumes_delivery_matches_reference_nats_server` 失败：reference 在 4s 等待内未恢复 push 交付（push_later=null），pull 请求 3s 过期返回 408；v0.551.0 main run 53036158572 成功，本地全量通过。
- **修复**：仅 `tests/websocket.rs` 测试改动：`s115_pause_delivery_scenario` 的 pause_until 1.2s→3s、pull expires 3s→15s、push_later/pull_later 等待 4s→15s。生产代码、事件内容与计数（597/431/1077、188 场景/940 图）不变。
- **验证**：S115 定向连续 5 次通过（6.61s–6.63s）；全量 Rust **597 passed / 0 failed**、参考差分 **431/1077**（official async-nats 428 + raw3）。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.551.1`（4,714,496 字节）。
- **托管CI**：`main` run 53039740090、标签 `v0.551.1` run 53039748510 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅扩大既有测试的 pause 恢复等待与 pull 过期窗口，不改生产代码、协议事件、能力或计数；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.551.0 状态更新：JetStream 消息调度状态的文件快照持久化与重启恢复（S188）

- **实现**：`PersistedFileStream` 新增 `#[serde(default)] schedule_next: Vec<PersistedFileScheduleState>`，每项保存 `subject` 与 `next`（Active 为 RFC3339，Removed 为 null）。保存时仅保留当前仍含 `Nats-Schedule` 消息的 subject 并按 subject 排序；载入恢复为 `JsScheduleState::Active`/`Removed`，旧快照缺字段保持空映射并继续回退扫描。自定义 JSON 快照不读写上游 `sched.db`/`index.db`。
- **验证**：新增 websocket 官方差分 `schedule_state_survives_file_restart_matches_reference_nats_server`（S188A file `@every 8s`：哑消息 seq1/seq2、调度 seq3、首目标 seq4；compact seq3 后 messages=2/first=3/last=4；删除目标 seq4 后 1/3/4；重启后立即/500ms 均 1/3/4；原定 next 生成目标 seq5，最终 2/3/5；S188B `@every 2s` + 取消 seq4：删除取消与 compact 后 1/3/4；重启后立即/500ms/等待 A 下一目标/额外 2500ms 均保持 1/3/4）；1 normalized event 与官方 nats-server v2.15.4 一致；禁用快照载入的敏感性验证出现 a_after_restart/a_after_restart_quiet/b_final_state 差异。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.551.0`（4,714,496 字节）。
- **边界**：仅 file stream、单机单账户 $G、一次重启、@every 8s 与 2s、单流单调度；未验证 cron/@at 重启、目标删除后的重启、取消交错、多调度并发、错过周期、时钟跳变/DST、消费者、source/TTL/rollup、连续重启、集群/复制；候选快照不是上游 filestore 格式，未实现 2 分钟脏索引窗口、强制/延迟写入阈值、THW/inflight；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.550.0 状态更新：JetStream 调度取消状态在取消消息删除后的保留（S187）

- **缺口与实现**：S186 的 `schedule_next` 在普通消息取消时删除映射；删除取消消息后旧调度消息重新成为最后一条，扫描回退会复活调度。S187 将 `JsStream.schedule_next` 改为 `HashMap<String, JsScheduleState>`（`Active(OffsetDateTime)` / `Removed`）：有效调度写 `Active`，普通/无效调度写 `Removed`，目标非 purge 时间戳对 `Nats-Scheduler` 写 `Active`，purge 写 `Removed`；`STREAM.MSG.DELETE` 不修改映射；`js_fire_due_schedules` 遇到 `Removed` 跳过，仅映射缺失时回退最新目标/初始到期；新有效调度覆盖 `Removed`。
- **验证**：新增 websocket 官方差分 `schedule_cancellation_survives_cancelling_message_delete_matches_reference_nats_server`（S187A @every 2s：首目标 seq2 后普通取消 seq3，等待 2500ms 流 messages=2/first=1/last=3；删除 seq3 后再等待 2500ms 仍 messages=2/first=1/last=3，seq1 调度保留；新调度 seq4 触发目标 seq5，最终 messages=4/first=1/last=5；S187B */2 * * * * * 普通取消 seq3 删除前后均 messages=2/first=1/last=3）；1 normalized event 与官方 nats-server v2.15.4 一致；敏感性验证恢复普通消息删除映射后出现 a_after_delete/b_after_delete 与重新激活序号差异。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.550.0`（4,694,528 字节）。
- **托管CI**：`main` run 53028286796、标签 `v0.550.0` run 53028293892 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅单机、单账户 $G、memory stream、单流单调度、@every 2s 与 */2 cron、raw CREATE/STREAM.INFO/MSG.DELETE；`Active`/`Removed` 仅内存、未写入自定义 file snapshot，file/重启/sched.db、首次触发前取消、TTL/PURGE/rollup/limits 删除取消消息、调度消息删除、消费者等未验证；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.549.0 状态更新：JetStream 重复调度状态在目标消息删除后的保留（S186）

- **实现**：`JsStream` 新增内存 `schedule_next: HashMap<scheduler subject, time::OffsetDateTime>`；新增 `js_schedule_initial_next` 在存储调度消息时按 @at 固定时间、@every `round(message time)+duration`、cron `next_after(message time)` 计算首次到期，重复模式早于 now 时从 `round(now)` 重算。`js_store_message` 在消息成功保留后按 `trackMsgSchedule` 语义更新/清除：有效调度写 subject 下一时间；普通/无效调度清除；非 purge 的 `Nats-Schedule-Next` 时间戳更新 `Nats-Scheduler` subject；purge 清除 scheduler 状态。`js_fire_due_schedules` 对重复调度优先使用 `stream.schedule_next[message.subject]`，缺失才回退最新目标/初始到期；`STREAM.MSG.DELETE` 不触碰映射。
- **验证**：新增 websocket 官方差分 `repeating_schedule_state_survives_target_delete_matches_reference_nats_server`（S186：S186A @every 2s 调度 seq1、首目标 seq2（subject s186a.work、payload job、X-Keep every、Nats-Scheduler s186a.jobs、Nats-Schedule-Next=timestamp）；删除 seq2 后 300ms 流 messages=1/first=1/last=2，修复前候选立即补发并出现 a_after_delete 差异；原定下一次到期生成目标 seq3，最终 messages=2/first=1/last=3；S186B `*/2 * * * * *` 同样首目标 seq2 删除后 300ms messages=1/first=1/last=2，下一 cron 目标 seq3，最终 messages=2/first=1/last=3），1 normalized event 与官方一致。临时忽略 `schedule_next` 的敏感性验证立即出现 `a_after_delete`/`b_after_delete` 差异。lib 80、WebSocket 153、总 Rust 595、参考差分 429/1075（official async-nats 426 + raw3）、186 场景/930 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.549.0`（4,695,040 字节）。
- **托管CI**：`main` run 53022564751、标签 `v0.549.0` run 53022573571 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询与 raw STREAM.MSG.DELETE；仅 @every 2s、cron */2 单流单调度；未验证目标被 TTL/PURGE/limits/rollup 删除、调度消息本身删除、多重复调度并发/交错、错过多个周期/长暂停、时钟跳变、DST/非 UTC、半秒/边界取整、极大 duration/溢出、STREAM.UPDATE 切换、消费者、source/TTL/rollup 组合、file 存储/重启/sched.db；`schedule_next` 仅内存未写入自定义 file snapshot，file 重启回退最新目标/初始时间；普通消息取消后若该消息被删除，候选回退路径可能恢复触发（映射已清除）而未修复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.548.0 状态更新：JetStream 消息调度触发、消费者交付与 Purge 状态（S185）

- **范围与实现**：本轮无生产代码改动。S178/S179 的 `js_purge_stream_consumers` 与 S180–S184 调度触发已存在；S185 只新增官方 async-nats 差分验证调度触发与现有消费者 purge/交付路径的集成。
- **验证**：新增 websocket 官方差分 `scheduled_consumer_delivery_and_purge_matches_reference_nats_server`（S185：S185A 无 filter durable pull 从未拉取调度消息，到期前 delivered 0/0、ack_floor 0/0、num_pending 1；到期后流 messages=1/first=2/last=2、INFO delivered 0/1、ack_floor 0/1、num_pending 1，拉取目标 seq2（subject s185a.work、payload job、reply 存在）并 ACK 后 delivered 1/2、ack_floor 1/2、num_pending 0；S185B 无 filter durable push 先交付调度消息 s185b.jobs（reply 与 Nats-Schedule 头存在），到期后交付目标 s185b.work（Nats-Scheduler s185b.jobs、无 Nats-Schedule），INFO delivered 2/2、ack_floor 1/1、num_pending 0、num_ack_pending 1；S185C filter_subjects=["s185c.jobs"] pull 已拉取调度消息 seq1 未 ACK（delivered 1/1、ack_floor 0/0、num_ack_pending 1），到期后 delivered 1/2、ack_floor 1/2、num_ack_pending 0，目标 subject 不匹配 filter；S185D ack_policy=none pull 到期后 delivered 0/1、ack_floor 0/1、num_pending 1，拉取目标后 delivered 1/2、ack_floor 1/2、num_pending 0；S185E max_ack_pending=1 push 先交付调度消息占用唯一槽位，purge 释放槽位后仍交付目标，INFO delivered 2/2、ack_floor 1/1、num_ack_pending 1、max_ack_pending=1），1 normalized event 与官方一致，未发现生产差异。lib 80、WebSocket 152、总 Rust 594、参考差分 428/1074（official async-nats 425 + raw3）、185 场景/925 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.548.0`（4,687,360 字节）。
- **托管CI**：`main` run 53016287565、标签 `v0.548.0` run 53016298859 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw CREATE/CONSUMER.CREATE、官方 async-nats request/pull/ACK、typed get_raw_message、STREAM.INFO/CONSUMER.INFO 轮询；仅 @at、UTC、deliver_policy=all；未验证 last/new/last_per_subject、ephemeral、deliver_group/queue、多消费者、filter 目标-only/部分/通配符 wider、workqueue/interest/headers_only、flow_control、rate_limit、ack_wait/backoff/redelivery/NAK、max_deliver、max_ack_pending 大于 1、真实 waiting pull 并发唤醒、创建时已有调度消息的不同交付策略、重启恢复；调度侧仍受 S180–S184 边界约束；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.547.0 状态更新：JetStream 消息调度 cron 六字段与预定义别名（S184）

- **实现**：新增 `JsCronSchedule` 与 `js_cron_parse`/`js_cron_parse_field`/`js_cron_parse_value`/`js_cron_parse_uint`、`js_cron_add_one_month`/`js_cron_timestamp`/`js_cron_days_in_month`、`JsCronSchedule::next_after`；复刻上游 `cron.go` 的 6 字段（秒/分/时/日/月/星期）、`*`/`?`、逗号、范围、`/step`、`N/step`、月份/星期名称、starBit dom/dow OR/AND、5 年上限与日期归一化。`js_parse_schedule_pattern` 新增 `Cron` 并映射 `@yearly`/`@annually`/`@monthly`/`@weekly`/`@daily`/`@midnight`/`@hourly`；cron 允许无时区或 UTC 时区头，`@at`/`@every` 仍拒绝时区；发布校验用 `next_after(now)` 检查可达性，允许调度时无效 400/10189，禁用时 400/10188 优先。`js_fire_due_schedules` 通过共享 `js_schedule_repeat_result` 对 cron/`@every` 使用最新目标状态与下一次时间，目标 `Nats-Schedule-Next` 写 RFC3339 时间戳而非 purge，调度消息保留；source/TTL/rollup/头剥离沿用 S181–S183。
- **验证**：新增 lib 单测 `cron_schedule_parser_and_next_match_upstream_vectors`（Go 1.27.5 运行上游 `cron.go` 生成的 26 组 next-time + 7 组别名向量；4 种解析错误、April 31 不可达、@at/@every 时区拒绝与 cron UTC 接受；lib 79→80）。新增 websocket 官方差分 `scheduled_cron_repeating_matches_reference_nats_server`（S184A `*/2 * * * * *` 连续两次目标 seq2/seq3：subject s184a.work、payload cron-tick、X-Keep cron、Nats-Scheduler s184a.jobs、Nats-Schedule-Next=timestamp、调度 seq1 保留 cron 头/Nats-Rollup sub，messages=3/first=1/last=3；S184B `@yearly`、S184C `0 0 0 1 jan *`、S184D `0 0 12 * * *`+Time-Zone UTC 均存储成功，messages=1；S184E `* * * * *`、F `60 * * * * *`、G `0 0 0 * * 7`、H `*/0 * * * * *`、I `0 0 0 31 4 *` 均 400/10189 message schedules pattern is invalid；S184J 禁用+有效 cron、S184K 禁用+无效 cron 均 400/10188 message schedules is disabled；E–K messages=0），1 normalized event 与官方一致。lib 80、WebSocket 151、总 Rust 593、参考差分 427/1073（official async-nats 424 + raw3）、184 场景/920 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.547.0`（4,687,360 字节）。
- **托管CI**：`main` run 53010052057、标签 `v0.547.0` run 53010060087 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询；S184 未创建消费者；仅 UTC cron（无时区或 UTC 头），非 UTC IANA/DST 未实现；官方差分的实际触发仅 `*/2 * * * * *`，其余字段语义由 Go 向量单测覆盖；未验证分钟/小时/日/月/年真实跨度等待、DST、时钟跳变、半秒/边界取整、极大年份/duration/溢出、多个 cron 并发/交错、source 更新、目标被 TTL/PURGE/DELETE/limits/rollup 删除后的状态、调度 subject 移除、file/重启、时间轮/sched.db 持久化、消费者/ack 策略、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者；候选以 10ms 全流扫描与最新目标消息推导替代上游时间轮，真实 Next 绝对时间未逐字比较；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.546.0 状态更新：JetStream 消息调度 @every 重复触发（S183）

- **实现**：`js_parse_schedule_pattern` 新增 `@every <Go duration>` 解析（使用 `js_parse_go_duration`，要求间隔 `>=1s`、无时区头；无效 400/10189，禁用 400/10188），`JsSchedulePattern` 区分 `At`/`Every`；新增 `js_schedule_round_second`。`js_fire_due_schedules` 在每个流构建 `latest_repeat_next`（带 `Nats-Scheduler` 与可解析 `Nats-Schedule-Next` 时间戳的目标消息，取 seq 大于调度 seq 的最新目标）；`@every` 初次到期为 `round(message.time)+duration`，后续以最新目标的下一次时间为到期；到期后 `next = round(due)+duration`，若早于 now 则 `next = round(now)+duration`。目标头 `Nats-Schedule-Next` 写入 RFC3339 时间戳（`@at` 仍为 `purge`），`js_store_message` 只对 purge 清除调度 subject，因此调度消息保留并继续触发；source/TTL/rollup/头剥离沿用 S181/S182。
- **验证**：新增 websocket 官方差分 `scheduled_every_repeating_matches_reference_nats_server`（S183：S183A `@every 2s`、target s183a.work、payload tick、X-Keep repeat；首次/第二次目标 seq2/seq3 均为 subject s183a.work、payload tick、X-Keep repeat、Nats-Scheduler s183a.jobs、Nats-Schedule-Next 为可解析 RFC3339 时间戳、无调度头/rollup/TTL；调度 seq1 保留 @every 头/Nats-Rollup sub，流 messages=3/first=1/last=3。S183B `@every 500ms`、S183C `@every 0s`、S183D `@every 2s`+Time-Zone UTC 均 400/10189 message schedules pattern is invalid；S183E 禁用调度+`@every 2s` → 400/10188 message schedules is disabled；B–E messages=0），1 normalized event 与官方一致。lib 79、WebSocket 150、总 Rust 591、参考差分 426/1072（official async-nats 423 + raw3）、183 场景/915 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.546.0`（4,676,608 字节）。
- **托管CI**：`main` run 53003160856、标签 `v0.546.0` run 53003171719 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询；S183 未创建消费者；仅 `@every` 固定间隔（测试 2s），未实现 cron/预定义 cron、非 UTC/DST、错过多个周期/长暂停跳时、半秒取整边界、极大 duration/时间溢出、目标被 TTL/PURGE/DELETE/limits/rollup 删除后的下一次状态、调度 subject 移除、source 在重复触发间更新、多重复调度并发/交错、重复目标 rollup 对既有目标消息/消费者影响、file/重启、时间轮持久化、消费者/ack 策略、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者；候选以 10ms 全流扫描与最新目标消息推导替代上游时间轮/sched.db，真实 `Nats-Schedule-Next` 绝对时间未逐字比较；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.545.1 补丁：S113 direct_get_multi_last 测试等待窗口

- **问题**：v0.545.0 标签 CI run 52990678883 attempt 1/2 均在既有 `direct_get_multi_last_matches_reference_nats_server` 的 `tests/websocket.rs:17360` 失败：`s111_direct_get_frames` 2s 单帧等待超时后记录 `{"timeout":true}`，测试 `payloads` 对 status=null 的帧调用 `payload.as_str().unwrap()` panic；v0.545.0 main run 52990668981 成功，S182 测试在两次标签 attempt 中均通过，本地全量通过。
- **修复**：仅测试代码改动：`s111_direct_get_frames` 单帧等待 2s→15s；`payloads` 对缺 payload 帧的 panic 包含字段名与帧内容。生产代码、事件内容与计数（590/425/1071、182 场景/910 图）不变。
- **验证**：S113 定向连续 3 次通过（11.22s/10.37s/14.34s）；全量 Rust **590 passed / 0 failed**、参考差分 **425/1071**（official async-nats 422 + raw3）。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.545.1`（4,667,904 字节）。
- **托管CI**：`main` run 52996707656、标签 `v0.545.1` run 52996715461 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
## v0.545.0 状态更新：JetStream 消息调度 Subject 最后一条消息所有权（S182）

- **实现**：`js_fire_due_schedules` 对扫描到的每条流消息先在同流 `stream.messages.values().rfind(|other| other.subject == message.subject)` 取该 subject 的最后一条消息；若其 `seq` 不等于当前消息 `seq` 则跳过，之后才进入 `Nats-Schedule`/`@at` 解析与 S181 source/TTL/rollup 触发流程。该逻辑等价上游 `trackMsgSchedule`（有效调度 `add(seq, subject, ts)`，普通消息 `removeSubject(subject)`）与 `MsgScheduling.getScheduledMessages` 到期时 `loadLast(subj)` 且 `sm.seq != seq` 不触发的语义：同 subject 后续普通消息取消旧调度，同 subject 新调度替换旧调度，其他 subject 消息不影响。
- **验证**：新增 websocket 官方差分 `scheduled_message_subject_ownership_matches_reference_nats_server`（S182：S182A 调度 seq1 @at T+2s、target s182a.work 后，同 subject 普通消息 seq2；到期后无目标，流 messages=2/first=1/last=2，seq1 保留调度头/Nats-Rollup sub、seq2 为普通消息；修复前候选触发并清除 seq1/seq2。S182B 同 subject 新调度 seq2 @at T+1h，auto rollup 删除 seq1，无目标、messages=1/first=2/last=2，seq2 保留新调度。S182C 不同 subject s182c.other 普通消息 seq2 不取消调度，目标 seq3 subject s182c.work/payload still-scheduled/Nats-Scheduler s182c.jobs/Nats-Schedule-Next purge，清除 seq1、保留 seq2，messages=2/first=2/last=3），1 normalized event 与官方一致。lib 79、WebSocket 149、总 Rust 590、参考差分 425/1071（official async-nats 422 + raw3）、182 场景/910 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.545.0`（4,667,904 字节）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询；S182 未创建消费者；仅一次性 `@at`/UTC；未验证同 subject 消息到期同 tick 竞态、sourced/republish/内部路径写入同 subject、STREAM.PURGE/DELETE/limits/rollup 移除调度 subject、source 被删除/覆盖、多调度并发、@every/cron 与重复调度重新登记、时间轮持久化、file/重启、消费者/ack 策略、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.544.0 状态更新：JetStream 消息调度 Source 内容与 TTL/Rollup 透传（S181）

- **实现**：`js_fire_due_schedules` 的 `JsDueSchedule` 增加 source，触发时先捕获调度 target/TTL/rollup/source；若 `Nats-Schedule-Source` 非空则在同一流 `stream.messages.values().rfind(subject == source)` 取最后一条消息的 headers/payload，缺失则回退调度自身内容；对所选内容剥离 `Nats-Schedule*`/`Nats-Expected-*`/`Nats-Msg-Id`/`Nats-TTL`/`Nats-Rollup`，以调度 subject 追加 `Nats-Scheduler`、`Nats-Schedule-Next: purge` 与可选调度原始 TTL/rollup，经 `js_store_message` 存入目标并 `js_push_new_messages`；`js_store_message` 的 `Nats-Schedule-Next: purge` 分支按 `Nats-Scheduler` 清除调度消息、重算首尾序号/时间并调用 `js_purge_stream_consumers`。
- **验证**：新增 websocket 官方差分 `scheduled_source_content_and_forwarding_match_reference_nats_server`（S181：S181A 发布 source v1 seq1、调度 seq2、source v2 seq3；source v2 带 X-Keep source；到期目标 seq4 subject s181a.work/payload source-v2/X-Keep source（证明取自 source v2）/Nats-Scheduler s181a.jobs/Nats-Schedule-Next purge、无调度头/TTL/rollup，调度 seq2 清除，流 messages=3/first=1/last=4；S181B source s181b.missing 缺失 → 回退目标 payload own-content/X-Keep own，messages=1/first=2/last=2；S181C 调度 TTL 1h/rollup sub → 目标 Nats-TTL 1h/Nats-Rollup sub/payload forwarded，messages=1/first=2/last=2；S181D 调度 TTL 但 allow_msg_ttl=false → 400/10166 per-message TTL is disabled，messages=0），1 normalized event 与官方一致。lib 79、WebSocket 148、总 Rust 589、参考差分 424/1070（official async-nats 421 + raw3）、181 场景/905 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.544.0`（4,667,392 字节）。
- **托管CI**：`main` run 52984583928、标签 `v0.544.0` run 52984595185 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request/request_with_headers、typed get_raw_message、STREAM.INFO 轮询；S181 未创建消费者；仅一次性 `@at <RFC3339>`、UTC、同流精确 source；未验证 source 自身特殊头剥离、source 到期/删除回退、source 与 TTL/rollup/republish/dedup 交互、多调度共享 source、目标 rollup 对既有目标消息/消费者的影响、`@every`/cron、时间轮持久化、消费者/ack 策略、file/重启、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.543.0 状态更新：JetStream 消息调度 allow_msg_schedules 与一次性 @at 触发（S180）

- **实现**：新增 `js_validate_publish_schedule`、`js_parse_schedule_at`、`js_schedule_zone_supported`、`js_header_exists`，在发布路径 subject delete marker TTL 钳制之后、`Nats-Expected-*` 序号校验之前校验调度头：禁用 10188、`@at <RFC3339>` 模式 10189、UTC 时区 10223、调度 TTL 10191/`allow_msg_ttl` 10166、rollup 10192、target 10190、source 10203、scheduler/`Nats-Schedule-Next: purge` 10212；有效调度且无 `Nats-Rollup` 时自动补 `Nats-Rollup: sub`。新增 `js_fire_due_schedules` 在 10ms 后台 tick 扫描到期 `@at`：`js_remove_headers_with_prefix` 剥离 `Nats-Schedule`/`Nats-Expected-`，删除 `Nats-Msg-Id`/`Nats-TTL`/`Nats-Rollup`，追加 `Nats-Scheduler`、`Nats-Schedule-Next: purge` 与可选调度原始 TTL/rollup，经 `js_store_message` 存入目标并 `js_push_new_messages`；`js_store_message` 处理 `Nats-Schedule-Next: purge`，移除同流 subject 为 `Nats-Scheduler` 的其他消息、重算首尾序号/时间并调用 `js_purge_stream_consumers(stream, scheduler)`，等价上游 `processJetStreamMsgWithRollup` 的 `purgeLocked(Subject: scheduler)`；后台持久化条件纳入 `fired`。
- **验证**：新增 websocket 官方差分 `scheduled_message_at_runtime_matches_reference_nats_server`（S180：A 有效 `@at` T+2s 调度 seq1 保留调度头与 X-Keep 并自动补 Nats-Rollup: sub，到期后目标 seq2 subject s180a.work/payload job1/保留 X-Keep/带 Nats-Scheduler 与 Nats-Schedule-Next: purge、无调度头，流 messages=1/first=2/last=2；B disabled 10188；C 无效模式 10189；D 无效目标 10190；E 无效 TTL 10191；F 无效 rollup 10192；G 无效时区 10223；G2 UTC+@at 10189；H 无效 source 10203；I 无效 scheduler 10212，B–I 均 messages=0；J 客户端 purge + Nats-Scheduler 清除未来调度，messages=1/first=2/last=2），1 normalized event 与官方一致。lib 79、WebSocket 147、总 Rust 588、参考差分 423/1069（official async-nats 420 + raw3）、180 场景/900 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.543.0`（4,664,832 字节）。
- **托管CI**：`main` run 52978151592、标签 `v0.543.0` run 52978161052 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request/request_with_headers 发布、typed get_raw_message、STREAM.INFO 轮询；S180 未创建消费者（消费者语义仅由既有 S178/S179 的 `js_purge_stream_consumers` 覆盖）；仅实现/验证一次性 `@at <RFC3339>`，`@every`/cron/重复 `Nats-Schedule-Next` 时间戳与时间轮持久化未实现；时区仅 UTC；`Nats-Schedule-Source` 仅发布期校验、触发时不从 source 加载内容；有效调度 TTL/rollup 目标头透传未探针；消费者/filter/ack 策略/redelivery/ack_wait/NAK、调度与 SDM/TTL/limits/dedup/republish/no_ack/sealed 组合、STREAM.UPDATE 切换、file/重启、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者未验证；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.542.0 状态更新：JetStream Nats-Rollup 消费者 purge 语义（S179）

- **实现**：`js_store_message` 的 rollup sub 分支记录 `rollup_sub_purge = true`，仅移除同 subject 旧消息（不再手工 `js_terminate_pending_for_removed_message`）；在插入新消息、执行 limits、更新 `last_seq/last_ts/first_seq/first_ts` 与 dedup 之后调用 `js_purge_stream_consumers(stream, subject)`，等价上游先 `StoreMsg` 新消息、后 `processJetStreamMsgWithRollup(subject, rollupSub, keep=1)` → `purgeLocked` → `consumer.purge`（helper 以已含新消息的流状态计算 start/filtered_first，推进 next_seq/delivered_stream_seq/ack_floor_stream_seq 并清理 pending）。修复普通用户发布 `Nats-Rollup: sub` 时从未交付旧消息的 pull 消费者 rollup 后应为 `delivered 0/1`、`ack_floor 0/1` 的差异（原 0/0、0/0）。rollup all 分支保持既有 `clear + js_purge_all_consumers(stream, last_seq+1)`（本轮差分确认一致）。
- **验证**：新增 websocket 官方差分 `rollup_consumer_purge_semantics_match_reference_nats_server`（S179：S179A allow_rollup_hdrs=true、durable pull C179A：发布 s179a.one/v1 后 INFO delivered 0/0、ack_floor 0/0、num_pending 1；发布 s179a.one/v2 带 Nats-Rollup: sub 后流 messages=1/first=2/last=2，INFO delivered 0/1、ack_floor 0/1、num_pending 1；拉取 v2 并 ACK 后 delivered 1/2、ack_floor 1/2、num_pending 0；S179B durable push C179B：p1 交付 1/1，rollup sub 后 p2 交付 2/2、ack_floor 1/1、num_ack_pending 1；S179C rollup all：v1/v2 后 INFO 0/0、pending 2，v3 带 Nats-Rollup: all 后流 messages=1/first=3/last=3，INFO delivered 0/2、ack_floor 0/2、num_pending 1，拉取 v3 并 ACK 后 delivered 1/3、ack_floor 1/3），1 event 与官方一致。lib 79、WebSocket 146、总 Rust 587、参考差分 422/1068（official async-nats 419 + raw3）、179 场景/895 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.542.0`（4,647,424 字节）。
- **托管CI**：`main` run 52971508100、标签 `v0.542.0` run 52971517969 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw CREATE、raw CONSUMER.CREATE 的 durable pull/push（deliver all、explicit、无 filter）、官方 async-nats request 发布带 `Nats-Rollup` 头；未验证同一 subject 多于两条消息、多个 subject 交错、rollup 大小写/空白/非法值再差分、rollup 与 max_msgs/max_bytes/max_msgs_per_subject/discard new 同时触发的消费者状态、带 filter 消费者的 purge 分支、ack-none/workqueue/interest/headers_only 消费者、redelivery/ack_wait/NAK、rollup 与 TTL/删除标记组合、`STREAM.UPDATE` 切换 `allow_rollup_hdrs`、file 存储、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.541.0 状态更新：JetStream 删除标记的消费者语义与同 subject 分批到期（S178）

- **实现**：抽取 `js_purge_stream_consumers(stream, purge_subject)`（原 STREAM.PURGE 处理器内联的 `stream.purgeLocked -> consumer.purge` 等价逻辑：`filtered_first`、`do_purge/is_wider/start`、`next_seq`/`delivered_stream_seq`/`ack_floor_stream_seq` 推进、pending 清理与 `ack_last_active`），STREAM.PURGE 处理器改为调用该 helper（行为不变）；`js_expire_stream` 插入 marker 后重算 `first_seq/first_ts` 并调用 `js_purge_stream_consumers(stream, &removed.subject)`，等价上游 marker 存储 → `processJetStreamMsgWithRollup(subject, rollupSub, keep=1)` → `purgeLocked` → `consumer.purge`。修复从未交付旧消息的 pull 消费者在 marker 写入后应为 `delivered 0/1`、`ack_floor 0/1` 的差异（原为 0/0、0/0）。同 subject 多条消息仅最后一条到期生成 marker；`KV-Operation: PURGE` 消息按 `js_is_subject_delete_marker` 视为 marker，到期仅删除。
- **验证**：新增 websocket 官方差分 `subject_delete_marker_consumers_and_repeated_subject_match_reference_nats_server`（S178：S178A durable pull C178A 原始 INFO delivered 0/0、ack_floor 0/0、num_pending 1；marker 写入后 delivered 0/1、ack_floor 0/1、num_pending 1；拉取 marker 头 Nats-TTL=2s/Nats-Marker-Reason=MaxAge/Nats-Rollup=sub、payload 空、reply 存在；ACK 后 delivered 1/2、ack_floor 1/2；S178B durable push C178B：先交付 p1 1/1，marker 交付 2/2、ack_floor 1/1、num_ack_pending 1；S178C 同 subject m1 TTL 2s/m2 TTL 4s：m1 到期无 marker，m2 到期生成 marker seq3 并最终删除 first=4/last=3；S178D KV-Operation: PURGE 的 tomb 到期后 messages=0/first=2/last=1，无新 marker），1 event 与官方一致。lib 79、WebSocket 145、总 Rust 586、参考差分 421/1067（official async-nats 418 + raw3）、178 场景/890 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.541.0`（4,647,424 字节）。
- **托管CI**：`main` run 52965714990、标签 `v0.541.0` run 52965724001 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw CREATE、raw CONSUMER.CREATE 的 durable pull/push（deliver all、explicit、无 filter）、typed `get_raw_message`、STREAM.INFO/CONSUMER.INFO 轮询；未验证带 filter 消费者的 equal/subset 与 wider purge 分支（helper 逻辑同上游但未探针）、ack-none/workqueue/interest/headers_only 消费者、marker redelivery/ack_wait/NAK、多消费者混合/priority/rate limit、push 对 marker ACK 后状态、同 subject 两条同时到期、marker 到期时消费者、带消费者的 KV-Operation PURGE、普通用户 `Nats-Rollup: sub`（非 marker）的消费者游标（`js_store_message` rollup 分支未改）、STREAM.UPDATE 切换 SDM TTL、file/重启/versioning/mirror/source、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.540.0 状态更新：JetStream StreamConfig subject_delete_marker_ttl 运行期删除标记（S177）

- **实现**：`js_expire_stream` 改为返回新建 marker 的 subject 列表；配置 `subject_delete_marker_ttl` 整秒数 > 0 时，对到期消息（per-message TTL 或 stream max_age）升序处理：移除消息并 `js_terminate_pending_for_removed_message`；若该消息是删除标记（`js_is_subject_delete_marker`：`Nats-Marker-Reason` 非空或 `KV-Operation: PURGE`）则仅删除；否则若流内没有同 subject 的其他消息，则以 `next_seq` 插入 marker（同 subject、空 payload、`Nats-Marker-Reason: MaxAge`、`Nats-TTL: {js_go_duration_string(SDM 秒数×1s)}`、`Nats-Rollup: sub`），更新 `next_seq/last_seq/last_ts` 并返回 subject；marker 之后到期仅删除、不再生成新 marker。发布路径在匹配流且 `ttl > 0`、`subject_delete_marker_ttl > 0`、`max_msgs_per_subject != 1`、`ttl < SDM 整秒数` 时，用 `js_remove_header`/`js_set_header` 复刻上游 `removeHeaderIfPresent`+`genHeader` 将 `Nats-TTL` 改写为整数秒下限（如 `1s`→`2`），不小于下限时保持原头（`3s` 保持 `3s`）。后台 tick、`handle_js_api` 起始到期扫描与 `State::js_expire_for_subject` 均对 marker subject 调用 `js_push_new_messages`；后台变更判定扩展为 messages.len/last_seq/next_seq。
- **验证**：新增 websocket 官方差分 `subject_delete_marker_runtime_matches_reference_nats_server`（S177：S177A CREATE 响应的 `allow_msg_ttl/allow_rollup_hdrs/deny_purge/subject_delete_marker_ttl`；发布 `Nats-TTL: 1s` 后 `get_raw_message(1)` 的 `Nats-TTL="2"`；INFO messages=1/first=1/last=1；到期后 marker seq2：subject s177a.one、payload 空、`Nats-TTL="2s"`、`Nats-Marker-Reason="MaxAge"`、`Nats-Rollup="sub"`，INFO messages=1/first=2/last=2；marker 到期后 messages=0/first=3/last=2；S177B `max_age=1s`、SDM 2s 的无 TTL 消息到期生成同形 marker 并最终删除；S177C `Nats-TTL: 3s` 不钳制、存储头为 `3s`），1 event 与官方一致。lib 79、WebSocket 144、总 Rust 585、参考差分 420/1066（official async-nats 417 + raw3）、177 场景/885 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.540.0`（4,647,424 字节）。
- **托管CI**：`main` run 52958616316、标签 `v0.540.0` run 52958624700 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats `Nats-TTL` 发布与 typed `get_raw_message`、STREAM.INFO 轮询；未验证同一 subject 多条消息分批到期与 `sdm.pending` 2 秒去重、`max_msgs_per_subject=1`、marker 经 sourced `processJetStreamMsg` 的输入变换/republish/limits/counter 完整路径、`KV-Operation: PURGE` marker 探针、消费者对 marker 的交付/pending/ack floor、`STREAM.UPDATE` 切换 SDM TTL、file 存储/重启恢复/jetstream versioning/mirror/source、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.539.0 状态更新：JetStream StreamConfig sealed 运行期与拒绝发布的核心投递（S176）

- **实现**：`publish_client_message` 在流匹配后先调用一次 `publish_with_responders` 投递原消息（原 reply/headers/payload，`allow_no_responders=false`），再进行 JetStream 校验；成功入库路径移除第二次投递，因此 sealed、limits/headers 拒绝、duplicate 的原消息都到达核心订阅（对应上游 `processInboundClientMsg` 独立匹配核心订阅与流内部订阅，JS 结果不影响核心投递）。`stream_target` 元组新增 sealed；sealed 流在 counter/TTL/expected-sequence 校验前通过 `js_send_publish_error` 返回 400/10109 `invalid operation on sealed stream`（`no_ack=true` 时由 S175 守卫静默）且不入库。既有 sealed 更新强制字段、MSG.DELETE/PURGE 错误、解封错误与 MSG.GET 可读由本轮差分复核。
- **验证**：新增 websocket 官方差分 `sealed_stream_and_core_delivery_of_rejected_publishes_match_reference_nats_server`（S176：S176A 创建/发布入库/核心投递/INFO；STREAM.UPDATE sealed 强制 `max_age=0`、`discard=new`、`deny_delete/deny_purge=true`、`allow_rollup_hdrs=false`；sealed 发布 error_present=true 且核心仍收到、INFO 保持 1/1/1；MSG.GET seq1；DELETE/PURGE 400/10109；解封 400/10052；S176B 同 Nats-Msg-Id 重复：duplicate PubAck、核心收到第二条、messages=1；S176C max_msg_size=4 发布 9 字节：错误、核心仍收到、messages=0），1 event 与官方一致。lib 79、WebSocket 143、总 Rust 584、参考差分 419/1065（official async-nats 416 + raw3）、176 场景/880 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.539.0`（4,637,696 字节）。
- **托管CI**：`main` run 52950755538、标签 `v0.539.0` run 52950764790 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw CREATE/UPDATE/MSG.DELETE/PURGE/MSG.GET、官方 async-nats 核心订阅与 request；未验证 sealed + `no_ack=true` 组合、file 大小检查与 fast/atomic batch 的 sealed 优先级、sealed 消费者/DIRECT.GET/mirror/source/重启恢复、`STREAM.UPDATE` 同时改 sealed 与其他字段的完整组合、queue 订阅者与 `no_echo`/权限交互、source/mirror 内部发布核心投递、file 存储、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.538.0 状态更新：JetStream StreamConfig no_ack 发布响应抑制（S175）

- **实现**：`publish_client_message` 在流匹配后读取流 `no_ack`：`js_send_publish_error` 首部对 `no_ack=true` 的流直接返回（抑制计数器/TTL/大小/limits 等经该 helper 的全部发布错误响应）；expected last subject sequence 的 10071/10193 两个直发响应读取流 `no_ack` 后跳过；`publish_config` 元组新增 `no_ack`，rejection（期望流/期望 last sequence/rollup/per-subject 与全局 max_msgs/max_bytes）与 duplicate PubAck 的响应分支加 `!no_ack` 守卫；入库后成功 PubAck（含 counter 的 `val`）在流 `no_ack=true` 时跳过 `publish_internal`；拒绝/入库/去重/计数/TTL/限制判定、`publish_with_responders` 原消息核心投递（保留 reply）、消费者信号与 republish 递归均保持不变。
- **验证**：新增 websocket 官方差分 `no_ack_stream_publish_responses_match_reference_nats_server`（S175，raw CREATE + 官方 async-nats 固定 inbox + `publish_with_reply`/`publish_with_reply_and_headers`：S175A no_ack=true 带 reply 发布 300ms 无响应、核心订阅收到且 reply 保留、messages=1；expected stream OTHER 与 expected last subject sequence 99 均 300ms 无响应且不入库；相同 Nats-Msg-Id 首次入库无响应、重复无响应且流状态不变；S175B 缺省 no_ack=false 的 PubAck stream=S175B seq=1 与 expected stream OTHER 的 400/10060 错误对照），1 event 与官方一致。lib 79、WebSocket 142、总 Rust 583、参考差分 418/1064（official async-nats 415 + raw3）、175 场景/875 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.538.0`（4,637,184 字节）。
- **托管CI**：`main` run 52944215251、标签 `v0.538.0` run 52944224369 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw CREATE/INFO、官方 async-nats 固定 inbox 与核心订阅；未验证 `STREAM.UPDATE` 动态切换 no_ack、计数器/TTL/size/max_msgs/max_bytes/rollup 错误在 no_ack 下的逐项差分（共享 helper 守卫已覆盖）、fast/atomic batch 与 429 队列限流响应、`no_ack` + subjects `>`、republish/WorkQueue/interest 组合、file 存储、mirror/sources 运行期、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；另修正 `docs/verification.md` v0.537.0 小节参考差分测试数 289→288；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.537.0 状态更新：JetStream StreamConfig republish 运行期重新发布（S174）

- **实现**：`js_store_message` 返回 `JsStoreOutcome { stream, seq, stored_subject, republish }`；在按原始 subject 找流并应用输入 `subject_transform` 后读取 `stream.config.republish`，用 `js_transform_subject(src, dest, stored_subject)` 计算重发布目标；目标不是合法发布 subject 或 `js_reserved_deliver_subject` 时抑制重发布（消息仍入库）；`Nats-Last-Sequence` 在存储前取精确 subject 上一条仍存在消息 seq（无则 0）；新增 `js_republish_headers`（保留原用户/协议头并追加 `Nats-Stream/Nats-Subject/Nats-Sequence/Nats-Time-Stamp/Nats-Last-Sequence`，`headers_only` 追加 `Nats-Msg-Size` 且重发布 payload 为空，无 reply）；新增 `js_internal_publish_client`（伪 `ClientShared` id `u64::MAX`）并以 `publish_client_message` 递归发布，使核心订阅收到重发布消息且其他流可按正常规则捕获；interest-retention 无兴趣跳过路径不重发布。
- **验证**：新增 websocket 官方差分 `republish_runtime_matches_reference_nats_server`（S174，raw STREAM.CREATE + 官方 async-nats 核心订阅：A 基本变换/用户头/精确 subject 上一条序号；B headers_only；C src 不匹配；D 非法发布 subject（CRLF）抑制；E 保留目标 `$JS.API` 抑制；F 空源默认 `>` + dest 尾部 `>`；G `{{right(1,3)}}` 映射函数；H 单跳跨流捕获），1 event 与官方一致。lib 79、WebSocket 141、总 Rust 582、参考差分 417/1063（official async-nats 414 + raw3）、174 场景/870 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.537.0`（4,635,648 字节）。
- **托管CI**：`main` run 52939005293、标签 `v0.537.0` run 52939015455 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats 核心订阅；未验证 `STREAM.UPDATE` 切换 republish、输入 transform 隐式 republish、其他映射函数在 republish 运行期、同一重发布 subject 多流捕获、republish 头在捕获流的再入站处理、republish 目标流 limits/rollup/interest、queue 订阅者、file/mirror/source 运行期、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.536.0 状态更新：JetStream 消费者 ack_policy=none 交付语义（S173）

- **实现**：`js_consumer_next` 新增 `ack_none` 判断，`available_ack_slots` 在 `ack_policy=none` 时为 `usize::MAX`（上游 `max_ack_pending=0` 表示无上限，候选此前按 0 名额导致 pull ack-none 永不交付）；ack-none 交付不写 `pending`，并按上游 `AckNone` 将 `ack_floor_consumer_seq/ack_floor_stream_seq` 推进为本次交付的 consumer/stream 序号（`adflr=dseq/asflr=seq`），`num_pending` 随 `next_seq` 归零、`num_ack_pending`/`num_redelivered` 保持 0；交付消息仍携带 ACK reply subject（上游 `deliverMsg` 对 ack-none 同样设置 `ackReply`）；push 路径 `js_push_deliver` 的 `if !ack_none` 补 `else` 分支推进 ack floor；`CONSUMER.CREATE` 在 `push_bound_at_creation`（创建时 deliver_subject 已有订阅兴趣）插入 consumer 后立即调用 `js_push_deliver`，使先订阅后创建 push consumer 的历史消息立即可交付；`tests/jetstream.rs` 的 KV ordered consumer（ack-none）断言更新为 `ack_floor` 2/5，符合上游交付即推进语义。
- **验证**：新增 websocket 官方差分 `ack_none_pull_and_push_consumer_delivery_matches_reference_nats_server`（S173：pull ack-none 的 raw CREATE + `MSG.NEXT batch=2 no_wait` 两条交付/reply + INFO delivered/ack_floor/num_pending/num_ack_pending/num_redelivered + 再次空拉取 404 + 追加消息交付；push ack-none 的先行订阅 + 创建后立即交付两条 + INFO + 追加交付），1 event 与官方一致。lib 79、WebSocket 140、总 Rust 581、参考差分 416/1062（official async-nats 413 + raw3）、173 场景/865 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.536.0`（4,626,944 字节）。
- **托管CI**：`main` run 52932490985、标签 `v0.536.0` run 52932500731 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw CREATE、durable pull/push consumer、`ack_policy=none`、`deliver_policy=all`、缺省 `max_ack_pending`（无上限）；未验证 ack-none 显式 `max_ack_pending` 配置、pull 等待（无 no_wait）与 ack-none、`+NXT` 等 ACK 控制帧在 ack-none 下的行为、deliver_policy 其他取值、filter、ephemeral/queue、复制/集群/leaf/gateway、file 存储、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.535.0 状态更新：JetStream StreamConfig subject_transform 运行期输入变换（S172）

- **实现**：新增 `js_fnv32a`、`js_transform_subject`、`js_transform_tokenized_subject`、`js_stream_input_subject`；`JsMappingFunction` 恢复 `int_arg`/`string_arg`；`js_store_message` 在按原始 subject 找到流后应用输入变换并返回 `(stream, seq, stored_subject)`，存储/interest/rollup/max_per_subject/推送信号/`MSG.GET`/消费者交付使用变换后 subject，核心订阅仍为原始 subject（`publish_with_responders`）；变换引擎复刻 `TransformTokenizedSubject`（NoTransform/`>` 断点与分隔、`$N`/`{{wildcard(i)}}`、partition FNV-1a 32-bit、splitFromLeft/Right、sliceFromLeft/Right、split、left/right、random、fwc 尾部保留）；修正 `splitFromRight`/`sliceFromRight` 词首大小写位置（r 索引 9）。
- **验证**：新增 websocket 官方差分 `input_subject_transform_runtime_matches_reference_nats_server`（S172，15 个变换用例：raw CREATE + 核心订阅 + `client.request` 发布/ACK + STREAM.MSG.GET + explicit ACK pull 交付），1 event 与官方一致。lib 79、WebSocket 139、总 Rust 580、参考差分 415/1061（official async-nats 412 + raw3）、172 场景/860 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.535.0`（4,626,944 字节）。
- **托管CI**：`main` run 52926077423、标签 `v0.535.0` run 52926086340 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、单流匹配、raw CREATE、核心订阅/request/MSG.GET、explicit ACK pull；仅输入 transform，`republish` 运行期与 strict import 未实现；random 运行期使用 fastrand 不参与差分；空分隔符/非 ASCII 字节切分/多流同时匹配/typed/file/集群/慢消费者未验证；测试中发现 pull consumer `ack_policy=none` 且 `max_ack_pending=0` 时候选不交付（既有差异，本轮未修复）；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.534.0 状态更新：JetStream StreamConfig mirror 与 sources 跨流语义校验（S171）

- **实现**：新增 `js_stream_source_subjects`、`js_stream_graph_node`、`js_validate_stream_cross_stream`；`handle_js_api` 的 STREAM.CREATE 在既有 subjects 重叠检查后读取 payload `pedantic` 并调用跨流校验：mirror 源流 `max_msg_size` 不足 → 400/10030；源流存在时 `mirror_direct` 继承 `origin.allow_direct`，pedantic 不一致 → 400/10157 `pedantic mode: origin stream has direct get set, mirror has it disabled`；source 目标流 max_msg_size 不足 → 400/10046；external deliver 前缀非法/通配 → 400/10024、与 streamSubs 的 `SubjectsCollide(subject, prefix.subject)` → 400/10022；external api 前缀非法/通配 → 500/10052（Go `%q` 引号）、与 `$JS.API` 重叠 → 400/10021；source/mirror 图 BFS 环检测 → 500/10052 `detected cycle`；source null 元素 → 400/10141（既有路径）。
- **验证**：新增 websocket 官方差分 `stream_mirror_and_sources_cross_stream_semantics_match_reference_nats_server`（S171，5 个 setup 流 + 21 个 raw STREAM.CREATE：7 成功 + 14 错误；7 个 STREAM.INFO 投影），1 event 与官方一致。lib 79、WebSocket 138、总 Rust 579、参考差分 414/1060（official async-nats 411 + raw3）、171 场景/855 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.534.0`（4,608,000 字节）。
- **托管CI**：`main` run 52918179825、标签 `v0.534.0` run 52918188322 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；未实现集群 stream assignment 查询、file 目标流、external 在集群/账户映射中的实际行为、UPDATE 路径的 mirror/source 跨流校验与 mirror_direct 继承、mirror 不可更新错误、mirror/source 运行期复制/溯源；未验证 typed async-nats、多账户/tier、慢消费者；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.533.0 状态更新：JetStream StreamConfig mirror 与 sources 语义校验（S170）

- **实现**：新增 `js_subject_is_literal`、`js_source_compose_iname`、`js_source_compose_cname`、`js_validate_stream_source_semantics`；`js_parse_create` 在 S164 特性检查后调用 mirror/source 语义：mirror 与 first_seq/sources/counter/atomic/batched/schedules 互斥（400/10143、10031、10173、10198、10209、10186），consumer 规则 10213，filter+transforms 10150，marker TTL 500/10052 `subject delete markers forbidden on mirrors`，transform 源非法 10151、ValidateMapping 10154、重叠 10152，external 为空时 mirror 资产名 10142；sources 与 schedules 互斥 10187，source 资产名 10141、composeIName 重复 10140、filter+transforms 10144、filter/transform 源非法 10145、ValidateMapping 10146、overlap 10147、consumer 规则 10215、composeCName 重复 10216。`duplicate_window` 默认改为仅在无 mirror/sources 时补（末尾兼容归一化块同条件，显式 0 删除），INFO 省略；pedantic duplicate 默认检查同条件。
- **验证**：新增 websocket 官方差分 `stream_mirror_and_sources_semantics_match_reference_nats_server`（S170，37 个 raw STREAM.CREATE：8 成功 + 29 错误；8 个 STREAM.INFO 投影），1 event 与官方一致。lib 79、WebSocket 137、总 Rust 578、参考差分 413/1059（official async-nats 410 + raw3）、170 场景/850 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.533.0`（4,588,544 字节）。
- **托管CI**：`main` run 52913153477、标签 `v0.533.0` run 52913161837 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；未实现跨流 max_msg_size/mirror_direct 继承/pedantic、external 前缀校验与重叠、环检测、source null 元素语义、UPDATE 路径的 mirror/source 语义与 duplicate_window 默认；未实现 mirror/source 运行期复制/溯源；未验证 typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.532.0 状态更新：JetStream StreamConfig mirror 与 sources 嵌套解码（S169）

- **实现**：新增 `js_stream_source_unknown_field` 与 `js_validate_stream_source_fields`：`mirror`/`sources` 的 StreamSource（name/filter_subject string、opt_start_seq uint64、opt_start_time *time.Time/RFC3339、subject_transforms []server.SubjectTransformConfig（元素错误路径含数组索引）、external *server.ExternalStream、consumer *server.StreamConsumerSource）类型校验、严格嵌套未知键与 null/零值归一化；`js_validate_stream_create_config_fields` 末尾校验 mirror 非对象 → 400/10025 server.StreamSource、sources 非数组 → 400/10025 []*server.StreamSource、sources 元素非对象 → 400/10025 `into StreamConfigRequest.sources.<index> of type server.StreamSource`；`js_parse_create` subjects 默认仅在无 mirror 且无非空 sources 时执行，mirror 存在且 subjects 非空 → 400/10034 `stream mirrors can not contain subjects`；末尾删除 mirror:null、sources:null/[]。
- **验证**：新增 websocket 官方差分 `stream_mirror_and_sources_decoding_matches_reference_nats_server`（S169，36 个 raw STREAM.CREATE：13 成功 + 23 错误；13 个 STREAM.INFO 投影），1 event 与官方一致。lib 79、WebSocket 136、总 Rust 577、参考差分 412/1058（official async-nats 409 + raw3）、169 场景/845 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.532.0`（4,569,088 字节）。
- **托管CI**：`main` run 52908011650、标签 `v0.532.0` run 52908018426 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；未实现 mirror/source 运行期复制/溯源与 checkStreamCfg 的资产名/重复 source/filter 与 transforms 互斥与重叠/consumer 规则/external 前缀/schedules 与 marker 限制/mirror_direct 继承等语义；未验证 `STREAM.UPDATE`、typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.531.0 状态更新：JetStream StreamConfig subject_transform 映射函数与 ValidateMapping 完整校验（S168）

- **实现**：新增 `js_subject_info`、`js_mapping_function_token`、`js_mapping_function_args`（仅词首大小写不敏感的函数名与参数匹配）、`js_mapping_args`、`js_mapping_parse`、`js_is_account_mapping_function`（account-hash/-import/-leaf-remote）、`js_mapping_known_function`、`js_validate_mapping`（复刻 ValidateMapping：空/after `>` token、account 函数、未知函数、ASCII 空白 token）与 `js_new_subject_transform_error`（复刻非严格 NewSubjectTransform：dest pwc/fwc 不匹配→invalid subject；源含 pwc/fwc 时逐 dest token 索引 ≤ npwcs 否则 `wildcard index out of range in <token>: [n]`；源无 pwc/fwc 时仅 random/partition 允许）；`$N` 旧式占位、函数参数个数/格式/分隔符校验。transform 错误统一 400/10156 `stream transform: <err>`；republish 失败统一 500/10052 `stream configuration for republish with transform from '<src>' to '<dest>' not valid`。新增 lib 单测 `subject_transform_mapping_validation_matches_upstream_rules`。
- **验证**：新增 websocket 官方差分 `stream_transform_mapping_function_validation_matches_reference_nats_server`（S168，26 个 raw STREAM.CREATE：12 成功 + 14 错误；6 个 STREAM.INFO 投影），1 event 与官方一致。lib 79、WebSocket 135、总 Rust 576、参考差分 411/1057（official async-nats 408 + raw3）、168 场景/840 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.531.0`（4,542,464 字节）。
- **托管CI**：`main` run 52903003184、标签 `v0.531.0` run 52903010174 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict、配置期校验；消息实际变换/转发（partition hash/random、left/right、split、slice 输出）与 strict import 变换未实现；未验证极端参数、`$0`/负索引、多字节字符、`STREAM.UPDATE`、mirror/sources、typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.530.0 状态更新：JetStream StreamConfig subject_transform 与 republish 语义校验（S167）

- **实现**：`js_parse_create` 末尾在 subjects 校验后新增 transform/republish 语义：transform 源非法 → 400/10155 `stream transform source: invalid subject <src>`；目标非法 → 400/10156 `stream transform: invalid mapping destination: invalid transform`；新增 `js_new_subject_transform_valid`（src 空等价 `>`、dest 不得含 `*` token、src/dest 的 `>` 存在性一致）失败 → 400/10156 `stream transform: invalid subject`。republish 空 src 非 pedantic 归一化 `>`、pedantic → 400/10157 `pedantic mode: republish source can not be empty`；`>`→`>` 且 stream 单 subject 等于 transform src 时 pedantic → 400/10157 `pedantic mode: implicit republish based on subject transform`，否则 src/dest 替换为 transform dest；`js_subjects_collide(dest, subject)` → 500/10052 `stream configuration for republish destination forms a cycle`；republish `NewSubjectTransform` 失败 → 500/10052 `stream configuration for republish with transform from '<src>' to '<dest>' not valid`；归一化 src/dest 写回 republish 对象并投影到 STREAM.INFO。
- **验证**：新增 websocket 官方差分 `stream_transform_and_republish_semantics_match_reference_nats_server`（S167，16 个 raw STREAM.CREATE：5 成功 + 11 错误；5 个 STREAM.INFO 投影），1 event 与官方一致。lib 78、WebSocket 134、总 Rust 574、参考差分 410/1056（official async-nats 407 + raw3）、167 场景/835 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.530.0`（4,532,224 字节）。
- **托管CI**：`main` run 52896643917、标签 `v0.530.0` run 52896651082 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；`js_new_subject_transform_valid` 仅实现本轮规则，未实现 `ValidateMapping` 完整映射函数 token（占位符/函数/参数索引）与 `NewSubjectTransform` 完整通配符规则；未验证 transform/republish 实际消息变换与转发、UPDATE、mirror/sources、typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.529.0 状态更新：JetStream StreamConfig subject_transform 与 republish 嵌套解码（S166）

- **实现**：`js_validate_stream_create_config_fields` 末尾新增 `subject_transform`（`server.SubjectTransformConfig`：src/dest string）与 `republish`（`server.RePublish`：src/dest string、headers_only bool）类型校验：非对象 → 400/10025 `Go struct field StreamConfigRequest.subject_transform of type server.SubjectTransformConfig` / `... republish of type server.RePublish`；字段类型 → `subject_transform.src|dest of type string`、`republish.src|dest of type string`、`republish.headers_only of type bool`；缺失/null 的 transform src/dest 写入 `""`；republish 缺失/null dest 写入 `""`，null src/headers_only 删除。`js_stream_create_unknown_field` 扩展 strict 下 transform（src/dest）与 republish（src/dest/headers_only）嵌套未知键（400/10025 `json: unknown field "<key>"`）。`js_parse_create` 末尾删除 null 的 subject_transform/republish，INFO 省略。映射/循环语义（IsValidSubject/ValidateMapping/NewSubjectTransform、republish 空 src→">"/pedantic/循环）未实现（边界）。
- **验证**：新增 websocket 官方差分 `stream_config_transform_and_republish_decoding_matches_reference_nats_server`（S166，17 个 raw STREAM.CREATE：6 成功 + 11 错误；6 个 STREAM.INFO 投影），1 event 与官方一致。lib 78、WebSocket 133、总 Rust 573、参考差分 409/1055（official async-nats 406 + raw3）、166 场景/830 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.529.0`（4,527,104 字节）。
- **托管CI**：`main` run 52891366027、标签 `v0.529.0` run 52891375011 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；未实现/未验证 transform 映射语义、republish 语义、UPDATE、typed async-nats、file/集群；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.528.0 状态更新：JetStream StreamConfig placement 解码与 preferred 限制（S165）

- **实现**：`js_validate_stream_create_config_fields` 末尾新增 `placement`（`server.Placement`：`cluster` string、`tags` []string、`preferred` string）类型校验：非对象 → 400/10025 `Go struct field StreamConfigRequest.placement of type server.Placement`；cluster/preferred 非 string、tags 非 []string、tags 元素非 string 的 Go 路径文案（元素为 `StreamConfigRequest.placement.tags.<index> of type string`，无 Go struct field）；null tags 元素归一化为 `""`。`js_stream_create_unknown_field` 扩展 strict 下 placement 嵌套未知键（并修复 consumer_limits 查找的提前返回）。`js_parse_create` 末尾归一化：null placement、空对象/空串、tags:null → 省略；`tags:[]` 保留空 placement 对象；`tags:[null]` → `[""]`；非空 `preferred` → 500/10052 `preferred server not permitted in placement`。
- **验证**：新增 websocket 官方差分 `stream_config_placement_decoding_matches_reference_nats_server`（S165，20 个 raw STREAM.CREATE：8 成功 + 12 错误；8 个 STREAM.INFO 投影），1 event 与官方一致。lib 78、WebSocket 132、总 Rust 572、参考差分 408/1054（official async-nats 405 + raw3）、165 场景/825 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.528.0`（4,520,448 字节）。
- **托管CI**：`main` run 52885364974、标签 `v0.528.0` run 52885371294 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；未验证集群 placement 调度、非严格嵌套未知键、大小写字段名、UPDATE、typed async-nats、file/集群；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.527.0 状态更新：JetStream Stream 特性约束矩阵与检查顺序（S164）

- **实现**：`js_parse_create` 在解码级校验后新增 sealed → 500/10052 `stream configuration for create can not be sealed`（从 checkStreamCfg 后段前移）与 mirror_direct 无 mirror → 500/10052 `stream has no mirror but does have mirror direct`；checkStreamCfg 顺序对齐为 deny_purge&&allow_rollup → counter（移到 discard_new_per_subject 前）→ discard_new_per_subject → marker TTL → allow_msg_schedules（移到 persist async 前）→ persist_mode=async；counter 4 项、discard_new_per_subject 2 项、schedules discard、async persist 3 项文案与参考一致；保留 schedules/marker 自动置 allow_msg_ttl/allow_rollup_hdrs、清 deny_purge 归一化。
- **验证**：新增 websocket 官方差分 `stream_config_feature_constraints_match_reference_nats_server`（S164，21 个 raw STREAM.CREATE：5 成功 + 16 错误；5 个 STREAM.INFO 投影；含 sealed_with_rollup、counter_discard_new_per_order、schedules_discard_and_persist_order 首错顺序），1 event 与官方一致。lib 78、WebSocket 131、总 Rust 571、参考差分 407/1053（official async-nats 404 + raw3）、164 场景/820 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.527.0`（4,515,840 字节）。
- **托管CI**：`main` run 52879335690、标签 `v0.527.0` run 52879343543 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证真实 mirror 下 mirror_direct、counter 与 batched/discard_new_per 合法组合、marker/schedules 全组合、UPDATE 特性限制、非严格、typed async-nats、file/cluster；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.526.0 状态更新：JetStream Stream 版本元数据与所需 API level 归一化（S163）

- **实现**：`js_required_api_level` 扩展为按解码特性取最大值：`allow_batched` → 4；`allow_msg_counter`/`allow_atomic`/`allow_msg_schedules`/`persist_mode=async` → 2；`allow_msg_ttl` 或 `subject_delete_marker_ttl>0` → 1；否则 0（此前仅 0/1）。结合 S162 对请求 `_nats.level`/`_nats.ver` 的删除与末尾写入 `_nats.level=5`、`_nats.ver=2.15.4`、`_nats.req.level=required_level`，INFO metadata 与上游 `setStaticStreamMetadata`/`setDynamicStreamMetadata` 一致；用户伪造 `_nats.*` 被删除/覆盖，用户键保留。
- **验证**：新增 websocket 官方差分 `stream_metadata_required_api_level_matches_reference_nats_server`（S163，12 个 raw STREAM.CREATE 全部成功 + 12 个 STREAM.INFO 投影，含 file+async persist、atomic+batched=4、ttl+atomic=2、ttl+schedules=2、伪造 `_nats.*` 与 team），1 event 与官方一致。lib 78、WebSocket 130、总 Rust 570、参考差分 406/1052（official async-nats 403 + raw3）、163 场景/815 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.526.0`（4,515,840 字节）。
- **托管CI**：`main` run 52873833967、标签 `v0.526.0` run 52873841615 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证 UPDATE 的 metadata 保留/删除语义、CREATE/INFO 之外 API 响应的 `_nats.*`、`supportsRequiredApiLevel` 离线/升级语义、mirror/sources、非严格、typed async-nats、cluster；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.525.0 状态更新：JetStream Stream name/description/metadata 长度与 replicas 校验（S162）

- **实现**：`js_parse_create` 在 10056 后新增 name 路径分隔符检查（400/10128 `Stream name can not contain path separators`）；在 `js_validate_stream_create_config_fields` 后新增 `js_is_valid_asset_name`（500/10052 `stream name is required and can not contain '.', '*', '>', '\', '/'`）、name>255（`stream name is too long, maximum allowed is 255`）、description>4096（`stream description is too long, maximum allowed is 4096`）、metadata 删除请求中 `_nats.level`/`_nats.ver` 并计入 `_nats.req.level` 后总长>131072（`stream metadata exceeds maximum size of 131072 bytes`）；replicas >5 → 500/10052 `maximum replicas is 5`、<0 → 400/10133 `replicas count cannot be negative`（0→1 既有）。
- **验证**：新增 websocket 官方差分 `stream_config_name_description_metadata_replicas_match_reference_nats_server`（S162，14 个 raw STREAM.CREATE：5 成功 + 9 错误；5 个 STREAM.INFO 投影，含动态 255 字符 name、4096 description、131055 字节 metadata 值），1 event 与官方一致。lib 78、WebSocket 129、总 Rust 569、参考差分 405/1051（official async-nats 402 + raw3）、162 场景/810 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.525.0`（4,514,304 字节）。
- **托管CI**：`main` run 52868248947、标签 `v0.525.0` run 52868258459 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证 name 含 `.`/空白路由、metadata UTF-8 字节细节、请求自带 `_nats.level`/`_nats.ver` 删除探针、level 2/4 的 `_nats.req.level` 值、replicas 2–5 集群结果、UPDATE、typed async-nats、file/集群；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.524.0 状态更新：JetStream Stream 默认 subjects 与校验（S161）

- **实现**：`js_parse_create` 在 `subjects` 缺失/null/[] 时默认 `[stream name]` 并写入 config（修复此前自定义 400/10003）；非空时按上游顺序执行 `IsValidSubject`（500/10052 `invalid subject`）、seen 重复、`>` 捕获全部的 no-ack/replicas 规则、`$JS.>`/`$JSC.>`/`$NRG.>`/`$SYS.>` 保留命名空间（`$JS.EVENT.>`/`$SYS.ACCOUNT.>` 例外）与后续成对 `SubjectsCollide`（`subject %q overlaps with %q`，精确重复先触发 overlap）。新增 `js_is_valid_subject`/`js_subjects_collide` 等 helper；`STREAM.CREATE` handler 在 10058 后检查已有 stream subjects 碰撞返回 400/10065 `subjects overlap with an existing stream`。
- **验证**：新增 websocket 官方差分 `stream_config_subjects_match_reference_nats_server`（S161，26 个 raw STREAM.CREATE：7 成功 + 19 错误；7 个 STREAM.INFO 投影），1 event 与官方一致。lib 78、WebSocket 128、总 Rust 568、参考差分 404/1050（official async-nats 401 + raw3）、161 场景/805 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.524.0`（4,513,280 字节）。
- **托管CI**：`main` run 52862591444、标签 `v0.524.0` run 52862602905 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证 subjects 数组 null 元素、`>`/`$SYS.>`/`$JS.>` 在 no_ack=true 下的独立成功创建、subject_transform/republish/source、mirror/sources、UPDATE、typed async-nats、file/集群；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.523.0 状态更新：JetStream StreamConfig metadata 与 consumer_limits 嵌套解码（S160）

- **实现**：`js_validate_stream_create_config_fields` 末尾新增 `metadata`（`map[string]string`）校验：非对象 → 400/10025 `Go struct field StreamConfigRequest.metadata of type map[string]string`；map 值非字符串非 null → `metadata.<key> of type string`；null 值按 Go 零值归一化为 `""`。新增 `consumer_limits`（`StreamConsumerLimits`）校验：非对象 → `... consumer_limits of type server.StreamConsumerLimits`；子字段 kind/数值转换错误 → `StreamConfigRequest.consumer_limits.<field> of type time.Duration|int`（数值带原始字面量）；null/0 子字段删除以匹配 omitempty，非零含负数保留，非严格未知键删除。`js_stream_create_unknown_field` 扩展 strict 下 `consumer_limits` 嵌套未知键（10025 `invalid JSON: json: unknown field "<key>"`）。
- **验证**：新增 websocket 官方差分 `stream_config_metadata_and_consumer_limits_match_reference_nats_server`（S160，24 个 raw STREAM.CREATE：11 成功 + 13 错误；11 个 STREAM.INFO 投影），1 event 与官方一致。lib 78、WebSocket 127、总 Rust 567、参考差分 403/1049（official async-nats 400 + raw3）、160 场景/800 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.523.0`（4,507,648 字节）。
- **托管CI**：`main` run 52857127053、标签 `v0.523.0` run 52857138854 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证其他嵌套结构（placement/mirror/sources/subject_transform/republish）的严格未知字段与类型、metadata 转义/Unicode 键与大小限制、consumer_limits 对消费者创建的语义应用与范围、非严格嵌套未知字段探针、UPDATE、typed async-nats、file/集群；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.522.0 状态更新：JetStream StreamConfig pedantic 模式语义校验（S159）

- **实现**：`js_parse_create` 读取请求 `pedantic`（缺省 false）后再从 config 移除；默认值循环后 5 个 limits 归一化（`0`/`< -1` → -1；`pedantic && < -1` → 400/10157 `pedantic mode: <field> must be set to -1`）；以默认计算前 `duplicate_window_was_zero` 判断 `pedantic && 0<max_age<2m` → 400/10157 `pedantic mode: duplicate window cannot be bigger than max age`；标记 TTL `>=1s` 时 `allow_msg_ttl` 非 true → pedantic 500/10052 `subject delete marker cannot be set if message TTLs are disabled`、`allow_rollup_hdrs` 非 true → pedantic 500/10052 `subject delete marker cannot be set if roll-ups are disabled`；`allow_msg_schedules` 且 rollup 非 true → pedantic 500/10052 `message scheduling cannot be set if roll-ups are disabled`；非 pedantic 保留既有归一化并修复 limits 负值原样存储。
- **验证**：新增 websocket 官方差分 `stream_config_pedantic_semantics_match_reference_nats_server`（S159，18 个 raw STREAM.CREATE：9 成功 + 9 错误；9 个 STREAM.INFO 投影），1 event 与官方一致。lib 78、WebSocket 126、总 Rust 566、参考差分 402/1048（official async-nats 399 + raw3）、159 场景/795 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.522.0`（4,498,944 字节）。
- **托管CI**：`main` run 52851677031、标签 `v0.522.0` run 52851686055 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict、lim.Duplicates=0 且无 mirror/sources；未实现/未验证 max_duplicate_window 的 pedantic/limit 文案、mirror/sources 默认 duplicate window、mirror_direct pedantic、UPDATE、多错误首错顺序、非严格、typed async-nats、file/集群；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.521.0 状态更新：JetStream StreamConfig 时间字段语义校验（S158）

- **实现**：`js_parse_create` 默认值循环后、`deny_purge && allow_rollup` 检查前新增：`max_age<0` → 500/10052 `max age can not be negative`；`max_age!=0 && <100ms` → `max age needs to be >= 100ms`；`duplicate_window<0` → `duplicates window can not be negative`；`max_age!=0 && window>max_age` → `duplicates window can not be larger then max age`；`0<window<100ms` → `duplicates window needs to be >= 100ms`（移除后段重复检查）。`subject_delete_marker_ttl` 改为 `as_i64`：负值 → `subject delete marker TTL must not be negative`；`0<ttl<1s` → `subject delete marker TTL must be at least 1 second`；`>=1s` 保留 `allow_msg_ttl=true`、`allow_rollup_hdrs=true`、`deny_purge=false` 归一化。默认 `duplicate_window=min(max_age,120s)/120s` 经 INFO 验证。
- **验证**：新增 websocket 官方差分 `stream_config_time_semantics_match_reference_nats_server`（S158，17 个 raw STREAM.CREATE：9 成功 + 8 错误；9 个 STREAM.INFO 投影），1 event 与官方一致。lib 78、WebSocket 125、总 Rust 565、参考差分 401/1047（official async-nats 398 + raw3）、158 场景/790 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.521.0`（4,492,800 字节）。
- **托管CI**：`main` run 52846345170、标签 `v0.521.0` run 52846355511 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict、请求 pedantic 缺省 false；未实现/未验证 pedantic=true 的 duplicate window/标记 TTL 分支、max_duplicate_window 服务端限制、mirror/sources 默认、limits `<-1` pedantic、UPDATE、非严格、typed async-nats、file/集群；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.520.0 状态更新：JetStream StreamConfig 标量字段类型解码（S157）

- **实现**：`js_validate_stream_create_config_fields` 末尾新增 24 字段的 scalar_fields 表，按 Go string/int/int64/int32/uint64/time.Duration/bool 校验：kind 不匹配 → 400/10025 `Go struct field StreamConfigRequest.<field> of type <T>`；数值转换的小数/越界带原始数字字面量（int/int32/int64/uint64/time.Duration 范围）；`null` 为 no-op，删除键以复用默认值逻辑，使 INFO 投影与上游一致；修复候选此前 `.and_then(Value::as_i64/as_u64/as_bool).unwrap_or(默认值)` 导致的类型静默与 null 泄漏。
- **验证**：新增 websocket 官方差分 `stream_config_scalar_type_decoding_matches_reference_nats_server`（S157，39 个 raw STREAM.CREATE：3 成功 + 36 错误；3 个 STREAM.INFO 投影），1 event 与官方一致。lib 78、WebSocket 124、总 Rust 564、参考差分 400/1046（official async-nats 397 + raw3）、157 场景/785 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.520.0`（4,491,776 字节）。
- **托管CI**：`main` run 52840898757、标签 `v0.520.0` run 52840909776 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证标量 array/object 输入、指数/负数/重复键、metadata/consumer_limits/嵌套结构、subjects 默认、枚举 null、duplicates 与 max_age 等语义校验（实测上游 10052）、UPDATE、非严格、typed async-nats、file/集群；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.519.0 状态更新：JetStream StreamConfig 集合与枚举字段解码（S156）

- **实现**：新增 `js_validate_stream_create_config_fields`（在 S155 name/pedantic 校验后、既有 subjects/storage 逻辑前）：`subjects` 非数组 → 10025 `Go struct field StreamConfigRequest.subjects of type []string`，元素非字符串 → `StreamConfigRequest.subjects.<index> of type string`；`retention` RAW 精确匹配 limits/interest/workqueue、`storage` RAW 精确匹配 file/memory（改用上游 10025 `can not unmarshal %q`，移除旧自定义 10003）、`persist_mode` RAW 匹配 default/async/空串（default/空从 config 移除，INFO 省略）；`discard` RAW 转小写匹配 old/new 并归一化 config 为小写；`compression` 先字符串 decode（转义接受），未知算法 `invalid JSON: unknown compression algorithm`，非字符串 Go string 类型错误。
- **验证**：新增 websocket 官方差分 `stream_config_field_decoding_matches_reference_nats_server`（S156，28 个 raw STREAM.CREATE + 3 个 STREAM.INFO：8 成功 + 20 错误），1 event 与官方一致。lib 78、WebSocket 123、总 Rust 563、参考差分 399/1045（official async-nats 396 + raw3）、156 场景/780 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.519.0`（4,488,704 字节）。
- **托管CI**：`main` run 52834881712、标签 `v0.519.0` run 52834893618 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证 subjects 缺失/null/空数组默认（subjects=name）、数组 null 元素、mirror/sources 规则、重复/非法/重叠 subject、枚举 null、compression:null、非 ASCII 大小写、其余字段类型矩阵、嵌套结构、UPDATE、非严格、typed async-nats、file/集群；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.518.0 状态更新：JetStream STREAM.CREATE 请求顶层解码与 name 校验（S155）

- **实现**：新增 `js_decode_stream_config_request`（空体/null→零请求；非对象→10025 `server.StreamConfigRequest`；strict 语法错误带 offset、尾随值重写；非严格回退）与 `js_stream_create_unknown_field`（StreamConfig 38 字段 + pedantic 白名单）。`js_parse_create` 增加 strict 参数（取 `shared.config.jetstream_strict`），在既有 subjects/storage 校验前校验 `name` 字段类型、缺失/null/空/与 subject 不一致 → 400/10056、`pedantic` 仅 null/bool 合法，解码后从 config 移除 pedantic。
- **验证**：新增 websocket 官方差分 `stream_create_request_decode_matches_reference_nats_server`（S155 memory stream，19 个 raw STREAM.CREATE 探针：2 成功 + 17 错误），1 event 与官方一致。lib 78、WebSocket 122、总 Rust 562、参考差分 398/1044（official async-nats 395 + raw3）、155 场景/775 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.518.0`（4,480,512 字节）。
- **托管CI**：`main` run 52828890880、标签 `v0.518.0` run 52828900586 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE、默认 strict；未验证合法 name 但 subjects 缺失时的上游默认（subjects=name）、subjects 类型/元素/重复/重叠 subject、retention/discard/storage/compression/persist_mode 枚举 RAW 解码、数值/布尔字段类型、嵌套结构、非严格模式、STREAM.UPDATE、typed async-nats、file/集群；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.517.1 补丁：S66 connz 关闭记录稳定性（CI 测试稳定性）

- **修复**：`tests/websocket.rs` 的 S66 `connz_sort_subscriptions_detail_and_filters_match_reference_nats_server` 场景在关闭 alice 前显式调用 `alice_main.unsubscribe().await`、`_alice_extra.unsubscribe().await`、`_alice_queue.unsubscribe().await`，随后 `alice.flush().await` 再关闭客户端，消除 UNSUB 与 close 竞态导致 closed 记录 `s66-alice` 的 `subscriptions` 偶发 3 与官方 0 的差异。生产代码、事件内容与计数不变。
- **验证**：S66 定向官方差分连续 5 次通过；干净全量 Rust **561 passed / 0 failed**、参考差分 **397 passed / 0 failed，1043 normalized events**（official async-nats 394 + raw3）、154 场景/770 图；证据 `artifacts/verification/v0.517.1/native-windows/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.517.1`（4,479,488 字节）。
- **托管CI**：`main` run 52821300134、标签 `v0.517.1` run 52821313193 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **说明**：v0.517.0 的 tag CI（run 52817072294）成功，main CI（run 52817062835）因该 S66 关闭快照偶发差异失败；本补丁仅稳定测试，不改变生产行为。

## v0.517.0 状态更新：JetStream RFC3339 时间字段解码（S154）

- **实现**：新增 `js_go_rfc3339_parse_error` 复刻 Go `time.ParseError`（固定 layout `2006-01-02T15:04:05Z07:00`）：逐 token、小数秒（. 或 ,）、Z/±hh:mm 时区、月/日/时/分/秒范围、尾随文本；接入 `ConsumerConfig.opt_start_time`/`pause_until` 的 RAW 类型预校验（S153 `js_validate_consumer_config_types`）、`CONSUMER.PAUSE` 请求解析与 `STREAM.MSG.GET.start_time` 字段。非法字符串无论 deliver_policy 均在解码阶段返回 400/10025 `invalid JSON: parsing time ...`；修复候选仅在 by_start_time 返回 400/10003 及 PAUSE/MSG.GET 使用短文案的问题。
- **验证**：新增 websocket 官方差分 `consumer_time_field_errors_match_reference_nats_server`（S154 memory stream，34 探针：28 个 CONSUMER.CREATE、4 个 CONSUMER.PAUSE、2 个 STREAM.MSG.GET）：非法时间 26 个、成功 8 个（含合法小数秒、偏移、零时间、null+all），1 event 与官方一致。lib 78、WebSocket 121、总 Rust 561、参考差分 397/1043（official async-nats 394 + raw3）、154 场景/770 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.517.0`（4,479,488 字节）。
- **仍未达到 1.0**：仅 memory stream、单机、单账户 `$G`、raw 请求、默认 strict、上述字段；未验证 `DIRECT.GET` 的 start_time、其他 API 时间字段、逗号小数分隔、负偏移、闰秒、极端年份、多错误首错顺序、含引号/反斜杠值、typed async-nats、update、集群；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.516.0 状态更新：JetStream 消费者配置字段类型解码（S153）

- **实现**：`js_parse_consumer_config_with_limits` 在 config 解析/默认值前，以 RAW config 逐键调用 `js_validate_consumer_config_types`，按 Go 字段类型校验 string、bool、int、time.Duration、uint64、[]string、[]time.Duration、map[string]string、*time.Time；不匹配返回 400/10025 Go `UnmarshalTypeError` 文案（标量 `Go struct field CreateConsumerRequest.config.<field>`；数组元素 `CreateConsumerRequest.config.<field>.<index>`；map 值 `Go struct field CreateConsumerRequest.config.metadata.<key>`；int/uint64/time.Duration 的浮点/越界/负 uint 带数值原文）。
- **验证**：新增 websocket 官方差分 `consumer_config_type_errors_match_reference_nats_server`（S153 memory stream，38 个 raw CREATE 错误类型探针：时长 5、int 8、uint 3、bool 5、string 7、集合 8、time 2）：全部 400/10025，1 event 与官方一致。lib 78、WebSocket 120、总 Rust 560、参考差分 396/1042（official async-nats 393 + raw3）、153 场景/765 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.516.0`（4,474,368 字节）。
- **托管CI**：`main` run 52809202238、标签 `v0.516.0` run 52809213399 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、单机、单账户 `$G`、raw 新式 CREATE、默认 strict；未验证全部字段 null 行为、非法 RFC3339 时间字符串完整 Go 文案、uint64 大数边界全部取值、指数/1.0 浮点文案、多个元素错误首错顺序、重复键、未知字段与类型错误优先级、大小写字段名、非 ASCII、typed async-nats、DURABLE.CREATE/旧式/update、API level 412、集群；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.515.0 状态更新：JetStream 消费者枚举与 action 原始 JSON 字节保真（S152）

- **实现**：`js_parse_consumer_config_with_limits` 通过 `JsOrderedJsonObject` 读取 action 与 config 枚举的原始 RAW JSON 值。`ConsumerAction` 仅接受原始字节 `""`/`"create"`/`"update"`；`AckPolicy`/`ReplayPolicy`/`DeliverPolicy` 按原始字节集合精确匹配（失败 `can not unmarshal %q`，`"undefined"` 仍归一化 all）；`PriorityPolicy` 按原始字节匹配（失败 `unknown priority policy: %v`）。转义合法写法（如 `"expl\u0069cit"`）按上游拒绝，错误文案保留原始反斜杠转义；action update 等后续业务语义不变。
- **验证**：新增 websocket 官方差分 `consumer_enum_raw_json_matches_reference_nats_server`（S152 memory stream，28 个 raw CREATE 探针）：6 个成功 + 22 个错误（action update 不存在→10149；10 个 action 原始值错误；6 个 ack；1 replay；1 deliver；3 priority），1 event 与官方一致。lib 78、WebSocket 119、总 Rust 559、参考差分 395/1041（official async-nats 392 + raw3）、152 场景/760 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.515.0`（4,468,224 字节）。
- **托管CI**：`main` run 52802791486、标签 `v0.515.0` run 52802803061 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、单机、单账户 `$G`、raw 新式 CREATE、默认 strict；未验证转义字段名、重复枚举键、多错误优先级/键序、其余合法枚举值创建、非 ASCII 转义、action update 对已存在消费者成功路径、DURABLE.CREATE/旧式、API level 412、typed async-nats、集群；S151 嵌套未知字段/连续 JSON、S150 pin/advisory/signalNewMessages、S149 起始位置选择、S148 其余 action 值等其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.514.0 状态更新：JetStream 消费者创建请求顶层解码与 stream_name 校验（S151）

- **实现**：`js_parse_consumer_config_with_limits` 按 Go `unmarshalRequest` 语义处理空体（EOF→零请求）、顶层 null、顶层非对象（10025 `server.CreateConsumerRequest`）与语法错误（strict 带 `at offset N`，非严格回退 `json.Unmarshal`）；strict 模式检测顶层与 `config` 未知字段（10025 `json: unknown field`）。`JsConsumerLimitContext` 新增 `api_subject_stream` 与 `strict`（取 `shared.config.jetstream_strict`，默认 true），`stream_name` 缺失/null/空/与 subject stream 不一致 → 400/10056；非字符串 → 10025 Go 字段类型文案。`config` 缺失/null 改为零值对象（不再返回 400/10003），非对象 → 10025 `server.ConsumerConfig` 类型文案；`pedantic` 仅 null/bool 合法；`ack_policy` 缺失默认由 explicit 修正为上游零值 none，pull 零值配置投影 ack none、max_waiting 512、max_ack_pending/ack_wait 省略。
- **验证**：新增 websocket strict 与 non-strict 两个官方差分 `consumer_create_request_decode_matches_reference_nats_server` 与 `consumer_create_request_non_strict_decode_matches_reference_nats_server`（S151 memory stream，配置 `strict: true/false`）：各 30 个 raw CREATE 探针 + 4 个 CONSUMER.INFO；strict 25 错/5 成功、non-strict 23 错/7 成功；2 event 与官方一致。lib 78、WebSocket 118、总 Rust 558、参考差分 394/1040（official async-nats 391 + raw3）、151 场景/755 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.514.0`（4,465,664 字节）。
- **托管CI**：`main` run 52796417521、标签 `v0.514.0` run 52796432861 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、单机、单账户 `$G`、raw 新式 CREATE + INFO、pull ephemeral 零值配置；未验证嵌套未知字段、多错误优先级/键序、重复键、连续多 JSON 值、转义 action、DURABLE.CREATE/旧式/update、push/durable 零值、API level 412、typed async-nats、集群；S150 pin/advisory/signalNewMessages、S149 起始位置选择、S148 其余 action 值等其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.513.0 状态更新：JetStream 消费者 UNPIN API 校验（S150）

- **实现**：`handle_js_api` 新增 `$JS.API.CONSUMER.UNPIN.<stream>.<consumer>`（恰两个 token）分支；新增 `js_parse_consumer_unpin_request` 复刻 Go `json.Unmarshal` 非 strict 语义（空体/语法/顶层与 `group` 类型错误 → 400/10025 Go 原文；`group` 缺失/null/空 → 10025 `invalid JSON: consumer group not specified`；组名不匹配 `^[a-zA-Z0-9/_=-]{1,16}$` → 10162）。按上游顺序校验 stream（404/10059）、consumer（404/10014）、`priority_groups` 未配置（400/10160），成功返回仅含 `type` 的 `consumer_unpin_response`。
- **验证**：新增 websocket 官方差分 `consumer_unpin_validation_matches_reference_nats_server`（S150 memory stream，raw create durable pull C1：explicit、prioritized、groups [g1]）：17 个 UNPIN 探针为 14 个错误 + 3 个成功（已配置组、忽略未知字段、大小写键 `Group`），1 event 与官方一致。lib 78、WebSocket 116、总 Rust 556、参考差分 392/1038（official async-nats 389 + raw3）、150 场景/750 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.513.0`（4,451,840 字节）。
- **托管CI**：`main` run 52788362532、标签 `v0.513.0` run 52786704719 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、单机、单账户 `$G`、raw 请求、单个 durable pull consumer；未实现真实 pinned id 解除、unpinned advisory、`signalNewMessages`、overflow/pinned_client 策略、组配置删除、严格 JSON、API level 412、domain API、typed async-nats、集群/leaf/gateway；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.512.0 状态更新：JetStream 消费者交付策略起始位置冲突（S149）

- **实现**：`js_select_starting_sequence` 在 `DeliverByStartTime` + `opt_start_seq != 0` 时，错误文案修正为与上游一致：`consumer delivery policy is deliver by start time, but optional start start sequence is also set`（上游 `badStart("by start time", "start sequence")` 的重复 `start`）。其余 10094 分支沿用既有实现。
- **验证**：新增 websocket 官方差分 `consumer_delivery_policy_start_conflicts_match_reference_nats_server`（S149 memory stream S149，raw create 17 个请求）：13 个 400/10094 错误（all/last/new + opt_start_seq/opt_start_time；by_start_sequence 缺 seq 与带 time；by_start_time 缺 time 与带 seq；last_per_subject + seq/time/缺 filter）与 4 个成功（all_ok、byseq_ok opt_start_seq=1、bytime_ok opt_start_time=2026-01-01T00:00:00Z、lastper_ok filter_subject=s149.>），1 event 与官方一致。lib 78、WebSocket 115、总 Rust 555、参考差分 391/1037（official async-nats 388 + raw3）、149 场景/745 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.512.0`（4,447,744 字节）。
- **托管CI**：`main` run 52778643455、标签 `v0.512.0` run 52778657006 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、raw create、ephemeral pull consumer、explicit、单账户 `$G`、单机；仅验证 `opt_start_seq=1`、固定 RFC3339 时间、`filter_subject` 单值/空；未验证 `opt_start_seq=0`/负数、空/非法时间、`filter_subjects` 数组下 `last_per_subject`、start 超出 stream 范围、update 路径组合、typed async-nats、workqueue/interest retention；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.511.0 状态更新：JetStream 消费者 API action 语义（S148）

- **实现**：`js_parse_consumer_config_with_limits` 顶部校验请求 `action` ∈ {"", "create", "update"}，非法 → 400/10025 `invalid JSON: unknown consumer action: <raw JSON>`。`handle_js_api` 以 `update_action = action 为空或 update` 统一 create_or_update/update 路径；UPDATE 分支未找到消费者 → 400/10149 `consumer does not exist`；通用 existing 分支在 action=create 且 `existing.config != config` → 400/10148 `consumer already exists`（同配置成功）；缺省 action 对已存在消费者执行更新。
- **验证**：新增 websocket 官方差分 `consumer_action_semantics_match_reference_nats_server`（S148 memory stream S148，raw 序列）：CREATE C1 `action="create"` 缺失→成功、同配置再次 create→成功、max_deliver=3→400/10148；UPDATE M1（不存在）→400/10149；UPDATE C1 max_deliver=4→成功（INFO 4）；缺省 action C1 max_deliver=5→成功（INFO 5）；`action="bogus"`→400/10025 `invalid JSON: unknown consumer action: "bogus"`；1 event 与官方一致。lib 78、WebSocket 114、总 Rust 554、参考差分 390/1036（official async-nats 387 + raw3）、148 场景/740 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.511.0`（4,447,744 字节）。
- **托管CI**：`main` run 52770383480、标签 `v0.511.0` run 52770400375 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、raw create/update、durable push、explicit、单账户 `$G`、单机；未验证显式空字符串/数字/null/带转义字符串 action 文案、create 相同配置但 metadata 仅动态键差异、`copyConsumerMetadata` 版本字段细节、ephemeral create_or_update 创建、workqueue/interest retention、update 不可变字段与 action 组合、删除/离线消费者、集群 ActionCreate/ActionUpdate、S147 ack_wait 组合、S146 其余 policy 值、S145 空 token/`foo*bar`、S144 subject filter 组合、S143 多字节/update、Direct 合法语义、Sourcing、priority 完整功能、no_responders、file store/重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.510.0 状态更新：JetStream 消费者 ack_wait 负值校验（S147）

- **实现**：`js_parse_consumer_config_with_limits` 将 `ack_wait_zero` 由 `as_u64` 改为 `as_i64`，仅缺失/0 走默认（explicit/all 补 30s、其他移除）；负值保留。在 BackOff 负值（10184）之后、ack flow_control 之前检查 `ack_wait < 0` → 400/10183 `consumer ack wait needs to be positive`（上游 `NewJSConsumerAckWaitNegativeError`，在 `setConsumerConfigDefaults` 之后）。
- **验证**：新增 websocket 官方差分 `consumer_ack_wait_negative_validation_matches_reference_nats_server`（S147 memory stream S147，raw create）：2 个错误——NEG `ack_wait=-1` + `ack_policy="explicit"`→400/10183、NEGNONE `ack_wait=-5` + `ack_policy="none"`→400/10183；1 个成功——POS `ack_wait=100000000`，INFO `ack_wait=100000000`；1 event 与官方一致。lib 78、WebSocket 113、总 Rust 553、参考差分 389/1035（official async-nats 386 + raw3）、147 场景/735 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.510.0`（4,446,720 字节）。
- **托管CI**：`main` run 52761005300、标签 `v0.510.0` run 52761016697 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、raw create、pull、单账户 `$G`、单机；未验证负数与 BackOff/pedantic 的组合（覆盖后优先级）、`ack_policy=flow_control` 下负数、`ack_wait` 极端 i64、缺失/null/字符串类型、更新路径、typed async-nats 客户端、S146 policy 解码其余值、S145 空 token/`foo*bar`/数字 policy、S144 subject filter 组合、S143 多字节/update、Direct 合法语义、Sourcing、priority 完整功能、filter 与 stream subjects 包含关系、no_responders、file store/重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.509.0 状态更新：JetStream 消费者 deliver_policy/priority_policy 枚举解码（S146）

- **实现**：`js_parse_consumer_config_with_limits` 在 config 解析后把 `deliver_policy` 并入枚举检查（`all`/`last`/`new`/`by_start_sequence`/`by_start_time`/`last_per_subject`/`undefined`），非法 → 400/10025 `invalid JSON: can not unmarshal "<raw>"`；`undefined` 规范化为 `all`。随后校验 `priority_policy` ∈ {none, overflow, pinned_client, prioritized}，非法 → 400/10025 `invalid JSON: unknown priority policy: <raw JSON>`。
- **验证**：新增 websocket 官方差分 `consumer_deliver_and_priority_policy_decoding_match_reference_nats_server`（S146 memory stream S146，raw create）：2 个错误——DELBAD `deliver_policy="bogus"`→400/10025 `invalid JSON: can not unmarshal "\"bogus\""`、PRIBAD `priority_policy="bogus"`→400/10025 `invalid JSON: unknown priority policy: "bogus"`；1 个成功——DELUNDEF `deliver_policy="undefined"`，INFO `deliver_policy="all"`；1 event 与官方一致。lib 78、WebSocket 112、总 Rust 552、参考差分 388/1034（official async-nats 385 + raw3）、146 场景/730 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.509.0`（4,446,720 字节）。
- **托管CI**：`main` run 52754650764、标签 `v0.509.0` run 52754661774 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机；未验证数字/null/空字符串/带转义字符串的解码文案、deliver_policy 其余 6 个合法值的创建语义、priority_policy 其余 3 个合法值的优先级校验组合、priority_groups 类型错误、undefined 更新路径、S145 空 token/`foo*bar`/数字 policy、file store/重启恢复、pause/inactive、heartbeat/重连、priority 完整功能、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.508.1 补丁：S79 connz 关闭记录稳定性（CI 测试稳定性）

- **变更**：S79 `connz_auth_metadata_and_mqtt_filter` 场景在关闭 s79-b 前，由 `drop(sub_b)` 尽力 UNSUB 改为显式 `sub_b.unsubscribe().await` + `client_b.flush().await`，确保 UNSUB 已被服务器处理后再关闭连接。生产代码、事件内容与计数不变。
- **根因**：v0.508.0 main run 52745450495 attempt 1 在 `connz_auth_metadata_and_mqtt_filter_match_reference_nats_server` 失败：closed_auth 中候选 s79-b `subscriptions=0`/`subscriptions_list=null`，官方 reference 为 `subscriptions=1`/`["s79.b"]`，async-nats subscriber drop 的 UNSUB 与连接 close 顺序不定；tag run 52745462431 success。
- **验证**：全量 Rust **551 passed / 0 failed**、参考差分 **387 passed / 0 failed，1033 normalized events**（official async-nats 384 + raw3）、145 场景/725 图；S79 定向连续 3 次通过；证据 `artifacts/verification/v0.508.1/native-windows/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.508.1`（4,444,672 字节）。
- **托管CI**：`main` run 52749310282、标签 `v0.508.1` run 52749321380 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅测试稳定性补丁，不改变 S145 及此前能力边界；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.508.0 状态更新：JetStream 消费者 deliver 通配符与 ack/replay policy 枚举（S145）

- **实现**：`js_parse_consumer_config_with_limits` 在 config 解析后校验 `ack_policy ∈ {none, all, explicit, flow_control}`、`replay_policy ∈ {instant, original}`；枚举外值返回 400/10025 `invalid JSON: can not unmarshal` + Go `%q` 形式的原始 JSON 值（如 `"\"bogus\""`）。push 分支在 10112/10081 之前检查 `contains_wildcard(deliver_subject)`（仅整 token `*`/`>`）→ 400/10079 `consumer deliver subject has wildcards`。
- **验证**：新增 websocket 官方差分 `consumer_deliver_wildcards_and_policy_enums_match_reference_nats_server`（S145 memory stream S145，raw create）：4 个错误——DELSTAR `deliver_subject="s145.*"`→400/10079、DELGT `s145.>`→400/10079、ACKBAD `ack_policy="bogus"`→400/10025 `invalid JSON: can not unmarshal "\"bogus\""`、REPLAYBAD `replay_policy="bogus"`→400/10025；1 个成功——DELOK `deliver_subject="s145deliver"`，INFO `deliver_subject="s145deliver"`/`ack_policy="explicit"`/`replay_policy="instant"`；1 event 与官方一致。lib 78、WebSocket 111、总 Rust 551、参考差分 387/1033（official async-nats 384 + raw3）、145 场景/725 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.508.0`（4,444,672 字节）。
- **仍未达到 1.0**：仅 memory stream、raw create、push/pull、explicit/默认值、单账户 `$G`、单机；未验证非法 subject 空 token（10112）、通配符与循环/保留前缀优先级、`foo*bar` 字面量、`deliver_policy` 枚举、数字/null/空字符串枚举解码文案、有效 `replay_policy="original"`、更新路径、typed async-nats 客户端、file store/重启恢复、pause/inactive、heartbeat/重连、priority、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.507.0 状态更新：JetStream 新式 subject filter API 校验（S144）

- **实现**：`js_parse_consumer_config_with_limits` 在 config/pedantic 之后、description 校验之前，当 `subject_filter`（新式 subject name 后的 filter token）存在时：payload `filter_subjects` 数组非空 → 400/10137 `consumer with multiple subject filters cannot use subject based API`；payload `filter_subject`（缺失或空视为 `""`）不等于 `subject_filter` → 400/10131 `Consumer create request did not match filtered subject from create subject`；匹配时继续后续校验并保持 INFO `filter_subject` 投影。
- **验证**：新增 websocket 官方差分 `consumer_subject_filter_api_matches_reference_nats_server`（S144 memory stream S144，raw create）：4 个错误——MISMATCH `filter_subject="s144.a"` 与 subject filter `s144.>` 不等→400/10131、MISSING 无 `filter_subject`→400/10131、MULTI `filter_subjects=["s144.a","s144.b"]`→400/10137、ONELIST `["s144.a"]`→400/10137；1 个成功——MATCHOK `filter_subject="s144.>"`，INFO `filter_subject="s144.>"`/`filter_subjects=null`；1 event 与官方一致。lib 78、WebSocket 110、总 Rust 550、参考差分 386/1032（official async-nats 383 + raw3）、144 场景/720 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.507.0`（4,442,624 字节）。
- **托管CI**：`main` run 52740126980、标签 `v0.507.0` run 52740138506 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机；未验证空字符串 `filter_subject` 与缺失的区别、subject filter 含 `>`/`*` 的进一步组合、与 S141 重叠/S143 长度等其他错误的优先级、更新路径、typed async-nats subject filter API、file store/重启恢复、pause/inactive、heartbeat/重连、priority、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.506.1 补丁：S137 ACK 快照稳定性（CI 测试稳定性）

- **变更**：`tests/websocket.rs` 新增 `s137_wait_ok_settled`（10s 预算、20ms 间隔轮询 CONSUMER.INFO）并在记录 S137 `ok_info` 前使用，等待 `delivered_stream_seq=2`/`delivered_consumer_seq=2`/`ack_floor_stream_seq=2`/`ack_floor_consumer_seq=2`/`num_pending=0`/`num_ack_pending=0`/`num_redelivered=0`；超时返回最后快照供断言。生产代码、事件内容与计数不变。
- **根因**：v0.506.0 tag run 52731448650 attempt 1 在 `pull_request_limits_match_reference_nats_server` 失败：官方 reference 的 `ok_info` 为 `ack_floor_consumer_seq=0`/`num_ack_pending=2`/`delivered_consumer_seq=2`，候选已为 `ack_floor_consumer_seq=2`/`num_ack_pending=0`；ACK flush 后立即读取存在快照竞态。main run 52731440947 成功。
- **验证**：全量 Rust **549 passed / 0 failed**、参考差分 **385 passed / 0 failed，1031 normalized events**（official async-nats 382 + raw3）、143 场景/715 图；S137 定向连续 2 次通过；证据 `artifacts/verification/v0.506.1/native-windows/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.506.1`（4,442,112 字节）。
- **托管CI**：`main` run 52734939181、标签 `v0.506.1` run 52734947978 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅测试稳定性补丁，不改变 S143 及此前能力边界；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.506.0 状态更新：JetStream 消费者名称/描述长度与 durable 资产字符（S143）

- **实现**：`js_parse_consumer_config_with_limits` 在 config 解析后检查 `description.len() > 4*1024` → 400/10107 `consumer description is too long, maximum allowed is 4096`。在 Direct 守卫与 10132 之前校验有效 consumer name 与 payload `durable_name` 的 `is_valid_asset_name`，分别返回 500/10052 `consumer name can not contain '.', '*', '>', '\\', '/'` 与 `consumer durable name can not contain '.', '*', '>', '\\', '/'`；parse 末尾（对应上游 `addConsumerWithAction`）检查 durable 名称长度 >255 → 400/10102 `consumer name is too long, maximum allowed is 255`。新增 lib 单测 `consumer_durable_asset_chars_use_the_durable_error_message`。
- **验证**：新增 websocket 官方差分 `consumer_name_and_description_limits_match_reference_nats_server`（S143 memory stream S143，raw create）：2 个错误——DESCERR description 4097 个 `d`→400/10107、DURABLE 256 个 `d`→400/10102；2 个成功——DESCOK description 4096 个 `d`（INFO `name_len=6`/`description_len=4096`）、durable 255 个 `e`（INFO `name_len=255`/`description_len=null`）；1 event 与官方一致。lib 78、WebSocket 109、总 Rust 549、参考差分 385/1031（official async-nats 382 + raw3）、143 场景/715 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.506.0`（4,442,112 字节）。
- **仍未达到 1.0**：仅 memory stream、raw create、pull/durable push、explicit、单账户 `$G`、单机；仅 ASCII 4096/4097 与 255/256 边界，未验证多字节 UTF-8、空 description、更新路径、ephemeral 名长度、API 路由下 durable 专属报错（名称校验可能先行）、Direct 合法语义、Sourcing、priority、filter 与 stream subjects 包含关系、no_responders、subject-filter 形态、file store/重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.505.2 补丁：rate-limit 持久化测试等待（CI 测试稳定性）

- **变更**：在 v0.505.1 的 S133 PBO 轮询修复基础上，`src/server.rs` lib 测试 `rate_limit_reserved_message_is_persisted_for_restart` 的首次交付等待由 8s 扩大到 30s、持久化轮询窗口由 10s 扩大到 30s（断言文案同步为 30s）；生产代码、事件内容与计数不变。
- **根因**：v0.505.1 tag run 52721970888 attempt 1 在 lib 测试失败 `rate reservation was not persisted within 10s`；main run 52721957981 completed successfully。测试轮询原子替换快照等待 maintenance tick 持久化速率保留，重负载 runner 下 10s 窗口不足。
- **验证**：全量 Rust **547 passed / 0 failed**、参考差分 **384 passed / 0 failed，1030 normalized events**（official async-nats 381 + raw3）、142 场景/710 图；S133 定向连续 2 次通过；rate 测试定向连续 2 次通过（2.47s/2.48s）；证据 `artifacts/verification/v0.505.2/native-windows/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.505.2`（4,441,600 字节）。
- **托管CI**：`main` run 52725585530、标签 `v0.505.2` run 52725598306 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：仅测试稳定性补丁，不改变 S142 及此前能力边界；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.505.1 补丁：S133 PBO 快照稳定性（CI 测试稳定性）

- **变更**：`tests/websocket.rs` 新增 `s133_wait_pbo_settled`（10s 预算、20ms 间隔轮询 CONSUMER.INFO）并在记录 `final_pbo` 前使用，等待 `delivered_stream_seq=1`/`delivered_consumer_seq=5`/`ack_floor_stream_seq=1`/`ack_floor_consumer_seq=5`/`num_pending=0`/`num_ack_pending=0`/`num_redelivered=0`；超时返回最后快照供断言。生产代码、事件内容与计数不变。
- **根因**：v0.505.0 docs main run 52717146152 在 `pull_backoff_schedule_and_update_validation_match_reference_nats_server` 失败：官方 reference 的 `final_pbo` 为 `ack_floor_consumer_seq=0`/`num_ack_pending=1`/`num_redelivered=1`，候选已为 `ack_floor_consumer_seq=5`/`num_ack_pending=0`；ACK flush 后立即读取 CONSUMER.INFO 存在快照竞态。
- **验证**：全量 Rust **547 passed / 0 failed**、参考差分 **384 passed / 0 failed，1030 normalized events**（official async-nats 381 + raw3）、142 场景/710 图；S133 定向连续 2 次通过；证据 `artifacts/verification/v0.505.1/native-windows/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.505.1`（4,441,600 字节）。
- **边界**：仅测试稳定性补丁，不改变 S142 及此前能力边界；其余缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.505.0 状态更新：JetStream 消费者采样频率与 Direct 模式校验（S142）

- **实现**：`js_parse_consumer_config_with_limits` 在 S140 API 名称校验后增加 Direct 守卫：`direct=true` 且 `deliver_subject` 缺失/空 → 400/10090 `consumer direct requires a push based consumer`；payload `durable_name` 非空 → 400/10091 `consumer direct requires an ephemeral consumer`。在 metadata 校验前增加采样校验：`sample_freq` 非空时 `strip_suffix('%')` 后按 `i64` 解析；解析失败 → 400/10095 `failed to parse consumer sampling configuration: strconv.Atoi: parsing "<trimmed>": invalid syntax|value out of range`；解析成功但值 <0 → 400/10095 `failed to parse consumer sampling configuration: <nil>`（复刻 Go `NewJSConsumerInvalidSamplingError(err)` 的 nil 文案）。合法 Direct 投递语义未实现。
- **验证**：新增 websocket 官方差分 `consumer_sampling_and_direct_validation_match_reference_nats_server`（S142 memory stream S142，raw create）：5 个采样错误——SALPHA `abc`→400/10095 invalid syntax、SPERCENT `10%%`→`... parsing "10%": invalid syntax`、SNEG `-1`→`... <nil>`、SRANGE `99999999999999999999`→`... value out of range`、SEMPTY `%`→`... parsing "": invalid syntax`；2 个 Direct 错误——SDIRECTP `direct=true` 无 deliver_subject→400/10090、SDIRECTD `DURABLE.CREATE` + `durable_name=SDIRECTD` + `deliver_subject=s142dd` + `direct=true`→400/10091；3 个采样成功——SALEP `10%`、SALED `10`、SALEO `100%`，CONSUMER.INFO `sample_freq` 分别投影 `10%`/`10`/`100%`；1 event 与官方一致。lib 77、WebSocket 108、总 Rust 547、参考差分 384/1030（official async-nats 381 + raw3）、142 场景/710 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.505.0`（4,441,600 字节）。
- **托管CI**：`main` run 52715384204、标签 `v0.505.0` run 52715392012 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机；采样仅 `abc`/`10%%`/`-1`/超 i64/`%`/`10%`/`10`/`100%`，未验证前导 `+`、空白、多字节字符、恰好 i64 边界、更新路径采样校验与采样实际生效语义（哪些 ACK 被采样、NUM_ACK_PENDING 等）；Direct 仅验证两个非法守卫，未实现也未验证合法 Direct 消费者（push ephemeral 的 Direct 投递、DIRECT.GET、集群 direct、direct 标志更新）；未覆盖 filter 与 stream subjects 包含关系、no_responders、subject-filter 形态、update 路径、file store/重启恢复、pause/inactive、heartbeat/重连、priority、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.504.0 状态更新：JetStream 消费者 filter 合法性与重叠、metadata 长度（S141）

- **实现**：`js_parse_consumer_config_with_limits` 在 filter 组装后构造有效 filter 列表（非空 `filter_subjects`，否则 `filter_subject`）；逐条 `is_valid_subject` 非法 → 500/10052 `invalid subject`（上游 `NewJSStreamInvalidConfigError(ErrBadSubject)`）；两两 `filter_covers(other, subject)`（等价上游 `subjectIsSubsetMatch(subject, ssubject)`）重叠 → 400/10138 `consumer subject filters cannot overlap`；metadata 追加静态键后 `Σ(len(key)+len(value)) > 128*1024` → 400/10135 `consumer metadata exceeds maximum size of 128KB`；有效名称与 payload `durable_name` 非空不等 → 400/10132（API 路径由 S140 的 10017/10018/10020 先行拦截）。
- **验证**：新增 websocket 官方差分 `consumer_filter_validation_and_metadata_limit_match_reference_nats_server`（S141 memory stream S141，raw create）7 错误——BADSUBJ `filter_subject="bad..subject"`→500/10052、BADLIST `["s141.a","bad..x"]`→500/10052、OVERLAP1 `["s141.>","s141.a"]`→400/10138、OVERLAP2 `["s141.a","s141.>"]`→400/10138、OVERLAP3 `["s141.>","s141.>"]`→400/10138、OVERLAP4 `["s141.*","s141.a"]`→400/10138、BIGMETA `{"a": 140000 个 x}`→400/10135；3 成功——FILTER `s141.>`、MULTI `["s141.a","s141.b"]`、META `{"k":"v"}`；1 event 与官方一致。新增 lib 单测 `consumer_durable_and_name_mismatch_is_rejected_defensively`（NAME1/DUR1→400/10132，SAME/SAME 成功）。lib 76→77、WebSocket 106→107、总 Rust 546、参考差分 383/1029（official async-nats 380 + raw3）、141 场景/705 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.504.0`（4,439,552 字节）。
- **托管CI**：`main` run 52709804844、标签 `v0.504.0` run 52709812375 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机；filter 仅空 token 非法与 `>`/`*`/重复/顺序重叠，未验证 filter 与 stream subjects 包含关系（上游此处不要求）、no_responders、subject-filter 形态、update 路径；metadata 仅 140000 字符与小 map，不做恰好 128KB 边界差分（候选静态键比上游多 `_nats.level`/`_nats.ver`，阈值差 27 字节）；10132 在 API 路径不可达（S140 先行返回 10017/10018/10020），仅直接解析单测；未覆盖 file store/重启恢复、pause/inactive、heartbeat/重连、priority、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.503.0 状态更新：JetStream 消费者 API 名称路由语义（S140）

- **实现**：`JsConsumerLimitContext` 新增 `api_consumer_name: Option<String>`、`api_durable_route: bool`、`api_legacy_ephemeral: bool`。`handle_js_api` 区分 `CONSUMER.DURABLE.CREATE.*.*`（恰好 7 token；非 7 token 形状不匹配上游订阅，候选改为静默无响应）、`CONSUMER.CREATE.*`（5 token 旧式 ephemeral）与 `CONSUMER.CREATE.*.>`（6+ token 新式），并对 subject 派生名称与旧式 payload `name` 检查 `/`、`\`（400/10127）。`js_parse_consumer_config_with_limits` 按路由校验 payload `durable_name`：durable 路由为空 → 400/10018 `consumer expected to be durable but a durable name was not set`；durable 或新式非空且与 subject 名称不一致 → 400/10017 `consumer name in subject does not match durable name in request`；旧式 ephemeral 非空 → 400/10020 `consumer expected to be ephemeral but a durable name was set in request`。新式/durable 路由的有效名称改为 subject token（忽略 payload `name`，CONSUMER.INFO `config.name` 投影为 subject 名）；旧式 ephemeral 仍以 payload `name` 为有效名称；随后沿用 S139 名称资产/默认/limits 校验。
- **验证**：新增 websocket 官方差分 `consumer_api_name_routing_matches_reference_nats_server`（S140 memory stream S140，raw request 直接指定 subject）：6 个错误——`DURABLE.CREATE.S140.DMISS`（无 `durable_name`）→400/10018；`DURABLE.CREATE.S140.DMIS2`（`durable_name=OTHER`）→400/10017；`CREATE.S140.NEWM`（`durable_name=OTHER`）→400/10017；`CREATE.S140`（旧式、`durable_name=LEG`）→400/10020；`CREATE.S140`（旧式、`name=bad/name`）→400/10127；`DURABLE.CREATE.S140.bad/name`→400/10127；7 个成功与 CONSUMER.INFO `name`/`durable_name`/`deliver_subject`/`num_replicas`——`CREATE.S140.SUBJ`（payload `name=PAYLOAD`）→INFO name=SUBJ、durable 省略；`CREATE.S140.SUBJ2`（payload `name=bad/name`）→name=SUBJ2；`CREATE.S140.NDUR`（`durable_name=NDUR`）→name/durable=NDUR；`DURABLE.CREATE.S140.D1`→name/durable=D1；`CREATE.S140.EPH`→name=EPH、durable 省略；`CREATE.S140`（旧式、`name=LEGOK`）→name=LEGOK；`DURABLE.CREATE.S140.D2`（payload `name=IGNORED`、`durable_name=D2`）→name/durable=D2；错误 type=`consumer_create_response`、逐字段 code/err_code/description；1 event 与官方一致；lib 76、WebSocket 105→106、总 544、ref 382/1028（official 379 + raw3）、140 场景/700 图。`DURABLE.CREATE` 非恰好 7 token 的 subject 形状在上游无订阅、无响应（候选静默）；`10016` 在该 API 路径不可达，未纳入差分。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.503.0`（4,439,552 字节）。
- **托管CI**：`main` run 52704714043、标签 `v0.503.0` run 52704722783 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、raw request、explicit、单账户 `$G`、单机；subject 仅 `CREATE.<stream>`（5 token）、`CREATE.<stream>.<name>`（6 token）、`DURABLE.CREATE.<stream>.<durable>`（7 token）；payload 仅 `name`/`durable_name` 一致/不一致/缺失与路径分隔符；未验证带 filter 新式 subject（`CREATE.<stream>.<name>.<filter>`）、`DURABLE.CREATE` 少/多 token 时客户端 `no_responders` 503 行为（本测试未协商观察到无响应超时；候选静默模拟）、`durable_name` 空字符串与字段缺失区别、`name` 与 `durable_name` 同时存在优先级细节、旧式 ephemeral 无 payload name 的随机名称（上游随机 hash vs 候选 ephemeral_N）、10016（API 订阅下不可达）、`stream_name` 与 subject stream 不一致、`Direct`/`Sourcing` 名称升级、update 路径名称语义、名称资产字符（S139 已覆盖 subject token `*`）、durable-name 专属资产文案、多账户/tier、集群消费者；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.502.0 状态更新：JetStream 消费者校验：push max_waiting、交付主题、名称与 replicas（S139）

- **实现**：`JsConsumerLimitContext` 新增 `stream_subjects: Vec<String>` 并改为 `#[derive(Clone, Default)]`；新增 `js_is_valid_asset_name`（拒绝空白与 `.`, `*`, `>`, `\`, `/`）。`js_parse_consumer_config_with_limits` 在派生有效 consumer name 后校验资产字符 → 500/10052 `consumer name can not contain '.', '*', '>', '\\', '/'`；`num_replicas < 0` → 400/10133 `replicas count cannot be negative`；push 分支按上游 `checkConsumerCfg` 顺序校验 `!is_valid_subject || js_reserved_deliver_subject` → 400/10112 `invalid push consumer deliver subject`；`deliver_subject` 与任一 stream subject 匹配（`subject_matches_filter`）→ 400/10081 `consumer deliver subject forms a cycle`；push `max_waiting != 0` → 400/10080 `consumer in push mode can not set max waiting`；随后 heartbeat/flow_control 校验。`max_waiting` 归一化：push 仅移除 0（负值先由 S136 归 0），正值保留至校验；pull 负→0→512、0→512、显式正值保留。`handle_js_api` 对 subject 派生 consumerName 含 `/` 或 `\` → 400/10127 `Consumer name can not contain path separators`，对单机 `num_replicas > 1` → 500/10074 `replicas > 1 not supported in non-clustered mode`。既有单测随之更新：push 非零 max_waiting 断言 400/10080；持久化测试交付主题改为 `delivery.rate`（原 `rate.delivery` 落在 stream `rate.*` 下，上游同样 10081）。
- **验证**：新增 websocket 官方差分 `consumer_push_max_waiting_deliver_subject_names_and_replicas_match_reference_nats_server`（S139 memory stream S139（subjects s139.>）/S139C（cyc.>），raw create）：12 个错误——PUSHWAIT（`max_waiting=5`）→10080；PUSHNEG（-1、pedantic）→10157 `pedantic mode: max_waiting must not be negative`；`bad*name`/`bad>name`→500/10052；`bad/name`/`bad\name`→400/10127；DINVALID（deliver `s139..bad`）/DRES（deliver `$JS.API.SOME.THING`）→400/10112；CYCLE1（deliver `cyc.deliver`）/CYCLE2（`cyc.single`）→400/10081；REPOVER（num_replicas=2）→500/10074；REPNEG（-1）→400/10133；9 个成功——PUSHNEGN（push -1，INFO max_waiting 省略、deliver s139pnn、max_ack_pending=1000）、PUSHZERO（0，省略）、PULLW（7，INFO 7）、PULLWDEF（缺省，512）、PULLWZERO（0，512）、PULLWNEG（-3，512）、OKDEL（deliver cycdeliver 保留、max_waiting 省略）、REPZERO（num_replicas 0）、REPONE（1）；错误 type=consumer_create_response、逐字段 code/err_code/description；1 event 与官方一致；lib 76、WebSocket 104→105、总 543、ref 381/1027（official 378 + raw3）、139 场景/695 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.502.0`（4,439,552 字节）。
- **托管CI**：`main` run 52698428106、标签 `v0.502.0` run 52698437081 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、raw create、explicit、单账户 `$G`、单机；`max_waiting` 仅 pull 7/缺省/0/-3 与 push 5/0/-1；名称仅 subject token 含 `*`、`>`、`/`、`\`；deliver 仅空 token、`$JS.API` 保留前缀、`cyc.>`/`cyc.single` 循环；replicas 仅 -1/0/1/2；未验证 payload `name`/`durable_name` 与 subject 不一致的语义（上游 API 以 subject 名称覆盖并按 durable 匹配返回 10017/10018/10020，候选仍保留 payload 优先的既有差异）、durable-name 专属资产错误文案在 API 路径的可达性（上游 Name 先校验）、名称含空白（协议层 subject 不可含空白）、名称含 `.`（subject token 分隔符）、stream name 资产/路径校验（10128）、`max_waiting` 的 update 路径、批量/并发 waiters 与 max_waiting 交互、`max_waiting` 与 heartbeat 请求组合校验、replicas 与 stream `num_replicas` 关系（10126/10134，单机不可达）、多账户/tier、集群消费者 replicas、interest/workqueue retention 的 replicas 组合；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.501.0 状态更新：JetStream 消费者 server/stream limits 默认与校验（S138）

- **实现**：新增 `JsConsumerLimitContext` 与 `js_parse_consumer_config_with_limits`（`js_parse_consumer_config` 保留为 `#[cfg(test)]` 包装）；`handle_js_api` 传入 `shared.config.jetstream_max_ack_pending`/`jetstream_max_request_batch` 与 stream `consumer_limits`（`max_ack_pending`/`inactive_threshold`）。默认（上游 `setConsumerConfigDefaults` 顺序）：`max_ack_pending==0` → stream `consumer_limits.max_ack_pending > 0` 时 pedantic 10157 `max_ack_pending must be set if it's configured in stream limits`，否则取 stream 限制；`inactive_threshold==0` 同理（pedantic `inactive_threshold must be set if it's configured in stream limits` 或取 stream 限制），随后临时消费者仍为 0 → 5s；`!ack_none && max_ack_pending==0` → 1000 且被 server `max_ack_pending`（>0 且 <1000）压小；ack none 的 0 `max_ack_pending` 移除并让读取端按 ack none 默认 0；pull 且 `max_batch==0` 且 server `max_request_batch>0` → pedantic 10157 `max_request_batch must be set if it's JetStream limits are set`，否则 `max_batch = server max_request_batch`。校验（上游 `checkConsumerCfg`）：pull `max_expires != 0 && < 1ms` → 400/10115 `consumer max request expires needs to be >= 1ms`；pull server `max_request_batch > 0 && max_batch > 限制` → 400/10125 `consumer max request batch exceeds server limit of <N>`；server `max_ack_pending > 0 && max_ack_pending > 限制` → 400/10121 `consumer max ack pending exceeds system limit of <N>`（server 先于 stream）；stream `consumer_limits.max_ack_pending` 超限同样 10121；stream `inactive_threshold` 超限 → 400/10153 `consumer inactive threshold exceeds system limit of <Go duration>`。
- **验证**：新增 websocket 官方差分 `consumer_server_and_stream_limits_match_reference_nats_server`（S138 memory stream S138P/S138L；server 配置 jetstream limits max_request_batch=5、max_ack_pending=50；S138L consumer_limits max_ack_pending=7、inactive_threshold=2s）：S138P——PD（pull）成功且 CONSUMER.INFO max_ack_pending=50、max_batch=5、max_waiting=512；PUSH 成功且 max_ack_pending=50、max_batch/max_waiting 省略；MAPOVER（51）→10121 `of 50`，MAPEDGE（50）成功；MBOVER（pull、max_batch=6）→10125 `of 5`，MBEDGE（5）成功；EXPSMALL（max_expires=500000）→10115，EXPMIN（1000000）成功且 INFO max_expires=1000000/max_batch=5；PEDNOBATCH（pull、pedantic、max_ack_pending=50、无 max_batch）→10157 `pedantic mode: max_request_batch must be set if it's JetStream limits are set`，PEDBATCH（2）成功；PEDACK（push、pedantic、10）成功；ZEROACK（max_ack_pending=0）成功且 INFO 50；S138L——LD（pull）成功且 INFO max_ack_pending=7、inactive_threshold=2s、max_batch=5、max_waiting=512；LEPH（ephemeral、无 inactive_threshold）成功且 INFO 7/2s（stream 限制先于临时 5s）；LMAPOVER（8）→10121 `of 7`，LMAP60（60）→10121 `of 50`（server 先）；LITOVER（inactive_threshold=3s）→10153 `of 2s`，LITEDGE（2s）成功；LPEDACK（pedantic、inactive=2s、无 max_ack_pending）→10157 `must be set`；LPEDIT（pedantic、max_ack_pending=7、无 inactive_threshold）→10157 `must be set`；LPEDOK（7/2s 显式）成功；LZEROACK（max_ack_pending=0、inactive=2s）成功且 INFO 7；错误响应 type=consumer_create_response、code=400、逐字段 err_code/description；1 event 与官方一致；lib 76、WebSocket 103→104、总 542、ref 380/1026（official 377 + raw3）、138 场景/690 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.501.0`（4,437,504 字节）。
- **托管CI**：`main` run 52689295478、标签 `v0.501.0` run 52689304358 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、raw 创建、explicit、durable push 与无过滤 pull、单账户 `$G`、server limits 仅 `max_request_batch`/`max_ack_pending`、stream consumer_limits 仅 `max_ack_pending`/`inactive_threshold`（固定 7/2s）；未验证更新路径 limits 默认/校验、account 级 `max_ack_pending`、server `max_ack_pending>1000` 时默认保持 1000、官方差分的 ack none `max_ack_pending=0` 省略投影、`max_batch/max_bytes` 超过 account 限制、`default_max_consumers` 与 limits 组合、stream 更新 consumer_limits 后既有消费者重算、临时消费者 stream 限制缺失时 5s、`max_expires` 为 0/负数（S136 已覆盖负数归一化）、`max_expires` 与 `max_batch` 同时越界优先级、`max_ack_pending` 与 `inactive_threshold` 同时越界、`max_batch` 负值（10114，归一化后不可达）、运行时 409 交互（S137 已覆盖固定 consumer 限制）、server limits 为 0 时无 pedantic 默认检查、多账户/tier；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.500.1 补丁：参考差分进程就绪等待稳定性（CI 测试稳定性）

- **变更**：`tests/reference_differential.rs` 的 `connect_with_timeout` 等待上限由 8s 扩大到 30s（用于参考/候选进程启动或重启后的 TCP 端口就绪检测，涵盖 S223 等文件存储重启差分）。生产代码、事件内容与计数不变。
- **根因**：v0.500.0 `main` run 52679104649 attempt 1 在 `s223_file_storage_dedup_id_survives_restart_official_nats_rs_client_reference_differential` 失败：`port 49397 did not become ready: connection timed out`（重启后的服务器在 8s 内未监听）；标签 `v0.500.0` run 52679114831 通过。本补丁将就绪等待上限提高到 30s，避免高负载 Windows runner 上的该超时。
- **验证**：全量 Rust **541 passed / 0 failed**、参考差分 **379 passed / 0 failed，1025 normalized events**（official async-nats 376 + raw3）、137 场景/685 图；证据 `artifacts/verification/v0.500.1/native-windows/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.500.1`（4,434,432 字节）。
- **托管CI**：`main` run 52682842288、标签 `v0.500.1` run 52682849726 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅测试稳定性补丁，不改变 S137 及此前能力边界；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.500.0 状态更新：JetStream pull 请求 max_batch/max_expires/max_bytes 限制与 Go 时长文案（S137）

- **实现**：生产修复 `js_go_duration_string`（仅 `max_expires` 409 文案使用）：由最大整除单位简化格式改为 Go `time.Duration.String()` 非负实现——<1s 用 ns/µs/ms 且 µs/ms 至多 3/6 位小数、去尾零；≥1s 用 h/m/s 且秒小数至多 9 位、去尾零（`1s`、`1.5s`、`500ms`、`1m30s`、`1ms`、`1.5ms`）。`js_consumer_next` 的 `request_limits` 已按上游 `processNextMsgRequest` 的 batch → expires → bytes 顺序向 reply 发送 `NATS/1.0 409 <desc>\r\n\r\n`（空 payload），超限发生在 priority 校验与等待/交付之前。
- **验证**：新增 websocket 官方差分 `pull_request_limits_match_reference_nats_server`（S137 memory stream，typed pull LALL（max_batch=2、max_expires=1s、max_bytes=1000）、LB、LE、LE15、LE500、LE90、LE1MS、LE1500US、LBY（max_bytes=10）、OK（三限制同值））：LALL 超限 409——batch=3 → `Exceeded MaxRequestBatch of 2`、batch=3+expires=2s+max_bytes=2000 → batch 优先、batch=2+expires=2s+max_bytes=1000 → `Exceeded MaxRequestExpires of 1s`、batch=2+expires=2s+max_bytes=2000 → expires 优先于 bytes、batch=2+expires=1s+max_bytes=1001 → `Exceeded MaxRequestMaxBytes of 1000`；LB 的 JSON `{"batch":3}` 与纯数字 `3` → batch 文案；LE/LE15/LE500/LE90/LE1MS/LE1500US → `1s`/`1.5s`/`500ms`/`1m30s`/`1ms`/`1.5ms`；LBY `{"max_bytes":11}` → `of 10`；全部 status=409、description 逐字段、payload_len=0；LALL INFO 超限后 delivered 0/0、floor 0/0、num_pending=2、num_ack_pending=0、num_redelivered=0；OK 等值请求（batch=2、expires=1s、max_bytes=1000、no_wait=true）交付 payload `["m1","m2"]`、无状态行，ACK reply 形状归一化为 `$JS.ACK.S137.OK.1.1.1.<ts>.<pending>` 与 `$JS.ACK.S137.OK.1.2.2.<ts>.<pending>`，ACK 后 delivered 2/2、floor 2/2、num_pending=0、num_ack_pending=0、num_redelivered=0；1 event 与官方一致；lib 76、WebSocket 102→103、总 541、ref 379/1025（official 376 + raw3）、137 场景/685 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.500.0`（4,434,432 字节）。
- **托管CI**：标签 `v0.500.0` run 52679114831 completed successfully；`main` run 52679104649 attempt 1 failure（S223 文件存储重启后 8s 端口就绪超时），attempt 2 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、单账户 `$G`、durable pull consumer（无过滤、explicit）对 max_batch/max_expires/max_bytes 的 409 文案、顺序、空 payload、等值边界与单次 no_wait 请求的简单 ACK 投影；未验证超限检查与 heartbeat/expires 超时、priority 组请求（min_pending/min_ack_pending/id/group）组合优先级、batch=0/负 batch/非 JSON 文本、batch 超过上限 1000 与 max_batch≥1000 组合、max_expires 配置小于 1ms 的创建报错、max_batch/max_bytes 超过 server/account 限制、push 上 MSG.NEXT 的 409（已由其他测试覆盖）、等待队列满、JSON 未知字段/类型错误、多消息批量大负载与 max_bytes 精确扣减、+NXT/多 waiter/队列组/priority 交互；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.499.0 状态更新：JetStream 消费者配置越界字段的 pedantic 校验与归一化（S136）

- **实现**：`js_parse_consumer_config` 在 `is_durable` 之后、临时消费者 `inactive_threshold` 默认之前按上游 `setConsumerConfigDefaults` 顺序检查九个数值字段：`max_deliver < -1` → pedantic 10157 `max_deliver must be set to -1`，否则 `-1`；`max_waiting < 0` → `max_waiting must not be negative`，否则 `0`（pull 随后默认 512、push 省略）；`max_ack_pending < -1` → `max_ack_pending must be set to -1`，否则 `-1`；`max_batch`/`max_expires`/`max_bytes`/`idle_heartbeat`/`inactive_threshold`/`priority_timeout < 0` → 各字段 `must not be negative`，否则移除字段（等价 0/Go omitempty）。`priority_timeout`/`max_batch`/`max_expires`/`max_bytes` 加入通用零值移除，显式 0 同样省略。
- **验证**：新增 websocket 官方差分 `consumer_field_negative_pedantic_and_normalization_match_reference_nats_server`（S136 memory stream，raw create，durable push 与无过滤 pull、explicit）：MD `max_deliver=-2` pedantic → 10157 `max_deliver must be set to -1`，非 pedantic 成功且 CONSUMER.INFO max_deliver=-1/max_ack_pending=1000/max_waiting 省略；MW push `max_waiting=-1` pedantic → 10157 `max_waiting must not be negative`，非 pedantic push 成功且 max_waiting 省略，MWP pull 非 pedantic 成功且 max_waiting=512；MAP `max_ack_pending=-2` pedantic → 10157 `max_ack_pending must be set to -1`，非 pedantic 成功且 max_ack_pending=-1；MB/ME/MBY/HB/IT/PT 各 -1：pedantic → 10157（对应字段 `must not be negative`），非 pedantic 成功且对应字段省略；ZERO 显式 0（六字段）创建成功且六字段省略；10 个 pedantic 错误 type=consumer_create_response、code=400、err_code=10157 与逐字段 description，11 个成功响应 error_present=false；1 event 与官方一致；lib 76、WebSocket 101→102、总 540、ref 378/1024（official 375 + raw3）、136 场景/680 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.499.0`（4,432,384 字节）。
- **托管CI**：`main` run 52673852320、标签 `v0.499.0` run 52673860641 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、raw 创建请求、durable push 与无过滤 pull、explicit 的九字段负数 pedantic/归一化与零值省略；未验证更新路径校验/归一化、临时消费者 inactive_threshold 负值归一化后的 5s 默认、stream/account/server limits 相关 pedantic（max_ack_pending/inactive_threshold/max_request_batch 未设置）、max_expires 非零但 <1ms、max_batch 超过 server 上限、max_bytes 上限、push 上显式正值 max_waiting 投影、max_ack_pending=0 与 ack none 组合、多字段同时越界错误优先级、字段类型错误/未知字段、并发创建/更新竞争；未覆盖 pull fetch 超 max_batch/max_expires/max_bytes 的 409（S137 候选）、pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.498.0 状态更新：JetStream pedantic 消费者配置的 backoff/AckWait 一致性校验（S135）

- **实现**：`js_parse_consumer_config` 在 `ack_wait` 默认块（explicit/all 空→30s）之后、backoff 覆盖之前：`pedantic=true` 且 `backoff` 非空时以 `as_i64` 比较 `ack_wait` 与 `backoff[0]`，不等返回 `js_error("consumer_create_response", 400, 10157, "pedantic mode: first backoff value has to equal batch AckWait")`；创建与更新请求共用解析函数（上游 `setConsumerConfigDefaults` 先于 `checkConsumerCfg` 的负 backoff 10184、flow_control 与长度 10116）。非 pedantic 时 `backoff[0]` 覆盖 `ack_wait`（S132 已实现）。
- **验证**：新增 websocket 官方差分 `pedantic_backoff_ack_wait_validation_matches_reference_nats_server`（S135 memory stream，raw create/update，explicit、单主题 push）：创建 PDN（backoff=[120ms,250ms]）pedantic 且 ack_wait 缺省→10157、ack_wait=200ms→10157、ack_wait=120ms→成功且 CONSUMER.INFO ack_wait=120ms/backoff 2 段；PD30（pedantic、ack_wait 缺省、backoff=[30s,60s]）→成功（默认 30s 匹配）；NPD（非 pedantic、ack_wait=30s、backoff=[120ms,250ms]）→成功且 ack_wait=120ms；更新 PDN：pedantic+ack_wait=250ms+backoff=[120ms,250ms]→10157，pedantic+ack_wait=250ms+backoff=[250ms,500ms]→成功，pedantic+ack_wait=400ms 无 backoff→成功且 backoff 省略，非 pedantic+ack_wait=30s+backoff=[120ms,250ms]→成功且 ack_wait=120ms；错误文案 `pedantic mode: first backoff value has to equal batch AckWait`；1 event 与官方一致；lib 76、WebSocket 100→101、总 539、ref 377/1023（official 374 + raw3）、135 场景/675 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.498.0`（4,429,312 字节）。
- **托管CI**：`main` run 52668469694、标签 `v0.498.0` run 52668476569 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 memory stream、raw 创建/更新请求、explicit、单主题 push consumer 的 pedantic backoff/AckWait 一致性校验与 ack_wait 投影；未验证其他 pedantic 错误（max_deliver<-1、max_waiting<0、max_ack_pending<-1、max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout 负数、stream limits 相关、flow_control 默认）、ack_wait 为负或 backoff[0]=0 的 pedantic 组合、backoff 首元素非整数/类型错误、负 backoff 与 pedantic 同时出现的错误优先级、更新时存在 pending 的调度变化、并发创建/更新竞争；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.497.0 状态更新：JetStream backoff 与 max_deliver 耗尽、delayed NAK 的交互（S134）

- **实现**：生产代码沿用 v0.496.0；验证 push consumer 的 `backoff + max_deliver=3` 耗尽停止与 `-NAK {"delay":...}` 覆盖 backoff 后红投递索引推进。
- **验证**：新增 websocket 官方差分 `backoff_exhaustion_and_delayed_nak_match_reference_nats_server`（S134 memory stream，EXH：explicit、backoff=[120ms,200ms]、max_deliver=3 → delivery [1,2,3] 且间隔 ≥100ms/≥180ms、600ms 内无额外交付；NAKBK：explicit、backoff=[500ms,900ms] → count 1，`-NAK {"delay":100000000}` 后约 100ms 得 count 2（≥70ms），再约 900ms 得 count 3（≥800ms，证明 BackOff[1] 而非 BackOff[0]）；ACK count 3 后 delivered 3/2、floor 3/2、num_pending=0、num_ack_pending=0、num_redelivered=0；1 event 与官方一致）；lib 76、WebSocket 99→100、总 538、ref 376/1022（official 373 + raw3）、134 场景/670 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.497.0`（4,429,312 字节）。
- **托管CI**：`main` run 52663719519、标签 `v0.497.0` run 52663727786 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 push consumer（memory、filter 单主题、explicit）的 backoff+max_deliver=3 耗尽停止与 -NAK delay 覆盖 backoff 后索引推进；未验证 pull consumer 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后的 CONSUMER.INFO floor/num_redelivered 投影（本测试只断言不再投递）、term/WPI/ACK 与 backoff 交互、backoff[0]=0、pedantic、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.496.0 状态更新：JetStream Pull consumer backoff 调度与更新配置校验（S133）

- **实现**：`js_apply_consumer_update` 在复制 ack_wait/max_deliver 等可变字段后：若 `new_config` 含 `backoff` 则写入 `consumer.config.backoff`，否则移除（此前更新请求的 backoff 既不更新也不清除，导致配置投影与调度继续使用旧值）；更新请求经 `js_parse_consumer_config` 校验负 backoff 10184、长度 10116 并归一化 `ack_wait`；S132 已实现的 `js_pending_effective_delay` 用于 pull pending due 判定（`backoff[min(deliveries-1, len-1)]`，末段封顶）。
- **验证**：新增 websocket 官方差分 `pull_backoff_schedule_and_update_validation_match_reference_nats_server`（S133 memory stream，typed pull PBO：explicit、backoff=[120ms,250ms,400ms]、ack_wait 未设置；CONSUMER.INFO ack_wait=120ms/backoff 3 段/max_deliver=-1/max_ack_pending=1000；连续 fetch 5 次 → delivery [1,2,3,4,5]、间隔 ≥100/230/380/380ms；第 5 次 ACK 后 delivered 1/5、floor 1/5、num_pending/num_ack_pending/num_redelivered=0；UPD 创建成功、更新 max_deliver=1+两段 backoff→10116、max_deliver=2+三段→10116、backoff=[-1]→10184、backoff=[90ms,180ms,270ms]+max_deliver=3 成功且 CONSUMER.INFO ack_wait=90ms/backoff 新值/max_deliver=3、无 backoff 更新成功且 backoff 缺失/ack_wait=30s；1 event 与官方一致）；lib 76、WebSocket 98→99、总 537、ref 375/1021（official 372 + raw3）、133 场景/665 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.496.0`（4,429,312 字节）。
- **托管CI**：`main` run 52658707998、标签 `v0.496.0` run 52658717693 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 pull consumer（memory、无过滤、explicit）单消息串行 fetch 的 3 段 backoff 与末段封顶、第 5 次交付后 ACK；未验证并发 pull waiter/批量 fetch 与 backoff 组合、backoff 与 max_deliver 耗尽、delayed NAK/WPI 组合、backoff[0]=0、pedantic、更新时存在 pending 的调度变化、超过 3 段、file store/重启恢复；更新 backoff 复制/清除仅验证空闲消费者（无 pending）的配置投影；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.495.0 状态更新：JetStream ConsumerConfig backoff 调度、AckWait 归一化与校验（S132）

- **实现**：`js_parse_consumer_config` 在 ack_wait 默认处理后以 `backoff[0]` 覆盖 `ack_wait`（0→移除字段）；任一 backoff 为负 → 400/10184；flow_control 校验后 `max_deliver != -1 && backoff.len() > max_deliver` → 400/10116；新增 `js_consumer_backoff_delays`/`js_pending_effective_delay`，`js_pending_due(pending, now, config, ack_wait)` 按 `backoff[min(deliveries-1, len-1)]` 计算每条 pending 延迟（NAK 的 redeliver_at 仍优先），用于 push 到期、push 交付选择与 pull 重投递判定；`handle_js_api` 创建路径在取得 stream 可变借用前计算 `push_bound_at_creation = js_has_delivery_interest(state, deliver_subject)` 并写入新消费者，修复先订阅再创建时定时重投递不触发的问题。
- **验证**：新增 websocket 官方差分 `consumer_backoff_delays_and_validation_match_reference_nats_server`（S132 memory stream，先订阅后创建 typed push BO：explicit、backoff=[120ms,350ms]、max_deliver=4；CONSUMER.INFO ack_wait=120ms/backoff 原样/max_deliver 4；deliveries [1,2,3] 且间隔 ≥100ms/≥300ms；第三次 ACK 后 700ms 无额外交付，最终 delivered 1/3、floor 1/3、num_pending/num_ack_pending/num_redelivered=0；backoff=[-1]→10184、max_deliver=1+两个 backoff→10116、max_deliver=2+两个 backoff 成功、ack_wait=30s+backoff=[500ms,1s] 成功且 config ack_wait=500ms；1 event 与官方一致）；lib 76、WebSocket 97→98、总 536、ref 374/1020（official 371 + raw3）、132 场景/660 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.495.0`（4,428,800 字节）。
- **托管CI**：`main` run 52653849167、标签 `v0.495.0` run 52653856914 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅验证 push consumer（memory、无过滤、explicit）的 2 段 backoff 调度、3 次交付后 ACK、AckWait 归一化与 10184/10116 校验；未验证 pull 的 backoff 延迟、3 段以上/末段封顶重投递、backoff 与 max_deliver 耗尽完整组合、delayed NAK/WPI 组合、backoff[0]=0、pedantic AckWait==BackOff[0]、更新配置时 backoff 校验、file store/重启恢复；push_bound 修复仅验证先订阅再创建+ack_wait timer 重投递路径；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.494.0 状态更新：JetStream WorkQueue consumer 校验（S131）

- **实现**：`handle_js_api` 创建路径新增：push+ack none+max_ack_pending>0 → 10082（先于 WorkQueue 检查）；WorkQueue 下 pull+ack none → 10084、ack_policy 非 explicit/flow_control → 10098、deliver_policy≠all → 10101、已有消费者时新消费者无过滤 → 10099、任一既有消费者无过滤或过滤相交 → 10100；更新路径：无过滤且 consumers.len()>1 → 10099、其他消费者无过滤或过滤相交 → 10100。修正此前空过滤未视为匹配全部、未检测既有无过滤消费者重叠的缺失。
- **验证**：新增 websocket 官方差分 `workqueue_consumer_validation_matches_reference_nats_server`（S131/S131F memory WorkQueue stream，原始 API 17 个创建/更新场景：NONEPUSH/ALLPUSH→10098、NONEMAX→10082、PULLNONE→10084、LAST/NEW/START→10101、BASE 成功、SECOND→10099、FILTERED→10100；FA/FB 成功、FOVER→10100、FUNFILTERED→10099、更新 FA 为 s131f.>→10100、无过滤→10099、s131f.c→成功；所有错误 code=400/err_code/description 与官方一致；1 event 与官方一致）；lib 76、WebSocket 96→97、总 535、ref 373/1019（official 370 + raw3）、131 场景/655 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.494.0`（4,427,264 字节）。
- **托管CI**：`main` run 52648351997、标签 `v0.494.0` run 52648359654 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 WorkQueue stream（memory）、非 Direct/Sourcing、创建与更新校验 10082/10084/10098/10101/10099/10100；未验证 Direct/Sourcing consumer、sourcing consumers、max_consumers 限额、账户/流 consumer limits、rate limit 等其他通用校验、不同 action 组合、pedantic 交互、file store、集群；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、flow control 窗口、rate limit/sample、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.493.0 状态更新：JetStream ack_policy=flow_control 窗口半满触发 FC 与响应头 AckAll（S130）

- **实现**：生产代码沿用 v0.492.0；补齐窗口半满触发 FC + 响应头 AckAll 组合验证。初始 `maxpb=2MB`、`pblimit=32MB`；fcid 空且 `pbytes > maxpb/2` 时发送 FC；响应时 `maxpb` 翻倍、`pbytes-=fcsz`、清 fcid/fcsz，并按 Last-Consumer/Last-Stream 执行 AckAll；心跳再触发尾批 FC。
- **验证**：新增 websocket 官方差分 `ack_flow_control_window_trigger_and_headers_match_reference_nats_server`（typed async-nats WINFC：ack_policy=FlowControl、flow_control=true、idle_heartbeat=1s、max_ack_pending=10；6×450,000 字节；FC 请求出现在交付 3 条与 6 条后，响应后 floor 3/6，最终 delivered 6/6、floor 6/6、num_pending=0、num_ack_pending=0、num_redelivered=0；1 event 与官方一致）；lib 76、WebSocket 95→96、总 534、ref 372/1018（official 369 + raw3）、130 场景/650 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.493.0`（4,426,240 字节）。
- **托管CI**：`main` run 52643095865、标签 `v0.493.0` run 52643104384 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅验证 2MB 初始窗口、窗口半满触发一次 FC、AckAll 响应清 pending、窗口翻倍到 4MB 后继续交付、心跳触发尾批 FC；未验证 fcid 存在期间 `(pbytes-fcsz)>=maxpb` 的 fcsz 扩展、多次 FC 持续 ramp 到 32MB、批量预选多消息精确窗口截断、交付顺序/停滞点精确时序；未覆盖 dsubj/ack reply 长度变化、最大消息、headers_only、rate limit/sample、file store、集群；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.492.0 状态更新：JetStream Interest retention 下双 flow_control 消费者的 FC AckAll 消息移除（S129）

- **实现**：生产修复：`js_store_message` 的 `has_interest` 与 `js_remove_interest_message_if_acked` 都改用 `js_subject_matches_filters`，使无 `filter_subject`/`filter_subjects` 的消费者按“匹配全部主题”处理（此前按空数组“不匹配”，Interest retention 在无过滤消费者场景会错误跳过存储或过早移除未确认消息）；Interest 消息仅在所有感兴趣消费者都不再需要 ACK 时移除。
- **验证**：新增 websocket 官方差分 `interest_flow_control_ack_all_removes_messages_match_reference_nats_server`（Interest stream S129 + CA/CB：ack_policy=FlowControl、flow_control=true、idle_heartbeat=1s、max_ack_pending=10、无过滤；2 条小消息；CA 先以 FC 响应头 2/2 回复 → CA floor 2/2、stream 保留 messages=2、first=1、last=2；CB 以 2/2 回复 → CB floor 2/2、stream messages=0、first=3、last=2；最终两消费者 delivered 2/2、floor 2/2、num_pending=0、num_ack_pending=0、num_redelivered=0；1 event 与官方一致）；lib 76、WebSocket 94→95、总 533、ref 371/1017（official 368 + raw3）、129 场景/645 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.492.0`（4,426,240 字节）。
- **托管CI**：`main` run 52638125527、标签 `v0.492.0` run 52638134775 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅两个无过滤 flow_control 消费者、Interest retention、memory、账户 `$G`、2 条小消息、heartbeat=1s、max_ack_pending=10 的 FC AckAll 消息移除；未验证不同/重叠过滤、多主题、queue 订阅、超过 2 个消费者、file store、集群；未覆盖 pause/inactive、missed heartbeat/重连、priority/rate limit、动态更新与重载、删除 reset 定时器、fcsz 精细扩展/窗口半满+pending 组合、批量预选精确窗口截断、集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.491.0 状态更新：JetStream ack_policy=flow_control WorkQueue retention 下的 FC AckAll 消息移除（S128）

- **实现**：生产代码沿用 v0.490.0；新增 WorkQueue retention 的 FC AckAll 差分验证。FC 响应头 AckAll 经 `js_flow_control_ack_all` 返回被删除 pending 序号与 `lsseq`，再由 `js_remove_interest_message_if_acked` 的 workqueue 分支从 `stream.messages` 移除并推进 `first_seq`。
- **验证**：新增 websocket 官方差分 `workqueue_flow_control_ack_all_removes_messages_match_reference_nats_server`（WorkQueue stream S128 + WQFC：ack_policy=FlowControl、flow_control=true、idle_heartbeat=1s、max_ack_pending=2；5 条小消息；FC 响应头 2/2、4/4、5/5 → floor 2/4/5；stream messages 3/1/0、first_seq 3/5/6、last_seq 5/5/5；最终消费者 delivered 5/5、floor 5/5、num_pending=0、num_ack_pending=0、num_redelivered=0；最终 stream 0/6/5；1 event 与官方一致）；lib 76、WebSocket 93→94、总 532、ref 370/1016（official 367 + raw3）、128 场景/640 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.491.0`（4,426,240 字节）。
- **托管CI**：`main` run 52632754179、标签 `v0.491.0` run 52632763765 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 WorkQueue retention、单消费者、memory、账户 `$G`、小消息、max_ack_pending=2、heartbeat=1s 的 FC AckAll 消息移除；未验证 Interest retention、多消费者/多过滤、file store、集群；未覆盖 pause/inactive、missed heartbeat/重连、priority/rate limit、动态更新与重载、删除 reset 定时器、fcsz 精细扩展/窗口半满+pending 组合、批量预选精确窗口截断、集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.490.0 状态更新：JetStream ack_policy=flow_control EOS FlowControl 定时器（S127）

- **实现**：`JsConsumer.flow_eos_deadline`；`js_push_deliver` 在交付批次结束后对 `ack_policy=flow_control && idle_heartbeat>1s` 设为 `now+1s`（每次交付重置）；维护循环 `js_push_flow_control_eos` 在 `js_push_heartbeats` 前到期清除 deadline，仅当 AckFlowControl、pending 非空、fcid 为空且交付主题有兴趣时生成 FC subject、设置 `flow_fc_id`/`flow_fc_bytes` 并发送 `100 FlowControl Request`，随后把 `next_push_heartbeat` 重置为 `now+heartbeat`；pending 为空或 fcid 已存在时不发送 FC 也不重置心跳，对齐上游 `fct.Reset(ackFlowControlEOSDelay)` 与 `hb.Reset(hbd)`。
- **验证**：新增 websocket 官方差分 `ack_flow_control_eos_flow_control_matches_reference_nats_server`（typed async-nats EOSFC：ack_policy=FlowControl、flow_control=true、idle_heartbeat=3s、max_ack_pending=10；3 条小消息；deliveries=[1,2,3]，FC 在交付 3 条后出现，first FC 前心跳数 0；客户端以 3/3 头回复 FC → floor 3/3、delivered 3/3、num_pending=0、num_ack_pending=0、num_redelivered=0；ACK 后无新 FC、下一控制帧为 Idle Heartbeat；1 event 与官方一致）；lib 76、WebSocket 92→93、总 531、ref 369/1015（official 366 + raw3）、127 场景/635 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.490.0`（4,426,240 字节）。
- **托管CI**：`main` run 52627510024、标签 `v0.490.0` run 52627519496 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅验证 heartbeat>1s 时 1s EOS 定时器与单批发布的到期/发送/心跳重置；未验证连续延迟发布下 `fct.Reset` 的间隔行为、fcsz 精细扩展/窗口半满+pending 组合、批量预选精确窗口截断、Interest/WorkQueue retention 下 FC AckAll 消息移除、pause/inactive、missed heartbeat/重连、priority/rate limit、动态更新与重载、删除 reset 定时器、file store、集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.489.0 状态更新：JetStream ack_policy=flow_control FC 响应头 AckAll 与 pending 触发 FC（S126）

- **实现**：`publish_client_message` 将 headers 传入 `js_flow_control(state, subject, headers)`；解析 `Nats-Last-Consumer`/`Nats-Last-Stream`，fcid 匹配时先更新窗口；`js_flow_control_ack_all` 对齐上游 AckAll（floor=(pending[sseq].consumer_seq 或 ldseq, sseq)，删除 pending<=sseq，pending 空回落 delivered，对 lsseq 与删除序号执行 retention ack）；`js_push_flow_deliver_account(..., pending_after)` 以 `pending.len()-pending_after` 逐条对齐 `len(pending)>=max_ack_pending` 触发；`js_push_heartbeats` 在 Idle Heartbeat 后对 AckFlowControl、pending 非空、fcid 为空的消费者发送 FC 并设置 fcid/fcsz。
- **验证**：新增 websocket 官方差分 `ack_flow_control_response_headers_ack_all_match_reference_nats_server`（typed async-nats ACKFC：ack_policy=FlowControl、flow_control=true、heartbeat=1s、max_ack_pending=2；5 条小消息；客户端以已交付的 Last-Consumer/Last-Stream 头回复 FC Request：交付 [1,2,3,4,5]，FC 请求出现在交付 2/4/5 条后，响应后 floor 2/4/5，最终 delivered 5/5、ack_floor 5/5、num_pending=0、num_ack_pending=0、num_redelivered=0；1 event 与官方一致）；lib 76、WebSocket 91→92、总 530、ref 368/1014（official 365 + raw3）、126 场景/630 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.489.0`（4,419,584 字节）。
- **托管CI**：`main` run 52620683276、标签 `v0.489.0` run 52620692373 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：未实现心跳大于 1s 时 1s 的 EOS 定时器（`ackFlowControlEOSDelay`）、fcsz 扩展/窗口半满与 pending 同时满足的精细组合、批量预选多消息精确窗口截断；仅验证单消费者、memory、账户 `$G`、小消息、Limits retention；未验证 Interest/WorkQueue retention 下 FC AckAll 消息移除；未覆盖 missed heartbeat/重连/pause/priority/rate limit/动态更新与重载/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.488.0 状态更新：JetStream ack_policy=flow_control 配置与 ACK 主题抑制（S125）

- **实现**：`js_parse_consumer_config` 解析顶层 `pedantic`；非 pedantic 时为 `ack_policy=flow_control` 写 `flow_control=true`、`idle_heartbeat=1s`，AckWait 默认只给 explicit/all；校验顺序 10218/10219/10052(HTTP 500)/10220/10221/10222；`js_ack` 对 flow_control 消费者直接返回（含 +NXT）；`js_ack_wait_duration` 对 none/flow_control 返回 0，`js_pending_due` 在 0 时返回 false。
- **验证**：新增 websocket 官方差分 `ack_flow_control_config_and_ack_subject_match_reference_nats_server`（typed 默认值一致；无 push/缺 flow_control/心跳 0、500ms、61s/max_ack_pending=-1/ack_wait=1s/backoff/max_deliver=1 等错误与成功矩阵；ACK reply 9-token 上发布 `+ACK`、空负载后 ack_floor 仍 0/0、num_ack_pending=2、300ms 无额外 delivery；1 event 与官方一致）；lib 76、WebSocket 90→91、总 529、ref 367/1013（official 364 + raw3）、125 场景/625 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.488.0`（4,412,416 字节）。
- **托管CI**：`main` run 52614708090、标签 `v0.488.0` run 52614719248 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 flow_control 配置默认值/校验/ACK 主题抑制/AckWait=0 无重投递；FC 响应头 `Nats-Last-Consumer`/`Nats-Last-Stream` 驱动 AckAll、pending 达 max_ack_pending 触发 FC、EOS/心跳触发 FC 与工作队列保留语义未实现；pedantic 仅作用于 flow_control 默认值；未覆盖 backoff 正常运行、动态更新/重载、删除 reset 定时器、多消费者、file store、集群/leaf/gateway/API 412/多账户/tier/mirror/source/并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.487.0 状态更新：JetStream flow control v2 空 domain 与错误 fcid（S124）

- **实现**：生产代码沿用 v0.486.0；补齐空 domain `_` 的 v2 FC/ACK 主题与错误 fcid 响应行为验证。
- **验证**：新增 websocket 官方差分 `push_flow_control_v2_empty_domain_and_wrong_fcid_match_reference_nats_server`（flag+无 domain；6×450,000 字节；FC reply 前缀 `$JS.FC._.szMpdrwD.S124.P1`；v2 ACK 前缀 `$JS ACK _ szMpdrwD S124 P1 1 1 1`；交付 5 条后停滞，错误 fcid 响应 400ms 内仍 5 条，正确响应后 6 条交付、ACK floor 6/6；1 event 与官方一致）；lib 76、WebSocket 89→90、总 528、ref 366/1012（official 363 + raw3）、124 场景/620 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.487.0`（4,403,712 字节）。
- **托管CI**：`main` run 52608182832、标签 `v0.487.0` run 52608192716 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅空 domain + 账户 `$G` + push flow_control=true/ack_policy=explicit；未覆盖其他账户哈希、v1 客户端收到 v2 FC、domain 切换/动态重载、ack_policy=flow_control（FC ACK/EOS/心跳范围校验）、批量预选精确窗口截断/多 FC 并发/window ramp、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.486.0 状态更新：JetStream flow control v2 subject（S123）

- **已实现**：`js_push_flow_control_subject` 增加 `ack_v2`/`domain`：`State.js_ack_format_v2` 开启时生成 `$JS.FC.<domain>.<accountHash>.<stream>.<consumer>.<4位base62>`（domain 空 `_`、`$G` 哈希 `szMpdrwD`），否则保持 v1；`js_push_flow_deliver_account` 从 State 读取 flag/domain；`js_flow_control` 兼容 5-token v1 与 7-token v2 FC 解析。
- **验证**：新增 websocket 官方差分 `push_flow_control_v2_subject_matches_reference_nats_server`（flag+domain s123-domain、P1 flow_control=true/idle_heartbeat=250ms/explicit、4×450,000 字节；FC 请求 reply 前缀 `$JS.FC.s123-domain.szMpdrwD.S123.P1`、4 位 base62；第一条 ACK v2 前缀 `$JS ACK s123-domain szMpdrwD S123 P1 1 1 1`；响应 FC 后 4 条交付、ACK floor 4/4、num_pending=0、num_ack_pending=0；1 event 与官方一致）；lib 76、WebSocket 88→89、总 527、ref 365/1011（official 362 + raw3）、123 场景/615 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.486.0`（4,403,712 字节）。
- **托管CI**：`main` run 52601893548、标签 `v0.486.0` run 52601905169 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 flag 开启 + domain 非空 + 账户 `$G` 的 FC v2 与 v2 ACK 组合；未覆盖空 domain、其他账户哈希、ack_policy=flow_control、FC 响应 ACK/EOS、批量预选多消息精确窗口截断/多 FC 并发/window ramp、v1/v2 混合客户端、动态 flag 重载、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.485.0 状态更新：JetStream push flow control 与配置校验（S122）

- **已实现**：`js_parse_consumer_config` 增加 push heartbeat >=100ms（400/10083）、flow control 需 heartbeat（400/10108）、pull heartbeat（400/10088）、pull flow control（400/10089）校验；`JsConsumer.flow_*` 跟踪 pblimit=32MB、初始 maxpb=2MB、pbytes/fcsz/fcid；每投递累计 deliver subject+ACK reply+headers+payload，过半窗口发送 `$JS.FC.<stream>.<consumer>.<4位base62>` 的 `NATS/1.0 100 FlowControl Request`，`pbytes > maxpb` 时停止投递；FC 响应匹配 fcid 后 pbytes-=fcsz、maxpb 翻倍至 pblimit、清空并恢复投递；idle heartbeat 附加 `Nats-Consumer-Stalled: <fcid>`。
- **验证**：新增 websocket 官方差分 `push_flow_control_and_validation_match_reference_nats_server`（4 种配置错误 + P1 flow_control=true/idle_heartbeat=250ms + 7×450,000 字节消息，交付 5 条后停滞、stalled heartbeat Last 5/5、FC 响应后总计 7 条、ACK floor 7/7；2 聚合 events 与官方一致）；lib 76、WebSocket 87→88、总 526、ref 364/1010（official 361 + raw3）、122 场景/610 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.485.0`（4,403,200 字节）。
- **托管CI**：`main` run 52595817117、标签 `v0.485.0` run 52595829320 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 push flow_control=true + ack_policy=explicit 的单窗口单 FC 请求；未覆盖 ack_policy=flow_control、FC v2 flag、FC 响应 ACK/EOS、批量预选多消息精确 pmsg.size 截断/多 FC 并发/window ramp 到 32MB、配置校验其他组合、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.484.0 状态更新：JetStream push consumer idle heartbeat（S121）

- **已实现**：`JsConsumer.next_push_heartbeat` 在创建时按 `idle_heartbeat` 初始化；维护 ticker 的 `js_push_heartbeats` 到期且 deliver subject 存在订阅兴趣时发送 `NATS/1.0 100 Idle Heartbeat`（`Nats-Last-Consumer`、`Nats-Last-Stream`，空 payload、无 reply）；`js_push_deliver` 在实际投递后重置定时器。
- **验证**：新增 websocket 官方差分 `push_idle_heartbeat_matches_reference_nats_server`（官方 async-nats 0.53.0 push consumer `idle_heartbeat=250ms`；首条心跳 0/0；发布 one(seq1) 并 ACK 后 ack floor 1/1；下一次心跳 1/1；1 event 与官方一致）；lib 76、WebSocket 86→87、总 525、ref 363/1009（official 360 + raw3）、121 场景/605 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.484.0`（4,397,056 字节）。
- **托管CI**：`main` run 52589130329、标签 `v0.484.0` run 52589140960 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 push 基础 idle heartbeat；未实现 flow control（`$JS.FC.*`、`Nats-Consumer-Stalled`、FC 窗口/ACK、FC v2 flag 半边）；未覆盖 pull idle_heartbeat 更多交互、missed heartbeat、重连、暂停/priority/rate limit、多消息、删除/reset 定时器细节；仅单账户 memory 单个 push consumer；未覆盖 file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.483.1 补丁：S120/S110 测试稳定性

- **变更**：S120 初始消息 one/two/three 发布之间增加 100ms 间隔，保证 Windows 服务器时间戳严格递增，消除 `by_start_time` 边界在托管 runner 上因消息 1/2 同时间戳导致参考允许 reset seq1 的抖动；S110 `stream_info_subject_filter_deleted_details_matches_reference_nats_server` 改为等待官方 async-nats JetStream publish ack 后再 `delete_message(2)`，消除发布/删除竞态。生产代码、事件内容与计数不变。
- **验证**：S120 与 S110 定向官方差分均通过；全量 Rust **524 passed / 0 failed**、参考差分 **362 passed / 1008 normalized events**（official async-nats 359 + raw3）、120 场景/600 图不变；证据 `artifacts/verification/v0.483.1/native-windows/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.483.1`（4,392,448 字节）。
- **托管CI**：`main` run 52582344642、标签 `v0.483.1` run 52582354722 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅测试稳定性补丁，不改变 S120/S119 及此前能力边界；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.483.0 状态更新：JetStream `CONSUMER.RESET` 边界与 push 重投（S120）

- **实现**：生产代码沿用 v0.482.0 的 `CONSUMER.RESET` 实现；本轮补齐验证与测试断言。
- **验证**：新增 websocket 官方差分 `consumer_reset_boundaries_and_push_match_reference_nats_server`（3 聚合 events 与官方一致）：零值请求（空体/`{}`/`null`/`{"seq":0}`/`{"seq":null}`）→ `reset_seq=2`；`[1]`/字符串/负数/小数/bool/截断 JSON → 400/10025 且 Go 错误原文逐字段一致；`by_start_time` 起点精确验证 below start time 与 seq2 允许；缺失 consumer/stream 请求 500ms 超时；push P1 reset(Some(4)) 后重新投递 four/seq4。lib 保持 76、WebSocket 85→86、总 524、ref 362/1008（official 359 + raw3）、120 场景/600 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.483.0`（4,392,448 字节）。
- **仍未达到 1.0**：本轮不新增其他 JetStream 能力；仅单账户 memory stream、pull/push 各一个消费者；未覆盖 pending redelivery/ack_wait/NAK、pause/priority/rate limit、多 batch/并发 waiters、stream identity 响应头、额外未知 JSON 字段、非 500ms 精度超时、file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.482.0 状态更新：JetStream `CONSUMER.RESET` 重置交付状态（S119）

- **已实现**：`$JS.API.CONSUMER.RESET.<stream>.<consumer>` 分支；`js_parse_consumer_reset_request` 解析空体/`null`/`{}`/`{"seq":n}`，类型/JSON 错误返回 400/10025；`js_consumer_reset_sequence` 实现 seq 0→ack floor+1、all 总是允许、by_start_sequence 不得低于 opt_start_seq、by_start_time 不得低于 GetSeqFromTime、其余策略 not allowed，最小 1；重置时清空 pending、next_seq=reset_seq、delivered/ack floor 按上游设置、清空 last_active，last_per_subject 重建只保留 >= reset_seq 的最后一条 per subject skip list；返回 `consumer_reset_response` + ConsumerInfo + `reset_seq`，并唤醒 push/pull 投递。
- **验证**：新增 websocket `consumer_reset_and_delivery_state_match_reference_nats_server`（官方 async-nats 0.53.0 启用 `server_2_14`，typed `consumer.reset(Some(2))`/`reset(None)`；reset_flow、policy_errors、last_per_subject 3 聚合 events 与官方一致）；lib 76、WebSocket 84→85、总 523、ref 361/1005（official 358 + raw3）、119 场景/595 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.482.0`（4,392,448 字节）。
- **托管CI**：`main` run 52571958406、标签 `v0.482.0` run 52571970066 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream、pull consumer；push reset、by_start_time 起点、无效 JSON/字段类型、缺失 consumer 超时与零值请求等价已由后续 S120 补齐差分；未覆盖扩展 JSON/负数/超大 seq/stream identity 响应头、pending redelivery/ack_wait/NAK、pause/priority/rate limit 交互、多 batch/并发 waiters、file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.481.0 状态更新：JetStream ACK v2 回复主题与 v1/v2 ACK 解析（S118）

- **已实现**：`State.js_ack_format_v2` 缓存 `feature_flags.js_ack_fc_v2`，`jetstream_domain` 缓存 domain；`ack_reply_subject` 在 flag 开启时生成 `$JS.ACK.<domain>.<accountHash>.<stream>.<consumer>.<delivered>.<streamSeq>.<consumerSeq>.<ts>.<pending>`（domain 空用 `_`；`js_account_hash("$G")` 实现 SHA-256 前 8 字节 %62 = `szMpdrwD`），默认 flag 保持 v1 9-token 主题；`js_ack_fields` 按上游 `ackReplyInfo` 接受 9-token v1 或 >=11-token v2 主题，`js_ack`/`js_ack_inner` 使用解析出的 stream/consumer/streamSeq，保证 ACK 更新 ack floor 与 workqueue 移除消息。
- **验证**：新增 websocket 官方差分 `ack_v2_subject_and_ack_processing_match_reference_nats_server`（v2+domain 与 v1 默认两组配置；官方 async-nats 读取 push delivery `message.reply`、发布空 ACK、轮询 consumer info ack floor，以及 workqueue ACK 后 stream messages=0；4 events 与官方一致）；lib 76、WebSocket 83→84、总 522、ref 360/1002（official 357 + raw3）、118 场景/590 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.481.0`（4,384,768 字节）。
- **托管CI**：`main` run 52563884541、标签 `v0.481.0` run 52563893978 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅验证 ACK 主题 v2 生成、v1/v2 纯 ACK 解析、ack floor 与 workqueue 移除；`$JS.FC.*` flow control 的 v2 半边未实现/未覆盖；未覆盖 +NXT/NAK/TERM/WPI/ack_wait 重投/@deliver 后缀/扩展主题/动态 flag 重载；仅单账户 `$G` memory stream（limits/workqueue 各一个 push consumer）；未覆盖多账户/tier/mirror/source/域切换/file store/集群/leaf/gateway/API 412/并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.480.0 状态更新：JetStream `ACCOUNT.INFO` domain 投影与默认 API 可用性（S117）

- **已实现**：`$JS.API.INFO` handler 在 `jetstream_domain` 非空时向响应加入 `domain` 字符串（对应上游 `JetStreamAccountStats.Domain`，omitempty）；默认 `$JS.API.INFO` 与 `$JS.<domain>.API.INFO` 共用 INFO 分支。
- **验证**：新增 websocket 官方差分 `domain_account_info_and_default_api_match_reference_nats_server`（默认 typed create + 默认/域 typed `query_account` + 原始 INFO；1 event 与官方一致）；lib 76、WebSocket 82→83、总 521、ref 359/998（official 356 + raw3）、117 场景/585 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.480.0`（4,380,160 字节）。
- **托管CI**：`main` run 52554980660、标签 `v0.480.0` run 52554993703 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅验证 `$JS.API.INFO`/`$JS.<domain>.API.INFO` 的 `JetStreamAccountStats.domain` 投影与默认/domain API 可用性；未覆盖 `/jsz` 顶层 domain、`/accountz` 或其他 monitoring stats 的 domain 投影；未覆盖账户限制/多账户、tier、advisories、域限定 ACK subject/deliver/priority、跨域导入导出、mirror/source alternates、域切换/无效 domain 配置、动态重载、consumer/DIRECT.GET/KV/Object Store 端点经 domain、file store/集群/leaf/gateway/API 412/并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.479.0 状态更新：JetStream `$JS.<domain>.API` 路由与 StreamInfo domain 投影（S116）

- **已实现**：`publish_client_message` 识别 `$JS.<domain>.API.*` 并规范化为 `$JS.API.*`，默认 `$JS.API.*` 分支保留；`js_stream_info` 仅 include_created 且 domain 非空时加入 domain，所以 INFO/UPDATE/LIST 有 domain、CREATE 无 domain。
- **验证**：新增 websocket 官方差分 `domain_api_routing_and_stream_info_domain_match_reference_nats_server`（with_domain typed create + 原始 CREATE/INFO/UPDATE/LIST；1 event 与官方一致）；lib 76、WebSocket 81→82、总 520、ref 358/997（official 355 + raw3）、116 场景/580 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.479.0`（4,380,160 字节）。
- **托管CI**：`main` run 52548823354、标签 `v0.479.0` run 52548835059 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅验证 STREAM 四端点与 typed 创建；默认 API 在 domain 配置下的并发可用性由 S117 补齐；未覆盖域限定 ACK/deliver/priority、advisories/events、跨域导入导出、mirror/source alternates、域切换/动态重载、consumer/DIRECT.GET/KV/Object Store 端点逐项差分、file store/集群/leaf/gateway/多账户/API 412/并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.478.0 状态更新：JetStream `CONSUMER.PAUSE` 交付抑制与到期恢复（S115）

- **已实现**：`JsConsumer.pause_woken` + `js_consumer_is_paused`；push `js_push_deliver` 暂停直接返回；pull `js_consumer_next` 暂停时跳过 redelivery/new selection 并保留/注册 waiter；ticker `js_wake_unpaused_consumers` 在到期/恢复时唤醒 push，pull waiter 由周期服务恢复；pause API 更新后重置 wake 状态。
- **验证**：新增 websocket 官方差分 `consumer_pause_suppresses_then_resumes_delivery_matches_reference_nats_server`（push P1 独立 deliver subject、pull C1；near-future pause；150ms 内两边无消息；到期后 push-one/pull-one 均恢复并保留 ack reply；1 event 与官方一致）；S114 回归通过；lib 76、WebSocket 80→81、总 519、ref 357/996（official 354 + raw3）、115 场景/575 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.478.0`（4,379,648 字节）。
- **托管CI**：`main` run 52541734861、标签 `v0.478.0` run 52541745845 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream、每类一个 consumer、近未来暂停到期恢复；未单独覆盖显式 resume 立即唤醒、长 pause、多消息/批量、ack_wait/heartbeat/flow control/rate limit/max_ack_pending 完整交互、no_wait/expires 竞争、断连/重订阅、update/delete/pause 并发、advisory/events、file store/集群/镜像/marker/API 412；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.477.0 状态更新：JetStream `CONSUMER.PAUSE` 请求、配置与 ConsumerInfo 投影（S114）

- **已实现**：新增 pause 请求解析（仅 `{`/`[`、strict、未知字段/数组/截断/类型错误）、UTC 规范化、零值清除/非零（含过去时间）保存、错误响应固定 paused false/零时间、`paused=now<deadline` 与 pause_remaining、ConsumerInfo 的 config.pause_until/paused/pause_remaining 投影；解析先于 lookup。
- **验证**：新增 websocket 官方差分 `consumer_pause_request_and_info_match_reference_nats_server`（25 个归一化结果、17 PAUSE + 8 INFO；1 event 与官方一致）；lib 76、WebSocket 79→80、总 518、ref 356/995（official 353 + raw3）、114 场景/570 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.477.0`（4,376,576 字节）。
- **托管CI**：`main` run 52529141661、标签 `v0.477.0` run 52529149784 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **关键缺口/仍未达到 1.0**：**未实现暂停期间 push/pull 交付抑制、到期定时恢复、pause advisory/events、signal waiter、与 ack_wait/heartbeat/flow control 交互**；仅单账户 memory stream；未覆盖时区/小数秒/非法 time string 完整文案、新 consumer create pause_until、update/pause/delete 并发、clustering/file store/API 412；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.476.0 状态更新：JetStream `DIRECT.GET` `multi_last` 多消息响应（S113）

- **已实现**：新增 `js_direct_get_multi_selection`，按 filter 匹配 concrete subjects 并取每 subject 末条、seq 去重/升序、处理 `up_to_time` 退一与 `up_to_seq`/last、每 filter 后 >1024 → 413、空结果 404 No Results；multi handler 逐条先递减 pending、dgb（忽略 no_hdr）、`batch>0` 限制、按 stored subject+headers+payload 累计 max_bytes，发送带 `Nats-UpTo-Sequence` 的 204 EOB。
- **验证**：新增 websocket 官方差分 `direct_get_multi_last_matches_reference_nats_server`（16 请求；S113B 1025 subjects → 413；1 event 与官方一致）；S109–S112 回归通过；lib 76、WebSocket 78→79、总 517、ref 355/994（official 352 + raw3）、113 场景/565 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.476.0`（4,363,264 字节）。
- **托管CI**：`main` run 52522684357、标签 `v0.476.0` run 52522695131 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream；未覆盖 file store、集群/leaf/gateway、镜像、marker、并发写删、TTL/删除/过期、1024 恰界、同时间戳、max_bytes 与 batch 同时命中、默认 MaxPending 精确边界、负 max_bytes/负 batch、加载失败、API 412、required api level；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.475.0 状态更新：JetStream `DIRECT.GET` `start_time` 单消息与 batch 时间起点（S112）

- **已实现**：单消息 batch=0 且 multi_last 为空时，用 `js_msg_get_start_sequence` 将 `start_time` 转为 lookup seq，再复用 seq/next 查找；batch 路径复用 S111 `js_direct_get_batch_selection` 的 start_time 起点；时间后无消息 404、坏时间 408。
- **验证**：新增 websocket 官方差分 `direct_get_start_time_matches_reference_nats_server`（通过 `STREAM.MSG.GET` 读取消息时间；9 个单消息 + 5 个 batch 请求；1 event 与官方一致）；S109/S111 回归通过；lib 76、WebSocket 77→78、总 516、ref 354/993（official 351 + raw3）、112 场景/560 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.475.0`（4,355,072 字节）。
- **托管CI**：`main` run 52516739814、标签 `v0.475.0` run 52516752563 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream；未实现 multi_last/up_to multi/单消息 start_time+multi_last；未覆盖同时间戳多消息、纳秒/时区/leap second、删除/过期/TTL 空洞复杂边界、并发写删、极大 batch、max_bytes 默认精确边界、负 max_bytes、file store、集群/leaf/gateway、镜像、marker、API 412、required api level；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.474.0 状态更新：JetStream `DIRECT.GET` batch、pending/last headers 与 EOB（S111）

- **已实现**：`JsDirectGetRequest` 保存 `max_bytes`；新增 `js_direct_get_batch_selection`/`js_direct_get_message_headers`；batch!=0 发送 dgb（或 no_hdr 无头消息），按 stored subject+headers+payload 累计 max_bytes、非 no_hdr 路径递减 pending、每帧更新 last sequence，并发送 `204 EOB`；batch>0 首条缺失 404 无 EOB，batch<0 仅 EOB，batch=0 保持单消息 dg。
- **验证**：新增 websocket 官方差分 `direct_get_batch_and_eob_match_reference_nats_server`（13 个 batch 请求、官方 async-nats 多帧订阅；1 event 与官方一致）；S109 与既有 direct get 单测回归通过；lib 76、WebSocket 76→77、总 515、ref 353/992（official 350 + raw3）、111 场景/555 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.474.0`（4,355,072 字节）。
- **托管CI**：`main` run 52508627257、标签 `v0.474.0` run 52508634683 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream；未实现/未覆盖 multi_last、up_to_seq/up_to_time multi、单消息 start_time、batch 中途错误细节、极大 batch/流、并发写删过期、max_bytes 默认 MaxPending 精确边界、负 max_bytes、file store、集群/leaf/gateway 直读、镜像、subject delete markers、API 412、required api level；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.473.0 状态更新：JetStream `STREAM.INFO` subjects_filter 分页与 deleted_details（S110）

- **已实现**：新增 `JsStreamInfoRequest`/`js_parse_stream_info_request`，仅 `{`/`[` 开头解析；strict 未知字段、数组、截断、`offset`/`deleted_details`/`subjects_filter` 类型错误返回 400/10025 且解析先于 stream lookup；`js_stream_info_with_request` 实现 subject 聚合/通配过滤、total/offset=max(offset,0)/limit=100000、按字典序切页、offset 超界保留请求值并省略 subjects、`deleted_details` 扫描 first..last 缺失序列。
- **验证**：新增 websocket 官方差分 `stream_info_subject_filter_deleted_details_matches_reference_nats_server`（typed `info_with_subjects` + 34 个原始请求；1 event 与官方一致）；既有 JetStream 20 项回归通过；lib 76、WebSocket 75→76、总 514、ref 352/991（official async-nats 349 + raw3）、110 场景/550 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.473.0`（4,350,976 字节）。
- **托管CI**：`main` run 52501869697、标签 `v0.473.0` run 52501880828 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream；未覆盖 file store、集群/复制/leader/offline、镜像/source、跨账户、subject delete markers、真实 file 索引/恢复、TTL/删除/清理竞态、超过 100000 subjects 多页、strict=false 官方差分、API level 412、完整 StreamInfo mirror/sources/alternates；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.472.0 状态更新：JetStream `DIRECT.GET` 请求校验、`no_hdr` 与状态优先级（S109）

- **已实现**：新增 `JsDirectGetRequest`/`js_parse_direct_get_payload`/`js_parse_direct_get_request`，对齐上游 `processDirectGetRequest`、`processDirectGetLastBySubjectRequest` 与 `getDirectRequest`：无后缀空体/无选择器 408 Empty Request、坏 JSON/字段类型错误 408 Malformed Request、选择器冲突 408 Bad Request；按 subject 后缀空体/{}/null 有效且携带 seq/batch/start_time/multi_last/up_to_* 等返回 408 Bad Request；未知字段忽略；`no_hdr` 省略全部 headers；缺失 stream 由 404 改为 503 No Responders；`js_find_message` 忽略显式 seq 0 与空 next_by_subj，修复 last_by_subj。
- **验证**：新增 websocket 官方差分 `direct_get_request_validation_matches_reference_nats_server`（S109/S109ND；发布 a/b/a/header/disabled；54 个请求覆盖 Empty/Malformed/Bad/成功/`no_hdr`/缺失与禁用 stream；1 event 与官方一致）；lib 76、WebSocket 74→75、总 513、ref 351/990（official async-nats 348 + raw3）、109 场景/545 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.472.0`（4,324,352 字节）。
- **托管CI**：`main` run 52496035141、标签 `v0.472.0` run 52496044727 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream 单消息 DIRECT.GET；未实现 batch、multi_last、start_time、up_to_seq、up_to_time、max_bytes/EOB 多消息语义，未覆盖 file store、集群/leaf/gateway 直读、镜像、412 Required Api Level、TTL/计数器交互、并发竞态；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.471.1 状态更新：JetStream `STREAM.DELETE`/`CONSUMER.INFO`/`CONSUMER.DELETE` 空请求校验（S108）

- **已实现**：新增 `js_is_empty_request` 对齐 `isEmptyRequest`（空体/精确 `{}`/解析后空对象为空；无效 JSON、非空对象、数组、`null`、字符串、仅空白为非空），并在三 API lookup/删除前检查，非空返回 400/10038/`expected an empty request payload` 及对应 response type。
- **验证**：新增 websocket 官方差分 `stream_consumer_empty_request_validation_matches_reference_nats_server`（三 API 对 x/非空对象/数组/null/空格均 10038；空体/{}/空白空对象成功；info/delete/stream delete 资源未被误删并随后成功删除；1 event 与官方一致）；lib 76、WebSocket 73→74、总 512、ref 350/989（official async-nats 347 + raw3）、108 场景/540 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.471.1`（4,319,744 字节）。
- **托管CI**：`main` run 52490221870、标签 `v0.471.1` run 52490232910 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream 三 API；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 scatter/gather、集群 proposal、consumer 类型/过滤差异、consumer info 全字段、其他潜在空请求 endpoint、极大 JSON/无效 UTF-8/深层嵌套；其余 limits 与其他 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.471.0 状态更新：JetStream `CONSUMER.NAMES`/`CONSUMER.LIST` 严格分页与解析顺序（S107）

- **已实现**：新增 `JsConsumerPageRequest`、`js_parse_consumer_page_request(payload, strict)`、`js_consumer_page_error`：解析前移到 stream 查找之前；非 JSON/空体默认 offset0；strict 未知字段/EOF/offset int/数组 10025；offset 负数归零并夹到 total；stream not found 与解析错误统一 type/error/total0/offset0/limit0/consumers[]；保持名称排序与 1024/256 上限。
- **验证**：新增 websocket 官方差分 `consumer_names_list_validation_matches_reference_nats_server`（创建 S107 与 C1/C2/C3；typed consumer_names；NAMES/LIST offset1/10/-1/not-json；strict unknown/offset string/数组/offset float；缺失 stream + 损坏 JSON 10025 与 `{}` 404/10059；1 event 与官方一致）；lib 76、WebSocket 72→73、总 511、ref 349/988（official async-nats 346 + raw3）、107 场景/535 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.471.0`（4,319,232 字节）。
- **托管CI**：`main` run 52484903136、标签 `v0.471.0` run 52484911391 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream CONSUMER.NAMES/LIST；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 scatter/gather/offline/missing、strict=false 官方差分、超过 1024/256 大分页、完整 ConsumerInfo 字段与 ts、ephemeral/内部 consumer 可见性、LIST offline/missing、consumer 并发/排序竞态；其余 limits 与其他 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.470.0 状态更新：JetStream `STREAM.NAMES`/`STREAM.LIST` 严格分页与 subject filter（S106）

- **已实现**：新增 `JsStreamPageRequest`、`js_parse_stream_page_request(payload, strict, is_names)`、`js_stream_page_error`：仅 `{`/`[` 开头请求解析；非 JSON/空体默认 offset0 无 filter；strict 未知字段/EOF/offset int/subject string/数组 10025（按 API 结构体文案）；offset 负数归零，两 API 夹到 total；两 API 均支持 subject filter 并用 `js_filters_overlap` 判断 SubjectsCollide；错误响应保留 total/offset/limit0 与 streams null/[]。
- **验证**：新增 websocket 官方差分 `stream_names_list_validation_matches_reference_nats_server`（创建 A/B/C；typed stream_names；NAMES/LIST exact/wildcard filter、offset1/10/-1、not-json、strict 错误；1 event 与官方一致）；lib 76、WebSocket 71→72、总 510、ref 348/987（official async-nats 345 + raw3）、106 场景/530 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.470.0`（4,319,744 字节）。
- **托管CI**：`main` run 52477958212、标签 `v0.470.0` run 52477967638 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory Streams NAMES/LIST；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 scatter/gather/offline/missing、strict=false 官方差分、超过 1024/256 大分页、真实 StreamInfo 全字段与 ts、无 subjects 的名称回退碰撞、LIST offline/missing、STREAM.INFO deleted_details/subjects_filter/分页；其余 limits 与其他 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.469.0 状态更新：JetStream `STREAM.PURGE` 严格请求校验与零值归一化（S105）

- **已实现**：新增 `JsStreamPurgeRequest`/`js_parse_stream_purge_request(payload, strict)`/`js_is_json_object_or_array`/`js_stream_purge_error`：仅首个非空白字节为 `{`/`[` 时解析 JSON，空体/非 JSON 保持全量 purge；strict 未知字段 10025、截断 `unexpected EOF`、字段类型 Go 文案、JSON 数组 10025 `server.JSApiStreamPurgeRequest`；`seq>0 && keep>0` 10003；`seq=0`/`keep=0`/空 `filter` 归一化为未设置；解析/冲突先于 stream 查找与 sealed/deny；所有 PURGE 错误响应包含 `purged:0`。
- **验证**：新增 websocket 官方差分 `jetstream_purge_validation_matches_reference_nats_server`（seq+keep 10003、unknown/类型/数组/截断 10025、状态保持 5/1/5；seq:0 全量 purged5、keep:0 purged2、空 filter purged5、非 JSON purged5；typed sequence20 purged2 状态 3/20/22；1 event 与官方一致）；lib 76、WebSocket 70→71、总 509、ref 347/986（official async-nats 344 + raw3）、105 场景/525 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.469.0`（4,316,160 字节）。
- **托管CI**：`main` run 52471880397、标签 `v0.469.0` run 52471890835 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream STREAM.PURGE；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 file 索引/冷热分区、strict=false 官方差分、filter 通配符/无效 subject 错误、seq 超过 last_seq 的 compact 边界、consumer filter/pending 全字段、rate reservation、subject delete marker、部分失败与错误 `purged` 非零；其余 limits 与其他 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.468.0 状态更新：JetStream `STREAM.MSG.GET` 请求校验、`no_hdr` 与 `start_time`（S104）

- **已实现**：新增 `JsMsgGetRequest`/`js_parse_msg_get_request(payload, strict)` 及字段类型 helper：空请求/空对象 10003；strict 截断 `unexpected EOF`、未知字段 10025、所有已知字段大小写不敏感匹配并校验 uint64/int/string/bool/time.Time/multi_last 类型；batch/max_bytes >0 与五种选择器冲突 10003；解析与冲突检查先于 stream 查找；`js_msg_get_start_sequence` 按消息 RFC3339 时间选择首条不早于起点的序列；`no_hdr=true` 省略响应 `hdrs`；移除无调用的旧 `js_get_message`。
- **验证**：新增 websocket 官方差分 `jetstream_msg_get_validation_matches_reference_nats_server`（typed get_raw_message(1)/缺失99、first from1/from2、next、last；raw seq1 含 hdrs、no_hdr 省略；start_time 返回 seq1、2099 后 404/10037；空请求/冲突/batch/max_bytes 10003；未知字段/seq/no_hdr/start_time 类型错误 10025；截断 `{` unexpected EOF；1 event 与官方一致，仅归一化响应 time）；lib 76、WebSocket 69→70、总 508、ref 346/985（official async-nats 343 + raw3）、104 场景/520 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.468.0`（4,309,504 字节）。
- **托管CI**：`main` run 52466286750、标签 `v0.468.0` run 52466296504 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream MSG.GET；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实索引式时间查找、删除区间/同时间多消息、batch 批量实现、`multi_last`/`up_to_*` 语义、invalid RFC3339 精确文案、strict=false 官方差分、`last_by_subj` 通配符、DIRECT.GET 对照与集群 proposal；其余 limits 与其他 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.467.1 状态更新：JetStream `STREAM.MSG.DELETE` 请求与错误语义（S103）

- **已实现**：新增 `js_parse_msg_delete_request(payload, strict)` 对齐上游 `isEmptyRequest`/`s.unmarshalRequest`/`JSApiMsgDeleteRequest`：空体/`{}`/空对象返回 10003 `bad request`；strict 下截断 JSON 返回 10025 `unexpected EOF`，未知字段按顺序返回 10025 `json: unknown field "字段"`，字段名大小写不敏感匹配 `seq`/`no_erase`；校验 uint64/bool 类型并生成 Go 字段错误文案；`seq` 缺省/`null` 为 0、`no_erase` 缺省/`null` 为 false；处理顺序改为先解析请求、再查 stream、再 sealed/deny_delete；缺失或零序列由 404/10037 改为 400/10043 `sequence {seq} not found`。
- **验证**：新增 websocket 官方差分 `jetstream_msg_delete_errors_match_reference_nats_server`（typed 删除 seq2 成功、重复 10043；空请求/空对象 10003；未知字段/多余字段 10025；seq 字符串/负数、no_erase 字符串类型错误；截断 JSON unexpected EOF；no_erase 删除 seq1；未知字段请求不删除；typed 删除 seq3 最终 0/4/3；1 event 与官方一致）；lib 76、WebSocket 68→69、总 507、ref 345/984（official async-nats 342 + raw3）、103 场景/515 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.467.1`（4,293,632 字节）。
- **托管CI**：`main` run 52460548459、标签 `v0.467.1` run 52460556834 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream typed `delete_message`/`Client::request`；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 erased 数据布局、`no_erase` 文件擦除差异、strict=false 官方差分、rate reservation 竞态、push 重投递、subject delete marker、consumer 全字段与集群 proposal；其余 limits 与其他 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.467.0 状态更新：JetStream 消息级 TTL（S102）

- **已实现**：`js_message_ttl` 对齐上游 `getMessageTTL`/`parseMessageTTL`：exact-case `Nats-TTL`，缺失/空为 0，大小写不敏感 `never` 为 -1，Go duration ≥1s 取整秒，duration 失败回退 `parseInt64` 数字回绕；`js_parse_int64_decimal_wrapping` 镜像上游。发布入口对合法非零 TTL 且流未启用按 expected-stream 优先级返回 10166，无效 TTL 在期望/rollup/去重/计数器检查后、存储前返回 10165。`js_expire_stream` 逐消息从保留 header 解析 TTL：`never` 绕过 `max_age`，启用 TTL 且正数到期即删，否则按 `max_age` 删除并终止 pending、更新 seq。
- **验证**：新增 lib 单测 `message_ttl_parser_matches_upstream_examples`（duration/整数秒/`never` 大小写/前导零/前导空格/尾随空格/短 duration/负数/缺省空值/小写 key）；新增 websocket 官方差分 `jetstream_message_ttl_matches_reference_nats_server`（`S102D` 普通 seq1、`1s`/`NEVER`/`1`→10166、`500ms`/`something`/`0`/尾随空格→10165、`00` 接受 seq2；`S102` 错误不存储、普通/1s/1/1.5s/3s 到期阶段、DIRECT.GET header；`S102N` never/普通/5s 在 max_age=1s 下最终仅 never；1 event 与官方一致）；lib 75→76、WebSocket 67→68、总 506、ref 344/983（official async-nats 341 + raw3）、102 场景/510 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.467.0`（4,286,976 字节）。
- **托管CI**：`main` run 52456006652、标签 `v0.467.0` run 52456015101 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream typed `PublishMessage`；未覆盖 sourced/mirror、跨账户/集群/file 重启/trace/atomic/batch、subject delete marker、调度、TTL 对 push/pull pending/重投递完整影响、与 limits/rollup/cleanup 的复杂交互及其他 header 优先级组合；其余 limits 与其他 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.466.0 状态更新：JetStream 消息计数器（S101）

- **已实现**：`JsCounterNumber` 以字符串十进制镜像 `big.Int.SetString(...,10)` 与任意精度有符号加法；`js_counter_headers_incompatible` 覆盖 `Nats-Rollup`、`Nats-Expected-Stream`、`Nats-Expected-Last-Sequence`、`Nats-Expected-Last-Msg-Id`、`Nats-Expected-Last-Subject-Sequence` 及其 `-Subject`；发布路径返回 10171/10168/10170，计数流缺失在期望/rollup 检查后返回 10169；去重命中仍返回无 `val` 的 duplicate ack；未命中时 `js_counter_next_total` 读取同 subject 最新消息并累计，生成 `{"val":"..."}`、保留原始 `Nats-Incr` header、重查 `max_msg_size`（10054）后存储；成功 ack 带 `val`，损坏前值返回 10172。
- **验证**：新增 websocket 官方差分 `jetstream_message_counter_matches_reference_nats_server`（`S101D` 未启用计数器普通发布 seq1，增量与带 payload 增量均 10168；`S101` 计数流缺失空/带 payload 10169、`bogus` 10171、增量+payload 10170、六类互斥 header 各 10171 且拒绝不存储；`+1→1`、`+2→3`、`-3→0`、`+1→1`、`-1→0`；`Nats-Msg-Id` 首存 seq6 val=1、重发 duplicate=true/seq6/无 val、随后 +1 seq7 val=2；大整数 ...892 再 +1→...893；DIRECT.GET 校验 seq1/seq9 payload 与原始 header；最终 messages=9/first=1/last=9；1 event 与官方一致）；lib 保持 75、WebSocket 66→67、总 504、ref 343/982（official async-nats 340 + raw3）、101 场景/505 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.466.0`（4,284,928 字节）。
- **托管CI**：`main` run 52451555339、标签 `v0.466.0` run 52451563176 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream typed `PublishMessage` ASCII 十进制增量；未覆盖 sourced、`Nats-Counter-Sources`、跨账户/集群/副本、file 重启、trace、atomic/batch、存储损坏 10172 官方差分、淘汰后累计恢复、rollup 后重算及 TTL/调度组合；其余 limits 与其他 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.465.0 状态更新：JetStream 保留 header 值解析（S100）

- **已实现**：重写 `js_header_value` 对齐 Go `getHeader`/`sliceHeader`：复用 `header_key_index` 精确大小写 key（CRLF 前导、紧跟冒号、相对偏移 `<2` 语义），仅跳过 key 后前导 `' '`，值收集到 CRLF 并保留尾随空格；不再对 key/value 做大小写不敏感或 `trim()`。所有保留 header 调用方共用该解析。
- **验证**：新增 websocket 官方差分 `jetstream_reserved_header_value_parsing_matches_reference_nats_server`（S100 allow_rollup memory：小写 `nats-expected-stream: OTHER` 被忽略接受 seq1；`Nats-Expected-Stream: "S100 "` 返回 400/10060；`Nats-Expected-Last-Sequence: "1 "` 返回 400/10071 "wrong last sequence: 1"；状态保持1/1/1；规范 `Nats-Expected-Stream: S100` 接受 seq2、状态2/1/2；小写 `nats-rollup: ALL` 不触发 rollup 接受 seq3、最终3/1/3；1 event 与官方一致）；lib 保持 75、WebSocket 65→66、总 503、ref 342/981（official 339 + raw3）、100 场景/500 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.465.0`（4,273,152 字节）。
- **托管CI**：`main` run 52447013968、标签 `v0.465.0` run 52447021828 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 typed `PublishMessage` ASCII 小写保留 key 与尾随空格/规范值；未覆盖前导 tab/多空格/无 CRLF/重复 header/Unicode/非UTF-8/畸形 header，未逐项官方差分其他共用调用方，未覆盖 sourced/mirror/跨账户/集群/batch/file 重启/trace；其余 limits 与其他 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.464.0 状态更新：JetStream `Nats-Rollup` 大小写规范化（S99）

- **已实现**：新增 `js_rollup_value`（过滤空值并 `to_lowercase`）；`rollup_rejection` 与 `js_store_message` 共用该 helper，`SUB`/`ALL` 正确执行按 subject/全 stream 清除后存储；非法值返回 500/10111/"rollup value invalid: \"小写值\""；`discard_new_per_subject` 非空判断保持原样。
- **验证**：新增 websocket 官方差分 `jetstream_rollup_header_case_normalization_matches_reference_nats_server`（S99 memory stream allow_rollup/allow_direct；a1 seq1/b1 seq2/a2 seq3；s99.a + Nats-Rollup SUB + a3 → seq4，状态 messages2/first2/last4；s99.b + ALL + b2 → seq5，状态 1/5/5；s99.a + BOGUS → 500/10111/"rollup value invalid: \"bogus\"" 不存储，最终 1/5/5；1 event 与官方一致）；lib 保持 75、WebSocket 64→65、总 502、ref 341/980（official 338 + raw3）、99 场景/495 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.464.0`（4,273,664 字节）。
- **托管CI**：`main` run 52441018555、标签 `v0.464.0` run 52441025600 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream typed `PublishMessage` 的 `SUB`/`ALL`/`BOGUS` ASCII 值；未覆盖混合/Unicode/空白/rollup not permitted 专项、其他 header 组合、sourced/mirror/跨账户/集群/batch/file 重启/trace 或每条清除消息/consumer pending 的完整效果；其余 limits 与其他 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.463.0 状态更新：JetStream 入站状态行规范化（S98）

- **已实现**：新增 `js_headers_without_status`（对齐上游 `removeHeaderStatusIfPresent`：只处理 `NATS/1.0` 前缀且首个 CR 位于 prefix 之后，删除 prefix 至 CR 的状态文本，规范化后 len=12 返回 None，否则 `Cow`）；JetStream 分支先调用它，再调用 S94 `js_headers_without_request_info`；过滤链结果用于全部期望 header、rollup、`max_msg_size`/64KiB、discard、去重与 `js_store_message`；核心 `publish_with_responders` 仍使用原始 headers。
- **验证**：新增 websocket 官方差分 `jetstream_status_header_normalization_matches_reference_nats_server`（S98 memory stream max_msg_size=24 allow_direct；raw HPUB `NATS/1.0 200 OK`+X-Keep:v 30B→23B 接受 seq1，核心订阅 status=200/description=OK/X-Keep=v，DIRECT.GET 有 X-Keep；仅状态行 header 规范化为 nil 接受 seq2，核心 200/OK，存储无 X-Keep；最终 messages2/first1/last2；1 event 与官方一致）；lib 保持 75、WebSocket 63→64、总 501、ref 340/979（official 337 + raw3）、98 场景/490 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.463.0`（4,263,936 字节）。
- **托管CI**：`main` run 52432659036、标签 `v0.463.0` run 52432667612 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream raw HPUB `200 OK` 状态行、空 payload；未覆盖其他状态码/描述、畸形状态行、与 Nats-Request-Info 同时出现、sourced/mirror/跨账户/集群/batch/file 重启/trace 或完整系统 header 比较；其余 limits 与其他 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.462.1 补丁：S43 动态统计测试稳定性

- **变更**：`tests/reference_differential.rs` 的 `run_s43_suite` 在两次 `raw.ack` 后调用 `wait_s43_ack_state` 轮询 `/jsz?consumers=1`，等待 `ack_floor` 达到期望（consumer_seq/stream_seq 1/1 与 2/2）、`num_ack_pending=0`、`num_pending` 为 1/0 后再记录正式 observed event，消除官方异步 ACK 处理与 `/jsz` 观测之间的竞态（上轮最终文档 CI 事件 6 抖动）。生产代码未改动。
- **验证**：S43 定向官方差分 `s43_consumer_detail_reference_differential_in_rust` 连续 10 次通过；全量 Rust 500 passed / 0 failed（lib 75、WebSocket 63），参考差分 339/978（official async-nats 336 + raw3），97 场景/485 图；事件内容与计数不变。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.462.1`（4,262,912 字节）。
- **托管CI**：`main` run 52427725882、标签 `v0.462.1` run 52427732816 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅测试稳定性补丁，不改变 S97 及此前能力边界；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.462.0 状态更新：`Nats-Expected-Last-Subject-Sequence-Subject` 覆盖与 10193（S97）

- **已实现**：新增 `State.js_last_sequence_for_subject_in_stream(stream_name, subject)` 在当前匹配 stream 内按精确 subject 取最后 seq（缺失 0）；`publish_client_message` 解析 `Nats-Expected-Last-Subject-Sequence` 与 `Nats-Expected-Last-Subject-Sequence-Subject`（空值过滤）；sequence 存在时 `sequence_subject = override.unwrap_or(subject)`，与实际不等 → 400/10071/"wrong last sequence: {actual}"；仅 override 无 sequence → 400/10193/"missing sequence for expected last sequence per subject"；无论 reply 是否存在都 return，仅 reply 非空时发送错误 ack。
- **验证**：新增 websocket 官方差分 `jetstream_expected_subject_sequence_override_matches_reference_nats_server`（S97 memory stream：s97.a seq1、s97.b seq2、s97.a seq3；s97.a expected=3+override s97.b → 10071 "wrong last sequence: 2"；expected=2+override s97.b 接受 seq4；s97.b 仅 override s97.a → 10193；s97.b expected=1+override s97.c → 10071 "wrong last sequence: 0"；最终 messages4/first1/last4；1 event 与官方一致）；lib 保持 75、WebSocket 62→63、总 500、ref 339/978（official 336 + raw3）、97 场景/485 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.462.0`（4,262,912 字节）。
- **托管CI**：`main` run 52422236727、标签 `v0.462.0` run 52422246053 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream 普通带 reply 发布的覆盖与 10193；未覆盖 sourced/mirror/跨账户/集群/batch/file 重启/trace、无 reply 覆盖组合、畸形 header、incompatible-header 组合或其他 limits；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.461.0 状态更新：`Nats-Expected-Last-Msg-Id` 与无 reply `Nats-Expected-Last-Subject-Sequence`（S96）

- **已实现**：`JsStream` 新增 `last_msg_id`（创建为空；正常存储与 Interest 无兴趣跳过路径更新为当前消息 `Nats-Msg-Id` 或空；自定义 file snapshot 写入并在旧快照缺失时从末条消息回退）；`publish_config` 增加 `last_msg_id`，`expected_rejection` 在期望 stream/last sequence 后对非空 `Nats-Expected-Last-Msg-Id` 与 `last_msg_id` 不等返回 400/10070/"wrong last msg ID: {last_msg_id}"（实际可为空）；`Nats-Expected-Last-Subject-Sequence` 改用 `js_expected_u64_header`，mismatch 无论是否有 reply 都拒绝，仅 reply 非空时发送 10071。
- **验证**：新增 websocket 官方差分 `jetstream_expected_last_msg_id_and_no_reply_subject_sequence_match_reference_nats_server`（S96 memory stream：id-1 seq1、expected id-1+message_id id-2 seq2、错误 expected id-1 → 10070 "wrong last msg ID: id-2"、expected id-2 无新 id seq3、再次错误 expected id-2 → 10070 "wrong last msg ID: "；无 reply expected-last-subject-seq 0（实际3）静默拒绝状态3/1/3、无 reply 期望3 接受 seq4，最终4/1/4；1 event 与官方一致）；lib 保持 75、WebSocket 61→62、总 499、ref 338/977（official 335 + raw3）、96 场景/480 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.461.0`（4,259,328 字节）。
- **托管CI**：`main` run 52417897236、标签 `v0.461.0` run 52417905417 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户 memory stream 普通带/无 reply 发布的 last-msg-id 与无 reply last-subject-sequence；未单独差分 purge/删除/file 重启/集群/sourced/mirror/atomic batch/trace、组合错误优先级、subject 扩展、incompatible-header 或畸形 header；其余 limits 与其他 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.460.0 状态更新：JetStream `Nats-Expected-Stream` 与 `Nats-Expected-Last-Sequence`（S95）

- **已实现**：`publish_client_message` 的 stream 预检查在 `publish_config` 中加入 `stream.last_seq`，使用 S94 过滤后的 `js_headers` 读取 `Nats-Expected-Stream` 与 `Nats-Expected-Last-Sequence`：前者非空且 != stream 名返回 400/10060/"expected stream does not match"；否则后者非空十进制解析值（失败回退 u64::MAX）与 `last_seq` 不等返回 400/10071/"wrong last sequence: {last_seq}"；`expected_rejection` 位于 rollup 后、discard-new 前，拒绝时回复 error 并直接 return，不存储、不推进序列。
- **验证**：新增 websocket 官方差分 `jetstream_expected_stream_and_last_sequence_match_reference_nats_server`（S95 memory stream：普通发布 seq1；`expected_stream("S95")` 接受 seq2、`expected_stream("OTHER")` 10060；`expected_last_sequence(2)` 接受 seq3、再次 `expected_last_sequence(2)` 返回 10071 "wrong last sequence: 3"；最终 messages3/first1/last3；1 event 与官方一致）；lib 保持 75、WebSocket 60→61、总 498、ref 337/976（official 334 + raw3）、95 场景/475 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.460.0`（4,257,280 字节）。
- **托管CI**：`main` run 52412152463、标签 `v0.460.0` run 52412161049 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单账户普通带 reply 发布的 `Nats-Expected-Stream` 与十进制 `Nats-Expected-Last-Sequence`；未实现 `Nats-Expected-Last-Msg-Id`、subject 扩展、incompatible-header 组合；旧 `Nats-Expected-Last-Subject-Sequence` 无 reply 语义仍未对齐；其余 limits 与其他 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.459.0 状态更新：JetStream 入站移除 `Nats-Request-Info` header（S94）

- **已实现**：`publish_client_message` 的 JetStream 分支按上游语义移除精确大小写的 `Nats-Request-Info` 行（CRLF 前导、`:` 紧跟、循环删除行含 CRLF、剩余仅 `NATS/1.0\r\n\r\n` 返回 None、无匹配时零拷贝借用）；过滤后的 headers 用于 expected-last-subject-seq、rollup、`max_msg_size`、64KiB header、discard-new max_bytes 与 `Nats-Msg-Id` 去重并传入 `js_store_message`；核心 `publish_with_responders` 仍使用原始 headers。
- **验证**：新增 websocket 官方差分 `jetstream_request_info_header_stripped_matches_reference_nats_server`（S94 `max_message_size=30`、`allow_direct=true`：首条 Nats-Request-Info 60B+X-Keep:v 原始 header 104B 剥离后 23B 接受 seq1，核心订阅保留两个原始 header，DIRECT.GET 存储消息仅 X-Keep:v；第二条仅 Nats-Request-Info 剥离为空接受 seq2，核心订阅仍保留、存储不含；状态 messages2/first1/last2；1 event 与官方一致）；lib 保持 75、WebSocket 59→60、总 497、ref 336/975（official 333 + raw3）、94 场景/470 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.459.0`（4,256,768 字节）。
- **托管CI**：`main` run 52406842888、标签 `v0.459.0` run 52406852927 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅精确大小写该 header 的单账户普通 PUB/HPUB 入站路径；未覆盖 sourced/mirror/跨账户/集群/atomic batch/file 重启/其他保留 header，且不比较 DIRECT.GET 全部系统 header；其余 limits 与其他 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.458.1 补丁：S65 closed-client 测试稳定性

- **变更**：`tests/websocket.rs` 的 `closed_connz_raw_ring2` 在读取 `PONG` 后对写半部调用 `shutdown()` 发送干净 FIN，并读取直到服务端关闭（EOF）后再 drop；避免 Windows 在仍有未读接收数据时 drop 产生 RST，使关闭原因在 `Read Error` 与 `Client Closed` 间抖动。生产代码未改动。
- **验证**：S65 定向官方差分 `closed_client_ring_and_connz_state_match_reference_nats_server` 连续 10 次通过；全量 Rust 496 passed / 0 failed（lib 75、WebSocket 59），参考差分 335/974（official async-nats 332 + raw3），93 场景/465 图；事件内容与计数不变。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.458.1`（4,254,208 字节）。
- **托管CI**：`main` run 52400943877、标签 `v0.458.1` run 52400951992 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅测试稳定性补丁，不改变 S93 及此前能力边界；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.458.0 状态更新：JetStream `max_msg_size` 包含 headers 与 64KiB header 上限（S93）

- **已实现**：`publish_client_message` 的 stream 预检查取 HPUB header 长度 `header_len`；`max_msg_size >= 0` 时按上游 `len(hdr) > max || len(msg) > max - len(hdr)` 判断并返回 400/10054/"message size exceeds maximum allowed"；`header_len > u16::MAX`（65535）返回 400/10097/"header size exceeds maximum allowed of 64k"；错误回复后不存储、不推进 stream 序列号。
- **验证**：新增 websocket 官方差分 `jetstream_stream_message_and_header_size_limits_match_reference_nats_server`（S93 max_msg_size=20：纯 payload 20B 接受/21B 10054、`X-K: v` 20B header 空 payload 接受/加 1B payload 10054、`X-Long` header-only 10054、状态 messages2/first1/last2；S93H 默认 max_msg_size=-1：header 65535B 接受/65536B 10097、状态 messages1；2 个 normalized events 与官方一致）；lib 保持 75、WebSocket 58→59、总 496、ref 335/974（official 332 + raw3）、93 场景/465 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.458.0`（4,254,208 字节）。
- **托管CI**：`main` run 52393754019、标签 `v0.458.0` run 52393764813 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅覆盖单账户普通客户端 PUB/HPUB 预检查；未覆盖 sourced/mirror、集群提议、atomic batch、Nats-Request-Info 剥离、headers 状态行规范化或其他 limits；`/varz.cpu` 仍 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.457.0 状态更新：JetStream `default_max_consumers` / stream `max_consumers` 限额执行（S92）

- **已实现**：`handle_js_api` 的 CONSUMER.CREATE / CONSUMER.DURABLE.CREATE 新消费者插入路径检查有效上限：stream `max_consumers>0` 优先，否则 `default_max_consumers>0`，否则不限；达到上限返回 code=400、err_code=10026、description="maximum consumers limit reached"；已有同名消费者提前走幂等/更新路径。
- **验证**：新增 websocket 官方差分 `jetstream_default_max_consumers_limit_matches_reference_nats_server`（default_max_consumers=1：C1 成功、C2 10026、C1 幂等重建成功；S92B stream max_consumers=2：B1/B2 成功、B3 10026；1 个 normalized event 含 limits/布尔/错误字符串，与官方一致）；lib 保持 75、WebSocket 57→58、总 495、ref 334/972（official 331 + raw3）、92 场景/460 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.457.0`（4,254,720 字节）。
- **托管CI**：`main` run 52386922643、标签 `v0.457.0` run 52386932469 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅默认/stream 消费者限额；账户级 limits、direct/sourcing 排除、集群 inflight、动态降低限额后的恢复未实现；其他 limits 仍仅配置/投影；`/varz.cpu` 仍 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.456.0 状态更新：`/jsz.config` 的 max_memory/max_storage 与运行时配置官方差分（S91）

- **已实现**：`jsz_json` 的 config 改为使用与 `/varz.jetstream.config` 相同的解析：`max_memory` 显式非负覆盖或动态物理内存默认，`max_storage` 显式非负覆盖或 1TiB；复用 S87 strict/sync/always/domain/compress_ok 与 S88 limits 投影；`/jsz` 不再把 max_memory/max_storage 固定为 0。
- **验证**：新增 websocket 官方差分 `jsz_config_limits_match_reference_nats_server`（候选加载配置、官方进程；overrides 与 defaults 两变体各 1 个 normalized event 含 async-nats 连接，store_dir 归一化，`/jsz.config` 与 limits 全一致）；更新 monitoring jsz pristine 测试为显式 max 123456789/987654321 并期望 compress_ok=true；lib 保持 75、WebSocket 56→57、总 494、ref 333/971（official 330 + raw3）、91 场景/455 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.456.0`（4,254,208 字节）。
- **托管CI**：`main` run 52381031531、标签 `v0.456.0` run 52381041943 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 `/jsz.config` 与 limits 投影；domain/strict/compress_ok 仅投影，不执行；limits 不强制（default_max_consumers 后续由 S92 执行）；文件仍为自定义 JSON 快照；`/varz.cpu` 仍 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.455.0 状态更新：File storage JetStream memory/storage 统计与投影（S90）

- **已实现**：新增 `js_storage_bytes`，按 stream `config.storage`（file/其他）分类累计 `js_storage_record_size`；`/varz.jetstream.stats` 的 memory/storage、`/jsz` 顶层与 `account_details` 的 memory/storage、`$JS.API.INFO` 的 ACCOUNT.INFO memory/storage 均使用拆分；`/jsz` 的 `bytes` 保持 memory+storage。Memory stream 行为不变，File stream storage 不再固定 0。
- **验证**：新增 websocket 官方差分 `varz_and_jsz_file_storage_stats_match_reference_nats_server`（候选加载配置、官方进程；官方 async-nats typed 创建 S90 File stream、两条 PubAck、typed query_account；2 events：initial 全零与 after varz stats/jsz/account 全一致；候选断言 memory=0、storage=jsz.bytes、account storage 一致、api total2/errors0）。lib 保持 75、WebSocket 55→56、总 493、ref 332/969（official 329 + raw3）、90 场景/450 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.455.0`（4,254,208 字节）。
- **托管CI**：`main` run 52375124234、标签 `v0.455.0` run 52375135205 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机单账户 File stream、无 max_bytes/consumer/TTL/API 错误；文件仍为自定义 JSON 快照而非官方 filestore，预留非零 max_bytes 未做官方差分；`/jsz` max 仍 0（后续由 S91 补齐）；`/varz.cpu` 仍 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.454.1 测试稳定性补丁（S65）

- **变更**：仅修改 `tests/websocket.rs` 的 S65 `closed_connz_scenario`：ring-2 从 async-nats 改为原始 TCP 客户端 `closed_connz_raw_ring2`，显式发送与 async-nats 等价的 CONNECT/SUB/PUB/PING，等待 MSG/PONG 后直接关闭 TCP、不发送 UNSUB。生产代码、事件内容与数量不变。
- **背景**：async-nats `Subscriber::drop` 会先把 UNSUB 入队再关闭连接；在托管 Windows runner 上，候选/官方可能收到不同顺序，导致 `closed_ring` 的订阅快照出现 `subscriptions=1` 与 `0` 的竞态。v0.450.0/v0.454.0 的 main CI 曾因此首轮失败（tag 运行通过），重跑成功。
- **验证**：定向 S65 连续 5 次通过；全量 **492 passed / 0 failed**（lib 75、WebSocket 55）；参考差分 **331/967**；89 场景/445 图。原生 Windows 干净运行时 `F:\DSH-code\.tmp\native-s90-runtime`；证据 `artifacts/verification/v0.454.1/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.454.1`（4,257,792 字节）。
- **托管CI**：`main` run 52368097728、标签 `v0.454.1` run 52368107145 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：本补丁仅修复测试时序；所有 S89 边界与其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口不变；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.454.0 状态更新：真实 stream/consumer/API 下的 `/varz.jetstream.stats` 官方差分（S89）

- **验证**：新增 websocket 官方差分 `varz_jetstream_stats_with_stream_and_api_match_reference_nats_server`（候选加载配置、官方进程；官方 async-nats typed JetStream 创建 S89 memory stream、pull consumer C1、两次 PubAck 发布；2 个 normalized events：initial stats 全零、after 完整 stats 一致；候选直接断言 memory>0、storage=0、accounts=1、ha_assets=0、api level5/total2/errors0）。生产代码未改，复用 S85 聚合与 S42/S43 动态路径；lib 保持 75、WebSocket 54→55、总 492、ref 331/967（official 328 + raw3）、89 场景/445 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.454.0`（4,257,792 字节）。
- **托管CI**：`main` run 52358473302（attempt 2 重跑成功；首轮为既有 S65 时序抖动）、标签 `v0.454.0` run 52358482695 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅单机单账户 memory stream、无 max_bytes/API 错误；file stream storage 统计（后续由 S90 补齐）、预留、交付/ACK/删除/TTL、多 stream/多账户/集群 HA 未覆盖；`/varz.cpu` 仍 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.453.0 状态更新：JetStream `limits` 全字段与 batch 配置投影（S88）

- **已实现**：`ServerConfig` 新增 `jetstream_max_request_batch`、`jetstream_max_ack_pending`、`jetstream_max_ha_assets`、`jetstream_max_duplicate_window`、`jetstream_max_batch_inflight_per_stream`、`jetstream_max_batch_inflight_total`、`jetstream_max_batch_size`、`jetstream_max_batch_timeout`；`apply_jetstream_limits` 每次解析重置并按上游键名读取整数/duration/batch，`apply_jetstream_batch_limits` 解析 batch，`parse_limit_duration` 只接受 duration 字符串，default_max_consumers=0 归一化 1000；`jetstream_limits_json` 统一生成 `/varz.jetstream.limits` 与 `/jsz.limits`（零值省略、duration 纳秒）。
- **验证**：新增 lib 单测 `jetstream_limits_batch_and_duration_fields_parse`；新增 websocket 官方差分 `jetstream_limits_fields_match_reference_nats_server`（候选 `load_config_file`、官方配置文件；2 变体 all_limits/zero_limits，每个 2 个 normalized events 含 async-nats 连接，共 4 events，store_dir 归一化）；lib 74→75、WebSocket 53→54、总 491、ref 330/965（official async-nats 327 + raw3）、88 场景/440 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.453.0`（4,257,792 字节）。
- **托管CI**：`main` run 52352394344、标签 `v0.453.0` run 52352404150 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅配置解析与监控投影，不实现任何限额在 Stream/Consumer/API/batch 执行路径的强制；`/jsz` 新 limits override 未单独官方差分且 max 仍 0；domain/strict/compress_ok 仍仅投影，不实现路由/严格解析/压缩语义；无 include/变量/热重载；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.452.0 状态更新：JetStream `strict`/`sync`/max/`domain`/`limits` 运行时配置（S87）

- **已实现**：`ServerConfig` 新增 `jetstream_strict`、`jetstream_sync_interval`、`jetstream_sync_always`、`jetstream_domain`、`jetstream_max_memory`/`jetstream_max_storage: Option<i64>`、`jetstream_default_max_consumers`；`apply_jetstream_config` 解析 map 的 strict、sync/sync_interval（always/Go duration/整数秒）、max_memory_store/max_mem_store/max_mem、max_file_store/max_file、domain、limits.default_max_consumers（0→1000）；`parse_storage_size` 解析 int64/K/M/G/T 字符串。`/varz.jetstream.config` 按上游 omitempty 与两个 max 均显式正值时的 `compress_ok` 条件投影，非负 max 覆盖默认、负值回退；`/jsz.config` 同步这些字段但 max_memory/max_storage 仍为 0。
- **验证**：新增 lib 单测 `jetstream_runtime_fields_and_limits_parse`；新增 websocket 官方差分 `jetstream_runtime_config_fields_match_reference_nats_server`（候选 `load_config_file`、官方配置文件；3 变体 all_overrides/sync_always/zero_overrides，每个 2 个 normalized events 含 async-nats 连接，共 6 events，store_dir 归一化）；lib 73→74、WebSocket 52→53、总 489、ref 329/961（official async-nats 326 + raw3）、87 场景/435 图。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.452.0`（4,252,672 字节）。
- **托管CI**：`main` run 52346746823、标签 `v0.452.0` run 52346757995 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：S87 时只支持 `limits.default_max_consumers`（其余 JSLimitOpts 后续由 S88 补齐）；key/加密/TPM/unique_tag/extension_hint 等 map 字段未实现；`domain`、`strict`、`compress_ok` 仅配置/监控投影，不实现 domain 路由、严格 JSON 解析或压缩语义；无 include/变量/热重载；`/jsz` max 仍 0（后续由 S91 补齐）；默认临时 store_dir 与非 Windows 内存探测未差分；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.451.0 状态更新：JetStream 配置启用与 `store_dir` 解析（S86）

- **已实现**：`src/config.rs` 新增 `apply_jetstream_config`；`jetstream` 接受 bool、`enabled`/`enable`/`disabled`/`disable` 字符串（大小写不敏感）与 map（默认启用、`enabled`/`enable` 严格布尔覆盖）；map 的 `store`/`store_dir`/`storedir` 与顶层 `store_dir`/`storedir` 设置 `ServerConfig.store_dir`；已有非空 store_dir 时返回 `Duplicate 'store_dir' configuration`，空字符串归一化为未设置。map 其他字段显式报不支持。
- **验证**：新增 lib 单测 `jetstream_enablement_and_store_dir_forms_parse`；新增 websocket 官方差分 `jetstream_config_file_enablement_and_store_dir_match_reference_nats_server`（候选以 `load_config_file` 加载配置，官方进程以配置文件加载等价映射；3 变体：map store_dir、顶层 store_dir+字符串 enabled、map enabled=false；每个变体 2 个 normalized events，含官方 async-nats 客户端连接；store_dir 归一化，共 6 events 全一致）。S85/S86 官方进程测试在 TCP readiness 探测后等待 `/varz.connections=0`。
- **计数**：库单元 73；WebSocket 集成 52；总 Rust **487 passed / 0 failed**；参考差分 **328 passed / 0 failed，955 normalized events**（official async-nats 325 + raw/进程 3）；86 场景 / 430 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s86-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.451.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.451.0`（4,247,040 字节）。
- **托管CI**：`main` run 52340159593、标签 `v0.451.0` run 52340171718 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅实现启用语义与 store_dir；S86 时 map 的 strict/sync/max_memory_store/max_file_store/domain/limits 未实现（后续由 S87 补齐），加密/TPM/unique_tag 等仍未实现；无 include/变量/热重载；默认临时 store_dir 未做官方差分；`/jsz` max 仍为 0（后续由 S91 补齐）；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.450.0 状态更新：启用 JetStream 时的 `/varz.jetstream` 投影（S85）

- **已实现**：`src/server.rs` 新增 `total_physical_memory_bytes`（Windows `GlobalMemoryStatusEx` 总物理内存，非 Windows 返回 0）、`default_jetstream_max_memory`（总物理内存 `/4*3`，未知回退 256MiB）与 `jetstream_varz_json`。`varz_json` 仅在 `config.jetstream=true` 时输出 `/varz.jetstream` 的 `config`/`stats`/`limits`，关闭时仍为 `{}`。默认 `max_storage=1TiB`、`store_dir` 为显式配置或 `<temp>/nats` 追加 `jetstream`、`strict=true`、`sync_interval=120_000_000_000`；stats 复用 `js_storage_record_size`/`js_reserved_bytes` 与 `js_api_total/errors`，accounts=1、ha_assets=0、api.level=5，limits 输出 `default_max_consumers=1000`。
- **验证**：新增 `tests/websocket.rs` `varz_jetstream_projection_matches_reference_nats_server`（候选进程内 `jetstream=true`+显式 store_dir，官方以配置文件加载等价 `jetstream { store_dir }`，双方独立 store；比较前将 `config.store_dir` 归一化为 `<store_dir>` 并记录 `store_dir_ok`；**2 个 normalized events**：`jetstream_varz_initial` 与官方 async-nats 客户端连接后的 `jetstream_varz_with_client`，完整 `config/stats/limits` 一致，同机 `max_memory` 数值相等）。候选同时直接断言 max_memory 正字节数、max_storage=1TiB、sync_interval、strict、stats 零值与 limits。
- **计数**：库单元 72；WebSocket 集成 51；总 Rust **485 passed / 0 failed**；参考差分 **327 passed / 0 failed，949 normalized events**（official async-nats 324 + raw/进程 3）；85 场景 / 425 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s85-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.450.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.450.0`（4,243,968 字节）。
- **托管CI**：`main` run 52331386132（attempt 2 重跑成功；首轮为既有 S65 时序抖动）、标签 `v0.450.0` run 52331396223 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅启用、单机、无 stream/API 活动的默认投影；`max_memory_store`/`max_file_store` 覆盖、GOMEMLIMIT、热重载、集群 meta 与真实 filestore 统计未实现；候选当前不解析 `jetstream { ... }` 文件映射/顶层 store_dir（后续由 S86 补齐）；默认 store_dir 与非 Windows 内存探测未差分；`/jsz` max 仍为 0（后续由 S91 补齐）；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.449.0 状态更新：`feature_flags` 启动日志 `printFeatureFlags`（S84）

- **已实现**：`src/main.rs` 新增 `feature_flag_log_lines`：对非空 `ServerConfig.feature_flags` 按字典序排序，受支持四项按默认值分类为 enabled/opt-out/opt-in/disabled，未知键进入 Unsupported 并排序；无受支持项时 Configured=`none`。`main()` 在 `Server::start` 后、`Server is ready` 前以 `[INF]` 前缀输出 `Feature flags:`、`Configured:    ...`、可选 `Unsupported:   ...`；库 `Server::start` 不写启动日志。
- **验证**：新增 `tests/websocket.rs` `feature_flags_startup_log_matches_reference_nats_server`（配置 js_ack_fc_v2=true、js_api_reply_v2=true、js_raft_delete_range=false、js_snapshot_sources=true、unknown_flag=true；分别启动官方 nats-server v2.15.4 与 nats-rs 候选二进制，捕获 stderr；**1 个 normalized event** 从 `Feature flags:`/`Configured:`/`Unsupported:` 起的三行正文完全一致，并直接断言候选期望行）。lib 保持 72、WebSocket 49→50、总 **484**、ref **326/947**、84 场景/420 图。
- **计数**：库单元 72；WebSocket 集成 50；总 Rust **484 passed / 0 failed**；参考差分 **326 passed / 0 failed，947 normalized events**（raw3 + official async-nats 323）；84 场景 / 420 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s84-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.449.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.449.0`（4,235,776 字节）。
- **托管CI**：`main` run 52323380047、标签 `v0.449.0` run 52323392219 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 CLI 启动期日志，库 Server::start 不自动输出、无热重载日志；`[INF]` 与官方 pid/日期前缀不逐字比较；只差分一组非空配置；feature flag 实际业务语义仍未实现；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.448.1 测试稳定性补丁（S83）

- **变更**：仅修改 `tests/websocket.rs` 的 `allow_responses_scenario` max_two 块：请求前预先订阅固定 `_INBOX.s60.max_two`，用 `publish_with_reply` 发请求，第一/第二响应在同一既有订阅上接收（5s 等待），移除首次响应完成后才订阅 reply inbox 的竞态。S76 `no_fast` 的瞬时 pending 阈值归一化为 null 已包含在 v0.448.0 中。
- **背景**：v0.448.0 标签 run 52309498988 因 allow_responses 第二次响应未在 15s 内观察失败，main run 52309485711 成功；本补丁重新运行本地与托管验证。
- **计数**：Rust 总 **483 passed / 0 failed**；参考差分 **325 passed / 0 failed，946 normalized events**；83 场景 / 415 图；lib 72、WebSocket 49。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s83-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.448.1/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.448.1`（4,226,048 字节）。
- **托管CI**：`main` run 52315032530、标签 `v0.448.1` run 52315041924 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：继承 v0.448.0/S83 边界；`test` 时序修复不改变生产能力；`/varz.cpu` 仍固定 0；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.448.0 状态更新：`feature_flags` 配置覆盖与 `/varz` 合并（S83）

- **已实现**：`ServerConfig.feature_flags: HashMap<String,bool>`；`apply_config_text` 解析 `feature_flags` 映射，要求每个值为 bool（`go_config_type` 给出 Go 风格类型名），标志名小写化，未知标志保存但不拒绝；`varz_json` 以默认四项 `js_ack_fc_v2=false`/`js_api_reply_v2=false`/`js_raft_delete_range=true`/`js_snapshot_sources=false` 为基线，只应用 `config.feature_flags` 中受支持键的覆盖，未知键不输出。
- **验证**：新增 `tests/websocket.rs` `varz_feature_flags_config_override_matches_reference_nats_server`（配置 `js_ack_fc_v2:true`、`js_api_reply_v2:true`、`js_raft_delete_range:false`、`js_snapshot_sources:true`、`unknown_flag:true`；**2 个 normalized events**：feature_flags_initial 与 official async-nats 客户端连接后 feature_flags_with_client，受支持标志合并一致、未知键不出现、connections=1）；lib 保持 72、WebSocket 48→49、总 **483**、ref **325/946**、83 场景/415 图。
- **计数**：库单元 72；WebSocket 集成 49；总 Rust **483 passed / 0 failed**；参考差分 **325 passed / 0 failed，946 normalized events**（raw2 + official async-nats 323）；83 场景 / 415 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s83-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.448.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.448.0`（4,226,048 字节）。
- **仍未达到 1.0**：只实现配置解析与 `/varz` 合并；四个 feature flag 的实际业务语义、上游启动 `printFeatureFlags` 日志/unsupported 输出（后续由 S84 补齐）、非法类型错误文本逐字官方差分未实现；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.447.0 状态更新：`/varz.config_digest` 配置规范 JSON 哈希（S82）

- **已实现**：`ServerConfig.config_digest: String`；`load_config_file` 成功应用配置后再解析得到 `conf::Value`，`append_go_canonical_json` 按 Go `encoding/json` 规则生成规范 JSON：保留解析后原始键大小写（后续选项处理才小写化）、BTreeMap 排序、HTML 转义 `<`/`>`/`&` 为 `\u003c`/`\u003e`/`\u0026`、U+2028/U+2029 与控制字符转义、整数/浮点/数组/Bool 格式、末尾换行；`config_digest_for_value` 计算 SHA-256 并生成 `sha256:<hex>`。`varz_json` 输出真实 digest；程序化 `apply_config_text` 不设置（延续上游 `ProcessConfigString` 不改写 digest 的行为）。
- **验证**：新增 `tests/websocket.rs` `varz_config_digest_matches_reference_nats_server`（注释、原始大写 `Host`、`server_name="s82-<&>"`、`write_deadline="10s"`；端口通过候选程序化覆盖与官方 `-p/-m` CLI 覆盖，不进入配置映射；**2 个 normalized events**：initial 与 official async-nats 客户端连接后 connections=1、digest 保持且一致）。新增 lib 单测 `config_digest_matches_go_canonical_json`：小写配置 digest 精确等于官方已知 `sha256:33fcc532262294d21dfddc7996328f1bd3bfb440f9bf0137bfaa6e466d58240c`，并断言 `<&>` HTML 转义、键排序与 `write_deadline: 1.5` 规范 JSON。lib 71→72、WebSocket 47→48、总 **482**、ref **324/944**、82 场景/410 图。
- **计数**：库单元 72；WebSocket 集成 48；总 Rust **482 passed / 0 failed**；参考差分 **324 passed / 0 failed，944 normalized events**（raw2 + official async-nats 322）；82 场景 / 410 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s82-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.447.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.447.0`（4,222,464 字节）。
- **托管CI**：`main` run 52301905657、标签 `v0.447.0` run 52301916287 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅 nats-rs 已支持配置子集；variables/include/环境变量/完整 HOCON、极端浮点、重复键边界未逐一官方差分；程序化 `apply_config_text` 不设置 digest；`/varz.cpu` 仍固定 0（官方为真实 PDH 进程 CPU 百分比）；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.446.1 测试稳定性补丁（S81）

- **变更**：仅修改 `tests/websocket.rs` 的 S81 `s81_varz_static_view`：不再比较官方运行时 `/varz.cpu` 精确值（托管 Windows runner 上为 584.8336265299248，候选固定 0），改为 `cpu_is_number` 只比较 JSON number 类型。生产 `/varz` 投影、事件内容与能力边界不变。
- **背景**：v0.446.0 main 托管 run 52288872477 因该断言失败；同提交标签 run 52288881809 成功。本补丁重新运行本地与托管验证。
- **计数**：Rust 总 **480 passed / 0 failed**；参考差分 **323 passed / 0 failed，942 normalized events**；81 场景 / 405 图；lib 71、WebSocket 47。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s81-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.446.1/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.446.1`（4,212,224 字节）。
- **托管CI**：`main` run 52293076194、标签 `v0.446.1` run 52293085735 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：继承 v0.446.0/S81 边界；`cpu` 官方实际运行时值与候选固定 0 不相等，仅类型一致；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.446.0 状态更新：`/varz` 静态构建元数据与默认子系统投影（S81）

- **已实现**：`varz_json` 补齐 `git_commit="0045630"`、`go="go1.27.5"`（固定为目标 nats-server v2.15.4 Windows 参考构建元数据）；默认关闭的 `cluster`/`gateway`/`leaf`/`mqtt`/`jetstream` 输出 `{}`；`feature_flags` 输出默认四项（`js_ack_fc_v2=false`、`js_api_reply_v2=false`、`js_raft_delete_range=true`、`js_snapshot_sources=false`）；`key_algorithms=["ed25519"]`、`system_account="$SYS"`、`disk_io_wait_stats` 四零值；`auth_timeout`/`tls_timeout`/`cpu` 经 `json_number_like_go` 输出 Go 风格整数值。
- **验证**：新增 `tests/websocket.rs` `varz_static_metadata_and_disabled_subsystems_match_reference_nats_server`（最小配置，候选进程内/reference 官方 Windows 进程；**2 个 normalized events**：initial_static_varz 比较 version/proto/git_commit/go/cluster/gateway/leaf/mqtt/jetstream/feature_flags/key_algorithms/system_account/disk_io_wait_stats/auth_timeout/tls_timeout/cpu_is_number/max_payload/max_control_line；官方 async-nats 客户端连接后 connections=1 且静态字段保持，全部一致）。lib 保持 71、WebSocket 46→47、总 **480**、ref **323/942**、81 场景/405 图。
- **计数**：库单元保持 71；WebSocket 集成 46→47；总 Rust **480 passed / 0 failed**；参考差分 **323 passed / 0 failed，942 normalized events**（raw2 + official async-nats 321）；81 场景 / 405 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s81-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.446.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.446.0`（4,212,224 字节）。
- **仍未达到 1.0**：`git_commit`/`go` 是固定目标构建元数据而非 nats-rs 实际 Rust 构建；`feature_flags` 只输出默认四项且不解析用户覆盖（后续由 S83 补齐）、不实现对应语义；`cluster`/`gateway`/`leaf`/`mqtt` 因为子系统未实现而恒为空对象；JetStream 开启时未输出官方 `JetStreamVarz`（后续由 S85 补齐）；operator key algorithms、system account 自定义、真实磁盘 I/O 统计、`config_digest`（后续由 S82 补齐）与其余 auth/tls varz 字段未实现；其余 P0/Connz/TLS/慢消费者缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.445.0 状态更新：慢消费者通知与重试恢复日志（S80）

- **已实现**：`ClientShared.slow_consumer_retrying`（上游 `isSlowConsumer`）原子状态；`handle_write_timeout(policy, wrote_any, write_deadline, chunks, attempted)` 在 retry、已 CONNECT 且有写入进展时置位、计数并按 `already_slow` 打印 `Slow Consumer Detected|State: WriteDeadline of ... exceeded with ... chunks of ... total bytes.`；`mark_slow_consumer` 打印 `Slow Consumer Detected: MaxPending of ... Exceeded`；`write_loop` 记录 `flush_start`，完整批次写入后 `slow_consumer_retrying.swap(false)` 并打印 `Slow Consumer Recovered: Flush took ...s with ... chunks of ... total bytes.`；未 CONNECT 的写超时只标记关闭、不计数、不打印慢消费者通知；通知正文由 `slow_consumer_max_pending_notice`/`slow_consumer_timeout_notice`/`slow_consumer_recovered_notice` 统一生成。
- **验证**：新增 `tests/websocket.rs` `slow_consumer_pending_notice_matches_reference_nats_server`。分别启动官方 nats-server v2.15.4 与 nats-rs 候选进程，配置 `max_payload=max_pending=65536`、用户 slow/pub，官方 async-nats 发布者发送 256×64KiB，socket2 慢客户端接收缓冲 128 并停止读取；**3 个 normalized events** 一致：`slow_consumer_varz`（slow_consumers=1、stats.clients=1/routes/gateways/leafs=0）、`closed_slow_record`（name=s80-slow、reason=Slow Consumer (Pending Bytes)、subscriptions=1）、`slow_consumer_notices`（双方从 `Slow Consumer` 起归一化后均为 `Slow Consumer Detected: MaxPending of 65536 Exceeded`）。既有确定性重试 lib 单测断言 `slow_consumer_retrying` 在 retry 后置位、放行完成后清除，并直接断言 Detected/State/Recovered/MaxPending 四种消息正文。lib 保持 71、WebSocket 45→46、总 **479**、ref **322/940**、80 场景/400 图。
- **计数**：库单元保持 71；WebSocket 集成 45→46；总 Rust **479 passed / 0 failed**；参考差分 **322 passed / 0 failed，940 normalized events**（raw2 + official async-nats 320）；80 场景 / 400 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s80-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.445.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.445.0`（4,209,152 字节）。
- **托管CI**：`main` run 52276405555、标签 `v0.445.0` run 52276385311 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：官方进程逐行日志差分只覆盖 MaxPending Detected；WriteDeadline Detected/State 与 Recovered 仅确定性单测，不比较具体耗时/chunks/attempted 或 pid/时间戳前缀；account slow stats、routes/gateways/leafs、TLS 握手超时短路、route/leaf/gateway 默认 retry、其他 listener 未实现；其余 Connz/TLS 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.444.0 状态更新：Connz 认证元数据与 MQTT 客户端过滤（S79）

- **已实现**：`ConnzEntry` 增加 `mqtt_client: Option<String>`，当前 CLIENT 恒为 `None`；`connz_json` 解析 `mqtt_client` 查询，`connz_matches_filters` 对开放/关闭记录统一检查，非空 ID 匹配 0 条、空值不过滤；`connz_open_entry` 在 `auth=1` 时写入默认全局 `$G` 账户的 `name_tag="$G"`，`auth=0` 与已关闭默认账户记录保持省略；普通用户认证下 `account`/`issuer_key`/`tags`/`jwt`/`mqtt_client` 继续省略；HTTP `/connz` 不读取 `filter_subject`（与官方 `HandleConnz` 一致；程序化 `ConnzOptions` API 未暴露）。
- **验证**：新增 `tests/websocket.rs` `connz_auth_metadata_and_mqtt_filter_match_reference_nats_server`。配置 `s79a`/`s79b` 两个用户，官方 async-nats 客户端以 s79-a/s79-b 连接并订阅；**9 个 normalized events** 与官方 nats-server v2.15.4 Windows 进程一致：open_auth（authorized_user、name_tag=$G、省略 account/issuer_key/tags/jwt/mqtt_client）、open_mqtt_missing（0 条）、open_mqtt_empty（2 条）、open_no_auth（省略认证字段）、open_account_filter（acc=$G 2 条且不输出 account）、open_user_filter（user=s79b 1 条）、open_filter_subject_ignored（仍 2 条）、closed_auth（authorized_user 输出、默认账户不输出 name_tag）、closed_mqtt_missing（0 条）。lib 保持 71、WebSocket 44→45、总 **478**、ref **321/937**、79 场景/395 图。
- **计数**：库单元保持 71；WebSocket 集成 44→45；总 Rust **478 passed / 0 failed**；参考差分 **321 passed / 0 failed，937 normalized events**（raw2 + official async-nats 319）；79 场景 / 395 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s79-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.444.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.444.0`（4,207,616 字节）。
- **托管CI**：`main` run 52270531997、标签 `v0.444.0` run 52270539870 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅默认 `$G` 账户开放连接 `name_tag` 与无 MQTT 客户端的过滤空结果；多账户/JWT 账户 `name_tag/account`、真实 MQTT 连接与字段、Go 程序化 `filter_subject`/`SubjectsCollide`、`jwt`/`issuer_key`/`tags` 非空投影未实现；其余慢消费者 P0（account slow stats、日志恢复（S80 已补齐 isSlowConsumer/写超时通知与 Recovered）、其他 listener）与其余 Connz/TLS 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.443.0 状态更新：默认等待模式的队列组 stall（S78）

- **已实现**：`Sublist::preview_match` 提供不改变 matches/cache_hits/cache/genid 的纯匹配；`State::stall_plan` 对 psubs 收集 gate 目标，对每个 qsub group 只抽取一次 `fastrand` 起点，按实际投递顺序跳过缺失订阅、echo 禁止的发送者自身与权限拒绝候选，选中首个可投递成员时若其 `stall_snapshot()` 存在则加入等待；`QueueChoice{group,start}` 传给 `publish_with_responders`，实际投递按 group 复用同一选择。默认等待扩展到队列组；`no_fast_producer_stall` 的 qsub 丢弃保持不变，内部发布不等待。
- **验证**：新增 `tests/websocket.rs` `queue_group_stall_gate_matches_reference_nats_server`：复用 S75 慢客户端场景，慢客户端发送 `SUB slow workers 1`（单成员队列组）、发布 880×64KiB；3 个 normalized events 与官方 nats-server v2.15.4 Windows 进程一致：初始 stale/stall 计数 0；发布后 `stalled_clients>0`、慢消费者 `stalls>0`、pending 超 75%、`slow_consumers=0`；关闭后关闭记录 `stalls>0`。lib 保持 71、WebSocket 43→44、总 477、ref 320/928、78 场景/390 图。
- **计数**：库单元保持 71；WebSocket 集成 43→44；总 Rust **477 passed / 0 failed**；参考差分 **320 passed / 0 failed，928 normalized events**（raw2 + official async-nats 318）；78 场景 / 390 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s477-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.443.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.443.0`（4,206,592 字节）。
- **托管CI**：`main` run 52261441543、标签 `v0.443.0` run 52261449684 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：队列组官方差分只覆盖单成员；多成员组保存一次起点并复用，但计划与实际发布之间订阅/权限/发送队列变化时会回退随机或选择不同目标；preview 不预知 `tx.send` 失败；内部 `publish_internal_reply`/`deliver_js_message`、system/route/leaf/gateway 仍不执行等待；no_fast 内部丢弃未覆盖；其余慢消费者 P0（account slow stats、日志恢复（S80 已补齐 isSlowConsumer/写超时通知与 Recovered）、其他 listener）及 Connz 剩余字段未完成（默认账户 name_tag 与 mqtt_client 过滤后续由 S79 补齐）；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.442.0 状态更新：Stale Connection 统计（S77）

- **已实现**：`ServerShared` 新增 `stale_connections` 与 `stale_connection_clients` 原子计数；`finalize_closed_client` 在最终 reason 为 `ClosedReason::StaleConnection` 时各加 1；`/varz.stale_connections` 输出真实总数，`/varz.stale_connection_stats` 输出 `{clients: 真实值, routes: 0, gateways: 0, leafs: 0}`。既有 keepalive 在 `ping_out + 1 > max_pings_out` 时发送 Stale Connection 并关闭，关闭记录保留该 reason。
- **验证**：新增 `tests/websocket.rs` `stale_connection_stats_match_reference_nats_server`（ping_interval=100ms、ping_max=2；原始 TCP 客户端读取 INFO、发送 CONNECT 后不回应 PING；2 events：初始 varz stale 全 0；第三次到期关闭后 `/varz` 为 stale_connections=1/stats.clients=1/其他 0，`/connz?state=closed&user=s77&auth=1` 记录 name=s77-stale、reason=Stale Connection，与官方 nats-server v2.15.4 Windows 进程一致）；既有 governance keepalive 8 项回归通过。
- **计数**：库单元保持 71；WebSocket 集成 42→43；总 Rust **476 passed / 0 failed**；参考差分 **319 passed / 0 failed，925 normalized events**（raw2 + official async-nats 317）；77 场景 / 385 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s476-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.442.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.442.0`（4,199,424 字节）。
- **托管CI**：`main` run 52252290107、标签 `v0.442.0` run 52252299127 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅已 CONNECT 的 CLIENT keepalive stale 路径；routes/gateways/leafs 固定 0；认证超时、读写错误、慢消费者不增加 stale；未实现 Go `NumStaleConnections*` API 或 `/events` 统计消息；差分只比较关闭原因与最终计数，不比较随机抖动下精确关闭时刻；其余慢消费者 P0（默认 queue-group 等待、account slow stats、日志恢复、其他 listener）及 Connz 剩余字段未完成（默认账户 name_tag 与 mqtt_client 过滤后续由 S79 补齐）；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.441.0 状态更新：no_fast_producer_stall（S76）

- **已实现**：`ServerConfig.no_fast_producer_stall` 默认 false 并严格解析顶层布尔值；`publish_with_responders` 将配置作为 `drop_if_stalled` 传给 `State::deliver`，目标 `stall_snapshot()` 存在时在权限检查后返回 false，不构造/入队 frame、不增加 out 统计、订阅 delivered、慢消费者 `stalls` 或服务端 `stalled_clients`；队列组丢弃后继续尝试下一候选。默认 false 仍执行 S75 plain psub 预检等待，true 时跳过等待；`publish_internal_reply`/`deliver_js_message` 等内部投递不应用丢弃。
- **验证**：新增 `tests/websocket.rs` `no_fast_producer_stall_matches_reference_nats_server`：复用 S75 慢客户端场景（max_payload=65536、max_pending=67108864、write_deadline=60s、socket2 接收缓冲 128、880×64KiB），额外配置 `no_fast_producer_stall: true`；3 个 normalized events（初始 varz、发布后 varz+open connz、关闭慢消费者后 closed connz）与官方 nats-server v2.15.4 Windows 进程一致：`stalled_clients=0`、慢消费者 `stalls` 零/缺失、`slow_consumers=0`、pending 超 75%，关闭记录无 stalls。新增 lib 单测验证默认/true/false/非布尔报错。
- **计数**：库单元 70→71；WebSocket 集成 41→42；总 Rust **475 passed / 0 failed**；参考差分 **318 passed / 0 failed，923 normalized events**（raw2 + official async-nats 316）；76 场景 / 380 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s475-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.441.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.441.0`（4,198,400 字节）。
- **托管CI**：`main` run 52247744215、标签 `v0.441.0` run 52247754266 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：丢弃路径覆盖 `publish_with_responders` 的 CLIENT 普通/JetStream 原始发布（含 psubs/qsubs），S76 当时默认等待模式仍只预检 plain psubs（队列组等待后续由 S78 补齐）；内部 `publish_internal_reply`/`deliver_js_message` 与 system/route/leaf/gateway 投递不应用丢弃；官方差分只比较零/非零、pending 阈值与关闭记录，不比较具体交付字节/计时；其余慢消费者 P0（account slow stats、其他 listener、日志恢复（S80 已补齐 isSlowConsumer/写超时通知与 Recovered））及 Connz 剩余字段未完成（默认账户 name_tag 与 mqtt_client 过滤后续由 S79 补齐）；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.440.1 状态更新：CI 测试稳定性（无生产代码变化）

- **变更**：仅扩大既有 S65/monitor 差分等待窗口：`wait_closed_connz_total`、`wait_connz_names_and_total` 和 `maxconn_closed_scenario` 的 deadline 10s→30s；CI 失败 annotation 逻辑新增优先提取 `panicked at`/`assertion ... failed`/`test result: FAILED` 上下文，便于定位长日志中的真实失败原因。生产源码、测试事件内容与断言不变。S65 定向测试本地连续 8 次通过。
- **验证**：Rust 全量保持 **473 passed / 0 failed**；参考差分 **317 passed / 0 failed，920 normalized events**；75 场景 / 375 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s473-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.440.1/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.440.1`（4,196,864 字节）。
- **托管CI**：`main` run 52243242624、标签 `v0.440.1` run 52243249938 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：本补丁只解决托管 Windows runner 上 S65 既有测试偶发超时与失败定位问题，不改变 S75 能力边界；**1.0 未达到**，多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.440.0 状态更新：Fast producer stall gate（S75）

- **已实现**：`ClientShared` 新增 `stalls: AtomicU64`、`stalled_clients: Arc<AtomicU64>` 与 `StallGate`（watch channel）；`send` 在成功入队且 pending 严格超过 `max_pending/4*3` 时建立 gate，`write_loop` 在 pending 低于 75% 或退出、慢消费者/写截止关闭路径释放 gate。CLIENT `PUB`/`HPUB` 在状态锁外预检匹配的 plain subscription 目标，`stall_fast_producer` 按 2ms/5ms、单 readLoop buffer 最多 10ms 等待，给慢消费者 `stalls` 与服务端 `stalled_clients` 各加 1；`/connz` 开放/关闭记录在非零时输出 `stalls`，`/varz.stalled_clients` 真实化，关闭快照保存 `stalls`。
- **验证**：新增 `tests/websocket.rs` `fast_producer_stall_gate_matches_reference_nats_server`。配置 max_payload=65536、max_pending=67108864、write_deadline=60s、slow/pub 用户；socket2 慢客户端接收缓冲 128 字节，读完 PONG 后停止读取；官方 async-nats 发送 880×64KiB 后 flush；3 个 normalized events（初始 varz、发布后 varz+open connz、关闭慢客户端后 closed connz）与官方 nats-server v2.15.4 Windows 进程一致：发布后 `slow_consumers=0`、`stalled_clients>0`、慢消费者 `stalls>0` 且 pending 超 75%，发布者无 stalls；关闭记录 `stalls>0`。新增 lib 单测验证 gate 阈值与关闭。
- **计数**：库单元 69→70；WebSocket 集成 40→41；总 Rust **473 passed / 0 failed**；参考差分 **317 passed / 0 failed，920 normalized events**（raw2 + official async-nats 315）；75 场景 / 375 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s473-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.440.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.440.0`（4,193,792 字节）。
- **托管CI**：`main` run 52238180626、标签 `v0.440.0` run 52238187978 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅默认 stall 的 CLIENT plain psub 路径；S75 当时未实现 `no_fast_producer_stall`（后续由 S76 补齐）、队列组随机目标（后续由 S78 补齐）、JetStream 内部/ACK、system/route/leaf/gateway 投递 stall；等待在释放全局状态锁后、实际 publish 前执行，关闭/退订竞态及分批 gate 释放时机可能与 Go 锁内等待不同；官方差分只比较计数零/非零、pending 超 75% 与 slow_consumers=0，不比较具体停滞次数或计时精度；其余慢消费者 P0（account slow stats、其他 listener、日志恢复（S80 已补齐 isSlowConsumer/写超时通知与 Recovered））及 Connz 其余字段未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.439.0 状态更新：Go RDN subject 字符串对齐（S74）

- **已实现**：`tls::go_name_string` 按 Go `pkix.Name` 规则将证书 RDN 归类为 C/ST/L/STREET/POSTALCODE/O/OU/CN/SERIALNUMBER，按 Go 固定顺序和 `+` 多值规则输出，并实现特殊字符、首尾空格与首字符 `#` 的 RFC2253 转义；`go_subject_string` 保留未知字符串属性供 `/connz` 的 `tls_peer_certs[].subject`，`go_rdn_sequence_string` 按 `Subject.ToRDNSequence().String()` 排除未知属性供 `verify_and_map` 用户名候选。标准属性支持 UTF8/Printable/IA5/Numeric/T61（Latin-1）与 BMPString 值；修复 TLS map 对多 RDN 标准字段的顺序/转义以及在 Connz 中未知字符串属性的 Go 表示。
- **验证**：新增 `tests/websocket.rs` `connz_tls_peer_subject_matches_reference_nats_server`，配置 `verify_and_map` 与包含复杂证书 `ToRDNSequence` 用户名的 users；complex 证书以乱序包含全部九类标准 RDN、特殊字符/尾随空格、两个未知 OID，alice 使用 email SAN。官方 async-nats complex/alice 与官方 nats-server v2.15.4 进程 2 个 normalized events 一致：Connz subject 含末尾 `1.2.3.4.6=custom-two,1.2.3.4.5=custom-one`，而 TLS map `authorized_user` 为不含未知属性的标准 RDN 字符串；SPKI/证书摘要一致。新增 lib 单测同时断言 `pkix.Name.String` 与 `ToRDNSequence().String`。
- **计数**：库单元 68→69；WebSocket 集成 39→40；总 Rust **471 passed / 0 failed**；参考差分 **316 passed / 0 failed，917 normalized events**（raw2 + official async-nats 314）；74 场景 / 370 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s471-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.439.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.439.0`（4,183,040 字节）。
- **托管CI**：`main` run 52230027707、标签 `v0.439.0` run 52230034668 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：仅字符串 RDN 值；未知 OID 的非字符串 ASN.1 值、畸形字符串拒绝路径未覆盖；Connz/TLS map 复杂 subject 仅 TCP TLS 差分，WSS 复用但未单独差分；TLS map 仍未实现 LDAP DN Equal/属性重排与 domainComponent 后缀；其余 Connz 字段（name_tag/account/mqtt_client/filter_subject/jwt；默认账户 name_tag 与 mqtt_client 过滤后续由 S79 补齐）、TLS 1.0/1.1、CBC/insecure 套件、OCSP/CRL、曲线偏好、TLS 动态 reload、route/leaf/gateway/MQTT TLS 未完成；其余 P0 未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.438.0 状态更新：Connz TLS 元数据与 peer 证书（S73）

- **已实现**：`ClientShared` 保存 `TlsConnInfo`（协议版本、协商套件、完整 peer 证书链、TLS-first）；`capture_tls_info` 在 TLS accept 后读取 rustls `ConnectionState`，`client_task` 普通 TLS/TLS-first 与 WebSocket TLS 入站路径均快照；`tls_first` 仅对 INFO 延迟到 TLS 握手后的 TCP TLS-first 连接为 true。`connz_add_tls_fields` 对开放记录始终输出 `tls_version`/`tls_cipher_suite`，仅 `auth=1` 且证书链非空时输出 `tls_peer_certs`（`subject`、SPKI SHA-256、证书 DER SHA-256 小写 hex），仅 TLS-first 输出 `tls_first`。关闭快照清除证书链并按上游 `fill(..., false)` 投影，仅保留版本/套件/TLS-first。
- **验证**：新增 `tests/websocket.rs` `connz_tls_fields_match_reference_nats_server`。候选与官方 nats-server v2.15.4 Windows 进程使用相同配置（allow_non_tls、verify optional、handshake_first auto、同一测试 PKI）；官方 async-nats 客户端以普通 TLS alice、TLS-first bob、明文三类连接接入；3 个 normalized events（auth=0、auth=1、关闭后 auth=1）一致：普通 TLS 与 TLS-first 的版本/套件与 peer 证书摘要完全相同，仅 TLS-first 有 `tls_first=true`，明文无 TLS 字段，关闭记录无 `tls_peer_certs`。
- **计数**：库单元保持 68；WebSocket 集成 38→39；总 Rust **469 passed / 0 failed**；参考差分 **315 passed / 0 failed，915 normalized events**（raw2 + official async-nats 313）；73 场景 / 365 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s469-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.438.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.438.0`（4,247,552 字节）。
- **托管CI**：`main` run 52222574616、标签 `v0.438.0` run 52222580288 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：TLS 元数据只覆盖 rustls TLS1.2/1.3 与 9 个受限套件；WebSocket TLS 字段未单独差分且其 `tls_first` 固定 false；S73 当时 `subject` 仅 CN 差分，多 RDN/未知 OID 的 Go `pkix.Name.String()` 顺序与转义后续由 S74 补齐；其余 Connz 字段（name_tag/account/mqtt_client/filter_subject/jwt；默认账户 name_tag 与 mqtt_client 过滤后续由 S79 补齐）、TLS 1.0/1.1、CBC/insecure 套件、TLS 动态 reload、route/leaf/gateway/MQTT TLS 未完成；其余 P0 未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.437.0 状态更新：Connz RTT 与 sort=rtt（S72）

- **已实现**：`ClientShared` 新增 `rtt_nanos`/`rtt_start`；CONNECT 成功时用连接 start 到 CONNECT 的耗时写入初始 RTT，keepalive 发送 PING 前记录起点，PONG 时按经过时间更新；开放与关闭 `/connz` 通过 Go duration 风格 `rtt` 字符串投影，`sort=rtt` 使用真实值降序，关闭记录在 finalize 时快照 RTT；新增 Go duration 格式函数及单测。
- **验证**：新增 `tests/websocket.rs` `connz_rtt_and_scalar_sort_match_reference_nats_server`。配置 `ping_interval=200ms`；两个原生 TCP 客户端以 `s72-fast`/`s72-slow` 连接并分别立即/延迟 120ms 回应服务端 PING；4 个 normalized events 与官方 nats-server v2.15.4 Windows 进程一致（初始连接为空、open `sort=rtt` 为 slow/fast 且 RTT 非零、open `sort=cid` 为 fast/slow、closed `sort=rtt` 保留 RTT）；lib 单测覆盖 ns/µs/ms/s/m/h 格式。
- **计数**：库单元 67→68；WebSocket 集成 37→38；总 Rust **468 passed / 0 failed**；参考差分 **314 passed / 0 failed，912 normalized events**（raw2 + official async-nats 312）；72 场景 / 360 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s468-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.437.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.437.0`（4,239,872 字节）。
- **托管CI**：`main` run 52217925710、标签 `v0.437.0` run 52217935289 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：RTT 仅覆盖 TCP/WebSocket 客户端，初始值采用连接接受至 CONNECT 的耗时；未实现 getRTT 在零值/lang 非空时补发 PING、1 小时精确重测、name_tag/account/mqtt_client/filter_subject 等其余 Connz 字段（name_tag 默认账户与 mqtt_client 过滤后续由 S79 补齐）；其余 P0 未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.436.0 状态更新：slow_consumer_stats 分类型统计（S71）

- **已实现**：`ServerShared.slow_consumer_clients: Arc<AtomicU64>` 独立 clients 计数；`ClientShared` 在 Pending Bytes、写截止时间关闭和 write_timeout retry 的每条递增路径同时更新 `slow_consumers` 与 clients；`/varz.slow_consumer_stats` 始终输出 `clients`/`routes`/`gateways`/`leafs` 四项，当前仅 CLIENT 连接，routes/gateways/leafs 固定为 0。
- **验证**：新增 `tests/websocket.rs` `slow_consumer_stats_by_type_match_reference_nats_server`。配置 `max_payload=max_pending=65536`；两个 `socket2` 慢读客户端接收缓冲 128 字节、读取 INFO/CONNECT/SUB slow/PING 的 PONG 后停止读取；官方 async-nats 0.53 发布者发送 256×64KiB；官方 nats-server v2.15.4 Windows 进程 6 个 normalized events 一致（初始四项全 0、publisher flush、slow_consumers=2 且 clients=2/其他 0、两个按 name 排序的关闭记录、慢客户端关闭后开放连接仅 publisher、重连成功）。
- **计数**：库单元保持 67；WebSocket 集成 36→37；总 Rust **466 passed / 0 failed**；参考差分 **313 passed / 0 failed，908 normalized events**（raw2 + official async-nats 311）；71 场景 / 355 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s466-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.436.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.436.0`（4,235,264 字节）。
- **托管CI**：`main` run 52213441434、标签 `v0.436.0` run 52213448786 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：只实现 CLIENT 的 clients 计数；routes/gateways/leafs 固定 0，未实现 route/gateway/leaf 连接类型、account slow stats、stall gate（default CLIENT plain psub 后续由 S75 补齐）、其他 listener 慢消费者；`/connz` RTT 由 S72 补齐；其余 P0 未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.435.1 状态更新：CI 测试时序稳定化（无生产代码变化）

- **变更**：仅扩大 `allow_responses_permissions_match_reference_nats_server` 差分等待窗口（request_timeout 700ms→2s、观察 800ms→3s、违规/接收等待 2s/3s→5s）；事件内容、断言与生产代码不变。
- **验证**：该测试本地连续 3 次通过；重新运行全部 Rust 目标与官方 nats-server v2.15.4 Windows 差分，总 Rust **465 passed / 0 failed**、参考差分 **312 passed / 0 failed，902 normalized events**、70 场景 / 350 图。证据 `artifacts/verification/v0.435.1/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.435.1`（4,234,240 字节）。
- **托管CI**：`main` run 52209650615、标签 `v0.435.1` run 52209658016 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **边界**：与 v0.435.0/S70 相同，未改变 1.0 判定；`/varz.slow_consumer_stats` 分类型统计由 S71 补齐；**仍未达到 1.0**，后置门禁不启动。

## v0.435.0 状态更新：write_timeout 策略与批次写超时（S70）

- **已实现**：`WriteTimeoutPolicy::{Default,Close,Retry}` 与 `ServerConfig.write_timeout`（默认 Default；配置严格解析 `default`/`close`/`retry`，非法值报上游相同错误）；CLIENT 通过 `for_client()` 将 default 解析为 close；`/varz.write_timeout` 仅在 close/retry 时输出。`write_loop` 一次最多收集 1024 条 outbound 消息组成批次，对整批应用 `write_deadline`；`ClientShared::handle_write_timeout` 在 retry、已 CONNECT 且批次有写入进展时每次超时递增 `slow_consumers` 并继续，按已写进展扣减 `pending_bytes`；close 或零进展进入 `Slow Consumer (Write Deadline)` 关闭。
- **验证**：新增 `tests/websocket.rs` `write_timeout_retry_matches_reference_nats_server`。配置 `max_payload=65536`、`max_pending=67108864`、`write_deadline="100ms"`、`write_timeout="retry"`；`socket2` 慢读客户端接收缓冲 128 字节、读取 INFO/CONNECT/SUB slow/PING 的 PONG 后停止读取；官方 async-nats 0.53 发布者发送 256×64KiB；官方 nats-server v2.15.4 Windows 进程 6 个 normalized events 一致（初始 varz write_timeout=retry、publisher flush、slow_consumers 正计数、关闭记录 Slow Consumer (Write Deadline)/订阅、慢客户端关闭后开放连接仅 publisher、重连成功）。新增确定性 lib 单测 `server::tests::write_timeout_retry_keeps_client_open_after_batch_progress`：自定义 AsyncWrite 写 1 字节后阻塞，retry 递增计数但不关闭，放行后写完剩余 127 字节并将 pending 清零。配置单测覆盖 default/close/retry 与非法值。
- **计数**：库单元 66→67；WebSocket 集成 35→36；总 Rust **465 passed / 0 failed**；参考差分 **312 passed / 0 failed，902 normalized events**（raw2 + official async-nats 310）；70 场景 / 350 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s465-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.435.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.435.0`（4,234,240 字节）。
- **仍未达到 1.0**：只实现 CLIENT 策略；未实现 route/leaf/gateway 默认 retry、S70 时 `isSlowConsumer` 恢复日志（后续由 S80 补齐）、TLS 握手写超时短路、stall gate（default CLIENT plain psub 后续由 S75 补齐）、account slow stats（`/varz.slow_consumer_stats` 分类型由 S71 补齐）、其他 listener 写超时；真实 socket 差分验证 retry 最终零进展关闭，有进展保持连接由确定性单测覆盖；其余 P0 未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.434.0 状态更新：write_deadline 与 Slow Consumer (Write Deadline)（S69）

- **已实现**：`ServerConfig.write_deadline: Duration`（默认 10s；字符串/整数秒/非负浮点秒解析、负数与错误类型校验、配置 0 回落默认），`Server::start` 将程序化 0 归一化为 10s；`ClientShared.slow_write_deadline`、`mark_slow_write_deadline`（已 CONNECT 且尚未标记慢消费者时计数，预认证不增加 `slow_consumers`）与 `slow_consumer_close_reason`；`write_loop` 对每条 outbound 消息执行 `tokio::time::timeout(write_deadline, write_all)`，超时通过 `Weak<ClientShared>` 标记而不形成引用环，写超时消息不从 `pending_bytes` 扣除；`ClosedReason::SlowConsumerWriteDeadline` 映射到 `Slow Consumer (Write Deadline)`，`/varz.write_deadline` 投影配置纳秒值。
- **验证**：新增 `tests/websocket.rs` `write_deadline_and_slow_consumer_write_deadline_match_reference_nats_server`。配置 `max_payload=65536`、`max_pending=67108864`、`write_deadline="100ms"`；`socket2` 受控慢读客户端接收缓冲 128 字节、读取 INFO/CONNECT/SUB slow/PING 的 PONG 后停止读取；官方 async-nats 0.53 发布者发送 256×64KiB，排队 16MiB，确保由写截止时间触发；官方 nats-server v2.15.4 Windows 进程 6 个 normalized events 一致（初始 varz、publisher flush、slow_consumers=1、关闭记录 reason/subscriptions、慢客户端关闭后开放连接仅 publisher、重连成功）。另验证程序化 `write_deadline=0` 的 `/varz.write_deadline=10000000000`，以及配置默认/整数秒/零值和非法字符串、负数、错误类型。
- **计数**：库单元保持 66；WebSocket 集成 34→35；总 Rust **463 passed / 0 failed**；参考差分 **311 passed / 0 failed，896 normalized events**（raw2 + official async-nats 309）；69 场景 / 345 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s463-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.434.0/`。
- **本机构建**：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.434.0`（4,229,632 字节）。
- **托管CI**：`main` run 52200661650、标签 `v0.434.0` run 52200669915 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- **仍未达到 1.0**：S69 当时只实现默认 CLIENT 关闭策略；`write_timeout` retry/策略与最多 1024 条消息的批次写超时随后由 S70 补齐；TLS 握手写超时短路、stall gate（default CLIENT plain psub 后续由 S75 补齐）、account slow stats（`/varz.slow_consumer_stats` 分类型由 S71 补齐）、route/leaf/gateway/MQTT 写超时仍未实现；`pending_bytes`/写截止时间是候选实现近似时序；其余 P0 未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.433.0 状态更新：max_pending 与 slow consumer 检测（S68）

- **已实现**：`ServerConfig.max_pending`（默认 64MiB，配置 0 回落默认）与 `Server::start` 的 `max_payload > max_pending` 校验；`ClientShared` 增加 `pending_bytes: AtomicU64`、`max_pending`、`session_close: watch::Sender<bool>`、`slow_consumer: AtomicBool` 与共享 `slow_consumers: Arc<AtomicU64>`；`ClientShared::send` 在 outbound 发送路径累计待写字节，超限回退当前块、标记 slow consumer、关闭会话并返回 false；`write_loop` 成功写入后递减；`ClosedReason::SlowConsumerPendingBytes` 映射到 `Slow Consumer (Pending Bytes)`；`/varz.max_pending` 投影配置、`/varz.slow_consumers` 投影计数、开放/关闭 `/connz.pending_bytes` 改为真实计数（关闭记录 finalize 快照）。
- **验证**：新增 `tests/websocket.rs` `max_pending_and_slow_consumer_match_reference_nats_server`。配置 `max_payload=max_pending=65536`；`socket2` 受控慢读客户端接收缓冲 128 字节、读取 INFO/CONNECT/SUB slow/PING 的 PONG 后停止读取；官方 async-nats 0.53 发布者发送 256×64KiB；官方 nats-server v2.15.4 Windows 进程 6 个 normalized events 一致（初始 varz、publisher flush、slow_consumers=1、关闭记录 reason/subscriptions、慢客户端关闭后开放连接仅 publisher、重连成功）。另断言 `max_payload > max_pending` 时 `Server::start` 返回 `InvalidInput` 与上游文案。
- **计数**：库单元保持 66；WebSocket 集成 33→34；总 Rust **462 passed / 0 failed**；参考差分 **310 passed / 0 failed，890 normalized events**（raw2 + official async-nats 308）；68 场景 / 340 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s462-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.433.0/`。
- **托管CI**：`main` run 52197833288、标签 `v0.433.0` run 52197842067 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.433.0` 通过（4,226,560 字节）。
- **仍未达到 1.0**：S68 当时只实现 `Slow Consumer (Pending Bytes)` 路径；write_deadline/SlowConsumerWriteDeadline 随后由 S69 补齐；stall gate（default CLIENT plain psub 后续由 S75 补齐）、account slow stats（`/varz.slow_consumer_stats` 分类型由 S71 补齐）、route/leaf/gateway/MQTT 慢消费者仍未实现；`pending_bytes` 是候选 outbound channel 的近似时序；其余 P0 未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.432.0 状态更新：TLS cipher_suites 配置与协商（S67）

- **已实现**：`TlsCipherSuite` 9 个 rustls AEAD 名称枚举（3 个 TLS1.3、6 个 TLS1.2）；`TlsConfig.cipher_suites` 与 `allow_insecure_cipher_suites`；`parse_tls_block` 解析精确名称、空列表/未知/非字符串/CBC/insecure 校验；`build_tls` 将 provider 的 TLS1.3 与支持的 TLS1.2 AEAD 按 Go AES-GCM 偏好排序，配置时只过滤 TLS1.2、保持全部 TLS1.3 默认套件，并设置 `ignore_client_order=true`；`websocket.tls` 复用同一 builder。
- **验证**：新增 `tests/websocket.rs` `tls_cipher_suites_match_reference_nats_server`，4 个配置共 15 个 normalized events：ECDSA AES128/AES256/CHACHA 单套件 TLS1.2 成功与不匹配失败、TLS1.3 成功、仅 TLS1.3 名称时 TLS1.2 失败；官方 async-nats 0.53 连接 + 直接 rustls TLS1.2/TLS1.3 探测与官方 nats-server v2.15.4 Windows 进程一致（包括 TLS1.3 协商 AES128）。新增 lib 单测 `tls_cipher_suites_parse_supported_aead_suites_and_reject_unsupported` 覆盖默认、去重/顺序、空列表、未知、CBC、insecure 未/已 allow、非布尔 allow 与非数组。
- **计数**：库单元 65→66；WebSocket 集成 32→33；总 Rust **461 passed / 0 failed**；参考差分 **309 passed / 0 failed，884 normalized events**（raw2 + official async-nats 307）；67 场景 / 335 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s461-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.432.0/`。
- **托管CI**：`main` run 52194237377、标签 `v0.432.0` run 52194245485 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.432.0` 通过（4,231,680 字节）。
- **仍未达到 1.0**：Go 的 4 个 CBC secure 与 12 个 insecure 名称被拒绝，默认不含 CBC，`allow_insecure_cipher_suites` 仅在未配置 insecure 套件时有效；套件偏好固定为 Go AES-GCM 硬件路径，不动态适配无 AES 硬件/FIPS；RSA 套件未差分、仅 TCP 客户端；无 curve_preferences/OCSP/CRL/动态 reload/其他 listener TLS；其余 P0 未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.431.0 状态更新：/connz 排序、订阅详情与 user/acc 过滤（S66）

- **已实现**：`ConnzSort`/`decode_connz_sort` 支持上游全部 14 个 sort 选项，`cid`/`start` 升序、`uptime`/`reason` 升序（平局 cid 升序）、其余降序且平局 cid 降序；无效选项返回 `invalid sorting option: <value>`，`sort=stop|reason` 在非 `state=closed` 时返回上游 400 文本。`ConnzSubsMode`/`decode_connz_subs` 支持 `subs=detail`（大小写不敏感），`ClientSubscriptionSnapshot` 保存 subject/queue/sid/delivered/max，开放与关闭连接分别输出 `subscriptions_list` 或 `subscriptions_list_detail`（subject、可选 qgroup/max、sid、msgs、cid）。`user` 过滤使用 `raw_auth_user`（认证失败仍用尝试用户名、token `[REDACTED]`），`acc` 过滤对开放连接使用 `$G`、全局账户关闭记录不带 acc；`ConnzEntry`/`connz_sort_entries`/`connz_matches_filters` 统一实现过滤、排序和分页。
- **验证**：`tests/websocket.rs` 新增 `connz_sort_subscriptions_detail_and_filters_match_reference_nats_server`。三用户 carol/bob/alice 按 carol→bob→alice 连接，分别创建 1/2/3 个订阅（alice 含队列订阅、bob 一个订阅带 `unsubscribe_after(2)`），alice→bob 发布 3 条 5 字节消息、bob→carol 2 条 2 字节、carol→alice 1 条 3 字节；通过 denied sentinel 屏障确保 SUB 已注册并等待每条主订阅收齐。官方 async-nats 与官方 nats-server v2.15.4 进程比较 17 个 normalized events：cid/msgs_from/msgs_to/bytes_from/bytes_to/subs/uptime 排序、subs=detail、user/acc 过滤、非法 sort 400、open sort=stop 400、关闭 detail/reason/stop/closed acc，全部一致。
- **计数**：库单元保持 65；WebSocket 集成 31→32；总 Rust **459 passed / 0 failed**；参考差分 **308 passed / 0 failed，869 normalized events**（raw2 + official async-nats 306）；66 场景 / 330 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s459-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.431.0/`。
- **托管CI**：`main` run 52190860674、标签 `v0.431.0` run 52190865314 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.431.0` 通过（4,216,320 字节）。
- **仍未达到 1.0**：`pending_bytes`/rtt 后续由 S68/S72 补齐；S66 当时 `sort=pending`/`rtt` 仅零值/平局语义；`sort=last`/`idle`/`start` 未单独官方差分；详情数组顺序为候选插入顺序而非 Go map；`acc` 仅当前单账户，无 `mqtt_client`/`filter_subject`、多账户/JWT/SYS 过滤；其余 P0 未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.430.0 状态更新：关闭连接环形缓冲与 /connz state 过滤（S65）

- **已实现**：`ServerConfig.max_closed_clients`（默认 10000，配置 0 回落默认）；`State.closed_clients: VecDeque<ClosedClientRecord>` 固定容量环形快照；`ClosedReason`/`ClosedClientRecord`/`finalize_closed_client`/`push_closed_client` 在正常关闭、认证失败、`max_connections` 拒绝、TCP TLS/pin/早期写失败、协议/载荷错误与 keepalive stale 等路径保存 `stop`、`reason`、当前订阅主题列表、统计、`meta` 与尝试凭据。`/connz` 新增 `state=closed|any|all`，保持默认 `ByCid` 排序、`cid > 0` 强制 `limit=1`、先计算过滤后 `total` 再分页；cid 单调递增，`state=any&cid=` 在开放命中时只返回开放记录。开放与关闭记录在 `subs=1` 时只在订阅列表非空时输出 `subscriptions_list`。`raw_auth_user` 使 `auth=1` 对认证失败记录仍投影 CONNECT 尝试用户名（token 为 `[REDACTED]`）。监控 cid 显示统一加 5、`/connz?cid=` 反查内部 cid，对齐上游首个外部客户端 cid=5。
- **验证**：`tests/websocket.rs` 新增 `closed_client_ring_and_connz_state_match_reference_nats_server`：配置一 `max_closed_clients: 2`，官方 async-nats 0.53 客户端建立三连接并关闭，覆盖环形淘汰、`max_closed_clients`、订阅/认证/统计快照、`state=closed`/`any`/`all`、cid 过滤、未知 cid、分页、认证失败尝试用户名与非法 state 400；配置二 `max_connections: 1`、`max_closed_clients: 1` 覆盖拒绝连接的 `Maximum Connections Exceeded` 关闭记录；合计 9 个 normalized events，与官方 nats-server v2.15.4 Windows 进程一致。
- **计数**：库单元保持 65；WebSocket 集成 30→31；总 Rust **458 passed / 0 failed**；参考差分 **307 passed / 0 failed，852 normalized events**（raw2 + official async-nats 305）；65 场景 / 325 图。原生 Windows 使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s458-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.430.0/`。
- **托管CI**：`main` run 52188370577、标签 `v0.430.0` run 52188379911 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.430.0` 通过（4,204,544 字节）。
- **仍未达到 1.0**：`/connz` 关闭记录的 `pending_bytes` 后续由 S68 补齐；rtt 由 S72 补齐；S65 时无 name_tag/account/subs=detail/sort/user/acc/mqtt_client/filter_subject（默认账户 name_tag 与 mqtt_client 过滤后续由 S79 补齐）、无关闭记录持久化与 `$SYS` disconnect 事件；WebSocket upgrade 前失败不生成关闭记录；关闭原因只覆盖已实现路径；其余 P0 未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.429.0 状态更新：WebSocket advertise 配置、启动校验与 /varz 投影（S64）

- **已实现**：`WebsocketConfig.advertise: Option<String>` 与 `parse_websocket_block` 的 `"advertise"` 字符串解析（非字符串拒绝）。`Server::start` 在 WebSocket 监听器绑定后调用 `websocket_connect_urls(websocket, actual_port)`（内部 `websocket_advertise_url`/`join_host_port`）按上游 `getConnectURLs`/`parseHostPort` 语义校验 `advertise`：支持 `host`、`host:port`、`[IPv6]`、`[IPv6]:port`，缺省端口/端口 0/-1 使用实际监听端口，非法地址返回 `InvalidInput` 使启动失败；未配置 advertise 时对显式 host 计算 `host:actual_port`（仅校验，单机不发布）；host 为 `0.0.0.0`/`::` 时当前返回空（上游枚举非本地接口 IP，未实现）。`/varz.websocket.advertise` 输出原始配置值（未配置省略）。
- **单机 INFO 行为**：经官方 nats-server v2.15.4 实测并核对源码，单机无 route 时 `s.info.WSConnectURLs` 为空，WS 客户端 INFO 无 `connect_urls`/`ws_connect_urls`；候选不向 TCP/WS INFO 添加 `connect_urls`，保持同构。`websocket.advertise` 的集群/route/leaf 传播（`ws_connect_urls`）未实现。
- **验证**：`tests/websocket.rs` 新增 `websocket_advertise_and_varz_match_reference_nats_server`：`advertise: "ws.example.test"`、`"ws.example.test:9443"`、未配置三配置，各启动候选与官方 nats-server v2.15.4 Windows 进程；官方 async-nats WS/TCP 客户端连接并读取 `server_info().connect_urls`（均为空），`/varz` 查询 `websocket.advertise` 与顶层 `ws_connect_urls`/`connect_urls`（均 Null），9 个 normalized events 全一致。另断言候选对 `advertise: "ws.example.test:notaport"` 启动返回 `InvalidInput`。WebSocket 配置测试扩展覆盖 advertise 字符串保留与类型错误拒绝。
- **计数**：库单元保持 65；WebSocket 集成 29→30；总 Rust **457 passed / 0 failed**；参考差分 **306 passed / 0 failed，843 normalized events**（raw2 + official async-nats 304）；64 场景 / 320 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s457-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.429.0/`。
- **托管CI**：`main` run 52184638146、标签 `v0.429.0` run 52184644159 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.429.0` 通过（4,184,576 字节）。
- **仍未达到 1.0**：advertise 仅配置/启动校验/`/varz` 投影与单机 INFO 行为；无 route/leaf/cluster 的 `ws_connect_urls` 传播、host `0.0.0.0`/`::` 非本地接口 IP 枚举、异步 INFO 更新、lame-duck 清除、`/routez`/`/leafz` 集群 URL 投影；其余 P0 未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.428.0 状态更新：bcrypt 密码/Token 认证与 connz token 脱敏（S63）

- **已实现**：新增直接依赖 `bcrypt 0.15.1`；`is_bcrypt_hash` 等价上游 `^\$2[abxy]\$\d{2}\$.*`，`password_matches` 对 bcrypt 哈希调用 `bcrypt::verify`（返回错误/不匹配均拒绝），否则用常量时间明文比较。`authenticate` 的 users 密码、token、simple authorization password 路径与 `authorized_user_name` 的 users/simple 路径改用该函数；malformed bcrypt-like 值失败关闭。`authorized_user_name` 对成功的 token 认证返回 `Some("[REDACTED]")`（username 为空时；与上游 `getRawAuthUser` 一致），修复 `/connz?auth=1` 的 token 用户投影；users/simple 仍返回配置用户名，`no_auth_user` 行为保持。
- **验证**：`tests/websocket.rs` 新增 `bcrypt_password_and_token_auth_match_reference_nats_server`：users 密码 `$2b$`、simple authorization 密码 `$2a$`、token `$2y$`（cost 4）三配置，各启动候选与官方 nats-server v2.15.4 Windows 进程；官方 async-nats 执行正确凭证连接、`/connz?auth=1` 查询与错误凭证连接，与官方进程比较 9 个 normalized events 全部一致（正确连接 ok、connz 用户名/`[REDACTED]`、错误凭证 `AuthorizationViolation`）。配置单元测试 `bcrypt_passwords_and_tokens_match_upstream_auth_semantics` 覆盖 users/simple/token、`$2a$`/`$2y$` 前缀变体、malformed hash、connz 身份与明文密码不回归。
- **计数**：库单元 64→65；WebSocket 集成 28→29；总 Rust **456 passed / 0 failed**；参考差分 **305 passed / 0 failed，834 normalized events**（raw2 + official async-nats 303）；63 场景 / 315 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s456-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.428.0/`。
- **托管CI**：`main` run 52179438127、标签 `v0.428.0` run 52179444978 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.428.0` 通过（4,180,480 字节）。
- **仍未达到 1.0**：仅 users/simple password/token 的 bcrypt；未实现 cluster/gateway/route/leaf 密码、JWT/operator/auth callout、明文密码警告日志、bcrypt `$2x$` 独立官方差分（候选支持 2x 前缀，官方差分覆盖 2a/2b/2y）、成本约束/重哈希/密码动态重载；WebSocket authorization 复用同一比较函数但 S63 官方差分只覆盖 TCP；其余 P0 未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.427.0 状态更新：TLS min_version 协议版本下限（S62）

- **已实现**：`TlsConfig.min_version: Option<TlsMinVersion>`；`parse_tls_block` 只接受字符串 `"1.2"`/`"1.3"`，对 `"1.0"`/`"1.1"` 报 unsupported TLS version、未知字符串/非字符串报错（对齐上游 `parseTLSVersion`/`tlsVersionFromString` 与 `'min_version' wrong type`）。`build_tls` 改用 `RustlsServerConfig::builder_with_provider(...).with_protocol_versions(...)`：`min_version=Tls13` 仅 `[TLS13]`；`Tls12` 或未配置为 `[TLS12, TLS13]`（Go/rustls 默认下限 TLS1.2）。
- **验证**：`tests/websocket.rs` 新增 `tls_min_version_matches_reference_nats_server`：`min_version: "1.3"`、`"1.2"`、未配置三种配置，各自启动候选与官方 nats-server v2.15.4 Windows 进程；官方 async-nats 标准客户端在三种配置下均成功（INFO tls_required=true）；直接 rustls `TlsConnector` 做 TLS1.2-only 与 TLS1.3-only 探测，9 个 normalized events 与官方完全一致（min13：TLS1.2 失败/TLS1.3 成功；min12 与 default：TLS1.2、TLS1.3 均成功）。说明：async-nats 0.53 官方连接器无公开 min/max 协议版本选项，其 `tls_client_config()` 路径还会预加载平台根证书并在本机账户因 Windows 用户证书存储拒绝访问（os error 5）失败，故版本探测使用直接 rustls；NATS 连接仍由官方 async-nats 完成。
- **计数**：库单元 63→64；WebSocket 集成 27→28；总 Rust **454 passed / 0 failed**；参考差分 **304 passed / 0 failed，825 normalized events**（raw2 + official async-nats 302）；62 场景 / 310 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s454-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.427.0/`。
- **托管CI**：`main` run 52175884081、标签 `v0.427.0` run 52175891069 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.427.0` 通过（4,164,096 字节）。
- **仍未达到 1.0**：仅 `min_version` 的 `"1.2"`/`"1.3"` 下限；未实现 `cipher_suites`、`curve_preferences`、`allow_insecure_cipher_suites`、TLS1.0/1.1、动态 reload；官方差分仅 TCP 客户端端口，`websocket.tls` 复用 builder 未单独差分；route/leaf/gateway/MQTT TLS、OCSP/CRL、`verify_cert_and_check_known_urls` 未实现；其余 P0 未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.426.0 状态更新：queue-qualified subscribe 权限与投递期队列 deny（S61）

- **已实现**：subscribe allow/deny 支持上游 `"subject queue"` 队列限定条目，解析用 `allowQueue=true` 的 `strings.Fields` 两项校验（subject 与 queue 各自合法，队列名可含整 token 通配符）；publish 仍以 `allowQueue=false` 拒绝队列限定条目。`SubjectPermission` 保留原始条目，`permission_subject_and_queue` 在匹配时拆分；`allows_subscribe_with_queue` 实现 allow/deny 的 psubs/qsubs 覆盖语义（带 queue 时 qsubs 非空即以 `queueMatches` 结果覆盖），`queue_pattern_matches` 用相等或 `subject_matches_filter(queue, pattern)` 实现字面量与通配队列名。SUB 处理传入请求 queue；`State::deliver` 传入 `subscription.queue` 调 `denies_delivery_with_queue`，实现投递期队列 deny（普通 deny 命中即拒绝；否则带 queue 且队列 deny qsubs 命中则拒绝）。配置单元测试覆盖队列通配符、allow/deny 覆盖、无队列订阅不被队列限定 allow 允许、字面量队列 `bad` 不被 `bad.*` 拒绝、publish 队列条目拒绝。
- **验证**：`tests/websocket.rs` 新增 `queue_qualified_permissions_match_reference_nats_server`：4 个用户（无限制 requester、allow `["svc workers.*"]` 的 workers、allow `[">"]`/deny `["svc bad.*"]` 的 qdeny、allow `["svc.>"]`/deny `["svc.secret workers.*"]` 的 delivery），官方 async-nats 以 `queue_subscribe`/`subscribe` 执行真实订阅与发布，并捕获订阅权限错误文本；与官方 nats-server v2.15.4 Windows 进程比较 16 个 normalized events（队列 allow、队列/无队列拒绝、通配队列 deny 与字面队列 allow、投递期队列 deny 三订阅矩阵、payload 校验）全部一致。
- **计数**：库单元 62→63；WebSocket 集成 26→27；总 Rust **452 passed / 0 failed**；参考差分 **303 passed / 0 failed，816 normalized events**（raw2 + official async-nats 301）；61 场景 / 305 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s452-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.426.0/`。
- **测试同步**：初始标签运行 52169751463 暴露 S61 测试中 reference plain 订阅尚未处理即发布的竞态（reference `qdeny_plain_delivery=false`、候选 true；生产代码语义一致）。commit `ddec6fa` 在 S60/S61 测试中加入被拒绝的哨兵订阅屏障（不进入归一化事件），并把标签 `v0.426.0` 更新至 `ddec6fa`；无生产代码变化。
- **托管CI**：最终 `main` run 52172594049、标签 `v0.426.0` run 52172601247 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.426.0` 通过（4,158,976 字节）。
- **仍未达到 1.0**：queue-qualified 仅 subscribe 语义与普通客户端投递路径；未实现上游 `loadMsgDenyFilter`/`mperms` 懒加载缓存优化、权限模板、bcrypt、nkey/JWT/operator/多账户/跨 route/leaf/gateway 权限传播、动态重载与权限监控投影；其余 P0 未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.425.0 状态更新：用户权限 allow_responses 动态回复权限（S60）

- **已实现**：`SubjectPermission.allow_specified` 区分上游 nil Allow（默认允许）与显式空列表（拒绝），修复发布权限的 nil/空语义；`PermissionsConfig.allow_responses` 与 `ResponsePermissionConfig` 支持 `allow_responses`/`publish_allow_responses` 的 bool 或 map（`max`/`max_msgs`/`max_messages`/`max_responses`、`expires`/`expiration`/`ttl`），默认 max=1、expires=2m；启用时未显式配置 publish allow 则转为显式空 allow（拒绝普通发布）。`ClientShared` 使用 `PermissionState { permissions, replies }`；`State::deliver` 对普通客户端投递带 reply 的消息成功后，在启用 allow_responses、reply 非空、非 JetStream API、普通发布权限不允许时记录 reply（时间与计数 0）；PUB/HPUB 经 `allows_publish_or_response` 在普通 allow/deny 失败后计数并执行 max/TTL，超限或过期删除并返回权限错误。`set_permissions` 替换权限并清空动态 reply 映射。
- **验证**：`tests/websocket.rs` 新增 `allow_responses_permissions_match_reference_nats_server`：5 个用户（无限制 requester、默认 allow_responses 的 svc、max=2 的 limited、TTL 300ms 的 expiring、显式 publish.allow 的 combo），官方 async-nats 真实 request/reply 并捕获服务端权限错误事件，与官方 nats-server v2.15.4 Windows 进程比较 11 个 normalized events（默认一次成功/二次拒绝、普通发布拒绝、max=2 前两次成功/第三次拒绝、300ms TTL 过期拒绝、请求失败、显式 allow 发布成功、denied 主题拒绝、combo 请求应答成功）。配置单元测试覆盖 bool/map/别名/默认/负数 max 与 ttl/显式 allow 保留。
- **计数**：库单元 61→62；WebSocket 集成 25→26；总 Rust **450 passed / 0 failed**；参考差分 **302 passed / 0 failed，800 normalized events**（raw2 + official async-nats 300）；60 场景 / 300 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s450-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.425.0/`。
- **托管CI**：`main` run 52167461486、标签 run 52167468321 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.425.0` 通过（4,153,856 字节）。
- **仍未达到 1.0**：allow_responses 仅普通客户端投递路径；JetStream push/ack、leaf/gateway/route/system 与内部客户端投递未覆盖；未实现上游周期 prune（候选懒清理）、queue-qualified 权限、权限模板、bcrypt、nkey/JWT/operator/多账户/跨 route 权限传播、动态重载与日志/监控投影；其余 P0 未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.424.0 状态更新：TLS handshake_first auto/fallback 与首包等待（S59）

- **已实现**：`tls.handshake_first`/`first`/`immediate` 支持 bool、`on`/`off`、`auto`/`auto_fallback`（`DEFAULT_TLS_HANDSHAKE_FIRST_FALLBACK_DELAY = 50ms`）及 Go duration；`parse_duration` 支持小数单位。`BuiltTls.handshake_first_fallback` 驱动 `client_task` 在 fallback 延迟内以 `TcpStream::peek` 等待客户端数据：收到数据走 TLS-first，握手后队列发送 INFO；超时则用 `tls_first_override=false` 重建 INFO（恢复原始 `TLSRequired`）并发送明文 INFO，再继续 `allow_non_tls` 首字节嗅探或 legacy TLS 升级。`allow_non_tls` 下 TLS-first 成功 INFO 同时输出 `tls_required=true` 与 `tls_available=true`（上游只覆盖 TLSRequired，不清除 TLSAvailable）；异步 connect-info INFO 使用非 TLS-first 覆盖的原始标记。`handshake_first` fallback 仅作用于 TCP 客户端监听器，WebSocket/leaf/gateway/MQTT 未实现。
- **验证**：`tests/websocket.rs` 新增 `handshake_first_fallback_matches_reference_nats_server`：配置 `allow_non_tls: true` + `handshake_first: auto`，官方 async-nats 以 `tls_first()` 连接、默认 `tls://`（等待 fallback 后升级）、`nats://` 明文连接与错误根 CA 的 TLS-first 连接，与官方 nats-server v2.15.4 Windows 进程比较 4 个 normalized events（TLS-first 成功且 INFO tls_required=true/tls_available=true、fallback 后 legacy TLS 成功且 false/true、fallback 后明文成功且 false/true、错误 CA 失败）。配置单元测试覆盖 bool/on/off/auto/auto_fallback/显式 duration/符号/非法值。
- **计数**：库单元 60→61；WebSocket 集成 24→25；总 Rust **448 passed / 0 failed**；参考差分 **301 passed / 0 failed，789 normalized events**（raw2 + official async-nats 299）；59 场景 / 295 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s448-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.424.0/`。
- **托管CI**：`main` run 52164977898、标签 run 52164986605 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.424.0` 通过（4,144,128 字节）。
- **仍未达到 1.0**：仅 TCP 客户端 listener 的 handshake-first fallback；PROXY protocol、WebSocket/MQTT/leaf/gateway 的 TLS-first/fallback、TLS 版本/密码套件策略、其他 listener、TLS 高级策略、LDAP DN/证书映射、JWT/operator/creds、auth callout、proxy_required、官方 filestore/集群/多账户及热重载未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.423.0 状态更新：TLS allow_non_tls 明文/TLS 共用 TCP 监听（S58）

- **已实现**：`ServerConfig.allow_non_tls` 与顶层配置解析。TCP INFO 在 `allow_non_tls=true` 且非 `handshake_first` 时省略 `tls_required`、输出 `tls_available=true`；`tls_verify` 仍取全局 TLS。`client_task` 在发送初始明文 INFO 后通过 `TcpStream::peek` 窥探首字节：`0x16` 进入 TLS acceptor，否则按明文 NATS 会话处理；`used_tls` 控制 TLS pin 和 peer cert 处理，明文连接不执行 TLS pin。`handshake_first` 仍强制 TLS（INFO required=true）并覆盖 allow_non_tls。`/varz.tls_required` 在 allow_non_tls 时省略。WebSocket 继续使用独立 `no_tls`/`websocket.tls` 规则。
- **验证**：`tests/websocket.rs` 新增 `allow_non_tls_tcp_listener_matches_reference_nats_server`：同一自签服务器证书与错误 CA，官方 async-nats 运行明文 `nats://`、正确 root CA `tls://`、错误 root CA `tls://`，与官方 nats-server v2.15.4 Windows 进程比较 4 个 normalized events（均成功/失败结果、INFO tls_required/tls_available、/varz 顶层 tls_required/tls_verify 省略）。config 标量测试增加 allow_non_tls 断言。
- **计数**：库单元 60；WebSocket 集成 23→24；总 Rust **446 passed / 0 failed**；参考差分 **300 passed / 0 failed，785 normalized events**（raw2 + official async-nats 298）；58 场景 / 290 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s446-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.423.0/`。
- **托管CI**：`main` run 52162558734、标签 run 52162565244 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.423.0` 通过（4,143,104 字节）。
- **仍未达到 1.0**：仅 TCP 首字节 0x16 分流；PROXY protocol、TLS First fallback 延迟、TLS 版本/密码套件策略、其他 listener（WebSocket/MQTT/leaf/gateway）不适用；TLS 高级策略、LDAP DN/证书映射、JWT/operator/creds、auth callout、proxy_required、官方 filestore/集群/多账户及热重载未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.422.0 状态更新：TLS pinned_certs 证书公钥固定（S57）

- **已实现**：`TlsConfig.pinned_certs` 与 `parse_tls_block` 支持 64 位十六进制 SPKI SHA256 列表（转小写、去重、非法值报错）；`build_tls` 保存 pin 列表。`tls::pinned_certificate_matches` 对第一张客户端证书 DER SubjectPublicKeyInfo 做 SHA256 并匹配；全局 TCP TLS accept 后执行 pin 检查，未命中或缺少证书关闭连接（在连接进入 CONNECT 会话前）。WebSocket `tls.pinned_certs` 仅解析/校验并在 `/varz.websocket.tls_pinned_certs` 投影；经官方 nats-server v2.15.4 进程差分实测，上游对入站 WSS 不执行 `matchesPinnedCert`，候选保持同构（不擅自扩大安全校验）。
- **验证**：`tests/websocket.rs` 新增 `tls_pinned_certificates_match_reference_nats_server`：CA/服务器/alice+bob 客户端证书，计算 SPKI pin；全局 pin=alice、WebSocket pin=bob，官方 async-nats 连接并与官方 nats-server v2.15.4 进程比较 7 个 normalized events（TCP alice 成功、TCP bob pin 失败、TCP 无证书失败、WSS alice/bob 成功、WSS 无证书失败、/varz tls_pinned_certs=[bob_pin] 与顶层 tls_verify=true）。config 解析测试增加 pin 归一与非法 pin 拒绝。
- **计数**：库单元 60；WebSocket 集成 22→23；总 Rust **445 passed / 0 failed**；参考差分 **299 passed / 0 failed，781 normalized events**（raw2 + official async-nats 297）；57 场景 / 285 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s445-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.422.0/`。
- **托管CI**：`main` run 52160348682、标签 run 52160356861 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.422.0` 通过（4,137,984 字节）。
- **仍未达到 1.0**：仅第一张 peer certificate 的 SPKI 固定，未实现中间证书/多证书固定、CRL/OCSP、`verify_cert_and_check_known_urls`、动态 reload、JWT/operator 证书身份、MQTT/leaf pin 路径；WSS 入站 pin 配置按上游实测不执行；其余 TLS/认证、官方 filestore/集群/多账户等 P0 未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.421.0 状态更新：TLS verify optional 与 WebSocket INFO tls_verify（S56）

- **已实现**：`TlsConfig.verify_optional` 与 `parse_tls_block` 支持 `verify: "optional"`（大小写不敏感）；`build_tls` 使用 `WebPkiClientVerifier.allow_unauthenticated()`，无客户端证书放行、提供证书仍按 CA 校验，required 与 optional/verify_and_map 不能组合并在解析/构建两处拒绝。`info_bytes_at` 的 `tls_required`/`tls_available` 仍由当前 TCP/WS TLS 决定，而 `tls_verify` 改为全局 `ServerShared.tls.verify_client`，与上游 `generateClientInfoJSON` 不覆盖 WebSocket `TLSVerify` 的行为一致；`/varz.tls_verify` 只反映全局 required verify。
- **验证**：`tests/websocket.rs` 新增 `tls_optional_verify_and_monitor_match_reference_nats_server`：同一 CA/服务器/有效客户端/rogue 客户端证书，两种配置模式 `global_optional_websocket_required` 与 `global_required_websocket_optional`，官方 async-nats 对 TCP/WSS 发起无证书/有效证书/rogue 证书，再比较 `/varz.tls_required` 与 `tls_verify`，共 14 个 normalized events 与官方 nats-server v2.15.4 一致。config 解析测试增加 optional 字段与冲突拒绝。
- **计数**：库单元 60；WebSocket 集成 21→22；总 Rust **444 passed / 0 failed**；参考差分 **298 passed / 0 failed，774 normalized events**（raw2 + official async-nats 296）；56 场景 / 280 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s444-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.421.0/`。
- **托管CI**：`main` run 52158166444、标签 run 52158173992 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.421.0` 通过（4,120,064 字节）。
- **仍未达到 1.0**：optional 仅校验证书链，不自动映射用户（映射仍由 verify_and_map required 显式开启）；verify_cert_and_check_known_urls、证书 pin/OCSP/allow_non_tls、TLS 版本/密码套件策略、LDAP DN Equal/重排、JWT/operator/creds、TLSMap 其他传输、auth callout、proxy_required、官方 filestore/集群/多账户及热重载未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.420.0 状态更新：TLS verify_and_map 证书用户映射（S55）

- **已实现**：`TlsConfig.map` 与 `parse_tls_block` 支持 `verify_and_map`（true 同时设置 `verify_client`），`build_tls` 强制客户端证书验证并校验 CA。TCP 与 WebSocket TLS accept 后捕获第一张 peer certificate DER 到 `ClientShared`。CONNECT 时若 users 非空且当前传输 TLS map 启用（WS 用 `websocket.tls.map`，TCP 用全局 `tls.map`），且不是有效 NKey 分支，则调用 `authenticate_tls_map`：`x509-parser` 按 email SAN、DNS SAN、URI SAN、subject RFC2253 精确匹配 users（后定义重复用户优先），并继续执行 `allowed_connection_types` 检查；映射失败不回退到 CONNECT user/pass；成功设置权限与 authorized_user。`/varz.websocket` 新增 `tls_map:true` 投影。
- **验证**：`tests/websocket.rs` 新增 `tls_verify_and_map_and_allowed_connection_types_match_reference_nats_server`：生成 CA、服务器证书和 email SAN 为 alice/bob/charlie@example.com 的客户端证书，users 对 alice 允许 STANDARD+WEBSOCKET、bob 仅 WEBSOCKET、charlie 仅 STANDARD；官方 async-nats 对 TCP/WSS 连接并在候选断言后与官方 nats-server v2.15.4 进程比较 9 events（TCP/WSS 三个用户、无客户端证书 TCP/WSS TLS 失败、/varz tls_map 与 tls_verify 投影）。现有 config 解析测试增加 verify_and_map。
- **计数**：库单元 60；WebSocket 集成 20→21；总 Rust **443 passed / 0 failed**；参考差分 **297 passed / 0 failed，760 normalized events**（raw2 + official async-nats 295）；55 场景 / 275 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s443-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.420.0/`。
- **托管CI**：`main` run 52155870829、标签 run 52155876133 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.420.0` 通过（4,120,064 字节）。
- **仍未达到 1.0**：TLS map 仅 email/DNS/URI SAN 与 RFC2253 subject 精确匹配，未实现 LDAP DN Equal/重排、完整 subject 多形式；optional verify、`verify_cert_and_check_known_urls`、TLS pin/OCSP/allow_non_tls、JWT/operator/creds、TLSMap 的 MQTT/leaf/JWT 路径、auth callout、proxy_required、官方 filestore/集群/多账户及热重载未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.419.0 状态更新：WebSocket 专属 TLS 与 INFO TLS/地址投影（S54）

- **已实现**：`WebsocketConfig.tls: Option<TlsConfig>` 由 `websocket { tls { ... } }` 解析（支持 cert_file/key_file/ca_file/verify/timeout/handshake_first 子集）。启动校验只接受 `websocket.tls` 或 `no_tls=true`，全局 `tls` 不再隐式启用 WSS；WS 监听器独立构建 `ServerShared.websocket_tls`，`websocket_client_task` 使用该 acceptor，`upgrade_options.tls` 也由它决定；TCP 继续使用 `ServerShared.tls`。`info_bytes` 对所有 WebSocket INFO（初始与首次 PONG 后的异步 connect_info）选择 WS host/实际端口，`info_bytes_at` 按 WS/TCP 选择 active TLS，并在 WS TLS 存在时输出 `tls_required:true`、`tls_available:true`；TCP INFO 的全局 TLS 行为保持不变。
- **验证**：`tests/websocket.rs` 新增 `websocket_dedicated_tls_and_info_fields_match_reference_nats_server`：两套自签证书 A（全局 TCP）与 B（WebSocket），先断言候选再与官方 nats-server v2.15.4 进程比较 4 个 normalized events（TCP+A 成功且 INFO 报告 TCP host/port、`tls_required=true`、`tls_available=false`；TCP+B 证书不匹配失败；WSS+B 成功且报告 WS host/port、两者均为 true；WSS+A 证书不匹配失败）。既有 WSS 测试改为 `websocket.tls` 并通过 `server_info()` 断言 WS host/port 与 TLS 标志；启动测试新增“全局 TLS 不足以启用 WSS”断言；config 解析测试增加 websocket 内嵌 TLS 块。
- **计数**：库单元 60；WebSocket 集成 19→20；总 Rust **442 passed / 0 failed**；参考差分 **296 passed / 0 failed，751 normalized events**（raw2 + official async-nats 294）；54 场景 / 270 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s442-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.419.0/`。
- **托管CI**：`main` run 52153642173、标签 run 52153648385 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.419.0` 通过（3,901,952 字节）。
- **仍未达到 1.0**：websocket.tls.map/证书 subject/email 映射、固定证书 pin、OCSP/CRL、`insecure`、`allow_non_tls` 未实现；advertise/ws_connect_urls、TLSMap、JWT/operator/creds、auth callout、proxy_required、MQTT/leaf、官方 filestore/集群/多账户及热重载未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.418.0 状态更新：用户/NKey allowed_connection_types（S53）

- **已实现**：`UserConfig`/`NkeyUserConfig` 新增 `allowed_connection_types: Vec<String>`；`parse_users` 接受 `allowed_connection_types`/`connection_types`/`clients`，值可为字符串或字符串数组，统一转大写去重，并按上游 7 类（STANDARD、WEBSOCKET、LEAFNODE、LEAFNODE_WS、MQTT、MQTT_WS、IN_PROCESS）校验，未知值报错。`connection_type_allowed` 空列表允许全部，否则 TCP 仅匹配 STANDARD、WebSocket 仅匹配 WEBSOCKET。`authenticate_connect_for_transport(is_websocket)` 在 NKey 匹配后、NKey `no_auth_user` 返回前、普通用户/全局 `no_auth_user` 凭据匹配后检查各自列表；`authenticate_websocket` 传 true，TCP `authenticate_connect` 包装传 false；WebSocket auth override 克隆配置后仍保留全局 users/nkeys 限制。
- **验证**：`tests/websocket.rs` 新增 `allowed_connection_types_restrict_transport_and_match_reference_nats_server`：先断言候选，再与官方 nats-server v2.15.4 进程比较 14 个 normalized events（both、ws、tcp、mqtt、mixed 五个普通用户 × TCP/WS、NKey WEBSOCKET × TCP/WS、全局 no_auth_user tcp × TCP/WS）。`src/config.rs` 新增 1 个 config 单测（字符串/数组/3 个别名、大小写、NKey、no_auth_user、非法类型）。
- **计数**：库单元 59→60；WebSocket 集成 18→19；总 Rust **441 passed / 0 failed**；参考差分 **295 passed / 0 failed，747 normalized events**（raw2 + official async-nats 293）；53 场景 / 265 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s441-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.418.0/`。
- **托管CI**：`main` run 52151623990、标签 run 52151629880 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.418.0` 通过（3,899,392 字节）。
- **仍未达到 1.0**：仅覆盖单账户普通用户与 NKey 的 TCP/WebSocket；JWT/operator/creds、account resolver、TLS 证书映射/verify_and_map、bcrypt、auth callout、proxy_required、客户端证书 subject/email、MQTT/leaf/in-process 传输未实现（这些类型名称仅解析存储）；官方 filestore、集群/复制、完整协议/配置/热重载/监控仍未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.417.0 状态更新：WebSocket ping_interval 与监控投影（S52）

- **已实现**：`websocket`/`ws` 配置新增 `ping_interval`，支持 duration 字符串（ns/us/ms/s/m/h、`0`）与整数秒；负数/非法值报错。`run_client_session` 在 WebSocket session 且 WS 值非零时用它覆盖全局 `ping_interval`，否则使用全局值；TCP 连接保持全局值，首次心跳仍沿用候选既有的 `min(interval, 2s)+0..20%` 抖动，后续按有效间隔调度。`/varz` 始终输出 `websocket` 对象（未配置为 `{}`），由 `websocket_varz_json` 投影 host、实际监听 port（`-1` 取绑定端口）、no_auth_user、jwt_cookie、handshake_timeout（纳秒）、auth_timeout（秒，Go 风格数字）、no_tls、same_origin、allowed_origins、compression；上游 `WebsocketOptsVarz` 不含 ping_interval，候选同样不输出。`register_client` 将 transport 标记传入 `ClientShared.is_websocket`，`/connz` 对 WebSocket 客户端输出 `type:"websocket"`（TCP 为 `"nats"`）；未添加 `ConnInfo` 中不存在的 `websocket` 布尔字段（该字段只属于上游 `/leafz` 的 `LeafInfo`）。
- **验证**：`tests/websocket.rs` 16→18 个集成：`websocket_ping_interval_overrides_only_websocket_and_varz_projects_options` 覆盖 WS 200ms 覆盖、TCP 全局 60s 不提前心跳、官方 async-nats WebSocket 客户端跨越多次缩短心跳后发布订阅、`/varz.websocket` 全字段与实际端口、`/connz` 的 `type:"websocket"` 及无布尔字段；`websocket_ping_interval_and_varz_monitor_match_reference_nats_server` 与官方 nats-server v2.15.4 进程比较 3 个 normalized events。`src/config.rs` 新增 1 个 config 单测；`tests/monitoring.rs` 原健康测试增加无 WS 配置时 `websocket == {}` 断言。
- **计数**：库单元 58→59；WebSocket 集成 16→18；总 Rust **439 passed / 0 failed**；参考差分 **294 passed / 0 failed，733 normalized events**（raw2 + official async-nats 292）；52 场景 / 260 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s439-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.417.0/`。
- **托管CI**：`main` run 52149369400、标签 run 52149375713 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.417.0` 通过（3,895,296 字节）。
- **仍未达到 1.0**：Go `parseDuration` 小数/负号时间字符串（候选仅整数单位，负值报错）未逐项实现；`advertise`/`ws_connect_urls`、TLSMap/TLS 固定证书/OCSP 监控字段、leaf WebSocket、配置热重载、JWT cookie/operator/creds、WebSocket 压缩的参数协商/浏览器分帧/出站 flush 合并、MQTT/leaf-over-WS、官方 filestore、集群/复制、多账户、完整协议/配置/监控仍未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.416.0 状态更新：WebSocket permessage-deflate 压缩（S51）

- **已实现**：`websocket.compression/compress: true` 启动不再拒绝；`UpgradeOptions` 新增 `compression`/`max_payload`，由 server 传入全局 max_payload。握手仅在服务端开启且客户端 `Sec-WebSocket-Extensions` 含 `permessage-deflate` 时协商，101 固定追加 `Sec-WebSocket-Extensions: permessage-deflate; server_no_context_takeover; client_no_context_takeover`；未配置/未 offer 时不协商。`read_frames` 支持压缩消息首帧 RSV1、续帧/控制帧 RSV1 校验、控制帧交织、压缩分片累积（`compressed_limit = min(max_payload*8, 64MiB)`）、追加 compressLastBlock、flate2 DeflateDecoder 解压并以 max_payload 限制输出；未协商 RSV1 返回协议错误（Close 1002）。`write_data_frame` 对协商后的 >64 字节出站块用 flate2 DeflateEncoder(Compression::fast) 写+flush、剥去 4 字节同步尾、RSV1=1 未掩码二进制输出；≤64 字节不压缩。新增生产依赖 `flate2 1.1.11`。
- **验证**：`tests/websocket.rs` 14→16 个集成：compression=true 可启动；压缩协商固定响应头、压缩 INFO 解压/RSV1、压缩 CONNECT+PING→PONG、压缩分片 PING→PONG、无 offer 不压缩且官方 async-nats 发布订阅成功、compression=false 时 RSV1 Close 1002；与官方 nats-server v2.15.4 进程 compression=true 的 5 个 normalized events 差分（negotiated INFO 扩展头/帧、压缩 CONNECT+PING、压缩分片、no offer、official async-nats no-offer roundtrip）。websocket 新增 1 个压缩单测（扩展检测、往返、超 max_payload）。
- **计数**：库单元 57→58；WebSocket 集成 14→16；总 Rust **436 passed / 0 failed**；参考差分 **293 passed / 0 failed，730 normalized events**（raw2 + official async-nats 291）；51 场景 / 255 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s436-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.416.0/`。
- **托管CI**：`main` run 52147083133、标签 run 52147089295 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.416.0` 通过。
- **仍未达到 1.0**：permessage-deflate 窗口/上下文参数协商、出站按上游 flush 批次合并（候选按 16KiB duplex 块独立压缩，NATS 字节流等价但帧边界/压缩效率可能不同）、浏览器 4096 分帧、压缩监控字段未实现；WSS 压缩/压缩极限错误帧未做官方差分；JWT cookie/operator/creds、WebSocket ping_interval、advertise/connect_urls、监控投影、MQTT/leaf-over-WS、官方 filestore、集群/复制、多账户、完整协议/配置/热重载/监控仍未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.415.0 状态更新：WebSocket 专属认证覆盖、cookie 与 auth_timeout（S50）

- **已实现**：`WebsocketConfig` 新增 `username`/`password`/`token`/`auth_timeout`、`no_auth_user`、`jwt_cookie`/`user_cookie`/`pass_cookie`/`token_cookie`；`parse_websocket_block` 支持 `authorization`/`authentication` 简单认证块与字段解析。`auth_override()` 仅在 WS username/token/no_auth_user 非空时生效；`validate_websocket_auth` 拒绝非空 jwt_cookie、global users/nkeys 与 WS username/token 互斥、校验 WS no_auth_user 在全局 users/nkeys 存在。WS 初始 INFO auth_required = global_required || ws.auth_override（不按 no_auth_user 隐藏），WS connect_info INFO 仅 global_required；WS `auth_timeout` 非零覆盖全局。`parse_cookies` 将 Cookie 头解析为 HashMap（多 Cookie 头/分号/简单引号，同名后值覆盖）；`authenticate_websocket` 仅在 CONNECT 字段缺失/为空时回填 user/pass/token/jwt cookie，克隆有效配置并在 authOverride 时替换全局简单认证（username/password/token/no_auth_user），复用 `authenticate_connect`。TCP 路径保持原全局认证；`/connz?auth=1` 对 WS 用户名/全局用户名/NKey 投影保持原逻辑。
- **验证**：`tests/websocket.rs` 10→14 个集成：新增 WS 认证覆盖（全局 simple auth 下 TCP/WS 双向隔离、WS 缺失/错误/正确 user_pass、token 覆盖正反）、cookie 填充（user/pass cookie、错误 cookie、显式凭据覆盖、无凭据拒绝、token cookie）、WS no_auth_user 仅 WS 生效 + 50ms auth_timeout 覆盖 + 非法组合启动错误、与官方 nats-server v2.15.4 进程 10 个 normalized events 差分（TCP global、TCP WS 凭据拒绝、WS missing/global 凭据拒绝、WS override pubsub、cookie 填充/错误/显式覆盖/无凭据拒绝）。config 新增 1 个解析单测。
- **计数**：库单元 56→57；WebSocket 集成 10→14；总 Rust **433 passed / 0 failed**；参考差分 **292 passed / 0 failed，725 normalized events**（raw2 + official async-nats 290）；50 场景 / 250 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s434-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.415.0/`。
- **托管CI**：`main` run 52143569666、标签 run 52143575774 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.415.0` 通过。
- **仍未达到 1.0**：jwt_cookie/JWT/operator/creds 未实现（jwt_cookie 启动拒绝）；完整 RFC6265 cookie 语义、WS TLSMap/verify_and_map、allowed_connection_types/proxy_required/auth_callout 未支持；permessage-deflate、浏览器分帧/合并、ping_interval、advertise/connect_urls、监控 WebSocket 投影、MQTT/leaf-over-WS、官方 filestore、集群/复制、多账户、完整协议/配置/热重载/监控仍未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.414.0 状态更新：WebSocket Origin 校验与自定义响应头（S49）

- **已实现**：`websocket`/`ws` 配置新增 `same_origin`、`allowed_origins` 家族（字符串/数组）与 `headers` map（同名忽略大小写后值覆盖）；启动前校验 origin 为 http/https 绝对 URL、host 必填、port 有效，headers 为 RFC token 且禁止 Host/Content-Length/Connection/Upgrade/Nats-No-Masking、`Sec-WebSocket-` 前缀与 CR/LF 值。握手在 GET/Host/Upgrade/Connection/16字节 Key/Version 13 校验后检查 Origin：仅 same_origin 或 allowed list 非空时生效；Origin 优先 `Origin` 再 `Sec-Websocket-Origin`，缺失直接允许；same_origin 比较 Origin 与请求 Host 的 scheme/host/port（默认端口 80/443，TLS 决定 443），allowed list 按 scheme/host/port 成员判断。失败 403 Forbidden + `Sec-Websocket-Version: 13`，不带自定义 headers；通过 101 并追加自定义 headers。`send_http_error` 去掉参考中不存在的 `Connection: close`。
- **验证**：`tests/websocket.rs` 6→10 个集成测试：same_origin 正常/错配/无 Origin；allowed_origins 默认与显式端口、错误端口/scheme/host、`Sec-Websocket-Origin` 回退、无 Origin；自定义 headers 101/403 与非法 header/origin 启动失败；与官方 nats-server v2.15.4 Windows 进程 8 个 normalized events 差分（6 个 Origin 变体、legacy Origin、官方 async-nats 无 Origin 发布订阅）。官方 async-nats 0.53.0 ws/wss 既有测试继续通过。新增 websocket 单测 3、config 单测 1。
- **计数**：库单元 52→56；总 Rust **428 passed / 0 failed**；参考差分 **291 passed / 0 failed，715 normalized events**（raw2 + official async-nats 289）；49 场景 / 245 图。fmt/clippy/release build 通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s429-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.414.0/`。
- **托管CI**：`main` run 52139073508、标签 run 52139081954 均 completed successfully（原生 Windows runner，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.414.0` 通过。
- **仍未达到 1.0**：WebSocket 专属认证覆盖（authorization/no_auth_user/cookie/auth_timeout）、permessage-deflate、浏览器分帧/合并、ping_interval、advertise/connect_urls、监控 WebSocket 投影、MQTT/leaf-over-WS 未实现；Origin URL 复杂语义未逐字节对齐 Go；真实官方 filestore、集群/复制、JWT/operator/多账户、完整协议/配置/热重载/监控仍是 P0；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.413.1 状态更新：测试竞态修复（无生产代码变化）

- **问题**：托管 CI v0.413.0 `main` run 52133382427 的既有 `background_push_redelivery_is_persisted_before_shutdown` 失败（本地全量通过）。该测试 push consumer `ack_wait=250ms`，在“首次后台重投→轮询快照→清理客户端→graceful shutdown”窗口内可能发生第二次到期重投，测试却固定断言 delivered_consumer_seq=2 / pending.deliveries=2。
- **修复**：仅测试代码将该测试 `ack_wait` 提高到 2s（仍验证一次 ack_wait 到期重投与持久化），`wait_for_persisted_consumer_delivery` 轮询上限 10s→15s；生产代码/协议/依赖/公开 API 未变化。定向测试连续 8 次通过（每次约 2.06–2.09s）。
- **验证**：v0.413.1 原生 Windows 全量重新通过：库单元 52、授权 6、核心 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 6，总 **420 passed / 0 failed**；参考差分 **290 passed / 0 failed，707 normalized events**；48 场景 / 240 图。fmt/clippy/release 构建通过；全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s421-runtime`，无 WSL/Kiri；证据 `artifacts/verification/v0.413.1/`。
- **托管CI**：v0.413.0 `main` run 52133382427 失败（上述测试竞态），标签 run 52133389203 成功；v0.413.1 `main` run 52134448225、标签 run 52134457085 均 completed successfully；本机 release 构建 `nats-rs 0.413.1` 通过。
- **仍未达到 1.0**：能力边界与 v0.413.0 完全相同（NKey 单账户子集；JWT/operator/多账户/creds、NKey 其余身份、nonce 窗口、官方 filestore、集群/复制、完整协议/配置/监控等仍缺）；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.413.0 状态更新：单服务器/单账户 NKey 用户认证子集（生产新增 + 测试）

- **已实现**：`authorization.users[].nkey` 解析为 `NkeyUserConfig`，校验 U 类型公钥/CRC、拒绝同条目 user/password、应用 default_permissions、重复 NKey 检测、`no_auth_user` 可指向 NKey；`auth_required()`/`requires_nonce()` 覆盖 NKey。每连接用 11 字节随机数生成 15 字符无填充 base64url nonce，仅初始 INFO 携带（connect_info async INFO 不带）；CONNECT 解析/合并 `nkey`/`sig`/`jwt`；`authenticate_connect` 按 JWT→NKey→no_auth_user→users/token/simple 顺序，NKey 用 `nkeys 0.4.5` 校验 Ed25519 签名（base64url-no-pad 优先、标准 base64 回退），NKey==no_auth_user 免签名，无凭据 no_auth_user 为 NKey 时免签名授权，nkey-only 服务器拒绝任意普通 user/pass；`/connz?auth=1` authorized_user 投影 NKey 公钥。
- **验证**：新增 `tests/nkey_auth.rs` 5 个集成测试全部通过：官方 async-nats 0.53.0 `ConnectOptions::with_nkey(seed)` 发布订阅+headers+/connz 公钥+/varz auth_required；经 WebSocket 传输用 with_nkey 发布订阅+/connz 公钥；no_auth_user NKey 免凭据；缺失/错误/未知签名与 nkey-only 普通 user/pass 拒绝；与官方 nats-server v2.15.4 Windows 进程 9 个 normalized events 逐事件一致。`src/nkey.rs` 2 个单测 + config 1 个单测。
- **计数**：库单元 49→52；总 Rust **420 passed / 0 failed**；参考差分 **290 passed / 0 failed，707 normalized events**（raw2 + official async-nats 288）；48 场景 / 240 图。fmt、clippy `-D warnings` 通过；仅原生 Windows / 官方 Windows exe，无 WSL/Kiri；使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s419-runtime`。证据 `artifacts/verification/v0.413.0/`。
- **仍未达到 1.0**：JWT/operator/多账户/账户解析器/creds 文件、NKey seed 配置与服务器/账户/叶子 NKey 身份、签名回调、allowed_connection_types/clients/proxy_required/auth_callout、TLS map/bcrypt/FIPS/后量子算法策略、nonce 计时窗口/跨连接重放策略未实现；`jwt` 非空直接认证失败。真实官方 filestore、集群/复制、完整协议/配置/热重载/监控仍是 P0；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.412.0 状态更新：首个 WebSocket 客户端传输（ws/wss）子集（生产新增 + 测试）

- **已实现**：`websocket`/`ws` 配置子集（host/net、port -1/0/1..65535、no_tls、compression/compress、handshake_timeout）；独立 `websocket_accept_loop/websocket_client_task`；TLS 配置存在时 wss 优先于 no_tls，否则要求 `no_tls=true` 且 compression 必须 false（显式拒绝）。RFC 6455 握手校验/101/accept key/HTTP 400/405 与 `Sec-Websocket-Version: 13`；Nats-No-Masking；默认 masked 帧、RSV/FIN/opcode/控制帧长度校验、文本/二进制分片、Ping/Pong、Close 状态码/UTF-8/1字节处理；未掩码二进制服务端帧 ≤16KiB/次；入/出站 64KiB duplex 泵。抽取 `register_client`/`run_client_session` 让 ws 与 TCP 共用同一 NATS 业务状态机，WS INFO host/port 使用 websocket 监听器配置与实际端口。
- **验证**：`tests/websocket.rs` 6 个集成测试全部通过：官方 async-nats 0.53.0 `ws://` 的 headers pubsub、600000B 大载荷、request/reply、no responders；`wss://` 自签证书连接；原始握手拒绝（400/405、未掩码 Close 1002 `mask bit missing`）；Nats-No-Masking 分片/Ping/Close 回显；与官方 nats-server v2.15.4 进程的 4 个 normalized events（pubsub/header、request-reply、no responders、300000B 大载荷）逐事件一致。`src/websocket.rs` 2 个单测与 config 1 个单测通过。
- **计数**：库单元 46→49；总 Rust **412 passed / 0 failed**；参考差分 **289 passed / 0 failed，698 normalized events**（raw2 + official async-nats 287）；47 场景 / 235 图（S45/S46 已拆为独立的参考/候选时序图）。`cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings` 通过；仅原生 Windows / 官方 Windows exe，无 WSL/Kiri；使用工作区干净 TEMP/TMP 运行。证据 `artifacts/verification/v0.412.0/`。
- **托管CI与构建**：`main` 推送 run 52129797062、`v0.412.0` 标签 run 52129827233 均 completed successfully（Windows runner，无 WSL/Kiri）；本机 `cargo build --release --locked` 通过并产出 `nats-rs 0.412.0`。
- **仍未达到 1.0**：compression/permessage-deflate、Origin/same_origin/allowed_origins、WebSocket headers/cookies/专属认证与 auth_timeout、advertise/connect_urls、WebSocket ping_interval、浏览器分帧与出站合并、/varz /connz 的 WebSocket 投影、MQTT-over-WS、LeafNode-over-WS 未实现；HTTP 错误正文简化；单帧 64MiB 上限为本实现策略。真实官方 filestore、集群/复制、nkey/JWT/operator/多账户、完整协议/配置/热重载/监控仍是 P0；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.411.0 状态更新：优雅shutdown退出前最终同步尝试pending快照（生产增强）

- RunningServer顶层任务join所有子任务后，若file_persist_pending为真调用persist一次；覆盖退避等待中立即shutdown时pending丢失。真实file SHUT写失败、清阻碍后立即shutdown测试通过2条无tmp；禁用flush负控快照NotFound失败。仅graceful shutdown一次同步尝试，失败不保证成功，不含SIGKILL/断电、客户端写失败错误/回滚。库45→46/总403/ref288/694。仅原生Windows/官方exe无WSL/Kiri，**1.0未达到**。

## v0.410.0 状态更新：清理剩余生产诊断的历史版本与错误storage支持描述（仅文本）

- 修users不支持字段/jetstream布尔/TLS不支持key/空subjects/storage校验5条生产错误字符串；其中storage错误不再误称只支持memory，准确为supported values memory/file与实际校验一致。无协议行为/计数变化45/402/ref288/694。仅原生Windows/官方exe无WSL/Kiri，仍非官方filestore，**1.0未达到**。

## v0.409.0 状态更新：清理生产错误文案中的过期v0.3/v0.6版本字样（仅文本）

- 授权不支持key改为准确列出当前supported subset（user/password/token/timeout/users/default permissions）；通用配置key改为not in supported subset；不支持JetStream API subject改为in this implementation。仅诊断文本，无协议行为/测试计数变化45/402/ref288/694。仅原生Windows/官方exe无WSL/Kiri，仍非官方filestore，**1.0未达到**。

## v0.408.0 状态更新：真实维护tick写失败后自动重试端到端测试（仅测试）

- 新增maintenance_retries_failed_file_snapshot_write_until_success：file RETRY发布1条写快照后外部删快照用目录占据目标，发布第2条使请求写失败仍ACK；移除目录后不再API变更，最多5s轮询看到维护tick自动成功提交2条。负控去掉pending条件后失败5.06s，恢复通过。验证v0.406/v0.407 pending+退避真实有效；请求失败仍ACK/无回滚边界保持。库44→45/总402/ref288/694不变。仅原生Windows/官方exe无WSL/Kiri，**1.0未达到**。

## v0.407.0 状态更新：写失败后台重试加入指数退避100ms起上限5s（生产增强）

- State新增file_persist_retry_at/failures；失败backoff100ms×2^(failures-1)上限5s，tick仅到期且pending时自动重试；成功清pending/retry_at复位failures。显式变更路径可立即尝试。扩展rename失败单测断言失败retry Some/failures1，成功清None/0。未做真实tick退避后成功端到端；客户端错误传播/回滚仍缺。库44/总401/ref288/694，仅原生Windows/官方exe无WSL/Kiri，**1.0未达到**。

## v0.406.0 状态更新：写失败设置file_persist_pending由maintenance tick重试（生产增强）

- State新增file_persist_pending；persist改为&mut包装inner，成功清pending、失败保留。tick条件加入pending，使请求路径失败即使无后续revision变化也会重试。扩展rename失败注入断失败后pending true，阻碍移除写旧文件后成功persist返回true且pending false。未做真实tick写失败端到端；客户端错误传播/回滚仍缺，pending期间每tick可重试写盘。库44/总401/ref288/694不变；仅原生Windows/官方exe无WSL/Kiri，**1.0未达到**。

## v0.405.0 状态更新：persist_file_streams返回写入结果并清理rename失败临时文件（生产修复）

- persist返回bool：no-store/Memory no-op true；编码/目录/create/write/sync/rename失败false；rename失败remove temp；Unix parent sync失败false；成功true。失败注入测试目录占最终路径使rename失败，断言false+temp清除。当前调用方仍忽略返回值，**未实现客户端错误传播、回滚或后台重试**，非官方filestore。库单元43→44/总401/ref288/694；仅原生Windows/官方exe无WSL/Kiri，**1.0未达到**。

## v0.404.0 状态更新：pull/push持久化测试也改为轮询快照并延长观察窗口（仅测试稳定化）

- v0.403推送托管通过，标签失败在background_push_redelivery...（annotations确认；artifact代理500无完整panic）。pull/push仍有固定sleep50ms及短timeout，统一新增异步辅助函数每10ms读快照至多10s直到W1/P1 delivered≥2才关停；首交timeout3→8s，重投5→15s，rate等待5→10s。五持久化单测本地通过2.47s；无生产改动/计数43/400/ref288/694不变。仅原生Windows/官方exe无WSL/Kiri；不能预称v0.404托管通过，仍非官方filestore/断电，**1.0未达到**。

## v0.403.0 状态更新：限速预留持久化测试去除固定sleep依赖（仅测试稳定化）

- v0.402推送托管通过、标签托管失败reserved_kind None vs Some1；失败artifact的ci-rust-tests.log确认是收到首条后固定sleep200ms在慢runner未等到下一次tick持久化。改rate400→100bps延长等待窗口，轮询快照最多5s直到reserved_kind1再关停，恢复timeout3→8s；断言tokens/wait/seq2/payload b、真实重启交付与旧快照兼容保留。本地单测连续3次通过约2.47s；无生产改动/计数43/400/ref288/694不变。仅原生Windows/官方exe无WSL/Kiri；不宣称其他时序波动根除，仍非官方filestore，**1.0未达到**。

## v0.402.0 状态更新：旧版version1快照缺失限速字段的向后兼容恢复验证（仅测试）

- 复用真实rate R8快照，移除8个新rate_*字段写回后State::new成功加载，断言rate_tokens/wait/reserved kind/message None、bps0；验证v0.400 serde默认字段兼容v0.399-era快照，未知版本仍由旧测试拒绝。无生产改动，库单元43/总400/ref288/694不变。仅原生Windows/官方exe无WSL/Kiri，仍自定义JSON非官方filestore/断电，**1.0未达到**。

## v0.401.0 状态更新：限速预留持久化测试扩展至真实重启后继续交付（仅测试）

- 同store_dir公开Server::start重启，typed恢复RATE/R8并订阅messages，3s内收到reserved第二payload b带ACK reply；恢复info delivered.consumer_sequence2/num_ack_pending2/num_redelivered0，shutdown。验证v0.400生产持久化的选中消息与期限可驱动恢复交付；未严格断言恢复交付时延、未测update/ACK混合或官方差分。无新生产改动，库单元43/总400/ref288/694不变。仅原生Windows/官方exe无WSL/Kiri，仍自定义JSON非官方filestore/断电，**1.0未达到**。

## v0.400.0 状态更新：自定义快照持久化push限速预留tokens/wait/reserved message（生产修复）

- **生产修复**：PersistedFileConsumer新增rate_tokens/refill/rate_bps/wait_until/reserved kind/seq/deliveries/message可选默认字段；旧v1兼容。dirty revision摘要加入tokens bits/bps/reservation/wait deadline。真实file push R8 rate_limit400bps首交a后第二条b在限速等待中关停，快照实含reserved_kind1/seq2/wait_until/tokens/bps400/reserved_message payload b。首轮仅字段无dirty摘要时实得None，修复后Some。仅证明保存，未证明恢复后交付时序或官方差分；库单元42→43/总400/ref288/694。仍自定义JSON非官方filestore/真实断电，**1.0未达到**。

## v0.399.0 状态更新：push后台到期重投持久化扩展至真实重启恢复（仅测试）

- 同store_dir公开Server::start后async-nats typed恢复EVENTS/P1，断言delivered.consumer_sequence2/num_ack_pending1/num_redelivered1再shutdown；验证v0.398保存的push后台redelivery投影能经恢复API读取。无新生产改动，库单元42/总399/ref288/694不变。仅原生Windows/官方exe无WSL/Kiri；仍自定义JSON非官方filestore/真实断电，**1.0未达到**。

## v0.398.0 状态更新：后台push consumer到期重投的自定义快照持久化测试（仅测试）

- 真实公开Server::start file EVENTS＋async-nats typed durable push P1、deliver.p1、ack_wait250ms；首交不ACK由tick到期重投；关停读快照断言delivered_consumer_seq2/pending1/deliveries2。旧条件实得1期望2，修复后通过，验证v0.396生产修复覆盖push路径。无新生产改动，库单元41→42/总399/ref288/694不变。仅原生Windows/官方exe无WSL/Kiri；仍自定义JSON非官方filestore/真实断电，**1.0未达到**。

## v0.397.0 状态更新：后台到期重投持久化验证扩展至真实重启恢复（仅测试）

- 同一测试读取快照后，再用同store_dir公开Server::start重启，typed恢复JOBS/W1并断言delivered.consumer_sequence2/num_ack_pending1/num_redelivered1后shutdown。验证v0.396后台tick保存的new pending/delivery状态能被实际恢复API读取；无新增生产改动，库单元41/总398/ref288/694。仍自定义JSON非官方filestore/真实断电，**1.0未达到**。

## v0.396.0 状态更新：后台到期重投／限速唤醒改变file交付状态时持久化自定义快照（生产修复）

- **生产修复**：tick开始与后台服务结束后比较file streams投影revision（delivered consumer seq、pending条目数、pending deliveries总数）；changed时持久化。避免背景redelivery改变交付状态后至shutdown/断电仍留旧快照，同时未变化不写盘。
- **先失败后修复证据**：真实文件WorkQueue/pull W1 ack_wait250ms、第二等待请求由tick重投；旧条件快照delivered_consumer_seq=1，修复后2、pending deliveries2。库单元40→41、总398、ref288/694不变。仅原生Windows/官方exe无WSL/Kiri；仍是自定义JSON非官方filestore/无真实断电保证，**1.0未达到**。

## v0.395.0 状态更新：CLI `--store_dir`帮助与持久化矩阵事实同步（仅文本，无运行行为改动）

- CLI帮助明确Memory仅内存、File使用自定义JSON快照非官方filestore；就绪矩阵持久化/Stream行更新为自定义v1原子快照（temp+sync_all+rename+Unix目录fsync）/重启/损坏拒绝启动的**部分子集**。Rust总397、ref288/694不变；原生Windows实读--help与fmt验证。无运行行为改动，**1.0未达到**。

## v0.394.0 状态更新：公开Server::start传播损坏快照错误且合法v1快照可启动（仅新增测试）

- **新增验证**：真实公开`Server::start`入口＋`store_dir/jetstream/nats-rs-state-v1.json`：损坏JSON返回InvalidData且不含成功启动；有效空v1快照正常启动并可shutdown。验证v0.393生产修复沿启动API传播。无新增生产改动，库单元39→40、总 **397**、ref288/694。仅原生Windows/官方Windows exe，无WSL/Kiri，仍非官方filestore，**1.0未达到**。

## v0.393.0 状态更新：损坏或不支持版本的自定义JSON快照拒绝启动（生产安全修复，非上游filestore兼容）

- **生产修复**：`State::new -> io::Result<Self>`与`load_file_streams -> io::Result<()>`；NotFound允许空初始化、有效v1接受；非NotFound读取错误/JSON解码错误/未知版本返回错误，`RunningServer::start`传播失败，不再静默以空状态继续。新增库单测覆盖四类输入。
- **边界**：仍是自定义JSON快照，不是官方filestore兼容；本行为为本实现fail-closed安全改进，未与官方进程做黑盒差分。Rust单元38→39、总 **396**（ref288/694）。仅原生Windows/官方Windows exe，无WSL/Kiri，**1.0未达到**。

## v0.392.0 状态更新：+TERM保留预算被后续新消息恰好耗尽并完成batch2（S325，无生产代码改动）

- **S325参考差分**：默认policy W1两waiter `ack_wait30s,batch2,max_bytes112,expires60s`；首交one/two各54余58 remaining1，+TERM移除pending floor2/2 ackpending0，waiter保留58缺1。jobs.three/four成本58恰好耗尽余额并满足最后1项，带新ACK reply正常完成无额外状态；delivered stream4/consumer4、ackfloor2/2、ackpending2、num_pending0、redelivered0、waiting0；1 event PASS；v0.391实现匹配，无生产src改动。
- **边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **395**（unit38、ref288）、参考差分 **288/694**（raw2 + official async-nats286，S40–S325）。未验证TERM后新消息再次超限/TERM reason/ACK/INPROGRESS/多次WPI/priority/timers/no_wait/pin及P0，**1.0未达到**。

## v0.391.0 状态更新：+TERM保留的waiter预算接收后续新消息并完成batch2（S324，无生产代码改动）

- **S324参考差分**：默认policy W1两waiter `ack_wait30s,batch2,max_bytes200,expires60s`；首交one/two各54余146 remaining1，+TERM移除pending floor2/2 ackpending0，waiter仍余146缺1。jobs.three/four成本58≤146，轮转各交一条新消息带新ACK reply，remaining归零正常完成无额外状态；delivered stream4/consumer4、ackfloor2/2、ackpending2、num_pending0、redelivered0、waiting0；1 event PASS；v0.390实现匹配，无生产src改动。
- **边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **394**（unit38、ref287）、参考差分 **287/693**（raw2 + official async-nats285，S40–S324）。未验证TERM后新消息恰尽/再次超限、TERM reason/其他控制/多次WPI/priority/timers/no_wait/pin及P0，**1.0未达到**。

## v0.390.0 状态更新：+TERM保留未满waiter余额，新消息超余额409/移除（S323，无生产代码改动）

- **S323参考差分**：默认policy W1两waiter `ack_wait30s,batch2,max_bytes108,expires60s`；首交one/two各54余54 remaining1后+TERM移除pending、floor2/2、ackpending0；waiter保留余额54等待。发布jobs.three/four成本超54：各409 Message Size Exceeds MaxBytes/空payload/无ACK/pending messages1/bytes54并移除，新消息未交付。最终delivered stream2/consumer2、floor2/2、ackpending0、num_pending2、redelivered0、waiting0；1 event PASS；v0.389实现匹配，无生产src改动。
- **边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **393**（unit38、ref286）、参考差分 **286/692**（raw2 + official async-nats284，S40–S323）。未验证TERM后新消息可放入余额正常完成/TERM reason/其他控制/多次WPI/priority/timers/no_wait/pin及P0，**1.0未达到**。

## v0.389.0 状态更新：显式+TERM移除pending推进ackfloor，未满足batch2的waiter继续等待（S322，无生产代码改动）

- **S322参考差分**：默认policy W1两waiter `ack_wait30s,batch2,max_bytes108,expires60s`；jobs.one/two首交后向两reply发`+TERM`。两边均移除pending、floor推进2/2、ackpending0，无redelivery/extras；两waiter仅收1/2仍继续等待，delivered stream2/consumer2、num_pending0、redelivered0、waiting2；1 event PASS；v0.388实现匹配，无生产src改动。
- **边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **392**（unit38、ref285）、参考差分 **285/691**（raw2 + official async-nats283，S40–S322）。未验证TERM reason/后续新交付/预算/ACK/INPROGRESS/多次WPI/priority/timers/no_wait/pin及P0，**1.0未达到**。

## v0.388.0 状态更新：无max_bytes的过期pull请求显式报告pending bytes0（S321，无生产代码改动）

- **S321参考差分**：默认policy W1两waiter `ack_wait31s,batch2,expires300ms`无max_bytes；首交one/two不ACK，不发布新消息。到期各408 Request Timeout/空payload/无ACK reply/pending messages1/pending bytes0显式并移除等待请求。delivered stream2/consumer2、floor0/0、ackpending2、pending0、redelivered0、waiting0；1 event PASS；v0.387实现匹配，无生产src改动。
- **校准/边界**：初稿helper默认ack_wait30s触发了其补偿发消息使正常交付；改ack_wait31s抑制helper补发保留长等待，仅测试输入调整。仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **391**（unit38、ref284）、参考差分 **284/690**（raw2 + official async-nats282，S40–S321）。未验证其他无预算/no_wait组合/过期后再pull/priority/timers/pin及P0，**1.0未达到**。

## v0.387.0 状态更新：pull请求300ms过期发408 Request Timeout及pending预算headers（S320，无生产代码改动）

- **S320参考差分**：默认policy W1两waiter `ack_wait30s,batch2,max_bytes108,expires300ms`；首交one/two各54 remaining1不ACK。到期双方各向inbox发408 Request Timeout/空payload/无ACK reply/pending messages1/bytes54并移除等待请求；delivered stream2/consumer2、ackfloor0/0、ackpending2、num_pending0、redelivered0、waiting0，1 event PASS；v0.386实现匹配，无生产src改动。
- **校准/边界**：初稿误设extras Null，实际两边均408/headers一致，仅测试断言修正。仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **390**（unit38、ref283）、参考差分 **283/689**（raw2 + official async-nats281，S40–S320）。未验证过期后再次pull/无预算headers/priority/timers/no_wait/pin及P0，**1.0未达到**。

## v0.386.0 状态更新：+WPI续期后redelivery到期超出max_bytes余预算409/移除（S319，无生产代码改动）

- **S319参考差分**：默认policy W1两waiter `ack_wait500ms,batch2,max_bytes60,expires60s`；首交one/two各54余6 remaining1不ACK。约300ms后两reply发送`+WPI`；后续300ms观察窗覆盖原500ms期限无提前redelivery。刷新期限到期原消息redelivery超余6：双方各409 Message Size Exceeds MaxBytes/pending messages1/bytes6并移除等待请求，原消息仍待ACK；delivered2/2、ackfloor0/0、ackpending2、num_pending0、redelivered0、waiting0；1 event PASS；v0.385实现匹配，无生产src改动。
- **边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **389**（unit38、ref282）、参考差分 **282/688**（raw2 + official async-nats280，S40–S319）。未验证多次WPI续期/混合NAK delay、TERM/ACK/INPROGRESS、priority排序/timers/no_wait/pin及P0，**1.0未达到**。

## v0.385.0 状态更新：+WPI续期ACK超时，redelivery到期恰耗尽max_bytes余预算（S318，无生产代码改动）

- **S318参考差分**：默认policy W1两waiter `ack_wait500ms,batch2,max_bytes108,expires60s`；首交one/two各54余54 remaining1不ACK。约300ms后两reply发送`+WPI`；随后300ms观察窗（覆盖原500ms期限）无redelivery（early_redelivery_observation=false）。刷新超时到期各one/two redelivery带新ACK reply，成本54恰耗尽余额并完成，无额外状态。delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、pending0、waiting0；1 event PASS；v0.384实现匹配，无生产src改动。
- **边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **388**（unit38、ref281）、参考差分 **281/687**（raw2 + official async-nats279，S40–S318）。未验证WPI多次续期/混合NAK delay、TERM/ACK/INPROGRESS、priority排序/timers/no_wait/pin及P0，**1.0未达到**。

## v0.384.0 状态更新：JSON delay0 NAK立即redelivery并恰好耗尽max_bytes余预算（S317，无生产代码改动）

- **S317参考差分**：默认policy W1两waiter `ack_wait30s,batch2,max_bytes108,expires60s`；one/two首交各54余54 remaining1不ACK。`-NAK {"delay":0}`并flush，双方立即redeliver原消息带新ACK reply，不等30s，成本54恰耗余额完成，无额外状态；delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、pending0、waiting0；1 event PASS；v0.383匹配，无生产src改动。
- **测试观察校准/边界**：初稿提前窗口用于zero delay导致标志差异，属测试观察语义；现仅delay>100ms启用提前检查，zero delay正常等待，双方状态一致。仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **387**（unit38、ref280）、参考差分 **280/686**（raw2 + official async-nats278，S40–S317）。未验证负/超大delay/Go duration字符串/priority排序/timers/no_wait/pin及P0，**1.0未达到**。

## v0.383.0 状态更新：延迟-NAK到期redelivery超出max_bytes余预算409/移除（S316，无生产代码改动）

- **S316参考差分**：默认policy W1两waiter `ack_wait30s,batch2,max_bytes60,expires60s`；首交各54余6 remaining1不ACK。`-NAK {"delay":300000000}`并flush，前200ms无提前回投（flagfalse）；到期redelivery原消息超余6：各409 Message Size Exceeds MaxBytes/pending messages1/bytes6并移除等待请求，原消息仍待ACK；delivered2/2、ackfloor0/0、ackpending2、num_pending0、redelivered0、waiting0；1 event PASS；v0.382实现匹配，无生产src改动。
- **边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **386**（unit38、ref279）、参考差分 **279/685**（raw2 + official async-nats277，S40–S316）。未验证Go duration字符串/零负超大delay、priority排序/timers/no_wait/pin及P0，**1.0未达到**。

## v0.382.0 状态更新：延迟-NAK不提前重投，到期redelivery恰耗尽max_bytes余预算（S315，无生产代码改动）

- **S315参考差分**：默认policy W1两waiter `ack_wait30s,batch2,max_bytes108,expires60s`；首交各54余54 remaining1不ACK。发送`-NAK {"delay":300000000} `并flush，前200ms观察窗口双方均未redeliver（`nak_redelivery_before_delay=false`）；到期各原消息带新ACK reply回投，成本54恰耗尽余额并完成。delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、pending0、waiting0；1 event PASS；v0.381实现匹配，无生产src改动。
- **边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **385**（unit38、ref278）、参考差分 **278/684**（raw2 + official async-nats276，S40–S315）。未验证delay到期超余量、Go duration字符串/零/负/超大delay、priority/timers/no_wait/pin及P0，**1.0未达到**。

## v0.381.0 状态更新：显式-NAK redelivery后batch3 waiter仍缺最后1项继续等待（S314，无生产代码改动）

- **S314参考差分**：默认policy W1两waiter `ack_wait30s,batch3,max_bytes1000,expires60s`；首交one/two不ACK，显式`-NAK`两原reply并flush后各原消息redelivery带新ACK reply且仍不ACK。每waiter已收2/3（原交+重投），保留扣减后正余预算与remaining1继续等待；delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、num_pending0、waiting2，1 event PASS；v0.380实现匹配，无生产src改动。
- **边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **384**（unit38、ref277）、参考差分 **277/683**（raw2 + official async-nats275，S40–S314）。未验证NAK delay/ACK/TERM/INPROGRESS、重投后新消息补齐、priority/timers/no_wait/pin及P0，**1.0未达到**。

## v0.380.0 状态更新：显式-NAK redelivery超余预算409/移除（S313，无生产代码改动）

- **S313参考差分**：默认policy W1两waiter `ack_wait30s,batch2,max_bytes60,expires60s`；one/two首交各54余6、remaining1不ACK。显式`-NAK`立即触发原消息redelivery，超余6：各409 Message Size Exceeds MaxBytes/pending messages1/bytes6并移除等待请求，原消息仍待ACK；delivered2/2、ackfloor0/0、ackpending2、num_pending0、redelivered0、waiting0；1 event PASS；v0.379实现匹配，无生产src改动。
- **边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **383**（unit38、ref276）、参考差分 **276/682**（raw2 + official async-nats274，S40–S313）。未验证NAK delay/其他控制消息、priority排序/timers/no_wait/pin及P0，**1.0未达到**。

## v0.379.0 状态更新：显式-NAK redelivery恰好耗尽max_bytes余预算并完成（S312，无生产代码改动）

- **S312参考差分**：默认policy W1两waiter `ack_wait30s,batch2,max_bytes108,expires60s`；one/two首交各54余54 remaining1不ACK。客户端向两ACK reply发显式`-NAK`并flush，不等超时；服务器立即redeliver原消息带新ACK reply，成本54恰耗余额并完成，无额外状态。delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、pending0、waiting0；1 event PASS；v0.378实现匹配，无生产src改动。
- **边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **382**（unit38、ref275）、参考差分 **275/681**（raw2 + official async-nats273，S40–S312）。未验证显式NAK超预算/延迟/其他控制消息、priority排序/timers/no_wait/pin及P0，**1.0未达到**。

## v0.378.0 状态更新：S292 ACK-floor观察轮询稳定化（仅测试，无生产代码改动）

- **托管失败归因**：v0.377.0 run52069792427 annotation显示S292 reference/candidate投递和delivered2/2一致，reference最终floor1/1 ackpending1而candidate2/2/0，仍是ACK处理未完成的观察竞态。helper最终info前有界轮询ack_floor.stream_sequence>=2（最多100×20ms）；S294同类稳定化已在前版验证。无生产src改动，无新增业务测试，计数 **381/274/680**不变。

## v0.377.0 状态更新：ACK超时redelivery恰好耗尽max_bytes余预算并完成（S311，无生产代码改动）

- **S311参考差分**：默认policy W1两waiter `ack_wait500ms,batch2,max_bytes108,expires60s`；one/two首交各54余54、remaining1不ACK。超时redelivery原消息带新ACK reply且成本54恰耗尽余量，正常完成无额外帧；delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、num_pending0、waiting0，1 event PASS；v0.376匹配，无生产src改动。
- **校准/边界**：110、109、108双方接受完成；107（余53）双方409，阈值为108余54恰好。仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **381**（unit38、ref274）、参考差分 **274/680**（raw2 + official async-nats272，S40–S311）。未验证显式NAK/混合redelivery/priority排序/timers/no_wait/pin及P0，**1.0未达到**。

## v0.376.0 状态更新：ACK超时redelivery超出余预算发409并移除waiter（S310，无生产代码改动）

- **S310参考差分**：默认policy W1两waiter `ack_wait500ms,batch2,max_bytes60,expires60s`；one/two首交各54余6、remaining1不ACK。超时redelivery超过余量：各发409 Message Size Exceeds MaxBytes/pending messages1/bytes6并移除waiter，无额外帧；delivered2/2、ackfloor0/0、ackpending2、num_pending0、num_redelivered0、waiting0，1 event PASS；v0.375实现匹配，无生产src改动。
- **边界**：初稿预期num_pending2，实际参考/候选均0（原消息仍ackpending2但无未交付stream消息），只修正测试预期。仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **380**（unit38、ref273）、参考差分 **273/679**（raw2 + official async-nats271，S40–S310）。未验证显式NAK/混合redelivery/priority排序/timers/no_wait/pin及P0，**1.0未达到**。

## v0.375.0 状态更新：max_bytes waiter接收ACK超时redelivery并消耗余预算完成（S309，无生产代码改动）

- **S309参考差分**：默认policy W1两waiter ack_wait500ms，`batch2,max_bytes1000,expires60s`；one/two各交一条后不ACK，余预算正且remaining1。超时后各接收原未ACK消息的新一次redelivery，redelivery计费消耗余预算并满足remaining1，两个waiter完成，无额外终止状态。delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、pending0、waiting0；1 event PASS；v0.374实现匹配，无生产src改动。
- **边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **379**（unit38、ref272）、参考差分 **272/678**（raw2 + official async-nats270，S40–S309）。未验证显式NAK/ACK/TERM交互、redelivery超预算、priority排序/timers/no_wait/pin及P0，**1.0未达到**。

## v0.374.0 状态更新：batch9/max_bytes两waiter两轮后各剩7条继续等待（S308，无生产代码改动）

- **S308参考差分**：默认policy W1两waiter `batch9,max_bytes1000,expires60s`；两轮后各交2/9，保留正余预算与remaining7继续等待；delivered4/4、ackfloor0/0、ackpending4、pending0、waiting2，1 event PASS；v0.373实现匹配，无src改动。
- **边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **378**（unit38、ref271）、参考差分 **271/677**（raw2 + official async-nats269，S40–S308）。后续补齐/ACK重投/priority排序/timers/no_wait/pin及P0仍缺，**1.0未达到**。

## v0.372.0 状态更新：batch8/max_bytes两waiter两轮后各剩6条继续等待（S307，无生产代码改动）

- **S307参考差分**：默认policy W1两waiter `batch8,max_bytes1000,expires60s`；两轮后各交2/8，保留正余预算与remaining6继续等待；delivered4/4、ackfloor0/0、ackpending4、pending0、waiting2，1 event PASS；v0.371实现匹配，无src改动。
- **边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **377**（unit38、ref270）、参考差分 **270/676**（raw2 + official async-nats268，S40–S307）。后续补齐/ACK重投/priority排序/timers/no_wait/pin及P0仍缺，**1.0未达到**。

## v0.371.0 状态更新：batch7/max_bytes两waiter两轮后各剩5条继续等待（S306，无生产代码改动）

- **S306参考差分**：默认policy W1两waiter `batch7,max_bytes1000,expires60s`；两轮后各交2/7，保留正余预算与remaining5继续等待；delivered4/4、ackfloor0/0、ackpending4、pending0、waiting2，1 event PASS；v0.370实现匹配，无src改动。
- **边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **376**（unit38、ref269）、参考差分 **269/675**（raw2 + official async-nats267，S40–S306）。未验证后续补齐/ACK重投、priority排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**1.0未达到**。

## v0.370.0 状态更新：batch6/max_bytes两waiter两轮后各剩4条继续等待（S305，无生产代码改动）

- **S305参考差分**：默认policy W1两waiter `batch6,max_bytes1000,expires60s`；两轮后各交2/6，保留正余预算与remaining4继续等待；delivered4/4、ackfloor0/0、ackpending4、pending0、waiting2，1 event PASS；v0.369实现匹配，无src改动。
- **边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **375**（unit38、ref268）、参考差分 **268/674**（raw2 + official async-nats266，S40–S305）。未验证后续补齐/ACK重投、priority排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**1.0未达到**。

## v0.369.0 状态更新：batch5/max_bytes两waiter两轮后各剩3条继续等待（S304，无生产代码改动）

- **S304参考差分**：默认policy W1两waiter `batch5,max_bytes1000,expires60s`；两轮后first/second各交2/5，保留正余预算与remaining3继续等待，无额外帧；delivered4/4、ackfloor0/0、ackpending4、pending0、waiting2，1 event PASS；v0.368实现匹配，无src改动。
- **边界**：仅原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **374**（unit38、ref267）、参考差分 **267/673**（raw2 + official async-nats265，S40–S304）。未验证后续补齐/ACK重投、priority排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**1.0未达到**。

## v0.368.0 状态更新：batch4/max_bytes两waiter两轮后各剩2条继续等待（S303，无生产代码改动）

- **S303参考差分**：默认policy W1两waiter `batch4,max_bytes1000,expires60s`；两轮one/two/three/four轮转后first/second各交2/4条，保留正余预算与remaining2继续等待；delivered4/4、ackfloor0/0、ackpending4、pending0、waiting2，1 event PASS；v0.367实现匹配，无src改动。
- **边界**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **373**（unit38、ref266）、参考差分 **266/672**（raw2 + official async-nats264，S40–S303）。未验证后续补齐/ACK重投、priority排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**仍未达到1.0**。

## v0.367.0 状态更新：batch3/max_bytes两waiter两轮后仍保留末项与余预算（S302，无生产代码改动）

- **S302参考差分**：默认policy W1两waiter `batch3,max_bytes1000,expires60s`；jobs.one/two与three/four轮转后first/second各交2/3条，分别保留正余预算与remaining1继续等待，无额外帧；delivered4/4、ackfloor0/0、ackpending4、pending0、waiting2。1 event PASS；v0.366实现已匹配，无src改动。
- **边界**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **372**（unit38、ref265）、参考差分 **265/671**（raw2 + official async-nats263，S40–S302）。未验证第三轮补齐/ACK重投、overflow/prioritized排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.366.0 状态更新：max_bytes waiter第二轮余量不足409/计数/移除（S301，无生产代码改动）


- **覆盖目标**：首轮各计费54余58，次轮消息58超余量2，验证超限状态字段、pending计数与waiter移除。
- **S301官方参考差分**：默认policy W1两waiter `batch2,max_bytes110,expires60s`；首轮one/two各得一条余58，次轮three/four超限2；各收409 Message Size Exceeds MaxBytes、空payload、无ACK reply、pending messages1/bytes56并移除；jobs.three/four未交付，delivered2/2、ackfloor0/0、ackpending2、pending2、waiting0，1 event PASS。v0.365实现匹配；helper snapshot规范化随机subject并增加状态/头字段，无生产src改动。
- **边界**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **371**（unit38、ref264）、参考差分 **264/670**（raw2 + official async-nats262，S40–S301）。未验证ACK/重投、多轮超限、overflow/prioritized排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.365.0 状态更新：max_bytes waiter第二轮恰耗尽预算并完成（S300，无生产代码改动）

- **覆盖目标**：首轮余预算58，第二轮消息每条58，最终恰耗尽完成。
- **S300官方async-nats参考差分**：默认policy W1两waiter `batch2,max_bytes112,expires60s`。jobs.one/two各计费54给first/second后各余58；jobs.three/four各计费58轮转first得three/second得four，各自第二轮后归零并完成batch2，无额外状态/消息。delivered4/4、ackfloor0/0、ackpending4、pending0、waiting0；1 event PASS。初稿误估次轮56用budget110，双方一致409超限（delivered2/pending2/waiting0），改112后通过，仅测试校准；v0.364实现匹配，无src改动。
- **边界**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **370**（unit38、ref263）、参考差分 **263/669**（raw2 + official async-nats261，S40–S300）。未验证ACK/重投、次轮余量不足、overflow/prioritized排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.364.0 状态更新：max_bytes waiter跨两轮保留各自余预算至完成（S299，无生产代码改动）

- **覆盖目标**：首轮各得一条后继续等待，余量充足时第二轮继续轮转、各自扣减余预算并完成batch2。
- **S299 官方 async-nats参考差分**：默认policy W1两waiter `batch2,max_bytes1000,expires60s`；jobs.one/two首轮first得one、second得two；jobs.three/four次轮first得three、second得four，各再扣减预算并完成。无额外帧，delivered4/4、ackfloor0/0、ackpending4、pending0、waiting0。1 event PASS。v0.363生产已匹配，本轮只扩展测试helper completion_round模式，无src改动。
- **边界**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **369**（unit38、ref262）、参考差分 **262/668**（raw2 + official async-nats260，S40–S299）。未验证ACK/重投、第二轮余量过小/恰零、overflow/prioritized排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.363.0 状态更新：max_bytes恰耗尽预算边界多waiter覆盖（S298，无生产代码改动）

- **覆盖目标**：验证逐条轮转后预算恰为零而非超限：每条成功后请求完成移除且无额外终止态。
- **S298 官方 async-nats 参考差分**：默认policy W1两waiter `batch2,max_bytes54,expires60s`；jobs.one payload one、jobs.two payload two各计费54。轮转first得jobs.one、second得jobs.two，预算恰零并在该条后完成；无额外状态/消息，delivered2/2、ackfloor0/0、ackpending2、pending0、waiting0。1 normalized event PASS。探测53两边均超限409(delivered0/pending2/waiting0)、56两边均交付但余预算正继续等待(waiting2)、54恰耗尽移除；全部参考/候选一致，v0.362生产已匹配，本轮无src改动。
- **验证与边界**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **368**（unit38、ref261）、参考差分 **261/667**（raw2 + official async-nats259，S40–S298）。未验证ACK/重投对预算影响、overflow/prioritized预算排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.362.0 状态更新：max_bytes多waiter预算耗尽/超限409覆盖（S297，无生产代码改动）

- **覆盖目标**：验证S296逐条轮转下预算计费、剩余预算、后续消息过大409及waiter移除。
- **S297 官方 async-nats 参考差分**：默认policy W1两waiter `batch3,max_bytes130,expires60s`；逐条发布jobs.a..e(1字节payload)。轮转将a/c交first、b/d交second；每条计费50，各余30字节且pending messages1。jobs.e超过两者余量，各自收到409 Message Size Exceeds MaxBytes/空payload/无ACK reply/pending messages1/bytes30并被移除，jobs.e未交付；delivered4/4、ackpending4、num_pending1、waiting0。1 normalized event PASS。初稿误用18字节预期，探测确认参考/候选均30，仅纠正测试断言；v0.361生产已匹配，本轮无src改动。
- **验证与边界**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **367**（unit38、ref260）、参考差分 **260/666**（raw2 + official async-nats258，S40–S297）。未验证预算恰为零而非超限、ACK/重投、overflow/prioritized预算排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.361.0 状态更新：修复max_bytes预算多waiter轮转不公平（S296）

- **问题与修复**：v0.360为抑制内部合成batch1的误终止，将round_robin_step限制为requested_bytes==0，有字节预算的waiter仍由front独占消息。现queued>1全部采用逐条轮转并携带当前remaining_bytes；内部service步骤剩余字节正时不发409 Batch Completed，真实客户端请求行为保留；外层按实际交付字节扣减，预算归零/oversize完成移除，未完成移到队尾继续。
- **S296 先失败后修复**：S295 helper参数化payload/stage；默认policy W1两个`batch2,max_bytes1000,expires5s`等待，发布jobs.one/two均远小预算。参考first得jobs.one、second得jobs.two，各剩1条且预算正，继续等待；delivered2/2、floor0/0、ackpending2、pending0、waiting2。修复前第一独占两条，第二无消息且收到终止状态、waiting0。修复后一致，1 event PASS；S270–S296定向27/27。
- **验证与边界**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **366**（unit38、ref259）、参考差分 **259/665**（raw2 + official async-nats257，S40–S296）。仅两普通durable waiter/batch2/小消息充足预算；精确max_bytes边界/过大后续消息409、overflow/prioritized预算排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0仍缺，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.360.0 状态更新：修复多waiter部分batch轮转不公平（S295）

- **问题与修复**：上游每次交付一条；等待请求仍有剩余且队列>1时pop将其移到队尾轮转。v0.359 service一次按front完整remaining batch交付，可能使首请求独占全部消息。`js_service_pull_waiters`对queued>1且无max_bytes限制采用round_robin_step：合成batch1，成功后扣减remaining，未完成front移到back继续。单waiter部分batch保持原路径；有限max_bytes多waiter轮转未实现仍走旧路径。
- **S295 先失败后修复**：Memory WorkQueue JOBS默认policy durable W1，空队列两个raw JSON batch2/expires5s入队；发布jobs.one/two。参考first得jobs.one、second得jobs.two，各剩1继续等待、无额外交付；delivered2/2、floor0/0、ackpending2、pending0、waiting2。修复前第一独占one/two完成batch2，第二无交付、waiting1。修复后一致，1 event PASS；S270–S295定向26/26。
- **验证与边界**：仅当前实体机原生Windows/官方Windows exe，无WSL/Kiri。Rust总 **365**（unit38、ref258）、参考差分 **258/664**（raw2 + official async-nats256，S40–S295）。仅两个普通durable pull waiter、batch2、无max_bytes；有限max_bytes轮转、overflow/prioritized预算排序、复杂过期/heartbeat、no_wait部分batch、pin/423/timer及P0仍缺，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.359.0 状态更新：修复Overflow阻塞waiter阻止后续合格waiter（S294）；验证改为原生Windows

- **问题与修复**：上游nextWaiting遇阈值未满足时cycle front waiter至队尾并继续；v0.358的service在第一个未交付请求处break，后续合格请求饥饿。`js_pull_overflow_waiter_blocked`复用待投递/活动ackpending阈值判定；`js_service_pull_waiters`对阻塞front且队列>1执行轮转，一轮全阻塞后保持原队序返回，成功交付后重置计数。
- **S294 先失败后修复**：typed Overflow W1 groups[g]，plain取jobs.one并ACK后pending0；入队req1 min_pending5、req2 min_pending4。发布jobs.a..d pending4，参考跳过req1让req2得jobs.a，req1仍等待；ACK a再发布e/f pending5后req1得jobs.b。最终delivered3/3、floor3/3、ackpending0、pending4、waiting0。修复前候选req2在pending4无交付，pending6时req1先拿jobs.a、req2未获交付、floor2/2、ackpending1。修复后参考/候选一致，1 normalized event PASS；S270–S294定向25/25。
- **执行方式约束**：按用户本轮更新，只使用当前实体机原生Windows、官方Windows exe与Rust测试，**不运行WSL/Kiri**。CI改为windows-latest并SHA256校验官方Windows zip及exe。历史WSL/Kiri产物仅为历史记录，本轮未复验。
- **验证与边界**：Rust总 **364**（unit38、ref257）、参考差分 **257/663**（raw2 + official async-nats255，S40–S294）。仅两个waiter/batch1轮转及后续交付；部分batch overflow requeue公平、预算/排序、更多waiter复杂过期/心跳、no_wait组合、pin/423/timer及P0仍缺，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.358.0 状态更新：Overflow MinAckPending阈值等待参考覆盖（S293，无生产代码改动）

- **覆盖目标**：验证S292已编码但未真实差分的`MinAckPending`分支，以及未ACK交付增长后唤醒。
- **S293 官方 async-nats 参考差分**：typed Overflow W1 groups[g]发布jobs.one..four；raw plain batch2交付jobs.one/two且都不ACK，ackpending2。JSON `min_ack_pending:3,group:"g",batch:1`：虽然jobs.three仍待投递，阈值3>2，250ms内不交付。第二条plain pull `"1"`交付jobs.three且不ACK，ackpending3；后台service后等待请求交付jobs.four。最终delivered4/4、ack floor0/0、ackpending4、num_pending0、num_waiting0。v0.357候选匹配，1 normalized event PASS。
- **边界**：无生产src改动。Rust总 **363**（unit38、ref256）、参考差分 **256/662**（raw2 + official async-nats 254，S40–S293）。第二个请求直接交付，未覆盖前端阈值waiter阻塞时cycle/公平、阈值下降、no_wait/expires组合、pin/423/timer/预算及P0，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.357.0 状态更新：修复Overflow MinPending阈值等待（S292）

- **问题与修复**：上游nextWaiting对Overflow请求携带非零MinPending/MinAckPending仅在`MinPending <= o.npc+1`（选中前待投递数）或`MinAckPending <= len(o.pending)`时交付，否则cycle保留。v0.356候选接受请求后立即交付，即使待投递1而min_pending2。`JsPullWaiter`新增min_pending/min_ack_pending/overflow_group；`js_consumer_next`阈值未满足时不交付并按max_waiting/heartbeat入队，后续service用保存阈值对照`js_consumer_num_pending`及活动ack pending重判。抽出共享计数helper避免info/调度漂移。
- **S292 先失败后修复**：typed Overflow W1 groups[g]，jobs.one/two发布；plain取首并ACK，剩jobs.two pending1。JSON `{"batch":1,"group":"g","min_pending":2}`：参考250ms不交付，再发布jobs.three使pending2，唤醒后交付原本jobs.two（不是新jobs.three），ACK后delivered stream/consumer2、ack floor2/2、ackpending0、num_pending1、waiting0。修复前候选提前交付jobs.two，之后无晚到投递、ackpending1/pending0。修复后参考/候选一致，1 normalized event PASS；S280–S292定向13/13。
- **验证与边界**：Rust总 **362**（unit38、ref255）、参考差分 **255/661**（raw2 + official async-nats 253，S40–S292）。仅实现/验证单waiter长轮询MinPending正向阈值；MinAckPending分支仅编码未差分；前端阈值阻塞不会cycle到后续合格waiter、公平轮转/预算、no_wait组合、取消/断连、pin/423/timer及P0仍缺，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.356.0 状态更新：typed prioritized配置与info静态投影验证（S291，无生产代码改动）

- **覆盖目标**：验证prioritized policy不会被错误写入pinned默认timeout2m，并确认S289通用group静态投影对prioritized消费者同样生效。
- **S291 官方 async-nats 参考差分**：typed ORDERS durable P1 `priority_policy=Prioritized`、`priority_groups=["g"]`、typed timeout默认0。参考创建成功consumer_count1，返回config Prioritized/groups[g]/priority_timeout0ns，cached_info().priority_groups一项group g/pin id None/pinned ts None。v0.355候选匹配，1 normalized event PASS。
- **边界**：无生产src改动。Rust总 **361**（unit38、ref254）、参考差分 **254/660**（raw2 + official async-nats 252，S40–S291）。仅配置接受、非默认timeout与未分配group静态投影；真实prioritized轮转/预算、overflow阈值调度、pin/423/timer及P0仍缺，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.355.0 状态更新：typed overflow ConsumerInfo priority_groups静态投影验证（S290，无生产代码改动）

- **覆盖目标**：S289验证PinnedClient，本轮确认未分配group状态的info投影对typed Overflow消费者同样生效，并在S285/S286共用helper中自动校验该字段。
- **S290 官方 async-nats 参考差分**：typed ORDERS/P1 `priority_policy=Overflow`、`priority_groups=["g"]`创建后`cached_info().priority_groups`为`[PriorityGroupState { group:"g", pinned_client_id:None, pinned_ts:None }]`；沿用plain `"1"`取first与缺group请求拒绝，状态messages1/bytes34/first2/last2、delivered1/1/floor1/1/ackpending0/num_pending1/waiting0。1 normalized event PASS。
- **边界**：无生产src改动，仅测试helper输出扩展。Rust总 **360**（unit38、ref253）、参考差分 **253/659**（raw2 + official async-nats 251，S40–S290）。仅静态未分配投影；真实overflow阈值/调度/预算、pin/423/timer及P0仍缺，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.354.0 状态更新：修复ConsumerInfo priority_groups状态投影缺失（S289）

- **问题与修复**：上游ConsumerInfo.priority_groups在配置PriorityGroups非空时加入第一组state`{group, pinned_client_id:o.currentPinId, pinned_ts:o.pinnedTS}`；空id省略、Go零time显式序列化`0001-01-01T00:00:00Z`，typed解码为None。候选`js_consumer_json`未输出该字段，typed创建后cached_info().priority_groups为空`[]`。现配置存在首group时投影`[{group:<first>,pinned_ts:"0001-01-01T00:00:00Z"}]`，无groups仍省略。**候选尚无pin状态跟踪**，只准确输出未分配状态，未实现真实pin/id/timestamp更新。
- **S289 官方 async-nats 参考差分**：复用S288 typed ORDERS durable P1 PinnedClient/groups[g]/默认timeout2m；参考cached_info().priority_groups为`[PriorityGroupState { group:"g", pinned_client_id:None, pinned_ts:None }]`，修复前v0.353为`[]`（timeout2m已正确）。修复后一致，1 normalized event PASS；S280–S289定向10/10。
- **验证与边界**：Rust总 **359**（unit38、ref252）、参考差分 **252/658**（raw2 + official async-nats 250，S40–S289）。仅验证未分配pin静态投影；真实pin分配/423/timer/client id/ts更新、overflow调度及P0仍缺，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.353.0 状态更新：修复pinned_client默认PinnedTTL未写入（S288）

- **问题与修复**：上游`normalizeConsumerConfig`先将负PinnedTTL归一0，随后pinned policy且PinnedTTL==0设`JsDefaultPinnedTTL=2m`（JSON `priority_timeout`纳秒）；v0.352候选原样保留0/缺省/负值，创建响应报告0。`js_parse_consumer_config`在验证后对pinned_client且缺失/0/负timeout写`120_000_000_000`ns；正值保留，其它policy不写默认。**未实现**真实pin分配/423/timer，仅配置规范化。
- **S288 官方 async-nats 参考差分**：Memory ORDERS typed pull durable P1 priority_policy PinnedClient、priority_groups[g]、priority_timeout留0。参考创建成功consumer_count1，返回config policy PinnedClient/groups[g]/priority_timeout120000000000ns；修复前v0.352报告0。修复后参考/候选一致，1 normalized event PASS；S280–S288定向9/9。
- **验证与边界**：单测新增5个timeout规范化向量（pinned缺失/0/-1→120s、pinned正1ns保留、overflow不写默认），库单元总数保持38。Rust总 **358**（unit38、ref251）、参考差分 **251/657**（raw2 + official async-nats 249，S40–S288）。真实差分仅typed pinned默认0/配置投影；负/正边界仅单测；真实pin/423/timer与overflow调度及P0仍缺，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.352.0 状态更新：修复消费者创建缺少priority配置验证（S287）

- **问题与修复**：上游`checkConsumerConfig`要求非none PriorityPolicy不能用于push(10178)、必须至少一个PriorityGroup(10159)、每组非空(10161)且匹配ASCII字母数字/-_/=长度1–16(10162)；none policy禁止groups(10196)与正PinnedTTL/priority_timeout(10197)。候选解析器未验证，官方typed `priority_policy=overflow`且无groups的创建被错误接受并实际建立consumer。`js_parse_consumer_config`末尾现按上游顺序返回精确400/err_code/description错误，新增`js_valid_priority_group_name`；非法创建不进入内存消费者表。**未实现**未知policy枚举反序列化文案及真实pin/overflow调度，只对齐配置验证分支。
- **S287 官方 async-nats 参考差分**：Memory stream ORDERS，官方typed pull Config C1/explicit/instant/filter orders.*/priority_policy Overflow且省略groups。参考`create_consumer` Err，错误 `JetStream error: Setting PriorityPolicy requires at least one PriorityGroup to be set (code 400, error code 10159)`，stream consumer_count0；修复前v0.351接受并创建，consumer_count1。修复后错误字符串与消费者数一致，1 normalized event PASS；S280–S287定向8/8。
- **验证与边界**：现有Go对照单测新增13个consumer priority配置向量，库单元总数保持38。Rust总 **357**（unit38、ref250）、参考差分 **250/656**（raw2 + official async-nats 248，S40–S287）。真实差分仅typed overflow无groups；其余分支仅单测/源码对照；update专属优先级差异未差分；pin/overflow实际调度及P0仍缺，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.351.0 状态更新：typed overflow消费者未配置Group拒绝验证（S286，无生产代码改动）

- **覆盖目标**：S285验证缺Group；本轮验证Group非空但不在typed consumer配置`priority_groups`中的`Invalid Priority Group`分支，确认v0.349成员匹配读取真实typed配置。
- **S286 官方 async-nats 参考差分**：Memory WorkQueue JOBS/W1 typed `priority_policy=Overflow`、`priority_groups=["g"]`，plain `"1"`取first-job后对ACK reply raw`+NXT {"batch":1,"min_pending":1,"group":"bad"}`。参考/候选先ACK/删除seq1，inbox status400/description `Bad Request - Invalid Priority Group`/空payload/无reply；不交jobs.two、无waiter：messages1/bytes34/first2/last2、delivered1/1/floor1/1/ackpending0/num_pending1/num_waiting0。1 normalized event PASS。
- **边界**：无生产src改动，仅复用S285 helper参数化payload。Rust总 **356**（unit38、ref249）、参考差分 **249/655**（raw2 + official async-nats 247，S40–S286）。带合法group的真实overflow预算/调度未实现/验证，pin/423/timer与P0仍缺，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.350.0 状态更新：typed overflow消费者缺Group拒绝验证（S285，无生产代码改动）

- **覆盖目标**：验证v0.349的policy/group校验读取真实官方typed`priority_policy=overflow`/`priority_groups=["g"]`，并覆盖JSON且policy非none时必须命名已配置group的拒绝路径；不改生产源码。
- **S285 官方 async-nats 参考差分**：Memory WorkQueue JOBS/W1 typed PullConfig Overflow+groups[g]，发布first/second。因one-shot typed fetch会发JSON并受Group要求，helper用官方Client向`$JS.API.CONSUMER.MSG.NEXT.JOBS.W1`发送plain `"1"`取得first-job（非JSON→nil PriorityGroup，不受Group限制）。随后对ACK reply raw`+NXT {"batch":1,"min_pending":1}`：先ACK/删除seq1，inbox status400/description `Bad Request - Priority Group missing`/空payload/无reply；不交jobs.two、无waiter：messages1/bytes34/first2/last2、delivered1/1/floor1/1/ackpending0/num_pending1/num_waiting0。1 normalized event PASS。
- **边界**：无生产src改动，仅补真实typed config校验证据。Rust总 **355**（unit38、ref248）、参考差分 **248/654**（raw2 + official async-nats 246，S40–S285）。带合法group的真实overflow预算/调度未实现/验证，pin/423/timer与P0仍缺，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.349.0 状态更新：修复PriorityGroup policy/group请求校验缺失（S284）

- **问题与修复**：v0.348只验证priority范围。上游`processNextMsgRequest`在交付/等待前还要求：非零`MinPending/MinAckPending`需`PriorityPolicy=overflow`，否则`400 Bad Request - Not a Overflow Priority consumer`；非空`Id`需`pinned_client`，否则`400 Bad Request - Not a Pinned Client Priority consumer`；合法priority后，JSON对象且policy非none时`Group`必须非空且在配置`priority_groups`，否则400 `Priority Group missing`/`Invalid Priority Group`。新增`js_pull_request_priority_validation_error`按顺序统一校验并读取consumer配置policy/groups、请求是否JSON对象，共享入口命中即精确400不交付/不等待；`+NXT`先ACK/retention。**仍未实现**currentPinId/423/pinned timer与overflow调度，只对齐请求校验分支。
- **S284 官方 async-nats 参考差分**：Memory WorkQueue JOBS/W1默认policy none发布first-job/second-job，fetch后官方`publish_with_reply(first.reply,inbox,"+NXT {\"batch\":1,\"min_pending\":1}")`。参考/修复后候选ACK/删除seq1后status400、description `Bad Request - Not a Overflow Priority consumer`、空payload、无reply；不交jobs.two、无waiter：messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1、num_waiting0。修复前v0.348实际交付jobs.two=second-job（有ack reply/无status），delivered2/2、ackpending1、num_pending0。1 normalized event PASS；S280–S284定向5/5。
- **验证与边界**：单测新增14个policy/group/id/非JSON分支断言，库单元总数保持38。Rust总 **354**（unit38、ref247）、参考差分 **247/653**（raw2 + official async-nats 245，S40–S284）。真实差分仅默认policy的min_pending:1拒绝；其他policy/group/id分支仅单测，真实pin/overflow调度与P0仍缺，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.348.0 状态更新：修复priority整数越界未拒绝（S283）

- **问题与修复**：上游`processNextMsgRequest`在request limits后检查`priorityGroup.Priority < 0 || priorityGroup.Priority > 9`即发`400 Bad Request - Priority must be between 0 and 9`，在交付/等待前结束；v0.347候选只验证类型、忽略范围，`+NXT {"batch":1,"priority":10}`在ACK后错交jobs.two。新增`js_pull_request_priority_out_of_range`读取priority i64（缺省/null=0），共享`js_consumer_next`在类型/heartbeat/limits后、交付/等待前拒绝越界并发送精确400、返回不交付/不queue；普通pull/`+NXT`共享，`+NXT`仍先ACK/retention。本轮只修复priority数字范围，policy/group/pin等校验仍未实现。
- **S283 官方 async-nats 参考差分**：Memory WorkQueue JOBS/W1发布first-job/second-job，fetch后官方`publish_with_reply(first.reply,inbox,"+NXT {\"batch\":1,\"priority\":10}")`。参考/修复后候选ACK/删除seq1后inbox收到status400、description `Bad Request - Priority must be between 0 and 9`、空payload、无reply；不交jobs.two、无waiter：messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1、num_waiting0。修复前v0.347实际交付jobs.two=second-job（有ack reply/无status），delivered2/2、ackpending1、num_pending0。1 normalized event PASS；S280–S283定向4/4。
- **验证与边界**：单测新增8个priority范围向量（缺省/null/0/9允许，10/-1/i64极值拒绝），库单元总数保持38。Rust总 **353**（unit38、ref246）、参考差分 **246/652**（raw2 + official async-nats 244，S40–S283）。真实差分仅priority10默认policy；其余priority policy/group/pin与P0仍缺，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.347.0 状态更新：修复heartbeat大于expires一半未拒绝（S282）

- **问题与修复**：上游`nextReqFromMsg`在JSON解析后、limits/wait/delivery前检查`cr.Heartbeat > 0 && cr.Heartbeat*2 > cr.Expires`，失败返回`heartbeat value too large`由`processNextMsgRequest`发status400；v0.346候选无此检查，`+NXT {"batch":1,"expires":100000000,"idle_heartbeat":60000000}`在ACK/删除seq1后错交jobs.two。新增`js_pull_request_heartbeat_too_large`，读取两个duration的i64值，正整数heartbeat按Go wrapping int64乘2后与expires比较；在共享`js_consumer_next`字段类型校验后、batch/limits/交付前命中发精确 `400 Bad Request - heartbeat value too large`且返回不交付/不等待；普通pull/`+NXT`共享，`+NXT`仍先ACK/retention。
- **S282 官方 async-nats 参考差分**：Memory WorkQueue JOBS/W1发布first-job/second-job，fetch后官方`publish_with_reply(first.reply,inbox,"+NXT {\"batch\":1,\"expires\":100000000,\"idle_heartbeat\":60000000}")`。参考/修复后候选先ACK/删除seq1，inbox收到status400、description `Bad Request - heartbeat value too large`、空payload、无reply；不交jobs.two、无waiter：messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1、num_waiting0。修复前v0.346实际交付jobs.two=second-job（有ack reply/无status），delivered2/2、ackpending1、num_pending0。1 normalized event PASS；S280–S282定向3/3。
- **验证与边界**：现有单测新增9个heartbeat边界向量（相等允许、1ns超界拒绝、无expires、负值、i64 wrapping、null），库单元总数保持38。Rust总 **352**（unit38、ref245）、参考差分 **245/651**（raw2 + official async-nats 243，S40–S282）。真实差分仅正常正整数拒绝；其他边界仅单测/源码对照；priority group校验、no_wait/max_bytes/取消/多waiter公平及P0仍缺，**仍未达到1.0**；多语言/重构/性能后置门禁不变。

## v0.346.0 状态更新：`+NXT`部分batch `no_wait:true`交付后404且不留waiter（S281，无生产代码改动）

- **覆盖目标**：验证no_wait请求在batch未满足时立即结束：先交付已有可交付消息，剩余槽位以404终止而不是进入等待队列。
- **S281 官方 async-nats 参考差分**：Memory WorkQueue JOBS/W1先发布first-job与second-job，官方fetch后raw`publish_with_reply(first.reply,inbox,"+NXT {\"batch\":2,\"no_wait\":true}")`。ACK/删除seq1后inbox依次收到jobs.two/second-job/有ack reply/无status，再收到status404/description `No Messages`/空payload/无reply/无pending headers；messages1/bytes34/first2/last2、delivered2/2/floor1/1/ackpending1/num_pending0/num_waiting0；raw ACK后messages0/bytes0/first3/last2、delivered2/2/floor2/2/ackpending0/num_pending0/waiting0。2 normalized events PASS。
- **结论与边界**：候选现有no_wait部分交付/404逻辑已匹配，**无生产src改动**。Rust总 **351**（unit38、ref244）、参考差分 **244/650**（raw2 + official async-nats 242，S40–S281）。仅batch2/no_wait有一条可交付；无空队列、batch1/更大batch、与expires/idle_heartbeat/max_bytes组合、取消/重连/多waiter公平/priority groups；其余P0与多语言/重构/性能后置门禁不变，**仍未达到1.0**。

## v0.345.0 状态更新：`+NXT`部分batch心跳计数器重置与到期408（S280，无生产代码改动）

- **覆盖目标**：验证请求同时带`idle_heartbeat`与`expires`时，首条交付前心跳报告已ACK后last counters，部分交付后下一心跳更新为新的last counters且无pending头，到期408只报剩余槽位。
- **S280 官方 async-nats 参考差分**：Memory WorkQueue JOBS/W1只发布first-job，官方fetch后raw`publish_with_reply(first.reply,inbox,"+NXT {\"batch\":2,\"expires\":1000000000,\"idle_heartbeat\":300000000}")`。首个心跳status100/description `Idle Heartbeat`/空payload/无reply、`Nats-Last-Consumer:1`/`Nats-Last-Stream:1`无pending头；官方发布second-job交付后messages1/bytes34/first2/last2、delivered2/2/ackpending1/num_waiting1；下一心跳last counters2/2无pending头；跳过周期额外100心跳后收到status408/description `Request Timeout`/空payload/无reply、`Nats-Pending-Messages:1`/`Nats-Pending-Bytes:0`无last头，waiting0、messages1/bytes34/ackpending1保留；raw ACK后messages0/bytes0/first3/last2、delivered2/2/floor2/2/ackpending0/num_pending0/waiting0。4 normalized events PASS。
- **结论与边界**：候选现有heartbeat/expires实现已匹配，**无生产src改动**。测试草稿移除随机inbox subject归一化并循环跳过周期中额外100心跳直到实际408，属测试修正非生产缺陷。Rust总 **350**（unit38、ref243）、参考差分 **243/648**（raw2 + official async-nats 241，S40–S280）。仅batch2/300ms心跳/1s到期路径；无精确timer相位/jitter、无no_wait/max_bytes、超时后迟到消息、取消/断连/多waiter公平/priority groups；其余P0与多语言/重构/性能后置门禁不变，**仍未达到1.0**。

## v0.344.0 状态更新：`+NXT`部分batch等待超时与未ACK交付保留（S279，无生产代码改动）

- **覆盖目标**：验证`expires`作用于整个等待请求；首条交付只消耗batch余量/保留原到期时间，到期只对剩余槽位发408及pending headers，不清除已交付但未ACK的consumer pending。
- **S279 官方 async-nats 参考差分**：Memory WorkQueue JOBS/W1只发布first-job，官方fetch后raw`publish_with_reply(first.reply,inbox,"+NXT {\"batch\":2,\"expires\":500000000}")`。等待80ms无提前回复，messages0/bytes0/first2/last1、delivered1/1/floor1/1/ackpending0/num_pending0/num_waiting1；发布second-job后inbox交付该消息/ack reply/无status，messages1/bytes34/first2/last2、delivered2/2、ackpending1、num_waiting1；到期inbox收到status408/description `Request Timeout`/空payload/无reply及`Nats-Pending-Messages:1`/`Nats-Pending-Bytes:0`，messages1/bytes34、delivered2/2、ackpending1、num_waiting0；raw ACK该条后messages0/bytes0/first3/last2、delivered2/2/floor2/2/ackpending0/num_pending0/waiting0。4 normalized events PASS。
- **结论与边界**：候选现有`js_expire_pull_waiters`/等待余量保留已匹配，**无生产src改动**。Rust总 **349**（unit38、ref242）、参考差分 **242/644**（raw2 + official async-nats 240，S40–S279）。仅batch2/500ms/到期前收到1条；无idle_heartbeat/no_wait/max_bytes、到期前多条混合、迟到消息、取消/断连/多waiter公平/priority groups；其余P0与多语言/重构/性能后置门禁不变，**仍未达到1.0**。

## v0.343.0 状态更新：`+NXT 2`部分batch等待余量/再次唤醒参考验证（S278，无生产代码改动）

- **覆盖目标**：S277只验证默认batch1；本轮验证一次等待请求需要两条消息、分两次发布时首条交付后余量1被保留且`num_waiting`仍1，第二条到达后完成batch并清零等待计数，再分别ACK退休。
- **S278 官方 async-nats 参考差分**：Memory WorkQueue JOBS/W1只发布first-job，官方fetch后raw`publish_with_reply(first.reply,inbox,"+NXT 2")`。参考/候选等待态无提前回复，messages0/bytes0/first2/last1、delivered1/1/floor1/1/ackpending0/num_pending0/num_waiting1；发布second-job后inbox交付该消息/ack reply/无status，messages1/bytes34/first2/last2、delivered2/2、ackpending1、num_waiting1；发布third-job后第二条交付完成batch，messages2/bytes69/first2/last3、delivered3/3、ackpending2、waiting0；raw ACK两条后messages0/bytes0/first4/last3、delivered3/3/floor3/3/ackpending0/num_pending0/waiting0。4 normalized events PASS。
- **结论与边界**：候选现有`js_service_pull_waiters`余量扣减/保留/再次唤醒已匹配，**无生产src改动**。首次定向reference/candidate快照已一致，仅测试作者累计bytes预期68错误（双方均69），纠正测试断言后通过，非生产缺陷。Rust总 **348**（unit38、ref241）、参考差分 **241/640**（raw2 + official async-nats 239，S40–S278）。仅此部分batch2路径；无expires/idle_heartbeat/no_wait/max_bytes/部分batch后超时/取消/断连/多waiter公平/priority groups；其余P0与多语言/重构/性能后置门禁不变，**仍未达到1.0**。

## v0.342.0 状态更新：`+NXT`长轮询等待→交付→ACK参考验证（S277，无生产代码改动）

- **覆盖目标**：此前`+NXT`差分验证已有下一条时的立即交付/回复；本轮新增无下一条时的等待注册、发布新消息唤醒回复inbox、交付后ACK退休及`num_waiting`计数三阶段真实客户端证据。
- **S277 官方 async-nats 参考差分**：Memory WorkQueue JOBS/W1先只发布first-job，官方fetch第一条后`publish_with_reply(first.reply,inbox,"+NXT")`。参考/候选先ACK/删除seq1，100ms内无提前回复，messages0/bytes0/first2/last1、delivered1/1/floor1/1/ackpending0/num_pending0/num_waiting1；官方JetStream publish jobs.two=second-job后inbox收到该消息及ack reply/无status，messages1/bytes34/first2/last2、delivered2/2、ackpending1、waiting0；raw `+ACK`后messages0/bytes0/first3/last2、delivered2/2/floor2/2/ackpending0/num_pending0/waiting0。参考/候选三阶段一致，3 normalized events PASS。
- **结论与边界**：候选现有等待队列/唤醒实现已与参考一致，**本轮无生产src改动**，不算修复已存在差异。Rust总 **347**（unit38、ref240）、参考差分 **240/636**（raw2 + official async-nats 238，S40–S277）。仅默认batch1；无expires/idle_heartbeat/no_wait/max_bytes/部分batch余量/超时/取消/断连/多waiter公平轮转/priority groups；其余P0与多语言/重构/性能后置门禁不变，**仍未达到1.0**。

## v0.341.0 状态更新：常见非EOF JSON语法错误返回Go描述（S276）

- **问题与修复**：v0.340除EOF外对JSON语法错误只返回通用`invalid JSON`，而Go `encoding/json`按坏字符/解析上下文返回具体文本。新增`js_json_error_byte`按serde行列定位原始payload坏字节、`js_go_invalid_character`生成Go引号字符、`js_go_json_syntax_error_detail`映射常见语法类到Go描述（expected value、object key string、after object key、after object key:value pair、after top-level value、in numeric literal等）；仅对`}`处trailing comma/invalid number做上下文限定，未识别类回退通用invalid JSON；EOF仍精确。共享pull/+NXT路径，`+NXT`先ACK/retention。
- **S276 官方 async-nats 参考差分**：Memory WorkQueue JOBS/W1发布first-job/second-job，fetch第一条后官方`publish_with_reply(first.reply,inbox,"+NXT {\"batch\":}")`。参考/修复后候选先ACK/删除seq1，回复status400/空payload/无reply，`description`精确 `Bad Request - invalid character '}' looking for beginning of value`，不交付jobs.two；messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1。修复前v0.340描述`Bad Request - invalid JSON`。修复后1 normalized event PASS；S270–S276定向7/7。
- **验证与边界**：单测扩9语法向量（缺值`}`、尾逗号、非字符串key、缺冒号、缺逗号、top-level尾随、前导`+`、不完整指数、第二个对象）与Go `**T`探针对照；Rust总 **346**（unit38、ref239）、参考差分 **239/633**（raw2 + official async-nats 237，S40–S276）。真实差分仅缺值遇`}`；其他8类unit/Go探针对照；嵌套/转义/Unicode/非法字面量等未识别类仍可能generic；重复键、负数/零batch、等待/错误组合、路由、多consumer、File/TTL/集群未覆盖。**仍未达到1.0**；多语言矩阵、集中重构、性能A/B门禁不启动。

## v0.340.0 状态更新：Go数值类型错误保留输入词法（S275）

- **问题与修复**：Go `UnmarshalTypeError.Value` 对数字保留原始输入文本（`1e3`、`2.50`、`1E+2`不规范化）。v0.339.0将有序字段值存为`serde_json::Value`，其Display把`1e3`规范成`1000.0`，导致类型错误描述不一致。现启用`serde_json` `raw_value` feature，`JsOrderedJsonObject`保存`Box<RawValue>`；有序校验解析副本判断类型，但对非法整数number使用`RawValue::get().trim()`原文生成Go错误。Value回退仅在无RawValue的合法合成/非对象路径，合法数字不触发类型错误。
- **S275 官方 async-nats 参考差分**：Memory WorkQueue JOBS/W1发布first-job/second-job，fetch第一条后官方`publish_with_reply(first.reply,inbox,"+NXT {\"batch\":1e3}")`。参考/修复后候选先ACK/删除seq1，回复status400/空payload/无reply，`description`精确 `Bad Request - json: cannot unmarshal number 1e3 into Go struct field .batch of type int`，不交付jobs.two；messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1。修复前v0.339描述`number 1000.0`。修复后1 normalized event PASS；S270–S275定向6/6。
- **验证与边界**：有序单测新增`batch:1e3`、`batch:2.50`、`expires:1E+2`原文向量并与Go `**T`探针对照；Rust总 **345**（unit38、ref238）、参考差分 **238/632**（raw2 + official async-nats 236，S40–S275）；Cargo.lock无新增包。差分仅1e3 batch；重复键、负数/零batch后续、非EOF语法文案、等待/错误组合、路由、多consumer、File/TTL/集群未覆盖。**仍未达到1.0**；多语言矩阵、集中重构、性能A/B门禁不启动。

## v0.339.0 状态更新：Go JSON 类型错误真实文本与输入顺序（S274）

- **问题与修复**：再读上游`nextReqFromMsg`发现`cr`已是指针却传`&cr`给`json.Unmarshal`（`**JSApiConsumerGetNextRequest`），真实错误描述为 `json: cannot unmarshal ... into Go struct field .<field> of type <goType>`（无结构体名）；首错按JSON输入出现顺序。v0.338.0返回了带`JSApiConsumerGetNextRequest.`前缀的文本，并按固定结构顺序校验。现`JsOrderedJsonObject`用`MapAccess`保留字段输入顺序，`js_pull_request_ordered_type_error`逐输入字段返回首错，低级文本改为无结构体名；Value回退校验同步改文本。**v0.338.0勘误**：S273状态400/不交付正确，但描述文本和多错顺序已由本版实测纠正。
- **S274 官方 async-nats 参考差分**：Memory WorkQueue JOBS/W1发布first-job/second-job，fetch第一条后官方`publish_with_reply(first.reply,inbox,"+NXT {\"no_wait\":\"yes\",\"batch\":\"x\"}")`。参考/修复后候选先ACK/删除seq1，回复status400/空payload/无reply，`description`精确 `Bad Request - json: cannot unmarshal string into Go struct field .no_wait of type bool`，不交付jobs.two；messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1。修复前v0.338候选返回带前缀的batch错误。修复后1 normalized event PASS；S270–S274定向5/5。
- **验证与边界**：单测`pull_request_json_type_errors_match_go_examples`错误期望全部改为真实wire并新增no_wait先/batch先顺序向量；Rust总 **344**（unit38、ref237）、参考差分 **237/631**（raw2 + official async-nats 235，S40–S274）。其他字段文本由单测/Go `**T`探针对照；重复键、科学计数原文、负数/零batch后续、非EOF语法文案、等待/错误组合、路由、多consumer、File/TTL/集群未覆盖。**仍未达到1.0**；多语言矩阵、集中重构、性能A/B门禁不启动。

## v0.338.0 状态更新：pull JSON 字段类型错误返回 400（S273）

- **问题与修复**：上游将pull请求对象反序列化到`JSApiConsumerGetNextRequest`，字段类型为 `expires/idle_heartbeat time.Duration`、`batch/max_bytes/priority int`、`no_wait bool`、`group/id string`、`min_pending/min_ack_pending int64`（嵌套PriorityGroup）；类型错误/溢出使`json.Unmarshal`返回精确文本，`processNextMsgRequest`发400且不交付。候选Value取值失败静默回退默认，`+NXT {"batch":"two"}`错交下一条。新增`js_pull_request_json_type_error`等helper校验各字段类型/整数范围并发送 `400 Bad Request - <Go类型错误>`，共享普通pull/+NXT，且`+NXT`先ACK/retention。
- **S273 官方 async-nats 参考差分**：Memory WorkQueue JOBS/W1发布first-job/second-job，fetch第一条后官方`publish_with_reply(first.reply,inbox,"+NXT {\"batch\":\"two\"}")`。参考/修复后候选ACK/删除seq1，再回复status400/空payload/无reply，不交付jobs.two；messages1/bytes34/first2/last2，delivered1/1、floor1/1、ackpending0、num_pending1。修复前候选把jobs.two作为pull交付，delivered2/2、ackpending1、num_pending0。修复后1 normalized event PASS；S270–S273定向4/4。**勘误（v0.339.0 S274）**：本版实际描述带`JSApiConsumerGetNextRequest.`前缀且多错按结构顺序；真实wire无结构体名、按输入顺序，v0.339.0已纠正。
- **验证与边界**：新增Rust单测8合法/15非法字段类型向量，覆盖batch/max_bytes/no_wait/expires/idle_heartbeat/group/id/min_pending/min_ack_pending/priority；Rust总 **343**（unit38、ref236）、参考差分 **236/630**（raw2 + official async-nats 234，S40–S273）。差分仅batch字符串；其余字段单测/Go探针对照。多字段同时类型错误Go按输入顺序，候选Value丢顺序按固定结构顺序，优先级可能不同；重复键、科学计数原文、负数/零batch后续、非EOF语法文案、等待/错误组合、路由、多consumer、File/TTL/集群未覆盖。**仍未达到1.0**；多语言矩阵、集中重构、性能A/B门禁不启动。

## v0.337.0 状态更新：非法/截断 JSON pull 请求返回 400（S272）

- **问题与修复**：上游 `nextReqFromMsg` 对trim后`{`开头请求执行`json.Unmarshal`，错误由`processNextMsgRequest`转成400状态；候选解码失败回退`{}` batch1，错误交付下一条。现共享`js_consumer_next`在JSON解析失败时向reply发400并返回不交付；serde EOF映射Go `unexpected end of JSON input`，非EOF暂发通用`invalid JSON`。`+NXT`仍先ACK/retention再解析余下参数。
- **S272 官方 async-nats 参考差分**：Memory WorkQueue JOBS/W1发布`first-job`/`second-job`，fetch第一条后官方`publish_with_reply(first.reply,inbox,"+NXT {")`。参考/修复后候选ACK并删除seq1，inbox返回status400/空payload/无reply且不交付jobs.two；messages1/bytes34/first2/last2，consumer delivered1/1、ack_floor1/1、ackpending0、num_pending1、redelivered0。修复前候选回退batch1并把`jobs.two=second-job`交付inbox（有ack reply），delivered2/2、ackpending1、num_pending0。修复后1 normalized event PASS；S270/S271 push409回归通过。
- **验证与边界**：Rust总 **341**、参考差分 **235/629**（raw2 + official async-nats 233，S40–S272）；S270–S272定向3/3。仅EOF错误文本精确；非EOF语法错误文案未逐字对齐、JSON字段类型不匹配（如batch字符串）未实现Go反序列化400、其他malformed/expires/no_wait/heartbeat/路由/File/TTL/集群未覆盖。**仍未达到1.0**；多语言矩阵、集中重构、性能A/B门禁不启动。

## v0.336.0 状态更新：普通 MSG.NEXT 对 push consumer 返回 409（S271）

- **问题与修复**：上游 `processNextMsgRequest` 在batch解析/交付/等待前先检查push模式并返回 `409 Consumer is push based`；普通 `MSG.NEXT` 与 `+NXT` 余下请求共用该逻辑。S270只在 `js_ack` 的`+NXT`路径特判，普通 `$JS.API.CONSUMER.MSG.NEXT.ORDERS.P1` 仍经 `js_consumer_next` 错误pull交付。现将push守卫下沉到 `js_consumer_next` 开头：目标consumer有`deliver_subject`时向reply发送精确409并返回 `(None,0,0,false)`，不入waiting/不交付；删除 `js_ack` 重复特判，S270自动复用同一守卫。
- **S271 官方 async-nats 参考差分**：Memory `ORDERS` Limits、durable push `P1`（deliver_subject未订阅、filter orders.new、显式ACK）不调用 `messages()`，发布 `hello`/`world!!` 得num_pending2。官方 `publish_with_reply("$JS.API.CONSUMER.MSG.NEXT.ORDERS.P1", reply_inbox, "1")`：参考/修复后候选inbox收到status409/空payload/无reply，stream messages2/bytes64/first1/last2，consumer delivered0/0、floor0/0、ackpending0、num_pending2、num_waiting0、delivered0、redelivered0、push_boundfalse。修复前候选把 `orders.new=hello` 普通pull交付到inbox（有ack reply），delivered1/1、ackpending1、num_pending1。修复后1 normalized event PASS。
- **验证与边界**：Rust总 **340**、参考差分 **234/628**（raw2 + official async-nats 232，S40–S271）；S260–S269定向10/10、S270回归1/1、S271 1/1、S44回归2/2。仅Memory Limits单durable push无delivery订阅、两条未推送、本地数字1请求；malformed/其他batch在push上是否先409未差分（实现先检查push）、路由、delivery interest并发、queue push、File/TTL/流控/集群未覆盖。**仍未达到1.0**；多语言矩阵、集中重构、性能A/B门禁不启动。

## v0.335.0 状态更新：push consumer 的 +NXT 在 ACK 后返回 409（S270）

- **问题与修复**：上游 `processAck` 对 `+NXT` 先应用 ACK，再调用 `processNextMsgRequest`；该函数首步对 push consumer 向请求 reply 发送 `NATS/1.0 409 Consumer is push based` 并返回，不创建 waiting。候选 ACK 后仍调用 `js_consumer_next`，给 push consumer 添加 pull waiter（num_waiting1），inbox 无409。现 `js_ack` 的 `+NXT` 路径检查目标 consumer 配置 `deliver_subject`，为 push 且有非空 reply 时发送精确409状态并提前返回；ACK 已先行生效。
- **S270 官方 async-nats 参考差分**：Memory `ORDERS` Limits、durable push `P1`（typed `deliver_subject` inbox、filter `orders.new`、显式ACK），发布 `hello`/`world!!` 并经 typed push `messages()` 收到两条。官方 `publish_with_reply(first.reply, reply_inbox, "+NXT")` 后参考/修复后候选 inbox收到 status409、payload空、无reply、无额外header-status；stream保留messages2/bytes64/first1/last2，consumer delivered2/2、ack_floor1/1、ackpending1、num_pending0、num_waiting0、redelivered0、push_bound=true。修复前候选无回应且num_waiting1。1 normalized event PASS。
- **验证与边界**：Rust总 **339**、参考差分 **233/627**（raw2 + official async-nats 231，S40–S270）；S260–S269定向10/10、S270 1/1、S44回归2/2。仅Memory Limits单durable push、两条已推送pending、无参数+NXT、本地reply inbox；普通MSG.NEXT对push的409未修、未差分+NXT带参数的push错误优先级、无reply、TERM/NAK变体、waiting/心跳、File/TTL/流控/集群。**仍未达到1.0**；多语言矩阵、集中重构、性能A/B门禁不启动。

## v0.334.0 状态更新：pull 纯数字 batch 请求（S269）

- **问题与修复**：上游 `consumer.go::nextReqFromMsg` trim 后仅对 `{` 开头走 JSON；非 JSON 文本以 `strconv.Atoi` 作为 batch，其他默认1。`+NXT` 余下字节复用该解析器。候选 `js_consumer_next` 对 `"+NXT 2"` 的 `" 2"` 先按 JSON 解析成数字但取不到 `batch` 字段，退回默认1。现按 trim 后首字符分流：`{` 走原 JSON，否则尝试 `i64` 并形成 `{"batch": n}`，其余空对象；普通 pull 与 `+NXT` 共用。
- **S269 官方 async-nats 参考差分**：Memory WorkQueue `JOBS`、durable explicit pull `W1`/`jobs.*` 四条 `first-job`/`second-job`/`third-job`/`fourth-job`；普通 fetch 第一条后通过官方 `publish_with_reply(first.reply, inbox, "+NXT 2")`。参考/修复后候选删除 seq1 并向 inbox 交付 jobs.two 与 jobs.three 两条（delivered1/stream_seq2/consumer_seq2、delivered1/stream_seq3/consumer_seq3），无空ACK，messages3/bytes104/first2/last4、delivered3/3、floor1/1、ackpending2、num_pending1；修复前候选只交付 jobs.two（deliveries1、delivered2/2、ackpending1、num_pending2）。分别 raw ACK 两条后 messages1/bytes35/first4/last4、delivered3/3、floor3/3、ackpending0、num_pending1，2 normalized events PASS。
- **验证与边界**：Rust 总 **338**、参考差分 **232/626**（raw2 + official async-nats 230，S40–S269）；S260–S269 定向10/10、S44回归2/2。仅正整数 `+NXT 2` 与默认1回归；不覆盖0/负数/溢出、非法JSON/数组/字符串、等待不足一批/超时/心跳/no_wait/max_bytes、带JSON batch的+NXT、max_request、push409、路由、多consumer、File/TTL/流控、复制集群。**仍未达到1.0**；多语言矩阵、集中重构、性能A/B门禁不启动。

## v0.333.0 状态更新：+NXT ACK-and-next（S268）

- **问题与修复**：上游 `consumer.go::processAck` 对 `+NXT` 前缀先 `processAckMsg` 退休 pending，再 `processNextMsgRequest(reply, args, rci)` 并把新消息投递到 ACK 发布的 reply inbox，同时 `skipAckReply=true` 不发送普通空 ACK。候选原来把 `+NXT` 当未知 payload，既不确认又走普通 ACK reply 分支向 inbox 发空回应。`js_ack_inner` 现将 `+NXT` 前缀纳入 ACK 路径，`js_ack` 在退休与 retention 删除后调用 `js_consumer_next`，以 ACK reply 作为新请求目标、余下字节作为请求参数，并以提前返回避免空 ACK。
- **S268 官方 async-nats 参考差分**：Memory WorkQueue `JOBS`、durable explicit pull `W1`/`jobs.*` 预置 `first-job`/`second-job`/`third-job`；普通 fetch 第一条后通过官方 `async_nats::Client::publish_with_reply(first.reply, inbox, "+NXT")`。参考/修复后候选 inbox 收到 `jobs.two=second-job`（delivered1/stream_seq2/consumer_seq2）且无普通空 ACK，stream messages2/bytes69/first2/last3，consumer delivered2/2、ack_floor1/1、num_ack_pending1、num_pending1；修复前候选仅收到空 ACK，messages3/bytes102/first1、delivered1/1、floor0/0。随后官方 Client raw `+ACK` 确认第二条得 messages1/bytes35/first3、floor2/2、pending0；普通 fetch 第三条并 ACK 得 messages0/bytes0/first4/last3、delivered3/3、floor3/3、pending0、redelivered0。修复后参考/候选 3 normalized events PASS。
- **验证与边界**：Rust 总 **337**、参考差分 **231/624**（raw2 + official async-nats 229，S40–S268）；S260–S268 定向9/9、S44回归2/2。仅覆盖无参数 `+NXT` 默认 batch1、下一条消息已存在且本地 inbox；不覆盖带 batch/JSON 参数、多消息批量、当前无消息时挂起/超时/心跳、max_request/非法请求400、push consumer 409、`_R_` 路由/请求信息头、无 reply、TERM/NAK 变体、多 consumer、File/TTL/流控、复制集群。**仍未达到1.0**；多语言矩阵、集中重构、性能A/B门禁不启动。

## v0.332.0 状态更新：-NAK 文本延迟按 Go time.ParseDuration 调度（S267）

- **问题与修复**：上游 `consumer.go::processNak` 对 `-NAK` 后参数以 `{` 开头才按 `ConsumerNakOptions.Delay` JSON 解析，否则调用 Go `time.ParseDuration`；合法延迟设置 pending 时间并重排 timer，只有非法参数退回立即 NAK。候选原来只解析 JSON，`-NAK 600ms` 被误作立即重投。新增 `js_parse_go_duration` 按 Go 算法处理符号、小数、整数累计、`ns/us/µs/μs/ms/s/m/h`、组合和溢出；NAK 路径用解析后的合法正延迟写未来 `redeliver_at`，JSON `delay` 以 `i64` 纳秒读取，非正/非法值立即重投。
- **S267 官方 async-nats 参考差分**：Memory WorkQueue `JOBS`、durable explicit pull `W1`/`jobs.*` 发布 `jobs.one=delayed-by-text` 并 fetch；通过官方 `async_nats::Client` 向 reply 原始发布 `-NAK 600ms`。参考 180ms early fetch 无重投，仍 messages1/bytes39/first1/last1、delivered1/1、floor0/0、pending1；候选修复前 early fetch 立即得到重投 delivered2/consumer_seq2。等待800ms后参考 fetch 收到重投 delivered2/consumer_seq2，ACK 后 messages0/bytes0/first2/last1、delivered_stream1、delivered_consumer2、ack_floor2/1、pending0、num_redelivered0；修复后参考/候选 2 normalized events PASS。
- **验证与边界**：Go duration 解析器单测19个合法/11个非法向量；Rust 总 **336**（库单元37 + reference differential230）、参考差分 **230/621**（raw2 + official async-nats 228，S40–S267）；S260–S267 定向8/8、S44 两类NAK回归2/2。差分仅覆盖 Memory 单 consumer 的合法文本正延迟；非法/负数/溢出回收行为仅有解析器单测，JSON延迟、push NAK、`+NXT`、TERM advisory、多 consumer、File/TTL/流控、复制集群未独立验证。**仍未达到1.0**；多语言矩阵、集中重构、性能A/B门禁不启动。

## v0.331.0 状态更新：+OK 与带原因 +TERM 退休 WorkQueue pending（S266）

- **问题与修复**：上游 `consumer.go` 定义 `AckAck="+ACK"`、`AckOK="+OK"`、`AckTerm="+TERM"`；`processAck` 把空、`+ACK`、`+OK` 当作 ACK，把任意 `+TERM` 前缀当作 TERM（余下为可选原因）。候选此前只精确匹配空/`+ACK`/`+TERM`，忽略了协议允许的 `+OK` 和带原因 TERM，导致 pending 不退休、消息不删除、ack floor 不推进。`js_ack_inner` 现按该分类接受载荷；命中已投递 pending 后退休并沿用 S265 的 retention 删除门控。仅状态机修复，不发布 TERM reason advisory。
- **S266 官方 async-nats 参考差分**：Memory `JOBS` WorkQueue、durable explicit pull `W1`/`jobs.*` 发布并 fetch `queued-job-one`/`queued-job-two`；通过官方 `async_nats::Client` 向第一条 reply 原始发布 `+OK`，参考删除 seq1，得到 messages1/bytes38/first2/last2、delivered2/2、ack_floor1/1、num_ack_pending1；修复前候选保持 messages2/bytes76/first1、floor0/0、pending2。再向第二条 reply 发布 `+TERM worker finished with current job`，参考删除 seq2，最终 messages0/bytes0/first3/last2、floor2/2、pending0；修复前候选无变化。修复后参考/候选 2 normalized events PASS；Rust 总 **334**、参考差分 **229/619**（raw2 + official async-nats 227，S40–S266）。
- **边界**：仅单节点 Memory WorkQueue、单 durable pull consumer、两条已投递 pending；不覆盖 `+NXT`、`-NAK <duration>` 文本/非法延迟、TERM advisory 内容/订阅者、多 consumer `noInterest`/`preAcks`、重复/乱序 ACK、File/TTL/流控、复制集群。自定义 JSON 快照仍非上游 filestore，**仍未达到 1.0**；多语言矩阵、集中重构、性能 A/B 门禁不启动。

## v0.330.0 状态更新：未投递 ACK/TERM 不删除 WorkQueue 消息（S265）

- **问题与修复**：上游 `processAckMsgLocked` 在 `sseq >= o.sseq` 时先拒绝 ACK，`processTermLocked` 复用该入口；被接受后才经 `mset.ackMsg` 进入 WorkQueue 删除。候选 `js_ack` 原先只要 payload 为空/`+ACK`/`+TERM` 就调用 `js_remove_interest_message_if_acked`，发布后 fetch 前伪造 ACK subject 会把未投递消息删掉。`js_ack_inner` 现返回是否确有已投递 pending 被 ACK/TERM 终结，只有 true 才删除；范围是 pending 接受保护，不是完整 `needAck`/`noInterest` 多 consumer 算法。
- **S265 官方 typed 参考差分**：Memory `JOBS` WorkQueue、durable explicit pull `W1`（`jobs.*`）发布 `jobs.one`/`jobs.two` 后不 fetch；通过官方 `async_nats::Client` 发送空 ACK seq1 与 `+TERM` seq2 的 ACK subject。参考与修复后候选保留 messages2/bytes76/first1/last2/delivered0/pending0；修复前候选误删为 messages0/bytes0/first3。随后 fetch 按序收到两条并 ACK，最终 messages0/bytes0/first3/last2、delivered2/2、floor2/2、ackpending0。3 normalized events PASS；Rust 总 **333**、参考差分 **228/617**（raw2 + official async-nats 226，S40–S265）。
- **边界**：仅单节点 Memory WorkQueue、单 durable pull consumer 的两条未投递消息与发布后/首次 fetch 前伪造 ACK/TERM；ACK 与 filter 不匹配、多 WorkQueue/Interest consumer 的 `noInterest`/`preAcks`、重复/乱序/延迟 ACK、流控、File/TTL、复制集群未验证。自定义 JSON 快照仍非上游 filestore，**仍未达到 1.0**；多语言矩阵、集中重构、性能 A/B 门禁不启动。

## 状态更新：无interest ephemeral push到期证据（S231）

- S231 official typed File ORDERS named ephemeral push EP0（inactive_threshold1000ms、无deliver_subject订阅）创建后1700ms，参考/候选HTTP `/jsz` consumers0、get_consumer不存在，停止重启仍不存在；验证S230 interest guard不错误保留无interest push，删除持久化生效，1 normalized event PASS，无src改动。
- 仅无interest/显式1s/无pending；publish无interest、queue/durable/default5s/restart重绑/jitter未验证。官方Windows nats-server.exe v2.15.4已下载校验，但Rust host x86_64-pc-windows-gnu编译windows-sys缺dlltool.exe失败，尚无原生实体机通过证据，通过证据仍WSL。Rust总299、参考差分194/569（S40–S231）；自定义JSON/无fsync/完整File业务仍缺，**1.0未达到**。

## v0.241.0 状态更新：active ephemeral push interest保留（S230）

- **问题与修复**：inactive维护未识别push delivery interest。上游deleteNotActive对push `o.active`直接保留；候选按阈值删除活跃EP1。修复：js_expire_inactive_consumers对非pull检查deliver_subject的js_has_delivery_interest，有interest跳过；无interest仍按阈值，pull仍应用pending AckWait宽限。
- **S230官方typed+HTTP `/jsz`**：File ORDERS named ephemeral push EP1（durable None、deliver_subject、ack_wait30s、inactive1000ms），订阅并收orders.live ACK，保持订阅1600ms：参考cons1/EP1存在/push_bound=true/delivered1/floor1/ackpending0；候选修复前cons0/consumer-missing，修复后一致。1 normalized event PASS。
- **限制**：无interest push到期删除、queue/group、durable push默认阈值、restart timer/重绑/抖动未独立验证；自定义JSON/无fsync/完整File业务仍缺，**1.0未达到**。Rust总298、参考差分193/568（raw2+official async-nats191，S40–S230）；fmt/clippy/全量/干净WSL通过。

## v0.240.0 状态更新：inactive pull等待pending AckWait宽限（S229）

- **问题与修复**：恢复的File ephemeral pull consumer `inactive_since=now`，后台删除只看自身阈值忽略未ACK pending。上游deleteNotActive对pull在无等待请求时取pending `Timestamp + ackWait + dthresh` 最大到期时间，先等AckWait耗尽再计不活跃。修复：仅pull consumer要求全部pending满足 `now-delivered_at >= ack_wait + effective_threshold` 才可inactive删除，push不应用pending宽限。
- **S229官方typed+HTTP `/jsz`**：File ORDERS named ephemeral E3，ack_wait500ms/inactive_threshold1000ms；publish并fetch不ACK，100ms后停止重启；两侧恢复delivered1/1、ackpending1。重启后1250ms参考consumers=1、候选修复前0、修复后1；2950ms两侧0，第二次重启均不存在。1 normalized event PASS。
- **限制**：未模拟上游pull dthresh随机100–1000ms抖动；仅宽裕时点、单pending；多pending/backoff/exhausted/重投后时间戳/等待heartbeat/live activity重置/default5s阈值未验证。自定义JSON/无fsync崩溃保证/完整File业务仍缺，**1.0未达到**。Rust总297、参考差分192/567（raw2+official async-nats190，S40–S229）；fmt/clippy/全量/干净WSL通过。

## v0.239.0 状态更新：File storage ephemeral inactive 删除持久化（S228）

- **已实现**：`js_expire_inactive_consumers`返回是否移除了consumer；维护tick以`expired || inactive_removed`作为persist_file_streams条件，使inactive删除后的File快照同步写盘。S228 official async-nats typed File ORDERS named ephemeral pull E2（durable None、inactive_threshold1000ms、ack_wait30s）首次重启恢复，空闲3000ms仅HTTP /jsz?consumers=1观察到consumers0，第二次重启get_consumer("E2")不存在；修复前候选二次重启E2复活。参考/候选一致。
- **仍未达到1.0**：仅显式inactive_threshold1000ms的named ephemeral pull；默认5000ms阈值、匿名服务端命名、ephemeral push重绑、重启后activity/计时重置、精确inactive timer/jitter未验证。自定义JSON不是上游filestore格式，无fsync/目录同步/断电崩溃与写失败恢复；waiting/heartbeat/rate、完整File语义、async flush、复制/集群等P0仍缺。不得开始多语言/重构/性能A/B门禁。

## v0.238.0 状态更新：File storage ephemeral consumer 快照恢复（S227）

- **已实现**：移除load/persist的durable过滤，自定义File stream快照保存所有consumer config/state/pending/绝对时间，load恢复；push_bound=false由live订阅重新绑定，waiting/rate reset、inactive_since=now，默认/显式inactive阈值由既有清理逻辑处理。S227 official async-nats typed named ephemeral pull E1（durable_name None、ack_wait30s、inactive_threshold30s）停止重启恢复name/config/delivered1/1/ackpending1/inactive30000ms，旧reply ACK后floor1/1、ackpending0、pending0；修复前候选consumer-missing。S219/S220回归通过。
- **仍未达到1.0**：S227仅named ephemeral pull显式30s阈值；默认inactive阈值、重启后inactive过期计时、匿名服务端命名、ephemeral push重新绑定、二次重启未验证。自定义JSON不是上游filestore格式，无fsync/目录同步/断电崩溃与写失败恢复；waiting/heartbeat/rate、完整File语义、async flush、复制/集群等P0仍缺。不得开始多语言/重构/性能A/B门禁。

## v0.237.0 状态更新：File storage max_age 后台到期（S226）

- **已实现**：10ms维护循环每tick调用新增`js_expire_streams_background`，遍历stream调用既有js_expire_stream并检测message count变化；发生过期时tick末persist_file_streams，覆盖File消息/pending/floor变化。S226 official async-nats typed File ORDERS max_age1000ms、durable pull C6交付不ACK；等待1400ms且不调用任何JetStream API，仅HTTP `/jsz?consumers=1`，参考/候选stream messages0/bytes0/first_seq2/last_seq1、consumer ack_floor1/1/ackpending0/pending0/redelivered0；修复前候选仍messages1/bytes54/first_seq1、floor0/0/ackpending1。S224/S225回归通过。
- **仍未达到1.0**：仅单消息+单pending后台到期；多消息部分过期/批量淘汰、与max_msgs/max_bytes/rollup/schedules组合、到期后立即重启读盘、精确timer相位、内存stream后台TTL专项未验证。自定义JSON不是上游filestore格式，无fsync/目录同步/断电崩溃与写失败恢复；ephemeral consumer、waiting/heartbeat/rate、完整File语义、async flush、复制/集群等P0仍缺。不得开始多语言/重构/性能A/B门禁。

## v0.236.0 状态更新：File max_age 到期终结 pending 重启路径（S225）

- **已验证**：S225 official async-nats typed File ORDERS max_age2000ms、durable pull C5（ack_wait30s）交付ttl-pending不ACK；重启前delivered1/1、ackpending1；停止/重启后info不变；等待原始max_age超过并info触发到期后，stream messages0/bytes0/first_seq2/last_seq1，consumer ack_floor1/1、num_ack_pending0、num_pending0、num_redelivered0。参考/候选一致，本轮无src改动。
- **仍未达到1.0**：仅单pending/单TTL消息；多pending/部分过期、后台timer在无API时的主动清理、max_age与max_msgs/max_bytes/rollup/schedules组合、TTL到期后再次重启未验证。自定义JSON不是上游filestore格式，无fsync/目录同步/断电崩溃与写失败恢复；ephemeral consumer、waiting/heartbeat/rate、完整File语义、async flush、复制/集群等P0仍缺。不得开始多语言/重构/性能A/B门禁。

## v0.235.0 状态更新：File storage max_age 按原始消息时间恢复（S224）

- **已实现**：load_file_streams不再把恢复消息published_at设为now；新增js_rfc3339_to_instant按RFC3339 time计算age并回推Instant，解析失败才回退now。S223 dedup重建使用恢复后的published_at。S224 official async-nats typed File ORDERS max_age3000ms发布ttl-one，1200ms后停止重启再等待2200ms，参考/候选最终messages0/bytes0/first_seq2/last_seq1；修复前候选messages1/bytes47/first_seq1。S223 dedup回归通过。
- **仍未达到1.0**：仅单消息max_age跨重启；多消息不同时间/部分过期批量淘汰、恢复时已过期清理、TTL与consumer pending/rollup/schedules、精确timer相位未验证；S223窗口到期/删除/purge重建边界仍未验证。自定义JSON不是上游filestore格式，无fsync/目录同步/断电崩溃与写失败恢复；ephemeral consumer、waiting/heartbeat/rate、完整File语义、async flush、复制/集群等P0仍缺。不得开始多语言/重构/性能A/B门禁。

## v0.234.0 状态更新：File storage Nats-Msg-Id 去重恢复（S223）

- **已实现**：load File stream时在恢复messages后调用`js_rebuild_file_dedup`，按duplicate_window从存活消息的raw headers读取Nats-Msg-Id并解析RFC3339 time，将ID及按age回推的Instant写入dedup。S223 official async-nats typed File ORDERS在重启后同ID返回原seq1/duplicate=true、不存second，state messages1/bytes91/last_seq1；新ID存seq2，最终messages2/bytes182/last2。修复前候选把second存为seq2/duplicate=false，messages2/bytes183/last2，新ID seq3。
- **仍未达到1.0**：仅File默认窗口内唯一ID的恢复/拒绝；duplicate_window到期与ID重用、删除/purge后的重建、同ID覆盖、与max_msgs/rollup组合未独立验证。内存stream未改；自定义JSON不是上游filestore格式，无fsync/目录同步/断电崩溃与写失败恢复；ephemeral consumer、timer/waiting/heartbeat/rate、完整File语义、async flush、复制/集群等P0仍缺。不得开始多语言/重构/性能A/B门禁。

## v0.233.0 状态更新：ack_wait 到期跨停止/重启官方证据（S222）

- **已验证**：S222 official async-nats typed File durable pull C4（ack_wait2000ms）fetch one不ACK后stop/restart；重启后info一致，fetch等待到期收到one重投，message.info().delivered=2、delivered consumer2/stream1、num_redelivered1；ACK后ack_floor2/1、ackpending0、pending0。参考/候选一致，本轮无src改动，验证S219 `delivered_at_unix_ms`恢复/到期路径。
- **仍未达到1.0**：仅单个pending的ack_wait跨重启；多次NAK/max_deliver、多pending交错、downtime>ack_wait、重投后再次重启、push timer、ephemeral consumer、dedup、waiting/heartbeat、rate reservation仍未独立验证/实现；上游秒级时间舍入与候选毫秒不完全对齐但本测试不比较精确墙钟。自定义JSON不是上游filestore/consumer state格式，无fsync/崩溃与写失败恢复；完整File业务语义、async flush、复制/集群等P0仍缺。不得开始多语言/重构/性能A/B门禁。

## v0.232.0 状态更新：delayed NAK 跨停止/重启官方证据（S221）

- **已验证**：S221 official async-nats typed File durable pull C3（ack_wait30s）在one/two交付后对one发送`AckKind::Nak(Some(2s))`并ACK two；停止重启后info一致，重启后fetch等待延迟到期收到one，message.info().delivered=2、consumer delivered3/stream2、num_redelivered1；ACK后floor3/2、ackpending0、pending0。参考/候选一致，本轮无src改动，验证S219 `redeliver_at_unix_ms`持久化路径。
- **仍未达到1.0**：仅delayed NAK到期跨重启被验证；普通ack_wait跨重启相位、多次NAK/max_deliver、重投期间再次重启、ephemeral consumer、push timer、dedup、waiting/heartbeat、rate reservation仍未独立验证/实现。自定义JSON/毫秒时间不是上游filestore/consumer state格式，无fsync/崩溃与写失败恢复；完整File业务语义、async flush、复制/集群等P0仍缺。不得开始多语言/重构/性能A/B门禁。

## v0.231.0 状态更新：File storage durable push consumer 恢复（S220）

- **已实现**：durable快照条件扩展为durable_name非空的durable pull/push；durable push的deliver_subject/config/delivered/ack_floor/pending随File stream存入自定义版本1快照。启动恢复state但push_bound=false，客户端重新订阅deliver_subject时经js_trigger_push_for_subject重新绑定并继续投递。S220 official async-nats typed C2（File ORDERS）两次停止重启恢复delivered2/2、ack_floor1/1、ackpending1；重新订阅后收到post-restart three并ACK，再用重启前reply ACK原pending two，floor3/3/pending0并在第二次重启保持；修复前候选consumer-missing。
- **仍未达到1.0**：仅恢复durable pull/push consumer的自定义JSON子集。ephemeral consumer、dedup、waiting/heartbeat、ack_wait/redelivery timer、rate reservation未恢复；重启后ack_wait重投相位尚未独立验证；绝对Unix毫秒时间/JSON不等于上游filestore/consumer state格式；无fsync/目录同步/断电崩溃与写失败恢复；async File flush、完整File TTL/retention/schedules/marker、复制集群等P0仍缺。不得开始多语言/重构/性能A/B门禁。

## v0.230.0 状态更新：File storage durable pull consumer 恢复（S219）

- **已实现**：在自定义版本1 JSON快照的File stream中新增可选durable pull consumer状态：config/created/filter/next_seq/skip、delivered/ack_floor序列、pending及其绝对投递时间；启动accept前恢复，`$JS.ACK.*`处理完成后persist。S219 official async-nats typed C1（File ORDERS）停止重启后恢复delivered2/2、ack_floor1/1、num_ack_pending1、num_pending1；继续交付three、ACK three并用重启前reply ACK原pending two后floor3/3、pending0，第二次停止重启仍保持；修复前候选consumer-missing。
- **仍未达到1.0**：只恢复durable pull consumer在单节点自定义JSON快照中的子集。ephemeral/push consumer、dedup、waiting/heartbeat、redelivery timer、rate reservation未恢复；绝对unix毫秒时间自定义保存，不等于上游consumer state二进制/元数据格式；无fsync/目录同步/断电崩溃和写失败恢复；async File flush、完整File TTL/retention/schedules/marker、复制集群等P0仍缺。不得开始多语言/重构/性能A/B门禁。

## v0.229.0 状态更新：File storage 记录字节计费对齐（S218）

- **已实现**：新增 storage-aware `js_file_record_size`/`js_storage_record_size`；File 记录按上游 `fileStoreMsgSizeRaw` 计费（无headers=22+subject+payload+8，有headers再+4+hlen），用于 `state.bytes`、File `max_bytes` old 驱逐、discard=new 拒绝与 `/jsz` total bytes；memory stream 公式保持不变。S218 official async-nats typed 验证 File FIT(max_bytes51) 接受跨进程发布并得到 messages1/bytes51/first=last1，重启后bytes51恢复；File SMALL(max_bytes49) 对50B记录返回 code503/err_code10077 `maximum bytes exceeded` 且0消息。修复前参考51/候选37，SMALL被错误接受。
- **仍未达到1.0**：此增量只对齐单节点File计费边界。自定义JSON快照仍非上游filestore block/索引/恢复格式；无fsync/目录同步/断电崩溃和写失败恢复；consumers（含durable）/pending/ackfloor/dedup/计时状态不持久化；async File flush、File完整TTL/retention/schedules/marker执行、复制集群等P0仍缺。不得开始多语言/重构/性能A/B门禁。

## v0.228.0 状态更新：首个File storage持久化子集（S217）

- **已实现**：CREATE允许storage=file；`<store_dir>/jetstream/nats-rs-state-v1.json`自定义版本1 JSON保存File stream的config/messages/headers/timestamps/seqs，API/成功publish后原子tmp+rename，启动accept前恢复。S217 official async-nats typed File ORDERS发布后停止重启，参考/候选恢复File config、messages1、first/last seq1、raw payload。Rust总285、参考差分180/555（raw2+official async-nats178，S40–S217）；fmt/clippy/全量/干净WSL通过。
- **仍未达到1.0且不是上游File parity**：自定义JSON非上游filestore块/索引/恢复格式；无fsync/目录同步/断电崩溃和写失败恢复；consumers（含durable）/pending/ackfloor/dedup/计时状态不持久化；File `state.bytes`实测reference51/candidate37未对齐，S217排除该字段；async File flush、File完整TTL/retention/schedules/marker执行、复制集群等P0仍缺。不得开始多语言/重构/性能A/B门禁。

## 结论

**未达到 1.0 release；不创建 `v1.0.0` 标签或 release，继续 `0.x` 增量版本。**

当前已对齐的是单节点内存子集、受限的 File storage 自定义JSON快照/计费/durable pull+push consumer 恢复子集、v0.412.0 的 WebSocket ws/wss 最小传输子集、v0.414.0 的 Origin 校验与自定义响应头子集、v0.415.0 的 WebSocket 专属认证覆盖/cookie/auth_timeout 子集、v0.416.0 的 permessage-deflate 压缩子集，v0.417.0 的 WebSocket 专属 ping_interval、`/varz` websocket 配置投影与 `/connz` `type:"websocket"` 子集，v0.418.0 的用户/NKey `allowed_connection_types` TCP/WebSocket 连接类型限制，v0.419.0 的 WebSocket 专属 TLS、WSS INFO TLS 字段与 WS host/port 投影，v0.420.0 的 TLS `verify_and_map` 证书 SAN/用户映射，v0.421.0 的 TLS `verify: "optional"` 客户端证书可选校验与 WS INFO tls_verify 全局语义，v0.422.0 的 TLS `pinned_certs` 全局 TCP SPKI SHA256 固定与 WebSocket varz 投影，v0.423.0 的 `allow_non_tls` 明文/TLS 共用 TCP 监听，v0.424.0 的 TLS `handshake_first` auto/fallback 与首包等待，v0.425.0 的 `allow_responses` 动态回复权限，v0.426.0 的 queue-qualified subscribe 权限与投递期队列 deny，v0.427.0 的 TLS `min_version` 协议版本下限，v0.428.0 的 users/simple password/token bcrypt 认证与 token connz `[REDACTED]`，v0.429.0 的 WebSocket `advertise` 配置/启动校验/`/varz` 投影，v0.430.0 的 `max_closed_clients` 关闭连接环形缓冲与 `/connz?state=closed|any|all` 监控子集，v0.431.0 的 `/connz` 排序、`subs=detail` 订阅详情与 user/acc 过滤子集，v0.432.0 的 TLS `cipher_suites` 9 个 AEAD 套件与 Go 偏好排序子集，v0.433.0 的 `max_pending`/slow consumer 检测与真实 `pending_bytes` 子集，v0.434.0 的 `write_deadline`/`Slow Consumer (Write Deadline)` 与 `/varz.write_deadline` 子集，v0.435.0 的 `write_timeout` default/close/retry、批次写超时与 `/varz.write_timeout` 子集（v0.435.1 仅做 allow_responses CI 测试等待窗口稳定化，无生产变化），v0.436.0 的 `/varz.slow_consumer_stats` 分类型统计子集，v0.437.0 的 Connz RTT 与 `sort=rtt` 真实值子集，以及 v0.413.0 的单服务器/单账户 NKey 公钥用户认证子集，而不是 `nats-server v2.15.4` 的可替代实现。已通过官方 Rust `async-nats 0.53.0` 客户端的参考差分（S40–S325、S47–S72，312 个官方客户端 harness）证明已实现路径的协议/监控/状态机/WebSocket 传输/NKey 认证子集行为一致；但多个生产核心能力仍缺失，不能把子集零误差外推为全量 1:1。

## 门槛矩阵

| 能力域 | 当前状态 | 1.0 所需 | 证据/缺口 |
|---|---|---|---|
| Core NATS：TCP/CONNECT/SUB/PUB/HPUB/PING/PONG、队列组、权限、TLS/mTLS、keepalive、资源上限、HTTP health/varz/connz | 部分完成并差分验证 | 完整协议边界、完整慢消费者/写超时策略、全部配置项与错误码 | [README](../README.md)、[verification](verification.md) |
| JetStream Stream | 单节点内存 CREATE/INFO/UPDATE/DELETE/PURGE/GET、限额/dedup/TTL/direct 子集；另有自定义JSON file-stream快照及重启加载子集 | 官方兼容filestore格式/WAL/块/索引、完整重启与崩溃恢复、复制、镜像/source/republish、完整retention/limits/workqueue、压缩/快照 | [verification 未实现范围](verification.md#未实现范围总体目标仍需后续轮次)；v0.393.0起损坏自定义快照拒绝启动 |
| JetStream Consumer | 单节点内存 pull/push 子集；官方 S45–S98 覆盖 ack_wait定时重投、max_deliver=1、delayed NAK、by_start_*、deliver_group、push_bound、headers_only、last_per_subject skip-list/删除/TTL/partial max_ack=1、waiting fetch/batch/num_waiting/no_wait/max_waiting/断连/heartbeat/带心跳溢出、pull/push filter_subjects、action=update ack_wait/max_ack_pending/**filter_subject动态由orders.a改orders.b后重新计入匹配历史pending**等 | 完整pull waiting（精确相位/最终错误/优先级/重投）、ordered consumer、pause/priority/pinned、backoff、queue权重/多组、last_per_subject mixed push/reset/重连/集群、consumer update其余字段/全部不可变字段拒绝校验、复杂filter更新组合、完整floor/delete/update、file/重启/集群 | [nats-rs-client-testing](nats-rs-client-testing.md)、[traceability](traceability.md) |
| KV / Object Store | 内存 KV 基础 put/get/delete/purge/watch/history 子集 | 完整 KV 语义、历史/监听恢复、对象存储、直接读取高级路径 | S20/S23/S25/S28 文档，仍为子集 |
| 持久化 | 自定义version1 JSON原子快照（临时文件写入、sync_all、rename、Unix目录fsync）；包含file stream消息、序列及consumer投影/pending；重启加载；损坏或未知版本拒绝启动 | 官方filestore块/WAL/索引/压缩兼容、真实断电与写失败恢复、配额/加密/平台存储、完整消费者动态状态 | **部分子集，不是官方filestore兼容**；见v0.393.0生产修复及v0.394.0公开启动测试 |
| 集群/拓扑 | 无 routes、gateways、leafnodes、Raft/meta/placement | 与上游兼容的集群、复制、leader 迁移、脑裂/恢复、拓扑监控 | 监控仅空拓扑骨架 |
| 多账户/安全 | 单默认账户 + users/no_auth_user/allow-deny 子集；v0.413.0 新增单账户 NKey 公钥用户认证与 nonce 签名、nkey no_auth_user 子集；v0.418.0 新增用户/NKey `allowed_connection_types` 的 STANDARD/WEBSOCKET 建连限制；v0.420.0 新增 TLS `verify_and_map` email/DNS/URI SAN 与 subject 精确映射 users；v0.421.0 新增 `verify: "optional"` 可选客户端证书校验；v0.422.0 新增 TCP TLS `pinned_certs` SPKI SHA256 固定 | JWT/operator/account resolver、creds、NKey 其余身份、bcrypt、完整 LDAP DN/证书多形式映射、verify_cert_and_check_known_urls、证书动态 reload/OCSP、auth callout、proxy_required、MQTT/leaf/in-process 传输、多账户、导入导出/映射 | 部分实现（S48、S53、S55、S56、S57）；其余未实现 |
| 传输 | TCP + TLS 客户端端口子集；v0.412.0 ws/wss WebSocket 最小传输；v0.414.0 Origin/自定义响应头；v0.415.0 WS 专属 authorization/no_auth_user/cookie/auth_timeout（jwt_cookie 拒绝）；v0.416.0 permessage-deflate 无上下文接管压缩；v0.417.0 WS 专属 ping_interval、/varz websocket 对象与 /connz type:"websocket"；v0.419.0 独立 websocket.tls、WSS INFO tls_required/tls_available/WS host-port；v0.421.0 TLS optional verify 与 WS INFO tls_verify 全局语义；v0.422.0 全局 TCP pinned_certs SPKI 固定与 WS varz 投影；v0.423.0 allow_non_tls 明文/TLS 共用 TCP 监听；v0.424.0 handshake_first auto/fallback 与首包等待 | 完整 WebSocket 选项/参数协商/JWT cookie/advertise/ws_connect_urls/leaf WebSocket/websocket.tls.map/WSS 入站 pin 执行/OCSP/PROXY protocol/leaf 等其他 listener TLS First fallback、verify_cert_and_check_known_urls、监控 TLS 字段、MQTT、route/leaf/gateway TLS、高级 TLS、热重载 | 部分实现（S47、S49、S50、S51、S52、S54、S56、S57、S58、S59）；其余未实现 |
| 监控/运维 | healthz/varz/connz/accountz/subsz/jsz 子集，部分状态显式 501 | 完整投影/端点/系统统计/HTTP 认证/HTTPS、lame duck、信号控制、配置热重载 | [verification](verification.md) |
| 性能 | 仅零散 smoke/历史基准记录，未建立 1.0 阈值矩阵 | 完成官方多语言客户端兼容后，按场景做 Rust vs Go A/B 阈值、资源/尾延迟/长稳 | 未进入正式 A/B 阶段 |
| 多语言客户端 | 仅官方 Rust async-nats（+历史 Python/nats-py 辅助子集） | 达到 1.0 后执行 nats-server 生态支持的 Go/Java/.NET/JS/Python 等多语言客户端矩阵 | **按门槛暂不启动**；当前运行不能代表完整客户端兼容 |
| 重构 | 按场景增量整理，局部抽取 helper | 多语言客户端回归通过后集中重构，再全量回归 | **后置阶段，尚未完成** |

## 执行门禁

1. **当前已通过**：按更新约束仅使用当前实体机原生Windows；Rust原生测试 + 官方`async-nats 0.53.0`对官方`nats-server v2.15.4` Windows exe参考差分。本轮未用WSL/Kiri；证据在 `artifacts/verification/v0.411.0/`（历史版本的WSL/Kiri证据仅为历史记录）。
2. **1.0 前置**：补齐持久化、集群、完整 JetStream、完整账户安全/传输/配置与监控等 P0 能力，并用官方参考差分覆盖核心业务场景；在此之前不得把 `0.x` 或局部通过称为 1.0。
3. **达到 1.0 后**：执行多语言官方客户端测试并修复暴露的问题；随后集中重构；之后执行性能 A/B 与各场景阈值，全部有干净可复现证据后再发布 `1.0.0`。
4. 本评估不改变当前每轮的发布流程：保持 `0.x` 版本、代码/文档/标签同步、干净 WSL 验证、推送 GitHub。

## 后续优先项

- P0：file 持久化与重启恢复；集群/复制/路由拓扑；完整 consumer 等待队列（S86–S92、v0.100 408 pending头已覆盖，timeout非0 Pending-Bytes与idle heartbeat Nats-Last-Consumer/Stream已由S119与部分交付后S121官方验证；显式max_request_batch/expires/max_bytes上限由S120官方验证，仍需account limits默认继承、优先级/复杂重投/精确相位/最终错误全状态）/flow control/ordered 语义；consumer过滤pull S94/push S95已覆盖；CONSUMER.UPDATE已有ack_wait S96/push ack_wait S105/max_ack_pending S97/push max_ack_pending S108（且只在max_ack_pending/deliver_subject变化时update后立即push refill）/filter S98/max_deliver S99/headers_only S101/description S103/metadata S104/push deliver_subject S106（已有新interest立即重绑定）/S107（无新interest待后续订阅再绑定）/S110（旧destination仍有interest时拒绝变更code10013；旧interest消失后允许，forceExpirePending立即在新路径重投pending）/**S111（reserved destination拒绝10112）/S112（pull->push模式切换拒绝）/S113（push->pull模式切换拒绝，拒绝后原push仍可用）/S114（deliver_subject切换forceExpirePending跳过已达max_deliver pending并将其标exhausted；num_ack_pending降0、ACK后floor保持）/S115（delayed NAK的已计划redelivery_at也被forceExpirePending立即到期，新路径重投）/S116（push max_ack_pending 2→1保留2个in-flight pending不丢弃，单ACK后仍阻塞，两个ACK后才补投第三）/**S117/S118（pull max_bytes：按subject+ack reply+headers+payload字节限额，直达fetch与跨publish wake等待累计；超出剩余bytes发409 Message Size Exceeds MaxBytes并保留未交付pending；S118 raw官方nats.rs验证409 Nats-Pending-Messages/Bytes头）/S119（等待timeout 408带Pending-Messages5/Bytes130；idle heartbeat改为Nats-Last-Consumer/Last-Stream且无pending头）/S120（pull max_request_batch/max_expires/max_bytes超限409精确描述，等于上限仍有效）/S121（部分交付2条后等待heartbeat带Last-Consumer2/Last-Stream2，后续消息完成batch）/S122（pull consumer update max_batch/max_bytes/max_expires新值立即生效并反映info）/S123（更新省略三者时清零旧上限2/200/500ms；新请求batch4/max_bytes250/expires800ms合法并timeout）/S124（update清除headers_only true→false、description→空、metadata env→无；后续收到完整payload）/S125（pull filter_subjects [orders.a]→[orders.b,orders.c]重算pending并交付新匹配历史）****/S109（push新消息只唤醒filter匹配消费者；非匹配发布静默、filter update不唤醒，新b2信号后交付历史b1+新b2），不可变校验deliver_policy等 S100/max_waiting S102（代码同时校验opt_start_seq/opt_start_time/heartbeat/flow_control但未单独官方验证），仍需保留destination校验全分支/rate等字段/合并元数据细节/复杂filter更新；已耗尽后再增大max_deliver不复活pending；last_per_subject已覆盖初始skip-list/删除/TTL/partial max_ack=1（S84/85/92/93），仍需mixed push/重置/重连/集群。
- P0：nkey/JWT/operator/account、多账户导入导出与权限；WebSocket/MQTT/leaf/gateway。
- P1：完整配置/CLI/热重载/运维监控，补齐显式 501 的状态。
- 随后按上面的 1.0 门禁执行多语言客户端矩阵、重构、性能 A/B，再重新评估。

## P1已修复并关闭（v0.161.0）：push ACK无条件refill信号导致历史游标

- **解决**：对照上游`processAck`的`needSignal`，ACK仅在`max_ack_pending>0 && len(pending)>=max_ack_pending`时调用`signalNewMessages`。候选`js_ack_inner`现计算`ack_needs_signal`（移除pending前、含exhausted分支）并仅饱和时触发`js_push_deliver`；普通ACK不再无谓同步全扫旧filter到EOF。确定性S126已加入通过套件：先发布a并接收/ACK，再发布非匹配b,c，update filter_subjects→b,c，update后150ms静默；新publish d后参考与候选均交付历史b,c与新d，3 normalized events PASS。原先并发交错探索草案仍保留作时序背景，不作为通过测试。

- **push `filter_subjects` 多值更新后的历史游标仍与参考不一致**：开发中起草S126（未提交/未计通过）流程：push初始`filter_subjects=["orders.a"]`，订阅deliver subject后依次发布orders.a(a)、orders.b(b)、orders.c(c)（各间隔150ms），只交付a并ACK；update为`["orders.b","orders.c"]`，150ms内无即时交付；再发布orders.c(d)。参考新信号后交付`c,d`，更新后监控`num_pending=1`；候选仅交付`d`且更新后`num_pending=0`。说明候选push维护/历史游标跳过b,c的范围与参考不同；参考为何保留c而跳过b尚未定位到上游精确分支。该草案未加入tests，不影响v0.132通过计数；在修复并加入确定性官方差分前，不得声称push filter更新全量1:1。
- **后续步骤**：最小确定性复现→定位上游sseq/游标与signal关系→修正候选scan而不破坏S109 filter静默语义→审查维护ticker是否提前跳过非匹配消息→添加S126参考差分→全量/干净验证。
- **v0.132后续定位（仍未修复）**：静态对照上游`memstore.LoadNextMsg`/`LoadNextMsgMulti`确认EOF会返回`LastSeq`，`getNextMsg`随后把`o.sseq`推到`LastSeq+1`。候选ACK路径`js_ack_inner`无条件调用`js_push_deliver`，因此在旧filter [orders.a]下ACK a时，若历史b,c已在流中，会从next_seq2扫描EOF并将游标推到4，跳过b,c；这解释候选更新后pending0/仅交付d。参考仅跳过b并保留c(next_seq3)，说明参考的ACK/refill信号调度并非候选这样的一次同步全扫，或另有上游分支限制扫描范围；精确分支仍未确定。下一步应优先检查ACK是否应条件性signalNewMessages、以及LoadNextMsgMulti单/多filter EOF行为对游标的差别，并用无ACK/单filter/多filter三组最小差分隔离，不得仅按观察结果硬编码跳过顺序。

## 本轮实施规划与步骤清单（v0.124.0）

### 已定位差异

- pull `CONSUMER.MSG.NEXT` 的 `max_bytes` 此前未解析，只有 `batch` 限制；参考按每条消息的 subject + ack reply + headers + payload 扣减请求预算。
- 等待者仅保存 remaining messages，没有 remaining bytes；跨 publish wake 的预算无法累计。
- 参考在下一消息超出剩余字节时发送 `409 Message Size Exceeds MaxBytes`，带剩余消息数与字节数，且不消费该消息；旧实现会继续交付到 batch。

### 已完成步骤

1. 在 `JsPullWaiter` 增加 remaining_bytes，并让 timeout/heartbeat 头携带实际字节。
2. `js_consumer_next` 解析 max_bytes，对 redelivery 与新消息按实际交付内容计算大小并在修改 pending/next_seq/skip_list 前做额度判断。
3. 发送 409 Message Size Exceeds MaxBytes / Batch Completed；跨等待唤醒扣减交付字节并清理完成/超限等待者。
4. 新增 S117 typed official nats.rs fetch 与 S118 raw official nats.rs waiting 请求；共 4 normalized events，与 nats-server v2.15.4 一致。
5. 全量 Rust/clippy/fmt/参考差分与干净 WSL 验证；版本、tag、文档与 GitHub 同步。

### 后续差异（未完成）

1. timeout/idle heartbeat头由S119验证；显式max_request_*上限由S120验证；仍待补account limits默认继承、priority/pinned 请求。
2. pull↔push/consumer 保留 destination 剩余校验分支、rate/sample 等字段、复杂 metadata/filter。
3. file 持久化/重启、cluster/replication/routing、完整安全与协议范围等 P0。
4. 仅在到达 1.0 后启动多语言矩阵、集中重构、性能 A/B。

## v0.161.0 评估后的实现清单（仅规划，以下业务行为尚未完成）

### 1. rate_limit 实际令牌桶（最高优先）
- 上游依据：consumer.mu保护setRateLimit把rate_limit_bps按bits/8转bytes/s，burst取max_msg_size或服务器MaxPayload；交付前Reserve满足后延迟发送，更新limit保留已有tokens。
- 候选当前仅info/监控传播且拒绝pull设置；没有rlimit状态/延迟队列。不能把S130当限速完成。
- 计划：JsConsumer增加limit/tokens/last_refill或next_ready；交付候选先检查令牌；不足时不消费并安排下一次可发送时刻；维护ticker唤醒；update保留bucket；测试低bps的相邻交付时间/突发、update升降、0清除、pull拒绝与S108 ACK refill回归。

### 2. sample_frequency 行为
- 先对照上游sampleAck/ack metric采样条件，确定候选监控是否暴露相同采样字段；加入确定性测试前不得标完成。

### 3. inactive_threshold 删除
- 对照ephemeral inactive deletion timer/advisory及durable豁免；候选当前仅存配置无定时删除。需ticker检测last_active/inactive threshold并删除、清理waiting绑定点；官方差分覆盖活跃延长、到期删除、推送断连和durable保留。

### 4. account/JetStream默认limits与priority/pin
- account/stream limits默认request继承、priority groups/pinned客户端、pause、flow-control stalled与集群属于更大P0；保持未完成声明。
### v0.161.0 状态更新：基础 rate limit 令牌桶已开始实现

- 已实现：push 新消息交付前补充 tokens（rate_limit_bps/8 字节/秒），burst=stream.max_msg_size 或 1MiB；不足时本轮不交付，ticker 每 10ms 重试；S138 官方 4000bps/max_msg_size70 两条消息的时间间隔至少45ms及最终状态通过。
- 仍未实现/未验证：既有 pending redelivery 限速、update 时 tokens/burst 精确上游语义、极低速率长期调度、其它消费模式和性能边界。不能把基础 S138 扩写为完整限速模块完成。
### v0.161.0 后续探测：rate_limit 清零不会撤销已发生的旧速率等待

- 运行扩展 S141 探测：rate4000bps 降1000bps 后再发布第三条，并在其待交付期间 update rate_limit=0。官方参考约319ms后才释放第三条，表现为此前已 Reserve 的旧速率延迟仍完成；候选现行10ms ticker 清限速后立即释放，行为可能不一致。
- 该扩展断言未通过（候选/参考的具体分支需继续隔离），已撤销未提交测试扩展；S141 通过的仍在库基线仅证明旧速率tokens结算与降速，不证明清零取消已调度等待。正式实现前需按上游 rate.Limiter Reserve 语义保存 next_ready/debt 或取消策略并做官方差分。
### v0.161.0 状态更新：清零保留已经发生的旧速率等待

- 修复：JsConsumer记录rate_wait_until；rate_limit>0时tokens不足计算首条被阻塞消息的预计ready时刻并保存；清为0时保留该等待，ticker仍唤醒即使配置速率0，待到期才清除并交付。非零更新会清除旧等待按新速率重算。
- 官方S141扩展现覆盖第三条c：降速1000bps后发布时旧速率需约300ms，期间update rate_limit=0仍须等待约300-320ms才交付；参考与候选归一化监控及最终delivered3/3 floor3/3 ackpending0通过。仍仅验证该降速后清零组合；升速/其它burst重算、Reserve debt在复杂更新下的完整上游语义仍待覆盖。
### v0.161.0 后续：rate 提升与已等待交付存在上游异步竞态

- 探测流程：R12 rate1000bps，首条交付后30ms发布第二条并进入约300ms等待；再等50ms update为8000bps，目标观察第二条是否加速。
- 两次探测参考分别观察到约90ms与284.6ms，说明上游update setRateLimit经goroutine异步执行，与已Reserve的sleep发生竞态；不能用固定阈值建立确定性加速/不加速断言。候选当前sync更新可能稳定加速，但本轮无法以该不稳定场景宣称1:1或提交测试；S142探测已撤销，未计入基线。
- 后续需用可控时钟或可观测同步点（例如等待限速配置/监控生效并证明旧Reserve状态）隔离竞态，再实现精确Reserve/debt模型。该探测不构成新增通过。
### v0.161.0 更正：rate 提升保留已等待 Reserve 是确定性差异

- 前一节把参考的90ms/284.6ms归因异步竞态不准确：测试依次调用参考再候选，第一次失败发生在候选（参考已通过>=180），第二次把断言改为<150后失败发生在参考（约284.6ms）；两次结果实际一致且可复现。
- 真实差异：rate_limit升速不会加速已经进入旧速率等待/Reserve的消息。候选此前非零更新清rate_wait_until导致提前到约90ms；v0.153改为任何rate更新都保留已有rate_wait_until，到期后再按更新后的tokens处理。S142参考与候选均>=180ms（约284ms）并监控一致。降速/清零已有S141覆盖；等待期间burst变化等另行覆盖前仍保持未完成声明。
### v0.161.0：逐消息 reservation/debt 状态模型（继续完整1:1，不采纳缩小范围）

- 用户明确选择继续完整1:1。rate 限速扩展为单条在下游等待的显式 reservation：rate_reserved_kind(0重投/1新交付)、rate_reserved_seq、负 tokens debt、rate_wait_until。Reserve时立即从tokens扣完整消息字节使debt可为负；到期只放行匹配seq/kind，不重复扣费；随后下一消息可立即建立新的reservation，形成顺序逐消息Reserve/debt。
- 该模型对应当前单交付循环一次只挂起一条的语义，不预先把全部消息排成VecDeque；S138三条 pacing、S141降速/清零、S142升速保留等待、S143启用全部通过。仍需官方差分补：burst改变对既有reservation、更多消息/极低速率、ACK唤醒与reservation交互、服务器实际Reserve顺序与我们的单挂起近似在高并发下的差异。

## v0.162.0 状态更新：已选定 reservation 在 ACK/NAK 期间保持交付优先

- **上游依据**：`nats-server v2.15.4 server/consumer.go` 的交付循环（约 5585–5749 行）通过 `getNextMsg` 选定消息并计算 `ackReply/sz`，然后调用 `o.rlimit.ReserveN(now, sz)`；有 `delay>0` 时在同一 goroutine 的 `select { case <-qch: ... case <-time.After(delay): }` 中等待。ACK/NAK 回调只更新 pending/redelivery queue；它们不会替换正在等待的消息。到期后该循环直接 `deliverMsg` 选定的消息，再继续取下一消息。因此等待期间新变为 due 的低序号 redelivery 不能越过已经预留的新消息；一个已先选定的高序号 redelivery 也先于后到的低序号 NAK 重投。
- **修复前证据**：S147 在候选上确定性失败：1000bps/burst70，`a` 交付后发 `b` 并等待 reservation，30ms 后 NAK(`a`)；参考下一交付是 `b`，候选下一交付却为 `a`，failed assertion `left:[97] right:[98]`。原因是候选 ticker 唤醒时重新按 `BTreeMap` 组合 `due_redeliveries` 再决定 reservation，错误地让后到重投抢占，并重新扣一次 `b` 的 debt。
- **修复**：`js_push_deliver` 在 reservation 到期时恢复已选消息的顺序。`rate_reserved_kind=1`（新交付）从当前 `messages` 中取出预留 seq，先处理其它候选，随后插回 `messages` 首位交付；`kind=0`（redelivery）在 `due_redeliveries` 中定位预留 seq并轮转到首位。两者均沿用此前已扣的 tokens/debt，不在恢复时二次扣费；随后仍用同一 bucket 为下一条建立 reservation。
- **官方差分**：S147 `a,b,a(redelivery)`、S148 等待中 ACK 不取消/提前释放 `b`约400ms调度（`a,b`）、S149先 NAK(`b`) 后 NAK(`a`) 仍 `a,b,b(redelivery),a(redelivery)`；参考与候选各1 normalized event一致，最终状态分别为3/2、2/2、4/2 delivered，floor一致且ackpending0。Rust总 **217**、参考差分 **112/487**。
- **边界/下一步**：以上只覆盖单节点内存 push consumer、单挂起 reservation 与 ACK/NAK 交互。等待期间 TERM/ACK 掉已预留消息、consumer 删除/pause、配置在等待中变更、极低 bps 长期调度、多消费者 bucket 等仍需差分；`sample_frequency`、account/JetStream默认limits、file持久化、cluster等P0未完成，**1.0仍未达到**；多语言客户端、集中重构、性能A/B仍后置。

## v0.163.0 状态更新：等待 reservation 的已选 redelivery 跨越原交付 ACK

- **上游依据**：`consumer.go` 的 `getNextMsg`（约5120–5232行）在 redelivery 分支先 `incDeliveryCount(seq)` 并返回 `pmsg, dc`；交付循环随后计算 `ackReply`、`sz`，再 `ReserveN` 并 `time.After(delay)`。等待期间 ACK 原交付删除 `o.pending`/`o.rdc`，但不会触碰本地已选 `pmsg`。到期 `deliverMsg` 仍执行 `dseq:=o.dseq; o.dseq++`、`updateDelivered`、`trackPending`；`trackPending` 在 consumer pending map 重建 `Pending`，而 `consumerMemStore.UpdateDelivered`（约2920–2984行）对已投递过的 stream seq 只更新已有 store pending，不会重建被 ACK 删除的 store pending。随后 ACK dseq2 调用 `memStore.UpdateAcks`（约2986–3065行）时因 store pending 为空返回 `ErrStoreMsgNotFound`，可见 ack_floor 维持1/1；leader `NumRedelivered=len(o.rdc)=0`。
- **修复前证据**：S150 在候选上确定性超时：`R20` rate1000bps/burst70，`a` 首交 dseq1 后立即 NAK（约320ms reservation），30ms 后 ACK 原 dseq1；参考收到重投 dseq2，候选未收到任何第二回合。
- **修复**：`JsConsumer.rate_reserved_deliveries` 保存已选redelivery预期delivery次数；`js_push_deliver` 发现 kind=0 reservation等待但 `due_redeliveries` 无该seq时，从stream取回已选消息并排入due首位，避免“messages/due为空”提前返回。实际投递若发现snapshot pending已不在，建立`JsPending{store_pending:false}`记录（dseq2），后续ACK跳过`js_recompute_ack_floor`且监控`num_redelivered`不计该consumer-only pending；正常投递/重投保持`store_pending:true`。
- **官方差分**：S150最后ACK后参考/候选均delivered2/1、ack_floor1/1、num_ack_pending0、num_redelivered0、num_pending0，1 normalized event PASS。Rust总 **218**、参考差分 **113/488**（raw2+official async-nats111，S40–S150）。
- **边界/下一步**：仅覆盖单节点内存push的这一ACK组合；TERM/WPI/stream删除已选消息、config更新/consumer删除、极低速长期调度、多消费者bucket仍未差分；sample_frequency、account/JetStream limits、file持久化、集群等P0未完成，**1.0仍未达到**；多语言客户端、集中重构、性能A/B仍后置。

## v0.164.0 状态更新：已选 reservation pmsg 快照跨越 STREAM.MSG.DELETE

- **上游依据**：`consumer.go`交付循环先`getNextMsg`返回`pmsg`，再`ReserveN`与`time.After(delay)`；`stream.go deleteMsg`（约3287–3301行）只调用store `RemoveMsg`并清理pre-acks，不持有/撤销交付协程本地`pmsg`。`consumer.go decStreamPending`（约7211–7240行）对仍pending的seq异步走scoped `processTerm`（等价显式ACK，抑制重投但不影响已选pmsg）。`memstore.go removeMsg/updateFirstSeq`（约2317–2346、2423–2485行）删除消息并维护FirstSeq/FirstTime（删空时FirstSeq=LastSeq+1、FirstTime=zero）与Msgs/Bytes/deleted map。
- **修复前证据**：S151（已选重投）与S152（已选新消息）均在候选上确定性超时：删除stored message后候选唤醒只查`stream.messages`，找不到已选seq；`messages/due`均为空时更在wait处理前提前return。参考仍按旧reservation约320ms到期投递删除前已选pmsg。
- **修复**：`JsConsumer.rate_reserved_message: Option<JsMessage>`在kind=0/1 reservation创建时保存已选消息快照；到期时新交付优先取回快照并移除stream中同seq候选；重投在due缺失时用快照补入首位；`has_reserved_selection`避免空messages/due提前返回。`STREAM.MSG.DELETE` handler按`updateFirstSeq`更新first_seq/first_ts，对持有pending的consumer scoped terminate（store_pending时重算floor，更新ack_last_active），但保留已选完整reservation快照与debt/tokens。
- **官方差分**：S151删除仅消息的已选重投：修复后参考/候选均收到dseq2 a，最终consumer delivered2/1、floor1/1、ackpending0、redelivered0、pending0；stream messages0、bytes0、first_seq2、last_seq1、无num_deleted/num_subjects，1 event PASS。S152删除已选新消息b：修复后参考/候选均收到b，双ACK后consumer delivered2/2、floor2/2、ackpending0、redelivered0、pending0；stream messages1、bytes25、first_seq1、last_seq2、num_deleted1、num_subjects1，1 event PASS。Rust总 **220**、参考差分 **115/490**（raw2+official async-nats113，S40–S152）。
- **边界/下一步**：仅覆盖STREAM.MSG.DELETE直接删除已选seq的两种reservation，其它驱逐路径（TTL/max_msgs/max_bytes/purge）、TERM/WPI、多consumer共享同stream删除、pause/config更新等仍未覆盖；sample_frequency、account/JetStream limits、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.165.0 状态更新：全量 STREAM.PURGE 收束 consumer pending 与 ack floor

- **上游依据**：`stream.go purgeLocked`（约3201–3277行）`store.Purge/PurgeEx`后对每个consumer调用`consumer.purge(start,lseq,isWider)`；全量无filter时 start=新FirstSeq=旧LastSeq+1。`consumer.go purge`（约6800–6883行）：`o.sseq=max(o.sseq,sseq)`；`o.asflr=max(o.asflr,sseq-1)`；删除`pending seq<=asflr`并`delete(rdc)`、`updateAcks`；pending空时`adflr=dseq-1, asflr=sseq-1`。`updateAcks`更新`o.lat`，故`ack_floor.last_active`出现。
- **修复前证据**：S153候选与参考归一化差异4处：`ack_floor.consumer_seq`参考1候选0；`ack_floor.stream_seq`参考1候选0；`ack_floor.last_active`参考有候选无；`num_ack_pending`参考0候选1。候选purge仅删stream.messages和更新first_seq/first_ts，未触及consumer。
- **修复**：在`STREAM.PURGE` handler记录`full_purge = filter/seq/keep均缺省`；删除消息并更新stream state后，全量分支对每个consumer `next_seq=max(next_seq,new_first_seq)`；retain仅保留`stream_seq>new_first_seq-1`的pending；pending空时设`ack_floor_consumer_seq=delivered_consumer_seq`、`ack_floor_stream_seq=new_first_seq-1`（否则重算）；若原pending非空，写`ack_last_active`。非全量分支仍沿用旧行为，尚不对应上游过滤/seq/keep复杂consumer语义。
- **官方差分**：S153 `R23`首交`a`未ACK，`stream.purge().await`后参考/候选：delivered1/1、ack_floor1/1且带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages0、bytes0、first_seq2、last_seq1，1 normalized event PASS。Rust总 **221**、参考差分 **116/491**（raw2+official async-nats114，S40–S153）。
- **边界/下一步**：仅覆盖无filter/seq/keep全量purge且单一push consumer；过滤/seq/keep purge的isWider/isEqualOrSubset/partial pending路径、TTL/limits驱逐、多consumer、pull waiting、reservation活跃时purge仍未验证/实现；sample_frequency、account/JetStream limits、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.166.0 状态更新：filtered STREAM.PURGE 的 consumer.purge 部分对齐

- **上游依据**：`stream.go purgeLocked` 约3236–3275行：filtered purge 根据consumer filter与purge subject关系决定 `doPurge/isWider/start`；无剩余匹配时FilteredState.First=0，`consumer.purge` 对`sseq==0 && !isWider`改`sseq=slseq+1`。`consumer.go purge`约6800–6883行更新`sseq/asflr`，删除`seq<=asflr`pending及`isWider`下store已不存在的pending，pending空设`adflr=dseq-1/asflr=sseq-1`，finally `writeStoreState`使Delivered.Stream为`o.sseq-1`。
- **S154先失败后修复**：push R24 filter`orders.>`，发布并交付`orders.a`(1)/`orders.b`(2)后pending2；`stream.purge().filter("orders.a")`只删seq1。修复前候选floor0/0无last_active、ackpending2；参考floor1/1带last_active、ackpending1。修复后参考/候选：delivered2/2、ack_floor1/1、ack_last_active有、num_ack_pending1（保留seq2）、num_redelivered0、num_pending0；stream messages1、bytes25、first_seq2、last_seq2、num_subjects1，1 normalized event。
- **S155先失败后修复**：push R25精确filter`orders.a`，发布`orders.a`(1)/`orders.b`(2)，仅交付a；purge filter`orders.a`。第一版修复后仍差异：参考delivered.stream_seq2，候选1。原因是上游`o.sseq`推进到无剩余匹配的start=`slseq+1=3`，`writeStoreState`把store Delivered.Stream写为2。补齐`delivered_stream_seq=max(delivered_stream_seq,next_seq-1)`后参考/候选：delivered consumer1/stream2、ack_floor1/2（带last_active）、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes25、first_seq2、last_seq2、num_subjects1，1 normalized event。
- **实现**：非全量purge handler按`filter_covers`及`subject_matches_filter`判定每个consumer的do_purge/is_wider/start；推进next_seq、delivered_stream_seq、asflr；删除floor内pending、推进adflr；is_wider且store无该seq时移除pending；pending空时收束floor；有移除时写ack_last_active。官方证据仅S154/S155的literal filter组合；通配filter、多filter混合、seq/keep、isWider缺失pending等尚未独立验证。
- **计数**：Rust总 **223**、参考差分 **118/493**（raw2+official async-nats116，S40–S155）；fmt/clippy/全量回归/干净WSL通过；TTL/限量驱逐、极低速bps、sample_frequency、account/JetStream limits、file持久化、集群等P0未完成，**1.0仍未达到**；多语言/重构/性能A/B仍后置。

## v0.167.0 状态更新：存储删除消息通知consumer终结pending（S156 max_msgs）

- **上游依据**：`stream.go storeUpdates`约5674–5709行及storage remove callback（约5642–5656行）：memstore删除消息（包括max_msgs/max_bytes/TTL等）触发`stream.removeMsg`→`storeUpdates(md=-1,seq,subj)`，随后对匹配subject的consumer调用`decStreamPending(seq,subj)`（约7211–7240行）；若该seq在consumer pending中，异步`processTerm`按scoped explicit ACK删除pending并更新floor/ack活动时间。
- **修复前证据**：S156候选与参考3处差异：`ack_floor.consumer_seq`参考2候选0；`ack_floor.stream_seq`参考2候选0；`num_ack_pending`参考0候选1。候选evict a后仍保留a的pending；ACK b后pending只剩悬挂a，floor无法推进。
- **修复**：新增`js_terminate_pending_for_removed_message(stream,seq,subject)`，遍历consumer，仅在`js_subject_matches_filters(subject,filter_subjects)`时移除pending[seq]；`store_pending`为真重算floor，写`ack_last_active`。接入`max_msgs`淘汰最旧、`max_bytes`淘汰最旧、TTL过期删除；不清除`rate_reserved_message`快照/debt。
- **官方差分**：S156 `max_msgs=1 discard old`，发布a后push R26收到a不ACK；发b驱逐a并交付b，ACK b后参考/候选：delivered2/2、ack_floor2/2带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes25、first_seq2、last_seq2、num_subjects1，1 normalized event PASS。Rust总 **224**、参考差分 **119/494**（raw2+official async-nats117，S40–S156）。
- **边界**：只有max_msgs旧驱逐场景获官方证据；TTL、max_bytes、max_msgs_per_subject等驱逐路径虽调用同一helper但未单独官方验证；通配/seq/keep purge、极低速bps、sample_frequency、limits、持久化、集群等P0未完成，**1.0仍未达到**。

## v0.168.0 状态更新：max_bytes驱逐独立验证与`/jsz reserved_memory`汇总

- **上游依据**：`jetstream.go reserveStreamResources`（约2830–2848行）：`cfg.MaxBytes>0`时memory stream累加`js.memReserved += cfg.MaxBytes`，file stream累加`js.storeReserved`；`JetStreamStats.ReservedMemory`报告`js.memReserved`（约2746行），账户stats由`reservedStorage`/`jsa.reservedStorage`报告。候选`jsz`顶层及API ACCOUNT.INFO的reserved_*此前硬编码0。
- **S157与差异**：memory stream ORDERS `max_bytes=25`（orders.a/b各25），a交付后pending未ACK，发b驱逐a并交付b，ACK b后consumer状态已与参考一致，唯一normalized差异为顶层`reserved_memory`参考25候选0。修复后S157通过：R27 delivered2/2、ack_floor2/2带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1/bytes25/first_seq2/last_seq2/num_subjects1、无num_deleted；顶层reserved_memory25、reserved_storage0，1 event PASS。该测试同时为max_bytes旧驱逐调用`js_terminate_pending_for_removed_message`提供独立官方证据。
- **修复**：新增`js_reserved_bytes(streams)`，对每流`max_bytes>0`按storage（默认memory）饱和汇总memory/storage；`/jsz`顶层与JetStream API ACCOUNT.INFO的reserved_memory/reserved_storage使用该值。仅`/jsz`顶层reserved_memory经S157官方验证；ACCOUNT.INFO和file reserved_storage尚无官方差分；TTL驱逐未单独验证。
- **计数**：Rust总 **225**、参考差分 **120/495**（raw2+official async-nats118，S40–S157）；fmt/clippy/全量回归/干净WSL通过；TTL驱逐独立差分、通配/seq/keep purge、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.169.0 状态更新：TTL过期驱逐pending独立官方验证（S158）

- **上游语义**：store删除TTL过期消息触发`storeUpdates`→`decStreamPending`→scoped `processTerm`，与S156/S157同一consumer pending终结路径；候选v0.167.0已将`js_expire_stream`接入`js_terminate_pending_for_removed_message`，本轮无需服务端改动。
- **S158**：memory stream ORDERS `max_age=500ms`，发布`orders.a`后push R28收到a不ACK；等待850ms、调用官方`get_stream`刷新stream info（候选API处理开头触发js_expire_stream），等待80ms后观察`/jsz?consumers=1`。参考/候选一致：R28 delivered1/1、ack_floor1/1带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages0、bytes0、first_seq2、last_seq1、无num_subjects/num_deleted；顶层reserved_memory/storage0，1 normalized event PASS。
- **计数与边界**：Rust总 **226**、参考差分 **121/496**（raw2+official async-nats119，S40–S158）；该测试覆盖TTL过期后由API刷新触发的清理，不覆盖后台精确实时清理、续TTL/update max_age、其它TTL相位等。通配/seq/keep purge、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.170.0 状态更新：ACCOUNT.INFO typed契约与请求统计（S159）

- **上游依据**：`jetstream_api.go JSApiAccountInfoResponse`嵌入`JetStreamAccountStats`，`jetstream.go JetStreamAccountStats`包含memory/storage/reserved_memory/reserved_storage/streams/consumers/limits/api（JetStreamAPIStats level,total,errors,inflight）。官方async-nats `Account`要求`api`（Requests.total/errors）；候选响应已有`api`但total/errors硬编码0。
- **S159先失败后修复**：官方typed`jetstream.query_account().await`在两进程均成功解析；参考Account memory0/storage0/reserved_memory25/reserved_storage0/streams1/consumers0/requests total1 errors0；候选除requests.total0外均一致。修复后ACCOUNT.INFO api使用`state.js_api_total/js_api_errors`，参考/候选typed Account与选定JSON字段完全一致，1 normalized event PASS。该测试也为此前仅S157覆盖的reserved_memory提供官方typed客户端解析证据。
- **边界**：仅验证单个memory stream max_bytes25、成功路径、当前客户端可反序列化字段；file reserved_storage、account info错误响应、tiers、inflight等未单独验证。Rust总 **227**、参考差分 **122/497**（raw2+official async-nats120，S40–S159）；fmt/clippy/全量回归/干净WSL通过；通配/seq/keep purge、极低速bps、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.171.0 状态更新：max_msgs_per_subject与rollup删除的pending通知（S160）

- **上游依据**：memory store删除超限/rollup消息仍触发storage remove callback→`storeUpdates`→`decStreamPending`→scoped processTerm；候选helper v0.167已覆盖max_msgs/max_bytes/TTL，但`js_store_message`的rollup `retain`和max_msgs_per_subject手动remove未调用helper。
- **S160先失败后修复**：memory stream ORDERS `max_msgs_per_subject=1`，发orders.a a1 seq1后push R29 explicit/ackwait30收到a1不ACK；发同subject a2 seq2触发a1驱逐并交付a2，ACK a2后参考/候选差异为ack_floor参考2/2候选0/0、num_ack_pending参考0候选1。
- **修复**：rollup path收集`(seq,subject)`逐个remove并调用helper；max_msgs_per_subject淘汰oldest后调用helper。修复后参考/候选R29 delivered2/2、ack_floor2/2带last_active、ackpending0、redelivered0、pending0；stream messages1、bytes26、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event PASS。rollup路径未单独官方验证。
- **计数**：Rust总 **228**、参考差分 **123/498**（raw2+official async-nats121，S40–S160）；fmt/clippy/全量回归/干净WSL通过；rollup独立差分、通配/seq/keep purge、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.172.0 状态更新：rollup删除路径独立官方验证（S161）

- **上游路径**：`allow_rollup_hdrs=true`时带`Nats-Rollup: sub`的publish先删除同subject已有消息（触发storage remove callback→decStreamPending），再存储新消息。候选v0.171.0已让rollup path收集`(seq,subject)`逐个remove并调用`js_terminate_pending_for_removed_message`，本轮仅加独立官方差分。
- **S161**：memory stream ORDERS allow_rollup true，发orders.a old1 seq1后push R30收到old1不ACK；官方`publish_with_headers`发送`Nats-Rollup: sub`的新orders.a rolled seq2。参考/候选一致：old1 pending终结、rolled交付；ACK rolled后R30 delivered2/2、ack_floor2/2带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes60（含rollup header）、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory60/bytes60，1 normalized event PASS。
- **计数与边界**：Rust总 **229**、参考差分 **124/499**（raw2+official async-nats122，S40–S161）；仅覆盖`Nats-Rollup: sub`单subject路径；all/keep等rollup选项、通配/seq/keep purge、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.173.0 状态更新：filtered purge多pending与中间删除扩展验证（S162）

- **覆盖目的**：v0.166.0新增非全量purge `is_wider`分支后仅S154/S155两个literal filter场景。S162扩展到4条已交付pending（orders.a a1 seq1、orders.b b1 seq2、orders.a a2 seq3、orders.b b2 seq4）与中间删除seq3，验证wider保留未删pending与floor语义。
- **S162**：push R31 filter orders.* 收到4条且不ACK；`stream.purge().filter("orders.a")`删除seq1/3。参考/候选一致：R31 delivered4/4、ack_floor1/1带last_active（删除中间seq3不推进floor）、num_ack_pending2、num_redelivered0、num_pending0；stream messages2、bytes52、first_seq2、last_seq4、num_deleted1、num_subjects1；顶层memory52/bytes52，1 normalized event PASS。本轮无服务端代码改动。
- **计数与边界**：Rust总 **230**、参考差分 **125/500**（raw2+official async-nats123，S40–S162）；通配purge subject、多filter混合、seq/keep purge、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.174.0 状态更新：实现`Nats-Rollup: all`（S163）

- **上游依据**：`stream.go processJetStreamMsgWithRollup`（约7635–7654行）：rollupSub→purgeLocked(Subject=current subject,Keep)；rollupAll→purgeLocked(Keep:0 no subject)，即全流purge收束consumer后再存新消息。
- **修复前证据**：S163 `allow_rollup_hdrs=true`，发orders.a olda(1)、orders.b oldb(2)，push R32收到两条不ACK；publish orders.c allnew(3)带`Nats-Rollup: all`。候选与参考差异：memory/bytes116 vs60、messages3 vs1、first_seq1 vs3、num_subjects3 vs1、ack_floor0/0 vs3/3、num_ack_pending2 vs0。候选仅处理`sub`，忽略`all`。
- **修复**：抽出`js_purge_all_consumers(stream,new_first_seq)`（v0.165全量purge分支共用）；`js_store_message`检测rollup all时先clear messages、first_seq=last_seq+1、first_ts=None、调用helper，随后正常存新消息。修复后参考/候选R32 delivered3/3、ack_floor3/3带last_active、ackpending0、redelivered0、pending0；stream messages1、bytes60、first_seq3、last_seq3、num_subjects1、无num_deleted；顶层memory60/bytes60，1 normalized event PASS。
- **边界/计数**：rollup keep与非法header值错误响应未实现/未验证；Rust总 **231**、参考差分 **126/501**（raw2+official async-nats124，S40–S163）；fmt/clippy/全量回归/干净WSL通过；通配/seq/keep purge、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.175.0 状态更新：非法Nats-Rollup header校验（S164）

- **上游依据**：`stream.go processJetStreamMsg`约7162–7191行：allowRollupPurge=false时返回`rollup not permitted`；否则switch仅接受`sub`/`all`，默认`rollup value invalid: %q`；错误通过publish ack JSON（code500,err_code10111）返回且不存储。
- **S164先失败后修复**：official async-nats publish_with_headers向allow_rollup=true stream发`Nats-Rollup: bogus` bad。参考typed错误`code500/ErrorCode(10111)/description rollup value invalid: "bogus"`，bad未存储，后续合法ok是seq1唯一消息。候选错误返回PublishAck并存入bogus（seq1），后续ok成seq2：messages2/bytes85/last_seq2。
- **修复**：`publish_client_message`发布预校验读取stream allow_rollup_hdrs/deny_purge；对非空Nats-Rollup header按上述规则返回500/10111错误ack并return，不调用store；js_store_message的sub/all匹配改为精确大小写敏感。修复后参考/候选typed错误完全一致，stream messages1/bytes26/first_seq1/last_seq1/num_subjects1，1 normalized event PASS。`rollup not permitted`分支实现但未单独官方验证；rollup keep仍未实现。
- **计数**：Rust总 **232**、参考差分 **127/502**（raw2+official async-nats125，S40–S164）；fmt/clippy/全量回归/干净WSL通过；通配/seq/keep purge、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.176.0 状态更新：rollup not permitted独立验证（S165）

- **覆盖分支**：v0.175.0发布预校验`!allow_rollup || deny_purge`→500/10111 `rollup not permitted`。S165使用默认allow_rollup=false stream，官方async-nats publish_with_headers发送`Nats-Rollup: sub` payload bad；参考/候选typed错误一致且bad不存，后续合法ok是唯一消息(messages1/bytes26/first_seq1/last_seq1/num_subjects1)，1 normalized event PASS。本轮无服务端代码修改。
- **边界/计数**：deny_purge=true分支未单独验证；rollup keep仍未实现。Rust总 **233**、参考差分 **128/503**（raw2+official async-nats126，S40–S165）；fmt/clippy/全量回归/干净WSL通过；通配/seq/keep purge、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.177.0 状态更新：stream配置deny_purge与allow_rollup互斥（S166）

- **上游依据**：`stream.go checkStreamCfg`约2076–2078行：`DenyPurge && AllowRollup`→`NewJSStreamInvalidConfigError("roll-ups require the purge permission")`，API code500 err_code10052。候选js_parse_create未校验冲突。
- **S166先失败后修复**：official async-nats create_stream memory ORDERS allow_rollup=true deny_purge=true。参考typed错误`Error { kind: JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("roll-ups require the purge permission") }), source: None }`且未创建；候选意外返回Ok。随后合法创建VALID(allow_rollup=true,deny_purge=false,storage Memory)成功。
- **修复**：`js_parse_create`补齐默认值后增加`deny_purge==true && allow_rollup_hdrs==true`校验，返回code500/10052 `roll-ups require the purge permission`。修复后参考/候选typed错误完全一致，VALID stream info allow_rollup true/deny_purge false/storage Memory，1 normalized event PASS。仅CREATE验证，UPDATE同冲突校验尚未实现/验证。
- **计数**：Rust总 **234**、参考差分 **129/504**（raw2+official async-nats127，S40–S166）；fmt/clippy/全量回归/干净WSL通过；rollup keep、通配/seq/keep purge、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.178.0 状态更新：STREAM.UPDATE的rollup/deny_purge互斥校验（S167）

- **上游依据**：checkStreamCfg用于create/update，DenyPurge&&AllowRollup→code500/err_code10052 `roll-ups require the purge permission`，拒绝后旧stream配置保持。候选STREAM.UPDATE合并配置后未校验。
- **S167先失败后修复**：创建ORDERS memory stream allow_rollup=true/deny_purge=false，再update_stream传allow_rollup=true/deny_purge=true。参考typed错误code500/ErrorCode(10052)/description roll-ups require the purge permission，随后typed info仍allow_rollup=true/deny_purge=false；候选返回Ok并deny_purge变true。
- **修复**：STREAM.UPDATE合并update后、修改subjects/config前执行与CREATE相同的校验并返回js_error，原stream不变。修复后typed错误与原配置状态一致，1 normalized event PASS。
- **计数**：Rust总 **235**、参考差分 **130/505**（raw2+official async-nats128，S40–S167）；fmt/clippy/全量回归/干净WSL通过；rollup keep/deny_purge发布分支、通配/seq/keep purge、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.179.0 状态更新：keep=1全流purge保留最新pending的扩展验证（S168）

- **覆盖目的**：扩展v0.166非全量purge的Keep路径到3条已交付pending；上游store先保留最新seq3并推进FirstSeq，consumer purge以newFirst=3清理<=2 pending及推进ack floor，seq3 pending保留。
- **S168**：memory ORDERS发布a1(1)、b1(2)、c1(3)，push R33收到三条不ACK；官方`stream.purge().keep(1)`删除seq1/2。参考/候选一致：R33 delivered3/3、ack_floor2/2带last_active、num_ack_pending1、num_redelivered0、num_pending0；stream messages1、bytes26、first_seq3、last_seq3、num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event PASS。本轮无服务端改动。
- **计数**：Rust总 **236**、参考差分 **131/506**（raw2+official async-nats129，S40–S168）；fmt/clippy/全量回归/干净WSL通过；seq purge、通配purge subject、多filter混合、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.180.0 状态更新：seq purge越过末尾的序列推进（S169）

- **上游依据**：`memStore.PurgeEx("",sequence,0)`对sequence>1调用compact(sequence)；sequence>LastSeq时清空全部并设FirstSeq=sequence、LastSeq=sequence-1，下一次存储用sequence。候选未推进next_seq。
- **S169先失败后修复**：memory ORDERS发a1(1)/b1(2)/c1(3)，push R34收到且不ACK；官方`stream.purge().sequence(10)`越过末尾。参考下一条d1 ack seq10、R34重投stream_seq10；候选下一条ack seq4。修复后参考/候选一致：R34 delivered consumer4/stream10、ack_floor4/10带last_active、ackpending0/redelivered0/pending0；stream messages1/bytes26/first_seq10/last_seq10/num_subjects1；顶层memory26/bytes26，1 normalized event PASS。
- **修复**：无filter且seq_limit>1且seq_limit>last_seq时设stream.next_seq=limit、stream.last_seq=limit-1，后续空stream分支推first_seq=limit并收束consumer。
- **计数**：Rust总 **237**、参考差分 **132/507**（raw2+official async-nats130，S40–S169）；fmt/clippy/全量回归/干净WSL通过；filtered seq purge、通配purge subject、多filter混合、rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.181.0 状态更新：discard_new_per_subject按subject拒绝新消息（S170）

- **上游依据**：`memStore.storeRawMsg`（memstore.go约249–286行）在Discard=New、DiscardNewPer=true、exact subject已有条数>=MaxMsgsPer且无Nats-Rollup header时返回ErrMaxMsgsPerSubject，stream映射publish ack error code503/err_code10077/description `maximum messages per subject exceeded`，不存储不驱逐。
- **S170先失败后修复**：official async-nats memory ORDERS max_msgs_per_subject=1、discard=New、discard_new_per_subject=true。发a1(seq1)成功，a2被拒，随后b1成功。修复前候选接受a2(seq2)并驱逐a1，b1成seq3(first_seq2/last_seq3)；参考typed错误code503/ErrorCode(10077)/description并保留a1(seq1)、b1(seq2)。
- **修复**：发布配置快照增加stream max_msgs_per_subject、discard_new_per_subject、当前exact subject消息数；在rollup header校验后、全局max_msgs/max_bytes之前增加discard=new+discard_new_per_subject+limit+count>=limit拒绝，沿用error ack JSON并return，不调用store；有效rollup header已在前面校验分支处理并在store中清理。修复后typed错误一致，最终messages2/bytes52/first_seq1/last_seq2/num_subjects2，1 normalized event PASS。rollup header+满per-subject豁免未单独验证。
- **计数**：Rust总 **238**、参考差分 **133/508**（raw2+official async-nats131，S40–S170）；fmt/clippy/全量回归/干净WSL通过；filtered seq purge、通配purge subject、多filter混合、rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.182.0 状态更新：合法rollup header不短路discard=new全局限制（S171）

- **上游依据**：memStore.storeRawMsg仅对asl && DiscardNewPer && Nats-Rollup header豁免ErrMaxMsgsPerSubject；全局MaxMsgs满且!asl仍ErrMaxMsgs。v0.181拒绝链合法header→None跳过后续全局max_msgs/max_bytes。
- **S171**：official async-nats memory ORDERS max_msgs=1、discard=New、allow_rollup=true（无per-subject替换）；old1(seq1)成功，再用publish_with_headers发rolled+`Nats-Rollup: sub`。参考typed错误code503/ErrorCode(10077)/description `maximum messages exceeded`，rolled不存、old1保留；最终messages1/bytes28/first_seq1/last_seq1/num_subjects1，顶层memory28/bytes28，1 normalized event PASS。
- **修复**：rollup header错误单独计算为rollup_rejection，合法时不再短路；依次max_msg_size→rollup_rejection→discard=new+discard_new_per_subject满subject且无header拒绝→全局max_msgs→max_bytes。全局max_msgs满但该subject达per-subject上限(asl=true)时允许替换路径，不全局拒绝。修复后typed错误和状态与参考一致。
- **边界/计数**：discard=new+asl满时rollup成功替换路径、max_bytes满且asl=true的旧subject大小判定尚未建模/验证。Rust总 **239**、参考差分 **134/509**（raw2+official async-nats132，S40–S171）；fmt/clippy/全量回归/干净WSL通过；filtered seq purge、通配purge subject、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.183.0 状态更新：满per-subject时合法rollup成功替换的独立证据（S172）

- **覆盖目的**：v0.182.0保留rollup header对DiscardNewPer满subject的豁免；S172验证成功替换路径。上游store放行携带Nats-Rollup的消息，随后rollup purge保留最新并恢复per-subject限制。
- **S172**：official async-nats memory ORDERS allow_rollup=true、max_msgs_per_subject=1、discard=New、discard_new_per_subject=true；orders.a old1(seq1)成功，再publish_with_headers orders.a rolled+`Nats-Rollup: sub`得到PublishAck seq2。参考/候选一致：最终messages1、bytes60、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory60/bytes60，1 normalized event PASS。本轮无服务端改动。
- **计数**：Rust总 **240**、参考差分 **135/510**（raw2+official async-nats133，S40–S172）；fmt/clippy/全量回归/干净WSL通过；max_bytes满且asl=true的替换判定、filtered seq purge、通配purge subject、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.184.0 状态更新：discard=new满max_bytes的同subject替换判定（S173）

- **上游依据**：`memStore.storeRawMsg`（memstore.go约279–291行）在Discard=New、MaxBytes>0且新消息致超限时：!asl→ErrMaxBytes；asl=true比较exact subject最旧消息(old)与新记录大小，old<new→ErrMaxBytes，否则允许并随后驱逐旧消息。
- **S173先失败后修复**：official async-nats memory ORDERS max_bytes=40、max_msgs_per_subject=1、discard=New（per-subject discard new默认关闭）。发orders.a aaaa(记录28B,seq1)成功；再发bbbb(等大小28B，总56>40)：参考接受为seq2并替换旧消息；候选错误拒绝code503/10077 maximum bytes exceeded且仍first/last_seq1。随后发20字节payload(记录44B，old28<new44)：参考/候选均拒绝maximum bytes exceeded并保留新消息。
- **修复**：发布配置快照增加exact subject最旧消息记录大小；定义subject_at_limit=max_msgs_per_subject>0且subject_message_count>=limit；max_bytes的discard=new拒绝条件为超限且`!subject_at_limit || oldest_subject_record_size.is_none_or(|old| old < new_size)`；asl且old>=new时放行，由既有subject驱逐移除旧消息。
- **修复后**：replacement ack seq2、oversized typed错误code503/ErrorCode(10077)/description maximum bytes exceeded；最终messages1/bytes28/first_seq2/last_seq2/num_subjects1、顶层memory28/bytes28/reserved_memory40，1 normalized event PASS。
- **边界/计数**：max_bytes替换时pending终结/rollup+替换组合未验证。Rust总 **241**、参考差分 **136/511**（raw2+official async-nats134，S40–S173）；fmt/clippy/全量回归/干净WSL通过；filtered seq purge、通配purge subject、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.185.0 状态更新：max_bytes替换终结旧pending的独立证据（S174）

- **覆盖目的**：v0.184.0允许discard=new+max_bytes满+asl替换；S174验证旧pending通过js_terminate_pending_for_removed_message终结、幸存消息重新投递与ACK floor。memory ORDERS max_bytes=40、max_msgs_per_subject=1、discard=New；push R35 filter orders.>收到aaaa(seq1)不ACK，publish bbbb(seq2)替换后再次收到bbbb并ACK。
- **S174**：参考/候选一致：R35 delivered consumer2/stream2、ack_floor2/2带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes28、first_seq2、last_seq2、num_subjects1；顶层memory28/bytes28/reserved_memory40，1 normalized event PASS。本轮无服务端改动。
- **计数**：Rust总 **242**、参考差分 **137/512**（raw2+official async-nats135，S40–S174）；fmt/clippy/全量回归/干净WSL通过；max_bytes替换+rollup组合、filtered seq purge、通配purge subject、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.186.0 状态更新：max_bytes满+discard=new+合法rollup成功替换组合（S175）

- **覆盖目的**：v0.184.0按old/new完整记录大小允许max_bytes替换；v0.182.0保留合法rollup header对per-subject的豁免且不短路全局限制。S175验证三者成功组合。上游record含headers：plain旧记录60B，新rollup记录60B，加入后总量120>80，但subject_at_limit且old>=new允许替换，随后rollup清理旧消息。
- **S175**：official async-nats memory ORDERS allow_rollup=true、max_bytes=80、max_msgs_per_subject=1、discard=New。发orders.a 36字节plain(记录60B,seq1)成功；publish_with_headers orders.a rolled+`Nats-Rollup: sub`（含header记录60B）被接受为PublishAck seq2。参考/候选一致：最终messages1、bytes60、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory60/bytes60/reserved_memory80，1 normalized event PASS。本轮无服务端改动。
- **计数**：Rust总 **243**、参考差分 **138/513**（raw2+official async-nats136，S40–S175）；fmt/clippy/全量回归/干净WSL通过；rollup记录更大old<new的拒绝同组合、filtered seq purge、通配purge subject、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.187.0 状态更新：max_bytes满+discard=new时更大rollup记录被拒（S176）

- **覆盖目的**：S175验证等记录大小rollup替换成功；S176验证old<new的bytes拒绝，确认rollup header只豁免per-subject错误、不绕过max_bytes大小判定。
- **S176**：official async-nats memory ORDERS allow_rollup=true、max_bytes=40、max_msgs_per_subject=1、discard=New；发orders.a old1(记录28B,seq1)成功；publish_with_headers orders.a rolled+`Nats-Rollup: sub`（含header记录60B，总量88>40且old28<new60）被拒为typed code503/ErrorCode(10077)/description `maximum bytes exceeded`；rolled不存、old1保留。参考/候选最终messages1/bytes28/first_seq1/last_seq1/num_subjects1；顶层memory28/bytes28/reserved_memory40，1 normalized event PASS。本轮无服务端改动。
- **计数**：Rust总 **244**、参考差分 **139/514**（raw2+official async-nats137，S40–S176）；fmt/clippy/全量回归/干净WSL通过；filtered seq purge、通配purge subject、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.188.0 状态更新：filtered `sequence` purge部分删除与pending保留（S177）

- **覆盖目的**：上游PurgeEx(subject,sequence,keep)在subject非空时只删匹配subject且seq<sequence（exclusive）的消息；purgeLocked以剩余匹配首seq给consumer.purge；wider consumer保留未删pending。本轮验证filtered+sequence组合，无服务端改动。
- **S177**：official async-nats memory ORDERS subjects orders.*发布a1(seq1,orders.a)、b1(2,orders.b)、a2(3,orders.a)、b2(4,orders.b)；push R36 filter orders.*收到4条且不ACK；`stream.purge().filter("orders.a").sequence(3)`响应purged=1，只删seq1 a1。参考/候选一致：R36 delivered4/4、ack_floor1/1带last_active、num_ack_pending3、redelivered0、pending0；stream messages3、bytes78、first_seq2、last_seq4、num_subjects2；顶层memory78/bytes78，1 normalized event PASS。
- **计数**：Rust总 **245**、参考差分 **140/515**（raw2+official async-nats138，S40–S177）；fmt/clippy/全量回归/干净WSL通过；通配purge subject、多filter混合、rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.189.0 状态更新：wildcard purge subject跨subject删除pending（S178）

- **覆盖目的**：上游PurgeEx通配subject orders.*只删orders.a/b匹配消息、保留events.*；wider consumer按删除/保留逐个收束pending。候选subject_matches_filter已在S162/177验证literal/sequence等，本轮覆盖wildcard purge subject与内部删除。
- **S178**：official async-nats memory ORDERS subjects [`orders.*`,`events.*`]、发orders.a a1(seq1)、events.x x1(seq2)、orders.b b1(seq3)；push R37 filter `>`收到3条且不ACK；`stream.purge().filter("orders.*")`响应purged2，删除seq1/seq3，保留seq2。参考/候选一致：R37 delivered3/3、ack_floor1/1带last_active、num_ack_pending1（events.x保留）、redelivered0、pending0；stream messages1、bytes26、first_seq2、last_seq3、num_subjects1、num_deleted1；顶层memory26/bytes26，1 normalized event PASS。本轮无服务端改动。
- **计数**：Rust总 **246**、参考差分 **141/516**（raw2+official async-nats139，S40–S178）；fmt/clippy/全量回归/干净WSL通过；多filter混合、rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.190.0 状态更新：多filter_subjects消费者+wildcard purge（S179）

- **覆盖目的**：上游purgeLocked对filter数组按any subset决定doPurge、all subset决定isWider。S179验证consumer filter_subjects=["orders.a","orders.b"]全部是purge orders.*子集，non-wider路径清除全部已交付pending并将floor推到delivered consumer2/new stream4。
- **S179**：official async-nats memory ORDERS subjects [`orders.*`,`events.*`]发orders.a a1(seq1)、orders.b b1(seq2)、orders.c c1(seq3)、events.x x1(seq4)；push R38多filter只收到a1/b1两条且不ACK；`stream.purge().filter("orders.*")`响应purged3，删除orders消息、保留events.x seq4。参考/候选一致：R38 delivered consumer2/stream4、ack_floor2/4带last_active、num_ack_pending0、redelivered0、pending0；stream messages1、bytes26、first_seq4、last_seq4、num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event PASS。本轮无服务端改动。
- **计数**：Rust总 **247**、参考差分 **142/517**（raw2+official async-nats140，S40–S179）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.191.0 状态更新：多filter_subjects部分重叠触发wider purge（S180）

- **覆盖目的**：上游any consumer filter是purge subject子集→doPurge，all才是subset才non-wider；任意不是subset则isWider=true且start=state.FirstSeq。S180验证部分重叠情况保留events pending并仅终结orders.a pending。
- **S180**：official async-nats memory ORDERS subjects [`orders.*`,`events.*`]发orders.a a1(seq1)、orders.b b1(2)、orders.c c1(3)、events.x x1(4)、events.y y1(5)；push R39 filter_subjects[orders.a,events.*]收到三条且不ACK；`stream.purge().filter("orders.*")`响应purged3，删除seq1–3、保留seq4/5。参考/候选一致：R39 delivered consumer3/stream5、ack_floor consumer1/stream3带last_active、num_ack_pending2、redelivered0、pending0；stream messages2、bytes52、first_seq4、last_seq5、num_subjects2、无num_deleted；顶层memory52/bytes52，1 normalized event PASS。本轮无服务端改动。
- **计数**：Rust总 **248**、参考差分 **143/518**（raw2+official async-nats141，S40–S180）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.192.0 状态更新：discard=new全局max_msgs满时同subject替换/他subject拒绝（S181）

- **上游依据**：memStore.storeRawMsg全局MaxMsgs满时仅!asl返回ErrMaxMsgs；asl=true（exact subject已到maxp）允许继续存储，随后per-subject max驱逐旧同subject，全局保持一个。v0.182.0已让候选全局max_msgs拒绝在subject_at_limit时不拒绝。
- **S181**：official async-nats memory ORDERS max_msgs=1、max_msgs_per_subject=1、discard=New（discard_new_per_subject=false，无rollup header）。发orders.a a1(seq1)成功；orders.a a2被接受为PublishAck seq2替换a1；orders.b b1被拒为typed code503/ErrorCode(10077)/description `maximum messages exceeded`（b的asl=false）。参考/候选一致：最终messages1、bytes26、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event PASS。本轮无服务端改动。
- **计数**：Rust总 **249**、参考差分 **144/519**（raw2+official async-nats142，S40–S181）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.193.0 状态更新：discard=new全局max满同subject替换终结旧pending（S182）

- **覆盖目的**：s181验证替换；s182验证旧消息移除回调终结consumer pending、幸存新消息重新交付、ACK后floor。候选js_store_message的max_msgs_per_subject驱逐循环调用js_terminate_pending_for_removed_message。
- **S182**：official async-nats memory ORDERS max_msgs=1、max_msgs_per_subject=1、discard=New；push R40 filter orders.>收到orders.a a1(seq1)且不ACK；publish orders.a a2被接受(seq2)替换a1，R40收到a2(consumer2/stream2)并ACK。参考/候选一致：R40 delivered consumer2/stream2、ack_floor2/2带last_active、num_ack_pending0、redelivered0、pending0；stream messages1、bytes26、first_seq2、last_seq2、num_subjects1；顶层memory26/bytes26，1 normalized event PASS。本轮无服务端改动。
- **计数**：Rust总 **250**、参考差分 **145/520**（raw2+official async-nats143，S40–S182）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.194.0 状态更新：STREAM.PURGE的deny_purge拒绝（S183）

- **上游依据**：`jetstream_api.go` STREAM.PURGE约4324–4336行：sealed检查后若cfg.DenyPurge返回`NewJSStreamPurgeFailedError(errors.New("stream purge not permitted"))`（code500 err_code10110），在校验/执行purge前return。候选handler未检查deny_purge。
- **S183先失败后修复**：official async-nats memory ORDERS deny_purge=true发orders.a a1(seq1)成功；`stream.purge().await`参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10110), description: Some("stream purge not permitted") })`，stream messages1/bytes26/first_seq1/last_seq1/num_subjects1；API total2/errors1。候选修复前返回PurgeResponse{purged1}并清空，messages0/first_seq2/memory0/errors0。
- **修复**：STREAM.PURGE获取stream后立即检查config deny_purge==true，返回`js_error("stream_purge_response",500,10110,"stream purge not permitted")`，不修改stream；统一API计数记录error。修复后typed错误、total2/errors1、stream状态全部与参考一致，1 normalized event PASS。deny_delete=true的STREAM.MSG.DELETE与sealed检查仍未实现/验证。
- **计数**：Rust总 **251**、参考差分 **146/521**（raw2+official async-nats144，S40–S183）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.195.0 状态更新：STREAM.MSG.DELETE的deny_delete拒绝（S184）

- **上游依据**：`jetstream_api.go` STREAM.MSG.DELETE约3889–3900行：sealed检查后cfg.DenyDelete→NewJSStreamMsgDeleteFailedError(errors.New("message delete not permitted")) code500/err_code10057，在removeMsg/eraseMsg前return。候选未检查deny_delete。
- **S184先失败后修复**：official async-nats memory ORDERS deny_delete=true发orders.a a1(seq1)成功；stream.delete_message(1)参考typed错误JetStream code500/ErrorCode(10057)/description `message delete not permitted`；stream保持messages1/bytes26/first_seq1/last_seq1/num_subjects1，API total2/errors1。候选修复前Ok(true)并删除，messages0/first_seq2/errors0。
- **修复**：STREAM.MSG.DELETE获取stream后立即检查config deny_delete==true，返回js_error("stream_msg_delete_response",500,10057,"message delete not permitted")，不修改stream；统一API计数记录error。修复后typed错误、API计数、stream状态全部与参考一致，1 normalized event PASS。sealed错误仍未实现/验证。
- **计数**：Rust总 **252**、参考差分 **147/522**（raw2+official async-nats145，S40–S184）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.196.0 状态更新：sealed stream创建拒绝与STREAM.PURGE sealed拒绝（S185）

- **上游依据**：直接create sealed=true被拒为code500/err_code10052 `stream configuration for create can not be sealed`；可先create非sealed再update sealed=true；STREAM.PURGE先检查sealed再检查denyPurge，sealed返回code400/err_code10109 `invalid operation on sealed stream`。候选两处校验均缺失（代码审阅）。
- **S185**：official async-nats先尝试直接create sealed=true并记录typed错误；再create非sealed ORDERS、update_stream sealed=true成功；`stream.purge().await`参考/候选typed错误均code400/ErrorCode(10109)/description invalid operation on sealed stream。最终stream保持messages0/bytes0/first_seq0/last_seq0，顶层streams1/memory0/bytes0，API total4/errors2（invalid create、create、update、sealed purge拒绝），1 normalized event PASS。
- **修复**：js_parse_create补齐默认值后sealed==true返回js_error(500,10052,"stream configuration for create can not be sealed")；STREAM.PURGE获取stream后先于deny_purge检查sealed==true，返回js_error("stream_purge_response",400,10109,"invalid operation on sealed stream")，不修改stream。STREAM.MSG.DELETE的sealed优先级及其它sealed操作限制未验证。
- **计数**：Rust总 **253**、参考差分 **148/523**（raw2+official async-nats146，S40–S185）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.197.0 状态更新：sealed STREAM.MSG.DELETE优先级（S186）

- **上游依据**：jetstream_api.go STREAM.MSG.DELETE先检查sealed再检查denyDelete；sealed=true返回code400/err_code10109 `invalid operation on sealed stream`，不删除。候选缺sealed检查。
- **S186先失败后修复**：official async-nats创建memory ORDERS非sealed，发orders.a a1(seq1)成功，update_stream sealed=true成功；delete_message(1)参考typed错误JetStream code400/ErrorCode(10109)/description invalid operation on sealed stream，a1保持messages1/bytes26/first_seq1/last_seq1/num_subjects1，API total3/errors1。候选修复前Ok(true)并删除，messages0/first_seq2/memory0/errors0。
- **修复**：STREAM.MSG.DELETE获取stream后、deny_delete检查前检查sealed==true，返回js_error("stream_msg_delete_response",400,10109,"invalid operation on sealed stream")，不修改stream。修复后typed错误、API total3/errors1、stream状态全部与参考一致，1 normalized event PASS。其它sealed操作（更新/消费者创建/发布等）仍待审计验证。
- **计数**：Rust总 **254**、参考差分 **149/524**（raw2+official async-nats147，S40–S186）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.198.0 状态更新：STREAM.UPDATE不可解封与sealed配置规范化（S187）

- **上游依据**：stream.go configUpdateCheckLocked检查!cfg.Sealed && old.Sealed→NewJSStreamInvalidConfigError("stream configuration update can not unseal a sealed stream")（code500/err_code10052）；有效cfg.Sealed强制max_age=0、discard=new、deny_delete=true、deny_purge=true、allow_rollup_hdrs=false。候选只合并更新返回Ok，缺拒绝与规范化。
- **S187先失败后修复**：official async-nats memory ORDERS非sealed；update_stream sealed=true成功；随后update_stream sealed=false参考typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not unseal a sealed stream；typed get_stream info仍sealed=true且deny_delete=true、deny_purge=true、allow_rollup=false、discard=New、max_age=0ns。候选修复前返回Ok，且未规范化sealed配置字段。
- **修复**：STREAM.UPDATE合并前记录旧sealed与update_sealed；旧sealed=true且更新未明确sealed=true时返回js_error("stream_update_response",500,10052,"stream configuration update can not unseal a sealed stream")，不修改stream。合并后有效sealed=true时设置max_age=0、discard="new"、deny_delete/deny_purge=true、allow_rollup_hdrs=false，再生成typed响应。修复后拒绝错误与六项typed配置不变式均与参考一致，1 normalized event PASS。其它update限制（deny_delete/deny_purge不可取消、TTL/schedules等）仍待审计。
- **计数**：Rust总 **255**、参考差分 **150/525**（raw2+official async-nats148，S40–S187）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.199.0 状态更新：STREAM.UPDATE不可取消deny_delete/deny_purge（S188）

- **上游依据**：stream.go configUpdateCheckLocked旧true新false不可取消：!cfg.DenyDelete && old.DenyDelete→NewJSStreamInvalidConfigError("stream configuration update can not cancel deny message deletes")；!cfg.DenyPurge && old.DenyPurge→同code500/err_code10052 "stream configuration update can not cancel deny purge"。typed update的false被客户端按默认省略，上游把新配置视false并拒绝；候选按旧config合并省略字段而错误返回Ok。
- **S188先失败后修复**：official async-nats memory ORDERS deny_delete=true、deny_purge=true。cancel_delete请求(deny_delete=false/deny_purge=true)参考typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not cancel deny message deletes；cancel_purge请求(deny_delete=true/deny_purge=false)参考typed错误同code/desc stream configuration update can not cancel deny purge。最终typed info两项均true。候选修复前两次都返回Ok（flags因省略字段表面保持true），typed成功/失败不符。
- **修复**：STREAM.UPDATE合并前记录旧deny_delete/deny_purge及请求显式update_deny_delete/update_deny_purge；旧true而请求未明确true分别返回js_error("stream_update_response",500,10052,上述description)，检查顺序解封→deny_delete→deny_purge，不修改stream。修复后两次typed错误码/描述与最终flags均与参考一致，1 normalized event PASS。其它update限制（TTL/schedules等）仍待审计。
- **计数**：Rust总 **256**、参考差分 **151/526**（raw2+official async-nats149，S40–S188）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.200.0 状态更新：STREAM.UPDATE不可改storage类型（S189）

- **上游依据**：stream.go configUpdateCheckLocked检查cfg.Storage != old.Storage→NewJSStreamInvalidConfigError("stream configuration update can not change storage type")（code500/err_code10052），修改stream前return。候选未校验storage不变，错误接受memory→file。
- **S189先失败后修复**：official async-nats创建memory ORDERS（StorageType::Memory）；typed update_stream storage=File参考返回typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not change storage type；随后typed get_stream info的config.storage仍Memory。候选修复前返回Ok且typed info变成File。
- **修复**：STREAM.UPDATE合并前保存旧config.storage（缺省file），合并后、解封检查前比较有效storage；不同返回js_error("stream_update_response",500,10052,"stream configuration update can not change storage type")，不修改stream。修复后typed错误code/err_code/description及最终Memory类型与参考一致，1 normalized event PASS。retention策略变更限制、TTL/schedules等其它update限制仍待审计。
- **计数**：Rust总 **257**、参考差分 **152/527**（raw2+official async-nats150，S40–S189）；fmt/clippy/全量回归/干净WSL通过；**0.200.0只是Rust产品版本，仍不是1.0**；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.201.0 状态更新：STREAM.UPDATE retention不可变为/来自WorkQueue（S190）

- **上游依据**：stream.go configUpdateCheckLocked在storage检查后、sealed前比较retention；若old或new为WorkQueue且不同→NewJSStreamInvalidConfigError("stream configuration update can not change retention policy to/from workqueue")（code500/err_code10052）。Limits↔Interest允许，不可入/出WorkQueue。候选未校验，错误接受memory limits stream变为WorkQueue。
- **S190先失败后修复**：official async-nats创建memory ORDERS retention Limits；typed update_stream retention WorkQueue参考typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not change retention policy to/from workqueue；typed get_stream info的config.retention仍Limits。候选修复前返回Ok并显示WorkQueue，而其行为仍按limits路径。
- **修复**：STREAM.UPDATE合并前保存旧config.retention（缺省limits），合并后在storage检查后、sealed检查前比较有效retention；不同且任一侧为workqueue返回js_error("stream_update_response",500,10052,上述description)，不修改stream。修复后typed错误code/err_code/description及最终Limits与参考一致，1 normalized event PASS。Limits↔Interest允许转换、WorkQueue初始retention其它行为及TTL/schedules等update限制仍待审计。
- **计数**：Rust总 **258**、参考差分 **153/528**（raw2+official async-nats151，S40–S190）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.202.0 状态更新：STREAM.UPDATE非法discard_new_per_subject组合拒绝（S191）

- **上游依据**：stream.go configUpdateCheckLocked retention后若cfg.DiscardNewPer：必须Discard==DiscardNew，否则NewJSStreamInvalidConfigError("discard new per subject requires discard new policy to be set")（code500/err_code10052）；还要求MaxMsgsPer>0，否则"discard new per subject requires max msgs per subject > 0"。候选未校验。
- **S191先失败后修复**：official async-nats memory ORDERS discard Old/max_messages_per_subject=-1/discard_new_per_subject=false；typed update设discard_new_per_subject=true参考typed错误JetStream code500/ErrorCode(10052)/description discard new per subject requires discard new policy to be set；typed get_stream info保持discard=Old、discard_new_per_subject=false、max_messages_per_subject=-1。候选修复前返回Ok且typed info显示true。
- **修复**：STREAM.UPDATE在retention检查后、sealed检查前，对有效discard_new_per_subject==true分别校验discard=="new"与max_msgs_per_subject>0，不满足返回js_error("stream_update_response",500,10052,各自description)，不修改stream。修复后typed错误code/err_code/description及最终Old/false/-1与参考一致，1 normalized event PASS。max_msgs_per_subject<=0分支已实现未单独官方验证；CREATE同名校验未实现/验证，其它update限制待审计。
- **计数**：Rust总 **259**、参考差分 **154/529**（raw2+official async-nats152，S40–S191）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.203.0 状态更新：STREAM.CREATE非法discard_new_per_subject组合拒绝（S192）

- **上游依据**：stream.go configUpdateCheckLocked的新配置约束与CREATE共用checkStreamCfg：discard_new_per_subject=true要求discard=new且max_msgs_per_subject>0，否则NewJSStreamInvalidConfigError对应description（code500/err_code10052）。v0.202.0仅UPDATE有校验，js_parse_create仍放行非法创建并占用stream名称。
- **S192先失败后修复**：official async-nats先create memory ORDERS discard Old/max_messages_per_subject=-1/discard_new_per_subject=true，参考typed错误JetStream code500/ErrorCode(10052)/description discard new per subject requires discard new policy to be set且不创建；随后同名合法create discard New/max_messages_per_subject=1/flag=true成功，typed info显示New/true/1。候选修复前非法create错误成功，导致合法create报400/10058 stream name already in use。
- **修复**：js_parse_create补齐默认值后、创建前，若discard_new_per_subject==true校验discard=="new"与max_msgs_per_subject>0，不满足返回js_error code500/10052对应description且不插入stream。修复后invalid_create typed错误、无残留stream、合法create及typed配置与参考一致，1 normalized event PASS。CREATE的max_msgs_per_subject<=0分支已实现同逻辑未单独官方验证；其它create/update限制待审计。
- **计数**：Rust总 **260**、参考差分 **155/530**（raw2+official async-nats153，S40–S192）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.204.0 状态更新：UPDATE discard_new_per_subject的max_msgs_per_subject<=0分支官方证据（S193）

- **覆盖目的**：v0.202.0已实现UPDATE两约束；S191仅验证discard必须new，本轮验证discard=new但max_msgs_per_subject=-1仍不满足正数上限。
- **S193**：official async-nats memory ORDERS初始discard Old/max_messages_per_subject=-1/discard_new_per_subject=false；typed update设discard New/max_messages_per_subject=-1/flag=true。参考typed错误JetStream code500/ErrorCode(10052)/description discard new per subject requires max msgs per subject > 0；typed get_stream info保持Old/false/-1。候选当前实现与参考一致，1 normalized event PASS，无src改动。
- **计数**：Rust总 **261**、参考差分 **156/531**（raw2+official async-nats154，S40–S193）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.205.0 状态更新：STREAM.UPDATE allow_msg_ttl不可禁用（S194）

- **上游依据**：stream.go configUpdateCheckLocked拒绝old.AllowMsgTTL && !cfg.AllowMsgTTL，返回NewJSStreamInvalidConfigError("message TTL status can not be disabled")（code500/err_code10052）。typed update的false按默认省略，上游解码为false并拒绝；候选合并旧config后错误返回Ok。
- **测试能力**：dev-dependency async-nats 0.53.0在ring/jetstream/server_2_10基础上启用server_2_11/server_2_12，使用官方typed allow_message_ttl/allow_message_schedules/allow_message_counter字段；版本不变，默认false字段仍按官方skip_serializing_if省略，现有157测试全量回归验证兼容性。
- **S194先失败后修复**：official async-nats memory ORDERS allow_message_ttl=true创建成功typed info true；typed update设allow_message_ttl=false参考typed错误JetStream code500/ErrorCode(10052)/description message TTL status can not be disabled，typed get_stream info仍true。候选修复前返回Ok。
- **修复**：STREAM.UPDATE合并前记录旧allow_msg_ttl与请求显式update_allow_msg_ttl；旧true而请求未明确true（false或省略默认）返回js_error("stream_update_response",500,10052,"message TTL status can not be disabled")，不修改stream。修复后typed错误code/err_code/description与最终true与参考一致，1 normalized event PASS。allow_msg_counter不可改、allow_msg_schedules不可禁用、persist_mode不可改等其它update限制待实现/验证。
- **计数**：Rust总 **262**、参考差分 **157/532**（raw2+official async-nats155，S40–S194）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.206.0 状态更新：STREAM.UPDATE allow_msg_counter不可更改（S195）

- **上游依据**：stream.go configUpdateCheckLocked在allow_msg_ttl后拒绝cfg.AllowMsgCounter != old.AllowMsgCounter（任一方向），返回NewJSStreamInvalidConfigError("stream configuration update can not change message counter setting")（code500/err_code10052）。候选未校验且尚无counter业务实现。
- **S195先失败后修复**：official async-nats（dev-dependency已启用server_2_11/server_2_12 typed字段）创建memory ORDERS allow_message_counter=false，typed info false；typed update设true参考typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not change message counter setting，typed info仍false。候选修复前返回Ok并显示true。
- **修复**：STREAM.UPDATE合并前记录旧allow_msg_counter与请求有效allow_msg_counter（显式true才true，false或省略默认均false），二者不同返回js_error("stream_update_response",500,10052,上述description)，覆盖false→true和true→false/省略，不修改stream。修复后typed错误code/err_code/description与最终false与参考一致，1 normalized event PASS。仅false→true经官方验证；true→false分支由同一比较实现未单独验证；真实counter业务语义及与TTL/schedules互斥仍未完成。
- **计数**：Rust总 **263**、参考差分 **158/533**（raw2+official async-nats156，S40–S195）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.207.0 状态更新：allow_msg_schedules的CREATE规范化与UPDATE不可禁用（S196）

- **上游依据**：stream.go checkStreamCfg对allow_msg_schedules=true的非pedantic配置：discard=new返回"message scheduling cannot use discard new"；若allow_rollup=false则自动设置allow_rollup=true、deny_purge=false。configUpdateCheckLocked拒绝old.AllowMsgSchedules && !cfg.AllowMsgSchedules，返回"message schedules can not be disabled"（code500/err_code10052）。候选未规范化create并允许update禁用。
- **S196先失败后修复**：official async-nats创建memory ORDERS allow_message_schedules=true。参考typed info为schedules=true/allow_rollup=true/deny_purge=false，候选修复前allow_rollup=false；随后typed update设allow_message_schedules=false，参考typed错误JetStream code500/ErrorCode(10052)/description message schedules can not be disabled，typed info保持三flags true/true/false；候选修复前返回Ok。
- **修复**：js_parse_create在discard_new_per校验后，若allow_msg_schedules==true则拒绝discard=="new"（message scheduling cannot use discard new，已实现未单独官方验证），并在allow_rollup_hdrs!=true时设置allow_rollup_hdrs=true、deny_purge=false。STREAM.UPDATE合并前记录旧allow_msg_schedules与请求有效值（显式true才true，false/省略默认false），旧true新false返回js_error("stream_update_response",500,10052,"message schedules can not be disabled")，不修改stream。修复后创建typed三flags、拒绝错误及最终flags与参考一致，1 normalized event PASS。实际消息调度业务、update false→true、rollup/purge业务联动仍未完成。
- **计数**：Rust总 **264**、参考差分 **159/534**（raw2+official async-nats157，S40–S196）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.208.0 状态更新：调度stream与discard=new互斥官方证据（S197）

- **覆盖目的**：v0.207.0在js_parse_create加入allow_msg_schedules与discard=new互斥校验但未单独官方验证；上游stream.go checkStreamCfg在allow_msg_schedules分支首先拒绝DiscardNew，返回NewJSStreamInvalidConfigError("message scheduling cannot use discard new")（code500/err_code10052）。
- **S197**：official async-nats先create memory ORDERS allow_message_schedules=true/discard New，参考typed错误JetStream code500/ErrorCode(10052)/description message scheduling cannot use discard new且不创建；随后同名合法create allow_message_schedules=true/discard Old成功，typed info为schedules=true/allow_rollup=true/deny_purge=false。候选现有v0.207.0实现两端与参考一致，1 normalized event PASS，无src改动。
- **计数**：Rust总 **265**、参考差分 **160/535**（raw2+official async-nats158，S40–S197）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.209.0 状态更新：UPDATE allow_msg_counter true→false分支官方证据（S198）

- **覆盖目的**：v0.206.0用有效新旧布尔值不等拒绝counter setting变化，但只官方验证false→true；本轮从counter-enabled stream反向禁用。上游stream.go configUpdateCheckLocked的cfg.AllowMsgCounter != old.AllowMsgCounter对任一方向返回"stream configuration update can not change message counter setting"（code500/err_code10052）。
- **S198**：official async-nats（typed server_2_11/12字段）创建memory ORDERS allow_message_counter=true成功，typed info true；typed update设false参考typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not change message counter setting，typed get_stream info仍true。候选现有v0.206.0实现与参考完全一致，1 normalized event PASS，无src改动。counter真实计数业务及TTL/调度互斥仍未实现。
- **计数**：Rust总 **266**、参考差分 **161/536**（raw2+official async-nats159，S40–S198）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.210.0 状态更新：async persist_mode兼容性与不可更改（S199）

- **上游依据**：stream.go checkStreamCfg在schedule后对AsyncPersistMode要求storage=File（否则"async persist mode is only supported on file storage"）、replicas<=1（否则"async persist mode is not supported on replicated streams"）、allow_atomic_publish=false（否则"async persist mode is not supported with atomic batch publish"），均code500/err_code10052；configUpdateCheckLocked另拒绝old.PersistMode!=cfg.PersistMode→"stream configuration update can not change persist mode"。候选CREATE/UPDATE未校验。
- **S199先失败后修复**：official async-nats创建memory ORDERS默认persist_mode（typed info None）成功；typed update设persist_mode=Some(Async)、storage Memory。参考typed错误JetStream code500/ErrorCode(10052)/description async persist mode is only supported on file storage，typed get_stream info仍None。候选修复前返回Ok并显示Some(Async)。
- **修复**：js_parse_create在schedule校验前对persist_mode=="async"实现三条兼容性检查；STREAM.UPDATE在discard_new校验后、sealed前基于请求有效persist_mode=="async"检查合并后的有效storage/replicas/allow_atomic，并在schedule检查后比较旧与新有效persist_mode（缺省default），不同返回js_error("stream_update_response",500,10052,"stream configuration update can not change persist mode")。S199内存async组合的typed错误code/err_code/description与最终None与参考一致，1 normalized event PASS。只有file storage约束有本轮官方差分；replicas/atomic另两条、File+async真实持久化、文件路径persist变更未官方验证；候选File storage仍非真实磁盘持久化实现。
- **计数**：Rust总 **267**、参考差分 **162/537**（raw2+official async-nats160，S40–S199）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.211.0 状态更新：CREATE async persist_mode仅file storage约束官方证据（S200）

- **覆盖目的**：v0.210.0已在js_parse_create对persist_mode=="async"实现三条兼容性检查，但只官方验证了UPDATE内存路径；本轮验证CREATE。上游stream.go checkStreamCfg在AsyncPersistMode且Storage!=FileStorage返回NewJSStreamInvalidConfigError("async persist mode is only supported on file storage")（code500/err_code10052）。
- **S200**：official async-nats先create memory ORDERS storage Memory/persist_mode=Some(Async)，参考typed错误JetStream code500/ErrorCode(10052)/description async persist mode is only supported on file storage且不创建；随后同名合法create memory ORDERS默认persist_mode成功，typed info persist_mode=None。候选现有v0.210.0的create校验两端与参考一致，1 normalized event PASS，无src改动。
- **计数**：Rust总 **268**、参考差分 **163/538**（raw2+official async-nats161，S40–S200）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.212.0 状态更新：CREATE discard_new_per_subject正数上限约束官方证据（S201）

- **覆盖目的**：v0.202.0已实现CREATE/UPDATE合法性约束；S192验证CREATE的discard必须new，S193验证UPDATE的max_msgs_per_subject<=0；CREATE第二条此前未单独实测。上游stream.go checkStreamCfg在DiscardNewPer且MaxMsgsPer<=0返回NewJSStreamInvalidConfigError("discard new per subject requires max msgs per subject > 0")（code500/err_code10052）。
- **S201**：official async-nats先create memory ORDERS discard New/max_messages_per_subject=-1/discard_new_per_subject=true，参考typed错误JetStream code500/ErrorCode(10052)/description discard new per subject requires max msgs per subject > 0且不创建；随后同名合法create改max=1成功，typed info显示discard=New/discard_new_per_subject=true/max_messages_per_subject=1。候选现有v0.211.0的js_parse_create校验两端与参考一致，1 normalized event PASS，无src改动。
- **计数**：Rust总 **269**、参考差分 **164/539**（raw2+official async-nats162，S40–S201）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.213.0 状态更新：UPDATE启用schedules的rollup/purge规范化（S202）

- **上游依据**：stream.go checkStreamCfg对更新后的有效cfg同样执行调度规范化：allow_msg_schedules=true非pedantic若allow_rollup=false则设allow_rollup=true、deny_purge=false，结果用于typed update响应与get_stream。v0.207.0只修复CREATE，UPDATE旧false→新true只合并字段。
- **S202先失败后修复**：official async-nats创建普通memory ORDERS allow_message_schedules=false；typed update设allow_message_schedules=true（默认discard Old，未显式allow_rollup）。参考update响应和随后get_stream typed info均为schedules=true/allow_rollup=true/deny_purge=false；候选修复前两者rollup=false。
- **修复**：STREAM.UPDATE旧schedules true→false拒绝检查后，若请求有效allow_msg_schedules==true：拒绝有效discard=="new"（message scheduling cannot use discard new，UPDATE错误分支已实现未单独官方验证）；若allow_rollup_hdrs!=true设置allow_rollup_hdrs=true、deny_purge=false，再继续persist_mode检查并写回config。修复后update响应与get_stream三flags均与参考一致，1 normalized event PASS。消息调度实际执行语义、UPDATE schedules+discard=new错误未验证。
- **已确认P0差距**：为验证async+allow_atomic曾尝试File存储非法组合；参考返回目标500/10052错误，候选在更早的CREATE File支持检查返回typed 400/10003 `v0.6 supports only storage: "memory"`。此失败尝试未纳入通过测试。File存储真实实现仍是应先解决的P0。
- **计数**：Rust总 **270**、参考差分 **165/540**（raw2+official async-nats163，S40–S202）；fmt/clippy/全量回归/干净WSL通过；rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等P0未完成，**1.0仍未达到**。

## v0.214.0 状态更新：UPDATE启用schedules时discard=new互斥官方证据（S203）

- **覆盖目的**：v0.213.0在STREAM.UPDATE schedule启用分支加入有效discard=="new"拒绝但未单独官方验证；上游stream.go checkStreamCfg对更新后的cfg在AllowMsgSchedules且DiscardNew时返回NewJSStreamInvalidConfigError("message scheduling cannot use discard new")（code500/err_code10052）。
- **S203**：official async-nats创建普通memory ORDERS allow_message_schedules=false/discard Old；typed update同时设allow_message_schedules=true、discard New，参考typed错误JetStream code500/ErrorCode(10052)/description message scheduling cannot use discard new，typed get_stream info保持discard Old、allow_message_schedules=false、allow_rollup=false、deny_purge=false。候选现有v0.213.0新校验与参考完全一致，1 normalized event PASS，无src改动。
- **计数**：Rust总 **271**、参考差分 **166/541**（raw2+official async-nats164，S40–S203）；fmt/clippy/全量回归/干净WSL通过；真实File storage仍为已确认P0（候选返回400/10003只支持memory），rollup keep、极低速bps、sample_frequency、limits完整继承、file持久化、集群等未完成，**1.0仍未达到**。

## v0.215.0 状态更新：CREATE counter stream互斥校验（S204）

- **上游依据**：stream.go checkStreamCfg对AllowMsgCounter=true检查DiscardNew（"counter stream cannot use discard new"）、AllowMsgTTL（"counter stream cannot use message TTLs"）、AllowMsgSchedules（"counter stream cannot use message schedules"）、Retention!=Limits（"counter stream can only use limits retention"），均code500/err_code10052。候选CREATE未校验。
- **S204先失败后修复**：official async-nats先create memory ORDERS allow_message_counter=true/discard New，参考typed错误JetStream code500/ErrorCode(10052)/description counter stream cannot use discard new且不创建；候选修复前错误成功，占用名称导致合法create报400/10058 already in use。随后合法create discard Old成功typed info Old/counter=true。
- **修复**：js_parse_create在discard_new_per校验后、persist_mode前对allow_msg_counter==true依次实现四条拒绝。只有discard=new经本轮官方验证，其余三条已实现未单独验证；counter真实业务仍未实现。
- **计数**：Rust总 **272**、参考差分 **167/542**（raw2+official async-nats165，S40–S204）；fmt/clippy/全量回归/干净WSL通过；真实File storage仍为已确认P0，其他P0未完成，**1.0仍未达到**。

## v0.216.0 状态更新：CREATE counter stream与TTL互斥官方证据（S205）

- **上游依据**：checkStreamCfg对AllowMsgCounter且AllowMsgTTL→"counter stream cannot use message TTLs"（code500/err_code10052）。
- **S205**：typed create memory ORDERS allow_message_counter=true/allow_message_ttl=true被拒为JetStream code500/ErrorCode(10052)/description counter stream cannot use message TTLs且不留stream；随后合法counter create成功counter=true/ttl=false；v0.215.0校验与参考一致，无src改动。
- **计数**：Rust总 **273**、参考差分 **168/543**（raw2+official async-nats166，S40–S205）；fmt/clippy/全量回归/干净WSL通过；真实File storage仍为首要P0，**1.0仍未达到**。
