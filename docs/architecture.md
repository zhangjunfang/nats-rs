# 架构与并发模型（v0.543.0）

> 上一补丁为 v0.483.1（S120/S110 测试稳定性）：S120 消息发布间隔 100ms 确保 Windows 时间戳递增；S110 等待 JetStream publish ack 后再删除消息。仅测试稳定性，生产代码与计数不变。
> 当前补丁为 v0.500.1（CI 测试稳定性）：参考差分测试 `connect_with_timeout` 由 8s 扩大到 30s，避免文件存储重启在负载较高的 Windows runner 上就绪超时（v0.500.0 main run 52679104649 的 S223 失败）；生产代码与计数不变。
> 当前补丁为 v0.508.1（S79 测试稳定性）：S79 closed_auth 前改为显式 `sub_b.unsubscribe().await` + `client_b.flush().await` 再关闭连接，避免尽力 UNSUB 与 close 竞态；生产代码、事件内容与计数不变。
> 上一补丁为 v0.506.1（S137 测试稳定性）：在记录 S137 `ok_info` 前有限轮询 CONSUMER.INFO（10s、20ms）直到 ACK floor/num_ack_pending 等最终状态；生产代码、事件内容与计数不变。
> 上一补丁为 v0.505.2（S133/rate-limit 测试稳定性）：在 v0.505.1 基础上扩大 `rate_limit_reserved_message_is_persisted_for_restart` 的首次交付等待 8s→30s、持久化轮询 10s→30s；生产代码、事件内容与计数不变。
> 上一补丁为 v0.505.1（S133 测试稳定性）：在记录 S133 `final_pbo` 前有限轮询 CONSUMER.INFO（10s、20ms）直到 `ack_floor_consumer_seq=5`、`num_ack_pending=0` 等最终状态，消除官方 reference ACK 处理与快照竞态；生产代码、事件内容与计数不变。
> 当前补丁为 v0.517.1（S66 测试稳定性）：S66 `connz_sort_subscriptions_detail_and_filters` 场景在关闭 alice 前显式 `alice_main/_alice_extra/_alice_queue.unsubscribe().await` 并 `alice.flush().await`，避免 UNSUB 与 close 竞态导致 closed 记录 subscriptions 0/3 差异；生产代码、事件内容与计数不变。
> 当前增量为 v0.543.0（S180）：新增 JetStream 消息调度（`allow_msg_schedules`）。`js_validate_publish_schedule` 镜像上游 `checkMsgHeaders` 消息调度分支：禁用 10188、`@at` RFC3339 模式（仅支持一次性 @at，其它模式 10189）、UTC 时区（其它/空 10223）、调度 TTL 10191/`allow_msg_ttl` 10166、rollup 10192、target 10190、source 10203、scheduler/`Nats-Schedule-Next: purge` 10212；有效调度且无 `Nats-Rollup` 时自动补 `Nats-Rollup: sub`。`js_store_message` 处理 `Nats-Schedule-Next: purge`：移除同流中 subject 为 `Nats-Scheduler` 的其他消息，重算 first_seq/first_ts/last_ts，并调用 `js_purge_stream_consumers(stream, scheduler)`，等价上游 `processJetStreamMsgWithRollup` 的 `purgeLocked(Subject: scheduler)`。后台 10ms tick 新增 `js_fire_due_schedules` 扫描到期 `@at`：复制调度头/payload，`js_remove_headers_with_prefix` 剥离 `Nats-Schedule` 与 `Nats-Expected-`，删除 `Nats-Msg-Id`/`Nats-TTL`/`Nats-Rollup`，追加 `Nats-Scheduler`、`Nats-Schedule-Next: purge` 与可选 `Nats-TTL`/`Nats-Rollup`（调度原始值），经 `js_store_message` 存入目标并调用 `js_push_new_messages`。尚未实现 `@every`/cron、非 UTC 时区、`Nats-Schedule-Source` 内容解析与时间轮持久化；边界见 S180 文档。
> 上一增量为 v0.542.0（S179）：修复普通用户发布 `Nats-Rollup: sub` 的消费者 purge 语义。`js_store_message` 的 rollup sub 分支改为记录 `rollup_sub_purge`，仅移除同 subject 旧消息（不再手工 `js_terminate_pending_for_removed_message`）；在插入新消息、执行 limits、更新 `last_seq/last_ts/first_seq/first_ts` 与 dedup 之后调用 `js_purge_stream_consumers(stream, subject)`，等价上游先 `StoreMsg` 新消息后 `processJetStreamMsgWithRollup(subject, rollupSub, keep=1)` → `purgeLocked` → `consumer.purge`，helper 以已含新消息的流状态计算 start/filtered_first。rollup all 分支保持既有 `clear + js_purge_all_consumers(last_seq+1)`。
> 上一增量为 v0.541.0（S178）：补齐删除标记的消费者语义并验证边界。`js_purge_stream_consumers(stream, purge_subject)` 抽取原 STREAM.PURGE 处理器中的 `stream.purgeLocked -> consumer.purge` 等价逻辑（filtered_first、do_purge/is_wider/start、`next_seq`/`delivered_stream_seq`/`ack_floor_stream_seq` 推进、pending 清理与 `ack_last_active`），STREAM.PURGE 处理器改为调用该 helper；`js_expire_stream` 插入 marker 后重算 `first_seq/first_ts` 并调用 `js_purge_stream_consumers(stream, &removed.subject)`，等价上游 marker 存储 → `processJetStreamMsgWithRollup(subject, rollupSub, keep=1)` → `purgeLocked` → `consumer.purge`。修复从未交付旧消息的 pull 消费者在 marker 写入后应为 `delivered 0/1`、`ack_floor 0/1` 的差异。同 subject 多条消息仅最后一条到期生成 marker；`KV-Operation: PURGE` 消息按 `js_is_subject_delete_marker` 视为 marker，到期仅删除。
> 上一增量为 v0.540.0（S177）：实现 JetStream `StreamConfig.subject_delete_marker_ttl` 运行期删除标记。发布匹配流后，若消息 TTL>0、SDM 整秒数>0、`max_msgs_per_subject != 1` 且 TTL<SDM，则以 `js_remove_header`/`js_set_header` 复刻 `removeHeaderIfPresent`+`genHeader` 把 `Nats-TTL` 改写为整数秒下限。`js_expire_stream` 改为返回新建 marker 的 subject 列表：对到期消息升序移除并终止 pending；若消息是 marker（`Nats-Marker-Reason` 非空或 `KV-Operation: PURGE`）仅删除；否则若流内无同 subject 其他消息，则以 `next_seq` 插入空 payload marker（同 subject、`Nats-Marker-Reason: MaxAge`、`Nats-TTL: {js_go_duration_string(sdm 秒数×1s)}`、`Nats-Rollup: sub`）并更新 last_seq/last_ts；marker 到期不再生成新 marker。后台 tick、`handle_js_api` 起始扫描与 `State::js_expire_for_subject` 对 marker subject 调用 `js_push_new_messages`，后台变更判定扩展为 messages.len/last_seq/next_seq。
> 上一增量为 v0.539.0（S176）：实现 JetStream `StreamConfig.sealed` 发布拒绝运行期并解耦核心投递。`publish_client_message` 在流匹配后（`stream_target = (name, allow_counter, allow_ttl, sealed)`）先调用一次 `publish_with_responders` 投递原消息（原 reply/headers/payload），再进行 JetStream 校验，成功路径不再第二次投递，因此 sealed、limits/headers 拒绝、duplicate 的原消息都到达核心订阅（上游 `processInboundClientMsg` 独立匹配核心订阅与流内部订阅）；sealed 流在 counter/TTL/expected-sequence 校验前通过 `js_send_publish_error` 返回 400/10109 `invalid operation on sealed stream`（`no_ack=true` 时静默）且不入库。
> 上一增量为 v0.538.0（S175）：实现 JetStream StreamConfig `no_ack` 运行期发布响应抑制。`publish_client_message` 在流匹配后读取 `no_ack`：`js_send_publish_error` 对流 `no_ack=true` 直接返回，抑制计数器/TTL/大小/limits 等经该 helper 的全部发布错误；expected last subject sequence 的两个直发响应（10071/10193）读取流 `no_ack` 后跳过；`publish_config` 元组携带 `no_ack`，rejection（期望流/期望 last sequence/rollup/limits）与 duplicate PubAck 响应分支加 `!no_ack` 守卫；入库后成功 PubAck（含 counter val）在流 `no_ack=true` 时跳过 `publish_internal`；入库、去重、计数、TTL、限制判定、原消息核心投递（保留 reply）、消费者信号与 republish 均保持不变。
> 上一增量为 v0.537.0（S174）：实现 JetStream StreamConfig republish 运行期重新发布。`js_store_message` 在输入 subject_transform 后的存储 subject 上按 `republish.src/dest` 通过 `js_transform_subject` 计算目标，目标非法发布 subject 或 `js_reserved_deliver_subject` 时抑制重发布（消息仍入库）；存储前取同 subject 仍存在消息最大 seq 作为 `Nats-Last-Sequence`；`js_republish_headers` 保留原头并追加 `Nats-Stream/Nats-Subject/Nats-Sequence/Nats-Time-Stamp/Nats-Last-Sequence`，`headers_only` 追加 `Nats-Msg-Size` 且 payload 为空；`js_store_message` 返回 `JsStoreOutcome { stream, seq, stored_subject, republish }`；重发布由 `js_internal_publish_client`（伪 `ClientShared`，id `u64::MAX`）调用 `publish_client_message` 递归完成（无 reply），核心订阅与跨流捕获走正常发布路径；interest-retention 无兴趣跳过路径不重发布。
> 上一增量为 v0.536.0（S173）：修复 ack_policy=none 消费者交付语义。pull 路径 `js_consumer_next` 新增 ack_none 判定：可用名额改为 `usize::MAX`（上游 `o.maxp > 0` 才限流）；交付新消息时若 ack_none 不写 pending，按上游 AckNone 的 `adflr=dseq/asflr=seq` 将 `ack_floor_consumer_seq`/`ack_floor_stream_seq` 置为本次交付值，仍通过 `ack_reply_subject` 生成 reply（上游 deliverMsg 对 ack-none 同样设置 `pmsg.reply=ackReply`）。push 路径 `js_push_deliver` 在 ack_none 交付时同样将 ack_floor 置为交付值（原先仅跳过 pending）。CONSUMER.CREATE 处理器在插入 push consumer 后若 `push_bound_at_creation`（deliver_subject 已有订阅兴趣）立即调用 `js_push_deliver`，使先订阅后创建 consumer 时历史消息立即交付（原先需等下一次发布信号）。测试调整：`tests/jetstream.rs` 的 KV ordered consumer（ack_policy=none）ack_floor 断言由 0 更新为交付值 2（stream_seq 5）以匹配上游。官方 S173 探针一致；其余 ack-none 组合边界见 S173 文档。
> 上一增量为 v0.535.0（S172）：实现 JetStream StreamConfig `subject_transform` 运行期输入变换。`js_store_message` 在按原始 subject 找到流后调用新增 `js_stream_input_subject`/`js_transform_subject`：dest 为空不变换、src 为空按 `>`、`>`→`>` 原样、发布 subject 字面量校验、`js_subject_is_subset_match(subject, src)`；适用时 `js_transform_tokenized_subject` 复刻上游 TransformTokenizedSubject：逐 dest token（NoTransform 原样、`>` 断点、token 间 `.`）、`$N`/`{{wildcard(i)}}`、`partition`（FNV-1a 32-bit 哈希，key=指定源 token 拼接或全部 token 用 `.` 连接，n=0→`0`）、`splitFromLeft/Right`、`sliceFromLeft/Right`、`split`、`left/right`、`random`（fastrand）、dest 末 token 为 `>` 时从 `len(src tokens)-1` 起追加发布 token。变换后 subject 用于存储、`max_msgs_per_subject`、rollup 匹配、Interest 的 `has_interest`、消费者推送信号、MSG.GET 与交付；调用方 `publish_with_responders` 仍用原始 subject（核心订阅原始 subject），`js_push_new_messages` 改为接收返回的 stored_subject。`JsMappingFunction` 恢复 `int_arg`/`string_arg` 供运行期；修正 `splitFromRight`/`sliceFromRight` 词首大小写位置（索引 9）。`js_store_message` 返回 `(stream, seq, stored_subject)`。republish 运行期与 strict import 未实现（边界）；官方 S172 15 用例一致。
> 上一增量为 v0.534.0（S171）：补齐 JetStream StreamConfig mirror/sources 跨流语义。`handle_js_api` 的 STREAM.CREATE 在既有 subjects 重叠检查后读取 payload `pedantic` 并调用新增 `js_validate_stream_cross_stream`：mirror（external 为空）通过 `js_stream_source_subjects` 查找 `state.js_streams` 中已存在源流，`0 < mirror.max_msg_size < origin.max_msg_size` → 400/10030；pedantic 且 mirror_direct != origin.allow_direct → 400/10157 `pedantic mode: origin stream has direct get set, mirror has it disabled`，否则 `config.mirror_direct = origin.allow_direct`（非 pedantic 覆盖请求值；源流不存在保持请求值）。sources（external 为空）目标流存在且 `0 < stream.max_msg_size < target.max_msg_size` → 400/10046。external 前缀：`deliver` 非合法字面量 subject → 400/10024；与 streamSubs（所有非 external 目标流 subjects）检查 `SubjectsCollide(subject, "{prefix}.{subject}")` → 400/10022；`api` 非合法字面量 → 500/10052 `stream external api prefix "<prefix>" must be a valid subject without wildcards`；`SubjectsCollide(prefix, "$JS.API")` → 400/10021。source/mirror 图 BFS（`js_stream_graph_node` 提取 name/subjects/mirror/sources；visited 按 name）：source 边访问到 visited → `filter_subject` 为空或当前节点 subject 与 filter collide → 500/10052 `detected cycle`；mirror 边访问到 visited 即 500/10052；不存在目标不入队。本轮仅单节点查找，集群 stream assignment 查询、file 目标流、UPDATE 路径与 mirror/source 运行期复制/溯源未实现（边界）；官方 S171 5+21+7 探针一致。
> 上一增量为 v0.533.0（S170）：补齐 JetStream StreamConfig mirror/sources 配置内在语义校验。新增 `js_validate_stream_source_semantics`（mirror：first_seq>0→10143、sources 非空→10031、counter→10173、atomic→10198、batched→10209、schedules→10186、consumer 规则→10213、filter+transforms→10150、marker TTL>0→500/10052 `subject delete markers forbidden on mirrors`、transform 源非法→10151、`js_validate_mapping` 错误→10154、`js_subjects_collide` 重叠→10152、external 为空时资产名→10142；sources：allow_msg_schedules→10187、name 资产名→10141、`composeIName()` 重复→10140、filter+transforms→10144、filter/transform 源非法→10145、`js_validate_mapping` 错误→10146、transform 源 `subjectIsSubsetMatch` 重叠→10147、consumer 规则→10215、`composeCName()` 重复→10216）、`js_subject_is_literal`、`js_source_compose_iname`、`js_source_compose_cname`；`duplicate_window` 默认改为仅在无 mirror/sources 时补（末尾兼容归一化块同样条件，显式 0 删除），INFO 省略。跨流 max_msg_size/mirror_direct 继承、external 前缀/环检测与 mirror/source 运行期复制/溯源未实现（边界）；官方 S170 37+8 探针一致。
> 上一增量为 v0.532.0（S169）：补齐 JetStream StreamConfig mirror（`*StreamSource`）与 sources（`[]*StreamSource`）嵌套解码。新增 `js_stream_source_unknown_field`（StreamSource 7 字段白名单 + `subject_transforms` 元素 `src`/`dest` + `external` `api`/`deliver` + `consumer` `name`/`deliver_subject` 的 strict 嵌套未知键扫描）与 `js_validate_stream_source_fields`（name/filter_subject string、opt_start_seq uint64（数字错误保留字面量）、opt_start_time *time.Time（非字符串 time.Time；非法 RFC3339 复用 `js_go_rfc3339_parse_error`）、subject_transforms []server.SubjectTransformConfig（元素错误路径含索引，src/dest string，null 元素归一化零值）、external *server.ExternalStream（api/deliver string，缺失/null 补空）、consumer *server.StreamConsumerSource（name/deliver_subject string，null 删除））；`js_validate_stream_create_config_fields` 末尾校验 mirror 非对象 → 10025 server.StreamSource、sources 非数组 → 10025 []*server.StreamSource、元素非对象 → 10025 `into StreamConfigRequest.sources.<index> of type server.StreamSource`（无 Go struct field 短语）。subjects 默认条件改为仅当无 mirror 且无非空 sources；mirror 存在且 subjects 非空 → 400/10034 `stream mirrors can not contain subjects`；末尾归一化删除 mirror:null、sources:null/[]。镜像/溯源运行期行为与其余 checkStreamCfg mirror/source 语义未实现（边界）；官方 S169 36+13 探针一致。
> 上一增量为 v0.531.0（S168）：补齐 JetStream StreamConfig subject_transform 映射函数与 ValidateMapping/NewSubjectTransform 完整配置校验。新增 `js_subject_info`（主体 token/pwc/fwc 分析）、`js_mapping_function_token`（`{{...}}` 形状）、`js_mapping_function_args`（逐词首字母大小写不敏感的函数名与参数匹配）、`js_mapping_args`（逗号+ASCII 空白分割）、`js_mapping_parse`（`$N` 旧式占位、wildcard/partition/splitFromLeft/splitFromRight/sliceFromLeft/sliceFromRight/right/left/split/random 参数校验）、`js_is_account_mapping_function`（account-hash/-import/-leaf-remote 拒绝）、`js_mapping_known_function`、`js_validate_mapping`（复刻 ValidateMapping 的 token 循环：空/after `>`、account、未知函数、空白；再调用 NewSubjectTransform）与 `js_new_subject_transform_error`（复刻 NewSubjectTransform 非严格校验：dest pwc/fwc 不匹配→invalid subject；源含 pwc/fwc 时逐 dest token 索引 ≤ npwcs，否则 `wildcard index out of range in <token>: [n]`；源无 pwc/fwc 时仅 random/partition）。transform 错误统一 400/10156 `stream transform: <err>`，republish 失败统一 500/10052 not valid；合法映射函数原样投影 INFO。映射函数的消息实际变换/转发与 strict import 未实现（边界）；官方 S168 26+6 探针一致。
> 上一增量为 v0.530.0（S167）：补齐 JetStream StreamConfig subject_transform 与 republish 语义校验。`js_parse_create` 末尾在 subjects 校验之后新增：transform 源 `!IsValidSubject` → 400/10155 `stream transform source: invalid subject <src>`；目标非法 → 400/10156 `stream transform: invalid mapping destination: invalid transform`；候选精简 `js_new_subject_transform_valid`（src 空等价 `>`、dest 不得含 `*`、src/dest 的 `>` 存在性一致）失败 → 400/10156 `stream transform: invalid subject`。republish 空 src 非 pedantic 置 `>`、pedantic → 400/10157 `pedantic mode: republish source can not be empty`；`>`→`>` 且单 subject 等于 transform src 时 pedantic → 10157 `pedantic mode: implicit republish based on subject transform`，否则 src/dest 替换为 transform dest；`js_subjects_collide(dest, subject)` → 500/10052 `stream configuration for republish destination forms a cycle`；republish `NewSubjectTransform` 失败 → 500/10052 `stream configuration for republish with transform from '<src>' to '<dest>' not valid`；归一化 src/dest 写回。映射函数 token/占位符与完整通配符规则未实现（边界）；官方 S167 16+5 探针一致。
> 上一增量为 v0.529.0（S166）：补齐 JetStream StreamConfig subject_transform（server.SubjectTransformConfig：src/dest string）与 republish（server.RePublish：src/dest string、headers_only bool）的嵌套解码。`js_validate_stream_create_config_fields` 末尾新增类型校验与缺失字段归一化；`js_stream_create_unknown_field` 扩展 strict 下 transform/republish 嵌套未知键；`js_parse_create` 末尾删除 null transform/republish。官方 S166 17 个 raw CREATE（6 成功 + 11 错误）+ 6 个 INFO 与官方一致。边界：仅单机单账户 memory raw CREATE/INFO、默认 strict；transform 的 IsValidSubject/ValidateMapping、republish 空 src 归一化/pedantic/循环检测/NewSubjectTransform 语义未实现（探测确认 s166b.*→s166b.out.* 触发 10156 stream transform: invalid subject）；未验证 UPDATE、typed async-nats、集群/多账户；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.528.0（S165）：补齐 JetStream StreamConfig placement（cluster string、tags []string、preferred string）解码与 preferred 限制。`js_validate_stream_create_config_fields` 新增 placement 类型校验（server.Placement、placement.cluster/preferred string、placement.tags []string、元素 `StreamConfigRequest.placement.tags.<index> of type string`，tags null 元素→空串），`js_stream_create_unknown_field` 扩展 strict 下 placement 嵌套未知键（并修复 consumer_limits 查找的提前返回）；`js_parse_create` 末尾新增归一化：null/{} /空串/preferred 空/ tags:null → 省略 placement，tags:[] 保留空 placement 对象，preferred 非空 → 500/10052 `preferred server not permitted in placement`。官方 S165 20 个 raw CREATE（8 成功 + 12 错误）+ 8 个 INFO 与官方一致。边界：仅单机单账户 memory raw CREATE/INFO、默认 strict；未验证集群调度、非严格嵌套未知键、大小写字段名、UPDATE、typed async-nats、file/集群；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.527.0（S164）：补齐 JetStream Stream 特性约束矩阵并修正检查顺序。`js_parse_create` 在解码校验后新增 sealed（500/10052）与 mirror_direct 无 mirror（`stream has no mirror but does have mirror direct`）前置检查；checkStreamCfg 顺序对齐为 deny_purge&&allow_rollup → counter（移到 discard_new_per_subject 前）→ discard_new_per_subject → marker TTL → allow_msg_schedules（移到 persist async 前）→ persist_mode=async；counter 4 项、discard_new_per_subject 2 项、schedules discard、persist async 3 项文案与参考一致。官方 S164 21 个 raw CREATE（5 成功 + 16 错误）+ 5 个 INFO 与官方一致（含 sealed_with_rollup、counter_discard_new_per_order、schedules_discard_and_persist_order 首错顺序）。边界：仅单机单账户 raw CREATE/INFO、默认 strict；mirror/sources 未实现，未验证真实 mirror 下 mirror_direct、counter/schedules/persist 合法组合、UPDATE 特性限制、typed async-nats、file/cluster；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.526.0（S163）：补齐 JetStream Stream 版本元数据。`js_required_api_level` 扩展为按解码特性取最大值：`allow_batched` → 4；`allow_msg_counter`/`allow_atomic`/`allow_msg_schedules`/`persist_mode=async` → 2；`allow_msg_ttl`/`subject_delete_marker_ttl>0` → 1；否则 0。响应 metadata 中 `_nats.level`=5、`_nats.ver`=2.15.4、`_nats.req.level`=计算值；请求伪造的 `_nats.level`/`_nats.ver` 被删除后重写、`_nats.req.level` 被覆盖，用户键保留。官方 S163 12 个 raw CREATE 成功 + 12 个 INFO 与官方一致（含 counter/atomic/schedules/async persist=2、batched/atomic+batched=4）。边界：仅单机单账户 raw CREATE/INFO、默认 strict；未验证 UPDATE metadata 语义、其他 API 响应、supportsRequiredApiLevel 升级/离线、mirror/sources、集群；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.525.0（S162）：补齐 JetStream Stream name/description/metadata 长度与 replicas 校验。`js_parse_create` 在 10056 后检查 name 路径分隔符（400/10128）；`js_validate_stream_create_config_fields` 后执行 `js_is_valid_asset_name` 与 name>255、description>4096（500/10052），删除 metadata 动态键 `_nats.level`/`_nats.ver` 并计入 `_nats.req.level` 后校验键值总长>131072（500/10052），校验 replicas >5（500/10052）与 <0（400/10133）。官方 S162 14 个 raw CREATE（5 成功 + 9 错误）+ 5 个 INFO 与官方一致。边界：仅 memory stream、raw CREATE/INFO、默认 strict、单机单账户；未验证 name 含 `.`/空白路由、metadata UTF-8 字节细节、`_nats.level`/`_nats.ver` 请求删除探针、level 2/4 的 `_nats.req.level` 值、replicas 2–5 集群结果、UPDATE、typed async-nats、file/集群；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.524.0（S161）：补齐 JetStream Stream 默认 subjects 与 subject 校验。`js_parse_create` 在 subjects 缺失/null/[] 时默认 `[stream name]`；非空时逐项执行 `IsValidSubject`（`invalid subject`）、seen 重复、`>` 的 no-ack/replicas 规则、`$JS.>`/`$JSC.>`/`$NRG.>` 与 `$SYS.>` 保留命名空间（`$JS.EVENT.>`/`$SYS.ACCOUNT.>` 例外）及与后续 subject 的 `SubjectsCollide`（`subject %q overlaps with %q`）；handler 在 10058 后检查已有 stream subjects 碰撞并返回 400/10065。新增 `js_is_valid_subject`/`js_subjects_collide` 等 token 级 helper。官方 S161 26 个 raw CREATE（7 成功 + 19 错误）+ 7 个 INFO 与官方一致。边界：仅 memory stream、raw CREATE/INFO、默认 strict、单机单账户；未验证 subjects null 元素、`>`/`$SYS.>` 独立成功创建、subject_transform/republish/source、mirror/sources、UPDATE、typed async-nats、file/集群；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.523.0（S160）：补齐 JetStream StreamConfig 的 `metadata`（`map[string]string`）与 `consumer_limits`（`StreamConsumerLimits`：`inactive_threshold` time.Duration、`max_ack_pending` int）嵌套解码。`js_validate_stream_create_config_fields` 新增 metadata/consumer_limits 类型校验与归一化（metadata null 值→空串；consumer_limits null/0 子字段删除；非严格未知键删除；null→{}），`js_stream_create_unknown_field` 扩展 strict 下 consumer_limits 嵌套未知键。官方 S160 24 个 raw CREATE（11 成功 + 13 错误）+ 11 个 INFO 与官方一致。边界：仅 memory stream、raw CREATE/INFO、默认 strict、单机单账户；未验证其他嵌套结构（placement/mirror/sources/subject_transform/republish）、Unicode/转义 metadata 键、consumer_limits 语义范围、UPDATE、typed async-nats、file/集群；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.522.0（S159）：补齐 JetStream `StreamConfig` 请求 `pedantic` 的语义校验。`js_parse_create` 读取 pedantic bool 后再移除；limits `< -1` 在 pedantic 下返回 400/10157 `pedantic mode: <field> must be set to -1`、否则归一化 -1；默认 `duplicate_window` 且 `0<max_age<2m` 在 pedantic 下返回 400/10157；标记 TTL 缺 TTL/rollup 与 `allow_msg_schedules` 缺 rollup 在 pedantic 下返回 500/10052 简单文案，非 pedantic 维持自动归一化。官方 S159 18 个 raw CREATE（9 成功 + 9 错误）+ 9 个 INFO 与官方一致。边界：仅 memory stream、raw CREATE/INFO、默认 strict、单机单账户、lim.Duplicates=0 且无 mirror/sources；未验证 max_duplicate_window 限制、mirror_direct pedantic、UPDATE、typed async-nats、file/集群；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.521.0（S158）：补齐 JetStream `StreamConfig` 时间字段语义校验。`js_parse_create` 默认值循环后新增 `max_age`（负值、`0<max_age<100ms`）与 `duplicate_window`（负值、`>max_age`、`0<window<100ms`）的 500/10052 校验；`subject_delete_marker_ttl` 改为 `as_i64`，负值报错、`<1s` 报错、`>=1s` 联动 `allow_msg_ttl`/`allow_rollup_hdrs`/`deny_purge` 归一化；默认 `duplicate_window=min(max_age,2m)/2m` 经 INFO 验证。官方 S158 17 个 raw CREATE（9 成功 + 8 错误）+ 9 个 INFO 与官方一致。边界：仅 memory stream、raw CREATE/INFO、默认 pedantic=false、单机单账户；未验证 pedantic=true 语义、max_duplicate_window 服务端限制、mirror/sources 默认、UPDATE、typed async-nats、file/集群；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.520.0（S157）：补齐 JetStream `StreamConfig` 标量字段类型解码。`js_validate_stream_create_config_fields` 末尾新增 24 字段的 scalar_fields 表，按 Go string/int/int64/int32/uint64/time.Duration/bool 校验；kind 不匹配返回 400/10025 `Go struct field StreamConfigRequest.<field> of type <T>`，数值转换失败带原始数字字面量；`null` 删除键以复用默认值逻辑，INFO 投影与上游一致。官方 S157 39 个 raw CREATE（3 成功 + 36 错误）+ 3 个 INFO 与官方一致。边界：仅 memory stream、raw CREATE/INFO、默认 strict、单机单账户；未验证 array/object 输入、其他数字形式、metadata/consumer_limits/嵌套结构、duplicates 与 max_age 等语义校验、UPDATE、typed async-nats、file/集群；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.519.0（S156）：补齐 JetStream `StreamConfig` 集合与枚举字段解码。`js_validate_stream_create_config_fields` 位于 name/pedantic 校验之后、既有 subjects/storage 逻辑之前：`subjects` 标量/元素类型（`StreamConfigRequest.subjects` 与 `.index` 文案）；`retention` RAW 精确匹配、`storage` RAW 精确匹配（移除旧自定义 10003）、`discard` RAW 小写匹配并归一化、`compression` 字符串解码与 s2/none 校验（`unknown compression algorithm` 与 Go string 类型文案）、`persist_mode` RAW default/async/空匹配并移除 default/空。官方 S156 28 个 raw CREATE + 3 个 INFO（8 成功 + 20 错误）与官方一致。边界：仅 memory stream、raw CREATE/INFO、默认 strict、单机单账户；未验证 subjects 默认与元素边界、枚举 null、其余字段类型矩阵、嵌套、UPDATE、typed async-nats、集群；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.518.0（S155）：补齐 JetStream `STREAM.CREATE` 请求顶层解码与 `name` 校验。`js_decode_stream_config_request` 复刻 `StreamConfigRequest`（内嵌 StreamConfig + Pedantic）在 strict 下的空体/null/非对象/语法错误与 offset 文案；`js_stream_create_unknown_field` 检查 39 个顶层允许字段的严格未知字段；`js_parse_create` 在既有 subjects/storage 校验前校验 `name` 类型与 10056 一致性、`pedantic` 类型并从 config 移除 pedantic。官方 S155 19 个 raw 探针（2 成功 + 17 错误）与官方一致。边界：仅 memory stream、raw STREAM.CREATE、默认 strict、单机单账户；未验证 subjects 缺失默认与字段类型、枚举 RAW 解码、嵌套结构、非严格、STREAM.UPDATE、typed async-nats、集群；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.517.0（S154）：补齐 JetStream RFC3339 时间字段解码。新增 `js_go_rfc3339_parse_error` 复刻 Go `time.ParseError`（layout `2006-01-02T15:04:05Z07:00`）：逐 token、可选小数秒、Z/±hh:mm 时区、月/日/时/分/秒范围、尾随文本；接入 `ConsumerConfig.opt_start_time`/`pause_until` 的 RAW 类型预校验、`CONSUMER.PAUSE.pause_until` 与 `STREAM.MSG.GET.start_time`。非法字符串无论 deliver_policy 均在解码阶段 400/10025；修复仅在 by_start_time 返回 400/10003 及 `CONSUMER.PAUSE`/`STREAM.MSG.GET` 短文案的问题。官方 S154 34 个探针（28 CREATE + 4 PAUSE + 2 MSG.GET）与官方一致。边界：仅 memory stream、raw 请求、默认 strict、单机单账户；未验证 DIRECT.GET 时间、逗号小数、负偏移、闰秒、多错误顺序、typed async-nats、集群；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.516.0（S153）：补齐 JetStream `ConsumerConfig` 字段类型解码。`js_parse_consumer_config_with_limits` 在解析前以 RAW config 逐键执行 `js_validate_consumer_config_types`，按 Go 字段类型校验 string/bool/int/time.Duration/uint64/[]string/[]time.Duration/map[string]string/*time.Time；不匹配返回 400/10025 Go `UnmarshalTypeError` 文案（标量带 `Go struct field CreateConsumerRequest.config.<field>`，数组元素不带该短语，map 值带路径键，int/uint/time.Duration 的浮点/越界/负 uint 带数值原文）。官方 S153 38 个 raw CREATE 错误类型探针全部与官方一致。未验证 null 行为、非法时间字符串完整文案、多错误顺序、重复键、typed async-nats、集群；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.515.0（S152）：补齐 JetStream 消费者枚举与 action 的原始 JSON 字节保真。`js_parse_consumer_config_with_limits` 以 `JsOrderedJsonObject` 取 action/config 的 RAW 值：`ConsumerAction` 仅接受原始 `""`/`"create"`/`"update"`，`AckPolicy`/`ReplayPolicy`/`DeliverPolicy` 按原始字节集合匹配（失败 `can not unmarshal %q`，`"undefined"` 归一化 all），`PriorityPolicy` 按原始字节匹配（失败 `unknown priority policy: %v`）。转义合法写法（如 `"expl\u0069cit"`）按上游拒绝，错误文案保留原始反斜杠转义。官方 S152 28 个 raw CREATE 探针（6 成功 + 22 错误）与官方一致。边界：仅 memory stream、raw 新式 CREATE、默认 strict、单账户 `$G`、单机；未验证重复键、多错误优先级、其余枚举成功路径、action update 成功路径、typed async-nats、集群；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.514.0（S151）：补齐 JetStream 消费者创建请求 `CreateConsumerRequest` 顶层解码与 `stream_name` 校验。`js_parse_consumer_config_with_limits` 按 Go `unmarshalRequest` 语义处理空体/null/非对象/语法错误，strict（`shared.config.jetstream_strict` 默认 true）检测顶层与 `config` 未知字段并输出带 offset 的语法错误，非严格回退 `json.Unmarshal`；`api_subject_stream` 与 payload `stream_name` 不一致 → 400/10056。`config` 缺失/null 改为零值对象，非对象 → 10025 `server.ConsumerConfig` 类型文案；`ack_policy` 缺失默认由 explicit 修正为上游零值 none。官方 S151 strict/non-strict 两个 event（各 30 请求 + 4 INFO）与官方一致。边界：仅 memory stream、raw 新式 CREATE/INFO、pull ephemeral、单机单账户；未验证嵌套未知字段、多错误优先级、连续 JSON、update、typed async-nats、集群；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.513.0（S150）：补齐 JetStream 消费者 UNPIN API 校验。`handle_js_api` 新增 `CONSUMER.UNPIN.<stream>.<consumer>` 路由，`js_parse_consumer_unpin_request` 复刻 Go 非 strict JSON 解码（空体/语法/类型错误 10025），并按上游顺序校验空组（10025 `consumer group not specified`）、组名 10162、stream 10059、consumer 10014、`priority_groups` 未配置 10160；成功返回仅含 `type` 的 `consumer_unpin_response`。官方 S150 差分 14 个错误 + 3 个成功，1 event 与官方一致。未实现 pin 解除、unpinned advisory、`signalNewMessages`；仅 memory stream、raw 请求、单账户 `$G`、单机；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.512.0（S149）：补齐 JetStream 消费者交付策略起始位置冲突的官方差分验证。`js_select_starting_sequence` 对 `DeliverByStartTime`+`opt_start_seq` 的错误文案修正为上游 `badStart("by start time", "start sequence")` 产生的重复 `start`（`... optional start start sequence is also set`）。S149 覆盖 13 个 400/10094 与 4 个成功（all_ok、byseq_ok、bytime_ok、lastper_ok），1 event 与官方一致。仅 memory stream、raw create、ephemeral pull、explicit、单账户 `$G`、单机；未验证 seq 0/负数、空/非法时间、filter_subjects 数组、start 超范围、update、typed async-nats；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。
> 上一增量为 v0.511.0（S148）：补齐 JetStream 消费者 API action 语义。parse 顶部检查 action ∈ {"", create, update}，非法 → 400/10025 `invalid JSON: unknown consumer action: <raw>`；handler 用 `update_action = action 为空或 update` 统一 create_or_update/update：UPDATE 不存在 → 400/10149 `consumer does not exist`；CREATE 已存在且 config 不同 → 400/10148 `consumer already exists`，相同则成功；缺省 action 对已存在消费者执行更新。未覆盖显式空字符串/数字/null action、copyConsumerMetadata 细节、ephemeral/create_or_update 创建、workqueue/集群。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.510.0（S147）：补齐 JetStream 消费者 ack_wait 负值校验。`js_parse_consumer_config_with_limits` 修正 `ack_wait_zero`（仅缺失/0 走默认或删除，负值保留），并在 BackOff 负值 10184 后、ack flow_control 前检查 `ack_wait < 0` → 400/10183 `consumer ack wait needs to be positive`。未覆盖负数与 BackOff/pedantic/flow_control 组合、极端 i64、update、S146 其余 policy 值、多账户/集群。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.509.0（S146）：补齐 JetStream 消费者 deliver_policy/priority_policy 枚举解码。`js_parse_consumer_config_with_limits` 在 config 解析后校验 `deliver_policy` 的 7 个合法值（非法 → 400/10025 can not unmarshal，undefined→all），`priority_policy` 的 4 个合法值（非法 → 400/10025 unknown priority policy: `<raw>`）。未覆盖数字/null/空字符串解码文案、deliver_policy 其余合法值语义、priority_policy 其余合法值组合、priority_groups 类型错误、undefined 更新路径、S145 空 token/foo*bar/数字 policy、多账户/集群。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.508.0（S145）：补齐 JetStream 消费者 deliver 通配符与 ack/replay policy 枚举。`js_parse_consumer_config_with_limits` 在 config 解析后校验 ack_policy/replay_policy 枚举，非法 → 400/10025 `invalid JSON: can not unmarshal "<raw>"`（Go %q 文案）；push 分支在 10112/10081 前以 `contains_wildcard(deliver_subject)`（仅整 token `*`/`>`）检查 → 400/10079 `consumer deliver subject has wildcards`。未覆盖非法空 token subject 顺序、foo*bar 字面量、deliver_policy 枚举、数字/null/空字符串枚举、replay_policy=original、update、多账户/集群。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.507.0（S144）：补齐 JetStream 新式 subject filter API 校验。`js_parse_consumer_config_with_limits` 在 `subject_filter` 非空时：payload `filter_subjects` 非空 → 400/10137 `consumer with multiple subject filters cannot use subject based API`；payload `filter_subject`（缺失/空视为 ""）不等于 subject filter → 400/10131 `Consumer create request did not match filtered subject from create subject`；匹配时继续并保留 INFO filter_subject 投影。未覆盖空字符串与缺失区别、subject filter 与其他错误优先级、update、typed async-nats API、file/集群、多账户。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.506.0（S143）：补齐 JetStream 消费者名称/描述长度与 durable 资产字符。`js_parse_consumer_config_with_limits`：`description.len > 4096` → 400/10107 `consumer description is too long, maximum allowed is 4096`；有效 consumer name 先校验资产字符 → 500/10052 name 文案，payload `durable_name` 再校验 → 500/10052 durable 专属文案；资产校验前移到 Direct 守卫与 10132 之前；parse 末尾 durable 长度 >255 → 400/10102 `consumer name is too long, maximum allowed is 255`。未覆盖多字节 UTF-8/更新路径/ephmeral 名长度/多账户/集群。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.505.0（S142）：补齐 JetStream 消费者采样频率与 Direct 模式守卫。`js_parse_consumer_config_with_limits`：`sample_freq` 非空时 `strip_suffix('%')` 后按 i64 解析，解析失败或负值 → 400/10095 `failed to parse consumer sampling configuration: {err}`（复刻 Go strconv.Atoi 文案；负值 `<nil>`）；`direct=true` 时无 `deliver_subject` → 400/10090 `consumer direct requires a push based consumer`，payload `durable_name` 非空 → 400/10091 `consumer direct requires an ephemeral consumer`。仅实现 Direct 非法守卫，未实现合法 Direct 投递语义。未覆盖采样实际生效、更新路径、合法 Direct、多账户/集群。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.504.0（S141）：补齐 JetStream 消费者 filter 合法性/重叠与 metadata 长度。`js_parse_consumer_config_with_limits` 在 filter 组装后构造有效 filter 列表（非空 `filter_subjects`，否则 `filter_subject`），逐条 `is_valid_subject` 非法 → 500/10052 `invalid subject`，两两 `filter_covers(other, subject)` 重叠 → 400/10138 `consumer subject filters cannot overlap`；metadata 追加 `_nats.level`/`_nats.req.level`/`_nats.ver` 后按 key+value 字符和 >131072 → 400/10135 `consumer metadata exceeds maximum size of 128KB`；有效名称与 payload `durable_name` 非空不等 → 400/10132（API 路径由 S140 的 10017/10018/10020 先行拦截）。未覆盖 filter 与 stream subjects 包含关系、update 路径、metadata 恰好 128KB 边界（候选静态键比上游多 2 个，差 27 字节）、多账户/集群。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.503.0（S140）：补齐 JetStream 消费者 API 名称路由语义。`JsConsumerLimitContext` 新增 `api_consumer_name`/`api_durable_route`/`api_legacy_ephemeral`；`handle_js_api` 区分 `CONSUMER.DURABLE.CREATE.*.*`（恰好 7 token，非 7 token 形状不匹配官方订阅而静默）、`CONSUMER.CREATE.*`（5 token 旧式 ephemeral）与 `CONSUMER.CREATE.*.>`（6+ token 新式）。新式/durable 路由以 subject token 为 `Config.Name`（忽略 payload name）；payload `durable_name` 非空且与 subject 不一致 → 400/10017；durable 路由 payload `durable_name` 为空 → 400/10018；旧式 ephemeral payload 带 `durable_name` → 400/10020；名称含 `/`/`\` → 400/10127（subject 名或旧式 payload name）；随后 S139 名称资产/默认/limits 校验。未覆盖带 filter 新式 subject、no_responders 503、随机 ephemeral 名、10016 与 update 路径。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.502.0（S139）：补齐 JetStream 消费者校验。`JsConsumerLimitContext` 新增 `stream_subjects`（Clone/Default）；`js_is_valid_asset_name` 校验有效 consumer name（空白、`.`、`*`、`>`、`\`、`/` 拒绝）→ 500/10052；`num_replicas<0` → 400/10133；`handle_js_api` 对 subject 派生的 consumerName 含 `/` 或 `\` → 400/10127，对单机 `num_replicas>1` → 500/10074；push 分支按上游顺序校验 `deliver_subject` 非法/保留 → 400/10112、与任一 stream subject 匹配（`subject_matches_filter`）→ 400/10081、`max_waiting != 0` → 400/10080，随后 heartbeat/flow_control 校验。`max_waiting`：push 仅移除 0（负值先经 S136 归 0），正值保留至校验；pull 负→0→512、0→512、显式正值保留。未覆盖 payload name/durable 与 subject 不一致的语义与 file store。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.501.0（S138）：补齐 JetStream 消费者 server/stream limits 的默认与校验。`handle_js_api` 构造 `JsConsumerLimitContext`（`shared.config.jetstream_max_ack_pending`/`jetstream_max_request_batch` 与 stream `consumer_limits` 的 `max_ack_pending`/`inactive_threshold`）传给 `js_parse_consumer_config_with_limits`。默认：max_ack_pending==0 时 pedantic 且 stream 限制 >0 → 10157 `max_ack_pending must be set if it's configured in stream limits`，否则取 stream 限制；inactive_threshold==0 同理（pedantic `inactive_threshold must be set if it's configured in stream limits` 或取 stream 限制），随后临时消费者仍为 0 → 5s；!ack_none 且 max_ack_pending 仍为 0 → 1000 且被 server max_ack_pending（>0 且 <1000）压小；ack none 的 0 移除；pull 且 max_batch==0 且 server max_request_batch>0 → pedantic 10157 `max_request_batch must be set if it's JetStream limits are set`，否则取 server 限制。校验：pull max_expires<1ms → 10115；pull max_batch 超 server 限制 → 10125；max_ack_pending 超 server/stream 限制 → 10121（server 先）；inactive_threshold 超 stream 限制 → 10153（Go duration）。未覆盖更新路径、account 限制与 file store。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.500.0（S137）：补齐 JetStream pull 请求级限制的官方差分并修复 Go 时长文案。上游 `processNextMsgRequest` 在 `nextReqFromMsg` 后按 batch → expires → bytes 顺序检查 `max_batch`/`max_expires`/`max_bytes`，超限向 reply 发送仅含状态行的 `NATS/1.0 409 <desc>\r\n\r\n`（空 payload）；`MaxRequestExpires` 的文案使用 Go `time.Duration.String()`。候选 `js_consumer_next` 的 `request_limits` 已按相同顺序发送 409；本轮重写 `js_go_duration_string` 为 Go 非负时长语义：<1s 用 ns/µs/ms（µs/ms 至多 3/6 位小数去尾零），≥1s 用 h/m/s 且秒小数至多 9 位去尾零（`1s`、`1.5s`、`500ms`、`1m30s`、`1ms`、`1.5ms`）。未覆盖 priority 组合、等待队列、大负载 max_bytes 精确扣减与 file store。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.499.0（S136）：按上游 `setConsumerConfigDefaults` 补齐 JetStream 消费者配置越界字段的 pedantic 校验与非 pedantic 归一化。`js_parse_consumer_config` 在 `is_durable` 之后、临时消费者 `inactive_threshold` 默认之前按上游顺序检查：`max_deliver < -1` → pedantic 10157 `max_deliver must be set to -1`，否则 -1；`max_waiting < 0` → `max_waiting must not be negative`，否则 0（pull 再默认 512）；`max_ack_pending < -1` → `max_ack_pending must be set to -1`，否则 -1；`max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout < 0` → 各字段 `must not be negative`，否则移除字段（等价 0/omitempty）。`priority_timeout`/`max_batch`/`max_expires`/`max_bytes` 加入通用零值移除，显式 0 同样省略。未覆盖更新路径、limits、临时 5s 与 file store。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.498.0（S135）：实现 JetStream pedantic 消费者配置的 backoff/AckWait 一致性校验。`js_parse_consumer_config` 先按 explicit/all 为空 `ack_wait` 补 30s 默认，再在 `pedantic=true` 且 `backoff` 非空时比较 `ack_wait` 与 `backoff[0]`（nanos），不等返回 400/10157 `pedantic mode: first backoff value has to equal batch AckWait`；随后非 pedantic/匹配情况仍由 `backoff[0]` 覆盖 `ack_wait`。创建与更新共用该解析函数（上游 `setConsumerConfigDefaults` 先于 `checkConsumerCfg` 的 10184/10116）。未覆盖其他 pedantic 校验、负值/backoff[0]=0 的 pedantic 组合、并发与 file store。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.497.0（S134）：补齐 JetStream `ConsumerConfig.backoff` 与 `max_deliver` 耗尽、delayed NAK 的交互验证（生产代码沿用 v0.496.0）。`pending.deliveries >= max_deliver` 时标记 exhausted、不再重投递；`-NAK {"delay":...}` 的 `pending.redeliver_at` 优先于 backoff；红投递后 `pending.deliveries` 递增，下一次按 `backoff[min(deliveries-1,len-1)]` 选择延迟（NAK 后 count 3 等待约 900ms 而非 backoff[0]=500ms）。未覆盖 pull 的 NAK/backoff 耗尽与耗尽后 floor/num_redelivered 投影。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.496.0（S133）：补齐 JetStream Pull consumer backoff 调度校验与更新配置行为。`js_apply_consumer_update` 复制/清除 `backoff`（此前更新请求既不改配置也不清除）；更新请求经 `js_parse_consumer_config` 校验 10184/10116 并归一化 `ack_wait`；S132 的 `js_pending_effective_delay` 在 pull pending due 判定中按 `backoff[min(deliveries-1, len-1)]` 生效（末段封顶）并获官方验证。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.495.0（S132）：实现 JetStream `ConsumerConfig.backoff` 调度、AckWait 归一化与校验，并修复创建 push consumer 时已有交付兴趣未绑定（`push_bound`）的问题。`js_parse_consumer_config` 以 `backoff[0]` 覆盖 `ack_wait`、负值 10184、长度 10116；`js_pending_due(pending, now, config, ack_wait)` 按 `backoff[min(deliveries-1, len-1)]` 计算每条 pending 延迟（push 到期/交付与 pull 重投递判定）；`handle_js_api` 创建路径按现有交付兴趣初始化 `push_bound`。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.494.0（S131）：补齐 JetStream WorkQueue consumer 校验并修复候选缺失。`handle_js_api` 创建路径：push+ack none+max_ack_pending>0 → 10082；WorkQueue 下 pull+ack none → 10084、ack_policy 非 explicit/flow_control → 10098、deliver_policy≠all → 10101、已有消费者时新消费者无过滤 → 10099、任一既有消费者无过滤或过滤相交 → 10100；更新路径：无过滤且 consumers.len()>1 → 10099、其他消费者无过滤或滤相交 → 10100。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.493.0（S130）：补齐 JetStream `ack_policy=flow_control` 下由窗口半满触发的 FC 与响应头 AckAll 组合验证（生产代码沿用 v0.492.0）。初始 `maxpb=2MB`、`pblimit=32MB`；`pbytes > maxpb/2` 且 fcid 空时发送 FC；响应时窗口翻倍、`pbytes-=fcsz`、清 fcid/fcsz 并按 Last-Consumer/Last-Stream 执行 AckAll；心跳再触发尾批 FC。未覆盖 fcid 存在时 `pbytes-fcsz>=maxpb` 的 fcsz 扩展、持续 ramp 到 32MB、批量预选精确窗口截断。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.492.0（S129）：补齐 JetStream Interest retention 下两个 `ack_policy=flow_control` 消费者的 FC AckAll 消息移除，并修复空过滤兴趣语义。`js_store_message` 的 `has_interest` 与 `js_remove_interest_message_if_acked` 均改用 `js_subject_matches_filters`（无过滤＝匹配全部），Interest retention 仅在任一消费者过滤匹配主题时存储消息、且仅在所有感兴趣消费者都不再需要 ACK 时移除；两消费者各自经 FC 响应头 AckAll 推进 floor 后，消息在第二个消费者确认时移除。未覆盖不同/重叠过滤、多主题、queue 订阅、file store、集群。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.491.0（S128）：补齐 JetStream `ack_policy=flow_control` 在 WorkQueue retention 下的 FC AckAll 消息移除验证（生产代码沿用 v0.490.0，不新增生产代码）。FC 响应头的 AckAll 经 `js_flow_control_ack_all` 返回被删除 pending 序号与 `lsseq`，再由 `js_remove_interest_message_if_acked` 的 workqueue 分支从 `stream.messages` 移除并推进 `first_seq`；WorkQueue 中未确认的尾消息保留。仅验证该 retention 路径，Interest retention 未覆盖。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.490.0（S127）：实现 JetStream `ack_policy=flow_control` 的 EOS FlowControl 定时器。`JsConsumer.flow_eos_deadline` 在 `js_push_deliver` 交付批次结束后对 `ack_policy=flow_control && idle_heartbeat>1s` 设为 `now+1s`；维护循环 `js_push_flow_control_eos` 在 `js_push_heartbeats` 前到期清除 deadline，仅在 AckFlowControl、pending 非空、fcid 为空且交付主题有兴趣时发送 `100 FlowControl Request`（设置 fcid/fcsz），并把 `next_push_heartbeat` 重置为 `now+heartbeat`。未覆盖连续延迟发布下的 fct.Reset 间隔行为。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.489.0（S126）：实现 JetStream `ack_policy=flow_control` 的 FC 响应头 AckAll 与 pending/心跳触发 FC。`publish_client_message` 将 headers 传入 `js_flow_control`，解析 `Nats-Last-Consumer`/`Nats-Last-Stream` 并调用 `js_flow_control_ack_all`（floor 推进到 lsseq/ldseq、删除 pending<=lsseq、pending 空回落 delivered、retention ack）；`pending_after` 逐条对齐上游 `len(pending)>=maxp` 触发；`js_push_heartbeats` 在心跳后发送 `100 FlowControl Request`。未实现心跳大于 1s 的 1s EOS 定时器与精细窗口扩展。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.488.0（S125）：实现 JetStream `ack_policy=flow_control` 的配置默认值、校验与 ACK 主题抑制。`js_parse_consumer_config` 解析顶层 `pedantic`，非 pedantic 时写入 `flow_control=true`/`idle_heartbeat=1s`，AckWait 默认只给 explicit/all；按序返回 10218/10219/10052(500)/10220/10221/10222；`js_ack` 对 flow_control 消费者直接返回（含 +NXT）；`js_ack_wait_duration` 对 none/flow_control 返回 0，`js_pending_due` 在 0 时返回 false。FC 响应头驱动 AckAll、pending 触发 FC 与 EOS/心跳触发 FC 未实现。依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准。
> 上一增量为 v0.487.0（S124）：补齐 JetStream flow control v2 的空 domain `_` 与错误 fcid 边界（生产代码沿用 v0.486.0）。`js_push_flow_control_subject`/`ack_reply_subject` 在 domain 为空时使用 `_`；`js_flow_control` 只在 subject 等于当前 fcid 时更新窗口并恢复投递，错误 fcid 被忽略。仅验证该边界，不改变 S122/S123 窗口算法。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.486.0（S123）：补齐 JetStream flow control v2 subject（`js_ack_fc_v2`）。`js_push_flow_control_subject` 在 `State.js_ack_format_v2` 开启时生成 `$JS.FC.<domain>.<accountHash>.<stream>.<consumer>.<4位base62>`（domain 空 `_`、账户 `$G` 哈希 `szMpdrwD`），否则保持 v1；`js_flow_control` 兼容 5-token v1 与 7-token v2 解析；与既有 v2 ACK 共用 flag/domain。仅验证 explicit ACK 单窗口单 FC。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.485.0（S122）：补齐 JetStream push flow control 与配置校验。`JsConsumer.flow_*` 跟踪 pblimit=32MB、初始 maxpb=2MB 与 pbytes；每投递累计 deliver subject+ACK reply+headers+payload，过半窗口发送 `$JS.FC.*` FlowControl Request，pbytes>maxpb 时停止投递；FC 响应匹配 fcid 后扣减 pbytes、maxpb 翻倍并恢复；idle heartbeat 附加 `Nats-Consumer-Stalled`。配置校验覆盖 push heartbeat>=100ms、FC 需 heartbeat、pull heartbeat/FC 拒绝。仅验证 explicit ACK 的单窗口单 FC 场景。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.484.0（S121）：补齐 JetStream push consumer idle heartbeat。`JsConsumer.next_push_heartbeat` 在创建时按 `idle_heartbeat` 初始化；维护 ticker 的 `js_push_heartbeats` 在有 deliver subject 兴趣时发送 `NATS/1.0 100 Idle Heartbeat` 与 `Nats-Last-Consumer`/`Nats-Last-Stream`；`js_push_deliver` 按实际投递重置定时器。仅验证 push 基础心跳，flow control/FC v2 仍未实现。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.483.0（S120）：补齐 JetStream `CONSUMER.RESET` 边界与 push 重投验证。生产代码沿用 v0.482.0；差分覆盖零值请求（空体/`{}`/`null`/`seq:0`/`seq:null`）、无效 JSON/字段类型 400/10025 与 Go 错误原文、`by_start_time` below start time、缺失 consumer/stream 超时、push consumer reset 后重新投递。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.482.0（S119）：补齐 JetStream `CONSUMER.RESET` 单机交付状态重置。`$JS.API.CONSUMER.RESET.<stream>.<consumer>` 解析 seq，按 deliver policy 校验并计算 reset_seq（seq 0 → ack floor+1），重置 pending、next_seq、delivered/ack floor、last active，重建 last_per_subject skip list，返回 consumer_reset_response + reset_seq 并唤醒 push/pull 投递。仅验证 pull consumer 的 reset flow/policy errors/last_per_subject。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.481.0（S118）：补齐 JetStream `js_ack_fc_v2` 下的 ACK v2 回复主题与 v1/v2 ACK 解析。`State.js_ack_format_v2` 缓存 feature flag；`ack_reply_subject` 在开启时生成 `$JS.ACK.<domain>.<hash($G)>.<stream>.<consumer>...`（空 domain 用 `_`），默认 flag 保持 v1；`js_ack_fields`/`js_ack`/`js_ack_inner` 兼容解析 9-token v1 与 >=11-token v2 主题。仅验证 ACK 主题与纯 ACK；`$JS.FC.*` 的 v2/flow control 未实现。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.480.0（S117）：补齐 JetStream `ACCOUNT.INFO` 的 domain 投影与默认 API 可用性。`$JS.API.INFO` handler 在 `jetstream_domain` 非空时向响应加入 `domain`（`JetStreamAccountStats.Domain`，omitempty）；默认 `$JS.API.INFO` 与 `$JS.<domain>.API.INFO` 共用该分支。仅验证 ACCOUNT.INFO 与 STREAM create。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.479.0（S116）：补齐 JetStream domain API 路由与 StreamInfo domain 投影。`publish_client_message` 识别 `$JS.<domain>.API.*` 并规范化为 `$JS.API.*`；`js_stream_info` 在 include_created 且 domain 非空时输出 domain（INFO/UPDATE/LIST 有，CREATE 无）。仅验证 STREAM 四端点。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.478.0（S115）：补齐 `CONSUMER.PAUSE` 交付抑制/到期恢复。`JsConsumer.pause_woken` + `js_consumer_is_paused`；push deliver 暂停直接返回；pull next 暂停时跳过 selection 保留 waiter；ticker `js_wake_unpaused_consumers` 在到期/恢复时唤醒 push，pull waiter 由现有周期服务；pause API 更新后置 pause_woken=false。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.477.0（S114）：补齐 `CONSUMER.PAUSE` 请求/配置/ConsumerInfo 投影。新增 pause 请求解析（仅 `{`/`[`、strict、类型/数组/截断错误）、UTC 规范化、零值清除/非零保存、paused/pause_remaining 响应与 Info 字段。当轮仅 API/配置/Info 子集，交付抑制由 S115 补齐。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.476.0（S113）：补齐 `DIRECT.GET` `multi_last` 多消息响应。`js_direct_get_multi_selection` 按 filter 取每 subject 末条、seq 去重/升序、处理 up_to_time 退一/up_to_seq/1024 上限与 404/413；multi handler 逐条递减 pending、dgb（忽略 no_hdr）、batch>0 与 max_bytes 截断，发送带 UpTo-Sequence 的 EOB。仅单账户 memory stream，无 file/集群/镜像/并发。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.475.0（S112）：补齐 `DIRECT.GET` 单消息 `start_time` 选择并验证 batch `start_time`。单消息路径在 batch=0 且 multi_last 为空时用 `js_msg_get_start_sequence` 将 start_time 转为起始 seq，再复用 seq/next 查找；batch 路径使用 S111 `js_direct_get_batch_selection` 中同一时间起点。仅单账户 memory stream，无 multi_last/up_to multi/单消息 start_time+multi_last/file/集群。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.474.0（S111）：补齐 `DIRECT.GET` batch/EOB。`JsDirectGetRequest` 保存 `max_bytes`；新增 `js_direct_get_batch_selection`（start_time/seq 起点、next_by_subj 过滤、删除跳过、batch 限制与初始 pending）与 `js_direct_get_message_headers`。batch!=0 时发送 dgb/无头消息、按 stored subject+headers+payload 累计 max_bytes、非 no_hdr 递减 pending、每帧更新 last sequence，并发送 `204 EOB`；batch>0 首条缺失 404 无 EOB，batch<0 仅 EOB，batch=0 保持单消息。仅单账户 memory stream，无 multi_last/up_to multi/单消息 start_time/file/集群。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.473.0（S110）：为 `STREAM.INFO` 增加 `subjects_filter` 计数/100000 分页与 `deleted_details`。新增 `JsStreamInfoRequest`/`js_parse_stream_info_request(payload, strict)`：仅 `{`/`[` 开头解析；strict 未知字段、数组、截断、字段类型错误返回 400/10025，且解析先于 stream lookup；`js_stream_info_with_request` 聚合内存消息的 subject 计数并过滤，设置 total/offset=max(offset,0)/limit=100000，按 BTreeMap 字典序切页，offset 超界保留请求值并省略 subjects；`deleted_details` 扫描 first..last 缺失序列写入 `state.deleted`。仅单账户 memory stream，无 file/集群/镜像/subject marker/超过 100000 多页。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.472.0（S109）：为 `DIRECT.GET` 增加上游请求校验与单消息 `no_hdr`。新增 `JsDirectGetRequest`、`js_parse_direct_get_payload`、`js_parse_direct_get_request`：无后缀空体/无选择器为 408 Empty Request，坏 JSON/类型错误为 408 Malformed Request，冲突选择器为 408 Bad Request；按 subject 后缀的请求体为空有效，携带 seq/batch/start_time/multi_last/up_to_* 等为 408 Bad Request；未知字段忽略。`no_hdr` 省略全部 headers；缺失 stream 改为 503 No Responders；`js_find_message` 忽略显式 seq 0 与空 next_by_subj，修复 last_by_subj。仅单账户 memory stream 单消息，无 batch/multi/时间选择/file/集群。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.471.1（S108）：为 `STREAM.DELETE`/`CONSUMER.INFO`/`CONSUMER.DELETE` 增加空请求校验；新增 `js_is_empty_request` 对齐上游 `isEmptyRequest`（空体、精确 `{}`、空对象为空；无效 JSON/非空对象/数组/null/空白为非空），在 lookup/删除前返回 400/10038 `expected an empty request payload`。仅单账户 memory stream，无 file/集群/proposal。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.471.0（S107）：修复 `CONSUMER.NAMES`/`CONSUMER.LIST` strict 分页与解析顺序；新增 `JsConsumerPageRequest`/`js_parse_consumer_page_request`/`js_consumer_page_error`；请求解析先于 stream 查找；非 JSON 默认 offset0，strict 未知字段/类型/数组/截断 10025；offset 负数归零并夹到 total；stream not found 与解析错误统一 shape，consumers 为 []。仅单账户 memory stream，无 file/集群/offline/missing。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.470.0（S106）：补齐 `STREAM.NAMES`/`STREAM.LIST` strict 分页请求与 subject filter；新增 `JsStreamPageRequest`/`js_parse_stream_page_request`/`js_stream_page_error`；非 JSON 默认分页，strict 未知字段/类型/数组/截断 10025；offset 负数归零并夹到 total；两 API 支持 filter 并以 `js_filters_overlap` 做 SubjectsCollide；错误响应保留分页字段与 streams null/[]。仅单账户 memory Streams，无 file/集群/offline/missing。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.469.0（S105）：修复 `STREAM.PURGE` 请求与错误语义；新增 `JsStreamPurgeRequest`/`js_parse_stream_purge_request` 对齐 `isJSONObjectOrArray`、strict JSON、seq+keep 冲突与零值归一化；`seq=0`/`keep=0`/空 filter 视为未设置，非 JSON 保持全量 purge；解析先于 stream 查找；`js_stream_purge_error` 统一错误响应含 `purged:0`。仅单账户 memory stream，无 file/集群/部分失败。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.468.0（S104）：补齐 `STREAM.MSG.GET` 请求校验、`no_hdr` 与 `start_time`；新增 `JsMsgGetRequest`/`js_parse_msg_get_request` 严格字段解析（空请求 10003、未知字段/截断/类型 10025、batch/max_bytes 与五种选择器冲突 10003），先解析后查 stream；`js_msg_get_start_sequence` 按 RFC3339 消息时间选首条，`no_hdr` 省略 hdrs；仅单账户 memory stream MSG.GET，无 file/集群/批量/multi_last 语义。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.467.1（S103）：修复 `STREAM.MSG.DELETE` 请求与错误语义；新增 `js_parse_msg_delete_request(payload, strict)`，对齐上游 `isEmptyRequest`/`s.unmarshalRequest`/`JSApiMsgDeleteRequest`：空体/空对象 10003，strict 未知字段 10025、截断 JSON `unexpected EOF`、字段类型错误 Go 文案，`seq` 默认 0；先解析请求再查 stream，缺失序列改为 400/10043 `sequence {seq} not found`。仅单账户 memory stream typed delete/Client request，无真实擦除/file/集群/pending 竞态。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.467.0（S102）：实现 JetStream 消息级 TTL；`js_message_ttl` 对齐上游 `parseMessageTTL`（Go duration ≥1s 取整秒、`never`=-1、数字回退回绕、无效 Err），发布入口对合法非零且禁用返回 10166、无效在期望/rollup/去重/计数器后返回 10165；`js_expire_stream` 逐消息从保留 header 解析 TTL，正 TTL 与 `max_age` 任一到期即删，`never` 绕过 `max_age`，并终止 pending/更新 seq。仅单账户 memory stream typed PublishMessage，无 sourced/集群/file 重启/marker/调度。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.466.0（S101）：在 JetStream 发布路径实现 `Nats-Incr` 消息计数器；`JsCounterNumber` 以字符串十进制镜像 `big.Int` 的任意精度有符号解析/比较/加法，`publish_client_message` 先返回 10171/10168/10170 再走期望/rollup 检查，计数流缺失增量在期望/rollup 后返回 10169；去重命中仍返回无 `val` 的 duplicate ack；未命中时 `js_counter_next_total` 读取同 subject 最新 `{"val":"..."}` 并累计，生成规范 payload、保留原始 `Nats-Incr` header、重查 `max_msg_size`（10054）后存储；成功 ack 带 `val`，损坏前值返回 10172。仅单账户 memory stream typed PublishMessage，无 sourced/集群/file 重启/损坏 10172 官方差分。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.465.0（S100）：重写 `js_header_value` 对齐 Go `getHeader`/`sliceHeader`，复用 `header_key_index` 精确大小写 key（CRLF 前导、紧跟冒号等），仅跳过 key 后前导空格并保留值尾随空格；期望 header、rollup、Nats-Msg-Id 与 file dedup 等调用方共用；小写保留 key 被忽略，尾随空格导致对应的 10060/10071 行为。仅单账户 memory stream typed `PublishMessage` 的 ASCII 值场景，无畸形/重复/Unicode header 或 sourced/mirror/集群/batch 语义。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.464.0（S99）：新增 `js_rollup_value` 对非空 `Nats-Rollup` 值执行小写化，预检查与 `js_store_message` 共用；`SUB`/`ALL` 正确执行按 subject/全 stream 清除后存储，`BOGUS` 等非法值返回 500/10111/"rollup value invalid: \"小写值\""。仅单账户 memory stream typed `PublishMessage` 的 ASCII 值，无 sourced/mirror/跨账户/集群/batch 或其他 header 组合语义。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.463.0（S98）：JetStream 入站分支新增 `js_headers_without_status`，按上游 `removeHeaderStatusIfPresent` 删除 `NATS/1.0` 后到首个 CR 之间的状态文本，规范化后等于 `NATS/1.0\r\n\r\n` 返回 None；随后应用 S94 的 `Nats-Request-Info` 过滤，再进入 expected/rollup/size/dedup/存储；核心订阅保留原始状态行。仅单账户 memory stream raw HPUB 200 OK 场景，无其他状态码/畸形状态行/集群/sourced/mirror/batch 语义。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一补丁为 v0.462.1（S43 测试稳定性）：仅修改 `tests/reference_differential.rs` 的 `run_s43_suite`，在两次 `raw.ack` 后轮询 `/jsz?consumers=1` 直到 `ack_floor`（1/1、2/2）、`num_ack_pending=0` 与 `num_pending`（1、0）满足期望再记录正式快照，消除官方异步 ACK 处理与 `/jsz` 观测间的竞态；生产代码、事件与计数不变，S43 定向连续 10 次通过。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.462.0（S97）：`publish_client_message` 的 JetStream 分支解析 `Nats-Expected-Last-Subject-Sequence` 与 `Nats-Expected-Last-Subject-Sequence-Subject`；覆盖非空时在已匹配 stream 内按覆盖 subject 计算最后 seq（缺失 0），与原预期不等返回 400/10071/"wrong last sequence: {actual}"；只提供覆盖而缺失 sequence 返回 400/10193/"missing sequence for expected last sequence per subject"；无 reply 也拒绝，仅 reply 非空时发送错误 ack。仅单账户 memory stream 普通带 reply 发布，未覆盖畸形容错/其他 header 组合/集群/sourced/mirror/batch。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.461.0（S96）：`JsStream` 新增 `last_msg_id`（存储/Interest 无兴趣跳过时更新为当前 `Nats-Msg-Id` 或空；自定义 file 快照持久化，旧快照从末条消息回退）；`publish_config` 加 `last_msg_id`，`expected_rejection` 在期望 stream/last sequence 后增加 `Nats-Expected-Last-Msg-Id` 10070 校验（描述含实际值，可为空）；`Nats-Expected-Last-Subject-Sequence` 改用 `js_expected_u64_header`，mismatch 无论是否有 reply 都拒绝，仅 reply 非空时发送 10071。仅单账户 memory stream 普通发布，未覆盖 purge/删除/集群/sourced/mirror/atomic batch/trace 与 subject 扩展。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.460.0（S95）：`publish_client_message` 的 stream 预检查在 `publish_config` 增加 `last_seq`，使用过滤后的 `js_headers` 校验 `Nats-Expected-Stream`（非空且不等于 stream 名 → 400/10060/"expected stream does not match"）与 `Nats-Expected-Last-Sequence`（非空十进制与 last_seq 比较，不等 → 400/10071/"wrong last sequence: {last_seq}"）；`expected_rejection` 在 rollup 之后、discard-new 之前拒绝并直接 return，不存储、不推进序列。仅单账户普通带 reply 发布，未实现 `Nats-Expected-Last-Msg-Id`、subject 扩展或 incompatible-header 组合。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.459.0（S94）：`publish_client_message` 的 JetStream 分支按上游 `removeHeaderIfPresent(hdr, "Nats-Request-Info")` 语义移除该 header（精确大小写、CRLF 前导与 `:`、循环删行含 CRLF、剩余仅空 header line 时返回 None），再用于 expected-last-subject-seq、rollup、max_msg_size、64KiB header、discard-new max_bytes、Nats-Msg-Id 去重与 `js_store_message`；核心 `publish_with_responders` 保留原始 headers。仅单账户普通 PUB/HPUB，无 sourced/mirror/跨账户/集群/atomic batch 语义。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一补丁为 v0.458.1（S65 测试稳定性）：仅修改 `tests/websocket.rs` 的 `closed_connz_raw_ring2`，读取 PONG 后对写半部 `shutdown()` 发送 FIN 并读取至服务端 EOF 后再 drop，避免 Windows drop-with-pending-data 的 RST 使关闭原因在 `Read Error`/`Client Closed` 间抖动；生产代码、事件与计数不变，定向连续 10 次通过。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.458.0（S93）：`publish_client_message` 的 JetStream stream 预检查把 HPUB header 长度计入 `max_msg_size`（`len(hdr)` 与 `len(msg)` 合并，减法防溢出），并执行 64KiB header 上限；超过分别返回 400/err_code10054/"message size exceeds maximum allowed" 与 400/err_code10097/"header size exceeds maximum allowed of 64k"，回复 error 后不存储、不推进序列。仅覆盖单账户普通客户端 PUB/HPUB，未覆盖 sourced/mirror、集群提议、atomic batch 或 Nats-Request-Info 剥离。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.457.0（S92）：`handle_js_api` 的 CONSUMER.CREATE / CONSUMER.DURABLE.CREATE 在新消费者插入前执行数量上限检查：stream `max_consumers>0` 优先，否则 `default_max_consumers>0`，否则不限；达到上限返回 code400/err_code10026/"maximum consumers limit reached"；已有同名消费者先走幂等/更新路径。仅单账户与 stream 限额，无账户 limits、direct/sourcing 排除、集群 inflight 或动态限额恢复。
> 上一增量为 v0.456.0（S91）：`jsz_json` 的 `/jsz.config` 改为按 `ServerConfig.jetstream_max_memory/jetstream_max_storage` 解析（显式非负覆盖，否则动态默认/1TiB），并复用 S87 strict/sync/always/domain/compress_ok 与 S88 limits 投影；`/jsz` 不再把 max 固定为 0。仅配置/监控投影，domain/strict/compress_ok 不执行，limits 不强制，文件仍为自定义 JSON。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.455.0（S90）：`js_storage_bytes` 按 stream `config.storage` 分类累计 file/memory 记录大小；`/varz.jetstream.stats`、`/jsz` 顶层与 account_details、`$JS.API.INFO` account info 分别输出 memory/storage，`bytes=memory+storage`；Memory stream 行为不变，File stream storage 统计开始与官方一致。仅统计/投影，文件仍为自定义 JSON 快照；完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一补丁 v0.454.1（S65 测试稳定性）：测试用 ring-2 改为原始 TCP CONNECT/SUB/PUB/PING 后直接关闭、不发送 UNSUB，避免 async-nats `Subscriber::drop` 先入队 UNSUB 的时序竞争；生产代码/计数/事件不变。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.454.0（S89，验证增量，无生产代码变更）：新增真实 JetStream 业务统计官方差分：官方 async-nats typed 创建 memory stream `S89`、pull consumer `C1`、两次 PubAck 发布，2 events 比较 `/varz.jetstream.stats`；确认 S85 的 `js_storage_record_size`/`js_reserved_bytes`/`js_api_total/errors` 聚合与真实 stream/API 活动一致。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.453.0（S88）：`ServerConfig` 新增 `jetstream_max_request_batch`/`jetstream_max_ack_pending`/`jetstream_max_ha_assets`/`jetstream_max_duplicate_window`/`jetstream_max_batch_inflight_per_stream`/`jetstream_max_batch_inflight_total`/`jetstream_max_batch_size`/`jetstream_max_batch_timeout`；`apply_jetstream_limits` 每次解析重置并解析全部 JSLimitOpts 字段与 batch 子映射，`parse_limit_duration` 仅接受 duration 字符串，`jetstream_limits_json` 统一生成 `/varz.jetstream.limits` 与 `/jsz.limits`（零值省略、duration 纳秒）。仅配置与监控投影，不实现限额执行；完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.452.0（S87）：`ServerConfig` 新增 `jetstream_strict`、`jetstream_sync_interval`、`jetstream_sync_always`、`jetstream_domain`、`jetstream_max_memory`/`jetstream_max_storage: Option<i64>`、`jetstream_default_max_consumers`；`apply_jetstream_config` 解析 strict、sync（always/Go duration/整数秒）、max 大小别名、domain、limits.default_max_consumers；`/varz.jetstream.config` 按上游 omitempty 与两个 max 均显式正值时的 `compress_ok` 条件投影，`/jsz.config` 同步这些字段但 max_memory/max_storage 仍为 0。仅配置与监控投影，不实现 domain 路由、严格解析、压缩语义，S87 时其他 limits/map 字段未实现（其余 JSLimitOpts 后续由 S88 补齐）；完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.451.0（S86）：`src/config.rs` 新增 `apply_jetstream_config`；`jetstream` 支持 bool、字符串 enabled/enable/disabled/disable 与 map（默认启用，`enabled`/`enable` 严格布尔覆盖）；map 与顶层的 `store_dir`/`storedir`（map 另接受 `store`）设置 `ServerConfig.store_dir`，非空重复返回 `Duplicate 'store_dir' configuration`，空字符串归一化为未设置。map 的 strict/sync/max/domain/limits 等在 S86 时尚未支持并显式报错（后续由 S87 补齐 strict/sync/max/domain/limits.default_max_consumers）。仅启用语义与 store_dir；无 include/变量/热重载，默认临时路径未做官方差分。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.450.0（S85）：`src/server.rs` 新增 `total_physical_memory_bytes`、`default_jetstream_max_memory` 与 `jetstream_varz_json`；`varz_json` 仅在 `config.jetstream=true` 时投影 `/varz.jetstream` 的 config/stats/limits，关闭仍为 `{}`。Windows 用 `GlobalMemoryStatusEx` 总物理内存 `/4*3` 作 `max_memory`（未知回退 256MiB），`max_storage=1TiB`、`store_dir` 为配置或 `<temp>/nats` 追加 `jetstream`、`strict=true`、`sync_interval=120s`；stats 复用 `js_storage_record_size`/`js_reserved_bytes`/`js_api_total/errors`，limits 默认 `default_max_consumers=1000`。仅覆盖启用、单机、无 stream/API 活动默认投影；不解析限额覆盖/GOMEMLIMIT、无 reload/meta/真实 filestore 统计，候选当前不解析 `jetstream {}` 文件映射/顶层 store_dir（后续由 S86 补齐）。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.449.0（S84）：`src/main.rs` 新增 `feature_flag_log_lines`；`main()` 在 `Server::start` 后、`Server is ready` 前，对非空 `feature_flags` 以 `[INF]` 前缀输出 Feature flags/Configured（enabled、opt-out、opt-in、disabled 分类）/可选 Unsupported，键按字典序；库 `Server::start` 不写启动日志，无热重载日志。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.448.1（S83）：`ServerConfig` 新增 `feature_flags: HashMap<String,bool>`；`apply_config_text` 的 `feature_flags` 分支要求映射且值为 bool，标志键小写化，未知键保留；`varz_json` 以默认四项为基线，仅用受支持配置键覆盖，未知键不输出；flag 的实际业务语义与启动 printFeatureFlags 日志未实现，`/varz.cpu` 仍固定 0。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。 v0.448.1 仅修正 allow_responses max_two 测试的固定 inbox 订阅时序（生产代码不变）。
> 上一增量为 v0.447.0（S82）：`ServerConfig` 增加 `config_digest`；`load_config_file` 解析后保留原始键大小写，按 Go `encoding/json` 的排序、HTML 转义、字符串/数值格式与末尾换行生成规范 JSON，再计算 SHA-256（`sha256:<hex>`）；`varz_json` 投影真实的文件配置 digest。程序化 `apply_config_text` 保持 digest 为空；`/varz.cpu` 仍固定 0。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.446.1（S81）：`varz_json` 补齐上游 `/varz` 静态投影：`git_commit="0045630"`、`go="go1.27.5"`、默认关闭的 `cluster/gateway/leaf/mqtt/jetstream` 空对象、`feature_flags` 默认四项、`key_algorithms=["ed25519"]`、`system_account="$SYS"`、零值 `disk_io_wait_stats`；`auth_timeout`/`tls_timeout`/`cpu` 经 `json_number_like_go` 输出 Go 风格数值。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。 v0.446.1 仅将 S81 官方差分的 `cpu` 精确值比较改为 `cpu_is_number` JSON 类型比较，生产代码不变。
> 上一增量为 v0.445.0（S80）：`ClientShared` 新增 `slow_consumer_retrying`（上游 `isSlowConsumer`）；`handle_write_timeout` 接收 write_deadline/chunks/attempted，retry 且已 CONNECT 且有进展时置位、计数并按 already_slow 打印 `Slow Consumer Detected|State: WriteDeadline of ...`；`mark_slow_consumer` 打印 `Slow Consumer Detected: MaxPending of ... Exceeded`；`write_loop` 在完整批次写入后 `swap(false)` 并打印 `Slow Consumer Recovered: Flush took ...s with ...`；预认证路径不计数不打印。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.444.0（S79）：`ConnzEntry` 增加 `mqtt_client: Option<String>`（当前 CLIENT 恒为 `None`）；`connz_json` 解析 `mqtt_client` 并对开放/关闭记录统一过滤，非空值匹配 0 条；`connz_open_entry` 在 `auth=1` 时输出默认 `$G` 账户的 `name_tag="$G"`，`auth=0` 与已关闭记录保持省略；`account`/`issuer_key`/`tags`/`jwt`/`mqtt_client` 对普通用户继续省略；HTTP `/connz` 不解析 `filter_subject`，与官方 `HandleConnz` 一致。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.443.0（S78）：`Sublist::preview_match` 提供不改变 matches/cache_hits/cache/genid 的纯匹配；`State::stall_plan` 对 psubs 收集 gate 目标，并对每个 qsub group 只抽取一次 `fastrand` 起点、跳过缺失/echo 禁止/权限拒绝候选，选中首个可投递成员时若其 gate 存在则加入等待；`QueueChoice{group,start}` 传给 `publish_with_responders`，实际投递按 group 复用同一选择；默认 stall 等待扩展到队列组。`no_fast_producer_stall=true` 的 qsub 丢弃保持 S76，内部投递不等待。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> v0.440.1 仅扩大 S65/monitor 差分等待窗口并改进 CI 失败注解提取，生产代码与架构不变。
> 更早增量为 v0.442.0（S77）：`ServerShared` 新增 `stale_connections` 与 `stale_connection_clients` 原子计数；`finalize_closed_client` 在 reason 为 `ClosedReason::StaleConnection` 时各加 1（keepalive 超过 `max_pings_out` 的既有路径设置该 reason）；`/varz.stale_connections` 输出总数，`/varz.stale_connection_stats` 输出 `{clients: 真实值, routes/gateways/leafs: 0}`。未提供 Go `NumStaleConnections*` API、`/events` 统计消息，routes/gateways/leafs 当前无真实连接类型。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 更早增量为 v0.441.0（S76）：`ServerConfig.no_fast_producer_stall` 默认 false 并严格解析顶层布尔值；`publish_with_responders` 将配置作为 `drop_if_stalled` 传入 `State::deliver`，目标 `stall_snapshot()` 存在时在权限检查后返回 false，不构造/入队 frame、不增加 out 统计或 `stalls`/`stalled_clients`；队列组继续下一候选。默认 false 仍执行 S75 plain psub 预检等待，true 时跳过等待；`publish_internal_reply`/`deliver_js_message` 等内部路径不应用丢弃。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 更早增量为 v0.440.0（S75）：`ClientShared` 新增 `stalls`、`stalled_clients` 共享计数与 `StallGate`（watch channel）；`send` 在 pending 严格超过 `max_pending/4*3` 时建立 gate，`write_loop` 在 pending 回落到 75% 以下、写循环结束或慢消费者关闭时释放；CLIENT `PUB`/`HPUB` 对 plain subscription 目标在状态锁外预检并等待 gate，2ms/5ms、单 readLoop buffer 最多 10ms，给慢消费者 `stalls` 与服务端 `stalled_clients` 计数；`/connz` 开放/关闭记录输出非零 `stalls`，`/varz.stalled_clients` 真实化。未实现 `no_fast_producer_stall`、队列组/内部/JS 投递 stall、精确停滞次数与 Go 锁内等待竞态。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 更早增量为 v0.439.0（S74）：`tls::go_name_string` 将证书 RDN 属性按 Go `pkix.Name` 规则归类为 C/ST/L/STREET/POSTALCODE/O/OU/CN/SERIALNUMBER，并按 RFC2253 规则转义；`go_subject_string` 供 `/connz` 的 `tls_peer_certs[].subject` 使用，保留未知字符串属性；`go_rdn_sequence_string` 供 `verify_and_map` 的用户名候选使用，按 Go `Subject.ToRDNSequence().String()` 排除非标准属性。官方差分同时验证复杂证书的 Connz subject 与 TLS map `authorized_user` 的两种不同表示。未覆盖非字符串未知 OID、LDAP DN Equal/重排与 DC 后缀。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 更早增量为 v0.438.0（S73）：`ClientShared` 保存 `TlsConnInfo`（TLS version/cipher、完整 peer 证书链、TLS-first）；`capture_tls_info` 在 TLS accept 后读取 rustls 协议版本、协商套件和 peer 证书链，普通 TLS 的 `tls_first` 为 false，INFO 延迟到 TLS 握手后的 TLS-first 连接为 true；`/connz` 开放记录始终投影 `tls_version`/`tls_cipher_suite`，仅 `auth=1` 且有客户端证书时投影 `tls_peer_certs`（subject 与 SPKI/证书 DER 的 SHA-256 小写 hex），仅 TLS-first 输出 `tls_first`；关闭快照清除证书链并按上游 `fill(..., false)` 仅保留版本/套件/TLS-first。未实现 name_tag/account/mqtt_client/filter_subject 等其余 Connz 字段，subject 仅 CN 差分。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 更早增量为 v0.437.0（S72）：`ClientShared` 新增 `rtt_nanos` 与 `rtt_start`；CONNECT 成功时写入初始 RTT，keepalive 发送 PING 前记录起点，PONG 时按经过时间更新；开放/关闭 `/connz` 输出 Go duration 风格 `rtt`，`sort=rtt` 使用真实值降序且关闭记录保存 RTT。未实现 getRTT 零值补 ping、1 小时精确重测与 name_tag/account 等其余 Connz 字段。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 更早增量为 v0.436.0（S71）：`ServerShared` 新增独立 `slow_consumer_clients: Arc<AtomicU64>`，Pending Bytes、写截止关闭和 write_timeout retry 的每条递增路径同步更新总数与 clients 计数；`/varz.slow_consumer_stats` 始终输出 `{clients,routes,gateways,leafs}`，当前仅 CLIENT 连接故 routes/gateways/leafs 固定为 0。未实现 route/gateway/leaf 真实计数、account slow stats、stall gate 或其他 listener 慢消费者。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> 上一增量为 v0.435.0（S70）：新增 `WriteTimeoutPolicy::{Default,Close,Retry}` 与 `ServerConfig.write_timeout`；CLIENT 通过 `for_client()` 将 default 解析为 close；`write_loop` 一次最多收集 1024 条 outbound 消息组成批次，对整批应用 `write_deadline`，retry 且有进展时经 `ClientShared::handle_write_timeout` 每次超时递增 `slow_consumers` 并继续，close 或零进展进入 `Slow Consumer (Write Deadline)` 关闭；retry 按已写进展扣减 `pending_bytes`；`/varz.write_timeout` 仅投影 close/retry；新增确定性 lib 单测验证有进展时保持连接。S70 时未实现 route/leaf/gateway 默认 retry、`isSlowConsumer` 恢复日志（后续由 S80 补齐）、account slow stats、stall gate 与其他 listener 写超时。完整最新依据与边界以 [release-1.0-readiness.md](release-1.0-readiness.md) 和 [traceability.md](traceability.md) 为准；下文保留历史架构与并发演进记录。
> v0.435.1 仅扩大 allow_responses 差分测试的请求/事件/观察等待窗口，生产代码与 S70 行为不变。

## 模块

| 模块 | 职责 |
|---|---|
| `src/main.rs` | 解析 `-a/-p/-n/--max_payload/--max_control_line/--max_connect_line/-c/--user/--pass/--auth`；配置文件作为基础，再应用 CLI 覆盖；等待 Ctrl-C/SIGTERM。 |
| `src/conf.rs` | 递归下降配置解析器：map/array/引号字符串/数字/布尔、注释，产出 `Value`。 |
| `src/config.rs` | `ServerConfig` 默认值与归一化（含 `max_closed_clients`，默认 10000；`max_pending`，默认 64MiB、配置 0 回落默认；`write_deadline`，默认 10s、配置 0 回落默认；`write_timeout`，默认 Default、CLIENT 解析为 close/retry）；`allow_non_tls`；`authorization { users/default_permissions/timeout }`（users 数组支持 `nkey` 与 `allowed_connection_types`）；用户/NKey 认证与传输限制、`TlsConfig.verify_optional`/`pinned_certs`/`map`/`verify_and_map`/`handshake_first_fallback`/`min_version`/`cipher_suites`/`allow_insecure_cipher_suites`、`TlsCipherSuite`、`tls_map_enabled`/`authenticate_tls_map`；WS 配置（含 `advertise`）与认证覆盖；权限 allow/deny/`allow_responses`/queue-qualified；`websocket/ws` 配置子集解析（含专属 `tls` 块）。 |
| `src/nkey.rs` | NKey 辅助：每连接 15 字符无填充 base64url nonce（11 字节随机），U 类型公钥校验（`nkeys 0.4.5`），nonce Ed25519 签名验证（base64url-no-pad 优先、标准 base64 回退）。 |
| `src/tls.rs` | 用 rustls 从 PEM 证书/私钥与可选客户端 CA 构建 `BuiltTls`；支持 required/optional/none 客户端认证、verify_and_map、pinned_certs SPKI SHA256 匹配（第一张 peer certificate）、`min_version` 的 TLS1.2/1.3 协议版本选择、`cipher_suites` 的 TLS1.2 AEAD 过滤、Go 顺序 TLS1.3/TLS1.2 provider 与 `ignore_client_order`、握手超时与 handshake-first 标志。 |
| `src/protocol.rs` | 控制行到 `Command` 的纯函数解析；`parse_size` 与上游同样只接受 1..9 位十进制数字。 |
| `src/subject.rs` | 订阅主题、字面发布主题校验（含 `*`、`>` 的整 token 规则）。 |
| `src/sublist.rs` | 主题 token trie（`next`/`pwc`/`fwc`/`psubs`/按队列名分组的 `qsubs`）；literal subject front cache、count/inserts/removes/matches/cache_hits/genid、`SublistStats`、单条/批量移除的缓存失效。 |
| `src/websocket.rs` | RFC 6455 HTTP Upgrade 握手、Sec-WebSocket-Accept、HTTP 错误响应、Nats-No-Masking、Origin 解析与 same_origin/allowed_origins 校验、101 自定义响应头、Cookie 头解析（`Upgraded.cookies`）、permessage-deflate 协商与 flate2 压缩/解压（无上下文接管，压缩上限 `min(max_payload*8,64MiB)`/解压上限 max_payload）、读帧校验/解掩码/分片、Ping/Pong/Close 控制帧、未掩码二进制写帧；入/出站 duplex 泵与 WsIo 启停。 |
| `src/server.rs` | TCP/WebSocket 监听、连接任务与传输升级；全局 `ServerShared.tls` 与独立 `websocket_tls`；`allow_non_tls` 时 `client_task` 以 peek 首字节分流 TLS/明文，`used_tls` 控制 peer cert/pin/INFO 行为；`handshake_first_fallback` 时 `peek` 等待首包，超时以 `tls_first_override=false` 重建 INFO 后进入 legacy 路径；WS 启动时校验 `advertise`/计算单机 connect URLs（不向单机 INFO 发布）；全局 TCP 路径执行 pinned_certs 校验；CONNECT 时执行 users + TLS map/bcrypt 映射；保留连接类型限制/权限/keepalive/路由/监控；`info_bytes_at` 按 allow_non_tls/tls_first_override 输出 tls_required/tls_available，tls_verify 取全局 TLS；`websocket_varz_json` 输出 `advertise`/`tls_map`/`tls_pinned_certs`；`ClosedReason`/`ClosedClientRecord`/`finalize_closed_client` 与 `State.closed_clients` 环形快照，`ConnzSort`/`ConnzSubsMode`/`ConnzEntry`/`connz_sort_entries`/`connz_subscription_detail`/`connz_matches_filters` 与 `connz_json`/`connz_open_entry`/`connz_closed_entry`/`decode_connz_state` 的 `state=closed/any/all`、全部 sort 方向、`subs=detail`、`user`/`acc` 过滤、cid 显示偏移与分页；`ClientShared::send` 的 outbound pending 计数/超限 slow consumer、`write_loop` 最多 1024 条消息批次的 `write_deadline` 超时、写入完成扣减与 retry/close 策略、`session_close` 共享 watch 与 `/varz.slow_consumers`/`slow_consumer_stats` 分类计数、`slow_write_deadline` 原因优先判断、`rtt_nanos`/`rtt_start` RTT 状态；`accept_client_tls`/`websocket_accept_loop`/`websocket_client_task`/`register_client`/`run_client_session`。 |

## 运行时结构

```text
Tokio listener task (accept_loop)
  └─ one client_task per TCP connection
       ├─ transport: plain TcpStream or tokio_rustls::TlsStream（可选 handshake-first）
       ├─ BoxedRead / BoxedWrite: split + BufReader，读写任务不依赖具体传输类型
       ├─ Arc<ClientShared>: options atomics, credentials, permissions snapshot, ping_out, last_in, outbound tx
       ├─ auth_deadline option: only until the first successful CONNECT
       ├─ session_close watch: stale-connection signal from keepalive
       ├─ keepalive_task: first/periodic timer, PING, Stale Connection
       └─ write_loop task: OwnedWriteHalf + unbounded rx

WebSocket listener task (websocket_accept_loop, 配置 websocket.port != 0)
  └─ one websocket_client_task per connection
       ├─ transport: optional TLS accept（ws 需 no_tls=true；配置 TLS 时优先 wss）
       ├─ BoxedRead/BoxedWrite → websocket::upgrade（HTTP 101）
       │    ├─ read pump: read_frames → inbound duplex (64KiB) → NATS 字节流
       │    └─ write pump: outbound duplex (64KiB) → binary frame → TCP/TLS
       ├─ register_client；INFO host/port = websocket host/actual port
       └─ run_client_session（与 TCP 共用的 NATS 状态机）

JetStream push maintenance task (js_push_maintenance_loop, only config.jetstream)
  └─ 10ms ticker → lock State → js_push_redeliver_due → js_push_deliver

Arc<ServerShared>
  ├─ immutable config and INFO template
  └─ Mutex<State>
       ├─ clients: client id -> { shared, sid -> subscription id, sub_order, in_genid, in_results }
       ├─ subs: subscription id -> Subscription { client, subject, queue, max, delivered }
       ├─ sublist: token trie -> subscription ids; front cache HashMap<subject, MatchResult>; counters/genid
       └─ next_cid / next_sub_id
```

## 锁与顺序

- 一个 `std::sync::Mutex<State>` 串行化所有会修改共享路由状态的操作：SUB、UNSUB、PUB 的投递选择、
  自动退订、连接清理、第二次 CONNECT 清空订阅。
- 锁内不执行 `.await`。网络读取、写 socket、关闭连接都在锁外。
- 每个连接有一个无界 `tokio::sync::mpsc` 发送队列。所有需要发给该连接的帧都在同一个状态锁内入队，
  因此单个连接看到的状态变更顺序与锁顺序一致。
- TLS 配置在 `RunningServer::start` 中加载一次，生成 `BuiltTls` 并保存在 `ServerShared`。
  普通模式先通过裸 `TcpStream::write_all` 发送初始明文 INFO，再在同一连接上 `TlsAcceptor::accept`；
  handshake-first 先 `accept`，成功后再把 INFO 放入出站队列。握手成功后把 TLS 流 `split` 成
  `Box<dyn AsyncRead/AsyncWrite>`，后续读写循环、认证/keepalive/路由代码不感知传输类型。
  握手失败或超时要移除已分配的临时 client 记录；认证计时器只在 TLS 握手完成后才创建。
- 成功 CONNECT 后，`ServerConfig::authenticate` 对 users/token/simple password 使用
  `is_bcrypt_hash` + `password_matches`（bcrypt 哈希经 `bcrypt::verify`，其余常量时间明文比较），
  返回该用户的 `PermissionsConfig` 快照，写入
  `ClientShared.permissions`（`PermissionState.permissions`）。SUB 在拿 `State` 锁之前按 queue
  限定条目检查订阅权限（`allows_subscribe_with_queue`，实现上游 `canSubscribeInternal` 的
  psubs/qsubs 覆盖语义）；
  PUB/HPUB 在载荷读取后、ack/路由前经 `allows_publish_or_response` 检查发布权限（普通 allow/deny
  失败后检查动态 reply 的 max/TTL），均不持有 `State` 锁。投递时在 `State::deliver` 内读取目标
  权限快照，按 `subscription.queue` 检查投递期 subscribe-deny（`denies_delivery_with_queue`）；
  投递成功后对启用 allow_responses 的带 reply 消息调用
  `track_response_permission` 记录动态 reply（仅普通客户端投递路径）。不存在反向获取 `State`
  锁的路径。
- `ClientShared` 中只读选项（verbose、pedantic、echo、headers、no_responders、protocol）用原子变量保存，
  供其他连接的投递任务读取；`ping_out`、`rtt_known` 也由 keepalive 与读循环共享。
- 每次成功 CONNECT 启动（或重启）一个 `keepalive_task`。它只发送 PING/Stale 错误并通过
  `session_close` watch 唤醒读循环；读循环负责统一清理状态。`PONG` 由读循环清零 `ping_out`。
  `read_payload` 也同时等待该 watch，因此半截载荷的客户端同样能被 stale 超时打断。
- 认证截止时间只保存在 `client_task` 的 `auth_deadline`；到期在 select 中发送
  `Authentication Timeout`。CONNECT 开始解析时清除它；成功认证后启动 keepalive。
- 连接上限在登记 `State.clients` 之前检查；被拒绝连接不进入共享状态，但在发送 INFO 后收到错误并关闭。
- 写任务按 FIFO 从队列取出字节并 `write_all`。连接读循环退出后，先移除共享状态中的客户端和订阅，
  再丢弃最后一个 sender；写任务会排空已入队的 `+OK`、`-ERR`、`PONG` 和消息帧后退出。
- 给不读数据的对端一个 2 秒写完成等待上限，超时后中止写任务，避免关闭流程被慢客户端永久阻塞。

## 与上游的核心结构对应

| nats-server | nats-rs |
|---|---|
| `Server.clients map[uint64]*client` | `State.clients: HashMap<u64, ClientRecord>` |
| `client.subs map[string]*subscription` | `ClientRecord.sids: HashMap<String, u64>` |
| `Account.sl *Sublist`（本版本只有全局账户有效） | `State.sublist: Sublist`（trie + front cache + counters/genid + stats） |
| `subscription.{client, subject, queue, sid, max, nm}` | `Subscription.{client_id, subject, queue, sid, max, delivered}` |
| `client.opts` + `c.headers/c.echo` | `ClientOptions` + `ClientShared` 原子字段 |
| `client.out` 写循环和协议队列 | `mpsc::unbounded_channel<Bytes>` + `write_loop` |
| `SublistResult{psubs,qsubs}` | `MatchResult{psubs,qsubs}`（同样被 front cache 保存） |
| `client.in.results map[string]*SublistResult` + `client.in.genid` | `ClientRecord.in_results: HashSet<String>` + `in_genid`（L1 命中绕过账户 Match） |
| `Sublist.Insert/addToCache/remove/removeFromCache/RemoveBatch/Stats` | `Sublist.{insert,refresh_cache_after_insert,remove,remove_from_cache,remove_batch,stats}` |
| `parser.go` 分状态机 | `BufReader` 按行读取 + `protocol::parse_command` 纯函数 |
| `Server.configureAuthorization` / `auth.go` | `ServerConfig::{auth_required,credentials_match}` + `ClientShared.credentials` |
| `client.opts` 中的 user/pass/auth_token | `ClientOptions.{username,password,token}`，第二次 CONNECT 保留缺省旧值 |
| `client.ping.{out,tmr}` / `processPingTimer` | `ClientShared.ping_out` + `keepalive_task` |
| `opts.MaxConn` / `opts.MaxSubs` | `ServerConfig.{max_connections,max_subscriptions}`，由 `State.clients`/`ClientRecord.sids` 执行 |
| `opts.Users` / `User.Permissions` | `ServerConfig.users: Vec<UserConfig>` + `PermissionsConfig` |
| `auth.go comparePasswords` / `isBcrypt` | `is_bcrypt_hash` + `password_matches`（`bcrypt::verify` 0.15.1 或 `constant_time_eq`），users/token/simple password 共用 |
| `client.getRawAuthUser`（username / NKey / token `[REDACTED]`） | `authorized_user_name`：users/simple 用户名、token `[REDACTED]`；`/connz?auth=1` |
| `client.perms.pub.allow/deny` / `pubAllowedWithResp` | `SubjectPermission::allows_publish`（`allow_specified` 区分 nil/显式空 allow）+ `allows_publish_or_response` + `subject_matches_filter` |
| `client.canSubscribeInternal` / `MatchFilter` / `queueMatches` | `PermissionsConfig::allows_subscribe_with_queue` + `SubjectPermission::allows_subscribe_with_queue` + `filter_covers`/`permission_subject_and_queue`/`queue_pattern_matches` |
| `client.mperms/checkDenySub` | `PermissionsConfig::denies_delivery_with_queue`，在 `State::deliver` 中传入 `subscription.queue` 检查 |
| `c.replies` / `responseAllowed` / `deliverMsg` 动态 reply 记录 | `PermissionState.replies`、`track_response_permission`、`allows_publish_or_response`；`is_js_api_request` 排除 `$JS.API` 与 `$JS.<domain>.API` |
| `opts.Websocket.Advertise` / `getConnectURLs` / `parseHostPort` / `WebsocketOptsVarz.Advertise` | `WebsocketConfig.advertise`、`websocket_connect_urls`/`websocket_advertise_url`/`join_host_port`（启动校验）、`websocket_varz_json` advertise 投影；单机 WS INFO 不发布 `connect_urls` |
| `opts.MaxClosedClients` / `closedRingBuffer` / `saveClosedClient` / `Connz(state)` / `getRawAuthUser` / cid | `ServerConfig.max_closed_clients`、`State.closed_clients`、`ClosedReason`/`ClosedClientRecord`/`finalize_closed_client`、`connz_json` 的 `state=closed/any/all`、`display_client_cid`/`internal_client_cid`；无 name_tag/account；rtt 由 S72 补齐；sort/filter/subs=detail 由 S66 补齐，真实 `pending_bytes` 由 S68 补齐；S79 补齐默认 `$G` 开放连接 `name_tag` 与 `mqtt_client` 过滤空结果，非默认账户与真实 MQTT 未实现 |
| `Varz.GitCommit`/`GoVersion`/`FeatureFlags`/`KeyAlgorithms`/`SystemAccount`/`DiskIOWaitStats`；默认非指针子系统对象；Go float64 整数值 | `TARGET_NATS_GIT_COMMIT`/`TARGET_NATS_GO_VERSION`、`varz_json` 的 cluster/gateway/leaf/mqtt/jetstream 空对象（JetStream 关闭）、默认 feature flag 映射、`key_algorithms`、`system_account`、零值 `disk_io_wait_stats`、`json_number_like_go` 数值投影 |
| `conf.ParseFileWithChecksDigest` 的 `configDigest(m)`：Go `json.NewEncoder` 编码解析映射并 SHA-256 | `ServerConfig.config_digest`、`load_config_file` 的 `conf::parse`、`append_go_canonical_json`（原始键大小写 BTreeMap 排序、HTML/控制字符转义、数值格式、换行）、`go_json_escape`、`config_digest_for_value`、`varz_json` 输出；程序化 `apply_config_text` 不设置 |
| `opts.go` 的 `feature_flags` 配置分支与 `Options.FeatureFlags`；`getMergedFeatureFlags()` | `ServerConfig.feature_flags: HashMap<String,bool>`、`apply_config_text` 的 Map/bool 校验与键小写化、`go_config_type` 错误类型名、`varz_json` 默认四项受支持覆盖；未知键保存但忽略；启动日志由 S84 补齐 |
| `Server.Start` 调用 `printFeatureFlags(opts)`：非空时输出三行 Noticef、键排序、默认值分类、未知键 Unsupported | `src/main.rs` 的 `feature_flag_log_lines` 与 `main()` 在 ready 前对非空 `ServerConfig.feature_flags` 输出 `[INF]` 行；库 `Server::start` 不写启动日志；无 reload 日志 |
| `opts.go` 的 `parseJetStream`（bool/字符串/map）与顶层 `store_dir`/`storedir`；重复 store_dir 检查 | `ServerConfig::apply_jetstream_config`、`apply_config_text` 顶层 `store_dir` 分支；bool/字符串/map、`enabled`/`enable`、`store`/`store_dir`/`storedir`、空字符串归一化、重复错误；map 其他字段暂不支持 |
| `parseJetStream` 的 `strict`、`sync`/`sync_interval`、`max_memory_store`/`max_file_store`、`domain`、`limits.default_max_consumers`；`CompressOK` 与动态配置条件 | `ServerConfig.jetstream_strict`/`jetstream_sync_interval`/`jetstream_sync_always`/`jetstream_domain`/`jetstream_max_memory`/`jetstream_max_storage`/`jetstream_default_max_consumers`、`parse_storage_size`；varz 按 omitempty 与两 max 正值条件投影，jsz 同步投影但 max 仍 0 |
| `parseJetStreamLimits`/`parseJetStreamLimitsBatch` 的 `JSLimitOpts` 全字段与 `omitempty` 语义 | `ServerConfig` 八个 limits 字段、`apply_jetstream_limits`（重置/整数/duration/batch）、`apply_jetstream_batch_limits`、`parse_limit_duration`、`jetstream_limits_json` 供 varz/jsz 共用；仅配置与投影，无实际限额执行 |
| `addConsumerWithAssignment` 的 `DefaultMaxConsumers` / stream `MaxConsumers` 检查与 10026 错误 | `handle_js_api` 新消费者插入前的有效上限检查（stream 优先，否则 default）；已有同名消费者幂等返回在前；仅单账户/stream 子集，无账户 limits/direct/sourcing/集群 |
| `processJetStreamMsgWithBatch` 的 `len(hdr)+len(msg) > MaxMsgSize` 与 `len(hdr) > MaxUint16` 检查 | `publish_client_message` 预检查将 header_len 计入 max_msg_size 并执行 65535 字节 header 上限；错误 400/10054 与 400/10097；仅普通客户端 PUB/HPUB，无 sourced/mirror/集群/batch |
| `processJetStreamMsgWithBatch` 在大小检查前 `removeHeaderIfPresent(hdr, "Nats-Request-Info")` | JetStream 分支 `js_headers_without_request_info`（精确 key、CRLF 行首、循环删行、空 block 返回 None、无匹配零拷贝），过滤后的 headers 用于大小/rollup/dedup/存储；核心投递保留原始 headers |
| `processJetStreamMsgWithBatch` 的 `Nats-Expected-Stream`（10060）与 `Nats-Expected-Last-Sequence`（10071，实际 seq）检查 | `publish_config` 增加 `last_seq`；`js_header_value` 读 expected_stream、`js_expected_u64_header` 读 expected_last_sequence；`expected_rejection` 在 rollup 后、discard-new 前拒绝且不存储；仅单账户普通带 reply 发布，无 last-msg-id/扩展/不兼容组合 |
| `mset.lmsgId` 的最后消息 ID 跟踪、`Nats-Expected-Last-Msg-Id`（10070）与无 reply expected-last-subject-sequence 拒绝 | `JsStream.last_msg_id` 于存储/Interest 跳过路径更新并随自定义 file 快照持久化（旧快照回退末条消息 ID）；`publish_config` 加 `last_msg_id`，`expected_rejection` 校验 10070（含实际 ID）；expected-last-subject-sequence 改用 `js_expected_u64_header` 且无 reply 也拒绝、仅发送 ack 受 reply 控制 |
| `Nats-Expected-Last-Subject-Sequence-Subject` 覆盖与 10193 缺失 sequence | `State.js_last_sequence_for_subject_in_stream(stream_name, seqSubj)` 在当前匹配 stream 内按精确 subject 取最后 seq（缺失 0）；覆盖非空替代原始 subject；sequence 存在且不等 → 10071 实际 seq；仅覆盖无 sequence → 10193；在存储前拒绝 |
| `processInboundJetStreamMsg` 的 `removeHeaderStatusIfPresent` 入站状态行归一化 | JetStream 分支新增 `js_headers_without_status`（仅 `NATS/1.0` 前缀且首个 CR 在 prefix 后时删除状态文本；规范化后 len=12 返回 None；标准/无前缀借用原值），先于 S94 request-info 过滤；核心投递用原始 headers；仅 raw HPUB 200 OK 场景差分 |
| `getRollup` 的 `strings.ToLower` 与 `'SUB'`/`'ALL'`/非法值错误描述 | 新增 `js_rollup_value`（非空 `Nats-Rollup` 小写化），预检查 `rollup_rejection` 与 `js_store_message` 共用；`sub`/`all` 执行对应 purge 后存储，非法值 500/10111 用小写描述；`SUB`/`ALL` 正确执行 |
| `getHeader`/`sliceHeader` 的精确 key、仅跳前导空格、保留尾随空格 | 重写 `js_header_value`：复用 `header_key_index`（精确大小写、CRLF 前导、冒号），跳过 key 后前导 `' '`，收集到 CRLF 保留尾随空格；所有保留 header 调用方共用；无 CRLF/重复 header/畸形输入未差分 |
| `AllowMsgCounter`/`getMessageIncr`/`CounterValue`/`CounterSources` 与流内计数累计 | `JsCounterNumber` 任意精度有符号十进制；`js_counter_headers_incompatible`、`js_counter_next_total`；发布前 10168/10170/10171，缺失 10169，损坏 10172，成功 payload/ack `val`；原始 header 保留；sourced/CounterSources/集群/file 重启未实现 |
| `AllowMsgTTL`/`getMessageTTL`/`parseMessageTTL`/`StoreMsg(ttl)`/`expireMsgs` | `js_message_ttl` + `js_parse_int64_decimal_wrapping`；发布 10165/10166；`js_expire_stream` 按消息 header 解析，正 TTL 与 `max_age` 取更早，`never` 绕过 `max_age`；无 sourced/mirror/集群/file 重启/marker/调度 |
| `jsMsgDeleteRequest`/`unmarshalRequest`/`isEmptyRequest`/`JSSequenceNotFoundErrF` | `js_parse_msg_delete_request` 严格请求解析（空请求 10003、未知字段/类型/语法 10025、seq 默认 0）；先解析再查 stream/sealed/deny；缺失消息 400/10043；成功/失败响应与 first_seq/pending 逻辑保持 |
| `jsMsgGetRequest`/`JSApiMsgGetRequest`/`GetSeqFromTime`/`NoHeaders` | `JsMsgGetRequest` + `js_parse_msg_get_request` 严格字段解析与类型校验；batch/max_bytes/五种选择器冲突；`js_msg_get_start_sequence` 按消息 RFC3339 时间选序列；`no_hdr` 省略 hdrs；先解析请求再查 stream |
| `jsStreamPurgeRequest`/`isJSONObjectOrArray`/`JSApiStreamPurgeRequest`/`purgeLocked` | `JsStreamPurgeRequest` + `js_parse_stream_purge_request`；非 JSON 全量 purge；strict 未知字段/类型/数组；seq+keep 冲突；seq/keep/filter 零值归一化；先解析后 stream/sealed/deny；`js_stream_purge_error` 含 purged:0 |
| `jsStreamNamesRequest`/`jsStreamListRequest`/`JSApiStreamNamesRequest`/`JSApiStreamListRequest`/`SubjectsCollide` | `JsStreamPageRequest` + `js_parse_stream_page_request`；非 JSON 默认分页；strict 未知字段/类型/数组/截断；兩 API subject filter + `js_filters_overlap`；负数 offset 归零并夹到 total；`js_stream_page_error` 保留分页字段/streams 形状 |
| `jsConsumerNamesRequest`/`jsConsumerListRequest`/`JSApiConsumersRequest` | `JsConsumerPageRequest` + `js_parse_consumer_page_request`；先解析后查 stream；非 JSON 默认分页；strict 未知字段/类型/数组/截断；offset 负数归零并夹取；`js_consumer_page_error` 统一 consumers[] 与分页字段 |
| `isEmptyRequest` 与 `NewJSNotEmptyRequestError`（stream delete/consumer info/consumer delete） | `js_is_empty_request` 对齐空体/精确 `{}`/空对象；三 API 在 lookup/删除前检查，非空返回 400/10038 并按 endpoint 使用对应 response type |
| `processDirectGetRequest`/`processDirectGetLastBySubjectRequest`/`getDirectRequest`（DIRECT.GET） | `JsDirectGetRequest` + `js_parse_direct_get_payload`/`js_parse_direct_get_request`；缺失/禁用 stream 503；无后缀空体/无选择器 408 Empty、坏 JSON/类型 408 Malformed、冲突 408 Bad；后缀允许空体并拒绝禁用字段；`no_hdr` 省略 headers；`js_find_message` 忽略 seq 0/空 next |
| `jsStreamInfoRequest`/`JSApiStreamInfoRequest`（STREAM.INFO） | `JsStreamInfoRequest` + `js_parse_stream_info_request`；仅 `{`/`[` 解析，strict 10025 先于 lookup；`js_stream_info_with_request` 实现 subjects_filter 计数/100000 分页、offset 负数归零/超界保留、deleted_details 缺失序列 |
| `getDirectRequest` batch/EOB（DIRECT.GET） | `js_direct_get_batch_selection` + `js_direct_get_message_headers`；dgb/Num-Pending/Last-Sequence、max_bytes 累计、no_hdr 无头消息与 EOB、首条缺失 404、batch<0 仅 EOB |
| `GetSeqFromTime` start_time（DIRECT.GET） | 单消息 batch=0/multi_last 空时 `js_msg_get_start_sequence` 提供 lookup seq；batch 使用同一 helper；无结果 404、坏时间 408 |
| `getDirectMulti`/`MultiLastMsgs`（DIRECT.GET） | `js_direct_get_multi_selection`：filter→subject 末条、去重/升序、up_to_time 退一、up_to_seq/last、1024/404/413；multi handler dgb pending/last、忽略 no_hdr、batch/max_bytes 截断与 204 EOB + UpTo-Sequence |
| `jsConsumerPauseRequest`/ConsumerInfo paused（CONSUMER.PAUSE） | `js_parse_consumer_pause_request` + `js_consumer_pause_error` + canonical UTC；config pause_until 插入/清除；响应与 Info paused/pause_remaining；S115 已补齐交付抑制/到期唤醒，advisory 仍未实现 |
| `updatePauseState`/paused delivery loop（CONSUMER.PAUSE 交付） | `pause_woken` + `js_consumer_is_paused`；push deliver guard、pull selection gate；ticker `js_wake_unpaused_consumers`；pause 更新重置 wake 状态；到期恢复 push/pull |
| JetStream domain API/StreamInfo.Domain | `publish_client_message` 域前缀规范化为 `$JS.API.*`；`js_stream_info` 仅 include_created 且 domain 非空时输出 domain；CREATE 不含；LIST 复用 info |
| JetStream ACK v2 回复主题与解析 | `State.js_ack_format_v2` 缓存 `feature_flags.js_ack_fc_v2`；`ack_reply_subject` 生成 v2（domain 空 `_`、`$G` 账户哈希）；`js_ack_fields` 按 9/>=11 token 兼容 v1/v2 解析 |
| JetStream CONSUMER.RESET | `CONSUMER.RESET.<stream>.<consumer>`：确认 consumer 存在；解析 seq；按 deliver policy 计算 reset_seq；清 pending/重置 next_seq、delivered、ack floor、last active；重建 last_per_subject skip list；响应 reset_seq 并唤醒投递 |
| JetStream CONSUMER.RESET 边界 | 零值请求（空体/null/{}/seq0/seq:null）→ ack floor+1；JSON/字段类型错误 400/10025；by_start_time below start time；缺失 consumer 无响应；push reset 后通过 js_push_deliver 重投 |
| JetStream push consumer idle heartbeat | `JsConsumer.next_push_heartbeat`；创建按 `idle_heartbeat` 初始化；维护 ticker `js_push_heartbeats` 到期且 deliver subject 有订阅兴趣时发送 100 Idle Heartbeat + Nats-Last-Consumer/Nats-Last-Stream；`js_push_deliver` 实际投递后重置；官方 async-nats 差分验证 |
| JetStream push flow control | `flow_control` 配置校验；`flow_limit_bytes`/`flow_window_bytes`/`flow_pending_bytes`/`flow_fc_bytes`/`flow_fc_id`；每消息按 deliver subject+ACK reply+headers+payload 累计 pbytes；过半窗口发送 `$JS.FC.<stream>.<consumer>.<4位base62>` FlowControl Request；pbytes>maxpb 停止投递；FC 响应扣减/翻倍/恢复；心跳附加 Nats-Consumer-Stalled |
| JetStream flow control v2 subject | `js_ack_fc_v2` 开启时 FC reply 为 `$JS.FC.<domain>.<accountHash>.<stream>.<consumer>.<4位base62>`（domain 空 `_`）；`js_flow_control` 兼容 v1/v2；与 v2 ACK 同 flag/domain；官方 async-nats 差分验证 |
| JetStream flow control v2 空 domain/错误 fcid | domain 为空时 v2 FC/ACK 使用 `_` token；`js_flow_control` 只在 subject 等于当前 fcid 时更新窗口/恢复，错误 fcid 忽略且投递保持停滞；正确响应后恢复 |
| JetStream ack_policy=flow_control 配置与 ACK 主题抑制 | `js_parse_consumer_config` 非 pedantic 默认 `flow_control=true`/`idle_heartbeat=1s`，AckWait 默认只给 explicit/all；校验 10218/10219/10052(500)/10220/10221/10222；`js_ack` 对 flow_control 直接返回；`js_ack_wait_duration`=0 时 `js_pending_due` 永不触发 |
| JetStream ack_policy=flow_control FC 响应头 AckAll 与 pending 触发 FC | `js_flow_control(state, subject, headers)` 解析 Last-Consumer/Last-Stream；`js_flow_control_ack_all` 对齐 AckAll floor/pending 删除/回落/retention；`js_push_flow_deliver_account(..., pending_after)` 在 pending 达 maxp 时触发 FC；`js_push_heartbeats` 心跳后对 pending>0 且 fcid 空的 AckFlowControl 消费者发送 FC |
| JetStream ack_policy=flow_control EOS FlowControl 定时器 | `JsConsumer.flow_eos_deadline` 在交付批次后对 heartbeat>1s 的 AckFlowControl 消费者设为 now+1s；维护循环 `js_push_flow_control_eos` 到期清除并在 AckFlowControl、pending>0、fcid 空、有交付兴趣时发送 FC（设置 fcid/fcsz）并重置 `next_push_heartbeat=now+heartbeat` |
| JetStream ack_policy=flow_control WorkQueue retention 消息移除 | FC 响应头 AckAll 后 `js_flow_control_ack_all` 返回被删除 pending 序号；`js_flow_control` 对每个序号与 `lsseq` 调用 `js_remove_interest_message_if_acked`，workqueue 分支 `stream.messages.remove(seq)` 并推进 `first_seq`/`first_ts`；未确认消息保留 |
| JetStream Interest retention 兴趣语义与双消费者 FC AckAll | `js_store_message` 的 `has_interest` 与 `js_remove_interest_message_if_acked` 改用 `js_subject_matches_filters`（空过滤＝匹配全部）；Interest 消息仅在所有感兴趣消费者都不再需要 ACK 时移除；两消费者各自 FC 响应头 AckAll 后依次推进 floor，第二个消费者确认时移除消息 |
| JetStream ack_policy=flow_control 窗口半满触发 FC | 初始窗口 2MB/上限 32MB；`js_push_flow_deliver_account` 逐交付累计 `flow_pending_bytes`，fcid 空且过半窗口时发送 FC；`js_flow_control` 响应时窗口翻倍、`pbytes-=fcsz`、清 fcid/fcsz 并按响应头 AckAll；心跳后 pending>0 再发尾批 FC |
| JetStream WorkQueue consumer 校验（ack/deliver/唯一性） | `handle_js_api` 创建路径：push+ack none+max_ack_pending>0 → 10082；WorkQueue 下 pull+none → 10084、ack 非 explicit/flow_control → 10098、deliver≠all → 10101、已有消费者时无过滤 → 10099、既有无过滤或过滤相交 → 10100；更新路径：无过滤且 consumers.len()>1 → 10099、其他消费者无过滤或相交 → 10100 |
| JetStream ConsumerConfig backoff 调度与 push_bound | `js_parse_consumer_config`：`backoff[0]` 覆盖 `ack_wait`（0→移除）、负值 10184、长度 10116；`js_consumer_backoff_delays`/`js_pending_effective_delay`；`js_pending_due(pending, now, config, ack_wait)` 按 `backoff[min(deliveries-1, len-1)]`；push 到期/交付与 pull 重投递判定使用；`handle_js_api` 创建 push consumer 时按现有交付兴趣初始化 `push_bound` |
| JetStream Pull backoff 与更新配置 | pull 重投递经 `js_service_pull_waiters` → `js_pending_due` 使用 `backoff[min(deliveries-1,len-1)]`（末段封顶）；`js_apply_consumer_update` 在新配置含 `backoff` 时写入、否则移除；更新请求的负 backoff 10184、长度 10116 与 `ack_wait` 归一化由解析阶段返回 |
| JetStream backoff 与 max_deliver 耗尽、delayed NAK | `js_push_deliver` 在 `pending.deliveries >= max_deliver` 时标记 exhausted、不再选为重投递；`js_ack_inner` 的 `-NAK` 设置 `pending.redeliver_at`，`js_pending_due` 优先它；红投递后 deliveries 递增，下一次 delay 取 `backoff[min(deliveries-1,len-1)]`（NAK 后约 900ms 而非 500ms） |
| JetStream pedantic backoff/AckWait 校验 | `js_parse_consumer_config`：顶层 `pedantic`；explicit/all 的 `ack_wait` 缺省/0 → 30s；pedantic 且 backoff 非空时 `ack_wait != backoff[0]` → `js_error("consumer_create_response", 400, 10157, "pedantic mode: first backoff value has to equal batch AckWait")`；随后 `backoff[0]` 覆盖 `ack_wait`；创建/更新共用 |
| JetStream 消费者越界字段 pedantic/归一化 | `js_parse_consumer_config`：按上游顺序检查九个数值字段；pedantic 越界 → `js_error("consumer_create_response", 400, 10157, "pedantic mode: <字段文案>")`；非 pedantic：max_deliver/max_ack_pending→-1、max_waiting→0（pull 补 512）、max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout 负值/显式 0 移除；`priority_timeout` 等加入通用零值移除 |
| JetStream pull 请求限制与 Go 时长 | `js_consumer_next`：`request_limits`（batch → expires → bytes）向 reply 发 `NATS/1.0 409 …` 空 payload；`max_expires` 文案用 `js_go_duration_string`，现对齐 Go `time.Duration.String()` 非负实现（ns/µs/ms、h/m/s、小数去尾零） |
| JetStream 消费者 server/stream limits | `JsConsumerLimitContext` + `js_parse_consumer_config_with_limits`：stream `consumer_limits` 默认与 pedantic 10157 未设置校验；server `max_ack_pending` 压小默认 1000、`max_request_batch` 供 pull `max_batch` 默认；`checkConsumerCfg` 等价校验 10115/10125/10121(server 先于 stream)/10153；参数由 `handle_js_api` 传入 |
| JetStream 消费者基础校验 | `JsConsumerLimitContext.stream_subjects`、`js_is_valid_asset_name`；有效 consumer name 资产字符 → 500/10052；subject 名称含 `/`/`\` → 400/10127；`num_replicas<0` → 400/10133、单机 `>1` → 500/10074；push `deliver_subject` 非法/保留 → 400/10112、循环 → 400/10081、`max_waiting!=0` → 400/10080；push 0/负归一化后省略、pull 默认 512/显式保留 |
| JetStream 消费者 API 名称路由 | `handle_js_api` 路由：durable 精确 7 token（否则静默）、CREATE 5 token 旧式 ephemeral / 6+ token 新式；`JsConsumerLimitContext` 名称上下文；effective name 取 subject（新式/durable）或 payload name（旧式）；durable 校验 10017/10018、旧式 durable → 10020、路径分隔符 10127；10116/10126 单机 API 不可达 |
| JetStream 消费者 filter 合法性与重叠、metadata 长度 | `js_parse_consumer_config_with_limits` 构造有效 filter 列表（非空 `filter_subjects`，否则 `filter_subject`）；逐条 `is_valid_subject` 非法 → 500/10052 `invalid subject`；两两 `filter_covers(other, subject)` 重叠 → 400/10138 `consumer subject filters cannot overlap`；metadata 追加静态键后 key+value 字符和 >131072 → 400/10135 `consumer metadata exceeds maximum size of 128KB`；有效名称与 payload `durable_name` 非空不等 → 400/10132（API 路径由 S140 先行拦截）；lib 单测覆盖 10132 |
| JetStream 消费者采样频率与 Direct 模式校验 | `js_parse_consumer_config_with_limits`：`sample_freq` 去一个尾部 `%` 后 i64 解析，失败/负值 → 400/10095（Go Atoi 文案，负值 `<nil>`）；`direct=true` 且无 deliver_subject → 400/10090；direct 且 durable_name 非空 → 400/10091；仅守卫，Direct 投递语义未实现 |
| JetStream 消费者名称/描述长度与 durable 资产字符 | `js_parse_consumer_config_with_limits`：description >4096 → 400/10107；name 资产非法 → 500/10052 name 文案；payload durable 资产非法 → 500/10052 durable 文案；资产校验前移到 Direct/10132 之前；durable 长度 >255 → 400/10102；lib 单测覆盖双文案 |
| JetStream 新式 subject filter API 校验 | `js_parse_consumer_config_with_limits` 的 `subject_filter` 非空分支：payload `filter_subjects` 非空（含单元素）→ 400/10137；payload `filter_subject` 缺失/空/不匹配 → 400/10131；匹配继续并投影 INFO filter_subject |
| JetStream 消费者 deliver 通配符与 policy 枚举 | `js_parse_consumer_config_with_limits`：ack_policy/replay_policy 枚举外值 → 400/10025 invalid JSON Go 文案；push 分支 contains_wildcard(deliver_subject)（仅整 token * / >）→ 400/10079，先于 10112/10081 |
| JetStream 消费者 deliver_policy/priority_policy 枚举解码 | `js_parse_consumer_config_with_limits`：deliver_policy 7 值（含 undefined→all，非法 → 400/10025 can not unmarshal）；priority_policy 4 值（非法 → 400/10025 unknown priority policy: `<raw>`） |
| JetStream 消费者 ack_wait 负值校验 | `js_parse_consumer_config_with_limits`：ack_wait_zero 仅缺失/0；负值保留，在 BackOff 负数 10184 后检查 ack_wait<0 → 400/10183 consumer ack wait needs to be positive |
| JetStream 消费者 API action 语义 | parse 顶部 action ∈ {"",create,update}，非法 → 400/10025 unknown consumer action；handler `update_action` 统一 create_or_update/update；UPDATE 不存在 10149；CREATE 已存在不同 config 10148、相同成功；缺省 action 更新已存在 |
| JetStream 消费者交付策略起始位置冲突 | `js_select_starting_sequence` 在 by_start_time + opt_start_seq 时文案对齐上游 `badStart("by start time", "start sequence")` 的重复 `start`（`... optional start start sequence is also set`）；官方 S149 差分覆盖 13 个 400/10094 + 4 个成功（all/by_start_sequence/by_start_time/last_per_subject），1 event 与官方一致 |
| JetStream 消费者 UNPIN API | `handle_js_api` 新增 `CONSUMER.UNPIN.`；`js_parse_consumer_unpin_request` 复刻 Go 非 strict JSON 文案；空组 10025、组名 10162、stream 10059、consumer 10014、组未配置 10160；成功仅 type；官方 14 错 + 3 成功；pin/advisory/signal 待后续 |
| JetStream 消费者创建请求顶层解码 | `js_parse_consumer_config_with_limits` 复刻 Go `unmarshalRequest`：空体/null 零请求、非对象/字段类型 10025、strict 未知字段与语法 offset、非严格回退；`api_subject_stream` 校验 10056；`config` null→零值、`ack_policy` 缺失默认 none；官方 S151 strict/non-strict 2 event |
| JetStream 消费者枚举 RAW JSON 保真 | `js_parse_consumer_config_with_limits` 用 `JsOrderedJsonObject` 原始字节校验 action/ack/replay/deliver/priority 枚举；转义合法值被拒；错误保留原始转义；官方 S152 28 探针 6 成功 + 22 错误 |
| JetStream 消费者配置字段类型解码 | `js_parse_consumer_config_with_limits` 在 RAW config 上逐键校验 string/bool/int/time.Duration/uint64/[]string/[]time.Duration/map/*time.Time；不匹配 400/10025 Go UnmarshalTypeError 文案；官方 S153 38 探针全部一致 |
| JetStream RFC3339 时间字段解码 | 新增 `js_go_rfc3339_parse_error` 复刻 Go `time.ParseError`；接入 ConsumerConfig opt_start_time/pause_until、CONSUMER.PAUSE.pause_until、STREAM.MSG.GET.start_time；非法字符串解码阶段 400/10025；官方 S154 34 探针一致 |
| JetStream STREAM.CREATE 顶层解码与 name 校验 | `js_decode_stream_config_request`/`js_stream_create_unknown_field`；StreamConfigRequest strict 顶层未知字段、name/pedantic 类型与 10056；官方 S155 19 探针一致 |
| JetStream 消费者 ack_policy=none 交付语义 | `js_consumer_next`：ack_none → 可用名额 `usize::MAX`、不写 pending、ack_floor=delivered、保留 ACK reply；`js_push_deliver`：ack_none 推进 ack_floor；CONSUMER.CREATE：`push_bound_at_creation` → 立即 `js_push_deliver`；`tests/jetstream.rs` KV ordered consumer ack_floor 断言更新；官方 S173 pull/push ack-none 探针一致（其他组合见边界） |
| JetStream StreamConfig republish 运行期重新发布 | `js_store_message`：输入变换后按 republish src/dest 变换、非法/保留目标抑制、存储前取同 subject 上一条仍存在序号；`js_republish_headers`：保留原头并追加 Nats-Stream/Nats-Subject/Nats-Sequence/Nats-Time-Stamp/Nats-Last-Sequence，headers_only 追加 Nats-Msg-Size 且空 payload；`js_internal_publish_client` 伪内部 ClientShared 递归 `publish_client_message` 完成核心投递与跨流捕获；官方 S174 探针一致（其他组合见边界） |
| JetStream StreamConfig no_ack 发布响应抑制 | `js_send_publish_error`：no_ack 流直接返回；expected last subject sequence 的 10071/10193 直发响应读取 no_ack 跳过；`publish_config` 元组含 no_ack，rejection/duplicate 响应加 `!no_ack`；成功 PubAck（含 counter val）入库存后读取流 no_ack，true 时跳过 `publish_internal`；入库/核心投递/消费者/republish 不变；官方 S175 探针一致（其他组合见边界） |
| JetStream StreamConfig sealed 与拒绝发布核心投递 | `publish_client_message`：`stream_target` 含 sealed，匹配流后先 `publish_with_responders` 投递原消息一次（成功路径移除第二次）；sealed 在 counter/TTL/expected-sequence 前 `js_send_publish_error` 400/10109（no_ack 静默）不入库；既有 sealed 更新强制字段/DELETE/PURGE/解封/MSG.GET 差分复核；官方 S176 探针一致（其他组合见边界） |
| JetStream StreamConfig subject_delete_marker_ttl 运行期删除标记 | 发布路径 TTL 钳制（`js_remove_header`/`js_set_header` 改写 `Nats-TTL` 为整数秒下限）；`js_expire_stream` 到期生成 marker（`Nats-Marker-Reason: MaxAge`、`Nats-TTL: {SDM 时长}`、`Nats-Rollup: sub`、空 payload、同 subject），marker 到期仅删除；`js_is_subject_delete_marker`；marker subject 通知 push；官方 S177 A/B/C 一致（其他组合见边界） |
| JetStream 删除标记消费者语义与同 subject 分批到期 | 抽取 `js_purge_stream_consumers`（STREAM.PURGE 与 marker rollup 共用；next_seq/delivered_stream_seq/ack_floor_stream_seq/pending 按 consumer.purge 语义更新）；`js_expire_stream` 插入 marker 后重算 first_seq 并调用 helper；同 subject 仅最后一条到期生成 marker；KV-Operation: PURGE 判定；官方 S178 A/B/C/D 一致（其他组合见边界） |
| JetStream Nats-Rollup 消费者 purge 语义 | `js_store_message` rollup sub：移除旧同 subject 消息（不手工 terminate pending）→ 插入新消息 → 更新 first/last → `js_purge_stream_consumers(stream, subject)`；rollup all 保持既有 js_purge_all_consumers；官方 S179 A/B/C 一致（其他 rollup/消费者组合见边界） |
| JetStream 消息调度 allow_msg_schedules 与一次性 @at | `js_validate_publish_schedule`（发布期调度/目标/source/TTL/rollup/时区/scheduler 校验与自动 rollup sub）；`js_store_message` 的 `Nats-Schedule-Next: purge` 清除调度 subject 并 `js_purge_stream_consumers`；10ms 后台 `js_fire_due_schedules` 扫描到期 @at、剥离调度/期望头、追加 `Nats-Scheduler`/`Nats-Schedule-Next` 与可选 TTL/Rollup；官方 S180 A–J 一致（@every/cron、source 内容解析、非 UTC、消费者观察等边界见文档） |
| JetStream StreamConfig subject_transform 运行期输入变换 | `js_transform_subject`/`js_transform_tokenized_subject`/`js_stream_input_subject`（`$N`/wildcard/partition FNV-1a/split/slice/left/right/random/fwc 尾）；`js_store_message` 存储/信号使用变换后 subject，核心订阅保持原始 subject；`JsMappingFunction` int/string arg；官方 S172 15 用例一致（republish 运行期未实现，见边界） |
| JetStream StreamConfig mirror 与 sources 跨流语义校验 | `js_validate_stream_cross_stream`（handler 调用）：源/目标流 max_msg_size 10030/10046、mirror_direct 继承与 10157、external deliver/api 前缀 10024/10022/10021/500-10052、source/mirror BFS 环 500/10052；`js_stream_graph_node`；官方 S171 5+21+7 探针一致（集群/file/UPDATE/运行期未实现，见边界） |
| JetStream StreamConfig mirror 与 sources 语义校验 | `js_validate_stream_source_semantics`：mirror 互斥/consumer/filter/marker/transform/name（10143/10031/10173/10198/10209/10186/10213/10150/10151/10154/10152/10142、500/10052）；sources schedules/name/`composeIName` 去重/filter+transforms/transform/overlap/consumer/`composeCName` 去重（10187/10141/10140/10144/10145/10146/10147/10215/10216）；duplicate_window 仅无 mirror/sources 时默认；官方 S170 37+8 探针一致（跨流/external/环/运行期未实现，见边界） |
| JetStream StreamConfig mirror 与 sources 嵌套解码 | `js_stream_source_unknown_field`/`js_validate_stream_source_fields`：StreamSource/SubjectTransformConfig/ExternalStream/StreamConsumerSource 类型与 strict 未知键；mirror/sources null/[] 归一化；subjects 默认条件；mirror+subjects 400/10034；官方 S169 36+13 探针一致（运行期复制/溯源与其余语义未实现，见边界） |
| JetStream StreamConfig subject_transform 与 republish 映射函数校验 | `js_validate_mapping`/`js_new_subject_transform_error` 复刻 ValidateMapping 与 NewSubjectTransform（非严格）：`$N`/`{{wildcard|partition|split|splitFromLeft|splitFromRight|sliceFromLeft|sliceFromRight|left|right|random}}`、参数与索引、account 函数拒绝、after `>` token；transform 10156 精确错误、republish 10052；官方 S168 26+6 探针一致（消息实际变换与 strict import 未实现，见边界） |
| JetStream StreamConfig subject_transform 与 republish 语义校验 | `js_parse_create`：transform 10155/10156（精简 NewSubjectTransform：src 空等价 `>`、dest 不得含 `*`、fwc 匹配）、republish 空 src→`>`、pedantic 10157、隐式变换替换、循环与 republish transform 500/10052；归一化 src/dest 写回；官方 S167 16+5 探针一致（映射函数 token 完整校验未实现，见边界） |
| JetStream StreamConfig subject_transform 与 republish 嵌套解码 | `js_validate_stream_create_config_fields`：SubjectTransformConfig（src/dest string）、RePublish（src/dest string、headers_only bool）类型与严格未知键；null→omit、缺失字段→空串投影；官方 S166 17+6 探针一致（映射语义未实现，见边界） |
| JetStream StreamConfig placement 解码与 preferred 限制 | `js_validate_stream_create_config_fields`：placement server.Placement、cluster/preferred/tags 类型与元素路径；strict 嵌套未知键；归一化 {}→omit、tags:[]→{}、tags:[null]→[""]；preferred 非空 500/10052；官方 S165 20+8 探针一致 |
| JetStream Stream 特性约束矩阵与检查顺序 | `js_parse_create`：sealed/mirror_direct 前置；rollup-deny_purge→counter→discard_new_per→marker→schedules→persist async 顺序；21+5 探针与官方一致 |
| JetStream Stream 版本元数据与所需 API level | `js_required_api_level`：batched=4、counter/atomic/schedules/async persist=2、TTL/marker=1、默认 0；`_nats.level=5`、`_nats.ver=2.15.4`、`_nats.req.level` 投影；伪造 `_nats.*` 覆盖；官方 S163 12+12 探针一致 |
| JetStream Stream 名称/描述/metadata 长度与 replicas 校验 | `js_parse_create`：name 路径分隔符 10128、isValidAssetName/255、description 4096、metadata 131072（含 _nats.req.level）、replicas >5 10052/<0 10133；官方 S162 14+5 探针一致 |
| JetStream Stream 默认 subjects 与校验 | `js_parse_create` 默认 [name]；IsValidSubject/保留命名空间/`>`/SubjectsCollide 文案；handler 已有 stream 10065；官方 S161 26+7 探针一致 |
| JetStream StreamConfig metadata 与 consumer_limits 嵌套解码 | `js_validate_stream_create_config_fields`：metadata map[string]string 与 consumer_limits 子字段 Go 类型文案（含 map key / consumer_limits.field 路径）；null 值→空串、null/0 子字段省略、负值保留；strict 嵌套未知键 10025；官方 S160 24+11 探针一致 |
| JetStream StreamConfig pedantic 模式语义校验 | `js_parse_create` 读取 pedantic：limits < -1 pedantic 400/10157 否则 -1；默认 duplicate_window 小于 max_age pedantic 400/10157；标记 TTL/schedules rollup pedantic 500/10052；官方 S159 18+9 探针一致 |
| JetStream StreamConfig 时间字段语义校验 | `js_parse_create` 默认值后校验 max_age/duplicate_window 负值、边界与 >max_age；subject_delete_marker_ttl 负值/<1s 与 allow_msg_ttl/rollup/deny_purge 归一化；官方 S158 17+9 探针一致 |
| JetStream StreamConfig 标量字段类型解码 | `js_validate_stream_create_config_fields` 的 scalar_fields 表：description string、int/int64/int32/uint64、time.Duration、bool；kind/数值范围校验与原始数字字面量；`null` 删除键复用默认值；官方 S157 39+3 探针一致 |
| JetStream StreamConfig 集合与枚举字段解码 | `js_validate_stream_create_config_fields`：subjects 类型、retention/storage RAW 精确、discard RAW 小写、compression 字符串/算法、persist_mode default/async/空；storage 改用 10025；官方 S156 28+3 探针一致 |
| JetStream ACCOUNT.INFO domain 投影 | `$JS.API.INFO` handler 在 jetstream_domain 非空时加入 response.domain；默认与域 API 规范化后共用分支；官方 typed/raw 差分验证 |
| `JetStreamVarz`/`JetStreamConfig`/`JetStreamStats`/`JSLimitOpts`；`updateJszVarz`、`usageStats`、`dynJetStreamConfig`、Windows `sysmem.Memory`/`diskAvailable` | `jetstream_varz_json`、`total_physical_memory_bytes`（Windows `GlobalMemoryStatusEx`）、`default_jetstream_max_memory`（总物理内存 `/4*3`，未知回退 256MiB）；`max_storage=1TiB`、`store_dir` 规范化、`strict`/`sync_interval`、`js_storage_record_size`/`js_reserved_bytes` 聚合与默认 limits；仅启用单机无 stream 子集 |
| `usageStats().memUsed/storeUsed`、`/jsz` 与 `ACCOUNT.INFO` 的 memory/storage 分类 | `js_storage_bytes` 按 `config.storage`（file/其他）累计 `js_storage_record_size`；varz stats、jsz 顶层/account_details、`$JS.API.INFO` 使用拆分；bytes=memory+storage；文件仍为自定义 JSON 快照 |
| `opts.MaxPending` / `client.out.pb` / `SlowConsumerPendingBytes` / `Varz.{MaxPending,SlowConsumers}` | `ServerConfig.max_pending`、`ClientShared.{pending_bytes,max_pending,session_close,slow_consumer}`、`ClientShared::send`、`write_loop` 递减、`ClosedReason::SlowConsumerPendingBytes`、`/varz.max_pending`/`slow_consumers`、真实 `/connz.pending_bytes` |
| `opts.WriteDeadline` / `DEFAULT_FLUSH_DEADLINE` / `handleWriteTimeout` / `SlowConsumerWriteDeadline` / `Varz.WriteDeadline` | `ServerConfig.write_deadline`、`Server::start` 0 归一化、`ClientShared.slow_write_deadline`/`mark_slow_write_deadline`/`slow_consumer_close_reason`、`write_loop` 的 `tokio::time::timeout` + `Weak`、`ClosedReason::SlowConsumerWriteDeadline`、`/varz.write_deadline`；未实现 `write_timeout` 策略与其他连接类型 |
| `opts.WriteTimeout` / `WriteTimeoutPolicy` / `Varz.WriteTimeout` | `WriteTimeoutPolicy`、`ServerConfig.write_timeout`、`for_client()`、`varz_name()`、`/varz.write_timeout`（default 省略）、`ClientShared::handle_write_timeout`、`write_loop` 批次与 retry 进展判定 |
| `client.scStats` / `NumSlowConsumers*` / `Varz.SlowConsumersStats` | `ServerShared.slow_consumer_clients`、`ClientShared::mark_slow_consumer`/`mark_slow_write_deadline`/`handle_write_timeout` 同步递增、`/varz.slow_consumer_stats {clients,routes,gateways,leafs}`；routes/gateways/leafs 固定 0 |
| `handleWriteTimeout` 的 `isSlowConsumer`、Detected/State 与 `Noticef`；`flushOutbound` 的 Recovered 通知与清除；`queueOutbound` 的 MaxPending 通知 | `ClientShared.slow_consumer_retrying`、`handle_write_timeout(write_deadline, chunks, attempted)`、`mark_slow_consumer`、`write_loop` 的 flush 起始计时与完整批次恢复清除、`slow_consumer_max_pending_notice`/`slow_consumer_timeout_notice`/`slow_consumer_recovered_notice`；`[INF]` 与官方 pid/日期前缀不逐字比较 |
| `client.getRTT` / `processPong` / `ConnInfo.RTT` / `ByRTT` | `ClientShared.rtt_nanos`/`rtt_start`、`mark_connect_rtt`/`mark_rtt_ping`/`record_rtt_pong`、`connz_open_entry`/`connz_closed_entry` 的 `rtt`、`ClosedClientRecord.rtt_nanos`、`format_go_duration`、`ConnzSort::Rtt` |
| `ConnInfo.TLSVersion`/`TLSCipher`/`TLSPeerCerts`/`TLSFirst`、`makePeerCerts`、`tlsVersion` | `TlsConnInfo`、`capture_tls_info`、`go_cipher_suite_name`、`tls_peer_cert_info`、`ClientShared::set_tls_info`/`tls_info`/`peer_certificate`、`connz_add_tls_fields`；关闭快照清除证书链，仅保留 version/cipher/TLS-first |
| `pkix.Name.String` / `makePeerCerts` subject | `go_name_string`/`go_subject_string`、`go_escape_rdn_value`、`tls_peer_cert_info`；标准 RDN 固定顺序、末值规则、未知字符串属性反向追加 |
| `Subject.ToRDNSequence().String` / `checkClientTLSCertSubject` | `go_rdn_sequence_string` 排除未知属性，供 `authenticate_tls_map` 精确匹配 users；未实现 LDAP DN Equal/重排与 DC 后缀 |
| `stallClientMinDuration`/`stallClientMaxDuration`/`stallTotalAllowed`、`queueOutbound` 的 75% gate、`deliverMsg`/`stalledWait`、`flushOutbound` gate 关闭 | `StallGate`、`ClientShared::{maybe_open_stall_gate,maybe_close_stall_gate,close_stall_gate,stall_snapshot}`、`write_loop` gate 关闭、`State::stall_plan`、`stall_fast_producer`、`stalls`/`stalled_clients` |
| `opts.NoFastProducerStall` / `deliverMsg` 跳过已停滞目标 | `ServerConfig.no_fast_producer_stall`、`publish_with_responders` 的 `drop_if_stalled`、`State::deliver` 的 `stall_snapshot()` 丢弃检查、qsubs 下一候选；`publish_internal_reply`/`deliver_js_message` 保持 false |
| `markConnAsClosed(StaleConnection)` 的 `staleConnections`/`staleStats`；`Varz.StaleConnections`/`StaleConnectionStats` | `ServerShared.stale_connections`/`stale_connection_clients`、`finalize_closed_client` 的 reason 检查、`/varz` 的 `stale_connections` 与 `stale_connection_stats {clients,routes,gateways,leafs}`；仅 CLIENT 真实计数 |
| `deliverMsg` 对选中 queue group 目标执行 `stalledWait`；组内失败换下一候选 | `Sublist::preview_match`、`State::stall_plan` 的每 group 一次 `fastrand` 与首个可投递成员检查、`QueueChoice{group,start}` 在 `publish_with_responders` 复用；内部发布不等待 |
| `ConnInfo.NameTag`（`auth=1`，默认 `$G`）/ `ConnInfo.MQTTClient` / `HandleConnz` 解析 `mqtt_client` / HTTP 忽略 `filter_subject` | `connz_open_entry` 写 `name_tag="$G"`；`ConnzEntry.mqtt_client=None`；`connz_json` 解析 `mqtt_client` 并由 `connz_matches_filters` 过滤开放/关闭记录；`connz_closed_entry` 默认账户不写 `name_tag`；不读取 `filter_subject` |
| `monitor_sort_opts.go` / `decodeSubs` / `SubDetail` / `Connz(user,acc)` / `ConnInfo.NameTag` / `HandleConnz(mqtt_client)` | `ConnzSort`/`decode_connz_sort`、`ConnzSubsMode`/`decode_connz_subs`、`ConnzEntry{mqtt_client}`、`connz_sort_entries`、`connz_subscription_detail`、`connz_matches_filters`、`connz_open_entry` 的 `name_tag="$G"` 与 `connz_json` 的 `mqtt_client` 过滤；`ClientSubscriptionSnapshot` |
| `tls.Config.CipherSuites` / `gateTLSConfig` / Go cipher preference | `TlsCipherSuite`、`parse_tls_block`、`go_ordered_ring_cipher_suites`、provider TLS1.2 过滤、`ServerConfig.ignore_client_order` |
| `opts.TLSConfig` / `TLSHandshakeFirst` / `TLSHandshakeFirstFallback` / `tc.MinVersion` / `doTLSServerHandshake` | `BuiltTls` / `TlsAcceptor::accept` / `TlsConfig.{verify_client,handshake_first,handshake_first_fallback,min_version,timeout}` |
| `Info.TLSRequired` / `Info.TLSVerify` | `InfoJson.{tls_required,tls_verify}` |

## active ephemeral push 与 inactive 删除（S230）

- `js_expire_inactive_consumers`对非pull（有deliver_subject）consumer检查`js_has_delivery_interest(state, deliver_subject)`：存在客户端delivery interest则不进入inactive过期删除；无interest才按threshold，pull仍走S229 pending AckWait宽限。上游`updateDeliveryInterest/deleteNotActive`对push `o.active`直接保留，interest消失才启动删除timer。
- S230：official async-nats File ORDERS named ephemeral push EP1（durable None、`_INBOX.s230.ephemeral.deliver`、ack_wait30s、inactive_threshold1000ms），订阅、publish orders.live并接收ACK，保持订阅1600ms：参考cons1/EP1存在/push_bound=true/ackpending0；候选修复前cons0/consumer-missing，修复后一致。
- 未独立验证无interest push到期删除、push queue/group、durable push阈值、默认5s、restart前后timer/重绑、jitter；自定义JSON/无fsync/完整File业务仍P0。

## v0.240.0 的 inactive pull 等待 pending AckWait（S229）

- `js_expire_inactive_consumers`恢复后的消费者不再只看`now-inactive_since>=threshold`。识别pull（无/空deliver_subject）后，在阈值外要求全部pending满足`now-delivered_at >= js_ack_wait_duration(config)+effective_threshold`，然后才从过期集合移除并持久化删除；push仍只按interest/阈值处理。S229：File ephemeral pull E3 ack_wait500ms/threshold1000ms fetch不ACK→restart，1250ms参考有consumer候选修复前后为0/1，2950ms两侧0且再重启不复现。
- 未模拟上游pull dthresh随机100–1000ms抖动；仅单pending/宽裕观察时点；多pending、backoff、exhausted、重投时间戳、waiting heartbeat与live activity重置仍未覆盖。自定义JSON/无fsync/完整File业务仍为P0。

## v0.239.0 的 inactive consumer 删除持久化（S228）

- **上游行为**：ephemeral inactive threshold到期时删除consumer并持久删除结果，之后重启不应重新恢复。上游inactive timer有延迟/抖动，因此测试留宽等待窗口。
- **差异**：S227保存全部consumer后，maintenance中js_expire_inactive_consumers从内存移除到期E2，但persist条件只看max_age消息过期；删除未落盘，第二次重启时旧快照把E2复活。参考二次重启E2缺失，候选仍存在。
- **修复**：js_expire_inactive_consumers改为返回bool（expired列表非空）；维护tick计算inactive_removed=js_expire_inactive_consumers(&mut state)，并以`expired || inactive_removed`作为persist_file_streams条件，使inactive删除后的File快照同步写盘。max_age过期和inactive删除共存于同一tick的持久化。
- **S228**：official async-nats typed File ORDERS named ephemeral E2（durable None、inactive_threshold1000ms、ack_wait30s）；首次重启恢复E2 config，空闲3000ms仅HTTP /jsz consumers0，第二次重启E2不存在。修复后参考/候选一致。
- **边界**：仅显式1s阈值的named ephemeral pull；默认5s阈值、匿名命名、ephemeral push、重绑、inactive计时重置/抖动、精确timer相位未验证；无fsync/崩溃保证，非上游filestore格式。

## v0.238.0 的 ephemeral consumer 快照与恢复（S227）

- **上游依据**：JetStream恢复读取consumer meta，包括ephemeral；内部先以durable形式添加再`switchToEphemeral`，保留name/config/state，inactive阈值决定后续删除。ephemeral push同样由live interest重新绑定。
- **修复**：移除load_file_streams和persist_file_streams中`js_consumer_is_durable`过滤；PersistedFileStream.consumers保存所有consumer（durable pull/push、named ephemeral pull/push），load恢复其config/state/pending/绝对时间。`push_bound`仍为false由SUB重绑，`waiting_count`/rate reset，`inactive_since=now`；默认或显式inactive阈值继续走既有js_expire_inactive_consumers。
- **S227**：official async-nats typed File ORDERS named ephemeral pull E1（name E1、durable_name None、ack_wait30s、inactive_threshold30s）；ephemeral-one交付不ACK。修复前重启consumer-missing；修复后恢复name E1/durable None/delivered1/1/ackpending1/inactive30000ms，使用旧reply ACK后floor1/1、ackpending0、pending0。S219/S220回归通过。
- **边界**：只验证显式30s阈值的named ephemeral pull停止重启与ACK；默认inactive阈值、重启后inactive过期计时、匿名服务端命名、ephemeral push重绑、二次重启未验证；自定义JSON/无fsync/非上游格式。

## v0.237.0 的后台 max_age 维护与快照（S226）

- **上游依据**：stream在存储/恢复后使用max_age age timer主动清理过期消息；cleanup经storeUpdates/decStreamPending终结匹配pending，不依赖下一次API请求。
- **差异**：候选此前仅在handle_js_api、publish subject预清理、consumer next、push deliver等路径调用js_expire_stream；空闲时的维护tick不检查max_age。S226只查询/js_z时，参考已清空，候选仍messages1/acks1。
- **修复**：新增`js_expire_streams_background(&mut State) -> bool`，遍历js_streams调用既有js_expire_stream并比较message count变化。10ms维护tick的起始调用该函数；若任一stream发生过期，在该tick维护工作完成后调用state.persist_file_streams，把File stream消息/consumer pending/floor变化写入自定义JSON。js_expire_stream已有pending终结与first_seq/first_ts更新逻辑。
- **S226**：official async-nats typed File max_age1000ms、durable pull C6交付不ACK；1400ms期间不调用JS API，仅HTTP /jsz?consumers=1。参考/候选stream messages0/bytes0/first_seq2/last_seq1、consumer floor1/1/ackpending0/pending0/redelivered0。S224/S225回归通过。
- **边界**：仅单消息+单pending后台到期；多消息部分过期、组合限制、到期后立即重启、内存stream后台TTL独立证据、精确timer相位未验证；自定义JSON/无fsync/非上游格式。

## v0.236.0 的 File TTL 到期终结 pending（S225，官方证据，无src变化）

- **上游依据**：File max_age到期删除消息触发storage remove callback/storeUpdates→decStreamPending(seq,subj)，匹配consumer pending异步processTerm，更新ack floor/ack活动。sparse consumer pending不会悬留。
- **候选路径**：S224恢复消息原始published_at后，`js_expire_stream`按`published_at.elapsed() >= max_age`删除消息，并调用`js_terminate_pending_for_removed_message`：匹配filter的pending移除、store_pending时重算ack floor、写ack_last_active；API后快照持久化。
- **S225**：official async-nats File ORDERS max_age2000ms、durable pull C5（ack_wait30s）；ttl-pending交付不ACK，重启前delivered1/1、ackpending1；重启后info不变。等待原始max_age超过后info触发到期：stream messages0/bytes0/first_seq2/last_seq1，consumer ack_floor1/1、ackpending0、pending0、num_redelivered0。
- **边界**：仅单pending/单TTL消息；多pending部分过期、后台timer在无API时的主动清理、与max_msgs/max_bytes/rollup/schedules组合、TTL到期后再次重启未验证；自定义JSON/无fsync/非上游格式。

## v0.235.0 的 File 消息时间恢复与 max_age（S224）

- **上游依据**：文件store恢复消息会保留原始消息timestamp；stream max_age过期检查与age timer使用原始消息时间，重启不应重新计时。
- **差异**：v0.234.0的load_file_streams把恢复消息的`published_at`设置为`tokio::time::Instant::now()`；S224参考在原始发布3s后过期，候选仍messages1/bytes47/first_seq1。
- **修复**：新增`js_rfc3339_to_instant(value)`解析RFC3339 time，用`SystemTime::now().duration_since(message_time)`得到age并从`Instant::now()`减去，解析失败回退now；load用该值作为`JsMessage.published_at`。S223 `js_rebuild_file_dedup`不再重复解析time，改用恢复后的published_at判window/作dedup时间，回归通过。
- **S224**：official async-nats typed File ORDERS max_age=3000ms发布ttl-one；1200ms后停止重启，再等待2200ms。参考/候选最终messages0/bytes0/first_seq2/last_seq1，1 normalized event PASS。
- **边界**：仅单消息到期；多消息不同时间/批量部分淘汰、恢复时已过期消息即时淘汰、TTL与consumer pending/rollup/schedules、waiting timer均未验证。仍为自定义JSON/无fsync/非上游格式。

## v0.234.0 的 File stream 去重表恢复（S223）

- **上游依据**：`server/stream.go rebuildDedupe`在stream恢复后按`duplicate_window`从消息时间窗内扫描存活消息，把带`Nats-Msg-Id`的header放入ddmap，并按其原始消息时间维护过期；这是恢复后的重建而非把ddmap序列化。
- **修复**：`load_file_streams`在构造messages BTreeMap后调用`js_rebuild_file_dedup(&saved.config,&messages)`，从`message.headers`的`Nats-Msg-Id`提取ID，解析RFC3339 `message.time`并计算age；age>=duplicate_window忽略，否则插入`(seq, Instant::now()-age)`。通过`Instant::checked_sub`处理age；`dedup`字段使用重建结果，后续publish仍按`at.elapsed()<duplicate_window`判重。
- **S223先失败后修复**：File ORDERS first带ID restart-dedup-1为seq1；重启后同ID second在参考返回seq1/duplicate=true且state messages1/bytes91/last_seq1、message1仍first；候选修复前存seq2/duplicate=false/messages2/bytes183/last_seq2。修复后一致；新ID存seq2，最终messages2/bytes182/last_seq2。
- **边界**：只按当前存活消息集重建，测试覆盖默认window内唯一ID和重复拒绝；不验证窗口到期/ID重用、删除/purge后的重建、同ID覆盖或与max_msgs/rollup组合。内存stream不改；自定义JSON/无fsync/非上游格式，其余P0仍未解决。

## v0.233.0 的 ack_wait 跨重启到期语义（S222，官方证据，无src变化）

- **上游依据**：`server/consumer.go`恢复stored pending Timestamp与Redelivered计数；`applyState`根据AckWait/恢复的pending设置检查timer；`processAck`/`processNak`更新ack floor与pending状态。上游consumer state以秒级精度保存pending时间。
- **候选路径**：S219以绝对`delivered_at_unix_ms`保存pending投递时间，load换回`Instant`；`js_consumer_next`比较`now - delivered_at >= ack_wait`到期重投；fetch到期前waiting，维护循环服务到期的pull请求；ACK后更新并持久化floor/pending。
- **S222**：official async-nats typed File ORDERS durable pull C4（ack_wait2000ms）；发布one并fetch一次不ACK，等待250ms后停止重启；before/after info一致（delivered1/1、ackpending1、num_redelivered0）。重启后fetch等待到期收到one，message.info().delivered=2，delivered consumer2/stream1、num_redelivered1；ACK后floor2/1、ackpending0、pending0。
- **边界**：本测试仅比较最终交付/状态，不比较精确墙钟；不覆盖多次NAK/max_deliver、多pending交错、重启时间大于ack_wait、重投后再次重启或push timer。仍为自定义JSON/毫秒时间，无fsync/崩溃保证、非上游格式。

## v0.232.0 的 delayed NAK 重启语义（S221，官方证据，无src变化）

- **上游依据**：`server/consumer.go processNak` 在解析delay后将`pending[sseq].Timestamp`设为 `now - ack_wait + delay`，并通过`updateDelivered`进入persisted consumer state；恢复时pending保留，按该绝对时间到期重投。普通ack_wait使用原`delivered_at + ack_wait`。
- **候选路径**：S219将pending `redeliver_at_unix_ms`与`delivered_at_unix_ms`写入File stream快照；S220扩展durable push仍保留该字段。`js_ack_inner`对delayed NAK设置`redeliver_at=now+delay`，ACK分支后`persist_file_streams`；load在accept前恢复并转回`Instant`，fetch按`now >= redeliver_at`选择重投。
- **S221**：official async-nats typed File ORDERS durable pull C3（ack_wait30s）；one/two先交付，one发送`AckKind::Nak(Some(2s))`、two ACK；before与重启后info一致。重启后fetch等待到延迟到期收到one，message.info().delivered=2，delivered consumer3/stream2，num_redelivered1；ACK后floor3/2、ackpending0、pending0。
- **边界**：仅验证delayed NAK的持久化redeliver_at恢复路径，不证明普通ack_wait跨重启相位或多次NAK/max_deliver边界；自定义JSON/时间仍在进程停止重启范围内，非上游格式、无fsync/崩溃保证。

## v0.231.0 的 File storage durable push consumer 恢复（S220）

- **上游行为**：durable push consumer 的 config/deliver_subject 与 delivered/ack_floor/pending 状态随文件store恢复；重启时并无 live deliver interest，需要在客户端重新订阅deliver_subject后恢复下发。上游恢复逻辑对consumer状态在启动阶段恢复，`push_bound`/interest是运行时状态。
- **实现**：`js_consumer_is_durable`仅判断`durable_name`非空，因此S219快照同时包含durable pull与push consumer；push config中的`deliver_subject`、filter、ack_wait等随config保存，pending的绝对时间也保存。启动加载consumer时`push_bound=false`，不伪造订阅。
- **重新绑定**：客户端SUB deliver_subject时上游式`js_trigger_push_for_subject`匹配当前存活订阅、置`push_bound=true`并调用`js_push_deliver`；重启后new publish经`js_push_new_messages`触发投递。`$JS.ACK.*`后快照持久化floor/pending。
- **S220**：official async-nats typed File ORDERS durable push C2（deliver_subject `_INBOX.s220.deliver`，ack_wait30s）。重启前交付one/two、ACK one，delivered2/2、floor1/1、ackpending1；修复前候选重启consumer-missing。修复后重启info恢复同state且push_bound=false；重新messages订阅绑定true，发布three收到并ACK，再用重启前reply ACK two，floor3/3、ackpending0、pending0；第二次重启后恢复并重新绑定。参考/候选一致。
- **仍未完成**：ephemeral consumer、dedup、waiting/heartbeat、ack_wait/redelivery timer与rate reservation未恢复；重启后ack_wait重投相位未独立验证；自定义JSON/时间戳并非上游filestore/consumer-state格式，无fsync/崩溃保证、完整File语义、async flush与复制集群。

## v0.230.0 的 File storage durable pull consumer 恢复（S219，受限子集）

- **上游依据**：`server/consumer.go` 的 `writeStoreStateUnlocked` 保存Delivered/AckFloor/Pending/Redelivered，`readStoredState`/`applyState`恢复；`server/filestore.go` 的 `consumerFileStore.Update`持久化consumer state，流元数据恢复时recover consumer；单机重启后durable consumer继续存在。
- **快照**：`PersistedFileStream.consumers` 使用`#[serde(default)]`，保持现有版本1快照兼容。仅durable pull consumer（`durable_name`非空且无`deliver_subject`）写入；保存config、created、filters、next_seq/skip状态、delivered/ack_floor序列与last_active、pending的序号/交付次数/绝对unix毫秒`delivered_at`和`redeliver_at`/exhausted/store_pending。
- **恢复**：`load_file_streams`在accept前恢复consumer并在`js_unix_ms_to_instant`把绝对时间换回`Instant`；durable pull config可被后续`CONSUMER.INFO`与fetch继续使用。`waiting_count`重置0，rate token/reservation重置，ephemeral/push consumer与dedup不写入。
- **持久化时点**：JetStream API调用后及成功File publish后已调用`persist_file_streams`；`$JS.ACK.*`状态变更路径在`js_ack`后新增调用，覆盖ACK/NAK/TERM/WPI引起的pending/floor变化。该自定义JSON仍为同步tmp+rename，不是上游文件格式，无fsync/崩溃一致性。
- **S219**：official async-nats typed File ORDERS创建durable pull C1，fetch two/ACK one后delivered2/2、floor1/1、pending1；重启参考恢复相同状态，候选修复前consumer缺失；修复后fetch three并ACK、用旧reply ACK原pending two，floor3/3、pending0，第二次重启后仍恢复。1 normalized event PASS。

## v0.229.0 的 File storage 记录计费（S218，修复记录大小差异）

- **上游依据**：`nats-server v2.15.4` 的 `server/filestore.go fileStoreMsgSizeRaw` 按磁盘记录计算：无 headers 为 `22 + slen + mlen + 8`，有 headers 为 `22 + slen + 4 + hlen + mlen + 8`；内存 `server/memstore.go memStoreMsgSizeRaw` 才是 `slen + hlen + mlen + 16`。
- **差异**：v0.228.0 的 `js_record_size` 对 File stream 也复用内存公式，导致 `state.bytes`（参考51/候选37）与 `max_bytes` 准入判断偏小。
- **修复**：新增 `js_file_record_size` 与 `js_storage_record_size(storage, subject, headers, payload)`，按 `config.storage` 分派；接入 `js_state`、File store 的 max_bytes old 驱逐、publish 的 discard=new max_bytes 拒绝、`/jsz` 总 bytes/stream state。
- **差分**：S218 的 File `FIT`（max_bytes51/discard new）接受 `orders.1`=`persisted-one`（51B记录），state.bytes 0→51；File `SMALL`（max_bytes49）的同长度 `small.1` 记录50B被拒为 code503/err_code10077；重启后 FIT bytes51 保持。修复前参考/候选分别为51/37，SMALL 被候选错误接受。
- **仍未完成**：自定义JSON快照、无fsync/目录同步/崩溃保证、consumers/pending/dedup/定时状态不持久化、File TTL/retention/schedules/marker执行、async flush 与复制/集群均未对齐。

## v0.228.0 的 File storage 快照事务边界（S217，受限子集）

- `js_parse_create` 现允许 `storage:"file"` 并保留原值，未知storage仍拒绝；此前无条件memory-only的P0缺口开始收敛，但远非完整filestore。
- `State.file_store_path` 在 JetStream 启用且配置 `store_dir` 时为 `<store_dir>/jetstream/nats-rs-state-v1.json`。`State::new` 在accept客户端前同步加载版本1 JSON，只恢复storage=file的stream：subjects/config/created/messages(subject,seq,data,headers,time)/next_seq/first_seq/last_seq/first_ts/last_ts；`published_at`重建为当前`Instant`，consumers/dedup恢复为空。
- JetStream API调用返回后及`js_store_message`成功存入/publish后调用`persist_file_streams`：过滤File stream，把内存stream子集序列化为自定义JSON，写同目录`.json.tmp`后rename覆盖。memory stream不写盘。写/编码失败目前仅stderr，不回滚已变更的内存状态或API响应。
- S217使用official async-nats创建File ORDERS（orders.*、allow_direct=true），typed publish `orders.1`=`persisted-one`等待ack，停止服务器并同store_dir重启：参考和候选配置storage File/subjects/allow_direct、消息数0→1、first/last seq1、raw msg subject/seq/payload均一致。
- **未达到1:1的边界**：自定义JSON不是上游filestore数据/索引格式；无fsync/目录同步/崩溃断电与写失败恢复；不持久化consumers(含durable)、pending/ackfloor、dedup、rate reservation及定时状态；File `state.bytes`上游含记录开销，S217实测reference=51/candidate=37，测试明确排除该字段。async persist mode真实File flush、完整TTL/retention/schedules/marker执行、复制与集群仍未实现。

## v0.216.0 的事务边界

- **CREATE counter stream与TTL互斥独立验证（S205，无代码改动）**：上游checkStreamCfg在AllowMsgCounter且AllowMsgTTL时返回"counter stream cannot use message TTLs"（code500/err_code10052）。S205 typed create memory ORDERS allow_message_counter=true、allow_message_ttl=true被拒且不留stream；随后合法counter create成功counter=true/ttl=false；v0.215.0校验与参考一致。File storage仍为首要P0。

- **counter stream CREATE互斥校验（S204）**：上游stream.go checkStreamCfg对AllowMsgCounter=true检查：DiscardNew→"counter stream cannot use discard new"；AllowMsgTTL→"counter stream cannot use message TTLs"；AllowMsgSchedules→"counter stream cannot use message schedules"；Retention!=Limits→"counter stream can only use limits retention"（均code500/err_code10052）。候选js_parse_create未校验，错误接受counter+discard new并占用名称。修复：js_parse_create在discard_new_per校验后、persist_mode前对allow_msg_counter==true依次实现四条拒绝。S204 official async-nats先create memory ORDERS allow_message_counter=true/discard New：参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10052),description:"counter stream cannot use discard new"})且不创建；候选修复前错误成功导致随后合法create报400/10058 already in use。随后合法create discard Old成功typed info Old/counter=true。修复后两端与参考一致，只有discard=new分支有本轮官方差分；TTL/schedules/retention三条已实现未单独验证，counter真实消息语义仍未实现；File storage仍为已确认P0。

- **UPDATE启用schedules时discard=new互斥独立验证（S203，无代码改动）**：v0.213.0在STREAM.UPDATE schedule启用分支加入有效discard=="new"拒绝但未单独官方验证；上游stream.go checkStreamCfg对更新后的cfg在AllowMsgSchedules且DiscardNew时返回NewJSStreamInvalidConfigError("message scheduling cannot use discard new")（code500/err_code10052）。S203 official async-nats创建普通memory ORDERS allow_message_schedules=false/discard Old；typed update同时设allow_message_schedules=true、discard New：参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10052),description:"message scheduling cannot use discard new"})，typed get_stream info保持discard Old、allow_message_schedules=false、allow_rollup=false、deny_purge=false。候选现有v0.213.0新校验与参考完全一致，1 normalized event PASS，本轮未改src。真实File storage P0仍未解决（候选仍显式返回400/10003只支持memory）。

- **STREAM.UPDATE启用allow_msg_schedules规范化（S202）**：上游stream.go checkStreamCfg对更新后的有效cfg同样执行调度配置规范化：allow_msg_schedules=true时非pedantic场景若allow_rollup=false则设allow_rollup=true、deny_purge=false，结果用于typed update响应与后续get_stream。v0.207.0只修复CREATE规范化，UPDATE false→true路径只合并字段，留下schedules=true/allow_rollup=false无效配置。修复：STREAM.UPDATE在旧schedules true→false拒绝检查后，若请求有效allow_msg_schedules==true：先拒绝有效discard=="new"（js_error code500/10052 message scheduling cannot use discard new，UPDATE错误分支已实现未单独官方验证）；若allow_rollup_hdrs!=true则设allow_rollup_hdrs=true、deny_purge=false，再继续persist_mode检查并写回config。S202 official async-nats创建普通memory ORDERS allow_message_schedules=false；typed update设allow_message_schedules=true（默认discard Old，未显式allow_rollup）。参考update响应和随后get_stream typed info均为schedules=true/allow_rollup=true/deny_purge=false；候选修复前两者rollup=false；修复后与参考一致。File storage仍被候选显式拒绝（400/10003 v0.6 supports only storage: "memory"），因此async+allow_atomic的File上游错误当前无法匹配，仍是已确认P0差距。

- **CREATE discard_new_per_subject正数上限约束独立验证（S201，无代码改动）**：v0.202.0已实现CREATE/UPDATE共用合法性约束，S192验证CREATE的discard必须new，S193验证UPDATE的max_msgs_per_subject<=0；CREATE第二条此前未单独实测。上游stream.go checkStreamCfg在DiscardNewPer且MaxMsgsPer<=0返回NewJSStreamInvalidConfigError("discard new per subject requires max msgs per subject > 0")（code500/err_code10052）。S201 official async-nats先create memory ORDERS discard New/max_messages_per_subject=-1/discard_new_per_subject=true：参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10052),description:"discard new per subject requires max msgs per subject > 0"})且不创建；随后同名合法create改max_messages_per_subject=1成功，typed info显示discard=New/discard_new_per_subject=true/max_messages_per_subject=1。候选现有v0.211.0的js_parse_create校验两端与参考一致，1 normalized event PASS，本轮未改src。

- **CREATE async persist_mode仅file storage约束独立验证（S200，无代码改动）**：v0.210.0已在js_parse_create对persist_mode=="async"实现三条兼容性检查，只官方验证了STREAM.UPDATE内存路径；本轮验证CREATE。上游stream.go checkStreamCfg在PersistMode==AsyncPersistMode且Storage!=FileStorage时返回NewJSStreamInvalidConfigError("async persist mode is only supported on file storage")（code500/err_code10052）。S200 official async-nats先create memory ORDERS storage Memory/persist_mode=Some(Async)：参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10052),description:"async persist mode is only supported on file storage"})且不创建；随后同名合法create memory ORDERS默认persist_mode成功，typed info persist_mode=None。候选现有v0.210.0的create校验两端与参考一致，1 normalized event PASS，本轮未改src。File+async真实持久化、replicas>1/allow_atomic另两条async约束仍未验证/完成。

- **async persist_mode兼容性与不可更改（S199）**：上游stream.go checkStreamCfg在schedule检查后判定PersistMode==AsyncPersistMode：storage必须File（否则"async persist mode is only supported on file storage"）、replicas不可>1（"async persist mode is not supported on replicated streams"）、不可同时allow_atomic_publish（"async persist mode is not supported with atomic batch publish"），均code500/err_code10052；configUpdateCheckLocked另拒绝old.PersistMode!=cfg.PersistMode，返回"stream configuration update can not change persist mode"。候选CREATE/UPDATE均未校验，memory stream可错误启用async。修复：js_parse_create在schedule校验前对persist_mode=="async"实现三条兼容性检查；STREAM.UPDATE在discard_new校验后、sealed前对请求有效persist_mode=="async"用合并后的有效storage/replicas/allow_atomic同样检查，并在schedule检查后比较旧与新有效persist_mode（缺省default），不同返回js_error("stream_update_response",500,10052,"stream configuration update can not change persist mode")。S199 official async-nats创建memory ORDERS默认persist_mode（typed info None）成功；typed update设persist_mode=Some(Async)、storage Memory。参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10052),description:"async persist mode is only supported on file storage"})，typed get_stream info仍None；候选修复前返回Ok并显示Some(Async)，修复后typed错误及最终None与参考一致。只有file storage约束有本轮官方差分；另两条async约束、File+async真实持久化行为、文件路径persist_mode不可更改尚未官方验证，候选File storage仍非真实磁盘持久化。

- **UPDATE allow_msg_counter true→false分支独立验证（S198，无代码改动）**：v0.206.0用有效新旧布尔值不等拒绝counter setting变化，只官方验证了false→true；本轮验证反向禁用。上游stream.go configUpdateCheckLocked的cfg.AllowMsgCounter != old.AllowMsgCounter对任一方向返回"stream configuration update can not change message counter setting"（code500/err_code10052）。S198 official async-nats（typed server_2_11/12字段）创建memory ORDERS allow_message_counter=true成功，typed info确认true；typed update_stream设false参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10052),description:"stream configuration update can not change message counter setting"})，typed get_stream info保持true。候选v0.206.0现有实现与参考完全一致，1 normalized event PASS，本轮未改src。counter stream真实计数业务及TTL/调度互斥仍未完成。

- **调度stream的discard=new互斥独立验证（S197，无代码改动）**：v0.207.0在js_parse_create加入allow_msg_schedules与discard=new互斥校验但未单独官方验证；上游stream.go checkStreamCfg在allow_msg_schedules分支首先拒绝DiscardNew，返回NewJSStreamInvalidConfigError("message scheduling cannot use discard new")（code500/err_code10052）。S197 official async-nats先create memory ORDERS allow_message_schedules=true/discard New：参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10052),description:"message scheduling cannot use discard new"})且不创建。随后同名合法create allow_message_schedules=true/discard Old成功，typed info为schedules=true/allow_rollup=true/deny_purge=false。候选现有v0.207.0实现两端与参考一致，1 normalized event PASS，本轮未改src。

- **allow_msg_schedules的CREATE规范化与UPDATE不可禁用（S196）**：上游stream.go checkStreamCfg对allow_msg_schedules=true的非pedantic配置要求discard!=new（否则"message scheduling cannot use discard new"）；若allow_rollup=false则自动设allow_rollup=true、deny_purge=false。configUpdateCheckLocked拒绝old.AllowMsgSchedules && !cfg.AllowMsgSchedules，返回"message schedules can not be disabled"（code500/err_code10052）。候选js_parse_create未规范化调度stream，STREAM.UPDATE也允许禁用。修复：js_parse_create在discard_new_per校验后检查allow_msg_schedules==true：discard=="new"返回js_error code500/10052 message scheduling cannot use discard new（已实现未单独官方验证）；allow_rollup_hdrs!=true时设置allow_rollup_hdrs=true、deny_purge=false。STREAM.UPDATE合并前记录旧allow_msg_schedules及请求有效值（显式true才true，false/省略默认false），旧true而新false返回js_error("stream_update_response",500,10052,"message schedules can not be disabled")，不修改stream。S196 official async-nats创建memory ORDERS allow_message_schedules=true：参考typed info为schedules=true/allow_rollup=true/deny_purge=false，候选修复前allow_rollup=false；随后typed update设allow_message_schedules=false，参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10052),description:"message schedules can not be disabled"})，typed info保持三flags true/true/false；候选修复前返回Ok。修复后创建typed配置、拒绝错误及最终flags与参考一致。消息调度实际执行语义、update false→true、rollup/purge业务联动仍未完成。

- **STREAM.UPDATE allow_msg_counter不可更改（S195）**：上游stream.go configUpdateCheckLocked在allow_msg_ttl检查后拒绝cfg.AllowMsgCounter != old.AllowMsgCounter（任一方向均不可），返回NewJSStreamInvalidConfigError("stream configuration update can not change message counter setting")（code500/err_code10052）。候选只合并update未校验，错误把普通stream改成counter-enabled，且候选还没有消息counter业务实现。修复：STREAM.UPDATE合并前记录旧allow_msg_counter与请求有效allow_msg_counter（显式true才为true，false或省略默认均解码为false），二者不同即返回js_error("stream_update_response",500,10052,"stream configuration update can not change message counter setting")，覆盖false→true及true→false/省略，不修改stream。S195使用dev-dependency已启用的官方async-nats server_2_11/server_2_12 typed字段：创建memory ORDERS allow_message_counter=false，typed info确认false；typed update_stream设allow_message_counter=true。参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10052),description:"stream configuration update can not change message counter setting"})，typed get_stream info仍false。候选修复前返回Ok并显示true；修复后typed错误及最终false与参考一致。仅false→true经官方验证，true→false分支由同一比较实现但未单独验证；真实counter业务语义及与TTL/schedules的互斥等仍未完成。

- **STREAM.UPDATE allow_msg_ttl不可禁用（S194）**：上游stream.go configUpdateCheckLocked在discard_new_per检查后拒绝old.AllowMsgTTL && !cfg.AllowMsgTTL，返回NewJSStreamInvalidConfigError("message TTL status can not be disabled")（code500/err_code10052）。typed update的false按默认省略时上游视新cfg为false并拒绝；候选合并旧config后错误返回Ok。修复：STREAM.UPDATE合并前记录旧allow_msg_ttl及请求显式update_allow_msg_ttl；旧true而请求未明确true（false或省略默认）返回js_error("stream_update_response",500,10052,"message TTL status can not be disabled")，不修改stream。S194 official async-nats创建memory ORDERS allow_message_ttl=true成功，typed info为true；typed update设allow_message_ttl=false参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10052),description:"message TTL status can not be disabled"})，typed get_stream info仍allow_message_ttl=true。候选修复前返回Ok；修复后typed错误及最终true与参考一致。dev-dependency async-nats 0.53.0在ring/jetstream/server_2_10基础上启用server_2_11/server_2_12，支持typed allow_message_ttl/schedules/counter字段，版本不变、默认false字段仍被省略。allow_msg_counter不可改、allow_msg_schedules不可禁用、persist_mode不可改等其它update限制仍待实现/验证。

- **UPDATE discard_new_per_subject的max_msgs_per_subject<=0分支独立验证（S193，无代码改动）**：v0.202.0在STREAM.UPDATE已实现两条上游约束；S191仅验证第一条（discard必须new），第二条max_msgs_per_subject>0此前未实测。S193 official async-nats创建memory ORDERS discard Old/max_messages_per_subject=-1/discard_new_per_subject=false；typed update_stream设discard New/max_messages_per_subject=-1/discard_new_per_subject=true。参考返回typed错误JetStream(Error{code:500,err_code:ErrorCode(10052),description:"discard new per subject requires max msgs per subject > 0"})，typed get_stream info仍discard Old、discard_new_per_subject=false、max_messages_per_subject=-1。候选当前实现与参考完全一致（1 normalized event PASS），本轮未改src。

- **STREAM.CREATE非法discard_new_per_subject组合拒绝（S192）**：上游stream.go configUpdateCheckLocked的新配置约束与CREATE共用checkStreamCfg：discard_new_per_subject=true要求discard=new且max_msgs_per_subject>0，否则NewJSStreamInvalidConfigError对应description（code500/err_code10052）。v0.202.0仅给STREAM.UPDATE加校验，js_parse_create仍放行非法创建，甚至占用stream名称使随后合法创建失败。修复：js_parse_create补齐默认值后、创建stream前，若discard_new_per_subject==true则校验discard=="new"与max_msgs_per_subject>0，否则返回js_error code500/10052对应description且不插入stream。S192 official async-nats先create memory ORDERS discard Old/max_messages_per_subject=-1/discard_new_per_subject=true：参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10052),description:"discard new per subject requires discard new policy to be set"})且不创建；随后同名合法create discard New/max_messages_per_subject=1/discard_new_per_subject=true成功，typed info显示New/true/1。候选修复前非法create错误成功，导致合法create报400/10058 stream name already in use；修复后invalid_create typed错误、无残留stream、合法create及typed配置均与参考一致。CREATE的max_msgs_per_subject<=0分支已实现同逻辑但未单独官方验证；其它create/update限制仍待审计。

- **STREAM.UPDATE非法discard_new_per_subject组合校验（S191）**：上游stream.go configUpdateCheckLocked在retention检查后：cfg.DiscardNewPer==true要求cfg.Discard==DiscardNew，否则NewJSStreamInvalidConfigError("discard new per subject requires discard new policy to be set")（code500/err_code10052）；并要求cfg.MaxMsgsPer>0，否则"discard new per subject requires max msgs per subject > 0"。候选STREAM.UPDATE仅合并update，未校验该组合，错误启用discard_new_per_subject=true而discard=Old、max_msgs_per_subject=-1。修复：STREAM.UPDATE在retention检查后、sealed检查前，对有效config.discard_new_per_subject==true分别校验discard=="new"与max_msgs_per_subject>0，不满足返回js_error("stream_update_response",500,10052,各自上游description)，不修改stream。S191 official async-nats memory ORDERS discard Old/max_messages_per_subject=-1/discard_new_per_subject=false；typed update设discard_new_per_subject=true：参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10052),description:"discard new per subject requires discard new policy to be set"})，typed get_stream info保持Old/false/-1。候选修复前返回Ok并显示true；修复后typed错误code/err_code/description及最终状态与参考一致。max_msgs_per_subject<=0分支已实现但未单独官方验证；CREATE同名校验仍未实现/验证，TTL/schedules等其它update限制仍待审计。

- **STREAM.UPDATE retention不可变为/来自WorkQueue（S190）**：上游stream.go configUpdateCheckLocked在storage检查后、sealed检查前检查retention变化；若old或new为WorkQueue且不同，返回NewJSStreamInvalidConfigError("stream configuration update can not change retention policy to/from workqueue")（code500/err_code10052）。Limits↔Interest允许；不可入/出WorkQueue。候选只合并update未校验，错误接受memory limits stream的retention变成WorkQueue，且实现仍走limits路径。修复：STREAM.UPDATE合并前保存旧config.retention（缺省limits），合并后在storage检查后、sealed检查前比较有效retention；不同且任一侧为workqueue返回js_error("stream_update_response",500,10052,上述description)，不修改stream。S190 official async-nats创建memory ORDERS retention Limits，typed update_stream retention WorkQueue：参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10052),description:"stream configuration update can not change retention policy to/from workqueue"})，typed get_stream info的config.retention仍Limits。候选修复前返回Ok并显示WorkQueue；修复后typed错误及最终Limits与参考一致。Limits↔Interest允许转换路径、WorkQueue作为初始retention的其它操作及TTL/schedules等update限制仍待审计。

- **STREAM.UPDATE不可改storage类型（S189）**：上游stream.go configUpdateCheckLocked检查cfg.Storage != old.Storage，返回NewJSStreamInvalidConfigError("stream configuration update can not change storage type")（code500/err_code10052），在修改stream前return。候选只合并update，未校验storage不变，甚至把纯内存候选的typed config改为file。修复：STREAM.UPDATE合并前保存旧config.storage（缺省file），合并后、解封检查前比较有效storage；不同则返回js_error("stream_update_response",500,10052,"stream configuration update can not change storage type")，不修改stream。S189 official async-nats创建memory ORDERS，typed update_stream把storage改为File：参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10052),description:"stream configuration update can not change storage type"})，随后typed get_stream info的config.storage仍为Memory。候选修复前返回Ok且typed info变成File；修复后typed错误code/err_code/description及最终Memory类型与参考一致。retention策略变更限制、TTL/schedules等其它update限制仍待审计。0.200.0是Rust产品版本，不是1.0。

- **STREAM.UPDATE不可取消deny_delete/deny_purge（S188）**：上游stream.go configUpdateCheckLocked在解封检查后依次拒绝`!cfg.DenyDelete && old.DenyDelete`→"stream configuration update can not cancel deny message deletes"与`!cfg.DenyPurge && old.DenyPurge`→"stream configuration update can not cancel deny purge"（均code500/err_code10052）。typed update携带false时客户端按默认省略，上游解码的新配置为false而拒绝；候选按旧config合并导致省略字段保持true，错误返回Ok。修复：STREAM.UPDATE合并前记录旧deny_delete/deny_purge以及请求中显式的update_deny_delete/update_deny_purge；旧true而请求未明确true（false或省略默认）分别返回js_error("stream_update_response",500,10052,上述description），检查顺序为解封→deny_delete→deny_purge，不修改stream。S188 official async-nats memory ORDERS deny_delete=true/deny_purge=true：cancel_delete请求(deny_delete=false/deny_purge=true)参考typed错误code500/ErrorCode(10052)/description stream configuration update can not cancel deny message deletes；cancel_purge请求(deny_delete=true/deny_purge=false)参考typed错误code500/ErrorCode(10052)/description stream configuration update can not cancel deny purge。最终typed info两项均true。候选修复前两次都返回Ok（flags因省略字段而表面保持true），typed成功/失败不一致；修复后两次typed错误码/描述和最终flags与参考一致。TTL/schedules等其它update限制仍待审计。

- **STREAM.UPDATE不可解封sealed流与sealed配置规范化（S187）**：上游stream.go configUpdateCheckLocked发现!cfg.Sealed && old.Sealed返回NewJSStreamInvalidConfigError("stream configuration update can not unseal a sealed stream")（code500/err_code10052）；对于有效cfg.Sealed，上游强制max_age=0、discard=new、deny_delete=true、deny_purge=true、allow_rollup_hdrs=false。候选只合并update并返回Ok，既未拒绝解封也未规范化封存配置。修复：STREAM.UPDATE在合并前记录旧sealed与请求update_sealed；旧sealed=true且更新未明确sealed=true时返回js_error("stream_update_response",500,10052,"stream configuration update can not unseal a sealed stream")，不修改stream。合并后若有效sealed=true则写入上述五项规范化（max_age=0、discard=new、deny_delete/deny_purge=true、allow_rollup_hdrs=false）再生成typed响应。S187 official async-nats memory ORDERS初始非sealed，update_stream sealed=true成功；typed info显示sealed=true/deny_delete=true/deny_purge=true/allow_rollup=false/discard=New/max_age=0ns；随后update_stream sealed=false参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10052),description:"stream configuration update can not unseal a sealed stream"})，typed info保持全部不变式。候选修复前返回Ok且未规范化配置；修复后拒绝错误及六项typed配置与参考一致。deny_delete/deny_purge不可取消、TTL/schedules等其它update限制仍待审计。

- **sealed stream的STREAM.MSG.DELETE优先级修复（S186）**：上游jetstream_api.go STREAM.MSG.DELETE先检查sealed再检查denyDelete；sealed=true返回NewJSStreamSealedError()（code400/err_code10109 `invalid operation on sealed stream`），不删除。候选已加deny_delete检查但缺少sealed检查。修复：STREAM.MSG.DELETE获取stream后、deny_delete检查前增加sealed==true检查，返回js_error("stream_msg_delete_response",400,10109,"invalid operation on sealed stream")，不修改stream。S186 official async-nats创建memory ORDERS非sealed，发orders.a a1(seq1)成功，update_stream sealed=true成功；stream.delete_message(1)参考typed错误JetStream(Error{code:400,err_code:ErrorCode(10109),description:"invalid operation on sealed stream"})，a1保持messages1/bytes26/first_seq1/last_seq1/num_subjects1，API total3/errors1。候选修复前Ok(true)并删除，messages0/first_seq2/memory0/errors0；修复后typed错误、total/errors、stream状态与参考一致。其它sealed操作（更新/消费者创建/发布等）仍待审计。

- **sealed stream创建拒绝与STREAM.PURGE sealed拒绝修复（S185）**：上游不能直接create sealed stream；参考typed错误code500/err_code10052 `stream configuration for create can not be sealed`。创建非sealed stream后update_stream sealed=true成功；STREAM.PURGE处理器先检查sealed再检查denyPurge，sealed=true返回code400/err_code10109 `invalid operation on sealed stream`，不purge。候选js_parse_create与STREAM.PURGE均缺少对应检查（代码审阅）。修复：js_parse_create补齐默认值后若sealed==true返回js_error code500/10052上述description；STREAM.PURGE获取stream后先于deny_purge检查config sealed==true，返回js_error("stream_purge_response",400,10109,"invalid operation on sealed stream")。S185 official async-nats直接create sealed=true记录typed错误；再create非sealed ORDERS、update sealed=true成功；stream.purge()参考/候选typed错误均code400/ErrorCode(10109)/description invalid operation on sealed stream；stream保持messages0/bytes0/first_seq0/last_seq0，顶层streams1/memory0/bytes0；API total4/errors2（invalid create、create、update、sealed purge拒绝）。STREAM.MSG.DELETE的sealed优先级随后由v0.197.0 S186验证；其它sealed操作限制仍未验证。

- **STREAM.MSG.DELETE的deny_delete执行修复（S184）**：上游jetstream_api.go STREAM.MSG.DELETE在sealed检查后检查mset.cfg.DenyDelete，true则返回NewJSStreamMsgDeleteFailedError(errors.New("message delete not permitted"))，API code500/err_code10057，在removeMsg/eraseMsg前return。候选handler未检查stream.config deny_delete，错误删除消息。修复：STREAM.MSG.DELETE找到stream后立即读取config deny_delete，为true返回js_error("stream_msg_delete_response",500,10057,"message delete not permitted")，不修改stream；统一API wrapper递增total/errors。S184 memory ORDERS deny_delete=true发orders.a a1(seq1)成功；stream.delete_message(1)参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10057),description:"message delete not permitted"})，消息保持messages1、bytes26、first_seq1、last_seq1、num_subjects1，API total2/errors1。候选修复前Ok(true)并删除，messages0/first_seq2/memory0/errors0；修复后typed错误、total/errors及stream状态与参考一致。sealed创建与sealed purge拒绝随后由v0.196.0 S185实现并验证；sealed STREAM.MSG.DELETE仍待验证。

- **STREAM.PURGE的deny_purge执行修复（S183）**：上游jetstream_api.go STREAM.PURGE在sealed检查后检查mset.cfg.DenyPurge，true则返回NewJSStreamPurgeFailedError(errors.New("stream purge not permitted"))，API code500/err_code10110，并在解析或执行purge前return。候选handler未检查stream.config deny_purge，错误清空消息。修复：STREAM.PURGE找到stream后立即读取config deny_purge，为true返回js_error("stream_purge_response",500,10110,"stream purge not permitted")，不修改stream；统一API wrapper递增total/errors。S183 memory ORDERS deny_purge=true发orders.a a1(seq1)成功；stream.purge()参考typed错误JetStream(Error{code:500,err_code:ErrorCode(10110),description:"stream purge not permitted"})，消息保持messages1、bytes26、first_seq1、last_seq1、num_subjects1，API total2/errors1。候选修复前返回PurgeResponse{purged1}，messages0/first_seq2/memory0/errors0；修复后typed错误、total/errors及stream状态与参考一致。deny_delete=true的STREAM.MSG.DELETE随后由v0.195.0 S184实现并验证；sealed错误仍未实现/验证；rollup内部清理不走该API deny检查（allow_rollup与deny_purge本身配置互斥）。

- **discard=new全局max满同subject替换终结旧pending的独立证据（S182，无代码变更）**：上游store在asl=true时允许同subject替换并由per-subject/global enforcement移除旧消息；移除回调使consumer pending终结，幸存新消息可再次投递。候选js_store_message在max_msgs_per_subject驱逐循环对每个remove调用js_terminate_pending_for_removed_message，后续delivery/ACK走既有floor。S182 memory ORDERS max_msgs=1、max_msgs_per_subject=1、discard=New（无rollup header）；push R40 filter orders.>收到orders.a a1(seq1)且不ACK；publish orders.a a2被接受(seq2)并替换a1，R40收到a2 consumer2/stream2并ACK。参考/候选一致：R40 delivered consumer2/stream2、ack_floor2/2带last_active、num_ack_pending0、redelivered0、pending0；stream messages1、bytes26、first_seq2、last_seq2、num_subjects1；顶层memory26/bytes26。无服务端改动。

- **discard=new全局max_msgs满时同subject asl替换/他subject拒绝的独立证据（S181，无代码变更）**：上游memStore.storeRawMsg对Discard=New：全局MaxMsgs满时仅!asl返回ErrMaxMsgs；若exact subject已有条数>=maxp（asl=true），允许继续存储并随后由per-subject max驱逐旧同subject消息，全局仍保持一个。v0.182.0已使候选全局max_msgs拒绝增加`!subject_at_limit`条件，max_msgs_per_subject的旧驱逐循环保留。S181 memory ORDERS max_msgs=1、max_msgs_per_subject=1、discard=New（discard_new_per_subject=false，无rollup header）：发orders.a a1(seq1)成功；publish orders.a a2被接受为PublishAck seq2并替换a1；publish orders.b b1被拒为typed code503/ErrorCode(10077)/description `maximum messages exceeded`（b的asl=false不能借本subject替换绕过全局max）。参考/候选一致：最终messages1、bytes26、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory26/bytes26。无服务端改动。

- **多filter_subjects部分重叠触发wider purge的独立证据（S180，无代码变更）**：上游any consumer filter是purge subject子集→doPurge；all是子集才non-wider，任意不是子集则isWider=true并以store state.FirstSeq为start。候选对于filter_covers(purge_subject, filter) any=true/all=false选择(doPurge=true,isWider=true,start=stream.first_seq)。S180 memory ORDERS subjects [`orders.*`,`events.*`]发orders.a a1(seq1)、orders.b b1(2)、orders.c c1(3)、events.x x1(4)、events.y y1(5)；push R39 filter_subjects[orders.a,events.*]收到a1/x1/y1三条且不ACK；官方async-nats `stream.purge().filter("orders.*")`响应purged3，删除seq1–3 orders消息、保留seq4/5 events。orders.a是orders.*子集所以doPurge；events.*不是orders.*子集所以wider，start=state.FirstSeq4，asflr=3；seq1<=3 pending终结adflr=consumer1，seq4/5仍存在保留pending。参考/候选一致：R39 delivered consumer3/stream5、ack_floor consumer1/stream3带last_active、num_ack_pending2、redelivered0、pending0；stream messages2、bytes52、first_seq4、last_seq5、num_subjects2、无num_deleted；顶层memory52/bytes52。无服务端改动。

- **多filter_subjects消费者+wildcard purge的独立证据（S179，无代码变更）**：上游purgeLocked对filter数组：isEqualOrSubsetMatch任一个消费者filter为purge subject子集→doPurge；isFilterSubsetOf要求全部消费者filter为purge subject子集，否则isWider。候选any（filter_covers(purge_subject, filter)）/all对应。S179 memory ORDERS subjects [`orders.*`,`events.*`]发orders.a a1(seq1)、orders.b b1(seq2)、orders.c c1(seq3)、events.x x1(seq4)；push R38 `filter_subjects=["orders.a","orders.b"]`收到a1/b1两条且不ACK；官方async-nats `stream.purge().filter("orders.*")`响应purged3，删除seq1–3的orders消息、保留seq4 events.x。两filter均subset of orders.*，all_subset true→isWider false；remaining matching purge subject none→consumer.purge nonwider用lseq+1=5作为start，asflr推到start-1=4，两pending清除，pending空则adflr=delivered consumer2。参考/候选一致：R38 delivered consumer2/stream4、ack_floor consumer2/stream4带last_active、num_ack_pending0、redelivered0、pending0；stream messages1、bytes26、first_seq4、last_seq4、num_subjects1、无num_deleted；顶层memory26/bytes26。无服务端改动。

- **wildcard purge subject跨subject删除pending的独立证据（S178，无代码变更）**：上游PurgeEx对通配subject orders.*仅删除匹配消息、保留events.*；随后consumer.purge对wider consumer按剩余store消息保留pending。候选STREAM.PURGE eligible用subject_matches_filter匹配通配pattern，filtered_first为剩余匹配min（none→0），wider consumer分支仅移除store中已不存在的pending并在first_consumer_seq==adflr+1时推进floor。S178 memory ORDERS subjects [`orders.*`,`events.*`]发布orders.a a1(seq1)、events.x x1(seq2)、orders.b b1(seq3)；push R37 filter `>`收到三条且不ACK；官方async-nats `stream.purge().filter("orders.*")`响应purged2，删除seq1和内部seq3，仅保留seq2。参考/候选一致：R37 delivered3/3、ack_floor1/1带last_active（删除seq1推进floor；删除seq3时first_consumer_seq3!=adflr1+1不推进）、num_ack_pending1、redelivered0、pending0；stream messages1、bytes26（events.x8+payload x1两字节+16）、first_seq2、last_seq3、num_subjects1、num_deleted1；顶层memory26/bytes26。无服务端改动；多filter组合随后由v0.190.0 S179独立验证。

- **filtered `sequence` purge部分删除与pending保留的独立证据（S177，无代码变更）**：上游`PurgeEx(subject,sequence,keep)`在subject非空时走过滤路径，只移除匹配subject且seq<sequence的消息（sequence为不包含上界）；`purgeLocked`随后以FilteredState(fseq,purgeSubject)的剩余首个匹配seq作为consumer.purge start；wider consumer保留仍存在的未删pending。候选STREAM.PURGE的eligible同时filter与`message.seq < limit`，filtered_first取剩余匹配min或0，非全量consumer分支按wider和store存在性保留pending。S177 memory ORDERS subjects orders.*发布orders.a a1(seq1)、orders.b b1(2)、orders.a a2(3)、orders.b b2(4)；push R36 filter orders.*收到4条且不ACK；官方async-nats `stream.purge().filter("orders.a").sequence(3)`响应purged1，只删seq1 a1，seq2 b1/seq3 a2/seq4 b2保留。参考/候选一致：R36 delivered4/4、ack_floor1/1带last_active（仅a1 pending终结）、num_ack_pending3、redelivered0、pending0；stream messages3、bytes78、first_seq2、last_seq4、num_subjects2；顶层memory78/bytes78。无服务端改动；通配purge subject随后由v0.189.0 S178独立验证，多filter混合仍未验证。

- **max_bytes满+discard=new+更大rollup记录拒绝的独立证据（S176，无代码变更）**：v0.184.0 max_bytes替换条件为超限且`!subject_at_limit || oldest_size < new_size`；合法rollup header只豁免per-subject错误、不豁免bytes拒绝。S175旧plain记录60B、新rollup记录60B等大允许替换；S176旧plain记录28B、新rollup记录含header60B，old<new且总量88>max_bytes40，所以拒绝。场景配置：memory ORDERS allow_rollup=true、max_bytes=40、max_msgs_per_subject=1、discard=New；发orders.a old1(记录28B,seq1)成功；官方async-nats publish_with_headers发orders.a rolled+`Nats-Rollup: sub`。参考/候选typed错误均为code503/ErrorCode(10077)/description `maximum bytes exceeded`，rolled不存、old1保留；最终messages1、bytes28、first_seq1、last_seq1、num_subjects1；顶层memory28/bytes28/reserved_memory40。无服务端代码改动。

- **max_bytes满+discard=new+合法rollup同subject替换的独立证据（S175，无代码变更）**：v0.184.0的max_bytes替换判定读取old/new完整记录大小（含headers），v0.182.0的rollup校验不再短路全局bytes检查，per-subject拒绝条件对合法rollup header豁免。S175 memory ORDERS allow_rollup=true、max_bytes=80、max_msgs_per_subject=1、discard=New：发orders.a 36字节plain旧消息(记录60B,seq1)成功；官方async-nats publish_with_headers发`Nats-Rollup: sub` rolled（含header记录60B），加入后总量120>80，但subject_at_limit=true且old_size60>=new_size60，所以预校验通过并在store前由rollup sub清理旧消息，随后存新消息seq2。参考/候选一致：PublishAck seq2、最终messages1、bytes60、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory60/bytes60/reserved_memory80。无服务端代码修改；rollup记录更大时old<new的拒绝分支随后由v0.187.0 S176独立验证。

- **max_bytes满且asl=true替换终结旧pending的独立证据（S174，无代码变更）**：v0.184.0实现discard=new+max_bytes满+subject_at_limit时按old_size>=new_size允许同subject替换，随后既有max_msgs_per_subject驱逐循环移除旧消息并调用js_terminate_pending_for_removed_message清理consumer pending/floor。S174 memory ORDERS allow_rollup=false、discard=new、max_bytes=40、max_msgs_per_subject=1；push R35 filter orders.>收到orders.a aaaa(seq1)且不ACK；publish orders.a bbbb(seq2,等记录28B)成功替换旧消息，R35再次收到bbbb并ACK。参考/候选一致：R35 delivered consumer2/stream2、ack_floor2/2带last_active（旧pending aaaa终结、ACK bbbb推进floor）、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes28、first_seq2、last_seq2、num_subjects1；顶层memory28/bytes28/reserved_memory40。无服务端代码修改；max_bytes替换与rollup成功组合随后由v0.186.0 S175独立验证，rollup记录更大的拒绝组合随后由v0.187.0 S176独立验证。

- **discard=new且max_bytes满的同subject替换判定（S173）**：上游`memStore.storeRawMsg`在Discard=New、MaxBytes>0且新消息会超限时：!asl→ErrMaxBytes；asl=true→取exact subject最旧消息（ss.First）记录大小，若old<new则ErrMaxBytes，否则允许存储并随subject/bytes enforcement移除旧消息。候选原max_bytes分支恒拒绝。修复：发布配置快照增加该exact subject最旧消息的js_record_size；计算subject_at_limit=max_msgs_per_subject>0 && subject_message_count>=max_msgs_per_subject。max_bytes的discard=new拒绝条件增加`!subject_at_limit || oldest_subject_record_size.is_none_or(|old| old < new_record_size)`，即asl且old>=new时放行，随后既有max_msgs_per_subject驱逐循环移除旧同subject消息。S173 memory ORDERS max_bytes=40、max_msgs_per_subject=1、discard=New：发orders.a aaaa(记录28B,seq1)成功；再发bbbb（等大小28B，总56>40），修复前候选拒绝code503/10077 maximum bytes exceeded且first/last_seq1，参考接受为seq2；修复后候选ack seq2、仅保留新消息messages1/bytes28/first_seq2/last_seq2/num_subjects1、顶层memory28/bytes28/reserved_memory40。随后发orders.a 20字节payload（记录44B，old28<new44）参考/候选均拒绝code503/10077 maximum bytes exceeded、保留seq2。max_bytes替换时pending终结随后由v0.185.0 S174独立验证；rollup+替换成功组合随后由v0.186.0 S175独立验证。

- **discard=new满per-subject时合法rollup成功替换的独立证据（S172，无代码变更）**：上游memStore.storeRawMsg对asl&&DiscardNewPer&&无header才返回ErrMaxMsgsPerSubject；携带Nats-Rollup header放行，随后rollup purge保留最新并恢复限制。v0.182.0已保留有效header的per-subject豁免（rollup_rejection合法时仍继续后续检查，per-subject拒绝条件要求无header，全局max_msgs在asl=true时允许替换）。S172 memory ORDERS allow_rollup=true、max_msgs_per_subject=1、discard=New、discard_new_per_subject=true：publish orders.a old1(seq1)成功；官方async-nats publish_with_headers发orders.a rolled+`Nats-Rollup: sub`得到PublishAck seq2。参考/候选一致：最终messages1、bytes60（含rollup header）、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory60/bytes60。本轮无服务端代码修改；max_bytes满且asl=true的替换判定随后由v0.184.0 S173实现并验证。

- **rollup header不短路discard=new全局限制（S171）**：v0.181.0拒绝链把合法rollup header落入None分支，提前跳过后续max_msgs/max_bytes检查。上游`memStore.storeRawMsg`对Nats-Rollup header只豁免DiscardNewPer满subject的ErrMaxMsgsPerSubject；全局MaxMsgs满且exact subject未满（!asl）仍返回ErrMaxMsgs。修复将rollup header错误单独计算为rollup_rejection，随后依次检查max_msg_size、rollup_rejection、discard=new+discard_new_per_subject满subject且无header、全局max_msgs、max_bytes；全局max_msgs满但该subject已达per-subject上限（asl=true，候选将其视作可替换旧同subject消息）时不再全局拒绝。S171 memory ORDERS max_msgs=1/discard=New/allow_rollup=true，无per-subject替换，发old1(seq1)成功；带`Nats-Rollup: sub`的rolled被拒为typed code503/ErrorCode(10077)/description `maximum messages exceeded`，rolled不存、old1保留messages1/bytes28/first_seq1/last_seq1/num_subjects1。候选修复后typed错误与状态和参考一致。discard=new+asl满的rollup成功替换路径随后由v0.183.0 S172独立验证；max_bytes满且asl=true的旧subject大小替换判定随后由v0.184.0 S173实现并验证。

- **`discard_new_per_subject`按subject拒绝新消息（S170）**：上游`memStore.storeRawMsg`（memstore.go约249–286行）在Discard=New、DiscardNewPer=true、该exact subject已有条数>=MaxMsgsPer且无Nats-Rollup header时返回ErrMaxMsgsPerSubject；stream映射为publish ack error code503/err_code10077/description `maximum messages per subject exceeded`，不存储、不驱逐。候选未识别该配置。修复：发布配置快照增加stream max_msgs_per_subject、discard_new_per_subject、当前exact subject消息数；在max_msg_size与rollup header校验之后、全局max_msgs/max_bytes之前增加上述拒绝条件，复用错误ack JSON并return；有效rollup header此前已由rollup校验分支接受，随后在store中先清理旧消息，符合上游豁免满per-subject时rollup存储的意图。S170 official async-nats memory ORDERS(max_msgs_per_subject=1,discard=New,discard_new_per_subject=true)：发a1(seq1)成功，再发a2被拒绝，随后发orders.b b1成功。参考/候选typed错误一致，最终a1(seq1)/b1(seq2)、messages2/bytes52/first_seq1/last_seq2/num_subjects2；修复前候选接受a2并驱逐a1、b1成seq3。rollup header+满per-subject的豁免组合未单独官方验证。

- **全流seq purge越过末尾的序列推进修复（S169）**：上游`memStore.PurgeEx("",sequence,0)`对sequence>1委托`compact(sequence)`；若sequence>LastSeq，移除全部消息并令FirstSeq=sequence、LastSeq=sequence-1，下一次存储正好使用sequence。候选STREAM.PURGE只按seq<limit删除并推导first_seq，未推进next_seq/last_seq，seq10 purge后下一publish错误得到旧next4。修复：无filter且seq_limit>1且seq_limit>last_seq时，设置stream.next_seq=limit、stream.last_seq=limit-1；后续空stream分支计算first_seq=last_seq+1并运行非全量consumer purge。S169 memory ORDERS发a1(1)/b1(2)/c1(3)，push R34收到且不ACK，`stream.purge().sequence(10)`后publish d1：参考/候选均ack seq10、R34重投stream_seq10；ACK后delivered consumer4/stream10、ack_floor4/10带last_active、ackpending0/redelivered0/pending0；stream messages1/bytes26/first_seq10/last_seq10/num_subjects1；顶层memory26/bytes26。仅memory全流越界seq已验证；filtered seq purge等仍待验证。

- **keep=1全流purge保留最新pending的扩展验证（S168，无代码变更）**：v0.166非全量purge路径处理`Keep`时先由store保留最新消息，stream.first_seq推进到保留消息seq3，再令consumer purge从该first_seq收束：asflr推进到newFirst-1=2并移除<=2的旧pending a1/b1，保留seq3 pending。S168 memory ORDERS发布a1(1)/b1(2)/c1(3)，push R33收到三条且不ACK；官方async-nats `stream.purge().keep(1)`删除seq1/2。参考/候选一致：R33 delivered3/3、ack_floor2/2带last_active、num_ack_pending1、redelivered0、pending0；stream messages1、bytes26、first_seq3、last_seq3、num_subjects1、无num_deleted；顶层memory26/bytes26。无服务端代码修改；seq purge、通配purge subject、多filter仍待验证。

- **STREAM.UPDATE的deny_purge/allow_rollup互斥校验（S167）**：上游`checkStreamCfg`同时用于create/update，冲突配置拒绝并保留旧stream配置。Rust STREAM.UPDATE在合并update字段后、修改stream.subjects/config之前执行与CREATE相同的校验，返回js_error code500/err_code10052 `roll-ups require the purge permission`。S167创建ORDERS(allow_rollup=true,deny_purge=false)后用官方async-nats update_stream传allow_rollup=true,deny_purge=true：修复前候选返回Ok并将deny_purge改成true，参考返回typed JetStream错误且随后typed info仍为allow_rollup=true/deny_purge=false。修复后typed错误与旧配置状态均和参考一致。

- **stream配置deny_purge与allow_rollup互斥校验（S166）**：上游`checkStreamCfg`（stream.go约2076–2078行）在`cfg.DenyPurge && cfg.AllowRollup`时返回`NewJSStreamInvalidConfigError("roll-ups require the purge permission")`，API code500/err_code10052，不创建stream。Rust `js_parse_create`补齐字段默认值后新增同条件校验，以`js_error(kind,500,10052,"roll-ups require the purge permission")`拒绝。S166官方async-nats create_stream配置ORDERS allow_rollup=true deny_purge=true：参考返回typed JetStream error code500/ErrorCode(10052)，候选此前返回Ok并创建；修复后typed错误完全一致，随后合法创建VALID(allow_rollup=true/deny_purge=false, storage Memory)成功。stream UPDATE启用冲突字段的校验随后由v0.178.0 S167实现并验证。

- **rollup not permitted独立验证（S165，无代码变更）**：`publish_client_message`预校验在`!allow_rollup || deny_purge`时拒绝非空Nats-Rollup为code500/10111 `rollup not permitted`（v0.175.0实现）。S165默认allow_rollup=false stream，用官方async-nats publish_with_headers发送Nats-Rollup sub与payload bad：参考/候选typed publish ack error完全相同，bad未存；随后合法ok是唯一消息messages1/bytes26/first_seq1/last_seq1/num_subjects1。无服务端代码变更；deny_purge=true分支未单独验证，rollup keep仍未实现。

- **非法Nats-Rollup发布预校验（S164）**：上游`processJetStreamMsg`在允许rollup且未deny_purge时，只接受header值`sub`/`all`，否则publish ack error code500/err_code10111/description `rollup value invalid: "<value>"`；不允许rollup或deny_purge时同类错误`rollup not permitted`；验证失败不存储。Rust `publish_client_message`把stream的`allow_rollup_hdrs`/`deny_purge`加入发布配置快照，在max_msg_size检查后读取Nats-Rollup：不允许→500/10111 `rollup not permitted`；允许但值非精确sub/all→500/10111 `format!("rollup value invalid: {rollup_value:?}")`；沿用error ack JSON回复并return，不进入js_store_message。js_store_message的rollup比较改为大小写敏感精确值。S164官方async-nats publish_with_headers发送bogus：参考/候选typed错误完全一致、stream只存后续合法ok(messages1/bytes26/first_seq1/last_seq1)。rollup not permitted分支随后由v0.176.0 S165独立验证；deny_purge=true分支未单独验证，rollup keep仍未实现。

- **`Nats-Rollup: all`全流rollup实现（S163）**：上游`processJetStreamMsgWithRollup`对rollupAll调用`purgeLocked(Keep:0)`，清除全部消息、收束所有consumer pending/floor，再存储新消息。Rust抽出`js_purge_all_consumers(stream,new_first_seq)`（v0.165全量purge API分支复用同一函数）：对每个consumer `next_seq=max`、`delivered_stream_seq=max(next_seq-1)`、retain仅`stream_seq>new_first_seq-1`的pending、pending空时`ack_floor_consumer_seq=delivered_consumer_seq`且`ack_floor_stream_seq=new_first_seq-1`、原pending非空则写ack_last_active。`js_store_message`检测到allow_rollup且Nats-Rollup为all时先`messages.clear`、`first_seq=last_seq+1`、`first_ts=None`、调用helper，随后按正常next_seq存新消息；`sub`路径保持逐subject scoped pending终结。S163修复前候选留下3条消息/3 subjects/2 pending/floor0，修复后R32 delivered3/3、floor3/3带last_active、pending0；stream messages1/bytes60/first_seq3/last_seq3/num_subjects1。非法header值随后由v0.175.0 S164实现并验证；rollup keep仍未实现。

- **filtered purge的多pending/中间删除扩展验证（S162，无代码变更）**：v0.166.0实现的非全量purge路径在wider消费者场景按is_wider运行。S162 memory stream ORDERS发布orders.a a1(1)、orders.b b1(2)、orders.a a2(3)、orders.b b2(4)，push R31 filter orders.*收到全部且不ACK；`stream.purge().filter("orders.a")`删除seq1、3（中间pending a2），保留seq2、4 pending。参考/候选一致：R31 delivered4/4、ack_floor1/1带last_active（删除seq3时first_consumer_seq3不等于adflr+1故不推进floor）、num_ack_pending2、redelivered0、pending0；stream messages2、bytes52、first_seq2、last_seq4、num_deleted1、num_subjects1；顶层memory52/bytes52。本轮只增加测试/文档；通配purge subject、多filter混合、seq/keep purge仍未验证。

- **rollup删除路径的独立验证（S161，无代码变更）**：`allow_rollup_hdrs=true`时`Nats-Rollup: sub`由`js_store_message`收集同subject `(seq,subject)`逐个remove并调用`js_terminate_pending_for_removed_message`（v0.171.0已实现）。S161发`orders.a old1`后push R30收到old1不ACK；通过官方async-nats publish_with_headers发送`Nats-Rollup:sub`的新`orders.a rolled`。参考/候选均终结old1 pending、存储并交付rolled，ACK rolled后R30 delivered2/2、ack_floor2/2带last_active、ackpending0、redelivered0、pending0；stream messages1/bytes60（保存的rollup header计入记录大小）/first_seq2/last_seq2/num_subjects1/无num_deleted；顶层memory60/bytes60。该轮无服务端代码变更；rollup `all`随后由v0.174.0 S163实现并验证，keep与非法header值仍未验证。

- **per-subject限量与rollup删除的pending通知（S160）**：上游memory store删除消息（max_msgs_per_subject或rollup）同样触发storage remove callback→`decStreamPending`→scoped processTerm。Rust `js_store_message`此前`allow_rollup_hdrs`+`Nats-Rollup: sub`用`retain`直接丢弃匹配subject消息、`max_msgs_per_subject`循环只`stream.messages.remove`，均未调用helper。现在rollup先收集匹配的`(seq,subject)`再逐个remove并调用`js_terminate_pending_for_removed_message`；max_msgs_per_subject淘汰oldest后同样调用helper。S160验证max_msgs_per_subject=1：a1 pending未ACK时发a2驱逐a1，ACK a2后R29 delivered2/2、ack_floor2/2带last_active、ackpending0、redelivered0、pending0；stream messages1/bytes26/first_seq2/last_seq2/num_subjects1。rollup路径随后由v0.172.0 S161独立验证。

- **ACCOUNT.INFO 的 API 请求统计与typed客户端契约（S159）**：上游`jetstream_api.go JSApiAccountInfoResponse`嵌入`JetStreamAccountStats`（含`JetStreamTier`、`API JetStreamAPIStats`），返回memory/storage/reserved_memory/reserved_storage/streams/consumers/limits/api等字段。Rust `handle_js_api`的`INFO`响应此前把`api.total/errors`硬编码0；现在改为读取`state.js_api_total/js_api_errors`（当前处理中的INFO尚未计入，随后`publish_client_message`仍统一递增total）。S159使用官方`async-nats 0.53.0` typed `jetstream.query_account().await`成功反序列化候选/参考响应：创建max_bytes25 memory stream后两者均memory0、storage0、reserved_memory25、reserved_storage0、streams1、consumers0、requests total1/errors0，limits字段一致。该测试也为reserved_memory提供typed官方客户端证据。file storage reserved_storage、account info错误路径、tiers等仍未单独验证。

- **TTL过期驱逐pending的独立验证（S158，无代码变更）**：`js_expire_stream`对`max_age`过期消息调用`js_terminate_pending_for_removed_message`（v0.167.0已实现）。S158在max_age=500ms、push R28收到a后pending未ACK的条件下等待850ms并调用`get_stream`刷新（会触发候选`handle_js_api`开头的`js_expire_stream`），随后观察：R28 delivered1/1、ack_floor1/1带last_active、ackpending0、redelivered0、pending0；stream messages0/bytes0/first_seq2/last_seq1、无num_subjects/num_deleted；顶层reserved_memory/storage0。参考与候选完全一致，因此本版只增加测试与文档，没有新增服务端逻辑。该验证仅覆盖单条消息TTL到期后通过API刷新触发；不声明后台精确实时清理、续TTL、流update max_age、其它消费者状态等完整TTL语义。

- **stream max_bytes资源预留的监控汇总（S157）**：上游`jetstream.go reserveStreamResources`对`cfg.MaxBytes>0`的stream按storage累加`js.memReserved`（memory）或`storeReserved`（file）；`JetStreamStats.ReservedMemory/ReservedStorage`报告这些reservation，账户Info/jsz读取该值。Rust新增`js_reserved_bytes(streams)`遍历所有stream，取`config.max_bytes>0`：storage memory计入reserved_memory，file计入reserved_storage（默认memory），饱和求和；`/jsz`顶层和JetStream API `ACCOUNT.INFO`响应的`reserved_memory`/`reserved_storage`使用该汇总（此前硬编码0）。S157中max_bytes=25 memory stream使`/jsz reserved_memory`从候选0修正为参考25；ACCOUNT.INFO与file reserved_storage未单独官方验证。不要将`account_details`中`u64::MAX`的unlimited sentinel与reservation数值混为一谈。

- **存储删除通知consumer pending终结（S156）**：上游memstore删除消息触发storage remove callback，stream的`removeMsg/storeUpdates`按subject匹配consumer调用`decStreamPending(seq,subj)`；pending命中时异步`processTerm`按scoped explicit ACK清除pending并更新floor/ack活动时间。Rust新增`js_terminate_pending_for_removed_message(stream,seq,subject)`：遍历`stream.consumers`，只在`js_subject_matches_filters(subject,consumer.filter_subjects)`时移除`consumer.pending[seq]`；`store_pending==true`时`js_recompute_ack_floor`，写`ack_last_active=js_now()`；不触碰`rate_reserved_message`快照/debt（已选reservation仍按原timer交付）。helper接入TTL `js_expire_stream`的每条过期消息、`js_store_message`的max_msgs淘汰最旧循环、max_bytes淘汰最旧循环。S156只官方验证max_msgs旧驱逐：max_msgs=1，a已pending未ACK，发b驱逐a并交付b，ACK b后R26 delivered2/2、ack_floor2/2带last_active、ackpending0、redelivered0、pending0，stream messages1/bytes25/first_seq2/last_seq2。v0.168.0的S157独立验证max_bytes旧驱逐consumer终结路径；v0.169.0的S158独立验证max_age=500ms TTL过期后API刷新触发路径；其它驱逐（如max_msgs_per_subject）与实时timer细节仍未验证，不能外推为完整存储删除通知范围。

- **filtered STREAM.PURGE 的 consumer.purge 实现（S154/S155）**：`STREAM.PURGE` handler非全量分支计算purge后剩余匹配subject的最小seq（`filtered_first`，无则为0）；逐consumer按上游规则判定：`purge_subject`为空(仅seq/keep)→do=true,is_wider=false,start=stream.first_seq；consumer无filter→do=true,is_wider=true,start=stream.first_seq；consumer有filters且任一`filter_covers(purge_subject,f)`→do=true，全部覆盖时start=filtered_first，否则is_wider=true start=stream.first_seq；否则若purge_subject匹配任一consumer filter→do=true,is_wider=true,start=stream.first_seq；其余skip。若start=0且!is_wider则start=lseq+1。随后`next_seq=max(next_seq,start)`、`delivered_stream_seq=max(delivered_stream_seq,next_seq-1)`（对应上游writeStoreState把Delivered.Stream写为o.sseq-1）、asflr=max(old,start-1)；删除pending中seq<=asflr的项并推进adflr；is_wider且store已无该seq的pending也删除并更新floor；pending清空则adflr=delivered_consumer_seq、asflr=start-1；有删除则写ack_last_active。Rust两处官方差分：S154 wider filter保留未删pending；S155 exact filter无剩余匹配时delivered.stream_seq写回为2（候选第一版仍为1，补齐max(next_seq-1)后通过）。未独立验证通配filter、多filter混合、seq/keep与isWider缺失pending路径。

- **全量 STREAM.PURGE 的 consumer 状态收束（S153）**：上游`stream.purgeLocked`先`store.Purge`，随后对每个consumer调用`consumer.purge(start,lseq,isWider)`：全量场景`o.sseq=max(o.sseq,newFirstSeq)`、`o.asflr=max(asflr,newFirstSeq-1)`；遍历pending删除`seq<=asflr`的项（同时删除rdc），pending空时`adflr=dseq-1`、`asflr=sseq-1`，并调用`updateAcks`写入ack活动时间。Rust全量purge分支（filter/seq/keep均缺省）在删除所有messages并更新first_seq/first_ts/last_ts后，对每个consumer执行`next_seq=max(next_seq,new_first_seq)`，retain仅保留`stream_seq>new_first_seq-1`的pending，pending空时设置`ack_floor_consumer_seq=delivered_consumer_seq`、`ack_floor_stream_seq=new_first_seq-1`，若有pending被清除则更新`ack_last_active`。S153验证push R23已交付未ACK、stream.purge后ack_floor1/1、ack_last_active存在、pending0、stream零消息first_seq2/last_seq1。S153时仅实现全量分支；v0.166.0起补齐部分filtered路径；通配/多filter/seq/keep及TTL/限制驱逐仍未完全验证，不能把S153外推为完整purge语义。

- **reservation 已选 pmsg 快照跨越 STREAM.MSG.DELETE（S151/S152）**：上游交付协程在 `ReserveN` 前已经选中 `pmsg`，流删除无法撤销这个本地持有；删除会调用 `decStreamPending`，对原 pending 走 scoped terminate，并由 memstore `removeMsg/updateFirstSeq` 更新消息计数与 first sequence/time。Rust 在 `JsConsumer` 增加 `rate_reserved_message: Option<JsMessage>`：创建kind=0/1 reservation时保存所选消息快照；到期时新交付从快照取回（并移除stream中同seq候选），重投在due列表定位或缺失时用快照补入；`has_reserved_selection` 防止messages/due为空时提前返回。`STREAM.MSG.DELETE` handler 删除首条时重算 `first_seq/first_ts`（空流 `last_seq+1`、first_ts置空），并从各consumer pending移除同seq（仅store_pending时重算floor，更新ack_last_active），不删除reservation快照。S151验证已选重投在删除后仍到期交付（consumer-only pending + floor保持1/1）；S152验证已选新消息删除后仍到期交付（正常pending，双ACK后floor2/2，stream state messages1/bytes25/first_seq1/last_seq2/num_deleted1）。

- **等待中的已选 redelivery 跨越原始交付 ACK（S150）**：上游 `getNextMsg` 在 `ReserveN` 前选中重投 `pmsg` 并计算 `ackReply`；等待期间 ACK 原 `dseq1` 会删 consumer pending 与 `rdc`，但本地 goroutine 仍持有 `pmsg`，到期后 `deliverMsg` 以 `dseq2` 投递并 `trackPending` 仅在 consumer pending map 重建记录。上游 memstore `UpdateDelivered` 因该 stream seq 已投递且 store pending 不存在而不重建 store pending，因此第二次 ACK 的 `UpdateAcks` 返回 not-found，可见 ack_floor 仍为 `1/1`，`rdc` 也为空。Rust `js_push_deliver` 在 reservation 活跃且 kind=0 但 due 列表无对应项时，从 stream 取回已预留 seq并把旧 `rate_reserved_deliveries` 带入实际投递；重建 `JsPending{store_pending:false}`，`js_ack_inner` 对该 pending 执行ACK时不重算ack_floor，`num_redelivered` 不计非store pending。正常投递的`store_pending=true`路径保持原语义。S150官方差分覆盖该完整序列，最终delivered2/1、floor1/1、ackpending0、redelivered0。

- **rate_limit reservation等待期间的ACK/NAK顺序（S147–S149）**：上游consumer交付循环在`ReserveN`选定消息后，在同一协程内等待reservation到期；期间ACK/NAK只改变pending/redelivery队列，不替换已选定消息。Rust保持单`State`锁与10ms maintenance ticker，但`JsConsumer`已有`rate_wait_until`、`rate_reserved_kind`(0=重投/1=新交付)、`rate_reserved_seq`和已扣减的负tokens debt。修复点位于`js_push_deliver`：ticker发现reservation到期后，先取出已预留的新消息并在due列表处理前交付；若预留的是重投，则把对应`(stream_seq,message)`轮转到due列表首位。随后才用同一bucket为下一条计算新reservation，已预留消息不重复扣费，也不因等待期间ACK/NAK而改变原计划或次序。S147/S148/S149分别验证等待中NAK、ACK及高序号预留重投对后到低序号NAK的优先级，最终监控与官方参考一致。边界仍是单节点内存、单consumer交付任务近似；不声明群集/持久化/全部Reserve边缘情况。

- **pull多filter数组更新（S125）**：沿用js_consumer_filter_subjects+js_apply比较覆盖，无服务端改动。初始[orders.a]交付a后pending0；更新为[orders.b,orders.c]后pull pending重算为2，新请求交付历史b,c，证明多元素数组动态替换与pending重算。

- **CONSUMER.UPDATE清除headers_only/description/metadata（S124）**：generic只插入Some遗漏清除：新config headers_only缺省/false时从consumer.config移除旧键；description缺省/null/空时移除，非空复制；metadata由归一化始终产出的对象覆盖，用户env可被清除且保留内部系统键。更新后pull按headers_only=false发完整payload；info与参考一致。仍未实现rate/sample等字段行为。

- **CONSUMER.UPDATE清零max_request上限（S123）**：沿用v0.128更新路径，无新增服务端代码。update省略max_batch/max_bytes/max_expires时旧值2/200/500ms从config移除；updated.info为0；新raw请求batch4/max_bytes250/expires800ms合法等待并timeout，证明旧限制已解除。

- **CONSUMER.UPDATE max_request_limit字段（S122）**：js_apply_consumer_update此前遗漏max_batch/max_bytes/max_expires，返回成功却继续使用旧限额。现在用新config三者更新consumer.config；缺省/0时移除键以表示无上限，非0覆盖。js_consumer_next下一次pull请求即读取新值；官方S122验证2/200/500ms→5/300/1s并检查updated.info。清零回退代码已实现但未单独官方。

- **部分交付后idle heartbeat last-seq（S121）**：沿用手动wait队列与S119发送逻辑，无新增服务端代码。batch3/max_bytes200初始只有a,b，交付2条后等待者仍存活；100 Idle Heartbeat的Nats-Last-Consumer/Stream为consumer delivered_consumer_seq/stream_seq=2/2；后续c交付完成batch，证实last头动态对应当前已交付状态且等待预算未被heartbeat清空。

- **pull显式max_request上限（S120）**：js_consumer_next在请求解析后、任何交付/等待前读取consumer config显式max_batch/max_expires/max_bytes；batch超限、expires大于上限、请求max_bytes大于上限分别发裸409状态头`Exceeded MaxRequestBatch of N`/`Exceeded MaxRequestExpires of <GoDuration>`/`Exceeded MaxRequestMaxBytes of N`且不消费不排队。js_go_duration_string处理ns/µs/ms/s常见格式。边界相等可用；尚未实现从JetStream/account limits继承默认值，也未覆盖priority/pinned。

- **pull等待idle heartbeat last-seq头与timeout pending字节（S119）**：v0.124误将100 Idle Heartbeat发送pending头；现按上游sendIdleHeartbeat，按queue key读取consumer delivered_consumer_seq/delivered_stream_seq发Nats-Last-Consumer/Nats-Last-Stream，不带pending头。408 timeout仍发Nats-Pending-Messages/Bytes（S119验证5/130非0字节）。未覆盖flow-control stalled、priority心跳及集群。

- **pull max_bytes字节预算与等待者累计（S117/S118）**：js_consumer_next解析max_bytes；redelivery/new候选按subject+ackReply+headers+payload实际交付部分计算大小，仅有足够剩余字节才修改pending/next_seq/skip_list并加入deliveries；不足的下一条在已交付之后发409 Message Size Exceeds MaxBytes(pending messages/bytes)，不消费该消息。batch满而bytes有剩余发409 Batch Completed；bytes恰为0或oversize结束请求。JsPullWaiter保存remaining_bytes，js_service_pull_waiters把剩余batch/max_bytes作为新请求预算并扣减交付字节；timeout头使用non0 remaining_bytes，heartbeat使用last-seq头（S119）。尚未单独官方验证priority/pin、max_request_max_bytes限制与集群复制。

- **push max_ack_pending降低保留in-flight pending（S116）**：沿用手动更新配置+已有pending map，无新增服务端逻辑。max_ack_pending 2→1时已有2个未ACK pending不丢弃；active_pending2 slots=max(0,1-2)=0阻塞第三；仅ACK第一个后active1 slots0仍阻塞；ACK第二个后active0 slots1补投第三。配置值下降不会裁剪在途状态。

- **forceExpirePending覆盖已计划delayed NAK（S115）**：v0.118/0.121错误跳过所有redeliver_at Some pending；参考对通过delayed NAK(900ms)设置的pending仍强制到期。现在deliver_subject切换循环仅跳过exhausted；其他未达maxdeliver pending（包括未来redeliver_at）设redeliver_at=now，deliver_subject变化唤醒push立即在新路径重投，num_redelivered1；ACK后floor2/1。

- **forceExpirePending对已达max_deliver pending标exhausted（S114）**：deliver_subject变化时更新循环跳过exhausted；若max_deliver>0且deliveries>=max_deliver，除不重投外将pending.exhausted=true，因此num_ack_pending与参考一样立即降0。该pending被ACK时走既有exhausted移除路径，floor保持0/0（参考行为，未修改exhausted ACK floor语义）。未达上限pending仍立即新路径重投（S110/S115）。

- **push→pull对称模式拒绝官方验证（S113）**：服务端逻辑沿用v0.119模式校验，无新增代码。S113以pull Config省略deliver_subject更新push C1，必须返回400/10003且原push可继续交付/ACK；补全S112只验证pull→push的另一分支。

- **reserved deliver destination与模式切换拒绝（S111/S112）**：js_reserved_deliver_subject覆盖回复前缀_R_./_GR_. /$GR.和$JS.API/ACK/FC/SNAPSHOT/EVENT、$JS.<domain>.API；push→push改变目标到reserved时先于旧interest检查返回400/10112 invalid push consumer deliver subject。js_apply_consumer_update先校验pull→push与push→pull模式切换并返回10003对应文本；官方S112只单独验证pull→push，push→pull对称分支未单独官方。S111还验证拒绝后旧路径可正常交付/ACK。

- **deliver_subject替换校验与forceExpirePending（S110）**：handler在可变stream借用前记录旧deliver_subject是否有interest；若新config改变deliver_subject且旧路径仍有interest，返回400/10013 consumer name already in use并不应用更新。旧兴趣消失后允许，对应updateDeliverSubjectLocked的forceExpirePending：对未exhausted、未达max_deliver的pending设redeliver_at=now（S115确认覆盖已计划delayed NAK），随后deliver_subject变化唤醒js_push_deliver在新路径立即重投；num_redelivered随deliveries>1变为1。未覆盖upstream保留destination/wildcard等全部校验分支。

- **update唤醒条件、filter-aware新消息signal与push扫描cursor（S109）**：v0.116无条件update后js_push_deliver过宽，且任意流内新消息唤醒全部push消费者过宽。现在仅当max_ack_pending/deliver_subject变化时update后调js_push_deliver；js_push_new_messages接收新消息subject，只唤醒当前filter匹配该subject的push消费者。js_push_deliver将snapshot.next_seq越过连续不匹配的已存消息，停在首个匹配或末尾；因此非匹配b1发布不唤醒旧orders.a，filter update orders.b本身不唤醒，发新b2匹配后从cursor2重算并依次交付历史b1+新b2。pull S98独立按next_seq重算pending。

- **consumer update后立即唤醒push refill（S108）**：原handle_consumer_create/update在可变stream借用内直接返回，无法调用需&mut State的js_push_deliver，导致仅提高max_ack_pending时被阻塞的push新消息不交付。现在update路径先应用config/push_bound，释放stream借用后若存在deliver_subject则调用js_push_deliver，从更新后的max_ack_pending计算可用槽并交付；随后重新生成consumer响应，响应/监控含refill后的delivered/num_ack_pending。参考S108事件2显示第二投已交付且ackpending2，修复后候选一致；ACK释放路径与publish路径不变。

- **push deliver_subject延迟interest绑定（S107）**：无服务端修改；验证v0.114重绑定实现的两阶段生命周期。更新到无订阅的新inbox后push_bound仍未绑定；之后add_sub调用既有js_refresh_push_bindings使push_bound=true并可交付/ACK。S107旧inbox→新inbox update event仍无push_bound，subscribe新inbox后true，随后hello交付/ACK floor1/1。

- **push deliver_subject动态更新与已有interest重绑定（S106）**：js_apply_consumer_update可变字段加入deliver_subject并替换config；handler在可变stream借用前按新subject计算js_has_delivery_interest，更新后写回existing.push_bound，故在update前已经建立的新目的subject订阅能立即生效。S106旧inbox无interest(no push_bound)，更新到新inbox后监控push_bound=true，已有raw订阅收到hello并按reply+ACK，最终floor1/1。不声明pull↔push模式切换、旧目的缓冲保留或所有invalid deliver_subject拒绝规则。

- **push侧update ack_wait活跃重投（S105）**：无服务端改动；v0.104共享更新逻辑替换config.ack_wait，push重投定时路径读取新值。首条push消息未ACK后30s→300ms，450ms后observer收到redelivery（delivered2、consumer2、stream1），ACK后floor推进。验证push定时路径与不可变校验不误拒；不声明push其他update字段组合。

- **update metadata（S104）**：js_apply_consumer_update可变字段列表加metadata，替换归一config的metadata对象并保持运行状态；S104 env before→after后官方updated.info()直接断言config.metadata env after（normalize会剥离用户metadata，故监控对比不足以证明）；随后hello pull/ACK正常。未声明全部_nats生成键合并策略/rate/deliver_subject等。

- **update description字段（S103）**：js_apply_consumer_update可变字段列表增加description，替换config.description并保持运行状态。S103通过官方updated.info()直接断言config.description为after（normalize监控剥离description，仅配置对比监控事件无法单独证明），随后hello pull/ACK正常。不覆盖metadata/rate等其他字段。

- **扩展不可变update字段与max_waiting拒绝（S102）**：js_apply_consumer_update校验列表再增opt_start_seq/opt_start_time/heartbeat/flow_control，变化返回对应上游错误文本且不应用更新；S102官方验证max_waiting512→100被拒，API总2→3/errors1，原consumer仍可pull/ACK。deliver_subject/其余字段仍未覆盖。

- **update headers_only交付HMSG验证（S101）**：不修改服务端代码；v0.104 action=update已更新config.headers_only。js_delivery_parts读取更新后的config，在pull交付时将5字节hello转为空payload并附加Nats-Msg-Size:5头；正常ACK/pending/floor。未声明push headers_only更新或与filter同时变更组合。

- **部分不可变consumer字段拒绝校验（S100）**：js_apply_consumer_update返回Result；在修改前比较归一旧/新config的deliver_policy/ack_policy/replay_policy/max_waiting，不等返回consumer_create_response 400/10003及上游对应错误文本；handler返回错误不应用其他字段。相同再更新允许的可变字段/filter。未实现deliver_subject/start sequence/start time/headers/flow control等其余不可变校验，返回错误码为子集实现。

- **update max_deliver耗尽前生效（S99）**：不修改服务端代码；v0.104 action=update已替换config.max_deliver，js_consumer_next每次按新上限判定到期pending。ack_wait200ms/max_deliver1首次未ACK后，在到期耗尽前更新max_deliver2，250ms后的pull允许一次重投并ACK。探针显示已耗尽后再提高上限，候选与参考普通pull均未复活pending；不声明跨timer/reset行为。

- **consumer update动态filter替换（S98）**：抽出js_consumer_filter_subjects供create/update共用；js_apply_consumer_update提取新config filter_subjects/filter_subject列表并与现有consumer.filter_subjects比较后替换。num_pending与pull/push候选随后按新filter和当前next_seq计算，普通顺序pull中next_seq之后原先被旧filter排除但匹配新filter的历史消息重新成为pending并可交付。未声明last_per_subject快照/多filter复杂组合/全部update字段或不可变字段拒绝校验。

- **update max_ack_pending动态释放新交付槽（S97）**：不修改交付算法；v0.104的action=update已能替换max_ack_pending，`js_consumer_next`每次读取更新后的config并用`max_ack_pending-active_pending`计算可用槽。max_ack_pending=1满槽阻塞第二未ACK交付；更新为2后无需ACK旧pending即可交付第二条；ACK释放后交付第三条。验证单节点内存pull路径，不声明其他update字段或push组合。

- **consumer action=update基础可变字段（S96）**：CONSUMER.CREATE/DURABLE.CREATE解析payload的action；若consumer已存在且action为`update`，`js_apply_consumer_update`仅替换config中的`ack_wait`、`max_deliver`、`max_ack_pending`、`headers_only`并保留consumer运行状态（delivered/floor/pending/skip_list/waiting_count），返回更新后的info。pull重投/push定时动态读取consumer.config，故更新ack_wait可缩短现有pending的到期判断。未实现上游全部可变字段及不可变字段拒绝检查；非update幂等返回旧consumer。

- **push filter_subjects多过滤验证（S95）**：不修改交付算法；typed push配置`filter_subjects=["orders.a","orders.b"]`、deliver_subject `_INBOX.deliver`、All/explicit ACK；`js_push_deliver`复用`js_subject_matches_filters`，创建后num_pending3（c1排除），官方PushConsumer.messages仅收到a1(1)→b1(3)→a2(4)并ACK，最终delivered3/stream4、floor3/4、pending0、ack0。未覆盖动态更新filter/所有非法组合。

- **consumer多过滤数组 filter_subjects（S94）**：`JsConsumer.filter_subjects: Vec<String>`替代单`Option<String>`字段；`js_parse_consumer_config`移除旧拒绝，校验`filter_subjects`所有元素非空字符串（10139）且与显式非空`filter_subject`互斥（10136）；保留请求config以回显一致。`js_subject_matches_filters`对空数组匹配全部、否则任一pattern匹配。`deliver_policy=last`与`last_per_subject`的起始选择、`js_consumer_json.num_pending`、pull核心和push核心（快照/后续候选）统一使用该匹配。另将`js_parse_stream_config`的`consumer_limits:null`归一为`{}`，兼容启用官方async-nats `server_2_10` feature后的typed stream序列化。未声明push多过滤官方验证、动态更新filter或全部非法配置负向测试。

- **last_per_subject max_ack_pending=1部分快照交付（S93）**：不修改算法；`available_ack_slots=max_ack_pending-active_pending`限制每次pull只取一个snapshot项；交付b2后`skip_list`剩a3、ACK移除pending并重算floor释放槽，下一次pull才交付a3；skip耗尽置next_seq=skip_resume+1后普通分支逐条交付同一subject的a4/a5。验证单节点内存pull路径的背压与floor推进，不声明push模式/混合reset/集群。

- **pull waiting超时408状态头（v0.100）**：`js_expire_pull_waiters`保留过期waiter的reply与remaining；`js_pull_request_timeout_header(remaining)`生成`NATS/1.0 408 Request Timeout\r\nNats-Pending-Messages: <remaining>\r\nNats-Pending-Bytes: 0\r\n\r\n`，与上游jsPullRequestTimeoutT形式一致（bytes子集仅0）。到期仍按数量递减waiting_count、移除空队列；原生单元测试断言完整头字符串，S86端到端验证客户端在到期后结束。未实现max_bytes/Pending-Bytes非0。

- **last_per_subject TTL到期验证（S92）**：不修改交付算法；`js_expire_stream`在JS API触发时按max_age移除过期消息，`js_consumer_next`已有的`effective_skip_list`仅保留现存seq，因此TTL删除的快照项与S85 STREAM.MSG.DELETE同样被剪除；`js_consumer_json.num_pending`只计现存skip项和skip_resume后新消息。S92以500ms max_age验证消息TTL过期后pending归0、后续a4/c1/a5无重复交付；不声明独立后台到期定时精度或TTL与其他reset/集群组合。

- **带心跳请求的 max_waiting 溢出抑制409（S91）**：`js_consumer_next`在`queued >= max_waiting`分支检查`idle_heartbeat`：为0时仍向reply发送`NATS/1.0 409 Exceeded MaxWaiting`；非0时不发送任何回复、不push waiter、不递增waiting_count，直接返回（静默丢弃溢出请求），对应上游`if hb == 0 { sendErr(409...) }`。已有waiter及心跳服务不变。被拒请求后续客户端错误状态未纳入当前差分断言。

- **pull waiting idle heartbeat（S90）**：`JsPullWaiter`保存请求`idle_heartbeat`纳秒值与`next_heartbeat`；登记时hb>0则now+hb，服务部分交付但未完成时重置now+hb。新增`js_send_pull_waiters_heartbeats`在10ms维护tick服务等待之后遍历各队列waiter，到点则记录(reply,remaining)、更新next=now+hb，并发送`NATS/1.0 100 Idle Heartbeat`与`Nats-Pending-Messages: <remaining>`/`Nats-Pending-Bytes: 0`状态帧。状态帧不计入消息交付、不改变floor/pending/ack或waiting_count。仅支持0字节Pending-Bytes与简化的tick相位，不声明精确per-request定时器/max_bytes/多waiter心跳+max_waiting抑制409交互。

- **孤儿 pull waiter 清理（S89）**：`State::js_prune_orphan_pull_waiters`按(stream,consumer)检查每个waiter的reply是否仍有匹配订阅（`js_has_delivery_interest`）；无兴趣则从队列移除、按移除数量递减该consumer.waiting_count，空队列删key；不发送状态回复。`remove_sub`与`clear_client_subs`在sublist移除后调用，覆盖UNSUB/自动退订/连接断开/重连清订阅；仍存在的订阅兴趣则保留waiter。`num_waiting`因此及时下降且不占用max_waiting容量。

- **pull max_waiting 上限（S88）**：`js_consumer_next`在登记waiter前读取consumer配置的`max_waiting`（默认归一512），并查询`state.js_pull_waiters`对应(stream,consumer)队列长度；若`queued >= max_waiting`，不push waiter、不递增`waiting_count`，向reply发送`NATS/1.0 409 Exceeded MaxWaiting\r\n\r\n`并返回。已有等待请求不受影响。对应上游waiting.add容量满返回409（无heartbeat路径）；heartbeat抑制409仍不在本子集。

- **pull waiting 动态监控与 partial no_wait 语义（S87）**：`JsConsumer.waiting_count` 记录该consumer当前等待请求数；`js_consumer_next`登记waiter时+1，`js_service_pull_waiters`在满批弹出或no_wait排空弹出时-1，`js_expire_pull_waiters`按过期移除数-1，CONSUMER.DELETE移除该consumer所有waiters；`js_consumer_json.num_waiting`输出实际值。`JsPullWaiter`保存原始`no_wait`；`batch()`（no_wait=false）跨多次发布保留remaining继续等待；`fetch()`（no_wait=true且expires>0）在一次服务周期交付当前可用消息后若remaining>0，则弹出、递减waiting_count、向reply发送`NATS/1.0 404 No Messages`结束流（参考server排空可用消息后结束，不等待缺失余量）。空等待到期仍返回408并-1；单条fetch S86行为保持。

- **基础 pull waiting requests（S86，P0子集）**：`State.js_pull_waiters: HashMap<(stream,consumer), VecDeque<JsPullWaiter>>`，waiter含reply、remaining、expires_at。`js_consumer_next(..., allow_wait) -> (response, delivered_count)`：`no_wait && expires==0`仍立即404；`no_wait && expires>0`（官方async-nats fetch形态）与普通wait请求在消息不足时登记waiter，expires_ns>0计算`now+expires`，0表示无期限。发布路径在`js_store_message`后立即调用`js_service_pull_waiters_for_stream`；10ms维护tick先过期清理`js_expire_pull_waiters`（返回`NATS/1.0 408 Request Timeout`头并移除），再FIFO调用`js_service_pull_waiters`；后者用剩余batch作为payload递归调用核心`js_consumer_next`且`allow_wait=false`，按实际交付数扣减remaining，满足则弹出，再尝试下一waiter。内部递送、pending/ACK/floor仍在同一State锁内，不跨.await；只支持基础等待/发布唤醒/到期清理，不包含max_waiting上限拒绝、heartbeat、优先级组、完整pull等待监控字段或复杂重投/信号交互。

- **last_per_subject 删除快照项后的剪枝（S85）**：`js_consumer_next` 与 `js_push_deliver` 在各自 `State` 锁内先从快照 `consumer.skip_list` 过滤出 `effective_skip_list`（仅 `stream.messages` 仍存在的seq）；候选选择按有效列表进行；真正修改consumer时用有效列表替换 `skip_list`，若变为空则置 `next_seq=skip_resume+1` 并清除快照模式，使后续交付回到普通 `seq>=next_seq` 分支，不再把创建后新消息按 `seq>skip_resume` 重复选择。删除导致的缺失seq不会永久滞留；TTL/连接重置/集群迁移仍不在本子集声明。

- **`deliver_policy=last_per_subject` 初始快照 skip-list（S84）**：`JsConsumer` 新增 `skip_list: Vec<u64>`（创建时各精确匹配 subject 的末条流序列、升序）和 `skip_resume`（创建时 `stream.last_seq`）；`js_select_starting_sequence` 返回 `JsStartingSelection`（next_seq、delivered/ack_floor_stream、skip_list、skip_resume）。创建时在 `State` 锁内按 filter 找每个subject最大seq；要求filter非空、start参数无冲突；初始投影为 selected首seq-1（无匹配时按末seq/空stream1）。pull `js_consumer_next` 与 push `js_push_deliver` 的新消息候选改为「剩余skip_list对应现存消息 → 所有 seq>skip_resume 的新消息」升序；交付每个skip项时从 `consumer.skip_list` 移除，移除最后一项后 `next_seq=skip_resume+1`，后续新消息全部按正常next_seq交付（不折叠同一subject的多次更新）。`js_consumer_json.num_pending` 对未耗尽skip-list计剩余现存skip项 + skip_resume之后匹配新消息。全部状态修改在同一 State 锁内，不跨 `.await`；仅单节点内存，未覆盖快照项被删/TTL/部分交付后遗留缺失条目的全清理/重置/重连/集群。

- **JetStream `headers_only` 投递转换（S83）**：新增 `js_delivery_parts(message, headers_only)`，供 pull `js_consumer_next`（redelivery/new 两循环）与 push `js_push_deliver`（due/new 两循环）统一使用：普通模式保持原 headers/payload；headers_only 时取消息原 payload 长度，复制用户 headers 并截去末尾 `\r\n` 对（无用户头时用 `NATS/1.0\r\n`），追加 `Nats-Msg-Size: <len>\r\n\r\n` 并返回空 payload，使交付帧成为真实 HMSG，保存的 stream 消息长度/headers 不变。S83 只验证单节点内存 typed push 两条消息；pull 与重投走同一 helper 但未单独增加官方场景。

- **typed push `push_bound` 动态生命周期（S82）**：`State::{remove_sub,clear_client_subs}` 在移除订阅（UNSUB、达到max自动退订、客户端断开、二次CONNECT的RemoveBatch）并完成sublist/客户端索引更新后，调用 `State::js_refresh_push_bindings`。该函数在同一 State 锁内收集所有带 `deliver_subject` 的 consumer，以 `js_has_delivery_interest(state, deliver_subject)`（扫描 `state.subs` 的过滤器匹配）重新计算布尔值并写回 `JsConsumer.push_bound`；SUB 路径仍由 `js_trigger_push_for_subject` 立即置 true 并触发待交付。`js_consumer_json` 只在 true 时输出 `push_bound:true`，因此退订/断开后监控省略字段，重绑定后恢复；maintenance timer 也只扫描已绑定者。无跨 `.await` 持锁；不建模 gateway/leafnode/cluster 兴趣。

- **JetStream push `deliver_group` 队列分发（S81）**：`State::deliver_js_message` 在 `State` 锁内用 `sublist.match_subject(deliver_subject)` 取 `psubs`/`qsubs`；psub 全量广播不变；每个 qsubs 组不再固定取 `group.first()`，而是在同一组内随机 `start = fastrand::usize(..group.len())`，依次尝试 `group[(start+offset)%len]` 并调用 `State::deliver`，首个成功即停止，失败/关闭发送队列则回退下一成员，确保每组每条消息至多一次。该选择与 core `publish_with_responders` 的队列起点策略一致，使多个 `queue_subscribe(deliver_subject, deliver_group)` 成员共享交付而不是由最低订阅 id 独占。`js_push_deliver` 的 `max_ack_pending`/pending/ACK-floor 仍由单个 consumer 统一维护，订阅兴趣由 `State.subs` 过滤器匹配，timer 与锁定边界不变。S81 只验证单节点内存、一个 group 两成员、New 策略后的32条新消息；不声明逐次随机序列相同或精确均衡。

- **consumer 起始序列选择（S79/S80）**：`CONSUMER.CREATE` 解析并归一配置后、构造 `JsConsumer` 前，调用 `js_select_starting_sequence(stream, config, filter_subject)`，对应上游 `selectStartingSeqNo`。`by_start_sequence` 取 `opt_start_seq`（0 缺失或与 `opt_start_time` 冲突返回 400/10094；显式低于 `first_seq` 钳到 `first_seq`，高于 `last_seq` 保留，空 stream 保留显式值）；`by_start_time` 用 `time::OffsetDateTime::parse(RFC3339)` 选择第一条 `message.time >= opt_start_time` 的现存消息，否则 `last_seq+1`（缺失/冲突/非法时间明确错误）；`last` 对有 filter 的 stream 取匹配过滤器消息的最大序列；`all/new` 校验附加 start 冲突。初始化统一写 `next_seq = chosen`、`delivered_stream_seq = chosen-1`、`ack_floor_stream_seq = chosen-1`（`new` 为 `last+1/last/last`）。`last_per_subject` 的 ordered-KV 专用快照暂保持既有行为。该逻辑只在 `State` 锁内构造 consumer 时运行；之后 pull `js_consumer_next` 与 push `js_push_deliver` 都继续按 `next_seq` 及过滤器交付，不引入跨 `.await` 状态。

- **push timer 的耗尽与 delayed NAK 路径验证（S77/S78）**：复用 v0.85 的 `js_push_maintenance_loop`/`js_pending_due`/`js_push_deliver`。S77 中 `max_deliver=1` 的两条未 ACK push pending 到期后进入 exhausted 分支、不重投，`num_ack_pending`/`num_pending` 随之归零，尚未真实 ACK 时参考 `/jsz` 的 `ack_floor` 仍显示 `0/0`；候选既有状态投影完全一致，仅将 ACK 路径原 floor 计算提取为 `js_recompute_ack_floor` 复用（纯重构，不改变 ACK/exhausted 语义）。S78 中 `ack_wait=5s` 与 delayed NAK 300ms 并存，`pending.redeliver_at=now+300ms` 到期由 background ticker 调用同一 push 路径只重投 hello；候选通过四个监控事件验证。两场景均只声明已测事件等价，不扩展 heartbeat/flow control/queue/持久化范围。

- **typed push `ack_wait` 主动定时重投（S76）**：`RunningServer::start` 在 `config.jetstream` 为 true 时，随 accept/monitor 任务一起启动 `js_push_maintenance_loop`，并以 shutdown watch 取消；循环用 `tokio::time::interval(10ms)`（`MissedTickBehavior::Skip`）取 `State` 锁后调用 `js_push_redeliver_due`。扫描仅考虑 `push_bound`、配置存在 `deliver_subject`、本地 `State.subs` 当前对该 subject 有过滤器兴趣的 consumer，且仅当某个 pending 非 exhausted 并满足 `redeliver_at <= now` 或（无显式 `redeliver_at` 时）`now - delivered_at >= ack_wait` 才触发。`js_push_deliver` 在同一 State 事务内先按 stream seq 标出达到 `max_deliver` 的 exhausted，计算 `max_ack_pending` 可用槽时扣除本轮刚耗尽的 pending，再按 consumer_seq/stream_seq 排序先交付到期重投、后交付新消息；无本地兴趣时直接返回，避免断开后定时扫描错误推进 delivered 状态。`js_ack_inner` 的立即 NAK 仍可同步触发同一路径；普通 ACK/+TERM 释放其 pending 并触发补交。上游 `trackPending`/`checkPending` 使用每 pending timer 与 `ackWait+1ms`，候选以 10ms 合并扫描复用交付路径，因此仅声明行为子集与监控事件对齐，不声明逐 timer 调度/精确 1ms 时序等价；不覆盖 heartbeat/flow control/queue deliver_group/持久化/集群。

- **官方 nats.rs 客户端与CREATE零限制修复（v0.43）**：测试 dev-dependency 为 nats-io/nats.rs 的 `async-nats 0.53.0`（ring+jetstream）；Rust typed create_stream 的默认数值0限制经 `js_parse_create` 归一为 unlimited(-1)、num_replicas0→1，避免显式0 max_msgs导致消息被立即删除；`tests/reference_differential.rs` 新增官方客户端S40/S41/S42/S43/S44/S45/S46/S47/S48参考差分（raw 2 + official 9 共11测试组）；S45–S47验证ack_wait lazily到期重投/聚合/唯一消息计数，S48发现并修复delayed NAK JSON delay解析（now+delay纳秒redeliver_at）；S49/S50实现并验证consumer max_deliver：上限2一次重投后耗尽，上限1首次交付即耗尽；JsPending.exhausted保留已重投统计/排除ack pending，到期达上限不重投并交付后续新消息，见 [nats-rs-client-testing.md](nats-rs-client-testing.md)。

- **原子快照**：SUB/UNSUB 改 trie 和 SID 索引在同一把锁内完成；发布匹配和选中投递也在同一把锁内完成。
- **Sublist 统计与缓存（S36）**：`State::new` 为默认 `$G` 预置 4 条虚拟服务导入计数（count/inserts/genid=4，
  cache 空）；`Sublist.insert` 在同一把锁内更新 trie、count/inserts、被新过滤器覆盖的已缓存结果并递增 genid；
  单条 `remove` 在同一把锁内计数、删字面量精确 key 或删通配符覆盖 key、递增 genid；`remove_batch`（断开/
  二次 CONNECT）逐条计数后清空整个 cache 并只递增一次 genid；`match_subject` 在锁内递增 matches，命中增加
  cache_hits 并返回缓存结果，合法 miss（含空结果）写入 cache，无效 token 不缓存。客户端 L1
  `ClientRecord.{in_genid,in_results}` 也只在 `State` 锁内读写；同客户端重复主题命中时直接克隆账户缓存结果，
  不调用 `Sublist.match_subject`，因此不改变账户 matches/cache_hits；非空结果才写入 L1。`no_responders`
  的 `reply_sid` 显式调用账户 `match_subject`。`/accountz?acc=$G` 在同一把锁内同时取 `clients.len()` 与
  `sublist.stats()` 后释放锁，再编码 JSON，不跨 `.await` 持锁。cache 超过 1024 项的异步扫描逐出与
  `no_sublist_cache` 未实现，属于明确未对齐范围。
- **`/subsz` 快照（S37）**：`monitor_connection` 的 `/subsz` 分支先 `count_http_request`，再由 `subsz_json`
  纯解析 `subs/offset/limit/test`（`decode_query_bool`/`decode_query_i64` 采用 Go `Get` 空串语义与 Atoi
  溢出文案；`is_valid_literal_subject` 校验 test）。`acc=$G` 且 JetStream 关闭时，在同一把 `State` 锁内取得
  `sublist.stats()` 与 `g_subsz_details`（4 条虚拟导入 + `state.subs` 的 live 订阅、cid 偏移 +5、msgs/max/qgroup），
  释放锁后在锁外执行 test 过滤、`(cid,sid,subject)` 排序与分页；无 `subs` 时只输出 stats 且 total=0。
  未知非空 `acc` 始终返回全零投影；`acc=$SYS`/缺省仅在 `$G` sublist 仍是原始基线时用固定常量，否则明确 501；
  `subs=true` 的 `$SYS`/聚合详情明确 501。不模拟 `$SYS` 内部账户动态、真实系统服务 `msgs` 或多账户。
  自 v0.37（S41）起 `acc=$G` 的 JS on 也支持：`g_subsz_details(state,jetstream)` 在 JS on 时使用5条内部导入
  （sid5 `$JS.API.>`），stats/详情走 S36/S40 同一真实 sublist；`js_api_activity=true` 时 G 返回501；
  JS-on `$SYS`/无acc聚合仍一律501（参考内部统计异步漂移）。
- **`/jsz` disabled 投影（S38）**：`/jsz` 分支先 `count_http_request("/jsz")`，再由 `jsz_json` 按参考
  `HandleJsz` 的固定顺序调用 `decode_query_bool`（accounts/streams/consumers/direct-consumers/config/
  leader-only/raft/stream-leader-only）与 `decode_query_i64`（offset/limit），任一错误立即返回 400
  纯文本；JS off 且 `leader-only=true` 则 400 `filtered response: not leader`，否则输出零值
  `disabled:true` JSInfo 的固定对象（含嵌套 api 零值、config max_memory/max_storage 0、
  streams/consumers/messages/bytes/total 0）。disabled 常量投影仅读取 config 与 server_id，不修改状态。
- **`/jsz` JS-on 原始空账户投影（S39）**：`jsz_json` 全部参数合法且 `config.jetstream=true` 时，在
  `State` 锁内检查 `js_streams.is_empty() && !js_api_activity`；`handle_js_api` 对任何带 reply 的
  `$JS.API.*` 请求置位 `js_api_activity`，所以即使无 stream 或后来删除 stream，也不再视为原始基线并
  明确 501。要求显式 `ServerConfig.store_dir`（CLI `--store_dir`，输出 `join("jetstream")`），否则501。
  pristine 时按参考 `Jsz` 派生 `accounts_option/streams_option/consumers_option`、targeted `acc=$G`、
  offset/limit（Limit<0 跳过分页）；顶层固定 `accounts1,total1,ha_assets0,api{0,0,5},streams..bytes0`、
  `config{max_memory0,max_storage0,store_dir,strict true,sync_interval120e9}`、`limits{default_max_consumers1000}`；
  按最终账户列表是否非空可选写 `account_details[0]`（`$G`, reserved_* u64::MAX, api.level0）。候选
  max_memory/max_storage 未按主机计算，比较时规范化为占位符；store_dir/其余字段精确比较。有 stream 或
  API 活动后的动态 JSInfo/stream_detail/consumer_detail/集群过滤仍未实现。
- **`/accountz` JS-on（S40）**：`Server::start` 依据 `config.jetstream` 选择默认 `$G` 的虚拟导入 seed
  （JS on 5：4 条默认 + `$JS.API.>`；JS off 4），`State::new(seed)` 初始化 sublist count/inserts/genid。
  `/accountz?acc=$G` 在 `!(config.jetstream && state.js_api_activity)` 时输出200：`jetstream_enabled` 取
  config，`client_connections/sublist_stats` 从同一 State 锁取得，imports 4条固定 + JS on 时追加
  `$JS.API.>` share true 投影；JS on 普通应用主题走与 S36 相同的 L1/cache/Insert/Remove/RemoveBatch 动态。
  自 v0.37 修正：参考 JetStream-on `$SYS.sublist_stats` 无客户端时也会异步漂移（matches/cache 5/4、6/4、6/5…），
  固定58订阅/5 exports 投影不可靠，已移除；`/accountz?acc=$SYS` 在 JS on 始终501 `account detail is not supported`。
  JS off仍无客户端+idle56/4 exports。API活动后 G 分支跳过返回501（未实现 API/系统主题虚拟import动态）。
- **`/jsz` JS-on 动态（S42）**：`State` 跟踪 `js_api_total/js_api_errors` 与 `js_api_metrics_exact`；调用
  `publish_client_message` 的 JS API 分支只对返回 `Some(response)` 的JSON响应计数，response含error则errors++；
  `CONSUMER.MSG.NEXT` pull返回None不计数/exact保持；仅 `DIRECT.GET.*` 返回None时 exact=false。
  `jsz_json` JS on且显式store_dir后，在State锁内计算 streams/
  consumers/messages、按 `js_record_size` 汇总 bytes（memory=bytes, storage0）；生成按name排序的
  `stream_detail`（js_state + cluster leader；config=1 使用 `jsz_target_stream_config` 仅剥离 `_nats.level`/
  `_nats.ver` metadata；raft=1 单节点 counts leaders）；JS off与原始空账户S39路径保持。详细边界见 S42。
- **`/jsz` consumer_detail（S43）**：`(streams_option||consumers_option)` 时生成stream_detail；consumers=1且
  stream有consumer时对按name排序的consumer克隆 `js_consumer_json`，移除`type`，!config_option移除`config`，
  config_option时用同一个 `jsz_target_stream_config` 过滤consumer metadata（仅保留`_nats.req.level`/用户metadata）。
  `JsConsumer.last_active/ack_last_active:Option<String>` 由pull/push/redeliver交付和 `js_ack` 推进floor时
  记录 `js_now()`，`js_consumer_json` 的 `delivered/ack_floor` 条件输出 `last_active`；API ConsumerInfo
  同样受益。`CONSUMER.MSG.NEXT` 不进入API counters；详细边界见 S43。
- **`/jsz` NAK重投（S44）**：复用 `JsConsumer.pending.deliveries`/`redeliver_at` 与 `last_active/ack_last_active`；
  `js_ack` 的 `-NAK`分支保留pending并置redeliver_at=now，不推进floor；下一次pull走`redelivery_messages`：
  same stream seq，`delivered_consumer_seq++`、`pending.deliveries++`、`last_active=js_now()`；
  `js_consumer_json` 的 `num_redelivered=Σpending.deliveries>1` 变1；ACK重投remove pending→floor推进、
  `ack_last_active`、redelivered回0；后续新消息deliveries1/consumer_seq3/stream_seq2、ACK floor3/2；
  pull/NAK/ACK不计API total/errors。服务端算法无新增分支，本版仅正式测试/差分/interop/文档化该路径；边界见 S44。
- **Kiri 容器验证（v0.36.0 工具链）**：`scripts/kiri-smoke.ps1` 通过 Kiri 容器运行时启动候选（Debian挂载
  Linux release，`--entrypoint /candidate`）与官方 `nats:2.15.4` 容器，使用 Kiri 发布随机 loopback 端口；
  原始 TCP 客户端验证 CONNECT/SUB/PUB/MSG/PONG，HTTP 客户端验证 JetStream-on `/jsz` 原始空账户、一次
  发布后的 `/accountz?acc=$G` 与 `/subsz?acc=$G`（9检查），只对 server_id/now/update_time、imports排序与机器 `max_memory/max_storage`
  做归一化。该检查不改变实现状态机，不要求服务端感知容器；它是 WSL clean-test 的可选第68步（缺Kiri时
  skipped），清理容器/镜像并恢复脚本启动前的引擎状态。详细边界见 [kiri-testing.md](kiri-testing.md)。
- **Rust测试代码/外部参考差分（v0.41.0）**：核心状态机测试位于Rust `tests/*.rs`；新增
  `tests/reference_differential.rs` 纯Rust外部harness：`Command`启动官方v2.15.4与候选release，
  `TcpStream/BufReader`原始NATS JSON请求、pull/NAK/ACK、Rust原生HTTP（含chunked解码）GET `/jsz`，
  归一化后对比S44 10事件；v0.42新增S43 consumer_detail 12事件（同harness）；环境变量缺省时条件skip。clean-test第77步真实运行。历史Python辅助校验
  仍保留为第二校验，未全量迁移，详见 [rust-testing.md](rust-testing.md)。
- **非持久化**：没有磁盘、JetStream、配置重载或监控状态；进程退出后一切订阅状态消失。
- **单账户**：所有客户端等价于上游的全局账户 `$G`；`connect_info` 中的 `remote_account` 固定为 `"$G"`。
- **本地投递**：没有 route/leaf/gateway 连接，因此队列组选择只在本地客户端中进行。
- **简单认证**：支持单用户名/密码或 token（token 优先），以及常量时间比较；没有 nkey/JWT、
  多用户、权限、bcrypt、TLS 证书映射或认证 callout。
- **心跳计时**：成功 CONNECT 后启动 keepalive；首次上限 2s 且 0..20% 随机，之后按 `ping_interval`。
  活动（PING/SUB/UNSUB/PUB/HPUB）更新 `last_in` 并推迟 PING；PONG 清零 outstanding。
- **资源门禁**：`max_connections`（默认 65536；配置 0 → -1 全拒绝）在登记前检查；
  `max_subscriptions`（配置 0 → 无限制）在 SUB 的重复 SID 检查前检查，退订/自动退订/断连释放名额；
  `max_closed_clients`（默认 10000，配置 0 回落默认）限制 `/connz` 关闭连接环形快照，溢出时淘汰最旧记录；
  `max_pending`（默认 64MiB，配置 0 回落默认）限制每客户端 outbound 待写字节，启动校验
  `max_payload <= max_pending`，超限标记 `Slow Consumer (Pending Bytes)` 并关闭连接、累加
  `/varz.slow_consumers`；`write_deadline`（默认 10s，配置 0 回落默认）限制每批最多 1024 条 outbound 消息的 socket 写入；`write_timeout`（default/close/retry）决定超时处理，retry 且本批有进展时保留连接并计数，close 或零进展标记 `Slow Consumer (Write Deadline)`，已 CONNECT 时累加 `/varz.slow_consumers` 与 `slow_consumer_stats.clients`，预认证只记录原因、不计数；`slow_consumer_stats.routes/gateways/leafs` 固定为 0。
- **配置子集**：仅接受已列出的顶层标量键与 `authorization` 块；其他顶层块/未知键明确失败，不静默忽略。
- **多用户与权限**：支持 `authorization.users`、每用户 publish/subscribe allow/deny、旧式字符串/数组、
  `default_permissions`、`authorization.timeout`、`allow_responses`（bool/map，默认 1 次/2m，
  普通客户端投递路径的 reply 记录、max/TTL 与权限错误）、subscribe 权限的 queue-qualified
  `"subject queue"` allow/deny（通配队列名、psubs/qsubs 覆盖语义）与投递期队列 deny；publish
  权限按上游拒绝队列限定条目；支持 users/simple password/token 的 bcrypt 哈希验证
  （`$2a$`/`$2b$`/`$2y$`，token `/connz` 为 `[REDACTED]`）。不支持权限模板、nkey/JWT、
  多账户/权限跨 route 传播、
  周期 prune、JetStream push/ack 与 leaf/route/system 投递路径的 reply 记录及
  `loadMsgDenyFilter`/`mperms` 懒加载缓存优化。权限在 CONNECT 成功时绑定，第二次 CONNECT 会
  重新认证并替换权限快照，旧订阅已按上游顺序清除，动态 reply 映射清空。
- **配置语法**：`conf.rs` 支持嵌套 map/array、单双引号、注释、整数/浮点数/布尔；
  不支持变量、include、env 插值、继承、reload。
- **TLS**：支持客户端端口 TLS（默认顺序与 handshake-first，含 `auto`/fallback 与显式时长，
  `min_version` 的 `"1.2"`/`"1.3"` 下限、9 个 rustls AEAD `cipher_suites` 名称与
  `allow_insecure_cipher_suites` 校验、按 Go AES-GCM 偏好排序的 TLS1.3/TLS1.2 套件和
  `ignore_client_order`）、
  mTLS CA 校验、握手超时与失败关闭、`allow_non_tls` 明文/TLS 共用监听、`verify: optional`、
  `verify_and_map`（email/DNS/URI SAN）、`pinned_certs`（第一张 peer cert SPKI SHA256）；
  不支持 PROXY protocol、Go 的 CBC/insecure 套件（候选后端拒绝）、curve_preferences、TLS1.0/1.1、
  OCSP/CRL、`verify_cert_and_check_known_urls`、`min_version` 动态 reload、
  route/leaf/gateway TLS、WebSocket 专属 TLS 高级选项与 WSS 入站 pin、证书热重载。TLS 协议栈
  使用 rustls；支持的 AEAD 套件按 Go 当前 AES-GCM 硬件偏好排序，但不动态适配无 AES 硬件/FIPS，
  也不保证与 Go crypto/tls 协商完全相同的握手字节。
- **监控 HTTP**：只支持明文 HTTP 的 `/healthz`（默认 ok；自 v0.22 支持 7 个布尔查询参数的
  ParseBool 校验、stream/consumer 关系 400 JSON、JS 开启时 default account `$G` 与内存 stream
 的 404 错误投影、details 错误结构）、`/varz` 声明字段子集、`/connz` 默认列表与
  `subs/offset/limit/cid/sort/user/acc` 与 `state=open|closed|any|all`；`subs=detail` 输出订阅详情，`sort` 实现全部选项方向及 `stop`/`reason` 仅 closed 校验；自 v0.26 增加 `auth=1/true` 的 `authorized_user`：users/simple
  用户名匹配、no_auth_user 空凭据回退为配置用户名、token 认证为 `[REDACTED]`；无
  auth/auth=0 省略；非法 auth 400 text/plain Go 文案；S65 增加关闭连接环、尝试用户名、
  cid=0.. 显示偏移、默认 ByCid 排序与关闭记录分页；S68 增加真实 `pending_bytes`（开放/关闭）、
  `/varz.max_pending` 配置投影与 `slow_consumers` 计数；S69 增加 `/varz.write_deadline` 纳秒投影与 `Slow Consumer (Write Deadline)` 关闭原因；S70 增加 `/varz.write_timeout` 投影（default 省略）与 retry/close 策略；S71 增加 `/varz.slow_consumer_stats` 分类型对象（clients 独立计数，routes/gateways/leafs 为 0）；S72 增加 `/connz` RTT 字符串、关闭记录 RTT 与 `sort=rtt` 真实值；S73 增加 `/connz` TLS version/cipher、`auth=1` peer 证书摘要、`tls_first`，关闭记录仅保留 version/cipher/TLS-first；无 name_tag/account/mqtt_client/filter_subject；
  sort=last/idle/start 未单独差分、sort=rtt 已由 S72 支持真实值、详情顺序为插入顺序；S73 的 TLS 元数据仅覆盖 rustls TLS1.2/1.3 与 9 个受限套件；S74 对齐了 Go pkix.Name.String 与 TLS map 的 ToRDNSequence().String 两种 subject 表示，仍未覆盖非字符串未知 OID/LDAP DN Equal/重排）；
  自 v0.24 支持单节点空拓扑 `/routez`（server_id/server_name/now/
  num_routes0/routes[]）、`/gatewayz`（outbound_gateways/inbound_gateways 空 maps，无 server_name）、
  `/leafz`（leafnodes0/leafs[]，无 server_name），空拓扑下查询参数无额外字段；自 v0.25 支持
  `/accountz` 默认列表（server_id/now/system_account:$SYS/accounts 集合 {$G,$SYS}，accounts 顺序
  参考不稳定、比较排序归一化）、include_unused 无额外项、未知 acc 400 text
  `Account <acc> does not exist`；自 v0.30/v0.31 起，`/accountz?acc=$G` 对 JS off 返回200详情（账号固定字段、
  jetstream_enabled=false、四条 imports、subscriptions=4+客户端订阅、真实 sublist stats，S36）；自 v0.35
  JS on 且未处理 `$JS.API.*` 时也返回200（jetstream_enabled true、五条 imports、seed5+客户端真实动态统计，
  仅普通应用主题 S40）；`js_api_activity` 后候选501 text `account detail is not supported`。
  `$SYS` JS off 空闲无客户端返回56订阅/4 exports固定投影；自 v0.35 JS on 且 `$G` 仍为 baseline5、无API活动时
  返回58订阅/5 exports（+`$JS.API.>` Singleton）固定投影；有客户端活动或JS on非pristine时 `$SYS` 仍501
  （参考200动态内部系统统计）。
  自 v0.32 起支持 `/subsz` 对齐子集：`acc=$G`（JS off）聚合 stats 与 `subs=1` 详情（内部4条固定导入 +
  客户端订阅的 cid/sid/subject/msgs/max/qgroup，过滤/排序/分页），原始基线时支持无 `acc`/`$SYS` 聚合，
  未知 `acc` 全零；客户端活动后 aggregate/`$SYS` 动态、`$SYS`/聚合详情与 JS on 返回 501（未对齐）。
  自 v0.33 起 `/jsz` 支持 JetStream 关闭的 disabled 投影、10 参数固定顺序解码/错误/leader-only 400；
  自 v0.34 起 JetStream 开启且无 stream/API 活动、显式 `--store_dir` 时支持原始空账户 JSInfo 与
  account_details 选项规则；有 stream/API 活动或默认 store_dir 等状态明确 501，其它端点、
  cluster/JS 统计/真实 file stream 健康扫描、leaf/operators 检查、HTTPS 监控、HTTP auth。
- **JetStream（内存子集）**：`ServerConfig.jetstream` 开启后，`State.js_streams` 保存内存 Stream；
  `$JS.API.*` 请求由 `handle_js_api` 同步处理并通过 `publish_internal` 回 reply；
  匹配 Stream subjects 的 PUB/HPUB 由 `js_store_message` 分配 seq、保存 headers，并先做核心路由
  （不生成 503 NoResponders）再回 PubAck。`JsStream` 的 seq 状态与 PURGE 规则见 S13。
  不支持消费者/持久化/复制/流限额执行/Update/List/KV/Object Store/Direct Get 等。
- **Pull Consumer（内存子集）**：每个 `JsStream.consumers` 保存 `JsConsumer`（config、next_seq、
  delivered/ack_floor 序列、pending BTreeMap<stream_seq,consumer_seq>）；`CONSUMER.CREATE/INFO/DELETE`、
  `CONSUMER.MSG.NEXT` 由 `handle_js_api`/`js_consumer_next` 处理；交付时保留原 Stream subject，
  以 `$JS.ACK...` 作为 reply，客户端空载荷/`+ACK` 由 `js_ack` 清除 pending 并推进 ack_floor。
  不支持 push、后台主动 timer 重投递、TERM、filter_subjects 数组、流控/心跳/优先级/持久化。
- **Pull 重投递**：`JsConsumer.pending` 保存 `JsPending{consumer_seq, deliveries, delivered_at,
  redeliver_at}`；`js_consumer_next` 在下一次 MSG.NEXT 时优先选择 `redeliver_at<=now` 或
  `delivered_at+ack_wait<=now` 的 pending 重投递；`js_ack` 处理空/`+ACK` 移除 pending 并推进
  ack_floor，`-NAK` 设 `redeliver_at=now`。无后台主动 timer/push，`max_deliver`/TERM/WPI/
  延迟 NAK/backoff 不在范围。
- **Push Consumer**：带 `deliver_subject` 的 consumer 由 `js_push_deliver` 把
  `seq>=next_seq` 的匹配消息通过 `deliver_js_message` 推到 deliver_subject（保留原 subject、
  生成 ACK reply）；`js_trigger_push_for_subject` 在客户端 SUB deliver_subject 时触发存量推送，
  `js_push_new_messages` 在 `js_store_message` 后推送新消息。push 省略 max_waiting/flow_control，
  不支持 deliver_group/ordered/flow control/heartbeat/push_bound 跟踪、push ack_wait timer。
- **Stream 管理 API**：`STREAM.UPDATE` 合并 config 并保留 state；`STREAM.LIST/NAMES` 按名称排序、
  支持 offset、limit 256/1024，LIST 投影 metadata 仅 `_nats.req.level`；`MSG.DELETE` 移除消息并
  递增 `num_deleted`，保留 first_seq/last_seq；删除后 MSG.GET 返回 404/10037 "no message found"。
  不执行完整通用流限额（仅 max_msgs_per_subject、max_msgs、max_msg_size、max_bytes 与 rollup sub/dedup）、
  不检查 subjects overlap，无 DIRECT.GET/file/Raft。
- **条件 PURGE / next_by_subj**：`STREAM.PURGE` 解析 `seq`（排他上界）、`filter`（subject 通配）、
  `keep`（eligible 保留最后 N 条，可组合）；清理后重算 first_seq/first_ts/last_ts，
  `num_deleted` 由 first..last 范围缺失数推导。`MSG.GET` 的 `next_by_subj` 从 seq（默认0）起找
  第一条 subject 匹配 filter 的消息。仍无保留策略执行、file/Raft 等。
- **DIRECT.GET**：`$JS.API.DIRECT.GET.<stream>[.<subject>]` 在 API JSON 分支之前处理；
  仅 `allow_direct:true` 生效，向 reply inbox 以 HMSG 直接返回消息 data 与
  `Nats-Stream/Nats-Subject/Nats-Sequence/Nats-Time-Stamp` headers；未找到 404 Message Not Found，
  allow_direct 未开启 503 No Responders；支持 seq/last_by_subj/next_by_subj 与 subject 路径；
  自 S25 起成功响应按参考顺序合并原消息用户 headers（用户 headers 在前，再追加
  Nats-Stream/Nats-Subject/Nats-Sequence/Nats-Time-Stamp）；无 batch/mirror direct、
  保留策略执行、file/Raft。KV direct=true 点级读取/墓碑 op 复用此路径。
- **KV 基础**：`js_store_message` 执行 per-subject `max_msgs_per_subject` 与
  `Nats-Rollup: sub`（allow_rollup_hdrs）清理；`publish_client_message` 校验
  `Nats-Expected-Last-Subject-Sequence` 并在不匹配时回 PubAck error 10071
  `wrong last sequence: actual`；KV DEL/PURGE 作为带 headers 的消息存储，
  `MSG.GET last_by_subj` 返回 data+base64 hdrs；metadata required API level 由
  allow_msg_ttl 推导。点级操作；不执行 KV 消息级 TTL/大小限额、无 direct KV/file/Raft；
  keys/history/watch 初始快照见下条。
- **限额与去重**：发布预检 `max_msg_size`（400/10054）与 `discard=new` 满 max_msgs
  （503/10077）；成功存储后按 `max_msgs` 全局移除最旧（discard old）；`Nats-Msg-Id`
  存 `JsStream.dedup`，duplicate_window（默认/0 规范 120s）内重复返回原 seq+duplicate:true；
  `duplicate_window` 0/null/缺省在 create 规范为 120_000_000_000。不执行
  discard_new_per_subject、max_consumers、file/Raft；max_bytes 见下条，max_age 见后条。
- **Consumer 管理**：`CONSUMER.LIST`/`CONSUMER.NAMES` 按名称排序，offset 超过总数钳制到
  total，limit 256/1024；LIST 条目由 `js_consumer_json` 去 type 并仅保留 config.metadata
  req.level；缺失 Stream 回 404/10059 + 空骨架；`deliver_policy=new` 初始化
  next_seq=last_seq+1、delivered/ack_floor stream_seq=last_seq、consumer_seq=0。
  只支持 offset；无过滤/limit 请求字段、无 CONSUMER.PAUSE/RESUME/GET/RESET；
  last_per_subject 仅实现 KV ordered 初始交付子集（见下条）。
- **KV 查询 / ordered consumer 子集**：无名称 `CONSUMER.CREATE.<stream>` 生成 `ephemeral_N`；
  保留 deliver_subject/headers_only/flow_control/idle_heartbeat 等配置；
  `js_push_deliver` 支持 `last_per_subject`（每个精确 subject 取最高 seq）、
  `ack_policy=none`（不插 pending、num_ack_pending0、ack_floor0）、
  headers_only（空 payload 保留原 headers）；ACK reply 最后 token 为当前批次剩余交付数
  （total-index-1），使 nats-py metadata.delta 与历史/扫描终止正确。
  无 heartbeat/flow-control 帧、无 ordered 重置/重连恢复、无 inactive GC；KV 初始快照子集，
  S28 已覆盖初始快照后的持续 watch 更新（复用既有 js_push_new_messages 交付；6s 空闲后仍可交付，
  但未验证更长空闲/心跳保活/重连恢复）。
- **Stream max_age TTL**：`JsMessage.published_at: Instant`；`js_expire_stream` 在 JetStream API
  入口、发布前、consumer next/push 前惰性清理 elapsed>=max_age 的消息；空流 first_seq=last_seq+1、
  first_ts 归零、保留 last_seq/last_ts、无 num_subjects/num_deleted；过期 GET 404/10037；
  新发布 seq 续接 last_seq+1。create 默认 duplicate_window=min(120s,max_age)。无后台 timer、
  KV 消息级 TTL/file/Raft；max_bytes 见下条。
- **STREAM.NAMES subject 发现**：请求同时支持 `offset` 与 `subject`；先按名称排序，再过滤
  Stream（其 subjects 任一 pattern 满足 `subject_matches_filter(请求subject, pattern)`）；
  total 为过滤后数量、limit1024、offset 钳制到 total；空结果 `streams: null`（不是 []）；
  未知字段（如 limit）400/10025 错误骨架 streams null。nats.py `find_stream_name_by_subject`
  与无 stream 的 `js.subscribe` 复用此路径；STREAM.LIST 不参与 subject 过滤。
- **State.bytes / max_bytes**：`js_record_size = subject.len + headers.len(原始完整块) + payload.len + 16`；
  `js_state.bytes` 精确求和；`js_store_message` 在插入后按 max_msgs 与 max_bytes 移除最旧直到满足上限，
  单条超限 discard old 会被立即淘汰，空流 first_seq=last+1/first_ts=None；`publish_client_message`
  对 discard=new 预检 `当前 bytes + 新记录大小 > max_bytes` → 503/10077 `maximum bytes exceeded` seq0。
  仍不执行 per-subject bytes/file 磁盘占用/副本大小/复制压缩等高级语义。
- **KV 持续 watch**：watchall/watch 初始快照后，新 put/delete 通过既有 `js_push_new_messages` →
  `js_push_deliver` 实时推送到 deliver_subject；空初始快照在 pending0 时产生 None 标记；
  6s 空闲后写入仍交付（nats-py 2.17）；watch('a') 初始最新值后产生 None 完成标记，再 delete 收到
  live DEL。服务端不发送心跳/flow-control 帧，不实现 ordered reset/重连恢复/inactive GC。
- **`/healthz` 查询语义**：布尔键按 js-enabled、js-enabled-only、js-server-only、js-meta-only、
  leaf-remotes-connected、operators-valid、details 顺序解析，非法值 400 text/plain Go 风格文案；
  stream 无 account / consumer 无 stream →400 JSON BAD_REQUEST（details 改 errors 数组）；
  JS 开启时 account 非 `$G` →404 ACCOUNT，account=`$G` 且 stream 非空 →404 STREAM（仅验证内存
  stream：参考 store_dir 扫描不把内存 stream 视为落盘，候选同样不读取内存 state），details 决定
  `{status,error}` 还是 `{status,errors[{type,...}]}`；JS 关闭时跳过这些 JS 检查返回 ok。
- **`no_auth_user`**：`ServerConfig.no_auth_user: Option<String>`（顶层配置；空串忽略）；
  `apply_config_text` 末尾校验 users 非空且存在同名用户（错误文案同上游）；`authenticate` 仅当
  username/password/token 全空时按逆序 users 查找 named user 并返回其 permissions；
  显式错误凭据不回退；INFO `auth_required` 在 no_auth_user 非空时省略（varz 仍 true）。
  仅 users 子集；不覆盖 nkeys/JWT/operator/多账户、websocket/mqtt/leaf/account 级覆盖。

- v0.56 S53：Progress ACK `+WPI`刷新delivered_at/redeliver_at不增delivery；普通ACK后ack_floor按active pending最小seq连续前缀计算，不越过缺口。

- v0.57 S54：js_ack接受官方TERM `+TERM`为终结ACK，移除pending并按连续前缀推进floor，不重投。

- v0.58 S55：js_ack外层接收reply；所有ACK状态处理后向非空reply inbox回空确认，支持官方Double ACK wait-for-response。

- v0.59 S56：Double delayed NAK确认+到期重投，验证reply wrapper兼容NAK与延迟调度，无新增服务端算法。

- v0.60 S57：Double Progress ACK确认+续期，v0.58 reply wrapper与v0.56 Progress处理保持，无新增服务端算法。

- v0.61 S58：Double TERM ACK确认+终结，验证v0.58 reply wrapper与v0.57 TERM贯通，无新增服务端算法。

- v0.62 S59：实现consumer max_ack_pending对新交付的限流（active非exhausted pending计数，重投不占新槽），默认1000。

- v0.63 S60：consumer显式max_ack_pending=0归一默认1000，避免限流误算0槽；正数上限与exhausted不占槽保持。

- v0.64 S61：max_ack_pending=1满槽时已有pending到期重投不占新slot仍允许；仅new_messages受限。

- v0.65 S62：max_ack_pending=2多槽批量/满槽阻塞第三新交付/ACK释放一槽交付第三/乱序ACK floor gap，验证v0.62限流与连续floor组合。

- v0.67 S63：redelivery不再回退delivered_stream_seq（取max）；JsPending.first_consumer_seq跟踪首次未ACK序号用于连续consumer floor，不再用最新重投seq越过历史gap。

- v0.68 S64：确认释放槽后同批先redelivery旧pending再new交付，first_consumer_seq/连续floor与delivered stream max组合保持。

- v0.69 S65：max_ack_pending active统计移至本轮exhausted标记后实时计算，耗尽首交max_deliver1消息可同pull释放槽并交付下一条。

- v0.70 S66：两个max_deliver=1 pending同时到期exhausted，同pull释放两个max_ack_pending槽并交付third，验证v0.69实时统计多槽释放。

- v0.71 S67：两pending重投一轮后达max_deliver2耗尽释放两槽；delivered stream max/first-consumer seq/实时active统计组合通过官方客户端验证。

- v0.72 S68：max_deliver2 max_ack_pending1单槽下第一次重投允许、第二次到期耗尽释放槽交付world，验证组合。

- v0.73 S69：显式max_deliver=0归一unlimited后，max_ack_pending=1满槽时到期已有pending正常重投；验证v0.54归一与v0.62满槽重投组合。

- v0.74 S70：max_deliver0归一unlimited+max_ack_pending1满槽，连续两次到期重投同消息，唯一消息redelivered保持1。

- v0.75 S71：typed push consumer订阅deliver subject时JsConsumer.push_bound=true，监控consumer_detail仅在已绑定时输出push_bound:true；基础已有/新增push交付与官方ACK验证。

- v0.76 S72：typed push立即NAK触发js_push_deliver；push路径支持due/立即redeliver_at pending重投优先、consumer_seq递增、stream_seq取max、pending计数更新；ACK后floor正确。

- v0.77 S73：push新消息交付按max_ack_pending-active截断不推进next_seq；普通/耗尽ACK释放push槽后触发继续交付等待新消息。

- v0.78 S74：push max_ack_pending=2静态两消息并发两槽、逐条ACK和third新交付参考一致。

- v0.79 S75：push max_ack_pending=2满槽阻止third、下一发布保留next_seq；ACK hello释放槽后交付third，floor gap按first seq正确。

- v0.80：max_deliver显式0或小于-1的非pedantic值统一归一-1 unlimited；原生回归扩展覆盖-1/-2/-3。

- v0.81：max_ack_pending显式<-1非pedantic归一-1，保留-1；原生回归扩展。

- v0.82：AckNone下max_ack_pending缺省/显式0保持0；仅explicit等非AckNone缺省1000。

- v0.83：js_max_ack_pending_slots统一pull/push槽上限；max_ack_pending=-1映射unlimited，不再误回退1000。

- v0.84：pull max_waiting<0归一0后缺省512，正数保持；push移除max_waiting；新增原生回归。

- v0.85 S76：JetStream 启用时启动可取消的 push maintenance 任务；本地兴趣存在且 push pending 到期（ack_wait 或显式 delayed NAK）时由 10ms ticker 主动调用 js_push_deliver；到期达到 max_deliver 标记 exhausted 并实时释放 ACK 槽；官方 async-nats typed push S76 验证两条自动重投/监控计数/ACK/后续新消息。

- v0.86 S77/S78：S77 验证 max_deliver=1 两条未 ACK 到期不重投、监控 ackpending/pending归零且 ACK 前 floor 仍0/0、新消息 third ACK 后 floor3/3；S78 验证 ack_wait5s 下 delayed NAK 300ms 由后台 timer 单条重投 hello、ACK 后 floor3/2、第三条4/3；提取 js_recompute_ack_floor 纯重构。

- v0.87 S79/S80：新增 `js_select_starting_sequence` 实现 `by_start_sequence`/`by_start_time`、all/last/new start 冲突校验、last按filter取最大序列、初始 delivered/ack_floor 为起始序列-1；time crate启用parsing；官方typed pull S79 从第3条起、typed push S80 按RFC3339起始时间从第2条起，事件逐对象一致。

- v0.88 S81：`deliver_js_message` 队列组从固定 first 改为随机起点+失败回退，修复 deliver_group 两成员时流量集中到最低订阅id；官方 typed push 两成员32条新消息每条恰一次且两成员均收到至少一条；wait_push_bound 同步绑定状态；3事件参考一致。

- v0.89 S82：`js_refresh_push_bindings` 按本地订阅兴趣更新 push_bound，挂接 remove_sub/clear_client_subs；官方 typed push 订阅绑定→退订解除→重绑定交付/ACK，5事件参考一致。

- v0.90 S83：`js_delivery_parts` 实现 headers_only 的 Nats-Msg-Size 头与空 payload，push/pull 共用；原生 KV headers_only 回归改期待 HMSG；官方 typed push S83 用户 headers/大小头/空 payload/ACK 状态通过，3事件参考一致；新增1.0就绪评估（未就绪，门禁后置）。

- v0.91 S84：`JsConsumer.skip_list/skip_resume` 与 `JsStartingSelection` 实现 last_per_subject 初始每subject末条快照，pull/push共享候选逻辑并保留后续所有新消息；官方S84通过；S41测试新增外部cid按首现顺序规范映射为6,7,…，解决参考内部cid5/6漂移的偶发失败。

- v0.92 S85：pull/push按现存消息计算 `effective_skip_list`，剪除已删除快照项并在清空时恢复普通 next_seq 分支；官方S85删除seq5后交付b2/a4/c1，新发a5直接交付不重复。

- v0.93 S86：新增js_pull_waiters与维护tick的等待服务/过期清理；fetch no_wait+expires登记等待，发布后唤醒交付，空等待到期返回408结束；官方S86通过。

- v0.94 S87：waiting_count动态num_waiting，batch(no_wait=false)跨发布部分填充保留waiter，fetch(no_wait=true)排空可用消息后partial结束；8事件官方S87通过。

- v0.95 S88：读取归一max_waiting，队列满时回409且不登记/不增waiting_count；官方max_waiting=1第二并发fetch拒绝、第一waiter仍交付，4事件通过。

- v0.96 S89：remove_sub/clear_client_subs后按reply兴趣清理孤儿waiter并递减waiting_count；官方独立等待连接断开后2s内num_waiting 1→0，无交付变化，3事件通过。

- v0.97 S90：waiter新增idle_heartbeat/next_heartbeat，服务后重置，维护tick到点发送100 Idle Heartbeat及pending头；官方200ms心跳使等待batch跨过400ms MissingHeartbeat门限，3事件通过。

- v0.98 S91：max_waiting溢出时若idle_heartbeat非0静默不回复/不登记，保持原waiter；官方带heartbeat第二请求250ms仍Pending不立即409，4事件通过。

- v0.99 S92：新增last_per_subject max_age=500ms官方TTL到期差分；有效skip-list剪除过期项、后续a4/c1/a5无重复，4事件通过（复用既有逻辑，无服务端改动）。

- v0.100：pull waiting 408头补Nats-Pending-Messages/Nats-Pending-Bytes；纯函数单元测试+既有S86回归；版本0.100不是1.0。

- v0.101 S93：last_per_subject快照在max_ack_pending=1下逐项交付/ACK释放/floor推进，快照后同subject更新逐条交付；6事件通过（无服务端改动）。

- v0.102 S94：实现filter_subjects数组多过滤并启用async-nats server_2_10；consumer_limits:null归一{}；官方S94 pull多过滤3事件通过。

- v0.103 S95：typed push filter_subjects多过滤官方验证，仅投递匹配并ACK全部；2事件通过（无服务端改动）。

- v0.104 S96：解析action=update，基础更新ack_wait/max_deliver/max_ack_pending/headers_only；官方更新ack_wait30s→300ms后pending重投/ACK/floor4事件通过。

- v0.105 S97：官方update max_ack_pending1→2解除槽限制交付第二条，无需ACK旧pending；ACK后第三条；4事件通过（无服务端改动）。

- v0.106 S98：js_apply_consumer_update动态替换filter列表；官方filter orders.a→orders.b重新计入b1历史pending并交付b1/b2，4事件通过。

- v0.107 S99：官方max_deliver1→2在ack_wait到期耗尽前更新允许后续重投/ACK/floor，4事件通过；已耗尽后不复活为已确认边界。

- v0.108 S100：update拒绝不可变deliver_policy变更并返回错误，consumer保持可用；监控API total/errors匹配；3事件通过。

- v0.109 S101：update headers_only false→true后pull得到空payload/Nats-Msg-Size:5，ACK/floor3事件通过（无服务端改动）。

- v0.110 S102：扩展不可变校验并官方验证max_waiting更新被拒、API errors+1、consumer仍可用；3事件通过。

- v0.111 S103：js_apply_consumer_update支持description；官方before→after后Info直接断言after，监控API2→3→4，3事件通过。

- v0.112 S104：js_apply_consumer_update支持metadata；env before→after后Info直接断言after，API2→3→4，3事件通过。

- v0.113 S105：push ack_wait30s→300ms后活跃重投成功/ACK/floor，4事件通过（无服务端改动）。

- v0.114 S106：push deliver_subject旧→新inbox并写回push_bound；已有订阅交付/ACK，3事件通过。

- v0.115 S107：更新后目标inbox尚无interest不绑定；随后subscribe后push_bound true并交付/ACK，4事件通过（无服务端改动）。

- v0.116 S108：修复update后push不refill；max_ack_pending1→2立即第二投，ACK后第三投，5事件通过。

- v0.117 S109：update仅max_ack_pending/deliver_subject变化唤醒；新消息仅唤醒匹配filter的push消费者；新b2信号后交付历史b1+新b2，7事件通过。

- v0.118 S110：旧deliver路径有interest拒绝替换；解除后forceExpirePending并新路径立即重投，4事件通过。

- v0.119 S111/S112：reserved target拒绝10112且原路径仍可用；pull→push模式切换拒绝10003且pull仍可用，共7事件通过。

- v0.120 S113：push→pull模式切换拒绝10003且原push仍可用，4事件通过（无新增服务端逻辑）。

- v0.121 S114：forceExpirePending对max_deliver已达pending标exhausted，不重投/ackpending降0，ACK后floor保持，3事件通过。

- v0.122 S115：forceExpirePending立即到期delayed NAK scheduled pending并新路径重投，3事件通过。

- v0.123 S116：push max_ack_pending 2→1保留2个in-flight，两ACK后补投third，5事件通过（无新增服务端逻辑）。

- v0.124 S117/S118：pull max_bytes限额、跨wake等待累计、oversize409与pending头，4事件通过。

- v0.125 S119：timeout pending字节与idle heartbeat last-seq头真实修复，2事件通过。

- v0.126 S120：显式pull max_request batch/bytes/expires上限与精确409描述，4事件通过。

- v0.127 S121：部分交付后idle heartbeat last-sequence2/2与剩余batch继续，4事件通过（无新增服务端逻辑）。

- v0.128 S122：CONSUMER.UPDATE max_request_batch/max_bytes/max_expires新值立即生效，5事件通过。

- v0.129 S123：CONSUMER.UPDATE省略/零值清零旧max_request限制并新更大请求合法，2事件通过（无新增服务端逻辑）。

- v0.130 S124：CONSUMER.UPDATE清除headers_only/description/metadata用户值，3事件通过。

- v0.131 S125：pull filter_subjects数组[orders.a]→[orders.b,orders.c]更新与历史pending重算，3事件通过（无新增服务端逻辑）。
