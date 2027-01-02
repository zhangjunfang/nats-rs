# nats-server v2.15.4 → nats-rs 完整 1:1 执行规划

状态：执行规划；目标未改变、仍未达到 1.0。用户已选择继续完整 1:1，不接受缩小发布范围。

## 已验证基线（v0.595.0）

- Rust 测试 **641** 通过；参考差分 **475** 测试 / **1121** normalized events；官方 async-nats harness **472** 个，S40–S325、S47–S232（另含 3 个 raw/进程 harness）。当前约束：仅当前实体机原生Windows验证，不含WSL/Kiri。
- **v0.517.1 测试稳定性补丁（S66）**：S66 connz 关闭记录场景在关闭 alice 前显式 `alice_main/_alice_extra/_alice_queue.unsubscribe().await` 并 `alice.flush().await`，避免 UNSUB 与 close 竞态导致 closed 记录 `s66-alice` 的 `subscriptions` 偶发 3 与官方 0 的差异（v0.517.0 main run 52817062835 失败、tag run 52817072294 成功）；生产代码、事件内容与计数（561/397/1043、154 场景/770 图）不变；S66 定向连续 5 次通过；证据 `artifacts/verification/v0.517.1/native-windows/`。
- **v0.508.1 测试稳定性补丁（S79）**：S79 场景原以 drop(sub_b) 尽力 UNSUB 后立即关闭 client_b，closed 记录中 s79-b 的 subscriptions 出现 0/null 与 1/["s79.b"] 差异（v0.508.0 main run 52745450495 失败，tag run 52745462431 成功）；改为显式 `sub_b.unsubscribe().await` + `client_b.flush().await` 再关闭；生产代码、事件内容与计数（551/387/1033、145 场景/725 图）不变，S79 定向连续 3 次通过。
- **v0.506.1 测试稳定性补丁（S137）**：`tests/websocket.rs` 新增 `s137_wait_ok_settled`，在记录 S137 `ok_info` 前以 10s 预算/20ms 间隔轮询 CONSUMER.INFO 直到最终状态；v0.506.0 tag run 52731448650 的 `pull_request_limits_match_reference_nats_server` 失败中 reference `ok_info` 为 `ack_floor=0/num_ack_pending=2/delivered=2`，候选已 `ack_floor=2/num_ack_pending=0`；main run 52731440947 成功；生产代码、事件内容与计数（549/385/1031、143 场景/715 图）不变。
- **v0.505.2 测试稳定性补丁（S133/rate-limit）**：在 v0.505.1 的 S133 PBO 轮询修复基础上，将 lib 测试 `rate_limit_reserved_message_is_persisted_for_restart` 的首次交付等待由 8s 扩大到 30s、持久化轮询窗口由 10s 扩大到 30s；v0.505.1 tag run 52721970888 失败于 `rate reservation was not persisted within 10s`，main run 52721957981 成功；生产代码、事件内容与计数（547/384/1030、142 场景/710 图）不变。
- **v0.505.1 测试稳定性补丁（S133）**：`tests/websocket.rs` 新增 `s133_wait_pbo_settled`，在记录 `final_pbo` 前有限轮询 CONSUMER.INFO（10s、20ms）直到 `delivered_stream_seq=1`/`delivered_consumer_seq=5`/`ack_floor_stream_seq=1`/`ack_floor_consumer_seq=5`/`num_pending=0`/`num_ack_pending=0`/`num_redelivered=0`；v0.505.0 docs main run 52717146152 的 S133 失败中官方 reference 仍为 `ack_floor=0/num_ack_pending=1`，候选已 `ack_floor=5/0`，属于快照竞态；生产代码、事件内容与计数（547/384/1030、142 场景/710 图）不变，S133 定向连续 2 次通过。
- **v0.500.1 测试稳定性补丁**：connect_with_timeout（参考/候选进程启动或重启后的 TCP 端口就绪等待）由 8s 扩大到 30s，覆盖文件存储重启在负载较高的 Windows runner 上恢复较慢的情况（v0.500.0 main run 52679104649 的 S223 失败 port 49397 did not become ready: connection timed out）；生产代码、事件内容与计数（541/379/1025、137 场景/685 图）不变。
- v0.446.1 仅修正 S81 官方差分测试对运行时 `/varz.cpu` 的精确比较，改为 `cpu_is_number` 类型比较；生产代码、事件内容与计数不变。
- 官方 reference 固定 nats-server v2.15.4 Windows 原生 exe，SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`。
- 原生 Windows 干净证据在 `artifacts/verification/v0.595.0/`（使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s248-runtime`；无 WSL/Kiri）。
- **v0.483.1 测试稳定性补丁（S120/S110）**：S120 初始消息发布间增加 100ms 间隔，保证 Windows 时间戳严格递增；S110 stream_info 测试等待官方 JetStream publish ack 后再 delete seq2；生产代码、事件内容与计数不变；v0.483.0 tag CI 失败原因即这两处托管 runner 时序。
- **v0.462.1 测试稳定性补丁（S43）**：`run_s43_suite` 在两次 `raw.ack` 后调用 `wait_s43_ack_state` 轮询 `/jsz?consumers=1`，等待 `ack_floor` 1/1 与 2/2、`num_ack_pending=0`、`num_pending` 1/0 后再记录正式 observed event，消除 ACK 处理与 `/jsz` 快照竞态；生产代码/事件/计数不变，S43 定向官方差分连续 10 次通过。
- **v0.458.1 测试稳定性补丁（S65）**：`closed_connz_raw_ring2` 读取 PONG 后 `shutdown()` 写半部发送 FIN、读取至服务端 EOF 后再 drop，避免 Windows 在未读接收数据时产生 RST 造成的关闭原因抖动；生产代码/事件/计数不变，S65 定向官方差分连续 10 次通过。
- **v0.454.1 测试稳定性补丁（S65）**：ring-2 改用原始 TCP 客户端显式 CONNECT/SUB/PUB/PING、读取 MSG/PONG 后直接关闭且不发送 UNSUB，消除 async-nats `Subscriber::drop` 的 UNSUB/关闭竞争；生产代码、事件与计数不变（492/331/967、89 场景/445 图）。
- v0.448.1 仅修复 S60 allow_responses max_two 差分的固定 inbox 订阅时序（生产代码、事件数量与计数不变）。
- v0.440.1 仅扩大 S65/monitor 差分等待窗口（10s→30s）并改进 CI 失败注解提取，生产代码、测试事件与计数不变；用于修复托管 Windows runner 上 S65 既有测试偶发超时。
- v0.413.1 仅修复 v0.413.0 托管 CI 暴露的既有 background push 持久化测试竞态（ack_wait 250ms→2s，快照轮询上限 10s→15s），生产代码不变；能力边界与 S48 里程碑相同。

- v0.435.1 仅扩大既有 `allow_responses_permissions_match_reference_nats_server` 差分的 request_timeout、订阅/发布违规事件和观察等待窗口，事件内容与生产代码不变，用于消除托管 runner 时序抖动；能力边界与 S70 相同。

### 里程碑（S232，JetStream source 流的初始追赶与实时复制）

- **目标**：实现简单 source 流的初始回填与后续实时复制（目标流连续本地序号、时间=now、Nats-Stream-Source 头与 sources[].seq）。
- **修复**：`JsStream` 新增 `source_seq`；新增 `js_go_hash8`（Go getHash 8 字符 base62 sha256）、`js_source_output_subject`（filter/transform 匹配）、`js_source_header_value`/`js_source_storage_headers`（移除旧 Source/Expected/Batch 后追加头）、`js_source_store_message`（本地 seq、time=now、source_seq、limits 与首末重算）、`js_source_backfill`（CREATE 初始追赶）与 `js_propagate_sources`（js_store_message 后实时复制并唤醒消费者）；source 状态输出 `seq`。
- **验证**：新增 websocket `stream_source_runtime_backfill_and_live_copy_match_reference_nats_server`（S232，1 normalized event，7 个事件键）：origin 先发布 2 条后创建 source 流，验证回填 messages=2/sources[0].seq=2；再发布 2 条验证 messages=4/sources[0].seq=4；读取 4 条消息比较 subject/payload/X-Keep 与 Nats-Stream-Source 头字段（动态 ident 归一化为存在/长度）；修复前 3 个事件差异，回退 v0.594.0 源码重现；78 项 `stream_` 与 clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory、同账户单 source、无 external/consumer/filter/transform/opt_start、默认 strict；仅初始回填+后续实时复制。未实现内部 source consumer 可见性、source lag 运行期推进、source active 心跳刷新、文件恢复 source 运行期、多 source/同名多过滤、source filter/transform/opt_start 行为差分、durable consumer source、external/跨账户、多层 source/mirror 链；目标流 republish/rollup/schedules/TTL/msg-id 去重与 Nats-Expected-*/Nats-Batch-* 头未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S231，JetStream mirror active 的运行期心跳刷新）

- **目标**：修正 mirror 顶层状态 `active`，使其在内部 consumer setup、消息到达与 1 秒空闲心跳时刷新，而不是按流创建时间持续增长。
- **修复**：`JsStream` 新增 `mirror_last_active`/`mirror_activity_origin`；CREATE 完成非 external mirror 回填后设置两者；`js_propagate_mirrors` 成功复制后更新 `mirror_last_active`；`js_mirror_active_ns` 返回 `min(距 last 纳秒, 距 origin 纳秒 % 1s)`，缺失为 -1；sources 的 active 保持创建时间近似。
- **验证**：新增 websocket `stream_mirror_active_resets_on_message_matches_reference_nats_server`（S231，1 normalized event，6 个事件键）：空闲 1.3s、发布一条消息后、再空闲 1.2s 三时点 active 均 <1s；参考约 174ms/0.5ms/216ms，修复前候选约 1.3s/1.3s+/2.5s；修复前 3 个事件差异，回退 v0.593.0 源码重现；77 项 `stream_` 与 clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory、同账户非 external mirror、默认 strict；未覆盖亚秒级心跳相位、心跳停滞/重试、多条消息、source active 运行期、file 加载 mirror active 恢复、mirror direct、alternates、external、file/集群/重启；mirror 目标流 republish/rollup/schedules/TTL/msg-id 去重与 Nats-Expected-*/Nats-Batch-* 头未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S230，JetStream mirror 的 opt_start、多 transform 与 origin 删除空洞）

- **目标**：验证 mirror 的 opt_start_seq、opt_start_time、多个 subject_transforms、origin 删除空洞与后续实时复制；无生产源码改动。
- **核对**：S229 的 `js_mirror_backfill` 与 `js_propagate_mirrors` 已按 origin 序号存储、按 opt_start 跳过起点、按 transform 源过滤并变换、允许删除/过滤空洞并实时复制后续消息。
- **验证**：新增 websocket `stream_mirror_opt_start_transforms_deleted_gaps_match_reference_nats_server`（S230，1 normalized event，10 个事件键）：origin 发布 seq1..5 后删除 seq2；S230S opt_start_seq=3、S230T 两个非重叠 transform、S230U opt_start_time=seq3 时间；再发布 seq6；最终三者 messages=4、last_seq=6，S230T 仅 seq1/3/5/6 匹配变换；动态 opt_start_time 归一化为存在布尔后零差异；76 项 `stream_` 通过。
- **边界**：仅单机、单账户 `$G`、memory、同账户非 external mirror、默认 strict；未覆盖 opt_start 越界/时间精度边界、复杂 transform 映射、重叠 transform、max_msgs_per_subject/max_bytes、多个删除/尾部删除、已镜像消息的 origin 删除、sources 运行期、内部 mirror consumer 可见性、mirror interest retention、mirror direct、alternates、external、file/集群/重启；mirror 目标流 republish/rollup/schedules/TTL/msg-id 去重与 Nats-Expected-*/Nats-Batch-* 头未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S229，JetStream mirror 的 filter、subject_transforms、limits 与链式复制）

- **目标**：修正 mirror 序号（对齐 origin 序列并保留过滤空洞）、transform 源作为消费者过滤、limits 淘汰与链式 mirror 语义，并用参考差分验证。
- **修复**：`js_mirror_backfill` 以 origin `message.seq` 存储、transform 非空须匹配、limits 修剪后从剩余消息重算首末；`js_mirror_copy_message` 新增 `origin_seq`，忽略过期序号、transform 无匹配返回 None、以 origin 序号存储并更新 `next_seq`；`js_propagate_mirrors`/`JsMirrorQueueItem` 携带 `seq`，`js_store_message` 传入自身序号。
- **验证**：新增 websocket `stream_mirror_filter_transform_limits_and_chain_match_reference_nats_server`（S229，1 normalized event，11 个事件键）：filter mirror 4 条（seq1/3/5/6）、transform mirror 仅 seq4 为 s229t.out、max_msgs=2 保留 seq5/6、C1/C2 各 6 条（先回填后实时）；修复前 3 个事件差异，回退 v0.591.0 源码重现；75 项 `stream_` 与 clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory、同账户非 external mirror 的单级 filter/单 transform/max_msgs/两级链式、默认 strict；未覆盖 opt_start_seq/time、多 transform、max_msgs_per_subject/max_bytes 独立差分、origin 删除空洞、sources 运行期、内部 mirror consumer 可见性、mirror interest retention、mirror direct、alternates、external、file/集群/重启；mirror 目标流 republish/rollup/schedules/TTL/msg-id 去重与 Nats-Expected-*/Nats-Batch-* 头未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S228，JetStream mirror 后续发布的实时复制）

- **目标**：mirror 已存在后向 origin 发布的新消息，按上游持续运行的内部 mirror consumer 语义实时复制到 mirror 并唤醒 mirror 消费者。
- **修复**：抽取 `js_trim_stream_limits`；新增 `js_mirror_copy_message`（非 external mirror 校验、filter/transform、本地 seq、复制 data/headers/time、limits 修剪与 first/last 重算）与 `js_propagate_mirrors`（队列+visited、唤醒 mirror 消费者、目标入队支持链式 mirror）；`js_store_message` 成功存储后调用传播再返回。
- **验证**：新增 websocket `stream_mirror_live_copy_matches_reference_nats_server`（S228，1 normalized event，6 个事件键）：先建 origin S228O 与 mirror S228M，再发布 3 条（含 X-Keep），轮询 messages=3 并比较 MSG.GET 内容；修复前 2 个事件差异，回退 v0.590.0 源码重现；74 项 `stream_` 与 clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory、同账户非 external mirror 的后续发布实时复制、默认 strict；未实现 source 运行期溯源、内部 mirror consumer 可见性、mirror 流 interest retention、mirror direct、alternates、external、file/集群/重启；链式 mirror、filter/transform/limits 行为未独立差分；mirror 目标流 republish/rollup/schedules/TTL/msg-id 去重未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S227，JetStream mirror 流创建时的初始追赶）

- **目标**：origin 已有消息后创建 mirror 流时，补齐创建期初始追赶（上游内部 mirror consumer 默认 DeliverAll/opt_start 投递既有消息）。
- **修复**：新增 `js_mirror_backfill`，在 STREAM.CREATE 构造 `JsStream` 后、响应前，对 config.mirror 无 external 且 origin 存在的流遍历既有消息，应用 opt_start_seq/time、filter_subject、subject_transforms，复制 subject/data/headers/time 并分配本地连续 seq，支持基础 max_msgs_per_subject/max_msgs/max_bytes 淘汰与 state 重算。
- **验证**：新增 websocket `stream_mirror_initial_backfill_matches_reference_nats_server`（S227，1 normalized event，6 个事件键）：origin 发布 3 条（含 X-Keep）后创建 memory mirror，轮询 INFO messages=3，比较 state/mirror 顶层对象与 MSG.GET seq1..3 的 subject/data/hdrs；修复前 2 个事件差异，回退 v0.589.0 源码重现；73 项 `stream_` 与 clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory、同账户且无 external 的 mirror 初始追赶、默认 strict；未实现后续发布实时 mirror 复制、source 初始追赶/运行期溯源、内部 mirror consumer 可见性、消费者 flow control/retry、mirror direct、alternates、file/集群/重启；opt_start/filter/transform/limits 行为未做独立差分；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S226，JetStream mirror/sources 顶层运行时状态投影）

- **目标**：对齐上游 `StreamInfo` 的顶层 `mirror`/`sources` 状态字段，覆盖 STREAM.CREATE/INFO/UPDATE/LIST。
- **修复**：`js_stream_info` 在 mirror 为对象时附加 `mirror`、在 sources 非空时附加 `sources`；新增 `js_stream_source_status`/`js_stream_source_active_ns`/`js_stream_source_external`，输出 name、lag=0、active、可选 filter_subject、subject_transforms、external。普通流省略字段，CREATE 的 `include_created=false` 路径同样附加。
- **验证**：新增 websocket `stream_source_status_matches_reference_nats_server`（S226，1 normalized event，14 个事件键）：无消息初始状态；mirror（filter）、source（filter）、source（transform）的 CREATE/INFO/UPDATE/LIST 顶层状态；修复前 12 个事件差异，回退 v0.588.0 源码重现；72 项 `stream_` 与 clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory、无消息配置型流、默认 strict；运行期 mirror/source 复制与溯源、lag 推进、seq、error 状态、external 实际转发、多 source 顺序、file/集群/重启未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S225，JetStream 限速消费者 burst 的 MaxPayload 回退）

- **缺口**：上游 setRateLimit burst 顺序为 stream MaxMsgSize>0 → 账户 mpay>0 → 服务器 MaxPayload → MAX_PAYLOAD_SIZE；候选消费者创建、rate_limit 更新、STREAM.UPDATE max_msg_size 刷新三处都硬编码 1MiB 回退，忽略 max_payload。
- **实现**：新增 js_consumer_rate_burst(max_msg_size, max_payload)，三处统一调用并传入 shared.config.max_payload。
- **验证**：新增 websocket `stream_update_max_msg_size_max_payload_fallback_matches_reference_nats_server`（S225，1 normalized event，10 个事件键）：max_payload=512；A UPDATE 省略 max_msg_size 回退 512 后 2 秒窗口 9 条（修复前 1MiB 放行 10 条）；B 显式 max_msg_size=1000 优先 10 条；修复前 1 个事件差异（a_fetch_count），回退 v0.587.0 源码重现；71 项 stream_（含 S155–S170、S201–S224）与 clippy 通过；全量 634、参考 468/1114（official 465 + raw3）、225 场景/1125 图。
- **边界**：仅单机、单账户 `$G`、memory 配置/发布/暂停 push 消费者 API、默认 strict；账户 mpay、MaxPayload<=0 兜底、rate_limit=0、多消费者、消费者创建/更新回退独立差分、file、集群/重启、typed async-nats/leaf/gateway 未覆盖，不代表 1.0。
### 里程碑（S224，JetStream STREAM.UPDATE max_msg_size 与限速消费者 burst）

- **缺口**：上游 updateWithAdvisory 在 cfg.MaxMsgSize != ocfg.MaxMsgSize 时遍历消费者调用 setRateLimit，rate_limit_bps>0 时重算 burst 并原地 SetBurstAt 保留 tokens；候选只在消费者创建或 rate_limit 更新时设置 burst。
- **实现**：UPDATE 提交前比较旧/新 max_msg_size 并计算 new_rate_burst（>0 否则 1MiB）；取得可变 stream 后遍历 consumers，仅 rate_limit_bps>0；tokens 未初始化则先设为旧 burst 并刷新 last_refill，再写入新 burst，已有 tokens/rate_bps 保留。
- **验证**：新增 websocket `stream_update_max_msg_size_rate_burst_matches_reference_nats_server`（S224，1 normalized event，20 个事件键）：A 1000→100 降 burst 窗口 1 条（候选旧 burst 6 条）；B 100→1000 保留 tokens 仍 1 条；修复前 1 个事件差异（a_fetch_count），回退 v0.586.0 源码重现；70 项 stream_（含 S155–S170、S201–S223）与 clippy 通过；全量 633、参考 467/1113（official 464 + raw3）、224 场景/1120 图。
- **边界**：仅单机、单账户 `$G`、memory 配置/发布/暂停 push 消费者 API、默认 strict；rate_limit=0、多消费者、长期补充速率、账户 MaxPayload 回退、file、集群/重启、typed async-nats/leaf/gateway 未覆盖，不代表 1.0。
### 里程碑（S223，JetStream STREAM.UPDATE 切到 interest 后的消费者 ACK floor 清理）

- **缺口**：有消费者时上游不执行 S222 的无消费者 Compact，而是更新 consumer retention 并调用 checkStateForInterestStream，按 ACK floor/delivered/pending/filter 同步兴趣状态并移除已满足条件的历史消息；pending/未 ACK 保留。候选此前只在后续 ACK 路径清理。
- **实现**：将原 interest 清理逻辑抽取为 js_prune_interest_messages(stream)，复用 ack_floor/delivered/pending/filter 判定并重算 first_seq/first_ts；原 ACK 路径继续调用；UPDATE 在 S222 compact_interest_messages 之后、未执行无消费者 Compact 且 retention_changed_to_interest 时调用。
- **验证**：新增 websocket `stream_update_interest_ack_floor_matches_reference_nats_server`（S223，1 normalized event，26 个事件键）：limits 流发布 3 条、ACK seq1 后切 interest → messages=2、first_seq=2、last_seq=3；无 ACK 保持 3；pending 未 ACK 保持 3；修复前 2 个事件差异（UPDATE 响应与 INFO），回退 v0.585.0 源码重现；69 项 stream_（含 S155–S170、S201–S222）与 clippy 通过；全量 632、参考 466/1112（official 463 + raw3）、223 场景/1115 图。
- **边界**：仅单机、单账户 `$G`、memory 配置/发布/单消费者 API、默认 strict；多消费者组合并集、workqueue、完整重投递/ack 重试状态、file、集群/重启、typed async-nats/leaf/gateway 未覆盖，不代表 1.0。
### 里程碑（S222，JetStream STREAM.UPDATE retention 切换与无消费者清空）

- **缺口**：上游 updateWithAdvisory 在新 retention=interest、无消费者且 state.Msgs>0 时执行 store.Compact(lastSeq+1)，清空消息、FirstSeq=LastSeq+1、FirstTime 零并保留 LastSeq；有消费者或切回 limits 不清理。候选此前只保存 retention 配置，state 不变。
- **实现**：retention 解析处计算拥有布尔 retention_changed_to_interest；UPDATE 全部校验及资源限额后判断 consumers.is_empty() && !messages.is_empty()；取得可变 stream 后 messages.clear、first_seq=last_seq+1、first_ts=None，保持 last_seq/last_ts，再写入 config。
- **验证**：新增 websocket `stream_update_retention_transition_matches_reference_nats_server`（S222，1 normalized event，20 个事件键）：limits→interest 无消费者发布 2 条后清空为 messages=0、first_seq=3、last_seq=2、FirstTime 零；有 durable consumer 与 interest→limits 均保留消息；修复前 2 个事件差异（UPDATE 响应与 INFO），回退 v0.584.0 源码重现；68 项 stream_（含 S155–S170、S201–S221）与 clippy 通过；全量 631、参考 465/1111（official 462 + raw3）、222 场景/1110 图。
- **边界**：仅单机、单账户 `$G`、memory 配置/发布 API、默认 strict；file Compact 持久化、消费者兴趣状态完整重算、ACK/redelivery、多消费者组合、集群/重启、typed async-nats/leaf/gateway 未覆盖，不代表 1.0。
### 里程碑（S221，JetStream STREAM.CREATE/UPDATE 显式内存与存储资源限额）

- **缺口**：上游 checkAllLimits/checkBytesLimits 比较服务器 memReserved/storeReserved 与 js.config.MaxMemory/MaxStore；CREATE 加新流 max_bytes（负值按 1 字节），UPDATE 只加上调差额；超限 500/10028 或 500/10047。候选此前仅投影限额，未执行检查。
- **实现**：新增 js_validate_stream_server_limits(kind, config, streams, replaced, shared)，用 js_reserved_bytes 现有预留、显式 Some(limit)>=0 与 create/update add_bytes 规则；CREATE 在跨流校验后、插入前调用；UPDATE 在 S218/S219 后、提交前调用；失败不创建/不写入。
- **验证**：新增 websocket `stream_create_update_resource_limits_match_reference_nats_server`（S221，1 normalized event，16 个事件键）：memory 100/file 150 下 CREATE 超限、精确补满、省略 max_bytes 1 字节、UPDATE 上调拒绝与 INFO 不变、同值控制；修复前 10 个事件差异（5 个探针与 5 个 INFO），回退 v0.583.0 源码重现；67 项 stream_（含 S155–S170、S201–S220）与 clippy 通过；全量 630、参考 464/1110（official 461 + raw3）、221 场景/1105 图。
- **边界**：仅单机、单账户 `$G`、memory/file 配置 API、默认 strict；仅显式 max_memory_store/max_file_store 的服务器级检查；未配置动态默认容量、账户级/tiered limits、max_streams/max_consumers/max_bytes_required、实际磁盘空间/fsync、typed async-nats/leaf/gateway 与运行期消息未覆盖，不代表 1.0。
### 里程碑（S220，JetStream STREAM.UPDATE sources 语义校验）

- **缺口**：上游 checkStreamCfgLocked 对 UPDATE 的 sources 执行 schedules 冲突 10187、source name 10141、composeIName 重复 10140、filter+transforms 10144、filter/src 非法 subject 10145、ValidateMapping 10146、transform 重叠 10147、consumer 10215、composeCName 重复 10216。候选 CREATE 调用 js_validate_stream_source_semantics，UPDATE 仅类型校验后合并，非法 sources 可写入。
- **实现**：UPDATE 在合并/规范化/对象字段校验后、duplicate_window 与 schedules 自动归一化前调用 js_validate_stream_source_semantics(kind="stream_update_response")，错误直接返回且不提交；S218/S219/S217 与其他 UPDATE/CREATE 语义不变。
- **验证**：新增 websocket `stream_update_source_semantics_matches_reference_nats_server`（S220，1 normalized event，34 个事件键）：10 个独立流覆盖 10 类非法 source UPDATE 与 INFO 不变、合法 source 更新控制；修复前 20 个事件差异（10 个 UPDATE 与 10 个 INFO），回退 v0.582.0 源码重现；66 项 stream_（含 S155–S170、S201–S219）与 clippy 通过；全量 629、参考 463/1109（official 460 + raw3）、220 场景/1100 图。
- **边界**：仅单机、单账户 `$G`、memory 配置 API、默认 strict；仅验证 UPDATE source 分支语义；UPDATE 期 mirror 分支、跨账户/cluster、运行期 sourcing/transform、source consumer 实际运行、external 前缀、sources/file/typed async-nats/leaf/gateway 未覆盖，不代表 1.0。
### 里程碑（S219，JetStream STREAM.UPDATE subjects 与已有流重叠校验）

- **缺口**：上游 updateWithAdvisory 在 configUpdateCheck 与 consumer limits 检查后、应用配置前用 jsa.subjectsOverlap(cfg.Subjects, mset)，跳过自身并对其余流做 SubjectsCollide，重叠返回 400/10065 `subjects overlap with an existing stream`。候选只在 CREATE 检查，UPDATE 可把 subjects 改为与其他流重叠，mirror 移除提升时也可绕过。
- **实现**：新增 js_stream_subjects_overlap_existing(subjects, streams, exclude)；CREATE 传 exclude=None，UPDATE 在共享跨流校验通过后用最终 config/subjects 并 exclude=Some(name) 检查，重叠返回 stream_update_response 400/10065 且不提交；其余 UPDATE 与 S218 路径不变。
- **验证**：新增 websocket `stream_update_subject_overlap_matches_reference_nats_server`（S219，1 normalized event，17 个事件键）：普通 UPDATE 精确/子集重叠拒绝与 INFO、自身相同 subjects 控制、mirror 提升重叠拒绝与合法提升控制；修复前 6 个事件差异（3 个 UPDATE 与 3 个 INFO），回退 v0.581.0 源码重现；65 项 stream_（含 S155–S170、S201–S218）与 clippy 通过；全量 628、参考 462/1108（official 459 + raw3）、219 场景/1095 图。
- **边界**：仅单机、单账户 `$G`、memory 配置 API、默认 strict；同账户其他流 subjects 精确/子集重叠、自身排除、mirror 移除提升配置；跨账户/cluster subjectsOverlap、运行期 mirror consumer 取消/实际镜像复制、sources/file/typed async-nats/leaf/gateway 未覆盖，不代表 1.0。
### 里程碑（S218，JetStream STREAM.UPDATE 跨流校验）

- **缺口**：上游 jsStreamUpdateRequest 先 checkStreamCfg，configUpdateCheckLocked 再 checkStreamCfgLocked，UPDATE 同样执行 mirror/source max_msg_size、external 前缀与 source/mirror 环检查。候选仅 CREATE 调用共享跨流校验，S217 仅补 mirror_direct，UPDATE 可降低限值、加入非法/重叠前缀或闭合环并在错误前修改配置。
- **实现**：js_validate_stream_cross_stream 增加 kind 参数（CREATE=stream_create_response，UPDATE=stream_update_response）；UPDATE 在既有合并、默认化、S201–S217 校验与 mirror_direct 归一化后，用最终 config/subjects 调用校验，失败不提交，成功后重新取得可变 stream 写入；状态不变。
- **验证**：新增 websocket `stream_update_cross_stream_validation_matches_reference_nats_server`（S218，1 normalized event，23 个事件键）：mirror/source max_msg_size、external delivery 通配/重叠、source 环拒绝及 INFO 不变，合法 mirror 更新控制；修复前 10 个事件差异（5 个 UPDATE 与 5 个 INFO），回退 v0.580.0 源码重现；64 项 stream_（含 S155–S170、S201–S217）与 clippy 通过；全量 627、参考 461/1107（official 458 + raw3）、218 场景/1090 图。
- **边界**：仅单机、单账户 `$G`、memory 配置 API、默认 strict；仅验证本地已存在目标流、external delivery 前缀语法/重叠与本地 source 环；update 期 api 前缀/重叠、真实 external 域连接、clustered lookup、typed async-nats/file/cluster/leaf/gateway 与运行期复制未覆盖，不代表 1.0。
### 里程碑（S217，JetStream STREAM.UPDATE mirror_direct 与 origin allow_direct 归一化）

- **缺口**：上游 checkStreamCfgLocked 从同账户 origin 的 AllowDirect 推导 mirror 的 MirrorDirect；pedantic 不一致 → 400/10157；非 pedantic UPDATE 归一化为 origin 当前值，configUpdateCheck 只比较 Mirror 对象。候选 UPDATE 保留旧 mirror_direct、不重算也无 pedantic 校验。
- **实现**：取可变 stream 前从请求 mirror（非 external 且 name 存在）查 origin 得 `update_mirror_direct_expected`；mirror_direct 加入 UPDATE 省略清除列表并默认 false；expected 存在时按 update_pedantic 比较请求值与期望（不一致 400/10157），通过后写入 expected；mirror 不可变检查与其他路径不变。
- **验证**：新增 websocket `stream_update_mirror_direct_normalization_matches_reference_nats_server`（S217，1 normalized event）：S217O allow_direct true→false→true 与 S217M mirror 更新覆盖 pedantic true/false、显式 true/省略、INFO before/after/final；修复前 4 个事件差异（m_nonpedantic_omit_to_false、m_pedantic_omit_vs_origin_true、m_pedantic_true_vs_origin_false、mirror_info_after_false），回退 v0.579.0 源码重现；63 项 stream_（含 S155–S170、S201–S216）与 clippy 通过；全量 626、参考 460/1106（official 457 + raw3）、217 场景/1085 图。
- **边界**：仅单机同账户已存在 origin 的 mirror 更新；external mirror、origin 不存在、cluster lookup、mirror 移除/改名、source direct、typed async-nats/file/cluster 未实现，不代表 1.0。
### 里程碑（S216，JetStream STREAM.UPDATE 嵌套类型错误的原始字段拼写）

- **缺口**：Go UnmarshalTypeError.Field 保留请求原始嵌套键拼写与数组索引（placement.Preferred/Tags.0、subject_transform.Src、republish.Headers_Only、consumer_limits.Max_Ack_Pending、metadata.Num）。候选 S214 解码规范为小写，validator 错误文案固定规范路径。
- **实现**：新增 `js_stream_config_field_path_display(raw_request, path)`，从原始有序请求按大小写不敏感匹配顶层键、解析原始 JSON 逐层保留原始键与数组索引，缺失回退规范路径；validator 的 metadata/consumer_limits/placement/subject_transform/republish 字段与容器类型错误文案改用显示路径；语义仍用规范键。
- **验证**：新增 websocket `stream_update_nested_type_error_spelling_matches_reference_nats_server`（S216，1 normalized event）：S216A 11 类型错误探针（placement Preferred/Cluster/Tags/Tags.0、subject_transform Src/Dest、republish Headers_Only/Src、consumer_limits Max_Ack_Pending/Inactive_Threshold、metadata.Num）+ final INFO；修复前 10 个事件差异（u01–u10；u11 原本匹配），回退 v0.578.0 源码重现；62 项 stream_（含 S155–S170、S201–S215）与 clippy 通过；全量 625、参考 459/1105（official 456 + raw3）、216 场景/1080 图。
- **边界**：仅单机 memory 配置 API；mirror/sources 嵌套类型错误路径、对象容器顶层类型错误混合大小写、重复大小写键冲突、非 strict 回退、typed async-nats/file/cluster 未实现，不代表 1.0。
### 里程碑（S215，JetStream STREAM.UPDATE 非 strict 嵌套未知字段回退）

- **缺口**：上游 unmarshalRequest 在 DisallowUnknownFields 失败且 strict=false 时回退 json.Unmarshal，忽略所有层级未知字段且不保存；候选 S212 只过滤顶层未知键、S214 保留未知嵌套键。
- **实现**：共享解码器顶层只保留允许字段；`js_canonicalize_ascii_keys` 只插入允许结构体字段，placement/subject_transform/republish/consumer_limits/mirror/sources 及 transforms/external/consumer 子对象未知键丢弃；strict 仍扫描原始 payload 报 400/10025，行为与 S212–S214 一致。
- **验证**：新增 websocket `stream_update_nonstrict_nested_unknown_fields_match_reference_nats_server`（S215，1 normalized event）：严格 false 服务上 S215A 8 探针（顶层/placement/transform/republish/consumer_limits 未知键、全部叠加、已知 placement.preferred=7 与 consumer_limits.max_ack_pending="x" 类型错误）+ final INFO；修复前 5 个事件差异（final_info、u02/u03/u04/u06），回退 v0.577.0 源码重现；61 项 stream_（含 S155–S170、S201–S214）与 clippy 通过；全量 624、参考 458/1104（official 455 + raw3）、215 场景/1075 图。
- **边界**：仅单机 memory 配置 API、strict=false；mirror/sources 未知嵌套单独差分、混合大小写嵌套类型错误原始拼写、重复键冲突、typed async-nats/file/cluster 未实现，不代表 1.0。
### 里程碑（S214，JetStream STREAM.UPDATE 嵌套对象字段名大小写不敏感）

- **缺口**：Go encoding/json 对每层结构体 ASCII case-fold；Placement.Cluster/Tags/Preferred、Subject_Transform.Src/Dest、Republish.Src/Dest/Headers_Only、Consumer_Limits.Max_Ack_Pending/Inactive_Threshold 等嵌套混合大小写合法并规范输出。候选 S213 只规范化顶层键，嵌套键被忽略或保留错误拼写。
- **实现**：新增 `js_canonicalize_ascii_keys`、`js_canonicalize_stream_source`（source + subject_transforms/external/consumer）、`js_canonicalize_stream_config_nested`（placement/subject_transform/republish/consumer_limits/mirror/sources）；共享解码器顶层规范化后调用。未知键保留原文供 strict 扫描；Preferred/Tags null/limits 零值与 transform/republish 校验复用既有路径。
- **验证**：新增 websocket `stream_update_nested_field_case_matches_reference_nats_server`（S214，1 normalized event）：S214A 9 探针（Placement.Cluster/Tags/Preferred、Subject_Transform.Src/Dest、Republish.Src/Dest/Headers_Only、Consumer_Limits、Tags[null]、全部混合）+ final INFO；修复前 10 个事件差异（final_info + u01–u09），回退 v0.576.0 源码重现；60 项 stream_（含 S155–S170、S201–S213）与 clippy 通过；全量 623、参考 457/1103（official 454 + raw3）、214 场景/1070 图。
- **边界**：仅单机 memory 配置 API、默认 strict；嵌套类型错误原始拼写、重复大小写键冲突、非 strict 嵌套 fallback、mirror/sources 单独差分、typed async-nats/file/cluster 未实现，不代表 1.0。
### 里程碑（S213，JetStream STREAM.UPDATE 字段名大小写不敏感与 name 长度边界）

- **缺口**：Go encoding/json 对 StreamConfigRequest 字段做 ASCII 大小写折叠匹配，Name/Subjects/Storage/Max_Msgs/Pedantic 等混合大小写合法；类型错误保留请求原始键拼写；name 256→500/10052 too long、255 不匹配→400/10056、非法分隔符→500/10052。候选 UPDATE 只读小写键，混合大小写字段被忽略、类型校验绕过或 name required 误报。
- **实现**：顶层白名单改为 `js_stream_config_top_field` 返回规范名（eq_ignore_ascii_case），共享解码器规范化已知顶层键、未知键保留原文；新增 `js_stream_config_field_display` 从原始有序请求恢复显示名，用于 name/pedantic 类型错误与 validator 的 subjects/标量错误；未知字段扫描仍读原始 payload。name 长度/匹配检查使用规范化 name。
- **验证**：新增 websocket `stream_update_case_insensitive_fields_matches_reference_nats_server`（S213，1 normalized event）：S213A 12 探针（混合大小写合法、Unknown_Field、Name=7、Pedantic string、Subjects string、Retention/Storage bogus、Max_Msgs string、Name 256/255/分隔符、Pedantic=true+Max_Msgs=10）+ final INFO；修复前 11 个事件差异（final_info、u01、u03–u10、u12），回退 v0.575.0 源码重现；59 项 stream_（含 S155–S170、S201–S212）与 clippy 通过；全量 622、参考 456/1102（official 453 + raw3）、213 场景/1065 图。
- **边界**：仅顶层键大小写；嵌套键大小写、仅大小写不同重复键冲突、非 strict 嵌套 fallback、多错误首错顺序、typed async-nats/file/cluster 未实现，不代表 1.0。
### 里程碑（S212，JetStream STREAM.UPDATE 请求严格解码与字段类型校验）

- **缺口**：上游 UPDATE 与 CREATE 共用 DisallowUnknownFields 解码。候选 UPDATE 用通用 JSON Value，未知字段被并入 config、类型错误被接受或误报、name 类型/名称不匹配/顶层与语法错误码不符，required 文案反斜杠多转义。
- **实现**：泛化 `js_decode_stream_config_request_for_kind(kind,payload,strict)`；UPDATE 使用 stream_update_response。strict 用 `js_stream_create_unknown_field` 拒绝顶层/嵌套未知键，非 strict 过滤顶层未知键；先校验 name/pedantic 类型，再复用 `js_validate_stream_create_config_fields` 的标量/枚举/metadata/limits/placement/transform/republish/mirror/sources 校验与 null/discard/persist 归一化；随后 name 资产名/255/subject 匹配（500/10052、500/10052、400/10056）并修正 required 文案。
- **验证**：新增 websocket `stream_update_request_decode_types_matches_reference_nats_server`（S212，1 normalized event）：S212A 22 个 UPDATE 探针（未知字段/嵌套未知、name number/mismatch、pedantic string、max_msgs string、max_consumers float、allow_msg_ttl number、subjects string、retention/storage bogus、metadata number、consumer_limits string/unknown、placement preferred number、republish headers_only string、max_msgs null、discard NEW、persist_mode default、语法错误、顶层 array/null）+ final INFO；修复前 23 个事件差异，回退 v0.574.0 源码重现；58 项 stream_（含 S155–S170、S201–S211）与 clippy 通过；全量 621、参考 455/1101（official 452 + raw3）、212 场景/1060 图。
- **边界**：仅单机 memory 配置 API、默认 strict；非 strict 嵌套 fallback、重复键/大小写字段名、多错误首错顺序、名称超 255 新文案、typed async-nats/file/cluster 未实现，不代表 1.0。
### 里程碑（S211，JetStream STREAM.CREATE first_seq 初始序列与 UPDATE 配置归一化）

- **缺口**：上游 `StreamConfig.FirstSeq` 在 CREATE 时初始化空 store：N>0 → first=N、last=N-1、next=N，首条发布从 N 开始；显式/缺省 0 在 config 中 omitempty 省略；UPDATE 只更新配置，不重置已有 store 状态。候选 Create 固定 0/0/1，显式 0 保留 config，UPDATE 保留旧 first_seq。
- **实现**：`js_parse_create` 返回前移除 null/0 first_seq；CREATE handler 按最终 N 设置 `JsStream` 的 first/last/next（memory 与 file 共用，file 快照保存这些字段）；UPDATE 将 first_seq 纳入省略清除列表并在合并后移除 null/0，非零只改 config、不触碰 state。mirror N>0 的 S170 拒绝与 S157 类型校验未改。
- **验证**：新增 websocket `stream_first_seq_initial_sequence_matches_reference_nats_server`（S211，1 normalized event）：S211A memory first_seq=100（CREATE/INFO、发布 seq100/101、UPDATE 省略/显式500、state 保持、后续 seq102/103）；S211B 显式0；S211C first_seq=1；S211F file first_seq=50（发布 seq50/51、bytes）。修复前 22 个事件差异，回退 v0.573.0 源码重现；b_pub1/c_pub1/c_info_after 原本匹配；57 项 stream_（含 S157/S158/S159/S170/S209/S210）与 clippy 通过；全量 620、参考 454/1100（official 451 + raw3）、211 场景/1055 图。
- **边界**：仅单机 memory/file 配置与发布 API；first_seq 文件重启、sources 复制起始、消费者起算点、UPDATE 多字段首错顺序、cluster/typed async-nats 完整路径未实现，不代表 1.0。
### 里程碑（S210，JetStream STREAM.UPDATE pedantic TTL/rollup 与 duplicate_window 服务端上限）

- **缺口**：上游 `checkStreamCfgLocked` 在 pedantic 下对 marker TTL 缺 TTL/rollup、schedules 缺 rollup 直接报错；并以 `jetstream.limits.duplicate_window` 限制 CREATE/UPDATE 默认与显式 duplicate 窗口。候选 CREATE/UPDATE 忽略 `lim.Duplicates`，UPDATE marker/schedules 无条件自动启用依赖。
- **实现**：`js_parse_create` 接收 `max_duplicate_window_ns`，仅无 mirror/sources 且 duplicate 缺省/0 时按上游顺序取 `maxWindow=min(2m,limit)`、报 limit/max_age pedantic 错误或归一化；显式非零窗口不进默认分支。CREATE/UPDATE 验证在 max_age 后、100ms 前新增 `duplicates window can not be larger then server limit of 30s`（500/10052）。UPDATE 默认分支复用同一 limit/max_age 顺序；marker TTL 缺 TTL/rollup 与 schedules 缺 rollup 在 pedantic 返回 500/10052 原文案，非 pedantic 仍自动启用并清 `deny_purge`。
- **验证**：新增 websocket `stream_update_pedantic_and_duplicate_window_limits_match_reference_nats_server`（S210，两服务 limit=30s；c0 显式 CREATE 60s、c1 默认 30s、c2 pedantic max_age=10s 省略 duplicate；A 三个 marker 探针、B 两个 schedules 探针、C 三个 UPDATE + INFO）；1 normalized event；修复前 13 个差异，回退 v0.572.1 源码重现；u1–u5 显式 duplicate=30s 以隔离 marker/schedules 分支；56 项 `stream_`、S158/S159、S209、limits 配置回归与 clippy 通过；全量 619、参考 453/1099（official 450 + raw3）、210 场景/1050 图。
- **边界**：仅单机 memory 配置 API；mirror/sources 与 limit 组合、marker/schedules 同时非法首错、sealed/mirror pedantic、字段类型与 UPDATE 其余字段完整替换未实现，不代表 1.0。
### 补丁（v0.572.1，S115 暂停恢复测试稳定性）

- **原因**：v0.572.0 标签 CI run 53155909368 在既有 S115 差分失败（参考端暂停到期后 60s 内未恢复交付：pull_later 408、push_later 为空，候选已交付）；同提交 main CI run 53155901656 成功，属参考端暂停定时器与墙钟比较的时序竞态。
- **补丁**：S115 测试在暂停期间无交付断言后轮询 P1/C1 的 CONSUMER.INFO 直到 paused 非 true，再向两个 filter 各发布一条 wake 消息触发交付循环；保留暂停抑制与到期后交付 pull-one/push-one 的断言。无生产代码/协议语义变更。
- **验证**：定向连续 3 次通过（约 10.7s/次）；全量仍 618 passed、参考 452/1098、209 场景/1045 图。

### 里程碑（S209，JetStream STREAM.UPDATE pedantic 模式）

- **缺口**：上游 StreamConfigRequest 将 Pedantic 与 StreamConfig 分离，pedantic 影响限制越界、duplicate_window 默认与 republish 校验；候选更新路径忽略 pedantic 并把它合并进 config。
- **实现**：UPDATE 解析 update_pedantic、合并跳过 pedantic；pedantic 下五个限制 <-1 返回 400/10157 原文案；默认 duplicate_window 在 no mirror/sources 且 max_age 在 (0,2m) 返回 400/10157；对象校验传入 update_pedantic。
- **验证**：新增 websocket `stream_update_pedantic_mode_matches_reference_nats_server`（S209A 九个 pedantic 探针：合法 max_msgs=10、五个越界限制、默认 duplicate、republish 空源/implicit；UPDATE+INFO）；1 normalized event；修复前 10 个差异，回退 v0.571.0 源码重现；11 项 UPDATE、3 项 mirror/source、S198、jetstream 20 项与创建 transform/republish 回归、clippy 通过；全量 618、参考 452/1098（official 449 + raw3）、209 场景/1045 图。
- **边界**：仅单机 memory 配置 API；pedantic duplicate 服务器限制、marker TTL/TTL/rollup、schedules、sealed、mirror pedantic 与其余字段完整替换未实现，不代表 1.0。

### 里程碑（S208，JetStream STREAM.UPDATE 可选对象字段校验）

- **缺口**：上游 checkStreamCfgLocked 校验 transform 源/映射、republish 循环/映射、placement.preferred，并清理空 placement/归一化 republish；候选创建路径已有，更新路径缺少。
- **实现**：新增 js_validate_stream_object_fields（从创建路径复制逻辑），UPDATE 在 S203/S204 默认化与 S207 副本校验后调用，固定非 pedantic；清理空/null placement/transform/republish，拒绝 preferred，归一化 republish src/dest。
- **验证**：新增 websocket `stream_update_object_field_validation_matches_reference_nats_server`（S208A 七个 UPDATE 探针：preferred、空 placement、合法 tags、transform 非法源/目标、republish 循环/非法映射；UPDATE+INFO）；1 normalized event；修复前 7 个差异，回退 v0.570.0 源码重现；10 项 UPDATE、3 项 mirror/source、S198、jetstream 20 项与 S166/S167/S168 创建回归、clippy 通过；全量 617、参考 451/1097（official 448 + raw3）、208 场景/1040 图。
- **边界**：仅单机 memory 配置 API；UPDATE pedantic、运行期 transform/republish、字段类型解码与其余字段完整替换未实现，不代表 1.0。

### 里程碑（S207，JetStream STREAM.CREATE 与 STREAM.UPDATE 副本数校验）

- **缺口**：上游 checkStreamCfgLocked 默认 replicas 0→1，>5→500/10052，<0→400/10133；单机 addStream 与 configUpdateCheckLocked 拒绝 >1→500/10074。候选创建路径缺单机 >1，更新路径三项均缺。
- **实现**：CREATE 在完整校验与 0→1 归一化后新增单机 >1→10074；UPDATE 在 S203 默认化后依次加入 >5、<0、>1 三项检查；成功路径其它默认化/合并不变。
- **验证**：新增 websocket `stream_update_replica_validation_matches_reference_nats_server`（S207A 三个 UPDATE 探针与 C2/CN/C6 三个 CREATE 探针；UPDATE+INFO）；1 normalized event；修复前 5 个差异，回退 v0.569.0 源码重现；9 项 UPDATE、3 项 mirror/source、S198、jetstream 20 项与创建配置校验回归、clippy 通过；全量 616、参考 450/1096（official 447 + raw3）、207 场景/1035 图。
- **边界**：仅单机 memory 配置 API；集群复制流、字段类型解码、pedantic 更新、服务器级 max replicas 配置与其余字段完整替换未实现，不代表 1.0。

### 里程碑（S206，JetStream STREAM.UPDATE 计数器流特性兼容校验）

- **缺口**：上游 checkStreamCfgLocked 对 allow_msg_counter=true 校验 discard new、TTL、schedules 与 retention=limits；候选创建路径有检查，更新路径只检查 counter 不可变，不兼容更新被接受。
- **实现**：UPDATE 在 counter 不可变检查之前，若 config.allow_msg_counter=true，依次拒绝 discard=new、allow_msg_ttl=true、allow_msg_schedules=true、retention!=limits；错误均为 500/10052 原文案且不修改配置。
- **验证**：新增 websocket `stream_update_counter_compatibility_matches_reference_nats_server`（S206A-D 四个计数器流分别验证 discard new、TTL、schedules、interest retention；UPDATE+INFO）；1 normalized event；修复前 8 个差异，回退 v0.568.0 源码重现；8 项 UPDATE、3 项 mirror/source、S198、jetstream 20 项与 clippy 通过；全量 615、参考 449/1095（official 446 + raw3）、206 场景/1030 图。
- **边界**：仅单机 memory 配置 API；计数器发布算术、TTL/schedules 运行期、mirror/pedantic/字段类型解码与其余字段完整替换未实现，不代表 1.0。

### 里程碑（S205，JetStream STREAM.UPDATE 时间字段边界校验）

- **缺口**：STREAM.UPDATE 解码完整配置后由 checkStreamCfgLocked 校验 max_age、duplicate_window、subject_delete_marker_ttl；候选此前只检查 duplicate_window <100ms，其余非法值被接受并写入。
- **实现**：UPDATE 校验块新增 marker TTL 负值分支、max_age 负值/<100ms、duplicate_window 负值/>max_age 检查，保留原有 duplicate_window <100ms 检查；错误均为 500/10052 原文案且不修改配置。
- **验证**：新增 websocket `stream_update_invalid_time_windows_match_reference_nats_server`（S205A 六个非法时间探针；UPDATE+INFO）；1 normalized event；修复前 6 个差异，回退 v0.567.0 源码重现；7 项 UPDATE、3 项 mirror/source、S198、jetstream 20 项与 clippy 通过；全量 614、参考 448/1094（official 445 + raw3）、205 场景/1025 图。
- **边界**：仅单机 memory 配置 API；服务器级 duplicate 限制、pedantic 更新、字段类型/JSON 解码、合法边界值与其余字段完整替换未实现，不代表 1.0。

### 里程碑（S204，JetStream STREAM.UPDATE 省略可选与容器配置字段）

- **缺口**：STREAM.UPDATE 解码为完整配置；description/metadata/transform/republish/placement/no_ack/discard_new_per_subject/allow_atomic/allow_batched/marker TTL 省略时应清除；候选合并保留旧值。
- **实现**：UPDATE 合并前删除这 10 个旧可选字段再由请求插入；合并后清理空串/null/false/0；metadata 在新配置上重写 _nats.level/_nats.req.level/_nats.ver。
- **验证**：新增 websocket `stream_update_omitted_optional_fields_match_reference_nats_server`（S204A 创建携带全部可选字段、UPDATE 省略；UPDATE+INFO 投影）；1 normalized event；修复前 2 个差异，回退 v0.566.0 源码重现；6 项 UPDATE、3 项 mirror/source、S198、jetstream 20 项与 clippy 通过；全量 613、参考 447/1093（official 444 + raw3）、204 场景/1020 图。
- **边界**：仅单机 memory 配置 API；placement/transform 错误、metadata 类型、marker 运行期、pedantic 更新与其余字段完整替换未实现，不代表 1.0。

### 里程碑（S203，JetStream STREAM.UPDATE 省略基础配置默认值与显式零限制）

- **缺口**：STREAM.UPDATE 解码为完整配置后由 checkStreamCfg 默认化；候选仅 S202 对齐数值限制，storage/retention/discard/compression/num_replicas/布尔/consumer_limits 仍从旧配置继承。
- **实现**：UPDATE 合并前记录 12 个基础字段存在性；缺失写入 file/limits/old/1/none/false/{}；5 个整数限制 0 或小于 -1 → -1；duplicate_window 0 视同缺省；显式非零限制与其余合并不变。
- **验证**：新增 websocket `stream_update_omitted_basic_defaults_match_reference_nats_server`（S203A memory 省略 storage 拒绝、B memory 显式 storage 后重置、C file 省略 storage 成功、D 显式全 0 归一化；UPDATE+INFO）；1 normalized event；修复前 8 个差异，回退 v0.565.0 源码重现；5 项 UPDATE、3 项 mirror/source、S198 与 clippy 通过；全量 612、参考 446/1092（official 443 + raw3）、203 场景/1015 图。
- **边界**：仅单机 memory/file 配置 API；mirror_direct/pedantic/容器字段完整替换未实现，不代表 1.0。

### 里程碑（S202，JetStream STREAM.UPDATE 省略数值限制与 duplicate_window 默认）

- **缺口**：STREAM.UPDATE 解码为完整配置，省略的数值限制为零值并经创建默认值归一化；候选以旧配置为底合并，保留旧自定义限制。
- **实现**：UPDATE 合并前记录 `max_consumers`/`max_msgs`/`max_bytes`/`max_age`/`max_msgs_per_subject`/`max_msg_size`/`duplicate_window` 键存在性；缺失的 6 个数值限制重置为 -1/-1/-1/0/-1/-1；缺失 `duplicate_window` 时按最终 max_age 与 mirror/sources 计算默认或移除；显式限制值保留。
- **验证**：新增 websocket `stream_update_omitted_limits_match_reference_nats_server`（S202A 全省略、S202B 仅 max_msgs=3；UPDATE+INFO）；1 normalized event；修复前 4 个差异，临时禁用默认化与 duplicate_window 分支重现同样 4 个差异；4 项 UPDATE、3 项 mirror/source 回归、S198 与 clippy 通过；全量 611、参考 445/1091（official 442 + raw3）、202 场景/1010 图。
- **边界**：仅单机 memory stream、无消息交付；STREAM.UPDATE 对其他字段仍采用候选字段合并，未实现完整替换，不代表 1.0。

### 补丁（v0.564.1，S115 暂停恢复测试稳定性）

- **原因**：v0.564.0 main CI run 53107585602 在既有 S115 差分失败（参考端 pull_later 为 408、push_later 为空，候选已交付）；同提交标签 CI run 53107592181 成功，属 15s 窗口内时序抖动。
- **补丁**：S115 的 pause_until 3s→5s、pull expires 15s→60s、push/pull later 等待 15s→60s；无生产代码/协议语义变更。
- **验证**：定向连续 3 次通过（约 10.6s/次）；全量仍 610 passed、参考 444/1090、201 场景/1005 图。

### 里程碑（S201，JetStream STREAM.UPDATE 省略 subjects/sources 与默认 subjects）

- **缺口**：STREAM.UPDATE 解码为完整配置，未提供的 subjects/sources 为零值；候选合并保留旧值。省略 subjects/sources、空数组/null 与默认 subjects 交互与参考不同。
- **实现**：UPDATE 标记键存在性，省略时删除旧 subjects/sources；合并后清理 null/空数组；最终 subjects 空且无 mirror/sources → [name]，存在 sources 时保持省略。
- **验证**：新增 websocket `stream_update_omitted_subjects_and_sources_match_reference_nats_server`（A 省略 subjects、B 省略 sources、C 空数组、D sources 存在且省略 subjects；UPDATE+INFO）；1 normalized event；修复前 6 个差异，禁用省略移除重现同样 6 个差异；3 项 UPDATE/3 项 mirror 回归与 S198 通过。
- **边界**：仅单机 memory stream、无消息交付、subjects/sources 字段；STREAM.UPDATE 其他字段完整替换仍未实现；未覆盖运行期 mirror/source、年0/负年份、偏移秒、超纳秒、重启/file/limits/集群/typed async-nats 完整路径；不是 1.0。

### 里程碑（S200，JetStream STREAM.UPDATE mirror 不可变与提升默认 subjects）

- **缺口**：上游 STREAM.UPDATE 禁止修改/新增非空 mirror（400/10055），仅允许移除；候选更新块无检查且按字段合并保留省略 mirror。候选移除 mirror 后未设置普通流默认 subjects。
- **实现**：UPDATE 捕获旧 mirror，省略 mirror 时删除旧键，null 移除；合并后规范化时间并比较 mirror；移除后无 mirror/sources/subjects 时 subjects=[name]。
- **验证**：新增 websocket `stream_update_mirror_immutability_matches_reference_nats_server`（A 改名称拒绝、B 改时间拒绝、C 完全相同允许、D 省略提升、E null 提升、F 新增拒绝、G 等价时间允许）；1 normalized event；修复前 10 个差异，仅加 mirror 检查后 D/E INFO subjects 仍差，禁用默认 subjects 重现该 2 差异；S198/S199/3 项 mirror 回归通过。
- **边界**：仅单机 memory stream、无消息交付、官方 raw UPDATE/INFO；未覆盖 STREAM.UPDATE 其他字段完整替换语义、sources 省略清除、运行期镜像/来源、年0/负年份、偏移秒、超纳秒、重启/file/limits/集群/typed async-nats 完整路径；不是 1.0。

### 里程碑（S199，JetStream STREAM.UPDATE 对 sources opt_start_time 的 RFC3339Nano 规范化）

- **缺口**：STREAM.UPDATE 请求中的 sources opt_start_time 由 Go time.Time 解码/编码；候选更新路径合并字段后直接校验/存储，未规范化，UPDATE 响应与 INFO 保留原始文本。
- **实现**：在 UPDATE 合并字段后、既有校验前调用 js_normalize_stream_source_times，规范化 mirror/sources 时间；不改变更新合并语义或其他校验。
- **验证**：新增 websocket `stream_update_source_time_canonicalization_matches_reference_nats_server`（三次完整 UPDATE：.123000000Z→.123Z、+00:00→Z、.120000000+08:00→.12+08:00；UPDATE 响应 sources 与 INFO）；1 normalized event；修复前 6 个差异，禁用更新路径调用重现同样 6 个差异；3 项 mirror/source 回归与 S198 通过。
- **边界**：仅单机 memory stream、无消息交付、sources 时间更新；未覆盖 mirror 不可变规则（上游 400/10055，仍为已知未实现差异）、STREAM.UPDATE 完整字段替换语义、源运行期投递、年0/负年份、偏移秒、超纳秒、重启/file/limits/集群/typed async-nats 完整路径；不是 1.0。

### 里程碑（S198，JetStream Stream mirror/sources opt_start_time 的 RFC3339Nano 规范化）

- **缺口**：StreamSource.OptStartTime 为 *time.Time，Go 编码采用 RFC3339Nano（去尾随小数零、零偏移写 Z、保留非零偏移）；候选原样存储字符串，STREAM.INFO 的 mirror/sources 与参考不同。
- **实现**：新增 js_canonicalize_stream_source_time/js_normalize_stream_source_times，js_parse_create 解码后规范化 mirror 与 sources 每项的 opt_start_time；保留偏移与时间点，校验顺序和运行期逻辑不变。
- **验证**：新增 websocket `stream_source_time_canonicalization_matches_reference_nats_server`（A/B/C mirror 与 D/E sources；STREAM.INFO 完整 mirror/sources 对象）；1 normalized event；修复前 5 个 INFO 差异，禁用规范化调用重现同样 5 个差异；3 项 mirror/source 回归通过。
- **边界**：仅单机 memory stream、无消息交付的 mirror/sources 创建与 INFO；未验证 STREAM.UPDATE 时间路径、mirror/source 运行期投递、年0/负年份、偏移秒、超纳秒、重启/file/limits/集群/typed async-nats 完整路径；不是 1.0。

### 里程碑（S197，JetStream 消费者 opt_start_time 的 RFC3339Nano 规范化）

- **缺口**：Go 将 opt_start_time 解码为 time.Time 后按 RFC3339Nano 输出：去尾随小数零、零偏移写 Z、保留非零偏移；候选原样存字符串，CREATE/INFO/LIST 与参考不同。
- **实现**：消费者解析移除 null 后解析 opt_start_time 并保留偏移重新格式化写回；pause_until 继续走 UTC 转换；不改变时刻、起始选择或 metadata。
- **验证**：新增 websocket `consumer_time_canonicalization_matches_reference_nats_server`（A .123000000Z→.123Z；B +00:00→Z；C .120000000+08:00→.12+08:00；D pause UTC 对照；CREATE/INFO/LIST）；1 normalized event；修复前 7 个事件差异，禁用写回重现同样 7 个差异；46 consumer 回归通过。
- **边界**：仅单机 memory stream、durable pull、无消息交付与指定时间字段；未覆盖年 0/负年份、偏移秒、超纳秒精度、更新携带 opt_start_time、暂停到期、重启/file/limits/集群/typed async-nats 完整路径；不是 1.0。

### 里程碑（S196，JetStream 消费者 pause_until 创建时 UTC 归一化）

- **缺口**：上游 `normalizeConsumerConfig` 将非 UTC 的 PauseUntil 替换为 UTC 后存储与投影；候选保留请求原始偏移，CREATE/INFO/LIST 与参考不同。
- **实现**：消费者解析在 null 清理后以 RFC3339 解析 `pause_until`，通过 `js_time_utc_string` 写回 UTC；保留纳秒，不影响截止瞬间、暂停状态或 metadata req.level。
- **验证**：新增 websocket `consumer_pause_utc_normalization_matches_reference_nats_server`（A +08:00 → 2099-01-01T00:00:00Z；B -08:00 → 同一 UTC；C +08:00 带 .123456789 → UTC 保留纳秒；CREATE/INFO/LIST）；1 normalized event；修复前 7 个事件差异，禁用 UTC 写回重现同样 7 个差异；45 consumer 回归通过。
- **边界**：仅单机 memory stream、durable pull、无消息交付与指定时间字段；未覆盖年 0/负年份、更精细精度、暂停自然到期、更新携带偏移 pause、重启/file/limits/集群/typed async-nats 完整路径；不是 1.0。

### 里程碑（S195，JetStream 消费者 API level 静态元数据与 pause/update/LIST 投影）

- **缺口**：上游 `setStaticConsumerMetadata` 按特性计算 `_nats.req.level`：非零 pause 或 priority 配置要求 1，`ack_policy=flow_control` 要求 4；候选固定写 0，且 CONSUMER.LIST 再次固定 0。PAUSE 接口与更新路径也不重算/保留该级别。
- **实现**：新增 `js_consumer_required_api_level`；创建 parser 写入计算值；LIST 读取存储 req.level 并继续过滤动态字段；PAUSE 更新 pause_until 后重算；消费者更新应用字段后重算（保留既有 pause）。
- **验证**：新增 websocket `consumer_api_level_metadata_matches_reference_nats_server`（A 普通 0；B pause 创建 1；C priority 1；D flow_control 4；E PAUSE/恢复 1/0；F 暂停后更新保留 1；LIST 全量 metadata）；1 normalized event；修复前 10 个事件差异，强制 helper 返回 0 重现同样 10 个差异；44 consumer 回归通过。
- **边界**：仅单机 memory stream、durable pull（flow_control 为 push）、无消息交付与指定 metadata 字段；未覆盖 pause 时区/自然到期、priority 运行期 pin、其他资产 version metadata、重启/file/limits/集群/typed async-nats 完整路径；不是 1.0。

### 里程碑（S194，JetStream 消费者 opt_start_seq/direct/sourcing 零值省略与 action=create 幂等）

- **缺口**：ConsumerConfig 的 `opt_start_seq`、`direct`、`sourcing` 为 `omitempty`，JSON `0`/`false`/`null` 最终都应是零值并省略。候选清理表遗漏三者，导致 `action=create` 的配置判等失败、`action=update` 把 `opt_start_seq:0` 误判为不可变开始序列修改，且创建/更新/INFO 多出字段。
- **实现**：在既有校验后的 `omitempty` 清理表加入这三个键，按现有规则移除 `null`、0、false；不改变非零值、`true`、校验错误或默认逻辑。
- **验证**：新增 websocket `consumer_explicit_zero_omitempty_matches_reference_nats_server`（S194A：基础创建后携带 `opt_start_seq:0`/`direct:false`/`sourcing:false` 的 `action=create` 幂等成功（修复前 400/10148），`action=update` 成功（修复前 400/10003）；S194B：三者 `null` 创建与 INFO 省略投影）；1 normalized event；修复前 4 个事件差异，禁用三个清理键仍 4 个差异；43 consumer 回归通过。
- **边界**：仅单机 memory stream/durable pull/explicit ACK、无消息创建与更新；未覆盖 `direct=true`/`sourcing=true` 完整运行时、其他不可变字段矩阵、`action=create` 全字段 null 组合、重启/file/limits/集群/typed async-nats 完整路径；不是 1.0。

### 里程碑（S193，JetStream 消费者空切片、可选字段省略与 FilterSubject 回退）

- **缺口**：`gatherSubjectFilters` 会追加非空 `FilterSubject`；候选 `js_consumer_filter_subjects` 在 `filter_subjects` 键存在时（即使空数组/null）不再查看 `filter_subject`，导致普通消费者匹配全部消息、`last_per_subject` 误报缺少过滤器。`ConsumerConfig` 的 `backoff`、`filter_subjects`、`priority_groups` 及可选字符串/时间指针/零 priority policy 带 `omitempty`，候选此前保留显式空值/null。
- **实现**：helper 先收集数组再追加字面量过滤条件；校验后移除 null/空切片、空可选字符串、null 时间指针与 `priority_policy:"none"`；其他校验与运行时默认不变。
- **验证**：新增 websocket `consumer_empty_filter_slices_match_reference_nats_server`（S193A 普通消费者 `filter_subjects:[]` + `filter_subject` 只拉 seq1/3，修复前 seq1/2；S193B `last_per_subject` 同配置创建成功、初始 2/2、pending1、拉取/ACK seq3；S193C null/空可选字段投影省略）；1 normalized event；修复前 10 个事件差异，禁用切片归一化 8 个差异；42 consumer 回归通过。
- **边界**：仅单机 memory stream/durable pull/explicit ACK 与指定字段；未覆盖 push deliver_group、空必填字段、更新路径、重启/file/limits/集群/typed async-nats 完整路径；不是 1.0。

### 里程碑（S192，JetStream last_per_subject 在 max_msgs_per_subject=1 时的起始序列）

- **缺口**：上游 `selectStartingSeqNo` 在 `MaxMsgsPer==1` 时对 `DeliverLastPerSubject` 直接取 `FirstSeq` 且不建立 skip list；候选始终按 filter 各 subject 最后 seq 构造，导致 filter 首匹配不在 FirstSeq 时初始 delivered/ack_floor 偏大，filter 无匹配时回退 LastSeq。
- **实现**：last_per_subject 分支读取 stream config `max_msgs_per_subject`；为1时返回 `first_seq.max(1)`，skip_list 空、skip_resume=0；其他值保留既有按 filter 各 subject 最后 seq 的 skip-list 路径。
- **验证**：新增 websocket `consumer_last_per_subject_max_msgs_per_subject_matches_reference_nats_server`（S192A mmp1：filter target seq2 但起点 FirstSeq=1，初始 stream_seq=0、pending1，拉取/ACK 1/2，再发布 target2 seq4 可交付；S192B mmp1 filter 无匹配起点1/pending0；S192C mmp2 对照仍 skip-list 起点 seq2、流位置1）；1 normalized event 与官方一致；禁用 mmp==1 分支的敏感性验证出现 a_info_initial、b_info_initial、b_info_pending 差异；41 项 consumer 回归通过。
- **边界**：仅 memory stream、单机/单账户 $G、durable pull、explicit ACK、单 filter_subject、mmp=1/2；未验证 filter_subjects 数组、删除/过期/purge 后起点、mmp 与其他配置组合、消费者重启、file/集群；不是 1.0。
### 里程碑（S191，JetStream legacy ephemeral consumer 自动命名与配置投影）

- **缺口**：legacy `CONSUMER.CREATE.stream` 无名且无 durable/config.name 时，候选生成 `ephemeral_{counter}`；上游用 `createConsumerName()=getHash(nuid.Next())` 生成 8 字符 base62。且上游 `o.cfg` 在自动命名前复制，响应/INFO 的 config.name 为空省略；候选把生成名写入 config.name。
- **实现**：新增 `js_create_consumer_name()`：随机 22 字符 base62 NUID 形状输入→SHA-256 前 8 字节→8 字符 base62，碰撞循环重试；legacy 无名路径改用该名。consumer config 解析识别 `api_legacy_ephemeral && api_consumer_name.is_none()` 且 config.name 为空/缺失的自动命名，移除 config.name；显式名称/durable/新式路由不变。
- **验证**：新增 websocket `legacy_ephemeral_consumer_auto_name_matches_reference_nats_server`（两次 legacy 无名创建：顶层 name 8 字符 base62、无 ephemeral_ 前缀、彼此不同、config.name 省略；INFO 按生成名匹配且 config.name 仍省略）；1 normalized event 与官方一致；改回 ephemeral_N 与强制写回 config.name 的两项敏感性验证均触发四个事件差异；40 项 consumer 回归通过。内部测试适配：`tests/jetstream.rs` 3 处旧的 `starts_with("ephemeral_")` 断言同步改为 8 字符 base62 名称形态断言；20 项 jetstream 集成测试通过。
- **边界**：仅 memory stream、单机/单账户 $G、legacy 无名成功路径、默认 pull、explicit ACK、两次创建与 INFO；不比较随机具体字符串；候选 NUID 形状输入不实现上游 NUID counter/prefix；未验证 auto-delete/inactive_threshold、direct ephemeral、显式 config.name 交互、push、file/集群；不是 1.0。
### 里程碑（S190，JetStream 消费者 by_start_time 的 filter 起始序列前推）

- **缺口**：`js_select_starting_sequence` 的 `by_start_time` 分支仅取 `GetSeqFromTime`，未按上游对 filter 前推起始序列；上游会取各 filter 的全流最早匹配 seq，只有当 `first >= sseq && first < nseq` 才更新 nseq，最终仅在 `nseq > sseq && nseq < LastSeq` 时前推，导致 A/C 的 CONSUMER.INFO 起点和 B/D 边界。
- **实现**：by_start_time 先找时间起点；按每个 filter 取全流最早匹配 seq，维护 nseq=LastSeq；仅在最终 `nseq > sseq && nseq < last_seq` 时前推。首匹配为 LastSeq、最早匹配早于 sseq、无匹配或时间在全部之后均不前推。其他策略分支不变。
- **验证**：新增 websocket `consumer_by_start_time_filter_position_matches_reference_nats_server`（S190A 首匹配 seq3/LastSeq4：起点 3，初始 delivered 0/2、ack 0/2、pending1，修复前 0/0；S190B 首匹配=LastSeq 起点 1；S190C filter_subjects 数组起点 2、拉取 a2/b2；S190D 首匹配早于时间起点不前推、只取 late seq3）；1 normalized event 与官方一致；禁用前推的敏感性验证仅 A/C 初始 INFO 差异；39 项 consumer 回归通过。
- **边界**：仅 memory stream、单机/单账户 $G、durable pull、explicit ACK、单个/数组 filter、by_start_time 的四个组合；未验证时间精度/时区/闰秒、删除/过期/purge 后的 FilteredState、by_start_sequence 的 filter 组合、ephemeral/push/ack-none/deliver group、file/集群；不是 1.0。
### 里程碑（S189，JetStream 消费者 deliver_policy last）

- **缺口**：`js_select_starting_sequence` 的 `deliver_policy=last` 带 filter 且当前无匹配消息时使用 `last_seq` 回退；上游 `selectStartingSeqNo` 将 `sseq=0` 钳制为 `FirstSeq`，导致 CONSUMER.INFO 的 delivered.stream_seq/ack_floor.stream_seq 相差 1（候选 1，参考 0）。
- **实现**：`last` 分支匹配消息为空时改为 `first_seq.max(1)`；空流返回 1，非空流返回 FirstSeq。`new`、`last_per_subject`、`by_start_sequence`、`by_start_time` 分支保持既有实现。
- **验证**：新增 websocket `consumer_deliver_policies_match_reference_nats_server`（S189A last+filter 无匹配：初始 INFO delivered 0/0、ack_floor 0/0，发布 match seq3 后拉取/ACK 为 1/3；S189B last 有匹配只取 seq3 m2；S189C new 仅取新 seq3；S189D last_per_subject 拉取 a2/b2）；1 normalized event 与官方一致；恢复 `last_seq` 回退的敏感性验证出现 a_info_initial/a_info_pending 差异；38 项 consumer 回归通过。
- **边界**：仅单机、单账户 $G、memory stream、durable pull、explicit ACK、单 filter subject/通配符；未验证 ephemeral、push、ack-none、deliver group、filter_subjects 数组、by_start 全边界、删除/过期/purge 后起点、消费者恢复、file、集群；不是 1.0。
### 里程碑（v0.551.1，S115 pause 测试等待窗口）

- **范围**：v0.551.0 标签 CI run 53036167628 在既有 `consumer_pause_suppresses_then_resumes_delivery_matches_reference_nats_server` 失败：reference 在 4s 等待内未恢复 push 交付（push_later=null），pull 请求 3s 过期返回 408；v0.551.0 main run 53036158572 成功，本地全量通过。v0.551.1 仅测试代码改动：`s115_pause_delivery_scenario` 的 pause_until 1.2s→3s、pull expires 3s→15s、push_later/pull_later 等待 4s→15s；生产代码、事件内容与计数（597/431/1077、188 场景/940 图）不变。
- **验证**：S115 定向连续 5 次通过（6.61s–6.63s）；全量 597 passed / 0 failed、参考差分 431/1077（official 428 + raw3）、188 场景/940 图；证据 `artifacts/verification/v0.551.1/native-windows/`。
### 里程碑（S188，JetStream 消息调度状态的文件快照持久化与重启恢复）

- **缺口**：`schedule_next`（`Active`/`Removed`）仅内存；file stream 自定义快照只保存消息/消费者，重启后映射为空，回退扫描会让目标删除后的下一时间或取消后的移除状态复活。
- **实现**：`PersistedFileStream` 新增 `#[serde(default)] schedule_next: Vec<PersistedFileScheduleState>`，保存 subject + `next`（Active RFC3339、Removed null）；仅保留当前含 `Nats-Schedule` 消息的 subject 并排序。载入恢复 Active/Removed，旧快照缺字段保持空映射；仍只读写候选自身的 JSON 快照，不读写上游 `sched.db`。
- **验证**：新增 websocket `schedule_state_survives_file_restart_matches_reference_nats_server`（S188A file `@every 8s`：哑消息 seq1/seq2、调度 seq3、首目标 seq4；compact seq3 后 2/3/4；删除目标 seq4 后 1/3/4；重启后立即/500ms 1/3/4；下一目标 seq5，最终 2/3/5；S188B `@every 2s` + 取消 seq4：删除取消与 compact 后 1/3/4；重启后多次检查均保持 1/3/4）；1 normalized event 与官方一致；禁用快照加载的敏感性验证出现 a_after_restart/a_after_restart_quiet/b_final_state 差异；测试以公开 compact 强制上游 `sched.db` 在重启前落盘。
- **边界**：仅 file stream、单机/单账户 $G、一次重启、@every 8s 与 2s；未验证 cron/@at 重启、目标删除后的重启、取消交错、多调度并发、消费者、source/TTL/rollup；候选快照非上游 filestore 格式，未实现 2 分钟脏索引窗口、强制/延迟写入阈值、THW/inflight；不是 1.0。
### 里程碑（S187，JetStream 调度取消状态在取消消息删除后的保留）

- **缺口**：S186 的 `schedule_next` 只保存下一时间；普通消息取消时删除映射，删除取消消息后旧调度消息重新成为最后一条，扫描回退到最新目标/初始到期并复活调度。
- **实现**：`JsStream.schedule_next` 改为 `HashMap<String, JsScheduleState>`；`JsScheduleState::Active(OffsetDateTime)` 表示活动调度，`Removed` 表示上游 `removeSubject`；`js_store_message` 在成功保留消息后更新：有效调度/目标时间戳写 `Active`，普通/无效调度与 purge 写 `Removed`；`STREAM.MSG.DELETE` 不修改；`js_fire_due_schedules` 遇到 `Removed` 跳过，仅缺失时回退；新调度覆盖为 `Active`。
- **验证**：新增 websocket 官方差分 `schedule_cancellation_survives_cancelling_message_delete_matches_reference_nats_server`（S187A @every 2s：首目标 seq2 后向调度 subject 发布普通取消 seq3，等待 2500ms 流 messages=2/first=1/last=3；删除 seq3 后再等待 2500ms 仍 messages=2/first=1/last=3，seq1 调度保留；新调度 seq4 触发目标 seq5，最终 messages=4/first=1/last=5；S187B */2 * * * * * 普通取消 seq3 删除前后均 messages=2/first=1/last=3）；1 normalized event 与官方 nats-server v2.15.4 一致；临时恢复普通消息删除映射时出现 a_after_delete/b_after_delete 与重新激活序号差异。
- **边界**：仅单机、单账户 $G、memory stream、单流单调度、@every 2s 与 */2 cron、raw CREATE/STREAM.INFO/MSG.DELETE；`Active`/`Removed` 仅内存、未写入自定义 file snapshot，file/重启/sched.db、首次触发前取消、TTL/PURGE/rollup/limits 删除取消消息、调度消息删除、消费者等未验证；不是完整 nats-server v2.15.4 1:1，1.0 未达到。
### 里程碑（S186，JetStream 重复调度状态在目标消息删除后的保留）

- **目标**：修复 S183/S184 边界：重复调度下一时间仅从最新目标消息推导，目标被删除后候选回退初始时间并立即补发；上游 `MsgScheduling` 按 subject 保存状态，删除目标不影响下一次触发。
- **实现**：`JsStream.schedule_next: HashMap<scheduler subject, OffsetDateTime>`（仅内存）；`js_schedule_initial_next` 计算 @at/@every/cron 首次到期（重复模式早于 now 从 now 重算）；`js_store_message` 在成功保留消息后按 trackMsgSchedule 更新/清除：有效调度写 subject、普通/无效清除、非 purge 时间戳更新 `Nats-Scheduler`、purge 清除 scheduler；`js_fire_due_schedules` 优先 `stream.schedule_next[message.subject]`，缺失回退最新目标/初始到期；`STREAM.MSG.DELETE` 不触碰映射。
- **验证**：新增 websocket `repeating_schedule_state_survives_target_delete_matches_reference_nats_server`（S186：A @every 2s 调度 seq1、首目标 seq2（s186a.work/job/X-Keep every/Nats-Scheduler s186a.jobs/Next timestamp）；删除 seq2 后 300ms messages=1/first=1/last=2（修复前候选立即补发并出现 a_after_delete 差异）；原定下一次到期目标 seq3，最终 messages=2/first=1/last=3；B cron */2 * * * * * 同样首目标 seq2 删除后 300ms 1/1/2，下一目标 seq3，最终 2/1/3），1 normalized event 与官方一致。临时忽略 `schedule_next` 的敏感性验证立即出现 `a_after_delete`/`b_after_delete` 差异。lib 80、WebSocket 152→153、总 595、参考 429/1075（official 426 + raw3）、186 场景/930 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询与 raw STREAM.MSG.DELETE；仅 @every 2s、cron */2 单流单调度；未验证目标被 TTL/PURGE/limits/rollup 删除、调度消息本身删除、多重复调度并发/交错、错过多个周期/长暂停、时钟跳变、DST/非 UTC、半秒/边界取整、极大 duration/溢出、STREAM.UPDATE 切换、消费者、source/TTL/rollup 组合、file 存储/重启/sched.db；`schedule_next` 仅内存未写入 file snapshot，file 重启回退最新目标/初始时间；普通消息取消后若该消息被删除，候选回退路径可能恢复触发（映射已清除）而未修复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；不是 1:1，1.0 未达到；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S185，JetStream 消息调度触发、消费者交付与 Purge 状态）

- **目标**：不新增生产逻辑，验证调度触发与现有 `js_purge_stream_consumers`/`js_push_new_messages`/pull waiter service 的集成：目标入库触发 `Nats-Schedule-Next: purge` 清除调度 subject 后，durable pull/push 消费者的 delivered、ack_floor、num_pending、num_ack_pending 与目标交付保持上游语义；覆盖无 filter、filter 相等、ack_policy=none、max_ack_pending=1。
- **实现**：无生产代码变更。S178/S179 的 `js_purge_stream_consumers` 与 S180–S184 调度触发已存在；S185 只新增测试与文档。
- **验证**：新增 websocket `scheduled_consumer_delivery_and_purge_matches_reference_nats_server`（S185：A 无 filter pull 未拉取，到期前 0/0/pending1，到期后流 messages=1/first=2/last=2、INFO delivered 0/1、ack_floor 0/1、pending1，拉取目标 seq2（s185a.work/job/reply）并 ACK 后 1/2、floor1/2、pending0；B 无 filter push 先交付 s185b.jobs（Nats-Schedule 头），后交付 s185b.work（Nats-Scheduler s185b.jobs），INFO delivered2/2、floor1/1、pending0、ack_pending1；C filter=s185c.jobs pull 已拉取 seq1 未 ACK（delivered1/1、floor0/0、ack_pending1），到期后 delivered1/2、floor1/2、ack_pending0（目标不匹配 filter）；D ack_policy=none pull 到期前 0/0/pending1，到期后 0/1、floor0/1、pending1，拉取目标后 1/2、pending0；E max_ack_pending=1 push 先交付调度消息占槽，purge 后交付目标，INFO delivered2/2、floor1/1、ack_pending1、max_ack_pending1），1 normalized event 与官方一致，未发现生产差异。lib 80、WebSocket 151→152、总 594、参考 428/1074（official 425 + raw3）、185 场景/925 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE/CONSUMER.CREATE、官方 async-nats request/pull/ACK、typed get_raw_message、STREAM.INFO/CONSUMER.INFO 轮询；仅 @at、UTC、deliver_policy=all；未验证 last/new/last_per_subject、ephemeral、deliver_group/queue、多消费者、filter 目标-only/部分/通配符 wider、workqueue/interest/headers_only、flow_control、rate_limit、ack_wait/backoff/redelivery/NAK、max_deliver、max_ack_pending 大于 1、真实 waiting pull 并发唤醒、创建时已有调度消息的不同交付策略、重启恢复；调度侧仍受 S180–S184 边界约束；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；不是 1:1，1.0 未达到；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S184，JetStream 消息调度 cron 六字段与预定义别名）

- **目标**：实现上游 6 字段 cron 与别名：second minute hour day-of-month month day-of-week；支持 `*`/`?`、范围、逗号、`/step`、`N/step`、月份/星期名称、starBit dom/dow OR/AND 与 5 年 next 上限；UTC（无时区或 `Nats-Schedule-Time-Zone: UTC`）可用；无效/不可达 10189，禁用 10188 优先；重复 cron 目标写 `Nats-Schedule-Next` 时间戳并保留调度消息。
- **实现**：`JsCronSchedule`（`js_cron_parse`/`js_cron_parse_field`/`js_cron_parse_value`/`js_cron_parse_uint`、`js_cron_add_one_month`/`js_cron_timestamp`/`js_cron_days_in_month`、`next_after`）；`JsSchedulePattern::Cron`、别名映射；发布校验 `next_after(now)` 可达性；`js_fire_due_schedules` 通过 `js_schedule_repeat_result` 对 cron/`@every` 共用 latest-target 状态与下一时间；目标写时间戳 Next，非 purge 不清除调度 subject。
- **验证**：新增 lib 单测 `cron_schedule_parser_and_next_match_upstream_vectors`（Go 1.27.5 运行上游 cron.go 生成 26 组 next-time + 7 组别名向量；4 种解析错误、April 31 不可达、时区规则；lib 79→80）；新增 websocket `scheduled_cron_repeating_matches_reference_nats_server`（S184A `*/2 * * * * *` 连续两次目标 seq2/seq3：subject s184a.work、payload cron-tick、X-Keep cron、Nats-Scheduler s184a.jobs、Nats-Schedule-Next=timestamp、调度 seq1 保留 cron 头/Nats-Rollup sub、messages=3/first=1/last=3；S184B `@yearly`、S184C `0 0 0 1 jan *`、S184D `0 0 12 * * *`+UTC 均成功存储 messages=1；E `* * * * *`、F `60 * * * * *`、G `0 0 0 * * 7`、H `*/0 * * * * *`、I `0 0 0 31 4 *` 均 400/10189；J/K 禁用+有效/无效 cron 均 400/10188，E–K messages=0），1 normalized event 与官方一致。lib 80、WebSocket 150→151、总 593、参考 427/1073（official 424 + raw3）、184 场景/920 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询；S184 未创建消费者；仅 UTC cron（无时区或 UTC 头），非 UTC IANA/DST 未实现；官方差分的实际触发仅 `*/2 * * * * *`，其余字段语义由 Go 向量单测覆盖；未验证分钟/小时/日/月/年真实跨度等待、DST、时钟跳变、半秒/边界取整、极大年份/duration/溢出、多 cron 并发/交错、source 更新、目标被 TTL/PURGE/DELETE/limits/rollup 删除后的状态、调度 subject 移除、file/重启、时间轮/sched.db 持久化、消费者/ack 策略、集群/leaf/gateway、typed async-nats 完整路径、多账户/慢消费者；候选以 10ms 全流扫描与最新目标消息推导替代上游时间轮，真实 Next 绝对时间未逐字比较；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；不是 1:1，1.0 未达到；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S183，JetStream 消息调度 @every 重复触发）

- **目标**：实现 `@every <Go duration>` 重复调度子集：间隔至少 1 秒、无时区头；首次到期按 `round(schedule time)+duration`；目标是 `Nats-Schedule-Next` 写入下一次 RFC3339 时间戳而非 purge，调度消息保留并继续触发；后续到期从最新目标的下一次时间推导，若早于 now 则跳到 `round(now)+duration`。
- **实现**：`JsSchedulePattern { At, Every }` 与 `js_parse_schedule_pattern`；`@every` 使用 `js_parse_go_duration`、最小 1s、拒绝时区；`js_schedule_round_second`；`js_fire_due_schedules` 构建 `latest_repeat_next`（带 `Nats-Scheduler` 与可解析 `Nats-Schedule-Next` 时间戳的最新目标），对最后一条 `@every` 调度计算 due/next；目标头写入时间戳（`@at` 仍 purge）；`js_store_message` 对非 purge 不清理调度 subject，调度消息保留。
- **验证**：新增 websocket `scheduled_every_repeating_matches_reference_nats_server`（S183：A `@every 2s` 调度 seq1 保留 @every 头/Nats-Rollup sub，连续两次触发目标 seq2/seq3 均 subject s183a.work/payload tick/X-Keep repeat/Nats-Scheduler s183a.jobs/Nats-Schedule-Next 为可解析时间戳、无调度头/rollup/TTL，流 messages=3/first=1/last=3；B `@every 500ms` → 400/10189 message schedules pattern is invalid；C `@every 0s` → 400/10189；D `@every 2s` + Time-Zone UTC → 400/10189；E 禁用调度 + `@every 2s` → 400/10188 message schedules is disabled；B–E messages=0），1 normalized event 与官方一致。lib 79、WebSocket 149→150、总 591、参考 426/1072（official 423 + raw3）、183 场景/915 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询；S183 未创建消费者；仅 `@every` 固定间隔（测试 2s），未实现 cron/预定义 cron、非 UTC/DST、错过多个周期/长暂停跳时、半秒取整边界、极大 duration/时间溢出、目标被 TTL/PURGE/DELETE/limits/rollup 删除后的状态、调度 subject 移除、source 在重复触发间更新、多重复调度并发/交错、重复目标 rollup 对既有目标消息/消费者影响、file/重启、时间轮持久化、消费者/ack 策略、集群/leaf/gateway、typed async-nats 完整路径、多账户/慢消费者；候选以 10ms 全流扫描与最新目标消息推导替代上游时间轮/sched.db，真实 `Nats-Schedule-Next` 绝对时间未逐字比较；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；不是 1:1，1.0 未达到；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（v0.545.1，S113 direct_get_multi_last 测试等待窗口）

- **范围**：v0.545.0 标签 CI run 52990678883 attempt 1/2 均在既有 `direct_get_multi_last_matches_reference_nats_server` 的 `tests/websocket.rs:17360` 处失败（`s111_direct_get_frames` 的 2s 单帧等待超时帧不含 payload，测试 `payload.unwrap()` panic）；v0.545.0 main run 52990668981 成功，S182 测试在两次标签 attempt 中通过，本地全量通过。v0.545.1 仅测试代码改动：`s111_direct_get_frames` 单帧等待 2s→15s，`payloads` 对缺 payload 帧给出字段与帧内容诊断；生产代码、事件内容、计数（590/425/1071、182 场景/910 图）不变。
- **验证**：S113 定向连续 3 次通过（11.22s/10.37s/14.34s）；全量 590 passed / 0 failed、参考差分 425/1071（official 422 + raw3）、182 场景/910 图；证据 `artifacts/verification/v0.545.1/native-windows/`。
### 里程碑（S182，JetStream 消息调度 Subject 最后一条消息所有权）

- **目标**：修复 S180/S181 扫描式调度的语义缺口：上游按 subject 跟踪调度，仅该 subject 最后一条消息可持有调度；同 subject 后续普通消息取消旧调度，同 subject 新调度替换旧调度，其他 subject 消息不影响。候选此前扫描所有消息，会错误触发被覆盖的旧调度。
- **实现**：`js_fire_due_schedules` 对每条流消息先 `stream.messages.values().rfind(|other| other.subject == message.subject)` 取同 subject 最后一条；若最后一条 `seq` 不等于当前消息 `seq` 则跳过，之后才进行 `Nats-Schedule`/`@at` 解析与 S181 source/TTL/rollup 触发；等价上游 `trackMsgSchedule` 的 `add`/`removeSubject` 与 `getScheduledMessages` 的 `loadLast(subj)`/`sm.seq != seq` 检查。
- **验证**：新增 websocket `scheduled_message_subject_ownership_matches_reference_nats_server`（S182：A 调度 seq1 @at T+2s、target s182a.work 后被同 subject 普通消息 seq2 覆盖；到期后无目标、流 messages=2/first=1/last=2，seq1 保留调度头/Nats-Rollup sub、seq2 为普通消息；修复前候选触发并清除 seq1/seq2；B 同 subject 新调度 seq2 @at T+1h，auto rollup 删除 seq1，无目标、messages=1/first=2/last=2，seq2 保留新调度；C 不同 subject s182c.other 普通消息 seq2 不取消，目标 seq3 subject s182c.work/payload still-scheduled/Nats-Scheduler s182c.jobs/Nats-Schedule-Next purge，清除 seq1、保留 seq2，messages=2/first=2/last=3），1 normalized event 与官方一致。lib 79、WebSocket 148→149、总 590、参考 425/1071（official 422 + raw3）、182 场景/910 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询；S182 未创建消费者；仅一次性 `@at`/UTC；未验证同 subject 消息到期同 tick 竞态、 sourced/republish/内部路径写入同 subject、STREAM.PURGE/DELETE/limits/rollup 移除调度 subject、source 被删除/覆盖、多调度并发、@every/cron 与重复调度重新登记、时间轮持久化、file/重启、消费者/ack 策略、集群/leaf/gateway、typed async-nats 完整路径、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；不是 1:1，1.0 未达到；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S181，JetStream 消息调度 Source 内容与 TTL/Rollup 透传）

- **目标**：修复 S180 边界：`Nats-Schedule-Source` 只校验不读取。按上游 `MsgScheduling.getScheduledMessages`，触发时先捕获调度 target/TTL/rollup/source，source 非空则用同流该 subject 最后一条消息的 headers/payload 作为目标内容，source 不存在回退调度自身内容；并验证有效 `Nats-Schedule-TTL`/`Nats-Schedule-Rollup` 透传以及 `allow_msg_ttl=false` 的 10166 拒绝。
- **实现**：`JsDueSchedule` 增加 source；`js_fire_due_schedules` 先读取调度原始 TTL/rollup，按 source 在 `stream.messages.values().rfind(subject == source)` 取最后消息内容（缺失回退调度 headers/payload），对所选内容剥离 `Nats-Schedule*`/`Nats-Expected-*`/`Msg-Id`/`TTL`/`Rollup`，追加 `Nats-Scheduler`、`Nats-Schedule-Next: purge` 与可选原始 TTL/rollup，经 `js_store_message` 存储并 `js_push_new_messages`；`js_store_message` 的 `Nats-Schedule-Next: purge` 分支清除调度消息并 `js_purge_stream_consumers`。
- **验证**：新增 websocket `scheduled_source_content_and_forwarding_match_reference_nats_server`（S181：A source v1 seq1、调度 seq2、source v2 seq3，source v2 含 X-Keep source；到期目标 seq4 subject s181a.work/payload source-v2/X-Keep source/Nats-Scheduler s181a.jobs/Nats-Schedule-Next purge、无调度头/TTL/rollup，调度 seq2 清除，流 messages=3/first=1/last=4；B source 缺失回退目标 payload own-content、X-Keep own，messages=1/first=2/last=2；C 调度 TTL 1h/rollup sub → 目标 Nats-TTL 1h/Nats-Rollup sub/payload forwarded，messages=1/first=2/last=2；D 调度 TTL 但 allow_msg_ttl=false → 400/10166 per-message TTL is disabled，messages=0），1 normalized event 与官方一致。lib 79、WebSocket 147→148、总 589、参考 424/1070（official 421 + raw3）、181 场景/905 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request/request_with_headers、typed get_raw_message、STREAM.INFO 轮询；S181 未创建消费者；仅一次性 `@at <RFC3339>`、UTC、同流精确 source；未验证 source 自身 `Nats-TTL`/`Nats-Rollup`/`Nats-Msg-Id`/`Nats-Expected-*`/`Nats-Schedule*` 剥离、source 到期/删除回退、source 与 TTL/rollup/republish/dedup 交互、多调度共享 source、目标 rollup 对既有目标消息/消费者的影响、@every/cron、非 UTC、时间轮持久化、消费者/ack 策略、file/重启、集群/leaf/gateway、typed async-nats 完整路径、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；不是 1:1，1.0 未达到；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S180，JetStream 消息调度 allow_msg_schedules 与一次性 @at 触发）

- **目标**：实现 `allow_msg_schedules` 发布期调度头校验与一次性 `@at` 调度触发：校验配置、`@at <RFC3339>`、UTC 时区、目标、调度 TTL/rollup、source 与 scheduler；无 `Nats-Rollup` 时自动补 `sub`；到期生成目标消息（剥离调度/期望头，追加 `Nats-Scheduler` 与 `Nats-Schedule-Next: purge`，透传调度 TTL/rollup），存入目标后清除调度 subject 并驱动消费者 purge；验证客户端以 `Nats-Schedule-Next: purge` + `Nats-Scheduler` 清除未来调度。
- **实现**：`js_validate_publish_schedule`（含 `js_parse_schedule_at`、`js_schedule_zone_supported`、`js_header_exists`）；发布路径在 subject delete marker TTL 钳制后、expected sequence 前调用，`Ok(Some)` 应用自动 `Nats-Rollup: sub`，错误经 `js_send_publish_error` 返回 400/10188–10223；`js_store_message` 在插入消息与 rollup/limits 后处理 `Nats-Schedule-Next: purge`，移除同流 subject 为 `Nats-Scheduler` 的其他消息、重算首尾序号/时间并调用 `js_purge_stream_consumers(stream, scheduler)`；后台 10ms tick 调用 `js_fire_due_schedules`，扫描到期 `@at`，以 `js_remove_headers_with_prefix` 剥离 `Nats-Schedule`/`Nats-Expected-`、删除 `Nats-Msg-Id`/`Nats-TTL`/`Nats-Rollup`，追加 `Nats-Scheduler`/`Nats-Schedule-Next: purge`/可选 TTL/rollup，经 `js_store_message` 存入目标并 `js_push_new_messages`；持久化条件纳入 `fired`。
- **验证**：新增 websocket `scheduled_message_at_runtime_matches_reference_nats_server`（S180：A 有效 @at T+2s 调度 seq1 自动带 Nats-Rollup: sub，到期后目标 seq2 subject s180a.work/payload job1/保留 X-Keep/带 Nats-Scheduler 与 Nats-Schedule-Next: purge、无调度头，流 messages=1/first=2/last=2；B disabled 10188；C 无效模式 10189；D 无效目标 10190；E 无效 TTL 10191；F 无效 rollup 10192；G 无效时区 10223；G2 UTC+@at 10189；H 无效 source 10203；I 无效 scheduler 10212；B–I 均 messages=0；J 客户端 purge + Nats-Scheduler 清除未来调度，messages=1/first=2/last=2），1 normalized event 与官方一致。lib 79、WebSocket 146→147、总 588、参考 423/1069（official 420 + raw3）、180 场景/900 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request/request_with_headers 发布、typed get_raw_message、STREAM.INFO 轮询；S180 未创建消费者（仅由既有 S178/S179 的 `js_purge_stream_consumers` 覆盖消费者语义）；仅实现/验证一次性 `@at <RFC3339>`，`@every`/cron/重复 `Nats-Schedule-Next` 时间戳与时间轮持久化未实现；时区仅 UTC；`Nats-Schedule-Source` 仅发布期校验、触发时不从 source 加载内容；有效调度 TTL/rollup 目标头透传未探针；消费者、filter/ack 策略、redelivery/ack_wait/NAK、调度与 SDM/TTL/limits/dedup/republish/no_ack/sealed 组合、STREAM.UPDATE 切换、file/重启、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者未验证；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；不是 1:1，1.0 未达到；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S179，JetStream Nats-Rollup 消费者 purge 语义）

- **目标**：修复 S178 记录的既有差异：用户发布带 `Nats-Rollup: sub` 的消息时，候选以“移除旧消息 + terminate pending”代替上游 `consumer.purge`，导致从未交付旧消息的 pull 消费者 rollup 后 `delivered 0/0`、`ack_floor 0/0`（参考 0/1、0/1）。
- **实现**：`js_store_message` rollup sub 分支记录 `rollup_sub_purge` 并仅移除同 subject 旧消息（不再手工 terminate pending）；插入新消息、limits、更新 `last_seq/last_ts/first_seq/first_ts` 与 dedup 之后调用 `js_purge_stream_consumers(stream, subject)`（等价上游先 StoreMsg 后 `processJetStreamMsgWithRollup(subject, rollupSub, keep=1)` → purgeLocked → consumer.purge，helper 使用已含新消息的流状态）；rollup all 分支保持既有 `clear + js_purge_all_consumers`（差分确认一致）。
- **验证**：新增 websocket `rollup_consumer_purge_semantics_match_reference_nats_server`（S179：S179A pull：v1 后 0/0、pending1；rollup sub v2 后流 messages=1/first=2/last=2、INFO delivered 0/1、ack_floor 0/1、num_pending 1；拉取 v2/ACK 后 1/2；S179B push：p1 交付 1/1，rollup sub 后 p2 交付 2/2、ack_floor 1/1、num_ack_pending 1；S179C rollup all：v1/v2 后 pending2，v3 后流 messages=1/first=3/last=3、INFO delivered 0/2、ack_floor 0/2、num_pending 1；拉取 v3/ACK 后 1/3），1 normalized event 与官方一致。lib 79、WebSocket 145→146、总 587、参考 422/1068（official 419 + raw3）、179 场景/895 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、raw CONSUMER.CREATE durable pull/push（deliver all、explicit、无 filter）、官方 async-nats request 发布带 `Nats-Rollup` 头；同 subject 多于两条、多 subject 交错、大小写/空白/非法 rollup 值再差分、rollup 与 max_msgs/max_bytes/max_msgs_per_subject/discard new 同时触发、filter 消费者 purge 分支、ack-none/workqueue/interest/headers_only、redelivery/ack_wait/NAK、rollup 与 TTL/SDM、STREAM.UPDATE 切换 allow_rollup_hdrs、file/集群/typed/多账户/慢消费者未验证；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；不是 1:1，1.0 未达到；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S178，JetStream 删除标记消费者语义与同 subject 分批到期）

- **目标**：补齐 S177 删除标记的消费者语义：marker 写入触发 rollup sub purge（keep=1）时消费者 `next_seq`/`delivered_stream_seq`/`ack_floor_stream_seq` 与 pending 按 `consumer.purge` 推进；验证同 subject 多条消息仅最后一条到期生成 marker；验证 `KV-Operation: PURGE` 消息作为 marker 到期仅删除。
- **实现**：抽取 `js_purge_stream_consumers(stream, purge_subject)`（原 STREAM.PURGE 处理器内联 `consumer.purge` 等价逻辑），处理器改为调用该 helper；`js_expire_stream` 插入 marker、重算 `first_seq/first_ts` 后调用 helper；marker 创建条件已是“无同 subject 其他消息”；`js_is_subject_delete_marker` 已含 KV-Operation PURGE 判据。
- **验证**：新增 websocket `subject_delete_marker_consumers_and_repeated_subject_match_reference_nats_server`（S178：S178A durable pull C178A marker pending 后 delivered 0/1、ack_floor 0/1、num_pending 1，marker 拉取头/ACK 后 1/2；S178B durable push C178B 交付 p1 1/1、marker 2/2、ack_floor 1/1；S178C 同 subject m1 TTL 2s/m2 TTL 4s：m1 到期无 marker、m2 到期生成 marker seq3 并最终删除；S178D KV-Operation: PURGE 到期无新 marker），1 normalized event 与官方一致。lib 79、WebSocket 144→145、总 586、参考 421/1067（official 418 + raw3）、178 场景/890 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、raw CONSUMER.CREATE 的 durable pull/push（deliver all、explicit、无 filter）；带 filter 消费者的 equal/subset 与 wider purge 分支（helper 逻辑同上游但未探针）、ack-none/workqueue/interest/headers_only 消费者、marker redelivery/ack_wait/NAK、多消费者混合/priority/rate limit、push 对 marker ACK 后状态、同 subject 两条同时到期、marker 到期时消费者、带消费者的 KV-Operation PURGE、普通用户 `Nats-Rollup: sub`（非 marker）的消费者游标（`js_store_message` rollup 分支未改）、STREAM.UPDATE 切换 SDM TTL、file/重启/versioning/mirror/source/cluster/typed/多账户/慢消费者未验证；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；不是 1:1，1.0 未达到；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S177，JetStream StreamConfig subject_delete_marker_ttl 运行期删除标记）

- **目标**：实现 `subject_delete_marker_ttl` 运行期：消息 TTL 小于 SDM TTL 时按上游改写 `Nats-TTL` 头；消息到期时若为 subject 最后一条且不是 marker，生成带 `Nats-Marker-Reason: MaxAge`、`Nats-TTL: SDM 时长`、`Nats-Rollup: sub` 的空 payload marker；marker 到期仅删除。
- **实现**：`js_is_subject_delete_marker`（Nats-Marker-Reason 非空或 KV-Operation: PURGE）；`js_remove_header`/`js_set_header` 复刻 `removeHeaderIfPresent`/`genHeader`；发布路径 TTL 钳制（SDM 整秒数>0、`max_msgs_per_subject != 1`、ttl>0 且小于下限时改写为整数秒）；`js_expire_stream` 返回 marker subject 列表，到期升序移除并终止 pending，非 marker 且无同 subject 其他消息时以 `next_seq` 插入 marker；后续 marker 到期仅删除；后台 tick、`handle_js_api` 扫描与 `js_expire_for_subject` 通知 push 消费者；后台变更判定含 messages.len/last_seq/next_seq。
- **验证**：新增 websocket `subject_delete_marker_runtime_matches_reference_nats_server`（S177：S177A TTL 1s→头改写 2、到期生成 marker（Nats-TTL 2s/MaxAge/sub、空 payload）、marker 到期 messages=0/first=3/last=2；S177B max_age=1s 到期生成 marker 并最终删除；S177C TTL=3s 不钳制），1 normalized event 与官方一致。lib 79、WebSocket 143→144、总 585、参考 420/1066（official 417 + raw3）、177 场景/885 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats Nats-TTL 发布与 typed get_raw_message、STREAM.INFO 轮询；同 subject 多条消息分批到期/sdm.pending 2s 去重、max_msgs_per_subject=1、marker 经 sourced processJetStreamMsg 的 transform/republish/limits/counter 完整路径、KV-Operation PURGE 判定探针、消费者对 marker 的交付/pending/ack floor、STREAM.UPDATE 切换、file/重启/versioning/mirror/source/cluster/typed/多账户/慢消费者未验证；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；不是 1:1，1.0 未达到；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S176，JetStream StreamConfig sealed 与拒绝发布核心投递）

- **目标**：实现 `StreamConfig.sealed` 发布拒绝运行期，并修正 JetStream 拒绝/重复时原消息漏投核心订阅的差异：上游 `processInboundClientMsg` 独立匹配核心订阅与流内部订阅，JS 结果不影响核心投递。
- **实现**：`publish_client_message` 的 `stream_target` 增加 sealed；匹配流后、任何 JetStream 校验前调用一次 `publish_with_responders`（allow_no_responders=false，保持原 reply/headers/payload），成功路径移除第二次投递；sealed 流在 counter/TTL/expected-sequence 校验前调用 `js_send_publish_error(400, 10109, "invalid operation on sealed stream")` 并返回（no_ack helper 静默），不存储。
- **验证**：新增 websocket `sealed_stream_and_core_delivery_of_rejected_publishes_match_reference_nats_server`（S176：S176A 创建/发布入库/核心投递/INFO；STREAM.UPDATE sealed 强制字段；sealed 发布错误且核心仍收到、INFO 保持；MSG.GET seq1；DELETE/PURGE 400/10109；解封 400/10052；S176B 同 Nats-Msg-Id 重复：duplicate PubAck、核心收到第二条、messages=1；S176C max_msg_size=4 发布 9B：错误、核心仍收到、messages=0），1 normalized event 与官方一致。lib 79、WebSocket 142→143、总 584、参考 419/1065（official 416 + raw3）、176 场景/880 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE/UPDATE/MSG.DELETE/PURGE/MSG.GET、官方 async-nats 核心订阅与 request；sealed+no_ack 组合、file 大小检查与 fast/atomic batch 的 sealed 优先级、sealed 消费者/DIRECT.GET/mirror/source/重启恢复、queue 订阅者与 no_echo/权限交互、source/mirror 内部发布核心投递未验证；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；不是 1:1，1.0 未达到；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S175，JetStream StreamConfig no_ack 发布响应抑制）

- **目标**：实现 `StreamConfig.no_ack` 运行期语义：`no_ack=true` 的流不发送任何发布响应（成功 PubAck、duplicate、全部发布错误），但消息仍入库、原消息仍核心投递（保留 reply），消费者信号与 republish 照常。
- **实现**：`js_send_publish_error` 首部读取流 `no_ack` 为 true 直接返回；expected last subject sequence 的 10071/10193 直发响应读取流 `no_ack` 跳过；`publish_config` 元组新增 `no_ack`，rejection 与 duplicate 响应分支加 `!no_ack` 守卫；成功 PubAck（含 counter val）入库后读取流 `no_ack` 跳过 `publish_internal`；判定/入库/核心投递/消费者/republish 不变。
- **验证**：新增 websocket `no_ack_stream_publish_responses_match_reference_nats_server`（S175，raw CREATE + 官方 async-nats 固定 inbox + `publish_with_reply`/`publish_with_reply_and_headers`：no_ack 成功/expected stream/expected last subject sequence/重复均 300ms 无响应且消息仍入库；no_ack=false 的 PubAck 与 10060 错误对照），1 normalized event 与官方一致。lib 79、WebSocket 141→142、总 583、参考 418/1064（official 415 + raw3）、175 场景/875 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、核心订阅与固定 inbox；STREAM.UPDATE 切换 no_ack、逐项 counters/TTL/size/limits 错误（共享 helper 守卫已覆盖但未逐项探针）、atomic/fast batch 与 429 队列响应、no_ack + subjects `>`、file/mirror/source/cluster/typed/多账户/慢消费者未验证；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；不是 1:1，1.0 未达到；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S174，JetStream StreamConfig republish 运行期重新发布）

- **目标**：实现 `StreamConfig.republish` 的运行期重新发布：消息入库后按 src→dest transform 改写 subject，附加 `Nats-Stream/Nats-Subject/Nats-Sequence/Nats-Time-Stamp/Nats-Last-Sequence` 头（headers_only 加 `Nats-Msg-Size` 且空 payload），通过内部发布路径进入核心订阅，并可被其他流捕获。
- **实现**：`js_store_message` 返回 `JsStoreOutcome { stream, seq, stored_subject, republish }`；输入 transform 后读取 `config.republish`，`js_transform_subject(src, dest, stored_subject)`，仅当目标为合法发布 subject 且非 `js_reserved_deliver_subject` 时重发布；存储前取同 subject 仍存在消息最大 seq 作为 `Nats-Last-Sequence`；新增 `js_republish_headers`（保留原头 + 追加 Nats-*，headers_only 追加 `Nats-Msg-Size`）；新增 `js_internal_publish_client`（伪 `ClientShared` id `u64::MAX`）并以 `publish_client_message` 递归发布（无 reply），原消息核心投递保持。
- **验证**：新增 websocket `republish_runtime_matches_reference_nats_server`（S174，raw CREATE + 官方 async-nats：基本变换/用户头/精确 subject 上一条序号、headers_only、src 不匹配、非法发布 subject/保留目标抑制、空源默认 `>` + dest 尾部 `>`、`{{right(1,3)}}` 映射、跨流捕获），1 normalized event 与官方一致。lib 79、WebSocket 140→141、总 582、参考 417/1063（official 414 + raw3）、174 场景/870 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE、核心订阅；`STREAM.UPDATE` 切换 republish、输入 transform 隐式 republish、其他映射函数在 republish 运行期、同目标多流捕获、republish 头在捕获流的再入站处理、file/mirror/source/cluster/typed/多账户/慢消费者未验证；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；不是 1:1，1.0 未达到；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S173，JetStream 消费者 ack_policy=none 交付语义）

- **目标**：修复 S172 发现的既有差异：ack_policy=none 的 pull consumer 不交付；并修正 push ack-none 的 ack_floor 与"创建时已有兴趣不驱动历史交付"。
- **实现**：`js_consumer_next`：ack_none 可用名额 `usize::MAX`、不写 pending、ack_floor 置为交付值（保留 ACK reply）；`js_push_deliver`：ack_none 交付推进 ack_floor；CONSUMER.CREATE：`push_bound_at_creation` 为真时立即 `js_push_deliver`；`tests/jetstream.rs` KV ordered consumer ack_floor 断言更新为上游语义（2/5）。
- **验证**：新增 websocket `ack_none_pull_and_push_consumer_delivery_matches_reference_nats_server`（S173，durable pull ack-none：发布 2 条→批量交付/INFO/再次拉取 404/发布第 3 条→交付/INFO；durable push ack-none：先订阅后创建→立即交付历史 2 条/INFO/发布第 3 条→交付/INFO；1 normalized event 与官方一致）；lib 79、WebSocket 140、总 Rust 581、ref 416/1062（official async-nats 413 + raw3）、173 场景/865 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE/INFO、官方 async-nats 核心订阅/request、durable pull/push、ack_policy=none、deliver_policy=all、max_ack_pending 缺省；未验证其他 deliver_policy、filter、ephemeral、WorkQueue+none、headers_only/headers、flow control/rate limit/heartbeat/priority、max_ack_pending>0 且 none、无 no_wait 等待、ACK 控制帧、typed/file/集群/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S172，JetStream StreamConfig subject_transform 运行期输入变换）

- **目标**：实现输入 `subject_transform` 的运行期行为：消息进入流后按 transform 改写 subject 存储/交付，核心订阅保持原始 subject；覆盖 wildcard/$N/partition FNV-1a/split/slice/left/right/fwc 尾、不匹配原样与字面量 dest。
- **实现**：新增 `js_fnv32a`、`js_transform_subject`、`js_transform_tokenized_subject`、`js_stream_input_subject`；`JsMappingFunction` 恢复 `int_arg`/`string_arg`；`js_store_message` 返回 `(stream, seq, stored_subject)` 并在流匹配后应用变换；调用方 `js_push_new_messages` 用 stored_subject；修正 splitFromRight/sliceFromRight 词首大小写位置。
- **验证**：新增 websocket `input_subject_transform_runtime_matches_reference_nats_server`（S172，15 个变换用例：raw CREATE + 核心订阅 + `client.request` 发布/ACK + STREAM.MSG.GET + explicit ACK pull 交付；1 个 normalized event 与官方一致）；lib 79、WebSocket 139、总 Rust 580、ref 415/1061（official async-nats 412 + raw3）、172 场景/860 图。
- **边界**：仅单机、单账户 `$G`、memory stream、单流匹配、raw CREATE、核心订阅/request/MSG.GET、explicit ACK pull；仅输入 transform，`republish` 运行期与 strict import 未实现；random 运行期使用 fastrand 不参与差分；空分隔符/非 ASCII 字节切分/多流同时匹配/typed/file/集群/慢消费者未验证；测试中发现 pull consumer `ack_policy=none` 且 `max_ack_pending=0` 时候选不交付（既有差异，本轮未修复）。其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S171，JetStream StreamConfig mirror 与 sources 跨流语义校验）

- **目标**：补齐 S170 标注为边界、需要查询已存在流的 checkStreamCfg mirror/source 语义：mirror/source max_msg_size、mirror_direct 继承与 pedantic、external deliver/api 前缀校验与 streamSubs 重叠、source/mirror 环检测、source null 元素。
- **实现**：新增 `js_stream_source_subjects`、`js_stream_graph_node`、`js_validate_stream_cross_stream`；`handle_js_api` 的 STREAM.CREATE 读取 payload `pedantic` 并在 subjects 重叠检查后调用，`config.mirror_direct` 可被继承值覆盖。
- **验证**：新增 websocket `stream_mirror_and_sources_cross_stream_semantics_match_reference_nats_server`（S171，5 个 setup 流 + 21 个 raw STREAM.CREATE：7 成功 + 14 错误；7 个 STREAM.INFO 投影；1 个 normalized event 与官方一致）；lib 79、WebSocket 138、总 Rust 579、ref 414/1060（official async-nats 411 + raw3）、171 场景/855 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE/INFO、默认 strict；未实现集群 stream assignment 查询、file 存储目标流、external 在集群/账户映射中的实际行为、STREAM.UPDATE 路径的 mirror/source 跨流校验与 mirror_direct 继承、mirror 不可更新错误、mirror/source 运行期复制/溯源；未验证 typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S170，JetStream StreamConfig mirror 与 sources 语义校验）

- **目标**：补齐 S169 标注为边界的 checkStreamCfg mirror/source 配置内在语义：mirror 互斥与 flag、consumer 规则、filter+transforms、marker TTL、transform 校验/重叠、资产名；sources 重复/资产名/filter/transform/重叠/consumer/schedules；`composeIName`/`composeCName` 去重键与 `duplicate_window` 默认条件。
- **实现**：新增 `js_subject_is_literal`、`js_source_compose_iname`、`js_source_compose_cname`、`js_validate_stream_source_semantics`；`js_parse_create` 在 S164 特性检查后调用；`duplicate_window` 默认与末尾兼容归一化块改为仅在无 mirror/sources 时补（显式 0 删除），pedantic duplicate 默认检查同条件。
- **验证**：新增 websocket `stream_mirror_and_sources_semantics_match_reference_nats_server`（S170，37 个 raw STREAM.CREATE：8 成功 + 29 错误；8 个 STREAM.INFO 投影；1 个 normalized event 与官方一致）；lib 79、WebSocket 137、总 Rust 578、ref 413/1059（official async-nats 410 + raw3）、170 场景/850 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE/INFO、默认 strict；未实现需要查询其他流的 max_msg_size/mirror_direct 继承/pedantic、external prefix 校验与重叠、环检测、source null 元素语义、UPDATE 路径；未实现 mirror/source 运行期复制/溯源；未验证 typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S169，JetStream StreamConfig mirror 与 sources 嵌套解码）

- **目标**：补齐 `mirror`（`*StreamSource`）与 `sources`（`[]*StreamSource`）嵌套类型解码、严格嵌套未知键、null/空数组归一化、subjects 默认条件与 mirror-with-subjects 语义。
- **实现**：新增 `js_stream_source_unknown_field`（mirror/sources 的 StreamSource 与 transform/external/consumer 嵌套严格扫描）与 `js_validate_stream_source_fields`（name/filter_subject string、opt_start_seq uint64、opt_start_time *time.Time/RFC3339、subject_transforms、external、consumer 类型与归一化）；`js_validate_stream_create_config_fields` 末尾校验 mirror/sources 顶层与元素（sources 元素错误无 Go struct field 短语）；`js_parse_create` subjects 默认仅在无 mirror 且无非空 sources 时执行，mirror 存在且 subjects 非空 → 400/10034；末尾删除 mirror:null、sources:null/[]。
- **验证**：新增 websocket `stream_mirror_and_sources_decoding_matches_reference_nats_server`（S169，36 个 raw STREAM.CREATE：13 成功 + 23 错误；13 个 STREAM.INFO 投影；1 个 normalized event 与官方一致）；lib 79、WebSocket 136、总 Rust 577、ref 412/1058（official async-nats 409 + raw3）、169 场景/845 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE/INFO、默认 strict；未实现 mirror/source 运行期复制/溯源、资产名/重复 source/filter 与 transforms 互斥与重叠/consumer 规则/external 前缀/schedules 与 marker 限制/mirror_direct 继承等 checkStreamCfg 语义；未验证 `STREAM.UPDATE`、mirror/sources 运行期、typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S168，JetStream StreamConfig subject_transform 映射函数与 ValidateMapping 完整校验）

- **目标**：补齐 S167 标注为边界的 `ValidateMapping`/`NewSubjectTransform` 完整配置校验：`$N` 旧式占位符、mustache 映射函数（wildcard/partition/splitFromLeft/splitFromRight/sliceFromLeft/sliceFromRight/right/left/split/random）参数与索引校验、account 函数拒绝、`>` 之后 token、dest pwc/fwc 不匹配、源无通配符时的函数限制及精确 10156 文案。
- **实现**：新增 `js_subject_info`、`js_mapping_function_token`、`js_mapping_function_args`（词首大小写规则）、`js_mapping_args`、`js_mapping_parse`、`js_is_account_mapping_function`、`js_mapping_known_function`、`js_validate_mapping`、`js_new_subject_transform_error`；`js_parse_create` 的 transform 改用 `js_validate_mapping`（400/10156 `stream transform: <err>`），republish 改用 `js_new_subject_transform_error`（500/10052 通用文案）；新增 lib 单测 `subject_transform_mapping_validation_matches_upstream_rules`。
- **验证**：新增 websocket `stream_transform_mapping_function_validation_matches_reference_nats_server`（S168，26 个 raw STREAM.CREATE：12 成功 + 14 错误；6 个 STREAM.INFO 投影；1 个 normalized event 与官方一致）；lib 79、WebSocket 135、总 Rust 576、ref 411/1057（official async-nats 408 + raw3）、168 场景/840 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE/INFO、默认 strict、配置期校验；消息实际变换/转发（partition hash/random、left/right、split、slice 输出）与 strict import 变换未实现；未验证非 strict/异常参数极端值、`$0`/负索引、多字节字符、`STREAM.UPDATE`、mirror/sources、typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S167，JetStream StreamConfig subject_transform 与 republish 语义校验）

- **目标**：补齐 S166 标注为边界的 `subject_transform`/`republish` 语义：transform 源/目标 subject 校验与 `NewSubjectTransform` 合法性、republish 空 src 归一化与 pedantic、隐式变换、循环检测与 republish transform 文案。
- **实现**：`js_new_subject_transform_valid`（src 空等价 `>`、dest 不含 `*` token、src/dest 的 `>` 存在性一致）；`js_parse_create` 末尾在 subjects 校验后执行：transform 源非法 → 400/10155 `stream transform source: invalid subject <src>`；目标非法 → 400/10156 `stream transform: invalid mapping destination: invalid transform`；精简 transform 失败 → 400/10156 `stream transform: invalid subject`；republish 空 src 非 pedantic → `>`、pedantic → 400/10157 `pedantic mode: republish source can not be empty`；`>`→`>` 且单 subject 等于 transform src：pedantic → 400/10157 `pedantic mode: implicit republish based on subject transform`，否则 src/dest 替换为 transform dest；`js_subjects_collide(dest, subject)` → 500/10052 `stream configuration for republish destination forms a cycle`；republish `NewSubjectTransform` 失败 → 500/10052 `stream configuration for republish with transform from '<src>' to '<dest>' not valid`；归一化 src/dest 写回 republish。
- **验证**：新增 websocket `stream_transform_and_republish_semantics_match_reference_nats_server`（S167，16 个 raw STREAM.CREATE：5 成功 + 11 错误；5 个 STREAM.INFO 投影；1 个 normalized event 与官方一致），lib 78、WebSocket 134、总 Rust 574、ref 410/1056（official async-nats 407 + raw3）、167 场景/835 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE/INFO、默认 strict；`js_new_subject_transform_valid` 仅实现本轮规则，未实现 `ValidateMapping` 完整映射函数 token（`$1` 等占位符、`split`/`slice`/`left`/`right`/`random`/`partition`/`wildcard` 函数与参数索引）及 `NewSubjectTransform` 完整通配符 token 数量/位置规则；未验证 transform/republish 实际消息变换与转发、UPDATE、mirror/sources、typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S166，JetStream StreamConfig subject_transform 与 republish 嵌套解码）

- **目标**：补齐 `subject_transform`（`SubjectTransformConfig`：`src`/`dest` string，无 omitempty）与 `republish`（`RePublish`：`src`/`dest` string、`headers_only` bool，前两者字段 omitempty 规则不同）的类型错误路径、严格嵌套未知键与 null/缺失字段投影归一化；映射/循环语义明确为边界。
- **实现**：`js_validate_stream_create_config_fields` 末尾新增 transform/republish 校验：非对象 → 10025 `Go struct field StreamConfigRequest.subject_transform of type server.SubjectTransformConfig` / `... republish of type server.RePublish`；字段类型 → `subject_transform.src|dest of type string`、`republish.src|dest of type string`、`republish.headers_only of type bool`；缺失/null 的 transform src/dest 写入 `""`；republish 缺失/null dest 写入 `""`，null src/headers_only 删除。`js_stream_create_unknown_field` 扩展 strict 下 transform（src/dest）与 republish（src/dest/headers_only）嵌套键扫描。`js_parse_create` 末尾删除 null 的 subject_transform/republish。
- **验证**：新增 websocket `stream_config_transform_and_republish_decoding_matches_reference_nats_server`（S166，17 个 raw STREAM.CREATE：6 成功 + 11 错误；6 个 STREAM.INFO 投影，含合法 transform 字面量与 2→2 token 通配符映射、headers_only、null 省略），1 个 normalized event 与官方一致；lib 78、WebSocket 133、总 Rust 573、ref 409/1055（official async-nats 406 + raw3）、166 场景/830 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE/INFO、默认 strict；未实现/未验证 transform 的 `IsValidSubject`/`ValidateMapping`/`NewSubjectTransform`（探测确认 `s166b.*`→`s166b.out.*` 被 10156 `stream transform: invalid subject` 拒绝）、republish 的空 src→">"、pedantic、循环检测与 `NewSubjectTransform` 文案、缺失字段/非严格/大小写字段名的投影细节、UPDATE、mirror/sources、typed async-nats、file/cluster、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S165，JetStream StreamConfig placement 解码与 preferred 限制）

- **目标**：补齐 `Placement`（`cluster` string、`tags` []string、`preferred` string）的 Go 类型错误路径、严格嵌套未知键、零点/空数组归一化与 `preferred server not permitted in placement` 语义。
- **实现**：`js_validate_stream_create_config_fields` 末尾新增 placement 校验：非对象 → 10025 `Go struct field StreamConfigRequest.placement of type server.Placement`；cluster/preferred 非 string → `placement.cluster|preferred of type string`；tags 非数组 → `placement.tags of type []string`；元素非 string → `StreamConfigRequest.placement.tags.<index> of type string`；null tags 元素→`""`。`js_stream_create_unknown_field` 扩展 strict 下 placement 嵌套键（cluster/tags/preferred），并修复 consumer_limits 查找使用 `?` 导致 placement 扫描不可达的问题。`js_parse_create` 末尾（persist async 之后）归一化：移除 null placement、空串/null cluster/preferred、tags:null；`tags:[]` 保留空 placement 对象；`{}`/全空字段移除 placement；非空 preferred → 500/10052 `preferred server not permitted in placement`。
- **验证**：新增 websocket `stream_config_placement_decoding_matches_reference_nats_server`（S165，20 个 raw STREAM.CREATE：8 成功 + 12 错误；8 个 STREAM.INFO 投影，含 tags:[]→{}、tags:[null]→[""]、空串/空对象/null 省略、preferred 500/10052），1 个 normalized event 与官方一致；lib 78、WebSocket 132、总 Rust 572、ref 408/1054（official async-nats 405 + raw3）、165 场景/825 图。
- **边界**：仅单机、单账户 `$G`、memory stream、raw CREATE/INFO、默认 strict；未验证 placement 在集群中的调度语义、tags 非 ASCII/重复、preferred 与其他错误组合优先级、非严格嵌套未知键（候选只在 strict 执行嵌套检查）、大小写字段名、UPDATE placement 归一化、其他嵌套结构（mirror/sources/subject_transform/republish）、typed async-nats、file/cluster、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S164，JetStream Stream 特性约束矩阵与检查顺序）

- **目标**：用官方差分核对 sealed、mirror_direct 无 mirror、deny_purge+allow_rollup_hdrs、counter 4 项、discard_new_per_subject 2 项、schedules、async persist 3 项的 500/10052 文案与首错顺序，并修正候选检查顺序。
- **实现**：`js_parse_create` 解码校验后新增 sealed（提前）与 mirror_direct 无 mirror 检查；checkStreamCfg 顺序对齐为 deny_purge&&allow_rollup → counter（移到 discard_new_per_subject 前）→ discard_new_per_subject → marker TTL → allow_msg_schedules（移到 persist async 前）→ persist_mode=async；保留 schedules/marker 自动归一化。
- **验证**：新增 websocket `stream_config_feature_constraints_match_reference_nats_server`（S164，21 个 raw STREAM.CREATE：5 成功 + 16 错误；5 个 STREAM.INFO 投影，含 sealed_with_rollup、counter_discard_new_per_order、schedules_discard_and_persist_order 首错顺序），1 个 normalized event 与官方一致；lib 78、WebSocket 131、总 Rust 571、ref 407/1053（official async-nats 404 + raw3）、164 场景/820 图。
- **边界**：仅单机、单账户 `$G`、raw CREATE/INFO、默认 strict；成功流 memory，persist 错误探针 file；未验证真实 mirror 下 mirror_direct（候选 mirror/sources 未实现）、counter 与 batched/discard_new_per 合法组合、marker 全组合、schedules+persist 合法组合、max_msgs_per_subject 语义、UPDATE 特性变更限制、非严格、typed async-nats、file 存储行为、cluster、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S163，JetStream Stream 版本元数据与所需 API level 归一化）

- **目标**：对齐 `setStaticStreamMetadata`/`setDynamicStreamMetadata` 的 `_nats.level`（5）、`_nats.ver`（2.15.4）、`_nats.req.level`（按 TTL/marker=1、counter/atomic/schedules/async persist=2、batched=4、默认 0 取最大值）以及伪造 `_nats.*` 的删除/覆盖语义。
- **实现**：`js_required_api_level` 从仅 0/1 扩展为：`allow_batched` → 4；`allow_msg_counter`/`allow_atomic`/`allow_msg_schedules`/`persist_mode=async` → 2；`allow_msg_ttl` 或 `subject_delete_marker_ttl>0` → 1；否则 0。结合 S162 的 `_nats.level`/`_nats.ver` 删除与 `_nats.req.level` 覆盖（末尾写入 5/req.level/2.15.4），INFO metadata 与上游一致。
- **验证**：新增 websocket `stream_metadata_required_api_level_matches_reference_nats_server`（S163，12 个 raw STREAM.CREATE 全部成功 + 12 个 STREAM.INFO 投影，含 file+async persist、atomic+batched、ttl+atomic、ttl+schedules、伪造 `_nats.*` 与 team），1 个 normalized event 与官方一致；lib 78、WebSocket 130、总 Rust 570、ref 406/1052（official async-nats 403 + raw3）、163 场景/815 图。
- **边界**：仅单机、单账户 `$G`、raw CREATE/INFO、默认 strict；11 个 memory 流 + 1 个 file+async persist 流（只验证创建与 INFO 投影，不验证异步持久化）。未验证 counter 与 TTL/schedules/discard=new 的非法组合、mirror/sources 的 required level、UPDATE 的 `copyStreamMetadata` 语义、CREATE/INFO 之外 API 响应的 `_nats.*`、`supportsRequiredApiLevel` 的离线/升级语义、非严格、typed async-nats、cluster、多账户/tier；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S162，JetStream Stream name/description/metadata 长度与 replicas 校验）

- **目标**：补齐 `checkStreamCfg` 与 handler 对 name 资产名/路径分隔符/长度 255、description 4096、metadata 131072（含 `_nats.req.level`）和 replicas 0→1/>5/<0 的校验。
- **实现**：`js_parse_create` 在 10056 后新增 `name.contains(['/', '\\'])` → 400/10128 `Stream name can not contain path separators`；在 `js_validate_stream_create_config_fields` 后新增 `js_is_valid_asset_name`（500/10052 `stream name is required and can not contain '.', '*', '>', '\', '/'`）、`name.len()>255`（`stream name is too long, maximum allowed is 255`）、description>4096（`stream description is too long, maximum allowed is 4096`）、metadata 删除请求中的 `_nats.level`/`_nats.ver` 后以键值长度 + `"_nats.req.level".len() + js_required_api_level(&config).len()` 计算总长，>131072 → `stream metadata exceeds maximum size of 131072 bytes`；replicas >5 → 500/10052 `maximum replicas is 5`，<0 → 400/10133 `replicas count cannot be negative`。
- **验证**：新增 websocket `stream_config_name_description_metadata_replicas_match_reference_nats_server`（S162，14 个 raw STREAM.CREATE：5 成功 + 9 错误；5 个 STREAM.INFO 投影，包含动态 255 字符 name、4096 description、131055 字节 metadata 值），1 个 normalized event 与官方一致；lib 78、WebSocket 129、总 Rust 569、ref 405/1051（official async-nats 402 + raw3）、162 场景/810 图。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw CREATE/INFO、默认 strict；未验证 name 含 `.`/空白的 API 不可路由路径、metadata 多字节 UTF-8 字节细节、请求自带 `_nats.level`/`_nats.ver` 被删除的行为、metadata 边界与所需 API level 2/4 特性（候选 `js_required_api_level` 仅 0/1）、replicas 2–5 集群创建、subject_transform/republish/mirror/sources、UPDATE、非严格、typed async-nats、file/cluster、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S161，JetStream Stream 默认 subjects 与校验）

- **目标**：补齐 `subjects` 缺失/null/空数组时默认 `[stream name]`；对齐 `checkStreamCfg` 的 `IsValidSubject`、重复/成对 `SubjectsCollide`、保留命名空间（`$JS.>`/`$JSC.>`/`$NRG.>`/`$SYS.>` 与 `$JS.EVENT.>`/`$SYS.ACCOUNT.>` 例外）、`>` 捕获全部的 no_ack/replicas 规则，以及 `addStream` 对已有 stream subjects 的 10065 重叠检查。
- **实现**：新增 `js_is_valid_subject`、`js_subject_tokens`、`js_subject_wildcards`、`js_subject_tokens_match`、`js_subject_is_subset_match_tokens`、`js_subject_is_subset_match`、`js_subjects_collide`；`js_parse_create` 在 subjects 为空时默认 `[name]` 并写入 config，非空时按上游顺序执行合法性（500/10052 `invalid subject`）、seen 重复、`>` 规则（no-ack 必需；replicas 归一化后必须 1）、保留命名空间（`subjects that overlap with jetstream api/system api require no-ack to be true`）与后续成对碰撞（`subject %q overlaps with %q`，因此精确重复先报告 overlap）；`STREAM.CREATE` handler 在 10058 后检查已有 `state.js_streams` 的 subjects，碰撞返回 400/10065 `subjects overlap with an existing stream`。
- **验证**：新增 websocket `stream_config_subjects_match_reference_nats_server`（S161，26 个 raw STREAM.CREATE：7 成功 + 19 错误；7 个 STREAM.INFO 投影），1 个 normalized event 与官方一致；lib 78、WebSocket 128、总 Rust 568、ref 404/1050（official async-nats 401 + raw3）、161 场景/805 图。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw CREATE/INFO、默认 strict；未验证 `subjects` 数组 null 元素、`>`/`$SYS.>`/`$JS.>` 在 no_ack=true 下的独立成功创建（本矩阵中 `>` 与 `$SYS.>` 被已有 stream 10065 拦截）、subject_transform/republish/source 的 subject 规则、mirror/sources 的默认与 10065、stream name 长度/非法资产名、UPDATE 重叠检查、非严格、typed async-nats、file/cluster、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S160，JetStream StreamConfig metadata 与 consumer_limits 嵌套解码）

- **目标**：对齐 `StreamConfigRequest` 的 `metadata`（`map[string]string`）与 `consumer_limits`（`StreamConsumerLimits`：`inactive_threshold` time.Duration、`max_ack_pending` int）的 Go 类型错误路径/文案、严格模式嵌套未知键与 null/零值 INFO 投影。
- **实现**：`js_validate_stream_create_config_fields` 末尾新增 `metadata` 校验（非对象 → 10025 `Go struct field StreamConfigRequest.metadata of type map[string]string`；map 值非字符串非 null → `metadata.<key> of type string`；null 值→`""`）与 `consumer_limits` 校验（非对象 → `... consumer_limits of type server.StreamConsumerLimits`；子字段 kind/数值转换错误 → `StreamConfigRequest.consumer_limits.<field> of type time.Duration|int`，数值带原始字面量；null/0 删除以匹配 omitempty；非零含负数保留；非严格未知键删除）。`js_stream_create_unknown_field` 在顶层检查后扫描 `consumer_limits` 对象的未知键，strict 下返回 10025 `invalid JSON: json: unknown field "<key>"`。
- **验证**：新增 websocket `stream_config_metadata_and_consumer_limits_match_reference_nats_server`（S160，24 个 raw STREAM.CREATE：11 成功 + 13 错误；11 个 STREAM.INFO 投影），1 个 normalized event 与官方一致；lib 78、WebSocket 127、总 Rust 567、ref 403/1049（official async-nats 400 + raw3）、160 场景/800 图。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw CREATE/INFO、默认 strict；未验证其他嵌套结构（placement/mirror/sources/subject_transform/republish）的严格未知字段与类型、metadata 转义/Unicode 键与 `JSMaxMetadataLen`、consumer_limits 对消费者创建的语义应用与范围、大小写混合字段名、非严格嵌套未知字段探针、UPDATE、typed async-nats、file/cluster、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S159，JetStream StreamConfig pedantic 模式语义校验）

- **目标**：对齐 `StreamConfigRequest.Pedantic` 传入 `checkStreamCfg` 的语义差异：limits `< -1`、默认 duplicate window 小于 max_age、标记 TTL 自动开启 TTL/rollup、schedules 自动开启 rollup，并修正非 pedantic 的 limits 负值归一化。
- **实现**：`js_parse_create` 先读取 `pedantic`（缺省 false）再移除；默认值循环后新增 5 个 limits 的 `0`/`< -1` 归一化，`pedantic && < -1` → 400/10157 `pedantic mode: <field> must be set to -1`；以默认计算前的 `duplicate_window_was_zero` 判断 `pedantic && 0 < max_age < 2m` → 400/10157 `pedantic mode: duplicate window cannot be bigger than max age`；标记 TTL `>=1s` 时 `allow_msg_ttl` 非 true → pedantic 500/10052 `subject delete marker cannot be set if message TTLs are disabled`、`allow_rollup_hdrs` 非 true → pedantic 500/10052 `subject delete marker cannot be set if roll-ups are disabled`；`allow_msg_schedules` 且 rollup 非 true → pedantic 500/10052 `message scheduling cannot be set if roll-ups are disabled`；非 pedantic 保留既有自动归一化。
- **验证**：新增 websocket `stream_config_pedantic_semantics_match_reference_nats_server`（S159，18 个 raw STREAM.CREATE：9 成功 + 9 错误；9 个 STREAM.INFO 投影），1 个 normalized event 与官方一致；lib 78、WebSocket 126、总 Rust 566、ref 402/1048（official async-nats 399 + raw3）、159 场景/795 图。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw CREATE/INFO、默认 strict、`lim.Duplicates=0` 且无 mirror/sources；未实现/未验证 `max_duplicate_window` 下 `duplicate window limits are higher than current limits` 与 `duplicates window can not be larger then server limit of %v`、mirror/sources 默认 duplicate window、mirror_direct pedantic 差异、UPDATE、多错误首错顺序、非严格、typed async-nats、file/cluster、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S158，JetStream StreamConfig 时间字段语义校验）

- **目标**：对齐 `StreamConfig` 的 `max_age`、`duplicate_window`、`subject_delete_marker_ttl` 在 `checkStreamCfg` 中的 500/10052 语义校验与默认/联动归一化（默认 pedantic=false）。
- **实现**：`js_parse_create` 默认值循环之后、`deny_purge && allow_rollup` 检查之前新增：`max_age<0` → `max age can not be negative`；`max_age!=0 && <100ms` → `max age needs to be >= 100ms`；`duplicate_window<0` → `duplicates window can not be negative`；`max_age!=0 && window>max_age` → `duplicates window can not be larger then max age`；`0<window<100ms` → `duplicates window needs to be >= 100ms`（移除后段重复检查）。`subject_delete_marker_ttl` 改为 `as_i64`：负值 → `subject delete marker TTL must not be negative`；`0<ttl<1s` → `subject delete marker TTL must be at least 1 second`；`>=1s` 保留既有 `allow_msg_ttl=true`、`allow_rollup_hdrs=true`、`deny_purge=false` 归一化。默认 `duplicate_window=min(max_age,120s)/120s` 与 INFO 投影验证一致。
- **验证**：新增 websocket `stream_config_time_semantics_match_reference_nats_server`（S158，17 个 raw STREAM.CREATE：9 成功 + 8 错误；9 个 STREAM.INFO 投影），1 个 normalized event 与官方一致；lib 78、WebSocket 125、总 Rust 565、ref 401/1047（official async-nats 398 + raw3）、158 场景/790 图。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw CREATE/INFO、默认 strict 且请求 pedantic 缺省 false；未实现/未验证 `pedantic=true` 的 duplicate window/标记 TTL 分支、`max_duplicate_window` 服务端限制文案、mirror/sources 默认 duplicate window、limits `<-1` 的 pedantic、UPDATE、非严格、typed async-nats、file/cluster；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S157，JetStream StreamConfig 标量字段类型解码）

- **目标**：对齐 `StreamConfigRequest` 内嵌 `StreamConfig` 的 string/int/int64/int32/uint64/time.Duration/bool 标量字段 Go `encoding/json` 解码与 null 零值默认。
- **实现**：`js_validate_stream_create_config_fields` 末尾新增 24 字段的 scalar_fields 表：description string；max_consumers/num_replicas int；max_msgs/max_bytes/max_msgs_per_subject int64；max_age/duplicate_window/subject_delete_marker_ttl time.Duration；max_msg_size int32；first_seq uint64；13 个 bool 字段。kind 不匹配返回 400/10025 `Go struct field StreamConfigRequest.<field> of type <T>`；数值目标的小数/越界带原始数字字面量；`null` 删除键以复用默认值逻辑，修复此前宽松 `and_then(...).unwrap_or(default)` 的类型静默与 INFO null 泄漏。
- **验证**：新增 websocket `stream_config_scalar_type_decoding_matches_reference_nats_server`（S157，39 个 raw STREAM.CREATE：3 成功 + 36 错误；3 个 STREAM.INFO 投影），1 个 normalized event 与官方一致；lib 78、WebSocket 124、总 Rust 564、ref 400/1046（official async-nats 397 + raw3）、157 场景/785 图。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw CREATE/INFO、默认 strict；未验证标量 array/object 输入、指数/负数/重复键、metadata/consumer_limits/嵌套结构、subjects 默认、枚举 null、duplicates 与 max_age 语义校验（实测上游 10052）、UPDATE、非严格、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### 里程碑（S156，JetStream StreamConfig 集合与枚举字段解码）

- **目标**：对齐 `StreamConfig` 的 `subjects` 类型与 `retention`/`storage`/`discard`/`compression`/`persist_mode` 自定义 `UnmarshalJSON` 语义及归一化。
- **实现**：新增 `js_validate_stream_create_config_fields`（S155 校验之后、既有 subjects/storage 逻辑之前）：`subjects` 标量/元素类型；`retention`/`storage`/`persist_mode` RAW 精确匹配与 `can not unmarshal %q`；`storage` 改为 10025（移除旧 10003）；`discard` RAW 转小写匹配并归一化 config；`compression` 字符串解码（转义接受）+ s2/none/非字符串文案；`persist_mode` default/空移除。
- **验证**：新增 websocket `stream_config_field_decoding_matches_reference_nats_server`（S156，28 个 raw STREAM.CREATE + 3 个 STREAM.INFO：8 成功 + 20 错误），1 个 normalized event 与官方一致；lib 78、WebSocket 123、总 Rust 563、ref 399/1045（official async-nats 396 + raw3）、156 场景/780 图。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw CREATE/INFO、默认 strict；未验证 subjects 缺失/null/空数组默认（subjects=name）、数组 null 元素、mirror/sources 规则、重复/非法/重叠 subject、枚举 null、compression:null、非 ASCII 大小写、其余字段类型矩阵、嵌套结构、STREAM.UPDATE、非严格、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### 里程碑（S155，JetStream STREAM.CREATE 请求顶层解码与 name 校验）

- **目标**：对齐上游 `StreamConfigRequest`（内嵌 `StreamConfig` + `Pedantic`）的顶层 JSON 解码、strict 未知字段与 `name` 一致性 10056。
- **实现**：新增 `js_decode_stream_config_request`（空体/null→零请求、非对象→10025 `server.StreamConfigRequest`、strict 语法错误带 offset、非严格回退）与 `js_stream_create_unknown_field`（39 个顶层允许字段）；`js_parse_create` 在既有 subjects/storage 校验前校验 `name` 类型与 subject 一致性 10056、`pedantic` bool 类型并从 config 移除。
- **验证**：新增 websocket `stream_create_request_decode_matches_reference_nats_server`（S155，19 个 raw STREAM.CREATE 探针：2 成功 + 17 错误），1 个 normalized event 与官方一致；lib 78、WebSocket 122、总 Rust 562、ref 398/1044（official async-nats 395 + raw3）、155 场景/775 图。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE、默认 strict；未验证 subjects 缺失默认（subjects=name）与字段类型、枚举 RAW 解码、嵌套结构严格未知字段与类型、非严格模式、STREAM.UPDATE、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### 里程碑（S154，JetStream RFC3339 时间字段解码）

- **目标**：对齐上游 `time.Time.UnmarshalJSON` 对 `ConsumerConfig.opt_start_time`/`pause_until`、`CONSUMER.PAUSE.pause_until`、`STREAM.MSG.GET.start_time` 的 RFC3339 解码与 Go `time.ParseError` 文案。
- **实现**：新增 `js_go_rfc3339_parse_error` 复刻 Go 解析（固定 layout `2006-01-02T15:04:05Z07:00`、token、小数秒、Z/±hh:mm、月/日/时/分/秒范围、尾随文本）；接入 S153 类型预校验、`js_parse_consumer_pause_request`、`js_msg_get_time_field`。非法字符串无论 `deliver_policy` 均在解码阶段 400/10025；移除仅 by_start_time 返回 400/10003 及短 `parsing time "<value>"` 文案的差异。
- **验证**：新增 websocket `consumer_time_field_errors_match_reference_nats_server`（S154 memory stream，34 探针：28 CREATE + 4 PAUSE + 2 MSG.GET），1 个 normalized event 与官方一致；lib 78、WebSocket 121、总 Rust 561、ref 397/1043（official async-nats 394 + raw3）、154 场景/770 图。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw 请求、默认 strict、上述字段；未验证 `DIRECT.GET` 的 `start_time`、其他 API 时间字段、逗号小数分隔、负偏移、闰秒、极端年份、多错误首错顺序、含引号/反斜杠值、typed async-nats、update、集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### 里程碑（S153，JetStream 消费者配置字段类型解码）

- **目标**：对齐上游 `ConsumerConfig` 字段 Go JSON 类型解码（`UnmarshalTypeError` → 400/10025）及精确错误文案。
- **实现**：`js_parse_consumer_config_with_limits` 以 RAW config 逐键调用 `js_validate_consumer_config_types`，校验 string、bool、int、time.Duration、uint64、[]string、[]time.Duration、map[string]string、*time.Time；标量错误 `Go struct field CreateConsumerRequest.config.<field>`，数组元素 `CreateConsumerRequest.config.<field>.<index>`，map 值 `Go struct field ...metadata.<key>`；int/uint/time.Duration 的浮点/越界/负 uint 带数值原文。
- **验证**：新增 websocket `consumer_config_type_errors_match_reference_nats_server`（S153 memory stream，38 个 raw CREATE 错误类型探针：时长 5、int 8、uint 3、bool 5、string 7、集合 8、time 2），全部 400/10025，1 个 normalized event 与官方一致；lib 78、WebSocket 120、总 Rust 560、ref 396/1042（official async-nats 393 + raw3）、153 场景/765 图。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw 新式 CREATE、默认 strict；未验证全部字段 null 行为、非法 RFC3339 时间字符串完整 Go 文案、uint64 大数边界全部取值、指数/1.0 浮点文案、多个元素错误首错顺序、重复键、未知字段与类型错误优先级、大小写字段名、非 ASCII、typed async-nats、DURABLE.CREATE/旧式/update、API level 412、集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### 里程碑（S152，JetStream 消费者枚举与 action 原始 JSON 字节保真）

- **目标**：对齐上游 `ConsumerAction`、`AckPolicy`、`ReplayPolicy`、`DeliverPolicy`、`PriorityPolicy` 自定义 `UnmarshalJSON` 的原始 JSON 字节 `switch` 语义与错误文案。
- **实现**：`js_parse_consumer_config_with_limits` 通过 `JsOrderedJsonObject` 读取 action/config 的 RAW 值；action 仅接受原始 `""`/`"create"`/`"update"`；`AckPolicy`/`ReplayPolicy`/`DeliverPolicy` 按原始字节集合匹配（`can not unmarshal %q`，`"undefined"` 归一化 all）；`PriorityPolicy` 按原始字节匹配（`unknown priority policy: %v`）；错误文案保留原始转义，转义合法写法按上游拒绝。
- **验证**：新增 websocket `consumer_enum_raw_json_matches_reference_nats_server`（S152 memory stream，28 个 raw CREATE 探针：6 成功 + 22 错误，含 action update 不存在 10149、10 个 action 原始值错误、6 个 ack、1 replay、1 deliver、3 priority），1 个 normalized event 与官方一致；lib 78、WebSocket 119、总 Rust 559、ref 395/1041（official async-nats 392 + raw3）、152 场景/760 图。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw 新式 CREATE、默认 strict；未验证转义字段名、重复枚举键、多错误优先级/键序、其余合法枚举值创建、非 ASCII 转义、action update 对已存在消费者成功路径、DURABLE.CREATE/旧式、API level 412、typed async-nats、集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### 里程碑（S151，JetStream 消费者创建请求顶层解码与 stream_name 校验）

- **目标**：对齐上游 `CreateConsumerRequest` 的 `unmarshalRequest` 解码（strict/非严格）、`stream_name` 一致性 10056、`config` 零值/类型与字段默认。
- **实现**：`js_parse_consumer_config_with_limits` 新增 Go 风格顶层解码：空体/null→空请求、非对象→10025 `server.CreateConsumerRequest`、语法错误（strict 带 offset、非严格回退）、strict 顶层与 `config` 未知字段；`JsConsumerLimitContext` 新增 `api_subject_stream`/`strict`，`stream_name` 与 subject stream 不一致→10056；`config` null/缺失→零值对象、非对象→10025 `server.ConsumerConfig`；`pedantic` 仅 null/bool；`ack_policy` 缺失默认由 explicit 修正为 none。
- **验证**：新增 websocket strict 与 non-strict 两个官方差分（S151 memory stream，各 30 个 raw CREATE 探针 + 4 个 INFO）：strict 25 错/5 成功、non-strict 23 错/7 成功，2 个 normalized event 与官方一致；lib 78、WebSocket 118、总 Rust 558、ref 394/1040（official async-nats 391 + raw3）、151 场景/755 图。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw 新式 CREATE + INFO、pull ephemeral 零值配置；未验证嵌套未知字段、多错误优先级/键序、重复键、连续多 JSON 值、转义 action、DURABLE.CREATE/旧式/update、push/durable 零值、API level 412、typed async-nats、集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### 里程碑（S150，JetStream 消费者 UNPIN API 校验）

- **目标**：实现 `$JS.API.CONSUMER.UNPIN.<stream>.<consumer>` 的单机请求校验与响应，与上游 `jsConsumerUnpinRequest` 一致。
- **实现**：`handle_js_api` 新增 `CONSUMER.UNPIN.` 分支（恰两个 token）；新增 `js_parse_consumer_unpin_request` 复刻 Go `json.Unmarshal` 非 strict 语义（空体、语法、顶层与字段类型错误）。按序返回空组 10025、组名 10162、stream 10059、consumer 10014、组未配置 10160；成功返回 `io.nats.jetstream.api.v1.consumer_unpin_response`（仅 type）。
- **验证**：新增 websocket `consumer_unpin_validation_matches_reference_nats_server`（S150 memory stream，raw create durable pull C1：explicit、prioritized、groups [g1]）：17 个 UNPIN 探针为 14 个错误 + 3 个成功，1 event 与官方一致；lib 78、WebSocket 116、总 Rust 556、ref 392/1038（official async-nats 389 + raw3）、150 场景/750 图。
- **边界**：仅 memory stream、单机、单账户 `$G`、raw 请求、单个 durable pull consumer；未实现 pin id 解除、unpinned advisory、`signalNewMessages`、overflow/pinned_client 策略、组配置删除、API level 412、domain API、typed async-nats、集群/leaf/gateway；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### 里程碑（S149，JetStream 消费者交付策略起始位置冲突）

- **目标**：补齐上游 `checkConsumerCfg` 交付策略与 `opt_start_seq`/`opt_start_time`/filter 组合冲突的官方差分验证，并修复候选既有文案差异。
- **实现**：`js_select_starting_sequence` 在 `DeliverByStartTime` + `opt_start_seq != 0` 时返回与上游逐字符一致的 `consumer delivery policy is deliver by start time, but optional start start sequence is also set`（重复 `start`）。
- **验证**：新增 websocket `consumer_delivery_policy_start_conflicts_match_reference_nats_server`（S149 memory stream，raw create）：13 个 400/10094 错误（all/last/new 各带 seq/time；by_start_sequence 缺 seq、带 time；by_start_time 缺 time、带 seq；last_per_subject 带 seq/time/缺 filter）与 4 个成功（all_ok、byseq_ok opt_start_seq=1、bytime_ok opt_start_time=2026-01-01T00:00:00Z、lastper_ok filter_subject=s149.>），1 event 与官方一致；lib 78、WebSocket 115、总 Rust 555、ref 391/1037（official async-nats 388 + raw3）、149 场景/745 图。
- **边界**：仅 memory stream、raw create、ephemeral pull consumer、explicit、单账户 `$G`、单机；未验证 `opt_start_seq=0`/负数、空/非法时间、`filter_subjects` 数组下 `last_per_subject`、start 超出 stream 范围、update 路径、typed async-nats；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### 里程碑（S148，JetStream 消费者 API action 语义）

- **目标**：补齐上游 `ConsumerAction` 枚举（`""`/create/update，非法 → 400/10025 `unknown consumer action`）与创建/更新语义：UPDATE 不存在→10149；CREATE 已存在同配置成功、不同配置→10148；缺省/空字符串 create_or_update 对已存在更新、不存在创建。
- **实现**：`js_parse_consumer_config_with_limits` 顶部校验请求 `action`；`handle_js_api` 引入 `update_action = action.is_empty() || action == "update"`，统一 update/create_or_update 分支；UPDATE 分支未找到消费者返回 400/10149；通用 existing 分支在 action=create 且 `existing.config != config` 时返回 400/10148。
- **验证**：新增 websocket `consumer_action_semantics_match_reference_nats_server`（S148 memory stream S148，raw 序列：CREATE 缺失/同配置成功、CREATE 不同配置 10148、UPDATE 缺失 10149、UPDATE 已存在及缺省 create_or_update 更新并投影 INFO max_deliver 4/5、action=bogus→10025），1 event 与官方一致；lib 78、WebSocket 114、总 554、参考差分 390/1036（official 387 + raw3）、148 场景/740 图。
- **边界**：仅 memory stream、raw create/update、durable push、explicit、单账户 `$G`、单机；未验证显式空字符串/数字/null/带转义字符串 action 文案、create 同配置仅动态 metadata 差异、copyConsumerMetadata 版本字段细节、ephemeral/create_or_update 创建、workqueue/interest retention、update 不可变字段与 action 组合、删除/离线消费者、集群 ActionCreate/ActionUpdate；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。

### 里程碑（S147，JetStream 消费者 ack_wait 负值校验）

- **目标**：补齐上游 `setConsumerConfigDefaults`/`checkConsumerCfg`：`AckWait == 0` 才补默认/被 backoff 覆盖，负值保留并在 BackOff 负值（10184）之后返回 400/10183 `consumer ack wait needs to be positive`。
- **实现**：`js_parse_consumer_config_with_limits` 将 `ack_wait_zero` 从 `as_u64` 改为 `as_i64`，仅缺失/0 走默认（explicit/all 补 30s、其他移除）；负值保留到校验；在 BackOff 负数 10184 之后、ack flow_control 之前检查 `ack_wait < 0` → 400/10183。
- **验证**：新增 websocket `consumer_ack_wait_negative_validation_matches_reference_nats_server`（S147 memory stream S147，raw create；NEG ack_wait=-1 explicit 与 NEGNONE -5 none → 10183；POS ack_wait=100000000 成功并投影 INFO ack_wait），1 event 与官方一致；lib 78、WebSocket 113、总 553、参考差分 389/1035（official 386 + raw3）、147 场景/735 图。
- **边界**：仅 memory stream、raw create、pull、单账户 `$G`、单机；未验证负数与 BackOff/pedantic 组合、flow_control 下负数、极端 i64、null/字符串、update、typed async-nats、S146 其余 policy 值、S145 空 token/`foo*bar`、file/集群、多账户/tier；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。

### 里程碑（S146，JetStream 消费者 deliver_policy/priority_policy 枚举解码）

- **目标**：补齐上游 `DeliverPolicy.UnmarshalJSON`（7 值、`undefined`→`all`、非法 → 400/10025 `can not unmarshal`）与 `PriorityPolicy.UnmarshalJSON`（4 值、非法 → 400/10025 `unknown priority policy: <raw>`）。
- **实现**：`js_parse_consumer_config_with_limits` 在 config 解析后把 `deliver_policy` 并入枚举检查，非法输出 `invalid JSON: can not unmarshal` + Go `%q` 原始值；`undefined` 规范化为 `all`；随后校验 `priority_policy` ∈ {none, overflow, pinned_client, prioritized}，非法输出 `invalid JSON: unknown priority policy: <raw JSON>`。
- **验证**：新增 websocket `consumer_deliver_and_priority_policy_decoding_match_reference_nats_server`（S146 memory stream S146，raw create；DELBAD deliver_policy=bogus→10025、PRIBAD priority_policy=bogus→10025、DELUNDEF deliver_policy=undefined 成功并投影 INFO deliver_policy=all），1 event 与官方一致；lib 78、WebSocket 112、总 552、参考差分 388/1034（official 385 + raw3）、146 场景/730 图。
- **边界**：仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机；未验证数字/null/空字符串/带转义字符串解码文案、deliver_policy 其余 6 个合法值、priority_policy 其余 3 个合法值组合、priority_groups 类型错误、undefined 更新路径、S145 空 token/foo*bar/数字 policy、file/集群、多账户/tier；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。

### 里程碑（S145，JetStream 消费者 deliver 通配符与 ack/replay policy 枚举）

- **目标**：补齐上游 `subjectIsLiteral`（整 token `*`/`>`）→ 400/10079，先于 10112/10081；以及 ack_policy/replay_policy 自定义 JSON 枚举解码拒绝（400/10025 `invalid JSON: can not unmarshal ...`）。
- **实现**：`js_parse_consumer_config_with_limits` config 解析后校验 `ack_policy ∈ {none, all, explicit, flow_control}`、`replay_policy ∈ {instant, original}`，非法输出 `invalid JSON: can not unmarshal` + Go `%q` 形式的原始 JSON 值；push 分支在 10112/10081 前使用 `contains_wildcard(deliver_subject)` → 400/10079。
- **验证**：新增 websocket `consumer_deliver_wildcards_and_policy_enums_match_reference_nats_server`（S145 memory stream S145，raw create；DELSTAR `s145.*`/DELGT `s145.>`→10079、ACKBAD/REPLAYBAD `bogus`→10025、DELOK `deliver_subject=s145deliver` 成功并投影 INFO deliver_subject/ack_policy/replay_policy），1 event 与官方一致；lib 78、WebSocket 111、总 551、参考差分 387/1033（official 384 + raw3）、145 场景/725 图。
- **边界**：仅 memory stream、raw create、push/pull、单账户 `$G`、单机；未验证非法空 token subject（10112）、通配符与循环/保留前缀优先级、`foo*bar` 字面量、deliver_policy 枚举、数字/null/空字符串枚举解码文案、replay_policy=original、update、typed async-nats、file/集群、多账户/tier；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。

### 里程碑（S144，JetStream 新式 subject filter API 校验）

- **目标**：补齐上游 `CREATE.<stream>.<name>.<filter>` subject filter API：payload `filter_subjects` 非空（即使 1 项）→ 400/10137；payload `filter_subject` 缺失/空/不等于 subject filter → 400/10131；匹配成功。
- **实现**：`js_parse_consumer_config_with_limits` 在 config/pedantic 之后、description 校验之前，当 `subject_filter`（subject name 后的 filter token）非空时：检查 config `filter_subjects` 数组非空 → 400/10137 `consumer with multiple subject filters cannot use subject based API`；比较 config `filter_subject`（缺失/空按 `""`）与 `subject_filter`，不等 → 400/10131 `Consumer create request did not match filtered subject from create subject`。
- **验证**：新增 websocket `consumer_subject_filter_api_matches_reference_nats_server`（S144 memory stream S144，raw create；MISMATCH/MISSING→10131、MULTI/ONELIST→10137、MATCHOK filter_subject=s144.> 成功并投影 INFO filter_subject=s144.>/filter_subjects=null），1 event 与官方一致；lib 78、WebSocket 110、总 550、参考差分 386/1032（official 383 + raw3）、144 场景/720 图。
- **边界**：仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机；未验证空字符串 filter_subject 与缺失区别、subject filter 通配组合、与其他错误优先级、update、typed async-nats subject filter API、file/集群、多账户/tier；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。

### 里程碑（S143，JetStream 消费者名称与描述长度、durable 资产字符）

- **目标**：补齐上游 `checkConsumerCfg`/`addConsumerWithAction` 的 description 上限 4096（400/10107）、durable 名称上限 255（400/10102）与 name/durable 资产字符双文案（500/10052），并让资产校验顺序先于 Direct 与 10132。
- **实现**：`js_parse_consumer_config_with_limits` 在 config 解析后检查 `description.len() > 4*1024` → 400/10107；在 Direct 守卫与 10132 之前校验有效 consumer name 及 payload durable 的 `is_valid_asset_name`，分别返回 name/durable 专属 500/10052 文案；parse 末尾（checkConsumerCfg 等价校验之后）检查 durable 长度 >255 → 400/10102。新增 lib 单测 `consumer_durable_asset_chars_use_the_durable_error_message`。
- **验证**：新增 websocket `consumer_name_and_description_limits_match_reference_nats_server`（S143 memory stream S143，raw create；description 4097→10107、durable 256→10102；description 4096 与 durable 255 成功并投影 INFO `name_len`/`description_len`），1 event 与官方一致；lib 78、WebSocket 109、总 549、参考差分 385/1031（official 382 + raw3）、143 场景/715 图。
- **边界**：仅 memory stream、raw create、pull/durable push、explicit、单账户 `$G`、单机；仅 ASCII 4096/4097 与 255/256 边界，未验证多字节 UTF-8、空 description、更新路径、ephemeral 名长度、API 路由下 durable 专属报错（名称校验可能先行）、Direct 合法语义、Sourcing、file/集群、多账户/tier；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。

### 里程碑（S142，JetStream 消费者采样频率与 Direct 模式校验）

- **目标**：补齐上游 `checkConsumerCfg` 的采样与 Direct 守卫：`sample_freq` 去一个尾部 `%` 后按 Atoi 解析，解析错误或负值 → 400/10095（Go strconv 文案，负值 `<nil>`）；`direct=true` 必须为 push 与 ephemeral：无 deliver_subject → 400/10090、durable_name 非空 → 400/10091。
- **实现**：`js_parse_consumer_config_with_limits` 在 S140 API 名称校验后增加 Direct 守卫（检查 `direct`、`deliver_subject` 与 payload `durable_name`）；在 metadata 校验前增加采样校验（`strip_suffix('%')` + `parse::<i64>`，区分 PosOverflow/NegOverflow 与 invalid syntax，负值使用 `<nil>` 文案）。合法 Direct 投递语义仍未实现。
- **验证**：新增 websocket `consumer_sampling_and_direct_validation_match_reference_nats_server`（S142 memory stream S142，raw create；5 个采样错误 SALPHA `abc`/SPERCENT `10%%`/SNEG `-1`/SRANGE 超 i64/SEMPTY `%`、2 个 Direct 错误 SDIRECTP 无 deliver_subject→10090 与 SDIRECTD durable→10091；3 个采样成功 SALEP `10%`/SALED `10`/SALEO `100%` 及 CONSUMER.INFO `sample_freq` 投影），1 event 与官方一致；库单元 77、WebSocket 108、总 547、参考差分 384/1030（official 381 + raw3）、142 场景/710 图。
- **边界**：仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机；采样仅 `abc`/`10%%`/`-1`/超 i64/`%`/`10%`/`10`/`100%`，未验证前导 `+`、空白、多字节、恰好 i64 边界、更新路径与采样实际生效；Direct 仅两个非法守卫，未实现合法 Direct 消费者（push ephemeral 的 Direct 投递、DIRECT.GET、集群 direct、direct 更新）；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。

### 里程碑（S141，JetStream 消费者 filter 合法性与重叠、metadata 长度）

- **目标**：补齐上游 `checkConsumerCfg` 的 filter/metadata 校验：filter 非法 subject → 500/10052 `invalid subject`；有效 filter 两两子集覆盖 → 400/10138 `consumer subject filters cannot overlap`；metadata 键值长度和 >128KB → 400/10135 `consumer metadata exceeds maximum size of 128KB`；durable/name 不一致 → 400/10132（API 路径不可达的防御性检查）。
- **实现**：`js_parse_consumer_config_with_limits` 在 filter 组装后构造 `effective_filters`（非空 `filter_subjects`，否则 `filter_subject`），逐条 `is_valid_subject` → 500/10052，两两 `filter_covers(other, subject)` → 400/10138；metadata 追加静态 `_nats.*` 键后 key+value 字符和 >131072 → 400/10135；有效名称与 payload durable 非空不等 → 400/10132；新增 lib 单测 `consumer_durable_and_name_mismatch_is_rejected_defensively`。
- **验证**：新增 websocket `consumer_filter_validation_and_metadata_limit_match_reference_nats_server`（S141 memory stream S141，raw create；7 错误：BADSUBJ/BADLIST→500/10052，OVERLAP1/2/3/4→400/10138，BIGMETA 140000 字符→400/10135；3 成功：FILTER `s141.>`、MULTI `s141.a/s141.b`、META `{"k":"v"}`），1 event 与官方一致；库单元 77、WebSocket 107、总 546、参考差分 383/1029（official 380 + raw3）、141 场景/705 图。
- **边界**：仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机；filter 仅空 token 非法与 `>`/`*`/重复/顺序重叠；metadata 仅 140000 字符与 `{"k":"v"}`，不做恰好 128KB 边界差分（候选静态键比上游多 `_nats.level`/`_nats.ver`，阈值差 27 字节）；10132 仅直接解析单测；未覆盖 filter 与 stream subjects 包含关系、no_responders、subject-filter 形态、带 filter 新式 subject、update/file/集群、多账户/tier；其余缺口未完成，`/varz.cpu` 仍 0，**1.0 未达到**。

### 里程碑（S140，JetStream 消费者 API 名称路由语义）

- **目标**：补齐上游消费者 API subject/payload 名称语义：新式/durable 路由以 subject token 为 Config.Name 并忽略 payload name；durable 与 subject 不一致（10017）、durable 路由缺 durable（10018）、旧式 ephemeral 带 durable（10020）、名称路径分隔符（10127）；非 7 token 的 DURABLE.CREATE 形状不匹配官方订阅而静默。
- **实现**：`JsConsumerLimitContext` 新增 `api_consumer_name`/`api_durable_route`/`api_legacy_ephemeral`；`handle_js_api` 区分 `CONSUMER.DURABLE.CREATE.*.*`（恰好 7 token；非 7 token 返回 None 静默）与 `CONSUMER.CREATE.*`（5 token 旧式 ephemeral）/`CONSUMER.CREATE.*.>`（6+ token 新式），并检查 subject 名与旧式 payload name 的路径分隔符（10127）；`js_parse_consumer_config_with_limits` 按路由校验 payload durable_name（10017/10018/10020）并以 subject token 覆盖有效名称（新式/durable）；S139 名称资产/默认/limits 校验沿用。
- **验证**：新增 websocket `consumer_api_name_routing_matches_reference_nats_server`（S140 memory stream S140，raw request 直接指定 subject；6 个错误：DURABLE.CREATE.S140.DMISS 无 durable_name→10018、DURABLE.CREATE.S140.DMIS2 durable_name=OTHER→10017、CREATE.S140.NEWM durable_name=OTHER→10017、CREATE.S140 旧式 durable_name=LEG→10020、CREATE.S140 旧式 name=bad/name→10127、DURABLE.CREATE.S140.bad/name→10127；7 个成功与 INFO name/durable_name/deliver_subject/num_replicas：SUBJ（payload name=PAYLOAD）→name=SUBJ、SUBJ2（payload name=bad/name）→SUBJ2、NDUR→name/durable=NDUR、D1→name/durable=D1、EPH→name=EPH/durable 省略、旧式 LEGOK→name=LEGOK、D2（payload name=IGNORED）→name/durable=D2；1 event 与官方一致）；lib 76、WebSocket 105→106、总 544、ref 382/1028（official 379 + raw3）、140 场景/700 图。
- **边界**：仅 memory stream、raw request、explicit、单账户 $G、单机；subject 仅 CREATE.<stream>（5 token）、CREATE.<stream>.<name>（6 token）、DURABLE.CREATE.<stream>.<durable>（7 token）；payload 仅 name/durable_name 一致/不一致/缺失与路径分隔符；未验证带 filter 新式 subject（CREATE.<stream>.<name>.<filter>）、DURABLE.CREATE 少/多 token 时客户端 no_responders 503 行为（本测试未协商观察到无响应超时；候选静默模拟）、durable_name 空字符串与字段缺失区别、name 与 durable_name 同时存在优先级细节、旧式 ephemeral 无 payload name 的随机名称（上游随机 hash vs 候选 ephemeral_N）、10016（API 订阅下不可达）、stream_name 与 subject stream 不一致、Direct/Sourcing 名称升级、update 路径名称语义、名称资产字符（S139 已覆盖 subject token *）、durable-name 专属资产文案、多账户/tier、集群消费者；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S139，JetStream 消费者校验：push max_waiting、交付主题、名称与 replicas）

- **目标**：补齐上游 `checkConsumerCfg`/单机消费者 API 的名称资产字符、路径分隔符、`num_replicas` 负值与单机 `>1`、push `deliver_subject` 非法/保留/循环、push `max_waiting != 0` 校验，并验证 pull/push `max_waiting` 归一化与 CONSUMER.INFO 投影。
- **实现**：`JsConsumerLimitContext` 新增 `stream_subjects: Vec<String>`（改 `#[derive(Clone, Default)]`）；新增 `js_is_valid_asset_name`（拒绝空白、`.`,`*`,`>`,`\`,`/`）；`js_parse_consumer_config_with_limits` 在派生 consumer_name 后校验资产字符 → 500/10052，`num_replicas<0` → 400/10133，push 分支按上游顺序校验 `!is_valid_subject || js_reserved_deliver_subject` → 400/10112、`subject_matches_filter` 与 stream subjects 循环 → 400/10081、`max_waiting != 0` → 400/10080；`max_waiting`：push 仅移除 0（负值先由 S136 归 0）、正值保留至校验，pull 负→0→512、0→512、显式正值保留；`handle_js_api` 对 subject 派生 consumerName 含 `/`/`\` → 400/10127，对单机 `num_replicas > 1` → 500/10074。
- **验证**：新增 websocket `consumer_push_max_waiting_deliver_subject_names_and_replicas_match_reference_nats_server`（S139 memory stream S139（s139.>）/S139C（cyc.>）；12 错误：PUSHWAIT 5→10080、PUSHNEG -1 pedantic→10157、bad*name/bad>name→500/10052、bad/name/bad\name→10127、DINVALID/DRES→10112、CYCLE1/CYCLE2→10081、REPOVER 2→10074、REPNEG -1→10133；9 成功：PUSHNEGN（push -1，INFO 省略）、PUSHZERO（0，省略）、PULLW 7（INFO 7）、PULLWDEF（512）、PULLWZERO（512）、PULLWNEG（512）、OKDEL（deliver cycdeliver 保留）、REPZERO（num_replicas 0）、REPONE（1）；1 event 与官方一致）；lib 76、WebSocket 104→105、总 543、ref 381/1027（official 378 + raw3）、139 场景/695 图。
- **边界**：仅 memory stream、raw create、explicit、单账户 $G、单机；max_waiting 仅 pull 7/缺省/0/-3 与 push 5/0/-1；名称仅 subject token 含 *、>、/、\；deliver 仅空 token、$JS.API 保留前缀、cyc.>/cyc.single 循环；replicas 仅 -1/0/1/2；未验证 payload name/durable 与 subject 不一致的语义（上游 API 以 subject 名称覆盖并按 durable 匹配返回 10017/10018/10020，候选仍保留 payload 优先的既有差异）、durable-name 专属资产错误文案在 API 路径的可达性（上游 Name 先校验）、名称含空白（协议层 subject 不可含空白）、名称含 `.`（subject token 分隔符）、stream name 资产/路径校验（10128）、max_waiting 的 update 路径、批量/并发 waiters 与 max_waiting 交互、max_waiting 与 heartbeat 请求组合校验、replicas 与 stream num_replicas 关系（10126/10134，单机不可达）、多账户/tier、集群消费者 replicas、interest/workqueue retention 的 replicas 组合；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S138，JetStream 消费者 server/stream limits 默认与校验）

- **目标**：补齐上游 `setConsumerConfigDefaults`/`checkConsumerCfg` 对 server `jetstream.limits.max_ack_pending`/`max_request_batch` 与 stream `consumer_limits.max_ack_pending`/`inactive_threshold` 的默认、pedantic 未设置校验与显式超限校验。
- **实现**：新增 `JsConsumerLimitContext`/`js_parse_consumer_config_with_limits`（原 `js_parse_consumer_config` 保留为 `#[cfg(test)]` 包装）；`handle_js_api` 从 `shared.config` 与 stream `consumer_limits` 构造 context。默认顺序：max_ack_pending==0→stream 限制（pedantic 10157 `max_ack_pending must be set if it's configured in stream limits`）→inactive_threshold==0→stream 限制（pedantic 10157 `inactive_threshold must be set if it's configured in stream limits`）→临时消费者仍 0→5s→!ack_none 且仍 0→1000 被 server max_ack_pending（>0 且 <1000）压小→ack none 0 移除→pull max_batch==0 且 server max_request_batch>0→pedantic 10157 `max_request_batch must be set if it's JetStream limits are set` 或取 server 限制。校验：pull max_expires<1ms→10115；pull max_batch>server 限制→10125；max_ack_pending>server/stream 限制→10121（server 先）；inactive_threshold>stream 限制→10153（Go duration 文案）。
- **验证**：新增 websocket `consumer_server_and_stream_limits_match_reference_nats_server`（S138：server limits 5/50、stream consumer_limits 7/2s；S138P/S138L；PD 50/5/512、LD 7/2s/5/512、LEPH 7/2s（stream 先于临时 5s）、MAPOVER 51→10121 of 50、MAPEDGE 50、MBOVER 6→10125 of 5、MBEDGE 5、EXPSMALL 500000→10115、EXPMIN 1000000、PEDNOBATCH→10157、PEDBATCH 2、PEDACK 10、ZEROACK 0→50、LMAPOVER 8→10121 of 7、LMAP60 60→10121 of 50、LITOVER 3s→10153 of 2s、LITEDGE 2s、LPEDACK→10157 must set、LPEDIT→10157 must set、LPEDOK 7/2s、LZEROACK 0→7；1 event 与官方一致）；lib 76、WebSocket 103→104、总 542、ref 380/1026（official 377 + raw3）、138 场景/690 图。
- **边界**：仅 memory stream、raw 创建、explicit、durable push 与无过滤 pull、单账户 $G、server limits 仅 max_request_batch/max_ack_pending、stream consumer_limits 仅 max_ack_pending/inactive_threshold（固定 7/2s）；未验证更新路径 limits 默认/校验、account 级 max_ack_pending、server max_ack_pending>1000 时默认保持 1000、ack none 的 max_ack_pending=0 省略投影、max_batch/max_bytes 超过 account 限制、default_max_consumers 与 limits 组合、stream 更新 consumer_limits 后既有消费者重算、临时消费者 stream 限制缺失时 5s、max_expires 为 0/负数（S136 已覆盖负数归一化）、max_expires 与 max_batch 同时越界优先级、max_ack_pending 与 inactive_threshold 同时越界、max_batch 负值（10114，归一化后不可达）、运行时 409 交互（S137 已覆盖固定 consumer 限制）、server limits 为 0 时无 pedantic 默认检查、多账户/tier；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S137，JetStream pull 请求 max_batch/max_expires/max_bytes 限制与 Go 时长文案）

- **目标**：验证 pull 请求超过 consumer `max_batch`/`max_expires`/`max_bytes` 时上游 `processNextMsgRequest` 的 409 状态行响应（空 payload、batch → expires → bytes 顺序、Go `time.Duration.String()` 文案），以及等值请求正常交付。
- **实现**：生产修复 `js_go_duration_string`（仅用于 `max_expires` 409 文案）：由最大整除单位简化格式改为 Go `time.Duration.String()` 非负实现（<1s 用 ns/µs/ms 且 µs/ms 至多 3/6 位小数去尾零；≥1s 用 h/m/s 且秒小数至多 9 位去尾零）；`js_consumer_next` 的限制检查、顺序与空 payload 响应沿用。
- **验证**：新增 websocket `pull_request_limits_match_reference_nats_server`（S137 memory stream，typed pull LALL/LB/LE/LE15/LE500/LE90/LE1MS/LE1500US/LBY/OK；LALL 组合与单字段 409：batch=3 → 2 文案；batch=3+expires=2s+bytes=2000 → batch 优先；expires=2s → 1s 文案；expires=2s+bytes=2000 → expires 优先；bytes=1001 → 1000 文案；LB JSON `{"batch":3}` 与纯数字 `3`；LE/LE15/LE500/LE90/LE1MS/LE1500US → 1s/1.5s/500ms/1m30s/1ms/1.5ms；LBY 11 → of 10；LALL INFO 超限后 delivered 0/0、pending 2；OK 等值请求交付 m1/m2 并 ACK 后 delivered 2/2、floor 2/2；1 event 与官方一致）；lib 76、WebSocket 102→103、总 541、ref 379/1025（official 376 + raw3）、137 场景/685 图。
- **边界**：仅 memory stream、单账户 $G、durable pull consumer（无过滤、explicit）对 max_batch/max_expires/max_bytes 的 409 文案、顺序、空 payload、等值边界与单次 no_wait 请求的简单 ACK 投影；未验证超限检查与 heartbeat/expires 超时、priority 组请求（min_pending/min_ack_pending/id/group）组合优先级、batch=0/负 batch/非 JSON 文本、batch 超过上限 1000 与 max_batch≥1000 组合、max_expires 配置小于 1ms 的创建报错、max_batch/max_bytes 超过 server/account 限制、push 上 MSG.NEXT 的 409（已由其他测试覆盖）、等待队列满、JSON 未知字段/类型错误、多消息批量大负载与 max_bytes 精确扣减、+NXT/多 waiter/队列组/priority 交互；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S136，JetStream 消费者配置越界字段的 pedantic 校验与归一化）

- **目标**：补齐上游 `setConsumerConfigDefaults` 对 `max_deliver < -1`、`max_waiting < 0`、`max_ack_pending < -1`、`max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout < 0` 的 pedantic 10157 校验与非 pedantic 归一化/省略。
- **实现**：`js_parse_consumer_config` 在 `is_durable` 之后、临时消费者 `inactive_threshold` 默认之前按上游顺序检查九字段：pedantic 越界返回 `js_error("consumer_create_response", 400, 10157, "pedantic mode: <字段文案>")`；非 pedantic：`max_deliver`/`max_ack_pending` → -1、`max_waiting` → 0（pull 随后 512、push 省略）、六字段负值移除；`priority_timeout`/`max_batch`/`max_expires`/`max_bytes` 加入通用零值移除，显式 0 同样省略。
- **验证**：新增 websocket `consumer_field_negative_pedantic_and_normalization_match_reference_nats_server`（S136 memory stream、raw create：MD/MW/MWP/MAP/MB/ME/MBY/HB/IT/PT 十个 pedantic 10157 与各自文案；十一个非 pedantic 成功；CONSUMER.INFO 投影 max_deliver=-1、max_ack_pending=-1、push max_waiting 省略、pull max_waiting=512、六字段省略与 ZERO 显式 0 省略；1 event 与官方一致）；lib 76、WebSocket 101→102、总 540、ref 378/1024（official 375 + raw3）、136 场景/680 图。
- **边界**：仅 memory stream、raw 创建请求、durable push 与无过滤 pull、explicit 的九字段负数 pedantic/归一化与零值省略；未验证更新路径校验/归一化、临时消费者 inactive_threshold 负值归一化后的 5s 默认、stream/account/server limits 相关 pedantic（max_ack_pending/inactive_threshold/max_request_batch 未设置）、max_expires 非零但 <1ms、max_batch 超过 server 上限、max_bytes 上限、push 上显式正值 max_waiting 投影、max_ack_pending=0 与 ack none 组合、多字段同时越界错误优先级、字段类型错误/未知字段、并发创建/更新竞争；未覆盖 pull fetch 超 max_batch/max_expires/max_bytes 的 409（S137 候选）、pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S135，JetStream pedantic 消费者配置的 backoff/AckWait 一致性校验）

- **目标**：补齐上游 `setConsumerConfigDefaults` 在 pedantic 模式下要求 `ack_wait == backoff[0]`（先补 explicit/all 默认 30s）的校验，返回 400/10157；创建与更新路径共用。
- **实现**：`js_parse_consumer_config` 在 ack_wait 默认块之后、backoff 覆盖之前插入：读取顶层 `pedantic`；backoff 非空（首元素 `as_i64`）且 `ack_wait`（缺省 0）与 `backoff[0]` 不等 → `js_error("consumer_create_response", 400, 10157, "pedantic mode: first backoff value has to equal batch AckWait")`；非 pedantic 覆盖逻辑沿用 S132。
- **验证**：新增 websocket `pedantic_backoff_ack_wait_validation_matches_reference_nats_server`（S135 memory stream；raw create：PDN pedantic ack_wait 缺省/200ms 对 backoff=[120ms,250ms] → 10157，ack_wait=120ms 成功，PD30 缺省 ack_wait+backoff=[30s,60s] 成功（默认 30s 匹配），NPD 非 pedantic ack_wait=30s+backoff=[120ms,250ms] 成功且 ack_wait=120ms；raw update：10157、成功更新 backoff/ack_wait、无 backoff 清除且 ack_wait=400ms、非 pedantic 覆盖为 120ms；1 event 与官方一致）；lib 76、WebSocket 100→101、总 539、ref 377/1023（official 374 + raw3）、135 场景/675 图。
- **边界**：仅 memory stream、raw 创建/更新请求、explicit、单主题 push consumer 的 pedantic backoff/AckWait 一致性校验与 ack_wait 投影；未验证其他 pedantic 错误（max_deliver<-1、max_waiting<0、max_ack_pending<-1、max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout 负数、stream limits 相关、flow_control 默认）、ack_wait 为负或 backoff[0]=0 的 pedantic 组合、backoff 首元素非整数/类型错误、负 backoff 与 pedantic 同时出现的错误优先级、更新时存在 pending 的调度变化、并发创建/更新竞争；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S134，JetStream backoff 与 max_deliver 耗尽、delayed NAK 的交互）

- **目标**：验证 push consumer 的 `backoff + max_deliver=3` 耗尽停止与 `-NAK {"delay":...}` 覆盖 backoff 后红投递索引推进。
- **实现**：生产代码沿用 v0.496.0（`js_push_deliver` 的 `deliveries >= max_deliver` exhausted、`js_ack_inner` 的 `redeliver_at`、`js_pending_due` 优先级、`js_pending_effective_delay` 索引）；新增 websocket 官方差分与显式断言。
- **验证**：新增 websocket `backoff_exhaustion_and_delayed_nak_match_reference_nats_server`（S134 memory stream，EXH：explicit、backoff=[120ms,200ms]、max_deliver=3 → delivery [1,2,3] 且间隔 ≥100ms/≥180ms、600ms 内无额外交付；NAKBK：explicit、backoff=[500ms,900ms] → count 1，`-NAK {"delay":100000000}` 后约 100ms 得 count 2（≥70ms），再约 900ms 得 count 3（≥800ms，BackOff[1]）；ACK count 3 后 delivered 3/2、floor 3/2、num_pending/num_ack_pending/num_redelivered=0；1 event 与官方一致）；lib 76、WebSocket 99→100、总 538、ref 376/1022（official 373 + raw3）、134 场景/670 图。
- **边界**：仅 push consumer（memory、filter 单主题、explicit）的 backoff+max_deliver=3 耗尽停止与 -NAK delay 覆盖 backoff 后索引推进；未验证 pull consumer 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后的 CONSUMER.INFO floor/num_redelivered 投影（本测试只断言不再投递）、term/WPI/ACK 与 backoff 交互、backoff[0]=0、pedantic、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S133，JetStream Pull consumer backoff 调度与更新配置校验）

- **目标**：验证 pull consumer 的 `BackOff[min(rdc,len-1)]` 重投递（3 段 + 末段封顶）与更新配置时的 10184/10116、`BackOff` 替换/清除；修复候选更新配置不复制/清除 `backoff` 的缺口。
- **实现**：`js_apply_consumer_update` 在复制可变字段后：`new_config` 含 `backoff` 则写入、否则移除；更新请求经 `js_parse_consumer_config` 校验负 backoff 10184 与长度 10116 并归一化 `ack_wait`；S132 的 `js_pending_effective_delay` 用于 pull pending due。
- **验证**：新增 websocket `pull_backoff_schedule_and_update_validation_match_reference_nats_server`（S133 memory stream，typed pull PBO：explicit、backoff=[120ms,250ms,400ms]、ack_wait 未设置；CONSUMER.INFO ack_wait=120ms/backoff 3 段/max_deliver=-1；连续 fetch 5 次 → delivery [1,2,3,4,5]、间隔 ≥100/230/380/380ms；第 5 次 ACK 后 delivered 1/5、floor 1/5；UPD 创建 + 更新 10116/10116/10184 + 有效 backoff 生效 + 无 backoff 清除，含 CONSUMER.INFO 投影；1 event 与官方一致）；lib 76、WebSocket 98→99、总 537、ref 375/1021（official 372 + raw3）、133 场景/665 图。
- **边界**：仅 pull consumer（memory/无过滤/explicit）单消息串行 fetch 的 3 段 backoff 与末段封顶、第 5 次交付后 ACK；未验证并发 pull waiter/批量 fetch 与 backoff 组合、backoff 与 max_deliver 耗尽、delayed NAK/WPI 组合、backoff[0]=0、pedantic、更新时存在 pending 的调度变化、超过 3 段、file store/重启恢复；更新 backoff 复制/清除仅验证空闲消费者（无 pending）的配置投影；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S132，JetStream ConsumerConfig backoff 调度、AckWait 归一化与校验）

- **目标**：实现上游 `ConsumerConfig.backoff`：`AckWait=BackOff[0]`、负值 10184、长度 10116、按 `rdc`/deliveries 索引的逐条重投递延迟；并修复创建 push consumer 时已有交付兴趣未绑定导致定时重投递不触发的问题。
- **实现**：`js_parse_consumer_config` 以 `backoff[0]` 覆盖 `ack_wait`（0→移除）、负值 10184（先于 flow_control）、长度 10116（flow_control 后）；`js_consumer_backoff_delays`/`js_pending_effective_delay`，`js_pending_due(pending, now, config, ack_wait)` 供 push 到期、push 交付选择与 pull 重投递判定；`handle_js_api` 创建路径在取得 stream 可变借用前计算 `push_bound_at_creation` 并写入新消费者。
- **验证**：新增 websocket `consumer_backoff_delays_and_validation_match_reference_nats_server`（S132 memory stream，先订阅后创建 typed push BO：explicit、backoff=[120ms,350ms]、max_deliver=4；CONSUMER.INFO ack_wait=120ms/backoff 原样/max_deliver 4；deliveries [1,2,3] 且两次间隔 ≥100ms/≥300ms；第三次 ACK 后 700ms 无额外交付，最终 delivered 1/3、floor 1/3、num_pending/num_ack_pending/num_redelivered=0；backoff=[-1]→10184、max_deliver=1+两个 backoff→10116、max_deliver=2+两个 backoff 成功、ack_wait=30s+backoff=[500ms,1s] 成功且 config ack_wait=500ms；1 event 与官方一致）；lib 76、WebSocket 97→98、总 536、ref 374/1020（official 371 + raw3）、132 场景/660 图。
- **边界**：仅验证 push consumer（memory、无过滤、explicit）的 2 段 backoff 调度、3 次交付后 ACK、AckWait 归一化与 10184/10116 校验；未验证 pull 的 backoff 延迟、3 段以上/末段封顶重投递、backoff 与 max_deliver 耗尽完整组合、delayed NAK/WPI 组合、backoff[0]=0、pedantic AckWait==BackOff[0]、更新配置时 backoff 校验、file store/重启恢复；push_bound 修复仅验证先订阅再创建+ack_wait timer 重投递路径；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S131，JetStream WorkQueue consumer 校验）

- **目标**：对齐上游 WorkQueue consumer 校验：10082（push ack none + max_ack_pending>0）、10084（pull ack none）、10098（需 explicit/flow_control）、10101（deliver 必须 all）、10099（多无过滤）、10100（过滤重叠/既有无过滤），覆盖创建与更新路径。
- **实现**：`handle_js_api` 创建路径新增 push+ack none+max_ack_pending>0 → 10082；WorkQueue 下 pull+none → 10084、ack 策略 → 10098、deliver 策略 → 10101、已有消费者时无过滤 → 10099、任一既有消费者无过滤或过滤相交 → 10100；更新路径：无过滤且 consumers.len()>1 → 10099、其他消费者无过滤或过滤相交 → 10100。
- **验证**：新增 websocket `workqueue_consumer_validation_matches_reference_nats_server`（S131/S131F memory WorkQueue stream，原始 API 17 个创建/更新场景：NONEPUSH/ALLPUSH→10098、NONEMAX→10082、PULLNONE→10084、LAST/NEW/START→10101、BASE 成功、SECOND→10099、FILTERED→10100；FA/FB 成功、FOVER→10100、FUNFILTERED→10099、更新 FA 为 s131f.>→10100、无过滤→10099、s131f.c→成功；1 event 与官方一致）；lib 76、WebSocket 96→97、总 535、ref 373/1019（official 370 + raw3）、131 场景/655 图。
- **边界**：仅 WorkQueue stream（memory）、非 Direct/Sourcing、创建与更新校验 10082/10084/10098/10101/10099/10100；未验证 Direct/Sourcing consumer、sourcing consumers、max_consumers 限额、账户/流 consumer limits、rate limit 等其他通用校验、不同 action 组合、pedantic 交互、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/flow control 窗口/rate limit/sample/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S130，JetStream ack_policy=flow_control 窗口半满触发 FC 与响应头 AckAll）

- **目标**：验证 `ack_policy=flow_control` 下由窗口半满（初始 2MB）触发的 FC 与响应头 AckAll、窗口翻倍、心跳尾批 FC 的组合。
- **实现**：生产代码沿用 v0.492.0（`js_push_flow_deliver_account` 的半满窗口触发 + `js_flow_control` 的窗口更新/响应头 AckAll + 心跳 FC）；新增 websocket 官方差分与候选显式断言。
- **验证**：新增 websocket `ack_flow_control_window_trigger_and_headers_match_reference_nats_server`（typed async-nats WINFC：ack_policy=FlowControl、flow_control=true、heartbeat=1s、max_ack_pending=10；6×450,000 字节消息；FC 请求出现在交付 3 条与 6 条后，响应后 floor 3/6，最终 delivered 6/6、floor 6/6、num_pending=0、num_ack_pending=0、num_redelivered=0；1 event 与官方一致）；lib 76、WebSocket 95→96、总 534、ref 372/1018（official 369 + raw3）、130 场景/650 图。
- **边界**：仅验证 2MB 初始窗口、窗口半满触发一次 FC、AckAll 响应清 pending、窗口翻倍到 4MB 后继续交付、心跳触发尾批 FC；未验证 fcid 存在期间 `(pbytes-fcsz)>=maxpb` 的 fcsz 扩展、多次 FC 持续 ramp 到 32MB、批量预选多消息精确窗口截断、交付顺序/停滞点精确时序；未覆盖 dsubj/ack reply 长度变化、最大消息、headers_only、rate limit/sample、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S129，JetStream Interest retention 下双 flow_control 消费者的 FC AckAll 消息移除）

- **目标**：验证 Interest retention 下两个无过滤 flow_control 消费者经 FC 响应头 AckAll 后消息仅在全部消费者确认时移除，并修复空过滤消费者的兴趣判定。
- **实现**：`js_store_message` 的 `has_interest` 与 `js_remove_interest_message_if_acked` 改用 `js_subject_matches_filters`（空过滤＝匹配全部主题）；上游依据为 InterestPolicy `needAck`/`ackMsg` 与无过滤消费者匹配全部。
- **验证**：新增 websocket `interest_flow_control_ack_all_removes_messages_match_reference_nats_server`（Interest stream S129 + CA/CB：ack_policy=FlowControl、flow_control=true、heartbeat=1s、max_ack_pending=10、无过滤；2 条小消息；CA 先以 FC 响应头 2/2 回复 → CA floor 2/2、stream 保留 2/1/2；CB 以 2/2 回复 → CB floor 2/2、stream 0/3/2；最终两消费者 delivered 2/2、floor 2/2、num_pending/num_ack_pending/num_redelivered=0；1 event 与官方一致）；lib 76、WebSocket 94→95、总 533、ref 371/1017（official 368 + raw3）、129 场景/645 图。
- **边界**：仅两个无过滤 flow_control 消费者、Interest retention、memory、账户 `$G`、2 条小消息、heartbeat=1s、max_ack_pending=10 的 FC AckAll 消息移除；未验证不同/重叠过滤、多主题、queue 订阅、超过 2 个消费者、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/rate limit/动态更新与重载/删除 reset 定时器/fcsz 精细扩展/批量预选精确窗口截断/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S128，JetStream ack_policy=flow_control WorkQueue retention 下的 FC AckAll 消息移除）

- **目标**：验证上游 `processFlowControl` AckAll 在 WorkQueue retention 的 `ackInPlace` 下对 `sseq` 与被删除 pending 序号调用 `mset.ackMsg`，从流存储删除已确认消息。
- **实现**：生产代码沿用 v0.490.0（`js_flow_control_ack_all` + `js_remove_interest_message_if_acked` 的 workqueue 分支）；新增 websocket 官方差分与候选显式断言。
- **验证**：新增 websocket `workqueue_flow_control_ack_all_removes_messages_match_reference_nats_server`（WorkQueue stream S128 + WQFC：ack_policy=FlowControl、flow_control=true、heartbeat=1s、max_ack_pending=2；5 条小消息；FC 响应头 2/2、4/4、5/5 → floor 2/4/5；stream messages 3/1/0、first_seq 3/5/6、last_seq 5/5/5；最终消费者 delivered 5/5、floor 5/5、num_pending/num_ack_pending/num_redelivered=0；最终 stream 0/6/5；1 event 与官方一致）；lib 76、WebSocket 93→94、总 532、ref 370/1016（official 367 + raw3）、128 场景/640 图。
- **边界**：仅 WorkQueue retention、单消费者、memory、账户 `$G`、小消息、max_ack_pending=2、heartbeat=1s 的 FC AckAll 消息移除；未验证 Interest retention、多消费者/多过滤、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/rate limit/动态更新与重载/删除 reset 定时器/fcsz 精细扩展/批量预选精确窗口截断/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S127，JetStream ack_policy=flow_control EOS FlowControl 定时器）

- **目标**：实现上游 `ackFlowControlEOSDelay=1s` 的 burst 结束 FlowControl：heartbeat>1s 时每次交付重置 1s 定时器，到期在活跃、pending>0、fcid 空时发送 FC 并重置心跳。
- **实现**：`JsConsumer.flow_eos_deadline`；`js_push_deliver` 在交付批次结束后对 `ack_policy=flow_control && heartbeat>1s` 设为 `now+1s`；`js_push_flow_control_eos` 在维护循环中于 `js_push_heartbeats` 前到期清除 deadline，条件满足时生成 FC subject、设置 fcid/fcsz、发送 `100 FlowControl Request`，并把 `next_push_heartbeat` 重置为 `now+heartbeat`。
- **验证**：新增 websocket `ack_flow_control_eos_flow_control_matches_reference_nats_server`（typed async-nats EOSFC：ack_policy=FlowControl、flow_control=true、idle_heartbeat=3s、max_ack_pending=10；3 条小消息；deliveries=[1,2,3]、FC 在交付 3 条后出现、first FC 前心跳数 0；FC 响应头 3/3 → floor 3/3、num_pending=0、num_ack_pending=0、num_redelivered=0；ACK 后无新 FC、下一控制帧为 Idle Heartbeat；1 event 与官方一致）；lib 76、WebSocket 92→93、总 531、ref 369/1015（official 366 + raw3）、127 场景/635 图。
- **边界**：仅验证 heartbeat>1s 时 1s EOS 定时器与单批发布的到期/发送/心跳重置；未验证连续延迟发布下 `fct.Reset` 间隔行为、fcsz 精细扩展/窗口半满+pending 组合、批量预选精确窗口截断、Interest/WorkQueue retention 下 FC AckAll 消息移除、pause/inactive、missed heartbeat/重连、priority/rate limit、动态更新与重载、删除 reset 定时器、file store、集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S126，JetStream ack_policy=flow_control FC 响应头 AckAll 与 pending 触发 FC）

- **目标**：实现上游 `processFlowControl` 的 headers→AckAll、`needFlowControl` 的 pending 达 maxp 触发与心跳触发 FC。
- **实现**：`publish_client_message` 传 headers；`js_flow_control(state, subject, headers)` 解析 `Nats-Last-Consumer`/`Nats-Last-Stream`；`js_flow_control_ack_all` 对齐 AckAll（floor=(pending[sseq].consumer_seq 或 ldseq, sseq)，删除 pending<=sseq，pending 空回落 delivered，对 lsseq 与删除序号 retention ack）；`js_push_flow_deliver_account(..., pending_after)` 以 `pending.len()-pending_after` 逐条对齐 `len(pending)>=maxp` 触发；`js_push_heartbeats` 心跳后对 pending>0、fcid 空的 AckFlowControl 消费者发送 FC 并设置 fcid/fcsz。
- **验证**：新增 websocket `ack_flow_control_response_headers_ack_all_match_reference_nats_server`（typed async-nats ACKFC：ack_policy=FlowControl、flow_control=true、heartbeat=1s、max_ack_pending=2；5 条小消息；FC 响应头 Last-Consumer/Last-Stream=2/2、4/4、5/5 → floor 2/4/5，最终 5/5、num_ack_pending=0、num_pending=0、num_redelivered=0；1 event 与官方一致）；lib 76、WebSocket 91→92、总 530、ref 368/1014（official 365 + raw3）、126 场景/630 图。
- **边界**：未实现心跳大于 1s 时 1s 的 EOS 定时器（ackFlowControlEOSDelay）、fcsz 扩展/窗口半满与 pending 同时满足的精细组合、批量预选多消息精确窗口截断；仅验证单消费者、memory、账户 `$G`、小消息、Limits retention；未验证 Interest/WorkQueue retention 下 FC AckAll 消息移除；未覆盖 missed heartbeat/重连/pause/priority/rate limit/动态更新与重载/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S125，JetStream ack_policy=flow_control 配置、默认值与 ACK 主题抑制）

- **目标**：实现 `ack_policy=flow_control` 的默认值、校验与 ACK 主题抑制，匹配上游 `setConsumerConfigDefaults`/`checkConsumerCfg`/不订阅 ACK 主题/`checkPending` 零 AckWait 行为。
- **实现**：`js_parse_consumer_config` 解析顶层 `pedantic`；非 pedantic 默认 `flow_control=true`、`idle_heartbeat=1s`；AckWait 默认只给 explicit/all；校验 10218/10219/10052(HTTP 500)/10220/10221/10222；`js_ack` 对 flow_control 直接返回；`js_ack_wait_duration` 对 none/flow_control 返回 0，`js_pending_due` 在 0 时返回 false。
- **验证**：新增 websocket `ack_flow_control_config_and_ack_subject_match_reference_nats_server`（typed 默认值、9 类错误/成功矩阵、ACK 主题忽略、300ms 无额外 delivery；1 event 与官方一致）；lib 76、WebSocket 90→91、总 529、ref 367/1013（official 364 + raw3）、125 场景/625 图。
- **边界**：仅 flow_control 配置默认值/校验/ACK 主题抑制/AckWait=0 无重投递；FC 响应头 Nats-Last-Consumer/Nats-Last-Stream 驱动 AckAll、pending 达 max_ack_pending 触发 FC、EOS/心跳触发 FC 与工作队列保留语义未实现；pedantic 仅作用于 flow_control 默认值；未覆盖 backoff 正常运行、动态更新/重载、删除 reset 定时器、多消费者、file store、集群/leaf/gateway/API 412/多账户/tier/mirror/source/并发；其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S124，JetStream flow control v2 空 domain 与错误 fcid）

- **目标**：补齐 S123 的空 domain `_` v2 FC/ACK 主题与错误 fcid 响应忽略边界。
- **实现**：生产代码沿用 v0.486.0；新增 websocket 差分与候选显式断言。
- **验证**：新增 websocket `push_flow_control_v2_empty_domain_and_wrong_fcid_match_reference_nats_server`（flag+无 domain、6×450,000 字节、5 条停滞/错误 fcid 400ms 无恢复/正确响应后 6 条；1 event 与官方一致）；lib 76、WebSocket 89→90、总 528、ref 366/1012（official 363 + raw3）、124 场景/620 图。
- **边界**：仅空 domain + 账户 `$G` + push flow_control=true/ack_policy=explicit；未覆盖其他账户哈希、v1 客户端收到 v2 FC、domain 切换/动态重载、ack_policy=flow_control（FC ACK/EOS/心跳范围校验）、批量预选精确窗口截断/多 FC 并发/window ramp、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/并发；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S123，JetStream flow control v2 subject）

- **目标**：在 `js_ack_fc_v2` 开启时让 FC reply 使用 v2 domain/account hash 格式，并验证与 v2 ACK 组合。
- **实现**：`js_push_flow_control_subject` 增加 ack_v2/domain 参数（v2：`$JS.FC.<domain>.<accHash>.<stream>.<consumer>.<4位base62>`；v1 保持）；`js_push_flow_deliver_account` 读取 State 的 flag/domain；`js_flow_control` 兼容 v1/v2 解析。
- **验证**：新增 websocket `push_flow_control_v2_subject_matches_reference_nats_server`（flag+domain s123-domain、4×450,000 字节；FC v2 reply 前缀与 v2 ACK 前缀、FC 响应后 4 条交付/ACK floor 4/4；1 event 与官方一致）；lib 76、WebSocket 88→89、总 527、ref 365/1011（official 362 + raw3）、123 场景/615 图。
- **边界**：仅 flag 开启 + domain 非空 + 账户 `$G` 的 FC v2 与 v2 ACK 组合；未覆盖空 domain、其他账户哈希、ack_policy=flow_control、FC 响应 ACK/EOS、批量预选多消息精确窗口截断/多 FC 并发/window ramp、v1/v2 混合客户端、动态 flag 重载、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S122，JetStream push flow control 与配置校验）

- **目标**：实现 push consumer `flow_control` 窗口（32MB pblimit、初始 2MB maxpb）、`$JS.FC.*` FC 请求/响应、`Nats-Consumer-Stalled` 心跳与 heartbeat/FC 配置校验。
- **实现**：`js_parse_consumer_config` 增加 10083/10088/10089/10108 校验；`JsConsumer.flow_*` 窗口状态；`js_push_flow_deliver_account` 累计 pbytes 并发送 FC；`js_push_deliver` pbytes>maxpb 门控；`js_flow_control` 处理响应、翻倍窗口并恢复；`js_push_heartbeats` 附加 stalled 头。
- **验证**：新增 websocket `push_flow_control_and_validation_match_reference_nats_server`（4 种配置错误 + 7×450,000 字节 FC 停滞/心跳/恢复 2 聚合 events 与官方一致）；lib 76、WebSocket 87→88、总 526、ref 364/1010（official 361 + raw3）、122 场景/610 图。
- **边界**：仅 push flow_control=true + ack_policy=explicit 的单窗口单 FC 请求；未覆盖 ack_policy=flow_control、FC v2 flag、FC 响应 ACK/EOS、批量预选多消息精确 pmsg.size 截断/多 FC 并发/window ramp 到 32MB、配置校验其他组合、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S121，JetStream push consumer idle heartbeat）

- **目标**：实现 push consumer 配置 `idle_heartbeat`，在无投递空闲时向 deliver subject 发送带 Last-Consumer/Last-Stream 的 100 Idle Heartbeat，并在实际投递后重置定时器。
- **实现**：`JsConsumer.next_push_heartbeat`；创建时按 `idle_heartbeat` 初始化；维护 ticker 的 `js_push_heartbeats` 到期且存在 deliver subject 兴趣时发送 HMSG；`js_push_deliver` 实际投递后重置。
- **验证**：新增 websocket `push_idle_heartbeat_matches_reference_nats_server`（官方 async-nats idle_heartbeat=250ms，初始 0/0 心跳、publish/ACK 后 1/1 心跳；1 event 与官方一致）；lib 76、WebSocket 86→87、总 525、ref 363/1009（official 360 + raw3）、121 场景/605 图。
- **边界**：仅 push 基础 idle heartbeat；未实现 flow control（$JS.FC.*、Nats-Consumer-Stalled、FC 窗口/ACK、FC v2 flag 半边）；未覆盖 pull idle_heartbeat 更多交互/missed heartbeat/重连/暂停/priority/rate limit/多消息/删除/reset 定时器细节；仅单账户 memory 单 push；未覆盖 file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S120，JetStream `CONSUMER.RESET` 边界与 push 重投验证）

- **目标**：补齐 S119 明确列出的 RESET 边界：零值请求等价、无效 JSON/字段类型错误、`by_start_time` 起点、缺失 consumer/stream 超时、push consumer reset 重投。
- **实现**：生产代码沿用 v0.482.0；新增官方差分测试与候选显式断言。
- **验证**：新增 websocket `consumer_reset_boundaries_and_push_match_reference_nats_server`（3 聚合 events 与官方一致）；lib 76、WebSocket 85→86、总 524、ref 362/1008（official 359 + raw3）、120 场景/600 图。
- **边界**：本轮不新增其他 JetStream 能力；仅单账户 memory stream、pull/push 各一个消费者；未覆盖 pending redelivery/ack_wait/NAK、pause/priority/rate limit、多 batch/并发 waiters、stream identity 响应头、额外未知 JSON 字段、非 500ms 精度超时、file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S119，JetStream `CONSUMER.RESET` 重置交付状态）

- **目标**：实现 `CONSUMER.RESET.<stream>.<consumer>` 的单机交付状态重置，包括 seq 0→ack floor+1、deliver policy 起点校验、pending/delivered/ack floor/last_active 重置与 last_per_subject skip list 重建。
- **实现**：`handle_js_api` 新增 RESET 分支；`js_parse_consumer_reset_request`（空体/JSON/错误）；`js_consumer_reset_sequence`（all/by_start_sequence/by_start_time/其他 not allowed，最小 1）；`js_consumer_reset_error`；重置状态并唤醒 push/pull。
- **验证**：新增 websocket `consumer_reset_and_delivery_state_match_reference_nats_server`（官方 async-nats typed reset；3 聚合 events 与官方一致）；lib 76、WebSocket 84→85、总 523、ref 361/1005（official 358 + raw3）、119 场景/595 图。
- **边界**：仅单账户 memory stream、pull consumer；push reset、by_start_time below start time、无效 JSON/类型错误、缺失 consumer 超时与 null/{}/seq0 等价已由后续 S120 补齐；扩展 JSON/负数/超大 seq/stream identity 响应头仍未覆盖；未覆盖 pending redelivery/ack_wait/NAK、pause/priority/rate limit 交互、多 batch/并发 waiters、file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S118，JetStream ACK v2 回复主题与 v1/v2 ACK 解析）

- **目标**：实现 `feature_flags.js_ack_fc_v2` 控制下的 ACK v2 回复主题生成（domain/account hash），并兼容解析 v1/v2 ACK 主题。
- **实现**：`State.js_ack_format_v2`/`jetstream_domain` 缓存配置；`ack_reply_subject` 在 flag 开启时生成 v2，默认保持 v1；`js_account_hash` 实现 SHA-256 前 8 字节 %62；`js_ack_fields` 统一 9-token v1 / >=11-token v2 解析，并用于 ack floor 与 workqueue 消息移除。
- **验证**：新增 websocket `ack_v2_subject_and_ack_processing_match_reference_nats_server`（v2+domain 与 v1 默认两组配置；官方 async-nats 观察 push delivery reply 主题、纯 ACK 后 ack floor、workqueue ACK 后 messages=0；4 events 与官方一致）；lib 76、WebSocket 83→84、总 522、ref 360/1002（official 357 + raw3）、118 场景/590 图。
- **边界**：仅 ACK 主题 v2 生成与 v1/v2 纯 ACK 解析；`$JS.FC.*` flow control 的 v2 半边未实现/未覆盖；未覆盖 +NXT/NAK/TERM/WPI/ack_wait 重投/@deliver 后缀/扩展主题/动态 flag 重载；仅单账户 `$G` memory stream（limits/workqueue 各一个 push consumer）；未覆盖多账户/tier/mirror/source/域切换/file store/集群/leaf/gateway/API 412/并发；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S117，JetStream `ACCOUNT.INFO` domain 投影与默认 API 可用性）

- **目标**：`$JS.API.INFO` / `$JS.<domain>.API.INFO` 响应在配置 domain 时包含 `JetStreamAccountStats.Domain`，并验证默认 `$JS.API` 在 domain 配置下仍可用。
- **实现**：`$JS.API.INFO` handler 在 `jetstream_domain` 非空时加入 `domain` 字符串；默认与域 API 共用 INFO 分支。
- **验证**：新增 websocket `domain_account_info_and_default_api_match_reference_nats_server`（默认 typed create + 默认/域 typed query_account + 原始 INFO；1 event 与官方一致）；lib 76、WebSocket 82→83、总 521、ref 359/998（official 356 + raw3）、117 场景/585 图。
- **边界**：仅 ACCOUNT.INFO domain 投影与 STREAM create/默认 API 可用性；未覆盖 `/jsz` 顶层 domain、`/accountz` 或其他 monitoring stats；未覆盖账户限制/多账户、tier、advisories、域限定 ACK/deliver/priority、跨域导入导出、mirror/source alternates、域切换/动态重载、consumer/DIRECT.GET/KV/Object Store 端点经 domain、file store/集群/leaf/gateway/API 412/并发；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S116，JetStream `$JS.<domain>.API` 路由与 StreamInfo domain 投影）

- **目标**：配置 `jetstream.domain` 时支持 `$JS.<domain>.API.*` 路由，并在 INFO/UPDATE/LIST 的 StreamInfo 响应包含 domain（CREATE 不含）。
- **实现**：`publish_client_message` 域前缀规范化；`js_stream_info` 在 include_created 且 domain 非空时加入 domain；保留默认 `$JS.API` 分支。
- **验证**：新增 websocket `domain_api_routing_and_stream_info_domain_match_reference_nats_server`（with_domain typed create + 原始 CREATE/INFO/UPDATE/LIST；1 event 与官方一致）；lib 76、WebSocket 81→82、总 520、ref 358/997（official 355 + raw3）、116 场景/580 图。
- **边界**：仅 STREAM 四端点与 typed 创建；未验证默认 API 并发可用性；未覆盖域限定 ACK/deliver/priority、advisories/events、跨域导入导出、mirror/source alternates、域切换/动态重载、consumer/DIRECT.GET/KV/Object Store 端点逐项差分、file store/集群/leaf/gateway/多账户/API 412/并发；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S115，JetStream `CONSUMER.PAUSE` 交付抑制与到期恢复）

- **目标**：补齐 S114 留下的暂停期间 push/pull 交付抑制与 deadline 后自动唤醒。
- **实现**：`JsConsumer.pause_woken`、`js_consumer_is_paused`、push deliver guard、pull selection gate、ticker `js_wake_unpaused_consumers`；暂停 API 更新重置 wake 状态；到期恢复 push/pull。
- **验证**：新增 websocket `consumer_pause_suppresses_then_resumes_delivery_matches_reference_nats_server`（push P1 独立 deliver subject、pull C1；near-future pause，150ms 无交付，到期后两条恢复并保留 ack reply；1 event 与官方一致）；S114 回归通过；lib 76、WebSocket 80→81、总 519、ref 357/996（official 354 + raw3）、115 场景/575 图。
- **边界**：仅单账户 memory stream、每类一个 consumer、近未来暂停到期恢复；未单独覆盖显式 resume 立即唤醒、长 pause、多消息/批量、ack_wait/heartbeat/flow control/rate limit/max_ack_pending 完整交互、no_wait/expires 竞争、断连/重订阅、update/delete/pause 并发、advisory/events、file store/集群/镜像/marker/API 412；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S114，JetStream `CONSUMER.PAUSE` 请求、配置与 ConsumerInfo 投影）

- **目标**：对齐上游 `jsConsumerPauseRequest` 的请求/响应、`pause_until` 配置更新与 ConsumerInfo paused/pause_remaining 投影；本轮明确不实现交付抑制。
- **实现**：新增 pause parser/error helper、UTC 规范化、零值清除/非零保存、响应 paused/remaining、Info 投影；解析先于 lookup。
- **验证**：新增 websocket `consumer_pause_request_and_info_match_reference_nats_server`（25 个归一化结果、17 PAUSE + 8 INFO；1 event 与官方一致）；lib 76、WebSocket 79→80、总 518、ref 356/995（official 353 + raw3）、114 场景/570 图。
- **边界**：**未实现暂停期间 push/pull 交付抑制、到期定时恢复、pause advisory/events、signal waiter、与 ack_wait/heartbeat/flow control 交互**；仅单账户 memory stream；未覆盖时区/小数秒/非法时间完整文案/新 consumer create pause_until/update-pause-delete 并发/clustering/file store/API 412；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S113，JetStream `DIRECT.GET` `multi_last` 多消息响应）

- **目标**：对齐上游 `getDirectMulti`/`MultiLastMsgs` 的末条选择、去重、上限、`up_to_*`、batch/max_bytes 与 EOB。
- **实现**：新增 `js_direct_get_multi_selection`；multi handler 逐条递减 pending、dgb（忽略 no_hdr）、batch>0/max_bytes 截断、`204 EOB` 带 `Nats-UpTo-Sequence`；413/404 No Results。
- **验证**：新增 websocket `direct_get_multi_last_matches_reference_nats_server`（16 请求，含 S113B 1025 subjects 413；1 event 与官方一致）；S109–S112 回归通过；lib 76、WebSocket 78→79、总 517、ref 355/994（official 352 + raw3）、113 场景/565 图。
- **边界**：仅单账户 memory stream；未覆盖 file store、集群/leaf/gateway、镜像、marker、并发写删、TTL/删除/过期、1024 恰界、同时间戳、max_bytes 与 batch 同时命中、默认 MaxPending 精确边界、负 max_bytes/负 batch、加载失败、API 412、required api level；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S112，JetStream `DIRECT.GET` `start_time` 单消息与 batch 时间起点）

- **目标**：将 `start_time` 通过 memory store `GetSeqFromTime` 语义应用到单消息 DIRECT.GET，并验证 batch 时间起点。
- **实现**：单消息 batch=0/multi_last 空时用 `js_msg_get_start_sequence` 计算 lookup seq；batch 复用 S111 selection 的 start_time 起点；无结果 404、坏时间 408。
- **验证**：新增 websocket `direct_get_start_time_matches_reference_nats_server`（STREAM.MSG.GET 读取时间 + 9 单消息 + 5 batch 请求；1 event 与官方一致）；S109/S111 回归通过；lib 76、WebSocket 77→78、总 516、ref 354/993（official 351 + raw3）、112 场景/560 图。
- **边界**：仅单账户 memory stream；未实现 multi_last/up_to multi/单消息 start_time+multi_last；未覆盖同时间戳多消息、纳秒/时区/leap second、删除/过期/TTL 空洞复杂边界、并发写删、极大 batch、max_bytes 默认精确边界、负 max_bytes、file store、集群/leaf/gateway、镜像、marker、API 412、required api level；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S111，JetStream `DIRECT.GET` batch、pending/last headers 与 EOB）

- **目标**：对齐上游 `getDirectRequest` 的 batch/EOB、pending/last headers、max_bytes、no_hdr 语义。
- **实现**：`JsDirectGetRequest` 保存 max_bytes；新增 `js_direct_get_batch_selection`/`js_direct_get_message_headers`；batch!=0 发送 dgb/无头消息，按 stored subject+headers+payload 累计 max_bytes，非 no_hdr 递减 pending、每帧更新 last，发送 204 EOB；batch>0 首条 404 无 EOB；batch<0 仅 EOB；batch=0 保持单消息。
- **验证**：新增 websocket `direct_get_batch_and_eob_match_reference_nats_server`（13 batch 请求、多帧收集；1 event 与官方一致）；lib 76、WebSocket 76→77、总 515、ref 353/992（official 350 + raw3）、111 场景/555 图。
- **边界**：仅单账户 memory stream；未实现/未覆盖 multi_last、up_to_seq/up_to_time multi、单消息 start_time、batch 中途错误细节、极大 batch/流、并发写删过期、max_bytes 默认 MaxPending 精确边界、负 max_bytes、file store、集群/leaf/gateway、镜像、subject delete markers、API 412、required api level；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S110，JetStream `STREAM.INFO` subjects_filter 分页与 deleted_details）

- **目标**：对齐上游 `jsStreamInfoRequest` 的请求解析、`subjects_filter` 计数/100000 分页与 `deleted_details` 缺失序列。
- **实现**：新增 `JsStreamInfoRequest`/`js_parse_stream_info_request`；仅 `{`/`[` 解析，strict 10025 先于 lookup；`js_stream_info_with_request` 实现 subject 计数/过滤、total/offset=max(offset,0)/limit=100000、字典序切页、超界保留 offset、deleted_details 缺失序列。
- **验证**：新增 websocket `stream_info_subject_filter_deleted_details_matches_reference_nats_server`（typed info_with_subjects + 34 个原始请求；1 event 与官方一致）；lib 76、WebSocket 75→76、总 514、ref 352/991（official 349 + raw3）、110 场景/550 图。
- **边界**：仅单账户 memory stream；未覆盖 file store、集群/复制/leader/offline、镜像/source、跨账户、subject delete markers、真实 file 索引/恢复、TTL/删除/清理竞态、超过 100000 subjects 多页、strict=false 官方差分、API level 412、完整 StreamInfo mirror/sources/alternates；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S109，JetStream `DIRECT.GET` 请求校验、`no_hdr` 与状态优先级）

- **目标**：按上游 `processDirectGetRequest`/`processDirectGetLastBySubjectRequest`/`getDirectRequest` 实现 DIRECT.GET 的请求校验、408 状态、单消息 `no_hdr` 与缺失/禁用 stream 503 优先级。
- **实现**：新增 `JsDirectGetRequest`/`js_parse_direct_get_payload`/`js_parse_direct_get_request`；无后缀空体/无选择器 408 Empty、坏 JSON/类型 408 Malformed、选择器冲突 408 Bad；后缀空体有效且 seq/batch/start_time/multi_last/up_to_* 等 408 Bad；未知字段忽略；`no_hdr` 省略所有 headers；缺失 stream 404→503；`js_find_message` 忽略 seq 0 与空 next_by_subj。
- **验证**：新增 websocket `direct_get_request_validation_matches_reference_nats_server`（54 个请求覆盖 Empty/Malformed/Bad/成功/`no_hdr`/缺失与禁用 stream；1 event 与官方一致）；lib 76、WebSocket 74→75、总 513、ref 351/990（official 348 + raw3）、109 场景/545 图。
- **边界**：仅单账户 memory stream 单消息 DIRECT.GET；未实现 batch、multi_last、start_time、up_to_seq、up_to_time、max_bytes/EOB 多消息语义及 file/集群/leaf/gateway/镜像/412/TTL/计数器/并发；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S108，JetStream 三 API 空请求校验）

- **目标**：修复 `STREAM.DELETE`/`CONSUMER.INFO`/`CONSUMER.DELETE` 忽略请求体的问题，按上游 `isEmptyRequest` 接受空体/空对象并拒绝其他 payload。
- **实现**：新增 `js_is_empty_request`，三 API 在 lookup/删除前检查，非空返回 400/10038/`expected an empty request payload`，使用各自 response type。
- **验证**：新增 websocket `stream_consumer_empty_request_validation_matches_reference_nats_server`（三 API 对 x/非空对象/数组/null/空白均 10038；空体/{}/空白空对象成功；info/delete/stream delete 资源未被误删并随后成功删除；1 event）；lib 76、WebSocket 73→74、总 512、ref 350/989（official 347 + raw3）、108 场景/540 图。
- **边界**：仅单账户 memory stream 三 API；未覆盖 file/集群/跨账户/trace/atomic/batch、真实 scatter/gather、集群 proposal、consumer 类型/过滤差异、consumer info 全字段、其他潜在空请求 endpoint、极大 JSON/无效 UTF-8/深层嵌套；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S107，JetStream `CONSUMER.NAMES`/`CONSUMER.LIST` 严格分页与解析顺序）

- **目标**：修复 consumer 分页请求 strict 解析、offset 类型/夹取、parse-before-stream 顺序与统一错误响应。
- **实现**：新增 `JsConsumerPageRequest`/`js_parse_consumer_page_request`/`js_consumer_page_error`；非 JSON 默认 offset0；strict 未知字段/EOF/类型/数组 10025；offset 负数归零并夹到 total；先解析再 lookup；stream not found 与解析错误统一 shape，consumers []。
- **验证**：新增 websocket `consumer_names_list_validation_matches_reference_nats_server`（创建 S107 与 C1/C2/C3；typed consumer_names；NAMES/LIST offset1/10/-1/not-json；strict 错误；missing stream 坏 JSON 10025 与有效 {} 404/10059；1 event）；lib 76、WebSocket 72→73、总 511、ref 349/988（official 346 + raw3）、107 场景/535 图。
- **边界**：仅单账户 memory stream CONSUMER.NAMES/LIST；未覆盖 file/集群/跨账户/trace/atomic/batch、真实 scatter/gather/offline/missing、strict=false 官方差分、超过 1024/256 大分页、完整 ConsumerInfo 字段与 ts、ephemeral/内部 consumer 可见性、LIST offline/missing、consumer 并发/排序竞态；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S106，JetStream `STREAM.NAMES`/`STREAM.LIST` 严格分页与 subject filter）

- **目标**：补齐 NAMES/LIST strict 请求解析、offset/subject 类型、列表 subject filter、SubjectsCollide、offset 夹取与错误响应结构。
- **实现**：新增 `JsStreamPageRequest`/`js_parse_stream_page_request(payload, strict, is_names)` 与 `js_stream_page_error`；非 JSON 默认分页；strict 未知字段/类型/数组/截断；两 API filter + `js_filters_overlap`；offset 负数归零并夹到 total；LIST 修复 filter/offset；错误响应 total/offset/limit0 与 streams null/[]。
- **验证**：新增 websocket `stream_names_list_validation_matches_reference_nats_server`（三步创建 A/B/C；typed stream_names；NAMES/LIST filter exact/wildcard、offset1/10/-1、not-json、strict 错误；1 event）；lib 76、WebSocket 71→72、总 510、ref 348/987（official 345 + raw3）、106 场景/530 图。
- **边界**：仅单账户 memory Streams NAMES/LIST；未覆盖 file/集群/跨账户/trace/atomic/batch、真实 scatter/gather/offline/missing、strict=false 官方差分、超过 1024/256 大分页、真实 StreamInfo 全字段与 ts、无 subjects 的名称回退碰撞、LIST offline/missing、STREAM.INFO deleted_details/subjects_filter/分页；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S105，JetStream `STREAM.PURGE` 严格请求校验与零值归一化）

- **目标**：修复 PURGE 请求 strict 解码、seq+keep 冲突、零值语义与错误响应 `purged:0`，保持非 JSON 全量 purge。
- **实现**：新增 `JsStreamPurgeRequest`/`js_parse_stream_purge_request`/`js_is_json_object_or_array`；非 JSON/空体返回 None；strict 未知字段/类型/数组/截断 10025；seq+keep 10003；seq=0/keep=0/空 filter 归一化 None；解析先于 stream/sealed/deny；`js_stream_purge_error` 统一错误响应含 purged:0。
- **验证**：新增 websocket `jetstream_purge_validation_matches_reference_nats_server`（seq+keep 10003、unknown/类型/数组/截断 10025、状态保持 5/1/5；seq:0 全量 5；keep:0 全量 2；空 filter 全量 5；非 JSON 全量 5；typed sequence20 purged2 状态 3/20/22；1 event）；lib 76、WebSocket 70→71、总 509、ref 347/986（official 344 + raw3）、105 场景/525 图。
- **边界**：仅单账户 memory stream STREAM.PURGE；未覆盖 file/集群/跨账户/trace/atomic/batch、真实 file 索引/冷热分区、strict=false 官方差分、filter 通配符/无效 subject 错误、seq 超过 last_seq 的 compact 边界、consumer filter/pending 全字段、rate reservation、subject delete marker、部分失败与错误 purged 非零；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S104，JetStream `STREAM.MSG.GET` 请求校验、`no_hdr` 与 `start_time`）

- **目标**：补齐 MSG.GET 请求校验、严格 JSON 类型/语法/未知字段错误、batch/max_bytes 与选择器冲突、`no_hdr` 与 `start_time`。
- **实现**：新增 `JsMsgGetRequest`/`js_parse_msg_get_request(payload, strict)` 与字段类型 helper；空请求/空对象 10003；strict 截断 `unexpected EOF`、未知字段 10025、字段类型 Go 文案；batch/max_bytes >0 和五种选择器冲突 10003；先解析后查 stream；`js_msg_get_start_sequence` 按 RFC3339 时间选首条；`no_hdr` 省略 hdrs；移除无调用的 `js_get_message`。
- **验证**：新增 websocket `jetstream_msg_get_validation_matches_reference_nats_server`（typed seq/首条/下一条/末条与缺失 10037；no_hdr；start_time 首条与 2099 后无消息；空/冲突/batch/max_bytes 10003；未知字段/类型/截断 10025；1 event，仅归一化 time）；lib 76、WebSocket 69→70、总 508、ref 346/985（official 343 + raw3）、104 场景/520 图。
- **边界**：仅单账户 memory stream MSG.GET；未覆盖 file/集群/跨账户/trace/atomic/batch、真实索引式时间查找、删除区间/同时间多消息、batch 批量实现、multi_last/up_to_* 语义、invalid RFC3339 精确文案、strict=false 官方差分、last_by_subj 通配符、DIRECT.GET 对照与集群 proposal；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S103，JetStream `STREAM.MSG.DELETE` 请求/错误语义）

- **目标**：修复缺失序列错误码与文案，并补齐严格请求解码的空请求、未知字段、类型/语法错误，保持成功删除与 first_seq/pending 语义。
- **实现**：新增 `js_parse_msg_delete_request(payload, strict)`，对齐 `isEmptyRequest`/`s.unmarshalRequest`/`JSApiMsgDeleteRequest`：空体/空对象 10003；strict 截断 JSON `unexpected EOF`、未知字段 10025、字段类型 Go 文案、`seq` 默认 0；处理顺序改为先解析请求再查 stream；缺失序列 400/10043 `sequence {seq} not found`；`no_erase` 类型校验、成功响应与状态更新保持。
- **验证**：新增 websocket `jetstream_msg_delete_errors_match_reference_nats_server`（typed 删除 seq2 成功、重复 10043；空体/`{}`/空白空对象 10003；`seq:0` 10043；未知字段 10025；seq 字符串/负数、no_erase 字符串类型错误；截断 JSON unexpected EOF；no_erase 删除 seq1 成功；未知字段请求不删除；typed 删除 seq3 最终 0/4/3；1 event）；lib 76、WebSocket 68→69、总 507、ref 345/984（official 342 + raw3）、103 场景/515 图。
- **边界**：仅单账户 memory stream typed delete/Client request；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 erased 数据布局、no_erase 文件擦除差异、strict=false 官方差分、rate reservation 竞态、push 重投递、subject marker、consumer 全字段与集群 proposal；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S102，JetStream 消息级 TTL `Nats-TTL`）

- **目标**：补齐消息 TTL 解析、错误语义、到期删除与 `never`/`max_age` 交互。
- **实现**：`js_message_ttl` 对齐 `parseMessageTTL`（Go duration ≥1s 取整秒、大小写不敏感 `never`=-1、数值回退上游 `parseInt64`、无效 Err）；发布入口合法非零且禁用返回 10166、无效在期望/rollup/去重/计数器后返回 10165；`js_expire_stream` 从保留 header 解析，正 TTL 与 `max_age` 任一到期即删、`never` 绕过 `max_age`，并终止 pending；新增 lib 单测 `message_ttl_parser_matches_upstream_examples`。
- **验证**：新增 websocket `jetstream_message_ttl_matches_reference_nats_server`（`S102D` 禁用流普通 seq1、`1s`/`NEVER`/`1`→10166、短/非法/`0`/尾随空格→10165、`00` 接受 seq2；`S102` 启用流多种错误、普通/1s/1/1.5s/3s 的到期阶段与 DIRECT.GET header；`S102N` allow TTL+max_age=1s 的 never/普通/5s 最终仅 never；1 event）；lib 75→76、WebSocket 67→68、总 506、ref 344/983（official 341 + raw3）、102 场景/510 图。
- **边界**：仅单账户 memory stream typed PublishMessage；未覆盖 sourced/mirror/跨账户/集群/file 重启/trace/atomic/batch、subject delete marker、调度、TTL 对 push/pull pending/重投递完整影响、与 limits/rollup/cleanup 的复杂交互及其他 header 优先级组合；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S101，JetStream 消息计数器 `Nats-Incr`）

- **目标**：补齐计数流发布语义：缺失/非法/禁用/payload/互斥 header 错误，任意精度有符号累计，规范 JSON payload，原始 `Nats-Incr` 保留，去重不增量，成功 PubAck `val`。
- **实现**：`JsCounterNumber` 字符串十进制镜像 `big.Int`；`js_counter_headers_incompatible` 检查六个互斥 header；`publish_client_message` 提前返回 10168/10170/10171，计数流缺失在期望/rollup 后返回 10169，去重优先于累计；`js_counter_next_total` 读取同 subject 最新 payload，生成 `{"val":"..."}`，重查 `max_msg_size` 后存储；成功 ack 带 `val`；损坏前值 10172。
- **验证**：新增 websocket `jetstream_message_counter_matches_reference_nats_server`（`S101D` 普通发布 seq1、增量/带 payload 增量 10168；`S101` 缺失 10169、bogus 10171、增量+payload 10170、六类互斥 header 10171 且不存储；+1→1、+2→3、-3→0、+1→1、-1→0；Nats-Msg-Id 首存 seq6 val=1、重发 duplicate/无 val、再 +1 seq7 val=2；大整数 ...892→...893；DIRECT.GET 校验 payload 与 header；最终 9/1/9；1 event）；lib 保持 75、WebSocket 66→67、总 504、ref 343/982（official 340 + raw3）、101 场景/505 图。
- **边界**：仅单账户 memory stream typed PublishMessage ASCII 十进制增量；未覆盖 sourced/`Nats-Counter-Sources`/跨账户/集群/file 重启/trace/atomic/batch、存储损坏 10172 官方差分、淘汰后累计恢复、rollup 后重算及 TTL/调度组合；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S100，JetStream 保留 header 值解析）

- **目标**：对齐上游 `getHeader`/`sliceHeader`：key 大小写敏感、仅跳过前导空格、保留值尾随空格，修正小写保留 header 被误识别及尾随空格值被 `trim` 接受的问题。
- **实现**：重写 `js_header_value` 复用 `header_key_index`（精确 key、CRLF 前导、紧跟冒号、相对偏移 `<2` 语义），跳过 key 后前导 `' '`，收集到 CRLF 保留尾随空格；所有保留 header 调用方共用；`js_rollup_value`/`js_expected_u64_header` 保持在其上处理。
- **验证**：新增 websocket `jetstream_reserved_header_value_parsing_matches_reference_nats_server`（S100 allow_rollup memory：小写 `nats-expected-stream: OTHER` 忽略接受 seq1；`Nats-Expected-Stream: "S100 "` 400/10060；`Nats-Expected-Last-Sequence: "1 "` 400/10071 actual1；状态保持1/1/1；规范 expected stream 接受 seq2、状态2/1/2；小写 `nats-rollup: ALL` 不 rollup 接受 seq3、最终3/1/3；1 event）；lib 保持 75、WebSocket 65→66、总 503、ref 342/981（official 339 + raw3）、100 场景/500 图。
- **边界**：仅 typed `PublishMessage` ASCII 小写保留 key 与尾随空格/规范值；未覆盖前导 tab/多空格/无 CRLF/重复 header/Unicode/非UTF-8/畸形 header，未逐项官方差分其他共用调用方，未覆盖 sourced/mirror/跨账户/集群/batch/file 重启/trace；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S99，JetStream `Nats-Rollup` 大小写规范化）

- **目标**：对齐上游 `getRollup` 的 `strings.ToLower`，使 `SUB`/`ALL` 执行 rollup，非法值错误描述使用小写值。
- **实现**：新增 `js_rollup_value`（过滤空值并 `to_lowercase`）；`rollup_rejection` 与 `js_store_message` 共用，分别做 allow_rollup/deny_purge、合法 sub/all 判断和实际按 subject/全 stream 清除后存储；`discard_new_per_subject` 的非空判断保持原样。
- **验证**：新增 websocket `jetstream_rollup_header_case_normalization_matches_reference_nats_server`（S99 memory stream allow_rollup/allow_direct；a1 seq1、b1 seq2、a2 seq3；s99.a + Nats-Rollup SUB + a3 → seq4、状态 2/2/4；s99.b + ALL + b2 → seq5、状态 1/5/5；s99.a + BOGUS → 500/10111/"rollup value invalid: \"bogus\"" 不存储、最终 1/5/5；1 event）；lib 保持 75、WebSocket 64→65、总 502、ref 341/980（official 338 + raw3）、99 场景/495 图。
- **边界**：仅单账户 memory stream typed `PublishMessage` 的 `SUB`/`ALL`/`BOGUS` ASCII 值；未覆盖混合/Unicode/空白/rollup not permitted 专项、其他 header 组合、sourced/mirror/跨账户/集群/batch/file 重启/trace 或每条清除消息/consumer pending 的完整效果；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S98，JetStream 入站状态行规范化）

- **目标**：实现上游 `removeHeaderStatusIfPresent`，使带状态行 HPUB 的 `NATS/1.0 200 OK` 在 JetStream 大小检查与存储前去除，而核心订阅保留原始状态行。
- **实现**：新增 `js_headers_without_status`（仅 `NATS/1.0` 前缀且首个 CR>8 时删除 prefix 后至 CR 的状态文本，规范化后 len=12 → None，否则 `Cow`）；JetStream 分支先调用它、再调用 S94 的 `js_headers_without_request_info`；过滤结果用于全部期望/rollup/大小/dedup/存储，核心投递仍用原始 headers。
- **验证**：新增 websocket `jetstream_status_header_normalization_matches_reference_nats_server`（S98 memory stream max_msg_size=24 allow_direct；raw HPUB `NATS/1.0 200 OK`+X-Keep:v 30B→23B 接受 seq1，核心订阅 200/OK/X-Keep，DIRECT.GET 存储 X-Keep；仅状态行 header 规范化 nil 接受 seq2，核心 200/OK，存储无 X-Keep；最终 messages2/first1/last2；1 event）；lib 保持 75、WebSocket 63→64、总 501、ref 340/979（official 337 + raw3）、98 场景/490 图。
- **边界**：仅单账户 memory stream raw HPUB `200 OK` 状态行、空 payload；未覆盖其他状态码/描述、畸形状态行、与 Nats-Request-Info 同时出现、sourced/mirror/跨账户/集群/batch/file 重启/trace 或完整系统 header 比较；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S97，JetStream `Nats-Expected-Last-Subject-Sequence-Subject` 覆盖）

- **目标**：实现上游 subject 覆盖 header 与缺失 sequence 的 10193 错误，并确保覆盖值在当前匹配 stream 内计算最后 subject seq（缺失 0）。
- **实现**：新增 `State.js_last_sequence_for_subject_in_stream(stream_name, subject)`；解析 `Nats-Expected-Last-Subject-Sequence` 与 `Nats-Expected-Last-Subject-Sequence-Subject`（空值过滤）；sequence 存在时 `seqSubj=override 或原始 subject`，actual 不等 → 400/10071/"wrong last sequence: {actual}"；仅 override 无 sequence → 400/10193/"missing sequence for expected last sequence per subject"；在 `js_store_message` 之前 return，仅 reply 非空发错误 ack。
- **验证**：新增 websocket `jetstream_expected_subject_sequence_override_matches_reference_nats_server`（S97 a1 seq1、b1 seq2、a2 seq3；s97.a expected3+override s97.b → 10071 "wrong last sequence: 2"；expected2+override s97.b 接受 seq4；仅 override s97.a → 10193；expected1+override s97.c → 10071 "wrong last sequence: 0"；最终 messages4/first1/last4；1 event）；lib 保持 75、WebSocket 62→63、总 500、ref 339/978（official 336 + raw3）、97 场景/485 图。
- **边界**：仅单账户 memory stream 普通带 reply 发布的覆盖与 10193；未覆盖 sourced/mirror/跨账户/集群/batch/file 重启/trace、无 reply 覆盖组合、畸形 header、incompatible-header 组合或其他 limits；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S96，JetStream `Nats-Expected-Last-Msg-Id` 与无 reply subject sequence）

- **目标**：跟踪 stream 最后消息 ID，补齐 `Nats-Expected-Last-Msg-Id` 10070 校验；修正 `Nats-Expected-Last-Subject-Sequence` 无 reply 时未拒绝的差异。
- **实现**：`JsStream.last_msg_id` 创建为空、正常存储与 Interest 无兴趣跳过路径更新为当前 `Nats-Msg-Id` 或空；自定义 file snapshot 新增 `PersistedFileStream.last_msg_id: Option<String>`（写入/旧快照按末条消息 ID 回退）；`publish_config` 加 `last_msg_id`，`expected_rejection` 在 expected stream/last sequence 后比较 `Nats-Expected-Last-Msg-Id`（非空且不等 → 400/10070/"wrong last msg ID: {last_msg_id}"）；expected-last-subject-sequence 改用 `js_expected_u64_header`，mismatch 无 reply 也直接 return，仅 reply 非空才发送 10071。
- **验证**：新增 websocket `jetstream_expected_last_msg_id_and_no_reply_subject_sequence_match_reference_nats_server`（S96 memory stream：id-1 seq1、expected id-1+message_id id-2 seq2、错误 expected id-1 → 10070 "wrong last msg ID: id-2"、expected id-2 无新 id seq3、再次错误 expected id-2 → 10070 "wrong last msg ID: "；无 reply expected-last-subject-seq 0（实际3）静默拒绝状态3/1/3、无 reply 期望3 接受 seq4，最终4/1/4；1 event）；lib 保持 75、WebSocket 61→62、总 499、ref 338/977（official 335 + raw3）、96 场景/480 图。
- **边界**：仅单账户 memory stream 普通带/无 reply 发布的 last-msg-id 与无 reply last-subject-sequence；未单独差分 purge/删除/file 重启/集群/sourced/mirror/atomic batch/trace、组合错误优先级、subject 扩展（后续由 S97 补齐）、incompatible-header 或畸形 header；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S95，JetStream 发布期望 header）

- **目标**：补齐 `Nats-Expected-Stream` 与 `Nats-Expected-Last-Sequence` 校验，在失败时返回官方 10060/10071 错误且不存储。
- **实现**：`publish_config` 增加 `stream.last_seq`；使用 S94 过滤后的 `js_headers`；`Nats-Expected-Stream` 非空且 != stream 名 → 400/10060/"expected stream does not match"；否则 `Nats-Expected-Last-Sequence` 非空十进制（`js_expected_u64_header`，解析失败回退 u64::MAX）与 last_seq 不等 → 400/10071/"wrong last sequence: {last_seq}"；`expected_rejection` 位于 rollup 后、discard-new 前。
- **验证**：新增 websocket `jetstream_expected_stream_and_last_sequence_match_reference_nats_server`（S95 普通 seq1、expected_stream S95 接受 seq2、OTHER 10060、expected_last_sequence 2 接受 seq3、再次 expected_last_sequence 2 返回 10071 "wrong last sequence: 3"、状态 messages3/first1/last3；1 event）；lib 保持 75、WebSocket 60→61、总 498、ref 337/976（official 334 + raw3）、95 场景/475 图。
- **边界**：仅单账户普通带 reply 发布的 `Nats-Expected-Stream` 与十进制 `Nats-Expected-Last-Sequence`；未实现 `Nats-Expected-Last-Msg-Id`（后续由 S96 补齐）、subject 扩展、incompatible-header 组合；旧 `Nats-Expected-Last-Subject-Sequence` 无 reply 语义仍未对齐（后续由 S96 补齐）；其余 limits/功能缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S94，JetStream 入站移除 `Nats-Request-Info` header）

- **目标**：对齐上游 `processJetStreamMsgWithBatch` 在大小检查前执行 `removeHeaderIfPresent(hdr, "Nats-Request-Info")`，使该 header 不计入 `max_msg_size`、不存入 stream，同时核心订阅保留原始 header。
- **实现**：新增 `header_key_index`（与 Go `getHeaderKeyIndex` 等价，含相对偏移 `<2` 语义）与 `js_headers_without_request_info`（精确 key、CRLF 前导、循环删行含 CRLF、剩余仅空 header line 返回 None、无匹配借用原始字节）；JetStream 分支用过滤后的 `js_headers` 进行 expected-last-subject-seq/rollup/max_msg_size/64KiB/discard-new max_bytes/Nats-Msg-Id/`js_store_message`，核心 `publish_with_responders` 仍传原始 headers。
- **验证**：新增 websocket 官方差分 `jetstream_request_info_header_stripped_matches_reference_nats_server`（S94 `max_message_size=30`、`allow_direct=true`；首条 Nats-Request-Info 60B+X-Keep:v 原始 104B 剥离后 23B 接受 seq1，核心订阅保留、DIRECT.GET 仅 X-Keep；第二条仅 Nats-Request-Info 剥离为空接受 seq2，核心保留、存储不含；状态 messages2/first1/last2；1 event）；lib 保持 75、WebSocket 59→60、总 497、ref 336/975（official 333 + raw3）、94 场景/470 图。
- **边界**：仅精确大小写该 header 的单账户普通 PUB/HPUB 入站路径；未覆盖 sourced/mirror/跨账户/集群/atomic batch/file 重启/其他保留 header；不比较 DIRECT.GET 全部系统 header；其余 limits 与其他缺口未完成；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S93，JetStream `max_msg_size` 包含 headers 与 64KiB header 上限）

- **目标**：对齐上游 `processJetStreamMsgWithBatch` 的消息大小检查，使 HPUB header 字节计入 `max_msg_size`，并实现 `len(hdr) > 65535` 的 header 上限错误。
- **实现**：`publish_client_message` 预检查取 `header_len = headers.len()`；`max_msg_size>=0` 时按 `header_len > max || payload > max - header_len` 拒绝并返回 400/10054/"message size exceeds maximum allowed"；`header_len > u16::MAX` 返回 400/10097/"header size exceeds maximum allowed of 64k"；错误回复后不存储、不推进 seq。
- **验证**：新增 websocket 官方差分 `jetstream_stream_message_and_header_size_limits_match_reference_nats_server`（S93 max_msg_size=20：纯 20B 接受/21B 10054、20B header 空 payload 接受/加 1B 合计 21B 10054、header-only 超限 10054、状态 messages2/last2；S93H：header 65535 接受/65536 10097、状态 messages1；2 events）；lib 保持 75、WebSocket 58→59、总 496、ref 335/974（official 332 + raw3）、93 场景/465 图。
- **边界**：仅单账户普通客户端 PUB/HPUB 预检查；未覆盖 sourced/mirror、集群提议、atomic batch、Nats-Request-Info 剥离、headers 状态行规范化、其他 limits；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S92，JetStream `default_max_consumers` / stream `max_consumers` 限额执行）

- **目标**：执行服务器默认与 stream 消费者数量上限，在新增消费者达到上限时返回官方 10026 错误，同时保持已有消费者幂等重建。
- **实现**：`handle_js_api` 新消费者插入路径取有效上限（stream `max_consumers>0` 优先，否则 `default_max_consumers>0`，否则不限）；`consumers.len() >= limit` 返回 400/10026/maximum consumers limit reached；已有同名消费者提前返回。
- **验证**：新增 websocket 官方差分 `jetstream_default_max_consumers_limit_matches_reference_nats_server`（default=1：C1 成功/C2 10026/C1 重建成功；stream max=2：B1/B2 成功/B3 10026；1 event）；lib 保持 75、WebSocket 57→58、总 495、ref 334/972（official 331 + raw3）、92 场景/460 图。
- **边界**：仅默认/stream 限额；账户级 limits、direct/sourcing 排除、集群 inflight、动态降低限额后的恢复未实现；其他 limits 仍仅投影；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S91，`/jsz.config` 的 max 与运行时配置官方差分）

- **目标**：修正 `/jsz.config` 的 `max_memory`/`max_storage` 固定为 0，并与 `/varz.jetstream.config` 共用 S87/S88 运行时配置与 limits 投影。
- **实现**：`jsz_json` 按显式非负 max 覆盖或动态默认/1TiB 解析；复用 strict/sync/always/domain/compress_ok 条件与 jetstream_limits_json；更新 monitoring jsz pristine 测试使用显式 max 123456789/987654321 并期望 compress_ok。
- **验证**：新增 websocket 官方差分 `jsz_config_limits_match_reference_nats_server`（overrides/defaults 2 变体各 1 event 含 async-nats；store_dir 归一化；config/limits 全一致）；lib 保持 75、WebSocket 56→57、总 494、ref 333/971（official 330 + raw3）、91 场景/455 图。
- **边界**：仅 `/jsz.config` 与 limits 投影；domain/strict/compress_ok 不执行，limits 不强制（default_max_consumers 后续由 S92 执行），文件仍为自定义 JSON；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S90，File storage JetStream memory/storage 统计与投影）

- **目标**：按 stream storage 类型区分 memory/file 使用量，修正 `/varz.jetstream.stats`、`/jsz`、`$JS.API.INFO` 中 storage 固定 0、全部计入 memory 的缺口。
- **实现**：新增 `js_storage_bytes`，按 `config.storage` 累计 file/memory record size；varz stats、jsz 顶层/account_details、ACCOUNT.INFO 使用拆分；`bytes=memory+storage`。
- **验证**：新增 websocket 官方差分 `varz_and_jsz_file_storage_stats_match_reference_nats_server`（File stream S90、两条 PubAck、typed query_account；2 events；varz/jsz/account 全一致）；lib 保持 75、WebSocket 55→56、总 493、ref 332/969（official 329 + raw3）、90 场景/450 图。
- **边界**：仅单机单账户 File stream、无 max_bytes/consumer/TTL/API 错误；文件仍为自定义 JSON 快照而非官方 filestore；预留公式 nonzero max_bytes 未做官方差分；`/jsz` max 仍 0（后续由 S91 补齐）；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S89，真实 stream/consumer/API 下的 `/varz.jetstream.stats` 官方差分）

- **目标**：验证已有 `/varz.jetstream.stats` 聚合在真实 memory stream、pull consumer、两次 PubAck 与 API 活动下与官方一致。
- **实现**：无生产代码变更；复用 S85 的 `jetstream_varz_json`/`js_storage_record_size`/`js_reserved_bytes`/`js_api_total/errors`。
- **验证**：新增 websocket 官方差分 `varz_jetstream_stats_with_stream_and_api_match_reference_nats_server`（官方 async-nats typed create stream/consumer/publish；2 events：initial stats 全零、after 完整 stats；候选断言 memory>0、storage=0、accounts=1、ha_assets=0、api level5/total2/errors0）；lib 75、WebSocket 54→55、总 492、ref 331/967（official 328 + raw3）、89 场景/445 图。
- **边界**：仅单机单账户 memory stream、无 max_bytes/API 错误；file stream storage 统计（后续由 S90 补齐）、预留、交付/ACK/删除/TTL、多 stream/多账户/集群 HA 未覆盖；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S88，JetStream `limits` 全字段与 batch 配置投影）

- **目标**：实现 JSLimitOpts 全部字段（max_request_batch、max_ack_pending、max_ha_assets、duplicate_window、default_max_consumers、batch inflight/size/timeout）的配置解析与 varz/jsz limits 投影，按上游重置、默认与 omitempty 规则输出。
- **实现**：`ServerConfig` 八个 limits 字段；`apply_jetstream_limits`/`apply_jetstream_batch_limits` 解析与重置；`parse_limit_duration` 仅接受 duration 字符串；`jetstream_limits_json` 共用于 `/varz.jetstream.limits` 与 `/jsz.limits`（零值省略、duration 纳秒）。
- **验证**：新增 lib 单测 `jetstream_limits_batch_and_duration_fields_parse`；新增 websocket 官方差分 `jetstream_limits_fields_match_reference_nats_server`（all_limits/zero_limits 2 变体 × 2 events 含 async-nats，共 4 events）；lib 74→75、WebSocket 53→54、总 491、ref 330/965、88 场景/440 图。
- **边界**：仅配置与监控投影，不实现任何限额在 Stream/Consumer/API/batch 中的实际执行；`/jsz` override 未单独官方差分且 max 仍 0；domain/strict/compress_ok 仍仅投影；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S87，JetStream `strict`/`sync`/max/`domain`/`limits` 运行时配置）

- **目标**：补齐 JetStream map 的 strict、sync/sync_interval（always/duration/整数秒）、max memory/file 大小别名、domain、limits.default_max_consumers；按上游 omitempty 与动态配置条件投影 `/varz.jetstream`，并在 `/jsz.config` 反映新字段（max 仍 0）。
- **实现**：`ServerConfig` 增加 7 个运行时字段；`parse_storage_size` 解析 int64/K-M-G-T 字符串；`apply_jetstream_config` 补全字段与 limits；`/varz`/`/jsz` 投影 strict/sync/always/domain/compress_ok 及 default_max_consumers，max 非负覆盖、负值回退。
- **验证**：新增 lib 单测 `jetstream_runtime_fields_and_limits_parse`；新增 websocket 官方差分 `jetstream_runtime_config_fields_match_reference_nats_server`（3 变体 all_overrides/sync_always/zero_overrides，每变体 2 events 含 async-nats，共 6 events）；lib 73→74、WebSocket 52→53、总 489、ref 329/961、87 场景/435 图。
- **边界**：S87 时只支持 limits.default_max_consumers（其余 JSLimitOpts 后续由 S88 补齐）；key/加密/TPM/unique_tag 等字段未实现；domain/strict/compress_ok 仅投影，不实现路由/严格解析/压缩语义；无 include/变量/热重载；`/jsz` max 仍 0（后续由 S91 补齐）；`/varz.cpu` 仍 0；**1.0 未达到**。

### 里程碑（S86，JetStream 配置启用与 `store_dir` 解析）

- **目标**：从配置文件解析 `jetstream` 的 bool/字符串/map 启用形式，以及顶层和 map 内的 store_dir 别名；重复非空 store_dir 与官方同错；空 store_dir 归一化为未设置。
- **实现**：`src/config.rs` 新增 `apply_jetstream_config`；支持 `Value::Bool`、`enabled`/`enable`/`disabled`/`disable` 字符串、map 默认启用和 `enabled`/`enable` 严格布尔；map `store`/`store_dir`/`storedir` 与顶层 `store_dir`/`storedir` 设置 `ServerConfig.store_dir`；重复返回 `Duplicate 'store_dir' configuration`；map 其他键显式不支持。
- **验证**：新增 lib 单测 `jetstream_enablement_and_store_dir_forms_parse`（各配置形态、重复、空值、错误类型/字符串/布尔/未支持键）；新增 websocket 官方差分 `jetstream_config_file_enablement_and_store_dir_match_reference_nats_server`（候选 load_config_file，官方配置文件；3 变体 × 2 events，含 async-nats 连接；store_dir 归一化；共 6 events），并在 S85/S86 官方进程测试启动后等待 readiness 探测连接归零。lib 72→73、WebSocket 51→52、总 487、ref 328/955、86 场景/430 图。
- **边界**：仅启用语义与 store_dir；S86 时 map 的 strict/sync/max_memory_store/max_file_store/domain/limits 未实现（后续由 S87 补齐），加密/TPM/unique_tag 等仍未实现；无 include/变量/热重载；默认临时路径未做官方差分；`/jsz` max 仍 0（后续由 S91 补齐）；`/varz.cpu` 仍固定 0；**1.0 未达到**。

### 里程碑（S85，启用 JetStream 时的 `/varz.jetstream` 投影）

- **目标**：启用 JetStream 时补齐官方 `JetStreamVarz` 的 config/stats/limits；关闭时仍为 `{}`；默认 max_memory 按当前机器物理内存的 `/4*3`，Windows 默认 max_storage=1TiB，store_dir/sync/strict、保留与 API 统计、limits 与官方一致。
- **实现**：`src/server.rs` 新增 `total_physical_memory_bytes`（Windows `GlobalMemoryStatusEx`，非 Windows 回退 0）、`default_jetstream_max_memory`（未知回退 256MiB）与 `jetstream_varz_json`；`varz_json` 仅在 `config.jetstream` 时调用。store_dir 为配置值或 `<temp>/nats` 追加 `jetstream`；stats 复用 `js_storage_record_size`/`js_reserved_bytes`/`js_api_total/errors`，limits 输出 `default_max_consumers=1000`。
- **验证**：新增 websocket 官方差分 `varz_jetstream_projection_matches_reference_nats_server`（候选进程内 `jetstream=true`+显式 store_dir，官方配置文件等价映射；独立 store；store_dir 归一化并记录结尾；2 events：initial 与官方 async-nats 客户端连接后，config/stats/limits 全一致，同机 max_memory 相等）；lib 保持 72、WebSocket 50→51、总 485、ref 327/949、85 场景/425 图。
- **边界**：仅启用、单机、无 stream/API 活动默认投影；不解析 `max_memory_store`/`max_file_store` 覆盖（后续由 S87 补齐）、GOMEMLIMIT、reload、集群 meta、真实 filestore 统计；候选当前不解析 `jetstream { ... }` 文件映射/顶层 store_dir（后续由 S86 补齐）；默认 store_dir 路径与非 Windows 内存探测未差分；`/jsz` max 仍 0（后续由 S91 补齐）；`/varz.cpu` 仍固定 0；**1.0 未达到**。

### 里程碑（S84，`feature_flags` 启动日志 `printFeatureFlags`）

- **目标**：在 CLI 启动期复现上游 `printFeatureFlags`：仅非空配置时输出 Feature flags/Configured/Unsupported；键排序、受支持标志按默认值分类为 enabled/opt-out/opt-in/disabled、未知键进 Unsupported、无受支持项 Configured=none。
- **实现**：`src/main.rs` 新增 `feature_flag_log_lines`；`main()` 克隆 `config.feature_flags`，在 `Server::start` 后、`Server is ready` 前对非空 map 以 `[INF]` 前缀输出；库 `Server::start` 不写启动日志。
- **验证**：新增 websocket 进程 stderr 日志差分 `feature_flags_startup_log_matches_reference_nats_server`（四个已知覆盖 + unknown_flag=true；1 个 normalized event 的三行正文与官方一致，并直接断言候选期望三行）；lib 保持 72、WebSocket 49→50、总 484、ref 326/947、84 场景/420 图。
- **边界**：仅 CLI 启动期，无 reload 日志；`[INF]` 与官方 pid/日期前缀不逐字比较；只差分一组非空配置；`/varz.cpu` 仍固定 0；**1.0 未达到**。

### 里程碑（S83，`feature_flags` 配置覆盖与 `/varz` 合并）

- **目标**：解析上游 `feature_flags` 配置映射（值为严格 bool、键小写化），保存受支持与未知标志；`/varz.feature_flags` 以默认四项为基线，只应用受支持配置覆盖。
- **实现**：`ServerConfig.feature_flags: HashMap<String,bool>`；`apply_config_text` 的 Map/bool 校验与 `go_config_type` 类型名；`varz_json` 默认四项 + 受支持键覆盖、未知键忽略。
- **验证**：新增 websocket 官方差分 `varz_feature_flags_config_override_matches_reference_nats_server`（配置覆盖 js_ack_fc_v2/js_api_reply_v2=true、js_raft_delete_range=false、js_snapshot_sources=true、unknown_flag=true；2 events：initial 与 async-nats 客户端连接后 flags 不变且未知键不出现）；lib 保持 72、WebSocket 48→49、总 483、ref 325/946、83 场景/415 图。
- **边界**：只实现配置解析与 `/varz` 合并；四个 flag 的实际业务语义、启动 printFeatureFlags 日志/unsupported 输出（后续由 S84 补齐）、非法类型错误文本逐字官方差分未实现；`/varz.cpu` 仍固定 0；**1.0 未达到**。

### 里程碑（S82，`/varz.config_digest` 配置规范 JSON 哈希）

- **目标**：对齐上游 `conf.ParseFileWithChecksDigest` 的配置 digest：解析映射保留原始键大小写，按 Go `encoding/json` 的键排序、HTML 转义、数值/字符串格式与末尾换行编码，再 SHA-256 输出 `sha256:<hex>`；只在配置文件加载时设置。
- **实现**：`ServerConfig.config_digest`；`load_config_file` 应用配置后再次 `conf::parse`；`append_go_canonical_json`/`go_json_escape`/`config_digest_for_value`（BTreeMap 原键排序、`<>&`→`\u003c/\u003e/\u0026`、U+2028/U+2029/控制字符、整数/浮点/数组与换行）；`varz_json` 输出真实 digest；程序化 `apply_config_text` 保持空。
- **验证**：新增 websocket 官方差分 `varz_config_digest_matches_reference_nats_server`（注释、原始大写 Host、server_name="s82-<&>"、write_deadline="10s"；端口经候选程序化与官方 -p/-m 覆盖；2 events 初始/客户端连接后 digest 一致且 connections=1）；新增 lib 单测 `config_digest_matches_go_canonical_json`（官方已知 digest sha256:33fcc…、HTML 转义与浮点规范 JSON）；lib 71→72、WebSocket 47→48、总 482、ref 324/944、82 场景/410 图。
- **边界**：仅 nats-rs 已支持的配置子集；variables/include/环境变量/完整 HOCON、极端浮点、重复键边界未逐一官方差分；程序化 `apply_config_text` 不设置 digest；`/varz.cpu` 仍固定 0；**1.0 未达到**。

### 里程碑（S81，`/varz` 静态构建元数据与默认子系统投影）

- **目标**：补齐官方默认 `/varz` 中缺失的构建元数据、禁用子系统空对象、默认 feature flags、key algorithms、system account、零值 disk I/O 统计，并对齐 `auth_timeout`/`tls_timeout`/`cpu` 的 Go 数值格式。
- **实现**：`TARGET_NATS_GIT_COMMIT`/`TARGET_NATS_GO_VERSION`；`varz_json` 输出 git_commit/go、cluster/gateway/leaf/mqtt/jetstream 空对象、feature_flags 默认四项、key_algorithms=["ed25519"]、system_account="$SYS"、disk_io_wait_stats 零值；auth_timeout/tls_timeout/cpu 使用 `json_number_like_go`。
- **验证**：新增 1 个 websocket 官方差分 `varz_static_metadata_and_disabled_subsystems_match_reference_nats_server`（最小配置，2 events：initial_static_varz 与 async-nats 客户端连接后的 static_varz_with_client，静态 18 项一致且 connections=1）；lib 保持 71、WebSocket 46→47、总 480、ref 323/942、81 场景/405 图。
- **边界**：git_commit/go 是目标构建固定元数据；feature_flags 仅默认四项且不解析用户覆盖（后续由 S83 补齐）；cluster/gateway/leaf/mqtt 恒为空对象；JetStream 开启时未输出官方 JetStreamVarz（后续由 S85 补齐）；operator key algorithms/system account 自定义/真实 disk I/O/config_digest（后续由 S82 补齐）未实现；**1.0 未达到**。

### 里程碑（S80，慢消费者通知与重试恢复日志）

- **目标**：对齐上游 `handleWriteTimeout` 的 Detected/State 通知、`flushOutbound` 的 Recovered 通知与 `isSlowConsumer` 清除、`queueOutbound` 的 MaxPending Detected 通知；预认证写超时不计数不打印。
- **实现**：`ClientShared.slow_consumer_retrying`；`handle_write_timeout(policy, wrote_any, write_deadline, chunks, attempted)` 按 Retry/有进展/connect_received 选择保持连接或关闭，按 already_slow 打印 Detected/State；`mark_slow_consumer` 打印 MaxPending 通知；`write_loop` 记录 `flush_start`，完整批次后 `swap(false)` 并打印 Recovered；`slow_consumer_max_pending_notice`/`slow_consumer_timeout_notice`/`slow_consumer_recovered_notice` 统一消息正文。
- **验证**：新增 1 个 websocket 官方进程日志差分 `slow_consumer_pending_notice_matches_reference_nats_server`（max_payload=max_pending=65536、256×64KiB、socket2 慢客户端；3 events：varz、closed record、stderr 从 `Slow Consumer` 起归一化的 notices）；WriteDeadline Detected/State 与 Recovered 由既有重试 lib 单测断言格式与状态清除；lib 保持 71、WebSocket 45→46、总 479、ref 322/940、80 场景/400 图。
- **边界**：官方进程逐行日志差分只覆盖 MaxPending Detected；WriteDeadline/Recovered 仅确定性单测，不比较具体耗时、chunks、attempted、pid/时间戳前缀；account slow stats、routes/gateways/leafs、TLS 握手超时短路、其他 listener 未完成；**1.0 未达到**。

### 里程碑（S79，Connz 认证元数据与 MQTT 客户端过滤）

- **目标**：对齐 `/connz` 的认证字段与 MQTT 过滤：保持默认 `$G` 开放连接在 `auth=1` 时输出 `name_tag="$G"`、`auth=0` 与关闭记录不输出默认账户 `name_tag`；实现 `mqtt_client` 查询对开放/关闭连接过滤；确认 HTTP `/connz` 不解析 `filter_subject`（与官方 HandleConnz 一致）。
- **实现**：`ConnzEntry` 增加 `mqtt_client: Option<String>`（当前 CLIENT 恒为 `None`）；`connz_json` 解析 `mqtt_client`，`connz_matches_filters` 对开放/关闭记录统一检查；`connz_open_entry` 的 `auth=1` 分支写入 `"name_tag": "$G"`；`account`/`issuer_key`/`tags`/`jwt`/`mqtt_client` 普通用户下继续省略；HTTP 处理器不读取 `filter_subject`。
- **验证**：新增 1 个 websocket 官方差分 `connz_auth_metadata_and_mqtt_filter_match_reference_nats_server`（s79a/s79b 用户 + 官方 async-nats 订阅；9 events：open_auth、open_mqtt_missing、open_mqtt_empty、open_no_auth、open_account_filter、open_user_filter、open_filter_subject_ignored、closed_auth、closed_mqtt_missing）；lib 保持 71、WebSocket 44→45、总 **478**、ref **321/937**、79 场景/395 图。
- **边界**：仅默认 `$G` 账户开放连接的 `name_tag` 与无 MQTT 客户端的过滤空结果；多账户/JWT 账户 `name_tag/account`、真实 MQTT 连接与字段、Go 程序化 `ConnzOptions.FilterSubject`/`SubjectsCollide`、`jwt`/`issuer_key`/`tags` 非空投影未实现；**1.0 未达到**。

### 里程碑（S78，默认等待模式的队列组 stall 规划）

- **目标**：把默认 stall 等待从 plain psub 扩展到 queue group：先按上游随机选一个 qsub 候选，检查该候选 gate 并等待，随后投递必须仍是同一成员；不改变 sublist 统计/缓存副作用。
- **实现**：`Sublist::preview_match` 纯预览；`State::stall_plan` 对每 qsub group 抽取一次起点、跳过不可投递候选并按选中目标 gate 生成等待；`QueueChoice{group,start}` 传入 `publish_with_responders`，按 group 复用起点；`no_fast_producer_stall` 丢弃保持 S76，内部投递不等待。
- **验证**：新增 1 个 websocket 集成（S75 慢客户端场景，`SUB slow workers 1` 单成员队列组、880×64KiB；3 events 与官方 nats-server v2.15.4 进程一致：stalled_clients/stalls 非零、pending 超 75%、slow_consumers=0、关闭记录 stalls 非零）；lib 保持 71、WebSocket 43→44、总 477、ref 320/928、78 场景/390 图。
- **边界**：官方差分只覆盖队列组单成员；多成员组保存一次随机起点并复用，但计划与实际发布之间订阅/权限/发送队列变化时可回退随机或目标不同；`preview_match` 不预知 `tx.send` 失败；内部发布仍不等待；**1.0 未达到**。

### 里程碑（S77，Stale Connection 统计）

- **目标**：实现 `/varz.stale_connections` 总数与 `stale_connection_stats {clients,routes,gateways,leafs}` 投影；在 keepalive 以 `Stale Connection` 关闭已 CONNECT CLIENT 时累计客户端计数，其他连接类型固定 0。
- **实现**：`ServerShared.stale_connections`/`stale_connection_clients` 原子计数；`finalize_closed_client` 在 reason 为 `ClosedReason::StaleConnection` 时各加 1；`/varz` 输出真实 `stale_connections` 与 `stale_connection_stats` 对象；既有 `keepalive_task` 的 `ping_out + 1 > max_pings_out` 关闭路径保持。
- **验证**：新增 1 个 websocket 集成（ping_interval=100ms、ping_max=2；原始 TCP 客户端读 INFO、发送 CONNECT 后不回应 PING；2 events 与官方 nats-server v2.15.4 进程一致：初始 varz stale 全 0；第三次到期 stale 关闭后 stale_connections=1、stale_connection_stats.clients=1/其他 0，关闭记录 reason=Stale Connection）；lib 保持 71、WebSocket 42→43、总 476、ref 319/925、77 场景/385 图。
- **边界**：仅已 CONNECT 的 CLIENT keepalive stale 路径；routes/gateways/leafs 固定 0；认证超时、读写错误、慢消费者不增加 stale；未实现 Go `NumStaleConnections*` API 或 `/events` 统计消息；差分只比较关闭原因与最终计数，不比较随机 jitter 下的精确关闭时刻；**1.0 未达到**。

### 里程碑（S76，no_fast_producer_stall）

- **目标**：实现上游顶层 `no_fast_producer_stall` 布尔选项。启用时对已有 stall gate 的目标不等待、不入队并返回 false，不增加慢消费者 `stalls`/服务端 `stalled_clients`；队列组继续尝试下一候选。默认 false 保持 S75 等待逻辑。
- **实现**：`ServerConfig.no_fast_producer_stall`（默认 false，严格布尔解析）；`publish_with_responders` 的 `drop_if_stalled` 参数；`State::deliver` 在权限检查后检查 `target.stall_snapshot()` 并提前返回；CLIENT 普通/JetStream 原始消息发布传入配置；true 时 session 跳过 S75 的 `psub_stall_targets`（S78 起为 `stall_plan`）/`stall_fast_producer`；内部投递保持 false。
- **验证**：新增 1 个 websocket 集成（复用 S75 慢客户端场景，额外配置 no_fast_producer_stall=true；3 events 与官方 nats-server v2.15.4 进程一致：stalled_clients/stalls 保持零、pending 超 75%、slow_consumers=0、关闭记录无 stalls）和 1 个 lib 配置解析单测；lib 70→71、WebSocket 41→42、总 475、ref 318/923、76 场景/380 图。
- **边界**：丢弃路径覆盖 `publish_with_responders` 的 CLIENT 普通/JetStream 原始发布（含 psubs/qsubs）；S76 当时默认等待模式仍只预检 plain psubs（队列组等待后续由 S78 补齐）；内部 `publish_internal_reply`/`deliver_js_message`、system/route/leaf/gateway 不应用丢弃；官方差分只比较零/非零、pending 阈值与关闭记录，不比较具体交付字节/计时；**1.0 未达到**。

### 里程碑（S75，Fast producer stall gate）

- **目标**：实现默认 fast-producer stall 的 CLIENT plain psub 路径：75% outbound pending 阈值建立/释放 gate，producer 在投递前等待 2ms/5ms 且单 readLoop buffer 最多 10ms；慢消费者 `stalls` 与 `/varz.stalled_clients` 真实计数，`/connz` 开放/关闭记录投影非零 `stalls`。
- **实现**：`ClientShared` 的 `stalls`/`stalled_clients`/`StallGate`（watch channel）；`send` 入队后建立 gate，`write_loop`/慢消费者关闭路径释放；`State::psub_stall_targets`（S78 起为 `stall_plan`）与 `stall_fast_producer` 在状态锁外等待；`ClosedClientRecord.stalls` 快照。
- **验证**：新增 1 个 websocket 集成（max_pending=64MiB、max_payload=64KiB、write_deadline=60s；socket2 慢客户端停止读取；官方 async-nats 发送 880×64KiB；3 events：初始 varz、发布后 varz+open connz、关闭慢消费者后 closed connz，`stalls`/`stalled_clients` 零与非零、pending 超 75%、`slow_consumers=0` 与官方一致）和 1 个 lib 阈值单测；lib 69→70、WebSocket 40→41、总 473、ref 317/920、75 场景/375 图。
- **边界**：仅默认 CLIENT plain psub；S75 当时未实现 `no_fast_producer_stall`（后续由 S76 补齐）、队列组随机目标（后续由 S78 补齐）、JetStream 内部/ACK 或 system/route/leaf/gateway 投递的 stall；等待在释放全局状态锁后执行，关闭/退订竞态与分批 gate 释放时机可能与 Go 锁内实现不同；差分只比较计数零/非零与阈值，不比较具体次数/计时精度；**1.0 未达到**。

### 里程碑（S74，Go RDN subject 字符串）

- **目标**：按 Go 1.27 `pkix.Name.String()` 对齐 `/connz` 的 `tls_peer_certs[].subject`，并按 `cert.Subject.ToRDNSequence().String()` 对齐 `verify_and_map` 的 subject 用户名候选；覆盖标准 RDN 固定顺序、多值连接、特殊字符转义与未知字符串属性。
- **实现**：`tls::go_name_string`、`go_escape_rdn_value`、`go_subject_string`（包含未知字符串属性，供 `tls_peer_cert_info`）与 `go_rdn_sequence_string`（排除未知属性，供 `authenticate_tls_map`）；标准属性完整归类、CN/SERIALNUMBER 末值、首尾空格与首字符 `#` 转义。
- **验证**：新增 1 个 websocket 集成（verify_and_map；complex 证书含 CN/C/ST/L/STREET/POSTALCODE/O/OU/SERIALNUMBER、特殊字符与尾随空格、两个未知 OID；alice 走 email SAN；2 events：auth=0、auth=1，与官方 nats-server v2.15.4 进程一致）和 1 个 lib 单测（同时断言两种 Go 输出）；lib 68→69、WebSocket 39→40、总 471、ref 316/917、74 场景/370 图。
- **边界**：仅字符串 RDN（UTF8/Printable/IA5/Numeric/T61/BMP）；非字符串未知 OID、畸形值拒绝、LDAP DN Equal/重排、DC 后缀与 WSS 复杂 subject 未差分；其余 P0 未完成；**1.0 未达到**。

### 里程碑（S73，Connz TLS 元数据与 peer 证书）

- **目标**：实现 rustls 连接的 `/connz` `tls_version`、`tls_cipher_suite`、`auth=1` 条件性 `tls_peer_certs`（subject/SPKI SHA-256/证书 SHA-256）与 `tls_first`；关闭记录按上游 `fill(..., false)` 保留版本/套件/TLS-first 但不保留证书链。
- **实现**：`TlsConnInfo`、`capture_tls_info`、`go_cipher_suite_name`、`tls_peer_cert_info`；`ClientShared` 保存完整证书链并保持第一张证书供 `verify_and_map`/`pinned_certs` 使用；CLIENT 普通 TLS 与 TLS-first 分支、WebSocket TLS 入站均捕获信息；`connz_add_tls_fields` 在开放/关闭记录按条件投影；关闭快照清除证书链。
- **验证**：新增 1 个 websocket 集成（allow_non_tls、verify optional、handshake_first auto；官方 async-nats 普通 TLS alice、TLS-first bob、明文三类连接；3 events：auth=0、auth=1、关闭后 auth=1 与官方 nats-server v2.15.4 进程一致，关闭记录不输出 peer certs）；WebSocket 38→39、总 469、ref 315/915、73 场景/365 图。
- **边界**：仅 rustls TLS1.2/1.3 与 9 个受限套件；WebSocket TLS 字段未单独差分且 `tls_first` 固定 false；S73 当时 subject 仅 CN 差分，多 RDN/未知 OID 转义后续由 S74 补齐；S73 时无 name_tag/account/mqtt_client/filter_subject（默认账户 name_tag 与 mqtt_client 过滤后续由 S79 补齐）；**1.0 未达到**。

### 里程碑（S72，Connz RTT 与 sort=rtt）

- **目标**：实现 `ClientShared` RTT 状态（CONNECT 初始值、PING 起点、PONG 更新）、开放/关闭 `/connz` 的 `rtt`、Go `time.Duration` 格式以及 `sort=rtt` 真实值降序；不实现 getRTT 零值补 ping、1 小时周期精确重测和其他 Connz 字段。
- **实现**：`rtt_nanos`/`rtt_start`、`mark_connect_rtt`/`mark_rtt_ping`/`record_rtt_pong`、`ClosedClientRecord.rtt_nanos`、`connz_open_entry`/`connz_closed_entry` 的 `rtt`、`format_go_duration`。
- **验证**：新增 1 个 websocket 集成（ping_interval=200ms；fast 立即 PONG、slow 延迟 120ms；4 events 与官方 nats-server v2.15.4 进程一致：初始空、open sort=rtt slow/fast、open sort=cid fast/slow、closed sort=rtt 保留 RTT）和 1 个 lib 单测（Go duration 格式）；lib 67→68、WebSocket 37→38、总 468、ref 314/912、72 场景/360 图。
- **边界**：仅 TCP/WebSocket 客户端 RTT 与字段/排序；无 getRTT 零值补 ping、1 小时精确重测、name_tag/account/mqtt_client/filter_subject；**1.0 未达到**。

### 里程碑（S71，slow_consumer_stats 分类型统计）

- **目标**：实现 `/varz.slow_consumer_stats` 的 `clients`/`routes`/`gateways`/`leafs` 四项对象与独立 clients 计数，保持 Pending Bytes、写截止关闭和 retry 路径的总数/clients 同步；当前只支持 CLIENT，其他三类固定 0。
- **实现**：`ServerShared.slow_consumer_clients`、`ClientShared` 持有其克隆并在三条计数路径同步递增、`/varz.slow_consumer_stats` 投影；`slow_consumers` 总数保持不变。
- **验证**：新增 1 个 websocket 集成（max_payload=max_pending=65536；两个 socket2 慢读客户端接收缓冲 128；官方 async-nats 发送 256×64KiB；6 events：初始全 0、publisher flush、slow_consumers=2 且 clients=2/其他 0、两个按 name 排序的关闭记录、开放连接、重连；与官方 nats-server v2.15.4 进程一致）；WebSocket 36→37，总 466、ref 313/908、71 场景/355 图。
- **边界**：routes/gateways/leafs 固定 0，未实现对应连接类型；account slow stats、stall gate（default CLIENT plain psub 后续由 S75 补齐）、其他 listener 慢消费者仍未实现；`/connz` RTT 由 S72 补齐；**1.0 未达到**。

### 里程碑（S70，write_timeout 策略与批次写超时）

- **目标**：实现 `write_timeout` 的 default/close/retry 解析与 CLIENT 默认 close、`/varz.write_timeout` 投影、最多 1024 条消息的批次写截止时间、retry 在有进展时保持连接并按已写进展扣减 pending、close/零进展进入 `Slow Consumer (Write Deadline)`；S70 时未实现 route/leaf/gateway 默认 retry、`isSlowConsumer` 恢复日志（后续由 S80 补齐）、account slow stats、stall gate（default CLIENT plain psub 后续由 S75 补齐） 或其他 listener 写超时。
- **实现**：`WriteTimeoutPolicy`、`ServerConfig.write_timeout`、`for_client()`/`varz_name()`、`/varz.write_timeout`；`write_loop` 批次收集与整批超时；`ClientShared::handle_write_timeout`；新增确定性 lib 单测 `write_timeout_retry_keeps_client_open_after_batch_progress`。
- **验证**：新增 1 个 websocket 集成（`write_timeout="retry"`、`write_deadline="100ms"`、`max_pending=64MiB`、256×64KiB、socket2 慢读接收缓冲 128；6 events 与官方 nats-server v2.15.4 进程一致）和 1 个 lib 单测；配置单测覆盖 default/close/retry/非法值；lib 66→67、WebSocket 35→36，总 465、ref 312/902、70 场景/350 图。
- **边界**：仅 CLIENT 策略；真实 socket 差分验证 retry 最终零进展关闭，确定性单测验证有进展保持连接；`/varz.slow_consumer_stats` 分类型统计由 S71 补齐；S70 时批次边界、`isSlowConsumer` 恢复日志（后续由 S80 补齐）、account slow stats 与其他连接类型仍未达到 1:1；**1.0 未达到**。

### 里程碑（S69，write_deadline 与 Slow Consumer (Write Deadline)）

- **目标**：实现 `write_deadline` 默认/解析/零值归一化、每客户端写入 socket 的截止时间、`Slow Consumer (Write Deadline)` 关闭路径、已 CONNECT 时 `/varz.slow_consumers` 计数与 `/varz.write_deadline` 投影；不实现 `write_timeout` 策略、按 vector 分批/部分写恢复、TLS 握手短路、account slow stats、stall gate（default CLIENT plain psub 后续由 S75 补齐） 或 route/leaf/gateway/MQTT 写超时。
- **实现**：`ServerConfig.write_deadline`；`Server::start` 0 归一化；`ClientShared.slow_write_deadline`/`mark_slow_write_deadline`/`slow_consumer_close_reason`；`write_loop` 每条消息 `tokio::time::timeout(write_deadline, write_all)` 并经 `Weak<ClientShared>` 标记（不形成引用环）；`ClosedReason::SlowConsumerWriteDeadline`；`/varz.write_deadline` 纳秒投影。
- **验证**：新增 1 个 websocket 集成（`write_deadline="100ms"`、`max_pending=67108864`、`max_payload=65536`；官方 async-nats 发布者发送 256×64KiB，`socket2` 慢读客户端接收缓冲 128 字节；6 events：初始 varz、publisher flush、slow_consumers=1、关闭记录 reason/subscriptions、慢客户端关闭后开放连接、重连；与官方 nats-server v2.15.4 进程一致）；另验证程序化 `Duration::ZERO` 启动归一化；WebSocket 34→35，总 463、ref 311/896、69 场景/345 图。
- **边界**：只实现 CLIENT 默认关闭策略；`write_timeout` 策略与最多 1024 条消息的批次写超时随后由 S70 补齐；S69 时无 `isSlowConsumer` 恢复日志（后续由 S80 补齐）、TLS 握手写超时短路、account slow stats、stall gate（default CLIENT plain psub 后续由 S75 补齐）、route/leaf/gateway/MQTT 写超时；**1.0 未达到**。

### 里程碑（S68，max_pending 与 slow consumer 检测）

- **目标**：实现 `max_pending` 默认/解析/启动校验（`max_payload <= max_pending`）、每客户端 outbound 待写字节计数、`Slow Consumer (Pending Bytes)` 关闭路径、`/varz` 计数与真实 `/connz.pending_bytes`；不实现 write_deadline、stall gate（default CLIENT plain psub 后续由 S75 补齐）、account slow stats、route/leaf/gateway/MQTT 慢消费者。
- **实现**：`ServerConfig.max_pending`；`ClientShared::{pending_bytes,max_pending,session_close,slow_consumer,slow_consumers}`；`ClientShared::send` 与 `write_loop` 递减；`ClosedReason::SlowConsumerPendingBytes`；`/varz.max_pending`/`slow_consumers`；开放/关闭 connz pending_bytes；`socket2` test dev-dependency。
- **验证**：新增 1 个 websocket 集成（`max_payload=max_pending=65536`；官方 async-nats 发布者发送 256×64KiB，`socket2` 慢读客户端接收缓冲 128 字节；6 events：初始 varz、publisher flush、slow_consumers=1、关闭记录 reason/subscriptions、慢客户端关闭后开放连接、重连；与官方 nats-server v2.15.4 进程一致）；修复 `max_payload > max_pending` InvalidInput 断言；WebSocket 33→34，总 462、ref 310/890、68 场景/340 图。
- **边界**：只实现 Pending Bytes 路径；write_deadline/SlowConsumerWriteDeadline 随后由 S69 补齐；无 account slow stats、stall gate（default CLIENT plain psub 后续由 S75 补齐）、route/leaf/gateway/MQTT 慢消费者；pending_bytes 为 outbound channel 近似时序；**1.0 未达到**。

### 里程碑（S67，TLS cipher_suites 配置与协商）

- **目标**：实现 Go `tls.cipher_suites` 的 9 个 rustls AEAD 名称解析、空列表/未知/CBC/insecure 校验、`allow_insecure_cipher_suites` 布尔解析、TLS1.2 套件过滤与 Go AES-GCM 偏好排序、TLS1.3 不受配置影响、`ignore_client_order`；不实现 Go CBC/insecure 套件的实际协商、`curve_preferences`、无 AES 硬件/FIPS 偏好或 RSA 套件差分。
- **实现**：`TlsCipherSuite`（9 个 AEAD 枚举）、`TlsConfig.cipher_suites`/`allow_insecure_cipher_suites`、`parse_tls_block` 名称校验、`go_ordered_ring_cipher_suites`、provider TLS1.2 过滤、`ServerConfig.ignore_client_order=true`；`websocket.tls` 复用 builder。
- **验证**：新增 1 个 websocket 集成（4 配置/15 events：ECDSA AES128/AES256/CHACHA 单套件 TLS1.2 成功与不匹配失败、TLS1.3 成功、仅 TLS1.3 名称时 TLS1.2 失败；官方 async-nats + 直接 rustls 探测对比官方 nats-server v2.15.4 进程）；新增 lib 单测覆盖支持套件去重/顺序、空列表、未知、CBC、insecure 未/已 allow、非布尔 allow、非数组；lib 65→66、WebSocket 32→33，总 461、ref 309/884、67 场景/335 图。
- **边界**：4 个 Go CBC secure 与 12 个 insecure 名称被明确拒绝，默认不含 CBC；TLS1.2/1.3 偏好固定为 Go AES-GCM 路径，不动态适配无 AES 硬件/FIPS；RSA 套件未差分、仅 TCP 客户端；无 curve_preferences/OCSP/CRL/动态 reload；**1.0 未达到**。

### 里程碑（S66，/connz 排序、订阅详情与 user/account 过滤）

- **目标**：实现上游 `/connz` 全部排序选项的方向与 cid 平局规则、`sort=stop|reason` 仅 closed 校验、`subs=detail` 订阅详情、`user`/`acc` 过滤及对应 400 文本；不实现 pending_bytes/RTT 真实排序、多账户/`mqtt_client`/`filter_subject` 过滤或 go map 详情顺序。
- **实现**：`ConnzSort`/`decode_connz_sort`、`ConnzSubsMode`/`decode_connz_subs`、`ConnzEntry`、`connz_sort_entries`、`connz_subscription_detail`、`connz_add_subscriptions`、`connz_matches_filters`；`ClosedClientRecord` 保存 `ClientSubscriptionSnapshot`；开放/关闭连接均支持 `subs=detail`；user/acc 过滤覆盖开放与关闭记录。
- **验证**：新增 1 个 websocket 集成（三用户 carol/bob/alice、不同连接顺序/订阅数/收发改写与字节计数；`sort` cid/msgs_from/msgs_to/bytes_from/bytes_to/subs/uptime、`subs=detail`、user/acc 过滤、非法 sort 400、open sort=stop 400、关闭连接 detail/reason/stop/closed acc，共 17 events，与官方 nats-server v2.15.4 进程一致）；库单元保持 65、WebSocket 31→32，总 459、ref 308/869、66 场景/330 图。
- **边界**：pending_bytes/rtt 后续由 S68/S72 补齐；S66 当时 sort=pending/rtt 仅零值/平局语义；sort=last/idle/start 未单独差分；详情数组为候选插入顺序而非 Go map 顺序；acc 仅当前单账户；不实现 mqtt_client/filter_subject；**1.0 未达到**。

### 里程碑（S65，关闭连接环形缓冲与 /connz state 过滤）

- **目标**：实现上游 `max_closed_clients` 配置、关闭连接固定容量环形快照、`/connz?state=closed|any|all`、默认 ByCid 排序、cid 过滤/分页与 `auth=1` 的尝试用户名；不实现关闭记录持久化、pending_bytes 统计、rtt/name_tag/account、sort/filter、`subs=detail` 或非当前关闭原因来源。
- **实现**：`ServerConfig.max_closed_clients`（默认 10000、0 回落默认）；`State.closed_clients`；`ClosedReason`/`ClosedClientRecord`/`finalize_closed_client`/`push_closed_client`；`decode_connz_state`、`connz_open_entry`、`connz_closed_entry`；`raw_auth_user`；`display_client_cid`/`internal_client_cid` 的 cid 偏移与 cid 过滤；开放/关闭 `subscriptions_list` 仅在非空时输出；max_connections 拒绝也保存关闭记录。
- **验证**：新增 1 个 websocket 集成（两配置案例：max_closed_clients=2 的环形淘汰/subscription 快照/cid 过滤/分页/state=any/all/认证失败与尝试用户名/非法 state 400 共 8 events；max_connections=1/max_closed_clients=1 的拒绝记录 1 event；合计 9 events，与官方 nats-server v2.15.4 进程一致）；配置单元测试扩展默认/解析/0 归一化；库单元保持 65、WebSocket 30→31，总 458、ref 307/852、65 场景/325 图。
- **边界**：pending_bytes 后续由 S68 补齐、rtt 由 S72 补齐；其余无 name_tag/account/subs=detail/sort/user/acc/mqtt_client/filter_subject、无关闭记录持久化、无 `$SYS` disconnect 事件；WebSocket upgrade 前失败无记录；关闭原因仅覆盖已实现路径；**1.0 未达到**。

### 里程碑（S64，WebSocket advertise 配置、启动校验与 /varz 投影）

- **目标**：实现上游 `websocket.advertise` 字符串解析、启动时 `getConnectURLs`/`parseHostPort` 语义校验与 `/varz.websocket.advertise` 投影；按实测保持单机 WS/TCP INFO 无 `connect_urls`；不实现 route/leaf/cluster 的 `ws_connect_urls` 传播、host `0.0.0.0` 非本地 IP 枚举或异步 INFO 更新。
- **实现**：`WebsocketConfig.advertise`；`parse_websocket_block` 的 advertise 字符串校验；`Server::start` 的 `websocket_connect_urls`/`websocket_advertise_url`/`join_host_port` 启动校验；`websocket_varz_json` advertise 投影。
- **验证**：新增 1 个 websocket 集成（advertise host-only、host:port、未配置；WS/TCP `connect_urls` 与 `/varz`，共 9 events，与官方 nats-server v2.15.4 进程一致）并断言非法 advertise 启动失败；WebSocket 配置测试扩展；总 457、ref 306/843、64 场景/320 图。
- **边界**：advertise 仅配置/启动校验/varz + 单机 INFO 行为；无 cluster/route/leaf 的 ws_connect_urls 传播、host 0.0.0.0 非本地接口 IP 枚举、异步 INFO 更新、lame-duck 清除；**1.0 未达到**。

### 里程碑（S63，bcrypt 密码/Token 认证与 connz token 脱敏）

- **目标**：实现上游 users/simple password/token 的 bcrypt 哈希识别与验证、常量时间明文回退，以及 token 认证的 `/connz?auth=1 authorized_user="[REDACTED]"`；不实现 cluster/gateway/route/leaf 密码、JWT/operator、auth callout 或动态 reload。
- **实现**：新增直接依赖 `bcrypt 0.15.1`；`is_bcrypt_hash`/`password_matches`；`authenticate` 与 `authorized_user_name` 的 users/token/simple password 路径；token 身份脱敏分支。
- **验证**：新增 1 个 websocket 集成（users `$2b$`、simple `$2a$`、token `$2y$` 各正确连接/connz/错误凭证，共 9 events，官方 async-nats + 官方 nats-server v2.15.4 进程）；配置单元测试覆盖哈希前缀/明文/malformed/connz 身份；总 456、ref 305/834、63 场景/315 图。
- **边界**：仅 users/simple password/token 的 bcrypt；无 cluster/gateway/route/leaf 密码、JWT/operator/auth callout、明文密码警告日志、动态 reload；WebSocket 复用认证函数但 S63 官方差分仅 TCP；**1.0 未达到**。

### 里程碑（S62，TLS min_version 协议版本下限）

- **目标**：实现上游 `tls.min_version`（仅字符串 `"1.2"`/`"1.3"`，`<1.2` 拒绝）与 rustls 协议版本选择；不实现 cipher/curve/allow_insecure_cipher_suites、TLS1.0/1.1、动态 reload 或其他传输 TLS。
- **实现**：`TlsConfig.min_version: Option<TlsMinVersion>`、`parse_tls_block` 的 `min_version` 校验、`build_tls` 的 `with_protocol_versions`（`Tls13`→`[TLS13]`，否则 `[TLS12,TLS13]`）。
- **验证**：新增 1 个 websocket 集成（min13/min12/default 三配置各 3 events：官方 async-nats 标准连接成功、rustls TLS1.2/TLS1.3 探测，共 9 events，与官方 nats-server v2.15.4 进程一致）；配置单元测试覆盖版本字符串与非法值；总 454、ref 304/825、62 场景/310 图。
- **边界**：仅 TCP 客户端端口官方差分；`websocket.tls` 复用 builder 未单独差分；无 cipher/curve/OCSP/CRL/动态 reload/route/leaf/gateway/MQTT TLS；**1.0 未达到**。

### 里程碑（S61，queue-qualified subscribe 权限与投递期队列 deny）

- **目标**：实现上游 subscribe allow/deny 的 queue-qualified `"subject queue"` 解析与匹配（publish 仍拒绝）、通配队列名、订阅检查的 psubs/qsubs 覆盖语义与投递期队列 deny；不实现 `loadMsgDenyFilter`/`mperms` 缓存优化、权限模板/JWT/多账户。
- **实现**：`parse_subject_permission`/`parse_subjects`/`validate_permission_subjects` 的 `allow_queue` 参数；`permission_subject_and_queue`/`queue_pattern_matches`；`SubjectPermission::{allows_subscribe_with_queue, denies_delivery_with_queue}` 与 `PermissionsConfig` 对应方法；SUB 传 `queue`、`State::deliver` 传 `subscription.queue`。
- **验证**：新增 1 个 websocket 集成（workers 队列 allow、qdeny 通配队列 deny、delivery 队列 deny 三订阅矩阵，共 16 events，官方 async-nats + 官方 nats-server v2.15.4 进程）；配置单元测试覆盖队列通配符、覆盖语义、投递期队列 deny、publish 队列条目拒绝；总 452、ref 303/816、61 场景/305 图。
- **边界**：仅 subscribe 队列语义与普通客户端投递路径；无 `loadMsgDenyFilter`/`mperms` 缓存、权限模板、bcrypt、nkey/JWT、多账户/跨 route、动态重载；**1.0 未达到**。

### 里程碑（S60，用户权限 allow_responses 动态回复权限）

- **目标**：实现上游 `allow_responses`/`publish_allow_responses` 的 bool/map 解析、默认 max=1/expires=2m、显式 publish allow 区分、投递时动态 reply 记录、发布时 max/TTL 检查与权限错误；仅普通客户端投递路径，不实现 JS push/ack、leaf/route/system、周期 prune 与权限模板。
- **实现**：`SubjectPermission.allow_specified`；`PermissionsConfig.allow_responses` 与 `ResponsePermissionConfig`；`ClientShared` 的 `PermissionState { permissions, replies }`；`allows_publish_or_response`、`track_response_permission`、`is_js_api_request`；`State::deliver` 记录 reply；PUB/HPUB 使用动态检查。
- **验证**：新增 1 个 websocket 集成（5 个用户、默认 allow_responses、max=2、TTL 300ms、显式 publish allow，共 11 events，官方 async-nats + 官方 nats-server v2.15.4 进程）；配置单元测试覆盖 bool/map/别名/默认/负数/显式 allow；总 450、ref 302/800、60 场景/300 图。
- **边界**：仅普通客户端投递路径；JS push/ack、leaf/gateway/route/system、周期 prune、queue-qualified 权限、模板、bcrypt、nkey/JWT、多账户与动态重载未实现；**1.0 未达到**。

### 里程碑（S59，TLS handshake_first auto/fallback 与首包等待）

- **目标**：实现上游 `handshake_first` 的 bool/字符串（on/off/auto/auto_fallback/显式 duration）解析与 `TLSHandshakeFirstFallback` 行为，修正 `allow_non_tls` + TLS-first 的 INFO 标记，并保持异步 connect-info INFO 与上游一致；不实现 PROXY protocol、其他 listener 或高级 TLS。
- **实现**：`TlsConfig.handshake_first_fallback`、`parse_duration` 小数单位、`BuiltTls` 透传；`info_bytes`/`info_bytes_at` 的 `tls_first_override` 参数；`client_task` 的 fallback `peek` 等待、超时后 INFO 重建与 legacy/allow_non_tls 路径；`accept_client_tls` 辅助函数。
- **验证**：新增 1 个 websocket 集成（`allow_non_tls: true` + `handshake_first: auto`：TLS-first、fallback 后 legacy TLS、fallback 后明文、错误 CA，共 4 events，官方 async-nats + 官方 nats-server v2.15.4 进程）；配置单元测试覆盖 auto/auto_fallback/duration/on/off/符号/非法值；总 448、ref 301/789、59 场景/295 图。
- **边界**：仅 TCP 客户端 listener；PROXY protocol、WebSocket/MQTT/leaf/gateway TLS-first、高级 TLS/证书 pin 仅全局 TCP、WebSocket 入站 pin 不执行、JWT/operator/官方 filestore/集群/多账户等未实现；**1.0 未达到**。

### 里程碑（S58，TLS allow_non_tls 共用 TCP 监听）

- **目标**：实现顶层 `allow_non_tls`，在同一 TCP 端口按首字节区分明文/TLS，并修正 INFO/varz 的 TLS 可选标志；不实现 PROXY protocol/TLS First fallback/其他传输。
- **实现**：`ServerConfig.allow_non_tls`、info TCP 可选逻辑、`client_task` 的 `TcpStream::peek` 分流与 `used_tls` pin 门禁；`handshake_first` 覆盖；varz `tls_required` 省略。
- **验证**：新增 1 个 websocket 集成（明文 nats:// 成功、正确 root TLS 成功、错误 root TLS 失败、/varz，共 4 events，官方 async-nats + 官方 nats-server v2.15.4 进程）；总 446、ref 300/785、58 场景/290 图。
- **边界**：仅 TCP 首字节 0x16 分流；PROXY protocol、handshake-first fallback、WebSocket/MQTT/leaf/gateway listener、高级 TLS/证书 pin 等未实现；**1.0 未达到**。

### 里程碑（S57，TLS pinned_certs 证书公钥固定）

- **目标**：实现 `pinned_certs` 的 64 hex SPKI SHA256 配置解析、全局 TCP pin 校验与 `/varz.websocket.tls_pinned_certs` 投影；按上游实测保持 WSS 入站 pin 不执行的同构行为。
- **实现**：`TlsConfig.pinned_certs`、parse_tls_block pinned_certs 校验；`tls::pinned_certificate_matches`（SHA256 SPKI）；TCP TLS accept 后检查；WebSocket varz 投影；新增 sha2 直接依赖。
- **验证**：新增 1 个 websocket 集成（alice/bob 证书 SPKI pin，全局 pin=alice、WS pin=bob、TCP alice 成功/bob 失败/无证书失败、WSS alice/bob 成功/无证书失败、/varz，共 7 events，官方 async-nats + 官方 nats-server v2.15.4 进程）；总 445、ref 299/781、57 场景/285 图。
- **边界**：仅第一张客户端证书 SPKI；无动态 reload/OCSP/verify_cert_and_check_known_urls/JWT/operator/其他传输；WSS pin 配置按上游未执行；**1.0 未达到**。

### 里程碑（S56，TLS verify optional 与 WebSocket INFO tls_verify）

- **目标**：实现 `verify: "optional"` 客户端证书可选校验与 required/optional 冲突校验，并修正 WebSocket INFO 的 tls_verify 全局语义；不实现 verify_cert_and_check_known_urls、pin/OCSP/optional 自动映射。
- **实现**：`TlsConfig.verify_optional`、`parse_tls_block`、`build_tls` 的 allow_unauthenticated verifier；`info_bytes_at` 的 tls_verify 改为全局 TLS；TCP/WSS 的 tls_required/tls_available 仍取当前传输 TLS；monitor varz tls_verify 仅全局 required。
- **验证**：新增 1 个 websocket 集成（两种 global/WS required-optional 模式的 TCP/WSS 无证书/有效/rogue 与 varz，共 14 events，官方 async-nats + 官方 nats-server v2.15.4 进程）；总 444、ref 298/774、56 场景/280 图。
- **边界**：仅 TLS optional 链校验；optional 不自动映射用户；verify_cert_and_check_known_urls、pin/OCSP/allow_non_tls、JWT/operator/其他传输/官方 filestore/集群未实现；**1.0 未达到**。

### 里程碑（S55，TLS verify_and_map 证书用户映射）

- **目标**：实现客户端证书到 users 的 `verify_and_map` 基础子集，支持 TCP/WSS、allowed_connection_types 组合与 /varz tls_map；不实现完整 LDAP DN/高级 TLS。
- **实现**：`TlsConfig.map` + `parse_tls_block` 的 verify_and_map；rustls peer cert 捕获到 `ClientShared`；`authenticate_tls_map` 使用 x509-parser 按 email/DNS/URI SAN、subject RFC2253 匹配 users；NKey 优先、失败无回退；websocket varz tls_map。
- **验证**：新增 1 个 websocket 集成（CA+三张客户端证书，官方 async-nats 与官方 nats-server v2.15.4 进程 9 events：TCP/WSS alice/bob/charlie、无证书、varz）；总 443、ref 297/760、55 场景/275 图。
- **边界**：仅 SAN 与 RFC2253 subject 精确匹配；LDAP DN Equal/重排、optional verify、pinned cert/OCSP/allow_non_tls、JWT/operator/其他传输/官方 filestore/集群未实现；**1.0 未达到**。

### 里程碑（S54，WebSocket 专属 TLS 与 INFO TLS/地址投影）

- **目标**：修正 WebSocket 误用全局 TLS 的差异，实现 `websocket.tls` 独立证书/监听器和 WSS INFO TLS 字段、host/port；不实现 websocket TLS map/pin/OCSP/allow_non_tls 或后置门禁。
- **实现**：`WebsocketConfig.tls` 复用 TLS 配置解析；`ServerShared.websocket_tls` 独立构建；启动校验只接受 websocket.tls 或 no_tls；WS 任务/Origin 使用 WS TLS；`info_bytes` 对 WS 使用 WS host/port；`info_bytes_at` 按 WS/TCP 选择 active TLS 并输出 WS `tls_available`。
- **验证**：新增 1 个 websocket 集成（两套独立证书，官方 async-nats 与官方 nats-server v2.15.4 进程 4 events：TCP+A、TCP+B 拒绝、WSS+B、WSS+A 拒绝）；修改既有 WSS 与启动校验测试；config 解析测试扩展；总 442、ref 296/751、54 场景/270 图。
- **边界**：仅 websocket.tls 的 cert/key/ca/verify/timeout 子集；map/固定证书/OCSP/allow_non_tls 未实现；JWT/operator/其他传输/官方 filestore/集群未实现；**1.0 未达到**。

### 里程碑（S53，用户/NKey allowed_connection_types）

- **目标**：补齐用户/NKey 的建连类型 RBAC，解析 `allowed_connection_types` 家族并对 TCP/WebSocket 执行 STANDARD/WEBSOCKET 匹配；不实现 TLSMap/JWT/operator/auth callout/proxy_required 或其他传输。
- **实现**：`UserConfig/NkeyUserConfig` 新增限制列表；`parse_allowed_connection_types` 支持 string/array、别名、大小写归一、7 类校验；`connection_type_allowed` + `authenticate_connect_for_transport(is_websocket)` 覆盖 NKey、NKey no_auth_user、普通用户与 no_auth_user；`authenticate_websocket` 传 true，TCP `authenticate_connect` 包装传 false。
- **验证**：新增 1 个 websocket 集成（官方 async-nats 的 7 组 TCP/WS/NKey/no_auth_user 共 14 events 与官方 nats-server v2.15.4 一致）与 1 个 config 单测；库单元 60、总 441、ref 295/747、53 场景/265 图。
- **边界**：只支持单账户普通用户/NKey 与 TCP/WebSocket；JWT/operator/creds、TLS 证书映射、bcrypt、auth callout、proxy_required、MQTT/leaf/in-process 传输及官方 filestore/集群/多账户未实现；**1.0 未达到**。

### 里程碑（S52，WebSocket ping_interval 与监控投影）

- **目标**：补齐 WebSocket 专属心跳与监控缺口，实现 `websocket.ping_interval` 解析/仅 WS 非零覆盖、`/varz` websocket 配置对象与 `/connz` WebSocket `type`；不实现 advertise/ws_connect_urls、TLSMap/TLS 监控字段、热重载或后置多语言/重构/性能门禁。
- **实现**：`src/config.rs` 新增 `WebsocketConfig.ping_interval` 及 duration 字符串/整数秒解析；`src/server.rs::run_client_session` 仅在 WS 且值非零时覆盖 keepalive 间隔；`websocket_varz_json` 投影 host/实际 port/no_auth_user/jwt_cookie/handshake_timeout(ns)/auth_timeout(秒)/no_tls/same_origin/allowed_origins/compression，未配置返回 `{}`；`ClientShared.is_websocket` 由 `register_client` 传入并驱动 `/connz` 的 `type:"websocket"`，不添加 ConnInfo 不存在的 websocket 布尔字段。
- **验证**：新增 2 个 websocket 集成（原始 Rust 心跳/官方 async-nats 多次心跳/varz/connz 类型、官方 nats-server v2.15.4 进程 3 normalized events 差分）与 1 个 config 单测；库单元 59、总 439、ref 294/733、52 场景/260 图。
- **边界**：`advertise`/`ws_connect_urls`、TLSMap/TLS 固定证书/OCSP 监控字段、leaf WebSocket、配置热重载、JWT cookie/operator、官方 filestore/集群/多账户等未实现；**1.0 未达到**。

### 里程碑（S51，WebSocket permessage-deflate 压缩）

- **目标**：补齐 WebSocket 传输压缩缺口，实现 compression 协商固定 no-context-takeover、入站压缩/分片解压、出站 >64 字节压缩与未协商 RSV1 拒绝；不实现浏览器分帧/参数协商/压缩监控，也不启动更广泛 P0 或多语言/重构/性能门禁。
- **实现**：`src/websocket.rs` `UpgradeOptions.compression/max_payload`、`offers_permessage_deflate`、`deflate_message`/`inflate_message`、`read_frames` 压缩分支、`write_data_frame` 压缩输出；`src/server.rs` 移除 compression 启动拒绝并传入 max_payload；新增 `flate2` 生产依赖。
- **验证**：新增 2 个 websocket 集成（compression 启动/协商/压缩 INFO/压缩 CONNECT+PING/压缩分片/无 offer/disabled RSV1 Close 1002、官方 nats-server v2.15.4 进程 5 normalized events 差分）与 1 个压缩单测；库单元 58、总 436、ref 293/730。
- **边界**：无上下文接管压缩子集；permessage-deflate 窗口/参数协商、出站 flush 批次合并（候选按 16KiB duplex 块独立压缩）、浏览器 4096 分帧、压缩监控、WSS 压缩/压缩极限错误帧差分未实现；**1.0 未达到**。

### 里程碑（S50，WebSocket 专属认证覆盖、cookie 与 auth_timeout）

- **目标**：推进 WebSocket 安全缺口，实现 WS `authorization`/no_auth_user 简单认证覆盖、user/pass/token cookie 回填、auth_timeout 覆盖与启动校验；不启动 JWT cookie/operator、压缩或后置多语言/重构/性能门禁。
- **实现**：`src/config.rs` WS 认证/cookie/auth_timeout 字段与解析、`auth_override`/`validate_websocket_auth`/`websocket_auth_required`/`authenticate_websocket`；`src/websocket.rs::parse_cookies` 与 `Upgraded.cookies`；`src/server.rs` WS INFO auth_required/session auth_timeout/`authenticate_websocket` 调用。
- **验证**：新增 4 个 websocket 集成测试（认证覆盖与 TCP 隔离/token、cookie 填充与显式覆盖/token、WS no_auth_user/timeout/非法组合、官方 nats-server v2.15.4 进程 10 normalized events 差分）与 1 个 config 单测；库单元 57、总 433、ref 292/725。
- **边界**：jwt_cookie/JWT/operator/creds 未实现（jwt_cookie 启动拒绝）；复杂 RFC6265 cookie、TLSMap/verify_and_map、allowed_connection_types/proxy_required/auth_callout、permessage-deflate、浏览器分帧、ping_interval、advertise/connect_urls、监控 WebSocket 投影、MQTT/leaf-over-WS 未实现；**1.0 未达到**。

### 里程碑（S49，WebSocket Origin 校验与自定义响应头）

- **目标**：推进 WebSocket 安全/配置缺口，实现 `same_origin`、`allowed_origins` 家族与 `headers` map，覆盖 101/403 与启动校验；不启动 WebSocket 认证覆盖/cookie/压缩，也不启动多语言/重构/性能后置门禁。
- **实现**：`src/config.rs` `WebsocketConfig` 新字段与解析；`src/websocket.rs` `Origin`、`UpgradeOptions::check_origin`、URL/host 解析、启动校验、403/101 分支与自定义 header 输出、去掉错误响应多余的 `Connection: close`；`src/server.rs` 启动校验与每连接 options（含 TLS 标记）。
- **验证**：same_origin/allowed_origins/headers 新增 4 个 websocket 集成测试；与官方 nats-server v2.15.4 进程 8 个 normalized events 一致（6 Origin 变体、legacy Origin、官方 async-nats 无 Origin roundtrip）；新增 3 websocket 单测、1 config 单测；库单元 56、总 428、ref 291/715。
- **边界**：WebSocket 专属认证覆盖/no_auth_user/cookie/auth_timeout、permessage-deflate、浏览器分帧/合并、ping_interval、advertise/connect_urls、监控 WebSocket 投影、MQTT/leaf-over-WS 未实现；复杂 Origin URL 语义未逐字节对齐 Go；**1.0 未达到**。

### 里程碑（S48，单服务器/单账户 NKey 用户认证）

- **目标**：推进 P0 安全缺口，从 `authorization.users[].nkey` 公钥配置、per-connection INFO nonce 与 Ed25519 CONNECT 签名开始，不启动 JWT/operator/多账户，也不启动后置多语言/重构/性能门禁。
- **实现**：`src/nkey.rs`（15 字符 nonce、U 类型公钥校验、签名验证）；`src/config.rs`（`NkeyUserConfig`/`nkey_users`/`requires_nonce`/`authenticate_connect`/nkey 条目解析/default_permissions/重复键/no_auth_user）；`src/server.rs`（register_client 生成 nonce、初始 INFO nonce、CONNECT nkey/sig/jwt 合并、认证顺序、/connz authorized_user）。
- **验证**：官方 async-nats 0.53.0 `with_nkey(seed)` 通过并覆盖 headers pubsub+/connz+/varz；no_auth_user NKey；缺失/错误/未知签名与 nkey-only 普通 user/pass 拒绝；与官方 nats-server v2.15.4 进程 9 个 normalized events 一致；Rust 总 420、ref 290/707。
- **边界**：JWT/operator/多账户/creds、NKey seed 与服务器/账户/叶子身份、签名回调、allowed_connection_types/clients/proxy_required/auth_callout、bcrypt/TLS map/FIPS/后量子、nonce 窗口/重放未实现；真实官方 filestore、复制/集群、完整协议/配置/热重载/监控仍为后续 P0；**1.0 未达到**。

### 里程碑（S47，WebSocket ws/wss 客户端传输首个真实子集）

- **目标**：推进 P0 传输缺口，新增独立 WebSocket 监听器与 `websocket {}` 配置子集，接入同一 NATS 会话状态机；不启动多语言/重构/性能后置门禁。
- **实现**：`src/websocket.rs` 实现握手/accept key/错误响应、Nats-No-Masking、掩码、分片、Ping/Pong/Close、服务端未掩码二进制帧；`src/server.rs` 新增 accept loop、ws client task、`register_client`/`run_client_session` 抽取以复用 NATS 业务；`src/config.rs` 增加配置解析。
- **验证**：官方 async-nats 0.53.0 ws 与 wss 客户端通过；与官方 nats-server v2.15.4 进程的 pubsub/header、request-reply、no responders、300000B 大载荷 4 个 normalized events 一致；Rust 总 412、ref 289/698。
- **边界**：compression/origin/cookie/专属认证/headers/advertise/监控投影/MQTT/leaf-over-WS 未实现，HTTP 错误正文简化；真实官方 filestore、复制/集群、nkey/JWT/operator/多账户、完整协议/配置/热重载/监控仍为后续 P0；**1.0 未达到**。
- v0.167–v0.180见历史；v0.181–v0.183处理discard-new/rollup限制；v0.184实现max_bytes替换判定(S173)；v0.185–v0.188补purge相关证据；v0.189–v0.191扩展wildcard/多filter purge证据；v0.192/193补discard=new替换证据；v0.194实现deny_purge拒绝(S183)；v0.195实现deny_delete拒绝(S184)；v0.196/197实现sealed创建/purge/delete拒绝(S185/186)；v0.198实现不可解封及sealed配置规范化(S187)；v0.199实现deny flags不可取消(S188)；v0.200实现storage类型不可变(S189)；v0.201实现retention不可入/出WorkQueue(S190)；v0.202实现update非法discard_new_per_subject组合拒绝(S191)；v0.203实现create非法discard_new_per_subject组合拒绝(S192)；v0.204为update max_msgs_per_subject<=0分支补官方证据(S193)；v0.205实现allow_msg_ttl不可禁用(S194)；v0.206实现allow_msg_counter不可更改(S195)；v0.207实现allow_msg_schedules创建规范化与不可禁用(S196)；v0.208为schedules+discard=new互斥补官方证据(S197)；v0.209为allow_msg_counter true→false分支补官方证据(S198)；v0.210实现async persist_mode兼容性校验与persist_mode不可更改(S199)；v0.211为CREATE memory async persist拒绝补官方证据(S200)；v0.212为CREATE非正max_msgs_per_subject上限拒绝补官方证据(S201)；v0.213实现UPDATE启用schedules的rollup/purge规范化(S202)；v0.214为UPDATE启用schedules+discard=new互斥补官方证据(S203，无代码改动)。

### 里程碑（S299，max_bytes waiter跨两轮保留各自余预算至完成，无生产代码改动）

### 里程碑（S300，max_bytes waiter第二轮恰耗尽预算并完成，无生产代码改动）

### 里程碑（S301，max_bytes waiter第二轮余量不足409/计数/移除，无生产代码改动）

### 里程碑（S302，batch3/max_bytes两waiter两轮后仍保留末项与余预算，无生产代码改动）

- **参考差分**：默认policy W1两waiter batch3/max_bytes1000/expires60s；one/two、three/four每轮各一条，各交2/3条后仍各保留正字节预算与1条等待，无额外帧；delivered4/4、floor0/0、ackpending4、pending0、waiting2。1 event PASS；无src改动。
- **验证与边界**：Rust **372**（unit38、ref265）、参考差分 **265/671**（raw2 + official async-nats263，S40–S302）；仅原生Windows，无WSL/Kiri。未验证第三轮补齐/ACK重投/priority预算排序/复杂过期/heartbeat/no_wait/pin及P0，**1.0未达到**。

- **参考差分**：默认policy W1两waiter batch2/max_bytes110/expires60s；首轮one/two各54余58，次轮three/four各58超余量2，各收409 Message Size Exceeds MaxBytes/pending messages1/bytes56，移除waiter，three/four未交付；delivered2/2、floor0/0、ackpending2、pending2、waiting0。1 event PASS。
- **验证与边界**：helper snapshot增status/description/pending头并规范化随机inbox subject。无src改动。Rust **371**（unit38、ref264）、参考差分 **264/670**（raw2 + official async-nats262，S40–S301）。未验证ACK/重投、多轮超限、overflow/prioritized排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**1.0未达到**。

- **参考差分**：默认policy W1两waiter batch2/max_bytes112/expires60s；首轮one/two各计费54余58，次轮three/four各计费58，first得three/second得four后第二轮恰归零并完成；无额外帧，delivered4/4、floor0/0、ackpending4、pending0、waiting0。1 event PASS。
- **验证与边界**：初稿估次轮56用budget110，参考/候选均超限409、delivered2/pending2/waiting0；改112后通过，仅输入校准。无src改动。Rust **370**（unit38、ref263）、参考差分 **263/669**（raw2 + official async-nats261，S40–S300）。未验证ACK/重投、次轮余量不足、overflow/prioritized排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**1.0未达到**。

- **目标**：验证首轮各得一条并余预算后，第二轮继续轮转、继续扣各自预算并完成batch2。
- **参考差分**：默认policy W1两waiter batch2/max_bytes1000/expires60s；jobs.one/two首轮各一条；jobs.three/four次轮first得three、second得four，各再扣预算后完成，无额外帧；delivered4/4、floor0/0、ackpending4、pending0、waiting0。1 event PASS。
- **验证与边界**：helper新增completion_round复用模式，无生产src改动。Rust **369**（unit38、ref262）、参考差分 **262/668**（raw2 + official async-nats260，S40–S299）；S290–S299定向10/10。未验证ACK/重投、第二轮余量过小/恰零、overflow/prioritized排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**1.0未达到**。

### 里程碑（S298，max_bytes恰耗尽预算边界覆盖，无生产代码改动）

- **目标**：验证两个waiter逐条轮转后字节预算恰好归零、该条交付后完成移除且无额外终止状态。
- **官方async-nats参考差分**：默认policy W1两waiter batch2/max_bytes54/expires60s；jobs.one payload one、jobs.two payload two各计费54。轮转各得一条后余0并完成，无额外帧；delivered2/2、ackfloor0/0、ackpending2、pending0、waiting0。1 event PASS。
- **输入校准**：max_bytes53两边均超限409（delivered0/pending2/waiting0），56两边均交付但余预算正继续等待（waiting2），54两边恰耗尽并移除；参考/候选始终一致，无生产差异。Rust **368**（unit38、ref261）、参考差分 **261/667**（raw2 + official async-nats259，S40–S298）。未验证ACK/重投对预算影响、overflow/prioritized预算排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**1.0未达到**。

### 里程碑（S297，max_bytes预算耗尽与超限409多waiter覆盖，无生产代码改动）

- **目标**：验证S296轮转后的精确预算计费、耗尽剩余预算、后续消息超限409及移除。
- **官方async-nats参考差分**：默认policy W1两waiter batch3/max_bytes130/expires60s；发布jobs.a..e(1字节payload)。按轮转a/c给first、b/d给second；每条计费50，余30且pending messages1。jobs.e超限使两者各收到409 Message Size Exceeds MaxBytes/payload空/无ACK reply/pending messages1/bytes30，并移除waiter；jobs.e未交付。最终delivered4/4、ackpending4、num_pending1、waiting0。1 event PASS。
- **验证与边界**：初稿误期望余18（沿用subject更长场景），参考/候选实际均30，纠正测试期望；v0.361生产已匹配，本轮无src改动。Rust **367**（unit38、ref260）、参考差分 **260/666**（raw2 + official async-nats258，S40–S297）。未验证预算恰为零而非超限、ACK/重投、overflow/prioritized预算排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**1.0未达到**。

### 里程碑（S296，max_bytes预算多waiter逐条轮转修复）

- **上游依据**：每轮交付一条，按每个waiter剩余字节预算检查；仍有剩余条目/预算且队列>1时移到队尾。
- **修复**：queued>1的全部waiter都round_robin_step=batch1，合成请求携带当前remaining_bytes；内部service步骤剩余字节正时不误发终止Batch Completed；真实客户端请求行为保留。外层扣减实际交付字节，预算归零/oversize移除，未完成移到队尾继续。
- **先失败后修复**：S295 helper参数化payload/stage；默认policy W1两waiter均`batch2,max_bytes1000,expires5s`。发布jobs.one/two均远小预算：参考各一条、各continue等待，delivered2/2/floor0/0/ackpending2/pending0/waiting2；修复前第一独占两条，第二无消息且得到终止状态、waiting0。修复后1 event PASS；S270–S296定向27/27。
- **验证与边界**：仅原生Windows实体机，无WSL/Kiri。Rust **366**（unit38、ref259）、参考差分 **259/665**（raw2 + official async-nats257，S40–S296）。仅两普通durable waiter/batch2/小消息预算充足；精确max_bytes边界/后续过大消息409、overflow/prioritized预算排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0仍缺，**1.0未达到**。

### 里程碑（S295，多waiter部分batch逐消息轮转修复）

- **上游依据**：交付循环一次取一条；waitQueue.pop在请求仍有剩余且队列>1时将当前请求移到队尾，使多个等待batch轮转。
- **修复**：service对queued>1且requested_bytes==0采用round_robin_step，合成batch1；成功一条后扣减remaining，若仍未完成front移到back继续。单waiter部分batch/expiry原路径不变；max_bytes有限请求仍走旧路径（轮转未实现，明确边界）。
- **先失败后修复**：Memory WorkQueue JOBS默认policy W1，空队列两个batch2/expires5s请求；发布jobs.one/two。参考每个waiter各得一条（一得one、二得two），无额外，各remaining1继续等待；最终delivered2/2、ackfloor0/0、ackpending2、pending0、waiting2。修复前第一独占两条完成batch2，第二无交付，waiting1。修复后1 event PASS；S270–S295定向26/26。
- **验证与边界**：仅原生Windows实体机，无WSL/Kiri。Rust **365**（unit38、ref258）、参考差分 **258/664**（raw2 + official async-nats256，S40–S295）。两普通durable waiter/batch2无max_bytes；有限max_bytes轮转、overflow/prioritized预算排序、复杂过期/heartbeat、no_wait部分batch、pin/423/timer及P0仍缺，**1.0未达到**。

### 里程碑（S294，Overflow阻塞waiter轮转修复；验证改为原生Windows）

- **上游依据**：nextWaiting遇阈值未满足的Overflow front waiter时cycle到队尾，继续检查至一轮队列长度。
- **修复**：js_pull_overflow_waiter_blocked以共享待投递/活动ack pending计数判定；js_service_pull_waiters遇阻塞且队列>1时front移back继续，一轮全阻塞恢复原序返回，成功交付后重置计数。
- **先失败后修复**：typed Overflow W1 groups[g]，plain取jobs.one并ACK；入队req1 min_pending5、req2 min_pending4。发布a..d pending4：参考跳过req1服务req2得jobs.a，req1仍阻塞；ACK a再发布e/f pending5，req1得jobs.b。最终delivered3/3、floor3/3、ackpending0、pending4、waiting0。修复前req2在pending4无交付，pending6时req1先拿jobs.a、req2未获交付、floor2/2、ackpending1。修复后1 event PASS；S270–S294定向25/25。
- **验证与边界**：按用户新约束仅当前实体机原生Windows及官方Windows exe，不用WSL/Kiri；CI runner改windows-latest并双校验zip/exe。Rust **364**（unit38、ref257）、参考差分 **257/663**（raw2 + official async-nats255，S40–S294）。仅两个waiter batch1轮转/后续交付；部分batch overflow requeue公平、预算/排序、复杂过期/heartbeat、no_wait组合、pin/423/timer及P0仍缺，**1.0未达到**。

### 里程碑（S293，Overflow MinAckPending阈值等待参考覆盖，无生产代码改动）

- **目标**：验证S292已编码但未真实差分的MinAckPending阈值与ackpending增长后的唤醒。
- **官方async-nats参考差分**：typed Overflow W1 groups[g]发布jobs.one..four；plain batch2交付one/two均不ACK→ackpending2。JSON min_ack_pending3：jobs.three仍待投递但不交付。第二plain pull1交付jobs.three不ACK→ackpending3；后台service交付等待请求jobs.four。最终delivered4/4、ackfloor0/0、ackpending4、pending0、waiting0。1 event PASS。
- **验证与边界**：无src改动。Rust **363**（unit38、ref256）、参考差分 **256/662**（raw2 + official async-nats 254，S40–S293）。第二请求直接交付，未覆盖前端阻塞时cycle/公平、阈值下降、no_wait组合、pin/423/timer/预算等；**1.0未达到**。

### 里程碑（S292，Overflow MinPending阈值等待修复）

- **上游依据**：nextWaiting对Overflow非零MinPending/MinAckPending invert检查：满足`MinPending <= pending_before_selected`（o.npc+1）或`MinAckPending <= len(o.pending)`才交付，否则cycle保留请求。
- **修复**：JsPullWaiter保存min_pending/min_ack_pending/overflow_group；js_consumer_next在阈值未满足时不交付，按max_waiting/heartbeat规则入队；消息触发service时携带已存阈值重判，达标后交付已有待处理消息。抽出js_consumer_num_pending与info共享计数。
- **先失败后修复**：typed Overflow W1 groups[g]，jobs.one/jobs.two，plain取并ACK首条剩pending1；JSON min_pending2 group g：参考250ms不交付，再发布jobs.three使pending2后交付jobs.two并ACK，最终delivered2/2、ackfloor2/2、ackpending0、num_pending1、waiting0。修复前候选立即交付jobs.two，之后无晚到交付、ackpending1/pending0。修复后1 event PASS；S280–S292定向13/13。
- **验证与边界**：Rust **362**（unit38、ref255）、参考差分 **255/661**（raw2 + official async-nats 253，S40–S292）。仅单waiter长轮询MinPending正向阈值；MinAckPending已编码未真实差分；前端阈值阻塞不会cycle后续waiter、公平轮转/预算、no_wait组合、取消断连、pin/423/timer及P0仍缺，**1.0未达到**。

### 里程碑（S291，typed prioritized ConsumerInfo静态投影与timeout验证，无生产代码改动）

- **目标**：验证prioritized policy不写pinned默认2m，通用group静态投影对prioritized同样生效。
- **官方async-nats参考差分**：typed ORDERS/P1 Prioritized/groups[g]/default timeout0。参考创建成功consumer_count1，返回config Prioritized/groups[g]/priority_timeout0ns，cached info priority_groups一项group g/pin id None/pinned ts None。v0.355候选一致，1 event PASS。
- **验证与边界**：无src改动。Rust **361**（unit38、ref254）、参考差分 **254/660**（raw2 + official async-nats 252，S40–S291）。仅配置接受、非默认timeout及未分配静态投影；真实prioritized轮转/预算、overflow调度、pin/423/timer及P0仍缺，**1.0未达到**。

### 里程碑（S290，typed overflow ConsumerInfo priority_groups静态投影验证，无生产代码改动）

- **目标**：验证S289通用info投影对typed Overflow消费者同样生效，并加强S285/S286共用helper。
- **官方async-nats参考差分**：typed ORDERS/P1 Overflow groups[g]创建后`cached_info().priority_groups`为一项group g/pinned id None/pinned ts None；沿用plain取first与缺group请求拒绝，状态messages1/bytes34/first2/last2、delivered1/1/floor1/1/ackpending0/num_pending1/waiting0。1 event PASS。
- **验证与边界**：helper新增cached_info_priority_groups输出让S285/S286也校验投影；无src改动。Rust **360**（unit38、ref253）、参考差分 **253/659**（raw2 + official async-nats 251，S40–S290）。仅静态未分配投影；真实overflow阈值/调度/预算、pin/423/timer及P0仍缺，**1.0未达到**。

### 里程碑（S289，ConsumerInfo priority_groups状态投影修复）

- **上游依据**：ConsumerInfo.priority_groups是PriorityGroupState数组，配置PriorityGroups非空时加入第一组`{group, pinned_client_id:o.currentPinId, pinned_ts:o.pinnedTS}`；空pinned_client_id省略，零time.Time序列化`0001-01-01T00:00:00Z`，typed解码为None。
- **修复**：`js_consumer_json`在配置存在首group时输出`priority_groups:[{group:<first>,pinned_ts:"0001-01-01T00:00:00Z"}]`；无groups仍省略。候选尚无pin状态，只投影未分配组状态。
- **先失败后修复**：S288同款typed ORDERS/P1 PinnedClient groups[g]创建，新增快照检查cached_info().priority_groups。参考`[PriorityGroupState { group:"g", pinned_client_id:None, pinned_ts:None }]`，修复前v0.353为空`[]`（timeout2m已正确）。修复后一致，1 event PASS；S280–S289定向10/10。
- **验证与边界**：Rust **359**（unit38、ref252）、参考差分 **252/658**（raw2 + official async-nats 250，S40–S289）。S289直接通过typed API验证wire投影；真实pin分配/423/timer/状态更新与overflow调度及P0未实现，**1.0未达到**。

### 里程碑（S288，pinned_client默认PinnedTTL规范化修复）

- **上游依据**：`normalizeConsumerConfig`将负PinnedTTL归零；之后pinned policy且PinnedTTL==0写`JsDefaultPinnedTTL=2m`（JSON `priority_timeout`纳秒）。
- **修复**：`js_parse_consumer_config`通过priority验证后，对pinned_client且priority_timeout缺失/0/负写120_000_000_000ns；正值保留，其它policy不写默认。仅配置规范化，pin/423/timer真实行为仍未实现。
- **先失败后修复**：官方typed PullConfig ORDERS durable P1 priority_policy PinnedClient/groups[g]/默认0 timeout。参考created成功、consumer_count1、响应config priority_timeout120000000000ns；修复前v0.352报告0，其它policy/groups/count一致。修复后参考/候选一致，1 event PASS；S280–S288定向9/9。
- **验证与边界**：单测新增5个timeout规范化向量（pinned缺失/0/-1→120s、正1ns保留、overflow不写默认），库单元总数保持38；Rust **358**（unit38、ref251）、参考差分 **251/657**（raw2 + official async-nats 249，S40–S288）。真实差分仅typed pinned默认0及配置投影；实际pin/423/timer与overflow调度及P0仍缺，**1.0未达到**。

### 里程碑（S287，消费者priority配置验证修复）

- **上游依据**：`checkConsumerConfig`在metadata校验后验证priority：非none policy拒绝push DeliverSubject(10178)、要求非空PriorityGroups(10159)、每组非空(10161)并匹配`^[a-zA-Z0-9/_=-]{1,16}$`(10162)；none policy拒绝nonempty groups(10196)与positive PinnedTTL(10197)。
- **修复**：`js_parse_consumer_config`末尾新增同序验证与精确API错误，`js_valid_priority_group_name`限制ASCII字母数字/_/-/=与长度1–16；非法创建返回错误、不进入内存消费者表。**未实现**未知policy枚举反序列化文案、真实pin/overflow调度。
- **先失败后修复**：官方async-nats typed pull创建ORDERS/C1，`priority_policy=overflow`但省略groups。参考Err `Setting PriorityPolicy requires at least one PriorityGroup to be set (code400,error code10159)`、consumer_count0；修复前v0.351接受并创建consumer_count1。修复后错误字符串和消费者数一致，1 event PASS；S280–S287定向8/8。
- **验证与边界**：现有Go对照单测新增13个priority配置向量（无groups/空数组/空名/非法字符/超16/合法特殊字符与边界/prioritized/none+groups/none+PinnedTTL/overflow+PinnedTTL/push+priority），库单元总数保持38；Rust **357**（unit38、ref250）、参考差分 **250/656**（raw2 + official async-nats 248，S40–S287）。真实差分仅overflow无groups；其余分支unit/源码对照，pin/overflow调度及P0未实现，**1.0未达到**。

### 里程碑（S286，typed overflow消费者未配置Group拒绝验证，无生产代码改动）

- **目标**：验证v0.349校验的Group成员匹配：JSON请求Group非空但不在typed consumer配置`priority_groups`时返回`Invalid Priority Group`；不改生产源码。
- **官方async-nats参考差分**：Memory WorkQueue JOBS/W1 typed Overflow+groups[g]，plain `"1"`取first-job后对ACK reply raw`+NXT {"batch":1,"min_pending":1,"group":"bad"}`。先ACK/删除seq1，inbox status400/description `Bad Request - Invalid Priority Group`/空payload/无reply；不交jobs.two、无waiter，messages1/bytes34/first2/last2、delivered1/1/floor1/1/ackpending0/num_pending1/num_waiting0。1 event PASS。
- **验证与边界**：测试helper参数化payload由S285/S286复用，无src改动；Rust **356**（unit38、ref249）、参考差分 **249/655**（raw2 + official async-nats 247，S40–S286）。有效group的overflow实际预算/调度、pin/423/timer及P0仍缺，**1.0未达到**。

### 里程碑（S285，typed overflow消费者缺Group拒绝验证，无生产代码改动）

- **目标**：验证v0.349的policy/group校验读取真实官方typed `priority_policy=overflow`/`priority_groups=["g"]`，并覆盖JSON/policy非none时必须命名已配置group的路径；不改生产源码。
- **官方async-nats参考差分**：Memory WorkQueue JOBS/W1 typed PullConfig Overflow + groups[g]，发布first/second。因one-shot typed fetch会发JSON并受Group要求，改为官方Client向`$JS.API.CONSUMER.MSG.NEXT.JOBS.W1`发送plain `"1"`取得first-job（非JSON→nil PriorityGroup）。随后对ACK reply raw`+NXT {"batch":1,"min_pending":1}`：先ACK/删除seq1，inbox status400/description `Bad Request - Priority Group missing`/空payload/无reply；不交jobs.two、无waiter，messages1/bytes34/first2/last2、delivered1/1/floor1/1/ackpending0/num_pending1/num_waiting0。1 event PASS。
- **验证与边界**：无src改动，仅补真实typed config校验证据；Rust **355**（unit38、ref248）、参考差分 **248/654**（raw2 + official async-nats 246，S40–S285）。带有效group的实际overflow预算/调度仍缺，pin/423/timer及P0仍缺，**1.0未达到**。

### 里程碑（S284，PriorityGroup policy/group校验修复）

- **上游依据**：`processNextMsgRequest`在交付/等待前要求非零`MinPending/MinAckPending`需`PriorityPolicy=overflow`，非空`Id`需`pinned_client`，priority整数[0,9]；合法范围后，若为JSON对象且policy非none，`Group`必须非空且在配置`priority_groups`。各分支返回相应`400 Bad Request - ...`精确描述。
- **修复**：`js_pull_request_priority_validation_error`按上述顺序统一验证，读取consumer配置`priority_policy`/`priority_groups`与请求的min/id/priority/group，使用`is_json_object`保留JSON与非JSON的priorityGroup指针语义；共享`js_consumer_next`在limits后/交付前命中即精确400返回不交付/不queue；`+NXT`先ACK/retention。**未实现**currentPinId/423/pinned timer/overflow调度，只校验请求分支。
- **先失败后修复**：Memory WorkQueue JOBS/W1默认policy none发布first-job/second-job，fetch后raw官方`publish_with_reply(first.reply,inbox,"+NXT {\"batch\":1,\"min_pending\":1}")`。参考/修复后候选ACK/删除seq1后400 `Bad Request - Not a Overflow Priority consumer`/空payload/无reply，不交jobs.two：messages1/bytes34/first2/last2、delivered1/1/floor1/1/ackpending0/num_pending1/num_waiting0。修复前v0.348交付jobs.two=second-job（有ack reply），delivered2/2/ackpending1/num_pending0。修复后1 event PASS；S280–S284定向5/5。
- **验证与边界**：单测新增14个policy/group/id/非JSON分支断言，库单元总数保持38；Rust **354**（unit38、ref247）、参考差分 **247/653**（raw2 + official async-nats 245，S40–S284）。真实差分仅默认policy min_pending拒绝；其它策略分支仅单测，真实pin/overflow调度及P0仍缺，**1.0未达到**。

### 里程碑（S283，priority范围校验修复）

- **上游依据**：`processNextMsgRequest`在request limits后检查`priorityGroup.Priority < 0 || priorityGroup.Priority > 9`，失败`sendErr(400, "Bad Request - Priority must be between 0 and 9")`，在交付/等待前结束。
- **修复**：`js_pull_request_priority_out_of_range`读取priority i64（缺省/null为0），共享`js_consumer_next`在字段类型/heartbeat/limits后、交付/等待前拒绝越界并发送精确400、返回不交付/不queue；普通pull/`+NXT`共享，`+NXT`先ACK/retention。本轮仅实现范围校验，policy/group/pin未实现。
- **先失败后修复**：Memory WorkQueue JOBS/W1发布first-job/second-job，fetch后raw官方`publish_with_reply(first.reply,inbox,"+NXT {\"batch\":1,\"priority\":10}")`。参考/修复后候选ACK/删除seq1后status400/description `Bad Request - Priority must be between 0 and 9`/空payload/无reply，不交jobs.two：messages1/bytes34/first2/last2、delivered1/1/floor1/1/ackpending0/num_pending1/num_waiting0。修复前v0.347交付jobs.two=second-job（有ack reply/无status），delivered2/2/ackpending1/num_pending0。修复后1 event PASS，S280–S283定向4/4。
- **验证与边界**：单测新增8个priority范围向量（缺省/null/0/9允许、10/-1/极值拒绝），库单元总数保持38；Rust **353**（unit38、ref246）、参考差分 **246/652**（raw2 + official async-nats 244，S40–S283）。真实差分仅priority10默认policy拒绝；其余priority policy/group/pin及P0仍缺，**1.0未达到**。

### 里程碑（S282，heartbeat too large校验修复）

- **上游依据**：`nextReqFromMsg`在JSON反序列化后、limit/wait/delivery前检查`cr.Heartbeat > 0 && cr.Heartbeat*2 > cr.Expires`，失败返回`heartbeat value too large`；`processNextMsgRequest`发status400/description `Bad Request - heartbeat value too large`并结束。
- **修复**：`js_pull_request_heartbeat_too_large`读取idle_heartbeat/expires的i64，正整数heartbeat采用Go wrapping int64乘2后与expires比较；在共享`js_consumer_next`字段类型校验后、batch/limits/交付前命中即发精确400并返回不交付/不queue。普通pull/`+NXT`生效，`+NXT`仍先ACK/retention。
- **先失败后修复**：Memory WorkQueue JOBS/W1发布first-job/second-job，fetch第一条后raw官方`publish_with_reply(first.reply,inbox,"+NXT {\"batch\":1,\"expires\":100000000,\"idle_heartbeat\":60000000}")`。参考/修复后候选ACK/删除seq1后status400/description `Bad Request - heartbeat value too large`/空payload/无reply，不交jobs.two：messages1/bytes34/first2/last2、delivered1/1/floor1/1/ackpending0/num_pending1/num_waiting0。修复前v0.346交付jobs.two=second-job（有ack reply/无status），delivered2/2/ackpending1/num_pending0。修复后1 event PASS，S280–S282定向3/3。
- **验证与边界**：现有单测新增9个heartbeat边界向量（相等允许、1ns超界拒绝、无expires、负值、i64 wrapping、null），库单元总数保持38；Rust **352**（unit38、ref245）、参考差分 **245/651**（raw2 + official async-nats 243，S40–S282）。真实差分仅正整数拒绝；priority groups/其他组合与P0仍缺，**1.0未达到**。

### 里程碑（S281，+NXT batch2 no_wait部分交付后404且不留waiter，无生产代码改动）

- **目标**：验证`no_wait:true`且batch未满足时，已有消息先交付，剩余槽位立即404终止而不挂waiter。
- **官方async-nats两阶段**：Memory WorkQueue JOBS/W1发布first-job与second-job，fetch第一条后raw`publish_with_reply(first.reply,inbox,"+NXT {\"batch\":2,\"no_wait\":true}")`。ACK/删除seq1后inbox依次收到jobs.two/second-job（有ack reply/无status）与status404/description No Messages/空payload/无reply/无pending headers；messages1/bytes34/first2/last2、delivered2/2/floor1/1/ackpending1/num_pending0/num_waiting0；raw ACK后messages0/bytes0/first3/last2、delivered2/2/floor2/2/ackpending0/num_pending0/waiting0。2 events PASS。
- **结论与边界**：候选现有`immediate_no_wait`/交付逻辑已匹配，**无src改动**。Rust **351**（unit38、ref244）、参考差分 **244/650**（raw2 + official async-nats 242，S40–S281）。仅batch2/no_wait有一条可交付；无空队列、batch1/更大batch、与expires/心跳/max_bytes组合、取消/重连、多waiter公平等，**1.0未达到**。

### 里程碑（S280，+NXT部分batch的idle heartbeat计数器重置与到期，无生产代码改动）

- **目标**：验证请求同时带`idle_heartbeat`与`expires`时，首条交付前心跳报告已ACK后last counters，部分交付后下一次心跳更新为新的last counters且无pending头，到期408仍仅报剩余槽位。
- **官方async-nats四阶段**：Memory WorkQueue JOBS/W1只发布first-job，fetch后raw`publish_with_reply(first.reply,inbox,"+NXT {\"batch\":2,\"expires\":1000000000,\"idle_heartbeat\":300000000}")`。首个心跳status100/description Idle Heartbeat/空payload/无reply、`Nats-Last-Consumer:1`/`Nats-Last-Stream:1`无pending头；发布second-job交付后messages1/bytes34/first2/last2、delivered2/2/ackpending1/num_waiting1；下一心跳last counters2/2无pending头，状态保持待ACK；跳过额外周期心跳直到status408/description Request Timeout/空payload/无reply、`Nats-Pending-Messages:1`/`Nats-Pending-Bytes:0`无last头，waiting0、messages1/bytes34/ackpending1保留；raw ACK后messages0/bytes0/first3/last2、delivered2/2/floor2/2/ackpending0/num_pending0/waiting0。4 events PASS。
- **结论与边界**：候选`js_send_pull_waiters_heartbeats`/`js_service_pull_waiters`重置next_heartbeat与`js_expire_pull_waiters`已匹配，**无src改动**。测试草稿曾把随机inbox subject纳入归一化、并误将周期中额外心跳当408，已改为只对普通投递归一化subject并循环跳过额外100直到实际408，非生产缺陷。Rust **350**（unit38、ref243）、参考差分 **243/648**（raw2 + official async-nats 241，S40–S280）。仅batch2/300ms heartbeat/1s expires路径；无精确timer相位、no_wait/max_bytes、取消/断连/多waiter公平等，**1.0未达到**。

### 里程碑（S279，+NXT部分batch等待超时与未ACK交付保留，无生产代码改动）

- **目标**：验证`expires`覆盖整个请求，部分交付后剩槽位仍按原到期时间超时；408带pending计数，不误删已交付未ACK的pending记录。
- **官方async-nats四阶段**：Memory WorkQueue JOBS/W1只发布first-job，fetch后raw`publish_with_reply(first.reply,inbox,"+NXT {\"batch\":2,\"expires\":500000000}")`。80ms无提前回复，messages0/bytes0/first2/last1、delivered1/1/floor1/1/ackpending0/num_pending0/num_waiting1；发布second-job后inbox交付（有ack reply/无status），messages1/bytes34/first2/last2、delivered2/2、ackpending1、num_waiting1；到期inbox收到status408/description Request Timeout/空payload/无reply及`Nats-Pending-Messages:1`/`Nats-Pending-Bytes:0`，messages1/bytes34还保留已交付未ACK，delivered2/2、ackpending1、num_waiting0；对该条raw `+ACK`后messages0/bytes0/first3/last2、delivered2/2/floor2/2/ackpending0/num_pending0/waiting0。4 events PASS。
- **结论与边界**：候选现有`js_expire_pull_waiters`/等待余量保留已匹配，**无src改动**。Rust **349**（unit38、ref242）、参考差分 **242/644**（raw2 + official async-nats 240，S40–S279）。仅batch2/500ms/到期前收到1条；无心跳/no_wait/max_bytes/取消/断连/多waiter公平等，**1.0未达到**。

### 里程碑（S278，+NXT 2部分batch等待余量/再次唤醒，无生产代码改动）

- **目标**：S277只覆盖默认batch1；本轮验证同一等待请求需两条消息、分两次发布时等待余量保留并再次交付。
- **官方async-nats四阶段**：Memory WorkQueue JOBS/W1只发布first-job，fetch后raw`publish_with_reply(first.reply,inbox,"+NXT 2")`。等待100ms无提前回复，messages0/bytes0/first2/last1、delivered1/1/floor1/1/ackpending0/num_pending0/num_waiting1；发布second-job后inbox收到它（有ack reply/无status），messages1/bytes34/first2/last2、delivered2/2、ackpending1、num_waiting1；发布third-job后收到第二条、batch完成，messages2/bytes69/first2/last3、delivered3/3、ackpending2、waiting0；分别raw `+ACK`后messages0/bytes0/first4/last3、delivered3/3/floor3/3/ackpending0/num_pending0/waiting0。4 events PASS。
- **结论与边界**：候选现有`js_service_pull_waiters`扣减/保留remaining及再次唤醒已匹配，**无src改动**。首次定向reference/candidate快照已一致，仅测试作者对累计bytes预期68错误（双方69），纠正断言后通过，非生产缺陷。Rust **348**（unit38、ref241）、参考差分 **241/640**（raw2 + official async-nats 239，S40–S278）。仅该部分batch2路径；expires/心跳/no_wait/max_bytes/超时/取消/多waiter公平等未覆盖，**1.0未达到**。

### 里程碑（S277，+NXT长轮询等待/交付/ACK验证，无生产代码改动）

- **目标**：此前`+NXT`仅在已有下一条时验证立即交付/回复；本轮验证无消息时的等待注册、新消息唤醒交付、ACK退休与waiting计数。
- **官方async-nats三阶段**：Memory WorkQueue JOBS/W1只发布first-job，fetch第一条后官方`publish_with_reply(first.reply,inbox,"+NXT")`。等待100ms无提前回复，messages0/bytes0/first2/last1、delivered1/1/floor1/1/ackpending0/num_pending0/num_waiting1；publish second-job唤醒交付至inbox（有ack reply/无status），messages1/bytes34/first2/last2、delivered2/2、ackpending1、waiting0；raw `+ACK`后messages0/bytes0/first3/last2、delivered2/2/floor2/2/ackpending0/num_pending0/waiting0。参考/候选一致，3 events PASS。
- **结论与边界**：候选现有实现已匹配，**无src改动，不宣称修复既有生产差异**。Rust **347**（unit38、ref240）、参考差分 **240/636**（raw2 + official async-nats 238，S40–S277）。仅默认batch1，无expires/idle_heartbeat/no_wait/max_bytes/部分batch余量/超时/取消/断连/多waiter公平/priority groups；多个P0与后置门禁不变，**1.0未达到**。

### 里程碑（S276，常见JSON语法错误Go描述）

- **上游依据**：Go `encoding/json`按坏字符/上下文返回具体语法错误（缺值、尾逗号、非字符串key、缺冒号/逗号、top-level尾随、numeric literal等），`processNextMsgRequest`包装400；v0.340除EOF外仅返回通用invalid JSON。
- **修复**：`js_json_error_byte`依据serde error行列定位原始payload坏字节；`js_go_invalid_character`生成Go引号字符；`js_go_json_syntax_error_detail`映射8类常见serde消息到Go描述，EOF保留；仅对`}`处trailing comma/invalid number做上下文限定，未识别回退通用invalid JSON。
- **先失败后修复**：Memory WorkQueue JOBS/W1两条，fetch第一条后官方`publish_with_reply(first.reply,inbox,"+NXT {\"batch\":}")`。参考描述 `Bad Request - invalid character '}' looking for beginning of value`，v0.340候选`Bad Request - invalid JSON`；修复后一致，status400/空payload/无reply，不交jobs.two，messages1/bytes34/first2/last2、delivered1/1/floor1/1/ackpending0/num_pending1，1 event PASS；S270–S276定向7/7。
- **验证与边界**：单测扩9语法向量并对照Go `**T`探针；Rust **346**（unit38、ref239）、参考差分 **239/633**（raw2 + official async-nats 237，S40–S276）。真实差分仅缺值遇`}`一类，其余8类仅单测；嵌套/转义/Unicode/非法字面量等未识别类可能仍generic；重复键、负数/零batch、等待/错误、路由/File/TTL/集群未覆盖；**1.0未达到**。

### 里程碑（S275，Go数值类型错误原文词法）

- **上游依据**：Go `encoding/json.UnmarshalTypeError.Value` 对数字保留输入原文；`{"batch":1e3}`错误含`number 1e3`，`2.50`保留尾零。候选v0.339虽按输入校验但值经serde_json::Value Display规范化为1000.0/2.5。
- **修复**：启用serde_json `raw_value` feature；`JsOrderedJsonObject`保存`Box<RawValue>`，有序校验解析副本判类型、非法整数number使用原始`raw.get().trim()`构造Go文本。现有Value回退仅合成合法值/非对象路径，合法数字不触发错误。
- **先失败后修复**：Memory WorkQueue JOBS/W1两条，fetch第一条后官方`publish_with_reply(first.reply,inbox,"+NXT {\"batch\":1e3}")`。参考描述 `Bad Request - json: cannot unmarshal number 1e3 into Go struct field .batch of type int`，候选v0.339描述`number 1000.0`；修复后一致，status400/空payload/无reply，不交jobs.two，messages1/bytes34/first2/last2、delivered1/1/floor1/1/ackpending0/num_pending1，1 event PASS；S270–S275定向6/6。
- **验证与边界**：有序单测添加`1e3`、`2.50`、`1E+2`原文向量并与Go `**T`探针对照；Rust **345**（unit38、ref238）、参考差分 **238/632**（raw2 + official async-nats 236，S40–S275）；Cargo.lock无新增包。差分仅1e3 batch；重复键、负数/零batch后续、非EOF语法文案、等待/错误组合、路由/File/TTL/集群未覆盖；**1.0未达到**。

### 里程碑（S274，Go类型错误真实文本与输入顺序）

- **上游依据再核对**：`nextReqFromMsg` 的 `cr` 已是 `*JSApiConsumerGetNextRequest`，却调用 `json.Unmarshal(req, &cr)`（`**`）；Go错误字段名实际为空结构体部分：`... Go struct field .no_wait of type bool`；首错按JSON输入顺序。v0.338.0的文本前缀/结构顺序假设不准确，已作为勘误记录。
- **修复**：`JsOrderedJsonObject` 通过 `MapAccess` 保存键值顺序，`js_pull_request_ordered_type_error` 逐输入字段返回首个类型错误；低级错误文本统一 `Go struct field .<field>`；Value回退校验也改为无结构体名。共享pull/+NXT继续先push/syntax/EOF，再类型/顺序校验；`+NXT`先ACK/retention。
- **先失败后修复**：Memory WorkQueue JOBS/W1两条，fetch第一条后官方Client `publish_with_reply(first.reply,inbox,"+NXT {\"no_wait\":\"yes\",\"batch\":\"x\"}")`。参考错误描述为 `Bad Request - json: cannot unmarshal string into Go struct field .no_wait of type bool`；v0.338候选返回的是带前缀的batch错误。修复后与参考一致，status400/空payload/无reply，不交付jobs.two，messages1/bytes34/first2/last2、delivered1/1/floor1/1/ackpending0/num_pending1，1 event PASS；S270–S274定向5/5。
- **验证与边界**：单测15错误期望改为无结构体名并加2顺序向量；Rust **344**（unit38、ref237）、参考差分 **237/631**（raw2 + official async-nats 235，S40–S274）。差分覆盖两字段输入顺序与真实description；其他字段单测/Go `**T`探针对照；重复键/科学计数原文/负数零batch后续/非EOF文案/等待错误/路由/File/TTL/集群未覆盖；**1.0未达到**。

### 里程碑（S273，pull JSON字段类型错误返回400）

- **上游依据**：`JSApiConsumerGetNextRequest` 字段类型为 `expires/idle_heartbeat time.Duration(int64)`、`batch/max_bytes/priority int`、`no_wait bool`、`group/id string`、`min_pending/min_ack_pending int64`；`json.Unmarshal` 对类型/溢出错误返回精确文本，`processNextMsgRequest`包装400且不交付。
- **修复**：新增 `js_pull_request_json_type_error` 等helper校验Value字段；整数接受null/i64，错误number含原文、其他kind不含原文；bool/string只接受各自类型/null；错误发 `NATS/1.0 400 Bad Request - json: ...\r\n\r\n` 并返回不交付，共享pull/+NXT。
- **先失败后修复**：Memory WorkQueue JOBS/W1两条，fetch第一条后官方Client `publish_with_reply(first.reply,inbox,"+NXT {\"batch\":\"two\"}")`。参考真实wire错误文本 `json: cannot unmarshal string into Go struct field .batch of type int`；v0.338.0候选先ACK/删除seq1后回复status400/空payload/无reply但不交付jobs.two，其实际描述错误地带`JSApiConsumerGetNextRequest.`前缀（v0.339.0已纠正）；messages1/bytes34/first2/last2、delivered1/1/floor1/1/ackpending0/num_pending1。修复前候选交付`jobs.two`，delivered2/2/ackpending1。1 event PASS，S270–S273定向4/4。
- **验证与边界**：新增单测8合法/15非法向量；Rust **343**（unit38、ref236）、参考差分 **236/630**（raw2 + official async-nats 234，S40–S273）。仅batch字符串差分；其他字段由Go探针/单测对照；多错误字段输入顺序/重复键/科学计数原文、负数/零batch后续、非EOF语法错误文案、等待/错误组合、路由、File/TTL/集群未覆盖；**1.0未达到**。**勘误（v0.339.0 S274）**：本版实际wire描述带`JSApiConsumerGetNextRequest`前缀且多错按结构顺序，与真实Go不符；v0.339.0已修正为无结构体名并按输入顺序。

### 里程碑（S272，非法/截断 JSON pull 请求返回400）

- **上游依据**：`nextReqFromMsg` trim后首字节`{`走`json.Unmarshal`，语法/EOF错误返回err；`processNextMsgRequest` 发 `NATS/1.0 400 Bad Request - <err>` 给reply，不交付/不入waiting。`+NXT`先ACK再传剩余参数。
- **修复**：`js_consumer_next` 共享JSON分支解码失败即发送400并返回不再回退空对象；serde EOF映射Go文本 `unexpected end of JSON input`，非EOF暂用通用invalid JSON。
- **先失败后修复**：Memory WorkQueue JOBS/W1，jobs.one=first-job、jobs.two=second-job，fetch第一条后官方Client `publish_with_reply(first.reply,inbox,"+NXT {")`。参考/修复后候选ACK并删除seq1，再返回status400/空payload/无reply且不交付jobs.two；messages1/bytes34/first2/last2，delivered1/1/floor1/1/ackpending0/num_pending1。修复前候选回退默认batch1并向inbox交付`jobs.two=second-job`（有ack reply），delivered2/2/ackpending1/num_pending0。1 event PASS；S270–S272定向3/3。
- **验证与边界**：Rust **341**、参考差分 **235/629**（raw2 + official async-nats 233，S40–S272）。仅EOF精确文案；非EOF语法错误文案未逐字对齐、合法JSON字段类型不匹配未修（如batch字符串应400）、其他malformed/expires/no_wait/heartbeat/路由/File/TTL/集群未覆盖；**1.0未达到**。

### 里程碑（S271，普通 MSG.NEXT 对 push 的 409）

- **上游依据**：`processNextMsgRequest` 在batch参数解析/交付/等待之前先判断 `o.isPushMode()`，对push发 `409 Consumer is push based`。普通 `$JS.API.CONSUMER.MSG.NEXT.*` 与 `+NXT` 余下字节都进入该逻辑。
- **修复**：在共享 `js_consumer_next` 入口、解析payload前检查目标consumer的 `deliver_subject`；为push时向reply发送精确409并返回 `(None,0,0,false)`，不入waiting/不交付。移除 `js_ack` 中S270重复的+NXT特判，S270路径经共享guard继续通过。
- **先失败后修复**：Memory `ORDERS` Limits/durable push `P1` 无delivery订阅，两条hello/world!!未推送；官方Client `publish_with_reply("$JS.API.CONSUMER.MSG.NEXT.ORDERS.P1",reply_inbox,"1")`。参考/修复后候选inbox status409/空payload/无reply，stream messages2/bytes64/first1/last2，consumer delivered0/0/floor0/0/ackpending0/num_pending2/num_waiting0/redelivered0/push_boundfalse。修复前候选经pull把`orders.new=hello`交付inbox，有ack reply，delivered1/1/ackpending1/num_pending1。修复后1 normalized event PASS。
- **验证与边界**：Rust **340**、参考差分 **234/628**（raw2 + official async-nats 232，S40–S271）；S260–S269定向10/10、S270回归1/1、S2711/1、S44回归2/2。仅Memory Limits单durable push无delivery interest、两条未推送、本地数字`1`请求；malformed/其他batch在push上的409优先级未差分，路由、delivery interest并发、File/TTL/流控/集群未覆盖；**1.0未达到**。

### 里程碑（S270，push consumer +NXT 返回 409）

- **上游依据**：`consumer.go::processAck` 对 `+NXT` 先 `processAckMsg`，再 `processNextMsgRequest`；后者首步 `if o.isPushMode() || o.waiting == nil { sendErr(409,"Consumer is push based"); return }`，即 ACK 已生效、不加入 pull waiting，向请求 reply 发送 `NATS/1.0 409 Consumer is push based`。
- **修复**：`js_ack` 的 `+NXT` 路径在 ACK/retention 后检查目标 consumer 是否配置 `deliver_subject`；若为 push 且 reply 非空，调用 `publish_internal_reply(reply,None,Some("NATS/1.0 409 Consumer is push based\r\n\r\n"),b"")` 并提前返回，不调用 `js_consumer_next`。
- **先失败后修复**：Memory `ORDERS` Limits/durable push `P1`，两条 `hello`/`world!!` 经 typed push `messages()` 收到后，官方 Client `publish_with_reply(first.reply,reply_inbox,"+NXT")`。参考/修复后候选 inbox 收到 status409/空payload/无reply，stream仍messages2/bytes64/first1/last2，consumer delivered2/2、ack_floor1/1、ackpending1、num_pending0、num_waiting0、redelivered0、push_bound=true。修复前候选 inbox 无回应且 num_waiting=1。修复后1 normalized event PASS。
- **验证与边界**：Rust **339**、参考差分 **233/627**（raw2 + official async-nats 231，S40–S270）；S260–S269定向10/10、S270单独1/1、S44回归2/2。仅Memory Limits单durable push、两条已推送、无参数+NXT、本地reply inbox和状态投影；不覆盖普通MSG.NEXT对push的409、+NXT带参数的push错误优先级差分、无reply、TERM/NAK组合、waiting/心跳、File/TTL/流控/集群；**1.0未达到**。

### 里程碑（S269，pull 纯数字 batch 请求）

- **上游依据**：`server/consumer.go::nextReqFromMsg` 先 trim；空请求 batch1；首字节 `{` 按 JSON，非 JSON 用 `strconv.Atoi` 成功则取该 batch，其他默认1。`+NXT` 余下字节经 `processNextMsgRequest` 使用同一解析器。
- **修复**：`js_consumer_next` 不再对任意 payload 先试 JSON；trim 后以 `{` 开头走 JSON，否则尝试 `i64` 并写 `{"batch": n}`，其余默认对象。普通 `MSG.NEXT` 与 `+NXT` 共用。
- **先失败后修复**：Memory WorkQueue `JOBS`/`W1` 四条，fetch第一条后官方 Client `publish_with_reply(first.reply, inbox, "+NXT 2")`；参考退休/删除 seq1，向 inbox 交付 jobs.two 与 jobs.three 两条（delivered1/stream_seq2/consumer_seq2、delivered1/stream_seq3/consumer_seq3），messages3/bytes104/first2/last4、delivered3/3/floor1/1/ackpending2/num_pending1、无空ACK；候选修复前只交付 jobs.two（deliveries1、delivered2/2、ackpending1、num_pending2）。修复后一致，随后 ACK 两条得 messages1/bytes35/first4/last4/floor3/3/ackpending0/num_pending1，2 events PASS。
- **验证与边界**：Rust **338**、参考差分 **232/626**（raw2 + official async-nats 230，S40–S269）；S260–S269 定向10/10、S44回归2/2。仅正整数无空白 `+NXT 2` 与默认1回归；0/负数/溢出/非法JSON/其他非数字、等待不足一批/超时/心跳/no_wait/max_bytes、max_request、push409、路由、File/TTL/流控/集群未覆盖；**1.0未达到**。

### 里程碑（S268，+NXT ACK-and-next）

- **上游依据**：`server/consumer.go::processAck` 的 `bytes.HasPrefix(msg, AckNext)` 分支先 `processAckMsg` 退休 pending，再 `processNextMsgRequest(reply, msg[len("+NXT"):], rci)`，并设 `skipAckReply=true`；`processNextMsgRequest` 将 reply inbox 作为新 pull 等待请求的投递目标，空参数默认 batch1。
- **修复**：`js_ack_inner` 将 `+NXT` 前缀视为 ACK 路径以退休 pending；`js_ack` 在 retention 删除后用 `js_consumer_next(state, stream, consumer, Some(reply), args, true)` 处理余下请求并提前返回，不向 reply 发送普通空 ACK。
- **先失败后修复**：Memory WorkQueue `JOBS`/`W1` 预置三条，先 fetch `jobs.one`，官方 Client `publish_with_reply(first.reply, inbox, "+NXT")`。参考删除 seq1 并向 inbox 交付 `jobs.two=second-job`（delivered1/stream_seq2/consumer_seq2），messages2/bytes69/first2、consumer delivered2/2/floor1/1/ackpending1/num_pending1、无空 ACK；候选修复前未删 seq1、messages3/bytes102/delivered1/1/floor0/0，inbox 只收到空 ACK。修复后完全一致；再 ACK 第二条得 messages1/bytes35/first3、floor2/2；普通 fetch 第三条并 ACK 得 messages0/bytes0/first4/last3、delivered3/3/floor3/3/pending0，3 normalized events PASS。
- **验证与边界**：Rust **337**、参考差分 **231/624**（raw2 + official async-nats 229，S40–S268）；S260–S268 定向9/9、S44回归2/2。仅覆盖无参数 `+NXT` 默认 batch1、下一条已存在、本地 inbox、Memory 单 durable pull；未覆盖带 batch/JSON、当前无消息时等待/超时/心跳、max_request/非法请求错误、push consumer 409、`_R_` 路由、无 reply、File/TTL/流控/集群；**1.0 未达到**。

### 里程碑（S267，-NAK 文本延迟按 Go duration 调度）

- **上游依据**：`server/consumer.go::processNak` 对 `-NAK` 后参数：`{` 开头按 `ConsumerNakOptions.Delay` JSON，其余用 `time.ParseDuration`；合法延迟写 `pending.Timestamp = now - AckWait + delay` 并重置 pending timer，非法参数退回普通立即 NAK。候选只解析 JSON，`-NAK 600ms` 被当成立即重投。
- **修复**：新增 `js_parse_go_duration` 精确移植 `time.ParseDuration` 的符号、整数/小数累计、单位表、组合及溢出规则；NAK 对文本参数采用解析结果，JSON delay 按 `i64` 纳秒读取。合法正延迟写未来 `redeliver_at`；非正/非法延迟立即重投。
- **先失败后修复**：Memory WorkQueue `JOBS`/`W1` 发布一条并 fetch，官方 Client 向 reply 发 `-NAK 600ms`；180ms early fetch 参考无重投、候选修复前立即收到重投 delivered2/consumer_seq2。修复后参考/候选 early 保持 delivered1/pending1/messages1/bytes39；800ms 后收到重投 delivered2/consumer_seq2，ACK 后 messages0/bytes0/first2/last1、floor2/1、pending0，2 normalized events PASS。
- **验证与边界**：Go duration 解析器单测19合法/11非法向量；Rust **336**、参考差分 **230/621**（raw2 + official async-nats 228，S40–S267）。差分仅限 Memory 单 consumer 合法 `-NAK 600ms`；非法/负数/溢出回收行为只有解析器单测，push/JSON/`+NXT`/advisory/File/TTL/集群未测；**1.0 未达到**。

### 里程碑（S266，+OK 与带原因 +TERM 退休 pending）

- **上游依据**：`server/consumer.go` `AckAck="+ACK"`、`AckOK="+OK"`、`AckTerm="+TERM"`；`processAck` 对空/`+ACK`/`+OK` 调 `processAckMsg`，对任意 `+TERM` 前缀调 `processTerm`（余下为 reason）。被接受后退休 pending 并经 `mset.ackMsg` 删除 WorkQueue 消息。
- **先失败后修复**：Memory `JOBS`/`W1` 发布两条并 fetch 两条，官方 Client 向第一条 reply 发 `+OK`，向第二条 reply 发 `+TERM worker finished with current job`。参考在两次终结后分别删除 seq1、seq2，候选修复前两次都无变化（messages2/bytes76/ack_floor0/0）。`js_ack_inner` 现识别 `+OK` 与 `+TERM` 前缀，沿用 S265 的已投递 pending 门控。
- **验证与边界**：S266 2 normalized events，参考/修复后候选一致：`+OK` 后 messages1/bytes38/first2/ack_floor1/1/ackpending1；带原因 TERM 后 messages0/bytes0/first3/last2/ack_floor2/2/ackpending0。Rust **334**、参考差分 **229/619**（raw2 + official async-nats 227，S40–S266）。不覆盖 `+NXT`、`-NAK <duration>` 文本/非法延迟、TERM advisory 发布、多 consumer/File/TTL/集群；**1.0 未达到**。

### 里程碑（S265，未投递 ACK/TERM 不删除 WorkQueue 消息）

- **上游依据**：`server/consumer.go` `processAckMsgLocked` 在 `sseq >= o.sseq && !o.cfg.FlowControl` 时先拒绝 ACK；`processTermLocked` 复用同一入口后再发 advisory。只有被接受的路径才进入 `stream.go` `mset.ackMsg` → `noInterest` 的 WorkQueue 删除。
- **先失败后修复**：official async-nats 0.53.0 Memory WorkQueue `JOBS`/`W1` 发布两条后不 fetch，经官方 Client 向匹配格式 ACK subject 发布空 ACK 与 `+TERM`；参考保留 messages2/bytes76/delivered0，候选修复前误删 messages0/bytes0/first_seq3。`js_ack_inner` 现在返回是否实际终结了已投递 pending，`js_ack` 仅在该结果为 true 时执行 retention 删除。
- **验证与边界**：S265 3 normalized events，参考/修复后候选一致，随后 fetch 两条并 ACK 得 delivered2/2、floor2/2、ack_pending0；Rust **333**、参考差分 **228/617**（raw2 + official async-nats 226，S40–S265）。仅 Memory 单 durable explicit pull、两条未投递消息；不覆盖 filter 不匹配 ACK、多 consumer `noInterest`/`preAcks`、重复/乱序/延迟 ACK、File/TTL/流控/集群；**1.0 未达到**。

### 里程碑（S230，active ephemeral push interest保留）

修复inactive维护对active ephemeral push误删：push consumer的deliver_subject存在客户端interest时跳过inactive过期删除。S230 official typed+HTTP `/jsz` File ORDERS named ephemeral push EP1 threshold1000ms，订阅收消息ACK后空闲1600ms：参考cons1/EP1存在/push_bound=true/ackpending0，候选修复前cons0/consumer-missing，修复后一致。无interest到期删除、queue/durable/default5s/restart timer未独立验证。Rust总298、参考差分193/568（S40–S230）；**1.0未达到**。

### v0.240.0 里程碑（S229，inactive pull等待pending AckWait宽限）

修复恢复后的File ephemeral pull consumer忽略pending AckWait而过早按阈值删除：pull consumer仅在inactive阈值已到且全部pending满足`now-delivered_at>=ack_wait+effective_threshold`时才允许删除。S229 official typed+HTTP /jsz验证E3(ack_wait500ms/inactive1000ms)fetch不ACK，重启1250ms参考consumers1候选修复前0修复后1，2950ms双方0且再重启不复现。随机抖动/多pending/backoff/exhausted/heartbeat/live activity重置仍未验证。Rust总297、参考差分192/567（S40–S229），**1.0未达到**。

### v0.239.0 里程碑（S228，File ephemeral inactive 删除持久化）

维护循环在inactive consumer被移除时持久化File快照，不再让删除在二次重启后复活。official typed+HTTP /jsz验证named ephemeral pull E2（inactive1s）首次重启恢复、空闲3000ms consumers0、二次重启不存在；修复前候选二次重启复活。**未完成**：默认5s阈值、匿名命名、ephemeral push、activity/计时重置、timer/jitter、其余P0与1.0门禁；Rust总296、参考差分191/566（S40–S228）。

### v0.238.0 里程碑（S227，File ephemeral pull consumer 恢复）

File自定义JSON快照现在保存所有consumer config/state/pending；official typed named ephemeral pull E1（durable_name None、inactive_threshold30s）经stop/restart恢复config/state并ACK到floor1/1/pending0；修复前候选consumer-missing。S219/S220回归通过。**未完成**：默认inactive阈值、重启后过期计时、匿名命名、ephemeral push重绑、二次重启、waiting/heartbeat/rate及完整File/P0；1.0门禁不变。Rust总295、参考差分190/565（S40–S227）。

### v0.237.0 里程碑（S226，File 后台 max_age 到期）

新增维护循环后台到期：js_expire_streams_background每tick调用各stream js_expire_stream，消息过期则tick末persist。official typed+HTTP /jsz验证1400ms内不调用JetStream API后max_age1000ms消息被清空、pending终结、floor推进；修复前候选仍保留过期消息/pending。S224/S225回归通过。**未完成**：多消息/部分过期、组合限制、到期后立即重启、精确timer相位、内存stream后台TTL专项与其余P0；1.0门禁不变。Rust总294、参考差分189/564（S40–S226）。

### v0.236.0 里程碑（S225，File max_age 到期终结 pending 重启路径）

新增official typed验证S224时间恢复与S219 pending恢复的交互：File max_age2000ms、durable pull C5交付ttl-pending不ACK，stop/restart后state不变；原始max_age到期后stream messages0/bytes0/first_seq2/last_seq1，consumer ack_floor1/1/ackpending0/pending0/redelivered0。本轮无src改动；**多pending/部分过期、无API后台timer、组合限制、到期后再重启仍未验证；1.0未达到**。Rust总293、参考差分188/563（S40–S225）。

### v0.235.0 里程碑（S224，File max_age 原始时间恢复）

File消息恢复不再把published_at重置为now，而是按snapshot RFC3339 time与age回推；max_age按原发布时刻到期。official typed验证max_age3000ms跨停止重启最终messages0/bytes0/first_seq2/last_seq1；修复前候选messages1/bytes47/first_seq1。S223 dedup回归通过。**未完成**：多消息/部分过期/批量淘汰、恢复时已过期清理、TTL与consumer pending/rollup/schedules、精确timer相位、其余P0与1.0门禁不变。Rust总292、参考差分187/562（S40–S224）。

### v0.234.0 里程碑（S223，File dedup ID 恢复）

File stream恢复后从存活消息的raw headers与RFC3339时间按duplicate_window重建dedup；official typed验证重启后duplicate ID返回原seq1/duplicate=true且不存second、新ID seq2，messages/bytes与参考一致。修复前候选dedup为空导致重复被存seq2。**未完成**：窗口到期/ID重用、删除/purge重建、同ID覆盖、max_msgs/rollup组合、完整File/fsync/async flush/复制集群；其余P0与1.0门禁不变。Rust总291、参考差分186/561（S40–S223）。

### v0.233.0 里程碑（S222，ack_wait 到期跨重启官方证据）

新增official typed差分验证S219持久化的delivered_at：File durable pull C4 ack_wait2000ms fetch不ACK后停止重启，恢复pending并在到期时重投one，delivery2、delivered2/1、num_redelivered1，最终ACK floor2/1/pending0。本轮无src改动；**仅单个pending路径，不证明多次NAK/max_deliver组合、多pending交错、downtime>ack_wait、push timer、精确墙钟舍入；仍不是上游File parity、未达到1.0**。Rust总290、参考差分185/560（S40–S222）；门禁不启动。

### v0.232.0 里程碑（S221，delayed NAK 重启到期官方证据）

新增official typed差分验证S219持久化的pending redeliver_at：File durable pull C3 delayed NAK2s后停止重启，恢复pending并在到期时重投one，delivery2、delivered3/2、num_redelivered1，最终ACK floor3/2/pending0。本轮无src改动；**仅delayed NAK路径，不证明普通ack_wait跨重启相位、多次NAK、push timer等；仍不是上游File parity、未达到1.0**。Rust总289、参考差分184/559（S40–S221）；门禁不启动。

### v0.231.0 里程碑（S220，File durable push consumer 恢复）

File storage自定义JSON快照现为durable pull与push consumer保存config/delivered/ack_floor/pending及投递时间；durable push重启后push_bound=false，重新订阅deliver_subject时重新绑定并继续交付。S220两次停止重启验证C2恢复、post-restart新消息接收、ACK后floor3/pending0和第二次重启保持。**仍不是上游File parity**：ephemeral、dedup、waiting/heartbeat、ack_wait/redelivery timer、rate reservation不恢复；自定义格式/无fsync、async flush、完整File业务语义、复制集群未完成。Rust总288、参考差分183/558（S40–S220）；仍**未达到1.0**，门禁不启动。

### v0.230.0 里程碑（S219，File durable pull consumer 恢复）

File storage自定义JSON快照现在为durable pull consumer保存config/delivered/ack_floor/pending与绝对投递时间，启动accept前恢复；ACK后也把变化写盘。S219两次停止重启验证C1的delivered2/floor1/pending1恢复及ACK后floor3/pending0保持。**仍不是上游File parity**：ephemeral/push consumer、dedup、waiting/heartbeat、redelivery timer、rate reservation不恢复；自定义格式/无fsync/崩溃一致性、async flush、完整File业务语义、复制集群未完成。Rust总287、参考差分182/557（S40–S219）；仍**未达到1.0**，门禁不启动。

### v0.229.0 里程碑（S218，File 字节计费）

File storage 的 `state.bytes` 与 `max_bytes` 判断改用上游 `fileStoreMsgSizeRaw` 的磁盘记录大小，并覆盖 old 驱逐、discard=new 拒绝、`/jsz` total bytes 与重启后字节保持。**仍不是上游 filestore parity**：自定义JSON格式、无fsync/崩溃一致性、consumers/pending/dedup/定时状态不持久化、async flush、完整File业务语义、复制集群未完成。Rust总286、参考差分181/556（S40–S218）；仍**未达到1.0**，门禁不启动。

### v0.228.0 里程碑（S217，现实边界，S218已对齐其中的state.bytes差异）

File storage不再是彻底拒绝的memory-only入口：实现单节点自定义JSON快照的File config/messages/sequence持久化并官方typed停止重启差分通过。S218随后对齐File state.bytes计费。**距离上游filestore 1:1仍远**：自定义格式/无fsync崩溃保证、consumers/pending/dedup不持久化、async flush和完整File业务语义均未完成。Rust总285、参考差分180/555（S40–S217）；仍**未达到1.0**，门禁不启动。

## 阶段 A：完成当前 rate_limit 语义（第一优先）

1. 已覆盖：新交付 pacing、NAK/ack_wait 重投、降速旧速率结算、清零保留等待、升速保留等待、0→非0 burst、stream max_msg_size 仅变保留旧 burst、rate 更新重算 burst、超 burst 负 debt、等待期间 rate/burst 更新、五条连续消息。
2. 已覆盖（v0.162.0）：等待中的新交付 reservation 遇到 NAK 不抢占（S147）；等待中的 ACK 不取消/提前释放 reservation（S148）；已预留高序号重投优先于后到的低序号 NAK 重投（S149）。
3. 已覆盖（v0.163.0）：正在等待 reservation 的已选 redelivery，其原 pending 被 ACK 删除后仍在旧等待到期时投递 dseq2；重建 consumer pending 但保持 store pending/ack_floor 的差异（S150）。
4. 已覆盖（v0.164.0）：STREAM.MSG.DELETE 删除已选重投的存储副本后仍按旧 reservation 交付并重建 consumer-only pending（S151）；删除已选新交付的存储副本后仍交付，正常pending/floor2/2，stream first_seq/last_seq/num_deleted/bytes正确（S152）。等待中 TERM/WPI、删除其它consumer pending、TTL/max_msgs等其它驱逐路径尚未覆盖。
5. 已覆盖（v0.165.0）：全量 STREAM.PURGE（无filter/seq/keep）在push R23已有pending时清除pending、写ack_last_active，将ack_floor推进到delivered1/new_first-1=1，stream first_seq2/last_seq1（S153）。过滤/seq/keep复杂purge、TTL/max_msgs/max_bytes等驱逐路径、等待中TERM/WPI、多consumer共享stream尚未覆盖。
6. 已覆盖（v0.166.0）：filtered purge wider消费者仅终结被删pending、保留存活pending并推进floor（S154）；精确filter无剩余匹配时 start=slseq+1、写回delivered.stream_seq2/floor stream2（S155）。通配filter、多filter混合、seq/keep、isWider缺失pending等仍未有官方差分。
7. 已覆盖（v0.167.0）：max_msgs=1旧消息驱逐时按subject匹配consumer的pending终止，随后b幸存/ACK，最终floor2/2、pending0（S156）。同helper也用于TTL/max_bytes删除但尚未有独立官方差分；通配filter/多filter/seq/keep purge、is_wider缺失pending等仍未有官方证据。
8. 已覆盖（v0.168.0）：max_bytes=25旧驱逐独立的consumer终结证据；同时发现并修复`/jsz reserved_memory`未汇总memory stream的正max_bytes（S157）。ACCOUNT.INFO/file reserved_storage未单独验证；TTL随后由v0.169.0 S158独立覆盖。
9. 已覆盖（v0.169.0）：max_age=500ms过期驱逐pending的独立官方差分；R28 delivered1/1、floor1/1带last_active、pending0；stream zero/first_seq2/last_seq1（S158）。该轮仅加测试/文档，无服务端逻辑变化。其它TTL相位、续期/update、后台实时清理仍需覆盖。
10. 已覆盖（v0.170.0）：官方async-nats typed `query_account`解析ACCOUNT.INFO；max_bytes25 memory stream后reserved_memory25、streams1、requests total1/errors0，修复响应api.total/errors硬编码0（S159）。file reserved_storage、account info错误路径、tiers等未单独验证。
11. 已覆盖（v0.171.0）：max_msgs_per_subject=1同subject旧驱逐pending终结，ACK幸存a2后floor2/2、pending0、bytes26/first_seq2/last_seq2（S160）；rollup删除路径接入同helper，随后由v0.172.0 S161独立验证。通配filter/多filter/seq/keep purge、file storage/restart、极低 bps调度、TERM/WPI等仍待。
12. 已覆盖（v0.172.0）：rollup `Nats-Rollup: sub`删除pending old1，R30 delivered2/2、floor2/2、pending0、stream bytes60/first_seq2/last_seq2（S161，无服务端改动）。rollup其它选项/all/keep尚未验证。
13. 已覆盖（v0.173.0）：4条pending a1,b1,a2,b2的filtered purge orders.a删除seq1/3保留seq2/4；R31 delivered4/4、floor1/1带last_active、ackpending2、stream bytes52/first_seq2/last_seq4/num_deleted1（S162，无代码变更）。通配purge subject、多filter混合、seq/keep仍待。
14. 已覆盖（v0.174.0）：实现Nats-Rollup all，清除全stream旧a/b pending、存/交付allnew，R32 delivered3/3、floor3/3带last_active、pending0，stream messages1/bytes60/first_seq3/last_seq3（S163）。非法值错误响应随后由v0.175.0 S164实现并验证；rollup keep仍未实现。
15. 已覆盖（v0.175.0）：非法Nats-Rollup bogus被拒绝为code500/err_code10111/description `rollup value invalid: "bogus"`，不存储；后续合法ok是唯一消息messages1/bytes26/first_seq1/last_seq1（S164）。`rollup not permitted`分支已实现但未单独验证；rollup keep仍未实现。
16. 已覆盖（v0.176.0）：allow_rollup=false时Nats-Rollup sub被拒绝为code500/err_code10111 `rollup not permitted`，bad不存，后续ok唯一messages1/bytes26/first_seq1/last_seq1（S165，无代码改动）。deny_purge=true分支未单独验证；rollup keep仍未实现。
17. 已覆盖（v0.177.0）：create_stream同时allow_rollup/deny_purge被拒绝为code500/err_code10052 `roll-ups require the purge permission`；随后合法rollup stream VALID可创建（S166）。stream UPDATE同冲突校验随后由v0.178.0 S167实现并验证；rollup keep仍未实现。
18. 已覆盖（v0.178.0）：update_stream尝试allow_rollup=true/deny_purge=true被拒绝为code500/err_code10052，旧配置保持allow_rollup=true/deny_purge=false（S167）。rollup keep与deny_purge发布分支仍未单独验证/实现。
19. 已覆盖（v0.179.0）：keep=1全流purge保留最新pending，3条pending删除seq1/2，R33 delivered3/3、floor2/2带last_active、ackpending1，stream messages1/bytes26/first_seq3/last_seq3（S168，无代码改动）。rollup keep、seq purge、通配purge subject、多filter混合仍待。
20. 已覆盖（v0.180.0）：sequence(10)越过末尾3清除全部旧pending并把下一publish推进到seq10；R34重投stream10、ACK后delivered4/10、floor4/10带last_active、pending0，stream messages1/bytes26/first_seq10/last_seq10（S169）。filtered seq purge、通配purge subject、多filter混合仍待。
21. 已覆盖（v0.181.0）：max_msgs_per_subject=1+discard=new+discard_new_per_subject=true时第二条orders.a被拒为503/10077 maximum messages per subject exceeded，a1(seq1)保留，b1(seq2)、messages2/bytes52/first_seq1/last_seq2/num_subjects2（S170）。rollup header+满per-subject豁免未单独验证。
22. 已覆盖（v0.182.0）：max_msgs=1/discard=new/allow_rollup=true且per-subject替换不适用时，合法Nats-Rollup sub仍被拒为503/10077 maximum messages exceeded，old1保留messages1/bytes28/first_seq1/last_seq1（S171）。discard=new+asl满的rollup成功替换、max_bytes替换细节未验证。
23. 已覆盖（v0.183.0）：max_msgs_per_subject=1/discard=new/discard_new_per_subject=true/allow_rollup=true时Nats-Rollup sub被接受为ack seq2并替换old1，最终messages1/bytes60/first_seq2/last_seq2/num_subjects1（S172，无代码改动）。max_bytes替换细节仍未验证。
24. 已覆盖（v0.184.0）：max_bytes=40/discard=new/max_msgs_per_subject=1下等大小第二orders.a替换为seq2、更大第三被拒为503/10077 maximum bytes exceeded；最终messages1/bytes28/first_seq2/last_seq2/reserved_memory40（S173）。max_bytes替换的pending终结/rollup组合仍未验证。
25. 已覆盖（v0.185.0）：max_bytes替换终结旧pending aaaa，R35收到bbbb(consumer2/stream2)并ACK后floor2/2带last_active、ackpending0、redelivered0、pending0；stream messages1/bytes28/first_seq2/last_seq2（S174，无代码改动）。max_bytes替换+rollup组合仍未验证。
26. 已覆盖（v0.186.0）：max_bytes=80/discard=new/max_msgs_per_subject=1/allow_rollup=true时plain旧记录60B被rollup header记录60B替换为seq2，总量120>80但asl且old>=new允许；最终messages1/bytes60/first_seq2/last_seq2/reserved_memory80（S175，无代码改动）。rollup记录更大old<new的拒绝同组合未单独验证。
27. 已覆盖（v0.187.0）：max_bytes=40/discard=new/max_msgs_per_subject=1/allow_rollup=true时rollup记录60B大于旧plain记录28B，被拒为503/10077 maximum bytes exceeded且old1保留messages1/bytes28/first_seq1/last_seq1（S176，无代码改动）。
28. 已覆盖（v0.188.0）：4条orders.* pending中filter orders.a sequence3只删seq1 a1；R36 delivered4/4、floor1/1带last_active、ackpending3，stream messages3/bytes78/first_seq2/last_seq4/num_subjects2（S177，无代码改动）。通配purge subject、多filter混合仍待。
29. 已覆盖（v0.189.0）：filter orders.*删除pending中seq1 orders.a与seq3 orders.b，保留seq2 events.x；R37 delivered3/3、floor1/1带last_active、ackpending1，stream messages1/bytes26/first_seq2/last_seq3/num_deleted1（S178，无代码改动）。多filter组合随后由v0.190.0 S179验证。
30. 已覆盖（v0.190.0）：多filter_subjects消费者R38在orders.* purge下清除orders两pending并保留events.x seq4；delivered consumer2/stream4、floor2/4带last_active、ackpending0，stream messages1/bytes26/first_seq4/last_seq4（S179，无代码改动）。
31. 已覆盖（v0.191.0）：多filter部分重叠R39（orders.a+events.*）在purge orders.*下wider清除seq1 orders.a pending、保留events.x/y；delivered consumer3/stream5、floor1/3带last_active、ackpending2，stream messages2/bytes52/first_seq4/last_seq5（S180，无代码改动）。
32. 已覆盖（v0.192.0）：max_msgs=1/max_msgs_per_subject=1/discard=new时orders.a a2被接受为seq2替换a1，orders.b b1被拒为503/10077 maximum messages exceeded；最终messages1/bytes26/first_seq2/last_seq2（S181，无代码改动）。
33. 已覆盖（v0.193.0）：同配置下R40旧a1 pending在a2=seq2替换时终结，收到a2并ACK后delivered2/2、floor2/2带last_active、ackpending0，stream messages1/bytes26/first_seq2/last_seq2（S182，无代码改动）。
34. 已覆盖（v0.194.0）：deny_purge=true时stream.purge()被拒为typed JetStream code500/err_code10110 `stream purge not permitted`，不修改stream；原a1保持messages1/bytes26/first_seq1/last_seq1，API total2/errors1（S183）。
35. 已覆盖（v0.195.0）：deny_delete=true时delete_message(1)被拒为typed JetStream code500/err_code10057 `message delete not permitted`，不修改stream；原a1保持messages1/bytes26/first_seq1/last_seq1，API total2/errors1（S184）。
36. 已覆盖（v0.196.0）：直接create sealed=true被拒为500/10052 stream configuration for create can not be sealed；update sealed=true后purge被拒为400/10109 invalid operation on sealed stream；stream保持空、API total4/errors2（S185）。
37. 已覆盖（v0.197.0）：封存后delete_message(1)被拒为typed code400/10109 invalid operation on sealed stream且优先于deny_delete，a1保持messages1/bytes26/first_seq1/last_seq1、API total3/errors1（S186）。
38. 已覆盖（v0.198.0）：update sealed=true成功并规范化deny_delete=true、deny_purge=true、allow_rollup=false、discard=New、max_age=0；随后update sealed=false被拒为typed code500/10052 stream configuration update can not unseal a sealed stream，typed info保持sealed=true（S187）。
39. 已覆盖（v0.199.0）：deny_delete=true时update设false被拒为500/10052 stream configuration update can not cancel deny message deletes；deny_purge=true时update设false被拒为500/10052 stream configuration update can not cancel deny purge；最终两flags保持true（S188）。
40. 已覆盖（v0.200.0）：memory stream typed update storage=File被拒为500/10052 stream configuration update can not change storage type，typed info仍Memory（S189）。
41. 已覆盖（v0.201.0）：Limits retention typed update为WorkQueue被拒为500/10052 stream configuration update can not change retention policy to/from workqueue，typed info仍Limits（S190）。
42. 已覆盖（v0.202.0）：discard=Old/max_msgs_per_subject=-1时update设discard_new_per_subject=true被拒为500/10052 discard new per subject requires discard new policy to be set；typed info保持Old/false/-1（S191）。max_msgs_per_subject<=0分支未单独验证。
43. 已覆盖（v0.203.0）：create非法discard_new_per_subject组合被拒为500/10052且不留stream；随后合法create discard=New/max_msgs_per_subject=1/flag=true成功，typed info匹配（S192）。
44. 已覆盖（v0.204.0）：update discard=New/max_msgs_per_subject=-1/flag=true被拒为500/10052 discard new per subject requires max msgs per subject > 0；typed info保持Old/false/-1（S193，现有实现已一致）。
45. 已覆盖（v0.205.0）：allow_message_ttl=true stream的typed update设false被拒为500/10052 message TTL status can not be disabled，typed info仍true（S194）。
46. 已覆盖（v0.206.0）：普通stream typed update allow_message_counter false→true被拒为500/10052 stream configuration update can not change message counter setting，typed info仍false（S195）。true→false分支未单独验证。
47. 已覆盖（v0.207.0）：create allow_message_schedules=true规范化为schedules=true/allow_rollup=true/deny_purge=false；typed update设false被拒为500/10052 message schedules can not be disabled并保持三flags（S196）。
48. 已覆盖（v0.208.0）：create allow_message_schedules=true/discard=new被拒为500/10052 message scheduling cannot use discard new且不留stream；随后合法discard Old create成功并规范化（S197，现有实现已一致）。
49. 已覆盖（v0.209.0）：counter-enabled stream typed update allow_message_counter true→false被拒为500/10052 stream configuration update can not change message counter setting，typed info仍true（S198，现有实现已一致）。实际counter业务未完成。
50. 已覆盖（v0.210.0）：memory stream typed update persist_mode=Some(Async)被拒为500/10052 async persist mode is only supported on file storage，typed info仍None（S199）。
51. 已覆盖（v0.211.0）：CREATE memory ORDERS persist_mode=Some(Async)被拒为500/10052 async persist mode is only supported on file storage且不留stream，随后默认memory create成功persist_mode=None（S200，现有实现已一致）。
52. 已覆盖（v0.212.0）：CREATE discard=New/discard_new_per_subject=true/max_msgs_per_subject=-1被拒为500/10052 discard new per subject requires max msgs per subject > 0且不留stream，随后合法max=1 create成功New/true/1（S201，现有实现已一致）。
53. 已覆盖（v0.213.0）：普通memory stream typed update设allow_message_schedules=true后，update响应与get_stream均规范化为schedules=true/allow_rollup=true/deny_purge=false（S202）。
54. 已覆盖（v0.214.0）：typed update同时设allow_message_schedules=true/discard=New被拒为500/10052 message scheduling cannot use discard new，typed info保持Old/schedules=false/rollup=false/deny_purge=false（S203，现有实现一致）。File storage仍被候选显式拒绝（400/10003 v0.6 supports only storage memory），async+allow_atomic File路径为已知P0失败尝试。
55. 已覆盖（v0.215.0）：CREATE counter=true/discard=New被拒为500/10052 counter stream cannot use discard new且不留stream，随后合法counter create discard Old成功（S204）。同时实现CREATE counter与TTL/schedules/非Limits retention互斥，仅discard分支有官方证据。
56. 后续差分：S218已对齐File记录大小，S219/S220恢复durable pull/push状态，S221验证delayed NAK，S222验证ack_wait到期，S223恢复File dedup ID，S224恢复File max_age原始时间，S225验证max_age终结pending，S226实现后台max_age到期，S227恢复named ephemeral pull，S228持久化inactive删除；继续默认5s阈值/匿名命名/ephemeral push重绑/activity与计时重置、多pending/部分过期、组合限制、到期后立即重启、精确timer/jitter相位、内存stream后台TTL专项、duplicate_window到期/ID重用、删除/purge后的dedup重建、同ID覆盖、多次NAK/max_deliver、downtime>ack_wait、waiting/heartbeat、async persist/flush与fs错误恢复；counter其余三条互斥与TTL/counter/schedules业务语义；Limits↔Interest转换；rollup keep；极低速调度。
57. 若差分不符，先修 debt/reservation 或 stream-consumer 状态机并回归 S138–S204。
58. 完成标准：确定性官方差分、干净 WSL、同步版本与文档。

## 阶段 B：sample_frequency

1. 对照上游 ACK sampling 与监控字段，明确可观测 API；不要先添加无行为配置传播。
2. 实现采样决定、采样统计、reset/update 行为及与 ACK/WPI/NAK 的交互。
3. 官方 async-nats 客户端差分；无法观测的内部字段不得声称验证。

## 阶段 C：inactive 剩余语义

1. 对照上游 jitter（pull 模式）、deleteNotActive、waiting interest、advisories。
2. 补齐 TERM/ACK/NAK 等已有刷新路径的差分；兴趣断开与等待过期交互。
3. 对 random jitter 使用范围断言或受控时钟，禁止不稳定固定点断言。

## 阶段 D：JetStream limits 与高级 consumer

1. account/JetStream 默认 request limits、stream consumer_limits 继承与拒绝规则。
2. priority groups、pinned clients、pause/unpause。
3. flow-control stalled、replay、mirror/source 等。
4. 每项先写官方差分/失败证据，再实现最小行为并全量回归。

## 阶段 E：持久化与集群

1. file storage、恢复、快照、删除/清理语义。
2. 集群/Raft、复制、leader、路由/网关/leafnode、故障转移。
3. 安全/协议/账号权限完整的剩余差异审计。
4. 这些模块完成前绝不宣称完整 1:1 或达到 1.0。

## 每个任务的固定工作流

1. 阅读 upstream v2.15.4 对应函数与测试；记录上游文件/函数依据。
2. 先写官方 nats.rs 参考差分（reference 与 candidate 同场景），确认失败可复现。
3. 最小实现；只修改目标路径；检查 diff。
4. `cargo fmt --check`、clippy `-D warnings`、全量 Rust/参考差分。
5. 干净 WSL `scripts/clean-rust-test.sh`；确认脚本、summary、日志计数一致。
6. bump 版本、更新 README/CHANGELOG/readiness/traceability/verification 等；提交、annotated tag、push、远端复核。

## 1.0 门禁（全部满足才评估）

- 完整目标范围无已知 P0/P1 逻辑差异；所有剩余规划实际完成。
- 全量 Rust 测试、官方 async-nats 差分、干净环境通过。
- 达到 1.0 后才执行 upstream 支持的多语言客户端矩阵，再集中重构，再做性能 A/B 阈值。
- 当前仍远未满足；多语言、重构、性能门禁均未启动。
