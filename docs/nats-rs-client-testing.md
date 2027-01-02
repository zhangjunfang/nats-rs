# 官方 nats.rs 客户端（async-nats）测试

用户目标新增“测试客户端使用 https://github.com/nats-io/nats.rs”。本项目使用该仓库发布的官方 Rust 客户端 **`async-nats 0.53.0`**（crates.io `repository=https://github.com/nats-io/nats.rs`，`rust-version=1.89.0`）作为测试客户端，不改写/不复制客户端实现。

> **最新状态（v0.595.0）**：当前仅在实体机原生 Windows 上，使用官方 Windows exe，**不运行WSL/Kiri**。官方 async-nats 定向参考差分到 **S325 + S47 + S48 + S49 + S50 + S51 + S52 + S53 + S54 + S55 + S56 + S57 + S58 + S59 + S60 + S61 + S62 + S63 + S64 + S65 + S66 + S67 + S68 + S69 + S70 + S71 + S72 + S73 + S74 + S75 + S76 + S77 + S78 + S79 + S80 + S81 + S82 + S83 + S85 + S86 + S87 + S88 + S89 + S90 + S91 + S92 + S93 + S94 + S95 + S96 + S97 + S98 + S99 + S100 + S101 + S102 + S103 + S104 + S105 + S106 + S107 + S108 + S109 + S110 + S111 + S112 + S113 + S114 + S115 + S116 + S117 + S118 + S119 + S120 + S121 + S122 + S123 + S124 + S125 + S126 + S127 + S128 + S129 + S130 + S131 + S132 + S133 + S134 + S135 + S136 + S137 + S138 + S139 + S140 + S141 + S142 + S143 + S144 + S145 + S146 + S147 + S148 + S149 + S150 + S151 + S152 + S153 + S154 + S155 + S156 + S157 + S158 + S159 + S160 + S161 + S162 + S163 + S164 + S165 + S166 + S167 + S168 + S169 + S170 + S171 + S172 + S173 + S174 + S175 + S176 + S177 + S178 + S179 + S180 + S181 + S182 + S183 + S184 + S185 + S186 + S187 + S188 + S189 + S190 + S191 + S192 + S193 + S194 + S195 + S196 + S197 + S198 + S199 + S200 + S201 + S202 + S203 + S204 + S205 + S206 + S207 + S208 + S209 + S210 + S211 + S212 + S213 + S214 + S215 + S216 + S217 + S218 + S219 + S220 + S221 + S222 + S223 + S224 + S225 + S226 + S227 + S228 + S229 + S230 + S231 + S232 / 472 个官方客户端 harness**，加3个raw/进程 Rust差分共 **475 passed / 1121 normalized events**；完整Rust目标 **641 passed / 0 failed**（库单元80 + WebSocket199）。v0.437.0新增 Connz RTT 测试：ping_interval=200ms，两个原生 TCP 客户端以 s72-fast/s72-slow 连接并分别立即/延迟 120ms 回应服务端 PING；初始 connz 无本轮连接、open sort=rtt 为 slow/fast 且 RTT 非零、open sort=cid 为 fast/slow、closed sort=rtt 保留 RTT，共 4 个 normalized events 与官方 nats-server v2.15.4 进程一致；1 个 websocket 集成通过，并新增 lib 单测覆盖 Go duration 的 ns/µs/ms/s/m/h 格式。S73 新增 Connz TLS 元数据差分：allow_non_tls、verify optional、handshake_first auto；官方 async-nats 普通 TLS alice、TLS-first bob、明文三类连接；auth=0 无 peer certs、auth=1 的 tls_version/tls_cipher_suite/tls_peer_certs 与官方一致且仅 TLS-first 标记 true、关闭记录无 peer certs，共 3 events 通过；WebSocket 38→39。S74 新增 Go RDN subject 对齐差分：verify_and_map；complex 证书乱序含九类标准 RDN、特殊字符/尾随空格与两个未知 OID，alice 走 email SAN；auth=0/auth=1 共 2 events，Connz peer subject 含末尾未知字符串属性、TLS map authorized_user 仅为标准 RDN，均与官方一致；WebSocket 39→40，并新增 lib 单测断言 pkix.Name.String 与 ToRDNSequence().String 两种输出。S75 新增 fast-producer stall gate 差分：max_pending=64MiB、write_deadline=60s；socket2 慢客户端停止读取，官方 async-nats 发送 880×64KiB；初始 varz、发布后 varz+open connz、关闭慢客户端后 closed connz 共 3 events，stalls/stalled_clients 非零、pending 超 75%、slow_consumers=0 与官方一致；WebSocket 40→41，并新增 lib 阈值单测。v0.440.1 仅将 S65/monitor 差分等待窗口 10s→30s，并改进 CI 失败注解提取；事件内容与生产代码不变。S76 新增 no_fast_producer_stall 差分：沿用 S75 慢客户端场景并配置 true，3 events 中 stalled_clients 与慢消费者 stalls 保持零、pending 超 75%、slow_consumers=0，关闭记录无 stalls，与官方一致；WebSocket 41→42，并新增 lib 配置解析单测。S77 新增 stale connection 统计差分：ping_interval=100ms、ping_max=2，失联原始 TCP 不回应 PING；2 events 中初始 stale 统计全 0，第三次到期后 stale_connections=1、stats.clients=1/其他 0、关闭记录 reason=Stale Connection，与官方一致；WebSocket 42→43，既有 governance keepalive 回归通过。S78 新增默认等待模式的队列组 stall 差分：单成员队列组（SUB slow workers 1）、880×64KiB；3 events 中 stalled_clients 与慢消费者 stalls 非零、pending 超 75%、slow_consumers=0、关闭记录 stalls 非零，与官方一致；WebSocket 43→44，core_protocol 队列回归通过。S79 新增 Connz 认证元数据与 MQTT 过滤差分：官方 async-nats 两用户订阅；9 events 中 auth=1 默认 $G 开放连接输出 name_tag=$G、省略 account/issuer_key/tags/jwt/mqtt_client，auth=0 与关闭记录省略 name_tag，非空 mqtt_client 返回 0、空值不过滤，acc=$G/user 过滤与 HTTP filter_subject 被忽略均与官方一致；WebSocket 44→45，相关 Connz 回归通过。S80 新增慢消费者通知与重试恢复日志进程差分：分别启动官方与候选进程，max_payload=max_pending=65536、256×64KiB、socket2 慢客户端停止读取；3 events 中 varz slow_consumers=1/stats.clients=1、closed record s80-slow/reason/subscriptions、stderr 从 Slow Consumer 起归一化正文均为 Slow Consumer Detected: MaxPending of 65536 Exceeded；WriteDeadline Detected/State 与 Recovered 由既有确定性 retry 单测断言状态置位/清除与正文；WebSocket 45→46。v0.446.1 仅将 S81 差分的 `/varz.cpu` 精确值比较改为 `cpu_is_number` 类型比较，生产代码与事件内容不变。S81 新增 /varz 静态构建元数据与默认子系统投影差分：最小配置 max_payload=1048576；2 events 中 git_commit=0045630、go=go1.27.5、cluster/gateway/leaf/mqtt/jetstream={}、feature_flags 默认四项、key_algorithms=[ed25519]、system_account=$SYS、disk_io_wait_stats 全零、auth_timeout/tls_timeout/cpu 为 Go 风格整数；官方 async-nats 客户端连接后 connections=1 且静态字段保持，均与官方一致；WebSocket 46→47，lib/monitoring/varz 回归通过。S82 新增 /varz.config_digest 差分：注释、原始大写 Host、server_name="s82-<&>"、write_deadline="10s"；端口由候选程序化与官方 -p/-m 覆盖；2 events 中 digest 与官方一致且客户端连接后不变；lib 单测断言官方已知 sha256:33fcc…、HTML 转义与浮点规范 JSON；lib 71→72、WebSocket 47→48。v0.448.1 仅将 allow_responses max_two 改为请求前订阅固定 _INBOX.s60.max_two 并用 publish_with_reply，生产代码/事件数量不变。S83 新增 feature_flags 配置覆盖差分：配置四个已知 flag 覆盖与 unknown_flag=true；2 events 中 /varz.feature_flags 只输出受支持的合并四项且未知键不出现，官方 async-nats 客户端连接后 connections=1、flags 保持，与官方一致；WebSocket 48→49，lib 保持 72。S84 新增 feature_flags 启动日志差分：分别启动官方与候选二进制捕获 stderr，配置四个已知覆盖与 unknown_flag=true；1 个 normalized event 的 Feature flags/Configured/Unsupported 三行正文完全一致（enabled/opt-out/opt-in/disabled 分类、键排序），并直接断言候选期望三行；S84 测试不使用 async-nats 客户端，官方 async-nats harness 仍为 323 个，WebSocket 49→50。S85 新增启用 JetStream 时的 `/varz.jetstream` 差分：候选进程内 `jetstream=true`+显式 store_dir，官方配置文件加载等价映射，store_dir 归一化并记录结尾，2 events 的 config/stats/limits 全一致；S85 使用官方 async-nats 客户端，官方 async-nats harness 为 324 个，WebSocket 50→51，lib 保持 72，总 Rust 485。S86 新增 JetStream 配置文件启用与 store_dir 解析差分：候选 `load_config_file`、官方配置文件；map store_dir、顶层 store_dir+字符串 enabled、map enabled=false 三变体各 2 events，共 6 events 含 async-nats 连接，store_dir 归一化后 config/stats/limits 一致；官方 async-nats harness 为 325 个，WebSocket 51→52，lib 73，总 Rust 487。S87 新增 JetStream 运行时配置字段差分：候选加载配置、官方配置文件；all_overrides/sync_always/zero_overrides 三变体各 2 events 共 6 events 含 async-nats 连接，strict/sync/max/domain/compress_ok/limits 投影一致；官方 async-nats harness 为 326 个，WebSocket 52→53，lib 74，总 Rust 489。S88 新增 JetStream limits 全字段/batch 差分：候选加载配置、官方配置文件；all_limits/zero_limits 两变体各 2 events 共 4 events 含 async-nats 连接，9 个 limits 字段与纳秒时长、零值省略一致；官方 async-nats harness 为 327 个，WebSocket 53→54，lib 75，总 Rust 491。S89 新增真实 stream/consumer/API `/varz.jetstream.stats` 差分：官方 typed 创建 memory stream、pull consumer、两次 PubAck，2 events 初始/after 全 stats 一致；官方 async-nats harness 为 328 个，WebSocket 54→55，lib 75，总 Rust 492。S90 新增 File storage memory/storage 分类统计差分：官方 typed 创建 S90 File stream、两条 PubAck、query_account，2 events varz stats/jsz/account 全一致；官方 async-nats harness 为 329 个，WebSocket 55→56，lib 75，总 Rust 493。S91 新增 `/jsz.config` max 与运行时字段差分：overrides/defaults 两变体各 1 event 含 async-nats，max/store/sync/strict/domain/compress_ok/limits 全一致；官方 async-nats harness 为 330 个，WebSocket 56→57，lib 75，总 Rust 494。S92 新增 consumer 数量限额差分：default_max_consumers=1 的 C1/C2/幂等 C1 与 stream max_consumers=2 的 B1/B2/B3，官方 async-nats harness 为 331 个，WebSocket 57→58，lib 75，总 Rust 495。S93 新增 stream 消息/header 大小上限差分：S93 max_msg_size=20 下纯 payload 20/21B、`X-K: v` 20B header 空/1B payload、`X-Long` header-only；S93H header 65535/65536B；2 events 全部一致；官方 async-nats harness 为 332 个，WebSocket 58→59，lib 75，总 Rust 496。S93 仅普通客户端 PUB/HPUB 单账户预检查，未覆盖 sourced/mirror、集群提议、atomic batch、Nats-Request-Info 剥离与 headers 状态行规范化；S94 新增 JetStream 入站 Nats-Request-Info 剥离差分：S94 max_message_size=30、Nats-Request-Info 60B+X-Keep:v 原始 104B 剥离后 23B 接受 seq1、核心订阅保留、DIRECT.GET 存储仅 X-Keep:v；仅 Nats-Request-Info 剥离为空接受 seq2、核心保留、存储不含；1 event 全部一致；官方 async-nats harness 为 333 个，WebSocket 59→60，lib 75，总 Rust 497。S94 仅精确大小写该 header 的单账户普通 PUB/HPUB 入站路径，未覆盖 sourced/mirror/跨账户/集群/atomic batch/file 重启等；S95 新增期望 header 校验差分：S95 普通发布 seq1、expected_stream S95 接受 seq2、OTHER 返回 10060、expected_last_sequence=2 接受 seq3、再次 expected_last_sequence=2 返回 10071 wrong last sequence: 3；最终 messages3/first1/last3；1 event 全部一致；官方 async-nats harness 为 334 个，WebSocket 60→61，lib 75，总 Rust 498。S95 仅单账户普通带 reply 发布的 expected_stream 与十进制 expected_last_sequence，未覆盖 expected_last_msg_id/subject 扩展/incompatible-header 组合/无 reply 旧期望语义等；S96 新增 last-msg-id 与无 reply subject-sequence 差分：S96 id-1 seq1、expected_last_message_id id-1+message_id id-2 seq2、错误期望 id-1 返回 10070 "wrong last msg ID: id-2"、expected id-2 无新 id seq3、再次错误返回 10070 "wrong last msg ID: "；无 reply expected-last-subject-sequence 0（实际3）静默拒绝状态3/1/3、无 reply 期望3 接受 seq4，最终4/1/4；1 event 全部一致；官方 async-nats harness 为 335 个，WebSocket 61→62，lib 75，总 Rust 499。S96 仅单账户 memory stream 普通带/无 reply 发布的 last-msg-id 与无 reply last-subject-sequence，未单独差分 purge/删除/file 重启/集群/sourced/mirror/atomic batch/trace、组合错误优先级、subject 扩展、incompatible-header 或畸形 header；S97 新增 subject 覆盖差分：S97 a1 seq1、b1 seq2、a2 seq3；s97.a expected=3+override s97.b 返回 10071 "wrong last sequence: 2"；expected=2+override s97.b 接受 seq4；仅 override s97.a 返回 10193；expected=1+override s97.c 返回 10071 "wrong last sequence: 0"；最终 messages4/first1/last4；1 event 全部一致；官方 async-nats harness 为 336 个，WebSocket 62→63，lib 75，总 Rust 500。S97 仅单账户 memory stream 普通带 reply 发布的覆盖与 10193，未覆盖无 reply 覆盖组合、畸形 header、incompatible-header、集群/sourced/mirror/batch/file 重启等；S98 新增 JetStream 入站状态行规范化差分：S98 max_msg_size=24 allow_direct，raw HPUB `NATS/1.0 200 OK`+X-Keep:v（30B→23B）接受 seq1，核心订阅 200/OK/X-Keep，DIRECT.GET 存储 X-Keep；仅 `NATS/1.0 200 OK` header 规范化为 nil 接受 seq2，核心 200/OK，存储无 X-Keep；最终 messages2/first1/last2；1 event 全部一致；官方 async-nats harness 为 337 个（raw HPUB 发送 + async-nats stream/核心订阅/DIRECT.GET），WebSocket 63→64，lib 75，总 Rust 501。S98 仅单账户 memory stream raw HPUB 200 OK 状态行、空 payload，未覆盖其他状态码/描述、畸形状态行、与 Nats-Request-Info 同时出现、集群/sourced/mirror/batch/file 重启等；S99 新增 Nats-Rollup 大小写规范化差分：S99 memory stream allow_rollup/allow_direct，a1 seq1/b1 seq2/a2 seq3；s99.a+SUB+a3 接受 seq4、清除同 subject 后状态2/2/4；s99.b+ALL+b2 接受 seq5、清空 stream 后状态1/5/5；s99.a+BOGUS 返回 10111 "rollup value invalid: \"bogus\"" 不存储、最终1/5/5；1 event 全部一致；官方 async-nats harness 为 338 个，WebSocket 64→65，lib 75，总 Rust 502。S99 仅单账户 memory stream typed PublishMessage 的 SUB/ALL/BOGUS ASCII 值，未覆盖混合/Unicode/空白/rollup not permitted 专项/其他 header 组合/集群/sourced/mirror/batch/file 重启等；S100 新增保留 header 值解析差分：S100 allow_rollup memory，小写 nats-expected-stream: OTHER 被忽略接受 seq1；Nats-Expected-Stream: "S100 " 返回 10060；Nats-Expected-Last-Sequence: "1 " 返回 10071 "wrong last sequence: 1"；中间状态1/1/1；规范 expected stream 接受 seq2、状态2/1/2；小写 nats-rollup: ALL 不触发 rollup 接受 seq3、最终3/1/3；1 event 全部一致；官方 async-nats harness 为 339 个，WebSocket 65→66，lib 75，总 Rust 503。S100 仅 typed PublishMessage ASCII 小写保留 key/尾随空格/规范值，未覆盖前导 tab/多空格/无 CRLF/重复 header/Unicode/畸形 header/其他共用调用方逐项差分/集群/sourced/mirror/batch/file 重启等；S101 新增消息计数器差分：S101D 未启用计数器普通发布 seq1、Nats-Incr 与带 payload 增量均返回 10168；S101 计数流缺失（空/带 payload）10169、bogus 10171、增量+payload 10170、Nats-Rollup/Expected-Stream/Expected-Last-Sequence/Expected-Last-Msg-Id/Expected-Last-Subject-Sequence 及 -Subject 互斥均 10171 且不存储；+1→1、+2→3、-3→0、+1→1、-1→0；Nats-Msg-Id 首存 seq6 val=1、重发 duplicate=true/seq6/无 val、再 +1 seq7 val=2；大整数 123456789012345678901234567892 再 +1→123456789012345678901234567893；DIRECT.GET 校验 seq1/seq9 payload 与原始 Nats-Incr header，最终 messages=9/first=1/last=9；1 event 全部一致；官方 async-nats harness 为 340 个，WebSocket 66→67，lib 75，总 Rust 504。S101 仅单账户 memory stream typed PublishMessage ASCII 十进制增量，未覆盖 sourced/Nats-Counter-Sources/跨账户/集群/副本/file 重启/trace/atomic/batch、存储损坏 10172 官方差分、淘汰后累计恢复、rollup 后重算及 TTL/调度组合；S102 新增消息级 TTL 差分：S102D 未启用流普通发布 seq1、Nats-TTL 1s/NEVER/1 返回 10166、500ms/something/0/尾随空格 10165、00 接受 seq2；S102 启用流 500ms/something/0/-1/-1s 均 10165 不存储，普通 seq1、1s seq2、1 seq3、1.5s seq4、3s seq5，立即 5/1/5，DIRECT.GET seq2 payload/header 保留，约 1s 后 seq2/3/4 到期剩 seq1/seq5（2/1/5），约 3s 后 seq5 到期（1/1/5）；S102N allow TTL+max_age=1s 的 never/普通/5s 最终仅 never 保留（1/1/3）；1 event 全部一致；官方 async-nats harness 为 341 个，WebSocket 68，lib 76，总 Rust 506；新增 lib 单测 message_ttl_parser_matches_upstream_examples 覆盖 duration/整数秒/never 大小写/前导零/前导空格/尾随空格/短 duration/负数/缺省空值/小写 key。S102 仅单账户 memory stream typed PublishMessage 的 TTL，未覆盖 sourced/mirror/跨账户/集群/file 重启/trace/atomic/batch、subject delete marker、调度、TTL 对 push/pull pending/重投递完整影响、与 limits/rollup/cleanup 的复杂交互及其他 header 优先级组合；S103 修复 STREAM.MSG.DELETE 请求/错误语义：typed delete seq2 成功、重复返回 10043；空体/`{}`/空白空对象 10003 bad request；`{"seq":0}` 10043；未知字段/多余字段 10025 unknown field；seq 字符串/负数、no_erase 字符串 10025 Go 类型错误；截断 `{` 10025 unexpected EOF；no_erase 删除 seq1 成功；未知字段请求不删除；typed 删除 seq3 最终 0/4/3；1 event 全部一致；官方 async-nats harness 为 342 个，WebSocket 69，lib 76，总 Rust 507。S103 仅单账户 memory stream typed delete_message/Client::request，未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 erased 数据布局、no_erase 文件擦除、strict=false 官方差分、rate reservation 竞态、push 重投递、subject delete marker、consumer 全字段与集群 proposal；S104 补齐 STREAM.MSG.GET 请求校验/选择：typed get_raw_message(1) 成功、99 返回 no message found，first s104.a from1/from2 返回 seq1/seq3、next/last 返回 seq1/seq3；raw seq1 含 hdrs、no_hdr=true 省略；start_time 返回 seq1、2099 后 404/10037；空请求、batch/max_bytes、五种选择器冲突 10003；未知字段及 seq/no_hdr/start_time 类型错误 10025；截断 { unexpected EOF；1 event 全部一致（归一化移除 message.time）；官方 async-nats harness 为 343 个，WebSocket 70，lib 76，总 Rust 508。S104 仅单账户 memory stream MSG.GET，未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实索引式时间查找、删除区间/同时间多消息、batch 批量实现、multi_last/up_to_* 语义、invalid RFC3339 精确文案、strict=false 官方差分、last_by_subj 通配符、DIRECT.GET 对照与集群 proposal；S105 修复 STREAM.PURGE 请求/零值语义：发布 5 条后 seq+keep 10003、unknown/类型/数组/截断 10025 且状态保持 5/1/5；seq:0 全量 purged5，keep:0 purged2，空 filter purged5，非 JSON purged5；typed purge sequence20 purged2 后状态 3/20/22；错误响应均含 purged:0；1 event 全部一致；官方 async-nats harness 为 344 个，WebSocket 71，lib 76，总 Rust 509。S105 仅单账户 memory stream STREAM.PURGE，未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 file 索引/冷热分区、strict=false 官方差分、filter 通配符/无效 subject 错误、seq 超过 last_seq 的 compact 边界、consumer filter/pending 全字段、rate reservation、subject delete marker、部分失败与错误 purged 非零；S106 补齐 STREAM.NAMES/LIST strict 分页与 filter：创建 A/B/C 后 typed stream_names 排序 A/B/C；NAMES filter s106.a.x 仅 A、s106.> 为 A/B、offset1 为 B/C、offset10 为 offset3/streams null、offset-1 与 not-json 为全部；LIST filter s106.a.x 仅 A、s106.> 为 A/B、offset10 total3/offset3/names[]、not-json 为全部；unknown/offset 字符串/数组、LIST subject number/offset float/截断均 10025 且错误响应形状一致；1 event 全部一致；官方 async-nats harness 为 345 个，WebSocket 72，lib 76，总 Rust 510。S106 仅单账户 memory Streams NAMES/LIST，未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 scatter/gather/offline/missing、strict=false 官方差分、超过 1024/256 大分页、真实 StreamInfo 全字段与 ts、无 subjects 的名称回退碰撞、LIST offline/missing、STREAM.INFO deleted_details/subjects_filter/分页；S107 补齐 CONSUMER.NAMES/LIST strict 分页与解析顺序：创建 S107 与 C1/C2/C3，typed consumer_names 排序 C1/C2/C3；NAMES offset1 为 C2/C3、offset10 为 offset3/空、offset-1 与 not-json 为全部；LIST offset1 为 C2/C3、offset10 为空、not-json 为全部；unknown/offset 字符串/数组/截断、LIST offset float/数组 10025 与错误 shape；缺失 stream + 损坏 JSON 返回 10025（解析先于 lookup），{} 返回 404/10059；1 event 全部一致；官方 async-nats harness 为 346 个，WebSocket 73，lib 76，总 Rust 511。S107 仅单账户 memory stream CONSUMER.NAMES/LIST，未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 scatter/gather/offline/missing、strict=false 官方差分、超过 1024/256 大分页、完整 ConsumerInfo 字段与 ts、ephemeral/内部 consumer 可见性、LIST offline/missing、consumer 并发/排序竞态；S108 补齐 STREAM.DELETE、CONSUMER.INFO、CONSUMER.DELETE 空请求校验：三 API 对 x/非空对象/数组/null/空格返回 10038 与对应 response type；空体/{}/空白空对象成功；CONSUMER.INFO 摘要 name/stream_name/durable 一致；DELETE 非空请求不误删，随后 C1/C2/C3 成功删除且 CONSUMER.NAMES 为 consumers[]；STREAM.DELETE 非空请求不误删，S108B 空体/S108C {}/S108 空白空对象删除成功；1 event 全部一致；官方 async-nats harness 为 347 个，WebSocket 74，lib 76，总 Rust 512。S108 仅单账户 memory stream 三 API，未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 scatter/gather、集群 proposal、consumer 类型/过滤差异、consumer info 全字段、其他潜在空请求 endpoint、极大 JSON/无效 UTF-8/深层嵌套；S109 补齐 DIRECT.GET 请求校验与单消息 no_hdr：无后缀空体/无选择器 408 Empty Request、坏 JSON/类型 408 Malformed Request、选择器冲突 408 Bad Request；后缀空体/{}/null 有效，携带 seq/batch/start_time/multi_last/up_to_seq/up_to_time 等 408 Bad Request；未知字段忽略；no_hdr 省略全部 headers；缺失 stream 404→503；js_find_message 忽略 seq0 与空 next，使 last_by_subj 命中；54 请求覆盖 a/b/a/header 消息、X-S109 保留、no_hdr、缺失/禁用 stream 的 no responders；1 event 与官方一致（排除 Nats-Time-Stamp）；官方 async-nats harness 为 348 个，WebSocket 75，lib 76，总 Rust 513。S109 仅单账户 memory stream 单消息 DIRECT.GET，未实现 batch/multi_last/start_time/up_to_seq/up_to_time/max_bytes/EOB 多消息语义，未覆盖 file store、集群/leaf/gateway 直读、镜像、412 Required Api Level、TTL/计数器交互、并发竞态；S110 补齐 STREAM.INFO 的 subjects_filter 计数/100000 分页与 deleted_details：S110 memory stream 发布 a/a/b/a/c、删除 seq2；typed info_with_subjects 得到 a2/b1/c1；34 原始请求覆盖空体/{}/非JSON/仅offset默认、exact/wildcard/no-match filter、offset1/2/10/-1、空/null filter、deleted_details true/false 与 filter/offset 组合、mixed-case 字段、unknown/类型/数组/截断 10025、缺失 stream 坏 JSON/未知字段/类型错误先于 404、{} 404；1 event 与官方一致（不比较 config/created/ts）；官方 async-nats harness 为 349 个，WebSocket 76，lib 76，总 Rust 514。S110 仅单账户 memory stream，未覆盖 file store、集群/复制/leader/offline、镜像/source、跨账户、subject delete markers、真实 file 索引/恢复、TTL/删除/清理竞态、超过 100000 subjects 多页、strict=false 官方差分、API level 412、完整 StreamInfo mirror/sources/alternates；S111 补齐 DIRECT.GET batch/EOB：S111 allow_direct memory stream 发布 a/b/a/b/a/b（含 X-S111 用户 header）并删除 seq2；13 个 batch 请求覆盖 batch2/all、next、seq+next、max_bytes8/100、batch1、用户 header、两种 no_hdr、seq999/无匹配 next 404、batch-1；使用官方 async-nats new_inbox/subscribe/publish_with_reply 收集多帧；1 event 与官方一致（排除 Nats-Time-Stamp）；官方 async-nats harness 为 350 个，WebSocket 77，lib 76，总 Rust 515。S111 仅单账户 memory stream，未实现/未覆盖 multi_last、up_to_seq/up_to_time multi、单消息 start_time、batch 中途错误细节、极大 batch/流、并发写删过期、max_bytes 默认 MaxPending 精确边界、负 max_bytes、file store、集群/leaf/gateway、镜像、subject delete markers、API 412、required api level；S112 补齐 DIRECT.GET 单消息 start_time 并验证 batch start_time：S112 allow_direct memory stream 发布 s112.a/b/a/b/a，每条 flush+5ms；通过官方 STREAM.MSG.GET 读取消息时间；9 单消息请求覆盖 t1/t2/t3/t5 精确选择、t2+next a、t3+next b、t3+no_hdr、2099 后 404、not-time 408；5 batch 请求覆盖 t1/t4/t5+batch2、t3+batch2+no_hdr、2099 后 404 无 EOB；1 event 与官方一致（排除 Nats-Time-Stamp）；官方 async-nats harness 为 351 个，WebSocket 78，lib 76，总 Rust 516。S112 仅单账户 memory stream，未实现 multi_last/up_to multi/单消息 start_time+multi_last；未覆盖同时间戳多消息、纳秒/时区/leap second、删除/过期/TTL 空洞、并发、极大 batch、max_bytes 默认精确边界、负 max_bytes、file store/集群/镜像/marker/API 412/required api level；S113 补齐 DIRECT.GET multi_last：S113 发布 a/b/a/c/b/c/d.one/d.two 八条（flush+5ms）并创建 S113B 发布 1025 个 s113b.sN；16 请求覆盖 s113.>/s113.*、重复 filter 去重、seq=6 下限、seq=99 全跳过 EOB、batch1/2、max_bytes8、no_hdr 忽略、start_time 忽略、up_to_seq 2/4、up_to_time 退一、2000 时间 404、无匹配 404、S113B 1025 subjects 413；逐帧归一化含 Nats-UpTo-Sequence；1 event 与官方一致（排除 Nats-Time-Stamp）；官方 async-nats harness 为 352 个，WebSocket 79，lib 76，总 Rust 517。S113 仅单账户 memory stream，未覆盖 file/集群/leaf/gateway/镜像/marker/并发写删/TTL删除过期/1024恰界/同时间戳/max_bytes与batch同时命中/默认精确边界/负max_bytes/负batch/加载失败/412/required api level；S114 补齐 CONSUMER.PAUSE 请求/配置/Info 投影：S114 durable pull C1；25 个结果（17 PAUSE+8 INFO）覆盖未来 2099/过去 2000、空体/{}/零时间/非 JSON 恢复、unknown/类型/数组/截断 10025 且状态不变、缺失 stream/consumer 404、缺失 stream+坏 JSON 解析优先；1 event 与官方一致；官方 async-nats harness 为 353 个，WebSocket 80，lib 76，总 Rust 518。S114 仅为 API/配置/Info 子集，**未实现暂停期间 push/pull 交付抑制、到期定时恢复、pause advisory/events、signal waiter、与 ack_wait/heartbeat/flow control 交互**；未覆盖时区/小数秒/非法时间完整文案、新 consumer create pause_until、并发、cluster/file/API 412；S115 补齐 CONSUMER.PAUSE 交付抑制/到期恢复：S115 stream subjects s115.in.>；push P1 独立 deliver subject s115.deliver、filter s115.in.push；pull C1 filter s115.in.pull；PAUSE 两者 now+1200ms 均 paused true；发布 push-one/pull-one 并发起 pull batch1 expires3s；150ms 内两边均无消息；之后 4s 内均到期恢复，记录 subject/payload/has_reply/status；1 event 与官方一致；官方 async-nats harness 为 354 个，WebSocket 81，lib 76，总 Rust 519。S115 仅单账户 memory stream、每类一个 consumer、近未来暂停到期恢复；未单独覆盖显式 resume 立即唤醒、长 pause、多消息/批量、ack_wait/heartbeat/flow control/rate limit/max_ack_pending 完整交互、no_wait/expires 竞争、断连/重订阅、update/delete/pause 并发、advisory/events、file store/集群/镜像/marker/API 412；S116 补齐 JetStream domain API 路由与 StreamInfo domain 投影：候选/参考配置 domain=s116-domain；官方 with_domain typed create S116 + 读取 typed info.config.name；domain API 原始 CREATE S116B（type/did_create/name，无 domain）、INFO S116（domain）、UPDATE S116（从 typed config 设 max_msgs=10，响应 domain/max_msgs）、LIST（total2、names S116/S116B、domains 均 s116-domain）；1 event 与官方一致；官方 async-nats harness 为 355 个，WebSocket 82，lib 76，总 Rust 520。S116 仅 STREAM 四端点与 typed 创建；默认 API 并发可用性由 S117 验证（S117 补齐 JetStream ACCOUNT.INFO 的 domain 投影与默认 API 可用性：候选/参考配置 domain=s117-domain；官方 async-nats 默认 jetstream::new typed 创建 S117 memory stream；默认与 with_domain typed query_account 均 domain=s117-domain、streams=1；原始 $JS.API.INFO 与 $JS.s117-domain.API.INFO 比较 type/domain/domain_present/streams/consumers/api_total；1 event 与官方一致；官方 async-nats harness 为 356 个，WebSocket 83，lib 76，总 Rust 521。S117 仅 ACCOUNT.INFO domain 投影与 STREAM create/默认 API 可用性；未覆盖 /jsz 顶层 domain、/accountz/其他 monitoring stats、账户限制/多账户/tier/advisories/域限定 ACK/deliver/priority/跨域导入导出/mirror alternates/域切换动态重载/consumer DIRECT.GET KV Object Store 端点/file/集群/API 412/并发）；S118 补齐 JetStream ACK v2 回复主题与 v1/v2 ACK 解析：配置 feature_flags.js_ack_fc_v2=true 与 domain=s118-domain 时，官方 async-nats 读取 push delivery 的 message.reply 为 $JS.ACK.s118-domain.szMpdrwD.S118.C1.<delivered>.<sseq>.<cseq>.<ts>.<pending>（workqueue 为 S118WQ.W1），发布空 ACK 后 consumer info ack_floor 1/1、delivered 1/1、num_ack_pending=0；workqueue ACK 后 stream messages=0、first_seq=2、last_seq=1；flag 默认关闭时不设置 domain 的 v1 9-token 主题与 ACK 同样一致；4 events 与官方一致；官方 async-nats harness 为 357 个，WebSocket 84，lib 76，总 Rust 522。S118 仅验证 ACK 主题 v2 生成与 v1/v2 纯 ACK 解析；未覆盖 $JS.FC.* flow control 的 v2 半边、+NXT/NAK/TERM/WPI/ack_wait 重投/@deliver 后缀/扩展主题/动态 flag 重载/多账户/tier/mirror/source/域切换/file/集群/API 412/并发；S119 补齐 JetStream CONSUMER.RESET 单机交付状态重置：官方 async-nats 0.53.0 启用 server_2_14 后使用 typed consumer.reset(Some(2))/reset(None)；S119 stream s119.>，发布 one/two/three；C1 pull all：拉取 one ACK → ack floor 1/1；reset(Some(2)) reset_seq=2，info delivered 1/0、ack floor 1/0、num_pending 2；拉取 two ACK → floor 2/1；reset(None) reset_seq=3，info delivered 2/0、ack floor 2/0、num_pending 1；拉取 three ACK → floor 3/1、num_pending 0；C2 by_start_sequence(2)：原始 reset seq1 报 400/10204 invalid reset: below start seq、reset_seq 0；seq2 成功 reset_seq 2；C3 new：原始 reset seq2 报 invalid reset: not allowed；L1 last_per_subject filter s119.per.>：初始 num_pending 2，拉取 a2(seq6) ACK floor6；原始 reset seq1 报 not allowed；typed reset(None) reset_seq=7，info delivered6/0、ack floor6/0、num_pending1；拉取 b2(seq7) ACK floor7/1、num_pending0；再次 reset(None) reset_seq=8，info delivered7/0、ack floor7/0、num_pending0；3 聚合 events 与官方一致；官方 async-nats harness 为 358 个，WebSocket 85，lib 76，总 Rust 523。S119 仅单账户 memory pull；未单独验证 push reset；未差分 by_start_time below start time、无效 JSON/类型错误、缺失 consumer 超时、null/{}/seq0 等价、扩展 JSON/负数/超大 seq/stream identity 响应头；未覆盖 pending redelivery/ack_wait/NAK、pause/priority/rate limit 交互、多 batch/并发 waiters、file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；S120 补齐 CONSUMER.RESET 边界与 push 重投验证（生产代码沿用 S119）：官方 async-nats 原始请求覆盖 5 种零值（空体/{}/null/seq0/seq:null）reset_seq2、6 种无效 JSON/字段类型 400/10025 且 Go 错误原文一致、by_start_time 起点（消息2时间）下 seq1 报 below start time、seq2 允许、缺失 consumer S120.MISSING 与缺失 stream MISSING.C1 请求 500ms 超时；push P1 发布 four(seq4) ACK 后 reset(Some(4)) 再投递 four/seq4；3 聚合 events 与官方一致；官方 async-nats harness 为 359 个，WebSocket 86，lib 76，总 Rust 524。本轮不新增其他 JetStream 能力；未覆盖 pending redelivery/ack_wait/NAK、pause/priority/rate limit、多 batch/并发 waiters、stream identity、额外未知 JSON 字段、非 500ms 精度超时、file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；v0.505.2 测试稳定性补丁：在 v0.505.1 的 S133 PBO 轮询修复基础上，将 lib 测试 rate_limit_reserved_message_is_persisted_for_restart 的首次交付等待 8s→30s、持久化轮询 10s→30s；生产代码、事件内容与计数不变；v0.505.1 tag run 52721970888 失败于该 lib 测试，main run 52721957981 成功。 v0.505.1 测试稳定性补丁：S133 pull backoff 差分在记录 final_pbo 前有限轮询 CONSUMER.INFO 直到 ack_floor_consumer_seq=5/num_ack_pending=0 等最终状态，消除官方 reference ACK 处理与快照竞态；生产代码、事件内容与计数不变；S133 定向连续 2 次通过。 v0.506.1 测试稳定性补丁：S137 pull request limits 差分在记录 ok_info 前有限轮询 CONSUMER.INFO 直到 delivered/ack_floor=2 与 num_ack_pending=0 等最终状态，消除官方 reference ACK 处理与快照竞态；生产代码、事件内容与计数不变；v0.506.0 tag run 52731448650 失败于该差分，main run 52731440947 成功；S137 定向连续 2 次通过。 v0.508.1 测试稳定性补丁：S79 connz_auth_metadata_and_mqtt_filter 场景在关闭 s79-b 前改为显式 sub.unsubscribe().await + client_b.flush().await 再 drop，消除尽力 UNSUB 与 close 竞态（v0.508.0 main run 52745450495 失败：候选 closed_auth s79-b subscriptions=0，reference=1/["s79.b"]；tag run 52745462431 成功）；生产代码、事件内容与计数不变；S79 定向连续 3 次通过。
S155 补齐 JetStream STREAM.CREATE 请求顶层解码与 name 校验：官方 async-nats 对 memory stream 发送 19 个 raw STREAM.CREATE 探针——2 个成功（ok name/subjects/storage；pedantic:null）与 17 个错误（6 个 10056：name_wrong/name_missing/name_null/empty_body/top_null/empty_object；3 个 name 类型错误 number/bool/array；4 个顶层非对象 array/string/number/bool → 10025 server.StreamConfigRequest；2 个语法错误 x/尾随 x 带 offset；1 个 strict 未知字段 unknown_field → json: unknown field；1 个 pedantic 字符串 → StreamConfigRequest.pedantic of type bool）；1 event 与官方一致；官方 async-nats harness 为 395 个，WebSocket 122，lib 78，总 Rust 562；生产实现 `js_decode_stream_config_request`/`js_stream_create_unknown_field` 与 `js_parse_create` 的 strict/name 校验；未验证 subjects 缺失默认（subjects=name）、subjects 类型/元素/重复/重叠、retention/discard/storage/compression/persist_mode 枚举 RAW 解码、数值/布尔字段类型、嵌套结构、非严格、STREAM.UPDATE、typed async-nats、file/集群、多账户/tier、慢消费者等其余缺口。
S156 补齐 JetStream StreamConfig 集合与枚举字段解码：官方 async-nats 对 memory stream 发送 28 个 raw STREAM.CREATE 探针（8 个成功：retention interest/limits、discard 大写 NEW 与小写 new、compression s2 与转义 s\u0032、persist_mode "" 与 "default"；20 个错误：subjects 非数组 2 与元素非字符串 2、retention 非法/转义/大写/数字 4、discard 非法/转义/数字 3、storage 非法/转义/数字 3、compression 非法/大写/数字 3、persist_mode 非法/转义/数字 3）与 3 个 STREAM.INFO 投影（compression 转义归一化为 s2、discard 大写归一化为 new、persist_mode "" 从 INFO 省略）；1 event 与官方一致；官方 async-nats harness 为 396 个，WebSocket 123，lib 78，总 Rust 563；生产实现 js_validate_stream_create_config_fields：subjects 数组与元素校验、retention/storage/persist_mode RAW 精确匹配、discard RAW 转小写归一化、compression 字符串解码与算法校验、default/空 persist_mode 移除、storage 非法改用上游 10025 枚举文案；未验证 subjects 缺失默认（subjects=name）、重复/重叠 subject、其余字段类型、嵌套结构、非严格、STREAM.UPDATE、typed async-nats、file/cluster、多账户/tier、慢消费者等其余缺口。
S157 补齐 JetStream StreamConfig 标量字段类型解码：官方 async-nats 对 memory stream 发送 39 个 raw STREAM.CREATE 探针（3 个成功：scalars_ok、bools_ok、nulls_ok；36 个错误：description number 1、int 5、int64 6、int32 3、uint64 4、time.Duration 4、bool 13）与 3 个 STREAM.INFO 投影（S157OK/S157B/S157N：合法标量、bool true、全 null 默认归一化）；1 event 与官方一致；官方 async-nats harness 为 397 个，WebSocket 124，lib 78，总 Rust 564；生产实现 js_validate_stream_create_config_fields 末尾 scalar_fields 表：Go string/int/int64/int32/uint64/time.Duration/bool 类型文案、数值转换带原始数字字面量、null 删除键复用默认值；未验证标量 array/object 输入、指数/负数/重复键、metadata/consumer_limits/嵌套结构、subjects 默认、枚举 null、duplicates 与 max_age 语义校验、UPDATE、typed async-nats、file/集群、多账户/tier、慢消费者等其余缺口。
S158 补齐 JetStream StreamConfig 时间字段语义校验：官方 async-nats 对 memory stream 发送 17 个 raw STREAM.CREATE 探针（9 个成功：defaults_ok、max_age_default_dup、dup_within_max_age、min_bounds_ok、long_max_age_default_dup、delete_marker_ok、dup_without_max_age、dup_equals_max_age、delete_marker_deny_purge_ok；8 个错误：max_age 负值/50ms、duplicate_window 负值/2s>max_age 1s/50ms/50ms+max_age、subject_delete_marker_ttl 负值/999999999ns）与 9 个 STREAM.INFO 投影；1 event 与官方一致；官方 async-nats harness 为 398 个，WebSocket 125，lib 78，总 Rust 565；生产实现 js_parse_create 的 max_age/duplicate_window 语义校验与 subject_delete_marker_ttl as_i64 负值/联动归一化；边界见 S158 场景文档。
S159 补齐 JetStream StreamConfig pedantic 模式语义校验：官方 async-nats 对 memory stream 发送 18 个 raw STREAM.CREATE 探针（9 个成功：limits 负值非 pedantic 与 pedantic false 归一化、schedules 非 pedantic、pedantic 显式 duplicate window、pedantic long max_age、pedantic limits 0/-1、pedantic 标记 TTL 具备 TTL/rollup、pedantic schedules 具备 rollup、pedantic 默认值；9 个错误：5 个 limits < -1 pedantic 400/10157、duplicate window 默认小于 max_age pedantic 400/10157、标记 TTL 缺 TTL 与缺 rollup 的 pedantic 500/10052、schedules 缺 rollup 的 pedantic 500/10052）与 9 个 STREAM.INFO 投影；1 event 与官方一致；官方 async-nats harness 为 399 个，WebSocket 126，lib 78，总 Rust 566；生产实现 js_parse_create 读取 pedantic、limits 归一化/10157、duplicate window 默认 pedantic 10157、marker/schedules pedantic 10052；边界见 S159 场景文档。
S160 补齐 JetStream StreamConfig metadata 与 consumer_limits 嵌套解码：官方 async-nats 对 memory stream 发送 24 个 raw STREAM.CREATE 探针（11 个成功：metadata ok/empty/null/null value、consumer_limits ok/partial/empty/null/zero/negative、combined；13 个错误：metadata array/string 与值 number/bool/array/object 6、consumer_limits string/array 2、inactive_threshold string/float 2、max_ack_pending string/float 2、strict 嵌套未知键 1）与 11 个 STREAM.INFO 投影（metadata 存在性/值与 _nats.* 注入、metadata null 值→空串、consumer_limits 子字段值与 null/0 省略、负值保留、null→{}）；1 event 与官方一致；官方 async-nats harness 为 400 个，WebSocket 127，lib 78，总 Rust 567；生产实现 js_validate_stream_create_config_fields 的 metadata/consumer_limits 校验与归一化、js_stream_create_unknown_field 的嵌套未知键扫描；边界见 S160 场景文档。
S161 补齐 JetStream Stream 默认 subjects 与校验：官方 async-nats 对 memory stream 发送 26 个 raw STREAM.CREATE 探针（7 个成功：subjects 缺失/null/空数组默认 [name]、字面量列表、通配符列表、$JS.EVENT.> 与 $SYS.ACCOUNT.> 例外；19 个错误：invalid subject 7（空串/双点/前置点/尾随点/空格/`>` 非末尾/tab）、精确重复 overlap 1、成对重叠 3、`>` no-ack false 1、`>` replicas 2 1、$JS.>/`$JSC.>`/`$NRG.>` 3、`$SYS.>` 1、已有 stream 重叠 2（`>` no_ack true 与 `$SYS.>` no_ack true 被先前 stream 以 400/10065 拦截））与 7 个 STREAM.INFO 投影；1 event 与官方一致；官方 async-nats harness 为 401 个，WebSocket 128，lib 78，总 Rust 568；生产实现 js_parse_create 的 subjects 默认与本地校验、js_is_valid_subject/js_subjects_collide 等 helper、handler 已有 stream 10065 检查；边界见 S161 场景文档。
S162 补齐 JetStream Stream name/description/metadata 长度与 replicas 校验：官方 async-nats 对 memory stream 发送 14 个 raw STREAM.CREATE 探针（5 个成功：short_ok、combined_ok、255 字符 name、4096 description、metadata 值 131055 字节精确边界，另 5 个 STREAM.INFO 投影；9 个错误：bad*name/bad>name 资产名 500/10052、bad\\name/bad/name 路径分隔符 400/10128、256 字符 name 500/10052、4097 description 500/10052、metadata 总长 131073 500/10052、replicas 6 500/10052、replicas -1 400/10133）；1 event 与官方一致；官方 async-nats harness 为 402 个，WebSocket 129，lib 78，总 Rust 569；生产实现 js_parse_create 的路径分隔符/资产名/长度/description/metadata（删除 _nats.level/_nats.ver、计入 _nats.req.level）/replicas 校验；边界见 S162 场景文档。
S163 补齐 JetStream Stream 版本元数据与所需 API level：官方 async-nats 创建 12 个 memory/file 流并查询 12 个 STREAM.INFO（default→0、allow_msg_ttl=true→1、subject_delete_marker_ttl=1s→1、allow_msg_counter=true→2、allow_atomic=true→2、allow_msg_schedules=true→2、allow_batched=true→4、ttl+atomic→2、atomic+batched→4、ttl+schedules→2、file+persist_mode async→2、伪造 metadata {"_nats.level":"9","_nats.ver":"9.9.9","_nats.req.level":"9","team":"s163"}→_nats.level=5、_nats.ver=2.15.4、_nats.req.level=0、team=s163）；1 event 与官方一致；官方 async-nats harness 为 403 个，WebSocket 130，lib 78，总 Rust 570；生产实现 js_required_api_level 扩展为 0/1/2/4 max 语义；边界见 S163 场景文档。
S164 补齐 JetStream Stream 特性约束矩阵与检查顺序：官方 async-nats 对 memory/file JetStream 发送 21 个 raw STREAM.CREATE 探针（5 个成功：discard_new_per_ok、schedules_deny_purge_ok、rollup_allowed_ok、marker_schedules_ok、counter_ok；16 个错误全部 500/10052：sealed_true、mirror_direct_no_mirror、sealed_with_rollup（首错 sealed）、rollup_deny_purge、discard_new_per_no_discard_new、discard_new_per_no_max、counter_discard_new、counter_ttl、counter_schedules、counter_retention、counter_discard_new_per_order（首错 counter）、schedules_discard_new、schedules_discard_and_persist_order（首错 schedules）、persist_async_memory、persist_async_replicas、persist_async_atomic）与 5 个 STREAM.INFO 投影（S164A–E 的 discard/max_msgs_per_subject/discard_new_per_subject/schedules/rollup/deny_purge/marker/allow_msg_ttl/counter/retention）；1 event 与官方一致；官方 async-nats harness 为 404 个，WebSocket 131，lib 78，总 Rust 571；生产实现 js_parse_create 前置 sealed/mirror_direct、counter 前移 discard_new_per、schedules 前移 persist async；边界见 S164 场景文档。
S165 补齐 JetStream StreamConfig placement 解码与 preferred 限制：官方 async-nats 对 memory stream 发送 20 个 raw STREAM.CREATE 探针（8 个成功：cluster C1、tags ["a","b"]、empty object、null、空字符串 cluster/preferred、tags:[]、tags:[null]、tags:null；12 个错误：preferred P1 与 combined preferred 500/10052 preferred server not permitted in placement、placement string/array/number/bool 10025 server.Placement、cluster/preferred number 10025 string、tags string 10025 []string、tags 元素 number/object 10025 StreamConfigRequest.placement.tags.0 string、strict unknown_field 10025 json: unknown field）与 8 个 STREAM.INFO 投影（placement 存在性/对象性、cluster/preferred/tags 值与存在性）；1 event 与官方一致；官方 async-nats harness 为 405 个，WebSocket 132，lib 78，总 Rust 572；生产实现 js_validate_stream_create_config_fields 的 placement 类型校验、js_stream_create_unknown_field 的 placement 嵌套未知键（并修复 consumer_limits 查找提前返回）、js_parse_create 末尾归一化与 preferred 检查；边界见 S165 场景文档。
S232 实现简单 source 流的初始追赶与实时复制：上游 trySetupSourceConsumer 在 origin 建立内部 source consumer，投递时移除旧 Nats-Stream-Source/Nats-Expected-*/Nats-Batch-* 后追加 Nats-Stream-Source：`<originName> <originSeq> > > <orig> <ident8>`（简单 source），ident=getHash(origin.created RFC3339Nano)（sha256 前 8 字节 mod 62）；应用 source filter/transform 后以 processJetStreamMsg(...,0,0,...) 存入目标流（本地连续序号、时间=now）；memory store 更新 SourcesState，sourcesInfo 输出 sources[].seq。候选此前无 source 运行期复制。修复：JsStream 新增运行期 source_seq，source 状态在 seq>0 时输出；新增 js_go_hash8、js_source_output_subject、js_source_header_value、js_source_storage_headers、js_source_store_message、js_source_backfill（CREATE 初始追赶）与 js_propagate_sources（js_store_message 后实时复制并唤醒消费者）。新增 websocket 官方差分 stream_source_runtime_backfill_and_live_copy_match_reference_nats_server（S232，1 normalized event，7 个事件键）：origin S232O 先发布 2 条（s232o.a one、s232o.b two 带 X-Keep:v），创建 source 流 S232D 验证回填 messages=2/sources[0].seq=2；再发布 2 条（s232o.a three、s232o.c four）验证实时复制 messages=4/sources[0].seq=4；读取 seq1..4 比较 subject/payload/X-Keep、state.bytes 与解析后的 Nats-Stream-Source 头（动态 ident 归一化为存在/8 字符长度/分段数）。修复前 3 个事件差异（backfill_state、final_state、source_messages），回退 v0.594.0 源码重现；78 项 stream_（含 S155–S170、S201–S231）与 clippy 通过；仅单机 memory 同账户单 source、无 external/consumer/filter/transform/opt_start 的场景，其余边界见 S232 场景文档。
S231 修正 mirror active 的运行期心跳刷新：上游 sourceInfo.Active=time.Since(si.last)；mirror.last 在 processMirrorMsgs 启动时写入，并在 mirror deliver 内部订阅回调每次投递（含 1 秒 Heartbeat 空闲控制消息）后刷新，因此健康 mirror 空闲时 active 持续 <1s、消息到达接近 0；候选此前以距流创建时间近似且不随消息重置。修复：JsStream 新增 mirror_last_active 与 mirror_activity_origin（文件加载/新建 None）；STREAM.CREATE 回填后设置两者=now；js_propagate_mirrors 成功复制后更新 mirror_last_active=now；js_mirror_active_ns 返回 min(距 last 纳秒, 距 origin 纳秒 % 1s)，缺失 -1；sources active 仍为创建时间近似。新增 websocket 官方差分 stream_mirror_active_resets_on_message_matches_reference_nats_server（S231，1 normalized event，6 个事件键）：空闲 1.3s/发布一条消息并复制后/再空闲 1.2s 三时点比较 active_over_1s、消息与状态；参考约 174ms/0.5ms/216ms 均 <1s，修复前候选约 1.3s/1.3s+/2.5s 均 >1s；修复前 3 个事件差异，回退 v0.593.0 源码重现；77 项 stream_（含 S155–S170、S201–S230）与 clippy 通过；仅单机 memory 同账户非 external mirror 的健康三时点，source active 运行期、心跳停滞/相位精度、file/集群/重启等边界见 S231 场景文档。
S230 验证 mirror 的 opt_start_seq、opt_start_time、多个 subject_transforms、origin 删除空洞与追赶后实时复制；无生产源码改动（v0.592.0 源码直接通过）。上游 trySetupMirrorConsumer 在 mirror 首次建立且状态为空时使用 OptStartSeq/DeliverByStartSequence 或 OptStartTime/DeliverByStartTime；首条消息 origin 序号 >1 时 processJetStreamMsg 以 sseq-1 在空 store 上 Compact 调整起始序号，first_seq=首条匹配消息 origin 序号；origin 删除消息不投递，后续 sseq 跳变由 skipMsgs 跳过空洞；subject_transforms 全部 src 作为内部消费者过滤，命中后首个匹配 transform 改写 subject，后续发布继续同样处理。新增 websocket 官方差分 stream_mirror_opt_start_transforms_deleted_gaps_match_reference_nats_server（S230，1 normalized event，10 个事件键）：origin S230O 发布 seq1..5 后删除 seq2，创建 S230S（opt_start_seq=3）、S230T（两个非重叠 transform）、S230U（opt_start_time=seq3 时间），再发布 seq6；最终三者 messages=4、last_seq=6，S230T 只存 seq1/3/5/6 并变换为 s230x.a/b；首次探针仅 mirror_creates 因动态时间字符串不同，归一化 opt_start_time 为非空布尔后零差异；76 项 stream_（含 S155–S170、S201–S229）通过；仅单机 memory 同账户非 external mirror 的这些起始/变换/删除空洞场景，其他边界见 S230 场景文档。
S229 修正并差分验证 mirror 的 filter、subject_transforms、limits 与链式复制语义：上游 processInboundMirrorMsg 以 processJetStreamMsg(subj, _EMPTY_, hdr, msg, sseq-1, ts, ...) 存储，mirror 消息序号对齐 origin 序列，过滤器/删除造成的空洞由 skipMsgs 跳过（state.messages 可小于 last_seq-first_seq+1）；trySetupMirrorConsumer 在无显式 filter 且存在 subject_transforms 时用 transform 源作为内部消费者过滤，只有匹配 transform 源的消息才进入 mirror。候选 S227/S228 用连续本地序号存储、并对 transform mirror 复制所有消息。修复：js_mirror_backfill 以 origin message.seq 存储、transform 非空须有匹配、limits 修剪后重算首末；js_mirror_copy_message 新增 origin_seq（过期忽略、transform 无匹配返回 None、以原序号存储）；js_propagate_mirrors/JsMirrorQueueItem 携带 seq 并传入 js_store_message 的 origin 序号。新增 websocket 官方差分 stream_mirror_filter_transform_limits_and_chain_match_reference_nats_server（S229，1 normalized event，11 个事件键）：filter mirror F 4 条(seq1,3,5,6)、transform mirror T 仅 seq4 为 s229t.out、max_msgs=2 的 L 保留 seq5/6、C1/C2 各 6 条（先回填后实时）；修复前 3 个事件差异（filter_messages、transform_messages、final_states），回退 v0.591.0 源码重现；75 项 stream_（含 S155–S170、S201–S228）与 clippy 通过；仅单机 memory 同账户非 external mirror 的单级 filter/单 transform/max_msgs/两级链式，其他边界见 S229 场景文档。
S228 补齐 mirror 已存在后 origin 后续发布的实时复制：上游内部 mirror consumer 持续订阅 origin，每条新消息经 processInboundMirrorMsg 校验 delivery sequence、应用 subject transform 并以 processJetStreamMsg 保留原 subject/headers/payload 与 origin 时间戳存入 mirror，分配本地连续序号、更新 lag 并服务 mirror 消费者；候选 S227 只实现创建时初始追赶。修复：抽取 js_trim_stream_limits（max_msgs_per_subject/max_msgs/max_bytes，移除消息时终结 pending）；新增 js_mirror_copy_message（非 external mirror 且 name==origin，filter_subject 与首个 subject_transform，next_seq 本地 seq，复制 data/headers/time，更新 last_seq/last_ts，limits 修剪并重算 first_seq/first_ts）与 js_propagate_mirrors（队列+visited 广度优先，上限 64，js_push_new_messages + js_service_pull_waiters_for_stream 唤醒 mirror 消费者，目标入队支持链式 mirror）；js_store_message 成功存储并构造 JsStoreOutcome 后调用传播再返回。新增 websocket 官方差分 stream_mirror_live_copy_matches_reference_nats_server（S228，1 normalized event，6 个事件键）：先建 origin S228O 与 mirror S228M，再发布 one、two(X-Keep:v)、three，轮询 messages=3，STREAM.MSG.GET seq1..3 比较 subject/base64 data/hdrs，并比较 origin/mirror 创建、发布与 state 摘要；修复前 2 个事件键差异（mirror_info、mirror_messages），回退 v0.590.0 源码重现；74 项 stream_（含 S155–S170、S201–S227）与 clippy 通过；仅单机 memory 同账户非 external mirror 的后续发布实时复制，source 运行期、内部 mirror consumer 可见性、interest retention、链式 mirror、filter/transform/limits、file、集群/重启等边界见 S228 场景文档。
S227 补齐 mirror 流创建时对 origin 既有消息的初始追赶：上游 setupMirrorConsumer 在 origin 建立内部消费者（默认 DeliverAll 或 opt_start_seq/time），processInboundMirrorMsg 以原 subject/headers/payload 与 origin 时间戳逐条存储并分配本地连续序号，消费者建立异步延迟约 100–200ms；候选此前完全未实现 mirror 运行期复制，origin 有消息后创建 mirror 始终为空。修复：新增 js_mirror_backfill，在 STREAM.CREATE 构造 JsStream 后、生成响应前，对 config.mirror 无 external 且 origin 存在的流遍历 origin.messages，按 opt_start_seq/time 与 filter_subject 过滤、subject_transforms 首个匹配变换，复制 data/headers/time 并分配本地连续 seq，支持基础 max_msgs_per_subject/max_msgs/max_bytes 淘汰并重算 first/last seq/ts 与 next_seq。新增 websocket 官方差分 stream_mirror_initial_backfill_matches_reference_nats_server（S227，1 normalized event，6 个事件键）：origin 发布 one、two(X-Keep:v)、three 后创建 memory mirror，轮询 INFO messages=3，比较 state/mirror 顶层对象与 MSG.GET seq1..3 的 subject/base64 data/hdrs；修复前 2 个事件差异（mirror_info、mirror_messages），回退 v0.589.0 源码重现；73 项 stream_（含 S155–S170、S201–S226）与 clippy 通过；仅单机 memory 同账户非 external mirror 初始追赶，实时复制、source 运行期、内部消费者可见性、opt_start/filter/transform/limits 差分、file、集群/重启等边界见 S227 场景文档。
S226 补齐配置型 mirror/sources 流在 STREAM.CREATE/INFO/UPDATE/LIST 响应中的顶层运行时状态投影：上游 StreamInfo 通过 mset.mirrorInfo()/mset.sourcesInfo() 输出 mirror/sources（name、lag、active、可选 filter_subject、subject_transforms、external），普通流省略；候选 js_stream_info 此前完全省略这两个对象。修复：新增 js_stream_source_active_ns（由 stream.created 计算非负纳秒，失败 -1）、js_stream_source_external（api/deliver 缺省空串）与 js_stream_source_status（name、lag=0、active，按存在性输出 filter_subject/subject_transforms/external）；js_stream_info 在 mirror 为对象时附加 mirror、sources 非空时附加 sources，CREATE/INFO/UPDATE/LIST 统一生效。新增 websocket 官方差分 stream_source_status_matches_reference_nats_server（S226，1 normalized event，14 个事件键）：origin S226O 无字段；mirror S226M（filter）、source S226S（filter）、transform source S226T（subject_transforms）各记录 CREATE/INFO/UPDATE/LIST 顶层摘要；修复前 12 个事件键差异（三流 12 键），回退 v0.588.0 源码重现；72 项 stream_（含 S155–S170、S201–S225）与 clippy 通过；仅单机 memory 无消息配置型流，运行期复制/溯源、lag、seq、error、external 转发、多 source、file、集群/重启等边界见 S226 场景文档。
S225 补齐限速消费者 burst 的 MaxPayload 回退：上游 setRateLimit burst 顺序为 stream MaxMsgSize>0 → 账户 mpay>0 → 服务器 MaxPayload → MAX_PAYLOAD_SIZE；候选消费者创建、rate_limit 更新与 STREAM.UPDATE max_msg_size 刷新三处都硬编码 1MiB 回退，忽略 max_payload。修复：新增 js_consumer_rate_burst(max_msg_size, max_payload)（>0 优先、否则 max_payload>0、否则 1,048,576），三处统一调用并传入 shared.config.max_payload。新增 websocket 官方差分 stream_update_max_msg_size_max_payload_fallback_matches_reference_nats_server（S225，1 normalized event，10 个事件键）：max_payload=512；A UPDATE 省略 max_msg_size 回退 512 后 2 秒窗口 9 条（修复前1MiB放行10条）；B 显式 max_msg_size=1000 优先 10 条；修复前 1 个差异（a_fetch_count），回退 v0.587.0 源码重现；71 项 stream_（含 S155–S170、S201–S224）与 clippy 通过；Rust 633→634、参考 467/1113→468/1114（official 464→465 + raw3）、224→225 场景、1120→1125 图；其余边界见 S225 场景文档。
S224 补齐 STREAM.UPDATE 改变 max_msg_size 时刷新限速消费者 burst：上游 updateWithAdvisory 在 max_msg_size 变化时遍历消费者调用 setRateLimit；rate_limit_bps>0 时以 stream MaxMsgSize 重算 burst（否则账户 mpay/MaxPayload），已有 limiter 原地 SetBurstAt 保留 tokens、不重新灌满。候选此前只在消费者创建或其 rate_limit 变化时设置 burst。修复：UPDATE 提交前比较旧/新 max_msg_size 并计算 new_rate_burst（>0 否则 1MiB）；取得可变 stream 后遍历 consumers，仅 rate_limit_bps>0；tokens 未初始化则先设为旧 burst 并刷新 last_refill，再写入新 burst，已有 tokens/rate_bps 保留。新增 websocket 官方差分 stream_update_max_msg_size_rate_burst_matches_reference_nats_server（S224，1 normalized event，20 个事件键）：A 1000→100 降 burst 2 秒窗口仅 1 条（候选旧 burst 6 条）；B 100→1000 保留 tokens 仍 1 条；修复前 1 个差异（a_fetch_count），回退 v0.586.0 源码重现；70 项 stream_（含 S155–S170、S201–S223）与 clippy 通过；Rust 632→633、参考 466/1112→467/1113（official 463→464 + raw3）、223→224 场景、1115→1120 图；其余边界见 S224 场景文档。
S223 补齐 STREAM.UPDATE 切到 interest 且存在消费者时的历史消息兴趣清理：上游 updateWithAdvisory 在有消费者时不执行 S222 的无消费者 Compact，而是更新 consumer retention 并调用 checkStateForInterestStream，按 ACK floor、delivered/pending、filters 同步兴趣状态并移除已满足条件的历史消息，pending/未 ACK 保留。候选此前只在后续 ACK 路径清理。修复：将原 interest 清理逻辑抽取为 js_prune_interest_messages(stream)（匹配消费者均满足 ack_floor>=seq 或 delivered>=seq 且非 pending 才移除，并重算 first_seq/first_ts）；原 ACK 路径继续调用；UPDATE 在 S222 compact 分支后、未执行无消费者 Compact 且 retention_changed_to_interest 时调用。新增 websocket 官方差分 stream_update_interest_ack_floor_matches_reference_nats_server（S223，1 normalized event，26 个事件键）：limits 流发布 3 条、fetch 并 ACK seq1 后切 interest → messages=2、first_seq=2、last_seq=3；无 ACK 保持 3；pending 未 ACK 保持 3；修复前 2 个差异（a_update_interest、a_info_after），回退 v0.585.0 源码重现；69 项 stream_（含 S155–S170、S201–S222）与 clippy 通过；Rust 631→632、参考 465/1111→466/1112（official 462→463 + raw3）、222→223 场景、1110→1115 图；其余边界见 S223 场景文档。
S222 补齐 STREAM.UPDATE retention 切换为 interest 且无消费者时的消息清空：上游 updateWithAdvisory 在新 retention=interest、消费者为空且 state.Msgs>0 时调用 store.Compact(lastSeq+1)，清空消息并置 FirstSeq=LastSeq+1、FirstTime 零，保留 LastSeq；有消费者时不清理而更新消费者 retention/兴趣状态，interest→limits 不清空。候选此前只保存配置，state 未清理。修复：retention 解析处计算拥有布尔 retention_changed_to_interest；UPDATE 校验后判断 consumers.is_empty() && !messages.is_empty()；取得可变 stream 后 messages.clear、first_seq=last_seq+1、first_ts=None。新增 websocket 官方差分 stream_update_retention_transition_matches_reference_nats_server（S222，1 normalized event，20 个事件键）：limits→interest 无消费者发布 seq1/2 后清空；有 durable consumer 与 interest→limits 均保留 messages=2；修复前 2 个差异（a_update_interest、a_info_after），回退 v0.584.0 源码重现；68 项 stream_（含 S155–S170、S201–S221）与 clippy 通过；Rust 630→631、参考 464/1110→465/1111（official 461→462 + raw3）、221→222 场景、1105→1110 图；其余边界见 S222 场景文档。
S221 补齐 STREAM.CREATE/UPDATE 显式内存与存储资源限额：上游 checkAllLimits→checkBytesLimits 按显式 jetstream.max_memory_store/max_file_store 与现有流正 max_bytes 的 memReserved/storeReserved 检查服务器预留；CREATE 加新流 max_bytes（负值在检查中按 1 字节），UPDATE 只加 max(新,0)-max(旧,0) 的非负差额；超限返回 500/10028 或 500/10047 且在保存前返回。候选此前仅投影限额。修复：新增 js_validate_stream_server_limits(kind, config, streams, replaced, shared)，按 storage 选择显式限额，用 js_reserved_bytes 与 create/update add_bytes 规则；CREATE 在跨流校验后、插入 JsStream 前调用；UPDATE 在 S218/S219 校验后、提交前调用；失败不创建/不写入。新增 websocket 官方差分 stream_create_update_resource_limits_match_reference_nats_server（S221，1 normalized event，16 个事件键）：memory 100/file 150 下 CREATE 超限、精确补满、省略 max_bytes 1 字节、UPDATE 上调拒绝与 INFO 不变、同值控制；修复前 10 个差异（5 个探针与 5 个 INFO/404），回退 v0.583.0 源码重现；67 项 stream_（含 S155–S170、S201–S220）与 clippy 通过；Rust 629→630、参考 463/1109→464/1110（official 460→461 + raw3）、220→221 场景、1100→1105 图；其余边界见 S221 场景文档。
S220 补齐 STREAM.UPDATE sources 语义校验：上游 jsStreamUpdateRequest/checkStreamCfgLocked 对 sources 检查 schedules 冲突 10187、name 10141、composeIName 重复 10140、filter+transforms 10144、filter/src 非法 subject 10145、ValidateMapping 10146、transform 重叠 10147、consumer 10215、composeCName 重复 10216。候选 CREATE 的 js_parse_create 已调用 js_validate_stream_source_semantics，UPDATE 只类型校验后合并，非法 sources 可写入。修复：UPDATE 在合并/规范化/对象字段校验后、duplicate_window/schedules 自动归一化前调用同一函数（kind=stream_update_response），错误直接返回且不提交；S218/S219/S217 与其他 UPDATE/CREATE 语义不变。新增 websocket 官方差分 stream_update_source_semantics_matches_reference_nats_server（S220，1 normalized event，34 个事件键）：10 个独立流覆盖 10 类非法 source UPDATE 与 INFO 不变、合法 source 更新控制；修复前 20 个差异（10 个 UPDATE 与 10 个 INFO），回退 v0.582.0 源码重现；66 项 stream_（含 S155–S170、S201–S219）与 clippy 通过；Rust 628→629、参考 462/1108→463/1109（official 459→460 + raw3）、219→220 场景、1095→1100 图；其余边界见 S220 场景文档。
S219 补齐 STREAM.UPDATE subjects 与同账户其他流重叠校验：上游 updateWithAdvisory 在 configUpdateCheck 与 consumer limits 检查后、应用配置前调用 jsa.subjectsOverlap(cfg.Subjects, mset)，遍历其他流（排除自身）并做 SubjectsCollide，重叠返回 400/10065 `subjects overlap with an existing stream`；移除 mirror 提升时同样检查。候选此前只在 CREATE 检查，UPDATE 可写入重叠 subjects，mirror 提升也可绕过。修复：新增 js_stream_subjects_overlap_existing(subjects, streams, exclude) helper；CREATE 调 exclude=None，UPDATE 在 S218 共享跨流校验通过后用最终 config 的 subjects 调 helper 并 exclude=Some(name)，重叠返回 stream_update_response 400/10065 且不提交，通过后写入 subjects/config。新增 websocket 官方差分 stream_update_subject_overlap_matches_reference_nats_server（S219，1 normalized event，17 个事件键）：精确/子集重叠拒绝与 INFO、自身同 subjects 控制、mirror 移除提升重叠拒绝与合法提升控制；修复前 6 个差异（3 个 UPDATE 与 3 个 INFO），回退 v0.581.0 源码重现；65 项 stream_（含 S155–S170、S201–S218）与 clippy 通过；Rust 627→628、参考 461/1107→462/1108（official 458→459 + raw3）、218→219 场景、1090→1095 图；其余边界见 S219 场景文档。
S218 补齐 STREAM.UPDATE 跨流校验：上游 jsStreamUpdateRequest 先 checkStreamCfg，mset.updatePedantic → configUpdateCheckLocked 再 checkStreamCfgLocked，故 UPDATE 同样执行 mirror/source max_msg_size、mirror_direct、external delivery/api 前缀与 source/mirror 环检查。候选此前仅 CREATE 调用 js_validate_stream_cross_stream，UPDATE 未调用（S217 仅补 mirror_direct），可降低限值、加入非法/重叠前缀、闭合 source 环且失败前已改配置。修复：共享函数增加 kind 参数（CREATE=stream_create_response，UPDATE=stream_update_response）；UPDATE 以只读旧 stream 完成既有合并、默认化、S201–S217 校验与 mirror_direct 归一化，再用最终 config/subjects 调用共享校验；失败直接返回且不提交，成功后重新取得可变 stream 写入。新增 websocket 官方差分 stream_update_cross_stream_validation_matches_reference_nats_server（S218，1 normalized event，23 个事件键）：mirror/source 限值拒绝与 INFO 不变、external delivery 通配/重叠拒绝、source 环拒绝、合法 mirror 更新控制；修复前 10 个差异（5 个 UPDATE 与 5 个 INFO），回退 v0.580.0 源码重现；64 项 stream_（含 S155–S170、S201–S217）与 clippy 通过；Rust 626→627、参考 460/1106→461/1107（official 457→458 + raw3）、217→218 场景、1085→1090 图；其余边界见 S218 场景文档。
S217 修复 STREAM.UPDATE mirror_direct 与 origin allow_direct 归一化：上游 checkStreamCfgLocked 对非 external mirror 查同账户 origin，pedantic 下请求 mirror_direct 与 origin.AllowDirect 不一致 → 400/10157 `pedantic mode: origin stream has direct get set, mirror has it disabled`，随后无条件 cfg.MirrorDirect=origin.AllowDirect；origin 不存在保留请求值。UPDATE 请求 bool 省略为 false，configUpdateCheck 仅比较 Mirror 对象，所以非 pedantic UPDATE 可更新为 origin 当前值。候选此前 UPDATE 保留旧 mirror_direct、不重算也无 pedantic 校验。修复：取可变 stream 前从请求 mirror（非 external 且 name 存在）查 origin 得 update_mirror_direct_expected；mirror_direct 加入 UPDATE 省略清除列表并默认 false；expected 存在时按 update_pedantic 比较请求值与期望（不一致 400/10157 原文案），通过后写入 expected；mirror 不可变检查与其他路径及 CREATE 路径不变。新增 websocket 官方差分 stream_update_mirror_direct_normalization_matches_reference_nats_server（S217，1 normalized event：S217O allow_direct true→false→true + S217M mirror 更新，pedantic true/false、显式 true/省略、INFO before/after/final）；修复前 4 个差异（m_nonpedantic_omit_to_false、m_pedantic_omit_vs_origin_true、m_pedantic_true_vs_origin_false、mirror_info_after_false），回退 v0.579.0 源码重现；63 项 stream_（含 S155–S170、S201–S216）与 clippy 通过；Rust 625→626、参考 459/1105→460/1106（official 456→457 + raw3）、216→217 场景、1080→1085 图；其余边界见 S217 场景文档。
S216 修复 STREAM.UPDATE 嵌套类型错误的原始字段拼写：Go UnmarshalTypeError.Field 保留请求原始键拼写并逐层拼接路径与数组索引：placement.Preferred/Cluster/Tags/Tags.0、subject_transform.Src/Dest、republish.Headers_Only/Src、consumer_limits.Max_Ack_Pending/Inactive_Threshold、metadata.Num；错误 400/10025 且保存前返回。候选 S214 解码规范为小写，validator 错误文案固定规范路径，混合大小写嵌套类型错误不符。修复：新增 js_stream_config_field_path_display(raw_request, path)，按大小写不敏感匹配顶层键、解析原始 JSON 逐层保留原始键与数组索引，缺失回退规范路径；validator 的 metadata/consumer_limits/placement/subject_transform/republish 字段与容器类型错误文案改用显示路径；语义仍用规范键，S212–S215 行为不变。新增 websocket 官方差分 stream_update_nested_type_error_spelling_matches_reference_nats_server（S216，1 normalized event：S216A 11 类型错误探针——placement Preferred/Cluster/Tags/Tags.0、subject_transform Src/Dest、republish Headers_Only/Src、consumer_limits Max_Ack_Pending/Inactive_Threshold、metadata.Num 与 final INFO）；修复前 10 个差异（u01–u10；u11 metadata.Num 原本匹配），回退 v0.578.0 源码重现；62 项 stream_（含 S155–S170、S201–S215）与 clippy 通过；Rust 624→625、参考 458/1104→459/1105（official 455→456 + raw3）、215→216 场景、1075→1080 图；其余边界见 S216 场景文档。
S215 修复 STREAM.UPDATE 非 strict 嵌套未知字段回退：上游 unmarshalRequest 先 DisallowUnknownFields，失败且 jetstream.strict=false 时回退 json.Unmarshal，Go 标准解码忽略所有层级未知字段且不写入 struct/响应，已知字段仍类型校验与大小写折叠；metadata 任意键合法，consumer_limits 未知键跳过。候选 S212 非 strict 只过滤顶层未知键，S214 规范化嵌套已知键但保留未知嵌套键并保存。修复：共享解码器顶层只保留允许字段；js_canonicalize_ascii_keys 只插入允许结构体字段，placement/subject_transform/republish/consumer_limits/mirror/sources 及 transforms/external/consumer 子对象未知键丢弃；strict 仍扫描原始 payload 报 400/10025，S212–S214 行为不变。新增 websocket 官方差分 stream_update_nonstrict_nested_unknown_fields_match_reference_nats_server（S215，1 normalized event）：strict=false 服务上 S215A 8 探针——顶层 Unknown_Field、Placement.Cluster+Bogus、Subject_Transform.Src/Dest+Bogus、Republish.Src/Dest+Bogus、Consumer_Limits.Max_Ack_Pending+Bogus、全部嵌套含 Bogus、已知 placement.preferred=7 与 consumer_limits.max_ack_pending="x" 类型错误 + final INFO；修复前 5 个差异（final_info、u02/u03/u04/u06；u01/u05/u07/u08 原本匹配），回退 v0.577.0 源码重现；61 项 stream_（含 S155–S170、S201–S214）与 clippy 通过；Rust 623→624、参考 457/1103→458/1104（official 454→455 + raw3）、214→215 场景、1070→1075 图；其余边界见 S215 场景文档。
S214 修复 STREAM.UPDATE 嵌套对象字段名大小写不敏感：Go encoding/json 对每层结构体 ASCII case-fold，Placement.Cluster/Tags/Preferred、SubjectTransform.Src/Dest、RePublish.Src/Dest/Headers_Only、StreamConsumerLimits.Max_Ack_Pending/Inactive_Threshold、StreamSource 及其 subject_transforms/external/consumer 子键合法并规范输出。Placement.Preferred 非空 → 500/10052；Tags[null] → [""]；consumer_limits 零值省略；transform/republish 经对象校验。候选 S213 只规范化顶层键，嵌套混合大小写被忽略或保留原拼写。修复：新增 js_canonicalize_ascii_keys；js_canonicalize_stream_source 递归规范化 source/transforms/external/consumer；js_canonicalize_stream_config_nested 规范化 placement/subject_transform/republish/consumer_limits/mirror/sources，并在共享解码器顶层规范化后调用；未知键保留原文供 strict 扫描。新增 websocket 官方差分 stream_update_nested_field_case_matches_reference_nats_server（S214，1 normalized event：S214A 9 探针——Placement.Cluster/Tags/Preferred、Subject_Transform.Src/Dest、Republish.Src/Dest/Headers_Only、Consumer_Limits.Max_Ack_Pending/Inactive_Threshold、Tags[null]、全部混合与 final INFO）；修复前 10 个差异（final_info + u01–u09），回退 v0.576.0 源码重现；60 项 stream_（含 S155–S170、S201–S213）与 clippy 通过；Rust 622→623、参考 456/1102→457/1103（official 453→454 + raw3）、213→214 场景、1065→1070 图；其余边界见 S214 场景文档。
S213 修复 STREAM.UPDATE 顶层字段名大小写不敏感与 name 长度边界：Go encoding/json 对 StreamConfigRequest 字段做 ASCII 大小写折叠匹配，Name/Subjects/Storage/Max_Msgs/Max_Consumers/Pedantic 等混合大小写键合法且生效；类型错误文案保留请求原始键拼写（.Name/.Pedantic/.Subjects/.Max_Msgs），strict 未知字段保留原键名（Unknown_Field）；name 256 → 500/10052 too long，255 不匹配 → 400/10056，含 `/` → 500/10052 required。候选此前只在白名单大小写不敏感，读取/合并只认小写键，导致混合大小写字段被忽略、类型校验绕过或 name required 误报。修复：顶层白名单改为 js_stream_config_top_field 返回规范名（eq_ignore_ascii_case），共享解码器规范化已知顶层键、未知键保留原文；新增 js_stream_config_field_display 从原始有序请求恢复显示拼写，用于 name/pedantic 与共享 validator 的 subjects/标量错误；未知字段扫描仍读原始 payload。新增 websocket 官方差分 stream_update_case_insensitive_fields_matches_reference_nats_server（S213，1 normalized event：S213A 12 个 UPDATE 探针——混合大小写合法、Unknown_Field、Name=7、Pedantic string、Subjects string、Retention/Storage bogus、Max_Msgs string、Name 256/255/分隔符、混合大小写 Pedantic=true+Max_Msgs=10 与 final INFO）；修复前 11 个差异（final_info、u01、u03–u10、u12；u02/u11 原本匹配），回退 v0.575.0 源码重现；59 项 stream_（含 S155–S170、S201–S212）与 clippy 通过；Rust 621→622、参考 455/1101→456/1102（official 452→453 + raw3）、212→213 场景、1060→1065 图；其余边界见 S213 场景文档。
S212 修复 STREAM.UPDATE 请求严格解码与字段类型校验：上游 StreamConfigRequest 通过 DisallowUnknownFields 解码，strict 下顶层/嵌套未知字段 400/10025 unknown field；Go 标量/枚举/容器/嵌套类型错误按原文案 10025；顶层 array/string/number/bool 为 10025 server.StreamConfigRequest，null 解码为零请求后 name 校验 500/10052；语法错误带 offset/unexpected EOF；name 类型 10025、缺失/非法 500/10052、合法不匹配 400/10056；null 标量为零值（max_msgs null→-1）、discard 小写、persist_mode default 省略。候选 UPDATE 此前用通用 Value，未知字段并入 config、类型错误接受或误报、name 类型/不匹配错误码不符、顶层/语法错误返回 10003、name required 反斜杠多转义。修复：泛化 js_decode_stream_config_request_for_kind，UPDATE 用 stream_update_response；strict 调 js_stream_create_unknown_field，非 strict 过滤顶层未知键；先校验 name/pedantic 类型再复用 js_validate_stream_create_config_fields；随后 name 资产名/255/subject 匹配并修正文案。新增 websocket 官方差分 stream_update_request_decode_types_matches_reference_nats_server（S212，1 normalized event：S212A 22 个 UPDATE 探针——未知字段/嵌套未知、name number/mismatch、pedantic string、max_msgs string、max_consumers 1.5、allow_msg_ttl number、subjects string、retention/storage bogus、metadata.num number、consumer_limits string/unknown、placement.preferred number、republish.headers_only string、max_msgs null、discard NEW、persist_mode default、语法错误、顶层 array/null 与 final INFO）；修复前 23 个差异（22 探针 + final_info），回退 v0.574.0 源码重现；58 项 stream_（含 S155–S170、S201–S211）与 clippy 通过；Rust 620→621、参考 454/1100→455/1101（official 451→452 + raw3）、211→212 场景、1055→1060 图；其余边界见 S212 场景文档。
S211 修复 STREAM.CREATE first_seq 初始序列与 UPDATE 配置归一化：上游 StreamConfig.FirstSeq（uint64, omitempty）对空 store 在 N>0 时初始化 first=N/last=N-1/next=N，首条发布从 N 开始；0/缺省在 config 省略且默认 0/0/1；mirror N>0 的 400/10143 由 S170 保留；UPDATE 只改配置不重置已存在 store 状态。候选 Create 固定 0/0/1、显式 0 保留 config、UPDATE 保留旧 first_seq。修复 js_parse_create 移除 null/0 first_seq，CREATE handler 按最终 N 设置 JsStream 的 first/last/next（memory 与 file 共用，file 快照沿用字段），UPDATE 将 first_seq 纳入省略清除列表并在合并后移除 null/0，非零仅写 config。新增 websocket 官方差分 stream_first_seq_initial_sequence_matches_reference_nats_server（S211，1 normalized event：S211A memory first_seq=100 的 CREATE/INFO、发布 seq100/101、UPDATE 省略与显式500 的 config/state、后续 seq102/103；S211B 显式0；S211C first_seq=1；S211F file first_seq=50 发布 seq50/51 与 bytes）；修复前 22 个差异，回退 v0.573.0 源码重现；57 项 stream_（含 S157/S158/S159/S170/S209/S210）与 clippy 通过；Rust 619→620、参考 453/1099→454/1100（official 450→451 + raw3）、210→211 场景、1050→1055 图；其余边界见 S211 场景文档。
S210 修复 STREAM.UPDATE pedantic 的 marker TTL/rollup 与 schedules/rollup 依赖校验，并让 CREATE/UPDATE duplicate_window 默认/验证遵循服务端 `jetstream.limits.duplicate_window`：CREATE/UPDATE 无 mirror/sources 且 duplicate 缺省/0 时先以 min(2m, limit) 为 maxWindow，2m>limit 且 pedantic → 400/10157 duplicate window limits are higher than current limits，否则压到 limit；max_age<maxWindow 且 pedantic → 400/10157 duplicate window cannot be bigger than max age，否则取 max_age；默认/显式窗口超过 limit → 500/10052 duplicates window can not be larger then server limit of 30s（Go duration），显式非零窗口不进默认分支。UPDATE marker TTL>0 缺 allow_msg_ttl/allow_rollup_hdrs 在 pedantic 分别返回 500/10052 原文案，schedules 缺 rollup 同样报错；非 pedantic 自动启用并清 deny_purge。新增 websocket 官方差分 stream_update_pedantic_and_duplicate_window_limits_match_reference_nats_server（S210，limit=30s：c0 CREATE 显式 60s、c1 默认 30s、c2 pedantic max_age=10s 省略 duplicate、u1-u5 marker/schedules、u6-u8 UPDATE + INFO）；1 normalized event 与官方一致；修复前 13 个差异，回退 v0.572.1 源码重现；56 项 stream_、S158/S159、S209、jetstream limits 配置回归与 clippy 通过；Rust 618→619、参考 452/1098→453/1099（official 449→450 + raw3）、209→210 场景、1045→1050 图；其余边界见 S210 场景文档。
v0.572.1 测试稳定性补丁（无生产变更）：v0.572.0 标签 CI run 53155909368 在 S115 暂停恢复差分失败（参考 pull_later 408、push_later 空，候选恢复交付）；同提交 main CI run 53155901656 成功。S115 测试在暂停期间无交付断言后轮询 P1/C1 的 CONSUMER.INFO 直到 paused 非 true，再向两个 filter 发布 wake 消息触发交付循环；保留暂停抑制与到期后交付 pull-one/push-one 的断言。定向连续3次通过（约10.7s/次）；Rust 618、参考 452/1098、209场景/1045图不变。
S209 修复 STREAM.UPDATE 忽略 pedantic 标志并把它合并进 config 的问题：UPDATE 解析顶层 pedantic 为 update_pedantic、合并时跳过 pedantic；pedantic 下五个限制（max_msgs/max_msgs_per_subject/max_bytes/max_msg_size/max_consumers）<-1 返回 400/10157 原文案、缺省 duplicate_window 且 max_age 在 (0,2m) 且无 mirror/sources 返回 400/10157、对象校验传入 update_pedantic 使 republish 空源/implicit pedantic 分支生效。新增 websocket 官方差分 stream_update_pedantic_mode_matches_reference_nats_server（S209A 九个 pedantic 探针：合法 max_msgs=10、五个越界限制、默认 duplicate、republish 空源/implicit；UPDATE+INFO）；1 normalized event 与官方一致；修复前 10 个差异，回退 v0.571.0 源码重现同样 10 个差异；11 项 STREAM.UPDATE、3 项 mirror/source 回归、S198、jetstream 20 项、S166/S167/S168 创建回归与 clippy 通过；Rust 617→618、参考 451/1097→452/1098（official 448→449 + raw3）、208→209 场景、1040→1045 图；其余边界见 S209 场景文档。
S208 修复 STREAM.UPDATE 缺少 placement/subject_transform/republish 校验与规范化的问题：新增 js_validate_stream_object_fields（从创建路径复制现有逻辑，创建路径不变），UPDATE 在 S203/S204 默认化与 S207 副本校验后调用，校验 transform 非法源（400/10155）、映射错误（400/10156）、republish 目标循环/映射非法（500/10052）、placement preferred 非空（500/10052），清理空 placement 字段/对象并归一化 republish src/dest。新增 websocket 官方差分 stream_update_object_field_validation_matches_reference_nats_server（S208A 七个 UPDATE 探针：p1 preferred、p2 空 placement、p7 合法 tags、p3 transform 非法源、p4 非法目标、p5 republish 循环、p6 republish 非法映射；UPDATE+INFO）；1 normalized event 与官方一致；修复前 7 个差异，回退 v0.570.0 源码重现同样 7 个差异；10 项 STREAM.UPDATE、3 项 mirror/source 回归、S198、jetstream 20 项、S166/S167/S168 创建回归与 clippy 通过；Rust 616→617、参考 450/1096→451/1097（official 447→448 + raw3）、207→208 场景、1035→1040 图；其余边界见 S208 场景文档。
S207 修复 STREAM.UPDATE 缺少副本数校验并补齐 STREAM.CREATE 单机副本拒绝：UPDATE 在 S203 默认化后依次校验 num_replicas>5→500/10052 maximum replicas is 5、<0→400/10133 replicas count cannot be negative、>1→500/10074 replicas > 1 not supported in non-clustered mode；CREATE 在完整校验与 0→1 归一化后新增单机 >1→500/10074。新增 websocket 官方差分 stream_update_replica_validation_matches_reference_nats_server（S207A 三个 UPDATE 与 S207C2/CN/C6 三个 CREATE 探针；UPDATE+INFO）；1 normalized event 与官方一致；修复前 5 个差异，回退 v0.569.0 源码重现同样 5 个差异；9 项 STREAM.UPDATE、3 项 mirror/source 回归、S198、jetstream 20 项、创建配置校验回归与 clippy 通过；Rust 615→616、参考 449/1095→450/1096（official 446→447 + raw3）、206→207 场景、1030→1035 图；其余边界见 S207 场景文档。
S206 修复 STREAM.UPDATE 缺少计数器流特性兼容校验的问题：UPDATE 在 allow_msg_counter 不可变检查之前，若 config.allow_msg_counter=true，依次拒绝 discard=new、allow_msg_ttl=true、allow_msg_schedules=true、retention!=limits，错误均为 500/10052 原文案且不修改配置。新增 websocket 官方差分 stream_update_counter_compatibility_matches_reference_nats_server（S206A-D 四个 memory 计数器流分别用 discard=new、allow_msg_ttl=true、allow_msg_schedules=true、retention=interest 的 UPDATE 探针；UPDATE+INFO）；1 normalized event 与官方一致；修复前 8 个差异，回退 v0.568.0 源码重现同样 8 个差异；8 项 STREAM.UPDATE、3 项 mirror/source 回归、S198、jetstream 20 项与 clippy 通过；Rust 614→615、参考 448/1094→449/1095（official 445→446 + raw3）、205→206 场景、1025→1030 图；其余边界见 S206 场景文档。
S205 修复 STREAM.UPDATE 缺少时间字段边界校验的问题：UPDATE 校验块新增 marker TTL 负值、max_age 负值/小于 100ms、duplicate_window 负值/大于 max_age 检查，保留 duplicate_window 小于 100ms 检查；错误统一 500/10052 且不修改配置。新增 websocket 官方差分 stream_update_invalid_time_windows_match_reference_nats_server（S205A memory stream max_age=5s/duplicate_window=1s；六个非法探针 u1 max_age=-1、u2 max_age=50ms、u3 duplicate_window=-1、u4 max_age=1s+duplicate_window=2s、u5 duplicate_window=50ms、u6 marker TTL=-1；UPDATE+INFO）；1 normalized event 与官方一致；修复前 6 个差异，回退 v0.567.0 源码重现同样 6 个差异；7 项 STREAM.UPDATE、3 项 mirror/source 回归、S198、jetstream 20 项与 clippy 通过；Rust 613→614、参考 447/1093→448/1094（official 444→445 + raw3）、204→205 场景、1020→1025 图；其余边界见 S205 场景文档。
S204 修复 JetStream STREAM.UPDATE 省略可选与容器配置字段时从旧配置继承的问题：UPDATE 合并前从旧配置删除 description/metadata/subject_transform/republish/placement/no_ack/discard_new_per_subject/allow_atomic/allow_batched/subject_delete_marker_ttl，再由请求字段插入；合并后清理空串/null/false/0；metadata 在新配置上重写 _nats.level/_nats.req.level/_nats.ver。新增 websocket 官方差分 stream_update_omitted_optional_fields_match_reference_nats_server（S204A memory stream 创建携带上述字段，UPDATE 省略它们但显式 allow_msg_ttl=true、discard=new、max_msgs=10、max_msgs_per_subject=1；UPDATE+INFO）；1 normalized event 与官方一致；修复前 2 个差异，回退 v0.566.0 源码重现同样 2 个差异；6 项 STREAM.UPDATE、3 项 mirror/source 回归、S198、jetstream 20 项与 clippy 通过；Rust 612→613、参考 446/1092→447/1093（official 443→444 + raw3）、203→204 场景、1015→1020 图；其余边界见 S204 场景文档。
S203 修复 JetStream STREAM.UPDATE 省略基础配置字段与显式零限制时从旧配置继承的问题：UPDATE 合并前记录 storage/retention/discard/num_replicas/compression/allow_direct/allow_rollup_hdrs/consumer_limits/sealed/deny_delete/deny_purge/allow_msg_ttl 是否在请求中且非 null；缺失时写入 file/limits/old/1/none/false/{}；5 个整数限制 0 或小于 -1 归一化为 -1；duplicate_window 0 视同缺省；显式非零限制与其余字段合并不变。新增 websocket 官方差分 stream_update_omitted_basic_defaults_match_reference_nats_server（S203A memory 省略 storage 被 10052 拒绝、B memory 显式 storage 后基础字段重置、C file 省略 storage 成功并重置、D 显式全 0 归一化；UPDATE+INFO）；1 normalized event 与官方一致；修复前 8 个差异，回退 v0.565.0 源码重现同样 8 个差异；5 项 STREAM.UPDATE、3 项 mirror/source 回归、S198 与 clippy 通过；Rust 611→612、参考 445/1091→446/1092（official 442→443 + raw3）、202→203 场景、1010→1015 图；其余边界见 S203 场景文档。
S202 修复 JetStream STREAM.UPDATE 省略数值限制与 duplicate_window 时保留旧值的问题：UPDATE 合并前记录 `max_consumers`/`max_msgs`/`max_bytes`/`max_age`/`max_msgs_per_subject`/`max_msg_size`/`duplicate_window` 是否在请求中；缺失的 6 个数值限制重置为创建默认 -1/-1/-1/0/-1/-1；缺失 duplicate_window 时按最终 max_age 与 mirror/sources 计算默认或移除；显式限制保留。新增 websocket 官方差分 stream_update_omitted_limits_match_reference_nats_server（S202A 全省略、S202B 仅 max_msgs=3；UPDATE+INFO）；1 normalized event 与官方一致；修复前 4 个差异，临时禁用默认分支重现同样 4 个差异；4 项 STREAM.UPDATE、3 项 mirror/source 回归与 S198 通过；Rust 610→611、参考 444/1090→445/1091（official 441→442 + raw3）、201→202 场景、1005→1010 图；其余边界见 S202 场景文档。
v0.564.1 测试稳定性补丁（无生产变更）：v0.564.0 main CI run 53107585602 在 S115 暂停恢复差分失败（参考 pull_later 408/push_later 空，候选恢复交付）；同提交标签 CI run 53107592181 成功。S115 pause_until 3s→5s、pull expires 15s→60s、push/pull later 等待 15s→60s；定向连续3次通过（约10.6s/次）；Rust 610、参考 444/1090、201场景/1005图不变。
S201 修复 JetStream STREAM.UPDATE 省略 subjects/sources 时继承旧值的问题：UPDATE 检测键存在性，省略时删除旧 subjects/sources，合并后移除 null/空数组；最终 subjects 空且无 mirror/sources→[name]，sources 存在时 subjects 保持省略。新增 websocket 官方差分 stream_update_omitted_subjects_and_sources_match_reference_nats_server（A省略subjects、B省略sources、C空数组、D sources存在且省略subjects；UPDATE+INFO）；1 normalized event 与官方一致；修复前6事件差异，禁用省略移除重现同样6差异；3项UPDATE/3项mirror回归与S198通过；lib80、WebSocket167→168、总610、ref 444/1090、201场景/1005图；其余边界见场景文档。
S200 修复 JetStream STREAM.UPDATE mirror 不可变与提升默认 subjects：UPDATE 捕获旧 mirror、省略/null 移除；合并后规范化时间并比较，新 mirror 非空且不等旧值返回400/10055（含普通流新增），移除后无 mirror/sources/subjects 时 subjects=[name]。新增 websocket 官方差分 stream_update_mirror_immutability_matches_reference_nats_server（A改名称拒绝、B改时间拒绝、C完全相同允许、D省略提升、E null提升、F新增拒绝、G等价时间允许；UPDATE+INFO）；1 normalized event 与官方一致；修复前10事件差异，仅加mirror检查后D/E INFO subjects仍差，禁用默认subjects重现该2差异；S198/S199/3项mirror回归通过；lib80、WebSocket166→167、总609、ref 443/1089、200场景/1000图；其余边界见场景文档。
S199 修复 JetStream STREAM.UPDATE 更新 sources 时 opt_start_time 未按 Go RFC3339Nano 规范化：UPDATE 分支合并字段后、既有校验前调用 js_normalize_stream_source_times；新增 websocket 官方差分 stream_update_source_time_canonicalization_matches_reference_nats_server（三次完整 UPDATE：.123000000Z→.123Z、+00:00→Z、.120000000+08:00→.12+08:00；比较 UPDATE 响应 sources 与后续 INFO 完整 mirror/sources 对象）；1 normalized event 与官方一致；修复前6事件差异，禁用更新路径调用仍6差异；3项mirror/source回归与S198通过；lib80、WebSocket165→166、总608、ref 442/1088、199场景/995图；mirror不可变等边界见场景文档。
S198 修复 JetStream Stream mirror/sources 的 opt_start_time RFC3339Nano 规范化：js_parse_create 解码后对 mirror 与 sources[] 每项保留 offset 重写（尾随小数零移除、零偏移写Z），不改变时间点/校验/运行期逻辑；新增 websocket 官方差分 stream_source_time_canonicalization_matches_reference_nats_server（A/B/C mirror，D/E sources，STREAM.INFO 比较完整 mirror/sources 对象）；1 normalized event 与官方一致；修复前5个INFO差异，禁用规范化调用仍5差异；3项既有mirror/source回归通过；lib80、WebSocket164→165、总607、ref 441/1087、198场景/990图；其余边界见场景文档。
S197 修复 JetStream 消费者 opt_start_time 的 RFC3339Nano 规范化：解析移除 null 后以 RFC3339 解析并保留偏移重写（尾随小数零移除、零偏移写Z、非零偏移保留），对应 Go time.Time 输出；pause_until 仍按 S196 转 UTC。新增 websocket 官方差分 consumer_time_canonicalization_matches_reference_nats_server（A .123000000Z→.123Z；B +00:00→Z；C .120000000+08:00→.12+08:00；D pause UTC对照；CREATE/INFO/LIST）；1 normalized event 与官方一致；修复前7事件差异，禁用写回仍7差异；46 consumer 回归通过；lib80、WebSocket163→164、总606、ref 440/1086、197场景/985图；其余边界见场景文档。
S196 修复 JetStream 消费者 pause_until 创建时 UTC 归一化：解析在 null 清理后用 RFC3339 解析 pause_until 并经 js_time_utc_string 写回 UTC，保留纳秒与截止瞬间，对应上游 normalizeConsumerConfig；新增 websocket 官方差分 consumer_pause_utc_normalization_matches_reference_nats_server（A +08:00→2099-01-01T00:00:00Z、req.level=1；B -08:00→同一UTC；C +08:00带.123456789→UTC保留纳秒；CREATE/INFO/LIST）；1 normalized event 与官方一致；修复前7事件差异，禁用UTC写回仍7差异；45 consumer 回归通过；lib80、WebSocket162→163、总605、ref 439/1085、196场景/980图；其余边界见场景文档。
S195 修复 JetStream 消费者 API level 静态 metadata：新增 js_consumer_required_api_level，按上游 setStaticConsumerMetadata 计算 _nats.req.level（非零 pause 或 priority→1、ack_policy=flow_control→4、否则0）；创建解析写入计算值；CONSUMER.LIST 读取存储 req.level 并过滤动态字段；PAUSE 后与消费者更新后重算（更新保留已有 pause）。新增 websocket 官方差分 consumer_api_level_metadata_matches_reference_nats_server：A 普通0、B pause 创建1、C priority1、D flow_control4、E PAUSE/恢复1/0、F 暂停后更新保持1、LIST比较6消费者metadata；1 normalized event 与官方一致；修复前10事件差异，强制 helper 返回0仍10差异；44 consumer 回归通过；lib80、WebSocket161→162、总604、ref 438/1084、195场景/975图；其余边界见场景文档。
S194 修复 JetStream 消费者 opt_start_seq/direct/sourcing 显式零值/false/null 未按 Go omitempty 归一化：清理表加入这三个键，移除 null/0/false；新增 websocket 官方差分 consumer_explicit_zero_omitempty_matches_reference_nats_server（A：基础创建后以同语义配置+opt_start_seq:0/direct:false/sourcing:false 执行 action=create，参考幂等成功、候选修复前 400/10148；action=update 参考成功、候选修复前因 opt_start_seq 键差异 400/10003；B：三者 null 创建参考省略、候选修复前保留 null）；1 normalized event 与官方一致；修复前 4 事件差异，禁用三个清理键仍 4 差异；43 consumer 回归通过；lib80、WebSocket160→161、总603、ref 437/1083、194场景/970图；其余边界见场景文档。
S193 修复 JetStream 消费者空 filter_subjects/null 遮蔽 filter_subject 与 Go omitempty 配置投影：js_consumer_filter_subjects 先收集数组再追加非空 filter_subject；校验后移除 null/空 filter_subjects、backoff、priority_groups，移除空可选字符串、null 的 opt_start_time/pause_until 与 priority_policy:"none"；新增 websocket 官方差分 consumer_empty_filter_slices_match_reference_nats_server（A filter_subjects:[] + filter_subject s193a.a：初始 pending2，batch2 拉取 seq1/3（修复前 seq1/2），ACK 后 delivered/ack stream_seq3；B last_per_subject 同配置创建成功、初始2/2、pending1、拉取/ACK seq3（修复前 400/10094）；C null/空可选字段省略且过滤交付正确）；1 normalized event 与官方一致；修复前 10 事件差异，禁用切片归一化仍 8 差异；42 consumer 回归通过；lib 80、WebSocket159→160、总602、ref 436/1082、193场景/965图；其余边界见场景文档。
S192 修复 JetStream deliver_policy=last_per_subject 在 max_msgs_per_subject=1 时的起始序列：上游 selectStartingSeqNo 在 MaxMsgsPer==1 时视为普通消费者，sseq=FirstSeq 且不建 skip list；候选改为读取 stream config max_msgs_per_subject，为1时 next_seq=first_seq.max(1)、skip_list 空、skip_resume=0，其他值保留按 filter 各 subject 最后 seq 的 skip-list 路径；新增 websocket 官方差分 consumer_last_per_subject_max_msgs_per_subject_matches_reference_nats_server（S192A mmp1 filter target seq2：初始起点 FirstSeq=1、delivered/ack_floor stream_seq=0、pending1（修复前 1），拉取/ACK 1/2，再发布 target2 seq4 可正常交付；S192B mmp1 filter 无匹配：初始 0/0、pending0（修复前起点 LastSeq=2），发布 match seq3 后 pending1、拉取/ACK 1/3；S192C mmp2 对照仍 skip-list 起点 seq2、初始流位置1、pending1，拉取/ACK 1/2）；1 normalized event 与官方一致；禁用 mmp==1 分支的敏感性验证出现 a_info_initial、b_info_initial、b_info_pending 差异；41 项 consumer 回归通过；其余边界见 S192 文档。
S191 修复 legacy ephemeral consumer 自动命名与 config.name 投影：无 subject 名、无 durable、无 config.name 的 CONSUMER.CREATE.<stream> 改用 js_create_consumer_name()（随机 22 字符 base62 NUID 形状输入→SHA-256 前 8 字节→8 字符 base62，碰撞循环重试）替代 ephemeral_N；识别 legacy 自动命名路径并移除 config.name，匹配上游 o.cfg 在命名前复制导致 config.name 为空省略；新增 websocket 官方差分 legacy_ephemeral_consumer_auto_name_matches_reference_nats_server（两次 legacy 无名创建：顶层 name 8 字符 base62、无 ephemeral_ 前缀、彼此不同、name_present=true、config_name_present=false、name==config.name=false；按生成名 INFO 匹配且 config.name 仍省略）；1 normalized event 与官方一致；两次敏感性验证（改回 ephemeral_N、强制写回 config.name）均触发四个事件差异；40 项 consumer 回归通过；其余边界见 S191 文档。
S190 修复 JetStream deliver_policy=by_start_time 在 GetSeqFromTime 后忽略 filter 起始序列前推的问题：按上游 selectStartingSeqNo，对每个 filter 取全流最早匹配 seq，nseq=LastSeq，仅 first>=sseq 且 first<nseq 时更新，最终仅 nseq>sseq 且 nseq<LastSeq 时前推；新增 websocket 官方差分 consumer_by_start_time_filter_position_matches_reference_nats_server（S190A 首匹配 seq3/LastSeq4 → sseq3，初始 delivered 0/2、ack 0/2、pending1（修复前 0/0），拉取 match 并 ACK 后 1/3；S190B 首匹配=LastSeq 不前推，sseq1；S190C filter_subjects [a,b] 前推到 sseq2，拉取 a2/b2；S190D filter 最早匹配 seq1 早于时间起点 seq2，不前推，只拉取 late seq3）；1 normalized event 与官方一致；敏感性验证禁用前推后仅 A/C 初始 INFO 差异；39 项 consumer 回归通过；其余边界见 S190 文档。
S189 修复 deliver_policy=last 带 filter 且无匹配消息时起始序列错误回退到 last_seq 的缺陷：js_select_starting_sequence 的 last 分支改为 first_seq.max(1)（空流 1），对齐上游 selectStartingSeqNo 的 sseq=0→FirstSeq 钳制；新增 websocket 官方差分 consumer_deliver_policies_match_reference_nats_server（S189A last+filter s189a.match 无匹配：初始 INFO delivered 0/0、ack_floor 0/0、pending 0（修复前 0/1、0/1）；发布 s189a.match seq3 后拉取并 ACK 为 delivered 1/3、ack_floor 1/3；S189B last+filter s189b.match.* 只拉取 seq3 m2；S189C new 仅拉取新 seq3 new；S189D last_per_subject 按 seq 顺序拉取 a2、b2）；1 normalized event 与官方一致；临时恢复 last_seq 回退的敏感性验证出现 a_info_initial/a_info_pending 差异；38 项 consumer 回归通过；其余边界见 S189 文档。
v0.551.1 仅为测试稳定性补丁：v0.551.0 标签 CI run 53036167628 在既有 consumer_pause_suppresses_then_resumes_delivery_matches_reference_nats_server 失败（reference 在 4s 内未恢复 push 交付，push_later=null；pull 请求 3s 过期返回 408），v0.551.0 main run 53036158572 成功、本地全量通过；v0.551.1 将 s115_pause_delivery_scenario 的 pause_until 1.2s→3s、pull expires 3s→15s、push_later/pull_later 等待 4s→15s；生产代码、事件内容与计数（597/431/1077、188 场景/940 图）不变；S115 定向连续 5 次通过，全量 597 passed。
S188 修复 file stream 消息调度状态仅内存、重启后 Active/Removed 丢失：PersistedFileStream 新增可选 schedule_next（Vec<PersistedFileScheduleState>），保存 subject + next（Active RFC3339、Removed null），只保留当前含 Nats-Schedule 消息的 subject 并排序；载入恢复 Active/Removed，旧快照缺字段为空映射；官方 async-nats file stream 验证 S188A（@every 8s：哑消息 seq1/seq2、调度 seq3、首目标 seq4；STREAM.PURGE {"seq":3} purged=2 → messages=2/first=3/last=4；删除目标 seq4 → 1/3/4；重启后立即/500ms 均 1/3/4；原定 next 生成 seq5，最终 2/3/5）、S188B（@every 2s + 普通取消 seq4；删除取消并 compact seq3 后 1/3/4；重启后立即/500ms/等待 A 下一目标/额外 2500ms 均 1/3/4）；1 normalized event 与官方一致；禁用快照载入的敏感性验证出现 a_after_restart/a_after_restart_quiet/b_final_state 差异；测试用公开 compact 强制上游 sched.db 在重启前写盘；自定义快照非上游 filestore 格式，2 分钟脏索引窗口/其余边界见 S188 文档。
S187 修复普通消息取消重复调度后删除取消消息导致旧调度复活的问题：JsStream.schedule_next 的值改为 JsScheduleState（Active(OffsetDateTime)/Removed）；js_store_message 对有效调度写 Active、普通/无效调度写 Removed、目标非 purge 时间戳写 Active、purge 写 Removed；STREAM.MSG.DELETE 不修改映射；js_fire_due_schedules 遇到 Removed 直接跳过，仅映射缺失时回退最新目标/初始到期；新有效调度覆盖 Removed。官方 async-nats memory stream 验证 S187A（@every 2s：seq1 调度 target s187a.work、payload job、X-Keep every；首目标 seq2 为目标形态；普通取消 seq3 为 subject s187a.jobs、payload cancel、无调度头；等待 2500ms 流 messages=2/first=1/last=3；STREAM.MSG.DELETE seq3 后再等待 2500ms 仍 messages=2/first=1/last=3 且 seq1 调度保留；新调度 seq4 触发目标 seq5，最终 messages=4/first=1/last=5）、S187B（*/2 * * * * *：普通取消 seq3 删除前后均 messages=2/first=1/last=3）；1 normalized event 与官方一致；敏感性验证恢复普通消息删除映射时出现 a_after_delete/b_after_delete 与重新激活序号差异；Active/Removed 仅内存、未写入 file snapshot，其余边界见 S187 文档。
S186 修复重复调度（@every/cron）在目标消息删除后丢失下一次触发时间的缺陷：JsStream 新增内存 schedule_next（scheduler subject → 下一触发时间），js_schedule_initial_next 在存储调度消息时计算首次到期（重复模式早于 now 从 now 重算），js_store_message 在成功保留消息后按 trackMsgSchedule 更新/清除（有效调度写 subject、普通/无效清除、非 purge 的 Nats-Schedule-Next 时间戳更新 Nats-Scheduler、purge 清除 scheduler），js_fire_due_schedules 优先使用映射、缺失回退最新目标/初始到期；STREAM.MSG.DELETE 不触碰映射；官方 async-nats memory stream 验证 S186A（@every 2s：seq1 调度 target s186a.work、payload job、X-Keep every；首目标 seq2 为 subject s186a.work、payload job、X-Keep every、Nats-Scheduler s186a.jobs、Nats-Schedule-Next=timestamp；STREAM.MSG.DELETE seq2 后 300ms 流 messages=1/first=1/last=2，修复前候选立即补发并出现 a_after_delete 差异；原定下一次到期生成目标 seq3，最终 messages=2/first=1/last=3）、S186B（*/2 * * * * *：首目标 seq2 删除后 300ms messages=1/first=1/last=2，下一 cron 目标 seq3，最终 messages=2/first=1/last=3）；1 个 normalized event 与官方一致；临时忽略 schedule_next 的敏感性验证立即出现 a_after_delete/b_after_delete 差异；schedule_next 仅内存、未写入 file snapshot，普通消息取消后删除的恢复与其余边界见 S186 文档。
S185 新增 JetStream 消息调度触发、消费者交付与 purge 状态验证（本轮无生产代码改动）：官方 async-nats 对 memory stream 用 raw CREATE/CONSUMER.CREATE：S185A 无 filter durable pull C185A（deliver all、explicit）在发布 s185a.jobs @at T+2s、target s185a.work、payload job seq1 后 INFO delivered0/0、ack_floor0/0、num_pending1；到期后流 messages=1/first=2/last=2、INFO delivered0/1、ack_floor0/1、num_pending1、num_ack_pending0；MSG.NEXT batch=1 no_wait 拉到目标 seq2（subject s185a.work、payload job、reply 存在），ACK 后 delivered1/2、ack_floor1/2、num_pending0；S185B 无 filter durable push C185B（deliver_subject s185deliver、deliver all、explicit）先收到调度消息 s185b.jobs（payload job、reply 与 Nats-Schedule 头存在），到期后收到目标 s185b.work（Nats-Scheduler s185b.jobs、无 Nats-Schedule），INFO delivered2/2、ack_floor1/1、num_pending0、num_ack_pending1；S185C durable pull C185C filter_subjects=["s185c.jobs"] 先拉取调度 seq1（subject s185c.jobs、payload job、Nats-Rollup sub）不 ACK，INFO delivered1/1、ack_floor0/0、num_ack_pending1；到期后（目标 s185c.work 不匹配 filter）INFO delivered1/2、ack_floor1/2、num_pending0、num_ack_pending0；S185D ack_policy=none durable pull C185D 到期前 delivered0/0、ack_floor0/0、num_pending1，到期后 delivered0/1、ack_floor0/1、num_pending1，拉取目标后 delivered1/2、ack_floor1/2、num_pending0、无 max_ack_pending；S185E max_ack_pending=1 durable push C185E 先交付调度消息占用槽位，purge 释放后仍交付目标，INFO delivered2/2、ack_floor1/1、num_pending0、num_ack_pending1、max_ack_pending1；1 个 normalized event 与官方一致，未发现生产差异；其他消费者/调度组合边界见 S185 文档。
S184 新增 JetStream 消息调度 6 字段 cron 与预定义别名：lib 单测 cron_schedule_parser_and_next_match_upstream_vectors 使用 Go 1.27.5 直接运行上游 server/cron.go 生成的 26 组 next-time + 7 组别名向量，覆盖秒/分/时/日/月/星期、范围、步长、逗号、名称、*/? starBit OR/AND、闰年、跨年与分数秒截断，并断言 4 种解析错误、April 31 不可达与 @at/@every 时区拒绝；官方 async-nats 对 memory stream 用 raw CREATE：S184A（allow_msg_schedules=true）发布 s184a.jobs 调度（Nats-Schedule */2 * * * * *、target s184a.work、X-Keep cron、payload cron-tick）seq1；等待首次目标后 get_raw_message(2) 为 subject s184a.work、payload cron-tick、X-Keep cron、Nats-Scheduler s184a.jobs、Nats-Schedule-Next 为可解析 RFC3339 时间戳、无调度头/rollup/TTL；第二次目标 seq3 同形态；最终 get_raw_message(1) 仍为调度（Nats-Schedule 为 cron、target s184a.work、Nats-Rollup sub、payload cron-tick、X-Keep cron），STREAM.INFO messages=3/first=1/last=3；S184B @yearly、S184C 0 0 0 1 jan *、S184D 0 0 12 * * * + Time-Zone UTC 均存储成功，messages=1（调度类型 alias/cron，D 保留 UTC 时区头）；S184E * * * * *、S184F 60 * * * * *、S184G 0 0 0 * * 7、S184H */0 * * * * *、S184I 0 0 0 31 4 * 均 400/10189 message schedules pattern is invalid；S184J 禁用+有效 cron、S184K 禁用+无效 cron 均 400/10188 message schedules is disabled，E–K messages=0；1 个 normalized event 与官方一致；非 UTC IANA/DST、错过周期/重启、消费者与其余边界见 S184 文档。
S183 新增 JetStream 消息调度 @every 重复触发：官方 async-nats 对 memory stream 用 raw CREATE，S183A（allow_msg_schedules=true）发布 s183a.jobs 调度（Nats-Schedule @every 2s、target s183a.work、X-Keep repeat、payload tick）seq1；首次等待 last_seq>=2/messages=2 后 get_raw_message(2) 为 subject s183a.work、payload tick、X-Keep repeat、Nats-Scheduler s183a.jobs、Nats-Schedule-Next 为可解析 RFC3339 时间戳、无 Nats-Schedule/Rollup/TTL；继续等待 last_seq>=3/messages=3 后 get_raw_message(3) 同样为目标形态且 Nats-Schedule-Next 为时间戳；最终 get_raw_message(1) 仍为调度（Nats-Schedule 为 @every、target s183a.work、Nats-Rollup sub、payload tick、X-Keep repeat），STREAM.INFO messages=3/first=1/last=3；S183B @every 500ms → 400/10189 message schedules pattern is invalid，messages=0；S183C @every 0s → 400/10189；S183D @every 2s + Time-Zone UTC → 400/10189；S183E allow_msg_schedules=false + @every 2s → 400/10188 message schedules is disabled，messages=0；1 个 normalized event 与官方一致；cron、非 UTC、错过周期/重启、消费者与其余边界见 S183 文档。
v0.545.1 仅为测试稳定性补丁：v0.545.0 标签 CI run 52990678883 attempt 1/2 在既有 direct_get_multi_last_matches_reference_nats_server 的 tests/websocket.rs:17360 因 s111_direct_get_frames 2s 超时帧缺 payload 触发 unwrap() panic；v0.545.0 main run 52990668981 成功，S182 测试在两次标签 attempt 中均通过；v0.545.1 将 s111_direct_get_frames 单帧等待 2s→15s 并让 payloads 对缺 payload 帧给出字段与帧内容诊断，生产代码、事件内容与计数（590/425/1071）不变。
S182 修复消息调度 subject 最后一条消息所有权：官方 async-nats 对 memory stream 用 raw CREATE，S182A（allow_msg_schedules=true）发布 s182a.jobs 调度（@at T+2s、target s182a.work、payload scheduled）seq1，再发布同 subject 普通消息（payload plain-later）seq2；另一场景 S182C 确认已过到期时间后，S182A 仍无目标，STREAM.INFO messages=2/first=1/last=2，get_raw_message(1) 保留 @at 调度头、Nats-Rollup sub、target s182a.work、payload scheduled，get_raw_message(2) 为普通消息（无调度头/rollup、payload plain-later）；修复前候选触发并清除 seq1/seq2；S182B 发布调度 seq1（@at T+2s、target s182b.work、payload old-schedule）后再发布同 subject 新调度 seq2（@at T+1h、target s182b.work、payload new-schedule），auto rollup 删除 seq1，到期后无目标、messages=1/first=2/last=2，get_raw_message(2) 保留 @at 调度头/Nats-Rollup sub/target s182b.work/payload new-schedule；S182C 发布 s182c.jobs 调度 seq1（@at T+2s、target s182c.work、payload still-scheduled）后向不同 subject s182c.other 发布普通消息 seq2，调度到期目标 seq3 subject s182c.work/payload still-scheduled/Nats-Scheduler s182c.jobs/Nats-Schedule-Next purge，调度 seq1 清除、seq2 保留、messages=2/first=2/last=3；1 个 normalized event 与官方一致；同 subject 到期同 tick 竞态、@every/cron、消费者、file/重启与其余边界见 S182 文档。
S181 修复消息调度 Source 内容读取并验证 TTL/rollup 透传：官方 async-nats 对 memory stream 用 raw CREATE，S181A（allow_msg_schedules=true；STREAM.CREATE 归一化 allow_msg_ttl=false、allow_rollup_hdrs=true）发布 s181a.src v1（X-Source v1、payload source-v1）seq1、s181a.jobs 调度（Nats-Schedule @at T+2s、target s181a.work、source s181a.src、X-Keep sched、payload schedule-own）seq2、s181a.src v2（X-Source v2、X-Keep source、payload source-v2）seq3；到期后 get_raw_message(4) 为 subject s181a.work、payload source-v2、X-Keep source（证明 headers 取自 source v2 而非调度 sched）、Nats-Scheduler s181a.jobs、Nats-Schedule-Next purge、无调度头/TTL/rollup；STREAM.INFO messages=3/first=1/last=4（调度 seq2 清除，source v1/v2 保留）；S181B source s181b.missing 缺失 → 目标 seq2 payload own-content、X-Keep own、Nats-Scheduler s181b.jobs、Nats-Schedule-Next purge，messages=1/first=2/last=2；S181C 创建 allow_msg_ttl=true/allow_rollup_hdrs=true，发布 s181c.jobs 调度（@at T+2s、target s181c.work、Nats-Schedule-TTL 1h、Nats-Schedule-Rollup sub、X-Keep ttl、payload forwarded）seq1；目标 seq2 保留 Nats-TTL 1h、Nats-Rollup sub、Nats-Scheduler s181c.jobs、Nats-Schedule-Next purge，messages=1/first=2/last=2；S181D allow_msg_ttl=false 且调度 Nats-Schedule-TTL 1h → 400/10166 per-message TTL is disabled，messages=0；1 个 normalized event 与官方一致；source 特殊头剥离、消费者与其余边界见 S181 文档。
S180 新增 JetStream 消息调度 allow_msg_schedules 与一次性 @at 触发：官方 async-nats 对 memory stream 用 raw CREATE，S180A（allow_msg_schedules=true；发布 s180a.jobs，Nats-Schedule=@at T+2s、Nats-Schedule-Target=s180a.work、X-Keep=keep、payload job1）得到 PubAck seq1，get_raw_message(1) 为 subject s180a.jobs、payload job1、Nats-Schedule 为 @at 开头、target s180a.work、自动 Nats-Rollup: sub、保留 X-Keep，无 TTL/rollup/source/scheduler 头，STREAM.INFO messages=1/first=1/last=1；等待到期（last_seq>=2 且 messages=1）后 seq2 subject s180a.work、payload job1、Nats-Scheduler=s180a.jobs、Nats-Schedule-Next=purge、保留 X-Keep、无 Nats-Schedule* 与 Nats-Rollup，流 messages=1/first=2/last=2；S180B 未启用调度 → 10188 message schedules is disabled；S180C Nats-Schedule=bogus → 10189 message schedules pattern is invalid；S180D target outside.subject → 10190 message schedules target is invalid；S180E Nats-Schedule-TTL=bad → 10191 message schedules invalid per-message TTL；S180F Nats-Schedule-Rollup=all → 10192 message schedules invalid rollup；S180G Nats-Schedule-Time-Zone=No/Such → 10223 message schedules time zone is invalid；S180G2 Time-Zone=UTC + @at → 10189；S180H source outside.source → 10203 message schedules source is invalid；S180I Nats-Schedule-Next=nope + Nats-Scheduler=s180i.jobs → 10212 message schedules invalid scheduler；B–I 流 messages 均为 0；S180J 先存未来 @at T+1h 调度 seq1，再发布 s180j.purge（Nats-Schedule-Next=purge、Nats-Scheduler=s180j.jobs）seq2，流 messages=1/first=2/last=2，seq2 保留 Nats-Scheduler 与 Nats-Schedule-Next；1 个 normalized event 与官方一致；@every/cron、Nats-Schedule-Source 内容解析、非 UTC 时区、消费者观察与其余边界见 S180 文档。
S179 修复普通用户发布 Nats-Rollup: sub 的消费者 purge 语义：官方 async-nats 对 memory stream 用 raw CREATE（allow_rollup_hdrs=true）：S179A durable pull C179A（deliver all、explicit）发布 s179a.one/v1 后 INFO delivered 0/0、ack_floor 0/0、num_pending 1；发布 s179a.one/v2（Nats-Rollup: sub）后流 messages=1/first=2/last=2，CONSUMER.INFO delivered 0/1、ack_floor 0/1、num_pending 1；MSG.NEXT batch=1 no_wait 拉取 v2（无 marker 头、reply 存在），ACK 后 delivered 1/2、ack_floor 1/2、num_pending 0；S179B durable push C179B（deliver_subject s179deliver、deliver all、explicit）发布 p1 交付 1/1（ack_floor 0/0、num_ack_pending 1），发布 p2（Nats-Rollup: sub）后交付 2/2、ack_floor 1/1、num_ack_pending 1、num_pending 0；S179C rollup all：发布 s179c.one/v1、s179c.two/v2 后 INFO 0/0、pending 2；发布 s179c.three/v3（Nats-Rollup: all）后流 messages=1/first=3/last=3、INFO delivered 0/2、ack_floor 0/2、num_pending 1；拉取 v3 并 ACK 后 delivered 1/3、ack_floor 1/3、num_pending 0；1 个 normalized event 与官方一致。对应 S179。
S178 补齐删除标记的消费者语义并验证边界：官方 async-nats 对 memory stream 用 raw CREATE：S178A（SDM 2s）创建 durable pull C178A（deliver all、explicit），发布 s178a.one/v1（Nats-TTL: 1s）后 INFO delivered 0/0、ack_floor 0/0、num_pending 1；marker 写入（stream messages=1/first=2/last=2）后 INFO delivered 0/1、ack_floor 0/1、num_pending 1；MSG.NEXT batch=1 no_wait 拉取 marker（subject s178a.one、payload 空、reply 存在、Nats-TTL=2s、Nats-Marker-Reason=MaxAge、Nats-Rollup=sub），ACK 后 INFO delivered 1/2、ack_floor 1/2、num_pending 0；S178B（SDM 2s）创建 durable push C178B（deliver_subject s178deliver，deliver all、explicit）并先订阅，发布 s178b.one/p1（Nats-TTL: 1s）首次交付 1/1（INFO ack_floor 0/0、num_ack_pending 1、num_pending 0），marker 写入后 push 收到第二条（payload 空、Nats-TTL=2s、Nats-Marker-Reason=MaxAge、Nats-Rollup=sub、reply 存在），INFO delivered 2/2、ack_floor 1/1、num_ack_pending 1；S178C（SDM 2s）同 subject 发布 m1（Nats-TTL: 2s）与 m2（Nats-TTL: 4s）：m1 到期后流 messages=1/first=2/last=2、get_raw_message(2)=m2（Nats-TTL="4s"）无 marker；m2 到期后 marker seq3（payload 空、Nats-TTL=2s、Marker-Reason=MaxAge、Rollup=sub），最终 messages=0/first=4/last=3；S178D（SDM 2s）发布 s178d.one/tomb（Nats-TTL: 2s、KV-Operation: PURGE），到期后 messages=0/first=2/last=1（无新 marker）；1 个 normalized event 与官方一致。对应 S178。
S177 实现 JetStream StreamConfig subject_delete_marker_ttl 运行期删除标记：官方 async-nats 对 memory stream 用 raw CREATE 创建 S177A（subjects s177a.>、allow_msg_ttl、allow_rollup_hdrs、subject_delete_marker_ttl=2000000000）并发布 s177a.one/v1（Nats-TTL: 1s）→ PubAck seq1；typed get_raw_message(1) 得到 Nats-TTL="2"（钳制）、无 Marker-Reason/Rollup；INFO messages=1/first=1/last=1；等待到期后 get_raw_message(2) 得到 subject s177a.one、payload 空、Nats-TTL="2s"、Nats-Marker-Reason="MaxAge"、Nats-Rollup="sub"，INFO messages=1/first=2/last=2；再等待 marker 到期后 INFO messages=0/first=3/last=2；S177B（max_age=1s、SDM=2s）发布无 TTL 的 s177b.one/age1，max_age 到期生成同形 marker（Nats-TTL 2s/MaxAge/sub）并最终删除；S177C 发布 Nats-TTL: 3s 的 s177c.one/v3，存储头保持 Nats-TTL="3s"；1 个 normalized event 与官方一致。对应 S177。
S176 实现 JetStream StreamConfig sealed 发布拒绝运行期并解耦核心投递：官方 async-nats 对 memory stream 用 raw CREATE/UPDATE/MSG.DELETE/PURGE/MSG.GET：S176A（subjects s176a.>）创建后以 request 发布 s176a.one/stored-1 得到 PubAck stream=S176A seq=1，核心订阅收到且 reply_present=true，INFO messages=1/first=1/last=1；STREAM.UPDATE 设 sealed:true 后响应 config sealed=true、deny_delete=true、deny_purge=true、discard=new、max_age=0、allow_rollup_hdrs=false；发布 s176a.two/sealed-blocked 得到错误 PubAck（error_present=true、stream=S176A、seq=0；上游 400/10109 invalid operation on sealed stream），核心订阅仍收到该消息且 INFO 保持 1/1/1；MSG.GET seq1 仍成功 subject=s176a.one；MSG.DELETE 400/10109、PURGE 400/10109、UPDATE sealed=false 400/10052；S176B（subjects s176b.>）同 Nats-Msg-Id s176-dup 发布 dup-1/dup-2：首次 PubAck seq1，重复返回 duplicate PubAck（seq1），核心订阅收到 dup-2 且 messages=1；S176C（subjects s176c.>、max_msg_size=4）发布 9 字节 too-large 得到错误 PubAck，核心订阅仍收到且 messages=0；1 个 normalized event 与官方一致。对应 S176。
S175 实现 JetStream StreamConfig no_ack 运行期发布响应抑制：官方 async-nats 对 memory stream 用 raw CREATE 创建 S175A（no_ack=true，subjects s175a.>）与 S175B（缺省 no_ack=false，subjects s175b.>），每流固定 reply inbox 订阅与核心订阅：S175A 以 publish_with_reply 发布 s175a.one/no-ack-1 → 300ms 内 inbox 无消息、核心订阅收到 s175a.one/no-ack-1 且 reply_present=true、STREAM.INFO messages=1/first=1/last=1；带 Nats-Expected-Stream: OTHER 与 Nats-Expected-Last-Subject-Sequence: 99 的发布均 300ms 无响应且流状态保持 messages=1；带 Nats-Msg-Id s175-dup 首次发布 s175a.two/dedup-1 无响应且 messages=2；相同 ID 再次发布无响应且 messages 保持 2（重复丢弃）；S175B 以 publish_with_reply 发布 s175b.one/ack-1 收到 PubAck stream=S175B seq=1，带 Nats-Expected-Stream: OTHER 的发布收到 400/10060 expected stream does not match 错误且 messages 保持 1；1 个 normalized event 与官方一致。对应 S175。
S174 实现 JetStream StreamConfig republish 运行期重新发布：官方 async-nats 对 memory stream 用 raw CREATE 创建 8 组场景并订阅重发布目标：A S174A subjects s174a.>、republish s174a.>→s174r.a.>，发布 s174a.one/p1（X-S174=first）、s174a.two/p2、s174a.one/p3，重发布 s174r.a.one/p1、s174r.a.two/p2、s174r.a.one/p3，均带 Nats-Stream=S174A、Nats-Subject=存储 subject、Nats-Sequence=1/2/3、Nats-Last-Sequence=0/0/1、Nats-Time-Stamp 存在且等于对应存储消息 time、无 reply，用户头仅首条保留；B S174B headers_only 重发布 s174r.b.one、payload 空、Nats-Msg-Size=5/9、Last=0/1；C S174C 不匹配 src 的 s174c.two 不重发布、s174c.one 重发布 after；D S174D dest 含 CRLF 注入时创建成功、发布后 uno/hijack.subject 均无消息且消息入库；E S174E dest=$JS.API.S174E 保留目标抑制；F S174F 空源默认 > 与 dest s174r.f.> 产生 s174r.f.s174f.foo / s174r.f.s174f.bar；G S174G s174g.*→s174r.g.{{right(1,3)}} 发布 s174g.abcdef 重发布 s174r.g.def；H S174H republish s174cap.> 被 S174CAP 流捕获并在 s174cap.> 核心订阅收到 s174cap.one/cap；1 个 normalized event 与官方一致。对应 S174。
S173 修复 JetStream 消费者 ack_policy=none 交付语义：官方 async-nats 对 memory stream 用 raw CREATE 创建 durable pull consumer C173A 与 durable push consumer C173B（deliver_policy=all、ack_policy=none、缺省 max_ack_pending）：pull 发布 s173a.one/two 后 `MSG.NEXT batch=2 no_wait` 两条均交付并带 ACK reply、INFO delivered 2/2、ack_floor 2/2、num_pending 0、num_ack_pending 0、num_redelivered 0；再次拉取返回 404 空状态帧且状态保持；追加 s173a.three 后拉取交付、delivered/ack_floor 3/3；push 先订阅 deliver subject 再创建 C173B，创建后 2 秒内立即交付 s173b.one/two 并带 reply、INFO ack_floor 2/2，追加 s173b.three 后交付、ack_floor 3/3；1 个 normalized event 与官方一致；修复前 pull ack-none 不交付、push 先订阅后创建不立即交付且 ack_floor 不推进。对应 S173。
S172 实现 JetStream StreamConfig subject_transform 运行期输入变换：官方 async-nats 对 memory stream 用 raw CREATE 配置 15 个变换用例（A s172a.*→s172a.out 通配符到字面量；B wildcard(2).wildcard(1) 重排；C $2.$1；D partition(4,1) FNV-1a；E partition(3) 简写；F splitFromLeft(1,3)；G splitFromRight(1,2)；H sliceFromLeft(1,2)；I sliceFromRight(1,2)；J left(1,3)；K right(1,3)；L split(1,_)；M src s172m.a.>→s172m.out.> 的 fwc 尾部；N 不匹配 src 原样；O 字面量 dest s172o.fixed），每例核心订阅 original subject、client.request 带 reply 发布并取 PubAck、STREAM.MSG.GET seq1、S172A 上 explicit ACK durable pull 交付；核心 subject 保持原始、存储与交付 subject 为变换结果；1 event 与官方一致；republish 运行期、random 差分、空分隔符/非 ASCII 字节切分、多流同时匹配与 ack_policy=none pull 交付差异为边界（ack-none 为发现的既有缺陷，本轮未修复）。
S171 补齐 JetStream StreamConfig mirror 与 sources 跨流语义校验：官方 async-nats 先创建 5 个 setup 流，再发送 21 个 raw STREAM.CREATE 探针（7 个成功：mirror max_msg_size=100、mirror_direct 继承 true、pedantic 匹配 true、source max_msg_size=100、mirror 不存在的源流保持 mirror_direct=false、mirror external 合法前缀、mirror_direct 请求 true 被 allow_direct=false 源流重置为 false；14 个错误：mirror max_msg_size 不足 400/10030、mirror pedantic 不一致与反向不一致 400/10157 pedantic mode: origin stream has direct get set, mirror has it disabled、source max_msg_size 不足 400/10046、mirror/source external deliver 含通配 400/10024×2、mirror/source external api 与 $JS.API 重叠 400/10021×2、mirror external api 含通配 500/10052 stream external api prefix "$JS.EXT.>" must be a valid subject without wildcards、source external+非 external 的 deliver 前缀与 streamSubs 重叠 400/10022、source 环/mirror 环/自引用 source 环 500/10052 detected cycle×3、source:[null] 400/10141）与 7 个 STREAM.INFO 投影；1 event 与官方一致；集群查询、file 目标流、UPDATE、运行期复制/溯源未实现（边界）。
S170 补齐 JetStream StreamConfig mirror 与 sources 语义校验：官方 async-nats 对 memory stream 发送 37 个 raw STREAM.CREATE 探针（8 个成功：mirror 基本/合法 consumer/单 transform/两个不重叠 transform、sources 基本/同名不同 filter/合法 consumer/合法 transform；29 个错误：mirror 与 first_seq/sources/counter/atomic/batched/schedules 互斥 10143/10031/10173/10198/10209/10186、consumer 规则 10213×4、filter+transforms 10150、marker TTL 500/10052、transform 源 10151/dest 10154/重叠 10152、资产名 10142；sources 重复 10140、资产名 10141、filter+transforms 10144、filter/transform 源 10145×2、dest 10146、重叠 10147、consumer 10215×4、consumer 重复 10216、schedules 10187）与 8 个 STREAM.INFO 投影（mirror/sources 内容与 duplicate_window 省略）；1 event 与官方一致；跨流 max_msg_size/mirror_direct 继承、external 前缀/环检测与运行期复制溯源未实现（边界）。
S169 补齐 JetStream StreamConfig mirror 与 sources 嵌套解码：官方 async-nats 对 memory stream 发送 36 个 raw STREAM.CREATE 探针（13 个成功：mirror name/opt_start_seq/opt_start_time/filter_subject/subject_transforms/external/consumer、sources name-only/两个 source 含 filter/transforms、mirror:null、sources:null、sources:[]；23 个错误：mirror 非对象、name 类型、opt_start_seq 类型、opt_start_time 非字符串/非法 RFC3339、subject_transforms 非数组/元素 src 类型、mirror 未知键、sources 非数组/元素非对象/name 类型/未知键/subject_transforms 非数组、mirror external 非对象/api 类型/未知键、mirror consumer 非对象/deliver_subject 类型/未知键、sources opt_start_seq 负数、sources external 未知键、sources transforms src 类型，均 400/10025 Go 文案含数组索引；mirror+subjects 400/10034 stream mirrors can not contain subjects）与 13 个 STREAM.INFO 投影（mirror/sources/subjects 存在性与内容；mirror-only/sources-only 时 subjects 省略；null/[] 时 mirror/sources 省略且 subjects 默认 [name]）；1 event 与官方一致；镜像/溯源运行期行为与其余 checkStreamCfg 语义未实现（边界）。
S168 补齐 JetStream StreamConfig subject_transform 映射函数与 ValidateMapping 完整校验：官方 async-nats 对 memory stream 发送 26 个 raw STREAM.CREATE 探针（12 个成功：transform 映射函数 wildcard(1)/$1/partition(3,1)/split(1,_)/left(1,2)/right(1,2)、literal 源 random(10)/partition(4)、通配符函数与 fwc 组合 wildcard(1)+.>；republish partition(3,1)/wildcard(1)/literal random(10)；14 个错误：transform 未知函数、account-hash 函数、索引越界（mustache 与 $2）、参数不足、参数过多、非法参数、after-> token、无通配符源 left、split 分隔符空格、partition 非法参数，均为 400/10156 精确 Go 文案；republish 未知函数/索引越界/无通配符源 left 均为 500/10052 通用文案）与 6 个 STREAM.INFO 投影（A/B/C/E/J/K，函数与 $1 原样保留）；1 event 与官方一致；消息实际变换/转发与 strict import 未实现（边界）。
S167 补齐 JetStream StreamConfig subject_transform 与 republish 语义校验：官方 async-nats 对 memory stream 发送 16 个 raw STREAM.CREATE 探针（5 个成功：transform `s167a.*`→`s167a.out`、full wildcard `s167b.>`→`s167b.out.>`、republish 空 src 非 pedantic→`>`、republish `s167d.*`→`out`、隐式 republish transform `s167e.>`→`out.>` 且 republish `>`→`>` 后 INFO src/dest 均 `out.>`；11 个错误：transform_invalid_src 400/10155 `stream transform source: invalid subject foo..bar`、transform_invalid_dest 400/10156 `stream transform: invalid mapping destination: invalid transform`、transform_dest_two_pwc/transform_fwc_mismatch/transform_dest_pwc_no_src_pwc 400/10156 `stream transform: invalid subject`、republish_empty_src_pedantic 400/10157 `pedantic mode: republish source can not be empty`、republish_implicit_pedantic 400/10157 `pedantic mode: implicit republish based on subject transform`、republish_cycle 500/10052 `stream configuration for republish destination forms a cycle`、republish_invalid_transform/republish_invalid_src/republish_src_fwc_dest_no_fwc 500/10052 `stream configuration for republish with transform from ... not valid`）与 5 个 STREAM.INFO 投影（A–E）；1 event 与官方一致；映射函数 token/占位符完整校验未实现（边界）。
S166 补齐 JetStream StreamConfig subject_transform 与 republish 嵌套解码：官方 async-nats 对 memory stream 发送 17 个 raw STREAM.CREATE 探针（6 个成功：transform 合法字面量、2→2 token 通配符映射、transform null、republish 合法 src/dest、headers_only true、republish null；11 个错误全部 400/10025：transform string/array 10025 server.SubjectTransformConfig、transform src/dest number 10025 string、transform strict unknown_field 10025 json: unknown field、republish string/array 10025 server.RePublish、republish src/dest number 10025 string、headers_only string 10025 bool、republish strict unknown_field 10025 json: unknown field）与 6 个 STREAM.INFO 投影（transform/republish 存在性/对象性、src/dest 值、headers_only 值/存在性）；1 event 与官方一致；官方 async-nats harness 为 406 个，WebSocket 133，lib 78，总 Rust 573；生产实现 js_validate_stream_create_config_fields 的 transform/republish 类型校验与缺失字段归一化、js_stream_create_unknown_field 的嵌套未知键、js_parse_create 末尾 null 删除；映射/循环语义（IsValidSubject/ValidateMapping/NewSubjectTransform、republish 空 src/pedantic/循环）未实现（探测确认 s166b.*→s166b.out.* 10156 stream transform: invalid subject）；边界见 S166 场景文档。
v0.517.1 测试稳定性补丁：S66 `connz_sort_subscriptions_detail_and_filters_match_reference_nats_server` 场景关闭 alice 前显式 `alice_main/_alice_extra/_alice_queue.unsubscribe().await` + `alice.flush().await`；避免 closed 记录 s66-alice `subscriptions` 偶发 3 与官方 0 差异（v0.517.0 main run 52817062835 失败、tag run 52817072294 成功）；生产代码、事件内容与计数（561/397/1043、154 场景/770 图）不变；S66 定向连续 5 次通过；证据 `artifacts/verification/v0.517.1/`。
S154 补齐 JetStream RFC3339 时间字段解码：官方 async-nats 创建 memory stream S154（subjects s154.>），34 个原始探针——28 个 CONSUMER.CREATE 配置（opt_start_time 非法/边缘：bad 于 all 与 by_start_time、空串两种、缺时区两种、小写 t、小写 z、仅日期、尾随 x、月份 13、小时 25、00:00:00.Z、空格分隔共 14 例 + opt_start_time null + by_start_time → 10094；合法小数秒 9 位、+08:00 偏移、零时间成功；null + all 成功；pause_until 非法 bad/空串/缺时区/月份 13/小写 z/空格共 6 例 → 10025，合法小数秒/偏移/零时间成功）、4 个 CONSUMER.PAUSE（bad/空串/缺时区 → 10025；合法小数秒成功）、2 个 STREAM.MSG.GET（bad/缺时区 → 10025）；非法时间一律解码阶段 400/10025 Go time.ParseError 完整文案（结构/范围/尾随），与 deliver_policy 无关；1 event 与官方一致；官方 async-nats harness 为 394 个，WebSocket 121，lib 78，总 Rust 561；生产实现 js_go_rfc3339_parse_error 并接入 ConsumerConfig 预校验、CONSUMER.PAUSE、STREAM.MSG.GET；未验证 DIRECT.GET start_time、其他 API 时间字段、逗号小数分隔、负偏移、闰秒、极端年份、多错误首错顺序、含引号/反斜杠值、typed async-nats、update、集群/leaf/gateway、file store、多账户/tier、慢消费者等其余缺口。
S153 补齐 JetStream 消费者配置字段类型解码：官方 async-nats 创建 memory stream S153（subjects s153.>），38 个 raw CREATE 错误类型探针全部 400/10025：时长 5（ack_wait/max_expires/idle_heartbeat/inactive_threshold/priority_timeout string→time.Duration）、int 8（max_deliver string/float -1.5/overflow 9223372036854775808；max_waiting 1.5；max_ack_pending/max_batch/max_bytes/num_replicas string）、uint 3（opt_start_seq string/-1、rate_limit_bps string→uint64）、bool 5（flow_control/mem_storage/direct string、headers_only/sourcing number）、string 7（durable_name/filter_subject/deliver_subject/deliver_group/description/sample_freq/name number）、集合 8（filter_subjects/priority_groups string 与元素 number、backoff string 与元素 string、metadata array 与值 number）、time 2（opt_start_time/pause_until number→time.Time）；文案与 Go 一致（标量 Go struct field CreateConsumerRequest.config.<field>、数组元素带 index 不带该短语、map 值带 key、数字目标带数值原文）；1 event 与官方一致；官方 async-nats harness 为 393 个，WebSocket 120，lib 78，总 Rust 560；生产实现 `js_validate_consumer_config_types` RAW config 逐键类型校验；未验证全部字段 null 行为、非法 RFC3339 时间字符串完整文案、uint64 大数边界全部取值、指数/1.0 浮点文案、多元素首错顺序、重复键、未知字段与类型错误优先级、大小写字段名、非 ASCII、typed async-nats、DURABLE.CREATE/旧式/update、API level 412、集群/leaf/gateway、file store、多账户/tier、慢消费者等其余缺口。
S152 补齐 JetStream 消费者枚举与 action 原始 JSON 字节保真：官方 async-nats 创建 memory stream S152（subjects s152.>），28 个 raw CREATE 探针——6 个成功（ok ack explicit、action 空串、action create、ack none、deliver undefined、priority none）与 22 个错误（action update 不存在→10149；10 个 action 原始值错误：转义 create/update/bogus、大写 Create、尾随空格、number/null/bool/array/object；6 个 ack 错误：转义 explicit/none、bogus、Explicit、null、number；1 个 replay 转义；1 个 deliver 转义；3 个 priority 错误：转义 pinned_client/none、bogus）；转义写法（如 expl\u0069cit、a\u006cl、\u0063reate）被上游拒绝，错误文案保留原始转义；1 event 与官方一致；官方 async-nats harness 为 392 个，WebSocket 119，lib 78，总 Rust 559；生产实现 `js_parse_consumer_config_with_limits` 通过 `JsOrderedJsonObject` RAW 值校验 action/ack/replay/deliver/priority 枚举并使用 RAW 文案；未验证转义字段名、重复枚举键、多错误优先级/键序、其余合法枚举值创建、非 ASCII 转义、action update 成功路径、DURABLE.CREATE/旧式、API level 412、typed async-nats、集群/leaf/gateway、file store、多账户/tier、慢消费者等其余缺口。
S151 补齐 JetStream 消费者创建请求顶层解码与 stream_name 校验：官方 async-nats 创建 memory stream S151（subjects s151.>），以 `strict: true` 与 `strict: false` 两种配置各跑 30 个 raw CREATE 请求 + 4 个 CONSUMER.INFO：strict 模式 25 个错误/5 个成功，覆盖 10056（stream_name 缺失/null/空/错误、空体、顶层 null）、10025 Go 顶层/字段类型（array/string/number/bool；stream_name/config/pedantic）、10025 未知顶层与 config 字段（json: unknown field）、10025 action 非字符串（1/null）、带 offset 的语法错误；non-strict 模式 23 个错误/7 个成功（未知字段被忽略、语法错误无 offset）；CONSUMER.INFO 验证零值配置 ack_policy=none、deliver_policy=all、replay_policy=instant、max_deliver=-1、max_waiting=512、max_ack_pending/ack_wait 省略；2 event 与官方一致；官方 async-nats harness 为 391 个，WebSocket 118，lib 78，总 Rust 558；生产实现 `js_parse_consumer_config_with_limits` 的顶层解码、strict 未知字段/offset、`api_subject_stream` 10056、config null 零值、ack_policy 缺失默认 none；未验证嵌套未知字段、多错误优先级/键序、重复键、连续多 JSON、转义 action、DURABLE.CREATE/旧式/update、push/durable 零值、API level 412、typed async-nats、集群/leaf/gateway、file store、多账户/tier、慢消费者等其余缺口。
S150 补齐 JetStream 消费者 UNPIN API 校验：官方 async-nats 创建 memory stream S150（subjects s150.>）与 raw create durable pull consumer C1（explicit、priority_policy=prioritized、priority_groups=["g1"]），17 个 raw UNPIN 探针——14 个错误：空体、null、{}、group:null、group:""（→400/10025）、group:1（10025 Go 字段类型文案）、[]（10025 Go 顶层类型文案）、x 与尾随 x（10025 Go 语法文案）、bad! 与 17 字符组名（400/10162）、未配置 g2（400/10160）、缺失 consumer（404/10014）、缺失 stream（404/10059）；3 个成功：已配置 g1、带未知字段 extra、大小写键 Group（均无 error、仅 type）；1 event 与官方一致；官方 async-nats harness 为 389 个，WebSocket 116，lib 78，总 Rust 556；生产实现 `handle_js_api` 的 `CONSUMER.UNPIN.` 路由与 `js_parse_consumer_unpin_request`；未实现 pin 解除/unpinned advisory/signalNewMessages、overflow/pinned_client 策略、组配置删除、严格 JSON、API level 412、domain API、typed async-nats、集群/leaf/gateway、file store、多账户/tier、慢消费者等其余缺口。
S149 补齐 JetStream 消费者交付策略起始位置冲突：官方 async-nats 创建 memory stream S149（subjects s149.>），raw create——13 个错误（all/last/new 各带 opt_start_seq/opt_start_time；by_start_sequence 缺 seq、带 time；by_start_time 缺 time、带 seq；last_per_subject 带 seq/time/缺 filter，均 400/10094，其中 by_start_time+seq 文案为 `consumer delivery policy is deliver by start time, but optional start start sequence is also set`）；4 个成功（all_ok、byseq_ok opt_start_seq=1、bytime_ok opt_start_time=2026-01-01T00:00:00Z、lastper_ok filter_subject=s149.>）；1 event 与官方一致；官方 async-nats harness 为 388 个，WebSocket 115，lib 78，总 Rust 555；生产修复 `js_select_starting_sequence` 的 by_start_time+opt_start_seq 文案（重复 start）；未验证 opt_start_seq=0/负数、空/非法时间、filter_subjects 数组下 last_per_subject、start 超范围、update、typed async-nats、workqueue/interest retention、file store/集群、多账户/tier、慢消费者等其余缺口。 S148 补齐 JetStream 消费者 API action 语义：官方 async-nats 创建 memory stream S148（subjects s148.>），raw 序列——CREATE.C1 action=create max_deliver=2 成功；同配置再次 create 成功；create max_deliver=3 → 400/10148 `consumer already exists`；M1 action=update（不存在）→ 400/10149 `consumer does not exist`；C1 action=update max_deliver=4 成功（INFO max_deliver=4）；C1 缺省 action max_deliver=5 成功（INFO max_deliver=5，create_or_update 更新）；CREATE.S148.ACTBAD action=bogus → 400/10025 `invalid JSON: unknown consumer action: "bogus"`；1 event 与官方一致；官方 async-nats harness 为 387 个，WebSocket 114，lib 78，总 Rust 554；生产实现 `js_parse_consumer_config_with_limits` 的 action 枚举校验与 `handle_js_api` 的 update_action/CREATE 配置比较 10148/10149；未验证显式空字符串/数字/null/带转义 action 文案、create 同配置 metadata 动态键差异、copyConsumerMetadata 细节、ephemeral/workqueue/集群。 S147 补齐 JetStream 消费者 ack_wait 负值校验：官方 async-nats 创建 memory stream S147（subjects s147.>），raw create——2 个错误：NEG ack_wait=-1 + ack_policy=explicit → 400/10183 `consumer ack wait needs to be positive`；NEGNONE ack_wait=-5 + ack_policy=none → 400/10183；1 个成功：POS ack_wait=100000000 + explicit，INFO ack_wait=100000000；1 event 与官方一致；官方 async-nats harness 为 386 个，WebSocket 113，lib 78，总 Rust 553；生产实现 `js_parse_consumer_config_with_limits` 的 ack_wait_zero 仅缺失/0 与 ack_wait<0 → 10183；未验证负数与 BackOff/pedantic/flow_control 组合、极端 i64、null/字符串、update、typed async-nats、S146 其余 policy 值、S145 空 token/foo*bar、file/集群、多账户/tier、慢消费者等其余缺口。 S146 补齐 JetStream 消费者 deliver_policy/priority_policy 枚举解码：官方 async-nats 创建 memory stream S146（subjects s146.>），raw create——2 个错误：DELBAD deliver_policy="bogus" → 400/10025 `invalid JSON: can not unmarshal "\"bogus\""`；PRIBAD priority_policy="bogus" → 400/10025 `invalid JSON: unknown priority policy: "bogus"`；1 个成功：DELUNDEF deliver_policy="undefined" → INFO deliver_policy="all"（undefined 规范化为 all）；1 event 与官方一致；官方 async-nats harness 为 385 个，WebSocket 112，lib 78，总 Rust 552；生产实现 `js_parse_consumer_config_with_limits` 的 deliver_policy 枚举/undefined 规范化与 priority_policy 枚举检查；未验证数字/null/空字符串/带转义字符串解码文案、deliver_policy 其余 6 个合法值、priority_policy 其余 3 个合法值组合、priority_groups 类型错误、undefined 更新路径、S145 空 token/foo*bar/数字 policy、file/集群、多账户/tier、慢消费者等其余缺口。 S145 补齐 JetStream 消费者 deliver 通配符与 ack/replay policy 枚举：官方 async-nats 创建 memory stream S145（subjects s145.>），raw create——4 个错误：DELSTAR deliver_subject="s145.*" → 400/10079 `consumer deliver subject has wildcards`；DELGT "s145.>" → 400/10079；ACKBAD ack_policy="bogus" → 400/10025 `invalid JSON: can not unmarshal "\"bogus\""`；REPLAYBAD replay_policy="bogus" → 400/10025 同一文案；1 个成功：DELOK deliver_subject="s145deliver"，INFO deliver_subject="s145deliver"/ack_policy="explicit"/replay_policy="instant"；1 event 与官方一致；官方 async-nats harness 为 384 个，WebSocket 111，lib 78，总 Rust 551；生产实现 `js_parse_consumer_config_with_limits` 的 ack/replay 枚举检查与 deliver 通配符检查；未验证空 token subject 10112、foo*bar 字面量、deliver_policy 枚举、数字/null/空字符串枚举、replay_policy=original、update、typed async-nats、file/集群、多账户/tier、慢消费者等其余缺口。 S144 补齐 JetStream 新式 subject filter API 校验：官方 async-nats 创建 memory stream S144（subjects s144.>），raw create subject 为 $JS.API.CONSUMER.CREATE.S144.<name>.<filter>——4 个错误：MISMATCH payload filter_subject="s144.a" vs subject filter s144.> → 400/10131 `Consumer create request did not match filtered subject from create subject`；MISSING 无 filter_subject → 400/10131；MULTI filter_subjects=["s144.a","s144.b"] → 400/10137 `consumer with multiple subject filters cannot use subject based API`；ONELIST ["s144.a"] → 400/10137；1 个成功：MATCHOK filter_subject="s144.>"，INFO filter_subject="s144.>"/filter_subjects=null；1 event 与官方一致；官方 async-nats harness 为 383 个，WebSocket 110，lib 78，总 Rust 550；生产实现 `js_parse_consumer_config_with_limits` 的 subject_filter 10137/10131 分支；未验证空字符串与缺失区别、subject filter 通配组合、其他错误优先级、update、typed async-nats subject filter API、file/集群、多账户/tier、慢消费者等其余缺口。 S143 补齐 JetStream 消费者名称/描述长度与 durable 资产字符：官方 async-nats 创建 memory stream S143（subjects s143.>），raw create——2 个错误：DESCERR description 4097 个 d → 400/10107 `consumer description is too long, maximum allowed is 4096`；DURABLE 256 个 d → 400/10102 `consumer name is too long, maximum allowed is 255`；2 个成功：DESCOK description 4096 个 d（INFO name_len=6/description_len=4096）、durable 255 个 e（INFO name_len=255/description_len=null）；1 event 与官方一致；lib 单测 `consumer_durable_asset_chars_use_the_durable_error_message` 覆盖 name/durable 500/10052 双文案与校验顺序；官方 async-nats harness 为 382 个，WebSocket 109，lib 78，总 Rust 549；生产实现 `js_parse_consumer_config_with_limits` 的 description 上限、name/durable 资产校验前移与 durable 长度上限；未验证多字节 UTF-8/空 description/更新路径/ephemeral 名长度/API 路径 durable 专属文案/Direct 合法语义/Sourcing/file/集群/多账户/tier/慢消费者等其余缺口。 S142 补齐 JetStream 消费者采样频率与 Direct 模式校验：官方 async-nats 创建 memory stream S142（subjects s142.>），raw create——5 个采样错误（SALPHA sample_freq="abc" → 400/10095 `failed to parse consumer sampling configuration: strconv.Atoi: parsing "abc": invalid syntax`；SPERCENT "10%%" → `... parsing "10%": invalid syntax`；SNEG "-1" → `... <nil>`；SRANGE "99999999999999999999" → `... value out of range`；SEMPTY "%" → `... parsing "": invalid syntax`）与 2 个 Direct 错误（SDIRECTP direct=true 无 deliver_subject → 400/10090 `consumer direct requires a push based consumer`；SDIRECTD DURABLE.CREATE + durable_name + deliver_subject + direct=true → 400/10091 `consumer direct requires an ephemeral consumer`）；3 个采样成功（SALEP "10%"、SALED "10"、SALEO "100%"，CONSUMER.INFO sample_freq 原样投影）；1 event 与官方一致；官方 async-nats harness 为 381 个，WebSocket 108，lib 77，总 Rust 547；生产实现 `js_parse_consumer_config_with_limits` 的 Direct 守卫与 sample_freq 校验；未验证前导 +/空白/多字节/恰好 i64 边界/采样实际生效/更新路径，Direct 仅非法守卫、未实现合法 Direct 消费者（Direct 投递、DIRECT.GET、集群 direct、direct 更新）；未覆盖 filter 与 stream 包含关系、no_responders、subject-filter 形态、update、file/集群、多账户/tier、慢消费者等其余缺口。 S141 补齐 JetStream 消费者 filter 合法性与重叠、metadata 长度：官方 async-nats 创建 memory stream S141（subjects s141.>），raw create——7 个错误：BADSUBJ（filter_subject="bad..subject"）→ 500/10052 `invalid subject`；BADLIST（filter_subjects=["s141.a","bad..x"]）→ 500/10052 `invalid subject`；OVERLAP1（["s141.>","s141.a"]）→ 400/10138 `consumer subject filters cannot overlap`；OVERLAP2（["s141.a","s141.>"]）→ 400/10138；OVERLAP3（["s141.>","s141.>"]）→ 400/10138；OVERLAP4（["s141.*","s141.a"]）→ 400/10138；BIGMETA（metadata a=140000 个 x）→ 400/10135 `consumer metadata exceeds maximum size of 128KB`；3 个成功（FILTER filter_subject="s141.>"、MULTI ["s141.a","s141.b"]、META {"k":"v"}）；1 event 与官方一致；官方 async-nats harness 为 380 个，WebSocket 107，lib 77，总 Rust 546；生产实现 `js_parse_consumer_config_with_limits` 的 effective_filters 合法性/两两 filter_covers 与 metadata 长度校验；10132 durable/name 不一致由直接解析单测覆盖（API 路径不可达）；未验证 filter 与 stream subjects 包含关系、no_responders、subject-filter 形态、带 filter 新式 subject、update 路径、metadata 恰好 128KB 边界（候选静态键比上游多 _nats.level/_nats.ver）、多账户/tier、集群消费者；未覆盖其余 JetStream 与 P0/Connz/TLS/JWT/operator/慢消费者缺口。 S140 补齐 JetStream 消费者 API 名称路由语义：官方 async-nats 创建 memory stream S140（subjects s140.>），raw request 直接指定 subject——6 个错误：DURABLE.CREATE.S140.DMISS（payload 无 durable_name）→ 400/10018 `consumer expected to be durable but a durable name was not set`；DURABLE.CREATE.S140.DMIS2（durable_name=OTHER）→ 400/10017 `consumer name in subject does not match durable name in request`；CREATE.S140.NEWM（durable_name=OTHER）→ 400/10017；CREATE.S140（旧式 ephemeral、durable_name=LEG）→ 400/10020 `consumer expected to be ephemeral but a durable name was set in request`；CREATE.S140（旧式、name=bad/name）→ 400/10127 `Consumer name can not contain path separators`；DURABLE.CREATE.S140.bad/name → 400/10127；7 个成功与 CONSUMER.INFO name/durable_name/deliver_subject/num_replicas：CREATE.S140.SUBJ（payload name=PAYLOAD）→ INFO name=SUBJ、durable 省略（payload name 被忽略）；CREATE.S140.SUBJ2（payload name=bad/name）→ name=SUBJ2；CREATE.S140.NDUR（durable_name=NDUR）→ name/durable=NDUR；DURABLE.CREATE.S140.D1（durable_name=D1）→ name/durable=D1；CREATE.S140.EPH（无 durable）→ name=EPH、durable 省略；CREATE.S140（旧式、name=LEGOK）→ name=LEGOK（旧式 payload name 生效）；DURABLE.CREATE.S140.D2（payload name=IGNORED、durable_name=D2）→ name/durable=D2；错误 type=consumer_create_response、逐字段 code/err_code/description；1 event 与官方一致；官方 async-nats harness 为 379 个，WebSocket 106，lib 76，总 Rust 544；生产实现 `JsConsumerLimitContext` 的 `api_consumer_name`/`api_durable_route`/`api_legacy_ephemeral`；handle_js_api 区分 durable 精确 7 token（非 7 token 形状返回 None 静默，模拟官方精确订阅）、CREATE 5 token 旧式 ephemeral 与 6+ token 新式；新式/durable 有效名取 subject token、旧式取 payload name；payload durable 不一致 10017、durable 路由缺 durable 10018、旧式带 durable 10020；名称路径分隔符 10127；10016 在 API 路径不可达；未验证带 filter 新式 subject（CREATE.<stream>.<name>.<filter>）、DURABLE.CREATE 少/多 token 时客户端 no_responders 503 行为、durable_name 空字符串与缺失区别、name 与 durable_name 同时存在优先级、旧式 ephemeral 无 payload name 随机名称（上游随机 hash vs 候选 ephemeral_N）、stream_name 与 subject stream 不一致、Direct/Sourcing 名称升级、update 路径名称语义、名称资产字符（S139 已覆盖 subject token *）、durable-name 专属资产文案、多账户/tier、集群消费者；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发。S139 补齐 JetStream 消费者校验：官方 async-nats 创建 memory stream S139（subjects s139.>）与 S139C（subjects cyc.>），raw create——12 个错误：PUSHWAIT（push、max_waiting=5）→ 400/10080 `consumer in push mode can not set max waiting`；PUSHNEG（push、max_waiting=-1、pedantic）→ 400/10157 `pedantic mode: max_waiting must not be negative`；`bad*name`/`bad>name`（subject token 含 * / >，deliver s139ns/s139ng）→ 500/10052 `consumer name can not contain '.', '*', '>', '\\', '/'`；`bad/name`/`bad\\name` → 400/10127 `Consumer name can not contain path separators`；DINVALID（deliver `s139..bad`）/DRES（deliver `$JS.API.SOME.THING`）→ 400/10112 `invalid push consumer deliver subject`；CYCLE1（S139C、deliver `cyc.deliver`）/CYCLE2（`cyc.single`）→ 400/10081 `consumer deliver subject forms a cycle`；REPOVER（num_replicas=2）→ 500/10074 `replicas > 1 not supported in non-clustered mode`；REPNEG（-1）→ 400/10133 `replicas count cannot be negative`；9 个成功：PUSHNEGN（push、max_waiting=-1）成功且 INFO max_waiting 省略、deliver s139pnn、max_ack_pending=1000；PUSHZERO（0）成功且 INFO 省略；PULLW（pull 7）成功且 INFO 7；PULLWDEF（缺省）512；PULLWZERO（0）512；PULLWNEG（-3）512；OKDEL（deliver cycdeliver）成功且 INFO 保留；REPZERO（num_replicas 0）成功且 INFO name=REPZERO/num_replicas=0；REPONE（1）成功且 INFO 1；错误响应 type=consumer_create_response、逐字段 code/err_code/description；1 event 与官方一致；官方 async-nats harness 为 378 个，WebSocket 105，lib 76，总 Rust 543；生产实现 `JsConsumerLimitContext.stream_subjects`、`js_is_valid_asset_name`，parse 校验有效 consumer name 资产字符 500/10052、num_replicas<0 10133、push deliver subject 非法/保留 10112、循环 10081、max_waiting !=0 10080；max_waiting push 仅移除 0、pull 负→0→512/0→512/显式保留；handle_js_api 10127 路径分隔符与单机 10074；旧单测更新：push 非零 max_waiting 断言 400/10080；持久化测试交付主题 rate.delivery→delivery.rate（原值落在 rate.* stream subjects 下会被 10081 拒绝）；未验证 payload name/durable 与 subject 不一致的语义（上游 10017/10018/10020）、durable-name 专属文案在 API 路径可达性、名称含空白/`.`、stream name 资产/路径 10128、max_waiting update、批量/并发 waiters 交互、max_waiting 与 heartbeat 组合、replicas 与 stream num_replicas 关系 10126/10134（单机不可达）、多账户/tier、集群消费者 replicas、interest/workqueue retention replicas 组合；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发。S138 补齐 JetStream 消费者 server/stream limits 默认与校验：官方 async-nats 创建 memory stream S138P（无 consumer_limits）与 S138L（consumer_limits max_ack_pending=7、inactive_threshold=2s），候选/官方配置 jetstream limits max_request_batch=5、max_ack_pending=50；raw create——S138P：PD（pull、explicit）成功且 CONSUMER.INFO max_ack_pending=50、max_batch=5、max_waiting=512；PUSH 成功且 max_ack_pending=50、max_batch/max_waiting 省略；MAPOVER（max_ack_pending=51）→ 400/10121 `consumer max ack pending exceeds system limit of 50`，MAPEDGE 50 成功；MBOVER（pull、max_batch=6）→ 400/10125 `consumer max request batch exceeds server limit of 5`，MBEDGE 5 成功；EXPSMALL（max_expires=500000）→ 400/10115 `consumer max request expires needs to be >= 1ms`，EXPMIN 1000000 成功且 INFO max_expires=1000000/max_batch=5；PEDNOBATCH（pull、pedantic、max_ack_pending=50、无 max_batch）→ 400/10157 `pedantic mode: max_request_batch must be set if it's JetStream limits are set`，PEDBATCH 2 成功；PEDACK（push、pedantic、10）成功；ZEROACK（max_ack_pending=0）成功且 INFO 50；S138L：LD（pull）成功且 INFO max_ack_pending=7、inactive_threshold=2s、max_batch=5、max_waiting=512；LEPH（ephemeral、无 inactive_threshold）成功且 INFO 7/2s（stream 限制先于临时 5s 默认）；LMAPOVER 8 → 10121 of 7，LMAP60 60 → 10121 of 50（server 限制先于 stream 限制）；LITOVER（inactive_threshold=3s）→ 400/10153 `consumer inactive threshold exceeds system limit of 2s`，LITEDGE 2s 成功；LPEDACK（pedantic、inactive=2s、无 max_ack_pending）→ 10157 `pedantic mode: max_ack_pending must be set if it's configured in stream limits`；LPEDIT（pedantic、max_ack_pending=7、无 inactive_threshold）→ 10157 `pedantic mode: inactive_threshold must be set if it's configured in stream limits`；LPEDOK（7/2s 显式）成功；LZEROACK（max_ack_pending=0、inactive=2s）成功且 INFO 7；错误响应 type=consumer_create_response、code=400、逐字段 err_code/description 与官方一致；1 event 与官方一致；官方 async-nats harness 为 377 个，WebSocket 104，lib 76，总 Rust 542；生产实现 `JsConsumerLimitContext`/`js_parse_consumer_config_with_limits`，`handle_js_api` 传入 server `jetstream_max_ack_pending`/`jetstream_max_request_batch` 与 stream `consumer_limits`；默认：stream consumer_limits 供 max_ack_pending/inactive_threshold（pedantic 未设置先 10157）、临时 5s 在 stream 限制之后、默认 max_ack_pending 1000 被 server 限制（>0 且 <1000）压小、pull max_batch 由 server max_request_batch 默认；ack none 的 0 max_ack_pending 移除并让读取端按 ack none 默认 0；校验 pull 10115/10125、server 先于 stream 的 10121、stream 10153；未验证更新路径 limits 默认/校验、account 级 max_ack_pending、server max_ack_pending>1000 时默认保持 1000、ack none 的 max_ack_pending=0 省略投影（官方差分）、max_batch/max_bytes 超过 account 限制、default_max_consumers 与 limits 组合、stream 更新 consumer_limits 后既有消费者重算、临时消费者 stream 限制缺失时 5s、max_expires 为 0/负数（S136 已覆盖负数归一化）、max_expires 与 max_batch 同时越界优先级、max_ack_pending 与 inactive_threshold 同时越界、max_batch 负值（10114，归一化后不可达）、运行时 409 交互（S137 已覆盖固定 consumer 限制）、server limits 为 0 时无 pedantic 默认检查、多账户/tier；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发。S137 补齐 JetStream pull 请求 max_batch/max_expires/max_bytes 限制与 Go 时长文案：官方 async-nats 创建 memory stream S137（subjects s137.>），发布 m1/m2，创建 typed pull LALL（max_batch=2、max_expires=1s、max_bytes=1000）、LB（max_batch=2）、LE（1s）、LE15（1.5s）、LE500（500ms）、LE90（90s）、LE1MS（1ms）、LE1500US（1.5ms）、LBY（max_bytes=10）、OK（三限制同值）；LALL 组合与单字段请求均返回 status=409、description 逐字段、payload_len=0：batch=3 → `Exceeded MaxRequestBatch of 2`；batch=3+expires=2s+max_bytes=2000 → batch 优先；batch=2+expires=2s+max_bytes=1000 → `Exceeded MaxRequestExpires of 1s`；batch=2+expires=2s+max_bytes=2000 → expires 优先于 bytes；batch=2+expires=1s+max_bytes=1001 → `Exceeded MaxRequestMaxBytes of 1000`；LB JSON `{"batch":3}` 与纯数字 `3` → batch 文案；LE/LE15/LE500/LE90/LE1MS/LE1500US → `Exceeded MaxRequestExpires of 1s/1.5s/500ms/1m30s/1ms/1.5ms`；LBY `{"max_bytes":11}` → `Exceeded MaxRequestMaxBytes of 10`；超限后 LALL CONSUMER.INFO delivered 0/0、floor 0/0、num_pending=2、num_ack_pending=0、num_redelivered=0（未消费）；OK 等值请求（batch=2、expires=1s、max_bytes=1000、no_wait=true）交付 m1/m2、无状态行，ACK reply 形状归一化为 `$JS.ACK.S137.OK.1.1.1.<ts>.<pending>` 与 `$JS.ACK.S137.OK.1.2.2.<ts>.<pending>`，ACK 后 delivered 2/2、floor 2/2、num_pending/num_ack_pending/num_redelivered=0；1 event 与官方一致；官方 async-nats harness 为 376 个，WebSocket 103，lib 76，总 Rust 541；生产修复 `js_go_duration_string` 对齐 Go `time.Duration.String()` 非负语义（此前 1.5s 输出 1500ms、90s 输出 90s，现输出 1.5s、1m30s 等）；`js_consumer_next` 的 409 空 payload 与 batch → expires → bytes 顺序沿用；仅 memory stream、单账户 $G、durable pull consumer（无过滤、explicit）对 max_batch/max_expires/max_bytes 的 409 文案、顺序、空 payload、等值边界与单次 no_wait 请求的简单 ACK 投影；未验证超限检查与 heartbeat/expires 超时、priority 组请求（min_pending/min_ack_pending/id/group）组合优先级、batch=0/负 batch/非 JSON 文本、batch 超过上限 1000 与 max_batch≥1000 组合、max_expires 配置小于 1ms 的创建报错、max_batch/max_bytes 超过 server/account 限制、push 上 MSG.NEXT 的 409（已由其他测试覆盖）、等待队列满、JSON 未知字段/类型错误、多消息批量大负载与 max_bytes 精确扣减、+NXT/多 waiter/队列组/priority 交互；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发。S136 补齐 JetStream 消费者配置越界字段的 pedantic 校验与归一化：官方 async-nats 创建 memory stream S136（subjects s136.>），raw create（`stream_name`/`config`/顶层 `pedantic`）逐字段——MD `max_deliver=-2` pedantic→400/10157 `max_deliver must be set to -1`，非 pedantic 成功且 CONSUMER.INFO max_deliver=-1/max_ack_pending=1000/max_waiting 省略；MW push `max_waiting=-1` pedantic→10157 `max_waiting must not be negative`，非 pedantic push 成功且 max_waiting 省略，MWP pull 非 pedantic 成功且 max_waiting=512；MAP `max_ack_pending=-2` pedantic→10157 `max_ack_pending must be set to -1`，非 pedantic 成功且 max_ack_pending=-1；MB/ME/MBY/HB/IT/PT 各 -1：pedantic→10157（对应字段 `must not be negative`），非 pedantic 成功且对应字段省略；ZERO 显式 0（max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout）创建成功且六字段省略；10 个 pedantic 错误 type=consumer_create_response、code=400、err_code=10157 与逐字段 description，11 个成功 error_present=false；1 event 与官方一致；官方 async-nats harness 为 375 个，WebSocket 102，lib 76，总 Rust 540；生产修复 `js_parse_consumer_config` 按上游顺序检查九字段，pedantic 越界 10157，非 pedantic 归一化/移除负值并把 priority_timeout/max_batch/max_expires/max_bytes 加入通用零值移除；未覆盖更新路径、临时消费者 inactive_threshold 负值后的 5s 默认、stream/account/server limits 相关 pedantic、max_expires 非零 <1ms、max_batch/max_bytes 上限、push 显式正值 max_waiting 投影、max_ack_pending=0+ack none、多字段同时越界错误优先级、字段类型错误/未知字段、并发创建/更新竞争；未覆盖 pull fetch 超 max_batch/max_expires/max_bytes 的 409、pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发。S135 补齐 JetStream pedantic 消费者配置的 backoff/AckWait 一致性校验：官方 async-nats 创建 memory stream S135（subjects s135.>），用 raw request（`stream_name`/`config`/可选 `action`/顶层 `pedantic`）测试创建与更新——创建 PDN（explicit、backoff=[120ms,250ms]）：pedantic=true 且 ack_wait 缺省 → 400/10157（默认 30s != 120ms）、ack_wait=200ms → 400/10157、ack_wait=120ms → 成功且 CONSUMER.INFO ack_wait=120ms/backoff 2 段/max_deliver=-1/max_ack_pending=1000；创建 PD30（pedantic=true、ack_wait 缺省、backoff=[30s,60s]）→成功（默认 30s == backoff[0]）且 ack_wait=30s；创建 NPD（非 pedantic、ack_wait=30s、backoff=[120ms,250ms]）→成功且 ack_wait=120ms（被覆盖）；更新 PDN（action=update）：pedantic+ack_wait=250ms+backoff=[120ms,250ms] → 400/10157、pedantic+ack_wait=250ms+backoff=[250ms,500ms] → 成功且 ack_wait=250ms/backoff 新值、pedantic+ack_wait=400ms 无 backoff → 成功且 ack_wait=400ms/backoff 省略、非 pedantic+ack_wait=30s+backoff=[120ms,250ms] → 成功且 ack_wait=120ms；错误响应 type=consumer_create_response、code=400、err_code=10157、description=`pedantic mode: first backoff value has to equal batch AckWait`；1 event 与官方一致；官方 async-nats harness 为 374 个，WebSocket 101，lib 76，总 Rust 539；生产修复 `js_parse_consumer_config` 在 ack_wait 默认（explicit/all 空→30s）之后、backoff 覆盖之前，pedantic 且 backoff 非空时比较 ack_wait 与 backoff[0]（as_i64/nanos），不等返回 10157；创建/更新共用；未覆盖其他 pedantic 错误（max_deliver<-1、max_waiting<0、max_ack_pending<-1、max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout 负数、stream limits 相关、flow_control 默认）、ack_wait 为负或 backoff[0]=0 的 pedantic 组合、backoff 首元素非整数/类型错误、负 backoff 与 pedantic 同时出现的错误优先级、更新时存在 pending 的调度变化、并发创建/更新竞争；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S134 补齐 JetStream backoff 与 max_deliver 耗尽、delayed NAK 的交互：官方 async-nats 创建 memory stream S134（subjects s134.>），EXH（filter s134.exh、explicit、backoff=[120ms,200ms]、max_deliver=3）发布 1 条消息后收到 delivery count [1,2,3]（间隔 ≥100ms/≥180ms），之后 600ms 内无额外交付；NAKBK（filter s134.nak、explicit、backoff=[500ms,900ms]）发布 1 条消息，count 1 后发布 `-NAK {"delay":100000000}` → 约 100ms 后 count 2（≥70ms 检查），不 ACK → 约 900ms 后 count 3（≥800ms 检查，证明使用 BackOff[1] 而非 BackOff[0]），ACK count 3 后 CONSUMER.INFO delivered_stream_seq=2、delivered_consumer_seq=3、ack_floor_stream_seq=2、ack_floor_consumer_seq=3、num_pending=0、num_ack_pending=0、num_redelivered=0；1 event 与官方一致；官方 async-nats harness 为 373 个，WebSocket 100，lib 76，总 Rust 538；生产代码沿用 v0.496.0；仅 push consumer（memory、filter 单主题、explicit）的 backoff+max_deliver=3 耗尽停止与 -NAK delay 覆盖 backoff 后索引推进；未验证 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影（只断言不再投递）、term/WPI/ACK 与 backoff 交互、backoff[0]=0、pedantic、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S133 补齐 JetStream Pull consumer backoff 调度与更新配置校验：官方 async-nats 创建 memory stream S133 与 typed pull PBO（ack_policy=Explicit、backoff=[120ms,250ms,400ms]、ack_wait 未设置）；CONSUMER.INFO ack_wait=120ms、backoff 3 段、max_deliver=-1、max_ack_pending=1000；发布 1 条消息后连续 fetch 5 次 → delivery count [1,2,3,4,5]，间隔检查 ≥100/230/380/380ms（末段封顶）；ACK 第 5 次后 delivered 1/5、floor 1/5、num_pending=0、num_ack_pending=0、num_redelivered=0；更新 UPD：创建（backoff=[1s,2s]、max_deliver=2）成功、更新 max_deliver=1+两段 backoff→10116、max_deliver=2+三段→10116、backoff=[-1]→10184、backoff=[90ms,180ms,270ms]+max_deliver=3 成功且 CONSUMER.INFO ack_wait=90ms/backoff 新值/max_deliver=3、无 backoff 更新成功且 backoff 缺失/ack_wait=30s；1 event 与官方一致；官方 async-nats harness 为 372 个，WebSocket 99，lib 76，总 Rust 537；生产修复 `js_apply_consumer_update` 复制/清除 `backoff`（此前缺失），S132 的 pull pending 判定 `js_pending_effective_delay` 得到验证；仅 pull consumer（memory、无过滤、explicit）单消息串行 fetch 的 3 段 backoff 与末段封顶、第 5 次交付后 ACK；未验证并发 pull waiter/批量 fetch 与 backoff 组合、backoff 与 max_deliver 耗尽、delayed NAK/WPI 组合、backoff[0]=0、pedantic、更新时存在 pending 的调度变化、超过 3 段、file store/重启恢复；更新 backoff 复制/清除仅验证空闲消费者（无 pending）的配置投影；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S132 补齐 JetStream ConsumerConfig backoff 调度、AckWait 归一化与校验：官方 async-nats 创建 memory stream S132，先订阅 s132deliver 再创建 typed push BO（ack_policy=Explicit、backoff=[120ms,350ms]、max_deliver=4、ack_wait 未设置）；CONSUMER.INFO 为 ack_wait=120000000、backoff=[120000000,350000000]、max_deliver=4、max_ack_pending=1000；发布 1 条消息后收到 delivery count [1,2,3]，首次→第二次 ≥100ms、第二次→第三次 ≥300ms；在第三次 ACK reply 发布 +ACK 后 700ms 无额外交付；最终 delivered 1/3、floor 1/3、num_pending=0、num_ack_pending=0、num_redelivered=0；校验场景 backoff=[-1]→10184、backoff=[1s,2s]+max_deliver=1→10116、max_deliver=2+两个 backoff 成功、ack_wait=30s+backoff=[500ms,1s] 成功且 CONSUMER.INFO ack_wait=500ms；1 event 与官方一致；官方 async-nats harness 为 371 个，WebSocket 98，lib 76，总 Rust 536；生产实现 `backoff` 调度（`js_parse_consumer_config` 改写 ack_wait/校验 10184/10116、`js_pending_due(pending, now, config, ack_wait)` 按 backoff[min(deliveries-1,len-1)] 用于 push 到期/交付与 pull 重投递判定），并修复 `handle_js_api` 创建 push consumer 时按现有交付兴趣初始化 `push_bound`；仅验证 push consumer（memory、无过滤、explicit）的 2 段 backoff 调度、3 次交付后 ACK、AckWait 归一化与 10184/10116；未验证 pull 的 backoff 延迟、3 段以上/末段封顶、backoff 与 max_deliver 耗尽完整组合、delayed NAK/WPI 组合、backoff[0]=0、pedantic、更新配置 backoff 校验、file store/重启恢复；push_bound 修复仅验证先订阅再创建+ack_wait timer 路径；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S131 补齐 JetStream WorkQueue consumer 校验：官方原始 API（async-nats 客户端）在 S131/S131F memory WorkQueue stream 上覆盖 17 个创建/更新场景——NONEPUSH/ALLPUSH→10098、NONEMAX→10082、PULLNONE→10084、LAST/NEW/START→10101、BASE 成功、SECOND→10099、FILTERED（既有 BASE 无过滤）→10100；S131F 的 FA/FB 成功、FOVER（s131f.>）→10100、FUNFILTERED→10099、更新 FA 为 s131f.>→10100、更新为无过滤→10099、更新为 s131f.c→成功；所有错误 code=400/err_code/description 与官方一致、成功无 error；1 event 与官方一致；官方 async-nats harness 为 370 个，WebSocket 97，lib 76，总 Rust 535；生产修复 `handle_js_api` 创建/更新块：push+ack none+max_ack_pending>0→10082、WorkQueue pull+none→10084、ack→10098、deliver→10101、创建/更新 10099/10100 及既有无过滤重叠；仅 WorkQueue stream（memory）、非 Direct/Sourcing、创建与更新校验 10082/10084/10098/10101/10099/10100；未验证 Direct/Sourcing consumer、sourcing consumers、max_consumers 限额、账户/流 consumer limits、rate limit 等其他通用校验、不同 action 组合、pedantic 交互、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/flow control 窗口/rate limit/sample/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S130 补齐 JetStream ack_policy=flow_control 窗口半满触发 FC 与响应头 AckAll：typed async-nats WINFC（ack_policy=FlowControl、flow_control=true、idle_heartbeat=1s、max_ack_pending=10）发布 6×450,000 字节消息；FC 请求出现在交付 3 条（2MB 窗口半满）与 6 条（心跳尾批）后，响应头 Last-Consumer/Last-Stream=3/3、6/6 → floor 3/6、窗口翻倍到 4MB/8MB；deliveries=[1,2,3,4,5,6]、last_payload_len=450000；最终 delivered 6/6、floor 6/6、num_pending=0、num_ack_pending=0、num_redelivered=0；1 event 与官方一致；官方 async-nats harness 为 369 个，WebSocket 96，lib 76，总 Rust 534；仅 2MB 初始窗口、窗口半满一次 FC、AckAll 响应清 pending、窗口翻倍到 4MB 后继续交付、心跳尾批 FC；未验证 fcid 存在期间 fcsz 扩展、多次 FC 持续 ramp 到 32MB、批量预选精确窗口截断、交付顺序/停滞点精确时序；未覆盖 dsubj/ack reply 长度变化、最大消息、headers_only、rate limit/sample、file store、集群、pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S129 补齐 JetStream Interest retention 下双 flow_control 消费者的 FC AckAll 消息移除并修复空过滤兴趣语义：官方 async-nats 创建 Interest stream S129（memory）与两个 push 消费者 CA/CB（ack_policy=FlowControl、flow_control=true、idle_heartbeat=1s、max_ack_pending=10、无过滤），发布 2 条小消息；CA 先以 FC 响应头 2/2 回复 → CA floor 2/2、CB 仍 pending → stream 保留 2/1/2；CB 以 2/2 回复 → CB floor 2/2、stream 0/3/2；最终两消费者 delivered 2/2、floor 2/2、num_pending=0、num_ack_pending=0、num_redelivered=0；1 event 与官方一致；官方 async-nats harness 为 368 个，WebSocket 95，lib 76，总 Rust 533；生产修复 `js_store_message` 的 `has_interest` 与 `js_remove_interest_message_if_acked` 改用 `js_subject_matches_filters`（空过滤=匹配全部）；仅两个无过滤 flow_control 消费者、Interest retention、memory、$G、2 条小消息、heartbeat=1s、max_ack_pending=10；未验证不同/重叠过滤、多主题、queue 订阅、>2 消费者、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/rate limit/动态更新与重载/删除 reset 定时器/fcsz 精细扩展/批量预选精确窗口截断/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S128 补齐 JetStream ack_policy=flow_control 在 WorkQueue retention 下的 FC AckAll 消息移除：官方 async-nats 创建 WorkQueue stream S128（memory）与 push 消费者 WQFC（ack_policy=FlowControl、flow_control=true、idle_heartbeat=1s、max_ack_pending=2）并发布 5 条小消息；FC 响应头 2/2、4/4、5/5 → floor 2/4/5；stream messages 3/1/0、first_seq 3/5/6、last_seq 5/5/5；最终消费者 delivered 5/5、floor 5/5、num_pending=0、num_ack_pending=0、num_redelivered=0；最终 stream 0/6/5；1 event 与官方一致；官方 async-nats harness 为 367 个，WebSocket 94，lib 76，总 Rust 532；生产代码沿用 v0.490.0；仅 WorkQueue retention、单消费者、memory、$G、小消息、max_ack_pending=2、heartbeat=1s 的 FC AckAll 消息移除；未验证 Interest retention、多消费者/多过滤、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/rate limit/动态更新与重载/删除 reset 定时器/fcsz 精细扩展/批量预选精确窗口截断/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S127 补齐 JetStream ack_policy=flow_control 的 EOS FlowControl 定时器：typed async-nats EOSFC（ack_policy=FlowControl、flow_control=true、idle_heartbeat=3s、max_ack_pending=10）发布 3 条小消息；deliveries=[1,2,3]，FC 请求在交付 3 条后出现且 first FC 前心跳数为 0；客户端以 Nats-Last-Consumer/Last-Stream=3/3 头回复 → floor 3/3、delivered 3/3、num_pending=0、num_ack_pending=0、num_redelivered=0；ACK 后无新 FC，下一控制帧为 Idle Heartbeat；1 event 与官方一致；官方 async-nats harness 为 366 个，WebSocket 93，lib 76，总 Rust 531；仅 heartbeat>1s 时 1s EOS 定时器与单批发布的到期/发送/心跳重置；未验证连续延迟发布下 fct.Reset 间隔、fcsz 精细扩展/窗口半满+pending 组合、批量预选精确窗口截断、Interest/WorkQueue FC AckAll 消息移除、pause/inactive/missed heartbeat/重连/priority/rate limit/动态更新与重载/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S126 补齐 JetStream ack_policy=flow_control 的 FC 响应头 AckAll 与 pending/心跳触发 FC：typed async-nats ACKFC（ack_policy=FlowControl、flow_control=true、heartbeat=1s、max_ack_pending=2）发布 5 条小消息；客户端对每个 100 FlowControl Request 以已交付的 Nats-Last-Consumer/Nats-Last-Stream 头回复；deliveries=[1,2,3,4,5]，FC 请求出现在交付 2/4/5 条后，响应后 ack_floor 依次 2/4/5，最终 CONSUMER.INFO delivered 5/5、ack_floor 5/5、num_pending=0、num_ack_pending=0、num_redelivered=0；1 event 与官方一致；官方 async-nats harness 为 365 个，WebSocket 92，lib 76，总 Rust 530；仅 FC 响应头 AckAll+pending 达 maxp 触发+心跳触发 FC；未实现心跳>1s 的 1s EOS 定时器、fcsz 精细扩展/窗口半满+pending 组合、批量预选精确窗口截断；仅单消费者 memory/$G/小消息/Limits retention；Interest/WorkQueue FC AckAll 未验证；未覆盖 missed heartbeat/重连/pause/priority/rate limit/动态更新与重载/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S125 补齐 JetStream ack_policy=flow_control 配置、默认值与 ACK 主题抑制：typed async-nats 仅提供 deliver_subject 与 ack_policy=FlowControl 创建，CONSUMER.INFO 返回 flow_control=true、idle_heartbeat=1s、max_ack_pending=1000、max_deliver=-1、ack_wait 未设置；原始 API 校验无 push→10218、pedantic+flow_control=false→10219、心跳 0/500ms/61s→10052(HTTP 500)、max_ack_pending=-1→10220、ack_wait=1s 与 backoff→10221、max_deliver=1→10222；pedantic 显式全量配置与 max_deliver=0 归一 -1 成功；ACK reply 为 9-token v1，向两条 reply 发布 +ACK 与空负载后 ack_floor 仍 0/0、num_ack_pending=2、delivered=2、300ms 无额外 delivery；1 event 与官方一致；官方 async-nats harness 为 364 个，WebSocket 91，lib 76，总 Rust 529；仅 flow_control 配置/校验/ACK 抑制/无重投递；FC 响应头 AckAll、pending 触发 FC、EOS/心跳触发 FC、工作队列保留语义未实现；pedantic 仅作用于 flow_control 默认值；未覆盖 backoff 正常运行、动态更新/重载、删除 reset 定时器、多消费者、file store、集群/leaf/gateway/API 412/多账户/tier/mirror/source/并发。S124 补齐 JetStream flow control v2 空 domain 与错误 fcid 边界（生产代码沿用 S123）：配置 js_ack_fc_v2=true、不设置 domain；P1 flow_control=true/idle_heartbeat=250ms/explicit，发布 6×450,000 字节；FC 请求 reply 前缀 $JS.FC._.szMpdrwD.S124.P1/4 位 base62；第一条 ACK 为 v2 前缀 $JS ACK _ szMpdrwD S124 P1 1 1 1；交付 5 条后停滞，发送同前缀不同后缀的错误 fcid 响应后 400ms 内仍 5 条交付；发送正确 FC reply 后第 6 条交付（450,000 字节、seq6），ACK floor 6/6、num_pending=0、num_ack_pending=0；1 event 与官方一致；官方 async-nats harness 为 363 个，WebSocket 90，lib 76，总 Rust 528。S124 仅空 domain+账户 $G+flow_control=true/ack_policy=explicit；未覆盖其他账户哈希、v1 客户端收到 v2 FC、domain 切换/重载、ack_policy=flow_control、批量预选/多 FC/window ramp、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/并发；S123 补齐 JetStream flow control v2 subject（js_ack_fc_v2）：配置 flag+domain=s123-domain；官方 async-nats push P1 flow_control=true/idle_heartbeat=250ms/explicit，发布 4×450,000 字节；收到 100 FlowControl Request（payload 空、has_reply=true、reply 前缀 $JS.FC.s123-domain.szMpdrwD.S123.P1、4 位 base62 后缀）；第一条 delivery ACK 为 v2，前缀 $JS ACK s123-domain szMpdrwD S123 P1 1 1 1；响应 FC 后 4 条交付，ACK floor 4/4、num_pending=0、num_ack_pending=0；1 event 与官方一致；官方 async-nats harness 为 362 个，WebSocket 89，lib 76，总 Rust 527。S123 仅 flag 开启 + domain 非空 + 账户 $G 的 FC v2/v2 ACK 组合；未覆盖空 domain、其他账户哈希、ack_policy=flow_control、FC ACK/EOS、批量预选多消息精确窗口截断/多 FC 并发/window ramp、v1/v2 混合、动态 flag 重载、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；S122 补齐 JetStream push flow control 与配置校验：官方 async-nats 原始 create 验证 push flow_control 无 heartbeat 400/10108、实测 50ms 心跳 400/10083、pull flow_control 400/10089、pull heartbeat 400/10088；合法 P1（flow_control=true、idle_heartbeat=250ms、explicit ACK）发布 7×450,000 字节消息；收到 100 FlowControl Request（payload 空、has_reply=true、reply 前缀 $JS.FC.S122.P1、4 位 base62 后缀）；交付 5 条后停滞，stalled heartbeat status 100、Last-Consumer/Last-Stream=5、Nats-Consumer-Stalled 前缀 $JS.FC.S122.P1；响应 FC 后总计交付 7 条，最后一条 450,000 字节/seq7，ACK floor 7/7、num_pending=0、num_ack_pending=0；2 聚合 events 与官方一致；官方 async-nats harness 为 361 个，WebSocket 88，lib 76，总 Rust 526。S122 仅 push flow_control=true + ack_policy=explicit 单窗口单 FC；未覆盖 ack_policy=flow_control、FC v2、FC 响应 ACK/EOS、批量预选多消息精确 pmsg.size 截断/多 FC 并发/window ramp 到 32MB、配置校验其他组合、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；S121 补齐 JetStream push consumer idle heartbeat：官方 async-nats 0.53.0 创建 S121 stream、订阅 s121deliver、push P1（filter s121.in、explicit ACK、idle_heartbeat=250ms）；首条心跳 status 100、payload 空、has_reply=false、Nats-Last-Consumer=0、Nats-Last-Stream=0；发布 one(seq1) 收到 delivery one/seq1，ACK 后 ack floor 1/1；下一次心跳 status 100、Last-Consumer=1、Last-Stream=1；1 event 与官方一致；官方 async-nats harness 为 360 个，WebSocket 87，lib 76，总 Rust 525。S121 仅 push 基础 idle heartbeat；未实现 flow control（$JS.FC.*、Nats-Consumer-Stalled、FC 窗口/ACK、FC v2）、pull 更多交互、missed heartbeat、重连、暂停/priority/rate limit、多消息、删除/reset 定时器细节；仅单账户 memory 单 push；未覆盖 file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；v0.483.1 仅测试稳定性：S120 初始消息发布间增加 100ms 间隔，消除 Windows 时间戳粒度导致的 by_start_time 抖动；S110 等待官方 JetStream publish ack 后再 delete seq2，消除发布/删除竞态；生产代码、事件与计数（524/362/1008）不变；v0.462.1 仅加固 S43 Rust 参考差分 `run_s43_suite`：两次 raw.ack 后轮询 `/jsz?consumers=1` 等待 ack_floor 1/1、2/2 与 num_ack_pending=0、num_pending 1/0 后再记录事件，消除官方异步 ACK 与快照竞态；S43 定向连续 10 次通过，事件/计数不变；v0.454.1 仅修复 S65 closed-client 测试时序：ring-2 改为原始 TCP 客户端显式 CONNECT/SUB/PUB/PING 后直接关闭、不发送 UNSUB，避免 async-nats Subscriber Drop 的 UNSUB/关闭竞态；v0.458.1 进一步在读取 PONG 后对写半部 shutdown 发送 FIN 并读取至服务端 EOF 后再 drop，避免 Windows drop-with-pending-data 产生 RST 造成 `Read Error`/`Client Closed` 抖动；S65 定向官方差分连续 10 次通过，计数与事件不变。仍非官方filestore/断电；TLS cipher_suites 仅 9 个 AEAD/ECDSA/TCP 客户端官方差分，Go CBC 与 insecure 实际协商不支持，curve_preferences/动态 reload、route/leaf/gateway/MQTT TLS、OCSP/CRL 未实现；bcrypt 仅 users/simple password/token（无 cluster/gateway/route/leaf 密码、JWT/operator/auth callout、明文密码警告、动态 reload）；queue-qualified 仅 subscribe 语义与普通客户端投递路径（无缓存优化、模板、nkey/JWT）、allow_responses 仅普通客户端投递路径、PROXY protocol、MQTT/leaf/gateway 与 leaf 等其他 listener 的 TLS-first fallback、TLS pin 仅全局 TCP、WSS 入站 pin 不执行；WebSocket advertise 仅配置/启动校验/varz 与单机 INFO 行为（无集群/route/leaf ws_connect_urls 传播、host 0.0.0.0 非本地接口 IP 枚举、异步 INFO 更新、lame-duck 清除）；connz pending_bytes 由 S68 补齐、rtt 由 S72 补齐（sort=rtt 真实值降序），sort=last/idle/start 未单独差分，详情数组为候选插入顺序，acc 仅当前单账户；S79 已补齐默认 `$G` 账户开放 name_tag 与 mqtt_client 过滤空结果、HTTP filter_subject 忽略，但非默认账户 name_tag/account、真实 MQTT 连接、Go filter_subject、jwt/issuer_key/tags 非空与关闭记录持久化仍未实现；S73 TLS 元数据仅 rustls TLS1.2/1.3 与 9 个受限套件；S74 已对齐字符串 RDN 的两种 Go 表示，但非字符串未知 OID、TLS map LDAP DN Equal/重排/DC 后缀及 WSS 复杂 subject 未差分；WebSocket TLS 字段未单独差分且 tls_first=false（RTT 仍仅最后值）；S75/S76 已实现默认 CLIENT plain psub stall gate 与 no_fast_producer_stall 丢弃，但S78 已补齐默认等待的队列组 stall（仅单成员官方差分），仍无内部 JS/system/route/leaf/gateway 丢弃与多成员并发竞态差分，差分只比较零/非零与阈值；S77 的 stale 统计仅 CLIENT keepalive 路径，routes/gateways/leafs 固定 0，无 Go NumStaleConnections API 或 /events 统计；write_timeout 已实现 CLIENT default/close/retry 与最多 1024 条消息的批次写超时（S70 时无 route/leaf/gateway 默认 retry、isSlowConsumer 恢复日志（S80 已补齐）、TLS 握手超时短路、account slow stats、stall gate、其他 listener 写超时）；S71 增加 `/varz.slow_consumer_stats`，clients 为独立计数，routes/gateways/leafs 当前固定 0；JWT/operator/TLSMap 高级选项/auth callout/proxy_required 与 NKey 其余能力未实现。v0.435.1 仅扩大 allow_responses 差分等待窗口，无生产代码变化；边界见 [release-1.0-readiness.md](release-1.0-readiness.md)、[traceability.md](traceability.md)、[CHANGELOG](../CHANGELOG.md)。下文历史仅供追溯。

## 依赖与范围

- `Cargo.toml` `[dev-dependencies]`：
  - `async-nats = { version = "0.53.0", default-features = false, features = ["ring", "jetstream", "nkeys", "server_2_10", "server_2_11", "server_2_12", "websockets"] }`（v0.412.0 加入 `websockets`，v0.413.0 加入 `nkeys`，Cargo.lock 同步）
  - `futures-util = "0.3"`（消费官方客户端 `messages()` Stream）
- 只用于测试代码/验证；候选服务器 `nats-rs` 运行时不依赖 async-nats。
- v0.412.0 之前官方客户端仅裁剪为 ring TLS + JetStream；v0.412.0 额外启用 `websockets`，v0.413.0 额外启用 `nkeys`，kv/object-store/harness 仍未启用。官方 typed JetStream API 仍可用。

## Rust 测试（v0.43.0）

`tests/reference_differential.rs` 新增两个 `#[tokio::test]`，均真实使用官方客户端：

### S43 官方客户端参考差分

`s43_official_nats_rs_client_reference_differential`

- 官方 `async_nats::connect("nats://127.0.0.1:<port>")`；
- 官方 typed `jetstream::new(client.clone()).create_stream(stream::Config { name:"ORDERS", subjects:["orders.>"], storage:Memory, ..Default::default() })`；
- `jetstream.publish("orders.new", payload.into())` 两次并等待 `PublishAckFuture`；
- `stream.create_consumer(consumer::pull::Config { durable_name:Some("C1"), ack_policy:Explicit, filter_subject:"orders.>", ..Default::default() })`；
- `consumer.fetch().max_messages(1).expires(3s).messages()`（官方 `futures_util::StreamExt::next`）读取两次消息；
- 官方 `message.ack().await`；
- HTTP 侧仍由 Rust `http_json` 读取 `/jsz` 并比较参考/候选 **12 normalized events**。
- 成功：`S43 official nats.rs client reference differential: PASS (12 normalized events)`。

### S44 官方客户端 NAK 重投参考差分

`s44_official_nats_rs_client_reference_differential`

- 同官方 typed stream/consumer/publish/fetch 路径；
- 首条消息 `message.ack_with(async_nats::jetstream::AckKind::Nak(None)).await`；
- 再次 `fetch().max_messages(1)` 重投 `hello`，检查官方 `Message.reply` ACK subject `$JS.ACK.ORDERS.C1.2.1.2...`；
- 官方 `message.ack().await`，再 fetch `world!!` 并 ack；
- 比较参考/候选 **10 normalized events**。
- 成功：`S44 official nats.rs client reference differential: PASS (10 normalized events)`。

两个测试与既有 Rust 原始 TCP 参考差分共用 `NATS_RS_REFERENCE_BIN`/`NATS_RS_CANDIDATE_BIN`；缺 env 时条件skip；`clean-test` 第77步设置 env 实际运行全部4个 reference_differential 测试，写 `110-rust-reference-differential.log`。summary checks增加 `official_nats_rs_client_s43/s44: pass` 与 events12/10。

### v0.50.0 新增：S48 delayed NAK（真实修复）

`s48_delayed_nak_official_nats_rs_client_reference_differential`：

- 官方 typed publish hello/world、durable C1 explicit filter orders.>；first fetch hello后 `message.ack_with(AckKind::Nak(Some(Duration::from_millis(300)))).await` + flush；
- 8 normalized events：初始、首次交付、NAK后立即、100ms、350ms、到期后下一次fetch重投、ACK重投、断开；候选=参考全部事件；
- 断言无pull等待期间delivered保持1/1/num_redelivered0/ack_pending1/pending1；到期后fetch重投delivered2/1/redelivered1；ACK后ack_floor2/1/redelivered0/ackpending0/pending1；API counters2/0/5；
- 真实bug：候选旧`js_ack`只识别精确`-NAK`；官方delayed发送`-NAK {"delay":<nanos>}`被忽略→永不重投。修复识别`-NAK`前缀并解析JSON delay纳秒设置pending.redeliver_at；缺失/0保持立即NAK。修复后PASS。
- 边界：delay后下一次pull按需重投；不覆盖无pull等待的后台主动定时推送/持续waiting timer/push/多次连续NAK/max_deliver等。

### v0.51.0 新增：S49 max_deliver上限（真实服务端增强）

`s49_max_deliver_official_nats_rs_client_reference_differential`：

- 官方typed publish hello/world，create C1 explicit filter orders.> **max_deliver=2** ack_wait250ms；first fetch hello不ack→400ms→redelivery hello（第2次交付）不ack→400ms→第三次pull不再重投hello，直接交付world!!→ack world；
- 6 normalized events：初始、首次hello、到期重投、耗尽后交付world、ACK world、断开；候选=参考全部事件；
- 断言初始pending2；首次seq1/1/redelivered0；重投2/1/redelivered1；耗尽后world seq3/stream2、ackpending1、redelivered仍1、pending0；ACK后ack_floor3/2/redelivered仍1/ackpending0/pending0；API counters2/0/5；
- **实现**：`src/server.rs` JsPending新增exhausted；js_consumer_next读取config max_deliver，对到期且deliveries>=max_deliver标记exhausted、不重投且让出batch给后续新消息；num_ack_pending/ACK reply pending过滤exhausted，num_redelivered保留已重投过的exhausted记录（参考语义）；max_deliver缺省-1不限。
- 首次实现简单remove导致event3 num_redelivered ref1/candidate0，改为保留exhausted并剔除ack_pending后PASS。
- 边界：上限2、单pending耗尽跳转新消息；不覆盖上限1、0/负值特殊、多pending部分耗尽混合、耗尽后手动ACK/DELETE、主动timer/push等。

### v0.52.0 新增：S50 max_deliver=1边界

`s50_max_deliver_one_official_nats_rs_client_reference_differential`：官方typed publish hello/world，create C1 explicit filter orders.> max_deliver1 ack_wait250ms；首次fetch hello不ack→sleep400ms→下一次pull直接交付world（hello首交即耗尽，不再重投）→ack world；5 normalized events参考=候选；断言首次1/1/redelivered0/ackpending1；world2/2/redelivered0/ackpending1/pending0；ACK后ack_floor2/2/redelivered0/ackpending0；API2/0/5；PASS。v0.51 exhausted实现自然覆盖max1；仍不覆盖0/负值特殊、多pending部分耗尽混合、耗尽后手动ACK/DELETE、主动timer/push等。

## 官方客户端发现的真实兼容性 bug（已修复）

### v0.49.0 新增：S47 同一消息连续多次ack_wait到期重投

`s47_repeated_ack_wait_official_nats_rs_client_reference_differential`：

- 官方 typed publish hello/world!!、create consumer C1 explicit filter orders.> ack_wait250ms；first fetch hello不ack→sleep400ms→second fetch重投hello不ack→sleep400ms→third fetch再次重投hello→ack；
- **7 normalized events**：初始、首次交付、第一次到期重投、第二次到期重投、ACK、streams+consumers+config综合、断开后；参考=候选全部相等；
- 显式断言 delivered consumer_seq/stream_seq 1/1→2/1→3/1；num_redelivered首次重投1、第二次重投仍**1**；ACK后ack_floor3/1、num_redelivered0、num_ack_pending0、num_pending1（world!!待交付）；API counters2/0/5；
- **语义对齐**：`num_redelivered` 是被重投过的唯一消息/pending条目数，不是同一消息累计重投次数；同一hello两次超时重投时delivered consumer_seq递增但num_redelivered保持1；S46两条不同pending各重投时聚合为2；
- 成功 `S47 repeated ack_wait timeouts official nats.rs client reference differential: PASS (7 normalized events)`；
- 边界：到期后下一次pull按需lazy重投，覆盖同一消息连续两次超时；不覆盖持续waiting主动timer推送、push、max_deliver上限、延迟NAK、乱序ACK/中途ACK。无服务端新增算法。

### v0.48.0 新增：S46 多pending同时ack_wait到期重投聚合

`s46_multi_pending_ack_wait_official_nats_rs_client_reference_differential`：

- 官方 typed publish hello/world!!、create consumer C1 explicit filter orders.> ack_wait250ms；
- 官方批量 `fetch().max_messages(2).messages()` 收取两条不ACK；等待400ms；第二次批量fetch两条均重投；逐条官方ack；
- **6 normalized events**：初始consumer、首次两条交付、两条到期重投、两条ACK后、streams+consumers+config综合、断开后；参考=候选全部相等；
- 显式断言：初始pending2/ack_pending0；首次delivered consumer_seq2/stream_seq2、ack_pending2、num_redelivered0；重投delivered4/2、num_redelivered2（两pending聚合）、ack_pending2；ACK后ack_floor4/2、num_redelivered0、ack_pending0、pending0；API counters2/0/5；
- 成功 `S46 multi-pending ack_wait official nats.rs client reference differential: PASS (6 normalized events)`；
- 边界：两条pending同时超时、按序重投、逐条ACK；仍为下一次pull按需lazy重投；不覆盖持续waiting主动定时推送、多次连续超时/NAK、max_deliver、延迟NAK、乱序ACK/中途ACK。无服务端新增算法，既有pending BTreeMap聚合通过官方客户端差分。

### v0.47.0 新增：S45 ack_wait 到期后下一次pull重投

`s45_ack_wait_timeout_official_nats_rs_client_reference_differential`：

- 官方 typed create_stream/publish hello+world!!/create_consumer(pull::Config durable C1 explicit filter orders.> **ack_wait=250ms**)；
- 首次fetch hello不ACK；等待400ms超时；再次官方fetch同hello重投；ack；再fetch world!!并ack；
- **8 normalized events**：初始、first delivery、timeout redelivery、ACK redelivery、world delivery、ACK world、streams+consumers+config综合、断开；参考=候选全部相等；
- 显式断言 delivered consumer_seq/stream_seq：初始0/0 pending2；首次1/1 num_redelivered0 num_ack_pending1；重投2/1 num_redelivered1；ack_floor2/1且num_redelivered0；world3/2；ACK world后ack_floor3/2 pending0；API counters全程2/0/5；
- 成功 `S45 ack_wait timeout official nats.rs client reference differential: PASS (8 normalized events)`；
- **边界**：仅到期后下一次pull按需重投；不覆盖持续waiting后台定时主动推送、push/heartbeat、多次连续超时/NAK、max_deliver、延迟NAK、多pending聚合。既有candidate `js_consumer_next` 检查pending delivered_at>=ack_wait并在后续pull重投；本版首次用官方async-nats对其行为差分验证，无服务端新增算法。

### v0.46.0 新增：S41 `/subsz` 官方客户端统计/详情参考差分

`s41_subsz_official_nats_rs_client_reference_differential`：

- 复用官方core两客户端A/B workload（subscribe foo、queue_subscribe work q1、publish、unsubscribe、断连）；
- 在9个状态同时记录 `/subsz?acc=$G` 与 `/subsz?subs=1&acc=$G`，共 **18 normalized events**；
- 归一化参考内部account cid 3/4→4；官方async-nats外部客户端cid不硬编码，断言同一客户端两订阅cids相等、第二客户端cid更大且>5；
- 显式断言stats及subscriptions_list的subject/qgroup/msgs/cid排序与动态；成功 `S41 official nats.rs client reference differential: PASS (18 subsz events)`。

### v0.45.0 新增：S40 `/accountz?acc=$G` 官方客户端动态参考差分

`s40_accountz_official_nats_rs_client_reference_differential`：

- 官方 `async_nats::connect` 两个客户端；A `subscribe("foo")` + `queue_subscribe("work","q1")`；A/B `client.publish`；B `Subscriber::unsubscribe`；drop A/B触发断开；全部为官方 core客户端 API；
- 9 normalized events：subscriptions后、A首发foo、A再次发布L1、B发布共享cache命中、B订阅bar、A genid变化后发布、B退订bar、A断开RemoveBatch、B断开；
- 完整 `/accountz?acc=$G` 归一化（imports按(to,subject)排序）候选=参考；显式数量/统计断言覆盖 subscriptions/inserts/matches/cache/removes/cache_hit_rate/client_connections；
- 成功：`S40 official nats.rs client reference differential: PASS (9 normalized events)`。

### v0.44.0 新增：S42 动态 `/jsz` 官方客户端参考差分

`s42_dynamic_jsz_official_nats_rs_client_reference_differential`：

- 官方 typed `create_stream`（ORDERS/orders.>/Memory/default limits）；
- 官方 `jetstream.publish` 两次等待 PublishAck；
- 官方 typed `stream.create_consumer`（pull durable C1 explicit filter orders.>）；
- 每阶段用Rust HTTP读取 `/jsz`：create后7选项、hello后2、world!!后2、consumer后4、断开后1，共 **16 normalized events**；
- 显式断言 typed Config limit max_msgs=-1（v0.43归一化修复）、两消息messages2/bytes64、API counters create1→consumer2、consumer_detail C1；
- 成功：`S42 official nats.rs client reference differential: PASS (16 normalized events)`。

## 官方客户端发现的真实兼容性 bug（已修复）
使用官方 typed `stream::Config { name, subjects, storage:Memory, ..Default::default() }` 创建 stream 时，async-nats 会把 Rust `Default` 的数值字段序列化为 **0**：`max_msgs=0,max_bytes=0,max_msgs_per_subject=0,max_consumers=0,max_msg_size=0,num_replicas=0`。参考 nats-server v2.15.4 对 CREATE 的归一化把零限制解释为 unlimited `-1`，并把 `num_replicas=0` 归一为单节点默认 `1`。

候选 v0.42 及以前只对“缺失字段”填默认 `-1`，对显式0保留为0；结果 `js_store_message` 在每次发布后按 `max_msgs=0` 立即删除消息。候选返回了 PubAck seq1/2，但 `/jsz` messages=0，官方 fetch 无消息。该问题由官方 nats.rs 客户端 typed API 测试真实暴露（手写 raw 测试因未发送显式0字段没有覆盖）。

修复 `src/server.rs` `js_parse_create` 在默认填充后：

- 若显式 `max_consumers/max_msgs/max_bytes/max_msgs_per_subject/max_msg_size == 0` → 归一为 `-1`；
- 若 `num_replicas == 0` → 归一为 `1`；
- `max_age=0` 保持 unlimited；`duplicate_window=0` 既有规则归一为120s；discard old/retention limits/storage memory保持。

新增 Rust原生回归 `tests/jetstream.rs` `official_client_zero_value_stream_limits_normalize_to_unlimited`：发送官方 typed Config 默认 JSON的字段集合，断言 create响应 config归一化、两次 JetStream publish ack seq1/2、STREAM.INFO messages2/bytes64/seq1..2。官方客户端 S43/S44 参考差分在修复后均实际通过。

该修复是“保证业务正确性”而非放宽测试；候选与参考归一化语义更一致，且新官方客户端路径加入 clean-test。

## 测试计数与 clean-test

- Rust 总 **199通过**：库单元**36** + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream **20** + Rust参考差分 **94**（2原始TCP Rust harness + **92**官方 async-nats客户端 harness：S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60/S61/S62/S63/S64/S65/S66/S67/S68/S69/S70/S71/S72/S73/S74/S75/S76/S77/S78/S79/S80/S81/S82/S83/S84/S85/S86/S87/S88/S89/S90/S91/S92/S93/S94/S95/S96/S97/S98/S99/S100/S101/S102/S103/S104/S105/S106/S107/S108/S109/S110/S111/S112/S113/S114/S115/S116/S117/S118/S119/S120/S121/S122/S123/S124/S125/S126/S127/S128/S129/S130/S131）。
- 普通 cargo test 无 env：94个参考差分条件skip返回计通过；Rust原生回归默认实际运行（库单元36）。`tests/jetstream.rs` 回归与官方客户端typed Config同构，任何环境都运行。
- clean-test仍77步，第77步设置env运行13个参考差分（日志110）；summary包含官方客户端 S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50 checks/events。
- **v0.44.0/v0.45.0 实际 clean 证据**：PyPI/GitHub/crates.io网络不可用，传统Python77步套件未通过、不计；新增并运行 `scripts/clean-rust-test.sh` Rust-only clean WSL：全新工作根/CARGO_HOME/target，Rust114通过0失败（v0.52），参考差分13测试/127 normalized events实际PASS（日志110），summary `passed:true`/`legacy_python_clean_test:not-run-offline`。传统套件最后通过证据仍为v0.43。
- 客户端依赖来自 nats-io/nats.rs 的 crates.io 发布；WSL干净环境编译缓存独立，随后清理。
- v0.44.0 clean run时GitHub release下载持续出错（SSL EOF/超时）；`clean-test.sh`增加离线fallback：从已缓存的官方 `nats:2.15.4` Kiri镜像提取 `/nats-server` 到全新工作目录，验证 `--version`=v2.15.4并记录 `reference-kiri-fallback.log`（source/sha256/version）；只复用镜像层缓存，不复用旧测试数据/构建产物；Kiri smoke步骤仍诚实KIRI_SKIP=1。 同时crates.io下载超时：`NATS_CLEAN_REUSE_LOCAL_CARGO_CACHE=1` 仅把已下载的registry/index cache复制进本次全新CARGO_HOME并启用 `CARGO_NET_OFFLINE=true`；target/work root全新，产物记录 `clean-env-cargo-cache.log`。
- 历史 `tests/differential/*.py`、`tests/interop/*.py` 仍为旧辅助校验，未全量改为官方客户端或Rust；本版把 S43/S44 外部参考差分测试客户端升级为官方 async-nats，诚实不宣称已无Python/nats-py。

### v0.53.0/v0.54.0 修正：consumer max_deliver=0归一化与落点修复

- S51官方typed显式max_deliver0与参考一致，归一无限制-1；v0.53最初0归一化误插stream parser；v0.54原生回归`consumer_max_deliver_zero_normalizes_to_unlimited`使用typed风格config包装验证0→-1、缺失→-1、1/2/5保持，暴露并修正落点至consumer parser；修正后原生与官方S51实际PASS。仍不外推其他非法值/混合pending等。


### v0.55.0 新增：S52 max_deliver耗尽消息ACK语义

`s52_exhausted_ack_official_nats_rs_client_reference_differential`：max_deliver2 ack_wait250ms，hello首交/重投不ack，耗尽后交付world；此时对已耗尽hello发送官方ack，再ack world；7 normalized events。参考语义：ACK exhausted会移除pending、redelivered降0、更新ack_floor.last_active，但**不推进ack_floor seq**；候选旧js_ack误推进floor。修复js_ack exhausted分支remove+ack_last_active+return。修正后PASS；不覆盖half-ack/乱序ACK/DELETE等。


### v0.56.0 新增：S53 Progress ACK续期与连续ack_floor

`s53_progress_ack_official_nats_rs_client_reference_differential`：ack_wait600ms首交hello不ack→300ms官方Progress `+WPI`→再400ms→next pull直接world→ack world；6 normalized events候选=参考。Progress刷新未耗尽pending定时不增delivery；ACK world而更早hello仍pending时ack_floor保持0/0，候选旧max错误2/2；改连续前缀后PASS。边界不覆盖TERM/DoubleAck/half-ack/乱序多重gap/主动timer/push等。


### v0.57.0 新增：S54 TERM ACK终结

`s54_term_ack_official_nats_rs_client_reference_differential`：首交hello后官方`ack_with(AckKind::Term)`发送`+TERM`，候选旧忽略导致重投；修复js_ack接受+TERM为终结ACK，移除pending并按连续前缀推进floor，下一pull直接world并ACK；6 normalized events候选=参考；API2/0/5；PASS。边界不覆盖DoubleAck/half-ack/多次TERM/已耗尽TERM/Progress交互等。


### v0.58.0 新增：S55 Double ACK等待服务器确认

`s55_double_ack_official_nats_rs_client_reference_differential`：官方`double_ack().await`向ACK subject发带reply inbox的ACK并等响应；候选旧不回复导致`double ack response timed out`。修复js_ack外层对非空reply发布空确认；double后floor1/1/red0/ackpending0/pending1，下一pull world2/2，ACK world floor2/2；6 normalized events候选=参考，API2/0/5，实际PASS。边界不覆盖double_ack_with TERM/NAK等其他ACK类型、非法reply/无responder、多确认顺序等。


### v0.59.0 新增：S56 Double delayed NAK

`s56_double_delayed_nak_official_nats_rs_client_reference_differential`：官方`double_ack_with(AckKind::Nak(Some(300ms))).await`带reply inbox并等确认；确认后至350ms delivered1/1/red0/ackpending1/pending1；到期下一次pull重投2/1/red1；ACK后floor2/1/red0/ackpending0/pending1；8 normalized events候选=参考，API2/0/5，PASS。验证v0.58 reply wrapper兼容delayed NAK与v0.50延迟调度；边界不外推double_ack_with Progress/Term/Ack、非法reply、多确认乱序等。


### v0.60.0 新增：S57 Double Progress ACK确认与续期

`s57_double_progress_ack_official_nats_rs_client_reference_differential`：ack_wait600ms，300ms时官方`double_ack_with(AckKind::Progress).await`带reply inbox确认并续期，400ms后next pull直接world→ACK world；6 normalized events候选=参考；确认后仍delivered1/1/red0/ackpending1；world2/2/red0/ackpending2/pending0；ACK world而hello仍pending floor0/0/red0/ackpending1；API2/0/5；PASS。无需新服务端改动，验证v0.58 wrapper与v0.56 Progress续期组合；边界不外推其他double_ack_with组合、非法reply、多确认乱序等。


### v0.61.0 新增：S58 Double TERM ACK确认与终结

`s58_double_term_ack_official_nats_rs_client_reference_differential`：官方`double_ack_with(AckKind::Term).await`带reply inbox发送+TERM并等确认→下一pull直接world→ACK world；6 normalized events候选=参考；确认后floor1/1/red0/ackpending0/pending1；world2/2/ackpending1/pending0；ACK world floor2/2/ackpending0；API2/0/5；PASS。无需新服务端改动，验证v0.58 reply wrapper与v0.57 TERM贯通；边界不外推非法reply/多确认乱序/其他组合等。


### v0.62.0 新增：S59 max_ack_pending=1限制新交付

`s59_max_ack_pending_official_nats_rs_client_reference_differential`：首交hello不ack，probe fetch max1 expires400ms不得收到world；ACK hello后下一pull交付world并ACK；7 normalized events候选=参考；实现js_consumer_next active非exhausted pending计数与可用slot限制，重投不占新slot；断言首交1/1/ackpending1/pending1；探测保持；ACK hello floor1/1/ackpending0/pending1；world2/2/ackpending1/pending0；ACK world floor2/2/ackpending0；API2/0/5；PASS。边界不外推max_ack_pending0/多槽/重投占槽/混合exhausted/主动timer/push等。


### v0.63.0 新增：S60 max_ack_pending=0归一默认1000

`s60_max_ack_pending_zero_official_nats_rs_client_reference_differential`：显式max_ack_pending0按默认1000；首交hello不ack，下一pull仍world→ACK world；5 normalized events候选=参考；首交1/1/ackpending1/pending1；world2/2/ackpending2/pending0；ACK world floor0/0 gap/ackpending1；API2/0/5；修复js_parse_consumer_config 0→1000，避免v0.62误算0槽；正数上限1/1000保持；PASS。边界不外推负值/多槽并发/重投占槽/混合exhausted/主动timer/push等。


### v0.64.0 新增：S61 max_ack_pending满槽时已有pending到期重投

`s61_max_ack_pending_redelivery_official_nats_rs_client_reference_differential`：max_ack_pending1 ack_wait250ms首交hello不ack满槽→sleep400ms下一次pull仍重投已有hello→ACK；5 normalized events候选=参考；首交1/1/red0/ackpending1/pending1；重投2/1/red1/ackpending1/pending1；ACK floor2/1/red0/ackpending0/pending1；API2/0/5；PASS。验证v0.62仅new_messages受available_ack_slots限制，已有pending重投不占新slot；边界不外推多槽并发/新消息重投混合满槽等。


### v0.65.0 新增：S62 max_ack_pending=2多槽限流/释放/乱序ACK

`s62_max_ack_pending_two_official_nats_rs_client_reference_differential`：3消息、max_ack_pending2，批量fetch2满槽、probe第三新交付阻止；ACK hello释放一槽交付third；先ACK third而world仍pending floor保持1/1 gap；再ACK world floor3/3；8 normalized events候选=参考；API2/0/5；PASS。无需服务端新增改动，验证v0.62多槽限流与v0.56连续floor；边界不外推neg值/同时重投混合/主动timer/push等。

### v0.66.0 原生回归：max_ack_pending零归一默认1000

新增`consumer_max_ack_pending_zero_normalizes_to_default`，验证typed config包装下显式0→1000、缺失→1000、1/2/1000保持；与v0.63官方S60互补，默认cargo test实际运行。


### v0.67.0 新增：S63 max_ack_pending=2满槽重投与乱序ACK（两处真实修复）

`s63_max_ack_pending_two_redelivery_official_nats_rs_client_reference_differential`：3消息max_ack_pending2 ack_wait250ms，批量fetch2满槽，sleep400到期重投已有hello不占新slot，ACK world再ACK重投hello；6 normalized events候选=参考；API2/0/5；PASS。
修复1 redelivery不再回退delivered.stream_seq，用max保留world2；修复2 JsPending.first_consumer_seq首次未ACK跟踪，ACK world后hello重投最新3但首次1未ACK，floor consumer应0而非旧3-1=2；stream floor连续前缀保持。边界不外推更复杂多次交错重投/多槽同时满/主动timer/push等。


### v0.68.0 新增：S64 max_ack_pending=2释放槽后同批重投+新交付

`s64_max_ack_pending_refill_batch_official_nats_rs_client_reference_differential`：3消息max_ack_pending2 ack_wait250ms，批量fetch2满槽→sleep400 hello到期→ACK world释放槽→批量fetch2得到redelivery hello与new third→ACK third再ACK hello；7 normalized events候选=参考；API2/0/5；PASS。无需服务端新增算法，验证v0.62槽释放/重投优先/新容量与v0.67 first_consumer_seq/stream max组合；边界不外推更复杂多redelivery+多new/负值/主动timer/push等。


### v0.69.0 新增：S65 max_deliver=1耗尽释放max_ack_pending槽并同pull交付world

`s65_max_deliver_one_max_ack_one_official_nats_rs_client_reference_differential`：max_deliver1 max_ack_pending1 ack_wait250ms首交hello不ack满槽→400ms到期耗尽→下一pull需用释放槽交付world→ACK world；5 normalized events候选=参考；API2/0/5；真实修复active_pending改在exhausted标记后实时统计；修复前fetch无消息失败，修复后PASS。边界不外推更复杂耗尽/重投混合、max_deliver0与max_ack1组合等。


### v0.70.0 新增：S66两个pending同时耗尽释放两个max_ack_pending槽

`s66_two_exhausted_release_official_nats_rs_client_reference_differential`：3消息max_deliver1 max_ack_pending2 ack_wait250ms批量fetch2满槽→两pending同时到期耗尽→下一pull释放两槽交付third→ACK third；5 normalized events候选=参考；API2/0/5；PASS。无需服务端新增改动，验证v0.69实时active统计多pending释放；边界不外推耗尽后带重投混合/更多pending槽/负值/主动timer/push等。


### v0.71.0 新增：S67两个pending先重投一轮再达到max_deliver=2耗尽释放槽

`s67_two_redelivered_then_exhausted_official_nats_rs_client_reference_differential`：3消息max_deliver2 max_ack_pending2 ack_wait250ms批量fetch2→sleep400重投两pending升级deliveries2→再sleep400达上限均exhausted释放两槽→下一pull third→ACK third；6 normalized events候选=参考；API2/0/5；PASS。无需服务端新增改动，验证v0.67 stream max/first_consumer_seq与v0.69实时active多槽释放组合；边界不外推多次交错重投/不同pending不同上限/主动timer/push等。


### v0.72.0 新增：S68 max_deliver=2与max_ack_pending=1组合

`s68_max_deliver_two_max_ack_one_official_nats_rs_client_reference_differential`：max_deliver2 max_ack_pending1 ack_wait250ms首交hello不ack满槽→sleep400重投hello不ack→再sleep400耗尽释放槽→world交付→ACK world；6 normalized events候选=参考；API2/0/5；PASS。无需服务端新增改动，验证重投不占新slot、耗尽实时释放槽、stream max/first floor组合；边界不外推更多重投轮次/其它组合/主动timer/push等。


### v0.73.0 新增：S69 max_deliver=0归一unlimited与max_ack_pending=1组合

`s69_max_deliver_zero_max_ack_one_official_nats_rs_client_reference_differential`：max_deliver显式0归一unlimited，max_ack_pending1 ack_wait250ms首交hello不ack满槽→sleep400到期已有hello重投不占新slot→ACK重投；5 normalized events候选=参考；API2/0/5；PASS。无需服务端新增改动，验证v0.54零归一与v0.62满槽重投组合；边界不外推更多特殊值/满槽混合耗尽/主动timer/push等。


### v0.74.0 新增：S70 max_deliver=0 unlimited与max_ack_pending=1连续两轮重投

`s70_max_deliver_zero_max_ack_one_repeated_official_nats_rs_client_reference_differential`：max_deliver0归一-1、max_ack_pending1 ack_wait250ms首交hello不ack满槽→sleep400重投1不ack→再sleep400重投2不ack→ACK重投2；6 normalized events候选=参考；API2/0/5；PASS。无需服务端新增改动，验证unlimited可持续多轮、满槽已有pending重投不占slot、唯一消息redelivered保持1；边界不外推其它特殊值/永久重投/后台timer/push等。


### v0.75.0 新增：S71 typed push consumer基础交付/ACK/push_bound

`s71_typed_push_consumer_official_nats_rs_client_reference_differential`：官方push::Config durable pusher deliver_subject _INBOX.deliver filter orders.new deliver all explicit ACK instant；PushConsumer::messages()已有hello/world!!交付并ACK→publish third交付未ACK→ACK third并flush；4 normalized events候选=参考；API2/0/5；真实修复push_bound：绑定deliver_subject时true并监控输出，未绑定省略。实际PASS；边界仅单节点内存基础typed push，不外推queue/max_waiting/重投/heartbeat/flow control/rate limit/集群。


### v0.76.0 新增：S72 typed push立即NAK重投（两处真实修复）

`s72_typed_push_nak_official_nats_rs_client_reference_differential`：官方PushConsumer ack_with(AckKind::Nak(None))→立即重投hello并与world ACK→监控→third交付ACK；4 normalized events候选=参考；API2/0/5；修复js_ack_inner立即NAK调用js_push_deliver及js_push_deliver due pending重投优先/stream max/计数；实际PASS。边界仅立即NAK单消息子集，不外推delayed NAK timer/ack_wait后台重投/flow control/heartbeat/queue等。


### v0.77.0 新增：S73 typed push max_ack_pending=1限流与ACK释放槽交付

`s73_typed_push_max_ack_pending_one_official_nats_rs_client_reference_differential`：typed push explicit ACK max_ack_pending1订阅后300ms不得提前交world；hello ACK/flush释放槽→world交付ACK→publish third交付ACK；4 normalized events候选=参考；API2/0/5；真实修复push新消息按max-active截断（due redelivery不占新槽）与ACK后触发push交付等待新消息。仅覆盖单槽静态已有+随后new子集，不外推多槽/满槽重投/耗尽/ack_wait timer/delayed NAK/flow control/heartbeat/queue等。


### v0.78.0 新增：S74 typed push max_ack_pending=2多槽并发交付

`s74_typed_push_max_ack_pending_two_official_nats_rs_client_reference_differential`：typed push explicit ACK max_ack_pending2并发收已有hello/world不ACK→逐条ACK→flush/轮询至ackpending0→publish third交付ACK；4 normalized events候选=参考；API2/0/5；PASS。无需服务端新增算法，验证v0.77 push容量max-active=2及ACK/new交付；边界仅静态多槽+随后new，不外推满槽阻塞third/首ACK释放交付third/重投耗尽/ack_wait timer/delayed NAK/flow control/heartbeat/queue等。


### v0.84.0 新增：S75 typed push max_ack_pending=2满槽阻塞third、ACK释放一槽补交third

`s75_typed_push_full_refill_official_nats_rs_client_reference_differential`：typed push explicit ACK maxack2并发hello/world不ACK满槽→publish third→300ms不交付→ACK hello→third交付（delivered3/3 floor1/1 ackpending2 pending0）→ACK third/world→floor3/3 ack0；3 normalized events候选=参考；API2/0/5；PASS。无服务端新增改动，验证v0.77 push容量截断/next_seq保留/ACK释放补交/floor；边界仅单次释放补交子集，不外推耗尽/到期重投/多槽同时释放/flow control/heartbeat/delayed NAK/queue等。


### v0.84.0 原生回归扩展：max_deliver其它负值归一unlimited

依据上游setConsumerConfigDefaults，扩展consumer_max_deliver_zero_normalizes_to_unlimited：-1/-2/-3均归一-1；不新增函数，Rust总数仍141、参考差分38/267不变。仅非pedantic归一，不包含pedantic错误响应。


### v0.85.0 新增：S76 typed push `ack_wait` 到期服务器主动定时重投

`s76_typed_push_ack_wait_timer_official_nats_rs_client_reference_differential`：官方 `async-nats 0.53.0` typed `consumer::push::Config` durable `pusher`、`deliver_subject="_INBOX.deliver"`、filter `orders.new`、deliver all、explicit ACK、instant，显式 `ack_wait=500ms`；已有 hello/world!! 两条交付后均不 ACK，**不发送任何 pull、publish、NAK 或 ACK**，等待服务器主动重投两条；确认 `Message::info()` 首次 delivered=1/consumer_seq=1,2/stream_seq=1,2，到期重投 delivered=2/consumer_seq=3,4/stream_seq=1,2；官方 `message.ack().await` 两条后 flush 并轮询 `num_ack_pending==0`，再发布 third!! 并 ACK。

- **4 normalized events**：event0 创建后 delivered0/0、num_pending2、num_ack_pending0；event1 两条定时重投后未 ACK delivered4/2、ack_floor0/0、num_redelivered2、num_ack_pending2、num_pending0；event2 ACK 两条后 ack_floor4/2、num_redelivered0、num_ack_pending0、num_pending0；event3 third!! 交付 ACK 后 delivered5/3、ack_floor5/3、num_ack_pending0、num_pending0；全程 API counters 2/0/5；候选=参考全部事件，实际 PASS。
- **真实服务端新增算法**：旧 `js_push_deliver` 的 due pending 只检查显式 `redeliver_at`（立即/延迟 NAK），且只在 SUB/PUB/ACK/NAK 调用；没有发布/拉取/确认时永不重投。新增 JetStream 启用时的可取消 `js_push_maintenance_loop`（10ms ticker、skip missed ticks），`js_push_redeliver_due` 选择本地存在 deliver subject 兴趣且存在到期未耗尽 pending 的 push consumer；`js_pending_due` 统一 `redeliver_at` 与 `delivered_at+ack_wait`；`js_push_deliver` 无本地投递兴趣直接返回，到期达到 `max_deliver` 标 exhausted 并在 `max_ack_pending-active` 新槽计算中扣除，重投在前新消息在后；`js_trigger_push_for_subject` 支持 wildcard 订阅匹配。与上游 `trackPending`/`checkPending` 的每 pending timer + 1ms 余量相比，候选为合并 ticker，故仅声明已测行为/事件等价，不声明逐 timer 时序等价。
- **边界**：单节点内存 typed push explicit ACK、本地投递兴趣存在、`ack_wait=500ms`、两条已有消息同时到期并自动重投、监控计数、ACK 后 floor、后续新消息；不覆盖 heartbeat/flow control/queue deliver_group/运行时 max_waiting 队列、push delayed NAK 独立 timer 场景、push max_deliver 独立官方场景、持久化/file/Raft/集群等。Rust总143、参考差分39/271（official37），版本0.85.0，44场景/220图，Rust-only clean WSL通过。


### v0.86.0 新增：S77 typed push `max_deliver=1` 到期耗尽不重投

`s77_typed_push_max_deliver_one_timer_exhaustion_official_nats_rs_client_reference_differential`：官方 `async-nats 0.53.0` typed push `ack_wait=500ms`、`max_deliver=1`、durable pusher、deliver `_INBOX.deliver`、filter orders.new、explicit ACK、instant；订阅收到初始 hello/world!! 后均不 ACK，等待后台 timer 使两者 exhausted，`wait_push_acks` 至 `num_ack_pending==0` 并断言 200ms 无重投消息；发布 third!! 收到并仅 ACK third。

- **4 normalized events**：event0 delivered0/0、ack_floor0/0、pending2、ackpending0；event1（到期耗尽后未 ACK）delivered2/2、ack_floor0/0、num_redelivered0、ackpending0、pending0；event2（third!! 交付未 ACK）delivered3/3、ack_floor0/0、redelivered0、ackpending1、pending0；event3（ACK third 后）delivered3/3、ack_floor3/3、redelivered0、ackpending0、pending0；API counters全程2/0/5；候选=参考，实际 PASS。
- **实现/笔记修正**：探索中曾误认为到期耗尽会令监控 floor 立即推进并对候选加入即时重算，实际参考 event1/event2 `ack_floor` 仍为0/0，故撤回该语义改动；v0.85 既有代码四事件已全部匹配。最终仅按参考修正断言，并把 ACK 路径原有 floor 计算提取为 `js_recompute_ack_floor`（纯重构，不改变运行时语义）。`server/consumer.go` `hasMaxDeliveries`/`moveAckFloor` 与 `server/store.go` `nextPending` 的 Go 内部变量不能直接推导 `/jsz` 投影时序，以参考事件为准。
- **边界**：单节点内存 typed push explicit ACK、max_deliver=1、两条已有消息同时到期不重投、ACK third 后 floor；不覆盖 push max_deliver=2 多轮自动重投/耗尽、Progress/TERM 后台 timer 组合、heartbeat/flow control/queue/持久化/集群等。


### v0.86.0 新增：S78 typed push delayed NAK 300ms 单条自动定时重投

`s78_typed_push_delayed_nak_timer_official_nats_rs_client_reference_differential`：官方 typed push `ack_wait=5s`，初始 hello/world!! 交付；对 hello 调用官方 `ack_with(AckKind::Nak(Some(Duration::from_millis(300))))` + `client.flush()`，之后不再发送任何 pull/publish/ACK；仅 delayed NAK 300ms 截止由后台 timer 触发 hello 重投（`Message::info()` delivered=2/stream_seq=1/consumer_seq=3）；随后 ACK 重投 hello 与原 world，再发布 third!! 接收并 ACK。

- **4 normalized events**：event0 delivered0/0、ack_floor0/0、pending2、ackpending0；event1（hello 自动重投后）delivered3/2、ack_floor0/0、num_redelivered1、ackpending2、pending0；event2（ACK 重投 hello 与原 world 后）delivered3/2、ack_floor3/2、redelivered0、ackpending0、pending0；event3（third!! ACK 后）delivered4/3、ack_floor4/3、redelivered0、ackpending0、pending0；API counters全程2/0/5；候选=参考，实际 PASS。
- **验证点**：`ack_wait=5s` 远大于 300ms 延迟，期间无其他输入，证明重投来自 v0.85 `js_pending_due` 的显式 `redeliver_at` 分支 + 10ms maintenance timer；无需服务端新增语义。边界：单节点内存 typed push explicit ACK 的 delayed NAK 单条自动重投子集，不覆盖多 pending delayed NAK/Progress/TERM 组合/heartbeat/flow control/queue/持久化/集群等。Rust总145、参考差分41/279（official39），版本0.86.0，44场景/220图，Rust-only clean WSL通过。
- **v0.86.0 时序稳健化**：clean 首次运行 S57 double Progress 时 Progress 窗口过窄导致偶发收到重投 hello；将 S53/S57 Progress 场景 `ack_wait` 统一拓宽为 `8000ms`，Progress 前等待 `3000ms`、Progress 后到 next pull 共 `6000ms`（S53 中间600ms 观察），语义断言不变，参考/候选仍逐事件精确比较。


### v0.87.0 新增：S79 `deliver_policy=by_start_sequence` 官方 typed pull

`s79_deliver_by_start_sequence_official_nats_rs_client_reference_differential`：官方 typed pull `pull::Config { durable_name:"C1", deliver_policy: DeliverPolicy::ByStartSequence { start_sequence: 3 }, ack_policy: Explicit, filter_subject:"orders.>", .. }`；stream ORDERS(memory/orders.*) 发布 hello/world!!/third!!/fourth! 四条；只交付 third!! 与 fourth!，验证初始投影与 ACK 后 floor。

- **4 normalized events**：event0 创建后 delivered0/2、ack_floor0/2、num_pending2、ackpending0；event1 third 拉取未ACK delivered1/3、floor0/2、ackpending1、pending1；event2 ACK third 后 floor1/3、ackpending0、pending1；event3 fourth ACK 后 delivered2/4、floor2/4、ackpending0、pending0；API counters 2/0/5；候选=参考，实际 PASS。
- **真实实现**：新增 `js_select_starting_sequence` 支持 `by_start_sequence`/`by_start_time`、校验 start 参数与策略组合（上游 `JSConsumerInvalidPolicyErrF` 400/10094），并修正 `last` 尊重 filter、初始 `delivered_stream_seq`/`ack_floor_stream_seq` 统一为起始序列-1。S79 验证显式 start_sequence=3 时 next_seq=3、初始 floor/stream=2；候选从 v0.86 将未识别 by_start_* 当 all 的错误行为修复。


### v0.87.0 新增：S80 `deliver_policy=by_start_time` 官方 typed push

`s80_deliver_by_start_time_push_official_nats_rs_client_reference_differential`：ORDERS(memory/orders.*) 先发布 hello，等100ms捕获UTC `time::OffsetDateTime::now_utc()` 作为起点，再等100ms发布 world!!、third!!；官方 typed push `DeliverPolicy::ByStartTime { start_time }`、durable pusher、deliver `_INBOX.deliver`、explicit ACK、filter orders.>；只推送 world!!/third!!（info stream_seq2/3、consumer_seq1/2），ACK后再发布 fourth!（stream4/consumer3）并ACK。

- **4 normalized events**：event0 创建后 delivered0/1、ack_floor0/1、num_pending2、ackpending0；event1 两条交付未ACK delivered2/3、floor0/1、ackpending2、pending0；event2 ACK两条后 floor2/3、ackpending0、pending0；event3 fourth! ACK后 delivered3/4、floor3/4、ackpending0、pending0；API counters 2/0/5；候选=参考，实际 PASS。
- **真实实现**：`js_select_starting_sequence` 对 `by_start_time` 解析 `opt_start_time` 与每条消息 `time` 的 RFC3339（Cargo `time` 启用 `parsing`），选择首条 `message.time >= start_time` 的消息序列，否则 `last_seq+1`；初始 floor 为所选序列-1；S80 验证 hello 被排除、后续新消息继续按 next_seq 交付。边界：单节点内存 stream/单 filter 子集；不覆盖 last_per_subject 全量 skip-list、KV watcher 重启恢复、clustered/mirrored/source/file/Raft。Rust总147、参考差分43/287（official41），版本0.87.0，44场景/220图，Rust-only clean WSL通过。


### v0.88.0 新增：S81 typed push `deliver_group` 两队列成员随机分发

`s81_typed_push_deliver_group_official_nats_rs_client_reference_differential`：官方 typed push `deliver_group:Some("workers")`、durable pusher、deliver `_INBOX.deliver`、DeliverPolicy::New、explicit ACK、instant、filter orders.new、ack_wait30s；同一 consumer 调用两次 `messages()`，async-nats 对 deliver_group 自动 `queue_subscribe("_INBOX.deliver","workers")` 两个成员；flush并等待 `push_bound=true` 后发布 `job-00..job-31` 共32条新消息；并行从两官方消息流收取，断言32条 payload 无重无漏、两成员都实际收到至少一条；逐条 ACK/flush/等待 ackpending0。

- **3 normalized events**：event0 创建后 delivered0/0、push_bound省略、pending0；event1 两队列成员绑定后 delivered0/0、push_bound true、pending0、ackpending0；event2 全部ACK后 delivered consumer_seq32/stream_seq32、ack_floor32/32、num_redelivered0、num_ack_pending0、num_pending0、push_bound true；API counters全程2/0/5；候选=参考，实际 PASS。
- **真实服务端修复**：`State::deliver_js_message` 旧每个 qsubs 组固定 `group.first()`，多成员队列组会集中到最低订阅id；现随机起点 `fastrand::usize(..group.len())`，按 `(start+offset)%len` 尝试 `State::deliver`，首个成功停止，失败回退下一成员，保持每组每条至多一次。该行为与 core `publish_with_responders` 的队列起点策略和上游 sublist 队列投递语义一致；不声明逐次随机序列与上游相同或精确均衡。
- **同步/稳定性**：S81 重复运行首次曾偶发候选 event1 `push_bound=None`（flush后立即观察与队列订阅绑定竞态）；新增 `wait_push_bound` 轮询（2s上限）确认绑定后再观察，未放宽任何语义/分布断言；随后连续10次全部通过。边界：单节点内存一个deliver_group两成员、New后32条新消息、explicit ACK、默认max_ack_pending；不覆盖已有积压首订阅分配、多队列组/混合psub、queue权重、满载/重投多成员、heartbeat/flow control/pause/持久化/集群。Rust总148、参考差分44/290（official42），版本0.88.0，44场景/220图，Rust-only clean WSL通过。


### v0.89.0 新增：S82 typed push `push_bound` 订阅绑定→退订解除→重绑定

`s82_typed_push_unbind_and_rebind_official_nats_rs_client_reference_differential`：官方 typed push durable pusher、deliver `_INBOX.deliver`、filter orders.new、DeliverPolicy::New、explicit ACK、instant、ack_wait30s；首次 `consumer.messages()` + flush + `wait_push_bound`；随后 drop 官方订阅流（`Subscriber::drop` best-effort UNSUB）+ flush + `wait_push_unbound`；再次 `messages()` + flush + `wait_push_bound`，发布 hello 接收并 ACK。

- **5 normalized events**：event0 创建后 delivered0/0、无push_bound、pending0；event1 首次订阅绑定后 delivered0/0、push_bound true；event2 退订后 delivered0/0、无push_bound、pending0、ackpending0；event3 重绑定并交付hello未ACK delivered1/1、ack_floor0/0、ackpending1、pending0、push_bound true；event4 ACK hello后 delivered1/1、ack_floor1/1、num_redelivered0、ackpending0、pending0、push_bound true；API counters全程2/0/5；候选=参考，实际 PASS，连续10次重复通过。
- **真实服务端修复**：旧 `push_bound` 只在 SUB 命中时置 true，UNSUB/达到max自动退订/断开/二次CONNECT RemoveBatch 后从不清除，导致监控错误保留 `push_bound:true`。新增 `State::js_refresh_push_bindings`（锁内按 deliver_subject 重算 `js_has_delivery_interest` 并写回），在 `State::remove_sub` 与 `State::clear_client_subs` 后调用；SUB 仍由 js_trigger 立即置 true/交付；maintenance loop继续只扫描绑定consumer。边界：单节点内存 typed push 本地兴趣绑定/解除/重绑定与一条新消息；不覆盖gateway/leafnode/cluster active/心跳/flow control/inactive GC/pause/queue偏好等。Rust总149、参考差分45/295（official43），版本0.89.0，44场景/220图，Rust-only clean WSL通过。


### v0.90.0 新增：S83 typed push `headers_only` 与 `Nats-Msg-Size`

`s83_typed_push_headers_only_official_nats_rs_client_reference_differential`：官方 typed push durable pusher、deliver `_INBOX.deliver`、filter orders.new、DeliverPolicy::All、explicit ACK、instant、ack_wait30s、`headers_only:true`；官方 `publish_with_headers` 发 `X-Test: yes` + `hello`（5字节），普通 `publish` 发 `world!!`（7字节）；交付两条后逐条 ACK、flush、等待 ackpending0。

- **3 normalized events**：event0 创建后 delivered0/0、floor0/0、pending2、ackpending0；event1 两条交付未ACK delivered2/2、floor0/0、ackpending2、pending0、push_bound true；event2 ACK两条后 delivered2/2、floor2/2、redelivered0、ackpending0、pending0、push_bound true；API counters全程2/0/5；候选=参考，实际 PASS。
- **真实服务端修复**：旧 push `headers_only` 仅将 data 置空而保留原 headers，缺少上游 `convertToHeadersOnly` 添加的 `Nats-Msg-Size: <原payload长度>`（无用户头时甚至为裸MSG）；pull 路径完全未处理 headers_only。新增 `js_delivery_parts`，在 push/pull 的 redelivery/new 四循环统一调用：headers_only 时保留用户 headers、追加 `Nats-Msg-Size: N\r\n\r\n`、payload为空；消息两条交付分别断言 `Nats-Msg-Size: 5` + `X-Test: yes`、`Nats-Msg-Size: 7` 且无 X-Test。原生 `tests/jetstream.rs::kv_ordered_consumers_support_keys_watch_and_history` 修正旧期待为 HMSG 并断言 Nats-Msg-Size 2/0 与 KV-Operation DEL。
- 边界：headers_only 只在单节点内存 typed push 两条交付验证；pull/重投共用helper未独立官方场景；不覆盖heartbeat/flow control/queue/持久化/集群。Rust总150、参考差分46/298（official44），版本0.90.0，44场景/220图，Rust-only clean WSL通过。


### v0.91.0 新增：S84 typed pull `last_per_subject` 初始快照与后续消息

`s84_pull_last_per_subject_official_nats_rs_client_reference_differential`：官方 typed pull `DeliverPolicy::LastPerSubject`、durable C1、explicit ACK、filter `orders.>`、ack_wait30s；memory stream `ORDERS`/`orders.*` 依次发布 `orders.a=a1(seq1)`、`orders.b=b1(2)`、`orders.a=a2(3)`、`orders.b=b2(4)`、`orders.a=a3(5)`；创建后静态快照为每精确 subject 末条 `orders.b=b2(4)`、`orders.a=a3(5)`；再发布 `orders.a=a4(6)`、`orders.c=c1(7)`；连续拉取顺序必须为 `b2→a3→a4→c1`，`info stream_seq=4/5/6/7`、`consumer_seq=1/2/3/4`，逐条 ACK。

- **3 normalized events**：event0 创建后 delivered0/3、ack_floor0/3、num_pending2、ackpending0；event1 创建后新发布两条后 delivered0/3、floor0/3、num_pending4；event2 全部拉取/ACK后 delivered4/7、floor4/7、redelivered0、ackpending0、num_pending0；API counters全程2/0/5；候选=参考，实际 PASS。
- **真实实现**：`JsConsumer` 增 `skip_list: Vec<u64>` 和 `skip_resume: u64`；`JsStartingSelection` 返回起始投影与快照列表；`last_per_subject` 要求 filter、拒绝额外 start 参数、按精确 subject 取最大 seq 排序；pull/push新交付按剩余skip项（现有匹配消息）→ `seq>skip_resume` 后续全部消息；每交付一个skip项移除，最后一项后 `next_seq=skip_resume+1`，后续同subject新消息不再被折叠；`num_pending`按剩余skip项+新消息计数；既有KV ordered原生回归通过。
- **S41 CID稳定化**：参考官方server启动内部客户端分配使外部客户端cid首值可能5/6且第二外部cid可能带内部间隔；新增 `normalize_external_client_cids` 在S41对比前按首次出现顺序将每个不同外部cid规范映射为6,7,…（内部cid3/4→4保持），保留不同客户端身份和先后顺序；S41连续3次及全量47通过，不改变服务端cid语义。
- 边界：last_per_subject单节点内存初始每subject末条skip-list及后续新消息；不覆盖快照项被删/TTL/部分交付max_ack_pending截断后缺失条目清理/重置/重连/集群等；1.0 readiness仍为未达到。Rust总151、参考差分47/301（official45），版本0.91.0，44场景/220图，Rust-only clean WSL通过。


### v0.92.0 新增：S85 `last_per_subject` 删除快照项后的剪枝与无重复交付

`s85_pull_last_per_subject_deleted_snapshot_official_nats_rs_client_reference_differential`：ORDERS memory/orders.* 发 a1(1)/b1(2)/a2(3)/b2(4)/a3(5)；官方 typed pull LastPerSubject C1 explicit ACK filter orders.> ack_wait30s；创建后快照应为 b2(4)、a3(5)；用官方 `stream.delete_message(5)` 删除a3，再发布 a4(6)、c1(7)；连续pull/ACK验证 b2(4)→a4(6)→c1(7)，再发布 a5(8) 后pull必须直接得到a5(8)，不得重复交付旧a4/c1。

- **3 normalized events**：event0 创建后 delivered0/3、floor0/3、pending2、API2/0/5；event1 删除a3并发布新消息后 delivered0/3、floor0/3、pending3、API3/0/5；event2 全部ACK后 delivered4/8、floor4/8、redelivered0、ackpending0、pending0、API3/0/5；候选=参考，实际 PASS。
- **真实服务端修复**：旧 `skip_list`若包含首次交付前被删除的seq，收集候选时跳过缺失消息但状态不剪除；`skip_list`永久非空使分支反复选「所有seq>skip_resume」的创建后消息，后续重复交付。修复为pull/push先按现存消息计算`effective_skip_list`，候选按有效列表，修改consumer时写回有效列表；剪空则`next_seq=skip_resume+1`回普通分支。
- 边界：last_per_subject已覆盖快照项被删除后的剪枝与后续新消息无重复；仍不覆盖TTL到期、部分交付max_ack_pending截断后缺失条目、重置/重连/集群。Rust总152、参考差分48/304（official46），版本0.92.0，44场景/220图，Rust-only clean WSL通过。


### v0.93.0 新增：S86 基础 pull waiting requests（fetch等待后发布唤醒、空等到期清理）

`s86_pull_waiting_request_official_nats_rs_client_reference_differential`：ORDERS memory/orders.*，官方 typed pull C1 explicit ACK filter orders.> DeliverPolicy::New；先调用官方 `consumer.fetch().max_messages(1).expires(2s).messages()` 并flush，等待120ms后发布 `orders.new=hello`；等待中的官方fetch必须收到hello（info delivered1/stream1/consumer1），ACK；随后再发起空fetch `expires(250ms)`，服务器到期超时后流结束且不得交付消息。

- **3 normalized events**：event0 创建后 delivered0/0、floor0/0、pending0、ackpending0；event1 等待收到hello未ACK delivered1/1、floor0/0、redelivered0、ackpending1、pending0；event2 ACK后 delivered1/1、floor1/1、ackpending0、pending0；API counters全程2/0/5；候选=参考，实际 PASS。
- **真实服务端实现（P0子集）**：State新增 `js_pull_waiters: HashMap<(stream,consumer),VecDeque<JsPullWaiter>>`（reply/remaining/expires_at）；`js_consumer_next(...,allow_wait)->(response,delivered_count)`仅在 `no_wait&&expires==0` 立即404，`no_wait&&expires>0`（官方async-nats fetch实际发送`no_wait:true,expires:2000000000`）及普通wait消息不足时登记 waiter；新消息入库后调用 `js_service_pull_waiters_for_stream`；10ms维护tick调用 `js_expire_pull_waiters`（删除到期并回复NATS/1.0 408 Request Timeout）与FIFO waiter服务（剩余batch递归核心allow_wait=false，按交付量扣减，满批弹出）。
- 边界：仅基础等待/发布唤醒/到期清理；不声明max_waiting上限拒绝、等待多批次跨多次发布部分填充的完整监控、优先级组、heartbeat、复杂max_ack_pending/重投交互、signal/reset/恢复。Rust总153、参考差分49/307（official47），版本0.93.0，44场景/220图，Rust-only clean WSL通过。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.94.0 新增：S87 pull waiting batch 部分填充、动态 num_waiting 与 partial no_wait 终止

`s87_pull_waiting_batch_partial_fill_and_num_waiting_official_nats_rs_client_reference_differential`：ORDERS memory、官方typed pull C1 explicit ACK filter orders.> DeliverPolicy::New；先用官方 `batch().max_messages(3).expires(2s).messages()`（no_wait=false）等待；依次发布one、two，收到seq1/2但waiter继续等待剩余1；发布three后收到seq3并结束；ACK三条。再用官方 `fetch().max_messages(3).expires(2s).messages()`（no_wait=true）等待，只发布four一条，收到seq4后流必须结束而不是等待缺失2条；ACK four。

- **8 normalized events** 候选=参考：event0创建后全0；event1 batch等待中 delivered0/0 floor0/0 num_waiting1 ack0；event2 收到one/two后 delivered2/2 floor0/0 num_waiting1 ackpending2 pending0；event3 收到three后 delivered3/3 floor0/0 num_waiting0 ackpending3 pending0；event4 ACK三条后 delivered3/3 floor3/3 num_waiting0 ackpending0 pending0；event5 fetch等待中 delivered3/3 floor3/3 num_waiting1 ack0；event6 收到four且流结束后 delivered4/4 floor3/3 num_waiting0 ackpending1 pending0；event7 ACK four后 delivered4/4 floor4/4 num_waiting0 ackpending0 pending0；API全程2/0/5；实际 PASS。
- **真实服务端增强**：`JsConsumer.waiting_count`登记+1、满批/no_wait弹出-1、到期批量-1、DELETE清理，`js_consumer_json.num_waiting`输出真实值；`JsPullWaiter.no_wait`保留原始no_wait：官方fetch（no_wait=true+expires>0）排空当前可用消息但未满batch时回 `NATS/1.0 404 No Messages` 结束流，官方batch（no_wait=false）继续等待跨发布补满。确认官方 `fetch()`为no_wait=true、`batch()`为no_wait=false。
- 边界：仍不覆盖max_waiting上限拒绝、等待请求对应连接断开/兴趣丢失清理、优先级组、heartbeat、复杂max_ack_pending/重投交互、signal/reset/恢复。Rust总154、参考差分50/315（official48），版本0.94.0，44场景/220图，Rust-only clean WSL通过。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.95.0 新增：S88 pull max_waiting=1 拒绝第二个并发等待请求

`s88_pull_max_waiting_rejection_official_nats_rs_client_reference_differential`：ORDERS memory、官方typed pull C1 explicit ACK filter orders.> DeliverPolicy::New、max_waiting=1；先发起第一个fetch max1 expires2s并flush+等120ms，num_waiting1；再发起第二个相同fetch，500ms内被服务器409拒绝且无消息，num_waiting仍1；发布hello后首个waiter正常收到，ACK后全部恢复空闲。

- **4 normalized events** 候选=参考：event0创建后全0；event1第一wait在队列 num_waiting1 delivered0/0 floor0/0 pending0 ack0；event2第二请求被拒绝后 num_waiting仍1、delivered0/0 floor0/0 pending0 ack0；event3 hello交付并ACK后 num_waiting0、delivered1/1、floor1/1、redelivered0、ackpending0、pending0；API全程2/0/5；实际PASS。
- **真实服务端实现**：js_consumer_next登记前读取归一max_waiting、查询该consumer等待队列长度；`queued >= max_waiting`时不push、不增waiting_count，向reply发送`NATS/1.0 409 Exceeded MaxWaiting`并返回；已有等待请求不变。
- 边界：仍不覆盖max_waiting>1复杂混合、连接断开/兴趣丢失清理、heartbeat抑制409、优先级组、复杂max_ack_pending/重投交互、signal/reset/恢复。Rust总155、参考差分51/319（official49），版本0.95.0，44场景/220图，Rust-only clean WSL通过。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.96.0 新增：S89 等待客户端断开/订阅兴趣丢失后清理孤儿waiter

`s89_pull_waiting_disconnect_interest_prune_official_nats_rs_client_reference_differential`：主官方客户端创建ORDERS memory与C1 explicit ACK filter orders.> New；独立官方客户端通过get_stream/get_consumer（新增2次API查询）发起 `fetch().max_messages(1).expires(30s).messages()` 并flush+等120ms，监控num_waiting1；释放整个等待客户端后，监控应在≤2s内回到num_waiting0，而不是保留到30s到期；期间delivered/ack_floor/ACK/pending均无变化。

- **3 normalized events** 候选=参考：event0创建后num_waiting0、delivered0/0、floor0/0、ack0、pending0，API2/0/5；event1等待登记 num_waiting1、delivered0/0、floor0/0、ack0、pending0，API4/0/5；event2连接关闭清理后 num_waiting0、delivered0/0、floor0/0、redelivered0、ackpending0、pending0，API4/0/5；实际PASS。
- **真实服务端实现**：State::js_prune_orphan_pull_waiters按(stream,consumer)过滤waiter，保留reply仍有匹配兴趣订阅的项，移除无兴趣项并按移除数递减waiting_count，空队列删key，不发回复；remove_sub与clear_client_subs在sublist移除后调用，覆盖UNSUB/自动退订/连接断开/重连清订阅。
- 边界：仍不覆盖按单请求的更复杂兴趣变化时序、heartbeat抑制409、优先级组、复杂max_ack_pending/重投交互、signal/reset/恢复。Rust总156、参考差分52/322（official50），版本0.96.0，44场景/220图，Rust-only clean WSL通过。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.97.0 新增：S90 pull idle heartbeat维持等待batch超过缺失检测期限

`s90_pull_idle_heartbeat_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK orders.>；官方batch(max_messages1,expires2s,heartbeat200ms).messages()并flush；用tokio timeout450ms持续轮询waiting.next，必须Pending（无消息/无错误/流不结束）；官方客户端若2×heartbeat=400ms没收到心跳会MissingHeartbeat，服务器须期间发送100 Idle Heartbeat；随后发布hello并正常收到ACK。

- **3 normalized events** 候选=参考：event0创建后全0；event1心跳维持450ms后 num_waiting1、delivered0/0、floor0/0、pending0、ack0；event2 hello交付并ACK后 num_waiting0、delivered1/1、floor1/1、redelivered0、ackpending0、pending0；API全程2/0/5；实际PASS。
- **真实服务端实现**：JsPullWaiter增加idle_heartbeat/next_heartbeat；登记非0设置下次心跳，服务部分交付后重置；维护tick调用js_send_pull_waiters_heartbeats，到点向reply发送`NATS/1.0 100 Idle Heartbeat`及`Nats-Pending-Messages: remaining`/`Nats-Pending-Bytes: 0`状态帧并更新下次时间，不影响交付/floor/pending/waiting_count。
- 边界：Pending-Bytes固定0（未实现max_bytes跟踪）、精确心跳相位、多waiter心跳与max_waiting抑制409交互、优先级、复杂max_ack/重投、signal/reset/恢复仍未覆盖。Rust总157、参考差分53/325（official51），版本0.97.0，44场景/220图，Rust-only clean WSL通过。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.98.0 新增：S91 max_waiting溢出且请求带心跳时不立即409

`s91_pull_max_waiting_heartbeat_suppresses_409_official_nats_rs_client_reference_differential`：ORDERS/C1 max_waiting=1 New explicit ACK orders.>；第一.fetch等待并登记num_waiting1；第二batch(max1,expires2s,heartbeat200ms)溢出，250ms timeout轮询第二流保持Pending（无立即409/结束/消息），drop第二流；监控仍num_waiting1；发布hello第一waiter正常收到并ACK；最终num_waiting0、delivered1/1、floor1/1、ack0/pending0。

- **4 normalized events** 候选=参考：event0创建后全0；event1第一wait num_waiting1 delivered0/0 floor0/0 pending0 ack0；event2心跳溢出请求未占队列 num_waiting仍1 delivered0/0 floor0/0 pending0 ack0；event3 hello交付并ACK后 num_waiting0 delivered1/1 floor1/1 redelivered0 ack0 pending0；API全程2/0/5；实际PASS。
- **真实服务端修复**：js_consumer_next max_waiting满分支只在idle_heartbeat为0时发送409；非0静默返回、不登记/不增waiting_count、不影响已有waiter。对应上游waiting.add失败后仅在hb==0时sendErr(409)。
- 边界：只断言客户端流250ms内不立即响应且未占队列；不声明被拒请求后续完整客户端错误形式。仍不覆盖max_bytes/Pending-Bytes非0、精确心跳相位、优先级、复杂max_ack/重投、signal/reset/恢复。Rust总158、参考差分54/329（official52），版本0.98.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.99.0 新增：S92 last_per_subject 快照项TTL到期后剪枝

`s92_pull_last_per_subject_ttl_expiry_official_nats_rs_client_reference_differential`：ORDERS memory max_age=500ms，发a1(1)/b1(2)/a2(3)/b2(4)/a3(5)；创建LastPerSubject C1 explicit ACK，快照pending2；等850ms并官方get_stream刷新使消息TTL过期；监控stream消息清空/pending0；再发a4(6)/c1(7)按序收到ACK，再发a5(8)直接得a5不重复旧消息。

- **4 normalized events** 候选=参考：event0创建后 delivered0/3、floor0/3、pending2、ack0、API2/0/5；event1 TTL过期刷新后 delivered0/3、floor0/3、pending0、ack0、API3/0/5；event2 a4/c1交付ACK后 delivered2/7、floor2/7、pending0、ack0；event3 a5交付ACK后 delivered3/8、floor3/8、pending0、ack0；实际PASS。
- **覆盖说明（无服务端逻辑改动）**：复用v0.92 effective_skip_list按现存消息剪枝；新增官方差分覆盖此前未测TTL边界。TTL过期由JS API触发的js_expire_stream同步，不声明独立后台定时精度。
- 边界：仍不覆盖部分快照交付max_ack截断/重置/重连/集群等；waiting的max_bytes/Pending-Bytes非0等仍未覆盖。Rust总159、参考差分55/333（official53），版本0.99.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.100.0 新增：pull waiting 408超时pending头（无新增官方场景）

- `js_expire_pull_waiters`保留过期waiter的reply/remaining，`js_pull_request_timeout_header`生成`NATS/1.0 408 Request Timeout\r\nNats-Pending-Messages: <remaining>\r\nNats-Pending-Bytes: 0\r\n\r\n`；原生库单测`pull_waiting_timeout_status_includes_pending_headers`断言remaining=3与0完整字符串。
- 既有官方S86空fetch到期仍端到端验证客户端流在超时后结束；本轮未新增官方S93，官方harness仍53个、参考差分55/333。库单元由35→36，Rust总160。版本0.100.0不是1.0；1.0仍未达到，多语言/重构/A-B后置门禁未启动。max_bytes/Pending-Bytes非0、精确相位/优先级/复杂重投等仍未覆盖。


### v0.101.0 新增：S93 last_per_subject max_ack_pending=1部分快照交付与后续更新

`s93_pull_last_per_subject_partial_snapshot_max_ack_one_official_nats_rs_client_reference_differential`：ORDERS memory发a1/b1/a2/b2/a3；LastPerSubject C1 explicit ACK ack_wait30s max_ack_pending=1，创建pending2；pull1只交付b2(4)，ACK释放槽；pull2交付a3(5)，ACK后快照耗尽；再发同subject a4(6)/a5(7)逐条交付ACK。验证既有skip-list/effective prune/槽释放/floor推进，无服务端逻辑改动。

- **6 normalized events** 候选=参考：event0创建后delivered0/3 floor0/3 pending2 ack0；event1 b2未ACK delivered1/4 floor0/3 pending1 ackpending1；event2 ACK后floor1/4 pending1 ack0；event3 a3未ACK delivered2/5 floor1/4 pending0 ackpending1；event4 ACK后floor2/5 pending0 ack0；event5 a4/a5交付ACK后delivered4/7 floor4/7 pending0 ack0 red0 waiting0；API全程2/0/5；实际PASS。
- 边界：只覆盖单节点内存pull；不声明push mixed/reset/重连/集群。Rust总161、参考差分56/339（official54），版本0.101.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.102.0 新增：S94 pull filter_subjects 多过滤数组

`s94_pull_filter_subjects_official_nats_rs_client_reference_differential`：ORDERS memory，官方C1 New explicit ACK ack_wait30s `filter_subjects=["orders.a","orders.b"]`；发布a1(1)/c1(2)/b1(3)/a2(4)，监控pending从0到3（c1排除）；pull/ACK仅按序收到a1(1)→b1(3)→a2(4)；最终delivered3/4、floor3/4、pending0、ack0、waiting0、red0。

- **3 normalized events** 候选=参考，API全程2/0/5，实际PASS。
- **真实服务端实现**：移除v0.7数组未实现拒绝；校验FilterSubjects空元素10139、与FilterSubject同时指定10136；JsConsumer保存filter_subjects Vec、共享js_subject_matches_filters用于last/last_per_subject起始、num_pending、pull/push候选；单filter保持。启用async-nats server_2_10 feature；新增consumer_limits:null→{}归一，S42–S47等原有序列化回归恢复。
- 边界：未新增push多filter官方场景、动态更新/filter非法组合全量、waiting max_bytes等。Rust总162、参考差分57/342（official55），版本0.102.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.103.0 新增：S95 typed push filter_subjects 多过滤

`s95_push_filter_subjects_official_nats_rs_client_reference_differential`：ORDERS memory发a1(1)/c1(2)/b1(3)/a2(4)；typed push pusher deliver `_INBOX.deliver` explicit ACK ack_wait30s filter_subjects orders.a/orders.b All；创建后pending3；官方PushConsumer.messages仅收到a1→b1→a2并ACK；最终delivered3/4 floor3/4 pending0 ack0 red0。

- **2 normalized events** 候选=参考，API2/0/5，实际PASS；验证v0.102共享匹配路径在push initial pending与分发生效，无服务端改动。
- 边界：未覆盖动态filter更新/复杂非法配置全量。Rust总163、参考差分58/344（official56），版本0.103.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.104.0 新增：S96 pull consumer update ack_wait30s→300ms缩短现有pending重投等待

`s96_pull_consumer_update_ack_wait_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK ack_wait30s；首次pull hello未ACK（delivered1/1 floor0/0 ackpending1）；官方stream.update_consumer将ack_wait更新为300ms；等450ms后重投同消息（delivered2 consumer_seq2 stream_seq1），ACK后delivered2/stream1 floor2/1 ack0 pending0 waiting0。

- **4 normalized events** 候选=参考：event0创建全0 API2/0/5；event1首次交付未ACK delivered1/1 floor0/0 ackpending1 API2/0/5；event2更新后运行状态保持、ack_wait改300ms API3/0/5；event3重投ACK后delivered2/stream1 floor2/1 ack0 pending0 waiting0 API3/0/5；实际PASS。
- **真实服务端实现（子集）**：解析CONSUMER.CREATE payload action；已存在consumer且action=="update"调用js_apply_consumer_update更新config的ack_wait/max_deliver/max_ack_pending/headers_only并保留运行状态；非update仍幂等返回旧配置。未实现全部可变字段/不可变字段拒绝校验。
- 边界：update其余字段/拒绝不可变字段/waiting max_bytes仍未覆盖。Rust总164、参考差分59/348（official57），版本0.104.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.105.0 新增：S97 consumer update max_ack_pending1→2无需ACK释放新交付槽

`s97_pull_consumer_update_max_ack_pending_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK max_ack_pending=1；发布one/two/three；首条one未ACK（delivered1/1 floor0/0 pending2 ackpending1），fetch max1 expires200ms被满槽阻塞无消息；官方update_consumer改max_ack_pending2后无需ACK first立即pull到two（delivered2/2 floor0/0 pending1 ackpending2）；ACK first/two后pull three并ACK，最终delivered3/3 floor3/3 pending0 ack0 red0 waiting0。

- **4 normalized events** 候选=参考，event0/1 API2/0/5，event2/3 API3/0/5；实际PASS。验证v0.104 action=update的max_ack_pending动态生效，无服务端逻辑修改。
- 边界：update其余字段/拒绝不可变字段/waiting max_bytes仍未覆盖。Rust总165、参考差分60/352（official58），版本0.105.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.106.0 新增：S98 consumer update动态filter orders.a→orders.b

`s98_pull_consumer_update_filter_subject_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK orders.a；发a1(1)/b1(2)，先pull a1 ACK（delivered1/1 floor1/1 pending0）；官方update_consumer将filter改为orders.b，API2→3；监控pending变1（b1重新匹配），delivered/floor保持；pull b1(2) ACK，再发b2(3)并pull ACK；最终delivered3/3 floor3/3 pending0 ack0 red0 waiting0。

- **4 normalized events** 候选=参考，event0/1 API2/0/5，event2/3 API3/0/5；实际PASS。
- **真实实现**：js_consumer_filter_subjects供create/update共用；js_apply_consumer_update替换consumer.filter_subjects；num_pending/交付按新filter与next_seq计算，历史新匹配消息可交付。未覆盖其余update字段/不可变字段拒绝/复杂filter更新组合。
- Rust总166、参考差分61/356（official59），版本0.106.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.107.0 新增：S99 consumer update max_deliver1→2耗尽前允许重投

`s99_pull_consumer_update_max_deliver_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ack_wait200ms/max_deliver1；发hello首交未ACK；到期前update max_deliver2（API2→3）；等250ms后重投成功（delivered2 consumer2 stream1）并ACK；最终delivered2/stream1 floor2/1 ack0 pending0 waiting0。

- **4 normalized events** 候选=参考，前2 API2/0/5，后2 API3/0/5；实际PASS，无服务端改动。
- **边界探针**：先耗尽max_deliver=1后再提高2，候选与参考普通pull均未复活pending；最终只声明耗尽前更新有效。
- Rust总167、参考差分62/360（official60），版本0.107.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.108.0 新增：S100 update拒绝不可变deliver_policy

`s100_pull_consumer_update_rejects_immutable_deliver_policy_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK orders.> ack_wait30s；官方update_consumer尝试deliver_policy New→All必须Err；监控API2→3、errors0→1；原consumer仍正常，发布hello pull/ACK成功，最终delivered1/1 floor1/1 pending0 ack0 waiting0。

- **3 normalized events** 候选=参考：event0 API2/0/5，event1/2 API3/1/5；实际PASS。
- **真实实现**：js_apply_consumer_update返回Result，先校验deliver_policy/ack_policy/replay_policy/max_waiting，变化则400/10003对应错误文本且不应用更新；相同再应用原有可变字段/filter。仍为子集校验。
- Rust总168、参考差分63/363（official61），版本0.108.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.109.0 新增：S101 consumer update headers_only false→true

`s101_pull_consumer_update_headers_only_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK headers_only=false；官方update改true；发hello5字节；pull得orders.new空payload、headers有Nats-Msg-Size=5；ACK后delivered1/1 floor1/1 pending0 ack0 waiting0。

- **3 normalized events** 候选=参考：event0 API2/0/5，event1/2 API3/0/5；实际PASS，无服务端改动。
- 验证v0.104 action=update headers_only动态生效和js_delivery_parts HMSG；未覆盖push headers_only更新/filter组合。
- Rust总169、参考差分64/366（official62），版本0.109.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.110.0 新增：S102 update拒绝不可变max_waiting + 扩大校验列表

`s102_pull_consumer_update_rejects_immutable_max_waiting_official_nats_rs_client_reference_differential`：C1默认max_waiting512；官方update尝试改100必须Err；API2→3/errors1；原consumer仍可hello pull/ACK，最终delivered1/1 floor1/1。代码同时把opt_start_seq/opt_start_time/heartbeat/flow_control加入不可变校验列表。

- **3 normalized events** 候选=参考：event0 API2/0/5，event1/2 API3/1/5；实际PASS。
- Rust总170、参考差分65/369（official63），版本0.110.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.111.0 新增：S103 update description before→after

`s103_pull_consumer_update_description_official_nats_rs_client_reference_differential`：C1 description before；官方update改after；API2→3；官方updated.info()直接断言config.description=="after"（API→4）；发hello pull/ACK成功。

- **3 normalized events** 候选=参考：event0 API2/0/5，event1 API3/0/5，event2 API4/0/5；实际PASS。normalize剥离description，故由helper直接断言官方Info配置。实现为js_apply_consumer_update字段列表加description。
- Rust总171、参考差分66/372（official64），版本0.111.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.112.0 新增：S104 update metadata env before→after

`s104_pull_consumer_update_metadata_official_nats_rs_client_reference_differential`：C1 metadata env before；官方update改after；API2→3；updated.info直接断言config.metadata env after（API→4）；hello pull/ACK成功。

- **3 normalized events** 候选=参考：event0 API2/0/5，event1 API3/0/5，event2 API4/0/5；实际PASS。normalize剥离用户metadata，故直接Info断言生效；实现为js_apply字段列表加metadata。
- Rust总172、参考差分67/375（official65），版本0.112.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.113.0 新增：S105 push consumer update ack_wait 30s→300ms活跃重投

`s105_push_consumer_update_ack_wait_official_nats_rs_client_reference_differential`：push pusher `_INBOX.deliver`/orders.>/All explicit ack_wait30s；首投hello未ACK（delivered1/1 floor0/0 ack1）；官方update ack_wait300ms；450ms后redelivery delivered2 consumer2 stream1并ACK；最终floor2/1 pending0 ack0。

- **4 normalized events** 候选=参考：event0/1 API2/0/5，event2/3 API3/0/5；实际PASS，无服务端改动。
- Rust总173、参考差分68/379（official66），版本0.113.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.114.0 新增：S106 push update deliver_subject已有interest重绑定

`s106_push_consumer_update_deliver_subject_official_nats_rs_client_reference_differential`：先subscribe新inbox；push初始old inbox无bound；update到new inbox后API2→3 push_bound true；发hello该已有订阅收到按reply+ACK，最终delivered1/1 floor1/1。

- **3 normalized events** 候选=参考：event0 API2/0/5无push_bound，event1/2 API3/0/5 push_bound=true；实际PASS。实现为js_apply加deliver_subject并写回按新subject计算的push_bound。
- Rust总174、参考差分69/382（official67），版本0.114.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.115.0 新增：S107 push deliver_subject更新后延迟interest绑定

`s107_push_consumer_update_deliver_subject_late_interest_official_nats_rs_client_reference_differential`：update到无订阅的新inbox仍无push_bound；随后subscribe并flush，push_bound true，hello交付/ACK，floor1/1。

- **4 normalized events** 候选=参考：event0 API2/0/5无bound，event1 API3/0/5无bound，event2 API3/0/5 bound delivered0，event3 API3/0/5 delivered1/1 floor1/1 bound；实际PASS，无服务端改动。
- Rust总175、参考差分70/386（official68），版本0.115.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.116.0 新增：S108 push update max_ack_pending1→2立即refill

`s108_push_consumer_update_max_ack_pending_official_nats_rs_client_reference_differential`：push C1 max_ack_pending1；one未ACK；two被阻；update2后立即第二投 delivered2/stream2 ack2；ACK both后three交付ACK；最终floor3/3；5 normalized events候选=参考。

- **真实修复**：update释放stream借用后调用js_push_deliver并重生成响应；修复前候选第二投2s超时而参考已交付。
- Rust总176、参考差分71/391（official69），版本0.116.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.117.0 新增：S109 filter-aware push signal与update wake范围

`s109_push_consumer_update_filter_subject_official_nats_rs_client_reference_differential`：push orders.a发a1交付ACK；发不匹配b1静默；update orders.b后仍静默；发新b2信号后交付历史b1(stream2/consumer2)与新b2(stream3/consumer3)，ACK后delivered3/stream3 floor3/3。

- **7 normalized events** 候选=参考：event0/1/2 API2/0/5，event3/4/5/6 API3/0/5；实际PASS。
- **真实修复**：仅max_ack_pending/deliver_subject变化唤醒push refill；js_push_new_messages按subject仅唤醒filter匹配的push消费者；新b2信号后从cursor2按新filter交付b1+b2；pull保持S98行为。
- Rust总177、参考差分72/398（official70），版本0.117.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.118.0 新增：S110 deliver_subject旧interest拒绝与forceExpirePending

`s110_push_consumer_update_deliver_subject_force_expire_pending_official_nats_rs_client_reference_differential`：old inbox首投未ACK；旧interest存在时update失败code10013(API3/errors1)；unsubscribe后update成功(API4/errors1)，pending立即在新路径重投(delivered2/stream1 ack1 redelivered1)；ACK后floor2/1。

- **4 normalized events** 候选=参考：event0 API2/0/5，event1 API3/1/5，event2/3 API4/1/5；实际PASS。
- **真实修复**：检查旧deliver_subject interest并拒绝替换；deliver_subject变化时forceExpirePending设置符合条件pending立即到期并唤醒新路径push refill。
- Rust总178、参考差分73/402（official71），版本0.118.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.119.0 新增：S111 reserved destination / S112 pull→push拒绝

`s111_push_consumer_update_reserved_deliver_subject_official_nats_rs_client_reference_differential`：push改deliver_subject到$JS.API.foo被拒；原路径仍可交付/ACK；4事件。`s112_pull_consumer_update_to_push_rejected_official_nats_rs_client_reference_differential`：pull用push Config update被拒；原pull仍可用；3事件。

- **真实修复**：js_reserved_deliver_subject拒绝服务/网关reply前缀与$JS reserved（400/10112）；模式切换拒绝（400/10003）；push→pull对称代码已实现未单独官方。
- Rust总180、参考差分75/409（official73），版本0.119.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.120.0 新增：S113 push→pull模式拒绝官方验证

`s113_push_consumer_update_to_pull_rejected_official_nats_rs_client_reference_differential`：push C1以pull Config省略deliver_subject update必须Err(API2→3/errors0→1，无push_bound)；原push仍收到hello并ACK(delivered1/1 floor1/1)。

- **4 normalized events** 候选=参考：event0 API2/0/5，event1 API3/1/5，event2/3 API3/1/5；实际PASS；无新增服务端逻辑，验证v0.119对称分支。
- Rust总181、参考差分76/413（official74），版本0.120.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.121.0 新增：S114 forceExpirePending跳过已达max_deliver=1 pending

`s114_push_consumer_update_deliver_subject_skips_max_deliver_one_official_nats_rs_client_reference_differential`：push max_deliver1首投未ACK(ackpending1)；旧订阅取消后update deliver_subject，不重投且ackpending0；ACK接受但floor保持0/0；3事件。

- **真实修复**：forceExpirePending遇max_deliver已达pending标exhausted，不重投；不改全局metric或exhausted ACK floor语义（被参考差分否定方案已撤销）。
- Rust总182、参考差分77/416（official75），版本0.121.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.122.0 新增：S115 deliver_subject切换forceExpirePending覆盖delayed NAK

`s115_push_consumer_update_deliver_subject_force_expires_delayed_nak_official_nats_rs_client_reference_differential`：旧inbox首投未ACK；reply发-NAK delay900ms；取消旧订阅/new inbox有interest后update deliver_subject，立即新路径重投(red1)；ACK后floor2/1；3事件。

- **真实修复**：强制到期循环不再跳过redeliver_at Some的pending；除exhausted/已达maxdeliver外，未来redeliver_at覆盖为now并立即新路径重投。
- Rust总183、参考差分78/419（official76），版本0.122.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.123.0 新增：S116 push max_ack_pending降低保留in-flight

`s116_push_consumer_update_max_ack_pending_decrease_preserves_inflight_official_nats_rs_client_reference_differential`：2→1保留两个未ACK pending；第三阻塞；仅ACK第一个仍阻塞；ACK第二个后补投第三；5事件。

- **无新增服务端逻辑**：验证已有slots/在途状态语义。
- Rust总184、参考差分79/424（official77），版本0.123.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.124.0 新增：S117/S118 pull max_bytes

`s117_pull_fetch_max_bytes_stops_before_oversize_message_official_nats_rs_client_reference_differential`：typed fetch batch5/max_bytes130交付a,b后c Err(409)，c保留pending；`s118_pull_waiting_fetch_max_bytes_accumulates_across_wakes_official_nats_rs_client_reference_differential`：raw官方nats.rs等待请求跨publish wake交付a,b，c超出剩余18bytes得到409 Pending-Messages3/Pending-Bytes18。

- **真实实现**：max_bytes按subject+ackReply+headers+payload实际交付大小限制候选；等待者remaining_bytes跨wake扣减；超限409保留消息未消费；S117/S118各2事件，共4事件。
- Rust总186、参考差分81/428（official79），版本0.124.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。timeout/heartbeat非0 Pending-Bytes官方场景仍待补。


### v0.125.0 新增：S119 pull等待timeout/idle heartbeat头

`s119_pull_waiting_timeout_and_heartbeat_report_nonzero_pending_bytes_official_nats_rs_client_reference_differential`：timeout 408 Pending-Messages5/Pending-Bytes130；idle heartbeat 100 Nats-Last-Consumer0/Last-Stream0且无pending头；2事件。

- **真实修复**：heartbeat改为last-seq头；timeout保留非0 Pending-Bytes。priority/pin/max_request限制待补。
- Rust总187、参考差分82/430（official80），版本0.125.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.126.0 新增：S120 pull max_request上限

`s120_pull_max_request_batch_bytes_expires_rejections_official_nats_rs_client_reference_differential`：C1显式max_batch2/max_bytes200/max_expires500ms；三个超限raw请求收到精确409 description；边界相等请求合法并timeout408；4事件。

- **真实实现**：js_consumer_next显式上限校验，不消费/不排队；account limits继承与priority仍待补。
- Rust总188、参考差分83/434（official81），版本0.126.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.127.0 新增：S121部分交付后idle heartbeat last-seq

`s121_pull_waiting_heartbeat_reports_last_delivered_sequences_official_nats_rs_client_reference_differential`：a,b先交付未ACK；等待第3条heartbeat带Nats-Last-Consumer2/Last-Stream2且无pending头；c随后补足batch；ACK后floor3/3；4事件。

- **无服务端改动**：验证S119动态last-seq与waiting存活。account默认限制/priority仍待补。
- Rust总189、参考差分84/438（official82），版本0.127.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.128.0 新增：S122 CONSUMER.UPDATE max_request limits

`s122_pull_consumer_update_max_request_limits_official_nats_rs_client_reference_differential`：pull C1 max_batch2/max_bytes200/max_expires500ms→typed update5/300/1s；type info断言新值；旧限batch3合法timeout，batch6/max_bytes301/expires1.5s按新限409；5事件。

- **真实修复**：js_apply_consumer_update复制max_batch/max_bytes/max_expires，非0立即生效；零/缺省移除键但清零回退未单独官方。
- Rust总190、参考差分85/443（official83），版本0.128.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.129.0 新增：S123清零max_request上限

`s123_pull_consumer_update_clears_max_request_limits_official_nats_rs_client_reference_differential`：初始2/200/500ms，update省略三者info0；新请求4/250/800ms合法timeout；2事件。

- **无服务端改动**：验证v0.128清零分支。account默认限制/priority仍待补。
- Rust总191、参考差分86/445（official84），版本0.129.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.130.0 新增：S124清除headers_only/description/metadata

`s124_pull_consumer_update_clears_headers_only_description_metadata_official_nats_rs_client_reference_differential`：初始headers_only=true、description=before、metadata env=before；update false/None/空后info清除并从pull收到完整payload/headers空；ACK后floor1/1；3事件。

- **真实修复**：缺省/false headers_only移除旧键；缺省/空description移除；metadata env清除由归一化覆盖验证。
- Rust总192、参考差分87/448（official85），版本0.130.0，44场景/220图，Rust-only clean WSL通过（sha256固定官方参考回退）。1.0仍未达到，多语言/重构/性能A-B后置门禁未启动。


### v0.131.0 新增：S125 pull filter_subjects数组更新

`s125_pull_consumer_update_filter_subjects_array_official_nats_rs_client_reference_differential`：pull [orders.a]→[orders.b,orders.c]，pending0→2，历史b,c交付并ACK；3事件。

- **无服务端改动**：验证数组filters动态替换。account默认/priority仍待补。
- Rust总193、参考差分88/451（official86），版本0.131.0，44场景/220图，Rust-only clean WSL通过。1.0仍未达到。


### v0.133.0 新增：S126 push filter_subjects数组更新与ACK条件refill修复

`s126_push_consumer_update_filter_subjects_array_waits_for_new_signal_official_nats_rs_client_reference_differential`：push旧filter[a]，先交付a并ACK；再发非匹配b,c静默；update[b,c]后pending2且不立即交付；新publish d后交付历史b,c与新d；3事件。

- **真实修复**：js_ack_inner仅在max_ack_pending达到上限时signal，普通ACK不再无谓扫描跳过历史。P1已知差异关闭。
- Rust总194、参考差分89/454（official87），版本0.133.0。1.0仍未达到。


### v0.134.0 新增：S127全部reserved deliver_subject前缀

`s127_push_update_all_reserved_destination_prefixes_official_nats_rs_client_reference_differential`：push旧inbox依次更新_R_./_GR_. /$GR./$JS.ACK/FC/SNAPSHOT/EVENT/$JS.domain.API均Err；旧路径随后hello交付ACK(floor1/1)；4事件。

- **无服务端改动**：扩展验证v0.119保留目标校验矩阵。account默认/priority/rate仍待补。
- Rust总195、参考差分90/458（official88），版本0.134.0，44场景/220图，Rust-only clean WSL通过。1.0未达到。


### v0.135.0 新增：S128 push清除headers_only/description/metadata

`s128_push_consumer_update_clears_headers_only_description_metadata_official_nats_rs_client_reference_differential`：push初始true/before/env before→update false/None/空；info清除；hello完整payload交付ACK后floor1/1；3事件。

- **无服务端改动**：验证S124更新逻辑在push路径。account默认/priority/rate仍待补。
- Rust总196、参考差分91/461（official89），版本0.135.0，Rust-only clean WSL通过。1.0未达到。


### v0.136.0 新增：S129 pull清除filter_subjects

`s129_pull_consumer_update_clears_filter_subjects_official_nats_rs_client_reference_differential`：pull [orders.a]只交付a并ACK；update省略filters后pending2，历史b,c交付ACK后delivered3/3 floor3/3；3事件。

- **无服务端改动**：验证清空全部filters语义。account默认/priority/rate仍待补。
- Rust总197、参考差分92/464（official90），版本0.136.0，Rust-only clean WSL通过。1.0未达到。


### v0.137.0 新增：S130动态配置传播（仅配置/监控层）

`s130_push_consumer_update_rate_sample_inactive_config_official_nats_rs_client_reference_differential`：push rate_limit8000→16000、sample10→50、inactive10s→20s，info/jsz一致；1事件。

- **真实修复**：CONSUMER.UPDATE复制rate_limit_bps/sample_freq/inactive_threshold。**不验证实际限速/采样/删除**，不能称生产行为完成。
- Rust总198、参考差分93/465（official91），版本0.137.0。1.0未达到。


### v0.138.0 新增：S131 pull创建rate_limit拒绝

`s131_pull_consumer_create_rate_limit_rejected_official_nats_rs_client_reference_differential`：pull rate_limit8000创建Err，stream仍可创建无rate C1；2事件。

- **真实修复**：pull模式rate_limit>0返回400/10086。实际令牌桶尚未实现。
- Rust总199、参考差分94/468（official92），版本0.138.0。1.0未达到。


### v0.162.0 新增：S147–S149 rate_limit reservation 与 ACK/NAK 交互

三条均使用官方 `async-nats 0.53.0` typed JetStream `create_stream`/`create_consumer`/`messages()`，真实对官方 `nats-server v2.15.4` 与候选各跑同场景，并比较归一化 `/jsz?consumers=1`：

- **S147** `s147_rate_limit_nak_during_reservation_delivers_reserved_message_before_newly_due_redelivery_official_nats_rs_client_reference_differential`：stream `max_message_size=70`、push `R17` rate_limit=1000bps，首条 `a` 交付后发布 `b`，30ms 后 `ack_with(AckKind::Nak(None))` NAK `a`。参考下一交付是已经占住 reservation 的 `b`，再重投 `a`。修复前候选错误下一交付 `a`（`left:[97] right:[98]`）；修复后参考/候选消息次序均 `a,b,a(redelivery)`，`b` 距发布 >=150ms，最终 delivered3/2、floor3/2、ackpending0，1 normalized event。
- **S148** `s148_rate_limit_ack_during_reservation_keeps_existing_schedule_official_nats_rs_client_reference_differential`：push `R18` rate_limit=800bps，`b` 处于约400ms reservation 时 `first.ack()` ACK `a`。ACK 不取消也不提前释放既有 `b` 预约；`b` 距发布 >=250ms，最终 delivered2/2、floor2/2、ackpending0，1 normalized event。
- **S149** `s149_rate_limit_nak_reserved_higher_sequence_redelivery_precedes_later_lower_sequence_nak_official_nats_rs_client_reference_differential`：push `R19` rate_limit=4000bps，预发布 `a,b` 并交付后先 NAK `b`、flush，30ms 后 NAK `a`。即使 `a` 的 stream/consumer 序号更低，已先选定的 `b` 重投仍先交付；参考/候选重投次序 `b,a`（整体 `a,b,b,a`），最终 delivered4/2、floor4/2、ackpending0，1 normalized event。

**真实修复（候选）**：`js_push_deliver` 在 reservation 到期时不再仅按当前 BTreeMap 从 `due_redeliveries` 重新选消息，而是先恢复已预留消息的优先级：新消息（kind=1）从候选列表取出后插回首位交付；重投（kind=0）在 due 列表定位后轮转到首位。二者复用 reservation 已扣 tokens/debt，不重复扣费，然后才继续为下一条建立 reservation。此修复不引入任何非测试客户端依赖。

**v0.162.0 计数**：Rust 总 **217**、参考差分 **112测试 / 487 normalized events**（raw Rust2 + 官方 async-nats110，S40–S149）；干净 WSL 通过；仍为 **未达到1.0**，多语言/重构/性能A/B后置门禁未启动。

### v0.163.0 新增：S150 等待中 reservation 的已选 redelivery 跨越原交付 ACK

`s150_rate_limit_ack_during_reserved_redelivery_keeps_selected_delivery_official_nats_rs_client_reference_differential`：

- 官方 `async-nats 0.53.0` 创建 `ORDERS` stream（memory、`max_message_size=70`）、push `R20`（explicit ACK、`ack_wait=30s`、`rate_limit=1000bps`）。预发布 `a`，收到首交 `a` 后立即 `ack_with(AckKind::Nak(None))` 并 flush，使其进入约320ms重投 reservation；30ms 后对原 dseq1 `first.ack()` 并 flush。
- 修复前候选：等待第二回合 `a` 超时（已选 redelivery 因 pending 被 ACK 删除而丢失）。参考：旧 reservation 到期后仍投递同一消息，reply 为 `dc=2,sseq=1,dseq=2`，与首投间隔>=150ms。
- 修复后参考/候选均收到第二回合 `a`，最终 ACK 后监控完全一致：delivered consumer_seq2/stream_seq1、ack_floor consumer_seq1/stream_seq1、num_ack_pending0、num_redelivered0、num_pending0，1 normalized event。
- **真实修复**：`JsConsumer.rate_reserved_deliveries`记录已选redelivery预期delivery次数；到期时若pending已不在，从stream取回已选seq并置due首位（避免空列表提前返回）；投递时建立`JsPending{store_pending:false}`匹配上游consumer-level `trackPending`重建而memstore未重建pending的差异。后续ACK对`store_pending=false`不推进可见ack_floor，`num_redelivered`排除此类consumer-only pending。正常pending保持`store_pending=true`。
- **v0.163.0 计数**：Rust总 **218**、参考差分 **113测试 / 488 normalized events**（raw Rust2 + 官方 async-nats111，S40–S150）；干净WSL通过；1.0仍未达到。

### v0.164.0 新增：S151–S152 已选 reservation pmsg 跨越 STREAM.MSG.DELETE

两条均通过官方 `async-nats 0.53.0` typed JetStream API 对 memory stream（`max_message_size=70`）操作，官方参考与候选同场景：

- **S151** `s151_rate_limit_delete_stored_message_during_reserved_redelivery_keeps_selected_delivery_official_nats_rs_client_reference_differential`：push `R21` rate_limit1000bps，`a`首交后立即NAK进入约320ms重投reservation，30ms后`stream.delete_message(1).await`删除存储副本。修复前候选等待第二回合超时；修复后参考/候选均收到`a`第二回合（距NAK>=150ms）。最终consumer delivered2/1、ack_floor1/1、ackpending0、redelivered0、pending0；stream messages0、bytes0、first_seq2、last_seq1、无num_deleted/num_subjects；1 normalized event。
- **S152** `s152_rate_limit_delete_stored_message_during_reserved_new_delivery_keeps_selected_delivery_official_nats_rs_client_reference_differential`：push `R22` rate_limit1000bps，`a`已交付，新`b`被选入约320ms reservation后30ms `stream.delete_message(2).await`。修复前候选等待第二回合超时；修复后参考/候选均收到已被删除的`b`（距发布>=150ms），双ACK后consumer delivered2/2、ack_floor2/2、ackpending0、redelivered0、pending0；stream messages1、bytes25、first_seq1、last_seq2、num_deleted1、num_subjects1；1 normalized event。
- **真实修复**：`JsConsumer.rate_reserved_message`保存reservation选定`JsMessage`快照（kind0和kind1）；到期从快照取回已选pmsg而不依赖stream副本存在；`has_reserved_selection`阻止messages/due为空提前return。`STREAM.MSG.DELETE` handler按memstore `updateFirstSeq`更新first_seq/first_ts，并对有pending的consumer执行scoped terminate（移除pending、重算floor、更新ack_last_active），不清除reservation快照/debt/tokens。
- **v0.164.0 计数**：Rust总 **220**、参考差分 **115测试 / 490 normalized events**（raw Rust2 + 官方 async-nats113，S40–S152）；干净WSL通过；1.0仍未达到。

### v0.165.0 新增：S153 全量 STREAM.PURGE 收束 consumer pending 与 ack floor

`s153_stream_purge_terminates_pending_and_moves_ack_floor_official_nats_rs_client_reference_differential`：

- 官方 `async-nats 0.53.0` 创建 memory stream `ORDERS`、push durable `R23`（explicit、ack_wait30s），发布 `a` 并接收首交但不 ACK；调用官方 typed `stream.purge().await`，期待 `PurgeResponse{success:true,purged:1}`，等待60ms后观察 `/jsz?consumers=1`。
- 修复前候选/参考差异：参考 ack_floor `1/1` 且带 `last_active`、num_ack_pending `0`；候选 ack_floor `0/0` 无 last_active、num_ack_pending `1`。
- 修复后参考/候选一致：delivered1/1、ack_floor1/1（含last_active）、num_ack_pending0、num_redelivered0、num_pending0；stream messages0、bytes0、first_seq2、last_seq1，1 normalized event。
- **真实修复**：`STREAM.PURGE` 全量分支（filter/seq/keep均缺省）在清空stream后对每个consumer `next_seq=max(next_seq,new_first_seq)`；清除`stream_seq<=new_first_seq-1`的pending；pending空时设ack_floor consumer=`delivered_consumer_seq`、stream=`new_first_seq-1`；原pending非空则写`ack_last_active`。过滤/seq/keep复杂purge仍未实现。
- **v0.165.0 计数**：Rust总 **221**、参考差分 **116测试 / 491 normalized events**（raw Rust2 + 官方 async-nats114，S40–S153）；干净WSL通过；1.0仍未达到。

### v0.166.0 新增：S154–S155 filtered STREAM.PURGE 的 consumer 语义

- **S154** `s154_filtered_stream_purge_terminates_only_matching_pending_official_nats_rs_client_reference_differential`：official `async-nats 0.53.0`，push `R24` filter`orders.>`，发布并交付`orders.a`/`orders.b`（pending2）后调用`stream.purge().filter("orders.a").await`。修复前候选floor0/0、ackpending2；参考floor1/1含last_active、ackpending1。修复后参考/候选：delivered2/2、ack_floor1/1带last_active、num_ack_pending1（保留orders.b）、redelivered0、pending0；stream messages1、bytes25、first_seq2、last_seq2、num_subjects1，1 normalized event。
- **S155** `s155_filtered_stream_purge_matching_consumer_moves_floor_to_new_first_official_nats_rs_client_reference_differential`：push `R25`精确filter`orders.a`，发布`orders.a`/`orders.b`，仅交付a；`stream.purge().filter("orders.a").await`。第一版修复后仍有差异：参考delivered.stream_seq2、候选1。补齐`delivered_stream_seq=max(delivered_stream_seq,next_seq-1)`后参考/候选均delivered consumer1/stream2、ack_floor1/2带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes25、first_seq2、last_seq2、num_subjects1，1 normalized event。
- **真实修复**：非全量`STREAM.PURGE`根据`filter_covers`与`subject_matches_filter`对每个consumer判定do_purge/is_wider/start（无剩余匹配且非wider时start=lseq+1）；推进`next_seq`和`delivered_stream_seq=max(next_seq-1)`、更新floor，删除floor内pending；is_wider且store无该seq的pending也移除；pending空收束floor；有pending移除写ack_last_active。通配/多filter/seq/keep等仍未有官方证据。
- **v0.166.0 计数**：Rust总 **223**、参考差分 **118测试 / 493 normalized events**（raw Rust2 + 官方 async-nats116，S40–S155）；干净WSL通过；1.0仍未达到。

### v0.167.0 新增：S156 max_msgs 旧消息驱逐终结 pending

`s156_max_msgs_old_eviction_terminates_evicted_pending_official_nats_rs_client_reference_differential`：

- 官方 `async-nats 0.53.0` 创建 memory stream `ORDERS`（subjects orders.*，`max_messages=1`，默认discard old），发布`orders.a`后创建push durable `R26`（explicit、ack_wait30s、filter orders.>），wait_push_bound并收到a但不ACK；发布`orders.b`触发a驱逐和b交付，收到b后ACK b，等待80ms观察`/jsz?consumers=1`。
- 修复前差异：参考 ack_floor2/2含last_active、num_ack_pending0；候选ack_floor0/0、num_ack_pending1（悬挂a）。修复后参考/候选均delivered2/2、ack_floor2/2带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes25、first_seq2、last_seq2、num_subjects1，1 normalized event。
- **真实修复**：新增`js_terminate_pending_for_removed_message`按subject匹配consumer filter移除pending[seq]，store_pending时重算floor，写ack_last_active；max_msgs/max_bytes淘汰与TTL过期删除共同调用。只有S156 max_msgs路径有官方证据，max_bytes/TTL未单独验证。
- **v0.167.0 计数**：Rust总 **224**、参考差分 **119测试 / 494 normalized events**（raw Rust2 + 官方 async-nats117，S40–S156）；干净WSL通过；1.0仍未达到。

### v0.168.0 新增：S157 max_bytes旧驱逐与`/jsz reserved_memory`

`s157_max_bytes_old_eviction_terminates_evicted_pending_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory stream `ORDERS`，`max_bytes=25`（orders.a/orders.b各25B），发布a后push `R27` explicit/ackwait30s收到a不ACK；发布b使总bytes50>25，驱逐a并交付b，收到b后ACK b等80ms观察`/jsz?consumers=1`。
- 第一次运行差异仅有顶层`reserved_memory`参考25候选0；修复后参考/候选均R27 delivered2/2、ack_floor2/2带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes25、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层reserved_memory25、reserved_storage0，1 normalized event。同时独立验证max_bytes旧驱逐consumer终结路径。
- **真实修复**：新增`js_reserved_bytes(streams)`汇总max_bytes>0 memory/file reservation；`/jsz`顶层与ACCOUNT.INFO使用该值。仅`/jsz`顶层reserved_memory由S157验证，ACCOUNT.INFO/file reserved_storage未单独验证。
- **v0.168.0 计数**：Rust总 **225**、参考差分 **120测试 / 495 normalized events**（raw Rust2 + 官方 async-nats118，S40–S157）；干净WSL通过；1.0仍未达到。

### v0.169.0 新增：S158 TTL过期驱逐pending（无服务端改动）

`s158_ttl_expiry_terminates_pending_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory stream `ORDERS` `max_age=500ms`，发布`orders.a`后push `R28` explicit/ackwait30s收到a但不ACK；等待850ms并调用`jetstream.get_stream("ORDERS").await`刷新info，再等80ms观察`/jsz?consumers=1`。候选refresh API开头的`js_expire_stream`触发TTL过期与helper。
- 参考/候选一致：R28 delivered1/1、ack_floor1/1带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages0、bytes0、first_seq2、last_seq1、无num_subjects/num_deleted；顶层reserved_memory/storage0，1 normalized event。该测试为TTL路径提供独立官方证据，本版无服务端逻辑改动。
- **v0.169.0 计数**：Rust总 **226**、参考差分 **121测试 / 496 normalized events**（raw Rust2 + 官方 async-nats119，S40–S158）；干净WSL通过；1.0仍未达到。

### v0.170.0 新增：S159 typed query_account与ACCOUNT.INFO请求统计

`s159_typed_account_info_reports_reserved_memory_and_request_stats_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`创建memory stream `ORDERS` `max_bytes=25`后调用typed `jetstream.query_account().await`；参考和候选均成功解析为官方`Account`结构。
- 第一次差异：参考`requests.total=1`，候选`0`；其余typed字段一致（memory0、storage0、reserved_memory25、reserved_storage0、streams1、consumers0、limits一致）。
- **真实修复**：ACCOUNT.INFO响应`api.total/errors`从固定0改为`state.js_api_total/js_api_errors`。修复后参考/候选typed Account所有被比较字段一致，1 normalized event；同时为reserved_memory提供typed客户端解析证据。
- **v0.170.0 计数**：Rust总 **227**、参考差分 **122测试 / 497 normalized events**（raw Rust2 + 官方 async-nats120，S40–S159）；干净WSL通过；1.0仍未达到。

### v0.171.0 新增：S160 max_msgs_per_subject旧驱逐pending终结

`s160_max_msgs_per_subject_eviction_terminates_pending_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory stream `ORDERS` `max_messages_per_subject=1`，发`orders.a` a1(seq1)后push `R29` explicit/ackwait30s收到a1不ACK；再发同subject a2(seq2)触发旧驱逐并交付a2，ACK a2等80ms观察`/jsz?consumers=1`。
- 修复前差异：参考ack_floor2/2、num_ack_pending0；候选ack_floor0/0、num_ack_pending1（a1悬挂）。修复后参考/候选R29 delivered2/2、ack_floor2/2带last_active、ackpending0、redelivered0、pending0；stream messages1、bytes26、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event。
- **真实修复**：rollup删除收集`(seq,subject)`逐个remove并调用helper；max_msgs_per_subject淘汰oldest后调用helper。仅per-subject路径由S160官方验证，rollup路径未单独验证。
- **v0.171.0 计数**：Rust总 **228**、参考差分 **123测试 / 498 normalized events**（raw Rust2 + 官方 async-nats121，S40–S160）；干净WSL通过；1.0仍未达到。

### v0.172.0 新增：S161 rollup `Nats-Rollup: sub` pending终结（无服务端改动）

`s161_rollup_subject_terminates_existing_pending_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory stream ORDERS `allow_rollup=true`，发`orders.a`值old1(seq1)后push R30 explicit/ackwait30s收到old1不ACK；用官方`jetstream.publish_with_headers("orders.a", {"Nats-Rollup":"sub"}, "rolled")`发布seq2。
- 参考/候选一致：old1 pending被rollup终结、rolled交付；ACK rolled后R30 delivered2/2、ack_floor2/2带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes60（含header）、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory60/bytes60，1 normalized event。该测试为rollup path提供独立官方证据，本版无服务端改动。
- **v0.172.0 计数**：Rust总 **229**、参考差分 **124测试 / 499 normalized events**（raw Rust2 + 官方 async-nats122，S40–S161）；干净WSL通过；1.0仍未达到。

### v0.173.0 新增：S162 filtered purge多pending与中间删除扩展

`s162_filtered_purge_with_interior_removed_pending_preserves_later_pending_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory stream ORDERS发布`orders.a` a1(seq1)、`orders.b` b1(2)、`orders.a` a2(3)、`orders.b` b2(4)；push R31 filter orders.*收到4条后全部不ACK；调用`stream.purge().filter("orders.a").await`只删除seq1、3，保留seq2、4 pending。
- 参考/候选一致：R31 delivered4/4、ack_floor1/1带last_active（中间删除seq3不推进floor）、num_ack_pending2、num_redelivered0、num_pending0；stream messages2、bytes52、first_seq2、last_seq4、num_deleted1、num_subjects1；顶层memory52/bytes52，1 normalized event。该测试扩展覆盖v0.166的`is_wider`分支；无服务端改动。
- **v0.173.0 计数**：Rust总 **230**、参考差分 **125测试 / 500 normalized events**（raw Rust2 + 官方 async-nats123，S40–S162）；干净WSL通过；1.0仍未达到。

### v0.174.0 新增：S163实现`Nats-Rollup: all`

`s163_rollup_all_terminates_all_existing_pending_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory stream ORDERS allow_rollup true；发orders.a olda(1)、orders.b oldb(2)，push R32 filter orders.>收到两条不ACK；`publish_with_headers("orders.c", {"Nats-Rollup":"all"}, "allnew")`发布seq3。
- 修复前候选/参考差异：memory/bytes116 vs60、messages3 vs1、first_seq1 vs3、num_subjects3 vs1、ack_floor0/0 vs3/3、num_ack_pending2 vs0。修复后参考/候选R32 delivered3/3、ack_floor3/3带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes60、first_seq3、last_seq3、num_subjects1、无num_deleted；顶层memory60/bytes60，1 normalized event。
- **真实修复**：抽出`js_purge_all_consumers`供全量purge与rollup all共用；`js_store_message`检测rollup all后清空stream消息、推进first_seq并收束consumer，再存新消息。rollup keep与非法header值未实现/验证。
- **v0.174.0 计数**：Rust总 **231**、参考差分 **126测试 / 501 normalized events**（raw Rust2 + 官方 async-nats124，S40–S163）；干净WSL通过；1.0仍未达到。

### v0.175.0 新增：S164非法Nats-Rollup header校验

`s164_invalid_rollup_header_rejected_and_stream_stays_usable_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`创建memory stream ORDERS allow_rollup true；`publish_with_headers("orders.a", {"Nats-Rollup":"bogus"}, "bad")`捕获typed ack future结果；随后正常publish orders.a "ok"并观察`/jsz?consumers=1`。
- 参考错误：`Error { kind: Other, source: Some(Error { code: 500, err_code: ErrorCode(10111), description: Some("rollup value invalid: \"bogus\"") }) }`。候选修复前意外返回PublishAck并存入bad，后续ok成seq2/messages2/bytes85。修复后typed错误完全相同，stream只存ok：messages1、bytes26、first_seq1、last_seq1、num_subjects1，1 normalized event。
- **真实修复**：publish预校验读取allow_rollup_hdrs/deny_purge；不允许→500/10111 `rollup not permitted`，允许但值非精确sub/all→500/10111 `rollup value invalid: "value"`；走已有error ack JSON且不调用store。`rollup not permitted`实现未单独验证；rollup keep未实现。
- **v0.175.0 计数**：Rust总 **232**、参考差分 **127测试 / 502 normalized events**（raw Rust2 + 官方 async-nats125，S40–S164）；干净WSL通过；1.0仍未达到。

### v0.176.0 新增：S165 rollup not permitted（无服务端改动）

`s165_rollup_header_without_allow_rollup_is_not_permitted_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`创建memory stream ORDERS，不设置allow_rollup（默认false）；publish_with_headers发送`Nats-Rollup: sub` bad。参考/候选typed错误均code500/ErrorCode(10111)/description `rollup not permitted`，bad不存；后续合法ok是唯一消息(messages1/bytes26/first_seq1/last_seq1/num_subjects1)，1 normalized event。该测试覆盖v0.175.0已实现分支，无服务端改动。
- **v0.176.0 计数**：Rust总 **233**、参考差分 **128测试 / 503 normalized events**（raw Rust2 + 官方 async-nats126，S40–S165）；干净WSL通过；1.0仍未达到。

### v0.177.0 新增：S166 stream配置deny_purge与allow_rollup互斥

`s166_stream_create_rollup_with_deny_purge_rejected_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` create_stream请求memory stream ORDERS allow_rollup=true、deny_purge=true。参考typed错误`Error { kind: JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("roll-ups require the purge permission") }), source: None }`且未创建；候选修复前返回Ok。随后合法创建VALID(allow_rollup=true,deny_purge=false,storage Memory)成功并读取typed info。
- **真实修复**：js_parse_create补齐默认后校验deny_purge==true && allow_rollup_hdrs==true，返回js_error code500/10052 `roll-ups require the purge permission`。修复后typed错误一致，VALID info allow_rollup true/deny_purge false/storage Memory，1 normalized event。
- **v0.177.0 计数**：Rust总 **234**、参考差分 **129测试 / 504 normalized events**（raw Rust2 + 官方 async-nats127，S40–S166）；干净WSL通过；1.0仍未达到。

### v0.178.0 新增：S167 STREAM.UPDATE rollup/deny_purge冲突

`s167_stream_update_rollup_with_deny_purge_rejected_and_old_config_kept_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`创建合法ORDERS memory stream(allow_rollup=true,deny_purge=false)；再调用typed `update_stream`传allow_rollup=true,deny_purge=true。参考typed错误code500/ErrorCode(10052)/description `roll-ups require the purge permission`，随后typed info保持allow_rollup=true/deny_purge=false；候选修复前返回Ok且deny_purge变成true。
- **真实修复**：STREAM.UPDATE合并update后，在应用subjects/config前校验deny_purge&&allow_rollup，返回js_error code500/10052/description且不触碰原stream。修复后typed错误与旧配置一致，1 normalized event。
- **v0.178.0 计数**：Rust总 **235**、参考差分 **130测试 / 505 normalized events**（raw Rust2 + 官方 async-nats128，S40–S167）；干净WSL通过；1.0仍未达到。

### v0.179.0 新增：S168 keep=1全流purge保留最新pending

`s168_purge_keep_one_preserves_latest_pending_and_prior_floor_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory stream ORDERS发布orders.a a1(seq1)、orders.b b1(2)、orders.c c1(3)；push R33 filter orders.>收到3条且不ACK；调用`stream.purge().keep(1).await`只删除seq1/2，保留seq3 pending。
- 参考/候选一致：R33 delivered3/3、ack_floor2/2带last_active（旧pending a1/b1终结推进floor，保留c1）、num_ack_pending1、num_redelivered0、num_pending0；stream messages1、bytes26、first_seq3、last_seq3、num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event。该测试扩展覆盖v0.166非全量purge的Keep路径；无服务端改动。
- **v0.179.0 计数**：Rust总 **236**、参考差分 **131测试 / 506 normalized events**（raw Rust2 + 官方 async-nats129，S40–S168）；干净WSL通过；1.0仍未达到。

### v0.180.0 新增：S169 seq purge越过末尾后的序列推进

`s169_purge_sequence_past_end_jumps_stream_and_consumer_to_requested_sequence_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory stream ORDERS发布orders.a a1(1)、orders.b b1(2)、orders.c c1(3)；push R34收到3条且不ACK；调用`stream.purge().sequence(10).await`（越过last_seq3）；随后publish orders.d d1。
- 参考下一条d1的publish ack为seq10、R34重投d1的stream_seq10，最终R34 delivered consumer4/stream10、ack_floor4/10带last_active、ackpending0、redelivered0、pending0；stream messages1/bytes26/first_seq10/last_seq10/num_subjects1。候选修复前下一条publish仍是seq4，测试断言失败。
- **真实修复**：STREAM.PURGE无filter且seq_limit>1且seq_limit>stream.last_seq时，设stream.next_seq=limit、stream.last_seq=limit-1；后续空stream分支推first_seq=limit并收束consumer。修复后参考/候选状态与publish ack序列一致，1 normalized event。
- **v0.180.0 计数**：Rust总 **237**、参考差分 **132测试 / 507 normalized events**（raw Rust2 + 官方 async-nats130，S40–S169）；干净WSL通过；1.0仍未达到。

### v0.181.0 新增：S170 discard_new_per_subject按subject拒绝新消息

`s170_discard_new_per_subject_rejects_same_subject_but_accepts_other_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`创建memory ORDERS：max_messages_per_subject=1、discard=New、discard_new_per_subject=true；publish orders.a a1(seq1)成功；publish orders.a a2返回typed错误code503/ErrorCode(10077)/description `maximum messages per subject exceeded`；随后publish orders.b b1成功(seq2)。
- 参考/候选修复后一致：a1保留、a2不存、最终messages2/bytes52/first_seq1/last_seq2/num_subjects2；候选修复前错误接受a2(seq2)并驱逐a1，b1成seq3(first_seq2/last_seq3)。
- **真实修复**：发布配置快照增加stream max_msgs_per_subject、discard_new_per_subject与exact subject消息数；discard=new+discard_new_per_subject+limit+count>=limit时返回503/10077/description并return，不调用store；在rollup header校验后、全局max_msgs/max_bytes前检查。有效rollup header+满per-subject豁免未单独验证。
- **v0.181.0 计数**：Rust总 **238**、参考差分 **133测试 / 508 normalized events**（raw Rust2 + 官方 async-nats131，S40–S170）；干净WSL通过；1.0仍未达到。

### v0.182.0 新增：S171 合法rollup header不短路discard=new全局限制

`s171_rollup_header_does_not_bypass_global_discard_new_max_msgs_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`创建memory ORDERS：max_messages=1、discard=New、allow_rollup=true（无per-subject替换）；publish orders.a old1(seq1)成功；再publish_with_headers orders.a rolled+`Nats-Rollup: sub`返回typed错误code503/ErrorCode(10077)/description `maximum messages exceeded`；rolled不存储、old1保留。
- 参考/候选最终一致：messages1/bytes28/first_seq1/last_seq1/num_subjects1，顶层memory28/bytes28，1 normalized event。v0.181拒绝链合法header→None跳过全局max_msgs/max_bytes；上游仅对asl&&DiscardNewPer的per-subject错误按header豁免，全局MaxMsgs满且!asl仍拒绝。
- **真实修复**：rollup header错误单独计算为rollup_rejection且不再短路后续检查；依次max_msg_size→rollup_rejection→discard=new+discard_new_per_subject满subject且无header拒绝→全局max_msgs→max_bytes。全局max_msgs满且subject达per-subject上限(asl=true)时允许替换路径。discard=new+asl满的rollup成功替换与max_bytes替换细节尚未验证。
- **v0.182.0 计数**：Rust总 **239**、参考差分 **134测试 / 509 normalized events**（raw Rust2 + 官方 async-nats132，S40–S171）；干净WSL通过；1.0仍未达到。

### v0.183.0 新增：S172 discard=new满per-subject时合法rollup成功替换（无服务端改动）

`s172_rollup_replaces_full_same_subject_under_discard_new_per_subject_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`创建memory ORDERS allow_rollup=true、max_messages_per_subject=1、discard=New、discard_new_per_subject=true；publish orders.a old1(seq1)成功；`publish_with_headers("orders.a", {"Nats-Rollup":"sub"}, "rolled")`被接受且PublishAck seq2。
- 参考/候选一致：old1被替换，最终messages1/bytes60/first_seq2/last_seq2/num_subjects1、无num_deleted；顶层memory60/bytes60，1 normalized event。该测试覆盖v0.182.0已实现的per-subject豁免成功路径，无服务端改动。
- **v0.183.0 计数**：Rust总 **240**、参考差分 **135测试 / 510 normalized events**（raw Rust2 + 官方 async-nats133，S40–S172）；干净WSL通过；1.0仍未达到。

### v0.184.0 新增：S173 discard=new满max_bytes的同subject替换判定

`s173_max_bytes_discard_new_allows_equal_size_same_subject_replacement_and_rejects_larger_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`创建memory ORDERS max_bytes=40、max_messages_per_subject=1、discard=New；publish orders.a aaaa(记录28B,seq1)成功；再publish orders.a bbbb（等大小28B，总56>40）：参考接受为PublishAck seq2并替换旧消息，候选修复前错误返回code503/ErrorCode(10077)/description maximum bytes exceeded且first/last_seq1。随后publish orders.a 20字节payload（记录44B，old28<new44）参考/候选均拒绝同错误并保留替换后的消息。
- **真实修复**：发布配置快照增加exact subject最旧消息记录大小；subject_at_limit=max_msgs_per_subject>0且count>=limit；max_bytes的discard=new拒绝条件为超限且`!subject_at_limit || oldest_size < new_size`；asl且old>=new放行，由既有subject驱逐移除旧消息。修复后replacement ok seq2、oversized拒绝、最终messages1/bytes28/first_seq2/last_seq2/num_subjects1、顶层memory28/bytes28/reserved_memory40，1 normalized event。
- **v0.184.0 计数**：Rust总 **241**、参考差分 **136测试 / 511 normalized events**（raw Rust2 + 官方 async-nats134，S40–S173）；干净WSL通过；1.0仍未达到。

### v0.185.0 新增：S174 max_bytes替换终结旧pending（无服务端改动）

`s174_max_bytes_replacement_terminates_replaced_pending_and_ack_floor_tracks_survivor_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory ORDERS max_bytes=40、max_messages_per_subject=1、discard=New；push R35 filter orders.>收到旧orders.a aaaa(seq1)且不ACK；publish orders.a bbbb(seq2)成功替换旧消息，R35再次收到bbbb并ACK。
- 参考/候选一致：R35 delivered consumer2/stream2、ack_floor2/2带last_active（旧pending aaaa终结、ACK bbbb推进floor）、ackpending0、redelivered0、pending0；stream messages1/bytes28/first_seq2/last_seq2/num_subjects1；顶层memory28/bytes28/reserved_memory40，1 normalized event。该测试覆盖v0.184.0已实现的max_bytes替换pending终结路径，无服务端改动。
- **v0.185.0 计数**：Rust总 **242**、参考差分 **137测试 / 512 normalized events**（raw Rust2 + 官方 async-nats135，S40–S174）；干净WSL通过；1.0仍未达到。

### v0.186.0 新增：S175 max_bytes满+discard=new+合法rollup成功替换组合（无服务端改动）

`s175_rollup_replaces_equal_record_size_subject_when_max_bytes_would_exceed_discard_new_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory ORDERS allow_rollup=true、max_bytes=80、max_messages_per_subject=1、discard=New；发orders.a 36字节plain旧消息（记录60B，seq1）成功；publish_with_headers orders.a rolled+`Nats-Rollup: sub`（含header记录60B，总量120>80但subject_at_limit且old>=new允许）被接受为PublishAck seq2。
- 参考/候选一致：最终messages1/bytes60/first_seq2/last_seq2/num_subjects1、无num_deleted；顶层memory60/bytes60/reserved_memory80，1 normalized event。该测试验证v0.184.0的max_bytes替换判定、v0.182.0的rollup校验/清理组合，无服务端改动。rollup记录更大old<new的拒绝在该组合未单独验证。
- **v0.186.0 计数**：Rust总 **243**、参考差分 **138测试 / 513 normalized events**（raw Rust2 + 官方 async-nats136，S40–S175）；干净WSL通过；1.0仍未达到。

### v0.187.0 新增：S176 max_bytes满时更大rollup记录被拒（无服务端改动）

`s176_larger_rollup_record_rejected_when_full_subject_max_bytes_discard_new_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory ORDERS allow_rollup=true、max_bytes=40、max_messages_per_subject=1、discard=New；发orders.a old1(记录28B,seq1)成功；publish_with_headers orders.a rolled+`Nats-Rollup: sub`（含header记录60B，old28<new60且总量88>40）返回typed错误code503/ErrorCode(10077)/description `maximum bytes exceeded`；rolled不存、old1保留。
- 参考/候选最终messages1/bytes28/first_seq1/last_seq1/num_subjects1；顶层memory28/bytes28/reserved_memory40，1 normalized event。该测试验证v0.184.0的max_bytes替换大小判定对更大rollup记录同样拒绝，无服务端改动。
- **v0.187.0 计数**：Rust总 **244**、参考差分 **139测试 / 514 normalized events**（raw Rust2 + 官方 async-nats137，S40–S176）；干净WSL通过；1.0仍未达到。

### v0.188.0 新增：S177 filtered sequence purge部分删除与pending保留（无服务端改动）

`s177_filtered_sequence_purge_removes_only_matching_pending_before_limit_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory ORDERS subjects orders.*发布orders.a a1(seq1)、orders.b b1(2)、orders.a a2(3)、orders.b b2(4)；push R36 filter orders.*收到4条且不ACK；`stream.purge().filter("orders.a").sequence(3)`响应purged1，只删seq1 a1，保留b1/a2/b2。
- 参考/候选一致：R36 delivered4/4、ack_floor1/1带last_active、ackpending3、redelivered0、pending0；stream messages3/bytes78/first_seq2/last_seq4/num_subjects2；顶层memory78/bytes78，1 normalized event。覆盖filtered purge与sequence组合，无服务端改动。
- **v0.188.0 计数**：Rust总 **245**、参考差分 **140测试 / 515 normalized events**（raw Rust2 + 官方 async-nats138，S40–S177）；干净WSL通过；1.0仍未达到。

### v0.189.0 新增：S178 wildcard purge subject跨subject删除pending（无服务端改动）

`s178_wildcard_filtered_purge_removes_interior_and_nonmatching_subject_pending_only_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory ORDERS subjects [`orders.*`,`events.*`]，发orders.a a1(seq1)、events.x x1(seq2)、orders.b b1(seq3)；push R37 filter `>`收到3条且不ACK；`stream.purge().filter("orders.*")`响应purged2，删除seq1/seq3、保留seq2 events.x。
- 参考/候选一致：R37 delivered3/3、ack_floor1/1带last_active、ackpending1、redelivered0、pending0；stream messages1/bytes26/first_seq2/last_seq3/num_subjects1/num_deleted1；顶层memory26/bytes26，1 normalized event。覆盖通配purge subject，无服务端改动。
- **v0.189.0 计数**：Rust总 **246**、参考差分 **141测试 / 516 normalized events**（raw Rust2 + 官方 async-nats139，S40–S178）；干净WSL通过；1.0仍未达到。

### v0.190.0 新增：S179 多filter_subjects消费者+wildcard purge（无服务端改动）

`s179_multi_filter_consumer_wildcard_purge_clears_all_pending_and_advances_floor_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory ORDERS subjects [`orders.*`,`events.*`]发orders.a a1(seq1)、orders.b b1(seq2)、orders.c c1(seq3)、events.x x1(seq4)；push R38 filter_subjects[orders.a,orders.b]收到a1/b1两条且不ACK；`stream.purge().filter("orders.*")`响应purged3，删除全部orders消息并保留events.x seq4。
- 参考/候选一致：R38 delivered consumer2/stream4、ack_floor2/4带last_active、ackpending0、redelivered0、pending0；stream messages1/bytes26/first_seq4/last_seq4/num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event。覆盖多filter组合，无服务端改动。
- **v0.190.0 计数**：Rust总 **247**、参考差分 **142测试 / 517 normalized events**（raw Rust2 + 官方 async-nats140，S40–S179）；干净WSL通过；1.0仍未达到。

### v0.191.0 新增：S180 多filter_subjects部分重叠触发wider purge（无服务端改动）

`s180_multi_filter_partial_overlap_wildcard_purge_is_wider_and_preserves_remaining_pending_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory ORDERS subjects [`orders.*`,`events.*`]发orders.a a1(seq1)、orders.b b1(2)、orders.c c1(3)、events.x x1(4)、events.y y1(5)；push R39 filter_subjects[orders.a,events.*]收到a1/x1/y1三条且不ACK；`stream.purge().filter("orders.*")`响应purged3，删除seq1–3、保留seq4/5。
- 参考/候选一致：R39 delivered consumer3/stream5、ack_floor1/3带last_active、ackpending2、redelivered0、pending0；stream messages2/bytes52/first_seq4/last_seq5/num_subjects2、无num_deleted；顶层memory52/bytes52，1 normalized event。覆盖多filter部分重叠wider路径，无服务端改动。
- **v0.191.0 计数**：Rust总 **248**、参考差分 **143测试 / 518 normalized events**（raw Rust2 + 官方 async-nats141，S40–S180）；干净WSL通过；1.0仍未达到。

### v0.192.0 新增：S181 discard=new全局max满时同subject替换/他subject拒绝（无服务端改动）

`s181_discard_new_global_max_allows_full_subject_replacement_and_rejects_other_subject_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory ORDERS max_messages=1、max_messages_per_subject=1、discard=New；publish orders.a a1(seq1)成功；orders.a a2被接受为PublishAck seq2并替换a1；orders.b b1被拒为typed code503/ErrorCode(10077)/description `maximum messages exceeded`。
- 参考/候选一致：最终messages1/bytes26/first_seq2/last_seq2/num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event。覆盖discard=new全局max_msgs的asl同subject替换与不同subject拒绝，无服务端改动。
- **v0.192.0 计数**：Rust总 **249**、参考差分 **144测试 / 519 normalized events**（raw Rust2 + 官方 async-nats142，S40–S181）；干净WSL通过；1.0仍未达到。

### v0.193.0 新增：S182 discard=new全局max满同subject替换终结旧pending（无服务端改动）

`s182_discard_new_global_max_subject_replacement_terminates_old_pending_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory ORDERS max_messages=1、max_messages_per_subject=1、discard=New；push R40收到orders.a a1(seq1)且不ACK；publish orders.a a2被接受并替换a1，R40收到a2(consumer2/stream2)并ACK。
- 参考/候选一致：R40 delivered consumer2/stream2、ack_floor2/2带last_active、ackpending0、redelivered0、pending0；stream messages1/bytes26/first_seq2/last_seq2/num_subjects1；顶层memory26/bytes26，1 normalized event。覆盖替换终结旧pending，无服务端改动。
- **v0.193.0 计数**：Rust总 **250**、参考差分 **145测试 / 520 normalized events**（raw Rust2 + 官方 async-nats143，S40–S182）；干净WSL通过；1.0仍未达到。

### v0.194.0 新增：S183 deny_purge=true拒绝STREAM.PURGE

`s183_deny_purge_rejects_stream_purge_and_keeps_messages_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory ORDERS deny_purge=true，发orders.a a1(seq1)成功；`stream.purge().await`参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10110), description: Some("stream purge not permitted") })`；消息保持messages1/bytes26/first_seq1/last_seq1/num_subjects1，API total2/errors1。候选修复前成功PurgeResponse{purged1}并清空，messages0/first_seq2/errors0。
- **真实修复**：STREAM.PURGE获取stream后立即检查config deny_purge==true，返回js_error("stream_purge_response",500,10110,"stream purge not permitted")，不修改stream；统一API计数记录error。修复后typed错误、API计数、stream状态与参考一致，1 normalized event。deny_delete=true/STREAM.MSG.DELETE与sealed检查仍未实现/验证。
- **v0.194.0 计数**：Rust总 **251**、参考差分 **146测试 / 521 normalized events**（raw Rust2 + 官方 async-nats144，S40–S183）；干净WSL通过；1.0仍未达到。

### v0.195.0 新增：S184 deny_delete=true拒绝STREAM.MSG.DELETE

`s184_deny_delete_rejects_stream_msg_delete_and_keeps_message_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory ORDERS deny_delete=true，发orders.a a1(seq1)成功；`stream.delete_message(1).await`参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10057), description: Some("message delete not permitted") })`；消息保持messages1/bytes26/first_seq1/last_seq1/num_subjects1，API total2/errors1。候选修复前Ok(true)并删除，messages0/first_seq2/errors0。
- **真实修复**：STREAM.MSG.DELETE获取stream后立即检查config deny_delete==true，返回js_error("stream_msg_delete_response",500,10057,"message delete not permitted")，不修改stream；统一API计数记录error。修复后typed错误、API计数、stream状态与参考一致，1 normalized event。sealed检查仍未实现/验证。
- **v0.195.0 计数**：Rust总 **252**、参考差分 **147测试 / 522 normalized events**（raw Rust2 + 官方 async-nats145，S40–S184）；干净WSL通过；1.0仍未达到。

### v0.196.0 新增：S185 sealed创建拒绝与sealed STREAM.PURGE拒绝

`s185_sealed_stream_rejects_purge_with_sealed_error_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`直接create memory ORDERS sealed=true，参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("stream configuration for create can not be sealed") })`；再create非sealed ORDERS并update_stream sealed=true成功；`stream.purge().await`参考/候选typed错误`JetStream(Error { code: 400, err_code: ErrorCode(10109), description: Some("invalid operation on sealed stream") })`。最终stream messages0/bytes0/first_seq0/last_seq0，顶层streams1/memory0/bytes0，API total4/errors2，1 normalized event PASS。候选js_parse_create与STREAM.PURGE两处sealed校验缺失（代码审阅）。
- **真实修复**：js_parse_create补齐默认后sealed==true返回js_error(500,10052,"stream configuration for create can not be sealed")；STREAM.PURGE先于deny_purge检查sealed==true，返回js_error("stream_purge_response",400,10109,"invalid operation on sealed stream")。STREAM.MSG.DELETE的sealed优先级尚未验证。
- **v0.196.0 计数**：Rust总 **253**、参考差分 **148测试 / 523 normalized events**（raw Rust2 + 官方 async-nats146，S40–S185）；干净WSL通过；1.0仍未达到。

### v0.197.0 新增：S186 sealed STREAM.MSG.DELETE优先级

`s186_sealed_stream_rejects_message_delete_and_keeps_message_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory ORDERS非sealed发orders.a a1(seq1)成功，update_stream sealed=true成功；`stream.delete_message(1).await`参考typed错误`JetStream(Error { code: 400, err_code: ErrorCode(10109), description: Some("invalid operation on sealed stream") })`；a1保持messages1/bytes26/first_seq1/last_seq1/num_subjects1，API total3/errors1。候选修复前Ok(true)并删除，messages0/first_seq2/errors0。
- **真实修复**：STREAM.MSG.DELETE获取stream后、deny_delete检查前检查sealed==true，返回js_error("stream_msg_delete_response",400,10109,"invalid operation on sealed stream")，不修改stream。修复后typed错误、API total3/errors1、stream状态与参考一致，1 normalized event。其它sealed操作仍待审计。
- **v0.197.0 计数**：Rust总 **254**、参考差分 **149测试 / 524 normalized events**（raw Rust2 + 官方 async-nats147，S40–S186）；干净WSL通过；1.0仍未达到。

### v0.198.0 新增：S187 STREAM.UPDATE不可解封与sealed配置规范化

`s187_sealed_stream_update_cannot_unseal_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory ORDERS非sealed；update_stream sealed=true成功，typed info显示sealed=true、deny_delete=true、deny_purge=true、allow_rollup=false、discard=New、max_age=0ns；随后update_stream sealed=false参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("stream configuration update can not unseal a sealed stream") })`，typed info保持上述不变式。候选修复前返回Ok且未规范化。
- **真实修复**：STREAM.UPDATE记录旧sealed与请求sealed；旧sealed=true且更新未明确sealed=true（false或省略默认）时返回js_error("stream_update_response",500,10052,"stream configuration update can not unseal a sealed stream")且不改stream；有效sealed=true时设置max_age=0、discard="new"、deny_delete/deny_purge=true、allow_rollup_hdrs=false再返回typed info。修复后拒绝错误及六项配置不变式与参考一致，1 normalized event。其它update限制仍待审计。
- **v0.198.0 计数**：Rust总 **255**、参考差分 **150测试 / 525 normalized events**（raw Rust2 + 官方 async-nats148，S40–S187）；干净WSL通过；1.0仍未达到。

### v0.199.0 新增：S188 STREAM.UPDATE不可取消deny_delete/deny_purge

`s188_update_cannot_cancel_deny_delete_or_deny_purge_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory ORDERS deny_delete=true、deny_purge=true；update deny_delete=false/deny_purge=true参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("stream configuration update can not cancel deny message deletes") })`；update deny_delete=true/deny_purge=false参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("stream configuration update can not cancel deny purge") })`；最终typed info两项均true。候选修复前两次都返回Ok（省略的false按旧config合并使flags表面仍true），typed成功/失败不符。
- **真实修复**：STREAM.UPDATE合并前记录旧deny flags与请求显式flags；旧true而请求未明确true（false或省略默认）分别返回上述上游错误，检查顺序解封→deny_delete→deny_purge，不修改stream。修复后typed错误码/描述与最终flags均与参考一致，1 normalized event。其它update限制仍待审计。
- **v0.199.0 计数**：Rust总 **256**、参考差分 **151测试 / 526 normalized events**（raw Rust2 + 官方 async-nats149，S40–S188）；干净WSL通过；1.0仍未达到。

### v0.200.0 新增：S189 STREAM.UPDATE不可改storage类型

`s189_update_cannot_change_stream_storage_type_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`创建memory ORDERS（StorageType::Memory）；typed update_stream storage=File参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("stream configuration update can not change storage type") })`；随后typed get_stream info的config.storage仍为Memory。候选修复前返回Ok且typed info变成File。
- **真实修复**：STREAM.UPDATE合并前保存旧config.storage（缺省file），合并后、解封检查前比较有效storage；不同返回js_error("stream_update_response",500,10052,"stream configuration update can not change storage type")，不修改stream。修复后typed错误code/err_code/description及最终Memory类型与参考一致，1 normalized event。其它update限制仍待审计。
- **v0.200.0 计数**：Rust总 **257**、参考差分 **152测试 / 527 normalized events**（raw Rust2 + 官方 async-nats150，S40–S189）；干净WSL通过；**0.200.0只是Rust产品版本，仍不是1.0**。

### v0.201.0 新增：S190 STREAM.UPDATE retention不可变为/来自WorkQueue

`s190_update_cannot_change_retention_to_or_from_workqueue_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`创建memory ORDERS retention Limits；typed update_stream设WorkQueue参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("stream configuration update can not change retention policy to/from workqueue") })`；typed get_stream info的config.retention仍Limits。候选修复前返回Ok并显示WorkQueue，而行为仍按limits路径。
- **真实修复**：STREAM.UPDATE合并前保存旧config.retention（缺省limits），合并后在storage检查后、sealed检查前比较有效retention；不同且任一侧为workqueue返回js_error("stream_update_response",500,10052,上述description)，不修改stream。修复后typed错误code/err_code/description及最终Limits与参考一致，1 normalized event。其它retention/update路径仍待审计。
- **v0.201.0 计数**：Rust总 **258**、参考差分 **153测试 / 528 normalized events**（raw Rust2 + 官方 async-nats151，S40–S190）；干净WSL通过；1.0仍未达到。

### v0.202.0 新增：S191 STREAM.UPDATE非法discard_new_per_subject组合拒绝

`s191_update_discard_new_per_subject_requires_discard_new_policy_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory ORDERS discard Old/max_messages_per_subject=-1/discard_new_per_subject=false；typed update设discard_new_per_subject=true参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("discard new per subject requires discard new policy to be set") })`；typed get_stream info保持discard=Old、discard_new_per_subject=false、max_messages_per_subject=-1。候选修复前返回Ok且typed info显示true。
- **真实修复**：STREAM.UPDATE在retention检查后、sealed检查前，对有效discard_new_per_subject==true分别校验discard=="new"与max_msgs_per_subject>0，不满足返回js_error("stream_update_response",500,10052,各自description)，不修改stream。修复后typed错误及最终Old/false/-1与参考一致，1 normalized event。max_msgs_per_subject<=0分支已实现未单独官方验证；CREATE同名校验未实现/验证，其它update限制待审计。
- **v0.202.0 计数**：Rust总 **259**、参考差分 **154测试 / 529 normalized events**（raw Rust2 + 官方 async-nats152，S40–S191）；干净WSL通过；1.0仍未达到。

### v0.203.0 新增：S192 STREAM.CREATE非法discard_new_per_subject组合拒绝

`s192_create_discard_new_per_subject_requires_discard_new_policy_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`先create memory ORDERS discard Old/max_messages_per_subject=-1/discard_new_per_subject=true；参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("discard new per subject requires discard new policy to be set") })`且不创建；随后同名合法create discard New/max_messages_per_subject=1/flag=true成功，typed info为New/true/1。候选修复前非法create错误成功，导致合法create报400/10058 stream name already in use。
- **真实修复**：js_parse_create补齐默认值后、创建前，若discard_new_per_subject==true校验discard=="new"与max_msgs_per_subject>0，不满足返回js_error code500/10052对应description且不插入stream。修复后invalid_create typed错误、无残留stream、合法create及typed配置与参考一致，1 normalized event。CREATE的max_msgs_per_subject<=0分支已实现未单独官方验证；其它create/update限制待审计。
- **v0.203.0 计数**：Rust总 **260**、参考差分 **155测试 / 530 normalized events**（raw Rust2 + 官方 async-nats153，S40–S192）；干净WSL通过；1.0仍未达到。

### v0.204.0 新增：S193 UPDATE discard_new_per_subject的max_msgs_per_subject<=0分支

`s193_update_discard_new_per_subject_requires_positive_max_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0` memory ORDERS初始discard Old/max_messages_per_subject=-1/discard_new_per_subject=false；typed update设discard New/max_messages_per_subject=-1/flag=true参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("discard new per subject requires max msgs per subject > 0") })`；typed get_stream info保持Old/false/-1。候选现有v0.202.0校验与参考一致，1 normalized event PASS，无src改动。
- **v0.204.0 计数**：Rust总 **261**、参考差分 **156测试 / 531 normalized events**（raw Rust2 + 官方 async-nats154，S40–S193）；干净WSL通过；1.0仍未达到。

### v0.205.0 新增：S194 STREAM.UPDATE allow_msg_ttl不可禁用

`s194_update_cannot_disable_allow_msg_ttl_official_nats_rs_client_reference_differential`：

- dev-dependency `async-nats 0.53.0` 启用 server_2_11/server_2_12 特性以使用官方 typed `allow_message_ttl` 等字段；版本不变，默认false字段仍省略。
- 官方客户端创建memory ORDERS `allow_message_ttl=true` 成功，typed info为true；typed update_stream设false参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("message TTL status can not be disabled") })`；typed get_stream info仍true。候选修复前错误返回Ok。
- **真实修复**：STREAM.UPDATE合并前记录旧allow_msg_ttl与请求显式update_allow_msg_ttl；旧true而请求未明确true（false或省略默认）返回js_error("stream_update_response",500,10052,"message TTL status can not be disabled")，不修改stream。修复后typed错误及最终true与参考一致，1 normalized event。其它update/业务限制待审计。
- **v0.205.0 计数**：Rust总 **262**、参考差分 **157测试 / 532 normalized events**（raw Rust2 + 官方 async-nats155，S40–S194）；干净WSL通过；1.0仍未达到。

### v0.206.0 新增：S195 STREAM.UPDATE allow_msg_counter不可更改

`s195_update_cannot_change_allow_msg_counter_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`（dev-dependency启用server_2_11/server_2_12 typed字段）创建memory ORDERS allow_message_counter=false，typed info false；typed update_stream设allow_message_counter=true参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("stream configuration update can not change message counter setting") })`；typed get_stream info仍false。候选修复前返回Ok并显示true。
- **真实修复**：STREAM.UPDATE合并前记录旧allow_msg_counter及请求有效allow_msg_counter（显式true才true，false或省略默认均false），二者不同返回js_error("stream_update_response",500,10052,上述description)，覆盖false→true及true→false/省略，不修改stream。修复后typed错误及最终false与参考一致，1 normalized event。仅false→true官方验证；true→false分支由同一比较实现未单独验证；真实counter业务语义仍未实现。
- **v0.206.0 计数**：Rust总 **263**、参考差分 **158测试 / 533 normalized events**（raw Rust2 + 官方 async-nats156，S40–S195）；干净WSL通过；1.0仍未达到。

### v0.207.0 新增：S196 allow_msg_schedules的CREATE规范化与UPDATE不可禁用

`s196_update_cannot_disable_allow_msg_schedules_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`创建memory ORDERS allow_message_schedules=true；参考typed info显示schedules=true、allow_rollup=true、deny_purge=false，候选修复前allow_rollup=false。typed update_stream设false参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("message schedules can not be disabled") })`；typed info保持schedules=true/rollup=true/deny_purge=false。候选修复前返回Ok。
- **真实修复**：js_parse_create在discard_new_per校验后：allow_msg_schedules=true时拒绝discard=="new"（message scheduling cannot use discard new，已实现未单独官方验证），allow_rollup_hdrs!=true时设allow_rollup_hdrs=true、deny_purge=false。STREAM.UPDATE旧allow_msg_schedules=true而请求有效值为false/省略时返回js_error("stream_update_response",500,10052,"message schedules can not be disabled")，不修改stream。修复后创建typed三flags、拒绝错误及最终flags与参考一致，1 normalized event。实际消息调度执行语义、update false→true、rollup/purge业务联动未完成。
- **v0.207.0 计数**：Rust总 **264**、参考差分 **159测试 / 534 normalized events**（raw Rust2 + 官方 async-nats157，S40–S196）；干净WSL通过；1.0仍未达到。

### v0.208.0 新增：S197 调度stream与discard=new互斥

`s197_create_schedules_cannot_use_discard_new_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`先create memory ORDERS allow_message_schedules=true/discard New；参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("message scheduling cannot use discard new") })`且不创建；随后同名合法create allow_message_schedules=true/discard Old成功，typed info为schedules=true/allow_rollup=true/deny_purge=false。候选现有v0.207.0实现两端与参考一致，1 normalized event PASS，无src改动。
- **v0.208.0 计数**：Rust总 **265**、参考差分 **160测试 / 535 normalized events**（raw Rust2 + 官方 async-nats158，S40–S197）；干净WSL通过；1.0仍未达到。

### v0.209.0 新增：S198 UPDATE allow_msg_counter true→false分支

`s198_update_cannot_disable_allow_msg_counter_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`创建memory ORDERS allow_message_counter=true成功，typed info true；typed update_stream设false参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("stream configuration update can not change message counter setting") })`；typed get_stream info保持true。候选现有v0.206.0实现与参考一致，1 normalized event PASS，无src改动。
- **v0.209.0 计数**：Rust总 **266**、参考差分 **161测试 / 536 normalized events**（raw Rust2 + 官方 async-nats159，S40–S198）；干净WSL通过；1.0仍未达到。

### v0.210.0 新增：S199 async persist_mode兼容性与persist_mode不可更改

`s199_update_async_persist_mode_requires_file_storage_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`创建memory ORDERS默认persist_mode（typed info None）成功；typed update_stream设persist_mode=Some(Async)、storage Memory参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("async persist mode is only supported on file storage") })`；typed get_stream info仍None。候选修复前返回Ok并显示Some(Async)。
- **真实修复**：js_parse_create在schedule校验前对persist_mode=="async"实现storage File/replicas<=1/allow_atomic_publish=false三条兼容性检查；STREAM.UPDATE在discard_new校验后、sealed前按请求有效persist_mode=="async"检查合并后有效storage/replicas/allow_atomic，并在schedule检查后比较旧/新有效persist_mode（缺省default），不同返回js_error("stream_update_response",500,10052,"stream configuration update can not change persist mode")。S199命中file storage错误，修复后typed错误及最终None与参考一致，1 normalized event。另两条async约束、File+async真实持久化、文件路径persist变更未官方验证；File storage仍非真实磁盘持久化。
- **v0.210.0 计数**：Rust总 **267**、参考差分 **162测试 / 537 normalized events**（raw Rust2 + 官方 async-nats160，S40–S199）；干净WSL通过；1.0仍未达到。

### v0.211.0 新增：S200 CREATE async persist_mode仅file storage约束

`s200_create_async_persist_mode_requires_file_storage_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`先create memory ORDERS storage Memory/persist_mode=Some(Async)，参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("async persist mode is only supported on file storage") })`且不创建；随后同名合法create memory ORDERS默认persist_mode成功，typed info persist_mode=None。候选现有v0.210.0的create校验两端与参考一致，1 normalized event PASS，无src改动。
- **v0.211.0 计数**：Rust总 **268**、参考差分 **163测试 / 538 normalized events**（raw Rust2 + 官方 async-nats161，S40–S200）；干净WSL通过；1.0仍未达到。

### v0.212.0 新增：S201 CREATE discard_new_per_subject正数上限约束

`s201_create_discard_new_per_subject_requires_positive_max_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`先create memory ORDERS discard New/max_messages_per_subject=-1/discard_new_per_subject=true，参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("discard new per subject requires max msgs per subject > 0") })`且不创建；随后同名合法create改max=1成功，typed info显示discard=New/discard_new_per_subject=true/max_messages_per_subject=1。候选现有v0.211.0的js_parse_create校验两端与参考一致，1 normalized event PASS，无src改动。
- **v0.212.0 计数**：Rust总 **269**、参考差分 **164测试 / 539 normalized events**（raw Rust2 + 官方 async-nats162，S40–S201）；干净WSL通过；1.0仍未达到。

### v0.213.0 新增：S202 UPDATE启用schedules的rollup/purge规范化

`s202_update_enabling_schedules_normalizes_rollup_and_purge_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`创建普通memory ORDERS allow_message_schedules=false；typed update_stream设allow_message_schedules=true（默认discard Old，未显式allow_rollup）。参考update响应及随后get_stream typed info均为schedules=true/allow_rollup=true/deny_purge=false；候选修复前两者rollup=false。
- **真实修复**：STREAM.UPDATE旧true→false拒绝检查后，若请求有效allow_msg_schedules==true：先拒绝有效discard=="new"（message scheduling cannot use discard new，UPDATE错误分支已实现未单独官方验证）；若allow_rollup_hdrs!=true则设true并deny_purge=false，再继续persist_mode检查并写回config。修复后update响应与get_stream三flags均与参考一致，1 normalized event。实际消息调度业务仍缺。
- **已知P0**：尝试File+async+allow_atomic时参考500/10052 atomic error，候选更早返回400/10003 `v0.6 supports only storage: "memory"`；失败尝试未纳入通过测试，真实File存储仍需先实现。
- **v0.213.0 计数**：Rust总 **270**、参考差分 **165测试 / 540 normalized events**（raw Rust2 + 官方 async-nats163，S40–S202）；干净WSL通过；1.0仍未达到。

### v0.214.0 新增：S203 UPDATE启用schedules时discard=new互斥

`s203_update_enabling_schedules_rejects_discard_new_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`创建普通memory ORDERS allow_message_schedules=false/discard Old；typed update同时设allow_message_schedules=true、discard New参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("message scheduling cannot use discard new") })`；typed get_stream info保持discard Old/schedules=false/rollup=false/deny_purge=false。候选现有v0.213.0新校验与参考一致，1 normalized event PASS，无src改动。
- **v0.214.0 计数**：Rust总 **271**、参考差分 **166测试 / 541 normalized events**（raw Rust2 + 官方 async-nats164，S40–S203）；干净WSL通过；1.0仍未达到。

### v0.215.0 新增：S204 CREATE counter stream互斥校验

`s204_create_counter_rejects_discard_new_official_nats_rs_client_reference_differential`：

- 官方`async-nats 0.53.0`先create memory ORDERS allow_message_counter=true/discard New，参考typed错误`JetStream(Error { code: 500, err_code: ErrorCode(10052), description: Some("counter stream cannot use discard new") })`且不创建；候选修复前错误成功占用名称，合法后续create报400/10058 already in use。随后合法create discard Old成功typed info Old/counter=true。
- **真实修复**：js_parse_create在discard_new_per校验后、persist_mode前对allow_msg_counter==true依次实现DiscardNew、AllowMsgTTL、AllowMsgSchedules、Retention非Limits四条上游拒绝。只有discard=new经官方验证，其余三条已实现未单独验证；counter实际业务仍未实现。真实File storage仍是首要P0。
- **v0.215.0 计数**：Rust总 **272**、参考差分 **167测试 / 542 normalized events**（raw Rust2 + 官方 async-nats165，S40–S204）；干净WSL通过；1.0仍未达到。

### v0.228.0 新增：S217 File storage 停止重启持久化子集

`s217_file_stream_persists_config_message_and_sequence_across_restart_official_nats_rs_client_reference_differential`：

- official async-nats 0.53.0 typed创建File ORDERS（orders.*、allow_direct=true），publish orders.1=`persisted-one`并等待ack；停止进程，从相同store_dir重启并重新连接。参考/候选均恢复storage File、subjects、allow_direct、messages发布前0→重启后1、first/last seq1、raw subject orders.1/sequence1/payload persisted-one，1 normalized event PASS。
- **真实src实现**：允许storage=file，State启动加载自定义版本1 JSON、JetStream API后及成功publish后原子写tmp+rename保存File streams config/messages/seqs/timestamps；memory streams不写盘。**不是上游filestore格式，不是complete File parity**。
- **明确限制**：无fsync/目录同步/断电崩溃与写失败恢复；consumers（含durable）/pending/ackfloor/dedup/计时状态不持久化；File state.bytes参考51/候选37不一致，S217排除该字段；async File flush、完整File TTL/retention/schedules/marker执行/复制集群未实现。Rust总285、参考差分180/555（raw2+official async-nats178，S40–S217）；1.0仍未达到。

### v0.229.0 新增：S218 File storage 记录字节计费与 max_bytes

`s218_file_storage_uses_file_record_size_for_state_bytes_and_max_bytes_official_nats_rs_client_reference_differential`：

- **官方 typed 流程**：official async-nats 0.53.0 创建两个 File stream：`FIT` subjects orders.*/max_bytes51/discard New 发布 `orders.1`=`persisted-one`；`SMALL` subjects small.*/max_bytes49/discard New 发布 `small.1`=`persisted-one`。`FIT` 接受并得到 state.bytes51/messages1/first1/last1；`SMALL` 被拒为 typed JetStream code503/ErrorCode(10077) `maximum bytes exceeded`，保持0消息/0字节/first0/last0。停止并同store_dir重启，`FIT` 恢复 messages1/bytes51/first1/last1；参考/候选一致，1 normalized event PASS。
- **先失败后修复**：旧实现用内存公式计算 File 记录，S218观察到 FIT bytes 参考51/候选37、重启51/37；SMALL参考拒绝而候选错误接受为seq1、bytes36。
- **真实修复**：`js_file_record_size` 按上游 fileStoreMsgSizeRaw 计入记录开销（无headers=22+subject+payload+8），`js_storage_record_size` 按storage分派并用于state.bytes、old max_bytes驱逐、discard=new max_bytes预检和/jsz total bytes。
- **仍不是1.0**：自定义JSON快照不是上游filestore格式，无fsync/断电崩溃保证，consumers/pending/dedup/计时状态不持久化，async File flush、完整File语义、复制集群未实现。**Rust总286、参考差分181/556（raw2+official async-nats179，S40–S218）**。

### v0.230.0 新增：S219 File storage durable pull consumer 停止重启恢复

`s219_file_storage_durable_pull_consumer_survives_restart_official_nats_rs_client_reference_differential`：

- **官方 typed 流程**：official async-nats 0.53.0 在File ORDERS创建durable pull C1（orders.>，explicit，ack_wait30s）；发布one/two/three，fetch两条并ACK one，before delivered2/2、ack_floor1/1、ackpending1、pending1。首次停止重启后参考恢复相同C1 config与state，候选修复前consumer-missing；修复后继续fetch three并ACK、用重启前保存的旧reply ACK原pending two，floor3/3、ackpending0、pending0；第二次停止重启后仍恢复floor3/3、ackpending0、pending0。参考/候选一致，1 normalized event PASS。
- **先失败后修复**：S219首跑差异为after_restart参考完整C1/候选consumer-missing，after_post_restart_ack参考floor3/pending0/候选not-run。
- **实现边界**：仅durable pull consumer（durable_name非空、无deliver_subject）的config/state/pending写自定义JSON快照；`$JS.ACK.*`后持久化；waiting/heartbeat、rate state、ephemeral/push consumer、dedup不恢复；绝对毫秒时间自定义编码，不是上游filestore/consumer-state格式，无fsync/崩溃保证。**Rust总287、参考差分182/557（raw2+official async-nats180，S40–S219）**。

### v0.231.0 新增：S220 File storage durable push consumer 停止重启与重新绑定

`s220_file_storage_durable_push_consumer_survives_restart_official_nats_rs_client_reference_differential`：

- **官方 typed 流程**：official async-nats 0.53.0 在File ORDERS创建durable push C2（deliver_subject `_INBOX.s220.deliver`、filter orders.>、explicit、ack_wait30s）；发布one/two后订阅交付，ACK one，before delivered2/2、floor1/1、ackpending1、push_bound=true。首次停止重启后参考恢复C2 config/state且push_bound=false，候选修复前consumer-missing；修复后重新订阅同一deliver_subject得到push_bound=true，发布third收到three并ACK，再用重启前reply ACK原pending two，floor3/3、ackpending0、pending0；第二次停止重启后仍恢复state并在重新订阅时绑定。参考/候选一致，1 normalized event PASS。
- **先失败后修复**：S220首跑差异为after_restart参考C2完整state/候选consumer-missing，after_post_restart_ack与after_second_restart候选not-run。
- **实现边界**：durable predicate放宽到durable_name非空，恢复durable pull/push的config/state/pending；push_bound不保存而由live SUB重新绑定；ephemeral consumer、dedup、waiting/heartbeat、timer、rate不恢复；自定义JSON/毫秒时间非上游filestore/consumer state格式，无fsync/崩溃保证。**Rust总288、参考差分183/558（raw2+official async-nats181，S40–S220）**。

### v0.232.0 新增：S221 File storage delayed NAK 跨停止/重启

`s221_file_storage_delayed_nak_survives_restart_official_nats_rs_client_reference_differential`：

- **官方 typed 流程**：official async-nats 0.53.0 File ORDERS创建durable pull C3（orders.>、explicit、ack_wait30s）；publish one/two并fetch两条，对one发送`AckKind::Nak(Some(2s))`、ACK two。重启前与重启后的typed info一致。重启后fetch等到延迟到期收到one，message.info().delivered=2，state delivered consumer3/stream2、num_redelivered1；ACK后ack_floor3/2、ackpending0、pending0。参考/候选一致，1 normalized event PASS。
- **覆盖含义**：验证S219持久化的`redeliver_at_unix_ms`在重启后仍控制delayed NAK到期重投；无src改动。
- **仍未覆盖**：普通ack_wait到期、多次NAK/max_deliver、重投期间再次重启、push timer、ephemeral、dedup、waiting/heartbeat、rate reservation；自定义JSON/时间戳非上游filestore格式、无fsync/崩溃保证。**Rust总289、参考差分184/559（raw2+official async-nats182，S40–S221）**。

### v0.233.0 新增：S222 File storage ack_wait 到期跨停止/重启

`s222_file_storage_ack_wait_expiry_survives_restart_official_nats_rs_client_reference_differential`：

- **官方 typed 流程**：official async-nats 0.53.0 File ORDERS创建durable pull C4（orders.>、explicit、ack_wait2000ms）；publish one并fetch一次不ACK，等待250ms后停止重启。重启后typed info与before一致（delivered1/1、ackpending1、num_redelivered0）；fetch等待到ack_wait到期收到one重投，message.info().delivered=2，state delivered2/1、num_redelivered1；ACK后floor2/1、ackpending0、pending0。参考/候选一致，1 normalized event PASS。
- **覆盖含义**：验证S219持久化的`delivered_at_unix_ms`恢复后控制ack_wait到期重投；无src改动。
- **仍未覆盖**：多次NAK/max_deliver、多pending交错、downtime>ack_wait、重投后再重启、push timer、ephemeral、dedup、waiting/heartbeat、rate；不比较精确墙钟，上游有秒级存储舍入。自定义JSON/毫秒时间非上游filestore格式、无fsync/崩溃保证。**Rust总290、参考差分185/560（raw2+official async-nats183，S40–S222）**。

### v0.234.0 新增：S223 File storage Nats-Msg-Id 去重跨停止/重启

`s223_file_storage_dedup_id_survives_restart_official_nats_rs_client_reference_differential`：

- **官方 typed 流程**：official async-nats 0.53.0 File ORDERS publish_with_headers `Nats-Msg-Id: restart-dedup-1` first得seq1/duplicate=false；停止重启后同ID second：参考/候选均seq1/duplicate=true，state messages1/bytes91/first1/last1，raw message1仍payload first。随后新ID restart-dedup-2得seq2/duplicate=false，最终messages2/bytes182/first1/last2。1 normalized event PASS。
- **先失败后修复**：旧实现重启dedup为空，同ID second被存为seq2/duplicate=false；after_duplicate messages2 vs参考1、bytes183 vs91、last_seq2 vs1，新ID seq3 vs2。修复为load后从存活消息headers与time按duplicate_window重建dedup。
- **实现边界**：仅File默认duplicate_window内唯一Nats-Msg-Id；duplicate_window到期/ID重用、删除/purge后的重建、同ID覆盖、max_msgs/rollup组合未验证；自定义JSON非上游filestore格式、无fsync/崩溃保证，其他P0未解决。**Rust总291、参考差分186/561（raw2+official async-nats184，S40–S223）**。

### v0.235.0 新增：S224 File storage max_age 跨停止/重启续期

`s224_file_storage_max_age_continues_after_restart_official_nats_rs_client_reference_differential`：

- **官方 typed 流程**：official async-nats 0.53.0 File ORDERS max_age3000ms/allow_direct=true发布ttl-one，1200ms后停止重启，再等待2200ms使原始发布后3s到期；参考/候选最终messages0/bytes0/first_seq2/last_seq1。1 normalized event PASS。
- **先失败后修复**：旧load把所有恢复消息published_at设为now，重启后重新计时；S224初始候选messages1/bytes47/first_seq1，参考0/0/2。修复为按snapshot消息RFC3339 time与age恢复published_at（js_rfc3339_to_instant），S223 dedup重建复用该时间并回归通过。
- **实现边界**：仅单消息max_age跨重启；多消息部分过期/批量淘汰、恢复时已过期消息清理、TTL与consumer pending/rollup/schedules、精确timer相位未验证；自定义JSON非上游filestore格式、无fsync/崩溃保证，其余P0未解决。**Rust总292、参考差分187/562（raw2+official async-nats185，S40–S224）**。

### v0.236.0 新增：S225 File storage max_age 到期终结 durable pull pending

`s225_file_storage_max_age_terminates_pending_after_restart_official_nats_rs_client_reference_differential`：

- **官方 typed 流程**：official async-nats 0.53.0 File ORDERS max_age2000ms、durable pull C5（ack_wait30s）；publish ttl-pending并fetch一次不ACK，重启前delivered1/1/ackpending1/num_redelivered0；停止重启后info一致。等待原始max_age超过后info触发到期：stream messages0/bytes0/first_seq2/last_seq1，consumer ack_floor1/1、ackpending0、pending0、num_redelivered0。参考/候选一致，1 normalized event PASS。
- **覆盖含义**：验证S224原始时间恢复 + S219 pending恢复 + js_expire_stream/js_terminate_pending_for_removed_message交互；无src改动。
- **仍未覆盖**：多pending/部分过期、后台timer不调API时清理、max_age与max_msgs/max_bytes/rollup/schedules组合、TTL到期后再次重启；自定义JSON非上游格式/无fsync/崩溃保证，其余P0未完成。**Rust总293、参考差分188/563（raw2+official async-nats186，S40–S225）**。

### v0.237.0 新增：S226 File storage 后台 max_age 到期（无 JetStream API）

`s226_file_storage_background_max_age_expires_without_jetstream_api_official_nats_rs_client_reference_differential`：

- **官方 typed+monitor 流程**：official async-nats 0.53.0 File ORDERS max_age1000ms、durable pull C6（ack_wait30s）；publish background-ttl并fetch不ACK，/jsz before messages1/ackpending1；等待1400ms期间不调用任何JetStream API，只通过HTTP查询`/jsz?consumers=1`。参考/候选stream messages0/bytes0/first_seq2/last_seq1，consumer ack_floor1/1、ackpending0、pending0、num_redelivered0。1 normalized event PASS。
- **先失败后修复**：旧维护循环不调用js_expire_stream，候选after仍stream bytes54/messages1/first_seq1、ack_floor0/0、ackpending1。修复为10ms维护tick起始调用js_expire_streams_background遍历各stream到期，发生过期时tick末持久化File快照；S224/S225回归通过。
- **实现边界**：仅单消息+单pending后台到期；多消息部分过期/批量淘汰、max_msgs/max_bytes/rollup/schedules组合、到期后立即重启、精确timer相位、内存stream后台TTL专项未验证；自定义JSON非上游filestore格式、无fsync/崩溃保证，其余P0未解决。**Rust总294、参考差分189/564（raw2+official async-nats187，S40–S226）**。

### v0.238.0 新增：S227 File storage ephemeral pull consumer 停止重启

`s227_file_storage_ephemeral_pull_consumer_survives_restart_official_nats_rs_client_reference_differential`：

- **官方 typed 流程**：official async-nats 0.53.0 File ORDERS创建named ephemeral pull E1（name Some("E1")、durable_name None、ack_wait30s、inactive_threshold30s）；发布ephemeral-one/fetch不ACK；停止重启后参考/候选恢复name E1/durable null/delivered1/1/ackpending1/inactive30000ms；用重启前reply ACK后floor1/1/pending0。1 normalized event PASS。
- **先失败后修复**：旧快照只保存durable_name非空consumer，候选重启consumer-missing；参考恢复并ACK。修复移除加载/保存durable过滤，保存所有consumer config/state/pending/绝对时间；push_bound由live订阅重新绑定、waiting/rate reset、inactive_since=now。S219/S220回归通过。
- **实现边界**：仅named ephemeral pull显式inactive30s；默认阈值、重启后inactive过期计时、匿名服务端命名、ephemeral push重绑、二次重启未验证；自定义JSON非上游filestore格式、无fsync/崩溃保证，其余P0未解决。**Rust总295、参考差分190/565（raw2+official async-nats188，S40–S227）**。

### v0.239.0 新增：S228 File storage ephemeral inactive 删除跨二次重启

`s228_file_storage_ephemeral_inactive_removal_persists_across_restart_official_nats_rs_client_reference_differential`：

- **官方 typed+monitor 流程**：official async-nats 0.53.0 File ORDERS named ephemeral pull E2（durable None、inactive_threshold1000ms、ack_wait30s）；停止重启后恢复E2；空闲3000ms仅HTTP /jsz?consumers=1观察consumers0；再次停止重启，get_consumer("E2")不存在。参考/候选一致，1 normalized event PASS。
- **先失败后修复**：旧实现inactive移除仅改内存，快照未写，二次重启E2复活（参考false/候选true）。修复让js_expire_inactive_consumers返回bool，维护tick以expired||inactive_removed触发persist_file_streams。测试等待从1.6s放宽至3s，避免上游inactive timer抖动。
- **实现边界**：仅显式1s阈值named ephemeral pull；默认5s、匿名命名、ephemeral push、activity/计时重置、精确timer/jitter未验证；自定义JSON非上游filestore格式、无fsync/崩溃保证，其余P0未解决。**Rust总296、参考差分191/566（raw2+official async-nats189，S40–S228）**。

### v0.241.0 新增：S230 active ephemeral push interest保留

`s230_active_ephemeral_push_interest_prevents_inactive_removal_official_nats_rs_client_reference_differential`：

- official async-nats 0.53.0 File ORDERS named ephemeral push EP1（durable None、deliver_subject `_INBOX.s230.ephemeral.deliver`、ack_wait30s、inactive_threshold1000ms），`consumer.messages()`订阅、publish orders.live接收ACK，保持订阅1600ms。参考cons1/EP1存在/push_bound=true/delivered1/floor1/ackpending0；候选修复前cons0/consumer-missing。
- **修复**：js_expire_inactive_consumers对非pull consumer检查deliver_subject的js_has_delivery_interest，有活跃客户端interest则跳过inactive删除；无interest仍按阈值，pull仍应用pending AckWait宽限。1 normalized event PASS。
- **边界**：无interest到期删除、push queue/group、durable push阈值、default5s、restarttimer/重绑/jitter未验证；自定义JSON/无fsync/完整File业务仍缺；Rust总298、参考差分193/568（raw2+official async-nats191，S40–S230）；1.0未达到。

### v0.240.0 新增：S229 inactive pull等待pending AckWait宽限

`s229_file_ephemeral_inactive_wait_respects_pending_ack_wait_official_nats_rs_client_reference_differential`：

- official async-nats 0.53.0 File ORDERS named ephemeral pull E3：ack_wait500ms、inactive_threshold1000ms，publish `pending-inactive`并fetch一条不ACK，100ms后停止同store_dir重启；typed恢复E3/delivered1/1/ackpending1。
- 修复前：重启后1250ms HTTP `/jsz?consumers=1`参考1、候选0（候选inactive_since=恢复now，忽略pending宽限提前删）。修复后pull consumer须inactive阈值已到且所有pending满足`now-delivered_at>=ack_wait+effective_threshold`才可删；1250ms双方1，2950ms双方0，再次重启E3仍不存在（删除持久化）。1 normalized event PASS。
- **边界**：未模拟上游pull dthresh随机100–1000ms抖动，只比较宽裕时点；多pending/backoff/exhausted/重投timestamp/waiting heartbeat/live activity/default5s阈值未覆盖。自定义JSON/无fsync/完整File业务仍缺；Rust总297、参考差分192/567（raw2+official async-nats190，S40–S229）；1.0未达到。

### 1.0 release 门禁
新增 [release-1.0-readiness.md](release-1.0-readiness.md)：当前仅单节点内存与部分协议/监控/安全子集，持久化、集群、完整JetStream/ordered/账户/传输等 P0 未完成，**未达到1.0，不创建v1.0.0**。官方多语言客户端测试矩阵、集中重构、性能A/B仅在达到1.0后启动，本轮未执行也不声称通过。
