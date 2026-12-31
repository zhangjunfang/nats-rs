# Rust 测试代码与参考实现差分迁移

用户目标在 v0.41.0 要求“测试代码使用 rust 语言”。本页记录 Rust 原生测试、Rust 外部参考差分 harness 与尚未迁移的旧 Python 辅助校验脚本的准确边界。

> **最新状态（v0.542.0）**：全部 Rust 目标 **587 passed / 0 failed**（库单元79 + 授权6 + core15 + governance8 + TLS3 + JetStream20 + monitoring17 + NKey认证5 + reference differential288 + WebSocket146）；参考差分 **422 passed，1068 normalized events**（含 `tests/websocket.rs` 4 events S47 + 8 events S49 + 10 events S50 + 5 events S51 + 3 events S52 + 14 events S53 + 4 events S54 + 9 events S55 + 14 events S56 + 7 events S57 + 4 events S58 + 4 events S59 + 11 events S60 + 16 events S61 + 9 events S62 + 9 events S63 + 9 events S64 + 9 events S65 + 17 events S66 + 15 events S67 + 6 events S68 + 6 events S69 + 6 events S70 + 6 events S71 + 4 events S72 + 3 events S73 + 2 events S74 + 3 events S75 + 3 events S76 + 2 events S77 + 3 events S78 + 9 events S79 + 3 events S80 + 2 events S81 + 2 events S82 + 2 events S83 + 1 event S84 + 2 events S85 + 6 events S86 + 6 events S87 + 4 events S88 + 2 events S89 + 2 events S90 + 2 events S91 + 1 event S92 + 2 events S93 + 1 event S94 + 1 event S95 + 1 event S96 + 1 event S97 + 1 event S98 + 1 event S99 + 1 event S100 + 1 event S101 + 1 event S102 + 1 event S103 + 1 event S104 + 1 event S105 + 1 event S106 + 1 event S107 + 1 event S108 + 1 event S109 + 1 event S110 + 1 event S111 + 1 event S112 + 1 event S113 + 1 event S114 + 1 event S115 + 1 event S116 + 1 event S117 + 4 events S118 + 3 events S119 + 3 events S120 + 1 event S121 + 2 events S122 + 1 event S123 + 1 event S124 + 1 event S125 + 1 event S126 + 1 event S127 + 1 event S128 + 1 event S129 + 1 event S130 + 1 event S131 + 1 event S132 + 1 event S133 + 1 event S134 + 1 event S135 + 1 event S136 + 1 event S137 + 1 event S138 + 1 event S139 + 1 event S140 与 `tests/nkey_auth.rs` 9 events）。v0.458.1 仅加固 S65 closed-client 原始 TCP ring-2 半关闭/排空，定向连续 10 次通过，事件与计数不变。v0.462.1 仅加固 S43 `run_s43_suite` 的 ACK 等待（轮询 `/jsz` 到 ack_floor 1/1、2/2 与 num_ack_pending=0、num_pending 1/0 后再观测），S43 定向连续 10 次通过，事件与计数不变。S98 新增 JetStream 状态行规范化差分：S98 raw HPUB `NATS/1.0 200 OK`+X-Keep 30B→23B 接受 seq1、核心 200/OK、DIRECT.GET X-Keep；仅状态行规范化为 nil 接受 seq2、核心 200/OK、存储无 X-Keep；1 event 全部一致；WebSocket 63→64，总 Rust 501。S99 新增 Nats-Rollup 大小写规范化差分：SUB/ALL 接受 seq4/5 与状态 2/2/4、1/5/5；BOGUS 10111 "rollup value invalid: \"bogus\"" 不存储；1 event 全部一致；WebSocket 64→65，总 Rust 502。S100 新增保留 header 值解析差分：小写 nats-expected-stream: OTHER 忽略接受 seq1；Nats-Expected-Stream: "S100 " 返回 10060；Nats-Expected-Last-Sequence: "1 " 返回 10071 actual1；前置状态1/1/1；规范 expected stream 接受 seq2、状态2/1/2；小写 nats-rollup: ALL 不 rollup 接受 seq3、最终3/1/3；1 event 全部一致；WebSocket 65→66，总 Rust 503。S101 新增消息计数器差分：S101D 普通发布 seq1、增量/带 payload 10168；S101 缺失 10169、bogus 10171、增量+payload 10170、六类互斥 header 10171 不存储；+1/+2/-3/+1/-1 得 1/3/0/1/0；Nats-Msg-Id 首存 seq6 val=1、重发 duplicate 无 val、再 +1 seq7 val=2；大整数 ...892→...893；DIRECT.GET payload/header、最终 9/1/9；1 event 全部一致；WebSocket 66→67，总 Rust 504。S102 新增消息级 TTL 差分：S102D 普通 seq1、1s/NEVER/1→10166、500ms/something/0/尾随空格→10165、00 接受 seq2；S102 错误不存储、普通/1s/1/1.5s/3s 到期阶段、DIRECT.GET header；S102N never/普通/5s 在 max_age=1s 下最终仅 never；1 event 全部一致；lib 75→76、WebSocket 67→68，总 Rust 506；新增 lib 单测 message_ttl_parser_matches_upstream_examples。S103 修复 STREAM.MSG.DELETE 请求/错误语义：typed 删除 seq2 成功/重复 10043；空体/{} /空白空对象 10003；seq0 10043；unknown/extra 10025；seq 字符串/负数、no_erase 字符串 10025；截断 `{` unexpected EOF；no_erase 删除 seq1；unknown 请求不删除；typed 删除 seq3 最终 0/4/3；1 event 全部一致；WebSocket 68→69，总 Rust 507。S104 补齐 STREAM.MSG.GET 请求校验/选择：typed seq/首条/下一条/末条与缺失 10037；raw seq1/header、no_hdr 省略、start_time、2099 后无消息；空/冲突/batch/max_bytes 10003；未知字段/类型/截断 10025；1 event 全部一致；WebSocket 69→70，总 Rust 508。S105 修复 STREAM.PURGE 请求/零值：seq+keep 10003；unknown/类型/数组/截断 10025；seq:0/keep:0/空 filter/非 JSON 清理；typed sequence20 purged2；1 event 全部一致；WebSocket 70→71，总 Rust 509。S106 补齐 STREAM.NAMES/LIST 分页与 filter：typed stream_names；NAMES/LIST exact/wildcard、offset1/10/-1、not-json、strict 错误；1 event 全部一致；WebSocket 71→72，总 Rust 510。S107 补齐 CONSUMER.NAMES/LIST 分页与解析顺序：typed consumer_names；NAMES/LIST offset1/10/-1、not-json、strict 错误、missing stream 坏 JSON/{}；1 event 全部一致；WebSocket 72→73，总 Rust 511。S108 补齐三 API 空请求校验：非空 payload 10038，空体/{}/空白空对象成功，资源未误删；1 event 全部一致；WebSocket 73→74，总 Rust 512。S109 补齐 DIRECT.GET 请求校验与单消息 no_hdr：无后缀空体/无选择器 408 Empty Request、坏 JSON/类型 408 Malformed Request、选择器冲突 408 Bad Request；后缀空体/{}/null 有效、携带 seq/batch/start_time/multi_last/up_to_* 等 408 Bad Request；未知字段忽略；no_hdr 省略全部 headers；缺失 stream 404→503；js_find_message 忽略 seq0/空 next；54 请求覆盖 a/b/a/header 消息、X-S109 保留、no_hdr、缺失/禁用 stream；1 event 全部一致（排除 Nats-Time-Stamp），既有 direct get 单测回归通过；WebSocket 74→75，总 Rust 513。S110 补齐 STREAM.INFO 请求校验、subjects_filter 计数/100000 分页与 deleted_details：S110 memory stream 发布 a/a/b/a/c、删除 seq2；typed info_with_subjects 得到 a2/b1/c1；34 原始请求覆盖默认/filter exact/wildcard/no-match/offset1/2/10/-1/空/null filter/deleted_details true/false 与组合/mixed-case、unknown/类型/数组/截断 10025、缺失 stream 解析错误先于 404、{} 404；1 event 全部一致（不比较 config/created/ts），既有 JetStream 20 项回归通过；WebSocket 75→76，总 Rust 514。S111 补齐 DIRECT.GET batch/EOB：S111 allow_direct memory stream 发布 a/b/a/b/a/b（含 X-S111 用户 header）、删除 seq2；13 个 batch 请求覆盖 batch2/all、next、seq+next、max_bytes8/100、batch1、用户 header、两种 no_hdr、seq999/无匹配 next 404、batch-1；官方 async-nats new_inbox/subscribe/publish_with_reply 多帧收集；1 event 全部一致（排除 Nats-Time-Stamp），S109 与既有 direct get 单测回归通过；WebSocket 76→77，总 Rust 515。S112 补齐 DIRECT.GET 单消息 start_time 并验证 batch start_time：S112 allow_direct memory stream 发布 s112.a/b/a/b/a，每条 flush+5ms；STREAM.MSG.GET 读取消息时间；9 单消息请求覆盖 t1/t2/t3/t5 精确选择、t2+next a、t3+next b、t3+no_hdr、2099 后 404、not-time 408；5 batch 请求覆盖 t1/t4/t5+batch2、t3+batch2+no_hdr、2099 后 404 无 EOB；1 event 全部一致（排除 Nats-Time-Stamp），S109/S111 回归通过；WebSocket 77→78，总 Rust 516。S113 补齐 DIRECT.GET multi_last：S113 发布 a/b/a/c/b/c/d.one/d.two 八条（flush+5ms）并创建 S113B 发布 1025 个 s113b.sN；16 请求覆盖 s113.>/s113.*、重复 filter 去重、seq=6 下限、seq=99 全跳过 EOB、batch1/2、max_bytes8、no_hdr 忽略、start_time 忽略、up_to_seq 2/4、up_to_time 退一、2000 时间 404、无匹配 404、S113B 1025 subjects 413；多帧归一化含 Nats-UpTo-Sequence；1 event 全部一致（排除 Nats-Time-Stamp），S109–S112 回归通过；WebSocket 78→79，总 Rust 517。S114 补齐 CONSUMER.PAUSE API/配置/Info：S114 durable pull C1；25 个结果（17 PAUSE+8 INFO）覆盖未来 2099/过去 2000、空体/{}/零时间/非 JSON 恢复、unknown/类型/数组/截断 10025 且状态不变、缺失 stream/consumer 404、缺失 stream+坏 JSON 解析优先；1 event 全部一致；WebSocket 79→80，总 Rust 518。**S114 当时未实现暂停交付抑制/定时恢复/advisory/signal waiter/与 ack_wait/heartbeat/flow control 交互（S115 已补齐交付抑制/到期唤醒，advisory 等仍未实现）**。S115 补齐 CONSUMER.PAUSE 交付抑制/到期恢复：S115 stream s115.in.>；push P1 独立 deliver s115.deliver、pull C1；PAUSE 两者 now+1200ms；发布 push-one/pull-one 并发起 pull batch1 expires3s；150ms 内两边均无消息；之后 4s 内均到期恢复，记录 subject/payload/has_reply/status；1 event 全部一致；S114 回归通过；WebSocket 80→81，总 Rust 519。S116 补齐 JetStream domain API 路由与 StreamInfo domain 投影：配置 domain=s116-domain；官方 with_domain typed create S116；原始 domain API CREATE S116B（无 domain）、INFO/UPDATE S116（有 domain，update max_msgs=10）、LIST（names S116/S116B，均带 domain）；1 event 全部一致；WebSocket 81→82，总 Rust 520。仅当前实体机原生Windows与官方 nats-server v2.15.4 Windows exe，**未运行WSL、未使用Kiri**；证据在 `artifacts/verification/v0.479.0/`。S117 补齐 JetStream ACCOUNT.INFO domain 投影与默认 API 可用性：配置 domain=s117-domain；官方 async-nats 默认 jetstream::new typed 创建 S117 memory stream；默认与 with_domain typed query_account 均 domain=s117-domain、streams=1；原始 $JS.API.INFO 与 $JS.s117-domain.API.INFO 比较 type/domain/domain_present/streams/consumers/api_total；1 event 全部一致；WebSocket 82→83，总 Rust 521；未覆盖 /jsz 顶层 domain、/accountz/其他 monitoring stats、账户限制/多账户/tier/advisories/域限定 ACK/deliver/priority/跨域导入导出/mirror alternates/域切换动态重载/consumer DIRECT.GET KV Object Store 端点/file/集群/API 412/并发。S118 补齐 JetStream ACK v2 回复主题与 v1/v2 ACK 解析：配置 feature_flags.js_ack_fc_v2=true 与 domain=s118-domain 时，官方 async-nats 读取 push delivery 的 message.reply 为 $JS.ACK.s118-domain.szMpdrwD.S118.C1.<delivered>.<sseq>.<cseq>.<ts>.<pending>（workqueue 为 S118WQ.W1），发布空 ACK 后 consumer info ack_floor 1/1、delivered 1/1、num_ack_pending=0；workqueue ACK 后 stream messages=0、first_seq=2、last_seq=1；flag 默认关闭时不设置 domain 的 v1 9-token 主题与 ACK 同样一致；4 events 全部一致；WebSocket 83→84，总 Rust 522；证据在 `artifacts/verification/v0.481.0/`；未覆盖 $JS.FC.* flow control 的 v2 半边、+NXT/NAK/TERM/WPI/ack_wait 重投/@deliver 后缀/扩展主题/动态 flag 重载/多账户/tier/mirror/source/域切换/file/集群/API 412/并发。S119 补齐 JetStream CONSUMER.RESET 单机交付状态重置：官方 async-nats 0.53.0 启用 server_2_14 后 typed consumer.reset(Some(2))/reset(None)；reset_flow（拉取 one ACK floor1 → reset seq2 → delivered1/0、ack floor1/0、num_pending2 → 拉取 two ACK floor2/1 → reset None reset_seq3 → 拉取 three ACK floor3/1、num_pending0）、policy_errors（by_start_sequence2 的 seq1 报 400/10204 below start seq、reset_seq0，seq2 成功；new 的 seq2 报 not allowed）、last_per_subject（初始 pending2，拉取 a2 seq6 ACK floor6；seq1 报 not allowed；floor reset reset_seq7，info delivered6/0、ack floor6/0、pending1；拉取 b2 seq7 ACK floor7/1；再 floor reset reset_seq8，info delivered7/0、ack floor7/0、pending0）；3 events 全部一致；WebSocket 84→85，总 Rust 523；证据在 `artifacts/verification/v0.482.0/`；仅单账户 memory pull；未单独验证 push reset、by_start_time、无效 JSON/字段类型、缺失 consumer 超时、null/{}/seq0 等价、扩展 JSON/负数/stream identity、pending redelivery/ack_wait/NAK、pause/priority/rate limit、多 batch/并发 waiters、file/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发。S120 补齐 CONSUMER.RESET 边界与 push 重投验证（生产代码沿用 S119）：官方 async-nats 原始请求覆盖 5 种零值（空体/{}/null/seq0/seq:null）reset_seq2、6 种无效 JSON/字段类型 400/10025 且 Go 错误原文一致、by_start_time 起点（消息2时间）下 seq1 报 below start time、seq2 允许、缺失 consumer S120.MISSING 与缺失 stream MISSING.C1 请求 500ms 超时；push P1 发布 four(seq4) ACK 后 reset(Some(4)) 再投递 four/seq4；3 聚合 events 全部一致；WebSocket 85→86，总 Rust 524；证据在 `artifacts/verification/v0.483.0/`；本轮不新增其他 JetStream 能力；未覆盖 pending redelivery/ack_wait/NAK、pause/priority/rate limit、多 batch/并发 waiters、stream identity、额外未知 JSON 字段、非 500ms 精度超时、file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发。v0.500.1 仅测试稳定性：参考差分 `connect_with_timeout`（参考/候选进程启动/重启端口就绪等待）8s→30s，消除 v0.500.0 main S223 重启超时；生产代码、事件与计数（541/379/1025）不变；v0.505.2 测试稳定性补丁：在 v0.505.1 的 S133 PBO 轮询修复基础上，将 lib 测试 rate_limit_reserved_message_is_persisted_for_restart 的首次交付等待 8s→30s、持久化轮询 10s→30s；生产代码、事件内容与计数（547/384/1030、142 场景/710 图）不变；v0.505.1 tag run 52721970888 失败于该 lib 测试，main run 52721957981 成功；证据在 `artifacts/verification/v0.505.2/`。 v0.505.1 测试稳定性补丁：tests/websocket.rs 新增 s133_wait_pbo_settled，在记录 S133 final_pbo 前以 10s 预算/20ms 间隔轮询 CONSUMER.INFO 直到最终状态；生产代码、事件内容与计数（547/384/1030、142 场景/710 图）不变；S133 定向连续 2 次通过；证据在 `artifacts/verification/v0.505.1/`。 v0.506.1 测试稳定性补丁：tests/websocket.rs 新增 s137_wait_ok_settled，在记录 S137 ok_info 前以 10s 预算/20ms 间隔轮询 CONSUMER.INFO 直到最终状态；生产代码、事件内容与计数（549/385/1031、143 场景/715 图）不变；v0.506.0 tag run 52731448650 失败于该差分，main run 52731440947 成功；证据在 `artifacts/verification/v0.506.1/`。 v0.508.1 测试稳定性补丁：tests/websocket.rs 的 S79 场景在关闭 s79-b 前改为显式 sub.unsubscribe().await + client_b.flush().await 再 drop；生产代码、事件内容与计数（551/387/1033、145 场景/725 图）不变；v0.508.0 main run 52745450495 失败于 closed_auth subscriptions 差异，tag run 52745462431 成功；S79 定向连续 3 次通过；证据在 `artifacts/verification/v0.508.1/`。
S155 补齐 JetStream STREAM.CREATE 请求顶层解码与 name 校验：19 个 raw STREAM.CREATE 探针——2 成功/17 错误（6 个 10056、3 个 name 类型、4 个顶层非对象、2 个语法 offset、1 个 strict 未知字段、1 个 pedantic 类型）；1 event 全部一致；WebSocket 121→122，lib 78 不变，总 Rust 562；证据在 `artifacts/verification/v0.518.0/`；生产实现 `js_decode_stream_config_request`、`js_stream_create_unknown_field`、`js_parse_create(strict)` 与 10056；未验证 subjects 缺失默认、subjects 类型/重复/重叠、枚举 RAW 解码、数值/布尔字段类型、嵌套结构、非严格、STREAM.UPDATE、typed async-nats、file/集群、多账户/tier、慢消费者等其余缺口。
S156 补齐 JetStream StreamConfig 集合与枚举字段解码：28 个 raw STREAM.CREATE 探针——8 成功/20 错误（subjects 类型与元素 4、retention 4、discard 3、storage 3、compression 3、persist_mode 3）+ 3 个 STREAM.INFO 投影（compression 转义→s2、discard 大写→new、空 persist_mode 省略）；1 event 全部一致；WebSocket 122→123，lib 78 不变，总 Rust 563；证据在 `artifacts/verification/v0.519.0/`；生产实现 `js_validate_stream_create_config_fields`；未验证 subjects 缺失默认、重复/重叠 subject、其余字段类型、嵌套结构、非严格、STREAM.UPDATE、typed async-nats、file/cluster、多账户/tier、慢消费者等其余缺口。
S157 补齐 JetStream StreamConfig 标量字段类型解码：39 个 raw STREAM.CREATE 探针——3 成功/36 错误（description 1、int 5、int64 6、int32 3、uint64 4、time.Duration 4、bool 13）+ 3 个 STREAM.INFO 投影；1 event 全部一致；WebSocket 123→124，lib 78 不变，总 Rust 564；证据在 `artifacts/verification/v0.520.0/`；生产实现 `js_validate_stream_create_config_fields` 的 scalar_fields 表；未验证标量 array/object、其他数字形式、metadata/consumer_limits/嵌套结构、subjects 默认、枚举 null、duplicates/max_age 语义、UPDATE、typed async-nats、file/cluster、多账户/tier、慢消费者等其余缺口。
S158 补齐 JetStream StreamConfig 时间字段语义校验：17 个 raw STREAM.CREATE 探针——9 成功/8 错误（max_age 2、duplicate_window 4、subject_delete_marker_ttl 2）+ 9 个 STREAM.INFO 投影；1 event 全部一致；WebSocket 124→125，lib 78 不变，总 Rust 565；证据在 `artifacts/verification/v0.521.0/`；生产实现 js_parse_create 的 max_age/duplicate_window 语义校验与 subject_delete_marker_ttl as_i64 负值/联动归一化；未验证 pedantic=true 语义、max_duplicate_window 服务端限制、mirror/sources 默认、limits `<-1` pedantic、UPDATE、typed async-nats、file/cluster、多账户/tier、慢消费者等其余缺口。
S159 补齐 JetStream StreamConfig pedantic 模式语义校验：18 个 raw STREAM.CREATE 探针——9 成功/9 错误（limits < -1 pedantic 5、默认 duplicate window pedantic 1、标记 TTL pedantic 2、schedules pedantic 1）+ 9 个 STREAM.INFO 投影；1 event 全部一致；WebSocket 125→126，lib 78 不变，总 Rust 566；证据在 `artifacts/verification/v0.522.0/`；生产实现 js_parse_create 读取 pedantic、limits 归一化/10157、duplicate window 默认 pedantic 10157、marker/schedules pedantic 10052；未验证 max_duplicate_window 限制文案、mirror/sources 默认 duplicate window、mirror_direct pedantic、UPDATE、多错误顺序、typed async-nats、file/cluster、多账户/tier、慢消费者等其余缺口。
S160 补齐 JetStream StreamConfig metadata 与 consumer_limits 嵌套解码：24 个 raw STREAM.CREATE 探针——11 成功/13 错误（metadata 6、consumer_limits 对象 2、inactive_threshold 2、max_ack_pending 2、strict 嵌套未知键 1）+ 11 个 STREAM.INFO 投影；1 event 全部一致；WebSocket 126→127，lib 78 不变，总 Rust 567；证据在 `artifacts/verification/v0.523.0/`；生产实现 js_validate_stream_create_config_fields 与 js_stream_create_unknown_field 扩展；未验证其他嵌套结构（placement/mirror/sources/subject_transform/republish）、metadata Unicode/转义键与大小限制、consumer_limits 语义范围、非严格嵌套未知字段探针、UPDATE、typed async-nats、file/cluster、多账户/tier、慢消费者等其余缺口。
S161 补齐 JetStream Stream 默认 subjects 与校验：26 个 raw STREAM.CREATE 探针——7 成功/19 错误（invalid subject 7、精确重复 overlap 1、成对重叠 3、capture-all 2、保留命名空间 4、已有 stream 重叠 2）+ 7 个 STREAM.INFO 投影；1 event 全部一致；WebSocket 127→128，lib 78 不变，总 Rust 568；证据在 `artifacts/verification/v0.524.0/`；生产实现 js_parse_create 的 subjects 默认与校验、js_is_valid_subject/js_subjects_collide 等 token 级 helper、STREAM.CREATE handler 的已有 stream 10065 检查；未验证 subjects null 元素、`>`/`$SYS.>`/`$JS.>` 独立成功创建、subject_transform/republish/source、mirror/sources、stream name 限制、UPDATE、typed async-nats、file/cluster、多账户/tier、慢消费者等其余缺口。
S162 补齐 JetStream Stream name/description/metadata 长度与 replicas 校验：14 个 raw STREAM.CREATE 探针——5 成功/9 错误（name 路径分隔符 2、资产名 2、name 过长 1、description 过长 1、metadata 过长 1、replicas 2）+ 5 个 STREAM.INFO 投影；1 event 全部一致；WebSocket 128→129，lib 78 不变，总 Rust 569；证据在 `artifacts/verification/v0.525.0/`；生产实现 js_parse_create 新增 name 路径分隔符/资产名/255/description 4096/metadata 131072（含 _nats.req.level）/replicas >5/<0 检查；未验证 name 含 `.`/空白路由、metadata UTF-8 字节细节、请求自带 _nats.level/_nats.ver 删除探针、level 2/4 _nats.req.level 值、replicas 2–5 集群结果、subject_transform/republish/mirror/sources、UPDATE、typed async-nats、file/cluster、多账户/tier、慢消费者等其余缺口。
S163 补齐 JetStream Stream 版本元数据与所需 API level：12 个 raw STREAM.CREATE 全部成功（default→0、allow_msg_ttl→1、marker→1、counter→2、atomic→2、schedules→2、batched→4、ttl+atomic→2、atomic+batched→4、ttl+schedules→2、file+async persist→2、伪造 _nats.* 覆盖为 5/2.15.4/0）+ 12 个 STREAM.INFO 投影；1 event 全部一致；WebSocket 129→130，lib 78 不变，总 Rust 570；证据在 `artifacts/verification/v0.526.0/`；生产实现 js_required_api_level 扩展为 0/1/2/4 max 语义（结合 S162 的 _nats.level/_nats.ver 删除与 _nats.req.level 覆盖）；未验证 UPDATE metadata 语义、其他 API 响应、supportsRequiredApiLevel 离线/升级、mirror/sources、counter 非法组合、typed async-nats、cluster、多账户/tier、慢消费者等其余缺口。
S164 补齐 JetStream Stream 特性约束矩阵与检查顺序：21 个 raw STREAM.CREATE 探针——5 成功/16 错误（sealed 2、mirror_direct 1、rollup_deny_purge 1、counter 5、discard_new_per_subject 2、schedules 2、persist async 3）+ 5 个 STREAM.INFO 投影；1 event 全部一致；WebSocket 130→131，lib 78 不变，总 Rust 571；证据在 `artifacts/verification/v0.527.0/`；生产实现 js_parse_create 前置 sealed/mirror_direct、counter 前移 discard_new_per、schedules 前移 persist async；未验证真实 mirror 下 mirror_direct、counter 与 batched/discard_new_per 合法组合、marker/schedules 全组合、UPDATE 特性限制、typed async-nats、file/cluster、多账户/tier、慢消费者等其余缺口。
S165 补齐 JetStream StreamConfig placement 解码与 preferred 限制：20 个 raw STREAM.CREATE 探针——8 成功/12 错误（placement 非对象 4、cluster 1、preferred 1、tags 类型 1、tags 元素 2、strict 嵌套未知键 1、preferred 语义 2）+ 8 个 STREAM.INFO 投影；1 event 全部一致；WebSocket 131→132，lib 78 不变，总 Rust 572；证据在 `artifacts/verification/v0.528.0/`；生产实现 js_validate_stream_create_config_fields 的 placement 类型校验、js_stream_create_unknown_field 的 placement 嵌套未知键（并修复 consumer_limits 查找提前返回）、js_parse_create 末尾归一化（{}、空串、null、tags:null → 省略；tags:[] → {}；tags:[null] → [""]）与 preferred 500/10052；未验证集群调度、非严格嵌套未知键、大小写字段名、UPDATE、typed async-nats、file/cluster、多账户/tier、慢消费者等其余缺口。
S179 修复 Nats-Rollup: sub 的消费者 purge 语义：js_store_message rollup sub 分支改为 rollup_sub_purge=true，仅移除同 subject 旧消息（不再手工 js_terminate_pending_for_removed_message）；在插入新消息、limits、更新 last_seq/last_ts/first_seq/first_ts 与 dedup 后调用 js_purge_stream_consumers(stream, subject)（helper 以已含新消息的流状态计算 start/filtered_first，等价上游先 StoreMsg 后 processJetStreamMsgWithRollup(subject, rollupSub, keep=1) → purgeLocked → consumer.purge）；rollup all 保持既有 clear + js_purge_all_consumers（差分确认一致）；新增 websocket 官方差分 rollup_consumer_purge_semantics_match_reference_nats_server（S179，S179A pull：rollup sub 后 delivered 0/1、ack_floor 0/1、num_pending 1；拉取/ACK 后 1/2；S179B push：p1 1/1、rollup 后 p2 2/2、ack_floor 1/1、num_ack_pending 1；S179C rollup all：v3 后 0/2、pending 1；拉取/ACK 后 1/3），1 个 normalized event 与官方一致；WebSocket 145→146，总 Rust 587；参考差分 421/1067→422/1068（official async-nats 418→419 + raw3），179 场景/895 图，证据 artifacts/verification/v0.542.0/；未验证同 subject 多于两条/多 subject 交错/rollup 值变体再差分/rollup 与 limits 交互/filter 消费者 purge 分支/ack-none/workqueue/interest/headers_only/redelivery/ack_wait/NAK/rollup+TTL/SDM/STREAM.UPDATE 切换/file/集群/typed/多账户/慢消费者等。
S178 补齐删除标记的消费者语义：抽取 js_purge_stream_consumers(stream, purge_subject)（原 STREAM.PURGE 处理器内联 stream.purgeLocked -> consumer.purge 等价逻辑：filtered_first、do_purge/is_wider/start、next_seq/delivered_stream_seq/ack_floor_stream_seq 推进、pending 清理与 ack_last_active），STREAM.PURGE 处理器改为调用该 helper（行为不变）；js_expire_stream 插入 marker 后重算 first_seq/first_ts 并调用 js_purge_stream_consumers(stream, &removed.subject)，修复从未交付旧消息的 pull 消费者应为 delivered 0/1、ack_floor 0/1 的差异（原 0/0、0/0）；marker 仅在无同 subject 其他消息时创建；js_is_subject_delete_marker 已含 KV-Operation: PURGE；新增 websocket 官方差分 subject_delete_marker_consumers_and_repeated_subject_match_reference_nats_server（S178：S178A pull marker pending 与拉取/ACK 状态；S178B push 先 1/1 再 marker 2/2、ack_floor 1/1；S178C 同 subject m1(TTL 2s)/m2(TTL 4s) 仅最后到期生成 marker seq3 并最终删除；S178D KV-Operation: PURGE 到期无新 marker），1 个 normalized event 与官方一致；WebSocket 144→145，总 Rust 586；参考差分 420/1066→421/1067（official async-nats 417→418 + raw3），178 场景/890 图，证据 artifacts/verification/v0.541.0/；未验证带 filter 消费者 purge equal/subset/wider 分支、ack-none/workqueue/interest/headers_only、marker redelivery/ack_wait/NAK、多消费者混合、同 subject 同时到期、marker 到期时消费者、带消费者的 KV PURGE、普通用户 Nats-Rollup: sub 游标、STREAM.UPDATE 切换、file/集群/typed/多账户/慢消费者等。
S177 实现 JetStream StreamConfig subject_delete_marker_ttl 运行期删除标记：js_is_subject_delete_marker（Nats-Marker-Reason 非空或 KV-Operation: PURGE）；js_remove_header/js_set_header 复刻 removeHeaderIfPresent/genHeader；发布路径 TTL 钳制（匹配流、ttl>0、SDM 整秒数>0、max_msgs_per_subject != 1、ttl < 下限时把 Nats-TTL 改写为整数秒下限）；js_expire_stream 返回 marker subject 列表，到期升序移除并终止 pending，非 marker 且无同 subject 其他消息时以 next_seq 插入空 payload marker（Nats-Marker-Reason: MaxAge、Nats-TTL: {js_go_duration_string(SDM 秒数×1s)}、Nats-Rollup: sub）并更新 last_seq/last_ts；marker 之后到期仅删除；后台 tick、handle_js_api 扫描与 js_expire_for_subject 触发 js_push_new_messages；后台变更判定含 messages.len/last_seq/next_seq；新增 websocket 官方差分 subject_delete_marker_runtime_matches_reference_nats_server（S177，S177A TTL 钳制/marker 生成与到期删除、S177B max_age 到期生成 marker、S177C 不钳制），1 个 normalized event 与官方一致；WebSocket 143→144，总 Rust 585；参考差分 419/1065→420/1066（official async-nats 416→417 + raw3），177 场景/885 图，证据 artifacts/verification/v0.540.0/；未验证同 subject 多条分批到期/sdm.pending 去重/max_msgs_per_subject=1/marker sourced 完整路径/KV-Operation PURGE 探针/消费者 marker 交付/STREAM.UPDATE 切换/file/集群/typed/多账户/慢消费者等。
S176 实现 JetStream StreamConfig sealed 发布拒绝运行期并修正核心投递与 JetStream 处理的耦合：publish_client_message 的 stream_target 元组新增 sealed；流匹配后、JetStream 校验前调用一次 publish_with_responders 投递原消息（原 reply/headers/payload，allow_no_responders=false），成功路径移除第二次投递，使 sealed、limits/headers 拒绝、duplicate 的原消息都到达核心订阅；sealed 流在 counter/TTL/expected-sequence 校验前调用 js_send_publish_error(400, 10109, "invalid operation on sealed stream") 并返回（no_ack helper 静默）且不入库；新增 websocket 官方差分 sealed_stream_and_core_delivery_of_rejected_publishes_match_reference_nats_server（S176，S176A sealed 更新强制字段/发布错误且核心仍收到/INFO 保持/MSG.GET/DELETE/PURGE/解封；S176B duplicate 核心投递；S176C max_msg_size 拒绝核心投递），1 个 normalized event 与官方一致；WebSocket 142→143，总 Rust 584；参考差分 418/1064→419/1065（official async-nats 415→416 + raw3），176 场景/880 图，证据 artifacts/verification/v0.539.0/；未验证 sealed+no_ack、file/batch 优先级、sealed 消费者/DIRECT.GET/mirror/source/重启、queue/no_echo/权限交互、source/mirror 内部发布核心投递等。
S175 实现 JetStream StreamConfig no_ack 运行期发布响应抑制：publish_client_message 读取流 no_ack；js_send_publish_error 对流 no_ack=true 直接返回；expected last subject sequence 的 10071/10193 直发响应读取流 no_ack 跳过；publish_config 元组新增 no_ack，rejection 与 duplicate 响应分支加 !no_ack；成功 PubAck（含 counter val）入库后读取流 no_ack 跳过 publish_internal；入库/去重/限制判定、原消息核心投递（保留 reply）、消费者信号与 republish 不变；新增 websocket 官方差分 no_ack_stream_publish_responses_match_reference_nats_server（S175，S175A no_ack=true 成功/expected stream/expected last subject sequence/重复均 300ms 无响应且消息仍入库、核心投递保留 reply；S175B no_ack=false PubAck 与 400/10060 对照），1 个 normalized event 与官方一致；WebSocket 141→142，总 Rust 583；参考差分 417/1063→418/1064（official async-nats 414→415 + raw3），175 场景/875 图，证据 artifacts/verification/v0.538.0/；另修正 v0.537.0 验证文档参考差分测试数 289→288；未验证 STREAM.UPDATE 切换 no_ack、逐项 counters/TTL/size/limits 错误、atomic/fast batch 与 429 响应、no_ack + subjects >、file/集群/typed/多账户/慢消费者等。
S174 实现 JetStream StreamConfig republish 运行期重新发布：js_store_message 在输入 subject_transform 后的存储 subject 上按 republish src/dest 变换（非法发布 subject/保留目标抑制），存储前取同 subject 仍存在消息最大 seq 作为 Nats-Last-Sequence；js_republish_headers 保留原头并追加 Nats-Stream/Nats-Subject/Nats-Sequence/Nats-Time-Stamp/Nats-Last-Sequence，headers_only 追加 Nats-Msg-Size 且空 payload；js_internal_publish_client 伪内部 ClientShared 递归 publish_client_message（无 reply）完成核心投递与跨流捕获；新增 websocket 官方差分 republish_runtime_matches_reference_nats_server（A–H 8 组探针），1 个 normalized event 与官方一致；WebSocket 140→141，总 Rust 582；参考差分 416/1062→417/1063（official async-nats 413→414 + raw3），174 场景/870 图，证据 artifacts/verification/v0.537.0/；未验证 STREAM.UPDATE 切换/输入 transform 隐式 republish/其他映射函数运行期/同目标多流捕获/再入站头处理/file/集群/typed/多账户/慢消费者等。
S173 修复 JetStream 消费者 ack_policy=none 交付语义：pull ack-none `max_ack_pending` 0/缺省不再视为 0 名额（可用名额 usize::MAX），交付不写 pending、ack_floor 随交付推进、仍带 ACK reply；push ack-none 的 ack_floor 推进；新建 push consumer 在已有 deliver_subject 订阅兴趣时立即交付历史消息；`tests/jetstream.rs` KV ordered consumer ack_floor 断言更新为 2/5。新增 websocket 官方差分 `ack_none_pull_and_push_consumer_delivery_matches_reference_nats_server`：pull 两条交付/INFO/空拉取 404/追加交付与 push 先订阅后创建立即交付/INFO/追加交付；1 个 normalized event 与官方一致；WebSocket 139→140，总 Rust 581；参考差分 415/1061→416/1062（official async-nats 412→413 + raw3），173 场景/865 图，证据 `artifacts/verification/v0.536.0/`；未验证 ack-none 显式 max_ack_pending 配置、pull 等待模式与 ACK 控制帧、deliver_policy 其他取值、filter、ephemeral/queue、file、集群/mirror/source、typed、多账户/慢消费者等。
S172 实现 JetStream StreamConfig subject_transform 运行期输入变换：15 个变换用例（raw CREATE + 核心订阅 + request 发布/ACK + STREAM.MSG.GET + explicit ACK pull 交付）覆盖 wildcard/$N/partition(FNV-1a)/splitFromLeft/Right/sliceFromLeft/Right/left/right/split/fwc 尾/不匹配原样/字面量 dest；1 event 全部一致；lib 79、WebSocket 138→139、总 Rust 580；修复 splitFromRight/sliceFromRight 词首大小写位置；测试中发现 pull consumer ack_policy=none 且 max_ack_pending=0 时不交付（既有差异，本轮未修复）；republish 运行期未实现；证据在 `artifacts/verification/v0.535.0/native-windows/`。
S171 补齐 JetStream StreamConfig mirror 与 sources 跨流语义校验：5 个 setup 流 + 21 个 raw STREAM.CREATE 探针——7 成功/14 错误（mirror max_msg_size 10030、mirror_direct pedantic 10157×2、source max_msg_size 10046、external deliver 10024×2、api 含通配 500/10052、api 与 $JS.API 10021×2、deliver 与 streamSubs 10022、环检测 10052×3、source null 10141）+ 7 个 STREAM.INFO 投影；1 event 全部一致；WebSocket 137→138、lib 79 不变、总 Rust 579；证据在 `artifacts/verification/v0.534.0/native-windows/`。
S170 补齐 JetStream StreamConfig mirror 与 sources 语义校验：37 个 raw STREAM.CREATE 探针——8 成功/29 错误（mirror 互斥 6、consumer 4、filter+transforms 1、marker TTL 500/10052、transform 3、资产名 1；sources 重复 1、资产名 1、filter+transforms 1、filter/transform 3、overlap 1、consumer 5、schedules 1）+ 8 个 STREAM.INFO 投影（mirror/sources 内容与 duplicate_window 省略）；1 event 全部一致；WebSocket 136→137、lib 79 不变、总 Rust 578；证据在 `artifacts/verification/v0.533.0/native-windows/`。
S169 补齐 JetStream StreamConfig mirror 与 sources 嵌套解码：36 个 raw STREAM.CREATE 探针——13 成功/23 错误（mirror 顶层/name/opt_start_seq/opt_start_time（类型与 RFC3339）/subject_transforms/external/consumer、sources 顶层/元素/name/未知键/transform、嵌套 unknown；mirror+subjects 400/10034）+ 13 个 STREAM.INFO 投影；1 event 全部一致；WebSocket 135→136、lib 79 不变、总 Rust 577；证据在 `artifacts/verification/v0.532.0/native-windows/`。
S168 补齐 JetStream StreamConfig subject_transform 映射函数与 ValidateMapping 完整校验：26 个 raw STREAM.CREATE 探针——12 成功/14 错误（transform 未知函数 1、account-hash 函数 1、wildcard 索引越界 1、$2 索引越界 1、参数不足 1、参数过多 1、非法参数 1、after-> token 1、无通配符源 left 1、split 分隔符空格 1、partition 非法参数 1；republish 未知函数/索引越界/无通配符源 left 各 1，均 500/10052）+ 6 个 STREAM.INFO 投影（A/B/C/E/J/K）；1 event 全部一致；新增 lib 单测 `subject_transform_mapping_validation_matches_upstream_rules`；WebSocket 134→135、lib 78→79、总 Rust 576；证据在 `artifacts/verification/v0.531.0/native-windows/`。
S167 补齐 JetStream StreamConfig subject_transform 与 republish 语义校验：16 个 raw STREAM.CREATE 探针——5 成功/11 错误（transform 源非法 10155、目标非法 10156 mapping destination invalid transform、dest pwc/fwc 不匹配 3×10156 invalid subject；republish 空 src pedantic 10157、隐式 republish pedantic 10157、循环 500/10052、republish transform 非法 500/10052×3）+ 5 个 STREAM.INFO 投影（A–E，含空 src 归一化 `>`、隐式变换 src/dest 替换 `out.>`）；1 event 全部一致；WebSocket 133→134，lib 78 不变，总 Rust 574；证据在 `artifacts/verification/v0.530.0/native-windows/`。
S166 补齐 JetStream StreamConfig subject_transform 与 republish 嵌套解码：17 个 raw STREAM.CREATE 探针——6 成功/11 错误（transform 非对象 2、src/dest 类型 2、strict 未知键 1；republish 非对象 2、src/dest 类型 2、headers_only 类型 1、strict 未知键 1）+ 6 个 STREAM.INFO 投影；1 event 全部一致；WebSocket 132→133，lib 78 不变，总 Rust 573；证据在 `artifacts/verification/v0.529.0/`；生产实现 transform/republish 类型校验、strict 嵌套未知键、null 删除与缺失字段归一化；未实现/未验证 transform 映射语义、republish 空 src/pedantic/循环/NewSubjectTransform、缺失字段/非严格/大小写字段名投影细节、UPDATE、mirror/sources、typed async-nats、file/cluster、多账户/tier、慢消费者等其余缺口。
v0.517.1 测试稳定性补丁：S66 `connz_sort_subscriptions_detail_and_filters_match_reference_nats_server` 场景关闭 alice 前显式 `alice_main/_alice_extra/_alice_queue.unsubscribe().await` + `alice.flush().await`；避免 closed 记录 s66-alice `subscriptions` 偶发 3 与官方 0 差异（v0.517.0 main run 52817062835 失败、tag run 52817072294 成功）；生产代码、事件内容与计数（561/397/1043、154 场景/770 图）不变；S66 定向连续 5 次通过；证据 `artifacts/verification/v0.517.1/`。
S154 补齐 JetStream RFC3339 时间字段解码：S154 memory stream，34 个探针——28 CONSUMER.CREATE（21 错/7 成功，含 opt_start_time 解析错误 14、pause_until 解析错误 6、null+by_start_time 10094）+ 4 CONSUMER.PAUSE（3 错/1 成功）+ 2 STREAM.MSG.GET（2 错）；非法时间为解码阶段 400/10025 Go time.ParseError 完整文案（结构/范围/尾随）；合法小数秒、偏移、零时间接受；1 event 全部一致；WebSocket 120→121，lib 78 不变，总 Rust 561；证据在 `artifacts/verification/v0.517.0/`；生产实现 js_go_rfc3339_parse_error 接入 ConsumerConfig/PAUSE/MSG.GET；未验证 DIRECT.GET start_time、逗号小数、负偏移、闰秒、极端年份、多错误顺序、引号/反斜杠值、typed async-nats、update、file/集群、多账户/tier、慢消费者等其余缺口。
S153 补齐 JetStream 消费者配置字段类型解码：S153 memory stream，38 个 raw CREATE 错误类型探针全部 400/10025——时长 5、int 8、uint 3、bool 5、string 7、集合 8、time 2；文案匹配 Go UnmarshalTypeError（标量/元素/map 路径与数值原文）；1 event 全部一致；WebSocket 119→120，lib 78 不变，总 Rust 560；证据在 `artifacts/verification/v0.516.0/`；生产实现 `js_validate_consumer_config_types` RAW config 类型预校验；未验证 null 行为、非法时间字符串、uint64 全部边界、指数/1.0 浮点文案、多错误顺序、重复键、未知字段+类型优先级、大小写、非 ASCII、typed async-nats、DURABLE.CREATE、file/集群、多账户/tier、慢消费者等其余缺口。
S152 补齐 JetStream 消费者枚举与 action 原始 JSON 字节保真：S152 memory stream，28 个 raw CREATE 探针——6 成功/22 错误（action update 10149；action 转义/大写/尾随空格/number/null/bool/array/object 10 错；ack 6 错；replay 1；deliver 1；priority 3 错；转义合法写法被拒且文案保留原文）；1 event 全部一致；WebSocket 118→119，lib 78 不变，总 Rust 559；证据在 `artifacts/verification/v0.515.0/`；生产实现 `JsOrderedJsonObject` RAW 枚举校验与原始文案；未验证重复键、多错误优先级、其余枚举成功路径、非 ASCII、action update 成功、DURABLE.CREATE、typed async-nats、file/集群、多账户/tier、慢消费者等其余缺口。
S151 补齐 JetStream 消费者创建请求顶层解码与 stream_name 校验：S151 memory stream，strict 与 non-strict 各 30 个 raw CREATE 探针 + 4 个 INFO——strict 25 错/5 成功、non-strict 23 错/7 成功（10056 stream_name、10025 Go 顶层/字段类型/未知字段/action、带 offset 语法错误；非严格忽略未知字段且无 offset）；2 event 全部一致；WebSocket 116→118，lib 78 不变，总 Rust 558；证据在 `artifacts/verification/v0.514.0/`；生产实现 Go 风格顶层解码、strict 未知字段/offset、10056、config null 零值与 ack_policy 缺失默认 none；未验证嵌套未知字段、多错误优先级、重复键、连续 JSON、转义 action、DURABLE.CREATE/旧式/update、push/durable 零值、API level 412、typed async-nats、file/集群、多账户/tier、慢消费者等其余缺口。
S150 补齐 JetStream 消费者 UNPIN API 校验：S150 memory stream，raw create durable pull C1（explicit、prioritized、groups [g1]），17 个 raw UNPIN 探针——14 个错误（400/10025 Go JSON 文案、400/10162 组名、400/10160 组未配置、404/10014、404/10059）与 3 个成功（已配置、未知字段、大小写键）；1 event 全部一致；WebSocket 115→116，lib 78 不变，总 Rust 556；证据在 `artifacts/verification/v0.513.0/`；生产实现 `handle_js_api` 的 UNPIN 分支与 `js_parse_consumer_unpin_request`；未实现 pin 解除/advisory/signalNewMessages、overflow/pinned_client、严格 JSON、API level 412、domain API、typed async-nats、file/集群、多账户/tier、慢消费者等其余缺口。
S149 补齐 JetStream 消费者交付策略起始位置冲突：S149 memory stream，raw create——13 个错误（all/last/new 各带 seq/time、by_start_sequence 缺 seq/带 time、by_start_time 缺 time/带 seq、last_per_subject 带 seq/time/缺 filter，均 400/10094，其中 by_start_time+seq 文案为重复 `start start`）；4 个成功（all_ok、byseq_ok、bytime_ok、lastper_ok）；1 event 全部一致；WebSocket 114→115，lib 78 不变，总 Rust 555；证据在 `artifacts/verification/v0.512.0/`；生产修复 `js_select_starting_sequence` 的 by_start_time+opt_start_seq 文案；未验证 opt_start_seq=0/负数、空/非法时间、filter_subjects 数组下 last_per_subject、start 超范围、update、typed async-nats、file/集群、多账户/tier、慢消费者等其余缺口。 S148 补齐 JetStream 消费者 API action 语义：S148 memory stream，raw 序列——CREATE 缺失/同配置成功、CREATE 不同配置 10148、UPDATE 缺失 10149、UPDATE 已存在与缺省 action 更新 INFO max_deliver 4/5、action=bogus 10025；1 event 全部一致；WebSocket 113→114，lib 78 不变，总 Rust 554；证据在 `artifacts/verification/v0.511.0/`；生产实现 parse 的 action 枚举校验与 handler 的 update_action/10148/10149 分支；未验证显式空字符串/数字/null/带转义 action、copyConsumerMetadata、ephemeral/workqueue/集群。 S147 补齐 JetStream 消费者 ack_wait 负值校验：S147 memory stream，raw create——2 个错误（NEG ack_wait=-1 explicit、NEGNONE ack_wait=-5 none → 10183）；1 个成功（POS ack_wait=100000000）与 INFO ack_wait 投影；1 event 全部一致；WebSocket 112→113，lib 78 不变，总 Rust 553；证据在 `artifacts/verification/v0.510.0/`；生产实现 `js_parse_consumer_config_with_limits` 的 ack_wait_zero 仅缺失/0 与 ack_wait<0 → 10183；未验证负数与 BackOff/pedantic/flow_control 组合、极端 i64、null/字符串、update、typed async-nats、S146 其余 policy 值、S145 空 token/foo*bar、file/集群、多账户/tier、慢消费者等其余缺口。 S146 补齐 JetStream 消费者 deliver_policy/priority_policy 枚举解码：S146 memory stream，raw create——2 个错误（DELBAD deliver_policy=bogus→10025、PRIBAD priority_policy=bogus→10025）；1 个成功（DELUNDEF deliver_policy=undefined）与 INFO deliver_policy=all 投影；1 event 全部一致；WebSocket 111→112，lib 78 不变，总 Rust 552；证据在 `artifacts/verification/v0.509.0/`；生产实现 `js_parse_consumer_config_with_limits` 的 deliver 枚举/undefined 规范化与 priority 枚举检查；未验证数字/null/空字符串/带转义字符串解码文案、其余合法值、priority_groups 类型错误、undefined 更新路径、S145 空 token/foo*bar/数字 policy、file/集群、多账户/tier、慢消费者等其余缺口。 S145 补齐 JetStream 消费者 deliver 通配符与 ack/replay policy 枚举：S145 memory stream，raw create——4 个错误（DELSTAR s145.*/DELGT s145.>→10079、ACKBAD/REPLAYBAD bogus→10025）；1 个成功（DELOK deliver_subject="s145deliver"）与 INFO deliver_subject/ack_policy/replay_policy 投影；1 event 全部一致；WebSocket 110→111，lib 78 不变，总 Rust 551；证据在 `artifacts/verification/v0.508.0/`；生产实现 `js_parse_consumer_config_with_limits` 的 ack/replay 枚举与 deliver 通配符校验；未验证空 token subject、foo*bar 字面量、deliver_policy 枚举、数字/null/空字符串枚举、replay_policy=original、update、typed API、file/集群、多账户/tier、慢消费者等其余缺口。 S144 补齐 JetStream 新式 subject filter API 校验：S144 memory stream，raw create $JS.API.CONSUMER.CREATE.S144.<name>.<filter>——4 个错误（MISMATCH/MISSING→10131、MULTI/ONELIST→10137）；1 个成功（MATCHOK filter_subject="s144.>"）与 INFO filter_subject/filter_subjects 投影；1 event 全部一致；WebSocket 109→110，lib 78 不变，总 Rust 550；证据在 `artifacts/verification/v0.507.0/`；生产实现 `js_parse_consumer_config_with_limits` 的 subject_filter 10137/10131 分支；未验证空字符串与缺失区别、subject filter 通配组合、其他错误优先级、update、typed API、file/集群、多账户/tier、慢消费者等其余缺口。 S143 补齐 JetStream 消费者名称/描述长度与 durable 资产字符：S143 memory stream，raw create——2 个错误（DESCERR description 4097→10107、durable 256→10102）；2 个成功（description 4096、durable 255）与 INFO name_len/description_len 投影；1 event 全部一致；WebSocket 108→109，lib 77→78（新增 name/durable 资产双文案单测），总 Rust 549；证据在 `artifacts/verification/v0.506.0/`；生产实现 `js_parse_consumer_config_with_limits` 的 description >4096、name/durable 资产校验前移与 durable 长度 >255；未验证多字节 UTF-8/空 description/更新路径/ephemeral 名长度/API 路径 durable 专属文案/Direct 合法语义/Sourcing/file/集群/多账户/tier/慢消费者等其余缺口。 S142 补齐 JetStream 消费者采样频率与 Direct 模式校验：S142 memory stream，raw create——5 个采样错误（SALPHA abc→10095 invalid syntax、SPERCENT 10%%→parsing "10%"、SNEG -1→`<nil>`、SRANGE 超 i64→value out of range、SEMPTY %→parsing ""）、2 个 Direct 错误（SDIRECTP→10090、SDIRECTD→10091）；3 个采样成功（SALEP 10%/SALED 10/SALEO 100%）与 INFO sample_freq 投影；1 event 全部一致；WebSocket 107→108，lib 77 不变，总 Rust 547；证据在 `artifacts/verification/v0.505.0/`；生产实现 `js_parse_consumer_config_with_limits` 的 Direct 守卫与 sample_freq 校验（Go Atoi 文案）；合法 Direct 投递语义未实现；未验证前导 +/空白/多字节/恰好 i64/采样实际生效/update、合法 Direct、filter 与 stream 包含关系、no_responders、file/集群、多账户/tier、慢消费者等其余缺口。 S141 补齐 JetStream 消费者 filter 合法性与重叠、metadata 长度：S141 memory stream，raw create——7 个错误（BADSUBJ/BADLIST→500/10052 invalid subject；OVERLAP1/2/3/4→400/10138；BIGMETA 140000 字符→400/10135）；3 个成功（FILTER s141.>、MULTI s141.a/s141.b、META {"k":"v"}）；1 event 全部一致；WebSocket 106→107，lib 76→77（新增 10132 直接解析单测），总 Rust 546；证据在 `artifacts/verification/v0.504.0/`；生产实现 `js_parse_consumer_config_with_limits` 的 effective_filters 逐条 is_valid_subject、两两 filter_covers、metadata 长度（含静态键）、防御性 10132；未验证 filter 与 stream subjects 包含关系、no_responders、subject-filter 形态、带 filter 新式 subject、update、metadata 恰好 128KB 边界（候选静态键差异）、多账户/tier、集群消费者；未覆盖其余 JetStream 与 P0/Connz/TLS/JWT/operator/慢消费者缺口。 S140 补齐 JetStream 消费者 API 名称路由语义：S140 memory stream，raw request（subject 直接指定 CREATE 5 token 旧式 / CREATE 6 token 新式 / DURABLE.CREATE 7 token）——6 个错误（DMISS→10018、DMIS2→10017、NEWM→10017、LEG→10020、旧式 name=bad/name→10127、DURABLE bad/name→10127）；7 个成功与 INFO name/durable_name/deliver_subject/num_replicas（SUBJ/SUBJ2 payload name 被忽略、NDUR、D1、EPH、旧式 LEGOK payload name 生效、D2 payload name=IGNORED）；1 event 全部一致；WebSocket 105→106，总 Rust 544；证据在 `artifacts/verification/v0.503.0/`；生产实现 `JsConsumerLimitContext` 的 api 名称字段；handle_js_api durable 精确 7 token（否则静默）/CREATE 旧式与新式路由；parse 10017/10018/10020 与 subject 名称覆盖；路径分隔符 10127；名称资产（S139）沿用；10016 在 API 路径不可达；未验证带 filter 新式 subject、DURABLE.CREATE 少/多 token 时客户端 no_responders 503、durable_name 空字符串与缺失区别、name 与 durable_name 同时存在优先级、旧式 ephemeral 无 payload name 的随机名称、stream_name 不一致、Direct/Sourcing 名称升级、update 名称语义、durable-name 专属资产文案、多账户/tier、集群消费者；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发。S139 补齐 JetStream 消费者校验：S139 memory stream S139/S139C，raw create——12 个错误（PUSHWAIT 5→10080、PUSHNEG -1 pedantic→10157、bad*name/bad>name→500/10052、bad/name/bad\name→10127、DINVALID/DRES→10112、CYCLE1/CYCLE2→10081、REPOVER 2→10074、REPNEG -1→10133）；9 个成功（PUSHNEGN、PUSHZERO、PULLW 7、PULLWDEF 512、PULLWZERO 512、PULLWNEG 512、OKDEL、REPZERO、REPONE）与 CONSUMER.INFO 投影；1 event 全部一致；WebSocket 104→105，总 Rust 543；证据在 `artifacts/verification/v0.502.0/`；生产实现 `JsConsumerLimitContext.stream_subjects`、`js_is_valid_asset_name`，parse 校验名称资产 500/10052、num_replicas<0 10133、push deliver 非法/保留 10112、循环 10081、max_waiting!=0 10080；max_waiting push 仅移除 0、pull 负→0→512/0→512/显式保留；handle_js_api 10127 与单机 10074；旧单测更新（push 非零 max_waiting 400/10080；持久化测试交付主题 delivery.rate）；未验证 payload name/durable 与 subject 不一致语义（上游 10017/10018/10020）、durable-name 专属文案 API 路径、名称含空白/`.`、stream name 资产/路径 10128、max_waiting update、批量/并发 waiters 交互、max_waiting 与 heartbeat 组合、replicas 与 stream num_replicas 关系 10126/10134（单机不可达）、多账户/tier、集群消费者 replicas、interest/workqueue retention replicas 组合；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发。S138 补齐 JetStream 消费者 server/stream limits 默认与校验：S138 memory stream S138P/S138L，server limits max_request_batch=5/max_ack_pending=50，S138L consumer_limits max_ack_pending=7/inactive_threshold=2s；raw create——PD 成功且 INFO 50/5/512；PUSH 50 且 max_batch/max_waiting 省略；MAPOVER 51 → 10121 of 50；MAPEDGE 50；MBOVER 6 → 10125 of 5，MBEDGE 5；EXPSMALL 500000 → 10115，EXPMIN 1000000；PEDNOBATCH → 10157 must be set，PEDBATCH 2，PEDACK 10，ZEROACK 0→50；LD 7/2s/5/512；LEPH 7/2s；LMAPOVER 8 → 10121 of 7，LMAP60 60 → 10121 of 50；LITOVER 3s → 10153 of 2s，LITEDGE 2s；LPEDACK → 10157 must set；LPEDIT → 10157 must set；LPEDOK 7/2s；LZEROACK 0→7；1 event 全部一致；WebSocket 103→104，总 Rust 542；证据在 `artifacts/verification/v0.501.0/`；生产实现 `JsConsumerLimitContext`/`js_parse_consumer_config_with_limits`（handle_js_api 传入 server/stream limits），stream limits 默认与 pedantic、临时 5s 顺序、server 压小默认 1000、pull max_batch 默认、10115/10125/10121(server 先)/10153；ack none 的 0 max_ack_pending 移除并修正读取端默认；未验证更新路径 limits、account 级 max_ack_pending、server max_ack_pending>1000 边界、官方差分的 ack none 零省略、max_batch/max_bytes 超过 account 限制、default_max_consumers 与 limits 组合、stream 更新 consumer_limits 后既有消费者重算、临时消费者 stream 限制缺失时 5s、max_expires 为 0/负数、同时越界优先级、max_batch 负值、运行时 409 交互（S137）、server limits 为 0 时的 pedantic、多账户/tier；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发。S137 补齐 JetStream pull 请求 max_batch/max_expires/max_bytes 限制与 Go 时长文案：S137 memory stream，typed pull LALL/LB/LE/LE15/LE500/LE90/LE1MS/LE1500US/LBY/OK；LALL 5 个 409（batch=3 → `Exceeded MaxRequestBatch of 2`；batch 优先；expires=2s → `Exceeded MaxRequestExpires of 1s`；expires 优先于 bytes；max_bytes=1001 → `Exceeded MaxRequestMaxBytes of 1000`）；LB JSON `{"batch":3}` 与纯数字 `3`；LE/LE15/LE500/LE90/LE1MS/LE1500US → 1s/1.5s/500ms/1m30s/1ms/1.5ms；LBY 11 → of 10；全部 status=409、payload_len=0；LALL INFO 超限后 delivered 0/0、pending 2；OK 等值请求交付 m1/m2 并 ACK 后 delivered 2/2、floor 2/2；1 event 全部一致；WebSocket 102→103，总 Rust 541；证据在 `artifacts/verification/v0.500.0/`；生产修复 `js_go_duration_string` 对齐 Go `time.Duration.String()` 非负语义；仅 memory stream、单账户 $G、durable pull consumer（无过滤、explicit）对 max_batch/max_expires/max_bytes 的 409 文案、顺序、空 payload、等值边界与单次 no_wait 请求的简单 ACK 投影；未验证超限检查与 heartbeat/expires 超时、priority 组请求（min_pending/min_ack_pending/id/group）组合优先级、batch=0/负 batch/非 JSON 文本、batch 超过上限 1000 与 max_batch≥1000 组合、max_expires 配置小于 1ms 的创建报错、max_batch/max_bytes 超过 server/account 限制、push 上 MSG.NEXT 的 409（已由其他测试覆盖）、等待队列满、JSON 未知字段/类型错误、多消息批量大负载与 max_bytes 精确扣减、+NXT/多 waiter/队列组/priority 交互；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发。S136 补齐 JetStream 消费者配置越界字段的 pedantic 校验与归一化：S136 memory stream，raw create——MD `max_deliver=-2` pedantic→10157，非 pedantic 成功且 max_deliver=-1；MW push `max_waiting=-1` pedantic→10157，非 pedantic push 成功且 max_waiting 省略、MWP pull 非 pedantic 成功且 max_waiting=512；MAP `max_ack_pending=-2` pedantic→10157，非 pedantic 成功且 max_ack_pending=-1；MB/ME/MBY/HB/IT/PT 各 -1：pedantic→10157（`max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout must not be negative`），非 pedantic 成功且对应字段省略；ZERO 显式 0（六字段）创建成功且六字段省略；10 个 pedantic 错误与 11 个成功；1 event 全部一致；WebSocket 101→102，总 Rust 540；证据在 `artifacts/verification/v0.499.0/`；生产修复 `js_parse_consumer_config` 按上游顺序九字段校验/归一化与零值移除；仅 memory stream、raw 创建请求、durable push 与无过滤 pull、explicit 的九字段负数 pedantic/归一化与零值省略；未验证更新路径校验/归一化、临时消费者 inactive_threshold 负值归一化后的 5s 默认、stream/account/server limits 相关 pedantic（max_ack_pending/inactive_threshold/max_request_batch 未设置）、max_expires 非零但 <1ms、max_batch 超过 server 上限、max_bytes 上限、push 上显式正值 max_waiting 投影、max_ack_pending=0 与 ack none 组合、多字段同时越界错误优先级、字段类型错误/未知字段、并发创建/更新竞争；未覆盖 pull fetch 超 max_batch/max_expires/max_bytes 的 409、pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发。S135 补齐 JetStream pedantic 消费者配置的 backoff/AckWait 一致性校验：S135 memory stream，raw create/update——创建 PDN（explicit、backoff=[120ms,250ms]）pedantic ack_wait 缺省/200ms → 400/10157、ack_wait=120ms → 成功且 CONSUMER.INFO ack_wait=120ms/backoff 2 段；PD30（pedantic、ack_wait 缺省、backoff=[30s,60s]）→成功（默认 30s 匹配）；NPD（非 pedantic、ack_wait=30s、backoff=[120ms,250ms]）→成功且 ack_wait=120ms；更新 PDN：10157、pedantic 成功更新 backoff/ack_wait、无 backoff 清除且 ack_wait=400ms、非 pedantic 覆盖为 120ms；错误文案 `pedantic mode: first backoff value has to equal batch AckWait`；1 event 全部一致；WebSocket 100→101，总 Rust 539；证据在 `artifacts/verification/v0.498.0/`；生产修复 `js_parse_consumer_config` 的 pedantic first-backoff/AckWait 校验；仅 memory stream、raw 创建/更新请求、explicit、单主题 push consumer 的 pedantic backoff/AckWait 一致性校验与 ack_wait 投影；未验证其他 pedantic 错误（max_deliver<-1、max_waiting<0、max_ack_pending<-1、max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout 负数、stream limits 相关、flow_control 默认）、ack_wait 为负或 backoff[0]=0 的 pedantic 组合、backoff 首元素非整数/类型错误、负 backoff 与 pedantic 同时出现的错误优先级、更新时存在 pending 的调度变化、并发创建/更新竞争；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发。S134 补齐 JetStream backoff 与 max_deliver 耗尽、delayed NAK 的交互：S134 memory stream，EXH（explicit、backoff=[120ms,200ms]、max_deliver=3）→ delivery [1,2,3]、间隔 ≥100/≥180ms、600ms 无额外交付；NAKBK（explicit、backoff=[500ms,900ms]）count 1 后 `-NAK {"delay":100000000}` → count 2 约 100ms（≥70ms）、count 3 约 900ms（≥800ms，BackOff[1]）；ACK count 3 后 delivered 3/2（stream 2 为本 stream 第 2 条消息）、floor 3/2、num_pending/num_ack_pending/num_redelivered=0；1 event 全部一致；WebSocket 99→100，总 Rust 538；证据在 `artifacts/verification/v0.497.0/`；生产代码沿用 v0.496.0；仅 push consumer（memory、filter 单主题、explicit）的 backoff+max_deliver=3 耗尽停止与 -NAK delay 覆盖 backoff 后索引推进；未验证 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影（只断言不再投递）、term/WPI/ACK 与 backoff 交互、backoff[0]=0、pedantic、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S133 补齐 JetStream Pull consumer backoff 调度与更新配置校验：S133 memory stream，typed pull PBO（explicit、backoff=[120ms,250ms,400ms]、ack_wait 未设置）；CONSUMER.INFO ack_wait=120ms/backoff 3 段/max_deliver=-1；连续 fetch 5 次 → delivery [1,2,3,4,5]、间隔 ≥100/230/380/380ms；ACK 第 5 次后 delivered 1/5、floor 1/5、num_pending/num_ack_pending/num_redelivered=0；UPD 创建成功、更新 10116/10116/10184、有效 backoff 更新后 CONSUMER.INFO ack_wait=90ms/backoff 新值/max_deliver=3、无 backoff 更新后 backoff 缺失/ack_wait=30s；1 event 全部一致；WebSocket 98→99，总 Rust 537；证据在 `artifacts/verification/v0.496.0/`；生产修复 `js_apply_consumer_update` 复制/清除 backoff；仅 pull consumer（memory/无过滤/explicit）单消息串行 fetch 的 3 段 backoff 与末段封顶、第 5 次交付后 ACK；未验证并发 pull waiter/批量 fetch 与 backoff 组合、backoff 与 max_deliver 耗尽、delayed NAK/WPI 组合、backoff[0]=0、pedantic、更新时存在 pending 的调度变化、超过 3 段、file store/重启恢复；更新 backoff 复制/清除仅验证空闲消费者（无 pending）的配置投影；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S132 补齐 JetStream ConsumerConfig backoff 调度、AckWait 归一化与校验：S132 memory stream，先订阅 s132deliver 再创建 typed push BO（explicit、backoff=[120ms,350ms]、max_deliver=4、ack_wait 未设置）；CONSUMER.INFO ack_wait=120ms/backoff 原样/max_deliver 4；deliveries [1,2,3] 且间隔 ≥100ms/≥300ms；第三次 ACK 后 700ms 无额外交付；最终 delivered 1/3、floor 1/3、num_pending/num_ack_pending/num_redelivered=0；backoff=[-1]→10184、max_deliver=1+两个 backoff→10116、max_deliver=2+两个 backoff 成功、ack_wait=30s+backoff=[500ms,1s] 成功且 config ack_wait=500ms；1 event 全部一致；WebSocket 97→98，总 Rust 536；证据在 `artifacts/verification/v0.495.0/`；生产实现 backoff 调度与 push_bound 创建时绑定；仅 push consumer（memory/无过滤/explicit）2 段 backoff 调度、3 次交付后 ACK、AckWait 归一化与 10184/10116 校验；未验证 pull backoff、3 段以上/末段封顶、backoff 与 max_deliver 耗尽完整组合、delayed NAK/WPI 组合、backoff[0]=0、pedantic、更新配置 backoff 校验、file store/重启恢复；push_bound 修复仅验证先订阅再创建+ack_wait timer 路径；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S131 补齐 JetStream WorkQueue consumer 校验：S131/S131F memory WorkQueue stream 上原始 API 17 个创建/更新场景——NONEPUSH/ALLPUSH→10098、NONEMAX→10082、PULLNONE→10084、LAST/NEW/START→10101、BASE 成功、SECOND→10099、FILTERED→10100；FA/FB 成功、FOVER→10100、FUNFILTERED→10099、更新 FA 为 s131f.>→10100、无过滤→10099、s131f.c→成功；所有错误 code=400/err_code/description 与官方一致、成功无 error；1 event 全部一致；WebSocket 96→97，总 Rust 535；证据在 `artifacts/verification/v0.494.0/`；生产修复 `handle_js_api` 创建/更新块：push+ack none+max_ack_pending>0→10082、WorkQueue pull+none→10084、ack→10098、deliver→10101、创建/更新 10099/10100 及既有无过滤重叠；仅 WorkQueue stream（memory）、非 Direct/Sourcing、创建与更新校验 10082/10084/10098/10101/10099/10100；未验证 Direct/Sourcing consumer、sourcing consumers、max_consumers 限额、账户/流 consumer limits、rate limit 等其他通用校验、不同 action 组合、pedantic 交互、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/flow control 窗口/rate limit/sample/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S130 补齐 JetStream ack_policy=flow_control 窗口半满触发 FC 与响应头 AckAll：typed async-nats WINFC（ack_policy=FlowControl、flow_control=true、idle_heartbeat=1s、max_ack_pending=10）发布 6×450,000 字节消息；FC 请求出现在交付 3 条与 6 条后，响应头 3/3、6/6 → floor 3/6；deliveries=[1,2,3,4,5,6]、last_payload_len=450000；最终 delivered 6/6、floor 6/6、num_pending=0、num_ack_pending=0、num_redelivered=0；1 event 全部一致；WebSocket 95→96，总 Rust 534；证据在 `artifacts/verification/v0.493.0/`；仅 2MB 初始窗口、窗口半满一次 FC、AckAll 响应清 pending、窗口翻倍到 4MB 后继续交付、心跳尾批 FC；未验证 fcid 存在期间 fcsz 扩展、多次 FC 持续 ramp 到 32MB、批量预选精确窗口截断、交付顺序/停滞点精确时序；未覆盖 dsubj/ack reply 长度变化、最大消息、headers_only、rate limit/sample、file store、集群、pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S129 补齐 JetStream Interest retention 下双 flow_control 消费者的 FC AckAll 消息移除并修复空过滤兴趣语义：Interest stream S129 + CA/CB（ack_policy=FlowControl、flow_control=true、idle_heartbeat=1s、max_ack_pending=10、无过滤）发布 2 条小消息；CA 先以 FC 响应头 2/2 回复 → CA floor 2/2、CB 仍 pending → stream 保留 2/1/2；CB 以 2/2 回复 → CB floor 2/2、stream 0/3/2；最终两消费者 delivered 2/2、floor 2/2、num_pending=0、num_ack_pending=0、num_redelivered=0；1 event 全部一致；WebSocket 94→95，总 Rust 533；证据在 `artifacts/verification/v0.492.0/`；生产修复 `js_store_message` 的 `has_interest` 与 `js_remove_interest_message_if_acked` 改用 `js_subject_matches_filters`（空过滤=匹配全部）；仅两个无过滤 flow_control 消费者、Interest retention、memory、$G、2 条小消息、heartbeat=1s、max_ack_pending=10；未验证不同/重叠过滤、多主题、queue 订阅、>2 消费者、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/rate limit/动态更新与重载/删除 reset 定时器/fcsz 精细扩展/批量预选精确窗口截断/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S128 补齐 JetStream ack_policy=flow_control 在 WorkQueue retention 下的 FC AckAll 消息移除：WorkQueue stream S128 + WQFC（ack_policy=FlowControl、flow_control=true、idle_heartbeat=1s、max_ack_pending=2）发布 5 条小消息；FC 响应头 2/2、4/4、5/5 → floor 2/4/5；stream messages 3/1/0、first_seq 3/5/6、last_seq 5/5/5；最终消费者 delivered 5/5、floor 5/5、num_pending=0、num_ack_pending=0、num_redelivered=0；最终 stream 0/6/5；1 event 全部一致；WebSocket 93→94，总 Rust 532；证据在 `artifacts/verification/v0.491.0/`；生产代码沿用 v0.490.0；仅 WorkQueue retention、单消费者、memory、$G、小消息、max_ack_pending=2、heartbeat=1s 的 FC AckAll 消息移除；未验证 Interest retention、多消费者/多过滤、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/rate limit/动态更新与重载/删除 reset 定时器/fcsz 精细扩展/批量预选精确窗口截断/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S127 补齐 JetStream ack_policy=flow_control 的 EOS FlowControl 定时器：typed async-nats EOSFC（ack_policy=FlowControl、flow_control=true、idle_heartbeat=3s、max_ack_pending=10）发布 3 条小消息；deliveries=[1,2,3]、FC 在交付 3 条后出现、first FC 前心跳数 0；FC 响应头 3/3 → floor 3/3、delivered 3/3、num_pending=0、num_ack_pending=0、num_redelivered=0；ACK 后无新 FC、下一控制帧为 Idle Heartbeat；1 event 全部一致；WebSocket 92→93，总 Rust 531；证据在 `artifacts/verification/v0.490.0/`；仅 heartbeat>1s 时 1s EOS 定时器与单批发布的到期/发送/心跳重置；未验证连续延迟发布下 fct.Reset 间隔、fcsz 精细扩展/窗口半满+pending 组合、批量预选精确窗口截断、Interest/WorkQueue FC AckAll 消息移除、pause/inactive/missed heartbeat/重连/priority/rate limit/动态更新与重载/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S126 补齐 JetStream ack_policy=flow_control 的 FC 响应头 AckAll 与 pending/心跳触发 FC：typed async-nats ACKFC（ack_policy=FlowControl、flow_control=true、heartbeat=1s、max_ack_pending=2）发布 5 条小消息；客户端对每个 100 FlowControl Request 以已交付的 Nats-Last-Consumer/Nats-Last-Stream 头回复；deliveries=[1,2,3,4,5]，FC 请求出现在交付 2/4/5 条后，响应后 ack_floor 依次 2/4/5，最终 delivered 5/5、ack_floor 5/5、num_pending=0、num_ack_pending=0、num_redelivered=0；1 event 全部一致；WebSocket 91→92，总 Rust 530；证据在 `artifacts/verification/v0.489.0/`；仅 FC 响应头 AckAll+pending 达 maxp 触发+心跳触发 FC；未实现心跳>1s 的 1s EOS 定时器、fcsz 精细扩展/窗口半满+pending 组合、批量预选精确窗口截断；仅单消费者 memory/$G/小消息/Limits retention；Interest/WorkQueue FC AckAll 未验证；未覆盖 missed heartbeat/重连/pause/priority/rate limit/动态更新与重载/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S125 补齐 JetStream ack_policy=flow_control 配置、默认值与 ACK 主题抑制：typed async-nats 仅 deliver_subject+ack_policy=FlowControl 创建，CONSUMER.INFO 为 flow_control=true、idle_heartbeat=1s、max_ack_pending=1000、max_deliver=-1、ack_wait 未设置；原始 API 校验无 push→10218、pedantic+flow_control=false→10219、心跳 0/500ms/61s→10052(HTTP 500)、max_ack_pending=-1→10220、ack_wait=1s 与 backoff→10221、max_deliver=1→10222；pedantic 显式全量配置与 max_deliver=0 归一 -1 成功；ACK reply 9-token，发布 +ACK/空负载后 ack_floor 仍 0/0、num_ack_pending=2、300ms 无额外 delivery；1 event 全部一致；WebSocket 90→91，总 Rust 529；证据在 `artifacts/verification/v0.488.0/`；仅 flow_control 配置/校验/ACK 抑制/无重投递；FC 响应头 AckAll、pending 触发 FC、EOS/心跳触发 FC、工作队列保留语义未实现；pedantic 仅 flow_control；未覆盖 backoff 正常运行、动态更新/重载、删除 reset 定时器、多消费者、file store、集群/leaf/gateway/API 412/多账户/tier/mirror/source/并发。S124 补齐 JetStream flow control v2 空 domain 与错误 fcid 边界（生产代码沿用 S123）：js_ack_fc_v2=true、无 domain；P1 flow_control=true/idle_heartbeat=250ms/explicit，6×450,000 字节；FC 请求 reply 前缀 $JS.FC._.szMpdrwD.S124.P1/4 位 base62；ACK 为 v2 前缀 $JS ACK _ szMpdrwD S124 P1 1 1 1；交付 5 条后停滞，错误 fcid 响应 400ms 内仍 5 条，正确响应后 6 条交付（seq6/450000），ACK floor 6/6、num_pending=0、num_ack_pending=0；1 event 全部一致；WebSocket 89→90，总 Rust 528；证据在 `artifacts/verification/v0.487.0/`；仅空 domain+$G+flow_control=true/ack_policy=explicit；未覆盖其他账户哈希、v1 客户端收到 v2 FC、domain 切换/重载、ack_policy=flow_control、批量预选/多 FC/window ramp、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/并发。S123 补齐 JetStream flow control v2 subject（js_ack_fc_v2）：配置 flag+domain=s123-domain；P1 flow_control=true/idle_heartbeat=250ms/explicit，发布 4×450,000 字节；FC 请求 reply 前缀 $JS.FC.s123-domain.szMpdrwD.S123.P1/4 位 base62；第一条 delivery ACK 为 v2，前缀 $JS ACK s123-domain szMpdrwD S123 P1 1 1 1；响应 FC 后 4 条交付，ACK floor 4/4、num_pending=0、num_ack_pending=0；1 event 全部一致；WebSocket 88→89，总 Rust 527；证据在 `artifacts/verification/v0.486.0/`；仅 flag 开启 + domain 非空 + 账户 $G 的 FC v2/v2 ACK 组合；未覆盖空 domain、其他账户哈希、ack_policy=flow_control、FC ACK/EOS、批量预选多消息精确窗口截断/多 FC 并发/window ramp、v1/v2 混合、动态 flag 重载、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发。S122 补齐 JetStream push flow control 与配置校验：4 种非法配置错误（10108/10083/10089/10088）+ 合法 P1（flow_control=true、idle_heartbeat=250ms、explicit ACK）+ 7×450,000 字节消息；100 FlowControl Request payload 空、reply 前缀 $JS.FC.S122.P1/4 位 base62；交付 5 条后停滞，stalled heartbeat Last 5/5/前缀；响应 FC 后总计 7 条、seq7、ACK floor 7/7、num_pending=0、num_ack_pending=0；2 events 全部一致；WebSocket 87→88，总 Rust 526；证据在 `artifacts/verification/v0.485.0/`；仅 push flow_control=true + ack_policy=explicit 单窗口单 FC；未覆盖 ack_policy=flow_control、FC v2、ACK/EOS、批量预选精确 pmsg.size 截断/多 FC 并发/window ramp 到 32MB、配置校验其他组合、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发。S121 补齐 JetStream push consumer idle heartbeat：官方 async-nats 0.53.0 创建 S121 stream、订阅 s121deliver、push P1（filter s121.in、explicit ACK、idle_heartbeat=250ms）；首条心跳 status 100、payload 空、has_reply=false、Nats-Last-Consumer=0、Nats-Last-Stream=0；发布 one(seq1) 收到 delivery one/seq1，ACK 后 ack floor 1/1；下一次心跳 status 100、Last-Consumer=1、Last-Stream=1；1 event 全部一致；WebSocket 86→87，总 Rust 525；证据在 `artifacts/verification/v0.484.0/`；仅 push 基础 idle heartbeat；未实现 flow control（$JS.FC.*、Nats-Consumer-Stalled、FC 窗口/ACK、FC v2）、pull 更多交互、missed heartbeat、重连、暂停/priority/rate limit、多消息、删除/reset 定时器细节；仅单账户 memory 单 push；未覆盖 file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发。v0.483.1 仅测试稳定性：S120 初始消息发布间增加 100ms 间隔，消除 Windows 时间戳粒度导致的 by_start_time 抖动；S110 等待官方 JetStream publish ack 后再 delete seq2，消除发布/删除竞态；生产代码、事件与计数（524/362/1008）不变。v0.437.0新增 Connz RTT 1 个 websocket 集成（4 events：初始 connz、open sort=rtt slow/fast、open sort=cid fast/slow、closed sort=rtt 保留 RTT；原生 TCP fast/slow 客户端延迟 0/120ms 回应 PING）及 1 个 lib 单测 go_duration_formatting_matches_rtt_units；使用全新工作区干净 TEMP/TMP `F:\DSH-code\.tmp\native-s81-runtime` 全量通过。S73 新增 Connz TLS 元数据 1 个 websocket 集成（allow_non_tls、verify optional、handshake_first auto；官方 async-nats 普通 TLS alice、TLS-first bob、明文；3 events：auth=0 无 peer certs、auth=1 版本/套件/证书摘要一致且仅 TLS-first 标记 true、关闭记录无 peer certs）。S74 完成 Go RDN subject 对齐：verify_and_map 使用 complex 证书（九类标准 RDN、特殊字符/尾随空格、两个未知 OID）与 alice email SAN；2 events 中 Connz subject 含末尾未知字符串属性、TLS map authorized_user 仅标准 RDN，均与官方一致；新增 lib 单测断言 pkix.Name.String 与 ToRDNSequence().String 两种输出；WebSocket 39→40。S75 完成 fast-producer stall gate：max_pending=64MiB、write_deadline=60s、socket2 慢客户端停止读取、官方 async-nats 发送 880×64KiB；3 events 中 stalled_clients 与慢消费者 stalls 非零、pending 超 75%、slow_consumers=0 与官方一致；关闭慢消费者记录 stalls 非零；新增 lib 阈值单测；WebSocket 40→41。v0.440.1 仅将 S65/monitor 差分等待窗口 10s→30s，并改进 CI 失败注解提取；事件内容与生产代码不变。S76 完成 no_fast_producer_stall：配置 true 后同一慢消费者场景 3 events 中 stalled_clients 与慢消费者 stalls 保持零、pending 超 75%、slow_consumers=0、关闭记录无 stalls，与官方一致；新增 lib 配置解析单测；WebSocket 41→42。S77 完成 Stale Connection 统计：ping_interval=100ms、ping_max=2，失联原始 TCP 不回应 PING；2 events 中初始 stale 统计全 0，第三次到期后 stale_connections=1、stats.clients=1/其他 0、关闭记录 reason=Stale Connection，与官方一致；WebSocket 42→43，既有 governance keepalive 回归通过。S78 完成默认等待模式的队列组 stall：`preview_match` 纯预览、每 qsub group 一次随机起点、`QueueChoice` 复用；单成员队列组慢消费者 3 events 中 stalled_clients/stalls 非零、pending 超 75%、slow_consumers=0、关闭记录 stalls 非零，与官方一致；WebSocket 43→44，core_protocol 队列回归通过。S79 完成 Connz 认证元数据与 MQTT 过滤：`ConnzEntry.mqtt_client`（当前 None）、`connz_json` 解析 `mqtt_client` 并统一过滤开放/关闭记录、`auth=1` 默认 `$G` 开放连接输出 `name_tag="$G"`、`auth=0`/关闭记录省略、HTTP `/connz` 不解析 `filter_subject`；官方 async-nats 两用户订阅 9 events（open auth=1 的 name_tag 与省略字段、mqtt 非空/空、auth=0、acc=$G、user 过滤、filter_subject 被忽略、closed auth 省略 name_tag、closed mqtt 0 条）全部一致；WebSocket 44→45，相关 Connz 回归通过。S80 完成慢消费者通知与重试恢复日志：`ClientShared.slow_consumer_retrying`、`handle_write_timeout` 按 already_slow 打印 Detected/State 并处理 retry/close、`mark_slow_consumer` 打印 MaxPending、`write_loop` 完整批次后清除状态并打印 Recovered、预认证不计数不打印；官方/候选进程日志差分 3 events（varz、closed record、从 Slow Consumer 起归一化的 notices）全部一致；WriteDeadline Detected/State 与 Recovered 正文及状态由既有确定性 retry 单测断言；WebSocket 45→46，相关慢消费者回归通过。v0.446.1 仅将 S81 差分的 `/varz.cpu` 精确值比较改为 `cpu_is_number` 类型比较，生产代码与事件内容不变。S81 完成 /varz 静态构建元数据与默认子系统投影：`TARGET_NATS_GIT_COMMIT`/`TARGET_NATS_GO_VERSION`；varz_json 输出 git_commit/go、cluster/gateway/leaf/mqtt/jetstream 空对象、feature_flags 默认四项、key_algorithms=[ed25519]、system_account=$SYS、零值 disk_io_wait_stats；auth_timeout/tls_timeout/cpu 使用 json_number_like_go；官方最小配置 2 events（初始静态 18 项、官方 async-nats 连接后 connections=1 且静态字段保持）全部一致；WebSocket 46→47，lib/monitoring/varz 回归通过。S82 完成 /varz.config_digest：`ServerConfig.config_digest`、`load_config_file` 的 `conf::parse`、`append_go_canonical_json`/`go_json_escape`/`config_digest_for_value`（原始键大小写 BTreeMap 排序、Go HTML/控制字符转义、数值格式、末尾换行、SHA-256）；`varz_json` 输出真实 digest；官方进程配置（注释、大写 Host、server_name="s82-<&>"、write_deadline="10s"，端口由候选程序化/官方 -p/-m 覆盖）2 events（initial 与客户端连接后 digest 一致且 connections=1）通过；lib 单测断言官方已知 sha256:33fcc…、HTML 转义与浮点规范 JSON；lib 71→72、WebSocket 47→48。v0.448.1 仅将 allow_responses max_two 改为请求前订阅固定 inbox 并用 publish_with_reply，生产代码/事件数量不变。S83 完成 feature_flags 配置覆盖与 /varz 合并：`ServerConfig.feature_flags: HashMap<String,bool>`；apply_config_text 要求 feature_flags 为 Map 且值为 bool（go_config_type 错误类型名）、键小写化、未知键保存；varz_json 默认四项 + 只应用受支持覆盖、未知键忽略；官方进程配置覆盖四个已知 flag 与 unknown_flag=true，2 events（initial 与官方 async-nats 客户端连接后 flags 保持且未知键不出现）一致；lib 保持 72、WebSocket 48→49。S84 完成 feature_flags 启动日志 printFeatureFlags：main.rs feature_flag_log_lines 按默认四项分类（enabled/opt-out/opt-in/disabled）、键排序、Unsupported 排序、无受支持项 Configured=none，在 Server::start 后/ready 前以 [INF] 输出；官方与候选进程 stderr 截取三行正文的 1 个 normalized event 一致，并直接断言候选期望行；lib 保持 72、WebSocket 49→50。仍非官方filestore/JWT/operator/多账户/TLSMap 高级选项/auth callout/proxy_required/MQTT/leaf、PROXY protocol 与其他 listener 的 TLS-first fallback、allow_responses 与 queue-qualified 仅普通客户端投递路径（无 `loadMsgDenyFilter`/mperms 缓存优化）、TLS cipher_suites 仅 9 个 AEAD/ECDSA/TCP 客户端官方差分，Go CBC/insecure 实际协商不支持，无 curve_preferences/OCSP/动态 reload、bcrypt 仅 users/simple/token（无 cluster/gateway/route/leaf 密码/明文密码警告/动态 reload）、WebSocket advertise 仅配置/启动校验/varz 与单机 INFO 行为（无集群/route/leaf ws_connect_urls 传播、host 0.0.0.0 接口 IP 枚举、异步 INFO 更新）、connz pending_bytes 由 S68 补齐、rtt 由 S72 补齐（sort=rtt 真实值降序）、sort=last/idle/start 未单独差分、详情顺序为候选插入顺序、acc 仅当前单账户；S79 已补齐默认 `$G` 开放连接 name_tag 与 mqtt_client 过滤空结果、HTTP filter_subject 忽略，但非默认账户 name_tag/account、真实 MQTT、Go filter_subject、jwt/issuer_key/tags 非空与关闭记录持久化仍未实现；S73 TLS 元数据仅 rustls TLS1.2/1.3 与 9 个受限套件；S74 已对齐字符串 RDN 的两种 Go 表示，但非字符串未知 OID、TLS map LDAP DN Equal/重排/DC 后缀及 WSS 复杂 subject 未差分；WebSocket TLS 字段未单独差分且 tls_first=false；S75/S76 已实现默认 CLIENT plain psub stall gate 与 no_fast_producer_stall 丢弃，但S78 已补齐默认等待的队列组 stall（官方仅单成员差分），仍无内部 JS/system/route/leaf/gateway 丢弃与多成员并发竞态差分，差分只比较零/非零与阈值；S77 stale 统计仅 CLIENT keepalive 路径，routes/gateways/leafs 固定 0，无 Go API/events 统计；write_timeout 已实现 CLIENT default/close/retry 与最多 1024 条消息批次（S70 时无 route/leaf/gateway 默认 retry、isSlowConsumer 恢复日志（S80 已补齐）、TLS 握手超时短路、account slow stats/stall gate、其他 listener 写超时；S71 增加 /varz.slow_consumer_stats，clients 独立计数、routes/gateways/leafs 固定 0），不宣称1.0。CI windows-latest、线程2、原生fmt/clippy/build/Rust全量并上传证据；v0.435.1 仅扩大 allow_responses 差分等待窗口，无生产代码变化。历史仅供追溯。

## 1. Rust 原生测试（主要测试代码）

`cargo test --all-targets --locked` 运行全部 Rust 测试，v0.131.0 共 **193 通过**：

| Rust 测试目标 | 数量 | 覆盖 |
|---|---:|---|
| 库单元 `src/server.rs` | 35 | 协议选项/解析、sublist、NKey、JetStream 记录大小/状态、consumer配置归一化等 |
| `tests/core_protocol.rs` | 15 | Core NATS 客户端协议、subject/queue、headers 等 |
| `tests/governance.rs` | 8 | 连接限制、ping/pong、认证/权限制约 |
| `tests/authorization.rs` | 6 | user/pass、权限、no_auth_user 等 |
| `tests/tls.rs` | 3 | TLS/mTLS 子集 |
| `tests/websocket.rs`（v0.412.0 起，v0.414.0/v0.415.0/v0.416.0/v0.417.0/v0.418.0/v0.419.0/v0.420.0/v0.421.0/v0.422.0/v0.423.0/v0.424.0/v0.425.0/v0.426.0/v0.427.0/v0.428.0/v0.429.0/v0.430.0/v0.431.0/v0.432.0/v0.433.0/v0.434.0/v0.435.0/v0.436.0/v0.437.0/v0.438.0/v0.439.0/v0.440.0/v0.441.0/v0.442.0/v0.443.0/v0.444.0/v0.445.0/v0.446.0/v0.446.1/v0.447.0/v0.448.0/v0.448.1/v0.449.0/v0.450.0/v0.451.0/v0.452.0/v0.453.0/v0.454.0/v0.455.0/v0.456.0/v0.457.0/v0.458.0/v0.459.0/v0.460.0/v0.461.0/v0.462.0/v0.463.0/v0.464.0/v0.465.0/v0.466.0/v0.467.0/v0.467.1/v0.468.0/v0.469.0/v0.470.0/v0.471.0/v0.471.1/v0.472.0/v0.473.0/v0.474.0/v0.475.0/v0.476.0/v0.477.0/v0.478.0/v0.479.0/v0.480.0/v0.481.0/v0.482.0/v0.483.0/v0.484.0/v0.485.0/v0.486.0/v0.487.0/v0.488.0/v0.489.0/v0.490.0/v0.491.0/v0.492.0/v0.493.0/v0.494.0/v0.495.0/v0.496.0/v0.497.0/v0.498.0/v0.499.0/v0.500.0/v0.501.0/v0.502.0/v0.503.0 扩展） | 133 | 官方 async-nats ws/wss、专属 websocket.tls/INFO TLS 字段/WS host-port、TLS verify_and_map 证书 SAN 用户映射、verify optional、pinned_certs SPKI 固定、allow_non_tls 明文/TLS 共用 TCP、handshake_first auto/fallback 与首包等待、TLS min_version 下限、bcrypt users/simple password/token、WebSocket advertise 启动校验/varz、关闭连接环形缓冲/connz state、connz sort/subs=detail/user/acc、TLS cipher_suites 配置与协商、max_pending/slow consumer、write_deadline/Slow Consumer (Write Deadline)、write_timeout default/close/retry、slow_consumer_stats 分类型统计、Connz RTT/sort=rtt、Connz TLS 元数据（S73）、Go RDN subject（S74）、fast producer stall gate（S75）、no_fast_producer_stall（S76）、Stale Connection 统计（S77）、queue-group stall planning（S78）、Connz auth name_tag/mqtt_client filter（S79）、slow-consumer notices/recovery logs（S80）、static varz metadata/subsystems（S81）、config digest（S82）、feature_flags config merge（S83）、feature flags startup log（S84）、/varz.jetstream projection（S85）、JetStream config enablement/store_dir（S86）、JetStream runtime config fields（S87）、JetStream limits and batch fields（S88）、JetStream varz stats with stream/API（S89）、S65 closed-client timing stabilization（v0.454.1/v0.458.1 半关闭排空）、File storage stats split（S90）、/jsz config max and limits（S91）、JetStream max consumers enforcement（S92）、JetStream max message/header size limits（S93）、JetStream request-info header stripping（S94）、JetStream expected stream/last sequence headers（S95）、JetStream expected last msg id and no-reply subject sequence（S96）、JetStream expected subject sequence override（S97）、JetStream status header normalization（S98）、JetStream rollup header case normalization（S99）、JetStream reserved header value parsing（S100）、JetStream message counter（S101）、JetStream message TTL（S102）、JetStream STREAM.MSG.DELETE request/error semantics（S103）、JetStream STREAM.MSG.GET request validation/no_hdr/start_time（S104）、JetStream STREAM.PURGE request validation/zero normalization（S105）、JetStream STREAM.NAMES/LIST strict paging and subject filter（S106）、JetStream CONSUMER.NAMES/LIST strict paging and parse order（S107）、JetStream empty-request validation（S108）、JetStream DIRECT.GET request validation/no_hdr（S109）、JetStream STREAM.INFO subjects_filter paging and deleted_details（S110）、JetStream DIRECT.GET batch and EOB（S111）、JetStream DIRECT.GET start_time（S112）、JetStream DIRECT.GET multi_last（S113）、JetStream CONSUMER.PAUSE API/info（S114）、JetStream CONSUMER.PAUSE delivery suppression/resume（S115）、JetStream domain API routing/StreamInfo domain（S116）、JetStream ACCOUNT.INFO domain projection（S117）、JetStream ACK v2 subject format/parser（S118）、JetStream CONSUMER.RESET delivery-state reset（S119）、JetStream CONSUMER.RESET boundary validation and push reset（S120）、JetStream push idle heartbeat（S121）、JetStream push flow control and config validation（S122）、JetStream flow control v2 subject（S123）、JetStream flow control v2 empty domain/wrong fcid（S124）、ack_policy=flow_control 配置/校验/ACK 主题抑制（S125）、ack_policy=flow_control FC 响应头 AckAll 与 pending/心跳触发 FC（S126）、ack_policy=flow_control EOS FlowControl 定时器（S127）、ack_policy=flow_control WorkQueue retention 下的 FC AckAll 消息移除（S128）、Interest retention 下双 flow_control 消费者的 FC AckAll 消息移除（S129）、ack_policy=flow_control 窗口半满触发 FC 与响应头 AckAll（S130）、WorkQueue consumer 校验（ack/deliver 策略与唯一性，S131）、ConsumerConfig backoff 调度/AckWait 归一化/校验（S132）、Pull consumer backoff 调度与更新配置（S133）、backoff 与 max_deliver 耗尽/delayed NAK（S134）、pedantic backoff/AckWait 校验（S135）、消费者配置越界字段 pedantic/归一化（S136）、pull 请求限制与 Go 时长文案（S137）、消费者 server/stream limits（S138）、消费者校验 push max_waiting/交付主题/名称/replicas（S139）、消费者 API 名称路由语义（S140）、消费者 filter 合法性与重叠及 metadata 长度（S141）、消费者采样频率与 Direct 模式校验（S142）、消费者名称/描述长度与 durable 资产字符（S143）、新式 subject filter API 校验（S144）、deliver 通配符与 ack/replay policy 枚举（S145）、deliver_policy/priority_policy 枚举解码（S146）、消费者 ack_wait 负值校验（S147）、消费者 API action 语义（S148）、消费者交付策略起始位置冲突（S149）、消费者 UNPIN API 校验（S150）、消费者创建请求顶层解码与 stream_name 校验（S151）、消费者枚举与 action 原始 JSON 字节保真（S152）、消费者配置字段类型解码（S153）、消费者与相关 API 的 RFC3339 时间字段解码（S154）、STREAM.CREATE 请求顶层解码与 name 校验（S155）、StreamConfig 集合与枚举字段解码（S156）、StreamConfig 标量字段类型解码（S157）、StreamConfig 时间字段语义校验（S158）、StreamConfig pedantic 模式语义校验（S159）、StreamConfig metadata 与 consumer_limits 嵌套解码（S160）、Stream subjects 默认与校验（S161）、Stream name/description/metadata 长度与 replicas 校验（S162）、Stream 版本元数据与所需 API level 归一化（S163）、Stream 特性约束矩阵与检查顺序（S164）、StreamConfig placement 解码与 preferred 限制（S165）、StreamConfig subject_transform 与 republish 嵌套解码（S166）、allow_responses 动态回复权限、queue-qualified subscribe 权限与投递期队列 deny、与官方 nats-server 进程参考差分、原始握手/掩码/分片/控制帧、Origin 校验/自定义响应头、WS 认证覆盖/cookie/auth_timeout、permessage-deflate、ping_interval/varz/connz、allowed_connection_types |
| `tests/nkey_auth.rs`（v0.413.0） | 4 | 官方 async-nats with_nkey、no_auth_user NKey、负向签名、与官方 nats-server 进程 9 events 参考差分 |
| `tests/jetstream.rs` | 20 | stream/consumer 内存 JetStream API、KV、TTL、direct get 等 |
| `tests/monitoring.rs` | 17 | `/healthz` `/varz` `/connz` `/accountz` `/subsz` `/jsz` 及 S42/S43/S44 动态 consumer_detail |
| `tests/reference_differential.rs` | 88 | **Rust 外部参考差分（2 raw Rust + 86官方 async-nats 客户端；v0.131.0）** |

S42–S44 的 Rust 测试直接在进程内启动 `TestServer`，用 Rust 原始 TCP 客户端/HTTP 请求验证状态机与监控投影；这些不是 Python 脚本。

## 2. Rust 外部参考差分 harness（v0.41.0 新增）

文件：[tests/reference_differential.rs](../tests/reference_differential.rs)。截至 v0.42.0 含两个测试函数。完全用 Rust（`std::process`、`std::net::TcpStream`、`serde_json`）实现，无 Python/nats-py 依赖。测试函数 `s44_nak_redelivery_reference_differential_in_rust`：

1. 从环境变量读取：
   - `NATS_RS_REFERENCE_BIN`：官方 nats-server v2.15.4 Linux amd64 二进制；
   - `NATS_RS_CANDIDATE_BIN`：候选 Rust release 二进制。
2. 普通 `cargo test` 未设置环境变量时打印 `skip Rust reference differential ...` 并正常返回（默认 cargo test 将这一条件测试计为1通过；真实执行在 clean-test 第77步）。
3. 分配4个不同 loopback 端口；用 `std::process::Command` 启动参考与候选进程：`-a 127.0.0.1 -p <client> -m <monitor> -n rustdiff --jetstream --store_dir <temp>/...`，各自在临时目录运行，用 `ChildGuard` 保证退出时 kill/wait。
4. 用 Rust `RawClient`（`BufReader<TcpStream>`）发原始 NATS：
   - API JSON request/reply：STREAM.CREATE.ORDERS、两次普通 PUB、CONSUMER.CREATE.ORDERS.C1；
   - pull `$JS.API.CONSUMER.MSG.NEXT.ORDERS.C1 {"batch":1}` → 收 MSG/reply payload；
   - `PUB $JS.ACK... 4\r\n-NAK\r\n`；再次 pull 重投；空 ACK；
   - 下一新消息 pull/ACK；断开；
   - HTTP 监控用 Rust 原生 `GET /jsz?consumers=1` / `&config=1` / `streams=1&consumers=1&config=1`，自行解析 HTTP chunked（Go `net/http` 对参考响应使用 chunked）。
5. 归一化仅：`server_id/now`、machine `config.max_memory/max_storage`（占位）、`store_dir`、RFC3339 时间戳；递归处理 JSON。
6. 断言候选与参考10个规范化事件逐对象完全相等，并显式断言 S44 关键状态：
   - 重投后 delivered `2/1`、num_redelivered1、num_ack_pending1、num_pending1；
   - ACK重投后 ack_floor `2/1`、num_redelivered0、num_ack_pending0、num_pending1；
   - 第二条ACK后 delivered `3/2`、ack_floor `3/2`、num_pending0；
   - 全事件 `api:{total:2,errors:0,level:5}`。
7. 成功输出 `S44 rust reference differential: PASS (10 normalized events)`。


### v0.42.0 新增：S43 consumer_detail Rust参考差分（12事件）

`tests/reference_differential.rs` 的 `s43_consumer_detail_reference_differential_in_rust` 复用上面 RawClient/HTTP/normalize/ChildGuard：

- 参考/候选 server名 `rustdiff43`，临时 store；STREAM.CREATE ORDERS + 两条消息hello/world!! + durable explicit pull consumer C1；
- HTTP事件：创建后 `/jsz?consumers=1`、`&config=1`、`streams=1&consumers=1`、`acc=$G&consumers=1`、`consumers=1&offset=0&limit=1`（5）；pull hello未ACK后1；ACK首条后 consumer_no-cfg/config 2；pull world!!后1；ACK第二条后默认/streams+consumers+config 2；断开后1，共12；
- Rust直接断言创建后delivered0/0、num_pending2、无config；config=1 metadata仅`_nats.req.level`；交付delivered1/1 ackpending1 pending1；ACKfloor1/1 ackpending0 pending1；第二交付delivered2/2 ackpending1 pending0；第二ACK floor2/2；全事件API total2/errors0；
- 候选与参考12个归一化事件逐项相等，成功输出 `S43 rust reference differential: PASS (12 normalized events)`。

### 在 clean-test 中运行

`scripts/clean-test.sh` v0.41.0 扩为 **77步**：第77步设置上述两个环境变量并运行：

```bash
NATS_RS_REFERENCE_BIN="$REFERENCE_BIN" NATS_RS_CANDIDATE_BIN="$CANDIDATE_BIN" \
  cargo test --test reference_differential --locked -- --nocapture \
  2>&1 | tee "$ARTIFACT_DIR/110-rust-reference-differential.log"
```

`checks.rust_reference_differential_s44: pass`（events10）与 `checks.rust_reference_differential_s43: pass`（events12）写入 summary；第77步实际运行两个测试（日志110）；该步失败（cargo test 非0）使 clean-test 失败（`set -euo pipefail`）。

手动运行（WSL，已构建 release 与已下载参考二进制）：

```bash
cd /mnt/f/DSH-code/nats-rs
export PATH="$HOME/.cargo/bin:$PATH"
export NATS_RS_REFERENCE_BIN=/path/to/nats-server-v2.15.4-linux-amd64/nats-server
export NATS_RS_CANDIDATE_BIN=$PWD/target/release/nats-rs
cargo test --test reference_differential --locked -- --nocapture
```

## 3. 旧 Python 辅助校验脚本（尚未全量迁移）

v0.31–v0.41 积累的 `tests/differential/*.py` 与 `tests/interop/*.py`（nats-py 2.17.0 / Python HTTP）仍由 clean-test 调用，属于**历史辅助校验**，尚未全部改写为 Rust。v0.41.0 是迁移第一步覆盖 S44 NAK 重投10事件；v0.42.0 增至 S43 consumer_detail 12事件 + S44 10事件；Rust 原生进程内测试已经覆盖 S01–S44 核心状态机。不能把“Rust测试代码”误述为“仓库已无 Python”；迁移剩余项是后续目标。

- Rust native tests：主测试代码，全部业务实现回归通过 `cargo test --all-targets --locked`；
- Rust external reference differential：S43/S44已实跑（22 normalized events）；
- Python legacy：仅作为跨语言第二校验/大量历史差分互操作，不是候选服务实现的一部分，也不替代 Rust测试；
- clean-test 额外使用 PowerShell/Kiri 或 WSL 工具、Python解释器仅用于 legacy 校验和报告；用户允许 Kiri **或者** WSL 测试。v0.41.0 clean run如果 Kiri镜像拉取网络超时按 v0.40 的超时跳过规则如实标记 `skipped`，WSL 77步通过。

## 4. v0.52.0 实测

- Rust 总 **116通过**（**33**单元+15+8+6+3+17+**20**+**14** Rust reference differential）；
- `NATS_RS_REFERENCE_BIN`/`NATS_RS_CANDIDATE_BIN` 设置后 Rust外部差分 **13测试共127 normalized events PASS**（raw S43/S44 22 + 官方async-nats S40 9+S41 18+S42 16+S43 12+S44 10+S45 8+S46 6+S47 7+S48 8+S49 6+S50 5=105）；详见 [nats-rs-client-testing.md](nats-rs-client-testing.md)；
- 未设置时该条件测试正常 skip 返回，不伪造参考运行；
- 既有 S44 Python差分/interop仍保留并回归；不将旧脚本数量误算为 Rust测试数量。

## 5. v0.131.0 实测

- Rust 总 **201通过**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分109（2 raw Rust + 107官方 async-nats 客户端 S40–S146）；
- 参考差分 **88测试 / 451 normalized events PASS**（raw 22 + official 429）；其中 v0.131.0 新增 S125多filter数组更新官方验证，3 events；其余 S40–S124 最终全量回归通过（一次S57 flake单独及重跑PASS）；
- `scripts/clean-rust-test.sh` 在全新 mktemp 工作根/CARGO_HOME/target 中运行 fmt、clippy `-D warnings`、全部 Rust 测试、版本/文档检查、release 构建、官方参考差分；官方参考二进制从缓存的官方 `nats:2.15.4` Kiri 镜像提取并记录 SHA-256/version；
- 历史 Python/nats-py 辅助套件在当前 Rust-only 干净验证中未计为通过；详见 [verification.md](verification.md) 与 [nats-rs-client-testing.md](nats-rs-client-testing.md)。

## 6. v0.162.0 实测

- Rust 总 **217通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分112（2 raw Rust + 110官方 async-nats 客户端 harness，S40–S149）。
- 参考差分 **112测试 / 487 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 110测试/465事件；S41本身18事件，其余每个场景按摘要）。v0.162.0 新增 S147/S148/S149 各1事件，覆盖 reservation 等待中 NAK/ACK 及高序号预留重投优先；实际修复见 [nats-rs-client-testing.md](nats-rs-client-testing.md)。
- `scripts/clean-rust-test.sh` 在全新 `mktemp` 工作根/CARGO_HOME/target 中执行 fmt、clippy `-D warnings`、全部 Rust 测试、版本/文档检查、release 构建、官方参考差分；官方参考二进制固定 sha256，并记录版本/哈希。
- 历史 Python/nats-py 辅助套件未在当前 Rust-only 干净验证中计为通过；仅单节点内存子集，1.0仍未达到。

## 7. v0.163.0 实测

- Rust 总 **218通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分113（2 raw Rust + 111官方 async-nats 客户端 harness，S40–S150）。
- 参考差分 **113测试 / 488 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 111测试/466事件）。v0.163.0 新增 S150（1 normalized event）：rate_limit1000bps下NAK(a)的已选重投在等待约320ms期间ACK原始dseq1后仍到期投递dseq2；参考/候选最终delivered2/1、ack_floor1/1、ackpending0、redelivered0、pending0。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.163.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 73. v0.241.0 实测

- Rust总 **298通过、0失败**（reference differential193）；参考差分 **193测试 / 568 normalized events**（raw Rust2/22 + official async-nats191/S40–S230）。
- S230（1 normalized event）修复active ephemeral push consumer被inactive维护误删：官方typed+HTTP `/jsz` File ORDERS named ephemeral push EP1 threshold1000ms订阅并收消息ACK，空闲1600ms参考cons1/EP1存在/push_bound=true/ackpending0，候选修复前cons0/consumer-missing。修复：push deliver_subject有客户端interest即跳过inactive删除；无interest仍按阈值，pull仍应用pending AckWait宽限。
- **未达1.0**：无interest push到期删除、queue/group、durable push阈值、default5s、restarttimer/重绑/jitter未验证；自定义JSON/无fsync/完整File业务/复制集群仍P0。fmt/clippy/全量/干净WSL通过，证据`artifacts/verification/v0.241.0/`。

## 72. v0.240.0 实测

- Rust总 **297通过、0失败**（reference differential192）；参考差分 **192测试 / 567 normalized events**（raw Rust2/22 + official async-nats190/S40–S229）。
- S229（1 normalized event）修复恢复后的File ephemeral pull consumer忽略pending AckWait而过早inactive删除：官方typed+HTTP `/jsz` File ORDERS E3 ack_wait500ms/inactive_threshold1000ms fetch不ACK→restart，重启后1250ms参考1候选修复前0修复后1；2950ms双方0，再次重启不复现。pull inactive删除现要求inactive阈值已到且全部pending满足ack_wait+effective_threshold，push不应用pending宽限。
- **未达1.0**：未模拟上游pull dthresh随机100–1000ms抖动，仅宽裕时点/单pending；多pending/backoff/exhausted/重投timestamp/heartbeat/live activity/default5s未覆盖；自定义JSON/无fsync/完整File业务/复制集群仍P0。fmt/clippy/全量/干净WSL通过，证据`artifacts/verification/v0.240.0/`。

## 71. v0.239.0 实测

- Rust总 **296通过、0失败**（reference differential191）；参考差分 **191测试 / 566 normalized events**（raw Rust2/22 + official async-nats189/S40–S228）。
- S228（1 normalized event）修复inactive consumer删除未持久化：js_expire_inactive_consumers返回bool，维护tick按expired||inactive_removed调用persist_file_streams。official typed+HTTP /jsz验证E2(inactive1s)首次重启恢复、空闲3000ms consumers0、二次重启E2不存在；修复前二次重启复活。等待放宽到3s避免上游inactive timer抖动。
- **未达1.0**：仅显式1s阈值named ephemeral pull；默认5s、匿名命名、ephemeral push、activity/计时重置、精确timer/jitter未验证；自定义JSON无fsync、waiting/heartbeat/rate、完整File与复制集群仍为P0。fmt/clippy/全量/干净WSL通过，证据`artifacts/verification/v0.239.0/`。

## 70. v0.238.0 实测

- Rust总 **295通过、0失败**（reference differential190）；参考差分 **190测试 / 565 normalized events**（raw Rust2/22 + official async-nats188/S40–S227）。
- S227（1 normalized event）修复File consumer快照覆盖：移除load/persist durable过滤，保存全部consumer config/state/pending；official typed named ephemeral pull E1（durable_name None、inactive30s）stop/restart恢复并ACK到floor1/1/pending0；修复前候选consumer-missing。S219/S220回归通过。
- **未达1.0**：仅named ephemeral pull显式阈值；默认inactive、重启后过期计时、匿名命名、ephemeral push重绑、二次重启未验证；自定义JSON无fsync、waiting/heartbeat/rate、完整File与复制集群仍为P0。fmt/clippy/全量/干净WSL通过，证据`artifacts/verification/v0.238.0/`。

## 69. v0.237.0 实测

- Rust总 **294通过、0失败**（reference differential189）；参考差分 **189测试 / 564 normalized events**（raw Rust2/22 + official async-nats187/S40–S226）。
- S226（1 normalized event）修复File后台max_age：维护循环每tick调用js_expire_streams_background并持久化发生过期的File快照。official typed+HTTP /jsz验证等待1400ms且不调用JetStream API后stream messages0/bytes0/first_seq2/last_seq1、consumer floor1/1/ackpending0/pending0/redelivered0；修复前仍1/54/1与0/0/1。S224/S225回归通过。
- **未达1.0**：仅单消息+单pending后台到期；多消息部分过期、组合限制、到期后立即重启、内存stream后台TTL专项、精确timer相位未验证；自定义JSON无fsync、ephemeral/waiting/rate、完整File与复制集群仍为P0。fmt/clippy/全量/干净WSL通过，证据`artifacts/verification/v0.237.0/`。

## 68. v0.236.0 实测

- Rust总 **293通过、0失败**（reference differential188）；参考差分 **188测试 / 563 normalized events**（raw Rust2/22 + official async-nats186/S40–S225）。
- S225（1 normalized event）无src改动：File max_age2000ms、durable pull C5交付ttl-pending不ACK，stop/restart后state恢复；原始max_age到期后stream清空messages0/bytes0/first_seq2/last_seq1，consumer ack_floor1/1/ackpending0/pending0/redelivered0。
- **未达1.0**：多pending/部分过期、后台timer不调API、max_age与max_msgs/max_bytes/rollup/schedules组合、到期后再次重启未验证；自定义JSON无fsync、ephemeral/waiting/rate、完整File与复制集群仍为P0。fmt/clippy/全量/干净WSL通过，证据`artifacts/verification/v0.236.0/`。

## 67. v0.235.0 实测

- Rust总 **292通过、0失败**（reference differential187）；参考差分 **187测试 / 562 normalized events**（raw Rust2/22 + official async-nats185/S40–S224）。
- S224（1 normalized event）修复File消息恢复时间：新增js_rfc3339_to_instant按original time/age恢复published_at，max_age从原发布时刻继续；official typed File ORDERS max_age3000ms在stop/restart后按原始时刻到期，messages0/bytes0/first_seq2/last_seq1，S223 dedup回归通过。
- **未达1.0**：仅单消息max_age到期；多消息部分过期/批量淘汰、恢复时已过期清理、TTL与consumer pending/rollup/schedules、精确timer相位未验证；S223窗口到期/删除/purge重建边界未验证；自定义JSON无fsync、ephemeral/waiting/rate、完整File与复制集群仍为P0。fmt/clippy/全量/干净WSL通过，证据`artifacts/verification/v0.235.0/`。

## 66. v0.234.0 实测

- Rust总 **291通过、0失败**（reference differential186）；参考差分 **186测试 / 561 normalized events**（raw Rust2/22 + official async-nats184/S40–S223）。
- S223（1 normalized event）修复File storage dedup恢复：新增load后js_rebuild_file_dedup，从存活消息raw headers Nats-Msg-Id与RFC3339时间按duplicate_window重建，保留age使过期窗口从原消息时间继续。official typed验证重启后same ID→原seq1/duplicate=true不存second，新ID→seq2，messages1→2/bytes91→182/last1→2。
- **未达1.0**：窗口到期/ID重用、删除/purge重建、同ID覆盖、max_msgs/rollup组合未验证；ephemeral/timer/waiting/heartbeat/rate、完整File、async flush、复制集群仍为P0；自定义JSON无fsync。fmt/clippy/全量/干净WSL通过，证据`artifacts/verification/v0.234.0/`。

## 65. v0.233.0 实测

- Rust总 **290通过、0失败**（reference differential185）；参考差分 **185测试 / 560 normalized events**（raw Rust2/22 + official async-nats183/S40–S222）。
- S222（1 normalized event）为无src改动的官方typed证据：File durable pull C4（ack_wait2000ms）fetch不ACK后停止重启，重启fetch等待到期重投one，message.info().delivered=2，delivered2/1、num_redelivered1；最终ACK floor2/1/pending0。
- **未达1.0**：仅单个pending的ack_wait跨重启；多次NAK/max_deliver、多pending交错、downtime>ack_wait、重投后再次重启、push timer、ephemeral、dedup、waiting/heartbeat、rate未验证/实现；精确墙钟舍入未对齐；自定义JSON/无fsync/非上游格式、完整File与复制集群仍为P0。fmt/clippy/全量/干净WSL通过，证据`artifacts/verification/v0.233.0/`。

## 64. v0.232.0 实测

- Rust总 **289通过、0失败**（reference differential184）；参考差分 **184测试 / 559 normalized events**（raw Rust2/22 + official async-nats182/S40–S221）。
- S221（1 normalized event）为无src改动的官方typed证据：File durable pull C3（ack_wait30s）对one发送delayed NAK2s，停止重启后按持久化redeliver_at到期重投，message.info().delivered=2，delivered3/2、num_redelivered1；最终ACK floor3/2/pending0。
- **未达1.0**：验证仅delayed NAK；普通ack_wait跨重启相位、多次NAK/max_deliver、push timer、ephemeral、dedup、waiting/heartbeat、rate reservation仍未独立验证/实现；自定义JSON/无fsync/非上游格式、完整File与复制集群仍为P0。fmt/clippy/全量/干净WSL通过，证据`artifacts/verification/v0.232.0/`。

## 63. v0.231.0 实测

- Rust总 **288通过、0失败**（reference differential183）；参考差分 **183测试 / 558 normalized events**（raw Rust2/22 + official async-nats181/S40–S220）。
- S220（1 normalized event）实现File storage durable push consumer恢复：durable快照包含push config/state/pending；load时push_bound=false，live订阅deliver_subject触发重新绑定。official typed验证C2重启恢复delivered2/2、floor1/1、ackpending1，重新订阅后收到新three，ACK three与原pending two后floor3/3/pending0在第二次重启仍保持。
- **未达1.0**：ephemeral consumer、dedup、waiting/heartbeat、ack_wait/redelivery timer、rate reservation未恢复；重启后ack_wait重投相位未独立验证；自定义JSON/无fsync/非上游filestore格式；完整File语义与复制集群仍是P0。fmt/clippy/全量/干净WSL通过，证据`artifacts/verification/v0.231.0/`。

## 62. v0.230.0 实测

- Rust总 **287通过、0失败**（reference differential182）；参考差分 **182测试 / 557 normalized events**（raw Rust2/22 + official async-nats180/S40–S219）。
- S219（1 normalized event）实现File storage durable pull consumer状态持久化：仅durable pull的config/filter/next_seq/skip/delivered/ack_floor/pending与绝对投递时间保存于自定义JSON版本1快照；`$JS.ACK.*`后也persist。official typed验证C1停止重启恢复delivered2/2、floor1/1、ackpending1、pending1；ACK后floor3/3、pending0在第二次停止重启后保持。
- **未达1.0**：ephemeral/push consumer、dedup、waiting/heartbeat、定时器、rate reservation未恢复；自定义JSON/无fsync/非上游filestore格式；重启后ack_wait重投相位未独立验证；完整File语义与复制集群仍是P0。fmt/clippy/全量/干净WSL通过，证据`artifacts/verification/v0.230.0/`。

## 61. v0.229.0 实测

- Rust总 **286通过、0失败**（reference differential181）；参考差分 **181测试 / 556 normalized events**（raw Rust2/22 + official async-nats179/S40–S218）。
- S218（1 normalized event）修复File storage记录计费：`js_file_record_size`按上游`fileStoreMsgSizeRaw`计入file record framing，`js_storage_record_size`按storage分派至`js_state`、max_bytes old驱逐、discard=new预检和`/jsz` total bytes。official typed验证File FIT max_bytes51接受51B记录/state.bytes51，File SMALL max_bytes49拒绝50B记录code503/10077，重启后bytes51保持。
- **未达1.0**：自定义JSON快照/无fsync/不持久化consumers/pending/dedup/定时状态、完整File业务语义、复制集群仍是P0；fmt/clippy/全量/干净WSL通过，证据`artifacts/verification/v0.229.0/`。

## 60. v0.228.0 实测

- Rust总 **285通过、0失败**（reference differential180）；参考差分 **180测试 / 555 normalized events**（raw Rust2/22 + official async-nats178/S40–S217）。
- S217（1 normalized event）是首个真实File持久化增量：official typed File ORDERS publish后stop/restart，参考/候选恢复config/messages/seq/raw payload；候选保存自定义版本1 JSON快照 `<store_dir>/jetstream/nats-rs-state-v1.json`，仅File streams，API/publish后原子tmp+rename，启动accept前加载。
- **不是File parity**：非上游filestore格式、无fsync/崩溃保证、consumers/pending/dedup不持久化、File state.bytes参考51/候选37未对齐并在测试中排除、async flush/File完整业务语义未实现。fmt/clippy/全量/干净WSL通过，证据`artifacts/verification/v0.228.0/`；**1.0未达到**。

## 59. v0.215.0 实测

- Rust 总 **272通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分167（2 raw Rust + 165官方 async-nats 客户端 harness，S40–S204）。
- 参考差分 **167测试 / 542 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 165测试/520事件）。v0.215.0 新增S204（1 normalized event）：create memory ORDERS allow_message_counter=true/discard=New被拒为JetStream code500/ErrorCode(10052) counter stream cannot use discard new且无残留stream；随后合法counter create discard Old成功；真实修复CREATE四条counter互斥，仅discard=new官方验证。真实File storage仍是首要P0。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.215.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 58. v0.214.0 实测

- Rust 总 **271通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分166（2 raw Rust + 164官方 async-nats 客户端 harness，S40–S203）。
- 参考差分 **166测试 / 541 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 164测试/519事件）。v0.214.0 新增S203（1 normalized event）：typed update同时设allow_message_schedules=true、discard=New被拒为JetStream code500/ErrorCode(10052) message scheduling cannot use discard new，typed info保持Old/schedules=false/rollup=false/deny_purge=false；现有v0.213.0校验一致，本轮无src改动。真实File storage仍为P0差距。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.214.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 57. v0.213.0 实测

- Rust 总 **270通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分165（2 raw Rust + 163官方 async-nats 客户端 harness，S40–S202）。
- 参考差分 **165测试 / 540 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 163测试/518事件）。v0.213.0 新增S202（1 normalized event）：普通memory stream typed update启用allow_message_schedules后，update响应与get_stream均规范化为schedules=true/allow_rollup=true/deny_purge=false；真实修复UPDATE与CREATE同样规范化，并拒绝有效discard=new（UPDATE错误分支未单独验证）。File storage仍被候选显式拒绝，File+async+allow_atomic上游目标错误目前不匹配，属已确认P0差距。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.213.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 56. v0.212.0 实测

- Rust 总 **269通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分164（2 raw Rust + 162官方 async-nats 客户端 harness，S40–S201）。
- 参考差分 **164测试 / 539 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 162测试/517事件）。v0.212.0 新增S201（1 normalized event）：create memory ORDERS discard=New/discard_new_per_subject=true/max_msgs_per_subject=-1被拒为JetStream code500/ErrorCode(10052) discard new per subject requires max msgs per subject > 0且无残留stream；随后合法max=1 create成功typed配置New/true/1；现有v0.202.0 create校验一致，本轮无src改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.212.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 55. v0.211.0 实测

- Rust 总 **268通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分163（2 raw Rust + 161官方 async-nats 客户端 harness，S40–S200）。
- 参考差分 **163测试 / 538 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 161测试/516事件）。v0.211.0 新增S200（1 normalized event）：create memory ORDERS persist_mode=Some(Async)被拒为JetStream code500/ErrorCode(10052) async persist mode is only supported on file storage且无残留stream；随后默认memory create成功，persist_mode=None；现有v0.210.0 create校验一致，本轮无src改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.211.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 54. v0.210.0 实测

- Rust 总 **267通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分162（2 raw Rust + 160官方 async-nats 客户端 harness，S40–S199）。
- 参考差分 **162测试 / 537 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 160测试/515事件）。v0.210.0 新增S199（1 normalized event）：memory stream typed update persist_mode=Some(Async)被拒为JetStream code500/ErrorCode(10052) async persist mode is only supported on file storage，typed info仍None；真实修复create/update async兼容性与UPDATE persist_mode不可更改，当前仅file storage错误分支有官方差分。File storage仍非真实持久化。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.210.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 53. v0.209.0 实测

- Rust 总 **266通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分161（2 raw Rust + 159官方 async-nats 客户端 harness，S40–S198）。
- 参考差分 **161测试 / 536 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 159测试/514事件）。v0.209.0 新增S198（1 normalized event）：counter-enabled stream typed update设allow_message_counter=false被拒为JetStream code500/ErrorCode(10052) stream configuration update can not change message counter setting，typed info仍true；现有v0.206.0实现一致，本轮无src改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.209.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 52. v0.208.0 实测

- Rust 总 **265通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分160（2 raw Rust + 158官方 async-nats 客户端 harness，S40–S197）。
- 参考差分 **160测试 / 535 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 158测试/513事件）。v0.208.0 新增S197（1 normalized event）：create allow_message_schedules=true/discard New被拒为JetStream code500/ErrorCode(10052) message scheduling cannot use discard new且无残留stream；随后合法create discard Old成功并规范化schedules=true/rollup=true/deny_purge=false；现有v0.207.0实现两端一致，本轮无src改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.208.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 51. v0.207.0 实测

- Rust 总 **264通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分159（2 raw Rust + 157官方 async-nats 客户端 harness，S40–S196）。
- 参考差分 **159测试 / 534 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 157测试/512事件）。v0.207.0 新增S196（1 normalized event）：create allow_message_schedules=true规范化为schedules=true/allow_rollup=true/deny_purge=false；typed update设false被拒为JetStream code500/ErrorCode(10052) message schedules can not be disabled并保持三flags；真实修复create规范化与update不可禁用。实际调度业务未完成。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.207.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 50. v0.206.0 实测

- Rust 总 **263通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分158（2 raw Rust + 156官方 async-nats 客户端 harness，S40–S195）。
- 参考差分 **158测试 / 533 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 156测试/511事件）。v0.206.0 新增S195（1 normalized event）：普通stream typed update allow_message_counter false→true被拒为JetStream code500/ErrorCode(10052) stream configuration update can not change message counter setting，typed info仍false；真实修复不可更改。仅false→true官方验证，true→false分支未单独验证；真实counter语义未完成。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.206.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 49. v0.205.0 实测

- Rust 总 **262通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分157（2 raw Rust + 155官方 async-nats 客户端 harness，S40–S194）。
- 参考差分 **157测试 / 532 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 155测试/510事件）。v0.205.0 新增S194（1 normalized event）：allow_message_ttl=true stream typed update设false被拒为JetStream code500/ErrorCode(10052) message TTL status can not be disabled，typed info仍true；真实修复允许TTL的单向不可逆约束。官方dev-dependency启用server_2_11/server_2_12特性访问typed字段，现有测试全量回归兼容。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.205.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 48. v0.204.0 实测

- Rust 总 **261通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分156（2 raw Rust + 154官方 async-nats 客户端 harness，S40–S193）。
- 参考差分 **156测试 / 531 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 154测试/509事件）。v0.204.0 新增S193（1 normalized event）：discard=New/max_msgs_per_subject=-1/flag=true被拒为JetStream code500/ErrorCode(10052) discard new per subject requires max msgs per subject > 0，typed info保持Old/false/-1；现有v0.202.0校验已一致，本轮无src改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.204.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 47. v0.203.0 实测

- Rust 总 **260通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分155（2 raw Rust + 153官方 async-nats 客户端 harness，S40–S192）。
- 参考差分 **155测试 / 530 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 153测试/508事件）。v0.203.0 新增S192（1 normalized event）：create memory ORDERS discard_new_per_subject=true而discard=Old/max_msgs_per_subject=-1被拒为JetStream code500/ErrorCode(10052) discard new per subject requires discard new policy to be set且无残留stream；随后合法create discard=New/max_msgs_per_subject=1/flag=true成功，typed配置为New/true/1；真实修复js_parse_create。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.203.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 46. v0.202.0 实测

- Rust 总 **259通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分154（2 raw Rust + 152官方 async-nats 客户端 harness，S40–S191）。
- 参考差分 **154测试 / 529 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 152测试/507事件）。v0.202.0 新增S191（1 normalized event）：discard=Old/max_msgs_per_subject=-1时update设discard_new_per_subject=true被拒为JetStream code500/ErrorCode(10052) discard new per subject requires discard new policy to be set，typed info保持Old/false/-1；真实修复非法组合校验。max_msgs_per_subject<=0分支已实现未单独验证；CREATE同名校验未实现。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.202.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 45. v0.201.0 实测

- Rust 总 **258通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分153（2 raw Rust + 151官方 async-nats 客户端 harness，S40–S190）。
- 参考差分 **153测试 / 528 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 151测试/506事件）。v0.201.0 新增S190（1 normalized event）：typed update从Limits retention到WorkQueue被拒为JetStream code500/ErrorCode(10052) stream configuration update can not change retention policy to/from workqueue，typed info仍Limits；真实修复retention不可入/出WorkQueue。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.201.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 44. v0.200.0 实测

- Rust 总 **257通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分152（2 raw Rust + 150官方 async-nats 客户端 harness，S40–S189）。
- 参考差分 **152测试 / 527 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 150测试/505事件）。v0.200.0 新增S189（1 normalized event）：typed update把memory改为file被拒为JetStream code500/ErrorCode(10052) stream configuration update can not change storage type，typed info仍Memory；真实修复storage类型不可变。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.200.0/`。
- 仍为单节点内存子集，**0.200.0不是1.0**；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 43. v0.199.0 实测

- Rust 总 **256通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分151（2 raw Rust + 149官方 async-nats 客户端 harness，S40–S188）。
- 参考差分 **151测试 / 526 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 149测试/504事件）。v0.199.0 新增S188（1 normalized event）：取消deny_delete/deny_purge分别被拒为JetStream code500/ErrorCode(10052) stream configuration update can not cancel deny message deletes/deny purge；最终两flags保持true；真实修复update不可取消。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.199.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 42. v0.198.0 实测

- Rust 总 **255通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分150（2 raw Rust + 148官方 async-nats 客户端 harness，S40–S187）。
- 参考差分 **150测试 / 525 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 148测试/503事件）。v0.198.0 新增S187（1 normalized event）：update sealed=true后typed配置强制deny_delete/deny_purge=true、allow_rollup=false、discard=New、max_age=0；update sealed=false被拒为JetStream code500/ErrorCode(10052) stream configuration update can not unseal a sealed stream；真实修复解封拒绝与sealed配置规范化。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.198.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 41. v0.197.0 实测

- Rust 总 **254通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分149（2 raw Rust + 147官方 async-nats 客户端 harness，S40–S186）。
- 参考差分 **149测试 / 524 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 147测试/502事件）。v0.197.0 新增S186（1 normalized event）：封存后delete_message(1)被拒为JetStream code400/ErrorCode(10109) invalid operation on sealed stream，a1保持messages1/bytes26/first_seq1/last_seq1，API total3/errors1；真实修复sealed优先级。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.197.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 40. v0.196.0 实测

- Rust 总 **253通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分148（2 raw Rust + 146官方 async-nats 客户端 harness，S40–S185）。
- 参考差分 **148测试 / 523 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 146测试/501事件）。v0.196.0 新增S185（1 normalized event）：直接create sealed=true被拒为500/10052 stream configuration for create can not be sealed；创建后update sealed=true再purge被拒为400/10109 invalid operation on sealed stream；stream保持空、API total4/errors2；真实修复两处校验。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.196.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 39. v0.195.0 实测

- Rust 总 **252通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分147（2 raw Rust + 145官方 async-nats 客户端 harness，S40–S184）。
- 参考差分 **147测试 / 522 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 145测试/500事件）。v0.195.0 新增S184（1 normalized event）：deny_delete=true时delete_message(1)被拒为JetStream code500/ErrorCode(10057) message delete not permitted，a1保持messages1/bytes26/first_seq1/last_seq1，API errors1；真实修复handler前置拒绝。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.195.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 38. v0.194.0 实测

- Rust 总 **251通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分146（2 raw Rust + 144官方 async-nats 客户端 harness，S40–S183）。
- 参考差分 **146测试 / 521 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 144测试/499事件）。v0.194.0 新增S183（1 normalized event）：deny_purge=true时stream.purge()被拒为JetStream code500/ErrorCode(10110) stream purge not permitted，a1保持messages1/bytes26/first_seq1/last_seq1，API errors1；真实修复handler前置拒绝。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.194.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 37. v0.193.0 实测

- Rust 总 **250通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分145（2 raw Rust + 143官方 async-nats 客户端 harness，S40–S182）。
- 参考差分 **145测试 / 520 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 143测试/498事件）。v0.193.0 新增S182（1 normalized event）：discard=new全局max=1/per-subject max=1下a2替换旧pending a1，R40收到a2并ACK后delivered2/2、floor2/2带last_active、ackpending0，stream messages1/bytes26/first_seq2/last_seq2；无服务端改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.193.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 36. v0.192.0 实测

- Rust 总 **249通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分144（2 raw Rust + 142官方 async-nats 客户端 harness，S40–S181）。
- 参考差分 **144测试 / 519 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 142测试/497事件）。v0.192.0 新增S181（1 normalized event）：discard=new全局max满时orders.a a2(seq2)替换a1，orders.b b1被拒为code503/err_code10077 maximum messages exceeded；最终messages1/bytes26/first_seq2/last_seq2；无服务端改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.192.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 35. v0.191.0 实测

- Rust 总 **248通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分143（2 raw Rust + 141官方 async-nats 客户端 harness，S40–S180）。
- 参考差分 **143测试 / 518 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 141测试/496事件）。v0.191.0 新增S180（1 normalized event）：多filter部分重叠R39在orders.* purge下wider清除seq1 orders.a pending、保留events.x/y；delivered consumer3/stream5、floor1/3带last_active、ackpending2，stream messages2/52B/first_seq4/last_seq5；无服务端改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.191.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 34. v0.190.0 实测

- Rust 总 **247通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分142（2 raw Rust + 140官方 async-nats 客户端 harness，S40–S179）。
- 参考差分 **142测试 / 517 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 140测试/495事件）。v0.190.0 新增S179（1 normalized event）：多filter_subjects消费者R38的两pending在orders.* purge时全清除，events.x seq4保留；delivered consumer2/stream4、floor2/4带last_active、ackpending0，stream messages1/bytes26/first_seq4/last_seq4；无服务端改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.190.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 33. v0.189.0 实测

- Rust 总 **246通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分141（2 raw Rust + 139官方 async-nats 客户端 harness，S40–S178）。
- 参考差分 **141测试 / 516 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 139测试/494事件）。v0.189.0 新增S178（1 normalized event）：filter orders.*删除pending中seq1 orders.a与seq3 orders.b，保留seq2 events.x；R37 delivered3/3、floor1/1带last_active、ackpending1，stream messages1/bytes26/first_seq2/last_seq3/num_deleted1；无服务端改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.189.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 32. v0.188.0 实测

- Rust 总 **245通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分140（2 raw Rust + 138官方 async-nats 客户端 harness，S40–S177）。
- 参考差分 **140测试 / 515 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 138测试/493事件）。v0.188.0 新增S177（1 normalized event）：4条orders.* pending中filter orders.a sequence3只删seq1 a1；R36 delivered4/4、floor1/1带last_active、ackpending3，stream messages3/bytes78/first_seq2/last_seq4/num_subjects2；无服务端改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.188.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 31. v0.187.0 实测

- Rust 总 **244通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分139（2 raw Rust + 137官方 async-nats 客户端 harness，S40–S176）。
- 参考差分 **139测试 / 514 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 137测试/492事件）。v0.187.0 新增S176（1 normalized event）：max_bytes=40/discard=new/max_msgs_per_subject=1/allow_rollup=true下rollup记录60B大于旧plain记录28B，被拒为code503/err_code10077 maximum bytes exceeded，old1保留messages1/bytes28/first_seq1/last_seq1/reserved_memory40；无服务端改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.187.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 30. v0.186.0 实测

- Rust 总 **243通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分138（2 raw Rust + 136官方 async-nats 客户端 harness，S40–S175）。
- 参考差分 **138测试 / 513 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 136测试/491事件）。v0.186.0 新增S175（1 normalized event）：max_bytes=80/discard=new/max_msgs_per_subject=1/allow_rollup=true下plain旧记录60B被含rollup header的rolled记录60B替换为seq2，最终messages1/bytes60/first_seq2/last_seq2/reserved_memory80；无服务端改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.186.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 29. v0.185.0 实测

- Rust 总 **242通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分137（2 raw Rust + 135官方 async-nats 客户端 harness，S40–S174）。
- 参考差分 **137测试 / 512 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 135测试/490事件）。v0.185.0 新增S174（1 normalized event）：max_bytes=40/discard=new/max_msgs_per_subject=1下bbbb替换aaaa并终结旧pending，ACK bbbb后R35 delivered2/2、floor2/2带last_active、ackpending0，stream messages1/bytes28/first_seq2/last_seq2；无服务端改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.185.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 28. v0.184.0 实测

- Rust 总 **241通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分136（2 raw Rust + 134官方 async-nats 客户端 harness，S40–S173）。
- 参考差分 **136测试 / 511 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 134测试/489事件）。v0.184.0 新增S173（1 normalized event）：max_bytes=40/discard=new/max_msgs_per_subject=1下等大小第二orders.a替换为seq2，更大的第三payload被拒为code503/err_code10077 maximum bytes exceeded；最终messages1/bytes28/first_seq2/last_seq2/reserved_memory40。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.184.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 27. v0.183.0 实测

- Rust 总 **240通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分135（2 raw Rust + 133官方 async-nats 客户端 harness，S40–S172）。
- 参考差分 **135测试 / 510 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 133测试/488事件）。v0.183.0 新增S172（1 normalized event）：max_msgs_per_subject=1/discard=new/discard_new_per_subject=true/allow_rollup=true时带Nats-Rollup sub的rolled被接受为seq2并替换old1，最终messages1/bytes60/first_seq2/last_seq2/num_subjects1；无服务端改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.183.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 26. v0.182.0 实测

- Rust 总 **239通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分134（2 raw Rust + 132官方 async-nats 客户端 harness，S40–S171）。
- 参考差分 **134测试 / 509 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 132测试/487事件）。v0.182.0 新增S171（1 normalized event）：max_msgs=1/discard=new/allow_rollup=true时合法Nats-Rollup sub仍因全局满被拒为code503/err_code10077 maximum messages exceeded，rolled不存、old1保留messages1/bytes28/first_seq1/last_seq1。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.182.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 25. v0.181.0 实测

- Rust 总 **238通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分133（2 raw Rust + 131官方 async-nats 客户端 harness，S40–S170）。
- 参考差分 **133测试 / 508 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 131测试/486事件）。v0.181.0 新增S170（1 normalized event）：discard_new_per_subject=true/max_msgs_per_subject=1/discard=new时第二条orders.a被拒为typed code503/err_code10077 maximum messages per subject exceeded，a1保留，b1为seq2，最终messages2/bytes52/first_seq1/last_seq2/num_subjects2。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.181.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 24. v0.180.0 实测

- Rust 总 **237通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分132（2 raw Rust + 130官方 async-nats 客户端 harness，S40–S169）。
- 参考差分 **132测试 / 507 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 130测试/485事件）。v0.180.0 新增S169（1 normalized event）：sequence(10)越过末尾3清除全部旧pending，下一条publish必为seq10；R34重投stream10、ACK后delivered4/10、floor4/10带last_active、pending0，stream bytes26/first_seq10/last_seq10。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.180.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 23. v0.179.0 实测

- Rust 总 **236通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分131（2 raw Rust + 129官方 async-nats 客户端 harness，S40–S168）。
- 参考差分 **131测试 / 506 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 129测试/484事件）。v0.179.0 新增S168（1 normalized event）：3条pending中purge keep1删除seq1/2保留seq3，R33 delivered3/3、floor2/2带last_active、ackpending1，stream bytes26/first_seq3/last_seq3；无服务端改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.179.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 22. v0.178.0 实测

- Rust 总 **235通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分130（2 raw Rust + 128官方 async-nats 客户端 harness，S40–S167）。
- 参考差分 **130测试 / 505 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 128测试/483事件）。v0.178.0 新增S167（1 normalized event）：update_stream allow_rollup=true/deny_purge=true被拒绝为code500/err_code10052，随后typed info保持旧配置allow_rollup=true/deny_purge=false。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.178.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 21. v0.177.0 实测

- Rust 总 **234通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分129（2 raw Rust + 127官方 async-nats 客户端 harness，S40–S166）。
- 参考差分 **129测试 / 504 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 127测试/482事件）。v0.177.0 新增S166（1 normalized event）：create_stream同时allow_rollup/deny_purge被拒绝为code500/err_code10052 roll-ups require the purge permission，随后合法rollup stream VALID可创建。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.177.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 20. v0.176.0 实测

- Rust 总 **233通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分128（2 raw Rust + 126官方 async-nats 客户端 harness，S40–S165）。
- 参考差分 **128测试 / 503 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 126测试/481事件）。v0.176.0 新增S165（1 normalized event）：allow_rollup=false时Nats-Rollup sub返回code500/10111 rollup not permitted、bad不存，后续ok唯一；无服务端改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.176.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 19. v0.175.0 实测

- Rust 总 **232通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分127（2 raw Rust + 125官方 async-nats 客户端 harness，S40–S164）。
- 参考差分 **127测试 / 502 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 125测试/480事件）。v0.175.0 新增S164（1 normalized event）：非法Nats-Rollup bogus返回code500/err_code10111 typed错误，bad不存，后续合法ok是唯一消息messages1/bytes26/first_seq1/last_seq1。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.175.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 18. v0.174.0 实测

- Rust 总 **231通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分126（2 raw Rust + 124官方 async-nats 客户端 harness，S40–S163）。
- 参考差分 **126测试 / 501 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 124测试/479事件）。v0.174.0 新增S163（1 normalized event）：实现Nats-Rollup all清除旧stream/pending，存入并交付allnew；R32 delivered3/3、floor3/3带last_active、pending0，stream messages1/bytes60/first_seq3/last_seq3。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.174.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 17. v0.173.0 实测

- Rust 总 **230通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分125（2 raw Rust + 123官方 async-nats 客户端 harness，S40–S162）。
- 参考差分 **125测试 / 500 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 123测试/478事件）。v0.173.0 新增S162（1 normalized event）：4条pending中filtered purge删除seq1/3保留seq2/4，R31 delivered4/4、floor1/1带last_active、ackpending2，stream bytes52/first_seq2/last_seq4/num_deleted1；无服务端改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.173.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 16. v0.172.0 实测

- Rust 总 **229通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分124（2 raw Rust + 122官方 async-nats 客户端 harness，S40–S161）。
- 参考差分 **124测试 / 499 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 122测试/477事件）。v0.172.0 新增S161（1 normalized event）：Nats-Rollup sub终结pending old1并交付rolled，ACK后R30 floor2/2、pending0，stream bytes60/first_seq2/last_seq2；无服务端改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.172.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 15. v0.171.0 实测

- Rust 总 **228通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分123（2 raw Rust + 121官方 async-nats 客户端 harness，S40–S160）。
- 参考差分 **123测试 / 498 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 121测试/476事件）。v0.171.0 新增S160（1 normalized event）：max_msgs_per_subject=1同subject旧驱逐终结pending，ACK幸存a2后floor2/2、pending0，stream bytes26/first_seq2/last_seq2。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.171.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 14. v0.170.0 实测

- Rust 总 **227通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分122（2 raw Rust + 120官方 async-nats 客户端 harness，S40–S159）。
- 参考差分 **122测试 / 497 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 120测试/475事件）。v0.170.0 新增S159（1 normalized event）：typed `query_account`解析ACCOUNT.INFO，max_bytes25 memory stream后reserved_memory25、streams1、requests total1/errors0；修复api.total/errors硬编码0。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.170.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 13. v0.169.0 实测

- Rust 总 **226通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分121（2 raw Rust + 119官方 async-nats 客户端 harness，S40–S158）。
- 参考差分 **121测试 / 496 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 119测试/474事件）。v0.169.0 新增S158（1 normalized event）：max_age500ms TTL过期后由refresh API触发清理，R28 delivered1/1、floor1/1带last_active、pending0，stream zero messages/first_seq2/last_seq1；无服务端改动。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.169.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 12. v0.168.0 实测

- Rust 总 **225通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分120（2 raw Rust + 118官方 async-nats 客户端 harness，S40–S157）。
- 参考差分 **120测试 / 495 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 118测试/473事件）。v0.168.0 新增S157（1 normalized event）：max_bytes=25旧驱逐终结pending，ACK幸存b后floor2/2、pending0、first_seq2/last_seq2；`/jsz reserved_memory`由候选0修正为参考25。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.168.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 11. v0.167.0 实测

- Rust 总 **224通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分119（2 raw Rust + 117官方 async-nats 客户端 harness，S40–S156）。
- 参考差分 **119测试 / 494 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 117测试/472事件）。v0.167.0 新增S156（1 normalized event）：max_msgs=1旧驱逐a终结其pending，b幸存并ACK后floor2/2、pending0，stream first_seq2/last_seq2。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.167.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 10. v0.166.0 实测

- Rust 总 **223通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分118（2 raw Rust + 116官方 async-nats 客户端 harness，S40–S155）。
- 参考差分 **118测试 / 493 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 116测试/471事件）。v0.166.0 新增S154/S155各1事件：filtered STREAM.PURGE对wider consumer保留未删pending并推进floor；精确filter无剩余匹配时写回delivered.stream_seq=o.sseq-1并收束ack_floor。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.166.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 9. v0.165.0 实测

- Rust 总 **221通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分116（2 raw Rust + 114官方 async-nats 客户端 harness，S40–S153）。
- 参考差分 **116测试 / 491 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 114测试/469事件）。v0.165.0 新增S153（1 normalized event）：全量stream.purge清除push R23 pending并推进ack_floor至1/1、记录last_active，stream first_seq2/last_seq1。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.165.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。

## 8. v0.164.0 实测

- Rust 总 **220通过、0失败**：库单元36 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust外部参考差分115（2 raw Rust + 113官方 async-nats 客户端 harness，S40–S152）。
- 参考差分 **115测试 / 490 normalized events PASS**（raw Rust 2测试/22事件 + 官方 async-nats 113测试/468事件）。v0.164.0 新增S151/S152各1事件：已选重投/新交付的reservation pmsg在STREAM.MSG.DELETE删除存储副本后仍按旧等待到期交付，并验证删除pending终结、consumer floor及stream first_seq/last_seq/num_deleted/bytes。
- `scripts/clean-rust-test.sh`在全新`mktemp`工作根/CARGO_HOME/target中运行fmt、clippy `-D warnings`、全部Rust测试、版本文档检查、release构建、官方参考差分；证据在`artifacts/verification/v0.164.0/`。
- 仍为单节点内存子集，1.0未达到；历史Python辅助套件未在当前Rust-only干净验证计为通过。
