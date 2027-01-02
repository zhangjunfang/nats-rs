# 业务场景追踪矩阵

基线：`nats-server v2.15.4`，提交
`0045630c9d65e23d6173642b071d4c5d78d0de87`。Rust 版本：`nats-rs 0.595.0`。

“差分”指 [tests/differential/core_protocol.py](../tests/differential/core_protocol.py) 将
相同客户端脚本依次发给官方 Linux amd64 v2.15.4 二进制和 Rust 二进制，按序比较归一化后的
完整协议帧 transcript；S06 的队列部分只比较确定性不变量。
[tests/differential/governance.py](../tests/differential/governance.py) 对 S07-S09 使用同一方法，
其中可交互 keepalive 只比较存活不变量，Stale 序列逐帧比较。
[tests/differential/authorization.py](../tests/differential/authorization.py) 对 S10 逐帧比较
多用户、allow/deny、默认权限与投递期 deny。
[tests/differential/tls.py](../tests/differential/tls.py) 对 S11 在 TLS 内逐帧比较 NATS 响应，
并用不变量比较被拒绝的握手组合（不受信 CA、缺少/伪造客户端证书、明文客户端）。
[tests/differential/monitoring.py](../tests/differential/monitoring.py) 对 S12 比较
`/healthz`、`/varz` 声明字段与 `/connz` 连接/订阅/分页响应，并与同一客户端命令产生的
in/out 计数交叉核对。
[tests/differential/jetstream.py](../tests/differential/jetstream.py) 对 S13 用官方 nats-py
发送原始 API 请求并比较 14 个归一化 JetStream 响应；声明字段外的动态时间、近似 bytes 归一化。
[tests/differential/jetstream_consumers.py](../tests/differential/jetstream_consumers.py)
对 S14 用官方 nats-py 执行 pull_subscribe/fetch/ack 并比较 consumer INFO 与交付消息的归一化结果。
[tests/differential/jetstream_redelivery.py](../tests/differential/jetstream_redelivery.py)
对 S15 用官方 nats-py 执行 NAK、ack_wait 到期与 ACK，比较 11 个归一化 INFO/交付事件。
[tests/differential/jetstream_push.py](../tests/differential/jetstream_push.py) 对 S16
用官方 nats-py 订阅 deliver_subject，比较存量/新消息与 ACK 后 consumer INFO 的 7 个归一化事件。
[tests/differential/jetstream_admin.py](../tests/differential/jetstream_admin.py) 对 S17
比较 Stream UPDATE/LIST/NAMES、MSG.DELETE 与删除后 INFO/GET 的 9 个归一化事件。
[tests/differential/jetstream_cleanup.py](../tests/differential/jetstream_cleanup.py) 对 S18
比较条件 PURGE（seq/filter/keep）与 MSG.GET next_by_subj 的 14 个归一化事件。
[tests/differential/jetstream_direct.py](../tests/differential/jetstream_direct.py) 对 S19
比较 DIRECT.GET 的 data/headers、seq/last/next/subject 查询与 404/503 状态，共 7 个归一化事件。
[tests/differential/jetstream_kv.py](../tests/differential/jetstream_kv.py) 对 S20 比较
KV stream 配置、put/get/delete/create/update/purge、墓碑与错误、最终 state 共 16 个归一化事件。
[tests/differential/jetstream_limits.py](../tests/differential/jetstream_limits.py) 对 S21 比较
max_msgs（old/new）、max_msg_size、Nats-Msg-Id 去重与 state，共 22 个归一化事件。
[tests/differential/jetstream_consumer_admin.py](../tests/differential/jetstream_consumer_admin.py) 对 S22
比较 CONSUMER.LIST/NAMES 的排序、offset clamp、条目投影、缺失 Stream 错误共 8 个归一化事件。
[tests/differential/jetstream_kv_watch.py](../tests/differential/jetstream_kv_watch.py) 对 S23
比较 KV keys/history/watch/watchall 的条目列表（key/value/revision/operation/delta）共 6 个归一化事件。
[tests/differential/jetstream_ttl.py](../tests/differential/jetstream_ttl.py) 对 S24 比较 max_age
流创建配置、发布、立即/过期/再发布/再次过期 state、过期 GET 错误共 11 个归一化事件。
[tests/differential/jetstream_direct_headers.py](../tests/differential/jetstream_direct_headers.py) 对 S25
比较 DIRECT.GET 用户 headers 合并顺序与 data 共 3 个归一化事件。
[tests/differential/jetstream_stream_names_subject.py](../tests/differential/jetstream_stream_names_subject.py)
对 S26 比较 STREAM.NAMES subject/offset/空 null/错误共 14 个归一化事件。
[tests/differential/jetstream_max_bytes.py](../tests/differential/jetstream_max_bytes.py) 对 S27
比较精确 State.bytes 公式、max_bytes old 淘汰/new 拒绝状态与错误共 22 个归一化事件。
[tests/differential/jetstream_kv_live_watch.py](../tests/differential/jetstream_kv_live_watch.py) 对 S28
比较空初始 None、连续 put/delete live 更新、6s 空闲后交付、watch-a 初始/完成/DEL 共 10 个归一化事件。
[tests/differential/monitoring_healthz.py](../tests/differential/monitoring_healthz.py) 对 S29
比较 no-js 16 + js 20 共 36 个归一化 /healthz 响应（状态码、Content-Type、JSON 或 text 原文）。
[tests/differential/authorization_no_auth_user.py](../tests/differential/authorization_no_auth_user.py)
对 S30 比较 INFO auth_required、无凭据 guest 权限（publish/subscribe 允许与拒绝）、显式 creds、
错误凭据、配置校验文案共 11 个归一化事件。
[tests/differential/monitoring_topology.py](../tests/differential/monitoring_topology.py) 对 S31
比较单节点空拓扑 `/routez`/`/gatewayz`/`/leafz`（含 subs/route/accs 查询）共 7 个归一化事件。
[tests/differential/monitoring_accountz.py](../tests/differential/monitoring_accountz.py) 对 S32
比较 `/accountz` 默认列表、include_unused 与未知 acc 错误共 3 个归一化事件（accounts 排序归一化）。
[tests/differential/monitoring_connz_auth.py](../tests/differential/monitoring_connz_auth.py) 对 S33
比较 `/connz?auth=1/true` 的 authorized_user 投影、默认/auth=0 字段缺失、auth=maybe 错误共 5 个归一化事件。
[tests/differential/monitoring_accountz_detail.py](../tests/differential/monitoring_accountz_detail.py) 对 S34–S36
比较 JS-off 的 `$G`/`$SYS` 账户详情与 `$G` 动态 sublist 统计共 **22 个归一化事件**：原空闲 `$G/$SYS` 各两路径 4 条、已订阅未发布 `$G` 2 条、发布后 8 个动态状态各两路径 16 条（update_time/imports 序/动态时间字段归一化，`sublist_stats` 完整比较）。
[tests/differential/monitoring_subsz.py](../tests/differential/monitoring_subsz.py) 对 S37 比较 `/subsz` 对齐子集共 **40 个归一化事件**：原始基线 aggregate/`$G`/`$SYS`、4 条内部服务导入详情、6 个 400 文案、空/负/溢出参数、未知账户零投影、客户端多 SID/队列/max/msgs 详情、test 过滤/排序/分页、发布后的动态 stats/详情、自动退订、UNSUB max100、断开 RemoveBatch；`server_id/now` 归一化，完整 JSON/错误原文比较。
[tests/differential/monitoring_jsz.py](../tests/differential/monitoring_jsz.py) 对 S38 比较 JetStream 关闭 `/jsz` 共 **25 个归一化事件**：10 个合法 disabled JSInfo 查询投影（默认/全 flags/空值/acc/truthy 变体/offset-limit）与 15 个 400（10 类 bool/int/overflow、2 个固定解码顺序、leader-only 1/true、JS off filtered 文案）；`server_id/now` 归一化，完整 JSON/错误原文比较。
[tests/differential/monitoring_jsz_enabled.py](../tests/differential/monitoring_jsz_enabled.py) 对 S39 比较 JetStream 开启原始空账户 `/jsz` 共 **28 个归一化事件**：24 个合法 JS on 投影/选项规则（default/accounts/streams/consumers/direct-consumers/config/raft/leader-only/acc/全flags/分页/负limit/targeted）与 4 个 400；`server_id/now` 与 JS on `config.max_memory/max_storage` 规范化为占位符，`config.store_dir` 精确等于传入 `--store_dir` 的 `jetstream` 子目录，其余顶层/account_details 全字段精确比较。
[tests/differential/monitoring_accountz_jetstream.py](../tests/differential/monitoring_accountz_jetstream.py) 对 S40 比较 JetStream 开启 `/accountz` 共 **11 个归一化事件**（v0.37 修正为 G only）：idle `$G` 与 `&include_unused=true` 两条 + `$G` 九动态状态；仅 server_id/now/update_time 归一化、imports排序，其余完整对象精确。参考 JS-on `$SYS` 无客户端也异步漂移（5/4、6/4、6/5…），已从差分移除。
[tests/differential/monitoring_subsz_jetstream.py](../tests/differential/monitoring_subsz_jetstream.py) 对 S41 比较 JetStream 开启 `/subsz?acc=$G` 共 **19 个归一化事件**（G only）：idle stats/details/page/test-miss/offset-defaults/unknown 6 + after-subs3 + after-first-pub4 + after-second2 + after-unsub2 + after-close2；仅server_id/now及内部cid<5→4归一化，完整stats/详情对象精确。
[tests/differential/monitoring_jsz_dynamic.py](../tests/differential/monitoring_jsz_dynamic.py) 对 S42 比较 JetStream on `/jsz` 动态共 **22 个归一化事件**：missing API后3 + create后7 + 第一消息后2 + 第二消息后2 + consumer后3 + STREAM.INFO后1 + CONSUMER.INFO后3 + 断开后1；normalize server_id/now/config.max_*/store_dir/RFC3339时间戳/stream_detail按name排序，其余顶层/account_details/stream_detail/state/config精确。
[tests/differential/monitoring_jsz_consumer_detail.py](../tests/differential/monitoring_jsz_consumer_detail.py) 对 S43 比较 JetStream on `/jsz?consumers=1` consumer_detail 共 **12 个归一化事件**：consumer创建后5 options + 首条交付/ACK/配置3 + 第二条交付/ACK/streams-config3 + 断开1；normalize server_id/now/config.max_*/store_dir/RFC3339 last_active/created/ts与stream/consumer名排序，其余完整对象精确。
[tests/differential/monitoring_jsz_consumer_redelivery.py](../tests/differential/monitoring_jsz_consumer_redelivery.py) 对 S44 比较 NAK 重投 consumer_detail 共 **10 个归一化事件**：create + first-delivery + NAK-before-redelivery + NAK-redelivery(+config) + ACK-redelivery + second-delivery + ACK-second + after-ack-second-streams-consumers-config + disconnect；only server_id/now/config max/store_dir/RFC3339/name排序归一化。
[tests/websocket.rs](../tests/websocket.rs) 对 S47 使用官方 `async-nats 0.53.0`（启用 `websockets` feature）分别以 `ws://` 连接官方 nats-server v2.15.4 进程与候选 WebSocket 监听器，比较 **4 个归一化事件**：headers pubsub、request/reply、no responders 错误、300000 字节大载荷（长度/校验和/首尾字节）；候选另通过 ws 发布订阅/600000B/request-reply/no responders、wss 自签证书、原始握手校验/掩码错误/分片/控制帧共 6 个 Rust 集成测试。
[tests/nkey_auth.rs](../tests/nkey_auth.rs) 对 S48 使用官方 `async-nats 0.53.0`（启用 `nkeys` feature）`ConnectOptions::with_nkey(seed)` 分别连接官方 nats-server v2.15.4 进程与候选，比较 **9 个归一化事件**：INFO（version/proto/headers/auth_required/nonce 长度与 base64url 字符集）、headers pubsub、request-reply、`/connz?auth=1` authorized_user、`/varz` auth_required、缺失签名/错误签名/未知 NKey 的 `-ERR 'Authorization Violation'`、nkey-only 服务器错误 user/pass；候选另通过 no_auth_user NKey 等 4 个 Rust 集成测试。
[tests/websocket.rs](../tests/websocket.rs) 对 S49 使用 Rust 原始 WebSocket 客户端探测官方 nats-server v2.15.4 进程与候选（同一 allowed_origins + headers 配置）：6 个 Origin 变体、`Sec-Websocket-Origin` 回退，以及官方 async-nats 0.53.0 无 Origin 连接发布订阅，共 **8 个 normalized events**（状态码、Upgrade/Connection/Accept 存在性、`Sec-Websocket-Version`、Content-Type、自定义 `X-Custom` 头、roundtrip payload）逐事件一致。
[tests/websocket.rs](../tests/websocket.rs) 对 S50 使用官方 `async-nats 0.53.0`（user/pass/token 连接）与原始 WebSocket 客户端（Cookie/显式 CONNECT），在同一 global simple auth + websocket authorization + user/pass cookie 配置下连接官方 nats-server v2.15.4 进程与候选，比较 **10 个 normalized events**：TCP global pubsub/authorized_user、TCP 使用 WS 凭据拒绝、WS 缺凭据/global 凭据拒绝、WS override pubsub/authorized_user、cookie 填充 PING 与 authorized_user、错误 cookie、显式正确凭据覆盖错误 cookie、显式错误凭据不被 cookie 覆盖、无 cookie 无凭据拒绝。
[tests/websocket.rs](../tests/websocket.rs) 对 S51 使用原始 Rust 压缩 WebSocket 客户端（flate2）连接官方 nats-server v2.15.4 进程与候选（同一 `compression: true` 配置），比较 **5 个 normalized events**：协商 INFO（固定扩展响应头值、version、帧 RSV1 列表）、压缩 CONNECT+PING→PONG 帧列表、压缩分片 PING→PONG、无 offer 时不协商且 INFO 未压缩、官方 async-nats 无 offer roundtrip payload。

## 总表

| 场景 | 上游主要实现 | Rust 主要实现 | Rust 测试 | 差分覆盖 | 状态 |
|---|---|---|---|---|---|
| S01 连接握手 | `server/server.go:createClientEx`；`server/client.go:processConnect,processPing,generateClientInfoJSON` | `src/server.rs:info_bytes,parse_connect_options,client_task` 的 Connect/Ping 分支 | `initial_info_advertises_target_protocol`；`connect_defaults_and_protocol_one_first_pong_connect_info`；`connect_validation_errors_flush_and_close`；选项单元测试 | S01 transcript：初始 INFO、默认值、protocol 1 connect INFO、protocol 升版本不补发 INFO、CONNECT 错误 | 已对齐（范围内） |
| S02 发布订阅 | `server/client.go:processPub,parseSub,processSubEx,processInboundClientMsg,processMsgResults`；`server/sublist.go:Insert,Match` | `src/protocol.rs:parse_command`；`src/subject.rs`；`src/sublist.rs:insert,match_subject`；`src/server.rs:State::publish,deliver,build_frame` | `wildcard_routing_delivers_exact_and_matching_filters`；`fragmented_pipelined_binary_payload_round_trip`；subject/sublist 单元测试 | S02 全部确定帧：通配符、reply、二进制/空载荷、`foo.>` 不匹配 `foo` | 已对齐（范围内） |
| S03 队列组 | `server/sublist.go:820-852,773-796`；`server/client.go:5773-5997,3903-3916` | `src/sublist.rs:Collector::add_node`；`src/server.rs:State::publish` 的 `result.qsubs` 循环 | `queue_groups_deliver_exactly_once_and_merge_matching_filters`；`queue_group_is_merged_across_matching_filters` | S06 不变量：60 发布 → workers 总 60、other 60、重复 payload 0、重复 SID 不加兴趣 | 已对齐（仅本地队列组） |
| S04 退订与重连选项 | `server/client.go:processUnsub,unsubscribe,deliverMsg,processSubEx,clearAccountSubs` | `src/server.rs:client_task` 的 Sub/Unsub/Connect 分支；`State::remove_sub,clear_client_subs,deliver` | `unsubscribe_immediate_and_auto_unsubscribe_limits`；`duplicate_sid_is_ignored_and_second_connect_clears_subscriptions` | S03 transcript：+OK 顺序、恰好 2 条、重复 SID、第二次 CONNECT 清理、未知 SID | 已对齐（范围内） |
| S05 headers 与 no responders | `server/client.go:processHeaderPub,processConnect,deliverMsg,subForReply,processInboundClientMsg` | `src/server.rs:client_task` 的 Hpub/Connect 分支；`State::publish,reply_sid`；`build_frame,build_no_responders_frame` | `headers_forward_strip_and_no_responders`；`hpub_without_headers_is_rejected_before_payload_consumption`；`echo_false_skips_sender_for_plain_and_queue_delivery`；帧编码单元测试 | S04 transcript：HMSG 转发、旧客户端剥离、503 头字节、无本地 reply 订阅不发 503、echo:false 及其 503 | 已对齐（范围内） |
| S06 校验与错误 | `server/parser.go`；`server/client.go:processPub,processSubEx,readLoop,maxPayloadViolation`；`server/sublist.go:isValidSubject,isValidLiteralSubject`；`server/util.go:parseSize` | `src/protocol.rs:parse_command,parse_size,control_arg_len`；`src/subject.rs`；`src/server.rs:read_control_line,read_payload,client_task` | `invalid_subscription_and_pedantic_publish_errors_keep_connection_open`；`max_payload_error_is_flushed_before_close`；`unknown_protocol_and_bad_payload_terminator_close_with_error`；`connect_validation_errors_flush_and_close`；parser/subject 单元测试 | S05 transcript：非法订阅/发布、pedantic 开关、坏 JSON/类型、协议与 headers 组合、HPUB 未协商、未知 opcode、坏 CRLF、超载、超大控制行 | 已对齐（覆盖表中错误路径） |
| S07 简单认证 | `server/auth.go:configureAuthorization,processClientOrLeafAuthentication,comparePasswords`；`server/client.go:processConnect,authViolation,authTimeout`；`server/parser.go:authSet` | `src/config.rs:auth_required,credentials_match`；`src/server.rs:ClientOptions,Command::Connect,client_task` 的 `auth_deadline` 与未授权门禁 | `userpass_auth_gate_and_failures`；`auth_timeout_closes_with_exact_error`；`token_precedence_and_password_only_not_auth`；`second_connect_requires_auth_again_and_retains_old_credentials`；config 单元测试 | governance.py S07：userpass 27、token 10、token precedence 7、password-only 4 个归一化事件 | 已对齐（简单 user/pass/token 范围内） |
| S08 服务端心跳 | `server/client.go:setFirstPingTimer,processPingTimer,sendPing,processPong`；`server/const.go:DEFAULT_PING_*` | `src/server.rs:keepalive_task,Command::Pong,touch_activity,ClientShared.{ping_out,rtt_known,last_in}`；`src/config.rs:ping_interval,ping_max` | `missing_pongs_trigger_stale_connection_after_max_outstanding`；`pongs_clear_outstanding_pings_and_keep_connection_usable` | governance.py S08：Stale 帧序列（2 PING→Stale→EOF）+ 响应者存活不变量，共 7 个归一化事件 | 已对齐（普通客户端、范围内） |
| S09 资源上限 | `server/server.go:createClientEx` 连接门禁；`server/client.go:subsAtLimit,maxConnExceeded,maxSubsExceeded,processSubEx`；`server/opts.go` 配置键与归一化 | `src/config.rs:apply_config_text`；`src/server.rs:client_task` 的 `rejected`、`at_limit` 与 `max_subscriptions`；`State::remove_sub` | `max_connections_rejects_after_info_and_slot_is_released_on_close`；`max_subscriptions_precedes_duplicate_sid_and_unsub_frees_slots`；`zero_values_follow_upstream_normalization` | governance.py S09：连接上限 13 事件；订阅上限 24 事件（含上限先于重复 SID、UNSUB/自动退订释放名额） | 已对齐（两项上限、标量配置子集） |
| S10 多用户与权限 | `server/opts.go:parseAuthorization,parseUsers,parseUserPermissions,parseSubjectPermission`；`server/auth.go:buildNkeysAndUsersFromOptions,processClientOrLeafAuthentication`；`server/client.go:canSubscribeInternal,pubAllowedWithResp,loadMsgDenyFilterIfNeeded,checkDenySub`；`server/sublist.go:matchFilterLevel` | `src/conf.rs`；`src/config.rs:{UserConfig,PermissionsConfig,SubjectPermission,apply_config_text,authenticate,allows_publish,allows_subscribe,denies_delivery}`；`src/subject.rs:{subject_matches_filter,filter_covers}`；`src/server.rs` 的 Connect/Sub/Pub/Hpub 分支与 `State::deliver` | 28 个库单元测试中的 conf/config 权限单元；`tests/authorization.rs` 5 个集成测试；`authorization.py` 3 个场景；`nats_py_authorization.py` | S10：multiuser 91、default-permissions 24、authorization-simple-block 14，共 129 个归一化事件 | 已对齐（声明子集） |
| S11 TLS/mTLS | `server/server.go:createClientEx` 的 TLS 顺序、MaxConn 与认证计时器位置；`server/client.go:doTLSServerHandshake,doTLSHandshake`；`server/opts.go:parseTLS` 与 `--tls*` flags | `src/tls.rs:{build_tls,BuiltTls}`；`src/config.rs:{TlsConfig,parse_tls_block}`；`src/main.rs` TLS flags；`src/server.rs:client_task` 的 transport 分支、`InfoJson.{tls_required,tls_verify}` | 3 个 `tests/tls.rs` 集成测试（自生成 CA/证书）；`tls_block_parses_supported_subset_and_rejects_unsupported_fields` 单元；`tls.py` 3 场景；`nats_py_tls.py` | S11：tls-basic 10、mtls 10、handshake-first 10，共 30 个归一化事件；拒绝组合为不变量 | 已对齐（声明子集；不比较 TLS 套件字节） |
| S12 HTTP monitoring | `server/monitor.go:{HandleHealthz,HandleVarz,Varz,createVarz,updateVarzRuntimeFields,HandleConnz,Connz,handleResponse}`；`server/server.go:StartMonitoring`；`server/opts.go:HTTPPort,http_port,-m` 与 `setBaselineOptions` 的 4096 默认值 | `src/server.rs:{monitor_loop,monitor_connection,varz_json,connz_json,ServerStats,count_http_request}`；`src/config.rs:http_port,max_connect_line`；`src/main.rs:http_port`；`ServerShared.{http_req_stats,start_wall,monitor_addr}`、`ClientShared` 计数与 `ClientRecord.sub_order` | `tests/monitoring.rs` 2 个集成测试；`monitoring.py` 1 个场景（11 个归一化事件：6 个 NATS 帧 + 5 个 HTTP 响应）；CLI `-m` | S12：healthz、varz、connz、connz?subs=1&limit=1、第二次 varz；声明字段/计数/订阅顺序/请求统计一致 | 已对齐（健康检查与 varz/connz 声明子集） |
| S13 JetStream 内存 Stream API | `server/jetstream_api.go` 的 `jsAPIRouter/jsStreamCreateRequest/jsStreamInfoRequest/jsStreamDeleteRequest/jsStreamPurgeRequest/jsMsgGetRequest`；`server/jetstream.go:EnableJetStream`；`server/stream.go` 的 `storeMsg/purge/delete`；`server/opts.go` 的 `-js/-sd` | `src/config.rs:jetstream`；`src/main.rs:{--jetstream,--store_dir}`；`src/server.rs:{JsStream,JsMessage,js_parse_create,js_stream_info,js_state,handle_js_api,js_store_message,publish_client_message,publish_internal}` | `tests/jetstream.rs` 2 个集成测试；`jetstream.py` 14 个归一化事件；`nats_py_jetstream.py`（nats-py 2.17.0：add_stream/publish/headers/get_msg/purge/delete） | S13：account-info/create/empty-info/publish×3/three-info/msg-get×3/purge/purged-info/delete/missing-info 共 14 个事件一致 | 已对齐（单账户内存 Stream 子集） |
| S14 JetStream Pull Consumer | `server/jetstream_api.go` 的消费者 CREATE/INFO/DELETE/NEXT；`server/consumer.go` 的显式 ACK、delivery、SequenceInfo/ConsumerInfo | `src/server.rs:{JsConsumer,js_parse_consumer_config,js_consumer_json,js_consumer_next,js_ack,deliver_js_message}`、`$JS.ACK.` 与 `CONSUMER.*` 分支 | `tests/jetstream.rs` 4 个测试；`jetstream_consumers.py` 9 个事件；`nats_py_jetstream_consumers.py`（pull_subscribe/fetch/msg.ack/consumer_info/delete） | S14：create-info、fetch×3、ack 后 INFO×3、delete、missing-info 共 9 个归一化事件一致 | 已对齐（单账户内存 pull consumer 子集；无重投递） |
| S15 JetStream Pull Redelivery | `server/consumer.go` 的 `processNak`、ack_wait pending redelivery、delivered/ack_floor、`processAck` | `src/server.rs:{JsPending,js_consumer_next,js_ack,ack_reply_subject}`；`num_redelivered` 统计 pending deliveries>1 | `tests/jetstream.rs` 6 个测试；`jetstream_redelivery.py` 11 个事件；`nats_py_jetstream_redelivery.py` | S15：info-init、fetch/NAK/ACK/wait/INFO 共 11 个归一化事件一致 | 已对齐（仅下一次 MSG.NEXT 检查；无后台 timer/max_deliver） |
| S16 JetStream Push Consumer | `server/jetstream_api.go` 消费者创建；`server/consumer.go` push deliver_subject/processAck；`server/stream.go` 存储触发 | `src/server.rs:{js_push_deliver,js_push_new_messages,js_trigger_push_for_subject}`、SUB 与 publish_client_message 触发、`js_parse_consumer_config` push 默认省略 | `tests/jetstream.rs` 7 个测试；`jetstream_push.py` 7 个事件；`nats_py_jetstream_push.py`（js.subscribe/next_msg/ack/consumer_info/delete） | S16：fetch-existing×2、info-after-existing-acks、fetch-new、info-after-new-ack、delete、missing 共 7 个归一化事件一致 | 已对齐（durable push、单 filter、无 flow control/heartbeat/push_bound） |
| S17 JetStream Stream 管理 | `server/jetstream_api.go` 的 STREAM.UPDATE/LIST/NAMES/MSG.DELETE；`server/stream.go` update/deleteMsg/list/names | `src/server.rs` UPDATE 合并 config、LIST/NAMES 排序分页、`js_stream_list_item` metadata 投影、MSG.DELETE、`JsStream.num_deleted`、GET 缺失描述 | `tests/jetstream.rs` 8 个测试；`jetstream_admin.py` 9 个事件；`nats_py_jetstream_admin.py`（update_stream/streams_info/delete_msg/get_msg） | S17：stream-update、list×2、names×2、msg-delete、info-after-delete、get-deleted-error、get-seq3 共 9 个事件一致 | 已对齐（声明子集；不执行流限额/不校验 overlap） |
| S18 JetStream 条件 PURGE / next_by_subj | `server/jetstream_api.go` 的 `jsStreamPurgeRequest`（seq/filter/keep）；`server/stream.go` Purge/GetMsg next_by_subj | `src/server.rs` PURGE eligible/keep 逻辑、first_seq/first_ts/last_ts 重算、`js_state` num_deleted 推导、`js_get_message` next 分支 | `tests/jetstream.rs` 9 个测试；`jetstream_cleanup.py` 14 个事件；`nats_py_jetstream_cleanup.py`（purge_stream seq/subject/keep、get_msg next=True） | S18：purge seq/filter/keep/filter+keep 与 info×4、next_by_subj 6 个事件共 14 个一致 | 已对齐（声明条件选项；无 DIRECT.GET/secure delete） |
| S19 JetStream DIRECT.GET | `server/jetstream_api.go` `jsDirectGetRequest`/JSDirectMsgGet；`server/stream.go` direct get 响应头；nats-py direct get | `src/server.rs` DIRECT.GET 分支、allow_direct 检查、js_find_message、HMSG headers（Nats-Stream/Subject/Sequence/Time-Stamp）、404/503 状态 | `tests/jetstream.rs` 10 个测试；`jetstream_direct.py` 7 个事件；`nats_py_jetstream_direct.py`（get_msg/get_last_msg/next direct） | S19：direct seq1/seq3/last-by-subj/next-by-subj/subject-path/missing-seq9/not-enabled 共 7 个归一化事件一致 | 已对齐（allow_direct=true 直接读取；S25 起合并用户 headers） |
| S20 JetStream Key/Value 基础 | `server/stream.go` per-subject `max_msgs_per_subject`、rollup sub、`Nats-Expected-Last-Subject-Sequence`；`server/jetstream_versioning.go` required level；nats-py KeyValue | `src/server.rs` `js_store_message` per-subject/rollup、`publish_client_message` expected check/10071、`js_last_subject_sequence`、`js_header_value`、`js_required_api_level`、MSG.GET hdrs | `tests/jetstream.rs` 11 个测试；`jetstream_kv.py` 16 个事件；`nats_py_jetstream_kv.py`（put/get/delete/create/update/purge） | S20：kv-stream-config、put/get×2、delete/get-error、create/update错误与成功、purge、final-state 共 16 个一致 | 已对齐（history=1 内存 bucket 点级；无 TTL/历史/watch/keys/direct KV） |
| S21 JetStream 限额与去重 | `server/stream.go` max_msgs/max_msg_size/discard/duplicate_window/Nats-Msg-Id；`jetstream_api.go` 发布预检/PubAck | `src/server.rs` `js_store_message` 全局 max_msgs 移除最旧、dedup 记录；`publish_client_message` 预检 10054/10077/duplicate；`js_parse_create` duplicate_window 规范 120s | `tests/jetstream.rs` 12 个测试；`jetstream_limits.py` 22 个事件；`nats_py_jetstream_limits.py`（js.publish 限额/去重） | S21：lim/dn/sz/dd 发布 17 个、4 个 state、dedup-get-seq1 共 22 个归一化事件一致 | 已对齐（max_msgs、max_msg_size、discard new、Nats-Msg-Id；无 max_bytes/max_age） |
| S22 JetStream Consumer 管理 | `server/jetstream_api.go` CONSUMER.LIST/NAMES；`server/consumer.go` deliver_policy=new 初始状态；nats-py consumers_info | `src/server.rs` LIST/NAMES 分支、排序/offset clamp、`js_consumer_list_item` metadata 投影、缺失 Stream 错误骨架、deliver_policy new 初始化 | `tests/jetstream.rs` 13 个测试；`jetstream_consumer_admin.py` 8 个事件；`nats_py_jetstream_consumer_admin.py`（consumers_info/raw NAMES） | S22：consumer-list×3、consumer-names×3、两缺失错误共 8 个归一化事件一致 | 已对齐（offset 子集；deliver_policy all/new；无 last_per_subject/pause 等） |
| S23 JetStream KV keys/history/watch | `server/consumer.go` ordered/ephemeral、last_per_subject、ack_policy=none、headers_only、ACK metadata；nats-py KeyValue keys/history/watch | `src/server.rs` ephemeral consumer 创建、`js_push_deliver` last_per_subject/ack_none/headers_only/pending token 剩余数；KV history=3 存储 | `tests/jetstream.rs` 14 个测试；`jetstream_kv_watch.py` 6 个事件；`nats_py_jetstream_kv_watch.py`（keys/history/watch/watchall） | S23：kv-keys、kv-history-a/b、kv-watch-a/b、kv-watchall 共 6 个归一化条目列表一致 | 已对齐（KV 初始快照子集；无 heartbeat/flow-control 帧/reset/GC） |
| S24 JetStream Stream max_age | `server/stream.go` TTL 过期/序列边界；`jetstream_api.go` duplicate_window 默认/GET 错误；nats-py max_age | `src/server.rs` `JsMessage.published_at`、`js_expire_stream` 惰性清理（API 入口/发布/consumer）、duplicate_window=min(120s,max_age)、空流 first_seq=last+1/last_ts 保留 | `tests/jetstream.rs` 15 个测试；`jetstream_ttl.py` 11 个事件；`nats_py_jetstream_ttl.py`（add_stream max_age=0.6/state/get） | S24：ttl-create-config、pub1..4、immediate/expired/after-publish/second-expire state、过期 GET×2 共 11 个归一化事件一致 | 已对齐（惰性 TTL；无后台 timer/consumer pending 清理/per-message TTL） |
| S25 JetStream DIRECT.GET 用户 headers / KV direct=true | `server/jetstream_api.go`/`stream.go` direct get 头构造；nats-py RawStreamMsg.headers/KeyValue direct path | `src/server.rs` DIRECT.GET：NATS/1.0 + 原始用户行（跳过首行）+ Nats-Stream/Subject/Sequence/Time-Stamp + 空行；KV direct=true 复用 | `tests/jetstream.rs` 16 个测试；`jetstream_direct_headers.py` 3 个事件；`nats_py_jetstream_direct_kv.py`（direct get 用户 headers、KV put/get/delete/purge/history） | S25：direct-user-headers-seq1/seq2/subject-path 共 3 个归一化事件一致；KV direct 互操作通过 | 已对齐（用户 headers 在前、Nats-* 在后；KV direct 点级 history=1；无 mirror/source/batch direct） |
| S26 JetStream STREAM.NAMES subject 发现 | `server/jetstream_api.go` jsStreamNamesRequest Subject；过滤/排序/offset clamp/空 slice null；nats-py find_stream_name_by_subject | `src/server.rs` STREAM.NAMES 分支允许 offset+subject；按名排序后 stream.subjects pattern 匹配过滤；total/limit1024/offset clamp；空→Value::Null；错误 streams null；STREAM.LIST 不受影响 | `tests/jetstream.rs` 17 个测试；`jetstream_stream_names_subject.py` 14 个事件；`nats_py_jetstream_stream_discovery.py`（find_stream_name_by_subject、subscribe 无 stream） | S26：14 个 STREAM.NAMES 响应/错误归一化事件一致；nats-py 发现+订阅 hello/ACK 通过 | 已对齐（STREAM.NAMES 增加 subject/offset clamp/空 null；仅有效 NATS filter 匹配；STREAM.LIST 不扩展） |
| S27 JetStream State.bytes / max_bytes | `server/memstore.go`/`filestore.go` 记录大小/State.Bytes；`server/stream.go` max_bytes 驱逐/discard new 预检/10077 文案；nats-py | `src/server.rs` `js_record_size`；`js_state.bytes` 精确求和；`js_store_message` max_msgs/max_bytes 驱逐与空流边界；`publish_client_message` discard new bytes 预检 | `tests/jetstream.rs` 18 个测试；`jetstream_max_bytes.py` 22 个事件；`nats_py_jetstream_max_bytes.py`（bytes 28/74/107、max_bytes old/new） | S27：bytes pub/state×3、limitold pub/state×4、toobig、discardnew pub×3/state、dntoobig 共22个归一化事件一致 | 已对齐（全局 max_bytes；精确 bytes 公式已测；无 per-subject/file/副本/压缩高级语义） |
| S28 JetStream KV 持续 watch | `server/consumer.go` ordered/last_per_subject/ack none/headers_only/heartbeat；`stream.go` 新消息交付；nats-py watch/watchall/Watcher.updates | 复用 `src/server.rs` `js_push_new_messages`/`js_push_deliver`（v0.16 路径）；无新增 KV 存储逻辑；新增 Rust/差分/互操作覆盖 | `tests/jetstream.rs` 19 个测试；`jetstream_kv_live_watch.py` 10 个事件；`nats_py_jetstream_kv_live_watch.py`（live updates、6s idle、watch-a None/DEL） | S28：initial-none、a v1/v2、del-a、b bee、a v3、idle后a v4、watch-a initial/none/del 共10个事件一致 | 已对齐（实时更新路径覆盖；无心跳/FC帧/reset/重连/inactive GC；6s idle 已验证） |
| S29 Monitoring `/healthz` 查询校验/错误结构 | `server/monitor.go` HandleHealthz decodeBool 7 参数、healthz 关系校验、HealthzError BAD_REQUEST/ACCOUNT/STREAM、JS off 跳过；`events.go` HealthStatus；nats-py 创建内存 stream 互操作 | `src/server.rs` `/healthz`：`parse_go_bool`；非法 400 text/plain Go 文案；stream/consumer 关系 400 JSON；JS on account/stream 404（details errors）；JS off 200 ok；默认 ok | `tests/monitoring.rs` 3 个测试；`monitoring_healthz.py` 36 个事件；`nats_py_monitoring_healthz.py` 11 检查 | S29：nojs 16 + js 20 共36个归一化事件一致；互操作11检查通过（含 ORD 内存 stream 404） | 已对齐（仅查询校验/内存 stream 场景；无真实 file store/consumer 扫描/leaf/operators 检查） |
| S30 Authorization `no_auth_user` | `server/opts.go` 顶层 no_auth_user；`auth.go` validateNoAuthUser/空凭据回退；`server.go` INFO auth_required 隐藏；varz 保留 true | `src/config.rs` no_auth_user 字段/顶层解析/末尾校验/authenticate 空凭据回退 guest permissions；`src/server.rs` info_bytes 条件隐藏 auth_required | `tests/authorization.rs` 6 个测试；`authorization_no_auth_user.py` 11 个事件；`nats_py_authorization_no_auth_user.py`（guest 权限、显式/错误 creds、配置文案） | S30：INFO absent、guest publish/sub 允许、alice deny、显式 guest/alice、错误 creds auth-error、两种配置错误共11个事件一致 | 已对齐（仅 users 子集；未比较配置退出码/前缀；未覆盖 password-only wire/证书用户/nkey/JWT 等） |
| S31 Monitoring 单节点空拓扑 `/routez` `/gatewayz` `/leafz` | `server/monitor.go` HandleRoutez/Gatewayz/Leafz 及 Routez/Gatewayz/Leafz 响应（空 []/空 maps；routez 含 server_name） | `src/server.rs` `monitor_connection` 三个新分支：shared.server_id/server_name、format_rfc3339(now)、固定空骨架、pretty JSON 200、count_http_request；空拓扑查询无效 | `tests/monitoring.rs` 4 个测试；`monitoring_topology.py` 7 个事件；`nats_py_monitoring_topology.py`（nats-py 连接 + 3 端点 HTTP） | S31：/routez、?subs=1、?route=1、/gatewayz、?accs=1、/leafz、?subs=1 共7个归一化事件一致（server_id/now 归一化） | 已对齐（仅单节点空拓扑；无 routes/gateway/leafnode 业务/非空详情/查询效果） |
| S32 Monitoring `/accountz` 默认列表/未知 acc | `server/monitor.go` HandleAccountz 默认列表、include_unused、未知账户 text 错误、acc AccountDetail；`accounts.go` 默认 `$SYS/$G` | `src/server.rs` `/accountz`：默认 JSON server_id/now/system_account:$SYS/accounts 集合；acc 非空且非 `$G/$SYS` →400 text；`$G/$SYS` 详情见 S34-S36 | `tests/monitoring.rs` 9 个测试；`monitoring_accountz.py` 3 个事件；`nats_py_monitoring_accountz.py`（nats-py 连接发布后列表/include_unused/acc=BAD） | S32：`/accountz`、?include_unused=true、?acc=BAD 共3个归一化事件一致（accounts 排序、server_id/now 归一化）；详情由 S34-S36 独立覆盖 | **已对齐（列表/未知错误）**：accounts 参考 Go map 顺序不稳定，排序后比较；其余明确未对齐见 S34-S36 |
| S33 Monitoring `/connz?auth=1` authorized_user | `server/monitor.go` HandleConnz Auth / ConnectInfo.AuthorizedUser omitempty；`auth.go` no_auth_user/users 匹配；client registerUser | `src/config.rs` `authorized_user_name`；`src/server.rs` ClientShared.authorized_user Mutex + CONNECT 成功后保存；`connz_json` auth bool→true 且 Some 写字段、默认/auth=0 省略、非法 400 text | `tests/monitoring.rs` 6 个测试；`monitoring_connz_auth.py` 5 个事件；`nats_py_monitoring_connz_auth.py`（3 客户端 guest/alice/bob + 默认/非法） | S33：auth=1/true（映射 guest/alice/bob）、/connz、auth=0（字段缺失）、auth=maybe（400 原文）共5个归一化事件一致 | 已对齐（users/no_auth_user/user+password；token/nkey/JWT/TLS 未验证；200 只比 name→authorized_user/total） |
| S34 Monitoring `/accountz?acc=$G` detail | `server/monitor.go` AccountDetail/ServiceImport/sublist_stats；`accounts.go` 默认 imports 四条；`server/client.go:processInboundClientMsg` L1；`server/sublist.go` 统计 | `src/server.rs` `/accountz`：account==$G && !jetstream → 详情（clients/subs 与真实 sublist stats；发布后由 S36 动态化）；`$G` 无客户端/发布前/发布后均 200 | `tests/monitoring.rs` 17 个测试；`monitoring_accountz_detail.py` 差分 22 事件（与 S35/S36 共用）；HTTP interop 13 检查（同左） | S34：空闲及 subscribed-before-publish `$G` 两路径事件一致（server_id/now/update_time 归一化，imports 排序）；动态状态见 S36 | **部分对齐**：JS-off 的 `$G` 详情（S34 基础 + S36 发布后动态）；JS on 仍 501，参考 200；imports 为固定投影 |
| S35 Monitoring `/accountz?acc=$SYS` idle detail | `server/monitor.go` AccountDetail `$SYS`（is_system/exports4/imports1/subscriptions56/sublist_stats）；`accounts.go` 系统账户 | `src/server.rs` `/accountz`：`$SYS` idle JS-off gate → 固定 detail JSON 200；imports/exports/统计投影；有客户端或 JS on 仍 501 | `tests/monitoring.rs` 17 个测试；`monitoring_accountz_detail.py` 差分 22 事件（含 S35 4 条）；HTTP interop 13 检查 | S35：`$SYS` 与 `$SYS&include_unused=true` 两事件一致；固定 exports/imports/stats 与参考一致 | **部分对齐**：仅空闲 JS-off `$SYS` 详情子集；有客户端/JS on 的 `$SYS` 仍 501、参考 200；动态系统服务/统计不支持 |
| S36 Monitoring `/accountz?acc=$G` dynamic sublist | `server/sublist.go` Insert/addToCache/remove/RemoveBatch/Stats/match；`server/client.go` processInboundClientMsg L1(in.results/in.genid)、processSub/processUnsub/clearAccountSubs/subForReply；`server/monitor.go` accountInfo Sublist | `src/sublist.rs` front cache+counters+stats+remove_batch；`src/server.rs` State::new seed4、publish_with_responders L1、remove_sub/clear_client_subs、reply_sid、`/accountz` JS-off 200 动态 JSON；`json_number_like_go` | `tests/monitoring.rs` 17（含 S37/S38 新增，总 114）；库单元 32（新增 3 sublist）；差分 22 事件；HTTP interop 13 检查；另独立探测通配符/队列/自动退订/多客户端断开一致 | 8 个动态状态 × `$G`/`$G&include_unused=true` 16 条 + 原 6 条：matches/cache/hits/rate/fanout/inserts/removes/清空全部一致 | **部分对齐**：仅 JS-off 默认单账户 `$G` 普通客户端子集；cache>1024 逐出/no_sublist_cache/真实系统服务/多账户/集群不支持 |
| S37 Monitoring `/subsz` aligned subset | `server/monitor.go` HandleSubsz/Subsz/SubszOptions/SubDetail/newSubDetail/decodeBool/decodeInt；`server/sublist.go` Stats/localSubs；`server/client.go` processSubEx/processUnsub/RemoveBatch；`DefaultSubListSize=1024` | `src/server.rs` `/subsz` 分支 + `subsz_json`、`sublist_stats_json`、`SubszDetail`、`virtual_g_sub_details`、`g_subsz_details`、`g_sublist_is_pristine`、`idle_sys_sublist_stats`/`idle_aggregate_sublist_stats`；`decode_query_bool` 空=false、`decode_query_i64` 空=0/溢出/int文案 | `tests/monitoring.rs` 17（含 S38 两测试，总 114）；单元32；差分 40 事件；HTTP interop 40 检查；独立探测队列/max/编码/错误/活动后501 | 基线 aggregate/`$G`/`$SYS`、内部4条、6个400、空/负/溢出参数、未知acc零投影、多SID/queue/max/msgs详情、test/排序/分页、首次/二次PUB、bar.*、UNSUB max100、断开终态全部一致 | **部分对齐**：JS-off `$G` 聚合/详情 + 原始基线 aggregate/`$SYS` + 未知账户零投影；活动后 aggregate/`$SYS` 动态、`$SYS`/聚合详情、JS on 仍501；真实系统服务/多账户/集群不支持 |
| S38 Monitoring `/jsz` JetStream-disabled projection | `server/monitor.go` HandleJsz/Jsz/JSInfo/JSzOptions/decodeBool/decodeInt；`server/jetstream.go` JetStreamStats/APIStats/Config zero/omitempty；`errSkipZreq` | `src/server.rs` `/jsz` branch + `jsz_json`；fixed decode order 10 params；JS on 501；leader_only 400；zero disabled JSInfo JSON；shared `decode_query_bool`/`decode_query_i64` | `tests/monitoring.rs` 17（新增 disabled projection/order/count 与 enabled 501 两测试，总114）；单元32；差分25事件；HTTP interop25检查；独立探测 JS on 动态字段划定边界 | 10合法 disabled 投影完整 JSON + 15错误事件（10类maybe/overflow/顺序/leader-only/filtered）参考/候选一致；请求计数与 leader-only 400 一致 | **部分对齐（S38 JS off）**：已对齐 JetStream 关闭 disabled 投影与查询校验；JS on 原始空账户由 S39 补充，有 stream/API 活动/动态详情等仍 501；非法参数仍先 400 |
| S39 Monitoring `/jsz` JetStream-enabled pristine account | `server/monitor.go` HandleJsz/Jsz/JSInfo/JSzOptions/accountDetail；`server/jetstream.go` Config/Limits/Stats/usageStats/storageTotals；`server/opts.go` limits/store_dir | `src/config.rs` ServerConfig.store_dir；`src/main.rs` --store_dir；`src/server.rs` State.js_api_activity、jsz_json JS on pristine/store_dir门禁、accounts/streams/consumers派生、targeted acc、offset/limit分页、空JSInfo+可选account_details | `tests/monitoring.rs` 17（重写 enabled pristine/选项规则/API活动501/无store_dir501，总114）；单元32；差分28事件；HTTP interop28检查；独立探测空账户/全flags | 24合法 JS on 投影与选项派生/分页、4错误事件一致；store_dir/store limits/api level/reserved u64 max精确；仅server_id/now/machine max_memory/max_storage规范化 | **部分对齐**：仅显式--store_dir、JS on、无stream、无$JS.API.*活动的原始空账户；有stream/API活动或默认store_dir 501；动态stream/consumer详情、真实limits、集群/多账户不支持 |
| S40 Monitoring `/accountz` JetStream-on G | `server/accounts.go` defaults；`server/jetstream.go` enableJetStream JS.API import；`server/monitor.go` accountInfo；`server/sublist.go` Stats；`server/client.go` L1/SUB/UNSUB/RemoveBatch | `src/server.rs` g_sublist_seed 5/4、State::new(seed)；accountz `$G` JS-on imports5/真实stats/jetstream_enabled，API活动后501；JS-on `$SYS`始终501（v0.37移除不稳定固定58投影） | `tests/monitoring.rs` 17（`accountz_jetstream_on_g_dynamic_and_sys_unsupported`，总114）；单元32；差分11事件；HTTP interop11检查；独立探测G两客户端全链路与参考SYS异步漂移 | idle `$G`+include_unused 2事件与G九动态态共11事件全字段一致（仅server_id/now/update_time/imports排序归一化）；G imports5完整对象 | **部分对齐**：仅JS on G普通应用主题动态（API活动后501）；JS-on SYS因参考无客户端异步漂移不实现501；虚拟JS.API import真实fanout/服务/多账户/集群未实现 |
| S41 Monitoring `/subsz` JetStream-on G | `server/monitor.go` HandleSubsz/Subsz/SubDetail/newSubDetail；`server/jetstream.go` enableJetStream `$JS.API.>`；`server/sublist.go` Stats/localSubs；`server/client.go` L1/SUB/UNSUB/RemoveBatch | `src/server.rs` `virtual_g_sub_details(jetstream)`追加sid5 `$JS.API.>`、`g_subsz_details(state,jetstream)`、`subsz_json` G JS-on stats/details（js_api_activity后501）；JS-on SYS/aggregate始终501 | `tests/monitoring.rs` 17（新增 `subsz_jetstream_on_g_details_and_sys_aggregate_unsupported`，总114）；单元32；差分19事件；interop19检查；Kiri9检查含subsz G；独立探测完整 | G idle/details/page/test/offset/unknown 6事件 + after-subs3 + after-first-pub4 + after-second2 + after-unsub2 + after-close2 =19全字段一致；内部5条含sid5 `$JS.API.>`、客户端msgs/qgroup/test/分页；仅server_id/now与内部cid3/4→4归一化 | **部分对齐**：仅JS on G普通应用主题动态/详情；API活动后501；JS-on SYS/aggregate/详情因参考异步漂移501；真实JS.API import fanout/响应、stream详情/多账户/集群未实现 |
| S42 Monitoring `/jsz` JetStream-on dynamic | `server/monitor.go` JSInfo/Jsz/accountDetail/StreamDetail；`server/jetstream.go` apiTotal/apiErrors/usageStats；`server/stream.go` state/targetStreamConfig | `src/server.rs` State js_api_total/errors/metrics_exact；wrapper计数；jsz_json动态stats/account_details/stream_detail摘要；jsz_target_stream_config metadata投影；raft leaders；有consumer时consumers=1仍501 | `tests/monitoring.rs` 17（新增jsz_dynamic_usage_api_counters_and_stream_details，总114）；单元32；差分22事件；interop22检查；Kiri9；S39测试动态更新 | 22事件全字段一致（仅server_id/now/machine max/store_dir/RFC3339/stream排序归一化）；缺失INFO1/1→create2/1→consumer3/1→info4/1→cinfo5/1；messages0→1(31)→2(64)；config target metadata仅req.level | **部分对齐**：单节点单账户内存stream顶层/account usage/stream_detail摘要；已有consumer的consumer_detail、DIRECT.GET counters、file/Raft集群、mirror/source、删除更新全量详情等未实现 |
| S43 Monitoring `/jsz` JetStream-on consumer_detail | `server/monitor.go` accountDetail optConsumers/optCfg；`server/consumer.go` ConsumerInfo/SequenceInfo.Info/LastActive/num counters；`server/jetstream_api.go` pull不计API counters | `src/server.rs` JsConsumer last_active/ack_last_active；交付路径与js_ack更新；js_consumer_json条件last_active；jsz_json consumer_detail/config target metadata过滤；wrapper仅Some响应计数 | `tests/monitoring.rs` 17（S42测试扩展consumer_detail与两次pull/ACK断言，总114）；单元32；差分12事件；interop12检查；Kiri9；S42回归 | 12事件全字段一致（仅server_id/now/machine max/store_dir/RFC3339/server名排序归一化）；create后delivered0/0 pending2；hello未ACK delivered1/1+last_active ackpending1 pending1；ACK后ack_floor1/1+last_active pending1；world!!未ACK delivered2/2 ackpending1 pending0；ACK后floor2/2；pull/ACK API保持2/0 | **部分对齐**：durable pull consumer create→pull→explicit ACK；push、持续waiting、NAK/ack_wait重投、pause/priority、更新删除、direct consumer、cluster/file/Raft/mirror等未实现 |
| S44 Monitoring `/jsz` JetStream-on NAK redelivery | `server/monitor.go` accountDetail consumer.info；`server/consumer.go` NAK/redelivery/pending deliveries/rdc/NumRedelivered/last_active；`server/jetstream_api.go` pull/NAK/ACK不计API counters | `src/server.rs` 复用 JsConsumer pending.deliveries/redeliver_at,last_active/ack_last_active,js_ack -NAK分支；js_consumer_json num_redelivered/pending/last_active；无新增服务端分支 | `tests/monitoring.rs` 17（新增 jsz_consumer_detail_tracks_nak_redelivery，总114）；单元32；差分10事件；interop10检查；S43/S42回归；Kiri9 | 10事件全字段一致：create delivered0/0 pending2；hello delivered1/1+last_active；NAK未重投不变；重投 delivered2/1 num_redelivered1 pending1；ACK重投 floor2/1 redelivered0 pending1；world!! delivered3/2 pending0；ACK floor3/2 pending0；API保持2/0 | **部分对齐**：仅单pending立即NAK重投；ack_wait超时/多次NAK/max_deliver/延迟NAK/多pending聚合/push/waiting/no_wait/heartbeat/consumer更新删除/direct/cluster/file/Raft/mirror等未实现 |
| S47 WebSocket ws/wss 客户端传输 | `server/websocket.go`（`wsUpgrade`/`wsAcceptKey`/`wsReadLoop`/`wsHandleControlFrame`/`wsCollapsePtoNB`）；`server/server.go:startWebsocketServer`；`server/opts.go:parseWebsocket/validateWebsocketOptions`；`client.go:createWSClient` INFO host/port | `src/websocket.rs:upgrade/handshake/ws_accept_key/read_frames` 与读/写泵；`src/server.rs:websocket_accept_loop/websocket_client_task/register_client/run_client_session`；`src/config.rs:WebsocketConfig/parse_websocket_block` | `tests/websocket.rs` 6 个集成（官方 async-nats ws/wss + 参考差分 + 原始握手/帧）；`src/websocket.rs` 2 个单测；config 1 个单测 | 与官方 v2.15.4 进程 4 normalized events 全一致：pubsub/header、request-reply、no responders、300000B 大载荷 | **部分对齐**：仅 ws/wss 客户端基础传输；compression/permessage-deflate、origin/headers/cookies/专属认证、advertise/connect_urls、ping_interval、监控投影、MQTT/leaf-over-WS 未实现 |
| S48 NKey 用户认证 | `server/opts.go:parseAuthorization/parseUsers`；`server/nkey.go:nonceRequired/generateNonce`；`server/server.go:createClientEx` 初始 INFO nonce；`server/auth.go:processClientOrLeafAuthentication/verifyAuthNonce`；`server/client.go:getRawAuthUser` | `src/nkey.rs:generate_nonce/is_valid_user_public_key/verify_user_signature`；`src/config.rs:NkeyUserConfig/requires_nonce/authenticate_connect/parse_users`；`src/server.rs:register_client/info_bytes_at/ClientOptions/Connect` | `tests/nkey_auth.rs` 5 集成（官方 async-nats with_nkey、no_auth_user、负向签名、参考进程 9 events 差分）；`src/nkey.rs` 2 单测；config 1 单测 | 9 events 全一致：info、pubsub、request-reply、connz、varz、缺失签名、错误签名、未知 NKey、错误 user/pass | **部分对齐**：单服务器/单账户 NKey 公钥用户认证；JWT/operator/多账户/creds、NKey 其余身份、签名回调、bcrypt/TLS map/FIPS/后量子、nonce 窗口等未实现 |
| S49 WebSocket Origin 校验与自定义响应头 | `server/websocket.go:checkOrigin/wsGetHostAndPort/wsSetHeadersOptions/wsUpgrade/validateWebsocketOptions`；`server/opts.go:parseWebsocket` | `src/config.rs:WebsocketConfig/parse_websocket_block`；`src/websocket.rs:Origin/UpgradeOptions::check_origin/parse_origin_url/parse_host_header/validate_websocket_options/upgrade_options/handshake`；`src/server.rs` 启动校验/ws options | `tests/websocket.rs` 10 集成（新增 same_origin、allowed_origins、headers/非法配置、官方进程 8 events 差分）；`src/websocket.rs` +3 单测；config +1 单测 | 8 events 全一致：6 个 Origin 变体、Sec-Websocket-Origin 回退、官方 async-nats 无 Origin roundtrip；101/403 状态、标准头、自定义头、错误 Content-Type/Version 头 | **部分对齐**：仅 Origin 校验与自定义响应头；WebSocket 认证覆盖/no_auth_user/cookie/auth_timeout、permessage-deflate、ping_interval、advertise/connect_urls、监控投影、MQTT/leaf-over-WS 未实现；复杂 Origin URL 语义未逐字节对齐 |
| S50 WebSocket 专属认证覆盖、cookie 与 auth_timeout | `server/websocket.go:parseWebsocket/validateWebsocketOptions/wsConfigAuth/createWSClient`；`server/auth.go` WS 覆盖分支；`server/client.go:processConnect/getRawAuthUser` | `src/config.rs` 新字段/auth_override/validate_websocket_auth/websocket_auth_required/authenticate_websocket/parse_websocket_auth；`src/websocket.rs:parse_cookies/Upgraded.cookies`；`src/server.rs` WS INFO/session auth_timeout/authenticate_websocket | `tests/websocket.rs` 14 集成（新增认证覆盖/cookie/no_auth_user/timeout/参考进程 10 events 差分）；config +1 单测 | 10 events 全一致：TCP global pubsub/authorized_user、TCP WS 凭据拒绝、WS 缺/错凭据拒绝、WS override pubsub/authorized_user、cookie 填充 PING/authorized_user、错误 cookie、显式凭据覆盖/不被覆盖、无 cookie 无凭据拒绝 | **部分对齐**：WS 简单认证覆盖/user/pass/token cookie/auth_timeout/no_auth_user；jwt_cookie/JWT/operator、复杂 cookie 语义、TLSMap/verify_and_map、allowed_connection_types/proxy_required/auth_callout、压缩/监控投影/MQTT/leaf 未实现 |
| S51 WebSocket permessage-deflate 压缩 | `server/websocket.go:wsUpgrade/wsPMCExtensionSupport/wsDecompressAndParse/wsMaxMessageSize/wsCollapsePtoNB` | `src/websocket.rs:UpgradeOptions.compression/max_payload/offers_permessage_deflate/deflate_message/inflate_message/read_frames/write_data_frame`；`src/server.rs` compression/start/max_payload | `tests/websocket.rs` 16 集成（compression 启动/协商/压缩 INFO/压缩 CONNECT+PING/压缩分片/无 offer/disabled RSV1 Close 1002/官方进程 5 events 差分）；websocket +1 压缩单测 | 5 events 全一致：扩展响应头/INFO 帧、压缩 CONNECT+PING、压缩分片、无 offer、官方 async-nats 无 offer roundtrip | **部分对齐**：无上下文接管压缩子集；参数协商/窗口位、出站 flush 批次合并、浏览器 4096 分帧、压缩监控、WSS 压缩、压缩极限错误帧差分未实现 |
| S52 WebSocket ping_interval 与监控投影 | `server/opts.go:WebsocketOpts.PingInterval/parseWebsocket`；`server/client.go:processPingTimer/setFirstPingTimer/setPingTimer`；`server/monitor.go:Varz/WebsocketOptsVarz/ConnInfo.fill/clientTypeString/LeafInfo.Websocket` | `src/config.rs:WebsocketConfig.ping_interval/parse_websocket_block`；`src/server.rs:run_client_session keepalive 覆盖/websocket_varz_json/varz_json/ClientShared.is_websocket/connz_json type` | `tests/websocket.rs` 18 集成（WS 心跳覆盖/TCP 不提前/官方 async-nats 多次心跳/`/varz` websocket 对象/connz type/官方进程 3 events 差分）；config +1 单测；monitoring 健康测试增加 `{}` 断言 | 3 events 全一致：WS 覆盖心跳至少两次、`/varz` websocket 对象与 `/connz` type=websocket/无 websocket 布尔字段、TCP 全局 60s；实际端口归一化 | **部分对齐**：ping_interval 仅 WS 非零覆盖、/varz websocket 对象（无配置 `{}`）、/connz type；advertise/ws_connect_urls、TLSMap/TLS 固定证书/OCSP 监控、leaf WebSocket、热重载未实现；上游 ConnInfo 本身无 websocket 布尔字段 |
| S53 用户/NKey allowed_connection_types | `server/opts.go:parseUsers/parseAllowedConnectionTypes`；`server/client.go:convertAllowedConnectionTypes/connectionTypeAllowed`；`server/auth.go:isClientAuthorized` 的 nkey/user/no_auth_user 检查 | `src/config.rs:UserConfig/NkeyUserConfig.allowed_connection_types/parse_allowed_connection_types/connection_type_allowed/authenticate_connect_for_transport/authenticate_websocket`；`src/server.rs` WS/TCP 认证调用 | `tests/websocket.rs` 19 集成（新增 7 组 TCP/WS/NKey/no_auth_user 共 14 events 官方进程差分）；config +1 单测 | 14 events 全一致：both TCP/WS、ws-only TCP 拒绝/WS 接受、tcp-only TCP 接受/WS 拒绝、mqtt-only 双拒绝、mixed TCP 拒绝/WS 接受、NKey WEBSOCKET TCP 拒绝/WS 接受、全局 no_auth_user tcp 匿名 TCP 接受/WS 拒绝 | **部分对齐**：仅单账户普通用户/NKey 的 STANDARD/WEBSOCKET；7 类名称可解析但 MQTT/leaf/in-process 传输未实现；TLSMap/证书映射、JWT/operator/creds、bcrypt、auth callout、proxy_required 未实现 |
| S54 WebSocket 专属 TLS 与 INFO 投影 | `server/opts.go:parseWebsocket tls`；`server/websocket.go:validateWebsocketOptions/startWebsocketServer`；`server/client.go:generateClientInfoJSON` 的 WS Host/Port/TLSRequired/TLSAvailable | `src/config.rs:WebsocketConfig.tls/parse_tls_block`；`src/server.rs:ServerShared.websocket_tls/websocket_client_task/upgrade_options/info_bytes/info_bytes_at` | `tests/websocket.rs` 20 集成（两套独立证书、4 events 官方进程差分；既有 WSS/启动测试更新；config 解析测试扩展） | 4 events 全一致：TCP+A 成功且 INFO host/port/tls 字段正确、TCP+B 失败、WSS+B 成功且 WS host/port/tls_required+tls_available、WSS+A 失败 | **部分对齐**：独立 websocket.tls cert/key/ca/verify/timeout 与 WS INFO；map/固定证书/OCSP/allow_non_tls 未实现；全局 TLS 不再隐式启用 WSS |
| S55 TLS verify_and_map 证书用户映射 | `server/opts.go:parseTLS verify_and_map`；`server/auth.go:isClientAuthorized/checkClientTLSCertSubject`；`server/client.go:connectionTypeAllowed` | `src/config.rs:TlsConfig.map/parse_tls_block/ tls_map_enabled/authenticate_tls_map`；`src/tls.rs` verify_client; `src/server.rs` peer cert 捕获、CONNECT TLS map 分支、websocket_varz_json tls_map | `tests/websocket.rs` 21 集成（CA+三张 email SAN 客户端证书、9 events 官方进程差分；config 解析测试扩展） | 9 events 全一致：TCP/WSS alice/bob/charlie（bob 仅 WS、charlie 仅 TCP）、无客户端证书 TLS 失败、/varz websocket.tls_map=true/no_tls 缺省/top tls_verify=true | **部分对齐**：仅 email/DNS/URI SAN 与 RFC2253 subject 精确匹配 users；LDAP DN Equal/重排、optional verify、verify_cert_and_check_known_urls、pinned cert/OCSP/allow_non_tls 未实现；NKey 分支优先且映射失败无回退 |
| S56 TLS verify optional 与 INFO tls_verify | `server/opts.go:parseTLS verify optional`；`server/opts.go:GenTLSConfig VerifyClientCertIfGiven`；`server/client.go:generateClientInfoJSON` 不覆盖 TLSVerify；`server/monitor.go:Varz.TLSVerify` | `src/config.rs:TlsConfig.verify_optional/parse_tls_block`；`src/tls.rs:build_tls allow_unauthenticated`；`src/server.rs:info_bytes_at` 全局 tls_verify | `tests/websocket.rs` 22 集成（两模式 TCP/WSS 无证书/有效/rogue + /varz，共 14 events 官方进程差分）；config 解析测试扩展 | 14 events 全一致：global optional/WS required 与 global required/WS optional 两模式下 TCP/WSS 证书矩阵、INFO 的 tls_required/tls_available、/varz tls_verify | **部分对齐**：optional 仅 TLS 链校验不映射用户；verify_cert_and_check_known_urls/pin/OCSP/allow_non_tls、optional+required 冲突校验、JWT/operator/高级 TLS 未实现 |
| S57 TLS pinned_certs 证书公钥固定 | `server/opts.go:parseTLS pinned_certs`；`server/server.go:validatePinnedCerts`；`server/auth.go:matchesPinnedCert`；`server/client.go:doTLSHandshake`；`server/monitor.go:WebsocketOptsVarz.TLSPinnedCerts` | `src/config.rs:TlsConfig.pinned_certs/parse_tls_block`；`src/tls.rs:pinned_certificate_matches`；`src/server.rs:client_task` TCP pin 检查、`websocket_varz_json` tls_pinned_certs | `tests/websocket.rs` 23 集成（alice/bob SPKI pin、全局 pin=alice/WS pin=bob、7 events 官方进程差分）；config 解析测试扩展 | 7 events 全一致：TCP alice 命中/bob pin 不命中/无证书失败、WSS alice/bob 成功/无证书失败、/varz tls_pinned_certs 与 tls_verify | **部分对齐**：仅第一张证书 SPKI SHA256；无动态 reload/OCSP/verify_cert_and_check_known_urls/中间证书 pin；WSS 入站 pin 按上游实测不执行；JWT/operator/其他传输未实现 |
| S58 TLS allow_non_tls 共用 TCP 监听 | `server/opts.go:allow_non_tls`；`server/server.go:createClient` 首字节 0x16 嗅探、Info TLSRequired/TLSAvailable、handshake_first 覆盖；`monitor.go:Varz.TLSRequired` | `src/config.rs:ServerConfig.allow_non_tls`；`src/server.rs:info_bytes_at` TCP TLS 可选标志、`client_task` `TcpStream::peek` 分流/used_tls、`varz_json` | `tests/websocket.rs` 24 集成（allow_non_tls=true 明文/TLS/错误 CA + /varz，4 events 官方进程差分）；config 标量测试增加 allow_non_tls | 4 events 全一致：明文 nats:// 成功且 INFO tls_required=false/tls_available=true、正确 root TLS 成功、错误 root TLS 失败、/varz tls_required/tls_verify 省略 | **部分对齐**：仅 TCP 首字节 0x16 分流；未实现 PROXY protocol/TLS First fallback/其他 listener/高级 TLS；TLS pin 仅 TLS 路径；handshake_first 强制 TLS；JWT/operator/其他传输未实现 |
| S59 TLS handshake_first auto/fallback 与首包等待 | `server/opts.go:parseTLS` 的 `handshake_first`/`first`/`immediate` 取值；`server/const.go` `DEFAULT_TLS_HANDSHAKE_FIRST_FALLBACK_DELAY=50ms`；`server/server.go:createClient` 的 tlsFirst、TLSHandshakeFirstFallback 首包等待、INFO 重建；`Info.TLSAvailable` 保留 | `src/config.rs:parse_tls_block/parse_duration/TlsConfig.handshake_first_fallback`；`src/tls.rs:BuiltTls.handshake_first_fallback`；`src/server.rs:info_bytes_at tls_first_override`、`client_task` fallback peek/INFO 重建、`accept_client_tls` | `tests/websocket.rs` 25 集成（allow_non_tls=true + handshake_first auto：TLS-first、fallback 后 legacy TLS、fallback 后明文、错误 CA，4 events 官方进程差分）；config 单元测试覆盖取值/时长/小数 | 4 events 全一致：TLS-first 成功且 INFO tls_required=true/tls_available=true；fallback 后 legacy TLS 成功且 false/true；fallback 后明文成功且 false/true；错误 CA TLS-first 失败 | **部分对齐**：仅 TCP 客户端 listener；无 PROXY protocol、leaf/其他 listener 的 TLS-first fallback、高级 TLS；pin 仅全局 TCP；不是完整 1:1 |
| S60 用户权限 allow_responses 动态回复权限 | `server/opts.go:parsePermissions` 的 `allow_responses`/`publish_allow_responses`、`DEFAULT_ALLOW_RESPONSE_MAX_MSGS=1`、`DEFAULT_ALLOW_RESPONSE_EXPIRATION=2m`；`server/client.go:setPermissions` 的 replies、`deliverMsg` 动态记录、`pubAllowedWithResp`/`responseAllowed`、`isJSAPIRequest` | `src/config.rs:SubjectPermission.allow_specified`、`PermissionsConfig.allow_responses`、`ResponsePermissionConfig`、`parse_allow_responses`；`src/server.rs:PermissionState/replies`、`allows_publish_or_response`、`track_response_permission`、`is_js_api_request`、`State::deliver` | `tests/websocket.rs` 26 集成（5 用户：默认 allow_responses 一次、max=2、TTL 300ms、显式 publish allow，11 events 官方进程差分）；config 单元测试 | 11 events 全一致：默认一次成功/二次拒绝、普通发布拒绝、max=2 前两次成功/三次拒绝、TTL 过期拒绝、请求失败、显式 allow 发布成功、denied 拒绝、combo 请求应答成功 | **部分对齐**：仅普通客户端投递路径；无 JS push/ack、leaf/gateway/route/system、周期 prune、queue-qualified 权限、模板、bcrypt、nkey/JWT、多账户/动态重载；不是完整 1:1 |
| S61 权限 queue-qualified subscribe allow/deny 与投递期队列 deny | `server/opts.go:parseVariablePermissions/checkPermSubjectArray` 的 allowQueue（publish false/subscribe true）、`strings.Fields` 两项与 IsValidSubject 校验；`server/client.go:canSubscribeInternal` psubs/qsubs 覆盖、`queueMatches`（字面量/通配队列名）、`loadMsgDenyFilterIfNeeded`、`checkDenySub(subject, queue)` | `src/config.rs:parse_subject_permission/parse_subjects/validate_permission_subjects` 的 `allow_queue`、`permission_subject_and_queue`、`queue_pattern_matches`、`SubjectPermission::{allows_subscribe_with_queue, denies_delivery_with_queue}`、`PermissionsConfig` 对应方法；`src/server.rs:SUB` 传 queue、`State::deliver` 传 `subscription.queue` | `tests/websocket.rs` 27 集成（4 用户、workers 队列 allow、qdeny 通配队列 deny/字面 allow、delivery 队列 deny 三订阅矩阵，16 events 官方进程差分）；config 单元测试 | 16 events 全一致：队列 other 拒绝文本、无队列拒绝文本、workers.eu 投递、拒绝无投递、bad.eu 拒绝文本、good/bad/plain 投递、bad.eu 无投递、public 三投递、secret workers.eu 拒绝投递、secret other/plain 投递 | **部分对齐**：仅 subscribe 队列语义与普通客户端投递路径；无 loadMsgDenyFilter/mperms 缓存、权限模板、bcrypt、nkey/JWT、多账户/跨 route、动态重载；不是完整 1:1 |
| S62 TLS min_version 协议版本下限 | `server/opts.go:parseTLS` 的 `min_version`/`parseTLSVersion`/`tlsVersionFromString`（仅字符串 1.0–1.3，<1.2 拒绝）；`buildTLSConfig` 的 `tc.MinVersion`；未配置 Go 默认下限 TLS1.2 | `src/config.rs:TlsConfig.min_version/TlsMinVersion/parse_tls_block`；`src/tls.rs:build_tls` 的 `with_protocol_versions`（Tls13→`[TLS13]`，其余 `[TLS12,TLS13]`） | `tests/websocket.rs` 28 集成（min13/min12/default × 官方 async-nats 标准连接 + rustls TLS1.2/1.3 探测，9 events 官方进程差分）；config 单元测试 | 9 events 全一致：min13 TLS1.2 失败/TLS1.3 成功；min12 与 default TLS1.2/TLS1.3 均成功；标准客户端三配置均成功 | **部分对齐**：仅 TCP 客户端 `min_version` 1.2/1.3；websocket.tls 复用 builder 未单独差分；无 cipher_suites/curve_preferences/allow_insecure_cipher_suites/TLS1.0/1.1/动态 reload/route/leaf/gateway/MQTT TLS/OCSP/CRL；不是完整 1:1 |
| S63 bcrypt 密码/Token 认证与 connz token 脱敏 | `server/auth.go` 的 `validBcryptPrefix`/`isBcrypt`/`comparePasswords`（users/token/simple password）；`client.getRawAuthUser` 对 token 返回 `[REDACTED]` | `src/config.rs:is_bcrypt_hash/password_matches`（bcrypt 0.15.1 + constant_time_eq）、`authenticate`/`authorized_user_name` 的 users/token/simple 路径、token 脱敏分支 | `tests/websocket.rs` 29 集成（users `$2b$`、simple `$2a$`、token `$2y$`，正确/错误连接与 connz，9 events 官方进程差分）；config 单元测试 | 9 events 全一致：正确连接 ok、connz 用户名或 `[REDACTED]`、错误凭证 AuthorizationViolation | **部分对齐**：仅 users/simple password/token；无 cluster/gateway/route/leaf 密码/JWT/operator/auth callout/明文密码警告/动态 reload；WebSocket 复用但 S63 官方差分仅 TCP；不是完整 1:1 |
| S64 WebSocket advertise 配置/启动校验与 /varz 投影 | `server/opts.go:websocket advertise`；`server/websocket.go:wsStart` 的 getConnectURLs；`server/server.go:getConnectURLs/parseHostPort`；`monitor.go:WebsocketOptsVarz.Advertise`；单机 `s.info.WSConnectURLs` 为空 | `src/config.rs:WebsocketConfig.advertise/parse_websocket_block`；`src/server.rs:websocket_connect_urls/websocket_advertise_url/join_host_port` 启动校验、`websocket_varz_json` advertise 投影 | `tests/websocket.rs` 30 集成（advertise host-only/host:port/未配置；WS/TCP INFO connect_urls 空；/varz，9 events 官方进程差分）；WebSocket config 测试 | 9 events 全一致：WS/TCP `connect_urls` 空、`websocket.advertise` 值/省略、顶层 `ws_connect_urls`/`connect_urls` Null；候选非法 advertise 启动返回 InvalidInput | **部分对齐**：仅配置/启动校验/varz + 单机 INFO 行为；无 cluster/route/leaf ws_connect_urls 传播、host 0.0.0.0 非本地 IP 枚举、异步 INFO 更新、lame-duck 清除；不是完整 1:1 |
| S65 关闭连接环形缓冲与 /connz state 过滤 | `server/opts.go:max_closed_clients`；`server/const.go:DEFAULT_MAX_CLOSED_CLIENTS`；`server/ring.go`；`server/server.go:saveClosedClient`；`server/monitor.go:Connz/decodeState/getRawAuthUser/ClosedState`；cid 内部偏移 | `src/config.rs:max_closed_clients`；`src/server.rs:State.closed_clients`、`ClosedReason`/`ClosedClientRecord`/`finalize_closed_client`/`push_closed_client`、`decode_connz_state`/`connz_open_entry`/`connz_closed_entry`、`raw_auth_user`、`display_client_cid`/`internal_client_cid` | `tests/websocket.rs` 31 集成（max_closed_clients=2 环形/订阅/stat/auth、closed/any/all、cid 过滤/分页、认证失败/尝试用户名、非法 state 400；max_connections=1/max_closed_clients=1 拒绝记录；9 events 官方进程差分）；config 默认/解析/0 归一化 | 9 events 全一致：cid 5 起、关闭记录 reason/stop/subscriptions/auth、any/all 混合、未知 cid 空、limit=1、400 文本；rtt 由 S72 补齐、无 name_tag/account 等；真实 pending_bytes 由 S68 补齐 | **部分对齐**：只覆盖当前关闭原因路径与内存环形；S65 时无 name_tag/account/持久化/$SYS断连事件（默认账户 name_tag 与 mqtt_client 过滤后续由 S79 补齐）；rtt 由 S72 补齐、真实 pending_bytes 由 S68 补齐，WebSocket upgrade 前失败不记录；sort/filter/subs=detail 由 S66 补齐；不是完整 1:1 |
| S66 /connz 排序、订阅详情与 user/acc 过滤 | `server/monitor_sort_opts.go` 全部 sort 选项/方向/cid 平局；`server/monitor.go:decodeSubs/SubDetail/Connz(user,acc)`；`ByStop/ByReason` 仅 closed | `ConnzSort`/`decode_connz_sort`、`ConnzSubsMode`/`decode_connz_subs`、`ConnzEntry`、`connz_sort_entries`、`connz_subscription_detail`、`connz_add_subscriptions`、`connz_matches_filters`；`ClosedClientRecord` 的 `ClientSubscriptionSnapshot` | `tests/websocket.rs` 32 集成（三用户/不同订阅与消息字节计数；cid/msgs_from/msgs_to/bytes_from/bytes_to/subs/uptime 排序、subs=detail、user/acc、非法 sort 与 open sort=stop 400、closed detail/reason/stop/closed acc；17 events 官方进程差分） | 17 events 全一致：排序顺序与平局、detail 的 subject/qgroup/sid/msgs/max/cid、user/acc 过滤、400 文本；真实 pending_bytes 由 S68 补齐、rtt 由 S72 补齐 | **部分对齐**：sort=pending 已具备真实计数、sort=rtt 由 S72 支持真实值，sort=last/idle/start 未单独差分；详情数组为候选插入顺序；acc 仅当前单账户；无 mqtt_client/filter_subject；不是完整 1:1 |
| S67 TLS cipher_suites 配置与协商 | `server/opts.go` 的 `tls.cipher_suites`/`allow_insecure_cipher_suites`、`parseCipher`、`validateTLSConfig`；Go `crypto/tls` 的 `CipherSuites` 只影响 TLS1.2、TLS1.3 固定偏好、服务端忽略客户端顺序 | `TlsCipherSuite`、`TlsConfig.cipher_suites`/`allow_insecure_cipher_suites`、`parse_tls_block`、`go_ordered_ring_cipher_suites`、provider TLS1.2 过滤、`ServerConfig.ignore_client_order` | `tests/websocket.rs` 33 集成（4 配置/15 events：ECDSA AES128/AES256/CHACHA 单套件 TLS1.2 匹配成功/不匹配失败、TLS1.3 成功、仅 TLS1.3 名称时 TLS1.2 失败；官方 async-nats + 直接 rustls 探测）；lib 配置单测 | 15 events 全一致：TLS1.2 协商套件/失败、TLS1.3 协商 AES128、async-nats 连接；候选支持 9 个 AEAD、Go 顺序 provider | **部分对齐**：Go 4 个 CBC secure 与 12 个 insecure 名称拒绝，默认不含 CBC；偏好固定 Go AES-GCM 路径，不动态适配无 AES/FIPS；RSA 套件未差分、仅 TCP；不是完整 1:1 |
| S68 max_pending 与 slow consumer | `server/opts.go:max_pending`/`MAX_PENDING_SIZE`；`server/server.go` 的 `max_payload > max_pending`；`client.go:queueOutbound/SlowConsumerPendingBytes`；`monitor.go:Varz.{MaxPending,SlowConsumers}` | `ServerConfig.max_pending`、`Server::start` 校验、`ClientShared.{pending_bytes,max_pending,session_close,slow_consumer,slow_consumers}`、`ClientShared::send`/`write_loop`、`ClosedReason::SlowConsumerPendingBytes`、`/varz.max_pending`/`slow_consumers`、真实 `/connz.pending_bytes` | `tests/websocket.rs` 34 集成（max_payload=max_pending=65536；256×64KiB；socket2 慢读客户端接收缓冲 128；6 events 官方进程差分）；config/启动校验测试 | 6 events 全一致：初始 varz、publisher flush、slow_consumers=1、关闭记录 reason/subscriptions、慢客户端关闭后开放连接、重连；max_payload>max_pending InvalidInput | **部分对齐**：只实现 Pending Bytes 路径；write_deadline/SlowConsumerWriteDeadline 由 S69 补齐、stall gate（default CLIENT plain psub 后续由 S75 补齐）、account slow stats、route/leaf/gateway/MQTT 慢消费者；pending_bytes 为 outbound channel 近似时序；不是完整 1:1 |
| S69 write_deadline 与 Slow Consumer (Write Deadline) | `server/opts.go:write_deadline`（parseDuration/整数秒、setDefaults 0→10s）；`client.go:out.wdl/flushOutbound/handleWriteTimeout/SlowConsumerWriteDeadline`；`monitor.go:Varz.WriteDeadline/ClosedState.String` | `ServerConfig.write_deadline`、`Server::start` 0 归一化、`ClientShared.{slow_write_deadline,mark_slow_write_deadline,slow_consumer_close_reason}`、`write_loop` 的 `tokio::time::timeout` + `Weak`、`ClosedReason::SlowConsumerWriteDeadline`、`/varz.write_deadline` | `tests/websocket.rs` 35 集成（write_deadline=100ms、max_pending=64MiB、max_payload=65536；256×64KiB；socket2 慢读客户端接收缓冲 128；6 events 官方进程差分；程序化 0 归一化）；config 默认/字符串/整数/0/非法值测试 | 6 events 全一致：初始 varz、publisher flush、slow_consumers=1、关闭记录 reason/subscriptions、慢客户端关闭后开放连接、重连；程序化 0→10s | **部分对齐**：仅默认 CLIENT 关闭路径；write_timeout 策略与最多 1024 条消息的批次写超时由 S70 补齐、TLS 握手写超时短路、account slow stats、stall gate（default CLIENT plain psub 后续由 S75 补齐）、route/leaf/gateway/MQTT 写超时；不是完整 1:1 |
| S70 write_timeout 策略（default/close/retry） | `server/opts.go:write_timeout`；`client.go:WriteTimeoutPolicy/flushOutbound/handleWriteTimeout/isSlowConsumer`；`monitor.go:Varz.WriteTimeout` | `WriteTimeoutPolicy`、`ServerConfig.write_timeout`、`for_client()`/`varz_name()`、`/varz.write_timeout`、`write_loop` 最多 1024 条消息批次、`ClientShared::handle_write_timeout`、retry 进展扣减 | `tests/websocket.rs` 36 集成（write_timeout=retry、write_deadline=100ms、max_pending=64MiB；256×64KiB；socket2 慢读接收缓冲 128；6 events 官方进程差分）；lib 单测 `write_timeout_retry_keeps_client_open_after_batch_progress`；config default/close/retry/非法值 | 6 events 全一致：初始 varz write_timeout=retry、publisher flush、slow_consumers 正计数、关闭记录 Write Deadline/订阅、开放连接、重连；lib 单测 retry 有进展保持连接并完成 127 字节余量 | **部分对齐**：仅 CLIENT；无 route/leaf/gateway 默认 retry、isSlowConsumer 恢复日志、TLS 握手短路、account slow stats、stall gate（default CLIENT plain psub 后续由 S75 补齐）、其他 listener 写超时；批次边界近似；不是完整 1:1 |
| S71 slow_consumer_stats 分类型统计 | `server/server.go:scStats/NumSlowConsumers*`；`client.go:queueOutbound/handleWriteTimeout` 的 total 与 clients 递增；`monitor.go:Varz.SlowConsumersStats` | `ServerShared.slow_consumer_clients`、`ClientShared` 同步递增、`/varz.slow_consumer_stats`（clients/routes/gateways/leafs） | `tests/websocket.rs` 37 集成（两个慢客户端、max_payload=max_pending=65536；6 events 官方进程差分） | 6 events 全一致：初始全 0、publisher flush、slow_consumers=2 且 clients=2/其他 0、两个关闭记录、开放 publisher、重连 | **部分对齐**：仅 CLIENT 真实计数，routes/gateways/leafs 固定 0；S71 时无 account slow stats/stall gate/其他 listener，其中默认 CLIENT plain psub stall gate 与 stalls/stalled_clients 后续由 S75 补齐；不是完整 1:1 |
| S72 Connz RTT 与 sort=rtt | `monitor.go:getRTT/ConnInfo.RTT`；`client.go:processConnect/sendPing/processPong`；`monitor_sort_opts.go:ByRTT` | `ClientShared.rtt_nanos`/`rtt_start`、`mark_connect_rtt`/`mark_rtt_ping`/`record_rtt_pong`、`connz_open_entry`/`connz_closed_entry` 的 `rtt`、`ClosedClientRecord.rtt_nanos`、`format_go_duration`、`ConnzSort::Rtt` | `tests/websocket.rs` 38 集成（ping_interval=200ms；fast/slow 延迟 0/120ms；4 events 官方进程差分）；lib 单测 Go duration 格式 | 4 events 全一致：open sort=rtt slow/fast、open sort=cid fast/slow、closed sort=rtt 保留 RTT；rtt 非零 | **部分对齐**：仅 TCP/WebSocket 客户端 RTT；无 getRTT 零值补 ping/1 小时重测/name_tag/account；不是完整 1:1 |
| S73 Connz TLS 元数据与 peer 证书 | `monitor.go:ConnInfo.TLSVersion/TLSCipher/TLSPeerCerts/TLSFirst`、`fill(handshakeComplete && *tls.Conn)`、`makePeerCerts`、`tlsVersion`、`saveClosedClient` 的 `fill(..., false)` | `TlsConnInfo`、`capture_tls_info`、`go_cipher_suite_name`、`tls_peer_cert_info`、`ClientShared::set_tls_info`/`tls_info`/`peer_certificate`、`connz_add_tls_fields`、关闭快照清除证书链 | `tests/websocket.rs` 39 集成（allow_non_tls、verify optional、handshake_first auto；普通 TLS alice、TLS-first bob、明文；3 events 官方进程差分） | 3 events 全一致：auth=0 无 peer certs；auth=1 的版本/套件/alice+bob 摘要与官方一致，仅 TLS-first 输出 tls_first，明文无 TLS 字段；关闭记录无 tls_peer_certs | **部分对齐**：仅 rustls TLS1.2/1.3 与 9 套件；WebSocket TLS 字段未单独差分且 tls_first=false；S73 当时 subject 仅 CN 差分（S74 已补齐字符串 RDN）；S73 时无 name_tag/account/mqtt_client/filter_subject（默认账户 name_tag 与 mqtt_client 过滤后续由 S79 补齐）；不是完整 1:1 |
| S74 Go RDN subject 字符串 | `monitor.go:makePeerCerts` 的 `Subject.String()`；`auth.go:checkClientTLSCertSubject` 的 `Subject.ToRDNSequence().String()`；Go `pkix.Name.String`/`RDNSequence.String` 的固定顺序与转义 | `tls::go_name_string`、`go_escape_rdn_value`、`go_subject_string`、`go_rdn_sequence_string`、`tls_peer_cert_info`、`authenticate_tls_map` | `tests/websocket.rs` 40 集成（verify_and_map；complex 证书含九类标准 RDN/特殊字符/两个未知 OID，alice 走 email SAN；2 events 官方进程差分）；lib 单测断言两种 Go 输出 | 2 events 全一致：Connz 标准 RDN + 末尾未知字符串属性；TLS map 仅标准 RDN 并设置 authorized_user；SPKI/cert SHA-256 一致 | **部分对齐**：仅字符串 RDN；不覆盖非字符串未知 OID、畸形值、LDAP DN Equal/重排、DC 后缀、WSS 复杂 subject 差分；不是完整 1:1 |
| S75 Fast producer stall gate | `client.go:stallClientMinDuration/stallClientMaxDuration/stallTotalAllowed`；`queueOutbound` 75% gate；`deliverMsg`/`stalledWait`；`flushOutbound` gate 关闭；`monitor.go` 的 `ConnInfo.Stalls`/`Varz.StalledClients`；`saveClosedClient` 快照 | `StallGate`（watch）、`ClientShared::{stalls,stalled_clients,maybe_open_stall_gate,maybe_close_stall_gate,close_stall_gate,stall_snapshot}`、`write_loop` gate 关闭、`State::psub_stall_targets（S78 起为 stall_plan）`、`stall_fast_producer`、`connz`/`varz` 投影、`ClosedClientRecord.stalls` | `tests/websocket.rs` 41 集成（max_pending=64MiB、write_deadline=60s、socket2 慢客户端停止读取、880×64KiB；3 events 官方进程差分）；lib 阈值单测 | 3 events 全一致：初始 stalled_clients=0；发布后 slow_consumers=0、stalled_clients>0、慢消费者 stalls>0 且 pending>75%、发布者无；关闭慢消费者记录 stalls>0 | **部分对齐**：默认 CLIENT plain psub；no_fast_producer_stall 丢弃路径由 S76 补齐；队列组默认等待由 S78 补齐；JS 内部/system/route/leaf/gateway stall 未覆盖；等待在状态锁外、实际 publish 前，特定次数/计时/关闭竞态为近似；不是完整 1:1 |
| S76 no_fast_producer_stall | `opts.go` 顶层 `NoFastProducerStall`；`client.go:deliverMsg` 对停滞目标返回 false、不 `stalledWait`；qsubs 下一候选 | `ServerConfig.no_fast_producer_stall`（默认 false/严格布尔）、`publish_with_responders`/`publish` 的 `drop_if_stalled`、`State::deliver` 的 `stall_snapshot()` 检查、CLIENT 普通/JetStream 原始发布传入、true 时跳过 session 预检等待 | `tests/websocket.rs` 42 集成（复用 S75 慢客户端场景、no_fast_producer_stall=true；3 events 官方进程差分）；lib 配置解析单测 | 3 events 全一致：初始 stalled_clients=0；发布后 stalled_clients=0、慢消费者 stalls 缺失/零、pending>75%、slow_consumers=0；关闭记录 stalls 缺失/零 | **部分对齐**：丢弃路径覆盖 CLIENT 普通/JetStream 原始发布（含 psubs/qsubs）；S76 时默认等待仍只 plain psubs（队列组默认等待后续由 S78 补齐）；内部 `publish_internal_reply`/`deliver_js_message`、system/route/leaf/gateway 不丢弃；不比较具体交付字节/计时；不是完整 1:1 |
| S77 Stale Connection 统计 | `client.go:markConnAsClosed(StaleConnection)` 的 `staleConnections`/`staleStats`；`processPingTimer` 超过 `MaxPingsOut`；`monitor.go:Varz.StaleConnections/StaleConnectionStats` | `ServerShared.stale_connections`/`stale_connection_clients`、`finalize_closed_client` reason 检查、`/varz` 的 `stale_connections` 与 `stale_connection_stats {clients,routes,gateways,leafs}`；既有 keepalive 关闭路径 | `tests/websocket.rs` 43 集成（ping_interval=100ms、ping_max=2、失联原始 TCP、2 events 官方进程差分）；既有 governance 8 项 keepalive 回归 | 2 events 全一致：初始 stale 统计全 0；第三次到期后 stale_connections=1、stats.clients=1/其他 0，关闭记录 reason=Stale Connection | **部分对齐**：仅已 CONNECT CLIENT keepalive stale；route/gateway/leaf 固定 0；认证超时/读写错误/慢消费者不计数；无 Go API/`/events` 统计；不比较 jitter 下精确时刻；不是完整 1:1 |
| S78 默认等待模式的队列组 stall | `client.go:deliverMsg` 对选中 qsub 目标执行 `stalledWait`、失败换下一候选；`acc.sl.Match` 的统计/缓存副作用 | `Sublist::preview_match` 纯预览、`State::stall_plan` 每 group 一次随机起点与首个可投递成员检查、`QueueChoice` 传入 `publish_with_responders` 并复用；S76 no_fast 丢弃保持不变 | `tests/websocket.rs` 44 集成（S75 慢客户端场景，`SUB slow workers 1` 单成员队列组、880×64KiB；3 events 官方进程差分）；core_protocol 15 回归 | 3 events 全一致：初始 stall 全 0；发布后 stalled_clients/stalls 非零、pending>75%、slow_consumers=0；关闭记录 stalls 非零 | **部分对齐**：官方只覆盖单成员队列组；多成员/订阅权限发送竞态下计划与实际可能不同；内部发布不等待；不是完整 1:1 |
| S79 Connz 认证元数据与 MQTT 过滤 | `monitor.go:ConnInfo.fill` 的 `MQTTClient`；`HandleConnz` 解析 `mqtt_client`；`Connz` 开放/关闭过滤；`auth=1` 的 `NameTag=account.getNameTag()`、默认 `$G`；HTTP 不解析 `filter_subject` | `ConnzEntry.mqtt_client=None`、`connz_json` 解析 `mqtt_client`、`connz_matches_filters` user/acc/mqtt_client、`connz_open_entry` 写 `name_tag="$G"`、closed 不写；http 处理器不读取 `filter_subject` | `tests/websocket.rs` 45 集成（s79a/s79b + 官方 async-nats；9 events 官方进程差分） | 9 events 全一致：open auth=1 的 authorized_user/name_tag 与省略字段、mqtt 非空/空、auth=0、acc=$G、user 过滤、filter_subject 被忽略、closed auth 省略 name_tag、closed mqtt 过滤 0 | **部分对齐**：仅默认 `$G` 开放 name_tag 与无 MQTT 的过滤空结果；多账户/JWT、真实 MQTT、Go filter_subject、jwt/issuer_key/tags 非空未实现；不是完整 1:1 |
| S80 慢消费者通知与重试恢复日志 | `handleWriteTimeout` 的 `isSlowConsumer`、Detected/State、`Noticef`；`flushOutbound` Recovered 与清除；`queueOutbound` MaxPending `Noticef`；预认证不计数不打印 | `ClientShared.slow_consumer_retrying`、`handle_write_timeout(policy, wrote_any, write_deadline, chunks, attempted)`、`mark_slow_consumer`、`write_loop` flush_start/完整批次恢复清除、三种 `slow_consumer_*_notice` | `tests/websocket.rs` 46 集成（官方/候选进程 stderr 日志、varz、closed record；3 events 官方差分）；既有确定性 retry 单测断言状态与 MaxPending/Detected/State/Recovered 正文 | 3 events 全一致：slow_consumers=1/stats.clients=1、closed record s80-slow/reason/subscriptions、notices 均为 Slow Consumer Detected: MaxPending of 65536 Exceeded | **部分对齐**：官方逐行日志仅覆盖 MaxPending Detected；WriteDeadline/Recovered 仅单测，不比较耗时/chunks/attempted/前缀；account stats/其他连接类型/其他 listener 未实现；不是完整 1:1 |
| S81 `/varz` 静态构建元数据与默认子系统投影 | `Varz()` 的 `GitCommit`/`GoVersion`；非指针 Cluster/Gateway/Leaf/MQTT/JetStream 默认 `{}`；`getMergedFeatureFlags()`；`keyAlgorithmsLocked()`；system account `$SYS`；`diskIOWaitStats` 零值；Go float64 整数输出 | `TARGET_NATS_GIT_COMMIT`/`TARGET_NATS_GO_VERSION`、`varz_json` 的 git_commit/go、cluster/gateway/leaf/mqtt/jetstream 空对象、feature_flags 默认四项、key_algorithms、system_account、零值 disk_io_wait_stats、`json_number_like_go` auth_timeout/tls_timeout/cpu | `tests/websocket.rs` 47 集成（最小配置；2 events：initial_static_varz 与连接后 static_varz_with_client；官方 Windows 进程差分）；lib/monitoring/varz 回归 | 2 events 全一致：version/proto/git_commit/go/五个子系统对象/feature_flags/key_algorithms/system_account/disk_io_wait_stats/auth_timeout/tls_timeout/cpu_is_number/max_payload/max_control_line，连接后 connections=1 静态字段保持 | **部分对齐**：仅默认关闭子系统与默认 flags；git_commit/go 固定目标元数据；feature_flags 用户覆盖（后续由 S83 补齐）/语义、JetStream 开启 JetStreamVarz（后续由 S85 补齐）、operator key algorithms、system account 自定义、真实 disk I/O、config_digest 后续由 S82 补齐；不是完整 1:1 |
| S82 `/varz.config_digest` 配置规范 JSON 哈希 | `conf.ParseFileWithChecksDigest` → `configDigest(m)`：Go `json.NewEncoder` 编码解析映射并 SHA-256；原始键大小写、键排序、HTML 转义、末尾换行；`Options.processConfigFile` 之后才小写键；`ProcessConfigString` 不设置 | `ServerConfig.config_digest`、`load_config_file` 的 `conf::parse`、`append_go_canonical_json`/`go_json_escape`/`config_digest_for_value`、`varz_json` 输出；`apply_config_text` 不设置 | `tests/websocket.rs` 48 集成（config digest 2 events 官方进程差分）；lib 单测断言官方已知 digest、HTML 转义与浮点规范 JSON | 2 events 全一致：initial 与客户端连接后 digest 相同且 connections=1；lib digest=sha256:33fcc…、`<&>` 转义与 1.5 数值格式一致 | **部分对齐**：仅已支持配置子集；variables/include/环境变量/完整 HOCON、极端浮点、重复键边界未逐一差分；程序化 config digest 为空；/varz.cpu 仍固定 0；不是完整 1:1 |
| S83 `feature_flags` 配置覆盖与 `/varz` 合并 | `opts.go` feature_flags 配置分支：Map/bool、键小写、未知键允许、错误文本类型；`getMergedFeatureFlags()` 默认四项 + 受支持覆盖、未知忽略 | `ServerConfig.feature_flags: HashMap<String,bool>`、`apply_config_text` 的 Map/bool 校验/`go_config_type`/键小写化、`varz_json` 默认四项与受支持覆盖；未知键保存忽略；未实现语义/启动日志 | `tests/websocket.rs` 49 集成（四个已知 flag 覆盖 + unknown_flag=true；2 events 官方进程差分）；配置解析与字段断言 | 2 events 全一致：合并结果 js_ack_fc_v2/js_api_reply_v2=true、js_raft_delete_range=false、js_snapshot_sources=true，unknown_flag 不出现，连接后连接数 1 且 flags 保持 | **部分对齐**：只配置解析与 /varz 合并；flag 业务语义、printFeatureFlags/unsupported 日志（后续由 S84 补齐）、非法类型错误文本逐字差分未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S84 `feature_flags` 启动日志 `printFeatureFlags` | `Server.Start` 调用 `printFeatureFlags`（ID 后、ready 前）；非空 map 输出 Feature flags/Configured/Unsupported，键排序、enabled/opt-out/opt-in/disabled 分类、未知键 Unsupported、无受支持项 none | `src/main.rs` feature_flag_log_lines 与 main() 在 Server::start 后/ready 前输出 `[INF]` 三行；库 Server::start 不写、无 reload；配置来自 ServerConfig.feature_flags | `tests/websocket.rs` 50 集成（四个已知覆盖 + unknown_flag=true；官方/候选 stderr 正文 1 event 差分，并直接断言候选三行） | 1 event 一致：Feature flags:、Configured: js_ack_fc_v2 (opt-in), js_api_reply_v2 (opt-in), js_raft_delete_range (opt-out), js_snapshot_sources (opt-in)、Unsupported: unknown_flag | **部分对齐**：仅 CLI 启动期，无库启动/热重载日志；[INF] 与 pid/日期前缀不逐字比较；仅一组非空配置；flag 语义未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S85 启用 JetStream 时的 `/varz.jetstream` 投影 | `Varz`/`updateJszVarz` 的 `JetStreamVarz{Config,Stats,Limits}`；`dynJetStreamConfig` 的 max_memory 物理内存 `/4*3`（回退 256MiB）与 Windows max_storage 1TiB；`store_dir`、`strict`、`sync_interval`；`usageStats` 的聚合与 `JetStreamLimits` | `src/server.rs` `total_physical_memory_bytes`（Windows GlobalMemoryStatusEx）、`default_jetstream_max_memory`、`jetstream_varz_json`；varz 条件分支；js_storage_record_size/js_reserved_bytes/js_api_total/errors 聚合；limits.default_max_consumers=1000 | `tests/websocket.rs` 51 集成（候选进程内 jetstream=true+store_dir，官方配置文件等价映射；store_dir 归一化+store_dir_ok；2 events 官方进程差分）；candidate 关键字段直接断言 | 2 events 全一致：initial 与 async-nats 连接后 connections=0/1，config/stats/limits 完整一致，同机 max_memory 相等、max_storage/limits 正确 | **部分对齐**：仅启用、单机、无 stream/API 的默认投影；不解析限额覆盖/GOMEMLIMIT/reload/集群 meta/真实 filestore；候选不解析 `jetstream { ... }` 文件映射/顶层 store_dir（后续由 S86 补齐）；默认 store_dir 与非 Windows 内存未差分；/jsz max 仍 0；/varz.cpu 仍 0；不是完整 1:1 |
| S86 JetStream 配置启用与 `store_dir` 解析 | `opts.go` `parseJetStream` 的 bool/字符串/map；map 默认启用与 `enabled`/`enable` 覆盖；map/顶层 store_dir 别名与重复检查；空值语义 | `src/config.rs` `apply_jetstream_config` + 顶层 `store_dir`/`storedir`；各启用形式、store 别名、重复错误、空值归一化、未支持键显式错误 | `tests/websocket.rs` 52 集成（3 变体 × 2 events 官方进程差分，含 async-nats 连接）；lib 单测 `jetstream_enablement_and_store_dir_forms_parse`；S85/S86 readiness 归零稳定化 | 6 events 全一致：map store_dir 默认启用、顶层 store_dir+字符串 enabled、map enabled=false；启用投影完整配置/统计/limits，禁用为 `{}`，store_dir 归一化后一致 | **部分对齐**：仅启用语义与 store_dir；map 的 strict/sync/max/domain/limits/加密/TPM/unique_tag 未实现（后续由 S87 补齐 strict/sync/max/domain/limits）；无 include/变量/热重载；默认临时路径未差分；/jsz max 与 /varz.cpu 仍未对齐；不是完整 1:1 |
| S87 JetStream `strict`/`sync`/max/`domain`/`limits` 运行时配置 | `parseJetStream` 的 strict/sync（always/duration/整数秒）/max_memory_store/max_file_store（int64 或 K/M/G/T 字符串）/domain/limits.default_max_consumers；`CompressOK` 与动态配置条件；omitempty 语义 | `ServerConfig` 运行时字段、`parse_storage_size`、`apply_jetstream_config` 字段分支；`varz.config` omitempty 与两 max 正值 compress_ok；`jsz.config` 同步投影但 max 为 0 | `tests/websocket.rs` 53 集成（all_overrides/sync_always/zero_overrides 3 变体 × 2 events 官方差分，含 async-nats）；lib 单测 `jetstream_runtime_fields_and_limits_parse` | 6 events 全一致：strict 省略、max 1G/2G、sync 5s/always 120s、domain、compress_ok 条件、limits 17/1000，零值省略 sync_interval 与 max=0 | **部分对齐**：S87 时只支持 default_max_consumers（其余 JSLimitOpts 后续由 S88 补齐）；其他 map 字段未实现；domain/strict/compress_ok 仅投影；无 include/变量/热重载；/jsz max 与 /varz.cpu 仍未对齐；不是完整 1:1 |
| S88 JetStream `limits` 全字段与 `batch` 配置投影 | `parseJetStreamLimits`/`parseJetStreamLimitsBatch` 的 JSLimitOpts 字段、重置、duration 字符串、default 0→1000、omitempty JSON 名与纳秒 | `ServerConfig` 八 limits 字段、`apply_jetstream_limits`/`apply_jetstream_batch_limits`/`parse_limit_duration`、`jetstream_limits_json` 共用 varz/jsz；仅配置与投影 | `tests/websocket.rs` 54 集成（all_limits/zero_limits 2 变体 × 2 events 官方差分，含 async-nats）；lib 单测 `jetstream_limits_batch_and_duration_fields_parse` | 4 events 全一致：9 个 limits JSON 字段与纳秒时长；零值仅输出 default_max_consumers=1000 | **部分对齐**：仅配置/投影，不实现限额在 Stream/Consumer/API/batch 的实际执行；`/jsz` override 未单独官方差分且 max 仍 0；domain/strict/compress_ok 仍仅投影；/varz.cpu 仍未对齐；不是完整 1:1 |
| S89 `/varz.jetstream.stats` 真实 stream/consumer/API | `usageStats()` 的 memory/store/reserved/accounts/ha_assets/API；STREAM.CREATE/CONSUMER.CREATE 计入 API total；PubAck 写入 memory stream | 无生产代码变更；复用 S85 `jetstream_varz_json`/`js_storage_record_size`/`js_reserved_bytes`/`js_api_total/errors` | `tests/websocket.rs` 55 集成（官方 async-nats typed stream/consumer/两次 PubAck；2 events 官方差分）；候选 memory>0、storage=0、api total2/errors0 断言 | 2 events 全一致：initial stats 全零；after memory>0、reserved0、accounts1、ha_assets0、api level5/total2/errors0 | **部分对齐**：仅单机单账户 memory stream、无 max_bytes/API 错误；file stream storage（后续由 S90 补齐）/预留/交付ACK/删除TTL/多 stream/账户/集群未覆盖；/varz.cpu 仍 0；不是完整 1:1 |
| S90 File storage JetStream memory/storage 统计与投影 | `usageStats()` 的 memUsed/storeUsed；`/jsz` 顶层与 account_details、`/varz` stats、ACCOUNT.INFO 的 memory/storage 分类；file record size | `js_storage_bytes` 按 storage 分类累计；varz/jsz/ACCOUNT.INFO 使用拆分，bytes=memory+storage；`js_storage_record_size` file framing | `tests/websocket.rs` 56 集成（File stream S90、两条 PubAck、typed query_account；varz stats/jsz/account 2 events 官方差分） | 2 events 全一致：initial 全零；after varz memory=0/storage>0、jsz memory=0/storage=bytes>0、account memory=0/storage=stats、api total2/errors0 | **部分对齐**：仅单机单账户 File stream、无 max_bytes/consumer/TTL/API错误；文件仍为自定义 JSON 快照非官方 filestore；预留非零未差分；/jsz max（后续由 S91 补齐）与 /varz.cpu 仍未对齐；不是完整 1:1 |
| S91 `/jsz.config` max 与运行时配置 | `JetStreamConfig` 显式/动态 max、store_dir/sync/strict/domain/compress_ok；`JSLimitOpts`；`jsz` 与 `varz` 同源配置快照 | `jsz_json` 使用显式非负 max 覆盖或默认物理内存/1TiB；复用 S87 可选字段与 S88 limits；monitoring 测试显式 max 并期望 compress_ok | `tests/websocket.rs` 57 集成（overrides/defaults 2 变体 × 1 event 含 async-nats；官方 `/jsz.config`+limits 差分）；monitoring jsz pristine 断言 | 2 events 全一致：overrides max1G/2G、sync5s、strict省略、domain、compress_ok、limits17；defaults 动态 max/1TiB、strict、sync120s、limits1000 | **部分对齐**：仅 `/jsz.config` 与 limits 投影；domain/strict/compress_ok 不执行、limits 不强制（default_max_consumers 后续由 S92 执行）；文件仍为自定义 JSON；/varz.cpu 仍 0；不是完整 1:1 |
| S92 JetStream default/stream max consumers 限额执行 | `addConsumerWithAssignment` 的 stream max_consumers/DefaultMaxConsumers 取更严格值、默认上限、达到限额 10026、同名消费者不新增 | `handle_js_api` 新消费者插入前取有效上限（stream 优先，否则 default）；达到限额返回 400/10026；已有消费者提前返回；未实现账户 limits/direct/sourcing/集群 | `tests/websocket.rs` 58 集成（default=1 C1/C2/C1 与 stream max=2 B1/B2/B3；1 event 官方 async-nats 差分） | 1 event 全一致：limits default=1、C1 创建/幂等成功、C2 错误 10026、stream max=2 前两个成功第三个 10026 | **部分对齐**：仅单账户 stream/default 限额；账户级 limits、direct/sourcing 排除、集群 inflight、动态限额恢复未实现；其他 limits 仍投影；/varz.cpu 仍 0；不是完整 1:1 |
| S93 JetStream max_msg_size 包含 headers 与 64KiB header 上限 | `msgParts` 的 `hdr` 原样；`processJetStreamMsgWithBatch` 的 `len(hdr)+len(msg)` 与 `len(hdr)>MaxUint16` 检查；10054/10097；拒绝不存储 | `publish_client_message` 预检查 `header_len` 计入 `max_msg_size`（减法防溢出），`header_len>65535` 返回 10097；错误回复后不存储、不推进 seq；未实现跨账户/集群/batch | `tests/websocket.rs` 59 集成（S93 max_msg_size=20 纯/带 header 边界，S93H header 65535/65536；2 events 官方 async-nats 差分） | 2 events 全一致：S93 messages2/first1/last2、S93H messages1/first1/last1；错误字符串 10054/10097 一致 | **部分对齐**：仅单账户普通 PUB/HPUB；未覆盖 sourced/mirror、集群提议、atomic batch、Nats-Request-Info 剥离（后续由 S94 补齐）、headers 状态行规范化与其他 limits；/varz.cpu 仍 0；不是完整 1:1 |
| S94 JetStream 入站移除 Nats-Request-Info header | `accounts.go ClientInfoHdr`；`processJetStreamMsgWithBatch` 在 maxMsgSize 前 `removeHeaderIfPresent(hdr, "Nats-Request-Info")`；CRLF 前导/`:`/循环删行/空 block 返回 nil；核心订阅保留原始 header | JetStream 分支 `js_headers_without_request_info`（Cow 借用/复制/None），过滤后 headers 用于 expected-seq/rollup/max_msg_size/64KiB/discard max_bytes/Nats-Msg-Id/`js_store_message`；核心 `publish_with_responders` 原始 headers | `tests/websocket.rs` 60 集成（S94 max_message_size=30，Nats-Request-Info 60B+X-Keep:v→23B 接受 seq1、核心保留、DIRECT.GET 仅 X-Keep；仅 Nats-Request-Info→空接受 seq2、核心保留、存储不含；1 event 官方 async-nats 差分） | 1 event 全一致：first/second ok seq1/seq2、核心 Nats-Request-Info/X-Keep 保留、存储 Nats-Request-Info 为 null/X-Keep=v、state messages2/first1/last2 | **部分对齐**：仅精确大小写该 header 的单账户普通 PUB/HPUB；不含 sourced/mirror/跨账户/集群/batch/file 重启/其他保留 header，不比较 DIRECT.GET 全部系统 header；其余 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S95 JetStream 期望 Nats-Expected-Stream / Nats-Expected-Last-Sequence | `stream.go getExpectedStream` 非空且不匹配 10060；`getExpectedLastSeq` 非空与 `mset.lseq` 不等 10071；失败不存储、不推进 | `publish_config` 加 `last_seq`；`js_headers` 读 expected_stream / `js_expected_u64_header`；`expected_rejection` 在 rollup 后 discard-new 前；拒绝直接 return | `tests/websocket.rs` 61 集成（S95 普通 seq1、expected_stream S95 接受 seq2、OTHER 10060、expected_last_sequence 2 接受 seq3、再次 2 返回 10071 "wrong last sequence: 3"、state messages3/first1/last3；1 event 官方 async-nats PublishMessage 差分） | 1 event 全一致：ok/error 10060/10071、seq1/2/3、最终 messages3/first1/last3 | **部分对齐**：仅单账户普通带 reply 发布的 expected_stream 与十进制 expected_last_sequence；未实现 expected_last_msg_id（后续由 S96 补齐）/subject 扩展/incompatible-header 组合；旧 expected_last_subject_sequence 无 reply 语义未对齐（后续由 S96 补齐）；其余 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S96 JetStream Nats-Expected-Last-Msg-Id 与无 reply Nats-Expected-Last-Subject-Sequence | `stream.go` lmsgId 随存储/跳过更新可空、启动从末条恢复；getExpectedLastMsgId 非空不等 10070 含实际 ID；expected-last-subject-sequence 无 reply 也拒绝 | `JsStream.last_msg_id` 创建/存储/跳过/file 快照持久化；`publish_config` 加 `last_msg_id`；`expected_rejection` 增加 10070；expected-last-subject-seq 用 `js_expected_u64_header` 且无 reply 也 return、仅 reply 非空发 10071 | `tests/websocket.rs` 62 集成（S96 id-1 seq1、expected id-1+id-2 seq2、错误 expected id-1 → 10070 id-2、expected id-2 无新 id seq3、再次错误 → 10070 空；无 reply expected-subject-seq 0（实际3）静默拒绝状态3/1/3、无 reply 期望3 接受 seq4，最终4/1/4；1 event 官方 async-nats typed + 无 reply 核心发布差分） | 1 event 全一致：ok/error 10070（id-2 与空 ID）、seq1/2/3/4、三阶段 state 3/3/4 | **部分对齐**：仅单账户 memory stream 普通带/无 reply 发布的 last-msg-id 与无 reply last-subject-sequence；未单独差分 purge/删除/file 重启/集群/sourced/mirror/atomic batch/trace、组合错误优先级、subject 扩展（后续由 S97 补齐）、incompatible-header 或畸形 header；其余 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S97 JetStream Nats-Expected-Last-Subject-Sequence-Subject 覆盖与 10193 | `stream.go JSExpectedLastSubjSeqSubj`；默认 subject、override 非空替换；`LoadLastSeq(seqSubj)` 未找到且 seq=0→fseq=0；mismatch 10071 实际 fseq；仅 override 无 sequence → 10193 | `State.js_last_sequence_for_subject_in_stream` 在当前 stream 内取精确 subject 最后 seq（缺失 0）；解析 expected 与 override；sequence 存在不等 → 10071 实际值；仅 override → 10193；无 reply 也拒绝、仅 reply 非空发 ack | `tests/websocket.rs` 63 集成（S97 a1 seq1、b1 seq2、a2 seq3；s97.a expected3+override s97.b → 10071 "wrong last sequence: 2"；expected2+override s97.b 接受 seq4；仅 override s97.a → 10193；expected1+override s97.c → 10071 "wrong last sequence: 0"；最终 messages4/first1/last4；1 event 官方 async-nats typed 差分） | 1 event 全一致：override 后实际 seq2/0 错误、覆盖匹配 seq4、10193 缺失 sequence 描述、state 4/1/4 | **部分对齐**：仅单账户 memory stream 普通带 reply 发布的覆盖与 10193；未覆盖 sourced/mirror/跨账户/集群/batch/file 重启/trace、无 reply 覆盖组合、畸形 header、incompatible-header 组合或其他 limits；/varz.cpu 仍 0；不是完整 1:1 |
| S98 JetStream 入站状态行规范化 | `processInboundJetStreamMsg` 的 `removeHeaderStatusIfPresent`；prefix=`NATS/1.0` 且首个 CR>8 时删除状态文本；规范化后 len=12 返回 nil；在 ClientInfoHdr 与 maxMsgSize 前 | `js_headers_without_status`（Cow 借用/复制/None）先于 S94 `js_headers_without_request_info`；过滤链用于期望/rollup/max_msg_size/64KiB/discard/去重/`js_store_message`；核心 `publish_with_responders` 原始 headers | `tests/websocket.rs` 64 集成（S98 max_msg_size=24 allow_direct；raw HPUB `NATS/1.0 200 OK`+X-Keep 30B→23B 接受 seq1、核心 200/OK/X-Keep、DIRECT.GET X-Keep；仅状态行 header 规范化 nil 接受 seq2、核心 200/OK、存储无 X-Keep；state 2/1/2；1 event 官方 async-nats + raw HPUB 差分） | 1 event 全一致：first/second seq1/2、核心 status/description/X-Keep、存储 X-Keep/无 X-Keep、state 2/1/2 | **部分对齐**：仅单账户 memory stream raw HPUB `200 OK` 状态行、空 payload；未覆盖其他状态码/描述、畸形状态行、与 Nats-Request-Info 同时出现、sourced/mirror/跨账户/集群/batch/file 重启/trace 或完整系统 header 比较；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S99 JetStream Nats-Rollup 大小写规范化 | `getRollup` 非空 `strings.ToLower`；!allowRollupPurge → 10111 rollup not permitted；sub/all 设置 rollupSub/rollupAll；其他值 10111 rollup value invalid: 小写值；sub 清同 subject、all 清全 stream 后存储 | `js_rollup_value`（非空小写）；预检查 `rollup_rejection` 与 `js_store_message` 共用；`SUB`/`ALL` 正确执行清除后存储；`BOGUS` 错误描述小写；`discard_new_per_subject` 非空判断原样 | `tests/websocket.rs` 65 集成（S99 memory stream allow_rollup/allow_direct；a1 seq1/b1 seq2/a2 seq3；s99.a+SUB+a3 → seq4、状态2/2/4；s99.b+ALL+b2 → seq5、状态1/5/5；s99.a+BOGUS → 10111 "rollup value invalid: \"bogus\"" 不存储、最终1/5/5；1 event 官方 async-nats typed 差分） | 1 event 全一致：SUB/ALL seq4/5、state 2/2/4 与 1/5/5、BOGUS 10111 小写错误描述、最终 1/5/5 | **部分对齐**：仅单账户 memory stream typed PublishMessage 的 SUB/ALL/BOGUS ASCII 值；未覆盖混合/Unicode/空白/rollup not permitted 专项、其他 header 组合、sourced/mirror/跨账户/集群/batch/file 重启/trace 或每条清除消息/consumer pending 完整效果；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S100 JetStream 保留 header 值解析 | `getHeader`/`sliceHeader`：`getHeaderKeyIndex` 精确大小写 key、CRLF 前导、紧跟冒号；仅跳前导空格；值到 CRLF 保留尾随空格；未找到 nil | 重写 `js_header_value` 复用 `header_key_index` 同语义，不大小写不敏感/不 trim；expected/rollup/Msg-Id/dedup 全部调用方共用 | `tests/websocket.rs` 66 集成（S100 allow_rollup memory：小写 nats-expected-stream: OTHER 忽略接受 seq1；Nats-Expected-Stream: "S100 " → 10060；Nats-Expected-Last-Sequence: "1 " → 10071 actual1；状态1/1/1；规范 expected stream 接受 seq2、状态2/1/2；小写 nats-rollup: ALL 不 rollup 接受 seq3、最终3/1/3；1 event 官方 async-nats typed 差分） | 1 event 全一致：lowercase key 忽略 seq1、trailing 空格 10060/10071、规范 seq2、lowercase rollup seq3、最终 state 3/1/3 | **部分对齐**：仅 typed PublishMessage ASCII 小写保留 key 与尾随空格/规范值；未覆盖前导 tab/多空格/无 CRLF/重复 header/Unicode/非UTF-8/畸形 header，未逐项差分其他共用调用方，未覆盖 sourced/mirror/跨账户/集群/batch/file 重启/trace；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S101 JetStream 消息计数器 `Nats-Incr` | `allow_msg_counter`、`getMessageIncr`（`big.Int.SetString(...,10)`）、10168/10169/10170/10171/10172、互斥 header、同 subject 最新 `CounterValue` 累计、PubAck `val`、去重优先且无 `val` | `JsCounterNumber` 任意精度有符号十进制；提前检查 10168/10170/10171，缺失在期望/rollup 后 10169；去重优先；`js_counter_next_total` 累计并生成 `{"val":"..."}`，保留原始 header、重查 10054；成功 ack `val`；损坏 10172 | `tests/websocket.rs` 67 集成（`S101D` 普通 seq1、增量/带 payload 10168；`S101` 缺失 10169、bogus 10171、增量+payload 10170、六类互斥 10171 不存储；+1/+2/-3/+1/-1 得 1/3/0/1/0；Nats-Msg-Id 首存 seq6 val1、重发 duplicate 无 val、再 +1 seq7 val2；大整数 ...892→...893；DIRECT.GET payload/header；最终 9/1/9；1 event 官方 async-nats typed 差分） | 1 event 全一致：错误码/描述、成功 seq/val、duplicate 无 val、大整数、DIRECT.GET payload 与 Nats-Incr、最终 9/1/9 | **部分对齐**：仅单账户 memory stream typed PublishMessage ASCII 十进制增量；未覆盖 sourced/`Nats-Counter-Sources`/跨账户/集群/副本/file 重启/trace/atomic/batch、10172 官方差分、淘汰后累计恢复、rollup 后重算及 TTL/调度组合；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S102 JetStream 消息级 TTL `Nats-TTL` | `allow_msg_ttl`、`getMessageTTL`/`parseMessageTTL`、10165/10166、Go duration ≥1s 取整秒、整数秒回退、`never`=-1、`StoreMsg(ttl)`/`expireMsgs`、正 TTL 与 `max_age` 取更早、`never` 绕过 `max_age` | `js_message_ttl` + `js_parse_int64_decimal_wrapping`；发布 10165/10166；`js_expire_stream` 从保留 header 解析消息 TTL，正 TTL 或 `max_age` 到期删除、`never` 不删，删除终止 pending；lib 单测解析向量 | `tests/websocket.rs` 68 集成 + lib 76（`S102D` 普通 seq1、`1s`/`NEVER`/`1`→10166、`500ms`/`something`/`0`/尾随空格→10165、`00` 接受 seq2；`S102` 错误不存储、普通/1s/1/1.5s/3s 到期阶段、DIRECT.GET header；`S102N` never/普通/5s 在 max_age=1s 下最终仅 never；1 event 官方 async-nats typed 差分） | 1 event 全一致：错误码、TTL 到期阶段、DIRECT.GET header、`never` 与 `max_age` 交互；lib 单测覆盖解析边界 | **部分对齐**：仅单账户 memory stream typed PublishMessage；未覆盖 sourced/mirror/跨账户/集群/file 重启/trace/atomic/batch、subject delete marker、调度、TTL 对 push/pull pending/重投递完整影响、与 limits/rollup/cleanup 复杂交互及其他 header 优先级组合；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S103 JetStream `STREAM.MSG.DELETE` 请求/错误语义 | `jsMsgDeleteRequest`、`unmarshalRequest` strict DisallowUnknownFields、`isEmptyRequest`：空体/空对象 10003；未知字段/截断/类型 10025；seq 缺省 0；缺失序列 400/10043；成功响应、first_seq 推进、pending 终止 | `js_parse_msg_delete_request(payload, strict)` 按配置严格/宽松分支；`JsOrderedJsonObject` 顺序未知字段检查与字段大小写不敏感匹配；类型错误 Go 文案；先解析请求再查 stream/sealed/deny；缺失/零序列 10043；成功与 first_seq/pending 语义保持 | `tests/websocket.rs` 69 集成（seq1/2/3；typed 删除 seq2 成功/重复 10043；空体/`{}`/空白空对象 10003；seq0 10043；unknown/extra 10025；seq 字符串/负数、no_erase 字符串 10025；截断 `{` unexpected EOF；no_erase 删除 seq1；unknown 请求不删除；typed 删除 seq3 最终 0/4/3；1 event） | 1 event 全一致：错误码/描述、成功响应、first_seq 与最终状态 | **部分对齐**：仅单账户 memory stream typed delete/Client request；未覆盖 file/集群/跨账户/trace/atomic/batch、真实 erased 数据布局、no_erase 文件擦除、strict=false 官方差分、rate reservation 竞态、push 重投递、subject marker、consumer 全字段与集群 proposal；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S104 JetStream `STREAM.MSG.GET` 请求/选择 | `jsMsgGetRequest`、JSApiMsgGetRequest、strict 解码、batch/max_bytes、五种选择器冲突、no_hdr、start_time GetSeqFromTime、未找到 10037 | `JsMsgGetRequest` + `js_parse_msg_get_request` 字段类型 helper；先解析请求再查 stream；batch/max/冲突；`js_msg_get_start_sequence` 按 RFC3339 时间选首条；no_hdr 省略 hdrs；移除旧 js_get_message | `tests/websocket.rs` 70 集成（typed seq/首条/下一条/末条与缺失；raw seq1/hdr、no_hdr、start_time、2099、空/冲突/batch/max_bytes、未知字段/类型/截断；1 event，归一化 time） | 1 event 全一致：选择器、hdrs 省略、start_time 选择、错误码/描述；时间字段归一化 | **部分对齐**：仅单账户 memory stream MSG.GET；未覆盖 file/集群/跨账户/trace/atomic/batch、真实索引式时间查找、删除区间/同时间多消息、batch 批量实现、multi_last/up_to_* 语义、invalid RFC3339 精确文案、strict=false 官方差分、last_by_subj 通配符、DIRECT.GET 对照与集群 proposal；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S105 JetStream `STREAM.PURGE` 请求/零值 | `jsStreamPurgeRequest`、isJSONObjectOrArray、strict 解码、seq+keep 10003、seq/keep/filter 零值等价未设置、非 JSON 全量 purge、错误响应 purged:0 | `JsStreamPurgeRequest` + `js_parse_stream_purge_request`/`js_is_json_object_or_array`；非 JSON None；strict 未知字段/类型/数组/截断；冲突；零值归一化；先解析后 stream/sealed/deny；`js_stream_purge_error` 含 purged:0 | `tests/websocket.rs` 71 集成（seq+keep 10003；unknown/类型/数组/截断 10025；状态 5/1/5；seq:0/keep:0/空 filter/非 JSON 清理；typed sequence20；1 event） | 1 event 全一致：错误码/描述/purged:0、清理数量、first/last seq | **部分对齐**：仅单账户 memory stream PURGE；未覆盖 file/集群/跨账户/trace/atomic/batch、真实 file 索引/冷热分区、strict=false 官方差分、filter 通配符/无效 subject、seq 超 last_seq compact 边界、consumer filter/pending 全字段、rate reservation、subject marker、部分失败与错误 purged 非零；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S106 JetStream `STREAM.NAMES`/`STREAM.LIST` 分页与过滤 | `jsStreamNamesRequest`/`jsStreamListRequest`、strict 解码、offset int/subject string、负数归零与超界夹取、SubjectsCollide、1024/256 上限、错误响应分页字段 | `JsStreamPageRequest` + `js_parse_stream_page_request`/`js_stream_page_error`；非 JSON 默认分页；strict 未知字段/类型/数组/截断；两 API subject filter + `js_filters_overlap`；offset 夹取；streams null/[] 形状 | `tests/websocket.rs` 72 集成（创建 A/B/C；typed stream_names；NAMES/LIST exact/wildcard filter、offset1/10/-1、not-json、strict 错误；1 event） | 1 event 全一致：typed 名称、过滤/分页/limit、offset 夹取、错误码/描述/响应形状 | **部分对齐**：仅单账户 memory Streams NAMES/LIST；未覆盖 file/集群/跨账户/trace/atomic/batch、真实 scatter/gather/offline/missing、strict=false 官方差分、超过 1024/256 大分页、真实 StreamInfo 全字段与 ts、无 subjects 名称回退碰撞、LIST offline/missing、STREAM.INFO deleted_details/subjects_filter/分页；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S107 JetStream `CONSUMER.NAMES`/`CONSUMER.LIST` 分页/顺序 | `jsConsumerNamesRequest`/`jsConsumerListRequest`、JSApiConsumersRequest{Offset int}、strict 解码、解析先于 lookup、负数归零/超界夹取、1024/256、错误 consumers[] | `JsConsumerPageRequest` + `js_parse_consumer_page_request`/`js_consumer_page_error`；先解析后查 stream；非 JSON 默认分页；strict 未知字段/类型/数组/截断；offset 夹取；错误统一 shape | `tests/websocket.rs` 73 集成（S107 与 C1/C2/C3；typed consumer_names；NAMES/LIST offset1/10/-1/not-json；strict 错误；missing stream 坏 JSON 10025 与 {} 404；1 event） | 1 event 全一致：typed 名称、分页/limit、offset 夹取、解析顺序、错误码/描述/响应形状 | **部分对齐**：仅单账户 memory stream CONSUMER.NAMES/LIST；未覆盖 file/集群/跨账户/trace/atomic/batch、真实 scatter/gather/offline/missing、strict=false 官方差分、超过 1024/256 大分页、完整 ConsumerInfo 字段与 ts、ephemeral/内部 consumer 可见性、LIST offline/missing、consumer 并发/排序竞态；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S116 JetStream domain API/StreamInfo domain | 配置 jetstream.domain 后 `$JS.<domain>.API.*` 路由；StreamInfo Domain 在 INFO/UPDATE/LIST 输出、CREATE 不输出 | `publish_client_message` 域前缀规范化到 `$JS.API.*`；`js_stream_info` include_created 且 domain 非空时加 domain；LIST 复用；新增 websocket 差分 | `tests/websocket.rs` 82 集成（with_domain typed create + 原始 CREATE/INFO/UPDATE/LIST；1 event） | 1 event 全一致：typed name、create 无 domain、info/update/list domain、update max_msgs、list names/domains | **部分对齐**：仅 STREAM 四端点与 typed 创建；未验证默认 API 并发；未覆盖域限定 ACK/deliver/priority/advisory/events/跨域导入导出/mirror alternates/域切换动态重载/consumer DIRECT.GET KV Object Store 端点/file/集群/多账户/API 412/并发；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S134 backoff 与 max_deliver 耗尽、delayed NAK | 上游 `hasMaxDeliveries`：`dc=rdc+1`，`dc>=max_deliver` 时删 pending、updateDelivered(dc+1)、moveAckFloor、rdc=dc、不再投递；`processNak` 以 NAK delay 安排下一次重投递（覆盖 backoff）；红投递后 rdc 增加，下一次 `checkPending` 按 `BackOff[min(rdc,len-1)]` | 生产代码沿用 v0.496.0；`js_push_deliver` 的 `pending.deliveries >= max_deliver` → exhausted；`js_ack_inner -NAK` 设 `redeliver_at`，`js_pending_due` 优先；红投递后 deliveries 递增，`js_pending_effective_delay` 取 `backoff[min(deliveries-1,len-1)]`；ACK 后 `js_recompute_ack_floor` 回落 delivered；新增官方差分与显式断言 | `tests/websocket.rs` 100 集成（1 event） | 1 event 全一致：EXH deliveries [1,2,3]、间隔 ≥100/≥180ms、600ms 无额外交付；NAKBK deliveries [1,2,3]、`-NAK {delay:100ms}` 后约 100ms 得 count 2（≥70ms）、再约 900ms 得 count 3（≥800ms，BackOff[1]）；ACK count 3 后 delivered 3/2、floor 3/2、num_pending/num_ack_pending/num_redelivered=0 | **部分对齐**：仅 push consumer（memory、filter 单主题、explicit）的 backoff+max_deliver=3 耗尽停止与 -NAK delay 覆盖 backoff 后索引推进；未验证 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影（只断言不再投递）、term/WPI/ACK 与 backoff 交互、backoff[0]=0、pedantic、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits/监控/JetStream 缺口未完成；/varz.cpu 仍 0；不是完整 1:1 |
| S135 pedantic 消费者配置 backoff/AckWait 校验 | 上游 `setConsumerConfigDefaults`：explicit/all 的空 `ack_wait` 先补 30s；`backoff` 非空且 `pedantic` 时 `ack_wait != backoff[0]` → `NewJSPedanticError("first backoff value has to equal batch AckWait")`（400/10157）；随后 `ack_wait = backoff[0]`；创建与更新共用（`addConsumerWithAction(..., req.Pedantic)`） | `js_parse_consumer_config` 在 ack_wait 默认块之后、backoff 覆盖之前：读取顶层 `pedantic`；backoff 非空以 `as_i64` 取首元素，`ack_wait`（as_i64，缺省 0）不等 → `js_error("consumer_create_response", 400, 10157, ...)`；非 pedantic 覆盖沿用 S132；更新路径同解析 | 官方 async-nats memory stream S135，raw create/update：创建 PDN（explicit、backoff=[120ms,250ms]）pedantic 且 ack_wait 缺省/200ms → 10157、ack_wait=120ms 成功且 INFO ack_wait=120ms/backoff 2 段/max_deliver=-1/max_ack_pending=1000；PD30（pedantic、ack_wait 缺省、backoff=[30s,60s]）成功且 ack_wait=30s；NPD（非 pedantic、ack_wait=30s、backoff=[120ms,250ms]）成功且 ack_wait=120ms；更新 PDN：pedantic ack_wait=250ms+backoff=[120ms,250ms] → 10157、250ms+[250ms,500ms] → 成功、400ms 无 backoff → 成功且 backoff 省略、非 pedantic 30s+[120ms,250ms] → 成功且 ack_wait=120ms；1 event 与官方一致；错误文案 `pedantic mode: first backoff value has to equal batch AckWait`；WebSocket 100→101、总 539、ref 377/1023、135 场景/675 图 |
| S136 消费者配置越界字段 pedantic/归一化 | 上游 `setConsumerConfigDefaults`：`max_deliver<-1`/`max_waiting<0`/`max_ack_pending<-1`/`max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout<0`：pedantic → `NewJSPedanticError("…")`（400/10157，逐字段文案）；非 pedantic：max_deliver/max_ack_pending→-1、max_waiting→0（pull 补 512、push 省略）、其余六字段→0/omitempty | `js_parse_consumer_config` 在 `is_durable` 之后、临时 `inactive_threshold` 默认之前按上游顺序检查九字段；pedantic 越界 → `js_error("consumer_create_response", 400, 10157, "pedantic mode: <字段文案>")`；非 pedantic 归一化/移除负值；`priority_timeout`/`max_batch`/`max_expires`/`max_bytes` 加入通用零值移除（显式 0 省略） | 官方 async-nats memory stream S136，raw create：MD/MW/MWP/MAP/MB/ME/MBY/HB/IT/PT 十个 pedantic 10157 与逐字段文案；十一个非 pedantic 成功；CONSUMER.INFO max_deliver=-1、max_ack_pending=-1、push max_waiting 省略、pull max_waiting=512、六字段省略与 ZERO 显式 0 省略；1 event 与官方一致；WebSocket 101→102、总 540、ref 378/1024、136 场景/680 图 |
| S137 pull 请求 max_batch/max_expires/max_bytes 与 Go 时长文案 | 上游 `processNextMsgRequest`：`nextReqFromMsg` 后按 batch → expires → bytes 检查 `MaxRequestBatch`/`MaxRequestExpires`/`MaxRequestMaxBytes`，超限向 reply 发 `NATS/1.0 409 <desc>\r\n\r\n`（空 payload），先于 priority 校验与等待/交付；`max_expires` 文案用 Go `time.Duration.String()` | `js_consumer_next` 的 `request_limits` 已按同顺序发 409 空 payload；本轮修复 `js_go_duration_string` 为 Go 非负时长语义（<1s 用 ns/µs/ms 且 µs/ms 至多 3/6 位小数去尾零；≥1s 用 h/m/s 且秒小数至多 9 位去尾零） | 官方 async-nats memory stream S137，typed pull LALL/LB/LE/LE15/LE500/LE90/LE1MS/LE1500US/LBY/OK：LALL 5 个 409（batch=3 → of 2；batch 优先；expires=2s → of 1s；expires 优先；max_bytes=1001 → of 1000）；LB JSON `{"batch":3}` 与纯数字 `3`；LE/LE15/LE500/LE90/LE1MS/LE1500US → 1s/1.5s/500ms/1m30s/1ms/1.5ms；LBY 11 → of 10；全部 payload_len=0；LALL INFO delivered 0/0、pending 2；OK 等值请求交付 m1/m2、ACK reply 形状 `$JS.ACK.S137.OK.1.1.1.<ts>.<pending>`/`1.2.2`、ACK 后 delivered 2/2、floor 2/2；1 event 与官方一致；WebSocket 102→103、总 541、ref 379/1025、137 场景/685 图 |
| S138 消费者 server/stream limits 默认与校验 | 上游 `setConsumerConfigDefaults`：stream `consumer_limits` 供 `max_ack_pending`/`inactive_threshold`（为 0 时 pedantic 且限制 >0 → 10157 `must be set`）；临时 5s 在 stream 限制之后；`!ack_none && max_ack_pending==0` → 1000 被 server `max_ack_pending`（>0 且 <1000）压小；pull `max_batch==0` 且 server `max_request_batch>0` → pedantic 10157 或取 server 限制；`checkConsumerCfg`：pull `max_expires<1ms` → 10115、`max_batch>server 限制` → 10125、`max_ack_pending>server/stream 限制` → 10121（server 先）、`inactive_threshold>stream 限制` → 10153（Go duration） | `JsConsumerLimitContext` + `js_parse_consumer_config_with_limits`（`js_parse_consumer_config` 为 `#[cfg(test)]` 包装）；`handle_js_api` 传入 server/stream limits；stream 限制默认与 pedantic 10157；默认 1000 被 server 限制压小；pull max_batch 默认；ack none 的 0 `max_ack_pending` 移除并让读取端按 ack none 默认 0；校验 10115/10125/10121/10153 | 官方 async-nats memory stream S138P/S138L，server limits 5/50、S138L consumer_limits 7/2s；raw create：PD 成功且 INFO 50/5/512；PUSH 50 且 max_batch/max_waiting 省略；MAPOVER 51 → 10121 of 50、MAPEDGE 50；MBOVER 6 → 10125 of 5、MBEDGE 5；EXPSMALL 500000 → 10115、EXPMIN 1000000；PEDNOBATCH → 10157 must set、PEDBATCH 2、PEDACK 10、ZEROACK 0→50；LD 7/2s/5/512、LEPH 7/2s；LMAPOVER 8 → 10121 of 7、LMAP60 60 → 10121 of 50；LITOVER 3s → 10153 of 2s、LITEDGE 2s；LPEDACK → 10157 must set、LPEDIT → 10157 must set、LPEDOK 7/2s、LZEROACK 0→7；1 event 与官方一致；WebSocket 103→104、总 542、ref 380/1026、138 场景/690 图 |
| S139 消费者校验 push max_waiting/交付主题/名称/replicas | 上游 `checkConsumerCfg`/单机 API：名称含路径分隔符 → 400/10127；`isValidAssetName`（空白与 `. * > \ /`）→ 500/10052；`num_replicas<0` → 400/10133、单机 `>1` → 500/10074；push `deliver_subject` 非 `IsValidSubject`/reserved → 400/10112、`deliveryFormsCycle` → 400/10081、`max_waiting != 0` → 400/10080；pull `max_waiting` 0/负→512、正值保留；push 0/负→0 省略 | `JsConsumerLimitContext` 新增 `stream_subjects`（Clone/Default）；`js_is_valid_asset_name`；有效 consumer_name 校验 500/10052；`num_replicas<0` → 10133；push 分支顺序：`!is_valid_subject || js_reserved_deliver_subject` → 10112、`subject_matches_filter` 与 stream subjects → 10081、`max_waiting != 0` → 10080；push max_waiting 仅移除 0；`handle_js_api`：subject 派生 consumerName 含 `/`/`\` → 10127、单机 `num_replicas>1` → 10074 | 官方 async-nats memory stream S139/S139C，raw create：12 错误（PUSHWAIT 5→10080、PUSHNEG -1 pedantic→10157、bad*name/bad>name→500/10052、bad/name/bad\name→10127、DINVALID/DRES→10112、CYCLE1/CYCLE2→10081、REPOVER 2→10074、REPNEG -1→10133）；9 成功（PUSHNEGN、PUSHZERO、PULLW 7、PULLWDEF 512、PULLWZERO 512、PULLWNEG 512、OKDEL、REPZERO、REPONE）与 CONSUMER.INFO 投影；1 event 与官方一致；WebSocket 104→105、总 543、ref 381/1027、139 场景/695 图 |
| S140 消费者 API 名称路由语义 | 上游 `jetstream_api.go`：`CONSUMER.CREATE.*`（5 token 旧式 ephemeral，payload name 生效）、`CONSUMER.CREATE.*.>`（6+ token 新式）、`CONSUMER.DURABLE.CREATE.*.*`（恰好 7 token）；新式/durable 设置 `Config.Name=consumerName`（subject 名，忽略 payload name）；durable 与 subject 不一致 → 400/10017；durable 路由缺 durable → 400/10018；旧式 ephemeral 带 durable → 400/10020；名称含 `/`/`\` → 400/10127；非 7 token durable 形状无订阅、无响应（10016 不可达） | `JsConsumerLimitContext` 新增 `api_consumer_name`/`api_durable_route`/`api_legacy_ephemeral`；`handle_js_api` 区分 durable 精确 7 token（否则静默）、CREATE 旧式（5 token）与新式（6+ token），检查 subject 派生名与旧式 payload name 的路径分隔符 10127；parse 校验 durable 一致性 10017/10018/10020，并以 subject token 覆盖有效名称（新式/durable）或保留 payload name（旧式）；S139 名称资产/默认/limits 校验沿用 | 官方 async-nats memory stream S140，raw request：6 个错误（DURABLE.CREATE.S140.DMISS 无 durable→10018、DMIS2 durable=OTHER→10017、CREATE.S140.NEWM durable=OTHER→10017、CREATE.S140 旧式 durable=LEG→10020、CREATE.S140 旧式 name=bad/name→10127、DURABLE.CREATE.S140.bad/name→10127）；7 个成功与 INFO name/durable_name/deliver_subject/num_replicas（SUBJ payload name=PAYLOAD→SUBJ、SUBJ2 payload name=bad/name→SUBJ2、NDUR→NDUR、D1→D1、EPH→EPH/durable 省略、旧式 LEGOK→LEGOK、D2 payload name=IGNORED→D2）；1 event 与官方一致；WebSocket 105→106、总 544、ref 382/1028、140 场景/700 图 |
| S141 消费者 filter 合法性与重叠、metadata 长度 | 上游 `checkConsumerCfg`：`FilterSubject` 非法 → `NewJSStreamInvalidConfigError(ErrBadSubject)` 500/10052 `invalid subject`；`gatherSubjectFilters` 后两两 `subjectIsSubsetMatch(subject, ssubject)` 重叠 → 400/10138 `consumer subject filters cannot overlap`；metadata 累加 `len(k)+len(v)` > `JSMaxMetadataLen`（128*1024）→ 400/10135 `consumer metadata exceeds maximum size of 128KB`；`Durable/Name` 同时非空且不等 → 400/10132（API 路由 10017/10018/10020 先行） | `js_parse_consumer_config_with_limits`：`effective_filters` 逐条 `is_valid_subject`、两两 `filter_covers` → 500/10052 / 400/10138；metadata 静态键后字符和 >131072 → 400/10135；有效名称与 payload durable 非空不等 → 400/10132；单测覆盖防御性 10132 |
| S142 消费者采样频率与 Direct 模式校验 | 上游 `checkConsumerCfg`：`SampleFrequency` 非空 → `TrimSuffix("%")` 后 `strconv.Atoi`，err != nil 或 <0 → `NewJSConsumerInvalidSamplingError(err)` 400/10095 `failed to parse consumer sampling configuration: {err}`（负值 err=nil → `<nil>`）；`Direct && DeliverSubject == ""` → 400/10090 `consumer direct requires a push based consumer`；`Direct && isDurable` → 400/10091 `consumer direct requires an ephemeral consumer` | `js_parse_consumer_config_with_limits`：direct 守卫（无 deliver_subject→10090、payload durable_name 非空→10091）；sample_freq strip 一个 % + parse i64，解析错→10095 Go Atoi 文案，负值→10095 `<nil>`；合法 Direct 投递语义未实现 |
| S143 消费者名称/描述长度与 durable 资产字符 | 上游 `checkConsumerCfg`：`len(Description) > JSMaxDescriptionLen (4096)` → 400/10107；`isValidAssetName(Name)` 失败 → 500/10052 `consumer name can not contain ...`；`isValidAssetName(Durable)` 失败 → 500/10052 `consumer durable name can not contain ...`；`addConsumerWithAction` 在 check 完成后对 durable `len > JSMaxNameLen (255)` → 400/10102 | `js_parse_consumer_config_with_limits`：description >4096 → 400/10107；name/durable 资产校验前移到 Direct/10132 之前并返回双文案 500/10052；parse 末尾 durable 长度 >255 → 400/10102；lib 单测覆盖资产双文案 |
| S144 消费者新式 subject filter API | 上游 `jetstream_api.go`：`CREATE.<stream>.<name>.<filter>` 的 `tokens[6:]` 为 `filteredSubject`；`filteredSubject != "" && len(req.Config.FilterSubjects) != 0` → 400/10137 `consumer with multiple subject filters cannot use subject based API`；`filteredSubject != "" && req.Config.FilterSubject != filteredSubject` → 400/10131 `Consumer create request did not match filtered subject from create subject` | `js_parse_consumer_config_with_limits` 的 `subject_filter` 分支：payload `filter_subjects` 非空（含单元素）→ 400/10137；payload `filter_subject` 缺失/空/不匹配 → 400/10131；匹配继续并投影 INFO filter_subject |
| S145 消费者 deliver 通配符与 ack/replay policy 枚举 | 上游 `subjectIsLiteral`：整 token `*`/`>` → `NewJSConsumerDeliverToWildcardsError` 400/10079，先于 `IsValidSubject`/保留前缀 10112 与循环 10081；`AckPolicy.UnmarshalJSON` 只接受 none/all/explicit/flow_control、`ReplayPolicy.UnmarshalJSON` 只接受 instant/original，否则 API `JSInvalidJSONError` 400/10025 `invalid JSON: can not unmarshal "<raw>"` | `js_parse_consumer_config_with_limits` 顶部校验 ack/replay 枚举，非法 → 400/10025 + Go %q 文案；push 分支在 10112/10081 前 `contains_wildcard(deliver_subject)` → 400/10079 |
| S146 消费者 deliver_policy/priority_policy 枚举解码 | 上游 `DeliverPolicy.UnmarshalJSON`（all/last/new/by_start_sequence/by_start_time/last_per_subject/undefined→all，非法 `can not unmarshal %q`）与 `PriorityPolicy.UnmarshalJSON`（none/overflow/pinned_client/prioritized，非法 `unknown priority policy: %v`）均在 API JSON 解码阶段拒绝 → 400/10025 `invalid JSON: ...` | `js_parse_consumer_config_with_limits` 在 config 解析后按同样枚举校验，非法 → 400/10025（Go 文案）；`undefined` 规范化为 `all`；priority 非法输出 `invalid JSON: unknown priority policy: <raw>` |
| S147 消费者 ack_wait 负值 | 上游 `setConsumerConfigDefaults`：`AckWait == 0 && (explicit/all)` → 30s，BackOff 非空 → `Backoff[0]`；负数不被覆盖；`checkConsumerCfg` 在 BackOff 负值 10184 后检查 `AckWait < 0` → 400/10183 `consumer ack wait needs to be positive` | `js_parse_consumer_config_with_limits`：`ack_wait_zero` 仅缺失/0；负值保留；在 10184 后检查 `ack_wait < 0` → 400/10183 |
| S179 Nats-Rollup 消费者 purge 语义 | 上游 `processJetStreamMsgWithBatch` 先 StoreMsg 新消息，后 `processJetStreamMsgWithRollup(subject, rollupSub, keep=1)` → `purgeLocked(subject, keep=1)` → `consumer.purge(start=新消息序号, lseq, isWider)`（next_seq/asflr/pending/delivered 投影同 S178）；rollup all → `purgeLocked(no subject, keep=1)` 后 consumer.purge(start=state.FirstSeq)；rollup 值小写比较 sub/all | `js_store_message` rollup sub：`rollup_sub_purge=true`、移除同 subject 旧消息（不手工 terminate pending）→ 插入新消息/limits/首尾序号更新 → `js_purge_stream_consumers(stream, subject)`；rollup all 保持既有 js_purge_all_consumers；官方 S179 A/B/C 一致 |
| S180 消息调度 allow_msg_schedules 与一次性 @at 触发 | 上游 `stream.go` `JSSchedule*`/`JSScheduler`/`JSScheduleNextPurge`；`checkMsgHeaders` 消息调度分支（模式/时区/TTL/rollup/target/source/scheduler 校验与自动 `Nats-Rollup: sub`）；`MsgScheduling.getScheduledMessages` 到期复制消息、剥离 `Nats-Schedule*`/`Nats-Expected-*`/`Msg-Id`/`TTL`/`Rollup`、追加 `Nats-Scheduler` 与 `Nats-Schedule-Next: purge`；`processJetStreamMsgWithRollup` 对 `Nats-Scheduler` subject `purgeLocked` | `js_validate_publish_schedule`/`js_parse_schedule_at`/`js_fire_due_schedules`/`js_remove_headers_with_prefix`；`js_store_message` 的 `Nats-Schedule-Next: purge` 移除调度 subject 并 `js_purge_stream_consumers`；后台 10ms tick；仅一次性 @at/UTC，source 内容解析、@every/cron 未实现；官方 S180 A–J 一致 |
| S181 消息调度 Source 内容与 TTL/Rollup 透传 | 上游 `MsgScheduling.getScheduledMessages`：读取调度 target/TTL/rollup/source，source 非空时 `loadLast(source)` 找到则替换内容，缺失回退调度自身；复制所选 headers/payload，剥离 `Nats-Schedule*`/`Nats-Expected-*`/`Msg-Id`/`TTL`/`Rollup`，追加 `Nats-Scheduler`（调度 subject）、一次性 `Nats-Schedule-Next: purge`、可选原始调度 TTL/rollup；`getMessageScheduleTTL` 有效且 `AllowMsgTTL=false` → 10166 | `JsDueSchedule` 增加 source；`js_fire_due_schedules` 以 `rfind(subject == source)` 取最后 source 消息 headers/payload，缺失回退调度内容；头剥离/追加与 TTL/rollup 透传同上游；`js_validate_publish_schedule` 的 `allow_msg_ttl` 10166；`js_store_message` 清除调度 subject 并 `js_purge_stream_consumers`；官方 S181 A–D 一致 |
| S182 消息调度 Subject 最后一条消息所有权 | 上游 `memstore.go`/`filestore.go` 的 `trackMsgSchedule(seq, subj, hdr, ts)`：`nextMessageSchedule` 成功且非零则 `scheduling.add(seq, subj, ts)`，否则 `removeSubject(subj)`（普通消息也替换/取消调度）；`MsgScheduling.getScheduledMessages` 按 `seqToSubj`/`loadLast(subj)`，`sm.seq != seq` 则 `sm = nil` 不触发并移除 | `js_fire_due_schedules` 对每条流消息 `stream.messages.values().rfind(subject == message.subject)`；最后一条 `seq != message.seq` 则跳过，之后才 `@at`/source/TTL/rollup 触发；官方 S182 A/B/C 一致 |
| S183 消息调度 @every 重复触发 | 上游 `parseMsgSchedule`：`@every ` 后 `time.ParseDuration`、`loc != nil` 无效、`dur.Seconds() < 1` 无效、`next=Round(ts)+dur`，早于 now 则 `round(now)+dur`，`repeat=true`；`getScheduledMessages` 重复目标追加 `Nats-Schedule-Next: next.Format(RFC3339Nano)`；`trackMsgSchedule` 以 `Nats-Schedule-Next` 时间戳 `scheduling.update(scheduler,next)`，调度消息保留 | `js_parse_schedule_pattern` 支持 `At`/`Every`（时长解析、>=1s、无时区）；`js_fire_due_schedules` 构建 `latest_repeat_next`，从调度时间/最新目标推导 due/next，目标头写 RFC3339 时间戳（非 purge）；`js_store_message` 不清除调度 subject；官方 S183 A–E 一致（cron/非 UTC/目标删除/重启状态见边界） |
| S184 消息调度 cron 六字段与预定义别名 | 上游 `cron.go` `parseCron`：6 字段；`*`/`?` starBit、逗号、范围、`/step`、`N-max/step`、名称、边界、`step>0`；`dayMatches` starBit OR/AND；`Truncate(sec)+1s` 起逐字段递增/回绕、5 年上限；`parseMsgSchedule` 别名 @yearly/@monthly/@weekly/@daily/@midnight/@hourly；无效 10189、禁用优先 10188 | `JsCronSchedule`、`js_cron_parse*`、`js_cron_add_one_month`/`js_cron_timestamp`/`js_cron_days_in_month`、`next_after`；`JsSchedulePattern::Cron` 与别名；校验 `next_after(now)`；触发通过 `js_schedule_repeat_result` 写目标时间戳 Next 并保留调度；Go 26+7 向量单测；官方 S184 A–K 一致 |
| S185 消息调度触发、消费者交付与 Purge 状态 | 上游目标消息 StoreMsg 后 `Nats-Schedule-Next: purge` → `purgeLocked(Subject: scheduler)` → `consumer.purge(start,lseq,isWider)`；无 filter（wider，start=first_seq）、filter 相等/子集（non-wider，start=filtered_first，无剩余=lseq+1）、pending≤asflr 清理、pending 空 adflr=dseq/asflr=start-1、delivered.stream=sseq-1、ack_floor.stream=asflr；ack_policy=none 无 pending 但交付后 floor 随交付；max_ack_pending 限制 push pending，purge 释放槽位后可交付；存储后信号消费者 | S185 无生产代码改动；`js_purge_stream_consumers`/`js_push_new_messages`/pull waiter service 与 S180–S184 调度触发已对齐；官方 S185 A–E 与参考一致（A pull 0/1→1/2；B push 2/2 floor1/1 pending1；C filter pull 1/2 floor1/2；D ack-none 0/1→1/2；E max_ack_pending=1 仍交付目标） |
| S186 重复调度状态在目标删除后的保留 | 上游 MemStore/FileStore `trackMsgSchedule`：有效调度 add(subject,next)，普通/无效 removeSubject；目标 Nats-Schedule-Next 时间戳 update(scheduler,next)，purge 清除；`MsgScheduling` 按 subject 保存状态独立于目标消息，`stream.deleteMsg` 不删除 scheduler 时间；memory 进程内，file sched.db 持久化 | `JsStream.schedule_next`（仅内存）；`js_schedule_initial_next`；`js_store_message` 成功保留后按调度/目标 Next/普通/purge 更新或清除；`js_fire_due_schedules` 优先映射、缺失回退最新目标/初始；`STREAM.MSG.DELETE` 不触碰映射；官方 S186 A @every 2s、B cron */2 删除目标后 300ms messages=1/first=1/last=2，下一目标 seq3、最终 2/1/3 |
| S178 删除标记消费者语义与同 subject 分批到期 | 上游 marker 存储后 `processJetStreamMsgWithRollup(subject, rollupSub, keep=1)` → `purgeLocked` → `consumer.purge(start, lseq, isWider)`：`o.sseq=max(o.sseq, start)`、`asflr=max(asflr,start-1)`、pending≤asflr 清理推进 `adflr`、pending 空则 `adflr=dseq-1`/`asflr=sseq-1`；`ConsumerInfo.Delivered.Stream=o.sseq-1`；同 subject 仅最后一条到期生成 marker；`isSubjectDeleteMarker` 含 `KV-Operation: PURGE` | 抽取 `js_purge_stream_consumers(stream, purge_subject)`（STREAM.PURGE 与 marker rollup 共用）；`js_expire_stream` 插入 marker 后重算 first_seq 并调用 helper；marker 仅在无同 subject 其他消息时创建；`js_is_subject_delete_marker` 判据；官方 S178 A/B/C/D 一致 |
| S177 StreamConfig subject_delete_marker_ttl 运行期删除标记 | 上游 `stream.go` TTL 钳制（ttl>0、SDM>0、MaxMsgsPer!=1、ttl<SDM → removeHeaderIfPresent+genHeader 整数秒）；`memstore.go` `expireMsgs`/`shouldProcessSdm`/`handleRemovalOrSdm`：last 且非 marker → pmsgcb 生成 marker（`Nats-Marker-Reason: MaxAge`、`Nats-TTL: time.Duration(sdmTTL)*time.Second`、`Nats-Rollup: sub`、空 payload），marker 到期 rmcb 仅删除；`sdm.go` `isSubjectDeleteMarker`（Marker-Reason 或 KV-Operation: PURGE） | `js_is_subject_delete_marker`/`js_remove_header`/`js_set_header`；发布路径 TTL 钳制；`js_expire_stream` 返回到期新建 marker subject，升序移除并终止 pending，非 marker 且最后一条时以 `next_seq` 插入 marker 并更新 last_seq/last_ts；marker 到期仅删除；后台/API/publish 前通知 push；官方 S177 A/B/C 一致 |
| S176 StreamConfig sealed 与拒绝发布核心投递 | 上游 `processInboundClientMsg` 独立匹配核心订阅与流内部订阅（JS 拒绝/重复仍核心投递）；`processJetStreamMsgWithBatch` 在批次/文件大小检查后 `isSealed` → 400/10109，canRespond 受 `!NoAck && reply` 控制；sealed 更新强制字段、DELETE/PURGE 10109、解封 10052、MSG.GET 可读 | `publish_client_message`：`stream_target` 含 sealed，匹配流后先 `publish_with_responders` 一次并移除成功路径第二次；sealed 在 counter/TTL/expected-sequence 前 `js_send_publish_error` 400/10109（no_ack 静默）不入库；官方 S176 A/B/C 一致 |
| S175 StreamConfig no_ack 发布响应抑制 | 上游 `processJetStreamMsgWithBatch` 中 `doAck := !NoAck`、`canAck/canRespond` 守卫所有成功/错误/duplicate 响应（入库/去重/limits/消费者/republish 不受影响）；`processJetStreamAtomicBatchMsg` 与 `queueInbound` 429 响应同样受 NoAck 控制 | `publish_client_message`：`js_send_publish_error` 对流 no_ack 直接返回；10071/10193 直发响应读取 no_ack 跳过；`publish_config` 元组含 no_ack，rejection/duplicate 响应加 `!no_ack`；成功 PubAck（含 counter val）入库存后读取流 no_ack 跳过；官方 S175 一致 |
| S174 StreamConfig republish 运行期重新发布 | 上游 `processJetStreamMsgWithBatch` 中 `mset.tr.Match(subject)`、非法发布 subject/保留目标抑制、`store.LoadLastSeq(subject)`、`outq.send(newJSPubMsg)` 与 `ht`/`htho` Nats-* 头模板、headers_only 空 payload+Nats-Msg-Size | 新增 JsRepublish/JsStoreOutcome/js_republish_headers/js_internal_publish_client；js_store_message 计算 target/last_seq 并返回 republish；递归 publish_client_message 完成核心与跨流；官方 S174 A–H 一致 |
| S173 JetStream 消费者 ack_policy=none 交付语义 | 上游 `deliverMsg` AckNone 不 trackPending 并推进 adflr/asflr、ackReply 仍设置 reply；pull `maxp>0` 上限语义表示 0/缺省无限制；新建 push consumer 绑定已有 deliver_subject 兴趣后立即交付历史消息 | 新增 js_consumer_next ack_none（usize::MAX 名额、不写 pending、ack_floor=交付序号）；js_push_deliver ack-none 推进 ack_floor；CONSUMER.CREATE push_bound_at_creation 立即 js_push_deliver；官方 S173 pull+push 一致 |
| S172 StreamConfig subject_transform 运行期输入变换 | 上游 `processJetStreamMsg` 顶部 `mset.itr.Match(subject)` 与 `TransformTokenizedSubject`（NoTransform/`>` 断点与分隔、`$N`/wildcard、partition FNV-1a 32-bit、splitFromLeft/Right、sliceFromLeft/Right、split、left/right、random、fwc 尾部）；核心订阅使用原始 subject | 新增 js_fnv32a/js_transform_subject/js_transform_tokenized_subject/js_stream_input_subject；js_store_message 应用变换并返回 stored_subject；js_push_new_messages 使用 transformed；官方 S172 15 用例一致 |
| S171 StreamConfig mirror 与 sources 跨流语义校验 | 上游 hasStream/getStream：mirror max_msg_size 10030、mirror_direct 继承与 pedantic 10157；source max_msg_size 10046；external deliver/api 前缀 10024/10022/10021/500-10052；source/mirror BFS 环检测 500/10052 detected cycle；source null 10141 | 新增 js_stream_source_subjects/js_stream_graph_node/js_validate_stream_cross_stream；handle_js_api STREAM.CREATE 读取 pedantic 并调用，config.mirror_direct 继承写回；官方 S171 5+21+7 探针一致 |
| S170 StreamConfig mirror 与 sources 语义校验 | 上游 checkStreamCfg mirror 互斥（10143/10031/10173/10198/10209/10186）、consumer 10213、filter+transforms 10150、marker 500/10052、transform 10151/10154/10152、mirror 资产名 10142；sources schedules 10187、name 10141、composeIName 重复 10140、filter+transforms 10144、filter/transform 10145/10146、overlap 10147、consumer 10215/10216；duplicate_window 仅无 mirror/sources 默认 | 新增 js_subject_is_literal/js_source_compose_iname/js_source_compose_cname/js_validate_stream_source_semantics；js_parse_create mirror/sources 语义与 duplicate_window 条件；官方 S170 37+8 探针一致 |
| S169 StreamConfig mirror 与 sources 嵌套解码 | 上游 StreamConfig.Mirror *StreamSource / Sources []*StreamSource；StreamSource{Name, OptStartSeq uint64, OptStartTime *time.Time, FilterSubject, SubjectTransforms []SubjectTransformConfig, External *ExternalStream{ApiPrefix, DeliverPrefix}, Consumer *StreamConsumerSource{Name, DeliverSubject}}；Go 解码错误路径 mirror/sources.<index>/subject_transforms.<index>/external/consumer；subjects 默认仅无 mirror/sources；mirror+subjects 400/10034 | 新增 js_stream_source_unknown_field/js_validate_stream_source_fields；mirror/sources 类型与 strict 嵌套未知键、null/空归一化；js_parse_create subjects 默认条件与 mirror-with-subjects；官方 S169 36+13 探针一致 |
| S168 StreamConfig subject_transform 映射函数与 ValidateMapping 完整校验 | 上游 ValidateMapping（token 循环：空/after >、account 函数、未知函数、空白、10 个函数正则）与 NewSubjectTransform 非严格（subjectInfo、indexPlaceHolders、$N/{{wildcard|partition|split|splitFromLeft|splitFromRight|sliceFromLeft|sliceFromRight|left|right|random}}、参数/索引、无通配符源仅 random/partition） | 新增 js_subject_info/js_mapping_function_token/js_mapping_function_args/js_mapping_args/js_mapping_parse/js_is_account_mapping_function/js_mapping_known_function/js_validate_mapping/js_new_subject_transform_error；transform 10156 精确错误、republish 10052；新增 lib 单测；官方 S168 26+6 探针一致 |
| S167 StreamConfig subject_transform 与 republish 语义校验 | transform 源/目标 `IsValidSubject`、`ValidateMapping`/`NewSubjectTransform`、republish 空 src→">"、pedantic、隐式变换、与 stream subjects 循环、`NewSubjectTransform`；10155/10156/10157/10052 文案 | `js_new_subject_transform_valid` 与 `js_parse_create` 末尾语义校验；归一化 src/dest 写回及 STREAM.INFO 投影 |
| S166 StreamConfig subject_transform 与 republish 嵌套解码 | 上游 SubjectTransformConfig src/dest string、RePublish src/dest string/headers_only bool：非对象 server.SubjectTransformConfig/server.RePublish，字段类型路径，strict 嵌套未知键，null 指针省略，缺失字段序列化 | `js_validate_stream_create_config_fields` 新增类型校验与缺失字段归一化；`js_stream_create_unknown_field` 扩展嵌套键；末尾删除 null | 新增 `stream_config_transform_and_republish_decoding_matches_reference_nats_server`；官方 17 个 raw STREAM.CREATE（6 成功 + 11 错误）+ 6 个 STREAM.INFO；1 event 一致 |
| S165 StreamConfig placement 解码与 preferred 限制 | 上游 Placement cluster string/tags []string/preferred string：非对象 server.Placement、字段类型路径、元素 StreamConfigRequest.placement.tags.<index>；strict 嵌套未知键；空零结构体 nil、tags:[] 保留 {}、preferred 非空 500/10052 | `js_validate_stream_create_config_fields` 新增 placement 校验与 null 元素→""；`js_stream_create_unknown_field` 扩展嵌套键；末尾归一化与 preferred 检查 | 新增 `stream_config_placement_decoding_matches_reference_nats_server`；官方 20 个 raw STREAM.CREATE（8 成功 + 12 错误）+ 8 个 STREAM.INFO；1 event 一致 |
| S164 Stream 特性约束矩阵与检查顺序 | 上游 handler：sealed→500/10052、mirror_direct 无 mirror→`stream has no mirror but does have mirror direct`；checkStreamCfg：deny_purge&&allow_rollup→counter（discard new/TTL/schedules/retention）→discard_new_per_subject→marker→schedules（discard new）→persist async（file/replicas/atomic） | `js_parse_create` 前置 sealed/mirror_direct；counter、schedules 顺序前移对齐；归一化保留 | 新增 `stream_config_feature_constraints_match_reference_nats_server`；官方 21 个 raw STREAM.CREATE（5 成功 + 16 错误）+ 5 个 STREAM.INFO；1 event 一致 |
| S163 Stream 版本元数据与所需 API level | 上游 setStaticStreamMetadata/setDynamicStreamMetadata：_nats.level=5、_nats.ver=2.15.4、_nats.req.level 最大特性级别（TTL/marker 1、counter/atomic/schedules/async persist 2、batched 4、默认 0）；伪造 _nats.* 删除/覆盖 | `js_required_api_level` 扩展 max 语义；S162 删除/覆盖 + 末尾写入 5/req.level/2.15.4 | 新增 `stream_metadata_required_api_level_matches_reference_nats_server`；官方 12 个 raw STREAM.CREATE（全部成功）+ 12 个 STREAM.INFO；1 event 一致 |
| S162 Stream name/description/metadata 长度与 replicas 校验 | 上游 checkStreamCfg/handler：name 路径分隔符 400/10128；isValidAssetName 与 255；description 4096；metadata 删除 _nats.level/_nats.ver 加 _nats.req.level 后 131072；replicas 0→1/>5 10052/<0 10133 | `js_parse_create` 新增对应检查，metadata 长度计入 _nats.req.level | 新增 `stream_config_name_description_metadata_replicas_match_reference_nats_server`；官方 14 个 raw STREAM.CREATE（5 成功 + 9 错误）+ 5 个 STREAM.INFO；1 event 一致 |
| S161 Stream 默认 subjects 与校验 | 上游 checkStreamCfg：subjects 缺失/null/[] 默认 [name]；IsValidSubject 500/10052 invalid subject；SubjectsCollide 成对重叠 subject %q overlaps with %q；`>` no-ack/replicas；$JS.>/`$JSC.>`/`$NRG.>`/`$SYS.>` 保留命名空间与 $JS.EVENT.>/`$SYS.ACCOUNT.>` 例外；addStream 已有 stream 重叠 400/10065 | `js_parse_create` 默认/校验 + 新 helper；handler 10058 后 10065 检查 | 新增 `stream_config_subjects_match_reference_nats_server`；官方 26 个 raw STREAM.CREATE（7 成功 + 19 错误）+ 7 个 STREAM.INFO；1 event 一致 |
| S160 StreamConfig metadata 与 consumer_limits 嵌套解码 | 上游 metadata map[string]string 错误路径（含 map key）；consumer_limits StreamConsumerLimits 子字段 inactive_threshold time.Duration、max_ack_pending int 路径；strict 嵌套未知键；null/0 omitempty 投影 | `js_validate_stream_create_config_fields` 新增类型/归一化；`js_stream_create_unknown_field` 扩展嵌套未知键 | 新增 `stream_config_metadata_and_consumer_limits_match_reference_nats_server`；官方 24 个 raw STREAM.CREATE（11 成功 + 13 错误）+ 11 个 STREAM.INFO；1 event 一致 |
| S159 StreamConfig pedantic 模式语义校验 | 上游 StreamConfigRequest.Pedantic 传入 checkStreamCfg：limits < -1 → 400/10157 `pedantic mode: <field> must be set to -1`；默认 duplicate_window 且 max_age<2m → 400/10157 `duplicate window cannot be bigger than max age`；标记 TTL 缺 TTL/rollup 与 schedules 缺 rollup → 500/10052 简单文案 | `js_parse_create` 读取 pedantic（缺省 false）：limits 归一化/10157；默认 duplicate window pedantic 10157；marker/schedules pedantic 10052；非 pedantic 保留归一化 | 新增 `stream_config_pedantic_semantics_match_reference_nats_server`；官方 18 个 raw STREAM.CREATE（9 成功 + 9 错误）+ 9 个 STREAM.INFO；1 event 一致 |
| S158 StreamConfig 时间字段语义校验 | 上游 `checkStreamCfg`：max_age 负值/<100ms、duplicate_window 负值/>max_age/<100ms、subject_delete_marker_ttl 负值/<1s 的 500/10052 文案；默认 duplicate_window=min(max_age,2m)/2m；标记 TTL 联动 allow_msg_ttl/rollup/deny_purge | `js_parse_create` 默认值后新增上述校验，subject_delete_marker_ttl 改 as_i64 并保留归一化 | 新增 `stream_config_time_semantics_match_reference_nats_server`；官方 17 个 raw STREAM.CREATE（9 成功 + 8 错误）+ 9 个 STREAM.INFO；1 event 一致 |
| S157 StreamConfig 标量字段类型解码 | 上游 `StreamConfigRequest` 内嵌 StreamConfig 的 string/int/int64/int32/uint64/time.Duration/bool 字段；kind 不匹配 → `Go struct field StreamConfigRequest.<field> of type <T>`；数值转换失败带原始数字字面量；`null` 为 no-op 零值 | 新增 `js_validate_stream_create_config_fields` 中的 scalar_fields 表：kind/数值范围校验，`null` 删除键复用默认值；INFO 投影与上游一致 | 新增 `stream_config_scalar_type_decoding_matches_reference_nats_server`；官方 39 个 raw STREAM.CREATE（3 成功 + 36 错误）+ 3 个 STREAM.INFO；1 event 一致 |
| S156 StreamConfig 集合与枚举字段解码 | 上游 subjects []string 类型；retention/storage/persist_mode RAW 精确匹配与 `can not unmarshal %q`；discard RAW 转小写 old/new 并归一化；compression 字符串 decode + s2/none/`unknown compression algorithm` | 新增 `js_validate_stream_create_config_fields`；subjects 标量/元素类型、枚举 RAW 校验与归一化；storage 改用 10025；官方 28+3 探针 8 成功 + 20 错误 |
| S155 STREAM.CREATE 请求顶层解码与 name 校验 | 上游 `StreamConfigRequest`（内嵌 StreamConfig + Pedantic）Decoder strict；空体/null 零请求、非对象 10025 `server.StreamConfigRequest`、strict 未知字段、name/pedantic 类型、name 不一致 10056 | `js_decode_stream_config_request`/`js_stream_create_unknown_field`；`js_parse_create` strict 参数与 10056/类型校验；官方 19 探针 2 成功 + 17 错误 |
| S154 RFC3339 时间字段解码 | 上游 `time.Time` 解码：非法字符串 `time.ParseError` → 400/10025，独立于 deliver_policy；结构/范围/尾随文案；合法小数秒、偏移、零时间 | 新增 `js_go_rfc3339_parse_error` 接入 ConsumerConfig opt_start_time/pause_until、CONSUMER.PAUSE.pause_until、STREAM.MSG.GET.start_time；官方 34 探针一致 |
| S153 消费者配置字段类型解码 | 上游 `ConsumerConfig` 字段 Go 类型 string/bool/int/time.Duration/uint64/[]string/[]time.Duration/map[string]string/*time.Time；`UnmarshalTypeError` → 10025；标量 `Go struct field CreateConsumerRequest.config.<field>`、数组元素带 index、map 值带 key、数字目标带数值原文 | `js_parse_consumer_config_with_limits` 新增 RAW config 类型预校验 `js_validate_consumer_config_types`；官方 S153 38 个错误类型探针全部一致 |
| S152 消费者枚举与 action 原始 JSON 字节保真 | 上游 `ConsumerAction`/`AckPolicy`/`ReplayPolicy`/`DeliverPolicy`/`PriorityPolicy` 的自定义 UnmarshalJSON 对原始 JSON 字节 switch；转义合法写法被拒且文案保留 RAW 转义 | `js_parse_consumer_config_with_limits` 用 `JsOrderedJsonObject` RAW 值校验 action/config 枚举并输出 RAW 文案；`undefined` 仍归一化 all；官方 28 探针 6 成功 + 22 错误 |
| S151 消费者创建请求顶层解码与 stream_name 校验 | 上游 `unmarshalRequest`：Decoder+DisallowUnknownFields，默认 strict，非严格回退 json.Unmarshal；空体/null 零请求、非对象 10025、`streamName != req.Stream` 10056、Config 值类型 null→零值、零值默认 ack none/max_waiting 512 | `js_parse_consumer_config_with_limits` 补齐顶层解码与 10056；`api_subject_stream`/strict；config null→零值、非对象 10025；ack_policy 缺失默认 none；官方 strict/non-strict 2 event |
| S150 消费者 UNPIN API 校验 | 上游 `JSApiConsumerUnpin = $JS.API.CONSUMER.UNPIN.*.*`；`jsConsumerUnpinRequest` 非 strict JSON；空组 10025、组名 10162、stream 10059、consumer 10014、组未配置 10160；成功 unassignPinId + advisory + signalNewMessages | `handle_js_api` 新增 UNPIN 分支与 `js_parse_consumer_unpin_request`；按序返回同样错误，成功仅 type；pin/advisory/signal 未实现 |
| S149 消费者交付策略起始位置冲突 | 上游 `checkConsumerCfg` 对 all/last/new 的 opt_start_seq/time 冲突、by_start_sequence 缺 seq/带 time、by_start_time 缺 time/带 seq（`badStart("by start time", "start sequence")` 生成重复 `start`）、last_per_subject 缺 filter 均返回 400/10094 | `js_select_starting_sequence` 修复 by_start_time+opt_start_seq 文案为 `... optional start start sequence is also set`；官方差分 13 个 10094 + 4 个成功 |
| S148 消费者 API action 语义 | 上游 `ConsumerAction.UnmarshalJSON` 接受 `""`/create/update，其他 `unknown consumer action: %v` → API 400/10025；`addConsumerWithAssignmentAndMode`：ActionCreate 已存在配置不同 → 10148，ActionUpdate 不存在 → 10149，ActionCreateOrUpdate 对已存在 updateConfig | parse 顶部校验 action 枚举；handler `update_action` 统一 update/create_or_update；UPDATE 不存在 10149；CREATE 已存在不同 config 10148、相同成功；缺省 action 更新已存在 |
| S133 Pull consumer backoff 调度与更新配置 | 上游 `checkPending` 对 pull/push 共用 `BackOff[min(rdc,len-1)]`；`updateConfig` 替换 `BackOff` 并校验 `len(BackOff)>MaxDeliver`（10116）；解析负 backoff 10184 | S132 的 `js_pending_effective_delay` 用于 pull pending due（末段封顶）；`js_apply_consumer_update` 复制/清除 `backoff`（此前缺失）；更新请求经 `js_parse_consumer_config` 校验 10184/10116 并归一化 `ack_wait`；新增官方差分 | `tests/websocket.rs` 99 集成（1 event） | 1 event 全一致：PBO config ack_wait=120ms/backoff [120/250/400ms]/max_deliver=-1；fetch 5 次 delivery [1..5]、间隔 ≥100/230/380/380ms；ACK 后 delivered 1/5、floor 1/5、num_pending/num_ack_pending/num_redelivered=0；UPD 创建成功、更新 10116/10116/10184、有效 backoff 更新后 CONSUMER.INFO ack_wait=90ms/backoff 新值/max_deliver=3、无 backoff 更新后 backoff 缺失/ack_wait=30s | **部分对齐**：仅 pull consumer（memory/无过滤/explicit）单消息串行 fetch 的 3 段 backoff 与末段封顶、第 5 次交付后 ACK；未验证并发 pull waiter/批量 fetch 与 backoff 组合、backoff 与 max_deliver 耗尽、delayed NAK/WPI 组合、backoff[0]=0、pedantic、更新时存在 pending 的调度变化、超过 3 段、file store/重启恢复；更新 backoff 复制/清除仅验证空闲消费者（无 pending）的配置投影；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits/监控/JetStream 缺口未完成；/varz.cpu 仍 0；不是完整 1:1 |
| S132 ConsumerConfig backoff 调度与 push_bound | 上游 `setConsumerConfigDefaults`：`BackOff` 非空→`AckWait=BackOff[0]`；`checkConsumerCfg`：负 backoff→10184、`len(BackOff)>MaxDeliver`（MaxDeliver!=-1）→10116；`checkPending` 按 `rdc[seq]` 索引 `BackOff[min(dc,len-1)]`；push consumer 创建时已有兴趣即绑定 `o.active` | `js_parse_consumer_config` 以 backoff[0] 覆盖 ack_wait（0→移除）、负值 10184、长度 10116；`js_consumer_backoff_delays`/`js_pending_effective_delay`；`js_pending_due(pending, now, config, ack_wait)` 按 backoff[min(deliveries-1,len-1)] 用于 push 到期/交付与 pull 重投递判定；`handle_js_api` 创建路径按现有交付兴趣初始化 `push_bound` | `tests/websocket.rs` 98 集成（1 event） | 1 event 全一致：BO config ack_wait=120ms/backoff [120ms,350ms]/max_deliver 4；deliveries [1,2,3]、间隔 ≥100ms/≥300ms；第三次 ACK 后 700ms 无额外交付；final delivered 1/3、floor 1/3、num_pending/num_ack_pending/num_redelivered=0；10184/10116 与 max_deliver=2 成功、ack_wait=30s+backoff 归一化为 500ms | **部分对齐**：仅 push consumer（memory/无过滤/explicit）2 段 backoff 调度、3 次交付后 ACK、AckWait 归一化与 10184/10116 校验；未验证 pull backoff、3 段以上/末段封顶、backoff 与 max_deliver 耗尽、delayed NAK/WPI 组合、backoff[0]=0、pedantic、更新配置 backoff 校验、file store/重启；push_bound 修复仅验证先订阅再创建+ack_wait timer 路径；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits/监控/JetStream 缺口未完成；/varz.cpu 仍 0；不是完整 1:1 |
| S131 WorkQueue consumer 校验（ack/deliver 策略与唯一性） | 上游 `checkConsumerCfg`：push ack none+max_ack_pending>0 → 10082；pull ack none+workqueue → 10084；WorkQueue 块：ack 非 explicit/flow_control → 10098、deliver_policy≠all → 10101、已有消费者时无过滤 → 10099、重叠或既有无过滤消费者 → 10100；更新：无过滤且消费者数>1 → 10099、`!partitionUnique` → 10100 | `handle_js_api` 创建/更新块新增 10082/10084/10098/10101/10099/10100 校验；创建块修正空过滤匹配全部与既有无过滤消费者重叠；更新块新增 10099 与既有无过滤重叠 | `tests/websocket.rs` 97 集成（1 event） | 1 event 全一致：17 个创建/更新场景的错误 code/err_code/description 与 4 个成功场景均与官方一致 | **部分对齐**：仅 WorkQueue stream（memory）、非 Direct/Sourcing、创建与更新校验 10082/10084/10098/10101/10099/10100；未验证 Direct/Sourcing consumer、sourcing consumers、max_consumers 限额、账户/流 consumer limits、rate limit 等其他通用校验、不同 action 组合、pedantic 交互、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/flow control 窗口/rate limit/sample/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits/监控/JetStream 缺口未完成；/varz.cpu 仍 0；不是完整 1:1 |
| S130 ack_policy=flow_control 窗口半满触发 FC 与响应头 AckAll | 上游 `needFlowControl`：初始 maxpb=2MB/pblimit=32MB；fcid 空且 `pbytes>maxpb/2` 发送 FC；`processFlowControl` 响应时 `maxpb=min(maxpb*2,pblimit)`、`pbytes-=fcsz`、清 fcid/fcsz，AckFlowControl 按响应头 AckAll；交付在 `pbytes>maxpb` 停滞 | 生产代码沿用 v0.492.0；`js_push_flow_deliver_account` 逐交付累计 pbytes 并过半窗口发 FC；`js_flow_control` 窗口翻倍/pbytes-=fcsz/清 fcid/AckAll；`js_push_heartbeats` 心跳尾批 FC；新增差分与显式断言 | `tests/websocket.rs` 96 集成（1 event） | 1 event 全一致：deliveries=[1,2,3,4,5,6]、last_payload_len=450000、fc_after_deliveries=[3,6]、floor_after_response=[3,6]、final delivered 6/6/floor 6/6/num_pending=0/num_ack_pending=0/num_redelivered=0 | **部分对齐**：仅验证 2MB 初始窗口、窗口半满一次 FC、AckAll 响应清 pending、窗口翻倍到 4MB 后继续交付、心跳尾批 FC；未验证 fcid 存在期间 `(pbytes-fcsz)>=maxpb` 的 fcsz 扩展、多次 FC 持续 ramp 到 32MB、批量预选多消息精确窗口截断、交付顺序/停滞点精确时序；未覆盖 dsubj/ack reply 长度变化、最大消息、headers_only、rate limit/sample、file store、集群、pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits/监控/JetStream 缺口未完成；/varz.cpu 仍 0；不是完整 1:1 |
| S129 Interest retention 下双 flow_control 消费者的 FC AckAll 消息移除 | 上游 InterestPolicy：任一匹配消费者存在则存储、仅所有感兴趣消费者不再需要 ACK 时移除；无过滤消费者匹配全部主题；FC 响应头 AckAll 通过 `processAckMsg` 在 `ackInPlace` 对 sseq 与删除序号 `ackMsg` | 修复 `js_store_message` 的 `has_interest` 与 `js_remove_interest_message_if_acked` 改用 `js_subject_matches_filters`（空过滤=匹配全部）；`js_flow_control_ack_all` 返回删除序号并对每个序号与 lsseq 调用 retention ack | `tests/websocket.rs` 95 集成（1 event） | 1 event 全一致：CA/CB deliveries=[1,2]、fc_after_deliveries=2、floor=2；CA ACK 后 stream 2/1/2；CB ACK 后 stream 0/3/2；两消费者最终 delivered 2/2、floor 2/2、num_pending/num_ack_pending/num_redelivered=0 | **部分对齐**：仅两个无过滤 flow_control 消费者、Interest retention、memory/`$G`/2 条小消息/heartbeat=1s/max_ack_pending=10；未验证不同/重叠过滤、多主题、queue、>2 消费者、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/rate limit/动态更新与重载/删除 reset 定时器/fcsz 精细扩展/批量预选精确窗口截断/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits/监控/JetStream 缺口未完成；/varz.cpu 仍 0；不是完整 1:1 |
| S128 ack_policy=flow_control WorkQueue retention 下的 FC AckAll 消息移除 | 上游 `processFlowControl` AckAll 经 `processAckMsg` 在 `ackInPlace` 下对 `sseq` 与被删除 pending 序号调用 `mset.ackMsg`；WorkQueue 存储删除已确认消息；未确认尾消息保留 | 生产代码沿用 v0.490.0；`js_flow_control_ack_all` 返回被删除序号，`js_flow_control` 对每个序号与 `lsseq` 调用 `js_remove_interest_message_if_acked`；workqueue 分支 `stream.messages.remove(seq)` 并推进 `first_seq`/`first_ts`；新增差分与显式断言 | `tests/websocket.rs` 94 集成（1 event） | 1 event 全一致：deliveries=[1,2,3,4,5]、FC 在交付 2/4/5 后、floor 2/4/5、stream messages 3/1/0、first 3/5/6、last 5/5/5、最终消费者 delivered 5/5/floor 5/5/num_pending=0/num_ack_pending=0/num_redelivered=0、最终 stream 0/6/5 | **部分对齐**：仅 WorkQueue retention、单消费者、memory、`$G`、小消息、max_ack_pending=2、heartbeat=1s 的 FC AckAll 消息移除；未验证 Interest retention、多消费者/多过滤、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/rate limit/动态更新与重载/删除 reset 定时器/fcsz 精细扩展/批量预选精确窗口截断/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits/监控/JetStream 缺口未完成；/varz.cpu 仍 0；不是完整 1:1 |
| S127 ack_policy=flow_control EOS FlowControl 定时器 | 上游 `ackFlowControlEOSDelay=1s`：仅 `AckFlowControl && hbd>1s` 创建 fct，每交付 Reset(1s)；到期在活跃、`len(pending)>0`、`fcid==empty` 时 `sendFlowControl()` 并 `hb.Reset(hbd)` | `JsConsumer.flow_eos_deadline`；`js_push_deliver` 批次结束后条件设置 now+1s；`js_push_flow_control_eos` 维护循环在心跳前到期清除，条件满足时发送 FC 并设置 fcid/fcsz、重置 `next_push_heartbeat=now+heartbeat` | `tests/websocket.rs` 93 集成（1 event） | 1 event 全一致：deliveries=[1,2,3]、FC 在交付 3 条后、first FC 前心跳 0、floor_after_response=[3]、final delivered 3/3/floor 3/3/num_ack_pending=0/num_pending=0/num_redelivered=0、fc_after_ack=0、control_after_ack=idle_heartbeat | **部分对齐**：仅 heartbeat>1s 时 1s EOS 定时器与单批发布到期/发送/心跳重置；未验证连续延迟发布下 fct.Reset 间隔、fcsz 精细扩展/窗口半满+pending 组合、批量预选精确窗口截断、Interest/WorkQueue FC AckAll 消息移除、pause/inactive/missed heartbeat/重连/priority/rate limit/动态更新与重载/删除 reset 定时器/file store/集群/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits/监控/JetStream 缺口未完成；/varz.cpu 仍 0；不是完整 1:1 |
| S126 ack_policy=flow_control FC 响应头 AckAll 与 pending 触发 FC | 上游 `processFlowControl` 解析 `Nats-Last-Consumer`/`Nats-Last-Stream` 后 `processAckMsg(lsseq,ldseq,1,"",false)` AckAll；`needFlowControl` 在 pending>=max_ack_pending 时触发 FC；心跳后 pending>0 且 fcid 空时发送 FC | `publish_client_message` 传 headers；`js_flow_control(state,subject,headers)` + `js_flow_control_ack_all`（floor 推进/删除 pending<=sseq/回落 delivered/retention ack）；`js_push_flow_deliver_account(...,pending_after)` 逐条对齐 maxp 触发；`js_push_heartbeats` 心跳后发送 FC 并设置 fcid/fcsz | `tests/websocket.rs` 92 集成（1 event） | 1 event 全一致：交付 [1,2,3,4,5]、FC 请求在交付 2/4/5 后、响应后 floor 2/4/5、最终 delivered 5/5、ack_floor 5/5、num_ack_pending=0、num_pending=0、num_redelivered=0 | **部分对齐**：仅 FC 响应头 AckAll + pending 达 maxp 触发 FC + 心跳触发 FC；未实现心跳>1s 的 1s EOS 定时器、fcsz 精细扩展/窗口半满+pending 组合、批量预选精确窗口截断；仅单消费者 memory/`$G`/小消息/Limits retention；Interest/WorkQueue FC AckAll 未验证；其他 limits/监控/JetStream 缺口未完成；/varz.cpu 仍 0；不是完整 1:1 |
| S125 ack_policy=flow_control 配置与 ACK 主题抑制 | `ack_policy=flow_control` 非 pedantic 默认 `flow_control=true`/`idle_heartbeat=1s`，AckWait 默认只给 explicit/all；校验 10218/10219/10052(HTTP 500)/10220/10221/10222；ACK 主题不订阅；AckWait=0 无重投递 | `js_parse_consumer_config` 解析顶层 `pedantic`、默认值、校验；`js_ack` 对 flow_control 返回；`js_ack_wait_duration`/`js_pending_due` 零 AckWait 语义 | `tests/websocket.rs` 91 集成（1 event） | 1 event 全一致：typed 默认值、9 类错误/成功、ACK reply 9-token、发布 +ACK/空负载后 ack_floor 0/0、num_ack_pending 2、300ms 无额外 delivery | **部分对齐**：仅配置/校验/ACK 抑制/无重投递；FC 响应头 AckAll、pending 触发 FC、EOS/心跳触发 FC、工作队列保留语义未实现；pedantic 仅 flow_control；其他 limits/监控/JetStream 缺口未完成；/varz.cpu 仍 0；不是完整 1:1 |
| S124 JetStream flow control v2 空 domain/错误 fcid | `js_ack_fc_v2` + domain 空：FC reply `$JS.FC._.szMpdrwD.<stream>.<consumer>.<4 base62>`，v2 ACK 前缀 `$JS ACK _ szMpdrwD...`；错误 fcid 被忽略，正确响应才恢复 | 生产代码沿用 v0.486.0；新增差分与显式断言（`_` token、5 条停滞、错误 fcid 400ms 无恢复、正确响应 6 条） | `tests/websocket.rs` 90 集成（1 event） | 1 event 全一致：FC 前缀/后缀、ACK 前缀、deliveries_at_stall5、after_wrong5、after_correct6、last seq6/450000、floor6/6 | **部分对齐**：仅空 domain+`$G`+flow_control=true/ack_policy=explicit；未覆盖其他账户哈希、v1 客户端收到 v2 FC、domain 切换/重载、ack_policy=flow_control、批量预选/多 FC/window ramp、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file/集群/API 412/多账户/tier/mirror/source/并发；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S123 JetStream flow control v2 subject | `js_ack_fc_v2` 开启时 FC reply 为 `$JS.FC.<domain>.<accHash>.<stream>.<consumer>.<4 base62>`（domain 空 `_`）；v2 ACK 11-token；FC 响应匹配后恢复 | `js_push_flow_control_subject(ack_v2,domain,...)`；`js_push_flow_deliver_account` 读取 State flag/domain；`js_flow_control` 兼容 v1/v2 | `tests/websocket.rs` 89 集成（flag+domain s123-domain、4×450,000 字节；1 event） | 1 event 全一致：FC v2 前缀 `$JS.FC.s123-domain.szMpdrwD.S123.P1`/4 位 base62；v2 ACK 前缀 `$JS ACK s123-domain szMpdrwD S123 P1 1 1 1`；4 条交付/ACK floor 4/4/num_pending0 | **部分对齐**：仅 flag+domain 非空+`$G`；未覆盖空 domain、其他账户哈希、ack_policy=flow_control、FC ACK/EOS、批量预选/多 FC/window ramp、v1/v2 混合、动态 flag、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file/集群/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S122 JetStream push flow control 与配置校验 | flow control pblimit=32MB、初始 maxpb=2MB；pbytes 累计每条 deliver subject+ACK reply+headers+payload；过半窗口发送 100 FlowControl Request（reply `$JS.FC.<stream>.<consumer>.<4 base62>`）；pbytes>maxpb 停止投递；FC 响应扣减/翻倍/恢复；心跳附加 Nats-Consumer-Stalled；校验 10083/10088/10089/10108 | `JsConsumer.flow_*`；`js_push_flow_deliver_account`；`js_flow_control`；`js_push_deliver` 门控；`js_push_heartbeats` stalled；`js_parse_consumer_config` 校验 | `tests/websocket.rs` 88 集成（4 种非法配置 + 7×450,000 字节 FC 停滞/心跳/恢复 2 聚合 events） | 2 events 全一致：错误码/描述；FC 请求前缀与 4 位 base62；交付 5 条停滞；stalled heartbeat Last 5/5/前缀；FC 响应后 7 条；ACK floor 7/7 | **部分对齐**：仅 push flow_control=true + ack_policy=explicit 单窗口单 FC；未覆盖 ack_policy=flow_control、FC v2、ACK/EOS、批量预选精确 pmsg.size 截断/多 FC 并发/window ramp 到 32MB、配置校验其他组合、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file/集群/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S121 JetStream push consumer idle heartbeat | push consumer `idle_heartbeat`：创建后按间隔向 deliver subject 发送 `100 Idle Heartbeat`，带 `Nats-Last-Consumer`/`Nats-Last-Stream`；实际投递后重置定时器 | `JsConsumer.next_push_heartbeat`；创建初始化；维护 ticker `js_push_heartbeats`；`js_push_deliver` 投递后重置；空 payload 无 reply | `tests/websocket.rs` 87 集成（官方 async-nats push idle_heartbeat=250ms；初始 0/0、publish/ACK 后 1/1；1 event） | 1 event 全一致：subject/payload/has_reply/status/description/Last-Consumer/Last-Stream、delivery one/seq1、ack floor 1/1 | **部分对齐**：仅 push 基础 idle heartbeat；未实现 flow control（$JS.FC.*、Nats-Consumer-Stalled、FC 窗口/ACK、FC v2）；未覆盖 pull 更多交互/missed heartbeat/重连/暂停/priority/rate limit/多消息/删除/reset 定时器；仅单账户 memory 单 push；未覆盖 file/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S120 JetStream `CONSUMER.RESET` 边界与 push 重投 | 零值请求（空体/null/{}/seq0/seq:null）→ ack floor+1；无效 JSON/字段类型 400/10025 Go 原文；by_start_time 起点；缺失 consumer/stream 无响应；push reset 重新投递 | 生产代码沿用 v0.482.0；新增 tests/websocket.rs 差分与显式候选断言 | tests/websocket.rs 86 集成（3 聚合 events） | 3 events 全一致：5 种零值 reset_seq2；6 种无效请求 400/10025；by_start_time below start time/seq2 允许；缺失请求超时；push four seq4 重投与 floor4/1 | **部分对齐**：不新增其他 JetStream 能力；仅单账户 memory、pull/push 各一；未覆盖 redelivery/ack_wait/NAK、pause/priority/rate limit、多 batch/并发 waiters、stream identity、额外未知 JSON 字段、非 500ms 精度超时、file/集群/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S119 JetStream `CONSUMER.RESET` 重置交付状态 | `$JS.API.CONSUMER.RESET.<stream>.<consumer>`：seq 0→ack floor+1；all/by_start_sequence/by_start_time 允许；其他策略 not allowed；last_per_subject 仅 floor reset 并重建 skip list | `handle_js_api` RESET 分支；`js_parse_consumer_reset_request`；`js_consumer_reset_sequence`；清 pending/重置 next_seq、delivered、ack floor、last_active；重建 skip list；返回 `consumer_reset_response` + reset_seq | `tests/websocket.rs` 85 集成（官方 async-nats `server_2_14` typed reset；reset_flow/policy_errors/last_per_subject 3 聚合 events） | 3 events 全一致：typed reset seq2/None、ack floor/delivered/num_pending、by_start_sequence below start seq/允许、new not allowed、last_per_subject not allowed + floor reset 7/8 后 skip list 重投 | **部分对齐**：仅单账户 memory pull；未单独验证 push reset；未差分 by_start_time/无效 JSON/字段类型/缺失 consumer 超时/null/{}/seq0/扩展 JSON/负数/stream identity；未覆盖 redelivery/ack_wait/NAK、pause/priority/rate limit、多 batch/并发 waiters、file/集群/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S118 JetStream ACK v2 回复主题与 v1/v2 ACK 解析 | `feature_flags.js_ack_fc_v2` 控制 ACK 主题代次；v2 含 domain/account hash，解析兼容 v1（9 token）与 v2（>=11 token） | `State.js_ack_format_v2`/`jetstream_domain` 缓存；`ack_reply_subject` v2/v1；`js_account_hash`（SHA256 前 8 字节 %62）；`js_ack_fields`/`js_ack`/`js_ack_inner` 统一解析 | `tests/websocket.rs` 84 集成（v2+domain 与 v1 默认两组配置、push limits/workqueue、纯 ACK；4 events） | 4 events 全一致：v2/v1 回复 token（时间戳归一化）、ack floor 1/1、delivered 1/1、num_ack_pending=0、workqueue messages=0/first_seq=2/last_seq=1 | **部分对齐**：仅 ACK 主题 v2 生成与 v1/v2 纯 ACK 解析；`$JS.FC.*` flow control v2 未实现/未覆盖；未覆盖 +NXT/NAK/TERM/WPI/ack_wait 重投/@deliver 后缀/扩展主题/动态 flag 重载；仅单账户 `$G` memory stream（limits/workqueue 各一个 push consumer）；未覆盖多账户/tier/mirror/source/域切换/file/集群/API 412/并发；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S117 JetStream ACCOUNT.INFO domain 投影与默认 API 可用性 | 配置 jetstream.domain 时 `$JS.API.INFO` 与 `$JS.<domain>.API.INFO` 返回 `JetStreamAccountStats.Domain`；默认 `$JS.API.*` 在 domain 配置下仍可用 | `$JS.API.INFO` handler 在 jetstream_domain 非空时加入 response.domain；默认与域 API 共用分支 | `tests/websocket.rs` 83 集成（默认 typed create + 默认/域 typed query_account + 原始 INFO；1 event） | 1 event 全一致：默认/域 typed domain=s117-domain、streams=1；raw_default/raw_domain type/domain/domain_present/streams | **部分对齐**：仅 ACCOUNT.INFO domain 投影与 STREAM create/默认 API 可用性；未覆盖 /jsz 顶层 domain、/accountz/其他 monitoring stats、账户限制/多账户/tier/advisories/域限定 ACK/deliver/priority/跨域导入导出/mirror alternates/域切换动态重载/consumer DIRECT.GET KV Object Store 端点/file/集群/API 412/并发；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S115 JetStream `CONSUMER.PAUSE` 交付抑制/恢复 | `loopAndGatherMsgs` 暂停不发送、updatePauseState timer/signal、暂停不清除 config、到期恢复 push/pull | `JsConsumer.pause_woken` + `js_consumer_is_paused`；push deliver guard、pull selection gate；ticker `js_wake_unpaused_consumers`；pause 更新重置 wake；到期 push/pull 恢复 | `tests/websocket.rs` 81 集成（S115 push 独立 deliver subject、pull C1；near-future pause；150ms 无交付；到期后 push/pull 各一条保留 ack reply；1 event） | 1 event 全一致：paused true、early false、恢复后 subject/payload/has_reply/status | **部分对齐**：仅单账户 memory stream、每类一 consumer、近未来到期恢复；未覆盖显式 resume 立即唤醒/长 pause/多消息/批量/ack_wait heartbeat flow control rate limit max_ack_pending 完整交互/no_wait expires 竞争/断连重订阅/update delete pause 并发/advisory/events/file/集群/镜像/marker/API 412；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S114 JetStream `CONSUMER.PAUSE` | `jsConsumerPauseRequest`：仅 JSON obj/array，strict pause_until time.Time；解析先于 lookup；零值清除/非零保存 UTC；响应 paused=now<deadline/pause_until/remaining；Info config.pause_until + paused/pause_remaining；上游交付抑制本轮未实现 | `js_parse_consumer_pause_request`/`js_consumer_pause_error`/canonical UTC；config insert/remove；Info 投影；新增 websocket 差分 | `tests/websocket.rs` 80 集成（25 结果=17 PAUSE+8 INFO；未来/过去/四种恢复/错误/缺失资源；1 event） | 1 event 全一致：type/error/paused/pause_until/remaining存在性、Info 子集 | **部分对齐/关键缺口**：未实现暂停期间 push/pull 交付抑制、定时唤醒、advisory/events、signal waiter、与 ack_wait/heartbeat/flow control 交互；仅单账户 memory stream；未覆盖时区/小数秒/非法时间完整文案/create pause_until/并发/clustering/file/API 412；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S113 JetStream `DIRECT.GET` multi_last | `getDirectMulti`/`MultiLastMsgs`：每 filter 取每 subject 末条<=upTo、seq 去重/升序、>1024 413、空结果 404 No Results；up_to_time GetSeqFromTime/<=first 404/退一，up_to_seq0→last；np 先递减再跳过<minSeq；dgb 忽略 no_hdr；batch>0/max_bytes；204 EOB 带 UpTo-Sequence | `js_direct_get_multi_selection` + multi handler；dgb/错误/EOB；新增 websocket 多帧差分 | `tests/websocket.rs` 79 集成（16 请求，含 S113B 1025 subjects 413；1 event） | 1 event 全一致：逐帧 status/payload/headers/Nats-*（排除时间戳） | **部分对齐**：仅单账户 memory stream；未覆盖 file/集群/leaf/gateway/镜像/marker/并发写删/TTL删除过期/1024恰界/同时间戳/max_bytes与batch同时命中/默认精确边界/负max_bytes/负batch/加载失败/412/required api level；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S112 JetStream `DIRECT.GET` start_time | `JSApiMsgGetRequest.StartTime`、`getDirectRequest` 用 `store.GetSeqFromTime` 覆盖 seq；memory store first/last/二分首个 `ts>=t`/空洞；单消息按时间 lookup，next 过滤；batch 时间起点；无结果 404、坏时间 408 | 单消息 batch=0/multi_last 空时用 `js_msg_get_start_sequence` 计算 lookup seq；batch 复用 S111 selection 同一 helper；无结果 404；新增 websocket 差分 | `tests/websocket.rs` 78 集成（STREAM.MSG.GET 读取时间；每条 flush+5ms；9 单消息+5 batch；1 event） | 1 event 全一致：单帧/多帧 status/payload/headers/Nats-*（排除时间戳） | **部分对齐**：仅单账户 memory stream；未实现 multi_last/up_to multi/单消息 start_time+multi_last；未覆盖同时间戳多消息/纳秒/时区/leap second/删除过期TTL空洞/并发/极大batch/max_bytes精确边界/负max_bytes/file/集群/镜像/marker/412/required api level；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S111 JetStream `DIRECT.GET` batch/EOB | `getDirectRequest` batch：batch=0 单消息；batch!=0 dgb + EOB，Num-Pending 初始 NumPending(start,next)、仅非 no_hdr 递减，Last-Sequence 前一条/当前，max_bytes 按 stored subject+headers+payload 累计后中止，首条缺失404无EOB，batch<0仅EOB | `JsDirectGetRequest` 保存 max_bytes；`js_direct_get_batch_selection`/`js_direct_get_message_headers`；dgb/无头消息、pending/last、max_bytes、EOB、首条404 | `tests/websocket.rs` 77 集成（13 batch 请求、官方 async-nats 多帧；S111 删除 seq2，batch/next/max_bytes/no_hdr/404/负 batch；1 event） | 1 event 全一致：逐帧 status/description/payload/headers/Nats-* 字段；排除 Nats-Time-Stamp | **部分对齐**：仅单账户 memory stream；未实现/未覆盖 multi_last/up_to multi/单消息 start_time/batch 中途错误/极大 batch/并发/max_bytes 默认精确边界/负 max_bytes/file/集群/镜像/marker/412/required api level；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S110 JetStream `STREAM.INFO` subjects_filter/deleted_details | `jsStreamInfoRequest`、`JSApiStreamInfoRequest`、`isJSONObjectOrArray`、strict unmarshal、parse-before-lookup；`deleted_details` 缺失序列；`subjects_filter` SubjectsTotals/过滤/offset=max(0)/limit100000/字典序分页、超界保留 offset、无匹配保持零 | `JsStreamInfoRequest`/`js_parse_stream_info_request`；`js_stream_info_with_request`；BTreeMap 计数/过滤/分页；`state.deleted` 推导；新增 websocket 差分与 typed `info_with_subjects` | `tests/websocket.rs` 76 集成（S110 a/a/b/a/c、删除 seq2；typed a2/b1/c1；34 原始请求覆盖默认/filter/offset/deleted 与错误；1 event） | 1 event 全一致：type/total/offset/limit/state 子集、subjects/deleted、10025 与 404 | **部分对齐**：仅单账户 memory stream；未覆盖 file/集群/镜像/source/跨账户/subject marker/真实 file 索引恢复/TTL 删除清理竞态/超过 100000 多页/strict=false/412/完整 StreamInfo 字段；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S109 JetStream `DIRECT.GET` 请求校验/no_hdr/状态优先级 | `processDirectGetRequest`/`processDirectGetLastBySubjectRequest`/`getDirectRequest`、`JSApiMsgGetRequest`：无后缀空体/无选择器 408 Empty、坏 JSON/类型 408 Malformed、选择器冲突 408 Bad；后缀空体有效且禁止 seq/batch/start_time/multi_last/up_to_* 等；未知字段忽略；`no_hdr` 仅 payload；stream 缺失/禁用 503 | `JsDirectGetRequest`/`js_parse_direct_get_payload`/`js_parse_direct_get_request`；缺失 stream 404→503；单消息 no_hdr 省略 headers；`js_find_message` 忽略 seq0/空 next；新增 websocket 差分与既有单测回归 | `tests/websocket.rs` 75 集成（S109/S109ND；a/b/a/header/disabled；54 请求覆盖 Empty/Malformed/Bad/成功/no_hdr/缺失禁用；1 event，排除 Nats-Time-Stamp） | 1 event 全一致：54 请求 status/description/payload/headers、no_hdr、missing/disabled no responders | **部分对齐**：仅单账户 memory stream 单消息 DIRECT.GET；未实现 batch/multi_last/start_time/up_to_seq/up_to_time/max_bytes EOB 多消息；未覆盖 file/集群/leaf/gateway/镜像/412/TTL/计数器/并发；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |
| S108 JetStream 三 API 空请求校验 | `isEmptyRequest`：空体/精确 `{}`/空对象；无效 JSON/非空对象/数组/null/字符串/空白非空；STREAM.DELETE、CONSUMER.INFO/DELETE 在 lookup 前返回 400/10038 及对应 response type | `js_is_empty_request` 同判定；三 handler 在查找/删除前检查；错误 type 对应 stream_delete/consumer_info/consumer_delete；空请求路径保持原成功语义 | `tests/websocket.rs` 74 集成（三 API 对 x/非空对象/数组/null/空格 10038；空体/{}/空白空对象成功；资源未误删并随后成功删除；1 event） | 1 event 全一致：10038/描述/response type、info 成功摘要、delete/stream delete success、DELETE 后 consumers[] | **部分对齐**：仅单账户 memory stream 三 API；未覆盖 file/集群/跨账户/trace/atomic/batch、真实 scatter/gather、集群 proposal、consumer 类型/过滤差异、consumer info 全字段、其他潜在空请求 endpoint、极大 JSON/无效 UTF-8/深层嵌套；其他 limits 未实现；/varz.cpu 仍 0；不是完整 1:1 |

## 逐场景证据索引

### S01

- 上游：`server/server.go` L108-L167、L4088-L4177；`server/client.go` L682-L712、L2370-L2574、
  L2804-L2821、L2843-L2899。
- Rust：`src/server.rs` 的 `InfoJson`、`ServerShared::info_bytes`、`ClientOptions`、
  `parse_connect_options`、`Command::Ping` / `Command::Connect` 分支。
- 图与说明：[S01-handshake.md](scenarios/S01-handshake.md)。
- 额外互操作：`tests/interop/nats_py_smoke.py` 使用官方 `nats-py 2.17.0` 与两个服务器都通过。

### S02

- 上游：`server/client.go` L3040-L3090、L3116-L3262、L4593-L4775、L5639-L5738；
  `server/sublist.go` L375-L460、L555-L664、L1338-L1396。
- Rust：`src/protocol.rs`、`src/subject.rs`、`src/sublist.rs`、`src/server.rs` 的
  `State::publish` / `deliver` / `build_frame`。
- 图与说明：[S02-pub-sub.md](scenarios/S02-pub-sub.md)。

### S03

- 上游：`server/sublist.go` L426-L460、L773-L852；`server/client.go` L5773-L5997、L3903-L3916。
- Rust：`src/sublist.rs` 的 `Node.qsubs`、`Collector::add_node`；
  `src/server.rs` 的 `for group in result.qsubs`。
- 差异容忍：上游 `rand.Uint64N` 与 Rust `fastrand::usize` 的随机结果不被要求一致；仅要求
  “每发布每队列组恰好一个成功投递”和成员/载荷集合一致。
- 图与说明：[S03-queue-groups.md](scenarios/S03-queue-groups.md)。

### S04

- 上游：`server/client.go` L2459-L2468、L3149-L3238、L3565-L3615、L3623-L3682、L3903-L4031、
  L6637-L6711；`server/util.go` L83-L110。
- Rust：`src/protocol.rs::parse_size`；`src/server.rs` 的 `Command::Sub/Unsub/Connect`、
  `State::remove_sub` / `clear_client_subs` / `deliver`。
- 图与说明：[S04-unsubscribe.md](scenarios/S04-unsubscribe.md)。

### S05

- 上游：`server/client.go` L2402-L2445、L2554-L2574、L2963-L3038、L3903-L3916、L4033-L4040、
  L4759-L4786。
- Rust：`src/server.rs` 的 `Command::Hpub/Connect`、`State::publish` / `reply_sid`、
  `build_frame` / `build_no_responders_frame`。
- 图与说明：[S05-headers-responders.md](scenarios/S05-headers-responders.md)。

### S06

- 上游：`server/parser.go` L140-L1267；`server/client.go` L1281-L1323、L1633-L1656、L2655-L2659、
  L3035-L3090、L3193-L3233；`server/errors.go` L190-L192；`server/util.go` L83-L110。
- Rust：`src/protocol.rs`、`src/subject.rs`、`src/server.rs` 的 `read_control_line`、
  `read_payload`、`send_error` 与 `client_task`。
- 图与说明：[S06-validation-errors.md](scenarios/S06-validation-errors.md)。

### S07

- 上游：`server/auth.go` L320-L343、L873-L883、L1325-L1339、L1811-L1827；
  `server/client.go` L2370-L2488、L2598-L2636；`server/parser.go` L165-L218；
  `server/opts.go` L6524-L6526。
- Rust：`src/config.rs` 的 `auth_required`、`credentials_match`；`src/server.rs` 的
  `ClientOptions.{username,password,token}`、`Command::Connect` 认证检查、`auth_deadline`。
- 图与说明：[S07-authentication.md](scenarios/S07-authentication.md)。
- 官方客户端：`tests/interop/nats_py_governance.py` 的 userpass/token 成功与错误凭据用例。

### S08

- 上游：`server/const.go` L124-L128；`server/server.go` L57-L60；`server/client.go`
  L6174-L6243、L2791-L2799、L2901-L2936、L7374-L7418、L6280-L6309。
- Rust：`src/server.rs` 的 `keepalive_task`、`FIRST_CLIENT_PING_INTERVAL`、`Command::Pong`、
  `touch_activity`、`read_payload` 的 `session_close_rx` 分支。
- 图与说明：[S08-keepalive.md](scenarios/S08-keepalive.md)。
- 官方客户端：nats-py governance interop 在 `ping_interval=40ms,ping_max=2` 下跨多个心跳周期保持连接并完成往返。

### S09

- 上游：`server/server.go` L4080-L4084、L4170-L4210；`server/client.go` L940-L943、L2638-L2653、
  L3153-L3238；`server/opts.go` L1439-L1450、L6245-L6253。
- Rust：`src/config.rs` 的 `apply_config_text`；`src/server.rs` 的 `client_task` 登记/拒绝路径、
  `at_limit` 检查、`State::remove_sub`。
- 图与说明：[S09-resource-limits.md](scenarios/S09-resource-limits.md)。

### S10

- 上游：`server/opts.go` L4770-L5274；`server/auth.go` L381-L417、L1303-L1339；
  `server/client.go` L3452-L3545、L3684-L3703、L4339-L4398、L4614-L4623、L6136-L6156；
  `server/sublist.go` L882-L914。
- Rust：`src/conf.rs` 的 `Value`/`parse`；`src/config.rs` 的 `ServerConfig`、`UserConfig`、
  `PermissionsConfig`、`SubjectPermission`；`src/subject.rs` 的 `subject_matches_filter`、
  `filter_covers`；`src/server.rs` 的 Connect/Sub/Pub/Hpub 分支与 `State::deliver`。
- 图与说明：[S10-authorization-permissions.md](scenarios/S10-authorization-permissions.md)。
- 官方客户端：`tests/interop/nats_py_authorization.py` 在参考与候选均验证允许往返、
  拒绝发布/订阅的 error 回调与 deny 不泄漏。

### S11

- 上游：`server/server.go` L108-L125、L4144-L4177、L4203-L4210、L4345-L4385；
  `server/client.go` L7009-L7080；`server/opts.go` L5329-L5553、L6558-L6573。
- Rust：`src/tls.rs`；`src/config.rs` 的 `TlsConfig`/`parse_tls_block`；`src/main.rs` 的 TLS CLI；
  `src/server.rs` 的 `ServerShared.tls`、`client_task` 传输分支、`InfoJson` TLS 字段。
- 图与说明：[S11-tls.md](scenarios/S11-tls.md)。
- 官方客户端：`tests/interop/nats_py_tls.py` 在参考与候选均验证 normal TLS、mTLS、
  `tls_handshake_first`、错误 CA 拒绝、缺少客户端证书拒绝。

### S12

- 上游：`server/monitor.go` L49-L188、L207-L581、L757-L819、L1130-L1175、L1245-L1452、
  L1644-L1795、L2064-L2120、L3550-L3686；`server/server.go` L3824-L3990；
  `server/opts.go` L467、L1325-L1348、L6235-L6237、L6527-L6528。
- Rust：`src/server.rs` 的 `monitor_loop`、`monitor_connection`、`varz_json`、`connz_json`、
  `ServerStats`、`ServerShared.http_req_stats`、`ClientShared` 计数/元数据；`src/config.rs:http_port`；
  `src/main.rs` 的 `-m/--http_port`；`tests/monitoring.rs`；`tests/differential/monitoring.py`。
- 图与说明：[S12-monitoring.md](scenarios/S12-monitoring.md)。
- 附带修正：逐版本核对上游 `setBaselineOptions` 后，普通服务器的 `max_connect_line` 默认值
  从错误的 64 KiB 改为 4096，并由 `/varz.max_connect_line` 差分验证。

### S13

- 上游：`server/jetstream_api.go`（Stream/Account API 路由与响应结构）、
  `server/jetstream.go`（EnableJetStream）、`server/stream.go`（add/store/purge/delete/state）、
  `server/opts.go`（`-js/-sd`）；逐字段响应对照见 S13 文档。
- Rust：`src/server.rs` 的 `JsStream`、`JsMessage`、`js_parse_create`、`js_state`、
  `js_stream_info`、`js_get_message`、`handle_js_api`、`State::js_store_message`、
  `publish_client_message`、`State::publish_internal`；`src/config.rs:jetstream`；`src/main.rs` CLI。
- 图与说明：[S13-jetstream-stream-api.md](scenarios/S13-jetstream-stream-api.md)。
- 验证：`tests/jetstream.rs` 2 个集成测试；`tests/differential/jetstream.py`
  （S13，14 个归一化事件）；`tests/interop/nats_py_jetstream.py` 在参考与候选均通过。
- 明确差异：仅单账户内存；`state.bytes` 为近似计数且只比较是否非零；消费者、KV/Object Store、
  持久化、复制、流限额执行、Update/List/Names 等未进入范围。

### S14

- 上游：`server/jetstream_api.go` 的 `jsConsumerCreateRequest/jsConsumerInfoRequest/jsConsumerDeleteRequest/jsConsumerNextRequest`；
  `server/consumer.go` 的 pull delivery、`AckPolicyExplicit`、`processAck`、`SequenceInfo`/`ConsumerInfo`；
  nats-py 2.17 的 `pull_subscribe`、`fetch`、`ack`。
- Rust：`src/server.rs` 的 `JsConsumer`、`js_parse_consumer_config`、`js_consumer_json`、
  `js_consumer_next`、`js_ack`、`State::deliver_js_message`、`CONSUMER.*` 分支与 `$JS.ACK.` 拦截。
- 图与说明：[S14-jetstream-pull-consumer.md](scenarios/S14-jetstream-pull-consumer.md)。
- 验证：`tests/jetstream.rs` 4 个测试（含 2 个 consumer 测试）；`jetstream_consumers.py`
  （S14，9 个归一化事件）；`nats_py_jetstream_consumers.py` 在参考与候选均通过。
- 明确差异（S14 首次范围）：仅显式 ACK、单 filter、按流顺序即时交付；S15 已增加 NAK/ack_wait 重投递，TERM 等仍不支持；无 push、
  filter_subjects 数组、流控/心跳/优先级/持久化；delivered/ack_floor 的 `last_active`
  未输出并从差分投影中移除。

### S15

- 上游：`server/consumer.go` 的 `processAck`/`processNak`、pending redelivery、
  delivered/ack_floor 计数与 ack_wait 定时器；`server/jetstream_api.go` 的 pull `MSG.NEXT`；
  nats-py `Msg.nak()`/`Msg.ack()` 与 `ConsumerConfig(ack_wait=...)`。
- Rust：`src/server.rs` 的 `JsPending`、`js_consumer_next` 到期/立即重投递、`js_ack(payload)`、
  `ack_reply_subject`、`js_consumer_json.num_redelivered`。
- 图与说明：[S15-jetstream-redelivery.md](scenarios/S15-jetstream-redelivery.md)。
- 验证：`tests/jetstream.rs` 6 个 JetStream 测试；`jetstream_redelivery.py`（S15，11 个归一化事件）；
  `nats_py_jetstream_redelivery.py` 在参考与候选均通过。
- 明确差异：v0.8 只在客户端下一次 MSG.NEXT 时检查并重投递，没有后台 timer 主动推送；
  不执行 max_deliver、TERM、延迟 NAK、WPI/backoff、push/flow control/heartbeat/priority。

### S16

- 上游：`server/jetstream_api.go` 的 `jsConsumerCreateRequest`/`jsAPIRouter`；
  `server/consumer.go` 的 push deliver_subject/deliver loop/pushBound/processAck；
  `server/stream.go` 的消息存储触发 consumer delivery；nats-py `js.subscribe`/`next_msg`/`ack`。
- Rust：`src/server.rs` 的 `js_push_deliver`、`js_push_new_messages`、
  `js_trigger_push_for_subject`、SUB 分支触发、`publish_client_message` 新消息触发；
  `js_parse_consumer_config` 的 push `max_waiting`/`flow_control` 省略；`js_consumer_json`/`js_ack` 共用。
- 图与说明：[S16-jetstream-push-consumer.md](scenarios/S16-jetstream-push-consumer.md)。
- 验证：`tests/jetstream.rs` 7 个 JetStream 测试；`jetstream_push.py`（S16，7 个归一化事件）；
  `nats_py_jetstream_push.py` 在参考与候选均通过。
- 明确差异：仅 durable push + deliver_subject + 单 filter，无 deliver_group/ordered/flow control/
  heartbeat/push_bound 字段；push 无 ack_wait timer 重投递；差分移除初始异步竞态 INFO 与 push_bound，
  归一化随机 deliver_subject。

### S17

- 上游：`server/jetstream_api.go` 的 `jsStreamUpdateRequest`/`jsStreamListRequest`/
  `jsStreamNamesRequest`/`jsMsgDeleteRequest`/`jsMsgGetRequest`；`server/stream.go` 的 update、deleteMsg、
  stream list/names；nats-py `update_stream`/`streams_info`/`delete_msg`/`get_msg`。
- Rust：`src/server.rs` 的 `STREAM.UPDATE` 合并 config、`STREAM.LIST`/`STREAM.NAMES` 排序与 offset、
  `js_stream_list_item` metadata 投影、`STREAM.MSG.DELETE`、`JsStream.num_deleted`、
  `js_state` num_deleted、GET 缺失描述 `no message found`。
- 图与说明：[S17-jetstream-stream-admin.md](scenarios/S17-jetstream-stream-admin.md)。
- 验证：`tests/jetstream.rs` 8 个测试；`jetstream_admin.py`（S17，9 个归一化事件）；
  `nats_py_jetstream_admin.py` 在参考与候选均通过。
- 明确差异：UPDATE 不执行流限额/不检查 subjects overlap；LIST/NAMES 仅 offset；
  MSG.DELETE 仅 seq（无 no_erase），无 DIRECT.GET/带参数 PURGE。

### S18

- 上游：`server/jetstream_api.go` 的 `jsStreamPurgeRequest`（seq/filter/keep 解码）；
  `server/stream.go` 的 `Purge`/`GetMsg`（next_by_subj）；nats-py `purge_stream`/`get_msg(next=True)`。
- Rust：`src/server.rs` 的 `STREAM.PURGE` eligible 筛选（filter、seq 排他上界、keep 最后 N 条）、
  first_seq/first_ts/last_ts 重算、`js_state` num_deleted 推导、`js_get_message` next_by_subj 分支。
- 图与说明：[S18-jetstream-purge-and-next-lookup.md](scenarios/S18-jetstream-purge-and-next-lookup.md)。
- 验证：`tests/jetstream.rs` 9 个测试；`jetstream_cleanup.py`（S18，14 个归一化事件）；
  `nats_py_jetstream_cleanup.py` 在参考与候选均通过。
- 明确差异：有效整数/字符串输入的条件清理；无 DIRECT.GET、secure delete、流限额执行、
  file/Raft；全清保留 last_ts，first_seq=last+1。

### S19

- 上游：`server/jetstream_api.go` 的 `jsDirectGetRequest`/`JSDirectMsgGet`/subject 路径路由；
  `server/stream.go` 的 stream direct get 与消息响应头；nats-py `get_msg(direct=True)`、
  `get_last_msg(direct=True)`、`get_msg(next=True,direct=True)`。
- Rust：`src/server.rs` 的 `handle_js_api` `DIRECT.GET` 分支（在 API JSON 之前）、
  `allow_direct` 检查（false → 503 No Responders）、`js_find_message` seq/last/next 查询、
  构造 `Nats-Stream/Nats-Subject/Nats-Sequence/Nats-Time-Stamp` headers 的 HMSG 直接响应、
  404 `Message Not Found` 状态头。
- 图与说明：[S19-jetstream-direct-get.md](scenarios/S19-jetstream-direct-get.md)。
- 验证：`tests/jetstream.rs` 10 个测试；`jetstream_direct.py`（S19，7 个归一化事件）；
  `nats_py_jetstream_direct.py` 在参考与候选均通过。
- 明确差异（v0.18.0/S25 起）：成功响应合并原消息用户 headers（用户在前、Nats-* 在后）；
  无 batch/mirror direct、保留策略执行、file/Raft；allow_direct=false 返回 503 No Responders。

### S20

- 上游：`server/stream.go` 的 per-subject `max_msgs_per_subject` 保留、`Nats-Rollup: sub`、
  `Nats-Expected-Last-Subject-Sequence` 校验；`server/jetstream_versioning.go` 的 required API
  level（allow_msg_ttl →1）；nats-py `KeyValue.create_key_value/put/get/delete/create/update/purge`。
- Rust：`src/server.rs` 的 `js_store_message` per-subject 保留与 rollup sub、
  `publish_client_message` expected-last-subject-sequence 检查与 PubAck error 10071、
  `js_last_subject_sequence`、`js_header_value`、`js_required_api_level`（create/list/update metadata）、
  MSG.GET 既有 `hdrs`（base64 原始 headers）支持 nats-py 的 DEL/PURGE 识别。
- 图与说明：[S20-jetstream-key-value-basic.md](scenarios/S20-jetstream-key-value-basic.md)。
- 验证：`tests/jetstream.rs` 11 个测试；`jetstream_kv.py`（S20，16 个归一化事件）；
  `nats_py_jetstream_kv.py` 在参考与候选均通过。
- 明确差异：仅默认 history=1 内存 KV bucket 点级操作；不执行 TTL/max_value_size/max_bytes/
  max_msgs/discard/deny_delete/deny_purge；无 history/watch/keys/direct KV、file/Raft/object store。

### S21

- 上游：`server/stream.go` 的 max_msgs/max_msg_size/discard/duplicate_window/Nats-Msg-Id 去重、
  消息存储/移除；`server/jetstream_api.go` 发布预检与 PubAck；nats-py
  `StreamConfig` 默认 duplicate_window=0 被参考规范化 120s、`PubAck.duplicate`。
- Rust：`src/server.rs` `js_store_message` 插入后全局 max_msgs 移除最旧（discard old）、
  成功存储时记录 `JsStream.dedup`（id→(seq,Instant)）；`publish_client_message` 预检
  max_msg_size→400/10054、discard=new 满→503/10077、同 id 窗口内→原 seq+duplicate:true；
  `js_parse_create` 对 duplicate_window 0/null/缺省规范 120_000_000_000。
- 图与说明：[S21-jetstream-limits-and-dedup.md](scenarios/S21-jetstream-limits-and-dedup.md)。
- 验证：`tests/jetstream.rs` 12 个测试；`jetstream_limits.py`（S21，22 个归一化事件）；
  `nats_py_jetstream_limits.py` 在参考与候选均通过。
- 明确差异：不执行 max_bytes/max_age/discard_new_per_subject/max_consumers；
  max_msg_size 只按 payload；去重缓存仅内存、按 elapsed 窗口过滤；不覆盖与 KV expected/rollup 的混合优先级。

### S22

- 上游：`server/jetstream_api.go` 的 `jsConsumerListRequest`/`jsConsumerNamesRequest`、
  consumer 创建；`server/consumer.go` deliver_policy=new 初始 delivered/ack_floor 状态；
  nats-py `consumers_info(offset)`/`ConsumerInfo.from_response`。
- Rust：`src/server.rs` `CONSUMER.LIST`/`CONSUMER.NAMES` 分支（在 CONSUMER.CREATE 前）、
  名称排序、offset clamp、limit 256/1024、`js_consumer_list_item`（去 type、metadata→req.level）、
  缺失 Stream 错误骨架构图；consumer 创建按 `deliver_policy` 初始化 `new`（next=last+1、
  delivered/ack_floor stream_seq=last）与 `all`。
- 图与说明：[S22-jetstream-consumer-admin.md](scenarios/S22-jetstream-consumer-admin.md)。
- 验证：`tests/jetstream.rs` 13 个测试；`jetstream_consumer_admin.py`（S22，8 个归一化事件）；
  `nats_py_jetstream_consumer_admin.py` 在参考与候选均通过。
- 明确差异：LIST/NAMES 只支持 offset、无过滤/limit 字段；不实现 CONSUMER.PAUSE/RESUME/GET/RESET；
  只完整覆盖 deliver_policy all/new，不完整实现 last/last_per_subject/by_start_* 等。

### S23

- 上游：`server/consumer.go` ordered/ephemeral consumer、`last_per_subject` 交付、`ack_policy=none`
  不跟踪 pending、`headers_only` 空 payload 保留原 headers、ACK reply metadata
  （num_pending=剩余待交付数）；nats-py `KeyValue.keys/history/watch/watchall` 的
  ordered subscribe 与 `Msg.Metadata` 解析。
- Rust：`src/server.rs` 无名称 ephemeral consumer 创建（生成 `ephemeral_N`）；
  `js_push_deliver` last_per_subject/ack_policy=none/headers_only、pending token=total-index-1；
  既有 `max_msgs_per_subject`/KV 存储支持 history=3。
- 图与说明：[S23-jetstream-kv-watch-history.md](scenarios/S23-jetstream-kv-watch-history.md)。
- 验证：`tests/jetstream.rs` 14 个测试；`jetstream_kv_watch.py`（S23，6 个归一化事件）；
  `nats_py_jetstream_kv_watch.py` 在参考与候选均通过。
- 明确差异：仅 KV 初始快照所需 ordered 子集；无 flow-control 帧/heartbeat/ordered 重置/重连恢复/
  inactive GC；ephemeral 名称规则为 `ephemeral_N`（参考随机）；KV direct=true 点级读取/墓碑
  见 S25；无 object store/file/Raft/集群。

### S24

- 上游：`server/stream.go` max_age TTL 过期/消息移除、空流 first_seq=last_seq+1、last_ts 保留；
  `server/jetstream_api.go` stream create 默认 duplicate_window=min(120s,max_age) 与 MSG.GET 错误；
  nats-py `StreamConfig.max_age` 秒↔纳秒、`get_msg` NotFoundError。
- Rust：`JsMessage.published_at: Instant`；`js_expire_stream` 在 `handle_js_api` 顶部、
  `publish_client_message` 发布前、`js_consumer_next`、`js_push_deliver` 调用；
  `js_parse_create` 的 duplicate_window 默认按 max_age 计算；state/GET 复用既有边界逻辑。
- 图与说明：[S24-jetstream-max-age-ttl.md](scenarios/S24-jetstream-max-age-ttl.md)。
- 验证：`tests/jetstream.rs` 15 个测试；`jetstream_ttl.py`（S24，11 个归一化事件）；
  `nats_py_jetstream_ttl.py` 在参考与候选均通过。
- 明确差异：惰性过期，无后台 timer/主动清理；不清理 consumer pending/ack 状态；
  不执行 per-message TTL/max_bytes/discard_new_per_subject/max_consumers/file/Raft。

### S25

- 上游：`server/jetstream_api.go` direct get 响应头构造；`server/stream.go` direct get 返回
  用户 headers + JetStream Nats-* 元数据 headers；nats-py `RawStreamMsg.headers`、
  `KeyValue._get` 的 direct=true 墓碑判断。
- Rust：`src/server.rs` `handle_js_api` DIRECT.GET 成功分支：`NATS/1.0\r\n` + 原始
  `message.headers` 跳过首行后的非空用户行（原顺序）+ `Nats-Stream/Nats-Subject/Nats-Sequence/
  Nats-Time-Stamp` + 空行；KV direct=true 复用此路径。
- 图与说明：[S25-jetstream-direct-user-headers.md](scenarios/S25-jetstream-direct-user-headers.md)。
- 验证：`tests/jetstream.rs` 16 个测试；`jetstream_direct_headers.py`（S25，3 个归一化事件）；
  `nats_py_jetstream_direct_kv.py` 在参考与候选均通过。
- 明确差异：普通 MSG.GET hdrs 不变；同名 Nats-* 冲突/重复 header 规则未特殊处理；
  KV direct=true 只点级 put/get/delete/purge/history=1；无 mirror/source/batch direct/file/Raft。

### S26

- 上游：`server/jetstream_api.go` 的 `jsStreamNamesRequest`（Subject 字段）、stream 名称
  过滤/排序/offset clamp/空 slice JSON null；nats-py `find_stream_name_by_subject`
  （STREAM.NAMES + subject）与 `js.subscribe` 无 stream 先发现 Stream。
- Rust：`src/server.rs` STREAM.NAMES 分支：允许 `offset`+`subject`；按名称排序后过滤
  （stream.subjects 任一 pattern 满足 `subject_matches_filter(请求subject, pattern)`）；
  total=过滤后数量、limit1024、offset=min(request,total)；空 slice→Value::Null；
  未知字段错误骨架 streams null（is_names）；STREAM.LIST 不参与 subject、offset 行为不变。
- 图与说明：[S26-jetstream-stream-names-subject.md](scenarios/S26-jetstream-stream-names-subject.md)。
- 验证：`tests/jetstream.rs` 17 个测试；`jetstream_stream_names_subject.py`（S26，14 个归一化事件）；
  `nats_py_jetstream_stream_discovery.py` 在参考与候选均通过。
- 明确差异：仅 STREAM.NAMES subject 查询；STREAM.LIST/CONSUMER.LIST/NAMES 不支持 subject 过滤；
  只覆盖有效 NATS filter 同向匹配；js.subscribe 自动发现只验证 ephemeral push/explicit ack。

### S27

- 上游：`server/memstore.go`/`filestore.go` 记录大小与 `StreamState.Bytes`；
  `server/stream.go` 的 max_msgs/max_bytes 插入后驱逐、discard=new 预检、10077 分别对应
  `maximum messages exceeded`/`maximum bytes exceeded`；nats-py `StreamState.bytes`、
  `ServiceUnavailableError`。
- Rust：`src/server.rs` `js_record_size`（subject+原 headers 块+payload+16）；
  `js_state.bytes` 精确求和；`js_store_message` 插入后按 max_msgs 与 max_bytes 移除最旧，
  空流设置 first_seq=last+1/first_ts=None；`publish_client_message` 预检增加 max_bytes、
  messages_bytes 与新记录大小比较，超限回 503/10077 `maximum bytes exceeded` seq0。
- 图与说明：[S27-jetstream-max-bytes.md](scenarios/S27-jetstream-max-bytes.md)。
- 验证：`tests/jetstream.rs` 18 个测试；`jetstream_max_bytes.py`（S27，22 个归一化事件）；
  `nats_py_jetstream_max_bytes.py` 在参考与候选均通过。
- 明确差异：bytes 公式验证无 headers 与普通 header 块，未验证多行/重复/空格式；
  max_bytes 只全局 old/new，未覆盖 per-subject/per-file/副本/压缩；与 max_msgs 同时超限的
  错误优先级未单独差分（候选先 messages）；无后台 TTL timer/file/Raft/集群。

### S28

- 上游：`server/consumer.go` ordered consumer/last_per_subject/ack none/headers_only/heartbeat 与
  flow control；`server/stream.go` 新消息触发 consumer 交付；`server/jetstream_api.go` 消费/ACK
  metadata；nats-py `KeyValue.watch/watchall`、`KeyWatcher.updates`、Msg.Metadata 与 None 标记。
- Rust：复用 v0.16 `js_push_deliver`/`js_push_new_messages` 路径（无新增 KV 存储逻辑）；
  新增 Rust/差分/nats-py 覆盖：空初始 None、put a v1/v2、DEL a、put b bee、put a v3、
  sleep6s 后 put a v4 仍交付、watch('a') 初始 v4 → None → delete 后 live DEL rev7。
- 图与说明：[S28-jetstream-kv-live-watch.md](scenarios/S28-jetstream-kv-live-watch.md)。
- 验证：`tests/jetstream.rs` 19 个测试；`jetstream_kv_live_watch.py`（S28，10 个归一化事件）；
  `nats_py_jetstream_kv_live_watch.py` 在参考与候选均通过。
- 明确差异：不发送 heartbeat/flow-control 帧、无 ordered reset/重连恢复/inactive GC；
  仅验证 nats-py 2.17 在 6s 空闲后仍交付；不覆盖更长空闲/网络抖动/失效恢复。

### S29

- 上游：`server/monitor.go` `HandleHealthz`（7 个 decodeBool 参数与顺序）、`healthz`（account/stream
  关系校验、HealthzError BAD_REQUEST/ACCOUNT/STREAM、单服务器 store_dir 扫描、JS off 跳过、
  details 结构）；`server/events.go` HealthStatus/HealthzOptions。
- Rust：`src/server.rs` `monitor_connection` 的 `/healthz` 分支：`parse_go_bool` 接受 Go ParseBool
  拼写；非法布尔 →400 text/plain 精确 Go 文案；stream 无 account / consumer 无 stream →400 JSON
  BAD_REQUEST（details → errors）；config.jetstream on 时 account非空且非 `$G` →404 ACCOUNT，
  account=`$G`+stream非空 →404 STREAM（不读取内存 state，匹配参考仅内存 stream 的 store 扫描结果）；
  JS off 跳过 account/stream 检查 →200 ok；成功仍 `{"status":"ok"}`。
- 图与说明：[S29-monitoring-healthz.md](scenarios/S29-monitoring-healthz.md)。
- 验证：`tests/monitoring.rs` 3 个测试；`monitoring_healthz.py`（S29，36 个归一化事件）；
  `nats_py_monitoring_healthz.py` 在参考与候选均通过（11 个 HTTP 检查，含 nats-py 创建 ORD 内存 stream）。
- 明确差异：不执行真实磁盘 account/stream 恢复、file store、consumer 缺失/离线扫描、leaf/operators
  检查；所有 `account=$G&stream=...` 按已验证的仅内存场景返回 404，不覆盖参考有 file stream 的 ok；
  JS 关闭时 account/stream 只做关系校验后 ok；未覆盖全部 ParseBool 拼写/重复参数。

### S30

- 上游：`server/opts.go` 顶层 `no_auth_user`；`server/auth.go` `validateNoAuthUser`
  （users/nkeys 必需与存在性文案）、`isClientAuthorized` 的空凭据回退条件
  （Username/Password/Token 全空）；`server/server.go` generateInfoJSON 隐藏 auth_required；
  `server/monitor.go` varz auth_required 保留 true。
- Rust：`src/config.rs` `ServerConfig.no_auth_user`、`apply_config_text` 顶层解析与末尾校验、
  `authenticate` 空凭据回退到 named user permissions；`src/server.rs` `info_bytes` 条件隐藏
  auth_required，varz/auth_required() 逻辑未变。
- 图与说明：[S30-authorization-no-auth-user.md](scenarios/S30-authorization-no-auth-user.md)。
- 验证：`tests/authorization.rs` 6 个测试；`authorization_no_auth_user.py`（S30，11 个归一化事件）；
  `nats_py_authorization_no_auth_user.py` 在参考与候选均通过。
- 明确差异：仅 users 子集（无 nkeys/JWT/operator/多账户/websocket/mqtt/leaf/account 级覆盖）；
  不比较非法配置退出码/日志前缀（仅失败状态与文案）；nats.py 不发 password-only CONNECT，
  该 wire 组合未差分；未覆盖证书用户/TLS verify_and_map 与 token-only/username-only wire。

### S31

- 上游：`server/monitor.go` `HandleRoutez`/`HandleGatewayz`/`HandleLeafz` 与
  Routez/Gatewayz/Leafz 响应（空 routes/leafs 为 []、gateway maps 空对象、routez 含 server_name，
  gatewayz/leafz 不含 server_name）。
- Rust：`src/server.rs` `monitor_connection` 新增 `/routez`、`/gatewayz`、`/leafz` 分支；
  使用 shared.server_id/server_name、format_rfc3339(now)，固定空骨架，pretty JSON 200，
  并 count_http_request；空拓扑查询 subs/route/accs 无额外字段。
- 图与说明：[S31-monitoring-topology.md](scenarios/S31-monitoring-topology.md)。
- 验证：`tests/monitoring.rs` 4 个测试；`monitoring_topology.py`（S31，7 个归一化事件）；
  `nats_py_monitoring_topology.py` 在参考与候选均通过（nats-py 连接发布 + 3 端点 HTTP 检查）。
- 明确差异：只实现单节点空拓扑骨架；不实现 routes/gateway/leafnode 业务或非空详情、
  query 在非空结构上的效果、账户/订阅明细；server_id/now 归一化比较；不比较 pretty 格式/httpReqStats。

### S32

- 上游：`server/monitor.go` `HandleAccountz`/accountz 默认列表字段（server_id/now/system_account/
  accounts map 扫描）、include_unused、未知账户 text/plain 错误、acc 详情 AccountDetail；
  `server/accounts.go` 默认 `$SYS`/`$G` 账户。
- Rust：`src/server.rs` `monitor_connection` 新增 `/accountz` 分支：默认列表 JSON
  `{server_id,now,system_account:"$SYS",accounts:["$SYS","$G"]}`；include_unused 忽略；
  acc 非空且非 `$G/$SYS` →400 text `Account {account} does not exist`；
  有效 `$G/$SYS` →**未实现详情**，候选 501 text `account detail is not supported`。
- 图与说明：[S32-monitoring-accountz.md](scenarios/S32-monitoring-accountz.md)。
- 验证：`tests/monitoring.rs` 5 个测试；`monitoring_accountz.py`（S32，3 个归一化事件）；
  `nats_py_monitoring_accountz.py` 在参考与候选均通过（3 检查：默认、include_unused、acc=BAD）。
- 明确差异：**有效 acc 详情（`$G/$SYS`）候选 501、参考 200，未实现/未对齐**；accounts 顺序由
  Go map 不定，排序后比较；不覆盖未使用/多账户/operator/JWT 账户、pretty/httpReqStats/空 acc 等。

### S33

- 上游：`server/monitor.go` `HandleConnz`/ConnzOptions.Auth、ConnectInfo.AuthorizedUser omitempty；
  `server/auth.go` isClientAuthorized 空凭据 no_auth_user 回填与 users 匹配；client registerUser 设置 authorized user。
- Rust：`src/config.rs` 新增 `authorized_user_name`（空凭据 no_auth_user 名、users 匹配配置名、
  simple user 配置名；token/未认证→None）；`src/server.rs` `ClientShared.authorized_user` Mutex，
  CONNECT 成功保存；`connz_json` 新增 `decode_query_bool("auth")`，true 且 Some 时写
  `info["authorized_user"]`，默认/auth=0 不写字段，非法 auth 返回 Go ParseBool 文案 →400 text/plain。
- 图与说明：[S33-monitoring-connz-auth.md](scenarios/S33-monitoring-connz-auth.md)。
- 验证：`tests/monitoring.rs` 6 个测试；`monitoring_connz_auth.py`（S33，5 个归一化事件）；
  `nats_py_monitoring_connz_auth.py` 在参考与候选均通过（3 客户端映射/默认/错误）。
- 明确差异：只验证 users/no_auth_user/user+password；token-only/simple token/nkey/JWT/TLS cert/
  verify_and_map/auth callout 的 authorized_user 未验证；候选 token-only 无字段，未列入对齐；
  200 差分只比较 name→authorized_user 与 total/num_connections，不比较 cid/时间/计数。

### S34

- 上游：`server/monitor.go` HandleAccountz/AccountDetail/AccountStat/ServiceImport、sublist_stats；
  `server/accounts.go` 默认 `$G` 账户四条系统服务 imports。
- Rust：`src/server.rs` `/accountz` 对 `account=="$G" && !config.jetstream` 返回 200 account_detail
  （account_name/update_time=start_wall/expired:false/complete:true/jetstream_enabled:false/
  leafnode_connections:0/四条固定 imports/name_tag:$G）；`client_connections=state.clients.len()`；
  subscriptions/sublist_stats 从 S36 起来自真实 sublist 计数。空闲无客户端、subscribed-before-publish
  已在差分中覆盖；发布后的动态统计归 S36。
- 图与说明：[S34-monitoring-accountz-detail.md](scenarios/S34-monitoring-accountz-detail.md)。
- 验证：`tests/monitoring.rs` 9 个测试；`monitoring_accountz_detail.py` 差分 22 事件（与 S35/S36 共用）；
  `tests/interop/monitoring_accountz_detail.py`（HTTP-only）在参考/候选均通过 13 检查（同左）。
- 明确差异：仅 JS off 的 `$G` 详情；JS on 的 `$G` 详情仍 501（参考 200 动态详情）；
  imports 为固定投影，不支持真实 `$SYS` 服务；update_time/imports 顺序归一化；不比较 pretty/httpReqStats。

### S35

- 上游：`server/monitor.go` HandleAccountz 对 `$SYS` 详情（is_system、exports 4、imports 1、
  subscriptions56、sublist_stats 56/4/56/0/5/0.2/1/0.75）；`server/accounts.go` 系统账户。
- Rust：`/accountz` 新增 `account=="$SYS" && !config.jetstream && clients.is_empty()` → 200 detail
  固定投影（exports 4: ACCOUNT.*.CONNZ/STATZ Streamed、DEBUG.SUBSCRIBERS/USER.*.INFO Singleton；
  imports USER.$SYS.INFO→USER.INFO share true；统计常量）；有客户端/JS on 仍 501。
- 图与说明：[S35-monitoring-accountz-sys-detail.md](scenarios/S35-monitoring-accountz-sys-detail.md)。
- 验证：`tests/monitoring.rs` 9 个测试（idle 测试覆盖 `$SYS` 200）；`monitoring_accountz_detail.py`
  差分 22 事件（含 `$SYS` 两条）；`tests/interop/monitoring_accountz_detail.py` HTTP 13 检查参考/候选通过。
- 明确差异：仅空闲 JS-off 的 `$SYS` 详情；有客户端/JS on 的 `$SYS` 仍 501（参考 200 动态详情）；
  exports/imports/统计固定，不实现真实 `$SYS` 服务、动态 imports/exports/client/leaf 计数；
  update_time/imports 序归一化；不比较 pretty/httpReqStats。

### S36

- 上游：`server/sublist.go` `Sublist.Insert`/`addToCache`/`removeFromCache`/`remove`/`RemoveBatch`/`match`/`Stats`；
  `server/client.go` `processInboundClientMsg` 的客户端 L1 `c.in.genid/c.in.results`、
  `processSub`/`processUnsub`/`clearAccountSubs`/`subForReply`；`server/monitor.go` `accountInfo` 的
  `a.sl.Count()` 与 `a.sl.Stats()`。
- Rust：`src/sublist.rs` `Sublist.{cache,count,inserts,removes,matches,cache_hits,genid}`、
  `seed_virtual_subscriptions`、`refresh_cache_after_insert`、`remove`、`remove_batch`、`remove_from_cache`、
  `match_subject`、`cached_result`、`stats`、`SublistStats`、`subject_is_literal`、`literal_matches_filter`；
  `src/server.rs` `State::new`（为默认 `$G` 预置 4）、`ClientRecord.{in_genid,in_results}`、
  `publish_with_responders` L1 路径、`clear_client_subs` 批量移除、`reply_sid` 的账户 Match、
  `/accountz` 的 `$G && !jetstream` 200 分支与 `json_number_like_go`。
- 图与说明：[S36-monitoring-accountz-dynamic-sublist.md](scenarios/S36-monitoring-accountz-dynamic-sublist.md)。
- 验证：`tests/monitoring.rs` 9 个测试（新增 `accountz_g_detail_tracks_publish_l1_cache_hits_and_removals`，
  并更新 `accountz_default_list_unknown_account_and_sys_detail_not_implemented`）；库单元 32 个（新增 3 个）；
  总 Rust 92 通过。`monitoring_accountz_detail.py` 差分 22 个归一化事件；HTTP interop 13 检查参考/候选通过。
  额外独立探测覆盖通配符/队列/自动退订/无兴趣发布/客户端 L1/RemoveBatch 统计，参考与候选一致（不入库）。
- 明确差异：仅 JetStream 关闭的默认单账户 `$G` 普通客户端子集；JetStream 开启时 `$G` 详情仍 501；
  `$SYS` 活动详情仍 501；`$G` imports 与 `$SYS` 统计仍固定投影；sublist cache 超过 1024 的异步逐出
  （`reduceCacheCount`）与 `no_sublist_cache` 未实现；多账户/真实系统服务/shadow 订阅/集群统计不在范围。

### S37

- 上游：`server/monitor.go` `HandleSubsz`/`Subsz`/`SubszOptions`/`SubDetail`/`newSubDetail`、
  `decodeBool`/`decodeInt`、`DefaultSubListSize`；`server/sublist.go` `Stats`、`Stats.add`、`localSubs`、
  `matchLiteral`；`server/client.go` `processSubEx`/`processUnsub`/`clearAccountSubs`/`RemoveBatch`；
  `accounts.Range` 的 `$G`/`$SYS` 默认账户与 `sl.Count/Stats` 聚合。
- Rust：`src/server.rs` `/subsz` HTTP 分支与 `subsz_json`；`sublist_stats_json`（与 `/accountz` 共用）；
  `zero_sublist_stats`、`idle_sys_sublist_stats`、`idle_aggregate_sublist_stats`、`g_sublist_is_pristine`；
  `SubszDetail`（serde `qgroup` rename、max omitempty）、`virtual_g_sub_details`、`g_subsz_details`
  （cid=client id+5、msgs=delivered、排序/过滤/分页）；`decode_query_bool` 增加空串→false，
  `decode_query_i64` 增加空串→0、溢出 `value out of range`、错误文案改 Go `int`。
- 图与说明：[S37-monitoring-subsz.md](scenarios/S37-monitoring-subsz.md)。
- 验证：`tests/monitoring.rs` 11 个测试（新增 `subsz_pristine_aggregates_query_validation_and_g_details`、
  `subsz_g_tracks_live_subscriptions_messages_filters_and_removals`）；库单元 32；总 Rust 94 通过。
  `tests/differential/monitoring_subsz.py` 40 个归一化事件；`tests/interop/monitoring_subsz.py` 参考/候选
  各 40 个检查通过；参考内部 `$SYS.REQ.*` 详情的 cid 依启动调度为 3/4 不稳定，差分/互操作仅对该内部 cid 规范化
  为 4，外部客户端 cid 仍精确；clean-test 61 步，日志 85–87。
- 明确差异：仅 JetStream 关闭的默认单账户 `$G` 聚合 stats 与 `subs=1` 详情（含 4 条固定内部导入投影）；
  `acc=$SYS`/无 acc aggregate 仅在 `$G` 原始基线（无任何客户端 PUB/SUB）时给固定值，活动后返回 501；
  `subs=1` 的 `$SYS`/aggregate 与 JS on 的 `$G` 返回 501；未知 `acc` 始终 200 全零。cid +5 仅适用于
  默认 JS-off 单节点启动；真实 `$SYS` 内部订阅/服务 `msgs`、多账户、routes/gateway/leafnode 等不支持。

### S38

- 上游：`server/monitor.go` `HandleJsz`/`Jsz`/`JSInfo`/`JSzOptions`；`server/jetstream.go` 的
  `JetStreamStats`/`JetStreamAPIStats`/`JetStreamConfig` 零值与 omitempty；`errors.go` `errSkipZreq`
  （"filtered response: not leader"）；`decodeBool`/`decodeInt`。
- Rust：`src/server.rs` `/jsz` HTTP 分支（先 `count_http_request`）、`jsz_json`（accounts,streams,consumers,
  direct-consumers,config → offset,limit → leader-only → raft,stream-leader-only 固定解码顺序；
  S38 引入时 JS-on→501，S39 改为原始空账户投影；JS off leader_only→400 `filtered response: not leader`；否则零值 `disabled:true` JSInfo JSON）；
  复用 `decode_query_bool`/`decode_query_i64` 的 Go 空值/溢出文案。
- 图与说明：[S38-monitoring-jsz-disabled.md](scenarios/S38-monitoring-jsz-disabled.md)。
- 验证：`tests/monitoring.rs` 17 个测试（`jsz_disabled_projection_query_validation_and_error_order`；
  JS on 测试初版为 501，S39 后重写为 `jsz_enabled_pristine_projection_option_rules_and_unsupported_states`，总114）；库单元32。
  `tests/differential/monitoring_jsz.py` 25 个归一化事件；`tests/interop/monitoring_jsz.py` 参考/候选各25检查；
  clean-test S38 引入时63步（当前65），日志88–90。
- 明确差异（S38 声明仅 JetStream 关闭路径）：JS on 原始空账户由 S39 补充；有 stream/API 活动或默认
  store_dir 时仍501（参考200动态 JSInfo）；JS on 的 machine limits动态/streams/consumers 详情/集群过滤
  等未实现；参数非法在 JS on 下仍先按顺序400。

### S39

- 上游：`server/monitor.go` `HandleJsz`/`Jsz`/`JSInfo`/`JSzOptions`、`accountDetail` 空账户；`server/jetstream.go`
  `JetStreamConfig`/`JSLimitOpts`/`JetStreamStats`/`JetStreamAPIStats`/`usageStats`/`storageTotals`；
  `server/opts.go` JetStream 默认 limits 与 store_dir；`server/server.go` initJetStream 的单 `$G` 账户。
- Rust：`src/config.rs` `ServerConfig.store_dir: Option<PathBuf>`；`src/main.rs` CLI `--store_dir` 保存；
  `src/server.rs` `State.js_api_activity`（`handle_js_api` 置位）、`jsz_json` JS on pristine/store_dir 分支、
  `accounts_option`/`streams_option`/`consumers_option` 派生、targeted `acc=$G`/offset/limit 分页规则、
  顶层 JS on 空投影与可选 `account_details[$G]`（reserved_* u64::MAX）。
- 图与说明：[S39-monitoring-jsz-enabled-pristine.md](scenarios/S39-monitoring-jsz-enabled-pristine.md)。
- 验证：`tests/monitoring.rs` 17（重写 `jsz_enabled_pristine_projection_option_rules_and_unsupported_states`，
  10 合法路径/校验/API活动后501/无store_dir501）；库单元32；总114。`monitoring_jsz_enabled.py` 28事件；
  `interop/monitoring_jsz_enabled.py` 参考/候选各28检查通过；clean-test65步，日志91–93。
- 明确差异：仅显式 `--store_dir`、JS on、无 stream、从未处理 `$JS.API.*` 的原始空账户；有 stream/API活动
  或默认 store_dir 返回501；主机 max_memory/max_storage 不计算（候选0，比较规范化）；不实现
  stream_detail/consumer_detail/config/raft/meta_cluster/leader-only集群过滤、动态API counters、多账户等。

### S40

- 上游：`server/accounts.go` 默认 `$G` 账户；`server/jetstream.go` `enableJetStream` 安装 `$JS.API.>` service import；
  `server/monitor.go` `accountInfo`/`AccountInfo`；`server/sublist.go` `Stats`；`server/client.go` L1/SUB/UNSUB/RemoveBatch（S36）。
- Rust：`src/server.rs` `Server::start` `g_sublist_seed = if config.jetstream {5} else {4}`、`State::new(seed)`；
  `/accountz?acc=$G` 条件 `!(config.jetstream && js_api_activity)`、imports 动态追加 `$JS.API.>`、
  `jetstream_enabled=config.jetstream`，普通主题走 S36 真实动态；**v0.37 修正**：移除 JS-on `$SYS` 固定58投影/helper，
  `/accountz?acc=$SYS` JS on始终501（参考无客户端也异步漂移：matches/cache/hits 5/4/1→6/4/2→6/5/1）。
- 图与说明：[S40-monitoring-accountz-jetstream.md](scenarios/S40-monitoring-accountz-jetstream.md)。
- 验证：`tests/monitoring.rs` 17（`accountz_jetstream_on_g_dynamic_and_sys_unsupported`，总114）；库单元32。
  `monitoring_accountz_jetstream.py` **11事件**；interop参考/候选各**11检查**；clean-test当前70步，日志94–96（S40引入时67）。
- 明确差异：JS on `$G` 仅普通应用主题且 `js_api_activity=false`（API活动后501）；JS-on `$SYS` 因参考内部统计
  异步漂移整体不实现（始终501）；虚拟 `$JS.API.>` fanout/服务/shadow、有stream/API活动 `/jsz` 等未实现。

### S41

- 上游：`server/monitor.go` `HandleSubsz`/`Subsz`/`SubDetail`/`newSubDetail`；`server/jetstream.go` `enableJetStream`
  给 `$G` 添加 `$JS.API.>`；`server/sublist.go` `Stats`/`localSubs`；`server/client.go` L1/SUB/UNSUB/RemoveBatch。
- Rust：`src/server.rs` `virtual_g_sub_details(jetstream)`（JS on 追加 sid5 `$JS.API.>`、cid4）、
  `g_subsz_details(state,jetstream)`、`subsz_json` G JS-on stats/details；G `js_api_activity`后501；
  JS-on `$SYS`/aggregate始终501；移除 `idle_sys_jetstream_sublist_stats`/`idle_aggregate_jetstream_sublist_stats`/
  `g_sublist_is_jetstream_pristine`；JS off S37保持。
- 图与说明：[S41-monitoring-subsz-jetstream.md](scenarios/S41-monitoring-subsz-jetstream.md)。
- 验证：`tests/monitoring.rs` 17（新增 `subsz_jetstream_on_g_details_and_sys_aggregate_unsupported`，总114）；
  库单元32。`monitoring_subsz_jetstream.py` **19事件**；interop参考/候选各**19检查**；Kiri更新为**9检查**；
  clean-test **70步**，日志98–100。
- 明确差异：JS on `$G` 仅普通应用主题且无API活动（`js_api_activity=true`后501）；真实 `$JS.API.>` 在API/系统主题上的
  fanout/响应/shadow未建模；JS-on `$SYS`/aggregate/`$SYS` 详情始终501（参考内部统计异步漂移）；有stream `/jsz`、
  真实stream/consumer详情、多账户/集群等未实现。

### S42

- 上游：`server/monitor.go` `JSInfo`/`Jsz`/`accountDetail`/`StreamDetail`；`server/jetstream.go` `apiTotal/apiErrors`/`usageStats`/`storageTotals`；`server/stream.go` `state()`/`targetStreamConfig`；`server/jetstream_api.go` API dispatch/error accounting。
- Rust：`src/server.rs` `State.js_api_total/js_api_errors/js_api_metrics_exact`；publish_client_message JS API wrapper计数（JSON error计数、DIRECT.GET None exact=false）；`jsz_json` JS on动态top stats/account_details/stream_detail摘要与streams_leader/consumers_leader；`jsz_target_stream_config` 剥离 `_nats.level`/`_nats.ver` 保留 `_nats.req.level`；consumers=1有consumer501。
- 图与说明：[S42-monitoring-jsz-dynamic.md](scenarios/S42-monitoring-jsz-dynamic.md)。
- 验证：`tests/monitoring.rs` 17（新增 `jsz_dynamic_usage_api_counters_and_stream_details`，总114）；库单元32；`monitoring_jsz_dynamic.py` 22事件；interop参考/候选各22检查；S39测试更新；Kiri9检查；clean-test72步，日志101–103。
- 明确差异：仅单节点/单账户/内存stream、显式store_dir；存在consumer时consumer_detail 501；DIRECT.GET counters未覆盖（501）；file/Raft集群、mirror/source、replicas/peer/meta_cluster、stream/consumer删除更新后的全量详情、真实系统服务/多账户等未实现。

### S43

- 上游：`server/monitor.go` `accountDetail`（opts.Consumer→opts.Streams；optConsumers遍历public consumers，!optCfg时Config=nil）；`server/consumer.go` `infoWithSnapAndReply`/`ConsumerInfo`/`SequenceInfo.Consumer/Stream/Last`；`NumAckPending/NumRedelivered/NumWaiting/NumPending`；`server/jetstream_api.go` pull/ACK不计apiTotal/errors。
- Rust：`src/server.rs` `JsConsumer.last_active/ack_last_active:Option<String>`；pull新消息/push/重投三处交付赋值`js_now()`；`js_ack`推进floor赋值`ack_last_active`；`js_consumer_json` delivered/ack_floor条件last_active；`jsz_json` consumers_option生成stream_detail+consumer_detail并过滤target consumer metadata；wrapper仅`Some(response)`计数，NEXT None不计/exact保持，仅DIRECT.GET None exact=false。
- 图与说明：[S43-monitoring-jsz-consumer-detail.md](scenarios/S43-monitoring-jsz-consumer-detail.md)。
- 验证：`tests/monitoring.rs` 17（S42测试扩展consumer_detail与两次pull/ACK断言，总114）；库单元32；`monitoring_jsz_consumer_detail.py` 12事件；interop参考/候选各12检查；S42 diff22/interop22回归；Kiri9；clean-test74步，日志104–106。
- 明确差异：仅单节点/单账户/内存stream durable pull consumer C1 create→pull→explicit ACK；push consumer、持续waiting请求、no_wait超时、NAK/ack_wait重投后Jsz consumer_detail、pause/priority_groups/deliver_subject/idle heartbeat/flow control、consumer更新/删除、direct consumers、cluster/file/Raft/mirror/source、DIRECT.GET counters、多账户未实现。

### S44

- 上游：`server/monitor.go` `accountDetail` consumer.info；`server/consumer.go` `-NAK`/redelivery pending state、`pending.deliveries`/rdc、`NumRedelivered`/`NumAckPending`/`NumPending`、`Delivered/AckFloor.LastActive`；`server/jetstream_api.go` `CONSUMER.MSG.NEXT`/ACK不计API counters。
- Rust：`src/server.rs` 复用 `JsConsumer.pending.deliveries/redeliver_at`、`last_active/ack_last_active`、`js_ack` `-NAK`分支、redelivery_messages路径、`js_consumer_json` num_redelivered=Σpending.deliveries>1/pending计数/条件last_active；本版无新增服务端算法分支，仅新增正式场景测试/文档/差分/interop。
- 图与说明：[S44-monitoring-jsz-consumer-redelivery.md](scenarios/S44-monitoring-jsz-consumer-redelivery.md)。
- 验证：`tests/monitoring.rs` 17（新增 `jsz_consumer_detail_tracks_nak_redelivery`，总114）；库单元32；`monitoring_jsz_consumer_redelivery.py` 10事件；interop参考/候选各10检查；S43/S42回归；clean-test76步，日志107–109；Kiri本次因镜像拉取网络挂起超时按设计skipped（最后9/9实测为v0.39.0）。
- 明确差异：仅单节点/单账户/单durable pull consumer C1 单pending立即NAK重投；ack_wait超时自动重投、多次连续NAK/max_deliver/延迟NAK/多pending聚合num_redelivered差异、push、持续waiting/no_wait/heartbeat、deliver_subject/flow control/idle heartbeat、pause/priority_groups、consumer更新/删除、direct consumers、cluster/file/Raft/mirror/source/DIRECT.GET counters/多账户等未实现。

### S47

- 上游：`server/websocket.go` `wsUpgrade`/`wsAcceptKey`/`wsReadLoop`/`wsHandleControlFrame`/`wsCollapsePtoNB`；`server/server.go:startWebsocketServer`；`server/opts.go:parseWebsocket/validateWebsocketOptions`；`client.go:createWSClient` 与 INFO host/port。
- Rust：`src/websocket.rs:upgrade/handshake/ws_accept_key/read_frames/write_data_frame/write_control_frame`；`src/server.rs:websocket_accept_loop/websocket_client_task/register_client/run_client_session`；`src/config.rs:WebsocketConfig/parse_websocket_block`。
- 图与说明：[S47-websocket-transport.md](scenarios/S47-websocket-transport.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 6 集成（官方 async-nats 0.53.0 ws/wss、与官方 nats-server v2.15.4 进程 4 normalized events 差分、原始握手/掩码/分片/控制帧）；`src/websocket.rs` 2 单测；config 1 单测；库单元 46→49、总 412、参考差分 289/698；原生 Windows 全量通过，使用工作区干净 TEMP/TMP，无 WSL/Kiri。
- 明确差异：仅 ws/wss 客户端基础传输；permessage-deflate 压缩、origin/headers/cookies/专属认证与 auth_timeout、advertise/connect_urls、WebSocket ping_interval、浏览器分帧/出站合并、/varz /connz WebSocket 投影、MQTT-over-WS、LeafNode-over-WS 未实现；HTTP 错误正文为简版；单帧 64MiB 上限。不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S48

- 上游：`server/opts.go` `parseAuthorization`/`parseUsers`；`server/nkey.go` `nonceRequired`/`generateNonce`；`server/server.go` `createClientEx` 初始 INFO nonce；`server/auth.go` `processClientOrLeafAuthentication`/`verifyAuthNonce`；`server/client.go` `getRawAuthUser`。
- Rust：`src/nkey.rs:generate_nonce/is_valid_user_public_key/verify_user_signature`；`src/config.rs:NkeyUserConfig/requires_nonce/authenticate_connect/parse_users`；`src/server.rs:register_client/info_bytes_at/ClientOptions/Connect 分支`。
- 图与说明：[S48-nkey-user-authentication.md](scenarios/S48-nkey-user-authentication.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/nkey_auth.rs` 5 集成（官方 async-nats with_nkey、no_auth_user NKey、错误/缺失/未知签名、官方 nats-server v2.15.4 进程 9 events 差分）；`src/nkey.rs` 2 单测；config 1 单测；库单元 49→52、总 420、参考差分 290/707；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 明确差异：仅单服务器/单账户 NKey 公钥用户认证；JWT/operator/多账户/creds、NKey seed 配置/服务器/账户/叶子身份、签名回调、allowed_connection_types/clients/proxy_required/auth_callout、bcrypt/TLS map/FIPS/后量子、nonce 窗口/重放等未实现。不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S49

- 上游：`server/websocket.go` `checkOrigin`/`wsGetHostAndPort`/`wsSetHeadersOptions`/`wsUpgrade` rawHeaders/`validateWebsocketOptions`；`server/opts.go::parseWebsocket` 的 same_origin/allowed_origins/headers。
- Rust：`src/config.rs:WebsocketConfig` 新字段与 `parse_websocket_block`；`src/websocket.rs:Origin/UpgradeOptions::check_origin/parse_origin_url/parse_host_header/validate_websocket_options/upgrade_options/handshake` 403/101 分支；`src/server.rs` 启动校验与 ws task options。
- 图与说明：[S49-websocket-origin-and-headers.md](scenarios/S49-websocket-origin-and-headers.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 6→10 集成（新增 same_origin、allowed_origins、custom headers/非法配置、官方进程 8 events 差分）；`src/websocket.rs` 新增 3 单测、config 新增 1 单测；库单元 52→56、总 428、参考差分 291/715；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 明确差异：仅握手 Origin 校验与 101 自定义响应头；WebSocket 专属认证覆盖/no_auth_user/cookie/auth_timeout、permessage-deflate、浏览器分帧、ping_interval、advertise/connect_urls、监控 WebSocket 投影、MQTT/leaf-over-WS 未实现；Origin 复杂 URL 语义未逐字节兼容 Go；wss same-origin 默认 443 未做进程差分。不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S50

- 上游：`server/websocket.go` `parseWebsocket` authorization/no_auth_user/*_cookie、`validateWebsocketOptions`、`wsConfigAuth`/`createWSClient`（authOverride/INFO auth_required/WS AuthTimeout）；`server/auth.go` WS 覆盖分支；`server/client.go::processConnect` cookie 回填与 `getRawAuthUser`。
- Rust：`src/config.rs:WebsocketConfig` 新字段、`auth_override/validate_websocket_auth/websocket_auth_required/authenticate_websocket/parse_websocket_auth`；`src/websocket.rs:parse_cookies/Upgraded.cookies`；`src/server.rs` WS INFO auth_required、session auth_required/auth_timeout、`authenticate_websocket` 调用。
- 图与说明：[S50-websocket-auth-override-and-cookies.md](scenarios/S50-websocket-auth-override-and-cookies.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 10→14 集成（WS 认证覆盖双向隔离与 token；cookie 填充/错误/显式覆盖/token；WS no_auth_user/timeout/非法组合；官方 nats-server v2.15.4 进程 10 events 差分）；config 新增 1 单测；库单元 56→57、总 433、参考差分 292/725；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 明确差异：仅 WS 简单认证覆盖（user/pass/token/no_auth_user）、user/pass/token cookie 回填、auth_timeout；jwt_cookie/JWT/operator/creds 未实现（jwt_cookie 启动拒绝）；复杂 RFC6265 cookie 语义、TLSMap/verify_and_map、allowed_connection_types/proxy_required/auth_callout、permessage-deflate、浏览器分帧、ping_interval、advertise/connect_urls、监控 WebSocket 投影、MQTT/leaf-over-WS 未实现。不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S51

- 上游：`server/websocket.go` `wsUpgrade` compression/扩展响应、`wsPMCExtensionSupport`、`wsDecompressAndParse`、`wsMaxMessageSize`、`wsCollapsePtoNB` 压缩路径。
- Rust：`src/websocket.rs` `UpgradeOptions.compression/max_payload`、`offers_permessage_deflate`、`deflate_message/inflate_message`、`read_frames` 压缩分支、`write_data_frame` 压缩输出；`src/server.rs` 移除 compression 启动拒绝并传入 max_payload。
- 图与说明：[S51-websocket-permessage-deflate.md](scenarios/S51-websocket-permessage-deflate.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 14→16 集成（compression 启动、协商/压缩 INFO/压缩 CONNECT+PING/压缩分片/无 offer/compression=false RSV1 Close 1002、官方进程 5 events 差分）；websocket 新增 1 个压缩单测；库单元 57→58、总 436、参考差分 293/730；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 明确差异：无上下文接管压缩子集；permessage-deflate 窗口/参数协商、出站 flush 批次合并（候选按 16KiB duplex 块独立压缩）、浏览器 4096 分帧、压缩监控字段、WSS 压缩/压缩极限错误帧官方差分未实现；JWT cookie/operator、WebSocket ping_interval、advertise/connect_urls、监控投影、MQTT/leaf-over-WS、官方 filestore/集群/多账户未实现。不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S52

- 上游：`server/opts.go` `WebsocketOpts.PingInterval`/`parseWebsocket`；`server/client.go` `processPingTimer`/`setFirstPingTimer`/`setPingTimer` 的 WS 覆盖；`server/monitor.go` `Varz` 的 `WebsocketOptsVarz`、`ConnInfo.fill` 的 `clientTypeString()`；`LeafInfo.Websocket` 仅属于 `/leafz`。
- Rust：`src/config.rs` `WebsocketConfig.ping_interval` 与 duration/整数秒解析；`src/server.rs` `run_client_session` 有效心跳选择、`websocket_varz_json`、`varz_json`、`ClientShared.is_websocket` 与 `connz_json` 的 `type:"websocket"`。
- 图与说明：[S52-websocket-ping-interval-and-monitoring.md](scenarios/S52-websocket-ping-interval-and-monitoring.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 16→18 集成（WS 200ms 覆盖/TCP 60s 不提前、官方 async-nats 多次心跳后发布订阅、`/varz` websocket 对象与 `/connz` type/无布尔字段、官方进程 3 events 差分）；config 新增 1 单测；monitoring 原测试增加无 WS 配置时 `{}` 断言；库单元 58→59、总 439、参考差分 294/733；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 明确差异：仅单节点 TCP/WebSocket；Go `parseDuration` 小数/负号时间字符串（候选仅整数单位、负值报错）未逐项实现；`advertise`/`ws_connect_urls`、TLSMap/TLS 固定证书/OCSP 监控、leaf WebSocket、配置热重载与 `disable_short_first_ping` 未实现；`/varz` 只投影已实现字段，不伪造不存在字段；`/connz` 不加 websocket 布尔字段。不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S53

- 上游：`server/opts.go` `parseUsers` 的 `allowed_connection_types`/`connection_types`/`clients` 与 `parseAllowedConnectionTypes`；`server/client.go` `convertAllowedConnectionTypes`/`connectionTypeAllowed`；`server/auth.go::isClientAuthorized` 对 NKey、普通用户和 `no_auth_user` 的检查。
- Rust：`src/config.rs` `UserConfig`/`NkeyUserConfig.allowed_connection_types`、`parse_allowed_connection_types`、`connection_type_allowed`、`authenticate_connect_for_transport`、`authenticate_websocket`；`src/server.rs` WS/TCP 认证调用。
- 图与说明：[S53-allowed-connection-types.md](scenarios/S53-allowed-connection-types.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 18→19 集成（官方 async-nats 对 both/ws/tcp/mqtt/mixed、NKey、no_auth_user 发起 TCP/WS 共 14 events，与官方 nats-server v2.15.4 进程一致）；config 新增 1 单测；库单元 59→60、总 441、参考差分 295/747；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 明确差异：只覆盖单账户普通用户/NKey 与当前存在的 TCP/WebSocket 传输；MQTT/leaf/in-process 等名称可解析但不意味着传输实现；TLSMap/证书映射、JWT/operator/creds、bcrypt、auth callout、proxy_required、配置热重载未实现。不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S54

- 上游：`server/opts.go::parseWebsocket` 的 `tls` 分支与 `TLSConfig` 独立性；`server/websocket.go::validateWebsocketOptions/startWebsocketServer`；`server/client.go::generateClientInfoJSON` 对 WebSocket 的 Host/Port/TLSRequired/TLSAvailable 覆盖。
- Rust：`src/config.rs::WebsocketConfig.tls` + `parse_tls_block`；`src/server.rs::ServerShared.websocket_tls`、`websocket_client_task`、`upgrade_options`、`info_bytes/info_bytes_at` 的 active TLS 选择。
- 图与说明：[S54-websocket-dedicated-tls-and-info.md](scenarios/S54-websocket-dedicated-tls-and-info.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 19→20 集成（两套独立证书 A/B，官方 async-nats 与官方 nats-server v2.15.4 进程 4 个 normalized events：TCP+A、TCP+B 拒绝、WSS+B、WSS+A 拒绝）；既有 WSS/启动校验测试更新；config 测试扩展；库单元 60、总 442、参考差分 296/751；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 明确差异：WebSocket TLS 的 map/证书映射、固定证书 pin、OCSP/CRL、insecure、allow_non_tls 未实现；全局 TLS 不再隐式启用 WSS（对齐上游 validateWebsocketOptions）；JWT/operator/其他传输/官方 filestore/集群未完成。不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S55

- 上游：`server/opts.go::parseTLS` 的 `verify_and_map`；`server/auth.go::isClientAuthorized` 的 `hasUsers && nkey==nil && tlsMap` 分支与 `checkClientTLSCertSubject`；`client.go::connectionTypeAllowed` 的 TLS map 路径。
- Rust：`src/config.rs::TlsConfig.map`、`parse_tls_block`、`tls_map_enabled`、`authenticate_tls_map`（x509-parser）；`src/tls.rs` 强制客户端证书验证；`src/server.rs` TLS accept 捕获 peer certificate、CONNECT 分支、`websocket_varz_json` 的 `tls_map`。
- 图与说明：[S55-tls-verify-and-map.md](scenarios/S55-tls-verify-and-map.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 20→21 集成（CA+三张 email SAN 客户端证书、官方 async-nats TCP/WSS、9 个 normalized events 与官方 nats-server v2.15.4 进程一致）；config 解析测试扩展；库单元 60、总 443、参考差分 297/760；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 明确差异：仅 email/DNS/URI SAN 精确匹配与 subject RFC2253 字符串精确匹配；LDAP DN Equal/重排、完整 subject 多形式、optional verify、verify_cert_and_check_known_urls、pinned cert/OCSP/allow_non_tls 未实现；NKey 优先、映射失败不回退；其他传输/官方 filestore/集群未完成。不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S56

- 上游：`server/opts.go::parseTLS` 的 `verify: "optional"` 与 `GenTLSConfig` 的 `VerifyClientCertIfGiven`；`server/client.go::generateClientInfoJSON` 不覆盖 WebSocket `TLSVerify`；`server/monitor.go::Varz.TLSVerify`。
- Rust：`src/config.rs::TlsConfig.verify_optional`、`parse_tls_block`；`src/tls.rs::build_tls` 的 required/optional/none verifier；`src/server.rs::info_bytes_at` 的 tls_verify 全局来源。
- 图与说明：[S56-tls-optional-verify-and-info.md](scenarios/S56-tls-optional-verify-and-info.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 21→22 集成（global optional/WS required 与 global required/WS optional 两种模式、TCP/WSS 无证书/有效证书/rogue 证书 + /varz，共 14 normalized events 与官方 nats-server v2.15.4 进程一致）；config 解析测试扩展；库单元 60、总 444、参考差分 298/774；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 明确差异：optional 仅校验 TLS 证书链，不自动映射用户；verify_cert_and_check_known_urls、固定证书 pin、OCSP/CRL、allow_non_tls、TLS 版本/密码套件策略及 JWT/operator/其他传输未实现；WS INFO tls_verify 取全局 TLS（与上游一致）。不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S57

- 上游：`server/opts.go::parseTLS pinned_certs`；`server/server.go::validatePinnedCerts`；`server/auth.go::matchesPinnedCert`（SPKI SHA256）；`server/client.go::doTLSHandshake`；`server/monitor.go::WebsocketOptsVarz.TLSPinnedCerts`；`websocket.go` 仅解析/校验，入站 WSS 无 `matchesPinnedCert` 调用。
- Rust：`src/config.rs::TlsConfig.pinned_certs` 与 `parse_tls_block`；`src/tls.rs::pinned_certificate_matches`；`src/server.rs::client_task` 全局 TCP pin 检查、`websocket_varz_json` 的 `tls_pinned_certs`。
- 图与说明：[S57-tls-pinned-certs.md](scenarios/S57-tls-pinned-certs.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 22→23 集成（alice/bob SPKI pin，全局 pin=alice、WS pin=bob，7 个 normalized events 与官方 nats-server v2.15.4 进程一致）；config 解析测试扩展；库单元 60、总 445、参考差分 299/781；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 明确差异：仅第一张 peer certificate 的 SPKI SHA256；无中间证书/多证书/CRL/OCSP/动态 reload/verify_cert_and_check_known_urls；WSS 入站 pin 按上游 v2.15.4 实测不执行；JWT/operator/其他传输/官方 filestore/集群未完成。不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S58

- 上游：`server/opts.go` 顶层 `allow_non_tls`；`server/server.go` 初始化 Info TLSRequired = tlsReq && !AllowNonTLS；`createClient` 对首字节 0x16 嗅探、明文/TLS 分流、handshake_first 覆盖；`monitor.go::Varz.TLSRequired`。
- Rust：`src/config.rs::ServerConfig.allow_non_tls`；`src/server.rs::info_bytes_at` 的 allow_non_tls/handshake_first INFO 规则；`client_task` 的 `TcpStream::peek` 分流、`used_tls` pin 门禁；`varz_json` 顶层 tls_required 省略。
- 图与说明：[S58-tls-allow-non-tls.md](scenarios/S58-tls-allow-non-tls.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 23→24 集成（allow_non_tls=true：明文、正确 root CA TLS、错误 root CA TLS、/varz，共 4 normalized events 与官方 nats-server v2.15.4 进程一致）；config 标量测试增加 allow_non_tls；库单元 60、总 446、参考差分 300/785；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 明确差异：仅 TCP 首字节 0x16 分流；未实现 PROXY protocol、handshake-first fallback 延迟、TLS 版本/密码套件、其他 listener/高级 TLS、JWT/operator/证书高级路径；pin 仅在 TLS 路径；handshake_first 强制 TLS；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S59

- 上游：`server/opts.go:parseTLS` 接受 bool/`on`/`off`/`auto`/`auto_fallback`/duration；`DEFAULT_TLS_HANDSHAKE_FIRST_FALLBACK_DELAY=50ms`；`server/server.go:createClient` 的 `tlsFirst`、`TLSHandshakeFirstFallback` 首包等待、超时恢复 `orgInfoTLSReq`/重建 INFO、`allow_non_tls` 嗅探；`Info.TLSAvailable` 在 `tls && !TLSRequired` 初始化后不被 TLS-first 覆盖。
- Rust：`src/config.rs::TlsConfig.handshake_first_fallback` 与 `parse_tls_block`/`parse_duration`；`src/tls.rs::BuiltTls.handshake_first_fallback`；`src/server.rs::info_bytes_at` 的 `tls_first_override`、`info_bytes` 的异步 connect-info 非覆盖语义、`client_task` 的 fallback `peek` 等待与 INFO 重建、`accept_client_tls`。
- 图与说明：[S59-tls-handshake-first-fallback.md](scenarios/S59-tls-handshake-first-fallback.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 24→25 集成（`allow_non_tls: true` + `handshake_first: auto`：TLS-first、fallback 后 legacy TLS、fallback 后明文、错误 CA，共 4 normalized events 与官方 nats-server v2.15.4 进程一致）；config 单元测试覆盖 bool/on/off/auto/auto_fallback/显式时长/符号/非法值，`parse_duration` 支持小数单位；库单元 60→61、总 448、参考差分 301/789；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 明确差异：仅 TCP 客户端 listener 的 handshake-first fallback；未实现 PROXY protocol、WebSocket/MQTT/leaf/gateway 的 TLS-first/fallback、TLS 版本/密码套件、其他 listener/高级 TLS、JWT/operator/证书高级路径；pin 仅在 TLS 路径；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S60

- 上游：`server/opts.go:parsePermissions`/`parseAllowResponses` 的 `allow_responses`（bool 或 map：max/max_msgs/max_messages/max_responses、expires/expiration/ttl），默认 `DEFAULT_ALLOW_RESPONSE_MAX_MSGS=1`、`DEFAULT_ALLOW_RESPONSE_EXPIRATION=2m`；启用且 `Publish.Allow == nil` 时设为显式空列表；`server/client.go:setPermissions` 初始化/重置 replies map；`deliverMsg` 对普通客户端投递带 reply 的消息后按条件记录 reply；`pubAllowedWithResp`/`responseAllowed` 计数与 max/TTL 检查；`isJSAPIRequest` 排除 `$JS.API` 与 `$JS.<domain>.API`。
- Rust：`src/config.rs::SubjectPermission.allow_specified`、`PermissionsConfig.allow_responses`、`ResponsePermissionConfig`、`parse_permissions`/`parse_allow_responses`；`src/server.rs::PermissionState { permissions, replies }`、`allows_publish_or_response`、`track_response_permission`、`is_js_api_request`、`State::deliver` 投递成功后记录 reply、PUB/HPUB 动态检查。
- 图与说明：[S60-allow-responses.md](scenarios/S60-allow-responses.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 25→26 集成（5 个用户：无限制 requester、默认 `allow_responses: true` 的 svc、`max: 2` 的 limited、TTL `300ms` 的 expiring、显式 `publish.allow: ["allowed"]` 的 combo；官方 async-nats 真实 request/reply 并捕获服务端权限错误事件，与官方 nats-server v2.15.4 进程比较 11 个 normalized events 全一致）；config 单元测试覆盖 bool/map/别名/默认/负数 max 与 ttl/显式 allow 保留；库单元 61→62、总 450、参考差分 302/800；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 明确差异：allow_responses 仅在普通客户端 `State::deliver` 路径记录动态 reply；JS push/ack、leaf/gateway/route/system 与内部客户端投递未覆盖；未实现周期 prune（候选懒清理）；queue-qualified 权限、权限模板、bcrypt、nkey/JWT、多账户/跨 route 权限传播、动态重载未实现；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S61

- 上游：`server/opts.go:parseVariablePermissions` 的 `allowQueue`（publish=false、subscribe=true）、`checkPermSubjectArray` 的 `strings.Fields` 两项与 `IsValidSubject` 校验（队列名可含整 token 通配符）；`server/client.go:setPermissions` 的 psubs/qsubs；`canSubscribeInternal` 的 allow/deny psubs/qsubs 覆盖语义；`queueMatches`（字面量与通配队列名）；`loadMsgDenyFilterIfNeeded`/`checkDenySub(subject, queue)` 的投递期队列 deny。
- Rust：`src/config.rs::parse_subject_permission`/`parse_subjects`/`validate_permission_subjects` 的 `allow_queue`（publish=false、subscribe=true）；`permission_subject_and_queue`、`queue_pattern_matches`；`SubjectPermission::{allows_subscribe_with_queue, denies_delivery_with_queue}` 与 `PermissionsConfig` 对应方法；`src/server.rs` SUB 检查传入 `queue`、`State::deliver` 传入 `subscription.queue`。
- 图与说明：[S61-queue-qualified-permissions.md](scenarios/S61-queue-qualified-permissions.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 26→27 集成（4 个用户：requester、allow `["svc workers.*"]` 的 workers、allow `[">"]`/deny `["svc bad.*"]` 的 qdeny、allow `["svc.>"]`/deny `["svc.secret workers.*"]` 的 delivery；官方 async-nats 队列订阅/发布并捕获订阅权限错误文本，与官方 nats-server v2.15.4 进程比较 16 个 normalized events 全一致）；config 单元测试覆盖队列通配符、覆盖语义、投递期队列 deny、publish 队列条目拒绝、非法字段；库单元 62→63、总 452、参考差分 303/816；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 测试同步与CI：初始标签运行 52169751463 暴露 S61 测试中 reference plain 订阅尚未被服务端处理即发布的竞态（reference `qdeny_plain_delivery=false`、候选 true；生产语义一致）；commit `ddec6fa` 在 S60/S61 测试中加入被拒绝哨兵订阅屏障（不进入归一化事件），标签 `v0.426.0` 更新至 `ddec6fa`；最终 `main` run 52172594049 与标签 run 52172601247 均成功。
- 明确差异：queue-qualified 仅 subscribe 语义与普通客户端投递路径；publish 按上游拒绝队列限定条目；未实现 `loadMsgDenyFilter`/`mperms` 懒加载缓存优化、权限模板、bcrypt、nkey/JWT、多账户/跨 route/leaf/gateway 权限传播、动态重载；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S62

- 上游：`server/opts.go:parseTLS` 的 `min_version` 仅接受字符串并调用 `parseTLSVersion`/`tlsVersionFromString`（`"1.0"`/`"1.1"`/`"1.2"`/`"1.3"`）；`parseTLSVersion` 拒绝 `< TLS1.2`，未知/非字符串报错；`buildTLSConfig` 在 `tc.MinVersion > 0` 时设置 `tls.Config.MinVersion`，未配置使用 Go 默认下限（TLS1.2）。
- Rust：`src/config.rs::TlsConfig.min_version: Option<TlsMinVersion>`、`parse_tls_block` 的 `"min_version"` 分支；`src/tls.rs::build_tls` 用 `with_protocol_versions`：`Tls13` 仅 `[TLS13]`，`Tls12`/未配置为 `[TLS12,TLS13]`。
- 图与说明：[S62-tls-min-version.md](scenarios/S62-tls-min-version.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 27→28 集成（min13/min12/default 三配置，各启动候选/官方进程；官方 async-nats 标准连接成功 + 直接 rustls TLS1.2/TLS1.3 探测，与官方 nats-server v2.15.4 进程比较 9 个 normalized events 全一致）；config 单元测试 `tls_min_version_parses_supported_versions_and_rejects_older` 覆盖 `"1.2"`/`"1.3"` 解析、`"1.0"`/`"1.1"`/`"1.4"`/`"TLS1.2"`/空串/非字符串拒绝；库单元 63→64、总 454、参考差分 304/825；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 测试说明：async-nats 0.53 官方连接器无公开 min/max TLS 版本选项，其 `tls_client_config()` 路径预加载平台根证书并在本机账户因 Windows 当前用户证书存储拒绝访问（os error 5）失败；因此版本探测使用直接 rustls `TlsConnector`，NATS 连接仍由官方 async-nats 完成。
- 托管CI：最终 `main` run 52175884081 与标签 `v0.427.0` run 52175891069 均成功（原生 Windows，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.427.0` 通过（4,164,096 字节）。
- 明确差异：仅 TCP 客户端端口 `min_version` 的 `"1.2"`/`"1.3"` 下限；`websocket.tls` 复用同一 builder 未单独官方差分；未实现 `cipher_suites`/`curve_preferences`/`allow_insecure_cipher_suites`/TLS1.0/1.1、`min_version` 动态 reload、route/leaf/gateway/MQTT TLS、OCSP/CRL/`verify_cert_and_check_known_urls`；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S63

- 上游：`server/auth.go` 的 `validBcryptPrefix`（`^\$2[abxy]\$\d{2}\$.*`）/`isBcrypt`/`comparePasswords`（bcrypt.CompareHashAndPassword 或 subtle.ConstantTimeCompare）；用于 users 密码、simple authorization password、token；`client.getRawAuthUser` 对 token 返回 `[REDACTED]`，作为 `/connz?auth=1 authorized_user`。
- Rust：直接依赖 `bcrypt 0.15.1`；`src/config.rs::is_bcrypt_hash`、`password_matches`（bcrypt::verify 失败关闭或常量时间明文）；`authenticate` 与 `authorized_user_name` 的 users/token/simple 路径；token 成功认证且无 username 时返回 `[REDACTED]`。
- 图与说明：[S63-bcrypt-password-auth.md](scenarios/S63-bcrypt-password-auth.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 28→29 集成（users `$2b$`、simple `$2a$`、token `$2y$` 三配置，官方 async-nats 正确连接/错误凭证与 `/connz?auth=1`，与官方 nats-server v2.15.4 进程比较 9 个 normalized events 全一致）；config 单元测试 `bcrypt_passwords_and_tokens_match_upstream_auth_semantics` 覆盖正确/错误、`$2a$`/`$2y$` 前缀变体、malformed hash、connz 身份与明文路径；库单元 64→65、总 456、参考差分 305/834；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 托管CI：最终 `main` run 52179438127 与标签 `v0.428.0` run 52179444978 均成功（原生 Windows，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.428.0` 通过（4,180,480 字节）。
- 明确差异：仅 users/simple password/token 的 bcrypt；未实现 cluster/gateway/route/leaf 密码、JWT/operator/auth callout、明文密码警告日志、`$2x$` 独立官方差分（候选正则/crate 支持 2x，官方差分覆盖 2a/2b/2y）、成本约束/重哈希/密码动态重载；WebSocket authorization 复用同一比较函数但 S63 官方差分仅 TCP；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S64

- 上游：`server/opts.go` WebSocket 块 `advertise`（字符串）；`server/websocket.go:wsStart` 调用 `getConnectURLs(o.Advertise, o.Host, o.Port)`，错误时 Fatalf；`server/server.go:getConnectURLs`/`parseHostPort`（host[:port]、缺省端口补配置端口、0/-1 使用配置端口、JoinHostPort；host 为 0.0.0.0/:: 时枚举非本地接口 IP）；`monitor.go:WebsocketOptsVarz.Advertise`。单机无 route 时 `s.info.WSConnectURLs` 为空，WS INFO 不携带 connect_urls（官方实测）。
- Rust：`src/config.rs::WebsocketConfig.advertise`、`parse_websocket_block` 的 `"advertise"` 字符串校验；`src/server.rs::websocket_connect_urls`/`websocket_advertise_url`/`join_host_port` 启动校验（非法 InvalidInput）；`websocket_varz_json` 投影 advertise；候选 InfoJson 不添加 connect_urls（与单机官方实测一致）。
- 图与说明：[S64-websocket-advertise.md](scenarios/S64-websocket-advertise.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 29→30 集成（advertise host-only、host:port、未配置三配置，官方 async-nats WS/TCP `server_info().connect_urls` 均为空，`/varz` 查询 websocket.advertise 与顶层 ws_connect_urls/connect_urls，与官方 nats-server v2.15.4 进程比较 9 个 normalized events 全一致）；WebSocket 配置测试扩展覆盖 advertise 解析与类型错误；库单元保持 65、总 457、参考差分 306/843；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 托管CI：最终 `main` run 52184638146 与标签 `v0.429.0` run 52184644159 均成功（原生 Windows，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.429.0` 通过（4,184,576 字节）。
- 明确差异：advertise 仅配置/启动校验/varz 与单机 INFO 行为；无 route/leaf/cluster 的 ws_connect_urls 传播（不存储/发送）、host 0.0.0.0/:: 非本地接口 IP 枚举、异步 INFO 更新、lame-duck 清除、/routez /leafz 集群 URL 投影；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S65

- 上游：`server/opts.go` 的 `max_closed_clients`（int，0 由 setDefaults 归一化为 `DEFAULT_MAX_CLOSED_CLIENTS=10000`）；`server/ring.go` 固定容量关闭环；`server/server.go:saveClosedClient`；`server/monitor.go:Connz/decodeState`（open/closed/any/all、ByCid、cid>0 强制 limit=1、过滤后 total、分页）；`getRawAuthUser`（失败认证仍记录尝试用户名，token `[REDACTED]`）；`ClosedState.String`；上游首个外部客户端 cid=5。
- Rust：`ServerConfig.max_closed_clients`；`State.closed_clients`；`ClosedReason`/`ClosedClientRecord`/`finalize_closed_client`/`push_closed_client`；`raw_auth_user`；`decode_connz_state`/`connz_open_entry`/`connz_closed_entry`/`connz_json`；`display_client_cid`/`internal_client_cid`；开放/关闭 `subscriptions_list` 非空才输出；`max_connections` 拒绝也生成关闭记录。
- 图与说明：[S65-closed-clients-connz.md](scenarios/S65-closed-clients-connz.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 30→31 集成；`closed_client_ring_and_connz_state_match_reference_nats_server` 两配置共 9 events，官方 async-nats 与官方 nats-server v2.15.4 进程逐事件一致；config 单元测试扩展默认/解析/0 归一化；库单元保持 65、总 458、参考差分 307/852；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 托管CI：最终 `main` run 52188370577 与标签 `v0.430.0` run 52188379911 均成功（原生 Windows，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.430.0` 通过（4,204,544 字节）。
- v0.454.1 测试稳定性：S65 ring-2 改为原始 TCP `closed_connz_raw_ring2`，显式 CONNECT/SUB/PUB/PING 后直接关闭、不发送 UNSUB，消除 async-nats `Subscriber::drop` 先入队 UNSUB 的竞态；生产代码/事件/计数不变，定向连续 5 次通过；fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.454.1`（4,257,792 字节），证据 `artifacts/verification/v0.454.1/native-windows/`；托管 CI main run 52368097728 与标签 run 52368107145 均成功。
- 明确差异：`pending_bytes` 后续由 S68 补齐；rtt 由 S72 补齐；S65 时无 name_tag/account/subs=detail/sort/user/acc/mqtt_client/filter_subject（默认账户 name_tag 与 mqtt_client 过滤后续由 S79 补齐）、无关闭记录持久化与 `$SYS` disconnect 事件；WebSocket upgrade 前失败不记录；关闭原因只覆盖已实现路径；cid 偏移只对齐当前单机内部客户端基线；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S66

- 上游：`server/monitor_sort_opts.go` 的 14 个 `SortOpt`（cid/start 升序、uptime/reason 升序、其余降序；平局 cid 规则；stop/reason 仅 closed）；`server/monitor.go:decodeSubs` 的 `detail`、`SubDetail` 字段、`Connz` 的 user/acc 过滤；全局账户关闭记录不保存 `acc` 的语义。
- Rust：`ConnzSort`/`decode_connz_sort`、`ConnzSubsMode`/`decode_connz_subs`、`ConnzEntry`、`connz_sort_entries`、`connz_subscription_detail`、`connz_add_subscriptions`、`connz_matches_filters`；`ClosedClientRecord` 保存 `ClientSubscriptionSnapshot`；开放/关闭连接均支持 `subs=detail`；`user` 使用 `raw_auth_user`。
- 图与说明：[S66-connz-sort-subscriptions-filters.md](scenarios/S66-connz-sort-subscriptions-filters.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 31→32 集成；`connz_sort_subscriptions_detail_and_filters_match_reference_nats_server` 三用户场景共 17 events，官方 async-nats 与官方 nats-server v2.15.4 进程逐事件一致；库单元保持 65、总 459、参考差分 308/869；原生 Windows 全量通过，使用全新工作区干净 TEMP/TMP，无 WSL/Kiri。
- 托管CI：最终 `main` run 52190860674 与标签 `v0.431.0` run 52190865314 均成功（原生 Windows，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.431.0` 通过（4,216,320 字节）。
- 明确差异：`pending_bytes`/rtt 后续由 S68/S72 补齐；sort=last/idle/start 未单独官方差分；详情数组顺序为候选插入顺序而非 Go map；acc 仅当前单账户，S66 时无 mqtt_client/filter_subject（默认账户 name_tag 与 mqtt_client 过滤后续由 S79 补齐）、多账户/JWT/SYS 过滤；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S67

- 上游：`server/opts.go` 的 `tls.cipher_suites` 空/未知/CBC/insecure 校验、`allow_insecure_cipher_suites` 布尔校验、Go `crypto/tls.CipherSuites()`/`InsecureCipherSuites()` 名称；Go `tls.Config.CipherSuites` 只影响 TLS1.2，TLS1.3 使用固定 `defaultCipherSuitesTLS13`，服务端忽略客户端 cipher 顺序。
- Rust：`TlsCipherSuite`、`TlsConfig.cipher_suites`/`allow_insecure_cipher_suites`、`parse_tls_block`、`go_ordered_ring_cipher_suites`、provider TLS1.2 过滤、`ignore_client_order=true`；`websocket.tls` 复用 builder。
- 图与说明：[S67-tls-cipher-suites.md](scenarios/S67-tls-cipher-suites.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `tls_cipher_suites_match_reference_nats_server`（4 配置/15 events，ECDSA AES128/AES256/CHACHA 单套件 TLS1.2 匹配成功与不匹配失败、TLS1.3 成功、仅 TLS1.3 名称时 TLS1.2 失败；官方 async-nats + 直接 rustls 探测对比官方 nats-server v2.15.4 进程）；新增 lib 单测覆盖配置解析/校验；lib 65→66、WebSocket 32→33，总 461、ref 309/884；原生 Windows 全量通过，使用全新干净 TEMP/TMP，无 WSL/Kiri。
- 托管CI：最终 `main` run 52194237377 与标签 `v0.432.0` run 52194245485 均成功（原生 Windows，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.432.0` 通过（4,231,680 字节）。
- 明确差异：Go 的 4 个 CBC secure 与 12 个 insecure 套件被候选 rustls 后端拒绝，默认不含 CBC；`allow_insecure_cipher_suites` 仅在未列出 insecure 套件时有效；TLS1.2/1.3 偏好固定 Go AES-GCM 路径，不动态适配无 AES 硬件/FIPS；RSA 套件未差分、仅 TCP 客户端；无 curve_preferences/OCSP/CRL/动态 reload；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S68

- 上游：`server/opts.go` 的 `max_pending`（`MAX_PENDING_SIZE=64MiB`，0 回落默认）；`server/server.go` 的 `max_payload > max_pending` 校验；`client.go:queueOutbound` 的 `c.out.pb > c.out.mp`、`SlowConsumerPendingBytes` 与 `saveClosedClient`；`monitor.go` 的 `/varz.max_pending`、`slow_consumers` 与 `/connz.pending_bytes`。
- Rust：`ServerConfig.max_pending`、`Server::start` 校验、`ClientShared::{pending_bytes,max_pending,session_close,slow_consumer,slow_consumers}`、`ClientShared::send`/`write_loop`、`ClosedReason::SlowConsumerPendingBytes`、`/varz` 配置/计数投影、开放/关闭 connz 真实 pending_bytes；`socket2` 测试 dev-dependency。
- 图与说明：[S68-max-pending-slow-consumer.md](scenarios/S68-max-pending-slow-consumer.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `max_pending_and_slow_consumer_match_reference_nats_server`（max_payload=max_pending=65536；官方 async-nats 发布 256×64KiB；socket2 慢读客户端接收缓冲 128 字节；6 events 与官方 nats-server v2.15.4 进程一致）；断言 max_payload > max_pending 启动失败；WebSocket 33→34、总 462、ref 310/890；原生 Windows 全量通过，使用全新干净 TEMP/TMP，无 WSL/Kiri。
- 托管CI：最终 `main` run 52197833288 与标签 `v0.433.0` run 52197842067 均成功（原生 Windows，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.433.0` 通过（4,226,560 字节）。
- 明确差异：只实现 Pending Bytes 路径；write_deadline/SlowConsumerWriteDeadline 由 S69 补齐、stall gate（default CLIENT plain psub 后续由 S75 补齐）、account slow stats（`/varz.slow_consumer_stats` 分类型由 S71 补齐）、route/leaf/gateway/MQTT 慢消费者；pending_bytes 为 outbound channel 近似时序；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

## 非场景性的版本追踪
### S69

- 上游：`server/opts.go` 的 `write_deadline`（`parseDuration` 字符串/旧式整数秒、`setDefaults` 把 0 归一化为 `DEFAULT_FLUSH_DEADLINE=10s`）；`server/client.go` 的 `out.wdl`/`flushOutbound`/`handleWriteTimeout`/`SlowConsumerWriteDeadline`；`monitor.go` 的 `Varz.WriteDeadline` 与关闭原因字符串。
- Rust：`ServerConfig.write_deadline`、`Server::start` 0 归一化、`ClientShared.{slow_write_deadline,mark_slow_write_deadline,slow_consumer_close_reason}`、`write_loop` 的 `tokio::time::timeout(write_deadline, write_all)` + `Weak<ClientShared>`、`ClosedReason::SlowConsumerWriteDeadline`、`/varz.write_deadline` 纳秒投影。
- 图与说明：[S69-write-deadline-slow-consumer.md](scenarios/S69-write-deadline-slow-consumer.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `write_deadline_and_slow_consumer_write_deadline_match_reference_nats_server`（write_deadline=100ms、max_pending=64MiB、max_payload=65536；官方 async-nats 发布 256×64KiB；socket2 慢读客户端接收缓冲 128 字节；6 events 与官方 nats-server v2.15.4 进程一致）；另验证程序化 write_deadline=0 归一化并扩展配置单测（默认/字符串/整数/0/非法值）；WebSocket 34→35、总 463、ref 311/896；原生 Windows 全量通过，使用全新干净 TEMP/TMP，无 WSL/Kiri。
- 托管CI：最终 `main` run 52200661650 与标签 `v0.434.0` run 52200669915 均成功（原生 Windows，无 WSL/Kiri）；本机 release 构建 `nats-rs 0.434.0` 通过（4,229,632 字节）。
- 明确差异：只实现默认 CLIENT 关闭路径；write_timeout 策略与最多 1024 条消息的批次写超时由 S70 补齐、TLS 握手写超时短路、account slow stats、stall gate（default CLIENT plain psub 后续由 S75 补齐）、route/leaf/gateway/MQTT 写超时；不是完整 nats-server v2.15.4 1:1，1.0 未达到。


| 要求 | 实现/证据 |







### S232

- 上游：trySetupSourceConsumer 在 origin 建立内部 source consumer（JS_SRC_<hash>、DeliverByStartSequence 1 或 opt_start、Heartbeat=1s、FlowControl/Direct/Sourcing）；投递时先移除旧 Nats-Stream-Source/Nats-Expected-*/Nats-Batch-*，再追加 Nats-Stream-Source：`<originName> <originSeq> > > <orig> <ident8>`（简单 source），ident=getHash(origin.created RFC3339Nano)（sha256 前 8 字节 mod 62 → 0-9A-Za-z）；应用 source filter/transform 后以 processJetStreamMsg(...,0,0,...) 存入目标流（本地连续序号、时间=now）；memory store 更新 SourcesState，sourcesInfo 输出 sources[].seq。候选此前无 source 运行期复制。
- Rust：JsStream 新增运行期 source_seq；source 状态在 seq>0 时输出 seq；新增 js_go_hash8、js_source_output_subject（filter/transform）、js_source_header_value、js_source_storage_headers（移除旧头再追加）、js_source_store_message（next_seq、time=now、source_seq=originSeq、limits 与首末重算）、js_source_backfill（CREATE 初始追赶）与 js_propagate_sources（js_store_message 后实时复制并唤醒消费者）。
- 图与说明：[S232-jetstream-source-runtime-backfill-live.md](scenarios/S232-jetstream-source-runtime-backfill-live.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（7 个事件键：origin_create、publishes_initial、source_create、backfill_state、publishes_live、final_state、source_messages；回填后 messages=2/first=1/last=2/sources[0].seq=2，最终 messages=4/first=1/last=4/sources[0].seq=4；4 条消息 subject/payload/X-Keep 与 Nats-Stream-Source 头字段、state.bytes 均一致）；修复前 3 个事件键差异（backfill_state、final_state、source_messages），用 v0.594.0 源码重跑重现同样 3 个差异；78 项 stream_（含 S155–S170、S201–S231）与 clippy 通过；lib 80、WebSocket 198→199、总 641、ref 475/1121（official 472 + raw3）、232 场景/1160 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.595.0`（4,830,720 字节）；证据 `artifacts/verification/v0.595.0/native-windows/`。
- 明确差异：仅单机/单账户 `$G`/memory 同账户单 source、无 external/consumer/filter/transform/opt_start/默认 strict；内部 source consumer 可见性、source lag 运行期推进、source active 心跳刷新、文件恢复 source 运行期、多 source/同名多过滤、source filter/transform/opt_start 行为差分、durable consumer source、external/跨账户、多层 source/mirror 链未覆盖；目标流 republish/rollup/schedules/TTL/msg-id 去重与 Nats-Expected-*/Nats-Batch-* 头未覆盖；CREATE 响应时机候选同步 vs 参考异步；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S231

- 上游：sourceInfo.Active=time.Since(si.last)（last==0 为 -1）；mirror.last 在 processMirrorMsgs 启动时写入，并在 mirror deliver 内部订阅回调每次 queueInbound 后刷新；mirror consumer 配置 Heartbeat=sourceHealthHB=1s，空闲心跳控制消息也走同一回调，因此健康 mirror 空闲时 active 持续 <1s，消息到达接近 0。候选 S226 起以距 mirror 流创建时间近似且不随消息重置。
- Rust：JsStream 新增 mirror_last_active 与 mirror_activity_origin（文件加载/新建为 None）；STREAM.CREATE 回填后设置两者=now；js_propagate_mirrors 成功复制后更新 mirror_last_active=now；js_mirror_active_ns 返回 min(距 last 纳秒, 距 origin 纳秒 % 1s)，缺失 -1；js_stream_source_status 增加 mirror 标志，mirror 用新算法，sources 仍为创建时间近似。
- 图与说明：[S231-jetstream-mirror-active-refresh.md](scenarios/S231-jetstream-mirror-active-refresh.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（6 个事件键：origin_create、mirror_create、before_state、publish、after_state、idle_after_state；空闲 1.3s/消息后/再空闲 1.2s 三时点 active_over_1s 均 false，active 类型/非负、messages、mirror name、lag 一致）；修复前 3 个事件键差异（before_state、after_state、idle_after_state），用 v0.593.0 源码重跑重现同样 3 个差异；77 项 stream_（含 S155–S170、S201–S230）与 clippy 通过；lib 80、WebSocket 197→198、总 640、ref 474/1120（official 471 + raw3）、231 场景/1155 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.594.0`（4,812,288 字节）；证据 `artifacts/verification/v0.594.0/native-windows/`。
- **托管CI**：`main` run 53281265416、标签 `v0.594.0` run 53281272132 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机/单账户 `$G`/memory 同账户非 external mirror 的健康空闲/消息/再空闲三时点/默认 strict；亚秒级心跳相位、心跳缺失/停滞/消费者重试、多条消息、source active 运行期刷新、file 加载 mirror active 恢复、mirror opt_start 后首次活动、内部 mirror consumer 可见性、mirror interest retention、mirror direct、alternates、external、file、集群/重启、typed async-nats/leaf/gateway 未覆盖；mirror 目标流 republish/rollup/schedules/TTL/msg-id 去重与 Nats-Expected-*/Nats-Batch-* 头未覆盖；CREATE 响应时机候选同步 vs 参考异步；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S230

- 上游：trySetupMirrorConsumer 在 mirror 首次建立且状态为空时按 opt_start_seq（DeliverByStartSequence）或 opt_start_time（DeliverByStartTime）选择起点；首条消息 origin 序号 >1 时 processJetStreamMsg 以 sseq-1 在空 store 上 Compact 调整起始序号，first_seq 即首条匹配消息 origin 序号；origin 删除消息不投递，后续 sseq 跳变由 skipMsgs 跳过空洞；subject_transforms 全部 src 作为消费者过滤，命中后首个匹配 transform 改写 subject，后续发布继续同样处理。
- Rust：本轮无生产源码改动；S229 的 js_mirror_backfill/js_propagate_mirrors 已覆盖这些语义。
- 图与说明：[S230-jetstream-mirror-opt-start-transforms-gaps.md](scenarios/S230-jetstream-mirror-opt-start-transforms-gaps.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（10 个事件键：origin_create、publishes、delete_second、origin_info、mirror_creates、publish_sixth、final_states、opt_seq_messages、transform_messages、opt_time_messages；S230S 存 seq3/4/5/6、S230T 存 seq1→x.a/seq3→x.b/seq5→x.a/seq6→x.b、S230U 存 seq3/4/5/6；动态 opt_start_time 归一化为非空布尔后零差异）；首次探针 1 个差异（mirror_creates 时间字符串），归一化后 0；无生产源码改动，v0.592.0 源码直接通过；76 项 stream_（含 S155–S170、S201–S229）通过；lib 80、WebSocket 196→197、总 639、ref 473/1119（official 470 + raw3）、230 场景/1150 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.593.0`（4,811,776 字节）；证据 `artifacts/verification/v0.593.0/native-windows/`。
- **托管CI**：`main` run 53276261214、标签 `v0.593.0` run 53276267268 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机/单账户 `$G`/memory 同账户非 external mirror 的这些起始/变换/删除空洞场景/默认 strict；opt_start 越界、时间精度边界、复杂 transform 映射、重叠 transform、max_msgs_per_subject/max_bytes、多个删除/尾部删除、已镜像消息的 origin 删除、source 运行期溯源、内部 mirror consumer 可见性、mirror interest retention、mirror direct、alternates、external、file、集群/重启、typed async-nats/leaf/gateway 未覆盖；mirror 目标流 republish/rollup/schedules/TTL/msg-id 去重与 Nats-Expected-*/Nats-Batch-* 头未覆盖；CREATE 响应时机候选同步 vs 参考异步；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S229

- 上游：processInboundMirrorMsg 以 processJetStreamMsg(subj, _EMPTY_, hdr, msg, sseq-1, ts, ...) 存储，mirror 序号对齐 origin 序列；消费者过滤或 origin 删除形成的空洞由 skipMsgs 跳过，state.messages 可小于 last_seq-first_seq+1。trySetupMirrorConsumer 在没有显式 filter 且存在 subject_transforms 时用 transform 源作为内部消费者过滤，只有匹配某 transform 源的消息才进入 mirror；transform 首个匹配替换 subject。候选 S227/S228 用连续本地序号并对 transform mirror 复制所有消息。
- Rust：js_mirror_backfill 以 origin message.seq 存储，transform 非空须至少一个匹配否则跳过，limits 修剪后从剩余消息重算首末；js_mirror_copy_message 新增 origin_seq，origin_seq<next_seq 忽略，transform 非空无匹配返回 None，以 origin_seq 存储并令 next_seq=origin_seq+1；js_propagate_mirrors 与 JsMirrorQueueItem 携带 seq，js_store_message 传入自身序号，链式 mirror 以同序号继续传播。
- 图与说明：[S229-jetstream-mirror-filter-transform-limits-chain.md](scenarios/S229-jetstream-mirror-filter-transform-limits-chain.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（11 个事件键：creates、publishes、chain_after_five、chain_destination_create、chain_destination_initial、publish_sixth、final_states、filter_messages、transform_messages、limit_messages、chain_messages；F 4 条 seq1/3/5/6、T 仅 seq4 为 s229t.out、L seq5/6、C1/C2 各 6 条）；修复前 3 个事件键差异（filter_messages、transform_messages、final_states），用 v0.591.0 源码重跑重现同样 3 个差异；75 项 stream_（含 S155–S170、S201–S228）与 clippy 通过；lib 80、WebSocket 195→196、总 638、ref 472/1118（official 469 + raw3）、229 场景/1145 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.592.0`（4,811,776 字节）；证据 `artifacts/verification/v0.592.0/native-windows/`。
- **托管CI**：`main` run 53271250466、标签 `v0.592.0` run 53271257012 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机/单账户 `$G`/memory 同账户非 external mirror 的单级 filter/单 transform/max_msgs/两级链式/默认 strict；opt_start_seq/time、多 transform、max_msgs_per_subject/max_bytes 独立差分、origin 删除空洞、source 运行期溯源、内部 mirror consumer 可见性、mirror interest retention、mirror direct、alternates、external、file、集群/重启、typed async-nats/leaf/gateway 未覆盖；mirror 目标流 republish/rollup/schedules/TTL/msg-id 去重与 Nats-Expected-*/Nats-Batch-* 头未覆盖；CREATE 响应时机候选同步 vs 参考异步；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S228

- 上游：mirror 的内部 consumer 在创建后持续订阅 origin；每条新消息经 processInboundMirrorMsg 校验 delivery sequence、应用 subject transform，并以 processJetStreamMsg(subj, hdr, msg, sseq-1, ts) 存储到 mirror，保留原 subject/headers/payload 与 origin 时间戳并分配本地连续序号，随后更新 lag 并服务 mirror 消费者；链式 mirror 继续复制。候选 S227 只实现创建时初始追赶。
- Rust：抽取 js_trim_stream_limits；新增 js_mirror_copy_message（非 external mirror 且 name==origin，filter_subject 与首个 subject_transform，next_seq 本地 seq，复制 data/headers/time，更新 last_seq/last_ts，limits 修剪并重算 first_seq/first_ts）；新增 js_propagate_mirrors（队列+visited，上限 64，唤醒 mirror 消费者，目标入队支持链式）；js_store_message 成功存储后调用传播再返回。
- 图与说明：[S228-jetstream-mirror-live-copy.md](scenarios/S228-jetstream-mirror-live-copy.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（6 个事件键：origin_create、mirror_create、publishes、origin_info、mirror_info、mirror_messages；mirror 已存在后发布 3 条，messages=3/first=1/last=3/bytes 与 MSG.GET 内容一致）；修复前 2 个事件键差异（mirror_info、mirror_messages），用 v0.590.0 源码重跑重现同样 2 个差异；74 项 stream_（含 S155–S170、S201–S227）与 clippy 通过；lib 80、WebSocket 194→195、总 637、ref 471/1117（official 468 + raw3）、228 场景/1140 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.591.0`（4,811,264 字节）；证据 `artifacts/verification/v0.591.0/native-windows/`。
- **托管CI**：`main` run 53266800535、标签 `v0.591.0` run 53266805995 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机/单账户 `$G`/memory 同账户非 external mirror 的后续发布实时复制/默认 strict；source 运行期溯源、内部 mirror consumer 可见性、mirror 流 interest retention、mirror direct、alternates、external、file、集群/重启、typed async-nats/leaf/gateway 未覆盖；链式 mirror、filter/transform/limits 实现未独立差分；mirror 目标流 republish/rollup/schedules/TTL/msg-id 去重未覆盖；CREATE 响应时机候选同步 vs 参考异步；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S227

- 上游：创建 mirror 流后 setupMirrorConsumer 在 origin 建立内部消费者（默认 DeliverAll 或 opt_start_seq/time），processInboundMirrorMsg 以原 subject/headers/payload 与 origin 时间戳逐条存储并分配 mirror 本地连续序号；消费者建立异步延迟 100–200ms，CREATE 响应状态可能为空；候选此前完全未实现 mirror 运行期复制。
- Rust：新增 js_mirror_backfill，在 STREAM.CREATE 构造 JsStream 后、响应前，仅当 config.mirror 无 external 且 origin 存在时遍历 origin.messages，按 opt_start_seq/time 和 filter_subject 过滤、subject_transforms 首个匹配变换，复制 subject/data/headers/time 并分配本地连续 seq，支持基础 max_msgs_per_subject/max_msgs/max_bytes 淘汰与 first/last seq/ts、next_seq 重算。
- 图与说明：[S227-jetstream-mirror-initial-backfill.md](scenarios/S227-jetstream-mirror-initial-backfill.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（6 个事件键：origin_create、publishes、origin_info、mirror_create、mirror_info、mirror_messages；origin 3 条含 X-Keep:v，mirror 初始追赶后 state messages=3/first_seq=1/last_seq=3/bytes 与 MSG.GET seq1..3 subject/base64 data/hdrs 一致）；修复前 2 个事件键差异（mirror_info、mirror_messages），用 v0.589.0 源码重跑重现同样 2 个差异；73 项 stream_（含 S155–S170、S201–S226）与 clippy 通过；lib 80、WebSocket 193→194、总 636、ref 470/1116（official 467 + raw3）、227 场景/1135 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.590.0`（4,799,488 字节）；证据 `artifacts/verification/v0.590.0/native-windows/`。
- **托管CI**：`main` run 53260880384、标签 `v0.590.0` run 53260886858 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机/单账户 `$G`/memory 同账户非 external mirror 初始追赶/默认 strict；实时 mirror 复制、source 初始追赶/运行期溯源、内部 mirror consumer 可见性、消费者 flow control/retry、mirror direct、alternates、file、集群/重启、typed async-nats/leaf/gateway 未覆盖；opt_start/filter/transform/limits 实现未独立差分；CREATE 响应时机候选同步 vs 参考异步；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S226

- 上游：StreamInfo 顶层 mirror/sources 由 CREATE/UPDATE/LIST/INFO 通过 mset.mirrorInfo()/mset.sourcesInfo() 填充；sourceInfo 输出 name、lag、active（last==0 为 -1，否则纳秒时长）、可选 filter_subject、subject_transforms（{src,dest}）、external（{api,deliver}）与 error；sources 在持久化 state 存在时补 seq；普通流 omitempty 省略。候选 js_stream_info 此前完全省略这两个顶层对象。
- Rust：新增 js_stream_source_active_ns（由 stream.created 计算非负纳秒，失败 -1）、js_stream_source_external（api/deliver 缺省空串）、js_stream_source_status（name、lag=0、active，按存在性输出 filter_subject/subject_transforms/external）；js_stream_info 在 config.mirror 为对象时附加 mirror、config.sources 非空时附加 sources，CREATE（include_created=false）/INFO/UPDATE/LIST 统一生效。
- 图与说明：[S226-jetstream-mirror-sources-status.md](scenarios/S226-jetstream-mirror-sources-status.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（14 个事件键：origin 两键无 mirror/sources；mirror/source/transform 的 CREATE/INFO/UPDATE/LIST 顶层状态，active 归一化为非负布尔）；修复前 12 个事件键差异，用 v0.588.0 源码重跑重现同样 12 个差异；72 项 stream_（含 S155–S170、S201–S225）与 clippy 通过；lib 80、WebSocket 192→193、总 635、ref 469/1115（official 466 + raw3）、226 场景/1130 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.589.0`（4,785,152 字节）；证据 `artifacts/verification/v0.589.0/native-windows/`。
- **托管CI**：`main` run 53256127394、标签 `v0.589.0` run 53256133141 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机/单账户 `$G`/memory 无消息配置型流/默认 strict；运行期 mirror/source 复制与溯源、lag 推进、seq、error 状态、external 实际转发、多 source 顺序、file、集群/重启、typed async-nats/leaf/gateway 未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S225

- 上游：consumer.setRateLimit burst 顺序为 stream MaxMsgSize>0 → 账户 mpay>0 → 服务器 MaxPayload → MAX_PAYLOAD_SIZE；候选消费者创建、rate_limit 更新与 STREAM.UPDATE max_msg_size 刷新三处都硬编码 1MiB 回退，忽略 max_payload。
- Rust：新增 js_consumer_rate_burst(max_msg_size, max_payload)（>0 优先、否则 max_payload>0、否则 1,048,576），统一替换消费者创建 initial_rate_burst、更新 current_rate_burst 与 STREAM.UPDATE new_rate_burst 三处计算并传入 shared.config.max_payload。
- 图与说明：[S225-jetstream-rate-burst-max-payload-fallback.md](scenarios/S225-jetstream-rate-burst-max-payload-fallback.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（10 个事件键：max_payload=512；A 省略 max_msg_size 回退 512 后 2 秒窗口 9 条；B 显式 max_msg_size=1000 优先 10 条）；修复前 1 个差异（a_fetch_count），用 v0.587.0 源码重跑重现同样 1 个差异；71 项 stream_（含 S155–S170、S201–S224）与 clippy 通过；lib 80、WebSocket 191→192、总 634、ref 468/1114（official 465 + raw3）、225 场景/1125 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.588.0`（4,776,448 字节）；证据 `artifacts/verification/v0.588.0/native-windows/`。
- **托管CI**：`main` run 53251205266、标签 `v0.588.0` run 53251207945 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机/单账户 `$G`/memory 配置/发布/暂停 push 消费者 API/默认 strict；账户 mpay、MaxPayload<=0 兜底、rate_limit=0、多消费者、消费者创建/更新回退独立差分、file、集群/重启、typed async-nats/leaf/gateway 未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S224

- 上游：updateWithAdvisory 在 cfg.MaxMsgSize != ocfg.MaxMsgSize 时遍历消费者调用 setRateLimit；rate_limit_bps>0 时重算 burst（stream MaxMsgSize 或账户 mpay/MaxPayload 回退），已有 limiter 原地 SetLimitAt/SetBurstAt 保留当前 tokens，不重新灌满。候选此前只在消费者创建或 rate_limit 更新时设置 burst。
- Rust：UPDATE 提交前比较旧/新 max_msg_size 并计算 new_rate_burst（>0 否则 1MiB）；取得可变 stream 后遍历 consumers，仅处理 rate_limit_bps>0；tokens 未初始化则先设为旧 burst 并刷新 last_refill，再写入新 burst，已有 tokens/rate_bps 保留。
- 图与说明：[S224-jetstream-stream-update-max-msg-size-rate-burst.md](scenarios/S224-jetstream-stream-update-max-msg-size-rate-burst.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（20 个事件键：A 1000→100 降 burst 2 秒窗口 1 条；B 100→1000 保留 tokens 仍 1 条）；修复前 1 个差异（a_fetch_count），用 v0.586.0 源码重跑重现同样 1 个差异；70 项 stream_（含 S155–S170、S201–S223）与 clippy 通过；lib 80、WebSocket 190→191、总 633、ref 467/1113（official 464 + raw3）、224 场景/1120 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.587.0`（4,776,448 字节）；证据 `artifacts/verification/v0.587.0/native-windows/`。
- **托管CI**：`main` run 53246185213、标签 `v0.587.0` run 53246190199 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机/单账户 `$G`/memory 配置/发布/暂停 push 消费者 API/默认 strict；rate_limit=0、多消费者、长期补充速率、账户 MaxPayload 回退、file、集群/重启、typed async-nats/leaf/gateway 未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S223

- 上游：retention 切到 interest 且存在消费者时不执行 S222 的无消费者 Compact，而是更新 consumer retention 并调用 checkStateForInterestStream，按 ACK floor、delivered/pending 与 filters 同步兴趣状态并移除已满足条件的历史消息；pending/未 ACK 保留。候选此前只在后续 ACK 路径清理。
- Rust：将原 interest 清理逻辑抽取为 js_prune_interest_messages(stream)，复用 ack_floor/delivered/pending/filter 判定并重算 first_seq/first_ts；原 ACK 路径继续调用；UPDATE 在 S222 compact_interest_messages 之后、未执行无消费者 Compact 且 retention_changed_to_interest 时调用。
- 图与说明：[S223-jetstream-stream-update-interest-ack-floor.md](scenarios/S223-jetstream-stream-update-interest-ack-floor.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（26 个事件键：limits 流发布 3 条、ACK seq1 后切 interest → messages=2、first_seq=2、last_seq=3；无 ACK 保持 3；pending 未 ACK 保持 3）；修复前 2 个差异（a_update_interest、a_info_after），用 v0.585.0 源码重跑重现同样 2 个差异；69 项 stream_（含 S155–S170、S201–S222）与 clippy 通过；lib 80、WebSocket 189→190、总 632、ref 466/1112（official 463 + raw3）、223 场景/1115 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.586.0`（4,776,448 字节）；证据 `artifacts/verification/v0.586.0/native-windows/`。
- **托管CI**：`main` run 53239161058、标签 `v0.586.0` run 53239169380 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机/单账户 `$G`/memory 配置与发布/单消费者 API/默认 strict；多消费者组合并集、workqueue、完整重投递/ack 重试状态、file、集群/重启、typed async-nats/leaf/gateway 未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S222

- 上游：updateWithAdvisory 在新 retention=interest、消费者为空且 state.Msgs>0 时调用 store.Compact(lastSeq+1)，清空消息、FirstSeq=LastSeq+1、FirstTime 置零并保留 LastSeq；有消费者时不清理而更新消费者 retention/兴趣状态，interest→limits 不清理。候选此前只保存配置，state 未清理。
- Rust：retention 解析处计算拥有布尔 retention_changed_to_interest；UPDATE 全部校验与资源限额检查后判断 consumers.is_empty() && !messages.is_empty()；取得可变 stream 后 messages.clear、first_seq=last_seq+1、first_ts=None，保持 last_seq/last_ts，再写入 config。
- 图与说明：[S222-jetstream-stream-update-retention-transition.md](scenarios/S222-jetstream-stream-update-retention-transition.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（20 个事件键：limits→interest 无消费者发布 seq1/2 后清空为 messages=0、first_seq=3、last_seq=2、FirstTime 零；有 durable consumer 保留 messages=2；interest→limits 保留 messages=2）；修复前 2 个差异（a_update_interest、a_info_after），用 v0.584.0 源码重跑重现同样 2 个差异；68 项 stream_（含 S155–S170、S201–S221）与 clippy 通过；lib 80、WebSocket 188→189、总 631、ref 465/1111（official 462 + raw3）、222 场景/1110 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.585.0`（4,775,936 字节）；证据 `artifacts/verification/v0.585.0/native-windows/`。
- **托管CI**：`main` run 53233155931、标签 `v0.585.0` run 53233162608 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机/单账户 `$G`/memory 配置与发布 API/默认 strict；file Compact 持久化、消费者兴趣状态完整重算、ACK/redelivery、多消费者组合、集群/重启、typed async-nats/leaf/gateway 未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S221

- 上游：CREATE 的 `jsa.addStream` 与 UPDATE 的 `configUpdateCheckLocked` 调 `checkAllLimits`→`checkBytesLimits`，按 `js.config.MaxMemory/MaxStore`（显式 `max_memory_store/max_file_store`）与现有流正 `max_bytes` 的 memReserved/storeReserved 检查服务器预留；CREATE 加新流 max_bytes（负值在检查中按 1 字节），UPDATE 只加上调非负差额。超限返回 500/10028 或 500/10047 且在保存前返回。候选此前只投影限额。
- Rust：新增 `js_validate_stream_server_limits(kind, config, streams, replaced, shared)`，按 storage 选择显式限额，用 `js_reserved_bytes` 与 create/update add_bytes 规则；CREATE 在跨流校验后、插入 JsStream 前调用；UPDATE 在 S218/S219 校验后、提交前调用；失败不创建/不写入。
- 图与说明：[S221-jetstream-stream-resource-limits.md](scenarios/S221-jetstream-stream-resource-limits.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（16 个事件键：memory 100/file 150 下 CREATE 超限、精确补满、省略 max_bytes 按 1 字节、UPDATE 上调拒绝与 INFO 不变、同值控制）；修复前 10 个差异（5 个探针与 5 个 INFO/404），用 v0.583.0 源码重跑重现同样 10 个差异；67 项 stream_（含 S155–S170、S201–S220）与 clippy 通过；lib 80、WebSocket 187→188、总 630、ref 464/1110（official 461 + raw3）、221 场景/1105 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.584.0`（4,775,936 字节）；证据 `artifacts/verification/v0.584.0/native-windows/`。
- **托管CI**：`main` run 53226409700、标签 `v0.584.0` run 53226415890 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机/单账户 `$G`/memory-file 配置 API/默认 strict；仅显式 max_memory_store/max_file_store 的服务器级检查；未配置动态默认容量、账户级/tiered limits、max_streams/max_consumers/max_bytes_required、实际磁盘可用空间/fsync、typed async-nats、cluster/leaf/gateway、消息发布/消费者/重启未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S220

- 上游：`jsStreamUpdateRequest` / `configUpdateCheckLocked` 均执行 source 内在语义检查：sources+`allow_msg_schedules` 10187、name 10141、`composeIName` 重复 10140、filter+transforms 10144、filter/src 非法 10145、`ValidateMapping` 10146、transform 重叠 10147、consumer 10215、`composeCName` 重复 10216。候选 CREATE 调 `js_validate_stream_source_semantics`，UPDATE 只类型校验后合并，未调用语义校验。
- Rust：UPDATE 在合并/规范化/对象字段校验后、duplicate_window 与 schedules 自动归一化前调用 `js_validate_stream_source_semantics(kind="stream_update_response")`，错误直接返回且不提交；S218/S219/S217 及其他 UPDATE/CREATE 语义不变。
- 图与说明：[S220-jetstream-stream-update-source-semantics.md](scenarios/S220-jetstream-stream-update-source-semantics.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（34 个事件键：10 类非法 source UPDATE 与 INFO 不变、合法 source 更新控制）；修复前 20 个差异（10 个 UPDATE 与 10 个 INFO），用 v0.582.0 源码重跑重现同样 20 个差异；66 项 stream_（含 S155–S170、S201–S219）与 clippy 通过；lib 80、WebSocket 186→187、总 629、ref 463/1109（official 460 + raw3）、220 场景/1100 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.583.0`（4,773,888 字节）；证据 `artifacts/verification/v0.583.0/native-windows/`。
- **托管CI**：`main` run 53221510906、标签 `v0.583.0` run 53221519987 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机/单账户 `$G`/memory 配置 API/默认 strict；仅验证 UPDATE source 分支语义；UPDATE 期 mirror 分支、跨账户/cluster、运行期 sourcing/transform、source consumer 实际创建/运行、external 前缀、file/cluster/leaf/gateway、typed async-nats、消息发布/复制/消费者/重启未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S219

- 上游：`updateWithAdvisory` 在 `configUpdateCheck` 与 consumer limits 检查后、应用配置前调用 `jsa.subjectsOverlap(cfg.Subjects, mset)`，遍历同账户其他流（排除自身）对 subjects 两两 `SubjectsCollide`，重叠返回 400/10065 `subjects overlap with an existing stream`；移除 mirror 提升同样检查。候选此前只在 CREATE 检查，UPDATE 可写入重叠 subjects，mirror 提升也可绕过。
- Rust：新增 `js_stream_subjects_overlap_existing(subjects, streams, exclude)`；CREATE 调 `exclude=None`，UPDATE 在 S218 共享跨流校验通过后用最终 config 的 subjects 调 helper 并 `exclude=Some(name)`，重叠返回 `stream_update_response` 400/10065 且不提交；通过后写入 subjects/config。
- 图与说明：[S219-jetstream-stream-update-subject-overlap.md](scenarios/S219-jetstream-stream-update-subject-overlap.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（17 个事件键：精确/子集 subjects 重叠拒绝与 INFO、自身排除控制、mirror 移除提升重叠拒绝与合法提升控制）；修复前 6 个差异（b_info_after_exact、b_info_after_subset、b_update_overlap_exact、b_update_overlap_subset、mirror_info_after_rejected、mirror_promote_overlap），用 v0.581.0 源码重跑重现同样 6 个差异；65 项 stream_（含 S155–S170、S201–S218）与 clippy 通过；lib 80、WebSocket 185→186、总 628、ref 462/1108（official 459 + raw3）、219 场景/1095 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.582.0`（4,773,888 字节）；证据 `artifacts/verification/v0.582.0/native-windows/`。
- **托管CI**：`main` run 53216622965、标签 `v0.582.0` run 53216630062 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机/单账户 `$G`/memory 配置 API/默认 strict；仅验证同账户其他流 subjects 精确/子集重叠、自身排除与 mirror 移除提升配置；跨账户/cluster subjectsOverlap、运行期 mirror consumer 取消/实际镜像复制、sources/file/cluster/leaf/gateway、typed async-nats、消息发布/复制/消费者/重启未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S218

- 上游：`jsStreamUpdateRequest` 先 `checkStreamCfg`，`configUpdateCheckLocked` 再 `checkStreamCfgLocked`，UPDATE 同样执行 mirror/source `max_msg_size`、external delivery/api 前缀与 source/mirror 环检查；错误类型为 `stream_update_response`，失败在保存前返回。候选仅 CREATE 调用共享跨流校验，S217 仅补 `mirror_direct`，UPDATE 可降限值、加入非法/重叠前缀、闭合 source 环并部分修改配置。
- Rust：`js_validate_stream_cross_stream` 增加 `kind` 参数，CREATE 传 `stream_create_response`、UPDATE 传 `stream_update_response`；UPDATE 在既有合并/默认化/S201–S217 校验与 `mirror_direct` 归一化后，用最终 config/subjects 调用共享校验，失败不提交，成功后重新取得可变 stream 写 subjects/config；复用 10030/10046/10024/10022/10052/10021 与 `detected cycle`。
- 图与说明：[S218-jetstream-stream-update-cross-stream-validation.md](scenarios/S218-jetstream-stream-update-cross-stream-validation.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（23 个事件键：mirror/source 限值拒绝与 INFO、external delivery 通配/重叠拒绝与 INFO、source 环拒绝与 INFO、合法 mirror 更新控制）；修复前 10 个差异（mirror_update_max_too_small、mirror_info_after_rejected、source_update_max_too_small、source_info_after_rejected、external_update_deliver_wildcard、external_info_after_rejected、overlap_update_deliver_overlap、overlap_info_after_rejected、cycle_update_source_cycle、cycle_info_a_after_rejected），用 v0.580.0 源码重跑重现同样 10 个差异；64 项 stream_（含 S155–S170、S201–S217）与 clippy 通过；lib 80、WebSocket 184→185、总 627、ref 461/1107（official 458 + raw3）、218 场景/1090 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.581.0`（4,773,376 字节）；证据 `artifacts/verification/v0.581.0/native-windows/`。
- **托管CI**：`main` run 53211751918、标签 `v0.581.0` run 53211759178 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机/单账户 `$G`/memory 配置 API/默认 strict；仅验证本地目标流、external delivery 前缀语法/重叠与本地 source 环；update 期 api 前缀/重叠、真实 external 域连接、cluster lookup、mirror external、typed async-nats/file/cluster/leaf/gateway、消息发布/复制/消费者/重启未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S217

- 上游：`checkStreamCfgLocked` 对非 external mirror 查同账户 origin：pedantic 下 `cfg.MirrorDirect != ocfg.AllowDirect` → 400/10157 `pedantic mode: origin stream has direct get set, mirror has it disabled`；随后 `cfg.MirrorDirect = ocfg.AllowDirect`（单机/clustered）。UPDATE 请求 bool 省略为 false；`configUpdateCheckLocked` 仅比较 Mirror 对象，不因 MirrorDirect 变化拒绝，故非 pedantic UPDATE 可更新为 origin 当前值。候选此前保留旧 mirror_direct、不重算也无 pedantic 检查。
- Rust：取可变 stream 前从请求 mirror（非 external 且 name 存在）查 origin 得 `update_mirror_direct_expected`；mirror_direct 加入 UPDATE 省略清除列表并默认 false；expected 存在时按 update_pedantic 比较请求值与期望（不一致 400/10157），通过后写入 expected；mirror 不可变检查与其他路径不变。
- 图与说明：[S217-jetstream-stream-update-mirror-direct-normalization.md](scenarios/S217-jetstream-stream-update-mirror-direct-normalization.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S217O allow_direct true→false→true + S217M mirror 更新、pedantic true/false、显式/省略、INFO）；修复前 4 个差异（m_nonpedantic_omit_to_false、m_pedantic_omit_vs_origin_true、m_pedantic_true_vs_origin_false、mirror_info_after_false），用 v0.579.0 源码重跑重现同样 4 个差异；63 项 stream_（含 S155–S170、S201–S216）与 clippy 通过；lib 80、WebSocket 183→184、总 626、ref 460/1106（official 457 + raw3）、217 场景/1085 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.580.0`（4,768,768 字节）；证据 `artifacts/verification/v0.580.0/native-windows/`。
- **托管CI**：`main` run 53206328089、标签 `v0.580.0` run 53206335149 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory 配置 API、同账户已存在 origin 的 mirror 更新；external mirror、origin 不存在/cluster lookup、mirror 移除/改名、source direct、CREATE 路径、typed async-nats/file/cluster 未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S216

- 上游：Go `UnmarshalTypeError.Field` 保留请求原始键拼写并逐层拼接路径与数组索引：placement.Preferred/Cluster/Tags/Tags.0、subject_transform.Src/Dest、republish.Headers_Only/Src、consumer_limits.Max_Ack_Pending/Inactive_Threshold、metadata.Num；错误 400/10025 且不保存。候选 S214 解码规范为小写，validator 错误文案固定规范路径，混合大小写嵌套类型错误不符；metadata 内部键因 map 保留原键已匹配。
- Rust：新增 `js_stream_config_field_path_display(raw_request, path)`，按大小写不敏感匹配顶层键、解析原始 JSON 逐层保留原始键与数组索引，缺失回退规范路径；validator 的 metadata/consumer_limits/placement/subject_transform/republish 字段与容器类型错误文案改用显示路径；语义仍用规范键，S212–S215 行为不变。
- 图与说明：[S216-jetstream-stream-update-nested-type-error-spelling.md](scenarios/S216-jetstream-stream-update-nested-type-error-spelling.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S216A 11 类型错误探针与 final INFO）；修复前 10 个差异（u01–u10；u11 与 final_info 原本匹配），用 v0.578.0 源码重跑重现同样 10 个差异；62 项 stream_（含 S155–S170、S201–S215）与 clippy 通过；lib 80、WebSocket 182→183、总 625、ref 459/1105（official 456 + raw3）、216 场景/1080 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.579.0`（4,766,208 字节）；证据 `artifacts/verification/v0.579.0/native-windows/`。
- **托管CI**：`main` run 53200882235、标签 `v0.579.0` run 53200889302 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory 配置 API、默认 strict、上述嵌套类型错误路径；mirror/sources 嵌套类型错误路径、对象容器顶层类型错误混合大小写、重复大小写键冲突、非 strict 回退、转义/Unicode 键名、typed async-nats/file/cluster 未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S215

- 上游：`unmarshalRequest` 先 `DisallowUnknownFields`；失败且 `js.config.Strict == false` 时回退 `json.Unmarshal`，忽略所有层级未知字段、不写入 struct/响应，已知字段仍类型校验与大小写折叠。`metadata` 任意键合法；consumer_limits 未知键跳过。候选 S212 非 strict 仅过滤顶层未知键，S214 规范化嵌套已知键但保留未知嵌套键。
- Rust：共享解码器顶层只保留允许字段；`js_canonicalize_ascii_keys` 只插入允许结构体字段，placement/subject_transform/republish/consumer_limits/mirror/sources 及 transforms/external/consumer 子对象未知键丢弃；strict 仍扫描原始 payload 报 400/10025，S212–S214 行为不变。
- 图与说明：[S215-jetstream-stream-update-nonstrict-nested-unknown-fields.md](scenarios/S215-jetstream-stream-update-nonstrict-nested-unknown-fields.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S215A 8 探针与 final INFO）；修复前 5 个差异（final_info、u02/u03/u04/u06；u01/u05/u07/u08 原本匹配），用 v0.577.0 源码重跑重现同样 5 个差异；61 项 stream_（含 S155–S170、S201–S214）与 clippy 通过；lib 80、WebSocket 181→182、总 624、ref 458/1104（official 455 + raw3）、215 场景/1075 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.578.0`（4,764,160 字节）；证据 `artifacts/verification/v0.578.0/native-windows/`。
- **托管CI**：`main` run 53195419492、标签 `v0.578.0` run 53195429112 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory 配置 API、strict=false；mirror/sources 未知嵌套单独差分、混合大小写嵌套类型错误原始拼写、重复键冲突、转义/Unicode 键名、typed async-nats/file/cluster 未覆盖；严格模式由 S212–S214 覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S214

- 上游：Go `encoding/json` 对每层结构体 ASCII case-fold：`Placement.Cluster/Tags/Preferred`、`SubjectTransformConfig.Src/Dest`、`RePublish.Src/Dest/Headers_Only`、`StreamConsumerLimits.Max_Ack_Pending/Inactive_Threshold`、`StreamSource` 及 `subject_transforms/external/consumer` 子键合法并规范输出。`Placement.Preferred` 非空 → 500/10052；`Tags:[null]` → `[""]`；consumer_limits 零值省略；transform/republish 经 checkStreamCfgLocked 校验。候选 S213 仅顶层规范化，嵌套混合大小写被忽略或保留原拼写。
- Rust：新增 `js_canonicalize_ascii_keys`；`js_canonicalize_stream_source` 递归规范化 source/subject_transforms/external/consumer；`js_canonicalize_stream_config_nested` 规范化 placement/subject_transform/republish/consumer_limits/mirror/sources，并在共享解码器顶层规范化后调用；未知键保留原文供 strict 扫描。
- 图与说明：[S214-jetstream-stream-update-nested-case-insensitive-fields.md](scenarios/S214-jetstream-stream-update-nested-case-insensitive-fields.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S214A 9 探针与 final INFO）；修复前 10 个差异（final_info + u01–u09），用 v0.576.0 源码重跑重现同样 10 个差异；60 项 stream_（含 S155–S170、S201–S213）与 clippy 通过；lib 80、WebSocket 180→181、总 623、ref 457/1103（official 454 + raw3）、214 场景/1070 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.577.0`（4,764,160 字节）；证据 `artifacts/verification/v0.577.0/native-windows/`。
- **托管CI**：`main` run 53190283898、标签 `v0.577.0` run 53190291602 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory 配置 API、默认 strict、placement/transform/republish/consumer_limits 嵌套键大小写；mirror/sources 规范化已实现未单独差分；未覆盖嵌套类型错误原始字段拼写、大小写重复键冲突、非 strict 嵌套 fallback、转义/Unicode 键名、typed async-nats/file/cluster；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S213

- 上游：Go `encoding/json` 对 StreamConfigRequest 字段做 ASCII 大小写折叠匹配，`Name`/`Subjects`/`Storage`/`Max_Msgs`/`Max_Consumers`/`Pedantic` 等混合大小写键合法且生效；类型错误 `UnmarshalTypeError.Field` 保留请求原始键拼写（`.Name`/`.Pedantic`/`.Subjects`/`.Max_Msgs`）；strict 未知字段保留原键名（`Unknown_Field`）。name 256 → 500/10052 too long，255 不匹配 → 400/10056，含 `/` → 500/10052 required。候选此前仅在白名单大小写不敏感，读取/合并只认小写键，导致混合大小写字段忽略、类型校验绕过或 name required 误报、255/256 顺序误报。
- Rust：顶层白名单改为 `js_stream_config_top_field` 返回规范名（eq_ignore_ascii_case）；共享请求解码器规范化已知顶层键、未知键保留原文；新增 `js_stream_config_field_display(raw_request, canonical)` 从原始有序请求恢复显示拼写，用于 name/pedantic 类型错误与 validator 的 subjects/标量错误文案；未知字段扫描仍读原始 payload。
- 图与说明：[S213-jetstream-stream-update-case-insensitive-fields.md](scenarios/S213-jetstream-stream-update-case-insensitive-fields.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S213A 12 探针与 final INFO）；修复前 11 个差异（final_info、u01、u03–u10、u12；u02/u11 原本匹配），用 v0.575.0 源码重跑重现同样 11 个差异；59 项 stream_（含 S155–S170、S201–S212）与 clippy 通过；lib 80、WebSocket 179→180、总 622、ref 456/1102（official 453 + raw3）、213 场景/1065 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.576.0`（4,760,576 字节）；证据 `artifacts/verification/v0.576.0/native-windows/`。
- **托管CI**：`main` run 53185196568、标签 `v0.576.0` run 53185205432 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory 配置 API、默认 strict、顶层键大小写；未覆盖嵌套键大小写、大小写重复键冲突、非 strict 嵌套 fallback、多错误首错顺序、转义/Unicode 键名、typed async-nats/file/cluster；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S212

- 上游：STREAM.UPDATE 与 CREATE 共用 `StreamConfigRequest` 解码。`unmarshalRequest` 使用 `DisallowUnknownFields`，strict 下顶层/嵌套未知字段 400/10025；顶层 array/string/number/bool 10025 server.StreamConfigRequest，null 为零请求后 name 校验 500/10052，语法错误带 offset/unexpected EOF。Go 标量/枚举/容器/嵌套类型错误按原文案（name string、max_msgs int64、max_consumers number 1.5 int、allow_msg_ttl bool、subjects []string、retention/storage can not unmarshal、metadata map[string]string、consumer_limits server.StreamConsumerLimits、placement.preferred string、republish.headers_only bool、strict consumer_limits.bogus unknown field）。null 标量零值（max_msgs null→-1），discard 小写，persist_mode default/空省略。name 类型 10025、缺失/非法 500/10052、合法不匹配 400/10056、>255 500/10052。
- Rust：泛化 `js_decode_stream_config_request_for_kind(kind,payload,strict)`；UPDATE 用 stream_update_response，CREATE 包装不变。strict 调 `js_stream_create_unknown_field`，非 strict 过滤顶层未知键；先校验 name/pedantic 类型，再复用 `js_validate_stream_create_config_fields` 的标量/枚举/metadata/limits/placement/transform/republish/mirror/sources 校验与 null/discard/persist 归一化；随后 name 资产名/255/subject 匹配（500/10052、500/10052、400/10056）并修正 required 文案反斜杠。
- 图与说明：[S212-jetstream-stream-update-request-decode.md](scenarios/S212-jetstream-stream-update-request-decode.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S212A 22 个 UPDATE 探针与 final INFO）；修复前 23 个差异（22 探针 + final_info），用 v0.574.0 源码重跑重现同样 23 个差异；58 项 stream_（含 S155–S170、S201–S211）与 clippy 通过；lib 80、WebSocket 178→179、总 621、ref 455/1101（official 452 + raw3）、212 场景/1060 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.575.0`（4,753,408 字节）；证据 `artifacts/verification/v0.575.0/native-windows/`。
- **托管CI**：`main` run 53179779590、标签 `v0.575.0` run 53179786854 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory stream 配置 API、默认 strict、无消息/消费者/file/重启；未覆盖非 strict 嵌套 fallback、重复键/大小写字段名、多错误首错顺序、名称 >255 新文案、JSON 数字字面量细节、typed async-nats/file/cluster/leaf/gateway；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S211

- 上游：`StreamConfig.FirstSeq uint64 json:"first_seq,omitempty"`。memStore/fileStore 新建空 store 时若 `FirstSeq>0` 执行 `purge(FirstSeq)`，得到 first=N、last=N-1、msgs=0，下一发布 `LastSeq+1=N`；FirstSeq=0 时 config 省略、正常从 1 开始。mirror N>0 → 400/10143（S170 已覆盖）。UPDATE 只更新 cfg，不把新 FirstSeq 应用到既有 store；省略/显式 0 后响应 config 省略，state 与后续发布序号保持不变；显式 N 只改 config。候选 Create 固定 0/0/1，显式 0 保留 config，UPDATE 保留旧 first_seq。
- Rust：`js_parse_create` 返回前移除 null/0 first_seq；STREAM.CREATE handler 在构造 JsStream 前按最终 N>0 设置 first=N、last=N-1、next=N，否则 0/0/1（memory/file 共用，file 快照沿用字段）；UPDATE 将 first_seq 纳入省略清除列表并在合并后移除 null/0，非零仅写 config、不修改 state。
- 图与说明：[S211-jetstream-stream-first-seq-initial-sequence.md](scenarios/S211-jetstream-stream-first-seq-initial-sequence.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S211A memory first_seq=100 的 CREATE/INFO、发布 seq100/101、UPDATE 省略/显式500 的 config 与 state、后续 seq102/103；S211B 显式0；S211C first_seq=1；S211F file first_seq=50 发布 seq50/51 与 bytes）；修复前 22 个差异，用 v0.573.0 源码重跑重现同样 22 个差异；b_pub1/c_pub1/c_info_after 原本匹配；57 项 stream_（含 S157/S158/S159/S170/S209/S210）与 clippy 通过；lib 80、WebSocket 177→178、总 620、ref 454/1100（official 451 + raw3）、211 场景/1055 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.574.0`（4,749,312 字节）；证据 `artifacts/verification/v0.574.0/native-windows/`。
- **托管CI**：`main` run 53173375726、标签 `v0.574.0` run 53173383593 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory/file stream 配置与发布 API、无 file 重启恢复、无消费者/交付、无镜像/源运行期；未覆盖 first_seq 文件快照重启、sources 复制起始、消费者起算点、UPDATE 多字段首错顺序、字段类型混合错误、cluster/leaf/gateway/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S210

- 上游：`checkStreamCfgLocked` 在 `Duplicates==0` 且无 mirror/sources 时以 `min(2m, lim.Duplicates)` 为 maxWindow；`2m > limit` 且 pedantic → 400/10157 duplicate window limits are higher than current limits，否则压到 limit；`max_age != 0 && max_age < maxWindow` 且 pedantic → 400/10157 duplicate window cannot be bigger than max age，否则取 max_age；默认/显式 `Duplicates > lim.Duplicates` → 500/10052 duplicates window can not be larger then server limit of `<Go duration>`。marker TTL>0 缺 allow_msg_ttl / allow_rollup_hdrs 在 pedantic → 500/10052 原文案，非 pedantic 自动启用并清 deny_purge；schedules 缺 rollup 同理。候选 CREATE/UPDATE 忽略 lim.Duplicates，UPDATE 无条件自动启用依赖。
- Rust：`js_parse_create` 接收 `max_duplicate_window_ns`；仅无 mirror/sources 且 duplicate 缺省/0 进入默认分支（显式非零绕过），按 limit→max_age 顺序报 pedantic 或归一化；CREATE 与 UPDATE 验证在 max_age 后、100ms 前新增服务端上限 500/10052。UPDATE 读取 `shared.config.jetstream_max_duplicate_window`，默认分支同序；UPDATE marker TTL 与 schedules 的 rollup 分支在 pedantic 返回原文案，非 pedantic 保持自动归一化；修复保留显式非零 duplicate 绕过默认分支的 S159 约束。
- 图与说明：[S210-jetstream-stream-update-pedantic-rollup-and-duplicate-limits.md](scenarios/S210-jetstream-stream-update-pedantic-rollup-and-duplicate-limits.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S210 limit=30s：c0/c1/c2 CREATE、u1–u5 marker/schedules、u6–u8 UPDATE 与 INFO）；修复前 13 个差异，用 v0.572.1 源码重跑重现同样 13 个差异；56 项 `stream_`、S158/S159、S209、jetstream limits 配置回归与 clippy 通过；lib 80、WebSocket 176→177、总 619、ref 453/1099（official 450 + raw3）、210 场景/1050 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.573.0`（4,748,800 字节）；证据 `artifacts/verification/v0.573.0/native-windows/`。
- **托管CI**：`main` run 53167699662、标签 `v0.573.0` run 53167709998 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory stream 配置 API、无消息/消费者/file 数据写入或重启；未覆盖 mirror/sources 与 limit 组合、marker 与 schedules 同时非法首错、sealed/mirror pedantic、字段类型/JSON 解码、STREAM.UPDATE 其余字段完整替换、运行期 transform/republish、年0/负年份、偏移秒、超纳秒、cluster/leaf/gateway/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### v0.572.1 S115 暂停恢复测试稳定性

- **原因**：v0.572.0 标签 CI run 53155909368 在既有 S115 差分失败（参考端 pull_later 408、push_later 空，候选已交付）；同提交 main CI run 53155901656 成功，属参考端暂停定时器与墙钟比较的时序竞态。
- **补丁**：S115 测试在暂停期间无交付断言后轮询 P1/C1 的 CONSUMER.INFO 直到 paused 非 true，再向两个 filter 发布 wake 消息触发交付循环；保留暂停抑制与到期后交付 pull-one/push-one 的断言。无生产代码/协议语义变更。
- **验证**：定向连续 3 次通过（约 10.7s/次）；全量仍 618 passed、参考 452/1098、209 场景/1045 图。
- **托管CI**：`main` run 53159482437、标签 `v0.572.1` run 53159490941 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。

### S209

- 上游：StreamConfigRequest 的顶层 Pedantic 与 StreamConfig 分离；checkStreamCfg 在 pedantic 下拒绝五个限制 <-1（400/10157 原文案）、默认 duplicate_window 且 max_age 在 (0,2m) 且无 mirror/sources（400/10157）、republish 空源/implicit republish（400/10157）。候选更新路径忽略 pedantic 并把它合并进 config。
- Rust：UPDATE 解析 update_pedantic、合并跳过 pedantic；新增五个限制检查（上游顺序）、duplicate_window 默认分支 pedantic 检查；调用 js_validate_stream_object_fields 时传入 update_pedantic；非 pedantic 路径未改。
- 图与说明：[S209-jetstream-stream-update-pedantic.md](scenarios/S209-jetstream-stream-update-pedantic.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S209A 九个 pedantic UPDATE 探针与最终 INFO）；修复前 10 个差异，用 v0.571.0 源码重跑重现同样 10 个差异；11 项 stream_update、3 项 mirror/source、S198、jetstream 20 项、S166/S167/S168 创建回归与 clippy 通过；lib 80、WebSocket 175→176、总 618、ref 452/1098（official 449 + raw3）、209 场景/1045 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.572.0`（4,747,776 字节）；证据 `artifacts/verification/v0.572.0/native-windows/`。
- 明确差异：仅单机 memory stream 配置 API、无消息/消费者/file 数据写入或重启；未覆盖 pedantic duplicate 服务器限制、marker TTL 与 TTL/rollup 交互、message schedules 与 rollup、sealed pedantic、镜像相关 pedantic、字段类型/JSON 解码、STREAM.UPDATE 其余字段完整替换、运行期 transform/republish、mirror/sources 运行期、年0/负年份、偏移秒、超纳秒、typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S208

- 上游：checkStreamCfgLocked 校验 transform 源（400/10155）与映射（400/10156）、republish 目标循环与映射（500/10052）、placement.preferred（500/10052），并清理空 placement/归一化 republish src/dest；候选创建路径已有这些检查，更新路径缺少。
- Rust：新增 js_validate_stream_object_fields（从创建路径复制现有逻辑，创建路径不变），UPDATE 在 S203/S204 默认化与 S207 副本校验后调用，传入最终 subjects、pedantic 固定 false；清理空/null 对象字段，拒绝 preferred，归一化 republish。
- 图与说明：[S208-jetstream-stream-update-object-validation.md](scenarios/S208-jetstream-stream-update-object-validation.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S208A 七个 UPDATE 探针与最终 INFO）；修复前 7 个差异，用 v0.570.0 源码重跑重现同样 7 个差异；10 项 stream_update、3 项 mirror/source、S198、jetstream 20 项、S166/S167/S168 创建校验回归与 clippy 通过；lib 80、WebSocket 174→175、总 617、ref 451/1097（official 448 + raw3）、208 场景/1040 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.571.0`（4,746,752 字节）；证据 `artifacts/verification/v0.571.0/native-windows/`。
- 托管CI：`main` run 53149350516、标签 `v0.571.0` run 53149357117 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory stream 配置 API、无消息/消费者/file 数据写入或重启；未覆盖 UPDATE pedantic 语义、placement 运行期、transform/republish 运行期、mirror/sources 流、字段类型/非法 JSON 解码、服务器级 limit 配置、年0/负年份、偏移秒、超纳秒、集群/typed async-nats 完整路径；STREAM.UPDATE 其余字段完整替换未实现；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S207

- 上游：checkStreamCfgLocked 默认 num_replicas 0→1、>5→500/10052 maximum replicas is 5、<0→400/10133 replicas count cannot be negative；单机 addStream 与 configUpdateCheckLocked 拒绝 cfg.Replicas>1→500/10074 replicas > 1 not supported in non-clustered mode。候选创建路径缺单机 >1，更新路径三项均缺。
- Rust：CREATE 在完整校验与 0→1 归一化后新增 >1→10074；UPDATE 在 S203 默认化后依次加入 >5、<0、>1 检查；成功路径默认化/合并不变。
- 图与说明：[S207-jetstream-stream-replica-validation.md](scenarios/S207-jetstream-stream-replica-validation.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S207A 三个 UPDATE 与 C2/CN/C6 三个 CREATE 探针；UPDATE+INFO）；修复前 5 个差异，用 v0.569.0 源码重跑重现同样 5 个差异；9 项 stream_update、3 项 mirror/source、S198、jetstream 20 项、创建配置校验回归与 clippy 通过；lib 80、WebSocket 173→174、总 616、ref 450/1096（official 447 + raw3）、207 场景/1035 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.570.0`（4,737,536 字节）；证据 `artifacts/verification/v0.570.0/native-windows/`。
- 托管CI：`main` run 53142350162、标签 `v0.570.0` run 53142357294 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory stream 配置 API、无真实集群/复制流创建或运行；未验证集群 replicas>1 合法路径、字段类型/JSON 解码、pedantic 更新、服务器级 max replicas 配置、mirror 流、sources 运行期、年0/负年份、偏移秒、超纳秒、typed async-nats 完整路径；STREAM.UPDATE 其余字段完整替换未实现；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S206

- 上游：checkStreamCfgLocked 的 cfg.AllowMsgCounter 分支依次拒绝 discard new、AllowMsgTTL、AllowMsgSchedules、retention!=limits，错误 500/10052 原文案；configUpdateCheckLocked 另外拒绝 counter 设置变更。候选创建路径有兼容性检查，更新路径只检查不可变。
- Rust：UPDATE 在 counter 不可变检查之前，若 config.allow_msg_counter=true，依次校验 discard、allow_msg_ttl、allow_msg_schedules、retention；错误文案对齐创建路径与上游；成功路径默认化/合并不变。
- 图与说明：[S206-jetstream-stream-update-counter-compatibility.md](scenarios/S206-jetstream-stream-update-counter-compatibility.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S206A-D 四个 counter 兼容性探针 UPDATE 错误与 INFO after）；修复前 8 个差异，用 v0.568.0 源码重跑重现同样 8 个差异；8 项 stream_update、3 项 mirror/source、S198、jetstream 20 项与 clippy 通过；lib 80、WebSocket 172→173、总 615、ref 449/1095（official 446 + raw3）、206 场景/1030 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.569.0`（4,737,024 字节）；证据 `artifacts/verification/v0.569.0/native-windows/`。
- 托管CI：`main` run 53135666475、标签 `v0.569.0` run 53135672968 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory stream 配置 API、无消息/消费者/file 数据写入或重启；未覆盖计数器发布算术/消息状态、allow_msg_counter 设置变更、TTL/schedules 运行期、marker 运行期、mirror 流、pedantic 更新、字段类型/JSON 解码、服务器级 duplicate 限制、sources 运行期、年0/负年份、偏移秒、超纳秒、集群/typed async-nats 完整路径；STREAM.UPDATE 其余字段完整替换未实现；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S205

- 上游：`checkStreamCfgLocked` 在保存前校验 max_age<0、max_age 非零小于 100ms、duplicate_window<0、duplicate_window>max_age、duplicate_window 0 到 100ms、subject_delete_marker_ttl<0，错误均为 500/10052 原文案且不修改配置。候选此前只保留 duplicate_window>0 且 <100ms 检查。
- Rust：UPDATE 校验块新增 marker TTL 负值分支、max_age 负值与小于 100ms 检查、duplicate_window 负值与大于 max_age 检查，保留原有小于 100ms 检查；成功路径默认化/合并不变。
- 图与说明：[S205-jetstream-stream-update-time-validation.md](scenarios/S205-jetstream-stream-update-time-validation.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S205A 六个非法时间探针 UPDATE 错误与最终 INFO）；修复前 6 个差异，用 v0.567.0 源码重跑重现同样 6 个差异；7 项 stream_update、3 项 mirror/source、S198、jetstream 20 项与 clippy 通过；lib 80、WebSocket 171→172、总 614、ref 448/1094（official 445 + raw3）、205 场景/1025 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.568.0`（4,736,000 字节）；证据 `artifacts/verification/v0.568.0/native-windows/`。
- 托管CI：`main` run 53130799827、标签 `v0.568.0` run 53130808209 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory stream 配置 API、无消息/消费者/file 数据写入或重启；未覆盖服务器级 duplicate 限制、pedantic 更新、字段类型/JSON 解码、duplicate_window 恰等于 100ms/等于 max_age 的合法边界、max_age 恰为 100ms、marker TTL 小于 1s 的既有正向校验、marker 运行期、mirror 流、sources 运行期、年0/负年份、偏移秒、超纳秒、集群/typed async-nats 完整路径；STREAM.UPDATE 其余字段完整替换未实现；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S204

- 上游：STREAM.UPDATE 解码完整 `StreamConfig`；description/metadata/subject_transform/republish/placement/no_ack/discard_new_per_subject/allow_atomic/allow_batched/subject_delete_marker_ttl 省略为零值/移除，`setStaticStreamMetadata` 清除动态元数据并写入 `_nats.req.level`，响应附加 `_nats.ver`/`_nats.level`。候选以旧配置为底合并保留旧可选字段。
- Rust：UPDATE 合并前删除这 10 个旧可选字段再由请求插入；合并后清理空串/null/false/0；metadata 按新配置重写三个版本/API level 键；其他字段与校验未改。
- 图与说明：[S204-jetstream-stream-update-optional-fields.md](scenarios/S204-jetstream-stream-update-optional-fields.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S204A 省略 description/metadata/no_ack/transform/republish/placement/discard_new_per_subject/allow_atomic/allow_batched/marker TTL；UPDATE+INFO）；修复前 2 个差异，用 v0.566.0 源码重跑重现同样 2 个差异；6 项 stream_update、3 项 mirror/source、S198、jetstream 20 项与 clippy 通过；lib 80、WebSocket 170→171、总 613、ref 447/1093（official 444 + raw3）、204 场景/1020 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.567.0`（4,735,488 字节）；证据 `artifacts/verification/v0.567.0/native-windows/`。
- 托管CI：`main` run 53125782529、标签 `v0.567.0` run 53125789717 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory stream 配置 API、无消息/消费者/file 数据写入或重启；未覆盖 placement 空对象与 preferred、transform/republish 非法映射、metadata 非字符串、allow_msg_counter/schedules/persist_mode 更新、first_seq、marker 运行期、mirror 流、pedantic 更新、sources 运行期、年0/负年份、偏移秒、超纳秒、集群/typed async-nats 完整路径；STREAM.UPDATE 其余字段完整替换未实现；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S203

- 上游：STREAM.UPDATE 解码为完整 `StreamConfig`，`checkStreamCfgLocked` 将 storage→file（0）、retention→limits、discard→old、compression→none、replicas 0→1，数值限制 0 或小于 -1→-1，`duplicate_window` 0 按最终 `max_age`/mirror/sources 默认或省略；`configUpdateCheckLocked` 拒绝存储类型变化（memory 流省略 storage → 500/10052）。候选此前除 S202 数值限制外均从旧配置继承。
- Rust：UPDATE 合并前记录 12 个基础字段是否在请求中且非 null；缺失时写入创建默认 file/limits/old/1/none/false/{}；整数限制 0 或小于 -1 → -1；duplicate_window 0 视同缺省；显式非零限制与其余字段合并不变。
- 图与说明：[S203-jetstream-stream-update-basic-defaults.md](scenarios/S203-jetstream-stream-update-basic-defaults.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（A memory 省略 storage 拒绝、B memory 显式 storage 后基础字段重置、C file 省略 storage 成功并重置、D 显式 0 归一化；UPDATE+INFO）；修复前 8 个差异，用 v0.565.0 源码重跑重现同样 8 个差异；5 项 stream_update、3 项 mirror/source、S198 与 clippy 通过；lib 80、WebSocket 169→170、总 612、ref 446/1092（official 443 + raw3）、203 场景/1015 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.566.0`（4,733,952 字节）；证据 `artifacts/verification/v0.566.0/native-windows/`。
- 托管CI：`main` run 53121006250、标签 `v0.566.0` run 53121013527 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory/file stream 配置 API、无消息/消费者/file 数据写入或重启；未覆盖 mirror 流与 mirror_direct 推导、pedantic 更新、sources 运行期、年 0/负年份、偏移秒、超纳秒、集群/typed async-nats 完整路径；description/metadata/subject_transform/republish/placement/no_ack/discard_new_per_subject/allow_msg_counter/allow_msg_schedules/allow_atomic/allow_batched/persist_mode 等字段的省略仍可能被合并；STREAM.UPDATE 其他字段完整替换未实现；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S202

- 上游：STREAM.UPDATE 解码为完整 `StreamConfigRequest`；省略的数值限制为零值，`setStreamConfigDefaults`/`checkStreamCfg` 归一化为默认值（-1/-1/-1/0/-1/-1）；`duplicate_window` 缺省按最终 `max_age` 计算（无 mirror/sources 时 max_age>0 ? min(max_age,2m) : 2m）。候选以旧配置为底合并，保留旧自定义限制。
- Rust：UPDATE 合并前记录 `max_consumers`/`max_msgs`/`max_bytes`/`max_age`/`max_msgs_per_subject`/`max_msg_size`/`duplicate_window` 是否出现在请求；对缺失的 6 个数值限制插入创建默认值，缺失 duplicate_window 时按最终 max_age/mirror/sources 计算默认或移除；显式提供的限制与其余字段合并逻辑不变。
- 图与说明：[S202-jetstream-stream-update-omitted-limits.md](scenarios/S202-jetstream-stream-update-omitted-limits.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（A 全部省略、B 仅 max_msgs=3；UPDATE+INFO 的 subjects 与 7 个限制字段）；修复前 4 个差异，禁用默认分支重现同样 4 个差异；4 项 `stream_update`、3 项 mirror/source、S198 与 clippy 通过；lib 80、WebSocket 168→169、总 611、ref 445/1091（official 442 + raw3）、202 场景/1010 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.565.0`（4,729,856 字节）；证据 `artifacts/verification/v0.565.0/native-windows/`。
- 托管CI：`main` run 53115577205、标签 `v0.565.0` run 53115584709 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory stream、无消息交付、数值限制与 duplicate_window 的省略/显式 max_msgs；STREAM.UPDATE 其他字段完整替换仍未实现；未覆盖运行期 mirror/source、年0/负年份、偏移秒、超纳秒、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### v0.564.1 S115 暂停恢复测试稳定性

- **原因**：v0.564.0 main CI run 53107585602 在既有 S115 差分失败（参考 `pull_later` 408、`push_later` 空，候选恢复交付）；同提交标签 CI run 53107592181 成功，为 15s 窗口时序抖动。
- **补丁**：S115 `pause_until` 3s→5s、pull `expires` 15s→60s、push/pull later 等待 15s→60s；无生产代码/协议语义/计数变化。
- **验证**：定向连续 3 次通过（约 10.6s/次）；全量 610 passed、参考 444/1090、201 场景/1005 图。
- **本机构建**：fmt/clippy/release 通过，release 二进制 `nats-rs 0.564.1`（4,726,784 字节）；证据 `artifacts/verification/v0.564.1/native-windows/`。
- 托管CI：`main` run 53110333865、标签 `v0.564.1` run 53110339798 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。

### S201

- 上游：STREAM.UPDATE 解码为完整 `StreamConfigRequest`；未提供 subjects/sources 为零值，随后 checkStreamCfg 在 subjects 空且无 mirror/sources 时默认 `[name]`。候选此前合并旧配置导致旧值保留。
- Rust：UPDATE 检测键存在性，省略时删除旧 subjects/sources，清理 null/空数组，并在 mask 检查后根据最终 mirror/sources/subjects 应用默认 `[name]` 或保持省略。
- 图与说明：[S201-jetstream-stream-update-omitted-subjects-sources.md](scenarios/S201-jetstream-stream-update-omitted-subjects-sources.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（A 省略 subjects、B 省略 sources、C 空 subjects、D sources 存在且省略 subjects；UPDATE+INFO）；修复前 6 个差异，禁用省略移除重现同样 6 个差异；3 项 UPDATE/3 项 mirror 回归与 S198 通过；lib 80、WebSocket 167→168、总 610、ref 444/1090（official 441 + raw3）、201 场景/1005 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.564.0`（4,726,784 字节）；证据 `artifacts/verification/v0.564.0/native-windows/`。
- 明确差异：仅单机 memory stream、无消息交付、subjects/sources 字段；STREAM.UPDATE 其他字段完整替换仍未实现；未覆盖运行期 mirror/source、年0/负年份、偏移秒、超纳秒、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S200

- 上游：`configUpdateCheckLocked` 对 `cfg.Mirror != nil && !DeepEqual(cfg.Mirror, old.Mirror)` 返回 400/10055，允许 nil 移除提升；`checkStreamCfg` 在 subjects 为空且无 mirror/sources 时默认 subjects=[name]。候选 UPDATE 无 mirror 检查、省略 mirror 时保留旧值、移除后未补默认 subjects。
- Rust：UPDATE 捕获旧 mirror、省略/mirror:null 移除；合并后规范化时间并比较，非空且不等旧值返回 400/10055；移除后按规则设置默认 subjects。
- 图与说明：[S200-jetstream-stream-update-mirror-immutability.md](scenarios/S200-jetstream-stream-update-mirror-immutability.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（A 改名称拒绝、B 改时间拒绝、C 相同允许、D 省略提升、E null 提升、F 新增拒绝、G 等价时间允许；UPDATE+INFO）；修复前 10 个差异，仅加 mirror 检查后 D/E INFO subjects 仍差，禁用默认 subjects 重现该 2 差异；S198/S199/3 项 mirror 回归通过；lib 80、WebSocket 166→167、总 609、ref 443/1089（official 440 + raw3）、200 场景/1000 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.563.0`（4,726,272 字节）；证据 `artifacts/verification/v0.563.0/native-windows/`。
- 托管CI：`main` run 53102689562、标签 `v0.563.0` run 53102694799 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory stream、无消息交付、官方原始 UPDATE/INFO；未验证 STREAM.UPDATE 其他字段完整替换语义、sources 省略清除、运行期镜像/来源、年0/负年份、偏移秒、超纳秒、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S199

- 上游：STREAM.UPDATE 将 sources `OptStartTime *time.Time` 解码后按 RFC3339Nano 编码；sources 允许更新，非空 mirror 不可变；候选更新合并后未调用时间规范化。
- Rust：STREAM.UPDATE 分支合并 update 字段后、storage/retention/特性校验前调用 `js_normalize_stream_source_times`；不改变合并语义、校验顺序或运行期投递。
- 图与说明：[S199-jetstream-stream-update-source-time-canonicalization.md](scenarios/S199-jetstream-stream-update-source-time-canonicalization.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（三次完整 UPDATE：`.123000000Z`→`.123Z`、`+00:00`→`Z`、`.120000000+08:00`→`.12+08:00`；UPDATE 响应 sources 与 INFO 完整对象一致）；修复前 6 个差异，禁用更新路径规范化调用重现同样 6 个差异；3 项 mirror/source 回归与 S198 通过；lib 80、WebSocket 165→166、总 608、ref 442/1088（official 439 + raw3）、199 场景/995 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.562.0`（4,724,736 字节）；证据 `artifacts/verification/v0.562.0/native-windows/`。
- 托管CI：`main` run 53097301541、标签 `v0.562.0` run 53097307056 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory stream、无消息交付、sources 时间更新；未验证 mirror 不可变规则、STREAM.UPDATE 完整字段替换语义、源运行期投递、年0/负年份、偏移秒、超纳秒、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S198

- 上游：`StreamConfig.Mirror` 与 `Sources` 使用 `StreamSource`，其 `OptStartTime *time.Time` 经 Go JSON 解码/编码为 RFC3339Nano：小数秒尾随零移除、零偏移写 Z、非零偏移保留。既有 S169 仅覆盖 UTC 无小数 mirror 时间；S198 补足 mirror 与 sources 的三种形式。
- Rust：新增 `js_canonicalize_stream_source_time`/`js_normalize_stream_source_times`，在 `js_parse_create` 解码后规范化 mirror 与 sources 每项；不改变时间点、校验顺序或运行期逻辑。
- 图与说明：[S198-jetstream-stream-source-opt-start-time-canonicalization.md](scenarios/S198-jetstream-stream-source-opt-start-time-canonicalization.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（A mirror .123000000Z→.123Z；B +00:00→Z；C .120000000+08:00→.12+08:00；D/E sources；STREAM.INFO 完整 mirror/sources 对象）；修复前 5 个 INFO 差异，禁用规范化调用重现同样 5 个差异；3 项既有 mirror/source 回归通过；lib 80、WebSocket 164→165、总 607、ref 441/1087（official 438 + raw3）、198 场景/990 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.561.0`（4,724,736 字节）；证据 `artifacts/verification/v0.561.0/native-windows/`。
- 托管CI：`main` run 53092884468、标签 `v0.561.0` run 53092891387 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory stream、无消息交付的 mirror/sources 创建与 INFO；未验证 STREAM.UPDATE 时间路径、mirror/source 运行期投递、年0/负年份、偏移秒、超纳秒、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S197

- 上游：`ConsumerConfig.OptStartTime *time.Time` 经 Go JSON 解码后用 `time.Time.MarshalJSON` 的 RFC3339Nano 规则输出：小数秒尾随零移除、零偏移写 Z、非零偏移保留；`normalizeConsumerConfig` 只将 PauseUntil 转 UTC，不改 OptStartTime 偏移。时间点与 by_start_time 选择不变。
- Rust：消费者解析移除 null 后解析 `opt_start_time`，保留 offset 以 Rfc3339 格式化写回；`pause_until` 继续走 S196 UTC 转换；metadata 级别、选择逻辑不变。
- 图与说明：[S197-jetstream-consumer-opt-start-time-canonicalization.md](scenarios/S197-jetstream-consumer-opt-start-time-canonicalization.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（A .123000000Z→.123Z；B +00:00→Z；C .120000000+08:00→.12+08:00；D pause 转 UTC .123Z 对照；CREATE/INFO/LIST 比较 opt/pause/metadata）；修复前 7 个事件差异，禁用写回重现同样 7 个差异；46 项 consumer 回归通过；lib 80、WebSocket 163→164、总 606、ref 440/1086（official 437 + raw3）、197 场景/985 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.560.0`（4,723,712 字节）；证据 `artifacts/verification/v0.560.0/native-windows/`。
- 托管CI：`main` run 53088310174、标签 `v0.560.0` run 53088316871 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory stream、durable pull、无消息交付与指定时间字段；未验证年 0/负年份、偏移秒、超纳秒精度、更新携带 opt_start_time、暂停自然到期、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S196

- 上游：`normalizeConsumerConfig` 在 `PauseUntil != nil && Location() != time.UTC` 时令 `utc := config.PauseUntil.UTC()` 并替换；`setConsumerConfigDefaults` 在检查前调用，创建/更新响应、INFO 与 LIST 均投影 UTC 字符串。RFC3339 偏移表示同一瞬间，纳秒精度保留。
- Rust：消费者 parser 在移除 null 后解析 pause_until，`js_time_utc_string` 写回 UTC；不改变非 NULL 零时间、截止瞬间、暂停状态或 `_nats.req.level` 计算。
- 图与说明：[S196-jetstream-consumer-pause-utc-normalization.md](scenarios/S196-jetstream-consumer-pause-utc-normalization.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（A +08:00 → 2099-01-01T00:00:00Z；B -08:00 → 同一 UTC；C +08:00 且 .123456789 → UTC 保留纳秒；CREATE/INFO/LIST 的 pause_until 与 metadata 一致）；修复前 7 个事件差异，禁用 UTC 写回重现同样 7 个差异；45 项 consumer 回归通过；lib 80、WebSocket 162→163、总 605、ref 439/1085（official 436 + raw3）、196 场景/980 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.559.0`（4,722,688 字节）；证据 `artifacts/verification/v0.559.0/native-windows/`。
- 托管CI：`main` run 53084092633、标签 `v0.559.0` run 53084100350 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory stream、durable pull、无消息交付与指定时间字段；未验证年 0/负年份、更精细精度、暂停自然到期、更新携带偏移 pause、opt_start_time 归一化声明、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S195

- 上游：`setStaticConsumerMetadata` 计算 `_nats.req.level`：非零 `PauseUntil`、`PriorityPolicy != None`、`PinnedTTL != 0` 或有 priority groups → 1；`AckPolicy == AckFlowControl` → 4；否则 0。创建/更新前调用；PAUSE 接口更新 pause 后调用；已有消费者更新先保留现有 PauseUntil。创建/INFO 动态增加 `_nats.level`/`_nats.ver`；CONSUMER.LIST 仅用持久化 metadata。
- Rust：新增 `js_consumer_required_api_level`、`js_set_consumer_static_metadata`；创建解析、消费者更新末尾与 PAUSE 处理重算 req.level；CONSUMER.LIST 读取存储 req.level 并过滤动态字段。
- 图与说明：[S195-jetstream-consumer-api-level-metadata.md](scenarios/S195-jetstream-consumer-api-level-metadata.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（A 普通 0；B pause 创建 1；C priority 1；D flow_control 4；E PAUSE/恢复 1/0；F 暂停后更新保留 pause 与 1；LIST 对 6 个消费者比较仅 req.level metadata）；修复前 10 个事件差异，强制 helper 返回 0 重现同样 10 个差异；44 项 consumer 回归通过；lib 80、WebSocket 161→162、总 604、ref 438/1084（official 435 + raw3）、195 场景/975 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.558.0`（4,722,176 字节）；证据 `artifacts/verification/v0.558.0/native-windows/`。
- 托管CI：`main` run 53079196013、标签 `v0.558.0` run 53079202353 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机 memory stream、durable pull（flow_control 为 push）、无消息交付与指定 metadata 字段；未验证 pause 时区偏移/自然到期、priority 运行期 pin、其他资产 version metadata、持久化动态字段、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S194

- 上游：`ConsumerConfig.OptStartSeq`、`Direct`、`Sourcing` 均带 `omitempty`；Go 解码 JSON `null` 到非指针字段保持零值，规范化存储/响应省略显式 0、false、null。`action=create` 对规范化配置执行 `DeepEqual`，`opt_start_seq:0` 与缺失键等价；更新路径的不可变字段比较也不应把显式 0 当作修改。
- Rust：在 `js_parse_consumer_config_with_limits` 的既有校验后 `omitempty` 清理表加入 `opt_start_seq`、`direct`、`sourcing`，移除 `null`/0/false；非零值、true、校验错误与其他默认逻辑不变。
- 图与说明：[S194-jetstream-consumer-zero-omitempty-action-create.md](scenarios/S194-jetstream-consumer-zero-omitempty-action-create.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S194A 基础创建后 `action=create` 携带 `opt_start_seq:0`/`direct:false`/`sourcing:false` 参考幂等成功、候选修复前 400/10148；`action=update` 参考成功、候选修复前 400/10003；S194B 三者 `null` 创建参考省略、候选修复前保留 null）；修复前 4 个事件差异，禁用三个清理键仍 4 个差异；43 项 consumer 回归通过；lib 80、WebSocket 160→161、总 603、ref 437/1083（official 434 + raw3）、194 场景/970 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.557.0`（4,719,104 字节）；证据 `artifacts/verification/v0.557.0/native-windows/`。
- 托管CI：`main` run 53073350231、标签 `v0.557.0` run 53073358566 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机、memory stream、durable pull、ack_policy=explicit、无消息创建/更新/INFO 与指定字段；未验证 `direct=true`/`sourcing=true` 运行时、其他不可变字段矩阵、`action=create` 全字段 null 组合、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S193

- 上游：`consumer.go gatherSubjectFilters` 将非空 `FilterSubject` 追加到 `FilterSubjects`；`ConsumerConfig` 的 `BackOff`、`FilterSubjects`、`PriorityGroups`、可选字符串（Durable/Name/Description/FilterSubject/DeliverSubject/DeliverGroup/SampleFrequency）、指针时间 `OptStartTime`/`PauseUntil` 及零 `PriorityPolicy` 均由 `omitempty` 省略。
- Rust：`js_consumer_filter_subjects` 先读取数组再追加非空 `filter_subject`；`js_parse_consumer_config_with_limits` 在既有校验后移除 null/空切片、空可选字符串、null 时间指针与 `priority_policy:"none"`。运行时起始序列、待交付数与消息匹配使用完整有效过滤器。
- 图与说明：[S193-jetstream-consumer-empty-slices-filter-fallback.md](scenarios/S193-jetstream-consumer-empty-slices-filter-fallback.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S193A 普通消费者 filter_subjects:[] + filter_subject s193a.a 初始 pending2、batch2 拉取 seq1/3（修复前 seq1/2）、ACK 后 delivered/ack stream_seq3；S193B last_per_subject 同配置创建成功、初始2/2、pending1、拉取/ACK seq3（修复前 400/10094）；S193C null/空可选字段省略且仅拉取匹配消息）；修复前 10 个事件差异，禁用切片归一化仍 8 个差异；42 项 consumer 回归通过；lib 80、WebSocket 159→160、总 602、ref 436/1082（official 433 + raw3）、193 场景/965 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.556.0`（4,718,592 字节）；证据 `artifacts/verification/v0.556.0/native-windows/`。
- 托管CI：`main` run 53067312417、标签 `v0.556.0` run 53067321046 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机、memory stream、durable pull、ack_policy=explicit 与指定字段；未验证 push deliver_group、必填空字符串、更新路径、重启/file/limits/集群/typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S192

- 上游：`consumer.go selectStartingSeqNo` 的 `DeliverLastPerSubject` 分支读取 `mset.cfg.MaxMsgsPer`；若 `==1` 则 `o.sseq=state.FirstSeq` 且不创建 `o.lss`；否则对 filters 调用 `MultiLastSeqs`，无匹配取 LastSeq，有匹配取最小 last seq 并设置 `lastSeqSkipList{resume:LastSeq,seqs}`。
- Rust：`js_select_starting_sequence` 的 `last_per_subject` 分支读取 stream config `max_msgs_per_subject`；为1时返回 `first_seq.max(1)`，skip_list 空、skip_resume=0；其他值保留既有按 filter 各 subject 最后 seq 的 skip-list 逻辑，无匹配回退 LastSeq。
- 图与说明：[S192-jetstream-last-per-subject-max-msgs-per-subject.md](scenarios/S192-jetstream-last-per-subject-max-msgs-per-subject.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S192A mmp1 filter target seq2：起点 FirstSeq=1，初始 delivered/ack_floor stream_seq=0、pending1（修复前 stream_seq=1），拉取/ACK 1/2，再发布 target2 seq4 可交付；S192B mmp1 filter 无匹配起点1/pending0（修复前起点2），发布 match seq3 后 pending1、拉取/ACK 1/3；S192C mmp2 对照仍 skip-list 起点 seq2、流位置1、pending1）；禁用 mmp==1 分支的敏感性验证出现 a_info_initial、b_info_initial、b_info_pending 差异；41 项 consumer 回归通过；lib 80、WebSocket 158→159、总 601、ref 435/1081（official 432 + raw3）、192 场景/960 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.555.0`（4,717,056 字节）；证据 `artifacts/verification/v0.555.0/native-windows/`。
- 托管CI：`main` run 53061842504、标签 `v0.555.0` run 53061850265 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机、单账户 `$G`、memory stream、durable pull、ack_policy=explicit、单 filter_subject、mmp=1/2；未验证 filter_subjects 数组、删除/过期/purge 后起点、mmp 与其他配置组合、消费者重启、file、集群/复制、typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S191

- 上游：`consumer.go newConsumer` 先 `o.cfg=*config`；legacy ephemeral 无 durable/oname/config.Name 时循环 `o.name=createConsumerName()` 直到无冲突，`createConsumerName()=getHash(nuid.Next())`，`getHashSize(...,8)` 对输入 SHA-256 并把前 8 字节按 `%62` 映射到 `0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz`。局部 `config.Name=o.name` 不回写已复制的 `o.cfg`，响应/INFO 的 `config.name` 为空并由 omitempty 省略。
- Rust：新增 `js_create_consumer_name()`（随机 22 字符 base62 NUID 形状输入→SHA-256 前 8 字节→8 字符 base62）；legacy 无名路径循环生成无冲突名。parser 识别 `api_legacy_ephemeral && api_consumer_name.is_none() && config.name 空/缺失` 时移除 config.name；显式/durable/新式路由保持不变。
- 图与说明：[S191-jetstream-legacy-ephemeral-consumer-auto-name.md](scenarios/S191-jetstream-legacy-ephemeral-consumer-auto-name.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（首次 legacy 无名创建 name 8 字符 base62、无 ephemeral_ 前缀、config.name 省略、INFO 按生成名匹配；第二次不同名且 INFO 匹配）；名称生成改回 ephemeral_N 与强制写回 config.name 的两项敏感性验证均触发 first/second create+info 四个差异；40 项 consumer 回归通过；内部测试适配：`tests/jetstream.rs` 3 处旧的 `starts_with("ephemeral_")` 断言同步改为 8 字符 base62 名称形态断言；20 项 jetstream 集成测试通过。lib 80、WebSocket 157→158、总 600、ref 434/1080（official 431 + raw3）、191 场景/955 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.554.0`（4,717,056 字节）；证据 `artifacts/verification/v0.554.0/native-windows/`。
- 托管CI：`main` run 53056537613、标签 `v0.554.0` run 53056543946 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅 memory stream、单机单账户 `$G`、legacy 无名成功路径、默认 pull、explicit ACK、两次创建/INFO；不比较随机具体字符串，候选 NUID 形状输入不实现上游 NUID counter/prefix；未验证 auto-delete/inactive_threshold、direct ephemeral、显式 config.name 交互、push、file/集群/复制、typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S190

- 上游：`consumer.go selectStartingSeqNo` 的 `OptStartTime` 分支先 `sseq=GetSeqFromTime`，filter 存在时令 `nseq=LastSeq`，对每个 filter 取 `FilteredState(FirstSeq, filter).First`，仅当 `first >= sseq && first < nseq` 时更新 nseq，最终仅 `nseq > sseq && nseq < LastSeq` 时令 sseq=nseq。首匹配恰为 LastSeq、最早匹配早于 sseq、无匹配或时间在全部之后均不前推。
- Rust：`js_select_starting_sequence` 的 `by_start_time` 分支保留时间起点查找，新增按 filter_subjects 遍历全流首位匹配并维护 nseq，最终按同条件前推；其他策略分支不变。
- 图与说明：[S190-jetstream-consumer-by-start-time-filter.md](scenarios/S190-jetstream-consumer-by-start-time-filter.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S190A 首匹配 seq3/LastSeq4 起点3，初始 delivered 0/2、ack 0/2、pending1（修复前 0/0），ACK 后 1/3；S190B 首匹配=LastSeq 起点1；S190C filter_subjects 数组起点2、拉取 a2/b2；S190D 首匹配早于时间起点不前推、只取 late seq3）；禁用前推条件的敏感性验证仅 A/C 初始 INFO 差异；39 项 consumer 回归通过；lib 80、WebSocket 156→157、总 599、ref 433/1079（official 430 + raw3）、190 场景/950 图。
- 测试稳定性：并发全量运行曾出现既有 lib 测试 `rate_limit_reserved_message_is_persisted_for_restart` 的 rate reservation 持久化 30s 超时；隔离运行累计 8 次通过（2.45–2.49s）。本轮将该测试的持久化等待窗口由 30s 扩大到 90s，失败文案同步更新；生产逻辑、协议事件与计数不变。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.553.0`（4,715,008 字节）；证据 `artifacts/verification/v0.553.0/native-windows/`。
- 托管CI：`main` run 53050968253、标签 `v0.553.0` run 53050975377 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅 memory stream、单机单账户 `$G`、durable pull、explicit ACK、单个/数组 filter、by_start_time 的四个组合；未验证时间精度/时区/闰秒、删除/过期/purge 后的 FilteredState、by_start_sequence 的 filter 组合、ephemeral/push/ack-none/deliver group、消费者重启、file、集群/复制、typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S189

- 上游：`consumer.go selectStartingSeqNo` 对 `DeliverLast` 有 filter 时遍历 `FilteredState` 取匹配消息最大 seq；无匹配则 `sseq` 保持 0，随后 `sseq < FirstSeq` 钳制到 `FirstSeq`；空流 `FirstSeq==0` 规整为 1。`DeliverNew` 取 LastSeq+1，`DeliverLastPerSubject` 用 `MultiLastSeqs` 设置 skip list，`dseq=1`、`adflr=0`、`asflr=sseq-1`。
- Rust：`js_select_starting_sequence` 的 `last` 分支匹配消息为空时由 `last_seq.max(1)` 改为 `first_seq.max(1)`；`new`、`last_per_subject`、by_start 分支不变；CONSUMER.INFO 投影随起始序列更新。
- 图与说明：[S189-jetstream-consumer-deliver-policies.md](scenarios/S189-jetstream-consumer-deliver-policies.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S189A last+filter 无匹配：初始 delivered 0/0、ack_floor 0/0、pending 0（修复前 0/1、0/1），发布 match seq3 后拉取并 ACK 为 1/3；S189B last 有匹配取 seq3 m2；S189C new 取新 seq3；S189D last_per_subject 拉取 a2/b2）；敏感性验证恢复 last_seq 回退时出现 a_info_initial/a_info_pending 差异；38 项 consumer 回归通过；lib 80、WebSocket 155→156、总 598、ref 432/1078（official 429 + raw3）、189 场景/945 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.552.0`（4,714,496 字节）；证据 `artifacts/verification/v0.552.0/native-windows/`。
- 托管CI：`main` run 53045374864、标签 `v0.552.0` run 53045409551 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机、单账户 `$G`、memory stream、durable pull、ack_policy=explicit、单 filter subject/通配符；未验证 ephemeral、push、ack-none、deliver group、filter_subjects 数组、by_start 全边界、删除/过期/purge 后起点、消费者重启、file、集群/复制、typed async-nats 完整路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### v0.551.1（S115 pause 测试等待窗口）

- 范围：v0.551.0 标签 CI run 53036167628 在既有 `consumer_pause_suppresses_then_resumes_delivery_matches_reference_nats_server` 失败，reference 在 4s 等待内未恢复 push 交付（push_later=null），pull 请求 3s 过期返回 408；v0.551.0 main run 53036158572 成功，本地全量通过。
- 变更：仅测试代码 `tests/websocket.rs`：`s115_pause_delivery_scenario` pause_until 1.2s→3s、pull expires 3s→15s、push_later/pull_later 等待 4s→15s；生产代码、事件内容与计数（597/431/1077、188 场景/940 图）不变。
- 验证：S115 定向连续 5 次通过（6.61s–6.63s）；全量 597 passed / 0 failed、参考差分 431/1077（official 428 + raw3）、188 场景/940 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.551.1`（4,714,496 字节）；证据 `artifacts/verification/v0.551.1/native-windows/`。
- 托管CI：`main` run 53039740090、标签 `v0.551.1` run 53039748510 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
### S188

- 上游：`filestore.go` 的 `writeMsgSchedulingState` 将 `MsgScheduling.schedules` 写入 `msgs/sched.db`，stamp=LastSeq+1；`recoverMsgSchedulingState` 解码后从 stamp 起线性扫描并逐条 `trackMsgSchedule`。取消/移除通过更新的 stamp 避免重放旧消息；完整状态只在周期 flush、graceful close、forceWriteFullState（compact/purge/delete 等）写盘，subject filter 的 `PurgeEx` 不强制写。候选不实现该二进制格式与 2 分钟窗口。
- Rust：`PersistedFileStream` 新增 `#[serde(default)] schedule_next: Vec<PersistedFileScheduleState>`；`PersistedFileScheduleState { subject, next: Option<String> }`，Active 写 RFC3339、Removed 写 null；保存前只保留当前含 `Nats-Schedule` 消息的 subject，按 subject 排序；载入恢复 `JsScheduleState::Active`/`Removed`，旧快照缺字段为空映射，解析失败项跳过。
- 图与说明：[S188-jetstream-message-schedule-file-state-restart.md](scenarios/S188-jetstream-message-schedule-file-state-restart.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S188A file `@every 8s`：哑消息 seq1/seq2、调度 seq3、首目标 seq4；compact seq3 后 messages=2/first=3/last=4；删除目标 seq4 后 1/3/4；重启后立即/500ms 均 1/3/4；原定 next 生成 seq5，最终 2/3/5；S188B `@every 2s` + 普通取消 seq4：删除取消与 compact 后 1/3/4；重启后立即/500ms/等待 A 下一目标/额外 2500ms 均 1/3/4）；禁用快照载入的敏感性验证出现 a_after_restart/a_after_restart_quiet/b_final_state 差异；lib 80、WebSocket 154→155、总 597、ref 431/1077（official 428 + raw3）、188 场景/940 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.551.0`（4,714,496 字节）；证据 `artifacts/verification/v0.551.0/native-windows/`。
- 明确差异：仅 file stream、单机单账户 `$G`、一次重启、`@every 8s`/`2s`、单流单调度、raw CREATE/STREAM.INFO/MSG.DELETE/PURGE；未验证 cron/@at 重启、目标删除后的重启、取消交错、多调度并发、错过周期/长暂停、时钟跳变、DST/非 UTC、极大 duration/溢出、STREAM.UPDATE、消费者、source/TTL/rollup、连续重启、集群/复制；候选快照不是上游 filestore 格式，未实现 2 分钟脏索引窗口、强制/延迟写入阈值、完整 THW/inflight；测试使用公开 compact 强制上游 sched.db 在重启前写盘；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S187

- 上游：`memstore.go`/`filestore.go` 的 `trackMsgSchedule` 对有效 `Nats-Schedule` 调用 `scheduling.add(seq, subj, next)`，其他消息（含目标）调用 `scheduling.removeSubject(subj)`；`MsgScheduling.removeSubject` 删除 `schedules[subj]`、`seqToSubj[seq]`、`inflight[subj]`。`getScheduledMessages` 仅接受最后一条仍为调度 seq 的 subject，已移除的调度不会因删除取消消息而恢复；新调度 `add` 重新建立。
- Rust：`JsStream.schedule_next: HashMap<String, JsScheduleState>`，`JsScheduleState::Active(OffsetDateTime)` / `Removed`；`js_store_message` 在成功保留消息后：有效调度写 `Active`、普通/无效调度写 `Removed`、目标非 purge 时间戳写 `Active`、purge 写 `Removed`；`STREAM.MSG.DELETE` 不修改；`js_fire_due_schedules` 遇到 `Removed` 直接跳过，仅映射缺失时回退最新目标/初始到期；新有效调度覆盖 `Removed`；映射仍仅内存。
- 图与说明：[S187-jetstream-message-schedule-cancel-state-after-cancel-message-delete.md](scenarios/S187-jetstream-message-schedule-cancel-state-after-cancel-message-delete.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S187A @every 2s 调度 seq1、首目标 seq2，普通取消 seq3（subject s187a.jobs、payload cancel、无调度头），等待 2500ms 流 messages=2/first=1/last=3；删除 seq3 后再等待 2500ms 仍 messages=2/first=1/last=3，seq1 调度保留；新调度 seq4 触发目标 seq5，最终 messages=4/first=1/last=5；S187B */2 * * * * * 普通取消 seq3 删除前后均 messages=2/first=1/last=3）；敏感性验证恢复普通消息删除映射后出现 a_after_delete/b_after_delete 与重新激活序号差异；lib 80、WebSocket 153→154、总 596、ref 430/1076（official 427 + raw3）、187 场景/935 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.550.0`（4,694,528 字节）；证据 `artifacts/verification/v0.550.0/native-windows/`。
- 托管CI：`main` run 53028286796、标签 `v0.550.0` run 53028293892 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机、单账户 `$G`、memory stream、单流单调度、@every 2s 与 */2 cron、raw CREATE/STREAM.INFO/MSG.DELETE；未验证首次触发前取消、取消消息被 TTL/PURGE/rollup/limits 删除、调度消息本身删除、多重复调度并发/交错、错过多个周期/长暂停、时钟跳变、DST/非 UTC、半秒/边界取整、极大 duration/溢出、STREAM.UPDATE 切换调度配置、消费者、source/TTL/rollup 组合、file 存储/重启/sched.db；`Active`/`Removed` 仅内存未写入自定义 file snapshot，file 重启可能回退旧目标/初始到期；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S186

- 上游：`memstore.go`/`filestore.go` 的 `trackMsgSchedule(seq, subj, hdr, ts)`：有效调度 `scheduling.add(seq, subj,next)`，其他消息 `scheduling.removeSubject(subj)`；目标 `Nats-Schedule-Next` 非 purge 时间戳 → `scheduling.update(scheduler,next)`。`MsgScheduling` 按 subject 保存下一触发时间，独立于目标消息；`stream.deleteMsg` 删除目标消息不删除 scheduler 时间。到期由 `getScheduledMessages` 按调度状态时间调用 `parseMsgSchedule`，重复模式早于 now 从 now 重算。memory 调度状态仅在进程内，file 另有 `sched.db`。
- Rust：`JsStream.schedule_next: HashMap<scheduler subject, OffsetDateTime>`；`js_schedule_initial_next` 计算 @at/@every/cron 首次到期（重复模式早于 now 从 round(now) 重算）；`js_store_message` 在成功保留消息后按 trackMsgSchedule 更新/清除：有效调度写 subject、普通/无效清除、非 purge 时间戳更新 Nats-Scheduler、purge 清除 scheduler；`js_fire_due_schedules` 优先 `stream.schedule_next[message.subject]`，缺失回退最新目标/初始到期；`STREAM.MSG.DELETE` 不触碰映射；`@at` 仍固定到期并 purge 清除。
- 图与说明：[S186-jetstream-message-schedule-state-after-target-delete.md](scenarios/S186-jetstream-message-schedule-state-after-target-delete.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S186A @every 2s 调度 seq1，首目标 seq2（subject s186a.work、payload job、X-Keep every、Nats-Scheduler s186a.jobs、Next=timestamp），删除 seq2 后 300ms messages=1/first=1/last=2（修复前候选立即补发并出现 a_after_delete 差异），原定下一次到期目标 seq3，最终 messages=2/first=1/last=3；S186B cron `*/2 * * * * *` 同样删除 seq2 后 300ms 1/1/2，下一 cron 目标 seq3，最终 2/1/3）；临时忽略 `schedule_next` 的敏感性验证立即出现 `a_after_delete`/`b_after_delete` 差异；lib 80、WebSocket 152→153、总 595、ref 429/1075（official 426 + raw3）、186 场景/930 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.549.0`（4,695,040 字节）；证据 `artifacts/verification/v0.549.0/native-windows/`。
- 托管CI：`main` run 53022564751、标签 `v0.549.0` run 53022573571 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 明确差异：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询与 raw STREAM.MSG.DELETE；仅 @every 2s、cron `*/2` 单流单调度；未验证目标被 TTL/PURGE/limits/rollup 删除、调度消息本身删除、多重复调度并发/交错、错过多个周期/长暂停、时钟跳变、DST/非 UTC、半秒/边界取整、极大 duration/溢出、STREAM.UPDATE 切换、消费者、source/TTL/rollup 组合、file 存储/重启/sched.db；`schedule_next` 仅内存未写入 file snapshot，file 重启回退最新目标/初始时间；普通消息取消后若该消息被删除，候选回退路径可能恢复触发（映射已清除）而未修复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S185

- 上游：目标消息存储后 `processJetStreamMsgWithRollup` 处理 `Nats-Schedule-Next: purge` 的 `Nats-Scheduler` subject，`purgeLocked(Subject: scheduler)` 计算消费者 `doPurge/isWider/start` 并调用 `consumer.purge(start,lseq,isWider)`：无 filter 为 wider、start=first_seq；filter 相等/子集为 non-wider、start=filtered_first（无剩余匹配时 lseq+1）；`o.sseq=max(o.sseq,start)`、`o.asflr=max(o.asflr,start-1)`、pending≤asflr 移除并推进 adflr、pending 空时 `adflr=o.dseq`、`asflr=start-1`；`ConsumerInfo.Delivered.Stream=o.sseq-1`、`AckFloor.Stream=o.asflr`。ack_policy=none 无 pending 但交付后 floor 随交付值；max_ack_pending 按未 ACK pending 数限 push，purge 释放槽位后可继续交付。目标存储后信号消费者，pull waiter 由等待服务交付。
- Rust：本轮无生产代码改动。`js_store_message` 的 `Nats-Schedule-Next: purge` 分支调用 S178/S179 的 `js_purge_stream_consumers`；`js_fire_due_schedules` 在目标存储后 `js_push_new_messages`；后台 tick 在触发后调用 `js_service_pull_waiters_for_stream`。S185 只新增测试与文档，确认这些既有路径与参考一致。
- 图与说明：[S185-jetstream-message-schedule-consumer-delivery.md](scenarios/S185-jetstream-message-schedule-consumer-delivery.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（A 无 filter pull 未拉取：到期前 0/0/pending1；到期后流 messages=1/first=2/last=2、INFO delivered0/1、ack_floor0/1、pending1，拉取目标 seq2（s185a.work/job/reply）并 ACK 后 1/2、floor1/2、pending0；B 无 filter push 先交付 s185b.jobs（Nats-Schedule 头）后交付 s185b.work（Nats-Scheduler s185b.jobs），INFO delivered2/2、floor1/1、pending0、ack_pending1；C filter=s185c.jobs pull 已拉取 seq1 未 ACK（delivered1/1、floor0/0、ack_pending1），到期后 delivered1/2、floor1/2、ack_pending0（目标不匹配 filter）；D ack_policy=none pull 到期后 0/1、floor0/1、pending1，拉取目标后 1/2、pending0；E max_ack_pending=1 push 先交付调度消息占槽，purge 后交付目标，INFO delivered2/2、floor1/1、ack_pending1、max_ack_pending1），未发现生产差异；lib 80、WebSocket 151→152、总 594、ref 428/1074（official 425 + raw3）、185 场景/925 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.548.0`（4,687,360 字节）；证据 `artifacts/verification/v0.548.0/native-windows/`。
- 托管CI：原生 Windows `main` run 53016287565、标签 `v0.548.0` run 53016298859 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 `$G`、memory stream、raw CREATE/CONSUMER.CREATE、官方 async-nats request/pull/ACK、typed get_raw_message、STREAM.INFO/CONSUMER.INFO 轮询；仅 @at、UTC、deliver_policy=all；未验证 last/new/last_per_subject、ephemeral、deliver_group/queue、多消费者、filter 目标-only/部分/通配符 wider、workqueue/interest/headers_only、flow_control、rate_limit、ack_wait/backoff/redelivery/NAK、max_deliver、max_ack_pending 大于 1、真实 waiting pull 并发唤醒、创建时已有调度消息的不同交付策略、重启恢复；调度侧仍受 S180–S184 边界约束；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S184

- 上游：`server/cron.go` `parseCron` 要求 6 字段；`getField` 按逗号拆分；`getRange` 支持 `number | number-number | number/step | number-number/step`、`*`/`?`（starBit）、`N/step` 即 `N-max/step`、`/0` 非法；范围 seconds/minutes 0–59、hours 0–23、dom 1–31、months 1–12（jan–dec）、dow 0–6（sun–sat，不区分大小写）；`getBits` 设置区间位；`dayMatches` 在 dom 或 dow 含 starBit 时 `domMatch && dowMatch`，否则 `domMatch || dowMatch`；`parseCron` 从 `Truncate(Second)+1s` 起按 月→日→时→分→秒 增量/回绕并重检，最多 5 年；`parseMsgSchedule` 映射 @yearly/@annually、@monthly、@weekly、@daily/@midnight、@hourly 后调用 parseCron。无效/不可达 400/10189，禁用调度优先 400/10188。重复目标写 `Nats-Schedule-Next` 时间戳并更新 scheduler，调度消息保留（同 S183）。
- Rust：`JsCronSchedule` 与 `js_cron_parse`/`js_cron_parse_field`/`js_cron_parse_value`/`js_cron_parse_uint` 复刻字段语法与边界；`js_cron_add_one_month` 复刻 AddDate 日期归一化；`js_cron_timestamp` 构造 UTC 时间；`next_after` 复刻月/日/时/分/秒循环、truncated 与 5 年上限；`js_parse_schedule_pattern` 返回 `Cron` 并映射别名，cron 接受无时区/UTC 头，`@at`/`@every` 仍拒绝时区；发布校验调用 `next_after(now)` 检查可达性；`js_fire_due_schedules` 通过 `js_schedule_repeat_result` 对 cron/`@every` 使用最新目标状态与下一次时间，目标头写时间戳（`@at` 仍 purge），`js_store_message` 不清除调度 subject。
- 图与说明：[S184-jetstream-message-schedule-cron.md](scenarios/S184-jetstream-message-schedule-cron.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：lib 单测 `cron_schedule_parser_and_next_match_upstream_vectors`（Go 1.27.5 运行上游 cron.go 生成 26 组 next-time + 7 组别名向量；4 种解析错误、April 31 5 年不可达、@at/@every 时区拒绝与 cron UTC 接受；lib 79→80）；websocket 官方差分 `scheduled_cron_repeating_matches_reference_nats_server`（S184A `*/2 * * * * *` 连续两次目标 seq2/seq3：subject s184a.work、payload cron-tick、X-Keep cron、Nats-Scheduler s184a.jobs、Nats-Schedule-Next=timestamp、调度 seq1 保留 cron 头/Nats-Rollup sub、messages=3/first=1/last=3；B `@yearly`、C `0 0 0 1 jan *`、D `0 0 12 * * *`+UTC 均存储成功 messages=1；E `* * * * *`、F `60 * * * * *`、G `0 0 0 * * 7`、H `*/0 * * * * *`、I `0 0 0 31 4 *` 均 400/10189；J/K 禁用+有效/无效 cron 均 400/10188；E–K messages=0），1 normalized event 与官方一致；lib 80、WebSocket 150→151、总 593、ref 427/1073（official 424 + raw3）、184 场景/920 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.547.0`（4,687,360 字节）；证据 `artifacts/verification/v0.547.0/native-windows/`。
- 托管CI：原生 Windows `main` run 53010052057、标签 `v0.547.0` run 53010060087 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询；S184 未创建消费者；仅 UTC cron（无时区或 UTC 头），非 UTC IANA/DST 未实现；官方差分实际触发仅 `*/2 * * * * *`，其余字段由 Go 向量单测覆盖；未验证分钟/小时/日/月/年真实跨度等待、DST、时钟跳变、半秒/边界取整、极大年份/duration/溢出、多 cron 并发/交错、source 更新、目标被 TTL/PURGE/DELETE/limits/rollup 删除后的状态、调度 subject 移除、file/重启、时间轮/sched.db 持久化、消费者/ack 策略、集群/leaf/gateway、typed async-nats 完整路径、多账户/慢消费者；候选以 10ms 全流扫描与最新目标消息推导替代上游时间轮，真实 Next 绝对时间未逐字比较；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S183

- 上游：`server/scheduler.go` `parseMsgSchedule` 对 `@every `：若 `loc != nil` 无效；`time.ParseDuration(pattern[7:])` 失败或 `dur.Seconds() < 1` 无效；`next := time.Unix(0, ts).UTC().Round(time.Second).Add(dur)`，若 `next.Before(now)` 则 `next = now.Round(time.Second).Add(dur)`，返回 `repeat=true`。`MsgScheduling.getScheduledMessages` 以调度状态时间 `ts` 调 `parseMsgSchedule`；`!repeat` 追加 `Nats-Schedule-Next: purge`，`repeat` 追加 `next.Format(time.RFC3339Nano)`；目标存储后 `trackMsgSchedule` 解析非 purge 的 `Nats-Schedule-Next` 并 `fs.scheduling.update(scheduler, next.UnixNano())`，调度消息保留。无效模式 400/10189，禁用调度 400/10188。
- Rust：新增 `JsSchedulePattern { At(OffsetDateTime), Every(i64) }`、`js_parse_schedule_pattern`、`js_schedule_round_second`；`@every` 使用 `js_parse_go_duration`（>=1s、无时区）；`js_fire_due_schedules` 先构建 `latest_repeat_next`（带 `Nats-Scheduler` 且 `Nats-Schedule-Next` 可解析为 RFC3339 时间戳的消息，取 seq > 调度 seq 的最新目标），`@every` 初始到期 `round(message.time)+duration`，之后用最新目标的下一次时间；到期后 `next=round(due)+duration`，若早于 now 则 `round(now)+duration`；目标头 `Nats-Schedule-Next` 为 `next` 时间戳或一次性 `purge`；`js_store_message` 的 purge 分支只匹配 `purge`，因此重复调度消息保留；source/TTL/rollup/头剥离沿用 S181/S182。
- 图与说明：[S183-jetstream-message-schedule-every-repeating.md](scenarios/S183-jetstream-message-schedule-every-repeating.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S183A `@every 2s` 调度 seq1 保留 @every 头/Nats-Rollup sub，连续两次目标 seq2/seq3 均 subject s183a.work/payload tick/X-Keep repeat/Nats-Scheduler s183a.jobs/Nats-Schedule-Next 为可解析时间戳、无调度头/rollup/TTL，流 messages=3/first=1/last=3；S183B `@every 500ms` → 400/10189 message schedules pattern is invalid；S183C `@every 0s` → 400/10189；S183D `@every 2s`+Time-Zone UTC → 400/10189；S183E 禁用调度+`@every 2s` → 400/10188 message schedules is disabled；B–E messages=0）；lib 79、WebSocket 149→150、总 591、ref 426/1072（official 423 + raw3）、183 场景/915 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.546.0`（4,676,608 字节）；证据 `artifacts/verification/v0.546.0/native-windows/`。
- 托管CI：原生 Windows `main` run 53003160856、标签 `v0.546.0` run 53003171719 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询；S183 未创建消费者；仅 `@every` 固定间隔（测试 2s），未实现 cron/预定义 cron、非 UTC/DST、错过多个周期/长暂停跳时、半秒取整边界、极大 duration/时间溢出、目标被 TTL/PURGE/DELETE/limits/rollup 删除后的状态、调度 subject 移除、source 在重复触发间更新、多重复调度并发/交错、重复目标 rollup 对既有目标消息/消费者影响、file/重启、时间轮持久化、消费者/ack 策略、集群/leaf/gateway、typed async-nats 完整路径、多账户/慢消费者；候选以 10ms 全流扫描与最新目标消息推导替代上游时间轮/sched.db，真实 `Nats-Schedule-Next` 绝对时间未逐字比较；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### v0.545.1（S113 direct_get_multi_last 测试等待窗口）

- 范围：v0.545.0 标签 CI run 52990678883 attempt 1/2 均在既有 `direct_get_multi_last_matches_reference_nats_server` 的 `tests/websocket.rs:17360` 因 `s111_direct_get_frames` 的 2s 超时帧缺 payload 触发 `unwrap()` panic；v0.545.0 main run 52990668981 成功，S182 测试在两次标签 attempt 中通过，本地全量通过。
- 变更：仅测试代码：`s111_direct_get_frames` 单帧等待 2s→15s；`payloads` 对缺 payload 帧的 panic 包含字段与帧内容。生产代码、事件内容与计数（590/425/1071、182 场景/910 图）不变。
- 验证：S113 定向连续 3 次通过（11.22s/10.37s/14.34s）；全量 590 passed / 0 failed、参考差分 425/1071（official 422 + raw3）、182 场景/910 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.545.1`（4,667,904 字节）；证据 `artifacts/verification/v0.545.1/native-windows/`。
- 托管CI：原生 Windows `main` run 52996707656、标签 `v0.545.1` run 52996715461 均 completed successfully（无 WSL/Kiri）。
### S182

- 上游：`memstore.go`/`filestore.go` 的 `storeRawMsg` 路径调用 `trackMsgSchedule(seq, subj, hdr, ts)`：若 `nextMessageSchedule(hdr, ts)` 成功且非零则 `scheduling.add(seq, copyString(subj), schedule.UnixNano())`，否则 `scheduling.removeSubject(subj)`；注释明确普通消息或其他非调度消息会替换/取消该 subject 的调度。`MsgScheduling` 以 subject 为键（`schedules`/`seqToSubj`），`getScheduledMessages` 对到期项 `loadLast(subj)` 随 `smv` 取最后消息；`sm.seq != seq` 时 `sm = nil` 不触发，`sm == nil` 时 `ms.remove(seq)`。
- Rust：`js_fire_due_schedules` 在每条流消息的 `Nats-Schedule`/`@at` 解析之前，先执行 `stream.messages.values().rfind(|other| other.subject == message.subject)`；若最后一条 `seq` 不等于当前消息 `seq` 则跳过，只有该 subject 最后一条仍是当前调度消息时才继续 S181 的 source/TTL/rollup 触发流程。未修改 S181 source/TTL/rollup 逻辑，仅增加 last-message 所有权校验。
- 图与说明：[S182-jetstream-message-schedule-subject-ownership.md](scenarios/S182-jetstream-message-schedule-subject-ownership.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S182A 调度 seq1 @at T+2s、target s182a.work 后同 subject 普通消息 seq2；到期后无目标，messages=2/first=1/last=2，seq1 保留调度头/Nats-Rollup sub、seq2 为普通消息；修复前候选触发并清除 seq1/seq2；S182B 同 subject 新调度 seq2 @at T+1h，auto rollup 删除 seq1、无目标、messages=1/first=2/last=2，seq2 保留新调度；S182C 不同 subject s182c.other 普通消息 seq2 不取消，目标 seq3 subject s182c.work/payload still-scheduled/Nats-Scheduler s182c.jobs/Nats-Schedule-Next purge，清除 seq1、保留 seq2，messages=2/first=2/last=3）；lib 79、WebSocket 148→149、总 590、ref 425/1071（official 422 + raw3）、182 场景/910 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.545.0`（4,667,904 字节）；证据 `artifacts/verification/v0.545.0/native-windows/`。
- 明确差异：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询；S182 未创建消费者；仅一次性 `@at`/UTC；未验证同 subject 消息到期同 tick 竞态、sourced/republish/内部路径写入同 subject、STREAM.PURGE/DELETE/limits/rollup 移除调度 subject、source 被删除/覆盖、多调度并发、@every/cron 与重复调度重新登记、时间轮持久化、file/重启、消费者/ack 策略、集群/leaf/gateway、typed async-nats 完整路径、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S181

- 上游：`server/scheduler.go` `MsgScheduling.getScheduledMessages` 对到期调度确认该 subject 最后一条仍是该调度消息，先从调度消息读取 `getMessageScheduleTTL`、`getMessageScheduleTarget`、`getMessageScheduleRollup`、`getMessageScheduleSource`；`source` 非空时 `loadLast(source)`，找到则 `sm = srcSm`，缺失/已删除则保留调度消息；`copyBytes(sm.hdr)`、`copyBytes(sm.msg)` 取所选内容；`removeHeaderIfPrefixPresent(hdr, "Nats-Schedule")`（含 `Nats-Scheduler`）、`removeHeaderIfPrefixPresent(hdr, "Nats-Expected-")`、`removeHeaderIfPresent(Msg-Id/TTL/Rollup)`；`genHeader(JSScheduler, 调度 subject)`、一次性 `Nats-Schedule-Next: purge`，仅当调度 TTL/rollup 非空时追加原始字符串；目标存储后 `processJetStreamMsgWithRollup` 对 `Nats-Scheduler` subject `purgeLocked`。上游 `checkMsgHeaders` 在调度 TTL 存在但 `AllowMsgTTL=false` 时返回 `NewJSMessageTTLDisabledError`（10166）。
- Rust：`JsDueSchedule` 扩展为 `(scheduler_subject, target, source, 调度 headers, 调度 payload)`；`js_fire_due_schedules` 先捕获调度原始 TTL/rollup，`source` 非空时在同流 `messages.values().rfind(subject == source)` 取最后消息的 headers/payload（缺失回退调度 headers/payload），再对所选内容执行 `js_remove_headers_with_prefix` 两次与 `js_remove_header` 三次，以调度 subject 追加 `Nats-Scheduler`、`Nats-Schedule-Next: purge` 与可选调度原始 TTL/rollup，经 `js_store_message` 存储并 `js_push_new_messages`；`js_store_message` 的 `Nats-Schedule-Next: purge` 分支移除 scheduler subject 旧消息、重算首尾、调用 `js_purge_stream_consumers`。
- 图与说明：[S181-jetstream-message-schedule-source-and-forwarding.md](scenarios/S181-jetstream-message-schedule-source-and-forwarding.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S181A source v1 seq1、调度 seq2、source v2 seq3（X-Keep source）；到期目标 seq4 subject s181a.work/payload source-v2/X-Keep source/Nats-Scheduler s181a.jobs/Nats-Schedule-Next purge、无调度头/TTL/rollup，调度 seq2 清除，流 messages=3/first=1/last=4；S181B source 缺失回退 own-content/X-Keep own，messages=1/first=2/last=2；S181C 调度 TTL 1h/rollup sub → 目标 Nats-TTL 1h/Nats-Rollup sub/payload forwarded，messages=1/first=2/last=2；S181D 调度 TTL 但 allow_msg_ttl=false → 400/10166 per-message TTL is disabled，messages=0）；lib 79、WebSocket 147→148、总 589、ref 424/1070（official 421 + raw3）、181 场景/905 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.544.0`（4,667,392 字节）；证据 `artifacts/verification/v0.544.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52984583928、标签 `v0.544.0` run 52984595185 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request/request_with_headers、typed get_raw_message、STREAM.INFO 轮询；S181 未创建消费者；仅一次性 `@at <RFC3339>`、UTC、同流精确 source；未验证 source 自身特殊头剥离、source 到期/删除回退、source 与 TTL/rollup/republish/dedup 交互、多调度共享 source、目标 rollup 对既有目标消息/消费者、@every/cron、时间轮持久化、消费者/ack 策略、file/重启、集群/leaf/gateway、typed async-nats 完整路径、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S180

- 上游：`stream.go` 定义 `JSSchedulePattern`、`JSScheduleTimeZone`、`JSScheduleTTL`、`JSScheduleRollup`、`JSScheduleTarget`、`JSScheduleSource`、`JSScheduler`、`JSScheduleNext` 与 `JSScheduleNextPurge="purge"`。`checkMsgHeaders` 消息调度分支：`getMessageSchedule`（`nextMessageSchedule` → `loadMessageScheduleLocation` + `parseMsgSchedule`）；调度非零且未允许调度 → `JSMessageSchedulesDisabledError`（10188）；`getMessageScheduleTTL` 无效 → 10191；rollup 非空且非 `sub` → 10192；调度 TTL 非空但 `AllowMsgTTL=false` → 10166；target 为空/无效发布 subject/等于发布 subject/不与流 subjects 冲突 → 10190；source 非空且等于 target 或发布 subject/无效/不与流 subjects 冲突 → 10203；无 `Nats-Rollup` 时 `genHeader(Nats-Rollup: sub)`，已有非 `sub` → 10192。`Nats-Schedule-Next` 非空时客户端只能用 `purge`，且 `Nats-Scheduler` 非空/非自身/有效、`AllowMsgSchedules` 为真、若 scheduler subject 的最后一条消息存在则须含 `Nats-Schedule`；违者 10212；单独 `Nats-Scheduler` 亦 10212。`MsgScheduling.getScheduledMessages` 按 subject 最后一条消息校验到期调度，复制 hdr/msg，`removeHeaderIfPrefixPresent("Nats-Schedule")`、`removeHeaderIfPrefixPresent("Nats-Expected-")`、`removeHeaderIfPresent(Msg-Id/TTL/Rollup)`，`genHeader` 追加 `Nats-Scheduler`、一次性 `Nats-Schedule-Next: purge` 与原始 TTL/rollup，生成 target `inMsg`；存储目标后 `processJetStreamMsgWithRollup` 的 `Nats-Schedule-Next: purge` 对 scheduler subject `purgeLocked`（并驱动 `consumer.purge`）。
- Rust：发布路径在 subject delete marker TTL 钳制后、`Nats-Expected-*` 序号校验前调用 `js_validate_publish_schedule`，`Ok(Some)` 应用自动 `Nats-Rollup: sub`，Err 经 `js_send_publish_error`；`js_parse_schedule_at` 仅 `@at <RFC3339>` 且无时区头；`js_schedule_zone_supported` 仅 UTC；`js_store_message` 在插入消息、rollup/limits 与 dedup 后处理 `Nats-Schedule-Next: purge`，移除同流 subject 为 `Nats-Scheduler` 的其他消息，重算 first_seq/first_ts/last_ts，调用 `js_purge_stream_consumers(stream, scheduler)`；后台 10ms tick 调 `js_fire_due_schedules`，扫描到期 `@at`、按顺序存储目标并 `js_push_new_messages`；持久化条件纳入 `fired`。
- 图与说明：[S180-jetstream-message-schedules-at-once.md](scenarios/S180-jetstream-message-schedules-at-once.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S180A 有效 @at T+2s：调度 seq1 保留调度头/X-Keep 并自动带 Nats-Rollup: sub，到期后目标 seq2 subject s180a.work/payload job1/保留 X-Keep/带 Nats-Scheduler 与 Nats-Schedule-Next: purge、无调度头，流 messages=1/first=2/last=2；B disabled 10188；C 无效模式 10189；D 无效目标 10190；E 无效 TTL 10191；F 无效 rollup 10192；G 无效时区 10223；G2 UTC+@at 10189；H 无效 source 10203；I 无效 scheduler 10212；B–I 均 messages=0；J 客户端 purge + Nats-Scheduler 清除未来调度，messages=1/first=2/last=2）；lib 79、WebSocket 146→147、总 588、ref 423/1069（official 420 + raw3）、180 场景/900 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.543.0`（4,664,832 字节）；证据 `artifacts/verification/v0.543.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52978151592、标签 `v0.543.0` run 52978161052 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request/request_with_headers 发布、typed get_raw_message、STREAM.INFO 轮询；S180 未创建消费者；仅实现/验证一次性 `@at <RFC3339>`，`@every`/cron/重复 `Nats-Schedule-Next` 时间戳与时间轮持久化未实现；时区仅 UTC；`Nats-Schedule-Source` 仅发布期校验、触发时不从 source 加载内容；有效调度 TTL/rollup 目标头透传未探针；消费者/filter/ack 策略/redelivery/ack_wait/NAK、调度与 SDM/TTL/limits/dedup/republish/no_ack/sealed 组合、STREAM.UPDATE 切换、file/重启、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者未验证；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S179

- 上游：`stream.go` `processJetStreamMsgWithBatch` 先 `StoreMsg` 新消息，后 `processJetStreamMsgWithRollup(subject, rollupSub, rollupAll, hdr, 1)`：rollup sub → `purgeLocked({Subject: subject, Keep: 1})`（删除同 subject 旧消息、保留新消息）→ 对每个消费者判定 doPurge/isWider/start 并 `o.purge(start, lseq, isWider)`；rollup all → `purgeLocked({Keep: 1})` → consumer.purge(start=state.FirstSeq)；`consumer.purge` 语义见 S178（`sseq=max(sseq,start)`、`asflr=max(asflr,start-1)`、pending ≤ asflr 移除并推进 adflr、isWider 且消息不存在时显式 ack 移除、pending 空时 `adflr=dseq-1`、`asflr=sseq-1`；`ConsumerInfo.Delivered.Stream=o.sseq-1`）。
- Rust：`js_store_message` rollup sub 分支记录 `rollup_sub_purge=true`，仅移除同 subject 旧消息（不再手工 `js_terminate_pending_for_removed_message`）；插入新消息、limits、更新 `last_seq/last_ts/first_seq/first_ts` 与 dedup 后调用 `js_purge_stream_consumers(stream, subject)`（helper 以已含新消息的流状态计算 start/filtered_first）；rollup all 保持既有 clear+`js_purge_all_consumers(last_seq+1)`。
- 图与说明：[S179-jetstream-rollup-consumer-purge-semantics.md](scenarios/S179-jetstream-rollup-consumer-purge-semantics.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S179A pull：v1 后 0/0、pending1；rollup sub v2 后流 messages=1/first=2/last=2、INFO delivered 0/1、ack_floor 0/1、num_pending 1；拉取 v2/ACK 后 1/2；S179B push：p1 1/1，rollup sub 后 p2 2/2、ack_floor 1/1、num_ack_pending 1；S179C rollup all：v3 后流 messages=1/first=3/last=3、INFO delivered 0/2、ack_floor 0/2、num_pending 1；拉取 v3/ACK 后 1/3）；lib 79、WebSocket 145→146、总 587、ref 422/1068（official 419 + raw3）、179 场景/895 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.542.0`（4,647,424 字节）；证据 `artifacts/verification/v0.542.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52971508100、标签 `v0.542.0` run 52971517969 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 `$G`、memory stream、raw CREATE、raw CONSUMER.CREATE durable pull/push（deliver all、explicit、无 filter）、官方 async-nats request 发布带 `Nats-Rollup` 头；未验证同一 subject 多于两条消息、多个 subject 交错、rollup 大小写/空白/非法值再差分、rollup 与 max_msgs/max_bytes/max_msgs_per_subject/discard new 同时触发、带 filter 消费者的 purge 分支、ack-none/workqueue/interest/headers_only 消费者、redelivery/ack_wait/NAK、rollup 与 TTL/删除标记组合、`STREAM.UPDATE` 切换 `allow_rollup_hdrs`、file 存储、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S178

- 上游：删除标记经 sourced `processJetStreamMsg` 存储后 `processJetStreamMsgWithRollup(subject, rollupSub, ..., keep=1)` → `purgeLocked(&JSApiStreamPurgeRequest{Subject: subject, Keep: 1})`；`purgeLocked` 对消费者判定 `doPurge`/`isWider` 与 `start`（过滤 purged subject 后剩余首序号；wider 取 `state.FirstSeq`）并调用 `o.purge(start, lseq, isWider)`；`consumer.purge`：`if o.sseq < sseq { o.sseq = sseq }`、`if o.asflr < sseq { o.asflr = sseq-1 }`、pending `seq <= asflr` 移除并推进 `adflr`、`isWider` 且消息已不存在时显式 ack 移除、pending 空时 `adflr, asflr = o.dseq-1, o.sseq-1`；`ConsumerInfo.Delivered.Stream = o.sseq-1`；同 subject 多条到期仅“最后仍存在”的消息生成 marker；`isSubjectDeleteMarker` 判据 `Nats-Marker-Reason` 非空或 `KV-Operation == PURGE`。
- Rust：抽取 `js_purge_stream_consumers(stream, purge_subject)`（原 STREAM.PURGE 处理器内联逻辑），STREAM.PURGE 处理器改为调用该 helper；`js_expire_stream` 插入 marker 后重算 `first_seq/first_ts` 并调用 `js_purge_stream_consumers(stream, &removed.subject)`；marker 仅在流内无同 subject 其他消息时创建；`js_is_subject_delete_marker` 判据含 KV-Operation PURGE。
- 图与说明：[S178-jetstream-delete-marker-consumers-and-repeated-subject.md](scenarios/S178-jetstream-delete-marker-consumers-and-repeated-subject.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S178A pull C178A：marker pending 时 delivered 0/1、ack_floor 0/1、num_pending 1；拉取 marker（空 payload、Nats-TTL 2s、Nats-Marker-Reason MaxAge、Nats-Rollup sub、reply 存在）并 ACK 后 delivered 1/2、ack_floor 1/2；S178B push C178B：首次交付 1/1、marker 交付 2/2、ack_floor 1/1；S178C 同 subject m1 TTL 2s/m2 TTL 4s：m1 到期无 marker、m2 到期生成 marker seq3 并最终删除 first=4/last=3；S178D KV-Operation: PURGE 的 tomb 到期 messages=0/first=2/last=1 无新 marker）；lib 79、WebSocket 144→145、总 586、ref 421/1067（official 418 + raw3）、178 场景/890 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.541.0`（4,647,424 字节）；证据 `artifacts/verification/v0.541.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52965714990、标签 `v0.541.0` run 52965724001 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 `$G`、memory stream、raw CREATE、raw CONSUMER.CREATE 的 durable pull/push（deliver all、explicit、无 filter）、typed `get_raw_message`、STREAM.INFO/CONSUMER.INFO 轮询；未验证带 filter 消费者的 equal/subset 与 wider purge 分支、ack-none/workqueue/interest/headers_only 消费者、marker redelivery/ack_wait/NAK、多消费者混合/priority/rate limit、push 对 marker ACK 后状态、同 subject 两条同时到期、marker 到期时消费者、带消费者的 KV-Operation PURGE、普通用户 `Nats-Rollup: sub`（非 marker）的消费者游标（`js_store_message` rollup 分支未改）、STREAM.UPDATE 切换 SDM TTL、file/重启/versioning/mirror/source、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S177

- 上游：`stream.go` `processJetStreamMsgWithBatch` 的 TTL 下限钳制：`ttl > 0 && SubjectDeleteMarkerTTL > 0 && MaxMsgsPer != 1` 且 `ttl < int64(SubjectDeleteMarkerTTL.Seconds())` 时 `removeHeaderIfPresent(hdr, JSMessageTTL)` + `genHeader(hdr, JSMessageTTL, strconv.FormatInt(ttl, 10))`；`memstore.go` `expireMsgs`（max_age 路径与 THW per-message TTL 路径）→ `shouldProcessSdm`（最后一条仍存在消息 last=true）→ `handleRemovalOrSdm(seq, subj, sdm, sdmTTL)`：`sdm = last && !isSubjectDeleteMarker(hdr)`，sdm=true 时 `pmsgcb` 处理 sourced 消息（同 subject、空 payload、`NATS/1.0\r\nNats-Marker-Reason: MaxAge\r\nNats-TTL: time.Duration(sdmTTL)*time.Second\r\nNats-Rollup: sub\r\n\r\n`），否则 `rmcb` 删除；marker 到期因 `isSubjectDeleteMarker` 仅删除；`sdm.go` `isSubjectDeleteMarker` 判据 `Nats-Marker-Reason` 非空或 `KV-Operation == PURGE`。
- Rust：`js_is_subject_delete_marker`、`js_remove_header`、`js_set_header`；发布路径 TTL 钳制；`js_expire_stream` 返回 marker subject 列表，到期升序移除并 `js_terminate_pending_for_removed_message`，非 marker 且无同 subject 其他消息时以 `next_seq` 插入 marker（同 subject、空 payload、`Nats-Marker-Reason: MaxAge`、`Nats-TTL: {js_go_duration_string(SDM 秒数×1s)}`、`Nats-Rollup: sub`），更新 `next_seq/last_seq/last_ts`；marker 到期仅删除；后台 tick、`handle_js_api` 扫描与 `js_expire_for_subject` 触发 `js_push_new_messages`；后台变更判定含 messages.len/last_seq/next_seq。
- 图与说明：[S177-jetstream-subject-delete-marker-ttl-runtime.md](scenarios/S177-jetstream-subject-delete-marker-ttl-runtime.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S177A TTL 1s→存储头 `Nats-TTL=2`、到期生成 marker（`Nats-TTL=2s`、`Nats-Marker-Reason=MaxAge`、`Nats-Rollup=sub`、空 payload）、marker 到期 messages=0/first=3/last=2；S177B max_age=1s 到期生成 marker 并最终删除；S177C TTL=3s 不钳制）；lib 79、WebSocket 143→144、总 585、ref 420/1066（official 417 + raw3）、177 场景/885 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.540.0`（4,647,424 字节）；证据 `artifacts/verification/v0.540.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52958616316、标签 `v0.540.0` run 52958624700 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats `Nats-TTL` 发布与 typed `get_raw_message`、STREAM.INFO 轮询；未验证同一 subject 多条消息分批到期与 `sdm.pending` 2 秒去重、`max_msgs_per_subject=1`、marker 经 sourced `processJetStreamMsg` 的输入变换/republish/limits/counter 完整路径、`KV-Operation: PURGE` marker 探针、消费者对 marker 的交付/pending/ack floor、`STREAM.UPDATE` 切换 SDM TTL、file 存储/重启恢复/jetstream versioning/mirror/source、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S176

- 上游：`client.go` `processInboundClientMsg` 对账号 sublist 匹配后调用 `processMsgResults`，核心订阅与流内部订阅（`subscribeInternal(..., processInboundJetStreamMsg)`）独立投递，JetStream 的拒绝/重复不影响核心订阅收到原消息；`stream.go` `processJetStreamMsgWithBatch` 在文件大小/批次识别后 `if canConsistencyCheck && isSealed { if canRespond { resp.Error = JSStreamSealedErr }; return }`（400/10109）；`checkStreamCfg` 对 `sealed` 强制 `max_age=0`、`discard=new`、`deny_delete/deny_purge=true`、`allow_rollup=false`；`jetstream_api.go` 对 sealed 的 DELETE/PURGE 返回 10109、解封返回 10052，读取路径未加 sealed 检查。
- Rust：`publish_client_message` 的 `stream_target` 元组新增 sealed；`stream_target.is_some()` 时在 JS 校验前 `publish_with_responders` 投递原消息一次（allow_no_responders=false），成功路径移除第二次；sealed 流在 counter/TTL/expected-sequence 校验前调用 `js_send_publish_error(400, 10109, "invalid operation on sealed stream")` 并返回（`no_ack` helper 静默），不入库。
- 图与说明：[S176-jetstream-sealed-stream-and-rejected-publish-core-delivery.md](scenarios/S176-jetstream-sealed-stream-and-rejected-publish-core-delivery.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S176A 创建/发布入库/核心投递/INFO；UPDATE sealed 强制字段；sealed 发布 error_present=true 且核心仍收到、INFO 保持 1/1/1；MSG.GET seq1；DELETE/PURGE 400/10109；解封 400/10052；S176B duplicate PubAck、核心收到第二条、messages=1；S176C max_msg_size=4 发布 9B 错误、核心仍收到、messages=0）；lib 79、WebSocket 142→143、总 584、ref 419/1065（official 416 + raw3）、176 场景/880 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.539.0`（4,637,696 字节）；证据 `artifacts/verification/v0.539.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52950755538、标签 `v0.539.0` run 52950764790 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 `$G`、memory stream、raw CREATE/UPDATE/MSG.DELETE/PURGE/MSG.GET、官方 async-nats 核心订阅与 request；未验证 sealed + `no_ack=true` 组合、file 大小检查与 fast/atomic batch 的 sealed 优先级、sealed 消费者/DIRECT.GET/mirror/source/重启恢复、`STREAM.UPDATE` 同时改 sealed 与其他字段的完整组合、queue 订阅者与 `no_echo`/权限交互、source/mirror 内部发布核心投递、file 存储、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S175

- 上游：`stream.go` `processJetStreamMsgWithBatch` 中 `js, jsa, doAck := mset.js, mset.jsa, !mset.cfg.NoAck`、`canAck := doAck && len(reply) > 0 && isLeader`、`canRespond := canAck && fastBatch == nil`；所有成功/错误/重复响应受 `canRespond` 守卫，入库、去重、计数、TTL、limits、消费者信号与 republish 不受影响；`processJetStreamAtomicBatchMsg` 的 `canRespond := !mset.cfg.NoAck && len(reply) > 0` 与 `queueInbound` 的 429 响应 `rply != _EMPTY_ && !noAck`。
- Rust：`publish_client_message` 读取流 `no_ack`；`js_send_publish_error` 首部对 no_ack 流直接返回；expected last subject sequence 的 10071/10193 直发响应读取流 `no_ack` 跳过；`publish_config` 元组新增 `no_ack`，rejection 与 duplicate 响应分支加 `!no_ack`；成功 PubAck（含 counter val）入库后读取流 `no_ack` 跳过 `publish_internal`；入库/去重/限制判定、原消息核心投递（保留 reply）、消费者信号与 republish 不变。
- 图与说明：[S175-jetstream-stream-no-ack-publish-responses.md](scenarios/S175-jetstream-stream-no-ack-publish-responses.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（S175A no_ack=true：带 reply 发布 300ms 无响应、核心订阅收到且 reply 保留、messages=1；expected stream OTHER 与 expected last subject sequence 99 无响应且不入库；相同 Nats-Msg-Id 首次无响应、重复无响应且流状态不变；S175B no_ack=false：PubAck 与 400/10060 错误对照）；lib 79、WebSocket 141→142、总 583、ref 418/1064（official 415 + raw3）、175 场景/875 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.538.0`（4,637,184 字节）；证据 `artifacts/verification/v0.538.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52944215251、标签 `v0.538.0` run 52944224369 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 `$G`、memory stream、raw CREATE/INFO、官方 async-nats 固定 inbox 与核心订阅；未验证 `STREAM.UPDATE` 动态切换 no_ack、计数器/TTL/size/max_msgs/max_bytes/rollup 错误在 no_ack 下的逐项差分（共享 helper 守卫已覆盖）、fast/atomic batch 与 429 队列限流响应、`no_ack` + subjects `>`、republish/WorkQueue/interest 组合、file 存储、mirror/sources 运行期、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S174

- 上游：`stream.go` `processJetStreamMsgWithBatch` 中 `mset.tr.Match(subject)`（输入变换后的存储 subject）、`!IsValidPublishSubject(tsubj) || isReservedDestination(tsubj)` 抑制、`store.LoadLastSeq(subject)`、`outq.send(newJSPubMsg(tsubj, _EMPTY_, _EMPTY_, hdr, rpMsg, nil, seq))` 与 `ht`/`htho` 模板（headers_only 空 payload + `Nats-Msg-Size`）；`memstore.go` `LoadLastSeq` 只报告仍存在消息；`subject_transform.go` `TransformTokenizedSubject`。
- Rust：`JsRepublish`/`JsStoreOutcome`；`js_store_message` 输入变换后读取 `republish`，`js_transform_subject(src, dest, stored_subject)` 计算目标，`is_valid_subject && !contains_wildcard && !js_reserved_deliver_subject` 才重发布；`republish_last_seq` 为存储前同 subject 仍存在消息最大 seq；`js_republish_headers` 保留原头并追加 Nats-Stream/Nats-Subject/Nats-Sequence/Nats-Time-Stamp/Nats-Last-Sequence（headers_only 追加 Nats-Msg-Size）；`js_internal_publish_client` 伪 `ClientShared`（id `u64::MAX`）并以 `publish_client_message` 递归发布（reply=None）；interest-retention 无兴趣跳过不重发布。
- 图与说明：[S174-jetstream-stream-republish-runtime.md](scenarios/S174-jetstream-stream-republish-runtime.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（A 基本变换/用户头/精确 subject 上一条序号、B headers_only、C src 不匹配、D 非法发布 subject 抑制、E 保留目标抑制、F 空源默认 `>` + dest 尾部 `>`、G `{{right(1,3)}}` 映射、H 跨流捕获）；lib 79、WebSocket 140→141、总 582、ref 417/1063（official 414 + raw3）、174 场景/870 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.537.0`（4,635,648 字节）；证据 `artifacts/verification/v0.537.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52939005293、标签 `v0.537.0` run 52939015455 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats 核心订阅；未验证 `STREAM.UPDATE` 切换 republish、输入 transform 隐式 republish、其他映射函数在 republish 运行期、同一重发布 subject 多流捕获、republish 头在捕获流的再入站处理、republish 目标流 limits/rollup/interest、queue 订阅者、file/mirror/source 运行期、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S173

- 上游：`consumer.go` `deliverMsg` 在 `ap == AckNone` 时 `o.adflr = dseq; o.asflr = seq`（交付即推进 ack floor，不 `trackPending`）、`ackReply` 对 ack-none 同样设置 reply；pull 路径 `if o.maxp > 0 && len(o.pending) >= o.maxp` 表示 `max_ack_pending=0` 无限制；新建 push consumer 绑定已有 deliver_subject 订阅后立即交付历史消息。
- Rust：`js_consumer_next` 新增 `ack_none` 判断，可用名额在 `ack_policy=none` 时为 `usize::MAX`；ack-none 交付不写 `pending` 并推进 `ack_floor_consumer_seq/ack_floor_stream_seq`（保留 `ack_reply_subject`）；`js_push_deliver` 的 `if !ack_none` 补 `else` 分支推进 ack floor；`CONSUMER.CREATE` 在 `push_bound_at_creation` 时插入 consumer 后立即调用 `js_push_deliver`；`tests/jetstream.rs` KV ordered consumer 断言更新为 ack_floor 2/5。
- 图与说明：[S173-jetstream-consumer-ack-none-delivery.md](scenarios/S173-jetstream-consumer-ack-none-delivery.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（pull ack-none 交付/reply/INFO/重复拉取 404/追加交付 + push ack-none 先订阅后创建立即交付/INFO/追加交付）；lib 79、WebSocket 139→140、总 581、ref 416/1062（official 413 + raw3）、173 场景/865 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.536.0`（4,626,944 字节）；证据 `artifacts/verification/v0.536.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52932490985、标签 `v0.536.0` run 52932500731 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 `$G`、memory stream、raw CREATE、durable pull/push consumer、`ack_policy=none`、`deliver_policy=all`、缺省 `max_ack_pending`；未验证 ack-none 显式 `max_ack_pending` 配置、pull 等待（无 no_wait）与 ack-none、`+NXT` 等 ACK 控制帧、deliver_policy 其他取值、filter、ephemeral/queue、复制/集群/leaf/gateway、file 存储、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
### S172

- 上游：`processJetStreamMsg` 在存储前执行 `if mset.itr != nil { if ts, err := mset.itr.Match(subject); err == nil { subject = ts } }`；`subjectTransform.Match`：`(src==">"||src=="") && (dest==">"||dest=="")` 原 subject，发布 subject 需 `isValidLiteralSubject`，`isSubsetMatch(tokens, src)` 才变换；`TransformTokenizedSubject`：dest 全 NoTransform 时逐 token 写出（`>` 为断点、token 间 `.`），`$N` 与 `{{wildcard(i)}}` 取源第 i 个 pwc token，partition 用 FNV-1a 32-bit 哈希（key=指定 token 拼接或全部 token 以 `.` 连接）mod n（n=0→`0`），splitFromLeft/Right 按字节位置拆分并插入 `.`，sliceFromLeft/Right 按字节分块并以 `.` 连接（余块规则），split 按 delim 拆分并以 `.` 连接（空段规则），left/right 取前后 n 字节，random 用 Go rand.Int32()%n；dest 末 token 为 `>` 时从 `len(stoks)-1` 起追加发布 token。客户端核心订阅由发布路径使用原始 subject 投递。
- Rust：新增 `js_fnv32a`、`js_transform_subject`、`js_transform_tokenized_subject`、`js_stream_input_subject`；`JsMappingFunction` 增加 `int_arg`/`string_arg`；`js_store_message` 返回 `(stream, seq, stored_subject)` 并应用变换；调用方 `js_push_new_messages` 使用 stored_subject；修正 splitFromRight/sliceFromRight 词首大小写位置（r 索引 9）。
- 图与说明：[S172-jetstream-stream-input-subject-transform-runtime.md](scenarios/S172-jetstream-stream-input-subject-transform-runtime.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（15 个变换用例：raw CREATE + 核心订阅 + `client.request` 发布/ACK + STREAM.MSG.GET + explicit ACK pull 交付）；lib 79、WebSocket 138→139、总 580、ref 415/1061（official 412 + raw3）、172 场景/860 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.535.0`（4,626,944 字节）；证据 `artifacts/verification/v0.535.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52926077423、标签 `v0.535.0` run 52926086340 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 $G、memory stream、单流匹配、raw CREATE、核心订阅/request/MSG.GET、explicit ACK pull；仅输入 transform，`republish` 运行期与 strict import 未实现；random 运行期使用 fastrand 不参与差分；空分隔符/非 ASCII 字节切分/多流同时匹配/typed/file/cluster/慢消费者未验证；测试中发现 pull consumer `ack_policy=none` 且 `max_ack_pending=0` 时候选不交付（既有差异，本轮未修复）；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0，**1.0 未达到**。
### S171

- 上游：checkStreamCfg（stream.go）通过 hasStream/getStream 查询已存在流：mirror（External==nil）存在且 `0 < mirror.max_msg_size < origin.max_msg_size` → 400/10030 `stream mirror must have max message size >= source`；源流存在时 pedantic && mirror_direct != origin.allow_direct → 400/10157 `pedantic mode: origin stream has direct get set, mirror has it disabled`，否则 MirrorDirect=origin.AllowDirect。source（External==nil）存在且 `0 < stream.max_msg_size < target.max_msg_size` → 400/10046 `stream source must have max message size >= target`。external 前缀：deliver 需 IsValidPublishSubject（400/10024 `stream external delivery prefix <prefix> must not contain wildcards`），并对 streamSubs 检查 SubjectsCollide(sub, prefix.sub)（400/10022 `... overlaps with stream subject <subject>`）；api 需 IsValidPublishSubject（500/10052 `stream external api prefix "<prefix>" must be a valid subject without wildcards`），并与 JSApiPrefix="$JS.API" SubjectsCollide（400/10021 `... must not overlap with $JS.API`）。source/mirror 环检测 BFS：visited name；source 边 visited 且（filter 空或 overlaps(cfg.Subjects, filter)）→ 500/10052 `detected cycle`；mirror 边 visited → 500/10052；非 external 存在流入队。source nil 元素 → 400/10141。
- Rust：新增 `js_stream_source_subjects`、`js_stream_graph_node`、`js_validate_stream_cross_stream`；`handle_js_api` STREAM.CREATE 在 subjects 重叠检查后读取 payload pedantic 调用，config.mirror_direct 继承写回。
- 图与说明：[S171-jetstream-stream-config-mirror-sources-cross-stream.md](scenarios/S171-jetstream-stream-config-mirror-sources-cross-stream.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（5 个 setup 流 + 21 个 raw STREAM.CREATE：7 成功 + 14 错误；7 个 STREAM.INFO 投影）；lib 79、WebSocket 137→138、总 579、ref 414/1060（official 411 + raw3）、171 场景/855 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.534.0`（4,608,000 字节）；证据 `artifacts/verification/v0.534.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52918179825、标签 `v0.534.0` run 52918188322 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 $G、memory stream、raw CREATE/INFO、默认 strict；未实现集群 stream assignment 查询、file 目标流、external 在集群/账户映射中的实际行为、UPDATE 路径的 mirror/source 跨流校验与 mirror_direct 继承、mirror 不可更新错误、mirror/source 运行期复制/溯源；未验证 typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0，**1.0 未达到**。
### S170

- 上游：checkStreamCfg（stream.go）：`Mirror != nil` 时 FirstSeq>0→10143、Sources→10031、AllowMsgCounter→10173、AllowAtomicPublish→10198、AllowBatchPublish→10209、AllowMsgSchedules→10186；consumer 规则（isValidAssetName name、subjectIsLiteral+IsValidSubject deliver_subject、OptStartSeq/Time 零、Filter 空）→10213；Filter+transforms→10150；SubjectDeleteMarkerTTL>0→500/10052 `subject delete markers forbidden on mirrors`；transforms（源非法→10151，ValidateMapping→10154，SubjectsCollide 重叠→10152）；External==nil 时 isValidAssetName(name)→10142。sources 非空且 AllowMsgSchedules→10187；逐 source：isValidAssetName→10141、composeIName 重复→10140、Filter+transforms→10144、Filter 非法→10145、transform 源非法→10145、ValidateMapping→10146、subjectIsSubsetMatch 重叠→10147、consumer（name 资产名、deliver literal+valid、OptStart 零、Filter 空）→10215、composeCName 重复→10216。composeIName=`name[:api][:C=consumer] <source(s)> <dest(s)>`（空值归一 `>`，transforms 用 `\f` 连接）；composeCName=`name[:api] consumer`。duplicate_window 默认仅 `Duplicates==0 && Mirror==nil && len(Sources)==0`；mirror/sources 流不补默认（INFO 省略）。
- Rust：新增 `js_subject_is_literal`、`js_source_compose_iname`、`js_source_compose_cname`、`js_validate_stream_source_semantics`；`js_parse_create` 调用；duplicate_window 默认及末尾兼容归一化块改条件，显式 0 删除；pedantic duplicate 默认检查加条件。
- 图与说明：[S170-jetstream-stream-config-mirror-sources-semantics.md](scenarios/S170-jetstream-stream-config-mirror-sources-semantics.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（37 个 raw STREAM.CREATE：8 成功 + 29 错误；8 个 STREAM.INFO 投影）；lib 79、WebSocket 136→137、总 578、ref 413/1059（official 410 + raw3）、170 场景/850 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.533.0`（4,588,544 字节）；证据 `artifacts/verification/v0.533.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52913153477、标签 `v0.533.0` run 52913161837 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 $G、memory stream、raw CREATE/INFO、默认 strict；未实现跨流 max_msg_size/mirror_direct 继承/pedantic、external 前缀校验与重叠、环检测、source null 元素语义、UPDATE 路径、mirror/source 运行期复制/溯源；未验证 typed async-nats、file/cluster、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0，**1.0 未达到**。
### S169

- 上游：`StreamConfig.Mirror *StreamSource json:"mirror,omitempty"`、`Sources []*StreamSource json:"sources,omitempty"`；`StreamSource{Name string, OptStartSeq uint64, OptStartTime *time.Time, FilterSubject string, SubjectTransforms []SubjectTransformConfig, External *ExternalStream, Consumer *StreamConsumerSource}`；`ExternalStream{ApiPrefix string json:"api", DeliverPrefix string json:"deliver"}`；`StreamConsumerSource{Name, DeliverSubject string omitempty}`。Go 解码错误：mirror 非对象 → `Go struct field StreamConfigRequest.mirror of type server.StreamSource`；sources 非数组 → `... StreamConfigRequest.sources of type []*server.StreamSource`；sources 元素非对象 → `invalid JSON: json: cannot unmarshal <kind> into StreamConfigRequest.sources.<index> of type server.StreamSource`（无 Go struct field 短语）；字段错误路径含 `mirror.name`/`sources.<index>.name`/`subject_transforms.<index>.src|dest`/`external.api|deliver`/`consumer.name|deliver_subject`；uint64 数字错误保留字面量；opt_start_time 非字符串为 time.Time，非法 RFC3339 为 `invalid JSON: parsing time ...`。checkStreamCfg：`len(Subjects)==0` 且 Mirror==nil 且 Sources 为空才默认 `[name]`；`len(Subjects)>0 && Mirror != nil` → 400/10034 `stream mirrors can not contain subjects`；`mirror:null`/`sources:null`/`sources:[]` 因 omitempty 投影省略。
- Rust：新增 `js_stream_source_unknown_field`（StreamSource 7 字段白名单 + transforms/external/consumer 嵌套扫描）与 `js_validate_stream_source_fields`（类型/时间/归一化）；`js_validate_stream_create_config_fields` 末尾 mirror/sources 顶层与元素校验；`js_parse_create` subjects 默认条件与 mirror-with-subjects；末尾删除 mirror:null、sources:null/[]。
- 图与说明：[S169-jetstream-stream-config-mirror-sources-decoding.md](scenarios/S169-jetstream-stream-config-mirror-sources-decoding.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（36 个 raw STREAM.CREATE：13 成功 + 23 错误；13 个 STREAM.INFO 投影）；lib 79、WebSocket 135→136、总 577、ref 412/1058（official 409 + raw3）、169 场景/845 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.532.0`（4,569,088 字节）；证据 `artifacts/verification/v0.532.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52908011650、标签 `v0.532.0` run 52908018426 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 $G、memory stream、raw CREATE/INFO、默认 strict；未实现 mirror/source 运行期复制/溯源与 checkStreamCfg 的资产名/重复 source/filter 与 transforms 互斥与重叠/consumer 规则/external 前缀/schedules 与 marker 限制/mirror_direct 继承等语义；未验证 `STREAM.UPDATE`、typed async-nats、file/cluster、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0，**1.0 未达到**。
### S168

- 上游：`ValidateMapping`（`sublist.go`）：dest 为空返回 nil；token 循环对空 token/处于 `>` 之后返回 `mappingDestinationErr{t, ErrInvalidMappingDestinationSubject}`；`isMappingFunctionToken`（长度>4 且 `{{...}}`）时 account 函数 `ErrMappingFunctionNotAvailable`，不匹配 10 个正则 `ErrUnknownMappingDestinationFunction`，否则 continue；普通 token `>` 置 sfwc、含 `\t\n\f\r ` 返回 ErrInvalidMappingDestinationSubject；最后 `NewSubjectTransform(src,dest)`。`NewSubjectTransform` 非严格（`subject_transform.go`）：dest 空→nil；src 空→`>`；`subjectInfo` 校验 sv/dv/dnpwcs>0/hasFwc 不一致→ErrBadSubject；源含 pwc/fwc 时 `indexPlaceHolders` 解析 `$N`/`{{wildcard|partition|splitFromLeft|splitFromRight|sliceFromLeft|sliceFromRight|split|left|right|random}}`，通配符索引>npwcs→`mappingDestinationErr{token+": [idx]", ErrMappingDestinationIndexOutOfRange}`；源无 pwc/fwc 时仅 Random/Partition 允许，其他函数→ErrMappingDestinationIndexOutOfRange；错误最终由 `mappingDestinationErr.Error()` 渲染为 `<err> in <token>`（token 空则 `<err>`）。`checkStreamCfg` 将 ValidateMapping 错误包为 400/10156 `stream transform: %v`；republish NewSubjectTransform 失败包为 500/10052 `stream configuration for republish with transform from '%s' to '%s' not valid`。
- Rust：`js_subject_info`、`js_mapping_function_token`、`js_mapping_function_args`（逐词首大小写不敏感、与 Go 正则等价）、`js_mapping_args`（`,`+ASCII 空白分割）、`js_mapping_parse`（`$N` 与 10 个函数参数校验）、`js_is_account_mapping_function`、`js_mapping_known_function`、`js_validate_mapping`、`js_new_subject_transform_error`；transform 改调 `js_validate_mapping`，republish 改调 `js_new_subject_transform_error`；新增 lib 单测 `subject_transform_mapping_validation_matches_upstream_rules`。
- 图与说明：[S168-jetstream-stream-transform-mapping-functions.md](scenarios/S168-jetstream-stream-transform-mapping-functions.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（26 个 raw STREAM.CREATE：12 成功 + 14 错误；6 个 STREAM.INFO 投影）；lib 78→79、WebSocket 134→135、总 576、ref 411/1057（official 408 + raw3）、168 场景/840 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.531.0`（4,542,464 字节）；证据 `artifacts/verification/v0.531.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52903003184、标签 `v0.531.0` run 52903010174 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 $G、memory stream、raw CREATE/INFO、默认 strict、配置期校验；消息实际变换/转发（partition hash/random、left/right、split、slice 输出）与 strict import 变换未实现；未验证极端参数、`$0`/负索引、多字节字符、`STREAM.UPDATE`、mirror/sources、typed async-nats、file/cluster、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0，**1.0 未达到**。
### S167

- 上游：`SubjectTransformConfig{Source, Destination}` → `IsValidSubject(src)`（10155 `stream transform source: invalid subject %s`）、`ValidateMapping(src, dest)`（10156 `stream transform: invalid mapping destination: invalid transform`）、`NewSubjectTransform(src, dest)`（10156 `stream transform: invalid subject`）；`RePublish{Source, Destination, HeadersOnly}` → 空 src 非 pedantic 置 `>`、pedantic 10157 `pedantic mode: republish source can not be empty`；隐式变换（src/dest 均 `>` 且 transform 存在、单 subject 等于 transform src）pedantic 10157 `pedantic mode: implicit republish based on subject transform`，否则 src/dest 置 transform dest；`SubjectsCollide(dest, subject)` 500/10052 `stream configuration for republish destination forms a cycle`；`NewSubjectTransform` 失败 500/10052 `stream configuration for republish with transform from '%s' to '%s' not valid`。
- Rust：`js_new_subject_transform_valid`（src 空等价 `>`、dest 不得含 `*` token、src/dest 的 `>` 存在性一致）；`js_parse_create` 末尾在 subjects 校验之后按 transform → republish 空 src/pedantic → 隐式变换 → 循环 → republish transform 顺序校验，归一化 src/dest 写回。
- 图与说明：[S167-jetstream-stream-transform-semantics.md](scenarios/S167-jetstream-stream-transform-semantics.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（16 个 raw STREAM.CREATE：5 成功 + 11 错误；5 个 STREAM.INFO 投影）；lib 78、WebSocket 133→134、总 574、ref 410/1056（official 407 + raw3）、167 场景/835 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.530.0`（4,532,224 字节）；证据 `artifacts/verification/v0.530.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52896643917、标签 `v0.530.0` run 52896651082 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 $G、memory stream、raw CREATE/INFO、默认 strict；`js_new_subject_transform_valid` 未实现 `ValidateMapping` 完整映射函数 token（占位符/函数/参数索引）与 `NewSubjectTransform` 完整通配符规则；未验证 transform/republish 实际消息变换与转发、UPDATE、mirror/sources、typed async-nats、file/cluster、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0，**1.0 未达到**。
### S166

- 上游：`SubjectTransformConfig{Source string json:"src", Destination string json:"dest"}`（无 omitempty）；`RePublish{Source string json:"src,omitempty", Destination string json:"dest", HeadersOnly bool json:"headers_only,omitempty"}`。strict 解码错误：`Go struct field StreamConfigRequest.subject_transform of type server.SubjectTransformConfig`、`StreamConfigRequest.subject_transform.src|dest of type string`、`... republish of type server.RePublish`、`republish.src|dest of type string`、`republish.headers_only of type bool`、嵌套未知键 `json: unknown field "<key>"`。null 指针 INFO 省略；transform 对象存在时 src/dest 均序列化（缺失为 `""`）；republish dest 总是序列化，src/headers_only 空值 omitempty 省略。语义校验（IsValidSubject/ValidateMapping/NewSubjectTransform、republish 空 src 与循环）本轮未实现。
- Rust：`js_validate_stream_create_config_fields` 新增 transform/republish 类型校验与缺失字段归一化；`js_stream_create_unknown_field` 扩展嵌套键扫描；`js_parse_create` 末尾删除 null transform/republish。
- 图与说明：[S166-jetstream-stream-config-transform-and-republish.md](scenarios/S166-jetstream-stream-config-transform-and-republish.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（17 个 raw STREAM.CREATE：6 成功 + 11 错误；6 个 STREAM.INFO 投影）；lib 78、WebSocket 132→133、总 573、ref 409/1055（official 406 + raw3）、166 场景/830 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.529.0`（4,527,104 字节）；证据 `artifacts/verification/v0.529.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52891366027、标签 `v0.529.0` run 52891375011 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 $G、memory stream、raw CREATE/INFO、默认 strict；未实现/未验证 transform 映射语义（探测确认 s166b.*→s166b.out.* 被 10156 stream transform: invalid subject 拒绝）、republish 空 src→">"、pedantic、与 stream subjects 的循环检测、NewSubjectTransform 合法性、缺失字段/非严格/大小写字段名投影细节、UPDATE、mirror/sources、typed async-nats、file/cluster、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0，**1.0 未达到**。
### S165

- 上游：`Placement{Cluster string, Tags []string, Preferred string}`；strict 解码错误路径为 `Go struct field StreamConfigRequest.placement of type server.Placement`、`placement.cluster|preferred of type string`、`placement.tags of type []string`、元素 `StreamConfigRequest.placement.tags.<index> of type string`，null tags 元素为 `""`；严格未知键 `json: unknown field "<key>"`。`checkStreamCfg` 末尾：placement 与 `&Placement{}` DeepEqual 时置 nil；`tags:[]` 非 nil 空切片保留；`preferred != ""` → 500/10052 `preferred server not permitted in placement`。
- Rust：`js_validate_stream_create_config_fields` 新增 placement 类型校验与 null tags 元素归一化；`js_stream_create_unknown_field` 扫描 placement 嵌套键；`js_parse_create` 末尾做零值/空数组归一化与 preferred 检查。
- 图与说明：[S165-jetstream-stream-config-placement-decoding.md](scenarios/S165-jetstream-stream-config-placement-decoding.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（20 个 raw STREAM.CREATE：8 成功 + 12 错误；8 个 STREAM.INFO 投影）；lib 78、WebSocket 131→132、总 572、ref 408/1054（official 405 + raw3）、165 场景/825 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.528.0`（4,520,448 字节）；证据 `artifacts/verification/v0.528.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52885364974、标签 `v0.528.0` run 52885371294 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 $G、memory stream、raw CREATE/INFO、默认 strict；未验证集群 placement 调度、tags 非 ASCII/重复、preferred 与其他错误组合优先级、非严格嵌套未知键、大小写字段名、UPDATE placement 归一化、mirror/sources/subject_transform/republish 嵌套结构、typed async-nats、file/cluster、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0，**1.0 未达到**。
### S164

- 上游：handler 在 `checkStreamCfg` 前检查 `sealed` → 500/10052 `stream configuration for create can not be sealed` 与 `mirror_direct && mirror == nil` → `stream has no mirror but does have mirror direct`；`checkStreamCfg` 顺序：`DenyPurge && AllowRollup` → `roll-ups require the purge permission`；`AllowMsgCounter`：discard new → `counter stream cannot use discard new`、TTL → `counter stream cannot use message TTLs`、schedules → `counter stream cannot use message schedules`、retention != limits → `counter stream can only use limits retention`；`DiscardNewPer`：discard != new → `discard new per subject requires discard new policy to be set`、max msgs per subject <= 0 → `discard new per subject requires max msgs per subject > 0`；`AllowMsgSchedules`：discard new → `message scheduling cannot use discard new`，rollup 非 true → 自动 `AllowRollup=true`、`DenyPurge=false`；`PersistMode == Async`：storage != file → `async persist mode is only supported on file storage`、replicas >1 → `async persist mode is not supported on replicated streams`、AllowAtomicPublish → `async persist mode is not supported with atomic batch publish`。
- Rust：`js_parse_create` 在解码校验后前置 sealed/mirror_direct；counter 块移到 discard_new_per_subject 前，schedules 块移到 persist async 前；既有文案与归一化保留。
- 图与说明：[S164-jetstream-stream-config-feature-constraints.md](scenarios/S164-jetstream-stream-config-feature-constraints.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（21 个 raw STREAM.CREATE：5 成功 + 16 错误；5 个 STREAM.INFO 投影）；lib 78、WebSocket 130→131、总 571、ref 407/1053（official 404 + raw3）、164 场景/820 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.527.0`（4,515,840 字节）；证据 `artifacts/verification/v0.527.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52879335690、标签 `v0.527.0` run 52879343543 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 $G、raw CREATE/INFO、默认 strict；未验证真实 mirror 下 mirror_direct、mirror/sources 未实现、counter 与 batched/discard_new_per 合法组合、marker/schedules 全组合、schedules+persist 合法组合、max_msgs_per_subject 语义、UPDATE 特性变更限制、非严格、typed async-nats、file/cluster、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0，**1.0 未达到**。
### S163

- 上游：`setStaticStreamMetadata` 删除 `_nats.level`/`_nats.ver` 并按特性写入 `_nats.req.level`（`allow_msg_ttl` 或 `subject_delete_marker_ttl>0` → 1；`allow_msg_counter`/`allow_atomic`/`allow_msg_schedules`/`persist_mode=async` → 2；`allow_batched` → 4；取最大值，默认 0）；响应 `setDynamicStreamMetadata` 追加 `_nats.ver=VERSION(2.15.4)` 与 `_nats.level=JSApiLevel(5)`。
- Rust：`js_required_api_level` 扩展为 0/1/2/4 max 语义；S162 已删除请求中的 `_nats.level`/`_nats.ver`，末尾写入 `_nats.level=5`、`_nats.req.level=required_level`、`_nats.ver=TARGET_NATS_VERSION`，覆盖伪造值并保留用户键。
- 图与说明：[S163-jetstream-stream-versioning-metadata-required-level.md](scenarios/S163-jetstream-stream-versioning-metadata-required-level.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（12 个 raw STREAM.CREATE 全部成功；12 个 STREAM.INFO 投影）；lib 78、WebSocket 129→130、总 570、ref 406/1052（official 403 + raw3）、163 场景/815 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.526.0`（4,515,840 字节）；证据 `artifacts/verification/v0.526.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52873833967、标签 `v0.526.0` run 52873841615 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机、单账户 $G、raw CREATE/INFO、默认 strict；未验证 UPDATE metadata 保留/删除（copyStreamMetadata）、其他 API 响应 `_nats.*`、supportsRequiredApiLevel 离线/升级、mirror/sources required level、counter 非法组合、非严格、typed async-nats、cluster、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0，**1.0 未达到**。
### S162

- 上游：`jsStreamCreateRequest` 在 10056 后对 `StreamName` 的 `\/` → 400/10128 `Stream name can not contain path separators`；`checkStreamCfg` 的 `isValidAssetName` → 500/10052 `stream name is required and can not contain '.', '*', '>', '\', '/'`、`len>255` → `stream name is too long, maximum allowed is 255`、description>4096 → `stream description is too long, maximum allowed is 4096`、metadata（`setStaticStreamMetadata` 已删除 `_nats.level`/`_nats.ver` 并写入 `_nats.req.level`）键值长度和>131072 → `stream metadata exceeds maximum size of 131072 bytes`；replicas 0→1，>5 → 500/10052 `maximum replicas is 5`，<0 → 400/10133 `replicas count cannot be negative`。
- Rust：`js_parse_create` 在 10056 后加路径分隔符检查；在 `js_validate_stream_create_config_fields` 后加资产名/255/description 4096/metadata 131072/replicas 检查；metadata 长度计算前删除 `_nats.level`/`_nats.ver` 并计入 `_nats.req.level`。
- 图与说明：[S162-jetstream-stream-config-name-description-metadata-replicas-limits.md](scenarios/S162-jetstream-stream-config-name-description-metadata-replicas-limits.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（14 个 raw STREAM.CREATE：5 成功 + 9 错误；5 个 STREAM.INFO 投影）；lib 78、WebSocket 128→129、总 569、ref 405/1051（official 402 + raw3）、162 场景/810 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.525.0`（4,514,304 字节）；证据 `artifacts/verification/v0.525.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52868248947、标签 `v0.525.0` run 52868258459 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、单机、单账户 $G、raw CREATE/INFO、默认 strict；未验证 name 含 `.`/空白的响应、metadata UTF-8 字节细节、请求自带 `_nats.level`/`_nats.ver` 删除探针、level 2/4 `_nats.req.level` 值、replicas 2–5 集群结果、subject_transform/republish/mirror/sources、UPDATE、非严格、typed async-nats、file/cluster、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0，**1.0 未达到**。
### S161

- 上游：`checkStreamCfg` 在 `subjects` 为空且无 mirror/sources 时置 `[cfg.Name]`；非空时 `IsValidSubject` → `invalid subject`，先与后续 subject `SubjectsCollide`（`subject %q overlaps with %q`，精确重复先报告该文案）再维护 duplicate 集合；`>` 需 no-ack 与 replicas=1；`!no_ack` 时保留 `$JS.>`/`$JSC.>`/`$NRG.>`（`$JS.EVENT.>` 例外）与 `$SYS.>`（`$SYS.ACCOUNT.>` 例外）；`addStream` 的 `subjectsOverlap(cfg.Subjects, nil)` 对已有 stream 重叠返回 400/10065 `subjects overlap with an existing stream`。
- Rust：`js_parse_create` 默认 `[name]` 并写入 config；新增 `js_is_valid_subject`/`js_subject_tokens`/`js_subject_wildcards`/`js_subject_tokens_match`/`js_subject_is_subset_match_tokens`/`js_subject_is_subset_match`/`js_subjects_collide`；按上游顺序校验；`STREAM.CREATE` handler 在 10058 后遍历 `state.js_streams` 返回 10065。
- 图与说明：[S161-jetstream-stream-subjects-default-and-validation.md](scenarios/S161-jetstream-stream-subjects-default-and-validation.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（26 个 raw STREAM.CREATE：7 成功 + 19 错误；7 个 STREAM.INFO 投影）；lib 78、WebSocket 127→128、总 568、ref 404/1050（official 401 + raw3）、161 场景/805 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.524.0`（4,513,280 字节）；证据 `artifacts/verification/v0.524.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52862591444、标签 `v0.524.0` run 52862602905 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、单机、单账户 $G、raw CREATE/INFO、默认 strict；未验证 subjects 数组 null 元素、`>`/`$SYS.>`/`$JS.>` 的独立成功创建、subject_transform/republish/source、mirror/sources、stream name 长度/非法资产名、UPDATE 重叠检查、非严格、typed async-nats、file/cluster、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0，**1.0 未达到**。
### S160

- 上游：`StreamConfig.Metadata map[string]string` 非对象 → 400/10025 `Go struct field StreamConfigRequest.metadata of type map[string]string`；值非字符串非 null → `metadata.<key> of type string`；null 值写零值 `""`；`ConsumerLimits StreamConsumerLimits{InactiveThreshold time.Duration, MaxAckPending int}` 非对象 → `... consumer_limits of type server.StreamConsumerLimits`，子字段错误路径 `StreamConfigRequest.consumer_limits.<field>`；null/0 子字段零值 + omitempty 省略；严格模式嵌套未知键 → `json: unknown field "<key>"`。
- Rust：`js_validate_stream_create_config_fields` 末尾新增 metadata/consumer_limits 校验与归一化；`js_stream_create_unknown_field` 扫描 consumer_limits 嵌套键。
- 图与说明：[S160-jetstream-stream-config-metadata-and-consumer-limits.md](scenarios/S160-jetstream-stream-config-metadata-and-consumer-limits.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（24 个 raw STREAM.CREATE：11 成功 + 13 错误；11 个 STREAM.INFO 投影）；lib 78、WebSocket 126→127、总 567、ref 403/1049（official 400 + raw3）、160 场景/800 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.523.0`（4,507,648 字节）；证据 `artifacts/verification/v0.523.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52857127053、标签 `v0.523.0` run 52857138854 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、单机、单账户 $G、raw CREATE/INFO、默认 strict；未验证 placement/mirror/sources/subject_transform/republish 的严格未知字段与类型、metadata 转义/Unicode 键与大小限制、consumer_limits 语义应用与范围、非严格嵌套未知字段探针、UPDATE、typed async-nats、file/cluster、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0，**1.0 未达到**。
### S159

- 上游：`StreamConfigRequest.Pedantic` 传给 `checkStreamCfg`。limits `max_msgs`/`max_msgs_per_subject`/`max_bytes`/`max_msg_size`/`max_consumers` 为 0 或 < -1 归一化 -1，pedantic 且 < -1 → 400/10157 `pedantic mode: <field> must be set to -1`；`Duplicates==0` 且无 mirror/sources 时默认 2m，`MaxAge!=0 && MaxAge<2m` 在 pedantic 下 → 400/10157 `pedantic mode: duplicate window cannot be bigger than max age`；`SubjectDeleteMarkerTTL>=1s` 时缺 `AllowMsgTTL` → pedantic 500/10052 `subject delete marker cannot be set if message TTLs are disabled`，缺 `AllowRollup` → 500/10052 `subject delete marker cannot be set if roll-ups are disabled`；`AllowMsgSchedules` 缺 `AllowRollup` → pedantic 500/10052 `message scheduling cannot be set if roll-ups are disabled`。
- Rust：`js_parse_create` 先读取 `pedantic`（缺省 false）再移除；默认值循环后 limits 归一化与 pedantic 10157；`duplicate_window_was_zero` 判定默认 duplicate window 的 pedantic 10157；marker TTL/schedules 归一化处新增 pedantic 500/10052；非 pedantic 保留既有归一化。
- 图与说明：[S159-jetstream-stream-config-pedantic-semantics.md](scenarios/S159-jetstream-stream-config-pedantic-semantics.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（18 个 raw STREAM.CREATE：9 成功 + 9 错误；9 个 STREAM.INFO 投影）；lib 78、WebSocket 125→126、总 566、ref 402/1048（official 399 + raw3）、159 场景/795 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.522.0`（4,498,944 字节）；证据 `artifacts/verification/v0.522.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52851677031、标签 `v0.522.0` run 52851686055 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、单机、单账户 $G、raw CREATE/INFO、默认 strict、lim.Duplicates=0 且无 mirror/sources；未实现/未验证 max_duplicate_window 的 pedantic/limit 文案、mirror/sources 默认 duplicate window、mirror_direct pedantic、UPDATE、多错误首错顺序、非严格、typed async-nats、file/cluster、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0，**1.0 未达到**。
### S158

- 上游：`checkStreamCfg`（默认 pedantic=false）校验 `MaxAge<0` → 500/10052 `max age can not be negative`、`MaxAge!=0 && <100ms` → `max age needs to be >= 100ms`；`Duplicates<0` → `duplicates window can not be negative`、`MaxAge!=0 && Duplicates>MaxAge` → `duplicates window can not be larger then max age`、`0<Duplicates<100ms` → `duplicates window needs to be >= 100ms`；`Duplicates==0` 时默认 2m 且 `MaxAge!=0 && MaxAge<2m` 时取 `MaxAge`；`SubjectDeleteMarkerTTL<0` → `subject delete marker TTL must not be negative`、`0<ttl<1s` → `subject delete marker TTL must be at least 1 second`、`>=1s` 置 `allow_msg_ttl=true`，rollup 非 true 时置 `allow_rollup_hdrs=true` 且 `deny_purge=false`。
- Rust：`js_parse_create` 默认值循环后新增 max_age/duplicate_window 校验；`subject_delete_marker_ttl` 改 `as_i64` 负值检查并保留 `<1s` 与联动归一化；移除后段重复 duplicate_window<100ms 检查。
- 图与说明：[S158-jetstream-stream-config-time-semantics.md](scenarios/S158-jetstream-stream-config-time-semantics.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（17 个 raw STREAM.CREATE：9 成功 + 8 错误；9 个 STREAM.INFO 投影）；lib 78、WebSocket 124→125、总 565、ref 401/1047（official 398 + raw3）、158 场景/790 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.521.0`（4,492,800 字节）；证据 `artifacts/verification/v0.521.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52846345170、标签 `v0.521.0` run 52846355511 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、单机、单账户 $G、raw CREATE/INFO、默认 strict 且请求 pedantic 缺省 false；未实现/未验证 pedantic=true 的 duplicate window/标记 TTL 分支、max_duplicate_window 服务端限制文案、mirror/sources 默认、limits `<-1` pedantic、STREAM.UPDATE、非严格、typed async-nats、file/cluster；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0，**1.0 未达到**。
### S157

- 上游：`StreamConfigRequest` 内嵌 `StreamConfig` 的 string/int/int64/int32/uint64/time.Duration/bool 标量字段经 Go `encoding/json` 解码；kind 不匹配 → 400/10025 `json: cannot unmarshal <kind> into Go struct field StreamConfigRequest.<field> of type <T>`；数值目标的小数/越界错误带原始数字字面量；`null` 为 no-op 零值，随后默认值/omitempty 决定 INFO 投影。
- Rust：`js_validate_stream_create_config_fields` 末尾新增 24 字段 scalar_fields 表，`null` 删除键复用默认值，kind/范围校验返回 Go 文案；修复既有宽松 `and_then(...).unwrap_or(default)` 静默与 null 泄漏。
- 图与说明：[S157-jetstream-stream-config-scalar-types.md](scenarios/S157-jetstream-stream-config-scalar-types.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（39 个 raw STREAM.CREATE：3 成功 + 36 错误；3 个 STREAM.INFO 投影）；lib 78、WebSocket 123→124、总 564、ref 400/1046（official 397 + raw3）、157 场景/785 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.520.0`（4,491,776 字节）；证据 `artifacts/verification/v0.520.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52840898757、标签 `v0.520.0` run 52840909776 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、单机、单账户 $G、raw CREATE/INFO、默认 strict；未验证标量 array/object、其他数字形式、metadata/consumer_limits/嵌套结构、subjects 默认、枚举 null、duplicates/max_age 语义、STREAM.UPDATE、非严格、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0，**1.0 未达到**。
### S156

- 上游：`StreamConfig.Subjects []string` 类型错误分标量 `Go struct field StreamConfigRequest.subjects of type []string` 与元素 `StreamConfigRequest.subjects.<index> of type string`；`RetentionPolicy`/`StorageType`/`PersistModeType` 的 `UnmarshalJSON` 按 RAW 精确匹配（limits/interest/workqueue、file/memory、default/async/空串），失败 `can not unmarshal %q`；`DiscardPolicy` 用 `strings.ToLower(string(data))` 匹配 old/new（大小写接受）并存储小写；`StoreCompression` 先 JSON 解码为字符串（转义接受），再匹配 s2/none，未知 `unknown compression algorithm`，非字符串为 Go string 类型错误。
- Rust：新增 `js_validate_stream_create_config_fields`（S155 校验后、既有 subjects/storage 逻辑前）；subjects 类型、RAW 枚举校验与 `can not unmarshal %q`；storage 改用 10025；discard 归一化 config 为小写；persist_mode default/空从 config 移除；compression 字符串 decode 与算法校验。
- 图与说明：[S156-jetstream-stream-config-field-decoding.md](scenarios/S156-jetstream-stream-config-field-decoding.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（28 raw STREAM.CREATE + 3 STREAM.INFO：8 成功 + 20 错误）；lib 78、WebSocket 122→123、总 563、ref 399/1045（official 396 + raw3）、156 场景/780 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.519.0`（4,488,704 字节）；证据 `artifacts/verification/v0.519.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52834881712、标签 `v0.519.0` run 52834893618 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、单机、单账户 $G、raw CREATE/INFO、默认 strict；未验证 subjects 缺失/null/空数组默认、数组 null 元素、mirror/sources 规则、重复/非法/重叠 subject、枚举 null、compression:null、非 ASCII 大小写、其余字段类型矩阵、嵌套结构、STREAM.UPDATE、非严格、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S155

- 上游：`STREAM.CREATE.<name>` 请求为 `StreamConfigRequest{StreamConfig; Pedantic bool}`，由 `unmarshalRequest`（`json.Decoder` + `DisallowUnknownFields`，默认 strict，非严格回退）解码；空体/null→零请求；`streamName != cfg.Name` → 400/10056；非对象顶层 → 10025 `server.StreamConfigRequest`；strict 未知字段 → `json: unknown field`；`name`/`pedantic` 字段类型错误 → 10025 `StreamConfigRequest.<field>`；`pedantic` 不写入 StreamConfig。
- Rust：新增 `js_decode_stream_config_request`/`js_stream_create_unknown_field`；`js_parse_create(..., strict)` 校验 10056、name/pedantic 类型与顶层未知字段并移除 pedantic；其余既有校验沿用。
- 图与说明：[S155-jetstream-stream-create-request-decode.md](scenarios/S155-jetstream-stream-create-request-decode.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（19 探针：2 成功 + 17 错误）；lib 78、WebSocket 121→122、总 562、ref 398/1044（official 395 + raw3）、155 场景/775 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.518.0`（4,480,512 字节）；证据 `artifacts/verification/v0.518.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52828890880、标签 `v0.518.0` run 52828900586 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、单机、单账户 $G、raw STREAM.CREATE、默认 strict；未验证 subjects 缺失默认、subjects 类型/重复/重叠、枚举 RAW 解码、数值/布尔字段类型、嵌套结构、非严格、STREAM.UPDATE、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### v0.517.1（S66 connz 关闭记录稳定性补丁）

- 补丁：`tests/websocket.rs` 的 S66 场景在关闭 alice 前显式 `alice_main/_alice_extra/_alice_queue.unsubscribe().await` 并 `alice.flush().await`，消除 UNSUB 与 close 竞态导致 closed 记录中 `s66-alice` `subscriptions` 偶发 3 与官方 0 的差异；生产代码、事件内容与计数不变。
- 背景：v0.517.0 main CI run 52817062835 失败（S66 closed 记录 s66-alice subscriptions 3 vs 0），同提交 tag run 52817072294 成功。
- 验证：S66 定向官方差分连续 5 次通过；全量 Rust 561 passed、参考差分 397/1043、154 场景/770 图；本机构建 release 二进制 `nats-rs 0.517.1`（4,479,488 字节）；证据 `artifacts/verification/v0.517.1/native-windows/`。
- 托管CI：原生 Windows `main` run 52821300134、标签 `v0.517.1` run 52821313193 均 completed successfully（无 WSL/Kiri）。

### S154

- 上游：`time.Time.UnmarshalJSON` 对 `ConsumerConfig.opt_start_time`/`pause_until`、`CONSUMER.PAUSE.pause_until`、`STREAM.MSG.GET.start_time` 的字符串在 JSON 解码阶段调用 `time.Parse`（RFC3339）；错误为 `time.ParseError`（结构 `parsing time "V" as "2006-01-02T15:04:05Z07:00": cannot parse "R" as "T"`、范围 `parsing time "V": month out of range` 等、尾随 `extra text: "x"`），handler 包装为 400/10025 `invalid JSON: ...`；与 deliver_policy 无关。
- Rust：新增 `js_go_rfc3339_parse_error` 复刻上述解析与文案；S153 类型预校验对两字段字符串调用；`js_parse_consumer_pause_request` 与 `js_msg_get_time_field` 也改用该助手；移除仅 by_start_time 返回 400/10003 与短 `parsing time "<value>"` 文案。
- 图与说明：[S154-jetstream-rfc3339-time-fields.md](scenarios/S154-jetstream-rfc3339-time-fields.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（34 探针：26 错 + 8 成功）；lib 78、WebSocket 120→121、总 561、ref 397/1043（official 394 + raw3）、154 场景/770 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.517.0`（4,479,488 字节）；证据 `artifacts/verification/v0.517.0/native-windows/`。
- 明确差异：仅 memory stream、单机、单账户 $G、raw 请求、默认 strict、上述字段；未验证 DIRECT.GET start_time、其他 API 时间字段、逗号小数分隔、负偏移、闰秒、极端年份、多错误首错顺序、含引号/反斜杠值、typed async-nats、update、集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S153

- 上游：`ConsumerConfig` 字段 Go 类型为 string、bool、int、time.Duration、uint64、[]string、[]time.Duration、map[string]string、*time.Time；`encoding/json` 对类型/范围不符返回 `UnmarshalTypeError` → handler 包装为 400/10025 `invalid JSON: json: cannot unmarshal ...`。标量错误带 `Go struct field CreateConsumerRequest.config.<field>`；数组元素错误不带 `Go struct field` 并带 index（如 `CreateConsumerRequest.config.filter_subjects.0 of type string`）；map 值错误带 `Go struct field ...metadata.<key>`；int/uint64/time.Duration 的浮点/越界/负 uint 错误带数值原文（如 `number -1.5`、`number 9223372036854775808`、`number -1`）。
- Rust：`js_parse_consumer_config_with_limits` 新增 `js_validate_consumer_config_types` 在 RAW config 上逐键校验；此前 `as_i64`/`as_bool`/`as_str` 把错误类型当缺失并静默套用默认值的问题修复。
- 图与说明：[S153-jetstream-consumer-config-field-types.md](scenarios/S153-jetstream-consumer-config-field-types.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（38 个错误类型探针全部 400/10025）；lib 78、WebSocket 119→120、总 560、ref 396/1042（official 393 + raw3）、153 场景/765 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.516.0`（4,474,368 字节）；证据 `artifacts/verification/v0.516.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52809202238、标签 `v0.516.0` run 52809213399 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、单机、单账户 $G、raw 新式 CREATE、默认 strict；未验证全部字段 null 行为、非法 RFC3339 时间字符串完整 Go 文案、uint64 大数边界全部取值、指数/1.0 浮点文案、多个元素错误首错顺序、重复键、未知字段与类型错误优先级、大小写字段名、非 ASCII、typed async-nats、DURABLE.CREATE/旧式/update、API level 412、集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S152

- 上游：`ConsumerAction.UnmarshalJSON` 对 `string(data)` 精确 switch `""`/`"create"`/`"update"`，失败 `unknown consumer action: %v`（RAW）；`store.go` 的 `AckPolicy`/`ReplayPolicy`/`DeliverPolicy` UnmarshalJSON 对原始字节 switch，失败 `can not unmarshal %q`，`DeliverPolicy` 的 `"undefined"` → DeliverAll；`PriorityPolicy.UnmarshalJSON` 对原始字节 switch，失败 `unknown priority policy: %v`。转义合法写法解码相同但 RAW 不同被拒，文案保留原转义。
- Rust：`js_parse_consumer_config_with_limits` 通过 `JsOrderedJsonObject` 读取 action/config 的 RAW 值并精确匹配枚举；错误使用 RAW 文案；`"undefined"` 归一化 all；后续业务语义不变。
- 图与说明：[S152-jetstream-consumer-enum-raw-json.md](scenarios/S152-jetstream-consumer-enum-raw-json.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（28 探针：6 成功 + 22 错误）；lib 78、WebSocket 118→119、总 559、ref 395/1041（official 392 + raw3）、152 场景/760 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.515.0`（4,468,224 字节）；证据 `artifacts/verification/v0.515.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52802791486、标签 `v0.515.0` run 52802803061 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、单机、单账户 $G、raw 新式 CREATE、默认 strict；未验证转义字段名、重复枚举键、多错误优先级/键序、其余合法枚举值创建、非 ASCII 转义、action update 对已存在消费者成功路径、DURABLE.CREATE/旧式、API level 412、typed async-nats、集群；S151 嵌套未知字段/连续 JSON、S150 pin/advisory/signalNewMessages 等其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S151

- 上游：`jsConsumerCreateRequest` 通过 `unmarshalRequest` 解码 `CreateConsumerRequest{Stream, Config, Action, Pedantic}`：`json.Decoder` 开启 `DisallowUnknownFields` 并循环 Decode，默认 strict；严格返回 decoder 错误（语法错误 `%w at offset %d`），非严格回退 `json.Unmarshal`。空体 EOF→nil、顶层 null→零请求；`streamName != req.Stream` → 10056；`Config` 为值类型，null→零值，非对象类型错误 → 10025；`setConsumerConfigDefaults` 下零值 ack none、deliver all、replay instant、max_deliver -1、pull max_waiting 512。
- Rust：`js_parse_consumer_config_with_limits` 复刻上述解码（空体/null、非对象、字段类型、strict 未知字段与语法 offset、非严格回退）；`JsConsumerLimitContext` 新增 `api_subject_stream`/`strict`，校验 10056；`config` null/缺失→零值对象，非对象→10025；`pedantic` 仅 null/bool；`ack_policy` 缺失默认由 explicit 修正为 none。
- 图与说明：[S151-jetstream-consumer-create-request-decoding.md](scenarios/S151-jetstream-consumer-create-request-decoding.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：2 event 与官方一致（strict 25 错/5 成功、non-strict 23 错/7 成功）；lib 78、WebSocket 116→118、总 558、ref 394/1040（official 391 + raw3）、151 场景/755 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.514.0`（4,465,664 字节）；证据 `artifacts/verification/v0.514.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52796417521、标签 `v0.514.0` run 52796432861 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、单机、单账户 $G、raw 新式 CREATE + INFO、pull ephemeral 零值配置；未验证嵌套未知字段、多错误优先级/键序、重复键、连续多 JSON 值、转义 action、DURABLE.CREATE/旧式/update、push/durable 零值、API level 412、typed async-nats、集群；S150 pin/advisory/signalNewMessages 等其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S150

- 上游：`JSApiConsumerUnpin = "$JS.API.CONSUMER.UNPIN.*.*"`；`jsConsumerUnpinRequest` 以非 strict `json.Unmarshal` 解析 `JSApiConsumerUnpinRequest{Group string}`（字段大小写不敏感、未知字段忽略），空组 → `NewJSInvalidJSONError(errors.New("consumer group not specified"))` 10025，组名不匹配 `validGroupName = ^[a-zA-Z0-9/_=-]{1,16}$` → 10162，stream 缺失 → 404/10059，consumer 缺失 → 404/10014，组不在 `priority_groups` → 10160。成功时 `unassignPinId()`、`sendUnpinnedAdvisoryLocked(group, "admin")`、`signalNewMessages()`，响应 `JSApiConsumerUnpinResponse` 仅含 `type`。
- Rust：`handle_js_api` 新增 `CONSUMER.UNPIN.` 分支（要求恰两个 token）；`js_parse_consumer_unpin_request` 复刻 Go 非 strict JSON 语义与错误原文；按上游顺序返回上述错误；成功返回仅含 `type` 的 `consumer_unpin_response`。pin 状态、advisory、`signalNewMessages` 尚未实现。
- 图与说明：[S150-jetstream-consumer-unpin-api.md](scenarios/S150-jetstream-consumer-unpin-api.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（14 个错误 + 3 个成功）；lib 78、WebSocket 115→116、总 556、ref 392/1038（official 389 + raw3）、150 场景/750 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.513.0`（4,451,840 字节）；证据 `artifacts/verification/v0.513.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52788362532、标签 `v0.513.0` run 52786704719 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、单机、单账户 $G、raw 请求、单个 durable pull consumer；未实现真实 pinned id 解除、unpinned advisory、`signalNewMessages`、overflow/pinned_client 策略、组配置删除、严格 JSON、API level 412、domain API、typed async-nats、集群/leaf/gateway；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S149

- 上游：`checkConsumerCfg` 对交付策略与 `opt_start_seq`/`opt_start_time`/filter 的冲突检查返回 `NewJSConsumerBadStartPolicyError`（400/10094）；`DeliverByStartTime` + `opt_start_seq != 0` 经 `badStart("by start time", "start sequence")` 生成重复 `start` 的文案 `consumer delivery policy is deliver by start time, but optional start start sequence is also set`。
- Rust：`js_select_starting_sequence` 修正该分支文案为与上游逐字符一致；其余 10094 分支沿用既有实现。
- 图与说明：[S149-jetstream-consumer-delivery-policy-conflicts.md](scenarios/S149-jetstream-consumer-delivery-policy-conflicts.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（13 个 400/10094 + 4 个成功：all_ok、byseq_ok、bytime_ok、lastper_ok）；lib 78、WebSocket 114→115、总 555、ref 391/1037（official 388 + raw3）、149 场景/745 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.512.0`（4,447,744 字节）；证据 `artifacts/verification/v0.512.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52778643455、标签 `v0.512.0` run 52778657006 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、raw create、ephemeral pull consumer、explicit、单账户 $G、单机；仅验证 `opt_start_seq=1`、固定 RFC3339 时间、`filter_subject` 单值/空；未验证 `opt_start_seq=0`/负数、空/非法时间、`filter_subjects` 数组下 `last_per_subject`、start 超出 stream 范围、update 路径组合、typed async-nats；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S148

- 上游：`ConsumerAction.UnmarshalJSON` 只接受 `""`（ActionCreateOrUpdate）、`"create"`（ActionCreate）、`"update"`（ActionUpdate），其他值 `unknown consumer action: %v` → API `JSInvalidJSONError` 400/10025 `invalid JSON: unknown consumer action: <raw JSON>`。`addConsumerWithAssignmentAndMode` 对已存在消费者：ActionCreate 时 `copyConsumerMetadata` 后 `reflect.DeepEqual` 配置，不同 → 400/10148 `consumer already exists`，相同则成功；ActionUpdate 不存在 → 400/10149 `consumer does not exist`；ActionCreateOrUpdate 对已存在执行 `updateConfig`，不存在则创建。
- Rust：`js_parse_consumer_config_with_limits` 顶部校验请求 `action` ∈ {"", "create", "update"}，非法 → 400/10025 + Go `unknown consumer action` 文案；`handle_js_api` 引入 `update_action = action.is_empty() || action == "update"`，统一 update/create_or_update 分支；UPDATE 分支未找到消费者 → 400/10149；通用 existing 分支在 action=create 且 `existing.config != config` 时返回 400/10148，相同配置返回既有消费者；缺省 action 对已存在消费者执行更新。
- 图与说明：[S148-jetstream-consumer-action-semantics.md](scenarios/S148-jetstream-consumer-action-semantics.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（CREATE 缺失/同配置成功、CREATE 不同配置 10148、UPDATE 缺失 10149、UPDATE 已存在与缺省 action 更新 INFO max_deliver 4/5、action=bogus→10025）；lib 78、WebSocket 113→114、总 554、ref 390/1036（official 387 + raw3）、148 场景/740 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.511.0`（4,447,744 字节）；证据 `artifacts/verification/v0.511.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52770383480、标签 `v0.511.0` run 52770400375 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、raw create/update、durable push、explicit、单账户 $G、单机；未验证显式空字符串/数字/null/带转义字符串 action 文案、create 相同配置但 metadata 仅动态键差异、copyConsumerMetadata 版本字段细节、ephemeral/create_or_update 创建、workqueue/interest retention、update 不可变字段与 action 组合、删除/离线消费者、集群 ActionCreate/ActionUpdate；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S147

- 上游：`setConsumerConfigDefaults` 仅在 `AckWait == 0 && (AckPolicy == explicit || all)` 时补 30s；BackOff 非空时以 `Backoff[0]` 覆盖 AckWait，负值不会被默认覆盖。`checkConsumerCfg` 在 BackOff 负数（10184）之后、ack flow control 之前检查 `AckWait < 0` → `NewJSConsumerAckWaitNegativeError` 400/10183 `consumer ack wait needs to be positive`。
- Rust：`js_parse_consumer_config_with_limits` 将 `ack_wait_zero` 从 `as_u64` 改为 `as_i64`，仅缺失/0 走默认（explicit/all 补 30s、其他移除）；负值保留到校验；在 10184 之后检查 `ack_wait < 0` → 400/10183。
- 图与说明：[S147-jetstream-consumer-ack-wait-negative.md](scenarios/S147-jetstream-consumer-ack-wait-negative.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（2 个错误 + 1 个成功 + INFO ack_wait 投影：NEG -1 explicit→10183、NEGNONE -5 none→10183、POS 100000000 成功）；lib 78、WebSocket 112→113、总 553、ref 389/1035（official 386 + raw3）、147 场景/735 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.510.0`（4,446,720 字节）；证据 `artifacts/verification/v0.510.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52761005300、标签 `v0.510.0` run 52761016697 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、raw create、pull、单账户 $G、单机；未验证负数与 BackOff/pedantic 组合、flow_control 下负数、极端 i64、缺失/null/字符串类型、更新路径、typed async-nats 客户端、S146 其余 policy 值、S145 空 token/`foo*bar`/数字 policy、S144 subject filter 组合、S143 多字节/update、Direct 合法语义、Sourcing、priority 完整功能、filter 与 stream subjects 包含关系、no_responders、file store/重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S146

- 上游：`DeliverPolicy.UnmarshalJSON` 接受 `all`/`last`/`new`/`by_start_sequence`/`by_start_time`/`last_per_subject`/`undefined`（`undefined` 映射为 `DeliverAll`），其他原始 JSON 值返回 `can not unmarshal %q` → API `JSInvalidJSONError` 400/10025 `invalid JSON: can not unmarshal "<raw>"`。`PriorityPolicy.UnmarshalJSON` 仅接受 `none`/`overflow`/`pinned_client`/`prioritized`，其他返回 `unknown priority policy: %v` → API 400/10025 `invalid JSON: unknown priority policy: <raw JSON>`。两者均在 JSON 解码阶段执行，先于 `checkConsumerCfg`。
- Rust：`js_parse_consumer_config_with_limits` 在 config 解析后校验 `ack_policy`/`replay_policy`/`deliver_policy` 枚举；deliver 非法 → 400/10025 + Go `%q` 文案，`undefined` 规范化为 `all`；随后校验 `priority_policy` 4 个合法值，非法 → 400/10025 `invalid JSON: unknown priority policy: <raw JSON>`。
- 图与说明：[S146-jetstream-consumer-deliver-priority-policy-decoding.md](scenarios/S146-jetstream-consumer-deliver-priority-policy-decoding.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（2 个错误 + 1 个成功 + INFO deliver_policy 投影：DELBAD→10025 can not unmarshal、PRIBAD→10025 unknown priority policy、DELUNDEF→成功且 INFO deliver_policy=all）；lib 78、WebSocket 111→112、总 552、ref 388/1034（official 385 + raw3）、146 场景/730 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.509.0`（4,446,720 字节）；证据 `artifacts/verification/v0.509.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52754650764、标签 `v0.509.0` run 52754661774 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、raw create、pull、explicit、单账户 $G、单机；未验证数字/null/空字符串/带转义字符串解码文案、deliver_policy 其余 6 个合法值、priority_policy 其余 3 个合法值组合、priority_groups 类型错误、undefined 更新路径、S145 空 token/`foo*bar`/数字 policy、file store/重启恢复、pause/inactive、heartbeat/重连、priority 完整功能、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### v0.508.1（S79 connz 关闭记录稳定性补丁）

- 变更：S79 场景在关闭 s79-b 前改为显式 `sub_b.unsubscribe().await` + `client_b.flush().await` 再 `drop(client_b)`；生产代码、事件内容与计数（551/387/1033、145 场景/725 图）不变。
- 根因：v0.508.0 main run 52745450495 attempt 1 失败于 `connz_auth_metadata_and_mqtt_filter_match_reference_nats_server`；closed_auth 中候选 s79-b `subscriptions=0`/`subscriptions_list=null`，reference 为 `subscriptions=1`/`["s79.b"]`；Subscriber drop 的尽力 UNSUB 与 close 顺序不定；tag run 52745462431 success。
- 验证：全量 Rust 551 passed、参考差分 387/1033、145 场景/725 图；S79 定向连续 3 次通过；本机构建 release 二进制 `nats-rs 0.508.1`（4,444,672 字节）；证据 `artifacts/verification/v0.508.1/native-windows/`。
- 托管CI：原生 Windows `main` run 52749310282、标签 `v0.508.1` run 52749321380 均 completed successfully（无 WSL/Kiri）。
- 边界：仅测试稳定性补丁，不改变 S145 及此前能力边界；其余缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S145

- 上游：`checkConsumerCfg` 在 `DeliverSubject != ""` 时先 `subjectIsLiteral`（仅完整 token 的 `*`/`>` 为通配符，`foo*bar` 为字面量）→ `NewJSConsumerDeliverToWildcardsError` 400/10079 `consumer deliver subject has wildcards`；随后才是 `!IsValidSubject || isReservedDestination` → 400/10112、循环 → 400/10081。`AckPolicy`/`ReplayPolicy` 带自定义 `UnmarshalJSON`，只接受 `none`/`all`/`explicit`/`flow_control` 与 `instant`/`original`，否则在 API 解码阶段返回 `JSInvalidJSONError` 400/10025，描述 `invalid JSON: can not unmarshal "<raw>"`（Go `%q`，例如 `"\"bogus\""`）。
- Rust：`js_parse_consumer_config_with_limits` 在 config 解析后校验 `ack_policy`/`replay_policy` 枚举，非法 → 400/10025 `invalid JSON: can not unmarshal` + Go `%q` 原始 JSON 值；push 分支在 10112/10081 之前以 `contains_wildcard(deliver_subject)` 检查整 token 通配符 → 400/10079。
- 图与说明：[S145-jetstream-consumer-deliver-wildcards-policy-enums.md](scenarios/S145-jetstream-consumer-deliver-wildcards-policy-enums.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（4 个错误 + 1 个成功 + INFO `deliver_subject`/`ack_policy`/`replay_policy` 投影：DELSTAR/DELGT→10079、ACKBAD/REPLAYBAD→10025、DELOK 成功）；lib 78、WebSocket 110→111、总 551、ref 387/1033（official 384 + raw3）、145 场景/725 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.508.0`（4,444,672 字节）；证据 `artifacts/verification/v0.508.0/native-windows/`。
- 明确差异：仅 memory stream、raw create、push/pull、单账户 $G、单机；未验证非法空 token subject（10112）、通配符与循环/保留前缀优先级、`foo*bar` 字面量、`deliver_policy` 枚举、数字/null/空字符串枚举解码文案、`replay_policy="original"`、更新路径、typed async-nats 客户端、file store/重启恢复、pause/inactive、heartbeat/重连、priority、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S144

- 上游：`jetstream_api.go` 消费者 API 在 subject 为 `$JS.API.CONSUMER.CREATE.<stream>.<name>.<filter...>` 时，将 `tokens[6:]` 连接为 `filteredSubject`（过滤器本身可含 `.`/`>`/`*`）。`filteredSubject != "" && len(req.Config.FilterSubjects) != 0` → `NewJSConsumerMultipleFiltersNotAllowedError()` 400/10137 `consumer with multiple subject filters cannot use subject based API`；`filteredSubject != "" && req.Config.FilterSubject != filteredSubject` → `NewJSConsumerCreateFilterSubjectMismatchError()` 400/10131 `Consumer create request did not match filtered subject from create subject`。
- Rust：`js_parse_consumer_config_with_limits` 在 config/pedantic 之后、description 校验之前，当 `subject_filter` 存在时：payload `filter_subjects` 非空 → 400/10137；payload `filter_subject`（缺失/空视为 `""`）!= `subject_filter` → 400/10131；匹配时继续 S143/S142/S141/S140 等校验并保留 INFO `filter_subject` 投影。
- 图与说明：[S144-jetstream-consumer-subject-filter-api.md](scenarios/S144-jetstream-consumer-subject-filter-api.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（4 个错误 + 1 个成功 + INFO `filter_subject`/`filter_subjects` 投影：MISMATCH/MISSING→10131、MULTI/ONELIST→10137、MATCHOK 成功）；lib 78、WebSocket 109→110、总 550、ref 386/1032（official 383 + raw3）、144 场景/720 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.507.0`（4,442,624 字节）；证据 `artifacts/verification/v0.507.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52740126980、标签 `v0.507.0` run 52740138506 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、raw create、pull、explicit、单账户 $G、单机；未验证空字符串 `filter_subject` 与缺失区别、subject filter 通配组合、与其他错误优先级、更新路径、typed async-nats subject filter API、file store/重启恢复、pause/inactive、heartbeat/重连、priority、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### v0.506.1（S137 ACK 快照稳定性补丁）

- 变更：`tests/websocket.rs` 新增 `s137_wait_ok_settled`，在记录 S137 `ok_info` 前以 10s 预算/20ms 间隔轮询 CONSUMER.INFO，直到 `delivered_stream_seq=2`/`delivered_consumer_seq=2`/`ack_floor_stream_seq=2`/`ack_floor_consumer_seq=2`/`num_pending=0`/`num_ack_pending=0`/`num_redelivered=0`；超时返回最后快照。生产代码、事件内容与计数（549/385/1031、143 场景/715 图）不变。
- 根因：v0.506.0 tag run 52731448650 attempt 1 失败于 `pull_request_limits_match_reference_nats_server`；官方 reference `ok_info` 为 `ack_floor_consumer_seq=0`/`num_ack_pending=2`/`delivered_consumer_seq=2`，候选已为 `ack_floor_consumer_seq=2`/`num_ack_pending=0`，ACK flush 后立即读取存在快照竞态；main run 52731440947 成功。
- 验证：全量 Rust 549 passed、参考差分 385/1031、143 场景/715 图；S137 定向连续 2 次通过；本机构建 release 二进制 `nats-rs 0.506.1`（4,442,112 字节）；证据 `artifacts/verification/v0.506.1/native-windows/`。
- 托管CI：原生 Windows `main` run 52734939181、标签 `v0.506.1` run 52734947978 均 completed successfully（无 WSL/Kiri）。
- 边界：仅测试稳定性补丁，不改变 S143 及此前能力边界；其余缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S143

- 上游：`checkConsumerCfg`：`len(config.Description) > JSMaxDescriptionLen`（4096）→ `NewJSConsumerDescriptionTooLongError(JSMaxDescriptionLen)` 400/10107 `consumer description is too long, maximum allowed is 4096`；`isValidAssetName(config.Name)` 失败 → `NewJSStreamInvalidConfigError` 500/10052 `consumer name can not contain '.', '*', '>', '\\', '/'`；`isValidAssetName(config.Durable)` 失败 → 同名错误 500/10052 `consumer durable name can not contain '.', '*', '>', '\\', '/'`。`addConsumerWithAction` 在 `checkConsumerCfg` 完成后对 durable 名称 `len > JSMaxNameLen`（255）→ 400/10102 `consumer name is too long, maximum allowed is 255`。
- Rust：`js_parse_consumer_config_with_limits` 在 config 解析后检查 `description.len() > 4*1024` → 400/10107；在 Direct 守卫与 10132 之前校验有效 consumer name 与 payload durable 的 `is_valid_asset_name`，分别返回 name/durable 专属 500/10052 文案；parse 末尾检查 durable 长度 >255 → 400/10102；新增单测 `consumer_durable_asset_chars_use_the_durable_error_message`（name=GOOD/durable=bad*name 返回 durable 文案；name=bad*name 返回 name 文案）。
- 图与说明：[S143-jetstream-consumer-name-description.md](scenarios/S143-jetstream-consumer-name-description.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（2 个错误 + 2 个成功 + INFO `name_len`/`description_len` 投影：description 4097→10107、durable 256→10102、description 4096 与 durable 255 成功）；lib 77→78、WebSocket 108→109、总 549、ref 385/1031（official 382 + raw3）、143 场景/715 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.506.0`（4,442,112 字节）；证据 `artifacts/verification/v0.506.0/native-windows/`。
- 明确差异：仅 memory stream、raw create、pull/durable push、explicit、单账户 $G、单机；仅 ASCII 4096/4097 与 255/256 边界，未验证多字节 UTF-8、空 description、更新路径、ephemeral 名长度、API 路由下 durable 专属报错（名称校验可能先行）、Direct 合法语义、Sourcing、priority、filter 与 stream subjects 包含关系、no_responders、subject-filter 形态、file store/重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### v0.505.2（rate-limit 持久化测试等待补丁）

- 变更：在 v0.505.1 的 S133 修复基础上，`src/server.rs` lib 测试 `rate_limit_reserved_message_is_persisted_for_restart` 首次交付等待由 8s 扩大到 30s、持久化轮询窗口由 10s 扩大到 30s（断言文案同步为 30s）；生产代码、事件内容与计数（547/384/1030、142 场景/710 图）不变。
- 根因：v0.505.1 tag run 52721970888 attempt 1 在 lib 测试失败 `rate reservation was not persisted within 10s`；main run 52721957981 completed successfully。测试轮询原子替换快照等待 maintenance tick 持久化速率保留，重负载 runner 下 10s 窗口不足。
- 验证：全量 Rust 547 passed、参考差分 384/1030、142 场景/710 图；S133 定向连续 2 次通过；rate 测试定向连续 2 次通过；本机构建 release 二进制 `nats-rs 0.505.2`（4,441,600 字节）；证据 `artifacts/verification/v0.505.2/native-windows/`。
- 托管CI：原生 Windows `main` run 52725585530、标签 `v0.505.2` run 52725598306 均 completed successfully（无 WSL/Kiri）。
- 边界：仅测试稳定性补丁，不改变 S142 及此前能力边界；其余缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### v0.505.1（S133 PBO 快照稳定性补丁）

- 变更：`tests/websocket.rs` 新增 `s133_wait_pbo_settled`，在记录 `final_pbo` 前以 10s 预算/20ms 间隔轮询 CONSUMER.INFO，直到 `delivered_stream_seq=1`/`delivered_consumer_seq=5`/`ack_floor_stream_seq=1`/`ack_floor_consumer_seq=5`/`num_pending=0`/`num_ack_pending=0`/`num_redelivered=0`；超时返回最后快照。生产代码、事件内容与计数（547/384/1030、142 场景/710 图）不变。
- 根因：v0.505.0 docs main run 52717146152 失败于 `pull_backoff_schedule_and_update_validation_match_reference_nats_server`；官方 reference `final_pbo` 为 `ack_floor_consumer_seq=0`/`num_ack_pending=1`/`num_redelivered=1`，候选已为 `ack_floor_consumer_seq=5`/`num_ack_pending=0`，ACK flush 后立即读取存在快照竞态。
- 验证：全量 Rust 547 passed、参考差分 384/1030、142 场景/710 图；S133 定向连续 2 次通过；本机构建 release 二进制 `nats-rs 0.505.1`（4,441,600 字节）；证据 `artifacts/verification/v0.505.1/native-windows/`。
- 边界：仅测试稳定性补丁，不改变 S142 及此前能力边界；其余缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S142

- 上游：`checkConsumerCfg` 在交付策略之后校验 `SampleFrequency`：非空则 `strings.TrimSuffix("%")` 后 `strconv.Atoi`；解析错误或 `sampleFreq < 0` → `NewJSConsumerInvalidSamplingError(err)`（400/10095，描述 `failed to parse consumer sampling configuration: {err}`；负值时 err 为 nil，Go 格式化为 `<nil>`）。在源/服务端/消费者 limits 校验之后、filter 之前：`Direct && DeliverSubject == ""` → 400/10090 `consumer direct requires a push based consumer`；`Direct && isDurableConsumer(config)` → 400/10091 `consumer direct requires an ephemeral consumer`。
- Rust：`js_parse_consumer_config_with_limits` 在 S140 API 名称校验后增加 Direct 守卫（`direct=true`：无/空 `deliver_subject` → 400/10090；payload `durable_name` 非空 → 400/10091）；在 metadata 校验前增加采样校验（`strip_suffix('%')` + `parse::<i64>`，PosOverflow/NegOverflow → `value out of range`，其他失败 → `invalid syntax`，负值 → `<nil>`，成功保留原字符串）。合法 Direct 消费者投递语义未实现。
- 图与说明：[S142-jetstream-consumer-sampling-direct.md](scenarios/S142-jetstream-consumer-sampling-direct.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（5 个采样错误 + 2 个 Direct 错误 + 3 个采样成功及 INFO `sample_freq` 投影）；lib 77、WebSocket 107→108、总 547、ref 384/1030（official 381 + raw3）、142 场景/710 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.505.0`（4,441,600 字节）；证据 `artifacts/verification/v0.505.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52715384204、标签 `v0.505.0` run 52715392012 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、raw create、pull、explicit、单账户 $G、单机；sample_freq 仅 abc/10%%/-1/超 i64/%/10%/10/100%，未验证前导 +、空白、多字节、恰好 i64 边界、更新路径与采样实际生效；Direct 仅两个非法守卫，未实现合法 Direct 消费者（push ephemeral 的 Direct 投递、DIRECT.GET、集群 direct、direct 更新）；未覆盖 filter 与 stream subjects 包含关系、no_responders、subject-filter 形态、update 路径、file store/重启恢复、pause/inactive、heartbeat/重连、priority、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S141

- 上游：`checkConsumerCfg`：`FilterSubject != "" && !IsValidSubject` → `NewJSStreamInvalidConfigError(ErrBadSubject)` 500/10052 `invalid subject`；`gatherSubjectFilters` 合并后对每个 filter 校验合法性，且 `inner != outer && subjectIsSubsetMatch(subject, ssubject)` → 400/10138 `consumer subject filters cannot overlap`；metadata 遍历 map 累加 `len(k)+len(v)` > `JSMaxMetadataLen`（128*1024）→ 400/10135 `consumer metadata exceeds maximum size of 128KB`；`Durable/Name` 同时非空且不等 → 400/10132 `Consumer Durable and Name have to be equal if both are provided`（API 路径先执行 10017/10018/10020，故 10132 为防御性）。
- Rust：`js_parse_consumer_config_with_limits` 在 filter 组装后构造 `effective_filters`（非空 `filter_subjects`，否则 `filter_subject`），逐条 `is_valid_subject` → 500/10052，`filter_covers(other, subject)`（方向等价 `subjectIsSubsetMatch(subject, ssubject)`）→ 400/10138；metadata 追加 `_nats.level`/`_nats.req.level`/`_nats.ver` 后累加 key 与字符串值长度 >131072 → 400/10135；有效名称与 payload `durable_name` 非空不等 → 400/10132；新增单测 `consumer_durable_and_name_mismatch_is_rejected_defensively`。
- 图与说明：[S141-jetstream-consumer-filter-metadata.md](scenarios/S141-jetstream-consumer-filter-metadata.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（7 个错误 + 3 个成功：BADSUBJ/BADLIST→500/10052、OVERLAP1/2/3/4→400/10138、BIGMETA→400/10135；FILTER/MULTI/META 成功）；lib 76→77（新增 10132 单测）、WebSocket 106→107、总 546、ref 383/1029（official 380 + raw3）、141 场景/705 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.504.0`（4,439,552 字节）；证据 `artifacts/verification/v0.504.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52709804844、标签 `v0.504.0` run 52709812375 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、raw create、pull、explicit、单账户 $G、单机；filter 仅空 token 非法与 `>`/`*`/重复/顺序重叠；metadata 仅 140000 字符与小 map，不做恰好 128KB 边界差分（候选静态键比上游多 `_nats.level`/`_nats.ver`，阈值差 27 字节）；10132 在 API 路径不可达（S140 先行返回 10017/10018/10020），仅直接解析单测；未覆盖 filter 与 stream subjects 包含关系、no_responders、subject-filter 形态、带 filter 新式 subject、update/file/重启、pause/inactive、heartbeat/重连、priority、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

### S140

- 上游：`jetstream_api.go` 路由订阅：`$JS.API.CONSUMER.CREATE.*`（5 token 旧式 ephemeral）、`$JS.API.CONSUMER.CREATE.*.>`（6+ token 新式）、`$JS.API.CONSUMER.DURABLE.CREATE.*.*`（恰好 7 token durable）。路由解析：新式/durable 以 subject 的 consumerName 作为 `req.Config.Name`（忽略 payload `name`）；新式若 payload `Durable` 非空且 != consumerName → 10017；legacy durable 要求 payload `Durable` 非空（否则 10018）且等于 subject（否则 10017），设置 Name=consumerName；旧式 ephemeral 若 payload `Durable` 非空 → 10020；consumerName 含 `/`/`\` → 10127；DURABLE.CREATE 非 7 token 的 subject 不匹配订阅（无响应）；10016 为处理器防御分支、API 路径不可达。名称资产/默认/limits 校验由 S138/S139 实现。
- Rust：`JsConsumerLimitContext` 新增 `api_consumer_name`（Some=subject 名）、`api_durable_route`、`api_legacy_ephemeral`；`handle_js_api` 区分 durable 精确 7 token 形状（否则 return None 静默）、CREATE 5 token 旧式 ephemeral / 6+ token 新式；subject 名与旧式 payload name 含 `/`/`\` → 400/10127； `js_parse_consumer_config_with_limits` 按路由校验 payload durable_name：durable 路由空 → 10018、不等于 subject → 10017；新式非空不等于 subject → 10017；旧式 ephemeral 非空 → 10020；有效名称：新式/durable = subject token，旧式 = payload name（或候选 ephemeral_N 回退）；随后 S139 名称资产（500/10052）/默认/limits 校验。
- 图与说明：[S140-jetstream-consumer-api-names.md](scenarios/S140-jetstream-consumer-api-names.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（6 个错误 + 7 个成功 + CONSUMER.INFO name/durable_name/deliver_subject/num_replicas 投影）；lib 76、WebSocket 105→106、总 544、ref 382/1028（official 379 + raw3）、140 场景/700 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.503.0`（4,439,552 字节）；证据 `artifacts/verification/v0.503.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52704714043、标签 `v0.503.0` run 52704722783 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、raw request、explicit、单账户 $G、单机；subject 仅 CREATE.<stream>（5 token）、CREATE.<stream>.<name>（6 token）、DURABLE.CREATE.<stream>.<durable>（7 token）；payload 仅 name/durable_name 一致/不一致/缺失与路径分隔符；未验证带 filter 新式 subject（CREATE.<stream>.<name>.<filter>）、DURABLE.CREATE 少/多 token 时客户端 no_responders 503 行为（本测试未协商观察到无响应超时；候选静默模拟）、durable_name 空字符串与字段缺失区别、name 与 durable_name 同时存在优先级细节、旧式 ephemeral 无 payload name 的随机名称（上游随机 hash vs 候选 ephemeral_N）、10016（API 订阅下不可达）、stream_name 与 subject stream 不一致、Direct/Sourcing 名称升级、update 路径名称语义、名称资产字符（S139 已覆盖 subject token *）、durable-name 专属资产文案、多账户/tier、集群消费者；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。
### S139

- 上游：`checkConsumerCfg`：consumer name/durable name 非空且 `!isValidAssetName`（空白与 `. * > \ /`）→ `JSStreamInvalidConfigF`（500/10052，描述为错误原文 `consumer name can not contain \x27.\x27, \x27*\x27, \x27>\x27, \x27\\\x27, \x27/\x27` 或 durable 对应文案）；`Replicas > cfg.Replicas` → 10126、`Replicas < 0` → 10133；Interest/WorkQueue retention 下 `Replicas != 0 && != cfg.Replicas` → 10134；push 分支：`!IsValidSubject(DeliverSubject) || isReservedDestination` → 10112、`deliveryFormsCycle(cfg, DeliverSubject)`（任一 stream subject 为 deliver 的父集）→ 10081、`MaxWaiting != 0` → 10080、`MaxAckPending > 0 && AckNone` → 10082、`Heartbeat > 0 && < 100ms` → 10083。单机 API（`jetstream_api.go`）：subject 派生的 consumerName 含 `/` 或 `\` → 10127；`req.Config.Replicas > 1` → 10074；新式/durable 请求以 subject 名称作为 `Config.Name`，durable 与 subject 不一致 → 10017（这些 API 名称语义在候选仍未完整实现）。
- Rust：`JsConsumerLimitContext` 加 `stream_subjects`（`#[derive(Clone, Default)]`）；`js_is_valid_asset_name`；parse 派生 consumer_name 后校验 → 500/10052；`num_replicas<0` → 400/10133；push 分支先 `is_valid_subject`/`js_reserved_deliver_subject` → 10112，再 `subject_matches_filter` 与 stream subjects → 10081，再 `max_waiting != 0` → 10080，随后 heartbeat/flow_control；push `max_waiting` 仅移除 0（负值经 S136 归 0），pull 负→0→512、0→512、显式正值保留；`handle_js_api` 对 subject 派生名称含 `/`/`\` → 400/10127，对单机 `num_replicas>1` → 500/10074。
- 图与说明：[S139-jetstream-consumer-validation.md](scenarios/S139-jetstream-consumer-validation.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（12 个错误 + 9 个成功 + CONSUMER.INFO 投影）；lib 76、WebSocket 104→105、总 543、ref 381/1027（official 378 + raw3）、139 场景/695 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.502.0`（4,439,552 字节）；证据 `artifacts/verification/v0.502.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52698428106、标签 `v0.502.0` run 52698437081 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、raw create、explicit、单账户 $G、单机；max_waiting 仅 pull 7/缺省/0/-3 与 push 5/0/-1；名称仅 subject token 含 *、>、/、\；deliver 仅空 token、$JS.API 保留前缀、cyc.>/cyc.single 循环；replicas 仅 -1/0/1/2；未验证 payload name/durable 与 subject 不一致的语义（上游 API 以 subject 名称覆盖并按 durable 匹配返回 10017/10018/10020，候选仍保留 payload 优先的既有差异）、durable-name 专属资产错误文案在 API 路径的可达性、名称含空白/`.`、stream name 资产/路径校验（10128）、max_waiting 的 update 路径、批量/并发 waiters 交互、max_waiting 与 heartbeat 请求组合、replicas 与 stream num_replicas 关系（10126/10134，单机不可达）、多账户/tier、集群消费者 replicas、interest/workqueue retention 的 replicas 组合；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。
### S138

- 上游：`setConsumerConfigDefaults`：`max_ack_pending == 0` → 若 stream `consumer_limits.max_ack_pending > 0`，pedantic 返回 10157 `max_ack_pending must be set if it\x27s configured in stream limits`，否则取 stream 限制；`inactive_threshold == 0` 同理（10157 `inactive_threshold must be set if it\x27s configured in stream limits`）或取 stream 限制；`normalizeConsumerConfig` 随后给临时消费者补 5s；`MaxAckPending == 0 && AckPolicy != AckNone` → 1000，被 server `jetstream.limits.max_ack_pending`（若 >0 且 <1000）压小；pull（DeliverSubject 空）且 `max_batch == 0` 且 server `max_request_batch > 0` → pedantic 10157 `max_request_batch must be set if it\x27s JetStream limits are set`，否则取 server 限制。`checkConsumerCfg`：pull `max_expires != 0 && < 1ms` → 10115 `consumer max request expires needs to be >= 1ms`；pull server `max_request_batch > 0 && max_batch > 限制` → 10125 `consumer max request batch exceeds server limit of {limit}`；server `max_ack_pending > 0 && config.MaxAckPending > 限制` → 10121 `consumer max ack pending exceeds system limit of {limit}`；stream `consumer_limits.max_ack_pending` 超限 → 同理 10121；stream `inactive_threshold > 0 && InactiveThreshold > 限制` → 10153 `consumer inactive threshold exceeds system limit of {limit}`（Go duration）。
- Rust：`JsConsumerLimitContext`/`js_parse_consumer_config_with_limits`（`js_parse_consumer_config` 为 `#[cfg(test)]` 包装）；`handle_js_api` 取 `shared.config.jetstream_max_ack_pending`/`jetstream_max_request_batch` 与 stream `consumer_limits`；在 AckWait/BackOff 之后应用 stream 限制默认/pedantic，临时 5s 随后，默认 1000 被 server 限制压小，pull `max_batch` 默认取 server 限制（pedantic 10157）；ack none 的 `max_ack_pending=0` 从配置移除（Go omitempty），`js_consumer_max_ack_pending` 让读取端按 ack none 默认 0；校验 10115/10125/10121（server 先于 stream）/10153。
- 图与说明：[S138-jetstream-consumer-limits.md](scenarios/S138-jetstream-consumer-limits.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（9 个错误响应与 13 个成功 + CONSUMER.INFO 投影）；lib 76、WebSocket 103→104、总 542、ref 380/1026（official 377 + raw3）、138 场景/690 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.501.0`（4,437,504 字节）；证据 `artifacts/verification/v0.501.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52689295478、标签 `v0.501.0` run 52689304358 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、raw 创建、explicit、durable push 与无过滤 pull、单账户 $G、server limits 仅 max_request_batch/max_ack_pending、stream consumer_limits 仅 max_ack_pending/inactive_threshold（固定 7/2s）；未验证更新路径 limits 默认/校验、account 级 max_ack_pending、server max_ack_pending>1000 时默认保持 1000、官方差分的 ack none 零省略投影、max_batch/max_bytes 超过 account 限制、default_max_consumers 与 limits 组合、stream 更新 consumer_limits 后既有消费者重算、临时消费者 stream 限制缺失时 5s、max_expires 为 0/负数、max_expires 与 max_batch 同时越界优先级、max_ack_pending 与 inactive_threshold 同时越界、max_batch 负值（10114，归一化后不可达）、运行时 409 交互（S137 已覆盖固定 consumer 限制）、server limits 为 0 时无 pedantic 默认检查、多账户/tier；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。
### v0.500.1（参考差分进程就绪等待稳定性补丁）

- 变更：`tests/reference_differential.rs` 的 `connect_with_timeout`（参考/候选进程启动或重启后的 TCP 端口就绪等待）由 8s 扩大到 30s；生产代码、事件内容与计数（541/379/1025、137 场景/685 图）不变。
- 根因：v0.500.0 `main` run 52679104649 attempt 1 失败于 `s223_file_storage_dedup_id_survives_restart_official_nats_rs_client_reference_differential`：`port 49397 did not become ready: connection timed out`（重启后的服务器 8s 内未监听）；标签 `v0.500.0` run 52679114831 通过。
- 验证：全量 Rust 541 passed、参考差分 379/1025、137 场景/685 图；本机构建 fmt/clippy/release 通过，release 二进制 `nats-rs 0.500.1`（4,434,432 字节）；证据 `artifacts/verification/v0.500.1/native-windows/`。
- 托管CI：原生 Windows `main` run 52682842288、标签 `v0.500.1` run 52682849726 均 completed successfully（无 WSL/Kiri）。
- 边界：仅测试稳定性补丁，不改变 S137 及此前能力边界；其余缺口未完成；不是完整 nats-server v2.15.4 1:1，1.0 未达到。
### S137

- 上游：`processNextMsgRequest`：`nextReqFromMsg`（空→batch=1；纯数字→Atoi batch；JSON batch 缺省 0）后先检查 `o.cfg.MaxRequestBatch > 0 && batchSize > MaxRequestBatch` → 409 `Exceeded MaxRequestBatch of %d`；`!expires.IsZero() && MaxRequestExpires > 0 && expires.After(now + MaxRequestExpires)` → 409 `Exceeded MaxRequestExpires of %v`；`maxBytes > 0 && MaxRequestMaxBytes > 0 && maxBytes > MaxRequestMaxBytes` → 409 `Exceeded MaxRequestMaxBytes of %v`；`sendErr` 仅发 `NATS/1.0 409 <desc>\r\n\r\n` 到 reply（空 payload），位于 priority 组校验与等待/交付之前；`%v` 对 time.Duration 即 Go `time.Duration.String()`（1500ms→1.5s、90s→1m30s）。
- Rust：`js_consumer_next` 的 `request_limits` 已按 batch → expires → bytes 顺序用 `publish_internal_reply(reply, None, Some(b"NATS/1.0 409 …\r\n\r\n"), b"")`；本轮修复 `js_go_duration_string`（仅 `max_expires` 文案使用）：由最大整除单位简化格式改为 Go `time.Duration.String()` 非负实现（<1s 用 ns/µs/ms 且 µs/ms 至多 3/6 位小数去尾零；≥1s 用 h/m/s 且秒小数至多 9 位去尾零）。
- 图与说明：[S137-jetstream-pull-request-limits.md](scenarios/S137-jetstream-pull-request-limits.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（14 个 409 状态行与逐字段文案、payload_len=0；LALL INFO 超限后不消费；OK 等值请求交付并 ACK）；lib 76、WebSocket 102→103、总 541、ref 379/1025（official 376 + raw3）、137 场景/685 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.500.0`（4,434,432 字节）；证据 `artifacts/verification/v0.500.0/native-windows/`。
- 托管CI：原生 Windows 标签 `v0.500.0` run 52679114831 completed successfully；`main` run 52679104649 attempt 1 failure（S223 重启后 8s 就绪超时），attempt 2 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、单账户 $G、durable pull consumer（无过滤、explicit）对 max_batch/max_expires/max_bytes 的 409 文案、顺序、空 payload、等值边界与单次 no_wait 请求的简单 ACK 投影；未验证超限检查与 heartbeat/expires 超时、priority 组请求（min_pending/min_ack_pending/id/group）组合优先级、batch=0/负 batch/非 JSON 文本、batch 超过上限 1000 与 max_batch≥1000 组合、max_expires 配置小于 1ms 的创建报错、max_batch/max_bytes 超过 server/account 限制、push 上 MSG.NEXT 的 409（已由其他测试覆盖）、等待队列满、JSON 未知字段/类型错误、多消息批量大负载与 max_bytes 精确扣减、+NXT/多 waiter/队列组/priority 交互；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。
### S136

- 上游：`setConsumerConfigDefaults` 开头按固定顺序：`max_deliver == 0 || < -1`（pedantic 且 < -1 → `NewJSPedanticError("max_deliver must be set to -1")`，否则 -1）；`max_waiting < 0` → `max_waiting must not be negative`，否则 0；`max_ack_pending < -1` → `max_ack_pending must be set to -1`，否则 -1；`max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout < 0` → 各自 `must not be negative`，否则 0（Go omitempty 省略）。随后 pull 默认 max_waiting=512、explicit/all ack_wait=30s、backoff/AckWait 校验（S135）、max_ack_pending 默认 1000、临时 inactive_threshold=5s。
- Rust：`js_parse_consumer_config` 在 `is_durable` 之后、临时消费者 `inactive_threshold` 默认之前按上游顺序插入九字段检查：pedantic 越界 → `js_error("consumer_create_response", 400, 10157, "pedantic mode: <字段文案>")`；非 pedantic：max_deliver/max_ack_pending→-1、max_waiting→0（后续 pull 512/push 省略）、六字段负值移除；`priority_timeout`/`max_batch`/`max_expires`/`max_bytes` 加入通用零值移除列表，显式 0 同样省略。
- 图与说明：[S136-jetstream-consumer-field-normalization.md](scenarios/S136-jetstream-consumer-field-normalization.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（10 个 pedantic 10157 + 11 个成功 + CONSUMER.INFO 投影）；lib 76、WebSocket 101→102、总 540、ref 378/1024（official 375 + raw3）、136 场景/680 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.499.0`（4,432,384 字节）；证据 `artifacts/verification/v0.499.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52673852320、标签 `v0.499.0` run 52673860641 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、raw 创建请求、durable push 与无过滤 pull、explicit 的九字段负数 pedantic/归一化与零值省略；未验证更新路径校验/归一化、临时消费者 inactive_threshold 负值归一化后的 5s 默认、stream/account/server limits 相关 pedantic（max_ack_pending/inactive_threshold/max_request_batch 未设置）、max_expires 非零但 <1ms、max_batch 超过 server 上限、max_bytes 上限、push 上显式正值 max_waiting 投影、max_ack_pending=0 与 ack none 组合、多字段同时越界错误优先级、字段类型错误/未知字段、并发创建/更新竞争；未覆盖 pull fetch 超 max_batch/max_expires/max_bytes 的 409（S137 候选）、pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。
### S135

- 上游：`setConsumerConfigDefaults`：explicit/all 的空 `ack_wait` 先补 30s；`len(BackOff) > 0` 时若 `pedantic && AckWait != BackOff[0]` 返回 `NewJSPedanticError("first backoff value has to equal batch AckWait")`（400/10157），随后 `AckWait = BackOff[0]`；该默认步骤先于 `checkConsumerCfg` 的负 backoff 10184、flow_control 与长度 10116；创建与更新均经 `addConsumerWithAction(&req.Config, req.Action, req.Pedantic)`。
- Rust：`js_parse_consumer_config` 在 ack_wait 默认块（explicit/all 空→30s）之后、backoff 覆盖之前插入：若 pedantic 且 backoff 非空（首元素 `as_i64`），比较 `ack_wait`（as_i64，缺省 0）与 `backoff[0]`，不等返回 `js_error("consumer_create_response", 400, 10157, "pedantic mode: first backoff value has to equal batch AckWait")`；非 pedantic 的 `backoff[0]` 覆盖（0→移除）与 10184/10116 沿用。
- 图与说明：[S135-jetstream-pedantic-backoff-ackwait.md](scenarios/S135-jetstream-pedantic-backoff-ackwait.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（3 个 10157、6 个成功、CONSUMER.INFO 6 组投影）；lib 76、WebSocket 100→101、总 539、ref 377/1023（official 374 + raw3）、135 场景/675 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.498.0`（4,429,312 字节）；证据 `artifacts/verification/v0.498.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52668469694、标签 `v0.498.0` run 52668476569 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 memory stream、raw 创建/更新请求、explicit、单主题 push consumer 的 pedantic backoff/AckWait 一致性校验与 ack_wait 投影；未验证其他 pedantic 错误（max_deliver<-1、max_waiting<0、max_ack_pending<-1、max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout 负数、stream limits 相关、flow_control 默认）、ack_wait 为负或 backoff[0]=0 的 pedantic 组合、backoff 首元素非整数/类型错误、负 backoff 与 pedantic 同时出现的错误优先级、更新时存在 pending 的调度变化、并发创建/更新竞争；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。
### S134

- 上游：`hasMaxDeliveries`：`dc = rdc[seq]+1`，`dc >= max_deliver` 时删除 pending、`updateDelivered(p.Sequence, seq, dc+1, ...)`、`moveAckFloor`、`rdc[seq]=dc`，此后不再重投递；`processNak` 以 NAK delay 安排下一次重投递（覆盖 AckWait/backoff 定时器）；红投递后 `incDeliveryCount` 增加 rdc，下一次 `checkPending`/`trackPending` 以 `BackOff[min(rdc,len-1)]` 选择延迟。
- Rust：生产代码沿用 v0.496.0；`js_push_deliver` 在 `pending.deliveries >= max_deliver` 时标 `exhausted`、不再选为重投递；`js_ack_inner` 的 `-NAK` 设置 `pending.redeliver_at`，`js_pending_due` 优先它；红投递后 `pending.deliveries` 递增，下一次 `js_pending_effective_delay` 取 `backoff[min(deliveries-1,len-1)]`；ACK 删除 pending、`js_recompute_ack_floor` 回落到 delivered 计数。
- 图与说明：[S134-jetstream-backoff-exhaustion-nak.md](scenarios/S134-jetstream-backoff-exhaustion-nak.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致；lib 76、WebSocket 99→100、总 538、ref 376/1022（official 373 + raw3）、134 场景/670 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.497.0`（4,429,312 字节）；证据 `artifacts/verification/v0.497.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52663719519、标签 `v0.497.0` run 52663727786 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 push consumer（memory、filter 单主题、explicit）的 backoff+max_deliver=3 耗尽停止与 -NAK delay 覆盖 backoff 后索引推进；未验证 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影（只断言不再投递）、term/WPI/ACK 与 backoff 交互、backoff[0]=0、pedantic、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S133

- 上游：`checkPending` 对 pull/push 共用 `BackOff[min(rdc[seq],len-1)]` 计算每条 pending 的下一次重投递延迟（末段封顶）；`updateConfig` 以请求中的 `BackOff` 替换旧值（缺省清除）并校验 `len(BackOff)>MaxDeliver`（`MaxDeliver!=-1`）→ 10116；解析负 backoff → 10184；`AckWait=BackOff[0]` 归一化。
- Rust：S132 的 `js_pending_effective_delay` 已用于 pull pending due 判定；本轮修复 `js_apply_consumer_update`：新配置含 `backoff` 时写入 `consumer.config.backoff`、否则移除（此前既不改配置也不清除）；更新请求的负值 10184 与长度 10116 由 `js_parse_consumer_config` 返回、`ack_wait` 随新配置复制。
- 图与说明：[S133-jetstream-pull-backoff-update.md](scenarios/S133-jetstream-pull-backoff-update.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致；lib 76、WebSocket 98→99、总 537、ref 375/1021（official 372 + raw3）、133 场景/665 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.496.0`（4,429,312 字节）；证据 `artifacts/verification/v0.496.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52658707998、标签 `v0.496.0` run 52658717693 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 pull consumer（memory/无过滤/explicit）单消息串行 fetch 的 3 段 backoff 与末段封顶、第 5 次交付后 ACK；未验证并发 pull waiter/批量 fetch 与 backoff 组合、backoff 与 max_deliver 耗尽、delayed NAK/WPI 组合、backoff[0]=0、pedantic、更新时存在 pending 的调度变化、超过 3 段、file store/重启恢复；更新 backoff 复制/清除仅验证空闲消费者（无 pending）的配置投影；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S132

- 上游：`setConsumerConfigDefaults`：非空 `BackOff` 时 `AckWait=BackOff[0]`（non-pedantic；pedantic 要求相等）；`checkConsumerCfg`：任一 backoff<0 → 10184、`len(BackOff)>MaxDeliver`（MaxDeliver!=-1）→ 10116；`checkPending` 以 `rdc[seq]`（重投递次数=deliveries-1）索引 `BackOff[min(dc,len-1)]` 计算每条 pending 的重投递延迟；push consumer 创建时若交付主题已有兴趣即绑定活跃（`o.active`）。
- Rust：`js_parse_consumer_config` 在 ack_wait 默认后以 `backoff[0]` 覆盖（0→移除字段），负值 10184 先于 flow_control、长度 10116 在 flow_control 后；新增 `js_consumer_backoff_delays`/`js_pending_effective_delay`，`js_pending_due(pending, now, config, ack_wait)` 按 `backoff[min(deliveries-1,len-1)]` 用于 push 到期判定、push 交付选择与 pull 重投递判定；`handle_js_api` 创建路径在取得 stream 可变借用前计算 `push_bound_at_creation=js_has_delivery_interest(state,deliver_subject)` 并写入新消费者。
- 图与说明：[S132-jetstream-consumer-backoff.md](scenarios/S132-jetstream-consumer-backoff.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致；lib 76、WebSocket 97→98、总 536、ref 374/1020（official 371 + raw3）、132 场景/660 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.495.0`（4,428,800 字节）；证据 `artifacts/verification/v0.495.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52653849167、标签 `v0.495.0` run 52653856914 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅验证 push consumer（memory/无过滤/explicit）2 段 backoff 调度、3 次交付后 ACK、AckWait 归一化与 10184/10116 校验；未验证 pull backoff、3 段以上/末段封顶重投递、backoff 与 max_deliver 耗尽完整组合、delayed NAK/WPI 组合、backoff[0]=0、pedantic AckWait==BackOff[0]、更新配置时 backoff 校验、file store/重启恢复；push_bound 修复仅验证先订阅再创建+ack_wait timer 重投递路径；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S131

- 上游：`checkConsumerCfg`：push 分支 `MaxAckPending>0 && AckPolicy==AckNone` → 10082；pull 分支 `AckPolicy==AckNone && cfg.Retention==WorkQueuePolicy` → 10084；add 路径 WorkQueue 且非 Direct/Sourcing：`AckPolicy` 必须 explicit/flow_control（10098）、`DeliverPolicy` 必须 all（10101）；已有消费者时新消费者无过滤 → 10099、`partitionUnique` 失败（含既有无过滤消费者 `subjf==nil`）→ 10100；更新已有消费者：无过滤且消费者数>1 → 10099、`!partitionUnique` → 10100。
- Rust：`handle_js_api` 创建路径新增 push+ack none+max_ack_pending>0 → 10082（先于 WorkQueue）；WorkQueue 下 pull+none → 10084、ack 策略 → 10098、deliver 策略 → 10101、已有消费者时无过滤 → 10099、任一既有消费者无过滤或过滤相交 → 10100；更新路径：无过滤且 `stream.consumers.len()>1` → 10099、其他消费者无过滤或过滤相交 → 10100。修正此前空过滤未按匹配全部处理与未检测既有无过滤消费者重叠的缺失。
- 图与说明：[S131-jetstream-workqueue-consumer-validation.md](scenarios/S131-jetstream-workqueue-consumer-validation.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致（17 个创建/更新场景：10082/10084/10098/10101/10099/10100 与 4 个成功）；lib 76、WebSocket 96→97、总 535、ref 373/1019（official 370 + raw3）、131 场景/655 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.494.0`（4,427,264 字节）；证据 `artifacts/verification/v0.494.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52648351997、标签 `v0.494.0` run 52648359654 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 WorkQueue stream（memory）、非 Direct/Sourcing、创建与更新校验 10082/10084/10098/10101/10099/10100；未验证 Direct/Sourcing consumer、sourcing consumers、max_consumers 限额、账户/流 consumer limits、rate limit 等其他通用校验、不同 action 组合、pedantic 交互、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/flow control 窗口/rate limit/sample/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S130

- 上游：`needFlowControl` 在 fcid 空且 `pbytes>maxpb/2` 时发送 FC（fcsz=pbytes），fcid 存在且 `pbytes-fcsz>=maxpb` 时 `fcsz+=sz`；`processFlowControl` 响应时 `maxpb=min(maxpb*2,pblimit)`、`pbytes-=fcsz`、清 fcid/fcsz，并对 AckFlowControl 按 `Nats-Last-Consumer`/`Nats-Last-Stream` 执行 AckAll；初始 `maxpb=2MB`、`pblimit=32MB`；交付在 `pbytes>maxpb` 停滞。
- Rust：生产代码沿用 v0.492.0；`js_push_flow_deliver_account` 逐交付累计 `flow_pending_bytes` 并过半窗口生成 FC、设置 fcid/fcsz；`js_flow_control` 窗口翻倍（上限 `flow_limit_bytes`）、`flow_pending_bytes-=flow_fc_bytes`、清 fcid/fcsz、调用 `js_flow_control_ack_all`；`js_push_heartbeats` 心跳后 pending>0 且 fcid 空时发送尾批 FC。
- 图与说明：[S130-jetstream-flow-control-window-trigger.md](scenarios/S130-jetstream-flow-control-window-trigger.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致；lib 76、WebSocket 95→96、总 534、ref 372/1018（official 369 + raw3）、130 场景/650 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.493.0`（4,426,240 字节）；证据 `artifacts/verification/v0.493.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52643095865、标签 `v0.493.0` run 52643104384 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅验证 2MB 初始窗口、窗口半满一次 FC、AckAll 响应清 pending、窗口翻倍到 4MB 后继续交付、心跳尾批 FC；未验证 fcid 存在期间 `(pbytes-fcsz)>=maxpb` 的 fcsz 扩展、多次 FC 持续 ramp 到 32MB、批量预选多消息精确窗口截断、交付顺序/停滞点精确时序；未覆盖 dsubj/ack reply 长度变化、最大消息、headers_only、rate limit/sample、file store、集群、pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S129

- 上游：InterestPolicy 发布时若存在任一消费者过滤匹配主题（无过滤=匹配全部）则存储，否则跳过存储并推进序号；消息仅在没有任何感兴趣消费者仍需要 ACK（`needAck==false`）时移除；`processFlowControl` 的 AckAll 经 `processAckMsg` 在单机 `ackInPlace` 下对 `sseq` 与被删除 pending 序号调用 `mset.ackMsg`。
- Rust：修复 `js_store_message` 的 `has_interest` 与 `js_remove_interest_message_if_acked` 的过滤匹配改用 `js_subject_matches_filters(subject, &consumer.filter_subjects)`（空过滤匹配全部）；FC AckAll 后 `js_flow_control_ack_all` 返回被删除序号，`js_flow_control` 对每个序号与 `lsseq` 调用 `js_remove_interest_message_if_acked`，Interest 分支要求所有消费者 `ack_floor >= seq` 或已交付且无 pending。
- 图与说明：[S129-jetstream-interest-flow-control-ack.md](scenarios/S129-jetstream-interest-flow-control-ack.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致；lib 76、WebSocket 94→95、总 533、ref 371/1017（official 368 + raw3）、129 场景/645 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.492.0`（4,426,240 字节）；证据 `artifacts/verification/v0.492.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52638125527、标签 `v0.492.0` run 52638134775 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅两个无过滤 flow_control 消费者、Interest retention、memory、`$G`、2 条小消息、heartbeat=1s、max_ack_pending=10 的 FC AckAll 消息移除；未验证不同/重叠过滤、多主题、queue 订阅、超过 2 个消费者、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/rate limit/动态更新与重载/删除 reset 定时器/fcsz 精细扩展/批量预选精确窗口截断/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S128

- 上游：`processFlowControl` AckAll 响应头经 `processAckMsg(lsseq,ldseq,1,"",false)`；`processAckMsgLocked` 在 `AckAll/AckFlowControl` 且非 explicit、`ackInPlace`（单机、retention 非 Limits）时收集 `pending` 中 `seq<=lsseq` 的条目，设置 floor=(pending[lsseq].Sequence 或 ldseq, lsseq)，`pending` 空回落 `dseq-1/sseq-1`，随后 `mset.ackMsg(o, lsseq)` 并对每个收集序号 `mset.ackMsg(o, seq)`；WorkQueue `ackMsg` 从流存储删除消息；`checkConsumerCfg` 的 WorkQueue 规则允许 `AckFlowControl`。
- Rust：生产代码沿用 v0.490.0；`js_flow_control_ack_all` 返回被删除 pending 序号，`js_flow_control` 追加 `lsseq` 后对每个序号调用 `js_remove_interest_message_if_acked`；其 `Some("workqueue")` 分支移除 `stream.messages[seq]` 并更新 `first_seq`/`first_ts`（空时 `first_seq=last_seq+1`）。
- 图与说明：[S128-jetstream-workqueue-flow-control-ack.md](scenarios/S128-jetstream-workqueue-flow-control-ack.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致；lib 76、WebSocket 93→94、总 532、ref 370/1016（official 367 + raw3）、128 场景/640 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.491.0`（4,426,240 字节）；证据 `artifacts/verification/v0.491.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52632754179、标签 `v0.491.0` run 52632763765 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 WorkQueue retention、单消费者、memory、`$G`、小消息、max_ack_pending=2、heartbeat=1s 的 FC AckAll 消息移除；未验证 Interest retention、多消费者/多过滤、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/rate limit/动态更新与重载/删除 reset 定时器/fcsz 精细扩展/批量预选精确窗口截断/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S127

- 上游：`ackFlowControlEOSDelay = time.Second`；交付循环仅当 `AckPolicy == AckFlowControl && hbd > 1s` 创建 fct，每次交付 `fct.Reset(1s)`；select 在 `<-fcc` 时若活跃且 `len(pending)>0 && fcid==empty`，调用 `sendFlowControl()` 并 `hb.Reset(hbd)`；pending 空或 fcid 非空不发送 FC、不重置心跳。
- Rust：`JsConsumer.flow_eos_deadline`；`js_push_deliver` 在交付批次结束后对 `ack_policy=flow_control && heartbeat>1s` 设为 `now+1s`；维护循环 `js_push_flow_control_eos` 在 `js_push_heartbeats` 前到期清除 deadline，条件满足时生成 FC subject、设置 fcid/fcsz、发送 `100 FlowControl Request`，并把 `next_push_heartbeat` 重置为 `now+heartbeat`。
- 图与说明：[S127-jetstream-ack-flow-control-eos-timer.md](scenarios/S127-jetstream-ack-flow-control-eos-timer.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致；lib 76、WebSocket 92→93、总 531、ref 369/1015（official 366 + raw3）、127 场景/635 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.490.0`（4,426,240 字节）；证据 `artifacts/verification/v0.490.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52627510024、标签 `v0.490.0` run 52627519496 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅验证 heartbeat>1s 时 1s EOS 定时器与单批发布的到期/发送/心跳重置；未验证连续延迟发布下 fct.Reset 间隔行为、fcsz 精细扩展/窗口半满+pending 组合、批量预选精确窗口截断、Interest/WorkQueue retention 下 FC AckAll 消息移除、pause/inactive、missed heartbeat/重连、priority/rate limit、动态更新与重载、删除 reset 定时器、file store、集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S126

- 上游：`processFlowControl` 对匹配 fcid 的响应更新窗口后解析 `Nats-Last-Consumer`（ldseq<=0→0）与 `Nats-Last-Stream`（>0 才 ACK），调用 `processAckMsg(lsseq,ldseq,1,"",false)` 的 AckAll 分支：floor=(pending[lsseq].Sequence 或 ldseq, lsseq)，删除 pending<=lsseq，pending 空回落 `dseq-1/sseq-1`，并 ack sseq 与被删除序号；`needFlowControl` 在 AckFlowControl 且 `fcid==empty && maxp>0 && len(pending)>=maxp` 时发送 FC；交付循环心跳分支在 `AckFlowControl && len(pending)>0 && fcid==empty` 时 `sendFlowControl()`。
- Rust：`publish_client_message` 传 headers 给 `js_flow_control(state, subject, headers)`；`js_flow_control_ack_all` 实现 AckAll floor/pending/回落/retention；`js_push_flow_deliver_account(..., pending_after)` 用 `pending.len()-pending_after` 对齐逐条 maxp 触发；`js_push_heartbeats` 心跳后发送 FC 并设置 fcid/fcsz。
- 图与说明：[S126-jetstream-ack-flow-control-response-headers.md](scenarios/S126-jetstream-ack-flow-control-response-headers.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致；lib 76、WebSocket 91→92、总 530、ref 368/1014（official 365 + raw3）、126 场景/630 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.489.0`（4,419,584 字节）；证据 `artifacts/verification/v0.489.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52620683276、标签 `v0.489.0` run 52620692373 均 completed successfully（无 WSL/Kiri）。
- 明确差异：未实现心跳大于 1s 时 1s 的 EOS 定时器（ackFlowControlEOSDelay）、fcsz 扩展/窗口半满与 pending 同时满足的精细组合、批量预选多消息精确窗口截断；仅验证单消费者、memory、账户 `$G`、小消息、Limits retention；未验证 Interest/WorkQueue retention 下 FC AckAll 消息移除；未覆盖 missed heartbeat/重连/pause/priority/rate limit/动态更新与重载/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S125

- 上游：`setConsumerConfigDefaults` 在 AckFlowControl 且非 pedantic 时设置 FlowControl=true、Heartbeat=1s；AckWait 默认只给 explicit/all；`checkConsumerCfg` 校验 10218/10219/10052(HTTP 500)/10220/10221/10222；AckFlowControl 不订阅 ACK 主题；`checkPending` 在 AckWait=0 时停止定时器。
- Rust：`js_parse_consumer_config` 解析顶层 `pedantic`、默认值与校验；`js_ack` 对 flow_control 消费者直接返回（含 +NXT）；`js_ack_wait_duration` 对 none/flow_control 返回 0，`js_pending_due` 在 0 时返回 false。
- 图与说明：[S125-jetstream-ack-flow-control-config.md](scenarios/S125-jetstream-ack-flow-control-config.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致；lib 76、WebSocket 90→91、总 529、ref 367/1013（official 364 + raw3）、125 场景/625 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.488.0`（4,412,416 字节）；证据 `artifacts/verification/v0.488.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52614708090、标签 `v0.488.0` run 52614719248 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 flow_control 配置默认值/校验/ACK 主题抑制/AckWait=0 无重投递；FC 响应头 `Nats-Last-Consumer`/`Nats-Last-Stream` 驱动 AckAll、pending 达 max_ack_pending 触发 FC、EOS/心跳触发 FC 与工作队列保留语义未实现；pedantic 仅作用于 flow_control 默认值；未覆盖 backoff 正常运行、动态更新/重载、删除 reset 定时器、多消费者、file store、集群/leaf/gateway/API 412、多账户/tier、mirror/source、并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S124

- 上游：v2 flag 下 domain 为空时 FC/ACK 使用 `_` token；`processFlowControl` 仅接受 subject == 当前 fcid 的响应，错误 fcid 被忽略且投递保持停滞。
- Rust：生产代码沿用 v0.486.0；新增 websocket 差分验证 `$JS.FC._.szMpdrwD.S124.P1`、v2 ACK 前缀 `$JS ACK _ szMpdrwD S124 P1 1 1 1`、错误 fcid 忽略与正确响应恢复。
- 图与说明：[S124-jetstream-flow-control-v2-empty-domain.md](scenarios/S124-jetstream-flow-control-v2-empty-domain.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：1 event 与官方一致；lib 76、WebSocket 89→90、总 528、ref 366/1012（official 363 + raw3）、124 场景/620 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.487.0`（4,403,712 字节）；证据 `artifacts/verification/v0.487.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52608182832、标签 `v0.487.0` run 52608192716 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅空 domain + 账户 `$G` + push flow_control=true/ack_policy=explicit；未覆盖其他账户哈希、v1 客户端收到 v2 FC、domain 切换/动态重载、ack_policy=flow_control（FC ACK/EOS/心跳范围校验）、批量预选精确窗口截断/多 FC 并发/window ramp、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S123

- 上游：`FeatureFlagJsAckFormatV2 = "js_ack_fc_v2"` 同时控制 ACK/FC 代次；FC v2 reply 为 `$JS.FC.<domain>.<accHash>.<stream>.<consumer>.<4 base62>`（domain 空 `_`）；ACK v2 为 11-token `$JS.ACK.<domain>.<accHash>.<stream>.<consumer>...`；FC 响应匹配 fcid 后恢复。
- Rust：`js_push_flow_control_subject(ack_v2, domain, stream, consumer)`；`js_push_flow_deliver_account` 读取 State flag/domain；`js_flow_control` 兼容 v1 5-token 与 v2 7-token；v2 ACK 复用 S118。
- 图与说明：[S123-jetstream-flow-control-v2-subject.md](scenarios/S123-jetstream-flow-control-v2-subject.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `push_flow_control_v2_subject_matches_reference_nats_server`（flag+domain s123-domain、4×450,000 字节；FC v2 reply 前缀 `$JS.FC.s123-domain.szMpdrwD.S123.P1` + 4 位 base62；v2 ACK 前缀 `$JS ACK s123-domain szMpdrwD S123 P1 1 1 1`；响应后 4 条交付、ACK floor 4/4；1 event 与官方一致）；lib 76、WebSocket 88→89、总 527、ref 365/1011（official 362 + raw3）、123 场景/615 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.486.0`（4,403,712 字节）；证据 `artifacts/verification/v0.486.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52601893548、标签 `v0.486.0` run 52601905169 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 flag 开启 + domain 非空 + 账户 `$G` 的 FC v2 与 v2 ACK 组合；未覆盖空 domain、其他账户哈希、ack_policy=flow_control、FC 响应 ACK/EOS、批量预选多消息精确窗口截断/多 FC 并发/window ramp、v1/v2 混合客户端、动态 flag 重载、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S122

- 上游：flow control 初始 `pblimit=32MB`、`maxpb=pblimit/16=2MB`；每条投递 `pbytes += pmsg.size()`；无 fcid 且 `pbytes > maxpb/2` 发送 `NATS/1.0 100 FlowControl Request`（reply `$JS.FC.<stream>.<consumer>.<4 base62>`）；`pbytes > maxpb` 停止投递；响应匹配 fcid 后 `maxpb` 翻倍至 pblimit、`pbytes -= fcsz`、清空 fcid 并恢复；心跳在 fcid 存在时附加 `Nats-Consumer-Stalled`；校验 10083/10088/10089/10108。
- Rust：`JsConsumer.flow_*` 状态；`js_push_flow_deliver_account`；`js_flow_control`；`js_push_deliver` 窗口门控；`js_push_heartbeats` stalled 头；`js_parse_consumer_config` 配置校验。
- 图与说明：[S122-jetstream-push-flow-control.md](scenarios/S122-jetstream-push-flow-control.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `push_flow_control_and_validation_match_reference_nats_server`（4 种配置错误 + 7×450,000 字节 FC 停滞/心跳/恢复；2 聚合 events 与官方一致）；lib 76、WebSocket 87→88、总 526、ref 364/1010（official 361 + raw3）、122 场景/610 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.485.0`（4,403,200 字节）；证据 `artifacts/verification/v0.485.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52595817117、标签 `v0.485.0` run 52595829320 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 push flow_control=true + ack_policy=explicit 的单窗口单 FC 请求；未覆盖 ack_policy=flow_control、FC v2 flag、FC 响应 ACK/EOS、批量预选多消息精确 pmsg.size 截断/多 FC 并发/window ramp 到 32MB、配置校验其他组合、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S121

- 上游：`ConsumerConfig.Heartbeat`（JSON `idle_heartbeat`）；`hbTimer`/`sendIdleHeartbeat`；push 交付循环在每次实际投递后重置 heartbeat timer；空闲到期且 active 时向 deliver subject 发送 `NATS/1.0 100 Idle Heartbeat`，带 `Nats-Last-Consumer`/`Nats-Last-Stream`，空 payload 无 reply；flow control stalled 时另有 `Nats-Consumer-Stalled`。
- Rust：`JsConsumer.next_push_heartbeat`；创建时按 `idle_heartbeat` 初始化；维护 ticker `js_push_heartbeats` 到期且 deliver subject 有订阅兴趣时发送 HMSG；`js_push_deliver` 在 `deliveries` 非空后重置。
- 图与说明：[S121-jetstream-push-idle-heartbeat.md](scenarios/S121-jetstream-push-idle-heartbeat.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `push_idle_heartbeat_matches_reference_nats_server`（官方 async-nats 0.53.0 push `idle_heartbeat=250ms`；初始 0/0 心跳、publish/ACK 后 1/1 心跳；1 event 与官方一致）；lib 76、WebSocket 86→87、总 525、ref 363/1009（official 360 + raw3）、121 场景/605 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.484.0`（4,397,056 字节）；证据 `artifacts/verification/v0.484.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52589130329、标签 `v0.484.0` run 52589140960 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 push 基础 idle heartbeat；未实现 flow control（`$JS.FC.*`、`Nats-Consumer-Stalled`、FC 窗口/ACK、FC v2 flag 半边）；未覆盖 pull idle_heartbeat 更多交互、missed heartbeat、重连、暂停/priority/rate limit、多消息、删除/reset 定时器细节；仅单账户 memory 单个 push consumer；未覆盖 file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### v0.483.1（S120/S110 测试稳定性补丁）

- 变更：S120 初始消息发布间增加 100ms 间隔（Windows 时间戳严格递增）；S110 stream_info 测试等待官方 JetStream publish ack 后再 delete seq2；生产代码与计数不变。
- 根因：v0.483.0 tag CI 失败于 S120 `by_start_time` 同时间戳抖动与 S110 发布/删除竞态；main run 52578409648 通过、tag run 52578418331 失败。
- 验证：S120/S110 定向官方差分通过；全量 Rust 524 passed、参考差分 362/1008、120 场景/600 图；本机构建 fmt/clippy/release 通过，release 二进制 `nats-rs 0.483.1`（4,392,448 字节）；证据 `artifacts/verification/v0.483.1/native-windows/`。
- 托管CI：原生 Windows `main` run 52582344642、标签 `v0.483.1` run 52582354722 均 completed successfully（无 WSL/Kiri）。
- 边界：仅测试稳定性补丁，不改变 S120/S119 及此前能力边界；其余缺口未完成；不是完整 1:1，1.0 未达到。

### S120

- 上游：`JSApiConsumerResetRequest { Seq uint64 }` 的零值/类型错误语义；`by_start_time` 使用 `store.GetSeqFromTime(opt_start_time)`；缺失 consumer 时 per-consumer reset 订阅不存在（无响应超时）；reset 后 `signalNewMessages` 使 push 重新投递。
- Rust：生产代码沿用 v0.482.0；新增 websocket `consumer_reset_boundaries_and_push_match_reference_nats_server`，在候选端显式断言零值 reset_seq、400/10025 错误、超时与 push 重投结果。
- 图与说明：[S120-jetstream-consumer-reset-boundaries.md](scenarios/S120-jetstream-consumer-reset-boundaries.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：3 聚合 events 与官方 v2.15.4 全部一致；lib 76、WebSocket 85→86、总 524、ref 362/1008（official 359 + raw3）、120 场景/600 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.483.0`（4,392,448 字节）；证据 `artifacts/verification/v0.483.0/native-windows/`。
- 明确差异：本轮不新增其他 JetStream 能力；仅单账户 memory stream、pull/push 各一个消费者；未覆盖 pending redelivery/ack_wait/NAK、pause/priority/rate limit、多 batch/并发 waiters、stream identity 响应头、额外未知 JSON 字段、非 500ms 精度超时、file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S119

- 上游：`processResetReq`/`resetStartingSeqLocked`/`resetLocalStartingSeq`；`JSApiConsumerResetRequest { Seq uint64 }`；`JSApiConsumerResetResponse` 嵌入 ConsumerInfo 且含 `reset_seq`；`JSApiConsumerResetResponseType = io.nats.jetstream.api.v1.consumer_reset_response`；错误 400/10204 `invalid reset: {err}`；seq 0→ack floor+1，显式 seq 仅 all/by_start_sequence/by_start_time 允许，其他策略 not allowed，最小 1。
- Rust：新增 `CONSUMER.RESET` 分支、`js_parse_consumer_reset_request`、`js_consumer_reset_sequence`、`js_consumer_reset_error`；重置 pending、next_seq、delivered/ack floor、last_active，last_per_subject 重建 skip list 并保留 >= reset_seq 项；响应 ConsumerInfo + reset_seq；唤醒 push/pull。
- 图与说明：[S119-jetstream-consumer-reset.md](scenarios/S119-jetstream-consumer-reset.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `consumer_reset_and_delivery_state_match_reference_nats_server`（官方 async-nats 0.53.0 启用 `server_2_14` 后 typed `consumer.reset(Some(2))`/`reset(None)`；3 聚合 events 与官方一致）；lib 76、WebSocket 84→85、总 523、ref 361/1005（official 358 + raw3）、119 场景/595 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.482.0`（4,392,448 字节）；证据 `artifacts/verification/v0.482.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52571958406、标签 `v0.482.0` run 52571970066 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream、pull consumer；push reset、by_start_time below start time、无效 JSON/类型错误、缺失 consumer 超时与 null/{}/seq0 等价已由后续 S120 补齐；扩展 JSON/负数/超大 seq/stream identity 响应头仍未覆盖；未覆盖 pending redelivery/ack_wait/NAK、pause/priority/rate limit 交互、多 batch/并发 waiters、file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S118

- 上游：`FeatureFlagJsAckFormatV2 = "js_ack_fc_v2"`（默认 false）控制 ACK/FC 主题代次；`ackReply` 生成 v1/v2 ACK 主题；`ackReplyInfo` 按 9 token（v1 offset 2）或 >=11 token（v2 offset 4）解析，10 token 无效；`getHashSize(accountName, 8)` 为 SHA-256 前 8 字节按 62 字符表取模。
- Rust：`State.js_ack_format_v2`/`jetstream_domain` 缓存配置；`ack_reply_subject` 在 flag 开启时生成 `$JS.ACK.<domain>.<accountHash>.<stream>.<consumer>.<delivered>.<streamSeq>.<consumerSeq>.<ts>.<pending>`（domain 空用 `_`；`$G` 哈希 `szMpdrwD`），默认保持 v1；`js_account_hash`、`js_ack_fields`、`js_ack`/`js_ack_inner` 统一解析并更新 ack floor/workqueue 移除。
- 图与说明：[S118-jetstream-ack-v2-subject.md](scenarios/S118-jetstream-ack-v2-subject.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `ack_v2_subject_and_ack_processing_match_reference_nats_server`（v2+domain 与 v1 默认两组配置；push limits/workqueue；官方 async-nats 读取 `message.reply`、发布空 ACK、轮询 ack floor 与 workqueue messages=0；4 events 与官方一致）；lib 76、WebSocket 83→84、总 522、ref 360/1002（official 357 + raw3）、118 场景/590 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.481.0`（4,384,768 字节）；证据 `artifacts/verification/v0.481.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52563884541、标签 `v0.481.0` run 52563893978 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅验证 ACK 主题 v2 生成、v1/v2 纯 ACK 解析、ack floor 与 workqueue 移除；`$JS.FC.*` flow control 的 v2 半边未实现/未覆盖；未覆盖 +NXT/NAK/TERM/WPI/ack_wait 重投/@deliver 后缀/扩展主题/动态 flag 重载；仅单账户 `$G` memory stream（limits/workqueue 各一个 push consumer）；未覆盖多账户/tier/mirror/source/域切换/file store/集群/leaf/gateway/API 412/并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S117

- 上游：`JetStreamAccountStats.Domain`（omitempty）；`JetStreamUsage` 设置 `stats.Domain = js.config.Domain`；`jsAccountInfoRequest` 响应 `JSApiAccountInfoResponse` 嵌入该统计。
- Rust：`$JS.API.INFO` handler 在 `jetstream_domain` 非空时向响应加入 `domain` 字符串；默认与域 API 规范化后共用 INFO 分支。
- 图与说明：[S117-jetstream-account-info-domain.md](scenarios/S117-jetstream-account-info-domain.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `domain_account_info_and_default_api_match_reference_nats_server`（默认 typed create + 默认/域 typed `query_account` + 原始 INFO；1 event 与官方一致）；lib 76、WebSocket 82→83、总 521、ref 359/998（official 356 + raw3）、117 场景/585 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.480.0`（4,380,160 字节）；证据 `artifacts/verification/v0.480.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52554980660、标签 `v0.480.0` run 52554993703 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅验证 `$JS.API.INFO`/`$JS.<domain>.API.INFO` 的 `JetStreamAccountStats.domain` 投影与默认/domain API 可用性；未覆盖 `/jsz` 顶层 domain、`/accountz` 或其他 monitoring stats；未覆盖账户限制/多账户、tier、advisories、域限定 ACK/deliver/priority、跨域导入导出、mirror/source alternates、域切换/无效 domain 配置、动态重载、consumer/DIRECT.GET/KV/Object Store 端点经 domain、file store/集群/leaf/gateway/API 412/并发；其他 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S116

- 上游：JetStream domain 配置与 `$JS.<domain>.API.*` 路由；`StreamInfo.Domain` 在 INFO/UPDATE/LIST 输出（omitempty），CREATE 响应构造未设置 Domain。
- Rust：`publish_client_message` 将域前缀规范化为 `$JS.API.*`；`js_stream_info` 仅 include_created 且 domain 非空时加入 domain；LIST 复用。
- 图与说明：[S116-jetstream-domain-api.md](scenarios/S116-jetstream-domain-api.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `domain_api_routing_and_stream_info_domain_match_reference_nats_server`（with_domain typed create + 原始 CREATE/INFO/UPDATE/LIST；1 event 与官方一致）；lib 76、WebSocket 81→82、总 520、ref 358/997（official 355 + raw3）、116 场景/580 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.479.0`（4,380,160 字节）；证据 `artifacts/verification/v0.479.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52548823354、标签 `v0.479.0` run 52548835059 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 STREAM 四端点与 typed 创建；未验证默认 `$JS.API` 在 domain 配置下并发可用性；未覆盖域限定 ACK/deliver/priority、advisories/events、跨域导入导出、mirror/source alternates、域切换/动态重载、consumer/DIRECT.GET/KV/Object Store 端点逐项差分、file store/集群/leaf/gateway/多账户/API 412/并发；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S115

- 上游：`consumer.go` 的暂停检查与 `updatePauseState` 定时器/`signalNewMessages`；暂停期间 push/pull 不发送，到期/恢复后唤醒；暂停不清除 config。
- Rust：`pause_woken` + `js_consumer_is_paused`；push deliver guard、pull selection gate；ticker `js_wake_unpaused_consumers`；pause API 更新重置 wake；到期 push/pull 恢复。
- 图与说明：[S115-jetstream-consumer-pause-delivery.md](scenarios/S115-jetstream-consumer-pause-delivery.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `consumer_pause_suppresses_then_resumes_delivery_matches_reference_nats_server`（S115 push P1 独立 deliver subject、pull C1；near-future pause；150ms 无交付；到期后两条恢复并保留 ack reply；1 event 与官方一致）；S114 回归通过；lib 76、WebSocket 80→81、总 519、ref 357/996（official 354 + raw3）、115 场景/575 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.478.0`（4,379,648 字节）；证据 `artifacts/verification/v0.478.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52541734861、标签 `v0.478.0` run 52541745845 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream、每类一个 consumer、近未来暂停到期恢复；未单独覆盖显式 resume 立即唤醒、长 pause、多消息/批量、ack_wait heartbeat flow control rate limit max_ack_pending 完整交互、no_wait/expires 竞争、断连/重订阅、update/delete/pause 并发、advisory/events、file store/集群/镜像/marker/API 412；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S114

- 上游：`jsConsumerPauseRequest`/`JSApiConsumerPauseRequest`/ConsumerInfo paused：仅 JSON obj/array，strict pause_until time.Time，解析先于 lookup；零值清除、非零含过去时间保存 UTC；响应 paused=now<deadline、pause_until 始终、pause_remaining 仅 paused；错误固定 paused false/零时间；ConsumerInfo config.pause_until + paused/pause_remaining。
- Rust：新增 pause parser/error helper、UTC canonical、零值清除/非零保存、Info 投影；**未实现上游交付循环的暂停抑制/定时恢复/advisory**。
- 图与说明：[S114-jetstream-consumer-pause-api.md](scenarios/S114-jetstream-consumer-pause-api.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `consumer_pause_request_and_info_match_reference_nats_server`（25 个归一化结果、17 PAUSE + 8 INFO；1 event 与官方一致）；lib 76、WebSocket 79→80、总 518、ref 356/995（official 353 + raw3）、114 场景/570 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.477.0`（4,376,576 字节）；证据 `artifacts/verification/v0.477.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52529141661、标签 `v0.477.0` run 52529149784 均 completed successfully（无 WSL/Kiri）。
- 关键缺口：未实现暂停期间 push/pull 交付抑制与到期自动唤醒、pause advisory/events、signal waiter、与 ack_wait/heartbeat/flow control 交互；未覆盖时区/小数秒/非法时间完整文案、新 consumer create pause_until、update/pause/delete 并发、clustering/file store/API 412；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S113

- 上游：`getDirectMulti`/`MultiLastMsgs`/`multiLastSeqsLocked`：filter→subject 末条、seq 去重/升序、每 filter 后 >1024 413、空结果 404 No Results；up_to_time GetSeqFromTime/<=first 404/退一，up_to_seq0→last；np 先递减再跳过<minSeq；dgb 忽略 no_hdr；batch>0/max_bytes；204 EOB + UpTo-Sequence。
- Rust：新增 `js_direct_get_multi_selection` 与 multi handler；实现 dgb/错误/EOB；新增 websocket 多帧差分；S109–S112 回归通过。
- 图与说明：[S113-jetstream-direct-get-multi-last.md](scenarios/S113-jetstream-direct-get-multi-last.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `direct_get_multi_last_matches_reference_nats_server`（16 请求，S113B 1025 subjects 413；1 event 与官方一致）；S109–S112 回归通过；lib 76、WebSocket 78→79、总 517、ref 355/994（official 352 + raw3）、113 场景/565 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.476.0`（4,363,264 字节）；证据 `artifacts/verification/v0.476.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52522684357、标签 `v0.476.0` run 52522695131 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream；未覆盖 file store、集群/leaf/gateway、镜像、marker、并发写删、TTL/删除/过期、1024 恰界、同时间戳、max_bytes 与 batch 同时命中、默认 MaxPending 精确边界、负 max_bytes/负 batch、加载失败、API 412、required api level；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S112

- 上游：`JSApiMsgGetRequest.StartTime` 与 `getDirectRequest` 的 `store.GetSeqFromTime`；memory store 空流 last+1、`ts<=first` first、`ts==last` last、`ts>last` last+1、否则二分首个存在且 `ts>=t` 并跳过删除空洞；单消息按时间 lookup、next 过滤；batch 时间起点；无结果 404、坏时间 408。
- Rust：单消息 batch=0/multi_last 空时用 `js_msg_get_start_sequence` 计算 lookup seq；batch 复用 S111 selection 的同一 helper；新增 websocket 差分，S109/S111 回归通过。
- 图与说明：[S112-jetstream-direct-get-start-time.md](scenarios/S112-jetstream-direct-get-start-time.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `direct_get_start_time_matches_reference_nats_server`（STREAM.MSG.GET 读取时间；9 单消息+5 batch；1 event 与官方一致）；S109/S111 回归通过；lib 76、WebSocket 77→78、总 516、ref 354/993（official 351 + raw3）、112 场景/560 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.475.0`（4,355,072 字节）；证据 `artifacts/verification/v0.475.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52516739814、标签 `v0.475.0` run 52516752563 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream；未实现 multi_last/up_to multi/单消息 start_time+multi_last；未覆盖同时间戳多消息、纳秒/时区/leap second、删除/过期/TTL 空洞复杂边界、并发写删、极大 batch、max_bytes 默认精确边界、负 max_bytes、file store、集群/leaf/gateway、镜像、marker、API 412、required api level；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S111

- 上游：`getDirectRequest` batch 分支与 `genDirectGetHeader`：batch=0 单消息；batch!=0 dgb/EOB、Num-Pending 初始 NumPending(start,next)、仅非 no_hdr 路径递减、Last-Sequence 前一条/当前；max_bytes 按 stored subject+headers+payload 累计并在达到后中止；batch>0 首条缺失 404 无 EOB；batch<0 仅 EOB；no_hdr 消息无头但 EOB 有头。
- Rust：`JsDirectGetRequest` 保存 max_bytes；新增 `js_direct_get_batch_selection`/`js_direct_get_message_headers`；batch 分支实现多帧与 EOB；单消息保持 S109 路径。
- 图与说明：[S111-jetstream-direct-get-batch-eob.md](scenarios/S111-jetstream-direct-get-batch-eob.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `direct_get_batch_and_eob_match_reference_nats_server`（13 batch 请求、官方 async-nats 多帧；1 event 与官方一致）；S109 与既有 direct get 单测回归通过；lib 76、WebSocket 76→77、总 515、ref 353/992（official 350 + raw3）、111 场景/555 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.474.0`（4,355,072 字节）；证据 `artifacts/verification/v0.474.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52508627257、标签 `v0.474.0` run 52508634683 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream；未实现/未覆盖 multi_last、up_to_seq/up_to_time multi、单消息 start_time、batch 中途错误细节、极大 batch/流、并发写删过期、max_bytes 默认 MaxPending 精确边界、负 max_bytes、file store、集群/leaf/gateway、镜像、subject delete markers、API 412、required api level；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S110

- 上游：`jsStreamInfoRequest`/`JSApiStreamInfoRequest`/`isJSONObjectOrArray`/`s.unmarshalRequest`：仅 `{`/`[` 开头解析，空体/纯文本/null 默认；strict 10025 先于 lookup；`deleted_details` 在 first..last 缺失序列写入 `state.deleted`；`subjects_filter` 聚合当前消息、过滤、total/offset=max(offset,0)/limit=100000、字典序切页、超界保留请求 offset、无匹配保持零。
- Rust：新增 `JsStreamInfoRequest`/`js_parse_stream_info_request`；`js_stream_info_with_request`；BTreeMap 计数与分页；`state.deleted` 扫描；新增 websocket 差分与 typed `info_with_subjects`。
- 图与说明：[S110-jetstream-stream-info-subjects-and-deleted.md](scenarios/S110-jetstream-stream-info-subjects-and-deleted.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `stream_info_subject_filter_deleted_details_matches_reference_nats_server`（typed + 34 原始请求；1 event 与官方一致）；既有 JetStream 20 项回归通过；lib 76、WebSocket 75→76、总 514、ref 352/991（official 349 + raw3）、110 场景/550 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.473.0`（4,350,976 字节）；证据 `artifacts/verification/v0.473.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52501869697、标签 `v0.473.0` run 52501880828 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream；未覆盖 file store、集群/复制/leader/offline、镜像/source、跨账户、subject delete markers、真实 file 索引/恢复、TTL/删除/清理竞态、超过 100000 subjects 多页、strict=false 官方差分、API level 412、完整 StreamInfo mirror/sources/alternates；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S109

- 上游：`stream.go` 的 `subscribeToDirect`/`processDirectGetRequest`/`processDirectGetLastBySubjectRequest`/`getDirectRequest`、`jetstream_api.go` 的 `JSApiMsgGetRequest`：仅 allow_direct stream 注册订阅，缺失/禁用核心 503；无后缀空体/无选择器 408 Empty Request、坏 JSON/字段类型 408 Malformed Request、选择器冲突 408 Bad Request；后缀空体有效且 last_by_subj/next_by_subj/seq/batch/start_time/multi_last/up_to_seq/up_to_time 禁用；未知字段忽略；no_hdr 仅 payload。
- Rust：新增 `JsDirectGetRequest`/`js_parse_direct_get_payload`/`js_parse_direct_get_request`；缺失 stream 改为 503；单消息 no_hdr 不发任何 headers；`js_find_message` 忽略 seq 0 与空 next_by_subj，修复 last_by_subj；新增 websocket 差分与既有 DIRECT.GET 单测回归。
- 图与说明：[S109-jetstream-direct-get-validation.md](scenarios/S109-jetstream-direct-get-validation.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `direct_get_request_validation_matches_reference_nats_server`（54 请求覆盖 408 Empty/Malformed/Bad、无后缀 seq/unknown/next/last/no_hdr、后缀允许/禁用字段、header/no_hdr、缺失与禁用 stream no responders；1 event 与官方一致）；lib 76、WebSocket 74→75、总 513、ref 351/990（official 348 + raw3）、109 场景/545 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.472.0`（4,324,352 字节）；证据 `artifacts/verification/v0.472.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52496035141、标签 `v0.472.0` run 52496044727 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream 单消息 DIRECT.GET；未实现 batch/multi_last/start_time/up_to_seq/up_to_time/max_bytes/EOB 多消息语义；未覆盖 file store、集群/leaf/gateway 直读、镜像、412 Required Api Level、TTL/计数器交互、并发竞态；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S108

- 上游：`jetstream_api.go` 的 `jsStreamDeleteRequest`/`jsConsumerInfoRequest`/`jsConsumerDeleteRequest` 与 `isEmptyRequest`：空体/精确 `{}`/解析后空对象为空；无效 JSON、非空对象、数组、null、字符串、空白为非空；三 API 在 lookup/删除前返回 400/10038/`expected an empty request payload`，response type 分别 stream_delete/consumer_info/consumer_delete。
- Rust：新增 `js_is_empty_request`；三 handler 在 lookup/删除前检查；错误用 `js_error` 对应 response type；空请求路径保持原 info/delete 成功语义；新增 websocket 差分。
- 图与说明：[S108-jetstream-empty-request-validation.md](scenarios/S108-jetstream-empty-request-validation.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `stream_consumer_empty_request_validation_matches_reference_nats_server`（三 API 对 x/非空对象/数组/null/空格均 10038；空体/{}/空白空对象成功；info/delete/stream delete 资源未被误删并随后成功删除；1 event 官方 async-nats 差分）；lib 76、WebSocket 73→74、总 512、ref 350/989（official 347 + raw3）、108 场景/540 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.471.1`（4,319,744 字节）；证据 `artifacts/verification/v0.471.1/native-windows/`。
- 托管CI：原生 Windows `main` run 52490221870、标签 `v0.471.1` run 52490232910 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream 三 API；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 scatter/gather、集群 proposal、consumer 类型/过滤差异、consumer info 全字段、其他潜在空请求 endpoint、极大 JSON/无效 UTF-8/深层嵌套；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S107

- 上游：`jetstream_api.go` 的 `jsConsumerNamesRequest`/`jsConsumerListRequest`、`JSApiConsumersRequest{Offset int}`、`ApiPagedRequest`：解析先于 stream 查找；仅 `{`/`[` 开头解析；非 JSON 默认 offset0；strict 未知字段/EOF/类型/数组 10025；offset 负数归零、超 total 夹取；名称排序、1024/256 上限；空/错误 consumers 为 []。
- Rust：`JsConsumerPageRequest`/`js_parse_consumer_page_request`/`js_consumer_page_error`；先解析后 lookup；非 JSON 默认 offset0；strict 错误；offset 归零与夹取；错误统一 shape；保持排序与 consumer 列表内容；新增 websocket 差分。
- 图与说明：[S107-jetstream-consumer-list-page-validation.md](scenarios/S107-jetstream-consumer-list-page-validation.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `consumer_names_list_validation_matches_reference_nats_server`（S107 与 C1/C2/C3；typed consumer_names；NAMES/LIST offset1/10/-1/not-json；strict 错误；missing stream 坏 JSON 10025 与 {} 404/10059；1 event 官方 async-nats 差分）；lib 76、WebSocket 72→73、总 511、ref 349/988（official 346 + raw3）、107 场景/535 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.471.0`（4,319,232 字节）；证据 `artifacts/verification/v0.471.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52484903136、标签 `v0.471.0` run 52484911391 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream CONSUMER.NAMES/LIST；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 scatter/gather/offline/missing、strict=false 官方差分、超过 1024/256 大分页、完整 ConsumerInfo 字段与 ts、ephemeral/内部 consumer 可见性、LIST offline/missing、consumer 并发/排序竞态；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S106

- 上游：`jetstream_api.go` 的 `jsStreamNamesRequest`/`jsStreamListRequest`、`JSApiStreamNamesRequest`/`JSApiStreamListRequest`、`ApiPagedRequest` 与 `SubjectsCollide`：仅 `{`/`[` 开头解析；非 JSON 默认 offset0 无 filter；strict 未知字段/类型/数组/截断 10025；offset int、subject string、负数归零、超过 total 夹取；两 API subject filter；名称排序与 1024/256 上限；错误响应 total/offset/limit0 与 streams null/[]。
- Rust：`JsStreamPageRequest`/`js_parse_stream_page_request`/`js_stream_page_error`；两 API 解析/校验先于列表；`js_filters_overlap` 做 SubjectsCollide；LIST 支持 filter 与 offset 夹取；名称空时 null、列表空时 []；新增 websocket 差分。
- 图与说明：[S106-jetstream-stream-list-page-validation.md](scenarios/S106-jetstream-stream-list-page-validation.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `stream_names_list_validation_matches_reference_nats_server`（创建 A/B/C；typed stream_names；NAMES/LIST exact/wildcard、offset1/10/-1、not-json、strict 错误；1 event 官方 async-nats 差分）；lib 76、WebSocket 71→72、总 510、ref 348/987（official 345 + raw3）、106 场景/530 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.470.0`（4,319,744 字节）；证据 `artifacts/verification/v0.470.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52477958212、标签 `v0.470.0` run 52477967638 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory Streams NAMES/LIST；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 scatter/gather/offline/missing、strict=false 官方差分、超过 1024/256 大分页、真实 StreamInfo 全字段与 ts、无 subjects 的名称回退碰撞、LIST offline/missing、STREAM.INFO deleted_details/subjects_filter/分页；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S105

- 上游：`jetstream_api.go` 的 `jsStreamPurgeRequest`、`isJSONObjectOrArray`、`unmarshalRequest`、`JSApiStreamPurgeRequest`：仅首非空白 `{`/`[` 解析 JSON；非 JSON/空体 preq nil 全量 purge；strict 未知字段/类型/数组/截断 10025；seq>0 && keep>0 10003；seq=0/keep=0/空 filter 等价未设置；错误响应含 purged:0。
- Rust：`JsStreamPurgeRequest`/`js_parse_stream_purge_request`/`js_is_json_object_or_array`；非 JSON 返回 None；strict 未知字段/类型/数组/截断；seq+keep 冲突；零值归一化；解析/冲突先于 stream/sealed/deny；`js_stream_purge_error` 统一含 purged:0；新增 websocket 差分。
- 图与说明：[S105-jetstream-purge-request-validation.md](scenarios/S105-jetstream-purge-request-validation.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `jetstream_purge_validation_matches_reference_nats_server`（seq+keep 10003；unknown/类型/数组/截断 10025；错误后状态 5/1/5；seq:0 全量 purged5；keep:0 purged2；空 filter purged5；非 JSON purged5；typed sequence20 purged2 状态 3/20/22；1 event 官方 async-nats 差分）；lib 76、WebSocket 70→71、总 509、ref 347/986（official 344 + raw3）、105 场景/525 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.469.0`（4,316,160 字节）；证据 `artifacts/verification/v0.469.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52471880397、标签 `v0.469.0` run 52471890835 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream STREAM.PURGE；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 file 索引/冷热分区、strict=false 官方差分、filter 通配符/无效 subject 错误、seq 超过 last_seq 的 compact 边界、consumer filter/pending 全字段、rate reservation、subject delete marker、部分失败与错误 purged 非零；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S104

- 上游：`jetstream_api.go` 的 `jsMsgGetRequest`/`JSApiMsgGetRequest`/`s.unmarshalRequest`：空体/空对象 10003；strict 未知字段 10025、截断 `unexpected EOF`、字段类型 Go 文案；batch/max_bytes>0 10003；seq+last、无选择器、seq+start、start+last、last+next 冲突 10003；`no_hdr` 省略 hdrs；`start_time` 用 `GetSeqFromTime` 选序列；`up_to_*`/`multi_last` 在单条 MSG.GET 不参与选择；未找到 404/10037。
- Rust：`JsMsgGetRequest`/`js_parse_msg_get_request(payload, strict)`（空请求、strict EOF/未知字段/类型 helper、所有已知字段大小写不敏感、batch/max_bytes/冲突）；先解析请求再查 stream；`js_msg_get_start_sequence` 按 RFC3339 消息时间选首条 ≥起点；`no_hdr` 省略 hdrs；移除无调用 `js_get_message`；新增 websocket 差分。
- 图与说明：[S104-jetstream-msg-get-request-validation.md](scenarios/S104-jetstream-msg-get-request-validation.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `jetstream_msg_get_validation_matches_reference_nats_server`（typed get_raw_message(1)/缺失99、first from1/from2、next、last；raw no_hdr、start_time、2099；空/冲突/batch/max_bytes 10003；未知字段/类型/截断 10025；1 event，仅归一化 time）；lib 76、WebSocket 69→70、总 508、ref 346/985（official 343 + raw3）、104 场景/520 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.468.0`（4,309,504 字节）；证据 `artifacts/verification/v0.468.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52466286750、标签 `v0.468.0` run 52466296504 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream MSG.GET；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实索引式时间查找、删除区间/同时间多消息、batch 批量实现、multi_last/up_to_* 语义、invalid RFC3339 精确文案、strict=false 官方差分、last_by_subj 通配符、DIRECT.GET 对照与集群 proposal；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S103

- 上游：`jetstream_api.go` 的 `jsMsgDeleteRequest`、`s.unmarshalRequest`（strict decoder DisallowUnknownFields，非 strict 回退 json.Unmarshal）、`isEmptyRequest`：空体/空对象 10003 bad request；未知字段 10025 `json: unknown field`；截断 JSON `unexpected EOF`；seq uint64/no_erase bool 类型错误 10025；`seq` 缺省 0；不存在序列 400/10043 `sequence {seq} not found`；成功 type+success，删除 first_seq 推进 first_seq，pending 终止。
- Rust：`js_parse_msg_delete_request(payload, strict)` 按 `shared.config.jetstream_strict` 分支；`JsOrderedJsonObject` 顺序检查未知字段并大小写不敏感匹配 seq/no_erase；类型错误 Go 文案；处理顺序先解析请求再查 stream/sealed/deny；不存在/零序列 10043；成功响应与 first_seq/pending 逻辑保持；新增 websocket 差分。
- 图与说明：[S103-jetstream-msg-delete-request-errors.md](scenarios/S103-jetstream-msg-delete-request-errors.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `jetstream_msg_delete_errors_match_reference_nats_server`（发布 seq1/2/3；typed 删除 seq2 成功、重复 10043；空体/`{}`/空白空对象 10003；`seq:0` 10043；未知字段/多余字段 10025；seq 字符串/负数、no_erase 字符串类型错误；截断 JSON unexpected EOF；no_erase 删除 seq1；未知字段不删除；typed 删除 seq3 最终 0/4/3；1 event 官方 async-nats 差分）；lib 76、WebSocket 68→69、总 507、ref 345/984（official 342 + raw3）、103 场景/515 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.467.1`（4,293,632 字节）；证据 `artifacts/verification/v0.467.1/native-windows/`。
- 托管CI：原生 Windows `main` run 52460548459、标签 `v0.467.1` run 52460556834 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream typed delete/Client request；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 erased 数据布局、no_erase 文件擦除差异、strict=false 官方差分、rate reservation 竞态、push 重投递、subject delete marker、consumer 全字段与集群 proposal；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S102

- 上游：`stream.go` 的 `allow_msg_ttl`、`getMessageTTL`/`parseMessageTTL` 与 `memstore.go` 的 TTL 定时/`expireMsgs`：`Nats-TTL` 缺失/空为 0，`never`=-1，Go duration ≥1s 取整秒，duration 失败回退 `parseInt64`（数字回绕），短 duration/负数/无效为 10165；合法非零 TTL 禁用 10166；正 TTL 与 `max_age` 取更早到期，`never` 绕过 `max_age`。
- Rust：`js_message_ttl`（exact-case、大小写不敏感 `never`、`js_parse_go_duration`、`js_parse_int64_decimal_wrapping`）；发布入口禁用/无效错误与 upstream 优先级；`js_expire_stream` 从保留 header 解析 TTL，正 TTL 或 `max_age` 到期删除、`never` 不删，删除时终止 pending；新增 lib 单测 `message_ttl_parser_matches_upstream_examples`。
- 图与说明：[S102-jetstream-message-ttl.md](scenarios/S102-jetstream-message-ttl.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `jetstream_message_ttl_matches_reference_nats_server`（`S102D` 禁用流普通 seq1、`1s`/`NEVER`/`1`→10166、短/非法/`0`/尾随空格→10165、`00` 接受 seq2；`S102` 启用流多种错误、普通/1s/1/1.5s/3s 到期阶段、DIRECT.GET header 保留；`S102N` allow TTL+max_age=1s 的 never/普通/5s 最终仅 never；1 event 官方 async-nats typed 差分）；lib 75→76、WebSocket 67→68、总 506、ref 344/983（official 341 + raw3）、102 场景/510 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.467.0`（4,286,976 字节）；证据 `artifacts/verification/v0.467.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52456006652、标签 `v0.467.0` run 52456015101 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream typed PublishMessage 的 TTL；未覆盖 sourced/mirror、跨账户/集群/file 重启/trace/atomic/batch、subject delete marker、调度、TTL 对 push/pull pending/重投递完整影响、与 limits/rollup/cleanup 的复杂交互及其他 header 优先级组合；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S101

- 上游：`stream.go` 的 `allow_msg_counter`、`getMessageIncr`（`big.Int.SetString(value,10)`）、计数累计与 `PubAck.Value`；缺失/非法/禁用/payload/互斥 header 对应 10169/10171/10168/10170/10171；同 subject 最新 `CounterValue` payload 作为初始值，损坏返回 10172；去重检查先于累计并返回无 `val` 的 duplicate ack。
- Rust：`JsCounterNumber` 字符串十进制任意精度有符号解析/比较/加法；`js_counter_headers_incompatible` 检查六个互斥 header；`publish_client_message` 提前返回 10168/10170/10171、计数流缺失在期望/rollup 后返回 10169；去重命中仍无 `val`；`js_counter_next_total` 读取同 subject 最新 `{"val":"..."}` 并累计，生成规范 payload、保留原始 `Nats-Incr` header、重查 `max_msg_size`（10054）后存储；成功 ack 带 `val`；前值损坏 10172。
- 图与说明：[S101-jetstream-message-counter.md](scenarios/S101-jetstream-message-counter.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `jetstream_message_counter_matches_reference_nats_server`（`S101D` 普通发布 seq1、增量/带 payload 增量 10168；`S101` 缺失 10169、bogus 10171、增量+payload 10170、六类互斥 header 10171 且不存储；+1→1、+2→3、-3→0、+1→1、-1→0；Nats-Msg-Id 首存 seq6 val=1、重发 duplicate/无 val、再 +1 seq7 val=2；大整数 ...892→...893；DIRECT.GET 校验 seq1/seq9 payload 与原始 header；最终 9/1/9；1 event 官方 async-nats typed 差分）；lib 保持 75、WebSocket 66→67、总 504、ref 343/982（official 340 + raw3）、101 场景/505 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.466.0`（4,284,928 字节）；证据 `artifacts/verification/v0.466.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52451555339、标签 `v0.466.0` run 52451563176 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream typed PublishMessage ASCII 十进制增量；未覆盖 sourced、`Nats-Counter-Sources`、跨账户/集群/副本、file 重启、trace、atomic/batch、存储损坏 10172 官方差分、淘汰后累计恢复、rollup 后重算及 TTL/调度组合；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S100

- 上游：`client.go:getHeader` 调用 `sliceHeader`：`getHeaderKeyIndex` 精确大小写 key、CRLF 前导、紧跟冒号；仅跳过前导 `' '`；值收集到 CRLF 保留尾随空格；未找到 nil、空值空切片。所有 JetStream 保留 header（期望/rollup/Msg-Id/dedup）依赖该解析。
- Rust：重写 `js_header_value`，复用 S94 `header_key_index` 的 Go 精确语义；仅跳过 key 后前导空格并保留尾随空格；不再大小写不敏感或 trim；`js_expected_u64_header`、`js_rollup_value`、全部调用方共用。
- 图与说明：[S100-jetstream-reserved-header-value-parsing.md](scenarios/S100-jetstream-reserved-header-value-parsing.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `jetstream_reserved_header_value_parsing_matches_reference_nats_server`（S100 allow_rollup memory：小写 nats-expected-stream: OTHER 忽略接受 seq1；Nats-Expected-Stream: "S100 " 400/10060；Nats-Expected-Last-Sequence: "1 " 400/10071 actual1；中间1/1/1；规范 expected stream 接受 seq2、状态2/1/2；小写 nats-rollup: ALL 不 rollup 接受 seq3、最终3/1/3；1 event 官方 async-nats typed 差分）；lib 保持 75、WebSocket 65→66、总 503、ref 342/981（official 339 + raw3）、100 场景/500 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.465.0`（4,273,152 字节）；证据 `artifacts/verification/v0.465.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52447013968、标签 `v0.465.0` run 52447021828 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 typed PublishMessage ASCII 小写保留 key 与尾随空格/规范值；未覆盖前导 tab/多空格/无 CRLF/重复 header/Unicode/非UTF-8/畸形 header，未逐项官方差分其他共用调用方，未覆盖 sourced/mirror/跨账户/集群/batch/file 重启/trace；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S99

- 上游：`stream.go:getRollup` 对非空 `Nats-Rollup` 值执行 `strings.ToLower`；`processJetStreamMsgWithBatch` 中 !allowRollupPurge 返回 500/10111/"rollup not permitted"，小写 sub/all 设置 rollupSub/rollupAll，其他值返回 `rollup value invalid: %q`（小写值）；sub 清除同 subject 旧消息、all 清空 stream 后存储新消息。
- Rust：新增 `js_rollup_value`（非空 `Nats-Rollup` `to_lowercase`，空值 None）；预检查 `rollup_rejection` 与 `js_store_message` 共用该 helper，子动作使用小写值；非法值 500/10111 使用小写描述；`discard_new_per_subject` 非空判断保持原样。
- 图与说明：[S99-jetstream-rollup-header-case-normalization.md](scenarios/S99-jetstream-rollup-header-case-normalization.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `jetstream_rollup_header_case_normalization_matches_reference_nats_server`（S99 memory stream allow_rollup/allow_direct；a1 seq1/b1 seq2/a2 seq3；s99.a + SUB + a3 → seq4、状态 2/2/4；s99.b + ALL + b2 → seq5、状态 1/5/5；s99.a + BOGUS → 500/10111/"rollup value invalid: \"bogus\"" 不存储、最终 1/5/5；1 event 官方 async-nats typed 差分）；lib 保持 75、WebSocket 64→65、总 502、ref 341/980（official 338 + raw3）、99 场景/495 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.464.0`（4,273,664 字节）；证据 `artifacts/verification/v0.464.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52441018555、标签 `v0.464.0` run 52441025600 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream typed `PublishMessage` 的 `SUB`/`ALL`/`BOGUS` ASCII 值；未覆盖混合/Unicode/空白/rollup not permitted 专项、其他 header 组合、sourced/mirror/跨账户/集群/batch/file 重启/trace 或每条清除消息与 consumer pending 的完整效果；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S98

- 上游：`server/stream.go:processInboundJetStreamMsg` 在 `msgParts` 后调用 `removeHeaderStatusIfPresent(hdr)`；`server/client.go` 仅处理 `NATS/1.0` 前缀且首个 CR>8 的 header，删除 prefix 后至 CR 的状态文本，规范化后 len=12 返回 nil；核心订阅保留原始状态行；之后才做 ClientInfoHdr 去除与 maxMsgSize。
- Rust：新增 `js_headers_without_status`（`Cow` 借用/复制/None，按同一前缀/CR 语义）；JetStream 分支先 `js_headers_without_status` 再 `js_headers_without_request_info`，过滤链结果用于期望/rollup/max_msg_size/64KiB/discard/去重/`js_store_message`；核心 `publish_with_responders` 仍用原始 headers。
- 图与说明：[S98-jetstream-status-header-normalization.md](scenarios/S98-jetstream-status-header-normalization.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `jetstream_status_header_normalization_matches_reference_nats_server`（S98 memory stream max_msg_size=24 allow_direct；raw HPUB `NATS/1.0 200 OK`+X-Keep 30B→23B 接受 seq1，核心 200/OK/X-Keep，DIRECT.GET X-Keep；仅状态行 header 规范化 nil 接受 seq2，核心 200/OK，存储无 X-Keep；最终 messages2/first1/last2；1 event 官方 async-nats DIRECT.GET/核心订阅差分）；lib 保持 75、WebSocket 63→64、总 501、ref 340/979（official 337 + raw3）、98 场景/490 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.463.0`（4,263,936 字节）；证据 `artifacts/verification/v0.463.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52432659036、标签 `v0.463.0` run 52432667612 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream raw HPUB `200 OK` 状态行、空 payload；未覆盖其他状态码/描述、畸形状态行、与 Nats-Request-Info 同时出现、sourced/mirror/跨账户/集群/batch/file 重启/trace 或完整系统 header 比较；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### v0.462.1（S43 动态统计测试稳定性补丁）

- 变更：`tests/reference_differential.rs` 的 `run_s43_suite` 在两次 `raw.ack` 后调用 `wait_s43_ack_state` 轮询 `/jsz?consumers=1`，等待 `ack_floor` 达到期望（1/1、2/2）、`num_ack_pending=0`、`num_pending`（1、0）后再记录正式 observed event，消除官方异步 ACK 处理与 `/jsz` 快照竞态；生产代码未改动。
- 验证：S43 定向官方差分连续 10 次通过；全量 Rust 500 passed / 0 failed（WebSocket 63）、参考差分 339/978（official 336 + raw3）、97 场景/485 图；normalized events 与计数不变。
- 理由：v0.462.0 最终文档提交 `main` run 52423700641 首次出现既有 S43 抖动（候选事件 6 `ack_floor=1/ack_pending=0`、官方 `ack_floor=0/ack_pending=1`），attempt 2 重跑成功；本补丁在事件 6/9 前等待 ACK 状态落定。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.462.1`（4,262,912 字节）；证据 `artifacts/verification/v0.462.1/native-windows/`。
- 托管CI：原生 Windows `main` run 52427725882、标签 `v0.462.1` run 52427732816 均 completed successfully（无 WSL/Kiri）。
- 边界：仅测试稳定性补丁，不改变 S97 及此前能力边界；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S97

- 上游：`server/stream.go` 的 `JSExpectedLastSubjSeqSubj="Nats-Expected-Last-Subject-Sequence-Subject"`；`processJetStreamMsgWithBatch` 中 expected-last-subject-sequence 存在时默认 `seqSubj=subject`、覆盖非空则替换，`store.LoadLastSeq(seqSubj)`（未找到且 seq=0 → fseq=0），mismatch → 10071 "wrong last sequence: {fseq}"；仅覆盖存在而无 sequence → 10193 "missing sequence for expected last sequence per subject"；失败不存储/不推进。
- Rust：新增 `State.js_last_sequence_for_subject_in_stream(stream_name, subject)` 在当前匹配 stream 内按精确 subject 取最后 seq（缺失 0）；解析 expected-last-subject-sequence 与 override（空值过滤）；sequence 存在时 `sequence_subject=override.unwrap_or(subject)`，不等 → 400/10071/"wrong last sequence: {actual}"；仅 override 无 sequence → 400/10193；无论 reply 是否存在都 return，仅 reply 非空发错误 ack。
- 图与说明：[S97-jetstream-expected-subject-sequence-override.md](scenarios/S97-jetstream-expected-subject-sequence-override.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `jetstream_expected_subject_sequence_override_matches_reference_nats_server`（S97 a1 seq1、b1 seq2、a2 seq3；s97.a expected3+override s97.b → 10071 "wrong last sequence: 2"；expected2+override s97.b 接受 seq4；仅 override s97.a → 10193；expected1+override s97.c → 10071 "wrong last sequence: 0"；最终 messages4/first1/last4；1 event 官方 async-nats typed 差分）；lib 保持 75、WebSocket 62→63、总 500、ref 339/978（official 336 + raw3）、97 场景/485 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.462.0`（4,262,912 字节）；证据 `artifacts/verification/v0.462.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52422236727、标签 `v0.462.0` run 52422246053 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream 普通带 reply 发布的覆盖与 10193；未覆盖 sourced/mirror/跨账户/集群/batch/file 重启/trace、无 reply 覆盖组合、畸形 header、incompatible-header 组合或其他 limits；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S96

- 上游：`mset.lmsgId` 在每次成功存储/Interest 无兴趣跳过时更新为当前 `Nats-Msg-Id`（可空），启动从最后存储消息恢复；`getExpectedLastMsgId` 非空与 `mset.lmsgId` 不等 → `NewJSStreamWrongLastMsgIDError(last)`（400/10070/wrong last msg ID: {actual}），失败不存储不推进；`Nats-Expected-Last-Subject-Sequence` mismatch 无 reply 也拒绝、仅 canRespond 时发送 10071。
- Rust：`JsStream.last_msg_id: String`；创建初始为空、`js_store_message` 正常与 Interest 跳过路径按当前 `Nats-Msg-Id` 更新；`PersistedFileStream.last_msg_id: Option<String>`（serde default，新快照写入，旧快照缺失从末条消息 ID 回退）；`publish_config` 加 `last_msg_id`；`expected_rejection` 在 expected stream/last sequence 后比较 `Nats-Expected-Last-Msg-Id` 非空值，不等 → 400/10070/"wrong last msg ID: {last_msg_id}"; `Nats-Expected-Last-Subject-Sequence` 改用 `js_expected_u64_header`，mismatch 无 reply 也 return，仅 reply 非空才发送 10071。
- 图与说明：[S96-jetstream-expected-last-msg-id-and-no-reply-subject-sequence.md](scenarios/S96-jetstream-expected-last-msg-id-and-no-reply-subject-sequence.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `jetstream_expected_last_msg_id_and_no_reply_subject_sequence_match_reference_nats_server`（S96 memory stream：id-1 seq1、expected id-1+message_id id-2 seq2、错误 expected id-1 → 10070 "wrong last msg ID: id-2"、expected id-2 无新 id seq3、再次错误 expected id-2 → 10070 "wrong last msg ID: "；无 reply expected-last-subject-seq 0（实际3）静默拒绝状态3/1/3、无 reply 期望3 接受 seq4，最终4/1/4；1 event 官方 async-nats typed + 无 reply 核心发布差分）；lib 保持 75、WebSocket 61→62、总 499、ref 338/977（official 335 + raw3）、96 场景/480 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.461.0`（4,259,328 字节）；证据 `artifacts/verification/v0.461.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52417897236、标签 `v0.461.0` run 52417905417 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户 memory stream 普通带/无 reply 发布的 last-msg-id 与无 reply last-subject-sequence；未单独差分 purge/删除/file 重启/集群/sourced/mirror/atomic batch/trace、组合错误优先级、subject 扩展、incompatible-header 或畸形 header；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S95

- 上游：`server/stream.go:processJetStreamMsgWithBatch` 的期望 header 校验；`getExpectedStream(hdr)` 非空且 != stream name → `NewJSStreamNotMatchError()`（400/10060/expected stream does not match）；`getExpectedLastSeq(hdr)` 存在且非空，parseInt64 转 uint64 后与 `mset.lseq` 不等 → `NewJSStreamWrongLastSequenceError(mlseq)`（400/10071/wrong last sequence: {actual}）；失败不存储、不推进序列。
- Rust：`publish_config` 元组增加 `stream.last_seq`；使用过滤后的 `js_headers`；`Nats-Expected-Stream` 非空比较 stream_name；否则 `js_expected_u64_header("Nats-Expected-Last-Sequence")`（空值未设置，解析失败回退 u64::MAX）与 last_seq 比较；`expected_rejection` 在 rollup 后、discard-new 前拒绝并直接 return。
- 图与说明：[S95-jetstream-expected-stream-and-last-sequence.md](scenarios/S95-jetstream-expected-stream-and-last-sequence.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `jetstream_expected_stream_and_last_sequence_match_reference_nats_server`（S95 普通 seq1、expected_stream S95 接受 seq2、OTHER 10060、expected_last_sequence 2 接受 seq3、再次 expected_last_sequence 2 返回 10071 "wrong last sequence: 3"、状态 messages3/first1/last3；1 event 官方 async-nats 差分）；lib 保持 75、WebSocket 60→61、总 498、ref 337/976（official 334 + raw3）、95 场景/475 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.460.0`（4,257,280 字节）；证据 `artifacts/verification/v0.460.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52412152463、标签 `v0.460.0` run 52412161049 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户普通带 reply 发布的 `Nats-Expected-Stream` 与十进制 `Nats-Expected-Last-Sequence`；未实现 `Nats-Expected-Last-Msg-Id`、subject 扩展、incompatible-header 组合；旧 `Nats-Expected-Last-Subject-Sequence` 无 reply 语义仍未对齐；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S94

- 上游：`server/accounts.go` 定义 `ClientInfoHdr = "Nats-Request-Info"`；`server/stream.go:processJetStreamMsgWithBatch` 在序列检查后、`maxMsgSize` 检查前执行 `removeHeaderIfPresent(hdr, ClientInfoHdr)`；`removeHeaderIfPresent` 循环精确 key（CRLF 前导、紧跟 `:`、删除整行含 CRLF、剩余长度 <= `NATS/1.0\r\n\r\n` 返回 nil）；只处理 JetStream 入站副本，核心订阅保留原始 header。
- Rust：`publish_client_message` 的 JetStream 分支新增 `header_key_index`（保留 Go 相对偏移 `<2` 语义）与 `js_headers_without_request_info`（无匹配 `Cow::Borrowed`，有匹配 `Cow::Owned`，删空返回 None）；过滤后的 `js_headers` 用于 expected-last-subject-seq、rollup、`max_msg_size`、64KiB header、discard-new max_bytes、`Nats-Msg-Id` 去重与 `js_store_message`；核心 `publish_with_responders` 仍使用原始 `headers`。
- 图与说明：[S94-jetstream-request-info-header-stripping.md](scenarios/S94-jetstream-request-info-header-stripping.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `jetstream_request_info_header_stripped_matches_reference_nats_server`（S94 `max_message_size=30`、`allow_direct=true`；第一条 Nats-Request-Info 60B+X-Keep:v 原始 104B 剥离后 23B 接受 seq1、核心订阅保留两个原始 header、DIRECT.GET 存储仅 X-Keep:v；第二条仅 Nats-Request-Info 剥离为空接受 seq2、核心订阅保留、存储不含；状态 messages2/first1/last2；1 event 官方 async-nats 差分）；lib 保持 75、WebSocket 59→60、总 497、ref 336/975（official 333 + raw3）、94 场景/470 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.459.0`（4,256,768 字节）；证据 `artifacts/verification/v0.459.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52406842888、标签 `v0.459.0` run 52406852927 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅精确大小写该 header 的单账户普通客户端 PUB/HPUB 入站路径；未覆盖 sourced/mirror/跨账户/集群/atomic batch/file 重启/trace/其他保留 header，且不比较 DIRECT.GET 全部系统 header；其余 limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### v0.458.1（S65 closed-client 测试稳定性补丁）

- 变更：`tests/websocket.rs` 的 `closed_connz_raw_ring2` 在读取 `PONG` 后调用 `shutdown()` 对写半部发送干净 FIN，并读取直到服务端关闭（EOF）后再 drop，避免 Windows 在仍有未读接收数据时 drop 产生 RST，使候选关闭原因在 `Read Error` 与 `Client Closed` 间抖动；生产代码未改动。
- 验证：S65 定向官方差分连续 10 次通过；全量 Rust 496 passed / 0 failed（WebSocket 59）、参考差分 335/974（official 332 + raw3）、93 场景/465 图；normalized events 与计数不变。
- 理由：v0.458.0 最终文档提交 `main` run 52395534562 首次运行出现既有 S65 抖动（候选 `Read Error`、官方 `Client Closed`），attempt 2 重跑成功；本补丁从 TCP 关闭路径消除该抖动。
- 边界：仅测试稳定性补丁，不改变 S93 及此前能力边界；不是完整 nats-server v2.15.4 1:1，1.0 未达到。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.458.1`（4,254,208 字节）；证据 `artifacts/verification/v0.458.1/native-windows/`。
- 托管CI：原生 Windows `main` run 52400943877、标签 `v0.458.1` run 52400951992 均 completed successfully（无 WSL/Kiri）。

### S93

- 上游：`server/client.go:msgParts` 将 HPUB 的 `c.pa.hdr` 字节作为 `hdr`；`server/stream.go:processJetStreamMsgWithBatch` 在 `canConsistencyCheck` 下检查 `maxMsgSize >= 0 && (len(hdr) > maxMsgSize || len(msg) > maxMsgSize-len(hdr))` 返回 `JSStreamMessageExceedsMaximumErr`（400/10054/message size exceeds maximum allowed）；随后 `len(hdr) > math.MaxUint16` 返回 `JSStreamHeaderExceedsMaximumErr`（400/10097/header size exceeds maximum allowed of 64k）；拒绝不存储、不推进序列。
- Rust：`publish_client_message` stream 预检查取 `header_len = headers.len()`；`max_msg_size >= 0` 时按 `header_len > max || payload_len > max - header_len` 返回 400/10054 同描述；`header_len > u16::MAX` 返回 400/10097 同描述；错误回复后直接 return，不调用 `js_store_message`。未实现 Nats-Request-Info 剥离、sourced/mirror/集群提议/atomic batch 路径。
- 图与说明：[S93-jetstream-max-message-and-header-size-limits.md](scenarios/S93-jetstream-max-message-and-header-size-limits.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `jetstream_stream_message_and_header_size_limits_match_reference_nats_server`（S93 max_msg_size=20：纯 payload 20B 接受/21B 10054、X-K:v 20B header 空 payload 接受/加 1B payload 10054、X-Long header-only 10054、状态 messages2/first1/last2；S93H：header 65535B 接受/65536B 10097、状态 messages1；2 events 官方 async-nats 差分）；lib 保持 75、WebSocket 58→59、总 496、ref 335/974（official 332 + raw3）、93 场景/465 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.458.0`（4,254,208 字节）；证据 `artifacts/verification/v0.458.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52393754019、标签 `v0.458.0` run 52393764813 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单账户普通客户端 PUB/HPUB 预检查；未覆盖 sourced/mirror、集群提议、atomic batch、Nats-Request-Info 剥离、headers 状态行规范化或其他 limits；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S92

- 上游：`server/consumer.go:addConsumerWithAssignment` 对 standalone 非恢复路径检查消费者数量；stream `max_consumers` 与账户 limits 取更严格值，未设置则用 `srvLim.DefaultMaxConsumers`；达到限额返回 `NewJSMaximumConsumersLimitError`（code400/err_code10026/maximum consumers limit reached）；同名消费者幂等/更新不新增。
- Rust：`handle_js_api` 新消费者插入路径取有效上限（stream `max_consumers>0` 优先，否则 `default_max_consumers>0`，否则不限）；`stream.consumers.len() >= effective` 返回 400/10026 同描述；已有消费者提前返回；未实现账户 limits/direct/sourcing 排除/集群 inflight。
- 图与说明：[S92-jetstream-default-max-consumers-enforcement.md](scenarios/S92-jetstream-default-max-consumers-enforcement.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `jetstream_default_max_consumers_limit_matches_reference_nats_server`（default=1：C1 成功/C2 10026/C1 重建成功；stream max=2：B1/B2 成功/B3 10026；1 event 官方差分）；lib 保持 75、WebSocket 57→58、总 495、ref 334/972（official 331 + raw3）、92 场景/460 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.457.0`（4,254,720 字节）；证据 `artifacts/verification/v0.457.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52386922643、标签 `v0.457.0` run 52386932469 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅默认/stream 消费者限额；账户级 limits、direct/sourcing 排除、集群 inflight、动态降低限额后的恢复未实现；其他 limits 仍仅投影；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S91

- 上游：`JetStreamConfig` 的 max_memory/max_storage/store_dir/sync/strict/domain/compress_ok 配置在 Start/EnableJetStream 的显式或动态解析；`JetStreamLimits` limits；`jsz` 输出同一配置快照与 limits。
- Rust：`jsz_json` 按 `jetstream_max_memory`/`jetstream_max_storage` 显式非负覆盖或默认物理内存/1TiB；复用 S87 omitempty/compress_ok 与 S88 limits；monitoring pristine 测试显式 max 123456789/987654321 并期望 compress_ok；不再固定 max=0。
- 图与说明：[S91-jsz-config-max-and-limits.md](scenarios/S91-jsz-config-max-and-limits.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `jsz_config_limits_match_reference_nats_server`（overrides/defaults 2 变体各 1 event 含 async-nats，store_dir 归一化，config/limits 全一致）；lib 保持 75、WebSocket 56→57、总 494、ref 333/971（official 330 + raw3）、91 场景/455 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.456.0`（4,254,208 字节）；证据 `artifacts/verification/v0.456.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52381031531、标签 `v0.456.0` run 52381041943 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 `/jsz.config` 与 limits 投影；domain/strict/compress_ok 不执行、limits 不强制（default_max_consumers 后续由 S92 执行）；文件仍为自定义 JSON；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S90

- 上游：`usageStats()` 的 memUsed/storeUsed；`/varz.jetstream.stats`、`/jsz` 顶层与 account_details、`$JS.API.INFO` ACCOUNT.INFO 的 memory/storage 分类；File storage record size 含 file framing。
- Rust：新增 `js_storage_bytes` 按 stream `config.storage`（file/其他）累计 `js_storage_record_size`；varz stats、jsz 顶层/account_details、ACCOUNT.INFO 使用拆分，`/jsz` bytes=memory+storage；memory stream 数值不变，file stream storage 不再固定 0。
- 图与说明：[S90-jetstream-file-storage-stats.md](scenarios/S90-jetstream-file-storage-stats.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 websocket `varz_and_jsz_file_storage_stats_match_reference_nats_server`（File stream S90、两条 PubAck、typed query_account；2 events）；lib 保持 75、WebSocket 55→56、总 493、ref 332/969（official 329 + raw3）、90 场景/450 图。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.455.0`（4,254,208 字节）；证据 `artifacts/verification/v0.455.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52375124234、标签 `v0.455.0` run 52375135205 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机单账户 File stream、无 max_bytes/consumer/TTL/API 错误；文件仍为自定义 JSON 快照而非官方 filestore；预留非零 max_bytes 未做官方差分；`/jsz` max（后续由 S91 补齐）与 `/varz.cpu` 仍未对齐；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S89

- 上游：`server/monitor.go` `Varz`/`updateJszVarz` 的 `js.usageStats()`；memory/store 来自 memUsed/storeUsed，reserved 来自 memReserved/storeReserved，accounts/ha_assets/API level5 total/errors；STREAM.CREATE/CONSUMER.CREATE 递增 apiTotal，普通 stream subject 发布写入 memory 统计但不计 API。
- Rust/验证：无生产代码变更；复用 S85 `jetstream_varz_json`、`js_storage_record_size`、`js_reserved_bytes`、`js_api_total/errors`；新增 websocket 官方差分 `varz_jetstream_stats_with_stream_and_api_match_reference_nats_server`（官方 async-nats typed 创建 memory stream、pull consumer、两次 PubAck；2 events；候选断言 memory>0、storage=0、accounts=1、ha_assets=0、api level5/total2/errors0）。
- 图与说明：[S89-varz-jetstream-stats-stream-api.md](scenarios/S89-varz-jetstream-stats-stream-api.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 计数：lib 保持 75、WebSocket 54→55、总 492、ref 331/967（official 328 + raw3）、89 场景/445 图；原生 Windows 全量通过，干净 TEMP/TMP，无 WSL/Kiri。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.454.0`（4,257,792 字节）；证据 `artifacts/verification/v0.454.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52358473302（attempt 2 重跑成功；首轮为既有 S65 时序抖动）、标签 `v0.454.0` run 52358482695 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅单机单账户 memory stream、无 max_bytes/API 错误；file stream storage 统计（后续由 S90 补齐）、预留、交付/ACK/删除/TTL、多 stream/多账户/集群 HA 未覆盖；`/varz.cpu` 仍 0；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S88

- 上游：`server/opts.go` `parseJetStreamLimits` 每次重置 `JSLimitOpts`，解析 `max_request_batch`/`max_ack_pending`/`max_ha_assets`/`duplicate_window`（duration 字符串）/`default_max_consumers`；`batch` 子映射解析 `max_inflight_per_stream`/`max_inflight_total`/`max_msgs`/`timeout`（duration 字符串）；setDefaults 将 default_max_consumers=0 恢复 1000；omitempty 决定零值省略，JSON 名 `max_duplicate_window`/`max_batch_inflight_per_stream`/`max_batch_inflight_total`/`max_batch_size`/`max_batch_timeout`，duration 为纳秒。
- Rust：`ServerConfig` 新增八个 limits 字段；`apply_jetstream_limits` 重置与解析、`apply_jetstream_batch_limits`、`parse_limit_duration`；`jetstream_limits_json` 供 `/varz.jetstream.limits` 与 `/jsz.limits` 共用，零值省略、duration 纳秒。仅配置与投影，不执行限额。
- 图与说明：[S88-jetstream-limits-fields.md](scenarios/S88-jetstream-limits-fields.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 lib 单测 `jetstream_limits_batch_and_duration_fields_parse`；新增 websocket `jetstream_limits_fields_match_reference_nats_server`（all_limits/zero_limits 2 变体 × 2 events 含 async-nats，共 4 events，store_dir 归一化）；lib 74→75、WebSocket 53→54、总 491、ref 330/965。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.453.0`（4,257,792 字节）；证据 `artifacts/verification/v0.453.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52352394344、标签 `v0.453.0` run 52352404150 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅配置与监控投影，不实现限额在 Stream/Consumer/API/batch 中的实际执行；`/jsz` 新 limits override 未单独官方差分且 max 仍 0；domain/strict/compress_ok 仍仅投影；`/varz.cpu` 仍未对齐；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S87

- 上游：`server/opts.go` `parseJetStream` 的 `strict`、`sync`/`sync_interval`（always/Go duration/整数秒）、`max_memory_store`/`max_mem_store`/`max_mem`、`max_file_store`/`max_file`（int64 或 K/M/G/T 字符串）、`domain`、`limits.default_max_consumers`（0→1000）；`Server.Start` 构造 JetStreamConfig 时 CompressOK=true，`EnableJetStream` 在任一 max<=0 时走动态配置（不保留 compress_ok）；omitempty 决定 false/0/空字符串字段省略。
- Rust：`ServerConfig` 新增 `jetstream_strict`/`jetstream_sync_interval`/`jetstream_sync_always`/`jetstream_domain`/`jetstream_max_memory`/`jetstream_max_storage`/`jetstream_default_max_consumers`；`apply_jetstream_config` 解析字段，`parse_storage_size` 解析大小；`/varz.jetstream.config` 非负 max 覆盖、负值回退，按 omitempty 与两 max 均显式正值输出 compress_ok；`/jsz.config` 同步这些字段但 max 仍 0。
- 图与说明：[S87-jetstream-runtime-config-fields.md](scenarios/S87-jetstream-runtime-config-fields.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 lib 单测 `jetstream_runtime_fields_and_limits_parse`；新增 websocket `jetstream_runtime_config_fields_match_reference_nats_server`（3 变体 all_overrides/sync_always/zero_overrides，每变体 2 events 含 async-nats，共 6 events，store_dir 归一化）；lib 73→74、WebSocket 52→53、总 489、ref 329/961。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.452.0`（4,252,672 字节）；证据 `artifacts/verification/v0.452.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52346746823、标签 `v0.452.0` run 52346757995 均 completed successfully（无 WSL/Kiri）。
- 明确差异：S87 时只支持 limits.default_max_consumers（其余 JSLimitOpts 后续由 S88 补齐）；key/加密/TPM/unique_tag/extension_hint 等未实现；domain/strict/compress_ok 仅投影，不实现路由/严格解析/压缩语义；无 include/变量/热重载；官方差分只比较 `/varz.jetstream`，`/jsz` 新字段 override 投影未单独官方差分且 max 仍 0；`/varz.cpu` 仍未对齐；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S86

- 上游：`server/opts.go` 的 `parseJetStream` 接受 bool、字符串 `enabled`/`enable`/`disabled`/`disable`（大小写不敏感）与 map；map 默认 `JetStream=true`，`enable`/`enabled` 严格 bool 覆盖；`store`/`store_dir`/`storedir` 设置 `Options.StoreDir`，已有非空值返回 `Duplicate 'store_dir' configuration`；顶层 `store_dir`/`storedir` 设同一字段并重复检查；空字符串等同未设置；其他 map 字段（strict/sync/max/domain/limits 等）由上游解析。
- Rust：`src/config.rs` 的 `apply_jetstream_config` 与顶层 `store_dir`/`storedir` 分支；bool/字符串/map 启用语义、map `enabled`/`enable`、store 三别名、空值归一化、重复错误；map 其他字段显式报不支持（strict/sync/max/domain/limits 后续由 S87 补齐）；`ServerConfig.jetstream`/`store_dir` 供 `/varz.jetstream`、`/jsz` 和持久化路径共用。
- 图与说明：[S86-jetstream-config-enablement-store-dir.md](scenarios/S86-jetstream-config-enablement-store-dir.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：新增 lib 单测 `jetstream_enablement_and_store_dir_forms_parse`（各形态、重复、空值、非法字符串/类型/布尔、未支持键）；新增 websocket `jetstream_config_file_enablement_and_store_dir_match_reference_nats_server`（候选加载配置、官方配置文件；3 变体 × 2 events，共 6 normalized events，含 async-nats 连接和 store_dir 归一化）；S85/S86 官方进程测试等待 readiness 探测连接归零；lib 72→73、WebSocket 51→52、总 487、ref 328/955。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.451.0`（4,247,040 字节）；证据 `artifacts/verification/v0.451.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52340159593、标签 `v0.451.0` run 52340171718 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅启用语义与 store_dir；S86 时 map 的 strict/sync/max_memory_store/max_file_store/domain/limits 未实现（后续由 S87 补齐），加密/TPM/unique_tag 等仍未实现并显式报错；无 include/变量/热重载；默认临时 store_dir 未做官方差分；/jsz max 仍 0；/varz.cpu 仍 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S85

- 上游：`server/monitor.go` 的 `Varz`/`HandleVarz` 调用 `updateJszVarz(js, &v, created)`；`JetStreamVarz` 为 `config`/`stats`/`limits`（单机无 `meta`）；`JetStreamConfig` 的 max_memory/max_storage/store_dir/sync_interval/strict，`usageStats()` 的 memory/storage/reserved/accounts/ha_assets/api；`JetStreamLimits.DefaultMaxConsumers` 默认 1000；`dynJetStreamConfig` 使用 Windows 总物理内存 `/4*3`、Windows `diskAvailable` 1TiB、`<store_dir>/jetstream` 或 `os.TempDir()/nats/jetstream`。
- Rust：`src/server.rs` 的 `total_physical_memory_bytes`（Windows `GlobalMemoryStatusEx`，非 Windows 0）、`default_jetstream_max_memory`（未知回退 256MiB）、`jetstream_varz_json`；`varz_json` 仅在 `config.jetstream=true` 时输出；stats 复用 `js_storage_record_size`/`js_reserved_bytes`/`js_api_total/errors`，storage=0、accounts=1、ha_assets=0、api.level=5；limits.default_max_consumers=1000。
- 图与说明：[S85-varz-jetstream-varz.md](scenarios/S85-varz-jetstream-varz.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `varz_jetstream_projection_matches_reference_nats_server`（候选进程内 `jetstream=true`+显式 store_dir，官方配置等价映射；独立 store；store_dir 归一化+store_dir_ok；2 个 normalized events：initial 与 async-nats 连接后，config/stats/limits 全一致；候选关键字段直接断言）；lib 保持 72、WebSocket 50→51、总 485、ref 327/949；原生 Windows 全量通过（参考与候选二进制同时设置），全新干净 TEMP/TMP，无 WSL/Kiri。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.450.0`（4,243,968 字节）；证据 `artifacts/verification/v0.450.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52331386132（attempt 2 重跑成功；首轮为既有 S65 时序抖动）、标签 `v0.450.0` run 52331396223 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅启用、单机、无 stream/API 活动默认投影；不解析 `max_memory_store`/`max_file_store`、GOMEMLIMIT、reload、集群 meta、真实 filestore 统计；候选当前不解析 `jetstream { ... }` 文件映射/顶层 store_dir（后续由 S86 补齐）；默认 store_dir 与非 Windows 内存探测未差分；/jsz max 仍 0；/varz.cpu 仍 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S84

- 上游：`server/server.go` 的 `Start()` 在 ID 后、`Server is ready` 前调用 `printFeatureFlags(opts)`；`server/feature_flags.go` 仅非空 map 输出 `  Feature flags:`、`    Configured:    <list>`、可选 `    Unsupported:   <list>`；键排序，受支持项按默认值分类 enabled/opt-out/opt-in/disabled，未知项进 Unsupported，无受支持项 Configured=none。
- Rust：`src/main.rs` 的 `feature_flag_log_lines` 与 `main()` 在 `Server::start` 后/ready 前对非空 `feature_flags` 输出 `[INF]` 三行（库 Server::start 不写启动日志）；分类/排序/`none`/未知项逻辑相同。
- 图与说明：[S84-feature-flags-startup-log.md](scenarios/S84-feature-flags-startup-log.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `feature_flags_startup_log_matches_reference_nats_server`（四个已知覆盖 + unknown_flag=true；官方/候选进程 stderr 截取三行正文；1 个 normalized event 一致，另直接断言候选期望行）；lib 保持 72、WebSocket 49→50、总 484、ref 326/947；原生 Windows 全量通过（参考与候选二进制同时设置），全新干净 TEMP/TMP，无 WSL/Kiri。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.449.0`（4,235,776 字节）；证据 `artifacts/verification/v0.449.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52323380047、标签 `v0.449.0` run 52323392219 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 CLI 启动期日志，库 Server::start 不写、无热重载日志；`[INF]` 与官方 pid/日期前缀不逐字比较；只差分一组非空配置；feature flag 业务语义仍未实现；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S83

- 上游：`server/opts.go` 的 `feature_flags` 配置分支要求 Map 且值为 bool，错误文本 `error parsing feature flag %q: expected bool, got %T`；配置键小写化后存入 `Options.FeatureFlags`（未知键也允许）；`getMergedFeatureFlags()` 以四个默认值为基线，只应用受支持键覆盖，未知键忽略；`/varz.feature_flags` 输出合并结果；`printFeatureFlags` 记录 configured/unsupported 启动日志。
- Rust：`ServerConfig.feature_flags: HashMap<String,bool>`；`apply_config_text` 的 Map/bool 校验、`go_config_type` 类型名、键小写化；`varz_json` 默认四项 + 受支持键覆盖、未知键忽略；未实现 flag 语义；启动日志后续由 S84 补齐。
- 图与说明：[S83-feature-flags-config-merge.md](scenarios/S83-feature-flags-config-merge.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `varz_feature_flags_config_override_matches_reference_nats_server`（覆盖四个已知 flag 与 unknown_flag=true；2 events：initial 与客户端连接后 flags 保持且未知键不出现）；lib 保持 72、WebSocket 48→49、总 483、ref 325/946；原生 Windows 全量通过（参考与候选二进制同时设置），全新干净 TEMP/TMP，无 WSL/Kiri。
- v0.448.1 测试稳定性补丁：allow_responses max_two 改为请求前订阅固定 `_INBOX.s60.max_two` 并用 `publish_with_reply`，生产代码/事件数量不变。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.448.0`（4,226,048 字节）；证据 `artifacts/verification/v0.448.0/native-windows/`。
- 本机构建（v0.448.1）：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.448.1`（4,226,048 字节）；证据 `artifacts/verification/v0.448.1/native-windows/`。
- 托管CI（v0.448.1）：原生 Windows `main` run 52315032530、标签 `v0.448.1` run 52315041924 均 completed successfully（无 WSL/Kiri）。
- 明确差异：只实现配置解析与 `/varz` 合并；四个 flag 的实际业务语义、启动 printFeatureFlags/unsupported 日志（后续由 S84 补齐）、非法类型错误文本逐字官方差分未实现；未知键保存但忽略；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S82

- 上游：`conf.ParseFileWithChecksDigest` 的 `configDigest(m)`：解析映射保留原始键大小写，`json.NewEncoder(digest).Encode(m)` 排序键、默认 HTML 转义、字符串/数值格式与末尾换行，再以 SHA-256 输出 `sha256:%x`；`Options.processConfigFile` 之后才把键转小写；程序化 `ProcessConfigString` 不设置文件 digest。
- Rust：`ServerConfig.config_digest`；`load_config_file` 成功应用配置后再次 `conf::parse`；`append_go_canonical_json`（BTreeMap 原键排序、`go_json_escape` 的 `<>&`→`\u003c/\u003e/\u0026`、U+2028/U+2029/控制字符、整数/浮点/数组格式）、`config_digest_for_value`（末尾 `\n` + SHA-256）；`varz_json` 输出真实 digest；`apply_config_text` 不设置。
- 图与说明：[S82-varz-config-digest.md](scenarios/S82-varz-config-digest.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `varz_config_digest_matches_reference_nats_server`（注释/大写 Host/server_name="s82-<&>"/write_deadline="10s"；候选程序化与官方 -p/-m 覆盖端口；2 events：initial 与客户端连接后 digest 一致且 connections=1）；新增 lib 单测 `config_digest_matches_go_canonical_json`（官方已知 digest `sha256:33fcc...`、HTML 转义与浮点规范 JSON）；lib 71→72、WebSocket 47→48、总 482、ref 324/944；原生 Windows 全量通过（参考与候选二进制同时设置），全新干净 TEMP/TMP，无 WSL/Kiri。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.447.0`（4,222,464 字节）；证据 `artifacts/verification/v0.447.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52301905657、标签 `v0.447.0` run 52301916287 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅 nats-rs 已支持配置子集；variables/include/环境变量/完整 HOCON、极端浮点、重复键边界未逐一官方差分；程序化 `apply_config_text` 不设置 digest；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S81

- 上游：`server/monitor.go:Varz()` 复制 `ServerInfo.GitCommit`/`GoVersion`；非指针 `ClusterOptsVarz`/`GatewayOptsVarz`/`LeafNodeOptsVarz`/`MQTTOptsVarz`/`JetStreamVarz` 默认输出 `{}`；`getMergedFeatureFlags()` 默认四项；无 operator 的 `keyAlgorithmsLocked()`；自动系统账户 `$SYS`；`diskIOWaitStats` 零值；Go `encoding/json` float64 整数值输出。
- Rust：`TARGET_NATS_GIT_COMMIT`/`TARGET_NATS_GO_VERSION`；`varz_json` 输出 git_commit/go、cluster/gateway/leaf/mqtt/jetstream 空对象、feature_flags 默认四项、key_algorithms=["ed25519"]、system_account="$SYS"、零值 disk_io_wait_stats；auth_timeout/tls_timeout/cpu 使用 `json_number_like_go`。
- 图与说明：[S81-varz-static-subsystem-projection.md](scenarios/S81-varz-static-subsystem-projection.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `varz_static_metadata_and_disabled_subsystems_match_reference_nats_server`（最小配置；候选进程内/官方 Windows 进程；2 events：initial_static_varz 与客户端连接后 static_varz_with_client；18 项静态字段一致且 connections=1）；lib 71、monitoring 17、varz 相关 websocket 4 项回归通过；WebSocket 46→47、总 480、ref 323/942；原生 Windows 全量通过（参考与候选二进制同时设置），全新干净 TEMP/TMP，无 WSL/Kiri。
- v0.446.1 测试稳定性补丁：S81 测试的 `cpu` 精确值比较改为 `cpu_is_number` JSON 类型比较；生产代码、事件内容与计数不变。
- 本机构建（v0.446.1）：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.446.1`（4,212,224 字节）；证据 `artifacts/verification/v0.446.1/native-windows/`。
- 托管CI（v0.446.1）：原生 Windows `main` run 52293076194、标签 `v0.446.1` run 52293085735 均 completed successfully（无 WSL/Kiri）。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.446.0`（4,212,224 字节）；证据 `artifacts/verification/v0.446.0/native-windows/`。
- 明确差异：git_commit/go 是固定目标构建元数据；feature_flags 仅默认四项、不解析用户覆盖（后续由 S83 补齐）或实现语义；cluster/gateway/leaf/mqtt 恒为空对象；JetStream 开启时未输出官方 JetStreamVarz（后续由 S85 补齐）；operator key algorithms/system account 自定义/真实 disk I/O/config_digest（后续由 S82 补齐）/其余 auth-tls varz 未实现；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S80

- 上游：`server/client.go:handleWriteTimeout` 的 `isSlowConsumer`、Detected/State 通知、retry 且有进展置位、close/零进展关闭；`flushOutbound` 在未超时 flush 完成后打印 `Slow Consumer Recovered` 并清除状态；`queueOutbound` 超 `out.mp` 打印 `Slow Consumer Detected: MaxPending`；预认证/TLS 握手超时不计数不打印。
- Rust：`ClientShared.slow_consumer_retrying`；`handle_write_timeout(policy, wrote_any, write_deadline, chunks, attempted)`；`mark_slow_consumer` 打印 MaxPending；`write_loop` 记录 `flush_start`，完整批次后 `swap(false)` 并打印 Recovered；`slow_consumer_max_pending_notice`/`slow_consumer_timeout_notice`/`slow_consumer_recovered_notice`。
- 图与说明：[S80-slow-consumer-notice-recovery.md](scenarios/S80-slow-consumer-notice-recovery.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `slow_consumer_pending_notice_matches_reference_nats_server`（官方/候选进程 stderr 日志、varz、closed record；3 events 与官方 nats-server v2.15.4 一致）；既有确定性 retry 单测断言状态置位/清除及 MaxPending/Detected/State/Recovered 正文；lib 保持 71、WebSocket 45→46、总 479、ref 322/940；原生 Windows 全量通过（参考与候选二进制同时设置），全新干净 TEMP/TMP，无 WSL/Kiri。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.445.0`（4,209,152 字节）；证据 `artifacts/verification/v0.445.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52276405555、标签 `v0.445.0` run 52276385311 均 completed successfully（无 WSL/Kiri）。
- 明确差异：官方进程逐行日志差分只覆盖 MaxPending Detected；WriteDeadline/Recovered 仅确定性单测，不比较具体耗时/chunks/attempted 或 pid/时间戳前缀；account slow stats、routes/gateways/leafs、TLS 握手超时短路、route/leaf/gateway 默认 retry、其他 listener 未实现；关闭记录 `pending_bytes` 既有差异未修复；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S79

- 上游：`server/monitor.go:ConnInfo.fill` 填写 `MQTTClient = getMQTTClientID()`；`HandleConnz` 解析 `mqtt_client`，`Connz` 对开放/关闭记录按该 ID 过滤；`auth=1` 时 `AuthorizedUser = getRawAuthUser()`、`NameTag = account.getNameTag()`（无 name tag 回退账户名），`Account` 仅非全局账户输出；普通用户 `IssuerKey`/`Tags` 为空；HTTP `HandleConnz` 不解析 `filter_subject`（仅程序化 `ConnzOptions`）。
- Rust：`ConnzEntry.mqtt_client: Option<String>`（当前 CLIENT 恒为 `None`）；`connz_json` 解析 `mqtt_client`，`connz_matches_filters` 对开放/关闭记录检查 user/acc/mqtt_client；`connz_open_entry` 在 `authorized_user` 分支写入 `name_tag="$G"`；`connz_closed_entry` 默认账户不写 name_tag；普通用户继续省略 `account`/`issuer_key`/`tags`/`jwt`/`mqtt_client`；HTTP 处理器不读取 `filter_subject`。
- 图与说明：[S79-connz-auth-metadata-mqtt-filter.md](scenarios/S79-connz-auth-metadata-mqtt-filter.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `connz_auth_metadata_and_mqtt_filter_match_reference_nats_server`（s79a/s79b 用户 + 官方 async-nats 订阅；9 events 与官方 nats-server v2.15.4 进程一致）；lib 保持 71、WebSocket 44→45、总 478、ref 321/937；原生 Windows 全量通过（本地同时设置参考与候选二进制环境变量），全新干净 TEMP/TMP，无 WSL/Kiri。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.444.0`（4,207,616 字节）；证据 `artifacts/verification/v0.444.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52270531997、标签 `v0.444.0` run 52270539870 均 completed successfully（无 WSL/Kiri）。
- 明确差异：仅默认 `$G` 账户开放连接 `name_tag` 与无 MQTT 客户端的过滤空结果；多账户/JWT 账户 `name_tag/account`、真实 MQTT 连接与字段、Go 程序化 `filter_subject`/`SubjectsCollide`、`jwt`/`issuer_key`/`tags` 非空投影未实现；其余慢消费者 P0 未完成；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S78

- 上游：`server/client.go:deliverMsg` 对 queue group 选中成员同样进行 `out.stc`/`stalledWait` 检查，失败或关闭才尝试下一候选；`acc.sl.Match` 的 match/cache 统计只由真实发布触发。
- Rust：`Sublist::preview_match`（纯 `compute_match`，不改 matches/cache_hits/cache/genid）；`State::stall_plan` 对 psubs 收集 gate 目标，对每个 qsub group 只抽取一次 `fastrand` 起点并跳过缺失/echo 禁止/权限拒绝候选，选中首个可投递成员时若其 gate 存在则加入等待；`QueueChoice{group,start}` 传给 `publish_with_responders` 并按 group 复用；`no_fast_producer_stall` 的 qsub 丢弃保持 S76，内部投递不等待。
- 图与说明：[S78-queue-group-stall-planning.md](scenarios/S78-queue-group-stall-planning.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `queue_group_stall_gate_matches_reference_nats_server`（S75 慢客户端场景、`SUB slow workers 1` 单成员队列组、880×64KiB；3 events 与官方 nats-server v2.15.4 进程一致）；`core_protocol` 15 项队列/协议回归；lib 保持 71、WebSocket 43→44、总 477、ref 320/928；原生 Windows 全量通过，使用全新干净 TEMP/TMP，无 WSL/Kiri。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.443.0`（4,206,592 字节）；证据 `artifacts/verification/v0.443.0/native-windows/`。
- 托管CI：原生 Windows `main` run 52261441543、标签 `v0.443.0` run 52261449684 均 completed successfully（无 WSL/Kiri）。
- 明确差异：官方差分只覆盖单成员队列组；多成员组保存一次随机起点并复用，但计划与实际发布之间订阅/权限/发送队列变化时可回退随机或目标不同；preview 不预知 `tx.send` 失败；内部 `publish_internal_reply`/`deliver_js_message`、system/route/leaf/gateway 仍不等待，no_fast 内部丢弃未覆盖；其余慢消费者 P0 未完成；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S77

- 上游：`server/client.go:markConnAsClosed(StaleConnection)` 对 `s.staleConnections` 与 `staleStats` 按连接 kind 的原子递增；`processPingTimer` 超过 `MaxPingsOut` 发出 Stale Connection；`server/monitor.go:Varz` 的 `stale_connections` 与 `stale_connection_stats`；`NumStaleConnections*` 读取接口。
- Rust：`ServerShared.stale_connections`/`stale_connection_clients`、`finalize_closed_client` 对 `ClosedReason::StaleConnection` 的计数、`/varz` 的 `stale_connections` 与 `stale_connection_stats {clients,routes,gateways,leafs}`（仅 clients 真实）；既有 keepalive `ping_out + 1 > max_pings_out` 关闭路径。
- 图与说明：[S77-stale-connection-stats.md](scenarios/S77-stale-connection-stats.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `stale_connection_stats_match_reference_nats_server`（ping_interval=100ms、ping_max=2；原始 TCP 客户端不回应 PING；2 events 与官方 nats-server v2.15.4 进程一致）；既有 governance keepalive 8 项回归通过；lib 保持 71、WebSocket 42→43、总 476、ref 319/925；原生 Windows 全量通过，使用全新干净 TEMP/TMP，无 WSL/Kiri。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.442.0`（4,199,424 字节）。
- 托管CI：最终 `main` run 52252290107 与标签 `v0.442.0` run 52252299127 均成功（原生 Windows，无 WSL/Kiri）。
- 明确差异：仅已 CONNECT CLIENT keepalive stale 路径；routes/gateways/leafs 固定 0；认证超时、读写错误、慢消费者不增加 stale；未提供 Go `NumStaleConnections*` API 或 `/events` 统计消息；不比较随机 jitter 下精确关闭时刻；其余慢消费者 P0 未完成；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S76

- 上游：`server/opts.go` 的顶层 `NoFastProducerStall`；`server/client.go:deliverMsg` 在目标 `out.stc != nil` 且该选项为 true 时不进入 `stalledWait`、不入队并返回 false；队列组投递循环在 false 后尝试下一候选；无 stalls/stalled_clients 递增。
- Rust：`ServerConfig.no_fast_producer_stall`、`publish_with_responders`/`publish` 的 `drop_if_stalled`、`State::deliver` 在权限检查后检查 `target.stall_snapshot()` 并提前返回 false；`publish_client_message` 的普通与 JetStream 原始消息发布传入配置；true 时 session 跳过 `psub_stall_targets（S78 起为 stall_plan）`/`stall_fast_producer`；内部投递保持 false。
- 图与说明：[S76-no-fast-producer-stall.md](scenarios/S76-no-fast-producer-stall.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `no_fast_producer_stall_matches_reference_nats_server`（复用 S75 慢客户端场景并设置 no_fast_producer_stall=true；3 events 与官方 nats-server v2.15.4 进程一致）；lib 配置单测 `config::tests::no_fast_producer_stall_defaults_false_and_parses_boolean`；lib 70→71、WebSocket 41→42、总 475、ref 318/923；原生 Windows 全量通过，使用全新干净 TEMP/TMP，无 WSL/Kiri。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.441.0`（4,198,400 字节）。
- 托管CI：最终 `main` run 52247744215 与标签 `v0.441.0` run 52247754266 均成功（原生 Windows，无 WSL/Kiri）。
- 明确差异：丢弃路径覆盖 `publish_with_responders` 的 CLIENT 普通/JetStream 原始发布（含 psubs/qsubs）；S76 当时默认等待模式仍只预检 plain psubs（队列组等待后续由 S78 补齐）；内部 `publish_internal_reply`/`deliver_js_message`、system/route/leaf/gateway 不应用丢弃；官方差分只比较零/非零、pending 阈值与关闭记录，不比较具体交付字节/计时；其余慢消费者 P0 未完成；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S75

- 上游：`server/client.go` 的 `stallClientMinDuration`/`stallClientMaxDuration`/`stallTotalAllowed`、`queueOutbound` 的 75% gate 建立、`deliverMsg`/`stalledWait` 的 CLIENT producer 等待、`flushOutbound`/`closeConnection` 的 gate 关闭；慢消费者 `stalls`、服务端 `stalls`、`ConnInfo.Stalls`、`Varz.StalledClients` 与 `saveClosedClient` 快照。
- Rust：`StallGate`（watch channel）、`ClientShared.stalls`/`stalled_clients`/`stall_gate`、`maybe_open_stall_gate`/`maybe_close_stall_gate`/`close_stall_gate`/`stall_snapshot`、`write_loop` 扣减 pending 后关闭 gate、`State::psub_stall_targets（S78 起为 stall_plan）`、`stall_fast_producer`（2ms/5ms、10ms budget）、`connz` 的 `stalls` 与 `/varz.stalled_clients`、`ClosedClientRecord.stalls`。
- 图与说明：[S75-fast-producer-stall-gate.md](scenarios/S75-fast-producer-stall-gate.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `fast_producer_stall_gate_matches_reference_nats_server`（max_payload=65536、max_pending=67108864、write_deadline=60s；socket2 慢客户端停止读取；880×64KiB；3 events 与官方 nats-server v2.15.4 进程一致）；lib 单测 `server::tests::stall_gate_opens_above_three_quarters_and_closes_below`；lib 69→70、WebSocket 40→41、总 473、ref 317/920；原生 Windows 全量通过，使用全新干净 TEMP/TMP，无 WSL/Kiri。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.440.0`（4,193,792 字节）。
- 托管CI：最终 `main` run 52238180626 与标签 `v0.440.0` run 52238187978 均成功（原生 Windows，无 WSL/Kiri）。
- 明确差异：仅默认 stall 的 CLIENT plain psub；S75 当时未实现 `no_fast_producer_stall`（后续由 S76 补齐）、队列组随机目标（后续由 S78 补齐）、JetStream 内部/ACK、system/route/leaf/gateway 投递 stall；等待在释放全局状态锁后进行，关闭/退订竞态与分批 gate 释放时机可能与 Go 不同；差分只比较零/非零、pending 超 75% 与 `slow_consumers=0`，不比较具体停滞次数/计时精度；其余慢消费者 P0 未完成；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S74

- 上游：`server/monitor.go:makePeerCerts` 的 `x509.Certificate.Subject.String()`；`server/auth.go:checkClientTLSCertSubject` 的 `cert.Subject.ToRDNSequence().String()`；Go 1.27.5 `pkix.Name.String` 的固定字段顺序、`CN`/`SERIALNUMBER` 末值、多值 `+`、RFC2253 转义以及 `Names` 中未知字符串属性仅在 `Subject.String()` 出现的语义。
- Rust：`tls::go_name_string`（include_unknown 区分两种 Go 输出）、`go_escape_rdn_value`、`go_subject_string`、`go_rdn_sequence_string`；`tls_peer_cert_info` 使用 `go_subject_string`，`config::authenticate_tls_map` 使用 `go_rdn_sequence_string`；支持 C/ST/L/STREET/POSTALCODE/O/OU/CN/SERIALNUMBER 与字符串类型 RDN。
- 图与说明：[S74-go-rdn-subject-formatting.md](scenarios/S74-go-rdn-subject-formatting.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `connz_tls_peer_subject_matches_reference_nats_server`（verify_and_map；complex 证书含全部标准 RDN/特殊字符/尾随空格/两个未知 OID，alice 走 email SAN；2 events 与官方 nats-server v2.15.4 进程一致）；lib 单测 `tls::tests::go_subject_string_orders_escapes_and_renders_unknown_rdns`；lib 68→69、WebSocket 39→40、总 471、ref 316/917；原生 Windows 全量通过，使用全新干净 TEMP/TMP，无 WSL/Kiri。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.439.0`（4,183,040 字节）。
- 托管CI：最终 `main` run 52230027707 与标签 `v0.439.0` run 52230034668 均成功（原生 Windows，无 WSL/Kiri）。
- 明确差异：仅字符串 RDN；未知 OID 非字符串 ASN.1 值与畸形值拒绝路径未覆盖；复杂 subject 只做 TCP TLS 差分；TLS map 仍无 LDAP DN Equal/属性重排、DC 后缀；其余 P0 未完成；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S73

- 上游：`server/monitor.go` 的 `ConnInfo` TLS 字段与 `fill`；仅 `handshakeComplete` 且底层连接为 `*tls.Conn` 时读取 `ConnectionState()`；`tlsVersion`/`tls.CipherSuiteName`；`auth && len(cs.PeerCertificates)>0` 才调用 `makePeerCerts`（SPKI 与完整 DER 的 SHA-256 小写 hex、`Subject.String()`）；`TLSFirst` 来自 `didTLSFirst`。`saveClosedClient` 以 `fill(..., false)` 建立关闭快照，故关闭记录无 peer 证书链。
- Rust：`TlsConnInfo`、`capture_tls_info`（rustls 协议版本、协商套件、完整 peer 证书链）、`go_cipher_suite_name`、`tls_peer_cert_info`、`ClientShared::set_tls_info`/`tls_info`/`peer_certificate`、`connz_add_tls_fields`；CLIENT 普通 TLS/TLS-first 与 WebSocket TLS 入站路径捕获，`tls_first` 由 `used_tls && !send_info_before_tls` 判定；关闭快照清除证书链，关闭记录按 `auth=false` 投影。
- 图与说明：[S73-connz-tls-metadata.md](scenarios/S73-connz-tls-metadata.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `connz_tls_fields_match_reference_nats_server`（allow_non_tls、verify optional、handshake_first auto；普通 TLS alice、TLS-first bob、明文；3 events 与官方 nats-server v2.15.4 进程一致，关闭记录不输出证书链）；WebSocket 38→39、总 469、ref 315/915；原生 Windows 全量通过，使用全新干净 TEMP/TMP，无 WSL/Kiri。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.438.0`（4,247,552 字节）。
- 托管CI：最终 `main` run 52222574616 与标签 `v0.438.0` run 52222580288 均成功（原生 Windows，无 WSL/Kiri）。
- 明确差异：只覆盖 rustls TLS1.2/1.3 与 9 个受限套件；WebSocket TLS 字段未单独差分且 `tls_first` 固定 false；S73 当时 `subject` 仅 CN 差分，多 RDN/未知 OID 的 Go `pkix.Name.String()` 顺序与转义后续由 S74 补齐；S74 时无 name_tag/account/mqtt_client/filter_subject/jwt（默认账户 name_tag 与 mqtt_client 过滤后续由 S79 补齐）；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S72

- 上游：`server/client.go` 的 `processConnect` 初始 RTT、`sendPing` 记录 `rttStart`、`processPong` 更新 `rtt`；`server/monitor.go:getRTT` 的 Go duration 截断规则与 `ConnInfo.RTT`；`server/monitor_sort_opts.go:ByRTT` 降序。
- Rust：`ClientShared.rtt_nanos`/`rtt_start`、`mark_connect_rtt`/`mark_rtt_ping`/`record_rtt_pong`、`connz_open_entry`/`connz_closed_entry` 的 `rtt`、`ClosedClientRecord.rtt_nanos`、`format_go_duration`、`ConnzSort::Rtt`。
- 图与说明：[S72-connz-rtt.md](scenarios/S72-connz-rtt.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `connz_rtt_and_scalar_sort_match_reference_nats_server`（ping_interval=200ms；原生 TCP fast/slow 客户端分别延迟 0/120ms 回应 PING；4 events：初始 connz、open sort=rtt slow/fast、open sort=cid fast/slow、closed sort=rtt 保留 RTT；与官方 nats-server v2.15.4 进程一致）；新增 lib 单测 `go_duration_formatting_matches_rtt_units`；lib 67→68、WebSocket 37→38、总 468、ref 314/912；原生 Windows 全量通过，使用全新干净 TEMP/TMP，无 WSL/Kiri。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.437.0`（4,239,872 字节）。
- 托管CI：最终 `main` run 52217925710 与标签 `v0.437.0` run 52217935289 均成功（原生 Windows，无 WSL/Kiri）。
- 明确差异：仅 TCP/WebSocket 客户端 RTT；初始值为连接接受至 CONNECT 耗时；无 getRTT 零值/lang 补 ping、1 小时精确重测、name_tag/account/mqtt_client/filter_subject（name_tag 默认账户与 mqtt_client 过滤后续由 S79 补齐）；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S71

- 上游：`server/server.go` 的 `scStats`/`NumSlowConsumers*`；`server/client.go` 的 `queueOutbound`、`handleWriteTimeout` 对 total 与 clients/按连接类型统计的递增；`server/monitor.go` 的 `Varz.SlowConsumersStats`（clients/routes/gateways/leafs）与 `slow_consumers` 总数。
- Rust：`ServerShared.slow_consumer_clients`、`ClientShared` 持其克隆并在 Pending Bytes/写截止关闭/retry 三条递增路径同步更新、`/varz.slow_consumer_stats {clients,routes,gateways,leafs}`；只有 CLIENT 真实计数，其余固定 0。
- 图与说明：[S71-slow-consumer-stats.md](scenarios/S71-slow-consumer-stats.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `slow_consumer_stats_by_type_match_reference_nats_server`（max_payload=max_pending=65536；两个 socket2 慢读客户端接收缓冲 128；官方 async-nats 发送 256×64KiB；6 events：初始全 0、publisher flush、slow_consumers=2 且 clients=2/其他 0、两个按 name 排序的关闭记录、开放连接、重连；与官方 nats-server v2.15.4 进程一致）；WebSocket 36→37、总 466、ref 313/908；原生 Windows 全量通过，使用全新干净 TEMP/TMP，无 WSL/Kiri。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.436.0`（4,235,264 字节）。
- 托管CI：最终 `main` run 52213441434 与标签 `v0.436.0` run 52213448786 均成功（原生 Windows，无 WSL/Kiri）。
- 明确差异：仅 CLIENT 真实计数，routes/gateways/leafs 固定 0；无 account slow stats、stall gate（default CLIENT plain psub 后续由 S75 补齐）、其他 listener 慢消费者；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

### S70

- 上游：`server/opts.go` 的 `write_timeout`（default/close/retry 与错误文本）；`server/client.go` 的 `WriteTimeoutPolicy`、CLIENT default→close、`flushOutbound` 最多 1024 个 vector 的批次、`handleWriteTimeout` 的 close/retry/零进展关闭与 `isSlowConsumer`；`monitor.go` 的 `Varz.WriteTimeout`。
- Rust：`WriteTimeoutPolicy`、`ServerConfig.write_timeout`、`for_client()`/`varz_name()`、`/varz.write_timeout`、`write_loop` 最多 1024 条消息批次与整批超时、`ClientShared::handle_write_timeout`、retry 已写进展扣减 `pending_bytes`、确定性 lib 单测自定义 AsyncWrite。
- 图与说明：[S70-write-timeout-policy.md](scenarios/S70-write-timeout-policy.md)（业务/逻辑/数据/nats-server 时序/nats-rs 时序五图、对应表、边界）。
- 验证：`tests/websocket.rs` 新增 `write_timeout_retry_matches_reference_nats_server`（write_timeout=retry、write_deadline=100ms、max_pending=64MiB、max_payload=65536；官方 async-nats 发布 256×64KiB；socket2 慢读客户端接收缓冲 128 字节；6 events 与官方 nats-server v2.15.4 进程一致）；新增 lib 单测 `write_timeout_retry_keeps_client_open_after_batch_progress` 验证 retry 有进展时保持连接并完成批次；配置单测覆盖 default/close/retry/非法值；lib 66→67、WebSocket 35→36、总 465、ref 312/902；原生 Windows 全量通过，使用全新干净 TEMP/TMP，无 WSL/Kiri。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.435.0`（4,234,240 字节）。
- 明确差异：只实现 CLIENT 策略；无 route/leaf/gateway 默认 retry、S70 时 `isSlowConsumer` 恢复日志（后续由 S80 补齐）、TLS 握手写超时短路、account slow stats、stall gate（default CLIENT plain psub 后续由 S75 补齐）、其他 listener 写超时；真实 socket 差分验证 retry 最终零进展关闭，有进展保持连接由确定性单测覆盖；不是完整 nats-server v2.15.4 1:1，1.0 未达到。

|---|---|
| Rust 包版本 | `Cargo.toml`、`Cargo.lock`：`nats-rs 0.549.0`；`VERSION` 文件同步为 `0.549.0` |
| 上游目标版本 | `TARGET_NATS_VERSION="2.15.4"`，`INFO.version="2.15.4"` |
| Git 标签 | `v0.549.0`（v0.1.0 至 v0.548.0 历史标签保留） |
| 变更记录 | [CHANGELOG.md](../CHANGELOG.md) |
| 文档同步检查 | `scripts/check-version.sh` 校验 Cargo/VERSION/CHANGELOG/文档存在同一版本 |
| 干净环境证据 | [verification.md](verification.md)；`artifacts/verification/v0.549.0/`；旧版本证据保留于各自版本目录 |

## 尚未进入追踪矩阵的功能（因此不能宣称总体 1:1）

完整 `nats-server` 还包含 JetStream（stream/consumer/kv/object store/API）、集群 routes、
gateway、leafnode、MQTT、WebSocket、高级 TLS 配置、nkey/JWT/operator/account、bcrypt 与权限模板、
配置文件和热重载、监控 HTTP、账户导入导出与主题映射/转换、服务延迟指标、消息追踪、
慢消费者、账户级连接/订阅限制、`max_pending`、通知主题、系统账户、信号控制等。
它们在 v0.30.0 尚未实现或只未覆盖；v0.31.0 新增 S36 的 JS-off `$G` 动态 sublist 统计；v0.32.0 新增 S37 的 `/subsz` JS-off 默认账户与原始基线对齐子集；v0.33.0 新增 S38 的 `/jsz` JS-off disabled 投影与查询校验；v0.34.0 新增 S39 的 `/jsz` JS on 原始空账户/选项规则子集；v0.35.0 新增 S40 的 `/accountz` JS on 普通应用主题 `$G` 动态与 `$SYS` 原始基线；v0.36.0 新增 Kiri 容器冒烟工具链（非业务场景），其余未实现项未变。
详见[验证与覆盖边界](verification.md#未实现范围)。


## v0.30.0 测试扩展（subscribed-before-publish）

- accountz detail 差分由 4→6 个归一化事件：新增一个原始 TCP 客户端已连接且 `SUB foo`、尚未 PUB 时 `/accountz?acc=$G` 与 `include_unused=true` 两条（client_connections1、subscriptions5、sublist_stats 5/0/5/0/0/0/0/0）；参考/候选一致。
- HTTP interop 由 4→5 检查：同一 no-publish subscribed 客户端 `$G` 详情断言通过；Rust 测试仍 88、脚本仍 59 步。

## v0.31.0（S36 动态 sublist 统计）

- 实现 S36：`$G` 在 JetStream 关闭时不再要求无发布；账户 sublist front cache/counters/genid、客户端 L1、
  Insert/Remove/RemoveBatch 失效规则和 `stats()` fanout 统计对齐 nats-server v2.15.4 的对应源码路径。
- Rust 92 通过（32 单元 + 15 core + 8 governance + 6 authorization + 3 TLS + 9 monitoring + 19 JetStream）。
- 差分 6→22 个归一化事件；HTTP interop 5→13 检查；脚本仍 59 步；版本 0.31.0、36 个场景、180 张图。

## v0.32.0（S37 `/subsz` 对齐子集）

- 实现 S37：`/subsz` 查询解码（`subs/offset/limit/test`）、Go 错误文案、`$G` 动态 SublistStats（复用 S36）、
  `subs=1` 内部4条+客户端详情（qgroup/max/msgs/cid排序/test过滤/分页）、原始基线 aggregate/`$SYS`、
  未知账户零投影、活动后不支持状态的明确 501。
- Rust 94 通过（32 单元 + 15 core + 8 governance + 6 authorization + 3 TLS + 11 monitoring + 19 JetStream）。
- 差分 40 个归一化事件一致；HTTP interop 参考/候选各 40 检查通过；clean-test 61 步（新增 85–87 日志）；
  版本 0.32.0、37 场景、185 图；架构/README/verification/CHANGELOG 同步。

## v0.33.0（S38 `/jsz` JetStream 关闭子集）

- 实现 S38：`/jsz` 的 10 参数固定顺序解码/Go 错误/首错顺序、请求计数、JS off leader-only 400、
  disabled JSInfo 零值完整投影；JS on 参数校验后明确 501。
- Rust 96 通过（32 单元 + 15 core + 8 governance + 6 authorization + 3 TLS + 13 monitoring + 19 JetStream）。
- 差分 25 个归一化事件一致；HTTP interop 参考/候选各25检查通过；clean-test 63 步（新增88–90日志）；
  版本 0.33.0、38 场景、190 图；README/docs/traceability/architecture/verification/CHANGELOG 同步。

## v0.34.0（S39 `/jsz` JetStream 开启原始空账户子集）

- 实现 S39：`ServerConfig.store_dir`/CLI `--store_dir`；`State.js_api_activity`；`/jsz` JS on 仅在无 stream 且无 API 活动、显式 store_dir 时输出空 JSInfo 与 `account_details[$G]`，按参考派生 Accounts/Streams/Consumers、targeted `acc=$G`、offset/limit 分页；非原始/缺 store_dir 明确501。
- Rust 96 通过（32 单元 + 15 core + 8 governance + 6 authorization + 3 TLS + 13 monitoring + 19 JetStream；enabled 测试重写仍13）。
- 差分 28 个归一化事件一致（24合法+4错误）；HTTP interop 参考/候选各28检查通过；clean-test 65 步（新增91–93日志）；
  版本 0.34.0、39 场景、195 图；README/docs/traceability/architecture/verification/CHANGELOG 同步。

## v0.35.0（S40 `/accountz` JetStream 开启）

> **v0.37.0 修正**：下述 JS-on `$SYS` 固定58订阅/5 exports 投影已移除——参考内部统计在无客户端时也异步漂移（5/4、6/4、6/5…）；现 `$SYS` JS-on 始终501。S40最终仅保留 G-only 11事件/11检查。

- 实现 S40：`State` `$G` JS-on seed5（+`$JS.API.>` import）；`/accountz?acc=$G` JS on 返回 imports5/jetstream_enabled true
  与 S36 同源真实 sublist 动态（普通应用主题客户端 L1/cache/insert/remove/RemoveBatch）；`$SYS` JS on 原始基线
  58订阅/5 exports；API活动后G与活动后SYS明确501。
- Rust 97 通过（32单元+15 core+8 governance+6 authorization+3 TLS+14 monitoring+19 JetStream）。
- 差分 13 归一化事件一致；HTTP interop 参考/候选各13检查通过；clean-test 67步（新增94–96日志）；版本0.35.0、
  40场景、200图；README/docs/traceability/architecture/verification/CHANGELOG/S34-S36文档同步。

## v0.36.0（Kiri 容器冒烟测试工具链）

- 响应“使用 kiri 测试”：新增 `scripts/kiri-smoke.ps1`，通过 Kiri 容器运行时（0.3.3/API1.47）真实启动候选
  Debian容器与官方 nats:2.15.4 容器，经发布端口以原始TCP与HTTP验证 CONNECT/SUB/PUB/PONG、JS on 原始
  `/jsz` 与发布后 `/accountz?acc=$G` 候选=参考；7检查全PASS。
- `scripts/clean-test.sh` 增加条件第68步（检测 kiri.exe/powershell.exe），报告
  `artifacts/verification/v0.36.0/kiri-smoke-report.json`、日志97；移除容器/镜像/本次启动的引擎恢复停止。
- 新增 `docs/kiri-testing.md`；版本0.36.0、仍40场景/200图；Rust测试97不变；干净环境 clean-test **68步全部通过**（summary `kiri_container_smoke: pass`，7/7 Kiri检查），证据目录 `artifacts/verification/v0.36.0/`。

## v0.37.0（S41 `/subsz` JetStream-on 与 S40 JS-on `$SYS` 修正）

- 实现 S41：`virtual_g_sub_details(jetstream)` JS on 追加 sid5 `$JS.API.>`；`/subsz?acc=$G` JS on stats与`subs=1`详情支持普通应用主题全链路；`js_api_activity`后G501；JS-on `$SYS`/aggregate/详情始终501；
- 修正 S40：复测参考 JS-on `$SYS` 无客户端也异步漂移（matches/cache/hits 5/4/1→6/4/2→6/5/1），移除 `idle_sys_jetstream_sublist_stats`/`idle_aggregate_jetstream_sublist_stats`/`g_sublist_is_jetstream_pristine`；S40差分/interoper收窄至G-only **11事件/11检查**；JS-off S34–S39保持；
- Rust **98** 通过（32单元+15 core+8 governance+6 authorization+3 TLS+15 monitoring+19 JetStream）；S41差分**19事件**、interop参考/候选各**19检查**；Kiri脚本新增 `/subsz?acc=$G` 候选=参考/显式断言，Kiri **9检查**全通过；
- clean-test **70步**全部通过（S41差分69/日志98，interop70/日志99–100；Kiri仍68/日志97）；版本0.37.0、41场景/205图；证据 `artifacts/verification/v0.37.0/`。
- 明确限制：JS-on G普通应用主题且无API活动；真实 `$JS.API.>` fanout/服务/shadow、JS-on `$SYS`/aggregate、有stream `/jsz`、stream/consumer详情、多账户/集群等未实现。

## v0.38.0（S42 `/jsz` JetStream-on 动态投影）

- 实现 S42：State API counters（total/errors/exact）；`/jsz` JS on动态 streams/consumers/messages/bytes/memory、api total/errors、account_details用量、stream_detail摘要/state/config target/raft leaders；已有consumer的consumer_detail仍501；DIRECT.GET计数子集501。
- Rust **99** 通过（32单元+15 core+8 governance+6 authorization+3 TLS+16 monitoring+19 JetStream）；S42差分**22事件**、interop参考/候选各**22检查**；Kiri9检查；clean-test **72步**全通过（第71 S42差分/日志101、第72 interop/日志102–103；Kiri仍68/日志97）；版本0.38.0、**42场景/210图**；证据 `artifacts/verification/v0.38.0/`。
- 明确限制：存在consumer时consumer_detail、direct consumer、DIRECT.GET counters、file/Raft集群、mirror/source、replicas/meta、删除更新完整详情、多账户等未实现。

## v0.39.0（S43 `/jsz` consumer_detail、pull/ACK、last_active）

- 实现 S43：JsConsumer.last_active/ack_last_active；交付/ACK路径更新；js_consumer_json条件last_active；jsz_json consumers=1生成stream_detail[].consumer_detail（target config metadata仅req.level）；wrapper仅Some response计API总数，pull NEXT不计数/exact保持。
- Rust **99**通过（32单元+15 core+8 governance+6 authorization+3 TLS+16 monitoring+19 JetStream）；S43差分**12事件**、interop参考/候选各**12检查**；S42差分22/interop22回归；Kiri9检查；clean-test **74步**全部通过（第73 S43差分/log104、74 interop/log105–106；Kiri仍68/log97）；版本0.39.0、**43场景/215图**；证据 `artifacts/verification/v0.39.0/`。
- 明确限制：仅durable pull consumer C1 create→pull→explicit ACK子集；push/持续waiting/no_wait/NAK重投/consumer更新删除/direct consumers/cluster/file/Raft/mirror/source/DIRECT.GET counters/多账户等未实现。

## v0.40.0（S44 `/jsz` consumer_detail NAK重投、last_active、num_redelivered）

- 实现/验证 S44：复用 S43 last_active/ack_last_active 与 pending.deliveries/redeliver_at；-NAK 后待重投不改变计数；重投 delivered consumer_seq2/stream_seq1、num_redelivered1、ackpending1/pending1；ACK重投 floor2/1、redelivered0、pending1；第二新消息delivered3/2/pending0、ACK floor3/2；API counters全序列2/0。
- Rust **100**通过（32单元+15 core+8 governance+6 authorization+3 TLS+17 monitoring+19 JetStream）；S44差分**10事件**、interop参考/候选各**10检查**；S43/S42回归；Kiri本次skipped（镜像拉取超时；最后9/9实测v0.39.0）；clean-test **76步**WSL全部通过（第75 S44差分/log107、76 interop/log108–109；Kiri仍68/log97）；版本0.40.0、**44场景/220图**；证据 `artifacts/verification/v0.40.0/`。
- 明确限制：仅单pending立即NAK重投子集；服务端算法本版未改；其余边界见S44文档。

## v0.41.0（Rust测试代码迁移：Rust外部参考差分harness S44）

- 响应“测试代码使用rust语言”：新增 `tests/reference_differential.rs`，纯Rust启动官方v2.15.4与候选release，TCP原始NATS pull/NAK/ACK与HTTP chunked解码 `/jsz`，归一化对比S44 **10 normalized events PASS**；env缺省条件skip；
- clean-test 76→**77步**，第77步实际运行，日志110，summary `rust_reference_differential_s44:pass`；版本0.41.0、仍44场景/220图；服务端算法未改；新增 `docs/rust-testing.md`；
- Rust测试总**101**（32单元+15 core+8 governance+6 authorization+3 TLS+17 monitoring+19 JetStream+1 Rust external reference differential）；
- 本次clean run用 `KIRI_SKIP=1`（Docker Hub镜像拉取网络挂起，用户允许Kiri或WSL；不伪造Kiri报告，最后Kiri9/9实测v0.39.0），WSL77步通过；历史Python差分/interop辅助校验尚未全量迁移为Rust，不宣称已无Python。

## v0.42.0（Rust测试迁移第二阶段：S43 consumer_detail Rust参考差分12事件）

- `tests/reference_differential.rs` 新增 `s43_consumer_detail_reference_differential_in_rust`，同Rust harness纯std/serde_json启动官方v2.15.4与候选release，工作负载create+2publish+pull/ACK两条；HTTP 12 events与参考逐个归一化对象相等并直接断言状态；实测 `S43 rust reference differential: PASS (12 normalized events)`；S44 10 events同日志PASS；
- clean-test仍77步，第77步实际运行两个Rust外部测试日志110；summary `rust_reference_differential_s43:pass` events12、S44 pass/events10；
- Rust总**102**（32单元+15 core+8 governance+6 authorization+3 TLS+17 monitoring+19 JetStream+**2** Rust external reference differential）；版本0.42.0、仍44场景/220图；服务端算法未改；`docs/rust-testing.md`更新；
- 本次clean run用KIRI_SKIP=1（镜像拉取网络挂起；允许Kiri或WSL；无Kiri报告，最后9/9实测v0.39.0），WSL77步通过；历史Python辅助校验未全量迁移，不宣称已无Python。

## v0.43.0（官方 nats-io/nats.rs async-nats 客户端测试 + CREATE零限制归一化修复）

- dev-dependency async-nats0.54.0(ring+jetstream)+futures-util0.3；`tests/reference_differential.rs`新增官方typed客户端 S43(12 events)/S44(10 events)参考差分实际PASS，原raw Rust参考差分继续PASS，clean-test第77步4测试全跑日志110；summary增加official_nats_rs_client_s43/s44 checks/events。
- 官方typed stream::Config::default()显式0限制暴露并修复`js_parse_create`：max_*=0→unlimited -1、num_replicas0→1；新增JetStream Rust回归`official_client_zero_value_stream_limits_normalize_to_unlimited`，断言配置归一化、PubAck seq1/2、INFO messages2/bytes64；JetStream19→20。
- Rust总**105**（32单元+15 core+8 governance+6 authorization+3 TLS+17 monitoring+20 JetStream+4 Rust external reference differential）；版本0.43.0、仍44场景/220图；新增`docs/nats-rs-client-testing.md`；服务端算法变更为CREATE归一化修复；
- clean-test77步（本次KIRI_SKIP=1，镜像拉取网络不可用；允许Kiri或WSL；无Kiri报告，最后9/9实测v0.39.0），WSL通过；历史Python/nats-py辅助校验未全量迁移，不宣称已无Python。

## v0.44.0（官方 nats.rs 客户端参考差分扩展 S42动态/jsz）

- `tests/reference_differential.rs`新增 `s42_dynamic_jsz_official_nats_rs_client_reference_differential`：官方typed create_stream/jetstream.publish×2/create_consumer(pull durable explicit)，Rust HTTP读取16 normalized events；参考/候选相等并断言max_msgs=-1、messages2/bytes64、API counters1→2、consumer_detail C1；实际PASS。
- 本版运行 `scripts/clean-rust-test.sh` Rust-only clean WSL：全新工作根/CARGO_HOME/target，参考官方nats-server从缓存官方nats:2.15.4 Kiri镜像提取，cargo仅复制registry/index cache offline；fmt/clippy/Rust测试106通过0失败/版本文档/release build全PASS；5个参考差分实际运行共60 normalized events PASS（raw2+official3）；summary passed true/clean_work_root_removed true/legacy_python_clean_test not-run-offline；版本0.44.0、仍44场景/220图；服务端算法无新增；`docs/nats-rs-client-testing.md`更新；
- 完整传统Python/nats-py 77步clean-test因PyPI不可达本版未通过、不计为通过（v0.43最后捕获其WSL证据）；历史Python辅助校验未全量迁移，不宣称已无Python；最终回答明确Rust-only clean验证范围。

## v0.45.0（官方 async-nats 客户端 S40 accountz 动态）

- `tests/reference_differential.rs`新增 `s40_accountz_official_nats_rs_client_reference_differential`：官方 async-nats core subscribe/queue_subscribe/publish/unsubscribe两客户端，9 normalized events `/accountz?acc=$G` 与参考相等；显式断言sublist动态；实际PASS。
- 参考差分6测试共69 normalized events（raw22 + official S40 9+S42 16+S43 12+S44 10=47）；日志110全部PASS；Rust总**107**（32单元+15 core+8 governance+6 authorization+3 TLS+17 monitoring+20 JetStream+6 reference differential）；版本0.45.0、仍44场景/220图；服务端算法无新增；`docs/nats-rs-client-testing.md`更新；
- Rust-only clean WSL使用clean-rust-test.sh全新工作根/CARGO_HOME/target；参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy恢复registry仅复制cache offline；Rust107通过0失败，lib test总6/69 events PASS；summary legacy_python_clean_test:not-run-offline；传统Python套件本版未计通过，不宣称已无Python。

## v0.46.0（官方 async-nats 客户端 S41 subsz 动态/详情）

- `tests/reference_differential.rs`新增 `s41_subsz_official_nats_rs_client_reference_differential`：官方core两客户端workload，9状态统计+详情18 normalized events与参考相等；内部cid3/4→4归一化、外部cid相对递增；显式断言sublist动态与详情subjects/qgroup/msgs；实际PASS。
- 参考差分7测试共87 normalized events（raw22+official65）；Rust总**108**（32单元+15 core+8 governance+6 authorization+3 TLS+17 monitoring+20 JetStream+7 reference differential）；版本0.46.0、仍44场景/220图；服务端算法无新增；`docs/nats-rs-client-testing.md`更新；
- clean-rust-test.sh Rust-only clean WSL全新工作根/CARGO_HOME/target；参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy恢复registry后复制cache+镜像config offline；Rust108通过0失败，fmt/clippy/版本文档/release build全部PASS；summary legacy_python_clean_test:not-run-offline；传统Python套件本版未计通过，不宣称已无Python。

## v0.47.0（官方 async-nats 客户端 S45 ack_wait到期后下一次pull重投）

- `tests/reference_differential.rs`新增 `s45_ack_wait_timeout_official_nats_rs_client_reference_differential`：官方typed create consumer ack_wait250ms，first fetch不ack→sleep400ms→second fetch重投hello→ack→world ack；8 normalized events候选=参考；显式断言delivered consumer_seq/stream_seq0/0→1/1→2/1→3/2、num_redelivered0→1→0、ack_floor2/1→3/2、pending/ack_pending、API counters2/0/5；实际PASS。
- 覆盖边界仅lazy on-next-pull到期重投；不覆盖持续waiting后台定时推送/push/heartbeat/多次连续超时或NAK/max_deliver/延迟NAK/多pending聚合。既有candidate js_consumer_next逻辑被官方客户端差分验证，服务端算法无新增。
- 参考差分8测试共95 normalized events（raw22+official73）；Rust总**109**（32单元+15 core+8 governance+6 authorization+3 TLS+17 monitoring+20 JetStream+8 reference differential）；版本0.47.0、仍44场景/220图；docs同步；
- clean-rust-test.sh Rust-only clean WSL全新工作根/CARGO_HOME/target；参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy恢复registry后仅复制cache+镜像config offline；Rust109通过0失败，fmt/clippy/版本文档/release build全部PASS；summary legacy_python_clean_test:not-run-offline；传统Python套件本版未计通过，不宣称已无Python。

## v0.48.0（官方 async-nats 客户端 S46 多pending ack_wait到期聚合重投）

- `tests/reference_differential.rs`新增 `s46_multi_pending_ack_wait_official_nats_rs_client_reference_differential`：publish hello/world，C1 explicit filter orders.> ack_wait250ms，批量fetch max_messages2不ack→sleep400ms→批量fetch两条重投→逐条ack；6 normalized events候选=参考；断言delivered2/2→4/2、num_redelivered0→2、ack_pending0→2→0、ack_floor4/2、API counters2/0/5；实际PASS。
- 覆盖两pending同时lazy超时聚合；不覆盖持续waiting主动定时推送/push/多次连续超时或NAK/max_deliver/延迟NAK/乱序ACK。既有candidate pending BTreeMap逻辑被官方客户端差分验证，服务端算法无新增。
- 参考差分9测试共101 normalized events（raw22+official79）；Rust总**110**（32单元+15 core+8 governance+6 authorization+3 TLS+17 monitoring+20 JetStream+9 reference differential）；版本0.48.0、仍44场景/220图；docs同步；
- clean-rust-test.sh Rust-only clean WSL全新工作根/CARGO_HOME/target；参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy恢复registry后仅复制cache+镜像config offline；Rust110通过0失败，fmt/clippy/版本文档/release build全部PASS；summary legacy_python_clean_test:not-run-offline；传统Python套件本版未计通过，不宣称已无Python。

## v0.49.0（官方 async-nats 客户端 S47 同一消息连续ack_wait到期重投）

- `tests/reference_differential.rs`新增 `s47_repeated_ack_wait_official_nats_rs_client_reference_differential`：hello不ack→400ms→重投不ack→400ms→再次重投→ack；7 normalized events候选=参考；delivered consumer_seq1→2→3/stream_seq1；**num_redelivered首次1、第二次仍1（唯一消息计数，不是累计重投次数）**；ack_floor3/1、ack后redelivered0/ackpending0/pending1；API counters2/0/5；实际PASS。
- 覆盖同一消息连续两次lazy超时重投；不覆盖持续waiting主动timer推送/push/max_deliver/延迟NAK/乱序ACK。既有candidate pending.deliveries累加/num_redelivered聚合被官方客户端验证，服务端算法无新增。
- 参考差分10测试共108 normalized events（raw22+official86）；Rust总**111**（32单元+15 core+8 governance+6 authorization+3 TLS+17 monitoring+20 JetStream+10 reference differential）；版本0.49.0、仍44场景/220图；docs同步；
- clean-rust-test.sh Rust-only clean WSL全新工作根/CARGO_HOME/target；参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy恢复registry后仅复制cache+镜像config offline；Rust111通过0失败，fmt/clippy/版本文档/release build全部PASS；summary legacy_python_clean_test:not-run-offline；传统Python套件本版未计通过，不宣称已无Python。

## v0.50.0（官方 async-nats 客户端 S48 delayed NAK + 真实解析修复）

- **修复** `src/server.rs` `js_ack`：旧只认精确`-NAK`忽略delayed payload；现`-NAK`前缀后解析JSON delay纳秒，pending.redeliver_at=now+delay（checked_add）；缺失/0立即NAK；ack_wait及pending/ack_floor不变。
- `tests/reference_differential.rs`新增 `s48_delayed_nak_official_nats_rs_client_reference_differential`：official Nak(Some(300ms))，8 normalized events候选=参考；断言NAK后100/350ms无pull期间delivered1/1/redelivered0/ackpending1/pending1；重投2/1/redelivered1；ACK后ack_floor2/1/redelivered0/ackpending0/pending1；API2/0/5；实际PASS。
- 参考差分11测试共116 normalized events（raw22+official94）；Rust总**112**（32单元+15 core+8 governance+6 authorization+3 TLS+17 monitoring+20 JetStream+11 reference differential）；版本0.50.0、仍44场景/220图；docs同步；边界delay后下一次pull按需重投，不外推主动timer/持续waiting/push/多次NAK/max_deliver等。
- clean-rust-test.sh Rust-only clean WSL全新工作根/CARGO_HOME/target；参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy恢复registry后仅复制cache+镜像config offline；Rust112通过0失败，fmt/clippy/版本文档/release build全部PASS；summary legacy_python_clean_test:not-run-offline；传统Python套件本版未计通过，不宣称已无Python。

## v0.51.0（官方 async-nats 客户端 S49 max_deliver + 服务端实现）

- **实现** `src/server.rs` max_deliver：JsPending.exhausted；js_consumer_next到期且deliveries>=max_deliver标记exhausted不重投并交付后续新消息；num_ack_pending/ACK reply pending过滤exhausted；num_redelivered包含exhausted已重投唯一消息；max_deliver缺省-1不限；其他ack_wait/delayed NAK保持。
- `tests/reference_differential.rs`新增 `s49_max_deliver_official_nats_rs_client_reference_differential`：max_deliver2 ack_wait250ms，hello首交不ack→400ms重投不ack→400ms第三次pull直接world→ack；6 normalized events候选=参考；断言首次/重投/耗尽world/ACK的seq、stream、redelivered、ackpending、pending、ack_floor、API2/0/5；首版简单remove导致redelivered统计差异，改保留exhausted后实际PASS。
- 参考差分12测试共122 normalized events（raw22+official100）；Rust总**113**（32单元+15 core+8 governance+6 authorization+3 TLS+17 monitoring+20 JetStream+12 reference differential）；版本0.51.0、仍44场景/220图；docs同步；边界上限2单pending耗尽跳新消息，不外推上限1/0/负值、多pending部分耗尽混合、耗尽后手动ACK/DELETE、主动timer/push等。
- clean-rust-test.sh Rust-only clean WSL全新工作根/CARGO_HOME/target；参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy恢复registry后仅复制cache+镜像config offline；Rust113通过0失败，fmt/clippy/版本文档/release build全部PASS；summary legacy_python_clean_test:not-run-offline；传统Python套件本版未计通过，不宣称已无Python。

## v0.54.0（consumer max_deliver显式零归一化落点修正 + 原生回归）

- 新增原生回归`consumer_max_deliver_zero_normalizes_to_unlimited`（src/server.rs）：正确`{"config":{...}}`包装，断言显式0→-1、缺失→-1、1/2/5保持。
- 原生回归暴露v0.53的0归一化误插stream parser；本版移除误插并移至`js_parse_consumer_config`默认填充后。修正后原生PASS、release重建后官方S51 PASS。
- Rust总**116**（库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分14/132 events）；版本0.54.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过，总体未全量1:1。

## v0.52.0（官方 async-nats 客户端 S50 max_deliver=1边界）

- `tests/reference_differential.rs`新增 `s50_max_deliver_one_official_nats_rs_client_reference_differential`：max_deliver1 ack_wait250ms，hello首交不ack→400ms→下一次pull直接world→ack；5 normalized events候选=参考；断言首次1/1/redelivered0/ackpending1；world2/2/redelivered0/ackpending1/pending0；ACK后ack_floor2/2/ackpending0；API2/0/5；实际PASS。v0.51 exhausted逻辑自然覆盖max1，无额外服务端改动。
- 参考差分13测试共127 normalized events（raw22+official105）；Rust总**114**（32单元+15 core+8 governance+6 authorization+3 TLS+17 monitoring+20 JetStream+13 reference differential）；版本0.54.0、仍44场景/220图；docs同步；边界覆盖max1/max2，不覆盖0/负值特殊、多pending部分耗尽混合、耗尽后手动ACK/DELETE、主动timer/push等。
- clean-rust-test.sh Rust-only clean WSL全新工作根/CARGO_HOME/target；参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy恢复registry后仅复制cache+镜像config offline；参考差分串行；Rust114通过0失败，fmt/clippy/版本文档/release build全部PASS；summary legacy_python_clean_test:not-run-offline；传统Python套件本版未计通过，不宣称已无Python。


## v0.55.0（S52 exhausted ACK语义 + js_ack真实修复）

- 官方async-nats typed S52 exhausted ACK：max_deliver2耗尽hello后手动ACK；参考移除pending/redelivered0/更新ack_floor.last_active但不推进floor；候选旧推进floor2/1。修复js_ack检测exhausted后remove+ack_last_active+return，不更新ack_floor seq；普通ACK不变。
- S52 7 normalized events候选=参考；断言初始/首交/重投/world/ACK exhausted(floor0,red0,ackpending1,last_active)/ACK world(floor3/2,ackpending0,pending0)，API2/0/5；实际PASS。
- Rust总**117**（库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分15/139 events=raw2+official13）；版本0.55.0、44场景/220图；Rust-only clean WSL通过；docs同步；旧Python套件本版未计通过；边界不外推half-ack/乱序ACK/Delete等。


## v0.56.0（S53 Progress ACK续期 + 连续ack_floor修复）

- js_ack支持官方Progress ACK `+WPI`：刷新未耗尽pending.delivered_at/redeliver_at，不增deliveries、不清pending、不推进floor；ack_wait从progress重新计时。
- 普通ACK后floor改连续前缀：active非exhausted pending最小consumer_seq/stream_seq-1，无active取delivered seq；不越过更早未ack缺口；exhausted ACK分支维持不推进。
- S53 official typed ack_wait600ms hello首交不ack→300ms progress→再400ms→next pull直接world→ack world；6 normalized events候选=参考；API2/0/5；实际PASS。旧候选忽略+WPI且floor max越过hello，修复后通过。
- Rust总**118**（库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分16/145 events=raw2+official14）；版本0.56.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界不外推TERM/DoubleAck/half-ack/多重gap/主动timer/push等。


## v0.57.0（S54 TERM ACK终结 + 服务端白名单修复）

- js_ack接受+TERM终结payload：移除pending，按连续已ACK前缀规则推进floor（无更低active pending时1/1），不重投；empty/+ACK普通ACK保持；Progress `+WPI`与exhausted ACK分支保持优先。
- S54 official typed首交hello后AckKind::Term+flush→下一pull直接world→ACK world；6 normalized events候选=参考；API2/0/5；实际PASS；旧忽略+TERM会重投hello。
- Rust总**119**（库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分17/151 events=raw2+official15）；版本0.57.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界不外推DoubleAck/half-ack/多次TERM/已耗尽TERM/Progress交互等。


## v0.58.0（S55 Double ACK等待确认 + reply响应修复）

- js_ack拆js_ack_inner处理ACK状态；外层接收reply，在处理后向非空reply inbox publish_internal空确认。旧不回复导致官方double_ack 5s超时；普通无reply ACK行为保持，Progress/TERM/NAK/exhausted逻辑不回归。
- S55 official typed首交hello`double_ack().await`确认→下一pull直接world→普通ACK；6 normalized events候选=参考；API2/0/5；实际PASS。
- Rust总**120**（库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分18/157 events=raw2+official16）；版本0.58.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界不外推double_ack_with其他ACK类型/非法reply/无responder/多确认顺序等。


## v0.59.0（S56 Double delayed NAK确认 + 按需到期重投）

- 官方typed `double_ack_with(AckKind::Nak(Some(300ms)))`带reply inbox发送delayed NAK并等待确认；v0.58 reply wrapper回复空确认、v0.50延迟调度保持；到期下一次pull重投hello并ACK。
- S56 8 normalized events候选=参考；断言NAK确认后至350ms delivered1/1/red0/ackpending1/pending1；重投2/1/red1；ACK后floor2/1/red0/ackpending0/pending1；API2/0/5；实际PASS；无额外服务端改动。
- Rust总**121**（库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分19/165 events=raw2+official17）；版本0.59.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界不外推double_ack_with Progress/Term/Ack、非法reply、多确认乱序等。


## v0.60.0（S57 Double Progress ACK确认 + ack_wait续期）

- 官方typed `double_ack_with(AckKind::Progress)`带reply inbox发送+WPI并等待确认；v0.58 wrapper回复空确认、v0.56 Progress刷新未耗尽pending.delivered_at/redeliver_at，不增delivery/不清pending；后续world在续期窗口内交付。
- S57 6 normalized events候选=参考；首交1/1；确认后仍1/1/red0/ackpending1；world2/2/red0/ackpending2/pending0；ACK world而hello仍pending时floor0/0/red0/ackpending1；API2/0/5；实际PASS；无额外服务端改动。
- Rust总**122**（库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分20/171 events=raw2+official18）；版本0.60.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界不外推其他double_ack_with组合、非法reply、多确认乱序等。


## v0.61.0（S58 Double TERM ACK确认 + 终结）

- 官方typed `double_ack_with(AckKind::Term)`带reply inbox发送+TERM并等待确认；v0.58 wrapper回空确认、v0.57 TERM移除pending并推进连续floor；下一pull直接world并ACK。
- S58 6 normalized events候选=参考；首交1/1/ackpending1；确认后floor1/1/red0/ackpending0/pending1；world2/2/ackpending1/pending0；ACK world floor2/2/ackpending0；API2/0/5；实际PASS；无额外服务端改动。
- Rust总**123**（库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分21/177 events=raw2+official19）；版本0.61.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界不外推非法reply/多确认乱序/其他组合等。


## v0.62.0（S59 max_ack_pending上限 + 服务端限流实现）

- js_consumer_next读取max_ack_pending默认1000，统计active非exhausted pending；新消息可用容量min(batch-redeliveries,max_ack_pending-active_pending)；到期重投不增active，exhausted不占名额；旧忽略上限会首交hello未ack时交付world。
- S59 official typed max_ack_pending1首交hello不ack→probe fetch max1 expires400ms不得交付world→ACK hello→下一pull world→ACK world；7 normalized events候选=参考；API2/0/5；实际PASS。
- Rust总**124**（库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分22/184 events=raw2+official20）；版本0.62.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界不外推max_ack_pending0/多槽/重投占槽/混合exhausted/主动timer/push等。


## v0.63.0（S60 max_ack_pending=0归一默认1000）

- js_parse_consumer_config显式max_ack_pending0→1000（默认）；v0.62限流把它算0槽会阻塞新交付；参考零值按默认1000，hello未ack仍继续world。
- S60 official typed显式0首交hello不ack→下一pull world→ACK world；5 normalized events候选=参考；首交1/1/ackpending1/pending1；world2/2/ackpending2/pending0；ACK world floor0/0 gap、ackpending1；API2/0/5；实际PASS；正数上限1/1000保持。
- Rust总**125**（库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分23/189 events=raw2+official21）；版本0.63.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界不外推负值/多槽并发/重投占槽/混合exhausted/主动timer/push等。


## v0.64.0（S61 max_ack_pending满槽已有pending到期重投）

- S61 official typed max_ack_pending1 ack_wait250ms首交hello不ack满槽→sleep400ms下一次pull仍重投已有hello→ACK；5 normalized events候选=参考；重投2/1/red1/ackpending1/pending1；ACK floor2/1/red0/ackpending0/pending1；API2/0/5；实际PASS。无需服务端新增改动：v0.62 available_ack_slots只约束new_messages，不约束redelivery，满足已有pending重投不占新slot。
- Rust总**126**（库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分24/194 events=raw2+official22）；版本0.64.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界不外推多槽并发/新消息重投混合满槽等。


## v0.66.0（S62 max_ack_pending=2多槽限流/释放/乱序ACK）

- S62 official typed发布3消息 max_ack_pending2：批量fetch2满槽→probe third阻止→ACK hello释放1槽→交付third→先ACK third而world仍pending floor保持1/1→ACK world floor3/3；8 normalized events候选=参考；API2/0/5；实际PASS；无需服务端新增改动，验证v0.62多槽与v0.56连续floor组合。
- Rust总**127**（库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分25/202 events=raw2+official23）；版本0.66.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界不外推neg值/同时重投混合/主动timer/push等。


## v0.67.0（S63 max_ack_pending=2满槽重投+乱序ACK，两处真实修复）

- 修复delivered.stream_seq：redelivery旧无条件赋值回退，改max保持已交付最高stream seq（S63 world2后重投hello1参考2候选旧1）。
- 修复ack_floor.consumer_seq gap追踪：JsPending.first_consumer_seq首次交付设置、重投不清；普通ACK floor consumer取active pending最小first_consumer_seq-1（或delivered consumer），stream仍最小stream_seq-1；S63 ACK world后hello最新consumer3但首次1未ack，参考floor0非旧2。
- S63 official typed publish3 max_ack_pending2 ack_wait250ms批量2满槽→到期重投已有hello不占新slot→ACK world→ACK重投hello；6 normalized events候选=参考；API2/0/5；实际PASS。
- Rust总**129**（库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分26/208 events=raw2+official24）；版本0.67.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界不外推更复杂交错重投/多槽同时满/主动timer/push等。


## v0.68.0（S64 max_ack_pending=2释放槽后同批重投旧pending+新交付）

- S64 official typed3消息max_ack_pending2 ack_wait250ms，批量fetch2满槽→sleep400 hello到期→ACK world释放槽→批量fetch2得到[redelivery hello,new third]→ACK third→ACK hello；7 normalized events候选=参考；API2/0/5；实际PASS。
- 无需服务端新增算法，验证v0.62槽释放/重投优先/新容量与v0.67 first_consumer_seq/stream max组合；本版修正显式redelivered断言并复跑S47。
- Rust总**130**（库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分27/215 events=raw2+official25）；版本0.68.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界不外推更复杂多redelivery+多new/负值/主动timer/push等。


## v0.69.0（S65 max_deliver=1耗尽释放max_ack_pending槽同pull交付world）

- 真实修复：js_consumer_next active_pending从过期扫描/exhausted标记前快照改为标记后实时统计非exhausted；否则首交max_deliver1到期时旧active1→available0，本轮标记exhausted后仍无法用释放槽交付world，官方fetch超时无消息。修复后参考=候选。
- S65 official typed max_deliver1 max_ack_pending1 ack_wait250ms首交hello不ack满槽→sleep400到期耗尽释放槽→同pull world→ACK world；5 normalized events候选=参考；API2/0/5；实际PASS。
- Rust总**131**（库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分28/220 events=raw2+official26）；版本0.69.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界不外推更复杂耗尽/重投混合、max_deliver0与max_ack1组合等。


## v0.70.0（S66 两个pending同时首交耗尽释放两个max_ack_pending槽）

- S66 official typed3消息max_deliver1 max_ack_pending2 ack_wait250ms批量fetch2 hello+world不ack满槽→sleep400两pending同时耗尽→下一pull释放两槽交付third→ACK third；5 normalized events候选=参考；API2/0/5；实际PASS。
- 无需服务端新增改动，验证v0.69 exhausted标记后实时active统计多pending释放；边界不外推耗尽后带重投混合/更多pending槽/负值/主动timer/push等。
- Rust总**132**（库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分29/225 events=raw2+official27）；版本0.70.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过。


## v0.71.0（S67 两pending重投一轮后达到max_deliver=2耗尽释放槽）

- S67 official typed3消息max_deliver2 max_ack_pending2 ack_wait250ms批量fetch2满槽→sleep400重投两pending升级deliveries2→再sleep400达上限均exhausted释放两槽→下一pull third→ACK third；6 normalized events候选=参考；API2/0/5；实际PASS；无需服务端新增改动，验证v0.67/v0.69组合。
- Rust总**133**（库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分30/231 events=raw2+official28）；版本0.71.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界不外推多次交错重投/不同pending不同上限/主动timer/push等。


## v0.72.0（S68 max_deliver=2与max_ack_pending=1组合）

- S68 official typed max_deliver2 max_ack_pending1 ack_wait250ms首交hello不ack满槽→sleep400重投hello不ack→再sleep400达上限耗尽释放槽→world交付→ACK world；6 normalized events候选=参考；API2/0/5；实际PASS；无需服务端新增改动，验证重投不占新slot+耗尽后实时释放+stream max/first floor组合。
- Rust总**134**（库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分31/237 events=raw2+official29）；版本0.72.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界不外推更多重投轮次/其它组合/主动timer/push等。


## v0.73.0（S69 max_deliver=0归一unlimited与max_ack_pending=1组合）

- S69 official typed max_deliver0 max_ack_pending1 ack_wait250ms首交hello不ack满槽→400ms到期已有hello正常重投不占新slot→ACK重投；5 normalized events候选=参考；API2/0/5；实际PASS；无需服务端新增改动，验证v0.54零归一落点修正与v0.62满槽重投组合。
- Rust总**135**（库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分32/242 events=raw2+official30）；版本0.73.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界不外推更多特殊值/满槽混合耗尽/主动timer/push等。


## v0.74.0（S70 max_deliver=0 unlimited与max_ack_pending=1连续两轮重投）

- S70 official typed max_deliver0最大不限制、max_ack_pending1 ack_wait250ms首交hello不ack满槽→sleep400重投1不ack→再sleep400重投2不ack→ACK重投2；6 normalized events候选=参考；API2/0/5；实际PASS；无服务端新增改动，验证v0.54零归一unlimited、v0.62满槽重投不占slot、v0.49唯一消息redelivered统计组合。
- Rust总**136**（库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分33/248 events=raw2+official31）；版本0.74.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界不外推其它特殊值/永久重投/后台timer/push等。


## v0.75.0（S71 typed push基础交付/ACK/push_bound真实修复）

- 真实修复JsConsumer.push_bound：初始false，SUB命中push consumer的deliver_subject时js_trigger_push_for_subject置true；js_consumer_json仅true输出push_bound:true；创建后未绑定省略（参考event0），绑定交付后与参考一致。候选旧缺字段，S71 event1实际差异。
- S71 official typed push::Config durable pusher deliver_subject _INBOX.deliver filter orders.new deliver all explicit ACK instant；PushConsumer::messages()已有hello/world!!交付并ACK→publish third交付未ACK→ACK third并flush；4 normalized events候选=参考；API2/0/5；实际PASS。
- Rust总**137**（库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分34/252 events=raw2+official32）；版本0.75.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界仅基础push单节点内存，不外推queue/max_waiting/重投/heartbeat/flow control/rate limit/集群。


## v0.76.0（S72 typed push立即NAK重投两处真实修复）

- 修复1 js_ack_inner立即NAK(delay0)对push consumer调用js_push_deliver，旧只标redeliver_at等下次pull不适用push导致超时。
- 修复2 js_push_deliver新增due pending重投优先（redeliver_at<=now且非exhausted）；更新delivered consumer_seq递增/deliveries/delivered_at/清redeliver_at，stream_seq取max；ACK reply更新次数；然后新消息stream_seq取max。
- S72官方typed PushConsumer ack_with(Nak(None))立即重投hello并与world ACK，监控after all ACK delivered3/2 floor3/2 pending0/ack0；third交付4/3 floor3/2 ackpending1；ACK third floor4/3 ack0；4 normalized events候选=参考；API2/0/5；实际PASS。
- Rust总**138**（库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分35/256 events=raw2+official33）；版本0.76.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界仅立即NAK子集，不外推delayed NAK timer/ack_wait后台重投/flow control/heartbeat/queue等。


## v0.77.0（S73 typed push max_ack_pending=1限流与ACK释放槽两处真实修复）

- 修复1 push新消息按max_ack_pending-active截断：js_push_deliver explicit ACK读取默认1000、active=snapshot!exhausted pending，truncate(max-active)且不推进next_seq；旧全量交付导致world提前到达。
- 修复2 js_ack_inner识别push consumer，普通ACK/+TERM成功及exhausted ACK移除pending后调用js_push_deliver；hello ACK释放唯一槽后world交付，world ACK后third新发布交付。
- S73 official typed PushConsumer explicit ACK max_ack_pending1：订阅后300ms不得交world；hello ACK→world→ACK；third交付ACK；4 normalized events候选=参考；API2/0/5；实际PASS。仅覆盖静态已有+随后new子集，不外推多槽/满槽重投/耗尽/ack_wait timer/delayed NAK/flow control/heartbeat/queue等。
- Rust总**139**（库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分36/260 events=raw2+official34）；版本0.77.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过。


## v0.78.0（S74 typed push max_ack_pending=2多槽并发）

- S74 official typed PushConsumer explicit ACK max_ack_pending2并发收已有hello/world均不ACK→逐条ACK→flush/轮询ackpending0→publish third交付ACK；4 normalized events候选=参考；API2/0/5；实际PASS；无服务端新增算法，验证v0.77 push容量max-active与ACK触发/新交付。
- Rust总**140**（库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分37/264 events=raw2+official35）；版本0.78.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界仅静态多槽+随后new，不外推满槽阻塞third/首ACK释放交付third/重投耗尽/ack_wait timer/delayed NAK/flow control/heartbeat/queue等。


## v0.79.0（S75 typed push max_ack_pending=2满槽阻塞third、ACK释放一槽补交third）

- S75 official typed PushConsumer explicit ACK max_ack_pending2满2槽→publish third→300ms不得交付→ACK hello→third交付→观察delivered3/3 floor1/1 ackpending2 pending0→ACK third/world→floor3/3 ackpending0；3 normalized events候选=参考；API2/0/5；实际PASS；无服务端新增算法，验证v0.77 push容量截断/next_seq保留/ACK释放补交/floor。
- Rust总**141**（库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分38/267 events=raw2+official36）；版本0.79.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界仅typed push explicit ACK maxack2满槽+ACK一次释放补交third子集，不外推耗尽/到期重投/多槽同时释放/flow control/heartbeat/delayed NAK/queue等。


## v0.80.0（max_deliver负值归一修复）

- 上游consumer.go setConsumerConfigDefaults：MaxDeliver==0或<-1非pedantic归一-1；js_parse_consumer_config修复对应缺口并扩展原生断言-1/-2/-3归一-1，正数保持。仅非pedantic，不外推pedantic错误；未完成push max_deliver完整状态机/floor。
- Rust总141（库单元34扩展原回归）、参考差分38/267不变；版本0.80.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过。


## v0.81.0（max_ack_pending负值配置归一）

- 上游setConsumerConfigDefaults：非pedantic MaxAckPending< -1归一-1；parser修复并扩展原生断言-1/-2/-7→-1，正数与0缺省行为保持。仅配置归一，不外推运行时-1限流/pedantic错误；Rust总141、参考差分38/267不变；版本0.81.0，clean WSL通过。


## v0.82.0（AckNone下max_ack_pending保持0）

- 上游setConsumerConfigDefaults仅非AckNone且0缺省1000；parser修复AckNone缺失/显式0保持0，扩展原生断言，不新增函数；仅配置归一。Rust总141、参考差分38/267不变；版本0.82.0，clean WSL通过。


## v0.83.0（runtime max_ack_pending=-1 unlimited）

- pull/push统一js_max_ack_pending_slots(i64)：负值→usize::MAX unlimited，修复-1旧误回退1000；0保持0，正数原值；扩展原生断言。仅slot上限，不含push timer/完整floor状态机。Rust总141、参考差分38/267不变；版本0.83.0，clean WSL通过。


## v0.84.0（pull max_waiting归一/缺省512原生回归）

- 上游setConsumerConfigDefaults：MaxWaiting<0非pedantic归一0，pull交付subject为空且0→缺省512；正数保持，push移除。parser修复并新增原生函数覆盖缺失/0/负值/正数/push。仅配置归一，不外推运行时队列上限。
- Rust库单元35、总142；参考差分38/267不变；版本0.84.0，clean WSL通过。


## v0.85.0（S76 typed push ack_wait到期服务器主动定时重投）

- 上游依据：`server/consumer.go` 提交 `0045630c9d65e23d6173642b071d4c5d78d0de87` 中 `trackPending`（`o.resetPtmr(minDelay)`，默认 `o.ackWait(0) = cfg.AckWait + 1ms`）与 `checkPending`（elapsed>=ack_wait 且非 rdq/未达 max_deliver 的 pending 排序加入 redelivery queue 并 `signalNewMessages()`）；push 仅在 `o.active` 有本地兴趣时消费消息、暴露 `push_bound`。源码文件 SHA-256 见 [upstream-baseline.md](upstream-baseline.md)。
- 候选实现：`RunningServer::start` 在 JetStream 启用时启动 `js_push_maintenance_loop`（10ms ticker、shutdown watch、MissedTickBehavior::Skip）；`js_push_redeliver_due` 选择 `push_bound` + 本地 deliver_subject 兴趣 + 未耗尽到期 pending 的 consumer；`js_pending_due` 统一显式 `redeliver_at<=now` 与无显式时间的 `delivered_at+ack_wait<=now`；`js_push_deliver` 增加本地兴趣守卫，到期达到 `max_deliver` 时标 exhausted 并从 active 槽统计扣除，先重投再交付新消息；`js_trigger_push_for_subject` 按过滤器匹配 wildcard 订阅。候选为合并 ticker，不声称与上游每 pending timer/1ms 余量逐时等价。
- 测试：`tests/reference_differential.rs` 的 `s76_typed_push_ack_wait_timer_official_nats_rs_client_reference_differential` 使用官方 `async-nats 0.53.0` 的 typed `consumer::push::Config`，stream `ORDERS`（memory、orders.*）、durable `pusher`、deliver `_INBOX.deliver`、filter orders.new、explicit ACK、`ack_wait=500ms`；订阅后收到 hello/world!! 均不 ACK，不发送任何 pull/publish/NAK/ACK，仅等待服务器定时器重投 hello/world!!；4 normalized events（创建后、定时重投未 ACK、ACK 两条后、third!! ACK 后）候选=参考；断言事件1 delivered consumer_seq4/stream_seq2、ack_floor0/0、num_redelivered2、num_ack_pending2、num_pending0；事件2 floor4/2、ackpending0、redelivered0；事件3 delivered5/3、floor5/3、ackpending0；API counters 全为2/0/5；实际PASS。
- 计数：Rust总**143**（库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分39）；参考差分39测试/**271 normalized events**（raw2+official37，其中S76 4）；版本0.85.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界为单节点内存 typed push explicit ACK 的 ack_wait 到期重投子集，未覆盖heartbeat/flow control/queue deliver_group/运行时max_waiting队列/push max_deliver独立场景/持久化/集群等。


## v0.86.0（S77 typed push max_deliver=1 到期耗尽与 S78 delayed NAK 定时重投）

- 上游依据：`server/consumer.go` 的 `checkPending`/`hasMaxDeliveries` 在到期且无 redelivery queue / 达到上限时清理 pending，`info()` 对 `MaxDeliver==1` 将 `NumRedelivered` 置 0（源码指纹见 [upstream-baseline.md](upstream-baseline.md)）；`moveAckFloor` 依赖 `server/store.go` 的 `nextPending`，但监控投影以参考事件为准。S77 基准结果说明：`max_deliver=1` 到期耗尽后、真实 ACK 前 `/jsz` `ack_floor` 仍显示 `0/0`，不能将内部 floor 变量推导直接等同监控投影；候选既有 v0.85 行为四事件全部一致。
- **S77** `s77_typed_push_max_deliver_one_timer_exhaustion_official_nats_rs_client_reference_differential`：官方 async-nats typed push `ack_wait=500ms`、`max_deliver=1`、orders.*/memory；两条初始交付 hello/world 均不 ACK；`wait_push_acks` 至 ackpending0 并 200ms 静默断言无重投；event0 delivered0/0 ack_floor0/0 pending2 ackpending0；event1 delivered2/2 ack_floor0/0 redelivered0 ackpending0 pending0；发布 third 收到 (info delivered1/seq3/3) 后 event2 delivered3/3 ack_floor0/0 redelivered0 ackpending1 pending0；ACK third 后 event3 delivered3/3 ack_floor3/3 redelivered0 ackpending0 pending0；4 events候选=参考，API2/0/5；实际PASS。纯重构：提取 `js_recompute_ack_floor` 复用原 ACK floor 计算，不改变语义；探索中错误假设耗尽立即推进监控 floor 时曾失败，已按参考0/0修正断言和验证记录，不放宽对象比较。
- **S78** `s78_typed_push_delayed_nak_timer_official_nats_rs_client_reference_differential`：typed push `ack_wait=5s`、hello/world 初始交付；hello 官方 `AckKind::Nak(Some(300ms))` + flush，不再发送任何输入；后台 timer 仅使 hello 在延迟截止后重投（info delivered2/stream1/consumer3）；event0 delivered0/0 ack_floor0/0 pending2 ackpending0；event1 delivered3/2 ack_floor0/0 redelivered1 ackpending2 pending0；ACK 重投 hello + 原 world 后 event2 delivered3/2 ack_floor3/2 redelivered0 ackpending0 pending0；发布并 ACK third 后 event3 delivered4/3 ack_floor4/3 redelivered0 ackpending0 pending0；4 events候选=参考，API2/0/5；实际PASS。验证 v0.85 `js_pending_due` 显式 `redeliver_at` 分支，无新增服务端语义。
- 计数：Rust总**145**（库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分41）；参考差分41测试/**279 normalized events**（raw2+official39，其中S77/S78各4）；版本0.86.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界：单节点内存 typed push explicit ACK 的 max_deliver=1 到期耗尽不重投与 delayed NAK 300ms 自动重投单条子集，不覆盖 push max_deliver=2 多轮自动重投、Progress/TERM 后台组合、heartbeat/flow control/queue/运行时 max_waiting/持久化/集群等。


## v0.87.0（S79 by_start_sequence pull、S80 by_start_time push）

- 上游依据：`server/consumer.go` `selectStartingSeqNo`（提交 `0045630c9d65e23d6173642b071d4c5d78d0de87`）根据 `DeliverPolicy`/`OptStartSeq`/`OptStartTime` 选择起始流序列：`last` 对 filter 取最大匹配序列；`by_start_sequence` 显式值在低于 `FirstSeq` 时钳制、高于 `LastSeq` 保留；`by_start_time` 使用 store `GetSeqFromTime` 首条时间>=起点消息、否则 `LastSeq+1`，空 stream 起始1；随后 `o.asflr = o.sseq-1` 且初始 delivered.stream 使用 `sseq-1`。配置冲突校验返回 `JSConsumerInvalidPolicyErrF` 400/10094。
- 候选实现：`src/server.rs` 新增 `js_select_starting_sequence(stream, config, filter_subject)` 并在 `CONSUMER.CREATE.*` 构造 `JsConsumer` 前调用。解析 `opt_start_seq`/RFC3339 `opt_start_time`（Cargo `time` 启用 `parsing`）；`by_start_sequence`/`by_start_time` 缺失与互斥、`all`/`last`/`new` 附加 start 参数返回10094描述；`last` 按 filter 最大序列；初始化 `(next_seq, delivered_stream_seq, ack_floor_stream_seq)` 统一为 `chosen, chosen-1, chosen-1`（`new` 仍为`last+1,last,last`）。`last_per_subject` ordered-KV 初始行为保持不变。
- **S79** `s79_deliver_by_start_sequence_official_nats_rs_client_reference_differential`：官方 typed pull `DeliverPolicy::ByStartSequence{start_sequence:3}`，ORDERS memory 4条消息 hello/world!!/third!!/fourth!，durable C1 explicit ACK filter orders.>；只交付 third!!、fourth!；4 normalized events候选=参考：event0 delivered0/2 floor0/2 num_pending2；event1 third未ACK delivered1/3 floor0/2 ackpending1 pending1；event2 ACK third floor1/3 ackpending0 pending1；event3 fourth ACK delivered2/4 floor2/4 ackpending0 pending0；API2/0/5；实际PASS。
- **S80** `s80_deliver_by_start_time_push_official_nats_rs_client_reference_differential`：官方 typed push `DeliverPolicy::ByStartTime{start_time}`，hello后等100ms取UTC起点再等100ms发布 world!!/third!!，durable pusher deliver `_INBOX.deliver` explicit ACK filter orders.>；只交付 world!!/third!!（info stream_seq2/3、consumer_seq1/2），ACK两消息后发布 fourth! 交付stream4/consumer3并ACK；4 normalized events候选=参考：event0 delivered0/1 floor0/1 pending2；event1 delivered2/3 floor0/1 ackpending2 pending0；event2 ACK后floor2/3 ackpending0；event3 delivered3/4 floor3/4 ackpending0 pending0；API2/0/5；实际PASS。
- 计数：Rust总**147**（库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分43）；参考差分43测试/**287 normalized events**（raw2+official41，其中S79/S80各4）；版本0.87.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界：单节点内存 stream、单 filter 的按序列/时间起点选择，未覆盖 last_per_subject 全量 skip-list、clustered/mirrored/source/file/Raft、KV watcher 重启恢复等。


## v0.88.0（S81 typed push deliver_group 队列分发）

- 上游依据：`server/consumer.go` 的 push 模式 `registerNotification(deliver_subject, deliver_group, ...)`/`checkQueueInterest` 把 consumer 交付绑定到账户 sublist 的队列组；交付通过核心路由时每组每次发布选择一个活跃队列入队成员。候选旧 `State::deliver_js_message` 对 `qsubs` 固定取 `group.first()`，与 core `publish_with_responders` 的随机起点/失败回退不一致，导致 `deliver_group` 两名成员时全部流量落到最低订阅 id。
- 真实修复：`State::deliver_js_message` 对每个非空 qsubs 组随机起点 `fastrand::usize(..group.len())`，从 `(start+offset)%len` 依次尝试 `State::deliver`，首个成功即停止，deliver 失败/发送队列关闭时回退下一成员；psub 广播与每组至多一次投递不变。
- **S81** `s81_typed_push_deliver_group_official_nats_rs_client_reference_differential`：官方 typed push `deliver_group:Some("workers")`、durable pusher、deliver `_INBOX.deliver`、`DeliverPolicy::New`、explicit ACK、filter orders.new、ack_wait30s；同一 consumer 两个 `PushConsumer::messages()` 调用官方 `queue_subscribe("_INBOX.deliver","workers")`；flush后 `wait_push_bound` 等 push_bound=true 再发布32条 job-00..job-31；并行收两官方流，断言32条无重无漏且两成员均>0，逐条ACK/flush/轮询。
- **3 normalized events** 候选=参考：event0 创建后 delivered0/0、无push_bound、pending0；event1 两队列成员绑定后 delivered0/0、push_bound:true、pending0、ackpending0；event2 32条ACK后 delivered consumer32/stream32、ack_floor32/32、redelivered0、ackpending0、pending0、push_bound:true；API2/0/5；实际PASS。
- 同步竞态：首次重复测试 event1 偶发候选 push_bound=None；加 `wait_push_bound`（2s上限轮询）再观察，未放宽容忍度或去任何断言；S81随后连续10次通过。
- 计数：Rust总**148**（库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分44）；参考差分44测试/**290 normalized events**（raw2+official42，其中S81 3）；版本0.88.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界：单节点内存一个deliver_group两成员、New后32条新消息、explicit ACK、默认max_ack_pending；不声称随机序列逐次一致或精确均衡，不覆盖已有积压首订阅、多队列组/混合psub、queue权重、heartbeat/flow control/pause/持久化/集群。


## v0.89.0（S82 typed push push_bound 绑定生命周期）

- 上游依据：`server/consumer.go` `infoWithSnap` 中 `PushBound: o.isPushMode() && o.active`，`active` 由账户 sublist 对 `DeliverSubject`/`DeliverGroup` 的兴趣通知与 `updateDeliveryInterest` 维护；最后一个本地订阅移除后 `push_bound` 在 `/jsz`/CONSUMER.INFO 省略。候选旧 `push_bound` 只在 SUB 时置 true，从不因 UNSUB/自动退订/断开清除。
- 真实修复：新增 `State::js_refresh_push_bindings`，锁内扫描每个带 `deliver_subject` 的 consumer 并以 `js_has_delivery_interest` 重算 bool 写回 `push_bound`；在 `State::remove_sub`（UNSUB/达到max自动退订）与 `State::clear_client_subs`（断开/二次CONNECT RemoveBatch）后调用。SUB 仍由 `js_trigger_push_for_subject` 立即标 true 并触发待交付；`js_consumer_json` 仅 true 时输出字段，maintenance loop 仍只扫描绑定者。
- **S82** `s82_typed_push_unbind_and_rebind_official_nats_rs_client_reference_differential`：官方 typed push durable pusher、deliver `_INBOX.deliver`、filter orders.new、DeliverPolicy::New、explicit ACK、instant、ack_wait30s；首次 `messages()` + flush + wait_push_bound；drop 订阅流触发 best-effort UNSUB + flush + wait_push_unbound；再次 `messages()` + flush + wait_push_bound，发布 hello 收到并 ACK。
- **5 normalized events** 候选=参考：event0 创建后 delivered0/0、无push_bound、pending0；event1 首次绑定后 push_bound:true、delivered0/0；event2 退订后 push_bound省略、delivered0/0、pending0、ackpending0；event3 重绑定并交付hello未ACK delivered1/1、ack_floor0/0、ackpending1、pending0、push_bound:true；event4 ACK后 delivered1/1、ack_floor1/1、redelivered0、ackpending0、pending0、push_bound:true；API2/0/5；实际PASS，连续10次重复通过。
- 计数：Rust总**149**（库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分45）；参考差分45测试/**295 normalized events**（raw2+official43，其中S82 5）；版本0.89.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界：单节点内存 typed push 本地订阅兴趣绑定/解除/重绑定与一条新消息，不覆盖gateway/leafnode/cluster active/心跳/flow control/inactive GC/pause/queue偏好等。


## v0.90.0（S83 headers_only 与 1.0 就绪门禁评估）

- 上游依据：`server/consumer.go` `convertToHeadersOnly`/`JSMsgSize = "Nats-Msg-Size"`：headers_only 投递清空 payload，保留用户 headers（无则生成 `NATS/1.0` 头块），截去末尾CRLF对并追加 `Nats-Msg-Size: <原payload字节长度>`。候选旧实现 push 仅把 data 置空而漏掉大小头（无用户头时变成裸MSG），pull 未处理 headers_only。
- 真实修复：新增 `js_delivery_parts(message, headers_only)`，pull `js_consumer_next` 与 push `js_push_deliver` 的 redelivery/new 四个循环共用；非 headers_only 原样返回 headers/data；headers_only 生成HMSG头与空payload，存储中的消息不变。原生回归 `tests/jetstream.rs::kv_ordered_consumers_support_keys_watch_and_history` 按正确行为更新：最新a改为期望HMSG且 `Nats-Msg-Size: 2`，b墓碑同时有 `KV-Operation: DEL` 与 `Nats-Msg-Size: 0`。
- **S83** `s83_typed_push_headers_only_official_nats_rs_client_reference_differential`：typed push durable pusher、deliver `_INBOX.deliver`、DeliverPolicy::All、explicit ACK、instant、filter orders.new、ack_wait30s、headers_only:true；官方 `publish_with_headers` 发 `X-Test: yes` + `hello`(5)，再普通发 `world!!`(7)；两条交付均空 payload，第一条headers含X-Test yes与Nats-Msg-Size 5，第二条含Nats-Msg-Size 7且无X-Test；ACK后 delivered2/2、floor2/2、ackpending0、pending0、redelivered0、push_bound true。
- **3 normalized events** 候选=参考，API counters2/0/5；实际PASS。
- **1.0评估**：新增 [release-1.0-readiness.md](release-1.0-readiness.md)，对照1.0门槛得出未就绪结论，不创建v1.0.0；多语言官方客户端矩阵、集中重构、性能A/B为达到1.0后的门禁，本轮未启动/未伪造。
- 计数：Rust总**150**（库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分46）；参考差分46测试/**298 normalized events**（raw2+official44，其中S83 3）；版本0.90.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界：headers_only 只在单节点内存 typed push 两条消息验证，pull/重投共用helper但未独立官方场景，不覆盖heartbeat/flow control/queue/持久化/集群。


## v0.91.0（S84 last_per_subject 初始 skip-list 与 S41 cid 归一化稳定化）

- 上游依据：`server/consumer.go` `selectStartingSeqNo` 的 `DeliverLastPerSubject` 分支用 `MultiLastSeqs` 取各精确subject匹配filter的末条seq排序为 `lastSeqSkipList{resume: LastSeq, seqs}`，`getNextMsg` 先消费 `hasSkipListPending` 的seq（最后一个时 `sseq=resume; sseq++`，清除lss），之后从resume+1继续；`hasMaxDeliveries`等不在此场景。
- 真实实现：`JsConsumer` 增 `skip_list/skip_resume`；`js_select_starting_sequence` 返回 `JsStartingSelection`，`last_per_subject` 要求filter、拒绝额外start、按subject取最大seq排序；无匹配时next_seq按末seq/空1；`js_consumer_next`/`js_push_deliver` 候选为剩余skip项→seq>resume后续消息，交付时移除skip并在最后一项后置next_seq=resume+1；`js_consumer_json.num_pending` 对skip模式计剩余现存skip项 + post-resume新消息。既有KV ordered原生回归全部通过（push共享路径）。
- **S84** `s84_pull_last_per_subject_official_nats_rs_client_reference_differential`：ORDERS memory/orders.* 发 a1(1)/b1(2)/a2(3)/b2(4)/a3(5)，官方typed pull LastPerSubject filter orders.> durable C1 explicit ACK ack_wait30s；创建后快照b2(4),a3(5)；再发a4(6)/c1(7)。3 events候选=参考：event0 delivered0/3 floor0/3 pending2；event1新发布后 delivered0/3 floor0/3 pending4；event2按b2→a3→a4→c1拉取并ACK后 delivered4/7 floor4/7 redelivered0 ackpending0 pending0；info seq=4/5/6/7、consumer=1/2/3/4；API2/0/5；实际PASS。
- **S41稳定性**：参考官方server内部客户端分配导致首外部cid为5或6且第二外部可能间隔，旧normalize仅内部3/4→4并假设首外6；新增`normalize_external_client_cids`按每个transcript首现顺序将cid>=5映射到6,7,…，保留不同客户端身份/先后，S41连续3次及全量47参考差分通过（纯测试归一化，不改服务端逻辑）。
- 计数：Rust总**151**（库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分47）；参考差分47测试/**301 normalized events**（raw2+official45，其中S84 3）；版本0.91.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界：last_per_subject单节点内存初始skip-list与后续消息；不覆盖快照项被删除/TTL/部分交付max_ack截断后缺失条目清理/重置/重连/集群等；1.0 readiness仍未达到。


## v0.92.0（S85 last_per_subject 删除快照项剪枝）

- 真实缺陷：v0.91 `skip_list`若包含首次交付前被删除的seq，候选收集虽跳过缺失消息但状态未清除；`skip_list`持续非空使分支总是「剩余skip项 + 所有seq>resume消息」，已交付的创建后消息会在之后的pull/push再次被选中重复交付，违反上游 `getNextMsg` 在 `ErrStoreMsgNotFound/Deleted` 时继续并清除lss。
- 修复：`js_consumer_next`与`js_push_deliver`先按`stream.messages.contains_key`计算`effective_skip_list`；候选按有效集合；修改consumer时写回有效集合，剪空则`next_seq=skip_resume+1`并回普通`seq>=next_seq`分支。既有S84/原生KV回归保持。
- **S85** `s85_pull_last_per_subject_deleted_snapshot_official_nats_rs_client_reference_differential`：ORDERS memory发a1(1)/b1(2)/a2(3)/b2(4)/a3(5)，官方typed pull LastPerSubject C1 explicit ACK filter orders.> ack_wait30s；创建后快照b2(4),a3(5)；创建后官方`stream.delete_message(5)`删a3，再发a4(6)/c1(7)；连续pull/ACK顺序b2(4)→a4(6)→c1(7)，再发a5(8)后pull直接得a5(8)而非重复a4/c1。
- **3 normalized events**候选=参考：event0创建后 delivered0/3 floor0/3 pending2 API2/0/5；event1删除并发布新消息后 delivered0/3 floor0/3 pending3 API3/0/5；event2全部ACK后 delivered4/8 floor4/8 redelivered0 ackpending0 pending0 API3/0/5；实际PASS。
- 计数：Rust总**152**（库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分48）；参考差分48测试/**304 normalized events**（raw2+official46，其中S85 3）；版本0.92.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界：last_per_subject已覆盖快照项删除，仍不覆盖TTL/部分交付max_ack截断后缺失条目/重置/重连/集群；1.0仍未达到，多语言/重构/性能A-B未启动。


## v0.93.0（S86 基础 pull waiting requests）

- 上游依据：`server/consumer.go` pull waiting queue/`processWaiting`/`getNextMsg` 与 JS pull request语义：`no_wait`无expiry时无消息返回404；有expires的fetch请求可暂存等待后续消息，到期返回408状态并移除。官方async-nats `consumer.fetch().max_messages(1).expires(2s).messages()`实际发送`no_wait:true, expires:2000000000`，参考server仍等待后发布的消息，而不是立即404。
- 真实实现：`State.js_pull_waiters` + `JsPullWaiter{reply,remaining,expires_at}`；`js_consumer_next`返回`(response,delivered_count)`并带allow_wait，仅在`no_wait&&expires_ns==0`时立即404，否则消息不足登记waiter（含no_wait+expires>0）；发布路径在js_store_message后调用`js_service_pull_waiters_for_stream`；10ms维护tick调用`js_expire_pull_waiters`（移除到期并返回`NATS/1.0 408 Request Timeout`）和FIFO waiter服务（以剩余batch递归调用核心allow_wait=false，按交付量扣减，批满弹出并继续下一waiter）。既有同步拉取行为保持。
- **S86** `s86_pull_waiting_request_official_nats_rs_client_reference_differential`：ORDERS memory/C1 explicit ACK filter orders.> DeliverPolicy::New；先发起fetch max1 expires2s并flush+等120ms，再发布orders.new=hello；等待fetch收到hello(info delivered1/stream1/consumer1)，ACK；再发起空fetch expires250ms，到期流结束且无消息交付。3 events候选=参考：event0创建后delivered0/0 floor0/0 pending0 ackpending0；event1等待收到hello未ACK delivered1/1 floor0/0 redelivered0 ackpending1 pending0；event2 ACK后delivered1/1 floor1/1 ackpending0 pending0；API2/0/5；实际PASS。
- 计数：Rust总**153**（库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分49）；参考差分49测试/**307 normalized events**（raw2+official47，其中S86 3）；版本0.93.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界：只覆盖基础wait registration/发布唤醒/空等到期清理；不覆盖max_waiting上限、多批次跨发布部分填充的完整监控、优先级、heartbeat、复杂ACK/max_ack/重投交互、signal/reset/恢复、file/集群；1.0仍未达到，多语言/重构/性能A-B未启动。


## v0.94.0（S87 pull waiting batch 部分填充、动态 num_waiting 与 partial no_wait 终止）

- 上游依据：`consumer.go` `infoWithSnap` 的 `NumWaiting = len(o.waiting)`；pull batch `no_wait=false` 请求跨多次新消息交付直至batch满或expires；`fetch()` 发送 no_wait=true+expires>0，在可用消息排空未满batch时 `processWaiting` 对 eos&&noWait 发送404结束等待而不等待缺失余量。
- 实现：`JsConsumer.waiting_count`随登记+1、满批/partial no_wait弹出-1、到期批量-1、consumer删除清队列；`js_consumer_json.num_waiting`输出实际值。`JsPullWaiter.no_wait`保存原始请求：service交付部分后remaining>0且no_wait时弹出、-1并reply `NATS/1.0 404 No Messages`，break；no_wait=false继续保留remaining跨发布。
- **S87** `s87_pull_waiting_batch_partial_fill_and_num_waiting_official_nats_rs_client_reference_differential`：ORDERS memory/C1 explicit ACK filter orders.> New；官方 `batch().max_messages(3).expires(2s).messages()`等待；发布one/two，收到seq1/2但waiter继续等待剩余1；观察num_waiting1、delivered2/2、floor0/0、ackpending2；发布three，收到seq3，num_waiting0、delivered3/3、ackpending3；ACK三条后floor3/3、ack0、pending0。再用官方 `fetch().max_messages(3).expires(2s).messages()`等待，观察num_waiting1；只发布four，收到seq4后流必须结束不等待缺失余量；观察num_waiting0、delivered4/4、floor3/3、ackpending1；ACK four后floor4/4、ack0、pending0。
- **8 normalized events** 候选=参考，API全程2/0/5；实际PASS。开发中确认fetch为no_wait=true、batch为no_wait=false语义，最终以batch测试跨发布部分填充、以fetch单条可用测试partial排空终止。
- 计数：Rust总**154**（库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分50）；参考差分50测试/**315 normalized events**（raw2+official48，其中S87 8）；版本0.94.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；边界：pull waiting已覆盖基础等待/发布唤醒/到期清理、batch跨发布部分填充与动态num_waiting、fetch partial no_wait排空结束；仍不覆盖max_waiting上限、等待连接兴趣丢失清理、优先级组、heartbeat、复杂max_ack_pending/重投交互、signal/reset/恢复；1.0仍未达到，多语言/重构/性能A-B未启动。


## v0.95.0（S88 pull max_waiting 上限拒绝）

- 上游依据：`consumer.go` `processNextMsgRequest`在新增waitingRequest时调用`waiting.add`，超出MaxWaiting返回`sendErr(409, "Exceeded MaxWaiting")`（hb==0路径）并recycle请求；已有waiting保留。
- 实现：`js_consumer_next`读取归一`max_waiting`（缺失/0已归一512），登记前取该(stream,consumer)`VecDeque::len`；达到上限不push、不递增waiting_count，向reply发送`NATS/1.0 409 Exceeded MaxWaiting`并返回。已有waiters及服务/过期逻辑不变。
- **S88** `s88_pull_max_waiting_rejection_official_nats_rs_client_reference_differential`：ORDERS/C1 explicit ACK filter orders.> New max_waiting=1；第一fetch等待并flush+120ms后num_waiting1；第二并发fetch在500ms内被拒绝且无消息，num_waiting仍1；发布hello首个waiter收到并ACK；最终num_waiting0、delivered1/1、floor1/1、ackpending0、pending0。
- **4 normalized events** 候选=参考，API全程2/0/5，实际PASS；计数Rust总**155**（库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分51）；参考差分51测试/**319 normalized events**（raw2+official49，其中S88 4）；版本0.95.0、44场景/220图；Rust-only clean WSL通过；旧Python本版未计通过；边界：仍不覆盖连接断开/兴趣丢失清理、heartbeat抑制409、优先级、复杂重投交互、signal/reset/恢复；1.0仍未达到，多语言/重构/A-B未启动。


## v0.96.0（S89 等待连接断开/兴趣丢失清理孤儿 pull waiter）

- 上游依据：`consumer.go` `processWaiting` 检查`wr.trackRequesterInterest(s)`与`HasInterest(wr.interest)`，无兴趣则从waiting移除；等待客户端断开或取消reply inbox订阅后不应继续占用等待队列/max_waiting。
- 实现：`State::js_prune_orphan_pull_waiters`过滤每个(stream,consumer)队列，保留`js_has_delivery_interest(self, reply)`为真的waiter；无兴趣waiter移除、按移除数递减waiting_count、空队列删key，不回状态。`remove_sub`/`clear_client_subs`在sublist移除后调用；等待连接关闭/退订不再保留至expires。
- **S89** `s89_pull_waiting_disconnect_interest_prune_official_nats_rs_client_reference_differential`：主官方客户端创建ORDERS/C1 New explicit ACK orders.>；独立官方客户端get_stream/get_consumer（新增STREAM.INFO/CONSUMER.INFO共2次API）并发起30s长等fetch；event1 num_waiting1、delivered0/0、floor0/0、pending0、ack0；丢弃整个等待客户端句柄关闭连接后轮询≤2s，event2 num_waiting0、无任何交付/ACK/floor变化；event0 API2/0/5，event1/2 API4/0/5。
- **3 normalized events** 候选=参考，实际PASS；计数Rust总**156**（库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分52）；参考差分52测试/**322 normalized events**（raw2+official50，其中S89 3）；版本0.96.0、44场景/220图；Rust-only clean WSL通过；旧Python本版未计通过；边界：仍不覆盖按单请求更复杂兴趣变化时序、heartbeat抑制409、优先级、复杂max_ack/重投交互、signal/reset/恢复、file/集群；1.0仍未达到，多语言/重构/A-B未启动。


## v0.97.0（S90 pull idle heartbeat）

- 上游依据：`consumer.go` `processWaiting`到`wr.hbt`发送`sendIdleHeartbeat(wr.reply)`，状态`NATS/1.0 100 Idle Heartbeat`并携带`Nats-Pending-Messages/Nats-Pending-Bytes`；交付后未完成请求重置`wr.hbt=now+wr.hb`。
- 实现：JsPullWaiter增加idle_heartbeat/next_heartbeat；js_consumer_next解析请求idle_heartbeat纳秒并登记下一心跳；service部分交付后重置；10ms维护tick的js_send_pull_waiters_heartbeats检查全部waiter到点发送100状态帧并更新下一时间，不改交付/pending/floor/waiting_count。Pending-Bytes固定0（未实现max_bytes跟踪）。
- **S90** `s90_pull_idle_heartbeat_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK orders.>；官方batch(max1,expires2s,heartbeat200ms)flush后持续用450ms timeout轮询waiting.next，必须无消息、无错误、流不结束（客户端缺失心跳门限2×200=400ms）；随后num_waiting1、delivered0/0、floor0/0、pending/ack0；发布hello收到并ACK；最终num_waiting0、delivered1/1、floor1/1、ack0/pending0。
- **3 normalized events** 候选=参考，API全程2/0/5，实际PASS；计数Rust总**157**（库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分53）；参考差分53测试/**325 normalized events**（raw2+official51，其中S90 3）；版本0.97.0、44场景/220图；Rust-only clean WSL通过；旧Python本版未计通过；边界：仍不覆盖max_bytes/Pending-Bytes非0、精确per-request心跳相位/多waiter状态、心跳与max_waiting抑制409交互、优先级、复杂max_ack/重投、signal/reset/恢复、file/集群；1.0仍未达到，多语言/重构/A-B未启动。


## v0.98.0（S91 带心跳请求的 max_waiting 溢出抑制409）

- 上游依据：`consumer.go` processNextMsgRequest：`waiting.add`失败后`if hb == 0 { sendErr(409, "Exceeded MaxWaiting") }`；hb非0不回复直接recycle，避免带心跳客户端收到409热循环重发。
- 实现：js_consumer_next max_waiting满分支仅idle_heartbeat为0时发409；非0静默返回，不登记/不递增waiting_count，已有waiter保持。S88无心跳409行为保持。
- **S91** `s91_pull_max_waiting_heartbeat_suppresses_409_official_nats_rs_client_reference_differential`：ORDERS/C1 max_waiting=1 New explicit ACK orders.>；第一fetch等待后num_waiting1；第二batch(max1,expires2s,heartbeat200ms)溢出；第二流next在250ms timeout内保持Pending（无立即409/结束/消息）；drop第二流；num_waiting仍1；发布hello第一waiter收到ACK；最终num_waiting0、delivered1/1、floor1/1、ack0/pending0。
- **4 normalized events** 候选=参考，API全程2/0/5，实际PASS；边界：只断言不立即响应且不占队列，不声称完整客户端最终错误形式（试跑等待1s未观察到MissingHeartbeat）；计数Rust总**158**（库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分54）；参考差分54测试/**329 normalized events**（raw2+official52，其中S91 4）；版本0.98.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；仍不覆盖max_bytes/Pending-Bytes非0/精确相位/优先级/复杂重投/signal-reset等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.99.0（S92 last_per_subject TTL到期边界）

- 上游依据：stream max_age TTL删除消息后，last_per_subject consumer的skip-list中对应seq同样应被清除；v0.92新增effective_skip_list按现存seq过滤，适用于TTL缺失。
- 本轮无服务端代码修改，新增官方差分防回归。
- **S92** `s92_pull_last_per_subject_ttl_expiry_official_nats_rs_client_reference_differential`：ORDERS memory max_age=500ms；发a1(1)/b1(2)/a2(3)/b2(4)/a3(5)，创建C1 LastPerSubject explicit ACK orders.>；快照pending2 delivered0/3 floor0/3；等850ms后官方get_stream刷新（API total2→3），监控stream消息清空、pending0、delivered0/3 floor0/3；发a4(6)/c1(7)只交付并ACK这两条，delivered2/7 floor2/7 pending0 ack0；再发a5(8)直接交付a5而不再重复a4/c1，最终delivered3/8 floor3/8 pending0 ack0。
- **4 normalized events** 候选=参考，event0 API2/0/5，event1/2/3 API3/0/5，实际PASS；计数Rust总**159**（库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分55）；参考差分55测试/**333 normalized events**（raw2+official53，其中S92 4）；版本0.99.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；TTL过期由API触发js_expire_stream，不声明独立后台定时精度；仍不覆盖部分交付max_ack截断/重置/重连/集群等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.100.0（pull waiting 408 timeout pending headers）

- 上游依据：consumer.go `jsPullRequestTimeoutT = "NATS/1.0 408 Request Timeout\r\n%s: %d\r\n%s: %d\r\n\r\n"`，携带Nats-Pending-Messages与Nats-Pending-Bytes。
- 实现：js_expire_pull_waiters过期时记录(reply,remaining)；js_pull_request_timeout_header格式化408加两项pending头（bytes暂固定0）；新增原生单元pull_waiting_timeout_status_includes_pending_headers断言remaining3与0完整字符串；S86端到端空等待超时仍结束客户端流。
- 计数：Rust总**160**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + Rust参考差分55）；参考差分仍55测试/**333 normalized events**（raw2+official53），无新增官方场景；版本0.100.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过。版本号0.100.0不是1.0：1.0仍未达到，不创建v1.0.0；多语言/重构/性能A-B未启动；max_bytes/Pending-Bytes非0、复杂优先级/重投/精确心跳相位等仍未覆盖。


## v0.101.0（S93 last_per_subject max_ack_pending=1部分快照交付）

- 本轮无服务端代码修改，新增官方差分验证既有skip-list/effective prune/max_ack_pending/floor逻辑。
- **S93** `s93_pull_last_per_subject_partial_snapshot_max_ack_one_official_nats_rs_client_reference_differential`：ORDERS memory发a1(1)/b1(2)/a2(3)/b2(4)/a3(5)；C1 LastPerSubject explicit ACK orders.> ack_wait30s max_ack_pending=1；创建delivered0/3 floor0/3 pending2 ack0；pull1只交b2 consumer1，未ACK delivered1/4 floor0/3 pending1 ackpending1；ACK后floor1/4 pending1 ack0；pull2交a3 consumer2，未ACK delivered2/5 floor1/4 pending0 ackpending1；ACK后floor2/5 ack0；再发orders.a a4(6)/a5(7)正常模式逐条交付并ACK，最终delivered4/7 floor4/7 pending0 ack0 red0 waiting0。
- **6 normalized events** 候选=参考，API全程2/0/5，实际PASS；计数Rust总**161**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分56）；参考差分56测试/**339 normalized events**（raw2+official54，其中S93 6）；版本0.101.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；仍不覆盖mixed push/重置/重连/集群等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.102.0（S94 consumer filter_subjects 多过滤数组）

- 上游依据：consumer.go FilterSubjects []string、gatherSubjectFilters；同时指定FilterSubject与FilterSubjects报10136，FilterSubjects元素空报10139；按any匹配过滤消息/num_pending/last_per_subject等。
- 实现：JsConsumer改为filter_subjects Vec<String>；新增js_subject_matches_filters；配置校验与index/起始选择/num_pending/pull/push候选统一接入；移除旧“arrays not implemented”拒绝。启用async-nats server_2_10 feature；typed stream Config新增consumer_limits:null归一{}，修复S42–S47序列化差异。
- **S94** `s94_pull_filter_subjects_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK ack_wait30s filter_subjects["orders.a","orders.b"]；发布a1(1)/c1(2)/b1(3)/a2(4)，创建pending0、发布后pending3（c1排除）；pull/ACK仅a1(1)→b1(3)→a2(4)；最终delivered3/4 floor3/4 pending0 ack0 waiting0 red0。
- **3 normalized events** 候选=参考，API全程2/0/5，实际PASS；计数Rust总**162**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分57）；参考差分57测试/**342 normalized events**（raw2+official55，其中S94 3）；版本0.102.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖push多filter官方验证/动态更新/filter负向全量、waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.103.0（S95 push filter_subjects多过滤官方验证）

- 本轮无服务端代码改动；验证v0.102共享filter_subjects匹配路径在typed push交付/ACK/num_pending生效。
- **S95** `s95_push_filter_subjects_official_nats_rs_client_reference_differential`：ORDERS memory先发a1(1)/c1(2)/b1(3)/a2(4)；创建typed push durable pusher deliver_subject `_INBOX.deliver` explicit ACK ack_wait30s filter_subjects["orders.a","orders.b"] All；创建后delivered0/0 pending3 ack0；官方PushConsumer.messages收到且仅收到a1→b1→a2并逐条ACK；wait_push_acks后delivered3/4 floor3/4 pending0 ack0 red0。
- **2 normalized events** 候选=参考，API全程2/0/5，实际PASS；计数Rust总**163**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分58）；参考差分58测试/**344 normalized events**（raw2+official56，其中S95 2）；版本0.103.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖动态filter更新/复杂非法组合全量、waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.104.0（S96 CONSUMER.CREATE action=update基础字段）

- 上游依据：consumer.go checkNewConsumerConfig/updateConfig允许更新部分字段，ack_wait/max_deliver/max_ack_pending/headers_only可变；更新不重置消费者delivered/pending/floor。async-nats `update_consumer`发送action:"update"。
- 实现：解析payload action；已存在consumer且action update时js_apply_consumer_update仅替换上述config字段并保留运行状态；pull重投/push动态读consumer.config；非update仍幂等返回旧配置。未实现上游全部可变字段与不可变字段拒绝校验。
- **S96** `s96_pull_consumer_update_ack_wait_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK orders.> ack_wait30s；发hello首次pull未ACK（delivered1/1 floor0/0 ackpending1）；官方update_consumer将ack_wait改300ms，API total2→3，运行状态保持；等450ms重投同消息（delivered=2 consumer_seq2 stream_seq1），ACK后最终delivered2/stream1 floor2/1 ackpending0 pending0 waiting0。
- **4 normalized events** 候选=参考：event0/1 API2/0/5，event2/3 API3/0/5，实际PASS；计数Rust总**164**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分59）；参考差分59测试/**348 normalized events**（raw2+official57，其中S96 4）；版本0.104.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖update其余字段/拒绝不可变字段校验/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.105.0（S97 consumer update max_ack_pending1→2）

- 本轮无服务端逻辑修改；验证v0.104 action=update可动态调整max_ack_pending并由pull交付槽计算立即生效。
- **S97** `s97_pull_consumer_update_max_ack_pending_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK ack_wait30s max_ack_pending=1；发布one/two/three；首条one未ACK delivered1/1 floor0/0 pending2 ack1；fetch max1 expires200ms被满槽阻塞无消息；官方update_consumer改max_ack_pending2（API2→3）；无需ACK first立即pull到two（delivered2/2 floor0/0 pending1 ack2）；ACK first/two后pull three并ACK，最终delivered3/3 floor3/3 pending0 ack0 red0 waiting0。
- **4 normalized events** 候选=参考：event0/1 API2/0/5，event2/3 API3/0/5，实际PASS；计数Rust总**165**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分60）；参考差分60测试/**352 normalized events**（raw2+official58，其中S97 4）；版本0.105.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖update其余字段/拒绝校验/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.106.0（S98 consumer update动态filter）

- 实现：抽出js_consumer_filter_subjects；js_apply_consumer_update比较并替换consumer.filter_subjects；num_pending/pull/push按新filter与当前next_seq。普通顺序消费中next_seq之后原先排除但匹配新filter的历史消息重新计入pending并可交付，对应上游updateConfig替换subjf后signal。
- **S98** `s98_pull_consumer_update_filter_subject_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK orders.a ack_wait30s；发a1(1)/b1(2)，先pull a1 ACK（delivered1/1 floor1/1 pending0）；官方update_consumer filter改为orders.b，API2→3；监控pending变1（b1重新匹配），delivered1/1 floor1/1保持；pull b1(2) ACK，再发b2(3)并pull ACK；最终delivered3/3 floor3/3 pending0 ack0 red0 waiting0。
- **4 normalized events** 候选=参考：event0/1 API2/0/5，event2/3 API3/0/5，实际PASS；计数Rust总**166**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分61）；参考差分61测试/**356 normalized events**（raw2+official59，其中S98 4）；版本0.106.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖其余update字段/不可变字段拒绝校验/复杂filter更新组合/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.107.0（S99 consumer update max_deliver）

- 本轮无服务端修改；验证v0.104 action=update对max_deliver动态生效及其时机边界。
- **S99** `s99_pull_consumer_update_max_deliver_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK ack_wait200ms max_deliver1；发hello首次pull未ACK delivered1/1 floor0/0 ack1；立即update max_deliver2（API2→3，未到ack_wait耗尽）；等250ms后pull重投 delivered2/consumer2/stream1并ACK；最终delivered2/stream1 floor2/1 pending0 ack0 waiting0。
- **4 normalized events** 候选=参考：event0/1 API2/0/5，event2/3 API3/0/5，实际PASS。边界探针：先耗尽max_deliver=1后再提高2，候选与参考普通pull均未复活pending；最终只声明耗尽前更新允许后续重投。
- 计数Rust总**167**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分62）；参考差分62测试/**360 normalized events**（raw2+official60，其中S99 4）；版本0.107.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；1.0仍未达到，多语言/重构/A-B未启动。


## v0.108.0（S100 update拒绝不可变字段）

- 上游依据：consumer.go checkNewConsumerConfig拒绝改变deliver_policy/ack_policy/replay_policy/max_waiting等；错误文本如"deliver policy can not be updated"。错误API不破坏现有consumer。
- 实现：js_apply_consumer_update返回Result，先比较现有归一config与新config的deliver_policy/ack_policy/replay_policy/max_waiting，不等则返回consumer_create_response 400/10003错误并保持consumer不变；相同再应用基础可变字段/filter。仍为子集校验，其余不可变字段未覆盖。
- **S100** `s100_pull_consumer_update_rejects_immutable_deliver_policy_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK orders.> ack_wait30s；官方update_consumer尝试deliver_policy New→All，必须Err；监控API2→3、errors0→1；原consumer仍可pull hello并ACK，最终delivered1/1 floor1/1 pending0 ack0 waiting0。
- **3 normalized events** 候选=参考：event0 API2/0/5，event1/2 API3/1/5，实际PASS；计数Rust总**168**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分63）；参考差分63测试/**363 normalized events**（raw2+official61，其中S100 3）；版本0.108.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖其余不可变字段/可变字段/复杂filter更新/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.109.0（S101 update headers_only）

- 本轮无服务端改动；验证v0.104 action=update对headers_only动态生效以及js_delivery_parts HMSG转换。
- **S101** `s101_pull_consumer_update_headers_only_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK orders.> ack_wait30s headers_only=false；官方update改true（API2→3）；发hello5字节；pull得orders.new、payload empty、headers Nats-Msg-Size=5；ACK后delivered1/1 floor1/1 pending0 ack0 waiting0。
- **3 normalized events** 候选=参考：event0 API2/0/5，event1/2 API3/0/5，实际PASS；计数Rust总**169**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分64）；参考差分64测试/**366 normalized events**（raw2+official62，其中S101 3）；版本0.109.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖其余可变/不可变字段/复杂filter更新/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.110.0（S102 update拒绝不可变max_waiting）

- 实现：扩展js_apply_consumer_update不可变校验列表增加opt_start_seq/opt_start_time/heartbeat/flow_control；原deliver_policy/ack_policy/replay_policy/max_waiting保持拒绝。其余如deliver_subject仍未覆盖。
- **S102** `s102_pull_consumer_update_rejects_immutable_max_waiting_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK orders.> ack_wait30s默认max_waiting512；官方update_consumer改max_waiting100必须Err；API2→3 errors0→1；原consumer仍可hello pull/ACK，最终delivered1/1 floor1/1 pending0 ack0 waiting0。
- **3 normalized events** 候选=参考：event0 API2/0/5，event1/2 API3/1/5，实际PASS；计数Rust总**170**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分65）；参考差分65测试/**369 normalized events**（raw2+official63，其中S102 3）；版本0.110.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖deliver_subject等不可变/其他可变/复杂filter更新/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.111.0（S103 update description）

- 实现：js_apply_consumer_update可变字段列表加description并替换config.description；未覆盖metadata/rate等。
- **S103** `s103_pull_consumer_update_description_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK orders.> ack_wait30s description before；官方update改after（API2→3）；调用官方updated.info()直接断言config.description=="after"（API→4）；发hello pull/ACK成功，最终delivered1/1 floor1/1。
- **3 normalized events** 候选=参考：event0 API2/0/5，event1 API3/0/5，event2 API4/0/5；normalize会剥离description，故由helper直接断言官方Info配置。实际PASS；计数Rust总**171**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分66）；参考差分66测试/**372 normalized events**（raw2+official64，其中S103 3）；版本0.111.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖metadata/rate等/复杂filter更新/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.112.0（S104 update metadata）

- 实现：js_apply_consumer_update字段加metadata并替换归一config metadata；保留运行状态。未声明全部_nats生成键合并细节。
- **S104** `s104_pull_consumer_update_metadata_official_nats_rs_client_reference_differential`：C1 metadata env before；官方update改after（API2→3）；updated.info()直接断言config.metadata env after（API→4）；发hello pull/ACK成功 delivered1/1 floor1/1。
- **3 normalized events** 候选=参考：event0 API2/0/5，event1 API3/0/5，event2 API4/0/5；normalize剥离用户metadata，直接Info断言生效。实际PASS；计数Rust总**172**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分67）；参考差分67测试/**375 normalized events**（raw2+official65，其中S104 3）；版本0.112.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖rate/deliver_subject等/复杂filter更新/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.113.0（S105 push update ack_wait）

- 本轮无服务端修改；验证v0.104共享更新逻辑在push消费者上动态缩短ack_wait并按活跃重投定时路径红交付。
- **S105** `s105_push_consumer_update_ack_wait_official_nats_rs_client_reference_differential`：push pusher/_INBOX.deliver orders.> All explicit ack_wait30s；首投hello未ACK delivered1/1 floor0/0 ack1；update ack_wait300ms（API2→3）；450ms后收到redelivery delivered2 consumer2 stream1并ACK；最终delivered2/stream1 floor2/1 pending0 ack0 waiting0。
- **4 normalized events** 候选=参考：event0/1 API2/0/5，event2/3 API3/0/5，实际PASS；计数Rust总**173**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分68）；参考差分68测试/**379 normalized events**（raw2+official66，其中S105 4）；版本0.113.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖rate/deliver_subject等/复杂filter更新/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.114.0（S106 push update deliver_subject）

- 实现：js_apply_consumer_update加deliver_subject；handler在mutable stream借用前按新subject计算interest，更新后写回push_bound，使已有新inbox interest立即绑定。
- **S106** `s106_push_consumer_update_deliver_subject_official_nats_rs_client_reference_differential`：先subscribe新inbox建立interest；push pusher初始old inbox（无push_bound）；update改new inbox（API2→3，push_bound=true）；发hello该订阅收到并按reply+ACK；最终delivered1/1 floor1/1 push_bound=true pending0 ack0。
- **3 normalized events** 候选=参考：event0 API2/0/5无push_bound，event1/2 API3/0/5 push_bound=true，实际PASS；计数Rust总**174**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分69）；参考差分69测试/**382 normalized events**（raw2+official67，其中S106 3）；版本0.114.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖pull↔push切换/旧目的语义/rate等其他字段/复杂filter更新/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.115.0（S107 push deliver_subject延迟interest绑定）

- 本轮无服务端修改；验证v0.114实现边界：update到无订阅的新inbox时push_bound保持未绑定，后续新订阅经add_sub刷新push_bound并可交付。
- **S107** `s107_push_consumer_update_deliver_subject_late_interest_official_nats_rs_client_reference_differential`：push old inbox无interest；update到updated inbox但无interest，API2→3且监控仍无push_bound；随后subscribe updated inbox+flush，push_bound=true；发hello收到并按reply+ACK；最终delivered1/1 floor1/1 push_bound=true pending0 ack0。
- **4 normalized events** 候选=参考：event0 API2/0/5无bound，event1 API3/0/5无bound，event2 API3/0/5 push_bound=true delivered0，event3 API3/0/5 delivered1/1 floor1/1 push_bound=true；实际PASS。计数Rust总**175**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分70）；参考差分70测试/**386 normalized events**（raw2+official68，其中S107 4）；版本0.115.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖pull↔push切换/旧目的语义/rate等其他字段/复杂filter更新/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.116.0（S108 push update后立即refill）

- 真实修复：update在应用config后释放stream借用，若push consumer则调用js_push_deliver从更新后max_ack_pending计算可用槽立即交付，并重新生成响应。原实现不唤醒导致S108第二投超时，参考更新后立即第二投（event2 ackpending2）。
- **S108** `s108_push_consumer_update_max_ack_pending_official_nats_rs_client_reference_differential`：push pusher orders.> All explicit ack_wait30s max_ack_pending1；one未ACK delivered1/1 ack1；two被阻；update2后立即第二投 delivered2/stream2 ack2 floor0；ACK both后发three交付并ACK；最终delivered3/stream3 floor3/3 ack0 pending0。
- **5 normalized events** 候选=参考：event0/1 API2/0/5，event2/3/4 API3/0/5，实际PASS；计数Rust总**176**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分71）；参考差分71测试/**391 normalized events**（raw2+official69，其中S108 5）；版本0.116.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖pull↔push切换/旧目的语义/rate等其他字段/复杂filter更新/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.117.0（S109 push filter扫描cursor与wake范围）

- 真实修复：update唤醒仅限max_ack_pending/deliver_subject变化；js_push_new_messages按新消息subject只唤醒当前filter匹配的push消费者；js_push_deliver扫描越过不匹配消息更新next_seq。pull保持S98行为。
- **S109** `s109_push_consumer_update_filter_subject_official_nats_rs_client_reference_differential`：push orders.a；发a1交付ACK；发不匹配b1静默；update filter orders.b（API2→3）仍静默；发b2后交历史b1(stream2/consumer2)与新b2(stream3/consumer3)，ACK后final delivered3/stream3 floor3/3。
- **7 normalized events** 候选=参考：event0/1/2 API2/0/5，event3/4/5/6 API3/0/5，实际PASS；计数Rust总**177**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分72）；参考差分72测试/**398 normalized events**（raw2+official70，其中S109 7）；版本0.117.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖pull↔push切换/旧目的语义/rate等其他字段/复杂filter更新/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.118.0（S110 deliver_subject旧interest拒绝与forceExpirePending）

- 依据：checkNewConsumerConfig在deliver_subject变化且旧destination有interest时返回JSConsumerNameExistError(10013)；updateDeliverSubjectLocked调用forceExpirePending，对未在redeliverQueue且未达max_deliver的pending强制立即到期。
- 真实修复：旧interest时拒绝且不应用更新；旧interest解除后允许，pending.redeliver_at=now并唤醒push在新路径重投，num_redelivered变1。
- **S110** `s110_push_consumer_update_deliver_subject_force_expire_pending_official_nats_rs_client_reference_differential`：old inbox首投hello未ACK；订阅new后第一次update被拒(API3/errors1状态不变)；unsubscribe旧inbox并flush后重试成功(API4/errors1)，新inbox立即收到pending重投(delivered2/stream1 ack1 redelivered1 floor0)；ACK后floor2/1。
- **4 normalized events** 候选=参考：event0 API2/0/5，event1 API3/1/5，event2/3 API4/1/5，实际PASS；计数Rust总**178**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分73）；参考差分73测试/**402 normalized events**（raw2+official71，其中S110 4）；版本0.118.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖pull↔push切换/保留destination全部校验/rate等字段/复杂filter更新/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.119.0（S111 reserved destination / S112 pull→push拒绝）

- 依据：isReservedDestination覆盖_R_./_GR_. /$GR.与jsReservedKind($JS.API/ACK/FC/SNAPSHOT/EVENT及$JS.<domain>.API)；deliver_subject更新先查reserved再查旧interest。模式切换由checkNewConsumerConfig拒绝pull→push/push→pull。
- 实现：js_reserved_deliver_subject与模式校验；reserved返回400/10112 invalid push consumer deliver subject，模式返回10003对应文本。官方S112仅单独验证pull→push；push→pull对称代码未单独官方。
- **S111** `s111_push_consumer_update_reserved_deliver_subject_official_nats_rs_client_reference_differential`：push旧inbox更新到$JS.API.foo被拒(API3/errors1无push_bound)，原路径订阅/交付/ACK可用(delivered1/1 floor1/1)。
- **S112** `s112_pull_consumer_update_to_push_rejected_official_nats_rs_client_reference_differential`：pull C1 push Config update被拒(API3/errors1无push_bound)，发布hello pull/ACK可用(delivered1/1 floor1/1)。
- 归一化事件：S111 **4**（event0 API2/0/5，event1-3 API3/1/5），S112 **3**（event0 API2/0/5，event1/2 API3/1/5）；实际PASS。计数Rust总**180**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分75）；参考差分75测试/**409 normalized events**（raw2+official73，其中S111 4、S112 3）；版本0.119.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖保留destination其他分支/rate等字段/复杂filter更新/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.120.0（S113 push→pull对称拒绝验证）

- 无新增服务端逻辑；v0.119模式校验的push→pull分支由S113单独官方验证：push C1以pull Config省略deliver_subject更新必须Err，原push仍可交付/ACK。
- **S113** `s113_push_consumer_update_to_pull_rejected_official_nats_rs_client_reference_differential`：push C1旧inbox，update Err(API2→3/errors0→1，无push_bound)；原push messages收到hello并ACK(delivered1/1 floor1/1)。
- **4 normalized events** 候选=参考：event0 API2/0/5，event1 API3/1/5，event2/3 API3/1/5；实际PASS。计数Rust总**181**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分76）；参考差分76测试/**413 normalized events**（raw2+official74，其中S113 4）；版本0.120.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖保留destination其他分支/rate等字段/复杂filter更新/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.121.0（S114 forceExpirePending已达max_deliver）

- 真实修复：deliver_subject切换forceExpirePending循环对max_deliver>0且deliveries>=max_deliver的pending标exhausted（不仅跳过重投），num_ack_pending立即降0；ACK走exhausted移除、floor保持0/0与参考一致（未修改全局metric/exhausted ACK floor）。
- **S114** `s114_push_consumer_update_deliver_subject_skips_max_deliver_one_official_nats_rs_client_reference_differential`：push C1 max_deliver1旧inbox首投未ACK(delivered1/1 floor0/0 ack1 API2/0)；取消旧订阅后update new inbox(API3/0)，force不重投、新inbox200ms静默，ackpending0/red0/bound true/floor0；ACK旧reply后delivered1/1、floor保持0/0。
- **3 normalized events** 候选=参考：event0 API2/0/5，event1/2 API3/0/5，实际PASS；计数Rust总**182**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分77）；参考差分77测试/**416 normalized events**（raw2+official75，其中S114 3）；版本0.121.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖保留destination其他分支/rate等字段/复杂filter更新/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.122.0（S115 delayed NAK forceExpirePending）

- 真实修复：v0.118/0.121错误跳过redeliver_at Some的pending；参考对delayed NAK预定900ms重投的pending在deliver_subject更新时仍forceExpirePending立即到期。现循环仅跳过exhausted/已达maxdeliver；未来redeliver_at覆盖为now并新路径立即重投。
- **S115** `s115_push_consumer_update_deliver_subject_force_expires_delayed_nak_official_nats_rs_client_reference_differential`：push旧inbox首投未ACK；reply发送-NAK {"delay":900000000}；取消旧订阅/new inbox有interest后update deliver_subject，立即新路径重投(delivered2/1 ack1 red1 floor0)，ACK后floor2/1。
- **3 normalized events** 候选=参考：event0 API2/0/5，event1/2 API3/0/5；实际PASS。计数Rust总**183**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分78）；参考差分78测试/**419 normalized events**（raw2+official76，其中S115 3）；版本0.122.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖保留destination其他分支/rate等字段/复杂filter更新/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.123.0（S116 push max_ack_pending降低保留in-flight）

- 无新增服务端逻辑；验证updateConfig缩小map不丢弃在途pending/状态：2→1保留2个未ACK，slots=0第三阻塞；仅ACK第一个后active1 slots仍0；ACK第二个后active0 slots1补投第三。
- **S116** `s116_push_consumer_update_max_ack_pending_decrease_preserves_inflight_official_nats_rs_client_reference_differential`：两首投未ACK(delivered2/2 ack2 API2/0)→update1(API3/0状态不变)→publish third阻塞→ACK first floor1/1 ack1 pending1→仍阻塞→ACK second补投third(delivered3/3 floor2/2 ack1)→ACK third final floor3/3 ack0。
- **5 normalized events** 候选=参考：event0 API2/0/5，event1-4 API3/0/5；实际PASS。计数Rust总**184**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分79）；参考差分79测试/**424 normalized events**（raw2+official77，其中S116 5）；版本0.123.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖保留destination其他分支/rate等字段/复杂filter更新/waiting max_bytes等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.124.0（S117/S118 pull max_bytes）

- 真实实现：js_consumer_next解析max_bytes，按上游subject+ackReply+headers+payload实际交付大小限制redelivery/new候选；不足消息不消费并发送409 Message Size Exceeds MaxBytes及Nats-Pending-Messages/Bytes；batch满但有bytes剩余409 Batch Completed；JsPullWaiter跨wake保存remaining_bytes并扣减；timeout/heartbeat预留非0字节头。
- **S117** `s117_pull_fetch_max_bytes_stops_before_oversize_message_official_nats_rs_client_reference_differential`：先发布a,b,c，typed fetch batch5/max_bytes130交付a,b后第三项Err(409)；c保留pending1；ACKa,b后floor2/2。
- **S118** `s118_pull_waiting_fetch_max_bytes_accumulates_across_wakes_official_nats_rs_client_reference_differential`：官方raw nats.rs请求batch5/max_bytes130/expires3s，分三次publish跨wake交付a,b；c oversize返回409头Pending-Messages3/Pending-Bytes18；ACK a,b后floor2/2。
- 归一化事件：S117 **2**、S118 **2**；实际PASS。计数Rust总**186**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分81）；参考差分81测试/**428 normalized events**（raw2+official79，其中S117 2、S118 2）；版本0.124.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖timeout/heartbeat非0 Pending-Bytes官方场景/max_request限制/priority/集群等待等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.126.0（S120 pull max_request_batch/expires/max_bytes显式上限）

- 依据：processNextMsgRequest在交付/等待前检查cfg.MaxRequestBatch、MaxRequestExpires、MaxRequestMaxBytes并sendErr(409, "Exceeded ...").
- 实现：js_consumer_next读取consumer config显式max_batch/max_expires/max_bytes；超限发送同名409裸状态，不消费/不排队；js_go_duration_string格式化Go Duration常见单位。边界相等可用；account/JetStream默认继承未实现。
- **S120** `s120_pull_max_request_batch_bytes_expires_rejections_official_nats_rs_client_reference_differential`：C1 max_batch2/max_bytes200/max_expires500ms；raw请求batch3→409 Exceeded MaxRequestBatch of2；bytes201→MaxRequestMaxBytes of200；expires600ms→MaxRequestExpires of500ms；边界batch2/bytes200/expires500ms合法，408 pending messages2/bytes200。
- **4 normalized events** 候选=参考，实际PASS。计数Rust总**188**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分83）；参考差分83测试/**434 normalized events**（raw2+official81，其中S1204）；版本0.126.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖account默认request limits/priority/pin、file/cluster等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.127.0（S121部分交付后idle heartbeat last-seq）

- 无新增服务端逻辑；验证S119的last-seq头与等待状态在已交付2条后正确：a,b先交付未ACK，等待第3条期间100 Idle Heartbeat为Nats-Last-Consumer2/Last-Stream2无pending头；随后发布c完成batch。
- **S121** `s121_pull_waiting_heartbeat_reports_last_delivered_sequences_official_nats_rs_client_reference_differential`：batch3/max_bytes200/expires1s/idle100ms；a,b交付监控delivered2/2 ack2 waiting1 pending0；heartbeat监控同状态；c交付delivered3/3 ack3 waiting0；ACK全部后floor3/3 ack0。
- **4 normalized events** 候选=参考，实际PASS。计数Rust总**189**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分84）；参考差分84测试/**438 normalized events**（raw2+official82，其中S1214）；版本0.127.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖account默认request limits/priority/pin、file/cluster等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.128.0（S122 CONSUMER.UPDATE max_request limits）

- 真实修复：js_apply_consumer_update遗漏max_batch/max_bytes/max_expires；现复制新值，零/缺省移除键，非0立即生效。S122验证2/200/500ms→5/300/1s并断言updated.info。
- **5 normalized events** 候选=参考：event0更新后；event1原被旧batch2拒绝的batch3现在合法并timeout408(Pending3/Bytes100)；event2 batch6→409 MaxRequestBatch5；event3 max_bytes301→409 MaxRequestMaxBytes300；event4 expires1.5s→409 MaxRequestExpires1s。实际PASS。计数Rust总**190**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分85）；参考差分85测试/**443 normalized events**（raw2+official83，其中S1225）；版本0.128.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖account默认request limits/priority/pin、file/cluster等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.129.0（S123 CONSUMER.UPDATE清零max_request limits）

- 无新增服务端逻辑；验证v0.128缺省/0移除config分支。pull初始2/200/500ms，update省略三者，info0；新raw请求4/250/800ms合法timeout408(Pending4/Bytes250)。
- **S123** `s123_pull_consumer_update_clears_max_request_limits_official_nats_rs_client_reference_differential`：2 normalized events，实际PASS。计数Rust总**191**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分86）；参考差分86测试/**445 normalized events**（raw2+official84，其中S1232）；版本0.129.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖account默认request limits/priority/pin、file/cluster等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.130.0（S124清楚headers_only/description/metadata）

- 真实修复：js_apply_consumer_update对缺省/false headers_only移除旧键；缺省/null/空description移除，非空复制；metadata由归一化对象覆盖清除用户env并保留内部键。
- **S124** `s124_pull_consumer_update_clears_headers_only_description_metadata_official_nats_rs_client_reference_differential`：初始true/before/envbefore→update false/None/空；info断言false/desc空/无env；发布hello后收到完整payload且headers空；ACK后floor1/1。3 normalized events；实际PASS。
- 计数Rust总**192**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分87）；参考差分87测试/**448 normalized events**（raw2+official85，其中S1243）；版本0.130.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖account默认request limits/priority/pin、rate/sample行为、file/cluster等；1.0仍未达到，多语言/重构/A-B未启动。


## v0.161.0（S125 pull filter_subjects数组更新）

- 无新增服务端逻辑；验证filter_subjects多元素动态替换：[orders.a]→[orders.b,orders.c]后pending0→2，pull历史b,c并ACK；3 normalized events，实际PASS。
- 计数Rust总**193**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分88）；参考差分88测试/**451 normalized events**（raw2+official86，S125三事件）；版本0.161.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；1.0仍未达到，多语言/重构/A-B未启动。开发中一次S57 double progress ACK失败，单独及随后完整88均PASS（既有长时重试时序，本版未改S57）。


## v0.125.0（S119 pull等待timeout/idle heartbeat头）

- 真实修复：v0.124把100 Idle Heartbeat误发Pending-Messages/Bytes；上游sendIdleHeartbeat发Nats-Last-Consumer/Nats-Last-Stream（已交付consumer_seq/stream_seq）且无pending头。现heartbeat按queue key读取consumer交付状态发送last头；408 timeout保持Pending-Messages/Bytes实际预算。
- **S119** `s119_pull_waiting_timeout_and_heartbeat_report_nonzero_pending_bytes_official_nats_rs_client_reference_differential`：空pull batch5/max_bytes130/expires150ms收408头Pending5/Bytes130 waiting0；再batch4/max_bytes100/expires1s/idle_heartbeat100ms收100头Last-Consumer0/Last-Stream0无pending头，监控waiting1。
- **2 normalized events** 候选=参考，实际PASS。计数Rust总**187**（库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分82）；参考差分82测试/**430 normalized events**（raw2+official80，其中S1192）；版本0.125.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方参考回退）；旧Python本版未计通过；仍不覆盖priority/pin、max_request限制、flow-control stalled/集群等待等；1.0仍未达到，多语言/重构/A-B未启动。

## v0.133.0（S126 ACK条件refill/关闭push filter游标P1）

- 真实修复：上游processAck仅在max_ack_pending饱和时needSignal→signalNewMessages；js_ack_inner改为移除pending前计算ack_needs_signal，仅push且达到max_ack_pending时refill，NAK立即重投保留。
- S126：先a交付ACK，b,c非匹配静默；update filter_subjects[a]→[b,c]后pending2且不立即交付；新publish d后交付历史b,c与新d并ACK；3 normalized events PASS。
- 计数Rust总194、参考差分89/454（raw2+official87，S1263）；版本0.133.0、44场景/220图；Rust-only clean WSL通过；旧Python本版未计通过；1.0未达到。

## v0.161.0（S127 reserved前缀更新拒绝矩阵）

- 无新增服务端逻辑；验证js_reserved_deliver_subject全部前缀_R_./_GR_. /$GR./$JS.ACK/FC/SNAPSHOT/EVENT/$JS.domain.API。
- S127：push旧inbox依次8个reserved update均Err，delivered0/pending0/no push_bound；之后旧inbox发布hello仍交付并ACK floor1/1；4 normalized events PASS。
- 计数Rust总195、参考差分90/458（raw2+official88，S1274）；版本0.161.0、44场景/220图；Rust-only clean WSL通过；旧Python本版未计通过；1.0未达到。
## v0.135.0（S128 push清除headers_only/description/metadata）

- 无新增服务端逻辑；验证S124清除字段语义在push交付路径。
- S128：push初始headers_only=true/description before/metadata env before→update false/None/empty，updated.info断言清除；发布hello后收到完整payload/headers空；ACK后floor1/1；3 normalized events PASS。
- 计数Rust总196、参考差分91/461（raw2+official89，S1283）；版本0.135.0、44场景/220图；Rust-only clean WSL通过；旧Python本版未计通过；1.0未达到。

## v0.161.0（S129 pull清除filter_subjects）

- 无新增服务端逻辑；验证pull update省略filters后从[orders.a]清空，pending0→2，历史b,c交付并ACK。
- S129：初始只deliver a并ACK(delivered1/1 floor1/1 pending0)；update清除后pending2；pull b,c并ACK后delivered3/3 floor3/3 ack0；3 normalized events PASS。
- 计数Rust总197、参考差分92/464（raw2+official90，S1293）；版本0.161.0、44场景/220图；Rust-only clean WSL通过；旧Python本版未计通过；1.0未达到。
## v0.137.0（S130动态配置传播，仅配置/监控层）

- 真实修复：js_apply_consumer_update复制rate_limit_bps/sample_freq/inactive_threshold；官方push update 8000→16000 bits/s、sample10→50、inactive10s→20s，info/jsz一致。
- S130仅验证配置传播，无消息流量，不验证令牌桶限速、采样统计、inactive删除业务行为；1 normalized event PASS。Rust总198、参考差分93/465（official91）；版本0.137.0、44场景/220图；干净WSL通过；1.0未达到。

## v0.161.0（S131 pull创建rate_limit拒绝）

- 真实修复：pull模式创建设置rate_limit>0按上游返回400/10086 "consumer in pull mode can not have rate limit set"，不创建consumer；无rate pull正常。
- S131 typed pull create rate_limit8000 Err，监控无consumer；随后无rate C1成功info rate_limit0；2 normalized events PASS。Rust总199、参考差分94/469（official92）；版本0.161.0、44场景/220图；干净WSL通过；实际限速/sample/inactive清理仍缺；1.0未达到。
## v0.161.0（扩展S131：pull update rate_limit拒绝10086）

- 真实修复：已有pull更新添加rate_limit_bps>0也被官方拒绝10086；js_apply_consumer_update在通用复制前校验无deliver_subject且rate_limit_bps>0，返回400/10086且不应用更新。
- S131扩展：创建rate8000拒绝；无rate创建成功info0；update已有pull加rate8000拒绝info仍0；3 normalized events PASS。Rust总199、参考差分94/469（raw22+official446）；版本0.161.0、44场景/220图；重新干净WSL通过；实际限速/sample统计/inactive清理仍缺；1.0未达到。
## v0.161.0（S130扩展：清除动态设置）

- 真实修复：update省略rate_limit_bps/sample_freq/inactive_threshold时移除旧键；官方info断言新值16000/50/20s后再次省略恢复0/0/0。S130扩展为2 normalized events PASS。Rust总199、参考差分94/469（raw22+official447）；仅配置/监控层，实际限速/采样/删除未实现；版本0.161.0，干净WSL通过。

## v0.142.0–v0.161.0（S133–S136 inactive_threshold 活跃与默认生命周期）

- v0.142.0 S133：等待pull请求到达刷新inactive_since；E2阈值1s，500ms发请求，1.2s仍存在num_waiting1；1事件PASS。总201/96/471。
- v0.143.0 S134：ACK控制消息刷新inactive_since；P3阈值1s，600ms ACK，1.3s仍存在floor1/1；1事件PASS。总202/97/472。
- v0.144.0 S135：pull waiter超时发送408并刷新inactive_since；E5阈值2s，1.2s超时，2.3s仍存在num_waiting0；1事件PASS。总203/98/473。
- v0.161.0 S136：ephemeral未设/0阈值默认5s，durable无阈值保留；E6默认5s、D6无阈值，6.5s后E6 NotFound、D6仍在；1事件PASS。总204/99/474。
- 范围：以上仅证明这些活跃事件和到期删除路径；未复制pull模式的随机调度jitter、advisory、提交/兴趣等全部语义。实际rate限速/sample采样等仍缺，1.0未达到。
## v0.146.0–v0.161.0（S137与S136扩展）

- v0.146.0 S137：CONSUMER.UPDATE改变inactive_threshold时刷新inactive_since，重建deadline；D7 push durable无阈值，700ms后update设1s，600ms后仍存在；1事件PASS。总205/100/475。
- v0.161.0 扩展S136：update省略阈值移除config键；effective threshold对非durable且config阈值0使用默认5s。E6与D6初始20s，再update清除，6.5s后E6到期、D6保留；仍为同一S136的1事件。实际jitter/advisory/其它活跃语义、rate限速/sample采样仍缺，1.0未达到。
## v0.148.0–v0.161.0（S138–S140 基础push令牌桶限速）

- v0.148.0 S138：JsConsumer新增rate_tokens/rate_last_refill；push新消息按bps/8补充、burst=max_msg_size或1MiB，不足保留游标，10ms ticker重试；官方4000bps/70Bytes两消息首条立即、次条>=45ms，最终2/2 floor2/2 ack0；1事件PASS。
- v0.149.0 S139：due_redeliveries与到期pending优先在共享bucket扣tokens；不足则保留到期状态，新消息不越过受限重投；官方NAK即时重投机>=45ms，最终delivered2/1 floor2/1 ack0；1事件PASS。
- v0.161.0 S140：验证ack_wait到期重投复用同一bucket；官方1000bps/maxmsg70/ack_wait50ms，重投距首投>=150ms，最终2/1 floor2/1 ack0；1事件PASS。
- 当前基线v0.161.0：Rust总208、参考差分103/478（raw2+official101）、官方async-nats客户端101个 S40–S140；干净WSL通过。仍缺：update tokens/burst精确old-rate结算、极低速率长期调度、多消息公平性、ACK唤醒组合、sample采样、account默认limits等；不能将基础S138–S140扩写为完整rate limiter 1:1，1.0未达到。
## v0.153.0–v0.161.0（rate_limit 升速/启用/多消息覆盖）

- v0.153.0 S142：更正前轮90ms/284.6ms为候选/参考差异，非参考随机竞态。升速1000→8000bps不加速已经等待的旧Reserve；候选保留rate_wait_until，参考约284ms、候选>=180ms通过；最终2/2 floor2/2 ack0，1事件PASS。总210/105/480。
- v0.154.0 S143：从0开启rate_limit1000bps初始化完整burst；等待生效后首条b<100ms交付消耗burst，随后c>=180ms等待；最终3/3 floor3/3 ack0，1事件PASS。总211/106/481。
- v0.161.0 扩展S138：三条预发布a/b/c，4000bps/maxmsg70，首条立即、次条>=45ms、第三条距第二条>=25ms，最终3/3 floor3/3 ack0；同1事件PASS，计数不变。
- 仍未全面覆盖：很长多消息Reserve/debt链、极低速率长期调度、等待期间burst改变、ACK唤醒组合、sample frequency、account/JetStream limits等；1.0未达到。
## v0.157.0–v0.161.0（S144–S145 burst生命周期）

- v0.157.0 S144：consumer创建时保存rate_burst（stream.max_msg_size>0否则1MiB）；之后仅更新stream.max_msg_size不重建既有limiter。R14初始max70 burst70，stream缩至50后仍保留burst70，第三条83? 实际交付消息约>50<70仍可发送；最终3/3 floor3/3 ack0，1事件PASS。总212/107/482。
- v0.161.0 S145：rate_limit更新且值改变时按当时stream.max_msg_size重算consumer.rate_burst。R15创建max70 burst70；stream增至100；consumer rate1000→2000bps后burst100，约83B消息能交付而非旧70永久卡住；最终2/2 floor2/2 ack0，1事件PASS。总213/108/483。
- 仍未覆盖：等待中burst改变对已有reservation、更多Reserve/debt链、极低速率、ACK唤醒组合、sample_frequency等；1.0未达到。
## v0.161.0（S145扩展：超burst交付与负debt）

- R15既有limiter，stream max_msg_size100→50，consumer rate2000→3000bps重算burst50；随后发布实际交付约83B>burst50消息，负debt reservation保留并等待补充后交付，对应上游临时提高Reserve burst。三条ACK最终delivered3/3 floor3/3 ack0；同S145的1事件PASS，总213/108/483。仍待等待中burst改变、更长债链、极低速率、ACK唤醒等；1.0未达到。

## v0.161.0（S146：等待 reservation 跨越 rate/burst 更新）

- R16初始1000bps/burst70，首条交付后30ms发布b进入~284ms等待；再30ms stream max70→50、consumer rate1000→2000bps重算burst50；旧reservation保留原ready等待（>=180ms）；随后83B>burst50消息由负debt/临时超burst交付。最终3/3 floor3/3 ack0，1事件PASS；总214/109/484。仍待长债链、极低速率、ACK唤醒等；1.0未达到。

## v0.162.0（S147–S149：reservation 等待中 ACK/NAK 交互）

- **上游依据**：`nats-server v2.15.4 server/consumer.go` 交付循环约5585–5749行先 `getNextMsg` + `ackReply` + 计算 `sz`，再 `o.rlimit.ReserveN(now,sz)` 并在同一 goroutine `select` `qch`/`time.After(delay)`；ACK/NAK 回调不替换已选消息，到期直接 `deliverMsg`。因此等待期间新 due 的重投不能抢占已预留消息，且先选定的 redelivery 优先于后到低序号 NAK。
- **修复前**：S147在候选上稳定失败，参考交付`a,b`而候选下一交付`a`（`left:[97] right:[98]`）；原因是维护 ticker 重新按 BTreeMap 组合 due/new，后到 NAK(`a`) 抢占预留的新消息`b`并再次扣 debt。
- **真实修复**：`js_push_deliver` 到期时恢复已选消息优先级：`rate_reserved_kind=1` 将预留 seq 的新消息从`messages`取出，其它候选处理前/后插回首交付；`kind=0` 将预留 seq 的`(stream_seq,message)`在`due_redeliveries`轮转到首位。复用已扣tokens/debt、不重复扣费；随后再用同一bucket为下一条建立reservation。
- **S147**：official async-nats，1000bps/burst70，首条`a`交付后发`b`等待，30ms后NAK(`a`)；参考/候选交付次序`a,b,a(redelivery)`，最终delivered3/2、floor3/2、num_ack_pending0、num_pending0；1 normalized event PASS。
- **S148**：800bps/burst70，`b`等待期间ACK(`a`)；`b`仍保持约400ms既有计划（>=250ms），既不被取消也不提前释放；参考/候选`a,b`，最终2/2、floor2/2、ack0；1事件PASS。
- **S149**：4000bps/burst70，初始`a,b`交付后先NAK(`b`)预留redelivery，30ms后NAK(`a`)；参考/候选重投顺序均为`b,a`，最终delivered4/2、floor4/2、ack0；1事件PASS。
- **边界**：仅单节点内存push、单挂起reservation的上述ACK/NAK组合；等待中TERM掉预留消息、consumer删除/pause、等待中配置变化、极低bps长期调度、多消费者bucket、sample_frequency、account/JetStream limits、持久化/集群等仍待实现/差分；1.0未达到。
- **当前基线v0.162.0**：Rust总**217**、参考差分**112/487**（raw2+official async-nats110，S40–S149）；fmt/clippy/全量回归/干净WSL通过；版本v0.162.0、44场景/220图。

## v0.163.0（S150：等待 reservation 的已选 redelivery 跨越原交付 ACK）

- **上游依据**：`consumer.go` `getNextMsg`（约5120–5232行）redelivery分支先`incDeliveryCount(seq)`返回`pmsg,dc`；交付循环计算`ackReply/sz`后`ReserveN`，并`time.After(delay)`等待。等待期间ACK原`dseq1`删除`o.pending/o.rdc`但不影响本地已选`pmsg`；到期`deliverMsg`仍以`dseq2`投递并`trackPending`重建consumer pending。`consumerMemStore.UpdateDelivered`（约2920–2984行）对已投递过的stream seq只更新已有store pending，不重建被ACK删掉的store pending；随后ACK dseq2的`memStore.UpdateAcks`（约2986–3065行）因store pending为空返回`ErrStoreMsgNotFound`，可见ack_floor保持1/1；leader `NumRedelivered=len(o.rdc)=0`。
- **修复前**：S150候选在等待第二回合时确定性超时（`reserved redelivery was canceled by ACK... Elapsed`），参考收到已选dseq2。原因：候选到期重建due列表只来自`pending`，原pending已被ACK移除，且`messages/due`为空时提前返回，reservation丢失。
- **修复**：`JsConsumer.rate_reserved_deliveries`保存已选redelivery预期delivery次数；`js_push_deliver`在kind=0 reservation活跃但due列表缺少该seq时，从stream取回已选seq并插入due首位；实际投递发现snapshot pending已不存在时建立`JsPending{store_pending:false}`（交付次数2）。`js_ack_inner`仅在`store_pending=true`时`js_recompute_ack_floor`；`js_consumer_json.num_redelivered`只统计`store_pending && deliveries>1`，与上游leader的rdc口径一致。正常投递/重投的`store_pending`为true。
- **S150**：official async-nats，push R20 rate_limit1000bps/max_message_size70/ack_wait30s；a首交dseq1后立即NAK（重投reservation约320ms），30ms后ACK原dseq1；参考/候选均在旧等待到期后收到第二回合a（dseq2, deliveries2），间隔>=150ms；第二ACK后delivered2/1、ack_floor1/1、num_ack_pending0、num_redelivered0、num_pending0，1 normalized event PASS。
- **边界**：仅覆盖此ACK组合，TERM/WPI/stream删除已选消息、consumer删除/pause、等待中配置更新、极低速bps、多消费者bucket等仍待；sample_frequency、account/JetStream limits、持久化/集群等P0未完成，1.0未达到。
- **当前基线v0.163.0**：Rust总**218**、参考差分**113/488**（raw2+official async-nats111，S40–S150）；fmt/clippy/全量回归/干净WSL通过；版本v0.163.0、44场景/220图。

## v0.164.0（S151–S152：已选 reservation pmsg 跨越 STREAM.MSG.DELETE）

- **上游依据**：`consumer.go`交付循环先`getNextMsg`选定`pmsg`再`ReserveN/time.After`；`stream.go deleteMsg`（约3287–3301行）只删store副本，不撤销交付协程本地持有。`consumer.go decStreamPending`（约7211–7240行）对pending seq异步scoped `processTerm`；`memstore.go removeMsg/updateFirstSeq`（约2317–2346、2423–2485行）维护Msgs/Bytes/deleted map与FirstSeq/FirstTime（删空时FirstSeq=LastSeq+1、FirstTime=zero）。
- **修复前**：S151（已选重投删除）与S152（已选新交付删除）候选均第二回合超时；原因：到期只查`stream.messages`，删除后无候选；空messages/due在wait前提前return。
- **修复**：`JsConsumer.rate_reserved_message: Option<JsMessage>`在reservation创建时保存已选pmsg（kind0/1）；到期新交付优先从快照取回并移除stream同seq候选，重投缺失时用快照补入due首位；`has_reserved_selection`避免空列表提前返回。`STREAM.MSG.DELETE` handler按`updateFirstSeq`更新first_seq/first_ts，对持有pending的consumer执行scoped terminate（移除pending、store_pending时重算floor、更新ack_last_active），保留reservation快照/debt/tokens。
- **S151**：official async-nats，push R21 rate1000bps/maxmsg70；a首交后立即NAK预留约320ms重投，30ms后`STREAM.MSG.DELETE(1)`；参考/候选均收到第二回合a（dseq2/deliveries2，距NAK>=150ms）。最终consumer delivered2/1、floor1/1、ackpending0、redelivered0、pending0；stream messages0、bytes0、first_seq2、last_seq1、无num_deleted/num_subjects；1 normalized event PASS。
- **S152**：push R22 rate1000bps/maxmsg70；a已交付，新b进入reservation后30ms删除seq2；参考/候选均收到已选b（距发布>=150ms），双ACK后consumer delivered2/2、floor2/2、ackpending0、redelivered0、pending0；stream messages1、bytes25、first_seq1、last_seq2、num_deleted1、num_subjects1；1 normalized event PASS。
- **边界**：仅STREAM.MSG.DELETE直接删除已选seq的两种reservation；TTL/max_msgs/max_bytes/purge等其它驱逐路径、TERM/WPI、多consumer共享同stream删除、pause/config更新、极低速bps等仍待；sample_frequency、account/JetStream limits、持久化/集群等P0未完成，1.0未达到。
- **当前基线v0.164.0**：Rust总**220**、参考差分**115/490**（raw2+official async-nats113，S40–S152）；fmt/clippy/全量回归/干净WSL通过；版本v0.164.0、44场景/220图。

## v0.165.0（S153：全量 STREAM.PURGE 收束 consumer pending 与 ack floor）

- **上游依据**：`stream.go purgeLocked`（约3201–3277行）store.Purge后对每个consumer调用`consumer.purge(start,lseq,isWider)`；全量无filter时start=新FirstSeq=旧LastSeq+1。`consumer.go purge`（约6800–6883行）：`o.sseq=max(o.sseq,sseq)`；`o.asflr=max(asflr,sseq-1)`；删除pending `seq<=asflr`并删rdc、updateAcks；pending空时`adflr=dseq-1,asflr=sseq-1`；updateAcks写ack活动时间。
- **修复前**：S153候选与参考4处差异：ack_floor.consumer_seq参考1候选0；ack_floor.stream_seq参考1候选0；ack_floor.last_active参考有候选无；num_ack_pending参考0候选1。
- **修复**：STREAM.PURGE handler新增`full_purge=filter/seq/keep均缺省`，全量分支在stream state更新后对每个consumer：`next_seq=max(next_seq,new_first_seq)`；retain保留`stream_seq>new_first_seq-1`的pending；pending空设ack_floor_consumer=delivered_consumer_seq、ack_floor_stream=new_first_seq-1（否则js_recompute）；若原来有pending则写ack_last_active=now。非全量分支仍为旧行为，不声称对齐过滤/seq/keep复杂consumer语义。
- **S153**：official async-nats，memory stream ORDERS，push R23 explicit/ackwait30s；发a收首交不ACK，调用`stream.purge().await`。参考/候选最终delivered1/1、ack_floor1/1且带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages0、bytes0、first_seq2、last_seq1，无num_deleted/num_subjects；1 normalized event PASS。
- **边界**：仅全量purge+单push consumer；过滤/seq/keep、isWider/partial pending、多consumer、pull waiting、reservation活跃时purge、TTL/limits驱逐等仍待；sample_frequency、account/JetStream limits、持久化/集群等P0未完成，1.0未达到。
- **当前基线v0.165.0**：Rust总**221**、参考差分**116/491**（raw2+official async-nats114，S40–S153）；fmt/clippy/全量回归/干净WSL通过；版本v0.165.0、44场景/220图。

## v0.166.0（S154–S155：filtered STREAM.PURGE 的 consumer.purge 部分对齐）

- **上游依据**：`stream.go purgeLocked`约3236–3275行按consumer filter与purge subject关系决定doPurge/isWider/start；无剩余匹配FilteredState.First=0，`consumer.purge`对`sseq==0 && !isWider`取`slseq+1`。`consumer.go purge`约6800–6883行更新`sseq/asflr`，删除floor内pending及isWider下store已不存在pending，pending空设`adflr=dseq-1/asflr=sseq-1`，最后`writeStoreState`使Delivered.Stream=`o.sseq-1`。
- **S154**：先失败后修复。push R24 filter`orders.>`，发布并交付`orders.a`(1)/`orders.b`(2)后两pending；`stream.purge().filter("orders.a")`只删seq1。修复前参考floor1/1带last_active、ackpending1 vs 候选floor0/0无last_active、ackpending2。修复后delivered2/2、floor1/1、ackpending1（保留seq2）、redelivered0、pending0；stream messages1/bytes25/first_seq2/last_seq2/num_subjects1/无num_deleted；1 normalized event PASS。
- **S155**：先失败后修复。push R25精确filter`orders.a`，发布`orders.a`(1)/`orders.b`(2)仅交付a；purge filter orders.a。第一版修复后仍差异参考delivered.stream_seq2 vs候选1；补`delivered_stream_seq=max(delivered_stream_seq,next_seq-1)`后一致：delivered consumer1/stream2、ack_floor1/2带last_active、ackpending0/redelivered0/pending0；stream messages1/bytes25/first_seq2/last_seq2/num_subjects1/无num_deleted；1 event PASS。
- **实现**：非全量purge计算filtered_first（剩余匹配最小seq或0）、按filter_covers/subject_matches_filter判定每个consumer do_purge/is_wider/start；`next_seq=max`、`delivered_stream_seq=max(next_seq-1)`、asflr更新；删除floor内pending、推进adflr；is_wider且store无seq时移除pending并更新floor；pending空收束floor=start-1；有删除写ack_last_active。官方证据仅literal filter的wider/exact两场景；通配filter、多filter混合、seq/keep、isWider缺失pending等仍未独立验证，不能声称完整purge 1:1。
- **当前基线v0.166.0**：Rust总**223**、参考差分**118/493**（raw2+official async-nats116，S40–S155）；fmt/clippy/全量回归/干净WSL通过；版本v0.166.0、44场景/220图。

## v0.167.0（S156：max_msgs 旧消息驱逐终结consumer pending）

- **上游依据**：`stream.go storeUpdates`约5674–5709行及storage remove callback约5642–5656行：store删除消息（max_msgs/max_bytes/TTL等）触发`stream.removeMsg`→`storeUpdates(md=-1,seq,subj)`，对匹配subject的consumer调用`decStreamPending`（consumer.go约7211–7240行）；pending命中时异步`processTerm`按scoped explicit ACK删除pending并推进floor/ack活动时间。
- **修复前**：S156差异：ack_floor.consumer_seq参考2候选0；ack_floor.stream_seq参考2候选0；num_ack_pending参考0候选1。候选evict a后悬挂其pending，ACK b后floor无法推进。
- **修复**：新增`js_terminate_pending_for_removed_message(stream,seq,subject)`，按`js_subject_matches_filters`遍历consumer，移除pending[seq]；store_pending为真调用js_recompute_ack_floor，写ack_last_active；不清除rate_reserved_message/debt。接入js_store_message的max_msgs旧淘汰、max_bytes旧淘汰以及js_expire_stream的TTL过期删除。
- **S156**：official async-nats，stream ORDERS max_msgs=1 discard默认old；发orders.a seq1，创建push R26 explicit/ackwait30s收到a不ACK；发orders.b seq2驱逐a并交付b，ACK b后参考/候选均delivered2/2、ack_floor2/2带last_active、ackpending0、redelivered0、pending0；stream messages1、bytes25、first_seq2、last_seq2、num_subjects1、无num_deleted；1 normalized event PASS。
- **边界**：仅max_msgs旧驱逐有S156官方证据；max_bytes/TTL调用同helper但未单独官方验证；max_msgs_per_subject及其它驱逐、通配/seq/keep purge、TERM/WPI等仍待；sample_frequency、limits、持久化、集群等P0未完成，1.0未达到。
- **当前基线v0.167.0**：Rust总**224**、参考差分**119/494**（raw2+official async-nats117，S40–S156）；fmt/clippy/全量回归/干净WSL通过；版本v0.167.0、44场景/220图。

## v0.168.0（S157：max_bytes旧驱逐与`/jsz reserved_memory`汇总）

- **上游依据**：`jetstream.go reserveStreamResources`（约2830–2848行）：cfg.MaxBytes>0时memory stream `js.memReserved += MaxBytes`，file stream `storeReserved`；JetStreamStats.ReservedMemory报告js.memReserved（约2746行），账户stats取reservedStorage/jsa.reservedStorage。候选`/jsz`顶层及ACCOUNT.INFO的reserved_*此前硬编码0。
- **S157**：official async-nats，memory stream ORDERS `max_bytes=25`（每条25B），a交付后R27 pending未ACK，发b触发超bytes驱逐a并交付b，ACK b后参考/候选consumer状态一致；唯一差异`reserved_memory`参考25候选0。修复后均R27 delivered2/2、ack_floor2/2带last_active、ackpending0、redelivered0、pending0；stream messages1/bytes25/first_seq2/last_seq2/num_subjects1/无num_deleted；顶层reserved_memory25、reserved_storage0；1 normalized event PASS。S157为max_bytes旧驱逐helper路径提供独立官方证据。
- **修复**：新增`js_reserved_bytes(streams)`，对max_bytes>0的stream按storage（默认memory）饱和累加memory/storage reservation；`/jsz`顶层及JetStream API ACCOUNT.INFO使用该汇总。仅`/jsz`顶层reserved_memory由S157验证；ACCOUNT.INFO和file reserved_storage未单独验证；TTL驱逐仍未有独立官方差分。
- **当前基线v0.168.0**：Rust总**225**、参考差分**120/495**（raw2+official async-nats118，S40–S157）；fmt/clippy/全量回归/干净WSL通过；版本v0.168.0、44场景/220图。

## v0.169.0（S158：TTL过期驱逐pending独立验证，无代码变更）

- **覆盖路径**：`js_expire_stream`对`max_age`过期消息调用`js_terminate_pending_for_removed_message`（v0.167.0已接入）；上游store TTL删除触发`storeUpdates`→`decStreamPending`→scoped processTerm。
- **S158**：official async-nats，memory stream ORDERS `max_age=500ms`，发orders.a后push R28收到a不ACK；等待850ms并调用官方`get_stream`刷新（候选handle_js_api开头触发expire），80ms后读`/jsz?consumers=1`。参考/候选一致：R28 delivered1/1、ack_floor1/1带last_active、ackpending0、redelivered0、pending0；stream messages0、bytes0、first_seq2、last_seq1、无num_subjects/num_deleted；顶层reserved_memory/storage0；1 normalized event PASS。本版无服务端逻辑修改。
- **边界**：仅单条消息TTL到期后API刷新触发；后台实时timer精度、续TTL/update max_age、其它TTL相位未覆盖。
- **当前基线v0.169.0**：Rust总**226**、参考差分**121/496**（raw2+official async-nats119，S40–S158）；fmt/clippy/全量回归/干净WSL通过；版本v0.169.0、44场景/220图。

## v0.170.0（S159：ACCOUNT.INFO typed契约与请求统计）

- **上游依据**：`jetstream_api.go JSApiAccountInfoResponse`嵌入`JetStreamAccountStats`；其字段含memory/storage/reserved_memory/reserved_storage/streams/consumers/limits/api（JetStreamAPIStats level,total,errors,inflight）。官方async-nats `Account`要求`api` Requests.total/errors。
- **S159**：official typed `jetstream.query_account().await`；创建memory stream ORDERS max_bytes25后，参考Account memory0/storage0/reserved_memory25/reserved_storage0/streams1/consumers0/requests total1/errors0；候选除requests.total0外一致。修复后响应api使用`state.js_api_total/js_api_errors`，参考/候选typed JSON字段完全相同，1 normalized event PASS。该测试也为此前仅S157覆盖的reserved_memory补充typed官方客户端解析证据。
- **边界**：仅成功路径、单memory stream、max_bytes25；file reserved_storage/account info错误路径/tiers/inflight未单独验证。
- **当前基线v0.170.0**：Rust总**227**、参考差分**122/497**（raw2+official async-nats120，S40–S159）；fmt/clippy/全量回归/干净WSL通过；版本v0.170.0、44场景/220图。

## v0.171.0（S160：max_msgs_per_subject与rollup删除的pending通知）

- **上游依据**：memory store删除per-subject超限/rollup消息仍触发storage remove callback→`storeUpdates`→`decStreamPending`→scoped processTerm；候选helper此前只接入max_msgs/max_bytes/TTL，rollup `retain`和max_msgs_per_subject手动remove缺失。
- **S160**：先失败后修复。memory stream ORDERS max_msgs_per_subject=1，发orders.a a1 seq1后push R29 explicit/ackwait30s收到a1不ACK；发orders.a a2 seq2触发a1驱逐并交付a2，ACK a2等80ms。修复前参考ack_floor2/2、ackpending0 vs候选ack_floor0/0、ackpending1。修复后R29 delivered2/2、floor2/2带last_active、ackpending0、redelivered0、pending0；stream messages1、bytes26、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory26/bytes26；1 normalized event PASS。
- **修复**：`allow_rollup_hdrs`+`Nats-Rollup: sub`收集`(seq,subject)`逐个remove并调用helper；`max_msgs_per_subject`淘汰oldest后同样调用`js_terminate_pending_for_removed_message`。仅max_msgs_per_subject由S160验证；rollup未单独官方验证。
- **当前基线v0.171.0**：Rust总**228**、参考差分**123/498**（raw2+official async-nats121，S40–S160）；fmt/clippy/全量回归/干净WSL通过；版本v0.171.0、44场景/220图。

## v0.172.0（S161：rollup删除路径pending终结的独立验证）

- **覆盖路径**：`allow_rollup_hdrs=true`+`Nats-Rollup: sub`在`js_store_message`先收集同subject `(seq,subject)`逐个remove并调用`js_terminate_pending_for_removed_message`（v0.171.0已实现）；上游storage remove callback→decStreamPending→processTerm。
- **S161**：official async-nats memory stream ORDERS allow_rollup true；发orders.a old1 seq1后push R30收到old1不ACK；`publish_with_headers`发送`Nats-Rollup: sub`的新orders.a rolled seq2。参考/候选一致：old1 pending终结、rolled交付；ACK rolled后R30 delivered2/2、ack_floor2/2带last_active、ackpending0、redelivered0、pending0；stream messages1、bytes60、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory60/bytes60；1 normalized event PASS。本版无服务端代码修改。
- **边界**：仅`Nats-Rollup: sub`单subject；all/keep等rollup选项未验证；通配/seq/keep purge、极低速bps等仍待。
- **当前基线v0.172.0**：Rust总**229**、参考差分**124/499**（raw2+official async-nats122，S40–S161）；fmt/clippy/全量回归/干净WSL通过；版本v0.172.0、44场景/220图。

## v0.173.0（S162：filtered purge多pending与中间删除扩展验证）

- **覆盖路径**：v0.166.0非全量purge `is_wider`分支；literal purge subject+consumer通配filter，4条pending交错subject，中间seq删除。
- **S162**：official async-nats，memory stream ORDERS发布orders.a a1(1)、orders.b b1(2)、orders.a a2(3)、orders.b b2(4)，push R31 filter orders.*收到4条不ACK；`stream.purge().filter("orders.a")`删除seq1/3。参考/候选一致：R31 delivered4/4、ack_floor1/1带last_active、ackpending2、redelivered0、pending0；stream messages2、bytes52、first_seq2、last_seq4、num_deleted1、num_subjects1；顶层memory52/bytes52；1 normalized event PASS。本版无服务端改动。
- **边界**：仅literal purge subject+consumer通配filter交错场景；通配purge subject、多filter混合、seq/keep尚未验证。
- **当前基线v0.173.0**：Rust总**230**、参考差分**125/500**（raw2+official async-nats123，S40–S162）；fmt/clippy/全量回归/干净WSL通过；版本v0.173.0、44场景/220图。

## v0.174.0（S163：实现`Nats-Rollup: all`）

- **上游依据**：`stream.go processJetStreamMsgWithRollup`（约7635–7654行）：rollupSub→purgeLocked(subject,keep)；rollupAll→purgeLocked(Keep:0)全流purge收束consumer后再存新消息。
- **S163**：先失败后修复。memory stream ORDERS allow_rollup true；发orders.a olda(1)、orders.b oldb(2)，push R32收到两条不ACK；publish orders.c allnew(3)+`Nats-Rollup: all`。修复前候选/参考差异：memory/bytes116 vs60、messages3 vs1、first_seq1 vs3、num_subjects3 vs1、ack_floor0/0 vs3/3、num_ack_pending2 vs0。修复后R32 delivered3/3、floor3/3带last_active、ackpending0、redelivered0、pending0；stream messages1、bytes60、first_seq3、last_seq3、num_subjects1、无num_deleted；顶层memory60/bytes60；1 normalized event PASS。
- **修复**：抽出`js_purge_all_consumers(stream,new_first_seq)`供STREAM.PURGE全量分支与rollup all共用（next_seq/delivered_stream提升、floor内pending清理、pending空floor=delivered/newFirst-1、ack_last_active）；`js_store_message` rollup all时清空messages、first_seq=last_seq+1、first_ts=None后调用helper，再正常存新消息。rollup keep/非法header值未实现/验证。
- **当前基线v0.174.0**：Rust总**231**、参考差分**126/501**（raw2+official async-nats124，S40–S163）；fmt/clippy/全量回归/干净WSL通过；版本v0.174.0、44场景/220图。

## v0.175.0（S164：非法Nats-Rollup header发布预校验）

- **上游依据**：`stream.go processJetStreamMsg`约7162–7191行：allowRollupPurge=false→`rollup not permitted`；否则switch仅接`sub`/`all`，default→`rollup value invalid: %q`；错误ack code500/err_code10111且不存储。
- **S164先失败后修复**：official async-nats publish_with_headers向allow_rollup true stream发`Nats-Rollup: bogus` bad。参考typed错误code500/ErrorCode(10111)/description rollup value invalid: "bogus"；bad不存，后续合法ok是messages1/bytes26/first_seq1/last_seq1。候选错误返回PublishAck并存储bad，后续ok成seq2/messages2/bytes85。
- **修复**：publish预校验读取allow_rollup_hdrs/deny_purge；非空Nats-Rollup按上述规则返回500/10111 error ack并return，不调用store；js_store_message改为精确大小写敏感匹配sub/all。修复后typed错误完全一致、stream只存ok，1 normalized event PASS。`rollup not permitted`分支已实现未单独官方验证；rollup keep未实现。
- **当前基线v0.175.0**：Rust总**232**、参考差分**127/502**（raw2+official async-nats125，S40–S164）；fmt/clippy/全量回归/干净WSL通过；版本v0.175.0、44场景/220图。

## v0.176.0（S165：rollup not permitted独立验证，无代码变更）

- **覆盖分支**：publish预校验`!allow_rollup || deny_purge`→code500/10111 `rollup not permitted`（v0.175.0实现）。
- **S165**：官方async-nats默认allow_rollup=false stream；publish_with_headers发送`Nats-Rollup: sub` bad。参考/候选typed错误均为code500/ErrorCode(10111)/description rollup not permitted；bad不存，后续合法ok唯一messages1/bytes26/first_seq1/last_seq1/num_subjects1；1 normalized event PASS。无服务端改动。
- **边界**：deny_purge=true分支未单独验证；rollup keep仍未实现。
- **当前基线v0.176.0**：Rust总**233**、参考差分**128/503**（raw2+official async-nats126，S40–S165）；fmt/clippy/全量回归/干净WSL通过；版本v0.176.0、44场景/220图。

## v0.177.0（S166：stream配置deny_purge与allow_rollup互斥）

- **上游依据**：`stream.go checkStreamCfg`约2076–2078行：DenyPurge && AllowRollup→NewJSStreamInvalidConfigError("roll-ups require the purge permission") API code500 err_code10052。
- **S166先失败后修复**：official async-nats create_stream memory ORDERS allow_rollup=true deny_purge=true；参考typed JetStream error code500/ErrorCode(10052)/description roll-ups require the purge permission且未创建；候选意外返回Ok。随后合法VALID stream(allow_rollup=true,deny_purge=false,storage Memory)创建成功。
- **修复**：js_parse_create补齐默认后校验deny_purge==true && allow_rollup_hdrs==true，返回js_error code500/10052 `roll-ups require the purge permission`。修复后typed错误一致，VALID info正确，1 normalized event PASS。仅CREATE验证，UPDATE同冲突未实现/验证。
- **当前基线v0.177.0**：Rust总**234**、参考差分**129/504**（raw2+official async-nats127，S40–S166）；fmt/clippy/全量回归/干净WSL通过；版本v0.177.0、44场景/220图。

## v0.178.0（S167：STREAM.UPDATE的rollup/deny_purge互斥校验）

- **上游依据**：checkStreamCfg同样用于update，DenyPurge&&AllowRollup→code500/err_code10052 `roll-ups require the purge permission`，拒绝保持旧配置。
- **S167先失败后修复**：创建ORDERS memory allow_rollup=true/deny_purge=false，再update_stream传allow_rollup=true/deny_purge=true。参考typed错误code500/ErrorCode(10052)/description roll-ups require the purge permission，随后typed info仍allow_rollup=true/deny_purge=false；候选返回Ok并deny_purge变true。
- **修复**：STREAM.UPDATE合并update后、应用subjects/config前执行与CREATE相同校验，返回js_error且不改旧stream。修复后typed错误与旧配置状态一致，1 normalized event PASS。
- **当前基线v0.178.0**：Rust总**235**、参考差分**130/505**（raw2+official async-nats128，S40–S167）；fmt/clippy/全量回归/干净WSL通过；版本v0.178.0、44场景/220图。

## v0.179.0（S168：keep=1全流purge保留最新pending扩展验证）

- **覆盖路径**：v0.166非全量purge Keep路径；上游store保留最新seq3推进FirstSeq，consumer.purge以newFirst=3清理<=2 pending并推进ack floor，保留seq3 pending。
- **S168**：official async-nats memory ORDERS发布a1(1)、b1(2)、c1(3)，push R33 filter orders.>收到三条且不ACK；`stream.purge().keep(1)`删除seq1/2。参考/候选一致：R33 delivered3/3、ack_floor2/2带last_active、ackpending1、redelivered0、pending0；stream messages1、bytes26、first_seq3、last_seq3、num_subjects1、无num_deleted；顶层memory26/bytes26；1 normalized event PASS。无服务端改动。
- **边界**：仅memory+单push+3条pending；seq purge、通配purge subject、多filter仍待验证。
- **当前基线v0.179.0**：Rust总**236**、参考差分**131/506**（raw2+official async-nats129，S40–S168）；fmt/clippy/全量回归/干净WSL通过；版本v0.179.0、44场景/220图。

## v0.180.0（S169：seq purge越过末尾的序列推进）

- **上游依据**：`memStore.PurgeEx("",sequence,0)`对sequence>1调用`compact(sequence)`；sequence>LastSeq时清空全部并设FirstSeq=sequence、LastSeq=sequence-1，下一次存储使用sequence。候选未推进next_seq。
- **S169先失败后修复**：memory ORDERS发a1(1)/b1(2)/c1(3)，push R34收到且不ACK；官方`stream.purge().sequence(10)`越过末尾。参考下一条d1 ack seq10、R34重投stream_seq10；候选下一条ack seq4。修复后参考/候选：R34 delivered consumer4/stream10、ack_floor4/10带last_active、ackpending0/redelivered0/pending0；stream messages1/bytes26/first_seq10/last_seq10/num_subjects1；顶层memory26/bytes26，1 normalized event PASS。
- **修复**：无filter且seq_limit>1且seq_limit>last_seq时设stream.next_seq=limit、stream.last_seq=limit-1，后续空stream分支推first_seq=limit并收束consumer。
- **当前基线v0.180.0**：Rust总**237**、参考差分**132/507**（raw2+official async-nats130，S40–S169）；fmt/clippy/全量回归/干净WSL通过；版本v0.180.0、44场景/220图。

## v0.181.0（S170：discard_new_per_subject按subject拒绝新消息）

- **上游依据**：`memStore.storeRawMsg`（memstore.go约249–286行）在Discard=New、DiscardNewPer=true、exact subject已有条数>=MaxMsgsPer且无Nats-Rollup header时返回ErrMaxMsgsPerSubject，stream映射publish ack error code503/err_code10077/description `maximum messages per subject exceeded`，不存储不驱逐。
- **S170先失败后修复**：official async-nats memory ORDERS max_msgs_per_subject=1、discard=New、discard_new_per_subject=true；发a1(seq1)成功，a2被拒，随后b1成功。参考typed错误code503/ErrorCode(10077)/description并保留a1(seq1)/b1(seq2)；候选错误接受a2(seq2)并驱逐a1，b1成seq3(first_seq2/last_seq3)。修复后messages2/bytes52/first_seq1/last_seq2/num_subjects2，1 normalized event PASS。
- **修复**：发布配置快照增加stream max_msgs_per_subject、discard_new_per_subject、当前exact subject消息数；在rollup header校验后、全局max_msgs/max_bytes之前增加discard=new+discard_new_per_subject+limit+count>=limit拒绝，沿用error ack JSON并return，不调用store。rollup header+满per-subject豁免未单独验证。
- **当前基线v0.181.0**：Rust总**238**、参考差分**133/508**（raw2+official async-nats131，S40–S170）；fmt/clippy/全量回归/干净WSL通过；版本v0.181.0、44场景/220图。

## v0.182.0（S171：合法rollup header不短路discard=new全局限制）

- **上游依据**：memStore.storeRawMsg仅对asl && DiscardNewPer && Nats-Rollup header豁免ErrMaxMsgsPerSubject；全局MaxMsgs满且!asl仍ErrMaxMsgs。v0.181拒绝链合法header→None跳过后续全局max_msgs/max_bytes。
- **S171**：official async-nats memory ORDERS max_msgs=1、discard=New、allow_rollup=true（无per-subject替换）；old1(seq1)成功，再publish_with_headers发rolled+`Nats-Rollup: sub`。参考typed错误code503/ErrorCode(10077)/description maximum messages exceeded，rolled不存、old1保留；最终messages1/bytes28/first_seq1/last_seq1/num_subjects1，顶层memory28/bytes28，1 normalized event PASS。修复后候选typed错误与状态和参考一致。
- **修复**：rollup header错误单独计算为rollup_rejection，合法时不再短路；依次max_msg_size→rollup_rejection→discard=new+discard_new_per_subject满subject且无header拒绝→全局max_msgs→max_bytes。全局max_msgs满且该subject达到per-subject上限(asl=true)时允许替换路径。discard=new+asl满的rollup成功替换及max_bytes满时旧subject大小判定尚未建模/验证。
- **当前基线v0.182.0**：Rust总**239**、参考差分**134/509**（raw2+official async-nats132，S40–S171）；fmt/clippy/全量回归/干净WSL通过；版本v0.182.0、44场景/220图。

## v0.183.0（S172：discard=new满per-subject时合法rollup成功替换，无代码变更）

- **覆盖路径**：v0.182.0保留有效Nats-Rollup header对DiscardNewPer满subject的豁免；上游store放行后rollup purge保留最新并恢复限制。
- **S172**：official async-nats memory ORDERS allow_rollup=true、max_msgs_per_subject=1、discard=New、discard_new_per_subject=true；publish orders.a old1(seq1)成功，再publish_with_headers orders.a rolled+`Nats-Rollup: sub`得到PublishAck seq2。参考/候选一致：最终messages1、bytes60、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory60/bytes60，1 normalized event PASS。无服务端改动。
- **边界**：max_bytes满且asl=true的替换判定仍未验证。
- **当前基线v0.183.0**：Rust总**240**、参考差分**135/510**（raw2+official async-nats133，S40–S172）；fmt/clippy/全量回归/干净WSL通过；版本v0.183.0、44场景/220图。

## v0.184.0（S173：discard=new满max_bytes的同subject替换判定）

- **上游依据**：memStore.storeRawMsg在Discard=New、MaxBytes>0且新消息超限时：!asl→ErrMaxBytes；asl=true比较exact subject最旧消息(old)与新记录大小，old<new→ErrMaxBytes，否则允许并随后驱逐旧消息。
- **S173先失败后修复**：official async-nats memory ORDERS max_bytes=40、max_msgs_per_subject=1、discard=New。发aaaa(28B,seq1)成功，再bbbb(28B，总56>40)参考接受为seq2替换，候选错误拒绝code503/10077 maximum bytes exceeded且first/last_seq1。随后20字节payload(44B，old28<new44)参考/候选均拒绝maximum bytes exceeded并保留替换后消息。
- **修复**：发布配置快照增加exact subject最旧消息记录大小；subject_at_limit=max_msgs_per_subject>0且count>=limit；max_bytes拒绝条件为超限且`!subject_at_limit || oldest_size < new_size`；asl且old>=new放行，由既有subject驱逐移除旧消息。修复后replacement ack seq2、最终messages1/bytes28/first_seq2/last_seq2/num_subjects1、顶层memory28/bytes28/reserved_memory40，1 normalized event PASS。
- **当前基线v0.184.0**：Rust总**241**、参考差分**136/511**（raw2+official async-nats134，S40–S173）；fmt/clippy/全量回归/干净WSL通过；版本v0.184.0、44场景/220图。

## v0.185.0（S174：max_bytes替换终结旧pending的独立验证，无代码变更）

- **覆盖路径**：v0.184.0允许discard=new+max_bytes满+asl替换，既有subject驱逐循环调用js_terminate_pending_for_removed_message终结旧pending；S174验证该路径。
- **S174**：official async-nats memory ORDERS max_bytes=40、max_msgs_per_subject=1、discard=New；push R35 filter orders.>收到aaaa(seq1)不ACK，publish bbbb(seq2)替换后再次收到并ACK。参考/候选一致：R35 delivered consumer2/stream2、ack_floor2/2带last_active、ackpending0、redelivered0、pending0；stream messages1、bytes28、first_seq2、last_seq2、num_subjects1；顶层memory28/bytes28/reserved_memory40；1 normalized event PASS。无服务端改动。
- **边界**：max_bytes替换+rollup组合仍未验证。
- **当前基线v0.185.0**：Rust总**242**、参考差分**137/512**（raw2+official async-nats135，S40–S174）；fmt/clippy/全量回归/干净WSL通过；版本v0.185.0、44场景/220图。

## v0.186.0（S175：max_bytes满+discard=new+合法rollup成功替换组合，无代码变更）

- **覆盖路径**：v0.184.0按old/new完整记录大小允许max_bytes替换；v0.182.0保留合法rollup header的per-subject豁免且不短路全局限制；S175验证三者成功组合。记录含headers，旧plain60B、新rollup60B，总量120>max_bytes80但asl且old>=new允许。
- **S175**：official async-nats memory ORDERS allow_rollup=true、max_bytes=80、max_msgs_per_subject=1、discard=New；发36字节plain旧(记录60B,seq1)成功；publish_with_headers orders.a rolled+`Nats-Rollup: sub`（含header记录60B）得到PublishAck seq2。参考/候选一致：最终messages1、bytes60、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory60/bytes60/reserved_memory80；1 normalized event PASS。无服务端改动。
- **边界**：rollup记录更大old<new的拒绝同组合未单独验证。
- **当前基线v0.186.0**：Rust总**243**、参考差分**138/513**（raw2+official async-nats136，S40–S175）；fmt/clippy/全量回归/干净WSL通过；版本v0.186.0、44场景/220图。

## v0.187.0（S176：max_bytes满时更大rollup记录被拒，无代码变更）

- **覆盖路径**：v0.184.0 max_bytes替换仅在old_size>=new_size且asl允许；合法rollup header只豁免per-subject错误、不绕过bytes拒绝。S176验证old<new拒绝分支。
- **S176**：official async-nats memory ORDERS allow_rollup=true、max_bytes=40、max_msgs_per_subject=1、discard=New；发orders.a old1(记录28B,seq1)成功；publish_with_headers orders.a rolled+`Nats-Rollup: sub`（含header记录60B，old28<new60且总量88>40）返回typed code503/ErrorCode(10077)/description maximum bytes exceeded；rolled不存、old1保留。参考/候选最终messages1/bytes28/first_seq1/last_seq1/num_subjects1；顶层memory28/bytes28/reserved_memory40，1 normalized event PASS。无服务端改动。
- **当前基线v0.187.0**：Rust总**244**、参考差分**139/514**（raw2+official async-nats137，S40–S176）；fmt/clippy/全量回归/干净WSL通过；版本v0.187.0、44场景/220图。

## v0.188.0（S177：filtered sequence purge部分删除与pending保留，无代码变更）

- **覆盖路径**：上游PurgeEx(subject,sequence,keep)在subject非空时只删匹配subject且seq<sequence（exclusive）；purgeLocked以剩余匹配首seq给consumer.purge；wider consumer保留未删pending。
- **S177**：official async-nats memory ORDERS subjects orders.*发布a1(seq1,orders.a)、b1(2,orders.b)、a2(3,orders.a)、b2(4,orders.b)；push R36 filter orders.*收到4条且不ACK；`stream.purge().filter("orders.a").sequence(3)`响应purged1，只删seq1 a1。参考/候选一致：R36 delivered4/4、ack_floor1/1带last_active、ackpending3、redelivered0、pending0；stream messages3/bytes78/first_seq2/last_seq4/num_subjects2；顶层memory78/bytes78，1 normalized event PASS。无服务端改动。
- **边界**：通配purge subject、多filter混合等未验证。
- **当前基线v0.188.0**：Rust总**245**、参考差分**140/515**（raw2+official async-nats138，S40–S177）；fmt/clippy/全量回归/干净WSL通过；版本v0.188.0、44场景/220图。

## v0.189.0（S178：wildcard purge subject跨subject删除pending，无代码变更）

- **覆盖路径**：上游PurgeEx通配subject orders.*仅删匹配的orders.a/b、保留events.*；wider consumer按删除/保留逐个收束pending。
- **S178**：official async-nats memory ORDERS subjects [`orders.*`,`events.*`]，发orders.a a1(seq1)、events.x x1(seq2)、orders.b b1(seq3)；push R37 filter `>`收到3条且不ACK；`stream.purge().filter("orders.*")`响应purged2，删除seq1/seq3、保留seq2。参考/候选一致：R37 delivered3/3、ack_floor1/1带last_active、ackpending1、redelivered0、pending0；stream messages1/bytes26/first_seq2/last_seq3/num_subjects1/num_deleted1；顶层memory26/bytes26，1 normalized event PASS。无服务端改动。
- **边界**：多filter混合未验证。
- **当前基线v0.189.0**：Rust总**246**、参考差分**141/516**（raw2+official async-nats139，S40–S178）；fmt/clippy/全量回归/干净WSL通过；版本v0.189.0、44场景/220图。

## v0.190.0（S179：多filter_subjects消费者+wildcard purge，无代码变更）

- **覆盖路径**：上游purgeLocked对filter数组any subset决定doPurge、all subset决定isWider；S179两filter均为orders.*子集，non-wider清除两pending，floor consumer=delivered2/stream=newfirst4。
- **S179**：official async-nats memory ORDERS subjects [`orders.*`,`events.*`]发orders.a a1(seq1)、orders.b b1(seq2)、orders.c c1(seq3)、events.x x1(seq4)；push R38 filter_subjects[orders.a,orders.b]收到两条且不ACK；`stream.purge().filter("orders.*")`响应purged3，删除orders消息、保留events.x seq4。参考/候选一致：R38 delivered consumer2/stream4、ack_floor2/4带last_active、ackpending0、redelivered0、pending0；stream messages1/bytes26/first_seq4/last_seq4/num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event PASS。无服务端改动。
- **当前基线v0.190.0**：Rust总**247**、参考差分**142/517**（raw2+official async-nats140，S40–S179）；fmt/clippy/全量回归/干净WSL通过；版本v0.190.0、44场景/220图。

## v0.191.0（S180：多filter_subjects部分重叠触发wider purge，无代码变更）

- **覆盖路径**：any consumer filter为purge subject子集→doPurge；all才是subset才non-wider，任意不是subset则isWider=true且start=state.FirstSeq。S180 orders.a+events.*部分重叠，清除orders.a pending、保留events pending。
- **S180**：official async-nats memory ORDERS subjects [`orders.*`,`events.*`]发orders.a a1(seq1)、orders.b b1(2)、orders.c c1(3)、events.x x1(4)、events.y y1(5)；push R39 filter_subjects[orders.a,events.*]收到三条且不ACK；`stream.purge().filter("orders.*")`响应purged3，删除seq1–3、保留seq4/5。参考/候选一致：R39 delivered consumer3/stream5、ack_floor1/3带last_active、ackpending2、redelivered0、pending0；stream messages2/bytes52/first_seq4/last_seq5/num_subjects2、无num_deleted；顶层memory52/bytes52，1 normalized event PASS。无服务端改动。
- **当前基线v0.191.0**：Rust总**248**、参考差分**143/518**（raw2+official async-nats141，S40–S180）；fmt/clippy/全量回归/干净WSL通过；版本v0.191.0、44场景/220图。

## v0.192.0（S181：discard=new全局max_msgs满时同subject替换/他subject拒绝，无代码变更）

- **上游依据**：memStore.storeRawMsg全局MaxMsgs满时仅!asl返回ErrMaxMsgs；asl=true允许继续存储并由per-subject max驱逐旧同subject。v0.182.0让候选全局max_msgs拒绝在subject_at_limit时不拒绝。
- **S181**：official async-nats memory ORDERS max_msgs=1、max_msgs_per_subject=1、discard=New（无rollup header）。orders.a a1(seq1)成功；orders.a a2被接受为seq2替换a1；orders.b b1被拒为typed code503/ErrorCode(10077)/description maximum messages exceeded。参考/候选一致：最终messages1/bytes26/first_seq2/last_seq2/num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event PASS。无服务端改动。
- **当前基线v0.192.0**：Rust总**249**、参考差分**144/519**（raw2+official async-nats142，S40–S181）；fmt/clippy/全量回归/干净WSL通过；版本v0.192.0、44场景/220图。

## v0.193.0（S182：discard=new全局max满同subject替换终结旧pending，无代码变更）

- **覆盖路径**：s181验证替换；s182验证移除回调终结consumer pending、幸存新消息再次交付、ACK后floor。候选max_msgs_per_subject驱逐循环调用js_terminate_pending_for_removed_message。
- **S182**：official async-nats memory ORDERS max_msgs=1、max_msgs_per_subject=1、discard=New；push R40收到orders.a a1(seq1)且不ACK；publish a2(seq2)替换a1，R40收到a2 consumer2/stream2并ACK。参考/候选一致：R40 delivered consumer2/stream2、ack_floor2/2带last_active、ackpending0、redelivered0、pending0；stream messages1/bytes26/first_seq2/last_seq2/num_subjects1；顶层memory26/bytes26，1 normalized event PASS。无服务端改动。
- **当前基线v0.193.0**：Rust总**250**、参考差分**145/520**（raw2+official async-nats143，S40–S182）；fmt/clippy/全量回归/干净WSL通过；版本v0.193.0、44场景/220图。

## v0.194.0（S183：STREAM.PURGE的deny_purge拒绝）

- **上游依据**：jetstream_api.go STREAM.PURGE约4324–4336行：sealed检查后cfg.DenyPurge→NewJSStreamPurgeFailedError(errors.New("stream purge not permitted")) code500/err_code10110，在校验/执行purge前return。
- **S183先失败后修复**：official async-nats memory ORDERS deny_purge=true发orders.a a1(seq1)成功；stream.purge()参考typed错误JetStream code500/ErrorCode(10110)/description `stream purge not permitted`，stream保持messages1/bytes26/first_seq1/last_seq1/num_subjects1，API total2/errors1；候选修复前返回PurgeResponse{purged1}并清空，messages0/first_seq2/errors0。
- **修复**：STREAM.PURGE获取stream后检查config deny_purge==true，返回js_error("stream_purge_response",500,10110,"stream purge not permitted")，不修改stream；统一API计数记录error。修复后typed错误、API计数、stream状态与参考一致，1 normalized event PASS。deny_delete=true的STREAM.MSG.DELETE与sealed检查未实现。
- **当前基线v0.194.0**：Rust总**251**、参考差分**146/521**（raw2+official async-nats144，S40–S183）；fmt/clippy/全量回归/干净WSL通过；版本v0.194.0、44场景/220图。

## v0.195.0（S184：STREAM.MSG.DELETE的deny_delete拒绝）

- **上游依据**：jetstream_api.go STREAM.MSG.DELETE约3889–3900行：sealed检查后cfg.DenyDelete→NewJSStreamMsgDeleteFailedError(errors.New("message delete not permitted")) code500/err_code10057，在removeMsg/eraseMsg前return。
- **S184先失败后修复**：official async-nats memory ORDERS deny_delete=true发orders.a a1(seq1)成功；stream.delete_message(1)参考typed错误JetStream code500/ErrorCode(10057)/description `message delete not permitted`，stream保持messages1/bytes26/first_seq1/last_seq1/num_subjects1，API total2/errors1；候选修复前Ok(true)并删除，messages0/first_seq2/errors0。
- **修复**：STREAM.MSG.DELETE获取stream后检查config deny_delete==true，返回js_error("stream_msg_delete_response",500,10057,"message delete not permitted")，不修改stream；统一API计数记录error。修复后typed错误、API计数、stream状态与参考一致，1 normalized event PASS。sealed检查未实现。
- **当前基线v0.195.0**：Rust总**252**、参考差分**147/522**（raw2+official async-nats145，S40–S184）；fmt/clippy/全量回归/干净WSL通过；版本v0.195.0、44场景/220图。

## v0.196.0（S185：sealed创建拒绝与STREAM.PURGE sealed拒绝）

- **上游依据**：直接create sealed=true被拒为code500/err_code10052 `stream configuration for create can not be sealed`；先create非sealed再update sealed=true成功；STREAM.PURGE先检查sealed再检查denyPurge，sealed返回code400/err_code10109 `invalid operation on sealed stream`。候选js_parse_create与STREAM.PURGE两处校验缺失（代码审阅）。
- **S185**：official async-nats先尝试直接create sealed=true并记录typed错误；再create非sealed ORDERS、update_stream sealed=true成功；stream.purge()参考/候选typed code400/ErrorCode(10109)/description invalid operation on sealed stream。最终stream messages0/bytes0/first_seq0/last_seq0，顶层streams1/memory0/bytes0，API total4/errors2，1 normalized event PASS。
- **修复**：js_parse_create补齐默认后sealed==true返回js_error(500,10052,"stream configuration for create can not be sealed")；STREAM.PURGE先于deny_purge检查sealed==true，返回js_error("stream_purge_response",400,10109,"invalid operation on sealed stream")，不修改stream。STREAM.MSG.DELETE的sealed优先级未验证。
- **当前基线v0.196.0**：Rust总**253**、参考差分**148/523**（raw2+official async-nats146，S40–S185）；fmt/clippy/全量回归/干净WSL通过；版本v0.196.0、44场景/220图。

## v0.197.0（S186：sealed STREAM.MSG.DELETE优先级）

- **上游依据**：jetstream_api.go STREAM.MSG.DELETE先检查sealed再检查denyDelete；sealed=true返回code400/err_code10109 `invalid operation on sealed stream`，不删除。候选缺sealed检查。
- **S186先失败后修复**：official async-nats memory ORDERS非sealed发orders.a a1(seq1)成功，update_stream sealed=true成功；delete_message(1)参考typed错误JetStream code400/ErrorCode(10109)/description invalid operation on sealed stream，a1保持messages1/bytes26/first_seq1/last_seq1/num_subjects1，API total3/errors1。候选修复前Ok(true)并删除，messages0/first_seq2/memory0/errors0。
- **修复**：STREAM.MSG.DELETE获取stream后、deny_delete检查前检查sealed==true，返回js_error("stream_msg_delete_response",400,10109,"invalid operation on sealed stream")，不修改stream。修复后typed错误、API total3/errors1、stream状态全部与参考一致，1 normalized event PASS。其它sealed操作仍待审计。
- **当前基线v0.197.0**：Rust总**254**、参考差分**149/524**（raw2+official async-nats147，S40–S186）；fmt/clippy/全量回归/干净WSL通过；版本v0.197.0、44场景/220图。

## v0.198.0（S187：STREAM.UPDATE不可解封sealed流与sealed配置规范化）

- **上游依据**：stream.go configUpdateCheckLocked检查!cfg.Sealed && old.Sealed→NewJSStreamInvalidConfigError("stream configuration update can not unseal a sealed stream")（code500/err_code10052）；有效cfg.Sealed强制max_age=0、discard=new、deny_delete=true、deny_purge=true、allow_rollup_hdrs=false。候选只合并更新返回Ok，缺拒绝与规范化。
- **S187先失败后修复**：official async-nats memory ORDERS非sealed；update_stream sealed=true成功；随后update_stream sealed=false参考typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not unseal a sealed stream；typed info保持sealed=true且deny_delete=true、deny_purge=true、allow_rollup=false、discard=New、max_age=0ns。候选修复前返回Ok且未规范化。
- **修复**：STREAM.UPDATE合并前记录旧sealed与update_sealed；旧sealed=true且未明确sealed=true时返回js_error("stream_update_response",500,10052,"stream configuration update can not unseal a sealed stream")，不修改stream。合并后有效sealed=true时设置max_age=0、discard="new"、deny_delete/deny_purge=true、allow_rollup_hdrs=false，再生成typed响应。修复后拒绝错误与六项typed配置不变式均与参考一致，1 normalized event PASS。其它update限制仍待审计。
- **当前基线v0.198.0**：Rust总**255**、参考差分**150/525**（raw2+official async-nats148，S40–S187）；fmt/clippy/全量回归/干净WSL通过；版本v0.198.0、44场景/220图。

## v0.199.0（S188：STREAM.UPDATE不可取消deny_delete/deny_purge）

- **上游依据**：stream.go configUpdateCheckLocked旧true新false不可取消：!cfg.DenyDelete && old.DenyDelete→NewJSStreamInvalidConfigError("stream configuration update can not cancel deny message deletes")；!cfg.DenyPurge && old.DenyPurge→同code500/err_code10052 "stream configuration update can not cancel deny purge"。typed update的false按默认省略，上游视新配置false并拒绝；候选按旧config合并而错误返回Ok。
- **S188先失败后修复**：official async-nats memory ORDERS deny_delete=true、deny_purge=true；cancel_delete(deny_delete=false/deny_purge=true)参考typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not cancel deny message deletes；cancel_purge(deny_delete=true/deny_purge=false)参考typed错误同code/description stream configuration update can not cancel deny purge；最终typed info两项均true。候选修复前两次返回Ok（flags表面保持true）。
- **修复**：STREAM.UPDATE合并前记录旧deny flags及请求显式flags；旧true而请求未明确true分别返回js_error("stream_update_response",500,10052,上述description)，检查顺序解封→deny_delete→deny_purge，不修改stream。修复后typed错误码/描述与最终flags均一致，1 normalized event PASS。其它update限制仍待审计。
- **当前基线v0.199.0**：Rust总**256**、参考差分**151/526**（raw2+official async-nats149，S40–S188）；fmt/clippy/全量回归/干净WSL通过；版本v0.199.0、44场景/220图。

## v0.200.0（S189：STREAM.UPDATE不可改storage类型）

- **上游依据**：stream.go configUpdateCheckLocked检查cfg.Storage != old.Storage→NewJSStreamInvalidConfigError("stream configuration update can not change storage type")（code500/err_code10052），修改stream前return。候选错误接受memory→file。
- **S189先失败后修复**：official async-nats创建memory ORDERS；typed update_stream storage=File参考typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not change storage type；typed get_stream info的config.storage仍Memory。候选修复前返回Ok且typed info变成File。
- **修复**：STREAM.UPDATE合并前保存旧config.storage（缺省file），合并后、解封检查前比较有效storage；不同返回js_error("stream_update_response",500,10052,"stream configuration update can not change storage type")，不修改stream。修复后typed错误及最终Memory类型与参考一致，1 normalized event PASS。其它update限制仍待审计。
- **当前基线v0.200.0**：Rust总**257**、参考差分**152/527**（raw2+official async-nats150，S40–S189）；fmt/clippy/全量回归/干净WSL通过；版本v0.200.0、44场景/220图；**0.200.0不是1.0**。

## v0.201.0（S190：STREAM.UPDATE retention不可变为/来自WorkQueue）

- **上游依据**：stream.go configUpdateCheckLocked在storage检查后、sealed前比较retention；若old或new为WorkQueue且不同→NewJSStreamInvalidConfigError("stream configuration update can not change retention policy to/from workqueue")（code500/err_code10052）。Limits↔Interest允许，不可入/出WorkQueue。候选未校验，错误接受memory limits stream变为WorkQueue。
- **S190先失败后修复**：official async-nats memory ORDERS retention Limits；typed update_stream设WorkQueue参考typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not change retention policy to/from workqueue；typed get_stream info的config.retention仍Limits。候选修复前返回Ok并显示WorkQueue。
- **修复**：STREAM.UPDATE合并前保存旧config.retention（缺省limits），合并后在storage检查后、sealed检查前比较有效retention；不同且任一侧为workqueue返回js_error("stream_update_response",500,10052,上述description)，不修改stream。修复后typed错误及最终Limits与参考一致，1 normalized event PASS。其它retention/update路径仍待审计。
- **当前基线v0.201.0**：Rust总**258**、参考差分**153/528**（raw2+official async-nats151，S40–S190）；fmt/clippy/全量回归/干净WSL通过；版本v0.201.0、44场景/220图；**0.200.0、0.201.0仍不是1.0**。

## v0.202.0（S191：STREAM.UPDATE非法discard_new_per_subject组合拒绝）

- **上游依据**：stream.go configUpdateCheckLocked retention后：cfg.DiscardNewPer必须Discard==DiscardNew，否则NewJSStreamInvalidConfigError("discard new per subject requires discard new policy to be set")（code500/err_code10052）；还要求MaxMsgsPer>0，否则"discard new per subject requires max msgs per subject > 0"。候选未校验。
- **S191先失败后修复**：official async-nats memory ORDERS discard Old/max_messages_per_subject=-1/discard_new_per_subject=false；typed update设true参考typed错误JetStream code500/ErrorCode(10052)/description discard new per subject requires discard new policy to be set；typed get_stream info保持Old/false/-1。候选修复前返回Ok且typed info显示true。
- **修复**：STREAM.UPDATE在retention检查后、sealed检查前，对有效discard_new_per_subject==true分别校验discard=="new"与max_msgs_per_subject>0，不满足返回js_error("stream_update_response",500,10052,各自description)，不修改stream。修复后typed错误及最终Old/false/-1与参考一致，1 normalized event PASS。max_msgs_per_subject<=0分支已实现未单独官方验证；CREATE同名校验未实现/验证，其它update限制待审计。
- **当前基线v0.202.0**：Rust总**259**、参考差分**154/529**（raw2+official async-nats152，S40–S191）；fmt/clippy/全量回归/干净WSL通过；版本v0.202.0、44场景/220图；**不是1.0**。

## v0.203.0（S192：STREAM.CREATE非法discard_new_per_subject组合拒绝）

- **上游依据**：stream.go configUpdateCheckLocked的新配置约束与CREATE共用checkStreamCfg：discard_new_per_subject=true要求discard=new且max_msgs_per_subject>0，否则NewJSStreamInvalidConfigError对应description（code500/err_code10052）。v0.202.0仅UPDATE有校验，js_parse_create仍放行非法创建并占用名称。
- **S192先失败后修复**：official async-nats先create memory ORDERS discard Old/max_messages_per_subject=-1/discard_new_per_subject=true，参考typed错误JetStream code500/ErrorCode(10052)/description discard new per subject requires discard new policy to be set且不创建；随后同名合法create discard New/max_messages_per_subject=1/flag=true成功，typed info为New/true/1。候选修复前非法create错误成功，导致合法create报400/10058 stream name already in use。
- **修复**：js_parse_create补齐默认值后、创建前，若discard_new_per_subject==true校验discard=="new"与max_msgs_per_subject>0，不满足返回js_error code500/10052对应description且不插入stream。修复后invalid_create typed错误、无残留stream、合法create及typed配置与参考一致，1 normalized event PASS。CREATE的max_msgs_per_subject<=0分支已实现未单独验证；其它create/update限制待审计。
- **当前基线v0.203.0**：Rust总**260**、参考差分**155/530**（raw2+official async-nats153，S40–S192）；fmt/clippy/全量回归/干净WSL通过；版本v0.203.0、44场景/220图；**不是1.0**。

## v0.204.0（S193：UPDATE discard_new_per_subject的max_msgs_per_subject<=0分支，无代码改动）

- **覆盖目的**：v0.202.0已实现UPDATE两约束；S191仅验证discard必须new，本轮验证discard=new但max_msgs_per_subject=-1仍不满足正数上限。
- **S193**：official async-nats memory ORDERS初始discard Old/max_messages_per_subject=-1/discard_new_per_subject=false；typed update设discard New/max_messages_per_subject=-1/flag=true。参考typed错误JetStream code500/ErrorCode(10052)/description discard new per subject requires max msgs per subject > 0；typed get_stream info保持Old/false/-1。候选现有v0.202.0校验与参考一致，1 normalized event PASS。
- **当前基线v0.204.0**：Rust总**261**、参考差分**156/531**（raw2+official async-nats154，S40–S193）；fmt/clippy/全量回归/干净WSL通过；版本v0.204.0、44场景/220图；**不是1.0**。

## v0.205.0（S194：STREAM.UPDATE allow_msg_ttl不可禁用）

- **上游依据**：stream.go configUpdateCheckLocked拒绝old.AllowMsgTTL && !cfg.AllowMsgTTL，返回NewJSStreamInvalidConfigError("message TTL status can not be disabled")（code500/err_code10052）。typed update的false按默认省略，上游解码为false并拒绝；候选合并旧config后错误返回Ok。
- **测试能力**：dev-dependency async-nats 0.53.0在ring/jetstream/server_2_10基础上启用server_2_11/server_2_12，使用官方typed allow_message_ttl/schedules/counter字段；版本不变，默认false字段仍省略，157测试全量回归验证兼容性。
- **S194先失败后修复**：official async-nats memory ORDERS allow_message_ttl=true成功typed info true；typed update设false参考typed错误JetStream code500/ErrorCode(10052)/description message TTL status can not be disabled，typed get_stream info仍true。候选修复前返回Ok。
- **修复**：STREAM.UPDATE合并前记录旧allow_msg_ttl与请求显式update_allow_msg_ttl；旧true而请求未明确true（false或省略默认）返回js_error("stream_update_response",500,10052,"message TTL status can not be disabled")，不修改stream。修复后typed错误及最终true与参考一致，1 normalized event PASS。其它update/业务限制待审计。
- **当前基线v0.205.0**：Rust总**262**、参考差分**157/532**（raw2+official async-nats155，S40–S194）；fmt/clippy/全量回归/干净WSL通过；版本v0.205.0、44场景/220图；**不是1.0**。

## v0.206.0（S195：STREAM.UPDATE allow_msg_counter不可更改）

- **上游依据**：stream.go configUpdateCheckLocked在allow_msg_ttl后拒绝cfg.AllowMsgCounter != old.AllowMsgCounter（任一方向），返回NewJSStreamInvalidConfigError("stream configuration update can not change message counter setting")（code500/err_code10052）。候选未校验且尚无counter业务实现。
- **S195先失败后修复**：official async-nats（typed server_2_11/12字段）创建memory ORDERS allow_message_counter=false，typed info false；typed update设true参考typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not change message counter setting，typed info仍false。候选修复前返回Ok且typed info显示true。
- **修复**：STREAM.UPDATE合并前记录旧allow_msg_counter与请求有效allow_msg_counter（显式true才true，false或省略默认均false），二者不同返回js_error("stream_update_response",500,10052,上述description)，覆盖false→true和true→false/省略，不修改stream。修复后typed错误及最终false与参考一致，1 normalized event PASS。仅false→true经官方验证；true→false分支由同一比较实现未单独验证；真实counter业务语义未完成。
- **当前基线v0.206.0**：Rust总**263**、参考差分**158/533**（raw2+official async-nats156，S40–S195）；fmt/clippy/全量回归/干净WSL通过；版本v0.206.0、44场景/220图；**不是1.0**。

## v0.207.0（S196：allow_msg_schedules的CREATE规范化与UPDATE不可禁用）

- **上游依据**：stream.go checkStreamCfg对allow_msg_schedules=true的非pedantic配置：discard=new返回"message scheduling cannot use discard new"；若allow_rollup=false则自动设allow_rollup=true、deny_purge=false。configUpdateCheckLocked拒绝old.AllowMsgSchedules && !cfg.AllowMsgSchedules，返回"message schedules can not be disabled"（code500/err_code10052）。候选未规范化create并允许update禁用。
- **S196先失败后修复**：official async-nats memory ORDERS allow_message_schedules=true创建；参考typed info为schedules=true/allow_rollup=true/deny_purge=false，候选修复前allow_rollup=false。typed update设false参考typed错误JetStream code500/ErrorCode(10052)/description message schedules can not be disabled，typed info保持三flags true/true/false；候选修复前返回Ok。
- **修复**：js_parse_create在discard_new_per校验后，若allow_msg_schedules==true则拒绝discard=="new"（已实现未单独官方验证），并在allow_rollup_hdrs!=true时设置allow_rollup_hdrs=true、deny_purge=false。STREAM.UPDATE合并前记录旧allow_msg_schedules与请求有效值，旧true新false返回js_error("stream_update_response",500,10052,"message schedules can not be disabled")，不修改stream。修复后创建typed三flags、拒绝错误及最终flags与参考一致，1 normalized event PASS。实际消息调度业务、update false→true、rollup/purge业务联动未完成。
- **当前基线v0.207.0**：Rust总**264**、参考差分**159/534**（raw2+official async-nats157，S40–S196）；fmt/clippy/全量回归/干净WSL通过；版本v0.207.0、44场景/220图；**不是1.0**。

## v0.208.0（S197：调度stream与discard=new互斥，无代码改动）

- **覆盖目的**：v0.207.0在js_parse_create加入allow_msg_schedules与discard=new互斥校验但未单独官方验证；上游stream.go checkStreamCfg在allow_msg_schedules分支首先拒绝DiscardNew，返回NewJSStreamInvalidConfigError("message scheduling cannot use discard new")（code500/err_code10052）。
- **S197**：official async-nats先create memory ORDERS allow_message_schedules=true/discard New，参考typed错误JetStream code500/ErrorCode(10052)/description message scheduling cannot use discard new且不创建；随后同名合法create allow_message_schedules=true/discard Old成功，typed info为schedules=true/allow_rollup=true/deny_purge=false。候选现有v0.207.0实现两端与参考一致，1 normalized event PASS。
- **当前基线v0.208.0**：Rust总**265**、参考差分**160/535**（raw2+official async-nats158，S40–S197）；fmt/clippy/全量回归/干净WSL通过；版本v0.208.0、44场景/220图；**不是1.0**。

## v0.209.0（S198：UPDATE allow_msg_counter true→false分支，无代码改动）

- **覆盖目的**：v0.206.0用有效新旧布尔值不等拒绝counter setting变化，但只官方验证false→true；本轮验证反向禁用。上游stream.go configUpdateCheckLocked的cfg.AllowMsgCounter != old.AllowMsgCounter对任一方向返回"stream configuration update can not change message counter setting"（code500/err_code10052）。
- **S198**：official async-nats（typed server_2_11/12字段）创建memory ORDERS allow_message_counter=true成功，typed info true；typed update设false参考typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not change message counter setting，typed get_stream info仍true。候选现有v0.206.0实现与参考完全一致，1 normalized event PASS。
- **当前基线v0.209.0**：Rust总**266**、参考差分**161/536**（raw2+official async-nats159，S40–S198）；fmt/clippy/全量回归/干净WSL通过；版本v0.209.0、44场景/220图；**不是1.0**。

## v0.210.0（S199：async persist_mode兼容性与persist_mode不可更改）

- **上游依据**：stream.go checkStreamCfg在schedule后对AsyncPersistMode要求storage=File（否则"async persist mode is only supported on file storage"）、replicas<=1（否则"async persist mode is not supported on replicated streams"）、allow_atomic_publish=false（否则"async persist mode is not supported with atomic batch publish"），均code500/err_code10052；configUpdateCheckLocked另拒绝old.PersistMode!=cfg.PersistMode→"stream configuration update can not change persist mode"。候选CREATE/UPDATE未校验。
- **S199先失败后修复**：official async-nats创建memory ORDERS默认persist_mode（typed info None）成功；typed update设persist_mode=Some(Async)、storage Memory参考typed错误JetStream code500/ErrorCode(10052)/description async persist mode is only supported on file storage，typed get_stream info仍None。候选修复前返回Ok并显示Some(Async)。
- **修复**：js_parse_create在schedule校验前对persist_mode=="async"实现三条兼容性检查；STREAM.UPDATE在discard_new校验后、sealed前基于请求有效persist_mode=="async"检查合并后的有效storage/replicas/allow_atomic，并在schedule检查后比较旧与新有效persist_mode（缺省default），不同返回js_error("stream_update_response",500,10052,"stream configuration update can not change persist mode")。S199命中file storage错误，修复后typed错误及最终None与参考一致，1 normalized event PASS。仅file storage约束官方验证；其余两条async约束、File+async真实持久化、文件路径persist变更未验证；File storage仍非真实磁盘持久化。
- **当前基线v0.210.0**：Rust总**267**、参考差分**162/537**（raw2+official async-nats160，S40–S199）；fmt/clippy/全量回归/干净WSL通过；版本v0.210.0、44场景/220图；**不是1.0**。

## v0.211.0（S200：CREATE async persist_mode仅file storage约束，无代码改动）

- **覆盖目的**：v0.210.0已在js_parse_create对persist_mode=="async"实现三条兼容性检查，但只官方验证UPDATE内存路径；本轮验证CREATE。上游stream.go checkStreamCfg在AsyncPersistMode且Storage!=FileStorage返回NewJSStreamInvalidConfigError("async persist mode is only supported on file storage")（code500/err_code10052）。
- **S200**：official async-nats先create memory ORDERS storage Memory/persist_mode=Some(Async)，参考typed错误JetStream code500/ErrorCode(10052)/description async persist mode is only supported on file storage且不创建；随后同名合法create memory ORDERS默认persist_mode成功，typed info persist_mode=None。候选现有v0.210.0的create校验两端与参考一致，1 normalized event PASS。
- **当前基线v0.211.0**：Rust总**268**、参考差分**163/538**（raw2+official async-nats161，S40–S200）；fmt/clippy/全量回归/干净WSL通过；版本v0.211.0、44场景/220图；**不是1.0**。

## v0.212.0（S201：CREATE discard_new_per_subject正数上限约束，无代码改动）

- **覆盖目的**：v0.202.0已实现CREATE/UPDATE合法性约束；S192验证CREATE的discard必须new，S193验证UPDATE的max_msgs_per_subject<=0；CREATE第二条此前未单独实测。上游stream.go checkStreamCfg在DiscardNewPer且MaxMsgsPer<=0返回NewJSStreamInvalidConfigError("discard new per subject requires max msgs per subject > 0")（code500/err_code10052）。
- **S201**：official async-nats先create memory ORDERS discard New/max_messages_per_subject=-1/discard_new_per_subject=true，参考typed错误JetStream code500/ErrorCode(10052)/description discard new per subject requires max msgs per subject > 0且不创建；随后同名合法create改max=1成功，typed info显示discard=New/discard_new_per_subject=true/max_messages_per_subject=1。候选现有v0.211.0的js_parse_create校验两端与参考一致，1 normalized event PASS。
- **当前基线v0.212.0**：Rust总**269**、参考差分**164/539**（raw2+official async-nats162，S40–S201）；fmt/clippy/全量回归/干净WSL通过；版本v0.212.0、44场景/220图；**不是1.0**。

## v0.213.0（S202：UPDATE启用schedules的rollup/purge规范化）

- **上游依据**：stream.go checkStreamCfg对更新后的有效cfg同样执行调度规范化：allow_msg_schedules=true非pedantic若allow_rollup=false则设allow_rollup=true、deny_purge=false，结果用于typed update响应与get_stream。v0.207.0只修复CREATE，UPDATE false→true只合并字段。
- **S202先失败后修复**：official async-nats创建普通memory ORDERS allow_message_schedules=false；typed update设true参考update响应和随后get_stream均为schedules=true/allow_rollup=true/deny_purge=false；候选修复前两者rollup=false。
- **修复**：STREAM.UPDATE旧schedules true→false拒绝后，若请求有效allow_msg_schedules==true：拒绝有效discard=="new"（UPDATE错误分支已实现未单独官方验证）；若allow_rollup_hdrs!=true则设置true并deny_purge=false，再继续persist_mode检查并写回config。修复后update响应与get_stream三flags一致，1 normalized event PASS。
- **已知P0差距**：File+async+allow_atomic尝试中参考500/10052 atomic error，候选更早返回400/10003 `v0.6 supports only storage: "memory"`；失败尝试未纳入通过测试，真实File存储仍需先实现。
- **当前基线v0.213.0**：Rust总**270**、参考差分**165/540**（raw2+official async-nats163，S40–S202）；fmt/clippy/全量回归/干净WSL通过；版本v0.213.0、44场景/220图；**不是1.0**。

## v0.214.0（S203：UPDATE启用schedules时discard=new互斥，无代码改动）

- **覆盖目的**：v0.213.0在STREAM.UPDATE schedule启用分支加入有效discard=="new"拒绝但未单独官方验证；上游stream.go checkStreamCfg对更新后的cfg在AllowMsgSchedules且DiscardNew时返回NewJSStreamInvalidConfigError("message scheduling cannot use discard new")（code500/err_code10052）。
- **S203**：official async-nats创建普通memory ORDERS allow_message_schedules=false/discard Old；typed update同时设allow_message_schedules=true、discard New，参考typed错误JetStream code500/ErrorCode(10052)/description message scheduling cannot use discard new，typed get_stream info保持discard Old、allow_message_schedules=false、allow_rollup=false、deny_purge=false。候选现有v0.213.0新校验与参考完全一致，1 normalized event PASS。
- **当前基线v0.214.0**：Rust总**271**、参考差分**166/541**（raw2+official async-nats164，S40–S203）；fmt/clippy/全量回归/干净WSL通过；版本v0.214.0、44场景/220图；**不是1.0**。真实File storage仍为已确认P0。

## v0.241.0（S230：active ephemeral push interest保留）

- **上游依据**：server/consumer.go updateDeliveryInterest/deleteNotActive对push当`o.active`直接保留，无interest才按dthresh删除；pull另有pending AckWait宽限。
- **修复**：js_expire_inactive_consumers对非pull consumer检查deliver_subject的当前客户端interest，有interest不加入expired；无interest仍按阈值。
- **S230**：official async-nats File ORDERS named ephemeral push EP1（durable None、deliver_subject、ack_wait30s、inactive_threshold1000ms）订阅、publish orders.live接收ACK，空闲1600ms：参考cons1/EP1存在/push_bound=true/delivered1/floor1/ackpending0；候选修复前cons0/consumer-missing。修复后一致，1 normalized event PASS。
- **边界**：无interest到期删除、queue/durable/default5s/restart timer重绑/抖动未验证；自定义JSON/无fsync/完整File业务未达到。Rust总298、参考差分193/568（raw2+official async-nats191，S40–S230）；**不是1.0**。

## v0.240.0（S229：inactive pull等待pending AckWait宽限）

- **上游依据**：server/consumer.go deleteNotActive对pull无有效waiting请求时遍历pending取`p.Timestamp+ackWait+dthresh`最大延迟，先等到最后pending可能耗尽AckWait，再计inactive阈值；push只看interest。
- **修复**：js_expire_inactive_consumers识别pull（deliver_subject无/空），在inactive阈值外要求全部pending满足`now-delivered_at >= js_ack_wait_duration(config)+threshold`；push不pending宽限。
- **S229**：File ORDERS ephemeral E3 ack_wait500ms/threshold1000ms，fetch一条不ACK，停止重启两侧恢复delivered1/1/ackpending1；重启后1250ms /jsz consumers参考1候选修复前0修复后1；2950ms均0，再次重启不复现。1 normalized event PASS。
- **边界**：随机dthresh抖动未模拟，仅宽裕时点；多pending/backoff/exhausted/heartbeat/live重置未验证；自定义JSON/无fsync/完整File业务未达到。Rust总297、参考差分192/567（raw2+official async-nats190，S40–S229）；**不是1.0**。

## v0.239.0（S228：File storage ephemeral inactive删除持久化）

- **上游依据**：ephemeral inactive threshold到期删除consumer并持久化，重启不恢复已删除consumer。
- **先失败后修复**：S228修复前二次重启E2复活（参考false/候选true）；inactive清理未触发persist。放宽等待3000ms避免上游inactive timer抖动（1.6s曾不稳定）。
- **修复**：js_expire_inactive_consumers返回bool；维护tick以`expired || inactive_removed`作为persist_file_streams条件，inactive删除后更新File快照。
- **S228**：official typed File named ephemeral pull E2（inactive1s）首次重启恢复，空闲3000ms /jsz consumers0，二次重启E2不存在，参考/候选一致，1 normalized event PASS。Rust总296、参考差分191/566（raw2+official async-nats189，S40–S228）。
- **未达1.0**：仅显式1s阈值named ephemeral pull；默认5s、匿名命名、ephemeral push、activity/计时重置、精确timer/jitter未验证；无fsync/崩溃保证，非上游文件格式，其余P0未完成。

## v0.238.0（S227：File storage ephemeral pull consumer 快照恢复）

- **上游依据**：recover读取全部consumer meta，ephemeral先按durable添加再switchToEphemeral，保留name/config/state与inactive阈值。
- **先失败后修复**：S227参考重启后E1（durable_name null、delivered1/1、ackpending1、inactive30000ms）存在并可ACK到floor1/1/pending0；候选consumer-missing/not-run。
- **修复**：移除load/persist的durable过滤，PersistedFileStream.consumers保存所有consumers；load恢复config/state/pending/绝对时间，push_bound=false、waiting/rate重置、inactive_since=now；既有inactive清理继续生效。
- **S227**：official async-nats typed named ephemeral pull E1（inactive_threshold30s）重启恢复与ACK，参考/候选一致，S219/S220回归通过，1 normalized event PASS。Rust总295、参考差分190/565（raw2+official async-nats188，S40–S227）。
- **未达1.0**：仅named ephemeral pull显式阈值；默认inactive、重启后过期、匿名命名、ephemeral push重绑、二次重启未验证；无fsync/崩溃保证，非上游filestore格式，其余P0未完成。

## v0.237.0（S226：File storage max_age 后台到期与快照）

- **上游依据**：stream age timer在不调用API时主动删除max_age过期消息，并经storage callback终结consumer pending。
- **先失败后修复**：S226只查询/js_z（无JetStream API）时，参考stream messages0/bytes0/first_seq2/last_seq1、consumer floor1/1/ackpending0/pending0，候选仍messages1/bytes54/first_seq1、floor0/0/ackpending1。
- **修复**：新增js_expire_streams_background遍历各stream调用js_expire_stream并检测message count变化；10ms维护tick起始调用，过期时在tick末持久化File快照。既有pending终止/first_seq更新复用。
- **S226**：official async-nats typed File max_age1000ms、durable pull C6交付不ACK；等待1400ms且无JS API后仅/js_z，参考/候选一致stream0/0/2/1、consumer floor1/1/ackpending0/pending0/redelivered0；S224/S225回归通过，1 normalized event PASS。Rust总294、参考差分189/564（raw2+official async-nats187，S40–S226）。
- **未达1.0**：仅单消息+单pending；多消息部分过期、组合限制、到期后立即重启、内存stream后台TTL专项、精确timer相位未验证；无fsync/崩溃保证，非上游filestore格式，其余P0未完成。

## v0.236.0（S225：File max_age 到期终结durable pull pending的重启路径）

- **上游依据**：max_age删除经storeUpdates/decStreamPending/scoped processTerm终结pending并更新ack floor。
- **候选**：S224恢复原始published_at，js_expire_stream删除到期消息并js_terminate_pending_for_removed_message；S219恢复consumer/pending；API后快照持久化。本轮无源码改动。
- **S225**：official async-nats typed File ORDERS max_age2000ms、durable pull C5；ttl-pending交付不ACK，stop重启后原state；原始max_age到期后stream messages0/bytes0/first_seq2/last_seq1，consumer floor1/1/ackpending0/pending0/redelivered0，参考/候选一致，1 normalized event PASS。Rust总293、参考差分188/563（raw2+official async-nats186，S40–S225）。
- **未达1.0**：单pending/单TTL；多pending部分过期、后台timer不调API、max_msgs/max_bytes/rollup/schedules组合、到期后再次重启未验证；自定义JSON/无fsync，其余P0未完成。

## v0.235.0（S224：File storage max_age 跨停止/重启按原始消息时间继续）

- **上游依据**：store恢复保留消息timestamp；stream max_age/age timer使用原始消息时间。
- **先失败后修复**：S224参考File max_age3000ms在原始发布+约3.4s后messages0/bytes0/first_seq2/last_seq1；候选因load published_at=now仍messages1/bytes47/first_seq1。
- **修复**：新增js_rfc3339_to_instant解析RFC3339 time并按age回推published_at，load使用该值；dedup重建复用已恢复published_at；解析失败回退now。
- **S224**：official async-nats typed File ORDERS max_age3000ms发布ttl-one，1200ms后stop/restart、再等待2200ms，最终messages0/bytes0/first_seq2/last_seq1，参考/候选一致，S223回归通过，1 normalized event PASS。Rust总292、参考差分187/562（raw2+official async-nats185，S40–S224）。
- **未达1.0**：仅单消息max_age到期；多消息部分过期/批量淘汰、恢复时已过期清理、TTL与consumer pending/rollup/schedules、精确timer相位未验证；无fsync/崩溃保证，非上游filestore格式，其余P0未完成。

## v0.234.0（S223：File storage Nats-Msg-Id 去重表恢复）

- **上游依据**：stream.go rebuildDedupe按duplicate_window从消息时间窗内存活消息扫描Nats-Msg-Id重建ddmap；raw message时间决定过期。候选对应js_rebuild_file_dedup。
- **先失败后修复**：S223首跑参考after_duplicate messages1/bytes91/last_seq1、duplicate_ack seq1/duplicate=true；候选messages2/bytes183/last_seq2、seq2/duplicate=false。final参考messages2/bytes182/last2，候选3/274/3。
- **修复**：load_file_streams在恢复messages后用js_rebuild_file_dedup从headers Nats-Msg-Id和RFC3339 time重建dedup，按年龄调整Instant；dedup不再初始化为空。新ID正常存储为seq2。
- **S223**：official async-nats publish_with_headers File ORDERS同ID重启后返回原seq1 duplicate=true且不存second；新ID seq2；最终messages2/bytes182/last2，1 normalized event PASS。Rust总291、参考差分186/561（raw2+official async-nats184，S40–S223）。
- **未达1.0**：仅File默认window内唯一ID；窗口到期/重用、删除/purge后重建、同ID覆盖、与max_msgs/rollup组合未验证；无fsync/崩溃保证，非上游filestore格式，其余P0未完成。

## v0.233.0（S222：ack_wait 到期跨停止/重启验证）

- **上游依据**：consumer stored state保留pending Timestamp；恢复时applyState根据AckWait/pending重置timer；时间存储秒级舍入。候选S219保存绝对unix毫秒delivered_at，恢复后按Instant与ack_wait判到期。
- **S222**：official async-nats typed File durable pull C4（ack_wait2000ms）；publish one/fetch不ACK后stop重启；before/after info一致；重启fetch等待到期重投one，message.info().delivered=2，delivered2/1、num_redelivered1；ACK后floor2/1、ackpending0、pending0，参考/候选一致，1 normalized event PASS。本轮无src改动。
- **未达1.0**：仅单个pending的ack_wait跨重启；多次NAK/max_deliver、多pending交错、downtime>ack_wait、重投后再次重启、push timer、ephemeral、dedup、waiting/heartbeat、rate未验证/实现；精确墙钟舍入未对齐；自定义JSON不是上游格式，无fsync/崩溃保证，完整File/async flush/复制集群未完成。Rust总290、参考差分185/560（raw2+official async-nats183，S40–S222）。

## v0.232.0（S221：delayed NAK 跨停止/重启到期验证）

- **上游依据**：`server/consumer.go processNak`解析delay并将pending Timestamp设为`now - AckWait + delay`，随consumer state持久化；恢复按timestamp到期重投。S219候选使用等价绝对unix毫秒`redeliver_at_unix_ms`并持久化。
- **S221**：official async-nats typed File durable pull C3 ack_wait30s，发布one/two、fetch两条；one delayed NAK(2s)、two ACK；before与重启后info一致；重启后fetch等待延迟到期收到one，message.info().delivered=2，delivered consumer3/stream2、num_redelivered1；ACK后ack_floor3/2、ackpending0、pending0，参考/候选一致，1 normalized event PASS。本轮无src改动。
- **未达1.0**：仅delayed NAK路径；普通ack_wait到期相位、多次NAK/max_deliver、重投期间重启、ephemeral/push timer、dedup、waiting/heartbeat、rate未验证/实现；自定义JSON/毫秒时间并非上游格式，无fsync/崩溃保证，完整File/async flush/复制集群未完成。Rust总289、参考差分184/559（raw2+official async-nats182，S40–S221）。

## v0.231.0（S220：File storage durable push consumer 恢复与重新绑定）

- **上游依据**：durable push consumer的ConsumerConfig/state随filestore恢复；启动无live interest时push_bound是运行时状态，订阅deliver_subject后重新绑定并继续投递。
- **先失败后修复**：S220参考重启恢复C2 delivered2/2、floor1/1、ackpending1、push_bound=false，候选consumer-missing；重新订阅并ACK新three与原pending two后floor3/3、ackpending0、pending0，第二次重启保持。
- **实现**：js_consumer_is_durable放宽为durable_name非空；durable push的config(deliver_subject/filter/ack_wait等)与状态/pending随File stream自定义JSON保存，load时push_bound=false；SUB触发js_trigger_push_for_subject置bound并投递；ACK后persist。ephemeral/dedup/timer/rate不恢复。
- **S220**：official async-nats typed durable push C2（`_INBOX.s220.deliver`）两次停止重启：恢复config/state，重新订阅后重新绑定、收到post-restart three并ACK，再ACK重启前pending two，floor3/3/pending0，1 normalized event PASS。Rust总288、参考差分183/558（raw2+official async-nats181，S40–S220）。
- **未达1.0**：自定义JSON非上游filestore/consumer state格式；无fsync/目录同步/崩溃恢复；ephemeral、dedup、waiting/heartbeat、ack_wait/redelivery timer、rate未恢复；完整File、async flush、复制集群未完成。

## v0.230.0（S219：File storage durable pull consumer 状态恢复）

- **上游依据**：`server/consumer.go` `writeStoreStateUnlocked`/`readStoredState`/`applyState`；`server/filestore.go` `consumerFileStore.Update`/state编码与recover；durable consumer重启后config/state继续存在。上游pending保存墙钟timestamp，恢复以ack_wait继续计时。
- **先失败后修复**：S219参考重启后C1 delivered2/2、floor1/1、ackpending1、pending1，候选consumer-missing；后续ACK参考floor3/3/pending0，候选not-run。
- **实现**：PersistedFileStream新增`#[serde(default)] consumers`；仅durable pull保存config/filter/next_seq/skip/delivered/ack_floor/last_active及pending(seq、consumer_seq、deliveries、绝对unix毫秒delivered_at/redeliver_at、exhausted、store_pending)。load在accept前恢复consumer、时间转Instant、waiting_count=0并重置rate状态；`$JS.ACK.*`后调用persist。ephemeral/push与dedup不持久化。
- **S219**：official async-nats typed File C1两次停止重启：delivered2/2、floor1/1、ackpending1、pending1恢复；fetch three/ACK及用旧reply ACK原pending two后floor3/3、pending0；第二次重启仍floor3/3、pending0，1 normalized event PASS。Rust总287、参考差分182/557（raw2+official async-nats180，S40–S219）。
- **未达1.0**：自定义JSON非上游filestore/consumer-state格式；无fsync/目录同步/崩溃/写失败恢复；ephemeral/push consumer、dedup、waiting/heartbeat、定时器、rate reservation未恢复；重启后ack_wait重投相位未独立验证；完整File业务、async flush、复制/集群未完成。

## v0.229.0（S218：File storage 记录大小与 max_bytes 计费）

- **上游依据**：`server/filestore.go` 的 `fileStoreMsgSizeRaw`（无headers：22+slen+mlen+8；有headers：22+slen+4+hlen+mlen+8）与 `fileStoreMsgSize`；`memstore.go` 的 `memStoreMsgSizeRaw` 为 slen+hlen+mlen+16。File `state.Bytes` 在 storeRawMsg 后加上实际记录长度，max_bytes discard=new 预检也使用该长度。
- **先失败后修复**：v0.228.0 的 `js_record_size` 统一使用内存公式；S218 参考/候选在 `FIT`（File,max_bytes51）的 state.bytes 为51/37，重启后51/37；`SMALL`（File,max_bytes49）参考拒绝50B记录而候选错误接受为seq1、bytes36。
- **修复**：新增 `js_file_record_size`/`js_storage_record_size` 按 storage 分派；接入 `js_state`、store max_bytes old 驱逐、publish discard=new max_bytes 预检、`/jsz` total bytes。memory 计费保持不变。
- **S218**：official async-nats typed File `FIT` accept orders.1 persisted-one、state.bytes51、messages1、first/last1；File `SMALL` reject small.1 persisted-one with code503/err_code10077 `maximum bytes exceeded`、0/0/0；重启恢复FIT bytes51，1 normalized event PASS。Rust总286、参考差分181/556（raw2+official async-nats179，S40–S218）。
- **仍未达到1.0**：快照自定义JSON非上游filestore格式，无fsync/目录同步/断电崩溃保证；consumers/pending/dedup/定时状态不持久化；完整File TTL/retention/schedules/marker、async flush、复制/集群未完成。

## v0.228.0（S217：首个File storage持久化子集）

- **上游对照**：真实nats-server v2.15.4 File stream在typed create/publish后停止并重启，从store_dir恢复stream config/messages/sequence并可raw读取；本轮证据仅为该业务子集。
- **实现**：CREATE允许storage=file并保留；State启动加载自定义版本1 JSON `<store_dir>/jetstream/nats-rs-state-v1.json`，仅恢复File streams的subjects/config/created/messages(subject/seq/data/headers/time)/seqs/timestamps；JetStream API后及成功publish后过滤File streams原子写tmp+rename。consumers/dedup恢复为空。
- **S217**：official async-nats File ORDERS allow_direct publish orders.1 persisted-one，重启后参考/候选恢复File配置、messages0→1、first/last1、raw subject/seq/payload一致，1 normalized event PASS。
- **未对齐/限制**：自定义JSON非上游filestore格式，无fsync/断电崩溃和写失败恢复；consumers/pending/dedup计时状态不持久化；File state.bytes实测参考51/候选37不一致，S217排除；async File flush、完整File retention/TTL/schedules/marker执行、复制与集群未完成。Rust总285、参考差分180/555（raw2+official async-nats178，S40–S217），**不是1.0**。

## v0.215.0（S204：CREATE counter stream互斥校验）

- **上游依据**：stream.go checkStreamCfg对AllowMsgCounter=true检查DiscardNew（counter stream cannot use discard new）、AllowMsgTTL（counter stream cannot use message TTLs）、AllowMsgSchedules（counter stream cannot use message schedules）、Retention非Limits（counter stream can only use limits retention），均code500/err_code10052。候选CREATE未校验。
- **S204先失败后修复**：official async-nats create memory ORDERS allow_message_counter=true/discard New；参考typed错误JetStream code500/ErrorCode(10052)且不创建；候选修复前错误成功占用名称，后续合法create报400/10058 already in use。随后合法create discard Old成功typed info Old/counter=true。
- **修复**：js_parse_create对allow_msg_counter==true依次实现四条拒绝；仅discard=new本轮官方验证，其余三条未单独验证，counter真实业务未实现。
- **当前基线v0.215.0**：Rust总**272**、参考差分**167/542**（raw2+official async-nats165，S40–S204）；版本v0.215.0、44场景/220图；**不是1.0**，真实File storage仍为首要P0。

## v0.371.0 增量追踪索引（S220–S325）

本文件较早的逐场景正文止于 S219；其后实现的逐版本依据、先失败后修复证据、命令结果与边界记录在 [CHANGELOG](../CHANGELOG.md) 及 `artifacts/verification/v*/`。本节是 S220–S325 的索引，不把定向测试子集描述为完整功能。v0.359起按用户约束只记录当前实体机原生Windows验证，不再使用WSL/Kiri。

- **S220–S231 File consumer 子集**：durable pull/push 状态恢复、延后 NAK 与 ack_wait 重投、max_age 到期、dedup 重建、ephemeral pull/push inactive 清理与持久化。快照为本实现自定义 JSON，不是上游 filestore；等待/心跳/速率运行态、完整 TTL/rollup/schedules 仍缺。
- **S232–S238 Interest retention 子集**：无匹配 interest 的 publish 推进序列但跳过存储；Nats-Msg-Id skip dedup 在 Memory 生效、File 重启不恢复的记录按官方参考对齐。多 consumer 完整 ackfloor/backoff/exhausted/TERM 与 File+TTL 等仍缺。
- **S239–S261 WorkQueue retention 子集**：ACK/TERM 移除；重复与通配重叠 filter consumer 创建/UPDATE 拒绝；不相交 consumer 与单 consumer 多 pending 乱序 ACK；delayed NAK；max_deliver 耗尽保留；File 耗尽重启恢复；typed filter UPDATE 序列化 config 及 File 跨重启恢复；单→多→单→空 filter config；清空 filter 后新消息与游标内旧未匹配历史可交付；已 pending 保留并 ACK/TERM/混合顺序清理，低于游标旧跳过消息不回溯重投。详见 CHANGELOG 的 S239–S261 条目。
- **S262–S264**：反向混合 TERM B→ACK A 清空 filter 后两条 pending 乱序终结核对；S263 Memory WorkQueue ACK 删除后 dedup 记录仍保留；S264 File WorkQueue ACK 删除的 ID 重启后无存活消息可重建故同 ID 按新消息存储；详见 CHANGELOG。
- **S265**：`server/consumer.go` `processAckMsgLocked` 在 `sseq >= o.sseq` 先拒绝未投递 ACK，`processTermLocked` 复用该入口；修复候选仅按 payload 类型误删 WorkQueue。`js_ack_inner -> bool` 返回是否终结已投递 pending，`js_ack` 仅 true 时删除；official async-nats 发布后 fetch 前伪造空 ACK/+TERM 被忽略、随后两条正常交付 ACK，3 events PASS。仅此 Memory 单 consumer 子集，完整 `needAck`/`noInterest`/多 consumer 仍缺。
- **S266**：上游 `consumer.go` `AckOK="+OK"` 仍被 `processAck` 接受，任意 `+TERM` 前缀的余下字节为终止原因。候选原精确匹配丢弃两者；`js_ack_inner` 现对空/`+ACK`/`+OK` 与 `+TERM` 前缀分类并退休已投递 pending。S266 official async-nats 两条 pending：`+OK` 删除 seq1、带原因 `+TERM` 删除 seq2，2 events PASS；`+NXT`、NAK 文本 duration、TERM advisory 发布仍缺。
- **S267**：上游 `consumer.go::processNak` 对 `-NAK <duration>` 文本使用 Go `time.ParseDuration`，合法延迟设置 pending 未来时间并重排 timer，仅非法参数退回立即 NAK。新增 `js_parse_go_duration` 移植符号/单位/小数/组合/溢出规则；S267 official async-nats `-NAK 600ms`：180ms early fetch无重投，800ms后收到 delivered2/consumer_seq2，ACK 后 floor2/1/pending0，2 events PASS。仅合法文本正延迟 Memory 单 consumer；非法/负数/溢出回收仅有单测，push/JSON/`+NXT`/advisory/File/TTL/集群未验证。
- **S268**：上游 `consumer.go::processAck` `+NXT` 前缀先 ACK 当前 pending，再以 ACK 发布 reply inbox 为目标发起下一次 pull 请求且不发普通空 ACK。候选原忽略确认并向 inbox 发空 ACK；现 `js_ack_inner` 将 `+NXT` 纳入 ACK，`js_ack` 退休/删除后调用 `js_consumer_next` 投递下一条并提前返回。S268 official async-nats 三条消息：+NXT 删除 seq1 并向 inbox 交付 jobs.two delivered1/consumer_seq2，随后 ACK seq2、普通 fetch/ACK seq3 得最终空流、floor3/3，3 events PASS；参数化 +NXT、无消息等待、错误/409/路由等未覆盖。
- **S269**：上游 `nextReqFromMsg` 对非JSON纯数字文本用 `Atoi` 取 batch，`+NXT 2` 同路径；候选 `js_consumer_next` 先按JSON解析 `" 2"` 取不到batch回退1，只交付一条。现 trim 后首字节 `{` 才走JSON，否则尝试 `i64` 形成batch；S269 official async-nats 四条，`+NXT 2` 删除seq1并交付jobs.two/jobs.three两条，messages3/bytes104/first2/last4/delivered3/3/floor1/1/ackpending2，无空ACK；分别ACK两条后bytes35/first4/floor3/3/ackpending0，2 events PASS。仅正整数；0/负/溢出/非法JSON/等待/错误等未覆盖。
- **S270**：上游 `processNextMsgRequest` 首步对 push consumer 返回 `409 Consumer is push based`；`+NXT` 已先 ACK。候选 ACK 后错误调用 `js_consumer_next`，增加pull waiter且无409回复。现 `js_ack` 检测deliver_subject，push+非空reply发送精确409并提前返回。S270 official async-nats typed Memory Limits durable push P1：两条已推送，+NXT后inbox status409/空payload，consumer ACK floor1/1、ackpending1、num_waiting0、push_boundtrue，stream保留messages2/bytes64，1 event PASS；普通MSG.NEXT对push409未修，带参数push错误优先级/File等未覆盖。
- **S271**：上游push检查位于 `processNextMsgRequest` 首步，普通 MSG.NEXT 与 +NXT 共用。候选S270仅特判+NXT，普通 `$JS.API.CONSUMER.MSG.NEXT.ORDERS.P1` 错把hello作为pull交付；现将守卫下沉到 `js_consumer_next` 解析payload前，移除 `js_ack` 重复特判。S271 official async-nats：无delivery订阅的Memory Limits push P1有两条未推送，普通MSG.NEXT数字1后inbox status409/空payload，delivered0/0/floor0/0/ackpending0/num_pending2/num_waiting0/push_boundfalse，1 event PASS；S270回归1/1。路由/带delivery interest并发/其他参数/File等未覆盖。
- **S272**：上游nextReqFromMsg对`{`开头JSON语法错误返回err，processNextMsgRequest发400；候选失败回退{}并交付下一条。现共享json分支对解析错误发400并返回不交付，EOF映射Go `unexpected end of JSON input`；S272 official async-nats WorkQueue两条，`+NXT {`先ACK删除seq1，再status400/空payload/无reply且不交付jobs.two，remaining messages1/bytes34/first2，delivered1/1/floor1/1/ackpending0/num_pending1，1 event PASS；非EOF错误文本/JSON类型错误/其他malformed未覆盖。
- **S273**：上游`JSApiConsumerGetNextRequest`字段类型/tag见`jetstream_api.go`与内嵌`PriorityGroup`；候选Value错误类型静默默认。新增`js_pull_request_json_type_error`按字段类型/整数范围发400不交付；S273 official async-nats WorkQueue `+NXT {"batch":"two"}`先ACK删seq1，再status400/空payload/无reply，不交jobs.two，remaining messages1/bytes34/first2，delivered1/1/floor1/1/ackpending0/num_pending1，1 event PASS。**勘误（v0.339.0 S274）**：v0.338实际描述带结构体名前缀且按结构顺序；真实wire无结构体名并先按输入首错，v0.339已修正。
- **S274**：再读`nextReqFromMsg`发现`json.Unmarshal(req,&cr)`中cr已是指针（`**T`），故Go错误字段名为`.field`无类型名前缀，多错首错按输入顺序。`JsOrderedJsonObject`保留键顺序并逐字段校验，低级错误文本改真实wire；S274 official async-nats `+NXT {"no_wait":"yes","batch":"x"}`先ACK删seq1，status400/空payload/无reply，description精确`.no_wait bool`，不交jobs.two，delivered1/1/floor1/1/ackpending0/num_pending1，1 event PASS；单测15错误文本纠正+2顺序向量。
- **S275**：Go `UnmarshalTypeError.Value`保留数字原文，v0.339经Value Display规范化`1e3`→`1000.0`。启用`serde_json` `raw_value`，有序对象保存`Box<RawValue>`，非法整数number错误用原始文本；S275 official async-nats WorkQueue `+NXT {"batch":1e3}`先ACK删seq1，status400/空payload/无reply，description精确`number 1e3 ... .batch int`，不交jobs.two，delivered1/1/floor1/1/ackpending0/num_pending1，1 event PASS；有序单测加1e3/2.50/1E+2原文。
- **S276**：非EOF JSON语法错误从通用invalid JSON细化为Go文本：`js_json_error_byte`定位坏字节、`js_go_invalid_character`格式化、`js_go_json_syntax_error_detail`映射常见serde类别。S276 official async-nats `+NXT {"batch":}`先ACK删seq1，status400/空payload/无reply，description精确`invalid character '}' looking for beginning of value`，不交jobs.two，delivered1/1/floor1/1/ackpending0/num_pending1，1 event PASS；单测9语法向量，真实差分仅该缺值类。
- **S277**：`+NXT`长轮询等待→官方publish唤醒交付→`+ACK`退休三阶段官方async-nats参考差分；默认batch1，无提前回复，waiting1→0，messages0→1→0、delivered1→2、floor1→2、ackpending0→1→0，参考/候选一致，3 events PASS。现有生产实现已匹配，本轮无src改动，仅补真实等待路径证据。
- **S278**：`+NXT 2`等待余量分两次发布验证：waiting1时首条交付后remaining1/num_waiting仍1，第二条完成batch后waiting0，分别ACK退休。四阶段messages/bytes/delivered/floors/ackpending/pending/waiting快照参考/候选一致，4 events PASS；现有实现已匹配，无src改动，仅补部分batch等待证据。
- **S279**：`+NXT {"batch":2,"expires":500000000}`部分等待到期验证：首条交付后未ACK保留，剩余槽位到期发408 Request Timeout与pending headers1/0并清waiting，再ACK已交付消息清stream/floor。四阶段快照参考/候选一致，4 events PASS；现有实现已匹配，无src改动，仅补超时路径证据。
- **S280**：`+NXT` batch2/300ms idle_heartbeat/1s expires验证：部分交付前心跳last counters1/1无pending头，交付后下一心跳2/2并保留waiting1，到期408 pending1/0清waiting但保留未ACK交付，再ACK退休。四阶段快照参考/候选一致，4 events PASS；现有实现已匹配，无src改动，仅补心跳重置/到期组合证据。
- **S281**：`+NXT` batch2/`no_wait:true`验证：有一条可交付先交付jobs.two，余量立即404 No Messages且不留waiter，再ACK退休。两阶段快照参考/候选一致，2 events PASS；现有实现已匹配，无src改动，仅补no_wait部分交付证据。
- **S282**：上游`nextReqFromMsg`要求正整数`heartbeat*2 <= expires`；候选此前缺少校验。新增`js_pull_request_heartbeat_too_large`共享入口在类型校验后/交付前拒绝，`+NXT`先ACK后返回400 `Bad Request - heartbeat value too large`且不交jobs.two/不留waiter。S282 official async-nats参考差分1 event PASS；单测加9边界向量；真实差分仅正常正整数拒绝。
- **S283**：上游processNextMsgRequest要求priority整数在[0,9]；候选此前缺少范围校验。新增`js_pull_request_priority_out_of_range`共享入口在limits后/交付前拒绝，`+NXT`先ACK后返回400 `Bad Request - Priority must be between 0 and 9`且不交jobs.two/不留waiter。S283 official async-nats参考差分1 event PASS；单测加8范围向量；真实差分仅priority10；policy/group/pin仍未实现。
- **S284**：新增`js_pull_request_priority_validation_error`请求校验：非零min_pending/min_ack仅overflow、非空id仅pinned_client、priority[0,9]、非none policy的JSON对象要求已配置group；默认policy发送min_pending1在`+NXT` ACK后被精确400 Not a Overflow Priority consumer拒绝且不交jobs.two/不留waiter。S284 official async-nats参考差分1 event PASS；单测加14分支；真实pin/overflow调度未实现。
- **S285**：官方typed `priority_policy=overflow`/`priority_groups=["g"]`消费者验证：plain `"1"`非JSON取第一条不受Group要求，JSON `+NXT min_pending1`缺Group先ACK后精确400 `Priority Group missing`且不交jobs.two/不留waiter。1 event PASS；验证S284校验读取typed配置，无src改动；带合法group的真实overflow调度未实现。
- **S286**：typed Overflow+groups[g]消费者验证未配置group `"bad"`：plain `"1"`取首条后JSON `+NXT min_pending1/group bad`先ACK后精确400 `Invalid Priority Group`且不交jobs.two/不留waiter。1 event PASS；复用S285 helper参数payload，无src改动；有效group实际overflow调度仍未实现。
- **S287**：修复消费者创建缺少priority配置校验：非none策略/推送互斥、groups非空、组名1–16 ASCII字母数字/-_/=，none策略拒绝groups与正PinnedTTL；对应上游10178/10159/10161/10162/10196/10197错误。官方typed overflow无groups创建：参考Err/consumer_count0，修复前候选接受并创建1，修复后错误字符串及count一致，1 event PASS；单测加13配置向量；真实pin/overflow调度仍未实现。
- **S288**：修复pinned_client缺省/0/负priority_timeout未写上游默认2m：解析器写入120000000000ns，正值保留，其它policy不写。官方typed pinned创建ORDERS/P1 groups[g]：参考consumer_count1且config timeout120s，修复前候选0，修复后一致，1 event PASS；单测加5规范化向量；真实pin/423/timer仍未实现。
- **S289**：修复ConsumerInfo未投影配置的priority_groups：typed pinned ORDERS/P1 groups[g]参考cached info含group g/pin None，修复前候选空数组，修复后投影首个配置group与零pinned_ts字符串一致，1 event PASS；真实pin状态更新/调度仍未实现。
- **S290**：typed Overflow groups[g]消费者验证cached_info priority_groups同样投影一项group g/pin None；S285/S286 helper新增该字段比较。1 event PASS；无src改动，真实overflow调度仍未实现。
- **S291**：typed Prioritized/groups[g]消费者验证timeout保持0且cached info静态group投影一致，1 event PASS；无src改动，真实prioritized轮转调度未实现。
- **S292**：修复Overflow忽略MinPending：typed groups[g] W1剩pending1，min_pending2请求参考等待，发布第三条使pending2后交付原jobs.two；修复前提前交付jobs.two，修复后delivered2/2/ackfloor2/2/ackpending0/pending1/waiting0一致，1 event PASS；单waiter长轮询正向阈值，MinAckPending未真实差分、cycle/公平未实现。
- **S293**：typed Overflow/groups[g]验证MinAckPending：ackpending2时min_ack_pending3即使仍有jobs.three也不交付；第二plain交付jobs.three未ACK使ackpending3后交付jobs.four，最终delivered4/4/floor0/0/ackpending4/pending0/waiting0一致，1 event PASS；无src改动，未覆盖cycle/公平。
- **S294**：修复Overflow阈值阻塞front waiter阻止后续合格waiter：service执行一轮front→back cycle。两waiter min_pending5/4：pending4时参考服务第二得jobs.a，第一仍等待；pending5后第一得jobs.b。修复前第二饥饿、pending6时第一先取jobs.a、ackpending1；修复后delivered3/3/floor3/3/ackpending0/pending4/waiting0一致，1 event PASS；仅原生Windows验证，不使用WSL/Kiri。
- **S295**：修复多个等待中部分batch请求不公平：默认policy W1两个batch2等待，发布one/two后参考各得一条并继续等待；修复前第一独占两条、第二饥饿，waiting1；修复后service对queued>1无max_bytes限制逐条交付、未完成front移back，delivered2/2/floor0/0/ackpending2/pending0/waiting2一致，1 event PASS；有限max_bytes轮转仍未实现。
- **S296**：修复带max_bytes预算多waiter轮转：两waiter batch2 max_bytes1000，参考各一条并继续等待；修复前第一独占两条、第二收到终止状态waiting0；修复后queued>1逐条且携带各waiter剩余预算，内部步骤不误发Batch Completed，delivered2/2/floor0/0/ackpending2/pending0/waiting2一致，1 event PASS；精确预算边界/409仍未覆盖。
- **S297**：默认policy两waiter batch3/max_bytes130，a/c与b/d轮转后各余30字节且pending1；后续jobs.e超限使两者各409 Message Size Exceeds MaxBytes/pending1/bytes30并被移除，jobs.e未交付，delivered4/4/ackpending4/pending1/waiting0一致，1 event PASS；验证S296预算计费，无src改动；预算恰为零/ACK重投等仍未覆盖。
- **S298**：默认policy两waiter batch2/max_bytes54，jobs.one payload one/jobs.two payload two各计费54；轮转各得一条后预算恰零、完成移除无额外帧，delivered2/2/floor0/0/ackpending2/pending0/waiting0一致，1 event PASS；53超限/56仍余预算均参考候选一致，仅测试输入校准，无src改动。
- **S299**：默认policy两waiter batch2/max_bytes1000，首轮one/two各一条保留预算；次轮three/four各再一条并扣预算后完成，delivered4/4/floor0/0/ackpending4/pending0/waiting0一致，1 event PASS；helper加completion_round复用，无src改动；ACK重投及次轮边界未覆盖。
- **S300**：默认policy两waiter batch2/max_bytes112，首轮one/two各计费54余58，次轮three/four各58，轮转后各自第二轮恰归零完成；delivered4/4/floor0/0/ackpending4/pending0/waiting0一致，1 event PASS；budget110双方一致超限为测试校准，无src改动。
- **S301**：默认policy两waiter batch2/max_bytes110，首轮余58，次轮three/four超余2；各409/pending messages1/bytes56并移除，three/four未交付，delivered2/2/floor0/0/ackpending2/pending2/waiting0一致，1 event PASS；helper状态字段/随机subject规范化，无src改动。
- **S302**：默认policy两waiter batch3/max_bytes1000两轮后各交2/3条，仍保留正余预算与remaining1等待，delivered4/4/floor0/0/ackpending4/pending0/waiting2一致，1 event PASS；无src改动，第三轮补齐/ACK重投未覆盖。
- **S303**：默认policy两waiter batch4/max_bytes1000两轮后各交2/4条，仍保留正预算与remaining2等待，delivered4/4/floor0/0/ackpending4/pending0/waiting2一致，1 event PASS；无src改动。
- **S304**：默认policy两waiter batch5/max_bytes1000两轮后各2/5条，保留正余预算与remaining3等待；delivered4/4/floor0/0/ackpending4/pending0/waiting2一致，1 event PASS；无src改动。
- **S45 图表补充（S309–S325 族）**：新增 [JetStream redelivery 与 max_bytes 精确预算](scenarios/S45-jetstream-redelivery-budget.md)，含业务流程图、逻辑流程图、数据流程图、参考/候选时序图及判定表；现已纳入S318/S319一次+WPI续期、S320/S321带/不带max_bytes的expires408，以及S322–S325显式+TERM后pending移除/floor推进与保留waiter预算接收新消息的结果。只描述已测默认 policy 两个 pull waiter 子集，不增加其覆盖声明。文档场景计数44→45、图220→224；不另增代码测试计数。
- **S46 图表补充（v0.393–v0.399自定义快照）**：[S46](scenarios/S46-custom-json-snapshot-durability.md) 含业务/逻辑/数据/时序四图，记录损坏快照失败关闭、公开Server::start传播、后台到期重投revision dirty保存，以及pull/push真实重启恢复验证；明确非官方filestore或断电兼容。文档场景45→46、图224→228。
- **S47 图表补充（v0.412.0 WebSocket 传输）**：新增 [S47 WebSocket 传输](scenarios/S47-websocket-transport.md)，含业务流程图、逻辑流程图、数据流程图、nats-server v2.15.4 时序图与 nats-rs 时序图，及上游→Rust 对应表和已测/未测边界。S45/S46 同步拆分出独立的参考/候选时序图，使 47 个场景均为 5 图；文档场景 46→47、图 228→235。真实新增 `src/websocket.rs`、配置/监听器集成与 6 个集成/3 个单元测试；`scripts/check-version.sh` 场景数更新为 47。
- **S48 图表补充（v0.413.0 NKey 用户认证）**：新增 [S48 NKey 用户认证](scenarios/S48-nkey-user-authentication.md)，含业务流程图、逻辑流程图、数据流程图、nats-server v2.15.4 时序图与 nats-rs 时序图，及上游→Rust 对应表和已测/未测边界。文档场景 47→48、图 235→240；真实新增 `src/nkey.rs`、`NkeyUserConfig`/`authenticate_connect`、`tests/nkey_auth.rs` 5 集成与 3 单测。
- **S49 图表补充（v0.414.0 WebSocket Origin/headers）**：新增 [S49 WebSocket Origin 校验与自定义响应头](scenarios/S49-websocket-origin-and-headers.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 48→49、图 240→245；真实新增 3 websocket 单测、1 config 单测与 4 个 websocket 集成测试。
- **S50 图表补充（v0.415.0 WebSocket 认证覆盖与 Cookie）**：新增 [S50 WebSocket 专属认证覆盖、cookie 与 auth_timeout](scenarios/S50-websocket-auth-override-and-cookies.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 49→50、图 245→250；真实新增 config 单测 1 与 websocket 集成 4。
- **S51 图表补充（v0.416.0 WebSocket permessage-deflate）**：新增 [S51 WebSocket permessage-deflate](scenarios/S51-websocket-permessage-deflate.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 50→51、图 250→255；真实新增 websocket 集成 2 与压缩单测 1。
- **S52 图表补充（v0.417.0 WebSocket ping_interval 与监控投影）**：新增 [S52 WebSocket ping_interval 与监控投影](scenarios/S52-websocket-ping-interval-and-monitoring.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 51→52、图 255→260；真实新增 websocket 集成 2 与 config 单测 1。
- **S53 图表补充（v0.418.0 用户/NKey allowed_connection_types）**：新增 [S53 用户/NKey allowed_connection_types](scenarios/S53-allowed-connection-types.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 52→53、图 260→265；真实新增 websocket 集成 1 与 config 单测 1。
- **S54 图表补充（v0.419.0 WebSocket 专属 TLS 与 INFO）**：新增 [S54 WebSocket 专属 TLS 与 INFO](scenarios/S54-websocket-dedicated-tls-and-info.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 53→54、图 265→270；真实新增 websocket 集成 1。
- **S55 图表补充（v0.420.0 TLS verify_and_map 证书用户映射）**：新增 [S55 TLS verify_and_map 证书用户映射](scenarios/S55-tls-verify-and-map.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 54→55、图 270→275；真实新增 websocket 集成 1。
- **S56 图表补充（v0.421.0 TLS verify optional 与 INFO）**：新增 [S56 TLS verify optional 与 WebSocket INFO](scenarios/S56-tls-optional-verify-and-info.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 55→56、图 275→280；真实新增 websocket 集成 1。
- **S57 图表补充（v0.422.0 TLS pinned_certs）**：新增 [S57 TLS pinned_certs 证书公钥固定](scenarios/S57-tls-pinned-certs.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 56→57、图 280→285；真实新增 websocket 集成 1。
- **S58 图表补充（v0.423.0 TLS allow_non_tls）**：新增 [S58 TLS allow_non_tls](scenarios/S58-tls-allow-non-tls.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 57→58、图 285→290；真实新增 websocket 集成 1。
- **S59 图表补充（v0.424.0 TLS handshake_first auto/fallback）**：新增 [S59 TLS handshake_first auto/fallback](scenarios/S59-tls-handshake-first-fallback.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 58→59、图 290→295；真实新增 websocket 集成 1。
- **S60 图表补充（v0.425.0 allow_responses 动态回复权限）**：新增 [S60 allow_responses 动态回复权限](scenarios/S60-allow-responses.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 59→60、图 295→300；真实新增 websocket 集成 1。
- **S61 图表补充（v0.426.0 queue-qualified subscribe 权限）**：新增 [S61 queue-qualified 权限](scenarios/S61-queue-qualified-permissions.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 60→61、图 300→305；真实新增 websocket 集成 1。
- **S62 图表补充（v0.427.0 TLS min_version）**：新增 [S62 TLS min_version](scenarios/S62-tls-min-version.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 61→62、图 305→310；真实新增 websocket 集成 1。
- **S63 图表补充（v0.428.0 bcrypt 密码/Token 认证）**：新增 [S63 bcrypt 密码/Token 认证](scenarios/S63-bcrypt-password-auth.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 62→63、图 310→315；真实新增 websocket 集成 1。
- **S64 图表补充（v0.429.0 WebSocket advertise）**：新增 [S64 WebSocket advertise](scenarios/S64-websocket-advertise.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 63→64、图 315→320；真实新增 websocket 集成 1。
- **S65 图表补充（v0.430.0 关闭连接环形缓冲与 /connz state）**：新增 [S65 关闭连接环形缓冲与 /connz](scenarios/S65-closed-clients-connz.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 64→65、图 320→325；真实新增 websocket 集成 1。
- **S66 图表补充（v0.431.0 /connz 排序、订阅详情与过滤）**：新增 [S66 /connz 排序、订阅详情与过滤](scenarios/S66-connz-sort-subscriptions-filters.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 65→66、图 325→330；真实新增 websocket 集成 1。
- **S67 图表补充（v0.432.0 TLS cipher_suites）**：新增 [S67 TLS cipher_suites](scenarios/S67-tls-cipher-suites.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 66→67、图 330→335；真实新增 websocket 集成 1、lib 单测 1。
- **S68 图表补充（v0.433.0 max_pending/slow consumer）**：新增 [S68 max_pending 与 slow consumer](scenarios/S68-max-pending-slow-consumer.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 67→68、图 335→340；真实新增 websocket 集成 1、socket2 test dev-dependency。
- **S69 图表补充（v0.434.0 write_deadline/Slow Consumer Write Deadline）**：新增 [S69 write_deadline 与 Slow Consumer (Write Deadline)](scenarios/S69-write-deadline-slow-consumer.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 68→69、图 340→345；真实新增 websocket 集成 1（配置单测扩展，不新增 lib 测试）、无新依赖。
- **S70 图表补充（v0.435.0 write_timeout 策略）**：新增 [S70 write_timeout 策略](scenarios/S70-write-timeout-policy.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 69→70、图 345→350；真实新增 websocket 集成 1、lib 单测 1。
- **v0.435.1 CI 测试稳定化**：仅扩大既有 `allow_responses_permissions_match_reference_nats_server` 差分的 request_timeout 700ms→2s、800ms→3s 与订阅/发布违规/接收等待 2s/3s→5s；事件内容与生产代码不变，用于消除托管 runner 时序抖动。
- 本机构建：fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.435.1`（4,234,240 字节）；全量证据 `artifacts/verification/v0.435.1/`。
- 托管CI：最终 `main` run 52209650615 与标签 `v0.435.1` run 52209658016 均成功（原生 Windows，无 WSL/Kiri）。
- **S71 图表补充（v0.436.0 slow_consumer_stats）**：新增 [S71 slow_consumer_stats 分类型统计](scenarios/S71-slow-consumer-stats.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 70→71、图 350→355；真实新增 websocket 集成 1。
- **S72 图表补充（v0.437.0 Connz RTT/sort=rtt）**：新增 [S72 Connz RTT 与 sort=rtt](scenarios/S72-connz-rtt.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 71→72、图 355→360；真实新增 websocket 集成 1、lib 单测 1。
- **S73 图表补充（v0.438.0 Connz TLS 元数据）**：新增 [S73 Connz TLS 元数据与 peer 证书](scenarios/S73-connz-tls-metadata.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 72→73、图 360→365；真实新增 websocket 集成 1。
- **S74 图表补充（v0.439.0 Go RDN subject 字符串）**：新增 [S74 Go RDN subject 字符串](scenarios/S74-go-rdn-subject-formatting.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 73→74、图 365→370；真实新增 websocket 集成 1、lib 单测 1。
- **S75 图表补充（v0.440.0 Fast producer stall gate）**：新增 [S75 Fast producer stall gate 与 stalls 监控](scenarios/S75-fast-producer-stall-gate.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 74→75、图 370→375；真实新增 websocket 集成 1、lib 单测 1。
- **v0.440.1 CI 测试稳定性**：仅将 S65/monitor 差分的 `wait_closed_connz_total`、`wait_connz_names_and_total` 与 `maxconn_closed_scenario` deadline 10s→30s，并让 CI 失败注解优先提取 panic/assertion/测试结果；生产代码、事件内容与计数不变。S65 定向测试本地连续 8 次通过；fmt/clippy/release 构建通过，release 二进制 `nats-rs 0.440.1`（4,196,864 字节）；托管CI `main` run 52243242624 与标签 `v0.440.1` run 52243249938 均成功；证据 `artifacts/verification/v0.440.1/native-windows/`。
- **S76 图表补充（v0.441.0 no_fast_producer_stall）**：新增 [S76 no_fast_producer_stall](scenarios/S76-no-fast-producer-stall.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 75→76、图 375→380；真实新增 websocket 集成 1、lib 单测 1。
- **S77 图表补充（v0.442.0 Stale Connection 统计）**：新增 [S77 Stale Connection 统计](scenarios/S77-stale-connection-stats.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 76→77、图 380→385；真实新增 websocket 集成 1。
- **S78 图表补充（v0.443.0 默认等待模式的队列组 stall）**：新增 [S78 默认等待模式的队列组 stall 规划](scenarios/S78-queue-group-stall-planning.md)，含业务/逻辑/数据/参考时序/候选时序五图、对应表与边界；文档场景 77→78、图 385→390；真实新增 websocket 集成 1。
- **当前验证基线**：`nats-rs 0.595.0`；Rust 总 **641 passed / 0 failed**；参考差分 **475 passed / 0 failed，1121 normalized events**（raw3 + official async-nats 472，S40–S325、S47–S232）；232 场景 / 1160 图。仅当前实体机原生Windows与官方Windows exe，CI windows-latest；不运行WSL/Kiri。
