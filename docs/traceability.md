# 业务场景追踪矩阵

基线：`nats-server v2.15.4`，提交
`0045630c9d65e23d6173642b071d4c5d78d0de87`。Rust 版本：`nats-rs 0.1.0`。

“差分”指 [tests/differential/core_protocol.py](../tests/differential/core_protocol.py) 将
相同客户端脚本依次发给官方 Linux amd64 v2.15.4 二进制和 Rust 二进制，按序比较归一化后的
完整协议帧 transcript；S06 的队列部分只比较确定性不变量。

## 总表

| 场景 | 上游主要实现 | Rust 主要实现 | Rust 测试 | 差分覆盖 | 状态 |
|---|---|---|---|---|---|
| S01 连接握手 | `server/server.go:createClientEx`；`server/client.go:processConnect,processPing,generateClientInfoJSON` | `src/server.rs:info_bytes,parse_connect_options,client_task` 的 Connect/Ping 分支 | `initial_info_advertises_target_protocol`；`connect_defaults_and_protocol_one_first_pong_connect_info`；`connect_validation_errors_flush_and_close`；选项单元测试 | S01 transcript：初始 INFO、默认值、protocol 1 connect INFO、protocol 升版本不补发 INFO、CONNECT 错误 | 已对齐（范围内） |
| S02 发布订阅 | `server/client.go:processPub,parseSub,processSubEx,processInboundClientMsg,processMsgResults`；`server/sublist.go:Insert,Match` | `src/protocol.rs:parse_command`；`src/subject.rs`；`src/sublist.rs:insert,match_subject`；`src/server.rs:State::publish,deliver,build_frame` | `wildcard_routing_delivers_exact_and_matching_filters`；`fragmented_pipelined_binary_payload_round_trip`；subject/sublist 单元测试 | S02 全部确定帧：通配符、reply、二进制/空载荷、`foo.>` 不匹配 `foo` | 已对齐（范围内） |
| S03 队列组 | `server/sublist.go:820-852,773-796`；`server/client.go:5773-5997,3903-3916` | `src/sublist.rs:Collector::add_node`；`src/server.rs:State::publish` 的 `result.qsubs` 循环 | `queue_groups_deliver_exactly_once_and_merge_matching_filters`；`queue_group_is_merged_across_matching_filters` | S06 不变量：60 发布 → workers 总 60、other 60、重复 payload 0、重复 SID 不加兴趣 | 已对齐（仅本地队列组） |
| S04 退订与重连选项 | `server/client.go:processUnsub,unsubscribe,deliverMsg,processSubEx,clearAccountSubs` | `src/server.rs:client_task` 的 Sub/Unsub/Connect 分支；`State::remove_sub,clear_client_subs,deliver` | `unsubscribe_immediate_and_auto_unsubscribe_limits`；`duplicate_sid_is_ignored_and_second_connect_clears_subscriptions` | S03 transcript：+OK 顺序、恰好 2 条、重复 SID、第二次 CONNECT 清理、未知 SID | 已对齐（范围内） |
| S05 headers 与 no responders | `server/client.go:processHeaderPub,processConnect,deliverMsg,subForReply,processInboundClientMsg` | `src/server.rs:client_task` 的 Hpub/Connect 分支；`State::publish,reply_sid`；`build_frame,build_no_responders_frame` | `headers_forward_strip_and_no_responders`；`hpub_without_headers_is_rejected_before_payload_consumption`；`echo_false_skips_sender_for_plain_and_queue_delivery`；帧编码单元测试 | S04 transcript：HMSG 转发、旧客户端剥离、503 头字节、无本地 reply 订阅不发 503、echo:false 及其 503 | 已对齐（范围内） |
| S06 校验与错误 | `server/parser.go`；`server/client.go:processPub,processSubEx,readLoop,maxPayloadViolation`；`server/sublist.go:isValidSubject,isValidLiteralSubject`；`server/util.go:parseSize` | `src/protocol.rs:parse_command,parse_size,control_arg_len`；`src/subject.rs`；`src/server.rs:read_control_line,read_payload,client_task` | `invalid_subscription_and_pedantic_publish_errors_keep_connection_open`；`max_payload_error_is_flushed_before_close`；`unknown_protocol_and_bad_payload_terminator_close_with_error`；`connect_validation_errors_flush_and_close`；parser/subject 单元测试 | S05 transcript：非法订阅/发布、pedantic 开关、坏 JSON/类型、协议与 headers 组合、HPUB 未协商、未知 opcode、坏 CRLF、超载、超大控制行 | 已对齐（覆盖表中错误路径） |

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

## 非场景性的版本追踪

| 要求 | 实现/证据 |
|---|---|
| Rust 包版本 | `Cargo.toml`、`Cargo.lock`：`nats-rs 0.1.0`；`VERSION` 文件同步为 `0.1.0` |
| 上游目标版本 | `TARGET_NATS_VERSION="2.15.4"`，`INFO.version="2.15.4"` |
| Git 标签 | `v0.1.0`（本轮提交后推送） |
| 变更记录 | [CHANGELOG.md](../CHANGELOG.md) |
| 文档同步检查 | `scripts/check-version.sh` 校验 Cargo/VERSION/CHANGELOG/文档存在同一版本 |
| 干净环境证据 | [verification.md](verification.md)；`artifacts/verification/v0.1.0/` |

## 尚未进入追踪矩阵的功能（因此不能宣称总体 1:1）

完整 `nats-server` 还包含 JetStream（stream/consumer/kv/object store/API）、集群 routes、
gateway、leafnode、MQTT、WebSocket、TLS、多种认证与 JWT/nkey/operator/account 解析、
配置文件和热重载、监控 HTTP、账户导入导出与主题映射/转换、服务延迟指标、消息追踪、
慢消费者、连接/订阅上限、通知主题、系统账户、信号控制等。它们在 v0.1.0 尚未实现或只未覆盖；
详见[验证与覆盖边界](verification.md#未实现范围)。
