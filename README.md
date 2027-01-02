# nats-rs

用 Rust 实现的 NATS 服务器，当前版本 `v0.595.0`，以
[`nats-server v2.15.4`](https://github.com/nats-io/nats-server/releases/tag/v2.15.4)
（提交 `0045630c9d65e23d6173642b071d4c5d78d0de87`）为逐场景行为基线。

> **范围声明**：`v0.595.0` 已实现并差分验证二百三十二个核心场景：发布订阅与 headers、
> 简单/多用户/单账户 NKey 公钥用户认证（每连接 nonce + Ed25519 签名，`no_auth_user` 支持 NKey；JWT/operator/多账户/creds 未实现）、users/simple password/token 的 bcrypt 哈希认证（`$2a$`/`$2b$`/`$2y$`，token connz 为 `[REDACTED]`）、每用户 publish/subscribe allow/deny（含投递期 deny、queue-qualified subscribe allow/deny 与通配队列名、投递期队列 deny）与 `allow_responses` 动态回复权限（max/TTL，普通投递路径）、TCP/WebSocket `allowed_connection_types` 限制、`verify_and_map` 证书 SAN 用户映射、`verify: "optional"` 与 TCP TLS `pinned_certs` SPKI 固定、
> 服务端 PING/PONG keepalive、最大连接数与每连接最大订阅数、`max_pending` 每客户端 outbound 待写字节上限与 slow consumer 检测（`/varz.max_pending`/`slow_consumers`、真实 `/connz.pending_bytes`）、`write_deadline` 每客户端写截止时间与 `Slow Consumer (Write Deadline)`（`/varz.write_deadline`、预认证不计数边界）、`write_timeout` 策略（default/close/retry、CLIENT 默认 close、最多 1024 条消息的批次写超时与 `/varz.write_timeout`）、`/varz.slow_consumer_stats` 按类型（clients/routes/gateways/leafs）统计、`/connz` RTT 测量与 `sort=rtt`、`/connz` TLS 元数据（`tls_version`/`tls_cipher_suite`、`auth=1` 的 `tls_peer_certs` subject/SPKI/证书 SHA-256、`tls_first`）、TLS peer subject 与 TLS map 的 Go RDN 顺序/转义对齐（S74）、fast-producer stall gate 与 `/connz.stalls`/`/varz.stalled_clients` 真实计数（S75）、`no_fast_producer_stall` 停滞目标丢弃与队列组下一候选（S76）、`/varz.stale_connections` 与 `stale_connection_stats` 真实计数（S77）、默认等待模式的队列组 stall 预选与复用（S78）、Connz 默认 `$G` 账户 `name_tag` 与 `mqtt_client` 过滤（S79）、慢消费者 Detected/State/Recovered 通知与 `isSlowConsumer` 重试恢复（S80）、`/varz` 静态构建元数据、默认 feature flags 与禁用子系统空投影（S81）、`/varz.config_digest` 的 Go 规范 JSON SHA-256（S82）、`feature_flags` 配置覆盖与 `/varz` 合并（S83）、`printFeatureFlags` 启动日志（S84）、`/varz.jetstream` 启用投影（S85）、JetStream 配置文件启用与 `store_dir` 解析（S86）、JetStream `strict`/`sync`/max/`domain`/`limits` 运行时配置及投影（S87）、JetStream `limits` 全字段与 batch 配置投影（S88）、真实 stream/consumer/API 下的 `/varz.jetstream.stats` 官方差分（S89）、S65 closed-client 测试时序修复（v0.454.1）与原始 TCP 半关闭排空加固（v0.458.1）、File storage JetStream memory/storage 分类统计与 varz/jsz/ACCOUNT.INFO 投影（S90）、`/jsz.config` 的 max_memory/max_storage 与运行时配置官方差分（S91）、JetStream `default_max_consumers`/stream `max_consumers` 限额执行（S92）、stream `max_msg_size` 包含 headers 与 64KiB header 上限（S93）、JetStream 入站移除 `Nats-Request-Info` header（S94）、JetStream 发布 `Nats-Expected-Stream`/`Nats-Expected-Last-Sequence` 校验（S95）、`Nats-Expected-Last-Msg-Id`（10070）与无 reply `Nats-Expected-Last-Subject-Sequence` 拒绝语义（S96）、`Nats-Expected-Last-Subject-Sequence-Subject` 覆盖与 10193（S97）、JetStream 入站 header 状态行规范化（S98）、JetStream `Nats-Rollup` 大小写规范化（S99）、JetStream 保留 header 值解析对齐 `getHeader`/`sliceHeader`（S100）、JetStream 消息计数器 `Nats-Incr` 任意精度累计与 10168–10172（S101）、JetStream 消息级 TTL `Nats-TTL` 解析与到期/`never`/`max_age` 交互（S102）、JetStream `STREAM.MSG.DELETE` 严格请求解析与 10003/10025/10043 错误（S103）、JetStream `STREAM.MSG.GET` 严格请求校验、`no_hdr` 与 `start_time`（S104）、JetStream `STREAM.PURGE` 严格请求校验与零值归一化（S105）、JetStream `STREAM.NAMES`/`STREAM.LIST` strict 分页与 subject filter（S106）、JetStream `CONSUMER.NAMES`/`CONSUMER.LIST` strict 分页与解析顺序（S107）、JetStream `STREAM.DELETE`/`CONSUMER.INFO`/`CONSUMER.DELETE` 空请求校验与 10038（S108）、JetStream `DIRECT.GET` 请求校验、`no_hdr` 与状态优先级（S109）、JetStream `STREAM.INFO` `subjects_filter` 计数/分页与 `deleted_details`（S110）、JetStream `DIRECT.GET` batch/EOB 与 `max_bytes`（S111）、JetStream `DIRECT.GET` `start_time` 单消息与 batch 时间起点（S112）、JetStream `DIRECT.GET` `multi_last` 多消息响应（S113）、JetStream `CONSUMER.PAUSE` 请求/配置/Info 投影（S114）、JetStream `CONSUMER.PAUSE` 交付抑制与到期恢复（S115）、JetStream `$JS.<domain>.API` 路由与 StreamInfo domain 投影（S116）、JetStream `ACCOUNT.INFO` domain 投影与默认 API 可用性（S117）、JetStream ACK v2 回复主题与 v1/v2 ACK 解析（S118）、JetStream `CONSUMER.RESET` 重置交付状态（S119）、`CONSUMER.RESET` 边界与 push 重投（S120）、JetStream push consumer idle heartbeat（S121）、JetStream push flow control（S122）、JetStream flow control v2 subject（S123）、JetStream flow control v2 空 domain 与错误 fcid（S124）、JetStream ack_policy=flow_control 配置默认值/校验与 ACK 主题抑制（S125）、JetStream ack_policy=flow_control FC 响应头 AckAll 与 pending/心跳触发 FC（S126）、JetStream ack_policy=flow_control EOS FlowControl 定时器（S127）、JetStream ack_policy=flow_control WorkQueue retention 下的 FC AckAll 消息移除（S128）、JetStream Interest retention 下双 flow_control 消费者的 FC AckAll 消息移除与空过滤兴趣语义修复（S129）、JetStream ack_policy=flow_control 窗口半满触发 FC 与响应头 AckAll（S130）、JetStream WorkQueue consumer 校验（ack/deliver 策略与唯一性，S131）、JetStream ConsumerConfig backoff 调度/AckWait 归一化/校验与 push_bound 创建时绑定（S132）、JetStream Pull consumer backoff 调度（3 段+末段封顶）与更新配置 backoff 校验/复制/清除（S133）、JetStream backoff 与 max_deliver 耗尽、delayed NAK 交互（S134）、JetStream pedantic 消费者配置 backoff/AckWait 一致性校验（S135）、JetStream 消费者配置越界字段的 pedantic 校验与归一化（S136）、JetStream pull 请求 max_batch/max_expires/max_bytes 限制与 Go 时长文案（S137）、JetStream 消费者 server/stream limits 默认与校验（S138）、JetStream 消费者校验 push max_waiting/交付主题/名称/replicas（S139）、JetStream 消费者 API 名称路由语义（S140）、JetStream 消费者 filter 合法性与重叠、metadata 长度（S141）、JetStream 消费者采样频率与 Direct 模式校验（S142）、S133 PBO 快照稳定性（v0.505.1）、rate_limit 持久化测试等待加固（v0.505.2）、JetStream 消费者名称/描述长度与 durable 资产字符（S143）、S137 ACK 快照稳定性（v0.506.1）、JetStream 新式 subject filter API 校验（S144）、deliver 通配符与 ack/replay policy 枚举（S145）、S79 connz 关闭记录稳定性（v0.508.1）、消费者 deliver_policy/priority_policy 枚举解码（S146）、消费者 ack_wait 负值校验（S147）、消费者 API action 语义（S148）、消费者交付策略起始位置冲突（S149）、消费者 UNPIN API 校验（S150）、消费者创建请求顶层解码与 stream_name 校验（S151）、消费者枚举与 action 原始 JSON 字节保真（S152）、消费者配置字段类型解码（S153）、消费者与相关 API 的 RFC3339 时间字段解码（S154）、STREAM.CREATE 请求顶层解码与 name 校验（S155）、StreamConfig 集合与枚举字段解码（S156）、StreamConfig 标量字段类型解码（S157）、StreamConfig 时间字段语义校验（S158）、StreamConfig pedantic 模式语义校验（S159）、StreamConfig metadata 与 consumer_limits 嵌套解码（S160）、Stream subjects 默认与校验（S161）、Stream name/description/metadata 长度与 replicas 校验（S162）、Stream 版本元数据与所需 API level 归一化（S163）、Stream 特性约束矩阵与检查顺序（S164）、StreamConfig placement 解码与 preferred 限制（S165）、StreamConfig subject_transform 与 republish 嵌套解码（S166）、StreamConfig subject_transform 与 republish 语义校验（S167）、StreamConfig subject_transform 映射函数与 ValidateMapping 完整校验（S168）、StreamConfig mirror 与 sources 嵌套解码（S169）、StreamConfig mirror 与 sources 语义校验（S170）、StreamConfig mirror 与 sources 跨流语义校验（S171）、StreamConfig subject_transform 运行期输入变换（S172）、JetStream 消费者 ack_policy=none 交付语义（S173）、StreamConfig republish 运行期重新发布（S174）、StreamConfig no_ack 发布响应抑制（S175）、StreamConfig sealed 与拒绝发布核心投递（S176）、StreamConfig subject_delete_marker_ttl 运行期删除标记（S177）、删除标记消费者语义与同 subject 分批到期（S178）、Nats-Rollup 消费者 purge 语义（S179）、消息调度 allow_msg_schedules 与一次性 @at 触发（S180）、调度 Source 内容读取与 TTL/Rollup 透传（S181）、调度 subject 最后一条消息所有权（S182）、消息调度 @every 重复触发（S183）、消息调度 cron 六字段与预定义别名（S184）、调度触发与消费者交付/purge 状态（S185）、重复调度目标删除后的状态保留（S186）、调度取消状态在取消消息删除后的保留（S187）、消息调度状态的文件快照持久化与重启恢复（S188）、消费者 deliver_policy 起始位置 last/new/last_per_subject（S189）、消费者 by_start_time 的 filter 起始序列前推（S190）、legacy ephemeral consumer 自动命名与配置投影（S191）、last_per_subject 在 max_msgs_per_subject=1 时的起始序列（S192）、消费者空切片与可选字段省略及 FilterSubject 回退（S193）、消费者 opt_start_seq/direct/sourcing 零值省略与 action=create 幂等（S194）、消费者 API level 静态元数据与 pause/update/LIST 投影（S195）、消费者 pause_until 创建时 UTC 归一化（S196）、消费者 opt_start_time 的 RFC3339Nano 规范化（S197）、Stream mirror/sources opt_start_time 的 RFC3339Nano 规范化（S198）、STREAM.UPDATE sources opt_start_time 规范化（S199）、STREAM.UPDATE mirror 不可变与提升默认 subjects（S200）、STREAM.UPDATE 省略 subjects/sources 与默认 subjects（S201）、STREAM.UPDATE 省略数值限制与 duplicate_window 默认（S202）、STREAM.UPDATE 省略基础配置默认值与显式零限制（S203）、STREAM.UPDATE 省略可选与容器字段（S204）、STREAM.UPDATE 时间字段边界校验（S205）、STREAM.UPDATE 计数器流特性兼容校验（S206）、STREAM.CREATE/UPDATE 副本数校验（S207）、STREAM.UPDATE 可选对象字段校验（S208）、STREAM.UPDATE pedantic 模式（S209）、STREAM.UPDATE pedantic TTL/rollup 与 duplicate_window 服务端上限（S210）、STREAM.CREATE first_seq 初始序列（S211）、STREAM.UPDATE 请求严格解码与字段类型校验（S212）、STREAM.UPDATE 字段名大小写不敏感与 name 长度边界（S213）、STREAM.UPDATE 嵌套对象字段名大小写不敏感（S214）、STREAM.UPDATE 非 strict 嵌套未知字段回退（S215）、STREAM.UPDATE 嵌套类型错误原始字段拼写（S216）、STREAM.UPDATE mirror_direct 与 origin allow_direct 归一化（S217）、参考差分进程就绪等待加固（v0.500.1）、TLS/mTLS、TLS handshake-first（含 `auto`/fallback 等待与显式时长）、TLS `min_version` 协议下限（"1.2"/"1.3"）、TLS `cipher_suites` 的 9 个 rustls AEAD 名称/Go 偏好排序/TLS1.3 不受影响、`allow_non_tls` 明文/TLS 共用 TCP 监听、
> WebSocket 客户端传输（ws/wss、专属 `websocket.tls` 证书与 INFO TLS 字段、RFC 6455 握手/掩码/分片/Ping-Pong/Close、Nats-No-Masking、same_origin/allowed_origins Origin 校验与自定义响应头、WS 专属 authorization/no_auth_user、user/pass/token cookie、auth_timeout、permessage-deflate 无上下文接管压缩、专属 ping_interval、`websocket.advertise` 启动校验与 `/varz` 投影；JWT cookie、集群/route 的 `ws_connect_urls`/`connect_urls` 传播、host `0.0.0.0` 的接口 IP 枚举等未实现）、
> HTTP `/healthz`、`/varz`、`/connz` 运维监控（`/varz` 投影 websocket 配置对象，`/connz` 将 WebSocket 客户端标为 `type:"websocket"`，并支持 `max_closed_clients` 关闭连接环形快照、`/connz?state=closed`、`state=any`/`all`、cid 过滤与分页、`sort` 全部选项、`subs=detail` 订阅详情与 `user`/`acc` 过滤）、内存 JetStream Stream API 与发布确认、
> 具名 durable pull consumer、fetch 与显式 ACK、NAK/ack_wait 重投递、durable push consumer 与 deliver_subject、
> Stream 更新/列表/名称与 MSG.DELETE 管理 API、条件 PURGE 与 next_by_subj 查询、DIRECT.GET 直接读取与响应头、
> JetStream Key/Value 内存 bucket 基础 put/get/delete/purge 与乐观并发、
> max_msgs/discard=new/max_msg_size 流限额与 Nats-Msg-Id 去重、
> CONSUMER.LIST/NAMES 管理 API 与 deliver_policy=new 初始状态、
> KV keys/history/watch 与 ordered consumer 初始快照子集、Stream `max_age` TTL 过期、
> DIRECT.GET 用户 headers 合并与 KV direct=true 读取、STREAM.NAMES subject 发现与无 stream 订阅、
> State.bytes 精确公式与 max_bytes 保留、KV 持续 watch 的实时更新与空闲后交付、
> `/healthz` 查询校验与 JetStream 健康错误结构、`no_auth_user` 无凭据默认用户与权限、
> 单节点空拓扑 `/routez`/`/gatewayz`/`/leafz` 骨架、`/accountz` 默认账户列表与未知账户错误、
> `/connz?auth=1` 的 authorized_user 与默认账户 name_tag="$G" 投影、`/connz` 的非空 `mqtt_client` 过滤空结果与 `filter_subject` HTTP 忽略语义、`/accountz?acc=$G` 空闲/未发布/发布后的动态 sublist 统计与缓存、
> `/subsz` 的 `$G` 统计与订阅详情（含内部导入投影、查询校验、过滤/分页）、`/jsz` JetStream 关闭投影与查询校验、
> `/jsz` JetStream 开启的原始空账户投影与 Accounts/分页选项规则、
> `/accountz` 与 `/subsz` 在 JetStream 开启的 `$G` 动态投影（普通应用主题；JS-on `$SYS` 参考内部统计异步漂移，不声明固定值）。
> 历史逐版本的实现、修复、验证与边界说明以 [CHANGELOG.md](CHANGELOG.md) 和各版本 `artifacts/verification/v*/` 证据为准；[docs/traceability.md](docs/traceability.md) 提供 S220–S325 增量索引。当前基线为 `nats-rs 0.595.0`：Rust **641 passed / 0 failed**；参考差分 **475 passed / 0 failed，1121 normalized events**（raw3 + official async-nats 472，S40–S325、S47–S232）；232 场景 / 1160 图（[S45 redelivery 与 max_bytes 预算](docs/scenarios/S45-jetstream-redelivery-budget.md)、[S46 自定义JSON快照失败关闭/后台交付持久化](docs/scenarios/S46-custom-json-snapshot-durability.md)、[S47 WebSocket 传输](docs/scenarios/S47-websocket-transport.md)、[S48 NKey 用户认证](docs/scenarios/S48-nkey-user-authentication.md)、[S49 WebSocket Origin 与响应头](docs/scenarios/S49-websocket-origin-and-headers.md)、[S50 WebSocket 认证覆盖与 Cookie](docs/scenarios/S50-websocket-auth-override-and-cookies.md)、[S51 WebSocket permessage-deflate](docs/scenarios/S51-websocket-permessage-deflate.md)、[S52 WebSocket ping_interval 与监控投影](docs/scenarios/S52-websocket-ping-interval-and-monitoring.md)、[S53 用户/NKey allowed_connection_types](docs/scenarios/S53-allowed-connection-types.md)、[S54 WebSocket 专属 TLS 与 INFO](docs/scenarios/S54-websocket-dedicated-tls-and-info.md)、[S55 TLS verify_and_map 证书用户映射](docs/scenarios/S55-tls-verify-and-map.md)、[S56 TLS verify optional 与 WebSocket INFO](docs/scenarios/S56-tls-optional-verify-and-info.md)、[S57 TLS pinned_certs 证书公钥固定](docs/scenarios/S57-tls-pinned-certs.md)、[S58 TLS allow_non_tls](docs/scenarios/S58-tls-allow-non-tls.md)、[S59 TLS handshake_first auto/fallback](docs/scenarios/S59-tls-handshake-first-fallback.md)、[S60 allow_responses 动态回复权限](docs/scenarios/S60-allow-responses.md)、[S61 queue-qualified 权限](docs/scenarios/S61-queue-qualified-permissions.md)、[S62 TLS min_version](docs/scenarios/S62-tls-min-version.md)、[S63 bcrypt 密码/Token 认证](docs/scenarios/S63-bcrypt-password-auth.md)、[S64 WebSocket advertise](docs/scenarios/S64-websocket-advertise.md)、[S65 关闭连接环形缓冲与 /connz](docs/scenarios/S65-closed-clients-connz.md)、[S66 /connz 排序、订阅详情与过滤](docs/scenarios/S66-connz-sort-subscriptions-filters.md)、[S67 TLS cipher_suites](docs/scenarios/S67-tls-cipher-suites.md)、[S68 max_pending 与 slow consumer](docs/scenarios/S68-max-pending-slow-consumer.md)、[S69 write_deadline 与 Slow Consumer (Write Deadline)](docs/scenarios/S69-write-deadline-slow-consumer.md)、[S70 write_timeout 策略](docs/scenarios/S70-write-timeout-policy.md)、[S71 slow_consumer_stats 分类型统计](docs/scenarios/S71-slow-consumer-stats.md)、[S72 Connz RTT 与 sort=rtt](docs/scenarios/S72-connz-rtt.md)、新增 [S73 Connz TLS 元数据与 peer 证书](docs/scenarios/S73-connz-tls-metadata.md)、新增 [S74 Go RDN subject 格式化](docs/scenarios/S74-go-rdn-subject-formatting.md)、新增 [S75 Fast producer stall gate](docs/scenarios/S75-fast-producer-stall-gate.md)、新增 [S76 no_fast_producer_stall](docs/scenarios/S76-no-fast-producer-stall.md)、新增 [S77 Stale Connection 统计](docs/scenarios/S77-stale-connection-stats.md)、新增 [S78 队列组 stall 规划](docs/scenarios/S78-queue-group-stall-planning.md)）。上述是官方 Rust 客户端定向差分子集，**不是 nats-server v2.15.4 完整 1:1，不是 1.0**。真实 filestore 格式与崩溃恢复、完整 Interest/WorkQueue/consumer/File 业务、复制与集群仍未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
> 它**不是**完整 `nats-server 2.15.4` 的替代品；集群/routes/gateways/leafnodes、JWT/operator/多账户、NKey 其余能力、MQTT、WebSocket JWT cookie/集群 ws_connect_urls、完整 TLSMap/LDAP DN 与高级 TLS、leaf-over-WebSocket、完整配置文件/热重载、完整监控投影（如 `/connz` 的非默认账户 name_tag/account、真实 MQTT 客户端字段、`jwt`/`issuer_key`/`tags`、Go 程序化 filter_subject，及 `/accountz`/`/subsz` 的动态 `$SYS`）等仍缺失或仅子集。总体 1:1 目标仍在后续轮次推进，当前不会把局部覆盖声称为全量等价。

## 已实现场景

| 场景 | 已实现行为 | 文档 |
|---|---|---|
| S01 | TCP 监听；初始 `INFO`；`CONNECT` 增量选项与默认值；`PING`/`PONG`；首次 `PONG` 后 protocol 1 的 `connect_info` | [S01](docs/scenarios/S01-handshake.md) |
| S02 | `SUB`/`PUB`；字面主题、`*`、`>`；回复主题；二进制与空载荷；echo=true 副本 | [S02](docs/scenarios/S02-pub-sub.md) |
| S03 | 本地队列组：每个队列组每发布一次投递；同组跨过滤器合并；echo=false 回退同组其他成员 | [S03](docs/scenarios/S03-queue-groups.md) |
| S04 | `UNSUB sid [max]`；达到上限先投递后自动退订；重复 SID 忽略；第二次 `CONNECT` 清理旧订阅 | [S04](docs/scenarios/S04-unsubscribe.md) |
| S05 | `HPUB`/`HMSG`；headers 透传与旧客户端剥离；`no_responders` 503；`echo:false` | [S05](docs/scenarios/S05-headers-responders.md) |
| S06 | 主题校验；pedantic 发布错误；坏协议/坏载荷关闭；最大载荷与控制行；关闭前排空错误帧 | [S06](docs/scenarios/S06-validation-errors.md) |
| S07 | 简单 `--user/--pass` 与 `--auth` token 认证；`auth_required`；token 优先；认证超时；第二次 CONNECT 重新认证 | [S07](docs/scenarios/S07-authentication.md) |
| S08 | 服务端定时 PING；PONG 清除 outstanding；`ping_max` 超限 `Stale Connection`；活动推迟心跳 | [S08](docs/scenarios/S08-keepalive.md) |
| S09 | `max_connections` 连接门禁与名额释放；`max_subscriptions` 每连接上限；退订/自动退订释放名额 | [S09](docs/scenarios/S09-resource-limits.md) |
| S10 | `authorization { users: [...] }`；每用户 publish/subscribe allow/deny；旧式权限写法；`default_permissions`；投递期 deny；第二次 CONNECT 权限切换 | [S10](docs/scenarios/S10-authorization-permissions.md) |
| S11 | TLS 传输（先明文 INFO 再升级）；mTLS 客户端证书校验；TLS Handshake First；`--tls*` 与 `tls {}` 配置块 | [S11](docs/scenarios/S11-tls.md) |
| S12 | HTTP 监控 `-m`：`/healthz` 健康检查、`/varz` 服务器/消息统计、`/connz` 连接/订阅列表 | [S12](docs/scenarios/S12-monitoring.md) |
| S13 | 内存 JetStream：`--jetstream`、STREAM.CREATE/INFO/DELETE/PURGE、MSG.GET、消息发布 PubAck、headers、内存重置 | [S13](docs/scenarios/S13-jetstream-stream-api.md) |
| S14 | JetStream Pull Consumer：CONSUMER.CREATE/INFO/DELETE、MSG.NEXT、fetch、显式 ACK、delivered/ack_floor/num_pending | [S14](docs/scenarios/S14-jetstream-pull-consumer.md) |
| S15 | JetStream pull 重投递：`-NAK` 立即重投、`ack_wait` 到期重投、交付计数、`num_redelivered`、ack_floor 仅 ACK 推进 | [S15](docs/scenarios/S15-jetstream-redelivery.md) |
| S16 | JetStream Push Consumer：`deliver_subject`、存量/新消息推送、原始 subject + ACK reply、`js.subscribe` | [S16](docs/scenarios/S16-jetstream-push-consumer.md) |
| S17 | JetStream Stream 管理：`STREAM.UPDATE/LIST/NAMES`、`MSG.DELETE`、`num_deleted`、删除后 GET 404 | [S17](docs/scenarios/S17-jetstream-stream-admin.md) |
| S18 | JetStream 条件 PURGE：`seq` 排他上界、`filter`、`keep`、num_deleted 推导；MSG.GET `next_by_subj` | [S18](docs/scenarios/S18-jetstream-purge-and-next-lookup.md) |
| S19 | JetStream DIRECT.GET：seq/last_by_subj/next_by_subj/subject 路径、Nats-* 响应头、404/503 状态、allow_direct | [S19](docs/scenarios/S19-jetstream-direct-get.md) |
| S20 | JetStream Key/Value 基础：内存 bucket、put/get、DEL/PURGE、per-subject 保留、expected-last-subject-sequence | [S20](docs/scenarios/S20-jetstream-key-value-basic.md) |
| S21 | JetStream 限额与去重：`max_msgs`、`discard=new`、`max_msg_size`、`Nats-Msg-Id`、`duplicate_window` | [S21](docs/scenarios/S21-jetstream-limits-and-dedup.md) |
| S22 | JetStream Consumer 管理：`CONSUMER.LIST/NAMES` 排序分页、条目投影、deliver_policy=new 初始状态 | [S22](docs/scenarios/S22-jetstream-consumer-admin.md) |
| S23 | JetStream KV 查询：`keys/history/watch/watchall`、ordered ephemeral consumer、`last_per_subject`、headers_only、剩余数 metadata | [S23](docs/scenarios/S23-jetstream-kv-watch-history.md) |
| S24 | JetStream Stream `max_age`：TTL 惰性到期、序列边界、过期 GET 404、duplicate_window 取 min(120s,max_age) | [S24](docs/scenarios/S24-jetstream-max-age-ttl.md) |
| S25 | JetStream DIRECT.GET 用户 headers 合并（用户在前、Nats-* 在后）与 KV `direct=true` 点级读取/墓碑 | [S25](docs/scenarios/S25-jetstream-direct-user-headers.md) |
| S26 | JetStream STREAM.NAMES subject 过滤/分页空值（null）、find_stream_name_by_subject、js.subscribe 无 stream 自动发现 | [S26](docs/scenarios/S26-jetstream-stream-names-subject.md) |
| S27 | JetStream State.bytes 精确公式（subject+headers+payload+16）与 max_bytes old 淘汰/new 拒绝（503/10077 maximum bytes exceeded） | [S27](docs/scenarios/S27-jetstream-max-bytes.md) |
| S28 | KV 持续 watch：初始 None 标记、实时 put/delete 更新、6s 空闲后交付、watch 单 key 初始/完成标记/后续 DEL | [S28](docs/scenarios/S28-jetstream-kv-live-watch.md) |
| S29 | Monitoring `/healthz`：布尔参数 ParseBool 校验（400 text/plain）、stream/consumer 缺失 400 JSON、account/stream JetStream 404/200 与 details 错误结构 | [S29](docs/scenarios/S29-monitoring-healthz.md) |
| S30 | Authorization `no_auth_user`：无凭据回退到指定 user 的权限、INFO 隐藏 auth_required、错误凭据不回退、配置校验文案 | [S30](docs/scenarios/S30-authorization-no-auth-user.md) |
| S31 | 单节点空拓扑监控：`/routez`（server_id/server_name/now/num_routes0/routes[]）、`/gatewayz` 空 maps、`/leafz` leafnodes0/leafs[] | [S31](docs/scenarios/S31-monitoring-topology.md) |
| S32 | `/accountz`：默认单账户列表 `$SYS`/`$G`、`include_unused=true` 无额外项、未知 acc 400 text；**有效 acc 详情未实现（候选 501）** | [S32](docs/scenarios/S32-monitoring-accountz.md) |
| S33 | `/connz?auth=1/true`：连接 `authorized_user`（users、no_auth_user guest）；无 auth/auth=0 不输出字段；auth=maybe 400 text | [S33](docs/scenarios/S33-monitoring-connz-auth.md) |
| S34 | `/accountz?acc=$G` 详情基础：空闲无客户端及已订阅未发布（clients/subs 动态计数）；发布后的动态统计见 S36，JetStream 开启及非空闲 `$SYS` 仍 501 未实现 | [S34](docs/scenarios/S34-monitoring-accountz-detail.md) |
| S35 | `/accountz?acc=$SYS` 空闲 JS-off 系统账户详情子集（is_system、exports4、imports1、统计56）；有客户端/JS on 仍 501 | [S35](docs/scenarios/S35-monitoring-accountz-sys-detail.md) |
| S36 | `/accountz?acc=$G` 发布后的动态 sublist 统计：match/cache 命中、插入刷新、UNSUB/RemoveBatch 失效、客户端 L1 缓存；仅 JetStream 关闭子集 | [S36](docs/scenarios/S36-monitoring-accountz-dynamic-sublist.md) |
| S37 | `/subsz`：`$G` 聚合 stats 与 `subs=1` 订阅详情（内部4条+客户端 msgs/max/qgroup/cid 排序分页/test）、原始基线 aggregate/`$SYS`、未知账户零投影、查询校验；JS off 子集 | [S37](docs/scenarios/S37-monitoring-subsz.md) |
| S38 | `/jsz`：JetStream 关闭的 disabled JSInfo 零值投影、10 参数固定解码顺序/Go 错误/溢出、leader-only 400、请求计数；JS on 为明确未实现（501） | [S38](docs/scenarios/S38-monitoring-jsz-disabled.md) |
| S39 | `/jsz` JetStream 开启（显式 `--store_dir`、无 stream、无 `$JS.API.*` 活动）：原始空账户 JSInfo、api.level5、limits/config、Accounts/Streams/Consumers/targeted/offset-limit 下的 account_details 规则；有 stream 或 API 活动后仍 501 | [S39](docs/scenarios/S39-monitoring-jsz-enabled-pristine.md) |
| S40 | `/accountz` JetStream 开启：`$G` 5 imports（含 `$JS.API.>`）与普通应用主题客户端全链路动态 stats、`jetstream_enabled:true`；JS-on `$SYS` 因参考内部统计异步漂移统一 501（v0.37 修正）；API 活动后 G 501 | [S40](docs/scenarios/S40-monitoring-accountz-jetstream.md) |
| S41 | `/subsz` JetStream 开启：`$G` 真实 stats 与 `subs=1` 详情（内部5条含 sid5 `$JS.API.>` + 客户端 msgs/qgroup/排序/test/分页）、普通主题全链路；JS-on `$SYS`/聚合/`acc=$SYS` 详情 501；API活动后 G 501 | [S41](docs/scenarios/S41-monitoring-subsz-jetstream.md) |
| S42 | `/jsz` JetStream 开启动态：内存 stream 的顶层 streams/consumers/messages/bytes/memory、API total/errors、account_details 用量、stream_detail 摘要/state/config target 投影/raft leader 计数；已有 consumer 的 consumer_detail 仍 501 | [S42](docs/scenarios/S42-monitoring-jsz-dynamic.md) |
| S43 | `/jsz?consumers=1` JetStream-on `consumer_detail`：pull consumer 的 delivered/ack_floor（含 last_active）、num_ack_pending/num_pending、target consumer config metadata 投影；pull/ACK 不计 API total/errors；S42 的 consumer_detail 501 已补齐 | [S43](docs/scenarios/S43-monitoring-jsz-consumer-detail.md) |
| S44 | `/jsz?consumers=1` NAK 重投：delivered consumer_seq/stream_seq、delivered与ack_floor last_active、num_redelivered 0→1→0、num_ack_pending/num_pending；重投ACK/第二条消息/断开；pull/NAK/ACK API total/errors 保持2/0 | [S44](docs/scenarios/S44-monitoring-jsz-consumer-redelivery.md) |
| S45 | JetStream durable pull 等待请求的 redelivery 与 `max_bytes` 精确预算：ack_wait/NAK/WPI 续期/TERM 后余额保留、408/409 pending headers、多 waiter 逐条轮转 | [S45](docs/scenarios/S45-jetstream-redelivery-budget.md) |
| S46 | 自定义 File Stream JSON 快照：损坏/未知版本拒绝启动、file consumer/pending/限速预留持久化、写失败 pending 与后台指数退避、优雅关闭最终提交（非官方 filestore） | [S46](docs/scenarios/S46-custom-json-snapshot-durability.md) |
| S47 | WebSocket 客户端传输（ws/wss）：HTTP Upgrade、Sec-WebSocket-Accept、Nats-No-Masking、掩码/分片/Ping-Pong/Close、复用 NATS 会话与 INFO host/port | [S47](docs/scenarios/S47-websocket-transport.md) |
| S48 | NKey 用户认证：`authorization.users[].nkey`、15 字符 INFO nonce、CONNECT nkey/sig Ed25519 验签、权限/default_permissions、`no_auth_user` NKey、/connz authorized_user | [S48](docs/scenarios/S48-nkey-user-authentication.md) |
| S49 | WebSocket Origin 校验与自定义响应头：`same_origin`、`allowed_origins` 家族、`headers` map；403/101 状态与参考 nats-server 一致 | [S49](docs/scenarios/S49-websocket-origin-and-headers.md) |
| S50 | WebSocket 专属认证覆盖、cookie 凭据与 auth_timeout：`authorization`/`no_auth_user`/`user_cookie`/`pass_cookie`/`token_cookie`/`jwt_cookie`（JWT 拒绝）、WS only 认证隔离、cookie 仅填空字段、WS INFO/auth_timeout | [S50](docs/scenarios/S50-websocket-auth-override-and-cookies.md) |
| S51 | WebSocket permessage-deflate：compression 协商固定 no-context-takeover、入站压缩/分片解压、出站 >64 字节压缩、未协商 RSV1 Close 1002 | [S51](docs/scenarios/S51-websocket-permessage-deflate.md) |
| S52 | WebSocket ping_interval：仅 WS 非零覆盖全局心跳；`/varz` websocket 配置对象（含空对象/实际端口）；`/connz` 客户端 `type:"websocket"` | [S52](docs/scenarios/S52-websocket-ping-interval-and-monitoring.md) |
| S53 | 用户/NKey `allowed_connection_types`：字符串/数组/别名解析、大写校验；STANDARD=TCP、WEBSOCKET=WS；NKey/no_auth_user 限制 | [S53](docs/scenarios/S53-allowed-connection-types.md) |
| S54 | WebSocket 专属 `tls`：独立证书路径、全局 TLS 仅 TCP、INFO `tls_required/tls_available`、WS 异步 INFO host/port | [S54](docs/scenarios/S54-websocket-dedicated-tls-and-info.md) |
| S55 | TLS `verify_and_map`：客户端证书 email/DNS/URI SAN 映射 users、与 allowed_connection_types 组合、NKey 优先、`/varz.websocket.tls_map` | [S55](docs/scenarios/S55-tls-verify-and-map.md) |
| S56 | TLS `verify: "optional"`：客户端证书可选校验、required/optional 冲突校验、TCP/WSS 矩阵、WS INFO `tls_verify` 全局语义 | [S56](docs/scenarios/S56-tls-optional-verify-and-info.md) |
| S57 | TLS `pinned_certs`：SPKI SHA256 校验、64 hex 配置校验、全局 TCP 固定、`/varz.websocket.tls_pinned_certs`；上游 WSS 不执行 pin 的实际行为 | [S57](docs/scenarios/S57-tls-pinned-certs.md) |
| S58 | TLS `allow_non_tls`：明文/TLS 共用 TCP 端口、首字节 0x16 分流、INFO tls_required/tls_available、/varz 投影；handshake_first 覆盖 | [S58](docs/scenarios/S58-tls-allow-non-tls.md) |
| S59 | TLS `handshake_first`：`auto`/`auto_fallback`/显式时长与 50ms 默认 fallback；TLS-first 与 legacy TLS/明文共存；`allow_non_tls` 组合 INFO 标记 | [S59](docs/scenarios/S59-tls-handshake-first-fallback.md) |
| S60 | 权限 `allow_responses`：默认 1 次/2m，max 与 TTL、显式 publish allow 保留、普通投递路径动态 reply 记录与权限错误 | [S60](docs/scenarios/S60-allow-responses.md) |
| S61 | 权限 queue-qualified：subscribe allow/deny 的 `"subject queue"`、通配队列名、订阅覆盖语义与投递期队列 deny | [S61](docs/scenarios/S61-queue-qualified-permissions.md) |
| S62 | TLS `min_version`：字符串 `"1.2"`/`"1.3"` 解析、`<1.2` 拒绝、默认/下限的 TLS1.2/1.3 握手行为 | [S62](docs/scenarios/S62-tls-min-version.md) |
| S63 | bcrypt 认证：users/simple password/token 的 `$2a$`/`$2b$`/`$2y$` 校验、错误凭证拒绝、connz token `[REDACTED]` | [S63](docs/scenarios/S63-bcrypt-password-auth.md) |
| S64 | WebSocket `advertise`：host[:port] 解析、启动校验、`/varz.websocket.advertise`；单机 WS/TCP INFO 无 `connect_urls` 行为 | [S64](docs/scenarios/S64-websocket-advertise.md) |
| S65 | 关闭连接环形缓冲：`max_closed_clients`、关闭原因/订阅/认证快照、`/connz?state=closed/any/all`、cid 过滤与分页；`pending_bytes` 计数由 S68 补齐、`rtt` 由 S72 补齐 | [S65](docs/scenarios/S65-closed-clients-connz.md) |
| S66 | `/connz` 排序、`subs=detail` 订阅详情与 `user`/`acc` 过滤；关闭连接 reason/stop 排序；`sort=pending` 真实计数由 S68 补齐、`sort=rtt` 由 S72 补齐 | [S66](docs/scenarios/S66-connz-sort-subscriptions-filters.md) |
| S67 | TLS `cipher_suites`：9 个 AEAD 名称解析、Go 偏好排序、TLS1.2 单套件成功/失败、TLS1.3 不受影响 | [S67](docs/scenarios/S67-tls-cipher-suites.md) |
| S68 | `max_pending` / slow consumer：65536 限制、`slow_consumers` 计数、关闭原因与真实 `pending_bytes` | [S68](docs/scenarios/S68-max-pending-slow-consumer.md) |
| S69 | `write_deadline` / `Slow Consumer (Write Deadline)`：默认 10s、100ms 官方差分、`/varz.write_deadline`、预认证不计数 | [S69](docs/scenarios/S69-write-deadline-slow-consumer.md) |
| S70 | `write_timeout` 策略：default/close/retry、CLIENT 默认 close、1024 条消息批次写超时、`/varz.write_timeout`、retry 有进展保持连接 | [S70](docs/scenarios/S70-write-timeout-policy.md) |
| S71 | `slow_consumer_stats` 分类型统计：独立 clients 计数、routes/gateways/leafs 固定 0、两个慢客户端官方差分 | [S71](docs/scenarios/S71-slow-consumer-stats.md) |
| S72 | Connz RTT：CONNECT 初始值、PING/PONG 更新、开放/关闭 `rtt`、`sort=rtt` 真实降序、Go duration 单测 | [S72](docs/scenarios/S72-connz-rtt.md) |
| S73 | Connz TLS 元数据：`tls_version`/`tls_cipher_suite`、`auth=1` 的 `tls_peer_certs` 三元组、`tls_first`、关闭记录不保留证书链 | [S73](docs/scenarios/S73-connz-tls-metadata.md) |
| S74 | Connz TLS peer subject 与 TLS map 的 Go RDN 字符串：标准字段顺序、RFC2253 转义、未知字符串属性区分 | [S74](docs/scenarios/S74-go-rdn-subject-formatting.md) |
| S75 | Fast producer stall gate：75% 阈值建立、2ms/5ms 等待与 10ms 预算、`stalls`/`stalled_clients` 计数、关闭快照 | [S75](docs/scenarios/S75-fast-producer-stall-gate.md) |
| S76 | `no_fast_producer_stall`：停滞目标不等待不投递、队列组继续下一候选、无 stalls 计数 | [S76](docs/scenarios/S76-no-fast-producer-stall.md) |
| S77 | Stale Connection 统计：`/varz.stale_connections`、`stale_connection_stats.clients`、keepalive 第三次到期关闭与关闭记录原因 | [S77](docs/scenarios/S77-stale-connection-stats.md) |
| S78 | 默认等待模式的队列组 stall：纯 `preview_match`、每组一次随机起点、`QueueChoice` 复用、等待后投递同一成员 | [S78](docs/scenarios/S78-queue-group-stall-planning.md) |
| S79 | Connz 认证元数据与 MQTT 过滤：默认 `$G` 账户开放连接 `name_tag`、`auth=0`/关闭记录省略、非空 `mqtt_client` 过滤空结果、HTTP `filter_subject` 忽略 | [S79](docs/scenarios/S79-connz-auth-metadata-mqtt-filter.md) |
| S80 | 慢消费者通知与重试恢复日志：Pending Bytes 的 Detected 通知、写超时 Detected/State、`isSlowConsumer` 状态与 Recovered、官方进程日志差分 | [S80](docs/scenarios/S80-slow-consumer-notice-recovery.md) |
| S81 | `/varz` 静态构建元数据与默认子系统投影：`git_commit`/`go`、feature flags、key algorithms、system_account、cluster/gateway/leaf/mqtt/jetstream 空对象、零值 disk_io_wait_stats、Go 风格 timeout/cpu 数值 | [S81](docs/scenarios/S81-varz-static-subsystem-projection.md) |
| S82 | `/varz.config_digest`：解析配置映射保留原始键大小写、Go `encoding/json` 排序/HTML 转义/换行、SHA-256、配置文件加载时设置 | [S82](docs/scenarios/S82-varz-config-digest.md) |
| S83 | `feature_flags` 配置覆盖：映射/严格布尔解析、键小写化、未知标志存储但忽略、`/varz.feature_flags` 默认四项受支持覆盖 | [S83](docs/scenarios/S83-feature-flags-config-merge.md) |
| S84 | `feature_flags` 启动日志：非空时输出 Feature flags/Configured（enabled/opt-out/opt-in/disabled 分类）/Unsupported，键排序、官方进程 stderr 差分 | [S84](docs/scenarios/S84-feature-flags-startup-log.md) |
| S85 | 启用 JetStream 时 `/varz.jetstream` 的 config/stats/limits 投影：物理内存 75% 上限、1TiB 存储、store_dir、sync/strict、保留/API 统计、default_max_consumers | [S85](docs/scenarios/S85-varz-jetstream-varz.md) |
| S86 | JetStream 配置启用：bool/字符串/map，map/顶层 `store_dir`/`storedir` 别名、`enabled`/`enable` 覆盖与重复错误 | [S86](docs/scenarios/S86-jetstream-config-enablement-store-dir.md) |
| S87 | JetStream 运行时配置：`strict`、`sync`/`sync_interval`、max memory/file、`domain`、`limits.default_max_consumers` 与 varz/jsz 投影 | [S87](docs/scenarios/S87-jetstream-runtime-config-fields.md) |
| S88 | JetStream `limits` 全字段与 `batch` 配置：ack pending/HA/request batch/duplicate window/batch inflight/size/timeout 与 varz/jsz 投影 | [S88](docs/scenarios/S88-jetstream-limits-fields.md) |
| S89 | `/varz.jetstream.stats` 真实 memory stream、pull consumer、两条 PubAck 与 API total/errors 的官方差分 | [S89](docs/scenarios/S89-varz-jetstream-stats-stream-api.md) |
| S90 | File storage JetStream 的 memory/storage 分类统计、`/varz.jetstream.stats`、`/jsz` 与 ACCOUNT.INFO 投影官方差分 | [S90](docs/scenarios/S90-jetstream-file-storage-stats.md) |
| S91 | `/jsz.config` 的 max_memory/max_storage、strict/sync/domain/compress_ok/limits 与官方 2 变体差分 | [S91](docs/scenarios/S91-jsz-config-max-and-limits.md) |
| S92 | JetStream `default_max_consumers` / stream `max_consumers` 限额执行与 10026 错误官方差分 | [S92](docs/scenarios/S92-jetstream-default-max-consumers-enforcement.md) |
| S93 | JetStream `max_msg_size` 包含 headers、64KiB header 上限与 10054/10097 错误官方差分 | [S93](docs/scenarios/S93-jetstream-max-message-and-header-size-limits.md) |
| S94 | JetStream 入站移除 `Nats-Request-Info` header，验证大小检查、存储与核心订阅保留官方差分 | [S94](docs/scenarios/S94-jetstream-request-info-header-stripping.md) |
| S95 | JetStream `Nats-Expected-Stream` 与 `Nats-Expected-Last-Sequence` 期望 header 校验与 10060/10071 官方差分 | [S95](docs/scenarios/S95-jetstream-expected-stream-and-last-sequence.md) |
| S96 | JetStream `Nats-Expected-Last-Msg-Id` 10070 与无 reply `Nats-Expected-Last-Subject-Sequence` 拒绝语义官方差分 | [S96](docs/scenarios/S96-jetstream-expected-last-msg-id-and-no-reply-subject-sequence.md) |
| S97 | JetStream `Nats-Expected-Last-Subject-Sequence-Subject` 覆盖、10193 缺失 sequence 与同 stream 内最后 subject seq 官方差分 | [S97](docs/scenarios/S97-jetstream-expected-subject-sequence-override.md) |
| S98 | JetStream 入站 `removeHeaderStatusIfPresent`：`NATS/1.0 200 OK` 状态行在大小检查/存储前规范化、核心订阅保留状态行 | [S98](docs/scenarios/S98-jetstream-status-header-normalization.md) |
| S99 | JetStream `Nats-Rollup` 大小写规范化：`SUB`/`ALL` 执行 rollup，`BOGUS` 错误描述使用小写值 | [S99](docs/scenarios/S99-jetstream-rollup-header-case-normalization.md) |
| S100 | JetStream 保留 header 值解析：精确大小写 key、仅跳过前导空格、保留尾随空格（`getHeader`/`sliceHeader`） | [S100](docs/scenarios/S100-jetstream-reserved-header-value-parsing.md) |
| S101 | JetStream 消息计数器 `Nats-Incr`：任意精度有符号累计、去重不增量、PubAck `val`、10168–10172 校验 | [S101](docs/scenarios/S101-jetstream-message-counter.md) |
| S102 | JetStream 消息级 TTL `Nats-TTL`：10165/10166、整数秒与 duration 整秒截断、`never`、`max_age` 交互 | [S102](docs/scenarios/S102-jetstream-message-ttl.md) |
| S103 | JetStream `STREAM.MSG.DELETE`：严格请求解码、未知字段/类型/语法 10025、空请求 10003、缺失序列 10043 | [S103](docs/scenarios/S103-jetstream-msg-delete-request-errors.md) |
| S104 | JetStream `STREAM.MSG.GET`：strict 请求校验、batch/max_bytes/选择器冲突 10003、`no_hdr`、`start_time` | [S104](docs/scenarios/S104-jetstream-msg-get-request-validation.md) |
| S105 | JetStream `STREAM.PURGE`：strict 请求/数组/类型 10025、seq+keep 10003、零值与空 filter 归一化、错误 `purged:0` | [S105](docs/scenarios/S105-jetstream-purge-request-validation.md) |
| S106 | JetStream `STREAM.NAMES`/`STREAM.LIST`：strict 分页、subject filter/SubjectsCollide、offset 夹取、错误响应 | [S106](docs/scenarios/S106-jetstream-stream-list-page-validation.md) |
| S107 | JetStream `CONSUMER.NAMES`/`CONSUMER.LIST`：strict offset 分页、解析先于 stream 查找、错误响应 | [S107](docs/scenarios/S107-jetstream-consumer-list-page-validation.md) |
| S108 | JetStream `STREAM.DELETE`/`CONSUMER.INFO`/`CONSUMER.DELETE`：空请求判定与 10038 非空拒绝 | [S108](docs/scenarios/S108-jetstream-empty-request-validation.md) |
| S109 | JetStream `DIRECT.GET`：请求校验、选择器冲突 408、`no_hdr`、缺失/禁用 stream 503 优先级 | [S109](docs/scenarios/S109-jetstream-direct-get-validation.md) |
| S110 | JetStream `STREAM.INFO`：`subjects_filter` 计数/100000 分页、`deleted_details`、strict 校验 | [S110](docs/scenarios/S110-jetstream-stream-info-subjects-and-deleted.md) |
| S111 | JetStream `DIRECT.GET`：batch/EOB、pending/last headers、`max_bytes`、`no_hdr` batch | [S111](docs/scenarios/S111-jetstream-direct-get-batch-eob.md) |
| S112 | JetStream `DIRECT.GET`：`start_time` 单消息/next/batch/no_hdr 与时间后无结果 404 | [S112](docs/scenarios/S112-jetstream-direct-get-start-time.md) |
| S113 | JetStream `DIRECT.GET`：`multi_last` 末条去重/排序、`up_to_*`、batch/max_bytes/EOB、1024 上限 | [S113](docs/scenarios/S113-jetstream-direct-get-multi-last.md) |
| S114 | JetStream `CONSUMER.PAUSE`：请求/配置 pause_until、paused/pause_remaining Info 投影（不含交付抑制） | [S114](docs/scenarios/S114-jetstream-consumer-pause-api.md) |
| S115 | JetStream `CONSUMER.PAUSE`：push/pull 暂停交付抑制、到期唤醒与恢复验证 | [S115](docs/scenarios/S115-jetstream-consumer-pause-delivery.md) |
| S116 | JetStream `$JS.<domain>.API` 路由、StreamInfo domain 投影（INFO/UPDATE/LIST，CREATE 不含） | [S116](docs/scenarios/S116-jetstream-domain-api.md) |
| S117 | JetStream `ACCOUNT.INFO` domain 投影，默认与 domain API 并发可用性 | [S117](docs/scenarios/S117-jetstream-account-info-domain.md) |
| S118 | JetStream ACK v2 回复主题（`js_ack_fc_v2`）与 v1/v2 ACK 解析 | [S118](docs/scenarios/S118-jetstream-ack-v2-subject.md) |
| S119 | JetStream `CONSUMER.RESET` 重置交付状态与 last_per_subject skip list | [S119](docs/scenarios/S119-jetstream-consumer-reset.md) |
| S120 | JetStream `CONSUMER.RESET` 边界：零值/无效 JSON/policy/push 重投 | [S120](docs/scenarios/S120-jetstream-consumer-reset-boundaries.md) |
| S121 | JetStream push consumer idle heartbeat（Last-Consumer/Last-Stream） | [S121](docs/scenarios/S121-jetstream-push-idle-heartbeat.md) |
| S122 | JetStream push flow control（`$JS.FC.*`、窗口停滞、配置校验） | [S122](docs/scenarios/S122-jetstream-push-flow-control.md) |
| S123 | JetStream flow control v2 subject（`js_ack_fc_v2`、domain/account hash） | [S123](docs/scenarios/S123-jetstream-flow-control-v2-subject.md) |
| S124 | JetStream flow control v2 空 domain `_` 与错误 fcid 忽略 | [S124](docs/scenarios/S124-jetstream-flow-control-v2-empty-domain.md) |
| S125 | JetStream ack_policy=flow_control 配置、默认值与 ACK 主题抑制 | [S125](docs/scenarios/S125-jetstream-ack-flow-control-config.md) |
| S126 | JetStream ack_policy=flow_control FC 响应头 AckAll 与 pending 触发 FC | [S126](docs/scenarios/S126-jetstream-ack-flow-control-response-headers.md) |
| S127 | JetStream ack_policy=flow_control EOS FlowControl 定时器 | [S127](docs/scenarios/S127-jetstream-ack-flow-control-eos-timer.md) |
| S128 | JetStream ack_policy=flow_control WorkQueue retention 下的 FC AckAll 消息移除 | [S128](docs/scenarios/S128-jetstream-workqueue-flow-control-ack.md) |
| S129 | JetStream Interest retention 下双 flow_control 消费者的 FC AckAll 消息移除 | [S129](docs/scenarios/S129-jetstream-interest-flow-control-ack.md) |
| S130 | JetStream ack_policy=flow_control 窗口半满触发 FC 与响应头 AckAll | [S130](docs/scenarios/S130-jetstream-flow-control-window-trigger.md) |
| S131 | JetStream WorkQueue consumer 校验（ack/deliver 策略与唯一性） | [S131](docs/scenarios/S131-jetstream-workqueue-consumer-validation.md) |
| S132 | JetStream ConsumerConfig backoff 调度、AckWait 归一化与校验 | [S132](docs/scenarios/S132-jetstream-consumer-backoff.md) |
| S133 | JetStream Pull consumer backoff 调度（3 段 + 末段封顶）与更新配置校验 | [S133](docs/scenarios/S133-jetstream-pull-backoff-update.md) |
| S134 | JetStream backoff 与 max_deliver 耗尽、delayed NAK 的交互 | [S134](docs/scenarios/S134-jetstream-backoff-exhaustion-nak.md) |
| S135 | JetStream pedantic 消费者配置的 backoff/AckWait 一致性校验 | [S135](docs/scenarios/S135-jetstream-pedantic-backoff-ackwait.md) |
| S136 | JetStream 消费者配置越界字段的 pedantic 校验与归一化 | [S136](docs/scenarios/S136-jetstream-consumer-field-normalization.md) |
| S137 | JetStream pull 请求 max_batch/max_expires/max_bytes 限制与 Go 时长文案 | [S137](docs/scenarios/S137-jetstream-pull-request-limits.md) |
| S138 | JetStream 消费者 server/stream limits 默认与校验 | [S138](docs/scenarios/S138-jetstream-consumer-limits.md) |
| S139 | JetStream 消费者校验：push max_waiting、交付主题、名称与 replicas | [S139](docs/scenarios/S139-jetstream-consumer-validation.md) |
| S140 | JetStream 消费者 API 名称路由语义（subject/payload 一致性与旧式 ephemeral） | [S140](docs/scenarios/S140-jetstream-consumer-api-names.md) |
| S141 | JetStream 消费者 filter 合法性与重叠、metadata 长度 | [S141](docs/scenarios/S141-jetstream-consumer-filter-metadata.md) |
| S142 | JetStream 消费者采样频率与 Direct 模式校验 | [S142](docs/scenarios/S142-jetstream-consumer-sampling-direct.md) |
| S143 | JetStream 消费者名称/描述长度与 durable 资产字符 | [S143](docs/scenarios/S143-jetstream-consumer-name-description.md) |
| S144 | JetStream 新式 subject filter API 校验 | [S144](docs/scenarios/S144-jetstream-consumer-subject-filter-api.md) |
| S145 | JetStream 消费者 deliver 通配符与 ack/replay policy 枚举 | [S145](docs/scenarios/S145-jetstream-consumer-deliver-wildcards-policy-enums.md) |
| S146 | JetStream 消费者 deliver_policy/priority_policy 枚举解码 | [S146](docs/scenarios/S146-jetstream-consumer-deliver-priority-policy-decoding.md) |
| S147 | JetStream 消费者 ack_wait 负值校验 | [S147](docs/scenarios/S147-jetstream-consumer-ack-wait-negative.md) |
| S148 | JetStream 消费者 API action 语义 | [S148](docs/scenarios/S148-jetstream-consumer-action-semantics.md) |
| S149 | JetStream 消费者交付策略起始位置冲突 | [S149](docs/scenarios/S149-jetstream-consumer-delivery-policy-conflicts.md) |
| S150 | JetStream 消费者 UNPIN API 校验 | [S150](docs/scenarios/S150-jetstream-consumer-unpin-api.md) |
| S151 | JetStream 消费者创建请求顶层解码与 stream_name 校验 | [S151](docs/scenarios/S151-jetstream-consumer-create-request-decoding.md) |
| S152 | JetStream 消费者枚举与 action 原始 JSON 字节保真 | [S152](docs/scenarios/S152-jetstream-consumer-enum-raw-json.md) |
| S153 | JetStream 消费者配置字段类型解码 | [S153](docs/scenarios/S153-jetstream-consumer-config-field-types.md) |
| S154 | JetStream RFC3339 时间字段解码 | [S154](docs/scenarios/S154-jetstream-rfc3339-time-fields.md) |
| S155 | JetStream STREAM.CREATE 请求顶层解码与 name 校验 | [S155](docs/scenarios/S155-jetstream-stream-create-request-decode.md) |
| S166 | JetStream StreamConfig subject_transform 与 republish 嵌套解码 | [S166](docs/scenarios/S166-jetstream-stream-config-transform-and-republish.md) |
| S167 | JetStream StreamConfig subject_transform 与 republish 语义校验 | [S167](docs/scenarios/S167-jetstream-stream-transform-semantics.md) |
| S168 | JetStream StreamConfig subject_transform 映射函数与 ValidateMapping 完整校验 | [S168](docs/scenarios/S168-jetstream-stream-transform-mapping-functions.md) |
| S169 | JetStream StreamConfig mirror 与 sources 嵌套解码 | [S169](docs/scenarios/S169-jetstream-stream-config-mirror-sources-decoding.md) |
| S170 | JetStream StreamConfig mirror 与 sources 语义校验 | [S170](docs/scenarios/S170-jetstream-stream-config-mirror-sources-semantics.md) |
| S171 | JetStream StreamConfig mirror 与 sources 跨流语义校验 | [S171](docs/scenarios/S171-jetstream-stream-config-mirror-sources-cross-stream.md) |
| S172 | JetStream StreamConfig subject_transform 运行期输入变换 | [S172](docs/scenarios/S172-jetstream-stream-input-subject-transform-runtime.md) |
| S173 | JetStream 消费者 ack_policy=none 交付语义 | [S173](docs/scenarios/S173-jetstream-consumer-ack-none-delivery.md) |
| S174 | JetStream StreamConfig republish 运行期重新发布 | [S174](docs/scenarios/S174-jetstream-stream-republish-runtime.md) |
| S175 | JetStream StreamConfig no_ack 发布响应抑制 | [S175](docs/scenarios/S175-jetstream-stream-no-ack-publish-responses.md) |
| S176 | JetStream StreamConfig sealed 与拒绝发布核心投递 | [S176](docs/scenarios/S176-jetstream-sealed-stream-and-rejected-publish-core-delivery.md) |
| S177 | JetStream StreamConfig subject_delete_marker_ttl 运行期删除标记 | [S177](docs/scenarios/S177-jetstream-subject-delete-marker-ttl-runtime.md) |
| S178 | JetStream 删除标记消费者语义与同 subject 分批到期 | [S178](docs/scenarios/S178-jetstream-delete-marker-consumers-and-repeated-subject.md) |
| S179 | JetStream Nats-Rollup 消费者 purge 语义 | [S179](docs/scenarios/S179-jetstream-rollup-consumer-purge-semantics.md) |
| S180 | JetStream 消息调度 allow_msg_schedules 与一次性 @at 触发 | [S180](docs/scenarios/S180-jetstream-message-schedules-at-once.md) |
| S181 | JetStream 消息调度 Source 内容与 TTL/Rollup 透传 | [S181](docs/scenarios/S181-jetstream-message-schedule-source-and-forwarding.md) |
| S182 | JetStream 消息调度 Subject 最后一条消息所有权 | [S182](docs/scenarios/S182-jetstream-message-schedule-subject-ownership.md) |
| S183 | JetStream 消息调度 @every 重复触发 | [S183](docs/scenarios/S183-jetstream-message-schedule-every-repeating.md) |
| S184 | JetStream 消息调度 cron 六字段与预定义别名 | [S184](docs/scenarios/S184-jetstream-message-schedule-cron.md) |
| S185 | JetStream 消息调度触发、消费者交付与 Purge 状态 | [S185](docs/scenarios/S185-jetstream-message-schedule-consumer-delivery.md) |
| S186 | JetStream 重复调度状态在目标消息删除后的保留 | [S186](docs/scenarios/S186-jetstream-message-schedule-state-after-target-delete.md) |
| S187 | JetStream 调度取消状态在取消消息删除后的保留 | [S187](docs/scenarios/S187-jetstream-message-schedule-cancel-state-after-cancel-message-delete.md) | v0.550.0 修复；schedule_next 改为 HashMap<String, JsScheduleState>（Active(OffsetDateTime)/Removed），普通消息取消写 Removed，STREAM.MSG.DELETE 不修改，扫描遇 Removed 跳过，仅缺失回退，新调度覆盖为 Active；S187A @every 2s 首目标 seq2 后普通 cancel seq3，等待 2500ms 流 messages=2/first=1/last=3，删除 seq3 后再等待 2500ms 仍 messages=2/first=1/last=3，seq1 调度保留；新调度 seq4 触发目标 seq5，最终 messages=4/first=1/last=5；S187B */2 * * * * * 普通取消 seq3 删除前后均 messages=2/first=1/last=3；1 normalized event 与官方一致；未验证 file/重启持久化等边界见文档 |
| S188 | JetStream 消息调度状态的文件快照持久化与重启恢复 | [S188](docs/scenarios/S188-jetstream-message-schedule-file-state-restart.md) | v0.551.0 修复；自定义 file snapshot 新增可选 schedule_next（subject + Active RFC3339/Removed null），保存时仅保留仍含 Nats-Schedule 消息的 subject，载入恢复 Active/Removed，旧快照缺失字段回退；S188A @every 8s 首目标 seq4，compact seq3 后 messages=2/first=3/last=4，删除目标 seq4 后 messages=1，重启后立即/500ms 均 1/3/4，原定下一到期生成 seq5，最终 2/3/5；S188B @every 2s 取消 seq4 删除、compact 后 1/3/4，重启后历次检查保持 1/3/4；1 normalized event 与官方一致；测试用 compact 强制上游 sched.db 落盘；未实现上游崩溃窗口/二进制格式等边界见文档 |
| S189 | JetStream 消费者 deliver_policy 起始位置（last/new/last_per_subject） | [S189](docs/scenarios/S189-jetstream-consumer-deliver-policies.md) | v0.552.0 修复；deliver_policy=last 且 filter 无匹配时起始序列由 last_seq 改为 first_seq.max(1)，对齐上游 sseq=0 钳制到 FirstSeq；S189A 初始 INFO delivered 0/0、ack_floor 0/0（修复前 0/1、0/1），发布 match seq3 后拉取并 ACK 为 1/3；S189B last 有匹配只取最大匹配 seq3；S189C new 跳过旧消息仅取新 seq3；S189D last_per_subject 按 seq 顺序交付 a2/b2；1 normalized event 与官方一致；38 项 consumer 回归通过；其余边界见文档 |
| S190 | JetStream 消费者 by_start_time 的 filter 起始序列前推 | [S190](docs/scenarios/S190-jetstream-consumer-by-start-time-filter.md) | v0.553.0 修复；by_start_time 得时间起点后，按上游对每个 filter 取全流最早匹配，仅在 first>=sseq 且 first<nseq 时更新 nseq，最终仅 nseq>sseq 且 nseq<LastSeq 时前推；S190A 首匹配 seq3/LastSeq4 → sseq3，初始 delivered 0/2、ack 0/2、pending1（修复前 0/0）；S190B 首匹配=LastSeq 不前推，sseq1；S190C filter_subjects [a,b] 前推到 seq2，拉取 a2/b2；S190D filter 最早匹配 seq1 早于时间起点 seq2，不前推，只取 late seq3；1 normalized event 与官方一致；39 consumer 回归通过；其余边界见文档 |
| S191 | JetStream legacy ephemeral consumer 自动命名与配置投影 | [S191](docs/scenarios/S191-jetstream-legacy-ephemeral-consumer-auto-name.md) | v0.554.0 修复；legacy 无名 ephemeral 自动名由 ephemeral_N 改为随机22字符 base62 输入→SHA-256前8字节→8字符 base62，碰撞重试；上游 o.cfg 在命名前复制，顶层 name=生成名但 config.name 为空并按 omitempty 省略；候选在 legacy_autoname 时移除 config.name；S191A 两次创建名字均为8字符、无 ephemeral_ 前缀、彼此不同，config_name_present=false，按生成名 INFO 匹配；修复前名字长度11且 config.name 等于生成名；名称生成与 config.name 写回两项敏感性均触发4事件差异；1 normalized event 与官方一致；40 consumer 回归通过；其余边界见文档 |
| S192 | JetStream last_per_subject 在 max_msgs_per_subject=1 时的起始序列 | [S192](docs/scenarios/S192-jetstream-last-per-subject-max-msgs-per-subject.md) | v0.555.0 修复；last_per_subject 读取 mmp，mmp==1 时按上游直接 next_seq=first_seq.max(1) 且不建 skip list；mmp!=1 保留按 filter 各 subject 最后消息建 skip list；S192A mmp1 首匹配 seq2 但起点 FirstSeq=1，初始 delivered/ack stream_seq=0、pending1（修复前 1）；A 拉取/ACK 1/2，再发布 target2 seq4 可正常交付；S192B mmp1 filter 无匹配起点仍1、pending0（修复前起点2）；S192C mmp2 对照仍 skip-list 起点 seq2、初始1/2；1 normalized event 与官方一致；41 consumer 回归通过；其余边界见文档 |
| S193 | JetStream 消费者空切片、可选字段省略与 FilterSubject 回退 | [S193](docs/scenarios/S193-jetstream-consumer-empty-slices-filter-fallback.md) | v0.556.0 修复；filter_subjects 空数组/null 不再遮蔽 filter_subject；校验后按 Go omitempty 移除空/null 切片、空可选字符串、null 时间指针与 priority_policy:none；S193A filter_subjects:[] + filter_subject s193a.a 初始 pending2、一次 batch2 拉取 seq1/3（修复前 seq1/2）、ACK 后 delivered/ack stream_seq3；S193B last_per_subject 同配置创建成功、起始 seq3、初始2/2、pending1、拉取/ACK b-a2；S193C null/空 backoff、priority_groups、description、deliver_group、sample_freq、priority_policy:none、opt_start_time、pause_until 均省略且过滤交付正确；1 normalized event 与官方一致；修复前10事件差异，禁用切片归一化仍8差异；42 consumer 回归通过；其余边界见文档 |
| S194 | JetStream 消费者 opt_start_seq/direct/sourcing 零值省略与 action=create 幂等 | [S194](docs/scenarios/S194-jetstream-consumer-zero-omitempty-action-create.md) | v0.557.0 修复；omitempty 清理表加入 opt_start_seq/direct/sourcing，移除 null/0/false；S194A 基础创建后以同语义配置+opt_start_seq:0/direct:false/sourcing:false 执行 action=create，参考幂等成功、候选修复前400/10148；action=update 参考成功、候选修复前因开始序列键差异400/10003；S194B 三者 null 创建参考省略、候选修复前保留 null；修复后创建/动作/INFO 均省略三个键；1 normalized event 与官方一致；修复前4事件差异，禁用三个清理键仍4差异；43 consumer 回归通过；其余边界见文档 |
| S195 | JetStream 消费者 API level 静态元数据与 pause/update/LIST 投影 | [S195](docs/scenarios/S195-jetstream-consumer-api-level-metadata.md) | v0.558.0 修复；_nats.req.level 由固定0改为按特性计算：非零 pause 或 priority→1、ack_policy=flow_control→4；S195A 普通消费者0；B 创建 pause 2099→1；C priority_overflow+g1→1；D flow_control push→4；E PAUSE 后 INFO→1、恢复→0；F 暂停后更新保留 pause 且 req.level=1；LIST 仅输出持久化 req.level；修复前10事件差异（B/C/D 创建与INFO、E暂停后INFO、F更新与INFO、LIST），强制 helper 返回0重现同样10差异；44 consumer 回归通过；其余边界见文档 |
| S196 | JetStream 消费者 pause_until 创建时 UTC 归一化 | [S196](docs/scenarios/S196-jetstream-consumer-pause-utc-normalization.md) | v0.559.0 修复；创建解析在 null 清理后将 RFC3339 pause_until 转为 UTC 存储，对应上游 normalizeConsumerConfig；S196A +08:00 偏移→2099-01-01T00:00:00Z、req.level=1；S196B -08:00 偏移→同一 UTC；S196C +08:00 且 .123456789→UTC保留纳秒；CREATE/INFO/LIST 均比较 UTC pause 与 metadata；修复前7事件差异（A/B/C创建与INFO、LIST），禁用UTC写回重现同样7差异；45 consumer 回归通过；其余边界见文档 |
| S197 | JetStream 消费者 opt_start_time 的 RFC3339Nano 规范化 | [S197](docs/scenarios/S197-jetstream-consumer-opt-start-time-canonicalization.md) | v0.560.0 修复；创建解析对 opt_start_time 保留偏移并按 Go time.Time RFC3339Nano 规则重写：尾随小数零移除、零偏移写 Z；S197A .123000000Z→.123Z；B +00:00→Z；C .120000000+08:00→.12+08:00；D pause .123000000+08:00→UTC .123Z（S196路径对照）；CREATE/INFO/LIST 比较 opt/pause/metadata；修复前7事件差异（A/B/C创建与INFO、LIST），禁用写回重现同样7差异；46 consumer 回归通过；其余边界见文档 |
| S198 | JetStream Stream mirror/sources opt_start_time 的 RFC3339Nano 规范化 | [S198](docs/scenarios/S198-jetstream-stream-source-opt-start-time-canonicalization.md) | v0.561.0 修复；stream 创建解析对 mirror 与 sources[] 的 opt_start_time 保留偏移按 RFC3339Nano 重写（尾随小数零移除、零偏移写Z）；S198A mirror .123000000Z→.123Z；B +00:00→Z；C .120000000+08:00→.12+08:00；D sources .123000000Z→.123Z；E sources .120000000+08:00→.12+08:00；STREAM.INFO 比较完整 mirror/sources 对象；修复前5事件差异（A-E INFO），禁用规范化调用重现同样5差异；3项既有mirror/source回归通过；其余边界见文档 |
| S199 | JetStream STREAM.UPDATE 对 sources opt_start_time 的 RFC3339Nano 规范化 | [S199](docs/scenarios/S199-jetstream-stream-update-source-time-canonicalization.md) | v0.562.0 修复；STREAM.UPDATE 合并字段后调用 js_normalize_stream_source_times，再执行既有校验；S199A 三次完整 UPDATE：.123000000Z→.123Z、+00:00→Z、.120000000+08:00→.12+08:00；UPDATE 响应 sources 与后续 INFO 完整 mirror/sources 对象一致；修复前6事件差异（3次update响应与3次INFO），禁用更新路径规范化调用重现同样6差异；3项mirror/source回归与S198通过；mirror不可变等边界见文档 |
| S200 | JetStream STREAM.UPDATE mirror 不可变与提升默认 subjects | [S200](docs/scenarios/S200-jetstream-stream-update-mirror-immutability.md) | v0.563.0 修复；UPDATE 捕获旧 mirror、省略/null 移除、合并后规范化时间，新 mirror 非空且不等旧值返回400/10055；移除后无 mirror/sources/subjects 时默认 subjects=[name]；S200A 改名称拒绝、B 改时间拒绝、C 完全未变成功、D 省略提升、E null提升、F 普通流新增mirror拒绝、G 等价时间表示成功；修复前10事件差异（A/B/D/E/F 的 update 与 INFO）；仅加 mirror 检查后剩 D/E INFO subjects 差异；禁用默认 subjects 重现该2差异；S198/S199/3项mirror回归通过；其余边界见文档 |
| S201 | JetStream STREAM.UPDATE 省略 subjects/sources 与默认 subjects | [S201](docs/scenarios/S201-jetstream-stream-update-omitted-subjects-sources.md) | v0.564.0 修复；UPDATE 省略 subjects/sources 时删除旧键，合并后移除 null/空数组；最终 subjects 空且无 mirror/sources→[name]，sources 存在时 subjects 保持省略；S201A 省略 subjects→[S201A]；B 省略 sources→移除sources且subjects=[S201B]；C subjects:[]→[S201C]；D sources存在+省略subjects→sources保留、subjects省略；修复前6事件差异（A/B/D的update与INFO），禁用省略移除重现同样6差异；3项stream_update与3项mirror回归通过；其余边界见文档 |
| S202 | JetStream STREAM.UPDATE 省略数值限制与 duplicate_window 默认 | [S202](docs/scenarios/S202-jetstream-stream-update-omitted-limits.md) | v0.565.0 修复；UPDATE 省略 max_consumers/max_msgs/max_bytes/max_age/max_msgs_per_subject/max_msg_size 时重置创建默认 -1/-1/-1/0/-1/-1；省略 duplicate_window 时按最终 max_age 计算默认或移除；显式提供的限制保留；S202A 全省略→全部重置且 duplicate_window=2m；S202B 仅 max_msgs=3→保留3、其余重置；修复前4个UPDATE/INFO差异，禁用默认分支重现同样4差异；其余边界见文档 |
| S203 | JetStream STREAM.UPDATE 省略基础配置默认值与显式零限制 | [S203](docs/scenarios/S203-jetstream-stream-update-basic-defaults.md) | v0.566.0 修复；UPDATE 缺省字段默认 file/limits/old/1/none/false/{}，5 个整数限制 0/<-1→-1，duplicate_window 0 视同缺省；memory 省略 storage→10052；file 省略 storage 成功并重置；S203D 显式全 0→-1/0/2m；修复前8个UPDATE/INFO差异，回退 v0.565.0 源码重现；其余边界见文档 |
| S204 | JetStream STREAM.UPDATE 省略可选与容器配置字段 | [S204](docs/scenarios/S204-jetstream-stream-update-optional-fields.md) | v0.567.0 修复；UPDATE 省略 description/metadata/subject_transform/republish/placement/no_ack/atomic/batched/discard_new_per_subject/marker TTL 时清除旧值；metadata 仅保留版本/API level 键；S204A 携带全部可选字段后省略更新；修复前2个UPDATE/INFO差异，回退 v0.566.0 源码重现；其余边界见文档 |
| S205 | JetStream STREAM.UPDATE 时间字段边界校验 | [S205](docs/scenarios/S205-jetstream-stream-update-time-validation.md) | v0.568.0 修复；UPDATE 校验 max_age 负值/小于100ms、duplicate_window 负值/大于max_age/小于100ms、marker TTL 负值，全部 500/10052 且配置不变；S205A 六个非法探针中修复前5个UPDATE+INFO差异，u5原已匹配；修复前6个差异，回退 v0.567.0 源码重现；其余边界见文档 |
| S206 | JetStream STREAM.UPDATE 计数器流特性兼容校验 | [S206](docs/scenarios/S206-jetstream-stream-update-counter-compatibility.md) | v0.569.0 修复；UPDATE 对 allow_msg_counter=true 校验 discard=new/TTL/schedules/retention!=limits，均返回 500/10052 且配置不变；S206A-D 四个探针 UPDATE 与 INFO after 修复前8差异，回退 v0.568.0 源码重现；其余边界见文档 |
| S207 | JetStream STREAM.CREATE 与 STREAM.UPDATE 副本数校验 | [S207](docs/scenarios/S207-jetstream-stream-replica-validation.md) | v0.570.0 修复；单机 CREATE 与 UPDATE 拒绝 num_replicas>5(500/10052)、<0(400/10133)、>1(500/10074)；UPDATE 失败保持配置；S207A 三个 UPDATE 探针与 C2 CREATE、INFO after 修复前5差异，CN/C6 CREATE 原已匹配；回退 v0.569.0 源码重现；其余边界见文档 |
| S208 | JetStream STREAM.UPDATE 可选对象字段校验（placement/transform/republish） | [S208](docs/scenarios/S208-jetstream-stream-update-object-validation.md) | v0.571.0 修复；UPDATE 校验 placement.preferred/空placement、transform 非法源/映射、republish 循环/非法映射并规范化；S208A 七个探针修复前7个UPDATE/INFO差异，合法tags匹配；回退 v0.570.0 源码重现；其余边界见文档 |
| S209 | JetStream STREAM.UPDATE pedantic 模式 | [S209](docs/scenarios/S209-jetstream-stream-update-pedantic.md) | v0.572.0 修复；UPDATE 解析顶层 pedantic 并从 config 合并排除；pedantic 下限制 <-1 返回 400/10157 原文案、默认 duplicate_window 大于 max_age 拒绝、republish 空源/implicit 拒绝；S209A 九个探针修复前10个UPDATE/INFO差异，回退 v0.571.0 源码重现；其余边界见文档 |
| S210 | JetStream STREAM.UPDATE pedantic TTL/rollup 与 duplicate_window 服务端上限 | [S210](docs/scenarios/S210-jetstream-stream-update-pedantic-rollup-and-duplicate-limits.md) | v0.573.0 修复；CREATE/UPDATE duplicate 默认遵循 jetstream.limits.duplicate_window，pedantic 默认 2m 超限返回 400/10157 原文案，显式超限返回 500/10052 Go duration 文案；UPDATE marker TTL 缺 TTL/rollup、schedules 缺 rollup 在 pedantic 返回 500/10052 原文案；S210 13 个事件修复前差异，回退 v0.572.1 源码重现；其余边界见文档 |
| S211 | JetStream STREAM.CREATE first_seq 初始序列与 UPDATE 配置归一化 | [S211](docs/scenarios/S211-jetstream-stream-first-seq-initial-sequence.md) | v0.574.0 修复；CREATE first_seq=N>0 初始化 first=N/last=N-1/next=N，首条发布从 N 开始；显式 0/省略移除 config first_seq；UPDATE 省略/0 仅清配置不重置 state，显式 N 只改配置；S211 22 个事件修复前差异，回退 v0.573.0 源码重现；其余边界见文档 |
| S212 | JetStream STREAM.UPDATE 请求严格解码与字段类型校验 | [S212](docs/scenarios/S212-jetstream-stream-update-request-decode.md) | v0.575.0 修复；UPDATE 复用 CREATE 请求解码：strict 顶层/嵌套未知键 10025、标量/枚举/容器/嵌套类型 Go 原文案、name 类型/255/10056、顶层 non-object/null、discard/persist 归一化；22 探针修复前 23 个事件差异（含 final_info），回退 v0.574.0 源码重现；其余边界见文档 |
| S213 | JetStream STREAM.UPDATE 字段名大小写不敏感与 name 长度边界 | [S213](docs/scenarios/S213-jetstream-stream-update-case-insensitive-fields.md) | v0.576.0 修复；Go 字段大小写折叠匹配顶层 Name/Subjects/Storage/Max_Msgs/Pedantic 等，错误文案保留原始键拼写（.Name/.Subjects/.Max_Msgs/.Pedantic），name 256 长度与 255 不匹配/非法分隔符顺序；12 探针修复前 11 个事件差异，回退 v0.575.0 源码重现；其余边界见文档 |
| S214 | JetStream STREAM.UPDATE 嵌套对象字段名大小写不敏感 | [S214](docs/scenarios/S214-jetstream-stream-update-nested-case-insensitive-fields.md) | v0.577.0 修复；嵌套 Placement.Cluster/Tags/Preferred、Subject_Transform.Src/Dest、Republish.Src/Dest/Headers_Only、Consumer_Limits.Max_Ack_Pending/Inactive_Threshold 按 Go 大小写折叠匹配并规范输出；9 探针+INFO 修复前 10 个事件差异，回退 v0.576.0 源码重现；mirror/sources 嵌套规范化已实现未单独差分 |
| S215 | JetStream STREAM.UPDATE 非 strict 嵌套未知字段回退 | [S215](docs/scenarios/S215-jetstream-stream-update-nonstrict-nested-unknown-fields.md) | v0.578.0 修复；strict=false 时 Go json.Unmarshal fallback 忽略所有层级未知字段，候选之前保留 placement/transform/republish 未知键；解码器只保留已知字段（strict 仍按原始 payload 报错）；8 探针修复前 5 个事件差异（final_info、u02/u03/u04/u06），回退 v0.577.0 源码重现 |
| S216 | JetStream STREAM.UPDATE 嵌套类型错误的原始字段拼写 | [S216](docs/scenarios/S216-jetstream-stream-update-nested-type-error-spelling.md) | v0.579.0 修复；Go UnmarshalTypeError.Field 保留原始嵌套键拼写（placement.Preferred/Tags.0、subject_transform.Src、republish.Headers_Only、consumer_limits.Max_Ack_Pending、metadata.Num）；候选 S214 规范化后错误文案小写；新增原始路径显示映射并更新 validator；11 探针修复前 10 个事件差异（u01–u10；u11 匹配），回退 v0.578.0 源码重现 |
| S217 | JetStream STREAM.UPDATE mirror_direct 与 origin allow_direct 归一化 | [S217](docs/scenarios/S217-jetstream-stream-update-mirror-direct-normalization.md) | v0.580.0 修复；UPDATE mirror 按 origin 当前 allow_direct 重算 mirror_direct，pedantic 不一致 400/10157 原文案，非 pedantic 归一化并写入响应/INFO；mirror_direct 省略默认 false、mirror 对象仍不可变；修复前 4 个事件差异（pedantic false/true、非 pedantic 降级与 INFO），回退 v0.579.0 源码重现 |
| S218 | JetStream STREAM.UPDATE 跨流校验 | [S218](docs/scenarios/S218-jetstream-stream-update-cross-stream-validation.md) | v0.581.0 修复；UPDATE 复用共享跨流校验（mirror/source max_msg_size、external delivery 前缀通配/重叠、source/mirror 环），错误类型 stream_update_response，拒绝时保持旧 config/INFO；修复前 10 个事件差异（5 个 UPDATE 与 5 个 INFO），回退 v0.580.0 源码重现；其余边界见文档 |
| S219 | JetStream STREAM.UPDATE subjects 与已有流重叠校验 | [S219](docs/scenarios/S219-jetstream-stream-update-subject-overlap.md) | v0.582.0 修复；UPDATE 按最终 subjects 与同账户其他流比较并排除自身，重叠返回 400/10065，拒绝时保持旧 config/INFO；mirror 移除提升同样受检查；修复前 6 个事件差异（3 个 UPDATE + 3 个 INFO），回退 v0.581.0 源码重现；其余边界见文档 |
| S220 | JetStream STREAM.UPDATE sources 语义校验 | [S220](docs/scenarios/S220-jetstream-stream-update-source-semantics.md) | v0.583.0 修复；UPDATE 执行与 CREATE 相同的 source 语义校验（名/重复/filter/transform/consumer/schedules），错误按 stream_update_response 返回且保持旧 config/INFO；修复前 20 个事件差异（10 个 UPDATE 与 10 个 INFO），回退 v0.582.0 源码重现；其余边界见文档 |
| S221 | JetStream STREAM.CREATE/UPDATE 显式内存与存储资源限额 | [S221](docs/scenarios/S221-jetstream-stream-resource-limits.md) | v0.584.0 修复；显式 max_memory_store/max_file_store 下按正 max_bytes 预留执行 CREATE/UPDATE 限额，超限返回 500/10028 或 500/10047 且不保存；修复前 10 个事件差异（5 个探针与 5 个 INFO），回退 v0.583.0 源码重现；动态默认容量与账户级限制见边界 |
| S222 | JetStream STREAM.UPDATE retention 切换与无消费者清空 | [S222](docs/scenarios/S222-jetstream-stream-update-retention-transition.md) | v0.585.0 修复；limits→interest 且无消费者时按 Compact(LastSeq+1) 清空消息、FirstSeq=LastSeq+1，保留 LastSeq；有消费者及 interest→limits 保留；修复前 2 个事件差异（UPDATE 响应与 INFO），回退 v0.584.0 源码重现；其余边界见文档 |
| S223 | JetStream STREAM.UPDATE 切到 interest 后的消费者 ACK floor 清理 | [S223](docs/scenarios/S223-jetstream-stream-update-interest-ack-floor.md) | v0.586.0 修复；有消费者时切换 interest 按 ACK floor/投递/pending/filter 清理已满足兴趣条件的历史消息，pending/未 ACK 保留；修复前 2 个事件差异（UPDATE 响应与 INFO），回退 v0.585.0 源码重现；其余边界见文档 |
| S224 | JetStream STREAM.UPDATE max_msg_size 与限速消费者 burst | [S224](docs/scenarios/S224-jetstream-stream-update-max-msg-size-rate-burst.md) | v0.587.0 修复；UPDATE max_msg_size 变化时刷新 rate_limit_bps>0 消费者的 burst，保留 tokens（降 burst 受限、升 burst 不灌满）；修复前 1 个事件差异（2 秒窗口投递数），回退 v0.586.0 源码重现；其余边界见文档 |
| S225 | JetStream 限速消费者 burst 的 MaxPayload 回退 | [S225](docs/scenarios/S225-jetstream-rate-burst-max-payload-fallback.md) | v0.588.0 修复；max_msg_size 非正时 burst 回退服务器 max_payload（否则 1MiB），统一消费者创建/更新/STREAM.UPDATE 三处计算；修复前 1 个事件差异（2 秒窗口投递数），回退 v0.587.0 源码重现；其余边界见文档 |
| S226 | JetStream mirror/sources 顶层运行时状态投影 | [S226](docs/scenarios/S226-jetstream-mirror-sources-status.md) | v0.589.0 修复；CREATE/INFO/UPDATE/LIST 补齐顶层 mirror/sources（name、lag、active、filter_subject、subject_transforms、external），无消息初始状态投影；修复前 12 个事件差异，回退 v0.588.0 源码重现；运行期复制等边界见文档 |
| S227 | JetStream mirror 流创建时的初始追赶 | [S227](docs/scenarios/S227-jetstream-mirror-initial-backfill.md) | v0.590.0 修复；origin 已有消息后创建无 filter/transform 的 memory mirror，候选同步复制既有消息（subject/payload/headers/time，本地 seq 续排），参考亦在异步追赶后出现；修复前 2 个事件差异（mirror_info、mirror_messages），回退 v0.589.0 源码重现；仅初始追赶，实时复制等边界见文档 |
| S228 | JetStream mirror 后续发布的实时复制 | [S228](docs/scenarios/S228-jetstream-mirror-live-copy.md) | v0.591.0 修复；mirror 已存在后向 origin 发布的消息实时复制到 mirror，保留 subject/payload/headers/time 并分配本地连续 seq，唤醒 mirror 消费者；修复前 2 个事件差异（mirror_info、mirror_messages），回退 v0.590.0 源码重现；source 运行期/内部消费者/链式等边界见文档 |
| S229 | JetStream mirror 的 filter、subject_transforms、limits 与链式复制 | [S229](docs/scenarios/S229-jetstream-mirror-filter-transform-limits-chain.md) | v0.592.0 修复；mirror 序号对齐 origin 序列并保留过滤/transform 空洞，transform 源作为消费者过滤器（不匹配不复制）；验证 filter、单 transform、max_msgs=2 与两级链式 mirror 回填/实时复制；修复前 3 个事件差异，回退 v0.591.0 源码重现；其余边界见文档 |
| S230 | JetStream mirror 的 opt_start、多 transform 与 origin 删除空洞 | [S230](docs/scenarios/S230-jetstream-mirror-opt-start-transforms-gaps.md) | v0.593.0 验证增量（无生产源码改动）；验证 opt_start_seq=3、opt_start_time=既有 seq3 时间、两个非重叠 transform、origin 删除 seq2 空洞与后续实时复制；三个 mirror 均 messages=4/last=6，参考与候选 10 个事件键在时间字段归一化后零差异；其余边界见文档 |
| S231 | JetStream mirror active 的运行期心跳刷新 | [S231](docs/scenarios/S231-jetstream-mirror-active-refresh.md) | v0.594.0 修复；mirror active 改为 min(距最近消息/consumer setup 活动时间, 距 consumer 心跳相位的 1 秒取模)，空闲心跳与消息到达均刷新，健康空闲持续 <1s；修复前 3 个事件差异（before/after/idle state），回退 v0.593.0 源码重现；来源 active 仍为创建时间近似，其余边界见文档 |
| S232 | JetStream source 流的初始追赶与实时溯源 | [S232](docs/scenarios/S232-jetstream-source-runtime-backfill-live.md) | v0.595.0 实现；单个简单 source 的初始回填与后续实时复制，目标流连续本地 seq、时间=now、移除 Nats-Stream-Source/Nats-Expected-*/Nats-Batch-* 后追加 Nats-Stream-Source（origin seq、orig subject、8 字符 ident），并输出 sources[].seq；修复前 3 个事件差异（backfill_state、final_state、source_messages），回退 v0.594.0 源码重现；filter/transform/多 source/内部消费者/源 lag-active 等边界见文档 |
| S165 | JetStream StreamConfig placement 解码与 preferred 限制 | [S165](docs/scenarios/S165-jetstream-stream-config-placement-decoding.md) |
| S164 | JetStream Stream 特性约束矩阵与检查顺序 | [S164](docs/scenarios/S164-jetstream-stream-config-feature-constraints.md) |
| S163 | JetStream Stream 版本元数据与所需 API level 归一化 | [S163](docs/scenarios/S163-jetstream-stream-versioning-metadata-required-level.md) |
| S162 | JetStream Stream name/description/metadata 长度与 replicas 校验 | [S162](docs/scenarios/S162-jetstream-stream-config-name-description-metadata-replicas-limits.md) |
| S161 | JetStream Stream 默认 subjects 与校验 | [S161](docs/scenarios/S161-jetstream-stream-subjects-default-and-validation.md) |
| S160 | JetStream StreamConfig metadata 与 consumer_limits 嵌套解码 | [S160](docs/scenarios/S160-jetstream-stream-config-metadata-and-consumer-limits.md) |
| S159 | JetStream StreamConfig pedantic 模式语义校验 | [S159](docs/scenarios/S159-jetstream-stream-config-pedantic-semantics.md) |
| S158 | JetStream StreamConfig 时间字段语义校验 | [S158](docs/scenarios/S158-jetstream-stream-config-time-semantics.md) |
| S157 | JetStream StreamConfig 标量字段类型解码 | [S157](docs/scenarios/S157-jetstream-stream-config-scalar-types.md) |
| S156 | JetStream StreamConfig 集合与枚举字段解码 | [S156](docs/scenarios/S156-jetstream-stream-config-field-decoding.md) |

每个场景文档包含业务流程图、逻辑流程图、数据流程图，以及分别对应 `nats-server` 与
`nats-rs` 的两张时序图。完整索引、架构和追踪矩阵见 [docs/README.md](docs/README.md)。

## 快速开始

需要 Rust `>= 1.85`（使用 edition 2024；开发验证使用 `rustc 1.100.1`）。

```bash
cargo build --release --locked
./target/release/nats-rs -a 127.0.0.1 -p 4222 -n nats-rs-dev
```

CLI 选项：`-a/--addr`、`-p/--port`（`-1` 选择随机端口，`0` 按上游归一化为 4222）、`-n/--name`、
`--max_payload`（默认 1048576）、`--max_control_line`（默认 4096）、
`--max_connect_line`（默认 4096）、`-c/--config <file>`、`--user`、`--pass`、`--auth`、
`--tls`、`--tlscert <file>`、`--tlskey <file>`、`--tlsverify`、`--tlscacert <file>`。
`-m/--http_port <port>`（0 关闭，`-1` 随机端口）。
`--jetstream`（别名 `--js`）启用 JetStream（内存 stream 为默认子集；`--store_dir` 为受限 File storage 自定义 JSON 快照提供目录）。
`Ctrl-C` 或 SIGTERM 触发有序停止。

最小认证示例：

```bash
./target/release/nats-rs -a 127.0.0.1 -p 4222 --user alice --pass s3cret
# 客户端使用 nats://alice:s3cret@127.0.0.1:4222，或 CONNECT {"user":"alice","pass":"s3cret"}
./target/release/nats-rs -a 127.0.0.1 -p 4222 --auth topsecret
```

WebSocket 客户端监听器通过配置文件启用（与上游 `websocket {}` 同名键；当前支持
`host`/`net`、`port`、`no_tls`、`tls`、`compression`、`handshake_timeout`、`ping_interval`、
`same_origin`、`allowed_origins`、`headers`、`authorization`/`authentication`、`no_auth_user`、
`user_cookie`/`pass_cookie`/`token_cookie`/`jwt_cookie` 子集）：

```text
port: 4222
websocket {
    host: "127.0.0.1"
    port: 8080
    no_tls: true            # 无 websocket.tls 时必须显式声明；全局 tls {} 不会启用 WSS
    handshake_timeout: "2s"
    ping_interval: "200ms"  # 非零时仅覆盖 WebSocket 客户端心跳
}
```

客户端使用 `ws://127.0.0.1:8080`。需要 WSS 时在 `websocket {}` 内配置独立
`tls { cert_file/key_file/... }`，该证书与全局 TCP `tls {}` 相互独立。`compression: true`
在客户端 offer `permessage-deflate` 时协商无上下文接管压缩（官方 async-nats 默认不
offer，仍按未压缩通信）；Origin 校验、WS 专属认证/cookie/auth_timeout 已实现。
非零 `ping_interval` 仅覆盖 WebSocket 客户端，TCP 继续使用全局值；`/varz` 输出
`websocket` 配置对象，`/connz` 将 WS 连接标为 `type:"websocket"`；WSS INFO 的
`tls_required/tls_available` 与 host/port 按 WebSocket 监听器投影。JWT cookie
（启动时明确拒绝）、advertise/connect_urls、TLSMap/证书映射/高级 TLS 与完整监控字段尚未实现。

`v0.5.0` 支持上游配置文件的标量子集及 `authorization`、`tls` 块（`host/net`、`port`、`server_name`、
`max_payload`、`max_pending`、`write_deadline`、`write_timeout`、`max_control_line`、`max_connect_line`、`max_connections/max_conn`、`max_closed_clients`、
`max_subscriptions/max_subs`、`ping_interval`、`ping_max`、`allow_non_tls`、`http_port/monitor_port`、`jetstream: true`，以及
`authorization { user/password/token/timeout/users/default_permissions }`（users 条目支持 `nkey` 公钥用户、`allowed_connection_types` 与权限内 `allow_responses` bool/map；subscribe allow/deny 支持 `"subject queue"` 队列限定条目与通配队列名；password/token 值可为 bcrypt `$2a$`/`$2b$`/`$2y$` 哈希）、
`tls { cert_file/key_file/ca_file/verify/verify_and_map/pinned_certs/timeout/handshake_first（bool/on/off/auto/时长）/min_version（"1.2"/"1.3"）}`、`websocket/ws { host/net/port/no_tls/tls/advertise/compression/handshake_timeout/ping_interval }`）。
其他块、数组、未知键、publish 中的 queue-qualified 条目等会明确报错。

```text
host: "127.0.0.1"
port: 4222
server_name: "nats-rs"
max_connections: 1024
max_subscriptions: 100
ping_interval: "2m"
ping_max: 2
```

多用户权限示例：

```text
authorization {
    timeout: 0.5
    users: [
        { user: "alice", password: "alicepw", permissions: {
            publish: { allow: ["pub.*"], deny: ["pub.secret"] }
            subscribe: { allow: ["sub.*"], deny: ["sub.secret"] }
        } }
        { user: "bob", password: "bobpw", permissions: { publish: ">", subscribe: ">" } }
    ]
}
```

NKey 公钥用户示例（客户端使用官方 async-nats `ConnectOptions::with_nkey(seed)` 或
其他兼容 NATS 的 NKey 客户端；当前仅支持单账户公钥用户，JWT/operator/creds 未实现）：

```text
authorization {
    users: [
        { nkey: "U...public-user-nkey..." permissions: { publish: ["orders.>"], subscribe: [">"] } }
    ]
    # 可选：no_auth_user 也可指向该 NKey，无凭据连接将获得该用户权限
}
```

官方 `nats-py` 的最小示例：

```python
import asyncio
import nats

async def main():
    nc = await nats.connect("nats://127.0.0.1:4222")
    got = asyncio.get_running_loop().create_future()
    await nc.subscribe("demo.*", cb=lambda msg: got.set_result(msg))
    await nc.flush()
    await nc.publish("demo.hello", b"world", headers={"X-Demo": "yes"})
    msg = await asyncio.wait_for(got, 2)
    print(msg.subject, msg.data, msg.headers)
    await nc.close()

asyncio.run(main())
```

## 测试与验证

```bash
# Rust 单元测试 + TCP 集成测试
cargo test --all-targets --locked

# 官方 nats-py 互操作（隔离目录安装固定版本）
python3 -m pip install --target /tmp/nats-py-deps -r tests/interop/requirements.txt
PYTHONPATH=/tmp/nats-py-deps python3 tests/interop/nats_py_smoke.py \
  --binary target/release/nats-rs
PYTHONPATH=/tmp/nats-py-deps python3 tests/interop/nats_py_governance.py \
  --binary target/release/nats-rs
PYTHONPATH=/tmp/nats-py-deps python3 tests/interop/nats_py_authorization.py \
  --binary target/release/nats-rs
PYTHONPATH=/tmp/nats-py-deps python3 tests/interop/nats_py_tls.py \
  --binary target/release/nats-rs
python3 tests/differential/monitoring.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/jetstream.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/jetstream_consumers.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/jetstream_redelivery.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/jetstream_push.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/jetstream_admin.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/jetstream_cleanup.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/jetstream_direct.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/jetstream_kv.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/jetstream_limits.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/jetstream_consumer_admin.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/jetstream_kv_watch.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/jetstream_ttl.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/jetstream_direct_headers.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/jetstream_stream_names_subject.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/jetstream_max_bytes.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/jetstream_kv_live_watch.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/monitoring_healthz.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/authorization_no_auth_user.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/monitoring_topology.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/monitoring_accountz.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/monitoring_connz_auth.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/monitoring_accountz_detail.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs

# 下载并校验官方 v2.15.4 二进制，然后逐帧差分
python3 tests/differential/core_protocol.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/governance.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/authorization.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
python3 tests/differential/tls.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
```

**干净环境验证**（推荐；使用全新的 `CARGO_HOME`/`CARGO_TARGET_DIR`/临时目录，
对官方 nats-server v2.15.4 参考二进制做 SHA-256 校验，退出时删除临时根目录）：

```bash
bash scripts/clean-rust-test.sh
```

GitHub Actions [`.github/workflows/ci.yml`](.github/workflows/ci.yml) 在 `main` 与 `v*` 标签推送时执行同一 Rust-only 干净验证：下载官方 v2.15.4 Linux 参考二进制、校验固定 SHA-256、设置 `NATS_RS_OFFICIAL_REFERENCE_BIN`，并上传 `artifacts/verification/` 证据。历史 `scripts/clean-test.sh` 的 77 步 Python/nats-py 辅助套件仅作为迁移资料保留，不是当前 CI 或 1.0 门禁。

最近一次验证的命令、计数、报告路径和覆盖边界见
[docs/verification.md](docs/verification.md)。证据文件保存在
`artifacts/verification/v0.595.0/`（历史版本的证据仍保留在各自目录）。

## 版本

- Rust 包/标签：`0.595.0` / `v0.595.0`（[CHANGELOG.md](CHANGELOG.md)）
- 被追踪的 nats-server：`2.15.4`
- `INFO.version`：`2.15.4`（客户端协议能力目标）；`nats-rs --version` 报告 Rust 产物版本
- 上游源码提交与参考二进制 SHA-256 见 [docs/upstream-baseline.md](docs/upstream-baseline.md)

## 目录

```text
src/                         Rust 库与可执行文件
tests/core_protocol.rs       同时覆盖协议行为的 Rust 集成测试
tests/governance.rs          认证、keepalive 与资源上限集成测试
tests/authorization.rs       多用户、权限与投递期 deny 集成测试
tests/tls.rs                 自生成 CA/证书的 TLS、mTLS、handshake-first 测试
tests/monitoring.rs          HTTP health/varz/connz、统计与分页测试
tests/jetstream.rs           内存 JetStream Stream API、发布确认与 PURGE/DELETE
tests/differential/jetstream_consumers.py   pull consumer fetch/ACK 差分
tests/differential/jetstream_redelivery.py  pull NAK/ack_wait 重投递差分
tests/differential/jetstream_push.py        push deliver_subject 推送差分
tests/differential/jetstream_admin.py       Stream update/list/names/MSG.DELETE 管理差分
tests/differential/jetstream_cleanup.py     条件 PURGE 与 next_by_subj 差分
tests/differential/jetstream_direct.py      DIRECT.GET 响应头与状态差分
tests/differential/jetstream_kv.py          KV 内存 bucket 基础操作差分
tests/differential/jetstream_limits.py      流限额与 Nats-Msg-Id 去重差分
tests/differential/jetstream_consumer_admin.py  CONSUMER.LIST/NAMES 管理差分
tests/differential/jetstream_kv_watch.py        KV keys/history/watch 差分
tests/differential/jetstream_ttl.py            max_age TTL 过期差分
tests/differential/jetstream_direct_headers.py DIRECT.GET 用户 headers 合并差分
tests/differential/jetstream_stream_names_subject.py STREAM.NAMES subject 发现/分页差分
tests/differential/jetstream_max_bytes.py      State.bytes 公式与 max_bytes 差分
tests/differential/jetstream_kv_live_watch.py  KV live watch 实时更新差分
tests/differential/monitoring_healthz.py       /healthz 查询校验与 JetStream 健康错误差分
tests/differential/authorization_no_auth_user.py no_auth_user 回退/权限/INFO/配置校验差分
tests/differential/monitoring_topology.py      /routez /gatewayz /leafz 空拓扑差分
tests/differential/monitoring_accountz.py      /accountz 默认列表与未知账户差分
tests/differential/monitoring_connz_auth.py    /connz?auth authorized_user 差分
tests/differential/monitoring_accountz_detail.py /accountz $G/$SYS 详情与动态 sublist 统计差分
tests/differential/monitoring_subsz.py  /subsz 统计/详情/查询校验差分
tests/differential/monitoring_jsz.py    /jsz JetStream disabled 投影与查询校验差分
tests/differential/monitoring_jsz_enabled.py /jsz JetStream on 原始空账户/选项规则差分
tests/differential/monitoring_accountz_jetstream.py /accountz JetStream on $G动态/$SYS基线差分
tests/differential/monitoring_subsz_jetstream.py /subsz JetStream on $G动态与详情差分
tests/differential/monitoring_jsz_dynamic.py /jsz JetStream on 动态用量/API/stream_detail差分
tests/differential/monitoring_jsz_consumer_detail.py /jsz JetStream on consumer_detail/pull/ACK差分
tests/differential/monitoring_jsz_consumer_redelivery.py /jsz JetStream on NAK重投/last_active差分
tests/differential/          标准库 Python 逐帧差分
tests/interop/               官方 nats-py 核心与治理互操作测试
docs/scenarios/              每个场景五张图、源码对应与验证矩阵
docs/verification.md         干净环境、结果与覆盖边界
docs/release-1.0-readiness.md 1.0 release 就绪评估、门禁与多语言/重构/A-B后置条件
scripts/clean-test.sh        干净环境一键验证
scripts/check-version.sh     版本/文档同步检查
artifacts/verification/      各版本实测报告与日志（当前 v0.595.0 及历史版本）
docs/kiri-testing.md         Kiri 容器冒烟说明、7检查、清理与边界
docs/rust-testing.md         Rust测试代码、外部参考差分harness与遗留Python迁移状态
docs/nats-rs-client-testing.md 官方 async-nats 官方客户端测试、发现的零限制bug与修复
scripts/kiri-smoke.ps1       Kiri 容器内候选 vs 官方 v2.15.4 的 TCP/HTTP 冒烟
tests/reference_differential.rs Rust外部参考差分harness（S40 accountz 9事件 + S41 subsz 18事件 + S42 dynamic 16事件 + S43 consumer_detail 12事件 + S44 NAK redelivery 10事件 + S45 ack_wait到期后下一次pull重投8事件 + S46 多pending ack_wait到期聚合重投6事件 + S47 同一消息连续两次ack_wait到期重投7事件 + S48 delayed NAK 300ms到期重投8事件 + S49 max_deliver上限2耗尽跳转新消息6事件 + S50 max_deliver=1首交即耗尽5事件 + S51 max_deliver=0归一unlimited到期重投与ACK 5事件 + S52 max_deliver耗尽消息ACK 7事件 + S53 Progress ACK续期与连续ack_floor 6事件 + S54 TERM ACK终结pending 6事件 + S55 Double ACK确认响应6事件 + S56 Double delayed NAK确认并到期重投8事件 + S57 Double Progress ACK确认与续期6事件 + S58 Double TERM ACK确认并终结6事件 + S59 max_ack_pending上限1限制新交付7事件 + S60 max_ack_pending=0归一默认1000继续交付5事件 + S61 max_ack_pending满槽已有pending到期仍可重投5事件 + S62 max_ack_pending=2多槽限流/释放后新交付/乱序ACK floor8事件 + S63 max_ack_pending=2满槽已有pending重投/乱序ACK6事件 + S64释放槽后同批重投旧pending+新交付7事件 + S65 max_deliver=1耗尽释放max_ack_pending槽并交付新消息5事件 + S66 两个pending同时耗尽释放两个ACK槽5事件 + S67 两条先重投一次再达max_deliver=2耗尽释放槽6事件 + S68 max_deliver=2/max_ack_pending=1重投后耗尽释放单槽6事件 + S69 max_deliver=0归一unlimited与max_ack_pending=1满槽到期重投5事件 + S70同组合连续两轮重投6事件 + S71官方typed push consumer基础交付/ACK/监控push_bound4事件 + S72 typed push立即NAK重投4事件 + S73 typed push max_ack_pending=1限流/ACK释放槽交付4事件 + S74 typed push max_ack_pending=2多槽并发交付4事件 + S75 push两槽满槽阻止third/ACK释放补交third3事件 + S76 typed push ack_wait到期服务器主动定时重投4事件 + S77 typed push max_deliver=1到期耗尽不重投与ACK后floor4事件 + S78 typed push delayed NAK 300ms单条自动定时重投4事件 + S79 pull deliver_policy=by_start_sequence从第3条起始4事件 + S80 push deliver_policy=by_start_time起始4事件 + S81 typed push deliver_group两成员32条随机分发/每条仅一次3事件 + S82 typed push push_bound绑定/退订解除/重绑定5事件 + S83 typed push headers_only清空payload/Nats-Msg-Size/用户headers保留3事件 + S84 pull last_per_subject初始每subject末条skip-list+后续新消息3事件 + S85 pull last_per_subject删除快照项后剪枝/后续无重复交付3事件 + S86 pull waiting fetch等待中发布交付/到期清理3事件 + S87 pull waiting batch跨多次发布部分填充/num_waiting 1→1→0/no_wait部分排空终止8事件 + S88 pull max_waiting=1拒绝第二并发waiter且保留首个4事件 + S89 pull waiting客户端断开/兴趣丢失清理孤儿waiter3事件 + S90 pull idle heartbeat 200ms维持等待batch超过400ms缺失检测期限3事件 + S91 pull max_waiting=1带heartbeat溢出请求不立即409保持pending4事件 + S92 pull last_per_subject TTL到期剪枝/后续无重复交付4事件 + S93 pull last_per_subject max_ack_pending=1部分快照交付/ACK释放/后续同一subject更新6事件 + S94 pull filter_subjects多过滤数组/排除非匹配/num_pending3事件 + S95 push filter_subjects多过滤数组/仅投递匹配/ACK全部2事件 + S96 pull consumer update ack_wait30s→300ms缩短pending重投等待4事件 + S97 pull consumer update max_ack_pending1→2释放新交付槽4事件 + S98 pull consumer update filter orders.a→orders.b重新计入pending/交付匹配历史4事件 + S99 pull consumer update max_deliver1→2耗尽前允许重投4事件 + S100 pull consumer update拒绝不可变deliver_policy3事件 + S101 pull consumer update headers_only true后空payload/Nats-Msg-Size5的3事件 + S102 pull consumer update拒绝不可变max_waiting3事件 + S103 pull consumer update description before→after3事件 + S104 pull consumer update metadata env before→after3事件 + S105 push consumer update ack_wait30s→300ms活跃重投4事件 + S106 push consumer update deliver_subject旧→新inbox并重绑定已有interest3事件 + S107 push deliver_subject更新后延迟interest再绑定/交付4事件 + S108 push consumer update max_ack_pending1→2立即唤醒第二投5事件 + S109 push非匹配发布静默/filter更新不唤醒/新b2信号后交付历史b1+新b2的7事件 + S110 push deliver_subject旧interest拒绝/解除后forceExpirePending立即重投4事件 + S111 push reserved deliver_subject拒绝且原路可用4事件 + S112 pull→push模式更新拒绝3事件 + S113 push→pull模式更新拒绝且原push仍可用4事件 + S114 deliver_subject切换forceExpirePending跳过已达max_deliver pending并ackpending降0的3事件 + S115 deliver_subject切换立即force-expire已计划delayed NAK并新路径重投3事件 + S116 push max_ack_pending 2→1保留2个in-flight、两ACK后补投的5事件 + S117 pull fetch max_bytes=130只交付可容纳a,b并拒绝c的2事件 + S118 等待pull max_bytes跨publish累计与409 pending头字节的2事件 + S119 等待timeout 408 pending字节与非pending-idle heartbeat last-seq头的2事件 + S120 pull max_request_batch/bytes/expires超限409描述与边界合法的4事件 + S121 部分交付后idle heartbeat Last-Consumer2/Last-Stream2及剩余batch继续的4事件 + S122 pull update max_request limits 2/200/500ms→5/300/1s生效与新限拒绝的5事件 + S123 更新清零旧上限并允许新4/250/800ms请求的2事件 + S124 更新清除headers_only/description/metadata并收到完整payload的3事件 + S125 pull filter_subjects数组更新重算pending并交付b,c的3事件 + S126 push filter_subjects数组更新ACK条件refill修复并交付历史b,c,d的3事件 + S127 push update全部reserved前缀拒绝且旧路径可用的4事件 + S128 push清除headers_only/description/metadata并交付完整payload的3事件 + S129 pull清除filter_subjects后交付历史b,c的3事件 + S130 push更新rate/sample/inactive三配置传播验证及清除2事件 + S131 pull创建/更新rate_limit拒绝3事件 + S132 inactive_threshold到期删除1事件 + S133等待pull请求刷新inactive_threshold的1事件 + S134 ACK刷新inactive_threshold的1事件 + S135 pull超时请求刷新inactive_threshold的1事件 + S136 ephemeral默认5s阈值到期而durable保留的1事件 + S137更新inactive_threshold重新计时的1事件 + S136扩展清除阈值后ephemeral回退默认5s到期（同1事件），共107个官方客户端测试）
```

## 许可

Apache License 2.0，见 [LICENSE](LICENSE)。
