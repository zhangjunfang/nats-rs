# nats-rs 文档

本目录记录 `nats-rs` 对 `nats-server v2.15.4` 的行为追踪、业务场景图和验证证据。
文档中的“已对齐”只表示文末列出的验证范围内、在当前差分测试覆盖的输入上对齐；
不表示 `nats-server` 的全部功能已经实现。

- [上游基线](upstream-baseline.md)：固定提交、发布二进制校验和、源文件指纹、版本映射。
- [架构与并发模型](architecture.md)：模块、线程/任务、锁和队列边界。
- [追踪矩阵](traceability.md)：每个场景对应的上游代码、Rust 代码和测试。
- [验证方法与证据](verification.md)：干净环境、命令、测试计数和覆盖边界。
- [Kiri 容器冒烟](kiri-testing.md)：用本机 Kiri 容器运行时在真实容器内对比候选与官方 nats-server v2.15.4（原始 TCP 与监控投影）。
- [Rust 测试代码与参考差分迁移](rust-testing.md)：Rust原生测试、Rust外部参考差分harness、旧Python辅助校验的迁移状态。
- [官方 nats.rs 客户端测试](nats-rs-client-testing.md)：async-nats 0.53.0 typed JetStream测试、参考差分、官方客户端暴露的零限制归一化bug与修复。
- [1.0 release 就绪评估](release-1.0-readiness.md)：当前未达到 1.0；多语言官方客户端测试、集中重构、性能 A/B 是达到门槛后的后置阶段。

## 业务场景

| 场景 | 业务主题 | 文档 | 状态 |
|---|---|---|---|
| S01 | 连接握手、CONNECT 增量选项、PING/PONG 与 connect INFO | [S01](scenarios/S01-handshake.md) | v0.1.0 已实现并差分验证 |
| S02 | 发布/订阅、`*` 与 `>` 通配符、回复主题、二进制载荷 | [S02](scenarios/S02-pub-sub.md) | v0.1.0 已实现并差分验证 |
| S03 | 本地队列组：每发布每队列组仅一次投递、跨过滤器合并 | [S03](scenarios/S03-queue-groups.md) | v0.1.0 已实现并差分验证 |
| S04 | 立即退订、达到上限自动退订、重复 SID、第二次 CONNECT | [S04](scenarios/S04-unsubscribe.md) | v0.1.0 已实现并差分验证 |
| S05 | Headers、旧客户端剥离、no_responders 503、echo:false | [S05](scenarios/S05-headers-responders.md) | v0.1.0 已实现并差分验证 |
| S06 | 主题校验、解析错误、最大载荷、最大控制行 | [S06](scenarios/S06-validation-errors.md) | v0.1.0 已实现并差分验证：正常错误路径；边界错误文案见验证文档 |
| S07 | 简单 user/pass 与 token 认证、auth_required、token 优先、认证超时 | [S07](scenarios/S07-authentication.md) | v0.2.0 已实现并差分验证 |
| S08 | 服务端 PING/PONG keepalive、活动推迟、Stale Connection | [S08](scenarios/S08-keepalive.md) | v0.2.0 已实现并差分验证 |
| S09 | 最大连接数、每连接最大订阅数、错误与名额释放 | [S09](scenarios/S09-resource-limits.md) | v0.2.0 已实现并差分验证 |
| S10 | 多用户认证、每用户发布/订阅 allow/deny、默认权限与投递期 deny | [S10](scenarios/S10-authorization-permissions.md) | v0.3.0 已实现并差分验证 |
| S11 | TLS 传输、mTLS 客户端证书、TLS Handshake First、`tls {}` 配置 | [S11](scenarios/S11-tls.md) | v0.4.0 已实现并差分验证 |
| S12 | HTTP monitoring：healthz、varz 子集、connz 连接/订阅/分页、消息与请求计数 | [S12](scenarios/S12-monitoring.md) | v0.5.0 已实现并差分验证 |
| S13 | 内存 JetStream Stream API、发布确认、headers 存储、MSG.GET、PURGE/DELETE | [S13](scenarios/S13-jetstream-stream-api.md) | v0.6.0 已实现并差分验证 |
| S14 | JetStream pull consumer：创建/信息/删除、MSG.NEXT、fetch、显式 ACK、delivered/ack_floor/pending | [S14](scenarios/S14-jetstream-pull-consumer.md) | v0.7.0 已实现并差分验证 |
| S15 | JetStream pull 重投递：-NAK、ack_wait 到期、deliveries/consumer_seq、num_redelivered、ack_floor | [S15](scenarios/S15-jetstream-redelivery.md) | v0.8.0 已实现并差分验证 |
| S16 | JetStream push consumer：deliver_subject、存量/新消息推送、原 subject/ACK reply、js.subscribe | [S16](scenarios/S16-jetstream-push-consumer.md) | v0.9.0 已实现并差分验证 |
| S17 | JetStream Stream 管理：STREAM.UPDATE/LIST/NAMES、MSG.DELETE、num_deleted、删除后 GET 错误 | [S17](scenarios/S17-jetstream-stream-admin.md) | v0.10.0 已实现并差分验证 |
| S18 | JetStream 条件 PURGE（seq/filter/keep）与 MSG.GET next_by_subj | [S18](scenarios/S18-jetstream-purge-and-next-lookup.md) | v0.11.0 已实现并差分验证 |
| S19 | JetStream DIRECT.GET：seq/last_by_subj/next_by_subj/subject 路径、Nats-* headers、404/503、allow_direct | [S19](scenarios/S19-jetstream-direct-get.md) | v0.12.0 已实现并差分验证 |
| S20 | JetStream Key/Value 基础：内存 bucket、put/get、DEL/PURGE、per-subject 保留、expected-last-subject-sequence | [S20](scenarios/S20-jetstream-key-value-basic.md) | v0.13.0 已实现并差分验证 |
| S21 | JetStream 限额与去重：max_msgs、discard=new、max_msg_size、Nats-Msg-Id、duplicate_window | [S21](scenarios/S21-jetstream-limits-and-dedup.md) | v0.14.0 已实现并差分验证 |
| S22 | JetStream Consumer 管理：CONSUMER.LIST/NAMES 排序分页、条目投影、deliver_policy=new 初始状态 | [S22](scenarios/S22-jetstream-consumer-admin.md) | v0.15.0 已实现并差分验证 |
| S23 | JetStream KV 查询：keys/history/watch/watchall、ordered ephemeral consumer、last_per_subject、headers_only、剩余数 metadata | [S23](scenarios/S23-jetstream-kv-watch-history.md) | v0.16.0 已实现并差分验证 |
| S24 | JetStream Stream max_age：TTL 惰性到期、序列边界、GET 404、duplicate_window min(120s,max_age) | [S24](scenarios/S24-jetstream-max-age-ttl.md) | v0.17.0 已实现并差分验证 |
| S25 | DIRECT.GET 用户 headers 合并与 KV direct=true 读取：用户 headers 在前、Nats-* 在后；DEL/PURGE 墓碑 | [S25](scenarios/S25-jetstream-direct-user-headers.md) | v0.18.0 已实现并差分验证 |
| S26 | STREAM.NAMES subject 过滤/offset clamp/空 streams null、find_stream_name_by_subject、js.subscribe 无 stream 自动发现 | [S26](scenarios/S26-jetstream-stream-names-subject.md) | v0.19.0 已实现并差分验证 |
| S27 | State.bytes 精确公式（subject+headers+payload+16）与 max_bytes：old 淘汰、new 拒绝 503/10077 maximum bytes exceeded | [S27](scenarios/S27-jetstream-max-bytes.md) | v0.20.0 已实现并差分验证 |
| S28 | KV 持续 watch：初始 None、实时 put/delete 更新、6s 空闲后交付、watch 单 key 初始/完成标记/后续 DEL | [S28](scenarios/S28-jetstream-kv-live-watch.md) | v0.21.0 已覆盖并差分/互操作验证（复用 v0.16 ordered 交付路径） |
| S29 | `/healthz` 查询校验：ParseBool 400 text/plain、stream/consumer 缺失 400 JSON、JS on 的 account/stream 404 与 details 错误结构、JS off 200 ok | [S29](scenarios/S29-monitoring-healthz.md) | v0.22.0 已实现并差分验证 |
| S30 | `no_auth_user`：顶层配置校验、无凭据回退指定 user permissions、INFO 隐藏 auth_required、错误凭据不回退、配置错误文案 | [S30](scenarios/S30-authorization-no-auth-user.md) | v0.23.0 已实现并差分验证 |
| S31 | 单节点空拓扑监控：`/routez`、`/gatewayz`、`/leafz` 骨架（动态字段归一化）；空拓扑查询无额外字段 | [S31](scenarios/S31-monitoring-topology.md) | v0.24.0 已实现并差分验证 |
| S32 | `/accountz`：默认账户列表（accounts 排序归一化）、include_unused、未知 acc 400 text；有效 acc 详情未实现（候选 501） | [S32](scenarios/S32-monitoring-accountz.md) | v0.25.0 仅默认列表/未知错误已对齐；详情明确未对齐 |
| S33 | `/connz?auth=1/true`：authorized_user（users、no_auth_user）；无 auth/auth=0 不输出；auth=maybe 400 text | [S33](scenarios/S33-monitoring-connz-auth.md) | v0.26.0 已实现并差分验证 |
| S34 | `/accountz?acc=$G` 详情基础：空闲无客户端及已订阅未发布（clients/subs 动态计数）；发布后的动态统计见 S36；JetStream 开启/非空闲 `$SYS` 仍 501 | [S34](scenarios/S34-monitoring-accountz-detail.md) | v0.30.0 起空闲及未发布子集对齐；后续动态见 S36 |
| S35 | `/accountz?acc=$SYS` 空闲 JS-off 系统账户详情子集（is_system/exports4/imports1/统计56）；有客户端/JS on 仍 501 | [S35](scenarios/S35-monitoring-accountz-sys-detail.md) | v0.30.0 仅空闲 `$SYS` 子集对齐；活动详情未实现 |
| S36 | `/accountz?acc=$G` 发布后的动态 sublist 统计：match/cache 命中、插入刷新、UNSUB/RemoveBatch 失效、客户端 L1 结果缓存；JetStream 关闭子集 | [S36](scenarios/S36-monitoring-accountz-dynamic-sublist.md) | v0.31.0 对齐 JS-off 动态统计子集；JS on/`$SYS` 活动详情等未实现 |
| S37 | `/subsz`：`$G` 统计与订阅详情（内部4条+客户端 msgs/max/qgroup/cid 排序分页/test）、原始基线 aggregate/`$SYS`、未知账户零投影、Go 查询校验；JetStream 关闭子集 | [S37](scenarios/S37-monitoring-subsz.md) | v0.32.0 对齐 JS-off `$G` 动态统计/详情与原始基线子集；活动后 aggregate/`$SYS`、`$SYS` 详情、JS on 仍 501 |
| S38 | `/jsz`：JetStream 关闭的 disabled JSInfo 零值投影、参数固定解码顺序/Go 错误/溢出、leader-only 400、请求计数；JetStream 开启见 S39 | [S38](scenarios/S38-monitoring-jsz-disabled.md) | v0.33.0 对齐 JS off；v0.34.0 另增 S39 JS on 原始空账户子集 |
| S39 | `/jsz` JetStream 开启原始空账户：显式 `--store_dir`、无 stream/无 `$JS.API.*` 活动时的 JSInfo 空投影、api.level5、limits/config、account_details 派生/分页规则 | [S39](scenarios/S39-monitoring-jsz-enabled-pristine.md) | v0.34.0 仅对齐原始空账户；有 stream/API 活动、默认 store_dir、机器 limits、明细/集群等仍 501/归一化 |
| S40 | `/accountz` JetStream 开启：`$G` seed5/imports5 与普通应用主题全链路真实 stats、`jetstream_enabled:true`；API活动后G501 | [S40](scenarios/S40-monitoring-accountz-jetstream.md) | v0.35 引入；v0.37 发现参考 JS-on `$SYS` 无客户端也异步漂移（5/4、6/4、6/5），移除固定投影改为501；现11事件/11检查 |
| S41 | `/subsz` JetStream 开启：`$G` stats+`subs=1` 详情（内部5条含sid5 `$JS.API.>` + 客户端 msgs/qgroup/test/排序/分页）普通主题全链路；JS-on `$SYS`/聚合/`$SYS` 详情501；API活动后G501 | [S41](scenarios/S41-monitoring-subsz-jetstream.md) | v0.37.0 新增；JS on G普通主题动态与详情，SYS/aggregate/真实API虚拟import/stream详情等未实现 |
| S42 | `/jsz` JetStream 开启动态：顶层 stream/consumer/message/bytes/memory 用量、API total/errors、account_details用量、stream_detail摘要/state/config target投影/raft leader计数；已有consumer的consumer_detail仍501 | [S42](scenarios/S42-monitoring-jsz-dynamic.md) | v0.38.0新增；仅单节点内存stream、单账户；consumer_detail、file/Raft集群、真实镜像/来源、DIRECT.GET计数等未实现 |
| S43 | `/jsz?consumers=1` consumer_detail：delivered/ack_floor含last_active、pending计数、pull/ACK动态、config target投影（metadata仅_nats.req.level）；pull/ACK不计API counters | [S43](scenarios/S43-monitoring-jsz-consumer-detail.md) | v0.39.0新增；单节点内存pull consumer创建/交付/ACK子集；redelivery/push/等待队列/consumer更新删除/cluster等未实现 |
| S44 | `/jsz?consumers=1` NAK重投：首条delivery→NAK待重投→重投delivered2/1 num_redelivered1→ACK floor2/1 redelivered0→第二条新消息3/2→ACK3/2→断开；last_active/num_ack_pending/num_pending/API counters精确 | [S44](scenarios/S44-monitoring-jsz-consumer-redelivery.md) | v0.40.0新增；仅单节点durable pull consumer C1的立即NAK重投；ack_wait超时/多次NAK/max_deliver/延迟NAK/push/等待队列/cluster等未实现 |
| S45 | JetStream durable pull 等待请求的 redelivery 与 `max_bytes` 精确预算：到期/显式NAK/延迟NAK/WPI续期/TERM后余额保留、408/409 pending headers、多 waiter 逐条轮转 | [S45](scenarios/S45-jetstream-redelivery-budget.md) | S309–S325 已差分；仅 Memory WorkQueue `JOBS`/`W1` 指定控制组合，其余重投/优先级/File/集群未覆盖 |
| S46 | 自定义 File Stream JSON 快照：损坏/未知版本拒绝启动、file consumer/pending/限速预留持久化、写失败 pending 与后台指数退避、优雅关闭最终提交 | [S46](scenarios/S46-custom-json-snapshot-durability.md) | v0.393–v0.411 部分持久化安全/恢复子集；自定义JSON，非官方filestore，无断电/回滚/跨实现兼容 |
| S47 | WebSocket 客户端传输（ws/wss）：HTTP Upgrade、Sec-WebSocket-Accept、Nats-No-Masking、掩码/分片/Ping-Pong/Close、复用 NATS 会话与 INFO host/port | [S47](scenarios/S47-websocket-transport.md) | v0.412.0 首个 WebSocket 子集；官方 async-nats ws/wss 与参考差分核心事件通过；compression/origin/cookie/专属认证/监控投影/MQTT/leaf 未实现 |
| S48 | NKey 用户认证：`authorization.users[].nkey`、15 字符 INFO nonce、CONNECT nkey/sig Ed25519 验签、权限/default_permissions、`no_auth_user` NKey、/connz authorized_user | [S48](scenarios/S48-nkey-user-authentication.md) | v0.413.0 单服务器/单账户公钥用户 NKey 子集；官方 async-nats with_nkey 与 nats-server v2.15.4 进程 9 events 差分通过；JWT/operator/多账户/creds/NKey 其余能力未实现 |
| S49 | WebSocket Origin 校验与自定义响应头：`same_origin`、`allowed_origins` 家族、`headers` map；403/101 与官方参考一致 | [S49](scenarios/S49-websocket-origin-and-headers.md) | v0.414.0 WebSocket 安全/配置子集；官方 async-nats 正常连接 + 原始 Origin/header 探测与 nats-server v2.15.4 进程 8 events 差分通过；认证覆盖/cookie/压缩/监控未实现 |
| S50 | WebSocket 专属认证覆盖、cookie 凭据与 auth_timeout：`authorization`/`no_auth_user`/user/pass/token cookie、仅 WS 生效、cookie 仅填空字段、WS INFO auth_required | [S50](scenarios/S50-websocket-auth-override-and-cookies.md) | v0.415.0 单账户 WS 认证子集；官方 async-nats user/pass/token 与 nats-server v2.15.4 进程 10 events 差分通过；JWT cookie/operator、压缩/监控未实现 |
| S51 | WebSocket permessage-deflate：compression 协商固定 no-context-takeover、入站压缩/分片解压、出站压缩、未协商 RSV1 Close 1002 | [S51](scenarios/S51-websocket-permessage-deflate.md) | v0.416.0 压缩子集；原始 Rust 压缩客户端与官方 nats-server v2.15.4 进程 5 events 差分通过；官方 async-nats 无 offer 兼容；浏览器分帧/参数协商/监控未实现 |
| S52 | WebSocket ping_interval：仅 WS 非零覆盖全局心跳；/varz websocket 配置对象（含空对象/实际端口）；/connz type=websocket（无 websocket 布尔字段） | [S52](scenarios/S52-websocket-ping-interval-and-monitoring.md) | v0.417.0 监控/心跳子集；原始 Rust 客户端与官方 nats-server v2.15.4 进程 3 events 差分通过；官方 async-nats 多次缩短心跳后通信；advertise/ws_connect_urls/TLSMap/热重载未实现 |
| S53 | 用户/NKey allowed_connection_types：字符串/数组/别名解析、大写校验；STANDARD=TCP、WEBSOCKET=WS；NKey/no_auth_user 限制 | [S53](scenarios/S53-allowed-connection-types.md) | v0.418.0 单账户认证子集；官方 async-nats 的 TCP/WS/NKey/no_auth_user 7 组 14 events 与官方 nats-server v2.15.4 一致；TLSMap/JWT/operator/MQTT/leaf/in-process/proxy_required 未实现 |
| S54 | WebSocket 专属 tls：独立证书路径、全局 TLS 仅 TCP、WS INFO tls_required/tls_available 与 host/port、异步 INFO 修正 | [S54](scenarios/S54-websocket-dedicated-tls-and-info.md) | v0.419.0 TLS 子集；官方 async-nats 与官方 nats-server v2.15.4 进程 4 events 证书隔离差分通过；websocket.tls.map/证书映射/OCSP、全局 TLS 不启用 WSS；其余 P0 未实现 |
| S55 | TLS verify_and_map：email/DNS/URI SAN 映射 users、与 allowed_connection_types 组合、NKey 优先、/varz.websocket.tls_map | [S55](scenarios/S55-tls-verify-and-map.md) | v0.420.0 mTLS 映射子集；官方 async-nats 与官方 nats-server v2.15.4 进程 9 events 差分通过；LDAP DN 重排/完整 subject、TLSMap 高级选项、JWT/operator 未实现 |
| S56 | TLS verify: "optional"：客户端证书可选校验、required/optional 冲突校验、TCP/WSS 矩阵、WS INFO tls_verify 全局语义、/varz tls_verify | [S56](scenarios/S56-tls-optional-verify-and-info.md) | v0.421.0 TLS 子集；官方 async-nats 与官方 nats-server v2.15.4 进程 14 events（两模式）差分通过；optional 不自动映射用户、高级 TLS/证书 pin/OCSP 未实现 |
| S57 | TLS pinned_certs：64 hex SPKI SHA256 配置、全局 TCP pin 校验、WebSocket tls_pinned_certs /varz 投影；WSS pin 按上游不执行 | [S57](scenarios/S57-tls-pinned-certs.md) | v0.422.0 TLS 子集；官方 async-nats 与官方 nats-server v2.15.4 进程 7 events 差分通过；仅第一张证书 SPKI、无动态 reload/OCSP/其他传输 |
| S58 | TLS allow_non_tls：明文/TLS 共用 TCP 端口、首字节 0x16 分流、INFO tls_required/tls_available、/varz 省略 tls_required；handshake_first 覆盖 | [S58](scenarios/S58-tls-allow-non-tls.md) | v0.423.0 TLS 子集；官方 async-nats 与官方 nats-server v2.15.4 进程 4 events 差分通过；仅 TCP 首字节分流、无 PROXY protocol/fallback/高级 TLS |
| S59 | TLS handshake_first：auto/auto_fallback/显式时长与 50ms 默认 fallback；TLS-first 与 legacy TLS/明文共存；allow_non_tls 组合 INFO 标记 | [S59](scenarios/S59-tls-handshake-first-fallback.md) | v0.424.0 TLS 子集；官方 async-nats 与官方 nats-server v2.15.4 进程 4 events 差分通过；仅 TCP、无 PROXY protocol/其他 listener/高级 TLS |
| S60 | 权限 allow_responses：默认 1 次/2m、max 与 TTL、显式 publish allow 保留、普通投递路径动态 reply 记录与权限错误 | [S60](scenarios/S60-allow-responses.md) | v0.425.0 权限子集；官方 async-nats 与官方 nats-server v2.15.4 进程 11 events 差分通过；仅普通客户端投递路径，无 JS push/ack、模板/JWT/多账户 |
| S61 | 权限 queue-qualified：subscribe allow/deny 的 "subject queue"、通配队列名、订阅覆盖语义与投递期队列 deny | [S61](scenarios/S61-queue-qualified-permissions.md) | v0.426.0 权限子集；官方 async-nats 与官方 nats-server v2.15.4 进程 16 events 差分通过；仅 subscribe 队列语义/普通客户端投递路径，无缓存优化、模板/JWT/多账户 |
| S62 | TLS min_version：字符串 "1.2"/"1.3"、拒绝 <1.2、未配置默认 TLS1.2 下限、TLS1.2/1.3 握手行为 | [S62](scenarios/S62-tls-min-version.md) | v0.427.0 TLS 子集；官方 async-nats 标准连接成功 + rustls TLS1.2/1.3 探测，与官方 nats-server v2.15.4 进程 9 events 差分通过；仅 TCP 客户端端口，无 cipher/curve/OCSP/动态 reload |
| S63 | bcrypt 认证：users/simple password/token 的 `$2a$`/`$2b$`/`$2y$` 校验、错误凭证拒绝、connz token `[REDACTED]` | [S63](scenarios/S63-bcrypt-password-auth.md) | v0.428.0 认证子集；官方 async-nats 与官方 nats-server v2.15.4 进程 9 events 差分通过；仅 users/simple password/token，无 cluster/gateway/route/leaf/JWT/operator/auth callout、动态 reload |
| S64 | WebSocket advertise：host[:port] 解析、启动校验、/varz.websocket.advertise；单机 WS/TCP INFO 无 connect_urls 行为 | [S64](scenarios/S64-websocket-advertise.md) | v0.429.0 WebSocket 子集；官方 async-nats 与官方 nats-server v2.15.4 进程 9 events 差分通过；仅配置/启动校验/varz 与单机行为，无集群/route 传播与接口 IP 枚举 |
| S65 | 关闭连接环形缓冲：max_closed_clients、关闭原因/订阅/认证快照、/connz?state=closed/any/all、cid 过滤与分页 | [S65](scenarios/S65-closed-clients-connz.md) | v0.430.0 监控子集；官方 async-nats 与官方 nats-server v2.15.4 进程 9 events 差分通过；pending_bytes 固定 0，无 rtt/name_tag/account 与关闭记录持久化；sort/filter/subs=detail 由 S66 补齐 |
| S66 | /connz 排序、subs=detail 订阅详情、user/acc 过滤、关闭连接 reason/stop 排序 | [S66](scenarios/S66-connz-sort-subscriptions-filters.md) | v0.431.0 监控子集；官方 async-nats 与官方 nats-server v2.15.4 进程 17 events 差分通过；pending_bytes/rtt 排序未差分，单账户过滤边界 |
| S67 | TLS cipher_suites：9 个 rustls AEAD 名称、Go 偏好排序、TLS1.2 单套件成功/失败、TLS1.3 忽略配置 | [S67](scenarios/S67-tls-cipher-suites.md) | v0.432.0 TLS 子集；官方 async-nats + 直接 rustls 探测与官方 nats-server v2.15.4 进程 15 events 差分通过；4 个 Go CBC 与 12 个 insecure 套件拒绝 |

## 每份场景文档的图

每个场景都包含以下五张 Mermaid 图，以及一张“上游 -> Rust 对应关系”表：

1. **业务流程图**：参与者、业务动作、可见结果。
2. **逻辑流程图**：分支条件、状态转换、失败/关闭路径。
3. **数据流程图**：协议字节、结构化状态、路由结果和输出帧之间的变换。
4. **nats-server 时序图**：Go 源码中的调用顺序。
5. **nats-rs 时序图**：Rust 实现中的异步任务与调用顺序。

Mermaid 图使用 GitHub 原生渲染，不依赖外部图片生成器。

## 当前版本

- Rust 包/标签：`v0.432.0`
- 行为目标：`nats-server v2.15.4`
- 上游提交：`0045630c9d65e23d6173642b071d4c5d78d0de87`
- INFO 中 `version` 字段：`2.15.4`，表示该协议兼容目标；Rust 产物版本由 `nats-rs --version` 报告。
- 当前增量 v0.432.0（S67）：新增 `TlsCipherSuite` 9 个 rustls AEAD 枚举、`TlsConfig.cipher_suites` 与 `allow_insecure_cipher_suites`；`parse_tls_block` 精确解析上游名称，空列表/未知/非字符串/CBC/insecure 校验；`build_tls` 将 TLS1.3 与支持的 6 个 TLS1.2 AEAD 按 Go AES-GCM 偏好排序，配置时仅过滤 TLS1.2，保持全部 TLS1.3 默认套件，并设置 `ignore_client_order=true`。官方 async-nats + 直接 rustls 探测/官方 nats-server v2.15.4 进程 15 events 差分通过（ECDSA AES128/AES256/CHACHA 单套件 TLS1.2 成功与不匹配失败、TLS1.3 成功、仅 TLS1.3 名称时 TLS1.2 失败）；库单元 65→66、WebSocket 32→33，总 Rust 461，参考差分 309/884，67 场景/335 图。仅原生Windows/官方Windows exe，无WSL/Kiri。Go 的 4 个 CBC 与 12 个 insecure 名称被拒绝，默认不含 CBC；TLS1.3/TLS1.2 偏好固定为 Go AES-GCM 路径，不动态适配无 AES 硬件/FIPS；RSA 套件未差分、仅 TCP 客户端；**1.0 未达到**。依据、边界与计数见 [CHANGELOG](../CHANGELOG.md)、[就绪评估](release-1.0-readiness.md) 与 [追踪索引](traceability.md)。
- 上一增量 v0.431.0（S66）：新增 `ConnzSort`/`decode_connz_sort`、`ConnzSubsMode`/`decode_connz_subs`、`ConnzEntry` 与 `connz_sort_entries`；实现上游全部 sort 选项的字段方向与 cid 平局规则、`sort=stop|reason` 仅 closed 校验、`subs=detail` 的 `subject`/`qgroup`/`sid`/`msgs`/`max`/`cid` 详情、`user`/`acc` 过滤与 400 文本错误。`ClosedClientRecord` 改为保存 `ClientSubscriptionSnapshot`；开放与关闭连接均支持详情快照。官方 async-nats/官方 nats-server v2.15.4 进程 17 events 差分通过（三用户、不同订阅/消息/字节计数；cid/msgs_from/msgs_to/bytes_from/bytes_to/subs/uptime 排序、subs=detail、user/acc 过滤、非法 sort 与 open sort=stop 400、关闭记录 detail/reason/stop/closed acc）；库单元保持 65、WebSocket 31→32，总 Rust 459，参考差分 308/869，66 场景/330 图。仅原生Windows/官方Windows exe，无WSL/Kiri。`pending_bytes` 固定 0 且 rtt 字段未实现（sort=pending/rtt 仅零值语义），sort=last/idle/start 未单独差分；详情数组顺序为候选插入顺序而非 Go map 顺序；acc 仅当前单账户；**1.0 未达到**。依据、边界与计数见 [CHANGELOG](../CHANGELOG.md)、[就绪评估](release-1.0-readiness.md) 与 [追踪索引](traceability.md)。
- 上一增量 v0.430.0（S65）：新增 `ServerConfig.max_closed_clients`（默认 10000，配置 0 回落默认）与 `State.closed_clients` 环形快照；`ClosedReason`/`ClosedClientRecord`/`finalize_closed_client` 在正常关闭、认证失败、超过 `max_connections`、TLS 握手失败、协议/载荷错误和 keepalive stale 等路径保存 `stop`、`reason`、订阅主题、统计与 `getRawAuthUser` 语义的尝试用户名。`/connz` 支持 `state=closed`、`state=any`/`all`，保持默认 `ByCid` 排序、`cid > 0` 强制 `limit=1`、过滤后 `total` 再分页；开放与关闭记录的 `subscriptions_list` 在列表非空时输出。监控显示 cid 统一加 5，`/connz?cid=` 反查内部 cid，与官方首个外部 cid=5 对齐。官方 async-nats/官方 nats-server v2.15.4 进程 9 events 差分通过（max_closed_clients=2 下三连接环形淘汰、subs/auth/cid 过滤与分页、state=any/all、认证失败尝试用户名、非法 state 400；max_connections=1/max_closed_clients=1 下拒绝记录与原因）；库单元保持 65、WebSocket 30→31，总 Rust 458，参考差分 307/852，65 场景/325 图。仅原生Windows/官方Windows exe，无WSL/Kiri。`pending_bytes` 固定 0，无 rtt/name_tag/account/subs=detail/sort/user/acc/mqtt_client/filter_subject，无关闭记录持久化；**1.0 未达到**。依据、边界与计数见 [CHANGELOG](../CHANGELOG.md)、[就绪评估](release-1.0-readiness.md) 与 [追踪索引](traceability.md)。
- 上一增量 v0.429.0（S64）：websocket 配置新增 `advertise`（host[:port] 字符串）并保留在 `WebsocketConfig`；`Server::start` 在绑定 WS 监听器后按上游 `getConnectURLs`/`parseHostPort` 语义校验 advertise（host、host:port、`[IPv6]`、补端口/0/-1 用实际端口；非法返回 `InvalidInput`），并实现 `websocket_varz_json` 的 advertise 投影。上游单机无 route 时 `s.info.WSConnectURLs` 为空，官方 async-nats WS/TCP INFO 均无 `connect_urls`；候选不向 INFO 添加该字段（实测一致）。官方 async-nats/官方 nats-server v2.15.4 进程 9 events 差分通过（advertise host-only、host:port、未配置；WS/TCP connect_urls 空；/varz websocket.advertise 与顶层 ws_connect_urls/connect_urls）；库单元保持 65、WebSocket 29→30，总 Rust 457，参考差分 306/843，64 场景/320 图。仅原生Windows/官方Windows exe，无WSL/Kiri。advertise 仅配置/启动校验/varz + 单机行为；无 cluster/route/leaf 的 ws_connect_urls 传播、host 0.0.0.0 非本地 IP 枚举、异步 INFO 更新、lame-duck 清除；**1.0 未达到**。依据、边界与计数见 [CHANGELOG](../CHANGELOG.md)、[就绪评估](release-1.0-readiness.md) 与 [追踪索引](traceability.md)。
- 上一增量 v0.428.0（S63）：新增直接依赖 bcrypt 0.15.1；`is_bcrypt_hash` 等价上游 `^\$2[abxy]\$\d{2}\$.*`，`password_matches` 对 bcrypt 哈希调用 `bcrypt::verify`（失败关闭）否则常量时间明文比较；users、simple authorization password、token 的认证与 `authorized_user_name` 均改用该函数。token 认证的 `/connz?auth=1 authorized_user` 修正为上游的 `[REDACTED]`（users/simple 仍为用户名）。官方 async-nats 与官方 nats-server v2.15.4 进程 9 events 差分通过（users `$2b$`、simple `$2a$`、token `$2y$` 各正确连接/connz/错误凭证 AuthorizationViolation）；库单元 64→65、WebSocket 28→29，总 Rust 456，参考差分 305/834，63 场景/315 图。仅原生Windows/官方Windows exe，无WSL/Kiri。仅 users/simple password/token 的 bcrypt；无 cluster/gateway/route/leaf 密码/JWT/operator/auth callout、明文密码警告日志/动态 reload；WebSocket 复用同一认证函数但 S63 官方差分仅 TCP；**1.0 未达到**。依据、边界与计数见 [CHANGELOG](../CHANGELOG.md)、[就绪评估](release-1.0-readiness.md) 与 [追踪索引](traceability.md)。
- 上一增量 v0.427.0（S62）：`tls.min_version` 只接受字符串 `"1.2"`/`"1.3"`（`"1.0"`/`"1.1"`/未知/非字符串按上游拒绝）；`TlsConfig.min_version: Option<TlsMinVersion>`；`build_tls` 用 `with_protocol_versions`，`Tls13` 仅 `[TLS13]`，`Tls12`/未配置为 `[TLS12,TLS13]`（Go/rustls 默认下限 TLS1.2）。官方 async-nats 标准客户端在 min13/min12/default 三种配置均成功；直接 rustls TLS1.2-only/TLS1.3-only 探测与官方 nats-server v2.15.4 进程比较 9 events 全一致。官方 async-nats 0.53 无公开 min/max 版本选项，其 tls_client_config 路径预加载平台根证书在本机账户报 os error 5，因此版本探测使用直接 rustls 连接。库单元 63→64、WebSocket 27→28，总 Rust 454，参考差分 304/825，62 场景/310 图。仅 TCP 客户端端口官方差分；websocket.tls 复用同一 builder 但未单独差分；无 cipher_suites/curve_preferences/allow_insecure_cipher_suites/动态 reload、route/leaf/gateway/MQTT TLS、OCSP/CRL；**1.0 未达到**。依据、边界与计数见 [CHANGELOG](../CHANGELOG.md)、[就绪评估](release-1.0-readiness.md) 与 [追踪索引](traceability.md)。
- 上一增量 v0.426.0（S61）：subscribe 权限支持 queue-qualified `"subject queue"` allow/deny（publish 仍按上游拒绝）；`SubjectPermission::{allows_subscribe_with_queue, denies_delivery_with_queue}` 与 `PermissionsConfig` 对应方法实现 psubs/qsubs 覆盖语义、通配队列名匹配（如 `workers.*` 匹配 `workers.eu`）；SUB 传 queue、`State::deliver` 传 `subscription.queue` 执行投递期队列 deny。官方 async-nats 与官方 nats-server v2.15.4 进程 16 events 差分通过（workers 队列 allow、other/无队列拒绝、qdeny 通配队列 deny 与字面队列允许、delivery 队列 deny 三订阅矩阵）；库单元 62→63、WebSocket 26→27，总 Rust 452，参考差分 303/816，61 场景/305 图。仅原生Windows/官方Windows exe，无WSL/Kiri。仅 subscribe 队列语义与普通客户端投递路径；未实现 `loadMsgDenyFilter`/mperms 懒加载缓存、权限模板、bcrypt、nkey/JWT、多账户/跨 route、动态重载；**1.0 未达到**。依据、边界与计数见 [CHANGELOG](../CHANGELOG.md)、[就绪评估](release-1.0-readiness.md) 与 [追踪索引](traceability.md)。
- 上一增量 v0.425.0（S60）：权限 `allow_responses`（及 `publish_allow_responses`）支持 bool 与 map（max/max_msgs/max_messages/max_responses、expires/expiration/ttl），默认 max=1、expires=2m；新增 `SubjectPermission.allow_specified` 区分 nil 与显式空 publish allow；启用 allow_responses 且未显式配置 publish allow 时改为拒绝普通发布。`ClientShared` 使用 `PermissionState { permissions, replies }`，`State::deliver` 投递带 reply 消息成功后记录动态回复主题；PUB/HPUB 经 `allows_publish_or_response` 检查计数、max 与 TTL。官方 async-nats 与官方 nats-server v2.15.4 进程 11 events 差分通过（默认单次回复/二次拒绝、max=2 两次允许/三次拒绝、TTL 过期拒绝、普通发布拒绝、显式 allow 保留、请求响应）；库单元 61→62、WebSocket 25→26，总 Rust 450，参考差分 302/800，60 场景/300 图。仅原生Windows/官方Windows exe，无WSL/Kiri。仅普通客户端投递路径；JS push/ack、leaf/gateway/route、周期 prune、queue-qualified 权限、权限模板、bcrypt、nkey/JWT、多账户与动态重载等未实现；**1.0 未达到**。依据、边界与计数见 [CHANGELOG](../CHANGELOG.md)、[就绪评估](release-1.0-readiness.md) 与 [追踪索引](traceability.md)。
- 上一增量 v0.424.0（S59）：`tls.handshake_first` 支持 bool、`on`/`off`、`auto`/`auto_fallback`（50ms 默认）和显式 Go duration；`parse_duration` 支持小数单位。`client_task` 在 fallback 延迟内 `peek` 等待客户端数据：收到数据走 TLS-first 并在 TLS 后队列发送 INFO；超时则用 `tls_first_override=false` 重建 INFO、发送明文 INFO 并继续 `allow_non_tls` 首字节嗅探。`allow_non_tls` 下 TLS-first 成功 INFO 同时输出 `tls_required=true` 与 `tls_available=true`（上游只覆盖 TLSRequired，不清除 TLSAvailable）；异步 connect-info INFO 使用原始 TLS 标记。官方 async-nats 与官方 nats-server v2.15.4 进程 4 events 差分通过（TLS-first、fallback 后 legacy TLS、fallback 后明文、错误 CA）。库单元 60→61、WebSocket 24→25，总 Rust 448，参考差分 301/789，59 场景/295 图。仅原生Windows/官方Windows exe，无WSL/Kiri。仅 TCP 客户端 listener；PROXY protocol、WebSocket/MQTT/leaf/gateway TLS-first、高级 TLS/证书 pin 仅全局 TCP、WebSocket 入站 pin 不执行、JWT/operator/其他传输、官方 filestore/集群/多账户等 P0 未实现；**1.0 未达到**。依据、边界与计数见 [CHANGELOG](../CHANGELOG.md)、[就绪评估](release-1.0-readiness.md) 与 [追踪索引](traceability.md)。
- 历史逐版本 File consumer、retention、WorkQueue 与快照改动及边界以 [CHANGELOG](../CHANGELOG.md) 和各版验证证据为准；当前基线见文首版本与 [traceability.md](traceability.md)。
- v0.1.0 至 v0.51.0 的场景文档与验证证据仍在仓库历史及各自 `artifacts/verification/` 目录中保留。
- 未实现范围与后续轮次计划见[验证与覆盖边界](verification.md#未实现范围)。
