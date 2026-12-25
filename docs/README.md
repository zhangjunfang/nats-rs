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

## 每份场景文档的图

每个场景都包含以下五张 Mermaid 图，以及一张“上游 -> Rust 对应关系”表：

1. **业务流程图**：参与者、业务动作、可见结果。
2. **逻辑流程图**：分支条件、状态转换、失败/关闭路径。
3. **数据流程图**：协议字节、结构化状态、路由结果和输出帧之间的变换。
4. **nats-server 时序图**：Go 源码中的调用顺序。
5. **nats-rs 时序图**：Rust 实现中的异步任务与调用顺序。

Mermaid 图使用 GitHub 原生渲染，不依赖外部图片生成器。

## 当前版本

- Rust 包/标签：`v0.249.0`
- 行为目标：`nats-server v2.15.4`
- 上游提交：`0045630c9d65e23d6173642b071d4c5d78d0de87`
- INFO 中 `version` 字段：`2.15.4`，表示该协议兼容目标；Rust 产物版本由 `nats-rs --version` 报告。
- v0.249.0 的 S219/S220 扩展 File storage 自定义JSON快照：为durable pull与push consumer保存config/delivered/ack_floor/pending与绝对投递时间，启动accept前恢复；S219的C1两次停止重启恢复delivered2/pending1/floor1并保持ACK后floor3/pending0；S220的durable push C2恢复config/state，重启后重新订阅同一deliver_subject得到push_bound=true并交付新three，ACK后floor3/pending0在第二次重启仍保持。v0.249.0 的 S221 进一步官方验证durable pull的delayed NAK跨重启：2秒delay经持久化`redeliver_at`恢复后到期重投one，delivery2、num_redelivered1，最终floor3/2/pending0。v0.249.0 的 S222 进一步官方验证durable pull的ack_wait2000ms到期跨重启：恢复pending后fetch等待到期重投one，delivery2、delivered2/1、num_redelivered1，最终floor2/1/pending0。v0.249.0 的 S223 从File存活消息重建Nats-Msg-Id去重表：重启后同ID返回原seq1/duplicate=true且不存second，新ID存seq2，state messages/bytes/last_seq与参考一致。v0.249.0 的 S224修复File `published_at`恢复：按snapshot消息原始RFC3339时间计算age，max_age跨重启按原发布时刻到期，File max_age3000ms最终messages0/bytes0/first_seq2/last_seq1。v0.249.0 的 S225 验证S224时间恢复与consumer pending终结的交互：File max_age2000ms跨重启到期后stream清空、consumer ack_floor1/1、pending0、redelivered0。v0.249.0 的 S226 增加后台max_age清理：维护循环每tick对各stream到期并持久化File快照；等待1400ms且不调用JetStream API时，/jsz显示stream messages0/bytes0/first_seq2/last_seq1、consumer ack_floor1/1/ackpending0。v0.249.0 的 S227 将自定义File快照consumer保存从仅durable扩展到所有consumer，验证named ephemeral pull E1（inactive_threshold30s、durable_name None）停止重启恢复config/state/pending并在ACK后floor1/1/pending0。v0.249.0 的 S228 修复ephemeral inactive删除未持久化：维护循环移除到期consumer后写File快照；official typed+HTTP /jsz验证E2(inactive1s)首次重启恢复、空闲3000ms consumers0、二次重启不再复活。v0.249.0 的 S229 修复恢复后的File ephemeral pull consumer忽略pending AckWait而过早删除：E3 ack_wait500ms/inactive_threshold1000ms fetch不ACK并重启，参考在重启后1250ms仍有consumer，候选修复前过期；现在pull inactive删除还要求pending满足ack_wait+阈值，2950ms两侧均删除且再次重启不复现。随机抖动/多pending/backoff等未对齐。v0.249.0 的 S230 修复active ephemeral push被inactive维护误删：File ORDERS named ephemeral push EP1（inactive_threshold1000ms）在活跃deliver_subject订阅收消息并ACK，1600ms后参考仍consumers1/push_bound=true，候选修复前已删除；现在push deliver_subject有interest即保留，无interest仍按阈值，pull仍应用pending AckWait宽限。v0.249.0 的 S231 为无interest ephemeral push到期删除分支补官方证据（无src改动）：File ORDERS named ephemeral push EP0 inactive_threshold1000ms不订阅deliver subject，1700ms后两侧/jsZ consumers=0、typed consumer缺失，重启仍缺失；现有S230 interest guard+删除持久化与参考一致。v0.249.0首次在当前Windows实体机用便携w64devkit+GNU链接兼容编译nats-rs.exe，并以官方Windows nats-server.exe v2.15.4原生运行S230/S231定向typed差分通过（2 passed/192 filtered）；尚未原生跑全量/干净重建，主要全量证据仍WSL。**S218已对齐File记录计费；但仍是自定义JSON而非上游filestore格式、无fsync/崩溃保证，waiting/heartbeat/rate等运行中状态未持久化；仍是受限子集和重大P0，1.0未达到。**
- v0.1.0 至 v0.51.0 的场景文档与验证证据仍在仓库历史及各自 `artifacts/verification/` 目录中保留。
- 未实现范围与后续轮次计划见[验证与覆盖边界](verification.md#未实现范围)。
