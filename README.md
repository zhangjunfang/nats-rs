# nats-rs

用 Rust 实现的 NATS 服务器，当前版本 `v0.321.0`，以
[`nats-server v2.15.4`](https://github.com/nats-io/nats-server/releases/tag/v2.15.4)
（提交 `0045630c9d65e23d6173642b071d4c5d78d0de87`）为逐场景行为基线。

> **范围声明**：`v0.321.0` 已实现并差分验证四十四个核心场景：发布订阅与 headers、
> 简单及多用户认证、每用户 publish/subscribe allow/deny（含投递期 deny）、
> 服务端 PING/PONG keepalive、最大连接数与每连接最大订阅数、TLS/mTLS 与 TLS handshake-first、
> HTTP `/healthz`、`/varz`、`/connz` 运维监控、内存 JetStream Stream API 与发布确认、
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
> `/connz?auth=1` authorized_user 投影、`/accountz?acc=$G` 空闲/未发布/发布后的动态 sublist 统计与缓存、
> `/subsz` 的 `$G` 统计与订阅详情（含内部导入投影、查询校验、过滤/分页）、`/jsz` JetStream 关闭投影与查询校验、
> `/jsz` JetStream 开启的原始空账户投影与 Accounts/分页选项规则、
> `/accountz` 与 `/subsz` 在 JetStream 开启的 `$G` 动态投影（普通应用主题；JS-on `$SYS` 参考内部统计异步漂移，不声明固定值）。
> 自 v0.36.0 起，干净环境验证还通过 [Kiri 容器冒烟](docs/kiri-testing.md) 在真实容器中对比候选与官方 nats-server v2.15.4（原始 TCP 协议与 `/jsz`、`/accountz` 投影）。
> 自 v0.41.0 起，新增 Rust 语言外部参考差分 harness（[rust-testing.md](docs/rust-testing.md)）；自 v0.43.0 起 S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50/S51/S52/S53/S54/S55/S56/S57/S58/S59/S60/S61/S62/S63/S64/S65/S66/S67/S68/S69/S70/S71/S72/S73/S74/S75/S76/S77/S78/S79/S80/S81/S82/S83/S84/S85/S86/S87/S88/S89/S90/S91/S92/S93/S94/S95/S96/S97/S98/S99/S100/S101/S102/S103/S104/S105/S106/S107/S108/S109/S110/S111/S112/S113/S114/S115/S116/S117/S118/S119/S120/S121/S122/S123/S124/S125 外部参考差分测试客户端使用官方 nats-io/nats.rs `async-nats 0.53.0`（[nats-rs-client-testing.md](docs/nats-rs-client-testing.md)）；历史 Python 辅助校验仍在迁移中。v0.321.0 的 S76–S190 覆盖单节点内存 push 的 `ack_wait` 主动定时重投、`max_deliver=1` 到期耗尽不重投、delayed NAK 自动重投、consumer `deliver_policy=by_start_sequence`/`by_start_time` 起始选择、`deliver_group` 队列成员随机起点分发、`push_bound` 生命周期、`headers_only` `Nats-Msg-Size`、pull `deliver_policy=last_per_subject` 初始每subject末条快照 skip-list/后续新消息/删除与TTL到期剪枝，以及 **pull waiting：单条fetch等待唤醒/到期清理、batch跨发布部分填充与动态 `num_waiting`、no_wait部分排空终止、max_waiting=1拒绝第二并发waiter、断开/兴趣丢失清理孤儿waiter、idle heartbeat 100状态维持等待、带心跳溢出请求不立即409**（S86–S92）；v0.100.0 补齐408超时状态帧的Nats-Pending-Messages/Nats-Pending-Bytes头；v0.101.0 的 S93 验证 last_per_subject 在 max_ack_pending=1 下部分快照交付/ACK释放与同一subject后续更新逐条交付；v0.102.0 实现 consumer `filter_subjects` 多过滤数组（pull/push匹配共享），S94 验证 pull 多过滤排除非匹配subject并正确计入num_pending；v0.103.0 的 S95 验证 typed push 多过滤仅投递匹配消息、排除非匹配并正确ACK；v0.104.0 实现 CONSUMER.CREATE action=update 的基础可变字段（ack_wait/max_deliver/max_ack_pending/headers_only）更新，S96 验证 ack_wait 从30s改为300ms后缩短现有pending重投等待；v0.105.0 的 S97 验证 update 将 max_ack_pending 1→2 后无需ACK旧pending即可交付第二条；v0.106.0 实现 update 动态替换 filter_subject，S98 验证 orders.a→orders.b 后重新计入匹配历史pending并交付；v0.107.0 的 S99 验证 max_deliver1→2在耗尽前更新允许后续重投（已耗尽后不复活）；v0.108.0 开始拒绝部分不可变更新字段（S100 deliver_policy）；v0.109.0 的 S101 验证 headers_only 更新后HMSG空payload与Nats-Msg-Size；v0.110.0 扩展不可变校验并S102验证 max_waiting 更新被拒；v0.111.0 实现 description 更新并S103验证 Info 配置更新；v0.112.0 实现 metadata 更新并S104直接断言 Info 中 env after；v0.113.0 的 S105 验证 push 侧 update ack_wait 触发活跃重投；v0.114.0 实现 push deliver_subject 动态更新并重绑定已有interest（S106）；v0.115.0 的 S107 验证目标inbox尚无interest时保持未绑定、后续订阅再绑定并交付；v0.116.0 修复 push update 后未唤醒交付（S108 max_ack_pending1→2立即refill）；v0.117.0 细化update唤醒范围并使push新消息仅唤醒匹配filter的消费者（S109：非匹配发布静默、filter更新不唤醒、新b2信号后交付历史b1+新b2）；v0.118.0 补齐deliver_subject旧interest拒绝与forceExpirePending新路径重投（S110）；v0.119.0 补齐reserved destination拒绝与pull/push模式切换拒绝（S111/S112）；v0.120.0 的 S113 单独官方验证push→pull对称拒绝分支；v0.121.0 修复forceExpirePending对已达max_deliver pending标exhausted/ackpending降0（S114）；v0.122.0 修复delayed NAK的已计划pending也被forceExpirePending立即到期并新路径重投（S115）；v0.123.0 的 S116 验证push max_ack_pending降低保留in-flight pending且仅两者ACK后才补投；v0.124.0 真实实现pull请求max_bytes字节预算及等待者跨wake扣减（S117/S118）；v0.125.0 修复pull等待idle heartbeat的last-seq头（S119）；v0.126.0 真实实现pull显式max_request_batch/max_expires/max_bytes上限与409精确描述（S120）；v0.321.0 真实修复ACK后无条件push refill导致历史游标过度跳过，S126确定性验证push filter_subjects数组更新后新信号交付历史b,c与新d。v0.321.0 的 S138–S149 实现并验证单节点内存 push consumer 的 rate_limit 逐消息令牌桶/reservation（burst 与 token/debt、rate/burst 更新保留既已发生的等待、超过 burst 时临时扩容并保留 debt），并修复 NAK/ACK 与已有 reservation 交互时的交付顺序（S147–S149：已保留交付不被后到的重投抢占；ACK 不取消/不提前释放既有计划）。v0.321.0 的 S150 修复已选 redelivery 在等待期间被原交付 ACK 删除 pending 后仍按旧 reservation 到期投递，并保持上游 consumer pending / 内存 store pending 的 ack-floor 与 num_redelivered 可观测差异。v0.321.0 的 S151/S152 进一步修复 STREAM.MSG.DELETE 删除已选 reservation 消息后仍应按协程持有的 pmsg 快照到期投递，并补齐删除消息时的 pending 终结与 first_seq/first_ts 更新语义。v0.321.0 的 S153 修复全量 STREAM.PURGE 未终结 consumer pending/未推进 ack_floor 的差异：全量 purge 后清空 pending、记录 ack_last_active，并将 ack_floor 推进到最后 delivered 与 new first seq-1；过滤/seq/keep purge 的复杂路径仍未完成。v0.321.0 的 S154/S155 补齐 filtered STREAM.PURGE 的 consumer 语义：按消费过滤范围仅终结被删pending或保留仍存活的pending，推进ack_floor，并在精确filter无剩余匹配时按上游写回delivered.stream_seq（S155发现并修复该第二层差异）；通配/多filter/seq/keep等组合仍需进一步官方验证。v0.321.0 的 S156 修复 max_msgs=1 discard old 驱逐已pending消息时未终结consumer pending：现在 max_msgs/max_bytes淘汰与TTL过期删除调用同一helper，按subject匹配consumer并移除对应pending、重算floor和记录ack_last_active；仅S156 max_msgs路径有官方差分。v0.321.0 的 S157 为 max_bytes=25旧驱逐提供独立官方证据，并修复`/jsz reserved_memory`未按上游reserveStreamResources计入memory stream的max_bytes（候选0→参考25）；ACCOUNT.INFO与file reserved_storage仍未单独验证。v0.321.0 的 S158 新增max_age=500ms过期驱逐pending的独立官方证据（无服务端改动）：TTL后R28 delivered1/1、ack_floor1/1带last_active、pending0，stream zero messages/first_seq2/last_seq1。v0.321.0 的 S159 使用官方async-nats typed `query_account`验证ACCOUNT.INFO可解析并修复响应api.total/errors硬编码0：创建max_bytes25 memory stream后typed Account报告reserved_memory25、requests total1/errors0与参考一致。v0.321.0 的 S160 修复max_msgs_per_subject同subject驱逐最旧消息时未终结对应pending（候选ackpending1/floor0 vs参考0/2），并为rollup消息删除路径接入同一helper；仅per-subject驱逐有官方差分。v0.321.0 的 S161 为rollup删除路径提供独立官方证据（无服务端改动）：Nats-Rollup sub终结pending old1并交付rolled，ACK后R30 delivered2/2、floor2/2带last_active、pending0，stream messages1/bytes60/first_seq2/last_seq2。v0.321.0 的 S162 扩展filtered purge差分到4条pending与中间删除：purge orders.a删除seq1/3保留seq2/4，R31 delivered4/4、floor1/1带last_active、ackpending2、stream bytes52/first_seq2/last_seq4/num_deleted1，参考一致且无服务端改动。v0.321.0 的 S163 实现此前缺失的`Nats-Rollup: all`：先清除整个stream并复用全量purge consumer收束helper，再存新消息；修复前候选遗留3条消息/2个pending，修复后R32 delivered3/3、floor3/3带last_active、pending0，stream messages1/bytes60/first_seq3/last_seq3。无效rollup值错误响应与keep选项仍未实现/验证。v0.321.0 的 S164 修复非法`Nats-Rollup: bogus`被当普通消息存储：现在发布预校验返回code500/err_code10111/description `rollup value invalid: "bogus"`且不存该消息，后续合法publish正常；`rollup not permitted`分支已实现但未单独验证，keep选项仍未实现/验证。v0.321.0 的 S165 为rollup not permitted提供独立官方证据（无服务端改动）：allow_rollup=false时Nats-Rollup sub被拒绝为code500/err_code10111且不存储，随后合法ok唯一存在。v0.321.0 的 S166 修复stream创建同时设置allow_rollup=true/deny_purge=true未被拒绝：现在返回code500/err_code10052 `roll-ups require the purge permission`且不创建；随后合法rollup stream VALID可创建。stream update同冲突校验尚未验证。v0.321.0 的 S167 修复STREAM.UPDATE允许更新为allow_rollup=true/deny_purge=true：现在返回typed code500/err_code10052 `roll-ups require the purge permission`并保持旧配置allow_rollup=true/deny_purge=false。v0.321.0 的 S168 扩展keep=1全流purge官方证据（无服务端改动）：3条pending中删除seq1/2保留seq3，R33 delivered3/3、floor2/2带last_active、ackpending1，stream messages1/bytes26/first_seq3/last_seq3。v0.321.0 的 S169 修复seq purge越过末尾未推进序列：`sequence(10)`清除旧3条后下一条publish必须得seq10，R34重投d1 stream_seq10、ACK后floor4/10，stream first_seq10/last_seq10；修复前候选下一条仍是seq4。v0.321.0 的 S170 修复discard_new_per_subject被忽略：max_msgs_per_subject=1/discard=new/discard_new_per_subject=true时第二条orders.a返回typed code503/err_code10077 `maximum messages per subject exceeded`，不存储也不驱逐a1，随后orders.b b1成seq2；修复前候选错误接受a2并驱逐a1。v0.321.0 的 S171 修复合法rollup header短路后续discard=new全局限制：max_msgs=1/discard=new且per-subject替换不适用时，带Nats-Rollup sub的rolled仍被拒为typed code503/err_code10077 `maximum messages exceeded`，old1保留messages1/bytes28；discard=new+被满subject替换的rollup成功路径与max_bytes替换细节尚未验证。v0.321.0 的 S172 为该rollup成功替换路径补独立官方证据（无服务端改动）：max_msgs_per_subject=1/discard=new/discard_new_per_subject=true时带Nats-Rollup sub的rolled被接受为seq2并替换old1，最终messages1/bytes60/first_seq2/last_seq2；max_bytes替换细节仍未验证。v0.321.0 的 S173 修复discard=new+max_bytes满时忽略同subject替换：max_bytes=40/max_msgs_per_subject=1下等大小第二条orders.a替换旧消息为seq2，更大第三条被拒为typed code503/err_code10077 `maximum bytes exceeded`，最终messages1/bytes28/first_seq2/last_seq2/reserved_memory40；修复前候选连等大小替换也错误拒绝。max_bytes替换的pending终结/rollup组合尚未验证。v0.321.0 的 S174 为max_bytes替换终结旧pending补独立官方证据（无服务端改动）：push R35旧aaaa pending在bbbb=seq2替换时终结，随后ACK bbbb后delivered2/2、floor2/2带last_active、ackpending0，stream messages1/bytes28/first_seq2/last_seq2。max_bytes+rollup组合仍未验证。v0.321.0 的 S175 为该组合补成功替换官方证据（无服务端改动）：max_bytes=80/discard=new/max_msgs_per_subject=1/allow_rollup=true下36字节plain旧记录60B被含rollup header的rolled记录60B替换为seq2，最终messages1/bytes60/first_seq2/last_seq2/reserved_memory80；rollup记录更大old<new的拒绝在该组合未单独验证。v0.321.0 的 S176 为该拒绝分支补独立官方证据（无服务端改动）：max_bytes=40/discard=new/max_msgs_per_subject=1/allow_rollup=true下rollup记录60B大于旧plain记录28B，被拒为typed code503/err_code10077 `maximum bytes exceeded`，old1保留messages1/bytes28/first_seq1/last_seq1。v0.321.0 的 S177 新增filtered `sequence` purge差分（无服务端改动）：4条orders.* pending中`filter("orders.a").sequence(3)`只删seq1 a1，R36 delivered4/4、floor1/1带last_active、ackpending3，stream messages3/bytes78/first_seq2/last_seq4/num_subjects2。通配purge subject/多filter混合仍未验证。v0.321.0 的 S178 新增wildcard purge subject差分（无服务端改动）：filter orders.*删除pending中的seq1 orders.a与seq3 orders.b、保留seq2 events.x；R37 delivered3/3、floor1/1带last_active、ackpending1，stream messages1/bytes26/first_seq2/last_seq3/num_deleted1。v0.321.0 的 S179 新增多filter_subjects消费者+wildcard purge官方证据（无服务端改动）：R38 filter_subjects[orders.a,orders.b]两条pending在orders.* purge时全清除，events.x seq4保留；最终delivered consumer2/stream4、floor2/4带last_active、ackpending0，stream messages1/bytes26/first_seq4/last_seq4。v0.321.0 的 S180 新增多filter_subjects部分重叠触发wider purge官方证据（无服务端改动）：R39 filter_subjects[orders.a,events.*]的seq1 a1 pending在orders.* purge时终结，events.x/y seq4/5仍pending；delivered consumer3/stream5、floor1/3带last_active、ackpending2，stream messages2/bytes52/first_seq4/last_seq5。v0.321.0 的 S181 为discard=new全局max满时同subject替换补官方证据（无服务端改动）：max_msgs=1/max_msgs_per_subject=1下orders.a a2被接受为seq2替换a1，而orders.b b1被拒为typed code503/err_code10077 `maximum messages exceeded`；最终messages1/bytes26/first_seq2/last_seq2。v0.321.0 的 S182 为同subject替换终结旧pending补官方证据（无服务端改动）：max_msgs=1/max_msgs_per_subject=1/discard=new下R40旧a1 pending在a2=seq2替换时终结，收到a2并ACK后delivered2/2、floor2/2带last_active、ackpending0，stream messages1/bytes26/first_seq2/last_seq2。v0.321.0 的 S183 修复STREAM.PURGE未执行deny_purge限制：deny_purge=true时stream.purge被拒为typed JetStream code500/ErrorCode(10110) `stream purge not permitted`，a1保持messages1/bytes26/first_seq1/last_seq1，API errors1；修复前候选错误清除了消息。deny_delete/sealed检查尚未实现/验证。v0.321.0 的 S184 修复STREAM.MSG.DELETE未执行deny_delete限制：deny_delete=true时delete_message(1)被拒为typed JetStream code500/ErrorCode(10057) `message delete not permitted`，a1保持messages1/bytes26/first_seq1/last_seq1，API errors1；修复前候选错误删除消息。sealed检查仍未实现/验证。v0.321.0 的 S185 修复sealed创建与purge拒绝：直接create sealed=true被拒为typed code500/err_code10052 `stream configuration for create can not be sealed`；先创建再update sealed=true成功，随后stream.purge被拒为typed code400/err_code10109 `invalid operation on sealed stream`，stream保持0消息、API total4/errors2；修复前候选缺少两处校验。STREAM.MSG.DELETE的sealed优先级尚未验证。v0.321.0 的 S186 修复sealed STREAM.MSG.DELETE优先级缺失：封存后delete_message(1)应被拒为typed code400/err_code10109 `invalid operation on sealed stream`且保持a1 messages1/bytes26/first_seq1/last_seq1，API total3/errors1；修复前候选错误删除。其它sealed操作仍待审计。v0.321.0 的 S187 修复STREAM.UPDATE不可解封及sealed配置规范化：update sealed=true成功并强制deny_delete=true、deny_purge=true、allow_rollup=false、discard=New、max_age0；随后update sealed=false被拒为typed code500/err_code10052 `stream configuration update can not unseal a sealed stream`，typed info仍sealed=true；修复前候选错误返回Ok且配置未规范化。v0.321.0 的 S188 修复update可取消deny_delete/deny_purge：已启用后typed update设false分别被拒为typed code500/err_code10052 `stream configuration update can not cancel deny message deletes`/`stream configuration update can not cancel deny purge`，最终两flags保持true；修复前候选两次都错误返回Ok。其它update限制仍待审计。v0.321.0 的 S189 修复STREAM.UPDATE可改storage类型：typed update把memory改为file被拒为typed code500/err_code10052 `stream configuration update can not change storage type`，typed info仍Memory；修复前候选错误返回Ok并把typed config改为File。v0.321.0 的 S190 修复STREAM.UPDATE可把retention改成WorkQueue：typed update Limits→WorkQueue被拒为typed code500/err_code10052 `stream configuration update can not change retention policy to/from workqueue`，typed info仍Limits；修复前候选错误返回Ok并显示WorkQueue而实现仍是内存limits。v0.321.0 的 S191 修复STREAM.UPDATE可启用discard_new_per_subject非法组合：discard=Old/max_msgs_per_subject=-1时update设discard_new_per_subject=true被拒为typed code500/err_code10052 `discard new per subject requires discard new policy to be set`，typed info保持Old/false/-1；修复前候选错误返回Ok并显示true。v0.321.0 的 S192 修复STREAM.CREATE可创建非法discard_new_per_subject组合：discard=Old/max_msgs_per_subject=-1时create带discard_new_per_subject=true被拒为typed code500/err_code10052 `discard new per subject requires discard new policy to be set`且不残留stream，随后合法create discard=New/max_msgs_per_subject=1成功；修复前候选非法create成功占用名称，导致合法create报stream name already in use。v0.321.0 的 S193 为UPDATE `discard_new_per_subject`上限分支补官方证据（无src改动）：discard=New/max_msgs_per_subject=-1/flag=true被拒为typed code500/err_code10052 `discard new per subject requires max msgs per subject > 0`，typed info保持Old/false/-1；现有v0.202.0校验与参考一致。v0.321.0 的 S194 修复STREAM.UPDATE可禁用allow_msg_ttl：允许TTL的stream typed update设false被拒为typed code500/err_code10052 `message TTL status can not be disabled`，typed info仍allow_message_ttl=true；修复前候选错误返回Ok。测试dev-dependency补启用async-nats server_2_11/server_2_12以使用官方typed字段。v0.321.0 的 S195 修复STREAM.UPDATE可更改allow_msg_counter：普通stream typed update设true被拒为typed code500/err_code10052 `stream configuration update can not change message counter setting`，typed info仍allow_message_counter=false；修复前候选错误返回Ok并显示true。v0.321.0 的 S196 修复allow_msg_schedules的CREATE规范化与UPDATE不可禁用：create带allow_message_schedules=true应规范化为schedules=true/allow_rollup=true/deny_purge=false；随后typed update设false被拒为typed code500/err_code10052 `message schedules can not be disabled`并保持三flags；修复前候选create未开allow_rollup且update错误返回Ok。消息调度实际执行语义尚未实现。v0.321.0 的 S197 为调度stream的discard=new互斥补官方证据（无src改动）：create allow_message_schedules=true且discard=New被拒为typed code500/err_code10052 `message scheduling cannot use discard new`且不留stream，随后合法create discard=Old成功并规范化为schedules=true/rollup=true/deny_purge=false；v0.207.0现有实现与参考一致。v0.321.0 的 S198 为UPDATE allow_msg_counter的true→false分支补官方证据（无src改动）：counter-enabled stream typed update设false被拒为typed code500/err_code10052 `stream configuration update can not change message counter setting`，typed info仍allow_message_counter=true；v0.206.0现有不等比较实现与参考一致。counter stream真实计数业务仍未实现。v0.321.0 的 S199 修复STREAM.UPDATE可把memory stream设为async persist_mode：typed update persist_mode=Some(Async)被拒为typed code500/err_code10052 `async persist mode is only supported on file storage`，typed info的persist_mode仍None；修复前候选错误返回Ok并显示Some(Async)。同时实现CREATE/UPDATE的async兼容性三约束与UPDATE persist mode不可更改，当前仅file storage错误分支有官方差分；file持久化仍未实现。v0.321.0 的 S200 为CREATE async persist_mode仅file storage约束补官方证据（无src改动）：create memory ORDERS persist_mode=Some(Async)被拒为typed code500/err_code10052 `async persist mode is only supported on file storage`且不留stream，随后默认memory create成功且persist_mode=None；v0.210.0现有create校验与参考一致。v0.321.0 的 S201 为CREATE discard_new_per_subject正数上限约束补官方证据（无src改动）：create discard=New/max_msgs_per_subject=-1/flag=true被拒为typed code500/err_code10052 `discard new per subject requires max msgs per subject > 0`且不留stream，随后合法create max=1成功typed配置New/true/1；v0.202.0现有create校验与参考一致。v0.321.0 的 S202 修复STREAM.UPDATE启用allow_msg_schedules时未规范化allow_rollup/deny_purge：普通memory stream typed update设true后参考update响应与get_stream typed info均为schedules=true/allow_rollup=true/deny_purge=false，修复前候选rollup=false；现在UPDATE与CREATE同样规范化，并拒绝有效discard=new（该UPDATE错误分支已实现未单独官方验证）。File storage仍被候选显式拒绝，async+allow_atomic等File路径仍是已确认P0差距。v0.321.0 的 S203 为UPDATE启用schedules时的discard=new互斥补官方证据（无src改动）：普通memory stream typed update同时设allow_message_schedules=true、discard=New被拒为typed code500/err_code10052 `message scheduling cannot use discard new`，typed info保持discard=Old/schedules=false/rollup=false/deny_purge=false；v0.213.0新校验与参考一致。v0.321.0 的 S204 修复CREATE可创建counter stream与discard=new非法组合：typed create allow_message_counter=true/discard=New被拒为typed code500/err_code10052 `counter stream cannot use discard new`且不留stream，随后合法counter create discard=Old成功；修复前候选错误接受非法create并占用名称。CREATE现实现counter与discard-new/TTL/schedules/非Limits retention四条互斥，仅discard=new分支有官方差分；counter实际业务仍未实现。v0.321.0 的 S217 开始实现真实 File storage 单节点持久化子集：CREATE 允许 storage=file；启动时从 `<store_dir>/jetstream/nats-rs-state-v1.json` 恢复 File stream，JetStream API/成功publish后把 File stream（config、messages、seq/timestamps）原子写入自定义JSON快照。official async-nats typed创建File ORDERS并publish `orders.1`/`persisted-one`，进程停止重启后参考与候选均恢复File config、messages1、first/last seq1及raw payload。**该快照非上游filestore格式，无fsync/崩溃保证，不持久化consumers/dedup/pending，S218已按storage分派File记录计费（含文件记录framing，orders.1/persisted-one=51B）；v0.321.0的S219新增File storage durable pull consumer C1的config/delivered/ack_floor/pending恢复，并经两次停止重启验证ACK后floor3/pending0持久化。但仍是自定义JSON/无fsync，waiting/heartbeat/rate等运行中状态未持久化；S223已从存活消息重建File dedup ID，S224已按原始消息时间继续max_age，S226已实现无API时的后台max_age清理，S227已将File consumer快照扩展至ephemeral pull（显式inactive阈值），S228将inactive删除结果持久化以免二次重启后复活。真实File语义仍是重大P0。** v0.321.0 的 S218 对齐 File storage 记录计费：按上游 `fileStoreMsgSizeRaw` 分派（带/不带headers的file framing），S218 官方 typed 差分覆盖 `state.bytes`、`max_bytes=51` 接受、`max_bytes=49` 拒绝及重启后字节保持；仍不改变自定义JSON、无fsync和不持久化consumer的限制。v0.321.0 的 S219/S220 持久化 File storage durable pull与push consumer：S219恢复C1的config/delivered/ack_floor/pending与投递时间；S220恢复C2的config与state，重启后重新订阅同一deliver_subject恢复push_bound并交付新three，ACK后floor3/pending0在第二次停止重启仍保持；ephemeral consumer、等待/心跳与运行中定时状态仍未恢复；S223随后恢复File dedup ID。v0.321.0 的 S221 官方 typed 验证 File durable pull delayed NAK(2s) 跨停止/重启：重启后按持久化时间到期并重投 one，delivery2、delivered3/2、num_redelivered1，最终ACK后floor3/2、pending0；普通ack_wait到期与push timer仍未独立验证。v0.321.0 的 S222 官方 typed 验证 File durable pull C4 ack_wait2000ms 到期跨停止/重启：重启后等待到期重投one，delivery2、delivered2/1、num_redelivered1，最终ACK后floor2/1、pending0；多次NAK/max_deliver组合、push timer与精确时间舍入仍未验证。v0.321.0 的 S223 从File stream存活消息按duplicate_window重建Nats-Msg-Id去重表：重启后重复ID返回原seq1且duplicate=true、不存second，新ID存seq2；窗口到期、purge/删除后的边界与删除/purge重建未独立验证。v0.321.0 的 S224 修复File max_age恢复：重启加载消息时按其原始RFC3339时间恢复published_at；File max_age=3000ms发布后重启，按原始发布时刻到期，最终messages0/bytes0/first_seq2/last_seq1；多消息部分过期及TTL与consumer组合仍未验证。v0.321.0 的 S225 验证File durable pull的max_age到期跨重启终结pending：重启原state不变，原始max_age到期后stream messages0/bytes0/first_seq2/last_seq1，consumer ack_floor1/1、num_ack_pending0、num_pending0、num_redelivered0；多pending/后台timer不调API等仍未验证。v0.321.0 的 S226 修复File max_age后台清理：维护循环每tick主动到期并持久化，官方typed+HTTP /jsz验证等待1400ms且不调用JetStream API后stream已清空、pending终结ack_floor1/1；多消息/部分过期与组合边界未验证。v0.321.0 的 S227 将File consumer快照扩展至named ephemeral pull E1（durable_name None、inactive_threshold30s）：停止重启后config/state恢复，ACK后floor1/1/pending0；默认inactive阈值、重启后inactive过期、ephemeral push重绑与匿名命名仍未验证。v0.321.0 的 S228 修复File ephemeral inactive删除未持久化：维护循环移除consumer后写快照；official typed+HTTP /jsz验证E2阈值1s恢复后空闲3000ms consumers归0，第二次重启不再出现；默认5s阈值、匿名命名与ephemeral push重绑仍未验证。v0.321.0 的 S229 修复File ephemeral pull consumer重启恢复后忽略pending AckWait而过早inactive删除：named ephemeral pull E3（ack_wait500ms/inactive_threshold1000ms）fetch不ACK并重启，参考在重启后1250ms仍有consumer（pending AckWait计入宽限），候选修复前为0；现在pull consumer仅在pending也满足ack_wait+阈值后才允许inactive删除，2950ms两侧均删除且再次重启不复现。随机抖动/多pending/backoff等仍未对齐；v0.321.0 的 S230 修复active ephemeral push consumer被inactive维护误删：File ORDERS named ephemeral push EP1（inactive_threshold1000ms）有活跃deliver_subject订阅、收消息并ACK，1600ms后参考仍consumers1/push_bound=true，候选修复前已删除。现在push consumer的deliver_subject仍有客户端interest时不会因inactive删除；无interest仍按阈值，pull仍应用pending AckWait宽限。v0.321.0 的 S231 为无interest ephemeral push到期分支补官方证据（无src改动）：File ORDERS named ephemeral push EP0（inactive_threshold1000ms）创建后不订阅deliver subject，1700ms后两侧HTTP consumers=0、typed consumer不存在，再次重启仍不存在。候选v0.241.0现有实现与参考一致。**v0.321.0 当前Windows实体机已在全新隔离CARGO_HOME/target/TMP/LIBRARY_PATH工作根从零下载编译，原生全套299/299 Rust测试（194参考差分194/194/317.68s，S40–S231）、fmt、clippy -D warnings、release构建均通过，记录哈希后隔离根已删除。便携w64devkit+libgcc_eh兼容工具链仍是临时方案，需固化正式runner；WSL clean继续作为发布交叉证据。** v0.321.0 的 S232 首次修复Interest retention消息存储语义的一部分：Memory ORDERS retention=Interest、无consumer时publish orders.skip成功ack sequence1但不存储，参考/候选state均messages0/bytes0/first_seq2/last_seq1；修复前候选错误存储1条/38bytes。仅无consumer分支，有consumer的interest筛选/ACK后压缩/持久化组合仍未实现；v0.321.0 的 S233 修复Interest retention仅按consumers非空判断的缺陷：Memory ORDERS subjects orders.*,events.* retention Interest，durable pull C1 filter events.*；publish orders.skip无匹配interest被跳过但推进seq1（messages0/bytes0/first2/last1），publish events.hit匹配后存储为seq2（messages1/bytes33/first2/last2）。ACK后按consumer floor压缩、多consumer/filter组合/Interest File持久化等仍未实现；v0.321.0 的 S234 实现Interest retention在已匹配consumer全部ACK后清理消息的简单路径：ORDERS retention Interest、durable pull C1 filter orders.*，publish/fetch/ACK orders.one后参考/候选均messages0/bytes0/first_seq2/last_seq1，consumer floor1/1/ackpending0；未匹配consumer不阻止删除，仍有匹配consumer未ACK则保留。多consumer不同进度、完整chkfloor扫描、exhausted/TERM、wildcards/多filters、Interest File持久化等仍未实现；v0.321.0 的 S235 为Interest retention多consumer ACK门禁补官方证据（无src改动）：ORDERS retention Interest，两个durable pull C1/C2均filter orders.*同时fetch同一消息；ACK C1后消息保留/C2 pending，ACK C2后消息清除messages0/bytes0/first_seq2/last_seq1、两consumer floor1/1 ackpending0，与参考一致。不同进度/filters/多条连续压缩/exhausted/TERM/File持久化等仍未完整；v0.321.0 的 S236 修复Interest retention仅清理当前ACK消息的不足：单pull C1 fetch seq1/seq2后先ACK seq2即移除seq2（即使ack floor0），保留pending seq1，state messages1/bytes31/first_seq1/last_seq2；再ACK seq1清除头部后messages0/bytes0/first_seq3/last_seq2/floor2/2。清理改为扫描所有已存消息，每个匹配consumer满足ack floor或delivered且不在pending才可移除。仍非完整chkfloor算法，多consumer错序/backoff/TERM/File等未完成；v0.321.0 的 S237 修复Interest retention无interest跳过存储时丢失Nats-Msg-Id去重记录：Memory ORDERS retention Interest无consumer，publish_with_headers带Nats-Msg-Id skip-dedup-1，首次ack seq1 duplicate=false；同ID再次发布参考/候选均ack seq1 duplicate=true，仍messages0/bytes0/first_seq2/last_seq1。修复前候选错误分配seq2/duplicate=false并推进first3/last2。跳过路径现写dedup时间记录；window过期/带filter skip/File持久化等仍未完整；v0.321.0 的 S238 纠正File skip dedup跨重启预期（无src改动）：File ORDERS retention Interest无consumer，带Nats-Msg-Id skip-restart-id首次ack seq1 duplicate=false；停止重启同store_dir后同ID参考/候选均不被去重，第二ack seq2 duplicate=false、state messages0/bytes0/first_seq3/last_seq2。File快照不保存skip dedup与参考一致；S237仅Memory即时去重/存活消息重启重建S223仍成立。v0.321.0 的 S239 首次实现WorkQueue retention ACK后删除消息的单consumer路径：Memory JOBS retention WorkQueue、durable pull W1 fetch并ACK jobs.one后参考/候选均messages0/bytes0/first_seq2/last_seq1、W1 floor1/1 ackpending0；修复前候选仍保留消息1/27bytes。仅单consumer单消息，任一ACK终止其它pending、多consumer竞争/重投/TERM/多条/File等未实现；v0.321.0 的 S240 修复WorkQueue stream可创建重复/重叠filter consumer：JOBS WorkQueue已有durable pull W1 filter jobs.*时再创建W2 jobs.*被拒为typed code400/err_code10100 `filtered consumer not unique on workqueue stream`且W2不插入；修复前候选错误unexpected-ok并插入。实现filter overlap校验（literal/*/>逐token）；仅完全相同filters有官方差分，部分重叠/更新/多consumer ACK竞争仍待验证；v0.321.0 的 S241 修复WorkQueue consumer UPDATE可改为与其它consumer重叠filter：JOBS WorkQueue成功创建W1 jobs.a/W2 jobs.b后，typed update W2 filter jobs.a被拒为typed code400/err_code10100 `filtered consumer not unique on workqueue stream`，W2 filter保持jobs.b；修复前候选update返回unexpected-ok。update入口现将新filters与除自身外consumers重叠检查；通配/部分重叠update无独立官方差分，多consumer ACK竞争等仍缺；v0.321.0 的 S242 为WorkQueue通配/子集重叠校验补官方证据（无src改动）：JOBS WorkQueue先W1 wildcard jobs.*再W2 literal jobs.a，参考/候选均typed code400/err_code10100 `filtered consumer not unique on workqueue stream`、W2 absent。`js_filters_overlap`现有实现与参考一致；`>`/多filters/部分重叠update未独立验证，多consumer ACK竞争等仍缺；v0.321.0 的 S243 为WorkQueue不相交filter多consumer乱序ACK清理补官方证据（无src改动）：JOBS WorkQueue W1 jobs.a/W2 jobs.b，publish A/B各自fetch；先ACK W2(seq2)只移除seq2，剩messages1/bytes23/first_seq1/last_seq2，W1仍pending，W2 floor stream2/consumer1；再ACK W1(seq1)清理剩余，最终messages0/bytes0/first_seq3/last_seq2，W1 floor1/1、W2 floor2/1、ackpending0，参考/候选一致。更多consumer/通配不重叠/重投/TERM/File仍待验证；v0.321.0 的 S244 为WorkQueue TERM移除消息补官方证据（无src改动）：Memory JOBS WorkQueue W1 fetch jobs.one后AckKind::Term，参考/候选均messages0/bytes0/first_seq2/last_seq1、floor1/1、ackpending0。TERM与多条/多consumer/File等未独立验证；v0.321.0 的 S245 为Interest retention TERM移除消息补官方证据（无src改动）：Memory ORDERS Interest C1 fetch orders.one后AckKind::Term，参考/候选均messages0/bytes0/first_seq2/last_seq1 floor1/1 ackpending0。TERM与乱序/多consumer/backoff/File等未独立验证；v0.321.0 的 S246 为Interest retention非匹配consumer不阻止ACK删除补官方证据（无src改动）：ORDERS subjects orders.*,events.* Interest，C1 orders.*/C2 events.*；C1 publish/fetch/ACK orders.one后参考/候选messages0/bytes0/first_seq2/last_seq1，C1 floor1/1 ackpending0，C2 floor0/0 pending0；后续混合events ACK/File等未独立验证；v0.321.0 的 S247 为WorkQueue NAK后重投再ACK删除补官方证据（无src改动）：Memory JOBS WorkQueue W1 fetch jobs.one→AckKind::Nak(None)→再次fetch delivered2/messages1/ackpending1→ACK后messages0/bytes0/first_seq2/last_seq1、floor stream1/consumer2 ackpending0，参考/候选一致。delayed NAK/exhausted/多consumer/File等未独立验证；v0.321.0 的 S248 为File Interest ACK删除跨重启持久化补官方证据（无src改动）：File ORDERS Interest C1 fetch/ACK orders.one后双方messages0/bytes0/first_seq2/last_seq1、floor1/1 ackpending0；停止重启同store_dir恢复仍为空/first2/last1、C1状态一致。多consumer/不同filter/多条乱序/TERM/File TTL等未独立验证；v0.321.0 的 S249 为File WorkQueue ACK移除跨重启持久化补官方证据（无src改动）：File JOBS WorkQueue W1 fetch/ACK jobs.one后双方messages0/bytes0/first_seq2/last_seq1 floor1/1 ackpending0；同store_dir重启恢复仍为空/first2/last1、W1状态一致。多consumer/多消息/NAK/exhausted/TERM/File TTL等未独立验证；v0.321.0 的 S250 为WorkQueue delayed NAK补官方证据（无src改动）：Memory JOBS WorkQueue W1 fetch jobs.one→Nak(200ms)后立即messages1，320ms后重投delivered2，最终ACK移除messages0/bytes0/first_seq2/last_seq1 floor stream1/consumer2 ackpending0，参考/候选一致。精确timer上限/exhausted/多consumer/File等未验证；v0.321.0 的 S251 为WorkQueue同consumer多pending乱序ACK补官方证据（无src改动）：JOBS WorkQueue单W1 fetch A(seq1)/B(seq2)，先ACK B移除seq2剩messages1/bytes23/first1/last2、W1 pending1/floor0/0；再ACK A后messages0/bytes0/first3/last2、floor2/2 ackpending0，参考/候选一致。更多pending/NAK/exhausted/多consumer/File等未独立验证；v0.321.0 的 S252 为WorkQueue max_deliver=1 exhausted后消息保留补官方证据（无src改动）：JOBS WorkQueue W1 max_deliver1 fetch jobs.one→NAK→再次短fetch无投递，但消息保留messages1/bytes32/first_seq1/last_seq1，W1 delivered1/1 ackpending0/pending0/floor0/0，参考/候选一致。更长窗口/多consumer/File等未验证；v0.321.0 加强自定义File快照落盘：临时JSON文件写完后sync_all，再rename，Unix下best-effort同步父目录；Memory-only且无快照时避免空写。仍不是上游filestore格式，不含完整fsync崩溃保证/写入失败回滚；v0.321.0 扩展S252（测试无src改动）：WorkQueue W1 max_deliver1耗尽保留seq1后，新publish/ fetch/ACK jobs.two seq2只移除seq2，耗尽seq1仍留，最终messages1/bytes32/first_seq1/last_seq2，W1 delivered2/2 floor stream2/consumer2 ackpending0；证明floor可越过耗尽消息但存储仍保留。耗尽旧消息生命周期/File/TTL等未验证；v0.321.0 的 S253（测试无src改动）验证File WorkQueue max_deliver1耗尽seq1保留并跨停止/重启保持耗尽状态，重启后新seq2可fetch/ACK只移除seq2，最终耗尽seq1仍留messages1/first1/last2、W1 delivered2/2 floor2/2 ackpending0；参考/候选3 normalized events一致。耗尽旧消息后续删除/TTL/多consumer/真实filestore等未验证；v0.321.0 的 S254（测试无src改动）验证WorkQueue W1 jobs.*原位typed update_consumer保持同filter改ack_wait30s→2s成功，不被filter唯一性误拒；最终filter jobs.*、ack_wait2000ms，参考/候选一致。deliver_policy/改不相交filter/并发失败等未验证；v0.321.0 修复consumer UPDATE filter只更新运行时匹配器、未更新序列化config的缺陷：S241扩展中WorkQueue W1 jobs.a更新到不相交jobs.c后参考typed config.filter_subject=jobs.c，修复前候选仍jobs.a；现同步规范化config单一filter/多filters字段与matcher，typed读回正确。仅验证无pending的单literal filter→不相交单filter，通配/多filters/File持久化等未全面验证；v0.321.0 的 S255（测试无新增src改动）验证File WorkQueue W1 jobs.a/W2 jobs.b，typed update W1→jobs.c成功并跨停止/同store_dir重启仍读回W1 jobs.c、W2 jobs.b，覆盖v0.287.0更新后的filter config序列化持久化恢复。无消息pending/通配/多filters/真实filestore未验证；v0.321.0 的 S256（测试无src改动）验证WorkQueue W1单filter jobs.a typed update为filter_subjects [jobs.a,jobs.c]成功，typed读回两项顺序一致，覆盖v0.287.0修复的多filter序列化分支。通配/重叠/多→单/多→空/pending/File等未验证；v0.321.0 扩展S256（测试无src改动）：WorkQueue W1 jobs.a→多filters [jobs.a,jobs.c]→单jobs.d两次typed更新均成功，最终typed filter_subject=jobs.d、filter_subjects=[]，覆盖v0.287.0修复的单/多配置写回分支。多→空/通配重叠/pending/File等未验证；v0.321.0 再扩展S256（测试无src改动）：WorkQueue W1 jobs.a→多[jobs.a,jobs.c]→单jobs.d→无filter全部typed更新成功，最终filter_subject为空、filter_subjects=[]表示所有subjects，覆盖空filters配置分支。通配重叠/pending/ACK/File等未验证；v0.321.0 再度扩展S256（测试无src改动）：WorkQueue W1清空filter后publish jobs.e=all-filter可被fetch/ACK并移除，最终messages0/bytes0/first_seq2/last_seq1、delivered1/1 floor1/1 ackpending0，参考/候选一致；历史backlog/TERM/File/TTL未验证；v0.321.0 的 S257（测试无src改动）验证WorkQueue W1 jobs.a时先存储不匹配的jobs.b=pre-clear，清空filter后fetch得到该历史消息并ACK删除，最终messages0/bytes0/first_seq2/last_seq1 delivered1/1 floor1/1 ackpending0，参考/候选一致。已存在pending/多consumer/通配/File/TTL等未验证；v0.321.0 的 S258（测试无src改动）验证WorkQueue W1 jobs.a已fetch pending后清空filters保留原pending（ackpending1/delivered1/floor0），再ACK移除消息最终messages0/bytes0/first_seq2/last_seq1 floor1/1 ackpending0，参考/候选一致。多pending/历史backlog/重投/TERM/File等未验证；v0.321.0 扩展S258（测试无src改动）：WorkQueue W1 jobs.a时先存旧jobs.b seq1，再fetch jobs.a seq2 pending；清空filter保留seq2 pending并ACK移除，低于已投递游标的旧seq1仍留messages1/bytes37/first1/last2、W1 delivered2/1 floor2/1 ackpending0，后续fetch300ms不重新投递；与S257无已交付cursor时可交付旧seq1共同界定参考行为，参考/候选一致(2 events)。更多旧backlog/多pending/File/TTL等未验证；v0.321.0 扩展S251（测试无src改动）：WorkQueue单W1 fetch A/B两条pending后清空filter两条仍保留，先ACK B只移除seq2剩messages1/bytes23/first1/last2 pending1/floor0/0，再ACK A后messages0/bytes0/first3/last2 floor2/2 ackpending0，参考/候选一致。更多pending/TERM/NAK/更旧backlog/File等未验证；v0.321.0 的 S259（测试无src改动）验证WorkQueue W1 jobs.a已有pending seq2且更旧不匹配seq1存储时清空filter并TERM pending：参考/候选清理seq2、旧seq1仍留messages1/bytes37/first1/last2，W1 delivered2/1 floor2/1 ackpending0，短fetch仍不重投旧seq1（2 events）。多pending/TERM乱序/File等未验证；v0.321.0 的 S260（测试无src改动）验证WorkQueue单W1 fetch A/B两条pending清空filter后先TERM B移除seq2剩messages1/bytes23/first1/last2 pending1/floor0/0，再TERM A后messages0/bytes0/first3/last2 floor2/2 ackpending0，参考/候选一致（2 events）。混合ACK与TERM/NAK/旧backlog/File等未验证；v0.321.0 的 S261（测试无src改动）验证WorkQueue单W1两条pending清空filter后先ACK B移除seq2剩messages1/bytes23/first1/last2 pending1/floor0/0，再TERM A后messages0/bytes0/first3/last2 floor2/2 ackpending0，参考/候选一致（2 events）。反向混合/更多pending/NAK/旧backlog/File等未验证；v0.321.0 的 S262（测试无src改动）验证WorkQueue单W1两条pending清空filter后先TERM B移除seq2剩messages1/bytes23/first1/last2 pending1/floor0/0，再ACK A后messages0/bytes0/first3/last2 floor2/2 ackpending0；与S261先ACK后TERM共同覆盖两种混合顺序，参考/候选一致（2 events）。更多pending/NAK/旧backlog/File等未验证；v0.321.0 加强自定义File快照失败清理（新src改动）：临时快照write_all或sync_all失败后drop句柄并删除.json.tmp，避免遗留未提交临时文件；rename失败路径保留旧快照。仍非上游filestore，无故障注入自动证据/断电保证；**0.321.0仍不是1.0**。1.0 就绪评估见 [docs/release-1.0-readiness.md](docs/release-1.0-readiness.md)：**未达到 1.0**，当前不等同于完整 push 或全量 1:1。
> 它**不是**完整 `nats-server 2.15.4` 的替代品；
> JetStream、集群、TLS、nkey/JWT/operator、MQTT、WebSocket、完整配置文件/热重载、
> 监控等尚未实现。总体 1:1 目标仍在后续轮次推进，
> 当前不会把局部覆盖声称为全量等价。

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

`v0.5.0` 支持上游配置文件的标量子集及 `authorization`、`tls` 块（`host/net`、`port`、`server_name`、
`max_payload`、`max_control_line`、`max_connect_line`、`max_connections/max_conn`、
`max_subscriptions/max_subs`、`ping_interval`、`ping_max`、`http_port/monitor_port`、`jetstream: true`，以及
`authorization { user/password/token/timeout/users/default_permissions }`、
`tls { cert_file/key_file/ca_file/verify/timeout/handshake_first }`）。
其他块、数组、未知键、queue-qualified 权限、`allow_responses` 等会明确报错。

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

**干净环境验证**（推荐；每次都重新下载并校验官方二进制、使用全新的
`CARGO_HOME`/`CARGO_TARGET_DIR`/Python 依赖目录，退出时删除临时根目录）：

```bash
bash scripts/clean-test.sh
```

最近一次验证的命令、计数、报告路径和覆盖边界见
[docs/verification.md](docs/verification.md)。证据文件保存在
`artifacts/verification/v0.321.0/`（历史版本的证据仍保留在各自目录）。

## 版本

- Rust 包/标签：`0.321.0` / `v0.321.0`（[CHANGELOG.md](CHANGELOG.md)）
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
artifacts/verification/      各版本实测报告与日志（当前 v0.321.0 及历史版本）
docs/kiri-testing.md         Kiri 容器冒烟说明、7检查、清理与边界
docs/rust-testing.md         Rust测试代码、外部参考差分harness与遗留Python迁移状态
docs/nats-rs-client-testing.md 官方 async-nats 官方客户端测试、发现的零限制bug与修复
scripts/kiri-smoke.ps1       Kiri 容器内候选 vs 官方 v2.15.4 的 TCP/HTTP 冒烟
tests/reference_differential.rs Rust外部参考差分harness（S40 accountz 9事件 + S41 subsz 18事件 + S42 dynamic 16事件 + S43 consumer_detail 12事件 + S44 NAK redelivery 10事件 + S45 ack_wait到期后下一次pull重投8事件 + S46 多pending ack_wait到期聚合重投6事件 + S47 同一消息连续两次ack_wait到期重投7事件 + S48 delayed NAK 300ms到期重投8事件 + S49 max_deliver上限2耗尽跳转新消息6事件 + S50 max_deliver=1首交即耗尽5事件 + S51 max_deliver=0归一unlimited到期重投与ACK 5事件 + S52 max_deliver耗尽消息ACK 7事件 + S53 Progress ACK续期与连续ack_floor 6事件 + S54 TERM ACK终结pending 6事件 + S55 Double ACK确认响应6事件 + S56 Double delayed NAK确认并到期重投8事件 + S57 Double Progress ACK确认与续期6事件 + S58 Double TERM ACK确认并终结6事件 + S59 max_ack_pending上限1限制新交付7事件 + S60 max_ack_pending=0归一默认1000继续交付5事件 + S61 max_ack_pending满槽已有pending到期仍可重投5事件 + S62 max_ack_pending=2多槽限流/释放后新交付/乱序ACK floor8事件 + S63 max_ack_pending=2满槽已有pending重投/乱序ACK6事件 + S64释放槽后同批重投旧pending+新交付7事件 + S65 max_deliver=1耗尽释放max_ack_pending槽并交付新消息5事件 + S66 两个pending同时耗尽释放两个ACK槽5事件 + S67 两条先重投一次再达max_deliver=2耗尽释放槽6事件 + S68 max_deliver=2/max_ack_pending=1重投后耗尽释放单槽6事件 + S69 max_deliver=0归一unlimited与max_ack_pending=1满槽到期重投5事件 + S70同组合连续两轮重投6事件 + S71官方typed push consumer基础交付/ACK/监控push_bound4事件 + S72 typed push立即NAK重投4事件 + S73 typed push max_ack_pending=1限流/ACK释放槽交付4事件 + S74 typed push max_ack_pending=2多槽并发交付4事件 + S75 push两槽满槽阻止third/ACK释放补交third3事件 + S76 typed push ack_wait到期服务器主动定时重投4事件 + S77 typed push max_deliver=1到期耗尽不重投与ACK后floor4事件 + S78 typed push delayed NAK 300ms单条自动定时重投4事件 + S79 pull deliver_policy=by_start_sequence从第3条起始4事件 + S80 push deliver_policy=by_start_time起始4事件 + S81 typed push deliver_group两成员32条随机分发/每条仅一次3事件 + S82 typed push push_bound绑定/退订解除/重绑定5事件 + S83 typed push headers_only清空payload/Nats-Msg-Size/用户headers保留3事件 + S84 pull last_per_subject初始每subject末条skip-list+后续新消息3事件 + S85 pull last_per_subject删除快照项后剪枝/后续无重复交付3事件 + S86 pull waiting fetch等待中发布交付/到期清理3事件 + S87 pull waiting batch跨多次发布部分填充/num_waiting 1→1→0/no_wait部分排空终止8事件 + S88 pull max_waiting=1拒绝第二并发waiter且保留首个4事件 + S89 pull waiting客户端断开/兴趣丢失清理孤儿waiter3事件 + S90 pull idle heartbeat 200ms维持等待batch超过400ms缺失检测期限3事件 + S91 pull max_waiting=1带heartbeat溢出请求不立即409保持pending4事件 + S92 pull last_per_subject TTL到期剪枝/后续无重复交付4事件 + S93 pull last_per_subject max_ack_pending=1部分快照交付/ACK释放/后续同一subject更新6事件 + S94 pull filter_subjects多过滤数组/排除非匹配/num_pending3事件 + S95 push filter_subjects多过滤数组/仅投递匹配/ACK全部2事件 + S96 pull consumer update ack_wait30s→300ms缩短pending重投等待4事件 + S97 pull consumer update max_ack_pending1→2释放新交付槽4事件 + S98 pull consumer update filter orders.a→orders.b重新计入pending/交付匹配历史4事件 + S99 pull consumer update max_deliver1→2耗尽前允许重投4事件 + S100 pull consumer update拒绝不可变deliver_policy3事件 + S101 pull consumer update headers_only true后空payload/Nats-Msg-Size5的3事件 + S102 pull consumer update拒绝不可变max_waiting3事件 + S103 pull consumer update description before→after3事件 + S104 pull consumer update metadata env before→after3事件 + S105 push consumer update ack_wait30s→300ms活跃重投4事件 + S106 push consumer update deliver_subject旧→新inbox并重绑定已有interest3事件 + S107 push deliver_subject更新后延迟interest再绑定/交付4事件 + S108 push consumer update max_ack_pending1→2立即唤醒第二投5事件 + S109 push非匹配发布静默/filter更新不唤醒/新b2信号后交付历史b1+新b2的7事件 + S110 push deliver_subject旧interest拒绝/解除后forceExpirePending立即重投4事件 + S111 push reserved deliver_subject拒绝且原路可用4事件 + S112 pull→push模式更新拒绝3事件 + S113 push→pull模式更新拒绝且原push仍可用4事件 + S114 deliver_subject切换forceExpirePending跳过已达max_deliver pending并ackpending降0的3事件 + S115 deliver_subject切换立即force-expire已计划delayed NAK并新路径重投3事件 + S116 push max_ack_pending 2→1保留2个in-flight、两ACK后补投的5事件 + S117 pull fetch max_bytes=130只交付可容纳a,b并拒绝c的2事件 + S118 等待pull max_bytes跨publish累计与409 pending头字节的2事件 + S119 等待timeout 408 pending字节与非pending-idle heartbeat last-seq头的2事件 + S120 pull max_request_batch/bytes/expires超限409描述与边界合法的4事件 + S121 部分交付后idle heartbeat Last-Consumer2/Last-Stream2及剩余batch继续的4事件 + S122 pull update max_request limits 2/200/500ms→5/300/1s生效与新限拒绝的5事件 + S123 更新清零旧上限并允许新4/250/800ms请求的2事件 + S124 更新清除headers_only/description/metadata并收到完整payload的3事件 + S125 pull filter_subjects数组更新重算pending并交付b,c的3事件 + S126 push filter_subjects数组更新ACK条件refill修复并交付历史b,c,d的3事件 + S127 push update全部reserved前缀拒绝且旧路径可用的4事件 + S128 push清除headers_only/description/metadata并交付完整payload的3事件 + S129 pull清除filter_subjects后交付历史b,c的3事件 + S130 push更新rate/sample/inactive三配置传播验证及清除2事件 + S131 pull创建/更新rate_limit拒绝3事件 + S132 inactive_threshold到期删除1事件 + S133等待pull请求刷新inactive_threshold的1事件 + S134 ACK刷新inactive_threshold的1事件 + S135 pull超时请求刷新inactive_threshold的1事件 + S136 ephemeral默认5s阈值到期而durable保留的1事件 + S137更新inactive_threshold重新计时的1事件 + S136扩展清除阈值后ephemeral回退默认5s到期（同1事件），共107个官方客户端测试）
```

## 许可

Apache License 2.0，见 [LICENSE](LICENSE)。
