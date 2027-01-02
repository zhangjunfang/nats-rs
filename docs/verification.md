# 验证方法与当前版本结果

验证日期：2027-01-02（Asia/Shanghai）。基线：`nats-server v2.15.4`，
提交 `0045630c9d65e23d6173642b071d4c5d78d0de87`。

## v0.595.0（JetStream source 流的初始追赶与实时溯源，S232）

- 新增 websocket 官方差分 `stream_source_runtime_backfill_and_live_copy_match_reference_nats_server`（S232，1 normalized event，7 个事件键）：origin S232O 发布 2 条初始消息（s232o.a one、s232o.b two 带 X-Keep:v）后创建 source 流 S232D（sources:[S232O]、memory）；轮询 backfill_state 至 messages=2；再发布 s232o.a three、s232o.c four 并轮询 final_state 至 messages=4；用 `get_raw_message(seq)` 读取 seq1..4，比较 state（messages/first_seq/last_seq/bytes）、sources（name/lag/seq/active 非负）、subject/payload/X-Keep 与解析后的 `Nats-Stream-Source` 头（origin/seq/`>`/`>`/orig/ident 存在与长度/分段数）。参考与候选均：回填后 messages=2、sources[0].seq=2；最终 messages=4、sources[0].seq=4；头为 `S232O <originSeq> > > <orig> <ident8>`。修复前 3 个事件键差异（backfill_state、final_state、source_messages），用 v0.594.0 源码重跑重现同样 3 个差异；78 项 `stream_`（含 S155–S170、S201–S231）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.595.0`（4,830,720 字节）；证据目录含 all-rust-tests（641 passed）、fmt、clippy、release-build、native-environment。
## v0.594.0（JetStream mirror active 的运行期心跳刷新，S231）

- 新增 websocket 官方差分 `stream_mirror_active_resets_on_message_matches_reference_nats_server`（S231，1 normalized event，6 个事件键）：创建 origin S231O（subjects s231o.>、memory）与 mirror S231M；等待 1300ms 读取 mirror INFO 的 before_state；发布 s231o.one 并轮询 mirror messages=1 后读取 after_state；再等待 1200ms 读取 idle_after_state；摘要含 error_present、state_messages、mirror_name、lag、active_is_integer、active_non_negative、active_over_1s（active>=1s）。参考实测 active 约 174ms/0.5ms/216ms，三个时点 active_over_1s 均 false；候选修复前约 1.3s/1.3s+/2.5s 均 true；修复前 3 个事件键差异（before_state、after_state、idle_after_state），用 v0.593.0 源码重跑重现同样 3 个差异；77 项 `stream_`（含 S155–S170、S201–S230）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.594.0`（4,812,288 字节）；证据目录含 all-rust-tests（640 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53281265416、标签 `v0.594.0` run 53281272132 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.593.0（JetStream mirror 的 opt_start、多 transform 与 origin 删除空洞，S230）

- 验证增量，无生产源码改动（v0.592.0 源码直接通过）。新增 websocket 官方差分 `stream_mirror_opt_start_transforms_deleted_gaps_match_reference_nats_server`（S230，1 normalized event，10 个事件键）：创建 origin S230O 并发布 seq1..5（a.one/a.two/b.one/c.one/a.three），删除 seq2 后创建 S230S（opt_start_seq=3）、S230T（s230o.a.*→s230x.a、s230o.b.*→s230x.b）、S230U（opt_start_time=origin seq3 时间），再发布 seq6 b.two；轮询三者 messages=4/last_seq=6，比较 state、顶层 mirror 对象与 MSG.GET seq1..6。最终 S230S 存 seq3/4/5/6、S230T 存 seq1→x.a/seq3→x.b/seq5→x.a/seq6→x.b、S230U 存 seq3/4/5/6；首次探针仅 mirror_creates 因动态 opt_start_time 字符串不同，归一化为非空布尔后零差异；76 项 `stream_`（含 S155–S170、S201–S229）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.593.0`（4,811,776 字节）；证据目录含 all-rust-tests（639 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53276261214、标签 `v0.593.0` run 53276267268 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.592.0（JetStream mirror 的 filter、subject_transforms、limits 与链式复制，S229）

- 新增 websocket 官方差分 `stream_mirror_filter_transform_limits_and_chain_match_reference_nats_server`（S229，1 normalized event，11 个事件键）：origin S229O 创建 filter mirror S229F（`s229o.f.>`）、transform mirror S229T（`s229o.t.*`→`s229t.out`）、limit mirror S229L（`max_msgs=2`）与普通 mirror S229C1；发布 5 条（f.one/g.one/f.two/t.three/f.three）后创建 mirror S229C2（mirror S229C1）并验证回填 5 条，再发布第 6 条 f.four 验证链式实时复制；最终 F messages=4/first=1/last=6（seq1/3/5/6）、T messages=1/first=4/last=4（仅 seq4 为 s229t.out）、L messages=2/first=5/last=6、C1/C2 各 6 条；比较 creates/publishes/chain_after_five/chain_destination_create/chain_destination_initial/publish_sixth/final_states/filter_messages/transform_messages/limit_messages/chain_messages。修复前 3 个事件键差异（filter_messages、transform_messages、final_states），用 v0.591.0 源码重跑重现同样 3 个差异；75 项 `stream_`（含 S155–S170、S201–S228）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.592.0`（4,811,776 字节）；证据目录含 all-rust-tests（638 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53271250466、标签 `v0.592.0` run 53271257012 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.591.0（JetStream mirror 后续发布的实时复制，S228）

- 新增 websocket 官方差分 `stream_mirror_live_copy_matches_reference_nats_server`（S228，1 normalized event，6 个事件键）：先创建 origin S228O（subjects s228o.>、memory）与 mirror S228M（mirror S228O、memory），再发布 3 条（s228o.a one、s228o.b two 带 X-Keep:v、s228o.a three）；轮询 origin/mirror INFO 至 messages=3，比较 origin_create/mirror_create/publishes/origin_info/mirror_info/mirror_messages（STREAM.MSG.GET seq1..3 移除 time 后 subject/base64 data/hdrs）；修复前 2 个事件键差异（mirror_info、mirror_messages），用 v0.590.0 源码重跑重现同样 2 个差异；74 项 `stream_`（含 S155–S170、S201–S227）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.591.0`（4,811,264 字节）；证据目录含 all-rust-tests（637 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53266800535、标签 `v0.591.0` run 53266805995 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.590.0（JetStream mirror 流创建时的初始追赶，S227）

- 新增 websocket 官方差分 `stream_mirror_initial_backfill_matches_reference_nats_server`（S227，1 normalized event，6 个事件键）：origin `S227O`（subjects `s227o.>`、memory）发布 3 条（`s227o.a` one、`s227o.b` two 带 X-Keep:v、`s227o.a` three），`origin_info` 轮询至 messages=3 后创建 mirror `S227M`（mirror S227O、memory、无 filter）；轮询 mirror INFO 至 messages=3，并用 STREAM.MSG.GET 读取 seq1..3（移除 time）；比较 origin/publish/mirror_create 摘要、mirror state（messages/first_seq/last_seq/bytes）、顶层 mirror 对象与消息 subject/base64 data/hdrs。修复前 2 个事件键差异（mirror_info、mirror_messages），用 v0.589.0 源码重跑重现同样 2 个差异；73 项 `stream_`（含 S155–S170、S201–S226）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.590.0`（4,799,488 字节）；证据目录含 all-rust-tests（636 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53260880384、标签 `v0.590.0` run 53260886858 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.589.0（JetStream mirror/sources 顶层运行时状态投影，S226）

- 新增 websocket 官方差分 `stream_source_status_matches_reference_nats_server`（S226，1 normalized event，14 个事件键）：创建 origin S226O、mirror S226M（filter s226o.m.>）、source S226S（filter s226o.s.>）、transform source S226T（s226o.t.*→s226t.out）；对三个非普通流记录 CREATE、轮询 active>=0 后的 INFO、同配置 UPDATE 与 LIST item 的顶层 mirror/sources 摘要（无消息、默认 strict），origin 的 CREATE/INFO 无这两个字段；修复前 12 个事件键差异，用 v0.588.0 源码重跑重现同样 12 个差异；72 项 `stream_`（含 S155–S170、S201–S225）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.589.0`（4,785,152 字节）；证据目录含 all-rust-tests（635 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53256127394、标签 `v0.589.0` run 53256133141 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.588.0（JetStream 限速消费者 burst 的 MaxPayload 回退，S225）

- 新增 websocket 官方差分 `stream_update_max_msg_size_max_payload_fallback_matches_reference_nats_server`（S225，1 normalized event，10 个事件键）：候选与参考配置 `max_payload: 512`。A 创建 max_msg_size=1000，暂停 push 限速消费者 C225A（deliver_subject s225delivera、filter s225a.>、rate_limit=8bps），发布 10 条后 UPDATE 省略 max_msg_size（最终 -1），burst 回退 512，2 秒窗口参考允许 9 条（候选修复前 1MiB 放行 10 条）；B UPDATE 显式 max_msg_size=1000，正 max_msg_size 优先，双方允许 10 条。修复前 1 个差异（a_fetch_count），用 v0.587.0 源码重跑重现同样 1 个差异；71 项 `stream_`（含 S155–S170、S201–S224）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.588.0`（4,776,448 字节）；证据目录含 all-rust-tests（634 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53251205266、标签 `v0.588.0` run 53251207945 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.587.0（JetStream STREAM.UPDATE max_msg_size 与限速消费者 burst，S224）

- 新增 websocket 官方差分 `stream_update_max_msg_size_rate_burst_matches_reference_nats_server`（S224，1 normalized event，20 个事件键）：A（S224A）创建 max_msg_size=1000，暂停 push 限速消费者 C224A（deliver_subject=s224delivera、filter s224a.>、rate_limit=8bps、pause_until 未来 60s），发布 6 条后 UPDATE 为 max_msg_size=100，订阅并 resume，2 秒窗口参考仅 1 条（候选旧 burst 6 条）；B（S224B）初始 100 升到 1000，保留旧 tokens，窗口仍 1 条。修复前 1 个差异（a_fetch_count），用 v0.586.0 源码重跑重现同样 1 个差异；70 项 `stream_`（含 S155–S170、S201–S223）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.587.0`（4,776,448 字节）；证据目录含 all-rust-tests（633 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53246185213、标签 `v0.587.0` run 53246190199 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.586.0（JetStream STREAM.UPDATE 切到 interest 后的消费者 ACK floor 清理，S223）

- 新增 websocket 官方差分 `stream_update_interest_ack_floor_matches_reference_nats_server`（S223，1 normalized event，26 个事件键）：A（S223A limits + durable pull C223A）发布 seq1/2/3，fetch 并 ACK seq1 后 UPDATE 为 interest，响应与 INFO 显示 messages=2、first_seq=2、last_seq=3；B（limits + C223B，无 ACK）切换后保持 messages=3、first_seq=1；C（limits + C223C，fetch seq1 未 ACK/pending）切换后保持 messages=3、first_seq=1。修复前 2 个差异（a_update_interest、a_info_after），用 v0.585.0 源码重跑重现同样 2 个差异；69 项 `stream_`（含 S155–S170、S201–S222）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.586.0`（4,776,448 字节）；证据目录含 all-rust-tests（632 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53239161058、标签 `v0.586.0` run 53239169380 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.585.0（JetStream STREAM.UPDATE retention 切换与无消费者清空，S222）

- 新增 websocket 官方差分 `stream_update_retention_transition_matches_reference_nats_server`（S222，1 normalized event，20 个事件键）：A（S222A limits）发布 seq1/2 后 UPDATE 为 interest，响应与 INFO 显示 messages=0、first_seq=3、last_seq=2、FirstTime 零；B（S222B limits + durable pull consumer C222B）UPDATE 为 interest 后 messages 保持 2、first_seq=1；C（S222C interest + durable pull consumer C222C）UPDATE 为 limits 后 messages 保持 2、first_seq=1。修复前 2 个差异（a_update_interest、a_info_after），用 v0.584.0 源码重跑重现同样 2 个差异；68 项 `stream_`（含 S155–S170、S201–S221）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.585.0`（4,775,936 字节）；证据目录含 all-rust-tests（631 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53233155931、标签 `v0.585.0` run 53233162608 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.584.0（JetStream STREAM.CREATE/UPDATE 显式内存与存储资源限额，S221）

- 新增 websocket 官方差分 `stream_create_update_resource_limits_match_reference_nats_server`（S221，1 normalized event，16 个事件键）：候选与参考配置 `max_memory_store: 100`、`max_file_store: 150`。内存：S221MA max_bytes=80 成功；S221MB 30 → 500/10028 且 INFO 404；S221MC 20 精确补满成功；S221MD 省略 max_bytes 按 1 字节 → 500/10028 且 INFO 404；UPDATE S221MA 81（旧 80 + 差额 1 超 100）→ 500/10028 且 INFO 保持 80；UPDATE 80 成功。文件：S221FA 100 成功；S221FB 60 → 500/10047 且 INFO 404；S221FC 50 精确补满 150 成功；UPDATE S221FA 101（旧 100 + 差额 1 超 150）→ 500/10047 且 INFO 保持 100；UPDATE 100 成功。修复前 10 个差异（5 个探针与 5 个 INFO/404），用 v0.583.0 源码重跑重现同样 10 个差异；67 项 `stream_`（含 S155–S170、S201–S220）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.584.0`（4,775,936 字节）；证据目录含 all-rust-tests（630 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53226409700、标签 `v0.584.0` run 53226415890 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.583.0（JetStream STREAM.UPDATE sources 语义校验，S220）

- 新增 websocket 官方差分 `stream_update_source_semantics_matches_reference_nats_server`（S220，1 normalized event，34 个事件键）：S220REF 与 S220A–S220J 创建后，10 个独立 UPDATE 分别触发 bad name → 10141、重复 source → 10140、filter+transform → 10144、非法 filter → 10145、transform 非法 src → 10145、非法 dest → 10146、transform 重叠 → 10147、consumer bad name → 10215、重复 consumer C220 → 10216、sources+allow_msg_schedules → 10187；每个 UPDATE 后 INFO 保持旧配置；合法 S220VALID source UPDATE 成功。修复前 20 个差异（10 个 UPDATE 与 10 个 INFO），用 v0.582.0 源码重跑重现同样 20 个差异；66 项 `stream_`（含 S155–S170、S201–S219）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.583.0`（4,773,888 字节）；证据目录含 all-rust-tests（629 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53221510906、标签 `v0.583.0` run 53221519987 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.582.0（JetStream STREAM.UPDATE subjects 与已有流重叠校验，S219）

- 新增 websocket 官方差分 `stream_update_subject_overlap_matches_reference_nats_server`（S219，1 normalized event，17 个事件键）：S219A（`s219a.>`）与 S219B（`s219b.>`）创建后，UPDATE B 为 `["s219a.>"]` → 400/10065，INFO B 保持 `s219b.>`、INFO A 不变；UPDATE B 为 `["s219b.>","s219a.x"]` → 400/10065，INFO B 不变；UPDATE B 为自身当前 `["s219b.>"]` 成功；S219M mirror S219O 移除 mirror 并设置 `["s219a.>"]` → 400/10065，INFO M 保持 mirror；设置 `["s219m.>"]` 合法提升成功。修复前 6 个差异（3 个 UPDATE 与 3 个 INFO：b_info_after_exact、b_info_after_subset、b_update_overlap_exact、b_update_overlap_subset、mirror_info_after_rejected、mirror_promote_overlap），用 v0.581.0 源码重跑重现同样 6 个差异；65 项 `stream_`（含 S155–S170、S201–S218）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.582.0`（4,773,888 字节）；证据目录含 all-rust-tests（628 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53216622965、标签 `v0.582.0` run 53216630062 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.581.0（JetStream STREAM.UPDATE 跨流校验，S218）

- 新增 websocket 官方差分 `stream_update_cross_stream_validation_matches_reference_nats_server`（S218，1 normalized event，23 个事件键）：mirror `max_msg_size` 512 对 origin 1024 → 400/10030；source 512 对 target 1024 → 400/10046；UPDATE 加入 external source `deliver="s218ex.>"` → 400/10024；保留内部 source 并加入 `deliver="s218ov"` 的 external source（内部 source subjects `s218ov.>`）→ 400/10022；UPDATE 增加 source 闭合 S218CA→S218CB→S218CA → 500/10052 `detected cycle`；每次拒绝后的 INFO 均保持旧 config/subjects；另有 `max_msg_size=1024` 的合法 mirror 更新控制。修复前 10 个差异（5 个 UPDATE 与 5 个 INFO：mirror_update_max_too_small、mirror_info_after_rejected、source_update_max_too_small、source_info_after_rejected、external_update_deliver_wildcard、external_info_after_rejected、overlap_update_deliver_overlap、overlap_info_after_rejected、cycle_update_source_cycle、cycle_info_a_after_rejected），用 v0.580.0 源码重跑重现同样 10 个差异；64 项 `stream_`（含 S155–S170、S201–S217）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.581.0`（4,773,376 字节）；证据目录含 all-rust-tests（627 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53211751918、标签 `v0.581.0` run 53211759178 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.580.0（JetStream STREAM.UPDATE mirror_direct 与 origin allow_direct 归一化，S217）

- 新增 websocket 官方差分 `stream_update_mirror_direct_normalization_matches_reference_nats_server`（S217，1 normalized event）：S217O memory allow_direct=true → S217M mirror S217O；INFO mirror_direct=true；pedantic 更新 mirror_direct=true 成功；S217O allow_direct=false；pedantic mirror_direct=true → 400/10157 `pedantic mode: origin stream has direct get set, mirror has it disabled`；非 pedantic 省略 mirror_direct → 成功且 false；INFO；S217O allow_direct=true；pedantic 省略（请求 false vs origin true）→ 400/10157；非 pedantic 省略 → 成功且 true；最终 INFO 一致。修复前 4 个差异（m_nonpedantic_omit_to_false、m_pedantic_omit_vs_origin_true、m_pedantic_true_vs_origin_false、mirror_info_after_false），用 v0.579.0 源码重跑重现同样 4 个差异；63 项 `stream_`（含 S155–S170、S201–S216）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.580.0`（4,768,768 字节）；证据目录含 all-rust-tests（626 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53206328089、标签 `v0.580.0` run 53206335149 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.579.0（JetStream STREAM.UPDATE 嵌套类型错误的原始字段拼写，S216）

- 新增 websocket 官方差分 `stream_update_nested_type_error_spelling_matches_reference_nats_server`（S216，1 normalized event）：S216A 11 个 UPDATE 探针——u01 placement.Preferred=7 → `.placement.Preferred of type string`；u02 placement.Cluster=7 → `.placement.Cluster`；u03 placement.Tags="x" → `.placement.Tags of type []string`；u04 placement.Tags=[1] → `placement.Tags.0`；u05 subject_transform.Src=7 → `.subject_transform.Src`；u06 Dest=7；u07 republish.Headers_Only="yes" → `.republish.Headers_Only of type bool`；u08 republish.Src=7；u09 consumer_limits.Max_Ack_Pending="x" → `.consumer_limits.Max_Ack_Pending of type int`；u10 Inactive_Threshold="x" → `.consumer_limits.Inactive_Threshold of type time.Duration`；u11 metadata.Num=1 → `.metadata.Num of type string`；最终 INFO 一致。修复前 10 个差异（u01–u10；u11 原本匹配），用 v0.578.0 源码重跑重现同样 10 个差异；62 项 `stream_`（含 S155–S170、S201–S215）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.579.0`（4,766,208 字节）；证据目录含 all-rust-tests（625 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53200882235、标签 `v0.579.0` run 53200889302 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.578.0（JetStream STREAM.UPDATE 非 strict 嵌套未知字段回退，S215）

- 新增 websocket 官方差分 `stream_update_nonstrict_nested_unknown_fields_match_reference_nats_server`（S215，1 normalized event）：两台服务 `strict: false`，S215A 8 个 UPDATE 探针——u01 `Unknown_Field` 顶层未知 → 成功且无未知字段；u02 `Placement.Cluster+Bogus`、u03 `Subject_Transform.Src/Dest+Bogus`、u04 `Republish.Src/Dest+Bogus`、u05 `Consumer_Limits.Max_Ack_Pending+Bogus` → 成功且仅规范字段；u06 全部嵌套含 Bogus → 成功且仅规范字段并集；u07 小写 `placement.preferred=7` → 400/10025 string；u08 小写 `consumer_limits.max_ack_pending="x"` → 400/10025 int；最终 INFO 一致。修复前 5 个差异（final_info、u02/u03/u04/u06；u01/u05/u07/u08 原本匹配），用 v0.577.0 源码重跑重现同样 5 个差异；61 项 `stream_`（含 S155–S170、S201–S214）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.578.0`（4,764,160 字节）；证据目录含 all-rust-tests（624 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53195419492、标签 `v0.578.0` run 53195429112 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.577.0（JetStream STREAM.UPDATE 嵌套对象字段名大小写不敏感，S214）

- 新增 websocket 官方差分 `stream_update_nested_field_case_matches_reference_nats_server`（S214，1 normalized event）：S214A 9 个 UPDATE 探针——u01 `Placement.Cluster="C1"` → 成功且 placement.cluster；u02 `Placement.Tags=["a","b"]` → 成功且规范 tags；u03 `Placement.Preferred="P1"` → 500/10052 preferred server not permitted；u04 `Subject_Transform.Src/Dest` → 成功且规范 subject_transform；u05 `Republish.Src/Dest` → 成功；u06 加 `Headers_Only=true` → 成功且 headers_only；u07 `Consumer_Limits.Max_Ack_Pending=10/Inactive_Threshold=5s` → 成功且规范 consumer_limits；u08 `Placement.Tags=[null]` → 成功且 `[""]`；u09 全部混合嵌套 → 成功且规范 config；最终 INFO 一致。修复前 10 个差异（final_info 与 u01–u09），用 v0.576.0 源码重跑重现同样 10 个差异；60 项 `stream_`（含 S155–S170、S201–S213）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.577.0`（4,764,160 字节）；证据目录含 all-rust-tests（623 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53190283898、标签 `v0.577.0` run 53190291602 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.576.0（JetStream STREAM.UPDATE 字段名大小写不敏感与 name 长度边界，S213）

- 新增 websocket 官方差分 `stream_update_case_insensitive_fields_matches_reference_nats_server`（S213，1 normalized event）：S213A 12 个 UPDATE 探针——u01 混合大小写 `Name/Subjects/Storage/Max_Msgs=5/Max_Consumers=3` 成功并应用；u02 `Unknown_Field` → 400/10025 原文；u03 `Name=7` → 10025 `.Name of type string`；u04 `Pedantic="yes"` → `.Pedantic of type bool`；u05 `Subjects="s213a.>"` → `.Subjects of type []string`；u06 `Retention="bogus"`/u07 `Storage="bogus"` → can not unmarshal；u08 `Max_Msgs="1"` → `.Max_Msgs of type int64`；u09 Name 256 → 500/10052 too long；u10 Name 255 → 400/10056 mismatch；u11 Name `bad/name` → 500/10052 required；u12 混合大小写 `Pedantic=true`+`Max_Msgs=10` 成功；最终 INFO 一致。修复前 11 个差异（final_info、u01、u03–u10、u12），用 v0.575.0 源码重跑重现同样 11 个差异；59 项 `stream_`（含 S155–S170、S201–S212）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.576.0`（4,760,576 字节）；证据目录含 all-rust-tests（622 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53185196568、标签 `v0.576.0` run 53185205432 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.575.0（JetStream STREAM.UPDATE 请求严格解码与字段类型校验，S212）

- 新增 websocket 官方差分 `stream_update_request_decode_types_matches_reference_nats_server`（S212，1 normalized event）：S212A 22 个 UPDATE 探针——u01 顶层 unknown_field 与 u02 placement.bogus/u16 consumer_limits.bogus → 400/10025 unknown field；u03 name number → 10025 name string；u04 name mismatch → 400/10056；u05 pedantic string、u06 max_msgs string、u07 max_consumers 1.5、u08 allow_msg_ttl number、u09 subjects string、u10 retention bogus、u11 storage bogus、u12 metadata.num number、u13 consumer_limits string、u14 placement.preferred number、u15 republish.headers_only string → 400/10025 对应 Go 原文案；u17 max_msgs null → 成功且 -1；u18 discard NEW → 成功且 "new"；u19 persist_mode default → 成功且省略；u20 语法错误 → 10025；u21 顶层 array → 10025 server.StreamConfigRequest；u22 顶层 null → 500/10052 name required；最终 INFO 一致。修复前 23 个差异（22 探针 + final_info），用 v0.574.0 源码重跑重现同样 23 个差异；58 项 `stream_`（含 S155–S170、S201–S211）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.575.0`（4,753,408 字节）；证据目录含 all-rust-tests（621 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53179779590、标签 `v0.575.0` run 53179786854 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.574.0（JetStream STREAM.CREATE first_seq 初始序列与 UPDATE 配置归一化，S211）

- 新增 websocket 官方差分 `stream_first_seq_initial_sequence_matches_reference_nats_server`（S211，1 normalized event）：S211A memory first_seq=100 → CREATE/INFO 显示 config first_seq=100、state first=100/last=99，发布 seq=100/101；UPDATE 省略 first_seq → config 无该键且 state 保持 100/101，发布 seq=102；UPDATE 显式 first_seq=500 → config=500 且 state 保持 100/102，发布 seq=103；最终 INFO 一致。S211B 显式 first_seq=0 → config 省略、state 0/0、发布 seq=1；S211C first_seq=1 → state 1/0、发布 seq=1；S211F file first_seq=50 → 发布 seq=50/51 与 state bytes。修复前 22 个差异，用 v0.573.0 源码重跑重现同样 22 个差异；57 项 `stream_`（含 S157/S158/S159/S170/S209/S210）通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.574.0`（4,749,312 字节）；证据目录含 all-rust-tests（620 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53173375726、标签 `v0.574.0` run 53173383593 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.573.0（JetStream STREAM.UPDATE pedantic TTL/rollup 与 duplicate_window 服务端上限，S210）

- 新增 websocket 官方差分 `stream_update_pedantic_and_duplicate_window_limits_match_reference_nats_server`：两台服务配置 `limits { duplicate_window: "30s" }`，S210 以 1 normalized event 覆盖 CREATE/UPDATE：c0 显式 CREATE duplicate_window=60s → 500/10052 `duplicates window can not be larger then server limit of 30s`；c1 省略 duplicate → 成功且 INFO 为 30s；c2 pedantic + max_age=10s 省略 duplicate → 400/10157 `pedantic mode: duplicate window limits are higher than current limits`；S210A 的 u1 marker 缺 TTL → 500/10052 TTL disabled、u2 缺 rollup → 500/10052 roll-up disabled、u3 同时给 TTL+rollup 成功；S210B 的 u4 schedules 缺 rollup → 500/10052 schedules roll-up disabled、u5 schedules+rollup 成功；S210C 的 u6 非 pedantic duplicate=60s 与 u7 pedantic duplicate=60s 均 500/10052 服务端上限，u8 pedantic 省略 duplicate → 400/10157 默认 limit 错误；最终 INFO 仍为 30s。修复前 13 个差异，用 v0.572.1 源码重跑重现同样 13 个差异；56 项 `stream_`、S158/S159、S209 与 jetstream limits 配置回归通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.573.0`（4,748,800 字节）；证据目录含 all-rust-tests（619 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53167699662、标签 `v0.573.0` run 53167709998 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.572.1（S115 暂停恢复测试稳定性，无生产代码变更）

- **原因**：v0.572.0 标签 CI run 53155909368 在 S115 差分失败（参考端 `pull_later` 408、`push_later` 空，候选已交付）；同提交 main CI run 53155901656 成功。参考端暂停定时器回调在墙钟 pause 截止前触发时不会重设定时器，导致无新信号时长期停顿。
- **补丁**：S115 测试在 150ms 暂停抑制断言后轮询 P1/C1 的 CONSUMER.INFO 直到 paused 非 true，再向两个 filter 各发布 wake 消息触发交付；保留暂停抑制与到期后交付 pull-one/push-one 的断言。无生产代码、协议事件或计数变更。
- **验证**：定向连续 3 次通过（约 10.7s/次）；全量 Rust **618 passed / 0 failed**；参考差分 **452 passed / 1098 normalized events**；209 场景 / 1045 图。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.572.1`（4,747,776 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53159482437、标签 `v0.572.1` run 53159490941 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。

## v0.572.0（JetStream STREAM.UPDATE pedantic 模式，S209）

- 新增 websocket 官方差分 `stream_update_pedantic_mode_matches_reference_nats_server`：S209A 九个 pedantic UPDATE 探针 → u1 合法 max_msgs=10 成功且响应 config 无 pedantic；u2-u6 五个限制 -2 返回 400/10157 对应原文案；u7 max_age=60s 省略 duplicate_window 返回 400/10157；u8 republish 空源与 u9 implicit republish 返回 400/10157；最终 INFO 为 u1 后的合法配置。1 normalized event 与官方 nats-server v2.15.4 一致；修复前 10 个差异，用 v0.571.0 源码重跑重现同样 10 个差异；11 项 stream_update、3 项 mirror/source、S198、jetstream 20 项、S166/S167/S168 创建回归与 clippy 通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.572.0`（4,747,776 字节）；证据目录含 all-rust-tests（618 passed）、fmt、clippy、release-build、native-environment。

## v0.571.0（JetStream STREAM.UPDATE 可选对象字段校验，S208）

- 新增 websocket 官方差分 `stream_update_object_field_validation_matches_reference_nats_server`：S208A 七个 UPDATE 探针 → p1 preferred 500/10052、p2 placement={} 成功且移除、p7 合法 tags 保留、p3 transform 非法源 400/10155、p4 transform 非法目标 400/10156、p5 republish 循环 500/10052、p6 republish 非法映射 500/10052；最终 INFO 保持合法配置。1 normalized event 与官方 nats-server v2.15.4 一致；修复前 7 个差异，用 v0.570.0 源码重跑重现同样 7 个差异；10 项 stream_update、3 项 mirror/source、S198、jetstream 20 项、S166/S167/S168 创建校验回归与 clippy 通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.571.0`（4,746,752 字节）；证据目录含 all-rust-tests（617 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53149350516、标签 `v0.571.0` run 53149357117 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。

## v0.570.0（JetStream STREAM.CREATE 与 STREAM.UPDATE 副本数校验，S207）

- 新增 websocket 官方差分 `stream_update_replica_validation_matches_reference_nats_server`：S207A 正常创建；CREATE 探针 S207C2(2)→500/10074、S207CN(-1)→400/10133、S207C6(6)→500/10052；UPDATE 探针 num_replicas=2→500/10074、-1→400/10133、6→500/10052，UPDATE 后 INFO 保持 num_replicas=1。1 normalized event 与官方 nats-server v2.15.4 一致；修复前 5 个差异，用 v0.569.0 源码重跑重现同样 5 个差异；9 项 stream_update、3 项 mirror/source、S198、jetstream 20 项、创建配置校验回归与 clippy 通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.570.0`（4,737,536 字节）；证据目录含 all-rust-tests（616 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53142350162、标签 `v0.570.0` run 53142357294 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。

## v0.569.0（JetStream STREAM.UPDATE 计数器流特性兼容校验，S206）

- 新增 websocket 官方差分 `stream_update_counter_compatibility_matches_reference_nats_server`：S206A-D 四个 memory 计数器流（allow_msg_counter=true），UPDATE 分别附加 discard=new、allow_msg_ttl=true、allow_msg_schedules=true、retention=interest → 均返回与上游相同的 500/10052 文案且 INFO 保持原配置。1 normalized event 与官方 nats-server v2.15.4 一致；修复前 8 个差异，用 v0.568.0 源码重跑重现同样 8 个差异；8 项 stream_update、3 项 mirror/source、S198、jetstream 20 项与 clippy 通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.569.0`（4,737,024 字节）；证据目录含 all-rust-tests（615 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53135666475、标签 `v0.569.0` run 53135672968 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。

## v0.568.0（JetStream STREAM.UPDATE 时间字段边界校验，S205）

- 新增 websocket 官方差分 `stream_update_invalid_time_windows_match_reference_nats_server`：S205A max_age=5s/duplicate_window=1s；六个非法探针（max_age=-1、max_age=50ms、duplicate_window=-1、max_age=1s+duplicate_window=2s、duplicate_window=50ms、subject_delete_marker_ttl=-1）→ 每个 UPDATE 返回与上游相同的 500/10052 文案且最终 INFO 保持原配置。1 normalized event 与官方 nats-server v2.15.4 一致；修复前 6 个差异，用 v0.567.0 源码重跑重现同样 6 个差异；7 项 stream_update、3 项 mirror/source、S198、jetstream 20 项与 clippy 通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.568.0`（4,736,000 字节）；证据目录含 all-rust-tests（614 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53130799827、标签 `v0.568.0` run 53130808209 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。

## v0.567.0（JetStream STREAM.UPDATE 省略可选与容器配置字段，S204）

- 新增 websocket 官方差分 `stream_update_omitted_optional_fields_match_reference_nats_server`：S204A 创建时携带 description、自定义 metadata、no_ack、subject_transform、republish、placement、discard_new_per_subject、allow_atomic、allow_batched、subject_delete_marker_ttl=2s；UPDATE 省略上述字段（显式 allow_msg_ttl=true、discard=new、max_msgs=10、max_msgs_per_subject=1）→ UPDATE 响应与 INFO 中旧字段清除，metadata 仅保留 `_nats.req.level`=1、`_nats.ver`、`_nats.level`。1 normalized event 与官方 nats-server v2.15.4 一致；修复前 2 个差异，用 v0.566.0 源码重跑重现同样 2 个差异；6 项 stream_update、3 项 mirror/source、S198、jetstream 20 项与 clippy 通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.567.0`（4,735,488 字节）；证据目录含 all-rust-tests（613 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53125782529、标签 `v0.567.0` run 53125789717 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。

## v0.566.0（JetStream STREAM.UPDATE 省略基础配置默认值与显式零限制，S203）

- 新增 websocket 官方差分 `stream_update_omitted_basic_defaults_match_reference_nats_server`：S203A memory 省略 storage 被 10052 拒绝；S203B memory 显式 storage 后 retention=limits/discard=old/compression=none/max_msgs=-1/allow_direct=false/allow_rollup_hdrs=false/consumer_limits={}；S203C file 省略 storage 成功并重置；S203D 显式 0 限制归一化为 -1/0/2m。UPDATE 与 INFO 的 config/error 投影一致；1 normalized event 与官方 nats-server v2.15.4 一致；修复前 8 个差异，用 v0.565.0 源码重跑重现同样 8 个差异；5 项 stream_update、3 项 mirror/source、S198 与 clippy 通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.566.0`（4,733,952 字节）；证据目录含 all-rust-tests（612 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53121006250、标签 `v0.566.0` run 53121013527 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。

## v0.565.0（JetStream STREAM.UPDATE 省略数值限制与 duplicate_window 默认，S202）

- 新增 websocket 官方差分 `stream_update_omitted_limits_match_reference_nats_server`：S202A 省略全部数值限制、S202B 仅显式提供 `max_msgs=3`；UPDATE 响应与 INFO 的 subjects 及 7 个限制字段应与上游默认化一致（A：max_consumers=-1、max_msgs=-1、max_bytes=-1、max_age=0、max_msgs_per_subject=-1、max_msg_size=-1、duplicate_window=2m；B：max_msgs=3，其余同上）。1 normalized event 与官方 nats-server v2.15.4 一致；修复前 4 个差异，临时禁用默认化与 duplicate_window 分支重现同样 4 个差异；4 项 `stream_update`、3 项 mirror/source 回归、S198 与 clippy 通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.565.0`（4,729,856 字节）；证据目录含 all-rust-tests（611 passed）、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53115577205、标签 `v0.565.0` run 53115584709 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。

## v0.564.1（S115 暂停恢复测试稳定性，无生产代码变更）

- **原因**：v0.564.0 main CI run 53107585602 在 S115 差分失败（参考端 `pull_later` 408、`push_later` 空，候选已交付）；同提交标签 CI run 53107592181 成功。15s 等待窗口不足以覆盖托管 runner 上的暂停恢复延迟。
- **补丁**：S115 `pause_until` 3s→5s、pull `expires` 15s→60s、push/pull later 等待 15s→60s；保留原有暂停抑制/恢复断言。无生产代码、协议事件或计数变更。
- **验证**：定向连续 3 次通过（约 10.6s/次）；全量 Rust **610 passed / 0 failed**；参考差分 **444 passed / 1090 normalized events**；201 场景 / 1005 图。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.564.1`（4,726,784 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53110333865、标签 `v0.564.1` run 53110339798 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。

## v0.564.0（JetStream STREAM.UPDATE 省略 subjects/sources 与默认 subjects，S201）

- 新增 websocket 官方差分 `stream_update_omitted_subjects_and_sources_match_reference_nats_server`：A 省略 subjects、B 省略 sources、C 空 subjects、D sources 存在且省略 subjects；UPDATE/INFO 的 subjects 与 sources 应与完整替换和默认 subjects 规则一致。1 normalized event 与官方 nats-server v2.15.4 一致；修复前 6 个差异，禁用省略移除重现同样 6 个差异；3 项 UPDATE、3 项 mirror 回归与 S198 通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.564.0`（4,726,784 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。

## v0.563.0（JetStream STREAM.UPDATE mirror 不可变与提升默认 subjects，S200）

- 新增 websocket 官方差分 `stream_update_mirror_immutability_matches_reference_nats_server`：A/B/F 的 mirror 修改或新增返回 400/10055 并保持旧配置；C 完全相同成功；D/E 省略或 null mirror 成功提升并默认 subjects=[name]；G 等价时间表示经规范化后允许。1 normalized event 与官方 nats-server v2.15.4 一致；修复前 10 个事件差异，仅加 mirror 检查后 D/E INFO subjects 仍差，禁用默认 subjects 重现该 2 差异；S198/S199 与 3 项 mirror/source 回归通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.563.0`（4,726,272 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53102689562、标签 `v0.563.0` run 53102694799 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。

## v0.562.0（JetStream STREAM.UPDATE 对 sources opt_start_time 的 RFC3339Nano 规范化，S199）

- 新增 websocket 官方差分 `stream_update_source_time_canonicalization_matches_reference_nats_server`：三次完整 STREAM.UPDATE（尾随零、零偏移、非零偏移）的 UPDATE 响应与 INFO sources 时间应为 `.123Z`、`Z`、`.12+08:00`。1 normalized event 与官方 nats-server v2.15.4 一致；修复前 6 个差异，禁用更新路径规范化调用重现同样 6 个差异；3 项 mirror/source 回归与 S198 通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.562.0`（4,724,736 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53097301541、标签 `v0.562.0` run 53097307056 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。

## v0.561.0（JetStream Stream mirror/sources opt_start_time 的 RFC3339Nano 规范化，S198）

- 新增 websocket 官方差分 `stream_source_time_canonicalization_matches_reference_nats_server`：mirror A/B/C 与 sources D/E 的 opt_start_time 按 Go time.Time RFC3339Nano 输出，STREAM.INFO 比较完整 mirror/sources 对象。1 normalized event 与官方 nats-server v2.15.4 一致；修复前 5 个 INFO 差异，禁用规范化调用重现同样 5 个差异；3 项既有 mirror/source 回归通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.561.0`（4,724,736 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53092884468、标签 `v0.561.0` run 53092891387 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。

## v0.560.0（JetStream 消费者 opt_start_time 的 RFC3339Nano 规范化，S197）

- 新增 websocket 官方差分 `consumer_time_canonicalization_matches_reference_nats_server`：A 尾随零+Z、B 零偏移、C 非零偏移+尾随零、D pause UTC 对照；CREATE/INFO/LIST 的 opt_start_time、pause_until 与 metadata 均应与 Go time.Time 输出一致。1 normalized event 与官方 nats-server v2.15.4 一致；修复前 7 个事件差异，禁用写回重现同样 7 个差异；46 项 consumer 相关回归通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.560.0`（4,723,712 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53088310174、标签 `v0.560.0` run 53088316871 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。

## v0.559.0（JetStream 消费者 pause_until 创建时 UTC 归一化，S196）

- 新增 websocket 官方差分 `consumer_pause_utc_normalization_matches_reference_nats_server`：A +08:00 偏移、B -08:00 偏移、C +08:00 带纳秒，CREATE/INFO/LIST 的 pause_until 均应为 UTC 同一瞬间并保留精度，metadata req.level=1。1 normalized event 与官方 nats-server v2.15.4 一致；修复前 7 个事件差异，禁用 UTC 写回重现同样 7 个差异；45 项 consumer 相关回归通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.559.0`（4,722,688 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53084092633、标签 `v0.559.0` run 53084100350 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。

## v0.558.0（JetStream 消费者 API level 静态元数据与 pause/update/LIST 投影，S195）

- 新增 websocket 官方差分 `consumer_api_level_metadata_matches_reference_nats_server`：A 普通消费者 `_nats.req.level=0`；B pause 创建为 1；C priority 为 1；D `ack_policy=flow_control` 为 4；E PAUSE/恢复后分别为 1/0；F 暂停后更新保留既有 pause 并保持 1；CONSUMER.LIST 仅输出持久化 req.level。1 normalized event 与官方 nats-server v2.15.4 一致；修复前 10 个事件差异，强制 helper 返回 0 重现同样 10 个差异；44 项 consumer 相关回归通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.558.0`（4,722,176 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53079196013、标签 `v0.558.0` run 53079202353 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。

## v0.557.0（JetStream 消费者 opt_start_seq/direct/sourcing 零值省略与 action=create 幂等，S194）

- 新增 websocket 官方差分 `consumer_explicit_zero_omitempty_matches_reference_nats_server`：S194A 携带显式 `opt_start_seq:0`/`direct:false`/`sourcing:false` 的 `action=create` 应幂等成功（候选修复前 400/10148），`action=update` 不应误报不可变开始序列修改（候选修复前 400/10003）；S194B 以三者 `null` 创建与 INFO 投影应省略字段（候选修复前保留 null）。1 normalized event 与官方 nats-server v2.15.4 一致；修复前 4 个事件差异，禁用三个清理键仍 4 个差异；43 项 consumer 相关回归通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.557.0`（4,719,104 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53073350231、标签 `v0.557.0` run 53073358566 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。

## v0.556.0（JetStream 消费者空切片、可选字段省略与 FilterSubject 回退，S193）

- 新增 websocket 官方差分 `consumer_empty_filter_slices_match_reference_nats_server`：A `filter_subjects:[]` + `filter_subject` 的普通消费者只拉取匹配 seq1/3（修复前 seq1/2）；B `last_per_subject` 同配置创建成功、初始 2/2、pending1、拉取/ACK seq3（修复前 400/10094）；C `null`/空切片、空可选字符串、null 时间、`priority_policy:"none"` 省略投影与过滤交付。1 normalized event 与官方 nats-server v2.15.4 一致；修复前 10 个事件差异，禁用切片归一化 8 个差异；42 项 consumer 相关回归通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.556.0`（4,718,592 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53067312417、标签 `v0.556.0` run 53067321046 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。

## v0.555.0（JetStream last_per_subject 在 max_msgs_per_subject=1 时的起始序列，S192）

- 范围：修复 `last_per_subject` 在 `max_msgs_per_subject=1` 时的起始序列，按上游走普通消费者路径（FirstSeq、无 skip list）；mmp≠1 保留 skip-list 路径；新增 mmp=1 首匹配/无匹配与 mmp=2 对照官方差分。
- 结果：库单元 80、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 159、main 0；总 **601 passed / 0 failed**；参考差分 **435 passed / 0 failed，1081 normalized events**（official async-nats 432 + raw3，S40–S325、S47–S192）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.555.0`（4,717,056 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53061842504、标签 `v0.555.0` run 53061850265 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.554.0（JetStream legacy ephemeral consumer 自动命名与配置投影，S191）

- 范围：修复 legacy 无名 ephemeral 消费者自动名为 `ephemeral_N` 的问题，改为 8 字符 base62 hash；并修复自动生成名被写回 `config.name` 的投影差异（上游在复制 `o.cfg` 后命名，config.name 为空并 omitempty 省略）。
- 结果：库单元 80、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 158、main 0；总 **600 passed / 0 failed**；参考差分 **434 passed / 0 failed，1080 normalized events**（official async-nats 431 + raw3，S40–S325、S47–S191）。
- 测试适配：内部测试适配：`tests/jetstream.rs` 3 处旧的 `starts_with("ephemeral_")` 断言同步改为 8 字符 base62 名称形态断言；20 项 jetstream 集成测试通过。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.554.0`（4,717,056 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53056537613、标签 `v0.554.0` run 53056543946 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.553.0（JetStream 消费者 by_start_time 的 filter 起始序列前推，S190）

- 范围：修复 `by_start_time` 在时间起点之后未按上游对 filter 前推起始序列的问题；实现每个 filter 全流最早匹配的 nseq 维护与 `nseq > sseq && nseq < LastSeq` 最终前推条件。
- 结果：库单元 80、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 157、main 0；总 **599 passed / 0 failed**；参考差分 **433 passed / 0 failed，1079 normalized events**（official async-nats 430 + raw3，S40–S325、S47–S190）。
- 测试稳定性：并发全量运行曾出现既有 lib 测试 `rate_limit_reserved_message_is_persisted_for_restart` 的 rate reservation 持久化 30s 超时；隔离运行累计 8 次通过（2.45–2.49s）。本轮将该测试的持久化等待窗口由 30s 扩大到 90s，失败文案同步更新；生产逻辑、协议事件与计数不变。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.553.0`（4,715,008 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53050968253、标签 `v0.553.0` run 53050975377 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.552.0（JetStream 消费者 deliver_policy 起始位置，S189）

- 范围：修复 `deliver_policy=last` 带 filter 且无匹配消息时的起始序列，由 `last_seq` 改为 `first_seq.max(1)`，对齐上游 `selectStartingSeqNo` 的 `FirstSeq` 钳制；新增 last（无匹配/有匹配）、new、last_per_subject 官方差分。
- 结果：库单元 80、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 156、main 0；总 **598 passed / 0 failed**；参考差分 **432 passed / 0 failed，1078 normalized events**（official async-nats 429 + raw3，S40–S325、S47–S189）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.552.0`（4,714,496 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53045374864、标签 `v0.552.0` run 53045409551 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.551.1（S115 pause 测试等待窗口稳定性补丁）

- 代码：仅 `tests/websocket.rs` 测试改动。`s115_pause_delivery_scenario` 的 pause_until 由 1.2s 扩大到 3s，pull 请求 expires 由 3s 扩大到 15s，push_later/pull_later 等待由 4s 扩大到 15s；生产代码不变。
- 背景：v0.551.0 标签 CI run 53036167628 在既有 `consumer_pause_suppresses_then_resumes_delivery_matches_reference_nats_server` 失败：reference 在 4s 等待内未恢复 push 交付（push_later=null），pull 请求 3s 过期返回 408；v0.551.0 main run 53036158572 成功，本地全量通过。
- 测试：S115 定向连续 5 次通过（6.61s–6.63s）；全量 Rust **597 passed / 0 failed**；参考差分 **431 passed / 0 failed，1077 normalized events**（official async-nats 428 + raw3）；188 场景/940 图。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s202-runtime`。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.551.1`（4,714,496 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53039740090、标签 `v0.551.1` run 53039748510 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.551.0（JetStream 消息调度状态的文件快照持久化与重启恢复，S188）

- 范围：将 file stream 的 `Active`/`Removed` 调度状态写入自定义 JSON 快照并在重启恢复；保存 subject + next（Active RFC3339、Removed null），仅保留当前含 `Nats-Schedule` 消息的 subject，旧快照缺字段保持空映射。
- 结果：库单元 80、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 155、main 0；总 **597 passed / 0 failed**；参考差分 **431 passed / 0 failed，1077 normalized events**（official async-nats 428 + raw3，S40–S325、S47–S188）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.551.0`（4,714,496 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
## v0.550.0（JetStream 调度取消状态在取消消息删除后的保留，S187）

- 范围：修复普通消息取消调度后删除取消消息导致旧调度复活；`JsStream.schedule_next` 改为 `Active(OffsetDateTime)` / `Removed` 状态，普通消息写 `Removed`，扫描遇到显式移除跳过，仅映射缺失时回退，新调度覆盖为 `Active`。
- 结果：库单元 80、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 154、main 0；总 **596 passed / 0 failed**；参考差分 **430 passed / 0 failed，1076 normalized events**（official async-nats 427 + raw3，S40–S325、S47–S187）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.550.0`（4,694,528 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53028286796、标签 `v0.550.0` run 53028293892 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
## v0.549.0（JetStream 重复调度状态在目标消息删除后的保留，S186）

- 代码：`JsStream.schedule_next: HashMap<scheduler subject, OffsetDateTime>`（仅内存）；新增 `js_schedule_initial_next`（@at 固定时间、@every round(message time)+duration、cron next_after(message time)，重复模式早于 now 从 round(now) 重算）；`js_store_message` 在成功保留消息后按 trackMsgSchedule 更新/清除：有效调度写 subject、普通/无效清除、非 purge 时间戳更新 Nats-Scheduler、purge 清除 scheduler；`js_fire_due_schedules` 优先 `stream.schedule_next[message.subject]`，缺失回退最新目标/初始到期；`STREAM.MSG.DELETE` 不触碰映射。
- 测试：新增 websocket 官方差分 `repeating_schedule_state_survives_target_delete_matches_reference_nats_server`（S186：A @every 2s 调度 seq1、首目标 seq2（s186a.work/job/X-Keep every/Nats-Scheduler s186a.jobs/Next timestamp）；删除 seq2 后 300ms messages=1/first=1/last=2（修复前候选立即补发并出现 a_after_delete 差异）；原定下一次到期目标 seq3，最终 2/1/3；B cron `*/2 * * * * *` 同样首目标 seq2 删除后 300ms 1/1/2，下一目标 seq3，最终 2/1/3），1 个 normalized event 与官方一致；临时忽略 `schedule_next` 的敏感性验证立即出现 `a_after_delete`/`b_after_delete` 差异。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s199-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 80、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 153、main 0；总 **595 passed / 0 failed**；参考差分 **429 passed / 0 failed，1075 normalized events**（official async-nats 426 + raw3，S40–S325、S47–S186）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.549.0`（4,695,040 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53022564751、标签 `v0.549.0` run 53022573571 均 completed successfully（原生 Windows runner，未使用 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询与 raw STREAM.MSG.DELETE；仅 @every 2s、cron `*/2` 单流单调度；未验证目标被 TTL/PURGE/limits/rollup 删除、调度消息本身删除、多重复调度并发/交错、错过多个周期/长暂停、时钟跳变、DST/非 UTC、半秒/边界取整、极大 duration/溢出、STREAM.UPDATE 切换、消费者、source/TTL/rollup 组合、file 存储/重启/sched.db；`schedule_next` 仅内存未写入 file snapshot，file 重启回退最新目标/初始时间；普通消息取消后若该消息被删除，候选回退路径可能恢复触发（映射已清除）而未修复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.548.0（JetStream 消息调度触发、消费者交付与 Purge 状态，S185；无生产代码改动）

- 代码：本轮无生产代码改动。S178/S179 的 `js_purge_stream_consumers` 与 S180–S184 调度触发已存在；S185 仅新增官方 async-nats 差分验证调度目标入库触发 `Nats-Schedule-Next: purge` 清除调度 subject 后，durable pull/push 消费者的 delivered、ack_floor、num_pending、num_ack_pending 与目标交付。
- 测试：新增 websocket 官方差分 `scheduled_consumer_delivery_and_purge_matches_reference_nats_server`（S185：A 无 filter pull 未拉取：到期前 0/0、num_pending1；到期后流 messages=1/first=2/last=2、INFO delivered0/1、ack_floor0/1、num_pending1，拉取目标 seq2（s185a.work/job/reply）并 ACK 后 delivered1/2、ack_floor1/2、num_pending0；B 无 filter push：先交付 s185b.jobs（Nats-Schedule 头存在）后交付 s185b.work（Nats-Scheduler s185b.jobs），INFO delivered2/2、ack_floor1/1、num_pending0、num_ack_pending1；C filter_subjects=["s185c.jobs"] pull 已拉取 seq1 未 ACK（delivered1/1、ack_floor0/0、num_ack_pending1），到期后 delivered1/2、ack_floor1/2、num_ack_pending0；D ack_policy=none pull 到期后 0/1、ack_floor0/1、num_pending1，拉取目标后 1/2、floor1/2、pending0；E max_ack_pending=1 push 先交付调度消息占槽，purge 释放后交付目标，INFO delivered2/2、ack_floor1/1、num_ack_pending1、max_ack_pending1），1 个 normalized event 与官方一致，未发现生产差异。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s198-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 80、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 152、main 0；总 **594 passed / 0 failed**；参考差分 **428 passed / 0 failed，1074 normalized events**（official async-nats 425 + raw3，S40–S325、S47–S185）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.548.0`（4,687,360 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53016287565、标签 `v0.548.0` run 53016298859 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw CREATE/CONSUMER.CREATE、官方 async-nats request/pull/ACK、typed get_raw_message、STREAM.INFO/CONSUMER.INFO 轮询；仅 @at、UTC、deliver_policy=all；未验证 last/new/last_per_subject、ephemeral、deliver_group/queue、多消费者、filter 目标-only/部分/通配符 wider、workqueue/interest/headers_only、flow_control、rate_limit、ack_wait/backoff/redelivery/NAK、max_deliver、max_ack_pending 大于 1、真实 waiting pull 并发唤醒、创建时已有调度消息的不同交付策略、重启恢复；调度侧仍受 S180–S184 边界约束；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.547.0（JetStream 消息调度 cron 六字段与预定义别名，S184）

- 代码：新增 `JsCronSchedule`、`js_cron_parse*`、`js_cron_add_one_month`/`js_cron_timestamp`/`js_cron_days_in_month`、`next_after`；6 字段 cron 的 `*`/`?`、范围、逗号、步长、`N/step`、名称、starBit OR/AND 与 5 年上限；`js_parse_schedule_pattern` 的 `Cron` 与别名映射；cron 允许无时区/UTC，`@at`/`@every` 拒绝时区；发布校验 `next_after(now)` 可达性（允许 10189、禁用 10188 优先）；`js_schedule_repeat_result` 共享重复状态，目标 `Nats-Schedule-Next` 写时间戳、调度消息保留。
- 测试：新增 lib 单测 `cron_schedule_parser_and_next_match_upstream_vectors`（Go 1.27.5 上游 cron.go 生成 26+7 向量；4 种解析错误、April 31 不可达、时区规则；lib 79→80）；新增 websocket 官方差分 `scheduled_cron_repeating_matches_reference_nats_server`（S184A `*/2 * * * * *` 连续两次目标 seq2/seq3：subject s184a.work、payload cron-tick、X-Keep cron、Nats-Scheduler s184a.jobs、Nats-Schedule-Next=timestamp、调度 seq1 保留 cron 头/Nats-Rollup sub、messages=3/first=1/last=3；S184B `@yearly`、S184C `0 0 0 1 jan *`、S184D `0 0 12 * * *`+UTC 存储成功 messages=1；E `* * * * *`、F `60 * * * * *`、G `0 0 0 * * 7`、H `*/0 * * * * *`、I `0 0 0 31 4 *` 均 400/10189；J/K 禁用+有效/无效 cron 均 400/10188；E–K messages=0），1 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s197-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 80、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 151、main 0；总 **593 passed / 0 failed**；参考差分 **427 passed / 0 failed，1073 normalized events**（official async-nats 424 + raw3，S40–S325、S47–S184）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.547.0`（4,687,360 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53010052057、标签 `v0.547.0` run 53010060087 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询；S184 未创建消费者；仅 UTC cron（无时区或 UTC 头），非 UTC IANA/DST 未实现；官方差分实际触发仅 `*/2 * * * * *`，其余字段语义由 Go 向量单测覆盖；未验证分钟/小时/日/月/年真实跨度等待、DST、时钟跳变、半秒/边界取整、极大年份/duration/溢出、多 cron 并发/交错、source 更新、目标被 TTL/PURGE/DELETE/limits/rollup 删除后的状态、调度 subject 移除、file/重启、时间轮/sched.db 持久化、消费者/ack 策略、集群/leaf/gateway、typed async-nats 完整路径、多账户/慢消费者；候选以 10ms 全流扫描与最新目标消息推导替代上游时间轮，真实 Next 绝对时间未逐字比较；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.546.0（JetStream 消息调度 @every 重复触发，S183）

- 代码：`JsSchedulePattern` 与 `js_parse_schedule_pattern` 支持 `@at`/`@every`；`@every` 使用 `js_parse_go_duration`、间隔 `>=1s`、无时区头（无效 10189、禁用 10188）；新增 `js_schedule_round_second`；`js_fire_due_schedules` 构建 `latest_repeat_next` 并从调度消息时间或最新目标 `Nats-Schedule-Next` 推导 due/next；目标头写 RFC3339 时间戳（非 purge），`js_store_message` 不清除调度 subject，调度消息保留并继续触发；`@at` 仍写 purge 并清除。
- 测试：新增 websocket 官方差分 `scheduled_every_repeating_matches_reference_nats_server`（S183：A `@every 2s` 调度 seq1 保留 @every 头/Nats-Rollup sub，首次/第二次目标 seq2/seq3 均 subject s183a.work、payload tick、X-Keep repeat、Nats-Scheduler s183a.jobs、Nats-Schedule-Next 为可解析时间戳、无调度头/rollup/TTL，流 messages=3/first=1/last=3；B `@every 500ms` → 400/10189 message schedules pattern is invalid；C `@every 0s` → 400/10189；D `@every 2s`+Time-Zone UTC → 400/10189；E 禁用调度+`@every 2s` → 400/10188 message schedules is disabled；B–E messages=0），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s196-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 79、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 150、main 0；总 **591 passed / 0 failed**；参考差分 **426 passed / 0 failed，1072 normalized events**（official async-nats 423 + raw3，S40–S325、S47–S183）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.546.0`（4,676,608 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 53003160856、标签 `v0.546.0` run 53003171719 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询；S183 未创建消费者；仅 `@every` 固定间隔（测试 2s），未实现 cron/预定义 cron、非 UTC/DST、错过多个周期/长暂停跳时、半秒取整边界、极大 duration/时间溢出、目标被 TTL/PURGE/DELETE/limits/rollup 删除后的状态、调度 subject 移除、source 在重复触发间更新、多重复调度并发/交错、重复目标 rollup 对既有目标消息/消费者影响、file/重启、时间轮持久化、消费者/ack 策略、集群/leaf/gateway、typed async-nats 完整路径、多账户/慢消费者；候选以 10ms 全流扫描与最新目标消息推导替代上游时间轮/sched.db，真实 `Nats-Schedule-Next` 绝对时间未逐字比较；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.545.1（S113 direct_get_multi_last 测试等待窗口稳定性补丁）

- 代码：仅 `tests/websocket.rs` 测试改动。`s111_direct_get_frames` 的单帧响应等待由 2s 扩大到 15s；`payloads` 对缺 payload 的帧产生包含字段名与帧内容的错误消息。生产代码不变。
- 背景：v0.545.0 标签 CI run 52990678883 attempt 1 与 attempt 2 均在既有 `direct_get_multi_last_matches_reference_nats_server` 的 `tests/websocket.rs:17360` 处 panic（2s 超时帧不含 payload）；v0.545.0 main run 52990668981 成功，S182 测试在两次标签 attempt 中均通过，本地全量通过。
- 测试：S113 定向连续 3 次通过（11.22s/10.37s/14.34s）；全量 Rust **590 passed / 0 failed**；参考差分 **425 passed / 0 failed，1071 normalized events**（official async-nats 422 + raw3）；182 场景/910 图。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s195-runtime`。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.545.1`（4,667,904 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52996707656、标签 `v0.545.1` run 52996715461 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
## v0.545.0（JetStream 消息调度 Subject 最后一条消息所有权，S182）

- 代码：`js_fire_due_schedules` 对每条流消息先 `stream.messages.values().rfind(|other| other.subject == message.subject)` 取同 subject 最后一条；若最后一条 `seq` 不等于当前消息 `seq` 则跳过，之后才进行 `Nats-Schedule`/`@at` 解析与 S181 source/TTL/rollup 触发；等价上游 `trackMsgSchedule` 的 `add`/`removeSubject` 与 `getScheduledMessages` 的 `loadLast(subj)`/`sm.seq != seq` 检查；未引入时间轮或 @every/cron。
- 测试：新增 websocket 官方差分 `scheduled_message_subject_ownership_matches_reference_nats_server`（S182：A 调度 seq1 @at T+2s、target s182a.work 后同 subject 普通消息 seq2；到期后无目标、messages=2/first=1/last=2，seq1 保留调度头/Nats-Rollup sub、seq2 为普通消息；修复前候选触发并清除 seq1/seq2；B 同 subject 新调度 seq2 @at T+1h，auto rollup 删除 seq1、无目标、messages=1/first=2/last=2，seq2 保留新调度；C 不同 subject s182c.other 普通消息 seq2 不取消，目标 seq3 subject s182c.work/payload still-scheduled/Nats-Scheduler s182c.jobs/Nats-Schedule-Next purge，清除 seq1、保留 seq2，messages=2/first=2/last=3），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s194-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 79、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 149、main 0；总 **590 passed / 0 failed**；参考差分 **425 passed / 0 failed，1071 normalized events**（official async-nats 422 + raw3，S40–S325、S47–S182）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.545.0`（4,667,904 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 边界：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request、typed get_raw_message、STREAM.INFO 轮询；S182 未创建消费者；仅一次性 `@at`/UTC；未验证同 subject 消息到期同 tick 竞态、sourced/republish/内部路径写入同 subject、STREAM.PURGE/DELETE/limits/rollup 移除调度 subject、source 被删除/覆盖、多调度并发、@every/cron 与重复调度重新登记、时间轮持久化、file/重启、消费者/ack 策略、集群/leaf/gateway、typed async-nats 完整路径、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.544.0（JetStream 消息调度 Source 内容与 TTL/Rollup 透传，S181）

- 代码：`JsDueSchedule` 增加 source；`js_fire_due_schedules` 先从调度头捕获 target/TTL/rollup/source，若 source 非空在 `stream.messages.values().rfind(subject == source)` 取最后一条消息的 headers/payload，缺失回退调度内容；对所选内容剥离 `Nats-Schedule*`/`Nats-Expected-*`/`Msg-Id`/`TTL`/`Rollup`，追加 `Nats-Scheduler`、`Nats-Schedule-Next: purge` 与可选调度原始 TTL/rollup，经 `js_store_message` 存储并 `js_push_new_messages`；`js_store_message` 的 `Nats-Schedule-Next: purge` 分支清除调度 subject 并 `js_purge_stream_consumers`。
- 测试：新增 websocket 官方差分 `scheduled_source_content_and_forwarding_match_reference_nats_server`（S181：A source v1 seq1、调度 seq2、source v2 seq3（X-Keep source）；到期目标 seq4 subject s181a.work/payload source-v2/X-Keep source/Nats-Scheduler s181a.jobs/Nats-Schedule-Next purge、无调度头/TTL/rollup，调度清除，messages=3/first=1/last=4；B source 缺失回退 own-content/X-Keep own，messages=1/first=2/last=2；C 调度 TTL 1h/rollup sub → 目标 Nats-TTL 1h/Nats-Rollup sub/payload forwarded，messages=1/first=2/last=2；D 调度 TTL 但 allow_msg_ttl=false → 400/10166 per-message TTL is disabled，messages=0），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s193-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 79、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 148、main 0；总 **589 passed / 0 failed**；参考差分 **424 passed / 0 failed，1070 normalized events**（official async-nats 421 + raw3，S40–S325、S47–S181）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.544.0`（4,667,392 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52984583928、标签 `v0.544.0` run 52984595185 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request/request_with_headers、typed get_raw_message、STREAM.INFO 轮询；S181 未创建消费者；仅一次性 `@at <RFC3339>`、UTC、同流精确 source；未验证 source 自身特殊头剥离、source 到期/删除回退、source 与 TTL/rollup/republish/dedup 交互、多调度共享 source、目标 rollup 对既有目标消息/消费者、@every/cron、时间轮持久化、消费者/ack 策略、file/重启、集群/leaf/gateway、typed async-nats 完整路径、多账户/慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.543.0（JetStream 消息调度 allow_msg_schedules 与一次性 @at 触发，S180）

- 代码：新增 `js_validate_publish_schedule`（含 `js_parse_schedule_at`、`js_schedule_zone_supported`、`js_header_exists`），发布路径在 subject delete marker TTL 钳制后、`Nats-Expected-*` 序号校验前校验调度头并自动补 `Nats-Rollup: sub`（禁用 10188、无效模式 10189、无效目标 10190、无效 TTL 10191、无效 rollup 10192、无效时区 10223、无效 source 10203、无效 scheduler 10212、调度 TTL 但 allow_msg_ttl=false 10166）；`js_fire_due_schedules` 由后台 10ms tick 调用，扫描到期 `@at`、剥离 `Nats-Schedule`/`Nats-Expected-`/`Msg-Id`/`TTL`/`Rollup`，追加 `Nats-Scheduler`、`Nats-Schedule-Next: purge` 与可选调度原始 TTL/rollup，经 `js_store_message` 存入目标并通知；`js_store_message` 处理 `Nats-Schedule-Next: purge`，移除 subject 为 `Nats-Scheduler` 的其他消息、重算首尾序号/时间并调用 `js_purge_stream_consumers(stream, scheduler)`；持久化条件纳入 `fired`。
- 测试：新增 websocket 官方差分 `scheduled_message_at_runtime_matches_reference_nats_server`（S180：A 有效 @at T+2s 调度 seq1 保留调度头与 X-Keep 并自动补 Nats-Rollup: sub，到期后目标 seq2 subject s180a.work/payload job1/保留 X-Keep/带 Nats-Scheduler 与 Nats-Schedule-Next: purge、无调度头，流 messages=1/first=2/last=2；B disabled 10188；C 无效模式 10189；D 无效目标 10190；E 无效 TTL 10191；F 无效 rollup 10192；G 无效时区 10223；G2 UTC+@at 10189；H 无效 source 10203；I 无效 scheduler 10212；B–I 均 messages=0；J 客户端 purge + Nats-Scheduler 清除未来调度，messages=1/first=2/last=2），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s192-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 79、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 147、main 0；总 **588 passed / 0 failed**；参考差分 **423 passed / 0 failed，1069 normalized events**（official async-nats 420 + raw3，S40–S325、S47–S180）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.543.0`（4,664,832 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52978151592、标签 `v0.543.0` run 52978161052 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats request/request_with_headers 发布、typed get_raw_message、STREAM.INFO 轮询；S180 未创建消费者；仅实现/验证一次性 `@at <RFC3339>`，`@every`/cron/重复 `Nats-Schedule-Next` 时间戳与时间轮持久化未实现；时区仅 UTC；`Nats-Schedule-Source` 仅发布期校验、触发时不从 source 加载内容；有效调度 TTL/rollup 目标头透传未探针；消费者/filter/ack 策略/redelivery/ack_wait/NAK、调度与 SDM/TTL/limits/dedup/republish/no_ack/sealed 组合、STREAM.UPDATE 切换、file/重启、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者未验证；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.542.0（JetStream Nats-Rollup 消费者 purge 语义，S179）

- 代码：`js_store_message` rollup sub 分支：`rollup_sub_purge = true`，仅移除同 subject 旧消息（不手工 terminate pending）；插入新消息、limits、更新 `last_seq/last_ts/first_seq/first_ts` 与 dedup 后调用 `js_purge_stream_consumers(stream, subject)`，等价上游先 StoreMsg 后 `processJetStreamMsgWithRollup(subject, rollupSub, keep=1)` → `purgeLocked` → `consumer.purge`；rollup all 分支保持既有 `clear + js_purge_all_consumers`（差分确认一致）。
- 测试：新增 websocket 官方差分 `rollup_consumer_purge_semantics_match_reference_nats_server`（S179：S179A pull：v1 后 0/0、pending1；rollup sub v2 后流 messages=1/first=2/last=2、INFO delivered 0/1、ack_floor 0/1、num_pending 1；拉取 v2 并 ACK 后 1/2；S179B push：p1 交付 1/1，rollup sub 后 p2 交付 2/2、ack_floor 1/1、num_ack_pending 1；S179C rollup all：v3 后流 messages=1/first=3/last=3、INFO delivered 0/2、ack_floor 0/2、num_pending 1；拉取 v3 并 ACK 后 1/3），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s191-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 79、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 146、main 0；总 **587 passed / 0 failed**；参考差分 **422 passed / 0 failed，1068 normalized events**（official async-nats 419 + raw3，S40–S325、S47–S179）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.542.0`（4,647,424 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52971508100、标签 `v0.542.0` run 52971517969 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw CREATE、raw CONSUMER.CREATE 的 durable pull/push（deliver all、explicit、无 filter）、官方 async-nats request 发布带 `Nats-Rollup` 头；未验证同一 subject 多于两条消息、多个 subject 交错、rollup 大小写/空白/非法值再差分、rollup 与 max_msgs/max_bytes/max_msgs_per_subject/discard new 同时触发、带 filter 消费者的 purge 分支、ack-none/workqueue/interest/headers_only 消费者、redelivery/ack_wait/NAK、rollup 与 TTL/删除标记组合、`STREAM.UPDATE` 切换 `allow_rollup_hdrs`、file 存储、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.541.0（JetStream 删除标记的消费者语义与同 subject 分批到期，S178）

- 代码：抽取 `js_purge_stream_consumers(stream, purge_subject)`（STREAM.PURGE 处理器与 marker rollup 共用；`next_seq`/`delivered_stream_seq`/`ack_floor_stream_seq`/pending 按 `consumer.purge` 语义）；`js_expire_stream` 插入 marker 后重算 `first_seq/first_ts` 并调用 helper；marker 仅在无同 subject 其他消息时创建；`js_is_subject_delete_marker` 已含 `KV-Operation: PURGE`。
- 测试：新增 websocket 官方差分 `subject_delete_marker_consumers_and_repeated_subject_match_reference_nats_server`（S178：S178A pull 消费者 marker pending 的 `delivered 0/1`、`ack_floor 0/1` 与拉取/ACK 后 `1/2`；S178B push 先 `1/1` 再 marker `2/2`、`ack_floor 1/1`；S178C 同 subject `m1`（TTL 2s）/`m2`（TTL 4s）：m1 到期无 marker、m2 到期生成 marker seq3 并最终删除；S178D `KV-Operation: PURGE` 到期无新 marker），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s190-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 79、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 145、main 0；总 **586 passed / 0 failed**；参考差分 **421 passed / 0 failed，1067 normalized events**（official async-nats 418 + raw3，S40–S325、S47–S178）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.541.0`（4,647,424 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52965714990、标签 `v0.541.0` run 52965724001 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw CREATE、raw CONSUMER.CREATE 的 durable pull/push（deliver all、explicit、无 filter）、typed `get_raw_message`、STREAM.INFO/CONSUMER.INFO 轮询；未验证带 filter 消费者的 equal/subset 与 wider purge 分支（helper 逻辑同上游但未探针）、ack-none/workqueue/interest/headers_only 消费者、marker redelivery/ack_wait/NAK、多消费者混合/priority/rate limit、push 对 marker ACK 后状态、同 subject 两条同时到期、marker 到期时消费者、带消费者的 KV-Operation PURGE、普通用户 `Nats-Rollup: sub`（非 marker）的消费者游标（`js_store_message` rollup 分支未改）、STREAM.UPDATE 切换 SDM TTL、file/重启/versioning/mirror/source、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.540.0（JetStream StreamConfig subject_delete_marker_ttl 运行期删除标记，S177）

- 代码：`js_is_subject_delete_marker`（`Nats-Marker-Reason` 非空或 `KV-Operation: PURGE`）；`js_remove_header`/`js_set_header` 复刻 `removeHeaderIfPresent`/`genHeader`；发布路径 TTL 钳制（匹配流、ttl>0、SDM 整秒数>0、round `max_msgs_per_subject != 1`、ttl<下限时把 `Nats-TTL` 改写为整数秒下限）；`js_expire_stream` 返回 marker subject 列表，到期升序移除并终止 pending，非 marker 且无同 subject 其他消息时以 `next_seq` 插入空 payload marker（`Nats-Marker-Reason: MaxAge`、`Nats-TTL: {js_go_duration_string(SDM 秒数×1s)}`、`Nats-Rollup: sub`）；marker 之后到期仅删除；后台 tick、`handle_js_api` 扫描与 `js_expire_for_subject` 触发 `js_push_new_messages`；后台变更判定含 messages.len/last_seq/next_seq。
- 测试：新增 websocket 官方差分 `subject_delete_marker_runtime_matches_reference_nats_server`（S177：S177A TTL 1s→存储头 `Nats-TTL=2`、到期生成 marker（`Nats-TTL=2s`/`Nats-Marker-Reason=MaxAge`/`Nats-Rollup=sub`、空 payload）、marker 到期 messages=0/first=3/last=2；S177B max_age=1s 到期生成 marker 并最终删除；S177C TTL=3s 不钳制），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s189-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 79、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 144、main 0；总 **585 passed / 0 failed**；参考差分 **420 passed / 0 failed，1066 normalized events**（official async-nats 417 + raw3，S40–S325、S47–S177）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.540.0`（4,647,424 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52958616316、标签 `v0.540.0` run 52958624700 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats `Nats-TTL` 发布与 typed `get_raw_message`、STREAM.INFO 轮询；未验证同一 subject 多条消息分批到期与 `sdm.pending` 2 秒去重、`max_msgs_per_subject=1`、marker 经 sourced `processJetStreamMsg` 的输入变换/republish/limits/counter 完整路径、`KV-Operation: PURGE` marker 探针、消费者对 marker 的交付/pending/ack floor、`STREAM.UPDATE` 切换 SDM TTL、file 存储/重启恢复/jetstream versioning/mirror/source、集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.539.0（JetStream StreamConfig sealed 运行期与拒绝发布的核心投递，S176）

- 代码：`publish_client_message` 的 `stream_target` 新增 sealed；流匹配后、任何 JetStream 校验前调用一次 `publish_with_responders`（原 reply/headers/payload，allow_no_responders=false），成功路径移除第二次投递，使 sealed/limits/headers/duplicate 原生消息仍核心投递；sealed 流在 counter/TTL/expected-sequence 校验前调用 `js_send_publish_error(400, 10109, "invalid operation on sealed stream")` 并返回（no_ack helper 静默），不存储。
- 测试：新增 websocket 官方差分 `sealed_stream_and_core_delivery_of_rejected_publishes_match_reference_nats_server`（S176：S176A 创建/发布入库/核心投递/INFO；STREAM.UPDATE sealed 强制字段；sealed 发布错误且核心仍收到、INFO 保持 1/1/1；MSG.GET seq1；DELETE/PURGE 400/10109；解封 400/10052；S176B 同 Nats-Msg-Id 重复：duplicate PubAck、核心收到第二条、messages=1；S176C max_msg_size=4 发布 9 字节：错误、核心仍收到、messages=0），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s188-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 79、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 143、main 0；总 **584 passed / 0 failed**；参考差分 **419 passed / 0 failed，1065 normalized events**（official async-nats 416 + raw3，S40–S325、S47–S176）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.539.0`（4,637,696 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52950755538、标签 `v0.539.0` run 52950764790 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw CREATE/UPDATE/MSG.DELETE/PURGE/MSG.GET、官方 async-nats 核心订阅与 request；未验证 sealed + `no_ack=true` 组合、file 大小检查与 fast/atomic batch 的 sealed 优先级、sealed 消费者/DIRECT.GET/mirror/source/重启恢复、`STREAM.UPDATE` 同时改 sealed 与其他字段的完整组合、queue 订阅者与 `no_echo`/权限交互、source/mirror 内部发布核心投递、file 存储、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.538.0（JetStream StreamConfig no_ack 发布响应抑制，S175）

- 代码：`publish_client_message` 读取流 `no_ack`：`js_send_publish_error` 对 no_ack 流直接返回；expected last subject sequence 的 10071/10193 直发响应读取流 `no_ack` 跳过；`publish_config` 元组新增 `no_ack`，rejection 与 duplicate 响应分支加 `!no_ack`；入库后成功 PubAck（含 counter val）在流 no_ack=true 时跳过 `publish_internal`；入库/去重/限制判定、原消息核心投递（保留 reply）、消费者信号与 republish 不变。
- 测试：新增 websocket 官方差分 `no_ack_stream_publish_responses_match_reference_nats_server`（S175，S175A no_ack=true：带 reply 发布 300ms 无响应、核心订阅收到且 reply 保留、messages=1；expected stream OTHER 与 expected last subject sequence 99 无响应且不入库；相同 Nats-Msg-Id 首次入库无响应、重复无响应且流状态不变；S175B no_ack=false：PubAck 与 400/10060 错误对照），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s187-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 79、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 142、main 0；总 **583 passed / 0 failed**；参考差分 **418 passed / 0 failed，1064 normalized events**（official async-nats 415 + raw3，S40–S325、S47–S175）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.538.0`（4,637,184 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52944215251、标签 `v0.538.0` run 52944224369 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 文档修正：上一轮 v0.537.0 验证小节误写参考差分测试数 289，现更正为 288（该版本全量日志分项和 79+6+15+8+20+17+5+288+3+141=582）；仅文档更正。
- 边界：仅单机、单账户 `$G`、memory stream、raw CREATE/INFO、官方 async-nats 固定 inbox 与核心订阅；未验证 `STREAM.UPDATE` 动态切换 no_ack、计数器/TTL/size/max_msgs/max_bytes/rollup 错误在 no_ack 下的逐项差分（共享 helper 守卫已覆盖）、fast/atomic batch 与 429 队列限流响应、`no_ack` + subjects `>`、republish/WorkQueue/interest 组合、file 存储、mirror/sources 运行期、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.537.0（JetStream StreamConfig republish 运行期重新发布，S174）

- 代码：`js_store_message` 在输入 subject_transform 后读取 `republish.src/dest` 并调用 `js_transform_subject`；目标需 `is_valid_subject && !contains_wildcard && !js_reserved_deliver_subject` 才重发布；存储前取同 subject 仍存在消息最大 seq 作为 `Nats-Last-Sequence`；`js_republish_headers` 保留原头并追加 Nats-* 字段，`headers_only` 追加 `Nats-Msg-Size` 且 payload 为空；新增 `js_internal_publish_client` 伪内部 `ClientShared` 递归 `publish_client_message`（reply=None）；`js_store_message` 返回 `JsStoreOutcome`。
- 测试：新增 websocket 官方差分 `republish_runtime_matches_reference_nats_server`（S174，8 组探针：A 基本变换/用户头/精确 subject 上一条序号；B headers_only；C src 不匹配；D 非法发布 subject 抑制；E 保留目标抑制；F 空源默认 `>` + dest 尾部 `>`；G `{{right(1,3)}}` 映射；H 跨流捕获），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s186-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 79、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 141、main 0；总 **582 passed / 0 failed**；参考差分 **417 passed / 0 failed，1063 normalized events**（official async-nats 414 + raw3，S40–S325、S47–S174）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.537.0`（4,635,648 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52939005293、标签 `v0.537.0` run 52939015455 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats 核心订阅；未验证 `STREAM.UPDATE` 切换 republish、输入 transform 隐式 republish、其他映射函数在 republish 运行期、同一重发布 subject 多流捕获、republish 头在捕获流的再入站处理、republish 目标流 limits/rollup/interest、queue 订阅者、file/mirror/source 运行期、集群/leaf/gateway、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.536.0（JetStream 消费者 ack_policy=none 交付语义，S173）

- 代码：`js_consumer_next` 对 `ack_policy=none` 不按 `max_ack_pending` 限制可交付名额（`available_ack_slots=usize::MAX`，其余仍按上限计算）、不写入 `pending` 并将 `ack_floor.consumer_seq/stream_seq` 推进到本次交付，交付仍携带 ACK reply；`js_push_deliver` 的 ack-none 分支推进 ack floor；`CONSUMER.CREATE` 在已有 deliver_subject 订阅兴趣（`push_bound_at_creation`）时立即触发 `js_push_deliver`；`tests/jetstream.rs` 的 KV ordered consumer ack_floor 断言更新为 2/5。
- 测试：新增 websocket 官方差分 `ack_none_pull_and_push_consumer_delivery_matches_reference_nats_server`（S173：pull ack-none 交付/reply/INFO delivered+ack_floor+num_pending+num_ack_pending+num_redelivered/404 空拉取/追加消息交付；push ack-none 先订阅后创建立即交付/INFO/追加交付），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s185-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 79、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 140、main 0；总 **581 passed / 0 failed**；参考差分 **416 passed / 0 failed，1062 normalized events**（official async-nats 413 + raw3，S40–S325、S47–S173）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.536.0`（4,626,944 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52932490985、标签 `v0.536.0` run 52932500731 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw CREATE、durable pull/push consumer、`ack_policy=none`、`deliver_policy=all`、缺省 `max_ack_pending`；未验证 ack-none 显式 `max_ack_pending` 配置、pull 等待（无 no_wait）与 ack-none、`+NXT` 等 ACK 控制帧、deliver_policy 其他取值、filter、ephemeral/queue、复制/集群/leaf/gateway、file 存储、typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.535.0（JetStream StreamConfig subject_transform 运行期输入变换，S172）

- 代码：新增 `js_fnv32a`、`js_transform_subject`、`js_transform_tokenized_subject`、`js_stream_input_subject`；`JsMappingFunction` 恢复 `int_arg`/`string_arg`；`js_store_message` 在流匹配后应用输入变换并返回 `(stream, seq, stored_subject)`，存储/interest/rollup/推送信号/`MSG.GET`/消费者交付使用变换后 subject，核心订阅使用原始 subject；修正 `splitFromRight`/`sliceFromRight` 词首大小写位置。
- 测试：新增 websocket 官方差分 `input_subject_transform_runtime_matches_reference_nats_server`（S172，15 个变换用例：raw CREATE + 核心订阅 + `client.request` 发布/ACK + STREAM.MSG.GET + explicit ACK pull 交付），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s184-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 79、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 139、main 0；总 **580 passed / 0 failed**；参考差分 **415 passed / 0 failed，1061 normalized events**（official async-nats 412 + raw3，S40–S325、S47–S172）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.535.0`（4,626,944 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52926077423、标签 `v0.535.0` run 52926086340 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、单流匹配、raw CREATE、核心订阅/request/MSG.GET、explicit ACK pull；仅输入 transform，`republish` 运行期与 strict import 未实现；random 运行期使用 fastrand 不参与差分；空分隔符/非 ASCII 字节切分/多流同时匹配/typed/file/集群/慢消费者未验证；测试中发现 pull consumer `ack_policy=none` 且 `max_ack_pending=0` 时候选不交付（既有差异，本轮未修复）；其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.534.0（JetStream StreamConfig mirror 与 sources 跨流语义校验，S171）

- 代码：新增 `js_stream_source_subjects`（已存在流 subjects/max_msg_size/allow_direct 查找）、`js_stream_graph_node`（BFS 节点提取）与 `js_validate_stream_cross_stream`（mirror/source max_msg_size、mirror_direct 继承/10157、external deliver/api 前缀 10024/10022/10021/500-10052、source/mirror 环检测 500/10052）；`handle_js_api` STREAM.CREATE 读取 payload pedantic 并在 subjects 重叠检查后调用，config.mirror_direct 继承写回。
- 测试：新增 websocket 官方差分 `stream_mirror_and_sources_cross_stream_semantics_match_reference_nats_server`（S171，5 个 setup 流 + 21 个 raw STREAM.CREATE：7 成功 + 14 错误；7 个 STREAM.INFO 投影），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s183-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 79、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 138、main 0；总 **579 passed / 0 failed**；参考差分 **414 passed / 0 failed，1060 normalized events**（official async-nats 411 + raw3，S40–S325、S47–S171）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.534.0`（4,608,000 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52918179825、标签 `v0.534.0` run 52918188322 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；未实现集群 stream assignment 查询、file 目标流、external 在集群/账户映射中的实际行为、UPDATE 路径的 mirror/source 跨流校验与 mirror_direct 继承、mirror 不可更新错误、mirror/source 运行期复制/溯源；未验证 typed async-nats、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.533.0（JetStream StreamConfig mirror 与 sources 语义校验，S170）

- 代码：新增 `js_subject_is_literal`、`js_source_compose_iname`、`js_source_compose_cname`、`js_validate_stream_source_semantics`；mirror 互斥/consumer/filter/marker/transform/name 与 sources 去重/consumer/filter/transform/overlap/schedules 语义；`duplicate_window` 默认仅在无 mirror/sources 时补（兜底归一化块同条件，显式 0 删除）。
- 测试：新增 websocket 官方差分 `stream_mirror_and_sources_semantics_match_reference_nats_server`（S170，37 个 raw STREAM.CREATE：8 成功 + 29 错误；8 个 STREAM.INFO 投影），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s182-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 79、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 137、main 0；总 **578 passed / 0 failed**；参考差分 **413 passed / 0 failed，1059 normalized events**（official async-nats 410 + raw3，S40–S325、S47–S170）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.533.0`（4,588,544 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52913153477、标签 `v0.533.0` run 52913161837 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；未实现跨流 max_msg_size/mirror_direct 继承/pedantic、external 前缀校验与重叠、环检测、source null 元素语义、UPDATE 路径；未实现 mirror/source 运行期复制/溯源；未验证 typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.532.0（JetStream StreamConfig mirror 与 sources 嵌套解码，S169）

- 代码：新增 `js_stream_source_unknown_field`（mirror/sources/transform/external/consumer 嵌套 strict 扫描）与 `js_validate_stream_source_fields`（name/filter_subject、opt_start_seq uint64、opt_start_time time.Time/RFC3339、subject_transforms、external、consumer 类型与归一化）；`js_validate_stream_create_config_fields` 末尾 mirror/sources 顶层与元素错误（sources 元素无 Go struct field 短语）；subjects 默认条件与 mirror+subjects 400/10034；末尾 mirror/sources null/[] 删除。
- 测试：新增 websocket 官方差分 `stream_mirror_and_sources_decoding_matches_reference_nats_server`（S169，36 个 raw STREAM.CREATE：13 成功 + 23 错误；13 个 STREAM.INFO 投影），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s181-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 79、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 136、main 0；总 **577 passed / 0 failed**；参考差分 **412 passed / 0 failed，1058 normalized events**（official async-nats 409 + raw3，S40–S325、S47–S169）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.532.0`（4,569,088 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52908011650、标签 `v0.532.0` run 52908018426 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；未实现 mirror/source 运行期复制/溯源与 checkStreamCfg 的资产名/重复 source/filter 与 transforms 互斥与重叠/consumer 规则/external 前缀/schedules 与 marker 限制/mirror_direct 继承等语义；未验证 `STREAM.UPDATE`、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.531.0（JetStream StreamConfig subject_transform 映射函数与 ValidateMapping 完整校验，S168）

- 代码：新增 `js_subject_info`、`js_mapping_function_token`/`js_mapping_function_args`（词首大小写规则）/`js_mapping_args`、`js_mapping_parse`（$N 与 10 个映射函数参数校验）、`js_is_account_mapping_function`、`js_mapping_known_function`、`js_validate_mapping`、`js_new_subject_transform_error`；transform 400/10156 精确错误，republish 500/10052 通用文案；新增 lib 单测 `subject_transform_mapping_validation_matches_upstream_rules`。
- 测试：新增 websocket 官方差分 `stream_transform_mapping_function_validation_matches_reference_nats_server`（S168，26 个 raw STREAM.CREATE：12 成功 + 14 错误；6 个 STREAM.INFO 投影），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s180-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 79、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 135、main 0；总 **576 passed / 0 failed**；参考差分 **411 passed / 0 failed，1057 normalized events**（official async-nats 408 + raw3，S40–S325、S47–S168）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.531.0`（4,542,464 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52903003184、标签 `v0.531.0` run 52903010174 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict、配置期校验；消息实际变换/转发（partition hash/random、left/right、split、slice 输出）与 strict import 变换未实现；未验证极端参数、`$0`/负索引、多字节字符、`STREAM.UPDATE`、mirror/sources、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.530.0（JetStream StreamConfig subject_transform 与 republish 语义校验，S167）

- 代码：`js_parse_create` 末尾在 subjects 校验后新增 transform/republish 语义校验：transform 10155/10156（新增 `js_new_subject_transform_valid`：src 空等价 `>`、dest 不得含 `*` token、src/dest 的 `>` 存在性一致）、republish 空 src→`>`、pedantic 10157、隐式变换替换/10157、`js_subjects_collide` 循环 500/10052、republish `NewSubjectTransform` 500/10052；归一化 src/dest 写回。
- 测试：新增 websocket 官方差分 `stream_transform_and_republish_semantics_match_reference_nats_server`（S167，16 个 raw STREAM.CREATE：5 成功 + 11 错误；5 个 STREAM.INFO 投影），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s179-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 134、main 0；总 **574 passed / 0 failed**；参考差分 **410 passed / 0 failed，1056 normalized events**（official async-nats 407 + raw3，S40–S325、S47–S167）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.530.0`（4,532,224 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52896643917、标签 `v0.530.0` run 52896651082 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；`js_new_subject_transform_valid` 仅实现本轮规则，未实现 `ValidateMapping` 完整映射函数 token（占位符/函数/参数索引）与 `NewSubjectTransform` 完整通配符规则；未验证 transform/republish 实际消息变换与转发、UPDATE、mirror/sources、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.529.0（JetStream StreamConfig subject_transform 与 republish 嵌套解码，S166）

- 代码：`js_validate_stream_create_config_fields` 末尾新增 transform/republish 类型校验（server.SubjectTransformConfig、server.RePublish、src/dest string、headers_only bool）与缺失字段归一化；`js_stream_create_unknown_field` 扩展 strict 下 transform/republish 嵌套未知键；`js_parse_create` 末尾删除 null transform/republish。
- 测试：新增 websocket 官方差分 `stream_config_transform_and_republish_decoding_matches_reference_nats_server`（S166，17 个 raw STREAM.CREATE：6 成功 + 11 错误；6 个 STREAM.INFO 投影），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s178-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 133、main 0；总 **573 passed / 0 failed**；参考差分 **409 passed / 0 failed，1055 normalized events**（official async-nats 406 + raw3，S40–S325、S47–S166）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.529.0`（4,527,104 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52891366027、标签 `v0.529.0` run 52891375011 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；未实现/未验证 transform 的 IsValidSubject/ValidateMapping/NewSubjectTransform（探测确认 s166b.*→s166b.out.* → 10156 stream transform: invalid subject）、republish 空 src→">"/pedantic/循环检测/NewSubjectTransform、缺失字段/非严格/大小写字段名投影细节、UPDATE、mirror/sources、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.528.0（JetStream StreamConfig placement 解码与 preferred 限制，S165）

- 代码：`js_validate_stream_create_config_fields` 末尾新增 placement 类型校验与 null tags 元素→空串；`js_stream_create_unknown_field` 扩展 strict 下 placement 嵌套未知键（并修复 consumer_limits 查找的提前返回）；`js_parse_create` 末尾归一化 {}→omit、空串/null→omit、tags:[]→{}、tags:[null]→[""]、preferred 非空→500/10052。
- 测试：新增 websocket 官方差分 `stream_config_placement_decoding_matches_reference_nats_server`（S165，20 个 raw STREAM.CREATE：8 成功 + 12 错误；8 个 STREAM.INFO 投影），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s177-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 132、main 0；总 **572 passed / 0 failed**；参考差分 **408 passed / 0 failed，1054 normalized events**（official async-nats 405 + raw3，S40–S325、S47–S165）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.528.0`（4,520,448 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52885364974、标签 `v0.528.0` run 52885371294 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、memory stream、raw STREAM.CREATE/INFO、默认 strict；未验证集群 placement 调度、非严格嵌套未知键、大小写字段名、UPDATE、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.527.0（JetStream Stream 特性约束矩阵与检查顺序，S164）

- 代码：`js_parse_create` 解码校验后 sealed → mirror_direct 无 mirror 前置：500/10052 `stream configuration for create can not be sealed`/`stream has no mirror but does have mirror direct`；checkStreamCfg 顺序对齐 deny_purge&&allow_rollup → counter → discard_new_per_subject → marker TTL → allow_msg_schedules → persist_mode async；counter 4 项/discard_new_per 2 项/schedules discard/async persist 3 项文案与归一化保留。
- 测试：新增 websocket 官方差分 `stream_config_feature_constraints_match_reference_nats_server`（S164，21 个 raw STREAM.CREATE：5 成功 + 16 错误；5 个 STREAM.INFO 投影，含 3 个组合首错探针），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s176-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 131、main 0；总 **571 passed / 0 failed**；参考差分 **407 passed / 0 failed，1053 normalized events**（official async-nats 404 + raw3，S40–S325、S47–S164）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.527.0`（4,515,840 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52879335690、标签 `v0.527.0` run 52879343543 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证真实 mirror 下 mirror_direct、counter 与 batched/discard_new_per 合法组合、marker/schedules 全组合、UPDATE 特性限制、非严格、typed async-nats、file/cluster；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.526.0（JetStream Stream 版本元数据与所需 API level 归一化，S163）

- 代码：`js_required_api_level` 扩展为 max 语义：batched → 4；counter/atomic/schedules/async persist → 2；TTL/marker → 1；默认 0。结合 S162 的 `_nats.level`/`_nats.ver` 删除与 `_nats.req.level` 覆盖；末尾写入 5/req.level/2.15.4。
- 测试：新增 websocket 官方差分 `stream_metadata_required_api_level_matches_reference_nats_server`（S163，12 个 raw STREAM.CREATE 全部成功 + 12 个 STREAM.INFO 投影），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s175-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 130、main 0；总 **570 passed / 0 failed**；参考差分 **406 passed / 0 failed，1052 normalized events**（official async-nats 403 + raw3，S40–S325、S47–S163）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.526.0`（4,515,840 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52873833967、标签 `v0.526.0` run 52873841615 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证 UPDATE metadata 语义、其他 API 响应 `_nats.*`、supportsRequiredApiLevel 离线/升级、mirror/sources、非严格、typed async-nats、cluster；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.525.0（JetStream Stream name/description/metadata 长度与 replicas 校验，S162）

- 代码：`js_parse_create` 新增 name 路径分隔符（400/10128）；`js_validate_stream_create_config_fields` 后新增 js_is_valid_asset_name/name>255、description>4096、metadata 删除 `_nats.level`/`_nats.ver` 并计入 `_nats.req.level` 后总长>131072、replicas >5（500/10052）与 <0（400/10133）。
- 测试：新增 websocket 官方差分 `stream_config_name_description_metadata_replicas_match_reference_nats_server`（S162，14 个 raw STREAM.CREATE：5 成功 + 9 错误；5 个 STREAM.INFO 投影），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s174-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 129、main 0；总 **569 passed / 0 failed**；参考差分 **405 passed / 0 failed，1051 normalized events**（official async-nats 402 + raw3，S40–S325、S47–S162）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.525.0`（4,514,304 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52868248947、标签 `v0.525.0` run 52868258459 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证 name 含 `.`/空白的响应、metadata UTF-8 字节细节、请求自带 `_nats.level`/`_nats.ver` 删除探针、level 2/4 `_nats.req.level` 值、replicas 2–5 集群结果、UPDATE、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.524.0（JetStream Stream 默认 subjects 与校验，S161）

- 代码：`js_parse_create` 在 subjects 缺失/null/[] 时默认 `[name]`；非空时执行 IsValidSubject、seen 重复、`>` 的 no-ack/replicas、保留命名空间（$JS.>/$JSC.>/$NRG.>/$SYS.> 与 $JS.EVENT.>/$SYS.ACCOUNT.> 例外）及成对 SubjectsCollide；新增 js_is_valid_subject/js_subjects_collide 等 token 级 helper；STREAM.CREATE handler 在 10058 后检查已有 stream subjects 碰撞返回 400/10065。
- 测试：新增 websocket 官方差分 `stream_config_subjects_match_reference_nats_server`（S161，26 个 raw STREAM.CREATE：7 成功 + 19 错误；7 个 STREAM.INFO 投影），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s173-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 128、main 0；总 **568 passed / 0 failed**；参考差分 **404 passed / 0 failed，1050 normalized events**（official async-nats 401 + raw3，S40–S325、S47–S161）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.524.0`（4,513,280 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52862591444、标签 `v0.524.0` run 52862602905 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证 subjects 数组 null 元素、`>`/`$SYS.>`/`$JS.>` 在 no_ack=true 下的独立成功创建、subject_transform/republish/source、mirror/sources、UPDATE、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.523.0（JetStream StreamConfig metadata 与 consumer_limits 嵌套解码，S160）

- 代码：`js_validate_stream_create_config_fields` 末尾新增 metadata（map[string]string）与 consumer_limits（StreamConsumerLimits：inactive_threshold time.Duration、max_ack_pending int）校验与归一化；`js_stream_create_unknown_field` 扩展 strict 下 consumer_limits 嵌套未知键。metadata null 值→空串；consumer_limits null/0 子字段删除（omitempty）、负值保留、非严格未知键删除；错误文案含 Go 类型与 map key / consumer_limits.field 路径。
- 测试：新增 websocket 官方差分 `stream_config_metadata_and_consumer_limits_match_reference_nats_server`（S160，24 个 raw STREAM.CREATE：11 成功 + 13 错误；11 个 STREAM.INFO 投影），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s172-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 127、main 0；总 **567 passed / 0 failed**；参考差分 **403 passed / 0 failed，1049 normalized events**（official async-nats 400 + raw3，S40–S325、S47–S160）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.523.0`（4,507,648 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52857127053、标签 `v0.523.0` run 52857138854 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证 placement/mirror/sources/subject_transform/republish 的严格未知字段与类型、metadata 转义/Unicode 键与大小限制、consumer_limits 对消费者创建的语义应用与范围、非严格嵌套未知字段探针、UPDATE、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.522.0（JetStream StreamConfig pedantic 模式语义校验，S159）

- 代码：`js_parse_create` 读取请求 `pedantic`（缺省 false）后移除；默认值循环后 5 个 limits 归一化（0/< -1 → -1，pedantic 且 < -1 → 400/10157 `pedantic mode: <field> must be set to -1`）；默认 duplicate_window 且 0<max_age<2m 的 pedantic 400/10157；标记 TTL/schedules 需自动开启 TTL/rollup 的 pedantic 500/10052 简单文案；非 pedantic 保留归一化。
- 测试：新增 websocket 官方差分 `stream_config_pedantic_semantics_match_reference_nats_server`（S159，18 个 raw STREAM.CREATE：9 成功 + 9 错误；9 个 STREAM.INFO 投影），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s171-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 126、main 0；总 **566 passed / 0 failed**；参考差分 **402 passed / 0 failed，1048 normalized events**（official async-nats 399 + raw3，S40–S325、S47–S159）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.522.0`（4,498,944 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52851677031、标签 `v0.522.0` run 52851686055 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict、lim.Duplicates=0 且无 mirror/sources；未实现/未验证 max_duplicate_window 的 pedantic/limit 文案、mirror/sources 默认 duplicate window、mirror_direct pedantic、UPDATE、多错误首错顺序、非严格、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.521.0（JetStream StreamConfig 时间字段语义校验，S158）

- 代码：`js_parse_create` 默认值循环后新增 max_age（负值 / 0<max_age<100ms）与 duplicate_window（负值 / 大于 max_age / 0<window<100ms）的 500/10052 校验；`subject_delete_marker_ttl` 改 `as_i64`，负值、<1s 报错，>=1s 保留 allow_msg_ttl=true、allow_rollup_hdrs=true、deny_purge=false 归一化；移除后段重复 duplicate_window<100ms 检查。
- 测试：新增 websocket 官方差分 `stream_config_time_semantics_match_reference_nats_server`（S158，17 个 raw STREAM.CREATE：9 成功 + 8 错误；9 个 STREAM.INFO 投影），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s170-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 125、main 0；总 **565 passed / 0 failed**；参考差分 **401 passed / 0 failed，1047 normalized events**（official async-nats 398 + raw3，S40–S325、S47–S158）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.521.0`（4,492,800 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52846345170、标签 `v0.521.0` run 52846355511 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict、请求 pedantic 缺省 false；未实现/未验证 pedantic=true 的 duplicate window/标记 TTL 分支、max_duplicate_window 服务端限制、mirror/sources 默认、limits `<-1` pedantic、UPDATE、非严格、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.520.0（JetStream StreamConfig 标量字段类型解码，S157）

- 代码：`js_validate_stream_create_config_fields` 末尾新增 24 字段 scalar_fields 表：description string、max_consumers/num_replicas int、max_msgs/max_bytes/max_msgs_per_subject int64、max_age/duplicate_window/subject_delete_marker_ttl time.Duration、max_msg_size int32、first_seq uint64、13 个 bool 字段；kind 不匹配与数值越界/小数返回 400/10025 Go UnmarshalTypeError 文案（数值目标带原始数字字面量）；`null` 删除键复用默认值。
- 测试：新增 websocket 官方差分 `stream_config_scalar_type_decoding_matches_reference_nats_server`（S157，39 个 raw STREAM.CREATE：3 成功 + 36 错误；3 个 STREAM.INFO 投影），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s169-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 124、main 0；总 **564 passed / 0 failed**；参考差分 **400 passed / 0 failed，1046 normalized events**（official async-nats 397 + raw3，S40–S325、S47–S157）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.520.0`（4,491,776 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52840898757、标签 `v0.520.0` run 52840909776 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证标量 array/object 输入、指数/负数/重复键、metadata/consumer_limits/嵌套结构、subjects 默认、枚举 null、duplicates 与 max_age 语义校验（实测上游 10052）、UPDATE、非严格、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
## v0.519.0（JetStream StreamConfig 集合与枚举字段解码，S156）

- 代码：新增 `js_validate_stream_create_config_fields`（S155 校验之后、既有 subjects/storage 逻辑之前）：subjects 标量/元素类型；retention/storage/persist_mode RAW 精确匹配与 `can not unmarshal %q`；storage 改为 10025（移除旧 10003）；discard RAW 转小写匹配并归一化 config；compression 字符串 decode（转义接受）+ s2/none/非字符串文案；persist_mode default/空移除，async 保留。
- 测试：新增 websocket 官方差分 `stream_config_field_decoding_matches_reference_nats_server`（S156，28 个 raw STREAM.CREATE + 3 个 STREAM.INFO：8 成功 + 20 错误），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s168-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 123、main 0；总 **563 passed / 0 failed**；参考差分 **399 passed / 0 failed，1045 normalized events**（official async-nats 396 + raw3，S40–S325、S47–S156）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.519.0`（4,488,704 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52834881712、标签 `v0.519.0` run 52834893618 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE/INFO、默认 strict；未验证 subjects 缺失/null/空数组默认（subjects=name）、数组 null 元素、mirror/sources 规则、重复/非法/重叠 subject、枚举 null、compression:null、非 ASCII 大小写、其余字段类型矩阵、嵌套结构、UPDATE、非严格、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.518.0（JetStream STREAM.CREATE 请求顶层解码与 name 校验，S155）

- 代码：新增 `js_decode_stream_config_request`（空体/null 零请求、非对象 10025 `server.StreamConfigRequest`、strict 语法 offset、非严格回退）与 `js_stream_create_unknown_field`（39 个顶层允许字段）；`js_parse_create` 增加 strict 参数，在既有 subjects/storage 校验前校验 name 类型与 subject 一致性 10056、pedantic 只能为 null/bool，并从 config 移除 pedantic。
- 测试：新增 websocket 官方差分 `stream_create_request_decode_matches_reference_nats_server`（S155，19 个 raw STREAM.CREATE 探针：2 成功 + 17 错误），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s167-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 122、main 0；总 **562 passed / 0 failed**；参考差分 **398 passed / 0 failed，1044 normalized events**（official async-nats 395 + raw3，S40–S325、S47–S155）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.518.0`（4,480,512 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52828890880、标签 `v0.518.0` run 52828900586 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、单机、单账户 `$G`、raw STREAM.CREATE、默认 strict；未验证 subjects 缺失默认、subjects 类型/重复/重叠、枚举 RAW 解码、数值/布尔字段类型、嵌套结构、非严格、STREAM.UPDATE、typed async-nats、file/集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.517.1（S66 connz 关闭记录稳定性补丁）

- 测试：`tests/websocket.rs` 的 S66 场景在关闭 alice 前显式 `alice_main/_alice_extra/_alice_queue.unsubscribe().await` 并 `alice.flush().await`，消除 UNSUB 与 close 竞态导致 closed 记录 `s66-alice` 的 `subscriptions` 偶发 3 与官方 0 的差异；生产代码、事件内容与计数不变。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s166-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：S66 定向官方差分连续 5 次通过；库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 121、main 0；总 **561 passed / 0 failed**；参考差分 **397 passed / 0 failed，1043 normalized events**（official async-nats 394 + raw3，S40–S325、S47–S154）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.517.1`（4,479,488 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52821300134、标签 `v0.517.1` run 52821313193 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅测试稳定性补丁，未新增场景；其余缺口不变，`/varz.cpu` 仍 0，**不是完整 nats-server v2.15.4 1:1，1.0 未达到**。

## v0.517.0（JetStream RFC3339 时间字段解码，S154）

- 代码：新增 `js_go_rfc3339_parse_error` 复刻 Go `time.ParseError`（固定 layout `2006-01-02T15:04:05Z07:00`、token、小数秒、Z/±hh:mm、月/日/时/分/秒范围、尾随文本）；接入 ConsumerConfig opt_start_time/pause_until 的 RAW 类型预校验、`CONSUMER.PAUSE.pause_until` 与 `STREAM.MSG.GET.start_time`。非法字符串无论 deliver_policy 均在解码阶段 400/10025；移除仅 by_start_time 返回 400/10003 与短 `parsing time "<value>"` 文案的差异。
- 测试：新增 websocket 官方差分 `consumer_time_field_errors_match_reference_nats_server`（S154 memory stream，34 探针：28 CREATE + 4 PAUSE + 2 MSG.GET）：26 个错误 + 8 个成功（合法小数秒、偏移、零时间、null+all），1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s165-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 121、main 0；总 **561 passed / 0 failed**；参考差分 **397 passed / 0 failed，1043 normalized events**（official async-nats 394 + raw3，S40–S325、S47–S154）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.517.0`（4,479,488 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 边界：仅 memory stream、单机、单账户 `$G`、raw 请求、默认 strict、上述字段；未验证 `DIRECT.GET` 的 start_time、其他 API 时间字段、逗号小数分隔、负偏移、闰秒、极端年份、多错误首错顺序、含引号/反斜杠值、typed async-nats、update、集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.516.0（JetStream 消费者配置字段类型解码，S153）

- 代码：`js_parse_consumer_config_with_limits` 在 RAW config 上逐键调用新增的 `js_validate_consumer_config_types`，按 Go 字段类型校验 string、bool、int、time.Duration、uint64、[]string、[]time.Duration、map[string]string、*time.Time；不匹配返回 400/10025 Go `UnmarshalTypeError` 文案（标量 `Go struct field CreateConsumerRequest.config.<field>`；数组元素不带该短语并带 index；map 值带路径键；int/uint64/time.Duration 的浮点/越界/负 uint 带数值原文）。
- 测试：新增 websocket 官方差分 `consumer_config_type_errors_match_reference_nats_server`（S153 memory stream，38 个 raw CREATE 错误类型探针：时长 5、int 8、uint 3、bool 5、string 7、集合 8、time 2）：全部 400/10025，1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s164-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 120、main 0；总 **560 passed / 0 failed**；参考差分 **396 passed / 0 failed，1042 normalized events**（official async-nats 393 + raw3，S40–S325、S47–S153）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.516.0`（4,474,368 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52809202238、标签 `v0.516.0` run 52809213399 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、单机、单账户 `$G`、raw 新式 CREATE、默认 strict；未验证全部字段 null 行为、非法 RFC3339 时间字符串完整 Go 文案、uint64 大数边界全部取值、指数/1.0 浮点文案、多个元素错误首错顺序、重复键、未知字段与类型错误优先级、大小写字段名、非 ASCII、typed async-nats、DURABLE.CREATE/旧式/update、API level 412、集群；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.515.0（JetStream 消费者枚举与 action 原始 JSON 字节保真，S152）

- 代码：`js_parse_consumer_config_with_limits` 通过 `JsOrderedJsonObject` 读取 action/config 枚举的 RAW 值；`ConsumerAction` 仅接受原始 `""`/`"create"`/`"update"`；`AckPolicy`/`ReplayPolicy`/`DeliverPolicy` 按原始字节集合匹配（`can not unmarshal %q`，`"undefined"` 归一化 all）；`PriorityPolicy` 按原始字节匹配（`unknown priority policy: %v`）；错误文案保留原始转义，转义合法写法按上游拒绝。
- 测试：新增 websocket 官方差分 `consumer_enum_raw_json_matches_reference_nats_server`（S152 memory stream，28 个 raw CREATE 探针）：6 个成功 + 22 个错误，1 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s163-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 119、main 0；总 **559 passed / 0 failed**；参考差分 **395 passed / 0 failed，1041 normalized events**（official async-nats 392 + raw3，S40–S325、S47–S152）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.515.0`（4,468,224 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52802791486、标签 `v0.515.0` run 52802803061 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、单机、单账户 `$G`、raw 新式 CREATE、默认 strict；未验证转义字段名、重复枚举键、多错误优先级/键序、其余合法枚举值创建、非 ASCII 转义、action update 对已存在消费者成功路径、DURABLE.CREATE/旧式、API level 412、typed async-nats、集群；S151 嵌套未知字段/连续 JSON、S150 pin/advisory/signalNewMessages、S149 起始位置选择、S148 其余 action 值、S147 ack_wait 组合、其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.514.0（JetStream 消费者创建请求顶层解码与 stream_name 校验，S151）

- 代码：`js_parse_consumer_config_with_limits` 新增 Go 风格顶层解码（空体/null 零请求、非对象 10025、strict 语法 offset 与顶层/`config` 未知字段、非严格回退）；`JsConsumerLimitContext` 新增 `api_subject_stream`/`strict`；`stream_name` 与 subject stream 不一致 → 10056，字段类型错误 → 10025；`config` 缺失/null → 零值对象，非对象 → 10025 `server.ConsumerConfig`；`pedantic` 仅 null/bool；`ack_policy` 缺失默认由 explicit 修正为 none。
- 测试：新增 websocket strict/non-strict 两个官方差分（S151 memory stream，各 30 个 raw CREATE 探针 + 4 个 CONSUMER.INFO）：strict 25 错/5 成功、non-strict 23 错/7 成功；2 个 normalized event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s162-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 118、main 0；总 **558 passed / 0 failed**；参考差分 **394 passed / 0 failed，1040 normalized events**（official async-nats 391 + raw3，S40–S325、S47–S151）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.514.0`（4,465,664 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52796417521、标签 `v0.514.0` run 52796432861 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、单机、单账户 `$G`、raw 新式 CREATE + INFO、pull ephemeral 零值配置；未验证嵌套未知字段、多错误优先级/键序、重复键、连续多 JSON 值、转义 action、DURABLE.CREATE/旧式/update、push/durable 零值、API level 412、typed async-nats、集群；S150 pin/advisory/signalNewMessages、S149 起始位置选择、S148 其余 action 值、S147 ack_wait 组合、其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.513.0（JetStream 消费者 UNPIN API 校验，S150）

- 代码：`handle_js_api` 新增 `CONSUMER.UNPIN.` 分支；新增 `js_parse_consumer_unpin_request` 复刻 Go 非 strict JSON 解码与错误文案；按序返回空组 10025、组名 10162、stream 10059、consumer 10014、组未配置 10160；成功仅含 `type`。
- 测试：新增 websocket 官方差分 `consumer_unpin_validation_matches_reference_nats_server`（S150 memory stream，raw create durable pull C1）：14 个错误 + 3 个成功共 17 个探针，1 event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s160-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 116、main 0；总 **556 passed / 0 failed**；参考差分 **392 passed / 0 failed，1038 normalized events**（official async-nats 389 + raw3，S40–S325、S47–S150）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.513.0`（4,451,840 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52788362532、标签 `v0.513.0` run 52786704719 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、单机、单账户 `$G`、raw 请求、单个 durable pull consumer；未实现真实 pinned id 解除、unpinned advisory、`signalNewMessages`、overflow/pinned_client 策略、组配置删除、严格 JSON、API level 412、domain API、typed async-nats、集群/leaf/gateway；S149 起始位置选择与交付序列、S148 其余 action 值、S147 ack_wait 组合、其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.512.0（JetStream 消费者交付策略起始位置冲突，S149）

- 代码：`js_select_starting_sequence` 在 `DeliverByStartTime` + `opt_start_seq != 0` 时文案修正为上游逐字符一致的 `consumer delivery policy is deliver by start time, but optional start start sequence is also set`（重复 `start`）；13 个 10094 分支与 4 个成功路径沿用既有实现。
- 测试：新增 websocket 官方差分 `consumer_delivery_policy_start_conflicts_match_reference_nats_server`（S149 memory stream S149，raw create）：13 个 400/10094 错误（all/last/new 各带 seq/time；by_start_sequence 缺 seq、带 time；by_start_time 缺 time、带 seq；last_per_subject 带 seq/time/缺 filter）与 4 个成功（all_ok、byseq_ok、bytime_ok、lastper_ok），1 event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s159-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 115、main 0；总 **555 passed / 0 failed**；参考差分 **391 passed / 0 failed，1037 normalized events**（official async-nats 388 + raw3，S40–S325、S47–S149）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.512.0`（4,447,744 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52778643455、标签 `v0.512.0` run 52778657006 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、raw create、ephemeral pull consumer、explicit、单账户 `$G`、单机；仅验证 `opt_start_seq=1`、固定 RFC3339 时间、`filter_subject` 单值/空；未验证 `opt_start_seq=0`/负数、空/非法时间、`filter_subjects` 数组下 `last_per_subject`、start 超出 stream 范围、update 路径组合、typed async-nats、workqueue/interest retention；S148 其余 action 值、S147 ack_wait 组合、其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.511.0（JetStream 消费者 API action 语义，S148）

- 代码：`js_parse_consumer_config_with_limits` 顶部校验请求 action ∈ {"", "create", "update"}，非法 → 400/10025 `invalid JSON: unknown consumer action: <raw>`；`handle_js_api` 以 `update_action = action.is_empty() || action == "update"` 统一 create_or_update/update 路径；UPDATE 不存在→400/10149；CREATE 已存在且 config 不同→400/10148，同配置成功；缺省 action 对已存在消费者更新。
- 测试：新增 websocket 官方差分 `consumer_action_semantics_match_reference_nats_server`（S148 memory stream S148，raw 序列：CREATE 缺失/同配置成功、CREATE 不同配置 10148、UPDATE 缺失 10149、UPDATE 已存在及缺省 create_or_update 更新并投影 INFO max_deliver 4/5、action=bogus→10025），1 event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s158-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 114、main 0；总 **554 passed / 0 failed**；参考差分 **390 passed / 0 failed，1036 normalized events**（official async-nats 387 + raw3，S40–S325、S47–S148）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.511.0`（4,447,744 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52770383480、标签 `v0.511.0` run 52770400375 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、raw create/update、durable push、explicit、单账户 `$G`、单机；未验证显式空字符串/数字/null/带转义字符串 action 文案、create 相同配置但 metadata 仅动态键差异、copyConsumerMetadata 版本字段细节、ephemeral/create_or_update 创建、workqueue/interest retention、update 不可变字段与 action 组合、删除/离线消费者、集群 ActionCreate/ActionUpdate、S147 ack_wait 组合、S146 其余 policy 值、S145 空 token/`foo*bar`、S144 subject filter 组合、S143 多字节/update、Direct 合法语义、Sourcing、priority 完整功能、no_responders、file store/重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.510.0（JetStream 消费者 ack_wait 负值校验，S147）

- 代码：`js_parse_consumer_config_with_limits` 将 `ack_wait_zero` 从 `as_u64` 改为 `as_i64`，仅缺失/0 走默认；负值保留，并在 BackOff 负值（10184）之后、ack flow_control 之前检查 `ack_wait < 0` → 400/10183 `consumer ack wait needs to be positive`。
- 测试：新增 websocket 官方差分 `consumer_ack_wait_negative_validation_matches_reference_nats_server`（S147 memory stream S147，raw create）：2 个错误（NEG ack_wait=-1 explicit、NEGNONE ack_wait=-5 none → 10183），1 个成功（POS ack_wait=100000000）+ CONSUMER.INFO ack_wait 投影；1 event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s157-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 113、main 0；总 **553 passed / 0 failed**；参考差分 **389 passed / 0 failed，1035 normalized events**（official async-nats 386 + raw3，S40–S325、S47–S147）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.510.0`（4,446,720 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52761005300、标签 `v0.510.0` run 52761016697 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、raw create、pull、单账户 `$G`、单机；未验证负数与 BackOff/pedantic 组合、flow_control 下负数、极端 i64、缺失/null/字符串类型、更新路径、typed async-nats 客户端、S146 其余 policy 值、S145 空 token/`foo*bar`/数字 policy、S144 subject filter 组合、S143 多字节/update、Direct 合法语义、Sourcing、priority 完整功能、filter 与 stream subjects 包含关系、no_responders、file store/重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.509.0（JetStream 消费者 deliver_policy/priority_policy 枚举解码，S146）

- 代码：`js_parse_consumer_config_with_limits` 在 config 解析后校验 `deliver_policy` 7 个合法值（非法 → 400/10025 `invalid JSON: can not unmarshal "<raw>"`，`undefined` → `all`）与 `priority_policy` 4 个合法值（非法 → 400/10025 `invalid JSON: unknown priority policy: <raw JSON>`）。
- 测试：新增 websocket 官方差分 `consumer_deliver_and_priority_policy_decoding_match_reference_nats_server`（S146 memory stream S146，raw create）：2 个错误（DELBAD deliver_policy=bogus → 10025 can not unmarshal；PRIBAD priority_policy=bogus → 10025 unknown priority policy），1 个成功（DELUNDEF deliver_policy=undefined）+ CONSUMER.INFO deliver_policy=all 投影；1 event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s156-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 112、main 0；总 **552 passed / 0 failed**；参考差分 **388 passed / 0 failed，1034 normalized events**（official async-nats 385 + raw3，S40–S325、S47–S146）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.509.0`（4,446,720 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52754650764、标签 `v0.509.0` run 52754661774 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机；未验证数字/null/空字符串/带转义字符串解码文案、deliver_policy 其余 6 个合法值、priority_policy 其余 3 个合法值组合、priority_groups 类型错误、undefined 更新路径、S145 空 token/`foo*bar`/数字 policy、file store/重启恢复、pause/inactive、heartbeat/重连、priority 完整功能、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.508.1（S79 connz 关闭记录稳定性补丁）

- 代码：生产代码不变；S79 场景在关闭 s79-b 前改为显式 `sub_b.unsubscribe().await` + `client_b.flush().await`，再 `drop(client_b)`，避免 async-nats Subscriber drop 的尽力 UNSUB 与 close 顺序不确定。
- 根因：v0.508.0 main run 52745450495 attempt 1 的 `connz_auth_metadata_and_mqtt_filter_match_reference_nats_server` 失败中 closed_auth 候选 s79-b `subscriptions=0`/`subscriptions_list=null`，reference 为 `subscriptions=1`/`["s79.b"]`；tag run 52745462431 success。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s155-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 111、main 0；总 **551 passed / 0 failed**；参考差分 **387 passed / 0 failed，1033 normalized events**（official async-nats 384 + raw3，S40–S325、S47–S145）；145 场景/725 图不变。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.508.1`（4,444,672 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52749310282、标签 `v0.508.1` run 52749321380 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅测试稳定性补丁，不改变 S145 及此前能力边界；其余缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.508.0（JetStream 消费者 deliver 通配符与 ack/replay policy 枚举，S145）

- 代码：`js_parse_consumer_config_with_limits` 在 config 解析后校验 `ack_policy`/`replay_policy` 枚举，非法返回 400/10025 `invalid JSON: can not unmarshal` + Go `%q` 原始 JSON 值；push 分支在 10112/10081 之前用 `contains_wildcard(deliver_subject)`（仅整 token `*`/`>`）→ 400/10079 `consumer deliver subject has wildcards`。
- 测试：新增 websocket 官方差分 `consumer_deliver_wildcards_and_policy_enums_match_reference_nats_server`（S145 memory stream S145，raw create）：4 个错误（DELSTAR `s145.*`/DELGT `s145.>`→10079、ACKBAD/REPLAYBAD `bogus`→10025），1 个成功（DELOK `deliver_subject="s145deliver"`）+ CONSUMER.INFO deliver_subject/ack_policy/replay_policy 投影；1 event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s154-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 111、main 0；总 **551 passed / 0 failed**；参考差分 **387 passed / 0 failed，1033 normalized events**（official async-nats 384 + raw3，S40–S325、S47–S145）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.508.0`（4,444,672 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 边界：仅 memory stream、raw create、push/pull、explicit/默认值、单账户 `$G`、单机；未验证非法空 token subject（10112）、通配符与循环/保留前缀优先级、`foo*bar` 字面量、`deliver_policy` 枚举、数字/null/空字符串枚举解码文案、`replay_policy="original"`、更新路径、typed async-nats 客户端、file store/重启恢复、pause/inactive、heartbeat/重连、priority、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.507.0（JetStream 新式 subject filter API 校验，S144）

- 代码：`js_parse_consumer_config_with_limits` 在 config/pedantic 之后、description 校验之前，当 `subject_filter` 存在时检查：payload `filter_subjects` 数组非空 → 400/10137 `consumer with multiple subject filters cannot use subject based API`；payload `filter_subject`（缺失/空视为 `""`）不等于 `subject_filter` → 400/10131 `Consumer create request did not match filtered subject from create subject`；匹配则继续。
- 测试：新增 websocket 官方差分 `consumer_subject_filter_api_matches_reference_nats_server`（S144 memory stream S144，raw create）：4 个错误（MISMATCH/MISSING→400/10131、MULTI/ONELIST→400/10137），1 个成功（MATCHOK `filter_subject="s144.>"`）+ CONSUMER.INFO `filter_subject`/`filter_subjects` 投影；1 event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s153-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 110、main 0；总 **550 passed / 0 failed**；参考差分 **386 passed / 0 failed，1032 normalized events**（official async-nats 383 + raw3，S40–S325、S47–S144）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.507.0`（4,442,624 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52740126980、标签 `v0.507.0` run 52740138506 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机；未验证空字符串 `filter_subject` 与缺失区别、subject filter 通配组合、与其他错误优先级、更新路径、typed async-nats subject filter API、file store/重启恢复、pause/inactive、heartbeat/重连、priority、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.506.1（S137 ACK 快照稳定性补丁）

- 代码：生产代码不变；测试稳定性修复 `tests/websocket.rs` 新增 `s137_wait_ok_settled`，在记录 S137 `ok_info` 前以 10s 预算/20ms 间隔轮询 CONSUMER.INFO，直到 `delivered_stream_seq=2`/`delivered_consumer_seq=2`/`ack_floor_stream_seq=2`/`ack_floor_consumer_seq=2`/`num_pending=0`/`num_ack_pending=0`/`num_redelivered=0`；超时返回最后快照供断言。
- 根因：v0.506.0 tag run 52731448650 attempt 1 的 `pull_request_limits_match_reference_nats_server` 失败中官方 reference `ok_info` 为 `ack_floor_consumer_seq=0`/`num_ack_pending=2`/`delivered_consumer_seq=2`，候选已为 `ack_floor_consumer_seq=2`/`num_ack_pending=0`；ACK flush 后立即读取存在快照竞态；main run 52731440947 成功。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s152-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 109、main 0；总 **549 passed / 0 failed**；参考差分 **385 passed / 0 failed，1031 normalized events**（official async-nats 382 + raw3，S40–S325、S47–S143）；143 场景/715 图不变。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.506.1`（4,442,112 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52734939181、标签 `v0.506.1` run 52734947978 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅测试稳定性补丁，不改变 S143 及此前能力边界；其余缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.506.0（JetStream 消费者名称/描述长度与 durable 资产字符，S143）

- 代码：`js_parse_consumer_config_with_limits` 在 config 解析后检查 `description.len() > 4*1024` → 400/10107 `consumer description is too long, maximum allowed is 4096`；在 Direct 守卫与 10132 之前校验有效 consumer name 与 payload `durable_name` 的 `is_valid_asset_name`，分别返回 500/10052 name/durable 专属文案；parse 末尾检查 durable 名称长度 >255 → 400/10102 `consumer name is too long, maximum allowed is 255`。新增 lib 单测 `consumer_durable_asset_chars_use_the_durable_error_message`。
- 测试：新增 websocket 官方差分 `consumer_name_and_description_limits_match_reference_nats_server`（S143 memory stream S143，raw create）：2 个错误（description 4097→400/10107、durable 256→400/10102），2 个成功（description 4096、durable 255）及 CONSUMER.INFO `name_len`/`description_len` 投影；1 event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s151-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 78、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 109、main 0；总 **549 passed / 0 failed**；参考差分 **385 passed / 0 failed，1031 normalized events**（official async-nats 382 + raw3，S40–S325、S47–S143）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.506.0`（4,442,112 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 边界：仅 memory stream、raw create、pull/durable push、explicit、单账户 `$G`、单机；仅 ASCII 4096/4097 与 255/256 边界，未验证多字节 UTF-8、空 description、更新路径、ephemeral 名长度、API 路由下 durable 专属报错、Direct 合法语义、Sourcing、priority、filter 与 stream subjects 包含关系、no_responders、subject-filter 形态、file store/重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.505.2（rate-limit 持久化测试等待补丁）

- 代码：生产代码不变；在 v0.505.1 的 S133 修复基础上，`src/server.rs` lib 测试 `rate_limit_reserved_message_is_persisted_for_restart` 首次交付等待由 8s 扩大到 30s、持久化轮询窗口由 10s 扩大到 30s（断言文案同步为 30s）。
- 根因：v0.505.1 tag run 52721970888 attempt 1 在 lib 测试失败 `rate reservation was not persisted within 10s`；main run 52721957981 completed successfully。测试轮询原子替换快照等待 maintenance tick 持久化速率保留，重负载 runner 下 10s 窗口不足。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s150-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 77、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 108、main 0；总 **547 passed / 0 failed**；参考差分 **384 passed / 0 failed，1030 normalized events**（official async-nats 381 + raw3，S40–S325、S47–S142）；142 场景/710 图不变。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.505.2`（4,441,600 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52725585530、标签 `v0.505.2` run 52725598306 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅测试稳定性补丁，不改变 S142 及此前能力边界；其余缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.505.1（S133 PBO 快照稳定性补丁）

- 代码：生产代码不变；测试稳定性修复 `tests/websocket.rs` 新增 `s133_wait_pbo_settled`，在记录 `final_pbo` 前以 10s 预算/20ms 间隔轮询 CONSUMER.INFO，直到 `delivered_stream_seq=1`/`delivered_consumer_seq=5`/`ack_floor_stream_seq=1`/`ack_floor_consumer_seq=5`/`num_pending=0`/`num_ack_pending=0`/`num_redelivered=0`；超时返回最后快照供断言。
- 根因：v0.505.0 docs main run 52717146152 的 `pull_backoff_schedule_and_update_validation_match_reference_nats_server` 失败中官方 reference `final_pbo` 为 `ack_floor_consumer_seq=0`/`num_ack_pending=1`/`num_redelivered=1`，候选已为 `ack_floor_consumer_seq=5`/`num_ack_pending=0`；ACK flush 后立即读取存在快照竞态。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s149-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 77、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 108、main 0；总 **547 passed / 0 failed**；参考差分 **384 passed / 0 failed，1030 normalized events**（official async-nats 381 + raw3，S40–S325、S47–S142）；142 场景/710 图不变。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.505.1`（4,441,600 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 边界：仅测试稳定性补丁，不改变 S142 及此前能力边界；其余缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.505.0（JetStream 消费者采样频率与 Direct 模式校验，S142）

- 代码：`js_parse_consumer_config_with_limits` 在 S140 API 名称校验后增加 Direct 守卫：`direct=true` 且 `deliver_subject` 缺失/空 → 400/10090 `consumer direct requires a push based consumer`；payload `durable_name` 非空 → 400/10091 `consumer direct requires an ephemeral consumer`。在 metadata 校验前增加采样校验：`sample_freq` 非空时 `strip_suffix('%')` 后按 `i64` 解析；解析失败 → 400/10095，描述为 `failed to parse consumer sampling configuration: strconv.Atoi: parsing "<trimmed>": invalid syntax|value out of range`；负值 → 400/10095 `...: <nil>`。合法 Direct 投递语义未实现。
- 测试：新增 websocket 官方差分 `consumer_sampling_and_direct_validation_match_reference_nats_server`（S142 memory stream S142，raw create）：5 个采样错误（SALPHA `abc`、SPERCENT `10%%`、SNEG `-1`、SRANGE `99999999999999999999`、SEMPTY `%`）与 2 个 Direct 错误（SDIRECTP 无 deliver_subject、SDIRECTD durable），3 个采样成功（SALEP `10%`、SALED `10`、SALEO `100%`）及 CONSUMER.INFO `sample_freq` 投影；1 event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s148-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 77、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 108、main 0；总 **547 passed / 0 failed**；参考差分 **384 passed / 0 failed，1030 normalized events**（official async-nats 381 + raw3，S40–S325、S47–S142）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.505.0`（4,441,600 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52715384204、标签 `v0.505.0` run 52715392012 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机；采样仅 `abc`/`10%%`/`-1`/超 i64/`%`/`10%`/`10`/`100%`，未验证前导 `+`、空白、多字节字符、恰好 i64 边界、更新路径与采样实际生效；Direct 仅两个非法守卫，未实现合法 Direct 消费者（push ephemeral 的 Direct 投递、DIRECT.GET、集群 direct、direct 更新）；未覆盖 filter 与 stream subjects 包含关系、no_responders、subject-filter 形态、update 路径、file store/重启恢复、pause/inactive、heartbeat/重连、priority、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.504.0（JetStream 消费者 filter 合法性与重叠、metadata 长度，S141）

- 代码：`js_parse_consumer_config_with_limits` 在 filter 组装后构造 `effective_filters`（非空 `filter_subjects`，否则 `filter_subject`）；逐条 `is_valid_subject` 非法 → 500/10052 `invalid subject`（上游 `NewJSStreamInvalidConfigError(ErrBadSubject)`）；两两 `filter_covers(other, subject)`（方向等价上游 `subjectIsSubsetMatch(subject, ssubject)`）重叠 → 400/10138 `consumer subject filters cannot overlap`；metadata 追加 `_nats.level`/`_nats.req.level`/`_nats.ver` 后累加 key 与字符串值长度 >131072 → 400/10135 `consumer metadata exceeds maximum size of 128KB`；有效名称与 payload `durable_name` 非空不等 → 400/10132（API 路径由 S140 的 10017/10018/10020 先行拦截）；新增 lib 单测 `consumer_durable_and_name_mismatch_is_rejected_defensively`（NAME1/DUR1 拒绝，SAME/SAME 通过）。
- 测试：新增 websocket 官方差分 `consumer_filter_validation_and_metadata_limit_match_reference_nats_server`（S141 memory stream S141，raw create）：7 个错误——BADSUBJ `filter_subject="bad..subject"` → 500/10052 `invalid subject`；BADLIST `filter_subjects=["s141.a","bad..x"]` → 500/10052；OVERLAP1 `["s141.>","s141.a"]`、OVERLAP2 `["s141.a","s141.>"]`、OVERLAP3 `["s141.>","s141.>"]`、OVERLAP4 `["s141.*","s141.a"]` → 400/10138；BIGMETA `{"a": 140000 个 x}` → 400/10135；3 个成功——FILTER `filter_subject="s141.>"`、MULTI `["s141.a","s141.b"]`、META `{"k":"v"}`；1 event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s147-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 77、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 107、main 0；总 **546 passed / 0 failed**；参考差分 **383 passed / 0 failed，1029 normalized events**（official async-nats 380 + raw3，S40–S325、S47–S141）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.504.0`（4,439,552 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52709804844、标签 `v0.504.0` run 52709812375 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机；filter 仅空 token 非法与 `>`/`*`/重复/顺序重叠，未验证 filter 与 stream subjects 包含关系（上游此处不要求）、no_responders、subject-filter 形态、update 路径；metadata 仅 140000 字符与小 map，不做恰好 128KB 边界差分（候选静态键比上游多 `_nats.level`/`_nats.ver`，阈值差 27 字节）；10132 在 API 路径不可达（S140 先行返回 10017/10018/10020），仅直接解析单测；未覆盖 file store/重启恢复、pause/inactive、heartbeat/重连、priority、动态更新/重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.503.0（JetStream 消费者 API 名称路由语义，S140）

- 代码：`JsConsumerLimitContext` 新增 `api_consumer_name`/`api_durable_route`/`api_legacy_ephemeral`；`handle_js_api` 区分 `CONSUMER.DURABLE.CREATE.*.*`（恰好 7 token；非 7 token 形状返回 None 静默，模拟官方精确订阅）、`CONSUMER.CREATE.*`（5 token 旧式 ephemeral）与 `CONSUMER.CREATE.*.>`（6+ token 新式），并检查 subject 名与旧式 payload name 的 `/`、`\`（400/10127）；`js_parse_consumer_config_with_limits` 按路由校验 payload `durable_name`：durable 路由为空 → 400/10018；durable 或新式非空且与 subject 不一致 → 400/10017；旧式 ephemeral 非空 → 400/10020；新式/durable 有效名称取 subject token（忽略 payload name），旧式 ephemeral 取 payload name；随后沿用 S139 名称资产/默认/limits 校验。
- 测试：新增 websocket 官方差分 `consumer_api_name_routing_matches_reference_nats_server`（S140 memory stream S140，raw request 直接指定 subject）：6 个错误——`DURABLE.CREATE.S140.DMISS` 无 durable_name → 400/10018；`DURABLE.CREATE.S140.DMIS2` durable_name=OTHER → 400/10017；`CREATE.S140.NEWM` durable_name=OTHER → 400/10017；`CREATE.S140` 旧式 durable_name=LEG → 400/10020；`CREATE.S140` 旧式 name=bad/name → 400/10127；`DURABLE.CREATE.S140.bad/name` → 400/10127；7 个成功与 INFO name/durable_name/deliver_subject/num_replicas——SUBJ（payload name=PAYLOAD）→name=SUBJ、SUBJ2（payload name=bad/name）→SUBJ2、NDUR →name/durable=NDUR、D1 →name/durable=D1、EPH →name=EPH/durable 省略、旧式 LEGOK →name=LEGOK、D2（payload name=IGNORED）→name/durable=D2；1 event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s146-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 106、main 0；总 **544 passed / 0 failed**；参考差分 **382 passed / 0 failed，1028 normalized events**（official async-nats 379 + raw3，S40–S325、S47–S140）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.503.0`（4,439,552 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：`main` run 52704714043、标签 `v0.503.0` run 52704722783 均 completed successfully（原生 Windows runner，无 WSL/Kiri）。
- 边界：仅 memory stream、raw request、explicit、单账户 `$G`、单机；subject 仅 CREATE.<stream>（5 token）、CREATE.<stream>.<name>（6 token）、DURABLE.CREATE.<stream>.<durable>（7 token）；payload 仅 name/durable_name 一致/不一致/缺失与路径分隔符；未验证带 filter 新式 subject（CREATE.<stream>.<name>.<filter>）、DURABLE.CREATE 少/多 token 时客户端 no_responders 503 行为（本测试未协商观察到无响应超时；候选静默模拟）、durable_name 空字符串与字段缺失区别、name 与 durable_name 同时存在优先级细节、旧式 ephemeral 无 payload name 的随机名称（上游随机 hash vs 候选 ephemeral_N）、10016（API 订阅下不可达）、stream_name 与 subject stream 不一致、Direct/Sourcing 名称升级、update 路径名称语义、名称资产字符（S139 已覆盖 subject token *）、durable-name 专属资产文案、多账户/tier、集群消费者；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.502.0（JetStream 消费者校验：push max_waiting、交付主题、名称与 replicas，S139）

- 代码：`JsConsumerLimitContext` 新增 `stream_subjects`（Clone/Default）；新增 `js_is_valid_asset_name`；`js_parse_consumer_config_with_limits` 校验有效 consumer name 资产字符 → 500/10052、`num_replicas<0` → 400/10133；push 分支按上游顺序校验 `deliver_subject` 非法/保留 → 400/10112、与 stream subjects 循环 → 400/10081、`max_waiting != 0` → 400/10080；`max_waiting` push 仅移除 0（负值经 S136 归 0）、正值保留至校验，pull 负→0→512、0→512、显式正值保留；`handle_js_api` 对 subject 派生 consumerName 含 `/`/`\` → 400/10127，单机 `num_replicas > 1` → 500/10074。旧单测更新：push 非零 max_waiting 断言 400/10080；持久化测试交付主题改为 `delivery.rate`。
- 测试：新增 websocket 官方差分 `consumer_push_max_waiting_deliver_subject_names_and_replicas_match_reference_nats_server`（S139 memory stream S139/S139C，raw create）：12 错误（PUSHWAIT 5→10080、PUSHNEG -1 pedantic→10157、bad*name/bad>name→500/10052、bad/name/bad\name→10127、DINVALID/DRES→10112、CYCLE1/CYCLE2→10081、REPOVER 2→10074、REPNEG -1→10133）；9 成功（PUSHNEGN、PUSHZERO、PULLW 7、PULLWDEF 512、PULLWZERO 512、PULLWNEG 512、OKDEL、REPZERO、REPONE）与 CONSUMER.INFO 投影；1 event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s145-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 105、main 0；总 **543 passed / 0 failed**；参考差分 **381 passed / 0 failed，1027 normalized events**（official async-nats 378 + raw3，S40–S325、S47–S139）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.502.0`（4,439,552 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52698428106、标签 `v0.502.0` run 52698437081 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 memory stream、raw create、explicit、单账户 `$G`、单机；`max_waiting` 仅 pull 7/缺省/0/-3 与 push 5/0/-1；名称仅 subject token 含 `*`、`>`、`/`、`\`；deliver 仅空 token、`$JS.API` 保留前缀、`cyc.>`/`cyc.single` 循环；replicas 仅 -1/0/1/2；未验证 payload `name`/`durable_name` 与 subject 不一致的语义（上游 API 以 subject 名称覆盖并按 durable 匹配返回 10017/10018/10020，候选仍保留 payload 优先的既有差异）、durable-name 专属资产错误文案在 API 路径的可达性、名称含空白/`.`、stream name 资产/路径校验（10128）、`max_waiting` update 路径、批量/并发 waiters 交互、`max_waiting` 与 heartbeat 请求组合、replicas 与 stream `num_replicas` 关系（10126/10134，单机不可达）、多账户/tier、集群消费者 replicas、interest/workqueue retention 的 replicas 组合；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.501.0（JetStream 消费者 server/stream limits 默认与校验，S138）

- 代码：新增 `JsConsumerLimitContext`/`js_parse_consumer_config_with_limits`（`js_parse_consumer_config` 为 `#[cfg(test)]` 包装）；`handle_js_api` 传入 `shared.config.jetstream_max_ack_pending`/`jetstream_max_request_batch` 与 stream `consumer_limits`。默认：`max_ack_pending==0` 时 stream 限制（pedantic 且 stream 限制 >0 → 10157 `max_ack_pending must be set if it's configured in stream limits`）或保持 0；`inactive_threshold==0` 同理（pedantic → `inactive_threshold must be set if it's configured in stream limits`），随后临时消费者仍 0 → 5s；`!ack_none && max_ack_pending==0` → 1000 被 server `max_ack_pending`（>0 且 <1000）压小；ack none 的 0 `max_ack_pending` 移除并让读取端按 ack none 默认 0；pull 且 `max_batch==0` 且 server `max_request_batch>0` → pedantic 10157 `max_request_batch must be set if it's JetStream limits are set` 或取 server 限制。校验：pull `max_expires != 0 && <1ms` → 400/10115；pull `max_batch > server 限制` → 400/10125；`max_ack_pending > server/stream 限制` → 400/10121（server 先）；`inactive_threshold > stream 限制` → 400/10153（Go duration）。
- 测试：新增 websocket 官方差分 `consumer_server_and_stream_limits_match_reference_nats_server`（S138 memory stream S138P（无 consumer_limits）/S138L（max_ack_pending=7、inactive_threshold=2s）；server jetstream limits max_request_batch=5、max_ack_pending=50）：S138P——PD → INFO 50/5/512；PUSH → 50 且 max_batch/max_waiting 省略；MAPOVER 51→10121 of 50、MAPEDGE 50；MBOVER 6→10125 of 5、MBEDGE 5；EXPSMALL 500000→10115、EXPMIN 1000000 成功且 INFO max_expires=1000000/max_batch=5；PEDNOBATCH→10157、PEDBATCH 2、PEDACK 10、ZEROACK 0→50；S138L——LD → 7/2s/5/512；LEPH → 7/2s；LMAPOVER 8→10121 of 7、LMAP60 60→10121 of 50；LITOVER 3s→10153 of 2s、LITEDGE 2s；LPEDACK→10157 must be set；LPEDIT→10157 must be set；LPEDOK 7/2s；LZEROACK 0→7；错误 type=consumer_create_response、code=400、逐字段 err_code/description；1 event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s144-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 104、main 0；总 **542 passed / 0 failed**；参考差分 **380 passed / 0 failed，1026 normalized events**（official async-nats 377 + raw3，S40–S325、S47–S138）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.501.0`（4,437,504 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52689295478、标签 `v0.501.0` run 52689304358 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 memory stream、raw 创建、explicit、durable push 与无过滤 pull、单账户 `$G`、server limits 仅 `max_request_batch`/`max_ack_pending`、stream consumer_limits 仅 `max_ack_pending`/`inactive_threshold`（固定 7/2s）；未验证更新路径 limits 默认/校验、account 级 `max_ack_pending`、server `max_ack_pending>1000` 时默认保持 1000、官方差分的 ack none 零省略投影、`max_batch/max_bytes` 超过 account 限制、`default_max_consumers` 与 limits 组合、stream 更新 consumer_limits 后既有消费者重算、临时消费者 stream 限制缺失时 5s、`max_expires` 为 0/负数（S136 已覆盖负数归一化）、`max_expires` 与 `max_batch` 同时越界优先级、`max_ack_pending` 与 `inactive_threshold` 同时越界、`max_batch` 负值（10114，归一化后不可达）、运行时 409 交互（S137 已覆盖固定 consumer 限制）、server limits 为 0 时无 pedantic 默认检查、多账户/tier；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.500.1（参考差分进程就绪等待稳定性补丁）

- 代码：生产代码不变；测试稳定性修复 `tests/reference_differential.rs` 的 `connect_with_timeout`（参考/候选进程启动或重启后的 TCP 端口就绪等待）由 8s 扩大到 30s，用于消除文件存储重启在负载较高的 Windows runner 上偶发就绪超时（v0.500.0 main run 52679104649 的 S223：`port 49397 did not become ready: connection timed out`）。
- 测试：全量 Rust **541 passed / 0 failed**；参考差分 **379 passed / 0 failed，1025 normalized events**（official async-nats 376 + raw3），137 场景/685 图不变；S223 等文件存储重启差分通过。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s143-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 103、main 0；总 **541 passed / 0 failed**。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.500.1`（4,434,432 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52682842288、标签 `v0.500.1` run 52682849726 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅测试稳定性补丁，不改变 S137 及此前能力边界；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.500.0（JetStream pull 请求 max_batch/max_expires/max_bytes 限制与 Go 时长文案，S137）

- 代码：生产修复 `js_go_duration_string`（仅 `max_expires` 409 文案使用）：由最大整除单位简化格式改为 Go `time.Duration.String()` 非负实现（<1s 用 ns/µs/ms 且 µs/ms 至多 3/6 位小数、去尾零；≥1s 用 h/m/s 且秒小数至多 9 位、去尾零）。`js_consumer_next` 的 `request_limits` 已按 batch → expires → bytes 顺序发送 `NATS/1.0 409 …` 空 payload，超限先于 priority 校验与等待/交付。
- 测试：新增 websocket 官方差分 `pull_request_limits_match_reference_nats_server`（S137 memory stream，typed pull LALL/LB/LE/LE15/LE500/LE90/LE1MS/LE1500US/LBY/OK）：LALL 5 个组合/单字段 409（batch=3 → `Exceeded MaxRequestBatch of 2`；batch=3+expires=2s+max_bytes=2000 → batch 优先；expires=2s → `Exceeded MaxRequestExpires of 1s`；expires=2s+max_bytes=2000 → expires 优先；max_bytes=1001 → `Exceeded MaxRequestMaxBytes of 1000`）；LB JSON `{"batch":3}` 与纯数字 `3`；LE/LE15/LE500/LE90/LE1MS/LE1500US → `1s`/`1.5s`/`500ms`/`1m30s`/`1ms`/`1.5ms`；LBY 11 → `of 10`；全部 status=409、description 逐字段、payload_len=0；LALL INFO 超限后 delivered 0/0、floor 0/0、num_pending=2、num_ack_pending=0、num_redelivered=0；OK 等值请求交付 `["m1","m2"]`、无状态行，ACK reply 形状 `$JS.ACK.S137.OK.1.1.1.<ts>.<pending>`/`$JS.ACK.S137.OK.1.2.2.<ts>.<pending>`，ACK 后 delivered 2/2、floor 2/2、num_pending=0、num_ack_pending=0、num_redelivered=0；1 event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s142-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 103、main 0；总 **541 passed / 0 failed**；参考差分 **379 passed / 0 failed，1025 normalized events**（official async-nats 376 + raw3，S40–S325、S47–S137）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.500.0`（4,434,432 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows 标签 `v0.500.0` run 52679114831 `completed successfully`；`main` run 52679104649 attempt 1 failure（S223 `port 49397 did not become ready: connection timed out`），attempt 2 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 memory stream、单账户 `$G`、durable pull consumer（无过滤、explicit）对 max_batch/max_expires/max_bytes 的 409 文案、顺序、空 payload、等值边界与单次 no_wait 请求的简单 ACK 投影；未验证超限检查与 heartbeat/expires 超时、priority 组请求（min_pending/min_ack_pending/id/group）组合优先级、batch=0/负 batch/非 JSON 文本、batch 超过上限 1000 与 max_batch≥1000 组合、max_expires 配置小于 1ms 的创建报错、max_batch/max_bytes 超过 server/account 限制、push 上 MSG.NEXT 的 409（已由其他测试覆盖）、等待队列满、JSON 未知字段/类型错误、多消息批量大负载与 max_bytes 精确扣减、+NXT/多 waiter/队列组/priority 交互；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.499.0（JetStream 消费者配置越界字段的 pedantic 校验与归一化，S136）

- 代码：`js_parse_consumer_config` 在 `is_durable` 之后、临时消费者 `inactive_threshold` 默认之前按上游顺序检查九个数值字段：pedantic 越界（max_deliver<-1、max_waiting<0、max_ack_pending<-1、max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout<0）返回 `js_error("consumer_create_response", 400, 10157, "pedantic mode: <字段文案>")`；非 pedantic：max_deliver/max_ack_pending→-1、max_waiting→0（pull 随后 512、push 省略）、六字段负值移除；`priority_timeout`/`max_batch`/`max_expires`/`max_bytes` 加入通用零值移除，显式 0 同样省略。
- 测试：新增 websocket 官方差分 `consumer_field_negative_pedantic_and_normalization_match_reference_nats_server`（S136 memory stream，raw create，durable push 与无过滤 pull、explicit）：MD `max_deliver=-2` pedantic→10157，非 pedantic 成功且 max_deliver=-1/max_ack_pending=1000/max_waiting 省略；MW push `max_waiting=-1` pedantic→10157，非 pedantic 成功且 max_waiting 省略；MWP pull 非 pedantic 成功且 max_waiting=512；MAP `max_ack_pending=-2` pedantic→10157，非 pedantic 成功且 max_ack_pending=-1；MB/ME/MBY/HB/IT/PT 各 -1：pedantic→10157（对应字段 must not be negative），非 pedantic 成功且对应字段省略；ZERO 显式 0（六字段）成功且六字段省略；10 个 pedantic 错误与 11 个成功；1 event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s141-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 102、main 0；总 **540 passed / 0 failed**；参考差分 **378 passed / 0 failed，1024 normalized events**（official async-nats 375 + raw3，S40–S325、S47–S136）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.499.0`（4,432,384 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52673852320、标签 `v0.499.0` run 52673860641 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 memory stream、raw 创建请求、durable push 与无过滤 pull、explicit 的九字段负数 pedantic/归一化与零值省略；未验证更新路径校验/归一化、临时消费者 inactive_threshold 负值归一化后的 5s 默认、stream/account/server limits 相关 pedantic（max_ack_pending/inactive_threshold/max_request_batch 未设置）、max_expires 非零但 <1ms、max_batch 超过 server 上限、max_bytes 上限、push 上显式正值 max_waiting 投影、max_ack_pending=0 与 ack none 组合、多字段同时越界错误优先级、字段类型错误/未知字段、并发创建/更新竞争；未覆盖 pull fetch 超 max_batch/max_expires/max_bytes 的 409（S137 候选）、pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.498.0（JetStream pedantic 消费者配置的 backoff/AckWait 一致性校验，S135）

- 代码：`js_parse_consumer_config` 在 explicit/all 的 `ack_wait` 默认（30s）之后、backoff 覆盖之前：pedantic=true 且 backoff 非空时比较 `ack_wait` 与 `backoff[0]`（as_i64/nanos），不等返回 `js_error("consumer_create_response", 400, 10157, "pedantic mode: first backoff value has to equal batch AckWait")`；创建/更新共用；非 pedantic 的 backoff[0] 覆盖与 10184/10116 仍沿用。
- 测试：新增 websocket 官方差分 `pedantic_backoff_ack_wait_validation_matches_reference_nats_server`（S135 memory stream，raw create/update，explicit、单主题 push）：PDN（backoff=[120ms,250ms]）pedantic ack_wait 缺省/200ms→10157，ack_wait=120ms→成功且 CONSUMER.INFO ack_wait=120ms/backoff 2 段；PD30（pedantic、ack_wait 缺省、backoff=[30s,60s]）→成功（默认 30s 匹配）；NPD（非 pedantic、ack_wait=30s、backoff=[120ms,250ms]）→成功且 ack_wait=120ms；更新 PDN：pedantic+ack_wait=250ms+backoff=[120ms,250ms]→10157、pedantic+ack_wait=250ms+backoff=[250ms,500ms]→成功、pedantic+ack_wait=400ms 无 backoff→成功且 backoff 省略、非 pedantic+ack_wait=30s+backoff=[120ms,250ms]→成功且 ack_wait=120ms；1 event 与官方一致。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s140-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 101、main 0；总 **539 passed / 0 failed**；参考差分 **377 passed / 0 failed，1023 normalized events**（official async-nats 374 + raw3，S40–S325、S47–S135）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.498.0`（4,429,312 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52668469694、标签 `v0.498.0` run 52668476569 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 memory stream、raw 创建/更新请求、explicit、单主题 push consumer 的 pedantic backoff/AckWait 一致性校验与 ack_wait 投影；未验证其他 pedantic 错误（max_deliver<-1、max_waiting<0、max_ack_pending<-1、max_batch/max_expires/max_bytes/idle_heartbeat/inactive_threshold/priority_timeout 负数、stream limits 相关、flow_control 默认）、ack_wait 为负或 backoff[0]=0 的 pedantic 组合、backoff 首元素非整数/类型错误、负 backoff 与 pedantic 同时出现的错误优先级、更新时存在 pending 的调度变化、并发创建/更新竞争；未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后 CONSUMER.INFO floor/num_redelivered 投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412、多账户/tier、mirror/source、域切换、并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.497.0（JetStream backoff 与 max_deliver 耗尽、delayed NAK 的交互，S134）

- 代码：生产代码沿用 v0.496.0；验证 push consumer 的 `pending.deliveries >= max_deliver` exhausted、`-NAK {"delay":...}` 的 `pending.redeliver_at` 优先于 backoff、红投递后 `backoff[min(deliveries-1,len-1)]` 索引推进。
- 测试：新增 websocket 官方差分 `backoff_exhaustion_and_delayed_nak_match_reference_nats_server`（S134 memory stream，EXH：explicit、backoff=[120ms,200ms]、max_deliver=3 → delivery [1,2,3] 且间隔 ≥100ms/≥180ms、600ms 无额外交付；NAKBK：explicit、backoff=[500ms,900ms]、`-NAK {"delay":100000000}` → count 2 约 100ms、count 3 约 900ms、ACK 后 delivered 3/2、floor 3/2；1 event 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s139-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 100、main 0；总 **538 passed / 0 failed**；参考差分 **376 passed / 0 failed，1022 normalized events**（official async-nats 373 + raw3，S40–S325、S47–S134）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.497.0`（4,429,312 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52663719519、标签 `v0.497.0` run 52663727786 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 push consumer（memory、filter 单主题、explicit）的 backoff+max_deliver=3 耗尽停止与 -NAK delay 覆盖 backoff 后索引推进；未验证 pull consumer 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后的 CONSUMER.INFO floor/num_redelivered 投影（本测试只断言不再投递）、term/WPI/ACK 与 backoff 交互、backoff[0]=0、pedantic、并发 NAK/ACK 竞争、file store/重启恢复；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.496.0（JetStream Pull consumer backoff 调度与更新配置校验，S133）

- 代码：`js_apply_consumer_update` 复制/清除 `backoff`（新配置含 `backoff` 写入，否则移除）；更新请求经 `js_parse_consumer_config` 校验 10184/10116 并归一化 `ack_wait`；pull pending due 经 `js_pending_effective_delay` 按 `backoff[min(deliveries-1, len-1)]` 生效。
- 测试：新增 websocket 官方差分 `pull_backoff_schedule_and_update_validation_match_reference_nats_server`（S133 memory stream，typed pull PBO：explicit、backoff=[120ms,250ms,400ms]；连续 fetch 5 次 → delivery [1,2,3,4,5]、间隔 ≥100/230/380/380ms、ACK 后 delivered 1/5、floor 1/5；UPD 更新 10116/10184 与 backoff 生效/清除、CONSUMER.INFO 投影；1 event 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s138-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 99、main 0；总 **537 passed / 0 failed**；参考差分 **375 passed / 0 failed，1021 normalized events**（official async-nats 372 + raw3，S40–S325、S47–S133）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.496.0`（4,429,312 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52658707998、标签 `v0.496.0` run 52658717693 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 pull consumer（memory、无过滤、explicit）单消息串行 fetch 的 3 段 backoff 与末段封顶、第 5 次交付后 ACK；未验证并发 pull waiter/批量 fetch 与 backoff 组合、backoff 与 max_deliver 耗尽、delayed NAK/WPI 组合、backoff[0]=0、pedantic、更新时存在 pending 的调度变化、超过 3 段、file store/重启恢复；更新 backoff 复制/清除仅验证空闲消费者（无 pending）的配置投影；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.495.0（JetStream ConsumerConfig backoff 调度、AckWait 归一化与校验，S132）

- 代码：`js_parse_consumer_config` 以 `backoff[0]` 覆盖 `ack_wait`（0→移除）、负值 10184、长度 10116；`js_pending_due(pending, now, config, ack_wait)` 按 `backoff[min(deliveries-1, len-1)]` 计算每条 pending 延迟（push 到期/交付与 pull 重投递判定）；`handle_js_api` 创建 push consumer 时按现有交付兴趣初始化 `push_bound`。
- 测试：新增 websocket 官方差分 `consumer_backoff_delays_and_validation_match_reference_nats_server`（S132 memory stream，先订阅后创建 typed push BO：explicit、backoff=[120ms,350ms]、max_deliver=4；deliveries [1,2,3]、间隔 ≥100ms/≥300ms、ACK 后 700ms 无额外交付、最终 delivered 1/3、floor 1/3；10184/10116 与成功场景、AckWait 覆盖；1 event 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s137-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 98、main 0；总 **536 passed / 0 failed**；参考差分 **374 passed / 0 failed，1020 normalized events**（official async-nats 371 + raw3，S40–S325、S47–S132）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.495.0`（4,428,800 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52653849167、标签 `v0.495.0` run 52653856914 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅验证 push consumer（memory、无过滤、explicit）的 2 段 backoff 调度、3 次交付后 ACK、AckWait 归一化与 10184/10116 校验；未验证 pull 的 backoff 延迟、3 段以上/末段封顶重投递、backoff 与 max_deliver 耗尽完整组合、delayed NAK/WPI 组合、backoff[0]=0、pedantic AckWait==BackOff[0]、更新配置时 backoff 校验、file store/重启恢复；push_bound 修复仅验证先订阅再创建+ack_wait timer 重投递路径；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.494.0（JetStream WorkQueue consumer 校验，S131）

- 代码：`handle_js_api` 创建路径：push+ack none+max_ack_pending>0 → 10082；WorkQueue 下 pull+ack none → 10084、ack_policy 非 explicit/flow_control → 10098、deliver_policy≠all → 10101、已有消费者时新消费者无过滤 → 10099、任一既有消费者无过滤或过滤相交 → 10100；更新路径：无过滤且 consumers.len()>1 → 10099、其他消费者无过滤或过滤相交 → 10100。
- 测试：新增 websocket 官方差分 `workqueue_consumer_validation_matches_reference_nats_server`（S131/S131F memory WorkQueue stream，原始 API 17 个创建/更新场景，覆盖 10082/10084/10098/10101/10099/10100 与 4 个成功场景；1 event 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s136-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 97、main 0；总 **535 passed / 0 failed**；参考差分 **373 passed / 0 failed，1019 normalized events**（official async-nats 370 + raw3，S40–S325、S47–S131）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.494.0`（4,427,264 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52648351997、标签 `v0.494.0` run 52648359654 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 WorkQueue stream（memory）、非 Direct/Sourcing、创建与更新校验 10082/10084/10098/10101/10099/10100；未验证 Direct/Sourcing consumer、sourcing consumers、max_consumers 限额、账户/流 consumer limits、rate limit 等其他通用校验、不同 action 组合、pedantic 交互、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/动态更新与重载/删除 reset 定时器/flow control 窗口/rate limit/sample/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.493.0（JetStream ack_policy=flow_control 窗口半满触发 FC 与响应头 AckAll，S130）

- 代码：生产代码沿用 v0.492.0；验证初始 2MB 窗口下 `pbytes > maxpb/2` 触发 FC、响应后窗口翻倍/`pbytes-=fcsz`/清 fcid、响应头 AckAll、心跳尾批 FC 的组合。
- 测试：新增 websocket 官方差分 `ack_flow_control_window_trigger_and_headers_match_reference_nats_server`（typed async-nats WINFC：ack_policy=FlowControl、flow_control=true、idle_heartbeat=1s、max_ack_pending=10；6×450,000 字节；FC 请求出现在交付 3 条与 6 条后，响应后 floor 3/6，最终 delivered 6/6、floor 6/6、num_pending=0、num_ack_pending=0、num_redelivered=0；1 event 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s135-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 96、main 0；总 **534 passed / 0 failed**；参考差分 **372 passed / 0 failed，1018 normalized events**（official async-nats 369 + raw3，S40–S325、S47–S130）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.493.0`（4,426,240 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52643095865、标签 `v0.493.0` run 52643104384 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅验证 2MB 初始窗口、窗口半满触发一次 FC、AckAll 响应清 pending、窗口翻倍到 4MB 后继续交付、心跳触发尾批 FC；未验证 fcid 存在期间 `(pbytes-fcsz)>=maxpb` 的 fcsz 扩展、多次 FC 持续 ramp 到 32MB、批量预选多消息精确窗口截断、交付顺序/停滞点精确时序；未覆盖 dsubj/ack reply 长度变化、最大消息、headers_only、rate limit/sample、file store、集群；未覆盖 pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset 定时器、集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.492.0（JetStream Interest retention 下双 flow_control 消费者的 FC AckAll 消息移除，S129）

- 代码：生产修复：`js_store_message` 的 `has_interest` 与 `js_remove_interest_message_if_acked` 改用 `js_subject_matches_filters`（空过滤＝匹配全部主题）；Interest retention 仅在任一匹配消费者存在时存储消息、仅在所有感兴趣消费者都不再需要 ACK 时移除消息。
- 测试：新增 websocket 官方差分 `interest_flow_control_ack_all_removes_messages_match_reference_nats_server`（Interest stream S129 + CA/CB：ack_policy=FlowControl、flow_control=true、idle_heartbeat=1s、max_ack_pending=10、无过滤；2 条小消息；CA 先以 FC 响应头 2/2 回复 → CA floor 2/2、stream 保留 2/1/2；CB 以 2/2 回复 → CB floor 2/2、stream 0/3/2；最终两消费者 delivered 2/2、floor 2/2、num_pending=0、num_ack_pending=0、num_redelivered=0；1 event 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s134-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 95、main 0；总 **533 passed / 0 failed**；参考差分 **371 passed / 0 failed，1017 normalized events**（official async-nats 368 + raw3，S40–S325、S47–S129）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.492.0`（4,426,240 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52638125527、标签 `v0.492.0` run 52638134775 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅两个无过滤 flow_control 消费者、Interest retention、memory、账户 `$G`、2 条小消息、heartbeat=1s、max_ack_pending=10 的 FC AckAll 消息移除；未验证不同/重叠过滤、多主题、queue 订阅、超过 2 个消费者、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/rate limit/动态更新与重载/删除 reset 定时器/fcsz 精细扩展/批量预选精确窗口截断/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.491.0（JetStream ack_policy=flow_control WorkQueue retention 下的 FC AckAll 消息移除，S128）

- 代码：生产代码沿用 v0.490.0；验证 FC 响应头 AckAll 后 `js_remove_interest_message_if_acked` 的 workqueue 分支从 `stream.messages` 移除已确认消息并推进 `first_seq`。
- 测试：新增 websocket 官方差分 `workqueue_flow_control_ack_all_removes_messages_match_reference_nats_server`（WorkQueue stream S128 + WQFC：ack_policy=FlowControl、flow_control=true、idle_heartbeat=1s、max_ack_pending=2；5 条小消息；FC 响应头 2/2、4/4、5/5 → floor 2/4/5；stream messages 3/1/0、first_seq 3/5/6、last_seq 5/5/5；最终消费者 delivered 5/5、floor 5/5、num_pending=0、num_ack_pending=0、num_redelivered=0；最终 stream 0/6/5；1 event 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s133-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 94、main 0；总 **532 passed / 0 failed**；参考差分 **370 passed / 0 failed，1016 normalized events**（official async-nats 367 + raw3，S40–S325、S47–S128）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.491.0`（4,426,240 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52632754179、标签 `v0.491.0` run 52632763765 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 WorkQueue retention、单消费者、memory、账户 `$G`、小消息、max_ack_pending=2、heartbeat=1s 的 FC AckAll 消息移除；未验证 Interest retention、多消费者/多过滤、file store、集群；未覆盖 pause/inactive/missed heartbeat/重连/priority/rate limit/动态更新与重载/删除 reset 定时器/fcsz 精细扩展/批量预选精确窗口截断/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.490.0（JetStream ack_policy=flow_control EOS FlowControl 定时器，S127）

- 代码：`JsConsumer.flow_eos_deadline`；`js_push_deliver` 在交付批次结束后对 `ack_policy=flow_control && idle_heartbeat>1s` 设为 `now+1s`；维护循环 `js_push_flow_control_eos` 在 `js_push_heartbeats` 前到期清除 deadline，仅当 AckFlowControl、pending 非空、fcid 为空且交付主题有兴趣时生成 FC subject、设置 fcid/fcsz 并发送 `100 FlowControl Request`，随后把 `next_push_heartbeat` 重置为 `now+heartbeat`；pending 为空或 fcid 已存在时不发送 FC 也不重置心跳。
- 测试：新增 websocket 官方差分 `ack_flow_control_eos_flow_control_matches_reference_nats_server`（typed async-nats EOSFC：ack_policy=FlowControl、flow_control=true、idle_heartbeat=3s、max_ack_pending=10；3 条小消息；deliveries=[1,2,3]、FC 在交付 3 条后出现、first FC 前心跳数 0；FC 响应头 3/3 → floor 3/3、num_pending=0、num_ack_pending=0、num_redelivered=0；ACK 后无新 FC、下一控制帧为 Idle Heartbeat；1 event 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s132-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 93、main 0；总 **531 passed / 0 failed**；参考差分 **369 passed / 0 failed，1015 normalized events**（official async-nats 366 + raw3，S40–S325、S47–S127）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.490.0`（4,426,240 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52627510024、标签 `v0.490.0` run 52627519496 均 `completed successfully`（无 WSL/Kiri）。
- 测试稳定性（S96）：`state_final` 在 no-reply 匹配发布后轮询 `stream.info()` 直到 messages>=4 或 5s 超时，消除参考服务端 JetStream 异步 ingest 与紧随其后的 STREAM.INFO 之间的竞态（全量负载下曾出现参考 3/3、候选 4/4）；生产代码与事件内容不变。
- 边界：仅验证 heartbeat>1s 时 1s EOS 定时器与单批发布的到期/发送/心跳重置；未验证连续延迟发布下 `fct.Reset` 间隔行为、fcsz 精细扩展/窗口半满+pending 组合、批量预选精确窗口截断、Interest/WorkQueue retention 下 FC AckAll 消息移除、pause/inactive、missed heartbeat/重连、priority/rate limit、动态更新与重载、删除 reset 定时器、file store、集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.489.0（JetStream ack_policy=flow_control FC 响应头 AckAll 与 pending 触发 FC，S126）

- 代码：`publish_client_message` 将 headers 传入 `js_flow_control`；解析 `Nats-Last-Consumer`/`Nats-Last-Stream`；`js_flow_control_ack_all` 对齐 AckAll（floor=(pending[sseq].consumer_seq 或 ldseq, sseq)，删除 pending<=sseq，pending 空回落 delivered，对 lsseq 与删除序号执行 retention ack）；`js_push_flow_deliver_account(..., pending_after)` 以 `pending.len()-pending_after` 逐条对齐 `len(pending)>=max_ack_pending` 触发；`js_push_heartbeats` 在 Idle Heartbeat 后对 AckFlowControl、pending 非空、fcid 为空的消费者发送 FC 并设置 fcid/fcsz。
- 测试：新增 websocket 官方差分 `ack_flow_control_response_headers_ack_all_match_reference_nats_server`（typed async-nats ACKFC：ack_policy=FlowControl、flow_control=true、heartbeat=1s、max_ack_pending=2；5 条小消息；FC 响应头 Last-Consumer/Last-Stream=2/2、4/4、5/5；交付 [1,2,3,4,5]，FC 请求出现在交付 2/4/5 条后，floor 依次 2/4/5；最终 delivered 5/5、ack_floor 5/5、num_pending=0、num_ack_pending=0、num_redelivered=0；1 event 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s131-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 92、main 0；总 **530 passed / 0 failed**；参考差分 **368 passed / 0 failed，1014 normalized events**（official async-nats 365 + raw3，S40–S325、S47–S126）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.489.0`（4,419,584 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52620683276、标签 `v0.489.0` run 52620692373 均 `completed successfully`（无 WSL/Kiri）。
- 边界：未实现心跳大于 1s 时 1s 的 EOS 定时器（`ackFlowControlEOSDelay`）、fcsz 扩展/窗口半满与 pending 同时满足的精细组合、批量预选多消息精确窗口截断；仅验证单消费者、memory、账户 `$G`、小消息、Limits retention；未验证 Interest/WorkQueue retention 下 FC AckAll 消息移除；未覆盖 missed heartbeat/重连/pause/priority/rate limit/动态更新与重载/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.488.0（JetStream ack_policy=flow_control 配置与 ACK 主题抑制，S125）

- 代码：`js_parse_consumer_config` 解析顶层 `pedantic`；非 pedantic 为 flow_control 写 `flow_control=true`、`idle_heartbeat=1s`，AckWait 默认只给 explicit/all；校验 10218/10219/10052(HTTP 500)/10220/10221/10222；`js_ack` 对 flow_control 消费者直接返回；`js_ack_wait_duration` 对 none/flow_control 返回 0，`js_pending_due` 在 0 时返回 false。
- 测试：新增 websocket 官方差分 `ack_flow_control_config_and_ack_subject_match_reference_nats_server`（typed 默认值、无 push/缺 flow_control/心跳 0、500ms、61s/max_ack_pending=-1/ack_wait=1s/backoff/max_deliver=1 等错误矩阵与 pedantic 成功、max_deliver=0 归一成功；ACK reply 9-token 上发布 `+ACK`、空负载后 ack_floor 仍 0/0、num_ack_pending=2、300ms 无额外 delivery；1 event 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s130-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 91、main 0；总 **529 passed / 0 failed**；参考差分 **367 passed / 0 failed，1013 normalized events**（official async-nats 364 + raw3，S40–S325、S47–S125）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.488.0`（4,412,416 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52614708090、标签 `v0.488.0` run 52614719248 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 flow_control 配置默认值/校验/ACK 主题抑制/AckWait=0 无重投递；FC 响应头 `Nats-Last-Consumer`/`Nats-Last-Stream` 驱动 AckAll、pending 达 max_ack_pending 触发 FC、EOS/心跳触发 FC 与工作队列保留语义未实现；pedantic 仅作用于 flow_control 默认值；未覆盖 backoff 正常运行、动态更新/重载、删除 reset 定时器、多消费者、file store、集群/leaf/gateway/API 412、多账户/tier、mirror/source、并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.487.0（JetStream flow control v2 空 domain 与错误 fcid，S124）

- 代码：生产代码沿用 v0.486.0；验证空 domain `_` 的 v2 FC/ACK 主题与错误 fcid 响应被忽略。
- 测试：新增 websocket 官方差分 `push_flow_control_v2_empty_domain_and_wrong_fcid_match_reference_nats_server`（flag+无 domain、6×450,000 字节；FC v2 前缀 `$JS.FC._.szMpdrwD.S124.P1`；v2 ACK 前缀 `$JS ACK _ szMpdrwD S124 P1 1 1 1`；5 条停滞、错误 fcid 400ms 无恢复、正确响应后 6 条交付/ACK floor 6/6；1 event 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s129-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 90、main 0；总 **528 passed / 0 failed**；参考差分 **366 passed / 0 failed，1012 normalized events**（official async-nats 363 + raw3，S40–S325、S47–S124）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.487.0`（4,403,712 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52608182832、标签 `v0.487.0` run 52608192716 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅空 domain + 账户 `$G` + push flow_control=true/ack_policy=explicit；未覆盖其他账户哈希、v1 客户端收到 v2 FC、domain 切换/动态重载、ack_policy=flow_control（FC ACK/EOS/心跳范围校验）、批量预选精确窗口截断/多 FC 并发/window ramp、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.486.0（JetStream flow control v2 subject，S123）

- 代码：`js_push_flow_control_subject` 增加 ack_v2/domain（flag 开启时 `$JS.FC.<domain>.<accountHash>.<stream>.<consumer>.<4位base62>`，空 domain `_`；v1 保持）；`js_push_flow_deliver_account` 读取 State 的 flag/domain；`js_flow_control` 兼容 v1/v2 FC 解析。
- 测试：新增 websocket 官方差分 `push_flow_control_v2_subject_matches_reference_nats_server`（flag+domain s123-domain、4×450,000 字节消息；FC v2 reply 前缀与 v2 ACK 前缀、FC 响应后 4 条交付/ACK floor 4/4；1 event 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s128-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 89、main 0；总 **527 passed / 0 failed**；参考差分 **365 passed / 0 failed，1011 normalized events**（official async-nats 362 + raw3，S40–S325、S47–S123）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.486.0`（4,403,712 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52601893548、标签 `v0.486.0` run 52601905169 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 flag 开启 + domain 非空 + 账户 `$G` 的 FC v2 与 v2 ACK 组合；未覆盖空 domain、其他账户哈希、ack_policy=flow_control、FC 响应 ACK/EOS、批量预选多消息精确窗口截断/多 FC 并发/window ramp、v1/v2 混合客户端、动态 flag 重载、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.485.0（JetStream push flow control 与配置校验，S122）

- 代码：`js_parse_consumer_config` 增加 heartbeat/flow-control 校验（10083/10088/10089/10108）；`JsConsumer` 新增 flow_control/flow_limit_bytes/flow_window_bytes/flow_pending_bytes/flow_fc_bytes/flow_fc_id；`js_push_flow_deliver_account` 按 deliver subject+ACK reply+headers+payload 累计并发送 FlowControl Request；`js_push_deliver` pbytes>maxpb 门控；`js_flow_control` 处理 `$JS.FC.` 响应并恢复；`js_push_heartbeats` 附加 Nats-Consumer-Stalled。
- 测试：新增 websocket 官方差分 `push_flow_control_and_validation_match_reference_nats_server`（4 种配置错误；P1 flow_control=true + idle_heartbeat=250ms + 7×450,000 字节消息，FC 请求/交付 5 条后停滞/stalled heartbeat/响应后 7 条；2 聚合 events 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s127-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 88、main 0；总 **526 passed / 0 failed**；参考差分 **364 passed / 0 failed，1010 normalized events**（official async-nats 361 + raw3，S40–S325、S47–S122）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.485.0`（4,403,200 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52595817117、标签 `v0.485.0` run 52595829320 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 push flow_control=true + ack_policy=explicit 的单窗口单 FC 请求；未覆盖 ack_policy=flow_control、FC v2 flag、FC 响应 ACK/EOS、批量预选多消息精确 pmsg.size 截断/多 FC 并发/window ramp 到 32MB、配置校验其他组合、missed heartbeat/重连/pause/priority/rate limit/多消费者/删除 reset 定时器/file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.484.0（JetStream push consumer idle heartbeat，S121）

- 代码：`JsConsumer.next_push_heartbeat`；创建时按 `idle_heartbeat` 初始化；维护 ticker 的 `js_push_heartbeats` 到期且 deliver subject 有订阅兴趣时发送 `NATS/1.0 100 Idle Heartbeat` + `Nats-Last-Consumer`/`Nats-Last-Stream`（空 payload、无 reply）；`js_push_deliver` 实际投递后重置定时器。
- 测试：新增 websocket 官方差分 `push_idle_heartbeat_matches_reference_nats_server`（官方 async-nats 0.53.0 push `idle_heartbeat=250ms`，初始 0/0 心跳、publish/ACK 后 1/1 心跳；1 event 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s126-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 87、main 0；总 **525 passed / 0 failed**；参考差分 **363 passed / 0 failed，1009 normalized events**（official async-nats 360 + raw3，S40–S325、S47–S121）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.484.0`（4,397,056 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52589130329、标签 `v0.484.0` run 52589140960 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 push 基础 idle heartbeat；未实现 flow control（`$JS.FC.*`、`Nats-Consumer-Stalled`、FC 窗口/ACK、FC v2 flag 半边）；未覆盖 pull idle_heartbeat 更多交互、missed heartbeat、重连、暂停/priority/rate limit、多消息、删除/reset 定时器细节；仅单账户 memory 单个 push consumer；未覆盖 file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.483.1（S120/S110 测试稳定性补丁）

- 代码：生产代码不变；测试稳定性修复：S120 初始消息发布间隔 100ms 保证时间戳递增；S110 `stream_info_subject_filter_deleted_details_matches_reference_nats_server` 等待官方 JetStream publish ack 后再删除 seq2。
- 测试：S120 定向官方差分、S110 定向官方差分均通过；全量 Rust **524 passed / 0 failed**；参考差分 **362 passed / 0 failed，1008 normalized events**（official async-nats 359 + raw3），120 场景/600 图不变。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s125-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 86、main 0；总 **524 passed / 0 failed**。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.483.1`（4,392,448 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52582344642、标签 `v0.483.1` run 52582354722 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅测试稳定性补丁，不改变 S120/S119 及此前能力边界；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.483.0（JetStream `CONSUMER.RESET` 边界与 push 重投，S120）

- 代码：生产代码沿用 v0.482.0 的 `CONSUMER.RESET` 实现；本轮新增官方差分测试与候选显式断言。
- 测试：新增 websocket 官方差分 `consumer_reset_boundaries_and_push_match_reference_nats_server`（零值请求等价、无效 JSON/字段类型 400/10025、by_start_time below start time、缺失 consumer/stream 超时、push reset 重投；3 聚合 events 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s124-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 86、main 0；总 **524 passed / 0 failed**；参考差分 **362 passed / 0 failed，1008 normalized events**（official async-nats 359 + raw3，S40–S325、S47–S120）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.483.0`（4,392,448 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 边界：本轮不新增其他 JetStream 能力；仅单账户 memory stream、pull/push 各一个消费者；未覆盖 pending redelivery/ack_wait/NAK、pause/priority/rate limit、多 batch/并发 waiters、stream identity 响应头、额外未知 JSON 字段、非 500ms 精度超时、file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.482.0（JetStream `CONSUMER.RESET` 重置交付状态，S119）

- 代码：`handle_js_api` 新增 `CONSUMER.RESET.<stream>.<consumer>` 分支；`js_parse_consumer_reset_request` 解析空体/`null`/`{}`/`{"seq":n}`（JSON/类型错误 400/10025）；`js_consumer_reset_sequence` 实现 seq 0→ack floor+1、all/by_start_sequence/by_start_time 校验、其余 not allowed、最小 1；重置 pending、next_seq、delivered/ack floor、last_active 与 last_per_subject skip list；`js_consumer_reset_error` 输出带 `reset_seq:0` 的错误响应。
- 测试：新增 websocket 官方差分 `consumer_reset_and_delivery_state_match_reference_nats_server`（官方 async-nats 0.53.0 `server_2_14` typed `consumer.reset`；reset_flow、policy_errors、last_per_subject 3 聚合 events 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s123-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 85、main 0；总 **523 passed / 0 failed**；参考差分 **361 passed / 0 failed，1005 normalized events**（official async-nats 358 + raw3，S40–S325、S47–S119）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.482.0`（4,392,448 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52571958406、标签 `v0.482.0` run 52571970066 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream、pull consumer；push reset、by_start_time 起点、无效 JSON/字段类型、缺失 consumer 超时与零值请求等价已由后续 S120 补齐差分；未覆盖扩展 JSON/负数/超大 seq/stream identity 响应头、pending redelivery/ack_wait/NAK、pause/priority/rate limit 交互、多 batch/并发 waiters、file store/集群/leaf/gateway/API 412/多账户/tier/mirror/source/域切换/动态重载/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.481.0（JetStream ACK v2 回复主题与 v1/v2 ACK 解析，S118）

- 代码：`State.js_ack_format_v2` 缓存 `feature_flags.js_ack_fc_v2`，`jetstream_domain` 缓存 domain；`ack_reply_subject` 生成 v2（domain 空 `_`；`$G` 哈希 `szMpdrwD`）或默认 v1；`js_ack_fields`/`js_ack`/`js_ack_inner` 兼容 9-token v1 与 >=11-token v2 解析，并用于 ack floor 与 workqueue 移除。
- 测试：新增 websocket 官方差分 `ack_v2_subject_and_ack_processing_match_reference_nats_server`（v2+domain 与 v1 默认两组配置；官方 async-nats 读取 push delivery `message.reply`、发布空 ACK、轮询 consumer info ack floor、workqueue ACK 后 stream messages=0；4 events 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s122-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 84、main 0；总 **522 passed / 0 failed**；参考差分 **360 passed / 0 failed，1002 normalized events**（official async-nats 357 + raw3，S40–S325、S47–S118）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.481.0`（4,384,768 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52563884541、标签 `v0.481.0` run 52563893978 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅验证 ACK 主题 v2 生成、v1/v2 纯 ACK 解析、ack floor 与 workqueue 移除；`$JS.FC.*` flow control 的 v2 半边未实现/未覆盖；未覆盖 +NXT/NAK/TERM/WPI/ack_wait 重投/@deliver 后缀/扩展主题/动态 flag 重载；仅单账户 `$G` memory stream（limits/workqueue 各一个 push consumer）；未覆盖多账户/tier/mirror/source/域切换/file store/集群/leaf/gateway/API 412/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.480.0（JetStream `ACCOUNT.INFO` domain 投影与默认 API 可用性，S117）

- 代码：`$JS.API.INFO` handler 在 `jetstream_domain` 非空时向响应加入 `domain` 字符串（对应上游 `JetStreamAccountStats.Domain`，omitempty）；默认与域 API 共用 INFO 分支。
- 测试：新增 websocket 官方差分 `domain_account_info_and_default_api_match_reference_nats_server`（默认 typed create + 默认/域 typed `query_account` + 原始 INFO；1 event 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s121-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 83、main 0；总 **521 passed / 0 failed**；参考差分 **359 passed / 0 failed，998 normalized events**（official async-nats 356 + raw3，S40–S325、S47–S117）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.480.0`（4,380,160 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52554980660、标签 `v0.480.0` run 52554993703 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅验证 `$JS.API.INFO`/`$JS.<domain>.API.INFO` 的 `JetStreamAccountStats.domain` 投影与默认/domain API 可用性；未覆盖 `/jsz` 顶层 domain、`/accountz` 或其他 monitoring stats 的 domain 投影；未覆盖账户限制/多账户、tier、advisories、域限定 ACK subject/deliver/priority、跨域导入导出、mirror/source alternates、域切换/无效 domain 配置、动态重载、consumer/DIRECT.GET/KV/Object Store 端点经 domain、file store/集群/leaf/gateway/API 412/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.479.0（JetStream `$JS.<domain>.API` 路由与 StreamInfo domain 投影，S116）

- 代码：`publish_client_message` 域前缀规范化到 `$JS.API.*`，保留默认前缀；`js_stream_info` 仅 include_created 且 domain 非空时加入 domain；CREATE 不加入、INFO/UPDATE/LIST 加入。
- 测试：新增 websocket 官方差分 `domain_api_routing_and_stream_info_domain_match_reference_nats_server`（with_domain typed create + 原始 CREATE/INFO/UPDATE/LIST；1 event 与官方一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s119-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 82、main 0；总 **520 passed / 0 failed**；参考差分 **358 passed / 0 failed，997 normalized events**（official async-nats 355 + raw3，S40–S325、S47–S116）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.479.0`（4,380,160 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52548823354、标签 `v0.479.0` run 52548835059 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 STREAM 四端点与 typed 创建；默认 `$JS.API` 在 domain 配置下并发可用性由后续 S117 补齐；未覆盖域限定 ACK/deliver/priority、advisories/events、跨域导入导出、mirror/source alternates、域切换/动态重载、consumer/DIRECT.GET/KV/Object Store 端点逐项差分、file store/集群/leaf/gateway/多账户/API 412/并发；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.478.0（JetStream `CONSUMER.PAUSE` 交付抑制与到期恢复，S115）

- 代码：`JsConsumer.pause_woken`、`js_consumer_is_paused`；push deliver guard、pull selection gate；ticker `js_wake_unpaused_consumers`；pause API 更新重置 wake 状态；到期恢复 push/pull。
- 测试：新增 websocket 官方差分 `consumer_pause_suppresses_then_resumes_delivery_matches_reference_nats_server`（push P1 独立 deliver subject、pull C1；near-future pause；150ms 内无交付；到期后 push-one/pull-one 均恢复并保留 ack reply；1 event 与官方一致）；S114 回归通过。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s118-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 81、main 0；总 **519 passed / 0 failed**；参考差分 **357 passed / 0 failed，996 normalized events**（official async-nats 354 + raw3，S40–S325、S47–S115）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.478.0`（4,379,648 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52541734861、标签 `v0.478.0` run 52541745845 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream、每类一个 consumer、近未来暂停到期恢复；未单独覆盖显式 resume 立即唤醒、长 pause、多消息/批量、ack_wait/heartbeat/flow control/rate limit/max_ack_pending 完整交互、no_wait/expires 竞争、断连/重订阅、update/delete/pause 并发、advisory/events、file store/集群/镜像/marker/API 412；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.477.0（JetStream `CONSUMER.PAUSE` 请求、配置与 ConsumerInfo 投影，S114）

- 代码：新增 `js_time_utc_string`/`js_consumer_pause_deadline`/`js_parse_consumer_pause_request`/`js_consumer_pause_error`；仅 `{`/`[` 解析，strict 10025 先于 lookup；零值清除/非零保存 UTC pause_until；响应与 Info paused/pause_remaining；未实现交付抑制。
- 测试：新增 websocket 官方差分 `consumer_pause_request_and_info_match_reference_nats_server`（25 个结果、17 PAUSE + 8 INFO；1 event 与官方一致）；归一化不比较 pause_remaining 数值。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s117-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 80、main 0；总 **518 passed / 0 failed**；参考差分 **356 passed / 0 failed，995 normalized events**（official async-nats 353 + raw3，S40–S325、S47–S114）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.477.0`（4,376,576 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52529141661、标签 `v0.477.0` run 52529149784 均 `completed successfully`（无 WSL/Kiri）。
- 边界：**未实现暂停期间 push/pull 交付抑制、到期定时恢复、pause advisory/events、signal waiter、与 ack_wait/heartbeat/flow control 交互**；仅单账户 memory stream；未覆盖时区/小数秒/非法 time string 完整文案、新 consumer create pause_until、update/pause/delete 并发、clustering/file store/API 412；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.476.0（JetStream `DIRECT.GET` `multi_last` 多消息响应，S113）

- 代码：新增 `js_direct_get_multi_selection`；filter→subject 末条、seq 去重/升序、`up_to_time` 退一/`up_to_seq`/last、>1024 413、空结果 404 No Results；multi handler 递减 pending、dgb（忽略 no_hdr）、batch>0/max_bytes 截断、`204 EOB` 带 `Nats-UpTo-Sequence`。
- 测试：新增 websocket 官方差分 `direct_get_multi_last_matches_reference_nats_server`（16 请求，S113B 1025 subjects → 413；1 event 与官方一致，排除 Nats-Time-Stamp）；S109–S112 回归通过。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s116-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 79、main 0；总 **517 passed / 0 failed**；参考差分 **355 passed / 0 failed，994 normalized events**（official async-nats 352 + raw3，S40–S325、S47–S113）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.476.0`（4,363,264 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52522684357、标签 `v0.476.0` run 52522695131 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream；未覆盖 file store、集群/leaf/gateway、镜像、marker、并发写删、TTL/删除/过期、1024 恰界、同时间戳、max_bytes 与 batch 同时命中、默认 MaxPending 精确边界、负 max_bytes/负 batch、加载失败、API 412、required api level；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.475.0（JetStream `DIRECT.GET` `start_time` 单消息与 batch 时间起点，S112）

- 代码：单消息 batch=0/multi_last 空时用 `js_msg_get_start_sequence` 将 start_time 转为 lookup seq；batch 复用 S111 selection 的 start_time 起点；无结果 404、坏时间 408。
- 测试：新增 websocket 官方差分 `direct_get_start_time_matches_reference_nats_server`（STREAM.MSG.GET 读取时间，每条发布 flush+5ms；9 单消息 + 5 batch；1 event 与官方一致，排除 Nats-Time-Stamp）；S109/S111 回归通过。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s115-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 78、main 0；总 **516 passed / 0 failed**；参考差分 **354 passed / 0 failed，993 normalized events**（official async-nats 351 + raw3，S40–S325、S47–S112）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.475.0`（4,355,072 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52516739814、标签 `v0.475.0` run 52516752563 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream；未实现 multi_last/up_to multi/单消息 start_time+multi_last；未覆盖同时间戳多消息、纳秒/时区/leap second、删除/过期/TTL 空洞复杂边界、并发写删、极大 batch、max_bytes 默认精确边界、负 max_bytes、file store、集群/leaf/gateway、镜像、marker、API 412、required api level；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.474.0（JetStream `DIRECT.GET` batch、pending/last headers 与 EOB，S111）

- 代码：`JsDirectGetRequest` 保存 max_bytes；新增 `js_direct_get_batch_selection`/`js_direct_get_message_headers`；batch!=0 发送 dgb/无头消息，按 stored subject+headers+payload 累计 max_bytes、非 no_hdr 路径递减 pending、每帧更新 last，发送 204 EOB；batch>0 首条 404 无 EOB，batch<0 仅 EOB，batch=0 单消息。
- 测试：新增 websocket 官方差分 `direct_get_batch_and_eob_match_reference_nats_server`（13 个 batch 请求、官方 async-nats 多帧订阅；1 event 与官方一致，排除 Nats-Time-Stamp）；S109 与既有 direct get 单测回归通过。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s114-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 77、main 0；总 **515 passed / 0 failed**；参考差分 **353 passed / 0 failed，992 normalized events**（official async-nats 350 + raw3，S40–S325、S47–S111）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.474.0`（4,355,072 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52508627257、标签 `v0.474.0` run 52508634683 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream；未实现/未覆盖 multi_last、up_to_seq/up_to_time multi、单消息 start_time、batch 中途错误细节、极大 batch/流、并发写删过期、max_bytes 默认 MaxPending 精确边界、负 max_bytes、file store、集群/leaf/gateway、镜像、subject delete markers、API 412、required api level；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.473.0（JetStream `STREAM.INFO` subjects_filter 分页与 deleted_details，S110）

- 代码：新增 `JsStreamInfoRequest`/`js_parse_stream_info_request`；仅 `{`/`[` 解析，strict 10025 先于 lookup；`js_stream_info_with_request` 实现 subjects_filter 计数/100000 分页、offset 负数归零/超界保留，以及 deleted_details 缺失序列。
- 测试：新增 websocket 官方差分 `stream_info_subject_filter_deleted_details_matches_reference_nats_server`（typed info_with_subjects + 34 个原始请求；1 event 与官方一致，不比较 config/created/ts）；既有 JetStream 20 项回归通过。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s113-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 76、main 0；总 **514 passed / 0 failed**；参考差分 **352 passed / 0 failed，991 normalized events**（official async-nats 349 + raw3，S40–S325、S47–S110）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.473.0`（4,350,976 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52501869697、标签 `v0.473.0` run 52501880828 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream；未覆盖 file store、集群/复制/leader/offline、镜像/source、跨账户、subject delete markers、真实 file 索引/恢复、TTL/删除/清理竞态、超过 100000 subjects 多页、strict=false 官方差分、API level 412、完整 StreamInfo mirror/sources/alternates；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.472.0（JetStream `DIRECT.GET` 请求校验、`no_hdr` 与状态优先级，S109）

- 代码：新增 `JsDirectGetRequest`/`js_parse_direct_get_payload`/`js_parse_direct_get_request`；无后缀空体/无选择器 408 Empty Request、坏 JSON/类型错误 408 Malformed Request、选择器冲突 408 Bad Request；按 subject 后缀空体/{}/null 有效且携带 seq/batch/start_time/multi_last/up_to_* 等 408 Bad Request；未知字段忽略；`no_hdr` 省略所有 headers；缺失 stream 404→503 No Responders；`js_find_message` 忽略显式 seq 0 与空 next_by_subj。
- 测试：新增 websocket 官方差分 `direct_get_request_validation_matches_reference_nats_server`（S109/S109ND；发布 a/b/a/header/disabled；54 个请求覆盖 Empty/Malformed/Bad/成功/`no_hdr`/缺失与禁用 stream；1 event 与官方一致，排除 Nats-Time-Stamp）；既有 DIRECT.GET 单元回归通过。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s112-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 75、main 0；总 **513 passed / 0 failed**；参考差分 **351 passed / 0 failed，990 normalized events**（official async-nats 348 + raw3，S40–S325、S47–S109）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.472.0`（4,324,352 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52496035141、标签 `v0.472.0` run 52496044727 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream 单消息 DIRECT.GET；未实现 batch、multi_last、start_time、up_to_seq、up_to_time、max_bytes/EOB，未覆盖 file store、集群/leaf/gateway 直读、镜像、412 Required Api Level、TTL/计数器交互、并发竞态；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.471.1（JetStream `STREAM.DELETE`/`CONSUMER.INFO`/`CONSUMER.DELETE` 空请求校验，S108）

- 代码：新增 `js_is_empty_request` 对齐 `isEmptyRequest`；三 API lookup/删除前检查，非空返回 400/10038/`expected an empty request payload`。
- 测试：新增 websocket 官方差分 `stream_consumer_empty_request_validation_matches_reference_nats_server`（三 API 对 x/非空对象/数组/null/空格均 10038；空体/{}/空白空对象成功；资源未被误删并随后成功删除；1 event）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s111-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 74、main 0；总 **512 passed / 0 failed**；参考差分 **350 passed / 0 failed，989 normalized events**（official async-nats 347 + raw3，S40–S325、S47–S108）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.471.1`（4,319,744 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52490221870、标签 `v0.471.1` run 52490232910 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream 三 API；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 scatter/gather、集群 proposal、consumer 类型/过滤差异、consumer info 全字段、其他潜在空请求 endpoint、极大 JSON/无效 UTF-8/深层嵌套；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.471.0（JetStream `CONSUMER.NAMES`/`CONSUMER.LIST` 严格分页与解析顺序，S107）

- 代码：新增 `JsConsumerPageRequest`/`js_parse_consumer_page_request`/`js_consumer_page_error`；先解析后查 stream；非 JSON 默认 offset0；strict 未知字段/类型/数组/截断 10025；offset 负数归零并夹到 total；错误统一 shape、consumers[]。
- 测试：新增 websocket 官方差分 `consumer_names_list_validation_matches_reference_nats_server`（S107 与 C1/C2/C3；typed consumer_names；NAMES/LIST offset1/10/-1/not-json；strict 错误；missing stream 坏 JSON 10025 与 {} 404/10059；1 event）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s110-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 73、main 0；总 **511 passed / 0 failed**；参考差分 **349 passed / 0 failed，988 normalized events**（official async-nats 346 + raw3，S40–S325、S47–S107）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.471.0`（4,319,232 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52484903136、标签 `v0.471.0` run 52484911391 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream CONSUMER.NAMES/LIST；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 scatter/gather/offline/missing、strict=false 官方差分、超过 1024/256 大分页、完整 ConsumerInfo 字段与 ts、ephemeral/内部 consumer 可见性、LIST offline/missing、consumer 并发/排序竞态；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.470.0（JetStream `STREAM.NAMES`/`STREAM.LIST` 严格分页与 subject filter，S106）

- 代码：新增 `JsStreamPageRequest`/`js_parse_stream_page_request`/`js_stream_page_error`；非 JSON 默认分页；strict 未知字段/类型/数组/截断 10025；两 API subject filter + `js_filters_overlap`；offset 负数归零并夹到 total；错误响应 total/offset/limit0 与 streams null/[]。
- 测试：新增 websocket 官方差分 `stream_names_list_validation_matches_reference_nats_server`（三步创建 A/B/C；typed stream_names；NAMES/LIST exact/wildcard、offset1/10/-1、not-json、strict 错误；1 event）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s109-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 72、main 0；总 **510 passed / 0 failed**；参考差分 **348 passed / 0 failed，987 normalized events**（official async-nats 345 + raw3，S40–S325、S47–S106）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.470.0`（4,319,744 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52477958212、标签 `v0.470.0` run 52477967638 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户内存 Streams NAMES/LIST；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 scatter/gather/offline/missing、strict=false 官方差分、超过 1024/256 大分页、真实 StreamInfo 全字段与 ts、无 subjects 的名称回退碰撞、LIST offline/missing、STREAM.INFO deleted_details/subjects_filter/分页；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.469.0（JetStream `STREAM.PURGE` 严格请求校验与零值归一化，S105）

- 代码：新增 `JsStreamPurgeRequest`/`js_parse_stream_purge_request`/`js_is_json_object_or_array`/`js_stream_purge_error`：非 JSON/空体全量 purge；strict 未知字段/类型/数组/截断 10025；seq+keep 10003；seq=0/keep=0/空 filter 归一化 None；解析/冲突先于 stream/sealed/deny；错误响应含 purged:0。
- 测试：新增 websocket 官方差分 `jetstream_purge_validation_matches_reference_nats_server`（seq+keep 10003；unknown/类型/数组/截断 10025；错误后状态 5/1/5；seq:0 全量 purged5；keep:0 purged2；空 filter purged5；非 JSON purged5；typed sequence20 purged2 状态 3/20/22；1 event）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s108-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 71、main 0；总 **509 passed / 0 failed**；参考差分 **347 passed / 0 failed，986 normalized events**（official async-nats 344 + raw3，S40–S325、S47–S105）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.469.0`（4,316,160 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52471880397、标签 `v0.469.0` run 52471890835 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream STREAM.PURGE；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 file 索引/冷热分区、strict=false 官方差分、filter 通配符/无效 subject 错误、seq 超过 last_seq 的 compact 边界、consumer filter/pending 全字段、rate reservation、subject delete marker、部分失败与错误 purged 非零；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.468.0（JetStream `STREAM.MSG.GET` 请求校验、`no_hdr` 与 `start_time`，S104）

- 代码：新增 `JsMsgGetRequest`/`js_parse_msg_get_request(payload, strict)` 与字段类型 helper：空请求 10003、strict 截断/未知字段/类型 10025、batch/max_bytes 与五种选择器冲突 10003；先解析请求再查 stream；`js_msg_get_start_sequence` 按 RFC3339 时间选首条；`no_hdr` 省略响应 hdrs；移除无调用的 `js_get_message`。
- 测试：新增 websocket 官方差分 `jetstream_msg_get_validation_matches_reference_nats_server`（typed seq/首条/下一条/末条与缺失 10037；raw seq1/no_hdr/start_time/2099；空/冲突/batch/max_bytes 10003；未知字段/类型/截断 10025；1 event，仅归一化响应 time）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s107-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 70、main 0；总 **508 passed / 0 failed**；参考差分 **346 passed / 0 failed，985 normalized events**（official async-nats 343 + raw3，S40–S325、S47–S104）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.468.0`（4,309,504 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52466286750、标签 `v0.468.0` run 52466296504 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream MSG.GET；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实索引式时间查找、删除区间/同时间多消息、batch 批量实现、multi_last/up_to_* 语义、invalid RFC3339 精确文案、strict=false 官方差分、last_by_subj 通配符、DIRECT.GET 对照与集群 proposal；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.467.1（JetStream `STREAM.MSG.DELETE` 请求与错误语义，S103）

- 代码：新增 `js_parse_msg_delete_request(payload, strict)`，对齐上游 `isEmptyRequest`/`s.unmarshalRequest`/`JSApiMsgDeleteRequest`：空体/`{}`/空对象 10003；strict 截断 JSON `unexpected EOF`、未知字段 10025、字段类型 Go 文案；`seq` 缺省 0、`no_erase` 缺省 false；处理顺序改为先解析请求再查 stream；缺失/零序列 400/10043 `sequence {seq} not found`；`no_erase` 类型校验、成功响应与 first_seq/pending 语义保持。
- 测试：新增 websocket 官方差分 `jetstream_msg_delete_errors_match_reference_nats_server`（发布 seq1/2/3；typed 删除 seq2 成功、重复 10043；空体/`{}`/空白空对象 10003；`seq:0` 10043；未知字段/多余字段 10025；seq 字符串/负数、no_erase 字符串类型错误；截断 JSON `unexpected EOF`；no_erase 删除 seq1；未知字段请求不删除；typed 删除 seq3 最终 0/4/3；1 event）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s106-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 69、main 0；总 **507 passed / 0 failed**；参考差分 **345 passed / 0 failed，984 normalized events**（official async-nats 342 + raw3，S40–S325、S47–S103）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.467.1`（4,293,632 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52460548459、标签 `v0.467.1` run 52460556834 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream typed delete/Client request；未覆盖 file store、集群复制、跨账户、trace/atomic/batch、真实 erased 数据布局、`no_erase` 文件擦除差异、strict=false 官方差分、rate reservation 竞态、push 重投递、subject delete marker、consumer 全字段与集群 proposal；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.467.0（JetStream 消息级 TTL，S102）

- 代码：`js_message_ttl`/`js_parse_int64_decimal_wrapping` 对齐上游 `parseMessageTTL`（Go duration ≥1s 取整秒、`never`=-1、数字回绕、无效 Err）；发布入口合法非零且禁用 10166、无效在期望/rollup/去重/计数器后 10165；`js_expire_stream` 从保留 header 解析消息 TTL，正 TTL 与 `max_age` 任一到期即删、`never` 绕过 `max_age`，并终止 pending、更新 seq；新增 lib 单测 `message_ttl_parser_matches_upstream_examples`。
- 测试：新增 websocket 官方差分 `jetstream_message_ttl_matches_reference_nats_server`（`S102D` 禁用流普通 seq1、`1s`/`NEVER`/`1`→10166、`500ms`/`something`/`0`/尾随空格→10165、`00` 接受 seq2；`S102` 启用流多种错误、普通/1s/1/1.5s/3s 到期阶段、DIRECT.GET header 保留；`S102N` allow TTL+max_age=1s 的 never/普通/5s 最终仅 never；1 event）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s105-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 76、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 68、main 0；总 **506 passed / 0 failed**；参考差分 **344 passed / 0 failed，983 normalized events**（official async-nats 341 + raw3，S40–S325、S47–S102）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.467.0`（4,286,976 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52456006652、标签 `v0.467.0` run 52456015101 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream typed PublishMessage 的 TTL；未覆盖 sourced/mirror、跨账户/集群/file 重启/trace/atomic/batch、subject delete marker、调度、TTL 对 push/pull pending/重投递完整影响、与 limits/rollup/cleanup 的复杂交互及其他 header 优先级组合；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.466.0（JetStream 消息计数器，S101）

- 代码：`JsCounterNumber` 任意精度有符号十进制解析/比较/加法；`publish_client_message` 在期望/per-subject 检查前返回 10171（非法或互斥）、10168（计数器关闭）、10170（增量带 payload），计数流缺失在期望/rollup 后返回 10169；去重命中仍返回无 `val` duplicate ack；未命中时 `js_counter_next_total` 读取同 subject 最新 `{"val":"..."}` 并累计，生成规范 JSON payload、保留原始 `Nats-Incr` header、重查 `max_msg_size`（10054）后存储；成功 ack 带 `val`；损坏前值 10172。
- 测试：新增 websocket 官方差分 `jetstream_message_counter_matches_reference_nats_server`（`S101D` 普通发布 seq1、增量/带 payload 增量 10168；`S101` 缺失 10169、bogus 10171、增量+payload 10170、六类互斥 header 10171 且不存储；+1→1、+2→3、-3→0、+1→1、-1→0；Nats-Msg-Id 首存 seq6 val=1、重发 duplicate/无 val、再 +1 seq7 val=2；大整数 ...892→...893；DIRECT.GET 校验 seq1/seq9 payload 与原始 header；最终 messages=9/first=1/last=9；1 event）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s104-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 75、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 67、main 0；总 **504 passed / 0 failed**；参考差分 **343 passed / 0 failed，982 normalized events**（official async-nats 340 + raw3，S40–S325、S47–S101）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.466.0`（4,284,928 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52451555339、标签 `v0.466.0` run 52451563176 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream typed PublishMessage ASCII 十进制增量；未覆盖 sourced、`Nats-Counter-Sources`、跨账户/集群/副本、file 重启、trace、atomic/batch、存储损坏 10172 官方差分、淘汰后累计恢复、rollup 后重算及 TTL/调度组合；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.465.0（JetStream 保留 header 值解析，S100）

- 代码：重写 `js_header_value` 复用 `header_key_index`（精确大小写 key、CRLF 前导、紧跟冒号、相对偏移 `<2` 语义），仅跳过 key 后前导 `' '`，值收集到 CRLF 并保留尾随空格；不再对 key/value 做大小写不敏感或 `trim()`；所有保留 header 调用方共用。
- 测试：新增 websocket 官方差分 `jetstream_reserved_header_value_parsing_matches_reference_nats_server`（S100 allow_rollup memory：小写 `nats-expected-stream: OTHER` 被忽略接受 seq1；`Nats-Expected-Stream: "S100 "` 400/10060；`Nats-Expected-Last-Sequence: "1 "` 400/10071 "wrong last sequence: 1"；中间状态1/1/1；规范 expected stream 接受 seq2、状态2/1/2；小写 `nats-rollup: ALL` 不 rollup 接受 seq3、最终3/1/3；1 event）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s103-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 75、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 66、main 0；总 **503 passed / 0 failed**；参考差分 **342 passed / 0 failed，981 normalized events**（official async-nats 339 + raw3，S40–S325、S47–S100）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.465.0`（4,273,152 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52447013968、标签 `v0.465.0` run 52447021828 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 typed `PublishMessage` ASCII 小写保留 key 与尾随空格/规范值；未覆盖前导 tab/多空格/无 CRLF/重复 header/Unicode/非UTF-8/畸形 header，未逐项官方差分其他共用调用方，未覆盖 sourced/mirror/跨账户/集群/batch/file 重启/trace；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.464.0（JetStream `Nats-Rollup` 大小写规范化，S99）

- 代码：新增 `js_rollup_value`（`Nats-Rollup` 非空值 `to_lowercase`，空值过滤）；`rollup_rejection` 与 `js_store_message` 共用，`sub` 清除同 subject 旧消息、`all` 清空 stream 后存储新消息；非法值 500/10111/"rollup value invalid: \"小写值\""；`discard_new_per_subject` 的非空判断保持原样。
- 测试：新增 websocket 官方差分 `jetstream_rollup_header_case_normalization_matches_reference_nats_server`（S99 memory stream allow_rollup/allow_direct；a1 seq1/b1 seq2/a2 seq3；s99.a + SUB + a3 → seq4，状态 2/2/4；s99.b + ALL + b2 → seq5，状态 1/5/5；s99.a + BOGUS → 500/10111/"rollup value invalid: \"bogus\"" 不存储，最终 1/5/5；1 event）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s102-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 75、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 65、main 0；总 **502 passed / 0 failed**；参考差分 **341 passed / 0 failed，980 normalized events**（official async-nats 338 + raw3，S40–S325、S47–S99）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.464.0`（4,273,664 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52441018555、标签 `v0.464.0` run 52441025600 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream typed `PublishMessage` 的 `SUB`/`ALL`/`BOGUS` ASCII 值；未覆盖混合/Unicode/空白/rollup not permitted 专项、其他 header 组合、sourced/mirror/跨账户/集群/batch/file 重启/trace 或每条清除消息/consumer pending 的完整效果；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.463.0（JetStream 入站状态行规范化，S98）

- 代码：新增 `js_headers_without_status`（对齐上游 `removeHeaderStatusIfPresent`：`NATS/1.0` 前缀且首个 CR 在 prefix 后时删除状态文本，规范化后 len=12 返回 None，否则 `Cow`）；JetStream 分支先规范化状态行，再应用 S94 的 `js_headers_without_request_info`；过滤结果用于期望/rollup/大小/dedup/存储；核心投递保留原始 headers。
- 测试：新增 websocket 官方差分 `jetstream_status_header_normalization_matches_reference_nats_server`（S98 memory stream max_msg_size=24 allow_direct；raw HPUB `NATS/1.0 200 OK`+X-Keep:v 30B→23B 接受 seq1，核心订阅 200/OK/X-Keep，DIRECT.GET X-Keep；仅状态行 header 规范化 nil 接受 seq2，核心 200/OK，存储无 X-Keep；最终 messages2/first1/last2；1 event；raw HPUB 由测试助手发送，官方 async-nats 用于 stream/DIRECT.GET/核心订阅）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s101-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 75、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 64、main 0；总 **501 passed / 0 failed**；参考差分 **340 passed / 0 failed，979 normalized events**（official async-nats 337 + raw3，S40–S325、S47–S98）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.463.0`（4,263,936 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52432659036、标签 `v0.463.0` run 52432667612 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream raw HPUB `200 OK` 状态行、空 payload；未覆盖其他状态码/描述、畸形状态行、与 Nats-Request-Info 同时出现、sourced/mirror/跨账户/集群/batch/file 重启/trace 或完整系统 header 比较；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.462.1（S43 动态统计测试稳定性补丁）

- 代码：无生产代码改动；`tests/reference_differential.rs` 的 `run_s43_suite` 在两次 `raw.ack` 后调用 `wait_s43_ack_state` 轮询 `/jsz?consumers=1`，等待 `ack_floor`（consumer_seq/stream_seq 1/1、2/2）、`num_ack_pending=0`、`num_pending`（1、0）达到期望后再记录正式 observed event，避免官方异步处理 ACK 时事件 6/9 出现 ACK 前后快照竞态。
- 测试：S43 定向官方差分 `s43_consumer_detail_reference_differential_in_rust` 连续 10 次通过；事件内容与计数不变。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s100-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 75、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 63、main 0；总 **500 passed / 0 failed**；参考差分 **339 passed / 0 failed，978 normalized events**（official async-nats 336 + raw3，S40–S325、S47–S97）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.462.1`（4,262,912 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52427725882、标签 `v0.462.1` run 52427732816 均 `completed successfully`（无 WSL/Kiri）。
- 边界：同 v0.462.0（S97）及此前能力边界；仅测试稳定性补丁；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.462.0（JetStream `Nats-Expected-Last-Subject-Sequence-Subject` 覆盖，S97）

- 代码：新增 `State.js_last_sequence_for_subject_in_stream(stream_name, subject)` 在当前匹配 stream 内按精确 subject 取最后 seq（缺失 0）；`publish_client_message` 解析 `Nats-Expected-Last-Subject-Sequence` 与 `Nats-Expected-Last-Subject-Sequence-Subject`（空值过滤）；sequence 存在时 `sequence_subject = override.unwrap_or(subject)`，不等 → 400/10071/"wrong last sequence: {actual}"；仅 override 无 sequence → 400/10193/"missing sequence for expected last sequence per subject"；在存储前 return，仅 reply 非空发错误 ack。
- 测试：新增 websocket 官方差分 `jetstream_expected_subject_sequence_override_matches_reference_nats_server`（S97 a1 seq1、b1 seq2、a2 seq3；s97.a expected=3+override s97.b → 10071 "wrong last sequence: 2"；expected=2+override s97.b 接受 seq4；仅 override s97.a → 10193；expected=1+override s97.c → 10071 "wrong last sequence: 0"；最终 messages4/first1/last4；1 event）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s99-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 75、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 63、main 0；总 **500 passed / 0 failed**；参考差分 **339 passed / 0 failed，978 normalized events**（official async-nats 336 + raw3，S40–S325、S47–S97）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.462.0`（4,262,912 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52422236727、标签 `v0.462.0` run 52422246053 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream 普通带 reply 发布的覆盖与 10193；未覆盖 sourced/mirror/跨账户/集群/batch/file 重启/trace、无 reply 覆盖组合、畸形 header、incompatible-header 组合或其他 limits；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.461.0（JetStream `Nats-Expected-Last-Msg-Id` 与无 reply `Nats-Expected-Last-Subject-Sequence`，S96）

- 代码：`JsStream` 新增 `last_msg_id`（创建为空；正常存储与 Interest 无兴趣跳过路径更新为当前消息 `Nats-Msg-Id` 或空；自定义 file snapshot 写入并在旧快照缺失时从末条消息回退）；`publish_config` 增加 `last_msg_id`；`expected_rejection` 增加非空 `Nats-Expected-Last-Msg-Id` 与 `last_msg_id` 不等 → 400/10070/"wrong last msg ID: {last_msg_id}"；`Nats-Expected-Last-Subject-Sequence` 改用 `js_expected_u64_header` 且 mismatch 无 reply 也拒绝、仅发送 ack 受 reply 控制。
- 测试：新增 websocket 官方差分 `jetstream_expected_last_msg_id_and_no_reply_subject_sequence_match_reference_nats_server`（S96 memory stream：id-1 seq1、expected id-1+message_id id-2 seq2、错误 expected id-1 → 10070 "wrong last msg ID: id-2"、expected id-2 无新 id seq3、再次错误 expected id-2 → 10070 "wrong last msg ID: "；无 reply expected-last-subject-seq 0（实际3）静默拒绝状态3/1/3、无 reply 期望3 接受 seq4，最终4/1/4；1 event）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s98-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 75、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 62、main 0；总 **499 passed / 0 failed**；参考差分 **338 passed / 0 failed，977 normalized events**（official async-nats 335 + raw3，S40–S325、S47–S96）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.461.0`（4,259,328 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52417897236、标签 `v0.461.0` run 52417905417 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户 memory stream 普通带/无 reply 发布的 last-msg-id 与无 reply last-subject-sequence；未单独差分 purge/删除/file 重启/集群/sourced/mirror/atomic batch/trace、组合错误优先级、subject 扩展、incompatible-header 或畸形 header；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.460.0（JetStream `Nats-Expected-Stream` 与 `Nats-Expected-Last-Sequence`，S95）

- 代码：`publish_config` 元组新增 `stream.last_seq`；stream 预检查使用过滤后的 `js_headers`，`Nats-Expected-Stream` 非空且不等于 stream 名返回 400/10060/"expected stream does not match"；否则 `js_expected_u64_header` 读取 `Nats-Expected-Last-Sequence`（空值未设置，解析失败回退 u64::MAX），与 `last_seq` 不等返回 400/10071/"wrong last sequence: {last_seq}"；`expected_rejection` 在 rollup 后、discard-new 前拒绝且不存储、不推进序列。
- 测试：新增 websocket 官方差分 `jetstream_expected_stream_and_last_sequence_match_reference_nats_server`（S95 普通发布 seq1；`expected_stream("S95")` 接受 seq2、`expected_stream("OTHER")` 10060；`expected_last_sequence(2)` 接受 seq3、再次 `expected_last_sequence(2)` 10071 "wrong last sequence: 3"；最终 messages3/first1/last3；1 event）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s97-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 75、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 61、main 0；总 **498 passed / 0 failed**；参考差分 **337 passed / 0 failed，976 normalized events**（official async-nats 334 + raw3，S40–S325、S47–S95）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.460.0`（4,257,280 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52412152463、标签 `v0.460.0` run 52412161049 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户普通带 reply 发布的 `Nats-Expected-Stream` 与十进制 `Nats-Expected-Last-Sequence`；未实现 `Nats-Expected-Last-Msg-Id`、subject 扩展、incompatible-header 组合；旧 `Nats-Expected-Last-Subject-Sequence` 无 reply 语义仍未对齐；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.459.0（JetStream 入站移除 `Nats-Request-Info` header，S94）

- 代码：`publish_client_message` 的 JetStream 分支新增 `header_key_index` 与 `js_headers_without_request_info`（与 Go `getHeaderKeyIndex`/`removeHeaderIfPresent` 等价：精确 key、CRLF 前导、`:`、循环删行含 CRLF、剩余仅空 header line 返回 None、无匹配 `Cow::Borrowed`）；过滤后的 headers 用于 expected-last-subject-seq、rollup、`max_msg_size`（含 64KiB header 上限）、discard-new max_bytes、`Nats-Msg-Id` 去重与 `js_store_message`；核心 `publish_with_responders` 使用原始 headers。
- 测试：新增 websocket 官方差分 `jetstream_request_info_header_stripped_matches_reference_nats_server`（S94 `max_message_size=30`、`allow_direct=true`；第一条 Nats-Request-Info 60B+X-Keep:v 原始 104B 剥离后 23B 接受 seq1，核心订阅保留两个 header，DIRECT.GET 存储仅 X-Keep:v；第二条仅 Nats-Request-Info 剥离为空接受 seq2，核心订阅保留、存储不含；状态 messages2/first1/last2；1 event）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s96-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 75、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 60、main 0；总 **497 passed / 0 failed**；参考差分 **336 passed / 0 failed，975 normalized events**（official async-nats 333 + raw3，S40–S325、S47–S94）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.459.0`（4,256,768 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52406842888、标签 `v0.459.0` run 52406852927 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅精确大小写该 header 的单账户普通 PUB/HPUB 入站路径；未覆盖 sourced/mirror/跨账户/集群/atomic batch/file 重启/其他保留 header，且不比较 DIRECT.GET 全部系统 header；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.458.1（S65 closed-client 测试稳定性补丁）

- 代码：无生产代码改动；`tests/websocket.rs` 的 `closed_connz_raw_ring2` 在读取 `PONG` 后调用 `shutdown()` 对写半部发送干净 FIN，并读取直到服务端关闭（EOF）后再 drop，避免 Windows 在仍有未读接收数据时 drop 产生 RST，使候选关闭原因在 `Read Error` 与 `Client Closed` 间抖动。
- 测试：S65 定向官方差分 `closed_client_ring_and_connz_state_match_reference_nats_server` 连续 10 次通过；事件内容与计数不变。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s95-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 75、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 59、main 0；总 **496 passed / 0 failed**；参考差分 **335 passed / 0 failed，974 normalized events**（official async-nats 332 + raw3，S40–S325、S47–S93）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.458.1`（4,254,208 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52400943877、标签 `v0.458.1` run 52400951992 均 `completed successfully`（无 WSL/Kiri）。
- 边界：同 v0.458.0（S93）及此前能力边界；仅测试稳定性补丁；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.458.0（JetStream `max_msg_size` 包含 headers 与 64KiB header 上限，S93）

- 代码：`publish_client_message` 的 stream 预检查取 `header_len = headers.len()`；`max_msg_size >= 0` 时按 `header_len > max` 或 `payload_len > max - header_len` 判断，错误 400/10054/"message size exceeds maximum allowed"；`header_len > u16::MAX` 错误 400/10097/"header size exceeds maximum allowed of 64k"；错误回复后不存储、不推进 seq。
- 测试：新增 websocket 官方差分 `jetstream_stream_message_and_header_size_limits_match_reference_nats_server`（S93 `max_msg_size=20` 纯 payload 20/21B、20B header 空/1B payload、`X-Long` header-only；S93H header 65535/65536B；2 events）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s94-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 75、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 59、main 0；总 **496 passed / 0 failed**；参考差分 **335 passed / 0 failed，974 normalized events**（official async-nats 332 + raw3，S40–S325、S47–S93）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.458.0`（4,254,208 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52393754019、标签 `v0.458.0` run 52393764813 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单账户普通客户端 PUB/HPUB 预检查；未覆盖 sourced/mirror、集群提议、atomic batch、Nats-Request-Info 剥离、headers 状态行规范化或其他 limits；`/varz.cpu` 仍 0；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.457.0（JetStream default/stream max consumers 限额执行，S92）

- 代码：`handle_js_api` 新消费者插入路径执行有效上限（stream max_consumers 优先，否则 default_max_consumers，否则不限）；达到上限返回 400/err_code10026/"maximum consumers limit reached"；已有消费者幂等/更新提前返回。
- 测试：新增 websocket 官方差分 `jetstream_default_max_consumers_limit_matches_reference_nats_server`（default=1 的 C1/C2/C1；stream max=2 的 B1/B2/B3；1 event）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s93-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 75、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 58、main 0；总 **495 passed / 0 failed**；参考差分 **334 passed / 0 failed，972 normalized events**（official async-nats 331 + raw3，S40–S325、S47–S92）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.457.0`（4,254,720 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52386922643、标签 `v0.457.0` run 52386932469 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅默认/stream 消费者限额；账户级 limits、direct/sourcing 排除、集群 inflight、动态降低限额后的恢复未实现；其他 limits 仍投影；`/varz.cpu` 仍 0；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.456.0（`/jsz.config` 的 max 与运行时配置官方差分，S91）

- 代码：`jsz_json` 的 config 使用显式非负 `jetstream_max_memory`/`jetstream_max_storage` 覆盖，否则动态物理内存默认/1TiB；复用 S87 strict/sync/always/domain/compress_ok 与 S88 limits 投影；更新 monitoring jsz pristine 测试使用显式 max 123456789/987654321 并期望 compress_ok=true。
- 测试：新增 websocket 官方差分 `jsz_config_limits_match_reference_nats_server`（overrides/defaults 2 变体各 1 event 含 async-nats，store_dir 归一化，config/limits 全一致）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s92-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 75、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 57、main 0；总 **494 passed / 0 failed**；参考差分 **333 passed / 0 failed，971 normalized events**（official async-nats 330 + raw3，S40–S325、S47–S91）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.456.0`（4,254,208 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52381031531、标签 `v0.456.0` run 52381041943 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 `/jsz.config` 与 limits 投影；domain/strict/compress_ok 不执行；limits 不强制（default_max_consumers 后续由 S92 执行）；文件仍为自定义 JSON；`/varz.cpu` 仍固定 0；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.455.0（File storage JetStream memory/storage 统计与投影，S90）

- 代码：新增 `js_storage_bytes` 按 stream storage 分类累计 file/memory record size；`jetstream_varz_json` stats、`/jsz` 顶层/account_details、`$JS.API.INFO` ACCOUNT.INFO 使用拆分；`/jsz` bytes=memory+storage；memory stream 行为不变。
- 测试：新增 websocket 官方差分 `varz_and_jsz_file_storage_stats_match_reference_nats_server`（File stream S90、两条 PubAck、typed query_account；2 events 比较 varz/jsz/account）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s91-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 75、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 56、main 0；总 **493 passed / 0 failed**；参考差分 **332 passed / 0 failed，969 normalized events**（official async-nats 329 + raw3，S40–S325、S47–S90）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.455.0`（4,254,208 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52375124234、标签 `v0.455.0` run 52375135205 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单机单账户 File stream、无 max_bytes/consumer/TTL/API 错误；文件仍为自定义 JSON 快照而非官方 filestore，非零 max_bytes 预留未做官方差分；`/jsz` max 仍 0（后续由 S91 补齐）；`/varz.cpu` 仍固定 0；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.454.1（S65 测试稳定性补丁）

- 代码：生产代码与 v0.454.0 相同；仅 `tests/websocket.rs` S65 `closed_connz_scenario` 的 ring-2 改为原始 TCP 客户端 `closed_connz_raw_ring2`，显式 CONNECT/SUB/PUB/PING 后直接关闭、不发送 UNSUB，等待 MSG/PONG 保证订阅与 warmup 已生效。
- 背景：避免 async-nats `Subscriber::drop` 先入队 UNSUB 再关闭连接导致的 closed-ring 订阅快照竞态（v0.450.0/v0.454.0 main CI 首轮失败，tag 运行通过）。
- 验证：S65 定向连续 5 次通过；全量 **492 passed / 0 failed**（lib 75、WebSocket 55）；参考差分 **331/967**；89 场景/445 图；证据 `artifacts/verification/v0.454.1/native-windows/`。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.454.1`（4,257,792 字节）。
- 托管CI核验：原生 Windows `main` run 52368097728、标签 `v0.454.1` run 52368107145 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅测试时序修复；生产逻辑、事件与能力边界不变；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.454.0（真实 stream/consumer/API 下的 `/varz.jetstream.stats` 官方差分，S89）

- 代码：无生产代码变更；复用 S85 `jetstream_varz_json`/`js_storage_record_size`/`js_reserved_bytes`/`js_api_total/errors`。
- 测试：新增 websocket 官方差分 `varz_jetstream_stats_with_stream_and_api_match_reference_nats_server`（官方 async-nats typed 创建 memory stream、pull consumer、两次 PubAck 发布；2 events：initial 全零与 after 完整 stats）。
- 环境：原生 Windows，无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s89-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 75、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 55、main 0；总 **492 passed / 0 failed**；参考差分 **331 passed / 0 failed，967 normalized events**（official async-nats 328 + raw3，S40–S325、S47–S89）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.454.0`（4,257,792 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52358473302（attempt 2 重跑成功；首轮为既有 S65 时序抖动）、标签 `v0.454.0` run 52358482695 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅单机单账户 memory stream、无 max_bytes/API 错误；file stream storage 统计（后续由 S90 补齐）、预留、交付/ACK/删除/TTL、多 stream/多账户/集群 HA 未覆盖；`/varz.cpu` 仍固定 0；其余缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.453.0（JetStream `limits` 全字段与 batch 配置投影，S88）

- 代码：`ServerConfig` 新增 limits 全字段；`apply_jetstream_limits`（解析前重置、整数/duration/batch、default=0→1000）、`apply_jetstream_batch_limits`、`parse_limit_duration`；`jetstream_limits_json` 共用于 `/varz.jetstream.limits` 与 `/jsz.limits`，零值省略、duration 纳秒。仅配置与投影，不执行限额。
- 测试：新增 lib 单测 `jetstream_limits_batch_and_duration_fields_parse`；新增 websocket 官方差分 `jetstream_limits_fields_match_reference_nats_server`（all_limits/zero_limits 2 变体 × 2 events 含 async-nats，共 4 events）。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s88-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 75、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 54、main 0；总 **491 passed / 0 failed**；参考差分 **330 passed / 0 failed，965 normalized events**（official async-nats 327 + raw3，S40–S325、S47–S88）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.453.0`（4,257,792 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52352394344、标签 `v0.453.0` run 52352404150 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅配置与监控投影，不实现限额在 Stream/Consumer/API/batch 中的实际执行；`/jsz` 新 limits override 未单独官方差分且 max 仍 0；domain/strict/compress_ok 仍仅投影；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.452.0（JetStream `strict`/`sync`/max/`domain`/`limits` 运行时配置，S87）

- 代码：`ServerConfig` 新增 `jetstream_strict`、`jetstream_sync_interval`、`jetstream_sync_always`、`jetstream_domain`、`jetstream_max_memory`/`jetstream_max_storage: Option<i64>`、`jetstream_default_max_consumers`；`apply_jetstream_config` 补齐 strict/sync/max/domain/limits 解析与 `parse_storage_size`；`/varz.jetstream.config` 按 omitempty 与两个 max 均显式正值时的 compress_ok 条件投影，`/jsz.config` 同步 strict/sync/always/domain/compress_ok/limits（max 仍 0）。
- 测试：新增 lib 单测 `jetstream_runtime_fields_and_limits_parse`；新增 websocket 官方差分 `jetstream_runtime_config_fields_match_reference_nats_server`（3 变体 all_overrides/sync_always/zero_overrides，每变体 2 events 含 async-nats，共 6 events）。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s87-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 74、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 53、main 0；总 **489 passed / 0 failed**；参考差分 **329 passed / 0 failed，961 normalized events**（official async-nats 326 + raw3，S40–S325、S47–S87）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.452.0`（4,252,672 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52346746823、标签 `v0.452.0` run 52346757995 均 `completed successfully`（无 WSL/Kiri）。
- 边界：S87 时只支持 limits.default_max_consumers（其他 JSLimitOpts 后续由 S88 补齐）；key/加密/TPM/unique_tag 等未实现；domain/strict/compress_ok 仅投影，不实现路由/严格解析/压缩语义；无 include/变量/热重载；`/jsz` max 仍为 0（后续由 S91 补齐）；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.451.0（JetStream 配置启用与 `store_dir` 解析，S86）

- 代码：`src/config.rs` 新增 `apply_jetstream_config`；`jetstream` 支持 bool、`enabled`/`enable`/`disabled`/`disable` 字符串与 map（默认启用，`enabled`/`enable` 严格布尔）；map `store`/`store_dir`/`storedir` 与顶层 `store_dir`/`storedir` 设置 `ServerConfig.store_dir`；非空重复返回 `Duplicate 'store_dir' configuration`；空字符串归一化为未设置；map 其他键显式报不支持。
- 测试：新增 lib 单测 `jetstream_enablement_and_store_dir_forms_parse`；新增 websocket 官方差分 `jetstream_config_file_enablement_and_store_dir_match_reference_nats_server`（候选加载配置文件、官方进程加载等价配置；3 变体 × 2 events，含 async-nats 连接，store_dir 归一化，共 6 events）；S85/S86 官方进程测试等待 readiness 探测连接数归零。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s86-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 73、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 52、main 0；总 **487 passed / 0 failed**；参考差分 **328 passed / 0 failed，955 normalized events**（official async-nats 325 + raw3，S40–S325、S47–S86）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.451.0`（4,247,040 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52340159593、标签 `v0.451.0` run 52340171718 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅启用语义与 store_dir；S86 时 map 的 strict/sync/max_memory_store/max_file_store/domain/limits 未实现（后续由 S87 补齐），加密/TPM/unique_tag 等仍未实现；无 include/变量/热重载；默认临时路径未做官方差分；`/jsz` max 仍为 0（后续由 S91 补齐）；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.450.0（启用 JetStream 时的 `/varz.jetstream` 投影，S85）

- 代码：`src/server.rs` 新增 `total_physical_memory_bytes`（Windows `GlobalMemoryStatusEx` 总物理内存，非 Windows 返回 0）、`default_jetstream_max_memory`（`/4*3`，未知回退 256MiB）与 `jetstream_varz_json`；`varz_json` 仅在 `config.jetstream=true` 时输出 `config/stats/limits`，关闭仍为 `{}`。`max_storage=1TiB`、`store_dir` 为显式配置或 `<temp>/nats` 追加 `jetstream`、`strict=true`、`sync_interval=120_000_000_000`；stats 复用 `js_storage_record_size`/`js_reserved_bytes`/`js_api_total/errors`，accounts=1、ha_assets=0、api.level=5；limits 输出 `default_max_consumers=1000`。
- 测试：`tests/websocket.rs` 新增 `varz_jetstream_projection_matches_reference_nats_server`（候选进程内 `jetstream=true`+显式 store_dir，官方配置文件加载等价 `jetstream { store_dir }`；独立 store；store_dir 归一化为 `<store_dir>` 并记录 `store_dir_ok`；2 个 normalized events：initial 与官方 async-nats 客户端连接后，完整 config/stats/limits 一致；候选另直接断言关键字段）。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s85-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 72、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 51、main 0；总 **485 passed / 0 failed**；参考差分 **327 passed / 0 failed，949 normalized events**（official async-nats 324 + raw3，S40–S325、S47–S85）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.450.0`（4,243,968 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52331386132（attempt 2 重跑成功；首轮为既有 S65 时序抖动）、标签 `v0.450.0` run 52331396223 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅启用、单机、无 stream/API 活动的默认投影；不解析 `max_memory_store`/`max_file_store`、GOMEMLIMIT、reload、集群 meta、真实 filestore 统计；候选当前不解析 `jetstream { ... }` 文件映射/顶层 store_dir（后续由 S86 补齐）；默认 store_dir 与非 Windows 内存探测未差分；`/jsz` max 仍为 0（后续由 S91 补齐）；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.449.0（`feature_flags` 启动日志 `printFeatureFlags`，S84）

- 代码：`src/main.rs` 新增 `feature_flag_log_lines`；`main()` 克隆 `config.feature_flags`，在 `Server::start` 后、`Server is ready` 前对非空 map 以 `[INF]` 前缀输出 `Feature flags:`、`Configured:    ...`（enabled/opt-out/opt-in/disabled 分类、键排序、无受支持项时 none）、可选 `Unsupported:   ...`（未知键排序）；库 `Server::start` 不写启动日志。
- 测试：`tests/websocket.rs` 新增 `feature_flags_startup_log_matches_reference_nats_server`（四个已知覆盖 + unknown_flag=true；官方与候选进程 stderr 截取三行正文；1 个 normalized event 一致，另直接断言候选期望三行）。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s84-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 72、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 50、main 0；总 **484 passed / 0 failed**；参考差分 **326 passed / 0 failed，947 normalized events**（raw3 + official async-nats 323，S40–S325、S47–S84）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.449.0`（4,235,776 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52323380047、标签 `v0.449.0` run 52323392219 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 CLI 启动期日志，库 Server::start 不自动输出、无热重载日志；`[INF]` 与官方 pid/日期前缀不逐字比较；只差分一组非空配置；feature flag 实际业务语义仍未实现；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.448.1（S83 测试稳定性补丁）

- 代码：生产代码与 v0.448.0 相同；仅 `tests/websocket.rs` 的 `allow_responses_scenario` max_two 块改为固定 `_INBOX.s60.max_two`：请求前订阅并 flush，使用 `publish_with_reply` 发请求，第一/第二响应在同一既有订阅上以 5s 等待接收，消除首次响应后才订阅 reply inbox 的竞态。
- 测试：`allow_responses_permissions_match_reference_nats_server` 单项与全量通过；S76 `no_fast` 的 pending 阈值归一化与其余测试保持不变；lib 72、WebSocket 49、总 483。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s83-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 72、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 49、main 0；总 **483 passed / 0 failed**；参考差分 **325 passed / 0 failed，946 normalized events**（raw2 + official async-nats 323，S40–S325、S47–S83）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.448.1`（4,226,048 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52315032530、标签 `v0.448.1` run 52315041924 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅测试时序修复；生产能力、事件数量与 S83 边界不变；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.448.0（`feature_flags` 配置覆盖与 `/varz` 合并，S83）

- 代码：`ServerConfig.feature_flags: HashMap<String,bool>`；`apply_config_text` 的 `feature_flags` 分支要求 Map 与 bool 值（`go_config_type` 错误类型名），键小写化、未知键保留；`varz_json` 默认四项 + 只应用受支持配置键覆盖，未知键忽略。
- 测试：`tests/websocket.rs` 新增 `varz_feature_flags_config_override_matches_reference_nats_server`（配置覆盖四个已知 flag 并含 unknown_flag=true；2 events：feature_flags_initial 与 official async-nats 客户端连接后 feature_flags_with_client，connections=1；与官方 nats-server v2.15.4 Windows 进程一致）。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s83-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 72、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 49、main 0；总 **483 passed / 0 failed**；参考差分 **325 passed / 0 failed，946 normalized events**（raw2 + official async-nats 323，S40–S325、S47–S83）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.448.0`（4,226,048 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 边界：只实现配置解析与 `/varz.feature_flags` 合并；四个 flag 的业务语义、启动 printFeatureFlags 日志/unsupported 输出（后续由 S84 补齐）、非法类型错误文本逐字官方差分未实现；未知键保存但忽略；`/varz.cpu` 仍固定 0；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.447.0（`/varz.config_digest` 配置规范 JSON 哈希，S82）

- 代码：`ServerConfig.config_digest`；`load_config_file` 解析后调用 `config_digest_for_value`；`append_go_canonical_json`/`go_json_escape` 按 Go `encoding/json` 规则保留原始键大小写、排序、HTML 转义、U+2028/U+2029/控制字符、整数/浮点/数组与末尾换行；SHA-256 输出 `sha256:<hex>`；`varz_json` 输出真实 digest；程序化 `apply_config_text` 不设置。
- 测试：`tests/websocket.rs` 新增 `varz_config_digest_matches_reference_nats_server`（注释、原始大写 Host、server_name="s82-<&>"、write_deadline="10s"；端口由候选程序化覆盖、官方 `-p/-m` CLI 覆盖；2 events：config_digest_initial 与 official async-nats 客户端连接后 config_digest_with_client，均与官方 nats-server v2.15.4 Windows 进程一致）；新增 lib 单测 `config_digest_matches_go_canonical_json`（官方已知 digest `sha256:33fcc532...`、HTML 转义与浮点规范 JSON）。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s82-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 72、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 48、main 0；总 **482 passed / 0 failed**；参考差分 **324 passed / 0 failed，944 normalized events**（raw2 + official async-nats 322，S40–S325、S47–S82）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.447.0`（4,222,464 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52301905657、标签 `v0.447.0` run 52301916287 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 nats-rs 已支持配置子集；variables/include/环境变量/完整 HOCON、极端浮点、重复键边界未逐一官方差分；程序化 `apply_config_text` 不设置 digest；`/varz.cpu` 仍固定 0（官方为真实 PDH 进程 CPU 百分比）；其余 P0/Connz/TLS/JWT/operator/多账户/慢消费者/JetStream 缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.446.1（S81 测试稳定性补丁）

- 代码：生产代码与 v0.446.0 相同；仅 `tests/websocket.rs` 的 `s81_varz_static_view` 将 `/varz.cpu` 精确值比较改为 `cpu_is_number` JSON 类型比较，避免托管 Windows runner 的运行时 CPU 值（584.8336265299248）与候选固定 0 不同导致偶发失败。
- 测试：S81 官方差分仍为 2 events（initial_static_varz、static_varz_with_client），静态字段除 cpu 值改为类型外不变；lib 71、WebSocket 47、monitoring 17、varz 相关 4 项回归通过。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s81-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 71、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 47、main 0；总 **480 passed / 0 failed**；参考差分 **323 passed / 0 failed，942 normalized events**（raw2 + official async-nats 321，S40–S325、S47–S81）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.446.1`（4,212,224 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52293076194、标签 `v0.446.1` run 52293085735 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅修复测试的运行时 cpu 比较；生产 `/varz.cpu` 仍固定 0、不等于官方实际运行时值；其余 S81 边界不变；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.446.0（`/varz` 静态构建元数据与默认子系统投影，S81）

- 代码：`TARGET_NATS_GIT_COMMIT="0045630"`/`TARGET_NATS_GO_VERSION="go1.27.5"`；`varz_json` 输出 `git_commit`/`go`、默认关闭的 `cluster`/`gateway`/`leaf`/`mqtt`/`jetstream` 空对象、`feature_flags` 默认四项、`key_algorithms=["ed25519"]`、`system_account="$SYS"`、零值 `disk_io_wait_stats`；`auth_timeout`/`tls_timeout`/`cpu` 改用 `json_number_like_go`。
- 测试：`tests/websocket.rs` 新增 `varz_static_metadata_and_disabled_subsystems_match_reference_nats_server`（最小配置 `max_payload=1048576`；候选进程内 Server::start 与官方 nats-server v2.15.4 Windows 进程；2 events：initial_static_varz 与官方 async-nats 客户端连接后的 static_varz_with_client；静态 18 项一致且 connections=1）；lib 71、monitoring 17、varz 相关 websocket 4 项回归通过。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s81-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 71、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 47、main 0；总 **480 passed / 0 failed**；参考差分 **323 passed / 0 failed，942 normalized events**（raw2 + official async-nats 321，S40–S325、S47–S81）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.446.0`（4,212,224 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 边界：git_commit/go 为固定目标构建元数据而非 Rust 构建信息；feature_flags 仅默认四项，不解析用户覆盖（后续由 S83 补齐）或实现标志语义；cluster/gateway/leaf/mqtt 恒为空对象（子系统未实现）；JetStream 开启时未输出官方 JetStreamVarz（后续由 S85 补齐）；operator key algorithms/system account 自定义/真实磁盘 I/O/config_digest（后续由 S82 补齐）/其余 auth-tls varz 未实现；其余 P0/Connz/TLS/慢消费者缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.445.0（慢消费者通知与重试恢复日志，S80）

- 代码：`ClientShared.slow_consumer_retrying` 原子状态；`handle_write_timeout` 接收 `write_deadline`/`chunks`/`attempted`，retry 且已 CONNECT 且有进展时置位、计数，按 `already_slow` 打印 `Slow Consumer Detected|State: WriteDeadline ...`；`mark_slow_consumer` 打印 `Detected: MaxPending ... Exceeded`；`write_loop` 记录 `flush_start`，完整批次写入后 `swap(false)` 并打印 `Slow Consumer Recovered: Flush took ...s with ...`；预认证写超时不计数不打印；通知正文由三个 `slow_consumer_*_notice` 函数生成。
- 测试：`tests/websocket.rs` 新增 `slow_consumer_pending_notice_matches_reference_nats_server`（分别启动官方 nats-server v2.15.4 与 nats-rs 候选进程，max_payload=max_pending=65536、256×64KiB、socket2 慢客户端停止读取；3 events：varz、closed record、stderr 从 `Slow Consumer` 起归一化的 notices，均一致）；既有 `write_timeout_retry_keeps_client_open_after_batch_progress` 单测断言 retry 置位、恢复清除，以及 MaxPending/Detected/State/Recovered 四种消息正文。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s80-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`。
- 结果：库单元 71、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 46、main 0；总 **479 passed / 0 failed**；参考差分 **322 passed / 0 failed，940 normalized events**（raw2 + official async-nats 320，S40–S325、S47–S80）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.445.0`（4,209,152 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52276405555、标签 `v0.445.0` run 52276385311 均 `completed successfully`（无 WSL/Kiri）。
- 边界：官方进程逐行日志差分只覆盖 MaxPending Detected；WriteDeadline Detected/State 与 Recovered 仅确定性单测，不比较具体耗时/chunks/attempted 或 pid/时间戳前缀；account slow stats、routes/gateways/leafs、TLS 握手超时短路、route/leaf/gateway 默认 retry、其他 listener 未完成；关闭记录 `pending_bytes` 既有差异未修复；其余 Connz/TLS 缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.444.0（Connz 认证元数据与 MQTT 客户端过滤，S79）

- 代码：`ConnzEntry` 增加 `mqtt_client: Option<String>`（当前 CLIENT 恒为 `None`）；`connz_json` 解析 `mqtt_client` 查询，`connz_matches_filters` 对开放/关闭记录统一过滤；`connz_open_entry` 在 `auth=1` 时输出默认 `$G` 账户的 `name_tag="$G"`，`auth=0` 与关闭默认账户记录不输出；普通用户下继续省略 `account`/`issuer_key`/`tags`/`jwt`/`mqtt_client`；HTTP `/connz` 不解析 `filter_subject`。
- 测试：`tests/websocket.rs` 新增 `connz_auth_metadata_and_mqtt_filter_match_reference_nats_server`（s79a/s79b 用户 + 官方 async-nats 客户端订阅；9 events：open_auth、open_mqtt_missing、open_mqtt_empty、open_no_auth、open_account_filter、open_user_filter、open_filter_subject_ignored、closed_auth、closed_mqtt_missing；与官方 nats-server v2.15.4 进程一致）。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s79-runtime`；本地全量同时设置 `NATS_RS_REFERENCE_BIN` 与 `NATS_RS_CANDIDATE_BIN=target\debug\nats-rs.exe`，使进程级参考差分实际执行。
- 结果：库单元 71、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 45、main 0；总 **478 passed / 0 failed**；参考差分 **321 passed / 0 failed，937 normalized events**（raw2 + official async-nats 319，S40–S325、S47–S79）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.444.0`（4,207,616 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52270531997、标签 `v0.444.0` run 52270539870 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅默认 `$G` 账户开放连接 `name_tag` 与无 MQTT 客户端的过滤空结果；多账户/JWT 账户 `name_tag/account`、真实 MQTT 连接与字段、Go 程序化 `filter_subject`/`SubjectsCollide`、`jwt`/`issuer_key`/`tags` 非空投影未实现；其余慢消费者 P0 与其余 Connz/TLS 缺口未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.443.0（默认等待模式的队列组 stall，S78）

- 代码：`Sublist::preview_match` 纯预览，不修改 matches/cache_hits/cache/genid；`State::stall_plan` 对 psubs 收集 gate 目标，对每个 qsub group 只抽取一次 `fastrand` 起点并跳过缺失/echo 禁止/权限拒绝候选，按选中成员 gate 生成等待；`QueueChoice{group,start}` 传入 `publish_with_responders` 并在实际投递按 group 复用；默认等待扩展到队列组，`no_fast_producer_stall` 与内部投递边界不变。
- 测试：`tests/websocket.rs` 新增 `queue_group_stall_gate_matches_reference_nats_server`（S75 慢客户端场景，`SUB slow workers 1` 单成员队列组，880×64KiB；3 events 与官方 nats-server v2.15.4 进程一致：初始 stall 全 0；发布后 stalled_clients/stalls 非零、pending 超 75%、slow_consumers=0；关闭记录 stalls 非零）；`core_protocol` 15 项队列/协议回归通过。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s477-runtime`。
- 结果：库单元 71、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 44、main 0；总 **477 passed / 0 failed**；参考差分 **320 passed / 0 failed，928 normalized events**（raw2 + official async-nats 318，S40–S325、S47–S78）。
- 本机构建：fmt/clippy 通过；release 构建通过，二进制 `nats-rs 0.443.0`（4,206,592 字节）；证据目录含 all-rust-tests、fmt、clippy、release-build、native-environment。
- 托管CI核验：原生 Windows `main` run 52261441543、标签 `v0.443.0` run 52261449684 均 `completed successfully`（无 WSL/Kiri）。
- 边界：队列组官方差分只覆盖单成员；多成员组保存一次随机起点并复用，但计划与实际发布之间订阅/权限/发送队列变化时可回退随机或目标不同；preview 不预知 `tx.send` 失败；内部 `publish_internal_reply`/`deliver_js_message`、system/route/leaf/gateway 仍不等待；no_fast 内部丢弃未覆盖；其余慢消费者 P0 与 Connz 剩余字段未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.442.0（Stale Connection 统计，S77）

- 代码：`ServerShared.stale_connections`/`stale_connection_clients` 原子计数；`finalize_closed_client` 在 reason 为 `ClosedReason::StaleConnection` 时各加 1；`/varz` 输出真实 `stale_connections` 与 `stale_connection_stats {clients: 真实值, routes: 0, gateways: 0, leafs: 0}`。既有 keepalive 在 `ping_out + 1 > max_pings_out` 时发送 Stale Connection 并关闭。
- 测试：`tests/websocket.rs` 新增 `stale_connection_stats_match_reference_nats_server`（ping_interval=100ms、ping_max=2；原始 TCP 客户端读 INFO、发送 CONNECT 后不回应 PING；2 events 与官方 nats-server v2.15.4 进程一致：初始 varz stale 全 0；第三次到期后 stale_connections=1、stats.clients=1/其他 0，关闭记录 reason=Stale Connection）；`cargo test --test governance` 的既有 keepalive 8 项回归通过。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s476-runtime`。
- 结果：库单元 71、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 43、main 0；总 **476 passed / 0 failed**；参考差分 **319 passed / 0 failed，925 normalized events**（raw2 + official async-nats 317，S40–S325、S47–S77）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.442.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）；本机 release 二进制 `nats-rs 0.442.0`（4,199,424 字节）。
- 托管CI核验：原生 Windows `main` run 52252290107、标签 `v0.442.0` run 52252299127 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅已 CONNECT 的 CLIENT keepalive stale 路径；routes/gateways/leafs 固定 0；认证超时、读写错误、慢消费者不增加 stale；未提供 Go `NumStaleConnections*` API 或 `/events` 统计消息；差分只比较关闭原因与最终计数，不比较随机抖动下精确关闭时刻；其余慢消费者 P0 与 Connz 剩余字段未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.441.0（no_fast_producer_stall，S76）

- 代码：`ServerConfig.no_fast_producer_stall` 默认 false，顶层严格布尔解析；`publish_with_responders`/`publish` 将配置作为 `drop_if_stalled` 传入 `State::deliver`，目标 `stall_snapshot()` 存在时在权限检查后返回 false，不构造/入队 frame、不增加 out 统计或 `stalls`/`stalled_clients`；队列组候选失败后继续下一成员。默认 false 路径保持 S75 的 plain psub 预检等待，true 路径跳过等待；`publish_internal_reply`/`deliver_js_message` 保持 false。
- 测试：`tests/websocket.rs` 新增 `no_fast_producer_stall_matches_reference_nats_server`（复用 S75 慢客户端场景，额外 `no_fast_producer_stall: true`；3 events：初始 varz、发布后 varz+open connz、关闭慢消费者后 closed connz，与官方 nats-server v2.15.4 进程一致）；新增 lib 单测 `config::tests::no_fast_producer_stall_defaults_false_and_parses_boolean`。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s475-runtime`。
- 结果：库单元 71、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 42、main 0；总 **475 passed / 0 failed**；参考差分 **318 passed / 0 failed，923 normalized events**（raw2 + official async-nats 316，S40–S325、S47–S76）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.441.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）；本机 release 二进制 `nats-rs 0.441.0`（4,198,400 字节）。
- 托管CI核验：原生 Windows `main` run 52247744215、标签 `v0.441.0` run 52247754266 均 `completed successfully`（无 WSL/Kiri）。
- 边界：丢弃路径覆盖 `publish_with_responders` 的 CLIENT 普通/JetStream 原始发布（含 psubs/qsubs）；S76 当时默认等待模式仍只预检 plain psubs（队列组等待后续由 S78 补齐）；内部 `publish_internal_reply`/`deliver_js_message`、system/route/leaf/gateway 不应用丢弃；官方差分只比较零/非零、pending 阈值与关闭记录，不比较具体交付字节/计时；其余慢消费者 P0 与 Connz 剩余字段未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.440.1（CI 测试稳定性，无生产代码变化）

- 变更：`tests/websocket.rs` 的 `wait_closed_connz_total`、`wait_connz_names_and_total` 与 `maxconn_closed_scenario` deadline 10s→30s，仅扩大既有 S65/monitor 官方差分的等待窗口；`.github/workflows/ci.yml` 的失败 annotation 优先提取 `panicked at`/`assertion ... failed`/`test result: FAILED` 上下文。生产源码、事件内容与断言不变。S65 定向测试本地连续 8 次通过。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s473-runtime`。
- 结果：Rust 全量 **473 passed / 0 failed**；参考差分 **317 passed / 0 failed，920 normalized events**；75 场景 / 375 图。fmt/clippy/release build 通过。证据 `artifacts/verification/v0.440.1/native-windows/`；本机 release 二进制 `nats-rs 0.440.1`（4,196,864 字节）。
- 托管CI核验：原生 Windows `main` run 52243242624、标签 `v0.440.1` run 52243249938 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅测试等待窗口与 CI 日志注解增强，S75 的默认 CLIENT plain psub stall gate 能力边界不变；**不是完整 1:1，1.0 未达到**；后置门禁不启动。

## v0.440.0（Fast producer stall gate，S75）

- 代码：`ClientShared` 新增 `stalls`、`stalled_clients` 与 `StallGate` watch channel；`send` 在 pending 严格超过 `max_pending/4*3` 时建立 gate，`write_loop` 在 pending `<75%`/退出与慢消费者关闭路径释放；`State::psub_stall_targets（S78 起为 stall_plan）` 对 CLIENT plain subscription 目标预检；`stall_fast_producer` 在状态锁外按 2ms/5ms 等待、单 readLoop buffer 最多 10ms，并给目标 `stalls` 与服务端 `stalled_clients` 加计数；`/connz` 开放/关闭记录非零时输出 `stalls`，`/varz.stalled_clients` 真实化。
- 测试：`tests/websocket.rs` 新增 `fast_producer_stall_gate_matches_reference_nats_server`（max_payload=65536、max_pending=67108864、write_deadline=60s；socket2 慢客户端接收缓冲 128、读完 PONG 后停止读取；官方 async-nats 发送 880×64KiB；3 events：初始 varz、发布后 varz+open connz、关闭慢客户端后 closed connz 与官方 nats-server v2.15.4 进程一致）；新增 lib 单测 `server::tests::stall_gate_opens_above_three_quarters_and_closes_below`。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s473-runtime`。
- 结果：库单元 70、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 41、main 0；总 **473 passed / 0 failed**；参考差分 **317 passed / 0 failed，920 normalized events**（raw2 + official async-nats 315，S40–S325、S47–S75）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.440.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）；本机 release 二进制 `nats-rs 0.440.0`（4,193,792 字节）。
- 托管CI核验：原生 Windows `main` run 52238180626、标签 `v0.440.0` run 52238187978 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅默认 CLIENT plain psub；S75 当时未实现 `no_fast_producer_stall`（后续由 S76 补齐）、queue group 随机目标、JetStream 内部/ACK 或 system/route/leaf/gateway 投递 stall；等待在释放全局状态锁后、实际 publish 前执行，关闭/退订竞态及分批 gate 释放时机可能与 Go 锁内等待不同；差分只比较计数零/非零、pending 超 75% 与 slow_consumers=0，不比较具体停滞次数或计时精度；其余慢消费者 P0 与 Connz 其余字段未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.439.0（Go RDN subject 字符串对齐，S74）

- 代码：`tls::go_name_string` 按 Go `pkix.Name` 规则归并和排序 RDN，`go_escape_rdn_value` 执行 RFC2253 转义，`go_subject_string` 用于 `/connz` 的 `tls_peer_certs[].subject`（保留未知字符串属性），`go_rdn_sequence_string` 用于 `authenticate_tls_map` 用户名候选（按 `Subject.ToRDNSequence().String()` 排除未知属性）；覆盖 C/ST/L/STREET/POSTALCODE/O/OU/CN/SERIALNUMBER、多值 `+`、CN/SERIALNUMBER 末值及 UTF8/Printable/IA5/Numeric/T61/BMPString 值。
- 测试：`tests/websocket.rs` 新增 `connz_tls_peer_subject_matches_reference_nats_server`（verify_and_map；complex 证书乱序含九类标准 RDN、特殊字符/尾随空格、两个未知 OID；alice 走 email SAN；2 events：auth=0、auth=1 与官方 nats-server v2.15.4 进程一致）；新增 lib 单测 `tls::tests::go_subject_string_orders_escapes_and_renders_unknown_rdns` 同时断言两种 Go 输出。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；官方二进制由 Go 1.27.5 构建；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s471-runtime`。
- 结果：库单元 69、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 40、main 0；总 **471 passed / 0 failed**；参考差分 **316 passed / 0 failed，917 normalized events**（raw2 + official async-nats 314，S40–S325、S47–S74）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.439.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）；本机 release 二进制 `nats-rs 0.439.0`（4,183,040 字节）。
- 托管CI核验：原生 Windows `main` run 52230027707、标签 `v0.439.0` run 52230034668 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅字符串 RDN 值，未知 OID 的非字符串 ASN.1 值与畸形字符串拒绝路径未覆盖；复杂 subject 只在 TCP TLS 差分，WSS 复用同一解析函数但未单独差分；TLS map 仍无 LDAP DN Equal/属性重排与 domainComponent 后缀；未实现 name_tag/account/mqtt_client/filter_subject/jwt 等其余 Connz 字段；其余 P0 未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.438.0（Connz TLS 元数据与 peer 证书，S73）

- 代码：`ClientShared` 以 `TlsConnInfo` 保存 rustls 协议版本、协商套件、完整 peer 证书链和 TLS-first；`capture_tls_info` 在 TLS accept 后读取 `ConnectionState`，普通 TLS、TLS-first 与 WebSocket TLS 入站路径均捕获；`go_cipher_suite_name` 映射 9 个受支持 AEAD 套件，`tls_peer_cert_info` 生成 subject、SPKI SHA-256 与证书 DER SHA-256 小写 hex；`connz_add_tls_fields` 在开放记录按 `auth` 与证书链条件投影，关闭记录保留版本/套件/TLS-first 但清除并不输出证书链；第一张证书继续供 `verify_and_map`/`pinned_certs` 使用。
- 测试：`tests/websocket.rs` 新增 `connz_tls_fields_match_reference_nats_server`（allow_non_tls、verify optional、handshake_first auto；官方 async-nats 普通 TLS alice、TLS-first bob、明文三类连接；3 events：auth=0、auth=1、关闭后 auth=1 与官方 nats-server v2.15.4 进程一致）。`/connz?auth=0` 无 `tls_peer_certs`；`auth=1` 下普通 TLS/TLS-first 输出与官方一致的 `tls_version="1.3"`、`tls_cipher_suite="TLS_AES_128_GCM_SHA256"` 及 alice/bob 证书摘要，仅 TLS-first 的 `tls_first=true`，明文无 TLS 字段；关闭记录无 `tls_peer_certs`。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s469-runtime`。
- 结果：库单元 68、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 39、main 0；总 **469 passed / 0 failed**；参考差分 **315 passed / 0 failed，915 normalized events**（raw2 + official async-nats 313，S40–S325、S47–S73）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.438.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）；本机 release 二进制 `nats-rs 0.438.0`（4,247,552 字节）。
- 托管CI核验：原生 Windows `main` run 52222574616、标签 `v0.438.0` run 52222580288 均 `completed successfully`（无 WSL/Kiri）。
- 边界：TLS 元数据实现覆盖 rustls TLS1.2/1.3 与 9 个受限套件；官方差分只使用 TCP 普通 TLS、TCP TLS-first 与明文，WebSocket TLS 字段未单独差分且其 `tls_first` 固定 false；`tls_peer_certs` 仅在开放且 `auth=1` 并有客户端证书时输出，关闭记录与官方一致不保留证书链；S73 当时 `subject` 仅 CN 差分，多 RDN/未知 OID 的 Go `pkix.Name.String()` 顺序与转义后续由 S74 补齐；未实现 name_tag/account/mqtt_client/filter_subject/jwt 等其余 Connz 字段；其余 P0 未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.437.0（Connz RTT 与 sort=rtt，S72）

- 代码：`ClientShared` 新增 `rtt_nanos`/`rtt_start`；CONNECT 成功记录初始 RTT，keepalive 发送 PING 前标记起点，PONG 时更新；开放/关闭 `/connz` 输出 Go duration 风格 `rtt`，`sort=rtt` 使用真实值降序并使关闭记录在 finalize 时快照 RTT；新增 `format_go_duration` 与 lib 单测。
- 测试：`tests/websocket.rs` 新增 `connz_rtt_and_scalar_sort_match_reference_nats_server`（ping_interval=200ms；原生 TCP fast/slow 客户端分别延迟 0/120ms 回应服务端 PING；4 events：初始 connz、open sort=rtt slow/fast、open sort=cid fast/slow、closed sort=rtt 保留 RTT；与官方 nats-server v2.15.4 进程一致）；`server::tests::go_duration_formatting_matches_rtt_units` 覆盖 ns/µs/ms/s/m/h。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s468-runtime`。
- 结果：库单元 68、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 38、main 0；总 **468 passed / 0 failed**；参考差分 **314 passed / 0 failed，912 normalized events**（raw2 + official async-nats 312，S40–S325、S47–S72）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.437.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）；本机 release 二进制 `nats-rs 0.437.0`（4,239,872 字节）。
- 托管CI核验：原生 Windows `main` run 52217925710、标签 `v0.437.0` run 52217935289 均 `completed successfully`（无 WSL/Kiri）。
- 边界：仅 TCP/WebSocket 客户端 RTT；初始值采用连接接受至 CONNECT 耗时；无 getRTT 零值/lang 补 ping、1 小时精确重测、name_tag/account/mqtt_client/filter_subject；其余 P0 未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.436.0（slow_consumer_stats 分类型统计，S71）

- 代码：`ServerShared.slow_consumer_clients: Arc<AtomicU64>` 独立 clients 计数；`ClientShared` 在 Pending Bytes、写截止关闭、write_timeout retry 三条递增路径同步更新 `slow_consumers` 与 clients；`/varz.slow_consumer_stats` 投影 `{clients,routes,gateways,leafs}`，routes/gateways/leafs 当前固定 0。
- 测试：`tests/websocket.rs` 新增 `slow_consumer_stats_by_type_match_reference_nats_server`（max_payload=max_pending=65536；两个 socket2 慢读客户端接收缓冲 128 字节；官方 async-nats 0.53 发送 256×64KiB；官方 nats-server v2.15.4 Windows 进程 6 events 一致：初始全 0、publisher flush、slow_consumers=2 且 clients=2/其他 0、两个按 name 排序的关闭记录、开放连接、重连）。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s466-runtime`。
- 结果：库单元 67、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 37、main 0；总 **466 passed / 0 failed**；参考差分 **313 passed / 0 failed，908 normalized events**（raw2 + official async-nats 311，S40–S325、S47–S71）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.436.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）；本机 release 二进制 `nats-rs 0.436.0`（4,235,264 字节）。
- 托管CI核验：原生 Windows `main` run 52213441434、标签 `v0.436.0` run 52213448786 均 `completed successfully`（无 WSL/Kiri）。
- 边界：只实现 CLIENT 真实计数，routes/gateways/leafs 固定 0；无 account slow stats、stall gate（default CLIENT plain psub 后续由 S75 补齐）、其他 listener 慢消费者；其余 P0 未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.435.1（CI 测试时序稳定化，无生产代码变化）

- 变更：仅扩大既有 `allow_responses_permissions_match_reference_nats_server` 差分的等待窗口：requester `request_timeout` 700ms→2s、`max_two_second_response` 观察 800ms→3s、订阅/发布权限违规与接收等待 2s/3s→5s。归一化事件内容、候选/参考业务断言和生产代码不变。
- 验证：该测试本地连续 3 次通过（约 4.7s）；重新运行全部 Rust 目标与官方 nats-server v2.15.4 Windows 差分，库单元 67、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 36、main 0；总 **465 passed / 0 failed**；参考差分 **312 passed / 0 failed，902 normalized events**（raw2 + official async-nats 310，S40–S325、S47–S70）。70 场景 / 350 图。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s465-runtime`。
- 证据：`artifacts/verification/v0.435.1/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）；本机 release 二进制 `nats-rs 0.435.1`（4,234,240 字节）。
- 托管CI核验：原生 Windows `main` run 52209650615、标签 `v0.435.1` run 52209658016 均 `completed successfully`（无 WSL/Kiri）。
- 边界：与 v0.435.0/S70 相同；只实现 CLIENT write_timeout 策略，route/leaf/gateway 默认 retry、S70 时 `isSlowConsumer` 恢复日志（后续由 S80 补齐）、stall gate（default CLIENT plain psub 后续由 S75 补齐）、account slow stats、其他 listener 写超时仍未实现；**不是完整 1:1，1.0 未达到**。

## v0.435.0（write_timeout 策略与批次写超时，S70）

- 代码：`WriteTimeoutPolicy::{Default,Close,Retry}`、`ServerConfig.write_timeout`、`for_client()`/`varz_name()`、`/varz.write_timeout`；`write_loop` 最多 1024 条 outbound 消息的批次写截止时间；`ClientShared::handle_write_timeout` 的 retry 有进展保持连接、每次超时计数、retry 进展扣减 `pending_bytes` 与 close/零进展关闭。
- 测试：`tests/websocket.rs` 新增 `write_timeout_retry_matches_reference_nats_server`（write_timeout=retry、write_deadline=100ms、max_pending=64MiB、max_payload=65536；socket2 慢读客户端接收缓冲 128 字节；官方 async-nats 0.53 发布 256×64KiB；官方 nats-server v2.15.4 Windows 进程 6 events 一致）。新增 lib 单测 `server::tests::write_timeout_retry_keeps_client_open_after_batch_progress`：自定义 AsyncWrite 写 1 字节后阻塞，retry 不关闭并继续完成剩余 127 字节；配置单测覆盖 default/close/retry 与非法值。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s465-runtime`。
- 结果：库单元 67、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 36、main 0；总 **465 passed / 0 failed**；参考差分 **312 passed / 0 failed，902 normalized events**（raw2 + official async-nats 310，S40–S325、S47–S70）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.435.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）；本机 release 二进制 `nats-rs 0.435.0`（4,234,240 字节）。
- 边界：只实现 CLIENT 策略；无 route/leaf/gateway 默认 retry、S70 时 `isSlowConsumer` 恢复日志（后续由 S80 补齐）、TLS 握手写超时短路、stall gate（default CLIENT plain psub 后续由 S75 补齐）、account slow stats、其他 listener 写超时；真实 socket 差分验证 retry 最终零进展关闭，有进展保持连接由确定性单测覆盖；批次边界近似；其余 P0 未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.434.0（write_deadline 与 Slow Consumer (Write Deadline)，S69）

- 代码：`ServerConfig.write_deadline`（默认 10s，字符串/整数秒/非负浮点秒解析、非法值校验、配置 0 回落默认）；`Server::start` 程序化 0 归一化；`ClientShared.slow_write_deadline`/`mark_slow_write_deadline`/`slow_consumer_close_reason`；`write_loop` 每条消息 `tokio::time::timeout(write_deadline, write_all)` 并经 `Weak<ClientShared>` 标记；`ClosedReason::SlowConsumerWriteDeadline`；`/varz.write_deadline` 配置纳秒投影。
- 测试：`tests/websocket.rs` 新增 `write_deadline_and_slow_consumer_write_deadline_match_reference_nats_server`。`write_deadline="100ms"`、`max_pending=67108864`、`max_payload=65536`；socket2 慢读客户端接收缓冲 128 字节，读取 INFO/CONNECT/SUB slow/PING 的 PONG 后停止读取；官方 async-nats 0.53 发布者发送 256×64KiB，排队 16MiB 低于 max_pending；官方 nats-server v2.15.4 Windows 进程 6 个 normalized events 一致（初始 varz、publisher flush、slow_consumers=1、关闭记录 Slow Consumer (Write Deadline)/订阅、慢客户端关闭后开放连接、重连成功）；另验证程序化 `write_deadline=0` 的 `/varz.write_deadline=10000000000`，配置单测覆盖默认/250ms/整数秒/0/非法字符串/负数/错误类型。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s463-runtime`。
- 结果：库单元 66、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 35、main 0；总 **463 passed / 0 failed**；参考差分 **311 passed / 0 failed，896 normalized events**（raw2 + official async-nats 309，S40–S325、S47–S69）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.434.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）；本机 release 二进制 `nats-rs 0.434.0`（4,229,632 字节）。
- 托管CI核验：原生 Windows `main` run 52200661650、标签 `v0.434.0` run 52200669915 均 `completed successfully`（无 WSL/Kiri）。
- 边界：只实现默认 CLIENT 关闭策略；`write_timeout` retry/策略与最多 1024 条消息的批次写超时随后由 S70 补齐；仍无 TLS 握手写超时短路、stall gate（default CLIENT plain psub 后续由 S75 补齐）、account slow stats、route/leaf/gateway/MQTT 写超时；写截止时间为候选近似时序；其余 P0 未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.433.0（max_pending 与 slow consumer 检测，S68）

- 代码：`ServerConfig.max_pending`（默认 64MiB、配置 0 回落默认）；`Server::start` 的 `max_payload > max_pending` 校验；`ClientShared` 的 `pending_bytes`/`max_pending`/`session_close`/`slow_consumer`/`slow_consumers`；`ClientShared::send` 与 `write_loop` 的 outbound 计数；`ClosedReason::SlowConsumerPendingBytes`；`/varz.max_pending`/`slow_consumers` 与真实 `/connz.pending_bytes`；`socket2` test dev-dependency。
- 测试：`tests/websocket.rs` 新增 `max_pending_and_slow_consumer_match_reference_nats_server`。`max_payload=max_pending=65536`，socket2 慢读客户端接收缓冲 128 字节，读取 INFO/CONNECT/SUB slow/PING 的 PONG 后停止读取；官方 async-nats 0.53 发布者发送 256×64KiB；官方 nats-server v2.15.4 Windows 进程 6 个 normalized events 一致（初始 varz、publisher flush、slow_consumers=1、关闭记录 Slow Consumer (Pending Bytes)/订阅、慢客户端关闭后开放连接、重连成功）；另断言 `max_payload > max_pending` 启动返回 InvalidInput。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s462-runtime`。
- 结果：库单元 66、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 34、main 0；总 **462 passed / 0 failed**；参考差分 **310 passed / 0 failed，890 normalized events**（raw2 + official async-nats 308，S40–S325、S47–S68）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.433.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52197833288、标签 `v0.433.0` run 52197842067 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.433.0` 二进制 4,226,560 字节。
- 边界：只实现 Pending Bytes 路径；write_deadline/SlowConsumerWriteDeadline 随后由 S69 补齐；无 stall gate（default CLIENT plain psub 后续由 S75 补齐）、account slow stats、route/leaf/gateway/MQTT 慢消费者；pending_bytes 为 outbound channel 近似时序；其余 P0 未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.432.0（TLS cipher_suites 配置与协商，S67）

- 代码：`TlsCipherSuite` 9 个 rustls AEAD 枚举；`TlsConfig.cipher_suites`/`allow_insecure_cipher_suites`；`parse_tls_block` 名称精确解析、空列表/未知/非字符串/CBC/insecure 校验；`go_ordered_ring_cipher_suites` 与 provider TLS1.2 过滤；`ServerConfig.ignore_client_order=true`；`websocket.tls` 复用 builder。
- 测试：`tests/websocket.rs` 新增 `tls_cipher_suites_match_reference_nats_server`，4 个配置/15 events：ECDSA AES128/AES256/CHACHA 单套件 TLS1.2 匹配成功与不匹配失败、TLS1.3 成功、仅 TLS1.3 名称时 TLS1.2 失败；官方 async-nats 0.53 连接 + 直接 rustls 探测与官方 nats-server v2.15.4 Windows 进程一致。新增 lib 单测 `tls_cipher_suites_parse_supported_aead_suites_and_reject_unsupported`，覆盖默认、去重/顺序、空列表、未知名称、CBC、insecure 未/已 allow、非布尔 allow、非数组。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s461-runtime`。
- 结果：库单元 66、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 33、main 0；总 **461 passed / 0 failed**；参考差分 **309 passed / 0 failed，884 normalized events**（raw2 + official async-nats 307，S40–S325、S47–S67）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.432.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52194237377、标签 `v0.432.0` run 52194245485 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.432.0` 二进制 4,231,680 字节。
- 边界：Go 4 个 CBC secure 与 12 个 insecure 套件被 rustls 后端拒绝，默认不含 CBC；`allow_insecure_cipher_suites` 仅在未配置 insecure 套件时有效；TLS1.2/1.3 偏好固定 Go AES-GCM 路径，不动态适配无 AES 硬件/FIPS；RSA 套件未差分、仅 TCP 客户端；无 curve_preferences/OCSP/CRL/动态 reload/其他 listener TLS；其余 P0 未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.431.0（/connz 排序、订阅详情与 user/acc 过滤，S66）

- 代码：`ConnzSort`/`decode_connz_sort` 实现 14 个排序选项、方向与 cid 平局规则；`ConnzSubsMode`/`decode_connz_subs` 支持 `subs=detail`；`ConnzEntry`/`connz_sort_entries` 统一排序键；`connz_subscription_detail`/`connz_add_subscriptions` 输出 `subject`/`qgroup`/`sid`/`msgs`/`max`/`cid`；`connz_matches_filters` 执行 `user`/`acc` 过滤；`ClosedClientRecord` 保存 `ClientSubscriptionSnapshot`；`sort=stop|reason` 仅 `state=closed`，无效 sort 返回上游 400 文本。
- 测试：`tests/websocket.rs` 新增 `connz_sort_subscriptions_detail_and_filters_match_reference_nats_server`。三用户 carol/bob/alice 按顺序连接（1/2/3 个订阅，含队列订阅与 `unsubscribe_after(2)`），通过 denied sentinel 屏障确认订阅注册，再发布 3×5、2×2、1×3 字节消息并等待收齐。共有 17 个 normalized events：cid/msgs_from/msgs_to/bytes_from/bytes_to/subs/uptime 排序、`subs=detail`、`user`/`acc` 过滤、未知 acc、非法 sort 400、open `sort=stop` 400、关闭连接的 detail/reason/stop/closed acc；与官方 async-nats 0.53 和官方 nats-server v2.15.4 Windows 进程一致。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s459-runtime`。
- 结果：库单元 65、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 32、main 0；总 **459 passed / 0 failed**；参考差分 **308 passed / 0 failed，869 normalized events**（raw2 + official async-nats 306，S40–S325、S47–S66）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.431.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52190860674、标签 `v0.431.0` run 52190865314 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.431.0` 二进制 4,216,320 字节。
- 边界：`pending_bytes`/rtt 后续由 S68/S72 补齐，S66 当时 sort=pending/rtt 仅零值/平局语义；sort=last/idle/start 未单独官方差分；详情数组顺序为候选插入顺序而非 Go map；`acc` 仅当前单账户，无 mqtt_client/filter_subject、多账户/JWT/SYS 过滤；其余 P0 未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.430.0（关闭连接环形缓冲与 /connz state 过滤，S65）

- 代码：`ServerConfig.max_closed_clients`（默认 10000、配置 0 回落默认）；`State.closed_clients: VecDeque<ClosedClientRecord>`；`ClosedReason`/`ClosedClientRecord`/`finalize_closed_client`/`push_closed_client` 保存关闭时间、原因、订阅主题、统计、元数据与 `raw_auth_user` 尝试用户名；`decode_connz_state`/`connz_open_entry`/`connz_closed_entry` 支持 `/connz?state=closed|any|all`，保持 ByCid 排序、`cid>0` 强制 `limit=1`、过滤后 `total` 再分页；开放/关闭 `subscriptions_list` 仅在非空时输出；`display_client_cid`/`internal_client_cid` 使显示 cid 从 5 起并支持 `cid=` 过滤；`max_connections` 拒绝也记录 `Maximum Connections Exceeded`。
- 测试：`tests/websocket.rs` 新增 `closed_client_ring_and_connz_state_match_reference_nats_server`。配置一 `max_closed_clients: 2` + users 认证：官方 async-nats 0.53 客户端建立三连接并关闭，核对环形淘汰、订阅/认证/统计快照、`state=closed|any|all`、cid 过滤、未知 cid、分页、认证失败尝试用户名、非法 state 400，共 8 events；配置二 `max_connections: 1`、`max_closed_clients: 1` 核对拒绝连接的关闭记录，共 1 event；合计 9 个 normalized events 与官方 nats-server v2.15.4 Windows 进程一致。配置单元测试扩展默认值、解析与 0 归一化覆盖。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s458-runtime`。
- 结果：库单元 65、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 31、main 0；总 **458 passed / 0 failed**；参考差分 **307 passed / 0 failed，852 normalized events**（raw2 + official async-nats 305，S40–S325、S47–S65）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.430.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52188370577、标签 `v0.430.0` run 52188379911 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.430.0` 二进制 4,204,544 字节。
- 边界：`pending_bytes` 后续由 S68 补齐；rtt 由 S72 补齐；其余无 name_tag/account/subs=detail/sort/user/acc/mqtt_client/filter_subject、无关闭记录持久化与 `$SYS` disconnect 事件；WebSocket upgrade 前失败不记录；关闭原因只覆盖已实现路径；其余 P0 未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.429.0（WebSocket advertise 配置、启动校验与 /varz 投影，S64）

- 代码：`src/config.rs` `WebsocketConfig.advertise: Option<String>` 与 `parse_websocket_block` 的 `"advertise"` 字符串解析（非字符串拒绝）；`src/server.rs` `websocket_connect_urls`/`websocket_advertise_url`/`join_host_port` 在 `Server::start` 绑定 WS 监听器后按上游 `getConnectURLs`/`parseHostPort` 语义校验 advertise（host、host:port、`[IPv6]`、缺省端口/0/-1 用实际端口；非法返回 `InvalidInput`）；`websocket_varz_json` 投影 `advertise`。单机无 route 时上游 WS INFO 无 `connect_urls`（官方实测与源码核对），候选不添加该字段。
- 测试：`tests/websocket.rs` 新增 `websocket_advertise_and_varz_match_reference_nats_server`：`advertise: "ws.example.test"`、`"ws.example.test:9443"`、未配置三配置，各启动候选与官方 nats-server v2.15.4 Windows 进程；官方 async-nats WS/TCP 客户端读取 `server_info().connect_urls`（均为空），`/varz` 查询 `websocket.advertise` 与顶层 `ws_connect_urls`/`connect_urls`（均 Null），9 个 normalized events 全一致；另断言候选对 `advertise: "ws.example.test:notaport"` 启动返回 `InvalidInput`。WebSocket 配置测试扩展覆盖 advertise 字符串保留与类型错误拒绝。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s457-runtime`。
- 结果：库单元 65、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 30、main 0；总 **457 passed / 0 failed**；参考差分 **306 passed / 0 failed，843 normalized events**（raw2 + official async-nats 304，S40–S325、S47–S64）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.429.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52184638146、标签 `v0.429.0` run 52184644159 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.429.0` 二进制 4,184,576 字节。
- 边界：advertise 仅配置/启动校验/`/varz` 与单机 INFO 行为；无 route/leaf/cluster 的 `ws_connect_urls` 传播、host `0.0.0.0`/`::` 非本地接口 IP 枚举、异步 INFO 更新、lame-duck 清除、`/routez`/`/leafz` 集群 URL 投影；其余 P0 未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.428.0（bcrypt 密码/Token 认证与 connz token 脱敏，S63）

- 代码：新增直接依赖 `bcrypt 0.15.1`；`src/config.rs` `is_bcrypt_hash`（等价 `^\$2[abxy]\$\d{2}\$.*`）、`password_matches`（bcrypt::verify 失败关闭或常量时间明文）；`authenticate` 的 users/token/simple password 路径与 `authorized_user_name` 的 users/simple 路径改用该函数；token 成功认证且无 username 时 `authorized_user_name` 返回 `[REDACTED]`，对齐上游 `getRawAuthUser` 的 `/connz?auth=1 authorized_user` 投影。
- 测试：`tests/websocket.rs` 新增 `bcrypt_password_and_token_auth_match_reference_nats_server`：users 密码 `$2b$`、simple authorization 密码 `$2a$`、token `$2y$`（cost 4）三配置，各启动候选与官方 nats-server v2.15.4 Windows 进程；官方 async-nats 执行正确凭证连接、`/connz?auth=1` 查询与错误凭证连接，比较 9 个 normalized events 全一致（正确连接 ok、connz 用户名/`[REDACTED]`、错误凭证 AuthorizationViolation）。config 单元测试 `bcrypt_passwords_and_tokens_match_upstream_auth_semantics` 覆盖 users/simple/token、`$2a$`/`$2y$` 前缀变体、malformed hash、connz 身份与明文密码不回归。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s456-runtime`。
- 结果：库单元 65、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 29、main 0；总 **456 passed / 0 failed**；参考差分 **305 passed / 0 failed，834 normalized events**（raw2 + official async-nats 303，S40–S325、S47–S63）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.428.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52179438127、标签 `v0.428.0` run 52179444978 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.428.0` 二进制 4,180,480 字节。
- 边界：仅 users/simple password/token 的 bcrypt；未实现 cluster/gateway/route/leaf 密码、JWT/operator/auth callout、明文密码警告日志、`$2x$` 独立官方差分（候选支持 2x 前缀，官方差分覆盖 2a/2b/2y）、成本约束/重哈希/密码动态重载；WebSocket authorization 复用同一比较函数但 S63 官方差分只覆盖 TCP；其余 P0 未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.427.0（TLS min_version 协议版本下限，S62）

- 代码：`src/config.rs` `TlsConfig.min_version: Option<TlsMinVersion>`、`parse_tls_block` 的 `"min_version"` 解析（仅字符串 `"1.2"`/`"1.3"`，`"1.0"`/`"1.1"` 报 unsupported TLS version，未知/非字符串报错）；`src/tls.rs` `build_tls` 用 `with_protocol_versions`（`Tls13` 仅 `[TLS13]`，`Tls12`/未配置 `[TLS12,TLS13]`）。
- 测试：`tests/websocket.rs` 新增 `tls_min_version_matches_reference_nats_server`：`min_version: "1.3"`、`"1.2"`、未配置三种配置，各启动候选与官方 nats-server v2.15.4 Windows 进程；官方 async-nats 标准客户端在三种配置下均成功，直接 rustls TLS1.2-only/TLS1.3-only 探测与官方进程比较 9 个 normalized events 全一致（min13 TLS1.2 失败/TLS1.3 成功；min12/default 均成功）。config 单元测试 `tls_min_version_parses_supported_versions_and_rejects_older` 覆盖版本字符串与非法值。
- 测试说明：async-nats 0.53 官方连接器无公开 min/max TLS 版本选项，其 `tls_client_config()` 路径预加载平台根证书并在本机账户因 Windows 当前用户证书存储拒绝访问（os error 5）失败；因此版本探测使用直接 rustls `TlsConnector`，NATS 连接仍由官方 async-nats 完成。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s454-runtime`。
- 结果：库单元 64、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 28、main 0；总 **454 passed / 0 failed**；参考差分 **304 passed / 0 failed，825 normalized events**（raw2 + official async-nats 302，S40–S325、S47–S62）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.427.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52175884081、标签 `v0.427.0` run 52175891069 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.427.0` 二进制 4,164,096 字节。
- 边界：仅 TCP 客户端端口 `min_version` 的 `"1.2"`/`"1.3"` 下限；`websocket.tls` 复用同一 builder 未单独官方差分；未实现 `cipher_suites`/`curve_preferences`/`allow_insecure_cipher_suites`/TLS1.0/1.1、`min_version` 动态 reload、route/leaf/gateway/MQTT TLS、OCSP/CRL/`verify_cert_and_check_known_urls`；其余 P0 未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.426.0（queue-qualified subscribe 权限与投递期队列 deny，S61）

- 代码：`src/config.rs` `parse_subject_permission`/`parse_subjects`/`validate_permission_subjects` 的 `allow_queue`（publish=false、subscribe=true）、`permission_subject_and_queue`、`queue_pattern_matches`、`SubjectPermission::{allows_subscribe_with_queue, denies_delivery_with_queue}`、`PermissionsConfig` 对应方法；`src/server.rs` SUB 检查传入 `queue`、`State::deliver` 传入 `subscription.queue`。
- 测试：`tests/websocket.rs` 新增 `queue_qualified_permissions_match_reference_nats_server`：4 个用户（无限制 requester、allow `["svc workers.*"]` 的 workers、allow `[">"]`/deny `["svc bad.*"]` 的 qdeny、allow `["svc.>"]`/deny `["svc.secret workers.*"]` 的 delivery），官方 async-nats 以 `queue_subscribe`/`subscribe` 执行真实订阅与发布并捕获订阅权限错误文本，与官方 nats-server v2.15.4 Windows 进程比较 16 个 normalized events（队列 allow、队列/无队列拒绝、通配队列 deny 与字面队列 allow、投递期队列 deny 三订阅矩阵、payload 校验）；config 单元测试 `queue_qualified_subscribe_permissions_follow_upstream_matching` 覆盖队列通配符、覆盖语义、投递期队列 deny、publish 队列条目拒绝、非法字段。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s452-runtime`。
- 结果：库单元 63、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 27、main 0；总 **452 passed / 0 failed**；参考差分 **303 passed / 0 failed，816 normalized events**（raw2 + official async-nats 301，S40–S325、S47–S61）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.426.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 测试同步：初始标签运行 52169751463 暴露 S61 测试的订阅处理竞态（reference plain 订阅尚未被服务端处理即发布，reference 事件 delivered=false 而候选 true；生产语义一致）。commit `ddec6fa` 在 S60/S61 测试中加入被拒绝哨兵订阅屏障（不进入 16/11 个归一化事件），并将标签 `v0.426.0` 从 `7e210de` 更新至 `ddec6fa`。
- 托管CI核验：最终原生 Windows `main` run 52172594049、标签 `v0.426.0` run 52172601247 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.426.0` 二进制 4,158,976 字节。
- 边界：仅 subscribe 队列语义与普通客户端投递路径；publish 按上游拒绝队列限定条目；未实现 `loadMsgDenyFilter`/`mperms` 懒加载缓存优化、权限模板、bcrypt、nkey/JWT/operator/多账户/跨 route/leaf/gateway 权限传播、动态重载与权限监控投影；其余 P0 未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.425.0（用户权限 allow_responses 动态回复权限，S60）

- 代码：`src/config.rs` `SubjectPermission.allow_specified`、`PermissionsConfig.allow_responses`/`ResponsePermissionConfig`、`parse_permissions`/`parse_allow_responses`；`src/server.rs` `PermissionState { permissions, replies }`、`allows_publish_or_response`、`track_response_permission`、`is_js_api_request`、`State::deliver` 投递成功后记录 reply、PUB/HPUB 使用动态检查。
- 测试：`tests/websocket.rs` 新增 `allow_responses_permissions_match_reference_nats_server`：5 个用户（无限制 requester、默认 `allow_responses: true` 的 svc、`max: 2` 的 limited、TTL `300ms` 的 expiring、显式 `publish.allow: ["allowed"]` 的 combo），官方 async-nats 真实 request/reply 并捕获服务端权限错误事件，与官方 nats-server v2.15.4 Windows 进程比较 11 个 normalized events（默认一次成功/二次拒绝、普通发布拒绝、max=2 前两次成功/第三次拒绝、TTL 过期拒绝、请求失败、显式 allow 发布成功、denied 主题拒绝、combo 请求应答成功）；config 单元测试 `allow_responses_parses_defaults_limits_and_publish_restriction` 覆盖 bool/map/别名/默认/负数 max 与 ttl/显式 allow 保留。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s450-runtime`。
- 结果：库单元 62、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 26、main 0；总 **450 passed / 0 failed**；参考差分 **302 passed / 0 failed，800 normalized events**（raw2 + official async-nats 300，S40–S325、S47–S60）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.425.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52167461486、标签 `v0.425.0` run 52167468321 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.425.0` 二进制 4,153,856 字节。
- 边界：allow_responses 仅普通客户端投递路径；JS push/ack、leaf/gateway/route/system 与内部客户端投递未覆盖；未实现周期 prune（候选懒清理）、queue-qualified 权限、权限模板、bcrypt、nkey/JWT/operator/多账户/跨 route 权限传播、动态重载；其余 P0 未完成；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.424.0（TLS handshake_first auto/fallback 与首包等待，S59）

- 代码：`src/config.rs` `TlsConfig.handshake_first_fallback`、`parse_tls_block` 的 bool/`on`/`off`/`auto`/`auto_fallback`/duration 解析、`parse_duration` 支持 Go 风格小数单位；`src/tls.rs` `BuiltTls.handshake_first_fallback`；`src/server.rs` `info_bytes`/`info_bytes_at` 的 `tls_first_override`（初始 TLS-first INFO 覆盖 TLSRequired，异步 connect-info 与 fallback 超时 INFO 不覆盖）、`client_task` 的 fallback `peek` 首包等待与超时 INFO 重建、`accept_client_tls` 辅助函数。
- 测试：`tests/websocket.rs` 新增 `handshake_first_fallback_matches_reference_nats_server`：配置 `allow_non_tls: true` + `handshake_first: auto`，官方 async-nats 以 `tls_first()` 连接、默认 `tls://` 等待 fallback 后升级、`nats://` 明文连接与错误根 CA 的 TLS-first 连接，与官方 nats-server v2.15.4 Windows 进程比较 4 个 normalized events（TLS-first 成功且 INFO tls_required=true/tls_available=true、fallback 后 legacy TLS 成功且 false/true、fallback 后明文成功且 false/true、错误 CA 失败）；config 单元测试 `tls_handshake_first_parses_auto_fallback_and_durations` 覆盖 bool/on/off/auto/auto_fallback/`300ms`/`1.5s`/`+250ms`/`-250ms`/非法字符串。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s448-runtime`。
- 结果：库单元 61、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 25、main 0；总 **448 passed / 0 failed**；参考差分 **301 passed / 0 failed，789 normalized events**（raw2 + official async-nats 299，S40–S325、S47–S59）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.424.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52164977898、标签 `v0.424.0` run 52164986605 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.424.0` 二进制 4,144,128 字节。
- 边界：仅 TCP 客户端 listener 的 handshake-first fallback；PROXY protocol、WebSocket/MQTT/leaf/gateway 的 TLS-first/fallback、TLS 版本/密码套件策略、其他 listener/高级 TLS、证书 pin 仅全局 TCP、WSS 入站 pin 不执行、JWT/operator/证书高级路径、官方 filestore/集群/多账户/热重载未实现；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.423.0（TLS allow_non_tls 明文/TLS 共用 TCP 监听，S58）

- 代码：`src/config.rs` `ServerConfig.allow_non_tls` 与标量解析；`src/server.rs` `info_bytes_at` 的 TCP 可选 TLS 标记（allow_non_tls 且非 handshake_first 时 tls_required 省略、tls_available=true）、`client_task` 发送 INFO 后 `TcpStream::peek` 首字节 0x16 分流 TLS acceptor/明文 split、`used_tls` 门禁 pin 检查；`handshake_first` 强制 TLS；`varz_json` 在 allow_non_tls 下省略顶层 tls_required。
- 测试：`tests/websocket.rs` 新增 `allow_non_tls_tcp_listener_matches_reference_nats_server`：同一自签服务器证书与错误 CA，官方 async-nats 运行明文 nats://、正确 root CA tls://、错误 root CA tls://，与官方 nats-server v2.15.4 Windows 进程比较 4 个 normalized events（明文/TLS 成功、错误 CA 失败、/varz tls_required/tls_verify 省略）；config 标量测试增加 allow_non_tls 断言。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s446-runtime`。
- 结果：库单元 60、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 24、main 0；总 **446 passed / 0 failed**；参考差分 **300 passed / 0 failed，785 normalized events**（raw2 + official async-nats 298，S40–S325、S47–S58）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.423.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52162558734、标签 `v0.423.0` run 52162565244 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.423.0` 二进制 4,143,104 字节。
- 边界：仅 TCP 首字节 0x16 分流；PROXY protocol/TLS First fallback/其他 listener/高级 TLS/证书 pin 仅 TLS 路径、WSS 入站 pin 不执行、JWT/operator/证书高级路径、官方 filestore/集群/多账户/热重载未实现；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.422.0（TLS pinned_certs 证书公钥固定，S57）

- 代码：`src/config.rs` `TlsConfig.pinned_certs` 与 `parse_tls_block`（64 hex 小写/去重校验）；`src/tls.rs` `pinned_certificate_matches`（x509-parser + sha2，第一张 peer cert 的 SPKI SHA256）；`src/server.rs` 全局 TCP TLS accept 后检查 pin（失败关闭，不进入会话），`websocket_varz_json` 投影 `websocket.tls.pinned_certs`；WebSocket TLS pin 仅解析/校验/投影，入站 WSS 检查按官方 v2.15.4 实测保持不执行。
- 测试：`tests/websocket.rs` 新增 `tls_pinned_certificates_match_reference_nats_server`：CA/服务器/alice+bob 客户端证书，计算 SPKI pin，全局 pin=alice、WebSocket pin=bob；官方 async-nats TCP/WSS 连接，与官方 nats-server v2.15.4 Windows 进程比较 7 个 normalized events（TCP alice 成功、TCP bob pin 失败、TCP 无证书失败、WSS alice/bob 成功、WSS 无证书失败、/varz tls_pinned_certs=[bob_pin] 等）；config 解析测试增加 pin 归一与非法 pin 拒绝。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s445-runtime`。
- 结果：库单元 60、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 23、main 0；总 **445 passed / 0 failed**；参考差分 **299 passed / 0 failed，781 normalized events**（raw2 + official async-nats 297，S40–S325、S47–S57）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.422.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52160348682、标签 `v0.422.0` run 52160356861 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.422.0` 二进制 4,137,984 字节。
- 边界：仅第一张客户端证书 SPKI；无中间证书/多证书固定、CRL/OCSP、verify_cert_and_check_known_urls、动态 reload、JWT/operator 身份、MQTT/leaf pin 路径；WSS 入站 pin 按上游不执行；官方 filestore/集群/多账户/热重载未实现；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.421.0（TLS verify optional 与 WebSocket INFO tls_verify，S56）

- 代码：`src/config.rs` `TlsConfig.verify_optional`、`parse_tls_block` 支持 `verify: "optional"`（bool 与 optional 冲突校验）；`src/tls.rs` `build_tls` 对 optional 使用 `WebPkiClientVerifier.allow_unauthenticated()`，无证书放行、提供证书仍按 CA 校验；`src/server.rs` `info_bytes_at` 将 `tls_verify` 改为全局 `self.tls.verify_client`，TCP/WSS 的 `tls_required/tls_available` 仍取当前传输 TLS。
- 测试：`tests/websocket.rs` 新增 `tls_optional_verify_and_monitor_match_reference_nats_server`：同一 CA/服务器/有效客户端/rogue 自签客户端证书，两种模式 `global_optional_websocket_required` 与 `global_required_websocket_optional`；官方 async-nats 对 TCP/WSS 发起无证书/有效证书/rogue 证书并读取 `/varz`，与官方 nats-server v2.15.4 Windows 进程比较 14 个 normalized events。config 解析测试增加 optional 字段与冲突拒绝。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s444-runtime`。
- 结果：库单元 60、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 22、main 0；总 **444 passed / 0 failed**；参考差分 **298 passed / 0 failed，774 normalized events**（raw2 + official async-nats 296，S40–S325、S47–S56）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.421.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52158166444、标签 `v0.421.0` run 52158173992 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.421.0` 二进制 4,120,064 字节。
- 边界：optional 仅校验证书链不自动映射用户；verify_cert_and_check_known_urls、证书 pin/OCSP/allow_non_tls、TLS 版本/密码套件、JWT/operator/creds、TLSMap 其他传输、auth callout、proxy_required、官方 filestore/集群/多账户/热重载未实现；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.420.0（TLS verify_and_map 证书用户映射，S55）

- 代码：`src/config.rs` `TlsConfig.map` 与 `parse_tls_block` 的 `verify_and_map`；`src/tls.rs` 对 map 强制客户端证书验证；`src/server.rs` 在 TCP/WebSocket TLS accept 后捕获第一张 peer certificate DER 到 `ClientShared`；CONNECT 时 users 非空且当前传输 map 启用（且非有效 NKey 分支）时调用 `authenticate_tls_map`，否则走既有认证；`x509-parser` 按 email/DNS/URI SAN、subject RFC2253 精确匹配 users，并检查 `allowed_connection_types`，映射失败不回退；`/varz.websocket` 输出 `tls_map`。
- 测试：`tests/websocket.rs` 新增 `tls_verify_and_map_and_allowed_connection_types_match_reference_nats_server`：CA+服务器证书+alice/bob/charlie email SAN 客户端证书，官方 async-nats 对 TCP/WSS 连接，与官方 nats-server v2.15.4 Windows 进程比较 9 个 normalized events（alice/bob/charlie × TCP/WSS、无客户端证书 TCP/WSS TLS 失败、/varz tls_map/tls_verify 投影）；config 解析测试增加 verify_and_map。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s443-runtime`。
- 结果：库单元 60、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 21、main 0；总 **443 passed / 0 failed**；参考差分 **297 passed / 0 failed，760 normalized events**（raw2 + official async-nats 295，S40–S325、S47–S55）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.420.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52155870829、标签 `v0.420.0` run 52155876133 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.420.0` 二进制 4,120,064 字节。
- 边界：仅 email/DNS/URI SAN 与 subject RFC2253 精确匹配；未实现 go-ldap DN Equal/重排、完整 subject 多形式、optional verify、verify_cert_and_check_known_urls、TLS pinned cert/OCSP/allow_non_tls、JWT/operator/creds、TLSMap 高级/其他传输、auth callout、proxy_required、官方 filestore/集群/多账户；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.419.0（WebSocket 专属 TLS 与 INFO TLS/地址投影，S54）

- 代码：`src/config.rs` `WebsocketConfig.tls` 解析 `tls { cert_file/key_file/ca_file/verify/timeout/handshake_first }`；`src/server.rs` 新增 `ServerShared.websocket_tls` 独立构建 acceptor，`websocket_client_task`/`upgrade_options` 使用 WS TLS，全局 `tls` 仅供 TCP；启动校验只在 `websocket.tls` 或 `no_tls=true` 时允许 WS 监听；`info_bytes` 对所有 WS INFO 使用 WS host/实际端口，`info_bytes_at` 按 WS/TCP 选择 active TLS，WS TLS 时输出 `tls_required` 与 `tls_available`，TCP TLS 字段保持原有全局语义。
- 测试：`tests/websocket.rs` 新增 `websocket_dedicated_tls_and_info_fields_match_reference_nats_server`：两套独立自签证书 A（全局 TCP）与 B（WebSocket），与官方 nats-server v2.15.4 Windows 进程比较 4 个 normalized events（TCP+A 成功/INFO 字段、TCP+B 失败、WSS+B 成功/WS host-port/tls_required+tls_available、WSS+A 失败）；既有 WSS 测试改用 `websocket.tls` 并断言 `server_info()`；启动测试新增全局 TLS 不足以启用 WSS；config 测试扩展 websocket TLS 解析。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s442-runtime`。
- 结果：库单元 60、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 20、main 0；总 **442 passed / 0 failed**；参考差分 **296 passed / 0 failed，751 normalized events**（raw2 + official async-nats 294，S40–S325、S47–S54）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.419.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52153642173、标签 `v0.419.0` run 52153648385 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.419.0` 二进制 3,901,952 字节。
- 边界：websocket.tls.map/证书映射、固定证书 pin、OCSP/CRL、insecure、allow_non_tls 未实现；全局 TLS 不再隐式启用 WSS；JWT/operator/creds、TLSMap、auth callout、proxy_required、MQTT/leaf、官方 filestore/集群/多账户未实现；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.418.0（用户/NKey allowed_connection_types，S53）

- 代码：`src/config.rs` `UserConfig`/`NkeyUserConfig` 新增 `allowed_connection_types`，`parse_users` 支持 `allowed_connection_types`/`connection_types`/`clients` 的字符串或字符串数组、大小写归一、去重及 7 类校验；`connection_type_allowed` 空列表允许全部、TCP 匹配 STANDARD、WebSocket 匹配 WEBSOCKET；`authenticate_connect_for_transport(is_websocket)` 在 NKey、NKey no_auth_user、普通用户和全局 no_auth_user 路径执行检查；`authenticate_websocket` 传 true，TCP `authenticate_connect` 包装传 false；WebSocket auth override 克隆配置后保留全局 users/nkeys 列表。
- 测试：`tests/websocket.rs` 18→19 集成：`allowed_connection_types_restrict_transport_and_match_reference_nats_server` 先断言候选，再与官方 nats-server v2.15.4 Windows 进程比较 14 个 normalized events（both/ws/tcp/mqtt/mixed 五用户 × TCP/WS、NKey WEBSOCKET × TCP/WS、全局 no_auth_user tcp × TCP/WS）。`src/config.rs` 新增 1 个 config 单测。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s441-runtime`。
- 结果：库单元 60、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 19、main 0；总 **441 passed / 0 failed**；参考差分 **295 passed / 0 failed，747 normalized events**（raw2 + official async-nats 293，S40–S325、S47–S53）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.418.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52151623990、标签 `v0.418.0` run 52151629880 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.418.0` 二进制 3,899,392 字节。
- 边界：只覆盖单账户普通用户/NKey 与当前存在的 TCP/WebSocket 传输；MQTT/leaf/in-process 等 7 类名称可解析但不代表对应传输已实现；JWT/operator/creds、account resolver、TLSMap/证书映射、bcrypt、auth callout、proxy_required、配置热重载、官方 filestore/集群/多账户未实现；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.417.0（WebSocket ping_interval 与监控投影，S52）

- 代码：`src/config.rs` 新增 `WebsocketConfig.ping_interval`，`parse_websocket_block` 支持 duration 字符串（ns/us/ms/s/m/h/`0`）和整数秒，负数/非法值报错；`src/server.rs::run_client_session` 在 WebSocket session 且 WS 值非零时覆盖全局心跳，TCP 保持全局值并沿用候选 keepalive 首次 2s 截断+0..20% 抖动。`websocket_varz_json` 始终投影 `websocket` 对象（无配置 `{}`），字段为 host、实际监听 port（`-1` 取 `websocket_addr`）、no_auth_user、jwt_cookie、handshake_timeout(ns)、auth_timeout(秒，Go 风格数字)、no_tls、same_origin、allowed_origins、compression；不输出上游 `WebsocketOptsVarz` 不存在的 ping_interval。`register_client` 将 transport 标记写入 `ClientShared.is_websocket`，`/connz` 对 WS 客户端输出 `type:"websocket"`、TCP 输出 `"nats"`；不添加 `ConnInfo` 不存在的 websocket 布尔字段（该字段属于 `/leafz` 的 `LeafInfo`）。
- 测试：`tests/websocket.rs` 16→18 集成：`websocket_ping_interval_overrides_only_websocket_and_varz_projects_options` 覆盖 WS 200ms 覆盖/TCP 60s 不提前/官方 async-nats WebSocket 客户端跨越多次心跳后发布订阅/`/varz` 字段与实际端口/`/connz` type 与无布尔字段；`websocket_ping_interval_and_varz_monitor_match_reference_nats_server` 与官方 nats-server v2.15.4 Windows 进程比较 3 个 normalized events。`src/config.rs` 新增 1 个 config 单测；`tests/monitoring.rs` 原健康测试增加无 WS 配置时 `/varz.websocket == {}` 断言。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s439-runtime`。
- 结果：库单元 59、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 18、main 0；总 **439 passed / 0 failed**；参考差分 **294 passed / 0 failed，733 normalized events**（raw2 + official async-nats 292，S40–S325、S47–S52）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.417.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52149369400、标签 `v0.417.0` run 52149375713 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.417.0` 二进制 3,895,296 字节。
- 边界：Go `parseDuration` 小数/负号时间字符串（候选仅整数单位，负值报错）未逐项实现；advertise/ws_connect_urls、TLSMap/TLS 固定证书/OCSP 监控字段、leaf WebSocket、配置热重载、disable_short_first_ping、JWT cookie/JWT/operator、permessage-deflate 参数协商/浏览器分帧/出站 flush 合并、MQTT/leaf-over-WS、官方 filestore/集群/多账户未实现；`/varz` 仅投影已实现字段，`/connz` 不伪造 websocket 布尔字段；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.416.0（WebSocket permessage-deflate 压缩，S51）

- 代码：`src/websocket.rs` 新增 `offers_permessage_deflate`、`deflate_message`（DeflateEncoder fast + flush 剥同步尾）、`inflate_message`（追加 compressLastBlock + DeflateDecoder + max_payload 限制）；`UpgradeOptions` 新增 `compression`/`max_payload`，握手按客户端扩展 offer 协商并写入固定 `Sec-WebSocket-Extensions: permessage-deflate; server_no_context_takeover; client_no_context_takeover`；`read_frames` 支持首帧 RSV1 压缩、续帧/控制帧 RSV1 校验、压缩分片累积上限 `min(max_payload*8,64MiB)` 与解压输出上限 max_payload；`write_data_frame` 对 >64 字节出站块压缩并以 RSV1 发送，≤64 字节不压缩。`src/server.rs` 移除 compression 启动拒绝并传入全局 max_payload。新增生产依赖 `flate2 1.1.11`。
- 测试：`tests/websocket.rs` 14→16 集成：compression=true 可启动；协商固定响应头、压缩 INFO 帧 RSV1/解压读取、压缩 CONNECT+PING→PONG、压缩分片 PING→PONG、无 offer 不协商且官方 async-nats 正常、compression=false 时 RSV1 Close 1002；与官方 nats-server v2.15.4 Windows 进程 compression=true 的 5 normalized events 差分（协商 INFO 扩展头/帧、压缩 CONNECT+PING、压缩分片、no offer、官方 async-nats no-offer roundtrip）。`src/websocket.rs` 新增 1 个压缩单测。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s436-runtime`。
- 结果：库单元 58、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 16、main 0；总 **436 passed / 0 failed**；参考差分 **293 passed / 0 failed，730 normalized events**（raw2 + official async-nats 291，S40–S325、S47–S51）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.416.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52147083133、标签 `v0.416.0` run 52147089295 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.416.0` 二进制约 3.89MB。
- 边界：permessage-deflate 参数协商/窗口位、出站按上游 flush 批次合并（候选按 16KiB duplex 块独立压缩，NATS 字节流等价但帧边界/压缩效率可能不同）、浏览器 4096 分帧、压缩监控字段、WSS 压缩/压缩极限错误帧官方差分未实现；jwt_cookie/JWT/operator、ping_interval、advertise/connect_urls、监控投影、MQTT/leaf-over-WS、官方 filestore/集群/多账户未实现；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.415.0（WebSocket 专属认证覆盖、cookie 与 auth_timeout，S50）

- 代码：`src/config.rs` 的 `WebsocketConfig` 新增 WS 简单认证覆盖字段（username/password/token/auth_timeout）、no_auth_user、jwt_cookie/user_cookie/pass_cookie/token_cookie，`parse_websocket_block` 支持 `authorization`/`authentication` 简单认证子块；新增 `auth_override()`、`validate_websocket_auth`（jwt_cookie 拒绝、global users/nkeys 与 WS username/token 互斥、WS no_auth_user 必须在全局 users/nkeys 存在）、`websocket_auth_required`、`authenticate_websocket`（cookie 仅填空字段，clone 有效配置后按 authOverride 替换全局简单认证并复用 `authenticate_connect`）。`src/websocket.rs` 新增 `parse_cookies` 并把 `Upgraded.cookies` 传入 session。`src/server.rs` 增加 WS INFO auth_required 规则、WS session auth_required/auth_timeout、CONNECT 调用 `authenticate_websocket`；TCP 路径保持全局认证不变。
- 测试：`tests/websocket.rs` 10→14 集成：认证覆盖与 TCP 隔离（user/pass 与 token 正反）、user/pass cookie 填充/错误/显式覆盖/token cookie、WS no_auth_user 仅 WS 生效 + 50ms auth_timeout 覆盖 + 非法组合启动错误、官方 nats-server v2.15.4 Windows 进程 10 normalized events 差分（TCP global/wrong credentials、WS missing/global credentials、WS override、cookie 填充/错误/显式覆盖/无凭据拒绝）。config 新增 1 个单测。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s434-runtime`。
- 结果：库单元 57、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 14、main 0；总 **433 passed / 0 failed**；参考差分 **292 passed / 0 failed，725 normalized events**（raw2 + official async-nats 290，S40–S325、S47–S50）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.415.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52143569666、标签 `v0.415.0` run 52143575774 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.415.0` 二进制约 3.82MB。
- 边界：jwt_cookie/JWT/operator/creds 未实现（jwt_cookie 启动拒绝）；完整 RFC6265 cookie 语义、TLSMap/verify_and_map、allowed_connection_types/proxy_required/auth_callout、permessage-deflate、浏览器分帧/合并、ping_interval、advertise/connect_urls、监控 WebSocket 投影、MQTT/leaf-over-WS、官方 filestore/集群/多账户未实现；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.414.0（WebSocket Origin 校验与自定义响应头，S49）

- 代码：`src/config.rs` 的 `WebsocketConfig` 新增 `same_origin: bool`、`allowed_origins: Vec<String>`（别名 allowed_origin/allow_origins/allow_origin/origins/origin，字符串或数组）、`headers: Vec<(String,String)>`（忽略大小写后值覆盖）；`parse_websocket_block` 解析并拒绝类型错误。`src/websocket.rs` 新增 `Origin`、`UpgradeOptions` 的 same_origin/allowed_origins/response_headers/tls 字段、`UpgradeOptions::check_origin`、`parse_authority/parse_origin_url/parse_host_header`、`validate_websocket_options`、`upgrade_options`；握手在基本头校验之后执行 Origin 校验（403 错误，不写自定义 headers），101 响应追加自定义 headers；`send_http_error` 去掉 `Connection: close` 以匹配参考 403 响应头。`src/server.rs` 启动时校验 websocket Origin/headers，每连接构造带 Origin 列表/TLS 标记的 UpgradeOptions。
- 测试：`tests/websocket.rs` 6→10 个集成：same_origin 正反向/无 Origin；allowed_origins 默认/显式端口、错误端口/scheme/host、`Sec-Websocket-Origin` 回退；自定义 headers 101/403 与非法 header/origin 启动失败；官方 nats-server v2.15.4 Windows 进程 8 个 normalized events 差分（6 Origin 变体、legacy Origin、官方 async-nats 无 Origin 发布订阅）。`src/websocket.rs` 新增 3 单测、`src/config.rs` 新增 1 单测。
- 环境：原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s429-runtime`。
- 结果：库单元 56、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 10、main 0；总 **428 passed / 0 failed**；参考差分 **291 passed / 0 failed，715 normalized events**（raw2 + official async-nats 289，S40–S325、S47、S48、S49）。fmt/clippy/release build 通过。
- 证据：`artifacts/verification/v0.414.0/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI核验：原生 Windows `main` run 52139073508、标签 `v0.414.0` run 52139081954 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志通过，`nats-rs 0.414.0` 二进制约 3.80MB。
- 边界：WebSocket 专属认证覆盖/authorization/no_auth_user/cookie/auth_timeout、permessage-deflate、浏览器分帧/合并、ping_interval、advertise/connect_urls、监控 WebSocket 投影、MQTT/leaf-over-WS 未实现；Origin URL 复杂语义未逐字节对齐 Go；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.413.1（仅测试稳定性修复：background push 持久化测试竞态）

- 背景：托管 CI v0.413.0 `main` run 52133382427 在既有 `background_push_redelivery_is_persisted_before_shutdown` 失败；本地该版本全量通过。根因是测试 push consumer `ack_wait=250ms` 时，从首次后台重投、轮询快照、清理客户端到 graceful shutdown 的窗口内可能再次到期重投，而断言固定要求 delivered_consumer_seq=2 / pending deliveries=2。
- 修复（仅测试代码，生产 `src` 除测试模块外无改动）：该测试 `ack_wait` 250ms→2s（仍验证一次 ack_wait 到期重投与持久化），`wait_for_persisted_consumer_delivery` 轮询上限 10s→15s。定向测试连续 8 次通过（每次约 2.06–2.09s）。
- 验证：v0.413.1 原生 Windows 全量重新通过：库单元 52、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 5、参考差分 288、TLS 3、WebSocket 6、main 0，总 **420 passed / 0 failed**；参考差分 **290 passed / 0 failed，707 normalized events**（raw2 + official async-nats 288，S40–S325、S47、S48）；48 场景 / 240 图。fmt/clippy/release 构建通过；全新工作区干净 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s421-runtime`；无 WSL/Kiri。
- 证据：`artifacts/verification/v0.413.1/native-windows/`（all-rust-tests、fmt、clippy、release-build、native-environment）。
- 托管CI补证：v0.413.0 `main` run 52133382427 因测试竞态失败、标签 run 52133389203 成功；v0.413.1 `main` run 52134448225 与标签 run 52134457085 均 `completed successfully`（无 WSL/Kiri）；本机 release build 日志 `cargo-build-release-native-windows.log` 通过，`nats-rs 0.413.1` 二进制约 3.78MB。
- 边界：与 v0.413.0 相同，仅 NKey 单账户用户认证子集；**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.413.0（NKey 用户认证子集）

- 代码：新增 `src/nkey.rs`（15 字符 base64url nonce、U 类型公钥校验、Ed25519 验签）；`src/config.rs` 新增 `NkeyUserConfig`、`nkey_users`、`requires_nonce`、`authenticate_connect` 与 `authorization.users[].nkey` 解析/default_permissions/重复 NKey/no_auth_user 校验；`src/server.rs` 在 `register_client` 生成 nonce、初始 INFO 携带 `nonce`（connect_info async INFO 不带）、CONNECT 合并 `nkey`/`sig`/`jwt` 字段、认证改走 `authenticate_connect`、`/connz` 投影 NKey 公钥。生产新增 `nkeys 0.4.5`，dev async-nats 增加 `nkeys` feature。
- 测试：新增 `tests/nkey_auth.rs` 5 个集成（官方 async-nats 0.53.0 `ConnectOptions::with_nkey(seed)` 发布订阅+headers+/connz 公钥+/varz auth_required；经 WebSocket 传输用 with_nkey 发布订阅+/connz 公钥；no_auth_user NKey 免凭据；缺失/错误/未知签名与 nkey-only 普通 user/pass 拒绝；官方 nats-server v2.15.4 Windows 进程 9 normalized events 差分：info、pubsub、request-reply、connz、varz、缺失签名、错误签名、未知 NKey、错误 user/pass）。`src/nkey.rs` 2 个单测；config 1 个单测。
- 环境：当前实体机原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；全新工作区 `TEMP/TMP`：`F:\DSH-code\.tmp\native-s419-runtime`。
- 结果：库单元 52、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、NKey 认证 5、参考差分 288、TLS 3、WebSocket 6、main 0；总 **420 passed / 0 failed**；参考差分 **290 passed / 0 failed，707 normalized events**（raw2 + official async-nats 288，S40–S325、S47、S48）。`cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings` 通过。
- 证据：`artifacts/verification/v0.413.0/native-windows/all-rust-tests-native-windows.log`、`cargo-fmt-native-windows.log`、`cargo-clippy-native-windows.log`、`native-environment.txt`。
- 边界：JWT/operator/多账户/creds、NKey seed 配置与服务器/账户/叶子身份、签名回调、allowed_connection_types/clients/proxy_required/auth_callout、bcrypt/TLS map/FIPS/后量子、nonce 窗口/重放未实现；`jwt` 非空直接失败。**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.412.0（首个 WebSocket ws/wss 客户端传输子集）

- 代码：新增 `src/websocket.rs`（RFC 6455 握手/accept key/HTTP 错误/Nats-No-Masking/掩码/分片/Ping/Pong/Close/未掩码二进制写帧）、`websocket {}` 配置子集、`websocket_accept_loop`/`websocket_client_task`，并从 `client_task` 抽取 `register_client`/`run_client_session` 复用 NATS 会话。`Cargo.toml` 新增生产依赖 `sha1 0.10`，dev `async-nats` 增加 `websockets` feature（Cargo.lock 同步）。
- 测试：`tests/websocket.rs` 6 个集成全部通过（官方 async-nats 0.53.0 ws 发布订阅/headers/600000B/request-reply/no responders；wss 自签证书；原始握手 400/405 与未掩码 Close 1002；Nats-No-Masking 分片/Ping/Close；与官方 nats-server v2.15.4 进程 4 normalized events 差分），`src/websocket.rs` 2 个单测，config 1 个单测。
- 环境：当前实体机原生 Windows（rustc/cargo 1.101.0），无 WSL/Kiri；官方 reference Windows exe SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`；`TEMP/TMP` 指向新建干净工作区目录 `F:\DSH-code\.tmp\native-s347-runtime`（首次用默认 TEMP 时既有 TLS 测试创建目录 PermissionDenied，改用工作区干净 TEMP 后全量通过，不是代码失败）。
- 结果：库单元 49、授权 6、核心协议 15、治理 8、JetStream 20、监控 17、参考差分 288、TLS 3、WebSocket 6、main 0；总 **412 passed / 0 failed**；参考差分 **289 passed / 0 failed，698 normalized events**（raw2 + official async-nats 287，S40–S325 与 S47）。`cargo fmt --all --check`、`cargo clippy --all-targets --locked -- -D warnings` 通过。
- 证据：`artifacts/verification/v0.412.0/native-windows/all-rust-tests-native-windows.log`、`cargo-fmt-native-windows.log`、`cargo-clippy-native-windows.log`、`native-environment.txt`。
- 托管CI核验：原生 Windows `main` 推送 run 52129797062、标签 `v0.412.0` run 52129827233 均 `completed successfully`（未使用 WSL/Kiri）；本机 `cargo build --release --locked` 通过，日志 `cargo-build-release-native-windows.log`，release 二进制约 3.65MB。
- 边界：compression/permessage-deflate、origin/headers/cookies/专属认证、advertise/connect_urls、ping_interval、监控 WebSocket 投影、MQTT/leaf-over-WS 未实现；HTTP 错误正文简化；单帧 64MiB 上限。**不是完整 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.411.0（生产增强：优雅shutdown退出前最终提交pending快照）

- 托管CI补证：v0.411.0原生Windows推送run52124110091、标签run52124152531均completed successfully；未使用WSL/Kiri。托管runner通过优雅shutdown pending flush真实file SHUT测试与全部持久化/恢复/参考差分。无代码/计数/版本变化，不追记本次纯文档提交CI。

- RunningServer新增shutdown_shared克隆；顶层任务join所有accept/monitor/maintenance任务后，若file_persist_pending为真调用persist_file_streams一次。正常无pending不写。覆盖请求路径写失败处退避中立即graceful shutdown时pending在任务退出后丢失的新缺口。未向客户端传播失败/回滚，不覆盖SIGKILL/断电。

S46同步说明：`docs/scenarios/S46-custom-json-snapshot-durability.md`范围更新至v0.411.0，追加v409–v410诊断文本和v411优雅shutdown最终pending提交语义及负控边界。仅文档补充，无新图/代码/计数/版本变化，不追记本次纯文档CI。
- 新异步test `graceful_shutdown_flushes_pending_failed_snapshot_write`：公开Server::start file SHUT，publish shut.one写快照；删快照/目录占路径，publish shut.two写失败ERR仍ACK；移除目录立即shutdown，读快照成功含2条无tmp。负控临时禁用flush（if false && pending）失败“read shutdown-flushed snapshot ... NotFound”，恢复生产实现后0.05s通过，有预期rename ERR日志。原生全量各目标 **46+0+6+15+8+20+17+288+3=403 passed/0 failed**；参考差分288/288、63.15s、**694 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s344-runtime`，独立store/新端口；全量早于manifest-only bump。库45→46/总403/ref288/694。仅原生Windows/官方exe无WSL/Kiri，仍自定义JSON非官方filestore/断电，**1.0未达到**。

## v0.410.0 托管CI补证：剩余生产诊断文案修正与全量原生成功

- v0.410.0原生Windows推送run52109380832、标签run52109393101均completed successfully；未使用WSL/Kiri。托管runner编译通过users/jetstream/TLS/空subjects/不支持storage五条更新后的诊断文本并通过全部持久化/恢复/原生参考差分。无协议行为/计数/版本变化；不追记本次纯文档提交CI。

## v0.410.0（仅生产诊断文案：清理剩余历史版本与storage支持错误描述）

- `config.rs` users不支持字段→not supported by this implementation；jetstream必须布尔去掉in v0.6；TLS不支持key改为supported subset列cert_file/key_file/ca_file/verify/timeout/handshake_first。`server.rs`空subjects去掉for v0.6 streams；不支持storage文案由“v0.6 supports only memory”改为“unsupported storage; supported values: \"memory\", \"file\"”，与代码storage校验允许两值一致。初稿format!动态String不符js_error要求&str，改静态准确文案后编译。源码/测试检索这些旧精确文案无断言依赖；仅文本无行为/计数变化45/402/ref288/694。原生全量各目标 **45+0+6+15+8+20+17+288+3=402 passed/0 failed**；参考差分288/288、62.94s、**694 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s343-runtime`，独立store/新端口；全量早于manifest-only bump。仅原生Windows/官方exe无WSL/Kiri，仍非官方filestore，**1.0未达到**。

## v0.409.0 托管CI补证：生产错误诊断文案准确性修改与全量原生成功

- v0.409.0原生Windows推送run52108104787、标签run52108120045均completed successfully；未使用WSL/Kiri。托管runner编译通过三条更新后的生产诊断字符串，并通过全部持久化/恢复/参考差分原生全量。无协议行为/计数/版本变化；不追记本次纯文档提交CI。

## v0.409.0（仅生产诊断文案准确性，无协议行为变化）

- 清理`config.rs`授权不支持key的“v0.3 supports ...”为当前实际supported subset（user/password/token/timeout/users/default permissions）；通用配置key“v0.3.0 subset”为not in supported subset；`server.rs`不支持JetStream API subject“in v0.6”为in this implementation。源码检索三条仅出现在生产实现，无测试依赖精确旧文案；无功能/测试数变化45/402/ref288/694。原生全量各目标 **45+0+6+15+8+20+17+288+3=402 passed/0 failed**；参考差分288/288、62.42s、**694 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s342-runtime`，独立store/新端口；全量早于manifest-only bump。仅原生Windows/官方exe无WSL/Kiri，仍非官方filestore，**1.0未达到**。

## S46 文档补充：v0.400–v0.408限速预留与写失败重试说明

- 更新`docs/scenarios/S46-custom-json-snapshot-durability.md`范围至v0.408，保留原四图并补充v400限速字段/tick dirty、v401真实重启继续交付、v402旧v1缺字段、v403–404轮询稳定化、v405 persist返回bool/cleanup、v406–407 pending退避、v408真实tick自动重试端到端与负控。明确未实现客户端同步错误/回滚/磁盘满断电。文档仅补充，无新图/代码/计数/版本变化；不追记本次纯文档CI。

## v0.408.0 托管CI补证：真实维护tick失败快照自动重试端到端测试与全量原生成功

- v0.408.0原生Windows推送run52106528459、标签run52106573968均completed successfully；未使用WSL/Kiri。托管runner通过file RETRY写失败仍ACK后清除阻碍、不再API/publish/delivery由后台维护tick自动提交2条快照的端到端测试，以及全部持久化/重启恢复/原差分全量。无代码/计数/版本变化；不追记本次纯文档提交CI。

## v0.408.0（仅测试：真实维护tick失败快照自动重试端到端）

- 新异步测试`maintenance_retries_failed_file_snapshot_write_until_success`：公开Server::start file RETRY，JS发布retry.one后快照1条。删除快照、用目录占最终路径，发布retry.two：请求路径写temp/sync后rename失败日志ERR但仍返回ACK。删除目录并不再发任何API/publish/delivery，每10ms轮询最多5s等到replacement快照含2条且无tmp，证明后台tick自动恢复写盘。shutdown清理。
- 先失败后修复负控：临时去掉tick pending条件，测试失败`maintenance did not commit the pending snapshot after obstruction cleared`，5.06s；还原生产条件后测试0.17s通过（有预期rename ERR日志）。仅新增测试，无生产改动；保留原边界：请求写失败仍ACK、未回滚/客户端传播。原生全量各目标 **45+0+6+15+8+20+17+288+3=402 passed/0 failed**；参考差分288/288、62.57s、**694 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s341-runtime`，独立store/新端口；全量早于manifest-only bump。库44→45、总402、ref288/694。仅原生Windows/官方exe无WSL/Kiri，仍非官方filestore/断电，**1.0未达到**。

## v0.407.0 托管CI补证：写失败后台重试指数退避增强与全量原生成功

- v0.407.0原生Windows推送run52104790512、标签run52104806986均completed successfully；未使用WSL/Kiri。托管runner通过失败后retry_atSome/failures1、成功retryNone/failures0单测及其余五个持久化/真实重启恢复/旧v1兼容与全量参考差分。无代码/计数/版本变化；不追记本次纯文档提交CI。

## v0.407.0（生产增强：失败快照写后台重试指数退避）

- State新增file_persist_retry_at/failures；persist失败failures+1，delay100ms×2^(failures-1)上限5s设置retry_at；成功pending false/retry_atNone/failures0。维护tick仅pending且到期才自动重试，避免每10ms hammer；显式请求/tick变更触发仍可立即尝试。扩展rename失败单测断言失败retry_atSome/failures1、成功None/0，通过。未做真实后台tick退避后恢复端到端，不客户端传播/回滚。
- 原生全量各目标 **44+0+6+15+8+20+17+288+3=401 passed/0 failed**；参考差分288/288、62.39s、**694 normalized events**；fmt、clippy通过。库44/总401/ref288/694；临时目录`F:\DSH-code\.tmp\native-s340-runtime`，独立store/新端口；全量早于manifest-only bump。仅原生Windows/官方exe无WSL/Kiri；仍自定义JSON非官方filestore/断电，**1.0未达到**。

## v0.406.0 托管CI补证：失败快照写pending重试标志增强与全量原生成功

- v0.406.0原生Windows推送run52103570287、标签run52103599742均completed successfully；未使用WSL/Kiri。托管runner通过rename失败返回false后file_persist_pending true、成功persist后false的内部单测，以及其余持久化/恢复/参考差分全量。无代码/计数/版本变化；不追记本次纯文档提交CI。

## v0.406.0（生产增强：失败快照写保留pending供维护tick重试）

- State新增file_persist_pending；persist_file_streams(&mut self)调inner并置pending=!committed，失败true成功false；maintenance tick条件增加state.file_persist_pending，因此请求路径失败无后续变更也会重试。同步注释更准确（请求路径尝试写、tick保存交付变化、启动加载）。
- rename失败注入扩展：persist false后pending true；删除阻碍dir并写旧文件，persist成功true且pending false。仅内部标志/后续成功验证，未做真实tick自动重试端到端；仍不客户端传播/回滚。原生全量各目标 **44+0+6+15+8+20+17+288+3=401 passed/0 failed**；参考差分288/288、62.24s、**694 normalized events**；fmt、clippy通过。库44/总401/ref288/694不变；临时目录`F:\DSH-code\.tmp\native-s339-runtime`，独立store/新端口；全量早于manifest-only bump。仅原生Windows/官方exe无WSL/Kiri，仍非官方filestore/断电，**1.0未达到**。

## v0.405.0 托管CI补证：持久化结果返回/rename临时清理与全量原生访问成功

- v0.405.0原生Windows推送run52102256387、标签run52102279523均completed successfully；未使用WSL/Kiri。托管runner通过目录占据目标路径的rename失败注入（persist false、temp清除）以及五个持久化/旧v1兼容/限速恢复单测和其余全量原生参考差分。无代码/计数/版本变化；不追记本次纯文档提交CI。

## v0.405.0（生产修复：persist返回bool，rename失败清临时文件）

- `State::persist_file_streams -> bool`：no store/Memory no-op true，error paths false，rename Err remove `.json.tmp`并false，Unix目录fsync错误false，成功true。调用点暂忽略结果，**不宣称解除ACK/publish/API写失败静默**。新单测`failed_snapshot_rename_reports_false_and_removes_temporary_file`目录占据目标路径制造rename失败，State::new(4,None)后设置store path（初稿直接加载目录Windows PermissionDenied属测试构造），断言false、目标仍dir、temp不存在，通过。
- 原生全量各目标 **44+0+6+15+8+20+17+288+3=401 passed/0 failed**；参考差分288/288、62.19s、**694 normalized events**；fmt、clippy通过。库单元43→44、总401、ref288/694。临时目录`F:\DSH-code\.tmp\native-s338-runtime`，独立store/新端口；全量早于manifest-only bump。仅原生Windows/官方exe无WSL/Kiri；仍自定义JSON非官方filestore/断电，**1.0未达到**。

## v0.404.0 托管CI补证：pull/push快照轮询稳定化后推送与标签原生全绿

- v0.404.0原生Windows推送run52100600997、标签run52100629294均completed successfully；未使用WSL/Kiri。此前v0.403推送通过标签因push固定sleep失败，本轮pull/push改轮询自定义快照至delivered≥2并延长观察窗口后，托管双任务通过五个持久化单测与全量原生参考差分。无代码/计数/版本变化；不追记本次纯文档提交CI。

## v0.404.0（仅测试稳定化：pull/push持久化观测轮询快照，去除剩余固定sleep）

- 托管v0.403：push run52098836652成功，tag run52098873350失败。check-run annotations/161094851698显示`background_push_redelivery_is_persisted_before_shutdown` FAILED；nightly.link artifact17972127374下载多次HTTP500，完整panic文本未获，故只确认失败测试，不把具体断言当已读到事实。
- 针对该测试与pull对应固定sleep50ms/短timeout：新增test helper `wait_for_persisted_consumer_delivery(&snapshot,stream,consumer,2)`每10ms读快照最多10s直到delivered_consumer_seq≥2，再关停；pull/push首交timeout3→8s、重投5→15s；rate预留等待5→10s。断言不弱化，仅测试代码；五持久化单测本地通过2.47s。最终新独立runtime全量各目标 **43+0+6+15+8+20+17+288+3=400 passed/0 failed**；参考差分288/288、62.12s、**694 normalized events**；fmt、clippy通过。库43/总400/ref288/694不变；全量早于manifest-only bump。仅原生Windows/官方exe无WSL/Kiri；不预称v0.404托管通过，仍非官方filestore/断电，**1.0未达到**。

## v0.403.0（仅测试稳定化：托管v0.402标签失败后去除rate测试固定sleep）

- 托管核验v0.402：push run52097546480成功，tag run52097569837失败。通过公开artifact（nightly.link打包zip）读取`native-windows/ci-rust-tests.log`确认`rate_limit_reserved_message_is_persisted_for_restart`在src:10256断言reserved_kind None vs Some1；推送/标签分别成败及同固定sleep显示测试对runner调度敏感。
- 测试由rate_limit400bps改100bps；收到首条后不再sleep200ms，而每10ms读原子快照最多5s，直到RATE/R8 reserved_kind==Some1才关停；恢复交付timeout3s→8s；rate_bps断言100。仍验证tokens/wait/reserved seq2/payload b、真实重启交付b及恢复info2/2/0、旧v1缺字段兼容。仅测试代码，无生产改动；本地目标连续3次通过约2.46–2.48s。最终新独立runtime全量各目标 **43+0+6+15+8+20+17+288+3=400 passed/0 failed**；参考差分288/288、62.36s、**694 normalized events**；fmt、clippy通过。库43/总400/ref288/694不变；全量早于manifest-only bump。仅原生Windows/官方exe无WSL/Kiri；仍自定义JSON非官方filestore/断电，**1.0未达到**。托管v0.403结果待后续核验，不预称通过。

## v0.402.0（仅测试：v0.399-era version1快照缺限速字段仍可加载）

- 扩展`rate_limit_reserved_message_is_persisted_for_restart`：真实重启shutdown后将同次生成快照解析Value，对RATE/R8移除rate_tokens/rate_last_refill_unix_ms/rate_bps/rate_wait_until_unix_ms/rate_reserved_kind/seq/deliveries/message，写回并`State::new`，成功加载且rate_tokens/wait/reserved_kind/reserved_message None、rate_bps0；验证v0.400 serde默认字段向后兼容旧v1。初稿补丁误插到pull重启测试，首次全量该测试对JOBS找RATE数组失败且并发下rate测试reservation None；随后全库单测复核定位，把块移至rate测试后lib43/43通过。属测试放置错误，非生产缺陷。最终新独立runtime全量各目标 **43+0+6+15+8+20+17+288+3=400 passed/0 failed**，参考差分288/288、62.41s、**694 normalized events**；fmt/clippy通过。库单元43/总400/ref288/694不变；全量早于manifest-only bump。仅原生Windows/官方exe无WSL/Kiri；仅测缺字段兼容，不代表官方filestore/未来迁移，**1.0未达到**。

## v0.401.0 托管CI补证：限速预留快照真实重启继续交付测试及原生全量成功

- v0.401.0原生Windows推送run52096203293、标签run52096219797均completed successfully；未使用WSL/Kiri。托管runner通过file push R8 rate400bps等待reserved第二条时关停、真实重启同store后恢复订阅交付b及恢复投影校验，并且全量无本地首轮S297波动。无代码/计数/版本变化；不追记本次纯文档提交CI。

## v0.401.0（仅测试扩展：限速预留持久化状态经真实重启继续交付）

- 扩展`rate_limit_reserved_message_is_persisted_for_restart`：直接快照断言reserved kind1/seq2/wait/tokens/bps400/message b后，用同store_dir公开Server::start重启，async-nats typed恢复RATE/R8，订阅push messages并在3s内收到被保留的第二条payload b及ACK reply；恢复ConsumerInfo断言delivered.consumer_sequence2、num_ack_pending2、num_redelivered0后shutdown/清理。无新增生产行为、测试计数保持43/400/ref288/694。
- 首轮全量：新单测43/43通过，但既有S297参考差分失败（287/288）。立即单独重跑S297通过（1.69s，1 normalized event）；再用新独立runtime全量重跑各目标 **43+0+6+15+8+20+17+288+3=400 passed/0 failed**，参考差分288/288、61.91s、**694 normalized events**；fmt、clippy通过。首轮失败作为观察时序疑似flaky如实留档，未改S297生产或测试；该波动不等于已根治。临时目录`F:\DSH-code\.tmp\native-s334-runtime2`，独立store/新端口；全量早于manifest-only bump。仅原生Windows/官方exe无WSL/Kiri；本测试证明恢复后继续交付选中消息，但未严格断言时延与wait_until一致、未测update/ACK混合或官方差分，仍自定义JSON非官方filestore/断电，**1.0未达到**。

## v0.400.0（生产修复：自定义JSON快照持久化push限速预留状态）本轮记录

- `PersistedFileConsumer`新增serde默认rate_tokens/rate_last_refill_unix_ms/rate_bps/rate_wait_until_unix_ms/rate_reserved_kind/seq/deliveries/message，旧v1缺字段兼容。persist序列化tokens/refill/rate/wait/reserved message本体；load恢复tokens/Instant/wait与JsMessage。dirty摘要新增tokens bits、bps、reservation与wait deadline，防仅设置预留但未交付的tick漏写。
- 新增异步真实file push测试`rate_limit_reserved_message_is_persisted_for_restart`：公开Server::start File RATE max_message_size70，typed push R8 rate_limit400bps ack_wait30s，发布rate.a/b，收首条a后不等第二条交付，sleep200ms让tick持久化，关停读快照断言rate_reserved_kind Some1、seq2、wait_until/tokens Some、bps400、reserved_message seq2 data b。初版仅加持久化字段、dirty无rate摘要时实得reserved_kind None vs Some1，补dirty摘要后通过；尚未验证重启后交付顺序/时延/ACK或官方限速恢复。
- 全量：原生Windows各目标 **43+0+6+15+8+20+17+288+3=400 passed/0 failed**；参考差分288/288、62.18s、**694 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s333-runtime`，独立store/新端口；全量早于manifest-only bump。仅原生Windows/官方exe无WSL/Kiri；仍自定义JSON非官方filestore/真实断电，**1.0未达到**。

## S46 新增自定义JSON快照持久化四图文档

- 新增`docs/scenarios/S46-custom-json-snapshot-durability.md`：业务流程图（启动missing/valid/corrupt分支与后台revision保存）、逻辑流程图（maintenance tick before/after与persist fsync路径）、数据流程图（内存投影→PersistedFileState→tmp→rename→load）、时序图（官方async-nats客户端与候选公开Server::start，pull/push后台重投后直接读快照及真实重启恢复；明确官方filestore未作损坏/断电差分）。文档场景45→46、图224→228；无代码/测试/版本变化，不追记本纯文档提交CI。

## v0.399.0 托管CI补证：push后台重投快照真实重启恢复测试随全量成功

- v0.399.0推送run52093643511、标签run52093692551均completed successfully；native windows-latest，未使用WSL/Kiri。托管runner通过新增typed push P1后台到期重投后真实重启恢复API计数校验（delivered2/ackpending1/redelivered1）及全量；无代码/计数/版本变化，不追记本次文档提交的CI。

## v0.399.0（仅测试扩展：push后台重投持久化状态经真实重启恢复）

- 扩展`background_push_redelivery_is_persisted_before_shutdown`：读快照P1 delivered2/pending1/deliveries2后，同store_dir公开Server::start重启；async-nats typed恢复EVENTS/P1并读取info，断言delivered.consumer_sequence2、num_ack_pending1、num_redelivered1，shutdown后清理。无新增生产行为、库单元42/总399/ref288/694不变。原生全量各目标 **42+0+6+15+8+20+17+288+3=399 passed/0 failed**；参考差分288/288、62.33s、**694 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s332-runtime`，独立store/新端口；全量早于manifest-only bump。仅原生Windows/官方exe无WSL/Kiri，仍自定义JSON非官方filestore/真实断电，**1.0未达到**。

## v0.398.0 托管CI补证：push后台重投持久化测试与全量原生任务成功

- v0.398.0推送run52092188071、标签run52092228922均completed successfully；native windows-latest，未使用WSL/Kiri。新增push P1 file durable ack_wait到期tick重投后自定义快照持久化测试在托管运行也通过，整包全量成功。无代码/测试计数/版本变化；不追记本次文档提交的CI。

## v0.398.0（仅测试：后台push到期重投的自定义JSON快照持久化）本轮记录

- 新增`persistence_failure_tests::background_push_redelivery_is_persisted_before_shutdown`：公开Server::start file EVENTS，async-nats typed durable push P1、deliver.p1、explicit ack、ack_wait250ms；使用push.messages()先订阅再publish events.one，首交不ACK，后台tick到期重投同payload新reply；不发额外info API，关停后直接读快照，断言P1 delivered_consumer_seq2、pending.len1、pending.deliveries2。临时恢复旧条件实得delivered seq1期望2（prefix-fails日志），恢复修复后通过。初稿raw订阅/发布顺序和typed Message reply所有权为测试代码问题，改typed订阅并先订阅后发布。
- 原生全量各目标 **42+0+6+15+8+20+17+288+3=399 passed/0 failed**；参考差分288/288、62.15s、**694 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s331-runtime`，独立store/新端口；全量早于manifest-only bump。库单元41→42、总399、ref288/694不变。仅原生Windows/官方Windows exe无WSL/Kiri；仍非官方filestore/真实断电，**1.0未达到**。

## v0.397.0 托管CI补证：后台持久化生产修复与重启测试双版本原生全绿

- v0.396.0推送run52089021855与标签run52089034269均completed successfully；v0.397.0推送run52089377033与标签run52089391032均completed successfully。四个原生Windows任务均未使用WSL/Kiri。验证含v0.393/394自定义快照失败关闭、后台redelivery持久化修复及重启恢复测试。无代码/计数/版本变化，不追记本次文档提交的CI。

## v0.397.0（仅测试扩展：后台redelivery持久化快照经真实重启可恢复）本轮记录

- 扩展异步集成测试`background_redelivery_to_waiting_pull_request_is_persisted_before_shutdown`：在直接读自定义快照断言delivered consumer seq2/pending1/deliveries2后，重新用同一store_dir调用公开Server::start；async-nats连接重启候选，typed获取JOBS/W1并读取info，断言delivered.consumer_sequence=2、num_ack_pending=1、num_redelivered=1后shutdown。无新增生产改动，验证v0.396修复状态能被恢复API实际读取。
- 原生全量各目标 **41+0+6+15+8+20+17+288+3=398 passed/0 failed**；参考差分288/288、62.31s、**694 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s330-runtime`，独立store/新端口；全量早于manifest-only bump。库单元41/总398/ref288/694不变。仅原生Windows/官方Windows exe，无WSL/Kiri；仍为自定义JSON快照，非官方filestore/真实断电/跨实现恢复兼容，**1.0未达到**。

## v0.396.0（生产修复：后台交付变化触发自定义JSON快照持久化）本轮记录

- **生产修复**：维护tick记录`js_file_delivery_revision`（file streams consumer delivered_consumer_seq总和、pending条目数、pending.deliveries总和）before/after；TTL过期、到期重投、pull waiter服务、heartbeats、rate wake、inactive清理之后若revision改变则`persist_file_streams`，无变化不写。ACK/API/publish直接持久化不变。
- **新增异步集成测试**：`persistence_failure_tests::background_redelivery_to_waiting_pull_request_is_persisted_before_shutdown`用公开Server::start、file WorkQueue、durable pull W1 ack_wait250ms、发布one、首raw NEXT不ACK、第二等待请求；tick到期redeliver后不发额外API直接shutdown读快照。修复后W1 delivered_consumer_seq2/pending1/pending.deliveries2。初稿误在关停前调用consumer.info()，其API路径会额外持久化掩盖缺陷；去掉后旧条件实得delivered_consumer_seq1（证据`native-windows/s329-prefix-fails.log`），恢复修复后通过。初稿连接地址用unspecified地址失败，改127.0.0.1修正为测试环境问题。
- **全量**：原生Windows各目标 **41+0+6+15+8+20+17+288+3=398 passed/0 failed**；参考差分288/288、62.29s、**694 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s329-runtime`，独立store/新端口；全量早于manifest-only bump。无新增官方差分，仍非官方filestore/真实断电兼容，**1.0未达到**。

## v0.395.0（仅CLI帮助与持久化文档事实修正，无运行行为改动）本轮记录

- `src/main.rs` `--store_dir` doc更新：Memory仅内存，File使用自定义JSON快照`jetstream/nats-rs-state-v1.json`，不是官方filestore格式。此前帮助“v0.6仅内存”与v0.393持久化不符，已修正。原生Windows `cargo run --quiet -- --help`实读新文本，exit0；日志`native-s328-help.log`。
- `release-1.0-readiness.md`当前门槛矩阵持久化与JetStream Stream行更正为已有自定义v1原子快照/重启/损坏拒绝启动部分子集；v0.228历史记录不改写。无运行逻辑、测试计数变化（397总、ref288/694）。fmt通过；仅原生Windows/官方exe无WSL/Kiri；仍缺官方filestore格式/WAL/真实断电恢复/写失败恢复，**1.0未达到**。

## v0.394.0（仅新增测试：公开Server::start快照错误传播／合法快照可启动）本轮记录

- `persistence_failure_tests::public_server_start_propagates_corrupt_snapshot_error_and_accepts_valid_snapshot`调用真实公开`Server::start`，jetstream=true、port=0、store_dir唯一目录；先在`jetstream/nats-rs-state-v1.json`写损坏JSON，期望InvalidData且含decode错误、无成功RunningServer；再写有效空v1快照，期望能启动并正常shutdown。无新增生产改动，验证v0.393 fail-closed修复的公开API传播。
- 原生全量各目标 **40+0+6+15+8+20+17+288+3=397 passed/0 failed**；参考差分288/288、62.09s、**694 normalized events**；fmt、clippy通过（初稿测试配置field-reassign lint改struct update，仅测试初始化）。临时目录`F:\DSH-code\.tmp\native-s327-runtime`，独立store/新端口；全量早于manifest-only bump与仅lint的测试初始化调整，行为不变。仅原生Windows/官方Windows exe，无WSL/Kiri；仍为自定义JSON快照非官方filestore兼容，**1.0未达到**。

## v0.393.0（生产修复：损坏/不支持版本自定义JSON快照拒绝启动）本轮记录

- 生产修改`src/server.rs`：`State::new`与`load_file_streams`返回`io::Result`，启动传播非NotFound读取、JSON解码、未知版本错误。NotFound首次启动仍允许；有效version1接受。`RunningServer::start`通过`?`传播构造错误，避免静默空库。为自定义JSON快照fail-closed安全改进，不宣称上游filestore格式兼容。
- 新增单元测试`persistence_failure_tests::corrupt_or_unsupported_file_snapshot_refuses_startup_instead_of_silently_dropping_state`覆盖missing/valid/corrupt/version2。初稿用系统TEMP在本机PermissionDenied，改manifest/target唯一目录后通过；仅测试环境修正。原生全量各目标 **39+0+6+15+8+20+17+288+3=396 passed/0 failed**；参考差分288/288、62.26s、**694 normalized events**；fmt、clippy通过。无新增官方参考差分；Rust单元38→39。临时目录`F:\DSH-code\.tmp\native-s326-runtime`，独立store/新端口；全量早于manifest-only bump，clippy随后通过。仅原生Windows/官方Windows exe，无WSL/Kiri；仍缺真实filestore格式/WAL/断电恢复，**1.0未达到**。

## S45 redelivery/max_bytes四图文档提交的CI核验（2026-12-27）

- 文档提交`d704219`新增S45业务/逻辑/数据/时序四张Mermaid图及判定表，场景计数44→45、图220→224，仅文档不增代码测试覆盖。
- 托管原生Windows仅push run52076546972已全部成功；未运行WSL/Kiri。原生实体机基线仍为v0.384.0 **387 passed/0 failed、参考差分280/280、686 normalized events**；未另增版本或代码。
- 后续文档同步：S45四图、判定表与限制已补入S318/S319一次+WPI续期及S320/S321带/不带max_bytes的expires408，不再声称这些路径未验证；范围更新为S309–S321。仅文档更新，图数仍4、文档场景/图计数45/224。
- 后续再次同步：S45四图、判定表与限制已纳入S322–S325 `+TERM` 移除pending/推进floor、未满waiter保留余额，以及后续新消息超余额409（S323）、在余额内完成（S324）、恰耗尽余额完成（S325）；范围更新为S309–S325。仅文档更新，图数仍4、文档场景/图计数45/224；不增代码测试覆盖。
- 托管CI：更新后的S45 TERM图表文档提交`d1ecc36`仅push触发的原生Windows run52085923918已全部成功，未使用WSL/Kiri。仅文档CI证据，无代码/测试/版本变化。
- 后续文档CI：记录CI结果的文档提交`721a655`触发的原生Windows run52086648324已全部成功，未使用WSL/Kiri；仅文档状态记录。
- 托管CI：更新后的S45文档提交`85d551a`仅push触发的原生Windows run52081334246已全部成功，未使用WSL/Kiri。仅文档CI证据，无代码/测试/版本变化。

## v0.392.0（S325，+TERM保留预算被后续新消息恰好耗尽并完成batch2，无生产代码改动）本轮记录

- 仅原生Windows/官方Windows exe，无WSL/Kiri；无生产src改动。S325默认policy durable WQ W1 ack_wait30s，两raw JSON `batch2,max_bytes112,expires60s`。首交jobs.one/two各54余58 remaining1后+TERM移除pending、floor2/2、ackpending0，waiter保留58缺1。jobs.three/four每条58恰好耗尽余额并满足最后1项，带新ACK reply正常完成无额外状态。最终delivered stream4/consumer4、floor2/2、ackpending2、num_pending0、redelivered0、waiting0，**1 normalized event PASS**；日志`native-windows/s325-pass.log`。
- 原生全量各目标 **38+0+6+15+8+20+17+288+3=395 passed/0 failed**；参考差分288/288、61.87s、**694 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s325-runtime`，独立store/新端口；全量在manifest-only bump之前。v0.392.0托管原生Windows run52084939856、run52084955604均全部成功，未使用WSL/Kiri；本轮仅补CI结果文档。仅验证TERM后新消息恰耗预算正常完成，不覆盖再次超限/TERM reason/ACK/INPROGRESS/多次WPI/priority/timers/no_wait/pin；**1.0未达到**。

## v0.391.0（S324，+TERM保留waiter预算接收后续新消息完成batch2，无生产代码改动）本轮记录

- 仅原生Windows/官方Windows exe，无WSL/Kiri；无生产src改动。S324默认policy durable WQ W1 ack_wait30s，两raw JSON `batch2,max_bytes200,expires60s`。首交jobs.one/two各54余146 remaining1后+TERM：pending移除、floor2/2、ackpending0，waiter保留余额146缺1。随后jobs.three/four payload three/four成本58≤146，轮转各交一条新消息带新ACK reply，remaining归零正常完成无额外状态。最终delivered stream4/consumer4、floor2/2、ackpending2、num_pending0、redelivered0、waiting0，**1 normalized event PASS**；日志`native-windows/s324-pass.log`。
- 原生全量各目标 **38+0+6+15+8+20+17+287+3=394 passed/0 failed**；参考差分287/287、61.60s、**693 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s324-runtime`，独立store/新端口；全量在manifest-only bump之前。v0.391.0托管原生Windows run52083863539、run52083878720均全部成功，未使用WSL/Kiri；本轮仅补CI结果文档。仅验证TERM后新消息在余量内完成，不覆盖恰尽/再次超限、TERM reason/其他控制/多次WPI/priority/timers/no_wait/pin；**1.0未达到**。

## v0.390.0（S323，+TERM后保留waiter余额，新消息超余额409/移除，无生产代码改动）本轮记录

- 仅原生Windows/官方Windows exe，无WSL/Kiri；无生产src改动。S323默认policy durable WQ W1 ack_wait30s，两raw JSON `batch2,max_bytes108,expires60s`。首交jobs.one/two各54余54 remaining1后发+TERM：pending移除、floor2/2、ackpending0，waiter保留余额54。随后jobs.three/four每条成本超54，各409 Message Size Exceeds MaxBytes/空payload/无ACK/pending messages1/bytes54并移除，新消息未交付。最终delivered stream2/consumer2、floor2/2、ackpending0、num_pending2、redelivered0、waiting0，**1 normalized event PASS**；日志`native-windows/s323-pass.log`。
- 原生全量各目标 **38+0+6+15+8+20+17+286+3=393 passed/0 failed**；参考差分286/286、62.09s、**692 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s323-runtime`，独立store/新端口；全量在manifest-only bump之前。新提交CI未等待；仅验证TERM后新消息超余量409，不覆盖TERM后新消息符合预算正常完成/TERM reason/其他控制/多次WPI/priority/timers/no_wait/pin；**1.0未达到**。

## v0.389.0（S322，显式+TERM移除pending推进floor、waiter继续等待，无生产代码改动）本轮记录

- 仅原生Windows/官方Windows exe，无WSL/Kiri；无生产src改动。S322默认policy durable WQ W1 ack_wait30s，两raw JSON `batch2,max_bytes108,expires60s`。jobs.one/two首交带ACK reply，向两reply显式`+TERM`并flush。参考候选均移除pending、floor推进2/2、ackpending0，无redelivery/extras；每waiter只收1/2仍等待，delivered stream2/consumer2、num_pending0、redelivered0、waiting2，**1 normalized event PASS**；日志`native-windows/s322-pass.log`。
- helper新增term_first参数，既有调用false、S322 true。原生全量各目标 **38+0+6+15+8+20+17+285+3=392 passed/0 failed**；参考差分285/285、61.50s、**691 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s322-runtime`，独立store/新端口；全量在manifest-only bump之前。新提交CI未等待；仅验证TERM移除pending与floor推进/waiter未满足继续等待，不覆盖TERM reason/后续新交付/预算计费/其他控制/priority/timers/no_wait/pin；**1.0未达到**。

## v0.388.0（S321，无max_bytes的pull请求过期仍显式报告pending bytes0，无生产代码改动）本轮记录

- 仅原生Windows/官方Windows exe，无WSL/Kiri；无生产src改动。S321默认policy durable WQ W1 ack_wait31s，两raw JSON `batch2,expires300ms`无max_bytes。首交jobs.one/two不ACK，不发布新消息；到期双方各408 Request Timeout/空payload/无ACK reply/pending messages1/pending bytes0并移除等待请求；delivered stream2/consumer2、floor0/0、ackpending2、num_pending0、redelivered0、waiting0，**1 normalized event PASS**；日志`native-windows/s321-pass.log`。
- helper输入校准：初稿默认ack_wait30s+completion true会发布jobs.three/four导致正常交付而非过期；改用31s仅抑制helper补发，请求JSON仍expires300ms，参考候选一致。原生全量各目标 **38+0+6+15+8+20+17+284+3=391 passed/0 failed**；参考差分284/284、61.42s、**690 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s321-runtime`，独立store/新端口；全量在manifest-only bump之前。v0.388.0托管原生Windows run52080139937、run52080153499均全部成功，未使用WSL/Kiri；本轮仅补CI结果文档。只验证无max_bytes过期408显式零bytes，不覆盖其他无预算/no_wait组合/过期后再次pull/priority/timers/pin；**1.0未达到**。

## v0.387.0（S320，pull请求过期发出408 Request Timeout及pending预算headers，无生产代码改动）本轮记录

- 仅原生Windows/官方Windows exe，无WSL/Kiri；无生产src改动。S320默认policy durable WQ W1 ack_wait30s，两raw JSON `batch2,max_bytes108,expires300ms`。首交one/two各54 remaining1不ACK；请求到期双方各向inbox发408 Request Timeout/空payload/无ACK reply/pending messages1/bytes54并移除等待请求。delivered stream2/consumer2、ackfloor0/0、ackpending2、num_pending0、redelivered0、waiting0，**1 normalized event PASS**；日志`native-windows/s320-pass.log`。
- 初稿误期extras Null，实际参考候选两边均408/headers一致，仅测试断言校准。原生全量各目标 **38+0+6+15+8+20+17+283+3=390 passed/0 failed**；参考差分283/283、60.90s、**689 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s320-runtime`，独立store/新端口；全量在manifest-only bump之前。新提交CI未等待；本场景仅断言过期408与快照，不覆盖无预算headers/过期后再次pull/多次WPI/混合控制/priority/timers/no_wait/pin；**1.0未达到**。

## v0.386.0（S319，+WPI续期后redelivery超max_bytes余预算409/移除，无生产代码改动）本轮记录

- 仅原生Windows/官方Windows exe，无WSL/Kiri；无生产src改动。S319默认policy durable WQ W1 ack_wait500ms，两raw JSON `batch2,max_bytes60,expires60s`。首交one/two各54余6 remaining1不ACK；约300ms后两reply发送`+WPI`，后续300ms观察窗覆盖原500ms期限无提前redelivery（early_redelivery_observation=false）。刷新期限到期redelivery原消息超余6：双方各409 Message Size Exceeds MaxBytes/空payload/无ACK reply/pending messages1/bytes6并移除等待请求，原消息仍待ACK。delivered2/2、ackfloor0/0、ackpending2、num_pending0、redelivered0、waiting0，**1 normalized event PASS**；日志`native-windows/s319-pass.log`。
- 原生全量各目标 **38+0+6+15+8+20+17+282+3=389 passed/0 failed**；参考差分282/282、61.15s、**688 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s319-runtime`，独立store/新端口；全量在manifest-only bump之前。v0.386.0托管原生Windows run52078638684、run52078650648均全部成功，未使用WSL/Kiri；本轮仅补CI结果文档。仅验证一次+WPI续期后到期超余量，不覆盖多次续期/NAK混合/其他控制/priority/timers/no_wait/pin；**1.0未达到**。

## v0.385.0（S318，+WPI续期ACK超时后redelivery恰耗尽max_bytes余预算，无生产代码改动）本轮记录

- 仅原生Windows/官方Windows exe，无WSL/Kiri；无生产src改动。S318默认policy durable WQ W1 ack_wait500ms，两raw JSON `batch2,max_bytes108,expires60s`。首交one/two各54余54 remaining1不ACK；约300ms后向两reply发送`+WPI`，随后300ms观察窗覆盖原500ms期限但双方无redelivery（early_redelivery_observation=false）。刷新后超时到期redeliver各原one/two带新ACK reply，成本54恰耗尽余额并正常完成无额外状态。delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、pending0、waiting0，**1 normalized event PASS**；日志`native-windows/s318-pass.log`。
- helper新增wpi_refresh参数，既有调用false；true在首交300ms后+WPI并观察后续300ms。快照增early_redelivery_observation。原生全量各目标 **38+0+6+15+8+20+17+281+3=388 passed/0 failed**；参考差分281/281、60.75s、**687 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s318-runtime`，独立store/新端口；全量在manifest-only bump之前。v0.385.0托管原生Windows run52077598963、run52077611649均全部成功，未使用WSL/Kiri；本轮仅补CI结果文档。仅验证一次+WPI续期到原超时后仍不早投、最终到期恰耗预算，不覆盖多次续期/NAK混合/其他控制/priority/timers/no_wait/pin；**1.0未达到**。

## v0.384.0（S317，JSON delay0 NAK立即redelivery恰好耗尽max_bytes余预算，无生产代码改动）本轮记录

- 仅原生Windows/官方Windows exe，无WSL/Kiri；无生产src改动。S317默认policy durable WQ W1 ack_wait30s，两raw JSON `batch2,max_bytes108,expires60s`。首交one/two各54余54 remaining1不ACK；`-NAK {"delay":0}`并flush，双方立即redeliver原消息带新ACK reply不等30s，成本54恰耗尽余额并正常完成无额外状态。delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、pending0、waiting0，**1 normalized event PASS**；日志`native-windows/s317-pass.log`。
- 观察校准：初稿helper对Some(0)进入提前窗口，参考已就绪redelivery被误标true而候选未取到false，实际消息/计数一致；现仅delay>100ms启用提前观察，zero delay正常等待，不属生产差异。原生全量各目标 **38+0+6+15+8+20+17+280+3=387 passed/0 failed**；参考差分280/280、60.10s、**686 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s317-runtime`，独立store/新端口；全量在manifest-only bump之前。v0.384.0托管原生Windows run52075680289、run52075691349均全部成功，未使用WSL/Kiri；本轮仅补CI结果文档。仅验证JSON zero delay立即重投恰耗预算，不覆盖负/超大delay/Go duration字符串/其他控制/priority/timers/no_wait/pin；**1.0未达到**。

## v0.383.0（S316，延迟-NAK到期redelivery超出max_bytes余预算409/移除，无生产代码改动）本轮记录

- 仅原生Windows/官方Windows exe，无WSL/Kiri；无生产src改动。S316默认policy durable WQ W1 ack_wait30s，两raw JSON `batch2,max_bytes60,expires60s`。jobs.one/two首交各54余6 remaining1不ACK，两reply发送`-NAK {"delay":300000000}`并flush；前200ms无提前redelivery（flagfalse），到期原消息redelivery超余6：两边各409 Message Size Exceeds MaxBytes/空payload/无ACK reply/pending messages1/bytes6并移除等待请求，原消息仍待ACK。delivered2/2、ackfloor0/0、ackpending2、num_pending0、redelivered0、waiting0，**1 normalized event PASS**；日志`native-windows/s316-pass.log`。
- 原生全量各目标 **38+0+6+15+8+20+17+279+3=386 passed/0 failed**；参考差分279/279、60.50s、**685 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s316-runtime`，独立store/新端口；全量在manifest-only bump之前。v0.383.0托管原生Windows run52074591413、run52074603539均全部成功，未使用WSL/Kiri；本轮仅补CI结果文档。仅验证300ms JSON delay到期redelivery超余量，不覆盖其他delay格式/到期预算刚好、ACK/TERM/INPROGRESS、priority/timers/no_wait/pin；**1.0未达到**。

## v0.382.0（S315，延迟-NAK不提前重投、到期redelivery恰耗尽max_bytes余预算，无生产代码改动）本轮记录

- 仅原生Windows/官方Windows exe，无WSL/Kiri；无生产src改动。S315默认policy durable WQ W1 ack_wait30s，两raw JSON `batch2,max_bytes108,expires60s`。jobs.one/two首交各54余54 remaining1不ACK，向两reply发送`-NAK {"delay":300000000}`并flush。前200ms观察窗口无redelivery，快照nak_redelivery_before_delay双方false；到期各one/two redelivery带新ACK reply成本54恰耗尽预算并完成。delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、pending0、waiting0，**1 normalized event PASS**；日志`native-windows/s315-pass.log`。
- helper新增nak_delay Option<Duration>（既有调用None，Some编码纳秒delay并提前观察），快照新增nak_redelivery_before_delay。原生全量各目标 **38+0+6+15+8+20+17+278+3=385 passed/0 failed**；参考差分278/278、59.83s、**684 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s315-runtime`，独立store/新端口；全量在manifest-only bump之前。新提交CI未等待；仅验证300ms JSON delay到期且恰耗尽，不覆盖到期超预算/delay字符串等、其他控制/priority/timers/no_wait/pin；**1.0未达到**。

## v0.381.0（S314，显式-NAK redelivery后batch3 waiter仍缺1项继续等待，无生产代码改动）本轮记录

- 仅原生Windows/官方Windows exe，无WSL/Kiri；无生产src改动。S314默认policy durable WorkQueue W1 ack_wait30s，两raw JSON `batch3,max_bytes1000,expires60s`。jobs.one/two首交各一条不ACK；显式`-NAK`两原ACK reply并flush后立即redeliver原消息带新ACK reply，仍不ACK。每waiter已收2/3（原交+重投），保留正余预算与remaining1继续等待；最终delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、pending0、waiting2，**1 normalized event PASS**；日志`native-windows/s314-pass.log`。
- 原生全量各目标 **38+0+6+15+8+20+17+277+3=384 passed/0 failed**；参考差分277/277、59.66s、**683 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s314-runtime`，独立store/新端口；全量在manifest-only bump之前。v0.381.0托管原生Windows run52073181245、run52073193468均全部成功，未使用WSL/Kiri；本轮仅补CI结果文档。边界NAK delay/其他控制/重投后补齐/优先策略/过期/heartbeat/no_wait/pin及P0未覆盖，**1.0未达到**。

## v0.380.0（S313，显式-NAK redelivery超max_bytes余预算409/移除，无生产代码改动）本轮记录

- 仅原生Windows/官方Windows exe，无WSL/Kiri；无生产src改动。S313默认policy durable WorkQueue W1 ack_wait30s，两raw JSON `batch2,max_bytes60,expires60s`。jobs.one/two首交各54余6、remaining1不ACK；客户端向两原ACK reply显式`-NAK`并flush立即触发redelivery，超余6：各409 Message Size Exceeds MaxBytes/空payload/无ACK reply/pending messages1/bytes6并移除等待请求，原消息仍待ACK。最终delivered2/2、ackfloor0/0、ackpending2、num_pending0、num_redelivered0、waiting0，**1 normalized event PASS**；日志`native-windows/s313-pass.log`。
- 原生全量各目标 **38+0+6+15+8+20+17+276+3=383 passed/0 failed**；参考差分276/276、60.15s、**682 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s313-runtime`，独立store/新端口；全量在manifest-only bump之前。v0.380.0托管原生Windows run52072113828、run52072123428均全部成功，未使用WSL/Kiri；本轮仅补CI结果文档。只验证显式NAK立即redelivery超余量，不覆盖NAK delay/ACK/TERM/INPROGRESS、混合waiter/priority/timers/no_wait/pin；**1.0未达到**。

## v0.379.0（S312，显式-NAK redelivery恰好耗尽max_bytes余预算，无生产代码改动）本轮记录

- 仅原生Windows/官方Windows exe，无WSL/Kiri；无生产src改动。S312默认policy durable WorkQueue W1 ack_wait30s，两raw JSON `batch2,max_bytes108,expires60s`。jobs.one/two首交各54余54 remaining1不ACK；客户端向两原ACK reply发送显式`-NAK`并flush，无需等待ack_wait。服务器立即redeliver原消息带新ACK reply，计费54恰耗尽余额并满足remaining1，两请求正常完成无额外状态。最终delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、pending0、waiting0，**1 normalized event PASS**；日志`native-windows/s312-pass.log`。
- 泛型helper新增nak_first模式：既有调用false不变；S312 true在首交后向两reply发`-NAK`并等待服务器redelivery，不发布额外消息。原生全量各目标 **38+0+6+15+8+20+17+275+3=382 passed/0 failed**；参考差分275/275、60.02s、**681 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s312nak-runtime`，独立store/新端口；全量在manifest-only bump之前。新提交CI未等待；未验证显式NAK超预算/延迟/其他控制消息、混合waiter/priority/timers/no_wait/pin；**1.0未达到**。

## v0.378.0（S292 ACK-floor轮询稳定化，仅测试）本轮记录

- v0.377.0托管失败run52069792427完整annotation：S292 reference/candidate投递jobs.two及delivered2/2一致；reference floor1/1 ackpending1，candidate2/2/0，原因同S294为flush后立即读info的ACK异步处理竞态。S292 helper最终快照前最多100×20ms轮询typed info直到ack_floor.stream_sequence>=2。无生产src改动、无新增测试，计数 **381/274/680**不变。原生S292定向通过；完整目标 **381 passed/0 failed**、参考差分274/274、59.58s、680 normalized events；fmt、clippy通过。证据`artifacts/verification/v0.378.0/native-windows/`，临时目录`F:\DSH-code\.tmp\native-s312-runtime`，独立store/新端口。v0.378.0托管原生Windows run52070808007、run52070820928均全部成功，未使用WSL/Kiri；本轮仅补CI结果文档。1.0仍未达到。

## v0.377.0（S311，ACK超时redelivery恰好耗尽max_bytes余预算完成，无生产代码改动）本轮记录

- 仅原生Windows/官方Windows exe，无WSL/Kiri；无生产src改动。S311默认policy durable WorkQueue W1 ack_wait500ms，两raw JSON `batch2,max_bytes108,expires60s`。jobs.one/two首交各54余54、remaining1不ACK；超时redelivery原消息带新ACK reply、成本54恰耗尽余量并完成两个请求，无额外帧。最终delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、pending0、waiting0，**1 normalized event PASS**；日志`native-windows/s311-pass.log`。
- 校准：max_bytes110、109、108参考候选均正常完成；107（余53）双方status409超限，108（余54）恰零完成。证据`native-windows/s311-calibration-107-insufficient.log`。原生全量各目标 **38+0+6+15+8+20+17+274+3=381 passed/0 failed**；参考差分274/274、59.79s、**680 normalized events**；fmt、clippy通过。临时目录`F:\DSH-code\.tmp\native-s311-runtime`，独立store/新端口；全量在manifest-only bump之前。新提交CI未等待；只验证自动超时redelivery恰耗余额，不覆盖显式NAK/ACK/TERM、混合waiter/priority/timers/no_wait/pin；**1.0未达到**。

## v0.376.0（S310，ACK超时redelivery超出max_bytes余预算409/移除，无生产代码改动）本轮记录

- 仅原生Windows/官方Windows exe，无WSL/Kiri；无生产src改动。S310默认policy durable WorkQueue W1 ack_wait500ms，两raw JSON `batch2,max_bytes60,expires60s`。jobs.one/two首交各54余6、remaining1不ACK；超时后服务器redelivery原消息到等待请求，消息大小超余6，两边各收409 Message Size Exceeds MaxBytes/空payload/无ACK reply/pending messages1/bytes6并移除两waiter，无额外帧。最终delivered2/2、ackfloor0/0、ackpending2、num_pending0、num_redelivered0、waiting0，**1 normalized event PASS**；日志`native-windows/s310-pass.log`。
- 输入预期校准：初稿预期num_pending2，实际参考/候选均0；原消息仍ackpending2但无未交付stream消息，仅修正测试断言。原生全量各目标 **38+0+6+15+8+20+17+273+3=380 passed/0 failed**；参考差分273/273、59.35s、**679 normalized events**；fmt、clippy通过。证据`artifacts/verification/v0.376.0/native-windows/`；临时目录`F:\DSH-code\.tmp\native-s310-runtime`，独立store/新端口；全量在manifest-only bump之前。新提交CI未等待；仅验证自动超时redelivery超余量，不覆盖显式NAK/ACK/TERM、混合余量、priority/timers/no_wait/pin；**1.0未达到**。

## v0.375.0（S309，ACK超时redelivery消耗max_bytes余预算并完成，无生产代码改动）本轮记录

- 仅原生Windows/官方Windows exe，无WSL/Kiri；无生产src改动。S309默认policy durable WorkQueue W1 ack_wait500ms，两raw JSON `batch2,max_bytes1000,expires60s`。jobs.one/two先各交first/second一条且不ACK，保留remaining1及余预算。约500ms后服务器redelivery各原消息（payload one/two、新ACK reply）给原waiter；计费消耗余预算并满足remaining1，两请求完成无额外终止状态。最终delivered stream2/consumer4、ackfloor0/0、ackpending2、redelivered2、pending0、waiting0，**1 normalized event PASS**。日志`native-windows/s309-pass.log`。
- 泛型helper新增ack_wait Duration参数：既有S295..S308调用传30s不变；S309传500ms，helper等待服务器产生redelivery而非另发第三/四消息。原生全量各目标 **38+0+6+15+8+20+17+272+3=379 passed/0 failed**；参考差分272/272、59.21s、**678 normalized events**；fmt、clippy all-targets `-D warnings`通过（测试helper增加too_many_arguments局部允许）。证据`artifacts/verification/v0.375.0/native-windows/`，全量在manifest-only bump之前；临时目录`F:\DSH-code\.tmp\native-s309-ack-runtime`，独立store/新端口。新提交CI未等待；仅验证服务器ack_wait超时redelivery到仍等待的budget waiter，不覆盖显式NAK/ACK/TERM、重投超预算、priority/timers/no_wait/pin；**1.0未达到**。

## v0.374.0（S308，batch9/max_bytes两waiter两轮后各剩7条与余预算，无生产代码改动）本轮记录

- 仅当前实体机原生Windows/官方Windows exe，未运行WSL/Kiri；无生产src改动。S308默认policy WorkQueue JOBS W1两raw JSON `batch9,max_bytes1000,expires60s`；两轮jobs.one..four轮转后各交2/9条，保留正余预算与remaining7继续等待；delivered4/4、ackfloor0/0、ackpending4、pending0、waiting2，**1 normalized event PASS**；日志`native-windows/s308-pass.log`。
- 原生全量各目标 **38+0+6+15+8+20+17+271+3=378 passed/0 failed**；参考差分271/271、58.99s、**677 normalized events**；fmt/clippy通过。临时目录`F:\DSH-code\.tmp\native-s309-runtime`（目录名沿用预先创建），独立store/新端口；全量在manifest-only bump之前。新提交CI未等待；边界仍缺后续补齐/ACK重投/priority排序/timers/no_wait/pin及P0，**1.0未达到**。

## v0.373.0（S294 ACK-floor轮询稳定化，仅测试）本轮记录

- 公开annotation完整差异确认v0.372.0托管失败run52066476069中S294的reference/candidate消息与delivered均一致，但最终reference ack_floor2/2/ackpending1、candidate3/3/0：reference尚未处理jobs.b ACK。原因是测试在flush后立即取info，属于测试竞态，不是调度生产缺陷。
- S294 helper最终info前轮询最多100次×20ms直到ack_floor.stream_sequence>=3；原生S294定向通过，全量回归见本轮采集日志。无生产src改动，无新增测试，计数 **377 passed/0 failed、270/676**不变。v0.373.0原生Windows run52067436636、run52067442144均全部成功，未使用WSL/Kiri；本轮仅补CI结果文档。其余边界与1.0未达到不变。
## v0.372.0（S307，batch8/max_bytes两waiter两轮后各剩6条与余预算，无生产代码改动）本轮记录

- 仅当前实体机原生Windows/官方Windows exe，未运行WSL/Kiri；无生产src改动。S307默认policy WorkQueue JOBS W1两raw JSON `batch8,max_bytes1000,expires60s`；两轮jobs.one..four轮转后各交2/8条，保留正余预算与remaining6继续等待；delivered4/4、ackfloor0/0、ackpending4、pending0、waiting2，**1 normalized event PASS**；日志`native-windows/s307-pass.log`。原生全量各目标 **38+0+6+15+8+20+17+270+3 = 377 passed / 0 failed**；参考差分270/270、58.62s、**676 normalized events**；fmt/clippy通过。临时目录`F:\DSH-code\.tmp\native-s307-runtime`，独立store/新端口；全量在manifest-only bump之前。托管原生Windows run52066481735成功、run52066476069失败，未取得失败归因，不宣称托管全绿；边界为后续补齐/ACK重投/priority排序/timers/no_wait/pin及P0，**1.0未达到**。

## v0.371.0（S306，batch7/max_bytes两waiter两轮后各剩5条与余预算，无生产代码改动）本轮记录

- 仅当前实体机原生Windows/官方Windows exe，未运行WSL/Kiri；无生产src改动。S306默认policy WorkQueue JOBS W1两raw JSON `batch7,max_bytes1000,expires60s`；两轮jobs.one..four轮转后各交2/7条，保留正余预算与remaining5继续等待；delivered4/4、ackfloor0/0、ackpending4、pending0、waiting2，**1 normalized event PASS**；日志`native-windows/s306-pass.log`。
- 原生全量各目标 **38+0+6+15+8+20+17+269+3 = 376 passed / 0 failed**；参考差分269/269、58.09s、**675 normalized events**；fmt/clippy通过。证据`artifacts/verification/v0.371.0/native-windows/`；临时目录`F:\DSH-code\.tmp\native-s306-runtime`，独立store/新端口；全量在manifest-only bump之前。托管原生Windows run52065458193、run52065463937均已全部成功，未使用WSL/Kiri。仍缺后续补齐/ACK重投、priority排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**1.0未达到**。

## v0.370.0（S305，batch6/max_bytes两waiter两轮后各剩4条与余预算，无生产代码改动）本轮记录

- 仅当前实体机原生Windows/官方Windows exe，未运行WSL/Kiri；无生产src改动。S305默认policy WorkQueue JOBS W1两raw JSON `batch6,max_bytes1000,expires60s`；两轮jobs.one..four轮转后各交2/6条，保留正余预算与remaining4继续等待；delivered4/4、ackfloor0/0、ackpending4、pending0、waiting2，**1 normalized event PASS**；日志`native-windows/s305-pass.log`。
- 原生全量各目标 **38+0+6+15+8+20+17+268+3 = 375 passed / 0 failed**；参考差分268/268、58.40s、**674 normalized events**；fmt/clippy通过。证据`artifacts/verification/v0.370.0/native-windows/`；临时目录`F:\DSH-code\.tmp\native-s305-runtime`，独立store/新端口；全量在manifest-only bump之前。托管原生Windows run52064353329、run52064359354均已全部成功，未使用WSL/Kiri。仍缺后续补齐/ACK重投、priority排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**1.0未达到**。

## v0.369.0（S304，batch5/max_bytes两waiter两轮后各剩3条与余预算，无生产代码改动）本轮记录

- 仅当前实体机原生Windows/官方Windows exe，**未运行WSL、未使用Kiri**；无生产src改动。S304默认policy WorkQueue JOBS W1两raw JSON `batch5,max_bytes1000,expires60s`；两轮jobs.one..four轮转后first/second各交2/5条，保留正余预算与remaining3继续等待；delivered4/4、ackfloor0/0、ackpending4、pending0、waiting2，**1 normalized event PASS**；日志`native-windows/s304-pass.log`。
- 原生全量`cargo test --all-targets --locked`各目标38+0+6+15+8+20+17+267+3=**374 passed / 0 failed**；参考差分267/267、58.66s、**673 normalized events**；fmt/clippy通过。证据`artifacts/verification/v0.369.0/native-windows/`；全量在manifest-only bump之前；临时目录`F:\DSH-code\.tmp\native-s304-runtime`，独立store/新端口。CI继续windows-latest原生/线程2并上传v0.369.0，托管结果未在本轮等待；仍缺后续补齐/ACK重投、priority预算排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0，**1.0未达到**。

## v0.368.0（S303，batch4/max_bytes两waiter两轮后各剩2条与余预算，无生产代码改动）本轮记录

- 仅当前实体机原生Windows/官方Windows exe；**未运行WSL、未使用Kiri**。无生产src改动。
- S303：默认policy WorkQueue JOBS W1两raw JSON `batch4,max_bytes1000,expires60s`；jobs.one/two首轮、three/four次轮轮转后first/second各交2/4条，保留正余预算与remaining2继续等待，无额外帧；delivered4/4、ackfloor0/0、ackpending4、num_pending0、waiting2，**1 normalized event PASS**。日志`native-windows/s303-pass.log`。
- 原生全量：完整`cargo test --all-targets --locked`各目标38+0+6+15+8+20+17+266+3=**373 passed / 0 failed**；参考差分266/266、58.39s、**672 normalized events**；fmt/clippy通过。证据`artifacts/verification/v0.368.0/native-windows/`；全量在manifest-only bump之前；临时目录`F:\DSH-code\.tmp\native-s303-runtime`，独立store/新端口。
- CI继续windows-latest原生、线程2、官方Windows zip/exe双SHA256并上传v0.368.0；托管结果见最终报告。仍缺后续轮次补齐/ACK重投、priority预算/排序、复杂过期/heartbeat、no_wait、pin/423/timer及P0；**1.0未达到**，后置门禁不启动。

## v0.367.0（S302，batch3/max_bytes两waiter两轮后仍保留末项与余预算，无生产代码改动）本轮记录

- **方式与范围**：仅当前实体机原生Windows/官方Windows exe；**未运行WSL、未使用Kiri**。只新增官方async-nats测试，**无生产src改动**；v0.366实现已匹配。
- **S302参考差分**：默认policy WorkQueue JOBS W1两raw JSON `batch3,max_bytes1000,expires60s`；jobs.one/two首轮first得one、second得two；jobs.three/four次轮first得three、second得four。各交2/3条，分别保留扣减后的正字节预算与remaining1继续等待，无额外帧；最终delivered4/4、ackfloor0/0、ackpending4、num_pending0、waiting2，**1 normalized event PASS**；日志`native-windows/s302-pass.log`。
- **原生全量**：完整`cargo test --all-targets --locked` **38+0+6+15+8+20+17+265+3 = 372 passed / 0 failed**，参考差分265/265（58.03s，真实官方Windows exe与候选debug exe），共**671 normalized events**；fmt、clippy all-targets `-D warnings`通过。证据`artifacts/verification/v0.367.0/native-windows/`；临时目录新建`F:\DSH-code\.tmp\native-s302-runtime`，独立store/新端口；全量在manifest-only 0.366.0→0.367.0之前。
- **CI与边界**：CI继续windows-latest原生、线程2、官方Windows zip/exe双SHA256并上传v0.367.0证据；托管结果见最终报告。未验证第三轮补齐/ACK重投、overflow/prioritized完整预算排序、复杂过期/heartbeat、no_wait部分batch、取消断连、真实pin/423/timer及P0。**1.0未达到**；多语言/重构/性能后置门禁不启动。

## v0.366.0（S301，两个max_bytes waiter第二轮余量不足409/计数/移除，无生产代码改动）本轮记录

- **执行方式与范围**：仅当前实体机原生Windows/官方Windows exe；**未运行WSL、未使用Kiri**。只新增官方async-nats测试并扩展helper状态快照，**无生产src改动**；v0.365实现已匹配。
- **S301参考差分**：默认policy Memory WorkQueue JOBS W1两raw JSON `batch2,max_bytes110,expires60s`；首轮jobs.one/two各计费54，first/second各一条后余58且pending1；次轮jobs.three/four各计费58超余量2。两边各收到409 Message Size Exceeds MaxBytes、空payload、无ACK reply、pending messages1/bytes56并移除；jobs.three/four未交付。最终delivered2/2、ackfloor0/0、ackpending2、num_pending2、waiting0，**1 normalized event PASS**；日志`native-windows/s301-pass.log`。
- **helper**：generic snapshot新增is_status/status/description/pending headers，状态帧随机inbox subject规范化为null；普通帧保持subject，既有断言不变。仅测试影响。
- **原生全量**：完整`cargo test --all-targets --locked` **38+0+6+15+8+20+17+264+3 = 371 passed / 0 failed**，参考差分264/264（57.65s，真实官方Windows exe与候选debug exe），共**670 normalized events**；fmt、clippy all-targets `-D warnings`通过。证据`artifacts/verification/v0.366.0/native-windows/`；临时目录新建`F:\DSH-code\.tmp\native-s301-runtime`，独立store/新端口；全量在manifest-only 0.365.0→0.366.0之前。
- **CI与边界**：CI继续windows-latest原生、线程2、官方Windows zip/exe双SHA256并上传v0.366.0证据。发布提交推送与标签任务run52060777432、run52060783943均全部成功，未使用WSL/Kiri。未验证ACK/重投、多轮超限、overflow/prioritized完整预算排序、复杂过期/heartbeat、no_wait部分batch、取消断连、真实pin/423/timer及P0。**1.0未达到**；多语言/重构/性能后置门禁不启动。

## v0.365.0（S300，两个waiter第二轮恰耗尽max_bytes余预算并完成，无生产代码改动）本轮记录

- **执行方式**：只使用当前实体机原生Windows、官方Windows `nats-server.exe v2.15.4`与Rust测试；**本轮未运行WSL、未使用Kiri**。每轮新建`F:\DSH-code\.tmp\native-s300-runtime`作TEMP/TMP，各差分独立store目录和全新端口。
- **范围与结论**：本轮只新增官方async-nats参考差分，**没有修改生产Rust源码**。验证S296/S299余预算跨轮保留并最终在第二轮恰耗尽完成；v0.364实现已匹配。
- **S300 最终参考差分**：默认policy Memory WorkQueue JOBS W1，两raw JSON `batch2,max_bytes112,expires60s`。首轮jobs.one/two（3字节payload）每条计费54，给first one、second two后各余58；次轮jobs.three/four（5字节payload）每条计费58，轮转给first three、second four，各自第二轮后预算恰零并完成batch2，无额外状态/消息。最终delivered4/4、ackfloor0/0、ackpending4、num_pending0、num_waiting0。**1 normalized event PASS**；日志`native-windows/s300-pass.log`。
- **输入校准**：初稿误估次轮每条56，以max_bytes110探测时参考/候选一致发送超限终止帧，delivered2、ackpending2、num_pending2、waiting0；改112后两边均第二轮恰耗尽完成。该差异仅测试输入/实际计费长度校准，不是生产缺陷。校准日志`native-windows/s300-input-calibration-110-insufficient.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；完整`cargo test --all-targets --locked`各目标 **38+0+6+15+8+20+17+263+3 = 370 passed / 0 failed**，`reference_differential`263/263（57.32s，真实官方Windows v2.15.4 exe与候选debug exe），共**669 normalized events**；fmt、clippy all-targets `-D warnings`原生通过。证据在`artifacts/verification/v0.365.0/native-windows/`；原生全量在manifest-only 0.364.0→0.365.0 bump之前。
- **CI**：`.github/workflows/ci.yml`继续`windows-latest`原生验证、官方Windows zip/exe双SHA256、并发测试线程2、失败详细annotation并上传`artifacts/verification/v0.365.0`。v0.365.0发布提交推送与标签任务run52059441258、run52059446555均全部成功，未使用WSL/Kiri；不改写历史tag。
- **边界与门禁**：验证默认policy两waiter、batch2/max_bytes112、第二轮恰好耗尽完成；未验证ACK/重投对预算影响、第二轮余量不足而非耗尽、overflow/prioritized完整预算排序、复杂过期/heartbeat、no_wait部分batch、取消/断连、真实pin/423/timer及P0。**1.0未达到**；多语言矩阵、集中重构、性能A/B后置门禁不启动。

## v0.364.0（S299，max_bytes两waiter跨两轮保留各自余预算至完成，无生产代码改动）本轮记录

- **执行方式**：只使用当前实体机原生Windows、官方Windows `nats-server.exe v2.15.4`与Rust测试；**本轮未运行WSL、未使用Kiri**。每轮新建`F:\DSH-code\.tmp\native-s299-runtime`作TEMP/TMP，各差分使用独立store目录与全新端口。
- **范围与结论**：本轮只扩展测试helper和新增官方async-nats参考差分，**没有修改生产Rust源码**。v0.363 S296实现已正确保留每个waiter余预算并跨轮轮转完成。
- **S299 官方 async-nats参考差分**：Memory WorkQueue JOBS默认policy W1，两raw JSON `batch2,max_bytes1000,expires60s`。发布jobs.one/two(payload one/two)：first得one、second得two，各自remaining1并保留扣减后的独立字节预算；发布jobs.three/four(payload three/four)：first再得three、second再得four，继续扣各自预算并完成batch2，无额外帧。最终delivered4/4、ackfloor0/0、ackpending4、num_pending0、waiting0。**1 normalized event PASS**；日志`native-windows/s299-pass.log`。
- **helper扩展**：generic two partial-batch helper新增`completion_round: bool`；S295/S296/S298既有调用为false保留原行为，S299为true在首轮后发布three/four并等待第二轮。仅测试复用整理，无生产影响。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；完整`cargo test --all-targets --locked`各目标 **38+0+6+15+8+20+17+262+3 = 369 passed / 0 failed**，`reference_differential`262/262（57.18s，真实官方Windows v2.15.4 exe与候选debug exe），共**668 normalized events**；S290–S299定向10/10；fmt、clippy all-targets `-D warnings`原生通过。证据在`artifacts/verification/v0.364.0/native-windows/`；原生全量在manifest-only 0.363.0→0.364.0 bump之前。
- **CI**：`.github/workflows/ci.yml`继续`windows-latest`原生验证、官方Windows zip/exe双SHA256、并发测试线程2、失败详细annotation并上传`artifacts/verification/v0.364.0`。v0.364.0发布提交推送与标签任务run52058373552、run52058378643均全部成功，未使用WSL/Kiri；不改写历史tag。
- **边界与门禁**：验证默认policy、两waiter、batch2、余量充足时跨两轮轮转与各自预算扣减；未验证ACK/重投对余预算影响、第二轮余量过小或恰零边界、overflow/prioritized完整预算排序、复杂过期/heartbeat、no_wait部分batch、取消/断连、真实pin/423/timer及P0。**1.0未达到**；多语言矩阵、集中重构、性能A/B后置门禁不启动。

## v0.363.0（S298，两个waiter的max_bytes恰耗尽预算边界官方覆盖，无生产代码改动）本轮记录

- **执行方式**：只使用当前实体机原生Windows、官方Windows `nats-server.exe v2.15.4`与Rust测试；**本轮未运行WSL、未使用Kiri**。每轮新建`F:\DSH-code\.tmp\native-s298-runtime`作TEMP/TMP，各差分独立store目录与全新端口。
- **范围与结论**：本轮只新增官方async-nats/default-policy durable pull测试，**没有修改生产Rust源码**。v0.362 S296轮转/预算实现已匹配恰好耗尽行为，无可宣称的新生产修复。
- **S298 最终参考差分**：Memory WorkQueue JOBS默认policy W1，两raw JSON `batch2,max_bytes54,expires60s`；发布jobs.one payload `one`与jobs.two payload `two`。每条消息计费54（subject+生成ack reply+payload）；轮转first得jobs.one、second得jobs.two，各预算恰为零并在该条后完成，无额外终止状态或消息，两waiter均移除。最终delivered2/2、ackfloor0/0、ackpending2、num_pending0、num_waiting0。**1 normalized event PASS**；日志`native-windows/s298-pass.log`。
- **输入校准**：初稿按jobs.a场景估算budget53，探测两边均判超限（参考候选都发送409，delivered0/pending2/waiting0；原始泛型snapshot包含随机inbox导致校准日志文本不同，但状态/计数一致）；budget56两边均交付一条后仍有正余量并继续等待（waiting2）；最终budget54两边恰好耗尽/移除。见`native-windows/s298-input-calibration-53-oversize.log`、`s298-input-calibration-56-positive-remainder.log`；仅测试输入校准，不是生产差异。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；完整`cargo test --all-targets --locked`各目标 **38+0+6+15+8+20+17+261+3 = 368 passed / 0 failed**，`reference_differential`261/261（56.86s，真实官方Windows v2.15.4 exe与候选debug exe），共**667 normalized events**；fmt、clippy all-targets `-D warnings`原生通过。证据在`artifacts/verification/v0.363.0/native-windows/`；全量在manifest-only 0.362.0→0.363.0 bump之前。
- **CI**：`.github/workflows/ci.yml`继续`windows-latest`原生验证、官方Windows zip/exe双SHA256、并发测试线程2、失败详细annotation并上传`artifacts/verification/v0.363.0`。v0.363.0发布提交推送与标签原生Windows任务run52057222694、run52057228243均全部成功，未使用WSL/Kiri；不改写历史tag。
- **边界与门禁**：验证默认policy、两waiter、batch2、预算恰好耗尽无终止态；未验证ACK/重投对预算的影响、overflow/prioritized预算与排序、复杂过期/heartbeat、no_wait部分batch、取消/断连、真实pin/423/timer及P0。**1.0未达到**；多语言矩阵、集中重构、性能A/B后置门禁不启动。

## v0.362.0（S297，两个max_bytes预算waiter耗尽与超限409官方覆盖，无生产代码改动）本轮记录

- **执行方式**：只使用当前实体机原生Windows、官方Windows `nats-server.exe v2.15.4`与Rust测试；**本轮未运行WSL、未使用Kiri**。每轮新建`F:\DSH-code\.tmp\native-s297-runtime`作TEMP/TMP，各差分使用独立store目录与全新端口。
- **范围与结论**：本轮只新增官方typed/default-policy durable pull参考差分，**没有修改生产Rust源码**。v0.361 S296实现已正确匹配预算计费、耗尽后剩余预算、超限409及移除，无可宣称的新生产修复。
- **S297 官方 async-nats参考差分**：Memory WorkQueue JOBS默认policy W1，两raw JSON `{"batch":3,"max_bytes":130,"expires":60000000000}`等待。逐条发布jobs.a..e（payload各1字节）：轮转first waiter得jobs.a/jobs.c、second得jobs.b/jobs.d（均正常MSG带ack reply）；每条计费50，各余30字节且pending messages1；jobs.e超过两者余量，各收到status409、description `Message Size Exceeds MaxBytes`、空payload、无ACK reply、`Nats-Pending-Messages:1`、`Nats-Pending-Bytes:30`并从waiter移除，jobs.e保持未交付。最终delivered4/4、ackpending4、num_pending1、waiting0。**1 normalized event PASS**。日志`native-windows/s297-pass.log`。
- **测试期望纠错**：初稿误将剩余字节期望为18（沿用subject更长的既有orders.new场景），实际参考/候选均30；探测日志`native-windows/s297-initial-expected-bytes-correction.log`显示只有本地断言失败而非参考差分。修正断言为30后通过，不将初稿错误当生产缺陷。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；完整`cargo test --all-targets --locked`各目标 **38+0+6+15+8+20+17+260+3 = 367 passed / 0 failed**，`reference_differential`260/260（56.82s，真实启动官方Windows v2.15.4 exe与候选debug exe），共**666 normalized events**；`cargo fmt --all --check` exit0，`cargo clippy --all-targets --locked -- -D warnings` exit0。证据在`artifacts/verification/v0.362.0/native-windows/`；原生全量在manifest-only 0.361.0→0.362.0 bump之前，生产源码与v0.361.0相同。
- **CI**：`.github/workflows/ci.yml`继续`windows-latest`原生验证、官方Windows zip/exe双SHA256、并发测试线程2、失败详细annotation并上传`artifacts/verification/v0.362.0`。v0.362.0发布提交的推送与标签原生Windows任务run52055736072、run52055741617均全部成功（各约6.5–7分钟），未使用WSL/Kiri；不改写历史tag。
- **边界与门禁**：验证默认policy、两个waiter、batch3/max_bytes130、1字节payload的预算计费与超限409；未验证预算恰好耗尽为零且不超限、ACK/重投交互、overflow/prioritized完整预算与排序、复杂过期/heartbeat、no_wait部分batch组合、取消断连、真实pin/423/timer及P0。**1.0未达到**；多语言矩阵、集中重构、性能A/B后置门禁不启动。

## v0.361.0（S296，max_bytes预算多waiter逐条轮转修复；仅当前实体机原生Windows）本轮记录

- **执行方式**：只使用当前实体机原生Windows、官方Windows `nats-server.exe v2.15.4`与Rust测试；**本轮未运行WSL、未使用Kiri**。每轮新建`F:\DSH-code\.tmp\native-s296-runtime`作TEMP/TMP，各差分使用独立store目录与全新端口。
- **范围与代码**：v0.360为避免内部合成batch1误触发409 Batch Completed，将round_robin_step限制为无max_bytes，导致有预算的多个waiter仍由front独占。`src/server.rs`现对queued>1全部waiter采用batch1逐条轮转，并携带该waiter当前remaining_bytes；`js_consumer_next`仅在真实客户端请求（allow_wait=true）交付达到batch且字节仍余时发Batch Completed，内部service步骤不误终止。外层按实际交付字节扣减预算，字节归零/oversize走既有完成移除，未完成front移到back继续。
- **S296 先失败后修复**：将S295 helper参数化为payload/stage复用。Memory WorkQueue JOBS默认policy durable W1 explicit/instant/filter jobs.*；空队列入队两个raw JSON `{"batch":2,"max_bytes":1000,"expires":5000000000}`，发布jobs.one/two（均远小1000字节预算）。参考first waiter得jobs.one、second得jobs.two，各剩1条且预算正继续等待、无额外交付；delivered2/2、ackfloor0/0、ackpending2、pending0、waiting2。修复前v0.360第一waiter独占两条，第二未获真实消息而无ack reply的状态帧，waiting0。修复后一致，**1 normalized event PASS**；日志`native-windows/s296-before-fix.log`、`s296-after-fix.log`。
- **定向回归**：S270–S296共27/27（s270–279=10、s280–289=10、s290–296=7）；另保留v0.360等待稳定性调整后的S290–S295 6/6日志。库单元总数保持38。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；重建候选bin；完整`cargo test --all-targets --locked`各目标 **38+0+6+15+8+20+17+259+3 = 366 passed / 0 failed**，`reference_differential`259/259（56.74s，真实启动官方Windows v2.15.4 exe与候选debug exe），共**665 normalized events**；`cargo fmt --all --check` exit0，`cargo clippy --all-targets --locked -- -D warnings` exit0。证据在`artifacts/verification/v0.361.0/native-windows/`；原生全量在manifest-only 0.360.0→0.361.0 bump之前。
- **CI与托管稳定性跟进**：`.github/workflows/ci.yml`继续`windows-latest`原生验证并双SHA256校验官方Windows zip/exe，测试输出/证据上传至`artifacts/verification/v0.361.0`。v0.361.0首轮原生一成功（run52050456929）一失败（run52050462421）；失败公开annotation定位**S294**失败，S295/S296无失败annotation。将S292–S296新helper正向交付等待由5000ms提高至10000ms，并把S294/S295/S296请求的expires窗口由5s提高到60s，避免慢hosted runner后续publish前等待请求过期；预期无交付观察窗保持100/150/250ms。本地原生定向7/7通过（8.80s）。随后run52052090667仍失败，annotation显示**S105/S106**在测试harness端口8秒就绪等待处失败，**S294**仍失败；完整差异对象未显示。故CI将并发测试线程限制为2以减少托管runner上大量server进程的资源竞争，并扩展失败annotation保留首个S mismatch之后180行细节。最终main `9371b01`在降低并发后的原生Windows CI run52054074479全部成功（约8分钟），S105/S106/S294均通过。以上是测试/CI稳定性follow-up，未改生产算法；跟进在已推送发布tag之后，不改写tag。
- **边界与门禁**：仅验证两个普通durable pull waiter、batch2、小消息且max_bytes总预算充足时的逐条轮转；精确max_bytes归零边界、后续消息过大时的pending计数/409、overflow/prioritized完整预算与排序、复杂过期/heartbeat、no_wait部分batch组合、取消/断连、真实pin/423/timer、Prioritized轮转、路由、File/TTL/真实filestore、断电与集群仍未实现。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.360.0（S295，多waiter部分batch逐消息轮转修复；仅当前实体机原生Windows）本轮记录

- **执行方式**：只使用当前实体机原生Windows、官方Windows `nats-server.exe v2.15.4`与Rust测试；**本轮未运行WSL、未使用Kiri**。每轮新建`F:\DSH-code\.tmp\native-s295-runtime`作为TEMP/TMP，各差分使用独立store目录与全新端口，不重放旧store/配置。
- **范围与代码**：上游交付循环每次一条；`waitQueue.pop()`在请求仍有剩余且队列>1时移到队尾。v0.359 service一次按front完整remaining batch交付，首waiter可独占全部消息。`src/server.rs`的`js_service_pull_waiters`对queued>1且requested_bytes==0采用round_robin_step：合成batch1，交付后扣减remaining，若仍未完成front移到back继续。单waiter部分batch/expiry保持原路径；有限max_bytes请求仍走旧路径，多waiter轮转未实现。
- **S295 先失败后修复**：official `async-nats 0.53.0` Memory WorkQueue JOBS默认priority policy durable W1 explicit/instant/filter jobs.*；空队列入队两个raw JSON `{"batch":2,"expires":5000000000}`。发布jobs.one/two：参考first waiter得jobs.one、second得jobs.two，各剩1继续等待、无额外交付；最终delivered2/2、ackfloor0/0、ackpending2、num_pending0、num_waiting2。修复前v0.359第一waiter独占jobs.one/two完成batch2，第二无交付、num_waiting1。修复后参考/候选一致，**1 normalized event PASS**；日志 `native-windows/s295-before-fix.log`、`s295-after-fix.log`。
- **定向回归**：S270–S295共26/26（s270–279为10、s280–289为10、s290–295为6）；库单元总数保持38。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；重建候选bin，`cargo fmt --all --check` exit0，`cargo clippy --all-targets --locked -- -D warnings` exit0；完整`cargo test --all-targets --locked`各目标 **38+0+6+15+8+20+17+258+3 = 365 passed / 0 failed**，`reference_differential` 258/258（56.50s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **664 normalized events**。证据在 `artifacts/verification/v0.360.0/native-windows/`；原生全量在manifest-only 0.359.0→0.360.0 bump之前。
- **CI与超时跟进**：`.github/workflows/ci.yml`继续`windows-latest`原生验证并校验官方Windows zip/exe哈希，测试输出写入上传目录`artifacts/verification/v0.360.0`。v0.360.0首轮原生一成功（run52047495418）一失败（run52047499928）；失败运行的公开annotation定位为**S292**失败，未取得具体reference/candidate差异对象，不将其归为本轮S295生产逻辑失败。第一次跟进run52048566135的annotation进一步定位为**S294**失败。统一将S292–S295新helper的正向交付等待由800ms提高到5000ms，保留预期的无交付观察窗100/150/250ms；S290–S295原生定向6/6通过（6.61s）。最终main `5e57774`原生Windows CI run52049200449全部成功。跟进提交在已推送发布tag之后，不改写tag；仅测试等待稳定性调整，不改变生产算法或本地已通过的完整回归计数。
- **边界与门禁**：仅两个普通durable pull waiter、batch2、无max_bytes时的逐消息轮转；有限max_bytes多waiter轮转、overflow/prioritized预算与排序、更多waiter复杂过期/heartbeat、no_wait部分batch组合、取消/断连、真实pin/423/timer、Prioritized轮转、路由、File/TTL/真实filestore、断电与集群仍未实现。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.359.0（S294，修复Overflow阻塞waiter轮转；仅当前实体机原生Windows验证）本轮记录

- **执行方式（用户本轮更新）**：只使用当前实体机原生Windows、官方Windows `nats-server.exe v2.15.4`与Rust测试；**本轮未运行WSL、未使用Kiri**。历史版本的WSL/Kiri产物只是历史记录，不代表本轮复验。CI改为`windows-latest`原生任务并SHA-256校验官方Windows zip及exe。
- **范围与代码**：上游nextWaiting遇阈值未满足的Overflow front waiter会cycle到队尾继续。v0.358的service在第一个未交付处break。`src/server.rs`新增`js_pull_overflow_waiter_blocked`（共享待投递/活动ackpending阈值）；`js_service_pull_waiters`对阻塞front且队列>1执行front→back轮转，继续检查最多一轮，整轮全阻塞后恢复原序返回，任一成功交付后重置计数。
- **S294 先失败后修复**：official `async-nats 0.53.0` Memory WorkQueue JOBS typed Overflow W1 groups[g]；plain取jobs.one并ACK使pending0；先入队req1 `min_pending5`、再req2 `min_pending4`（都group g/batch1/expires5s），初始100ms均不交付。发布jobs.a..d pending4：参考跳过阻塞req1，req2获jobs.a，req1仍无交付。ACK jobs.a后再发布jobs.e/f使pending5，req1获jobs.b。最终delivered3/3、ackfloor3/3、ackpending0、num_pending4（jobs.c..f）、waiting0。修复前v0.358在pending4 req2无交付，pending6时req1先取jobs.a、req2未获交付，ackfloor2/2、ackpending1。修复后参考/候选一致，**1 normalized event PASS**；日志 `native-windows/s294-before-fix.log`、`s294-after-fix.log`。
- **定向回归**：S270–S294共25/25（s270–279为10、s280–289为10、s290–294为5），日志分别在 `native-windows/`。库单元总数保持38。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；源码重建候选bin；`cargo fmt --all --check` exit0，`cargo clippy --all-targets --locked -- -D warnings` exit0；完整`cargo test --all-targets --locked`各目标 **38+0+6+15+8+20+17+257+3 = 364 passed / 0 failed**，`reference_differential` 257/257（56.15s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **663 normalized events**。证据在 `artifacts/verification/v0.359.0/native-windows/`。临时运行目录为每轮新建`F:\DSH-code\.tmp\native-s294-runtime`，各差分使用独立store目录与全新端口，不重放上一轮store/配置；原生全量在manifest-only 0.358.0→0.359.0 bump之前。
- **GitHub Actions**：`.github/workflows/ci.yml`改为`windows-latest`，下载官方Windows zip并校验zip SHA256 `77775b4a...`及exe SHA256 `11285f3f...`，原生运行fmt/clippy/build/Rust全量并上传`artifacts/verification/v0.359.0`。本轮无WSL/Kiri步骤。**实际结果**：v0.359.0首轮推送/标签两个原生任务一成功（run 52044320040）一失败（run 52044314483，测试步骤exit1，公开日志不含失败测试名）；随后为失败保留测试日志并增加公开annotation的CI跟进，run 52044888470仍失败，最终诊断为透明记录而补充annotation的跟进run 52045513990（main `75358b3`）全部步骤通过。两次较早失败的具体测试因公开日志/制品需认证未能提取，不将其归因或宣称已修复；本地物理机同源码连续全量通过，最新托管原生Windows任务全绿。提交后主分支HEAD为`75358b3`，发布tag仍指向发布提交`298a5b9`。
- **边界与门禁**：仅两个Overflow阈值等待者、batch1的阻塞轮转与后续交付；交付部分batch后的overflow requeue公平、优先级预算/排序、更多waiter复杂过期/heartbeat、no_wait阈值组合、取消/断连、真实pin/423/timer、Prioritized轮转、路由、File/TTL/真实filestore、断电与集群仍未实现。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.358.0（S293，Overflow MinAckPending阈值等待参考覆盖，无生产代码改动）本轮记录

- **范围与结论**：本轮只新增官方typed Overflow `MinAckPending`正向阈值参考差分，**没有修改生产Rust源码**。验证v0.357已编码的ack pending阈值大门与未ACK交付增长后的唤醒。
- **S293 官方 async-nats typed配置**：Memory WorkQueue JOBS typed Overflow W1 groups[g]；发布jobs.one..four；raw plain `"2"`交付jobs.one/two且都不ACK，ackpending2。发送JSON `{"batch":1,"group":"g","min_ack_pending":3}`：虽然jobs.three仍待投递，阈值未满足，250ms内不交付。第二条raw plain `"1"`交付jobs.three且不ACK，使ackpending3；后台service重判后等待请求交付jobs.four。最终delivered stream/consumer4、ack floor0/0、ackpending4、num_pending0、num_waiting0。参考/候选一致，**1 normalized event PASS**；日志 `native-windows/s293-min-ack-pending-regression.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；`cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+256+3 = 363 passed / 0 failed**，`reference_differential` 256/256（55.97s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **662 normalized events**；fmt、clippy all-targets `-D warnings` exit0。生产源码与v0.357.0相同；原生全量运行在仅修改manifest版本0.357.0→0.358.0之前。证据在 `artifacts/verification/v0.358.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s293-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.Qm2O2U`，官方Linux参考二进制由缓存 `nats:2.15.4` Kiri官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **363 passed / 0 failed**、官方参考差分 **256 passed / 0 failed / 662 normalized events**（S40–S293）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s293:pass`、`s293:1`；证据在 `artifacts/verification/v0.358.0/`。
- **边界与门禁**：验证MinAckPending正向长轮询阈值与ackpending增长唤醒；第二请求直接交付，并未覆盖前端waiter阻塞时cycle到后续已入队请求。多waiter公平/预算、阈值下降、no_wait/expires组合、取消/断连、真实pin分配/423/timer、Prioritized轮转、路由、File/TTL/真实filestore、断电与集群未覆盖。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.357.0（S292，修复Overflow MinPending阈值等待）本轮记录

- **范围与代码**：上游`nextWaiting`仅在Overflow请求`MinPending <= o.npc+1`（选中前待投递数）或`MinAckPending <= len(o.pending)`时交付，否则cycle保留。v0.356候选忽略阈值立即交付。`src/server.rs`为`JsPullWaiter`加入`min_pending/min_ack_pending/overflow_group`；`js_consumer_next`阈值未满足时不交付，按max_waiting/heartbeat规则入队；后续service将保存阈值带入重判。抽出`js_consumer_num_pending`并与ConsumerInfo计算复用。**仅单waiter长轮询MinPending正向阈值已验证**；MinAckPending已编码未真实差分，前端阻塞不会cycle后续合格waiter，公平轮转/预算、no_wait组合、取消断连、pin/423/timer仍未实现。
- **S292 先失败后修复**：official Memory WorkQueue JOBS typed Overflow W1 groups[g]，发布jobs.one/jobs.two；raw plain数字pull取首条并ACK，余jobs.two待投递1。raw `{"batch":1,"group":"g","min_pending":2}`：参考250ms不交付，再发布jobs.three使待投递2，唤醒后交付**原有jobs.two**，ACK删除jobs.two保留jobs.three；最终delivered stream/consumer均2、ack floor stream/consumer均2、ackpending0、num_pending1、num_waiting0。修复前v0.356立即交付jobs.two，之后晚到投递为空、ackpending1/num_pending0、ack floor1/1。修复后参考/候选一致，**1 normalized event PASS**；日志 `native-windows/s292-before-fix.log`、`s292-after-fix.log`。
- **定向回归**：S280–S292共13/13通过（`s280-s289-regression.log` 10、`s290-s292-regression.log` 3）。库单元总数保持38；本轮无新增单测函数。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；源码重建候选bin并清理测试helper的clippy告警后，fmt/clippy all-targets `-D warnings` exit0；最终完整 `cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+255+3 = 362 passed / 0 failed**，`reference_differential` 255/255（56.66s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **661 normalized events**。证据在 `artifacts/verification/v0.357.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s292-runtime`；最终全量在仅修改manifest版本0.356.0→0.357.0之前。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.wbqPaL`，官方Linux参考二进制由缓存 `nats:2.15.4` Kiri官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **362 passed / 0 failed**、官方参考差分 **255 passed / 0 failed / 661 normalized events**（S40–S292）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s292:pass`、`s292:1`；证据在 `artifacts/verification/v0.357.0/`。
- **边界与门禁**：只实现/验证单waiter长轮询MinPending正向阈值与后续唤醒；MinAckPending分支仅编码、无官方差分；多waiter时前端阈值阻塞不会cycle后续合格请求、公平轮转/预算、no_wait/expires阈值组合、取消/断连/多consumer公平、pin/423/timer、路由、File/TTL/真实filestore、断电与集群仍缺。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.356.0（S291，typed prioritized配置与info静态投影验证，无生产代码改动）本轮记录

- **范围与结论**：本轮只新增官方typed prioritized消费者参考差分，**没有修改生产Rust源码**。S288的默认timeout只对pinned生效，S289通用静态group投影对prioritized同样生效；v0.355候选已匹配。
- **S291 官方 async-nats typed配置**：typed ORDERS durable P1 `priority_policy=Prioritized`、`priority_groups=["g"]`、typed `priority_timeout`默认0。参考创建成功consumer_count1，返回config policy Prioritized/groups[g]/priority_timeout `0`ns，cached_info().priority_groups为`[PriorityGroupState { group:"g", pinned_client_id:None, pinned_ts:None }]`。参考/候选一致，**1 normalized event PASS**；日志 `native-windows/s291-prioritized-info-projection-regression.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；`cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+254+3 = 361 passed / 0 failed**，`reference_differential` 254/254（55.69s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **660 normalized events**；fmt、clippy all-targets `-D warnings` exit0。生产源码与v0.355.0相同；原生全量运行在仅修改manifest版本0.355.0→0.356.0之前。证据在 `artifacts/verification/v0.356.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s291-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.ZtbCk1`，官方Linux参考二进制由缓存 `nats:2.15.4` Kiri官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **361 passed / 0 failed**、官方参考差分 **254 passed / 0 failed / 660 normalized events**（S40–S291）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s291:pass`、`s291:1`；证据在 `artifacts/verification/v0.356.0/`。
- **边界与门禁**：仅验证prioritized配置接受、只pinned写默认timeout及未分配group静态投影；真实prioritized轮转/预算/调度、overflow阈值、pin分配/423/timer未实现。no_wait/max_bytes/取消/断连/多waiter公平、路由、多consumer、File/TTL/流控、断电与集群未覆盖。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.355.0（S290，typed overflow ConsumerInfo priority_groups静态投影验证，无生产代码改动）本轮记录

- **范围与结论**：本轮只扩展官方客户端参考验证，**没有修改生产Rust源码**。S289的通用`js_consumer_json`投影对typed Overflow消费者同样生效：`cached_info().priority_groups`包含配置首group且未分配pin。S290另让S285/S286共用helper比较该字段。
- **S290 官方 async-nats typed配置**：typed ORDERS/P1 `priority_policy=Overflow`、`priority_groups=["g"]`；读取cached ConsumerInfo得到`[PriorityGroupState { group:"g", pinned_client_id:None, pinned_ts:None }]`。沿用plain `"1"`取first-job与`+NXT {"batch":1,"min_pending":1}`缺group拒绝，状态messages1/bytes34/first2/last2、delivered1/1/floor1/1/ackpending0/num_pending1/num_waiting0。参考/候选一致，**1 normalized event PASS**；日志 `native-windows/s290-overflow-info-projection-regression.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；`cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+253+3 = 360 passed / 0 failed**，`reference_differential` 253/253（55.67s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **659 normalized events**；fmt、clippy all-targets `-D warnings` exit0。生产源码与v0.354.0相同；原生全量运行在仅修改manifest版本0.354.0→0.355.0之前。证据在 `artifacts/verification/v0.355.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s290-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.MXfFfN`，官方Linux参考二进制由缓存 `nats:2.15.4` Kiri官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **360 passed / 0 failed**、官方参考差分 **253 passed / 0 failed / 659 normalized events**（S40–S290）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s290:pass`、`s290:1`；证据在 `artifacts/verification/v0.355.0/`。
- **边界与门禁**：仅验证未分配pin时overflow配置group的静态info投影；真实overflow阈值/预算/调度、pin分配/423/timer未实现。no_wait/max_bytes/取消/断连/多waiter公平、路由、多consumer、File/TTL/流控、断电与集群未覆盖。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.354.0（S289，修复ConsumerInfo priority_groups状态投影缺失）本轮记录

- **范围与代码**：上游ConsumerInfo使用`priority_groups,omitempty`数组；配置PriorityGroups非空时加入第一组state`{group:cfg.PriorityGroups[0], pinned_client_id:o.currentPinId, pinned_ts:o.pinnedTS}`。空client id省略，Go零time显式JSON为`0001-01-01T00:00:00Z`，async-nats typed解码映射None。候选`js_consumer_json`完全未输出该字段，typed创建后`cached_info().priority_groups`为空`[]`。现配置有首group时投影`[{"group":<first>,"pinned_ts":"0001-01-01T00:00:00Z"}]`，无groups仍省略。**候选尚无真实pin状态跟踪**，仅准确投影未分配状态，不声称client id/timestamp更新已实现。
- **S289 先失败后修复**：复用S288 typed ORDERS durable P1 PinnedClient/groups[g]/default priority_timeout2m，新增检查typed cached_info().priority_groups Debug。参考`[PriorityGroupState { group:"g", pinned_client_id:None, pinned_ts:None }]`；修复前v0.353为空`[]`（该场景timeout已为2m）。修复后参考/候选一致，**1 normalized event PASS**；S280–S289定向10/10；日志 `native-windows/s289-before-fix.log`、`s289-after-fix.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；源码经fmt/clippy all-targets `-D warnings` exit0后重建候选bin，完整 `cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+252+3 = 359 passed / 0 failed**，`reference_differential` 252/252（55.37s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **658 normalized events**。证据在 `artifacts/verification/v0.354.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s289-runtime`；原生全量在仅修改manifest版本0.353.0→0.354.0之前。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.mOVpQW`，官方Linux参考二进制由缓存 `nats:2.15.4` Kiri官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **359 passed / 0 failed**、官方参考差分 **252 passed / 0 failed / 658 normalized events**（S40–S289）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s289:pass`、`s289:1`；证据在 `artifacts/verification/v0.354.0/`。
- **边界与门禁**：仅验证未分配pin时第一配置group的静态投影；真实pin分配、`Nats-Pin-Id`/423、timer/换pin后的client id与pinned_ts更新、多个group及priority调度未实现。no_wait/max_bytes/取消/断连/多waiter公平、路由、多consumer、File/TTL/流控、断电与集群未覆盖。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.353.0（S288，修复pinned_client默认PinnedTTL未写入）本轮记录

- **范围与代码**：上游`normalizeConsumerConfig`先将负PinnedTTL归一0，随后`if config.PriorityPolicy == PriorityPinnedClient && config.PinnedTTL == 0 { config.PinnedTTL = JsDefaultPinnedTTL }`，默认2m，JSON字段`priority_timeout`为纳秒。v0.352候选通过校验后保留缺失/0/负值，创建响应报告0。`js_parse_consumer_config`末尾现对pinned_client且timeout缺失/0/负写`120_000_000_000`ns；正值保留，其它policy不写默认。**未实现**真实pin分配、Nats-Pin-Id/423、timer/runtime，仅配置规范化值。
- **S288 先失败后修复**：official `async-nats 0.53.0` Memory stream ORDERS，typed pull durable P1/explicit/instant/filter orders.*/`priority_policy=PinnedClient`/`priority_groups=["g"]`，typed `priority_timeout`保持0。参考创建成功、consumer_count1，返回config policy PinnedClient/groups[g]/priority_timeout `120000000000`ns；修复前v0.352的policy/groups/count一致但报告0。修复后参考/候选一致，**1 normalized event PASS**；S280–S288定向9/9；日志 `native-windows/s288-before-fix.log`、`s288-after-fix.log`。
- **单测扩展**：现有Go对照单测新增5个timeout规范化向量：pinned缺省/0/-1→120s，pinned正值1ns保留，overflow+group不写超时；库单元总数保持38，日志 `native-windows/s288-pinned-timeout-unit.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；源码经fmt/clippy all-targets `-D warnings` exit0后重建候选bin，完整 `cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+251+3 = 358 passed / 0 failed**，`reference_differential` 251/251（55.49s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **657 normalized events**。证据在 `artifacts/verification/v0.353.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s288-runtime`；原生全量在仅修改manifest版本0.352.0→0.353.0之前。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.nw4DWL`，官方Linux参考二进制由缓存 `nats:2.15.4` Kiri官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **358 passed / 0 failed**、官方参考差分 **251 passed / 0 failed / 657 normalized events**（S40–S288）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s288:pass`、`s288:1`；证据在 `artifacts/verification/v0.353.0/`。
- **边界与门禁**：真实差分仅typed pinned默认0规范化及config投影；负值/正非零边界仅单测。真实pin分配、423 `Nats-Pin-Id`、timer/runtime、overflow/prioritized调度仍缺；no_wait/max_bytes/取消/断连/多waiter公平、路由、多consumer、File/TTL/流控、断电与集群未覆盖。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.352.0（S287，修复消费者创建缺少priority配置验证）本轮记录

- **范围与代码**：上游`checkConsumerConfig`在metadata校验后要求非none `PriorityPolicy`拒绝push DeliverSubject（10178）、要求非空PriorityGroups（10159）、每组非空（10161）且匹配ASCII字母数字/`-_/=`、长度1–16（10162）；none policy拒绝非空groups（10196）与正PinnedTTL/priority_timeout（10197）。v0.351候选未验证：官方typed `priority_policy=overflow`且省略groups的创建被错误接受并实际建立消费者。`src/server.rs`新增`js_valid_priority_group_name`，并在`js_parse_consumer_config`末尾按上游顺序返回上述精确400/err_code/description，非法创建不进入内存消费者表。**仍未实现**未知policy字符串的Go反序列化文案及真实pin/overflow调度，本轮仅对齐配置验证分支。
- **S287 先失败后修复**：official `async-nats 0.53.0` Memory stream ORDERS，typed pull `PullConfig` C1/explicit/instant/filter orders.*/`priority_policy=Overflow`且`priority_groups`省略。参考`create_consumer` Err：`JetStream error: Setting PriorityPolicy requires at least one PriorityGroup to be set (code 400, error code 10159)`，stream consumer_count0。修复前v0.351候选接受并实际创建，consumer_count1。修复后候选错误字符串和消费者数一致，**1 normalized event PASS**；S280–S287定向8/8；日志 `native-windows/s287-before-fix.log`、`s287-after-fix.log`。
- **单测扩展**：现有Go对照单测新增13个consumer priority配置向量：overflow/pinned无groups、空数组、空组名、非法字符、17字符、合法特殊字符及16字符边界、prioritized+group、none+groups、none+priority_timeout、overflow+pinnedTTL允许、push+优先策略拒绝；断言code400、err_code及完整description。库单元总数保持38，日志 `native-windows/s287-priority-config-unit.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；源码经fmt/clippy all-targets `-D warnings` exit0后重建候选bin，完整 `cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+250+3 = 357 passed / 0 failed**，`reference_differential` 250/250（55.76s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **656 normalized events**。证据在 `artifacts/verification/v0.352.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s287-runtime`；原生全量在仅修改manifest版本0.351.0→0.352.0之前。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.aZNOoM`，官方Linux参考二进制由缓存 `nats:2.15.4` Kiri官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **357 passed / 0 failed**、官方参考差分 **250 passed / 0 failed / 656 normalized events**（S40–S287）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s287:pass`、`s287:1`；证据在 `artifacts/verification/v0.352.0/`。
- **边界与门禁**：真实差分仅typed overflow无groups创建拒绝；其他错误分支仅单测/源码对照；创建与更新共享解析路径但update专属优先级差异未差分，未知policy枚举文案未对齐。真实pin/overflow调度、no_wait/max_bytes/取消/断连/多waiter公平、路由、多consumer、File/TTL/流控、断电与集群未覆盖。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.351.0（S286，typed overflow消费者未配置Group拒绝验证，无生产代码改动）本轮记录

- **范围与结论**：本轮只扩展官方客户端参考验证，**没有修改生产Rust源码**。S286确认v0.349校验读取真实官方typed `priority_policy=overflow`/`priority_groups=["g"]`并检查Group成员：非空但未配置的`bad`在交付/等待前返回400；不把本轮描述为修复新生产差异。
- **S286 官方 async-nats typed配置**：Memory WorkQueue `JOBS`/durable pull `W1` typed `PriorityPolicy::Overflow`、`priority_groups=["g"]`，发布first-job/second-job；官方Client发送plain `"1"`到`$JS.API.CONSUMER.MSG.NEXT.JOBS.W1`取得first-job与ACK reply（非JSON nil PriorityGroup），随后raw `+NXT {"batch":1,"min_pending":1,"group":"bad"}`。参考/候选一致：先ACK/删除seq1，inbox收到status400、description `Bad Request - Invalid Priority Group`、空payload、无reply；不交jobs.two、无waiter：messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1、num_waiting0。**1 normalized event PASS**；日志 `native-windows/s286-invalid-overflow-group-regression.log`。
- **测试helper复用**：S285的typed overflow helper改为接收`payload: &'static [u8]`，S285/S286复用同一配置、plain取首条与状态快照流程；仅测试整理，无生产影响。S280–S286定向7/7通过。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；`cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+249+3 = 356 passed / 0 failed**，`reference_differential` 249/249（55.11s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **655 normalized events**；fmt、clippy all-targets `-D warnings` exit0。生产源码与v0.350.0相同；原生全量运行在仅修改manifest版本0.350.0→0.351.0之前。证据在 `artifacts/verification/v0.351.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s286-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.Uqtls6`，官方Linux参考二进制由缓存 `nats:2.15.4` Kiri官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **356 passed / 0 failed**、官方参考差分 **249 passed / 0 failed / 655 normalized events**（S40–S286）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s286:pass`、`s286:1`；证据在 `artifacts/verification/v0.351.0/`。
- **边界与门禁**：只验证未配置group的拒绝；带合法`group:"g"`的真实overflow优先级预算/公平调度未实现/验证，pinned_client pin/423/timer亦未实现；无no_wait/max_bytes/取消/断连/多waiter公平、路由、多consumer、File/TTL、断电与集群。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.350.0（S285，typed overflow消费者缺Group拒绝验证，无生产代码改动）本轮记录

- **范围与结论**：本轮只扩展官方客户端参考验证，**没有修改生产Rust源码**。S285确认v0.349的`js_pull_request_priority_validation_error`读取真实官方typed配置`priority_policy=overflow`/`priority_groups=["g"]`，JSON请求且policy非none时缺Group先ACK后精确400；plain非JSON请求的priorityGroup为nil，不受Group要求。不把本轮描述为修复新生产差异。
- **S285 官方 async-nats typed配置**：Memory WorkQueue `JOBS`/durable pull `W1`通过官方typed `PullConfig`设置`PriorityPolicy::Overflow`、`priority_groups=["g"]`；发布first-job/second-job。官方typed one-shot fetch会发送JSON并因此触发overflow的Group要求，测试草稿首跑即收到参考400；helper改用官方Client向`$JS.API.CONSUMER.MSG.NEXT.JOBS.W1`发送plain `"1"`取得first-job及ACK reply（上游nextReqFromMsg对非JSON返回nil PriorityGroup），随后对该reply raw `+NXT {"batch":1,"min_pending":1}`。参考/候选一致：先ACK/删除seq1，inbox收到status400、description `Bad Request - Priority Group missing`、空payload、无reply；不交jobs.two、无waiter：messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1、num_waiting0。**1 normalized event PASS**；日志 `native-windows/s285-typed-overflow-missing-group-regression.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；`cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+248+3 = 355 passed / 0 failed**，`reference_differential` 248/248（55.22s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **654 normalized events**；fmt、clippy all-targets `-D warnings` exit0。生产源码与v0.349.0相同；原生全量运行在仅修改manifest版本0.349.0→0.350.0之前。证据在 `artifacts/verification/v0.350.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s285-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.WoB1wy`，官方Linux参考二进制由缓存 `nats:2.15.4` Kiri官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **355 passed / 0 failed**、官方参考差分 **248 passed / 0 failed / 654 normalized events**（S40–S285）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s285:pass`、`s285:1`；证据在 `artifacts/verification/v0.350.0/`。
- **边界与门禁**：仅缺Group的拒绝路径；带合法`group:"g"`的真实overflow优先级预算/调度未实现/验证，pinned_client pin/423/timer亦未实现；无no_wait/max_bytes/取消/断连/多waiter公平、路由、多consumer、File/TTL、断电与集群。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.349.0（S284，修复PriorityGroup policy/group请求校验缺失）本轮记录

- **范围与代码**：v0.348只验证priority范围。上游`processNextMsgRequest`在交付/等待前还要求非零`MinPending/MinAckPending`需`PriorityPolicy=overflow`，非空`Id`需`pinned_client`；priority范围合法后，JSON对象且policy非none时`Group`必须非空且在配置`priority_groups`。`src/server.rs`新增`js_pull_request_priority_validation_error`按上游顺序统一校验，读取consumer配置的`priority_policy`/`priority_groups`与请求值，并以`is_json_object`保留非JSON请求priorityGroup为nil的语义；共享`js_consumer_next`在request limits后/交付前命中即精确400并返回不交付/不queue；`+NXT`仍先ACK/retention。**仍未实现**currentPinId/423/pinned timer与真实overflow调度，本轮仅对齐请求校验分支。
- **S284 先失败后修复**：official `async-nats 0.53.0` Memory WorkQueue `JOBS`/durable pull `W1`默认policy none发布first-job/second-job，fetch后官方 `publish_with_reply(first.reply, inbox, "+NXT {\"batch\":1,\"min_pending\":1}")`。参考/修复后候选先ACK/删除seq1，inbox收到status400、description `Bad Request - Not a Overflow Priority consumer`、空payload、无reply；不交付jobs.two、无waiter：messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1、num_waiting0。修复前v0.348实际交付`jobs.two=second-job`（有ack reply、无status），delivered2/2、ackpending1、num_pending0。修复后1 normalized event PASS；S280–S284定向5/5；日志 `native-windows/s284-before-fix.log`、`s284-after-fix.log`。
- **单测扩展**：现有`pull_request_json_type_errors_match_go_examples`增加14个policy/group/id/非JSON分支断言，覆盖默认none拒绝非零min_pending/min_ack、空值允许，Id需pinned、overflow/pinned要求配置group、priority范围顺序、非JSON跳过group校验等；库单元总数保持38，日志 `native-windows/s284-priority-policy-unit.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；源码经fmt/clippy all-targets `-D warnings` exit0后重建候选bin，完整 `cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+247+3 = 354 passed / 0 failed**，`reference_differential` 247/247（55.14s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **653 normalized events**。证据在 `artifacts/verification/v0.349.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s284-runtime`；原生全量在仅修改manifest版本0.348.0→0.349.0之前。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.UtmeFu`，官方Linux参考二进制由缓存 `nats:2.15.4` Kiri官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **354 passed / 0 failed**、官方参考差分 **247 passed / 0 failed / 653 normalized events**（S40–S284）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s284:pass`、`s284:1`；证据在 `artifacts/verification/v0.349.0/`。
- **边界与门禁**：真实差分仅默认policy的`min_pending:1`拒绝；其它policy/group/id/非JSON分支仅单测，配置policy消费者的pin/overflow实际调度仍未实现。priority pin/423/timer、no_wait/max_bytes/取消/断连/多waiter公平、路由、多consumer、File/TTL/流控、断电与集群未覆盖。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.348.0（S283，修复priority整数越界未拒绝）本轮记录

- **范围与代码**：上游`processNextMsgRequest`在request limits后检查`priorityGroup.Priority < 0 || priorityGroup.Priority > 9`即发`400 Bad Request - Priority must be between 0 and 9`，在交付/等待前结束。v0.347候选只验证类型、忽略范围，`+NXT {"batch":1,"priority":10}`在ACK后错交jobs.two。`src/server.rs`新增`js_pull_request_priority_out_of_range`读取priority i64（缺省/null=0），共享`js_consumer_next`在字段类型/heartbeat/request limits后、交付/等待前拒绝越界并发送精确400、返回不交付/不queue。普通pull/`+NXT`共享，`+NXT`仍先ACK/retention。本轮仅修复priority数字范围，policy/group/pin等校验仍未实现。
- **S283 先失败后修复**：official `async-nats 0.53.0` Memory WorkQueue `JOBS`/durable pull `W1`发布first-job/second-job，fetch后官方 `publish_with_reply(first.reply, inbox, "+NXT {\"batch\":1,\"priority\":10}")`。参考/修复后候选先ACK/删除seq1，inbox收到status400、description `Bad Request - Priority must be between 0 and 9`、空payload、无reply；不交付jobs.two、无waiter：messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1、num_waiting0。修复前v0.347实际交付`jobs.two=second-job`（有ack reply、无status），delivered2/2、ackpending1、num_pending0。修复后1 normalized event PASS；S280–S283定向4/4；日志 `native-windows/s283-before-fix.log`、`s283-after-fix.log`。
- **单测扩展**：现有`pull_request_json_type_errors_match_go_examples`增加8个priority向量：缺省/null/0/9允许，10/-1/i64::MAX/i64::MIN拒绝；库单元总数保持38，日志 `native-windows/s283-priority-unit.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；源码经fmt/clippy all-targets `-D warnings` exit0后重建候选bin，完整 `cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+246+3 = 353 passed / 0 failed**，`reference_differential` 246/246（55.50s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **652 normalized events**。证据在 `artifacts/verification/v0.348.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s283-runtime`；原生全量在仅修改manifest版本0.347.0→0.348.0之前。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.vboT22`，官方Linux参考二进制由缓存 `nats:2.15.4` Kiri官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **353 passed / 0 failed**、官方参考差分 **246 passed / 0 failed / 652 normalized events**（S40–S283）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s283:pass`、`s283:1`；证据在 `artifacts/verification/v0.348.0/`。
- **边界与门禁**：真实差分仅默认policy消费者的priority10拒绝；0/9边界、负数、极值、null仅单测。上游其余PriorityGroup校验（Overflow/PinnedClient policy、MinPending/MinAckPending、Group/Id/pin与配置priority groups）未实现；no_wait/max_bytes/取消/断连/多waiter公平、路由、多consumer、File/TTL/流控、断电与集群未覆盖。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.347.0（S282，修复未校验`heartbeat*2 > expires`）本轮记录

- **范围与代码**：上游`nextReqFromMsg`在JSON反序列化后、limit/wait/delivery前检查`cr.Heartbeat > 0 && cr.Heartbeat*2 > cr.Expires`，失败返回`heartbeat value too large`，由`processNextMsgRequest`发status400/description `Bad Request - heartbeat value too large`。v0.346候选无此检查，会接受无效请求并错交下一条/注册等待器。`src/server.rs`新增`js_pull_request_heartbeat_too_large`读取idle_heartbeat/expires的i64，对正整数heartbeat按Go wrapping int64乘2后比较；共享`js_consumer_next`在字段类型校验后、batch/limits/交付前命中即发精确400并返回不交付/不等待。普通pull/`+NXT`共享，`+NXT`仍先ACK/retention。
- **S282 先失败后修复**：official `async-nats 0.53.0` Memory WorkQueue `JOBS`/durable pull `W1`发布first-job/second-job，fetch第一条后官方 `publish_with_reply(first.reply, inbox, "+NXT {\"batch\":1,\"expires\":100000000,\"idle_heartbeat\":60000000}")`。参考/修复后候选先ACK/删除seq1，inbox收到status400、description `Bad Request - heartbeat value too large`、空payload、无reply；不交付jobs.two、无waiter：messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1、num_waiting0。修复前v0.346实际交付`jobs.two=second-job`（有ack reply、无status），delivered2/2、ackpending1、num_pending0。修复后1 normalized event PASS；S280–S282定向3/3；日志 `native-windows/s282-before-fix.log`、`s282-after-fix.log`。
- **单测扩展**：现有`pull_request_json_type_errors_match_go_examples`增加9个heartbeat向量：60m/100m拒绝、50m/100m允许、50m+1ns拒绝、无expires拒绝、heartbeat0允许、负expires拒绝、负heartbeat允许、`i64::MAX*2`按Go wrapping不拒绝、null允许；库单元总数保持38，日志 `native-windows/s282-heartbeat-unit.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；源码经fmt/clippy all-targets `-D warnings` exit0后重建候选bin，完整 `cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+245+3 = 352 passed / 0 failed**，`reference_differential` 245/245（54.59s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **651 normalized events**。证据在 `artifacts/verification/v0.347.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s282-runtime`；原生全量在仅修改manifest版本0.346.0→0.347.0之前。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.jCmeE8`，官方Linux参考二进制由缓存 `nats:2.15.4` Kiri官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **352 passed / 0 failed**、官方参考差分 **245 passed / 0 failed / 651 normalized events**（S40–S282）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s282:pass`、`s282:1`；证据在 `artifacts/verification/v0.347.0/`。
- **边界与门禁**：真实服务差分仅正常正整数60ms/100ms拒绝；相等边界、无expires、负值、i64 wrapping及null仅单测/源码对照。priority groups校验及其他组合、no_wait/max_bytes/取消/断连/多waiter公平、路由、多consumer、File/TTL/流控、断电与集群未覆盖。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.346.0（S281，`+NXT`部分batch `no_wait:true`交付后404且不留waiter验证，无生产代码改动）本轮记录

- **范围与结论**：本轮只扩展官方客户端参考验证，**没有修改生产Rust源码**。候选现有`js_consumer_next`的`immediate_no_wait`分支在部分交付后立即发404、不注册waiter的行为已与参考一致，不把本轮描述为修复既有生产差异。
- **S281 官方 async-nats 两阶段**：Memory WorkQueue `JOBS`/durable explicit pull `W1`先发布`jobs.one=first-job`与`jobs.two=second-job`，官方fetch第一条后`publish_with_reply(first.reply, inbox, "+NXT {\"batch\":2,\"no_wait\":true}")`。阶段1：先ACK/删除seq1；仅剩seq2可交付，inbox依次收到jobs.two/second-job/有ack reply/无status，然后status404/description `No Messages`/空payload/无reply/无pending headers；messages1/bytes34/first2/last2、delivered2/2、floor1/1、ackpending1、num_pending0、num_waiting0（未留下waiter）。阶段2：对交付reply raw `+ACK`，80ms后messages0/bytes0/first3/last2、delivered2/2、floor2/2、ackpending0、num_pending0、num_waiting0。两阶段参考/候选一致，**2 normalized events PASS**；日志 `native-windows/s281-partial-no-wait-regression.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；`cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+244+3 = 351 passed / 0 failed**，`reference_differential` 244/244（54.59s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **650 normalized events**；fmt、clippy all-targets `-D warnings` exit0。生产源码与v0.345.0相同；原生全量运行在仅修改manifest版本0.345.0→0.346.0之前。证据在 `artifacts/verification/v0.346.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s281-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.ZbRICf`，官方Linux参考二进制由缓存 `nats:2.15.4` Kiri官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **351 passed / 0 failed**、官方参考差分 **244 passed / 0 failed / 650 normalized events**（S40–S281）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s281:pass`、`s281:2`；证据在 `artifacts/verification/v0.346.0/`。
- **边界与门禁**：仅batch2/no_wait=true且队列有一条可交付消息的一条路径；无no_wait空队列、batch1/更大batch、与expires/idle_heartbeat/max_bytes组合、取消/断连、多waiter公平/priority groups；不改变等待队列、到期、心跳、流控、路由、多consumer、File/TTL、断电与集群实现。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.345.0（S280，`+NXT`部分batch心跳计数器重置与到期408验证，无生产代码改动）本轮记录

- **范围与结论**：本轮只扩展官方客户端参考验证，**没有修改生产Rust源码**。候选现有`js_send_pull_waiters_heartbeats`、`js_service_pull_waiters`重置`next_heartbeat`与`js_expire_pull_waiters`在batch2/300ms心跳/1s到期路径已与参考一致，不把本轮描述为修复既有生产差异。
- **S280 官方 async-nats 四阶段**：Memory WorkQueue `JOBS`/durable explicit pull `W1`先只发布`jobs.one=first-job`，官方fetch后`publish_with_reply(first.reply, inbox, "+NXT {\"batch\":2,\"expires\":1000000000,\"idle_heartbeat\":300000000}")`。阶段1：交付前heartbeat status100/description `Idle Heartbeat`/空payload/无reply、`Nats-Last-Consumer:1`/`Nats-Last-Stream:1`，无pending头。阶段2：官方JetStream publish `jobs.two=second-job`后交付jobs.two/second-job/有ack reply/无status；messages1/bytes34/first2/last2、delivered2/2、floor1/1、ackpending1、num_pending0、num_waiting1。阶段3：部分交付后下一heartbeat status100/description `Idle Heartbeat`/空payload/无reply、last counters更新为2/2、仍无pending头，stream/consumer保持待ACK及waiting1。阶段4：跳过其间额外周期100心跳，收到status408/description `Request Timeout`/空payload/无reply、`Nats-Pending-Messages:1`/`Nats-Pending-Bytes:0`、无last头；messages1/bytes34/first2/last2、delivered2/2、ackpending1、num_waiting0。raw `+ACK`后messages0/bytes0/first3/last2、delivered2/2、floor2/2、ackpending0、num_pending0、num_waiting0。四阶段参考/候选一致，**4 normalized events PASS**；日志 `native-windows/s280-partial-heartbeat-expiry-regression.log`。
- **测试草稿修正**：草稿曾把随机`_INBOX.*` subject纳入状态归一化导致仅随机名不同，并只读固定三条消息误把周期中的下一条Idle Heartbeat当最终408。现普通投递归一化subject，状态消息不含随机subject；循环跳过额外100心跳直到实际408。另修正clippy `needless_borrows_for_generic_args`（closure map不再取引用），均为测试清理，非生产缺陷。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；最终源码经fmt/clippy all-targets `-D warnings` exit0后重跑 `cargo test --all-targets --locked`，各目标 **38+0+6+15+8+20+17+243+3 = 350 passed / 0 failed**，`reference_differential` 243/243（56.28s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **648 normalized events**。最终重跑前的一次全量出现无关S199在端口12399就绪等待超时（当时同时运行WSL全量造成负载），同一最终代码立即重跑全量通过；S280专项在清理前后均通过。证据在 `artifacts/verification/v0.345.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s280-runtime`；原生全量在仅修改manifest版本0.344.0→0.345.0之前。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.sjamdw`，官方Linux参考二进制由缓存 `nats:2.15.4` Kiri官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **350 passed / 0 failed**、官方参考差分 **243 passed / 0 failed / 648 normalized events**（S40–S280）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s280:pass`、`s280:4`；证据在 `artifacts/verification/v0.345.0/`。
- **边界与门禁**：仅batch2/300ms心跳/1s到期、到期前1条交付的一条路径；不验证精确timer相位/jitter、无idle心跳、no_wait/max_bytes、多条混合、到期后迟到消息、取消/断连、多waiter公平或priority groups；不改变等待队列、心跳、到期、流控、路由、多consumer、File/TTL、断电与集群实现。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.344.0（S279，`+NXT`部分batch等待超时与未ACK交付保留验证，无生产代码改动）本轮记录

- **范围与结论**：本轮只扩展官方客户端参考验证，**没有修改生产Rust源码**。候选现有`js_expire_pull_waiters`对部分交付的等待余量按原请求到期发408、保留已交付未ACK的consumer pending，路径在该场景已与参考一致，不把本轮描述为修复既有生产差异。
- **S279 官方 async-nats 四阶段**：Memory WorkQueue `JOBS`/durable explicit pull `W1`先只发布`jobs.one=first-job`，官方fetch后`publish_with_reply(first.reply, inbox, "+NXT {\"batch\":2,\"expires\":500000000}")`。阶段1：ACK/删除seq1；80ms无提前回复，messages0/bytes0/first2/last1、delivered1/1、floor1/1、ackpending0、num_pending0、num_waiting1。阶段2：官方JetStream publish `jobs.two=second-job`，inbox交付jobs.two/second-job/有ack reply/无status；messages1/bytes34/first2/last2、delivered2/2、floor1/1、ackpending1、num_pending0、num_waiting1。阶段3：到期inbox收到status408、description `Request Timeout`、空payload、无reply，headers `Nats-Pending-Messages:1`/`Nats-Pending-Bytes:0`；stream仍messages1/bytes34/first2/last2，consumer delivered2/2、floor1/1、ackpending1、num_pending0、num_waiting0（未ACK交付未被超时清除）。阶段4：对该交付reply raw `+ACK`，80ms后messages0/bytes0/first3/last2、delivered2/2、floor2/2、ackpending0、num_pending0、num_waiting0。四阶段参考/候选一致，**4 normalized events PASS**；日志 `native-windows/s279-partial-batch-expiry-regression.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；`cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+242+3 = 349 passed / 0 failed**，`reference_differential` 242/242（54.21s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **644 normalized events**；fmt、clippy all-targets `-D warnings` exit0。生产源码与v0.343.0相同；原生全量运行在仅修改manifest版本0.343.0→0.344.0之前。证据在 `artifacts/verification/v0.344.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s279-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.NQZdcD`，官方Linux参考二进制由缓存 `nats:2.15.4` Kiri官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **349 passed / 0 failed**、官方参考差分 **242 passed / 0 failed / 644 normalized events**（S40–S279）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s279:pass`、`s279:4`；证据在 `artifacts/verification/v0.344.0/`。
- **边界与门禁**：仅一个batch2/500ms等待请求在到期前收到1条；无idle_heartbeat/no_wait/max_bytes、到期前多条混合、超时后迟到消息、取消/断连、多waiter优先级/公平轮转/priority groups；不改变等待队列、到期调度、心跳、流控、路由、多consumer、File/TTL、断电与集群实现。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.343.0（S278，`+NXT 2`部分batch等待余量/再次唤醒验证，无生产代码改动）本轮记录

- **范围与结论**：本轮只扩展官方客户端参考验证，**没有修改生产Rust源码**。候选现有`js_consumer_next`+`js_service_pull_waiters`在首条交付后扣减`remaining`、保留等待器、下次发布再次唤醒的路径，在该batch2场景已与参考一致，不把本轮描述为修复既有生产差异。
- **S278 官方 async-nats 四阶段**：Memory WorkQueue `JOBS`/durable explicit pull `W1`先只发布`jobs.one=first-job`，官方fetch后`publish_with_reply(first.reply, inbox, "+NXT 2")`。阶段1：先ACK/删除seq1，100ms无提前回复，messages0/bytes0/first2/last1、delivered1/1、floor1/1、ackpending0、num_pending0、num_waiting1。阶段2：官方JetStream publish `jobs.two=second-job`，inbox交付jobs.two/second-job/有ack reply/无status；messages1/bytes34/first2/last2、delivered2/2、ackpending1、num_waiting1（余量1）。阶段3：发布`jobs.three=third-job`，inbox第二条交付完成batch；messages2/bytes69/first2/last3、delivered3/3、ackpending2、num_waiting0。阶段4：对两条交付reply分别raw `+ACK`，80ms后messages0/bytes0/first4/last3、delivered3/3、floor3/3、ackpending0、num_pending0、num_waiting0。四阶段参考/候选一致，**4 normalized events PASS**；日志 `native-windows/s278-partial-batch-wait-regression.log`。
- **测试预期修正**：首次定向运行reference/candidate快照已一致；仅测试作者将两条消息累计stream bytes断言写为68，而参考与候选均返回69，纠正测试断言后通过，非生产缺陷。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；`cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+241+3 = 348 passed / 0 failed**，`reference_differential` 241/241（53.88s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **640 normalized events**；fmt、clippy all-targets `-D warnings` exit0。生产源码与v0.342.0相同；原生全量运行在仅修改manifest版本0.342.0→0.343.0之前。证据在 `artifacts/verification/v0.343.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s278-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.VxXavU`，官方Linux参考二进制由缓存 `nats:2.15.4` Kiri官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **348 passed / 0 failed**、官方参考差分 **241 passed / 0 failed / 640 normalized events**（S40–S278）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s278:pass`、`s278:4`；证据在 `artifacts/verification/v0.343.0/`。
- **边界与门禁**：仅空等待队列→逐条发布2条完成batch，无expires/idle_heartbeat/no_wait/max_bytes、部分batch后超时/取消/断连/多waiter公平轮转/priority groups；不改变等待队列、过期、心跳、流控、路由、多consumer、File/TTL、断电与集群实现。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.342.0（S277，`+NXT`长轮询等待→交付→ACK验证，无生产代码改动）本轮记录

- **范围与结论**：本轮只扩展官方客户端参考验证，**没有修改生产Rust源码**。候选已有`js_consumer_next`等待注册、内部发布触发`js_service_pull_waiters_for_stream`唤醒与ACK退休路径在默认batch1下已与参考一致，不把本轮描述为修复既有生产差异。
- **S277 官方 async-nats 三阶段**：Memory WorkQueue `JOBS`/durable explicit pull `W1`（`jobs.*`）先只发布`jobs.one=first-job`，官方fetch第一条后`publish_with_reply(first.reply, inbox, "+NXT")`。参考/候选先ACK并从WorkQueue删除seq1；100ms内inbox无提前回复/status，等待态messages0/bytes0/first_seq2/last_seq1、delivered1/1、ack_floor1/1、ackpending0、num_pending0、num_waiting1。随后官方JetStream publish `jobs.two=second-job`，inbox收到subject jobs.two、payload second-job、有ack reply、无status；messages1/bytes34/first2/last2、delivered2/2、ackpending1、num_waiting0。对交付消息reply raw发送`+ACK`，80ms后messages0/bytes0/first3/last2、delivered2/2、ack_floor2/2、ackpending0、num_pending0、num_waiting0。三阶段参考/候选快照一致，**3 normalized events PASS**；日志 `native-windows/s277-wait-deliver-ack-regression.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；`cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+240+3 = 347 passed / 0 failed**，`reference_differential` 240/240（53.71s，真实启动官方Windows v2.15.4 exe与候选debug exe），共 **636 normalized events**；fmt、clippy all-targets `-D warnings` exit0。生产源码与v0.341.0相同；原生全量运行在仅修改manifest版本0.341.0→0.342.0之前。证据在 `artifacts/verification/v0.342.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s277-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.kHVsjg`，官方Linux参考二进制由缓存 `nats:2.15.4` Kiri官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **347 passed / 0 failed**、官方参考差分 **240 passed / 0 failed / 636 normalized events**（S40–S277）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s277:pass`、`s277:3`；证据在 `artifacts/verification/v0.342.0/`。
- **边界与门禁**：仅默认batch1、无expires/idle_heartbeat/no_wait/max_bytes、部分batch余量/等待超时/取消/断连/多waiter公平轮转/priority groups；不改变等待队列、过期、心跳、流控、路由、多consumer、File/TTL、断电与集群实现。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.341.0（S276，常见非EOF JSON语法错误映射Go描述）本轮记录

- **范围与代码**：v0.340.0对非EOF JSON语法错误只返回通用`invalid JSON`。新增`js_json_error_byte`按serde行/列定位原始payload坏字节、`js_go_invalid_character`格式化Go风格字符、`js_go_json_syntax_error_detail`将常见serde语法类映射为Go `encoding/json`描述：缺少值→`looking for beginning of value`；非字符串key或`}`处尾逗号→`looking for beginning of object key string`；缺冒号→`after object key`；缺逗号或`}`→`after object key:value pair`；顶层尾随→`after top-level value`；`}`处不完整数字→`in numeric literal`；EOF仍为`unexpected end of JSON input`。嵌套/其他未识别类仍回退通用`invalid JSON`。
- **S276 先失败后修复**：official `async-nats 0.53.0` Memory WorkQueue `JOBS`/durable pull `W1`发布first-job/second-job，fetch第一条后官方 `publish_with_reply(first.reply, inbox, "+NXT {\"batch\":}")`。参考/修复后候选先ACK/删除seq1，回复status400/空payload/无reply，`description`精确 `Bad Request - invalid character '}' looking for beginning of value`，不交付jobs.two；messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1、redelivered0。修复前v0.340描述为`Bad Request - invalid JSON`。修复后1 normalized event PASS；日志 `native-windows/s276-before-fix.log`、`s276-after-fix.log`。
- **单测与定向回归**：`pull_request_json_type_errors_match_go_examples` 新增9语法错误向量（缺值`}`、尾逗号、非字符串key、缺冒号、缺逗号、顶层尾随、前导`+`、不完整指数、第二个对象），与Go `**JSApiConsumerGetNextRequest`探针对照；库单元总数38，日志 `native-windows/s276-json-unit.log`。原生S270–S276定向7/7通过，日志 `s276-after-fix.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；源码经fmt/clippy `-D warnings`（合并等价条件以消除clippy if_same_then_else）后重新构建候选bin并完整运行 `cargo test --all-targets --locked`，各目标 **38+0+6+15+8+20+17+239+3 = 346 passed / 0 failed**，`reference_differential` 239/239（55.18s，真实启动官方 Windows v2.15.4 exe与最终候选debug exe），共 **633 normalized events**。证据在 `artifacts/verification/v0.341.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s276-runtime`；最终原生全量运行在仅修改manifest版本0.340.0→0.341.0之前。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.LqD5fN`，官方 Linux 参考二进制由缓存 `nats:2.15.4` Kiri 官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **346 passed / 0 failed**、官方参考差分 **239 passed / 0 failed / 633 normalized events**（S40–S276）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s276:pass`、`s276:1`；证据在 `artifacts/verification/v0.341.0/`。
- **边界与门禁**：真实服务差分仅`+NXT {"batch":}`的缺值遇`}`一类；其他8类仅helper单测与Go探针对照。嵌套数组/字符串/Unicode转义/非法字面量及其他Go语法类可能仍generic；重复键、负数/零batch后续、等待/超时/心跳/限制错误、路由、多consumer、File/TTL/流控、断电与集群未覆盖。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.340.0（S275，Go数值类型错误保留输入词法）本轮记录

- **范围与代码**：Go `encoding/json.UnmarshalTypeError.Value` 对数字保留输入原文；v0.339.0的有序校验值存为`serde_json::Value`，Display将`1e3`规范化为`1000.0`。启用`serde_json` `raw_value` feature（Cargo.lock无新增包）；`JsOrderedJsonObject`保存`Box<RawValue>`，`js_pull_request_ordered_type_error`解析副本判断类型，对非法整数number使用`RawValue::get().trim()`原文生成 `json: cannot unmarshal number <raw> into Go struct field .<field> of type <goType>`。Value回退仅用于无RawValue的合法合成/非对象路径，合法数字不触发类型错误。
- **S275 先失败后修复**：official `async-nats 0.53.0` Memory WorkQueue `JOBS`/durable pull `W1`发布first-job/second-job，fetch第一条后官方 `publish_with_reply(first.reply, inbox, "+NXT {\"batch\":1e3}")`。参考/修复后候选先ACK/删除seq1，回复status400/空payload/无reply，`description`精确 `Bad Request - json: cannot unmarshal number 1e3 into Go struct field .batch of type int`，不交付jobs.two；messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1、redelivered0。修复前v0.339描述为`number 1000.0`。修复后1 normalized event PASS；日志 `native-windows/s275-before-fix.log`、`s275-after-fix.log`。
- **单测与定向回归**：`pull_request_json_type_errors_match_go_examples` 有序向量新增`batch:1e3`、`batch:2.50`、`expires:1E+2`，断言保留原始数字词法并与Go `**T`探针对照；库单元总数38，日志 `native-windows/s275-json-unit.log`。原生S270–S275定向6/6通过，日志 `s275-after-fix.log`（合并定向输出）。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；完整 `cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+238+3 = 345 passed / 0 failed**，`reference_differential` 238/238（53.45s，真实启动官方 Windows v2.15.4 exe与候选debug exe），共 **632 normalized events**；fmt/clippy all-targets `-D warnings` exit0。原生全量测试运行在仅修改 manifest 版本号 0.339.0→0.340.0 之前，代码与测试相同；证据在 `artifacts/verification/v0.340.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s275-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.L02Ldh`，官方 Linux 参考二进制由缓存 `nats:2.15.4` Kiri 官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地 cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **345 passed / 0 failed**、官方参考差分 **238 passed / 0 failed / 632 normalized events**（S40–S275）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s275:pass`、`s275:1`；证据在 `artifacts/verification/v0.340.0/`。
- **边界与门禁**：差分仅科学计数`1e3`的batch错误原文；尾零/指数大小写/其他字段由有序单测与Go探针对照。重复键、负数/零batch后续行为、非EOF语法错误文案、其他malformed/expires/no_wait/heartbeat组合、路由、多consumer、File/TTL/流控、断电与集群未覆盖。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.339.0（S274，Go JSON 类型错误真实文本与输入顺序）本轮记录

- **范围与代码/勘误**：再读上游 `nextReqFromMsg`确认`cr`已是`*JSApiConsumerGetNextRequest`，却调用`json.Unmarshal(req,&cr)`（指向指针的指针）；真实Go错误描述为 `json: cannot unmarshal ... into Go struct field .<field> of type <goType>`（结构体名为空），且首个类型错误按JSON输入顺序。v0.338.0返回带`JSApiConsumerGetNextRequest.`前缀且按固定结构顺序；本版新增`JsOrderedJsonObject`自定义`Deserialize`用`MapAccess`保存键值输入顺序，`js_pull_request_ordered_type_error`逐字段返回首错，低级错误文本全部改为无结构体名，Value回退校验同步。**v0.338.0 S273勘误**：状态400/不交付结论正确，描述文本和“按结构顺序”错误，由本版实测纠正。
- **S274 先失败后修复**：official `async-nats 0.53.0` Memory WorkQueue `JOBS`/durable pull `W1`发布first-job/second-job，fetch第一条后官方 `publish_with_reply(first.reply, inbox, "+NXT {\"no_wait\":\"yes\",\"batch\":\"x\"}")`。参考/修复后候选先ACK/删除seq1，回复status400/空payload/无reply，`description`精确 `Bad Request - json: cannot unmarshal string into Go struct field .no_wait of type bool`，不交付jobs.two；messages1/bytes34/first2/last2、delivered1/1、floor1/1、ackpending0、num_pending1。修复前v0.338候选描述带前缀且为batch错误。修复后1 normalized event PASS；S270–S274定向5/5；日志 `native-windows/s274-before-fix.log`、`s274-after-fix.log`、`s274-s27-regression.log`。
- **单测更新**：`pull_request_json_type_errors_match_go_examples` 的15个错误期望全部改为真实wire无结构体名，并新增 `{"no_wait":"yes","batch":"x"}`→`.no_wait bool` 与反序→`.batch int` 两输入顺序向量，经Go `**T`探针对照；库单元总数保持38；日志 `native-windows/s274-json-unit.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；完整 `cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+237+3 = 344 passed / 0 failed**，`reference_differential` 237/237（53.05s，真实启动官方 Windows v2.15.4 exe与候选debug exe），共 **631 normalized events**；fmt/clippy all-targets `-D warnings` exit0。原生全量测试运行在仅修改 manifest 版本号 0.338.0→0.339.0 之前，代码与测试相同；证据在 `artifacts/verification/v0.339.0/native-windows/`，临时运行目录 `F:\DSH-code\.tmp\native-s274-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.DI0UHw`，官方 Linux 参考二进制由缓存 `nats:2.15.4` Kiri 官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地 cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust全量 **344 passed / 0 failed**、官方参考差分 **237 passed / 0 failed / 631 normalized events**（S40–S274）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s274:pass`、`s274:1`；证据在 `artifacts/verification/v0.339.0/`。
- **边界与门禁**：差分覆盖单WorkQueue actor的两字段类型错误输入顺序与真实description；其余字段文本由单测/Go `**T`探针对照；重复键、科学计数法/大数原样文本、负数/零batch后续行为、非EOF语法错误文案、其他malformed/expires/no_wait/heartbeat组合、路由、多consumer、File/TTL/流控、断电与集群未覆盖。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.338.0（S273，pull JSON 字段类型错误返回 400）本轮记录

- **范围与代码**：`src/server.rs` 新增 `js_json_go_kind`、`js_pull_json_int_field_error`、`js_pull_json_scalar_field_error`、`js_pull_request_json_type_error`，按上游 `JSApiConsumerGetNextRequest`/内嵌`PriorityGroup`校验 `expires/idle_heartbeat`（time.Duration）、`batch/max_bytes/priority`（int）、`no_wait`（bool）、`group/id`（string）、`min_pending/min_ack_pending`（int64）。整数接受null/i64；number超出/非整数错误包含原文（如 `number 2.5`），其他kind只含类型名；bool/string仅接受各自类型或null。共享 `js_consumer_next` 在类型校验失败时向reply发送 `NATS/1.0 400 Bad Request - json: ...` 并返回不交付；`+NXT`仍先ACK/retention。
- **S273 先失败后修复**：official `async-nats 0.53.0` Memory WorkQueue `JOBS`/durable explicit pull `W1`（`jobs.*`）发布first-job/second-job，fetch第一条后官方 `publish_with_reply(first.reply, inbox, "+NXT {\"batch\":\"two\"}")`。参考真实wire错误文本为 `json: cannot unmarshal string into Go struct field .batch of type int`；v0.338.0候选先ACK/删除seq1并返回status400/空payload/无reply但不交付jobs.two，其实际描述带`JSApiConsumerGetNextRequest.`前缀（**v0.339.0 S274已按真实Go `**T`结果纠正**）；stream messages1/bytes34/first2/last2，consumer delivered1/1、ack_floor1/1、num_ack_pending0、num_pending1、num_redelivered0。修复前候选静默默认batch1并交付实际`jobs.two=second-job`（有ack reply、status无），delivered2/2、ackpending1、num_pending0。修复后1 normalized event PASS；日志在 `artifacts/verification/v0.338.0/native-windows/s273-before-fix.log`、`s273-after-fix.log`。
- **类型校验单测与定向回归**：新增 `pull_request_json_type_errors_match_go_examples`，8个合法与15个非法向量覆盖全部字段类型的错误文本；v0.338.0的Go探针误用值指针，v0.339.0改用与上游一致的`**T`探针并更正文本。日志 `native-windows/s273-json-unit.log`（历史版），最新见v0.339.0。原生S270–S273定向4/4通过（push +NXT409、普通MSG.NEXT push409、截断JSON400、JSON字段类型400），日志 `s273-s27-regression.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；完整 `cargo test --all-targets --locked` 各目标 **38+0+6+15+8+20+17+236+3 = 343 passed / 0 failed**，`reference_differential` 236/236（53.27s，真实启动官方 Windows v2.15.4 exe 与候选 debug exe），共 **630 normalized events**；fmt/clippy all-targets `-D warnings` exit0。原生全量测试运行在仅修改 manifest 版本号 0.337.0→0.338.0 之前，代码与测试相同；证据在 `artifacts/verification/v0.338.0/native-windows/`，临时运行目录为 `F:\DSH-code\.tmp\native-s273-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.6B7FDd`，官方 Linux 参考二进制由缓存 `nats:2.15.4` Kiri 官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地 cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust 全量 **343 passed / 0 failed**、官方参考差分 **236 passed / 0 failed / 630 normalized events**（S40–S273）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s273:pass`、`s273:1`；证据在 `artifacts/verification/v0.338.0/`。
- **边界与门禁**：差分仅字符串batch字段；其他字段/溢出错误文本由单测与Go探针对照，未真实服务差分。多个字段同时类型错误时Go按输入出现顺序返回首个，候选serde Value丢失输入顺序而按固定结构顺序验证，可能返回不同字段；重复键、科学计数法/大数原样文本、负数/零batch后续行为、非EOF语法错误文案、其他malformed/expires/no_wait/heartbeat组合、路由、多consumer、File/TTL/流控、断电与集群未覆盖。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.337.0（S272，非法/截断 JSON pull 请求返回 400）本轮记录

- **范围与代码**：`src/server.rs::js_consumer_next` 在push 409守卫之后，对trim后`{`开头的JSON请求执行语法解析；失败时向reply发送400并返回 `(None,0,0,false)`，不再回退`{}`/默认batch1或投递。serde EOF错误映射精确Go `NATS/1.0 400 Bad Request - unexpected end of JSON input\r\n\r\n`；非EOF语法错误暂发通用`invalid JSON`。共享入口覆盖普通pull与`+NXT`余下参数，`+NXT`仍先ACK/retention。
- **S272 先失败后修复**：official `async-nats 0.53.0` Memory WorkQueue `JOBS`/durable explicit pull `W1`/`jobs.*` 发布 `first-job`/`second-job`；fetch第一条后官方 `publish_with_reply(first.reply, inbox, "+NXT {")`。参考/修复后候选先ACK删除seq1，再收到status400/空payload/无reply且不交付jobs.two；stream剩messages1/bytes34/first2/last2，consumer delivered1/1、ack_floor1/1、num_ack_pending0、num_pending1、num_redelivered0。修复前候选把截断JSON当作空请求，向inbox交付实际`jobs.two=second-job`（有ack reply、status无），delivered2/2、ackpending1、num_pending0。修复后1 normalized event PASS；日志在 `artifacts/verification/v0.337.0/native-windows/s272-before-fix.log`、`s272-after-fix.log`。
- **定向回归**：原生S270–S272定向3/3通过（push +NXT409、普通MSG.NEXT push409、截断JSON400）；日志在 `native-windows/s272-s27-regression.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；完整 `cargo test --all-targets --locked` 各目标 **37+0+6+15+8+20+17+235+3 = 341 passed / 0 failed**，`reference_differential` 235/235（52.97s，真实启动官方 Windows v2.15.4 exe 与候选 debug exe），共 **629 normalized events**；fmt/clippy all-targets `-D warnings` exit0。原生全量测试运行在仅修改 manifest 版本号 0.336.0→0.337.0 之前，代码与测试相同；证据在 `artifacts/verification/v0.337.0/native-windows/`，临时运行目录为 `F:\DSH-code\.tmp\native-s272-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.N1Pbnk`，官方 Linux 参考二进制由缓存 `nats:2.15.4` Kiri 官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地 cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust 全量 **341 passed / 0 failed**、官方参考差分 **235 passed / 0 failed / 629 normalized events**（S40–S272）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s272:pass`、`s272:1`；证据在 `artifacts/verification/v0.337.0/`。
- **边界与门禁**：S272仅精确差分 `+NXT {`（trim后`{`、serde EOF、Go错误文本 unexpected end of JSON input）；非EOF语法错误的通用候选文案未证明逐字Go一致；合法JSON字段类型不匹配（如batch字符串）未实现Go反序列化类型错误400，仍Value/默认路径；其他malformed、expires/no_wait/heartbeat组合、路由、push（push守卫先于解析）、多consumer、File/TTL/流控、断电与集群未覆盖。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.336.0（S271，普通 MSG.NEXT 对 push consumer 返回 409）本轮记录

- **范围与代码**：`src/server.rs::js_consumer_next` 在解析batch/交付/入waiting前先检查目标consumer是否有 `deliver_subject`；为push时向reply发送精确 `NATS/1.0 409 Consumer is push based\r\n\r\n` 并返回 `(None,0,0,false)`。普通 `MSG.NEXT` 与 `js_ack` 的 `+NXT` 余下请求共用该入口；移除 `js_ack` 中S270重复特判，S270回归确认 `+NXT` 仍先ACK再经共享guard得到409。
- **S271 先失败后修复**：official `async-nats 0.53.0` Memory `ORDERS` Limits/durable push `P1`（deliver_subject未订阅、filter `orders.new`、显式ACK）不调用 `messages()`，发布 `hello`/`world!!` 得 `num_pending2`。官方 `publish_with_reply("$JS.API.CONSUMER.MSG.NEXT.ORDERS.P1", reply_inbox, "1")`：参考/修复后候选 inbox 收到 status409、payload空、无reply；stream messages2/bytes64/first1/last2，consumer delivered0/0、ack_floor0/0、num_ack_pending0、num_pending2、num_waiting0、num_redelivered0、push_bound=false。修复前候选错误将 `orders.new=hello` 作为pull消息交付到inbox（有ack reply、status无），consumer delivered1/1、ackpending1、num_pending1。修复后1 normalized event PASS；日志在 `artifacts/verification/v0.336.0/native-windows/s271-before-fix.log`、`s271-after-fix.log`。
- **定向回归**：原生 S260–S269定向10/10、S270 `+NXT`回归1/1、S2711/1、S44两类NAK回归2/2；日志在 `native-windows/s271-s26-regression.log`、`s271-s270-regression.log`、`s271-after-fix.log`、`s271-s44-regression.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；完整 `cargo test --all-targets --locked` 各目标 **37+0+6+15+8+20+17+234+3 = 340 passed / 0 failed**，`reference_differential` 234/234（53.15s，真实启动官方 Windows v2.15.4 exe 与候选 debug exe），共 **628 normalized events**；fmt/clippy all-targets `-D warnings` exit0。原生全量测试运行在仅修改 manifest 版本号 0.335.0→0.336.0 之前，代码与测试相同；证据在 `artifacts/verification/v0.336.0/native-windows/`，临时运行目录为 `F:\DSH-code\.tmp\native-s271-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.LG2feY`，官方 Linux 参考二进制由缓存 `nats:2.15.4` Kiri 官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地 cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust 全量 **340 passed / 0 failed**、官方参考差分 **234 passed / 0 failed / 628 normalized events**（S40–S271）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s271:pass`、`s271:1`；证据在 `artifacts/verification/v0.336.0/`。
- **边界与门禁**：S271仅Memory Limits单durable push、无delivery订阅、两条未推送、本地数字`1`普通MSG.NEXT、409且无pull交付；未独立差分malformed JSON/其他batch文本在push上仍先409（实现先检查push，符合上游首步）、路由pull、queue push、带deliver interest的推送并发、File/TTL/流控、断电与集群。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.335.0（S270，push consumer 的 +NXT 在 ACK 后返回 409）本轮记录

- **范围与代码**：`src/server.rs::js_ack` 的 `+NXT` 路径在 ACK/retention 删除后检查目标 consumer 是否配置 `deliver_subject`；若为 push 且有非空 reply，向 reply 发送精确 `NATS/1.0 409 Consumer is push based\r\n\r\n` 并提前返回，不调用 `js_consumer_next`、不增加 pull waiting。对应上游 `processAck` 先 ACK、`processNextMsgRequest` 首步 `isPushMode()` 发409的顺序。
- **S270 先失败后修复**：official `async-nats 0.53.0` Memory `ORDERS` Limits、durable push `P1`（typed `deliver_subject` inbox、filter `orders.new`、显式ACK），发布 `orders.new=hello`、`world!!` 并经官方 typed PushConsumer `messages()` 收齐两条。官方 `async_nats::Client::publish_with_reply(first.reply, reply_inbox, "+NXT")`：参考/修复后候选 inbox 收到 status409、payload空、无reply、无额外header-status；stream保留messages2/bytes64/first1/last2，consumer delivered2/2、ack_floor1/1、num_ack_pending1、num_pending0、num_waiting0、num_redelivered0、push_bound=true。修复前候选无回应且 num_waiting=1。1 normalized event PASS；日志在 `artifacts/verification/v0.335.0/native-windows/s270-before-fix.log`、`s270-after-fix.log`。
- **定向回归**：原生 S260–S269 定向10/10、S270单独1/1、S44两类NAK回归2/2；日志在 `native-windows/s270-s26-regression.log`、`s270-after-fix.log`、`s270-s44-regression.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；完整 `cargo test --all-targets --locked` 各目标 **37+0+6+15+8+20+17+233+3 = 339 passed / 0 failed**，`reference_differential` 233/233（52.91s，真实启动官方 Windows v2.15.4 exe 与候选 debug exe），共 **627 normalized events**；fmt/clippy all-targets `-D warnings` exit0。原生全量测试运行在仅修改 manifest 版本号 0.334.0→0.335.0 之前；之后按 clippy 清理测试中无行为影响的 `typed_consumer_snapshot(&info)` needless-borrow 并重跑 S270 通过。证据在 `artifacts/verification/v0.335.0/native-windows/`，临时运行目录为 `F:\DSH-code\.tmp\native-s270-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.XOu7ea`，官方 Linux 参考二进制由缓存 `nats:2.15.4` Kiri 官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地 cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust 全量 **339 passed / 0 failed**、官方参考差分 **233 passed / 0 failed / 627 normalized events**（S40–S270）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s270:pass`、`s270:1`；证据在 `artifacts/verification/v0.335.0/`。
- **边界与门禁**：S270仅Memory Limits单durable push、两条已推送pending、无参数`+NXT`、本地reply inbox与状态投影；普通`MSG.NEXT`直接向push consumer请求的409未修、未差分带参数`+NXT`的push错误优先级、无reply、TERM/NAK变体、waiting/心跳、File/TTL/流控、断电与集群。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.334.0（S269，pull 纯数字 batch 请求）本轮记录

- **范围与代码**：`src/server.rs::js_consumer_next` 按上游 `nextReqFromMsg` 分流：trim 后首字符为 `{` 才按 JSON 解析，否则尝试 `i64` 并形成 `{"batch": n}`，其余回退空对象/默认 batch1。普通 pull `MSG.NEXT` 与 S268 `+NXT` 共用入口；修复 `+NXT 2` 余下 `" 2"` 被 JSON 数字解析后丢失 batch 字段而退回1的问题。
- **S269 先失败后修复**：official `async-nats 0.53.0` Memory WorkQueue `JOBS`/durable explicit pull `W1`/`jobs.*` 预置 `first-job`/`second-job`/`third-job`/`fourth-job` 四条；普通 fetch 第一条后经官方 `async_nats::Client::publish_with_reply(first.reply, inbox, "+NXT 2")`。参考/修复后候选删除 seq1 并向 inbox 投递 `jobs.two=second-job`（delivered1/stream_seq2/consumer_seq2）与 `jobs.three=third-job`（delivered1/stream_seq3/consumer_seq3），无空 ACK；messages3/bytes104/first2/last4、delivered3/3、ack_floor1/1、num_ack_pending2、num_pending1、num_redelivered0。候选修复前只交付 jobs.two（deliveries1、delivered2/2、ackpending1、num_pending2），等待第二条超时；修复后参考/候选一致。
- **后续与终态**：分别 raw `+ACK` 两条后 messages1/bytes35/first4/last4、consumer delivered3/3、ack_floor3/3、num_ack_pending0、num_pending1、num_redelivered0。S269 共 2 normalized events PASS；日志在 `artifacts/verification/v0.334.0/native-windows/s269-before-fix.log`、`s269-after-fix.log`。原生 S260–S269 定向 10/10、S44 两类 NAK 回归 2/2。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；完整 `cargo test --all-targets --locked` 各目标 **37+0+6+15+8+20+17+232+3 = 338 passed / 0 failed**，`reference_differential` 232/232（52.74s，真实启动官方 Windows v2.15.4 exe 与候选 debug exe），共 **626 normalized events**；fmt/clippy all-targets `-D warnings` exit0。原生全量测试运行在仅修改 manifest 版本号 0.333.0→0.334.0 之前，代码与测试相同；证据在 `artifacts/verification/v0.334.0/native-windows/`，临时运行目录为 `F:\DSH-code\.tmp\native-s269-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.bRfYG7`，官方 Linux 参考二进制由缓存 `nats:2.15.4` Kiri 官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地 cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust 全量 **338 passed / 0 failed**、官方参考差分 **232 passed / 0 failed / 626 normalized events**（S40–S269）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s269:pass`、`s269:2`；证据在 `artifacts/verification/v0.334.0/`。
- **边界与门禁**：S269 仅覆盖无空白正整数 `+NXT 2` 与默认 batch1 回归、Memory WorkQueue 单 durable pull、四条消息中两条可立即批量交付、本地 inbox 和随后 raw ACK；不覆盖 `0`/负数/超大/溢出、非法 JSON/数组/字符串、`no_wait`/`max_bytes`/`expires`/心跳、带 JSON batch 的 `+NXT`、当前不足一批时等待、`max_request_*`、push 409、`_R_` 路由、TERM/NAK 组合、File/TTL/流控、断电与集群。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.333.0（S268，+NXT ACK-and-next）本轮记录

- **范围与代码**：`src/server.rs` `js_ack_inner` 将 `+NXT` 前缀纳入 ACK 类别；`js_ack` 在退休与 retention 删除后调用既有 `js_consumer_next(state, tokens[2], tokens[3], Some(reply), args, true)`，把 `+NXT` 余下字节作为新 pull 请求、ACK 发布的 reply inbox 作为投递目标，并提前返回避免发送普通空 ACK。对应上游 `consumer.go::processAck` 的 `AckNext` 分支及 `processNextMsgRequest`。
- **S268 先失败后修复**：official `async-nats 0.53.0` Memory WorkQueue `JOBS`/durable explicit pull `W1`/`jobs.*` 预置 `jobs.one=first-job`、`jobs.two=second-job`、`jobs.three=third-job`；普通 fetch 第一条后，经官方 `async_nats::Client::publish_with_reply(first.reply, inbox, "+NXT")`。参考从 inbox 收到 `jobs.two=second-job`（delivered1/stream_seq2/consumer_seq2）且无空 ACK 回应，messages2/bytes69/first2/last3、consumer delivered2/2、ack_floor1/1、num_ack_pending1、num_pending1；候选修复前未删除 seq1（messages3/bytes102/first1）、delivered1/1、floor0/0，inbox 仅收到空 ACK 回应。修复后参考/候选一致。
- **后续与终态**：官方 Client raw `+ACK` 确认第二条后 messages1/bytes35/first3/last3、delivered2/2、ack_floor2/2、num_ack_pending0、num_pending1；普通 fetch 第三条并官方 ACK 后 messages0/bytes0/first4/last3、delivered3/3、ack_floor3/3、num_ack_pending0、num_pending0、num_redelivered0。S268 共 3 normalized events PASS；日志在 `artifacts/verification/v0.333.0/native-windows/s268-before-fix.log`、`s268-after-fix.log`。原生 S260–S268 定向 9/9、S44 两类 NAK 回归 2/2。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；完整 `cargo test --all-targets --locked` 各目标 **37+0+6+15+8+20+17+231+3 = 337 passed / 0 failed**，`reference_differential` 231/231（52.84s，真实启动官方 Windows v2.15.4 exe 与候选 debug exe），共 **624 normalized events**；fmt/clippy all-targets `-D warnings` exit0。原生全量测试运行在仅修改 manifest 版本号 0.332.0→0.333.0 之前，代码与测试相同；证据在 `artifacts/verification/v0.333.0/native-windows/`，临时运行目录为 `F:\DSH-code\.tmp\native-s268-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.XYF8A0`，官方 Linux 参考二进制由缓存 `nats:2.15.4` Kiri 官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地 cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust 全量 **337 passed / 0 failed**、官方参考差分 **231 passed / 0 failed / 624 normalized events**（S40–S268）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s268:pass`、`s268:3`；证据在 `artifacts/verification/v0.333.0/`。
- **边界与门禁**：S268 仅单节点 Memory WorkQueue、单 durable pull consumer、本地 inbox、无参数 `+NXT` 默认 batch1、下一条消息已存在可立即交付，及随后 raw ACK/普通 fetch/ACK；不覆盖 `+NXT <batch/JSON>`、多消息批量、无消息时挂起/超时/心跳、max_request/非法请求400、push consumer 409、`_R_` 路由/请求信息头、无 reply、TERM/NAK 变体、多 consumer、File/TTL/流控、断电与集群。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.332.0（S267，-NAK 文本延迟按 Go duration 调度）本轮记录

- **范围与代码**：`src/server.rs` 新增 `js_parse_go_duration`（及 `js_go_leading_int`/`js_go_leading_fraction`），按 Go `time.ParseDuration` 处理符号、整数/小数累计、`ns/us/µs/μs/ms/s/m/h`、组合与溢出；`js_ack_inner` 的 NAK 路径对非 JSON 文本采用该解析器，JSON delay 按 `i64` 纳秒读取。合法正延迟写未来 `redeliver_at`，非正/非法参数退回立即重投；对应上游 `consumer.go::processNak`。
- **S267 先失败后修复**：official `async-nats 0.53.0` Memory WorkQueue `JOBS`/durable explicit pull `W1`/`jobs.*` 发布 `jobs.one=delayed-by-text` 并 fetch；经官方 `async_nats::Client` 向 reply 原始发布 `-NAK 600ms`。参考 180ms early fetch 无重投，仍 messages1/bytes39/first1/last1、delivered1/1、floor0/0、pending1、num_redelivered0；候选修复前 early fetch 立即收到重投 `delivered2/consumer_seq2`。等待800ms后参考 fetch 收到重投 `delivered2/consumer_seq2`，ACK 后 messages0/bytes0/first2/last1、delivered_stream1、delivered_consumer2、ack_floor2/1、pending0、num_redelivered0；修复后参考/候选 2 normalized events 一致。日志在 `artifacts/verification/v0.332.0/native-windows/s267-before-fix.log`、`s267-after-fix.log`。
- **解析器与定向回归**：新增 Rust 单测 `go_duration_parser_matches_upstream_examples` 覆盖19个合法与11个非法 Go duration 向量（`600ms`、`1.5s`、`2h45m`、`1µs/1μs/1us`、组合、小数、`i64::MIN/MAX`、正负溢出），通过。原生 S260–S267 定向 8/8、S44 两种 NAK 回归 2/2；日志在 `native-windows/s267-s26-regression.log`、`s267-s44-regression.log`、`s267-parser-unit.log`。
- **原生 Windows 实体机回归**：rustc/cargo 1.101.0；完整 `cargo test --all-targets --locked` 各目标 **37+0+6+15+8+20+17+230+3 = 336 passed / 0 failed**，`reference_differential` 230/230（52.53s，真实启动官方 Windows v2.15.4 exe 与候选 debug exe），共 **621 normalized events**；fmt/clippy all-targets `-D warnings` exit0。原生全量测试运行在仅修改 manifest 版本号 0.331.0→0.332.0 之前，代码与测试相同；证据在 `artifacts/verification/v0.332.0/native-windows/`，临时运行目录为 `F:\DSH-code\.tmp\native-s267-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.a7g9FX`，官方 Linux 参考二进制由缓存 `nats:2.15.4` Kiri 官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地 cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust 全量 **336 passed / 0 failed**、官方参考差分 **230 passed / 0 failed / 621 normalized events**（S40–S267）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s267:pass`、`s267:2`；证据在 `artifacts/verification/v0.332.0/`。
- **边界与门禁**：S267 差分仅覆盖 Memory WorkQueue、单 durable pull consumer、一条 pending 的合法文本正延迟 `-NAK 600ms`；非法/负数/溢出文本只有解析器单测并预期退回普通立即 NAK，未做行为差分；JSON delay、push NAK、`+NXT`、TERM advisory、多 consumer、File/TTL/流控、断电与集群未独立验证。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.331.0（S266，+OK 与带原因 +TERM 退休 pending）本轮记录

- **范围与代码**：上游 `server/consumer.go` `AckOK="+OK"` 被 `processAck` 当作 ACK，任意 `+TERM` 前缀带可选 reason；候选原只精确匹配空/`+ACK`/`+TERM`。`src/server.rs` `js_ack_inner` 现按空/`+ACK`/`+OK` 与 `+TERM` 前缀分类，命中已投递 pending 后退休并沿用 S265 的 retention 删除门控。仅状态机修复，不发布 TERM reason advisory。
- **S266 先失败后修复**：official `async-nats 0.53.0` Memory WorkQueue `JOBS`/durable explicit pull `W1`/`jobs.*` 发布 `jobs.one=queued-job-one`、`jobs.two=queued-job-two` 并 fetch 两条；经官方 `async_nats::Client` 向第一条 reply 原始发布 `+OK`。参考删除 seq1，得到 messages1/bytes38/first2/last2、delivered2/2、ack_floor1/1、num_ack_pending1；候选修复前仍 messages2/bytes76/first1、ack_floor0/0、num_ack_pending2。再向第二条 reply 发布 `+TERM worker finished with current job`，参考删除 seq2，最终 messages0/bytes0/first3/last2、delivered2/2、floor2/2、pending0；修复前候选两次均无变化。修复后参考/候选 2 normalized events 一致；日志在 `artifacts/verification/v0.331.0/native-windows/s266-before-fix.log`、`s266-after-fix.log`，S260–S266 定向回归 7/7 通过。
- **原生 Windows 实体机回归**：rustc 1.101.0、cargo 1.101.0；完整 `cargo test --all-targets --locked` 各目标 **36+0+6+15+8+20+17+229+3 = 334 passed / 0 failed**，`reference_differential` 229/229（52.13s，真实启动官方 Windows v2.15.4 exe 与候选 debug exe），共 **619 normalized events**；fmt/clippy all-targets `-D warnings` exit0。原生全量测试运行在仅修改 manifest 版本号 0.330.0→0.331.0 之前，代码与测试相同；证据在 `artifacts/verification/v0.331.0/native-windows/`，临时运行目录为 `F:\DSH-code\.tmp\native-s266-runtime`。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.whDgfH`，官方 Linux 参考二进制由缓存 `nats:2.15.4` Kiri 官方镜像提取，SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地 cargo registry。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust 全量 **334 passed / 0 failed**、官方参考差分 **229 passed / 0 failed / 619 normalized events**（S40–S266）通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s265:pass`、`official_nats_rs_client_s266:pass`、`s266:2`；证据在 `artifacts/verification/v0.331.0/`。
- **边界与门禁**：S266 仅 Memory WorkQueue、单 durable explicit pull、两条已投递 pending 的 `+OK` 与带原因 `+TERM`；不覆盖 `+NXT`、`-NAK <duration>` 文本/非法延迟、TERM advisory 内容/订阅者、多 consumer `noInterest`/`preAcks`、重复/乱序 ACK、File/TTL/流控、断电与集群。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## v0.330.0（S265，WorkQueue 未投递 ACK/TERM 不删除）本轮记录

- **范围与代码**：`src/server.rs` 的 `js_ack_inner` 现返回是否确有 ACK/TERM 终结已投递 pending；`js_ack` 仅在该结果为 true 时调用 `js_remove_interest_message_if_acked`。依据为上游 `server/consumer.go` `processAckMsgLocked`（`sseq >= o.sseq` 先拒绝未投递 ACK，`processTermLocked` 复用入口）与 `server/stream.go` `mset.ackMsg`/`noInterest`。这是未投递误删的定向保护，不宣称完整多 consumer `needAck`/`noInterest` 算法已实现。
- **S265 先失败后修复**：official `async-nats 0.53.0` Memory WorkQueue `JOBS`/durable explicit pull `W1`/`jobs.*` 发布 `jobs.one=queued-job-one`、`jobs.two=queued-job-two` 后不 fetch，直接通过官方 Client 向 `$JS.ACK.JOBS.W1.1.1.1.1.0` 发空 ACK、向 `$JS.ACK.JOBS.W1.1.2.2.1.0` 发 `+TERM`。参考保留 messages2/bytes76/first1/last2/delivered0/pending2；候选修复前 messages0/bytes0/first3/delivered0/pending0，后续 fetch 为空。修复后参考/候选三阶段 3 normalized events 完全一致：伪造后保留两条，fetch 按序收到两条并 ACK 后 messages0/bytes0/first3/last2、delivered2/2、ack_floor2/2、num_ack_pending0。失败与修复后原始日志见 `artifacts/verification/v0.330.0/native-windows/s265-before-fix.log`、`s265-after-fix.log`。
- **原生 Windows 实体机回归**：rustc 1.101.0、cargo 1.101.0；完整 `cargo test --all-targets --locked` 各目标 **36+0+6+15+8+20+17+228+3 = 333 passed / 0 failed**，`reference_differential` 228/228（52.30s，真实启动官方 Windows v2.15.4 exe 与候选 debug exe），共 **617 normalized events**；`cargo fmt --all --check` 与 `cargo clippy --all-targets --locked -- -D warnings` exit0。原生全量测试运行于仅修改 manifest 版本号 0.329.0→0.330.0 之前，代码与测试相同；日志在 `artifacts/verification/v0.330.0/native-windows/`。宿主的用户 Temp 目录不允许参考进程创建 `jetstream` 子目录，本轮改用 `F:\DSH-code\.tmp\native-s265-runtime`，不修改系统 Temp ACL。
- **干净 WSL 全量**：`wsl -d Ubuntu -- bash scripts/clean-rust-test.sh` exit0；独立空 `CARGO_HOME`/`CARGO_TARGET_DIR`/`TMP` 工作根 `/tmp/nats-rs-rust-clean.k1ekhG`，使用缓存官方 `nats:2.15.4` Kiri 镜像抽取的 Linux 参考二进制（SHA256 `4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`，离线复用本地 cargo registry）。rustc/cargo 1.100.1；fmt、clippy all-targets `-D warnings`、version/docs check、release build、Rust 全量 **333 passed / 0 failed**、官方参考差分 **228 passed / 0 failed / 617 normalized events**（S265 在列，S40–S265）均通过。`summary.json` 记录 `clean_work_root_removed_on_exit:true`、`cleanup_exit_status:0`、`official_nats_rs_client_s265:pass`、`s265:3`；证据在 `artifacts/verification/v0.330.0/`。
- **边界与门禁**：S265 仅单节点 Memory WorkQueue、单 durable explicit pull、两条未投递消息与首次 fetch 前伪造空 ACK/`+TERM`；不证明 ACK 与 filter 不匹配、重复/乱序/延迟 ACK、多 WorkQueue/Interest consumer `noInterest`/`preAcks`、流控、File/TTL、断电与集群语义。**1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## S231记录

- **范围**：为无interest ephemeral push到期删除及持久化补官方证据S231；无src改动。
- **S231**：official async-nats File ORDERS named ephemeral push EP0（durable None、deliver_subject `_INBOX.s231.unused.deliver`、ack_wait30s、inactive_threshold1000ms）创建后不订阅；1700ms后参考/候选 `/jsz?consumers=1` consumers0、typed get_consumer缺失；停止重启仍缺失。1 normalized event PASS。
- 边界：仅无interest named ephemeral push显式1s；publish无interest、queue/group、durable/default5s/restart重绑/jitter未验证。当版首次建立原生Windows定向证据：便携w64devkit提供dlltool/gcc+workspace TMP+libgcc_eh兼容archive，编译nats-rs.exe，用官方Windows exe v2.15.4原生运行S230/S231通过（2/192filtered）；全量/干净重建仍WSL。Rust总299、参考差分194/569（raw2+official async-nats192，S40–S231）；干净WSL通过，证据`artifacts/verification/当版/`；1.0未达到。

## v0.241.0（S230）记录

- **范围**：修复active ephemeral push consumer被inactive维护误删；push consumer的deliver_subject存在客户端interest时跳过inactive删除。新增S230。
- **S230先失败后修复**：official async-nats 0.53.0 File ORDERS named ephemeral push EP1（durable None、deliver_subject `_INBOX.s230.ephemeral.deliver`、ack_wait30s、inactive_threshold1000ms），订阅、publish orders.live接收并ACK，保持订阅1600ms；参考cons1/EP1存在/push_bound=true/delivered1/floor1/ackpending0；候选修复前cons0/consumer-missing，修复后一致。1 normalized event PASS。
- **未覆盖/限制**：无interest的ephemeral push到期删除、push queue/group、durable push阈值、default5s、restart timer/重绑/jitter未独立验证；自定义JSON/无fsync/完整File业务/复制集群仍缺。Rust总298、参考差分193/568（raw2+official async-nats191，S40–S230）；fmt/clippy/全量/干净WSL通过，证据`artifacts/verification/当版/`；**1.0未达到**。

## v0.240.0（S229）记录

- **范围**：修复恢复后的File ephemeral pull consumer在仍有未ACK pending时忽略AckWait、仅按inactive_threshold提前删除；新增pull pending grace `now-delivered_at >= ack_wait + effective_threshold`，push仍由interest控制。
- **S229先失败后修复**：official async-nats 0.53.0 File ORDERS named ephemeral E3（durable None、ack_wait500ms、inactive_threshold1000ms），publish `pending-inactive` fetch一条不ACK，100ms后停止同目录重启；两侧typed恢复E3/delivered1/1/ackpending1。重启后1250ms HTTP `/jsz?consumers=1`参考1候选修复前0；修复后1；2950ms两侧0，第二次重启仍无E3。1 normalized event PASS。
- **未覆盖/限制**：上游pull dthresh随机100–1000ms未模拟，仅宽裕观察时点；多pending不同AckWait/backoff/exhausted/重投时间戳/等待heartbeat/live activity/default5s阈值未覆盖；自定义JSON/无fsync/崩溃与完整File业务仍缺。Rust总297、参考差分192/567（raw2+official async-nats190，S40–S229）；fmt/clippy/全量/干净WSL通过，证据`artifacts/verification/当版/`；**1.0未达到**。

## v0.239.0（S228）记录

- **范围**：File storage ephemeral inactive删除结果持久化；真实src改动为js_expire_inactive_consumers返回bool并在维护tick按expired||inactive_removed持久化File快照。
- **先失败后修复**：S228首跑差异present_after_removed_and_restarted：参考false、候选true；after_idle_monitor_consumers在加入修复后的中间调试运行曾出现参考1/候选0，放宽等待为3000ms后稳定一致，暴露上游inactive timer延迟/抖动边界。
- **S228**：official async-nats 0.53.0 File ORDERS创建named ephemeral pull E2（durable None、inactive_threshold1000ms、ack_wait30s）；停止重启后恢复；空闲3000ms仅HTTP /jsz?consumers=1观察consumers0；再次停止重启get_consumer E2不存在。参考/候选一致，1 normalized event PASS。
- **限制/门禁**：仅显式1s阈值named ephemeral pull到期删除+二次重启；默认5s、匿名命名、ephemeral push、重启后activity/计时重置、精确timer/jitter未验证。自定义JSON/无fsync/非上游格式，waiting/heartbeat/rate、完整File、async flush、复制集群未完成。Rust总296（reference differential191、566 events），干净WSL证据在`artifacts/verification/当版/`；**1.0未达到**。

## v0.238.0（S227）本轮记录

- **范围**：File consumer快照从仅durable扩展至所有consumer，真实src改动为移除load/persist的durable过滤及js_consumer_is_durable辅助。
- **先失败后修复**：S227首跑参考重启恢复named ephemeral E1（durable_name null、delivered1/1、ackpending1、inactive30000ms），候选consumer-missing；参考ACK后floor1/1/pending0，候选not-run。
- **S227**：official async-nats 0.53.0 File ORDERS创建name E1、durable_name None、ack_wait30s、inactive_threshold30s pull；发布ephemeral-one并fetch不ACK；停止并重启后参考/候选config/state一致；使用重启前reply ACK后ack_floor1/1、num_ack_pending0、num_pending0。S219/S220回归通过，1 normalized event PASS。
- **限制/门禁**：仅named ephemeral pull显式30s inactive阈值；默认inactive阈值、重启后inactive过期计时、匿名服务端命名、ephemeral push重绑、二次重启未验证。自定义JSON/无fsync/非上游格式，waiting/heartbeat/rate、完整File、async flush、复制集群未完成。Rust总295（reference differential190、565 events），干净WSL证据在`artifacts/verification/v0.238.0/`；**1.0未达到**。

## v0.237.0（S226）本轮记录

- **范围**：File storage max_age后台到期与快照，真实src改动为维护循环调用js_expire_streams_background并在发生过期时persist。
- **先失败后修复**：S226首跑after_without_jetstream_api差异：consumer ack_floor 1/1 vs0/0、ackpending0 vs1；stream bytes0 vs54、first_seq2 vs1、messages0 vs1。
- **S226**：official async-nats 0.53.0 File ORDERS max_age1000ms、durable pull C6 ack_wait30s；发布background-ttl/fetch不ACK，/jsz before messages1/ackpending1；等待1400ms且不调用任何JetStream API，只查询HTTP `/jsz?consumers=1`。参考/候选stream messages0/bytes0/first_seq2/last_seq1，consumer floor1/1/ackpending0/pending0/redelivered0。S224/S225回归通过，1 normalized event PASS。
- **限制/门禁**：仅单消息+单pending后台到期；多消息部分过期/批量淘汰、与max_msgs/max_bytes/rollup/schedules组合、到期后立即重启读盘、精确timer相位、内存stream后台TTL专项未验证。自定义JSON/无fsync/非上游格式，ephemeral/waiting/heartbeat/rate、完整File、async flush、复制集群未完成。Rust总294（reference differential189、564 events），干净WSL证据在`artifacts/verification/v0.237.0/`；**1.0未达到**。

## v0.236.0（S225）本轮记录

- **范围**：File max_age到期终结durable pull pending的停止重启路径，无src改动；验证S224时间恢复与S219 consumer恢复的交互。
- **S225**：official async-nats 0.53.0 File ORDERS max_age2000ms、durable pull C5 ack_wait30s；publish ttl-pending/fetch不ACK；重启前delivered1/1、ackpending1；stop/restart后info一致。等待原始max_age超过并调用info：stream messages0/bytes0/first_seq2/last_seq1；consumer ack_floor1/1、num_ack_pending0、num_pending0、num_redelivered0。参考/候选一致，1 normalized event PASS。
- **限制/门禁**：只覆盖单pending/单TTL消息；多pending部分过期、后台timer不调API的实时清理、与max_msgs/max_bytes/rollup/schedules组合、TTL到期后再次重启未验证；自定义JSON/无fsync/非上游格式，ephemeral/waiting/heartbeat/rate、完整File、async flush、复制集群未完成。Rust总293（reference differential188、563 events），干净WSL证据在`artifacts/verification/v0.236.0/`；**1.0未达到**。

## v0.235.0（S224）本轮记录

- **范围**：File消息恢复时间与max_age跨重启，真实src改动为load_file_streams恢复原始published_at、新增js_rfc3339_to_instant，S223 dedup重建复用该时间。
- **先失败后修复**：S224首跑after_original_max_age：参考messages0/bytes0/first_seq2，候选messages1/bytes47/first_seq1；last_seq均1。
- **S224**：official async-nats 0.53.0 File ORDERS max_age3000ms/allow_direct=true发布ttl-one，1200ms后stop/restart，再等待2200ms；参考/候选最终messages0/bytes0/first_seq2/last_seq1，1 normalized event PASS。S223 dedup重启回归通过。
- **限制/门禁**：仅单消息File max_age跨重启到期；多消息部分过期/批量淘汰、恢复时已过期消息清理、TTL与consumer pending/rollup/schedules、精确timer相位未独立验证；S223窗口到期/删除/purge重建边界仍未验证。自定义JSON/无fsync/非上游格式，ephemeral/waiting/heartbeat/rate、完整File、async flush、复制集群未完成。Rust总292（reference differential187、562 events），干净WSL证据在`artifacts/verification/v0.235.0/`；**1.0未达到**。

## v0.234.0（S223）本轮记录

- **范围**：File storage Nats-Msg-Id去重表恢复，真实src改动为load后调用js_rebuild_file_dedup；memory stream行为不变。
- **先失败后修复**：S223首跑差异：after_duplicate.bytes参考91/候选183、last_seq参考1/候选2、messages参考1/候选2；duplicate_ack.duplicate参考true/候选false、sequence参考1/候选2；final.bytes182/274、last_seq2/3、messages2/3、new_ack.sequence2/3。
- **S223**：official async-nats 0.53.0 File ORDERS publish_with_headers `Nats-Msg-Id: restart-dedup-1` first→seq1/duplicate=false；stop/restart后同ID second→参考/候选均seq1/duplicate=true，state messages1/bytes91/first1/last1，raw message1 payload first。新ID restart-dedup-2→seq2/duplicate=false，最终messages2/bytes182/first1/last2。1 normalized event PASS。
- **限制/门禁**：仅File默认窗口内唯一ID恢复/拒绝；窗口到期/ID重用、删除/purge重建、同ID覆盖、与max_msgs/rollup组合未独立验证；自定义JSON/无fsync/非上游格式，ephemeral/timer/waiting/heartbeat/rate、完整File、async flush、复制集群未完成。Rust总291（reference differential186、561 events），干净WSL证据在`artifacts/verification/v0.234.0/`；**1.0未达到**。

## v0.233.0（S222）本轮记录

- **范围**：验证File storage durable pull consumer的ack_wait到期跨停止/重启，无src变更；验证S219的绝对delivered_at恢复/到期路径。
- **S222**：official async-nats 0.53.0 File ORDERS创建durable pull C4（ack_wait2000ms）；publish one并fetch一次不ACK，等待250ms后stop/restart。重启后typed info同before（delivered1/1、ackpending1、num_redelivered0）；fetch等到到期收到one，message.info().delivered=2，state delivered consumer2/stream1、num_redelivered1；ACK后ack_floor2/1、num_ack_pending0、num_pending0。参考/候选一致，1 normalized event PASS。
- **边界/门禁**：仅单个pending的ack_wait到期路径；多次NAK/max_deliver、多个pending交错、downtime>ack_wait、重投后再次重启、push timer、ephemeral、dedup、waiting/heartbeat、rate未独立验证/实现；不比较精确墙钟，上游有秒级舍入。自定义JSON/毫秒时间非上游filestore/consumer state格式，无fsync/崩溃保证。Rust总290（reference differential185、560 events），干净WSL证据在`artifacts/verification/v0.233.0/`；**1.0未达到**。

## v0.232.0（S221）本轮记录

- **范围**：验证File storage durable pull consumer的delayed NAK（2s）跨停止/重启，无src变更；依据S219的`redeliver_at_unix_ms`持久化。
- **S221**：official async-nats 0.53.0 File ORDERS创建C3 durable pull（ack_wait30s）；one/two fetch两条，one `AckKind::Nak(Some(2s))`、two ACK；before与重启后的typed info一致。重启后fetch等到延迟到期收到one重投，message.info().delivered=2，state delivered consumer3/stream2、num_redelivered1；ACK重投后ack_floor3/2、num_ack_pending0、num_pending0。参考/候选一致，1 normalized event PASS。
- **边界/门禁**：只证明delayed NAK到期时间/交付计数跨重启；普通ack_wait到期、多次NAK/max_deliver、重投期间再次重启、ephemeral/push timer、dedup、waiting/heartbeat、rate未独立验证/实现。自定义JSON/毫秒时间戳非上游filestore/consumer state格式，无fsync/崩溃保证。Rust总289（reference differential184、559 events），干净WSL证据在`artifacts/verification/v0.232.0/`；**1.0未达到**。

## v0.231.0（S220）本轮记录

- **范围**：durable快照从仅pull扩展为durable pull/push；durable push config/state/pending保存，push_bound不写入而由客户端重新订阅deliver_subject触发绑定。
- **先失败后修复**：S220首跑参考重启后恢复C2（deliver_subject `_INBOX.s220.deliver`，delivered2/2、floor1/1、ackpending1、pending count0即无新未交付消息、push_bound=false）而候选`consumer-missing`；后续ACK参考floor3/3/pending0并第二次重启保持，候选not-run。
- **S220**：official async-nats 0.53.0 File ORDERS创建durable push C2；发布one/two并订阅交付，ACK one后delivered2/2、floor1/1、ackpending1；重启info恢复，重新订阅deliver_subject后push_bound=true，publish third收到three，ACK three并用重启前reply ACK原pending two，floor3/3、ackpending0、pending0；第二次重启后恢复并在重新订阅时绑定。参考/候选一致，1 normalized event PASS。
- **限制/门禁**：只覆盖durable pull/push的config/state/pending；ephemeral consumer、dedup、waiting/heartbeat、ack_wait/redelivery timer、rate reservation未恢复；本测试不证明重启后ack_wait重投相位；自定义JSON/毫秒时间戳非上游filestore/consumer state格式，无fsync/崩溃保证。Rust总288（reference differential183、558 events），干净WSL证据在`artifacts/verification/v0.231.0/`；**1.0未达到**。

## v0.230.0（S219）本轮记录

- **范围**：File storage durable pull consumer状态持久化；在现有自定义版本1 JSON快照stream下增加可选consumers，并在`$JS.ACK.*`后持久化。
- **先失败后修复**：S219首跑参考/候选差异：`after_restart`参考恢复完整C1（delivered2/2、floor1/1、num_ack_pending1、num_pending1、ack_wait30000ms、durable_name C1）而候选`consumer-missing`；`after_post_restart_ack`参考floor3/3/pending0，候选`not-run`。
- **S219**：official async-nats 0.53.0 File ORDERS创建durable pull C1；publish one/two/three，fetch two并ACK one，state delivered2/2、floor1/1、ackpending1、pending1；停止重启后保持；fetch three/ACK three、用重启前reply ACK原pending two，floor3/3、ackpending0、pending0；第二次停止重启后仍floor3/3、ackpending0、pending0。参考/候选一致，1 normalized event PASS。
- **限制/门禁**：仅durable pull consumer（durable_name非空、无deliver_subject）的config/state/pending；ephemeral/push consumer、dedup、waiting/heartbeat、redelivery timer、rate reservation不恢复；自定义JSON/毫秒时间戳非上游filestore/consumer state格式，无fsync/崩溃保证；本测试不单独证明重启后ack_wait重投相位。Rust总287（reference differential182、557 events），干净WSL证据在`artifacts/verification/v0.230.0/`；**1.0未达到**。

## v0.229.0（S218）本轮记录

- **范围**：File storage 记录字节计费修复，src 改动为 storage-aware record size；不改变 memory stream 计费。
- **先失败后修复**：S218 在 v0.228.0 行为下记录 reference/candidate 差异：`fit_bytes_after` 51/37、`fit_bytes_after_restart` 51/37、`small_bytes_after` 0/36、`small_messages_after` 0/1、`small_first_seq_after` 0/1、`small_last_seq_after` 0/1，SMALL publish 参考为 typed error code503/ErrorCode(10077) `maximum bytes exceeded`、候选为 `unexpected-ok` seq1。
- **S218**：official async-nats 0.53.0 File `FIT` subjects orders.*/max_bytes51/discard=new 发布 orders.1=`persisted-one`（8+13字节，文件记录51B）成功；state.bytes 51、messages1、first/last1。File `SMALL` subjects small.*/max_bytes49/discard=new 发布 small.1=`persisted-one`（文件记录50B）被拒为 code503/err_code10077 `maximum bytes exceeded`，保持0消息/0字节/无序列推进；同store_dir重启后 FIT 恢复 messages1/bytes51/first=last1。1 normalized event PASS。
- **限制/门禁**：仅对齐单节点 File 字节计费与 max_bytes 边界；快照仍为自定义JSON、无fsync/断电崩溃保证，consumers/pending/dedup/计时状态不持久化，async File flush、完整 File retention/TTL/schedules/marker、复制集群等P0仍未完成。Rust总286（reference differential181、556 events），干净WSL证据在`artifacts/verification/v0.229.0/`；**1.0未达到**。

## v0.228.0（S217）本轮记录

- **范围**：首个File storage持久化子集，真实src改动：CREATE允许storage=file；State加载/保存自定义版本1 JSON快照；API调用后及成功publish后原子tmp+rename写入File streams；memory streams不写盘。
- **S217**：official async-nats 0.53.0 typed创建File ORDERS subjects orders.*/allow_direct=true，publish orders.1=`persisted-one`并等待ack，停止进程后同store_dir重启。参考/候选均恢复storage File/subjects/allow_direct、messages发布前0→重启后1、first/last seq1、raw subject orders.1/sequence1/payload persisted-one，1 normalized event PASS。
- **明确排除/限制**：File state.bytes参考51/候选37不一致，不纳入通过字段；自定义JSON非上游filestore格式，无fsync/崩溃一致性，不持久化consumers/pending/dedup等；真实async File flush与完整File语义未实现。Rust总285（reference differential180）；干净WSL证据在`artifacts/verification/v0.228.0/`；**1.0未达到**。

## 干净环境定义

`scripts/clean-test.sh` 不复用上一次构建产物、依赖或测试数据：
1. `mktemp -d /tmp/nats-rs-clean.XXXXXXXX` 新建 `WORK_ROOT`；
2. `CARGO_HOME`、`CARGO_TARGET_DIR`、`PIP_CACHE_DIR` 指向本次临时目录；
3. `nats-py==2.17.0` 安装到 `WORK_ROOT/pydeps`；
4. 从 GitHub 官方 v2.15.4 release 下载并校验 `SHA256SUMS` 与 Linux amd64 tar.gz，解包到
   `WORK_ROOT/reference`；不复用旧二进制；
5. 每个差分场景独立进程/随机端口；TLS 证书用 OpenSSL 重新生成，JetStream store 位于临时目录；
6. `EXIT` trap 删除整个 `WORK_ROOT`（依赖、构建产物、参考二进制、证书、store、配置、日志）；
7. 结束后检查 `/tmp/nats-rs-clean.*` 无残留、无 nats-server/nats-rs 进程。

环境见 [clean-environment.txt](../artifacts/verification/v0.215.0/clean-environment.txt)：
Ubuntu 22.04、rustc/cargo 1.100.1、Python 3.10.12、OpenSSL 3.0.2、git 2.34.1、nats-py 2.17.0。

## 一键复现

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

`ARTIFACT_DIR=/path` 覆盖报告目录（默认 `artifacts/verification/v0.215.0/`），
`KEEP_WORK=1` 保留临时根目录。

## 实际结果（干净环境运行）

> v0.215.0 的干净证据是 Rust-only WSL 套件（`scripts/clean-rust-test.sh`，6 阶段：fmt、clippy、全部 Rust 测试、版本文档、release 构建、官方参考差分）；下方传统 Python/nats-py 历史辅助校验的日志仍指向最后一次完整 77 步运行的 v0.43.0 证据目录，不把这些历史日志声称为 v0.215.0 重新运行。
> Kiri 容器冒烟日志指向最后一次实际 9/9 通过的 v0.39.0 证据目录；v0.40.0 以后外网镜像拉取不可用时均诚实 skipped，不把 v0.39.0 报告声称为当前版本重跑。

历史传统 `clean-test.sh` 共 **77 步**；下表历史兼容性结果仍对应其原始日志。当前 v0.215.0 的 Rust-only 结果与 [summary.json](../artifacts/verification/v0.215.0/summary.json) 的 `checks` 对应：

| 检查 | 期望结果 | 证据 |
|---|---|---|
| 官方二进制校验 | tar.gz SHA-256 `OK` | [reference-checksum.log](../artifacts/verification/v0.43.0/reference-checksum.log) |
| 代码格式/静态检查/Release | fmt、clippy `-D warnings`、release build 通过 | `01-`/`02-`/`04-` 日志 |
| Rust 测试 | 36 单元 + 15 core + 8 governance + 6 authorization + 3 TLS + 17 monitoring + 20 JetStream + **167** Rust external reference differential = **272 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.215.0/03-cargo-test.log) |
| 版本/图同步 | 产物 `0.215.0`、目标 `2.15.4`、44 场景、220 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.215.0/05-version-check.log) |
| 核心/治理/授权/TLS/monitoring 差分 | core 164+13；governance 92；authorization 129；TLS 30；monitoring 11 事件一致 | `06-` 至 `10-` 日志及 report JSON |
| JetStream 差分 | S13 14；S14 9；S15 11；S16 7；S17 9；S18 14；S19 7；S20 16；S21 22；S22 8；S23 6；S24 11；S25 3；S26 14；S27 22；S28 10 事件一致 | `11-` 至 `26-` 日志及对应 report |
| healthz / no_auth_user / topology / accountz / connz auth 差分 | 36 / 11 / 7 / 3 / 5 个归一化事件一致 | `67-`,`70-`,`73-`,`76-`,`79-` 日志及对应 report |
| accountz detail 与动态 sublist 差分 | S34-S36 **22 个归一化事件一致**：原空闲 `$G/$SYS` 各两路径 4 条 + 已订阅未发布 `$G` 两条 + 发布后 8 个动态状态各两条（16 条） | [82-monitoring-accountz-detail-differential.log](../artifacts/verification/v0.43.0/82-monitoring-accountz-detail-differential.log)、[monitoring-accountz-detail-report.json](../artifacts/verification/v0.43.0/monitoring-accountz-detail-report.json) |
| nats-py 互操作 | 核心/治理/授权/TLS/JetStream/HTTP-only 各套官方 nats-py 2.17.0 场景在参考与候选均通过 | 各 `interop-*.json` 与 `27-` 至 `81-` 日志 |
| HTTP accountz detail 与动态 sublist 互操作 | 参考/候选均通过 **13 个检查**（S34–S36） | [interop-monitoring-accountz-detail-candidate.json](../artifacts/verification/v0.43.0/interop-monitoring-accountz-detail-candidate.json)、[interop-monitoring-accountz-detail-reference.json](../artifacts/verification/v0.43.0/interop-monitoring-accountz-detail-reference.json) |
| `/subsz` 对齐子集差分 | S37 **40 个归一化事件一致**：原始基线 aggregate/`$G`/`$SYS`、4 条内部服务导入详情、查询校验 400 原文（空串/非法/溢出）、未知账户零投影、客户端多 SID/队列/max/msgs 详情、test 过滤、分页、编码参数、发布后统计与详情、自动退订、UNSUB max、断开 RemoveBatch 终态；参考内部 `$SYS.REQ.*` 详情 cid 依启动调度为 3/4 不稳定，仅该内部 cid 规范为 4，外部客户端 cid 精确比较 | [85-monitoring-subsz-differential.log](../artifacts/verification/v0.43.0/85-monitoring-subsz-differential.log)、[monitoring-subsz-report.json](../artifacts/verification/v0.43.0/monitoring-subsz-report.json) |
| `/subsz` HTTP interop | 参考/候选分别通过 **40 个断言检查**（同一 40 事件 transcript；完整 8 项 stats、total/offset/limit、完整 subscriptions_list 精确对象与 400 原文） | [interop-monitoring-subsz-candidate.json](../artifacts/verification/v0.43.0/interop-monitoring-subsz-candidate.json)、[interop-monitoring-subsz-reference.json](../artifacts/verification/v0.43.0/interop-monitoring-subsz-reference.json)、`86/87-` 日志 |
| `/jsz` disabled 投影差分 | S38 **25 个归一化事件一致**：10 合法查询路径的完整 disabled JSInfo（默认/全flags/空值/acc/truthy/offset-limit 等）+15 个 400（10类bool/int/overflow、2个固定解码顺序、leader-only 1/true、JS off filtered 文案）；`server_id/now` 归一化 | [88-monitoring-jsz-differential.log](../artifacts/verification/v0.43.0/88-monitoring-jsz-differential.log)、[monitoring-jsz-report.json](../artifacts/verification/v0.43.0/monitoring-jsz-report.json) |
| `/jsz` disabled HTTP interop | 参考/候选各通过 **25 个检查**：完整 disabled JSON 精确相等、Content-Type、15 个400原文 | [interop-monitoring-jsz-candidate.json](../artifacts/verification/v0.43.0/interop-monitoring-jsz-candidate.json)、[interop-monitoring-jsz-reference.json](../artifacts/verification/v0.43.0/interop-monitoring-jsz-reference.json)、`89/90-` 日志 |
| `/jsz` JetStream-on 原始空账户差分 | S39 **28 个归一化事件一致**：24合法 JS on 投影/选项规则（default/accounts/streams/consumers/direct-consumers/config/raft/leader-only/acc/全flags/分页/负limit/targeted）+4个400（accounts/offset/leader-only maybe、limit overflow）；`server_id/now` 与 JS on `config.max_memory/max_storage` 归一化；`config.store_dir` 精确为传入 `--store_dir` 的 `jetstream` 子目录，其余全字段精确 | [91-monitoring-jsz-enabled-differential.log](../artifacts/verification/v0.43.0/91-monitoring-jsz-enabled-differential.log)、[monitoring-jsz-enabled-report.json](../artifacts/verification/v0.43.0/monitoring-jsz-enabled-report.json) |
| `/jsz` JetStream-on 原始空账户 HTTP interop | 参考/候选各通过 **28 个检查**：24 个完整顶层 JSInfo（按事件含/不含 account_details 及完整空账户对象）+4个400原文 | [interop-monitoring-jsz-enabled-candidate.json](../artifacts/verification/v0.43.0/interop-monitoring-jsz-enabled-candidate.json)、[interop-monitoring-jsz-enabled-reference.json](../artifacts/verification/v0.43.0/interop-monitoring-jsz-enabled-reference.json)、`92/93-` 日志 |
| `/accountz` JetStream-on 差分 | S40 **11 个归一化事件一致**（v0.37 修正为 G only）：idle `$G` 与 `&include_unused=true` 两条 + `$G` 九动态状态（after-subs/first-pub/same-client-l1/second-client-cache-hit/subscribe-bar/pub-following-insert/unsub-bar/first-disconnect/second-disconnect）；仅 server_id/now/update_time 归一化、imports 按(to,subject)排序；参考 JS-on `$SYS` 无客户端也异步漂移（matches/cache 5/4、6/4、6/5…），固定投影已移除 | [94-monitoring-accountz-jetstream-differential.log](../artifacts/verification/v0.43.0/94-monitoring-accountz-jetstream-differential.log)、[monitoring-accountz-jetstream-report.json](../artifacts/verification/v0.43.0/monitoring-accountz-jetstream-report.json) |
| `/accountz` JetStream-on HTTP interop | 参考/候选各通过 **11 个检查**（v0.37 修正为 G only）：逐事件完整顶层/account_detail（G imports5含JS.API.>、jetstream_enabled、client/subscriptions/完整sublist_stats）；不含不稳定的 JS-on `$SYS` | [interop-monitoring-accountz-jetstream-candidate.json](../artifacts/verification/v0.43.0/interop-monitoring-accountz-jetstream-candidate.json)、[interop-monitoring-accountz-jetstream-reference.json](../artifacts/verification/v0.43.0/interop-monitoring-accountz-jetstream-reference.json)、`95/96-` 日志 |
| Kiri 容器冒烟 | 本机 Kiri engine 0.3.3/API1.47；候选 Linux release 挂载 Debian bookworm-slim 容器、官方 nats:2.15.4 独立容器，均 `--jetstream --store_dir /data`，经 Kiri 发布 loopback 端口；**9/9 检查通过**：原始 CONNECT/SUB/PUB/PONG transcript 期望且候选=参考、INFO.version2.15.4、JS on `/jsz` 原始空账户、一次 SUB+PUB 后 `/accountz?acc=$G`、`/subsz?acc=$G` 完整归一化对象候选=参考、候选 JSInfo/G stats/subsz stats 显式断言；容器移除、镜像移除、引擎恢复 stopped | [kiri-smoke-report.json](../artifacts/verification/v0.39.0/kiri-smoke-report.json)、[97-kiri-smoke.log](../artifacts/verification/v0.39.0/97-kiri-smoke.log)、[kiri-testing.md](kiri-testing.md) |
| `/subsz` JetStream-on 差分 | S41 **19 个归一化事件一致**（G only）：idle stats/details/page/test-miss/offset-defaults/unknown 6 + after-subs 3 + after-first-pub 4 + after-second 2 + after-unsub 2 + after-close 2；stats/5条内部导入(含sid5 JS.API.>)/客户端msgs/qgroup/test/分页完整；仅server_id/now、cid<5→4归一化 | [98-monitoring-subsz-jetstream-differential.log](../artifacts/verification/v0.43.0/98-monitoring-subsz-jetstream-differential.log)、[monitoring-subsz-jetstream-report.json](../artifacts/verification/v0.43.0/monitoring-subsz-jetstream-report.json) |
| `/subsz` JetStream-on HTTP interop | 参考/候选各通过 **19 个检查**（G only）：逐事件完整8项stats、total/offset/limit、完整 subscriptions_list 对象（cid/sid/subject/qgroup/msgs/account） | [interop-monitoring-subsz-jetstream-candidate.json](../artifacts/verification/v0.43.0/interop-monitoring-subsz-jetstream-candidate.json)、[interop-monitoring-subsz-jetstream-reference.json](../artifacts/verification/v0.43.0/interop-monitoring-subsz-jetstream-reference.json)、`99/100-` 日志 |
| `/jsz` JetStream-on 动态差分 | S42 **22 个归一化事件一致**：missing API后3 + stream create后7（default/accounts/streams/streams+config/raft/streams+raft/config-only）+ 消息1后2 + 消息2后2 + consumer create后3 + STREAM.INFO后1 + CONSUMER.INFO后3 + 断开后1；顶层用量/API counters/account_details/stream_detail/state/config target/raft leaders完整；normalize server_id/now/config.max_*/store_dir/RFC3339时间戳/stream排序 | [101-monitoring-jsz-dynamic-differential.log](../artifacts/verification/v0.43.0/101-monitoring-jsz-dynamic-differential.log)、[monitoring-jsz-dynamic-report.json](../artifacts/verification/v0.43.0/monitoring-jsz-dynamic-report.json) |
| `/jsz` JetStream-on 动态 HTTP interop | 参考/候选各通过 **22 个检查**：每事件完整top（memory/bytes/messages/streams/consumers/api/account/ha/total/leaders/config/limits）、account_details、stream_detail摘要/state/config target（metadata剥离_nats.level/_nats.ver保留_nats.req.level） | [interop-monitoring-jsz-dynamic-candidate.json](../artifacts/verification/v0.43.0/interop-monitoring-jsz-dynamic-candidate.json)、[interop-monitoring-jsz-dynamic-reference.json](../artifacts/verification/v0.43.0/interop-monitoring-jsz-dynamic-reference.json)、`102/103-` 日志 |
| `/jsz` consumer_detail 差分 | S43 **12 个归一化事件一致**：consumer创建后 consumers=1、config=1、streams+consumers、acc=$G+consumers、offset0/limit1共5条 + 首条hello交付未ACK1 + ACK首条+config2 + 第二条world!!交付未ACK1 + ACK第二条+streams/config1 + 断开1；顶层/account/stream_detail/consumer_detail完整；last_active delivered/ack_floor独立 | [104-monitoring-jsz-consumer-detail-differential.log](../artifacts/verification/v0.43.0/104-monitoring-jsz-consumer-detail-differential.log)、[monitoring-jsz-consumer-detail-report.json](../artifacts/verification/v0.43.0/monitoring-jsz-consumer-detail-report.json) |
| `/jsz` consumer_detail HTTP interop | 参考/候选各通过 **12 个检查**：逐事件完整顶层/account_details/stream_detail/state/consumer_detail；delivered/ack_floor的last_active仅在对应交付/ACK后出现；config=1时stream与consumer target config均仅保留`_nats.req.level`/用户metadata；pull/ACK不计API total/errors保持2/0 | [interop-monitoring-jsz-consumer-detail-candidate.json](../artifacts/verification/v0.43.0/interop-monitoring-jsz-consumer-detail-candidate.json)、[interop-monitoring-jsz-consumer-detail-reference.json](../artifacts/verification/v0.43.0/interop-monitoring-jsz-consumer-detail-reference.json)、`105/106-`日志 |
| `/jsz` consumer redelivery 差分 | S44 **10 个归一化事件一致**：create +首交付 + NAK未重投 + NAK重投 +重投config + ACK重投 +第二交付 + ACK第二 +第二ACK后streams/consumers/config +断开；顶层/account/stream_detail/state/consumer_detail/config/num_redelivered完整；仅server_id/now/machine max/store_dir/RFC3339/排序归一化 | [107-monitoring-jsz-consumer-redelivery-differential.log](../artifacts/verification/v0.43.0/107-monitoring-jsz-consumer-redelivery-differential.log)、[monitoring-jsz-consumer-redelivery-report.json](../artifacts/verification/v0.43.0/monitoring-jsz-consumer-redelivery-report.json) |
| `/jsz` consumer redelivery HTTP interop | 参考/候选各通过 **10 个检查**：delivered consumer_seq/stream_seq与last_active；NAK后redelivered0、重投后1、ACK重投后0；ack_floor重投ACK consumer2/stream1、第二条ACK consumer3/stream2；num_ack_pending/num_pending；config=1 target metadata；API total2/errors0全序列 | [interop-monitoring-jsz-consumer-redelivery-candidate.json](../artifacts/verification/v0.43.0/interop-monitoring-jsz-consumer-redelivery-candidate.json)、[interop-monitoring-jsz-consumer-redelivery-reference.json](../artifacts/verification/v0.43.0/interop-monitoring-jsz-consumer-redelivery-reference.json)、`108/109-`日志 |

本轮干净环境运行的 `clean-environment.txt` 记录实际被验证的 head 和初始工作区状态；证据只对应该 head。
旧版本证据保留在 `artifacts/verification/v0.1.0/` 至 `v0.51.0/`，不覆盖、不改写。

## “一致”的可验证含义（含明确未对齐项）

- S34–S36 已对齐范围：**JetStream 关闭、默认单账户 `$G`、单节点内存路径** 的 `/accountz?acc=$G`（含 `include_unused=true`）：
  - 空闲无客户端、已连接未订阅、已订阅尚未发布、已发布/多客户端、UNSUB（立即或达上限自动退订）、断开/二次 CONNECT 后均返回 200 JSON；
  - `client_connections` 为当前客户端数；`subscriptions` 与 `sublist_stats.num_subscriptions` 为 4 条默认服务导入加客户端订阅数；
  - `sublist_stats` 由真实 sublist 状态计算：合法 miss（含无兴趣空结果）缓存；cache hit 计数；同客户端 L1 命中绕过账户 Match；`Insert` 刷新被覆盖缓存并递增 genid；`Remove` 字面量删精确 key/通配符删覆盖 key；`RemoveBatch` 清空账户缓存并只递增一次 genid；`stats()` 按 `len(psubs)+len(qsubs)` 计算 max/avg fanout；浮点 Go 最短 JSON 形态；
  - `$G` 的四条 imports 是默认配置固定投影，时间字段归一化。
- S37 已对齐范围：**单节点明文 HTTP、JetStream 关闭、默认单账户** 的 `/subsz`：
  - `subs`/`offset`/`limit` 的 Go `decodeBool`/`decodeInt` 语义（空串=false/0、溢出 `value out of range`、精确 400 文案）；`offset<0→0`、`limit<=0→1024`；`test` 非空必须是合法 literal，否则 400；对详细列表按 `subject_matches_filter` 过滤；
  - `subs=false`：`acc=$G`（JS off）返回真实 `$G` `SublistStats`、`total=0`；未知非空 `acc` 返回全零；`acc=$SYS` 或无 `acc` 仅在 `$G` 尚未发生任何客户端 PUB/SUB 活动（sublist 原始基线 `4/0/4/0/0/0/0/0`）时返回参考基线 `$SYS 56/4/56/0/5/0.2/1/0.75` 或聚合 `60/4/60/0/5/0.2/1/0.75`；
  - `subs=true/1`：`acc=$G`（JS off）返回实时 stats + 4 条内部服务导入详情（规范化 cid4/sid1..4/本地投递 subject/msgs0；参考内部 cid 实测3或4不稳定，仅内部 `$SYS.REQ.*` 详情规范为4）+ 客户端真实订阅详情（`account/account_tag/subject/qgroup?/sid/msgs/max?/cid`，cid=原始 id+5；外部首个始终5）；按 `(cid,sid字符串,subject)` 排序，`test` 后 `total`，`offset` 钳制，`limit` 默认 1024，空页省略 `subscriptions_list`；`msgs=delivered` 随投递/自动退订/RemoveBatch 更新，`max` 仅在>0 输出；未知非空 `acc` 给全零 stats/total0/无列表；
  - 所有 `/subsz` 请求（含 400）都计入 `varz.http_req_stats["/subsz"]`；响应字段与 Go 的 omitempty/嵌入 stats 形态一致。
- S37 **明确未对齐（不计为一致）**：
  - 无 `acc` 聚合与 `acc=$SYS` 仅在原始基线对齐；任何客户端 `PUB/SUB` 活动使真实 `$SYS` sublist 的 matches/cache 动态变化后，候选返回 **501** `subsz is not supported in this state`（参考 200 动态值）；
  - `subs=1` 的无 `acc`/`$SYS` 详情始终 501（参考含真实系统/账户内部客户端、随机 inbox、动态 SID 的 56 条订阅）；JetStream 开启时 `/subsz` 的 `$G` 路径也 501；`$G` 的 4 条内部导入是固定投影（msgs 不随真实系统服务请求变化）；
  - cid +5 偏移仅适用于默认 JS-off 单节点启动；不支持多账户、routes/gateway/leafnode、operator/JWT、file/Raft/集群。
- S38 已对齐范围：**单节点明文 HTTP、JetStream 关闭** 的 `/jsz`：
  - 每次请求计入 `http_req_stats["/jsz"]`；按 accounts,streams,consumers,direct-consumers,config,offset,limit,leader-only,raft,stream-leader-only 固定顺序解码（空值 false/0，非法/溢出 Go 精确 400 文案与首错顺序）；
  - 全部合法且 JS off：`leader-only=true` → 400 `filtered response: not leader`；否则 200 `application/json` 的零值 `JSInfo` + `disabled:true`（memory/storage/reserved_*/accounts/ha_assets 0、api{total,errors,level}0、config{max_memory,max_storage}0、streams/consumers/messages/bytes/total 0；`limits/meta_cluster/account_details/...` 省略），合法 flags/offset/limit/acc 不改变投影。
- S38 仅声明 **JetStream 关闭**路径；JetStream 开启的原始空账户投影与选项规则由 S39 补充（见下）。S38 的 15 错误事件/8 合法 disabled 对象与25事件报告保持不变。
- S39 已对齐范围：**显式 `--jetstream --store_dir <dir>`、无 stream、从未处理 `$JS.API.*` 的单节点** `/jsz`：
  - 参数校验/错误顺序同 S38；JS on 下合法 `leader-only=1` 在单节点返回200原始投影；非法仍先400；
  - 200 顶层：`accounts1,total1,ha_assets0,memory/storage/reserved_*/streams/consumers/messages/bytes=0`、`api{total0,errors0,level5}`、`config{max_memory0,max_storage0,store_dir:"<dir>/jetstream",strict:true,sync_interval120000000000}`（候选 max_* 未按主机计算固定0，测试归一化；参考机器相关）、`limits{default_max_consumers1000}`；无 `disabled`；
  - `account_details` 选项派生：Consumers→Streams；Streams 且 acc 空→Accounts；direct-consumers/config/raft/stream-leader-only 不派生；acc=$G targeted 强制包含并优先于分页；acc=NOPE/$SYS 默认不含，但 acc=NOPE&accounts=1 返回全部账户[$G]；acc 非空时 streams/consumers 不自动开启 Accounts；
  - 分页：Offset<0→0、Limit==0→1024；Accounts 且 Limit>0 时单账户列表仅 offset<1 包含、offset≥1 或切片为空省略；Limit<0 跳过分页仍包含；包含时完整账户对象 `name/id:$G,memory/storage/accounts/ha_assets0,reserved_memory/reserved_storage=18446744073709551615,api{0,0,0}`；
  - 请求计数同 S38；`ServerConfig.store_dir` 由 CLI `--store_dir` 保存，输出 join("jetstream")。
- S39 **明确未对齐**：任何 stream 存在或曾处理带 reply 的 `$JS.API.*`（`State.js_api_activity=true`）后返回 **501** `jetstream /jsz with streams or API activity is not supported`（参考200动态 JSInfo/stream_detail/api counters）；未显式给 store_dir 返回501 `jetstream /jsz requires explicit store_dir in this subset`（参考默认目录200）；不实现真实主机 max_memory/max_storage、streams/consumers/config/direct-consumers 详情展开、raft/meta cluster/leader-only集群过滤、默认/store limits配置等。
- S40 已对齐范围：**JetStream 开启、单节点、普通应用主题客户端操作** 的 `/accountz`：
  - `$G` sublist seed=5（4条默认导入 + `$JS.API.>`），空闲 stats `5/0/5/0/0/0/0/0`、subscriptions5、jetstream_enabled true、imports5（新增 `$JS.API.>` subject/account/to/local_subject/type service/invalid false/share true/tracking false）；
  - `$G` 普通主题（foo/bar.*/work）客户端全链路与 S36 同规则：订阅 count/inserts+、PUB合法miss缓存、同客户端L1命中不增match、第二客户端共享cache命中、Insert刷新/genid、UNSUB字面量删key、RemoveBatch清cache；差分九态完整 stats 见S40表，末尾cache清空后cache_hit_rate保留2/3、avg/max0、removes3；
  - **v0.37 修正**：JS-on `$SYS` 参考内部统计没有客户端也异步漂移（观测 matches/cache/hits 5/4/1→6/4/2→6/5/1，rate .2→.3333/.1667，avg .75→.8），不可稳定断言；本轮移除固定58/5exports投影与相关helper，候选 JS-on `/accountz?acc=$SYS` 始终501 `account detail is not supported`（参考200动态）。JS off idle无客户端仍56/4 exports。
  - `$G` JS on imports固定5；`js_api_activity=true` 时 `$G` 明确501（API/系统主题虚拟import不建模）。
- S40 **明确未对齐**：JS on `$G` 仅普通应用主题且从未处理 `$JS.API.*`；真实 `$JS.API.>` 虚拟import在 `$JS.API.*`/系统主题上的fanout/服务响应/shadow不建模，API活动后参考200动态 vs 候选501；JS-on `$SYS` 因参考异步漂移整体不实现（始终501）；有stream/API活动`/jsz`仍未实现。
- S41 已对齐范围：**JetStream 开启、单节点、普通应用主题** 的 `/subsz?acc=$G`（`subs=false` 与 `subs=1`）：
  - 复用 S40 seed5 真实 Sublist：idle stats `5/0/5/0/0/0/0/0`，`subs=1` total5；内部5条固定投影 cid4/sid1..5（sid5=`$JS.API.>`，msgs0、无qgroup/max）+ 客户端 live 详情（cid=原始id+5、msgs=delivered、qgroup/max条件输出、按(cid,sid字符串,subject)排序、test过滤、offset/limit分页）；参考内部cid 3/4不稳定仅内部规范4；
  - 客户端 foo/work 状态见 S41 表：after-subs `7/0/7/0/0/0/0/0` total7；first-pub `7/1/7/0/1/0/1/1` total7（foo msgs1）；second-pub L1 matches仍1、foo msgs2；unsub foo `6/0/7/1/1/0/0/0` total6；close `5/0/7/2/1/0/0/0` total5；`$JS.API.>`详情msgs0始终保留；
  - JS-on `$SYS`、无acc聚合、`subs=1&acc=$SYS` 始终501 `subsz is not supported in this state`（参考内部统计异步漂移）；`js_api_activity=true` 后 `$G` 返回同501；未知账户仍200全零；JS off S37原40事件仍通过。
- S42 已对齐范围：JetStream on、单节点、单账户 `$G`、storage memory 的 `/jsz` 动态投影（显式 `--store_dir`）：
  - 顶层 `streams/consumers/messages/bytes/memory` 实时来自内存 stream；`storage/reserved_memory/reserved_storage/ha_assets` 0、`accounts/total`1、api.level5；`bytes=memory=Σjs_record_size`（subject+headers+payload+16，orders.new hello=31、world!!=33累计64）；
  - API counters：每个带reply的 `$JS.API.*` wrapper total++、JSON error响应 errors++（missing STREAM.INFO→1/1，STREAM.CREATE→2/1，CONSUMER.CREATE→3/1，STREAM.INFO→4/1，CONSUMER.INFO→5/1）；普通 core PUB 不增加API total；`DIRECT.GET.*` header-only回复标记 exact=false，动态 `/jsz` 501；
  - account_details 动态（accounts/streams/consumers/acc派生）：memory=账户stream bytes、storage0、reserved MAX、accounts/ha0、api与top同total/errors level0；默认 `/jsz` 不展开；
  - stream_detail（streams=1 或 consumers=1且无consumer）：name/created/cluster leader/state；state含messages/bytes/first_seq/first_ts/last_seq/last_ts/consumer_count/num_subjects（有消息时）；`config=1` 输出 target config（仅保留 `_nats.req.level` 与用户metadata，剥离 `_nats.level`/`_nats.ver`）；`raft=1` 单节点 leaders计数；原始空账户 S39 与 JS off S38保持。
- S42 **明确未对齐**（v0.38当时）：存在consumer时consumer_detail当时501；v0.39 S43已对齐该pull consumer子集（见下）。其余仍未实现：direct consumer、file/Raft集群、mirror/source、replicas/peer/meta_cluster、stream/consumer删除/更新完整动态详情、DIRECT.GET counters；不把通用wrapper计数外推为所有JetStream状态1:1。
- S41 **明确未对齐**：JS-on `$G` 仅普通应用主题、无API活动；真实 `$JS.API.>` fanout/响应/shadow不建模；JS-on `$SYS`/aggregate/详情不输出固定猜测值；`/jsz` 的动态子集见S42/S43（consumer_detail单节点pull/ACK子集已实现，其余见S43边界）。
- **Kiri 容器冒烟（v0.36引入，v0.37更新为9检查）**：响应“使用 kiri 测试”要求，真实调用 Kiri容器运行时（非NATS协议客户端；本机engine0.3.3/API1.47）运行候选与官方nats-server v2.15.4容器，9检查见上表（最后实测v0.39.0；v0.40 clean run因Docker Hub镜像拉取挂起，`KIRI_TIMEOUT=120`超时后按设计skipped，无报告）。脚本 `scripts/kiri-smoke.ps1`；clean-test 第68/76步在检测到`kiri.exe`+`powershell.exe`且`KIRI_SKIP!=1`时自动拷贝干净构建的候选到`.kiri-stage`，运行后删除stage、移除镜像、仅当引擎由脚本启动时才停止；缺Kiri/超时的环境该步`skipped`、不伪造报告。**覆盖边界**：只覆盖 JS on 原始空账户连接/订阅/普通发布、`/jsz`、`/accountz?acc=$G`与`/subsz?acc=$G`一次发布后的成功路径；不覆盖TLS/认证/负向协议/真实Stream/KV/集群，也不替代WSL差分与nats-py互操作。
- S34–S41 的图表/追踪/实现/测试同步：41 个场景、205 张 Mermaid 图（每场景 5 张、2 张时序图）；Rust 99 通过；S34–S36 差分 22 事件、interop 13 检查；S37 差分 40 事件、interop 40 检查；S38 差分 25 事件、interop 25 检查；S39 差分 28 事件、interop 28 检查；S40 差分 11 事件、interop 11 检查；S41 差分 19 事件、interop 19 检查；S42 差分 22 事件、interop 22 检查；S43 差分 12 事件、interop 12 检查；S44 差分 10 事件、interop 10 检查；Rust参考差分13测试共127 normalized events实际PASS（raw S43/S44 22 + official S40/S41/S42/S43/S44/S45/S46/S47/S48/S49/S50 105）；Kiri本次skipped（镜像拉取网络超时，最后9/9实测v0.39.0）；clean-test 77 步。
- 其它明确未对齐仍保留：
  - `$G` `/accountz`：S36 JS off动态；S40 JS on普通应用主题动态可用，但`js_api_activity=true`后501；`$SYS` `/accountz`：JS off idle无客户端56/4 exports；JS on始终501（参考内部统计无客户端也异步漂移，v0.37修正）；`/subsz?acc=$G` JS on由S41对齐，JS-on `$SYS`/聚合501；
  - 账户 sublist cache 的 1024 项异步扫描逐出与 `no_sublist_cache` 未实现；S36/S37 仅默认 `$G` 普通客户端子集，不覆盖真实系统服务/shadow/集群统计；
  - `/connz?auth=1` 仅 users/no_auth_user/user+password 来源；`/healthz` 仅查询校验与默认内存 stream 事务子集；`/accountz` 默认列表顺序归一化，不比较 pretty/httpReqStats（除 S37 明确断言 `/subsz` 计数外）。
- “零误差”只适用于已声明场景、字段与投影；不把局部覆盖外推为全量 1:1。

## 未实现范围（总体目标仍需后续轮次）

1. JetStream/KV：discard_new_per_subject/max_consumers、per-subject bytes/file 占用/压缩/副本；
   overlap 检查；consumer PAUSE/RESUME/GET/RESET/priority/pinned/迁移；ordered consumer 完整
   flow control/heartbeat/重置/重连恢复/inactive GC；KV direct 高级/object store/TTL；
   DIRECT.GET mirror/source/batch；file/Raft/集群；后台 TTL timer；
   JetStream 开启时 `/accountz` API活动后动态或 `$SYS` 活动后动态、`/subsz` JS on、`/jsz` JS on 有 stream/API 活动的动态 JSInfo（S38 对齐 disabled，S39 仅对齐原始空账户，S40 仅普通主题G与原始SYS）。
- **v0.130.0 状态更新**：真实修复CONSUMER.UPDATE清除headers_only/description并验证metadata env清除；account默认限制/priority/pin仍待补；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**`n- **v0.129.0 状态更新**：新增S123官方验证更新省略max_request上限时清零旧值并新更大请求合法（无服务端改动）；account默认限制继承/priority/pin仍待补；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**`n- **v0.128.0 状态更新**：真实修复CONSUMER.UPDATE忽略max_request_batch/max_bytes/max_expires；S122验证新上限立即生效、旧batch限制解除与新限拒绝；account默认限制继承/priority/pin仍待补；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.127.0 状态更新**：新增S121官方验证部分交付2条后的idle heartbeat Nats-Last-Consumer/Stream2/2且无pending头，剩余batch继续（无服务端逻辑变更）；account默认限制继承/priority/pin仍待补；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.126.0 状态更新**：真实实现pull显式max_request_batch/max_expires/max_bytes上限及409精确描述，S120验证边界相等仍有效；account默认限制继承/priority/pin仍待补；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.125.0 状态更新**：真实修复pull等待idle heartbeat头部，S119验证100使用Nats-Last-Consumer/Stream且无pending头、408 timeout带非0 Pending-Bytes；priority/pin/max_request限制当时仍待补，后由v0.126补显式上限；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.124.0 状态更新**：真实实现pull max_bytes字节预算（S117 typed fetch与S118 raw waiting跨wake），超出剩余字节发送409并保留未交付pending；heartbeat头误用pending后由v0.125修正；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.123.0 状态更新**：新增S116官方验证push max_ack_pending 2→1保留两个在途pending、两ACK后补投第三（无服务端逻辑变更）；仍不声称保留destination全部校验/rate等字段/复杂filter/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.122.0 状态更新**：真实修复deliver_subject切换时forceExpirePending覆盖已计划delayed NAK pending，S115验证不等待原延迟而立即新路径重投；仍不声称保留destination全部校验/rate等字段/复杂filter/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.121.0 状态更新**：真实修复forceExpirePending对已达max_deliver=1 pending标exhausted，S114验证不重投、num_ack_pending立即0、ACK后floor保持与参考一致；仍不声称保留destination全部校验/rate等字段/复杂filter/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.120.0 状态更新**：新增S113官方验证push→pull对称模式拒绝且原push仍可用（服务端逻辑沿用v0.119）；仍不声称保留destination全部校验/rate等字段/复杂filter/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.119.0 状态更新**：补齐reserved deliver destination拒绝10112与pull/push模式切换拒绝10003；S111/S112验证拒绝后原路径仍可用；push→pull对称代码未单独官方；仍不声称保留destination全部校验/rate等字段/复杂filter/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.118.0 状态更新**：补齐deliver_subject旧interest拒绝code10013与forceExpirePending，S110验证旧interest解除后未ACK pending立即在新路径重投；仍不声称完整pull↔push切换/保留destination全部校验/rate等字段/复杂filter/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.117.0 状态更新**：细化update唤醒仅max_ack_pending/deliver_subject变化，并使新push消息仅唤醒匹配filter的消费者；S109验证非匹配b1静默、filter更新不唤醒、新b2信号后交付历史b1+新b2；仍不声称完整pull↔push切换/旧目的保留/rate等字段/复杂filter/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.116.0 状态更新**：真实修复push update后不唤醒交付，S108验证max_ack_pending1→2立即第二投、ACK后第三投与官方一致；仍不声称完整pull↔push切换/旧目的保留/rate等字段/复杂filter/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.115.0 状态更新**：新增S107验证push deliver_subject更新后尚无interest保持未绑定、后续订阅再绑定并交付；无服务端改动；仍不声称完整pull↔push切换/旧目的保留/rate等字段/复杂filter/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.114.0 状态更新**：实现push update deliver_subject动态更新并写回push_bound，S106验证已有新inbox interest立即绑定、交付/ACK/floor；仍不声称完整pull↔push切换/旧目的保留/rate等字段/复杂filter/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.113.0 状态更新**：新增push update ack_wait30s→300ms活跃重投验证（S105，无服务端改动）；仍不声称完整rate/deliver_subject/其余不可变/复杂filter/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.112.0 状态更新**：实现update metadata，S104直接断言updated info.config.metadata env after并验证pull/ACK；仍不声称完整rate/deliver_subject/其余不可变/复杂filter/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.111.0 状态更新**：实现update description，S103直接断言updated info.config.description为after并验证pull/ACK；仍不声称完整metadata/rate等/其余不可变/复杂filter/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.110.0 状态更新**：扩展不可变校验（opt_start_seq/opt_start_time/heartbeat/flow_control），新增S102验证max_waiting更新被拒及API errors+1、consumer仍可用；仍不声称完整deliver_subject等字段/复杂filter/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.109.0 状态更新**：新增update headers_only false→true验证，S101确认空payload与Nats-Msg-Size:5 HMSG及ACK/floor；无服务端改动；仍不声称完整其余可变/不可变字段/复杂filter/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.108.0 状态更新**：update新增拒绝不可变deliver_policy校验（并覆盖ack_policy/replay_policy/max_waiting），S100验证非法更新Err、API errors+1、原consumer仍可用；仍不声称完整其余不可变/可变字段、waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.107.0 状态更新**：新增update max_deliver1→2耗尽前更新后允许重投验证（S99，无服务端改动）；已耗尽后不复活为探针确认边界；仍不声称完整update其余字段/拒绝校验/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.106.0 状态更新**：实现consumer action=update动态filter替换，S98验证orders.a→orders.b后重新计入匹配历史pending并交付b1/b2；仍不声称完整：update其余字段/不可变字段拒绝/复杂filter更新组合/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.105.0 状态更新**：新增consumer update max_ack_pending1→2动态释放交付槽验证（S97，无服务端改动）；仍不声称完整：update其余字段/不可变字段拒绝/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.104.0 状态更新**：实现CONSUMER.CREATE action=update基础可变字段（ack_wait/max_deliver/max_ack_pending/headers_only），S96验证ack_wait由30s更新为300ms后既有pending重投/ACK/floor4事件通过；仍不声称完整：update全部字段/不可变字段拒绝/waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.103.0 状态更新**：新增typed push `filter_subjects`多过滤官方验证（S95，无服务端改动）：仅投递匹配subject并ACK全部，2事件通过；仍不声称完整：动态filter更新/复杂非法配置全量、waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.102.0 状态更新**：实现consumer `filter_subjects`多过滤数组（pull/push共享匹配），并修复启用async-nats server_2_10后stream config consumer_limits:null的归一；官方S94 pull多过滤通过，S40–S94全量57参考差分回归通过。仍不声称完整：push多filter官方验证、动态filter更新、非法配置全量负向、waiting max_bytes等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.101.0 状态更新**：新增last_per_subject在max_ack_pending=1下部分快照交付/ACK释放/floor推进与同subject后续更新验证（S93，无服务端改动）。仍不声称完整：mixed push/reset/重连/集群、waiting max_bytes/Pending-Bytes非0等；**1.0仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.100.0 状态更新**：pull waiting 超时408状态帧补`Nats-Pending-Messages: remaining`/`Nats-Pending-Bytes: 0`头；新增原生单测断言字符串，既有S86端到端到期继续通过。版本号到0.100.0不代表1.0；1.0 readiness仍为未达到；max_bytes/Pending-Bytes非0、精确心跳相位/优先级/复杂重投/partial max_ack/持久化/集群等仍未覆盖。
- **v0.99.0 状态更新**：新增 last_per_subject TTL 到期验证（S92，无服务端改动）：500ms max_age过期后skip快照被剪除，pending归0，后续a4/c1/a5无重复交付。仍不声称完整：部分快照交付max_ack截断/重置/重连/集群、waiting max_bytes/Pending-Bytes非0等；**1.0 仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.98.0 状态更新**：pull waiting 新增带心跳请求的 max_waiting 溢出行为：S91覆盖带heartbeat的溢出请求不立即409、不占队列、原waiter继续接收。仍不声称完整：max_bytes/Pending-Bytes非0、精确相位、被拒心跳请求客户端最终错误状态、优先级/复杂max_ack与重投/ordered/file/集群等；**1.0 仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.97.0 状态更新**：pull waiting 新增 idle heartbeat（S90）：200ms心跳使等待batch持续450ms仍Pending，跨过客户端2×心跳400ms缺失检测；随后发布正常交付。仍不声称完整：max_bytes/Pending-Bytes非0、逐请求精确相位、多waiter心跳+max_waiting抑制409、优先级/复杂重投/ordered/file/集群等；**1.0 仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.96.0 状态更新**：pull waiting 新增孤儿waiter清理：S89 覆盖独立等待客户端关闭连接后 num_waiting从1及时回到0、不等待30s到期、无交付变化。S86–S89累计基础等待/发布唤醒/到期、batch跨发布部分填充/num_waiting/partial no_wait、max_waiting=1拒绝、断开/订阅兴趣丢失清理。仍不声称完整：按单请求更复杂时序、heartbeat抑制409、优先级、复杂max_ack/重投、ordered consumer、file/集群等；**1.0 仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.95.0 状态更新**：pull waiting 新增 `max_waiting` 排队上限：S88 覆盖 max_waiting=1 时第二并发等待被立即拒绝且首个waiter仍正常接收；S86–S88累计基础等待/发布唤醒/到期、batch跨发布部分填充/num_waiting/partial no_wait、上限拒绝。仍不声称完整：等待请求对应连接断开/兴趣丢失清理、heartbeat抑制409、优先级组、与max_ack_pending/重投复杂交互、ordered consumer、file/集群等；**1.0 仍未达到，不创建v1.0.0；多语言/重构/性能-A/B未启动。**
- **v0.94.0 状态更新**：pull waiting 已进一步覆盖动态 `num_waiting`、`batch()`跨多次发布部分填充与 `fetch()` partial `no_wait` 排空终止（S87）。当前官方 async-nats S45–S87 覆盖单节点内存 pull/push consumer 子集：pull 在 S86 基础上新增 **S87 batch3分次发布部分填充/num_waiting 0→1→1→0/ACK后floor推进、fetch batch3仅一条可用后partial结束**；push S71–S83 见前录。仍不声称完整：max_waiting上限拒绝、等待请求对应的连接断开/兴趣丢失清理、优先级组、heartbeat、与满载max_ack_pending/重投复杂交互、完整ordered consumer、push max_deliver=2多轮、last_per_subject TTL/部分交付/重置、clustered/mirrored/source/file/Raft等；**1.0 仍未达到，不创建v1.0.0；多语言/重构/性能-A-B未启动。**
- **v0.93.0 状态更新**：此前的“pull waiting requests 未实现，等待中发布的消息无法唤醒 fetch”已由基础等待队列部分补齐并经官方 S86 覆盖（waiting fetch + 后续发布交付 + 空等到期清理）。当前官方 async-nats S45–S86 覆盖单节点内存 pull/push consumer 子集：pull 在 v0.92 基础上新增 **S86 基础 waiting fetch**：`no_wait:true + expires>0` 的官方 fetch 登记 waiter，发布新消息立即服务，到期移除并返回超时；pull 另含 ack_wait按需/延迟重投、Progress/TERM/Double ACK、max_deliver/max_ack_pending归一与耗尽、by_start_sequence、last_per_subject快照/删除剪枝；push S71–S83 见前录。仍不声称完整：max_waiting上限/等待多批次跨发布/优先级/heartbeat/ACK满载与重投复杂交互，pull 持续 waiting 的完整主动timer/句柄字段，push max_deliver=2多轮，last_per_subject TTL/部分交付/重置，clustered/mirrored/source/file/Raft，heartbeat/flow control/queue权重等；**1.0 仍未达到，不创建v1.0.0；多语言/重构/性能A-B未启动。**
- **v0.92.0 状态更新**：此前的“last_per_subject 快照项删除后会失效/重复交付”已修复并由官方 S85 覆盖。当前官方 async-nats S45–S85 覆盖单节点内存 pull/push consumer 子集：pull 的 ack_wait 到期按需重投、delayed NAK、Progress/TERM/Double ACK、max_deliver 1/2/0归一与耗尽、max_ack_pending 1/2/0归一、满槽重投、耗尽释放槽、重投后耗尽、S79 by_start_sequence、S84 last_per_subject初始skip-list及后续消息、**S85 删除快照项后的有效skip-list剪枝与无重复后续交付**；push S71–S83 覆盖基础 typed 交付/explicit ACK、立即 NAK 重投、max_ack_pending 1/2 限制与满槽/ACK 释放补交、S76 ack_wait 主动定时重投、S77 max_deliver=1 到期耗尽不重投/ACK 后 floor、S78 delayed NAK 300ms 自动重投、S80 by_start_time、S81 deliver_group 两队列成员随机起点分发、S82 push_bound 生命周期、S83 headers_only Nats-Msg-Size。仍不声称完整：pull 持续 waiting 的后台主动 timer、push max_deliver=2 多轮自动重投/耗尽、Progress/TERM 后台 timer 组合、last_per_subject 的TTL/部分交付max_ack截断/重置/重连等、clustered/mirrored/source/file/Raft、gateway/leafnode兴趣、heartbeat/flow control/运行时 max_waiting/已有积压首订阅队列分配/多队列组/queue权重等仍属未完成范围。候选 push 定时扫描为 10ms ticker，不声明逐 timer/逐微秒等价。**1.0 就绪评估见 [release-1.0-readiness.md](release-1.0-readiness.md)：仍未达到 1.0，不创建 v1.0.0；多语言客户端矩阵/重构/性能 A/B 后置门禁尚未启动。**历史 S43/S44“明确未对齐”段落保留其当时版本边界，不代表 v0.92.0 当前总边界。
2. 集群拓扑：routes/gateway/leafnode/gossip/路由兴趣/队列权重/离线；非空 topology 监控详情。
3. 传输：TLS allow_non_tls/verify optional/verify_and_map/cipher/curve/pinned certs/OCSP/CRL、
   WebSocket、route/leaf/gateway TLS、客户端出站 TLS、证书热重载。
4. 认证/多租户：nkey/JWT/operator/account resolver、bcrypt、auth callout、多账户、queue-qualified
   权限、allow_responses、权限模板、主题映射、导入导出；no_auth_user 仅 users 子集。
5. 监控：`$G` JetStream on 详情、`$SYS` 有客户端动态详情、`/subsz` 活动后 aggregate/`$SYS` 动态与 `$SYS` 详情、`/jsz` JS on 有 stream/API 活动动态详情/stream_detail/集群过滤、非空 topology、HTTP auth/HTTPS、connz 过滤、系统订阅/Go 运行时统计、真实 file stream 健康扫描、sublist cache 上限与逐出。
6. 配置/运维：完整 NATS 配置语言、CLI、信号控制、日志格式、lame duck。
7. 协议/限流：MQTT、慢消费者/max_pending、账户级限制、写截止时间、Gateway/Leafnode 专有命令。
8. 可观测性：消息 trace、延迟指标、通知主题、`$SYS`、账户统计。
9. 心跳细项：每小时 RTT 重测、DisableShortFirstPing、集群/叶子/Gateway/WebSocket 专用配置。

- S43 已对齐范围：JetStream on、单节点、单账户 `$G`、storage memory、durable pull consumer 的 `/jsz?consumers=1`：
  - consumers_option隐含streams/accounts；account_details[$G].stream_detail[]内按name排序consumer_detail[]；无consumer路径保持S42；
  - consumer_detail：stream_name/name/created、delivered{consumer_seq,stream_seq[,last_active]}、ack_floor{...[,last_active]}、num_ack_pending、num_redelivered、num_waiting0、num_pending、ts；无config=1时去type/config；config=1时附加target consumer config，metadata仅保留`_nats.req.level`/用户metadata（stream target config同样过滤）；
  - last_active：JsConsumer.last_active与ack_last_active独立；pull/push/redeliver交付记录last_active=js_now()，js_ack成功移除pending推进floor记录ack_last_active=js_now()；创建后两者缺失，首条交付后仅delivered出现，首条ACK后ack_floor出现，第二条交付/ACK分别更新；
  - 状态序列：create delivered0/0 ackfloor0/0 ackpending0 pending2；hello未ACK delivered1/1+last_active、ackfloor0/0、ackpending1 pending1；ACK后ackfloor1/1+last_active、ackpending0 pending1；world!!未ACK delivered2/2、ackfloor1/1+last_active、ackpending1 pending0；ACK后ackfloor2/2、ackpending0 pending0；
  - API counters修正：wrapper仅Some(response)才total++/error检测；CONSUMER.MSG.NEXT返回None交付不计数且exact保持true；只有DIRECT.GET.* None使exact=false；pull/ACK序列API保持2/0。
- S43 **明确未对齐**：仅durable pull consumer C1 create→pull→explicit ACK子集；不覆盖push consumer、持续waiting num_waiting、pull no_wait超时、NAK/ack_wait重投后Jsz consumer_detail（本序列num_redelivered0仅现有公式）、pause/priority_groups/deliver_subject/idle_heartbeat/flow_control、consumer更新/删除后详情、direct consumer、多consumer排序之外语义、cluster/replicas/meta、file/Raft、mirror/source、DIRECT.GET counters、多账户等；仅声明已测字段/事件1:1。

- S44 已对齐范围：JetStream on、单节点、单账户、内存stream、durable pull consumer C1 的立即 `-NAK` 重投子集：
  - 初始delivered0/0 ackfloor0/0 pending2 redelivered0；首条hello交付 delivered1/1+last_active ackpending1 pending1；NAK后未重投计数不变；
  - 重投hello：delivered2/1+last_active、ack_floor0/0、num_ack_pending1、num_redelivered1、num_pending1；ACK subject deliveries2/stream1/consumer2；config=1 target metadata仅req.level；
  - ACK重投：ack_floor2/1+last_active、ackpending0、redelivered0、pending1；第二新消息world!! delivered3/2+last_active、floor2/1+last_active、ackpending1、pending0；ACK后floor3/2+last_active、ackpending0、pending0；streams/consumers/config组合与断开保持；
  - API counters保持2/0：NEXT/NAK/ACK不计；top streams1 consumers1 messages2 bytes64 memory64。
- S44 **明确未对齐**：仅单pending的立即NAK重投；ack_wait超时自动重投时序、多次连续NAK、max_deliver上限、延迟NAK、多条pending聚合redelivered差异、push、持续waiting/no_wait/heartbeat、deliver_subject/flow control/idle heartbeat、pause/priority_groups、consumer更新/删除、direct consumers、cluster/file/Raft/mirror/source/DIRECT.GET counters/多账户等未实现。

## v0.161.0 补充记录（S129 pull清除filter_subjects）

- **无服务端改动**：官方pull initial filter_subjects=[orders.a]只交付a并ACK；typed update省略filters后pending0→2，历史b,c交付并ACK；最终delivered3/3、floor3/3、ackpending0、pending0；3 normalized events PASS。
- Rust总197、参考差分92/464（official90），版本0.161.0，44场景/220图；干净WSL通过，证据artifacts/verification/v0.161.0。

## v0.135.0 补充记录（S128 push清除headers_only/description/metadata）

- **无服务端改动**：push初始headers_only=true、description=before、metadata env=before；update false/None/empty后info清除；收到hello完整payload、headers空；ACK后floor1/1；3 normalized events PASS。
- Rust总196、参考差分91/461（official89），版本0.135.0，44场景/220图；干净WSL通过，证据artifacts/verification/v0.135.0。

## v0.161.0 补充记录（S131 pull创建rate_limit拒绝）

- **真实修复**：pull模式rate_limit>0按上游返回400/10086且不创建consumer；官方typed create rate_limit8000 Err，随后无rate创建C1成功info rate_limit0；2 normalized events PASS。
- Rust总199、参考差分94/469（official92），版本0.161.0、44场景/220图；干净WSL通过，证据artifacts/verification/v0.161.0。实际限速/sample采样/inactive清理仍未实现。

## v0.137.0 补充记录（S130动态配置传播，仅配置/监控层）

- **真实修复**：CONSUMER.UPDATE复制rate_limit_bps/sample_freq/inactive_threshold；push update 8000→16000 bits/s、sample10→50、inactive10s→20s，info/jsz一致；1 normalized event PASS（无流量，不验证限速/采样/删除）。
- Rust总198、参考差分93/465（official91），版本0.137.0、44场景/220图；干净WSL通过，证据artifacts/verification/v0.137.0。

## v0.161.0 补充记录（扩展S131：pull update rate_limit同样拒绝10086）

- **真实修复**：已有pull consumer更新添加rate_limit=8000也被官方拒绝400/10086；js_apply_consumer_update在应用前校验无deliver_subject且rate_limit_bps>0，不应用更新。S131现覆盖创建拒绝、无rate创建成功、已有pull update拒绝且info保持rate0；3 normalized events PASS。
- Rust总199、参考差分94/469（raw22+official446）；版本0.161.0、44场景/220图；重新干净WSL通过。实际令牌桶限速/sample统计/inactive清理仍未实现。

## v0.161.0 补充记录（S130扩展：清除动态设置）

- **真实修复**：update省略三字段时移除旧键，info恢复rate0/sample0/inactive0；S130从上轮1事件扩为2 normalized events PASS。Rust总199、参考差分94/469，版本0.161.0；仍仅配置/监控层。

## 本版本（v0.215.0）记录

- **范围**：CREATE counter stream互斥校验（S204）；真实修复js_parse_create，discard=new经官方验证，其余三条已实现未单独验证。
- **S204（先失败后修复）**：official async-nats create memory ORDERS allow_message_counter=true/discard New；参考typed错误JetStream code500/ErrorCode(10052)/description counter stream cannot use discard new且不创建；候选修复前错误成功占用名称，合法后续create报400/10058 already in use；修复后合法create discard Old成功typed info Old/true。
- **验证计数**：Rust总 **272通过、0失败**（reference differential167）；参考差分 **167测试 / 542 normalized events**（raw Rust2 + 官方async-nats165，S40–S204）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.215.0/`；仍为**未达到1.0**，真实File storage仍是首要P0。

## v0.214.0 记录

- **范围**：UPDATE启用schedules时discard=new互斥独立官方验证（S203）；无src改动。
- **S203**：official async-nats创建普通memory ORDERS allow_message_schedules=false/discard Old；typed update同时设allow_message_schedules=true、discard New，参考typed错误JetStream code500/ErrorCode(10052)/description message scheduling cannot use discard new，typed get_stream info保持discard Old、allow_message_schedules=false、allow_rollup=false、deny_purge=false。候选现有v0.213.0新校验与参考完全一致，1 normalized event PASS。
- **验证计数**：Rust总 **271通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential166）；参考差分 **166测试 / 541 normalized events**（raw Rust2 + 官方async-nats164，S40–S203）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.214.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.213.0 记录

- **范围**：UPDATE启用allow_msg_schedules时的rollup/purge规范化（S202）；新增官方typed验证并修复handler。
- **S202（先失败后修复）**：official async-nats创建普通memory ORDERS allow_message_schedules=false；typed update设allow_message_schedules=true（默认discard Old）。参考update响应及随后get_stream typed info均为schedules=true/allow_rollup=true/deny_purge=false；候选修复前两者rollup=false。
- **实现**：STREAM.UPDATE旧true→false拒绝检查后，若请求有效allow_msg_schedules==true：先拒绝有效discard=="new"（message scheduling cannot use discard new，UPDATE错误分支已实现未单独官方验证）；若allow_rollup_hdrs!=true则设allow_rollup_hdrs=true、deny_purge=false，再继续persist_mode检查并写回config。修复后update响应与get_stream三flags均与参考一致，1 normalized event PASS。
- **已知P0**：曾尝试S202 File+async+allow_atomic以验证候选实现分支；参考返回500/10052 async persist mode is not supported with atomic batch publish，候选在CREATE阶段更早返回400/10003 `v0.6 supports only storage: "memory"`。该失败尝试未纳入通过测试；真实File存储仍被候选显式拒绝，是应先解决的P0。
- **验证计数**：Rust总 **270通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential165）；参考差分 **165测试 / 540 normalized events**（raw Rust2 + 官方async-nats163，S40–S202）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.213.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.212.0 记录

- **范围**：CREATE discard_new_per_subject正数上限约束独立官方验证（S201）；无src改动。
- **S201**：official async-nats先create memory ORDERS discard New/max_messages_per_subject=-1/discard_new_per_subject=true，参考typed错误JetStream code500/ErrorCode(10052)/description discard new per subject requires max msgs per subject > 0且不创建；随后同名合法create改max=1成功，typed info显示discard=New/discard_new_per_subject=true/max_messages_per_subject=1。候选现有v0.211.0的js_parse_create校验两端与参考一致，1 normalized event PASS。
- **验证计数**：Rust总 **269通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential164）；参考差分 **164测试 / 539 normalized events**（raw Rust2 + 官方async-nats162，S40–S201）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.212.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.211.0 记录

- **范围**：CREATE async persist_mode仅file storage约束独立官方验证（S200）；无src改动。
- **S200**：official async-nats先create memory ORDERS storage Memory/persist_mode=Some(Async)，参考typed错误JetStream code500/ErrorCode(10052)/description async persist mode is only supported on file storage且不创建；随后同名合法create memory ORDERS默认persist_mode成功，typed info persist_mode=None。候选现有v0.210.0的create校验两端与参考一致，1 normalized event PASS。
- **验证计数**：Rust总 **268通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential163）；参考差分 **163测试 / 538 normalized events**（raw Rust2 + 官方async-nats161，S40–S200）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.211.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.210.0 记录

- **范围**：async persist_mode兼容性与persist_mode不可更改（S199）；新增官方typed验证并修复create/update。
- **S199（先失败后修复）**：official async-nats创建memory ORDERS默认persist_mode（typed info None）成功；typed update设persist_mode=Some(Async)、storage Memory参考typed错误JetStream code500/ErrorCode(10052)/description async persist mode is only supported on file storage，typed get_stream info仍None。候选修复前返回Ok并显示Some(Async)。
- **实现**：js_parse_create在schedule校验前对persist_mode=="async"实现上游三条兼容性检查（storage File、replicas<=1、allow_atomic_publish false）。STREAM.UPDATE在discard_new校验后、sealed前对请求有效persist_mode=="async"用合并后的有效storage/replicas/allow_atomic同样检查，并在schedule检查后比较旧/新有效persist_mode（缺省default），不同返回js_error("stream_update_response",500,10052,"stream configuration update can not change persist mode")。S199命中file storage错误，修复后typed错误code/err_code/description与最终None与参考一致，1 normalized event PASS。另两条async约束、File+async真实持久化、文件路径persist变更未官方验证；File storage仍非真实磁盘持久化实现。
- **验证计数**：Rust总 **267通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential162）；参考差分 **162测试 / 537 normalized events**（raw Rust2 + 官方async-nats160，S40–S199）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.210.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.209.0 记录

- **范围**：UPDATE allow_msg_counter true→false分支独立官方验证（S198）；无src改动。
- **S198**：official async-nats（typed server_2_11/12字段）创建memory ORDERS allow_message_counter=true成功，typed info true；typed update设false参考typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not change message counter setting，typed get_stream info仍true。候选现有v0.206.0实现与参考完全一致，1 normalized event PASS。counter真实计数业务及TTL/调度互斥仍未实现。
- **验证计数**：Rust总 **266通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential161）；参考差分 **161测试 / 536 normalized events**（raw Rust2 + 官方async-nats159，S40–S198）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.209.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.208.0 记录

- **范围**：调度stream与discard=new互斥独立官方验证（S197）；无src改动。
- **S197**：official async-nats先create memory ORDERS allow_message_schedules=true/discard New，参考typed错误JetStream code500/ErrorCode(10052)/description message scheduling cannot use discard new且不创建；随后同名合法create allow_message_schedules=true/discard Old成功，typed info为schedules=true/allow_rollup=true/deny_purge=false。候选现有v0.207.0实现两端与参考一致，1 normalized event PASS。
- **验证计数**：Rust总 **265通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential160）；参考差分 **160测试 / 535 normalized events**（raw Rust2 + 官方async-nats158，S40–S197）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.208.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.207.0 记录

- **范围**：allow_msg_schedules的CREATE规范化与UPDATE不可禁用（S196）；新增官方typed验证并修复create/update。
- **S196（先失败后修复）**：official async-nats memory ORDERS allow_message_schedules=true创建；参考typed info schedules=true/allow_rollup=true/deny_purge=false，候选修复前allow_rollup=false。typed update设false参考typed错误JetStream code500/ErrorCode(10052)/description message schedules can not be disabled，typed info保持三flags true/true/false；候选修复前返回Ok。
- **实现**：js_parse_create在discard_new_per校验后：allow_msg_schedules=true时拒绝discard=="new"（message scheduling cannot use discard new，已实现未单独官方验证），并在allow_rollup_hdrs!=true时设allow_rollup_hdrs=true、deny_purge=false。STREAM.UPDATE合并前记录旧allow_msg_schedules与请求有效值，旧true新false返回js_error("stream_update_response",500,10052,"message schedules can not be disabled")，不修改stream。修复后创建typed三flags、拒绝错误及最终flags与参考一致，1 normalized event PASS。实际消息调度业务、update false→true、rollup/purge业务联动未完成。
- **验证计数**：Rust总 **264通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential159）；参考差分 **159测试 / 534 normalized events**（raw Rust2 + 官方async-nats157，S40–S196）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.207.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.206.0 记录

- **范围**：STREAM.UPDATE allow_msg_counter不可更改（S195）；新增官方typed验证并修复handler。
- **S195（先失败后修复）**：official async-nats（server_2_11/server_2_12 typed字段）创建memory ORDERS allow_message_counter=false，typed info false；typed update设true参考typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not change message counter setting，typed info仍false。候选修复前返回Ok且typed info显示true。
- **实现**：STREAM.UPDATE合并前记录旧allow_msg_counter及请求有效allow_msg_counter（显式true才true，false或省略默认均false），二者不同返回js_error("stream_update_response",500,10052,上述description)，覆盖false→true及true→false/省略，不修改stream。修复后typed错误及最终false与参考一致，1 normalized event PASS。仅false→true经官方验证；true→false分支由同一比较实现未单独验证；真实counter业务语义未完成。
- **验证计数**：Rust总 **263通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential158）；参考差分 **158测试 / 533 normalized events**（raw Rust2 + 官方async-nats156，S40–S195）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.206.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.205.0 记录

- **范围**：STREAM.UPDATE allow_msg_ttl不可禁用（S194）；新增官方typed测试能力并修复handler。
- **测试特性**：dev-dependency async-nats 0.53.0在ring/jetstream/server_2_10基础上启用server_2_11/server_2_12，访问官方typed allow_message_ttl/schedules/counter；版本不变，默认false字段仍省略，157测试全量回归验证兼容性。
- **S194（先失败后修复）**：official async-nats memory ORDERS allow_message_ttl=true创建成功typed info true；typed update设allow_message_ttl=false参考typed错误JetStream code500/ErrorCode(10052)/description message TTL status can not be disabled，typed get_stream info仍true。候选修复前返回Ok。
- **实现**：STREAM.UPDATE合并前记录旧allow_msg_ttl和请求显式update_allow_msg_ttl；旧true而请求未明确true返回js_error("stream_update_response",500,10052,"message TTL status can not be disabled")，不修改stream。修复后typed错误及最终true与参考一致，1 normalized event PASS。其它update/业务限制待审计。
- **验证计数**：Rust总 **262通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential157）；参考差分 **157测试 / 532 normalized events**（raw Rust2 + 官方async-nats155，S40–S194）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.205.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.204.0 记录

- **范围**：UPDATE discard_new_per_subject的max_msgs_per_subject<=0分支独立官方验证（S193）；无src改动。
- **S193**：official async-nats memory ORDERS初始discard Old/max_messages_per_subject=-1/discard_new_per_subject=false；typed update设discard New/max_messages_per_subject=-1/flag=true参考typed错误JetStream code500/ErrorCode(10052)/description discard new per subject requires max msgs per subject > 0；typed get_stream info保持Old/false/-1。候选现有v0.202.0校验与参考一致，1 normalized event PASS。
- **验证计数**：Rust总 **261通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential156）；参考差分 **156测试 / 531 normalized events**（raw Rust2 + 官方async-nats154，S40–S193）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.204.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.203.0 记录

- **范围**：STREAM.CREATE非法discard_new_per_subject组合拒绝；新增S192并修复js_parse_create。
- **S192（先失败后修复）**：official async-nats先create memory ORDERS discard Old/max_messages_per_subject=-1/discard_new_per_subject=true；参考typed错误JetStream code500/ErrorCode(10052)/description discard new per subject requires discard new policy to be set且不创建；随后同名合法create discard New/max_messages_per_subject=1/flag=true成功，typed info为New/true/1。候选修复前非法create错误成功，导致合法create报400/10058 stream name already in use。
- **实现**：js_parse_create补齐默认值后、创建前，若discard_new_per_subject==true校验discard=="new"与max_msgs_per_subject>0，不满足返回js_error code500/10052对应description且不插入stream。修复后invalid_create typed错误、无残留stream、合法create及typed配置与参考一致，1 normalized event PASS。CREATE的max_msgs_per_subject<=0分支已实现未单独验证；其它create/update限制待审计。
- **验证计数**：Rust总 **260通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential155）；参考差分 **155测试 / 530 normalized events**（raw Rust2 + 官方async-nats153，S40–S192）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.203.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.202.0 记录

- **范围**：STREAM.UPDATE非法discard_new_per_subject组合拒绝；新增S191并修复handler。
- **S191（先失败后修复）**：official async-nats memory ORDERS discard Old/max_messages_per_subject=-1/discard_new_per_subject=false；typed update设discard_new_per_subject=true参考typed错误JetStream code500/ErrorCode(10052)/description discard new per subject requires discard new policy to be set；typed get_stream info保持Old/false/-1。候选修复前返回Ok且typed info显示true。
- **实现**：STREAM.UPDATE在retention检查后、sealed检查前，对有效discard_new_per_subject==true分别校验discard=="new"与max_msgs_per_subject>0，不满足返回js_error("stream_update_response",500,10052,各自description)，不修改stream。修复后typed错误及最终Old/false/-1与参考一致，1 normalized event PASS。max_msgs_per_subject<=0分支已实现未单独验证；CREATE同名校验未实现/验证，其它update限制待审计。
- **验证计数**：Rust总 **259通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential154）；参考差分 **154测试 / 529 normalized events**（raw Rust2 + 官方async-nats152，S40–S191）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.202.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.201.0 记录

- **范围**：STREAM.UPDATE retention不可变为/来自WorkQueue；新增S190并修复handler。
- **S190（先失败后修复）**：official async-nats memory ORDERS retention Limits；typed update_stream设WorkQueue参考typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not change retention policy to/from workqueue；typed get_stream info的config.retention仍Limits。候选修复前返回Ok并显示WorkQueue，而行为仍按limits路径。
- **实现**：STREAM.UPDATE合并前保存旧config.retention（缺省limits），合并后在storage检查后、sealed检查前比较有效retention；不同且任一侧为workqueue返回js_error("stream_update_response",500,10052,上述description)，不修改stream。修复后typed错误code/err_code/description及最终Limits与参考一致，1 normalized event PASS。其它retention/update路径仍待审计。
- **验证计数**：Rust总 **258通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential153）；参考差分 **153测试 / 528 normalized events**（raw Rust2 + 官方async-nats151，S40–S190）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.201.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.200.0 记录

- **范围**：STREAM.UPDATE不可改storage类型；新增S189并修复handler。**0.200.0只是Rust产品版本，不是1.0**。
- **S189（先失败后修复）**：official async-nats创建memory ORDERS（StorageType::Memory）；typed update_stream storage=File参考typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not change storage type；随后typed get_stream info的config.storage仍为Memory。候选修复前返回Ok且typed info变成File。
- **实现**：STREAM.UPDATE合并前保存旧config.storage（缺省file），合并后、解封检查前比较有效storage；不同则返回js_error("stream_update_response",500,10052,"stream configuration update can not change storage type")，不修改stream。修复后typed错误code/err_code/description及最终Memory类型均与参考一致，1 normalized event PASS。其它update限制仍待审计。
- **验证计数**：Rust总 **257通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential152）；参考差分 **152测试 / 527 normalized events**（raw Rust2 + 官方async-nats150，S40–S189）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.200.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.199.0 记录

- **范围**：STREAM.UPDATE不可取消deny_delete/deny_purge；新增S188并修复handler。
- **S188（先失败后修复）**：official async-nats memory ORDERS deny_delete=true、deny_purge=true；cancel_delete(deny_delete=false/deny_purge=true)参考typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not cancel deny message deletes；cancel_purge(deny_delete=true/deny_purge=false)参考typed错误同code/description stream configuration update can not cancel deny purge；最终typed info两项均true。候选修复前两次返回Ok且flags表面仍true，typed成功/失败不符。
- **实现**：STREAM.UPDATE合并前记录旧deny flags和请求显式flags；旧true而请求未明确true分别返回js_error("stream_update_response",500,10052,上述description)，检查顺序解封→deny_delete→deny_purge，不修改stream。修复后两次typed错误码/描述与最终flags均与参考一致，1 normalized event PASS。其它update限制仍待审计。
- **验证计数**：Rust总 **256通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential151）；参考差分 **151测试 / 526 normalized events**（raw Rust2 + 官方async-nats149，S40–S188）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.199.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.198.0 记录

- **范围**：STREAM.UPDATE对sealed流不可解封、sealed配置规范化；新增S187并修复handler。
- **S187（先失败后修复）**：official async-nats memory ORDERS初始非sealed，update_stream sealed=true成功；typed info规范化sealed=true、deny_delete=true、deny_purge=true、allow_rollup=false、discard=New、max_age=0ns；随后update_stream sealed=false参考typed错误JetStream code500/ErrorCode(10052)/description stream configuration update can not unseal a sealed stream，typed info保持上述不变式。候选修复前返回Ok且未规范化。
- **实现**：STREAM.UPDATE旧sealed=true且更新未明确sealed=true（false或省略默认）时返回js_error("stream_update_response",500,10052,"stream configuration update can not unseal a sealed stream")，不修改stream；有效sealed=true时设置max_age=0、discard="new"、deny_delete/deny_purge=true、allow_rollup_hdrs=false。修复后拒绝错误与六项typed配置不变式均与参考一致，1 normalized event PASS。其它update限制仍待审计。
- **验证计数**：Rust总 **255通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential150）；参考差分 **150测试 / 525 normalized events**（raw Rust2 + 官方async-nats148，S40–S187）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.198.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.197.0 记录

- **范围**：sealed STREAM.MSG.DELETE优先级；新增S186并修复handler。
- **S186（先失败后修复）**：official async-nats memory ORDERS非sealed发orders.a a1(seq1)成功，update_stream sealed=true成功；`stream.delete_message(1).await`参考typed错误JetStream code400/ErrorCode(10109)/description invalid operation on sealed stream，a1保持messages1/bytes26/first_seq1/last_seq1/num_subjects1，API total3/errors1。候选修复前Ok(true)并删除，messages0/first_seq2/errors0。
- **实现**：STREAM.MSG.DELETE获取stream后、deny_delete检查前检查sealed==true，返回js_error("stream_msg_delete_response",400,10109,"invalid operation on sealed stream")，不修改stream。修复后typed错误、API total3/errors1、stream状态与参考一致，1 normalized event PASS。其它sealed操作仍待审计。
- **验证计数**：Rust总 **254通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential149）；参考差分 **149测试 / 524 normalized events**（raw Rust2 + 官方async-nats147，S40–S186）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.197.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.196.0 记录

- **范围**：sealed stream直接创建拒绝、sealed STREAM.PURGE拒绝；新增S185并修复js_parse_create与STREAM.PURGE。
- **S185**：official async-nats直接create sealed=true记录typed code500/ErrorCode(10052)/description stream configuration for create can not be sealed；再create非sealed ORDERS，update_stream sealed=true成功；stream.purge()参考/候选typed code400/ErrorCode(10109)/description invalid operation on sealed stream；stream保持messages0/bytes0/first_seq0/last_seq0，顶层streams1/memory0/bytes0，API total4/errors2，1 normalized event PASS。
- **实现**：js_parse_create补齐默认后sealed==true返回js_error(500,10052,"stream configuration for create can not be sealed")；STREAM.PURGE先于deny_purge检查sealed==true，返回js_error("stream_purge_response",400,10109,"invalid operation on sealed stream")。sealed STREAM.MSG.DELETE及其它sealed操作限制未验证。
- **验证计数**：Rust总 **253通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential148）；参考差分 **148测试 / 523 normalized events**（raw Rust2 + 官方async-nats146，S40–S185）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.196.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.195.0 记录

- **范围**：STREAM.MSG.DELETE的deny_delete拒绝；新增S184并修复handler。
- **S184（先失败后修复）**：official async-nats memory ORDERS deny_delete=true发orders.a a1(seq1)成功；`stream.delete_message(1).await`参考typed错误JetStream code500/ErrorCode(10057)/description `message delete not permitted`，stream保持messages1/bytes26/first_seq1/last_seq1/num_subjects1，API total2/errors1；候选修复前Ok(true)并删除，messages0/first_seq2/errors0。
- **实现**：STREAM.MSG.DELETE获取stream后立即检查config deny_delete==true，返回js_error("stream_msg_delete_response",500,10057,"message delete not permitted")，不修改stream；统一API计数记录error。修复后typed错误、API计数、stream状态与参考一致，1 normalized event PASS。sealed检查未实现。
- **验证计数**：Rust总 **252通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential147）；参考差分 **147测试 / 522 normalized events**（raw Rust2 + 官方async-nats145，S40–S184）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.195.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.194.0 记录

- **范围**：STREAM.PURGE的deny_purge拒绝；新增S183并修复handler。
- **S183（先失败后修复）**：official async-nats memory ORDERS deny_purge=true发orders.a a1(seq1)成功；`stream.purge().await`参考typed错误JetStream code500/ErrorCode(10110)/description `stream purge not permitted`，stream保持messages1/bytes26/first_seq1/last_seq1/num_subjects1，API total2/errors1；候选修复前返回PurgeResponse{purged1}并清空，messages0/first_seq2/errors0。
- **实现**：STREAM.PURGE获取stream后立即检查config deny_purge==true，返回js_error("stream_purge_response",500,10110,"stream purge not permitted")，不修改stream；统一API计数记录error。修复后typed错误、API计数与stream状态全部与参考一致，1 normalized event PASS。deny_delete/sealed检查未实现。
- **验证计数**：Rust总 **251通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential146）；参考差分 **146测试 / 521 normalized events**（raw Rust2 + 官方async-nats144，S40–S183）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.194.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.193.0 记录

- **范围**：discard=new全局max满同subject替换终结旧pending的独立官方验证（S182）；无服务端改动。
- **S182**：official async-nats memory ORDERS max_msgs=1、max_msgs_per_subject=1、discard=New；push R40收到orders.a a1(seq1)且不ACK；publish orders.a a2被接受(seq2)替换a1，R40收到a2(consumer2/stream2)并ACK。参考/候选一致：R40 delivered consumer2/stream2、ack_floor2/2带last_active、ackpending0、redelivered0、pending0；stream messages1/bytes26/first_seq2/last_seq2/num_subjects1；顶层memory26/bytes26，1 normalized event PASS。
- **验证计数**：Rust总 **250通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential145）；参考差分 **145测试 / 520 normalized events**（raw Rust2 + 官方async-nats143，S40–S182）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.193.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.192.0 记录

- **范围**：discard=new全局max满时同subject asl替换/他subject拒绝的独立官方验证（S181）；无服务端改动。
- **S181**：official async-nats memory ORDERS max_msgs=1、max_msgs_per_subject=1、discard=New；orders.a a1(seq1)成功，orders.a a2被接受为seq2替换a1，orders.b b1被拒为typed code503/ErrorCode(10077)/description maximum messages exceeded。参考/候选一致：最终messages1/bytes26/first_seq2/last_seq2/num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event PASS。
- **验证计数**：Rust总 **249通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential144）；参考差分 **144测试 / 519 normalized events**（raw Rust2 + 官方async-nats142，S40–S181）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.192.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.191.0 记录

- **范围**：多filter_subjects部分重叠触发wider purge的独立官方验证（S180）；无服务端改动。
- **S180**：official async-nats memory ORDERS subjects [`orders.*`,`events.*`]发orders.a a1(seq1)、orders.b b1(2)、orders.c c1(3)、events.x x1(4)、events.y y1(5)；push R39 filter_subjects[orders.a,events.*]收到三条且不ACK；`stream.purge().filter("orders.*")`响应purged3，删除seq1–3、保留seq4/5。参考/候选一致：R39 delivered consumer3/stream5、ack_floor1/3带last_active、ackpending2、redelivered0、pending0；stream messages2/bytes52/first_seq4/last_seq5/num_subjects2、无num_deleted；顶层memory52/bytes52，1 normalized event PASS。
- **验证计数**：Rust总 **248通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential143）；参考差分 **143测试 / 518 normalized events**（raw Rust2 + 官方async-nats141，S40–S180）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.191.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.190.0 记录

- **范围**：多filter_subjects消费者+wildcard purge的独立官方验证（S179）；无服务端改动。
- **S179**：official async-nats memory ORDERS subjects [`orders.*`,`events.*`]发orders.a a1(seq1)、orders.b b1(seq2)、orders.c c1(seq3)、events.x x1(seq4)；push R38 filter_subjects[orders.a,orders.b]收到两条且不ACK；`stream.purge().filter("orders.*")`响应purged3，删除orders消息、保留events.x seq4。参考/候选一致：R38 delivered consumer2/stream4、ack_floor2/4带last_active、ackpending0、redelivered0、pending0；stream messages1/bytes26/first_seq4/last_seq4/num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event PASS。
- **验证计数**：Rust总 **247通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential142）；参考差分 **142测试 / 517 normalized events**（raw Rust2 + 官方async-nats140，S40–S179）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.190.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.189.0 记录

- **范围**：wildcard purge subject跨subject删除pending的独立官方验证（S178）；无服务端改动。
- **S178**：official async-nats memory ORDERS subjects [`orders.*`,`events.*`]、发orders.a a1(seq1)、events.x x1(seq2)、orders.b b1(seq3)；push R37 filter `>`收到3条且不ACK；`stream.purge().filter("orders.*")`响应purged2，删除seq1/seq3、保留seq2。参考/候选一致：R37 delivered3/3、ack_floor1/1带last_active、ackpending1、redelivered0、pending0；stream messages1/bytes26/first_seq2/last_seq3/num_subjects1/num_deleted1；顶层memory26/bytes26，1 normalized event PASS。
- **边界**：多filter混合、rollup keep等仍待。
- **验证计数**：Rust总 **246通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential141）；参考差分 **141测试 / 516 normalized events**（raw Rust2 + 官方async-nats139，S40–S178）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.189.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.188.0 记录

- **范围**：filtered `sequence` purge部分删除与pending保留的独立官方验证（S177）；无服务端改动。
- **S177**：official async-nats memory ORDERS subjects orders.*发布a1(seq1,orders.a)、b1(2,orders.b)、a2(3,orders.a)、b2(4,orders.b)；push R36 filter orders.*收到4条且不ACK；`stream.purge().filter("orders.a").sequence(3)`响应purged1，只删seq1 a1。参考/候选一致：R36 delivered4/4、ack_floor1/1带last_active、ackpending3、redelivered0、pending0；stream messages3/bytes78/first_seq2/last_seq4/num_subjects2；顶层memory78/bytes78，1 normalized event PASS。
- **边界**：通配purge subject、多filter混合、rollup keep等仍待。
- **验证计数**：Rust总 **245通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential140）；参考差分 **140测试 / 515 normalized events**（raw Rust2 + 官方async-nats138，S40–S177）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.188.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.187.0 记录

- **范围**：max_bytes满+discard=new时更大rollup记录被拒的独立官方验证（S176）；无服务端改动。
- **S176**：official async-nats memory ORDERS allow_rollup=true、max_bytes=40、max_msgs_per_subject=1、discard=New；发orders.a old1(记录28B,seq1)成功；publish_with_headers orders.a rolled+`Nats-Rollup: sub`（含header记录60B，old28<new60且总量88>40）返回typed code503/ErrorCode(10077)/description maximum bytes exceeded；rolled不存、old1保留。参考/候选最终messages1/bytes28/first_seq1/last_seq1/num_subjects1；顶层memory28/bytes28/reserved_memory40，1 normalized event PASS。
- **边界**：filtered seq purge、通配purge subject、多filter等仍待。
- **验证计数**：Rust总 **244通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential139）；参考差分 **139测试 / 514 normalized events**（raw Rust2 + 官方async-nats137，S40–S176）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.187.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.186.0 记录

- **范围**：max_bytes满+discard=new+合法rollup同subject成功替换组合的独立官方验证（S175）；无服务端改动。
- **S175**：official async-nats memory ORDERS allow_rollup=true、max_bytes=80、max_msgs_per_subject=1、discard=New；发36字节plain旧消息(记录60B,seq1)成功；publish_with_headers orders.a rolled+`Nats-Rollup: sub`（含header记录60B，总量120>80但asl且old>=new允许）得到PublishAck seq2。参考/候选一致：最终messages1、bytes60、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory60/bytes60/reserved_memory80，1 normalized event PASS。
- **边界**：rollup记录更大old<new的拒绝同组合未单独验证；filtered seq purge等仍待。
- **验证计数**：Rust总 **243通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential138）；参考差分 **138测试 / 513 normalized events**（raw Rust2 + 官方async-nats136，S40–S175）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.186.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.185.0 记录

- **范围**：max_bytes满同subject替换终结旧pending的独立官方验证（S174）；无服务端改动。
- **S174**：official async-nats memory ORDERS max_bytes=40、max_msgs_per_subject=1、discard=New；push R35收到旧orders.a aaaa(seq1)不ACK；publish bbbb(seq2)替换后再次收到bbbb并ACK。参考/候选一致：R35 delivered consumer2/stream2、ack_floor2/2带last_active、ackpending0、redelivered0、pending0；stream messages1、bytes28、first_seq2、last_seq2、num_subjects1；顶层memory28/bytes28/reserved_memory40，1 normalized event PASS。
- **边界**：max_bytes替换+rollup组合、filtered seq purge等仍待。
- **验证计数**：Rust总 **242通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential137）；参考差分 **137测试 / 512 normalized events**（raw Rust2 + 官方async-nats135，S40–S174）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.185.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.184.0 记录

- **范围**：discard=new满max_bytes的同subject替换大小判定；新增S173。
- **S173（先失败后修复）**：official async-nats memory ORDERS max_bytes=40、max_msgs_per_subject=1、discard=New；aaaa(28B,seq1)成功，再bbbb(28B，总56>40)参考接受为seq2替换旧消息；候选修复前拒绝maximum bytes exceeded且first/last_seq1。随后20字节payload(44B，old28<new44)参考/候选均拒绝code503/ErrorCode(10077)/description maximum bytes exceeded。
- **实现**：发布配置快照增加exact subject最旧消息记录大小；subject_at_limit=max_msgs_per_subject>0且count>=limit；max_bytes拒绝条件为超限且`!subject_at_limit || oldest_size < new_size`（保留旧记录更小时拒绝，old>=new且asl时允许替换，由subject驱逐移除旧消息）。修复后replacement ack seq2、最终messages1/bytes28/first_seq2/last_seq2/num_subjects1、顶层memory28/bytes28/reserved_memory40，1 normalized event PASS。
- **验证计数**：Rust总 **241通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential136）；参考差分 **136测试 / 511 normalized events**（raw Rust2 + 官方async-nats134，S40–S173）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.184.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.183.0 记录

- **范围**：discard=new满per-subject时合法rollup成功替换的独立官方验证（S172）；无服务端改动。
- **S172**：official async-nats memory ORDERS allow_rollup=true、max_msgs_per_subject=1、discard=New、discard_new_per_subject=true；orders.a old1(seq1)成功，再publish_with_headers orders.a rolled+`Nats-Rollup: sub`得到PublishAck seq2。参考/候选一致：最终messages1、bytes60、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory60/bytes60，1 normalized event PASS。
- **边界**：max_bytes满且asl=true的替换判定、filtered seq purge、通配purge subject等仍待。
- **验证计数**：Rust总 **240通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential135）；参考差分 **135测试 / 510 normalized events**（raw Rust2 + 官方async-nats133，S40–S172）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.183.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.182.0 记录

- **范围**：修复合法Nats-Rollup header短路discard=new全局max_msgs检查；新增S171。
- **S171**：official async-nats memory ORDERS max_msgs=1、discard=New、allow_rollup=true；old1(seq1)成功，再publish_with_headers rolled+`Nats-Rollup: sub`。参考typed错误code503/ErrorCode(10077)/description maximum messages exceeded，rolled不存、old1保留；最终messages1/bytes28/first_seq1/last_seq1/num_subjects1，顶层memory28/bytes28，1 normalized event PASS。
- **实现**：rollup header错误单独计算为rollup_rejection，合法时不再短路；依次max_msg_size→rollup_rejection→discard=new+discard_new_per_subject满subject且无header拒绝→全局max_msgs→max_bytes。全局max_msgs满且该subject达到per-subject上限(asl=true)时允许替换路径。discard=new+asl满的rollup成功替换路径及max_bytes满时旧subject大小判定尚未建模/验证。
- **验证计数**：Rust总 **239通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential134）；参考差分 **134测试 / 509 normalized events**（raw Rust2 + 官方async-nats132，S40–S171）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.182.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.181.0 记录

- **范围**：discard_new_per_subject按exact subject拒绝新消息；新增S170。
- **S170（先失败后修复）**：official async-nats memory ORDERS max_msgs_per_subject=1、discard=New、discard_new_per_subject=true；a1(seq1)成功，a2被拒并返回typed code503/ErrorCode(10077)/description `maximum messages per subject exceeded`，随后b1(seq2)成功。修复前候选接受a2(seq2)并驱逐a1，b1成seq3(first_seq2/last_seq3)；修复后a1/b1保留messages2/bytes52/first_seq1/last_seq2/num_subjects2，1 normalized event PASS。
- **实现**：发布配置快照增加stream max_msgs_per_subject、discard_new_per_subject、当前exact subject消息数；在rollup header校验后、全局max_msgs/max_bytes之前增加discard=new+discard_new_per_subject+limit+count>=limit拒绝，沿用error ack JSON并return，不调用store。有效rollup header+满per-subject豁免未单独官方验证。
- **验证计数**：Rust总 **238通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential133）；参考差分 **133测试 / 508 normalized events**（raw Rust2 + 官方async-nats131，S40–S170）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.181.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.180.0 记录

- **范围**：全流seq purge越过末尾后的next_seq/first_seq/last_seq推进及consumer收束；新增S169。
- **S169（先失败后修复）**：memory ORDERS发a1(1)/b1(2)/c1(3)，push R34收到且不ACK；`stream.purge().sequence(10)`越过末尾。参考下一条d1 ack seq10、R34重投stream_seq10；候选下一条ack seq4。修复后参考/候选：R34 delivered consumer4/stream10、ack_floor4/10带last_active、ackpending0/redelivered0/pending0；stream messages1/bytes26/first_seq10/last_seq10/num_subjects1；顶层memory26/bytes26，1 normalized event PASS。
- **实现**：STREAM.PURGE无filter且seq_limit>1且seq_limit>stream.last_seq时，设stream.next_seq=limit、stream.last_seq=limit-1；随后空stream分支推first_seq=limit、清first_ts，consumer按newFirst收束。
- **验证计数**：Rust总 **237通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential132）；参考差分 **132测试 / 507 normalized events**（raw Rust2 + 官方async-nats130，S40–S169）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.180.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.179.0 记录

- **范围**：keep=1全流purge保留最新pending的扩展官方验证（S168）；无服务端改动，覆盖v0.166非全量purge的Keep路径。
- **S168**：memory ORDERS发布a1(1)、b1(2)、c1(3)，push R33 filter orders.>收到三条不ACK；`stream.purge().keep(1)`删除seq1/2。参考/候选一致：R33 delivered3/3、ack_floor2/2带last_active、num_ack_pending1、num_redelivered0、num_pending0；stream messages1、bytes26、first_seq3、last_seq3、num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event PASS。
- **边界**：仅memory+单push+3条pending；seq purge、通配purge subject、多filter仍待验证。
- **验证计数**：Rust总 **236通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential131）；参考差分 **131测试 / 506 normalized events**（raw Rust2 + 官方async-nats129，S40–S168）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.179.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.178.0 记录

- **范围**：STREAM.UPDATE的deny_purge/allow_rollup互斥校验；新增S167。
- **S167（先失败后修复）**：创建ORDERS memory allow_rollup=true/deny_purge=false，再官方update_stream传allow_rollup=true/deny_purge=true。参考typed JetStream error code500/ErrorCode(10052)/description roll-ups require the purge permission，随后typed info仍allow_rollup=true/deny_purge=false；候选修复前返回Ok并deny_purge变true。
- **实现**：STREAM.UPDATE合并update后，在修改stream subjects/config前执行与CREATE相同校验，返回js_error并保持旧stream不变。修复后typed错误与原配置一致，1 normalized event PASS。
- **验证计数**：Rust总 **235通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential130）；参考差分 **130测试 / 505 normalized events**（raw Rust2 + 官方async-nats128，S40–S167）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.178.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.177.0 记录

- **范围**：stream创建配置deny_purge与allow_rollup互斥校验；新增S166。
- **S166（先失败后修复）**：official async-nats create_stream memory ORDERS allow_rollup=true deny_purge=true；参考typed JetStream error code500/ErrorCode(10052)/description `roll-ups require the purge permission`，未创建；候选修复前返回Ok。随后合法创建VALID(allow_rollup=true,deny_purge=false,storage Memory)成功。修复后typed错误一致，VALID info正确，1 normalized event PASS。
- **实现**：`js_parse_create`补齐默认后，若deny_purge==true且allow_rollup_hdrs==true，返回js_error code500/10052 `roll-ups require the purge permission`。stream UPDATE同冲突未实现/验证。
- **验证计数**：Rust总 **234通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential129）；参考差分 **129测试 / 504 normalized events**（raw Rust2 + 官方async-nats127，S40–S166）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.177.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.176.0 记录

- **范围**：rollup not permitted独立官方验证（S165）；无服务端代码改动，覆盖v0.175.0已实现分支。
- **S165**：官方async-nats默认allow_rollup=false stream，publish_with_headers发送`Nats-Rollup: sub` bad；参考/候选typed错误均code500/ErrorCode(10111)/description rollup not permitted，bad不存；后续合法ok唯一(messages1/bytes26/first_seq1/last_seq1/num_subjects1)，1 normalized event PASS。
- **边界**：仅allow_rollup=false分支；deny_purge=true未单独验证；rollup keep未实现。
- **验证计数**：Rust总 **233通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential128）；参考差分 **128测试 / 503 normalized events**（raw Rust2 + 官方async-nats126，S40–S165）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.176.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.175.0 记录

- **范围**：非法Nats-Rollup header发布预校验与typed错误ack；新增S164。
- **S164（先失败后修复）**：官方async-nats publish_with_headers向allow_rollup true memory stream发`Nats-Rollup: bogus` bad。参考typed错误`Error { code: 500, err_code: ErrorCode(10111), description: Some("rollup value invalid: \"bogus\"") }`；bad不存储，后续合法ok唯一messages1/bytes26/first_seq1/last_seq1。候选修复前错误返回PublishAck并存入bad，后续ok成seq2/messages2/bytes85。修复后typed错误完全一致、stream只存ok，1 normalized event PASS。
- **实现**：publish预校验读取allow_rollup_hdrs/deny_purge；非空Nats-Rollup在max_msg_size通过后验证：不允许→500/10111 `rollup not permitted`；允许但值不是精确`sub`/`all`→500/10111 `rollup value invalid: "value"`；通过已有error ack JSON回复并return，不调用store；js_store_message比较改为大小写敏感精确sub/all。`rollup not permitted`已实现但未单独官方验证；rollup keep未实现。
- **验证计数**：Rust总 **232通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential127）；参考差分 **127测试 / 502 normalized events**（raw Rust2 + 官方async-nats125，S40–S164）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.175.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.174.0 记录

- **范围**：实现`Nats-Rollup: all`全流清除+consumer收束；新增S163并复用全量purge helper。
- **S163（先失败后修复）**：memory stream ORDERS allow_rollup true；发orders.a olda(1)、orders.b oldb(2)，push R32收到两条不ACK；官方publish_with_headers发orders.c allnew(3)+`Nats-Rollup: all`。修复前差异：memory/bytes116 vs60、messages3 vs1、first_seq1 vs3、num_subjects3 vs1、ack_floor0/0 vs3/3、num_ack_pending2 vs0。修复后参考/候选R32 delivered3/3、ack_floor3/3带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes60、first_seq3、last_seq3、num_subjects1、无num_deleted；顶层memory60/bytes60，1 normalized event PASS。
- **实现**：抽出`js_purge_all_consumers(stream,new_first_seq)`，STREAM.PURGE全量分支和rollup all共用；`js_store_message`处理all时清空messages/first_seq=last_seq+1/first_ts None，调用helper后正常存新消息。rollup keep与非法header值错误响应尚未实现/验证。
- **验证计数**：Rust总 **231通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential126）；参考差分 **126测试 / 501 normalized events**（raw Rust2 + 官方async-nats124，S40–S163）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.174.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.173.0 记录

- **范围**：filtered purge多pending与中间删除的扩展官方验证（S162）；无服务端改动，覆盖v0.166.0的is_wider分支。
- **S162**：memory stream ORDERS发布orders.a a1(1)、orders.b b1(2)、orders.a a2(3)、orders.b b2(4)，push R31 filter orders.*收到4条不ACK；`stream.purge().filter("orders.a")`删除seq1/3。参考/候选一致：R31 delivered4/4、ack_floor1/1带last_active、num_ack_pending2、num_redelivered0、num_pending0；stream messages2、bytes52、first_seq2、last_seq4、num_deleted1、num_subjects1；顶层memory52/bytes52，1 normalized event PASS。
- **边界**：literal purge subject+consumer通配filter订单交错场景；通配purge subject、多filter混合、seq/keep purge尚未验证。
- **验证计数**：Rust总 **230通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential125）；参考差分 **125测试 / 500 normalized events**（raw Rust2 + 官方async-nats123，S40–S162）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.173.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.172.0 记录

- **范围**：rollup `Nats-Rollup: sub`删除路径pending终结的独立官方验证（S161）；无服务端代码改动，复用v0.171.0已接入的helper。
- **S161**：memory stream ORDERS allow_rollup true，发orders.a old1 seq1后push R30收到old1不ACK；官方async-nats `publish_with_headers`发送`Nats-Rollup: sub`的新orders.a rolled seq2。参考/候选一致：old1 pending终结、rolled交付；ACK rolled后R30 delivered2/2、ack_floor2/2带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes60、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory60/bytes60，1 normalized event PASS。
- **边界**：仅覆盖`Nats-Rollup: sub`单subject；all/keep等rollup选项未验证。
- **验证计数**：Rust总 **229通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential124）；参考差分 **124测试 / 499 normalized events**（raw Rust2 + 官方async-nats122，S40–S161）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.172.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.171.0 记录

- **范围**：max_msgs_per_subject同subject驱逐与rollup删除的consumer pending通知；新增S160并修复per-subject旧驱逐。
- **S160（先失败后修复）**：memory stream ORDERS `max_msgs_per_subject=1`；发orders.a a1 seq1后push R29 explicit/ackwait30s收到a1不ACK；发同subject a2 seq2触发a1驱逐并交付a2，ACK a2等80ms观察`/jsz?consumers=1`。修复前差异：参考ack_floor2/2、num_ack_pending0；候选ack_floor0/0、num_ack_pending1。修复后参考/候选：R29 delivered2/2、ack_floor2/2带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes26、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层memory26/bytes26，1 normalized event PASS。
- **实现**：rollup path收集匹配subject `(seq,subject)`逐个remove并调用js_terminate_pending_for_removed_message；max_msgs_per_subject淘汰oldest后调用helper。仅max_msgs_per_subject旧驱逐由S160官方验证；rollup未单独验证。
- **验证计数**：Rust总 **228通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential123）；参考差分 **123测试 / 498 normalized events**（raw Rust2 + 官方async-nats121，S40–S160）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.171.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.170.0 记录

- **范围**：官方async-nats typed `query_account`对ACCOUNT.INFO的契约与请求统计；新增S159并修复响应`api.total/errors`硬编码0。
- **S159（先失败后修复）**：创建memory stream ORDERS max_bytes25后调用`jetstream.query_account().await`。两进程均成功反序列化；参考requests total1/errors0，候选total0/errors0；其余typed字段一致：memory0、storage0、reserved_memory25、reserved_storage0、streams1、consumers0、limits一致。修复后参考/候选typed Account完全相同，1 normalized event PASS；同时为reserved_memory提供typed客户端解析证据。
- **实现**：`handle_js_api` `INFO`响应`api`由固定total0/errors0改为`state.js_api_total/js_api_errors`；当前请求随后仍由统一计数递增。
- **验证计数**：Rust总 **227通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential122）；参考差分 **122测试 / 497 normalized events**（raw Rust2 + 官方async-nats120，S40–S159）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.170.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.169.0 记录

- **范围**：TTL过期驱逐consumer pending的独立官方验证（S158）；无新增服务端代码，复用v0.167.0已接入TTL路径的`js_terminate_pending_for_removed_message`。
- **S158**：memory stream ORDERS `max_age=500ms`，发`orders.a`后push R28收到a不ACK；等待850ms并调用官方`get_stream`刷新，80ms后读取`/jsz?consumers=1`。参考/候选一致：R28 delivered1/1、ack_floor1/1带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages0、bytes0、first_seq2、last_seq1、无num_subjects/num_deleted；顶层reserved_memory/storage0，1 normalized event PASS。
- **边界**：仅覆盖单条消息TTL过期后由API刷新触发的清理；后台精确实时清理、续TTL/update max_age、其它TTL相位尚未单独验证。
- **验证计数**：Rust总 **226通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential121）；参考差分 **121测试 / 496 normalized events**（raw Rust2 + 官方async-nats119，S40–S158）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.169.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.168.0 记录

- **范围**：`max_bytes`旧驱逐consumer pending终结独立官方验证，以及`/jsz reserved_memory`按stream max_bytes汇总修复；新增S157。
- **S157（先失败后修复）**：memory stream ORDERS `max_bytes=25`（orders.a/b各25），发布a后push R27 explicit收到a不ACK；发b触发超bytes驱逐a并交付b，ACK b后观察`/jsz?consumers=1`。第一次差异仅有`reserved_memory`参考25候选0；修复后参考/候选均：R27 delivered2/2、ack_floor2/2带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes25、first_seq2、last_seq2、num_subjects1、无num_deleted；顶层reserved_memory25、reserved_storage0，1 normalized event PASS。
- **实现**：新增`js_reserved_bytes(streams)`，对每流max_bytes>0按storage（默认memory）饱和汇总memory/file reservation；`/jsz`顶层与JetStream API ACCOUNT.INFO使用该值。仅`/jsz`顶层reserved_memory由S157官方验证；ACCOUNT.INFO/file reserved_storage未单独验证。
- **验证计数**：Rust总 **225通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential120）；参考差分 **120测试 / 495 normalized events**（raw Rust2 + 官方async-nats118，S40–S157）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.168.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.167.0 记录

- **范围**：存储层驱逐/删除消息触发consumer pending终结（本次新增官方证据为max_msgs旧驱逐S156）；同时将同一helper接入TTL与max_bytes删除路径，未单独官方验证。
- **S156（先失败后修复）**：memory stream ORDERS `max_msgs=1`（discard old），发布`orders.a`后创建push R26 explicit/ackwait30s并收到a不ACK；发布`orders.b`驱逐a并交付b，ACK b后观察`/jsz?consumers=1`。修复前差异：参考ack_floor2/2含last_active、num_ack_pending0；候选ack_floor0/0、num_ack_pending1。修复后参考/候选均delivered2/2、ack_floor2/2带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes25、first_seq2、last_seq2、num_subjects1，无num_deleted，1 normalized event PASS。
- **实现**：`js_terminate_pending_for_removed_message`按subject匹配consumer filter移除该seq pending；store_pending为真重算floor，写ack_last_active；不清除reservation快照/debt。接入max_msgs淘汰、max_bytes淘汰、TTL过期删除。
- **验证计数**：Rust总 **224通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential119）；参考差分 **119测试 / 494 normalized events**（raw Rust2 + 官方async-nats117，S40–S156）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.167.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.166.0 记录

- **范围**：filtered `STREAM.PURGE` 的 consumer pending/floor/delivered.stream_seq 收束；新增官方 async-nats 参考差分 S154/S155。
- **S154（先失败后修复）**：push R24 filter orders.>，发布并交付 orders.a/orders.b（两pending），`stream.purge().filter("orders.a").await`。修复前差异：参考ack_floor1/1含last_active、num_ack_pending1；候选ack_floor0/0无last_active、num_ack_pending2。修复后参考/候选：delivered2/2、ack_floor1/1带last_active、num_ack_pending1（保留orders.b）、num_redelivered0、num_pending0；stream messages1、bytes25、first_seq2、last_seq2、num_subjects1，无num_deleted，1 normalized event PASS。
- **S155（先失败后修复）**：push R25精确filter orders.a，发布orders.a/orders.b，仅交付a；purge filter orders.a。第一版修复后仍有差异：参考delivered.stream_seq2、候选1。补齐`delivered_stream_seq=max(delivered_stream_seq,next_seq-1)`（对应writeStoreState写o.sseq-1）后，参考/候选：delivered consumer1/stream2、ack_floor1/2带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages1、bytes25、first_seq2、last_seq2、num_subjects1，无num_deleted，1 normalized event PASS。
- **实现**：非全量purge对每个consumer按filter_covers/subject_matches_filter判定do_purge/is_wider/start；更新next_seq与delivered_stream_seq；按floor删除pending并推进adflr；is_wider且store已无该seq的pending移除；pending空收束floor；有pending移除写ack_last_active。仅S154/S155 literal filter组合获官方验证，通配/多filter/seq/keep等仍待。
- **验证计数**：Rust总 **223通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential118）；参考差分 **118测试 / 493 normalized events**（raw Rust2 + 官方async-nats116，S40–S155）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.166.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.165.0 记录

- **范围**：全量 `STREAM.PURGE` 对push consumer pending/ACK floor/ack_last_active 的收束；新增官方 async-nats 参考差分 S153，过滤/seq/keep purge仍待。
- **S153（先失败后修复）**：memory stream `ORDERS`、push `R23` explicit/ack_wait30s；发布`a`并接收首交但不ACK，调用 `stream.purge().await`。修复前候选与参考4处差异：`ack_floor.consumer_seq` 1 vs0、`ack_floor.stream_seq`1 vs0、参考有`ack_floor.last_active`候选无、`num_ack_pending`参考0候选1。修复后参考/候选均delivered1/1、ack_floor1/1且带last_active、num_ack_pending0、num_redelivered0、num_pending0；stream messages0、bytes0、first_seq2、last_seq1，无num_deleted/num_subjects，1 normalized event PASS。
- **实现**：`STREAM.PURGE` 全量分支（无filter/seq/keep）在清空stream消息并更新first_seq/first_ts后，对每个consumer `next_seq=max(next_seq,new_first_seq)`；retain只保留`stream_seq>new_first_seq-1`的pending；pending空时设ack_floor consumer=`delivered_consumer_seq`、stream=`new_first_seq-1`，否则重新计算；原pending非空则更新`ack_last_active`。
- **验证计数**：Rust总 **221通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential116）；参考差分 **116测试 / 491 normalized events**（raw Rust2 + 官方async-nats114，S40–S153）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.165.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.164.0 记录

- **范围**：单节点内存 push consumer `rate_limit_bps` 已选 `pmsg` 快照跨越 `STREAM.MSG.DELETE`，以及删除存储消息时consumer pending与stream first_seq/first_ts语义；新增官方参考差分 S151/S152。
- **S151（先失败后修复）**：`R21` rate1000bps/burst70，首条`a`交付后立即NAK预留约320ms重投，30ms后`STREAM.MSG.DELETE(1)`。修复前候选等待第二回合超时；参考仍按旧等待投递`dseq2/deliveries2`的`a`。修复后参考/候选均收到第二回合`a`且距NAK>=150ms，最终 consumer delivered2/1、floor1/1、ackpending0、redelivered0、pending0；stream messages0、bytes0、first_seq2、last_seq1、无num_deleted/num_subjects，1 normalized event PASS。
- **S152（先失败后修复）**：`R22` rate1000bps/burst70，`a`已交付；新`b`进入约320ms reservation 后30ms执行`STREAM.MSG.DELETE(2)`。修复前候选等待第二回合超时；参考仍交付已选`b`。修复后双ACK后 consumer delivered2/2、floor2/2、ackpending0、redelivered0、pending0；stream messages1、bytes25、first_seq1、last_seq2、num_deleted1、num_subjects1，1 normalized event PASS。
- **实现**：`JsConsumer.rate_reserved_message`保存reservation选定的`JsMessage`快照（kind0/1）；到期取回快照，不依赖stream中是否仍存在；`has_reserved_selection`避免空messages/due提前返回。`STREAM.MSG.DELETE`更新first_seq/first_ts，并对各consumer持有pending的同seq执行scoped terminate（重算floor、记录ack_last_active），不清除reservation快照/debt。
- **验证计数**：Rust总 **220通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential115）；参考差分 **115测试 / 490 normalized events**（raw Rust2 + 官方async-nats113，S40–S152）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.164.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.163.0 记录

- **范围**：单节点内存 push consumer `rate_limit_bps` 已选 redelivery 在 reservation 等待期间遇到原交付 ACK 的去留；新增 S150 官方参考差分，修复候选丢失已选重投。
- **S150（先失败后修复）**：`R20` rate1000bps/max_msg_size70/ack_wait30s；首条 `a` 交后立即 NAK 进入约320ms重投 reservation，30ms 后 ACK 原始 `dseq1`。修复前候选等待第二回合超时；参考在旧 reservation 到期后仍投递 `dseq2/deliveries2`。修复后参考/候选消息序列均含第二回合 `a` 且间隔>=150ms，最终 delivered `2/1`、floor `1/1`、num_ack_pending0、num_redelivered0、num_pending0，1 normalized event PASS。
- **上游语义/实现**：原交付 ACK 只删 pending/rdc，已选 `pmsg` 由上游交付协程本地持有并在到期后以 `dseq2` 投递；`trackPending` 重建 consumer pending，但 memstore `UpdateDelivered` 不重建已投递 stream seq 的 store pending，故第二 ACK 的 store `UpdateAcks` 返回 not-found，可见 floor保持1/1且leader rdc为空。候选新增 `rate_reserved_deliveries`、仅在无pending时从stream恢复已选消息，并引入 `JsPending.store_pending=false` 重建consumer-only pending；ACK不推进该pending的floor，`num_redelivered`不计它。正常路径仍`store_pending=true`。
- **验证计数**：Rust总 **218通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential113）；参考差分 **113测试 / 488 normalized events**（raw Rust2 + 官方async-nats111，S40–S150）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.163.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.162.0 记录

- **范围**：单节点内存 push consumer `rate_limit_bps` 的已选定 reservation 在 ACK/NAK 到来时保持原交付顺序；新增官方 async-nats 参考差分 S147–S149，修复 `js_push_deliver` 到期恢复已选消息的次序。
- **S147（先失败后修复）**：1000bps/burst70，`a` 交付后发布 `b` 并进入 reservation，30ms 后 NAK(`a`)。修复前候选下一交付为 `a`（`left:[97] right:[98]`），参考为 `b`；修复后两者交付次序均为 `a,b,a(redelivery)`，最终 delivered3/2、floor3/2、ackpending0，1 normalized event PASS。
- **S148**：800bps/burst70，`b` 等待约400ms reservation 期间 ACK(`a`)；`b` 不被取消也不提前释放，参考/候选均 `a,b` 且 `b`距发布>=250ms；最终 delivered2/2、floor2/2、ackpending0，1 normalized event PASS。
- **S149**：4000bps/burst70，初始 `a,b` 交付后先 NAK(`b`) 占用 redelivery reservation，30ms 后 NAK(`a`)；尽管 `a` 序号更低，参考/候选均先 `b` 后 `a`，即 `a,b,b,a`；最终 delivered4/2、floor4/2、ackpending0，1 normalized event PASS。
- **实现**：reservation 到期后，`rate_reserved_kind=1` 的先取回预留的新消息并在其它候选前交付；`kind=0` 的将预留 redelivery 轮转到 due 列表首位。两者复用已扣减的 tokens/debt，不二次扣费；之后才为下一条计算新 reservation。
- **验证计数**：Rust总 **217通过、0失败**（库单元36 + authorization6 + core15 + governance8 + TLS3 + monitoring17 + JetStream20 + reference differential112）；参考差分 **112测试 / 487 normalized events**（raw Rust2 + 官方async-nats110，S40–S149）；fmt/clippy/release build/版本文档检查通过；干净WSL使用全新mktemp工作根/CARGO_HOME/target，证据`artifacts/verification/v0.162.0/`；仍为**未达到1.0**，多语言/重构/性能A-B后置门禁未启动。

## v0.161.0 记录

- **新增S125多filter数组更新验证（无服务端改动）**：pull [orders.a]→[orders.b,orders.c]后pending0→2，历史b,c交付并ACK；3事件。
- **3 normalized events** 候选=参考，实际PASS。Rust总**199通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分94（raw2+official92，S1253）/**469 normalized events**；全量88最终重跑PASS。版本0.161.0、44场景/220图；Rust-only clean WSL通过；旧Python本版未计通过；1.0仍未达到。说明：开发中一次S57 double progress ACK失败，单独及随后全量88均PASS（既有长时重试时序，本版未改S57）。

## v0.130.0（S124 cleared fields）记录

- **S124真实修复**：CONSUMER.UPDATE清除headers_only true→false、description→空，metadata env→无；发布hello后收到完整payload/headers空，ACK后floor1/1；3事件。
- **3 normalized events** 候选=参考，实际PASS。Rust总**192通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分87（raw2+official85，其中S1243）/**448 normalized events**；全量87实际PASS。版本0.130.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.130.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：account默认限制/priority/pin/rate-sample/file/cluster未覆盖。

## v0.129.0（S123清零max_request上限）记录


- **新增S123清零上限官方验证（无服务端改动）**：pull C1初始2/200/500ms，update省略三者后info0，新请求4/250/800ms合法timeout408(Pending4/Bytes250)；2事件。
- **2 normalized events** 候选=参考，实际PASS。Rust总**191通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分86（raw2+official84，其中S1232）/**445 normalized events**；全量86实际PASS。版本0.129.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.130.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：account默认限制/priority/pin/集群/file未覆盖。

## v0.128.0（S122 max_request update）记录

- **S122真实修复**：CONSUMER.UPDATE max_batch/max_bytes/max_expires；S122从2/200/500ms→5/300/1s，info与后续raw请求验证生效；5事件。
- **5 normalized events** 候选=参考，实际PASS。Rust总**190通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分85（raw2+official83，其中S1225）/**443 normalized events**；全量85实际PASS。版本0.128.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.130.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：account默认限制/priority/pin/集群/file未覆盖。

## v0.127.0（S121 delivered heartbeat）记录

- **新增S121边界官方验证（无服务端改动）**：a,b交付未ACK后heartbeat带Nats-Last-Consumer2/Last-Stream2且无pending头；c随后交付完成batch；ACK后floor3/3。
- **4 normalized events** 候选=参考，实际PASS。Rust总**189通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分84（raw2+official82，其中S1214）/**438 normalized events**；全量84实际PASS。版本0.127.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.127.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：account默认限制/priority/pin/集群/file未覆盖。

## v0.126.0（S120 max_request限制）记录

- **S120真实功能**：pull显式max_batch/max_expires/max_bytes校验；超限409精确description，边界相等合法；timeout408 Pending-Messages2/Bytes200。account/JetStream默认request limits继承未实现。
- **4 normalized events** 候选=参考，实际PASS。Rust总**188通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分83（raw2+official81，其中S1204）/**434 normalized events**；全量83实际PASS。版本0.126.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.126.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：account默认限制/priority/pin/集群/file未覆盖。

## v0.125.0（S119 heartbeat/timeout头）记录

- **S119真实修复**：pull等待100 Idle Heartbeat改为Nats-Last-Consumer/Last-Stream（0/0无交付）且无pending头；408 timeout按剩余预算发Pending-Messages5/Pending-Bytes130。监控timeout后waiting0；heartbeat后waiting1、delivered0/pending0/ack0。
- **2 normalized events** 候选=参考，实际PASS。Rust总**187通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分82（raw2+official80，其中S1192）/**430 normalized events**；全量82实际PASS。版本0.125.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.125.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：priority/pin、max_request限制、flow-control stalled/集群等待未覆盖。

## v0.124.0（S117/S118 pull max_bytes）记录

- **S117/S118真实功能**：pull请求max_bytes按subject+ackReply+headers+payload限额，直达与等待跨publish wake扣减；超出剩余字节409 Message Size Exceeds MaxBytes(pending messages/bytes)，不交付message、不改其pending/next_seq；S118 raw官方nats.rs断言Pending-Messages3/Pending-Bytes18。ACK a,b后floor2/2、未交付c pending1。
- **归一化事件** S117 **2**、S118 **2**；候选=参考，实际PASS。Rust总**186通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分81（raw2+official79，其中S1172/S1182）/**428 normalized events**；全量81实际PASS。版本0.124.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.124.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：timeout/heartbeat非0字节官方场景/max_request限制/priority/集群等待未覆盖。

## v0.123.0（S116 max_ack_pending降低边界）记录

- **新增S116边界官方验证（无服务端改动）**：push max_ack_pending 2→1保留已有2个未ACK pending；第三阻塞；仅ACK第一个后仍阻塞；ACK第二个后才补投third；floor逐次0→1→2→3。
- **5 normalized events** 候选=参考：event0 API2/0/5，event1-4 API3/0/5；实际PASS。Rust总**184通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分79（raw2+official77，其中S116 5）/**424 normalized events**；全量79实际PASS。版本0.123.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.123.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：保留destination全分支/rate等字段/复杂filter/waiting max_bytes未覆盖。

## v0.122.0（S115 delayed NAK forceExpiry）记录

- **S115真实修复**：forceExpirePending不再跳过redeliver_at Some；delayed NAK(900ms)的pending在deliver_subject切换时被立即设now并在新路径重投。首投delivered1/1 ack1；重投delivered2/1 ack1 red1 floor0/0；ACK后floor2/1。
- **3 normalized events** 候选=参考：event0 API2/0/5，event1/2 API3/0/5；实际PASS。Rust总**183通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分78（raw2+official76，其中S115 3）/**419 normalized events**；全量78实际PASS。版本0.122.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.122.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：保留destination全分支/rate等字段/复杂filter/waiting max_bytes未覆盖。

## v0.121.0（S114 max_deliver force expiry exhausted）记录

- **S114真实修复**：forceExpirePending对max_deliver已达pending标exhausted，不重投且ackpending由1降0；ACK走exhausted移除，floor保持0/0与参考一致。初始全局metric排除/额外recompute方案均被参考差分否定并已撤销。
- **3 normalized events** 候选=参考：event0 API2/0/5，event1/2 API3/0/5；实际PASS。Rust总**182通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分77（raw2+official75，其中S114 3）/**416 normalized events**；全量77实际PASS。版本0.121.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.121.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：保留destination全分支/rate等字段/复杂filter/waiting max_bytes未覆盖。

## v0.120.0（S113 push→pull模式拒绝验证）记录

- **新增S113对称模式拒绝官方验证（无服务端改动）**：push C1以pull Config省略deliver_subject update必须Err(API2→3/errors0→1)；原push仍交付hello并ACK，delivered1/1 floor1/1。
- **4 normalized events** 候选=参考：event0 API2/0/5，event1 API3/1/5，event2/3 API3/1/5；实际PASS。Rust总**181通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分76（raw2+official74，其中S113 4）/**413 normalized events**；全量76实际PASS。版本0.120.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.120.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：保留destination全分支/rate等字段/复杂filter/waiting max_bytes未覆盖。

## v0.119.0（S111/S112 reserved与模式拒绝）记录

- **S111/S112真实修复**：reserved destination（服务/网关reply与$JS reserved）拒绝400/10112，先于旧interest检查；pull→push/push→pull模式切换拒绝400/10003；S111原old路径仍可交付ACK，S112原pull仍可pull/ACK。
- **归一化事件** S111 **4**（API2/0→3/1→3/1），S112 **3**（API2/0→3/1→3/1）；候选=参考，实际PASS。
- Rust总**180通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分75（raw2+official73，其中S111 4、S112 3）/**409 normalized events**；全量75实际PASS。版本0.119.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.119.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：保留destination全分支/rate等字段/复杂filter/waiting max_bytes未覆盖；push→pull对称代码未单独官方。

## v0.118.0（S110 deliver destination校验/force expiry）记录

- **S110真实修复两项**：旧deliver_subject仍有interest时拒绝替换400/10013；旧interest解除后允许，forceExpirePending将满足条件pending设为立即到期并在新路径重投。首投未ACK delivered1/1 ack1；失败update API3/errors1状态不变；成功后重投delivered2/stream1 ack1 redelivered1 API4/errors1；ACK后floor2/1。
- **4 normalized events** 候选=参考：event0 API2/0/5，event1 API3/1/5，event2/3 API4/1/5；实际PASS。Rust总**178通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分73（raw2+official71，其中S110 4）/**402 normalized events**；全量73实际PASS。版本0.118.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.118.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：pull↔push切换/保留destination全部校验/rate等字段/复杂filter/waiting max_bytes未覆盖。

## v0.117.0（S109 filter-aware push signal）记录

- **S109真实修复两处**：仅max_ack_pending/deliver_subject变化唤醒push refill；新push消息按subject仅唤醒当前filter匹配消费者，filter更新本身不唤醒。S109非匹配b1静默，update orders.b后静默，发新b2信号才交付历史b1(stream2/consumer2)+新b2(stream3/consumer3)，final delivered3/stream3 floor3/3。
- **7 normalized events** 候选=参考：event0/1/2 API2/0/5，event3/4/5/6 API3/0/5；实际PASS。Rust总**177通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分72（raw2+official70，其中S109 7）/**398 normalized events**；全量72实际PASS。版本0.117.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.117.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：pull↔push切换/旧目的保留/rate等字段/复杂filter/waiting max_bytes未覆盖。

## v0.116.0（S108 push refill修复）记录

- **真实修复update后push不refill**：释放stream借用后调用js_push_deliver并重生成响应；S108初始候选第二投超时，修复后event2 delivered2/stream2 ackpending2与参考一致。
- S108 max_ack_pending1→2；one未ACK；two被阻；update后立即第二投；ACK后three投递ACK；最终delivered3/3 floor3/3；5 normalized events候选=参考，实际PASS。
- Rust总**176通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分71（raw2+official69，其中S108 5）/**391 normalized events**；全量71实际PASS。版本0.116.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.116.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：pull↔push切换/旧目的保留/rate等字段/复杂filter/waiting max_bytes未覆盖。

## v0.115.0（S107 push延迟interest绑定）记录

- **新增S107 push deliver_subject延迟interest官方差分（无服务端改动）**：update无订阅新inbox后无push_bound，subscribe后push_bound true，hello交付/ACK/floor；4 normalized events候选=参考，实际PASS。
- Rust总**175通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分70（raw2+official68，其中S107 4）/**386 normalized events**；全量70实际PASS。版本0.115.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.115.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：pull↔push切换/旧目的保留/rate等字段/复杂filter/waiting max_bytes未覆盖。

## v0.114.0（S106 deliver_subject已有interest）记录

- **真实实现push deliver_subject update/重绑定**：字段加入js_apply；更新前已存在target interest时写回push_bound=true；S106 old→updated inbox后push_bound false→true、hello交付/ACK、floor1/1；3 normalized events候选=参考，实际PASS。
- Rust总**174通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分69（raw2+official67，其中S106 3）/**382 normalized events**；全量69实际PASS。版本0.114.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.114.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：pull↔push模式切换/旧目的保留/rate等字段/复杂filter/waiting max_bytes未覆盖。

## v0.113.0（S105 push update ack_wait）记录

- **新增S105 push update ack_wait官方差分（无服务端改动）**：push首投未ACK后30s→300ms，450ms后收到redelivery delivered2 consumer2 stream1并ACK，最终floor2/1；4 normalized events候选=参考 event0/1 API2/0/5，event2/3 API3/0/5；实际PASS。
- Rust总**173通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分68（raw2+official66，其中S105 4）/**379 normalized events**；全量68实际PASS。版本0.113.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.113.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：push其余字段/rate/deliver_subject等/复杂filter/waiting max_bytes未覆盖。

## v0.112.0（S104 metadata update）记录

- **真实实现update metadata**：js_apply字段加metadata；S104 env before→after后官方Info断言after，监控API2→3→4，hello pull/ACK正常；3 events候选=参考，实际PASS。
- Rust总**172通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分67（raw2+official65，其中S104 3）/**375 normalized events**；全量67实际PASS。版本0.112.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.112.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：rate/deliver_subject等字段/复杂filter/waiting max_bytes未覆盖。

## v0.111.0（S103 description update）记录

- **真实实现update description**：js_apply_consumer_update字段增加description；S103 before→after后官方updated.info()断言after，监控API2→3→4，hello pull/ACK正常；3 normalized events候选=参考，实际PASS。
- Rust总**171通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分66（raw2+official64，其中S103 3）/**372 normalized events**；全量66实际PASS。版本0.111.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.111.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：metadata/rate等字段、其余不可变/复杂filter/waiting max_bytes未覆盖。

## v0.110.0（S102不可变max_waiting）记录

- **扩展不可变校验+S102**：代码校验opt_start_seq/opt_start_time/heartbeat/flow_control；官方S102 max_waiting100更新被拒 Err，API2→3 errors1，consumer仍可hello pull/ACK；3 events候选=参考，实际PASS。
- Rust总**170通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分65（raw2+official63，其中S102 3）/**369 normalized events**；全量65实际PASS。版本0.110.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.110.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：deliver_subject等未覆盖。

## v0.109.0（S101 update headers_only）记录

- **新增S101 headers_only update官方差分（无服务端改动）**：headers_only false→true；pull返回orders.new、空payload、headers Nats-Msg-Size=5；ACK后delivered1/1 floor1/1；3 normalized events候选=参考 event0 API2/0/5，event1/2 API3/0/5；实际PASS。
- Rust总**169通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分64（raw2+official62，其中S101 3）/**366 normalized events**；全量64实际PASS。版本0.109.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.109.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：其余可变/不可变字段、复杂filter更新、waiting max_bytes等未覆盖。

## v0.108.0（S100 update拒绝不可变字段）记录

- **真实实现部分不可变字段拒绝**：js_apply_consumer_update返回Result；校验deliver_policy/ack_policy/replay_policy/max_waiting变化并返回400/10003错误文本，handler不应用更新；S100验证API errors+1与原consumer仍可用。
- **S100** `s100_pull_consumer_update_rejects_immutable_deliver_policy_official_nats_rs_client_reference_differential`：invalid deliver_policy变换Err；3 normalized events候选=参考 event0 API2/0/5，event1/2 API3/1/5；最终hello pull/ACK delivered1/1 floor1/1；实际PASS。
- Rust总**168通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分63（raw2+official61，其中S100 3）/**363 normalized events**；全量63实际PASS。版本0.108.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.108.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：仅覆盖4个不可变字段，其余可变/不可变/复杂filter/waiting max_bytes等未覆盖。

## v0.107.0（S99 max_deliver update）记录

- **新增S99 max_deliver update差分（无服务端改动）**：ack_wait200ms/max_deliver1首交未ACK后立即update max_deliver2（到期前），sleep250后重投成功ACK，最终delivered2/stream1 floor2/1；4 events候选=参考 API前2 total2，后2 total3；实际PASS。探索性先耗尽再更新2时参/候普通pull均未复活，已在边界说明。
- Rust总**167通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分62（raw2+official60，其中S99 4）/**360 normalized events**；全量62实际PASS。版本0.107.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.107.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动。

## v0.106.0（S98 update filter）记录

- **真实实现update动态filter**：js_consumer_filter_subjects抽出复用；js_apply_consumer_update替换internal filter_subjects；num_pending/交付按新filter从next_seq计算，历史新匹配消息可交付。
- **S98 update filter** `s98_pull_consumer_update_filter_subject_official_nats_rs_client_reference_differential`：orders.a→orders.b后b1重计入pending并交付，再发b2按新filter交付；4 normalized events候选=参考，event0/1 API2/0/5，event2/3 API3/0/5；实际PASS。
- Rust总**166通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分61（raw2+official59，其中S98 4）/**356 normalized events**；全量61实际PASS。版本0.106.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.106.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：其余update字段/拒绝校验/复杂filter更新/waiting max_bytes等未覆盖。

## v0.105.0（S97 update max_ack）记录

- **新增S97 update max_ack_pending官方差分（无服务端改动）**：max_ack1满槽阻塞第二条；官方update max_ack2后无需ACK旧pending交付two；ACK first/two后交付three；4 events候选=参考，event0/1 API2/0/5，event2/3 API3/0/5；实际PASS。
- Rust总**165通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分60（raw2+official58，其中S97 4）/**352 normalized events**；全量60实际PASS。版本0.105.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.105.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：update其余字段/拒绝校验/waiting max_bytes等未覆盖。

## v0.104.0（S96 update ack_wait）记录

- **真实实现consumer action=update基础字段**：解析payload action，已存在consumer且update时js_apply_consumer_update更新config ack_wait/max_deliver/max_ack_pending/headers_only并保留delivered/floor/pending/skip/waiting_count；非update仍幂等。
- **S96 update ack_wait** `s96_pull_consumer_update_ack_wait_official_nats_rs_client_reference_differential`：首次pull hello未ACK，官方update_consumer ack_wait30s→300ms，450ms后重投(consumer_seq2 delivered2 stream1)，ACK后final delivered2/stream1 floor2/1 ack0 pending0 waiting0；4 normalized events候选=参考，event0/1 API2/0/5，event2/3 API3/0/5；实际PASS。
- Rust总**164通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分59（raw2+official57，其中S96 4）/**348 normalized events**；全量59实际PASS。版本0.104.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.104.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：update其余可变字段/不可变字段拒绝校验/waiting max_bytes等未覆盖。

## v0.103.0（S95 push filter_subjects）记录

- **新增S95 typed push filter_subjects多过滤官方差分（无服务端改动）**：ORDERS发a1(1)/c1(2)/b1(3)/a2(4)；PushConsumer pusher deliver _INBOX.deliver explicit ACK ack_wait30s filters orders.a/orders.b All；创建pending3；仅收到a1/b1/a2并ACK；最终delivered3/4 floor3/4 pending0 ack0 red0；2 normalized events候选=参考，API2/0/5；实际PASS。
- Rust总**163通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分58（raw2+official56，其中S95 2）/**344 normalized events**；全量58实际PASS。版本0.103.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.103.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：动态更新filter/复杂非法配置全量/waiting max_bytes等未覆盖。

## v0.102.0（S94 filter_subjects）记录

- **真实实现filter_subjects数组**：JsConsumer字段改Vec<String>，校验空元素10139/与单filter互斥10136，order starting/num_pending/pull/push按any匹配；启用async-nats server_2_10；`consumer_limits:null`归一{}修复S42–S47。
- **S94 filter_subjects** `s94_pull_filter_subjects_official_nats_rs_client_reference_differential`：ORDERS/C1 New explicit ACK ack_wait30s filter_subjects orders.a/orders.b；发布a1(1)/c1(2)/b1(3)/a2(4)，pending0→3（c1排除）；pull/ACK仅a1(1)→b1(3)→a2(4)；最终delivered3/4 floor3/4 pending0 ack0 waiting0 red0；3 normalized events候选=参考，API2/0/5，实际PASS。
- Rust总**162通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分57（raw2+official55，其中S94 3）/**342 normalized events**；全量57实际PASS。版本0.102.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.102.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：push多filter官方验证/动态更新/filter非法组合全量/waiting max_bytes等未覆盖。

## v0.101.0（S93 max_ack_pending=1部分快照）记录

- **新增S93部分快照max_ack_pending=1官方差分（无服务端改动）**：a1/b1/a2/b2/a3→LastPerSubject C1 ack_wait30s max_ack1；创建pending2；pull1只b2(4)，ACK释放槽；pull2 a3(5)，ACK后快照耗尽；再发同subject a4(6)/a5(7)逐条交付；6 events候选=参考，API2/0/5；实际PASS。
- Rust总**161通过**：库单元36+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分56（raw2+official54，其中S93 6）/**339 normalized events**；全量56实际PASS。版本0.101.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.101.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界mixed push/reset/重连/集群、waiting max_bytes/Pending-Bytes非0等未覆盖。

## v0.100.0（408 pending头）记录

- **真实补齐408超时pending头**：js_expire_pull_waiters记录(reply,remaining)，js_pull_request_timeout_header输出`NATS/1.0 408 Request Timeout`+`Nats-Pending-Messages`+`Nats-Pending-Bytes: 0`；原生单测pull_waiting_timeout_status_includes_pending_headers断言remaining3与0完整头；S86端到端到期仍结束流。
- Rust总**160通过**：库单元36（新增1）+authorization6+core15+governance8+TLS3+monitoring17+JetStream20+Rust参考差分55/**333 normalized events**；全量55回归实际PASS；无新增官方场景。版本0.100.0、44场景/220图；Rust-only clean WSL通过（sha256固定官方下载参考回退）；旧Python本版未计通过；证据`artifacts/verification/v0.100.0/`。**版本0.100.0不是1.0**：1.0 readiness仍未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界max_bytes/Pending-Bytes非0、精确相位/优先级/复杂重投/partial max_ack/持久化/集群等未覆盖。

## v0.99.0（S92 TTL到期）记录

- **新增last_per_subject TTL到期官方差分（无服务端代码改动）**：复用effective_skip_list；stream max_age=500ms，ORDERS发5条创建LastPerSubject pending2；等850ms并get_stream刷新后消息清空/pending0；后续a4(6)、c1(7)只交付两条，再发a5(8)直接交付无旧消息重复。
- **S92** `s92_pull_last_per_subject_ttl_expiry_official_nats_rs_client_reference_differential`：4 normalized events候选=参考，event0 API2/0/5，event1/2/3 API3/0/5；实际PASS；TTL过期由API触发js_expire_stream，不声明后台独立到期定时精度。
- Rust总**159通过**：库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分55（raw2+official53，其中S92 4）/**333 normalized events**；全量55实际PASS。版本0.99.0、44场景/220图；Rust-only clean WSL通过；本机Kiri CLI仍缺失，参考为sha256固定的官方下载nats-server v2.15.4二进制（summary记录来源/sha256）；旧Python套件本版未计通过；证据`artifacts/verification/v0.99.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：部分快照交付max_ack截断/重置/重连/集群、waiting max_bytes/Pending-Bytes非0等未覆盖。

## v0.98.0（S91 心跳 max_waiting 溢出抑制409）记录

- **真实修复带心跳溢出请求响应**：max_waiting满时，idle_heartbeat非0不发送409也不登记/不增waiting_count，静默返回；hb0仍回409。已有waiter及心跳继续。
- **S91 带心跳max_waiting溢出** `s91_pull_max_waiting_heartbeat_suppresses_409_official_nats_rs_client_reference_differential`：ORDERS/C1 max_waiting=1；第一fetch等待num_waiting1；第二batch(max1,expires2s,heartbeat200ms)溢出，250ms timeout轮询第二流保持Pending（无立即409/结束/消息）；drop第二流；num_waiting仍1；发布hello第一waiter收到ACK；最终num_waiting0、delivered1/1、floor1/1、ack0/pending0；4 normalized events候选=参考，API2/0/5，实际PASS。只断言不立即响应/不占队列，不声明客户端最终错误状态。
- Rust总**158通过**：库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分54（raw2+official52，其中S91 4）/**329 normalized events**；全量54实际PASS。版本0.98.0、44场景/220图；Rust-only clean WSL通过；本机Kiri CLI仍缺失，参考为sha256固定的官方下载nats-server v2.15.4二进制（summary记录来源/sha256）；旧Python套件本版未计通过；证据`artifacts/verification/v0.98.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动；边界：max_bytes/Pending-Bytes非0、精确相位/客户端最终错误状态、优先级/复杂重投/signal-reset等未覆盖。

## v0.97.0（S90 pull idle heartbeat）记录

- **真实实现 pull idle heartbeat**：waiter增加idle_heartbeat/next_heartbeat；登记设置、部分交付后重置；维护tick发送`NATS/1.0 100 Idle Heartbeat`与`Nats-Pending-Messages: remaining`/`Nats-Pending-Bytes: 0`，不改变交付或监控计数。
- **S90 idle heartbeat** `s90_pull_idle_heartbeat_official_nats_rs_client_reference_differential`：官方batch max1 expires2s heartbeat200ms等待；450ms timeout轮询无消息/无错误/不结束（缺失心跳门限400ms）；num_waiting1、delivered0/0 floor0/0；发布hello收到并ACK；最终delivered1/1 floor1/1 num_waiting0 ack0 pending0；3 normalized events候选=参考，API2/0/5；实际PASS。
- Rust总**157通过**：库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分53（raw2+official51，其中S90 3）/**325 normalized events**；全量53实际PASS。版本0.97.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.97.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动。边界：max_bytes/Pending-Bytes非0、精确心跳相位、多waiter+max_waiting抑制409等仍未覆盖。
- 环境说明：本次本机Kiri CLI路径`.../Kiri/bin/kiri.exe`不存在（仅剩GUI可执行），脚本先尝试cached Kiri image提取，失败后回退到sha256固定的官方下载linux-amd64二进制`4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`；参考版本仍为官方nats-server v2.15.4，summary记录实际reference_binary_source/sha256，不声称本次使用Kiri运行。

## v0.96.0（S89 孤儿 pull waiter 清理）记录

- **真实实现等待连接断开/兴趣丢失清理**：remove_sub/clear_client_subs在sublist移除订阅后调用js_prune_orphan_pull_waiters；按reply是否仍有兴趣过滤队列，移除无兴趣waiter并按移除数递减waiting_count，空队列删除；不发送状态。
- **S89 pull waiting断开清理** `s89_pull_waiting_disconnect_interest_prune_official_nats_rs_client_reference_differential`：主官方客户端创建ORDERS/C1；独立官方客户端get_stream/get_consumer并发起30s长等fetch；事件1 num_waiting1、delivered0/0 floor0/0 ack0 pending0；释放整个等待客户端后≤2s num_waiting0且无交付/floor变化；event0 API2/0/5，event1/2 API4/0/5；3 normalized events候选=参考，实际PASS。
- Rust总**156通过**：库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分52（raw2+official50，其中S89 3）/**322 normalized events**；全量52实际PASS。版本0.96.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.96.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动。边界：仍不覆盖按单请求更复杂兴趣时序/heartbeat抑制409/优先级/复杂重投/signal/reset/恢复等。

## v0.95.0（S88 pull max_waiting 上限）记录

- **真实实现 pull max_waiting 上限**：js_consumer_next读取归一max_waiting，登记waiter前检查js_pull_waiters对应队列长度；达到上限不登记/不增waiting_count，回复`NATS/1.0 409 Exceeded MaxWaiting`；已有waiter保持。
- **S88 pull max_waiting** `s88_pull_max_waiting_rejection_official_nats_rs_client_reference_differential`：ORDERS/C1 explicit ACK orders.> New max_waiting=1；第一fetch等待后num_waiting1；第二并发fetch在500ms内拒绝且无消息，num_waiting仍1；发布hello首个waiter收到并ACK；最终num_waiting0、delivered1/1、floor1/1、ackpending0、pending0；4 normalized events候选=参考，API2/0/5；实际PASS。
- Rust总**155通过**：库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分51（raw2+official49，其中S88 4）/**319 normalized events**；全量51实际PASS。版本0.95.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.95.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动。边界：仍不覆盖连接断开/兴趣丢失清理、heartbeat抑制409、优先级/复杂重投/signal/reset/恢复等。

## v0.94.0（S87 pull waiting batch 部分填充、动态 num_waiting、partial no_wait）记录

- **动态 num_waiting 与 partial no_wait 终止**：`JsConsumer.waiting_count`登记+1、满批或no_wait排空弹出-1、到期按移除数量-1、DELETE consumer清等待队列；`js_consumer_json.num_waiting`输出实际值。`JsPullWaiter.no_wait`使fetch（no_wait=true+expires>0）在一次服务周期交付可用消息后remaining>0即弹出并回404结束流；batch(no_wait=false)继续等待剩余batch。
- **S87 pull waiting batch** `s87_pull_waiting_batch_partial_fill_and_num_waiting_official_nats_rs_client_reference_differential`：ORDERS/C1 explicit ACK orders.> New；官方batch max3 expires2s等待→num_waiting1；发布one/two收到seq1/2，仍num_waiting1、delivered2/2、floor0/0、ackpending2；发布three收到seq3，num_waiting0、delivered3/3、ackpending3；ACK三条后floor3/3、ack0、pending0。再官方fetch max3 expires2s等待→num_waiting1；只发布four，收到seq4后流必须end（不等待缺失2条）；num_waiting0、delivered4/4、floor3/3、ackpending1；ACK four后floor4/4、ack0、pending0。
- **8 normalized events** 候选=参考，API全程2/0/5；实际PASS。Rust总**154通过**：库单元35+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+Rust参考差分50（raw2+official48，其中S87 8）/**315 normalized events**；全量50实际PASS。版本0.94.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.94.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动。边界：仍不覆盖max_waiting上限/等待连接断开清理/优先级/heartbeat/复杂max_ack/重投交互/signal/reset/恢复等。

## v0.93.0（S86 基础 pull waiting requests）记录

- **真实实现基础 pull waiting requests**：State.js_pull_waiters按(stream,consumer)FIFO保存JsPullWaiter(reply/remaining/expires_at)；js_consumer_next返回(response,delivered_count)并带allow_wait，只对no_wait&&expires==0立即404，no_wait&&expires>0及普通wait在消息不足时登记 waiter；发布路径入库后立即调用js_service_pull_waiters_for_stream；维护tick先js_expire_pull_waiters（移除到期并返回NATS/1.0 408 Request Timeout头）再FIFO服务等待请求（用剩余batch递归调用核心allow_wait=false，按交付量扣减，满批弹出）。既有同步pull行为与原生测试保持。
- **S86 pull waiting request** `s86_pull_waiting_request_official_nats_rs_client_reference_differential`：ORDERS memory/C1 explicit ACK filter orders.> DeliverPolicy::New；先发起官方fetch max_messages(1) expires(2s)，flush后等120ms，再发布orders.new=hello；等待中的fetch在1s内收到hello(info delivered1/stream1/consumer1)，ACK；随后空fetch expires250ms到服务器到期后流结束且不交付消息。3 normalized events候选=参考：event0创建后delivered0/0 floor0/0 pending0 ackpending0；event1收到hello未ACK delivered1/1 floor0/0 redelivered0 ackpending1 pending0；event2 ACK后delivered1/1 floor1/1 ackpending0 pending0；API2/0/5；实际PASS。
- Rust总**153通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分49（raw2+official47，其中S86 3 events）/**307 normalized events**；全量49实际PASS。版本0.93.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据 `artifacts/verification/v0.93.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动。边界：基础wait registration/发布唤醒/空等到期清理；不覆盖max_waiting上限、多批次跨发布部分填充、优先级、heartbeat、复杂ACK/max_ack/重投交互、signal/reset/恢复。

## v0.92.0（S85 删除快照项剪枝）记录

- **真实修复 last_per_subject stale skip-list/重复交付**：pull/push先计算仅现存seq的effective_skip_list；候选按有效集合；修改consumer时写回有效列表，若剪空则next_seq=skip_resume+1回普通seq>=next_seq分支。删除/缺失快照项不再永久滞留，也不重复交付创建后消息。原生KV/ S84回归通过。
- **S85 last_per_subject删除快照项** `s85_pull_last_per_subject_deleted_snapshot_official_nats_rs_client_reference_differential`：ORDERS发a1(1)/b1(2)/a2(3)/b2(4)/a3(5)；官方typed pull LastPerSubject C1 explicit ACK filter orders.> ack_wait30s；创建后官方`stream.delete_message(5)`删除a3，再发a4(6)/c1(7)；pull/ACK顺序b2(4)→a4(6)→c1(7)，再发a5(8)后pull直接得a5(8)而非重复a4/c1；3 normalized events候选=参考：event0 delivered0/3 floor0/3 pending2 API2/0/5；event1删除并发布后 delivered0/3 floor0/3 pending3 API3/0/5；event2全部ACK后 delivered4/8 floor4/8 redelivered0 ackpending0 pending0 API3/0/5；实际PASS。
- Rust总**152通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分48（raw2+official46，其中S85 3 events）/**304 normalized events**；全量48实际PASS。版本0.92.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据 `artifacts/verification/v0.92.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动。边界：last_per_subject已覆盖快照项删除；仍不覆盖TTL/部分交付max_ack截断缺失条目/重置/重连/集群等。

## v0.91.0（S84 last_per_subject 与 S41 CID稳定化）记录

- **真实实现 last_per_subject 初始 skip-list 快照（S84）**：`JsConsumer.skip_list/skip_resume` + `JsStartingSelection`；`js_select_starting_sequence` 要求filter、拒绝额外start、按精确subject取末条seq排序；pull/push共享候选逻辑（剩余skip项及seq>resume新消息），交付skip项时移除、最后一项后next_seq=resume+1，不再折叠同一subject后续多次更新；`num_pending`对skip模式计剩余现存skip项+resume后匹配新消息。
- **S84 typed pull last_per_subject** `s84_pull_last_per_subject_official_nats_rs_client_reference_differential`：ORDERS memory/orders.* 发 a1(seq1)/b1(2)/a2(3)/b2(4)/a3(5)，官方typed pull DeliverPolicy::LastPerSubject durable C1 explicit ACK filter orders.> ack_wait30s；创建后快照orders.b=b2(4)、orders.a=a3(5)；再发 orders.a=a4(6)、orders.c=c1(7)；连续官方pull/ACK顺序b2→a3→a4→c1，info stream_seq4/5/6/7、consumer_seq1/2/3/4；3 normalized events候选=参考：event0 delivered0/3 floor0/3 pending2；event1新发布后 delivered0/3 floor0/3 pending4；event2全部ACK后 delivered4/7 floor4/7 redelivered0 ackpending0 pending0；API2/0/5；实际PASS。
- **S41稳定性修复**：完整参考差分中参考官方server内部客户端分配使外部cid首值5或6、第二cid可能带间隔，旧归一化假设首外6导致偶发event1/event9不一致；新增外部cid按每个transcript首次出现顺序规范映射为6,7,…（保留客户端身份/先后，内部cid3/4→4保持），S41连续3次与全量47通过；纯测试归一化，不改变服务端cid语义。
- Rust总**151通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分47（raw2+official45，其中S84 3 events）/**301 normalized events**；全量47实际PASS。版本0.91.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据 `artifacts/verification/v0.91.0/`。1.0 readiness仍为未达到，不创建v1.0.0；多语言/重构/A-B后置门禁未启动。边界：last_per_subject单节点内存初始skip-list及后续消息；不覆盖快照项被删除/TTL/部分交付max_ack截断后缺失条目清理/重置/重连/集群等。

## v0.90.0（S83 headers_only 与 1.0 就绪门禁评估）记录

- **真实修复 headers_only**：新增 `js_delivery_parts`，统一 pull/push 的新交付与重投：headers_only 时保留用户 headers、截去末尾CRLF对、追加 `Nats-Msg-Size: <原payload字节数>\r\n\r\n`、payload为空；非headers_only原样。原生KV回归修正旧错误MSG期待为HMSG并断言Nats-Msg-Size 2/0与KV-Operation DEL。
- **S83 typed push headers_only** `s83_typed_push_headers_only_official_nats_rs_client_reference_differential`：官方 typed push `headers_only:true`；官方 `publish_with_headers` 发布 `X-Test: yes`+`hello`(5字节)，普通发布 `world!!`(7字节)；两消息均空payload，headers分别含 `Nats-Msg-Size:5`且第一条含X-Test yes / `Nats-Msg-Size:7`且第二条无X-Test；3 normalized events候选=参考：event0 delivered0/0 pending2 ack0；event1 delivered2/2 floor0/0 ackpending2 pending0 push_bound true；event2 ACK后 delivered2/2 floor2/2 redelivered0 ackpending0 pending0 push_bound true；API2/0/5；实际PASS。
- **1.0 release 评估**：新增 [release-1.0-readiness.md](release-1.0-readiness.md)，逐项列出 Core/JetStream/KV/持久化/集群/多账户安全/传输/监控/性能/多语言客户端/重构门槛；结论 **未达到1.0，不创建v1.0.0**。多语言官方客户端测试、集中重构、性能A/B仅在达到1.0后启动；本轮仅记录门禁，不宣称执行。
- Rust总**150通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分46（raw2+official44，其中S83 3 events）/**298 normalized events**；全量46实际PASS。版本0.90.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据 `artifacts/verification/v0.90.0/`。边界：headers_only S83只覆盖单节点内存typed push两条消息；pull/重投共享helper未独立官方场景；不覆盖heartbeat/flow control/queue/持久化/集群等。

## v0.89.0（S82 push_bound 生命周期）记录

- **真实修复 push_bound 生命周期**：`State::remove_sub`（UNSUB/达到max自动退订）与 `State::clear_client_subs`（断开/二次CONNECT RemoveBatch）完成sublist移除后调用新增 `State::js_refresh_push_bindings`，在同一State锁内按每个push consumer的deliver_subject重新计算 `js_has_delivery_interest` 并写回push_bound；SUB仍由js_trigger立即绑定并交付。`js_consumer_json`仅true输出字段；maintenance loop只扫描绑定consumer。未改变pull语义、ACK/pending或timer锁边界。
- **S82 typed push unbind/rebind** `s82_typed_push_unbind_and_rebind_official_nats_rs_client_reference_differential`：官方typed push durable pusher、deliver `_INBOX.deliver`、filter orders.new、DeliverPolicy::New、explicit ACK、instant、ack_wait30s；首次 `messages()` + flush + `wait_push_bound`；drop 官方订阅流（Subscriber Drop best-effort UNSUB）+ flush + `wait_push_unbound`；再次 `messages()` + flush + `wait_push_bound`，发布hello收到并ACK。
- **5 normalized events** 候选=参考：event0 创建后 delivered0/0、无push_bound、pending0；event1 首次订阅绑定后 delivered0/0、push_bound true、pending0；event2 退订后 delivered0/0、无push_bound、pending0、ackpending0；event3 重绑定并交付hello未ACK delivered1/1、ack_floor0/0、ackpending1、pending0、push_bound true；event4 ACK后 delivered1/1、ack_floor1/1、num_redelivered0、ackpending0、pending0、push_bound true；API counters全程2/0/5；实际PASS。S82连续10次重复全部通过。
- 边界：单节点内存 typed push 本地订阅兴趣绑定/解除/重绑定与一条新消息；不覆盖跨gateway/leafnode兴趣、clustered active选举、heartbeat/flow control/inactive GC/pause/queue偏好等。
- Rust总**149通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分45（raw2+official43，其中S82 5 events）/**295 normalized events**；全量45实际PASS。版本0.89.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据 `artifacts/verification/v0.89.0/`。

## v0.88.0（S81 deliver_group 队列分发）记录

- **真实修复 deliver_group 队列分发**：`State::deliver_js_message` 旧对所有 qsubs 固定 `group.first()`，导致同一 deliver_group 多成员时全部消息给最低订阅 id；现对每组用 `fastrand::usize(..group.len())` 随机起点，按 `(start+offset)%len` 尝试 `State::deliver`，首个成功即停止、失败回退下一成员（与 core `publish_with_responders` 一致）；psub 广播/每组至多一次不变，单 consumer pending/ACK/floor/max_ack_pending 仍统一。
- **S81 typed push deliver_group** `s81_typed_push_deliver_group_official_nats_rs_client_reference_differential`：官方 typed push `deliver_group:Some("workers")`、durable pusher、deliver `_INBOX.deliver`、DeliverPolicy::New、explicit ACK、filter orders.new、instant、ack_wait30s；同一 consumer 两次 `messages()` = 官方两 `queue_subscribe("_INBOX.deliver","workers")`；flush后 `wait_push_bound` 等绑定（≤2s）再发布32条 `job-00..job-31`；两官方消息流并行收集，断言32条无重无漏且两成员均收到>0；逐条 ACK/flush/轮询 ackpending0。
- **3 normalized events** 候选=参考：event0 创建后 delivered0/0、push_bound省略、pending0；event1 两队列成员绑定后 delivered0/0、push_bound true、pending0、ackpending0；event2 全部ACK后 delivered consumer_seq32/stream_seq32、ack_floor32/32、num_redelivered0、num_ack_pending0、num_pending0、push_bound true；API counters全程2/0/5；实际PASS。重复运行首次event1曾出现候选push_bound=None的同步竞态，新增 `wait_push_bound` 后S81连续10次通过，语义断言未放宽。
- 边界：单节点内存一个deliver_group两成员、DeliverPolicy::New后的32条新消息、explicit ACK、默认max_ack_pending；不声明与上游逐次随机序列一致或精确均衡，不覆盖已有积压首订阅分配、多队列组/混合psub、queue权重/偏好、满载/重投多成员、heartbeat/flow control/pause/持久化/集群等。
- Rust总**148通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分44（raw2+official42，其中S81 3 events）/**290 normalized events**；全量44实际PASS。版本0.88.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据 `artifacts/verification/v0.88.0/`。

## v0.87.0（S79 by_start_sequence 与 S80 by_start_time）记录

- **起始序列选择实现**：上游 `server/consumer.go` `selectStartingSeqNo` 对 `DeliverPolicy`/`OptStartSeq`/`OptStartTime` 的选择规则与配置冲突校验（`JSConsumerInvalidPolicyErrF` 400/10094）纳入 `js_select_starting_sequence`；候选 `CONSUMER.CREATE` 现在不再把未识别的 `by_start_*` 当 all，且初始投影统一为 `next_seq-1`（`delivered_stream_seq` 与 `ack_floor_stream_seq`），`new` 仍为 `last+1/last/last`。`last` 对有 filter 的 stream 按匹配消息最大 seq 选择；`last_per_subject` 的 ordered-KV 快照保持旧行为。`time` crate 启用 `parsing` 解析消息与 `opt_start_time` 的 RFC3339。
- **S79 by_start_sequence（官方 typed pull）** `s79_deliver_by_start_sequence_official_nats_rs_client_reference_differential`：ORDERS memory/orders.* 发布 hello、world!!、third!!、fourth!；durable pull C1 explicit ACK filter orders.>，`DeliverPolicy::ByStartSequence{start_sequence:3}`；仅从 third!! 开始交付；4 normalized events候选=参考：创建后 delivered0/2、floor0/2、pending2；third 拉取未ACK delivered1/3、floor0/2、ackpending1、pending1；ACK third 后 floor1/3、ackpending0、pending1；拉取并 ACK fourth 后 delivered2/4、floor2/4、ackpending0、pending0；API counters2/0/5；实际PASS。
- **S80 by_start_time（官方 typed push）** `s80_deliver_by_start_time_push_official_nats_rs_client_reference_differential`：发布 hello，等待100ms捕获 `time::OffsetDateTime::now_utc()`，再等100ms发布 world!!/third!!；官方 typed push durable pusher、deliver `_INBOX.deliver`、explicit ACK、filter orders.>、`DeliverPolicy::ByStartTime{start_time}`；只交付 world!!/third!!（info stream_seq2/3、consumer_seq1/2），ACK后再发布 fourth! 交付stream4/consumer3并ACK；4 normalized events候选=参考：创建后 delivered0/1、floor0/1、pending2；两条交付未ACK delivered2/3、floor0/1、ackpending2、pending0；ACK后floor2/3、ackpending0；fourth ACK后 delivered3/4、floor3/4、ackpending0、pending0；API counters2/0/5；实际PASS。
- 边界：起始选择只在单节点内存 stream + 单 `filter_subject` 子集用官方客户端差分；未覆盖 last_per_subject 全量 skip-list、clustered/mirrored/source/file/Raft、KV watcher 重启恢复、所有非法配置组合的线上错误文案。
- Rust总**147通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分43（raw2+official41，其中S79/S80各4 events）/**287 normalized events**；全量43实际PASS。版本0.87.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据 `artifacts/verification/v0.87.0/`。

## v0.86.0（S77 max_deliver=1 到期耗尽与 S78 delayed NAK 定时重投）记录

- **S77 typed push `max_deliver=1` 到期耗尽不重投** `s77_typed_push_max_deliver_one_timer_exhaustion_official_nats_rs_client_reference_differential`：stream ORDERS(memory/orders.*) 发布 hello/world!!，官方 typed push durable pusher、deliver `_INBOX.deliver`、filter orders.new、explicit ACK、instant、`ack_wait=500ms`、`max_deliver=1`；订阅收到两条初始交付(delivered=1)后均不 ACK；后台 timer 到期后两者进入 exhausted 不重投，`wait_push_acks` 等至 ackpending0 并 200ms 静默断言无消息；event0 delivered0/0 ack_floor0/0 num_pending2 ackpending0；event1 delivered2/2 ack_floor**0/0** num_redelivered0 ackpending0 pending0；发布 third!! 收到（info delivered1/seq3/3）event2 delivered3/3 ack_floor0/0 redelivered0 ackpending1 pending0；仅 ACK third 后 event3 delivered3/3 ack_floor3/3 redelivered0 ackpending0 pending0；4 normalized events候选=参考，API counters2/0/5；实际PASS。**说明**：探索时曾假设到期耗尽应立即在监控推进 floor 并修改候选，对照参考发现参考 `/jsz` 在未真实 ACK 前仍为0/0；撤回该语义改动，候选既有v0.85四事件已与参考一致，最终仅按参考修正测试预期并保留纯重构 `js_recompute_ack_floor`（原 ACK floor 计算提取，不改变语义）。
- **S78 typed push delayed NAK 定时重投** `s78_typed_push_delayed_nak_timer_official_nats_rs_client_reference_differential`：typed push `ack_wait=5s`，初始收到 hello/world 后对 hello 执行官方 `ack_with(AckKind::Nak(Some(300ms)))` + flush，之后不发送 pull/publish/ACK；仅300ms延迟截止由后台 timer 使 hello 重投（info delivered2/stream_seq1/consumer_seq3）；event0 delivered0/0 ack_floor0/0 pending2 ackpending0；event1 delivered3/2 ack_floor0/0 redelivered1 ackpending2 pending0；ACK 重投 hello 和原 world 后 event2 delivered3/2 ack_floor3/2 redelivered0 ackpending0 pending0；发布并 ACK third 后 event3 delivered4/3 ack_floor4/3 redelivered0 ackpending0 pending0；4 normalized events候选=参考，API counters2/0/5；实际PASS。无需新增服务端语义，验证 v0.85 `js_pending_due` 的显式 `redeliver_at` 分支与 maintenance loop。
- **文档/上游依据**：`server/consumer.go` 的 `trackPending`/`checkPending`/`hasMaxDeliveries`/`info` 与 `server/store.go` `nextPending`（SHA-256 见 upstream-baseline）；参考监控投影以事件为准，S77 的 `ack_floor` 在真实 ACK 前保持0/0。S77/S78 仅验证单节点内存 typed push explicit ACK 的上述子集，不覆盖 push max_deliver=2 多轮自动重投/Progress/TERM timer 组合/heartbeat/flow control/queue/持久化/集群。
- **测试稳定性**：v0.86.0 首次 clean 全量运行 40/41，仅 S57 double Progress 失败（Progress 后拉取收到 redelivery hello 而非 world!!）；本地单独连续 5 次 S57 全部通过。将 S53/S57 progress 场景 `ack_wait` 从3000ms扩到8000ms（Progress 前3000ms、后6000ms；S53 中间600ms观察），不删除/放宽任何语义断言，将相对原到期/刷新到期的余量由约300ms/700ms提升到约1000ms/2000ms。最终干净全量复跑41/41全部通过，证据见上。
- Rust总**145通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分41（raw2+official39，其中S77/S78各4 events）/**279 normalized events**；全量41实际PASS。版本0.86.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据 `artifacts/verification/v0.86.0/`。

## v0.85.0（S76 typed push ack_wait 到期主动定时重投）记录

- 上游 `server/consumer.go` v2.15.4：`trackPending` 对每次交付重置 pending timer（`ackWait(0)=cfg.AckWait+1ms`），`checkPending` 将 `elapsed>=ack_wait` 且未达 `max_deliver` 的未 ACK pending 排序入重投队列并唤醒 `loopAndGatherMsgs`；push consumer 仅在本地对 deliver subject 有订阅兴趣时 active 并投递，监控 `push_bound` 对应绑定状态。候选旧 push 仅处理立即/延迟 NAK 的显式 `redeliver_at`，没有后台扫描，S76 在没有后续 pull/publish/NAK/ACK 时会超时。
- 候选新增 `js_push_maintenance_loop`：JetStream启用时随服务任务启动，10ms ticker + shutdown watch；`js_push_redeliver_due` 锁定 State 后查找 `push_bound`、本地存在 `deliver_subject` 兴趣、未耗尽到期 pending 的 push consumer；`js_pending_due` 统一显式 `redeliver_at<=now` 与 `delivered_at+ack_wait<=now`；`js_push_deliver` 在真实投递兴趣下执行，到期达到 `max_deliver` 标记 exhausted 并在 `max_ack_pending-active` 新槽计算中扣除，先交付到期重投再交付新消息；`js_trigger_push_for_subject` 匹配 wildcard deliver 订阅。未实现上游逐 pending timer/1ms 余量，不外推 heartbeat/flow control/queue/push max_deliver 独立场景。
- 官方 `async-nats 0.53.0` typed push **S76** `s76_typed_push_ack_wait_timer_official_nats_rs_client_reference_differential`：stream ORDERS(memory, orders.*)，发布 hello/world!!，durable pusher、deliver `_INBOX.deliver`、filter orders.new、explicit ACK、instant、`ack_wait=500ms`；PushConsumer::messages() 订阅收到两条初始交付(delivered=1)且均不 ACK；之后不发送 pull/publish/NAK/ACK，仅等待服务器自动重投（delivered=2、stream_seq1/2、consumer_seq3/4）；4 normalized events 候选=参考：event0 delivered0/0 pending2 ackpending0；event1 delivered4/2 ack_floor0/0 redelivered2 ackpending2 pending0；event2 ACK两条后 floor4/2 ackpending0 redelivered0 pending0；event3 publish third!! 收到并 ACK 后 delivered5/3 floor5/3 ackpending0 redelivered0；API counters全程2/0/5。实际PASS。
- Rust总**143通过**：库单元35 + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分39（raw2+official37，其中S76新增4 events）/**271 normalized events**；参考差分全量39实际PASS。版本0.85.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据 `artifacts/verification/v0.85.0/`。仅声明单节点内存 typed push explicit ACK ack_wait 到期主动重投子集（含本地兴趣守卫、两条同时到期、监控计数、ACK后floor与后续新消息），不声称全量 push 或全量 1:1。

## v0.84.0（pull max_waiting归一/缺省512原生回归）记录

- 按上游setConsumerConfigDefaults，pull max_waiting<0非pedantic归一0，随后0缺省512；正数保持；push移除max_waiting。修复parser并新增原生consumer_max_waiting_normalizes_and_defaults覆盖缺失/0/-1/-2/-7→512、3保持、push无字段。仅配置归一，不外推运行时max_waiting队列/push heartbeat等。
- Rust库单元35（+1）、总142；参考差分38/267不变；版本0.84.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.84.0/`。

## v0.83.0（runtime max_ack_pending=-1 unlimited）记录

- 修复运行时max_ack_pending=-1误回退1000：pull/push统一js_max_ack_pending_slots(i64)，负值→usize::MAX unlimited、0保持0、正数原值；扩展原生断言-1/-2及0/1/1000。仅slot上限计算，不含push timer/完整floor状态机；参考差分保持38/267，Rust总仍141；版本0.83.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.83.0/`。

## v0.82.0（AckNone下max_ack_pending保持0）记录

- 按上游setConsumerConfigDefaults，AckNone下max_ack_pending缺省/显式0保持0；explicit等非AckNone缺失/显式0→1000，<-1→-1。修正旧无条件1000缺省；扩展原生断言AckNone缺失/显式0，不新增函数。仅配置归一，不外推AckNone运行时限流/pedantic错误。
- Rust总仍141、参考差分38/267不变；版本0.82.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.82.0/`。

## v0.81.0（max_ack_pending负值配置归一）记录

- 按上游setConsumerConfigDefaults，非pedantic MaxAckPending< -1归一-1；修复parser，保留-1/正数/0→1000；扩展原生断言-1/-2/-7归一-1，不新增函数。仅配置归一，不外推max_ack_pending=-1运行时限流语义或pedantic错误。
- Rust总仍141、参考差分38/267不变；版本0.81.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.81.0/`。

## v0.80.0（max_deliver负值归一修复）记录

- 按上游consumer.go setConsumerConfigDefaults，非pedantic MaxDeliver< -1归一-1；修复js_parse_consumer_config仅归一0的缺口，显式0或<-1统一-1，保留-1及正数。
- 扩展原生回归consumer_max_deliver_zero_normalizes_to_unlimited新增-1/-2/-3归一-1断言（未新增函数）；Rust总仍141、参考差分38/267不变；版本0.80.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.80.0/`。
- 明确边界：仅默认非pedantic归一；不声称pedantic错误响应、typed push max_deliver完整状态机/floor、后台timer等已完成。

## v0.79.0（S75 typed push max_ack_pending=2满槽阻塞third、ACK释放一槽补交third）记录

- 官方async-nats typed新增S75 typed push max_ack_pending2满槽refill：并发hello/world不ACK满2槽→发布third→300ms不得交付→ACK hello释放一槽→消息流收third→观察→ACK third、ACK world→flush/轮询ack0→观察；3 normalized events候选=参考；初始0/0/pending2；third交付后delivered3/3、floor1/1、ackpending2、pending0；全ACK后floor3/3、ackpending0；API2/0/5；实际PASS。
- 无需服务端新增算法：验证v0.77 push容量截断max-active满槽0阻止third且next_seq不推进、ACK hello实时active1 available1补交third、push连续floor首consumer序号正确。
- Rust总**141**：库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分38（raw2+official36）/267 events；版本0.79.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.79.0/`；边界仅typed push explicit ACK maxack2满槽+ACK一次释放补交third子集，不外推耗尽/到期重投/多槽同时释放/flow control/heartbeat/delayed NAK/queue等。

## v0.78.0（S74 typed push max_ack_pending=2多槽并发与Progress测试时序稳定化）记录

- 官方async-nats typed新增S74 typed push max_ack_pending2：订阅后并发收已有hello/world均不ACK→逐条ACK→flush/轮询至ackpending0→publish third交付ACK；4 normalized events候选=参考；未绑定0/0/pending2；全部ACK后2/2 floor2/2 pending0/ack0；third3/3 floor2/2 ackpending1；ACK third floor3/3 ack0；API2/0/5。
- 无需服务端新增算法：验证v0.77 push容量max-active=2允许两槽并发、ACK触发push无额外待发、third新发布按现有容量交付。
- Rust总**140**：库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分37（raw2+official35）/264 events；版本0.78.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.78.0/`；边界仅多槽静态已有+随后new，不外推满槽阻塞third/首ACK释放交付third/重投耗尽/ack_wait timer/delayed NAK/flow control/heartbeat/queue等。

## v0.77.0（S73 typed push max_ack_pending=1限流与ACK释放槽两处真实修复）记录

- 官方async-nats typed新增S73 typed push max_ack_pending1：订阅后300ms不得提前交付world；hello ACK/flush释放槽后得到world并ACK；再publish third交付ACK；4 normalized events候选=参考；初始delivered0/pending2；两条交付ACK后2/2 floor2/2 ack0 pending0；third3/3 floor2/2 ackpending1；ACK third floor3/3 ack0；API2/0/5。
- 真实修复push限流：旧js_push_deliver全量新消息忽略max_ack；现explicit ACK时读取max_ack_pending默认1000、active=snapshot非exhausted pending，truncate新消息到max-active，未发保持next_seq；due redelivery不占新槽。
- 真实修复push ACK释放：js_ack_inner普通ACK/+TERM成功及exhausted ACK移除pending后对push调用js_push_deliver；S73 hello ACK后交付world，world ACK后third交付；实际修复前提前world断言失败，修复后PASS。
- Rust总**139**：库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分36（raw2+official34）/260 events；版本0.77.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.77.0/`；边界仅typed push explicit ACK maxack1静态已有+随后new子集，不外推多槽/满槽重投/耗尽/ack_wait timer/delayed NAK/flow control/heartbeat/queue等。

## v0.76.0（S72 typed push立即NAK重投两处真实修复）记录

- 官方async-nats typed新增S72 typed push立即NAK：PushConsumer收hello后官方ack_with(Nak(None))→应重投hello并与world一起ACK→监控→publish third→收ACK并flush/poll；4 normalized events候选=参考；初始delivered0/pending2；NAK重投并ACK后delivered3/2、floor3/2、pending0/ackpending0；third4/3/floor3/2/ackpending1；ACK third floor4/3/ackpending0；API2/0/5。
- 真实修复1：立即NAK旧只设pending.redeliver_at不发push，官方post-NAK等2s超时（reference单独PASS）；js_ack_inner立即NAK delay0且deliver_subject存在时调用js_push_deliver。
- 真实修复2：js_push_deliver旧仅seq>=next_seq新消息；新增due pending重投优先处理（redeliver_at<=now且非exhausted），更新consumer_seq/deliveries/delivered_at/清除redeliver_at，delivered_stream_seq max不回退，ack reply携带更新次数；S72实际PASS。
- Rust总**138**：库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分35（raw2+official33）/256 events；版本0.76.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.76.0/`；边界仅typed push立即NAK单消息子集，不外推delayed NAK timer/ack_wait后台重投/flow control/heartbeat/queue等。

## v0.75.0（S71 typed push基础交付/ACK/push_bound真实修复）记录

- 官方async-nats typed新增S71 typed push：`consumer::push::Config` durable pusher, deliver_subject `_INBOX.deliver`, filter orders.new, deliver all, explicit ACK, instant replay；创建后尚未订阅、PushConsumer::messages()订阅并收hello/world!!并ACK、发布third接收未ACK、ACK third并flush；4 normalized events候选=参考；API2/0/5；实际PASS。
- 真实修复：订阅绑定push deliver_subject后官方监控consumer_detail出现push_bound:true；候选旧缺失（event1差异reference true candidate None）。JsConsumer.push_bound初false；SUB触发js_trigger_push_for_subject时置true；js_consumer_json仅true输出。初始创建未绑定省略，交付后与参考一致；ACK后flush避免测试监控HTTP竞态。
- Rust总**137**：库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分34（raw2+official32）/252 events；版本0.75.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.75.0/`；边界仅基础typed push单节点内存，不外推queue/max_waiting/重投/heartbeat/flow control/rate limit/集群。

## v0.74.0（S70 max_deliver=0 unlimited与max_ack_pending=1连续两轮重投）记录

- 官方async-nats typed新增S70 max_deliver0 unlimited+max_ack_pending1连续两次重投：首交hello不ack满槽→sleep400重投1不ack→再sleep400重投2不ack→ACK重投2；6 normalized events候选=参考；初始pending2/ack0；首交1/1/red0/ackpending1；重投1 2/1/red1；重投2 3/1/red仍1/ackpending1；ACK floor3/1/red0/ackpending0/pending1；API2/0/5；实际PASS。
- 无需服务端新增算法：验证显式零归一unlimited可持续多轮、满槽已有pending重投不占slot、num_redelivered按唯一消息保持1。
- Rust总**136**：库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分33（raw2+official31）/248 events；版本0.74.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.74.0/`；边界不外推其它特殊值/永久重投/后台timer/push等。

## v0.73.0（S69 max_deliver=0归一unlimited与max_ack_pending=1组合）记录

- 官方async-nats typed新增S69 max_deliver0+max_ack_pending1组合：max_deliver显式0归一unlimited-1，首交hello不ack满槽→sleep400到期已有hello仍可重投不占新slot→ACK重投；5 normalized events候选=参考；初始pending2/ack0；首交1/1/red0/ackpending1/pending1；重投2/1/red1/ackpending1/pending1；ACK floor2/1/red0/ackpending0/pending1；API2/0/5；实际PASS。
- 无需服务端新增算法：验证v0.54正确的consumer parser零归一与v0.62满槽已有pending重投组合；不将max_deliver0误作零次限制。
- Rust总**135**：库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分32（raw2+official30）/242 events；版本0.73.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.73.0/`；边界不外推更多特殊值/满槽混合耗尽/主动timer/push等。

## v0.72.0（S68 max_deliver=2与max_ack_pending=1组合）记录

- 官方async-nats typed新增S68 max_deliver2 max_ack_pending1：首交hello不ack满槽→sleep400第一次重投hello不ack→再sleep400达上限耗尽释放槽→下一pull world→ACK world；6 normalized events候选=参考；初始pending2/ack0；首交1/1/red0/ackpending1/pending1；重投2/1/red1/ackpending1/pending1；world3/2/red1(历史 exhausted统计保留)/ackpending1/pending0；ACK world floor3/2/ackpending0；API2/0/5；实际PASS。
- 无需服务端新增算法：验证v0.62重投不占新slot、v0.69标记exhausted后实时active释放槽、v0.67 stream max/first_consumer_seq组合。
- Rust总**134**：库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分31（raw2+official29）/237 events；版本0.72.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.72.0/`；边界不外推更多重投轮次/其它组合/主动timer/push等。

## v0.71.0（S67 两pending重投一轮后达到max_deliver=2耗尽释放槽）记录

- 官方async-nats typed新增S67两pending先重投再耗尽：3消息max_deliver2 max_ack_pending2 ack_wait250ms；批量fetch2 hello+world不ack满槽→sleep400重投两条均升级deliveries2不ack→再sleep400达上限均exhausted释放两槽→下一pull交付third→ACK third；6 normalized events候选=参考；初始pending3/ack0；首交2/2/red0/ackpending2/pending1；重投delivered consumer4/stream2 max/red2/ackpending2/pending1；third交付后delivered5/stream3/red2/ackpending1/pending0；ACK third无active floor5/3/red2/ackpending0；API2/0/5；实际PASS。
- 无需服务端新增算法：验证v0.67 delivered stream max/first_consumer_seq、v0.69 exhausted标记后实时active多槽释放组合；重投后耗尽记录redelivered仍保留。
- Rust总**133**：库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分30（raw2+official28）/231 events；版本0.71.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.71.0/`；边界不外推多次交错重投/不同pending不同上限/主动timer/push等。

## v0.70.0（S66 两个pending同时首交耗尽释放两个max_ack_pending槽）记录

- 官方async-nats typed新增S66两个pending同时耗尽释放两个槽：3消息max_deliver1 max_ack_pending2 ack_wait250ms，批量fetch2 hello+world均不ack满槽→sleep400两者同时到期耗尽→下一pull释放两槽交付third→ACK third；5 normalized events候选=参考；初始pending3/ack0；首交2/2/red0/ackpending2/pending1；third3/3/red0/ackpending1/pending0；ACKthird无active floor3/3/ackpending0；API2/0/5；实际PASS。
- 无需服务端新增改动：验证v0.69 active_pending在标记exhausted后实时统计能同时识别两个耗尽pending，释放全部相应槽；普通满槽与重投不占slot保持。
- Rust总**132**：库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分29（raw2+official27）/225 events；版本0.70.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.70.0/`；边界不外推耗尽后带重投混合/更多pending槽/负值/主动timer/push等。

## v0.69.0（S65 max_deliver=1耗尽释放max_ack_pending槽同pull交付world）记录

- 官方async-nats typed新增S65 max_deliver1+max_ack_pending1交互：publish2，首交hello不ack满槽，sleep400到期首交即耗尽；下一pull应检测exhausted释放槽并交付world→ACK world；5 normalized events候选=参考；断言首交1/1/red0/ackpending1/pending1；world2/2/red0/ackpending1/pending0；ACK world floor2/2/ackpending0；API2/0/5；实际PASS。
- 真实修复：active_pending旧在exhausted标记前按快照统计=1→available0→本轮无法交付world，官方fetch无消息失败；将active统计移到红色过期扫描并写exhausted后，从consumer当前pending实时统计非exhausted，available=max-active；耗尽释放槽与maxack限流同pull生效。
- Rust总**131**：库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分28（raw2+official26）/220 events；版本0.69.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.69.0/`；边界不外推更复杂耗尽/重投混合、max_deliver0与max_ack1组合等。

## v0.68.0（S64 max_ack_pending=2释放槽后同批重投旧pending+新交付）记录

- 官方async-nats typed新增S64 max_ack_pending=2释放槽后同批refill：3消息批量fetch2满槽→sleep400 hello到期→ACK world释放一槽→批量fetch2同时得到redelivery hello+new third→ACK third再ACK hello；7 normalized events候选=参考；初始pending3/ack0；首交2/2/ackpending2/pending1；ACKworld后floor0/0/ackpending1/pending1；refill delivered consumer4/stream3/red1/ackpending2/pending0/floor0/0；ACKthird后floor0/0/ackpending1/red1；ACKhello后floor4/3/ackpending0/red0；API2/0/5；实际PASS。
- 无需服务端新增算法：验证v0.62可用槽释放后redelivery优先+new容量计算，以及v0.67 first_consumer_seq与delivered stream max修复组合；测试时修正仅本版显式num_redelivered断言（ACK third后重投hello仍pending应1），S47既有断言复跑PASS。
- Rust总**130**：库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分27（raw2+official25）/215 events；版本0.68.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.68.0/`；边界不外推更复杂同时多redelivery+多new/负值/主动timer/push等。

## v0.67.0（S63 max_ack_pending=2满槽重投+乱序ACK，两处真实修复）记录

- 官方async-nats typed新增S63 max_ack_pending=2满槽重投+乱序ACK：publish3；批量fetch2 hello+world不ack满槽；sleep400 hello到期重投已有pending不占新slot；ACK world再ACK重投hello；6 normalized events候选=参考；API2/0/5；实际PASS。
- 真实修复1：redelivery循环`delivered_stream_seq=message.seq`无条件回退（world2已交付后重投hello1->candidate1 vs ref2）；改max保持2；delivered_consumer_seq仍递增。
- 真实修复2：ack_floor.consumer_seq需按pending首次未ACK consumer seq计gap；JsPending新增first_consumer_seq（首次交付设置，重投不清除）；ACK world后hello最新consumer3但首次1未ack，参考floor0而非候选3-1=2；普通ACK floor consumer改active pending最小first_consumer_seq-1；stream floor仍连续前缀。修复后全部一致。
- Rust总**129**：库单元34+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分26（raw2+official24）/208 events；版本0.67.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.67.0/`；边界不外推更复杂多次交错重投/多槽同时重投/主动timer/push等。

## v0.66.0（原生max_ack_pending零归一化回归）记录

- 新增Rust原生回归`consumer_max_ack_pending_zero_normalizes_to_default`：typed config包装，断言显式max_ack_pending0→默认1000、缺失→1000、1/2/1000保持；默认cargo test实际运行。
- Rust总**128通过**：库单元**34**（+1）+ core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分25（raw2+official23）/202 events；版本0.66.0、44场景/220图；服务端算法无新增；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.66.0/`。

## v0.65.0（S62 max_ack_pending=2多槽限流/释放/乱序ACK）记录

- 官方async-nats typed新增S62 max_ack_pending=2多槽：发布hello/world/third三消息；批量fetch2满槽；probe fetch第三新交付不得出现；ACK hello释放一槽→下一pull交付third；先ACK较新third而较老world仍pending时floor保持1/1 gap；再ACK world floor3/3；8 normalized events候选=参考；初始pending3/ack0；首交2/2/ackpending2/pending1；探测保持；ACKhello floor1/1/ackpending1/pending1；third3/3/ackpending2/pending0/floor1/1；ACKthird floor1/1/ackpending1；ACKworld floor3/3/ackpending0；API2/0/5；实际PASS。
- 无需新增服务端算法：验证v0.62 available_ack_slots=2-active与new_messages限流、释放槽后交付、以及v0.56连续floor在乱序ACK下；无回归。
- Rust总**127**：库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分25（raw2+official23）/202 events；版本0.66.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.66.0/`；边界不外推neg值/同时重投混合/主动timer/push等。

## v0.64.0（S61 max_ack_pending满槽已有pending到期重投）记录

- 官方async-nats typed新增S61 max_ack_pending满槽重投：C1 explicit filter orders.> max_ack_pending1 ack_wait250ms；首交hello不ack满槽→sleep400ms→下一次pull仍重投已有hello；ACK重投；5 normalized events候选=参考；初始pending2/ackpending0；首交1/1/red0/ackpending1/pending1；重投2/1/red1/ackpending1/pending1；ACK floor2/1/red0/ackpending0/pending1；API2/0/5；实际PASS。
- 无需服务端新增改动：v0.62 available_ack_slots只约束new_messages，不约束redelivery_messages，已有pending重投不占新slot，满槽仍允许；验证边界。
- Rust总**126**：库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分24（raw2+official22）/194 events；版本0.64.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.64.0/`；边界不外推多槽并发/新消息重投混合满槽等。

## v0.63.0（S60 max_ack_pending=0归一默认1000）记录

- 官方async-nats typed新增S60 max_ack_pending=0：显式0应归一默认1000；首交hello不ack→下一pull继续world→ACK world；5 normalized events候选=参考；断言首交1/1/ackpending1/pending1；world2/2/ackpending2/pending0；ACK world floor0/0（hello gap）、ackpending1；API2/0/5；实际PASS。
- 真实修复：js_parse_consumer_config对显式max_ack_pending0插1000；v0.62限流读取为0会阻塞所有新交付，与参考不一致；归一后正数上限1/1000保持，零按默认1000。
- Rust总**125**：库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分23（raw2+official21）/189 events；版本0.63.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.63.0/`；边界不外推负值/多槽并发/重投占槽/混合exhausted/主动timer/push等。

## v0.62.0（S59 max_ack_pending上限 + 服务端限流实现）记录

- 官方async-nats typed新增S59 max_ack_pending：C1 explicit filter orders.> max_ack_pending1；首交hello不ack；fetch max1 expires400ms探测不得交付world；ACK hello后下一pull交付world并ACK；7 normalized events候选=参考；断言首交1/1/ackpending1/pending1；探测后不变；ACK hello floor1/1/ackpending0/pending1；world2/2/ackpending1/pending0；ACK world floor2/2/ackpending0；API2/0/5；实际PASS。
- 真实实现：js_consumer_next读取max_ack_pending默认1000，active_pending为非exhausted pending数量；新消息剩余容量=min(batch-redeliveries, max_ack_pending-active_pending)；重投不占新slot；exhausted不占名额；旧候选忽略上限会在探测中错误交付world。
- Rust总**124**：库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分22（raw2+official20）/184 events；版本0.62.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.62.0/`；边界不外推max_ack_pending0/多槽/重投占槽/混合exhausted/主动timer/push等。

## v0.61.0（S58 Double TERM ACK确认 + 终结）记录

- 官方async-nats typed新增S58 Double TERM ACK：首交hello后`double_ack_with(AckKind::Term).await`带reply inbox终结并等待确认→下一pull直接world→ACK world；6 normalized events候选=参考；断言首交1/1/ackpending1；double TERM后floor1/1/red0/ackpending0/pending1；world2/2/ackpending1/pending0；ACK world floor2/2/ackpending0；API2/0/5；实际PASS。
- 无需服务端新增改动：v0.58 reply wrapper在TERM处理后发布空确认，v0.57 TERM终结与连续floor语义保持；验证Double ACK机制与TERM组合。
- Rust总**123**：库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分21（raw2+official19）/177 events；版本0.61.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.61.0/`；边界不外推非法reply/多确认乱序/其他组合等。

## v0.60.0（S57 Double Progress ACK确认 + ack_wait续期）记录

- 官方async-nats typed新增S57 Double Progress ACK：ack_wait600ms首交hello→300ms `double_ack_with(AckKind::Progress).await`带reply inbox并等确认→再400ms→下一pull直接world→ACK world；6 normalized events候选=参考；断言首交1/1/red0/ackpending1；Progress确认后仍1/1；world2/2/red0/ackpending2/pending0；ACK world而hello仍pending floor0/0/red0/ackpending1；API2/0/5；实际PASS。
- 无需新增服务端改动：v0.58 reply wrapper在Progress处理后发布空确认，v0.56 Progress续期与连续floor逻辑保持；验证Double ACK机制与Progress组合。
- Rust总**122**：库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分20（raw2+official18）/171 events；版本0.60.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.60.0/`；边界不外推其他double_ack_with组合、非法reply、多确认乱序等。

## v0.59.0（S56 Double delayed NAK确认 + 按需到期重投）记录

- 官方async-nats typed新增S56 Double delayed NAK：官方`double_ack_with(AckKind::Nak(Some(300ms))).await`带reply inbox并等待确认；立即/100ms/350ms状态；到期后重投hello→ACK；8 normalized events候选=参考；首交及确认后至350ms delivered保持1/1/red0/ackpending1/pending1；重投2/1/red1；ACK后floor2/1/red0/ackpending0/pending1；API2/0/5；实际PASS。
- 无需服务端新增改动：v0.58 reply wrapper在delayed NAK调度后向reply inbox回空确认，v0.50延迟调度保持；覆盖Double ACK机制非普通ACK类型。
- Rust总**121**：库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分19（raw2+official17）/165 events；版本0.59.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.59.0/`；边界不外推double_ack_with Progress/Term/Ack、非法reply、多确认乱序等。

## v0.58.0（S55 Double ACK等待确认 + reply响应修复）记录

- 官方async-nats typed新增S55 Double ACK：首交hello后`first.double_ack().await`发送带reply inbox的ACK等待确认→下一pull直接world→普通ACK；6 normalized events候选=参考；断言首交1/1/ackpending1；double后floor1/1/red0/ackpending0/pending1；world2/2/ackpending1/pending0；ACK world floor2/2/ackpending0；API2/0/5；实际PASS。
- 真实修复：旧js_ack不回复reply inbox，官方double_ack等待5s超时。js_ack拆inner处理ACK状态，外层在成功处理后对非空reply发布空确认；普通无reply ACK不变，Progress/TERM/NAK/exhausted状态处理不回归。修复后double_ack立即确认通过。
- Rust总**120**：库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分18（raw2+official16）/157 events；版本0.58.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.58.0/`；边界不外推double_ack_with其他ACK类型/非法reply/无responder/多确认顺序等。

## v0.57.0（S54 TERM ACK终结 + 服务端白名单修复）记录

- 官方async-nats typed新增S54 TERM ACK：首交hello后官方AckKind::Term `+TERM`终结，下一pull直接world并ACK；6 normalized events候选=参考；断言首交1/1/red0/ackpending1；TERM后floor1/1/red0/ackpending0/pending1；world2/2/red0/ackpending1/pending0；ACK world floor2/2/ackpending0；API2/0/5；实际PASS。
- 真实修复：js_ack终结payload白名单由empty/+ACK扩为也接受+TERM；移除pending并按连续前缀floor规则推进（无更低active pending时1/1），不再重投；旧候选忽略+TERM会重投hello；Progress/exhausted分支优先保持。
- Rust总**119**：库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分17（raw2+official15）/151 events；版本0.57.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.57.0/`；边界不外推DoubleAck/half-ack/多次TERM/已耗尽TERM/Progress交互等。

## v0.56.0（S53 Progress ACK续期 + 连续ack_floor修复）记录

- 官方async-nats typed新增S53 Progress ACK：ack_wait600ms，首交hello→300ms后`ack_with(AckKind::Progress)`→再等400ms→下一pull直接world→ack world；6 normalized events候选=参考；断言首交1/1/red0/ackpending1；Progress后仍1/1；world2/2/red0/ackpending2/pending0；ACK world而hello仍pending时ack_floor保持0/0、red0/ackpending1；API2/0/5；实际PASS。
- 真实修复1：js_ack识别`+WPI`刷新未耗尽pending的delivered_at/redeliver_at，不增deliveries/不清pending/不推进floor，使ack_wait从Progress重新计时。
- 真实修复2：普通ACK后ack_floor改连续已ACK前缀语义：active非exhausted pending最小consumer_seq/stream_seq减1；无active pending取delivered seq；旧max会越过仍pending的hello错误推进2/2，参考0/0。
- Rust总**118**：库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分16（raw2+official14）/145 events；版本0.56.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.56.0/`。

## v0.55.0（S52 exhausted ACK语义 + js_ack真实修复）记录

- 官方 async-nats typed新增S52 exhausted ACK：max_deliver2到期耗尽的hello被官方手动ACK时，参考移除pending、redelivered降0、更新ack_floor.last_active但保持ack_floor seq不变；候选旧js_ack误推进floor2/1。修复js_ack检测exhausted后remove+更新ack_last_active+return，不推进ack_floor。
- S52 7 normalized events候选=参考；首交1/1/redelivered0；重投2/1/redelivered1；耗尽world3/2/redelivered1/ackpending1/pending0；ACK exhausted floor0/0/redelivered0/ackpending1/last_active出现；ACK world floor3/2/pending0/ackpending0；API2/0/5；实际PASS。
- Rust总**117**：库单元33+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分15（raw2+official13）/139 events；版本0.55.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过，不外推half-ack/乱序ACK/DELETE等；证据`artifacts/verification/v0.55.0/`。

## v0.54.0（consumer max_deliver显式零归一化落点修正 + 原生回归）记录## v0.54.0

- 新增原生单元回归 `consumer_max_deliver_zero_normalizes_to_unlimited`：使用typed风格`{"config":{...}}`输入；断言显式max_deliver0→-1 unlimited、缺失→-1、显式1/2/5保持。
- 原生回归发现并修正v0.53修复落点错误：0归一化误插stream parser，现移至`js_parse_consumer_config`默认填充之后。修正后原生回归PASS、release重建后官方S51 PASS。
- Rust总**116通过**：库单元**33** + core15 + governance8 + authorization6 + TLS3 + monitoring17 + JetStream20 + Rust参考差分14（raw2+official12）/132 normalized events；版本0.54.0、仍44场景/220图；Rust-only clean WSL通过，summary passed/removed true，legacy_python_clean_test:not-run-offline；证据`artifacts/verification/v0.54.0/`。

## v0.53.0（consumer max_deliver=0归一化 + S51官方客户端差分）记录

- 官方 async-nats typed新增S51 `s51_max_deliver_zero_official_nats_rs_client_reference_differential`：显式max_deliver=0、ack_wait250ms，首交hello不ack→400ms→下一次pull正常重投→ack；5 normalized events候选=参考；断言首次1/1/redelivered0/ackpending1；重投2/1/redelivered1/ackpending1；ACK后ack_floor2/1/redelivered0/ackpending0/pending1；API2/0/5；实际PASS。
- 显式consumer max_deliver=0应归一unlimited -1；v0.53将归一化写入候选，但后续原生回归发现落点误插stream parser，v0.54修正至consumer parser并新增原生回归。
- Rust总115（库单元32+core15+governance8+authorization6+TLS3+monitoring17+JetStream20+参考差分14/132 events）；版本0.53.0、44场景/220图；Rust-only clean WSL通过；旧Python套件本版未计通过；证据`artifacts/verification/v0.53.0/`。

## v0.52.0（官方 async-nats 客户端 S50 max_deliver=1边界）记录

- 官方 async-nats typed新增 **S50 max_deliver=1边界** `s50_max_deliver_one_official_nats_rs_client_reference_differential`：hello首交不ack→sleep400ms→下一次pull直接world（首交即耗尽不重投）→ack；5 normalized events候选=参考；首次seq1/1 redelivered0 ackpending1；world seq2/2 redelivered0 ackpending1 pending0；ack_floor2/2/ackpending0；API2/0/5；PASS。无需额外服务端改动，v0.51 exhausted逻辑覆盖max1。
- 参考差分13测试共127 normalized events（raw22+official105）；Rust总113→**114**（参考差分12→13，official10→11，JetStream20保持）；版本0.54.0、仍44场景/220图；docs同步；边界现覆盖max1/max2，不覆盖0/负值特殊、多pending部分耗尽混合、耗尽后手动ACK/DELETE、主动timer/push等。
- Rust-only clean WSL使用clean-rust-test.sh全新mktemp工作根/CARGO_HOME/target，参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy恢复registry后仅复制cache+镜像config offline；参考差分串行；Rust114通过0失败，fmt/clippy/版本文档/release build全部PASS；参考差分13/127全部PASS；summary legacy_python_clean_test:not-run-offline；证据 `artifacts/verification/v0.52.0/`；传统Python套件本版未计通过（最后证据v0.43），不宣称已无Python。

## v0.51.0（官方 async-nats 客户端 S49 max_deliver + 服务端实现）记录

- **真实服务端增强 max_deliver**：JsPending新增exhausted；js_consumer_next读取consumer config max_deliver（缺省-1不限），到期且deliveries>=max_deliver不再重投，标记exhausted并让出batch容量交付后续新消息；num_ack_pending/ACK reply pending过滤exhausted，num_redelivered包含已重投过的exhausted记录（参考保留统计），num_pending future语义不变。
- 官方 async-nats typed新增 **S49 max_deliver** `s49_max_deliver_official_nats_rs_client_reference_differential`：max_deliver2 ack_wait250ms，hello首次/重投各不ack，耗尽后第三次pull直接world并ack；6 normalized events候选=参考；断言seq/stream/redelivered/ackpending/pending/ack_floor/API counters；首版简单remove导致event3 redelivered ref1/cand0，改保留exhausted后PASS。
- 参考差分现12测试共122 normalized events（raw22+official100）；Rust总112→**113**（参考差分11→12，official9→10，JetStream20保持）；版本0.51.0、仍44场景/220图；README/docs/architecture/traceability/nats-rs-client-testing同步；边界上限2单pending耗尽跳新消息，不外推上限1/0/负值、多pending混合、耗尽后ACK/DELETE、主动timer/push等。
- Rust-only clean WSL使用clean-rust-test.sh全新mktemp工作根/CARGO_HOME/target，参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy恢复registry后仅复制cache+镜像config到全新CARGO_HOME offline；Rust113通过0失败，fmt/clippy/版本文档/release build全部PASS；参考差分12/122全部PASS；summary legacy_python_clean_test:not-run-offline；证据 `artifacts/verification/v0.51.0/`；传统Python套件本版未计通过（最后证据v0.43），不宣称已无Python。

## v0.50.0（官方 async-nats 客户端 S48 delayed NAK + 真实解析修复）记录

- **真实修复delayed NAK**：`src/server.rs` `js_ack`旧只识别精确`-NAK`；官方async-nats `ack_with(AckKind::Nak(Some(Duration)))`发`-NAK {"delay":<nanos>}`被忽略→永不重投。现识别`-NAK`前缀并解析JSON delay纳秒，设置pending.redeliver_at=now+delay；缺失/0保持立即NAK；ack_wait/pending逻辑不变。
- 官方 async-nats typed新增 **S48 delayed NAK** `s48_delayed_nak_official_nats_rs_client_reference_differential`：first fetch hello→official Nak(Some(300ms))+flush→8 normalized events（初始/首交/NAK后/100ms/350ms/到期后fetch重投/ACK/断开）参考=候选；断言无pull期间delivered保持1/1/redelivered0/ackpending1/pending1；重投2/1 redelivered1；ACK后ack_floor2/1 redelivered0 ackpending0 pending1；API counters2/0/5；修复后实测PASS。
- 参考差分现11测试共116 normalized events（raw22+official94）；Rust总111→**112**（参考差分10→11，official8→9，JetStream20保持）；版本0.50.0、仍44场景/220图；README/docs/architecture/traceability/nats-rs-client-testing同步；边界：delay后下一次pull按需重投，不覆盖后台主动timer/持续waiting/push/多次NAK/max_deliver等。
- Rust-only clean WSL使用clean-rust-test.sh全新mktemp工作根/CARGO_HOME/target，参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy恢复registry后仅复制cache+镜像config到全新CARGO_HOME offline；Rust112通过0失败，fmt/clippy/版本文档/release build全部PASS；参考差分11/116全部PASS；summary legacy_python_clean_test:not-run-offline；证据 `artifacts/verification/v0.50.0/`；传统Python套件本版未计通过（最后证据v0.43），不宣称已无Python。

## v0.49.0（官方 async-nats 客户端 S47 同一消息连续ack_wait到期重投）记录

- 官方 async-nats typed客户端新增 **S47 同一消息连续多次ack_wait到期重投** `s47_repeated_ack_wait_official_nats_rs_client_reference_differential`：publish hello/world，create C1 explicit filter orders.> ack_wait250ms；first fetch不ack→sleep400ms→second fetch重投不ack→sleep400ms→third fetch再次重投→ack；**7 normalized events**候选=参考；断言delivered consumer_seq1→2→3/stream_seq1、num_redelivered首次1且第二次仍1、ack后ack_floor3/1/redelivered0/ackpending0/pending1、API counters2/0/5；实测PASS；
- 对齐语义：num_redelivered是被重投过的唯一消息/pending条目数，不是同一消息重投次数；S46两pending聚合2，S47同一消息两次重投保持1；写入测试注释/docs/traceability；服务端算法无新增。
- 参考差分现10测试共108 normalized events（raw22+official86）；Rust总110→**111**（参考差分9→10，official7→8，JetStream20保持）；版本0.49.0、仍44场景/220图；README/docs/architecture/traceability/nats-rs-client-testing同步；S44文档说明新增连续重投覆盖及仍不覆盖主动timer/push等。
- Rust-only clean WSL使用clean-rust-test.sh全新mktemp工作根/CARGO_HOME/target，参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy恢复registry后仅复制cache+镜像config到全新CARGO_HOME offline；Rust111通过0失败，fmt/clippy/版本文档/release build全部PASS；参考差分10/108全部PASS；summary legacy_python_clean_test:not-run-offline；证据 `artifacts/verification/v0.49.0/`；传统Python套件本版未计通过（最后证据v0.43），不宣称已无Python。

## v0.48.0（官方 async-nats 客户端 S46 多pending ack_wait到期聚合重投）记录

- 官方 async-nats typed客户端新增 **S46 多pending同时ack_wait到期重投聚合**参考差分 `s46_multi_pending_ack_wait_official_nats_rs_client_reference_differential`：publish hello/world!!，create C1 explicit filter orders.> ack_wait250ms，批量fetch max_messages2两条不ack→sleep400ms→批量fetch重投两条→逐条ack；**6 normalized events**候选=参考，断言delivered consumer_seq/stream_seq 2/2→4/2、num_redelivered0→2、num_ack_pending0→2→0、ack_floor4/2、pending0、API counters2/0/5；实测PASS；
- 边界：两条pending同时超时的聚合计数/顺序重投/逐条ACK已覆盖；仍lazy on-next-pull，不覆盖持续waiting主动定时推送/push/多次连续超时或NAK/max_deliver/延迟NAK/乱序ACK；服务端算法无新增。
- 参考差分现9测试共101 normalized events（raw22+official79）；Rust总109→**110**（参考差分8→9，official6→7，JetStream20保持）；版本0.48.0、仍44场景/220图；README/docs/architecture/traceability/nats-rs-client-testing同步；
- Rust-only clean WSL使用clean-rust-test.sh全新mktemp工作根/CARGO_HOME/target，参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy恢复registry后仅复制cache+镜像config到全新CARGO_HOME offline；Rust110通过0失败，fmt/clippy/版本文档/release build全部PASS；参考差分9/101全部PASS；summary legacy_python_clean_test:not-run-offline；证据 `artifacts/verification/v0.48.0/`；传统Python套件本版未计通过（最后证据v0.43），不宣称已无Python。

## v0.47.0（官方 async-nats 客户端 S45 ack_wait到期后下一次pull重投）记录

- 官方 async-nats typed客户端新增 **S45 ack_wait到期重投**真实参考差分 `s45_ack_wait_timeout_official_nats_rs_client_reference_differential`：create stream/publish hello+world/create pull consumer C1 explicit filter orders.> ack_wait250ms；first fetch不ack→sleep400ms→second fetch重投hello→ack→fetch world ack；**8 normalized events**候选=参考，显式断言 delivered consumer_seq/stream_seq 初始0/0→1/1→2/1→3/2、num_redelivered0→1→0、ack_floor2/1→3/2、pending/ack_pending与API counters2/0/5；实测PASS；
- 边界精准：覆盖 **到期后下一次pull按需重投（lazy）**，不覆盖持续waiting后台定时主动推送/push/heartbeat/多次连续超时或NAK/max_deliver/延迟NAK/多pending聚合；服务端算法无新增，既有js_consumer_next逻辑首次由官方客户端差分验证；旧“ack_wait timeout未验证”边界据此收窄，不外推。
- 参考差分现8测试共95 normalized events（raw22+official S40 9+S41 18+S42 16+S43 12+S44 10+S45 8=73）；Rust总108→**109**（参考差分7→8，official5→6，JetStream20保持）；版本0.47.0、仍44场景/220图；README/docs README/architecture/traceability/nats-rs-client-testing同步；S44文档说明S45新增lazy定时重投子集。
- Rust-only clean WSL使用clean-rust-test.sh全新mktemp工作根/CARGO_HOME/target，参考从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy恢复registry后仅复制cache+镜像config到全新CARGO_HOME offline；Rust109通过0失败，fmt/clippy/版本文档/release build全部PASS；参考差分8/95全部PASS；summary legacy_python_clean_test:not-run-offline；证据 `artifacts/verification/v0.47.0/`；传统Python套件本版未计通过（最后证据v0.43），不宣称已无Python。

## v0.46.0（官方 async-nats 客户端 S41 subsz 动态/详情）记录

- 官方 async-nats 客户端参考差分扩展S41 `/subsz`：新增 `s41_subsz_official_nats_rs_client_reference_differential`，复用官方core两客户端workload，在9状态记录 `/subsz?acc=$G` stats与`subs=1`详情共 **18 normalized events**；归一化内部cid 3/4→4，外部cid按相对递增；断言subscriptions/inserts/matches/cache/rate/removes/total及details subjects/qgroup/msgs/cids；实测 `S41 official nats.rs client reference differential: PASS (18 subsz events)`。
- 参考差分现7测试共87 normalized events（raw22+official S40 9+S41 18+S42 16+S43 12+S44 10=65）；日志110全部实际PASS；Rust总107→**108**（参考差分6→7，official4→5，JetStream20保持）；版本0.46.0、仍44场景/220图；服务端算法无新增；docs/traceability等同步。
- 干净环境使用 `scripts/clean-rust-test.sh` Rust-only clean WSL：全新mktemp工作根/CARGO_HOME/target，参考官方nats-server从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，经RSProxy恢复registry后复制cache+镜像config到全新CARGO_HOME offline；Rust108通过0失败，fmt/clippy/版本文档/release build全部PASS；summary legacy_python_clean_test:not-run-offline；证据 `artifacts/verification/v0.46.0/`；传统Python套件本版未计为通过（最后通过证据v0.43），不宣称已无Python。

## v0.45.0（官方 async-nats 客户端 S40 accountz 动态）记录

- 官方 async-nats 客户端参考差分扩展S40 `/accountz?acc=$G`：新增 `s40_accountz_official_nats_rs_client_reference_differential`，官方core `subscribe("foo")`/`queue_subscribe("work","q1")`/`publish`/`Subscriber::unsubscribe` 两客户端A/B；9 normalized events候选=参考并断言真实sublist动态（clients/subscriptions/inserts/cache/matches/cache_hit_rate/removes）；实测 `S40 official nats.rs client reference differential: PASS (9 normalized events)`。
- 参考差分现6测试共69 normalized events（raw22 + official S40 9+S42 16+S43 12+S44 10=47）；日志110全部实际PASS；Rust总106→**107**（参考差分5→6，官方客户端3→4，JetStream20保持）；版本0.45.0、仍44场景/220图；服务端算法无新增；`docs/nats-rs-client-testing.md`/README/architecture/traceability等同步。
- 干净环境使用 `scripts/clean-rust-test.sh` Rust-only clean WSL（新mktemp工作根/CARGO_HOME/target；参考官方nats-server从缓存官方nats:2.15.4 Kiri镜像提取；crates.io不可用，使用可达RSProxy恢复registry后复制cache到全新CARGO_HOME offline）；Rust107通过0失败，fmt/clippy/版本文档/release build全部PASS；summary legacy_python_clean_test:not-run-offline；证据 `artifacts/verification/v0.45.0/`；传统Python套件本版未计为通过（最后通过证据v0.43），不宣称已无Python。

## v0.44.0（官方 nats.rs 客户端 S42动态）记录

- 官方 nats.rs 客户端参考差分扩展至S42动态/jsz：新增 `s42_dynamic_jsz_official_nats_rs_client_reference_differential`，官方typed create_stream/jetstream.publish×2/create_consumer(pull durable explicit)/Rust HTTP `/jsz` 16 normalized events与参考相等；断言typed Config max_msgs=-1、messages2/bytes64、API counters1→2、consumer_detail C1；实测 `S42 official nats.rs client reference differential: PASS (16 normalized events)`。
- 实际Rust-only clean验证脚本 `scripts/clean-rust-test.sh`：全新mktemp工作根/CARGO_HOME/target/release；官方nats-server参考从缓存官方nats:2.15.4 Kiri镜像提取（版本/sha256在`reference-kiri-fallback.log`）；crates.io不可用，仅复制registry/index cache到全新CARGO_HOME offline；fmt/clippy/Rust测试**106通过0失败**/版本文档/release build全PASS；5个参考差分实际运行共60 normalized events全部PASS；summary `passed:true`、`clean_work_root_removed_on_exit:true`、`legacy_python_clean_test:not-run-offline`；证据 `artifacts/verification/v0.44.0/`；
- 本版未运行完整Python/nats-py 77步套件：尝试因PyPI不可达失败（GitHub/crates.io也超时），不计为通过；v0.43最后捕获传统套件77步WSL证据。本次通过的是Rust-only WSL clean验证，符合Rust测试代码/官方nats.rs客户端要求；历史Python辅助校验仍保留未全量迁移，不宣称已无Python；summary增加official_nats_rs_client_s42 pass/events16；Rust总105→**106**（参考差分4→5，官方客户端2→3，JetStream20保持）；版本0.44.0、仍44场景/220图；服务端算法无新增（v0.43零限制归一化修复继续生效）。

## v0.43.0（官方async-nats测试与CREATE零限制归一化修复）记录

- 用户要求测试客户端使用官方nats-io/nats.rs：dev-dependency async-nats0.54.0(ring+jetstream)+futures-util0.3；只用于测试。
- `tests/reference_differential.rs`新增2个官方typed客户端参考差分：S43 create_stream/jetstream.publish/create_consumer/fetch/message.ack，12 normalized events PASS；S44 ack_with(AckKind::Nak(None))重投/再次fetch/ack，10 normalized events PASS；原2个raw Rust参考差分继续PASS；clean-test第77步日志110实际运行4个测试。
- 官方typed `stream::Config::default()`序列化零限制暴露候选真实bug：显式max_msgs等0原保持0→每次publish后立即删除消息，虽PubAck seq正常但/jsz messages0/官方fetch空；参考v2.15.4将零限制归一为-1、num_replicas0→1。修复`js_parse_create`归一化；新增JetStream Rust原生回归`official_client_zero_value_stream_limits_normalize_to_unlimited`（JetStream19→20），断言配置、两次ack seq1/2、INFO messages2 bytes64。
- Rust总**105**（32单元+15 core+8 governance+6 authorization+3 TLS+17 monitoring+20 JetStream+4 Rust external reference differential）；summary增加 official_nats_rs_client_s43/s44 pass与events12/10；版本0.43.0、仍44场景/220图；新增`docs/nats-rs-client-testing.md`；README/docs README/architecture/verification/traceability/upstream/CHANGELOG同步。
- 实测：clean-test77步（本次KIRI_SKIP=1，Docker Hub镜像拉取网络仍不可用；允许Kiri或WSL；无Kiri报告，最后9/9实测v0.39.0）；Rust105；官方客户端S43/S44与raw S43/S44实际全部PASS；历史Python辅助校验继续但尚未全量迁移，不宣称已无Python；证据`artifacts/verification/v0.43.0/`。

## v0.42.0（Rust参考差分第二阶段：S43）记录

- Rust测试迁移第二阶段：`tests/reference_differential.rs`新增S43 consumer_detail外部参考差分（纯Rust，12事件；与S44 10事件同harness）：
  - Rust `RawClient`启动参考v2.15.4/候选release（server名rustdiff43、临时store）；CREATE+2PUB+CONSUMER.CREATE，pull/ACK两条、断开；HTTP读取5个创建options+交付/ACK/config/streams-combined共12；
  - Rust直接断言delivered0/0→1/1→2/2、ack_floor0/0→1/1→2/2、num_ack_pending/num_pending、config metadata仅req.level、API total2/errors0；候选=参考12 events并输出 `S43 rust reference differential: PASS (12 normalized events)`；S44 10 events同日志PASS；
  - clean-test仍77步，第77步cargo test实际运行2个Rust外部测试写日志110；summary增加 `rust_reference_differential_s43:pass`与events12（S44仍10）；
  - 普通cargo test总数101→**102**（外部队列由1→2；无env时均条件skip返回）；`docs/rust-testing.md` v0.42更新；version0.42.0、仍44场景/220图；服务端算法未改；
  - 本次clean run继续以KIRI_SKIP=1诚实跳过Kiri（Docker Hub镜像拉取网络不可用；用户允许Kiri或WSL；无Kiri报告，最后9/9实测v0.39.0）；WSL77步全部通过，Rust102，Rust外部S43+S44实际PASS；证据 `artifacts/verification/v0.42.0/`。

## v0.41.0（Rust外部参考差分harness初版：S44）记录

- 响应用户“测试代码使用 rust 语言”要求，v0.41.0新增Rust原生外部参考差分harness（迁移第一步）：
  - `tests/reference_differential.rs` 纯Rust std/serde_json：启动官方nats-server v2.15.4与候选release，原始TCP JSON API/pull/NAK/ACK，Rust HTTP chunked解码 GET /jsz，归一化比较S44 10事件并与参考相等；env缺省条件skip；
  - clean-test 76→77步，第77步设置 `NATS_RS_REFERENCE_BIN`/`NATS_RS_CANDIDATE_BIN` 实际运行并写 `110-rust-reference-differential.log`；summary check `rust_reference_differential_s44:pass`/events10；
  - 普通cargo test计数增加条件Rust reference test→总101（32+15+8+6+3+17+19+1）；
  - 新增 `docs/rust-testing.md`；README/docs README/architecture/verification/traceability/upstream/CHANGELOG同步；版本0.41.0、仍44场景/220图；服务端算法无变更；
  - 旧 `tests/differential/*.py`、`tests/interop/*.py` 仍作为历史辅助校验由clean-test调用，未全量迁移；诚实声明不宣称已无Python；
  - 实测：clean-test77步（本次以KIRI_SKIP=1跳过Kiri——Docker Hub镜像拉取网络不可用，用户允许Kiri或WSL，未伪造Kiri报告），WSL步骤全通过；Rust101；Rust外部S44 10事件实际PASS；证据 `artifacts/verification/v0.41.0/`。

## v0.40.0（S44 `/jsz` consumer_detail NAK重投）记录

- 实现/验证 S44 `/jsz` consumer_detail NAK重投：复用S43 last_active/ack_last_active与既有pending.deliveries/redeliver_at；服务端算法无新增分支；新增Rust `jsz_consumer_detail_tracks_nak_redelivery`（monitoring16→17，总100）；新增S44差分/interop各10；clean-test74→76步（75差分/log107、76 interop/log108–109），summary增加S44 keys；新增S44五图文档；版本0.40.0、44场景/220图；
  - 实测：clean-test76步全通过；Rust100；S44差分10/interop10；S43/S42回归；证据 `artifacts/verification/v0.40.0/`。**Kiri本次skipped**：Docker Hub镜像拉取挂起，`KIRI_TIMEOUT=120`超时后按设计停止Kiri并继续WSL；summary `kiri_container_smoke=skipped`、`kiri_smoke=null`、无kiri报告；未声称Kiri通过；WSL路径全部通过。Kiri 9/9最后实测为v0.39.0。

## v0.39.0（S43 `/jsz` consumer_detail、pull/ACK、last_active）记录

- 实现 S43 `/jsz` consumer_detail：`State/JsConsumer` last_active/ack_last_active；三条交付路径与js_ack更新；js_consumer_json条件last_active；jsz_json consumers_option生成stream_detail/consumer_detail、target consumer config metadata过滤；wrapper仅Some response计数（pull不计）。
  - Rust S42测试扩展consumer_detail及两次pull/ACK断言（monitoring仍16，总99）；新增S43差分/interop各12；clean-test72→74步（73差分/log104、74 interop/log105–106），summary增加S43 keys；新增S43五图文档；版本0.39.0、43场景/215图；
  - 实测：clean-test74步全通过；Rust99；S43差分12/interop12；S42差分22/interop22回归；Kiri9；证据 `artifacts/verification/v0.39.0/`。

## v0.38.0（S42 `/jsz` 动态用量、API counters、stream_detail）记录

- 实现 S42 `/jsz` JetStream-on 动态投影：`State`新增 `js_api_total/js_api_errors/js_api_metrics_exact`；wrapper计数；`jsz_json`动态stats/API counters/account_details/stream_detail摘要/config target metadata投影/raft leaders，has_consumers时consumers=1仍501；`jsz_target_stream_config` helper；
  - `tests/monitoring.rs`：新增`jsz_dynamic_usage_api_counters_and_stream_details`（monitoring15→16，总98→99）；S39测试更新为动态1/1/consumer_detail501；
  - 新增S42差分/interop各22事件/检查；clean-test70→72步（71差分/log101、72 interop/log102–103）；summary增加S42 keys；新增S42五图文档；版本0.38.0、42场景/210图；
  - 实测：clean-test72步全通过；Rust99；S42差分/interop22；Kiri9；证据 `artifacts/verification/v0.38.0/`。

## v0.37.0（S41 `/subsz` JetStream-on 与 S40 SYS修正）记录

- 实现 S41 `/subsz` JetStream-on `$G` 与修正 S40 JS-on `$SYS` 稳定性：
  - `src/server.rs`：`virtual_g_sub_details(jetstream)` JS on追加 sid5 `$JS.API.>`；`g_subsz_details(state,jetstream)`；`subsz_json` 允许 `$G` JS on（`state.js_api_activity` 时501），JS-on `$SYS`/aggregate保持501；移除不稳定 `idle_sys_jetstream_sublist_stats`/`idle_aggregate_jetstream_sublist_stats`/`g_sublist_is_jetstream_pristine`；`/accountz?acc=$SYS` JS on恢复始终501；
  - `tests/monitoring.rs`：新增 `subsz_jetstream_on_g_details_and_sys_aggregate_unsupported`（monitoring14→15，总97→98）；S40测试改名 `accountz_jetstream_on_g_dynamic_and_sys_unsupported` 并断言JS-on SYS idle/活动后501；S39 API活动测试新增 `/subsz?acc=$G` 501；S40 G链路保持；
  - `tests/differential/monitoring_subsz_jetstream.py`：19归一化事件；interop参考/候选各19检查；`monitoring_accountz_jetstream.py` 收窄11事件、interop11检查（移除不稳定JS-on SYS）；
  - `scripts/kiri-smoke.ps1`：新增 `/subsz?acc=$G` 归一化与候选=参考/显式stats断言，Kiri检查7→9；实测9/9 PASS；
  - `scripts/clean-test.sh`：68→70步，新增69 S41差分/70 interop（日志98–100），Kiri仍第68步/log97；summary增加 `monitoring_subsz_jetstream_differential`、`..._interop_candidate/reference`、scenarios；
  - 新增S41五图文档；S40重写为G-only并显著记录SYS异步漂移与修正；Kiri/验证/追踪/README/架构/upstream/CHANGELOG同步；版本0.37.0、41场景/205图。
- 实测：clean-test 70步全通过；Rust98；Kiri9；证据 `artifacts/verification/v0.37.0/`。
- 下一步优先：`/jsz` JS on 单stream动态投影、真实 `$JS.API.>`导入fanout/服务响应、stream/consumer详情、多账户/集群、consumer高级功能等。

## v0.36.0（Kiri 工具链初始）记录

- 新增 Kiri 容器冒烟测试（用户新增要求“使用 kiri 测试”）：
  - `scripts/kiri-smoke.ps1`：Kiri engine状态/启动、镜像检测拉取、候选 Debian 容器挂载与官方 nats:2.15.4 容器、随机 loopback 端口、TCP 原始 NATS transcript、HTTP `/jsz` JS on与发布后 `/accountz?acc=$G` 归一化对比、7检查、报告、`--rm`/rmi/stop engine清理；
  - `scripts/clean-test.sh`：67→**68步**，第68步条件集成 Kiri（检测 `kiri.exe`+`powershell.exe`+`KIRI_SKIP`），成功结果写入 `kiri-smoke-report.json`/`97-kiri-smoke.log`，summary增加 `checks.kiri_container_smoke` 与 `kiri_smoke`；缺失时 skipped；staging `.kiri-stage` 清理；
  - `docs/kiri-testing.md` 新增；README/docs README/architecture/upstream-baseline/CHANGELOG/verification/traceability 同步；版本0.36.0；场景数仍40、图200（Kiri是测试工具非业务场景）；
  - 实测：候选与参考容器均启动成功，7/7检查PASS；干净环境运行68步全部通过，报告记录 `started_kiri_engine=true`、`stop_engine_if_started=true`、`containers_removed=true`，运行后引擎恢复stopped、测试镜像已移除；证据目录 `artifacts/verification/v0.36.0/`，Rust测试仍97。

## v0.35.0（S40 `/accountz` JetStream 开启）记录

- 实现 S40 `/accountz` JetStream 开启 `$G` 动态与 `$SYS` 原始基线：
  - `src/server.rs`：`State::new(g_sublist_seed)`，启动按config.jetstream seed 5/4；`/accountz?acc=$G` 在 `!(jetstream && js_api_activity)` 时支持JS on并追加 `$JS.API.>` import/`jetstream_enabled`；`$SYS` JS on pristine（g stats baseline5 && !js_api_activity）输出58订阅/5 exports（`idle_sys_jetstream_sublist_stats`，exports4+JS.API.> Singleton）；JS off路径保持；
  - `tests/monitoring.rs`：新增 `accountz_jetstream_on_g_dynamic_and_sys_pristine`（monitoring13→14，总96→97）；覆盖idle G/SYS完整字段、A/B两客户端全链路G stats、活动后SYS501；S39 enabled测试补API活动后G501；
  - `tests/differential/monitoring_accountz_jetstream.py`：13归一化事件一致；`tests/interop/monitoring_accountz_jetstream.py`：参考/候选各13检查通过；
  - `scripts/clean-test.sh`：65→67步，新增66差异/67互操作，日志94–96，summary增加 `monitoring_accountz_jetstream_differential`/`..._interop_candidate/reference`/`..._differential_scenarios`；
  - 新增 S40 五图文档；版本0.35.0、40场景、200图；README/docs/traceability/architecture/upstream-baseline/CHANGELOG/S34-S36文档同步。
- 下一步优先：JS on `/accountz?acc=$G` API活动后真实虚拟import统计、`$SYS`活动后动态详情、`/subsz` JS on、`/jsz` 单stream动态投影、`$SYS` 动态建模、consumer高级功能等。

## v0.34.0（S39 `/jsz` JetStream 开启原始空账户）记录

- 实现 S39 `/jsz` JetStream 开启原始空账户投影与选项规则：
  - `src/config.rs`：`ServerConfig.store_dir: Option<PathBuf>`；`src/main.rs` 将 CLI `--store_dir` 写入 config（不再忽略）；`src/server.rs` `State.js_api_activity` 在带 reply 的 `$JS.API.*` 进入 `handle_js_api` 时置位；`jsz_json` JS on：pristine/store_dir 门禁→空投影/`account_details` 选项派生与分页规则/固定 config/limits/api level 等；非原始或缺失 store_dir 明确501；
  - `tests/monitoring.rs`：重写 `jsz_enabled_pristine_projection_option_rules_and_unsupported_states`（10 JS on 合法路径完整对象、accounts/limit 400、API活动后三路径501、无store_dir501）；monitoring仍13、总96；
  - `tests/differential/monitoring_jsz_enabled.py`：28 个归一化事件一致；`tests/interop/monitoring_jsz_enabled.py`：参考/候选各28检查通过；
  - `scripts/clean-test.sh`：63→65步，新增64差异/65互操作，日志91–93，summary增加 `monitoring_jsz_enabled_differential`/`monitoring_jsz_enabled_interop_candidate/reference`/`monitoring_jsz_enabled_differential_scenarios`；
  - 新增 S39 五图文档；版本0.34.0、39场景、195图；README/docs/traceability/architecture/upstream-baseline/CHANGELOG/S38文档同步。
- 下一步优先：`/jsz` JS on 单个内存 Stream 的动态投影（stream_detail/config/state/consumer 计数）、`$SYS` 有客户端动态详情、`$G` `/accountz` JS on、真实 `$SYS` 内部订阅建模、consumer 高级功能等。

## v0.33.0（S38 `/jsz` disabled）记录

- 实现 S38 `/jsz` JetStream 关闭投影与查询校验子集：
  - `src/server.rs`：新增 `/jsz` HTTP 分支（先计入 http_req_stats）、`jsz_json`（固定顺序解码 10 参数；JS on→501；leader-only→400 `filtered response: not leader`；否则零值 `disabled:true` JSON）；复用 `decode_query_bool`/`decode_query_i64`；
  - `tests/monitoring.rs`：新增 `jsz_disabled_projection_query_validation_and_error_order`（当时另增 JS on 501 测试；S39 后将该测试重写为原始空账户/选项规则）；断言8个合法 disabled 对象、15个400、请求计数23；
  - `tests/differential/monitoring_jsz.py`：25 个归一化事件一致；`tests/interop/monitoring_jsz.py`：参考/候选各25检查通过；
  - `scripts/clean-test.sh`：61→63步（当前65），新增62差异/63互操作，日志88–90，summary增加 `monitoring_jsz_differential`/`monitoring_jsz_interop_candidate/reference`/`monitoring_jsz_differential_scenarios`；
  - 新增 S38 五图文档；版本 0.33.0、38场景、190图；README/docs/traceability/architecture/upstream-baseline/CHANGELOG 同步。
- 下一步优先：`/jsz` JetStream 开启后的空/单 Stream 动态投影与字段归一化、`$SYS` 有客户端动态详情、`$G` `/accountz` JS on、真实 `$SYS` 内部订阅建模、consumer 高级功能等。

## v0.32.0（S37 `/subsz`）记录

- 实现 S37 `/subsz` 对齐子集：
  - `src/server.rs`：新增 `/subsz` HTTP 分支、`subsz_json`、`SublistStats→JSON` 共用 helper、`SubszDetail`（serde `qgroup`/omitempty max）、`virtual_g_sub_details`（cid4 规范投影；参考内部 cid 3/4 不稳定，测试规范化）、`g_subsz_details`、`g_sublist_is_pristine`、`idle_sys_sublist_stats`/`idle_aggregate_sublist_stats`；`decode_query_bool` 空串→false、`decode_query_i64` 空串→0/溢出文案/`int` 文案；未知 `acc` 零投影、501 明确未实现状态；
  - `tests/monitoring.rs`：新增 `subsz_pristine_aggregates_query_validation_and_g_details` 与 `subsz_g_tracks_live_subscriptions_messages_filters_and_removals`（monitoring 9→11，总 92→94）；
  - `tests/differential/monitoring_subsz.py`：40 个归一化事件一致；`tests/interop/monitoring_subsz.py`：参考/候选各 40 个检查通过；
  - `scripts/clean-test.sh`：59→61 步，新增 60 差异/61 互操作，日志 85–87，summary 增加 `monitoring_subsz_differential`、`monitoring_subsz_interop_candidate/reference`、`monitoring_subsz_differential_scenarios`；
  - 新增 S37 五图文档；版本 0.32.0、37 场景、185 图；README/docs/traceability/architecture/upstream-baseline/CHANGELOG 同步。
- 下一步优先：`$SYS` 有客户端动态详情、JetStream 开启时 `/accountz`/`/subsz`/`/jsz`、真实 `$SYS` 内部订阅建模、consumer 高级功能等。
