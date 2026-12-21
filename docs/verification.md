# 验证方法与 v0.31.0 结果

验证日期：2026-12-21（Asia/Shanghai）。基线：`nats-server v2.15.4`，
提交 `0045630c9d65e23d6173642b071d4c5d78d0de87`。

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

环境见 [clean-environment.txt](../artifacts/verification/v0.31.0/clean-environment.txt)：
Ubuntu 22.04、rustc/cargo 1.100.1、Python 3.10.12、OpenSSL 3.0.2、git 2.34.1、nats-py 2.17.0。

## 一键复现

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

`ARTIFACT_DIR=/path` 覆盖报告目录（默认 `artifacts/verification/v0.31.0/`），
`KEEP_WORK=1` 保留临时根目录。

## 实际结果（干净环境运行）

脚本共 59 步；结果与 [summary.json](../artifacts/verification/v0.31.0/summary.json) 的 `checks` 对应：

| 检查 | 期望结果 | 证据 |
|---|---|---|
| 官方二进制校验 | tar.gz SHA-256 `OK` | [reference-checksum.log](../artifacts/verification/v0.31.0/reference-checksum.log) |
| 代码格式/静态检查/Release | fmt、clippy `-D warnings`、release build 通过 | `01-`/`02-`/`04-` 日志 |
| Rust 测试 | 32 单元 + 15 core + 8 governance + 6 authorization + 3 TLS + 9 monitoring + 19 JetStream = **92 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.31.0/03-cargo-test.log) |
| 版本/图同步 | 产物 `0.31.0`、目标 `2.15.4`、36 场景、180 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.31.0/05-version-check.log) |
| 核心/治理/授权/TLS/monitoring 差分 | core 164+13；governance 92；authorization 129；TLS 30；monitoring 11 事件一致 | `06-` 至 `10-` 日志及 report JSON |
| JetStream 差分 | S13 14；S14 9；S15 11；S16 7；S17 9；S18 14；S19 7；S20 16；S21 22；S22 8；S23 6；S24 11；S25 3；S26 14；S27 22；S28 10 事件一致 | `11-` 至 `26-` 日志及对应 report |
| healthz / no_auth_user / topology / accountz / connz auth 差分 | 36 / 11 / 7 / 3 / 5 个归一化事件一致 | `67-`,`70-`,`73-`,`76-`,`79-` 日志及对应 report |
| accountz detail 与动态 sublist 差分 | S34-S36 **22 个归一化事件一致**：原空闲 `$G/$SYS` 各两路径 4 条 + 已订阅未发布 `$G` 两条 + 发布后的 8 个动态状态各两条（共 16 条）；server_id/now/update_time 归一化，imports 按 (to,subject) 排序、exports 按 subject 排序；`sublist_stats` 的 8 个字段完整比较 | [82-monitoring-accountz-detail-differential.log](../artifacts/verification/v0.31.0/82-monitoring-accountz-detail-differential.log)、[monitoring-accountz-detail-report.json](../artifacts/verification/v0.31.0/monitoring-accountz-detail-report.json) |
| nats-py 互操作 | 25 套官方 nats-py 2.17.0 核心/治理/授权/TLS/JetStream/HTTP-only 场景在参考与候选均通过 | 各 `interop-*.json` 与 `27-` 至 `81-` 日志 |
| HTTP accountz detail 与动态 sublist 互操作 | 参考/候选均通过 **13 个检查**：4 个空闲 `$G/$SYS` 详情、1 个 subscribed-before-publish、8 个动态状态（发布一次、同客户端 L1 命中、第二客户端共享缓存命中、无兴趣空缓存、订阅后刷新、插入后再次发布、UNSUB 后失效、断开 RemoveBatch 清空）；逐项断言 status、Content-Type、client_connections、subscriptions 与完整 sublist_stats | [interop-monitoring-accountz-detail-candidate.json](../artifacts/verification/v0.31.0/interop-monitoring-accountz-detail-candidate.json)、[interop-monitoring-accountz-detail-reference.json](../artifacts/verification/v0.31.0/interop-monitoring-accountz-detail-reference.json) |

本轮干净环境运行的 `clean-environment.txt` 记录实际被验证的 head 和初始工作区状态；证据只对应该 head。
旧版本证据保留在 `artifacts/verification/v0.1.0/` 至 `v0.30.0/`，不覆盖、不改写。

## “一致”的可验证含义（含明确未对齐项）

- S34–S36 已对齐范围：**JetStream 关闭、默认单账户 `$G`、单节点内存路径** 的 `/accountz?acc=$G`（含 `include_unused=true`）：
  - 空闲无客户端、已连接未订阅、已订阅尚未发布、已发布/多客户端、UNSUB（立即或达上限自动退订）、断开/二次 CONNECT 后均返回 200 JSON；
  - `client_connections` 为当前客户端数；`subscriptions` 与 `sublist_stats.num_subscriptions` 为 4 条默认服务导入加客户端订阅数；
  - `sublist_stats` 的 `num_subscriptions/num_cache/num_inserts/num_removes/num_matches/cache_hit_rate/max_fanout/avg_fanout` 由真实 sublist 状态计算：
    - 合法 miss（包括无兴趣空结果）写入 literal subject front cache，`num_cache` 增加；
    - 缓存命中返回缓存结果并增加 `cache_hits`；同客户端 L1 命中（`in_genid` 未变且 `in_results` 含 subject）绕过 `Account.sl.Match`，不改变账户 matches/hits；
    - `Insert` 增加 count/inserts 并刷新被新过滤器覆盖的缓存结果、递增 genid；字面量 `Remove` 删除精确缓存 key、通配符 `Remove` 删除被覆盖 key，成功移除才增加 removes；
    - 断开/二次 CONNECT 使用批量移除：清空整个账户 front cache 并对每条移除计数，genid 只递增一次；`stats()` 的 max/avg fanout 按 `len(psubs)+len(qsubs)` 遍历缓存计算；
    - `cache_hit_rate = cache_hits / num_matches`，`avg_fanout = fanout 总和 / num_cache`，零值/整值 JSON 形态按 Go 最短表示；
  - `$G` 的四条 imports 是默认配置固定投影（STATZ/INFO/CONNZ×2），`name_tag:"$G"`、`account_name:"$G"`、`update_time` 候选 start_wall，时间字段归一化；
- S34/S35/S36 的图表、追踪矩阵、验证计数与实现/测试保持同步：36 个场景、180 张 Mermaid 图（每场景 5 张，其中 2 张时序图）；Rust 92 通过；差分 22 事件；HTTP interop 13 检查；clean-test 59 步。
- **明确未对齐（不计为一致）**：
  - `$G` 仅在 JetStream 关闭时可用；**JetStream 开启时 `$G` 仍返回 501** `account detail is not supported`（参考 200 动态详情）；
  - `$SYS` 仅支持**空闲无客户端且 JetStream 关闭**的固定投影：is_system true、subscriptions 56、imports 1、exports 4、sublist_stats 56/4/56/0/5/0.2/1/0.75；**有客户端连接或 JetStream 开启时 `$SYS` 仍返回 501**（参考 200 动态详情）；`$SYS` 的 imports/exports/统计是固定投影，不实现真实系统订阅、`$SYS` 服务或动态计数；
  - 账户 sublist front cache 的 **1024 项异步扫描逐出（降到 256）与 `no_sublist_cache` 选项未实现**；`cache.len() > 1024` 的长期压力/逐出后统计不在对齐范围；
  - S36 只覆盖默认 `$G` 普通客户端协议子集；不覆盖多账户、用户级 shadow/响应导入、真实系统服务请求、routes/gateway/leafnode 匹配及集群统计；
  - `/connz?auth=1` 仅覆盖 users/no_auth_user/user+password 来源；token/nkey/JWT/TLS 用户未验证；
  - `/healthz` 仅 Query 布尔/关系校验及默认单账户内存事务子集，不含真实 file store/consumer/leaf/operators 扫描；
  - `/accountz` 默认账户列表顺序参考 Go map 不稳定，测试排序后比较；不比较 pretty 缩进、键顺序或 `httpReqStats`。
- “零误差”只适用于已声明场景、字段与投影；不把局部覆盖外推为全量 1:1。

## 未实现范围（总体目标仍需后续轮次）

1. JetStream/KV：discard_new_per_subject/max_consumers、per-subject bytes/file 占用/压缩/副本；
   overlap 检查；consumer PAUSE/RESUME/GET/RESET/priority/pinned/迁移；ordered consumer 完整
   flow control/heartbeat/重置/重连恢复/inactive GC；KV direct 高级/object store/TTL；
   DIRECT.GET mirror/source/batch；max_deliver/max_ack_pending；file/Raft/集群；后台 TTL timer；
   JetStream 开启时 `/accountz` 动态账户详情与 `/jsz`。
2. 集群拓扑：routes/gateway/leafnode/gossip/路由兴趣/队列权重/离线；非空 topology 监控详情。
3. 传输：TLS allow_non_tls/verify optional/verify_and_map/cipher/curve/pinned certs/OCSP/CRL、
   WebSocket、route/leaf/gateway TLS、客户端出站 TLS、证书热重载。
4. 认证/多租户：nkey/JWT/operator/account resolver、bcrypt、auth callout、多账户、queue-qualified
   权限、allow_responses、权限模板、主题映射、导入导出；no_auth_user 仅 users 子集。
5. 监控：`$G` JetStream on 详情、`$SYS` 有客户端动态详情、`/subsz`、`/jsz`、非空 topology、HTTPS/HTTP auth、
   connz 过滤、系统订阅/Go 运行时统计、真实 file stream 健康扫描、sublist cache 上限与逐出。
6. 配置/运维：完整 NATS 配置语言、CLI、信号控制、日志格式、lame duck。
7. 协议/限流：MQTT、慢消费者/max_pending、账户级限制、写截止时间、Gateway/Leafnode 专有命令。
8. 可观测性：消息 trace、延迟指标、通知主题、`$SYS`、账户统计。
9. 心跳细项：每小时 RTT 重测、DisableShortFirstPing、集群/叶子/Gateway/WebSocket 专用配置。

## 本版本（v0.31.0）记录

- 实现 S36 `/accountz?acc=$G` 发布后的动态 `sublist_stats` 与缓存统计：
  - `src/sublist.rs`：front cache（literal subject → MatchResult）、count/inserts/removes/matches/cache_hits/genid、`Insert` 刷新缓存、`Remove` 字面量/通配符失效、`RemoveBatch` 全清、`stats()` 与 `SublistStats`；新增 3 个单元测试（29→32）。
  - `src/server.rs`：`State::new` 为默认 `$G` 预置 4 条虚拟服务导入计数；`publish_with_responders` 增加客户端 L1 缓存（genid+in_results）路径；`reply_sid` 使用账户 Match；`clear_client_subs` 改批量移除；`/accountz?acc=$G` 在有 PUB 后仍 200，输出真实 sublist stats 与 Go 风格数值；新增 monitoring 测试（8→9，总 92）。
  - 差分 6→22 事件、HTTP interop 5→13 检查，参考/候选均通过；S36 五图文档新增；版本同步至 0.31.0（36 场景、180 图）。
- 已知限制见上节“明确未对齐”及 S36 文档；下一步优先：`$SYS` 有客户端动态详情、JetStream 开启时 `/accountz`/`/jsz`、`/subsz`、call/consumer 高级功能等。
