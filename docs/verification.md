# 验证方法与 v0.30.0 结果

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

环境见 [clean-environment.txt](../artifacts/verification/v0.30.0/clean-environment.txt)：
Ubuntu 22.04、rustc/cargo 1.100.1、Python 3.10.12、OpenSSL 3.0.2、git 2.34.1、nats-py 2.17.0。

## 一键复现

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

`ARTIFACT_DIR=/path` 覆盖报告目录（默认 `artifacts/verification/v0.30.0/`），
`KEEP_WORK=1` 保留临时根目录。

## 实际结果（干净环境运行）

脚本共 59 步；结果与 [summary.json](../artifacts/verification/v0.30.0/summary.json) 的 `checks` 对应：

| 检查 | 期望结果 | 证据 |
|---|---|---|
| 官方二进制校验 | tar.gz SHA-256 `OK` | [reference-checksum.log](../artifacts/verification/v0.30.0/reference-checksum.log) |
| 代码格式/静态检查/Release | fmt、clippy `-D warnings`、release build 通过 | `01-`/`02-`/`04-` 日志 |
| Rust 测试 | 29 单元 + 15 core + 8 governance + 6 authorization + 3 TLS + 8 monitoring + 19 JetStream = **88 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.30.0/03-cargo-test.log) |
| 版本/图同步 | 产物 `0.27.0`、目标 `2.15.4`、35 场景、175 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.30.0/05-version-check.log) |
| 核心/治理/授权/TLS/monitoring 差分 | core 164+13；governance 92；authorization 129；TLS 30；monitoring 11 事件一致 | `06-` 至 `10-` 日志及 report JSON |
| JetStream 差分 | S13 14；S14 9；S15 11；S16 7；S17 9；S18 14；S19 7；S20 16；S21 22；S22 8；S23 6；S24 11；S25 3；S26 14；S27 22；S28 10 事件一致 | `11-` 至 `26-` 日志及对应 report |
| healthz / no_auth_user / topology / accountz / connz auth 差分 | 36 / 11 / 7 / 3 / 5 个归一化事件一致 | `67-`,`70-`,`73-`,`76-`,`79-` 日志及对应 report |
| accountz detail 差分 | S34/S35 **4 个归一化事件一致**：`$G`、`$G&include_unused=true`、`$SYS`、`$SYS&include_unused=true`；server_id/now/update_time 归一化，imports 按(to,subject)排序；空闲 JS-off `$G` detail 完整 JSON（四 imports、sublist_stats 4-0-4-0-0-0-0-0 等）一致 | [82-monitoring-accountz-detail-differential.log](../artifacts/verification/v0.30.0/82-monitoring-accountz-detail-differential.log)、[monitoring-accountz-detail-report.json](../artifacts/verification/v0.30.0/monitoring-accountz-detail-report.json) |
| nats-py 二十五套互操作 | 核心/治理/授权/TLS/JetStream 各套及 no_auth_user/topology/accountz 列表/connz auth 在参考与候选均通过 | 各 `interop-*.json` 与 `27-` 至 `81-` 日志 |
| HTTP accountz idle detail 互操作 | 参考/候选均通过 4 检查：`?acc=$G` 与 `?acc=$G&include_unused=true` 200 application/json；server_id 非空、now/update_time 动态；account_detail 固定值/四条 imports 目的地集合/sublist_stats 一致 | [interop-monitoring-accountz-detail-candidate.json](../artifacts/verification/v0.30.0/interop-monitoring-accountz-detail-candidate.json)、[interop-monitoring-accountz-detail-reference.json](../artifacts/verification/v0.30.0/interop-monitoring-accountz-detail-reference.json) |

旧版本证据保留在 `artifacts/verification/v0.1.0/` 至 `v0.29.0/`。

## “一致”的可验证含义（含明确未对齐项）

- S34 已对齐范围：仅**空闲（无客户端连接）且 JetStream 关闭**时的 `$G` 详情：
  - 200 JSON：`{server_id:<server_id>,now:<now>,system_account:"$SYS",account_detail:{account_name:"$G",
    update_time:<update_time>,expired:false,complete:true,jetstream_enabled:false,
    leafnode_connections:0,client_connections:0,subscriptions:4,imports:[4条],name_tag:"$G",
    sublist_stats:{num_subscriptions4,num_cache0,num_inserts4,num_removes0,num_matches0,
    cache_hit_rate0,max_fanout0,avg_fanout0}}}`；
  - imports 四条为 STATZ/INFO/CONNZ×2，每条 subject/account `$SYS`/to/local_subject/type service/
    invalid false/share(仅 INFO true)/tracking false；参考原始顺序不保证，排序后比较；
  - 差分 2 事件与 HTTP-only interop 2 检查参考/候选均通过。
- **明确未对齐（不计为一致）**：
  - `$G` 有客户端连接或 JetStream 开启时，参考 200 返回动态详情，候选仍 **501**
    `account detail is not supported`；
  - `$SYS` 详情（is_system/exports/56 subscriptions/cache stats 等）候选仍 **501**，参考 200；
  - imports/sublist_stats 是固定投影，不实现真实 `$SYS` 服务或动态计数/export/is_system。
- v0.26 connz auth 仍仅 users/no_auth_user/user+password 来源；token/nkey/JWT/TLS 未验证。
- “零误差”只适用于已声明场景、字段与投影；不把局部覆盖外推为全量 1:1。

## 未实现范围（总体目标仍需后续轮次）

1. JetStream/KV：discard_new_per_subject/max_consumers、per-subject bytes/file 占用/压缩/副本；
   overlap 检查；consumer PAUSE/RESUME/GET/RESET/priority/pinned/迁移；ordered consumer 完整
   flow control/heartbeat/重置/重连恢复/inactive GC；KV direct 高级/object store/TTL；
   DIRECT.GET mirror/source/batch；max_deliver/max_ack_pending；file/Raft/集群；后台 TTL timer。
2. 集群拓扑：routes/gateway/leafnode/gossip/路由兴趣/队列权重/离线；非空 topology 监控详情。
3. 传输：TLS allow_non_tls/verify optional/verify_and_map/cipher/curve/pinned certs/OCSP/CRL、
   WebSocket、route/leaf/gateway TLS、客户端出站 TLS、证书热重载。
4. 认证/多租户：nkey/JWT/operator/account resolver、bcrypt、auth callout、多账户、queue-qualified
   权限、allow_responses、权限模板、主题映射、导入导出；no_auth_user 仅 users 子集。
5. 监控：`$G` 动态/有客户端详情、`$SYS` 详情、`/subsz`、`/jsz`、非空 topology、HTTPS/HTTP auth、
   connz 过滤、系统订阅/Go 运行时统计、真实 file stream 健康扫描。
6. 配置/运维：完整 NATS 配置语言、CLI、信号控制、日志格式、lame duck。
7. 协议/限流：MQTT、慢消费者/max_pending、账户级限制、写截止时间、Gateway/Leafnode 专有命令。
8. 可观测性：消息 trace、延迟指标、通知主题、`$SYS`、账户统计。
9. 心跳细项：每小时 RTT 重测、DisableShortFirstPing、集群/叶子/Gateway/WebSocket 专用配置。

## 本轮记录

- v0.30.0 实现 S34 空闲 JS-off `$G` account detail 子集：固定 account_detail/四 imports/sublist_stats，
  Rust monitoring 7 个测试、差分 2 事件、HTTP-only interop 2 检查全部通过。
- 明确 `$G` 有客户端/JS on 与 `$SYS` 详情仍 501 未实现；imports/统计为固定投影，
  动态字段/顺序归一化比较，详见 S34 文档。


## v0.30.0 增量（S35 idle `$SYS` 详情）

- 新增空闲 JS-off `$SYS` 详情 200：is_system true、exports4（CONNZ/STATZ Streamed，DEBUG.SUBSCRIBERS/USER.INFO Singleton）、imports1（USER.INFO share true）、subscriptions56、sublist_stats 56/4/56/0/5/0.2/1/0.75；差分由 2→4 事件、HTTP interop 由 2→4 检查，Rust monitoring 仍 7、总 Rust 87。
- 明确未对齐仍保留：有客户端连接或 JetStream 开启时 `$G/$SYS` 详情候选 501、参考 200；`$SYS` imports/exports/统计为固定投影，不实现真实 `$SYS` 服务或动态计数。


## v0.30.0 增量（S34 clients with subscriptions before any PUB）

- Rust monitoring 测试 7→8（总 88）：一个已连接且 `SUB foo`、尚未 PUB 的客户端时 `$G` 详情 200，client_connections=1、subscriptions=5、sublist_stats 5/0/5/0/0/0/0/0；一个既有 PUB 客户端时 `$G/$SYS` 详情仍 501。参考同场景（无 nats-py 的原始 CONNECT+SUB+PING 探测）为 client_connections1/subscriptions5/stats 5/0/5/0/0/0/0/0。
- 差分/HTTP interop 仍为无客户端状态 4 事件/4 检查；clean-test 59 步。活动客户端动态 matches/cache、`$SYS` 有客户端动态详情、JS on 详情仍 501 未实现。


## v0.30.0 测试扩展（subscribed-before-publish）

- accountz detail 差分由 4→6 个归一化事件：新增一个原始 TCP 客户端已连接且 `SUB foo`、尚未 PUB 时 `/accountz?acc=$G` 与 `include_unused=true` 两条（client_connections1、subscriptions5、sublist_stats 5/0/5/0/0/0/0/0）；参考/候选一致。
- HTTP interop 由 4→5 检查：同一 no-publish subscribed 客户端 `$G` 详情断言通过；Rust 测试仍 88、脚本仍 59 步。
