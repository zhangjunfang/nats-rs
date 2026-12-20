# 验证方法与 v0.18.0 结果

验证日期：2026-12-21（Asia/Shanghai）。基线：`nats-server v2.15.4`，
提交 `0045630c9d65e23d6173642b071d4c5d78d0de87`。

## 干净环境定义

`scripts/clean-test.sh` 不复用上一次的构建产物、依赖目录或测试数据：

1. `mktemp -d /tmp/nats-rs-clean.XXXXXXXX` 创建全新 `WORK_ROOT`。
2. `CARGO_HOME`、`CARGO_TARGET_DIR`、`PIP_CACHE_DIR` 指向本次 `WORK_ROOT`。
3. `nats-py==2.17.0` 安装到 `WORK_ROOT/pydeps`。
4. 从 GitHub 官方 v2.15.4 release 下载并校验 `SHA256SUMS` 与 Linux amd64 tar.gz，
   解包到 `WORK_ROOT/reference`；不复用旧二进制。
5. 每个差分场景独立启动进程、随机端口；TLS 证书在本次临时目录用 OpenSSL 重新生成；
   JetStream store_dir 位于本次临时目录。
6. `EXIT` trap 删除整个 `WORK_ROOT`（依赖、构建产物、参考二进制、证书、JetStream store、
   配置、日志）。
7. 验证后检查 `/tmp/nats-rs-clean.*` 无残留、无 `nats-server`/`nats-rs` 进程。

环境记录见 [clean-environment.txt](../artifacts/verification/v0.18.0/clean-environment.txt)；
恢复后的 Ubuntu 22.04 环境实际软件：`rustc 1.100.1`、`cargo 1.100.1`、`Python 3.10.12`、
`OpenSSL 3.0.2`、`git 2.34.1`、`nats-py 2.17.0`。

## 一键复现

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

`ARTIFACT_DIR=/path` 可覆盖报告目录（默认 `artifacts/verification/v0.18.0/`），
`KEEP_WORK=1` 可保留临时根目录排查。

## 实际结果（干净环境运行）

脚本共 41 步；结果与 `summary.json` 的 `checks` 对应：

| 检查 | 期望结果 | 证据 |
|---|---|---|
| 官方二进制校验 | tar.gz SHA-256 `OK` | [reference-checksum.log](../artifacts/verification/v0.18.0/reference-checksum.log) |
| 代码格式 | `cargo fmt --all --check` 通过 | [01-cargo-fmt.log](../artifacts/verification/v0.18.0/01-cargo-fmt.log) |
| 静态检查 | `cargo clippy --all-targets --locked -- -D warnings` 通过 | [02-cargo-clippy.log](../artifacts/verification/v0.18.0/02-cargo-clippy.log) |
| Rust 测试 | 29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 16 JetStream = **78 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.18.0/03-cargo-test.log) |
| Release 构建 | `cargo build --release --locked` 通过 | [04-cargo-build-release.log](../artifacts/verification/v0.18.0/04-cargo-build-release.log) |
| 版本文档同步 | 产物 `0.18.0`、目标 `2.15.4`、25 场景、125 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.18.0/05-version-check.log) |
| 核心差分 | S01-S05 164/164 事件一致；S06 队列不变量 13/13 | [06-differential.log](../artifacts/verification/v0.18.0/06-differential.log)、[differential-report.json](../artifacts/verification/v0.18.0/differential-report.json) |
| 治理/授权差分 | S07-S09 92 事件；S10 129 事件一致 | [07-governance-differential.log](../artifacts/verification/v0.18.0/07-governance-differential.log)、[08-authorization-differential.log](../artifacts/verification/v0.18.0/08-authorization-differential.log) |
| TLS 差分 | S11 各 10，共 30 事件 + 拒绝不变量一致 | [09-tls-differential.log](../artifacts/verification/v0.18.0/09-tls-differential.log)、[tls-report.json](../artifacts/verification/v0.18.0/tls-report.json) |
| monitoring 差分 | S12 11 个归一化事件一致（subscriptions_list 集合排序投影） | [10-monitoring-differential.log](../artifacts/verification/v0.18.0/10-monitoring-differential.log)、[monitoring-report.json](../artifacts/verification/v0.18.0/monitoring-report.json) |
| JetStream 差分 | S13 14；S14 9；S15 11；S16 7；S17 9；S18 14；S19 7；S20 16；S21 22；S22 8；S23 6；S24 11 事件一致 | `11-jetstream-differential.log` 至 `22-jetstream-ttl-differential.log` 及对应 report JSON |
| JetStream Direct Headers 差分 | S25 **3 个归一化事件一致**：direct-user-headers-seq1、direct-user-headers-seq2、direct-user-headers-subject-path（data base64 + headers 映射，Nats-Time-Stamp 归一化 `<time>`） | [23-jetstream-direct-headers-differential.log](../artifacts/verification/v0.18.0/23-jetstream-direct-headers-differential.log)、[jetstream-direct-headers-report.json](../artifacts/verification/v0.18.0/jetstream-direct-headers-report.json) |
| nats-py 核心/治理/授权/TLS 互操作 | 各套候选与参考均通过 | `interop-*.json` 与 `24-` 至 `31-` 日志；核心 [interop-candidate.json](../artifacts/verification/v0.18.0/interop-candidate.json) |
| nats-py JetStream Stream/Consumer/Redelivery/Push/Admin/Cleanup/Direct/KV/Limits/ConsumerAdmin/KVWatch/TTL 互操作 | 候选与参考均通过 | 对应 `interop-jetstream*.json`；TTL 示例 [interop-jetstream-ttl-candidate.json](../artifacts/verification/v0.18.0/interop-jetstream-ttl-candidate.json) |
| nats-py Direct Headers/KV 互操作 | 候选与参考均通过：direct raw.headers 含 X-Test/X-More + Nats-*；KV bucket DCFG direct=True allow_direct=true；put rev1/2、get v1/v2；delete op DEL rev3；purge op PURGE rev4；history=[PURGE rev4 delta0] | [interop-jetstream-direct-kv-candidate.json](../artifacts/verification/v0.18.0/interop-jetstream-direct-kv-candidate.json)、[interop-jetstream-direct-kv-reference.json](../artifacts/verification/v0.18.0/interop-jetstream-direct-kv-reference.json) |

机器可读汇总：[summary.json](../artifacts/verification/v0.18.0/summary.json)。
旧版本证据保留在 `artifacts/verification/v0.1.0/` 至 `v0.17.0/`。

## “一致”的可验证含义

- 既有核心/治理/授权/TLS/monitoring/JetStream 各场景的归一化与投影同前。
- S25 差分比较参考与候选的 3 个归一化事件：
  - 发布 orders.a=one headers X-Test:abc、X-More:123；发布 orders.a=two headers
    KV-Operation:DEL；
  - `direct-user-headers-seq1`：data base64(one)，headers 映射含 X-Test=abc、X-More=123、
    Nats-Stream=ORDERS、Nats-Subject=orders.a、Nats-Sequence=1、Nats-Time-Stamp=<time>；
  - `direct-user-headers-seq2`：data base64(two)，headers 映射含 KV-Operation=DEL +
    Nats-Stream/Subject/Sequence=2/Time-Stamp=<time>；
  - `direct-user-headers-subject-path`：空 payload 的 subject 路径返回最新 seq2/two，
    headers 同样含 KV-Operation=DEL + Nats-*；
  - 候选原始 header 文本顺序与参考一致：用户行在前，Nats-* 在后（nats-py dict 保留顺序）；
- nats-py Direct Headers/KV 互操作还验证 raw.headers 的用户/Nats 头、allow_direct=true、
  kv._direct=True、put revisions [1,2]、delete/purge 的 KeyNotFound op/revision、
  history PUrge 结果，参考与候选一致。
- 限制：普通 MSG.GET hdrs 不变；同名 Nats-* 冲突/重复 header 规则未特殊处理；
  KV direct=true 仅点级 history=1；无 mirror/source/batch direct/file/Raft。
- “零误差”只适用于已声明场景、字段与投影；不把局部覆盖外推为全量 1:1。

## 未实现范围（总体目标仍需后续轮次）

1. **JetStream / KV**：max_bytes、discard_new_per_subject/max_consumers；subjects overlap 检查；
   consumer 配置变更/迁移、PAUSE/RESUME/GET/RESET/priority/pinned；ordered consumer 完整
   flow control/heartbeat/重置/重连恢复/inactive GC；KV direct=true 以外高级（TTL/object store/
   deny_delete/deny_purge）；mirror/source/batch direct 与用户/Nats 头冲突规则；
   通用流限额执行、max_deliver/max_ack_pending、file 持久化、Raft、集群；后台 TTL timer。
2. **集群与拓扑**：routes、gateway、leafnode、gossip、路由兴趣同步、队列权重、离线行为。
3. **传输高级项**：TLS allow_non_tls/verify optional/verify_and_map、cipher/curve 白名单、
   pinned certs、OCSP/CRL、WebSocket、route/leaf/gateway TLS、客户端出站 TLS、证书热重载。
4. **高级认证与多租户**：nkey/JWT/operator/account resolver、bcrypt、no_auth_user、认证 callout、
   多账户、queue-qualified 权限、allow_responses、权限模板、主题映射、导入导出。
5. **监控扩展**：`/subsz`、`/routez`、`/gatewayz`、`/leafz`、`/accountz`、`/jsz`、HTTPS 监控、
   HTTP 认证、connz 过滤、系统订阅与 Go 运行时统计。
6. **配置与运维**：完整 NATS 配置语言、完整 CLI、信号控制、其它监控端点、日志格式、lame duck。
7. **协议扩展与限流**：MQTT、慢消费者/`max_pending` 执行、账户级限制、写截止时间、
   Gateway/Leafnode 专有命令。
8. **可观测性**：消息 trace、延迟指标、事件通知主题、`$SYS`、账户统计计数器。
9. **心跳细项**：每小时 RTT 重测、DisableShortFirstPing、集群/叶子/Gateway/WebSocket 专用配置。

## 本轮记录

- v0.18.0 新增 DIRECT.GET 用户 headers 合并（用户在前、Nats-* 在后）与 KV direct=true 点级读取；
  Rust、3 事件差分、nats-py Direct Headers/KV 互操作首轮通过。
- 对齐上游：direct get headers 顺序与参考一致；KV direct=true 的 delete/purge 墓碑
  op/revision 由合并后的 KV-Operation + Nats-Sequence 被 nats-py 正确识别；
  普通 MSG.GET hdrs 未改动、既有差分回归通过。
- 明确差异：只合并用户 headers、无 mirror/source/batch direct；KV direct 仅点级 history=1，
  详见 S25 文档。
