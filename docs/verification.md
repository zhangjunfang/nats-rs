# 验证方法与 v0.16.0 结果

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

环境记录见 [clean-environment.txt](../artifacts/verification/v0.16.0/clean-environment.txt)；
恢复后的 Ubuntu 22.04 环境实际软件：`rustc 1.100.1`、`cargo 1.100.1`、`Python 3.10.12`、
`OpenSSL 3.0.2`、`git 2.34.1`、`nats-py 2.17.0`。

## 一键复现

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

`ARTIFACT_DIR=/path` 可覆盖报告目录（默认 `artifacts/verification/v0.16.0/`），
`KEEP_WORK=1` 可保留临时根目录排查。

## 实际结果（干净环境运行）

脚本共 37 步；结果与 `summary.json` 的 `checks` 对应：

| 检查 | 期望结果 | 证据 |
|---|---|---|
| 官方二进制校验 | tar.gz SHA-256 `OK` | [reference-checksum.log](../artifacts/verification/v0.16.0/reference-checksum.log) |
| 代码格式 | `cargo fmt --all --check` 通过 | [01-cargo-fmt.log](../artifacts/verification/v0.16.0/01-cargo-fmt.log) |
| 静态检查 | `cargo clippy --all-targets --locked -- -D warnings` 通过 | [02-cargo-clippy.log](../artifacts/verification/v0.16.0/02-cargo-clippy.log) |
| Rust 测试 | 29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 14 JetStream = **76 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.16.0/03-cargo-test.log) |
| Release 构建 | `cargo build --release --locked` 通过 | [04-cargo-build-release.log](../artifacts/verification/v0.16.0/04-cargo-build-release.log) |
| 版本文档同步 | 产物 `0.16.0`、目标 `2.15.4`、23 场景、115 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.16.0/05-version-check.log) |
| 核心差分 | S01-S05 164/164 事件一致；S06 队列不变量 13/13 | [06-differential.log](../artifacts/verification/v0.16.0/06-differential.log)、[differential-report.json](../artifacts/verification/v0.16.0/differential-report.json) |
| 治理/授权差分 | S07-S09 92 事件；S10 129 事件一致 | [07-governance-differential.log](../artifacts/verification/v0.16.0/07-governance-differential.log)、[08-authorization-differential.log](../artifacts/verification/v0.16.0/08-authorization-differential.log) |
| TLS 差分 | S11 各 10，共 30 事件 + 拒绝不变量一致 | [09-tls-differential.log](../artifacts/verification/v0.16.0/09-tls-differential.log)、[tls-report.json](../artifacts/verification/v0.16.0/tls-report.json) |
| monitoring 差分 | S12 11 个归一化事件一致 | [10-monitoring-differential.log](../artifacts/verification/v0.16.0/10-monitoring-differential.log)、[monitoring-report.json](../artifacts/verification/v0.16.0/monitoring-report.json) |
| JetStream 差分 | S13 14；S14 9；S15 11；S16 7；S17 9；S18 14；S19 7；S20 16；S21 22；S22 8 事件一致 | `11-jetstream-differential.log` 至 `20-jetstream-consumer-admin-differential.log` 及对应 report JSON |
| JetStream KV Watch 差分 | S23 **6 个归一化事件一致**：kv-keys、kv-history-a、kv-history-b、kv-watch-a、kv-watch-b、kv-watchall（key/value/revision/operation/delta 列表逐字段） | [21-jetstream-kv-watch-differential.log](../artifacts/verification/v0.16.0/21-jetstream-kv-watch-differential.log)、[jetstream-kv-watch-report.json](../artifacts/verification/v0.16.0/jetstream-kv-watch-report.json) |
| nats-py 核心/治理/授权/TLS 互操作 | 各套候选与参考均通过 | `interop-*.json` 与 `22-` 至 `29-` 日志；核心 [interop-candidate.json](../artifacts/verification/v0.16.0/interop-candidate.json) |
| nats-py JetStream Stream/Consumer/Redelivery/Push/Admin/Cleanup/Direct/KV/Limits/ConsumerAdmin 互操作 | 候选与参考均通过 | 对应 `interop-jetstream*.json`；consumer admin 示例 [interop-jetstream-consumer-admin-candidate.json](../artifacts/verification/v0.16.0/interop-jetstream-consumer-admin-candidate.json) |
| nats-py JetStream KV Watch 互操作 | 候选与参考均通过：keys ["a"]；history a [v1,v2,v3]/delta 2,1,0；history b bee rev4 + DEL rev5/b""；watch a 仅 v3；watch b 仅 DEL；watchall a v3 delta1 + b DEL delta0；ordered consumer metadata delta 正确 | [interop-jetstream-kv-watch-candidate.json](../artifacts/verification/v0.16.0/interop-jetstream-kv-watch-candidate.json)、[interop-jetstream-kv-watch-reference.json](../artifacts/verification/v0.16.0/interop-jetstream-kv-watch-reference.json) |

机器可读汇总：[summary.json](../artifacts/verification/v0.16.0/summary.json)。
旧版本证据保留在 `artifacts/verification/v0.1.0/` 至 `v0.15.0/`。

## “一致”的可验证含义

- 既有核心/治理/授权/TLS/monitoring/JetStream 各场景的归一化与投影同前。
- S23 差分比较参考与候选的 6 个归一化事件：
  - bucket CFG history=3 内存；put a v1/v2/v3（rev1..3，旧 revision 保留）、
    put b bee（rev4）、delete b（DEL 墓碑 rev5，旧 bee 保留）；
  - `kv-keys` = ["a"]（watchall ignore_deletes 跳过 b DEL）；
  - `kv-history-a` = [(a,v1,1,None,2),(a,v2,2,None,1),(a,v3,3,None,0)]；
    revision 为 stream seq，operation None，delta 为剩余待交付数；
  - `kv-history-b` = [(b,bee,4,None,1),(b,"",5,DEL,0)]；
  - `kv-watch-a` = [(a,v3,3,None,0)]（last_per_subject 仅最新）；
  - `kv-watch-b` = [(b,"",5,DEL,0)]；
  - `kv-watchall` = [(a,v3,3,None,1),(b,"",5,DEL,0)]；
  - 差分列表逐字段比较 key/value(bytes 解码)/revision/operation/delta；
    不比较随机 ephemeral 名称、created/ts、consumer ts 等动态值。
- nats-py KV Watch 互操作显式断言上述 keys/history/watch/watchall 结果、put revisions、
  delete revision、ordered metadata deltas（history [2,1,0]、watch a 0），参考与候选一致。
- 限制：仅 KV 初始快照所需 ordered consumer 子集；无 flow-control 帧/heartbeat/sequence
  mismatch 全部头部/ordered reset/重连恢复/inactive GC；ephemeral 名称 `ephemeral_N` 非随机；
  无 direct KV/TTL/大小驱逐/file/Raft。
- “零误差”只适用于已声明场景、字段与投影；不把局部覆盖外推为全量 1:1。

## 未实现范围（总体目标仍需后续轮次）

1. **JetStream / KV**：max_bytes/max_age、discard_new_per_subject/max_consumers；
   subjects overlap 检查；consumer 配置变更/迁移、PAUSE/RESUME/GET/RESET/priority/pinned；
   ordered consumer 完整 flow control/heartbeat/重置/重连恢复、inactive GC；
   KV direct KV/object store/TTL/deny_delete/deny_purge；DIRECT.GET 用户 headers 合并；
   通用流限额执行、max_deliver/max_ack_pending、file 持久化、Raft、集群。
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

- v0.16.0 新增 KV keys/history/watch/watchall 初始快照路径与 ordered ephemeral consumer 子集；
  Rust、6 事件差分、nats-py KV watch/history 互操作首轮通过。
- 为 KV watcher 对齐：无名称 ephemeral consumer 生成 `ephemeral_N`；`last_per_subject`
  按精确 subject 取最高 seq；`ack_policy=none` 不跟踪 pending；`headers_only` 空 payload
  保留原 headers；ACK reply 最后 token 改剩余交付数（使 delta/num_pending 与参考一致）。
- 明确限制：仅初始快照子集，无 flow-control 帧/heartbeat/ordered reset/重连恢复/inactive GC，
  详见 S23 文档。
