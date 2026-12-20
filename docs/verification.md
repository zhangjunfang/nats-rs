# 验证方法与 v0.12.0 结果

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

环境记录见 [clean-environment.txt](../artifacts/verification/v0.12.0/clean-environment.txt)；
恢复后的 Ubuntu 22.04 环境实际软件：`rustc 1.100.1`、`cargo 1.100.1`、`Python 3.10.12`、
`OpenSSL 3.0.2`、`git 2.34.1`、`nats-py 2.17.0`。

## 一键复现

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

`ARTIFACT_DIR=/path` 可覆盖报告目录（默认 `artifacts/verification/v0.12.0/`），
`KEEP_WORK=1` 可保留临时根目录排查。

## 实际结果（干净环境运行）

脚本共 29 步；结果与 `summary.json` 的 `checks` 对应：

| 检查 | 期望结果 | 证据 |
|---|---|---|
| 官方二进制校验 | tar.gz SHA-256 `OK` | [reference-checksum.log](../artifacts/verification/v0.12.0/reference-checksum.log) |
| 代码格式 | `cargo fmt --all --check` 通过 | [01-cargo-fmt.log](../artifacts/verification/v0.12.0/01-cargo-fmt.log) |
| 静态检查 | `cargo clippy --all-targets --locked -- -D warnings` 通过 | [02-cargo-clippy.log](../artifacts/verification/v0.12.0/02-cargo-clippy.log) |
| Rust 测试 | 29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 10 JetStream = **72 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.12.0/03-cargo-test.log) |
| Release 构建 | `cargo build --release --locked` 通过 | [04-cargo-build-release.log](../artifacts/verification/v0.12.0/04-cargo-build-release.log) |
| 版本文档同步 | 产物 `0.12.0`、目标 `2.15.4`、19 场景、95 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.12.0/05-version-check.log) |
| 核心差分 | S01-S05 164/164 事件一致；S06 队列不变量 13/13 | [06-differential.log](../artifacts/verification/v0.12.0/06-differential.log)、[differential-report.json](../artifacts/verification/v0.12.0/differential-report.json) |
| 治理/授权差分 | S07-S09 92 事件；S10 129 事件一致 | [07-governance-differential.log](../artifacts/verification/v0.12.0/07-governance-differential.log)、[08-authorization-differential.log](../artifacts/verification/v0.12.0/08-authorization-differential.log) |
| TLS 差分 | S11 各 10，共 30 事件 + 拒绝不变量一致 | [09-tls-differential.log](../artifacts/verification/v0.12.0/09-tls-differential.log)、[tls-report.json](../artifacts/verification/v0.12.0/tls-report.json) |
| monitoring 差分 | S12 11 个归一化事件一致 | [10-monitoring-differential.log](../artifacts/verification/v0.12.0/10-monitoring-differential.log)、[monitoring-report.json](../artifacts/verification/v0.12.0/monitoring-report.json) |
| JetStream 差分 | S13 14；S14 9；S15 11；S16 7；S17 9；S18 14 事件一致 | `11-jetstream-differential.log` 至 `16-jetstream-cleanup-differential.log` 及对应 report JSON |
| JetStream Direct 差分 | S19 **7 个归一化事件一致**：direct-seq-1、direct-seq-3、direct-last-by-subj-json、direct-next-by-subj-json、direct-subject-path、direct-missing-seq-9、direct-not-enabled-error | [17-jetstream-direct-differential.log](../artifacts/verification/v0.12.0/17-jetstream-direct-differential.log)、[jetstream-direct-report.json](../artifacts/verification/v0.12.0/jetstream-direct-report.json) |
| nats-py 核心/治理/授权/TLS 互操作 | 各套候选与参考均通过 | `interop-*.json` 与 `18-` 至 `25-` 日志；核心 [interop-candidate.json](../artifacts/verification/v0.12.0/interop-candidate.json) |
| nats-py JetStream Stream/Consumer/Redelivery/Push/Admin/Cleanup 互操作 | 候选与参考均通过 | 对应 `interop-jetstream*.json`；cleanup 示例 [interop-jetstream-cleanup-candidate.json](../artifacts/verification/v0.12.0/interop-jetstream-cleanup-candidate.json) |
| nats-py JetStream Direct 互操作 | 候选与参考均通过：`get_msg(seq=1/2,direct=True)`、`get_last_msg("orders.a",direct=True)`、`next_by_subj` direct、missing seq9 NotFoundError、allow_direct=false NoRespondersError、Nats-* headers | [interop-jetstream-direct-candidate.json](../artifacts/verification/v0.12.0/interop-jetstream-direct-candidate.json)、[interop-jetstream-direct-reference.json](../artifacts/verification/v0.12.0/interop-jetstream-direct-reference.json) |

机器可读汇总：[summary.json](../artifacts/verification/v0.12.0/summary.json)。
旧版本证据保留在 `artifacts/verification/v0.1.0/` 至 `v0.11.0/`。

## “一致”的可验证含义

- 既有核心/治理/授权/TLS/monitoring/JetStream 各场景的归一化与投影同前。
- S19 差分比较 7 个事件：
  - 成功 direct 响应的 data base64 与 headers（key 小写后比较）：`nats-stream/nats-subject/
    nats-sequence/nats-time-stamp`；`Nats-Time-Stamp` 归一化为 `<time>`；
  - seq1 → orders.a/one/seq1；seq3 → orders.a/three/seq3；
    last_by_subj orders.a → seq3/three；seq=1 + next_by_subj orders.b → seq2/two；
    subject 路径 orders.a → seq3/three；
  - missing seq9 → data 空、headers Status=404、Description=Message Not Found；
  - Stream allow_direct=false → nats-py 抛出 NoRespondersError（候选返回 503 No Responders HMSG）；
  - 不比较随机 reply inbox；不比较 headers 动态时间值。
- nats-py Direct 互操作验证 RawStreamMsg 的 subject/seq/data、Nats-Stream/Subject/Sequence/
  Time-Stamp headers 存在、get_last_msg direct、next=True direct、NotFoundError、
  NoRespondersError 与参考一致。
- 限制：Direct 响应不合并原始消息用户 headers；不实现 batch/mirror direct；不执行保留策略。
- “零误差”只适用于已声明场景、字段与投影；不把局部覆盖外推为全量 1:1。

## 未实现范围（总体目标仍需后续轮次）

1. **JetStream**：流限额执行（max_msgs/max_bytes/max_msgs_per_subject/max_msg_size/max_age/discard/
   duplicate window）、subjects overlap 检查、consumer 配置变更/迁移、KV/Object Store、
   消费者 LIST/NAMES、push/queue/ordered/flow control/heartbeat/push ack_wait timer、
   max_deliver/max_ack_pending 执行、持久化/file 存储、Raft、集群；DIRECT.GET 的 batch/多响应、
   mirror/source direct、原消息用户 headers 合并、其他 direct 参数组合。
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

- v0.12.0 新增 DIRECT.GET 直接消息与 Nats-* 响应头；Rust、direct 差分、
  nats-py direct get 互操作首轮通过。
- 对齐上游细节：缺失消息返回 404 `Message Not Found`（空 data 的 state HMSG）；
  allow_direct=false 返回 503 No Responders（nats-py NoRespondersError）；
  subject 路径按 last_by_subj 取最新；next_by_subj 复用 S18 语义。
- 明确不合并用户 headers、无 batch/mirror direct、不执行保留策略，详见 S19 文档。
