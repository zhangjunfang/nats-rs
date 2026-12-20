# 验证方法与 v0.7.0 结果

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

环境记录见 [clean-environment.txt](../artifacts/verification/v0.7.0/clean-environment.txt)；
恢复后的 Ubuntu 22.04 环境实际软件：`rustc 1.100.1`、`cargo 1.100.1`、`Python 3.10.12`、
`OpenSSL 3.0.2`、`git 2.34.1`、`nats-py 2.17.0`。

## 一键复现

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

`ARTIFACT_DIR=/path` 可覆盖报告目录（默认 `artifacts/verification/v0.7.0/`），
`KEEP_WORK=1` 可保留临时根目录排查。

## 实际结果（干净环境运行）

脚本共 19 步；结果与 `summary.json` 的 `checks` 对应：

| 检查 | 期望结果 | 证据 |
|---|---|---|
| 官方二进制校验 | tar.gz SHA-256 `OK` | [reference-checksum.log](../artifacts/verification/v0.7.0/reference-checksum.log) |
| 代码格式 | `cargo fmt --all --check` 通过 | [01-cargo-fmt.log](../artifacts/verification/v0.7.0/01-cargo-fmt.log) |
| 静态检查 | `cargo clippy --all-targets --locked -- -D warnings` 通过 | [02-cargo-clippy.log](../artifacts/verification/v0.7.0/02-cargo-clippy.log) |
| Rust 测试 | 29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 4 jetstream = **66 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.7.0/03-cargo-test.log) |
| Release 构建 | `cargo build --release --locked` 通过 | [04-cargo-build-release.log](../artifacts/verification/v0.7.0/04-cargo-build-release.log) |
| 版本文档同步 | 产物 `0.7.0`、目标 `2.15.4`、14 场景、70 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.7.0/05-version-check.log) |
| 核心差分 | S01-S05 164/164 事件一致；S06 队列不变量 13/13 | [06-differential.log](../artifacts/verification/v0.7.0/06-differential.log)、[differential-report.json](../artifacts/verification/v0.7.0/differential-report.json) |
| 治理差分 | S07 48、S08 7、S09 37，共 92 事件一致 | [07-governance-differential.log](../artifacts/verification/v0.7.0/07-governance-differential.log)、[governance-report.json](../artifacts/verification/v0.7.0/governance-report.json) |
| 授权差分 | S10 91/24/14，共 129 事件一致 | [08-authorization-differential.log](../artifacts/verification/v0.7.0/08-authorization-differential.log)、[authorization-report.json](../artifacts/verification/v0.7.0/authorization-report.json) |
| TLS 差分 | S11 basic/mTLS/handshake-first 各 10，共 30 事件 + 拒绝不变量一致 | [09-tls-differential.log](../artifacts/verification/v0.7.0/09-tls-differential.log)、[tls-report.json](../artifacts/verification/v0.7.0/tls-report.json) |
| monitoring 差分 | S12 11 个归一化事件一致 | [10-monitoring-differential.log](../artifacts/verification/v0.7.0/10-monitoring-differential.log)、[monitoring-report.json](../artifacts/verification/v0.7.0/monitoring-report.json) |
| JetStream Stream 差分 | S13 14 个归一化事件一致 | [11-jetstream-differential.log](../artifacts/verification/v0.7.0/11-jetstream-differential.log)、[jetstream-report.json](../artifacts/verification/v0.7.0/jetstream-report.json) |
| JetStream Consumer 差分 | S14 **9 个归一化事件**一致：consumer-info-after-create、fetch×3、consumer-info-after-ack×3、consumer-delete、consumer-info-missing | [12-jetstream-consumer-differential.log](../artifacts/verification/v0.7.0/12-jetstream-consumer-differential.log)、[jetstream-consumer-report.json](../artifacts/verification/v0.7.0/jetstream-consumer-report.json) |
| nats-py 核心互操作 | 候选与参考均通过 | [interop-candidate.json](../artifacts/verification/v0.7.0/interop-candidate.json)、[interop-reference.json](../artifacts/verification/v0.7.0/interop-reference.json) |
| nats-py 治理互操作 | 候选与参考均通过 | [interop-governance-candidate.json](../artifacts/verification/v0.7.0/interop-governance-candidate.json)、[interop-governance-reference.json](../artifacts/verification/v0.7.0/interop-governance-reference.json) |
| nats-py 授权互操作 | 候选与参考均通过 | [interop-authorization-candidate.json](../artifacts/verification/v0.7.0/interop-authorization-candidate.json)、[interop-authorization-reference.json](../artifacts/verification/v0.7.0/interop-authorization-reference.json) |
| nats-py TLS 互操作 | 候选与参考均通过 | [interop-tls-candidate.json](../artifacts/verification/v0.7.0/interop-tls-candidate.json)、[interop-tls-reference.json](../artifacts/verification/v0.7.0/interop-tls-reference.json) |
| nats-py JetStream Stream 互操作 | 候选与参考均通过 | [interop-jetstream-candidate.json](../artifacts/verification/v0.7.0/interop-jetstream-candidate.json)、[interop-jetstream-reference.json](../artifacts/verification/v0.7.0/interop-jetstream-reference.json) |
| nats-py JetStream Consumer 互操作 | 候选与参考均通过：`pull_subscribe` durable、3 次 `fetch(1)` + `msg.ack()`、`consumer_info` delivered/ack_floor/num_pending、delete、删除后报错 | [interop-jetstream-consumer-candidate.json](../artifacts/verification/v0.7.0/interop-jetstream-consumer-candidate.json)、[interop-jetstream-consumer-reference.json](../artifacts/verification/v0.7.0/interop-jetstream-consumer-reference.json) |

机器可读汇总：[summary.json](../artifacts/verification/v0.7.0/summary.json)。
旧版本证据保留在 `artifacts/verification/v0.1.0/` 至 `v0.6.0/`。

## “一致”的可验证含义

- 既有核心/治理/授权/TLS/monitoring/JetStream Stream 场景的归一化与白名单同上一版本。
- S14 用官方 nats-py 2.17.0 高-level API（`pull_subscribe`、`fetch`、`msg.ack`）驱动，
  比较 9 个归一化事件：
  - consumer `type/stream_name/name/config/delivered/ack_floor/num_ack_pending/num_redelivered/num_waiting/num_pending` 逐字段相等；
  - config 包含默认值（ack_wait 30s、max_deliver -1、max_waiting 512、max_ack_pending 1000、max_replicas 0）与 metadata；
  - 交付消息比较原始 subject、data（base64）、reply 前缀 `$JS.ACK.<stream>.<consumer>` 和 token 数量；
    reply 的动态时间戳/token 值归一化（nats-py 只把它当不透明 reply 回发）；
  - `delivered/ack_floor.last_active` 动态时间在参考中存在、候选未输出，差分投影移除该可选字段；
  - `created/ts` 不比较；配置中 `ack_wait` 只展示默认值，**不调度到期重投递**；
  - ACK 后 `num_ack_pending` 回到 0、`num_pending` 3→2→1→0、delivered/ack_floor 1→2→3；
  - 删除 consumer 后 INFO 错误结构与参考一致。
- `tests/jetstream.rs` 的 Rust 测试验证：pull 请求交付原始 subject、显式 ACK 更新 INFO、
  no_wait 无消息返回 `NATS/1.0 404` HMSG、删除后 404/10014。
- “零误差”只适用于已声明场景、字段与投影；不把局部覆盖外推为全量 1:1。

## 未实现范围（总体目标仍需后续轮次）

1. **JetStream**：push consumer、deliver_subject/deliver_group、`filter_subjects` 数组、
   ack_wait 自动重投递、NAK/TERM/进度 ACK、max_deliver/max_ack_pending 执行、流控/心跳/优先级/pin、
   暂停、消费者 LIST/NAMES、KV/Object Store、STREAM.UPDATE/LIST/NAMES、MSG.DELETE、DIRECT.GET、
   带参数 PURGE、流限额执行、去重窗口、TTL/rollup、镜像/来源、file 持久化、Raft、集群。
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

- v0.7.0 新增 Pull Consumer 子集；Rust、consumer 差分、nats-py pull/ack 互操作首轮通过。
- 修复初版交付把 subject 写成 inbox 的问题：现在 `deliver_js_message` 保留原始 Stream subject，
  reply 独立设为 `$JS.ACK...`，与参考交付一致。
- 明确仅即时拉取 + 显式 ACK；无 ack_wait 重投递、无 push/持久化/复制；详见 S14 文档。
