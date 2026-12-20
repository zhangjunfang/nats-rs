# 验证方法与 v0.9.0 结果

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

环境记录见 [clean-environment.txt](../artifacts/verification/v0.9.0/clean-environment.txt)；
恢复后的 Ubuntu 22.04 环境实际软件：`rustc 1.100.1`、`cargo 1.100.1`、`Python 3.10.12`、
`OpenSSL 3.0.2`、`git 2.34.1`、`nats-py 2.17.0`。

## 一键复现

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

`ARTIFACT_DIR=/path` 可覆盖报告目录（默认 `artifacts/verification/v0.9.0/`），
`KEEP_WORK=1` 可保留临时根目录排查。

## 实际结果（干净环境运行）

脚本共 23 步；结果与 `summary.json` 的 `checks` 对应：

| 检查 | 期望结果 | 证据 |
|---|---|---|
| 官方二进制校验 | tar.gz SHA-256 `OK` | [reference-checksum.log](../artifacts/verification/v0.9.0/reference-checksum.log) |
| 代码格式 | `cargo fmt --all --check` 通过 | [01-cargo-fmt.log](../artifacts/verification/v0.9.0/01-cargo-fmt.log) |
| 静态检查 | `cargo clippy --all-targets --locked -- -D warnings` 通过 | [02-cargo-clippy.log](../artifacts/verification/v0.9.0/02-cargo-clippy.log) |
| Rust 测试 | 29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 7 JetStream = **69 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.9.0/03-cargo-test.log) |
| Release 构建 | `cargo build --release --locked` 通过 | [04-cargo-build-release.log](../artifacts/verification/v0.9.0/04-cargo-build-release.log) |
| 版本文档同步 | 产物 `0.9.0`、目标 `2.15.4`、16 场景、80 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.9.0/05-version-check.log) |
| 核心差分 | S01-S05 164/164 事件一致；S06 队列不变量 13/13 | [06-differential.log](../artifacts/verification/v0.9.0/06-differential.log)、[differential-report.json](../artifacts/verification/v0.9.0/differential-report.json) |
| 治理差分 | S07 48、S08 7、S09 37，共 92 事件一致 | [07-governance-differential.log](../artifacts/verification/v0.9.0/07-governance-differential.log)、[governance-report.json](../artifacts/verification/v0.9.0/governance-report.json) |
| 授权差分 | S10 91/24/14，共 129 事件一致 | [08-authorization-differential.log](../artifacts/verification/v0.9.0/08-authorization-differential.log)、[authorization-report.json](../artifacts/verification/v0.9.0/authorization-report.json) |
| TLS 差分 | S11 basic/mTLS/handshake-first 各 10，共 30 事件 + 拒绝不变量一致 | [09-tls-differential.log](../artifacts/verification/v0.9.0/09-tls-differential.log)、[tls-report.json](../artifacts/verification/v0.9.0/tls-report.json) |
| monitoring 差分 | S12 11 个归一化事件一致 | [10-monitoring-differential.log](../artifacts/verification/v0.9.0/10-monitoring-differential.log)、[monitoring-report.json](../artifacts/verification/v0.9.0/monitoring-report.json) |
| JetStream Stream 差分 | S13 14 个归一化事件一致 | [11-jetstream-differential.log](../artifacts/verification/v0.9.0/11-jetstream-differential.log)、[jetstream-report.json](../artifacts/verification/v0.9.0/jetstream-report.json) |
| JetStream Consumer 差分 | S14 9 个归一化事件一致 | [12-jetstream-consumer-differential.log](../artifacts/verification/v0.9.0/12-jetstream-consumer-differential.log)、[jetstream-consumer-report.json](../artifacts/verification/v0.9.0/jetstream-consumer-report.json) |
| JetStream Redelivery 差分 | S15 11 个归一化事件一致 | [13-jetstream-redelivery-differential.log](../artifacts/verification/v0.9.0/13-jetstream-redelivery-differential.log)、[jetstream-redelivery-report.json](../artifacts/verification/v0.9.0/jetstream-redelivery-report.json) |
| JetStream Push 差分 | S16 **7 个归一化事件一致**：fetch-existing-1、fetch-existing-2、consumer-info-after-existing-acks、fetch-new、consumer-info-after-new-ack、consumer-delete、consumer-info-missing | [14-jetstream-push-differential.log](../artifacts/verification/v0.9.0/14-jetstream-push-differential.log)、[jetstream-push-report.json](../artifacts/verification/v0.9.0/jetstream-push-report.json) |
| nats-py 核心/治理/授权/TLS 互操作 | 各套候选与参考均通过 | 对应 `interop-*.json`；核心 [interop-candidate.json](../artifacts/verification/v0.9.0/interop-candidate.json)、[interop-reference.json](../artifacts/verification/v0.9.0/interop-reference.json) |
| nats-py JetStream Stream 互操作 | 候选与参考均通过 | [interop-jetstream-candidate.json](../artifacts/verification/v0.9.0/interop-jetstream-candidate.json)、[interop-jetstream-reference.json](../artifacts/verification/v0.9.0/interop-jetstream-reference.json) |
| nats-py JetStream Consumer 互操作 | 候选与参考均通过 | [interop-jetstream-consumer-candidate.json](../artifacts/verification/v0.9.0/interop-jetstream-consumer-candidate.json)、[interop-jetstream-consumer-reference.json](../artifacts/verification/v0.9.0/interop-jetstream-consumer-reference.json) |
| nats-py JetStream Redelivery 互操作 | 候选与参考均通过 | [interop-jetstream-redelivery-candidate.json](../artifacts/verification/v0.9.0/interop-jetstream-redelivery-candidate.json)、[interop-jetstream-redelivery-reference.json](../artifacts/verification/v0.9.0/interop-jetstream-redelivery-reference.json) |
| nats-py JetStream Push 互操作 | 候选与参考均通过：`js.subscribe` durable、`next_msg` 收到存量 orders.a/orders.b 与新 orders.c、ACK 后 delivered/ack_floor 3/3、num_pending/num_ack_pending 0、push 配置省略 max_waiting/flow_control、delete | [interop-jetstream-push-candidate.json](../artifacts/verification/v0.9.0/interop-jetstream-push-candidate.json)、[interop-jetstream-push-reference.json](../artifacts/verification/v0.9.0/interop-jetstream-push-reference.json) |

机器可读汇总：[summary.json](../artifacts/verification/v0.9.0/summary.json)。
旧版本证据保留在 `artifacts/verification/v0.1.0/` 至 `v0.8.0/`。

## “一致”的可验证含义

- 既有核心/治理/授权/TLS/monitoring/JetStream Stream/Consumer/Redelivery 的归一化与投影同前。
- S16 push 差分比较 7 个事件：
  - fetch 事件：原始 subject、data(base64)、reply 前缀 `$JS.ACK.<stream>.<consumer>`、
    reply token 数量、headers；固定发内容为 orders.a/one、orders.b/two、orders.c/three；
  - consumer-info：type/stream_name/name/config/num_ack_pending/num_redelivered/num_waiting/
    num_pending、delivered/ack_floor（移除 last_active）；config 中
    `deliver_subject` 归一化为 `<deliver_subject>`，push `max_waiting`/`flow_control` 应省略；
  - `push_bound` 是参考的订阅绑定动态字段，候选未输出，投影不比较；
  - 初始创建 consumer 后、客户端 SUB 之前的异步推送时序不比较（参考异步 timer，候选在 SUB
    触发现场推送）；只比较收到消息与 ACK 后稳定 INFO；
  - nats-py push 互操作验证 `js.subscribe` 创建 durable push、next_msg 返回存量/新消息、
    ACK 后 delivered/ack_floor=3/3、num_pending/num_ack_pending=0、delete 成功；
    config.max_waiting/flow_control 均为 None。
- 推送消息的 reply 动态 tokens 与 deliver_subject 随机 inbox 已归一化，不比较具体值；
- “零误差”只适用于已声明场景、字段与投影；不把局部覆盖外推为全量 1:1。

## 未实现范围（总体目标仍需后续轮次）

1. **JetStream**：push 的 deliver_group/queue push、ordered consumer、flow_control、
   idle_heartbeat、inactive_threshold、push ack_wait timer 重投递、max_deliver/max_ack_pending 执行、
   `filter_subjects` 数组、消费者 LIST/NAMES、KV/Object Store、STREAM.UPDATE/LIST/NAMES、
   MSG.DELETE、DIRECT.GET、带参数 PURGE、流限额执行、去重窗口、TTL/rollup、镜像/来源、
   file 持久化、Raft、集群。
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

- v0.9.0 新增 durable push deliver_subject 子集；Rust、push 差分、nats-py `js.subscribe` 互操作通过。
- 修复 push 配置：带 deliver_subject 的 consumer 省略 `max_waiting`，并清理 `flow_control=false`
  等可选零值，使 config 与参考一致。
- 明确 SUB deliver_subject 触发存量推送、新消息即时推送；push 无 ack_wait 定时重投递。
