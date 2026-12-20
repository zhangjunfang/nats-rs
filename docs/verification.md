# 验证方法与 v0.6.0 结果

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
   JetStream store_dir 位于本次临时目录；参考文件存储目录与候选只读参数互不影响。
6. `EXIT` trap 删除整个 `WORK_ROOT`（依赖、构建产物、参考二进制、证书、JetStream store、
   配置、日志）。
7. 验证后检查 `/tmp/nats-rs-clean.*` 无残留、无 `nats-server`/`nats-rs` 进程。

环境记录见 [clean-environment.txt](../artifacts/verification/v0.6.0/clean-environment.txt)；
恢复后的 Ubuntu 22.04 环境实际软件：`rustc 1.100.1`、`cargo 1.100.1`、`Python 3.10.12`、
`OpenSSL 3.0.2`、`git 2.34.1`、`nats-py 2.17.0`。

## 一键复现

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

`ARTIFACT_DIR=/path` 可覆盖报告目录（默认 `artifacts/verification/v0.6.0/`），
`KEEP_WORK=1` 可保留临时根目录排查。

## 实际结果（干净环境运行）

脚本共 17 步；结果与 `summary.json` 的 `checks` 对应：

| 检查 | 期望结果 | 证据 |
|---|---|---|
| 官方二进制校验 | tar.gz SHA-256 `OK` | [reference-checksum.log](../artifacts/verification/v0.6.0/reference-checksum.log) |
| 代码格式 | `cargo fmt --all --check` 通过 | [01-cargo-fmt.log](../artifacts/verification/v0.6.0/01-cargo-fmt.log) |
| 静态检查 | `cargo clippy --all-targets --locked -- -D warnings` 通过 | [02-cargo-clippy.log](../artifacts/verification/v0.6.0/02-cargo-clippy.log) |
| Rust 测试 | 29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 2 jetstream = **64 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.6.0/03-cargo-test.log) |
| Release 构建 | `cargo build --release --locked` 通过 | [04-cargo-build-release.log](../artifacts/verification/v0.6.0/04-cargo-build-release.log) |
| 版本文档同步 | 产物 `0.6.0`、目标 `2.15.4`、13 场景、65 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.6.0/05-version-check.log) |
| 核心差分 | S01-S05 164/164 事件一致；S06 队列不变量 13/13 | [06-differential.log](../artifacts/verification/v0.6.0/06-differential.log)、[differential-report.json](../artifacts/verification/v0.6.0/differential-report.json) |
| 治理差分 | S07 48、S08 7、S09 37，共 92 事件一致 | [07-governance-differential.log](../artifacts/verification/v0.6.0/07-governance-differential.log)、[governance-report.json](../artifacts/verification/v0.6.0/governance-report.json) |
| 授权差分 | S10 91/24/14，共 129 事件一致 | [08-authorization-differential.log](../artifacts/verification/v0.6.0/08-authorization-differential.log)、[authorization-report.json](../artifacts/verification/v0.6.0/authorization-report.json) |
| TLS 差分 | S11 basic/mTLS/handshake-first 各 10，共 30 事件 + 拒绝不变量一致 | [09-tls-differential.log](../artifacts/verification/v0.6.0/09-tls-differential.log)、[tls-report.json](../artifacts/verification/v0.6.0/tls-report.json) |
| monitoring 差分 | S12 11 个归一化事件一致 | [10-monitoring-differential.log](../artifacts/verification/v0.6.0/10-monitoring-differential.log)、[monitoring-report.json](../artifacts/verification/v0.6.0/monitoring-report.json) |
| JetStream 差分 | S13 **14 个归一化事件**一致：account-info、create、empty-info、publish×3（含 headers）、three-info、msg-get-seq/last_by_subj/headers、purge、purged-info、delete、missing-info | [11-jetstream-differential.log](../artifacts/verification/v0.6.0/11-jetstream-differential.log)、[jetstream-report.json](../artifacts/verification/v0.6.0/jetstream-report.json) |
| nats-py 核心互操作 | 候选与参考均通过 | [interop-candidate.json](../artifacts/verification/v0.6.0/interop-candidate.json)、[interop-reference.json](../artifacts/verification/v0.6.0/interop-reference.json) |
| nats-py 治理互操作 | 候选与参考均通过 | [interop-governance-candidate.json](../artifacts/verification/v0.6.0/interop-governance-candidate.json)、[interop-governance-reference.json](../artifacts/verification/v0.6.0/interop-governance-reference.json) |
| nats-py 授权互操作 | 候选与参考均通过 | [interop-authorization-candidate.json](../artifacts/verification/v0.6.0/interop-authorization-candidate.json)、[interop-authorization-reference.json](../artifacts/verification/v0.6.0/interop-authorization-reference.json) |
| nats-py TLS 互操作 | 候选与参考均通过 | [interop-tls-candidate.json](../artifacts/verification/v0.6.0/interop-tls-candidate.json)、[interop-tls-reference.json](../artifacts/verification/v0.6.0/interop-tls-reference.json) |
| nats-py JetStream 互操作 | 候选与参考均通过：`add_stream`、3 次 publish（含 headers）、`get_msg`/`get_last_msg`、purge、delete、删除后 INFO 错误 | [interop-jetstream-candidate.json](../artifacts/verification/v0.6.0/interop-jetstream-candidate.json)、[interop-jetstream-reference.json](../artifacts/verification/v0.6.0/interop-jetstream-reference.json) |

机器可读汇总：[summary.json](../artifacts/verification/v0.6.0/summary.json)。
旧版本证据保留在 `artifacts/verification/v0.1.0/` 至 `v0.5.0/`。

## “一致”的可验证含义

- 既有核心/治理/授权/TLS/monitoring 场景的归一化与白名单同上一版本。
- S13 通过官方 nats-py 2.17.0 发送同一组原始请求，比较 14 个归一化响应事件：
  - `config` 全字段（含默认值与 `_nats.level/_nats.req.level/_nats.ver`）逐字段相等；
  - `state.messages/first_seq/last_seq/consumer_count/num_subjects` 精确比较；
  - `created/ts/time` 归一化为 `<time>`；`first_ts/last_ts` 只区分存在/零点；
  - `state.bytes` 只比较非零（v0.6 为近似实现，**不宣称字节级相等**）；
  - `MSG.GET.data/hdrs` base64 解码后与参考逐字节相等；headers 发布经 HPUB 存储并验证 `hdrs` 非空；
  - 删除后的 INFO 404 错误结构、`total/offset/limit` 与参考一致；
  - 未启用 JS 时 Rust 测试确认 API 请求不产生内部响应。
- nats-py JetStream 互操作的官方客户端 API 在参考与候选均成功：`add_stream`、`publish`（3 个序号）、
  headers publish、`get_msg`、`get_last_msg`、`purge_stream`、`delete_stream`、删除后 `stream_info` 报错。
- “零误差”只适用于已声明的场景、字段与投影；不把局部覆盖外推为全量 1:1。

## 未实现范围（总体目标仍需后续轮次）

1. **JetStream 其余部分**：push/pull/durable/ephemeral 消费者、ACK/NAK/redelivery、
   KV、Object Store、STREAM.UPDATE/LIST/NAMES、MSG.DELETE、DIRECT.GET、带参数 PURGE、
   流限额执行、去重窗口、TTL/rollup、镜像/来源、file 存储、持久化/Raft、集群。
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

- v0.6.0 首次实现 JetStream 内存 Stream API 与发布确认；差分与 nats-py 互操作首轮均通过。
- `state.bytes` 为近似实现并明确只比较非零；消费者、持久化、复制等未实现，已列入范围外。
- 所有旧场景回归通过；干净环境运行结束后无残留临时目录或服务器进程。
