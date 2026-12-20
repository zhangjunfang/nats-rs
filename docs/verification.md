# 验证方法与 v0.23.0 结果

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

环境记录见 [clean-environment.txt](../artifacts/verification/v0.23.0/clean-environment.txt)；
恢复后的 Ubuntu 22.04 环境实际软件：`rustc 1.100.1`、`cargo 1.100.1`、`Python 3.10.12`、
`OpenSSL 3.0.2`、`git 2.34.1`、`nats-py 2.17.0`。

## 一键复现

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

`ARTIFACT_DIR=/path` 可覆盖报告目录（默认 `artifacts/verification/v0.23.0/`），
`KEEP_WORK=1` 可保留临时根目录排查。

## 实际结果（干净环境运行）

脚本共 51 步；结果与 `summary.json` 的 `checks` 对应：

| 检查 | 期望结果 | 证据 |
|---|---|---|
| 官方二进制校验 | tar.gz SHA-256 `OK` | [reference-checksum.log](../artifacts/verification/v0.23.0/reference-checksum.log) |
| 代码格式 | `cargo fmt --all --check` 通过 | [01-cargo-fmt.log](../artifacts/verification/v0.23.0/01-cargo-fmt.log) |
| 静态检查 | `cargo clippy --all-targets --locked -- -D warnings` 通过 | [02-cargo-clippy.log](../artifacts/verification/v0.23.0/02-cargo-clippy.log) |
| Rust 测试 | 29 单元 + 15 core + 8 governance + 6 authorization + 3 TLS + 3 monitoring + 19 JetStream = **83 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.23.0/03-cargo-test.log) |
| Release 构建 | `cargo build --release --locked` 通过 | [04-cargo-build-release.log](../artifacts/verification/v0.23.0/04-cargo-build-release.log) |
| 版本文档同步 | 产物 `0.23.0`、目标 `2.15.4`、30 场景、150 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.23.0/05-version-check.log) |
| 核心差分 | S01-S05 164/164 事件一致；S06 队列不变量 13/13 | [06-differential.log](../artifacts/verification/v0.23.0/06-differential.log)、[differential-report.json](../artifacts/verification/v0.23.0/differential-report.json) |
| 治理/授权差分 | S07-S09 92 事件；S10 129 事件一致 | [07-governance-differential.log](../artifacts/verification/v0.23.0/07-governance-differential.log)、[08-authorization-differential.log](../artifacts/verification/v0.23.0/08-authorization-differential.log) |
| TLS 差分 | S11 各 10，共 30 事件 + 拒绝不变量一致 | [09-tls-differential.log](../artifacts/verification/v0.23.0/09-tls-differential.log)、[tls-report.json](../artifacts/verification/v0.23.0/tls-report.json) |
| monitoring 差分 | S12 11 个归一化事件一致 | [10-monitoring-differential.log](../artifacts/verification/v0.23.0/10-monitoring-differential.log)、[monitoring-report.json](../artifacts/verification/v0.23.0/monitoring-report.json) |
| JetStream 差分 | S13 14；S14 9；S15 11；S16 7；S17 9；S18 14；S19 7；S20 16；S21 22；S22 8；S23 6；S24 11；S25 3；S26 14；S27 22；S28 10 事件一致 | `11-jetstream-differential.log` 至 `26-jetstream-kv-live-watch-differential.log` 及对应 report JSON |
| Monitoring `/healthz` 差分 | S29 36 个归一化事件一致（nojs 16 + js 20） | [67-monitoring-healthz-differential.log](../artifacts/verification/v0.23.0/67-monitoring-healthz-differential.log)、[monitoring-healthz-report.json](../artifacts/verification/v0.23.0/monitoring-healthz-report.json) |
| Authorization `no_auth_user` 差分 | S30 **11 个归一化事件一致**：INFO auth_required `<absent>`/1048576；无凭据 guest publish/sub 0 错误；alice publish/sub denied true；显式 guest/alice 连接与允许发布；错误密码/未知用户 auth-error true；config nousers/missing failed true + 精确文案 | [70-authorization-no-auth-user-differential.log](../artifacts/verification/v0.23.0/70-authorization-no-auth-user-differential.log)、[authorization-no-auth-user-report.json](../artifacts/verification/v0.23.0/authorization-no-auth-user-report.json) |
| nats-py 核心/治理/授权/TLS 互操作 | 各套候选与参考均通过 | `interop-*.json` 与 `27-` 至 `34-` 日志；核心 [interop-candidate.json](../artifacts/verification/v0.23.0/interop-candidate.json) |
| nats-py JetStream 各套互操作 | 候选与参考均通过 | 对应 `interop-jetstream*.json`；healthz 互操作 [interop-monitoring-healthz-candidate.json](../artifacts/verification/v0.23.0/interop-monitoring-healthz-candidate.json) |
| nats-py `no_auth_user` 互操作 | 候选与参考均通过：INFO 无 auth_required；无凭据 guest 可发布 guest.ok/订阅 guest.>，发布 alice.x/订阅 alice.> 触发 permissions violation 回调；显式 guest/alice 可发布；错误密码/未知用户 Authorization Violation；两种非法配置失败且文案匹配 | [interop-authorization-no-auth-user-candidate.json](../artifacts/verification/v0.23.0/interop-authorization-no-auth-user-candidate.json)、[interop-authorization-no-auth-user-reference.json](../artifacts/verification/v0.23.0/interop-authorization-no-auth-user-reference.json) |

机器可读汇总：[summary.json](../artifacts/verification/v0.23.0/summary.json)。
旧版本证据保留在 `artifacts/verification/v0.1.0/` 至 `v0.22.0/`。

## “一致”的可验证含义

- 既有核心/治理/授权/TLS/monitoring/JetStream/healthz 各场景的归一化与投影同前。
- S30 差分比较参考与候选的 11 个归一化事件：
  - INFO：auth_required 不存在（`<absent>`）、max_payload=1048576；
  - 无凭据连接被赋予 guest permissions：PUB guest.ok 无错误；PUB alice.x 触发
    permissions violation for publish；SUB guest.sub.> 无错误；SUB alice.> 触发
    permissions violation for subscription；
  - 显式 guest/guestpw、alice/secret 连接成功（INFO `<absent>`）且发布各自允许主题无错误；
  - guest/错误密码、nobody/x → 连接失败且错误为 Authorization Violation；
  - 配置 `no_auth_user=guest` 无 users、`no_auth_user=missing` 存在 users 时进程失败，
    提取的错误文案分别为：
    `no_auth_user: "guest" present, but users/nkeys are not defined` 与
    `no_auth_user: "missing" not present as user or nkey in authorization block or account configuration`
    （规范化为 failed=true + message；不比较退出码/日志前缀）。
- nats-py `no_auth_user` 互操作显式断言 INFO 省略 auth_required、guest 权限允许/拒绝回调、
  显式 creds、错误 creds、两种配置校验文案，参考与候选一致。
- 限制：只支持顶层 `no_auth_user` + `authorization.users` 的 user/password；不支持 nkeys/JWT/operator/
  多账户/websocket/mqtt/leaf/account 级覆盖；不比较非法配置退出码/前缀；nats.py 不发送
  password-only CONNECT，该 wire 组合未差分；未覆盖证书用户/TLS verify_and_map、仅 token/仅 username。
- “零误差”只适用于已声明场景、字段与投影；不把局部覆盖外推为全量 1:1。

## 未实现范围（总体目标仍需后续轮次）

1. **JetStream / KV**：discard_new_per_subject/max_consumers；per-subject bytes/文件占用/压缩/副本大小；
   subjects overlap 检查；consumer 配置变更/迁移、PAUSE/RESUME/GET/RESET/priority/pinned；
   ordered consumer 完整 flow control/heartbeat/重置/重连恢复/inactive GC；KV direct 高级/
   object store/TTL；DIRECT.GET mirror/source/batch；通用流限额执行、max_deliver/max_ack_pending、
   file 持久化、Raft、集群；后台 TTL timer。
2. **集群与拓扑**：routes、gateway、leafnode、gossip、路由兴趣同步、队列权重、离线行为。
3. **传输高级项**：TLS allow_non_tls/verify optional/verify_and_map、cipher/curve 白名单、
   pinned certs、OCSP/CRL、WebSocket、route/leaf/gateway TLS、客户端出站 TLS、证书热重载。
4. **高级认证与多租户**：nkey/JWT/operator/account resolver、bcrypt、认证 callout、多账户、
   queue-qualified 权限、allow_responses、权限模板、主题映射、导入导出；no_auth_user 仅 users 子集。
5. **监控扩展**：`/subsz`、`/routez`、`/gatewayz`、`/leafz`、`/accountz`、`/jsz`、HTTPS 监控、
   HTTP 认证、connz 过滤、系统订阅与 Go 运行时统计、真实 file stream 健康扫描/consumer 检查。
6. **配置与运维**：完整 NATS 配置语言、完整 CLI、信号控制、其它监控端点、日志格式、lame duck。
7. **协议扩展与限流**：MQTT、慢消费者/`max_pending` 执行、账户级限制、写截止时间、
   Gateway/Leafnode 专有命令。
8. **可观测性**：消息 trace、延迟指标、事件通知主题、`$SYS`、账户统计计数器。
9. **心跳细项**：每小时 RTT 重测、DisableShortFirstPing、集群/叶子/Gateway/WebSocket 专用配置。

## 本轮记录

- v0.23.0 实现 S30 `no_auth_user`：配置顶层解析与 users 校验、空凭据回退 named user 权限、
  INFO 隐藏 auth_required（varz 保留 true）、显式/错误凭据语义；新增 Rust 集成测试、
  11 事件差分、nats-py 互操作，全部通过。
- 明确仅 users 子集，不覆盖 nkey/JWT/operator/多账户、websocket/mqtt/leaf/account 级覆盖、
  password-only wire/证书用户；不比较配置退出码/前缀，详见 S30 文档。
