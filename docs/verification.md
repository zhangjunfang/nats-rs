# 验证方法与 v0.5.0 结果

验证日期：2026-12-21（Asia/Shanghai）。基线：`nats-server v2.15.4`，
提交 `0045630c9d65e23d6173642b071d4c5d78d0de87`。

## 干净环境定义

`scripts/clean-test.sh` 不复用上一次的构建产物、依赖目录或测试证书：

1. `mktemp -d /tmp/nats-rs-clean.XXXXXXXX` 创建全新 `WORK_ROOT`。
2. `CARGO_HOME`、`CARGO_TARGET_DIR`、`PIP_CACHE_DIR` 全部指向本次 `WORK_ROOT`。
3. `nats-py==2.17.0` 安装到 `WORK_ROOT/pydeps`。
4. 从 GitHub 官方 v2.15.4 release 下载 `SHA256SUMS` 与 Linux amd64 tar.gz，校验 SHA-256
   后解包到 `WORK_ROOT/reference`；网络重试只重新下载，不复用旧二进制。
5. 每个差分场景独立启动进程、随机空闲端口；TLS 证书在本次临时目录用 OpenSSL 重新生成；
   结束后 SIGTERM，超时才 SIGKILL。
6. `EXIT` trap 删除整个 `WORK_ROOT`（依赖、构建产物、参考二进制、证书、配置、日志）。
7. 验证后显式检查 `/tmp/nats-rs-clean.*` 无残留、无 `nats-server`/`nats-rs` 进程。

环境记录见 [clean-environment.txt](../artifacts/verification/v0.5.0/clean-environment.txt)。
本轮运行环境：Ubuntu 22.04 WSL（此前验证环境在轮次间被环境重置，已重新导入恢复；
一次完整干净测试在恢复后的环境运行）。实际软件版本：`rustc 1.100.1`、`cargo 1.100.1`、
`Python 3.10.12`、`OpenSSL 3.0.2`、`git 2.34.1`、`nats-py 2.17.0`。

## 一键复现

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

可通过 `ARTIFACT_DIR=/path` 覆盖输出目录（默认 `artifacts/verification/v0.5.0/`），
`KEEP_WORK=1` 保留临时根目录用于排查。

## 实际结果（干净环境运行）

脚本共 15 步；以下结果与 `summary.json` 的 `checks` 对应：

| 步骤/检查 | 结果 | 证据 |
|---|---|---|
| 官方二进制校验 | tar.gz SHA-256 校验 `OK` | [reference-checksum.log](../artifacts/verification/v0.5.0/reference-checksum.log) |
| 代码格式 | `cargo fmt --all --check` 通过 | [01-cargo-fmt.log](../artifacts/verification/v0.5.0/01-cargo-fmt.log) |
| 静态检查 | `cargo clippy --all-targets --locked -- -D warnings` 通过 | [02-cargo-clippy.log](../artifacts/verification/v0.5.0/02-cargo-clippy.log) |
| Rust 测试 | 29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring = **62 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.5.0/03-cargo-test.log) |
| Release 构建 | `cargo build --release --locked` 通过 | [04-cargo-build-release.log](../artifacts/verification/v0.5.0/04-cargo-build-release.log) |
| 版本文档同步 | 产物 `0.5.0`、目标 `2.15.4`、12 场景、60 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.5.0/05-version-check.log) |
| 核心差分 | S01-S05 **164/164** 事件一致；S06 队列不变量 **13/13** | [06-differential.log](../artifacts/verification/v0.5.0/06-differential.log)、[differential-report.json](../artifacts/verification/v0.5.0/differential-report.json) |
| 治理差分 | S07 48、S08 7、S09 37，共 **92** 事件一致 | [07-governance-differential.log](../artifacts/verification/v0.5.0/07-governance-differential.log)、[governance-report.json](../artifacts/verification/v0.5.0/governance-report.json) |
| 授权差分 | S10 multiuser 91、default 24、simple block 14，共 **129** 事件一致 | [08-authorization-differential.log](../artifacts/verification/v0.5.0/08-authorization-differential.log)、[authorization-report.json](../artifacts/verification/v0.5.0/authorization-report.json) |
| TLS 差分 | S11 basic 10、mTLS 10、handshake-first 10，共 **30** 事件 + 拒绝不变量一致 | [09-tls-differential.log](../artifacts/verification/v0.5.0/09-tls-differential.log)、[tls-report.json](../artifacts/verification/v0.5.0/tls-report.json) |
| 监控差分 | S12 **11** 个归一化事件（6 NATS 帧 + 5 HTTP 响应）：healthz、varz 前后两次、connz、connz 订阅/分页；声明字段/计数一致 | [10-monitoring-differential.log](../artifacts/verification/v0.5.0/10-monitoring-differential.log)、[monitoring-report.json](../artifacts/verification/v0.5.0/monitoring-report.json) |
| 官方 nats-py 核心互操作 | 候选与参考均通过 | [interop-candidate.json](../artifacts/verification/v0.5.0/interop-candidate.json)、[interop-reference.json](../artifacts/verification/v0.5.0/interop-reference.json) |
| 官方 nats-py 治理互操作 | 候选与参考均通过 | [interop-governance-candidate.json](../artifacts/verification/v0.5.0/interop-governance-candidate.json)、[interop-governance-reference.json](../artifacts/verification/v0.5.0/interop-governance-reference.json) |
| 官方 nats-py 授权互操作 | 候选与参考均通过 | [interop-authorization-candidate.json](../artifacts/verification/v0.5.0/interop-authorization-candidate.json)、[interop-authorization-reference.json](../artifacts/verification/v0.5.0/interop-authorization-reference.json) |
| 官方 nats-py TLS 互操作 | 候选与参考均通过（normal/mTLS/handshake-first、坏 CA/缺客户端证书拒绝） | [interop-tls-candidate.json](../artifacts/verification/v0.5.0/interop-tls-candidate.json)、[interop-tls-reference.json](../artifacts/verification/v0.5.0/interop-tls-reference.json) |

机器可读汇总：[summary.json](../artifacts/verification/v0.5.0/summary.json)。
旧版本证据保留在 `artifacts/verification/v0.1.0/` 至 `v0.4.0/`。

## “一致”的可验证含义

- 差分发送同一组客户端命令，解析完整服务器帧并按顺序保存；INFO 白名单仍为
  `server_id/port/client_id/git_commit/go/api_lvl/xkey`。
- S12 `/varz` 只比较 `monitoring.py:VARZ_FIELDS` 中声明的字段；动态值
  `server_id/port/http_port/start/now/uptime/mem/cores/gomaxprocs/cpu/config_load_time`
  归一化为 `<dynamic>`。`subscriptions` 因上游含内部 `$SYS/$G` 系统订阅而**不进入比较**；
  候选值只统计客户端订阅。
- `/connz` 比较 `num_connections/total/offset/limit` 与每条连接的
  `cid/kind/type/ip/port/start/last_activity/uptime/idle/pending_bytes/in/out/subscriptions/
  name/lang/version/subscriptions_list`；cid/port/时间/uptime/idle 归一化，`rtt` 未实现且不比较。
- `/varz` 与 `/connz` 的 HTTP 状态、`Content-Type`、CORS 头由 `json_body` 断言；
  healthz 原始体要求精确 `{"status":"ok"}`。
- 监控测试用同一连接执行 SUB foo.*、SUB bar、PUB foo.a，验证 in_msgs=1、in_bytes=3、
  out_msgs=1、out_bytes=3，并检查订阅顺序 `["foo.*","bar"]` 与 `http_req_stats` 增长。
- “零误差”只适用于上述声明场景、字段投影与输入；不是完整 nats-server 声明。

## 未实现范围（总体目标仍需后续轮次）

1. **JetStream**：stream/consumer/KV/Object Store、持久化、复制、API、ACK/NAK、批量发布。
2. **集群与拓扑**：routes、gateway、leafnode、gossip、路由兴趣同步、队列权重、离线行为。
3. **传输高级项**：TLS allow_non_tls/verify optional/verify_and_map、cipher/curve 白名单、
   pinned certs、OCSP/CRL、WebSocket、route/leaf/gateway TLS、客户端出站 TLS、证书热重载。
4. **高级认证与多租户**：nkey/JWT/operator/account resolver、bcrypt、no_auth_user、认证 callout、
   多账户、queue-qualified 权限、allow_responses、权限模板、主题映射、导入导出。
5. **监控扩展**：`/subsz`、`/routez`、`/gatewayz`、`/leafz`、`/accountz`、`/jsz`、HTTPS 监控、
   HTTP 认证、connz auth/user/account/state/sort/detail 过滤、系统订阅与 Go 运行时统计。
6. **配置与运维**：完整 NATS 配置语言（include/env/变量/继承/reload）、完整 CLI、信号控制、
   监控除已声明端点外的运维能力、日志格式、lame duck、集群重连。
7. **协议扩展与限流**：MQTT、慢消费者/`max_pending` 执行、账户级限制、每连接统计、
   写截止时间、Gateway/Leafnode 专有命令。
8. **可观测性**：消息 trace、延迟指标、事件通知主题、`$SYS`、账户统计计数器。
9. **心跳细项**：每小时 RTT 重测、DisableShortFirstPing、集群/叶子/Gateway/WebSocket 专用配置。

## 本轮记录

- 恢复被环境重置的 WSL Ubuntu 22.04 后，重新安装 Rust 1.100.1 与构建工具，再跑干净验证。
- v0.5.0 新增 S12 监控差分首轮通过；同时通过 `/varz` 对照发现并修正
  `max_connect_line` 默认值（65536 → 4096），原有差分全部回归通过。
- 实现与声明边界见 S12 文档及本节；不把局部覆盖外推为全量 1:1。
