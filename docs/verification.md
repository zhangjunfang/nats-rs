# 验证方法与 v0.26.0 结果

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

环境记录见 [clean-environment.txt](../artifacts/verification/v0.26.0/clean-environment.txt)；
恢复后的 Ubuntu 22.04 环境实际软件：`rustc 1.100.1`、`cargo 1.100.1`、`Python 3.10.12`、
`OpenSSL 3.0.2`、`git 2.34.1`、`nats-py 2.17.0`。

## 一键复现

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

`ARTIFACT_DIR=/path` 可覆盖报告目录（默认 `artifacts/verification/v0.26.0/`），
`KEEP_WORK=1` 可保留临时根目录排查。

## 实际结果（干净环境运行）

脚本共 57 步；结果与 `summary.json` 的 `checks` 对应：

| 检查 | 期望结果 | 证据 |
|---|---|---|
| 官方二进制校验 | tar.gz SHA-256 `OK` | [reference-checksum.log](../artifacts/verification/v0.26.0/reference-checksum.log) |
| 代码格式 | `cargo fmt --all --check` 通过 | [01-cargo-fmt.log](../artifacts/verification/v0.26.0/01-cargo-fmt.log) |
| 静态检查 | `cargo clippy --all-targets --locked -- -D warnings` 通过 | [02-cargo-clippy.log](../artifacts/verification/v0.26.0/02-cargo-clippy.log) |
| Rust 测试 | 29 单元 + 15 core + 8 governance + 6 authorization + 3 TLS + 6 monitoring + 19 JetStream = **86 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.26.0/03-cargo-test.log) |
| Release 构建 | `cargo build --release --locked` 通过 | [04-cargo-build-release.log](../artifacts/verification/v0.26.0/04-cargo-build-release.log) |
| 版本文档同步 | 产物 `0.26.0`、目标 `2.15.4`、33 场景、165 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.26.0/05-version-check.log) |
| 核心差分 | S01-S05 164/164 事件一致；S06 队列不变量 13/13 | [06-differential.log](../artifacts/verification/v0.26.0/06-differential.log)、[differential-report.json](../artifacts/verification/v0.26.0/differential-report.json) |
| 治理/授权差分 | S07-S09 92 事件；S10 129 事件一致 | [07-governance-differential.log](../artifacts/verification/v0.26.0/07-governance-differential.log)、[08-authorization-differential.log](../artifacts/verification/v0.26.0/08-authorization-differential.log) |
| TLS 差分 | S11 各 10，共 30 事件 + 拒绝不变量一致 | [09-tls-differential.log](../artifacts/verification/v0.26.0/09-tls-differential.log)、[tls-report.json](../artifacts/verification/v0.26.0/tls-report.json) |
| monitoring 差分 | S12 11 个归一化事件一致 | [10-monitoring-differential.log](../artifacts/verification/v0.26.0/10-monitoring-differential.log)、[monitoring-report.json](../artifacts/verification/v0.26.0/monitoring-report.json) |
| JetStream 差分 | S13 14；S14 9；S15 11；S16 7；S17 9；S18 14；S19 7；S20 16；S21 22；S22 8；S23 6；S24 11；S25 3；S26 14；S27 22；S28 10 事件一致 | `11-jetstream-differential.log` 至 `26-jetstream-kv-live-watch-differential.log` 及对应 report JSON |
| Monitoring `/healthz` 差分 | S29 36 个归一化事件一致（nojs 16 + js 20） | [67-monitoring-healthz-differential.log](../artifacts/verification/v0.26.0/67-monitoring-healthz-differential.log)、[monitoring-healthz-report.json](../artifacts/verification/v0.26.0/monitoring-healthz-report.json) |
| Authorization `no_auth_user` 差分 | S30 11 个归一化事件一致 | [70-authorization-no-auth-user-differential.log](../artifacts/verification/v0.26.0/70-authorization-no-auth-user-differential.log)、[authorization-no-auth-user-report.json](../artifacts/verification/v0.26.0/authorization-no-auth-user-report.json) |
| Topology monitoring 差分 | S31 7 个归一化事件一致 | [73-monitoring-topology-differential.log](../artifacts/verification/v0.26.0/73-monitoring-topology-differential.log)、[monitoring-topology-report.json](../artifacts/verification/v0.26.0/monitoring-topology-report.json) |
| Accountz monitoring 差分 | S32 3 个归一化事件一致；**有效 acc 详情未对齐（候选 501 vs 参考 200）** | [76-monitoring-accountz-differential.log](../artifacts/verification/v0.26.0/76-monitoring-accountz-differential.log)、[monitoring-accountz-report.json](../artifacts/verification/v0.26.0/monitoring-accountz-report.json) |
| Connz auth 差分 | S33 **5 个归一化事件一致**：`/connz?auth=1`、`?auth=true`（authorized_user 映射 noauth-guest→guest、alice-client→alice、bob-client→bob）；`/connz`、`?auth=0`（全 `<absent>` 字段不存在）；`?auth=maybe` 400 text/plain 精确 Go ParseBool 文案 | [79-monitoring-connz-auth-differential.log](../artifacts/verification/v0.26.0/79-monitoring-connz-auth-differential.log)、[monitoring-connz-auth-report.json](../artifacts/verification/v0.26.0/monitoring-connz-auth-report.json) |
| nats-py 核心/治理/授权/TLS 互操作 | 各套候选与参考均通过 | `interop-*.json` 与 `27-` 至 `34-` 日志；核心 [interop-candidate.json](../artifacts/verification/v0.26.0/interop-candidate.json) |
| nats-py JetStream 各套互操作 | 候选与参考均通过 | 对应 `interop-jetstream*.json`；healthz 互操作 [interop-monitoring-healthz-candidate.json](../artifacts/verification/v0.26.0/interop-monitoring-healthz-candidate.json) |
| nats-py no_auth_user/topology/accountz 互操作 | 候选与参考均通过 | 各 `interop-authorization-no-auth-user-*.json` / `interop-monitoring-topology-*.json` / `interop-monitoring-accountz-*.json` |
| nats-py connz auth 互操作 | 候选与参考均通过 5 检查：连接无凭据 guest、alice、bob 三个 nats-py 客户端；auth=1/true authorized 映射正确；`/connz`、`?auth=0` 字段不存在且 authorized 为 None；`?auth=maybe` 400 text 原文 | [interop-monitoring-connz-auth-candidate.json](../artifacts/verification/v0.26.0/interop-monitoring-connz-auth-candidate.json)、[interop-monitoring-connz-auth-reference.json](../artifacts/verification/v0.26.0/interop-monitoring-connz-auth-reference.json) |

机器可读汇总：[summary.json](../artifacts/verification/v0.26.0/summary.json)。
旧版本证据保留在 `artifacts/verification/v0.1.0/` 至 `v0.25.0/`。

## “一致”的可验证含义（含明确未对齐项）

- 既有核心/治理/授权/TLS/monitoring/JetStream/healthz/no_auth_user/topology/accountz 列表等场景同前。
- S33 差分比较 5 个归一化 connz auth 事件（状态码、Content-Type、按连接 name 投影的
  authorized_user 值/缺失、total/num_connections；忽略 cid/时间/计数）：
  - `auth=1`/`auth=true`：映射 `{noauth-guest:guest, alice-client:alice, bob-client:bob}`；
  - `/connz`、`auth=0`：连接对象无 `authorized_user` 字段（投影 `<absent>`），total=3；
  - `auth=maybe`：400 `text/plain; charset=utf-8`，body
    `Error decoding boolean for 'auth': strconv.ParseBool: parsing "maybe": invalid syntax`。
- nats-py + HTTP 互操作在连接 3 客户端后断言上述 5 项及 authorized_user 字段缺失，参考与候选一致。
- 限制：只验证 users/no_auth_user/显式 user+password；token-only/simple token/nkey/JWT/TLS cert/
  verify_and_map/auth callout 未验证（候选 token-only 不输出字段，未列入对齐）；
  200 差分不比较 cid/时间/字节计数/subs=detail/sort/name/ip 过滤等；
- **v0.25 已知未对齐仍在**：`/accountz?acc=$G/$SYS` 详情候选 501、参考 200；不计入已对齐范围。
- “零误差”只适用于已声明场景、字段与投影；不把局部覆盖外推为全量 1:1。

## 未实现范围（总体目标仍需后续轮次）

1. **JetStream / KV**：discard_new_per_subject/max_consumers；per-subject bytes/文件占用/压缩/副本大小；
   subjects overlap 检查；consumer 配置变更/迁移、PAUSE/RESUME/GET/RESET/priority/pinned；
   ordered consumer 完整 flow control/heartbeat/重置/重连恢复/inactive GC；KV direct 高级/
   object store/TTL；DIRECT.GET mirror/source/batch；通用流限额执行、max_deliver/max_ack_pending、
   file 持久化、Raft、集群；后台 TTL timer。
2. **集群与拓扑**：routes、gateway、leafnode、gossip、路由兴趣同步、队列权重、离线行为、
   非空 `/routez`/`/gatewayz`/`/leafz` 详情。
3. **传输高级项**：TLS allow_non_tls/verify optional/verify_and_map、cipher/curve 白名单、
   pinned certs、OCSP/CRL、WebSocket、route/leaf/gateway TLS、客户端出站 TLS、证书热重载。
4. **高级认证与多租户**：nkey/JWT/operator/account resolver、bcrypt、认证 callout、多账户、
   queue-qualified 权限、allow_responses、权限模板、主题映射、导入导出；no_auth_user 仅 users 子集。
5. **监控扩展**：`/accountz?acc=<known>` 详情、`/subsz`、`/jsz`、非空拓扑详情、HTTPS 监控、
   HTTP 认证、connz 过滤、系统订阅与 Go 运行时统计、真实 file stream 健康扫描/consumer 检查。
6. **配置与运维**：完整 NATS 配置语言、完整 CLI、信号控制、其它监控端点、日志格式、lame duck。
7. **协议扩展与限流**：MQTT、慢消费者/`max_pending` 执行、账户级限制、写截止时间、
   Gateway/Leafnode 专有命令。
8. **可观测性**：消息 trace、延迟指标、事件通知主题、`$SYS`、账户统计计数器。
9. **心跳细项**：每小时 RTT 重测、DisableShortFirstPing、集群/叶子/Gateway/WebSocket 专用配置。

## 本轮记录

- v0.26.0 实现 S33 `/connz?auth=1` authorized_user 投影：保存 CONNECT 认证后用户名（users 匹配/
  no_auth_user guest/simple username），auth 真值输出，默认/auth=0 省略，非法 auth 400 text；
  新增 Rust monitoring 测试（6）、5 事件差分、nats-py 3 客户端 + HTTP 5 检查互操作，全部通过。
- 明确只对齐 users/no_auth_user/user+password 来源；token/nkey/JWT/TLS 用户未验证；
  v0.25 的 `/accountz?acc=<known>` 详情未对齐（候选 501）仍在，已保留说明。
