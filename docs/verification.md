# 验证方法与 v0.20.0 结果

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

环境记录见 [clean-environment.txt](../artifacts/verification/v0.20.0/clean-environment.txt)；
恢复后的 Ubuntu 22.04 环境实际软件：`rustc 1.100.1`、`cargo 1.100.1`、`Python 3.10.12`、
`OpenSSL 3.0.2`、`git 2.34.1`、`nats-py 2.17.0`。

## 一键复现

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

`ARTIFACT_DIR=/path` 可覆盖报告目录（默认 `artifacts/verification/v0.20.0/`），
`KEEP_WORK=1` 可保留临时根目录排查。

## 实际结果（干净环境运行）

脚本共 45 步；结果与 `summary.json` 的 `checks` 对应：

| 检查 | 期望结果 | 证据 |
|---|---|---|
| 官方二进制校验 | tar.gz SHA-256 `OK` | [reference-checksum.log](../artifacts/verification/v0.20.0/reference-checksum.log) |
| 代码格式 | `cargo fmt --all --check` 通过 | [01-cargo-fmt.log](../artifacts/verification/v0.20.0/01-cargo-fmt.log) |
| 静态检查 | `cargo clippy --all-targets --locked -- -D warnings` 通过 | [02-cargo-clippy.log](../artifacts/verification/v0.20.0/02-cargo-clippy.log) |
| Rust 测试 | 29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 18 JetStream = **80 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.20.0/03-cargo-test.log) |
| Release 构建 | `cargo build --release --locked` 通过 | [04-cargo-build-release.log](../artifacts/verification/v0.20.0/04-cargo-build-release.log) |
| 版本文档同步 | 产物 `0.20.0`、目标 `2.15.4`、27 场景、135 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.20.0/05-version-check.log) |
| 核心差分 | S01-S05 164/164 事件一致；S06 队列不变量 13/13 | [06-differential.log](../artifacts/verification/v0.20.0/06-differential.log)、[differential-report.json](../artifacts/verification/v0.20.0/differential-report.json) |
| 治理/授权差分 | S07-S09 92 事件；S10 129 事件一致 | [07-governance-differential.log](../artifacts/verification/v0.20.0/07-governance-differential.log)、[08-authorization-differential.log](../artifacts/verification/v0.20.0/08-authorization-differential.log) |
| TLS 差分 | S11 各 10，共 30 事件 + 拒绝不变量一致 | [09-tls-differential.log](../artifacts/verification/v0.20.0/09-tls-differential.log)、[tls-report.json](../artifacts/verification/v0.20.0/tls-report.json) |
| monitoring 差分 | S12 11 个归一化事件一致（subscriptions_list 集合排序投影） | [10-monitoring-differential.log](../artifacts/verification/v0.20.0/10-monitoring-differential.log)、[monitoring-report.json](../artifacts/verification/v0.20.0/monitoring-report.json) |
| JetStream 差分 | S13 14；S14 9；S15 11；S16 7；S17 9；S18 14；S19 7；S20 16；S21 22；S22 8；S23 6；S24 11；S25 3；S26 14 事件一致 | `11-jetstream-differential.log` 至 `24-jetstream-stream-names-differential.log` 及对应 report JSON |
| JetStream Max Bytes 差分 | S27 **22 个归一化事件一致**：bytes-pub/state×3（精确 28/74/107）、limitold-pub/state×4（始终1条26B）、toobig-pub/state（空流 first2 last1）、discardnew-pub×3/state（10077 maximum bytes exceeded）、dntoobig-pub/state（0/0/0/0） | [25-jetstream-max-bytes-differential.log](../artifacts/verification/v0.20.0/25-jetstream-max-bytes-differential.log)、[jetstream-max-bytes-report.json](../artifacts/verification/v0.20.0/jetstream-max-bytes-report.json) |
| nats-py 核心/治理/授权/TLS 互操作 | 各套候选与参考均通过 | `interop-*.json` 与 `26-` 至 `33-` 日志；核心 [interop-candidate.json](../artifacts/verification/v0.20.0/interop-candidate.json) |
| nats-py JetStream Stream/Consumer/Redelivery/Push/Admin/Cleanup/Direct/KV/Limits/ConsumerAdmin/KVWatch/TTL/DirectKV/StreamDiscovery 互操作 | 候选与参考均通过 | 对应 `interop-jetstream*.json`；stream discovery 示例 [interop-jetstream-stream-discovery-candidate.json](../artifacts/verification/v0.20.0/interop-jetstream-stream-discovery-candidate.json) |
| nats-py JetStream Max Bytes 互操作 | 候选与参考均通过：state.bytes 28/74/107；LIMITOLD 四轮 messages1 bytes26 first=last=i；TOOBIG state 0/0/2/1；DISCARDNEW hello1 接受、hello2/3 抛 ServiceUnavailableError err_code10077 description "maximum bytes exceeded"、state1/26/1/1；DNTOOBIG 首条拒绝 state0/0/0/0 | [interop-jetstream-maxbytes-candidate.json](../artifacts/verification/v0.20.0/interop-jetstream-maxbytes-candidate.json)、[interop-jetstream-maxbytes-reference.json](../artifacts/verification/v0.20.0/interop-jetstream-maxbytes-reference.json) |

机器可读汇总：[summary.json](../artifacts/verification/v0.20.0/summary.json)。
旧版本证据保留在 `artifacts/verification/v0.1.0/` 至 `v0.19.0/`。

## “一致”的可验证含义

- 既有核心/治理/授权/TLS/monitoring/JetStream 各场景的归一化与投影同前。
- S27 差分比较参考与候选的 22 个归一化事件（State 含精确 bytes）：
  - BYTES：bytes.a/hello（subject7+payload5+16=28）→ bytes28；
    再 bytes.a/hello + headers `X: y`（原始块18）→ 28+7+5+18+16=74；
    bytes.longer/hello（12+5+16=33）→ 107；
  - LIMITOLD max_bytes=50，mb.a/hello1..4 各记录 4+6+16=26：四轮发布 ack seq1..4；
    每轮 state messages1、bytes26、first_seq=last_seq=当前 seq、num_subjects1；
  - TOOBIG max_bytes=10，tb.a/hello（3+5+16=24）：ack seq1；
    state messages0、bytes0、first_seq2=last_seq1+1、last_seq1、num_subjects缺省0；
  - DISCARDNEW max_bytes=50 discard=new：dn.a/hello1→seq1；
    dn.a/hello2/3→error {code503, err_code10077, description "maximum bytes exceeded"}、stream DISCARDNEW、seq0；
    state messages1、bytes26、first_seq1、last_seq1；
  - DNTOOBIG max_bytes=10 discard=new：dt.a/hello→同 10077 错误、seq0；
    state messages0、bytes0、first_seq0、last_seq0。
- nats-py Max Bytes 互操作还验证 StreamState.bytes 精确值、max_bytes old 驱逐状态、
  ServiceUnavailableError 的 err_code/description 与拒绝不改变 state/seq，参考与候选一致。
- 限制：bytes 公式仅验证无/普通 header 块；max_bytes 只全局 old/new；不验证多行/重复/空 header、
  per-subject bytes/file/压缩/副本/集群；与 max_msgs 同时超限错误优先级未单独差分；
  无后台 TTL timer/file/Raft。
- “零误差”只适用于已声明场景、字段与投影；不把局部覆盖外推为全量 1:1。

## 未实现范围（总体目标仍需后续轮次）

1. **JetStream / KV**：discard_new_per_subject/max_consumers；per-subject bytes/文件占用/压缩/副本大小；
   subjects overlap 检查；consumer 配置变更/迁移、PAUSE/RESUME/GET/RESET/priority/pinned；
   ordered consumer 完整 flow control/heartbeat/重置/重连恢复/inactive GC；KV direct=true 高级/
   object store/TTL；DIRECT.GET mirror/source/batch；通用流限额执行、max_deliver/max_ack_pending、
   file 持久化、Raft、集群；后台 TTL timer。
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

- v0.20.0 对齐 State.bytes 精确公式并实现 max_bytes（discard old 插入后驱逐/单条超限立即淘汰、
  discard new 预检拒绝 503/10077 maximum bytes exceeded seq0、空流边界）；
  Rust、22 事件差分、nats-py max_bytes 互操作首轮通过。
- 明确 bytes 公式（subject+原 headers 块+payload+16）在已测无 header/普通 header 块消息上
  与参考逐字节一致；旧差分继续使用 bytes_nonzero 投影并通过全量 clean-test 回归。
- 明确只实现全局 max_bytes old/new，未覆盖 per-subject/file/副本/压缩等，详见 S27 文档。
