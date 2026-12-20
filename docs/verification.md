# 验证方法与 v0.14.0 结果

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

环境记录见 [clean-environment.txt](../artifacts/verification/v0.14.0/clean-environment.txt)；
恢复后的 Ubuntu 22.04 环境实际软件：`rustc 1.100.1`、`cargo 1.100.1`、`Python 3.10.12`、
`OpenSSL 3.0.2`、`git 2.34.1`、`nats-py 2.17.0`。

## 一键复现

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

`ARTIFACT_DIR=/path` 可覆盖报告目录（默认 `artifacts/verification/v0.14.0/`），
`KEEP_WORK=1` 可保留临时根目录排查。

## 实际结果（干净环境运行）

脚本共 33 步；结果与 `summary.json` 的 `checks` 对应：

| 检查 | 期望结果 | 证据 |
|---|---|---|
| 官方二进制校验 | tar.gz SHA-256 `OK` | [reference-checksum.log](../artifacts/verification/v0.14.0/reference-checksum.log) |
| 代码格式 | `cargo fmt --all --check` 通过 | [01-cargo-fmt.log](../artifacts/verification/v0.14.0/01-cargo-fmt.log) |
| 静态检查 | `cargo clippy --all-targets --locked -- -D warnings` 通过 | [02-cargo-clippy.log](../artifacts/verification/v0.14.0/02-cargo-clippy.log) |
| Rust 测试 | 29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 12 JetStream = **74 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.14.0/03-cargo-test.log) |
| Release 构建 | `cargo build --release --locked` 通过 | [04-cargo-build-release.log](../artifacts/verification/v0.14.0/04-cargo-build-release.log) |
| 版本文档同步 | 产物 `0.14.0`、目标 `2.15.4`、21 场景、105 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.14.0/05-version-check.log) |
| 核心差分 | S01-S05 164/164 事件一致；S06 队列不变量 13/13 | [06-differential.log](../artifacts/verification/v0.14.0/06-differential.log)、[differential-report.json](../artifacts/verification/v0.14.0/differential-report.json) |
| 治理/授权差分 | S07-S09 92 事件；S10 129 事件一致 | [07-governance-differential.log](../artifacts/verification/v0.14.0/07-governance-differential.log)、[08-authorization-differential.log](../artifacts/verification/v0.14.0/08-authorization-differential.log) |
| TLS 差分 | S11 各 10，共 30 事件 + 拒绝不变量一致 | [09-tls-differential.log](../artifacts/verification/v0.14.0/09-tls-differential.log)、[tls-report.json](../artifacts/verification/v0.14.0/tls-report.json) |
| monitoring 差分 | S12 11 个归一化事件一致 | [10-monitoring-differential.log](../artifacts/verification/v0.14.0/10-monitoring-differential.log)、[monitoring-report.json](../artifacts/verification/v0.14.0/monitoring-report.json) |
| JetStream 差分 | S13 14；S14 9；S15 11；S16 7；S17 9；S18 14；S19 7；S20 16 事件一致 | `11-jetstream-differential.log` 至 `18-jetstream-kv-differential.log` 及对应 report JSON |
| JetStream Limits 差分 | S21 **22 个归一化事件一致**：lim.a-1..5、limits-state、dn.a-1..5、discardnew-state、sz.a/b/c、size-state、dd.a-one/two/three/four、dedup-state、dedup-get-seq1 | [19-jetstream-limits-differential.log](../artifacts/verification/v0.14.0/19-jetstream-limits-differential.log)、[jetstream-limits-report.json](../artifacts/verification/v0.14.0/jetstream-limits-report.json) |
| nats-py 核心/治理/授权/TLS 互操作 | 各套候选与参考均通过 | `interop-*.json` 与 `20-` 至 `27-` 日志；核心 [interop-candidate.json](../artifacts/verification/v0.14.0/interop-candidate.json) |
| nats-py JetStream Stream/Consumer/Redelivery/Push/Admin/Cleanup/Direct/KV 互操作 | 候选与参考均通过 | 对应 `interop-jetstream*.json`；KV 示例 [interop-jetstream-kv-candidate.json](../artifacts/verification/v0.14.0/interop-jetstream-kv-candidate.json) |
| nats-py JetStream Limits 互操作 | 候选与参考均通过：max_msgs3 发布 5 条 ack seq1..5、state 3/3/5；discard=new 4/5 两条抛 10077；max_msg_size 6 字节抛 10054、空允许 seq2；Nats-Msg-Id 重复返回 seq1 duplicate true、state2 与 seq1=one；duplicate_window=120.0 | [interop-jetstream-limits-candidate.json](../artifacts/verification/v0.14.0/interop-jetstream-limits-candidate.json)、[interop-jetstream-limits-reference.json](../artifacts/verification/v0.14.0/interop-jetstream-limits-reference.json) |

机器可读汇总：[summary.json](../artifacts/verification/v0.14.0/summary.json)。
旧版本证据保留在 `artifacts/verification/v0.1.0/` 至 `v0.13.0/`。

## “一致”的可验证含义

- 既有核心/治理/授权/TLS/monitoring/JetStream 各场景的归一化与投影同前。
- S21 差分比较参考与候选的 22 个归一化事件：
  - `LIMITS` max_msgs=3（discard old）发布 lim.a 1..5：每次 PubAck JSON 一致（seq1..5），
    state messages3、first_seq3、last_seq5；bytes 只比较非零，时间只比较存在性；
  - `DISCARDNEW` max_msgs=3 discard=new：dn.a 1..3 ack seq1..3；
    dn.a 4/5 ack JSON `{"error":{"code":503,"err_code":10077,
    "description":"maximum messages exceeded"},"stream":"DISCARDNEW","seq":0}`；
    state messages3、first_seq1、last_seq3；
  - `SIZE` max_msg_size=5：sz.a 5 字节 seq1；sz.b 6 字节 error code400/err_code10054/
    description "message size exceeds maximum allowed"/stream SIZE/seq0；sz.c 空 payload seq2；
    state messages2、first_seq1、last_seq2；
  - `DEDUP` 默认 stream：dd.a one（id1）→ seq1；dd.a two（id1）→ seq1 duplicate:true；
    dd.a three（id2）→ seq2；dd.a four（id1）→ seq1 duplicate:true；
    state messages2、first_seq1、last_seq2；MSG.GET seq1 data base64 b25l（one）。
- nats-py Limits 互操作还断言 `duplicate_window==120.0`（stream config 默认规范化）、
  `ServiceUnavailableError`(10077)、`BadRequestError`(10054)、`PubAck.duplicate`、
  state 以及成功/拒绝路径与参考一致。
- 限制：max_bytes/max_age/discard_new_per_subject/max_consumers 不执行；
  max_msg_size 只按 payload；去重仅内存、按 elapsed 窗口；KV expected/rollup 交互不在本场景比较。
- “零误差”只适用于已声明场景、字段与投影；不把局部覆盖外推为全量 1:1。

## 未实现范围（总体目标仍需后续轮次）

1. **JetStream / KV**：通用 max_bytes/max_age/max_msg_size（仅 payload）/discard_new_per_subject/
   max_consumers；subjects overlap 检查；consumer 配置变更/迁移；KV history>1/watch/watchall/keys/
   purge_deletes/direct KV/object store；TTL 与大小驱逐、deny_delete/deny_purge 策略；
   DIRECT.GET 用户 headers 合并；消费者 LIST/NAMES；push/queue/ordered/flow control/heartbeat/
   push ack_wait timer；max_deliver/max_ack_pending 执行；file 持久化、Raft、集群。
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

- v0.14.0 新增 max_msgs（discard old/new）、max_msg_size、Nats-Msg-Id 去重与
  duplicate_window 默认规范；Rust、22 事件差分、nats-py Limits 互操作首轮通过。
- 对齐上游：discard=new 满返回 503/10077 `maximum messages exceeded` seq0；
  超 size 返回 400/10054 `message size exceeds maximum allowed` seq0；
  去重返回原 seq + `duplicate:true`；默认/0 duplicate_window 规范为 120s。
- 明确不执行 max_bytes/max_age/discard_new_per_subject/max_consumers，详见 S21 文档。
