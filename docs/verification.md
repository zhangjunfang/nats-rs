# 验证方法与 v0.17.0 结果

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

环境记录见 [clean-environment.txt](../artifacts/verification/v0.17.0/clean-environment.txt)；
恢复后的 Ubuntu 22.04 环境实际软件：`rustc 1.100.1`、`cargo 1.100.1`、`Python 3.10.12`、
`OpenSSL 3.0.2`、`git 2.34.1`、`nats-py 2.17.0`。

## 一键复现

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

`ARTIFACT_DIR=/path` 可覆盖报告目录（默认 `artifacts/verification/v0.17.0/`），
`KEEP_WORK=1` 可保留临时根目录排查。

## 实际结果（干净环境运行）

脚本共 39 步；结果与 `summary.json` 的 `checks` 对应：

| 检查 | 期望结果 | 证据 |
|---|---|---|
| 官方二进制校验 | tar.gz SHA-256 `OK` | [reference-checksum.log](../artifacts/verification/v0.17.0/reference-checksum.log) |
| 代码格式 | `cargo fmt --all --check` 通过 | [01-cargo-fmt.log](../artifacts/verification/v0.17.0/01-cargo-fmt.log) |
| 静态检查 | `cargo clippy --all-targets --locked -- -D warnings` 通过 | [02-cargo-clippy.log](../artifacts/verification/v0.17.0/02-cargo-clippy.log) |
| Rust 测试 | 29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 15 JetStream = **77 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.17.0/03-cargo-test.log) |
| Release 构建 | `cargo build --release --locked` 通过 | [04-cargo-build-release.log](../artifacts/verification/v0.17.0/04-cargo-build-release.log) |
| 版本文档同步 | 产物 `0.17.0`、目标 `2.15.4`、24 场景、120 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.17.0/05-version-check.log) |
| 核心差分 | S01-S05 164/164 事件一致；S06 队列不变量 13/13 | [06-differential.log](../artifacts/verification/v0.17.0/06-differential.log)、[differential-report.json](../artifacts/verification/v0.17.0/differential-report.json) |
| 治理/授权差分 | S07-S09 92 事件；S10 129 事件一致 | [07-governance-differential.log](../artifacts/verification/v0.17.0/07-governance-differential.log)、[08-authorization-differential.log](../artifacts/verification/v0.17.0/08-authorization-differential.log) |
| TLS 差分 | S11 各 10，共 30 事件 + 拒绝不变量一致 | [09-tls-differential.log](../artifacts/verification/v0.17.0/09-tls-differential.log)、[tls-report.json](../artifacts/verification/v0.17.0/tls-report.json) |
| monitoring 差分 | S12 11 个归一化事件一致 | [10-monitoring-differential.log](../artifacts/verification/v0.17.0/10-monitoring-differential.log)、[monitoring-report.json](../artifacts/verification/v0.17.0/monitoring-report.json) |
| JetStream 差分 | S13 14；S14 9；S15 11；S16 7；S17 9；S18 14；S19 7；S20 16；S21 22；S22 8；S23 6 事件一致 | `11-jetstream-differential.log` 至 `21-jetstream-kv-watch-differential.log` 及对应 report JSON |
| JetStream TTL 差分 | S24 **11 个归一化事件一致**：ttl-create-config、ttl-pub-1/2/3、ttl-immediate-state、ttl-expired-state、ttl-get-expired-1/3、ttl-pub-4、ttl-after-publish-state、ttl-after-second-expire-state | [22-jetstream-ttl-differential.log](../artifacts/verification/v0.17.0/22-jetstream-ttl-differential.log)、[jetstream-ttl-report.json](../artifacts/verification/v0.17.0/jetstream-ttl-report.json) |
| nats-py 核心/治理/授权/TLS 互操作 | 各套候选与参考均通过 | `interop-*.json` 与 `23-` 至 `30-` 日志；核心 [interop-candidate.json](../artifacts/verification/v0.17.0/interop-candidate.json) |
| nats-py JetStream Stream/Consumer/Redelivery/Push/Admin/Cleanup/Direct/KV/Limits/ConsumerAdmin/KVWatch 互操作 | 候选与参考均通过 | 对应 `interop-jetstream*.json`；KV watch 示例 [interop-jetstream-kv-watch-candidate.json](../artifacts/verification/v0.17.0/interop-jetstream-kv-watch-candidate.json) |
| nats-py JetStream TTL 互操作 | 候选与参考均通过：max_age=0.6、duplicate_window=0.6、发布 rev1..3、立即 state 3/1/3、sleep0.9 后 state0/4/3、GET seq1/3 NotFoundError 404/10037/no message found、发布 seq4、state1/4/4、再次过期 state0/5/4 | [interop-jetstream-ttl-candidate.json](../artifacts/verification/v0.17.0/interop-jetstream-ttl-candidate.json)、[interop-jetstream-ttl-reference.json](../artifacts/verification/v0.17.0/interop-jetstream-ttl-reference.json) |

机器可读汇总：[summary.json](../artifacts/verification/v0.17.0/summary.json)。
旧版本证据保留在 `artifacts/verification/v0.1.0/` 至 `v0.16.0/`。

## “一致”的可验证含义

- 既有核心/治理/授权/TLS/monitoring/JetStream 各场景的归一化与投影同前。
- S24 差分比较参考与候选的 11 个归一化事件：
  - ttl-create-config：config name/subjects/storage/max_age=600000000ns/
    duplicate_window=600000000ns（min(120s,max_age)）/allow_msg_ttl=false；
  - ttl-pub-1/2/3：PubAck JSON stream=TTL seq1..3；
  - ttl-immediate-state：messages3、first_seq1、last_seq3、consumer_count0、
    num_subjects1、num_deleted缺省0、bytes 非零、first/last_ts 存在；
  - sleep0.9s 后 ttl-expired-state：messages0、first_seq4=last_seq+1、last_seq3、
    num_subjects缺省0、num_deleted0、bytes 非零 false、first_ts 不存在、last_ts 存在；
  - ttl-get-expired-1/3：stream_msg_get_response error code404 err_code10037
    description "no message found"；
  - ttl-pub-4：PubAck seq4；ttl-after-publish-state：messages1、first_seq4、last_seq4、
    num_subjects1、bytes 非零、first/last_ts 存在；
  - 再 sleep0.9s 后 ttl-after-second-expire-state：messages0、first_seq5、last_seq4、
    first_ts 不存在、last_ts 存在、无 num_subjects/num_deleted。
- nats-py TTL 互操作还验证 `max_age==0.6` 与 `duplicate_window==0.6` 秒、state 断言、
  NotFoundError 的 code/err_code/description、过期后发布 seq4 与再次过期边界，参考与候选一致。
- S12 connz 投影修复：参考返回的 `subscriptions_list` 顺序来自 Go map 遍历，不稳定；
  差分对 `subscriptions_list` 排序后按集合比较（不声称匹配无序实现细节），
  本次干净环境回归因此稳定通过。
- 限制：TTL 为惰性过期，无后台 timer/主动清理；不清理 consumer pending/ack 状态；
  不执行 per-message TTL/max_bytes/discard_new_per_subject/max_consumers/file/Raft。
- “零误差”只适用于已声明场景、字段与投影；不把局部覆盖外推为全量 1:1。

## 未实现范围（总体目标仍需后续轮次）

1. **JetStream / KV**：max_bytes、discard_new_per_subject/max_consumers；subjects overlap 检查；
   consumer 配置变更/迁移、PAUSE/RESUME/GET/RESET/priority/pinned；ordered consumer 完整
   flow control/heartbeat/重置/重连恢复/inactive GC；KV direct KV/object store/TTL；
   DIRECT.GET 用户 headers 合并；通用流限额执行、max_deliver/max_ack_pending、file 持久化、
   Raft、集群；后台 TTL timer/主动清理与 consumer pending TTL 交互。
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

- v0.17.0 新增 Stream max_age TTL 惰性过期（发布/API/consumer 前清理）与序列边界；
  Rust、11 事件差分、nats-py max_age 互操作首轮通过。
- 对齐上游：空流过期 first_seq=last_seq+1、first_ts 归零、last_seq/last_ts 保留、
  num_subjects/num_deleted 不输出；过期 GET 404/10037 no message found；
  create 默认 duplicate_window=min(120s,max_age)（0.6s case 与参考一致）。
- 明确差异：惰性过期无 timer、不清理 consumer pending、不执行 per-message TTL/max_bytes 等，详见 S24 文档。
