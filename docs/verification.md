# 验证方法与 v0.21.0 结果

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

环境记录见 [clean-environment.txt](../artifacts/verification/v0.21.0/clean-environment.txt)；
恢复后的 Ubuntu 22.04 环境实际软件：`rustc 1.100.1`、`cargo 1.100.1`、`Python 3.10.12`、
`OpenSSL 3.0.2`、`git 2.34.1`、`nats-py 2.17.0`。

## 一键复现

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

`ARTIFACT_DIR=/path` 可覆盖报告目录（默认 `artifacts/verification/v0.21.0/`），
`KEEP_WORK=1` 可保留临时根目录排查。

## 实际结果（干净环境运行）

脚本共 47 步；结果与 `summary.json` 的 `checks` 对应：

| 检查 | 期望结果 | 证据 |
|---|---|---|
| 官方二进制校验 | tar.gz SHA-256 `OK` | [reference-checksum.log](../artifacts/verification/v0.21.0/reference-checksum.log) |
| 代码格式 | `cargo fmt --all --check` 通过 | [01-cargo-fmt.log](../artifacts/verification/v0.21.0/01-cargo-fmt.log) |
| 静态检查 | `cargo clippy --all-targets --locked -- -D warnings` 通过 | [02-cargo-clippy.log](../artifacts/verification/v0.21.0/02-cargo-clippy.log) |
| Rust 测试 | 29 单元 + 15 core + 8 governance + 5 authorization + 3 TLS + 2 monitoring + 19 JetStream = **81 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.21.0/03-cargo-test.log) |
| Release 构建 | `cargo build --release --locked` 通过 | [04-cargo-build-release.log](../artifacts/verification/v0.21.0/04-cargo-build-release.log) |
| 版本文档同步 | 产物 `0.21.0`、目标 `2.15.4`、28 场景、140 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.21.0/05-version-check.log) |
| 核心差分 | S01-S05 164/164 事件一致；S06 队列不变量 13/13 | [06-differential.log](../artifacts/verification/v0.21.0/06-differential.log)、[differential-report.json](../artifacts/verification/v0.21.0/differential-report.json) |
| 治理/授权差分 | S07-S09 92 事件；S10 129 事件一致 | [07-governance-differential.log](../artifacts/verification/v0.21.0/07-governance-differential.log)、[08-authorization-differential.log](../artifacts/verification/v0.21.0/08-authorization-differential.log) |
| TLS 差分 | S11 各 10，共 30 事件 + 拒绝不变量一致 | [09-tls-differential.log](../artifacts/verification/v0.21.0/09-tls-differential.log)、[tls-report.json](../artifacts/verification/v0.21.0/tls-report.json) |
| monitoring 差分 | S12 11 个归一化事件一致（subscriptions_list 集合排序投影） | [10-monitoring-differential.log](../artifacts/verification/v0.21.0/10-monitoring-differential.log)、[monitoring-report.json](../artifacts/verification/v0.21.0/monitoring-report.json) |
| JetStream 差分 | S13 14；S14 9；S15 11；S16 7；S17 9；S18 14；S19 7；S20 16；S21 22；S22 8；S23 6；S24 11；S25 3；S26 14；S27 22 事件一致 | `11-jetstream-differential.log` 至 `25-jetstream-max-bytes-differential.log` 及对应 report JSON |
| JetStream KV Live Watch 差分 | S28 **10 个归一化事件一致**：live-initial-none、live-a-v1、live-a-v2、live-del-a、live-b-bee、live-a-v3、live-after-idle-a-v4、watch-a-initial、watch-a-initial-none、watch-a-del | [26-jetstream-kv-live-watch-differential.log](../artifacts/verification/v0.21.0/26-jetstream-kv-live-watch-differential.log)、[jetstream-kv-live-watch-report.json](../artifacts/verification/v0.21.0/jetstream-kv-live-watch-report.json) |
| nats-py 核心/治理/授权/TLS 互操作 | 各套候选与参考均通过 | `interop-*.json` 与 `27-` 至 `34-` 日志；核心 [interop-candidate.json](../artifacts/verification/v0.21.0/interop-candidate.json) |
| nats-py JetStream Stream/Consumer/Redelivery/Push/Admin/Cleanup/Direct/KV/Limits/ConsumerAdmin/KVWatch/TTL/DirectKV/StreamDiscovery/MaxBytes 互操作 | 候选与参考均通过 | 对应 `interop-jetstream*.json`；max bytes 示例 [interop-jetstream-maxbytes-candidate.json](../artifacts/verification/v0.21.0/interop-jetstream-maxbytes-candidate.json) |
| nats-py JetStream KV Live Watch 互操作 | 候选与参考均通过：初始 None、live updates a v1/v2、DEL a、b bee、a v3、sleep6s 后 a v4、watch-a initial v4 + None 完成标记、delete 后 DEL rev7 | [interop-jetstream-kv-live-watch-candidate.json](../artifacts/verification/v0.21.0/interop-jetstream-kv-live-watch-candidate.json)、[interop-jetstream-kv-live-watch-reference.json](../artifacts/verification/v0.21.0/interop-jetstream-kv-live-watch-reference.json) |

机器可读汇总：[summary.json](../artifacts/verification/v0.21.0/summary.json)。
旧版本证据保留在 `artifacts/verification/v0.1.0/` 至 `v0.20.0/`。

## “一致”的可验证含义

- 既有核心/治理/授权/TLS/monitoring/JetStream 各场景的归一化与投影同前。
- S28 差分比较参考与候选的 10 个归一化 watch 事件：
  - bucket CFG memory history=3 空初始；打开 watchall 后初始标记 `None`；
  - live updates（每项 key/value/revision/operation/delta）：
    (a,v1,1,None,0)、(a,v2,2,None,0)、(a,"",3,DEL,0)、(b,bee,4,None,0)、(a,v3,5,None,0)；
  - 等待 6 秒（> ordered consumer idle_heartbeat=5s）后 put a=v4 → (a,v4,6,None,0) 仍收到；
  - 重新 watch("a")：初始 (a,v4,6,None,0)，随后完成标记 None；
    再 delete a → live (a,"",7,DEL,0)；
  - 差分/互操作不比较随机 ephemeral 名称、时间戳/ACK timestamp。
- nats-py KV Live Watch 互操作显式断言上述 6 条 live updates（含6s idle）、初始 None、
  watch-a 初始 + None + DEL rev7，参考与候选一致。
- 说明：本轮无服务端 KV 存储逻辑变更（复用 v0.16 ordered push/last_per_subject/ack none/
  headers_only/剩余数 metadata 路径）；新增的是覆盖测试、文档与版本。
- 限制：不发送 heartbeat/flow-control 帧、无 ordered reset/重连恢复/inactive GC；
  只验证 nats-py 2.17 6s 空闲后仍交付，不保证更长空闲/网络抖动/失败恢复。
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

- v0.21.0 覆盖 S28 KV 实时 watch：空初始 None、连续 put/delete 实时交付、6s 空闲后 v4 交付、
  watch('a') 初始/完成 None/后续 DEL；Rust、10 事件差分与 nats-py live watch 互操作通过。
- 本轮无服务端 KV 逻辑变更，验证既有 ordered push 路径在持续 watch 下的行为；
  `tests/jetstream.rs` 新增 Rust 覆盖，clean-test 新增两个步骤。
- 明确限制：无 heartbeat/flow-control 帧/ordered reset/重连恢复/inactive GC；仅验证 6s 空闲，
  详见 S28 文档。
