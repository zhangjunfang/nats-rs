# 验证方法与 v0.4.0 结果

验证日期：2026-12-21（Asia/Shanghai）。基线：`nats-server v2.15.4`，
提交 `0045630c9d65e23d6173642b071d4c5d78d0de87`。

## 干净环境定义

`scripts/clean-test.sh` 不安装任何系统级软件，也不复用上一次测试的构建产物或依赖目录：

1. 通过 `mktemp -d /tmp/nats-rs-clean.XXXXXXXX` 创建全新的 `WORK_ROOT`。
2. 将 `CARGO_HOME`、`CARGO_TARGET_DIR`、`PIP_CACHE_DIR` 全部指向 `WORK_ROOT`，
   因此 Cargo registry/cache、编译产物、pip cache 都是本次全新的。
3. 将 `nats-py==2.17.0` 安装到 `WORK_ROOT/pydeps`，不触碰系统 Python 目录。
4. 从 GitHub 官方 v2.15.4 release 下载 `SHA256SUMS` 和
   `nats-server-v2.15.4-linux-amd64.tar.gz`；校验内容与 SHA-256，失败时重试，成功后才解包到
   `WORK_ROOT/reference`。
5. 核心、治理、授权、TLS 每个差分场景启动独立服务器进程/随机空闲端口；TLS 测试证书在
   本次临时目录内用 OpenSSL 新生成。结束后 SIGTERM + 等待，超时才 SIGKILL。
6. 脚本 `EXIT` trap 删除整个 `WORK_ROOT`，包括依赖、构建产物、参考二进制、测试证书、日志和配置。
7. 验证后显式检查 `/tmp/nats-rs-clean.*` 无残留；`ps` 未发现遗留的
   `nats-server`/`nats-rs` 进程。

环境记录见
[clean-environment.txt](../artifacts/verification/v0.4.0/clean-environment.txt)。
本次软件版本：`rustc 1.100.1`、`cargo 1.100.1`、`Python 3.12.3`、
`git 2.43.0`、`nats-py 2.17.0`、`OpenSSL 3.0.13`。

## 一键复现

在 WSL Ubuntu 中：

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

可通过 `ARTIFACT_DIR=/path` 改变报告输出目录（默认按 `VERSION` 选择
`artifacts/verification/v0.4.0/`），`KEEP_WORK=1` 保留临时根目录用于排查。

## 实际结果（干净环境运行）

| 步骤 | 结果 | 证据 |
|---|---|---|
| 官方二进制下载校验 | `nats-server-v2.15.4-linux-amd64.tar.gz: OK` | [reference-checksum.log](../artifacts/verification/v0.4.0/reference-checksum.log) |
| 代码格式 | `cargo fmt --all --check` 通过 | [01-cargo-fmt.log](../artifacts/verification/v0.4.0/01-cargo-fmt.log) |
| 静态检查 | `cargo clippy --all-targets --locked -- -D warnings` 通过 | [02-cargo-clippy.log](../artifacts/verification/v0.4.0/02-cargo-clippy.log) |
| Rust 测试 | 29 个库单元测试 + 15 core + 8 governance + 5 authorization + 3 TLS = **60 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.4.0/03-cargo-test.log) |
| Release 构建 | `cargo build --release --locked` 通过 | [04-cargo-build-release.log](../artifacts/verification/v0.4.0/04-cargo-build-release.log) |
| 版本与文档同步 | 产物 `0.4.0`、目标 `2.15.4`、11 场景文档、55 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.4.0/05-version-check.log) |
| 官方 nats-server 核心差分 | S01-S05 确定性 transcript **164/164** 事件一致；S06 队列不变量 **13/13** 一致 | [06-differential.log](../artifacts/verification/v0.4.0/06-differential.log)、[differential-report.json](../artifacts/verification/v0.4.0/differential-report.json) |
| 官方 nats-server 治理差分 | S07 48；S08 7；S09 37；共 **92** 个归一化事件一致 | [07-governance-differential.log](../artifacts/verification/v0.4.0/07-governance-differential.log)、[governance-report.json](../artifacts/verification/v0.4.0/governance-report.json) |
| 官方 nats-server 授权差分 | S10 multiuser 91、default-permissions 24、authorization-simple-block 14；共 **129** 个归一化事件一致 | [08-authorization-differential.log](../artifacts/verification/v0.4.0/08-authorization-differential.log)、[authorization-report.json](../artifacts/verification/v0.4.0/authorization-report.json) |
| 官方 nats-server TLS 差分 | S11 tls-basic 10、mtls 10、handshake-first 10；共 **30** 个归一化事件一致；拒绝组合不变量一致 | [09-tls-differential.log](../artifacts/verification/v0.4.0/09-tls-differential.log)、[tls-report.json](../artifacts/verification/v0.4.0/tls-report.json) |
| 官方 nats-py 核心互操作 | 候选与参考均通过 | [interop-candidate.json](../artifacts/verification/v0.4.0/interop-candidate.json)、[interop-reference.json](../artifacts/verification/v0.4.0/interop-reference.json) |
| 官方 nats-py 治理互操作 | 候选与参考均通过 | [interop-governance-candidate.json](../artifacts/verification/v0.4.0/interop-governance-candidate.json)、[interop-governance-reference.json](../artifacts/verification/v0.4.0/interop-governance-reference.json) |
| 官方 nats-py 授权互操作 | 候选与参考均通过 | [interop-authorization-candidate.json](../artifacts/verification/v0.4.0/interop-authorization-candidate.json)、[interop-authorization-reference.json](../artifacts/verification/v0.4.0/interop-authorization-reference.json) |
| 官方 nats-py TLS 互操作 | 候选与参考均通过；normal TLS、mTLS、`tls_handshake_first` 往返；不受信 CA / 缺少客户端证书被拒 | [interop-tls-candidate.json](../artifacts/verification/v0.4.0/interop-tls-candidate.json)、[interop-tls-reference.json](../artifacts/verification/v0.4.0/interop-tls-reference.json) |

机器可读汇总：
[summary.json](../artifacts/verification/v0.4.0/summary.json)。

官方 tar.gz SHA-256：
`f18e89a0646174fef4eae3ba9f6e8bec96f277657f089f1c2e6b51d3f37b9d85`。
干净环境解包后的官方 `nats-server` 二进制 SHA-256：
`4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`。
本次干净环境构建的 nats-rs release 二进制 SHA-256 记录在 `summary.json` 的
`candidate_binary_sha256`。

历史版本证据仍保存在 `artifacts/verification/v0.1.0/`、`v0.2.0/`、`v0.3.0/`，
对应 Git 标签 `v0.1.0`、`v0.2.0`、`v0.3.0`；本轮只追加 v0.4.0。

## “一致”的可验证含义

- 差分脚本发送同一组客户端命令给两个服务器进程，解析每个完整服务器帧，按连接顺序保存事件。
- `INFO` 中不比较的字段仅限动态或未实现的显式白名单：
  `server_id`、`port`、`client_id`、`git_commit`、`go`、`api_lvl`、`xkey`。
  其余字段（名称、协议、headers、`auth_required`、`tls_required`、`tls_verify`、max_payload、
  client_ip、connect_info、remote_account 等）全部进入相等比较。
- 核心 S01-S05、治理 S07/S09、授权 S10、TLS S11 的确定性 NATS 帧逐帧按顺序比较；
  核心 S06 队列场景比较汇总不变量；S08 的 Stale 序列逐帧、响应式客户端比较存活不变量。
- TLS 场景：normal TLS 与 handshake-first 的 NATS 帧（INFO/CONNECT/SUB/PUB/MSG/PONG）逐帧比较；
  明文客户端拒绝、不受信 CA、mTLS 无证书/伪造证书拒绝作为双方都必须满足的不变量。
  不断言 rustls 与 Go crypto/tls 选择相同的 cipher suite、TLS 版本或握手记录字节，
  只断言声明的应用层行为及安全拒绝语义；TLS 1.3 是当前双方的协商结果。
- nats-py TLS 互操作检查官方客户端的 normal TLS、mTLS、`tls_handshake_first`、
  不受信服务器证书拒绝与缺少客户端证书拒绝。
- “零误差”只适用于上述已声明场景、输入与归一化规则；不是对完整 nats-server 所有功能与输入的声明。

## 未实现范围

以下上游能力尚未在 `v0.4.0` 实现，或没有进入差分覆盖；总体目标要求仍需后续轮次推进：

1. **JetStream**：stream、consumer、KV、Object Store、持久化、复制、API、ACK/NAK、批量发布等。
2. **集群与拓扑**：routes、gateway、leafnode、集群发现/gossip、路由兴趣同步、队列权重与
   cluster-wide echo、partition/offline 行为。
3. **传输高级项**：`allow_non_tls`/`tls_available`、`verify: optional`、`verify_and_map`、
   自定义 cipher/curve、pinned certs、OCSP/CRL、WebSocket、route/leaf/gateway/websocket TLS、
   客户端出站 TLS、证书热重载、代理协议。
4. **高级认证与多租户**：nkey、JWT、operator/account resolver、bcrypt、`no_auth_user`、
   认证 callout、多账户、queue-qualified 权限、`allow_responses` 动态回复、权限模板、
   账户导入导出、服务/流、主题映射与转换。
5. **配置与运维**：完整 NATS 配置语法（变量、include、env 插值、继承、reload）、
   完整 CLI 兼容、信号控制、监控 HTTP（`/varz` 等）、pprof、日志格式、lame duck、集群重连。
6. **协议扩展与限流**：MQTT、`max_pending`/慢消费者、账户级连接与订阅上限、
   `max_sub_tokens`、每连接统计、写截止时间与 Gateway/Leafnode 专有命令。
7. **可观测性**：消息 trace、延迟指标、事件通知主题、系统账户 `$SYS`、账户统计与监控计数器。
8. **INFO 可选字段**：`go`、`git_commit`、`api_lvl`、`xkey` 等未伪造或未实现。
9. **心跳细项**：每小时 RTT 重测、`DisableShortFirstPing`、集群/叶子/Gateway/WebSocket
   专用 ping 配置。

## 本轮实现记录

- v0.4.0 首轮 TLS 差分（3 个场景、30 个 NATS 帧事件及拒绝不变量）与参考一致；
  nats-py TLS 互操作在参考与候选均通过。
- 工具适配：TLS harness 的 readiness 对 handshake-first 只探测 TCP 监听，不读取明文 INFO；
  rustls 在收到明文 NATS 字节时可能发送 TLS alert，明文拒绝判定按“是否出现 NATS 响应帧”处理。
- 实现边界见上方“未实现范围”和各场景文档；不把局部覆盖外推为全量等价。
