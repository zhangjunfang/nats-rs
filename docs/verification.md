# 验证方法与 v0.1.0 结果

验证日期：2026-12-20（Asia/Shanghai）。基线：`nats-server v2.15.4`，
提交 `0045630c9d65e23d6173642b071d4c5d78d0de87`。

## 干净环境定义

`scripts/clean-test.sh` 不安装任何系统级软件，也不复用上一次测试的构建产物或依赖目录：

1. 通过 `mktemp -d /tmp/nats-rs-clean.XXXXXXXX` 创建全新的 `WORK_ROOT`。
2. 将 `CARGO_HOME`、`CARGO_TARGET_DIR`、`PIP_CACHE_DIR` 全部指向 `WORK_ROOT`，
   因此 Cargo registry/cache、编译产物、pip cache 都是本次全新的。
3. 将 `nats-py==2.17.0` 安装到 `WORK_ROOT/pydeps`，不触碰系统 Python 目录。
4. 从 GitHub 官方 v2.15.4 release 重新下载 `SHA256SUMS` 和
   `nats-server-v2.15.4-linux-amd64.tar.gz`，先用官方校验和验证，再解包到 `WORK_ROOT/reference`。
5. 每个测试服务器绑定随机空闲端口；每个差分场景启动独立服务器进程，结束后
   SIGTERM + 等待，超时才 SIGKILL。测试脚本自身记录客户端状态，不依赖上一次遗留数据。
6. 脚本 `EXIT` trap 删除整个 `WORK_ROOT`，包括依赖、构建产物、参考二进制、日志临时目录和配置。
7. 验证后显式检查 `ls -d /tmp/nats-rs-clean.*` 无输出；`pgrep` 未发现遗留的
   `nats-server`/`nats-rs` 进程。

环境记录见
[clean-environment.txt](../artifacts/verification/v0.1.0/clean-environment.txt)。
本次软件版本：`rustc 1.100.1`、`cargo 1.100.1`、`Python 3.12.3`、
`git 2.43.0`、`nats-py 2.17.0`。

## 一键复现

在 WSL Ubuntu 中：

```bash
cd /mnt/f/DSH-code/nats-rs
bash scripts/clean-test.sh
```

可通过 `ARTIFACT_DIR=/path` 改变报告输出目录，`KEEP_WORK=1` 保留临时根目录用于排查。
默认报告写入 `artifacts/verification/v0.1.0/`。

## 实际结果（干净环境运行）

| 步骤 | 结果 | 证据 |
|---|---|---|
| 官方二进制下载校验 | `nats-server-v2.15.4-linux-amd64.tar.gz: OK` | [reference-checksum.log](../artifacts/verification/v0.1.0/reference-checksum.log) |
| 代码格式 | `cargo fmt --all --check` 通过 | [01-cargo-fmt.log](../artifacts/verification/v0.1.0/01-cargo-fmt.log) |
| 静态检查 | `cargo clippy --all-targets --locked -- -D warnings` 通过 | [02-cargo-clippy.log](../artifacts/verification/v0.1.0/02-cargo-clippy.log) |
| Rust 测试 | 17 个库单元测试 + 15 个 TCP 集成测试 = **32 通过，0 失败** | [03-cargo-test.log](../artifacts/verification/v0.1.0/03-cargo-test.log) |
| Release 构建 | `cargo build --release --locked` 通过 | [04-cargo-build-release.log](../artifacts/verification/v0.1.0/04-cargo-build-release.log) |
| 版本与文档同步 | 产物 `0.1.0`、目标 `2.15.4`、6 场景文档、30 张 Mermaid 图；通过 | [05-version-check.log](../artifacts/verification/v0.1.0/05-version-check.log) |
| 官方 nats-server 逐帧差分 | S01-S05 确定性 transcript **164/164** 事件一致；S06 队列不变量 **13/13** 一致 | [06-differential.log](../artifacts/verification/v0.1.0/06-differential.log)、[differential-report.json](../artifacts/verification/v0.1.0/differential-report.json) |
| 官方 nats-py 互操作（候选） | 通过；`request`、`NoRespondersError`、headers、通配符、队列组、UNSUB limit | [interop-candidate.json](../artifacts/verification/v0.1.0/interop-candidate.json) |
| 官方 nats-py 互操作（参考） | 通过；同一脚本、同一版本 nats-py | [interop-reference.json](../artifacts/verification/v0.1.0/interop-reference.json) |

机器可读汇总：
[summary.json](../artifacts/verification/v0.1.0/summary.json)。

官方 tar.gz SHA-256：
`f18e89a0646174fef4eae3ba9f6e8bec96f277657f089f1c2e6b51d3f37b9d85`。
干净环境解包后的官方 `nats-server` 二进制 SHA-256：
`4ef06dde54af54896b9ea41baf3a1a72ff45ef7de4f345ea73e7d9f987086e7c`。
本次干净环境构建的 nats-rs release 二进制 SHA-256 记录在
[summary.json](../artifacts/verification/v0.1.0/summary.json) 的 `candidate_binary_sha256`。

本次干净环境运行的 nats-py 队列计数：官方参考为 `w1=19,w2=21`，Rust 为 `w1=24,w2=16`
（每次运行可不同）；这不是差异：两边都满足 `w1+w2=40`、other=40、每个 payload 恰好一次。
差分脚本对 S06 明确只比较不变量，不比较随机成员归属。

## “一致”的可验证含义

- 差分脚本发送同一组客户端命令给两个服务器进程，解析每个完整服务器帧，按连接顺序保存事件。
- `INFO` 中不比较的字段仅限动态或未实现的显式白名单：
  `server_id`、`port`、`client_id`、`git_commit`、`go`、`api_lvl`、`xkey`。
  其余出现的字段（名称、协议、headers、max_payload、client_ip、connect_info、remote_account 等）
  全部进入相等比较。
- S01-S05 的确定性事件按顺序逐项比较；同时检查正常结束后的静默/PONG barrier，避免“漏收帧”被忽略。
- S06 队列场景比较汇总不变量；确定性逐帧比较覆盖非法主题、错误文案、关闭前 `-ERR` 排空、
  max payload 和控制行上限。
- nats-py 互操作检查客户端真实可观察行为，不检查内部结构。
- 因此“零误差”只适用于上文列出的范围、输入与归一化规则；它是可复核的测试结论，
  不是对完整 nats-server 所有功能与所有输入的声明。

## 未实现范围

以下上游能力尚未在 `v0.1.0` 实现，或没有进入差分覆盖；总体目标要求仍需后续轮次推进：

1. **JetStream**：stream、consumer、KV、Object Store、持久化、复制、API、ACK/NAK、批量发布、
   域/账户限制等。
2. **集群与拓扑**：routes、gateway、leafnode、集群发现/gossip、路由兴趣同步、队列权重与
   cluster-wide echo、partition/offline 行为。
3. **传输与安全**：TLS、TLS first、WebSocket、OCSP、代理协议、证书/密码套件配置。
4. **认证与多租户**：user/password、token、nkey、JWT、operator/account resolver、
   认证 callout、权限 allow/deny、响应权限、账户导入导出、服务/流、主题映射与转换。
5. **配置与运维**：NATS 配置文件解析、命令行完整兼容、热重载、信号控制、
   监控 HTTP（`/varz` 等）、pprof、日志格式、lame duck、集群重连。
6. **协议扩展与限流**：MQTT、服务端定时 PING/outstanding PING 断连、慢消费者处理、
   每连接/每账户最大连接数、最大订阅数、待发送上限、写截止时间与网关/叶节点专有命令。
7. **可观测性**：消息 trace、延迟指标、事件通知主题、系统账户 `$SYS`、
   账户统计与监控计数器。
8. **INFO 可选字段**：`go`、`git_commit`、`api_lvl`、`xkey` 等未伪造或未实现。

后续轮次应先扩展“真实业务场景清单 + 上游逐文件追踪矩阵”，再按场景实现、差分、
干净环境回归与版本发布；当前不能把总体目标标记为完成。

## 本轮发现并修正的偏差

在编写 S01 文档推演 `firstPongSent` 时发现一个初始实现偏差：Rust 初版只在
`protocol>=1` 时消耗 `firstPongSent`，导致 `protocol=0` 的首个 PING 之后再发第二次
`CONNECT {"protocol":1}` 时错误地补发 connect INFO。已改为：首个 CONNECT 后的第一次 PING
无论 protocol 值都消耗标记；只有当时协议 `>=1` 才发异步 INFO。新增 Rust 断言与差分 S01
客户端 `s01-c3`，修复后干净环境复测通过。
