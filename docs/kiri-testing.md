# Kiri 容器冒烟测试

响应用户要求“使用 kiri 测试”，本项目增加了一个真实容器运行验证。**注意：本机安装的 Kiri（`C:\Users\Administrator\AppData\Local\Kiri\bin\kiri.exe`，engine 0.3.3 / API 1.47）是一个 Docker 兼容的容器运行时，本身不是 NATS 协议测试客户端**；NATS 连接/协议/监控断言由 [scripts/kiri-smoke.ps1](../scripts/kiri-smoke.ps1) 通过 Kiri 发布的 TCP/HTTP 端口完成。它与 WSL 干净环境差分/互操作（`scripts/clean-test.sh`）互补，不替代后者。

## 前置条件

- Windows PowerShell（`powershell.exe`）可用；PowerShell 执行策略禁止直接运行脚本时使用 `-ExecutionPolicy Bypass` 调用（脚本仅做本地测试，不修改系统策略）。
- Kiri 已安装且 `kiri`/`kiri.exe` 在 PATH；引擎可启动（`kiri engine start`；脚本在未运行时自动启动并可恢复停止）。
- 能从 Docker Hub 拉取官方镜像 `nats:2.15.4`（官方 nats-server v2.15.4，含 `/nats-server`）与 `debian:bookworm-slim`（承载 Rust Linux release 二进制，提供 glibc）。
- 候选 Linux release 二进制：在 WSL/Ubuntu 中 `cargo build --release --locked`，默认路径 `target/release/nats-rs` 或由脚本 `-CandidateBinary` 指定。

## 直接运行

```powershell
cd F:\DSH-code\nats-rs
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\kiri-smoke.ps1 `
  -CandidateBinary (Resolve-Path .\target\release\nats-rs).Path `
  -ReportPath .\artifacts\verification\v0.36.0\kiri-smoke-report.json `
  -RemoveImages -StopEngineIfStarted
```

脚本可选开关：

- `-RemoveImages`：finally 中移除本次测试拉取的 `nats:2.15.4`、`debian:bookworm-slim` 镜像（下次运行重新拉取；不加时镜像缓存保留以加速）。
- `-StopEngineIfStarted`：只有 Kiri 引擎是**本次脚本启动**时才在结束时 `kiri engine stop`；若运行前已由用户启动，保持原状态。
- `-ReportPath`：写完整 JSON 报告（检查项/归一化后的候选与参考投影/时间/Kiri 版本等）。

## 脚本做什么

1. 读取 `kiri engine status --json`；未运行则 `kiri engine start`。检查 `nats:2.15.4`、`debian:bookworm-slim` 镜像存在性（`kiri images`），缺失才 `kiri pull`；拉取遇到网络 `unexpected EOF` 等瞬时失败时最多重试4次，并在重试前检查/重启本次启动的 Kiri 引擎。
2. 为候选/参考分配 4 个互不相同的随机空闲 loopback 发布端口（各 client/monitor）；Kiri 的 WSL port proxy 在旧容器退出后可能短暂保留端口，Windows TcpListener 探测不是预留，因此 docker `run` 遇到 `Bind ... port is already allocated` 时丢弃该组端口、重新探测并最多重试4次。使用 `kiri run -d --rm --name ... -p 127.0.0.1:<host>:<container>` 启动：
   - 候选：`-v <candidate>:/candidate:ro --entrypoint /candidate debian:bookworm-slim -a 0.0.0.0 -p <client> -m <monitor> -n kiri-candidate --jetstream --store_dir /data`
   - 参考：`nats:2.15.4 -a 0.0.0.0 -p <client> -m <monitor> -n kiri-reference --jetstream --store_dir /data`
   - 两端容器内 JetStream store_dir 都是 `/data/jetstream`（参考会写盘到容器临时层，退出随 `--rm` 删除；候选为内存实现但 config 投影一致）。
3. `Wait-TcpPort` 等待 client/monitor 端口就绪；失败时打印两端 `kiri logs` 后抛错。
4. **原始 NATS 协议测试**（PowerShell `TcpClient`/`StreamReader`/`StreamWriter`，经 Kiri 发布端口）：
   - 读取 INFO，断言 `version` 为 `2.15.4`；
   - 发送 `CONNECT {"verbose":false,"pedantic":false,"headers":true}` + `PING` → 等待 `PONG`；
   - 发送 `SUB foo 1` + `PING` → `PONG`；
   - 发送 `PUB foo 5\r\nhello\r\nPING`（帧实际为 CRLF）→ 收集 `MSG foo 1 5`、`hello`、`PONG`；
   - 合并 transcript 必须等于 `['PONG','PONG','MSG foo 1 5','hello','PONG']`，且候选与参考 transcript 相等。
5. **HTTP 监控投影测试**（经 Kiri 发布端口）：
   - `GET /jsz`（JetStream on、原始空账户）：候选与参考都归一化 `server_id/now` 与机器相关 `config.max_memory/max_storage`（参考按容器主机 RAM/磁盘计算，候选固定0），其余完整对象（disabled 省略、accounts/total1、api.level5、`config.store_dir=/data/jetstream`、strict/sync_interval、limits、所有计数器0）精确相等；
   - `GET /accountz?acc=$G`（JetStream on、客户端一次 `SUB foo` + `PUB foo hello` 后）：归一化 `server_id/now/update_time`、imports 按 `(to,subject)` 排序；其余完整对象相等（jetstream_enabled true、imports5含 `$JS.API.>`、subscriptions6、num_inserts6、num_matches1、num_cache1、max/avg fanout1、cache_hit_rate0）；
   - `GET /subsz?acc=$G`（JetStream on、一次 `SUB foo` + `PUB foo hello` 后）：归一化 `server_id/now`，其余完整对象相等（num_subscriptions6、num_inserts6、num_matches1、num_cache1、max/avg fanout1、cache_hit_rate0、total0、offset0、limit1024）；
   - 额外显式断言候选 JSInfo 形态（无 disabled、accounts1、total1、store_dir `/data/jetstream`、api.level5）、候选 G 发布后 stats 与候选 `/subsz?acc=$G` stats。
6. 将候选/参考归一化对象写入报告，打印 `[PASS]/[FAIL]` 每项检查。
7. `finally`：无论成败 `kiri rm -f` 两端测试容器；按开关移除镜像/停止本次启动的引擎；`.kiri-stage` 由 clean-test 外层的 trap/步骤删除。

## 9 个检查（v0.37.0 实测全部 PASS；v0.36.0 初始为7项）

| 检查名 | 内容 |
|---|---|
| `protocol-transcript-connect-sub-pub` | 候选原始协议 transcript 等于期望帧序列 |
| `protocol-transcript-candidate-equals-reference` | 候选 transcript 等于官方 nats-server v2.15.4 |
| `info-version` | 两端 INFO.version 均为 2.15.4 |
| `jsz-jetstream-on-pristine` | 候选/参考 `/jsz` 归一化完整 JSInfo 相等 |
| `accountz-g-jetstream-on-after-pub` | 候选/参考 `/accountz?acc=$G` 归一化完整详情相等 |
| `candidate-jsz-js-on-shape` | 候选 JSInfo 无 disabled、accounts/total1、store_dir=/data/jetstream、api.level5 |
| `candidate-accountz-g-stats-after-one-pub` | 候选 G subscriptions6、matches1、cache1、max_fanout1 |
| `subsz-g-jetstream-on-stats` | 候选/参考 `/subsz?acc=$G` JS on 发布后 stats 归一化后完整相等（仅 server_id/now 归一化） |
| `candidate-subsz-g-stats-after-one-pub` | 候选 `/subsz?acc=$G` subscriptions6、inserts6、matches1、cache1、max_fanout1、total0 |

## 与 clean-test 集成

`scripts/clean-test.sh` 第 [68/76] 步：

- 当 `KIRI_SKIP != 1` 且 WSL 中 `kiri.exe` 与 `powershell.exe` 均可发现时自动执行：
  - 将干净环境构建的 `$CANDIDATE_BIN` 复制到 `$ROOT/.kiri-stage/nats-rs`；
  - `powershell.exe -NoProfile -ExecutionPolicy Bypass -File <windows script path> -CandidateBinary <windows stage path> -ReportPath <windows artifact>/kiri-smoke-report.json -RemoveImages -StopEngineIfStarted > <artifact>/97-kiri-smoke.log 2>&1`；
  - 外层用 `timeout --kill-after=5 ${KIRI_TIMEOUT:-240}` 限时；Kiri镜像拉取/网络长时间挂起超时（退出124/137）时结束子进程与Kiri引擎、删除stage，**该步记为 skipped 并继续 WSL 验证**；summary 不伪造Kiri通过（无报告则`kiri_smoke=null`），用户目标允许 Kiri **或者** WSL 测试；
  - 非超时的脚本/断言失败仍使 `clean-test.sh` 失败退出，不生成伪通过 summary；
  - 成功/失败均删除 `.kiri-stage`（脚本内当前为手动 `rm -rf`，失败分支同样清理）。
- Kiri 不可用或显式 `KIRI_SKIP=1` 时该步只在日志说明 skipped；summary `checks.kiri_container_smoke` 为 `skipped` 且 `kiri_smoke` 为 null。**只有真实生成并通过报告时才是 `pass`。**
- v0.37–v0.39 clean run：Kiri engine 0.3.3/API1.47，镜像拉取、启动两端容器、9检查通过、镜像移除、引擎恢复停止；证据保留在各自版本目录。v0.40 clean run若遇到镜像拉取网络挂起超时，按上述规则诚实跳过Kiri（WSL验证继续并作为通过依据），不把v0.39的Kiri报告冒充v0.40。当前版本结果以 `artifacts/verification/v0.40.0/summary.json` 为准。

## 覆盖与边界

- 覆盖：Kiri 真实启动两个 Linux 容器、loopback 端口发布、官方 nats-server v2.15.4 与 Rust release 在容器内运行、真实 TCP 上的 CONNECT/SUB/PUB/PING/PONG 帧、真实 HTTP `/jsz`、`/accountz?acc=$G` 与 `/subsz?acc=$G` 的 JetStream-on 投影；
- 不覆盖：TLS/mTLS、认证/权限、错误帧/负向协议、真实 JetStream Stream/Consumer/KV 生命周期（Kiri smoke 仅启动 JetStream 服务，不创建 stream）、多容器 routes/gateway/leafnode 集群、Windows 原生容器；
- Kiri smoke 是真实容器冒烟，不替代 WSL 的 70 步 clean-test（完整 25套 nats-py 互操作、S01–S40 差分/HTTP interop、TLS/JetStream/KV/监控）。两者结果均在 `docs/verification.md` 记录；
- 本机 `kiri` 名称与容器运行时 Kiri 一致，不是 NATS 官方测试客户端；若用户所指 Kiri 是其他工具，请提供该工具名称/仓库，本项目可再增加对应测试步骤。
