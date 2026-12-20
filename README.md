# nats-rs

用 Rust 实现的 NATS 服务器，当前版本 `v0.1.0`，以
[`nats-server v2.15.4`](https://github.com/nats-io/nats-server/releases/tag/v2.15.4)
（提交 `0045630c9d65e23d6173642b071d4c5d78d0de87`）为逐场景行为基线。

> **范围声明**：`v0.1.0` 已实现并差分验证 NATS 核心客户端协议中的六个场景，见下表。
> 它**不是**完整 `nats-server 2.15.4` 的替代品；JetStream、集群、TLS、认证、MQTT、
> WebSocket、配置文件/重载、监控等尚未实现。总体 1:1 目标仍在后续轮次推进，
> 当前不会把局部覆盖声称为全量等价。

## 已实现场景

| 场景 | 已实现行为 | 文档 |
|---|---|---|
| S01 | TCP 监听；初始 `INFO`；`CONNECT` 增量选项与默认值；`PING`/`PONG`；首次 `PONG` 后 protocol 1 的 `connect_info` | [S01](docs/scenarios/S01-handshake.md) |
| S02 | `SUB`/`PUB`；字面主题、`*`、`>`；回复主题；二进制与空载荷；echo=true 副本 | [S02](docs/scenarios/S02-pub-sub.md) |
| S03 | 本地队列组：每个队列组每发布一次投递；同组跨过滤器合并；echo=false 回退同组其他成员 | [S03](docs/scenarios/S03-queue-groups.md) |
| S04 | `UNSUB sid [max]`；达到上限先投递后自动退订；重复 SID 忽略；第二次 `CONNECT` 清理旧订阅 | [S04](docs/scenarios/S04-unsubscribe.md) |
| S05 | `HPUB`/`HMSG`；headers 透传与旧客户端剥离；`no_responders` 503；`echo:false` | [S05](docs/scenarios/S05-headers-responders.md) |
| S06 | 主题校验；pedantic 发布错误；坏协议/坏载荷关闭；最大载荷与控制行；关闭前排空错误帧 | [S06](docs/scenarios/S06-validation-errors.md) |

每个场景文档包含业务流程图、逻辑流程图、数据流程图，以及分别对应 `nats-server` 与
`nats-rs` 的两张时序图。完整索引、架构和追踪矩阵见 [docs/README.md](docs/README.md)。

## 快速开始

需要 Rust `>= 1.85`（使用 edition 2024；开发验证使用 `rustc 1.100.1`）。

```bash
cargo build --release --locked
./target/release/nats-rs -a 127.0.0.1 -p 4222 -n nats-rs-dev
```

CLI 选项：`-a/--addr`、`-p/--port`（`-1` 选择随机端口）、`-n/--name`、
`--max_payload`（默认 1048576）、`--max_control_line`（默认 4096）、
`--max_connect_line`（默认 65536）。`Ctrl-C` 或 SIGTERM 触发有序停止。

官方 `nats-py` 的最小示例：

```python
import asyncio
import nats

async def main():
    nc = await nats.connect("nats://127.0.0.1:4222")
    got = asyncio.get_running_loop().create_future()
    await nc.subscribe("demo.*", cb=lambda msg: got.set_result(msg))
    await nc.flush()
    await nc.publish("demo.hello", b"world", headers={"X-Demo": "yes"})
    msg = await asyncio.wait_for(got, 2)
    print(msg.subject, msg.data, msg.headers)
    await nc.close()

asyncio.run(main())
```

## 测试与验证

```bash
# Rust 单元测试 + TCP 集成测试
cargo test --all-targets --locked

# 官方 nats-py 互操作（隔离目录安装固定版本）
python3 -m pip install --target /tmp/nats-py-deps -r tests/interop/requirements.txt
PYTHONPATH=/tmp/nats-py-deps python3 tests/interop/nats_py_smoke.py \
  --binary target/release/nats-rs

# 下载并校验官方 v2.15.4 二进制，然后逐帧差分
python3 tests/differential/core_protocol.py \
  --reference /path/to/nats-server-v2.15.4-linux-amd64/nats-server \
  --candidate target/release/nats-rs
```

**干净环境验证**（推荐；每次都重新下载并校验官方二进制、使用全新的
`CARGO_HOME`/`CARGO_TARGET_DIR`/Python 依赖目录，退出时删除临时根目录）：

```bash
bash scripts/clean-test.sh
```

最近一次验证的命令、计数、报告路径和覆盖边界见
[docs/verification.md](docs/verification.md)。证据文件保存在
`artifacts/verification/v0.1.0/`。

## 版本

- Rust 包/标签：`0.1.0` / `v0.1.0`（[CHANGELOG.md](CHANGELOG.md)）
- 被追踪的 nats-server：`2.15.4`
- `INFO.version`：`2.15.4`（客户端协议能力目标）；`nats-rs --version` 报告 Rust 产物版本
- 上游源码提交与参考二进制 SHA-256 见 [docs/upstream-baseline.md](docs/upstream-baseline.md)

## 目录

```text
src/                         Rust 库与可执行文件
tests/core_protocol.rs       同时覆盖协议行为的 Rust 集成测试
tests/differential/          标准库 Python 逐帧差分
tests/interop/               官方 nats-py 互操作测试
docs/scenarios/              每个场景五张图、源码对应与验证矩阵
docs/verification.md         干净环境、结果与覆盖边界
scripts/clean-test.sh        干净环境一键验证
scripts/check-version.sh     版本/文档同步检查
artifacts/verification/      v0.1.0 的实测报告与日志
```

## 许可

Apache License 2.0，见 [LICENSE](LICENSE)。
