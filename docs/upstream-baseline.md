# 上游基线：nats-server v2.15.4

## 固定坐标

| 项目 | 固定值 |
|---|---|
| 上游仓库 | <https://github.com/nats-io/nats-server> |
| 标签 | `v2.15.4` |
| 注释标签对象 | `13a6ce7eca8cbbe13beb27d85e6c63ba3cbed3af` |
| 解引用后的提交（本次源码检出） | `0045630c9d65e23d6173642b071d4c5d78d0de87` |
| 上游 `server/const.go` 的 `VERSION` | `2.15.4` |
| 上游 `server/const.go` 的 `PROTO` | `1` |
| 发布页 | <https://github.com/nats-io/nats-server/releases/tag/v2.15.4> |

上游提交可用以下命令独立复核：

```bash
git ls-remote --tags https://github.com/nats-io/nats-server.git 'refs/tags/v2.15.4*'
git clone --depth 1 --branch v2.15.4 https://github.com/nats-io/nats-server.git
git -C nats-server rev-parse HEAD
git -C nats-server describe --tags --exact-match
```

## 参考二进制

差分测试使用官方 `nats-server-v2.15.4-linux-amd64.tar.gz`，不是自行编译的近似版本。

- 下载地址：<https://github.com/nats-io/nats-server/releases/download/v2.15.4/nats-server-v2.15.4-linux-amd64.tar.gz>
- 官方 `SHA256SUMS` 中记录的摘要：`f18e89a0646174fef4eae3ba9f6e8bec96f277657f089f1c2e6b51d3f37b9d85`
- 干净测试脚本每次都重新下载、用官方 `SHA256SUMS` 校验后再解包。
- 当前实体机原生 Windows 差分使用官方 `nats-server-v2.15.4-windows-amd64.zip` 及其 `nats-server.exe`（SHA256 `11285f3f7fb87ea91593cee2b03c047b6ac44da1605d4abcb076f30c380eec29`），不使用 WSL/Kiri；Linux 二进制记录保留为历史证据。

## 本次审计涉及的上游源文件指纹

以下 SHA-256 对应解引用提交
`0045630c9d65e23d6173642b071d4c5d78d0de87` 中的文件内容：

| 文件 | SHA-256 |
|---|---|
| `server/client.go` | `3de032c06b2e480e739cf8a468ed81e28966fea840439b1fb7b10df2ddf2278b` |
| `server/parser.go` | `8e41ff1dbe75584db093685c61d1b934e2e16cd1265177529c185d36f68b0886` |
| `server/sublist.go` | `56af070eb6032e4cf5abff60543c7ebdcd02ad52e41e2cf6fd6206ce879a4f52` |
| `server/server.go` | `36a3faf2d5816d1b8aad8ec6204bb06547bb1ba1117eb1c1ea68bd517ffd223` |
| `server/util.go` | `228ff217cc2cf9b33ef11cdda16252dd20e58492cef92ec2292c0f5b9f95768c` |
| `server/errors.go` | `810d34180f2be9c61039730ce73e2aa97f18c0dc2edc25cd7d732ead77d37d8f` |
| `server/opts.go` | `1476486cd6ded5a053b337902871cedf81579ffd12df638ae5c2c14ca5a050dc` |
| `server/auth.go` | `caf061f5e7591f48b8ea58f616883ccdcb631c3f71a4f8f8856180931a8ed583` |
| `server/consumer.go` | `93521cb76bf129e20dc1af2ed9472037b316405ac270331981c85c23255ee63b` |
| `server/store.go` | `a0b6980123f2daf8ab7dc28616ada2a73b27e1f077e40e2df6f71a3ddbed452c` |
| `server/websocket.go`（v0.412.0 新增审阅） | `05a607b72a33e5a1acd38bb388d3833479266fc5527eabb398ffe495930c75d2` |
| `server/nkey.go`（v0.413.0 新增审阅） | `e84fb192ca6684855b3d74d9568cf71611ba385d6af1a94b4123e4dc3ae0b495` |

## 版本映射

`nats-rs` 区分两个版本概念，避免把局部实现误称为完整上游版本：

| 概念 | 值 | 位置/含义 |
|---|---|---|
| Rust 产物版本 | `0.437.0` | Cargo 包版本、`nats-rs --version`、Git 标签 `v0.437.0` |
| 被追踪的上游版本 | `2.15.4` | 文档基线、测试下载的官方二进制、Rust 常量 `TARGET_NATS_VERSION` |
| 客户端 `INFO.version` | `2.15.4` | 协议兼容目标；客户端用该字段判断可用的 NATS 协议能力 |

`INFO` 中不伪造 Go 构建字段（`git_commit`、`go`）和尚未实现的服务端可选字段
（`api_lvl`、`xkey`）；差分脚本显式归一化这些上游动态/可选字段。v0.2.0 起在启用认证时
新增上游同名 `auth_required:true`；无认证时仍省略该字段。归一化字段完整列表记录在
[tests/differential/core_protocol.py](../tests/differential/core_protocol.py) 的 `DYNAMIC_INFO_FIELDS`。
