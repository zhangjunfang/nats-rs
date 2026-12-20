# Changelog

本项目遵循语义化版本；每个版本的“上游目标”单独记录，不与 Rust 产物版本混用。

## [0.1.0] - 2026-12-20

### 新增

- Rust 原生 NATS 核心客户端协议服务器骨架：Tokio TCP 监听、每连接读/写任务、共享状态锁、
  每连接无界发送队列、SIGINT/SIGTERM 关闭。
- S01：INFO/CONNECT/PING/PONG；`defaultOpts` 增量 JSON 语义；protocol 0..=1 校验；
  `no_responders` 与 headers 组合校验；首次 PONG 后的 `connect_info` 异步 INFO。
- S02：SUB/PUB；主题 token trie（literal、`*`、`>`）；回复主题；二进制/空载荷；原始大小写不敏感 opcode。
- S03：本地队列组，跨过滤器并按队列名合并，每个组每发布一次成功投递，echo:false 时尝试下一候选。
- S04：UNSUB 立即/延迟上限、达到上限先投递后自动移除、重复 SID 不替换、第二次 CONNECT 清理旧订阅。
- S05：HPUB/HMSG；headers 透传；对 headers:false 客户端剥离头部；no_responders 503；
  `Nats-Subject` 和 32 字节固定头公式；echo:false。
- S06：1..9 位十进制尺寸解析；订阅/字面发布主题校验；未知 opcode、坏参数、坏 JSON/类型、
  坏 CRLF、载荷超限、控制行/CONNECT 行超限的错误路径；错误帧在关闭前排空。
- `nats-server v2.15.4` 官方 Linux amd64 二进制的逐帧差分测试（S01-S06），
  官方 `nats-py 2.17.0` 互操作测试。
- 干净环境脚本 `scripts/clean-test.sh` 与版本同步检查脚本 `scripts/check-version.sh`。
- 六份业务场景文档；每份包含业务流程图、逻辑流程图、数据流程图、nats-server 时序图、
  nats-rs 时序图、上游/Rust 追踪矩阵。

### 验证

- `cargo fmt --all --check`
- `cargo clippy --all-targets -- -D warnings`
- `cargo test --all-targets --locked`：17 个库单元测试 + 15 个集成测试，共 32 通过。
- 官方 `nats-server v2.15.4` 与 `nats-rs` 差分：S01-S05 确定性 transcript 164 个归一化事件，
  S06 队列不变量 13 个归一化事件，全部一致。
- 官方 `nats-py 2.17.0` 对参考服务器与 nats-rs 均通过互操作 smoke。
- 原始日志与 JSON 报告：`artifacts/verification/v0.1.0/`。

### 尚未实现（不能宣称全量 1:1）

- JetStream 全部能力；集群 routes、gateway、leafnode；MQTT；WebSocket；TLS；
  身份认证、JWT/nkey/operator/account；配置文件解析与热重载；监控 HTTP；
  账户导入导出/主题映射/转换；消息追踪；慢消费者；连接/订阅上限；系统/通知账户等。
- 服务端定时 PING 心跳与 outstanding PING 断连、最大连接数/最大订阅数等资源上限。
- 跨节点队列组权重与路由回声规则。

[0.1.0]: https://github.com/zhangjunfang/nats-rs/releases/tag/v0.1.0
