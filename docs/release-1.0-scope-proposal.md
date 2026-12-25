# nats-rs 1.0 候选范围提案（需确认，不等同于完整 nats-server 1:1）

状态：**未采纳的备选提案；用户已明确选择继续完整 1:1，本缩小范围不生效。当前项目仍未达到任何 1.0 声明。**

原始“完整 nats-server v2.15.4 1:1”目标保持不变。本文件仅明确：如果接受缩小发布范围，一个可审计的 1.0 候选应包含和排除什么。

## 建议纳入

- 已通过 Rust 测试与官方 nats.rs 参考差分的 NATS core 协议子集（连接、发布订阅、队列组、请求回复、认证/TLS 等已有覆盖部分）。
- 单节点内存 JetStream：
  - stream 创建、发布、删除与查询；
  - pull/push consumer 创建、删除、查询；
  - ack/NAK/in-progress/term、重投、max_deliver、ack_wait、max_ack_pending；
  - deliver policy、filter/filter_subjects、headers_only、description、metadata；
  - pull max_waiting、max_bytes、max_request limits、超时/心跳；
  - consumer update 及其已覆盖字段；
  - inactive_threshold 显式/默认到期与已覆盖活跃事件；
  - rate_limit token bucket 已覆盖：新交付 pacing、NAK/ack_wait 重投、降速结算、清零保留等待、升速保留等待、从0启用 burst、连续多消息。
- `/varz`、`/jsz` 等已有官方差分的监控子集。

## 必须排除在“缩小 1.0”之外

- 集群、复制、Raft、路由/网关/leafnode、跨节点故障转移一致性。
- 文件持久化、重启恢复、镜像/来源 stream、灾备。
- 完整 JetStream 所有高级 consumer 特性（priority/pinned、pause、完整 flow-control stalled 语义、全部 inactive 随机 jitter/兴趣/advisory 语义）。
- account/JetStream 默认 request limits 继承、所有配置/热更新组合。
- 未覆盖的协议扩展、NATS 服务/生态系统及非官方客户端矩阵。
- 性能 A/B 阈值结论（尚未测试）。

## 建议的版本命名

若确认缩小范围，不建议把该候选标记为“nats-server v2.15.4 完整 1:1”。可采用 `v0.215.0` 或 `v1.0.0-rc.1` 并附范围清单；只有用户明确同意缩小定义后，才可打 `v1.0.0`。完整 1:1 目标继续作为 post-1.0 计划。

## 当前优先实现

在范围确认前继续限速任务：

1. 明确定义每个等待消息的 reserved size / ready deadline / debt（而非单个 consumer 级近似）。
2. 处理等待期间 burst 缩小、多个 reserved 消息顺序、清零/升速/降速与设置更新。
3. 用官方 nats-server v2.15.4 + async-nats 做确定性差分；必须保持干净 WSL 证据与版本同步。

当前基线 v0.215.0：272 Rust 测试、167 参考差分/542 events、165 官方 async-nats harness；仍为 **未达 1.0**。
