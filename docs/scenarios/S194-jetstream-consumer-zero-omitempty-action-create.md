# S194 JetStream 消费者 opt_start_seq/direct/sourcing 零值省略与 action=create 幂等

**范围**：v0.557.0。修复消费者配置中显式 `opt_start_seq:0`、`direct:false`、`sourcing:false` 及对应 JSON `null` 未被归一化的问题。候选此前把这些值保留在存储配置中，导致 `action=create` 的配置相等性判断失败、`action=update` 将 `opt_start_seq:0` 误视为修改不可变开始序列，以及创建/更新/INFO 投影多出 Go `omitempty` 本应省略的键。验证使用官方 async-nats 0.53.0 与参考 nats-server v2.15.4 的 1 个归一化差分事件。

- **上游依据**：`ConsumerConfig` 的 `OptStartSeq uint64`、`Direct bool`、`Sourcing bool` 均为 `omitempty`，零值不进入 JSON。Go 解码器把 JSON `null` 写入非指针字段时保持原值（零值/默认值），因此 `0`、`false`、`null` 最终都成为零值并在存储及响应中省略。`setConsumerConfigDefaults` 不改变这些字段；`checkConsumerCfg` 在 `direct=true` 或 `sourcing` 相关分支之外不因零值报错。`addConsumerWithAssignmentAndMode` 在 `action=create` 且消费者已存在时，对补齐 metadata 后的规范化配置执行 `reflect.DeepEqual`；因此只多出零值字段的请求仍应幂等成功。更新路径对 `opt_start_seq` 等不可变字段比较的是规范化配置；缺失键与显式 0 等价，不应报“start sequence can not be updated”。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：在既有校验完成后、默认值与存储之前的 `omitempty` 清理表中加入 `opt_start_seq`、`direct`、`sourcing`。该表的条件移除 `null`、数值 0 或布尔 `false`；不改变 `direct=true`/`sourcing=true`、非零 `opt_start_seq`、其他校验或运行时行为。创建、`action=create` 比较、更新应用及所有响应/INFO 均读取同一规范化配置。
- **测试**：[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>) 新增 `consumer_explicit_zero_omitempty_matches_reference_nats_server`（S194，1 normalized event）。
  - **S194A（零值/false 与 action 语义）**：内存流 `S194` 上先以 `durable_name=C194A`、`filter_subject=s194.a`、`ack_policy=explicit` 创建消费者。随后携带同一语义配置并额外加入 `opt_start_seq:0`、`direct:false`、`sourcing:false`：
    - `action:"create"`：参考按规范化配置判等并幂等成功；候选修复前因存储配置不含这些键而新配置含键，返回 `400/10148 consumer already exists`。
    - `action:"update"`：参考成功并保持字段省略；候选修复前因 `opt_start_seq` 键存在差异，不可变字段检查返回 `400/10003 start sequence can not be updated`。
    - A 的创建响应、两次 action 响应与两次 INFO 在修复后均省略这三个键，且早先 `a_info_after_action_create`/`a_info_after_update` 与参考一致。
  - **S194B（JSON null）**：以新消费者 `C194B` 创建，配置包含 `opt_start_seq:null`、`direct:null`、`sourcing:null`。参考接受并省略这些键；候选修复前在创建响应与 INFO 中保留显式 null，因而产生 `b_create_null`、`b_info` 差异。修复后创建与 INFO 一致。
- **结果与敏感性**：
  - 修复前运行 S194，失败于 4 个事件键：`a_action_create_zero`、`a_update_zero`、`b_create_null`、`b_info`。
  - 临时禁用本轮新增的三个清理键（保留 S193 的其余归一化）后，S194 再次出现同样的 4 个差异；恢复后 S194 通过，全部 43 项 consumer 相关 websocket 回归通过，clippy 通过。
  - 已确认 `opt_start_seq` 的显式零值同时影响 `action=create` 幂等与 `action=update` 的不可变字段比较；`direct`/`sourcing` 的 false 与 null 影响配置判等和响应投影。
- **边界**：仅单机、单账户 `$G`、memory stream、durable pull、`ack_policy=explicit`、无消息创建/更新/INFO 和官方 async-nats 原始请求；未验证 `direct=true`/`sourcing=true` 的完整运行时、其他不可变字段的更新矩阵、`action=create` 携带全字段 null 的组合、消费者重启、file、limits、集群复制、typed async-nats 完整 Config 序列化。未覆盖其他 API 对象或全部 Go `omitempty` 字段族。
- 其余 JetStream、调度、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## 1. 业务流程图

```mermaid
flowchart LR
    A["官方 async-nats CONSUMER.CREATE 请求"] --> B["解析 config 并执行既有校验"]
    B --> C["setConsumerConfigDefaults 等价默认值"]
    C --> D["omitempty 清理表"]
    D --> E["移除 opt_start_seq=0/null、direct=false/null、sourcing=false/null"]
    E --> F{"action=create 且消费者已存在?"}
    F -- "是" --> G["规范化配置 DeepEqual"]
    G -- "服务端响应" --> H["幂等成功并返回省略零值的 config"]
    F -- "否/更新" --> I["比较不可变字段 opt_start_seq 等"]
    I -- "规范化后无差异" --> J["更新成功并返回省略零值的 config"]
    I -- "真实修改" --> K["400/10003 不可变字段错误"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_consumer_config_with_limits"] --> B["既有类型/字段/策略校验"]
    B --> C{"清理表中包含 opt_start_seq/direct/sourcing?"}
    C -- "是（修复后）" --> D{"值为 null、0 或 false?"}
    D -- "是" --> E["config.remove(key)"]
    D -- "否" --> F["保留非零 opt_start_seq 或 true"]
    C -- "否（修复前）" --> G["保留显式零/false/null"]
    E --> H["create/action=create/update/INFO 使用同一 config"]
    F --> H
    G --> I["action=create: DeepEqual 失败 → 10148"]
    G --> J["update: opt_start_seq 键不同 → 10003"]
    G --> K["响应/INFO 多出字段"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["请求 JSON config"] --> Q["opt_start_seq: 0 或 null"]
    P --> R["direct: false 或 null"]
    P --> S["sourcing: false 或 null"]
    Q --> T["JSON 解码/规范化后为零"]
    R --> T
    S --> T
    T --> U["omitempty 清理后键不存在"]
    U --> V["action=create 判等、UPDATE 不可变比较"]
    U --> W["JetStream 消费者存储 config"]
    W --> X["CONSUMER.CREATE 响应与 CONSUMER.INFO"]
    X --> Y["config 中三个键均不存在"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant M as 消费者配置/状态
    C->>S: CONSUMER.CREATE S194.C194A（基础配置）
    S->>M: 默认值 + 校验 + 存储（键省略）
    S-->>C: consumer_create_response
    C->>S: CONSUMER.CREATE action=create + opt_start_seq=0/direct=false/sourcing=false
    S->>S: 解码为零值并在 JSON 投影中省略
    S->>M: 与已有规范化配置 DeepEqual
    M-->>S: 相等
    S-->>C: 成功响应（键省略）
    C->>S: CONSUMER.CREATE action=update + 同零值配置
    S->>S: 不可变字段比较：两侧均无 opt_start_seq
    S->>M: 更新成功
    S-->>C: consumer_create_response（键省略）
    C->>S: CONSUMER.INFO
    S-->>C: config 中无 opt_start_seq/direct/sourcing
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.557.0
    participant P as js_parse_consumer_config_with_limits
    participant M as JsConsumer.config
    C->>S: CONSUMER.CREATE S194.C194A（基础配置）
    S->>P: 解析 + 既有校验
    P->>M: 保存省略零值的 config
    S-->>C: consumer_create_response
    C->>S: action=create + opt_start_seq=0/direct=false/sourcing=false
    S->>P: 解析 + 校验
    P->>P: 清理 null/0/false，三个键移除
    S->>M: config 与已有 config 判等
    M-->>S: 相等 → 幂等成功
    S-->>C: consumer_create_response
    C->>S: action=update + 同零值配置
    S->>P: 解析 + 清理
    S->>M: 不可变字段均无差异，更新成功
    S-->>C: consumer_create_response
    C->>S: CONSUMER.INFO
    S-->>C: config 中无三个键
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `ConsumerConfig` JSON tags | `js_parse_consumer_config_with_limits` 的清理表 | `opt_start_seq`、`Direct`、`Sourcing` 零值/null 省略 |
| `setConsumerConfigDefaults` | 既有默认值逻辑 | 校验后的字段归一化不改变默认语义 |
| `configsEqual`/`reflect.DeepEqual` | `action=create` 的配置比较 | 显式零值与缺失键等价 |
| 不可变字段更新检查 | `js_apply_consumer_update` | 显式 `opt_start_seq:0` 不误报开始序列修改 |
| `ConsumerInfo` 的 config 序列化 | `js_consumer_json` | 创建/更新/INFO 均省略三个键 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.557.0。
- **覆盖**：S194A 基础创建 + 显式零值/false 的 `action=create` 与 `action=update`；S194B 显式 null 创建与 INFO；另验证 S193 的空切片/FilterSubject 回退及 S192 的 `max_msgs_per_subject=1` 起始逻辑不受影响。
- **未覆盖**：见上方边界；不将本场景扩展为完整消费者更新矩阵、direct/sourcing 全量运行时、持久化重启、集群复制或完整 JetStream。
- **托管CI核验**：v0.557.0 原生 Windows `main` run 53073350231、标签 `v0.557.0` run 53073358566 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S194 及全部 603 项测试。

- **结论**：消费者配置中的 `opt_start_seq`、`direct`、`sourcing` 显式零值/false/null 现在与 Go `omitempty` 一致；`action=create` 幂等与 `action=update` 不可变字段比较也恢复上游语义。该增量仅为消费者配置与 action 语义的局部修复，**不代表完整 nats-server v2.15.4 1:1 或 1.0**。
