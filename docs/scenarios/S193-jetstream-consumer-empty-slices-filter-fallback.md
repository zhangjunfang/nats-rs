# S193 JetStream 消费者空切片、可选字段省略与 FilterSubject 回退

**范围**：v0.556.0。修复消费者配置中 `filter_subjects` 空数组/`null`、`backoff`、`priority_groups` 及可选字符串、时间指针、`priority_policy:"none"` 的序列化投影，并修正 `js_consumer_filter_subjects` 仅查看 `filter_subjects` 而忽略同请求 `filter_subject` 的差异。所有验证使用官方 async-nats 0.53.0 连接，并对参考 nats-server v2.15.4 做归一化事件差分。

- **上游依据**：`consumer.go gatherSubjectFilters(filter, filters)` 在 `filter != ""` 时把 `FilterSubject` 追加到 `FilterSubjects` 之后；`checkConsumerCfg` 只拒绝两者同时非空。`ConsumerConfig` 的 `durable_name`、`name`、`description`、`filter_subject`、`deliver_subject`、`deliver_group`、`sample_freq` 均带 `omitempty`；`backoff`、`filter_subjects`、`priority_groups` 切片带 `omitempty`，nil 或空切片不输出；`opt_start_time`、`pause_until` 为指针，nil 不输出；`priority_policy` 零值（`none`）也因 `omitempty` 被省略。API 路由补充的字段（如 `name`）与校验顺序不变。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - `js_consumer_filter_subjects` 先收集 `filter_subjects` 中的字符串，再追加非空 `filter_subject`，对应 `gatherSubjectFilters`；空数组不再遮蔽字面量过滤条件。
  - 校验完成后，将值为 `null` 或空数组的 `filter_subjects`、`backoff`、`priority_groups` 删除；删除空的可选字符串字段；删除值为 `null` 的 `opt_start_time`/`pause_until`；删除 `priority_policy == "none"`。只改变已存储配置的投影，不改变运行时默认值、校验错误或过滤匹配。
- **测试**：[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>) 新增 `consumer_empty_filter_slices_match_reference_nats_server`（S193，1 normalized event）。
  - **A（普通消费者，`filter_subjects: []` + `filter_subject: "s193a.a"`）**：流中 seq1 `s193a.a/a1`、seq2 `s193a.b/b1`、seq3 `s193a.a/a2`。参考创建成功，INFO `config.filter_subjects` 不存在、`config.filter_subject="s193a.a"`、初始 `num_pending=2`；一次 `batch=2` 拉取得到 seq1/seq3（跳过 seq2），ACK 后 `delivered.stream_seq=3`、`ack_floor.stream_seq=3`、`num_pending=0`。候选修复前把过滤器视为空，匹配全部消息并拉取 seq1/seq2；INFO 还输出 `"filter_subjects":[]`。
  - **B（`last_per_subject`，`filter_subjects: []` + `filter_subject: "s193b.a"`）**：流中 seq1 `s193b.a/b-a1`、seq2 `s193b.b/b-b1`、seq3 `s193b.a/b-a2`。参考创建成功，初始 `delivered.stream_seq=2`、`ack_floor.stream_seq=2`、`num_pending=1`；拉取得到 seq3 `b-a2`，ACK 后 delivered/ack 均为 3。候选修复前使用空过滤器，创建返回 400/10094 `consumer delivery policy is deliver last per subject, but optional filter subject is not set`，随后 INFO 为 404/10014。
  - **C（`null`/空可选字段）**：`C193C` 携带 `filter_subjects: null`、`backoff: []`、`priority_groups: []`、`description: ""`、`deliver_group: ""`、`sample_freq: ""`、`priority_policy: "none"`、`opt_start_time: null`、`pause_until: null`，并保留 `filter_subject: "s193c.a"`。参考创建与 INFO 响应均省略这些键，消费者仍仅拉取 `s193c.a`；候选修复前在创建与 INFO 中保留空数组、空字符串、`"none"` 与 null。
- **结果与敏感性**：
  - 修复前运行 S193，共 10 个事件键差异：`a_consumer`、`a_info_initial`、`a_pulled`、`a_info_after_ack`、`b_consumer`、`b_info_initial`、`b_pulled`、`b_info_after_ack`、`c_consumer`、`c_info_initial`。
  - 仅完成过滤器回退与空切片处理、尚未处理可选字符串/时间/priority_policy 时，扩展后的 C 在 `c_consumer`、`c_info_initial` 仍出现差异；补齐后全部一致。
  - 临时禁用空/null 切片归一化（保留其他修复）后，S193 重新出现 8 个差异：A/B/C 的创建与 INFO 事件；A/B 的拉取仍一致，因为过滤器回退已单独修复。恢复后 S193 通过，全部 42 项 consumer 相关 websocket 回归通过。
- **边界**：仅验证单机、memory stream、durable pull、`ack_policy=explicit`、官方 async-nats 原始 API 请求及上述指定字段；未验证带非空 `deliver_group` 的 push 投递、必填字段的空字符串输入、消费者更新请求的同类归一化、消费者重启、file 存储、账户/服务器 limits 组合、集群/复制、typed async-nats 的完整 Config 序列化路径。未实现上游 Go 结构体的全部 `omitempty` 字段族（如 metadata、priority 状态及其他 API 对象）；不以本场景宣称完整消费者配置投影一致。
- 其余 JetStream、调度、P0/Connz/TLS/JWT/operator 缺口仍未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言客户端矩阵、集中重构、性能 A/B 后置门禁不启动。

## 1. 业务流程图

```mermaid
flowchart LR
    A["官方 async-nats 发送 CONSUMER.CREATE"] --> B["解析 config"]
    B --> C{"filter_subject 非空且 filter_subjects 为空/null?"}
    C -- "是" --> D["gatherSubjectFilters 追加字面量过滤器"]
    C -- "否" --> E["保留数组过滤器或空过滤器"]
    D --> F["校验通过后归一化空切片与可选字段"]
    E --> F
    F --> G{"deliver_policy=last_per_subject?"}
    G -- "是" --> H["按有效过滤器选择每个 subject 最后一条"]
    G -- "否" --> I["按普通交付从起始位置过滤消息"]
    H --> J["CONSUMER.INFO / 拉取 / ACK"]
    I --> J
    J --> K["参考与候选事件一致"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["checkConsumerCfg 等既有校验"] --> B["js_consumer_filter_subjects(config)"]
    B --> C["读取 filter_subjects 数组（可为空）"]
    C --> D["若 filter_subject 非空则追加"]
    D --> E["有效过滤器用于起始序列、待交付数与投递匹配"]
    E --> F["检查 optional slices: filter_subjects/backoff/priority_groups"]
    F --> G{"值为 null 或空数组?"}
    G -- "是" --> H["remove 该键"]
    G -- "否" --> I["保留非空值"]
    H --> J["检查可选字符串 durable_name/name/description/filter_subject/deliver_subject/deliver_group/sample_freq"]
    I --> J
    J --> K{"值为空字符串?"}
    K -- "是" --> L["remove 该键"]
    K -- "否" --> M["保留"]
    L --> N["检查 opt_start_time/pause_until 是否为 null"]
    M --> N
    N --> O{"null?"}
    O -- "是" --> P["remove 该键"]
    O -- "否" --> Q["保留已解析时间"]
    P --> R["priority_policy == none ?"]
    Q --> R
    R -- "是" --> S["remove priority_policy"]
    R -- "否" --> T["保留非 none 策略"]
    S --> U["存储 config 并构造 CONSUMER.INFO"]
    T --> U
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["请求 config JSON"] --> B["filter_subjects: [] / null / 非空数组"]
    A --> C["filter_subject: string"]
    B --> D["js_consumer_filter_subjects"]
    C --> D
    D --> E["有效过滤器 Vec"]
    E --> F["起始序列 / num_pending / 消息匹配"]
    A --> G["backoff / priority_groups / filter_subjects"]
    G --> H{"空或 null"}
    H -- "是" --> I["配置 JSON 省略"]
    H -- "否" --> J["配置 JSON 保留"]
    A --> K["description / deliver_group / sample_freq / 其他可选字符串"]
    K --> L{"空字符串"}
    L -- "是" --> I
    L -- "否" --> J
    A --> M["opt_start_time / pause_until / priority_policy"]
    M --> N{"null 或 none"}
    N -- "是" --> I
    N -- "否" --> J
    I --> O["CONSUMER.INFO config"]
    J --> O
    F --> P["CONSUMER.MSG.NEXT 交付结果"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant M as ConsumerConfig/Store
    C->>S: CONSUMER.CREATE S193A.C193A (filter_subjects:[], filter_subject:"s193a.a")
    S->>S: unmarshal + setConsumerConfigDefaults + checkConsumerCfg
    S->>S: gatherSubjectFilters("s193a.a", [])
    S->>M: 保存 config.FilterSubject，FilterSubjects 为空切片
    S-->>C: consumer_create_response（config.filter_subjects 省略）
    C->>S: CONSUMER.INFO S193A.C193A
    S-->>C: num_pending=2, filter_subject="s193a.a"
    C->>S: CONSUMER.MSG.NEXT batch=2 no_wait=true
    S-->>C: seq1 s193a.a/a1, seq3 s193a.a/a2
    C->>S: +ACK（两条）
    C->>S: CONSUMER.INFO
    S-->>C: delivered/ack_floor stream_seq=3, num_pending=0
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.556.0
    participant P as js_parse_consumer_config_with_limits
    participant R as runtime
    C->>S: CONSUMER.CREATE S193A.C193A (filter_subjects:[], filter_subject:"s193a.a")
    S->>P: 解析 config 并执行既有校验
    P->>P: 空/null 切片、空字符串、null 时间、none 策略归一化
    P->>R: js_consumer_filter_subjects 追加字面量 filter
    R-->>S: 返回有效过滤条件
    S-->>C: consumer_create_response（空字段省略）
    C->>S: CONSUMER.INFO
    S-->>C: num_pending=2, filter_subjects 键不存在
    C->>S: CONSUMER.MSG.NEXT batch=2 no_wait=true
    R-->>C: seq1 s193a.a/a1, seq3 s193a.a/a2
    C->>S: +ACK（两条）
    C->>S: CONSUMER.INFO
    S-->>C: delivered/ack_floor stream_seq=3, num_pending=0
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `consumer.go gatherSubjectFilters` | `js_consumer_filter_subjects` | 非空 `FilterSubject` 追加在 `FilterSubjects` 后 |
| `ConsumerConfig` JSON tags | `js_parse_consumer_config_with_limits` 归一化 | 空/null 切片、空可选字符串、nil 时间、零 priority policy 省略 |
| `ConsumerConfig` 存储与 `SET`/INFO 投影 | `JsConsumer.config` 与 `js_consumer_json` | 创建响应与 INFO 省略一致键 |
| `selectStartingSeqNo` / `MultiLastSeqs` | `js_select_starting_sequence` | 有效过滤器参与 `last_per_subject` 起始序列与 skip list |
| `processNextMsgRequest` / 消费者拉取 | `js_consumer_next` | A/C 仅交付匹配过滤器的消息 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.556.0。
- **验证范围**：S193A 普通显式 ACK 拉取、S193B `last_per_subject` 拉取、S193C null/空可选字段创建与 INFO；另重复确认 S192 的 `max_msgs_per_subject=1` 起始逻辑不受影响。
- **未覆盖**：见上方边界；尤其不将本场景覆盖范围扩展到完整消费者配置模型、更新路径、持久化重启、集群复制或完整 JetStream。
- **托管CI核验**：v0.556.0 原生 Windows `main` run 53067312417、标签 `v0.556.0` run 53067321046 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S193 及全部 602 项测试。

- **结论**：空 `filter_subjects` 不再遮蔽 `filter_subject`，空/null/零值可选字段在配置投影中与 Go `omitempty` 一致。该增量是消费者配置与起始/过滤语义的局部对齐，**不代表已实现全部 JetStream 或达到 1.0**。
