# S149 JetStream 消费者交付策略起始位置冲突

**范围**：v0.512.0。补齐上游 `checkConsumerCfg` 交付策略与 `opt_start_seq`/`opt_start_time`/filter
组合冲突的官方差分验证，并修复一处既有文案差异：

- `DeliverAll`/`DeliverLast`/`DeliverNew`：设置 `opt_start_seq` → 400/10094
  `consumer delivery policy is deliver <policy>, but optional start sequence is also set`；
  设置 `opt_start_time` → 同格式 `... optional start time is also set`。
- `DeliverLastPerSubject`：上述 seq/time 冲突后，filter_subject 与 filter_subjects 均为空
  → 400/10094 `consumer delivery policy is deliver last per subject, but optional filter
  subject is not set`。
- `DeliverByStartSequence`：缺 `opt_start_seq` → `... optional start sequence is not set`；
  同时设置 `opt_start_time` → `... optional start time is also set`。
- `DeliverByStartTime`：缺 `opt_start_time` → `... optional start time is not set`；
  同时设置 `opt_start_seq` → 上游 `badStart("by start time", "start sequence")` 的格式为
  `... optional start start sequence is also set`（**重复 start**）；候选本轮修正为
  与上游逐字符一致。

## 1. 业务流程图

```mermaid
flowchart LR
    A["消费者 config"] --> B{"deliver_policy"}
    B -- "all/last/new" --> C{"opt_start_seq 或 opt_start_time 已设置?"}
    C -- "seq" --> E1["400/10094 ... optional start sequence is also set"]
    C -- "time" --> E2["400/10094 ... optional start time is also set"]
    C -- "无" --> K["创建成功"]
    B -- "last_per_subject" --> D{"无 filter?"}
    D -- "是" --> E3["400/10094 ... optional filter subject is not set"]
    D -- "否" --> C
    B -- "by_start_sequence" --> F{"seq/time"}
    F -- "缺 seq" --> E4["400/10094 ... optional start sequence is not set"]
    F -- "time 已设置" --> E5["400/10094 ... optional start time is also set"]
    F -- "seq" --> K
    B -- "by_start_time" --> G{"time/seq"}
    G -- "缺 time" --> E6["400/10094 ... optional start time is not set"]
    G -- "seq 已设置" --> E7["400/10094 ... optional start start sequence is also set"]
    G -- "time" --> K
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_select_starting_sequence（handler 在 parse 后）"] --> B["switch deliver_policy"]
    B --> C["all/last/new: no_extra_start(\"<name>\") → seq/time 同时设置 10094"]
    B --> D["last_per_subject: no_extra_start(\"last per subject\") → filter 空 10094"]
    B --> E["by_start_sequence: seq=0 10094；time 存在 10094"]
    B --> F["by_start_time: time 缺失 10094；seq!=0 10094（start start 文案）"]
    C --> G["all/last/new 起始序列选择"]
    D --> H["last_per_subject 起始序列选择"]
    E --> I["seq 起始选择"]
    F --> J["time 起始选择"]
    G --> K["成功响应"]
    H --> K
    I --> K
    J --> K
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["config: deliver_policy + opt_start_seq + opt_start_time + filter_subject/filter_subjects"] --> Q["no_extra_start(name) 检查"]
    Q --> R{"seq > 0?"}
    R -- "是" --> E1["400/10094 optional start sequence is also set"]
    R -- "否" --> S{"opt_start_time 存在?"}
    S -- "是" --> E2["400/10094 optional start time is also set"]
    S -- "否" --> T["按策略选择起始 seq/skip_list"]
    T --> U["成功 / INFO deliver_policy 等投影"]
    P --> V["by_start_sequence/by_start_time 专项检查"]
    V --> W["缺失必填项或多余项 → 10094"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant API as checkConsumerCfg
    C->>S: PUB $JS.API.CONSUMER.CREATE.S149.<name>
    S->>API: 校验 deliver_policy 与 opt_start_* 冲突
    alt 多余起始项
        API-->>C: 400/10094 ... optional start <kind> is also set
    else 缺少必填起始项/filter
        API-->>C: 400/10094 ... optional <kind> is not set
    else 合法
        API-->>C: consumer_create_response（无 error）
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant H as handle_js_api
    participant P as js_select_starting_sequence
    C->>S: PUB $JS.API.CONSUMER.CREATE.S149.<name>
    S->>H: 解析 config 与名称
    H->>P: 传入 stream/config/filter_subjects
    P->>P: deliver_policy switch 与 no_extra_start/缺失检查
    alt 冲突
        P-->>H: 400/10094（对应文案）
    else 合法
        P-->>H: (next_seq, skip_list, ...)
        H-->>C: consumer_create_response（无 error）
    end
```

## 6. 上游依据与对应表

| 上游逻辑 | nats-server v2.15.4 | nats-rs v0.512.0 |
| --- | --- | --- |
| all/last/new 起始冲突 | `OptStartSeq > 0`/`OptStartTime != nil` → `NewJSConsumerInvalidPolicyError(badStart(...))` 10094 | `no_extra_start(name)` 生成相同文案 |
| last_per_subject | seq/time 冲突后无 filter → `notSet("last per subject", "filter subject")` 10094 | 既有实现匹配 |
| by_start_sequence | seq=0 → `notSet`，time 存在 → `badStart` 10094 | 既有实现匹配 |
| by_start_time | time 缺失 → `notSet`；seq!=0 → `badStart("by start time","start sequence")` 产生 `optional start start sequence` | seq!=0 文案已由 `optional start sequence` 修正为 `optional start start sequence` |
| 无冲突 | 选择起始位置并创建 | 成功（4 个成功用例） |

## 7. 验证

官方 async-nats 创建 memory stream `S149`（subjects `s149.>`），raw create 请求：

- **13 个错误**（均 400/10094）：all/last/new 的 seq 与 time 共 6 例；by_start_sequence 缺 seq、带 time 2 例；by_start_time 缺 time、带 seq 2 例（带 seq 文案为重复 `start start`）；last_per_subject 的 seq、time、缺 filter 3 例。
- **4 个成功**：`all_ok`（默认 all）、`byseq_ok`（by_start_sequence + opt_start_seq=1）、`bytime_ok`（by_start_time + opt_start_time=2026-01-01T00:00:00Z）、`lastper_ok`（last_per_subject + filter_subject="s149.>"）。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.512.0 原生 Windows `main` run 52778643455、标签 `v0.512.0` run 52778657006 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S149 及全部 555 项测试。

## 8. 边界

- 仅 memory stream、raw create、pull、explicit、单账户 `$G`、单机。
- 仅验证 `opt_start_seq=1`、固定 RFC3339 时间、filter_subject 单值/空；未验证 opt_start_seq
  为 0/负数、opt_start_time 为空/非法时间/非字符串、filter_subjects 数组下的 last_per_subject、
  start 超出 stream first/last seq、by_start_time 的消息选择结果、update 路径、typed async-nats。
- 未覆盖 S148 action 其他 action 值/配置差异/meta/集群、S147 ack_wait 与 BackOff/pedantic、
  S146 policy 解码其他值、S145 空 token/`foo*bar`/数字 policy、S144 subject filter 组合、
  S143 多字节/update、Direct 合法语义、Sourcing、priority 完整功能、filter 与 stream subjects
  包含关系、no_responders、file store/重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、
  集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余
  JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整
  nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
