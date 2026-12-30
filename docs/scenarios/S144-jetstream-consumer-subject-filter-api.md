# S144 JetStream 新式 subject filter API 校验

**范围**：v0.507.0。实现上游消费者 API 在 subject 携带可选 filter token 时的两项校验：

- 新式 subject `$JS.API.CONSUMER.CREATE.<stream>.<name>.<filter>` 的 filter 非空时，
  payload `filter_subjects` 数组非空 → **400/10137 `consumer with multiple subject
  filters cannot use subject based API`**（即使数组只有 1 项也拒绝，因为上游判断
  `len(FilterSubjects) != 0`）。
- 同一 subject filter 非空时，payload `filter_subject` 必须严格等于 subject 中的 filter；
  缺失/空字符串或不相等 → **400/10131 `Consumer create request did not match filtered
  subject from create subject`**。
- 匹配时成功，CONSUMER.INFO 投影 `filter_subject=<subject filter>`、`filter_subjects=null`。

## 1. 业务流程图

```mermaid
flowchart LR
    A["新式 API subject 携带 filter token"] --> B{"payload filter_subjects 非空?"}
    B -- "是" --> E1["400/10137 consumer with multiple subject filters cannot use subject based API"]
    B -- "否" --> C{"payload filter_subject 等于 subject filter?"}
    C -- "否（缺失/空/不同）" --> E2["400/10131 Consumer create request did not match filtered subject from create subject"]
    C -- "是" --> D["继续名称/filter/limits 等校验"]
    D --> F{"全部合法?"}
    F -- "是" --> G["创建消费者成功；INFO 投影 filter_subject"]
    F -- "否" --> H["返回对应校验错误"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["handle_js_api / js_parse_consumer_config_with_limits"] --> B["subject_filter = Some(filteredSubject)"]
    B --> C{"filter_subjects 数组非空"}
    C -- "是" --> E1["400/10137"]
    C -- "否" --> D{"filter_subject == filteredSubject"}
    D -- "否" --> E2["400/10131"]
    D -- "是" --> E["S143 描述/资产校验"]
    E --> F["S142 采样/Direct（filter token 与 FilterSubjects 不并存时）"]
    F --> G["S141 filter 合法性与重叠"]
    G --> H["S140 名称、S138 limits 等校验"]
    H --> I["成功"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["SUBJECT $JS.API.CONSUMER.CREATE.<stream>.<name>.<filter...>"] --> A["tokens[6:] 连接为 filteredSubject"]
    Q["payload config.filter_subjects"] --> B["len != 0?"]
    B -- "是" --> E1["400/10137"]
    B -- "否" --> C["payload config.filter_subject（缺失=空）"]
    A --> D["与 filteredSubject 比较"]
    C --> D
    D -- "不等" --> E2["400/10131"]
    D -- "相等" --> F["config.filter_subject = filteredSubject"]
    F --> G["成功创建 / INFO filter_subject"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant API as createConsumer API
    C->>S: PUB $JS.API.CONSUMER.CREATE.S144.<name>.<filter>
    S->>API: 解析 stream/name/filteredSubject
    alt filter_subjects 非空
        API-->>C: 400/10137 consumer with multiple subject filters cannot use subject based API
    else filter_subject 缺失或不匹配
        API-->>C: 400/10131 Consumer create request did not match filtered subject from create subject
    else 匹配
        API-->>C: consumer_create_response（无 error）
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant H as handle_js_api
    participant P as js_parse_consumer_config_with_limits
    C->>S: PUB $JS.API.CONSUMER.CREATE.S144.<name>.<filter>
    S->>H: 解析 CONSUMER.CREATE 路由与 subject_filter
    H->>P: 传入 subject_name/subject_filter/limits
    P->>P: filter_subjects 非空 → 10137
    P->>P: filter_subject == subject_filter → 继续，否则 10131
    alt 校验失败
        P-->>H: 10137 / 10131
    else 匹配
        P-->>H: (config, consumer_name)
        H-->>C: consumer_create_response（无 error）
    end
```

## 6. 上游依据与对应表

| 上游逻辑 | nats-server v2.15.4 | nats-rs v0.507.0 |
| --- | --- | --- |
| filteredSubject 解析 | subject token 6 之后 `strings.Join(tokens[6:], ".")` | `consumer_rest` 中 name 后剩余部分作为 `subject_filter` |
| subject filter + FilterSubjects | `filteredSubject != "" && len(req.Config.FilterSubjects) != 0` → 400/10137 | `subject_filter.is_some()` 且 payload `filter_subjects` 非空 → 400/10137 |
| subject filter 与 payload filter_subject 不同 | `req.Config.FilterSubject != filteredSubject` → 400/10131 | payload `filter_subject`（缺失/空视为 `""`）!= `subject_filter` → 400/10131 |
| 匹配成功 | 继续 addConsumerWithAction | 继续描述/资产/采样/Direct/filter/limits 等校验并创建 |

## 7. 验证

官方 async-nats 创建 memory stream `S144`（subjects `s144.>`），raw create 请求：

- **4 个错误**：
  - `CREATE.S144.MISMATCH.s144.>`、payload `filter_subject="s144.a"` → 400/10131；
  - `CREATE.S144.MISSING.s144.>`、payload 无 `filter_subject` → 400/10131；
  - `CREATE.S144.MULTI.s144.>`、payload `filter_subjects=["s144.a","s144.b"]` → 400/10137；
  - `CREATE.S144.ONELIST.s144.>`、payload `filter_subjects=["s144.a"]` → 400/10137。
- **1 个成功 + CONSUMER.INFO 投影**：
  - `CREATE.S144.MATCHOK.s144.>`、payload `filter_subject="s144.>"` → 成功，INFO `filter_subject="s144.>"`、`filter_subjects=null`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.507.0 原生 Windows `main` run 52740126980、标签 `v0.507.0` run 52740138506 均 completed successfully（无 WSL/Kiri），全部 550 项测试通过。

## 8. 边界

- 仅 memory stream、raw create、pull 消费者、explicit、单账户 `$G`、单机。
- 仅验证 subject filter 与 payload `filter_subject` 不匹配、缺失，与 payload `filter_subjects`
  非空（单/多元素）及匹配成功；未验证空字符串 `filter_subject` 与缺失的区别、subject
  filter 含 `>`/`*` 的进一步组合、subject filter 与 S141 重叠/S143 长度等其他错误的优先级、
  更新路径、typed async-nats subject filter API、file store/集群、多账户/tier。
- 未覆盖 Direct 合法语义、Sourcing、priority、filter 与 stream subjects 包含关系、
  no_responders、file store/重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、
  集群/leaf/gateway/API 412、mirror/source、域切换、并发、慢消费者；其余 JetStream 与
  P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4
  1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
