# S141 JetStream 消费者 filter 合法性与重叠、metadata 长度

**范围**：v0.504.0。实现上游 `checkConsumerCfg` 的剩余 filter/metadata 校验：
`FilterSubject` 与 `FilterSubjects` 同时非空仍为 400/10136；每个有效 filter
必须是合法 subject，否则 `NewJSStreamInvalidConfigError(ErrBadSubject)` 为
**500/10052 `invalid subject`**；`gatherSubjectFilters` 合并后任意两个 filter
满足 `subjectIsSubsetMatch(subject, ssubject)`（互相覆盖/重叠）时返回
**400/10138 `consumer subject filters cannot overlap`**；metadata 键值字符长度
总和超过 `JSMaxMetadataLen = 128*1024` 时返回 **400/10135
`consumer metadata exceeds maximum size of 128KB`**；`Durable` 与 `Name` 同时
非空且不相等时返回 **400/10132 `Consumer Durable and Name have to be equal if
both are provided`**（API 路由已由 S140 的 10017/10018/10020 先行拦截，该检查
作为直接配置的防御性校验）。

## 1. 业务流程图

```mermaid
flowchart LR
    A["消费者创建请求 config"] --> B{"FilterSubject 与 FilterSubjects 同时非空?"}
    B -- "是" --> E1["400/10136 consumer cannot have both FilterSubject and FilterSubjects specified"]
    B -- "否" --> C["gatherSubjectFilters 合并有效 filter"]
    C --> D{"每个 filter 都是合法 subject?"}
    D -- "否" --> E2["500/10052 invalid subject"]
    D -- "是" --> F{"任意两个 filter 存在子集覆盖?"}
    F -- "是" --> E3["400/10138 consumer subject filters cannot overlap"]
    F -- "否" --> G["继续交付策略等其他校验"]
    G --> H{"metadata key+value 总字符 > 128KB?"}
    H -- "是" --> E4["400/10135 consumer metadata exceeds maximum size of 128KB"]
    H -- "否" --> I["创建消费者成功"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["checkConsumerCfg / js_parse_consumer_config_with_limits"] --> B["校验 10136（两者同时设置）"]
    B --> C["校验 FilterSubjects 空条目 10139（既有）"]
    C --> D["构造 effective_filters：filter_subjects（非空）否则 filter_subject"]
    D --> E["外层 i：is_valid_subject(filter_i)"]
    E -- "非法" --> E1["500/10052 invalid subject"]
    E --> F["内层 j != i：filter_covers(other_j, filter_i)"]
    F -- "覆盖/重叠" --> E2["400/10138 consumer subject filters cannot overlap"]
    F --> G["全部通过"]
    G --> H["S140 路由名称校验 10017/10018/10020"]
    H --> I["防御性 durable/name 一致性 10132"]
    I --> J["S138/S139 默认值与 limits 校验"]
    J --> K["写入静态 metadata 键（_nats.level/_nats.req.level/_nats.ver）"]
    K --> L["metadata key.len + value.len 求和"]
    L -- "> 131072" --> E3["400/10135 consumer metadata exceeds maximum size of 128KB"]
    L -- "<= 131072" --> M["priority 等其他校验后返回配置"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["请求 payload config JSON"] --> Q["filter_subject: string"]
    P --> R["filter_subjects: string[]"]
    Q --> S["effective_filters 字符串数组"]
    R --> S
    S --> T["is_valid_subject 每条"]
    S --> U["filter_covers(other, subject) 两两判定"]
    T --> V["通过 / 500-10052"]
    U --> W["通过 / 400-10138"]
    P --> X["metadata: map[string]string"]
    X --> Y["追加静态键 _nats.*"]
    Y --> Z["长度 = Σ(len(key)+len(value))"]
    Z --> AA["<= 131072 保留 / > 131072 返回 400-10135"]
    P --> AB["name / durable_name"]
    AB --> AC["有效名称（API 路由取 subject token）"]
    AC --> AD["durable_name 非空且 != 有效名称 → 400-10132（防御性）"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant JS as JetStream API/消费者
    C->>S: PUB $JS.API.CONSUMER.CREATE.S141.<name>（raw JSON）
    S->>JS: 路由到 createConsumerWithAction
    JS->>JS: checkConsumerCfg：filter 合法性/重叠
    alt 非法 filter
        JS-->>C: 500/10052 invalid subject
    else filter 重叠
        JS-->>C: 400/10138 consumer subject filters cannot overlap
    else metadata 超 128KB
        JS-->>C: 400/10135 consumer metadata exceeds maximum size of 128KB
    else 合法
        JS-->>C: consumer_create_response（无 error）
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant H as handle_js_api
    participant P as js_parse_consumer_config_with_limits
    C->>S: PUB $JS.API.CONSUMER.CREATE.S141.<name>（raw JSON）
    S->>H: $JS.API 处理器解析 subject/name
    H->>P: 传入 stream/name/filter/limits
    P->>P: effective_filters 合法性 + 两两 filter_covers
    alt filter 非法
        P-->>H: 500/10052 invalid subject
    else filter 重叠
        P-->>H: 400/10138 consumer subject filters cannot overlap
    else metadata 超长
        P-->>H: 400/10135 consumer metadata exceeds maximum size of 128KB
    else 合法
        P-->>H: (config, consumer_name)
        H-->>C: consumer_create_response（无 error）
    end
```

## 6. 上游依据与对应表

| 上游逻辑 | nats-server v2.15.4 | nats-rs v0.504.0 |
| --- | --- | --- |
| 两个 filter 字段同时设置 | `checkConsumerCfg` → 10136 | 既有 10136 |
| filter 空条目 | 遍历 `FilterSubjects` → 10139 | 既有 10139 |
| filter 非法 subject | `IsValidSubject` → `NewJSStreamInvalidConfigError(ErrBadSubject)` → 500/10052 `invalid subject` | `is_valid_subject` → 500/10052 |
| filter 重叠 | `subjectIsSubsetMatch(subject, ssubject)` → 10138 | `filter_covers(other, subject)`（方向等价）→ 400/10138 |
| filter 集合来源 | `gatherSubjectFilters(FilterSubject, FilterSubjects)` | `effective_filters`：非空 `filter_subjects`，否则 `filter_subject`（含 subject 路由 filter） |
| metadata 长度 | 遍历 map 累加 `len(k)+len(v)` > `JSMaxMetadataLen` → 10135，文案 `128KB` | 写入静态键后遍历 JSON 对象累加键与字符串值长度 > 131072 → 400/10135 |
| durable/name 一致性 | `Durable != "" && Name != "" && Name != Durable` → 400/10132 | 有效名称与 payload durable 非空且不等 → 400/10132（API 路径由 10017/10018/10020 先行拦截） |

## 7. 验证

官方 async-nats 创建 memory stream `S141`（subjects `s141.>`），raw create 请求：

- **7 个错误**：
  - `CREATE.S141.BADSUBJ`、`filter_subject="bad..subject"` → 500/10052 `invalid subject`；
  - `CREATE.S141.BADLIST`、`filter_subjects=["s141.a","bad..x"]` → 500/10052 `invalid subject`；
  - `CREATE.S141.OVERLAP1`、`filter_subjects=["s141.>","s141.a"]` → 400/10138；
  - `CREATE.S141.OVERLAP2`、`filter_subjects=["s141.a","s141.>"]` → 400/10138；
  - `CREATE.S141.OVERLAP3`、`filter_subjects=["s141.>","s141.>"]` → 400/10138；
  - `CREATE.S141.OVERLAP4`、`filter_subjects=["s141.*","s141.a"]` → 400/10138；
  - `CREATE.S141.BIGMETA`、`metadata={"a": 140000 个 x}`（总字符 > 131072）→ 400/10135 `consumer metadata exceeds maximum size of 128KB`。
- **3 个成功**：
  - `CREATE.S141.FILTER`、`filter_subject="s141.>"`；
  - `CREATE.S141.MULTI`、`filter_subjects=["s141.a","s141.b"]`（互不重叠）；
  - `CREATE.S141.META`、`metadata={"k":"v"}`。
- 直接解析单测 `consumer_durable_and_name_mismatch_is_rejected_defensively`：
  `name=NAME1`、`durable_name=DUR1` → 400/10132；两者同为 `SAME` → 成功。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.504.0 原生 Windows `main` run 52709804844、标签 `v0.504.0` run 52709812375 均 completed successfully（无 WSL/Kiri），全部 546 项测试通过。

## 8. 边界

- 仅 memory stream、raw create、pull 消费者、explicit、单账户 `$G`、单机。
- filter 仅 `filter_subject` 空 token 非法、`filter_subjects` 含空 token 非法，以及
  `>`/`*`/重复/单向顺序 4 类重叠与互不重叠的 2 条成功 filter；未验证
  filter 与 stream subject 的包含关系（上游此处不要求 filter 被 stream 主题覆盖）、
  `no_responders`、subject-filter 形态、带 filter 的新式 subject 路由、update 路径。
- metadata 仅 140000 字符明显超限与小 metadata `{"k":"v"}`；**不做恰好 128KB 的
  边界差分**，因为候选静态 metadata 比上游多 `_nats.level` 与 `_nats.ver`
  两个键，阈值差 27 字节（上游仅 `_nats.req.level`，候选共三个静态键）。
- 10132 在消费者 API 路径不可达（S140 已先行返回 10017/10018/10020），仅由直接
  解析单测覆盖；未做 API 路径 10132 差分。
- 未覆盖 file store/重启恢复、pause/inactive、heartbeat/重连、priority、动态更新
  与重载、集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、
  慢消费者等；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
