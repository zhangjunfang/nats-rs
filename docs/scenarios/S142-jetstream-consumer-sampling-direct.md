# S142 JetStream 消费者采样频率与 Direct 模式校验

**范围**：v0.505.0。实现上游 `checkConsumerCfg` 的采样与 Direct 守卫：

- `SampleFrequency` 非空时先 `strings.TrimSuffix("%")`，再 `strconv.Atoi`；解析错误或负值返回
  **400/10095 `failed to parse consumer sampling configuration: {err}`**。Go 的 Atoi
  错误文案为 `strconv.Atoi: parsing "<trimmed>": invalid syntax` 或
  `value out of range`；负值已通过 Atoi、`err` 为 nil，因此描述为
  `failed to parse consumer sampling configuration: <nil>`。
- `Direct` 为 true 时必须同时满足 push（`deliver_subject` 非空）与 ephemeral（`durable_name`
  为空/未设置）：缺少交付主题返回 **400/10090 `consumer direct requires a push based
  consumer`**；带 durable 名称返回 **400/10091 `consumer direct requires an ephemeral
  consumer`**。
- 本增量只实现 Direct 守卫与采样校验；Direct 消费者完整投递/语义不在本轮范围。

## 1. 业务流程图

```mermaid
flowchart LR
    A["消费者创建请求 config"] --> B{"SampleFrequency 非空?"}
    B -- "是" --> C["去掉一个尾部 % 后 Atoi"]
    C --> D{"Atoi 失败或值 < 0?"}
    D -- "是" --> E1["400/10095 failed to parse consumer sampling configuration: {err}"]
    D -- "否" --> F["继续"]
    B -- "否" --> F
    F --> G{"Direct=true?"}
    G -- "是" --> H{"deliver_subject 非空?"}
    H -- "否" --> E2["400/10090 consumer direct requires a push based consumer"]
    H -- "是" --> I{"durable_name 非空?"}
    I -- "是" --> E3["400/10091 consumer direct requires an ephemeral consumer"]
    I -- "否" --> J["创建消费者（Direct 投递语义未实现）"]
    G -- "否" --> J
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["checkConsumerCfg / js_parse_consumer_config_with_limits"] --> B["S140 API 名称路由校验"]
    B --> C{"direct == true"}
    C -- "是" --> D{"deliver_subject 非空"}
    D -- "否" --> E1["400/10090"]
    D -- "是" --> E{"effective durable 非空"}
    E -- "是" --> E2["400/10091"]
    E -- "否" --> F["继续"]
    C -- "否" --> F
    F --> G["filter 合法性/重叠（S141）与默认值"]
    G --> H{"sample_freq 非空字符串"}
    H -- "否" --> I["继续"]
    H -- "是" --> J["trim 一个尾部 %"]
    J --> K["parse i64（等价 Go strconv.Atoi）"]
    K -- "解析错误" --> E3["400/10095 + Go strconv 文案"]
    K -- "值 < 0" --> E4["400/10095 + <nil>"]
    K -- "值 >= 0" --> I
    I --> L["metadata/priority 等后续校验"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["请求 payload config JSON"] --> Q["sample_freq: string"]
    Q --> R["去一个尾部 %（仅一个）"]
    R --> S{"parse i64"}
    S -- "invalid syntax / value out of range" --> T["400/10095：strconv.Atoi: parsing 字符: 原因"]
    S -- "negative" --> U["400/10095：<nil>"]
    S -- ">=0" --> V["保留原 sample_freq 字符串"]
    P --> W["direct: bool"]
    W --> X["deliver_subject: string"]
    W --> Y["durable_name: string"]
    X -- "空" --> Z["400/10090"]
    Y -- "非空" --> AA["400/10091"]
    V --> AB["成功响应 / CONSUMER.INFO 原样投影 sample_freq"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant JS as createConsumerWithAction
    C->>S: PUB $JS.API.CONSUMER.CREATE.S142.<name>
    S->>JS: checkConsumerCfg
    alt sample_freq 解析失败或 < 0
        JS-->>C: 400/10095 failed to parse consumer sampling configuration: {err}
    else Direct 且无 deliver_subject
        JS-->>C: 400/10090 consumer direct requires a push based consumer
    else Direct 且 durable_name 非空
        JS-->>C: 400/10091 consumer direct requires an ephemeral consumer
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
    C->>S: PUB $JS.API.CONSUMER.CREATE.S142.<name>
    S->>H: $JS.API 处理器
    H->>P: 传入名称上下文/limits
    P->>P: S140 名称校验 + direct 守卫
    alt Direct 错误
        P-->>H: 10090 / 10091
    else sample_freq 解析错误或 < 0
        P->>P: 去尾部 % + parse i64
        P-->>H: 400/10095（Go Atoi 文案 / <nil>）
    else 合法
        P-->>H: (config, consumer_name)
        H-->>C: consumer_create_response（无 error）
    end
```

## 6. 上游依据与对应表

| 上游逻辑 | nats-server v2.15.4 | nats-rs v0.505.0 |
| --- | --- | --- |
| sample_freq 格式 | `strings.TrimSuffix(sample, "%")` 后 `strconv.Atoi` | `strip_suffix('%')` 后 `parse::<i64>()` |
| 解析/负值失败 | `NewJSConsumerInvalidSamplingError(err)` → 400/10095 `failed to parse consumer sampling configuration: {err}` | 400/10095；invalid syntax / value out of range 文案按 Go `strconv.Atoi`；负值描述 `<nil>` |
| Direct 非 push | `Direct && DeliverSubject == ""` → 10090 | 同名 400/10090 |
| Direct durable | `Direct && isDurableConsumer(config)` → 10091 | payload `durable_name` 非空 → 400/10091 |
| Direct 合法路径 | `Direct` 且 push ephemeral：上游创建 direct 消费者 | 仅通过守卫；**不实现 Direct 投递语义**，不纳入成功差分 |

## 7. 验证

官方 async-nats 创建 memory stream `S142`（subjects `s142.>`），raw create 请求：

- **5 个采样错误**（均 400/10095，type=consumer_create_response）：
  - `CREATE.S142.SALPHA`、`sample_freq="abc"` → `failed to parse consumer sampling configuration: strconv.Atoi: parsing "abc": invalid syntax`；
  - `CREATE.S142.SPERCENT`、`sample_freq="10%%"` → `... parsing "10%": invalid syntax`；
  - `CREATE.S142.SNEG`、`sample_freq="-1"` → `... <nil>`；
  - `CREATE.S142.SRANGE`、`sample_freq="99999999999999999999"` → `... parsing "99999999999999999999": value out of range`；
  - `CREATE.S142.SEMPTY`、`sample_freq="%"` → `... parsing "": invalid syntax`。
- **2 个 Direct 守卫错误**：
  - `CREATE.S142.SDIRECTP`、`direct=true`、无 `deliver_subject` → 400/10090 `consumer direct requires a push based consumer`；
  - `DURABLE.CREATE.S142.SDIRECTD`、`durable_name=SDIRECTD`、`deliver_subject=s142dd`、`direct=true` → 400/10091 `consumer direct requires an ephemeral consumer`。
- **3 个采样成功 + CONSUMER.INFO 投影**：
  - `CREATE.S142.SALEP`、`sample_freq="10%"` → INFO `sample_freq="10%"`；
  - `CREATE.S142.SALED`、`sample_freq="10"` → INFO `sample_freq="10"`；
  - `CREATE.S142.SALEO`、`sample_freq="100%"` → INFO `sample_freq="100%"`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.505.0 原生 Windows `main` run 52715384204、标签 `v0.505.0` run 52715392012 均 completed successfully（无 WSL/Kiri），全部 547 项测试通过。

## 8. 边界

- 仅 memory stream、raw create、pull 消费者、explicit、单账户 `$G`、单机。
- sample_freq 仅 `abc`、`10%%`、`-1`、超 i64 范围、`%`、`10%`、`10`、`100%`；未验证带
  前导 `+`、空白、内嵌 `%`、多字节字符、恰好 i64 边界、更新路径采样频率校验、采样实际
  生效语义（哪些 ACK 被采样、NUM_ACK_PENDING 等），也未验证 async-nats typed 客户端
  sample_frequency 编码。
- Direct 仅验证两个非法守卫；**未实现也未验证合法 Direct 消费者**（push ephemeral 的
  Direct 投递、DIRECT.GET、集群 direct、direct 标志更新），因此本轮不宣称 Direct 功能
  1:1。
- 未覆盖 filter 与 stream subjects 包含关系、no_responders、subject-filter 形态、update
  路径、file store/重启恢复、pause/inactive、heartbeat/重连、priority、动态更新/重载、
  集群/leaf/gateway/API 412、mirror/source、域切换、并发、多账户/tier、慢消费者；其余
  JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整
  nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
