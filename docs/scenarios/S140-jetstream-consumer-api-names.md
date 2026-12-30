# S140 JetStream 消费者 API 名称路由语义

**范围**：v0.503.0。实现上游消费者 API 的 subject/payload 名称语义：新式与 durable
路由以 subject token 的消费者名为准并忽略 payload `name`；payload `durable_name`
非空时必须与 subject 名称一致（否则 400/10017），durable 路由必须提供
`durable_name`（否则 400/10018）；旧式 ephemeral 路由（`CREATE.<stream>` 五 token）
在 payload 出现 `durable_name` 时返回 400/10020；旧式 ephemeral 的 payload
`name` 含 `/` 或 `\` 时返回 400/10127。上游依据：`jetstream_api.go` 注册
`$JS.API.CONSUMER.CREATE.*`（五 token 旧式 ephemeral）、
`$JS.API.CONSUMER.CREATE.*.>`（六 token 及以上新式）与
`$JS.API.CONSUMER.DURABLE.CREATE.*.*`（恰好七 token durable）；处理器按路由类型设置
`req.Config.Name = consumerName`（新式/durable 以 subject 为准）、校验 durable 与
subject 一致（10017）、durable 路由缺 durable 名称（10018）、旧式 ephemeral 带
durable 名称（10020）、名称含路径分隔符（10127），然后交给
`setConsumerConfigDefaults`/`checkConsumerCfg`（S138/S139 已实现）。

## 1. 业务流程图

```mermaid
flowchart LR
    A["消费者 API 请求 subject"] --> B{"路由"}
    B -- "CONSUMER.CREATE.<stream>（5 token）" --> C["旧式 ephemeral：payload name 生效"]
    C --> D{"payload durable_name 非空?"} -- "是" --> E1["400/10020 consumer expected to be ephemeral but a durable name was set in request"]
    C --> F{"payload name 含 / 或 \\ ?"} -- "是" --> E2["400/10127 Consumer name can not contain path separators"]
    B -- "CONSUMER.CREATE.<stream>.<name>[.filter]（6+ token）" --> G["名称 = subject token；payload name 忽略"]
    G --> H{"payload durable_name 非空且 != subject?"} -- "是" --> E3["400/10017 consumer name in subject does not match durable name in request"]
    B -- "CONSUMER.DURABLE.CREATE.<stream>.<durable>（7 token）" --> I["名称 = subject durable；payload name 忽略"]
    I --> J{"payload durable_name 空?"} -- "是" --> E4["400/10018 consumer expected to be durable but a durable name was not set"]
    J -- "否" --> K{"durable_name != subject?"} -- "是" --> E3
    B -- "DURABLE.CREATE 形状 token 数非 7" --> L["不匹配官方订阅 → 无响应"]
    E3 --> M["成功：CONSUMER.INFO config.name=subject 名；durable_name 按 payload（匹配时）"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["handle_js_api rest 路由"] --> B{"CONSUMER.DURABLE.CREATE. 前缀?"}
    B -- "是" --> C{"consumer_rest 恰为 stream.durable?"}
    C -- "否" --> C1["return None（无响应，模拟官方精确订阅）"]
    C -- "是" --> D["api_consumer_name=durable、api_durable_route=true"]
    B -- "否" --> E{"CONSUMER.CREATE. 前缀?"}
    E -- "否" --> Z["其他 API"]
    E -- "是" --> F{"consumer_rest 含 '.'（subject 带名称）?"}
    F -- "是" --> G["api_consumer_name=name；若带 filter 则分离"]
    F -- "否" --> H["旧式 ephemeral：api_legacy_ephemeral=true；检查 payload name 分隔符 → 10127；生成候选名称"]
    D --> I["名称含 / 或 \\ → 400/10127"]
    G --> I
    H --> I
    I --> J["js_parse_consumer_config_with_limits"]
    J --> K["payload durable 校验：durable 路由空→10018、不等→10017；新式不等→10017；旧式 ephemeral 非空→10020"]
    K --> L{"api_consumer_name 存在?"} -- "是" --> M["effective name=subject 名（忽略 payload name）"]
    K --> N{"否（旧式 ephemeral）"} --> O["effective name=payload name 或候选名称"]
    M --> P["S139 名称资产校验 500/10052 → 默认/limits 校验"]
    O --> P
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["subject：$JS.API.CONSUMER.CREATE.S140.SUBJ / CONSUMER.DURABLE.CREATE.S140.D1 / CONSUMER.CREATE.S140"] --> B["route：new / durable / legacy ephemeral"]
    B --> C["payload config：name、durable_name、deliver_subject、ack_policy"]
    C --> D["名称决策：subject 名（new/durable）或 payload name（legacy）"]
    D --> E["错误：10017 / 10018 / 10020 / 10127"]
    D --> F["成功：CONSUMER.INFO config{name,durable_name,deliver_subject,num_replicas}"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats（raw request）
    participant N as nats-server v2.15.4
    C->>N: DURABLE.CREATE.S140.DMISS（payload 无 durable_name）
    N->>N: 七 token durable 路由；Config.Durable 为空 → 10018
    N-->>C: 400 consumer expected to be durable but a durable name was not set
    C->>N: DURABLE.CREATE.S140.DMIS2（durable_name=OTHER）
    N-->>C: 400/10017 consumer name in subject does not match durable name in request
    C->>N: CREATE.S140.NEWM（durable_name=OTHER）
    N-->>C: 400/10017（新式 durable 必须匹配 subject）
    C->>N: CREATE.S140（旧式 ephemeral，durable_name=LEG）
    N-->>C: 400/10020 consumer expected to be ephemeral but a durable name was set in request
    C->>N: CREATE.S140（旧式 ephemeral，name=bad/name）
    N->>N: consumerName 含 '/' → 10127
    N-->>C: 400 Consumer name can not contain path separators
    C->>N: DURABLE.CREATE.S140.bad/name
    N-->>C: 400/10127
    C->>N: CREATE.S140（旧式，name=LEGOK）→ 成功；CONSUMER.INFO name=LEGOK、durable 省略
    C->>N: CREATE.S140.SUBJ（payload name=PAYLOAD）→ 成功；INFO name=SUBJ
    C->>N: CREATE.S140.NDUR（durable_name=NDUR）→ 成功；INFO name=NDUR、durable_name=NDUR
    C->>N: DURABLE.CREATE.S140.D1（durable_name=D1）→ 成功；INFO name=D1、durable_name=D1
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats（raw request）
    participant H as handle_js_api
    participant P as js_parse_consumer_config_with_limits
    C->>H: DURABLE.CREATE.S140.DMISS
    H->>H: durable 路由恰为 stream.durable；名称=D MISS、api_durable_route=true
    H->>P: parse(payload, context{api_consumer_name=D MISS, api_durable_route=true})
    P->>P: payload durable_name 空 → 400/10018
    P-->>H: error
    H-->>C: 400 consumer expected to be durable but a durable name was not set
    C->>H: CREATE.S140.NEWM（durable_name=OTHER）
    H->>P: api_consumer_name=NEWM、durable 路由 false
    P->>P: payload durable_name 非空且 != subject → 400/10017
    C->>H: CREATE.S140（旧式，durable_name=LEG）
    H->>P: api_consumer_name=None、api_legacy_ephemeral=true
    P->>P: payload durable_name 非空 → 400/10020
    C->>H: CREATE.S140（旧式，name=bad/name）
    H->>H: 旧式 payload name 含 '/' → 400/10127
    C->>H: DURABLE.CREATE.S140.bad/name
    H->>H: subject_name 含 '/' → 400/10127
    C->>H: CREATE.S140（旧式，name=LEGOK）
    H->>P: api_consumer_name=None → effective name=payload name LEGOK
    P-->>H: Ok；INFO name=LEGOK、durable 省略
    C->>H: CREATE.S140.SUBJ（payload name=PAYLOAD）
    H->>P: api_consumer_name=SUBJ → effective name=SUBJ（忽略 payload name）
    P-->>H: Ok；INFO name=SUBJ
    C->>H: CREATE.S140.NDUR / DURABLE.CREATE.S140.D1
    P->>P: durable 与 subject 一致通过；名称取 subject；INFO name/durable_name 一致
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增 `consumer_api_name_routing_matches_reference_nats_server`：

- 官方 async-nats 创建 memory stream `S140`（subjects `s140.>`），用 raw request
  （subject 直接指定路由，payload 带 `stream_name`/`config`）测试：
  - **错误（6）**：
    - `DURABLE.CREATE.S140.DMISS`（payload 无 `durable_name`）→ 400/10018
      `consumer expected to be durable but a durable name was not set`；
    - `DURABLE.CREATE.S140.DMIS2`（`durable_name=OTHER`）→ 400/10017
      `consumer name in subject does not match durable name in request`；
    - `CREATE.S140.NEWM`（`durable_name=OTHER`）→ 400/10017；
    - `CREATE.S140`（旧式 ephemeral、`durable_name=LEG`）→ 400/10020
      `consumer expected to be ephemeral but a durable name was set in request`；
    - `CREATE.S140`（旧式 ephemeral、`name=bad/name`）→ 400/10127
      `Consumer name can not contain path separators`；
    - `DURABLE.CREATE.S140.bad/name` → 400/10127。
  - **成功（7）** 与 CONSUMER.INFO `name`/`durable_name`/`deliver_subject`/`num_replicas`：
    - `CREATE.S140.SUBJ`（payload `name=PAYLOAD`）→ 成功，INFO `name=SUBJ`、
      `durable_name` 省略、`deliver_subject=s140pn`、`num_replicas=0`（payload
      name 被忽略）；
    - `CREATE.S140.SUBJ2`（payload `name=bad/name`）→ 成功，INFO `name=SUBJ2`
      （payload name 被忽略，subject 名合法）；
    - `CREATE.S140.NDUR`（`durable_name=NDUR`）→ 成功，INFO `name=NDUR`、
      `durable_name=NDUR`、`deliver_subject=s140nd`；
    - `DURABLE.CREATE.S140.D1`（`durable_name=D1`）→ 成功，INFO `name=D1`、
      `durable_name=D1`；
    - `CREATE.S140.EPH`（无 durable）→ 成功，INFO `name=EPH`、`durable_name` 省略；
    - `CREATE.S140`（旧式 ephemeral、payload `name=LEGOK`）→ 成功，INFO
      `name=LEGOK`、`durable_name` 省略（旧式 payload name 生效）；
    - `DURABLE.CREATE.S140.D2`（payload `name=IGNORED`、`durable_name=D2`）→ 成功，
      INFO `name=D2`、`durable_name=D2`。
- 错误响应断言 type=`consumer_create_response`、code、err_code 与 description；
  `DURABLE.CREATE` 非恰好七 token 的 subject 形状在上游无订阅、无响应（候选同样
  静默），故 `10016` 在该 API 路径不可达，不纳入差分事件。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.503.0 原生 Windows `main` run 52704714043、标签 `v0.503.0` run 52704722783 均 completed successfully（无 WSL/Kiri），全部 544 项测试通过。

## 7. 边界

- 仅验证 memory stream、raw request、explicit ack、单账户 `$G`、单机；subject
  形状仅 `CREATE.<stream>`（5 token 旧式 ephemeral）、`CREATE.<stream>.<name>`
  （6 token 新式）、`DURABLE.CREATE.<stream>.<durable>`（7 token durable）；
  payload 仅 `name`/`durable_name` 的一致/不一致/缺失与路径分隔符；deliver_subject
  均为合法且不落于 stream subjects。
- 未验证带 filter 的新式 subject（`CREATE.<stream>.<name>.<filter>`）、
  `DURABLE.CREATE` 少/多 token 时的客户端 `no_responders` 503 行为（本测试客户端未
  协商、观察到无响应超时；候选以静默模拟）、`durable_name` 为空字符串与字段缺失的
  区别、`name` 与 `durable_name` 同时存在时的优先级细节、旧式 ephemeral 无 payload
  name 时随机名称（上游随机 hash vs 候选 ephemeral_N，非确定性未差分）、
  `DurableNameNotInSubject`（10016，API 订阅下不可达）、`stream_name` 与 subject
  stream 不一致（stream mismatch 错误）、`Direct`/`Sourcing` 名称升级、update 路径
  名称语义、名称资产字符（S139 已覆盖 subject token `*`/`>`）、durable-name 专属
  资产文案、多账户/tier、集群消费者。
- 未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后的 floor/num_redelivered
  投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、
  pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset
  定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
