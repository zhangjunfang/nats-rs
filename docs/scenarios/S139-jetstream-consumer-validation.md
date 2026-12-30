# S139 JetStream 消费者校验：push max_waiting、交付主题、名称与 replicas

**范围**：v0.502.0。生产补齐上游 `checkConsumerCfg`/单机消费者 API 的多项校验：
消费者名称资产字符与路径分隔符、`num_replicas` 负值与单机 `> 1`、push
`deliver_subject` 非法/保留/循环、push `max_waiting != 0`；并验证 pull/push
`max_waiting` 的归一化与 CONSUMER.INFO 投影。上游依据：
`consumer.go` 的 `checkConsumerCfg`（`isValidAssetName` 拒绝空白与
`. * > \ /`；`config.Replicas > 1` 在单机 API 由
`NewJSStreamReplicasNotSupportedError` 拒绝；`Replicas < 0` →
`NewJSReplicasCountCannotBeNegativeError`；push 分支
`!IsValidSubject || isReservedDestination` → `NewJSConsumerInvalidDeliverSubjectError`；
`deliveryFormsCycle` → `NewJSConsumerDeliverCycleError`；
`MaxWaiting != 0` → `NewJSConsumerPushMaxWaitingError`；
heartbeat <100ms → 10083）；`jetstream_api.go` 在路由解析后对
`consumerName` 含 `\`/`/` 返回 `NewJSConsumerNameContainsPathSeparatorsError`
（10127），并在单机模式对 `req.Config.Replicas > 1` 返回 10074。

## 1. 业务流程图

```mermaid
flowchart LR
    A["CREATE consumer 请求（subject 名称 / deliver_subject / max_waiting / num_replicas）"] --> B{"名称含路径分隔符?"}
    B -- "是" --> E1["400/10127 Consumer name can not contain path separators"]
    B -- "否" --> C{"名称含空白或 . * > \\ / ?"}
    C -- "是" --> E2["500/10052 consumer name can not contain '.', '*', '>', '\\', '/'"]
    C -- "否" --> D{"num_replicas > 1?"}
    D -- "是" --> E3["500/10074 replicas > 1 not supported in non-clustered mode"]
    D -- "否" --> F{"num_replicas < 0?"}
    F -- "是" --> E4["400/10133 replicas count cannot be negative"]
    F -- "否" --> G["正常创建；push: deliver_subject 有效/保留/循环与 max_waiting 校验"]
    G --> H["400/10112 或 400/10081 或 400/10080"]
    G --> I["成功；pull max_waiting 默认 512 / 显式正值保留；push max_waiting 省略"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["handle_js_api 解析 subject（stream/name/filter）"] --> B{"subject 派生 consumerName 含 / 或 \\ ?"}
    B -- "是" --> X1["400/10127"]
    B -- "否" --> C["js_parse_consumer_config_with_limits"]
    C --> D["effective name = payload name/durable 或 subject 名称"]
    D --> E{"js_is_valid_asset_name(name)?"}
    E -- "否" --> X2["500/10052 consumer name can not contain '.', '*', '>', '\\', '/'"]
    E -- "是" --> F{"num_replicas < 0?"}
    F -- "是" --> X3["400/10133 replicas count cannot be negative"]
    F -- "否" --> G["默认：max_waiting push 0 省略 / pull 0→512；max_ack_pending 等"]
    G --> H["S136/S138 负数/limits 默认与校验"]
    H --> I{"push?"}
    I -- "否" --> J["pull：max_waiting 负→0→512；返回"]
    I -- "是" --> K{"!is_valid_subject || reserved?"} -- "是" --> X4["400/10112 invalid push consumer deliver subject"]
    K -- "否" --> L{"deliver 匹配任一 stream subject?"} -- "是" --> X5["400/10081 consumer deliver subject forms a cycle"]
    L -- "否" --> M{"max_waiting != 0?"} -- "是" --> X6["400/10080 consumer in push mode can not set max waiting"]
    M -- "否" --> N["heartbeat <100ms → 10083；flow_control 无心跳 → 10108"]
    H --> O["handle_js_api: num_replicas > 1 → 500/10074"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["请求：name/durable/subject token、deliver_subject、max_waiting、num_replicas"] --> B{"subject 派生名称含 / 或 \\"}
    B -- "是" --> D1["error{code:400, err_code:10127}"]
    B -- "否" --> C["config 归一化：name、max_waiting、num_replicas"]
    C --> D{"名称资产/复制数/交付主题"}
    D --> E1["10052（name 字符）"]
    D --> E2["10133（replicas<0）/ 10074（replicas>1 单机）"]
    D --> E3["10112（deliver 非法/保留）/ 10081（循环）/ 10080（push max_waiting）"]
    C --> F["CONSUMER.INFO：push max_waiting 省略；pull 7/512；deliver_subject；num_replicas 0/1"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats（raw request）
    participant N as nats-server v2.15.4
    C->>N: CREATE $JS.API.CONSUMER.CREATE.S139.bad/name（deliver s139nsl）
    N->>N: consumerName 含 '/' → 10127
    N-->>C: 400 Consumer name can not contain path separators
    C->>N: CREATE $JS.API.CONSUMER.CREATE.S139.bad*name（deliver s139ns）
    N->>N: Name=bad*name → checkConsumerCfg isValidAssetName 失败
    N-->>C: 500/10052 consumer name can not contain '.', '*', '>', '\\', '/'
    C->>N: CREATE REPOVER（num_replicas=2）
    N->>N: 单机 API req.Config.Replicas > 1 → 10074
    N-->>C: 500 replicas > 1 not supported in non-clustered mode
    C->>N: CREATE REPNEG（num_replicas=-1）
    N->>N: checkConsumerCfg Replicas < 0 → 10133
    N-->>C: 400 replicas count cannot be negative
    C->>N: CREATE PUSHWAIT（push、max_waiting=5）
    N->>N: checkConsumerCfg 10080
    N-->>C: 400 consumer in push mode can not set max waiting
    C->>N: CREATE DINVALID（deliver s139..bad）/ DRES（deliver $JS.API.SOME.THING）
    N-->>C: 400/10112 invalid push consumer deliver subject
    C->>N: CREATE CYCLE1（S139C subjects cyc.>、deliver cyc.deliver）
    N->>N: deliveryFormsCycle → 10081
    N-->>C: 400 consumer deliver subject forms a cycle
    C->>N: CREATE 成功用例：push max_waiting 0/-1、pull 7/缺省/0/-3、deliver cycdeliver、replicas 0/1
    N-->>C: 成功；INFO push max_waiting 省略、pull 7 或 512、deliver_subject 保留、num_replicas 0/1
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats（raw request）
    participant H as handle_js_api
    participant P as js_parse_consumer_config_with_limits
    C->>H: CREATE $JS.API.CONSUMER.CREATE.S139.bad/name
    H->>H: subject_name 含 '/' → 400/10127
    H-->>C: Consumer name can not contain path separators
    C->>H: CREATE S139.bad*name
    H->>P: parse(payload, context{stream_subjects=["s139.>"]})
    P->>P: consumer_name="bad*name" → js_is_valid_asset_name false → 500/10052
    P-->>H: error
    H-->>C: 500 consumer name can not contain ...
    C->>H: CREATE REPOVER num_replicas=2
    H->>P: parse → 默认/负数/limits 校验通过
    H->>H: config.num_replicas > 1 → 500/10074
    H-->>C: replicas > 1 not supported in non-clustered mode
    C->>H: CREATE REPNEG num_replicas=-1
    P->>P: num_replicas < 0 → 400/10133
    P-->>H: error
    C->>H: CREATE PUSHWAIT max_waiting=5
    P->>P: max_waiting 正值保留 → push 分支 max_waiting != 0 → 400/10080
    C->>H: CREATE DINVALID / DRES
    P->>P: !is_valid_subject / js_reserved_deliver_subject → 400/10112
    C->>H: CREATE CYCLE1（stream_subjects cyc.>）
    P->>P: subject_matches_filter(deliver, stream subject) → 400/10081
    C->>H: CREATE 成功用例
    P->>P: push max_waiting 0 移除、负→0 移除；pull 0/负→512、显式 7 保留；name 校验通过
    H-->>C: 成功；INFO 投影与官方一致
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`consumer_push_max_waiting_deliver_subject_names_and_replicas_match_reference_nats_server`：

- 官方 async-nats 创建 memory stream `S139`（subjects `s139.>`）与 `S139C`
  （subjects `cyc.>`），用 raw create 测试：
  - **错误（12）**：
    - `PUSHWAIT`（push、`max_waiting=5`）→ 400/10080
      `consumer in push mode can not set max waiting`；
    - `PUSHNEG`（push、`max_waiting=-1`、pedantic）→ 400/10157
      `pedantic mode: max_waiting must not be negative`；
    - `bad*name` / `bad>name`（subject 名称 token 含 `*`/`>`，push）→ 500/10052
      `consumer name can not contain '.', '*', '>', '\\', '/'`；
    - `bad/name` / `bad\name`（subject 名称含路径分隔符）→ 400/10127
      `Consumer name can not contain path separators`；
    - `DINVALID`（`deliver_subject="s139..bad"`）→ 400/10112
      `invalid push consumer deliver subject`；
    - `DRES`（`deliver_subject="$JS.API.SOME.THING"`）→ 400/10112；
    - `CYCLE1`（S139C、`deliver_subject="cyc.deliver"`）→ 400/10081
      `consumer deliver subject forms a cycle`；`CYCLE2`（`deliver_subject="cyc.single"`）→ 400/10081；
    - `REPOVER`（`num_replicas=2`）→ 500/10074
      `replicas > 1 not supported in non-clustered mode`；
    - `REPNEG`（`num_replicas=-1`）→ 400/10133 `replicas count cannot be negative`。
  - **成功（9）**：
    - `PUSHNEGN`（push、`max_waiting=-1`）→ 成功；CONSUMER.INFO `max_waiting` 省略、
      `deliver_subject="s139pnn"`、`max_ack_pending=1000`；
    - `PUSHZERO`（push、`max_waiting=0`）→ 成功，INFO `max_waiting` 省略、
      `deliver_subject="s139pz"`；
    - `PULLW`（pull、`max_waiting=7`）→ 成功，INFO `max_waiting=7`、`deliver_subject` 省略；
    - `PULLWDEF`（pull、缺省）→ 成功，INFO `max_waiting=512`；
    - `PULLWZERO`（pull、0）→ 成功，INFO `max_waiting=512`；
    - `PULLWNEG`（pull、-3）→ 成功，INFO `max_waiting=512`；
    - `OKDEL`（S139C、deliver `cycdeliver`）→ 成功，INFO `deliver_subject="cycdeliver"`、
      `max_waiting` 省略；
    - `REPZERO`（`num_replicas=0`）→ 成功，INFO `name=REPZERO`、`num_replicas=0`；
    - `REPONE`（`num_replicas=1`）→ 成功，INFO `name=REPONE`、`num_replicas=1`。
- 错误响应断言 type=`consumer_create_response`、code、err_code、description 与官方
  逐字段一致；**1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52698428106、标签 `v0.502.0` run 52698437081 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅验证 memory stream、raw create、explicit ack、单账户 `$G`、单机模式；
  `max_waiting` 仅 pull 的 7/缺省/0/-3 与 push 的 5/0/-1；名称仅 subject token
  含 `*`、`>`、`/`、`\`；deliver 仅空 token、`$JS.API` 保留前缀、`cyc.>`/`cyc.single`
  循环；replicas 仅 -1/0/1/2。
- 未验证 payload 中 `name`/`durable_name` 与 subject 不一致的语义（上游 API 会以
  subject 名称覆盖并按 durable 匹配返回 10017/10018/10020，候选仍保留 payload
  优先的既有差异）、durable-name 专属资产错误文案在 API 路径的可达性（上游
  Name 先校验）、名称含空白（协议层 subject 不可含空白）、名称含 `.`（subject
  token 分隔符）、stream name 资产/路径校验（10128）、`max_waiting` 的 update
  路径、批量/并发 waiters 与 max_waiting 交互、`max_waiting` 与 heartbeat 请求的
  组合校验、replicas 与 stream `num_replicas` 关系（10126/10134，单机不可达）、
  多账户/tier、集群消费者 replicas、interest/workqueue retention 的 replicas 组合。
- 未覆盖 pull 的 delayed NAK/backoff 耗尽、max_deliver 耗尽后的 floor/num_redelivered
  投影、term/WPI/ACK 与 backoff 交互、并发 NAK/ACK 竞争、file store/重启恢复、
  pause/inactive、missed heartbeat/重连、priority、动态更新与重载、删除 reset
  定时器、集群/leaf/gateway/API 412、mirror/source、域切换、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
