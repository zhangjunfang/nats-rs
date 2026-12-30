# S143 JetStream 消费者名称与描述长度、durable 资产字符

**范围**：v0.506.0。实现上游 `checkConsumerCfg`/`addConsumerWithAction` 的剩余名称与描述校验：

- `Description` 非空且 `len(description) > JSMaxDescriptionLen`（`4*1024`）→ **400/10107
  `consumer description is too long, maximum allowed is 4096`**。
- durable 名称长度 `> JSMaxNameLen`（255）→ **400/10102 `consumer name is too long,
  maximum allowed is 255`**；上游在 `addConsumerWithAction` 中于 `checkConsumerCfg`
  完成后检查 durable 名称长度。
- `checkConsumerCfg` 先校验 `Name` 再校验 `Durable` 的资产字符；两者均使用
  **500/10052**，但描述不同：
  - `consumer name can not contain '.', '*', '>', '\\', '/'`；
  - `consumer durable name can not contain '.', '*', '>', '\\', '/'`。
  候选把有效名称与 payload durable 的资产校验移到 Direct 守卫与 10132
  durable/name 一致性之前，以匹配上游顺序。

## 1. 业务流程图

```mermaid
flowchart LR
    A["消费者创建请求 config"] --> B{"description 长度 > 4096?"}
    B -- "是" --> E1["400/10107 consumer description is too long, maximum allowed is 4096"]
    B -- "否" --> C{"有效 consumer name 资产字符非法?"}
    C -- "是" --> E2["500/10052 consumer name can not contain ..."]
    C -- "否" --> D{"payload durable_name 非空且资产字符非法?"}
    D -- "是" --> E3["500/10052 consumer durable name can not contain ..."]
    D -- "否" --> F["继续 Direct/10132/filter/limits 等校验"]
    F --> G{"durable_name 长度 > 255?"}
    G -- "是" --> E4["400/10102 consumer name is too long, maximum allowed is 255"]
    G -- "否" --> H["创建消费者成功"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["checkConsumerCfg / js_parse_consumer_config_with_limits"] --> B["description.len > 4*1024"]
    B -- "是" --> E1["400/10107"]
    B -- "否" --> C["is_valid_asset_name(consumer_name)"]
    C -- "否" --> E2["500/10052 name 文案"]
    C -- "是" --> D["payload durable_name 非空?"]
    D -- "是" --> E["is_valid_asset_name(durable_name)"]
    E -- "否" --> E3["500/10052 durable 文案"]
    E -- "是" --> F["继续"]
    D -- "否" --> F
    F --> G["Direct 守卫（S142）"]
    G --> H["10132 durable/name 一致性（S143 前移前仅防御）"]
    H --> I["S141 filter / S138 limits / S140 名称路由"]
    I --> J["addConsumerWithAction: durable len > 255"]
    J -- "是" --> E4["400/10102"]
    J -- "否" --> K["成功"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["请求 payload config JSON"] --> Q["description: string"]
    Q --> R["len(description) 字节数"]
    R -- "> 4096" --> T["400/10107"]
    R -- "<= 4096" --> U["保留原 description"]
    P --> V["name / durable_name"]
    V --> W["有效 consumer name（API 路由取 subject token）"]
    W --> X["is_valid_asset_name"]
    X -- "非法" --> Y["500/10052 name 文案"]
    P --> Z["payload durable_name"]
    Z --> AA["is_valid_asset_name"]
    AA -- "非法" --> AB["500/10052 durable 文案"]
    Z --> AC["len(durable_name)"]
    AC -- "> 255" --> AD["400/10102"]
    U --> AE["成功响应 / INFO 投影 description、name"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant JS as checkConsumerCfg / addConsumerWithAction
    C->>S: PUB $JS.API.CONSUMER.CREATE.S143.<name> 或 DURABLE.CREATE
    S->>JS: 解析 API 路由与名称
    alt description 超 4096
        JS-->>C: 400/10107
    else durable 名称超 255
        JS-->>C: 400/10102
    else 成功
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
    C->>S: PUB $JS.API.CONSUMER.CREATE.S143.<name> 或 DURABLE.CREATE
    S->>H: $JS.API 处理器
    H->>P: 传入名称上下文/limits
    P->>P: description 长度、name/durable 资产字符、Direct、filter、limits
    P->>P: 末尾检查 durable_name 长度
    alt description > 4096
        P-->>H: 400/10107
    else durable > 255
        P-->>H: 400/10102
    else 合法
        P-->>H: (config, consumer_name)
        H-->>C: consumer_create_response（无 error）
    end
```

## 6. 上游依据与对应表

| 上游逻辑 | nats-server v2.15.4 | nats-rs v0.506.0 |
| --- | --- | --- |
| description 上限 | `checkConsumerCfg`: `len > JSMaxDescriptionLen (4096)` → 400/10107 | `description.len() > 4096` → 400/10107 |
| durable 长度 | `addConsumerWithAction`: `isDurable && len(Durable) > JSMaxNameLen (255)` → 400/10102 | parse 末尾 `payload_durable_name.len() > 255` → 400/10102 |
| name 资产字符 | `checkConsumerCfg` 先校验 Name → 500/10052 name 文案 | 先校验有效 `consumer_name` → 500/10052 name 文案 |
| durable 资产字符 | 再校验 Durable → 500/10052 durable 文案 | 再校验 payload `durable_name` → 500/10052 durable 文案 |
| 校验顺序 | name/durable 资产在 10132 与 direct 之前；durable 长度在全部 check 之后 | 资产校验位于 Direct/10132 之前；durable 长度位于 parse 末尾 |

## 7. 验证

官方 async-nats 创建 memory stream `S143`（subjects `s143.>`），raw create 请求：

- **2 个错误**：
  - `CREATE.S143.DESCERR`、`description` 为 4097 个 `d` → 400/10107 `consumer description is too long, maximum allowed is 4096`；
  - `DURABLE.CREATE.S143.<256 个 d>`、`durable_name` 为 256 个 `d` → 400/10102 `consumer name is too long, maximum allowed is 255`。
- **2 个成功 + CONSUMER.INFO 投影**：
  - `CREATE.S143.DESCOK`、`description` 为 4096 个 `d` → INFO `name_len=6`、`description_len=4096`；
  - `DURABLE.CREATE.S143.<255 个 e>`、`durable_name` 为 255 个 `e` → INFO `name_len=255`、`description_len=null`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- lib 单测 `consumer_durable_asset_chars_use_the_durable_error_message`：
  `name=GOOD`/`durable_name=bad*name` → 500/10052 durable 文案；`name=bad*name` → 500/10052 name 文案。

## 8. 边界

- 仅 memory stream、raw create、pull/durable push、explicit、单账户 `$G`、单机。
- description 仅 ASCII `d` 的 4096/4097 字节边界；未验证多字节 UTF-8（Go `len(string)` 与
  Rust `str::len()` 均计字节，但未做差分）、空字符串、更新路径、description 在其他错误组合下的优先级。
- durable 名称仅 255/256 个 ASCII 字符与资产字符（`bad*name` 仅直接解析单测）；
  未验证 ephemeral 名长度、subject 名与 payload durable 长度组合、`.`/`>`/`\`/`/` 在 API
  路由下的专属 durable 文案（API 名称校验可能先行）、更新路径、file/集群、多账户/tier。
- 未覆盖 Direct 合法语义、Sourcing、priority、filter 与 stream subjects 包含关系、no_responders、
  subject-filter 形态、file store/重启恢复、pause/inactive、heartbeat/重连、动态更新/重载、
  集群/leaf/gateway/API 412、mirror/source、域切换、并发、慢消费者；其余 JetStream 与
  P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4
  1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
