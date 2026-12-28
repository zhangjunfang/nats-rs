# S79 Connz 认证元数据与 MQTT 客户端过滤

**范围**：v0.444.0。上游依据：`server/monitor.go:ConnInfo.fill` 为每个连接填写
`MQTTClient = client.getMQTTClientID()`；`HandleConnz` 解析 `mqtt_client` 查询参数，
`Connz` 对开放与关闭记录都按该 ID 过滤。认证字段只在 `auth=1` 时填写：
`AuthorizedUser = getRawAuthUser()`、`NameTag = account.getNameTag()`（账户未设置
name tag 时回退账户名）、`Account` 仅在账户不是全局 `$G` 时设置；普通用户认证的
`IssuerKey`/`Tags` 为空。当前 nats-rs 客户端全部位于 `$G` 账户，开放连接在 `auth=1`
时的 `name_tag` 应为 `"$G"`，`account`/`issuer_key`/`tags`/`jwt`/`mqtt_client` 均应
省略；已关闭记录在 `auth=1` 时同样不输出默认账户的 `name_tag`。`/connz` 的
`filter_subject` 在 nats-server v2.15.4 的 HTTP 处理器中并不解析（它是程序化
`ConnzOptions` 字段），因此 HTTP 查询中的该参数必须被忽略。nats-rs 尚无 MQTT
监听器，所以所有 CLIENT 的 MQTT client id 为空，非空 `mqtt_client` 过滤匹配 0 条；
空过滤仍返回全部开放或关闭连接。

| 上游 | nats-rs |
|---|---|
| `ConnInfo.fill` 的 `MQTTClient = getMQTTClientID()` | `ConnzEntry.mqtt_client: Option<String>`，当前 CLIENT 均为 `None` |
| `HandleConnz` 解析 `mqtt_client`，`Connz` 对开放/关闭记录过滤 | `connz_json` 解析 `mqtt_client`，`connz_matches_filters` 对两类记录统一检查 |
| `auth=1` 时 `NameTag = account.getNameTag()`，默认 `$G` | `connz_open_entry` 在 `authorized_user` 分支写入 `"name_tag": "$G"` |
| `Account` 仅非全局账户输出；普通用户 `IssuerKey`/`Tags` 为空 | 继续省略 `account`/`issuer_key`/`tags`/`jwt`/`mqtt_client` |
| HTTP `/connz` 不解析 `filter_subject` | 不读取该查询参数，保持全部匹配 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["监控请求 /connz?auth=1&subs=1"] --> B["解析 auth、subs、mqtt_client 等查询参数"]
    B --> C{"mqtt_client 非空?"}
    C -- "是" --> D["过滤开放与关闭连接：当前无 MQTT 客户端，结果 0"]
    C -- "否" --> E["收集开放/关闭 CLIENT"]
    E --> F{"auth=1?"}
    F -- "是" --> G["输出 authorized_user 与 name_tag=$G；省略 account/issuer_key/tags/jwt"]
    F -- "否" --> H["省略认证字段"]
    G --> I["应用 user/acc 过滤并排序分页"]
    H --> I
    D --> I
    I --> J["返回 num_connections/total/connections"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["connz_json 解析查询"] --> B["decode auth/subs/state/sort/offset/limit/cid"]
    B --> C["读取 user/acc/mqtt_client; filter_subject 不参与 HTTP 过滤"]
    C --> D["构建开放 ConnzEntry（读客户端快照）"]
    C --> E["构建关闭 ConnzEntry（读关闭环形缓冲）"]
    D --> F["connz_open_entry: auth=1 时写 authorized_user + name_tag=$G"]
    E --> G["connz_closed_entry: auth=1 时写 authorized_user；默认账户不写 name_tag"]
    F --> H["connz_matches_filters: user/acc/mqtt_client"]
    G --> H
    H --> I{"entry.mqtt_client 与过滤值匹配?"}
    I -- "过滤为空或匹配" --> J["保留"]
    I -- "过滤非空且不匹配" --> K["丢弃（当前所有客户端均丢弃）"]
    J --> L["排序、分页并生成 JSON"]
    K --> L
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["HTTP query mqtt_client"] --> B["connz_json 的 mqtt_filter"]
    C["开放 CLIENT 快照"] --> D["ConnzEntry.mqtt_client=None"]
    E["关闭记录 ClosedClientRecord"] --> F["ConnzEntry.mqtt_client=None"]
    D --> G["connz_matches_filters"]
    F --> G
    B --> G
    G --> H["connections 数组"]
    C --> I["authorized_user/name_tag 快照"]
    I --> H
    H --> J["/connz JSON 响应"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as CLIENTS
    participant S as nats-server v2.15.4
    participant M as 监控调用方
    C->>S: CONNECT user/password + SUB s79.>
    C->>S: CONNECT user/password + SUB s79.b
    M->>S: GET /connz?auth=1&subs=1
    S-->>M: fill() 给 MQTTClient；auth=1 填 AuthorizedUser、NameTag=$G；全局账户省略 Account
    M->>S: GET /connz?auth=1&mqtt_client=s79-no-such
    S-->>M: 按 MQTTClient 过滤后 0 条
    M->>S: GET /connz?auth=0
    S-->>M: 省略 authorized_user/name_tag/issuer_key/tags/jwt
    M->>S: GET /connz?auth=1&acc=$G&filter_subject=s79.no.match
    S-->>M: HTTP 处理器不解析 filter_subject，仍返回 2 条
    C->>S: 关闭 s79-b
    M->>S: GET /connz?state=closed&user=s79b&auth=1
    S-->>M: 关闭记录 authorized_user 输出、默认账户 name_tag 省略
    M->>S: GET /connz?state=closed&mqtt_client=s79-no-such
    S-->>M: 0 条
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as CLIENTS
    participant S as nats-rs
    participant M as 监控调用方
    C->>S: CONNECT user/password + SUB s79.>
    C->>S: CONNECT user/password + SUB s79.b
    M->>S: GET /connz?auth=1&subs=1
    S-->>M: connz_open_entry 写 authorized_user 与 name_tag=$G；省略 account 等
    M->>S: GET /connz?auth=1&mqtt_client=s79-no-such
    S-->>M: mqtt_filter 非空，ConnzEntry.mqtt_client 全为 None，过滤后 0 条
    M->>S: GET /connz?auth=0
    S-->>M: 不进入 authorized_user 分支，省略 name_tag 等
    M->>S: GET /connz?auth=1&acc=$G&filter_subject=s79.no.match
    S-->>M: connz_json 不读取 filter_subject，仍返回 2 条
    C->>S: 关闭 s79-b
    M->>S: GET /connz?state=closed&user=s79b&auth=1
    S-->>M: connz_closed_entry 写 authorized_user，不写默认账户 name_tag
    M->>S: GET /connz?state=closed&mqtt_client=s79-no-such
    S-->>M: 0 条
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成
  `connz_auth_metadata_and_mqtt_filter_match_reference_nats_server`。配置两个用户
  `s79a`/`s79b`，官方 `async-nats` 客户端分别以 `s79-a`、`s79-b` 连接并订阅
  `s79.>`、`s79.b`；通过 `/connz` 观察。
- **9 个 normalized events** 与官方 nats-server v2.15.4 Windows 进程一致：
  1. `open_auth`：两连接均含 `authorized_user` 与 `name_tag="$G"`，省略
     `account`/`issuer_key`/`tags`/`jwt`/`mqtt_client`；
  2. `open_mqtt_missing`：非空 `mqtt_client` 返回 0 条；
  3. `open_mqtt_empty`：空 `mqtt_client` 等同于不过滤，返回 2 条；
  4. `open_no_auth`：省略 `authorized_user`/`name_tag`；
  5. `open_account_filter`：`acc=$G` 返回 2 条且不输出 `account`；
  6. `open_user_filter`：`user=s79b` 只返回 1 条；
  7. `open_filter_subject_ignored`：HTTP `filter_subject` 被忽略，仍返回 2 条；
  8. `closed_auth`：关闭记录输出 `authorized_user`，默认账户不输出 `name_tag`；
  9. `closed_mqtt_missing`：关闭记录的 MQTT 过滤同样返回 0 条。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s79-runtime`，无 WSL/Kiri；结果：Rust
  **478 passed / 0 failed**，lib **71**，WebSocket **45**，参考差分
  **321 passed / 0 failed，937 normalized events**，79 场景 / 395 图。证据在
  `artifacts/verification/v0.444.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.444.0`
  （4,207,616 字节）。
- 托管 CI 原生 Windows `main` run 52270531997、标签 `v0.444.0` run
  52270539870 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 只实现默认全局 `$G` 账户的开放连接 `name_tag`；多账户、JWT 账户、账户 name tag
  自定义和关闭记录的非默认账户 `account/name_tag` 仍依赖尚未实现的 accounts/JWT。
- 仅实现 `mqtt_client` 过滤的空结果语义；尚无 MQTT 监听器、MQTT client id 存储、
  真实 MQTT 连接及 `mqtt_client` 字段输出，带 MQTT 连接的过滤未差分。
- `filter_subject` 只确认 HTTP 查询被忽略；Go 程序化 `ConnzOptions.FilterSubject`
  API 未提供，`SubjectsCollide` 交集过滤未实现。`jwt`、`issuer_key`、`tags` 仅在
  普通用户认证下验证为空；bundle/JWT 认证未实现。
- 其余 Connz 字段、account slow stats、慢消费者恢复日志与其他 listener 未完成；
  **不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、
  性能 A/B 后置门禁不启动。
