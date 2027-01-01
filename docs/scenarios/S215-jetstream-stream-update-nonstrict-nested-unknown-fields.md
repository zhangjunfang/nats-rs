# S215 JetStream STREAM.UPDATE 非 strict 嵌套未知字段回退

**范围**：v0.578.0。上游 `unmarshalRequest` 先以 `DisallowUnknownFields` 解码；若失败且 `jetstream.strict == false`，则回退 `json.Unmarshal(msg, v)`。Go 标准解码忽略顶层及任意嵌套对象的未知字段，同时仍对已知字段做类型校验。候选 S212 在非 strict 下过滤顶层未知键，S214 规范化嵌套已知键，但未知嵌套键仍留在配置中并被保存；S215 在解码阶段丢弃已知结构体层级中的未知键，使 strict=false 行为与 Go fallback 一致，同时保持 strict 模式基于原始 payload 的未知字段报错。

- **上游依据**：
  - `server/jetstream_api.go` `unmarshalRequest`：`decoder.DisallowUnknownFields()` 解码出错后，若 `js.config.Strict` 为 false，执行 `json.Unmarshal(msg, v)`。标准库对未知字段（顶层与嵌套）直接跳过，不写入 struct，也不会进入 `checkStreamCfg`/响应 config。
  - 已知字段类型错误在 fallback 中仍然是错误：如 `placement.preferred=7` → 400/10025 `invalid JSON: json: cannot unmarshal number into Go struct field StreamConfigRequest.placement.preferred of type string`；`consumer_limits.max_ack_pending="x"` → 10025 类型错误。非 strict 不是"忽略所有校验"。
  - 顶层已知字段大小写折叠、嵌套已知字段大小写折叠（S213/S214）在 fallback 中同样生效；`metadata` 是 `map[string]string`，其任意键不是未知字段；`consumer_limits` 的未知键 Go 标准解码同样跳过。
  - strict 模式仍由 `DisallowUnknownFields` 返回 `400/10025 json: unknown field "<原始键>"`；S212–S214 行为不得回退。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - 共享 `StreamConfigRequest` 解码器在顶层规范化时只保留已知字段，未知顶层键不再进入 canonical Value。
  - `js_canonicalize_ascii_keys` 改为只插入允许的结构体字段；`js_canonicalize_stream_config_nested` 与 `js_canonicalize_stream_source` 因而对 `placement`、`subject_transform`、`republish`、`consumer_limits`、`mirror`、`sources` 及其 `subject_transforms`/`external`/`consumer` 子对象丢弃未知键，保留 Go 规范字段名。
  - strict 模式的未知字段错误仍通过 `js_stream_create_unknown_field(payload)` 扫描**原始** payload 得出，因此解码 Value 丢弃未知键不影响 strict 报错与原始键拼写。
  - 已知字段验证/归一化路径不变；非 strict 的已知字段类型错误继续由共享 validator 返回。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_nonstrict_nested_unknown_fields_match_reference_nats_server`（S215，1 normalized event）：两台服务 `jetstream { strict: false }`，在 S215A memory stream 上 8 个 UPDATE 探针：
  - `u01_unknown_top`：`Unknown_Field=1` → 成功，config 无未知字段（修复前已匹配）。
  - `u02_unknown_placement`：`Placement={"Cluster":"C1","Bogus":1}` → 成功，config placement 仅 `{"cluster":"C1"}`。
  - `u03_unknown_transform`：`Subject_Transform={"Src":"s215a.>","Dest":"out.>","Bogus":1}` → 成功，config 仅规范 src/dest。
  - `u04_unknown_republish`：`Republish={"Src":">","Dest":"out.>","Bogus":1}` → 成功，config 仅规范 src/dest。
  - `u05_unknown_consumer_limits`：`Consumer_Limits={"Max_Ack_Pending":10,"Bogus":1}` → 成功，config 仅 max_ack_pending（S214 validator 已移除未知键，修复前匹配）。
  - `u06_unknown_all`：placement/transform/republish/consumer_limits 同时含 `Bogus` → 成功，config 仅规范已知字段的并集。
  - `u07_known_placement_type`：小写 `placement.preferred=7` → 400/10025 placement.preferred string（fallback 仍类型校验，修复前已匹配）。
  - `u08_known_consumer_limit_type`：小写 `consumer_limits.max_ack_pending="x"` → 400/10025 int 类型错误（修复前已匹配）。
  - 比较 UPDATE 响应与最终 INFO 的 config/state 投影；错误探针旧配置不变。
- **结果与敏感性**：修复前 5 个事件键差异：`final_info`、`u02_unknown_placement`、`u03_unknown_transform`、`u04_unknown_republish`、`u06_unknown_all`；`u01`、`u05`、`u07`、`u08` 原本匹配。用 `HEAD`（v0.577.0）源码重跑重现同样 5 个差异；恢复后 S215 与 61 项 `stream_` 测试（含 S155–S170、S201–S214）通过。S212–S214 的 strict 未知字段、原始键拼写与大小写折叠行为未回退。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream 配置 API、`strict=false`；未覆盖 mirror/sources 嵌套未知键的非 strict 行为（实现中 source 规范化会丢弃未知键，但未单独差分）、嵌套类型错误的混合大小写原始字段拼写、仅大小写不同的重复键冲突顺序、转义/Unicode 键名、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway；严格模式由 S212–S214 覆盖，本场景不重复严格差分；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：STREAM.UPDATE 在 `strict=false` 下现与 Go fallback 一致：所有已知结构体层级的未知字段被忽略而非保存，已知字段仍做类型校验与大小写折叠，strict 模式继续基于原始 payload 报错；修复前 5 个差异，回退 v0.577.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE 请求（strict=false）"] --> B["DisallowUnknownFields 解码失败"]
    B --> C["回退 json.Unmarshal：未知字段全部忽略"]
    C --> D["已知字段 ASCII case-fold 与类型校验"]
    D -- "已知字段类型错误" --> E1["400/10025 Go 原文案；旧配置不变"]
    D -- "合法" --> E["未知嵌套键被丢弃；仅规范已知字段"]
    E --> F["checkStreamCfg 与保存"]
    F --> G["UPDATE 响应 config 不含未知键"]
    G --> H["STREAM.INFO 仅规范字段"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["payload JSON"] --> B["Value 解码"]
    B --> C["顶层：只保留允许字段并规范大小写"]
    C --> D["嵌套：js_canonicalize_ascii_keys 只插入允许字段"]
    D --> E["placement/subject_transform/republish/consumer_limits 未知键丢弃"]
    D --> F["mirror/sources 及 transforms/external/consumer 未知键丢弃"]
    E --> G["strict 模式另用原始 payload 扫描未知字段"]
    F --> G
    G -- "strict 且未知" --> X["400/10025 json: unknown field 原始拼写"]
    G -- "通过/非 strict" --> H["已知字段类型校验"]
    H --> I["S201–S214 默认化/合并/保存"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["原始 JSON：Unknown_Field、Placement.Cluster+Bogus、Transform/Republish/Consumer_Limits 含 Bogus"] --> B["原始 payload（供 strict 扫描）"]
    A --> C["Value 解码与顶层/嵌套规范化"]
    C --> D["只保留已知结构体字段；未知键丢弃"]
    B -- "strict" --> E["原始键未知字段错误"]
    D --> F["已知字段类型/语义校验"]
    F -- "错误" --> G["错误响应；旧配置不变"]
    F -- "成功" --> H["保存规范 config（无未知键）"]
    H --> I["UPDATE 响应 / INFO"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant G as json.Decoder / json.Unmarshal
    C->>S: STREAM.UPDATE S215A Unknown_Field=1 (strict=false)
    S->>G: DisallowUnknownFields 失败
    G->>G: 回退 json.Unmarshal，忽略 Unknown_Field
    S-->>C: update_response 不含 Unknown_Field
    C->>S: STREAM.UPDATE S215A Placement.Cluster=C1 Bogus=1
    G->>G: 回退解码忽略 Bogus
    S-->>C: update_response placement.cluster C1
    C->>S: STREAM.UPDATE S215A Subject_Transform.Src=s215a.> Dest=out.> Bogus=1
    G->>G: 忽略 transform.Bogus
    S-->>C: update_response subject_transform 规范 src/dest
    C->>S: STREAM.UPDATE S215A Republish.Src=> Dest=out.> Bogus=1
    G->>G: 忽略 republish.Bogus
    S-->>C: update_response republish 规范 src/dest
    C->>S: STREAM.UPDATE S215A Consumer_Limits.Max_Ack_Pending=10 Bogus=1
    G->>G: 忽略 limits.Bogus
    S-->>C: update_response consumer_limits max_ack_pending=10
    C->>S: STREAM.UPDATE S215A 全部嵌套含 Bogus
    S-->>C: update_response 仅规范已知字段并集
    C->>S: STREAM.UPDATE S215A placement.preferred=7
    S-->>C: 400/10025 placement.preferred of type string
    C->>S: STREAM.UPDATE S215A consumer_limits.max_ack_pending="x"
    S-->>C: 400/10025 max_ack_pending of type int
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.578.0
    participant D as 共享解码器与规范化
    participant V as 共享类型校验
    C->>S: STREAM.UPDATE S215A Unknown_Field=1 (strict=false)
    S->>D: disallow 失败，进入非 strict 路径
    D-->>S: 只保留允许顶层字段
    S-->>C: update_response 不含 Unknown_Field
    C->>S: STREAM.UPDATE S215A Placement.Cluster=C1 Bogus=1
    S->>D: js_canonicalize_stream_config_nested 只插入已知字段
    S-->>C: update_response placement.cluster C1
    C->>S: STREAM.UPDATE S215A Subject_Transform.Src=s215a.> Dest=out.> Bogus=1
    S->>D: transform 未知键丢弃
    S-->>C: update_response subject_transform 规范 src/dest
    C->>S: STREAM.UPDATE S215A Republish.Src=> Dest=out.> Bogus=1
    S->>D: republish 未知键丢弃
    S-->>C: update_response republish 规范 src/dest
    C->>S: STREAM.UPDATE S215A Consumer_Limits.Max_Ack_Pending=10 Bogus=1
    S->>D: limits 未知键丢弃
    S-->>C: update_response consumer_limits max_ack_pending=10
    C->>S: STREAM.UPDATE S215A 全部嵌套含 Bogus
    S-->>C: update_response 仅规范已知字段并集
    C->>S: STREAM.UPDATE S215A placement.preferred=7
    S->>V: 已知字段类型校验
    V-->>S: 400/10025 placement.preferred string
    C->>S: STREAM.UPDATE S215A consumer_limits.max_ack_pending="x"
    V-->>S: 400/10025 max_ack_pending int
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `unmarshalRequest` DisallowUnknownFields 失败后 `json.Unmarshal` | 共享解码器非 strict 路径 | strict=false 忽略未知字段；已知字段仍解码/校验 |
| Go 标准库忽略结构体未知字段 | `js_stream_config_top_field` + `js_canonicalize_ascii_keys` | 顶层与已知嵌套只保留规范字段，未知键丢弃 |
| `StreamSource`/transforms/external/consumer 未知字段 | `js_canonicalize_stream_source` | 递归丢弃未知键（实现，未单独差分） |
| strict 模式未知字段报错 | `js_stream_create_unknown_field(payload)` 读原始 payload | 丢弃 Value 未知键不改变 strict 400/10025 与原始拼写 |
| fallback 仍校验已知字段 | 共享 validator/对象校验 | `placement.preferred=7`、`consumer_limits.max_ack_pending="x"` 仍 10025 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.578.0。
- **覆盖**：S215A 的 8 个 UPDATE 探针（顶层/placement/transform/republish/consumer_limits 未知键、全部叠加、已知字段类型错误）与最终 INFO。
- **未覆盖**：见上方边界；特别不宣称 mirror/sources 未知嵌套非 strict 单独差分、混合大小写嵌套类型错误原始拼写、重复键冲突顺序、typed async-nats/file/cluster 已完成。
- **托管CI核验**：v0.578.0 原生 Windows `main` run 53195419492、标签 `v0.578.0` run 53195429112 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：STREAM.UPDATE 在 `strict=false` 下现与 Go fallback 一致：已知结构体层级未知字段被忽略而非保存，已知字段仍类型校验与大小写折叠，strict 模式继续基于原始 payload 报错；修复前 5 个差异，回退 v0.577.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
