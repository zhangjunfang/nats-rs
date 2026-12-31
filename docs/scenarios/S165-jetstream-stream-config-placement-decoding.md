# S165 JetStream StreamConfig placement 解码与 preferred 限制

**范围**：v0.528.0。补齐 `StreamConfig.Placement`（`cluster` string、`tags` []string、`preferred` string，均 `omitempty`）的解码、归一化与 `preferred` 限制：

- **解码**（Go `encoding/json` strict）：
  - 非对象且非 null（字符串/数组/数字/布尔）→ **400/10025** `invalid JSON: json: cannot unmarshal <kind> into Go struct field StreamConfigRequest.placement of type server.Placement`；
  - `cluster` 或 `preferred` 非字符串且非 null → **400/10025** `... into Go struct field StreamConfigRequest.placement.cluster|preferred of type string`；
  - `tags` 非数组且非 null → **400/10025** `... into Go struct field StreamConfigRequest.placement.tags of type []string`；
  - `tags` 元素非字符串且非 null → **400/10025** `... into StreamConfigRequest.placement.tags.<index> of type string`（无 “Go struct field” 短语）；元素 `null` 按 Go 零值解码为 `""`；
  - 严格模式未知嵌套键（不在 `cluster`/`tags`/`preferred`）→ **400/10025** `invalid JSON: json: unknown field "<key>"`。布尔/数组等 placement 本身不参与未知键扫描。
- **归一化**（上游在 `checkStreamCfg` 末尾、subject_transform/republish 之后执行）：
  - `placement: null` → nil 指针，INFO 省略 `placement`；
  - `placement:{}`、所有字段为空串或 `tags:null` → 结构体与 `&Placement{}` `DeepEqual`，置 nil，INFO 省略；
  - `cluster`/`preferred` 的空串与 null 字段按 `omitempty` 从投影移除；
  - `tags:[]` 在 Go 中解码为非 nil 空切片，`DeepEqual` 与 nil 不同，因此 placement 指针保留；JSON 序列化时空 tags 被 `omitempty` 省略，INFO 得到 `placement:{}`（候选保留空 placement 对象）；
  - `tags:[null]` → 非 nil `[""]` 切片，INFO 投影 `tags:[""]`；
  - `cluster`/`tags` 的非空值按输入投影。
- **`preferred` 限制**：归一化移除空 `preferred` 后，若 placement 非 nil 且 `preferred != ""` → **500/10052** `preferred server not permitted in placement`（上游 `checkStreamCfg` 末尾的 “For now don't allow preferred server in placement”）。`placement:{"cluster":"C1","tags":["a"],"preferred":"P1"}` 与 `{"preferred":"P1"}` 均被此错误拒绝。
- 候选此前仅有 placement 顶层白名单，无任何嵌套类型、严格未知键、归一化或 `preferred` 检查；本轮在 `js_validate_stream_create_config_fields` 末尾新增 placement 解码校验（null tags 元素→`""`），扩展 `js_stream_create_unknown_field` 扫描 placement 嵌套键（同时修正其 consumer_limits 查找使用 `?` 导致无 consumer_limits 时提前返回的问题），并在 `js_parse_create` 末尾（persist async 之后、consumer_limits 之前）执行 placement 归一化与 `preferred` 错误。

## 1. 业务流程图

```mermaid
flowchart LR
    A["StreamConfig.placement"] --> B{"非对象且非 null?"}
    B -- "是" --> E1["400/10025 server.Placement"]
    B -- "否" --> C{"子字段类型或严格未知键?"}
    C -- "类型错误" --> E2["400/10025 placement.cluster/preferred/tags/element"]
    C -- "严格未知键" --> E3["400/10025 json: unknown field"]
    C -- "合法" --> D["归一化：null/空串删除；tags:null 删除；tags:[] 保留空对象"]
    D --> F{"preferred 非空?"}
    F -- "是" --> E4["500/10052 preferred server not permitted in placement"]
    F -- "否" --> G["STREAM.INFO placement 投影"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_create 解码级校验"] --> B["js_stream_create_unknown_field：顶层 + consumer_limits + placement 嵌套键"]
    B --> C["js_validate_stream_create_config_fields：placement 类型校验，null tags 元素→空串"]
    C --> D["name/description/metadata/replicas → subjects → defaults/features/persist async"]
    D --> E["placement 归一化：null/{} 删除；空串/null 字段删除；tags:[] 保留空对象"]
    E --> F["preferred 非空 → 500/10052"]
    F --> G["consumer_limits/末尾 metadata 与响应"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["placement RAW"] --> Q["serde_json Value 对象"]
    Q --> R["类型校验：cluster/preferred string、tags []string、元素 null→空串"]
    R --> S["400/10025 错误"]
    R --> T["归一化：空串/null 删除；tags:null 删键；tags:[] 保留空对象"]
    T --> U["preferred 检查 → 500/10052"]
    U --> V["STREAM.INFO config.placement 投影"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant D as json.Decoder
    participant K as checkStreamCfg
    C->>S: STREAM.CREATE payload（placement）
    S->>D: Decode（DisallowUnknownFields 递归）
    alt 类型或嵌套未知键错误
        D-->>C: 400/10025 invalid JSON ...
    else 解码通过
        S->>K: checkStreamCfg 其余校验，末尾 placement 归一化
        alt preferred 非空
            K-->>C: 500/10052 preferred server not permitted in placement
        else 合法
            K-->>C: stream_create_response / STREAM.INFO
        end
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant P as js_parse_create
    C->>S: PUB STREAM.CREATE.<name>
    S->>P: payload、strict
    P->>P: strict 未知键（placement 嵌套） + placement 类型校验
    P->>P: 其余字段校验 → placement 归一化 → preferred 检查
    alt 校验失败
        P-->>C: 400/10025 或 500/10052
    else 通过
        P-->>C: stream_create_response
    end
```

## 6. 上游依据与对应表

| 检查 | nats-server v2.15.4 | nats-rs v0.528.0 |
| --- | --- | --- |
| placement 非对象 | 400/10025 `Go struct field StreamConfigRequest.placement of type server.Placement` | 新增同文案 |
| `cluster`/`preferred` 类型 | 400/10025 `... StreamConfigRequest.placement.cluster|preferred of type string` | 新增同文案 |
| `tags` 类型 | 400/10025 `... StreamConfigRequest.placement.tags of type []string` | 新增同文案 |
| `tags` 元素类型 | 400/10025 `... StreamConfigRequest.placement.tags.<index> of type string` | 新增同文案（不含 Go struct field） |
| `tags` null 元素 | Go 零值 `""`，投影 `[""]` | null→`""` |
| 严格嵌套未知键 | 400/10025 `invalid JSON: json: unknown field "<key>"` | 扩展 `js_stream_create_unknown_field` 扫描 placement |
| `placement:{}`/空串/`null`/`tags:null` | 零结构体 → nil，INFO 省略 | 归一化删除 |
| `tags:[]` | 非 nil 空切片 → 指针保留，投影 `{}` | 保留空 placement 对象 |
| `placement:null` | nil 指针，INFO 省略 | 删除 placement 键 |
| `preferred` 非空 | 500/10052 `preferred server not permitted in placement` | 新增同文案（归一化之后） |

## 7. 验证

官方 async-nats 发送 20 个 raw `STREAM.CREATE` 请求并查询 8 个 `STREAM.INFO`：

- **8 个成功**：`placement_cluster_ok`（S165A：INFO placement 对象、`cluster="C1"`、无 preferred/tags）、`placement_tags_ok`（S165C：`tags=["a","b"]`）、`placement_empty_object`（S165E：INFO placement 省略）、`placement_null`（S165F：省略）、`placement_empty_strings`（S165G：`cluster`/`preferred` 空串 → 省略）、`placement_tags_empty_array`（S165H：INFO `placement` 为对象且 cluster/preferred/tags 均省略，即 `{}`）、`placement_tags_null_element`（S165I：`tags=[""]`）、`placement_tags_null`（S165J：`tags:null` → 省略）。
- **12 个错误**：
  - `placement_preferred_rejected`（S165B：`{"preferred":"P1"}`）、`placement_combined_preferred_rejected`（S165D：`{"cluster":"C1","tags":["a"],"preferred":"P1"}`）→ **500/10052** `preferred server not permitted in placement`；
  - `placement_string`/`placement_array`/`placement_number`/`placement_bool`（S165K–N）→ **400/10025** `Go struct field StreamConfigRequest.placement of type server.Placement`；
  - `cluster_number`（S165O）、`preferred_number`（S165P）→ **400/10025** `StreamConfigRequest.placement.cluster|preferred of type string`；
  - `tags_string`（S165Q）→ **400/10025** `Go struct field StreamConfigRequest.placement.tags of type []string`；
  - `tags_element_number`（S165R）、`tags_element_object`（S165S）→ **400/10025** `StreamConfigRequest.placement.tags.0 of type string`；
  - `unknown_field`（S165T）→ **400/10025** `invalid JSON: json: unknown field "bogus"`。
- **8 个 `STREAM.INFO` 投影**（S165A/C/E/F/G/H/I/J）验证 placement 存在性/对象性、cluster/preferred/tags 的值与存在性。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.528.0 原生 Windows `main` run 52885364974、标签 `v0.528.0` run 52885371294 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S165 及全部 572 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、memory stream、raw `STREAM.CREATE`/`STREAM.INFO`、默认 strict。
- 未验证：placement 在集群中的实际调度语义、`tags` 元素非 ASCII/重复元素、`preferred` 在非空余字段下的其他错误优先级、非严格模式嵌套未知键（Go 忽略未知键；候选仅在 strict 执行嵌套检查，非严格投影未归一化、未验证）、大小写混合嵌套字段名、`placement` 与其他非法字段组合的首错顺序、`STREAM.UPDATE` 的 placement 归一化、其他嵌套结构（`mirror`/`sources`/`subject_transform`/`republish`）的严格未知键与类型、typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者。
- 未覆盖 S164/S163/S162/S161/S160/S159/S158/S157/S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
