# S169 JetStream StreamConfig mirror 与 sources 嵌套解码

**范围**：v0.532.0。补齐 `StreamConfig` 的 `mirror`（`*StreamSource`）与 `sources`（`[]*StreamSource`）嵌套类型解码、严格模式嵌套未知键、`null`/空数组归一化、subjects 默认条件与 mirror-with-subjects 语义（mirror/source 运行期复制/溯源与其余 checkStreamCfg 语义见边界）：

- **mirror**：
  - `null` → Go 指针 nil，INFO 省略 `mirror`；候选末尾删除；
  - 非对象且非 null → **400/10025** `invalid JSON: json: cannot unmarshal <kind> into Go struct field StreamConfigRequest.mirror of type server.StreamSource`。
- **sources**：
  - `null` → Go nil 切片，INFO 省略；`[]` → 空切片 `omitempty` 同样省略；候选末尾删除 null/空数组；
  - 非数组且非 null → **400/10025** `invalid JSON: json: cannot unmarshal <kind> into Go struct field StreamConfigRequest.sources of type []*server.StreamSource`；
  - 元素非对象非 null → **400/10025** `invalid JSON: json: cannot unmarshal <kind> into StreamConfigRequest.sources.<index> of type server.StreamSource`（注意该路径无 `Go struct field` 短语，含数组索引）。
- **StreamSource 字段**（mirror 路径为 `StreamConfigRequest.mirror`，sources 路径为 `StreamConfigRequest.sources.<index>`）：
  - `name`、`filter_subject` 非字符串且非 null → `... <path>.name|filter_subject of type string`；
  - `opt_start_seq` 非 null 且非 u64 → `... <path>.opt_start_seq of type uint64`（数字错误保留字面量，如 `cannot unmarshal number -1`）；
  - `opt_start_time` 非 null：非字符串 → `... <path>.opt_start_time of type time.Time`；非法 RFC3339 → `invalid JSON: parsing time "bad" as "2006-01-02T15:04:05Z07:00": cannot parse "bad" as "2006"`（复用 `js_go_rfc3339_parse_error`）；
  - `subject_transforms` 非 null 且非数组 → `... <path>.subject_transforms of type []server.SubjectTransformConfig`；元素非对象非 null → `invalid JSON: json: cannot unmarshal <kind> into StreamConfigRequest.<path>.subject_transforms.<index> of type server.SubjectTransformConfig`；元素 `src`/`dest` 非字符串且非 null → `... <path>.subject_transforms.<index>.src|dest of type string`（索引包含在路径中）；缺失/null 的 `src`/`dest` 补 `""`，null 元素归一化为零值对象；
  - `external` 非 null 且非对象 → `... <path>.external of type server.ExternalStream`；`api`/`deliver` 非字符串且非 null → `... <path>.external.api|deliver of type string`；缺失/null 补 `""`（Go 无 `omitempty`）；
  - `consumer` 非 null 且非对象 → `... <path>.consumer of type server.StreamConsumerSource`；`name`/`deliver_subject` 非字符串且非 null → `... <path>.consumer.name|deliver_subject of type string`；null 字段删除（Go `omitempty`）。
- **严格模式嵌套未知键**：`js_stream_create_unknown_field` 扩展扫描 `mirror`、`sources` 数组元素的 `StreamSource` 7 个字段白名单及其 `subject_transforms` 元素（`src`/`dest`）、`external`（`api`/`deliver`）、`consumer`（`name`/`deliver_subject`）；未知键 → **400/10025** `invalid JSON: json: unknown field "<key>"`。
- **subjects 语义**：仅当 `mirror` 不存在（或 null）且 `sources` 不存在/为空时，subjects 为空才默认 `[name]`；mirror 存在且 subjects 非空 → **400/10034** `stream mirrors can not contain subjects`；mirror/sources 存在而 subjects 为空时保持为空（INFO 省略 `subjects`）。
- **归一化**：`StreamSource` 的 `name` 缺失/null → `""`；`filter_subject` 空（null）删除；`opt_start_seq`/`opt_start_time`/`subject_transforms`/`external`/`consumer` 为 null 时删除；`mirror:null` 删除；`sources:null`/`sources:[]` 删除。

## 1. 业务流程图

```mermaid
flowchart LR
    A["mirror / sources RAW"] --> B{"mirror 非对象非 null?"}
    B -- "是" --> E1["400/10025 StreamConfigRequest.mirror of type server.StreamSource"]
    B -- "否" --> C{"sources 非数组非 null?"}
    C -- "是" --> E2["400/10025 StreamConfigRequest.sources of type []*server.StreamSource"]
    C -- "否" --> C2{"sources 元素非对象非 null?"}
    C2 -- "是" --> E3["400/10025 StreamConfigRequest.sources.i of type server.StreamSource"]
    C2 -- "否" --> D["StreamSource 字段类型：name/filter_subject string、opt_start_seq uint64、opt_start_time time.Time、subject_transforms []、external、consumer"]
    D -- "类型/时间解析错误" --> E4["400/10025 Go 文案（含数组索引）"]
    D -- "strict 未知键" --> E5["400/10025 json: unknown field"]
    D --> F["归一化：mirror null 删除；sources null/[] 删除；零值字段省略/补空"]
    F --> G{"mirror 存在且 subjects 非空?"}
    G -- "是" --> E6["400/10034 stream mirrors can not contain subjects"]
    G -- "否" --> H["subjects 仅在无 mirror 且无非空 sources 时默认 [name]"]
    H --> I["STREAM.CREATE 成功 / STREAM.INFO 投影"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_create"] --> B["js_stream_create_unknown_field：新增 mirror/sources 嵌套扫描"]
    B --> C["js_validate_stream_create_config_fields：mirror/sources/external/consumer/transform 类型"]
    C --> D["subjects 计算：mirror_present / sources_present"]
    D --> E{"subjects 为空?"}
    E -- "是" --> F{"mirror 或非空 sources?"}
    F -- "否" --> G["默认 subjects=[name]"]
    F -- "是" --> H["不默认 subjects"]
    E -- "否" --> I{"mirror 存在?"}
    I -- "是" --> J["400/10034"]
    I -- "否" --> K["subjects 校验"]
    G --> L["末尾归一化：mirror/sources null/[] 删除"]
    H --> L
    L --> M["transform/republish/placement 归一化"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["mirror/sources RAW"] --> Q["StreamSource 类型与 RFC3339 解析"]
    Q --> R["400/10025 错误"]
    Q --> S["归一化：零值字段省略/补空；null 删除"]
    S --> T["subjects 默认条件与 mirror+subjects 10034"]
    T --> U["STREAM.INFO config.mirror / config.sources 投影"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant D as json.Decoder
    participant K as checkStreamCfg
    C->>S: STREAM.CREATE payload（mirror / sources）
    S->>D: Decode（DisallowUnknownFields 递归）
    alt 类型/时间/未知键错误
        D-->>C: 400/10025 invalid JSON ...
    else 解码通过
        D->>K: checkStreamCfg
        K->>K: subjects 默认条件 / mirror-with-subjects 10034 / 其余语义
        K-->>C: stream_create_response / STREAM.INFO 投影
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
    P->>P: js_stream_create_unknown_field（mirror/sources 嵌套）
    P->>P: js_validate_stream_create_config_fields（mirror/sources 类型/时间）
    P->>P: subjects 默认条件 + mirror-with-subjects 10034
    P->>P: 末尾 mirror/sources null/[] 归一化
    alt 失败
        P-->>C: 400/10025 或 400/10034
    else 成功
        P-->>C: stream_create_response / STREAM.INFO 投影
    end
```

## 6. 上游依据与对应表

| 检查 | nats-server v2.15.4 | nats-rs v0.532.0 |
| --- | --- | --- |
| mirror 非对象 | 400/10025 `Go struct field StreamConfigRequest.mirror of type server.StreamSource` | 新增同文案 |
| sources 非数组 | 400/10025 `... StreamConfigRequest.sources of type []*server.StreamSource` | 新增同文案 |
| sources 元素非对象 | 400/10025 `... into StreamConfigRequest.sources.<index> of type server.StreamSource`（无 `Go struct field`） | 新增同文案 |
| StreamSource `name`/`filter_subject` | 400/10025 `... <path>.name|filter_subject of type string` | 新增同文案 |
| `opt_start_seq` | uint64；负数/小数数字字面量错误 `... <path>.opt_start_seq of type uint64` | 同 |
| `opt_start_time` | `*time.Time`；非字符串 `... of type time.Time`；非法 RFC3339 `invalid JSON: parsing time ...` | 同（复用 `js_go_rfc3339_parse_error`） |
| `subject_transforms` | `[]server.SubjectTransformConfig`；元素字段错误 `... <path>.subject_transforms.<index>.src|dest of type string` | 同 |
| `external` | `*server.ExternalStream`；`api`/`deliver` string，无 omitempty 投影补空 | 同 |
| `consumer` | `*server.StreamConsumerSource`；`name`/`deliver_subject` string，omitempty 省略空值 | 同 |
| 嵌套未知键（strict） | `json: unknown field "<key>"`（mirror/sources/transform/external/consumer 递归） | 扩展扫描 |
| subjects 默认 | 仅当无 mirror 且无 sources 时默认 `[name]`；mirror/sources 存在时 subjects 保持空 | 修正默认条件 |
| mirror 与 subjects 并存 | 400/10034 `stream mirrors can not contain subjects` | 新增同文案 |
| mirror/sources 语义校验 | 资产名、重复 source、filter/transform 互斥与重叠、consumer 规则、external 前缀、schedules/marker 限制、mirror_direct 继承 | 未实现（边界） |
| mirror/source 运行期复制/溯源 | mirror consumer、sourcing、subject transform 应用 | 未实现（边界） |

## 7. 验证

官方 async-nats 发送 36 个 raw `STREAM.CREATE` 请求并查询 13 个 `STREAM.INFO`：

- **13 个成功**：`mirror_name_only`（S169A：`mirror {"name":"S169REF"}`）、`mirror_opt_start_seq`（S169B：`opt_start_seq:5`）、`mirror_opt_start_time`（S169C：`opt_start_time:"2024-01-02T03:04:05Z"`）、`mirror_filter_subject`（S169D：`filter_subject:"s169d.>"`）、`mirror_subject_transforms`（S169E：`subject_transforms:[{"src":"s169e.*","dest":"s169e.out"}]`）、`mirror_external`（S169F：`external {"api":"$JS.EXT.API","deliver":"$JS.EXT.DELIVER"}`）、`mirror_consumer`（S169G：`consumer {"name":"C169","deliver_subject":"s169g.deliver"}`）、`sources_name_only`（S169H：`sources [{"name":"S169REF"}]`）、`sources_two`（S169I：两个 source，第二个带 `filter_subject:"s169i.>"`）、`sources_subject_transforms`（S169J：source 带 transforms）、`mirror_null`（S169K）、`sources_null`（S169L）、`sources_empty`（S169M：`sources:[]`）。
- **23 个错误**（全部 400/10025，除 mirror_with_subjects 为 400/10034）：
  - `mirror_string`（S169N）→ `json: cannot unmarshal string into Go struct field StreamConfigRequest.mirror of type server.StreamSource`；
  - `mirror_name_number`（S169O）→ `... StreamConfigRequest.mirror.name of type string`；
  - `mirror_opt_start_seq_string`（S169P）→ `... StreamConfigRequest.mirror.opt_start_seq of type uint64`；
  - `mirror_opt_start_time_number`（S169Q）→ `... StreamConfigRequest.mirror.opt_start_time of type time.Time`；
  - `mirror_opt_start_time_invalid`（S169R）→ `invalid JSON: parsing time "bad" as "2006-01-02T15:04:05Z07:00": cannot parse "bad" as "2006"`；
  - `mirror_subject_transforms_string`（S169S）→ `... StreamConfigRequest.mirror.subject_transforms of type []server.SubjectTransformConfig`；
  - `mirror_transform_src_number`（S169T）→ `... StreamConfigRequest.mirror.subject_transforms.0.src of type string`；
  - `mirror_unknown_field`（S169U）→ `json: unknown field "bogus"`；
  - `sources_string`（S169V）→ `... StreamConfigRequest.sources of type []*server.StreamSource`；
  - `sources_element_string`（S169W）→ `json: cannot unmarshal string into StreamConfigRequest.sources.0 of type server.StreamSource`；
  - `sources_name_number`（S169X）→ `... StreamConfigRequest.sources.0.name of type string`；
  - `sources_unknown_field`（S169Y）→ `json: unknown field "bogus"`；
  - `sources_subject_transforms_object`（S169Z）→ `... StreamConfigRequest.sources.0.subject_transforms of type []server.SubjectTransformConfig`；
  - `mirror_external_string`（S169AA）→ `... StreamConfigRequest.mirror.external of type server.ExternalStream`；
  - `mirror_external_api_number`（S169AB）→ `... StreamConfigRequest.mirror.external.api of type string`；
  - `mirror_external_unknown_field`（S169AC）→ `json: unknown field "bogus"`；
  - `mirror_consumer_string`（S169AD）→ `... StreamConfigRequest.mirror.consumer of type server.StreamConsumerSource`；
  - `mirror_consumer_deliver_number`（S169AE）→ `... StreamConfigRequest.mirror.consumer.deliver_subject of type string`；
  - `mirror_consumer_unknown_field`（S169AF）→ `json: unknown field "bogus"`；
  - `sources_opt_start_seq_negative`（S169AG）→ `json: cannot unmarshal number -1 into Go struct field StreamConfigRequest.sources.0.opt_start_seq of type uint64`；
  - `sources_external_unknown_field`（S169AH）→ `json: unknown field "bogus"`；
  - `sources_transform_src_number`（S169AI）→ `... StreamConfigRequest.sources.0.subject_transforms.0.src of type string`；
  - `mirror_with_subjects`（S169AJ：mirror + subjects）→ 400/10034 `stream mirrors can not contain subjects`。
- **13 个 `STREAM.INFO` 投影**（S169A–S169M）验证 mirror/sources 存在性与对象/数组内容、subjects 存在性：mirror-only/sources-only 时 subjects 省略；`mirror:null`/`sources:null`/`sources:[]` 时 mirror/sources 省略且 subjects 默认 `[name]`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.532.0 原生 Windows `main` run 52908011650、标签 `v0.532.0` run 52908018426 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S169 及全部 577 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、memory stream、raw `STREAM.CREATE`/`STREAM.INFO`、默认 strict。
- 本轮仅实现 mirror/sources 解码、归一化、subjects 默认条件与 mirror-with-subjects；未实现 checkStreamCfg 的其余 mirror/source 语义：资产名校验（`isValidAssetName`）、source 重复检测、`filter_subject` 与 `subject_transforms` 互斥、transform source 校验/重叠检测、mirror/source consumer 规则、external 前缀校验、`allow_msg_schedules` 与 source、`subject_delete_marker_ttl` 与 mirror、mirror_direct 继承/pedantic 校验等。
- 未实现/未验证 mirror/source 运行期复制/溯源（mirror consumer、sourcing、subject transform 应用、external 域/账户）、`STREAM.UPDATE` 路径、`sources:null` 元素的语义错误、typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者。
- 未覆盖 S168/S167/S166/S165/S164/S163/S162/S161/S160/S159/S158/S157/S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
