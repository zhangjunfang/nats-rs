# S166 JetStream StreamConfig subject_transform 与 republish 嵌套解码

**范围**：v0.529.0。补齐 `StreamConfig` 的 `subject_transform` 与 `republish` 两个嵌套结构的类型解码、严格模式嵌套未知键与 `null` 投影归一化（映射/循环语义不在本轮范围，见边界）：

- `subject_transform`（`SubjectTransformConfig`：`src` string、`dest` string，均无 `omitempty`）：
  - `null` → Go 指针 nil，INFO 省略 `subject_transform`；候选本轮在归一化时删除该键；
  - 非对象且非 null（字符串/数组/数字/布尔）→ **400/10025** `invalid JSON: json: cannot unmarshal <kind> into Go struct field StreamConfigRequest.subject_transform of type server.SubjectTransformConfig`；
  - `src`/`dest` 非字符串且非 null → **400/10025** `... into Go struct field StreamConfigRequest.subject_transform.src|dest of type string`；
  - 严格模式嵌套未知键 → **400/10025** `invalid JSON: json: unknown field "<key>"`（`js_stream_create_unknown_field` 新增对 `src`/`dest` 白名单的扫描）；
  - 投影归一化：对象内缺失或 null 的 `src`/`dest` 写入 `""`（Go 两字段无 `omitempty`，对象存在时总会序列化两个字段）。
- `republish`（`RePublish`：`src` string `omitempty`、`dest` string、`headers_only` bool `omitempty`）：
  - `null` → 指针 nil，INFO 省略 `republish`；候选归一化删除；
  - 非对象且非 null → **400/10025** `invalid JSON: json: cannot unmarshal <kind> into Go struct field StreamConfigRequest.republish of type server.RePublish`；
  - `src`/`dest` 非字符串且非 null → `... into Go struct field StreamConfigRequest.republish.src|dest of type string`；`headers_only` 非布尔且非 null → `... republish.headers_only of type bool`；
  - 严格模式嵌套未知键 → `invalid JSON: json: unknown field "<key>"`（白名单 `src`/`dest`/`headers_only`）；
  - 投影归一化：对象内缺失或 null 的 `dest` 写入 `""`（无 `omitempty`）；`headers_only` 为 null 时删除（空值/false 被 `omitempty` 省略）；`src` 为 null 时删除（omitempty）。
- 上游语义校验未在本轮实现/验证：`subject_transform` 的 `IsValidSubject` 与 `ValidateMapping`/`NewSubjectTransform`（本轮探测确认 `{"src":"s166b.*","dest":"s166b.out.*"}` 被参考服务器以 **10156** `stream transform: invalid subject` 拒绝；合法的 `s166b.*`→`s166b.out` 探测通过）；`republish` 的空 `src` 置 ">"（非 pedantic）与 pedantic 错误、与 stream subjects 的循环检测（`stream configuration for republish destination forms a cycle`）、`NewSubjectTransform` 合法性（`stream configuration for republish with transform from '%s' to '%s' not valid`）。
- 候选此前只有 `subject_transform`/`republish` 顶层白名单；本轮在 `js_validate_stream_create_config_fields` 末尾加入类型与字段归一化、扩展 `js_stream_create_unknown_field` 的嵌套扫描，并在 `js_parse_create` 末尾删除 null 的 `subject_transform`/`republish`。

## 1. 业务流程图

```mermaid
flowchart LR
    A["subject_transform / republish"] --> B{"非对象且非 null?"}
    B -- "是" --> E1["400/10025 server.SubjectTransformConfig / server.RePublish"]
    B -- "否" --> C{"子字段类型或严格未知键?"}
    C -- "字段类型" --> E2["400/10025 src/dest string、headers_only bool"]
    C -- "严格未知键" --> E3["400/10025 json: unknown field"]
    C -- "合法" --> D["归一化：null 对象删除；缺失 src/dest 补空串；headers_only 空省略"]
    D --> F["STREAM.INFO subject_transform / republish 投影"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_create 解码级校验"] --> B["js_stream_create_unknown_field：顶层 + consumer_limits + placement + subject_transform + republish 嵌套键"]
    B --> C["js_validate_stream_create_config_fields：transform/republish 类型校验与缺失字段归一化"]
    C --> D["name/description/metadata/replicas → subjects → defaults/features/persist"]
    D --> E["末尾归一化：null subject_transform/republish 删除"]
    E --> F["metadata/_nats.* 注入与响应"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["subject_transform / republish RAW"] --> Q["serde_json Value"]
    Q --> R["类型校验：server.SubjectTransformConfig/server.RePublish、src/dest string、headers_only bool"]
    R --> S["400/10025 错误"]
    R --> T["归一化：null→删除；transform src/dest 缺失/null→空串；republish dest 缺失/null→空串；headers_only/src null→删除"]
    T --> U["STREAM.INFO config 投影"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant D as json.Decoder
    participant K as checkStreamCfg
    C->>S: STREAM.CREATE payload（subject_transform / republish）
    S->>D: Decode（DisallowUnknownFields 递归）
    alt 类型或嵌套未知键错误
        D-->>C: 400/10025 invalid JSON ...
    else 解码通过
        D->>K: checkStreamCfg 语义校验（映射/循环/空 src；本轮边界）
        K-->>C: stream_create_response / INFO（映射/转发语义未实现）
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
    P->>P: strict 未知键（subject_transform/republish 嵌套） + 类型校验
    P->>P: 其余字段校验 + 末尾 null 归一化
    alt 解码校验失败
        P-->>C: 400/10025
    else 通过
        P-->>C: stream_create_response（映射/转发语义未实现）
    end
```

## 6. 上游依据与对应表

| 检查 | nats-server v2.15.4 | nats-rs v0.529.0 |
| --- | --- | --- |
| transform 非对象 | 400/10025 `Go struct field StreamConfigRequest.subject_transform of type server.SubjectTransformConfig` | 新增同文案 |
| transform `src`/`dest` 类型 | 400/10025 `... StreamConfigRequest.subject_transform.src|dest of type string` | 新增同文案 |
| transform 严格未知键 | 400/10025 `json: unknown field "<key>"` | 扩展嵌套扫描（src/dest） |
| transform null | 指针 nil，INFO 省略 | 归一化删除 |
| transform 缺失字段投影 | 对象存在时 `src`/`dest` 均序列化（可为 `""`） | 缺失/null→`""` |
| republish 非对象 | 400/10025 `... StreamConfigRequest.republish of type server.RePublish` | 新增同文案 |
| republish `src`/`dest`/`headers_only` 类型 | 400/10025 `... republish.src|dest of type string`、`... republish.headers_only of type bool` | 新增同文案 |
| republish 严格未知键 | 400/10025 `json: unknown field "<key>"` | 扩展嵌套扫描（src/dest/headers_only） |
| republish null | 指针 nil，INFO 省略 | 归一化删除 |
| republish 字段投影 | `dest` 无 omitempty 总是串行化；`src`/`headers_only` 空值省略 | dest 缺失/null→`""`；src/headers_only null 删除 |
| transform 映射语义 | `IsValidSubject` + `ValidateMapping`（10156 等错误） | 未实现（边界） |
| republish 语义 | 空 src→">"、pedantic、循环检测、`NewSubjectTransform` | 未实现（边界） |

## 7. 验证

官方 async-nats 发送 17 个 raw `STREAM.CREATE` 请求并查询 6 个 `STREAM.INFO`：

- **6 个成功**：`transform_valid_literal`（S166A：`{"src":"s166a.src","dest":"s166a.dest"}`；INFO 投影 src/dest）、`transform_valid_wildcard`（S166B：`{"src":"s166b.*","dest":"s166b.out"}` 2 token→2 token 合法映射）、`transform_null`（S166C：INFO `subject_transform` 省略）、`republish_valid`（S166D：subjects `["s166d.>"]`、republish `{"src":"s166d.>","dest":"out.>"}`；INFO src/dest）、`republish_headers_only`（S166E：同上 + `headers_only:true`；INFO true）、`republish_null`（S166F：INFO `republish` 省略）。
- **11 个错误**（全部 400/10025）：`transform_string`（S166G）、`transform_array`（S166H）→ `Go struct field StreamConfigRequest.subject_transform of type server.SubjectTransformConfig`；`transform_src_number`（S166I）、`transform_dest_number`（S166J）→ `StreamConfigRequest.subject_transform.src|dest of type string`；`transform_unknown_field`（S166K）→ `json: unknown field "bogus"`；`republish_string`（S166L）、`republish_array`（S166M）→ `Go struct field StreamConfigRequest.republish of type server.RePublish`；`republish_src_number`（S166N）、`republish_dest_number`（S166O）→ `StreamConfigRequest.republish.src|dest of type string`；`republish_headers_only_string`（S166P）→ `StreamConfigRequest.republish.headers_only of type bool`；`republish_unknown_field`（S166Q）→ `json: unknown field "bogus"`。
- **6 个 `STREAM.INFO` 投影**（S166A–S166F）验证 transform/republish 存在性/对象性、src/dest 值、headers_only 值与存在性。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.529.0 原生 Windows `main` run 52891366027、标签 `v0.529.0` run 52891375011 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S166 及全部 573 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、memory stream、raw `STREAM.CREATE`/`STREAM.INFO`、默认 strict。
- 未实现/未验证的语义：`subject_transform` 的 `IsValidSubject(Source)`、`ValidateMapping(Source, Destination)` 与 `NewSubjectTransform` 校验（本轮探测确认 `s166b.*`→`s166b.out.*` 被 **10156** `stream transform: invalid subject` 拒绝；其他非法映射、映射函数 token、通配符数量/位置错误未覆盖）；`republish` 的空 `src` 非 pedantic 置 ">"、`pedantic` 的 `republish source can not be empty`/隐式变换 pedantic、与 stream subjects 的 `SubjectsCollide` 循环检测、`NewSubjectTransform` 合法性；`republish`/`subject_transform` 的映射与转发实际消息行为。
- 未验证：transform/republish 对象缺失字段的 INFO 投影（实现已补空串但无探针）、非严格嵌套未知键、大小写混合字段名、`STREAM.UPDATE` 的 transform/republish 语义、其他嵌套结构（`mirror`/`sources`）、typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者。
- 未覆盖 S165/S164/S163/S162/S161/S160/S159/S158/S157/S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
