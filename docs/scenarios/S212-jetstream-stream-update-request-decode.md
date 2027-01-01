# S212 JetStream STREAM.UPDATE 请求严格解码与字段类型校验

**范围**：v0.575.0。上游 STREAM.UPDATE 与 CREATE 共用 `StreamConfigRequest` 解码：`json.Decoder.DisallowUnknownFields` 在 strict 模式下拒绝顶层与嵌套未知字段；Go 标量/枚举/容器/嵌套类型错误返回 `400/10025` 与原始文案；`name` 类型错误先于名称校验，合法但不匹配的 name 返回 `400/10056`；顶层 `null` 解码为零请求，随后 `checkStreamCfg` 以 `500/10052` 名称 required 错误拒绝。候选更新路径此前用通用 `serde_json::Value` 解码，未知字段被合并进 config，错误类型被接受或误报。

- **上游依据**：
  - `server/jetstream_api.go` `unmarshalRequest` 使用 `json.NewDecoder(...).DisallowUnknownFields()`；默认 strict 下解码错误直接返回 `NewJSInvalidJSONError(err)`（`400/10025`）。字段类型错误按 Go `encoding/json` 文案；语法错误附带 `at offset` 或 `unexpected EOF`。
  - 顶层非对象：array/string/number/bool → `invalid JSON: json: cannot unmarshal <kind> into Go value of type server.StreamConfigRequest`；`null` 解码为 struct 零值不报错，`checkStreamCfgLocked` 因 name 为空返回 `500/10052` `stream name is required and can not contain '.', '*', '>', '\', '/'`。
  - 名称：`name` 非 string → `400/10025` `invalid JSON: json: cannot unmarshal <kind> into Go struct field StreamConfigRequest.name of type string`；合法 name 与 subject 不一致 → `400/10056` `stream name in subject does not match request`；缺失/空/非法资产名 → `500/10052` required 文案；超过 255 → `500/10052` `stream name is too long, maximum allowed is 255`。
  - 标量/枚举/嵌套：`max_msgs:"1"` → int64；`max_consumers:1.5` → `number 1.5` int；`allow_msg_ttl:1` → bool；`subjects:"..."` → []string；`retention/storage:"bogus"` → `invalid JSON: can not unmarshal "bogus"`；`metadata.num:1` → map string；`consumer_limits:"x"` → `server.StreamConsumerLimits`；`placement.preferred:7` → string；`republish.headers_only:"yes"` → bool；`consumer_limits.bogus` 在 strict 下 → `json: unknown field "bogus"`。
  - JSON `null` 对标量是 no-op（零值）；`max_msgs:null` → 0 → checkStreamCfg 归一化 -1。`discard:"NEW"` 经 DiscardPolicy 解码归一化为 `new`；`persist_mode:"default"` 为默认并 omitempty。`pedantic` 顶层字段非 bool → `400/10025` `StreamConfigRequest.pedantic of type bool`。
  - 所有解码/校验错误在保存前返回，原 stream config 与 INFO 不变。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - 将 `js_decode_stream_config_request` 泛化为 `js_decode_stream_config_request_for_kind(kind, payload, strict)`；CREATE 包装函数保持 `stream_create_response` 行为，UPDATE 使用 `stream_update_response`，统一空体/null/非对象/语法错误与 offset 文案。
  - 新增共享顶层字段白名单 helper。strict 下用现有 `js_stream_create_unknown_field` 检查顶层与嵌套未知字段；非 strict 下过滤顶层未知键，避免把未知字段并入 config（嵌套 fallback 行为仍属边界）。
  - UPDATE 先校验 `name` 与 `pedantic` 类型；随后复用 `js_validate_stream_create_config_fields` 做标量、枚举、metadata、consumer_limits、placement、subject_transform、republish、mirror/sources 类型校验、null→零值、discard 小写归一化与 persist_mode default 移除。
  - 之后按上游顺序做 name 合法性、长度与 subject 匹配：非法/缺失 → 500/10052，过长 → 500/10052，合法但不同 → 400/10056；修正 UPDATE required 文案中多转义的反斜杠（`'\'`）。
  - 成功路径沿用 S201–S211 的合并、owner 检查与状态保持；错误路径不修改原 stream。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_request_decode_types_matches_reference_nats_server`（S212，1 normalized event），在 S212A memory stream 上 22 个 UPDATE 探针：
  - 未知：`u01_unknown_field`、`u02_nested_unknown`（placement.bogus）、`u16_consumer_limits_unknown` → 400/10025 unknown field。
  - 名称/顶层：`u03_name_number` → 10025 type；`u04_name_mismatch` → 400/10056；`u20_invalid_json` 缺右括号 → 10025 syntax/offset；`u21_top_array` → 10025 server.StreamConfigRequest；`u22_top_null` → 500/10052 name required（反斜杠文案）。
  - 类型：`u05_pedantic_string`、`u06_max_msgs_string`、`u07_max_consumers_float`、`u08_allow_msg_ttl_number`、`u09_subjects_string`、`u10_retention_bogus`、`u11_storage_bogus`、`u12_metadata_number`、`u13_consumer_limits_string`、`u14_placement_preferred_number`、`u15_republish_headers_only_string` → 400/10025 对应 Go 文案。
  - 合法归一化：`u17_max_msgs_null` → 成功且 max_msgs=-1；`u18_discard_upper` → 成功且 discard="new"；`u19_persist_default` → 成功且 persist_mode 省略；最终 INFO 投影与参考一致。
- **结果与敏感性**：修复前 23 个事件键差异：全部 22 个探针与 `final_info`（错误码/文案不同，或候选错误地成功并保存了错误配置）。用 `HEAD`（v0.574.0）源码重跑重现同样 23 个差异；修复后 S212 与 58 项 `stream_` 测试（含 S155–S170、S201–S211）通过。实现过程中还发现并修复了 UPDATE name-required 文案中反斜杠多转义的既有差异。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream 配置 API、默认 strict；实现非 strict 顶层未知键过滤但未做官方差分，嵌套未知键在非 strict fallback 下的忽略、重复键/大小写字段名、多错误首错顺序、JSON 转义/指数数字字面量、名称超 255 与新文案、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway 运行期未验证；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：STREAM.UPDATE 现与 CREATE 共用请求解码语义；严格未知字段、顶层类型、name 类型/匹配、标量/枚举/嵌套类型与 null/枚举归一化与上游一致；修复前 23 个差异，回退 v0.574.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE 请求字节"] --> B["StreamConfigRequest 严格解码"]
    B --> C{"未知字段/语法/顶层类型错误？"}
    C -- "是" --> E10025["400/10025 invalid JSON 原文案；旧配置不变"]
    C -- "否" --> D["标量/枚举/嵌套类型校验与归一化"]
    D --> F{"类型错误？"}
    F -- "是" --> E10025
    F -- "否" --> G["name 合法性与 subject 匹配"]
    G -- "非法/缺失" --> E500["500/10052 name required"]
    G -- "合法但不匹配" --> E10056["400/10056 stream name in subject does not match request"]
    G -- "匹配" --> H["owner/merge/特性校验并保存"]
    H --> I["stream_update_response 与 INFO"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["UPDATE 分支"] --> B["generic decoder(kind, strict)"]
    B --> C{"strict？"}
    C -- "是" --> D{"顶层/嵌套未知键？"}
    D -- "是" --> X1["10025 json: unknown field"]
    D -- "否" --> E["name 与 pedantic 类型检查"]
    C -- "否" --> F["过滤顶层未知键"]
    F --> E
    E --> G{"name/pedantic 类型错误？"}
    G -- "是" --> X1
    G -- "否" --> H["js_validate_stream_create_config_fields"]
    H --> I{"标量/枚举/嵌套类型错误？"}
    I -- "是" --> X1
    I -- "否" --> J["name 资产名/长度/subject 匹配"]
    J -- "非法" --> X2["500/10052 name required"]
    J -- "过长" --> X3["500/10052 name too long"]
    J -- "不匹配" --> X4["400/10056 name mismatch"]
    J -- "匹配" --> K["S201–S211 合并与语义校验"]
    K --> L["保存 config；错误不改旧配置"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["UPDATE 原始 JSON 字节"] --> B["decoder：类型/未知键/语法"]
    B -- "错误" --> E["10025/10056/10052 响应"]
    B -- "合法对象" --> C["规范化 request map：null→零值、discard 小写、persist 移除"]
    C --> D["name 与 subject 校验"]
    D -- "错误" --> E
    D -- "通过" --> F["合并旧 config 与 owner 检查"]
    F -- "错误" --> E
    F -- "通过" --> G["保存 StreamConfig；原 state 不变"]
    G --> H["UPDATE 响应 config"]
    H --> I["STREAM.INFO 投影"]
    E --> J["旧 config/INFO 保持不变"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant J as json.Decoder / checkStreamCfg
    C->>S: STREAM.UPDATE S212A unknown_field=7
    S->>J: DisallowUnknownFields 解码
    J-->>S: 400/10025 json: unknown field "unknown_field"
    C->>S: STREAM.UPDATE S212A name=7
    J-->>S: 400/10025 StreamConfigRequest.name of type string
    C->>S: STREAM.UPDATE S212A max_consumers=1.5
    J-->>S: 400/10025 number 1.5 int
    C->>S: STREAM.UPDATE S212A retention=bogus
    J-->>S: 400/10025 can not unmarshal "bogus"
    C->>S: STREAM.UPDATE S212A consumer_limits.bogus=1
    J-->>S: 400/10025 json: unknown field "bogus"
    C->>S: STREAM.UPDATE S212A max_msgs=null
    J->>J: 标量零值，checkStreamCfg 归一化 max_msgs=-1
    S-->>C: update_response max_msgs=-1
    C->>S: STREAM.UPDATE S212A discard=NEW
    J->>J: DiscardPolicy 归一化 new
    S-->>C: update_response discard=new
    C->>S: STREAM.UPDATE S212A 缺右括号
    J-->>S: 400/10025 invalid JSON offset/unexpected EOF
    C->>S: STREAM.UPDATE S212A payload=[]
    J-->>S: 400/10025 cannot unmarshal array into server.StreamConfigRequest
    C->>S: STREAM.UPDATE S212A payload=null
    J->>J: 零请求，name 为空
    S-->>C: 500/10052 stream name required
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.575.0
    participant D as js_decode_stream_config_request_for_kind
    participant V as 共享类型校验与 name 校验
    C->>S: STREAM.UPDATE S212A unknown_field=7
    S->>D: strict 解码
    D-->>S: 400/10025 json: unknown field "unknown_field"
    C->>S: STREAM.UPDATE S212A name=7
    S->>V: name 类型检查
    V-->>S: 400/10025 StreamConfigRequest.name of type string
    C->>S: STREAM.UPDATE S212A max_consumers=1.5
    S->>V: js_validate_stream_create_config_fields
    V-->>S: 400/10025 number 1.5 int
    C->>S: STREAM.UPDATE S212A retention=bogus
    V-->>S: 400/10025 can not unmarshal "bogus"
    C->>S: STREAM.UPDATE S212A consumer_limits.bogus=1
    S->>D: strict 未知字段扫描
    D-->>S: 400/10025 json: unknown field "bogus"
    C->>S: STREAM.UPDATE S212A max_msgs=null
    S->>V: 移除 null；后续默认 -1
    S-->>C: update_response max_msgs=-1
    C->>S: STREAM.UPDATE S212A discard=NEW
    S->>V: DiscardPolicy 小写归一化
    S-->>C: update_response discard=new
    C->>S: STREAM.UPDATE S212A 缺右括号
    S->>D: 语法错误映射
    D-->>S: 400/10025 invalid JSON unexpected EOF
    C->>S: STREAM.UPDATE S212A payload=[]
    D-->>S: 400/10025 array into server.StreamConfigRequest
    C->>S: STREAM.UPDATE S212A payload=null
    S->>V: 零请求；name 空
    V-->>S: 500/10052 stream name required（单反斜杠）
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `unmarshalRequest` DisallowUnknownFields | UPDATE 解码 + `js_stream_create_unknown_field` | strict 顶层/嵌套未知键 400/10025 |
| `json.Decoder.Decode(&StreamConfigRequest)` | `js_decode_stream_config_request_for_kind` | 语法/顶层类型/null/空体与 offset 文案 |
| Go scalar/enum/container decode | `js_validate_stream_create_config_fields` | 标量、枚举、metadata、limits、placement、transform/republish、mirror/sources 类型 |
| `checkStreamCfgLocked` name 校验 | UPDATE name 类型/资产名/255/匹配 | 10025 类型、500/10052 required/too long、400/10056 mismatch |
| `DiscardPolicy` 解码、`PersistMode` 默认 | 共享 validator | discard 小写、persist_mode default/空移除 |
| 解码/校验在保存前 | UPDATE 错误返回路径 | 错误响应且旧 config/INFO 不变 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.575.0。
- **覆盖**：S212A 的 22 个 UPDATE 探针（未知字段、name、pedantic、标量/枚举/嵌套类型、null、discard/persist 归一化、语法/顶层 non-object/null）与最终 INFO。
- **未覆盖**：见上方边界；尤其不宣称非 strict 嵌套未知键 fallback、重复键/大小写字段名、多错误首错顺序、typed async-nats 完整路径或 file/cluster 已完成。
- **托管CI核验**：v0.575.0 原生 Windows `main` run 53179779590、标签 `v0.575.0` run 53179786854 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：STREAM.UPDATE 现与 CREATE 共用请求解码语义；严格未知字段、顶层类型、name 类型/匹配、标量/枚举/嵌套类型与 null/枚举归一化与上游一致；修复前 23 个差异，回退 v0.574.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
