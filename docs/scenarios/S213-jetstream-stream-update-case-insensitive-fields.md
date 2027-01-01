# S213 JetStream STREAM.UPDATE 字段名大小写不敏感与 name 长度边界

**范围**：v0.576.0。Go `encoding/json` 按 ASCII 大小写不敏感把 JSON 对象键匹配到 `StreamConfigRequest` 的字段/标签，因此 `Name`、`Subjects`、`Storage`、`Max_Msgs`、`Max_Consumers`、`Pedantic` 等大小写混合键是合法且应生效；类型错误的 `UnmarshalTypeError.Field` 又保留请求中的原始键拼写（`StreamConfigRequest.Name`、`.Pedantic`、`.Subjects`、`.Max_Msgs`）。候选只在未知字段白名单中大小写不敏感，实际读取/合并仍只认小写键，导致混合大小写字段被忽略、类型校验被绕过或误报 name required。

- **上游依据**：
  - `server/jetstream_api.go` 使用 `json.Decoder` 解码 `StreamConfigRequest`；Go `encoding/json` 的字段匹配优先精确名，随后 ASCII 大小写折叠匹配。`json:"name"`、`json:"subjects"`、`json:"max_msgs"`、`json:"pedantic"` 等均可由 `Name`/`Subjects`/`Max_Msgs`/`Pedantic` 命中。
  - 类型错误文案使用 Go 字段路径与请求键的原始拼写：`invalid JSON: json: cannot unmarshal number into Go struct field StreamConfigRequest.Name of type string`；`Pedantic:"yes"` → `...StreamConfigRequest.Pedantic of type bool`；`Subjects:"..."` → `...StreamConfigRequest.Subjects of type []string`；`Max_Msgs:"1"` → `...StreamConfigRequest.Max_Msgs of type int64`。
  - `checkStreamCfgLocked` 对 name 先验 `isValidAssetName`、再验长度 >255，之后 `streamName != cfg.Name` 返回 `400/10056`；因此 256 字符混合大小写 name → `500/10052` `stream name is too long, maximum allowed is 255`；255 字符合法但不匹配 → `400/10056`；含 `/` 的 name → `500/10052` required 文案（单反斜杠）。
  - strict 下未知字段错误保留原始 JSON 键名：`Unknown_Field` → `400/10025` `invalid JSON: json: unknown field "Unknown_Field"`；大小写混合的已知字段不属未知字段。
  - 资源、subject、storage 等有效字段在混合大小写下仍与全小写等价；错误时原 stream config/INFO 不变。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - 将顶层字段白名单改为 `js_stream_config_top_field(key) -> Option<&'static str>`，用 `eq_ignore_ascii_case` 返回 Go 规范字段名；共享请求解码器把已知顶层键规范化为规范名，未知键保留原样供 strict 检查/非 strict 过滤。
  - 增加 `js_stream_config_field_display(raw_request, canonical)`，从原始有序 JSON 请求查找等价键的原始拼写；name/pedantic 类型错误与共享 validator 的 subjects 元素/标量类型错误使用该显示名，保留 `Name`、`Pedantic`、`Subjects`、`Max_Msgs` 等原文案。
  - 仅规范化顶层请求键供语义使用；未知字段扫描仍读原始 payload，因此 `Unknown_Field` 错误保持原拼写；创建/更新共享此解码规范化。
  - S212 的小写解码、严格未知键、name 类型/长度/匹配与归一化行为保持。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_case_insensitive_fields_matches_reference_nats_server`（S213，1 normalized event），在 S213A memory stream 上 12 个 UPDATE 探针：
  - `u01_mixed_case_valid`：`Name`/`Subjects`/`Storage`/`Max_Msgs=5`/`Max_Consumers=3` → 成功，INFO config 应用 max_msgs=5、max_consumers=3。
  - `u02_mixed_case_unknown`：`Unknown_Field=1` → 400/10025 unknown field 原文。
  - `u03_upper_name_number`：`Name=7` → 10025 `.Name of type string`。
  - `u04_upper_pedantic_string`：`Pedantic="yes"` → 10025 `.Pedantic of type bool`。
  - `u05_upper_subjects_string`：`Subjects="..."` → 10025 `.Subjects of type []string`。
  - `u06_upper_retention_bogus`：`Retention="bogus"` → 10025 can not unmarshal。
  - `u07_upper_storage_bogus`：`Storage="bogus"` → 10025 can not unmarshal。
  - `u08_upper_max_msgs_string`：`Max_Msgs="1"` → 10025 `.Max_Msgs of type int64`。
  - `u09_name_256`：`Name` 256 字符 → 500/10052 `stream name is too long, maximum allowed is 255`。
  - `u10_name_255`：`Name` 255 字符 → 400/10056 `stream name in subject does not match request`。
  - `u11_name_separator`：`Name="bad/name"` → 500/10052 required 文案。
  - `u12_mixed_pedantic_valid`：`Name`/`Subjects`/`Storage` + `Pedantic=true` + `Max_Msgs=10` → 成功，INFO max_msgs=10。
  - 比较 UPDATE 响应与最终 INFO 的 config/state 投影；错误探针的旧配置保持不变。
- **结果与敏感性**：修复前 11 个事件键差异：`final_info`、`u01_mixed_case_valid`、`u03_upper_name_number`、`u04_upper_pedantic_string`、`u05_upper_subjects_string`、`u06_upper_retention_bogus`、`u07_upper_storage_bogus`、`u08_upper_max_msgs_string`、`u09_name_256`、`u10_name_255`、`u12_mixed_pedantic_valid`；`u02_mixed_case_unknown` 与 `u11_name_separator` 原本匹配。用 `HEAD`（v0.575.0）源码重跑重现同样 11 个差异；恢复后 S213 与 59 项 `stream_` 测试（含 S155–S170、S201–S212）通过。实现中通过候选/参考响应诊断确认 Go 类型错误保留原始键拼写。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证顶层键大小写不敏感，嵌套 placement/transform/republish/mirror/sources 键的大小写混合与错误字段拼写、同一 JSON 中仅大小写不同的重复键/冲突顺序、多错误首错顺序、非 strict 嵌套 fallback、转义/Unicode 键名、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway 未覆盖；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：STREAM.UPDATE 的已知顶层字段现按 Go `encoding/json` 大小写不敏感匹配，错误文案保留请求原始键拼写，name 255/256 与非法资产名顺序与上游一致；修复前 11 个差异，回退 v0.575.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE 混合大小写请求"] --> B["Go JSON 字段匹配：精确优先，随后 ASCII case-fold"]
    B --> C{"已知顶层字段？"}
    C -- "否 strict" --> E1["400/10025 unknown field，保留原始拼写"]
    C -- "是" --> D["按规范字段名处理语义"]
    D --> F{"类型错误？"}
    F -- "是" --> E2["400/10025 原文案，字段名保留请求原始拼写"]
    F -- "否" --> G["name 资产名/255/subject 校验"]
    G -- "256 字符" --> E3["500/10052 name too long"]
    G -- "255 字符不匹配" --> E4["400/10056 mismatch"]
    G -- "非法分隔符" --> E5["500/10052 name required"]
    G -- "匹配" --> H["保存 config 并响应/INFO"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["payload JSON"] --> B["serde_json 解码为对象"]
    B --> C["js_stream_config_top_field：ASCII case-fold 返回规范名"]
    C -- "命中" --> D["canonical map 使用规范名"]
    C -- "未命中" --> E["保留未知键原文"]
    E --> F{"strict？"}
    F -- "是" --> X1["10025 json: unknown field 原始拼写"]
    F -- "否" --> G["过滤顶层未知键"]
    D --> H["name/pedantic 类型检查；显示名来自 raw_request"]
    G --> H
    H --> I{"类型错误？"}
    I -- "是" --> X2["10025 StreamConfigRequest.<原始键> ..."]
    I -- "否" --> J["共享 scalar/subjects/枚举/嵌套校验"]
    J --> K["name 合法性/255/subject 匹配"]
    K --> L["S201–S212 合并与保存"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["原始 JSON 键（Name/Subjects/Max_Msgs/Pedantic/Unknown_Field）"] --> B["原始有序请求 JsOrderedJsonObject"]
    A --> C["Value 对象解码"]
    C --> D["已知键 → 规范键；未知键保持原文"]
    B --> E["显示名映射：canonical → 原始拼写"]
    D --> F["类型/语义校验与合并"]
    E -- "错误文案" --> G["10025 原始字段名"]
    F -- "错误" --> H["错误响应；原 config/INFO 不变"]
    F -- "成功" --> I["保存 StreamConfig"]
    I --> J["UPDATE 响应 / INFO"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant G as encoding/json
    C->>S: STREAM.UPDATE S213A Name Subjects Storage Max_Msgs=5 Max_Consumers=3
    S->>G: 字段名 ASCII case-fold 解码
    G-->>S: 规范 StreamConfigRequest
    S-->>C: update_response max_msgs=5 max_consumers=3
    C->>S: STREAM.UPDATE S213A Unknown_Field=1
    G-->>S: 400/10025 json: unknown field "Unknown_Field"
    C->>S: STREAM.UPDATE S213A Name=7
    G-->>S: 400/10025 StreamConfigRequest.Name of type string
    C->>S: STREAM.UPDATE S213A Pedantic="yes"
    G-->>S: 400/10025 StreamConfigRequest.Pedantic of type bool
    C->>S: STREAM.UPDATE S213A Subjects="s213a.>"
    G-->>S: 400/10025 StreamConfigRequest.Subjects of type []string
    C->>S: STREAM.UPDATE S213A Max_Msgs="1"
    G-->>S: 400/10025 StreamConfigRequest.Max_Msgs of type int64
    C->>S: STREAM.UPDATE S213A Name=256 字符
    S-->>C: 500/10052 stream name is too long, maximum allowed is 255
    C->>S: STREAM.UPDATE S213A Name=255 字符
    S-->>C: 400/10056 stream name in subject does not match request
    C->>S: STREAM.UPDATE S213A Name=bad/name
    S-->>C: 500/10052 stream name required
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.576.0
    participant D as js_decode_stream_config_request_for_kind
    participant V as 共享类型校验与名称校验
    C->>S: STREAM.UPDATE S213A Name Subjects Storage Max_Msgs=5 Max_Consumers=3
    S->>D: 解码并规范化已知顶层键
    D-->>S: name/subjects/storage/max_msgs/max_consumers
    S-->>C: update_response max_msgs=5 max_consumers=3
    C->>S: STREAM.UPDATE S213A Unknown_Field=1
    S->>D: strict 原始 payload 未知字段扫描
    D-->>S: 400/10025 json: unknown field "Unknown_Field"
    C->>S: STREAM.UPDATE S213A Name=7
    S->>V: name 类型检查，显示名来自原始请求
    V-->>S: 400/10025 StreamConfigRequest.Name of type string
    C->>S: STREAM.UPDATE S213A Pedantic="yes"
    V-->>S: 400/10025 StreamConfigRequest.Pedantic of type bool
    C->>S: STREAM.UPDATE S213A Subjects="s213a.>"
    V-->>S: 400/10025 StreamConfigRequest.Subjects of type []string
    C->>S: STREAM.UPDATE S213A Max_Msgs="1"
    V-->>S: 400/10025 StreamConfigRequest.Max_Msgs of type int64
    C->>S: STREAM.UPDATE S213A Name=256 字符
    S->>V: 规范 name 长度检查
    V-->>S: 500/10052 name too long
    C->>S: STREAM.UPDATE S213A Name=255 字符
    V-->>S: 400/10056 name mismatch
    C->>S: STREAM.UPDATE S213A Name=bad/name
    V-->>S: 500/10052 name required
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| Go `encoding/json` 字段大小写折叠匹配 | `js_stream_config_top_field` + 解码器规范化 | `Name`→`name`、`Subjects`→`subjects`、`Max_Msgs`→`max_msgs`、`Pedantic`→`pedantic` 等生效 |
| Go `UnmarshalTypeError.Field` 保留请求原始拼写 | `js_stream_config_field_display` 用于 name/pedantic/subjects/scalar 错误 | `StreamConfigRequest.Name/.Pedantic/.Subjects/.Max_Msgs` 原文案 |
| `DisallowUnknownFields` unknown field 使用 JSON 原键名 | strict 未知字段扫描读原始 payload | `Unknown_Field` 错误保留原始拼写 |
| `checkStreamCfgLocked` 资产名与 255 长度 | UPDATE name 规范化后校验 | 256 → 500/10052 too long；255 不匹配 → 400/10056；非法分隔符 → 500/10052 |
| 错误在保存前返回 | UPDATE 错误返回路径 | 旧 config/INFO 不变 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.576.0。
- **覆盖**：S213A 的 12 个 UPDATE 探针（混合大小写合法字段/未知字段、Name/Pedantic/Subjects/Max_Msgs 类型错误、Retention/Storage bogus、255/256 name、非法分隔符、混合大小写 Pedantic 合法）与最终 INFO。
- **未覆盖**：见上方边界；特别不宣称嵌套对象键的大小写混合、仅大小写不同的重复键冲突顺序、非 strict 嵌套 fallback、typed async-nats 完整路径或 file/cluster 已完成。
- **托管CI核验**：v0.576.0 原生 Windows `main` run 53185196568、标签 `v0.576.0` run 53185205432 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：STREAM.UPDATE 已知顶层字段现按 Go 大小写不敏感匹配，错误文案保留请求原始键拼写，name 255/256 与非法资产名顺序与上游一致；修复前 11 个差异，回退 v0.575.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
