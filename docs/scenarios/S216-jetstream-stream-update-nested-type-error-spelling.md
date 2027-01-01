# S216 JetStream STREAM.UPDATE 嵌套类型错误的原始字段拼写

**范围**：v0.579.0。Go `encoding/json` 的 `UnmarshalTypeError.Field` 保留请求中的原始键拼写，并逐层拼接嵌套字段路径（数组元素带索引）。例如顶层 `placement` 下的 `Preferred` 错误文案为 `StreamConfigRequest.placement.Preferred`；`Tags` 元素为 `StreamConfigRequest.placement.Tags.0`；`subject_transform.Src`、`republish.Headers_Only`、`consumer_limits.Max_Ack_Pending` 同理。候选 S214 在解码阶段把已知嵌套键规范化为小写，但 validator 的错误文案仍固定使用规范小写路径，导致混合大小写嵌套类型错误与实际 Go 文案不一致。

- **上游依据**：
  - Go `encoding/json` `UnmarshalTypeError.Field` 使用匹配过程中的字段路径；顶层键与嵌套键的原始 JSON 拼写均保留于错误文本中，数组元素追加数字索引。
  - 参考实测（S216）：
    - `placement.Preferred=7` → `invalid JSON: json: cannot unmarshal number into Go struct field StreamConfigRequest.placement.Preferred of type string`。
    - `placement.Cluster=7` → `.placement.Cluster`；`placement.Tags="x"` → `.placement.Tags of type []string`；`placement.Tags=[1]` → `... into StreamConfigRequest.placement.Tags.0 of type string`（无 `Go struct field` 前缀，沿用 Go 元素错误原格式）。
    - `subject_transform.Src=7` → `.subject_transform.Src`；`Dest=7` → `.subject_transform.Dest`。
    - `republish.Headers_Only="yes"` → `.republish.Headers_Only of type bool`；`Src=7` → `.republish.Src`。
    - `consumer_limits.Max_Ack_Pending="x"` → `.consumer_limits.Max_Ack_Pending of type int`；`Inactive_Threshold="x"` → `.consumer_limits.Inactive_Threshold of type time.Duration`。
    - `metadata.Num=1` → `.metadata.Num of type string`（候选此前已因 metadata map 保留原键而匹配）。
  - 所有类型错误为 `400/10025`，在保存前返回，原 stream config/INFO 不变。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - 新增 `js_stream_config_field_path_display(raw_request, path)`：从原始有序请求按大小写不敏感匹配顶层键，再解析顶层原始 JSON、逐层按原始键拼写和数组索引遍历，返回形如 `placement.Preferred`、`placement.Tags.0`、`consumer_limits.Max_Ack_Pending` 的显示路径；路径不存在时回退规范路径。
  - 共享 validator 的 metadata、consumer_limits、placement、subject_transform、republish 的字段类型与容器类型错误文案，由固定 `StreamConfigRequest.<canonical>` 改为使用上述显示路径；metadata 内部键、tags 元素索引继续保留原始形式。
  - 顶层 name/pedantic/subjects/标量的显示名继续由 S213 的 `js_stream_config_field_display` 提供；语义处理仍使用 S214 规范化后的规范键，边界解析、默认化、校验逻辑不变。
  - S212–S215 的严格/非 strict 解码、大小写折叠、未知字段回退与 name 行为保持不变。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_nested_type_error_spelling_matches_reference_nats_server`（S216，1 normalized event），在 S216A memory stream 上 11 个 UPDATE 探针：
  - `u01_placement_preferred_number`：`placement.Preferred=7`。
  - `u02_placement_cluster_number`：`placement.Cluster=7`。
  - `u03_placement_tags_string`：`placement.Tags="x"`。
  - `u04_placement_tags_element`：`placement.Tags=[1]`。
  - `u05_transform_src_number`：`subject_transform.Src=7`。
  - `u06_transform_dest_number`：`subject_transform.Dest=7`。
  - `u07_republish_headers_string`：`republish.Headers_Only="yes"`。
  - `u08_republish_src_number`：`republish.Src=7`。
  - `u09_consumer_limits_max_ack_string`：`consumer_limits.Max_Ack_Pending="x"`。
  - `u10_consumer_limits_inactive_string`：`consumer_limits.Inactive_Threshold="x"`。
  - `u11_metadata_number`：`metadata.Num=1`。
  - 比较 UPDATE 响应 error 字段与最终 INFO；错误探针旧配置保持不变。
- **结果与敏感性**：修复前 10 个事件键差异：`u01`–`u10`；`u11_metadata_number` 与 `final_info` 原本匹配（metadata map 保留原键与候选已使用的原始内部键）。用 `HEAD`（v0.578.0）源码重跑重现同样 10 个差异；恢复后 S216 与 62 项 `stream_` 测试（含 S155–S170、S201–S215）通过。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证 placement/subject_transform/republish/consumer_limits/metadata 的嵌套类型错误路径拼写；mirror/sources 的嵌套类型错误路径、对象容器顶层类型错误（例如 `Placement` 为字符串）虽实现相同显示路径但未单独差分、仅大小写不同的重复键冲突顺序、非 strict 回退、转义/Unicode 键名、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway 未覆盖；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：STREAM.UPDATE 的嵌套类型错误现保留请求中的原始嵌套键拼写与数组索引，规范化只作用于语义处理；修复前 10 个差异，回退 v0.578.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE 嵌套键原始拼写 + 错误类型"] --> B["解码：语义使用规范小写键"]
    A --> C["原始有序请求保留用于错误显示路径"]
    B --> D{"类型校验失败？"}
    D -- "是" --> E["js_stream_config_field_path_display：逐层原始键 + 数组索引"]
    C --> E
    E --> F["400/10025 Go 原文案：StreamConfigRequest.placement.Preferred 等"]
    F --> G["旧 config/INFO 不变"]
    D -- "否" --> H["正常保存与响应"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["raw_request + canonical path"] --> B["按大小写不敏感匹配顶层键"]
    B --> C["取顶层原始 JSON 值"]
    C --> D["逐段遍历 object：保留原始键名"]
    D --> E["array 段：追加数字索引"]
    E --> F["拼接显示路径；缺失则回退规范路径"]
    F --> G["validator 错误文案使用显示路径"]
    G --> H["placement/subject_transform/republish/consumer_limits/metadata"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["原始 JSON：placement.Preferred=7、Tags=[1]、republish.Headers_Only=yes、consumer_limits.Max_Ack_Pending=x"] --> B["规范化 request（语义用小写键）"]
    A --> C["原始有序请求 JsOrderedJsonObject"]
    C --> D["路径映射：placement.Preferred / placement.Tags.0 / consumer_limits.Max_Ack_Pending"]
    B --> E["共享类型校验"]
    E -- "失败" --> F["10025 响应：原始键拼写字段路径"]
    D --> F
    F --> G["原 config/INFO 不变"]
    E -- "成功" --> H["保存规范 config"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant G as encoding/json
    C->>S: STREAM.UPDATE S216A placement.Preferred=7
    S->>G: 解码 Placement.Preferred
    G-->>S: 400/10025 StreamConfigRequest.placement.Preferred of type string
    C->>S: STREAM.UPDATE S216A placement.Tags=[1]
    G-->>S: 400/10025 StreamConfigRequest.placement.Tags.0 of type string
    C->>S: STREAM.UPDATE S216A subject_transform.Src=7
    G-->>S: 400/10025 subject_transform.Src of type string
    C->>S: STREAM.UPDATE S216A republish.Headers_Only="yes"
    G-->>S: 400/10025 republish.Headers_Only of type bool
    C->>S: STREAM.UPDATE S216A consumer_limits.Max_Ack_Pending="x"
    G-->>S: 400/10025 consumer_limits.Max_Ack_Pending of type int
    C->>S: STREAM.UPDATE S216A consumer_limits.Inactive_Threshold="x"
    G-->>S: 400/10025 consumer_limits.Inactive_Threshold of type time.Duration
    C->>S: STREAM.UPDATE S216A metadata.Num=1
    G-->>S: 400/10025 metadata.Num of type string
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.579.0
    participant D as 原始路径显示映射
    participant V as 共享类型校验
    C->>S: STREAM.UPDATE S216A placement.Preferred=7
    S->>V: 校验规范 placement.preferred
    V->>D: raw_request + path placement/preferred
    D-->>V: placement.Preferred
    V-->>S: 400/10025 .placement.Preferred string
    C->>S: STREAM.UPDATE S216A placement.Tags=[1]
    V->>D: placement/tags/0
    D-->>V: placement.Tags.0
    V-->>S: 400/10025 placement.Tags.0 string
    C->>S: STREAM.UPDATE S216A subject_transform.Src=7
    D-->>V: subject_transform.Src
    V-->>S: 400/10025 subject_transform.Src string
    C->>S: STREAM.UPDATE S216A republish.Headers_Only="yes"
    D-->>V: republish.Headers_Only
    V-->>S: 400/10025 republish.Headers_Only bool
    C->>S: STREAM.UPDATE S216A consumer_limits.Max_Ack_Pending="x"
    D-->>V: consumer_limits.Max_Ack_Pending
    V-->>S: 400/10025 consumer_limits.Max_Ack_Pending int
    C->>S: STREAM.UPDATE S216A consumer_limits.Inactive_Threshold="x"
    D-->>V: consumer_limits.Inactive_Threshold
    V-->>S: 400/10025 consumer_limits.Inactive_Threshold time.Duration
    C->>S: STREAM.UPDATE S216A metadata.Num=1
    D-->>V: metadata.Num
    V-->>S: 400/10025 metadata.Num string
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| Go `UnmarshalTypeError.Field` 保留顶层原始键拼写 | `js_stream_config_field_display`（S213） | 顶层 name/pedantic/subjects/标量错误原始拼写 |
| Go 嵌套结构体字段路径保留原始键拼写 | `js_stream_config_field_path_display` | placement/subject_transform/republish/consumer_limits/metadata 嵌套路径 |
| Go 数组元素错误路径追加索引 | 路径遍历数组分支 + tags 元素错误 | `placement.Tags.0` |
| 语义解码仍按 Go 大小写折叠 | S214 嵌套规范化 | 校验用规范小写键，错误显示用原始路径 |
| 类型错误在保存前返回 | UPDATE 错误返回路径 | 400/10025 且旧 config/INFO 不变 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.579.0。
- **覆盖**：S216A 的 11 个 UPDATE 探针（placement Preferred/Cluster/Tags/Tags 元素、subject_transform Src/Dest、republish Headers_Only/Src、consumer_limits Max_Ack_Pending/Inactive_Threshold、metadata.Num）与最终 INFO。
- **未覆盖**：见上方边界；特别不宣称 mirror/sources 嵌套类型错误路径、对象容器顶层类型错误的混合大小写、重复大小写键冲突顺序、非 strict 回退、typed async-nats/file/cluster 已完成。
- **托管CI核验**：v0.579.0 原生 Windows `main` run 53200882235、标签 `v0.579.0` run 53200889302 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：STREAM.UPDATE 嵌套类型错误现保留请求中的原始嵌套键拼写与数组索引，规范化只作用于语义处理；修复前 10 个差异，回退 v0.578.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
