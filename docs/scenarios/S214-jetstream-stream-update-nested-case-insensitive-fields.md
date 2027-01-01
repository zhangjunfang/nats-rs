# S214 JetStream STREAM.UPDATE 嵌套对象字段名大小写不敏感

**范围**：v0.577.0。Go `encoding/json` 不仅对 `StreamConfigRequest` 顶层字段做 ASCII 大小写折叠匹配，也对嵌套结构体字段生效：`Placement` 的 `Cluster/Tags/Preferred`、`SubjectTransformConfig` 的 `Src/Dest`、`RePublish` 的 `Src/Dest/Headers_Only`、`StreamConsumerLimits` 的 `Inactive_Threshold/Max_Ack_Pending`，以及 `StreamSource` 的 `Name/Opt_Start_Seq/Opt_Start_Time/Filter_Subject/Subject_Transforms/External/Consumer` 及其子对象。候选 S213 只规范化顶层键，嵌套大小写键被忽略或保留错误拼写，导致配置与校验不符。

- **上游依据**：
  - `server/stream.go` 结构体 JSON 标签为小写（如 `Placement.Cluster json:"cluster"`、`SubjectTransformConfig.Source json:"src"`、`RePublish.HeadersOnly json:"headers_only"`、`StreamConsumerLimits.MaxAckPending json:"max_ack_pending"`、`StreamSource.FilterSubject json:"filter_subject"`）；Go `encoding/json` 对每个结构体层级按键名 ASCII 折叠匹配，输出时按标签的小写规范名序列化。
  - `StreamSource` 嵌套：`SubjectTransforms []*SubjectTransformConfig`（`src/dest`）、`External *ExternalStream`（`api/deliver`）、`Consumer *ConsumerConfig`（`name/deliver_subject`）；大小写混合键同样应被识别。
  - 语义：`Placement.Preferred` 非空 → `500/10052` `preferred server not permitted in placement`；`Placement.Tags` 的 `null` 元素解码为 `""`；`ConsumerLimits` 的零值字段 omitempty 省略；`SubjectTransform` 与 `RePublish` 经 `checkStreamCfgLocked` 校验/规范化后以规范小写键返回；错误在保存前返回，原 config/INFO 不变。
  - 候选此前 S212/S213 仅顶层字段大小写不敏感；嵌套对象键未规范化，`js_validate_stream_create_config_fields` 与 `js_validate_stream_object_fields` 只读小写键，导致混合大小写嵌套字段被忽略、默认值/空值插入错误，或被当作未知字段保留。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - 新增 `js_canonicalize_ascii_keys(map, allowed)`，按 `eq_ignore_ascii_case` 将结构体映射中的已知键改为 Go 规范名，未知键保留原文。
  - 新增 `js_canonicalize_stream_source`：规范化 `StreamSource` 顶层键，并递归规范化 `subject_transforms` 元素（`src/dest`）、`external`（`api/deliver`）、`consumer`（`name/deliver_subject`）。
  - 新增 `js_canonicalize_stream_config_nested`：规范化 `placement`（`cluster/tags/preferred`）、`subject_transform`（`src/dest`）、`republish`（`src/dest/headers_only`）、`consumer_limits`（`inactive_threshold/max_ack_pending`），以及 `mirror` 和 `sources` 的每个 source。
  - 共享 `StreamConfigRequest` 解码器在顶层已知键规范化后调用嵌套规范化，因此 CREATE 与 UPDATE 都获得 Go 大小写折叠语义；未知嵌套键仍保留原文供 strict 原始 payload 扫描报错，非 strict 过滤行为不变。
  - S212/S213 的小写键、类型错误原始拼写、name 长度/匹配与严格未知字段行为保持。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_nested_field_case_matches_reference_nats_server`（S214，1 normalized event），在 S214A memory stream 上 9 个 UPDATE 探针：
  - `u01_upper_placement_cluster`：`Placement.Cluster="C1"` → 成功，config `placement={"cluster":"C1"}`。
  - `u02_upper_placement_tags`：`Placement.Tags=["a","b"]` → 成功，config tags 数组规范键。
  - `u03_upper_placement_preferred`：`Placement.Preferred="P1"` → 500/10052 preferred server not permitted。
  - `u04_upper_subject_transform`：`Subject_Transform.Src="s214a.>"`、`.Dest="out.>"` → 成功，config 规范 `subject_transform`。
  - `u05_upper_republish`：`Republish.Src=">"`、`.Dest="out.>"` → 成功，config 规范 `republish`。
  - `u06_upper_republish_headers`：再带 `Headers_Only=true` → 成功且 headers_only 保留。
  - `u07_upper_consumer_limits`：`Consumer_Limits.Max_Ack_Pending=10`、`.Inactive_Threshold=5s` → 成功，config 规范 consumer_limits 两字段。
  - `u08_upper_placement_tags_null`：`Placement.Tags=[null]` → 成功，tags=[""]。
  - `u09_mixed_nested_all`：`Placement.{Cluster,Tags}` + `Subject_Transform.{Src,DesT}` + `Republish.{Src,Dest}` + `Consumer_Limits.{Max_Ack_Pending,Inactive_Threshold}` → 成功，全部规范输出。
  - 比较 UPDATE 响应与最终 INFO 的 config/state 投影；错误探针原配置不变。
- **结果与敏感性**：修复前 10 个事件键差异：`final_info` 及全部 `u01`–`u09`（9 个探针）。用 `HEAD`（v0.576.0）源码重跑重现同样 10 个差异；恢复后 S214 与 60 项 `stream_` 测试（含 S155–S170、S201–S213）通过。`s212_stream_view` 新增 `subject_transform` 投影，由 S212/S213/S214 差分共同验证。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证 placement/subject_transform/republish/consumer_limits 的嵌套键大小写（mirror/sources 规范化已实现但未单独差分）；未覆盖嵌套类型错误的原始字段拼写（如 `Placement.Preferred` 数字）、仅大小写不同的重复键冲突顺序、非 strict 嵌套未知字段 fallback、转义/Unicode 键名、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：STREAM.UPDATE（及共享 CREATE 解码）现按 Go `encoding/json` 大小写折叠匹配嵌套结构体键，规范输出与 preferred/tags/republish 校验与上游一致；修复前 10 个差异，回退 v0.576.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE 嵌套混合大小写请求"] --> B["Go JSON 每层结构体 ASCII case-fold 匹配"]
    B --> C["规范小写键：placement/subject_transform/republish/consumer_limits"]
    C --> D{"Preferred 非空？"}
    D -- "是" --> E1["500/10052 preferred server not permitted"]
    D -- "否" --> E["Tags null→空串；limits 零值省略"]
    E --> F["subject_transform/republish 语义与循环校验"]
    F -- "错误" --> E2["400/10155/10156/500/10052；旧配置不变"]
    F -- "通过" --> G["保存规范 config 并响应/INFO"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["共享解码器：顶层键规范化"] --> B["js_canonicalize_stream_config_nested"]
    B --> C["placement: cluster/tags/preferred"]
    B --> D["subject_transform: src/dest"]
    B --> E["republish: src/dest/headers_only"]
    B --> F["consumer_limits: inactive_threshold/max_ack_pending"]
    B --> G["mirror/sources: StreamSource + transforms/external/consumer"]
    C --> H["js_validate_stream_create_config_fields"]
    D --> H
    E --> H
    F --> H
    G --> H
    H --> I["S201–S213 合并与对象/名称校验"]
    I --> J{"Preferred 非空？"}
    J -- "是" --> X["500/10052 preferred 错误"]
    J -- "否" --> K["保存规范 config"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["原始嵌套键：Placement.Cluster/Tags、Subject_Transform.Src、Republish.Headers_Only、Consumer_Limits.Max_Ack_Pending"] --> B["原始有序请求 + Value 对象"]
    B --> C["顶层已知键规范化"]
    C --> D["嵌套已知键规范化；未知键保留原文"]
    D --> E["类型/语义校验与默认化"]
    E -- "错误" --> F["错误响应；旧 config/INFO 不变"]
    E -- "成功" --> G["规范 config（小写 JSON 标签）"]
    G --> H["UPDATE 响应 / STREAM.INFO"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant G as encoding/json 嵌套解码
    C->>S: STREAM.UPDATE S214A Placement.Cluster=C1
    S->>G: 嵌套字段大小写折叠
    G-->>S: placement.cluster=C1
    S-->>C: update_response placement.cluster C1
    C->>S: STREAM.UPDATE S214A Placement.Tags=[a,b]
    S-->>C: update_response placement.tags [a,b]
    C->>S: STREAM.UPDATE S214A Placement.Preferred=P1
    S-->>C: 500/10052 preferred server not permitted in placement
    C->>S: STREAM.UPDATE S214A Subject_Transform.Src=s214a.> Dest=out.>
    S-->>C: update_response subject_transform src/dest
    C->>S: STREAM.UPDATE S214A Republish.Src=> Dest=out.> Headers_Only=true
    S-->>C: update_response republish src/dest/headers_only
    C->>S: STREAM.UPDATE S214A Consumer_Limits.Max_Ack_Pending=10 Inactive_Threshold=5s
    S-->>C: update_response consumer_limits max_ack_pending/inactive_threshold
    C->>S: STREAM.UPDATE S214A Placement.Tags=[null]
    S-->>C: update_response placement.tags [""]
    C->>S: STREAM.UPDATE S214A 混合嵌套全部字段
    S-->>C: update_response 规范 placement/transform/republish/limits
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.577.0
    participant D as 共享解码器 + 嵌套规范化
    participant V as 共享类型/对象校验
    C->>S: STREAM.UPDATE S214A Placement.Cluster=C1
    S->>D: js_canonicalize_stream_config_nested
    D-->>S: placement.cluster=C1
    S-->>C: update_response placement.cluster C1
    C->>S: STREAM.UPDATE S214A Placement.Tags=[a,b]
    S->>D: canonical tags
    S-->>C: update_response placement.tags [a,b]
    C->>S: STREAM.UPDATE S214A Placement.Preferred=P1
    S->>V: js_validate_stream_object_fields
    V-->>S: 500/10052 preferred 错误
    C->>S: STREAM.UPDATE S214A Subject_Transform.Src=s214a.> Dest=out.>
    S->>D: canonical src/dest
    S-->>C: update_response subject_transform src/dest
    C->>S: STREAM.UPDATE S214A Republish.Src=> Dest=out.> Headers_Only=true
    S->>D: canonical src/dest/headers_only
    S-->>C: update_response republish src/dest/headers_only
    C->>S: STREAM.UPDATE S214A Consumer_Limits.Max_Ack_Pending=10 Inactive_Threshold=5s
    S->>D: canonical limits
    S-->>C: update_response consumer_limits 规范字段
    C->>S: STREAM.UPDATE S214A Placement.Tags=[null]
    S->>V: null 元素归一化空串
    S-->>C: update_response placement.tags [""]
    C->>S: STREAM.UPDATE S214A 混合嵌套全部字段
    S-->>C: update_response 规范全部嵌套 config
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| Go `encoding/json` 嵌套结构体大小写折叠 | `js_canonicalize_stream_config_nested` | placement/subject_transform/republish/consumer_limits 混合大小写键生效并规范输出 |
| `StreamSource` JSON 字段与子对象 | `js_canonicalize_stream_source` | name/filter_subject/opt_start_seq/subject_transforms/external/consumer 及子键规范化（实现，未单独差分） |
| `checkStreamCfgLocked` preferred 限制 | `js_validate_stream_object_fields` | `Placement.Preferred` 非空 → 500/10052 |
| `Placement.Tags []string` null 元素 | 共享 validator + 对象校验 | `Tags:[null]` → `[""]` |
| `RePublish.HeadersOnly` 与映射校验 | 共享 validator + `js_validate_stream_object_fields` | `Headers_Only=true` 保留；src/dest 规范映射 |
| `StreamConsumerLimits` omitempty | UPDATE 合并/默认化 | 规范 max_ack_pending/inactive_threshold 输出 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.577.0。
- **覆盖**：S214A 的 9 个 UPDATE 探针（placement cluster/tags/preferred、subject_transform src/dest、republish src/dest/headers_only、consumer_limits max_ack_pending/inactive_threshold、tags [null]、全部混合）与最终 INFO。
- **未覆盖**：见上方边界；特别不宣称嵌套类型错误字段原始拼写、重复大小写键冲突顺序、非 strict 嵌套未知字段 fallback、mirror/sources 运行期与 typed async-nats/file/cluster 已完成。
- **托管CI核验**：v0.577.0 原生 Windows `main` run 53190283898、标签 `v0.577.0` run 53190291602 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：STREAM.UPDATE 及共享 CREATE 解码现按 Go 大小写折叠匹配嵌套结构体键，规范输出与 preferred/tags/republish 校验与上游一致；修复前 10 个差异，回退 v0.576.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
