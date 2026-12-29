# S106 JetStream `STREAM.NAMES`/`STREAM.LIST` 请求校验与 subject 过滤

**范围**：v0.470.0。上游依据：`server/jetstream_api.go` 的
`jsStreamNamesRequest`、`jsStreamListRequest`、`JSApiStreamNamesRequest`、
`JSApiStreamListRequest`、`ApiPagedRequest` 与 `SubjectsCollide`：

- 仅当 payload 首个非空白字节为 `{` 或 `[` 时解析 JSON；空体、`not-json`、
  `null` 等使用默认 `offset=0`、无 filter；
- JSON 请求使用 strict 解码：
  - 未知字段 → 400/10025/"invalid JSON: json: unknown field ..."；
  - 截断 `{` → 400/10025/"invalid JSON: unexpected EOF"；
  - `offset` 必须为 Go int，`subject` 必须为 string；类型错误 10025；
  - JSON 数组 unmarshal 到请求结构体 → 10025
    "cannot unmarshal array into Go value of type
    server.JSApiStreamNamesRequest/JSApiStreamListRequest"；
- `offset` 负数按 0 处理；超过 stream 总数时夹到 total；
- 两个 API 均支持 `subject` filter；filter 非空时与每个 stream 的
  `Config.Subjects` 用 `SubjectsCollide` 判断重叠；
- 名称排序（Go 排序），名称 API 默认上限 1024、列表 API 默认上限 256；
- 名称 API 无匹配时 `streams` 为 null（nil slice），列表 API 为 `[]`；
- 错误响应保留 type、API error、total/offset/limit=0 与 `streams`
  （names 为 null、list 为 `[]`）。

候选原先：

- 仅对名称 API 接受 `subject`，列表 API 将其视为未知字段；
- 仅检查未知字段，未严格校验 JSON 语法、数组、offset/subject 类型；
- `offset` 用 `as_u64`，字符串/负值都被当作 0；
- 列表 API 未按 filter 过滤且未把 offset 夹到 total；
- 名称 filter 用 `subject_matches_filter(filter, pattern)`，不支持
  filter 侧 `>`/`*` 的 SubjectsCollide 语义。

S106 新增 `JsStreamPageRequest`、`js_parse_stream_page_request(payload,
strict, is_names)` 与 `js_stream_page_error`：

- 非 JSON/空体返回默认请求；
- strict 未知字段、EOF、字段类型与数组错误按 API 返回上游结构体文案；
- 两个 API 都用 `js_filters_overlap` 与 configured subjects 判断重叠；
- offset 负数归零，两个 API 均夹到 total；
- 错误响应分 names/list 生成正确的 `streams` 形状。

| 上游 | nats-rs |
|---|---|
| `isJSONObjectOrArray` 决定是否解析 | `js_is_json_object_or_array` 同规则 |
| 非 JSON/空体 → 默认分页 | 返回默认 `offset=0`、无 filter |
| strict 未知字段/EOF/类型/数组 10025 | 统一 parser + API 结构体名文案 |
| offset int、subject string | 字段类型 helper，负数归零 |
| NAMES 与 LIST 都支持 subject | 两者统一过滤 |
| SubjectsCollide(filter, configured subject) | `js_filters_overlap(filter, pattern)` |
| offset > total 夹到 total | 两者相同 |
| 名称 1024 / 列表 256；名称空为 null、列表空为 [] | 保持并固化响应 |
| 错误响应 total/offset/limit=0，streams null/[] | `js_stream_page_error` |

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 S106A s106.a.>、S106B s106.b.>、S106C other.>"] --> B["typed stream_names() → A/B/C"]
    B --> C["NAMES filter s106.a.x → 仅 A"]
    C --> D["NAMES filter s106.> → A/B"]
    D --> E["NAMES offset1 → B/C；offset10 → offset3、streams null"]
    E --> F["NAMES offset -1 与 not-json → A/B/C"]
    F --> G["LIST filter s106.a.x → 仅 A；filter s106.> → A/B"]
    G --> H["LIST offset10 → total3/offset3/names[]；not-json → A/B/C"]
    H --> I["unknown/offset 字符串/subject number/数组/截断 → 10025"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.NAMES / STREAM.LIST"] --> B{"首非空白为 { 或 ["}
    B -- "否" --> C["默认 offset=0，无 filter"]
    B -- "是" --> D{"JSON 语法可解析?"}
    D -- "否" --> E["strict EOF → unexpected EOF；否则 Go 语法 → 10025"]
    D -- "是" --> F{"strict 未知字段?"}
    F -- "是" --> G["10025 unknown field"]
    F -- "否" --> H["校验 offset int / subject string"]
    H --> I{"类型合法?"}
    I -- "否" --> J["10025 Go 字段类型/数组错误"]
    I -- "是" --> K["offset=max(offset,0)"]
    C --> L["排序所有 stream names"]
    K --> L
    L --> M{"filter 非空?"}
    M -- "是" --> N["按 SubjectsCollide 过滤"]
    M -- "否" --> O["保留全部"]
    N --> P["total；offset=min(offset,total)"]
    O --> P
    P --> Q["NAMES: 最多1024，空则 null"]
    P --> R["LIST: 最多256，空则 []"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["API payload"] --> B["isJSONObjectOrArray"]
    B --> C["strict decoder"]
    C --> D["offset:int / subject:string"]
    D --> E["offset max(0)"]
    E --> F["names[] 排序"]
    G["stream.subjects"] --> H["SubjectsCollide"]
    D --> H
    H --> I["过滤后的 names"]
    F --> I
    I --> J["total / clamped offset"]
    J --> K["NAMES streams 或 null"]
    J --> L["LIST StreamInfo[] 或 []"]
    C --> M["解析错误 → type/error/total0/offset0/limit0/streams"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats Client
    participant H as jsStreamNamesRequest/jsStreamListRequest
    participant U as s.unmarshalRequest
    participant A as account streams
    C->>H: NAMES {"subject":"s106.a.x","offset":0}
    H->>U: strict decode
    U-->>H: req{Offset:0, Subject:"s106.a.x"}
    H->>A: filteredStreams(Subject)
    A-->>H: S106A
    H-->>C: total1/offset0/limit1024/streams[S106A]
    C->>H: LIST {"offset":10}
    H->>U: 解析成功
    H->>A: 全部 streams
    A-->>H: A/B/C
    H-->>C: total3/offset3/limit256/streams[]
    C->>H: NAMES {"offset":"1"}
    U-->>H: cannot unmarshal string into JSApiStreamNamesRequest.offset
    H-->>C: 400/10025 + total0/offset0/limit0/streams null
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats Client
    participant H as handle_js_api
    participant P as js_parse_stream_page_request
    participant S as JsStream map
    C->>H: NAMES {"subject":"s106.a.x","offset":0}
    H->>P: parse(payload, strict, is_names=true)
    P-->>H: JsStreamPageRequest{offset:0, subject:"s106.a.x"}
    H->>S: names sorted + js_filters_overlap filter
    S-->>H: S106A
    H-->>C: total1/offset0/limit1024/streams[S106A]
    C->>H: LIST {"offset":10}
    H->>P: 解析成功
    H->>S: total3 → offset=min(10,3)=3
    H-->>C: summary total3/offset3/limit256/names[]
    C->>H: NAMES {"offset":"1"}
    P-->>H: 10025 JSApiStreamNamesRequest.offset int
    H-->>C: 400/10025 + streams null
```

## 6. 官方差分与结果

- 新增 websocket 官方差分 `stream_names_list_validation_matches_reference_nats_server`：
  - 创建 `S106A`（`s106.a.>`）、`S106B`（`s106.b.>`）、`S106C`（`other.>`）；
  - typed `jetstream.stream_names()` 收集并排序得到 `S106A/S106B/S106C`；
  - NAMES `{"subject":"s106.a.x"}` → 仅 A；`{"subject":"s106.>"}` → A/B；
    `offset=1` → B/C；`offset=10` → total3/offset3/streams null；offset -1
    与 `not-json` → 全部 A/B/C；
  - LIST `subject=s106.a.x` → A；`subject=s106.>` → A/B；offset10 →
    total3/offset3/names[]；`not-json` → A/B/C（仅比较 type/total/offset/
    limit/config.name，避免运行时 ts 差异）；
  - NAMES unknown field、offset string、JSON 数组、LIST subject number、
    offset float、截断 `{` → 10025 Go 文案，错误响应保留 total0/offset0/
    limit0 与 streams null/[]。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s109-runtime`，无 WSL/Kiri；结果：Rust
  **510 passed / 0 failed**，lib **76**，WebSocket **72**，参考差分
  **348 passed / 0 failed，987 normalized events**（official async-nats
  **345** + raw/进程 3），106 场景 / 530 图。证据在
  `artifacts/verification/v0.470.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.470.0`
  （4,319,744 字节）。
- 托管 CI 原生 Windows `main` run 52477958212、标签 `v0.470.0` run
  52477967638 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅单账户 memory Streams 的 NAMES/LIST；未覆盖 file store、集群复制、
  跨账户、trace、atomic/batch、真实集群 scatter/gather 与 offline/missing。
- 未覆盖 `strict=false` 官方差分、超过 1024/256 条的大分页、真实
  StreamInfo 全字段与运行时 ts 比较、stream 无 subjects 时的名称回退碰撞。
- 未覆盖 LIST 的 offline/missing 字段、`STREAM.INFO` 的 deleted_details/
  subjects_filter/分页（候选仍未实现，需后续独立场景）。
- 其余 schedule、sourced/mirror、limits 与 P0/Connz/TLS/JWT/operator/多账户/
  慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，
  1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
