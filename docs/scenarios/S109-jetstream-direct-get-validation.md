# S109 JetStream `DIRECT.GET` 请求校验、`no_hdr` 与状态优先级

**范围**：v0.472.0。上游依据：`server/stream.go` 的
`subscribeToDirect`、`processDirectGetRequest`、
`processDirectGetLastBySubjectRequest`、`getDirectRequest`，以及
`server/jetstream_api.go` 的 `JSApiMsgGetRequest`。

## 上游行为

- 只有 `AllowDirect` 的 stream 才注册 DIRECT 订阅：
  - stream 不存在、`allow_direct=false` 或请求没有 responder 时，由核心 NATS
    返回 `NATS/1.0 503 No Responders`；不会进入请求解析；
  - 没有 reply 的请求直接忽略。
- 无 subject 后缀：`$JS.API.DIRECT.GET.<stream>`。
  - `len(msg)==0` → `408 Empty Request`；
  - `json.Unmarshal` 失败或字段类型不匹配 → `408 Malformed Request`；
  - `Seq==0 && LastFor=="" && NextFor=="" && len(MultiLastFor)==0 &&
    StartTime==nil` → `408 Empty Request`；
  - 选择器/批量字段冲突 → `408 Bad Request`；
  - 普通 `json.Unmarshal` 忽略未知字段，不使用 strict decoder。
- 按 subject 后缀：`$JS.API.DIRECT.GET.<stream>.<subject>`。
  - 空体有效；非空体先 `json.Unmarshal`，失败 → `408 Malformed Request`；
  - 空 key → `408 Bad Request`；
  - 请求体中设置 `last_by_subj`、`next_by_subj`、`seq`、`batch`、
    `start_time`、`multi_last`、`up_to_seq` 或 `up_to_time` →
    `408 Bad Request`；
  - 通过后将 `LastFor` 强制设为 subject 后缀；`max_bytes` 与 `no_hdr` 允许；
  - `no_hdr=true` 时 `getDirectRequest` 以空 headers 发送，仅返回 payload，
    不附带 `Nats-Stream`/`Nats-Subject`/`Nats-Sequence`/`Nats-Time-Stamp`
    或原消息 headers。
- 上游 `getDirectRequest` 仍支持 batch、multi_last、start_time、up_to_seq、
  up_to_time 等扩展模式；S109 只实现单消息查找的上述校验、`no_hdr` 和状态优先级，
  其余模式仅接受其合法请求形状，不实现多消息/EOB/时间选择语义。

| 上游 | nats-rs |
|---|---|
| stream 不存在或 `allow_direct=false` → 核心 503 | 缺失 stream 由原 404 改为 503；禁用 stream 保持 503 |
| 无后缀空体/无选择器 → 408 Empty Request | `js_parse_direct_get_request` 同判定 |
| 坏 JSON/字段类型错误 → 408 Malformed Request | `js_parse_direct_get_payload` 使用既有 Go 类型语义辅助函数 |
| 选择器冲突 → 408 Bad Request | 与上游条件对应的冲突集合 |
| 后缀端点空体/{}/null 有效，携带禁用字段 → 408 Bad | 先解析，再根据 suffix 检查 |
| 未知字段被忽略 | `serde_json` 解析后仅提取已知字段，不启用 strict |
| `no_hdr` 仅 payload | 不发送任何 header，仅 payload |
| `Seq==0` 表示未设置 | 修复 `js_find_message`：忽略显式 seq 0 与空 next_by_subj |

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 S109 allow_direct=true 与 S109ND allow_direct=false"] --> B["发布 s109.a、s109.b、s109.a、s109.h；S109ND 发布 s109nd.a"]
    B --> C["无后缀：空体/{}/seq0/仅 batch/仅 max_bytes/null → 408 Empty Request"]
    C --> D["无后缀：空白/截断/类型错误 → 408 Malformed Request"]
    D --> E["无后缀：seq+last、last+next、last+batch、seq+start、multi 冲突、up_to 冲突 → 408 Bad Request"]
    E --> F["无后缀：seq/unknown/next/last/no_hdr → 成功消息或纯 payload"]
    F --> G["后缀：空体/{}/null/max_bytes/unknown/no_hdr → 成功；携带 seq/batch 等 → 408 Bad Request"]
    G --> H["缺失 S109MISSING、坏 JSON 缺失请求、S109ND → no responders"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["解析 $JS.API.DIRECT.GET.<stream>[.<subject>]"] --> B{"stream 存在?"}
    B -- "否" --> C["503 No Responders"]
    B -- "是" --> D{"allow_direct=true?"}
    D -- "否" --> C
    D -- "是" --> E{"有 subject 后缀?"}
    E -- "是" --> F{"请求体为空?"}
    F -- "是" --> G["空请求对象"]
    F -- "否" --> H["JSON 解析与字段类型检查"]
    H -- "失败" --> I["408 Malformed Request"]
    H -- "成功" --> G
    G --> J{"禁止字段非零/非空或 key 为空?"}
    J -- "是" --> K["408 Bad Request"]
    J -- "否" --> L["LastFor=subject 后缀"]
    E -- "否" --> M{"请求体为空?"}
    M -- "是" --> N["408 Empty Request"]
    M -- "否" --> H2["JSON 解析与字段类型检查"]
    H2 -- "失败" --> I
    H2 -- "成功" --> O{"无选择器?"}
    O -- "是" --> N
    O -- "否" --> P{"冲突条件成立?"}
    P -- "是" --> K
    P -- "否" --> Q["按 seq/next/last 查找"]
    L --> Q
    Q --> R{"找到消息?"}
    R -- "否" --> S["404 Message Not Found"]
    R -- "是" --> T{"no_hdr=true?"}
    T -- "是" --> U["仅 payload"]
    T -- "否" --> V["原 headers + Nats-Stream/Subject/Sequence/Time-Stamp + payload"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["官方 async-nats Client.request payload"] --> B["Bytes 请求体"]
    B --> C{"payload 空?"}
    C -- "是" --> D["JsDirectGetRequest::default()"]
    C -- "否" --> E["serde_json::Value + js_msg_get_* 类型校验"]
    E -- "解析失败" --> F["408 Malformed Request"]
    E -- "成功" --> G["seq/last_by_subj/next_by_subj/batch/start_time/multi_last/up_to_seq/up_to_time/no_hdr"]
    D --> G
    G --> H["suffix 或选择器/冲突校验"]
    H -- "失败" --> I["408 Empty/Bad Request"]
    H -- "成功" --> J["lookup {seq,last_by_subj,next_by_subj}"]
    J --> K["js_find_message"]
    K --> L{"消息"}
    L -- "无" --> M["404 Message Not Found"]
    L -- "有" --> N["no_hdr ? 无 headers : 复制原 headers + Nats-* metadata"]
    N --> O["publish_internal_reply"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant S as stream direct handler
    C->>N: REQUEST $JS.API.DIRECT.GET.S109 或 .S109.<subject>
    N->>S: 路由到 allow_direct stream 订阅
    alt stream 不存在或 allow_direct=false
        N-->>C: 503 No Responders
    else allow_direct=true
        S->>S: msgParts；required api level；len(msg)/json.Unmarshal
        alt 空体/无选择器
            S-->>C: NATS/1.0 408 Empty Request
        else 坏 JSON/类型错误
            S-->>C: NATS/1.0 408 Malformed Request
        else 冲突或后缀禁用字段
            S-->>C: NATS/1.0 408 Bad Request
        else 合法请求
            S->>S: getDirectRequest；单消息按 seq/next/last 查找
            alt 找到
                S-->>C: HMSG 原 headers + Nats-*（no_hdr 时无 headers）+ payload
            else 未找到
                S-->>C: NATS/1.0 404 Message Not Found
            end
        end
    end
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant P as publish_client_message
    participant H as handle_js_api DIRECT.GET
    participant Q as js_parse_direct_get_request
    participant F as js_find_message
    participant R as publish_internal_reply
    C->>P: REQUEST $JS.API.DIRECT.GET.S109[.<subject>]
    P->>H: subject、payload、reply
    alt 缺失 stream 或 allow_direct=false
        H->>R: 503 No Responders
    else allow_direct=true
        H->>Q: payload、subject_suffix
        Q-->>H: JsDirectGetRequest 或 408 Empty/Malformed/Bad
        alt 校验失败
            H->>R: 对应 408 headers
        else 校验成功
            H->>F: lookup
            F-->>H: Option<JsMessage>
            alt 找到
                H->>R: no_hdr 时无 headers；否则原 headers + Nats-* + payload
            else 未找到
                H->>R: 404 Message Not Found
            end
        end
    end
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`direct_get_request_validation_matches_reference_nats_server`，使用官方
`async-nats 0.53.0` 的 `Client::request` 与 `HeaderMap`，在官方
`nats-server v2.15.4` Windows exe 和候选上运行同一 S109 场景：

- 创建 memory stream `S109`（`allow_direct=true`，subject `s109.>`）与
  `S109ND`（`allow_direct=false`）；
- 发布 `s109.a=one`、`s109.b=two`、`s109.a=three`、`s109.h` 带
  `X-S109: keep` 的消息以及 `s109nd.a=disabled`；
- 共 54 个请求：
  - 无后缀空体、`{}`、`seq:0`、仅 `batch`、仅 `max_bytes`、`null`、空字符串
    → `408 Empty Request`；
  - 无后缀空白/截断、`seq` 类型/负数/小数、数组、字符串、数字、
    `max_bytes`/`batch`/`no_hdr` 类型错误、非法时间 → `408 Malformed Request`；
  - 无后缀 `last+next`、`seq+last`、`seq+start_time`、`last+batch`、
    `last+multi_last`、`next+multi_last`、`seq+up_to_seq+up_to_time`
    → `408 Bad Request`；
  - 无后缀 `seq`、未知字段、`next`、`last`、`no_hdr` → 按单消息模式成功；
  - 后缀空体、`{}`、`null`、`max_bytes`、未知字段、`no_hdr` → 成功；
  - 后缀截断/类型错误 → `408 Malformed Request`；
  - 后缀 `seq`、`last_by_subj`、`next_by_subj`、`batch`、`start_time`、
    `multi_last`、`up_to_seq`、`up_to_time` → `408 Bad Request`；
  - 带原 header 的消息正常返回 `X-S109: keep`；`no_hdr=true` 时
    `has_headers=false` 且全部 `Nats-*`/`X-S109` 缺失；
  - 缺失 stream `S109MISSING`（含坏 JSON）与禁用 stream `S109ND`
    → `RequestErrorKind::NoResponders`（`no responders`），证明状态优先级先于解析。
- 归一化消息仅保留 status、description、payload、has_headers、Nats-Stream、
  Nats-Subject、Nats-Sequence、X-S109，排除运行时 `Nats-Time-Stamp`；
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52496035141、标签 `v0.472.0` run 52496044727 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅单账户 memory stream、单消息 DIRECT.GET；未实现 batch（含 `batch:1`
  的 multi/EOB 语义）、`multi_last`、`start_time`、`up_to_seq`、`up_to_time`
  的多消息结果、`max_bytes` 批量截断；这些合法请求可能被接受但仅返回一条消息或
  404，不能视为完整 DIRECT.GET 语义。
- 未覆盖 file store、集群/leaf/gateway 的直读、镜像、subject delete markers、
  `Nats-Required-Api-Level` 412、消息 TTL/计数器与 DIRECT.GET 的交互、超大 payload、
  无效 UTF-8、深层嵌套、无 reply 请求、并发写入/删除竞态。
- 没有覆盖上游 `no_hdr` 对批量/多消息 EOB headers 的影响；未覆盖 `Nats-Num-Pending`、
  `Nats-Last-Sequence`、`Nats-UpTo-Sequence`、204 EOB。
- 其余 STREAM.INFO deleted_details/subjects_filter/分页、schedule、sourced/mirror、
  limits 与 P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；
  **不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B
  后置门禁不启动。
