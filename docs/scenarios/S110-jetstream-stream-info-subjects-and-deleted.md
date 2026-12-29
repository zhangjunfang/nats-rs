# S110 JetStream `STREAM.INFO` subjects_filter 分页与 deleted_details

**范围**：v0.473.0。上游依据：`server/jetstream_api.go` 的
`jsStreamInfoRequest`、`JSApiStreamInfoRequest`、`JSMaxSubjectDetails`、
`isJSONObjectOrArray`、`s.unmarshalRequest`，以及 `server/memstore.go` 的
`SubjectsTotals`/`State` 与 `server/stream.go` 的 `stateWithDetail`。

## 上游行为

- 仅在 `isJSONObjectOrArray(msg)` 为真时解析请求；空体、纯文本、`null`、
  字符串和数字不是对象/数组，按默认 `STREAM.INFO` 成功响应处理。
- 解析先于 stream lookup；strict 模式下未知字段/类型错误/数组/截断返回
  400/10025 与 `stream_info_response` 类型，解析错误不会掩盖为 404。
- `JSApiStreamInfoRequest` 字段：
  - `offset`：int，负数在应用分页前归零；
  - `deleted_details`：bool；
  - `subjects_filter`：string，空字符串视为未设置。
- `deleted_details=true` 时 `stateWithDetail(true)` 使用 store 的 State()：
  在 `first_seq..=last_seq` 中填入缺失序列到 `state.deleted`，并保留
  `num_deleted`；默认快速状态不含 `deleted`。
- `subjects_filter` 非空时：
  - 对当前消息按实际 subject 聚合计数，过滤支持 NATS 通配符（`*`/`>`）；
  - 返回 `total`=匹配 subject 数，`offset`=请求 offset（仅负数归零，
    超出 total 时不回写为 total），`limit`=100000；
  - 若 offset=0 且 total≤100000，直接返回完整 subjects map；
  - 否则按 subject 字典序切片 offset..offset+100000，输出该页 map；
  - 超过 total 时为空页，`state.subjects` 省略，total/offset/limit 仍为
    3/10/100000；
  - 过滤无匹配时不设置分页字段，保持 total/offset/limit=0 且无 subjects；
  - `subjects_filter=""` 或未设置时不计算分页字段。
- 以上行为仅针对当前内存 stream；不改变普通无请求体 `STREAM.INFO` 的
  默认形状。

| 上游 | nats-rs |
|---|---|
| 非 JSON/空体默认 info | `js_is_json_object_or_array` false → `JsStreamInfoRequest::default()` |
| strict 解析与 10025 | `js_parse_stream_info_request(payload, strict)`，字段 `offset`/`deleted_details`/`subjects_filter` |
| parse-before-lookup | STREAM.INFO 分支先解析，再 `state.js_streams.get(name)` |
| `deleted_details` 内部删除序列 | `js_stream_info_with_request` 扫描 first..last 缺失序列，设置 `state.deleted` |
| `subjects_filter` 计数 | 当前消息按 subject 聚合，`subject_matches_filter` 过滤 |
| 100000 分页/负 offset/无匹配 | total/offset/limit 规则与 BTreeMap 字典序切片 |
| typed `info_with_subjects` | 官方 async-nats 通过 `state.subjects` 计数并验证分页终止 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 S110 memory stream，发布 5 条 s110.a/b/a/a/c 消息"] --> B["STREAM.MSG.DELETE seq2 → messages4/first1/last5/num_deleted1"]
    B --> C["typed info_with_subjects(s110.>) → a2/b1/c1"]
    C --> D["原始 STREAM.INFO：空体/{}/非 JSON/仅 offset → 默认 total0 offset0 limit0"]
    D --> E["subjects_filter s110.a/s110.>/s110.* → total1/3/3 与计数"]
    E --> F["offset 1/2/10/-1 → 对应页、超出保留 offset10、负值归零"]
    F --> G["deleted_details true/与 filter 组合 → deleted [2]"]
    G --> H["strict 错误与缺失 stream 坏 JSON → 10025 优先于 404"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.INFO.<stream> payload"] --> B{"JSON 首字符为 { 或 [ ?"}
    B -- "否" --> C["默认请求 offset0/deleted_details false/filter none"]
    B -- "是" --> D{"JSON 解析成功?"}
    D -- "否" --> E["400/10025 invalid JSON"]
    D -- "是" --> F{"strict 未知字段?"}
    F -- "是" --> E
    F -- "否" --> G{"数组?"}
    G -- "是" --> H["400/10025 cannot unmarshal array into server.JSApiStreamInfoRequest"]
    G -- "否" --> I["校验 offset int/deleted_details bool/subjects_filter string"]
    I -- "失败" --> J["400/10025 字段类型错误"]
    I -- "成功" --> C
    C --> K{"stream 存在?"}
    K -- "否" --> L["404/10059 stream not found"]
    K -- "是" --> M["生成默认 StreamInfo"]
    M --> N{"deleted_details?"}
    N -- "是" --> O["缺失序列写入 state.deleted"]
    N -- "否" --> P{"filter 非空?"}
    O --> P
    P -- "否" --> Q["返回默认 total0/offset0/limit0"]
    P -- "是" --> R["按 subject 计数并过滤"]
    R --> S{"匹配 subject 数 > 0?"}
    S -- "否" --> Q
    S -- "是" --> T["设置 total/offset=max(offset,0)/limit=100000"]
    T --> U{"offset0 且 total<=100000?"}
    U -- "是" --> V["返回全部 subjects map"]
    U -- "否" --> W["排序后切 offset..offset+100000；空页省略 subjects"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["官方 async-nats Client.request 或 typed info_with_subjects"] --> B["JSON 请求：offset/deleted_details/subjects_filter"]
    B --> C["JsStreamInfoRequest"]
    C --> D["js_stream_info 默认 config/state/created/ts"]
    C --> E["deleted_details：first..last 缺失序列"]
    C --> F["subjects_filter：messages → BTreeMap<subject,count>"]
    E --> D
    F --> G["counts.total/offset/limit + 字典序页"]
    D --> H["state.deleted / state.subjects / total / offset / limit"]
    G --> H
    H --> I["publish_internal_reply JSON"]
    I --> J["官方 typed InfoWithSubjects 消耗页并终止"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant A as jsStreamInfoRequest
    participant S as memory stream/store
    C->>N: REQUEST $JS.API.STREAM.INFO.S110 + payload
    N->>A: stream info API handler
    A->>A: isJSONObjectOrArray → unmarshalRequest(strict)
    alt 解析/字段错误
        A-->>C: 400/10025 stream_info_response
    else 合法请求
        A->>S: lookupStream + stateWithDetail(deleted_details)
        alt deleted_details=true
            S-->>A: state.deleted = 缺失序列
        else 默认
            S-->>A: 快速 state，无 deleted
        end
        alt subjects_filter 非空
            A->>S: SubjectsTotals(filter)
            S-->>A: map<subject,count>
            A->>A: total/offset=max(offset,0)/limit=100000
            alt 需要分页
                A->>A: 字典序切片 offset..offset+100000
            else 完整页
                A->>A: 使用完整 map
            end
        end
        A-->>C: StreamInfo JSON（state.subjects/deleted + 分页）
    end
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant H as handle_js_api STREAM.INFO
    participant Q as js_parse_stream_info_request
    participant I as js_stream_info_with_request
    participant S as JsStream
    C->>H: REQUEST STREAM.INFO.S110 + payload
    H->>Q: payload、shared.config.jetstream_strict
    Q-->>H: JsStreamInfoRequest 或 10025
    alt 解析失败
        H-->>C: js_stream_info_error(400,10025)
    else 成功
        H->>S: js_streams.get("S110")
        alt 缺失
            H-->>C: 404/10059 total0/offset0/limit0
        else 存在
            H->>I: shared、stream、request
            I->>I: js_stream_info(shared,stream,true)
            opt deleted_details
                I->>S: 扫描 first..last 缺失序列
                I->>I: state.deleted
            end
            opt subjects_filter 非空
                I->>S: messages 按 subject 计数并用 subject_matches_filter
                I->>I: total/offset/limit 与分页 map
            end
            I-->>H: StreamInfo JSON
            H-->>C: payload JSON
        end
    end
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`stream_info_subject_filter_deleted_details_matches_reference_nats_server`，
使用官方 `async-nats 0.53.0` 的 `Client::request` 与 typed
`info_with_subjects`：

- 创建 `S110` memory stream（subject `s110.>`），发布
  `s110.a=a-one`、`s110.a=a-two`、`s110.b=b-one`、`s110.a=a-three`、
  `s110.c=c-one`（v0.483.1 起每条等待官方 JetStream publish ack），并删除
  seq2；
- typed `info_with_subjects("s110.>")` 消耗全部分页，得到
  `{"s110.a":2,"s110.b":1,"s110.c":1}`；
- 34 个原始 `STREAM.INFO` 请求覆盖：
  - 默认空体/`{}`/非 JSON/仅 offset → total0 offset0 limit0 且无
    `subjects`/`deleted`；
  - `filter_a`/`filter_all`/`filter_star`/`filter_none`/wildcard no match；
  - offset 1/2/10/-1 的分页、字段夹取与空页；
  - 空字符串/null filter、仅 offset；
  - `deleted_details=true/false`、与 filter/offset 组合、mixed-case 字段；
  - unknown 字段、offset string/fraction/overflow、deleted_details string、
    subjects_filter number、JSON 数组、截断；
  - 缺失 stream 的坏 JSON、unknown 字段、类型错误（10025 先于 404）
    与 `{}`（404/10059）。
- 归一化仅比较 type、total/offset/limit、error、state.messages/first_seq/
  last_seq/num_subjects/num_deleted/subjects/deleted，不比较 config/created/ts
  等运行时字段；
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52501869697、标签 `v0.473.0` run 52501880828 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅单账户 memory stream；未覆盖 file store、集群/复制/leader/offline、
  镜像/source、跨账户、subject delete markers、真实 file 索引与持久化恢复。
- `deleted_details` 由当前 messages 在 `first_seq..=last_seq` 的缺失序列推导；
  未覆盖 file store 的墓碑/索引格式、损坏恢复、TTL/删除/清理并发竞态与
  subject delete marker 语义。
- `subjects_filter` 只统计当前内存消息；未覆盖读取性能、超大流、超过
  100000 subjects 的多页（代码实现上限但本轮只验证 3 个 subject）、并发发布/
  删除竞态、file store 的 SubjectsTotals 实现。
- 未覆盖 `strict=false` 官方差分、未知字段非 strict 行为、API level 412、
  缺失 stream 的集群/offline 错误、完整 StreamInfo 的 mirror/sources/alternates
  等字段。
- 其余 STREAM.INFO 之外的 limits、schedule、sourced/mirror、P0/Connz/TLS/JWT/
  operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；
  **不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、
  性能 A/B 后置门禁不启动。
