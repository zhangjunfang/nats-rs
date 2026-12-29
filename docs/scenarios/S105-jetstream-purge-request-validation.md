# S105 JetStream `STREAM.PURGE` 请求严格校验与零值归一化

**范围**：v0.469.0。上游依据：`server/jetstream_api.go` 的
`jsStreamPurgeRequest`、`isJSONObjectOrArray`、`JSApiStreamPurgeRequest`
与 `stream.purgeLocked`：

- 仅当 payload 首个非空白字节为 `{` 或 `[` 时按 JSON 请求解析；
  空体、`not-json`、`null` 等被视为 `purgeRequest == nil`，执行全量 purge；
- JSON 对象使用 strict 请求解码：
  - 未知字段 → 400/10025/"invalid JSON: json: unknown field ..."；
  - 截断 `{` → 400/10025/"invalid JSON: unexpected EOF"；
  - 字段类型错误 → 10025 Go 字段文案；
- JSON 数组 unmarshal 到结构体 → 400/10025
  "invalid JSON: json: cannot unmarshal array into Go value of type
  server.JSApiStreamPurgeRequest"；
- `seq > 0 && keep > 0` → 400/10003/"bad request"；
- `seq`、`keep` 为 0 与未设置等价；`filter` 为空字符串与未设置等价；
- 配置检查顺序：请求解析与 `seq+keep` 冲突先于 stream 查找；随后
  stream not found、sealed、deny_purge；
- `purgeLocked` 对 `seq/keep/filter` 执行实际清理并返回 `purged`；
- `JSApiStreamPurgeResponse` 的 `Purged` 无 `omitempty`，因此错误响应同样带
  `"purged": 0`。

候选原先在 stream/sealed/deny 检查之后宽松解析请求，缺少 strict 未知字段、
类型、数组与 `seq+keep` 校验；且把 `{"seq":0}`/`{"keep":0}`/`{"filter":""}`
当作已设置的限制，导致错误地清理 0 条或走错 consumer purge 分支。S105 新增
`JsStreamPurgeRequest` 与 `js_parse_stream_purge_request(payload, strict)`：

- `js_is_json_object_or_array` 先检查首个非空白字节；
- 非 JSON/空体返回 `None`，保持上游全量 purge；
- JSON 对象 strict 未知字段与字段类型校验；数组给 10025；
- 把 `seq=0`、`keep=0`、空 `filter` 归一化为 `None`；
- `seq` 与 `keep` 同时非零返回 10003；
- 解析/冲突校验先于 stream 查找与 sealed/deny 检查；
- 新增 `js_stream_purge_error`，所有 PURGE 错误响应包含 `"purged": 0`。

| 上游 | nats-rs |
|---|---|
| `isJSONObjectOrArray` 按首个非空白字符判断 | `js_is_json_object_or_array` 同规则 |
| 空体/非 JSON → preq nil 全量 purge | 解析返回 `None` → 全量 purge |
| JSON 对象 strict 未知字段/类型/截断 | `JsOrderedJsonObject` + 字段 helper |
| JSON 数组 → 10025 顶层类型错误 | 数组返回 10025，文案对齐 |
| seq>0 且 keep>0 → 10003 | 归一化后同时为 Some → 10003 |
| 0 seq/0 keep/空 filter 等价未设置 | `None` 归一化 |
| 解析/冲突先于 stream 查找 | 同顺序 |
| 错误响应含 `"purged": 0` | `js_stream_purge_error` 统一生成 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["S105 发布 5 条 seq1..5"] --> B["seq+keep 冲突 → 10003"]
    B --> C["未知字段/类型错误/JSON 数组/截断 → 10025"]
    C --> D["错误后状态仍 5/1/5"]
    D --> E["seq:0 → 全量清理 5 条，状态 0/6/5"]
    E --> F["再发布 2 条；keep:0 → 全量清理，状态 0/8/7"]
    F --> G["再发布 5 条；filter 空串 → 全量清理，状态 0/13/12"]
    G --> H["再发布 5 条；非 JSON not-json → 全量清理，状态 0/18/17"]
    H --> I["再发布 5 条；typed purge sequence 20 → purged2，状态 3/20/22"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.PURGE 请求"] --> B{"首个非空白字节为 { 或 ["}
    B -- "否" --> C["purgeRequest = None → 全量 purge"]
    B -- "是" --> D{"JSON 语法可解析?"}
    D -- "否" --> E["strict EOF → unexpected EOF；否则 Go 语法 → 10025"]
    D -- "是" --> F{"strict 未知字段?"}
    F -- "是" --> G["10025 unknown field"]
    F -- "否" --> H["对象字段类型校验"]
    H --> I{"顶层是数组?"}
    I -- "是" --> J["10025 array into server.JSApiStreamPurgeRequest"]
    I -- "否" --> K["seq/keep 归一化；seq+keep 同非零?"]
    K -- "是" --> L["10003 bad request"]
    K -- "否" --> M["查找 stream"]
    M --> N{"sealed/deny_purge?"}
    N -- "是" --> O["10109/10110，错误响应含 purged:0"]
    N -- "否" --> P["purgeLocked 按 seq/keep/filter 清理"]
    P --> Q["success + purged 数量"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["API payload 字节"] --> B["isJSONObjectOrArray"]
    B -- "否" --> C["None"]
    B -- "是" --> D["JSON strict 解析"]
    D --> E["seq(0→None) / keep(0→None) / filter(空→None)"]
    E --> F{"seq 与 keep 同时非零"}
    F -- "是" --> G["10003"]
    F -- "否" --> H["JsStreamPurgeRequest"]
    C --> I["stream purge：全部消息"]
    H --> J["按 filter 匹配；seq 限定；保留最后 keep 条"]
    I --> K["JSApiStreamPurgeResponse purged"]
    J --> K
    K --> L["更新 first/last seq 与 consumer pending"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats Stream/Client
    participant H as jsStreamPurgeRequest
    participant U as s.unmarshalRequest
    participant S as stream
    C->>H: PURGE {"seq":3,"keep":2}
    H->>U: strict decode JSApiStreamPurgeRequest
    U-->>H: req{3,0,2}
    H-->>C: 400/10003 bad request, purged:0
    C->>H: PURGE {"seq":0}
    H->>U: 解析成功 req.Sequence=0
    H->>S: purgeLocked(PurgeEx seq=0)
    S-->>H: purged=5
    H-->>C: success, purged:5
    C->>H: PURGE not-json
    H->>H: isJSONObjectOrArray=false → nil request
    H->>S: purgeLocked(nil) 全量
    S-->>H: purged=5
    H-->>C: success, purged:5
    C->>H: PURGE [1,2]
    U-->>H: cannot unmarshal array ...
    H-->>C: 400/10025, purged:0
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats Stream/Client
    participant H as handle_js_api
    participant P as js_parse_stream_purge_request
    participant S as JsStream
    C->>H: PURGE {"seq":3,"keep":2}
    H->>P: parse(payload, strict)
    P-->>H: 10003 bad request
    H-->>C: type + error + purged:0
    C->>H: PURGE {"seq":0}
    H->>P: 解析并归一化 seq=None
    P-->>H: Ok(Some(all None))
    H->>S: full_purge 删除全部消息
    S-->>H: purged=5
    H-->>C: success + purged:5
    C->>H: PURGE not-json
    H->>P: isJSONObjectOrArray=false
    P-->>H: Ok(None)
    H->>S: full_purge
    S-->>H: purged=5
    H-->>C: success + purged:5
    C->>H: PURGE [1,2]
    P-->>H: 10025 array into server.JSApiStreamPurgeRequest
    H-->>C: error + purged:0
```

## 6. 官方差分与结果

- 新增 websocket 官方差分 `jetstream_purge_validation_matches_reference_nats_server`：
  - 发布 5 条 seq1..5；`{"seq":3,"keep":2}` → 10003；
    `{"seq":2,"extra":true}` → 10025 unknown field；
    seq/keep 字符串、filter number → 10025 Go 字段类型错误；
    `[1,2]` → 10025 array into `server.JSApiStreamPurgeRequest`；
    截断 `{` → 10025 `unexpected EOF`；错误后状态保持 `5/1/5`；
  - `{"seq":0}` → success/purged5，状态 `0/6/5`；
  - 再发布 2 条；`{"keep":0}` → success/purged2，状态 `0/8/7`；
  - 再发布 5 条；`{"filter":""}` → success/purged5，状态 `0/13/12`；
  - 再发布 5 条；非 JSON `not-json` → success/purged5，状态 `0/18/17`；
  - 再发布 5 条；typed `purge().sequence(20)` → success/purged2，状态 `3/20/22`；
  - 所有错误响应均包含 `type`、`error`、`purged:0`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s108-runtime`，无 WSL/Kiri；结果：Rust
  **509 passed / 0 failed**，lib **76**，WebSocket **71**，参考差分
  **347 passed / 0 failed，986 normalized events**（official async-nats
  **344** + raw/进程 3），105 场景 / 525 图。证据在
  `artifacts/verification/v0.469.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.469.0`
  （4,316,160 字节）。
- 托管 CI 原生 Windows `main` run 52471880397、标签 `v0.469.0` run
  52471890835 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅单账户 memory stream 的 STREAM.PURGE；未覆盖 file store、集群复制、
  跨账户、trace、atomic/batch、真实 file 索引与冷/热分区清理。
- 未覆盖 `strict=false` 官方差分、filter 通配符/无效 subject 的完整错误、
  seq 超过 last_seq 的 compact 边界（既有实现保留但本轮未新增差分）、
  consumer filter/pending 全字段、rate reservation、subject delete marker。
- 未覆盖 `purge` 的响应 `success` 在部分失败中的行为（当前单机 memory 全成功）；
  未覆盖错误响应中 `purged` 非零的部分失败路径。
- 其余 schedule、sourced/mirror、limits 与 P0/Connz/TLS/JWT/operator/多账户/
  慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，
  1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
