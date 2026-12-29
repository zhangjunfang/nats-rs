# S116 JetStream `$JS.<domain>.API` 路由与 StreamInfo domain 投影

**范围**：v0.479.0。上游依据：`server/jetstream.go` 的
JetStream domain 配置、`server/jetstream_api.go` 的 stream create/update/info/list
响应，以及 `server/stream.go` 的 `StreamInfo.Domain`。

## 上游行为

- 配置 `jetstream.domain` 时，客户端可使用域名 API 前缀：
  `$JS.<domain>.API.<endpoint>`；同时默认 `$JS.API.<endpoint>` 仍由服务器处理。
- StreamInfo 响应：
  - `STREAM.INFO` 的 `StreamInfo` 设置 `Domain = opts.JetStreamDomain`，
    配置非空时 JSON 包含 `"domain":"<domain>"`（omitempty）；
  - `STREAM.UPDATE` 的响应包含 Domain；
  - `STREAM.LIST` 的 stream 条目基于带 Domain 的 StreamInfo；
  - `STREAM.CREATE` 的响应构造时未设置 Domain，因此即使配置 domain，
    create response 也不包含 `domain` 字段（上游专用结构）。
- 域 API 支持所有 JetStream API 路由（STREAM/CONSUMER/DIRECT.GET 等）；
  本轮验证 STREAM CREATE/INFO/UPDATE/LIST 和 typed 创建。
- 域与账户/导入导出、mirror/source 的 alternates、跨域客户端行为以及
  域限定的ACK subject等更大子系统不在本轮范围。

| 上游 | nats-rs |
|---|---|
| `$JS.<domain>.API.*` 路由 | `publish_client_message` 将域前缀规范化为 `$JS.API.*` 后交给同一 handle_js_api；默认前缀仍识别 |
| StreamInfo.Domain（INFO/UPDATE/LIST） | `js_stream_info` 在 `include_created=true` 且 domain 非空时加入 `domain` |
| CREATE 响应不含 domain | `js_stream_info(false)` 不加入 domain，匹配上游 |
| LIST 条目 domain | `js_stream_list_item` 复用 include_created=true 的 info，保留 domain |
| 域 API 的 metrics/DIRECT.GET | 规范化后的 api_subject 用于 JS API 计数与 DIRECT.GET 精确 metrics |

## 1. 业务流程图

```mermaid
flowchart LR
    A["候选/参考配置 jetstream.domain=s116-domain"] --> B["官方 async-nats jetstream::with_domain typed create S116"]
    B --> C["domain API 原始 CREATE S116B → create response 无 domain"]
    C --> D["domain API INFO S116 → domain=s116-domain"]
    D --> E["domain API UPDATE S116(max_msgs=10) → domain=s116-domain"]
    E --> F["domain API LIST → S116/S116B，条目均带 domain"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["发布 subject"] --> B{"以 $JS.API. 开头?"}
    B -- "是" --> C["默认 API subject"]
    B -- "否" --> D{"配置 domain 且以 $JS.<domain>.API. 开头?"}
    D -- "是" --> E["strip 前缀 → $JS.API.<rest>"]
    D -- "否" --> F["非 JetStream API 路径"]
    C --> G["handle_js_api"]
    E --> G
    G --> H{"StreamInfo include_created?"}
    H -- "是" --> I{"domain 非空?"}
    I -- "是" --> J["响应加入 domain（INFO/UPDATE/LIST）"]
    I -- "否" --> K["无 domain"]
    H -- "否（CREATE）" --> K
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["官方 async-nats Client / with_domain"] --> B["subject $JS.s116-domain.API.STREAM.*"]
    B --> C["publish_client_message 域前缀规范化"]
    C --> D["$JS.API.STREAM.* → handle_js_api"]
    D --> E["StreamInfo base config/created/state/ts"]
    E --> F{"include_created 且 domain 非空?"}
    F -- "是" --> G["INFO/UPDATE/LIST 响应含 domain"]
    F -- "否" --> H["CREATE 响应无 domain"]
    G --> I["官方 raw response 归一化"]
    H --> I
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant A as JetStream API
    C->>N: REQUEST $JS.s116-domain.API.STREAM.CREATE.S116（typed）
    N->>A: 域前缀路由
    A-->>C: create response（无 domain）
    C->>N: REQUEST $JS.s116-domain.API.STREAM.INFO.S116
    A-->>C: StreamInfo{..., domain:"s116-domain"}
    C->>N: REQUEST $JS.s116-domain.API.STREAM.UPDATE.S116
    A-->>C: StreamInfo{..., domain:"s116-domain"}
    C->>N: REQUEST $JS.s116-domain.API.STREAM.LIST
    A-->>C: entries，每个 StreamInfo 含 domain
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant P as publish_client_message
    participant H as handle_js_api
    participant J as js_stream_info/js_stream_list_item
    C->>P: subject $JS.s116-domain.API.STREAM.*
    P->>P: 识别 $JS.<domain>.API. → 规范化为 $JS.API.*
    P->>H: api_subject
    H->>J: include_created 由 endpoint 决定
    alt INFO/UPDATE/LIST
        J-->>H: config/state + domain=s116-domain
    else CREATE
        J-->>H: create response 无 domain
    end
    H-->>C: JSON response + JS API metrics
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`domain_api_routing_and_stream_info_domain_match_reference_nats_server`：

- 候选与官方 v2.15.4 进程均加载配置 `jetstream { domain: "s116-domain" }`；
- 官方 `async-nats 0.53.0` 的 `jetstream::with_domain(client, "s116-domain")`
  typed 创建 `S116` memory stream，并读取 typed `stream.info().config.name`
  为 `S116`；
- 域 API 原始请求：
  - `CREATE S116B`：type=`stream_create_response`、did_create=true、
    config.name=`S116B`、**domain 字段不存在**；
  - `INFO S116`：type=`stream_info_response`、domain=`s116-domain`；
  - `UPDATE S116`（从 typed info 取得配置并设置 max_msgs=10）：
    type=`stream_update_response`、domain=`s116-domain`、max_msgs=10；
  - `LIST`：type=`stream_list_response`、total=2、names=`[S116,S116B]`、
    domains=`[s116-domain,s116-domain]`；
- 归一化 event 比较 typed_name、create type/did_create/name/domain_present、
  info type/name/domain/domain_present/messages、update type/name/domain/
  domain_present/max_msgs、list type/total/names/domains；
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52548823354、标签 `v0.479.0` run 52548835059 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅验证 domain 路由与 StreamInfo domain 投影；默认 `$JS.API` 在配置
  domain 时的并发可用性已由后续 S117 补齐验证。
- 未覆盖 `$JS.<domain>.ACK`/域限定 ACK subject、域限定的 consumer
  deliver/priority、域相关 advisories/events、跨域导入导出、mirror/source
  alternates、域切换/无效 domain 配置、动态重载。
- 未覆盖消费者 API、DIRECT.GET、KV、Object Store 端点经 domain 的逐项官方
  差分；实现共用统一路由，但只验证 STREAM 四端点与 typed 创建。
- 未覆盖 file store、集群/leaf/gateway、多账户、API level 412、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
