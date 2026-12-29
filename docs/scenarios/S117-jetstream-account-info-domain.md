# S117 JetStream ACCOUNT.INFO domain 投影与默认 API 可用性

**范围**：v0.480.0。上游依据：`server/jetstream.go` 的
`JetStreamAccountStats.Domain`、`JetStreamUsage` 对 `stats.Domain = js.config.Domain`
的赋值，以及 `server/jetstream_api.go` 的 `jsAccountInfoRequest` 响应
`JSApiAccountInfoResponse`。

## 上游行为

- `$JS.API.INFO`（默认 API）和 `$JS.<domain>.API.INFO`（域 API）都由
  `jsAccountInfoRequest` 返回账户统计：`type` 为
  `io.nats.jetstream.api.v1.account_info_response`，并嵌入
  `JetStreamAccountStats`。
- `JetStreamUsage` 始终设置 `stats.Domain = js.config.Domain`；
  `Domain` 的 JSON tag 为 `domain,omitempty`，因此配置了
  `jetstream.domain` 时响应包含 `"domain":"<domain>"`，未配置时字段省略。
- 配置 domain 不会关闭默认 `$JS.API.*`：`$JS.API.STREAM.CREATE.*` 与
  `$JS.API.INFO` 仍正常处理，同时 `$JS.<domain>.API.*` 也正常处理。
- 官方 async-nats `jetstream::new` 默认 context 与
  `jetstream::with_domain(client, domain)` 的 typed `query_account()` 都解析
  `Account.domain`，两者都应得到配置的 domain。
- 本轮只验证 `ACCOUNT.INFO` 的 domain 投影和默认/domain API 并发可用性；
  不涉及 tiers、limits、advisories、域限定 ACK、跨域导入导出等。

| 上游 | nats-rs |
|---|---|
| `JetStreamAccountStats.Domain`（omitempty） | `$JS.API.INFO` 响应在 domain 非空时加入 `domain` 字符串 |
| 默认与域 API 都处理 ACCOUNT.INFO | S116 的域前缀规范化到 `$JS.API.*`，默认前缀分支保留；两者共用 `handle_js_api` 的 INFO 分支 |
| 配置 domain 不影响默认 API | S117 用默认 typed create 与默认 typed/raw INFO 验证 |
| `JetStreamUsage` 的 api/streams/consumers 统计 | 沿用现有 `api`/`streams`/`consumers` 字段，仅新增 domain 投影 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["候选/参考配置 jetstream.domain=s117-domain"] --> B["官方 async-nats 默认 jetstream::new 创建 S117 memory stream"]
    B --> C["默认 context typed query_account → domain=s117-domain，streams=1"]
    C --> D["with_domain typed query_account → domain=s117-domain，streams=1"]
    D --> E["原始 $JS.API.INFO → type 正确、domain=s117-domain、streams=1"]
    E --> F["原始 $JS.s117-domain.API.INFO → 同默认 INFO 结果"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["客户端发布 subject"] --> B{"以 $JS.API. 开头?"}
    B -- "是" --> C["api_subject = 原 subject"]
    B -- "否" --> D{"配置 domain 且以 $JS.<domain>.API. 开头?"}
    D -- "是" --> E["规范化为 $JS.API.<rest>"]
    D -- "否" --> F["其他路径"]
    C --> G["handle_js_api"]
    E --> G
    G --> H{"subject 是 INFO?"}
    H -- "是" --> I{"jetstream_domain 非空?"}
    I -- "是" --> J["响应加入 domain 字符串"]
    I -- "否" --> K["响应不含 domain"]
    H -- "否" --> L["其他 JetStream API 分支"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["官方 async-nats 默认/域 context"] --> B["typed query_account 或 raw REQUEST"]
    B --> C{"subject"}
    C -- "$JS.API.INFO" --> D["默认 api_subject"]
    C -- "$JS.s117-domain.API.INFO" --> E["strip 域前缀 → $JS.API.INFO"]
    D --> F["handle_js_api INFO 分支"]
    E --> F
    F --> G["type/streams/consumers/api"]
    G --> H{"jetstream_domain 非空?"}
    H -- "是" --> I["加入 domain=s117-domain"]
    H -- "否" --> J["无 domain 字段"]
    I --> K["typed Account.domain / raw JSON 归一化"]
    J --> K
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant A as JetStream API
    C->>N: REQUEST $JS.API.STREAM.CREATE.S117（默认 typed）
    A-->>C: stream_create_response（默认 API 正常）
    C->>N: REQUEST $JS.API.INFO（默认 typed/raw）
    N->>A: jsAccountInfoRequest
    A-->>C: account_info_response{domain:"s117-domain", streams:1}
    C->>N: REQUEST $JS.s117-domain.API.INFO（域 typed/raw）
    N->>A: 域 API 路由
    A-->>C: account_info_response{domain:"s117-domain", streams:1}
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant P as publish_client_message
    participant H as handle_js_api
    participant S as ServerState/ServerConfig
    C->>P: REQUEST $JS.API.STREAM.CREATE.S117
    P->>H: api_subject = $JS.API.STREAM.CREATE.S117
    H-->>C: stream_create_response
    C->>P: REQUEST $JS.API.INFO
    P->>H: 默认 subject 保留
    H->>S: 读取 js 统计与 jetstream_domain
    H-->>C: account_info_response{domain:"s117-domain", streams:1}
    C->>P: REQUEST $JS.s117-domain.API.INFO
    P->>H: 规范化为 $JS.API.INFO
    H->>S: 读取 js 统计与 jetstream_domain
    H-->>C: 同结构 account_info_response{domain:"s117-domain"}
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`domain_account_info_and_default_api_match_reference_nats_server`：

- 候选与官方 v2.15.4 进程均加载配置 `jetstream { domain: "s117-domain" }`；
- 官方 `async-nats 0.53.0` 默认 context `jetstream::new(client)`
  创建 `S117` memory stream（subjects `s117.>`），验证默认
  `$JS.API.STREAM.CREATE` 在配置 domain 时仍可用；
- 默认 context typed `query_account()`：`domain=s117-domain`、`streams=1`；
- `jetstream::with_domain(client, "s117-domain")` typed `query_account()`：
  `domain=s117-domain`、`streams=1`，与默认 context 一致；
- 原始请求 `$JS.API.INFO` 与 `$JS.s117-domain.API.INFO`：
  比较 `type`、`domain`、`domain_present`、`streams`、`consumers`、
  `api.total`；
- 归一化 event 比较 `default_typed`、`domain_typed`、`raw_default`、
  `raw_domain`；
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52554980660、标签 `v0.480.0` run 52554993703 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅验证 `$JS.API.INFO` / `$JS.<domain>.API.INFO` 的
  `JetStreamAccountStats.domain` 投影，以及默认 API 在配置 domain 时的可用性。
- 未覆盖 `/jsz` 顶层 domain（由 `jsz.config.domain` 表示）、`accountz`
  或其他 monitoring stats 的 domain 投影。
- 未覆盖账户限制/多账户、tier、advisories、域限定 ACK subject/deliver/priority、
  跨域导入导出、mirror/source alternates、域切换/无效 domain 配置、动态重载。
- 未逐项差分 consumer、DIRECT.GET、KV、Object Store 端点经 domain 的行为；
  实现共用统一路由，但本轮只验证 STREAM 创建与 ACCOUNT.INFO。
- 未覆盖 file store、集群/leaf/gateway、API level 412、并发。
- 其余 JetStream、P0/Connz/TLS/JWT/operator/多账户/慢消费者缺口未完成；
  `/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；
  多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
