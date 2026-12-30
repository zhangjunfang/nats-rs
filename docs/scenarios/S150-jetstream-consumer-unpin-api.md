# S150 JetStream 消费者 UNPIN API 校验

**范围**：v0.513.0。实现上游 `$JS.API.CONSUMER.UNPIN.<stream>.<consumer>` 的单机请求校验与响应：
上游 `jsConsumerUnpinRequest` 使用 `json.Unmarshal(msg, &JSApiConsumerUnpinRequest{Group string})`
（非 strict、字段名大小写不敏感、未知字段忽略），随后按固定顺序校验：

- JSON 解码失败（空体、语法错误、顶层或 `group` 字段类型错误）→ 400/10025
  `invalid JSON: <Go 错误原文>`；
- `group` 缺失、`null` 或空字符串 → 400/10025
  `invalid JSON: consumer group not specified`；
- `group` 不匹配 `^[a-zA-Z0-9/_=-]{1,16}$` → 400/10162
  `Valid priority group name must match A-Z, a-z, 0-9, -_/=)+ and may not exceed 16 characters`；
- stream 不存在 → 404/10059 `stream not found`；consumer 不存在 → 404/10014 `consumer not found`；
- `group` 不在消费者配置 `priority_groups` 中 → 400/10160
  `Provided priority group does not exist for this consumer`；
- 合法请求 → `io.nats.jetstream.api.v1.consumer_unpin_response`（成功响应只有 `type` 字段）。

上游成功路径还会执行 `unassignPinId()`、发送 unpinned advisory 并 `signalNewMessages()`；候选目前没有
pin 状态与 advisory 管道，本轮只对齐请求校验与响应形状（见第 8 节边界）。

## 1. 业务流程图

```mermaid
flowchart LR
    A["消费者 UNPIN 请求 group"] --> B{"JSON 可解码?"}
    B -- "否" --> E1["400/10025 invalid JSON: <Go 错误原文>"]
    B -- "是" --> C{"group 非空?"}
    C -- "否" --> E2["400/10025 invalid JSON: consumer group not specified"]
    C -- "是" --> D{"group 名称合法? 1..16 字符 A-Za-z0-9/_=-"}
    D -- "否" --> E3["400/10162 Valid priority group name ..."]
    D -- "是" --> F{"stream 存在?"}
    F -- "否" --> E4["404/10059 stream not found"]
    F -- "是" --> G{"consumer 存在?"}
    G -- "否" --> E5["404/10014 consumer not found"]
    G -- "是" --> H{"group 在 priority_groups 中?"}
    H -- "否" --> E6["400/10160 Provided priority group does not exist for this consumer"]
    H -- "是" --> I["consumer_unpin_response 成功（仅 type）"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["handle_js_api：CONSUMER.UNPIN.<stream>.<consumer>"] --> B["js_parse_consumer_unpin_request"]
    B --> C["Go 风格 JSON 解码：空体/语法/顶层类型/group 类型"]
    C --> D["group 为空 → 400/10025 consumer group not specified"]
    D --> E["js_valid_priority_group_name → 400/10162"]
    E --> F["js_streams 查找 stream/consumer → 404/10059/10014"]
    F --> G["config.priority_groups 成员检查 → 400/10160"]
    G --> H["成功：type = io.nats.jetstream.api.v1.consumer_unpin_response"]
    H --> I["上游额外动作：unassignPinId + advisory + signalNewMessages（候选未实现）"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["payload bytes（非 strict JSON）"] --> J["json.Unmarshal → JSApiConsumerUnpinRequest{Group string}"]
    J --> K{"解码失败?"}
    K -- "空体/语法/尾随" --> E1["10025 unexpected end of JSON input / invalid character ..."]
    K -- "顶层或字段类型" --> E2["10025 cannot unmarshal ... into Go value/struct field"]
    K -- "成功" --> G{"group"}
    G -- "缺失/null/空" --> E3["10025 consumer group not specified"]
    G -- "非法名称" --> E4["10162 Valid priority group name ..."]
    G -- "合法名称" --> S["查找 $JS.API.CONSUMER.UNPIN 目标 stream/consumer"]
    S --> M["缺失 → 10059/10014；group 未配置 → 10160"]
    S --> R["成功响应：仅 type 字段"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant U as jsConsumerUnpinRequest
    participant O as consumer
    C->>S: PUB $JS.API.CONSUMER.UNPIN.S150.C1 {"group":"g1"}
    S->>U: json.Unmarshal + group 名校验
    alt 解码/组名非法
        U-->>C: 400/10025 或 400/10162
    else 流/消费者不存在
        U-->>C: 404/10059 或 404/10014
    else 组未配置
        U-->>C: 400/10160 Provided priority group does not exist for this consumer
    else 合法
        U->>O: unassignPinId()
        U->>O: sendUnpinnedAdvisoryLocked(group, "admin")
        U->>O: signalNewMessages()
        U-->>C: consumer_unpin_response（仅 type）
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant H as handle_js_api
    participant P as js_parse_consumer_unpin_request
    participant K as JsConsumer
    C->>S: PUB $JS.API.CONSUMER.UNPIN.S150.C1 {"group":"g1"}
    S->>H: subject 归一化后路由
    H->>P: payload
    P->>P: 空体/语法/字段类型/空组解析
    alt 解析或组名错误
        P-->>H: 10025 / 10162
    else 合法组名
        H->>K: 查找 stream/consumer 并检查 priority_groups
        alt 缺失或组未配置
            H-->>C: 404/10059、404/10014 或 400/10160
        else 配置含 group
            H-->>C: consumer_unpin_response（无 error；pin/advisory 待后续）
        end
    end
```

## 6. 上游依据与对应表

| 上游逻辑 | nats-server v2.15.4 | nats-rs v0.513.0 |
| --- | --- | --- |
| 路由 | `JSApiConsumerUnpin = "$JS.API.CONSUMER.UNPIN.*.*"` | `handle_js_api` 新增 `CONSUMER.UNPIN.` 分支，要求恰好两个 token |
| 解码 | `json.Unmarshal(msg, &req)`：非 strict、字段大小写不敏感、未知字段忽略 | `js_parse_consumer_unpin_request` 复刻 Go 空体/语法/类型错误文案 |
| `group` 缺失/空 | `req.Group == ""` → `NewJSInvalidJSONError(errors.New("consumer group not specified"))` 400/10025 | 同文案 |
| 组名 | `validGroupName = ^[a-zA-Z0-9/_=-]{1,16}$`，失败 → 10162 | `js_valid_priority_group_name` 同正则，10162 |
| stream/consumer | `acc.lookupStream` → 10059；`mset.lookupConsumer` → 10014 | 先 stream 后 consumer，404 码与文案一致 |
| 组不存在 | 遍历 `o.config().PriorityGroups`，未命中 → 10160 | 检查 `config.priority_groups` 数组，10160 |
| 成功 | `unassignPinId` + advisory + `signalNewMessages`，响应 `JSApiConsumerUnpinResponse` 仅含 `type` | 响应仅含 `type`；pin 状态/advisory/signal 尚未实现 |

## 7. 验证

官方 async-nats 创建 memory stream `S150`（subjects `s150.>`），raw create durable pull consumer `C1`
（`ack_policy="explicit"`、`priority_policy="prioritized"`、`priority_groups=["g1"]`），随后发起 17 个
`$JS.API.CONSUMER.UNPIN` 原始请求：

- **14 个错误**：空体、`null`、`{}`、`group:null`、`group:""`（均 400/10025）；`group:1`（400/10025
  Go 字段类型文案）；`[]`（400/10025 Go 顶层类型文案）；`x` 与尾随 `x`（400/10025 Go 语法文案）；
  `bad!` 与 17 字符组名（400/10162）；未配置 `g2`（400/10160）；缺失 consumer（404/10014）；
  缺失 stream（404/10059）。
- **3 个成功**：已配置 `g1`、带未知字段 `extra`、大小写变体键 `Group`；均返回
  `io.nats.jetstream.api.v1.consumer_unpin_response` 且无 `error`。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.513.0 原生 Windows `main` run 52788362532、标签 `v0.513.0` run 52786704719 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S150 及全部 556 项测试。

## 8. 边界

- 仅 memory stream、单机、单账户 `$G`、raw 请求、单个 durable pull consumer `C1`
  （`priority_policy="prioritized"`、`priority_groups=["g1"]`）。
- 仅验证上述 14 个错误与 3 个成功；未验证真实 pinned id 的解除、unpinned advisory、
  `signalNewMessages` 唤醒、`overflow`/`pinned_client` 策略、组配置删除后的行为、严格 JSON 模式、
  API level 412、domain API、typed async-nats、集群/leaf/gateway。
- 未覆盖 S149 起始位置选择的实际交付序列、S148 action 其他 action 值/配置差异/meta/集群、
  S147 ack_wait 与 BackOff/pedantic、S146 policy 解码其他值、S145 空 token/`foo*bar`/数字 policy、
  S144 subject filter 组合、S143 多字节/update、Direct 合法语义、Sourcing、priority 完整功能、
  filter 与 stream subjects 包含关系、no_responders、file store/重启恢复、pause/inactive、
  heartbeat/重连、动态更新/重载、mirror/source、域切换、并发、多账户/tier、慢消费者；其余
  JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整
  nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
