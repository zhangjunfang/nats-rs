# S225 JetStream 限速消费者 burst 的 MaxPayload 回退

**范围**：v0.588.0。上游 `consumer.setRateLimit` 计算 burst 的顺序为：stream `MaxMsgSize > 0` 时直接使用；否则账户 `mpay > 0` 时使用该值；否则使用服务器 `MaxPayload`；仍 `<= 0` 时使用 MAX_PAYLOAD_SIZE。候选此前在消费者创建、消费者 rate_limit 更新以及 S224 的 STREAM.UPDATE max_msg_size 刷新中，对非正 stream `max_msg_size` 一律硬编码回退 1,048,576，忽略了服务器 `max_payload` 配置。因此当 `max_payload` 小于默认值时，原本应被 burst 限制的 push 投递会被错误放行。

- **上游依据**：
  - `consumer.setRateLimit(bps)`：`bps == 0` 移除 limiter；否则 rate=bps/8。burst 计算：`mset.cfg.MaxMsgSize > 0` → 该值；否则 `acc.mpay > 0` → 账户 MaxPayload；否则 `opts.MaxPayload`；`burst <= 0` → MAX_PAYLOAD_SIZE。
  - `STREAM.UPDATE max_msg_size` 触发 `setRateLimit`，当最终 `max_msg_size` 非正（省略归一化为 -1）时，burst 应回退到账户/服务器 MaxPayload，而不是固定 1MiB。
  - push 限速投递以 subject+ack subject+headers+payload 字节数向令牌桶 ReserveN；burst 降低后立即减少允许的即时投递数，且保留当前 tokens。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - 新增 `js_consumer_rate_burst(max_msg_size: i64, max_payload: usize) -> f64`：`max_msg_size > 0` 用其值；否则 `max_payload > 0` 用 max_payload；否则 1,048,576。
  - 统一替换三处 burst 计算：消费者创建 `initial_rate_burst`、消费者更新 `current_rate_burst`、STREAM.UPDATE `new_rate_burst`，均传入 `shared.config.max_payload`。
  - S224 的 token 保留与限速消费者筛选逻辑不变；消费者创建的暂停、push deliver、S222/S223 retention 处理及其他 UPDATE 校验不变。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_max_msg_size_max_payload_fallback_matches_reference_nats_server`（S225，1 normalized event，10 个事件键），候选与参考配置 `max_payload: 512`：
  - A（S225A）：创建 `max_msg_size=1000`，暂停 durable push 消费者 C225A（deliver_subject `s225delivera`、filter `s225a.>`、rate_limit=8bps）；发布 10 条；UPDATE 请求省略 `max_msg_size`（最终 -1）→ burst 回退 `max_payload=512`；订阅并 resume，2 秒窗口参考允许 **9 条**，候选修复前使用 1MiB 错误放行 **10 条**。
  - B（S225B）：同形态流与暂停消费者，UPDATE 继续显式 `max_msg_size=1000`；正 max_msg_size 优先于 max_payload，双方窗口内允许 10 条。
  - 事件键：每流创建、消费者创建布尔、10 条发布结果数组、UPDATE 响应与 2 秒窗口投递计数。
- **结果与敏感性**：修复前 **1 个事件键差异**：`a_fetch_count`（参考 9，候选 10）；`b_fetch_count` 原本匹配（双方 10）。用 `HEAD`（v0.587.0）源码重跑重现同样 1 个差异；恢复后 S225 与 71 项 `stream_` 测试（含 S155–S170、S201–S224）通过。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream、默认 strict；仅验证 STREAM.UPDATE 将 max_msg_size 变为非正值时的服务器 MaxPayload 回退与正 max_msg_size 优先；未覆盖账户级 mpay、服务器 MaxPayload<=0 的 MAX_PAYLOAD_SIZE 回退、rate_limit=0、多消费者、pull 限速、长期令牌补充、消费者创建/更新回退的独立差分、file store、集群/重启、typed async-nats 完整路径与其余 JetStream/P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：限速消费者 burst 现按上游顺序回退到服务器 `max_payload`，stream `max_msg_size>0` 仍优先；STREAM.UPDATE 非正 max_msg_size 的即时投递数与参考一致；修复前 1 个差异可由 v0.587.0 源码重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE max_msg_size"] --> B{"stream max_msg_size > 0？"}
    B -- "是" --> C["burst = max_msg_size"]
    B -- "否（省略=-1）" --> D{"服务器 max_payload > 0？"}
    D -- "是" --> E["burst = max_payload（本场景 512）"]
    D -- "否" --> F["burst = 1MiB 默认"]
    C --> G["限速 push 投递使用 burst"]
    E --> G
    F --> G
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_consumer_rate_burst(max_msg_size, max_payload)"] --> B{"max_msg_size > 0？"}
    B -- "是" --> C["返回 max_msg_size"]
    B -- "否" --> D{"max_payload > 0？"}
    D -- "是" --> E["返回 max_payload"]
    D -- "否" --> F["返回 1,048,576"]
    C --> G["消费者创建/更新/STREAM.UPDATE 共用"]
    E --> G
    F --> G
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["stream.config.max_msg_size"] --> H["js_consumer_rate_burst"]
    B["server.max_payload"] --> H
    H --> C["consumer.rate_burst"]
    D["consumer.rate_tokens"] --> E["限速 push 投递"]
    C --> E
    E --> F["2 秒窗口投递数量"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant A as S225A
    participant B as S225B
    C->>S: 配置 max_payload=512；CREATE S225A max_msg_size=1000
    C->>A: 创建暂停 push C225A rate_limit=8bps，发布 10 条
    C->>S: UPDATE S225A 省略 max_msg_size（最终 -1）
    S->>A: setRateLimit 回退 burst=服务器 MaxPayload 512
    C->>S: 订阅 s225delivera 并 resume
    S-->>C: 2 秒窗口允许 9 条
    C->>S: CREATE S225B max_msg_size=1000；同形态暂停 push，发布 10 条
    C->>S: UPDATE S225B max_msg_size=1000
    S->>B: 正 max_msg_size 优先 → burst=1000
    C->>S: 订阅 s225deliverb 并 resume
    S-->>C: 2 秒窗口允许 10 条
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.588.0
    participant H as js_consumer_rate_burst
    participant T as rate-limited consumer
    C->>S: UPDATE 省略 max_msg_size（最终 -1）
    S->>S: S218–S224 校验；max_msg_size_changed=true
    S->>H: max_msg_size=-1, max_payload=512
    H-->>S: burst=512
    S->>T: 保留 tokens，写入 rate_burst=512
    S-->>C: UPDATE 响应；resume 后按 512 限速（9 条）
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `mset.cfg.MaxMsgSize > 0` | helper 第一分支 | 正 stream max_msg_size 优先 |
| 账户 mpay > 0 回退 | 候选无账户 mpay，跳过 | 单账户默认沿用服务器 max_payload |
| `opts.MaxPayload` | helper 第二分支 `max_payload` | 服务器配置回退 |
| burst <=0 → MAX_PAYLOAD_SIZE | helper 第三分支 1MiB | 最终兜底 |
| 消费者创建 `setRateLimit` | `initial_rate_burst` 使用 helper | 创建路径统一 |
| 消费者 rate_limit 更新 | `current_rate_burst` 使用 helper | 更新路径统一 |
| STREAM.UPDATE max_msg_size | `new_rate_burst` 使用 helper | 本场景实测回退 512 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.588.0。
- **覆盖**：10 个事件键；max_payload=512、stream max_msg_size 省略（-1）回退后 2 秒窗口 9 条、显式 1000 优先时 10 条；暂停/恢复 push 与发布结果。
- **未覆盖**：见上方边界；不宣称账户级 mpay、MaxPayload<=0 兜底、消费者创建/更新回退独立差分、file、集群或重启恢复已覆盖。
- **托管CI核验**：v0.588.0 原生 Windows `main` run 53251205266、标签 `v0.588.0` run 53251207945 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：burst 回退按上游顺序使用服务器 max_payload；修复前 1 个差异，回退 v0.587.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
