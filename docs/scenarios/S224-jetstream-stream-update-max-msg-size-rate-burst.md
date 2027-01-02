# S224 JetStream STREAM.UPDATE max_msg_size 与限速消费者 burst

**范围**：v0.587.0。上游 `updateWithAdvisory` 在 `cfg.MaxMsgSize != ocfg.MaxMsgSize` 时遍历全部消费者并调用 `o.setRateLimit(o.cfg.RateLimit)`。`setRateLimit` 对 `rate_limit_bps > 0` 的消费者把 burst 重算为 stream `max_msg_size`（若为 0 则回退账户/服务器 MaxPayload，仍无效则 MAX_PAYLOAD_SIZE），并更新已有令牌桶的 limit/burst；更新 **不重新填满令牌**，保留当前 tokens。候选此前只在消费者创建或其自身 `rate_limit_bps` 变更时设置 `rate_burst`，STREAM.UPDATE 改 `max_msg_size` 不会刷新限速 push consumer 的 burst，导致收紧后仍按旧大 burst 立即投递。

- **上游依据**：
  - `updateWithAdvisory`：`if cfg.MaxMsgSize != ocfg.MaxMsgSize { for _, o := range mset.consumers { o.mu.Lock(); o.setRateLimit(o.cfg.RateLimit); o.mu.Unlock() } }`。
  - `setRateLimit(bps)`：`bps == 0` 直接移除 limiter 并返回；否则 `rate = bps/8`，burst 优先 `mset.cfg.MaxMsgSize > 0`，否则账户 `mpay`/服务器 MaxPayload，`burst <= 0` 时取 MAX_PAYLOAD_SIZE。
  - 已有 limiter 使用 `SetLimitAt(now, rl)` 与 `SetBurstAt(now, burst)` 原地更新，保留当前 tokens；新的 limiter 才按 burst 初始化。因此降低 burst 会立即限制即时投递，提升 burst **不会**立刻补充 tokens。
  - 该副作用只作用于限速消费者；非限速消费者无需 burst 变化。STREAM.UPDATE 响应/config 不暴露 burst，行为通过 push 投递数量观察。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - UPDATE 在取得可变 stream 前比较旧/新 `max_msg_size`，得到 `max_msg_size_changed`；以最终配置计算 `new_rate_burst`（`max_msg_size > 0` 时为其值，否则 1,048,576）。
  - 取得可变 stream 后，若 `max_msg_size_changed`，遍历消费者：仅处理 `config.rate_limit_bps > 0`；若 `rate_tokens` 尚未初始化，先把 tokens 设为旧 `rate_burst` 并刷新 `rate_last_refill`（等价于更新前已有满旧桶、不向新 burst 灌满）；再写入 `rate_burst = new_rate_burst`。
  - 已有 tokens/rate_bps/rate_last_refill 保持不变，后续投递会按原速率补充并把 tokens 截断到新 burst；`rate_limit_bps=0` 消费者跳过。
  - 不改变 S222/S223 retention 清理、S218–S221 校验与消费者创建/更新的既有 burst 计算。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_max_msg_size_rate_burst_matches_reference_nats_server`（S224，1 normalized event，20 个事件键）：
  - A（S224A）：创建 `max_msg_size=1000`，创建暂停的 durable push 消费者 C224A（`deliver_subject=s224delivera`、filter `s224a.>`、`rate_limit=8` bps、pause_until 未来 60s）；发布 6 条后 UPDATE `max_msg_size=100`；订阅 deliver_subject 并 resume，2 秒窗口内参考仅允许 1 条即时投递。
  - B（S224B）：初始 `max_msg_size=100`，同形态暂停 push 消费者 C224B，发布 6 条后 UPDATE `max_msg_size=1000`；resume 后不再补充 tokens，参考窗口内仍为 1 条（验证提升 burst 不瞬间灌满）。
  - 记录 2 个流的创建、消费者创建布尔、6 条发布 ack、UPDATE 响应与 2 秒窗口投递计数；验证修复后 A 从候选旧 burst 的 6 条降为 1 条，B 保持 1 条。
- **结果与敏感性**：修复前 **1 个事件键差异**：`a_fetch_count`（参考 1，候选 6）；`b_fetch_count` 原本匹配（双方 1，因提升 burst 保留 tokens）。用 `HEAD`（v0.586.0）源码重跑重现同样 1 个差异；恢复后 S224 与 70 项 `stream_` 测试（含 S155–S170、S201–S223）通过。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream、默认 strict；仅验证 STREAM.UPDATE max_msg_size 对暂停 durable push 限速消费者的 burst 刷新与 tokens 保留；未覆盖 rate_limit=0 消费者、多消费者、pull 限速（上游禁止）、消费者自身 rate_limit 更新（既有 S130/S132）、令牌长期补充速率、账户 mpay/MaxPayload 回退、file store、集群/重启、typed async-nats 完整路径与其余 JetStream/P0/Connz/TLS/JWT/operator 缺口；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：STREAM.UPDATE 改变 max_msg_size 时现按上游语义刷新限速消费者 burst 并保留 tokens，收紧后即时投递受限、提升后不瞬间补满；修复前 1 个差异可由 v0.586.0 源码重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE max_msg_size"] --> B{"max_msg_size 是否变化？"}
    B -- "否" --> Z["不调整消费者 rate limiter"]
    B -- "是" --> C["遍历 rate_limit_bps > 0 的消费者"]
    C --> D["按新 stream MaxMsgSize 计算 burst"]
    D --> E["原地更新 limiter burst；保留当前 tokens"]
    E --> F["后续 push 投递按新 burst 与旧 tokens 限速"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["max_msg_size_changed"] --> B{"消费者 rate_limit_bps > 0？"}
    B -- "否" --> Z["跳过"]
    B -- "是" --> C{"rate_tokens 已初始化？"}
    C -- "否" --> D["tokens = 旧 rate_burst；last_refill = now"]
    C -- "是" --> E["保持当前 tokens 与 last_refill"]
    D --> F["rate_burst = 新 max_msg_size 或默认 1MiB"]
    E --> F
    F --> G["下一次投递：补充旧速率 tokens 并截断到新 burst"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["新 stream.max_msg_size"] --> F["max_msg_size_changed"]
    B["consumer.config.rate_limit_bps"] --> G["筛选限速消费者"]
    C["consumer.rate_tokens + rate_burst"] --> H["保留 tokens；新 burst"]
    F --> H
    G --> H
    H --> I["保存消费者 runtime state"]
    I --> J["窗口内 push 投递数量"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant A as S224A
    participant B as S224B
    C->>S: CREATE S224A max_msg_size=1000
    C->>A: 创建暂停 push C224A rate_limit=8bps，发布 6 条
    C->>S: UPDATE S224A max_msg_size=100
    S->>A: setRateLimit → burst=100，保留 tokens
    C->>S: 订阅 s224delivera 并 resume
    S-->>C: 2 秒内仅 1 条即时投递
    C->>S: CREATE S224B max_msg_size=100
    C->>B: 创建暂停 push C224B rate_limit=8bps，发布 6 条
    C->>S: UPDATE S224B max_msg_size=1000
    S->>B: SetBurstAt(1000)，tokens 仍约 100，不灌满
    C->>S: 订阅 s224deliverb 并 resume
    S-->>C: 2 秒内仍 1 条
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.587.0
    participant V as UPDATE 校验
    participant T as stream/consumers
    C->>S: UPDATE max_msg_size
    S->>V: 合并、默认化、S218–S223 等校验
    S->>T: 比较旧/新 max_msg_size
    alt 发生变化
        S->>T: 遍历 rate_limit_bps>0 消费者
        S->>T: 未初始化则 tokens=旧 burst、last_refill=now
        S->>T: rate_burst=新 burst；保留已有 tokens
    end
    S->>T: 写入最终 config/subjects
    S-->>C: UPDATE 响应
    C->>S: 订阅 deliver subject 并 resume
    S-->>C: 按新 burst/旧 tokens 限速投递
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `cfg.MaxMsgSize != ocfg.MaxMsgSize` | UPDATE `max_msg_size_changed` | 仅变化时调整限速消费者 |
| 遍历 `mset.consumers` 调 `setRateLimit` | 遍历 `stream.consumers` | 所有限速消费者刷新 |
| `bps == 0` 返回 | `rate_limit_bps == 0` 跳过 | 不限速消费者不变 |
| burst = stream MaxMsgSize / fallback | `new_rate_burst`（max_msg_size>0 否则 1MiB） | 新 burst 计算 |
| `SetBurstAt` 原地更新保留 tokens | tokens 保留；未初始化时设旧 burst | 降 burst 受限、升 burst 不灌满 |
| 消费者 push 投递使用 limiter | 后续 push 投递按 rate_burst/rate_tokens | 窗口内投递数验证 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.587.0。
- **覆盖**：20 个事件键；S224A 降 burst（1000→100）2 秒窗口 1 条、S224B 升 burst（100→1000）保留 tokens 仍 1 条；暂停/恢复 push 消费者与发布 ack。
- **未覆盖**：见上方边界；不宣称 rate_limit=0、多消费者、pull 限速、账户 MaxPayload 回退、长期补充速率、file、集群或重启恢复已覆盖。
- **托管CI核验**：v0.587.0 原生 Windows `main` run 53246185213、标签 `v0.587.0` run 53246190199 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：STREAM.UPDATE 改变 max_msg_size 时刷新限速 push 消费者 burst 并保留 tokens；修复前 1 个差异，回退 v0.586.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
