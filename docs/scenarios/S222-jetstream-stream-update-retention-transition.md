# S222 JetStream STREAM.UPDATE retention 切换与无消费者清空

**范围**：v0.585.0。上游 `updateWithAdvisory` 在配置保存后检测 retention 变化：当新 retention 为 `interest`、当前流没有任何消费者且 `state.Msgs > 0` 时，调用 `store.Compact(lastSeq + 1)` 清空历史消息；`memStore.Compact` 在该序列下删除全部消息、将 `FirstSeq` 设为 `LastSeq + 1`、`FirstTime` 置零，同时保留 `LastSeq`。若有消费者，则不执行该清空，改为更新各 consumer 的 retention 并检查兴趣状态。候选此前只在 UPDATE 中保存新 retention 配置，不清理历史消息，导致 UPDATE 响应与后续 STREAM.INFO 的 state 仍显示旧消息与旧 FirstSeq。

- **上游依据**：
  - `updateWithAdvisory` 设置 `mset.cfg = *cfg` 后，若 `ocfg.Retention != cfg.Retention`：
    - 复制当前消费者列表到 `toUpdate` 并读取 `ss`；
    - `cfg.Retention == InterestPolicy && len(toUpdate) == 0 && ss.Msgs > 0` → `mset.store.Compact(ss.LastSeq + 1)`；
    - 随后对每个 consumer 更新 retention，并在切到 interest 时调用 `checkStateForInterestStream(&ss)`。
  - `memStore.compact(seq)` 在 `seq > LastSeq` 分支把 `Msgs=0`、`Bytes=0`、`FirstSeq=seq`、`FirstTime` 置零、`LastSeq=seq-1`，即传入 `LastSeq+1` 时 `LastSeq` 保持不变、下一条消息从 `FirstSeq` 继续。
  - 清空只在**无消费者**时发生；已有 pull/push 消费者时消息保留。从 `interest` 切回 `limits` 不触发清空。
  - UPDATE 成功响应与后续 STREAM.INFO 的 state 必须反映清空后的 `messages=0`、`first_seq=last_seq+1`、`first_ts` 零时间；失败路径与配置不可变性不变。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - 在 retention 解析处计算拥有的布尔值 `retention_changed_to_interest = was_retention != retention && retention == "interest"`，避免 config 借用跨提交阶段。
  - 在 UPDATE 全部校验及资源限额检查之后、取得可变 stream 之前，计算 `compact_interest_messages = retention_changed_to_interest && consumers.is_empty() && !messages.is_empty()`。
  - 取得可变 stream 后，如为真则 `messages.clear()`、`first_seq = last_seq.saturating_add(1)`、`first_ts = None`；保留 `last_seq`、`last_ts`、dedup 等字段，与上游清空分支一致。
  - 随后写入最终 subjects/config 并返回响应；S217–S221 的校验与默认化路径不变。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_retention_transition_matches_reference_nats_server`（S222，1 normalized event，20 个事件键）：
  - A：S222A `retention=limits` 创建并发布 2 条消息（seq 1/2）；INFO 显示 messages=2、first_seq=1、last_seq=2；UPDATE 为 `retention=interest` 后，响应与 INFO 均显示 messages=0、first_seq=3、last_seq=2、first_ts 为零时间。
  - B：S222B `retention=limits`，创建 durable pull 消费者 C222B，发布 2 条消息后 UPDATE 为 `interest`；有消费者时不清空，INFO 保持 messages=2、first_seq=1、last_seq=2。
  - C：S222C 初始 `retention=interest`，创建 durable pull 消费者 C222C，发布 2 条消息后 UPDATE 为 `limits`；interest→limits 不清空，INFO 保持 messages=2、first_seq=1、last_seq=2。
  - 投影在 S218 视图上增加 `state_messages`、`state_first_seq`、`state_last_seq`、`state_first_ts_zero`。
- **结果与敏感性**：修复前 **2 个事件键差异**：`a_update_interest` 与 `a_info_after`（候选仍为 messages=2、first_seq=1；参考为 messages=0、first_seq=3、last_seq=2）；有消费者和 interest→limits 控制原本匹配。用 `HEAD`（v0.584.0）源码重跑重现同样 2 个差异；恢复后 S222 与 68 项 `stream_` 测试（含 S155–S170、S201–S221）通过。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream、默认 strict；仅验证 limits→interest 无消费者清空、有消费者时保留、interest→limits 不清空；未覆盖 file store 的 Compact 持久化、清空后的 dedup/消费者兴趣状态全面重建、有消费者时 `checkStateForInterestStream` 的完整 ACK/redelivery 状态、多消费者/过滤器组合、集群复制与重启恢复；typed async-nats 完整 StreamConfig 路径、cluster/leaf/gateway、消息发布/删除/消费者运行细节未覆盖；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：STREAM.UPDATE 切到 interest 且无消费者时，现按上游 Compact 语义清空消息并推进 FirstSeq，同时保留 LastSeq；有消费者与切回 limits 保持消息；修复前 2 个差异可由 v0.584.0 源码重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE 改变 retention"] --> B["保存最终 retention 配置"]
    B --> C{"新 retention = interest？"}
    C -- "否" --> G["按配置保存，消息保留"]
    C -- "是" --> D{"当前无消费者且消息非空？"}
    D -- "否" --> E["保留消息；有消费者时更新其 retention 状态"]
    D -- "是" --> F["Compact(LastSeq+1)：清空消息、FirstSeq=LastSeq+1"]
    F --> H["UPDATE 响应与 STREAM.INFO 反映新 state"]
    E --> H
    G --> H
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["old retention 与 new retention"] --> B{"old != new 且 new = interest？"}
    B -- "否" --> Z["不执行更新期清空"]
    B -- "是" --> C{"consumers 为空？"}
    C -- "否" --> Z
    C -- "是" --> D{"messages 非空？"}
    D -- "否" --> Z
    D -- "是" --> E["messages.clear()"]
    E --> F["first_seq = last_seq + 1"]
    F --> G["first_ts = None；last_seq/last_ts 不变"]
    G --> H["提交 config 并返回"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["旧 retention + 新 retention"] --> F["retention_changed_to_interest"]
    B["stream.consumers"] --> C["compact_interest_messages"]
    D["stream.messages"] --> C
    F --> C
    C -- "false" --> G["保留 messages 与 FirstSeq"]
    C -- "true" --> H["清空 messages；FirstSeq=LastSeq+1；FirstTime 零值"]
    G --> I["写入新 config；state / INFO"]
    H --> I
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant A as S222A
    participant B as S222B 带消费者
    C->>S: CREATE S222A limits
    C->>A: publish seq 1, 2
    S-->>C: INFO messages=2 first_seq=1 last_seq=2
    C->>S: UPDATE S222A retention=interest
    S->>A: 无消费者且 Msgs>0 → Compact(lastSeq+1=3)
    A-->>S: messages=0 FirstSeq=3 LastSeq=2 FirstTime=0
    S-->>C: update_response state 已清空
    C->>S: INFO S222A
    S-->>C: messages=0 first_seq=3 last_seq=2
    C->>S: CREATE S222B limits + durable C222B
    C->>B: publish seq 1, 2
    C->>S: UPDATE S222B retention=interest
    S->>B: 有消费者，不 Compact；更新 consumer retention
    S-->>C: update_response；INFO messages=2 first_seq=1
    C->>S: CREATE S222C interest + consumer；publish 2
    C->>S: UPDATE S222C retention=limits
    S-->>C: 保持 messages=2
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.585.0
    participant V as UPDATE 校验
    participant T as stream state
    C->>S: UPDATE retention=interest
    S->>S: 解析旧/新 retention，retention_changed_to_interest=true
    S->>V: S218/S219/S220/S221 等最终配置校验
    S->>T: 读取 consumers 与 messages
    alt 无消费者且 messages 非空
        T-->>S: compact_interest_messages=true
        S->>T: messages.clear；first_seq=last_seq+1；first_ts=None
    else 有消费者或无消息
        T-->>S: false，保持消息
    end
    S->>T: 写入 config/subjects
    S-->>C: UPDATE 响应 state
    C->>S: STREAM.INFO
    S-->>C: 清空后 state 或保持原 state
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `updateWithAdvisory` retention 变化分支 | UPDATE `retention_changed_to_interest` | 仅非 interest→interest 触发候选 |
| `len(toUpdate)==0 && ss.Msgs>0` | `consumers.is_empty() && !messages.is_empty()` | 清空条件 |
| `store.Compact(ss.LastSeq+1)` | `messages.clear(); first_seq=last_seq+1; first_ts=None` | 清空并保留 LastSeq |
| `memStore.compact` 空结果 FirstSeq/FirstTime | 同上 | FirstSeq=LastSeq+1、FirstTime 零值 |
| 存在消费者时仅更新 consumer retention | 不执行清空 | 消息保留控制 |
| interest→limits 不触发清空 | 仅 new=interest 时清空 | 反向切换保留消息 |
| UPDATE 响应/INFO state | `js_state` 由更新后 state 生成 | messages/first_seq/last_seq/first_ts 投影 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.585.0。
- **覆盖**：20 个事件键；limits→interest 无消费者清空、有消费者保留、interest→limits 保留；消息/FirstSeq/LastSeq/FirstTime 投影。
- **未覆盖**：见上方边界；不宣称 file Compact 持久化、消费者兴趣状态完整重算、ACK/redelivery、多消费者组合、集群或重启恢复已覆盖。
- **托管CI核验**：v0.585.0 原生 Windows `main` run 53233155931、标签 `v0.585.0` run 53233162608 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：UPDATE 切到 interest 且无消费者时按上游 Compact 语义清空历史消息并保留 LastSeq；有消费者和切回 limits 保留消息；修复前 2 个差异，回退 v0.584.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
