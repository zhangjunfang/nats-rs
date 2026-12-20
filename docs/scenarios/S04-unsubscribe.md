# S04 取消订阅、自动退订与重复 SID

**范围**：`UNSUB sid`、`UNSUB sid max`、按已投递计数自动退订、未知 SID、
重复 SID 的“不替换”语义、第二次 `CONNECT` 清空订阅。不包含权限撤销、账户切换、
Leaf/Route 订阅同步或 `MaxSubs` 上限。

## 1. 业务流程图

```mermaid
flowchart LR
    A["订阅者发送 UNSUB sid [max]"] --> B{"max 是正整数且大于已投递数?"}
    B -- "是" --> C["设置剩余投递上限，继续接收"]
    B -- "否" --> D["立即移除订阅兴趣"]
    C --> E["每次投递后 delivered += 1"]
    E --> F{"delivered == max?"}
    F -- "是" --> G["先投递本条，再自动移除"]
    F -- "否" --> E
    H["同一连接再次发送 CONNECT"] --> I["解析并合并新选项"]
    I --> J["清空该连接旧订阅；verbose 时按新值决定 +OK"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    U(["收到 UNSUB"]) --> P["splitArg：1 个或 2 个参数"]
    P --> A{"参数数量合法?"}
    A -- "否" --> CLOSE["解析错误：关闭连接（无 -ERR）"]
    A -- "是" --> S{"sid 在当前连接的 sids 中?"}
    S -- "否" --> ACK["若 verbose：+OK；连接保持"]
    S -- "是" --> M{"显式 max 存在、>0 且 > delivered?"}
    M -- "是" --> SET["sub.max = max；不修改 trie"]
    M -- "否" --> REM["从 trie、subs、sids 中删除"]
    SET --> ACK
    REM --> ACK
    D(["投递一条匹配消息"]) --> INC["delivered += 1"]
    INC --> LIM{"max > 0 且 delivered >= max?"}
    LIM -- "否" --> NEXT["保留订阅"]
    LIM -- "是" --> SENDREM["帧已入队后 remove_sub"]
    C(["第二次 CONNECT"]) --> J["JSON 解析成功"]
    J --> WAS{"connect_received 已为 true?"}
    WAS -- "是" --> CLEAR["clear_client_subs：全部删除"]
    WAS -- "否" --> STORE
    CLEAR --> STORE["store_options"]
```

边界细节：

- `UNSUB sid`、`UNSUB sid 0`、`UNSUB sid 非数字`、`UNSUB sid 9999999999`（超过上游
  `parseSize` 的 9 位上限）都按立即退订处理。
- `UNSUB sid max` 中 `max <= delivered` 时立即退订；`max > delivered` 时才把 `sub.max`
  改为 `max`。
- 自动退订发生在当前这条消息成功入队之后，因此上限为 2 时接收者恰好收到 2 条。
- SID 在单个连接范围内唯一。已有活动 SID 时，新 `SUB` 被忽略；不会替换旧订阅，也不会新增兴趣。
- 第二次 `CONNECT` 在 JSON 解析成功、认证/协议校验之前清空该连接全部旧订阅；它不会删除其他连接的订阅。

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph STATE["共享状态（锁内）"]
        SID["ClientRecord.sids: sid → sub_id"]
        SUB["State.subs: sub_id → Subscription"]
        TRIE["Sublist 节点中的 sub_id"]
        CNT["Subscription.delivered / max"]
    end
    U["UNSUB 控制行"] --> P["parse_command"]
    P --> L["按 sid 查 sids"]
    L --> SID
    SID --> Q{"设置 max 或删除?"}
    Q -- "设置" --> CNT
    Q -- "删除" --> R["remove_sub"]
    R --> SID
    R --> SUB
    R --> TRIE
    MSG["PUB 匹配结果中的 sub_id"] --> DEL["deliver"]
    DEL --> CNT
    CNT --> LIM{"达到上限?"}
    LIM -- "是" --> R
    C["第二次 CONNECT JSON"] --> CL["clear_client_subs"]
    CL --> R
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant SUB as 订阅者
    participant PUB as 发布者
    participant S as nats-server
    participant SL as Account.sl

    SUB->>S: SUB foo a
    S->>SL: Insert(sub)
    SUB->>S: UNSUB a 2
    S->>S: processUnsub：max=2 > nm=0
    S->>S: sub.max = 2
    S-->>SUB: +OK（若 verbose）
    PUB->>S: PUB foo 1 + 0
    S->>S: deliverMsg：sub.nm=1，投递
    PUB->>S: PUB foo 1 + 1
    S->>S: deliverMsg：sub.nm=2 == max
    S-->>SUB: MSG foo a 1 + 1
    S->>S: defer unsubscribe（保留本条后移除）
    S->>SL: Remove(sub)
    SUB->>S: 第二次 CONNECT（JSON）
    S->>S: 解析成功，非 firstConnect
    S->>SL: clearAccountSubs：RemoveBatch(旧订阅)
    S->>S: 合并新 opts；按 verbose 回 +OK
```

源码位置：

- [`server/client.go` L3623-L3682](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L3623-L3682)：`processUnsub`。
- [`server/client.go` L3565-L3615](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L3565-L3615)：`unsubscribe`。
- [`server/client.go` L3903-L4031](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L3903-L4031)：`deliverMsg` 中 `nm/max` 与自动退订。
- [`server/client.go` L3149-L3238](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L3149-L3238)：`processSubEx` 中 `es := c.subs[sid]` 的重复 SID 不替换语义。
- [`server/client.go` L2459-L2468](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L2459-L2468)：第二次 CONNECT 调用 `clearAccountSubs(false)`。
- [`server/client.go` L6637-L6711](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L6637-L6711)：`clearAccountSubs`。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant SUB as 订阅者 client_task
    participant PUB as 发布者 client_task
    participant S as Mutex<State>
    participant SL as Sublist

    SUB->>S: SUB foo a
    S->>SL: insert(id, "foo", None)
    SUB->>S: UNSUB a 2
    S->>S: sub.max=2（2 > delivered=0）
    SUB->>SUB: verbose → tx.send(+OK)
    PUB->>S: lock; ack 若 verbose; publish("foo", ...)
    S->>S: deliver(sub_a)：delivered=1
    PUB->>S: 下一发布
    S->>S: deliver(sub_a)：delivered=2 == max
    S->>S: 帧已入队；remove_sub(id)
    S->>SL: remove(id, subject, queue)
    S->>S: subs/sids 删除
    SUB->>S: 第二次 CONNECT JSON（先 parse_connect_options）
    S->>S: clear_client_subs(client_id)
    S->>SL: remove 每个旧 sub_id
    S->>S: store_options；若新 verbose=true 则 +OK
```

## 6. 上游到 Rust 的对应与验证

| 规则 | nats-server | nats-rs | 验证 |
|---|---|---|---|
| 1..9 位数字解析 | `util.go:parseSize` | `protocol.rs::parse_size` | 单元 `parse_size_matches_upstream_limits` |
| 立即退订 / 延迟上限 | `processUnsub` 的 `max > sub.nm` 分支 | `client_task` 的 `Command::Unsub` | Rust `unsubscribe_immediate_and_auto_unsubscribe_limits`；差分 S03 |
| 达到上限先投递后移除 | `deliverMsg` 的 `nm == max` + `defer unsubscribe` | `deliver` 先 `tx.send` 再 `remove_sub` | 同一 Rust 测试；差分 S03 观察恰好两条 |
| 重复 SID 忽略 | `es := c.subs[sid]` 后直接 return | `duplicate` 分支只回 +OK | Rust `duplicate_sid_is_ignored_and_second_connect_clears_subscriptions`；差分 S03/S06 |
| 第二次 CONNECT 清空订阅 | `clearAccountSubs(false)` | `State::clear_client_subs` | 同一 Rust 测试；差分 S03 |

**未在当前范围**：连接级 `MaxSubs`、账户级 `MaxSubs`、权限违规、队列权重的跨节点退订传播、
配置重载。
