# S03 队列组：每发布每队列组一次投递

**范围**：同一服务器内的普通队列组；相同队列名的多个订阅（即使主题过滤器不同）合并为一个组；
不同队列名各自收到一份；`echo=false` 时跳过发送者并尝试同组下一个候选。跨 route/leaf 的
加权队列选择、隔离叶节点和 Gateway 队列名回执属于上游集群功能，v0.1.0 未实现。

## 1. 业务流程图

```mermaid
flowchart LR
    A["多个工作者订阅同一队列名"] --> B["服务器按队列名合并成员"]
    C["发布一条消息"] --> D["匹配出普通订阅与队列组"]
    B --> D
    D --> E["每个队列组选一个成员"]
    E --> F["该成员执行一次业务"]
    D --> G["其他队列组独立选一个成员"]
    G --> H["各组互不抢占"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    P(["匹配完成 MatchResult"]) --> Q{"result.qsubs 中还有组?"}
    Q -- "否" --> END["投递结束"]
    Q -- "是" --> G["取当前组 IDs"]
    G --> R["随机起点 start = random(0..len)"]
    R --> I["offset = 0"]
    I --> C{"offset < len?"}
    C -- "否" --> Q
    C -- "是" --> IDX["index = (start + offset) % len"]
    IDX --> EX{"订阅仍存在?"}
    EX -- "否" --> N["offset += 1"] --> C
    EX -- "是" --> ECHO{"target == sender 且 echo=false?"}
    ECHO -- "是" --> N
    ECHO -- "否" --> SEND["构造帧并 tx.send"]
    SEND --> OK{"入队成功?"}
    OK -- "否（接收端已关闭）" --> N
    OK -- "是" --> COUNT["delivered += 1；若达 max 则移除订阅"]
    COUNT --> DONE["本组完成，不再尝试其他成员"]
    DONE --> Q
```

队列组的成员集合来自所有匹配过滤器：例如 `SUB jobs.* workers` 与
`SUB jobs.run workers` 同时命中 `jobs.run` 时，这两条订阅属于同一个 `workers` 组，
一次发布只向它们中的一条投递。

## 3. 数据流程图

```mermaid
flowchart LR
    S1["订阅 A：jobs.* / queue=workers"] --> TRIE["Sublist 的 psubs / qsubs"]
    S2["订阅 B：jobs.run / queue=workers"] --> TRIE
    S3["订阅 C：jobs.run / queue=other"] --> TRIE
    P["PUB jobs.run"] --> M["match_subject"]
    TRIE --> M
    M --> R1["workers 组 ID 列表"]
    M --> R2["other 组 ID 列表"]
    R1 --> PICK1["随机起点 + echo 过滤 + 首个成功投递"]
    R2 --> PICK2["随机起点 + echo 过滤 + 首个成功投递"]
    PICK1 --> F1["workers 成员之一收到一份"]
    PICK2 --> F2["other 成员收到一份"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant P as 发布者
    participant S as nats-server
    participant SL as Sublist
    participant WA as 工作者 A
    participant WB as 工作者 B

    WA->>S: SUB jobs.* workers a1
    WB->>S: SUB jobs.run workers b1
    P->>S: PUB jobs.run 5 + job-01
    S->>SL: Match("jobs.run")
    SL-->>S: qsubs 按 queue 名分组<br/>workers: [a1,b1]
    S->>S: weightedQSubIndex / 随机起点
    alt 选中 A
        S->>WA: MSG jobs.run a1 6
        Note over S,WB: B 不收到本次消息
    else 选中 B
        S->>WB: MSG jobs.run b1 6
        Note over S,WA: A 不收到本次消息
    end
```

源码位置：

- [`server/sublist.go` L426-L460](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/sublist.go#L426-L460)：`qsubs` 以队列名为键存储。
- [`server/sublist.go` L820-L852](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/sublist.go#L820-L852)：匹配结果按队列组归并。
- [`server/sublist.go` L773-L796](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/sublist.go#L773-L796)：随机起点/加权选择。
- [`server/client.go` L5773-L5997](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L5773-L5997)：`processMsgResults` 队列组循环。
- [`server/client.go` L3903-L3933](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L3903-L3933)：`deliverMsg` 的 echo 拒绝。
- [`server/client.go` L3994-L4031](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L3994-L4031)：投递计数与自动退订。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant P as 发布者 client_task
    participant S as Mutex<State>
    participant SL as Sublist
    participant A as worker_a ClientShared
    participant B as worker_b ClientShared

    A->>S: SUB jobs.* workers a1
    B->>S: SUB jobs.run workers b1
    P->>S: lock; PUB jobs.run
    P->>P: 若 verbose：+OK 入队（先于投递）
    S->>SL: match_subject("jobs.run")
    SL-->>S: qsubs[workers] = [a1, b1]
    S->>S: fastrand::usize(..2)
    alt 起点选 A
        S->>A: tx.send(MSG jobs.run a1 6)
    else 起点选 B
        S->>B: tx.send(MSG jobs.run b1 6)
    end
    Note over S: 成功投递后 break；unlock
```

## 6. 上游到 Rust 的对应与验证

| 规则 | nats-server | nats-rs | 验证 |
|---|---|---|---|
| 队列名分组，不按过滤器重复投递 | `matchLevel` 合并 `n.qsubs` | `Collector::add_node` 按队列名合并 | `queue_group_is_merged_across_matching_filters`；差分 S06 |
| 本地随机选一个成员 | `rand.Uint64N` / `weightedQSubIndex` | `fastrand::usize(..len)` 后循环尝试 | 差分 S06 只比较不变量，不比较随机成员 |
| echo:false 时同组继续尝试 | `deliverMsg` 返回 false 后循环 `sindex+i` | `continue` 到下一个 offset | Rust `echo_false_skips_sender_for_plain_and_queue_delivery` |
| 每发布每组一次 | 成功投递后 `break` | `deliver` 成功后 `break` | Rust 60 条；差分 S06：60 发布 = 60 worker 投递、60 other 投递 |

**说明**：随机成员选择使上游与 Rust、不同运行之间的逐客户端 transcript 不相同，因此差分脚本
对队列场景只比较汇总不变量；逐帧比较由 S01/S02/S04/S05 的确定性场景覆盖。

**未在当前范围**：route/leaf 队列权重、远端优先/本地回退、Gateway 的 queue-name filter、
跨节点 exactly-once 队列语义。
