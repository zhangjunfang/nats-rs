# S46 自定义 File Stream JSON 快照：失败关闭与后台交付持久化

**范围**：v0.393.0–v0.411.0 的候选实现安全与持久化修复及测试；前四图聚焦
v0.393.0–v0.399.0，写失败退出／重试补充见文末。对象为
`store_dir/jetstream/nats-rs-state-v1.json`，不是官方 `nats-server` filestore。
本文描述本实现已有行为，并明确没有与官方进程对损坏／断电恢复做黑盒差分。

## 1. 业务流程图

```mermaid
flowchart LR
    A["候选启动 --jetstream --store_dir DIR"] --> B{"自定义快照存在?"}
    B -- "不存在(NotFound)" --> E["允许空状态启动"]
    B -- "存在" --> C{"可读取且JSON/version1有效?"}
    C -- "否：IO错误/解码失败/未知版本" --> X["Server::start返回错误<br/>不提供服务、不返回RunningServer"]
    C -- "是" --> D["恢复file streams、序列、consumer投影/pending"]
    D --> R["接受客户端"]
    E --> R
    R --> M{"JetStream变化"}
    M -- "ACK/API/publish" --> S["同步保存自定义快照"]
    M -- "后台TTL/inactive清理" --> S
    M -- "后台到期重投/限速唤醒" --> V{"file交付revision改变?"}
    V -- "否" --> N["本tick不写盘"]
    V -- "是" --> S
    S --> F["更新disk snapshot"]
    F --> M
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["maintenance tick 获得state锁"] --> B["before = js_file_delivery_revision(state)"]
    B --> C["TTL过期、push对到期重投<br/>expire pull waiters、service pull waiters<br/>heartbeats、rate wake、inactive清理"]
    C --> D["after = js_file_delivery_revision(state)"]
    D --> E{"expired 或 inactive_removed<br/>或 after != before?"}
    E -- "否" --> F["释放锁；不重写快照"]
    E -- "是" --> G["persist_file_streams()"]
    G --> H["序列化 PersistedFileState v1"]
    H --> I["写 *.json.tmp；write_all；sync_all"]
    I --> J{"写入/同步成功?"}
    J -- "否" --> K["记录错误；移除临时文件"]
    J -- "是" --> L["rename到state-v1.json"]
    L --> M["Unix: fsync父目录"]
    M --> F
    R["revision组成"] --> R1["file streams各consumer<br/>delivered_consumer_seq之和"]
    R --> R2["pending条目数之和"]
    R --> R3["pending.deliveries之和"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph MEM["候选内存状态"]
      S["JsStream<br/>storage=file, config,messages"]
      C["JsConsumer<br/>delivered seq,pending/deliveries"]
      S --> C
    end
    C --> R["js_file_delivery_revision<br/>交付投影摘要"]
    R --> T["maintenance tick比较before/after"]
    S --> P["persist_file_streams"]
    C --> P
    P --> J["PersistedFileState version1<br/>streams+config+messages<br/>consumers+pending"]
    J --> TMP["nats-rs-state-v1.json.tmp<br/>write_all + sync_all"]
    TMP --> REN["rename → nats-rs-state-v1.json"]
    REN --> LOAD["启动 load_file_streams"]
    LOAD --> S
    LOAD --> C
    T -->|"revision改变"| P
    BAD["损坏JSON/未知版本"] --> FAIL["State::new/Server::start Err<br/>不进入MEM"]
```

## 4. nats-server v2.15.4 时序图（官方机制对照，未在本组差分）

```mermaid
sequenceDiagram
    participant API as 官方 async-nats 客户端
    participant G as nats-server v2.15.4
    participant F as 官方 filestore（消息块/索引/恢复）
    API->>G: JetStream file stream 创建/发布/管理 API
    G->>F: storeMsg：写消息块并记录序列/索引
    F-->>G: 持久化结果
    G-->>API: PubAck / API 响应
    Note over API,G: 进程停止后重新启动同一 store_dir
    G->>F: NewFileStore：扫描/恢复块与索引（含损坏处理）
    F-->>G: 恢复的 stream state
    G-->>API: 重新提供 INFO/API
    Note over API,F: 本实现的 S46 测试未使用官方 filestore，也未与官方损坏/断电恢复做黑盒差分；此处仅列上游机制作对照
```

## 5. nats-rs v0.393.0–v0.411.0 时序图

```mermaid
sequenceDiagram
    participant API as async-nats 官方Rust客户端
    participant K as 候选 nats-rs（公开 Server::start）
    participant D as 自定义JSON快照
    rect rgb(235,245,255)
      Note over API,D: 失败关闭（v0.393–v0.394）
      API->>K: JetStream file stream创建/发布/API
      K->>D: 原子写自定义快照
      Note over K: 重启前将快照写成损坏JSON
      API->>K: Server::start同一store_dir
      K->>D: read + JSON decode + version检查
      D-->>K: IO/解码/版本错误
      K-->>API: Err(InvalidData)；无RunningServer
      Note over K: 改回合法v1快照后允许启动并shutdown
    end
    rect rgb(240,255,240)
      Note over API,D: 后台重投持久化（v0.396–v0.399）
      API->>K: 创建file WorkQueue/EVENTS及durable pull W1或push P1 ack_wait250ms
      API->>K: JetStream publish one
      K->>D: 初次交付状态经publish/API路径保存
      K-->>API: first payload one + ACK reply
      Note over API: 不ACK；pull另发等待请求 / push保持订阅
      K->>K: tick检测ack_wait到期，交付redelivery
      K->>K: before/after revision不同
      K->>D: persist delivered_consumer_seq2/pending deliveries2
      K-->>API: redelivery payload one + 新ACK reply
      Note over API: 不发额外ConsumerInfo（避免其API再保存掩盖）
      API->>K: shutdown
      API->>D: 直接读取断言保存的新投影
      API->>K: Server::start同store_dir真实重启
      API->>K: typed恢复W1/P1并ConsumerInfo
      K-->>API: delivered.consumer_sequence2<br/>ackpending1/redelivered1（对应consumer）
    end
```
### 测试边界与证据

- v0.393.0生产改动：`State::new/load_file_streams -> io::Result`，损坏／未知版本拒绝启动。
- v0.394.0：公开`Server::start`验证传播错误及合法快照可启动。
- v0.396.0生产改动：maintenance tick比较file交付revision，变化时持久化；先失败后修复的pull到等待请求后台重投测试证明旧条件写入delivered seq1，修复后2。
- v0.397.0：pull投影经真实重启恢复API验证。
- v0.398.0：push consumer后台到期重投同样证明旧条件1、修复后2。
- v0.399.0：push投影经真实重启恢复API验证。

### v0.400.0–v0.411.0补充：限速预留、写失败结果与退出刷新

- **v0.400.0 生产修复**：`PersistedFileConsumer`可选默认字段保存限速tokens／refill／bps／wait deadline／reserved kind、seq、deliveries与选中消息本体；dirty摘要纳入限速状态，保证仅选中并等待、尚未交付的tick也持久化。
- **v0.401.0**：真实重启后typed恢复`RATE/R8`并收到保留下来的第二条`b`，恢复投影delivered2／ackpending2／redelivered0。只证明继续交付，不断言墙钟时延严格等于原wait_until。
- **v0.402.0**：移除新rate字段的旧version1快照仍可加载并取默认值；不覆盖未知或未来版本迁移。
- **v0.403.0–v0.404.0**：持久化测试去除固定sleep，轮询原子替换快照直到交付／reserved状态实际落盘；仅测试稳定化，无生产能力改动。
- **v0.405.0 生产修复**：`persist_file_streams -> bool`；编码／目录／创建／写入／sync失败false，rename失败删除`.json.tmp`并false，Unix父目录sync失败false，成功true；未配置store或Memory-only no-op为true。
- **v0.406.0–v0.407.0 生产增强**：失败保留`file_persist_pending`并增加`file_persist_failures/retry_at`，维护tick只在pending且到期时后台重试；延迟100ms×2^(failures−1)上限5s，成功清pending／期限／失败数。显式请求或其他dirty触发仍可立即尝试。
- **v0.408.0**：真实file RETRY写请求因目录占据路径而rename失败仍ACK、日志ERR；清除阻碍后不再API／publish／delivery，只由维护tick自动提交含2条消息的替换快照。去掉pending条件时负控失败5.06s，恢复后通过。
- **v0.409.0–v0.410.0**：仅清理生产诊断中的历史版本号和错误storage支持描述，无持久化行为变化。
- **v0.411.0 生产增强**：RunningServer顶层任务在accept／monitor／maintenance任务全部结束并join后，若`file_persist_pending`为真，再同步尝试一次`persist_file_streams`。真实file SHUT在写失败仍ACK、清除目录阻碍后立即优雅shutdown的测试可读到2条快照且无tmp；禁用退出flush的负控因快照NotFound失败。它仅覆盖优雅关闭前最后一次有限尝试，不保证提交成功，不处理SIGKILL／断电。

**仍未实现**：写失败向ACK／publish／API客户端同步传播、内存回滚、真实磁盘满／断电恢复、官方写失败语义差分；pending／退避仅内存状态不跨重启。
**不是**官方filestore兼容、块/WAL/index/压缩或真实断电一致性证明；不得据此宣称全量1:1或1.0。
