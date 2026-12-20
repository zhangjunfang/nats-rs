# S28 KV 持续 Watch：初始快照后的实时更新与空闲后交付

**范围**：在 S23 的 KV 初始快照 keys/history/watch 基础上，验证并补齐持续 watch 场景
（服务端复用已实现的 ephemeral push consumer、last_per_subject、ack_policy=none、
headers_only 与剩余数 metadata 路径；本版新增覆盖测试与文档，不改变 KV 存储逻辑）：
- bucket `CFG`、`history=3`、`storage=memory`；
- 在没有任何 key 时打开 `kv.watchall()`：
  - consumer 初始 pending=0 → nats-py 立即收到终止/初始完成标记 `None`；
- 随后连续写入，watcher 在初始快照完成后持续收到实时更新：
  1. `put("a", b"v1")` → rev1，entry `(a, v1, 1, None, delta0)`；
  2. `put("a", b"v2")` → rev2，entry `(a, v2, 2, None, 0)`；
  3. `delete("a")` → rev3，DEL 墓碑 entry `(a, b"", 3, DEL, 0)`；
  4. `put("b", b"bee")` → rev4，entry `(b, bee, 4, None, 0)`；
  5. `put("a", b"v3")` → rev5，entry `(a, v3, 5, None, 0)`；
- **空闲后**：
  - watcher 建立后等待 6 秒（超过 ordered consumer 的 5 秒 idle heartbeat 间隔）；
  - `put("a", b"v4")` → rev6，watcher 仍收到 entry `(a, v4, 6, None, 0)`；
- 关闭 watchall 后重新打开单 key `kv.watch("a")`：
  - nats-py 先收到初始最新值 `(a, v4, 6, None, 0)`；
  - 随后收到初始快照完成标记 `None`（由 metadata.num_pending==0 驱动）；
  - 再 `delete("a")` → rev7，watcher 持续收到 `(a, b"", 7, DEL, 0)`；
- 验证命令：`kv.put/delete/watchall/watch`、`Watcher.updates()/stop()`，差分 10 个归一化事件；
  Rust 单元测试覆盖空初始快照后实时 v1/v2 与 DEL 墓碑推送；nats-py 互操作在参考/候选均通过。

**不包含 / 声明限制**：
- 服务端仍**不发送** flow-control 帧、idle heartbeat 消息、Nats-Last-Consumer/Nats-Consumer-Stalled
  等全部头部；本次 6s 空闲后交付在 nats-py 2.17 上通过，但不保证更长空闲、网络抖动、
  连接重连时的 ordered consumer 保活；
- 不实现 ordered consumer 的断点重置/自动重建/sequence mismatch reset/重连恢复；
- `inactive_threshold` 仅保留配置，不做空闲 consumer 回收；`watch.stop()` 不删除 ephemeral consumer；
- 不执行 KV TTL/max_bytes（KV 消息级）/deny_delete/deny_purge/direct=true 高级/object store；
- 仍缺 file/Raft/集群、max_bytes 高级、MQTT/WebSocket/JWT 等大范围功能。

## 1. 业务流程图

```mermaid
flowchart LR
    A["create_key_value CFG memory history=3（空）"] --> B["watchall() → 初始 None 标记"]
    B --> C["put a=v1 → entry rev1 delta0"]
    C --> D["put a=v2 → entry rev2"]
    D --> E["delete a → DEL entry rev3 value空"]
    E --> F["put b=bee → entry rev4"]
    F --> G["put a=v3 → entry rev5"]
    G --> H["等待 6s（超过 idle heartbeat 5s）后 put a=v4 → entry rev6 仍收到"]
    H --> I["watch(a) → 初始 v4 rev6；再收 None 完成标记"]
    I --> J["delete a → rev7 DEL entry 实时收到"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    W(["watchall()/watch('a')"]) --> SUB["js.subscribe ordered_consumer=True, deliver_policy=last_per_subject, ack_policy=none, flow_control=True, idle_heartbeat=5s"]
    SUB --> EMPTY{"初始 pending==0?"}
    EMPTY -- "是" --> NONE["metadata.num_pending==0 + received0 → watcher 产生 None 初始标记"]
    EMPTY -- "否" --> SNAP["交付当前每 key 最新值（S23）；末条 pending0 → None"]
    NONE --> LIVE["等待外部 put/delete"]
    SNAP --> LIVE
    LIVE --> PUT["js_store_message 保存新消息 → js_push_new_messages(stream)"]
    PUT --> DELIVER["js_push_deliver：匹配 filter/seq>=next_seq；last_per_subject 取最新；ack none 不入 pending；headers_only 空 payload 保留 headers"]
    DELIVER --> META["$JS.ACK... 最后 token=剩余交付数（此处0）；nats-py metadata.delta=0"]
    META --> UPD["Watcher.updates() 返回 Entry(key,value,revision,operation,delta)"]
    UPD --> LIVE
    W --> IDLE["等待6s（>5s heartbeat 间隔）"]
    IDLE --> NEXT["下一次 put 仍走 js_push_new_messages → 交付"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    KV["KV Stream JsStream.messages：a rev1(v1),rev2(v2),rev3(DEL),b rev4(bee),a rev5(v3),a rev6(v4),a rev7(DEL)"] --> PUSH["js_push_deliver：filter + seq>=next_seq"]
    PUSH --> DELIV["deliver_js_message(deliver_subject inbox, 原 subject, $JS.ACK reply, headers, payload)"]
    DELIV --> W["nats-py KeyWatcher._updates 队列"]
    W --> ENTRY["Entry {bucket,key,value,revision=meta.sequence.stream,operation,delta=meta.num_pending}"]
    ACK["$JS.ACK.KV_CFG.<ephemeral>.<deliveries>.<stream_seq>.<consumer_seq>.<timestamp>.<pending=0>"] --> META["Msg.Metadata"]
    META --> ENTRY
    KV --> STATE["JsConsumer：delivered consumer/stream seq 递增；ack_policy none 无 pending/ack_floor0"]
```

口径/差异：

- watcher 初始为暂无 key：consumer `num_pending==0`、订阅收到 0 条，nats-py 在
  `watch()` 内主动放入 `None`，即 `live-initial-none`；
- 之后每次 put/delete 都使 `js_push_new_messages` 调用 `js_push_deliver`，以
  `deliver_subject` 的已订阅 inbox 推送；
- live 更新的 `delta` 均为 0（每次只有一条待交付消息，末条 metadata.num_pending=0）；
- DEL 墓碑 `value` 为 `b""`、`operation="DEL"`，value 文本化为 `""`；
- `watch("a")` 初始交付 v4 rev6，再收到 `None` 初始完成标记（`watch-a-initial-none`）；
  之后 delete 才收到 live DEL（`watch-a-del`）；这与 S23 初始快照完成标记语义一致；
- 长时间空闲仅影响候选是否收到/处理心跳；本场景在 6 秒后写入仍交付，未验证更长空闲/重连。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py KV 客户端
    participant S as nats-server JetStream
    participant M as Stream KV_CFG
    C->>S: create_key_value CFG history=3 memory（空）
    C->>S: CONSUMER.CREATE.KV_CFG ordered（last_per_subject, ack none, flow_control, idle_heartbeat5s）
    S-->>C: ConsumerInfo(ephemeral name)
    C->>S: SUB deliver inbox
    Note over C: consumer num_pending0/received0 → watcher None 初始标记
    C->>S: put a v1 → seq1；put a v2 → seq2；delete a → seq3
    S-->>C: 实时 Entry a/v1/rev1、a/v2/rev2、a/DEL/rev3（delta0）
    C->>S: put b bee → seq4；put a v3 → seq5
    S-->>C: 实时 Entry b/bee/rev4、a/v3/rev5（delta0）
    Note over C,S: 等待 6 秒（> idle heartbeat 5s）
    C->>S: put a v4 → seq6
    S-->>C: 实时 Entry a/v4/rev6（delta0，仍能收到）
    C->>S: watch("a")（新 ordered consumer）
    S-->>C: 初始 Entry a/v4/rev6；随后 num_pending0 → None 完成标记
    C->>S: delete a → seq7
    S-->>C: 实时 Entry a/DEL/rev7（delta0）
```

上游依据：`server/consumer.go` ordered consumer / `last_per_subject` / `ack_policy=none` /
`headers_only` / heartbeat 与 flow-control；
`server/stream.go` 存储新消息后触发 consumer 交付；`server/jetstream_api.go` 的消费/ACK metadata；
nats-py `KeyValue.watch/watchall`、`KeyWatcher.updates`、`Msg.Metadata` 与 `None` 完成标记。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py KV 客户端
    participant P as client_task PUB/SUB
    participant A as publish_client_message/js_store_message
    participant D as js_push_new_messages/js_push_deliver
    participant M as JsStream/JsConsumer
    C->>P: CONSUMER.CREATE.KV_CFG ephemeral ordered（last_per_subject, ack none, idle_heartbeat5s）
    P->>M: 生成 ephemeral_N；保持配置；pending初始0
    C->>P: SUB deliver inbox/PING
    P-->>C: 无初始消息；nats-py 判定 pending0 → None 标记
    C->>P: PUB $KV.CFG.a v1（seq1）
    P->>A: js_store_message 保存 v1；更新 seq/bytes
    P->>D: js_push_new_messages("KV_CFG")
    D->>M: last_per_subject 匹配当前新消息；ack none 不插 pending；pending_token=0
    D-->>C: MSG $KV.CFG.a v1 + $JS.ACK.KV_CFG.ephemeral_N...pending0
    P-->>C: PubAck {stream:KV_CFG,seq:1}
    C->>P: 后续 put v2/delete/DEL/put b/put a v3；sleep6s；put a v4
    loop 每次发布
        P->>A: 存储
        P->>D: 推送到 deliver inbox
        D-->>C: Entry 更新（operation None 或 DEL，delta0）
    end
    C->>P: watch("a") → 新 ephemeral consumer；SUB inbox
    D-->>C: 初始最新 v4；PONG；pending0 → None 标记
    C->>P: delete a
    D-->>C: HMSG KV-Operation:DEL（payload空）→ Entry DEL rev7
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| 空初始快照完成标记 None | ordered consumer pending0 → nats-py None 标记 | 既有 ephemeral ordered 创建/pending0；本次只验证 | `tests/jetstream.rs` 19 个测试；`jetstream_kv_live_watch.py`；`nats_py_jetstream_kv_live_watch.py` |
| live put a v1/v2 → Entry rev1/2 delta0 | stream store 触发 push consumer 交付 | `publish_client_message` → `js_push_new_messages` → `js_push_deliver`（last_per_subject/ack none/pending_token=0） | Rust `kv_ordered_live_watch_receives_updates...` 断言 MSG v1/v2；差分/互操作 5 条 live 更新 |
| delete → DEL 墓碑 value空 operation DEL | stream 保留 headers `KV-Operation:DEL` | `js_push_deliver` 保留 headers/空 payload；push MSG/HMSG；nats-py op=DEL | Rust Hmsg 包含 `KV-Operation: DEL`；差分 `live-del-a`、`watch-a-del`；互操作删除/操作断言 |
| put b bee / put a v3 实时更新 | 同上 | 同上；watchall filter 匹配 b/a；per-subject 保留历史不影响最新 | 差分/互操作 live-b-bee、live-a-v3 |
| 空闲 6s（> idle heartbeat 5s）后 put v4 仍交付 | ordered consumer idle heartbeat/flow-control 保活 | 候选不发送心跳，但观察期内订阅仍有效，js_push_new_messages 正常交付 | 差分 `live-after-idle-a-v4`、互操作 6s 后 put a v4 rev6 断言（参考/候选均 PASS） |
| watch("a") 初始+完成标记+后续 DEL | last_per_subject 初始 v4；None；live DEL | ephemeral consumer 初始触发 v4、pending0；后续 delete js_push delivers DEL | Rust 缺 watch 新 consumer interop；差分/互操作 `watch-a-initial`、`watch-a-initial-none`、`watch-a-del` |
| metadata delta=0 / revision=stream_seq | ACK reply 末 token 剩余数；nats-py delta | 既有 `pending_token=total-index-1`；每批单条 → 0 | 差分/互操作所有 live entries delta0；revision seq1..7 |

**差分结果**：`tests/differential/jetstream_kv_live_watch.py` 共 **10 个归一化事件**：
`live-initial-none`、`live-a-v1`、`live-a-v2`、`live-del-a`、`live-b-bee`、`live-a-v3`、
`live-after-idle-a-v4`、`watch-a-initial`、`watch-a-initial-none`、`watch-a-del`；全部与参考一致。

**互操作**：`nats_py_jetstream_kv_live_watch.py` 在参考与候选均通过：初始 None、live updates
6 条（含 DEL 与 6s 空闲后的 v4）、watch-a initial v4、completion None 与 delete 后 live DEL rev7。
*** End Patch
