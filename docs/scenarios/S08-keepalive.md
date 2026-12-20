# S08 服务端心跳：PING、PONG 清除与 Stale Connection

**范围**：已成功 `CONNECT` 的普通客户端；服务端定时 `PING`；客户端 `PONG` 清除 outstanding 计数并保持连接；
连续未响应达到 `ping_max` 后发送 `-ERR 'Stale Connection'` 并关闭；客户端活动推迟心跳；
配置键 `ping_interval`（Go duration 字符串或整数秒）与 `ping_max`。
不包含 route/leaf/gateway 的心跳调优、WebSocket 配置、TLS first、每小时 RTT 重测和
上游 `DisableShortFirstPing` 选项。

## 1. 业务流程图

```mermaid
flowchart LR
    A["客户端完成 CONNECT"] --> B["服务器启动首个心跳计时器"]
    B --> C["到期且连接需要探测"]
    C --> D["服务器发送 PING"]
    D --> E{"客户端在下一个周期前回复 PONG?"}
    E -- "是" --> F["outstanding 清零；连接保持可用"]
    F --> C
    E -- "否" --> G{"继续到期后 outstanding+1 超过 ping_max?"}
    G -- "否" --> D
    G -- "是" --> H["发送 -ERR 'Stale Connection' 并关闭"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A(["CONNECT 认证/协议校验成功"]) --> B["启动 keepalive_task：first=true"]
    B --> C["base = first ? min(ping_interval, 2s) : ping_interval"]
    C --> D["delay = base + random(0, base/5)（仅首次）"]
    D --> E["sleep(delay)"]
    E --> F["now = Instant::now；读取 last_in"]
    F --> G["need_rtt = !rtt_known"]
    G --> H{"now - last_in < ping_interval 且 !need_rtt?"}
    H -- "是" --> C
    H -- "否" --> I{"ping_out + 1 > ping_max?"}
    I -- "是" --> J["send_error('Stale Connection')；signal session_close"]
    I -- "否" --> K["ping_out += 1；发送 PING"]
    K --> C
    L(["收到客户端 PONG"]) --> M["ping_out=0；rtt_known=true"]
    N(["收到 PING/SUB/UNSUB/PUB/HPUB"]) --> O["last_in=now"]
```

数据语义：

- `ping_interval` 是“允许无活动的时间”；只要读取到 PUB/SUB/UNSUB/PING/HPUB 等活动，下一次到期的 PING 可以推迟。
- `ping_out` 是已经发出而未收到 PONG 的 PING 数。`PONG` 清零；超限判定为
  `outstanding + 1 > max_pings_out`，因此 `ping_max=2` 时会实际发送 2 个未响应 PING，
  第三个到期点发送 `Stale Connection`。
- 首次计时器取 `min(PingInterval, firstClientPingInterval=2s)`，再加 `0..base/5` 的随机偏移，
  与上游 `setFirstPingTimer` 一致。
- 每次成功 `CONNECT` 会重启 keepalive 的首个计时器（已认证后的第二次 CONNECT 也如此）。

## 3. 数据流程图

```mermaid
flowchart LR
    subgraph CONFIG["配置输入"]
        C1["ping_interval: &quot;120ms&quot; → Duration"]
        C2["ping_max: 2 → max_pings_out"]
    end
    C1 --> T["keepalive_task 的 delay"]
    C2 --> LIM["outstanding+1 > max_pings_out ?"]
    ACT["客户端活动"] --> LAST["ClientShared.last_in"]
    LAST --> IDLE["空闲判定"]
    LAST --> SEND["发送 PING"]
    SEND --> OUT["ClientShared.ping_out（AtomicUsize）"]
    PONG["客户端 PONG"] --> RESET["ping_out=0；rtt_known=true"]
    OUT --> LIM
    LIM -- "超过" --> ERR["mpsc 入队 -ERR 'Stale Connection'"]
    ERR --> CLOSE["session_close watch=true"]
    CLOSE --> CLEAN["读循环退出；取消 keepalive；清理订阅"]
```

配置示例：

```text
host: "127.0.0.1"
port: 14222
server_name: "keepalive-demo"
ping_interval: "120ms"
ping_max: 2
```

`ping_interval` 未加引号且为整数时按秒解释（与上游 `parseDuration` 的兼容分支一致）；
引号内支持整数 `ns/us/µs/ms/s/m/h` 组合。v0.2.0 配置文件解析器只接受标量子集，遇到块或其他键会报错。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant S as nats-server
    participant T as ping timer

    C->>S: CONNECT（认证成功）
    S->>T: setFirstPingTimer：min(interval,2s)+随机(0..20%)
    T->>T: processPingTimer
    alt 空闲且需探测
        T->>S: 检查 c.ping.out+1 > maxPingsOut
        S-->>C: PING
        S->>S: c.ping.out++
    end
    C->>S: PONG
    S->>S: processPong：c.ping.out=0；rtt=computeRTT
    Note over C,S: 正常客户端持续回复 PONG，连接保持
    T->>S: 再次到期且 PONG 缺失
    S->>S: ping.out+1 超过 max
    S-->>C: -ERR 'Stale Connection'
    S->>S: closeConnection(StaleConnection)
```

源码位置：

- [`server/const.go` L124-L128](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/const.go#L124-L128)：默认 2 分钟、最多 2 个 outstanding PING。
- [`server/server.go` L57-L60](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/server.go#L57-L60)：`firstClientPingInterval=2s`。
- [`server/client.go` L6174-L6243](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L6174-L6243)：`processPingTimer`。
- [`server/client.go` L2791-L2799](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L2791-L2799)：`sendPing` 增加 `ping.out`。
- [`server/client.go` L2901-L2936](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L2901-L2936)：`processPong` 清零。
- [`server/client.go` L7374-L7418](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L7374-L7418)：`setFirstPingTimer`。
- [`server/client.go` L6280-L6309](https://github.com/nats-io/nats-server/blob/0045630c9d65e23d6173642b071d4c5d78d0de87/server/client.go#L6280-L6309)：`setPingTimer` / `clearPingTimer`。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as 客户端
    participant T as client_task
    participant K as keepalive_task
    participant W as write_loop

    C->>T: CONNECT 成功
    T->>K: spawn(interval, max_out)
    loop 每个计时周期
        K->>K: sleep(首次带 <=20% 随机)
        K->>K: 读 last_in / rtt_known
        alt 空闲且需探测
            K->>K: outstanding = ping_out.load
            alt outstanding+1 > max_pings_out
                K->>W: send_error("Stale Connection")
                K->>T: session_close_tx=true
                T->>T: break；abort keepalive；cleanup
            else 可发送
                K->>K: ping_out += 1
                K->>W: PING
            end
        end
    end
    C->>T: PONG
    T->>T: ping_out=0；rtt_known=true
    Note over C,T: 已认证且连接保持，客户端 PING 仍得到 PONG
```

## 6. 上游到 Rust 的对应与验证

| 规则 | nats-server | nats-rs | 验证 |
|---|---|---|---|
| 首个心跳上限 2s 加随机 20% | `setFirstPingTimer` | `keepalive_task` 的 `first` 分支 | 差分 S08 stale 顺序；nats-py govern. 40ms 配置实际运行 |
| 后续按 `PingInterval` | `setPingTimer` | `keepalive_task` 循环 | 同一 |
| 无响应计数与阈值 | `ping.out` + `maxPingsOut` | `ClientShared.ping_out` + `max_pings_out` | Rust `missing_pongs_trigger_stale_connection_after_max_outstanding`；差分 S08 |
| PONG 清零 | `processPong` | `Command::Pong` 分支 | Rust `pongs_clear_outstanding_pings_and_keep_connection_usable`；nats-py 保持连接 |
| 活动可推迟 PING | `lastIn`、`needRTT` | `last_in`、`rtt_known`、`touch_activity` | 代码追踪；本版本未对同毫秒边界做独立差分 |
| Stale 错误 | `errProto` + `closeConnection` | `send_error("Stale Connection")` + session close | 差分 S08：`["ping"], ["ping"], ["err","Stale Connection"], ["eof"]`（7 事件） |

**未在当前范围**：每小时重新测 RTT、`DisableShortFirstPing`、集群/叶子/Gateway/WebSocket
专用 ping 配置、异步 RTT 测量触发条件的所有上游细节。
