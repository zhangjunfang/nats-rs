# S72 Connz RTT 测量与 sort=rtt

**范围**：v0.437.0。上游依据：`server/client.go` 在 CLIENT 完成 CONNECT 时用
`computeRTT(c.start)` 估算初始 RTT；`sendPing` 记录 `rttStart` 并发送 PING，
`processPong` 用 `computeRTT(c.rttStart)` 更新 `c.rtt`。`processPingTimer` 在
`rtt == 0` 或距离上次 RTT 测量超过 `DEFAULT_RTT_MEASUREMENT_INTERVAL`（1 小时）
时安排 RTT 测量；`sendRTTPingLocked` 在收到首个客户端 PONG 或连接超过 2 秒后
允许发送 PING。`server/monitor.go` 的 `getRTT` 在 `rtt == 0` 且客户端
`lang` 非空时可触发一次测量；非零 RTT 在 1µs–1ms 区间截断到微秒，否则截断到
纳秒，并以 Go `time.Duration.String()` 写入 `ConnInfo.rtt`。`sort=rtt` 使用真实
RTT 降序并以 cid 作为平局顺序；关闭连接环形记录也保存 `fill` 得到的 RTT。

候选实现：`ClientShared` 新增 `rtt_nanos: AtomicU64` 与
`rtt_start: Mutex<Option<Instant>>`；CONNECT 成功时用连接接受至今的耗时写入
初始 RTT，keepalive 发送 PING 前记录 `rtt_start`，收到 PONG 时按经过时间更新。
开放和关闭 `/connz` 都通过 `format_go_duration` 输出 `rtt` 字段，并填充
`ConnzEntry.rtt_nanos` 供 `sort=rtt` 降序使用；关闭记录在 finalize 时快照 RTT。
尚未实现 `getRTT` 对零 RTT 的按需补发 PING、1 小时周期触发的精确计时或
account/JWT 相关字段。

## 1. 业务流程图

```mermaid
flowchart LR
    A["客户端 CONNECT"] --> B["服务端记录初始 RTT"]
    B --> C["服务端发送 PING"]
    C --> D["快速客户端立即 PONG"]
    C --> E["慢速客户端延迟 120ms 后 PONG"]
    D --> F["RTT ≈ 亚毫秒"]
    E --> G["RTT ≈ 120ms"]
    F --> H["/connz?sort=rtt 降序"]
    G --> H
    H --> I["慢客户端在 fast 之前"]
    I --> J["关闭连接后 /connz?state=closed 仍保留 RTT"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["CONNECT 成功"] --> B["rtt_nanos = now - start_instant"]
    C["keepalive 到期发送 PING"] --> D["rtt_start = now"]
    E["收到 PONG"] --> F{"rtt_start 存在?"}
    F -- "是" --> G["rtt_nanos = now - rtt_start"]
    F -- "否" --> H["保留现有 RTT"]
    G --> I["connz_open_entry rtt 字符串"]
    H --> I
    B --> I
    I --> J["ConnzEntry.rtt_nanos"]
    J --> K["sort=rtt 降序，cid 平局"]
    B --> L["finalize 快照 ClosedClientRecord.rtt_nanos"]
    L --> M["connz_closed_entry rtt 字符串"]
    M --> K
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["ClientShared.rtt_start"] --> B["PONG 时计算经过时间"]
    C["CONNECT 时 start_instant 耗时"] --> D["ClientShared.rtt_nanos"]
    B --> D
    D --> E["/connz rtt: format_go_duration"]
    D --> F["ConnzEntry.rtt_nanos"]
    F --> G["sort=rtt 降序"]
    D --> H["ClosedClientRecord.rtt_nanos"]
    H --> I["closed /connz rtt 字符串"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant F as 快速 TCP 客户端
    participant S as nats-server v2.15.4
    participant L as 慢速 TCP 客户端
    participant M as /connz
    F->>S: CONNECT s72-fast
    L->>S: CONNECT s72-slow
    S->>S: processConnect 设置初始 RTT
    S->>F: PING
    F->>S: PONG
    S->>S: processPong 设置快速 RTT
    S->>L: PING
    L->>S: 延迟 120ms 后 PONG
    S->>S: processPong 设置慢速 RTT
    M->>S: GET /connz?auth=1&sort=rtt
    S-->>M: 慢速 RTT 大于快速，slow 在前
    M->>S: 两客户端关闭后 GET /connz?state=closed&sort=rtt
    S-->>M: 关闭记录仍带 RTT 且 slow 在前
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant F as 快速 TCP 客户端
    participant S as nats-rs
    participant L as 慢速 TCP 客户端
    participant M as /connz
    F->>S: CONNECT s72-fast
    L->>S: CONNECT s72-slow
    S->>S: mark_connect_rtt 写入初始 rtt_nanos
    S->>F: PING（mark_rtt_ping）
    F->>S: PONG
    S->>S: record_rtt_pong 更新快速 RTT
    S->>L: PING（mark_rtt_ping）
    L->>S: 延迟 120ms 后 PONG
    S->>S: record_rtt_pong 更新慢速 RTT
    M->>S: GET /connz?auth=1&sort=rtt
    S-->>M: rtt 字符串非零，slow 在前
    M->>S: 两客户端关闭后 GET /connz?state=closed&sort=rtt
    S-->>M: 关闭快照保留 rtt 且 slow 在前
```

## 6. 官方差分与结果

- 新增 1 个 websocket 集成测试
  `connz_rtt_and_scalar_sort_match_reference_nats_server`。
- 配置 `ping_interval: "200ms"`，两个原生 TCP 客户端以 `s72-fast`/`s72-slow`
  连接；`s72-fast` 立即回应服务端 PING，`s72-slow` 延迟 120ms 回应 PONG。
  等待至少两轮 PING/PONG 后，候选与官方均产生 `slow > fast` 的 RTT。
- 4 个 normalized events：初始 `/connz?auth=1` 无本轮连接、
  `/connz?auth=1&sort=rtt` 顺序为 `s72-slow`/`s72-fast` 且 RTT 均为非零字符串、
  `/connz?auth=1&sort=cid` 顺序为 `s72-fast`/`s72-slow` 且 RTT 均存在、
  两客户端关闭后的 `/connz?state=closed&auth=1&sort=rtt` 仍按 RTT 降序且
  关闭记录带 RTT。参考端启动探测留下的额外 Read Error 记录被按 `s72-*` 名称
  归一化排除。
- 新增 lib 单测 `server::tests::go_duration_formatting_matches_rtt_units`，覆盖
  `0s`、`ns`、`µs`（含三位小数）、`ms`（含六位小数）、秒/毫秒截断、
  `1.5s`、`1.23456789s`、`1m0s` 与 `1h2m3s`。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s468-runtime`，无 WSL/Kiri；结果：Rust
  **468 passed / 0 failed**，lib **68**，WebSocket **38**，参考差分
  **314 passed / 0 failed，912 normalized events**，72 场景 / 360 图。证据在
  `artifacts/verification/v0.437.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.437.0`
  （4,239,872 字节）。

## 7. 边界

- RTT 测量只在 TCP/WebSocket 客户端路径上验证；未对 TLS/WebSocket 或路由等
  其他连接类型做独立 RTT 差分。
- 初始 RTT 使用候选 `start_instant` 到 CONNECT 完成的耗时，未实现 upstream
  `getRTT` 在 `rtt == 0` 且 `lang` 非空时按需补发 PING；也未实现
  `DEFAULT_RTT_MEASUREMENT_INTERVAL` 的 1 小时精确重测条件。
- 只实现 RTT 字段和 `sort=rtt`；未实现 `name_tag`、`account`、`mqtt_client`、
  `filter_subject`、`$SYS` 事件等其余 Connz 字段；TLS peer cert 详情后续由 S73 补齐。
- 关闭快照只保存最后一次 RTT；未对 RTT 字符串在不同平台/时钟下的精确数值做
  字节级比较，官方差分只比较字段存在、非零与排序。
- S72 时未实现 slow consumer stall gate、account slow stats 等其他 P0；默认 CLIENT
  plain psub stall gate 后续由 S75 补齐，account slow stats 等其余 P0 仍未完成；
  **1.0 未达到，多语言矩阵、集中重构、性能 A/B 后置门禁不启动**。
