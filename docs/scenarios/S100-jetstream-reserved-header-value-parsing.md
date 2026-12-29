# S100 JetStream 保留 header 值解析对齐 `getHeader`/`sliceHeader`

**范围**：v0.465.0。上游依据：`server/client.go` 的
`getHeader(key, hdr)` 调用 `sliceHeader(key, hdr)`：

- `getHeaderKeyIndex(key, hdr)` 用 `bytes.Index` 精确查找 key 字节（大小写敏感）；
  要求 key 前为 CRLF、key 后紧跟 `:`；
- 跳过 key 与 `:` 之后的前导空格（只跳过 `' '` 字节）；
- 从值起点收集到第一个 CRLF，**保留尾随空格**；
- key 不存在返回 nil；空值返回空切片。

该解析用于 `Nats-Expected-Stream`、`Nats-Expected-Last-Sequence`、
`Nats-Expected-Last-Msg-Id`、`Nats-Expected-Last-Subject-Sequence`、
`Nats-Rollup`、`Nats-Msg-Id` 等 JetStream 保留 header。因此：

- 小写 key 如 `nats-expected-stream`/`nats-rollup` 不被官方识别；
- `Nats-Expected-Stream: "S100 "` 的值是带尾随空格的 `"S100 "`，不等于 stream 名
  `S100`，返回 10060；
- `Nats-Expected-Last-Sequence: "1 "` 的 `parseInt64` 遇到空格返回 -1，转换为
  uint64 后为最大值，与真实 seq 不等返回 10071（实际 seq）。

此前 nats-rs 的 `js_header_value` 用 `str::lines().skip(1)`、key 的
`trim().eq_ignore_ascii_case` 和 value 的 `trim()`：既大小写不敏感，又同时去掉
值两端空格，导致上述语义偏差。S100 重写 `js_header_value`：

```rust
let hdr = headers?;
let key = name.as_bytes();
let mut index = header_key_index(hdr, key)? + key.len() + 1;
while index < hdr.len() && hdr[index] == b' ' {
    index += 1;
}
let start = index;
while index < hdr.len() {
    if hdr[index] == b'\r' && index + 1 < hdr.len() && hdr[index + 1] == b'\n' {
        break;
    }
    index += 1;
}
std::str::from_utf8(&hdr[start..index]).ok()
```

`header_key_index` 已是 S94 为 `removeHeaderIfPresent` 实现的 Go
`getHeaderKeyIndex` 镜像（精确 key、CRLF 前导、冒号、相对偏移 `<2` 语义）。
所有调用方（期望 header、rollup、`Nats-Msg-Id`、replay dedup 等）同步获得
该解析语义；`js_rollup_value` 仍在其上做 `to_lowercase`。

| 上游 | nats-rs |
|---|---|
| key 大小写敏感、精确字节、CRLF 前导、紧跟冒号 | `header_key_index(hdr, name.as_bytes())` 同语义；`js_header_value` 不再 `eq_ignore_ascii_case` |
| 只跳过前导 `' '` | 仅 `hdr[index] == b' '` 循环 |
| 值收集到 CRLF，保留尾随空格 | 循环在 `\r\n` 停止，不 `trim()` 值 |
| 未找到 key 返回 nil | 返回 `None`，调用方视为未设置 |
| 空值返回空切片 | 返回 `Some("")`，期望/rollup 调用方过滤空值 |
| 小写保留 header 不被识别 | 精确 key 查找同样不识别 |
| 尾随空格值：期望 stream 名称不匹配 / 数值 parse 失败 | 值保留尾随空格，10060 / 10071 与官方一致 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["S100 allow_rollup memory"] --> B["发布 header nats-expected-stream: OTHER"]
    B --> C["官方/候选忽略小写 key → 接受 seq1"]
    C --> D["发布 Nats-Expected-Stream: \"S100 \" → 400/10060，状态仍 1/1/1"]
    D --> E["发布 Nats-Expected-Last-Sequence: \"1 \" → 400/10071 actual 1，状态仍 1/1/1"]
    E --> F["规范 Nats-Expected-Stream: S100 → 接受 seq2，状态 2/1/2"]
    F --> G["发布 nats-rollup: ALL（allow_rollup）→ 忽略小写 key，无 rollup，接受 seq3"]
    G --> H["最终 messages=3 first_seq=1 last_seq=3"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["原始 header 字节"] --> B["header_key_index 精确 key（大小写敏感、CRLF 前导、紧跟冒号）"]
    B --> C{"找到?"}
    C -- "否" --> D["返回 None → 未设置 header"]
    C -- "是" --> E["index = key 后 +1；跳过前导空格"]
    E --> F["收集到 CRLF，保留尾随空格"]
    F --> G["返回 &str 值"]
    D --> H["调用方：期望 header 忽略 / 数值 absent"]
    G --> I["调用方：expected stream 比较 / parseInt64 / rollup to_lowercase"]
    I --> J["不匹配或解析失败 → 10060/10071/10111 等；匹配则继续存储"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["HPUB header 字节"] --> B["精确搜索保留 key 字节"]
    B --> C["值：跳过前导空格、保留尾随空格"]
    C --> D["Nats-Expected-Stream → 字符串比较"]
    C --> E["Nats-Expected-Last-Sequence → parseInt64-like"]
    C --> F["Nats-Rollup → to_lowercase"]
    D --> G["不匹配 10060"]
    E --> H["非法数字 u64::MAX → 10071 实际 seq"]
    F --> I["sub/all 执行 / 其他 10111"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as async-nats PublishMessage
    participant M as processJetStreamMsgWithBatch
    participant H as getHeader/sliceHeader
    C->>M: nats-expected-stream: OTHER（小写 key）
    M->>H: getHeaderKeyIndex("Nats-Expected-Stream")
    H-->>M: 未找到
    M-->>C: PubAck seq1
    C->>M: Nats-Expected-Stream: "S100 "
    M->>H: 值 "S100 " 保留尾随空格
    M-->>C: error 10060 expected stream does not match
    C->>M: Nats-Expected-Last-Sequence: "1 "
    M->>H: parseInt64("1 ") → -1 → u64::MAX
    M-->>C: error 10071 wrong last sequence: 1
    C->>M: Nats-Expected-Stream: S100
    M-->>C: PubAck seq2
    C->>M: nats-rollup: ALL（小写 key）
    M->>H: getRollup 未找到
    M-->>C: PubAck seq3（未 rollup）
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as async-nats PublishMessage
    participant P as publish_client_message
    participant V as js_header_value
    participant K as header_key_index
    C->>P: nats-expected-stream: OTHER
    P->>V: name="Nats-Expected-Stream"
    V->>K: 精确 key 查找（小写不匹配）
    K-->>V: None
    V-->>P: None → 无期望检查，存储 seq1
    P-->>C: PubAck seq1
    C->>P: Nats-Expected-Stream: "S100 "
    P->>V: 值保留尾随空格 "S100 "
    P-->>C: error 10060
    C->>P: Nats-Expected-Last-Sequence: "1 "
    P->>V: 值保留尾随空格 "1 " → parse u64 失败 → u64::MAX
    P-->>C: error 10071 wrong last sequence: 1
    C->>P: Nats-Expected-Stream: S100
    P-->>C: PubAck seq2
    C->>P: nats-rollup: ALL
    P->>V: js_rollup_value 精确 key 不匹配 → None
    P-->>C: PubAck seq3（无 rollup）
```

## 6. 官方差分与结果

- 新增 websocket 集成
  `jetstream_reserved_header_value_parsing_matches_reference_nats_server`：
  候选加载 `jetstream { store_dir }`，官方进程加载等价配置；双方独立 store 目录。
- 官方 async-nats typed 客户端创建 `S100` memory stream（`allow_rollup=true`）：
  1. `s100.a` + `nats-expected-stream: OTHER`（小写 key）→ 上游忽略，
     接受 seq1；状态 `messages=1 / first_seq=1 / last_seq=1`；
  2. `s100.a` + `Nats-Expected-Stream: "S100 "` → 值保留尾随空格，
     400/10060/"expected stream does not match"，不存储；
  3. `s100.a` + `Nats-Expected-Last-Sequence: "1 "` → parseInt64 非法 → u64
     最大值，400/10071/"wrong last sequence: 1"，不存储；
     状态保持 `1/1/1`；
  4. `s100.a` + `Nats-Expected-Stream: S100`（规范值）→ 接受 seq2；
     状态 `2/1/2`；
  5. `s100.b` + `nats-rollup: ALL`（小写 key）→ 上游不识别（不执行 rollup），
     接受 seq3；最终状态 `messages=3 / first_seq=1 / last_seq=3`。
- **1 个 normalized event** 比较五次发布、三个中间状态与最终状态；候选与官方
  全部一致；候选直接断言小写 key 忽略、尾随空格 10060/10071、规范发布 seq2、
  小写 rollup 不清理且最终 seq3。
- 原生 Windows 全量测试使用全新工作区干净 TEMP/TMP
  `F:\DSH-code\.tmp\native-s103-runtime`，无 WSL/Kiri；结果：Rust
  **503 passed / 0 failed**，lib **75**，WebSocket **66**，参考差分
  **342 passed / 0 failed，981 normalized events**（official async-nats
  **339** + raw/进程 3），100 场景 / 500 图。证据在
  `artifacts/verification/v0.465.0/native-windows/`。
- 本机 fmt/clippy/release 构建通过；release 二进制 `nats-rs 0.465.0`
  （4,273,152 字节）。
- 托管 CI 原生 Windows `main` run 52447013968、标签 `v0.465.0` run
  52447021828 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仅覆盖 typed `PublishMessage` 的 ASCII 小写保留 key（`nats-expected-stream`、
  `nats-rollup`）与 `Nats-Expected-Stream`/`Nats-Expected-Last-Sequence` 尾随
  空格值、规范值；未覆盖前导 tab、多个空格、无 CRLF、重复 header、Unicode/非
  UTF-8 值或畸形 header。
- 同一 `js_header_value` 也用于 `Nats-Msg-Id`、`Nats-Expected-Last-Msg-Id`、
  `Nats-Expected-Last-Subject-Sequence` 及其 override、file dedup 重建等；
  这些调用方语义预期随解析修正改善，但本轮仅对上述五个发布做官方差分。
- 仅单账户 memory stream，未覆盖 sourced/mirror/跨账户/集群提议/atomic batch/
  file 重启/trace；其余 limits、JetStream 业务与 P0/Connz/TLS/JWT/operator/
  多账户/慢消费者缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4
  1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
