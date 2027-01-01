# S211 JetStream STREAM.CREATE first_seq 初始序列与 UPDATE 配置归一化

**范围**：v0.574.0。上游 `StreamConfig.FirstSeq`（JSON `first_seq`，`uint64`，`omitempty`）在 CREATE 时用于初始化空 store 的起始序列：首条发布从 `first_seq` 开始，而非总是 1；UPDATE 只更新配置，不重置已有 store 状态。候选此前保存 `first_seq` 配置字段，但 CREATE 始终把 `first_seq/last_seq/next_seq` 初始化为 `0/0/1`，显式 0 仍保留在配置响应中，UPDATE 也保留旧 `first_seq`。

- **上游依据**：
  - `server/stream.go` `StreamConfig.FirstSeq uint64 json:"first_seq,omitempty"`；`checkStreamCfgLocked` 仅在 mirror 且 `FirstSeq > 0` 时返回 `400/10143` `stream mirrors can not have first sequence configured`（S170 已覆盖），普通 stream 与 sources 允许。
  - `server/memstore.go` `NewMemStoreWithConfig`：`cfg.FirstSeq > 0` 时调用 `purge(cfg.FirstSeq)`；空 store 得到 `FirstSeq=N`、`LastSeq=N-1`、`Msgs=0`，下一次 `storeRawMsg` 使用 `LastSeq+1 = N`。`server/filestore.go` 对新建 file store 同样在 `cfg.FirstSeq > 0` 时 `purge(cfg.FirstSeq)`。
  - JSON `omitempty`：`first_seq: 0` 或缺省时 CREATE/UPDATE/INFO 的 config 不包含该键；`first_seq: N > 0` 时保留并与 `state.first_seq` 一致（刚创建的空 stream 为 `last_seq=N-1`）。
  - UPDATE：请求缺省 `first_seq` 时为 0；`checkStreamCfg` 与 `configUpdateCheck` 不会把新 `FirstSeq` 应用到既有 store，`mset.update` 只更新 `mset.cfg`。因此 UPDATE 省略或显式 0 后响应 config 省略 `first_seq`，但 state 及后续发布序号保持原值；UPDATE 显式 `first_seq=500` 只把配置改为 500，既有 state 仍从 100 开始且下一条仍按原 `last_seq+1` 发布。
  - `first_seq` 的标量类型/负值/溢出解码错误已由 S157 覆盖；S211 覆盖合法正值的运行语义。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - `js_parse_create` 在元数据与返回前移除 `first_seq` 为 null 或 0 的键；非零值保留在配置中。
  - STREAM.CREATE handler 在构造 `JsStream` 前读取最终 `first_seq`：`N > 0` → `first_seq=N`、`last_seq=N-1`、`next_seq=N`；否则保持 `first_seq=0`、`last_seq=0`、`next_seq=1`。这条路径对 memory 与 file（候选自定义快照）共用，首条发布与 `js_state` 投影自然从 N 开始。
  - UPDATE 将 `first_seq` 加入省略时清除的旧可选字段列表，并在合并后移除 null/0 键；非零请求值仅写入 config，不触碰既有 `first_seq/last_seq/next_seq` 状态。
  - 未改 mirror 的 first_seq 拒绝（S170）与 first_seq 类型校验（S157）。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_first_seq_initial_sequence_matches_reference_nats_server`（S211，1 normalized event）：
  - `S211A` memory `first_seq=100`：CREATE 与 INFO before；发布 one、two 的 ack seq 为 100、101；UPDATE 省略 first_seq 后响应/INFO config 不含该键，但 state 仍 first=100/last=101，发布 three 得 seq=102；UPDATE 显式 `first_seq=500` 后 config=500、state 仍 100/102，发布 four 得 seq=103，最终 INFO。
  - `S211B` memory 显式 `first_seq=0`：CREATE 的 config 不含 first_seq、state 为 0/0/0；发布 seq=1 后 state 为 first=1/last=1。
  - `S211C` memory `first_seq=1`：CREATE config=1、state first=1/last=0；发布 seq=1 后 state first=1/last=1。
  - `S211F` file `first_seq=50`：CREATE config=50、state first=50/last=49；发布 one、two 得 seq=50、51，INFO after 保留 state 50/51 与 bytes。
  - 投影比较 create/update 响应、INFO 的 config first_seq（值与存在性）及 state messages/bytes/first_seq/last_seq；发布探针比较 ack stream/seq/error。
- **结果与敏感性**：修复前 22 个事件键差异：S211A 的 `a_create`、`a_info_before`、`a_pub1`–`a_pub4`、`a_info_two`、`a_update_omit`、`a_info_after_omit`、`a_update_500`、`a_info_after_500`、`a_info_final`；S211B 的 `b_create_zero`、`b_info_zero`、`b_info_after`；S211C 的 `c_create_one`、`c_info_before`；S211F 的 `f_create`、`f_info_before`、`f_pub1`、`f_pub2`、`f_info_after`。`b_pub1`、`c_pub1`、`c_info_after` 在修复前已匹配（seq=1 的边界）。用 `HEAD`（v0.573.0）源码重跑重现同样 22 个差异；恢复后 S211 与 57 项 `stream_` 测试（含 S157、S158、S159、S170、S209、S210）通过。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory/file stream 配置与发布 API，无真实 file 重启恢复验证、无消费者/交付、无镜像/源运行期；未覆盖 first_seq 文件快照重启、first_seq 与 sources 实际复制起始、UPDATE 同时改 first_seq 与 max_age/其他时间字段的顺序、first_seq 与其他类型错误混合的首错、cluster/leaf/gateway、typed async-nats 完整 StreamConfig 路径；其余 JetStream 与 P0/Connz/TLS/JWT/operator/多账户缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：CREATE 的 `first_seq` 现与上游空 store 初始化语义一致，首次发布从 N 开始；UPDATE 的 first_seq 配置省略/显式值归一化与状态保持独立且一致；修复前 22 个差异，回退 v0.573.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.CREATE first_seq=N"] --> B["checkStreamCfg：普通流允许，mirror N>0 拒绝"]
    B --> C["初始化空 store"]
    C --> D{"N > 0 ？"}
    D -- "是" --> E["first_seq=N，last_seq=N-1，next_seq=N"]
    D -- "否" --> F["first_seq=0，last_seq=0，next_seq=1"]
    E --> G["响应/INFO config 保留 first_seq=N"]
    F --> H["响应/INFO config 省略 first_seq"]
    G --> I["首条发布 seq=N，之后 N+1"]
    H --> J["首条发布 seq=1"]
    I --> K["STREAM.UPDATE first_seq=0/省略：只清配置，不改 state"]
    K --> L["后续发布仍按原 last_seq+1"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_create 返回 config"] --> B{"first_seq 为 null 或 0？"}
    B -- "是" --> C["移除 first_seq 键"]
    B -- "否" --> D["保留 first_seq=N"]
    C --> E["CREATE handler 读 initial_first_seq=0"]
    D --> F["CREATE handler 读 initial_first_seq=N"]
    E --> G["JsStream first=0,last=0,next=1"]
    F --> H["JsStream first=N,last=N-1,next=N"]
    G --> I["STREAM.INFO state"]
    H --> I
    I --> J["STREAM.UPDATE 合并配置"]
    J --> K["提前清除旧 first_seq，合并请求值，再移除 null/0"]
    K --> L{"请求显式 N>0？"}
    L -- "是" --> M["config first_seq=N；state 不变"]
    L -- "否" --> N["config 无 first_seq；state 不变"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["CREATE 请求 first_seq=N"] --> B["StreamConfig.first_seq"]
    B --> C["空 store 初始化：first=N，last=N-1，next=N"]
    C --> D["STREAM.INFO config"]
    C --> E["STREAM.INFO state"]
    C --> F["发布 ack seq"]
    G["UPDATE 请求 first_seq=0/省略/N"] --> H["仅更新 StreamConfig"]
    H --> D
    I["已存在 store 状态"] --> E
    I --> F
    H -. "不重置" .-> I
    J["显式 first_seq=0"] --> K["config omitempty 省略"]
    K --> D
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant K as checkStreamCfg
    participant M as memStore/fileStore
    C->>S: STREAM.CREATE S211A memory first_seq=100
    S->>K: 配置检查（普通流允许 first_seq）
    S->>M: purge(100) 初始化空 store
    M-->>S: first=100 last=99 next=100
    S-->>C: create_response config first_seq=100 state 100/99
    C->>S: PUBLISH s211a.one
    M-->>S: seq=100
    S-->>C: ack seq=100
    C->>S: STREAM.UPDATE S211A 省略 first_seq
    S-->>C: update_response config 无 first_seq state 100/100
    C->>S: PUBLISH s211a.three
    S-->>C: ack seq=102
    C->>S: STREAM.CREATE S211B first_seq=0
    S-->>C: config 无 first_seq state 0/0
    C->>S: STREAM.CREATE S211F file first_seq=50
    S->>M: file store purge(50)
    S-->>C: state first=50 last=49
    C->>S: PUBLISH s211f.one
    S-->>C: ack seq=50
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.574.0
    participant P as js_parse_create / JsStream 初始化
    participant M as State
    C->>S: STREAM.CREATE S211A memory first_seq=100
    S->>P: 校验并保留 first_seq=100
    P->>M: JsStream first=100 last=99 next=100
    S-->>C: create_response config first_seq=100 state 100/99
    C->>S: PUBLISH s211a.one
    M-->>S: seq=100
    S-->>C: ack seq=100
    C->>S: STREAM.UPDATE S211A 省略 first_seq
    S->>P: 清除旧 first_seq，合并请求
    P-->>S: config 无 first_seq；state 不变
    S-->>C: update_response config 无 first_seq state 100/100
    C->>S: PUBLISH s211a.three
    S-->>C: ack seq=102
    C->>S: STREAM.CREATE S211B first_seq=0
    P-->>S: 移除 first_seq 键，first=0 last=0 next=1
    S-->>C: config 无 first_seq state 0/0
    C->>S: STREAM.CREATE S211F file first_seq=50
    P->>M: 文件流 first=50 last=49 next=50
    S-->>C: state first=50 last=49
    C->>S: PUBLISH s211f.one
    S-->>C: ack seq=50
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `memStore.NewMemStoreWithConfig` / `fileStore` 的 `FirstSeq > 0` purge | STREAM.CREATE handler 初始化 `JsStream` | N>0：first=N,last=N-1,next=N；否则 0/0/1 |
| `StreamConfig.FirstSeq` JSON `omitempty` | `js_parse_create` 与 UPDATE 合并后清理 | 显式/缺省 0 不写入 config 响应 |
| `mset.update` 只替换 cfg | UPDATE 分支 | first_seq 配置变更不重置 state 与后续发布序号 |
| `checkStreamCfgLocked` mirror first_seq 拒绝 | S170 已有校验 | mirror N>0 → 400/10143；本场景未改 |
| store 首次发布 `LastSeq+1` | 发布路径 `next_seq` | ack seq 从配置 N 开始 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.574.0。
- **覆盖**：S211A memory first_seq=100 的 CREATE/INFO/发布/UPDATE 省略/UPDATE 500/后续发布；S211B 显式 0；S211C first_seq=1；S211F file first_seq=50 的 CREATE/INFO/发布。
- **未覆盖**：见上方边界；尤其不宣称 first_seq 文件重启、sources 复制起始、消费者起始位置或 UPDATE 多字段首错顺序已完成。
- **托管CI核验**：v0.574.0 原生 Windows `main` run 53173375726、标签 `v0.574.0` run 53173383593 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：CREATE 的 `first_seq` 现与上游空 store 初始化语义一致，首次发布从 N 开始；UPDATE 的 first_seq 配置省略/显式值归一化与状态保持独立且一致；修复前 22 个差异，回退 v0.573.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
