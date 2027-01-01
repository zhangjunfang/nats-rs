# S202 JetStream STREAM.UPDATE 省略数值限制与 duplicate_window 默认

**范围**：v0.565.0。继续修复 STREAM.UPDATE 的完整替换语义：上游请求省略数值限制字段时使用创建默认值，而不是保留旧配置。候选此前以旧配置为底合并，因此省略 `max_consumers`、`max_msgs`、`max_bytes`、`max_age`、`max_msgs_per_subject`、`max_msg_size`、`duplicate_window` 时仍保留旧的自定义限制。

- **上游依据**：
  - STREAM.UPDATE 解码为完整 `StreamConfigRequest`；未提供的限制为零值，`setStreamConfigDefaults`/`checkStreamCfg` 再归一化为默认值：`max_consumers=-1`、`max_msgs=-1`、`max_bytes=-1`、`max_age=0`、`max_msgs_per_subject=-1`、`max_msg_size=-1`。
  - `duplicate_window` 缺省时按规范化后的 `max_age` 计算：`max_age > 0` 时取 `min(max_age, 2m)`，否则 2m；mirror/sources 流在候选创建路径中不自动设置 duplicate window，本次保持该语义。
  - 请求显式给出某个限制时仍使用请求值；未给出的其他限制使用默认。规范化不改变消息内容、消息状态或运行期匹配。
  - 其他字段（如 retention、discard、compression 等）的省略仍可能被候选合并；本场景只对齐上述数值限制与 duplicate_window。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - STREAM.UPDATE 合并前记录 `max_consumers`、`max_msgs`、`max_bytes`、`max_age`、`max_msgs_per_subject`、`max_msg_size`、`duplicate_window` 是否存在于请求。
  - 合并、mirror 不可变检查和 subjects 默认处理后，对缺失的数值限制插入与创建路径相同的默认值（-1 / 0）。
  - 缺失 `duplicate_window` 时，若无 mirror 且无 sources，则按当前 max_age 计算 `min(max_age,120s)` 或 `120s`；若存在 mirror/sources，则移除该键，与创建路径一致。
  - 请求提供的限制值与其他字段合并逻辑未改。
- **测试**：[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>) 新增 `stream_update_omitted_limits_match_reference_nats_server`（S202，1 normalized event）：
  - 两个独立流 `S202A`（subjects `s202a.>`）与 `S202B`（subjects `s202b.>`），创建时均设置 `max_consumers=2`、`max_msgs=5`、`max_bytes=4096`、`max_age=5s`、`max_msgs_per_subject=2`、`max_msg_size=1024`、`duplicate_window=1s`。
  - **A（省略全部限制）**：UPDATE 仅含 name/storage；参考将全部限制重置为默认（max_consumers/max_msgs/max_bytes/max_msgs_per_subject/max_msg_size=-1、max_age=0、duplicate_window=120s），subjects 默认 `[S202A]`。候选修复前保留全部自定义限制。
  - **B（只提供 max_msgs）**：UPDATE 含 `max_msgs=3`、省略其他限制；参考保留 max_msgs=3，其余全部重置为默认；候选修复前仅更新 max_msgs，其余自定义限制继续保留。
  - 每次比较 UPDATE 响应的 config 与后续 STREAM.INFO 的 subjects/限制字段；创建前 INFO 用于确认初始自定义值一致。
- **结果与敏感性**：
  - 修复前运行 S202，失败于 4 个事件键：`a_update_omit_limits`、`S202A_info_after`、`b_update_one_limit`、`S202B_info_after`；创建与初始 INFO 一致。
  - 临时禁用缺失限制默认化与 duplicate_window 默认分支后，S202 重现同样 4 个差异；恢复后 S202、4 项 STREAM.UPDATE 回归、3 项 mirror/source 回归、S198 与 clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory stream、无消息交付、官方 raw STREAM.UPDATE/INFO；只验证上述数值限制与 duplicate_window。STREAM.UPDATE 对其他字段（retention、discard、compression、sealed 等）仍部分使用候选字段合并，未实现完整配置替换；运行期 mirror/source 投递、年 0/负年份、重启/file/limits 组合、集群复制、typed async-nats 完整 StreamConfig 路径未验证。
- 其余 JetStream、调度、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE 请求"] --> B["记录请求包含哪些限制字段"]
    B --> C["合并 update 字段并完成 mirror/subjects 规则"]
    C --> D{"各限制字段是否在请求中?"}
    D -- "是" --> E["保留请求值"]
    D -- "否" --> F["写入创建默认值 -1 / 0"]
    F --> G{"duplicate_window 是否在请求中?"}
    E --> G
    G -- "是" --> H["保留请求 duplicate_window"]
    G -- "否" --> I{"mirror 或 sources 存在?"}
    I -- "否" --> J["duplicate_window = max_age>0 ? min(max_age,120s) : 120s"]
    I -- "是" --> K["移除 duplicate_window"]
    H --> L["既有校验并更新"]
    J --> L
    K --> L
    L --> M["UPDATE 响应与 INFO"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.UPDATE 分支"] --> B["update_has_max_consumers/max_msgs/max_bytes/max_age/max_msgs_per_subject/max_msg_size/duplicate_window"]
    B --> C["合并字段、mirror 检查、subjects 默认"]
    C --> D["循环 6 个数值限制"]
    D --> E{"字段在请求中?"}
    E -- "是" --> F["保留请求值"]
    E -- "否" --> G["config.insert(默认 -1/0)"]
    F --> H{"duplicate_window 在请求中?"}
    G --> H
    H -- "是" --> I["保留"]
    H -- "否" --> J{"mirror 或 sources 存在?"}
    J -- "否" --> K["max_age = config.max_age"]
    K --> L["duplicate_window = max_age>0 ? min(max_age,120s) : 120s"]
    J -- "是" --> M["remove duplicate_window"]
    I --> N["既有校验"]
    L --> N
    M --> N
    N --> O["UPDATE 响应/INFO"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["旧 stream config 自定义限制"] --> B{"请求包含该限制字段?"}
    C["STREAM.UPDATE 请求字段"] --> B
    B -- "省略" --> D["默认值：max_*=-1，max_age=0"]
    B -- "提供" --> E["请求值"]
    D --> F["规范化后 config"]
    E --> F
    F --> G["duplicate_window 缺省?"]
    G -- "是" --> H["按 max_age/mirror/sources 计算默认"]
    G -- "否" --> I["请求 duplicate_window"]
    H --> J["STREAM.UPDATE 响应 config"]
    I --> J
    J --> K["STREAM.INFO 限制投影"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant M as StreamConfig
    C->>S: STREAM.CREATE S202A max_consumers=2/max_msgs=5/max_bytes=4096/max_age=5s/max_msgs_per_subject=2/max_msg_size=1024/duplicate_window=1s
    S->>M: 保存自定义限制
    C->>S: STREAM.UPDATE S202A {name,storage}
    S->>S: 解码完整 StreamConfigRequest：限制字段为零
    S->>S: 默认化 max_* → -1、max_age → 0
    S->>S: duplicate_window 缺省且无 mirror/sources → 120s
    S->>M: 保存重置后的配置
    S-->>C: stream_update_response（限制为默认）
    C->>S: STREAM.INFO S202A
    S-->>C: 限制默认值与 duplicate_window=120s
    C->>S: STREAM.UPDATE S202B {name,storage,max_msgs=3}
    S->>S: max_msgs 保留 3，其他缺失限制重置
    S->>M: 保存
    S-->>C: stream_update_response
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.565.0
    participant U as STREAM.UPDATE 分支
    participant M as StreamConfig
    C->>S: STREAM.CREATE S202A ...自定义限制
    S->>M: 保存自定义限制
    C->>S: STREAM.UPDATE S202A {name,storage}
    S->>U: 记录 update 键存在性并合并
    U->>U: 缺失数值限制 → -1/0
    U->>U: duplicate_window 缺省 → 120s
    U->>M: 保存重置后的配置
    S-->>C: stream_update_response
    C->>S: STREAM.INFO S202A
    S-->>C: 默认限制与 duplicate_window=120s
    C->>S: STREAM.UPDATE S202B {name,storage,max_msgs=3}
    U->>U: max_msgs 保留 3，其余默认
    S-->>C: stream_update_response
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| 完整 StreamConfigRequest 解码 | UPDATE 键存在性记录与默认化 | 省略数值限制使用默认值 |
| `setStreamConfigDefaults`/`checkStreamCfg` | UPDATE 数值限制默认表 | `max_*` 默认 -1，max_age 0 |
| duplicate_window 默认 | 按最终 max_age/mirror/sources 计算 | 无 max_age 为 2m；有 max_age 为 min(max_age,2m) |
| 请求值覆盖默认 | 仅缺失字段写默认 | 显式 max_msgs=3 保留 |
| 其他字段完整替换 | 仍部分合并 | 留待后续增量 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.565.0。
- **覆盖**：S202A 省略全部限制、S202B 只提供 max_msgs；UPDATE 响应与 INFO 的 7 个限制字段和 subjects。
- **未覆盖**：见上方边界；尤其不宣称 STREAM.UPDATE 对 retention、discard、compression、sealed 等其他字段已完成完整替换。
- **托管CI核验**：v0.565.0 原生 Windows `main` run 53115577205、标签 `v0.565.0` run 53115584709 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：STREAM.UPDATE 省略的数值限制和 duplicate_window 现在按创建默认值/计算规则更新；修复前 4 个差异，禁用默认分支可重现。该增量是更新完整替换语义的局部对齐，**不代表完整 nats-server v2.15.4 1:1 或 1.0**。
