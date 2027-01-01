# S203 JetStream STREAM.UPDATE 省略基础配置默认值与显式零限制

**范围**：v0.566.0。继续对齐 STREAM.UPDATE 的完整配置替换语义：上游把请求解码为完整 `StreamConfig` 后由 `checkStreamCfg` 应用默认值；候选此前只在 S202 对齐了数值限制与 `duplicate_window`，其余基础字段仍从旧配置继承。

- **上游依据**：
  - `storage` 省略（零值）→ `file`；`retention` 省略 → `limits`；`discard` 省略 → `old`；`compression` 省略 → `none`；`num_replicas` 0 → 1。
  - 数值限制 0 或小于 -1 → -1；`max_age` 0 保持 0；`duplicate_window` 为 0 且无 mirror/sources → `max_age>0 ? min(max_age,120s) : 120s`，有 mirror/sources → 保持 0 并省略。
  - 始终序列化的布尔/结构默认值：`allow_direct=false`、`allow_rollup_hdrs=false`、`sealed=false`、`deny_delete=false`、`deny_purge=false`、`allow_msg_ttl=false`、`consumer_limits={}`。
  - `configUpdateCheckLocked` 拒绝 storage 类型变化：memory 流 UPDATE 省略 storage 得到 `500/10052` `stream configuration update can not change storage type`；file 流省略 storage 得到 `file`，与旧值相同，更新继续。
  - `sealed`、`deny_delete`、`deny_purge`、`allow_msg_ttl` 由 true 变 false 会被拒绝；候选已有基于请求是否包含 true 的拒绝检查，本场景保持该行为。
  - `mirror_direct` 上游只允许 mirror 流设置（`stream has no mirror but does have mirror direct`），并由源流 `allow_direct` 推导；候选未实现 mirror 运行期，本场景不覆盖该字段。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - UPDATE 合并前记录 `storage`、`retention`、`discard`、`num_replicas`、`compression`、`allow_direct`、`allow_rollup_hdrs`、`consumer_limits`、`sealed`、`deny_delete`、`deny_purge`、`allow_msg_ttl` 是否在请求中且非 null。
  - 合并、时间规范化、mirror 不可变检查与 subjects 默认处理后，对缺失字段写入与创建路径相同的默认值（file / limits / old / 1 / none / false / {}）。
  - 对 `max_consumers`、`max_msgs`、`max_bytes`、`max_msgs_per_subject`、`max_msg_size` 执行非 pedantic 零值归一化：0 或小于 -1 → -1。
  - 请求中的 `duplicate_window` 值为 0 时视同缺省，按最终 `max_age` 与 mirror/sources 计算默认或移除。
  - 显式提供的非零限制、subjects、mirror/sources 与其他字段合并语义未改；pedantic 更新错误未对齐。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_omitted_basic_defaults_match_reference_nats_server`（S203，1 normalized event）：
  - **A**：memory 流，创建 `retention=interest`、`discard=new`、`max_msgs=10`、`allow_direct=true`；UPDATE 只含 name/subjects（省略 storage 等）→ 参考拒绝 10052，INFO 保持原配置。
  - **B**：memory 流，创建 `retention=interest`、`discard=new`、`max_msgs=10`、`compression=s2`、`allow_direct=true`、`allow_rollup_hdrs=true`、`consumer_limits={max_ack_pending:10}`；UPDATE 显式 `storage=memory`、省略其他字段 → `retention=limits`、`discard=old`、`compression=none`、`max_msgs=-1`、`allow_direct=false`、`allow_rollup_hdrs=false`、`consumer_limits={}`。
  - **C**：file 流，同样自定义配置；UPDATE 省略 storage（默认 file 与旧值相同）→ 更新成功并重置上述字段。
  - **D**：memory 流自定义数值限制；UPDATE 显式给出 `max_consumers`/`max_msgs`/`max_bytes`/`max_msgs_per_subject`/`max_msg_size`/`max_age`/`duplicate_window` 全为 0 → 5 个整数限制归一化为 -1、`max_age=0`、`duplicate_window=2m`。
  - 比较 UPDATE 响应与后续 INFO 的 type、error 与 config 投影字段。
- **结果与敏感性**：修复前 8 个事件键差异：`a_update_omit_storage`、`b_update_omit_basic_defaults`、`c_update_omit_storage`、`d_update_explicit_zeros`，以及 `S203A_info_after`、`S203B_info_after`、`S203C_info_after`、`S203D_info_after`；创建与更新前 INFO 一致。用 v0.565.0（含 S202、不含 S203）源码重跑重现同样 8 个差异；恢复后 S203、5 项 `stream_update`、3 项 mirror/source、S198 与 clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory/file stream 的配置 API；无消息发布/交付、无消费者、无 file 数据写入或重启恢复。未覆盖 mirror 流、`mirror_direct` 推导、pedantic 更新错误、sources 运行期、年 0/负年份、偏移秒、超纳秒、集群复制、typed async-nats 完整 StreamConfig 更新路径；`description`/`metadata`/`subject_transform`/`republish`/`placement`/`no_ack`/`discard_new_per_subject`/`allow_msg_counter`/`allow_msg_schedules`/`allow_atomic`/`allow_batched`/`persist_mode` 等字段的省略仍可能被候选合并，未实现完整配置替换。
- **结论**：STREAM.UPDATE 省略的基础默认字段与显式零限制现已与上游一致；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE 请求"] --> B["解码为完整 StreamConfig"]
    B --> C["checkStreamCfg 默认化与零值归一化"]
    C --> D{"storage 与旧值相同?"}
    D -- "否" --> E["500/10052 拒绝并保持旧配置"]
    D -- "是" --> F["configUpdateCheck 校验不可取消标志"]
    F --> G["保存新配置"]
    G --> H["UPDATE 响应与 STREAM.INFO"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.UPDATE 分支"] --> B["记录 storage/retention/discard/compression/num_replicas/allow_direct/allow_rollup_hdrs/consumer_limits/sealed/deny_delete/deny_purge/allow_msg_ttl 是否存在且非 null"]
    B --> C["合并请求字段，执行 mirror 检查与 subjects 默认"]
    C --> D["S202：缺失数值限制写 -1/0，缺失 duplicate_window 按 max_age/mirror/sources 计算"]
    D --> E["S203：缺失基础字段写 file/limits/old/1/none/false/{}"]
    E --> F["5 个整数限制 0 或小于 -1 → -1"]
    F --> G["duplicate_window=0 视同缺省"]
    G --> H{"storage 是否等于旧值?"}
    H -- "否" --> I["返回 500/10052"]
    H -- "是" --> J["sealed/deny_delete/deny_purge/allow_msg_ttl 拒绝检查"]
    J --> K["其他既有校验"]
    K --> L["UPDATE 响应与 INFO"]
    I --> M["配置保持不变"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["旧 stream config"] --> B{"字段在请求中?"}
    C["STREAM.UPDATE 请求字段"] --> B
    B -- "缺失" --> D["创建默认值：file/limits/old/1/none/false/{}"]
    B -- "提供" --> E["请求值"]
    D --> F["规范化后 config"]
    E --> F
    F --> G["数值 0/< -1 → -1；duplicate_window=0 → 默认/移除"]
    G --> H{"storage 校验"}
    H -- "不同" --> I["10052 错误，旧配置保留"]
    H -- "相同" --> J["STREAM.UPDATE 响应"]
    J --> K["STREAM.INFO 投影"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant K as checkStreamCfg
    participant M as StreamConfig
    C->>S: STREAM.CREATE S203A memory retention=interest discard=new max_msgs=10 allow_direct=true
    S->>M: 保存创建配置
    C->>S: STREAM.UPDATE S203A {name,subjects} 省略 storage
    S->>K: 完整 StreamConfig 解码并默认化
    K->>K: storage=file、retention=limits、discard=old、max_msgs=-1、allow_direct=false
    S->>S: configUpdateCheckLocked：storage 与旧 memory 不同
    S-->>C: stream_update_response 500/10052 storage type error
    C->>S: STREAM.UPDATE S203B {name,subjects,storage:memory}
    S->>K: 默认化 retention=limits discard=old compression=none allow_direct=false consumer_limits={}
    K->>S: storage 与旧 memory 相同，校验通过
    S->>M: 保存重置后的配置
    S-->>C: stream_update_response
    C->>S: STREAM.UPDATE S203D 显式全部限制为 0
    S->>K: max_* 归一化为 -1、max_age=0、duplicate_window=2m
    S->>M: 保存
    S-->>C: stream_update_response
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.566.0
    participant U as STREAM.UPDATE 分支
    participant M as 配置与校验
    C->>S: STREAM.CREATE S203A memory 基础自定义配置
    S->>M: 保存创建配置
    C->>S: STREAM.UPDATE S203A {name,subjects}
    S->>U: 记录 13 个基础字段存在性并合并
    U->>U: S202 数值/duplicate_window 默认化
    U->>U: S203 缺失字段写 file/limits/old/1/none/false/{}
    U->>U: 5 个整数限制零值归一化，duplicate_window=0 视同缺省
    S->>M: storage 校验：config=file 与旧 memory 不同
    S-->>C: stream_update_response 500/10052
    C->>S: STREAM.UPDATE S203B 显式 storage=memory
    U->>U: 缺失 retention/discard/compression/allow_direct/allow_rollup_hdrs/consumer_limits 默认化
    S->>M: storage 相同，其余校验通过并保存
    S-->>C: stream_update_response
    C->>S: STREAM.UPDATE S203D 显式全 0 限制
    U->>U: 整数限制 → -1，max_age=0，duplicate_window=2m
    S-->>C: stream_update_response
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `StreamConfig` 零值解码 | UPDATE 键存在性记录与默认化 | 省略 storage/retention/discard/compression/replicas/布尔/consumer_limits |
| `checkStreamCfgLocked` 数值归一化 | UPDATE 数值限制与零值归一化 | 0 或小于 -1 → -1；max_age 0 保持 |
| `checkStreamCfgLocked` duplicate_window 默认 | UPDATE duplicate_window 分支 | 0 或省略且无 mirror/sources → 按 max_age 计算默认 |
| `configUpdateCheckLocked` storage 检查 | UPDATE storage 校验 | memory 流省略 storage → 10052 |
| 不可取消标志拒绝 | `update_sealed`/`update_deny_*`/`update_allow_msg_ttl` 检查 | 由 true 变 false 拒绝 |
| 容器字段与 omitempty 字段完整替换 | 仍合并旧配置 | 留待后续增量 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.566.0。
- **覆盖**：S203A memory 省略 storage 被拒、S203B memory 基础字段重置、S203C file 省略 storage 成功并重置、S203D 显式零归一化；UPDATE 响应与 INFO。
- **未覆盖**：见上方边界；尤其不宣称 STREAM.UPDATE 对 description、metadata、subject_transform、republish、placement、no_ack、discard_new_per_subject、allow_msg_counter、allow_msg_schedules、allow_atomic、allow_batched、persist_mode 等其他字段完成完整替换。
- **托管CI核验**：v0.566.0 原生 Windows `main` run 53121006250、标签 `v0.566.0` run 53121013527 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：STREAM.UPDATE 省略的基础默认字段与显式零限制已按上游规则更新；修复前 8 个差异，回退到 v0.565.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
