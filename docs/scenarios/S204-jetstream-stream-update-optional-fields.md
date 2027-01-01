# S204 JetStream STREAM.UPDATE 省略可选与容器配置字段

**范围**：v0.567.0。继续对齐 STREAM.UPDATE 的完整配置替换语义：上游将请求解码为完整 `StreamConfig`，省略的 `description`、`metadata`、`subject_transform`、`republish`、`placement`、`no_ack`、`discard_new_per_subject`、`allow_atomic`、`allow_batched`、`subject_delete_marker_ttl` 为零值或被移除；候选此前以旧配置为底合并，会保留旧字段。

- **上游依据**：
  - `description` 标签 `omitempty`，省略解码为空串并在响应中省略；`metadata` 省略为 nil，不会继承旧用户 metadata。`setStaticStreamMetadata` 会先清除动态 metadata，再写入存储字段 `_nats.req.level`（按新配置计算所需 API level）；响应经 `setDynamicStreamMetadata` 再附加 `_nats.ver` 与 `_nats.level`。
  - `no_ack`、`discard_new_per_subject`、`allow_atomic`、`allow_batched` 为 `omitempty` 布尔，省略为 false 且响应省略；`subject_delete_marker_ttl` 为 `omitempty` 时长，省略为 0 且响应省略。
  - `subject_transform`、`republish`、`placement` 为指针，省略为 nil 且响应省略；空 `placement` 对象会被移除，`placement.preferred` 被拒绝。
  - `subject_transform` 与 `republish` 在 `checkStreamCfg` 中按源/目标映射校验；本场景创建时使用 `s204a.in.>`→`s204a.mid.>` 与 `s204a.mid.>`→`s204a.out.>`，与 stream subjects `s204a.in.>` 不构成回环。
  - 创建时 `subject_delete_marker_ttl` 正值会将 `allow_msg_ttl` 与 `allow_rollup_hdrs` 置为 true；更新请求显式携带 `allow_msg_ttl=true` 以避免“message TTL status can not be disabled”，同时省略 marker TTL，参考将其清除。
  - `allow_msg_counter`、`allow_msg_schedules`、`persist_mode` 的不可变检查此前已对齐；本场景不改动这些字段。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - STREAM.UPDATE 合并前从旧配置删除 `description`、`metadata`、`subject_transform`、`republish`、`placement`、`no_ack`、`discard_new_per_subject`、`allow_atomic`、`allow_batched`、`subject_delete_marker_ttl`，再由请求字段插入。
  - 合并后清理：description 缺失/空串移除；subject_transform/republish/placement 缺失或 null 移除；no_ack/discard_new_per_subject/allow_atomic/allow_batched 不为 true 时移除；subject_delete_marker_ttl 缺失、null 或 0 移除。
  - 既有 metadata 块在新配置上重新写入 `_nats.level`、`_nats.req.level`、`_nats.ver`；其余字段与校验次序未改。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_omitted_optional_fields_match_reference_nats_server`（S204，1 normalized event）：
  - 创建 `S204A`（memory，subjects `s204a.in.>`）：`description="S204A original"`、`metadata={"owner":"s204","team":"jetstream"}`、`no_ack=true`、`subject_transform`、`republish`、`placement={"tags":["s204"]}`、`discard="new"`、`discard_new_per_subject=true`、`max_msgs=10`、`max_msgs_per_subject=1`、`allow_atomic=true`、`allow_batched=true`、`subject_delete_marker_ttl=2s`、`allow_msg_ttl=true`。
  - UPDATE 仅携带 name/subjects/storage/allow_msg_ttl=true/discard=new/max_msgs=10/max_msgs_per_subject=1，省略其余可选字段。
  - 比较 UPDATE 响应与后续 INFO 的 description、metadata、no_ack、subject_transform、republish、placement、discard_new_per_subject、allow_atomic、allow_batched、subject_delete_marker_ttl 及基础默认字段；断言候选与参考创建均成功。
- **结果与敏感性**：修复前 2 个事件键差异：`a_update_omit_optionals` 与 `S204A_info_after`；创建与更新前 INFO 一致。用 v0.566.0（不含 S204）源码重跑重现同样 2 个差异；恢复后 S204、6 项 `stream_update`、3 项 mirror/source、S198、`jetstream` 目标 20 项与 clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API，无消息发布/交付、无消费者、无 file 数据写入或重启恢复。未覆盖 `placement` 空对象与 preferred 错误、subject_transform/republish 非法映射错误、metadata 非字符串、`allow_msg_counter`/`allow_msg_schedules`/`persist_mode` 更新、`first_seq`、marker TTL 运行期语义、mirror 流、pedantic 更新错误、sources 运行期、年 0/负年份、偏移秒、超纳秒、集群复制、typed async-nats 完整 StreamConfig 路径。STREAM.UPDATE 对其余字段的完整替换仍未实现。
- **结论**：STREAM.UPDATE 省略的 description、metadata、no_ack、subject_transform、republish、placement、discard_new_per_subject、allow_atomic、allow_batched、subject_delete_marker_ttl 现已按上游规则清除，metadata 仅保留版本/API level 键；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE 请求"] --> B["解码为完整 StreamConfig"]
    B --> C["checkStreamCfg 默认化、校验与空 placement 处理"]
    C --> D["setStaticStreamMetadata：清除动态键并计算 _nats.req.level"]
    D --> E["用新配置替换旧的可选/容器字段"]
    E --> F["保存配置"]
    F --> G["setDynamicStreamMetadata：响应附加 _nats.ver/_nats.level"]
    G --> H["UPDATE 响应与 STREAM.INFO"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.UPDATE 分支"] --> B["从旧配置删除 description/metadata/subject_transform/republish/placement/no_ack/discard_new_per_subject/allow_atomic/allow_batched/subject_delete_marker_ttl"]
    B --> C["合并请求字段"]
    C --> D["description 缺失/空串 → 移除"]
    D --> E["subject_transform/republish/placement 缺失/null → 移除"]
    E --> F["no_ack/discard_new_per_subject/allow_atomic/allow_batched 非 true → 移除"]
    F --> G["subject_delete_marker_ttl 缺失/null/0 → 移除"]
    G --> H["metadata 重新写入 _nats.level/_nats.req.level/_nats.ver"]
    H --> I["既有校验：discard/TTL/schedule/persist/storage"]
    I --> J["保存并返回 UPDATE 响应"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["旧 stream config 可选字段"] --> B["合并前删除旧可选字段"]
    C["STREAM.UPDATE 请求"] --> B
    B --> D["请求可选字段重新插入"]
    D --> E["空值/ false/null 清理"]
    E --> F["新 config"]
    F --> G["metadata 版本键重算"]
    G --> H["STREAM.UPDATE 响应 config"]
    H --> I["STREAM.INFO 投影"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant K as checkStreamCfg / metadata
    participant M as StreamConfig
    C->>S: STREAM.CREATE S204A 携带 description/metadata/no_ack/transform/republish/placement/marker TTL/atomic/batched
    S->>M: 保存自定义配置与元数据
    C->>S: STREAM.UPDATE S204A 省略全部可选/容器字段
    S->>K: 解码完整配置并应用默认值
    K->>K: description 空、metadata 仅静态键、no_ack false、transform/republish/placement nil、marker TTL 0
    K->>M: setStaticStreamMetadata 写入 _nats.req.level
    S-->>C: stream_update_response（config 无旧可选字段）
    C->>S: STREAM.INFO S204A
    S-->>C: metadata 含 _nats.req.level/_nats.ver/_nats.level，自定义 owner/team 已清除
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.567.0
    participant U as STREAM.UPDATE 分支
    participant M as 配置与 metadata
    C->>S: STREAM.CREATE S204A 携带全部可选字段
    S->>M: 保存自定义配置与 metadata
    C->>S: STREAM.UPDATE S204A 省略可选/容器字段
    S->>U: 合并前删除 10 个旧可选字段
    U->>U: 合并请求并清理空/null/false 值
    U->>M: metadata 重写 _nats.level/_nats.req.level/_nats.ver
    S->>M: 既有校验并保存新配置
    S-->>C: stream_update_response
    C->>S: STREAM.INFO S204A
    S-->>C: 仅保留版本/API level 元数据，旧 owner/team 已清除
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `StreamConfig` 可选字段零值解码 | UPDATE 合并前删除旧可选字段 | description/metadata/transform/republish/placement/no_ack/atomic/batched/marker TTL |
| `omitempty` JSON 编码 | UPDATE 合并后空值清理 | 空串/null/false/0 不进入响应 |
| `setStaticStreamMetadata` | 既有 metadata 块 | `_nats.req.level` 按新配置重算 |
| `setDynamicStreamMetadata` | 既有 metadata 块 + INFO | `_nats.ver`/`_nats.level` 响应投影 |
| 不可变 TTL/counter/schedules/persist | 既有 update 检查 | 保持原有拒绝语义 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.567.0。
- **覆盖**：S204A 省略 description/metadata/no_ack/subject_transform/republish/placement/discard_new_per_subject/allow_atomic/allow_batched/subject_delete_marker_ttl；UPDATE 响应与 INFO；metadata 版本/API level 键。
- **未覆盖**：见上方边界；尤其不宣称 placement 错误、非法 transform/republish、metadata 类型错误、marker 运行期、pedantic 更新与 STREAM.UPDATE 其余字段已完成完整替换。
- **托管CI核验**：v0.567.0 原生 Windows `main` run 53125782529、标签 `v0.567.0` run 53125789717 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：STREAM.UPDATE 省略的可选与容器配置字段已按上游规则清除，metadata 重新写入版本/API level 键；修复前 2 个差异，回退到 v0.566.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
