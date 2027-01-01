# S206 JetStream STREAM.UPDATE 计数器流特性兼容校验

**范围**：v0.569.0。继续对齐 STREAM.UPDATE：上游 `checkStreamCfgLocked` 对 `allow_msg_counter=true` 的流校验其与 discard、TTL、schedules、retention 的兼容性；候选创建路径已有这些检查，但更新路径只校验 `allow_msg_counter` 不可变，未校验与其它特性的冲突。

- **上游依据**（`checkStreamCfgLocked` 的 `if cfg.AllowMsgCounter` 分支）：
  - `Discard == DiscardNew` → `500/10052` `counter stream cannot use discard new`。
  - `AllowMsgTTL` → `500/10052` `counter stream cannot use message TTLs`。
  - `AllowMsgSchedules` → `500/10052` `counter stream cannot use message schedules`。
  - `Retention != LimitsPolicy` → `500/10052` `counter stream can only use limits retention`。
  - 校验在 `configUpdateCheckLocked` 与保存之前；任一失败时更新响应带错误，原 stream 配置保持不变，后续 STREAM.INFO 仍为旧值。
  - 另外 `configUpdateCheckLocked` 独立拒绝 `cfg.AllowMsgCounter != old.AllowMsgCounter`（`stream configuration update can not change message counter setting`），候选已有该检查。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - UPDATE 校验块在 `allow_msg_counter` 不可变检查之前，若 `config.allow_msg_counter == true`，依次校验 `discard`、`allow_msg_ttl`、`allow_msg_schedules`、`retention`，错误码与文案对齐创建路径和上游。
  - 校验只影响是否接受更新；成功路径的默认化/合并语义（S201–S205）未改。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_counter_compatibility_matches_reference_nats_server`（S206，1 normalized event）：
  - 创建四个 memory 计数器流 `S206A`/`S206B`/`S206C`/`S206D`（subjects 各自 `s206a.>`…，`allow_msg_counter=true`），断言候选与参考创建均成功。
  - UPDATE 均携带 name/subjects/storage/`allow_msg_counter=true`，分别附加：A `discard="new"`；B `allow_msg_ttl=true`；C `allow_msg_schedules=true`；D `retention="interest"`。
  - 比较每个 UPDATE 响应的 type/error（code/err_code/description）与 config 投影，以及每个流更新后的 INFO（subjects/storage/retention/discard/allow_msg_counter/allow_msg_ttl/allow_msg_schedules/allow_rollup_hdrs/deny_purge/数值限制等）。
- **结果与敏感性**：修复前 8 个事件键差异：`S206A_update`、`S206B_update`、`S206C_update`、`S206D_update` 与 `S206A_info_after`、`S206B_info_after`、`S206C_info_after`、`S206D_info_after`；四个创建与 INFO before 一致。用 v0.568.0（不含 S206）源码重跑重现同样 8 个差异；恢复后 S206、8 项 `stream_update`、3 项 mirror/source、S198、`jetstream` 目标 20 项与 clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API，无消息发布/交付、无消费者、无 file 数据写入或重启恢复。仅验证上述四个计数器兼容性错误探针；未覆盖计数器发布算术/消息状态（S101 已有独立场景）、`allow_msg_counter` 设置变更错误（候选既有不可变检查）、schedules/TTL 运行期、marker 运行期、mirror 流、pedantic 更新、字段类型/JSON 解码、服务器级 duplicate 限制、sources 运行期、年 0/负年份、偏移秒、超纳秒、集群复制、typed async-nats 完整 StreamConfig 路径；STREAM.UPDATE 其余字段完整替换仍未实现。
- **结论**：STREAM.UPDATE 的 `allow_msg_counter=true` 兼容性校验现在与上游一致返回 10052 且不修改配置；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE 请求"] --> B["解码为完整 StreamConfig"]
    B --> C["checkStreamCfg 默认化与时间/特性校验"]
    C --> D{"allow_msg_counter=true?"}
    D -- "否" --> F["configUpdateCheck 与保存"]
    D -- "是" --> E{"discard=new / TTL / schedules / retention!=limits?"}
    E -- "任一命中" --> G["500/10052 错误响应"]
    G --> H["原 stream 配置保持不变"]
    E -- "均兼容" --> F
    F --> I["保存新配置并返回"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.UPDATE 分支"] --> B["S201–S205 默认化与时间校验"]
    B --> C{"config.allow_msg_counter == true?"}
    C -- "是" --> D{"discard == new?"}
    D -- "是" --> E1["10052 counter stream cannot use discard new"]
    D -- "否" --> E{"allow_msg_ttl == true?"}
    E -- "是" --> E2["10052 counter stream cannot use message TTLs"]
    E -- "否" --> F{"allow_msg_schedules == true?"}
    F -- "是" --> E3["10052 counter stream cannot use message schedules"]
    F -- "否" --> G{"retention != limits?"}
    G -- "是" --> E4["10052 counter stream can only use limits retention"]
    G -- "否" --> H["counter 不可变检查"]
    C -- "否" --> H
    H --> I["其它既有校验并保存"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["旧计数器流配置"] --> B["S201–S205 合并与默认化后的候选 config"]
    C["STREAM.UPDATE 请求特性字段"] --> B
    B --> D{"计数器兼容性校验"}
    D -- "不兼容" --> E["UPDATE 错误响应；旧配置不变"]
    D -- "兼容" --> F["configUpdateCheck 与保存"]
    F --> G["UPDATE 响应 config"]
    G --> H["STREAM.INFO 特性投影"]
    E --> I["STREAM.INFO 仍为旧配置"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant K as checkStreamCfgLocked / configUpdateCheckLocked
    participant M as StreamConfig
    C->>S: STREAM.CREATE S206A allow_msg_counter=true
    S->>M: 保存计数器流配置
    C->>S: STREAM.UPDATE S206A allow_msg_counter=true discard=new
    S->>K: counter 分支检查 discard
    K-->>S: error 500/10052 counter stream cannot use discard new
    S-->>C: stream_update_response error
    C->>S: STREAM.UPDATE S206B allow_msg_counter=true allow_msg_ttl=true
    K-->>S: error counter stream cannot use message TTLs
    C->>S: STREAM.UPDATE S206C allow_msg_counter=true allow_msg_schedules=true
    K-->>S: error counter stream cannot use message schedules
    C->>S: STREAM.UPDATE S206D allow_msg_counter=true retention=interest
    K-->>S: error counter stream can only use limits retention
    S->>M: 四次均未写回
    C->>S: STREAM.INFO S206A..S206D
    S-->>C: 四个流均保持 allow_msg_counter=true 的原始配置
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.569.0
    participant U as STREAM.UPDATE 校验
    participant M as 配置与状态
    C->>S: STREAM.CREATE S206A allow_msg_counter=true
    S->>M: 保存计数器流配置
    C->>S: STREAM.UPDATE S206A allow_msg_counter=true discard=new
    S->>U: counter 兼容性校验（discard/TTL/schedules/retention）
    U-->>S: 10052 counter stream cannot use discard new
    S-->>C: stream_update_response error
    C->>S: STREAM.UPDATE S206B allow_msg_counter=true allow_msg_ttl=true
    U-->>S: 10052 counter stream cannot use message TTLs
    C->>S: STREAM.UPDATE S206C allow_msg_counter=true allow_msg_schedules=true
    U-->>S: 10052 counter stream cannot use message schedules
    C->>S: STREAM.UPDATE S206D allow_msg_counter=true retention=interest
    U-->>S: 10052 counter stream can only use limits retention
    S->>M: 四次均未写回
    C->>S: STREAM.INFO S206A..S206D
    S-->>C: 四个流均保持 allow_msg_counter=true 的原始配置
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `checkStreamCfgLocked` counter 分支 | UPDATE 校验块 | discard new 拒绝与原文案 |
| `checkStreamCfgLocked` counter 分支 | UPDATE 校验块 | allow_msg_ttl 拒绝与原文案 |
| `checkStreamCfgLocked` counter 分支 | UPDATE 校验块 | allow_msg_schedules 拒绝与原文案 |
| `checkStreamCfgLocked` counter 分支 | UPDATE 校验块 | retention 必须 limits |
| `configUpdateCheckLocked` counter 不可变 | 既有 update 检查 | 保持不可变更错误 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.569.0。
- **覆盖**：S206A–D 四个 `allow_msg_counter=true` 不兼容更新的 UPDATE 错误响应与 INFO after；创建与 INFO before。
- **未覆盖**：见上方边界；尤其不宣称计数器发布算术、TTL/schedules 运行期、mirror/pedantic/字段类型解码、服务器级 duplicate 限制或 STREAM.UPDATE 其余字段完整替换已完成。
- **托管CI核验**：v0.569.0 原生 Windows `main` run 53135666475、标签 `v0.569.0` run 53135672968 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：STREAM.UPDATE 的 `allow_msg_counter=true` 兼容性校验现在与上游一致返回 10052 且不修改配置；修复前 8 个差异，回退到 v0.568.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
