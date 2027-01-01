# S207 JetStream STREAM.CREATE 与 STREAM.UPDATE 副本数校验

**范围**：v0.570.0。继续对齐流配置校验：上游对 `num_replicas` 校验最大值、负值与单机模式上限；候选创建路径已有最大值/负值检查但缺少单机 `>1` 拒绝，更新路径三项均缺失。

- **上游依据**：
  - `checkStreamCfgLocked`：`num_replicas` 0 → 1；`> StreamMaxReplicas(5)` → `500/10052` `maximum replicas is 5`；`< 0` → `400/10133` `replicas count cannot be negative`。
  - 单机模式（非 cluster 且 standalone）下，创建经 `addStreamWithAssignmentAndMode` 在 `checkStreamCfg` 之后拒绝 `cfg.Replicas > 1` → `JSStreamReplicasNotSupportedErr` 即 `500/10074` `replicas > 1 not supported in non-clustered mode`；`STREAM.CREATE` 经 `NewJSStreamCreateError(..., Unless(err))` 包装后响应仍保留 500/10074 原文案。
  - `configUpdateCheckLocked` 在 `checkStreamCfgLocked` 之后、存储/保留等更新检查之前同样拒绝 `cfg.Replicas > 1`（单机模式）→ `500/10074` 原文案。
  - 由于校验在保存前，CREATE 失败不会创建 stream；UPDATE 失败时原配置与 INFO 保持不变。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - `js_parse_create`（CREATE）：在完整配置校验与 `num_replicas` 0→1 归一化之后、`duplicate_window` 默认化之前，新增单机 `replicas > 1` → `500/10074` 拒绝；此前已有的 `>5`、`<0` 检查保留。该位置晚于 subjects/capture-all/placement 等校验，保持 S161V 等既有错误优先级。
  - `STREAM.UPDATE`：在 S203 基础默认化与数值零归一化之后、`duplicate_window` 默认化之前，依次新增 `replicas > 5`（500/10052）、`replicas < 0`（400/10133）、`replicas > 1`（500/10074，单机）检查；请求省略时 S203 已将 `num_replicas` 置 1。
  - 成功路径的其它默认化/合并语义（S201–S206）未改。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_replica_validation_matches_reference_nats_server`（S207，1 normalized event）：
  - 正常创建 `S207A`（memory，`subjects=s207a.>`），断言候选与参考创建均成功，记录 INFO before。
  - CREATE 探针：`S207C2`（`num_replicas=2`）、`S207CN`（-1）、`S207C6`（6），各自唯一 subjects。
  - UPDATE 探针：对 `S207A` 分别发送 `num_replicas=2`、`-1`、`6`（均携带 name/subjects/storage）。
  - 比较 CREATE 结果（`s180_raw_outcome` 的 type/error）与 UPDATE 响应及最终 INFO 的 type/error/config 投影（subjects/storage/num_replicas/retention/discard/数值限制）。
- **结果与敏感性**：修复前 5 个事件键差异：`S207C2_create`、`u1_replicas_two`、`u2_replicas_negative`、`u3_replicas_six`、`S207A_info_after`；`S207CN_create`（负值）与 `S207C6_create`（大于 5）候选创建原本已匹配。用 v0.569.0（不含 S207）源码重跑重现同样 5 个差异；恢复后 S207、9 项 `stream_update`、3 项 mirror/source、S198、`jetstream` 目标 20 项、S156/S157/S161/S162/S164/S165 创建配置校验回归与 clippy 通过。
- **边界**：仅单机、单账户 `$G`、memory stream 配置 API；没有真实集群/复制流创建或运行，未验证集群模式下 replicas>1 的合法路径。仅验证 `num_replicas` 为正 2/6 与负 -1 的 CREATE/UPDATE 探针；未覆盖字段类型/JSON 解码错误、pedantic 更新错误、服务器级 limit 配置（max replicas 非默认）、mirror 流、sources 运行期、年0/负年份、偏移秒、超纳秒、typed async-nats 完整 StreamConfig 路径；STREAM.UPDATE 其余字段完整替换仍未实现。
- **结论**：单机模式下 CREATE 与 UPDATE 的副本数校验（>5、<0、>1）现在与上游一致返回 10052/10133/10074 且不创建/不修改配置；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.CREATE / STREAM.UPDATE 请求"] --> B["解码为完整 StreamConfig"]
    B --> C["checkStreamCfg 默认化与其它校验"]
    C --> D{"num_replicas > 5?"}
    D -- "是" --> E1["500/10052 maximum replicas is 5"]
    D -- "否" --> E{"num_replicas < 0?"}
    E -- "是" --> E2["400/10133 replicas count cannot be negative"]
    E -- "否" --> F{"单机模式且 num_replicas > 1?"}
    F -- "是" --> E3["500/10074 replicas > 1 not supported in non-clustered mode"]
    F -- "否" --> G["UPDATE 继续 configUpdateCheck；CREATE 保存流"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["STREAM.UPDATE 分支"] --> B["S203 默认化：缺省 num_replicas=1"]
    B --> C{"config.num_replicas > 5?"}
    C -- "是" --> E1["10052 maximum replicas is 5"]
    C -- "否" --> D{"num_replicas < 0?"}
    D -- "是" --> E2["400/10133 replicas count cannot be negative"]
    D -- "否" --> E{"num_replicas > 1?"}
    E -- "是" --> E3["500/10074 replicas > 1 not supported in non-clustered mode"]
    E -- "否" --> F["duplicate_window 默认化与其它校验"]
    F --> G["保存并返回 UPDATE 响应"]
    H["CREATE js_parse_create"] --> I["subjects/capture-all/placement 等既有校验"]
    I --> J["num_replicas 0→1 归一化"]
    J --> K{"num_replicas > 1?"}
    K -- "是" --> E3
    K -- "否" --> L["duplicate_window 默认化并返回配置"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["CREATE 请求 num_replicas"] --> B["默认化与 >5/<0 校验"]
    B --> C{"单机 >1?"}
    C -- "是" --> D["不创建；返回 500/10074"]
    C -- "否" --> E["创建 stream，配置 num_replicas=1"]
    F["UPDATE 请求 num_replicas"] --> G["S203 缺省 1；>5/<0/>1 校验"]
    G -- "非法" --> H["不写回；返回 10052/10133/10074"]
    G -- "合法" --> I["保存配置"]
    I --> J["STREAM.INFO 投影"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant K as checkStreamCfg / addStream
    participant M as StreamConfig
    C->>S: STREAM.CREATE S207C2 num_replicas=2
    S->>K: checkStreamCfg 后 addStream 单机 replicas>1
    K-->>S: 500/10074 replicas > 1 not supported in non-clustered mode
    S-->>C: stream_create_response error，未创建
    C->>S: STREAM.CREATE S207A 默认 num_replicas
    S->>M: 保存 num_replicas=1
    C->>S: STREAM.UPDATE S207A num_replicas=2
    S->>K: configUpdateCheckLocked 单机 replicas>1
    K-->>S: 500/10074 replicas > 1 not supported in non-clustered mode
    S-->>C: stream_update_response error，配置不变
    C->>S: STREAM.UPDATE S207A num_replicas=-1
    K-->>S: 400/10133 replicas count cannot be negative
    C->>S: STREAM.UPDATE S207A num_replicas=6
    K-->>S: 500/10052 maximum replicas is 5
    C->>S: STREAM.INFO S207A
    S-->>C: num_replicas 仍为 1
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.570.0
    participant V as CREATE/UPDATE 副本校验
    participant M as 配置与状态
    C->>S: STREAM.CREATE S207C2 num_replicas=2
    S->>V: js_parse_create 末尾单机 replicas>1
    V-->>S: 500/10074 replicas > 1 not supported in non-clustered mode
    S-->>C: stream_create_response error，未创建
    C->>S: STREAM.CREATE S207A 默认 num_replicas
    S->>M: 保存 num_replicas=1
    C->>S: STREAM.UPDATE S207A num_replicas=2
    S->>V: >5 → <0 → >1 校验
    V-->>S: 500/10074 replicas > 1 not supported in non-clustered mode
    S-->>C: stream_update_response error，配置不变
    C->>S: STREAM.UPDATE S207A num_replicas=-1
    V-->>S: 400/10133 replicas count cannot be negative
    C->>S: STREAM.UPDATE S207A num_replicas=6
    V-->>S: 500/10052 maximum replicas is 5
    C->>S: STREAM.INFO S207A
    S-->>C: num_replicas 仍为 1
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `checkStreamCfgLocked` num_replicas 上限 | CREATE 早期检查 + UPDATE 新校验 | `>5` → 500/10052 maximum replicas is 5 |
| `checkStreamCfgLocked` num_replicas 负值 | CREATE 早期检查 + UPDATE 新校验 | `<0` → 400/10133 replicas count cannot be negative |
| `addStreamWithAssignmentAndMode` 单机 >1 | CREATE js_parse_create 末尾 | `>1` → 500/10074 原文案 |
| `configUpdateCheckLocked` 单机 >1 | UPDATE 校验块 | `>1` → 500/10074 原文案且不写回 |
| num_replicas 0 → 1 默认 | CREATE/UPDATE 既有默认化 | 省略/0 均归一化为 1 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.570.0。
- **覆盖**：S207A 正常创建；S207C2/CN/C6 三个 CREATE 副本探针；S207A 上 replicas=2/-1/6 三个 UPDATE 探针；UPDATE 后 INFO。
- **未覆盖**：见上方边界；尤其不宣称集群复制流创建/运行、字段类型解码、pedantic 更新、服务器级 max replicas 配置、mirror/sources 运行期或 STREAM.UPDATE 其余字段完整替换已完成。
- **托管CI核验**：v0.570.0 原生 Windows `main` run 53142350162、标签 `v0.570.0` run 53142357294 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：单机模式下 CREATE 与 UPDATE 的副本数最大值、负值与 >1 校验现已与上游一致返回 10052/10133/10074 且不创建/不修改配置；修复前 5 个差异，回退到 v0.569.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
