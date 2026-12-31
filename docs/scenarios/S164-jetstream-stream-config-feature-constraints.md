# S164 JetStream Stream 特性约束矩阵与检查顺序

**范围**：v0.527.0。对 `STREAM.CREATE` 的特性约束与错误优先级做官方差分，并修正候选的检查顺序：

- **handler 前置检查**（上游在 `checkStreamCfg` 之前执行）：
  - `sealed=true` → **500/10052** `stream configuration for create can not be sealed`；
  - `mirror_direct=true` 且无 mirror（缺失/null）→ **500/10052** `stream has no mirror but does have mirror direct`（候选此前完全没有该检查）；
  - 候选原先把 sealed 放在 `checkStreamCfg` 的 `deny_purge && allow_rollup` 之后，本轮把 sealed、mirror_direct 两个检查移到解码级校验（`js_validate_stream_create_config_fields`）之后、name/description/metadata/replicas 校验之前，使组合错误（如 `sealed+deny_purge+allow_rollup_hdrs`）首错为 sealed。
- **`checkStreamCfg` 顺序**（本轮核对）：`deny_purge && allow_rollup_hdrs` → counter 约束 → `discard_new_per_subject` → `subject_delete_marker_ttl` → `allow_msg_schedules` → `persist_mode=async`：
  - `deny_purge && allow_rollup_hdrs` → **500/10052** `roll-ups require the purge permission`；
  - counter（`allow_msg_counter=true`）：`discard=new` → `counter stream cannot use discard new`；`allow_msg_ttl=true` → `counter stream cannot use message TTLs`；`allow_msg_schedules=true` → `counter stream cannot use message schedules`；`retention != limits` → `counter stream can only use limits retention`（均为 500/10052）；
  - `discard_new_per_subject=true`：`discard != new` → `discard new per subject requires discard new policy to be set`；`max_msgs_per_subject <= 0` → `discard new per subject requires max msgs per subject > 0`；
  - `allow_msg_schedules=true`：`discard=new` → `message scheduling cannot use discard new`；`allow_rollup_hdrs` 非 true 时非 pedantic 自动置 `allow_rollup_hdrs=true`、`deny_purge=false`；
  - `persist_mode=async`：`storage != file` → `async persist mode is only supported on file storage`；`num_replicas > 1` → `async persist mode is not supported on replicated streams`；`allow_atomic=true` → `async persist mode is not supported with atomic batch publish`。
- **候选顺序修正**：counter 块移动到 `discard_new_per_subject` 之前；`allow_msg_schedules` 块移动到 `persist_mode=async` 之前（此前 persist 在前）。组合探针验证：`allow_msg_counter+discard=new+discard_new_per_subject`（上游首错 counter discard）与 `allow_msg_schedules+discard=new+persist_mode=async+memory`（上游首错 schedules discard）均与参考一致。
- 候选已有的 marker/schedules 自动归一化（`allow_msg_ttl=true`、`allow_rollup_hdrs=true`、`deny_purge=false`）与 `discard_new_per_subject`/counter/persist 文案保留并由 INFO 投影验证。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.CREATE 特性配置"] --> B{"sealed?"}
    B -- "是" --> E1["500/10052 stream configuration for create can not be sealed"]
    B -- "否" --> C{"mirror_direct 且无 mirror?"}
    C -- "是" --> E2["500/10052 stream has no mirror but does have mirror direct"]
    C -- "否" --> D["checkStreamCfg 后续校验"]
    D --> F{"deny_purge && allow_rollup_hdrs?"}
    F -- "是" --> E3["500/10052 roll-ups require the purge permission"]
    F -- "否" --> G{"counter 约束失败?"}
    G -- "是" --> E4["500/10052 counter stream cannot ..."]
    G -- "否" --> H{"discard_new_per_subject 约束失败?"}
    H -- "是" --> E5["500/10052 discard new per subject requires ..."]
    H -- "否" --> I{"marker/schedules 约束失败?"}
    I -- "是" --> E6["500/10052 subject delete marker / message scheduling ..."]
    I -- "否" --> J{"persist_mode=async 约束失败?"}
    J -- "是" --> E7["500/10052 async persist mode ..."]
    J -- "否" --> K["归一化并创建 stream"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_create 解码级校验"] --> B["sealed 检查 → mirror_direct 检查（本轮提前）"]
    B --> C["name/description/metadata/replicas → subjects → defaults/limits/max_age/duplicate"]
    C --> D["deny_purge && allow_rollup_hdrs"]
    D --> E["counter（本轮移到 discard_new_per_subject 之前）"]
    E --> F["discard_new_per_subject"]
    F --> G["subject_delete_marker_ttl"]
    G --> H["allow_msg_schedules（本轮移到 persist async 之前）"]
    H --> I["persist_mode=async"]
    I --> J["consumer_limits/末尾 _nats.* 注入与响应"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["payload 特性标志"] --> Q["handler 前置检查 + checkStreamCfg 顺序校验"]
    Q --> R["500/10052 首错文案"]
    Q --> S["归一化：schedules/marker 自动置 allow_rollup_hdrs=true、deny_purge=false"]
    S --> T["存储 config 与 STREAM.INFO 投影"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant K as checkStreamCfg
    C->>S: STREAM.CREATE payload（特性组合）
    S->>S: 10056/10128 → sealed → mirror_direct
    S->>K: checkStreamCfg（rollup→counter→discard_new_per→marker→schedules→persist async）
    alt 校验失败
        K-->>C: 500/10052 首错文案
    else 校验通过
        K-->>C: stream_create_response（INFO 投影归一化特性）
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant P as js_parse_create
    C->>S: PUB STREAM.CREATE.<name>
    S->>P: payload、strict
    P->>P: 解码校验 → sealed → mirror_direct
    P->>P: name/description/metadata/replicas → subjects/defaults/limits/time
    P->>P: rollup → counter → discard_new_per → marker → schedules → persist async
    alt 校验失败
        P-->>C: 500/10052 首错文案
    else 通过
        P-->>C: stream_create_response
    end
```

## 6. 上游依据与对应表

| 检查 | nats-server v2.15.4 | nats-rs v0.527.0 |
| --- | --- | --- |
| `sealed=true` | handler 500/10052 `stream configuration for create can not be sealed` | 新增（提前到解码校验后、checkStreamCfg 之前） |
| `mirror_direct=true` 无 mirror | handler 500/10052 `stream has no mirror but does have mirror direct` | 新增同文案 |
| `deny_purge && allow_rollup_hdrs` | 500/10052 `roll-ups require the purge permission` | 既有，顺序在 counter 前 |
| counter + `discard=new` | 500/10052 `counter stream cannot use discard new` | 既有；counter 块移到 discard_new_per 前 |
| counter + TTL | 500/10052 `counter stream cannot use message TTLs` | 同 |
| counter + schedules | 500/10052 `counter stream cannot use message schedules` | 同 |
| counter + 非 limits retention | 500/10052 `counter stream can only use limits retention` | 同 |
| `discard_new_per_subject` 非 new | 500/10052 `discard new per subject requires discard new policy to be set` | 既有 |
| `discard_new_per_subject` + `max_msgs_per_subject<=0` | 500/10052 `discard new per subject requires max msgs per subject > 0` | 既有 |
| schedules + `discard=new` | 500/10052 `message scheduling cannot use discard new` | 既有；schedules 块移到 persist async 前 |
| schedules + deny_purge（无 rollup） | 自动 `allow_rollup_hdrs=true`、`deny_purge=false` | INFO 验证 |
| marker TTL + schedules | 自动 `allow_msg_ttl=true`、`allow_rollup_hdrs=true`、`deny_purge=false` | INFO 验证 |
| async persist 非 file | 500/10052 `async persist mode is only supported on file storage` | 既有 |
| async persist + replicas>1 | 500/10052 `async persist mode is not supported on replicated streams` | 既有 |
| async persist + atomic | 500/10052 `async persist mode is not supported with atomic batch publish` | 既有 |

## 7. 验证

官方 async-nats 发送 21 个 raw `STREAM.CREATE` 请求并查询 5 个 `STREAM.INFO`：

- **5 个成功**：`discard_new_per_ok`（S164A：discard new、max_msgs_per_subject 1、discard_new_per_subject true；INFO 一致）、`schedules_deny_purge_ok`（S164B：allow_msg_schedules true、deny_purge true → INFO allow_msg_schedules true、allow_rollup_hdrs true、deny_purge false）、`rollup_allowed_ok`（S164C：allow_rollup_hdrs true、deny_purge false）、`marker_schedules_ok`（S164D：marker 1s + schedules → INFO marker 1s、allow_msg_ttl true、allow_msg_schedules true、allow_rollup_hdrs true、deny_purge false）、`counter_ok`（S164E：allow_msg_counter true；INFO counter true、limits limit、discard old 等）。
- **16 个错误**（全部 500/10052）：`sealed_true`、`mirror_direct_no_mirror`、`sealed_with_rollup`（首错 sealed，验证 handler 优先级）、`rollup_deny_purge`、`discard_new_per_no_discard_new`、`discard_new_per_no_max`、`counter_discard_new`、`counter_ttl`、`counter_schedules`、`counter_retention`、`counter_discard_new_per_order`（首错 counter discard，验证 counter 在 discard_new_per 之前）、`schedules_discard_new`、`schedules_discard_and_persist_order`（首错 schedules discard，验证 schedules 在 persist async 之前）、`persist_async_memory`、`persist_async_replicas`、`persist_async_atomic`。
- **5 个 `STREAM.INFO` 投影**（S164A–S164E）验证 discard/max_msgs_per_subject/discard_new_per_subject/allow_msg_schedules/allow_rollup_hdrs/deny_purge/marker TTL/allow_msg_ttl/allow_msg_counter/retention/persist_mode 的值与归一化。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.527.0 原生 Windows `main` run 52879335690、标签 `v0.527.0` run 52879343543 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S164 及全部 571 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、raw `STREAM.CREATE`/`STREAM.INFO`、默认 strict；成功流为 memory storage，`persist_async_replicas`/`persist_async_atomic` 错误探针使用 file storage；`schedules_discard_and_persist_order` 使用 memory storage。
- 未验证：配置了真实 mirror（`mirror` 非 null）时 `mirror_direct` 与 mirror 自身校验（候选 mirror/sources 未实现）、counter 与 `allow_batched`/`discard_new_per_subject` 的合法组合、marker TTL 与 deny_purge/allow_rollup/allow_msg_ttl 的完整组合（pedantic 分支见 S159）、schedules 与 persist async 的合法组合、`max_msgs_per_subject`/`max_msgs` 语义（除 permit 检查）、`STREAM.UPDATE` 的特性变更限制（如 `AllowMsgCounter` 不可变、sealed 等）、非严格模式、typed async-nats、file 存储行为、集群/leaf/gateway、多账户/tier、慢消费者。
- 未覆盖 S163 的其余边界、S162 的其余边界、S161/S160/S159/S158/S157/S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
