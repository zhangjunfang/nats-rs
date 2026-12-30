# S159 JetStream StreamConfig pedantic 模式语义校验

**范围**：v0.522.0。补齐 `STREAM.CREATE` 请求 `pedantic` 字段在 `checkStreamCfg` 中的语义差异，并修正非 pedantic 的 limits 负值归一化：

- 请求 `StreamConfigRequest.Pedantic`（bool）在 `jsStreamCreateRequest` 传入 `checkStreamCfg(&cfg.StreamConfig, acc, cfg.Pedantic)`。候选此前只校验 `pedantic` 的类型（null/bool）并从 config 移除，未把该值用于语义校验。
- limits（`max_consumers`、`max_msgs`、`max_bytes`、`max_msgs_per_subject`、`max_msg_size`）：值为 `0` 或 `< -1` 时上游归一化为 `-1`；其中 `pedantic=true && < -1` → **400/10157** `pedantic mode: <field> must be set to -1`（`NewJSPedanticError`）。候选此前只把 `0` 归一化为 `-1`，`< -1` 原样存储并投影。
- `duplicate_window` 默认：`Duplicates == 0 && Mirror == nil && len(Sources) == 0` 时 `maxWindow = 2m`；若 `MaxAge != 0 && MaxAge < maxWindow`：`pedantic=true` → **400/10157** `pedantic mode: duplicate window cannot be bigger than max age`（`NewJSPedanticError`）；非 pedantic 设 `Duplicates = MaxAge`。`MaxAge == 0` 或 `MaxAge >= 2m` 时默认 2m 且不报错。
- `subject_delete_marker_ttl > 0 && >= 1s`：若 `allow_msg_ttl` 非 true：`pedantic=true` → **500/10052** `subject delete marker cannot be set if message TTLs are disabled`（`NewJSStreamInvalidConfigError`，不是 10157），非 pedantic 置 `allow_msg_ttl=true`；若 `allow_rollup_hdrs` 非 true：`pedantic=true` → **500/10052** `subject delete marker cannot be set if roll-ups are disabled`，非 pedantic 置 `allow_rollup_hdrs=true`、`deny_purge=false`。
- `allow_msg_schedules=true`：若 `allow_rollup_hdrs` 非 true：`pedantic=true` → **500/10052** `message scheduling cannot be set if roll-ups are disabled`；非 pedantic 置 `allow_rollup_hdrs=true`、`deny_purge=false`（候选已有非 pedantic 归一化）。
- 本轮在 `js_parse_create` 读取 `pedantic`（`Value::as_bool`，缺省 false）后再从 config 移除；默认值循环后新增 5 个 limits 的 `<-1` pedantic 校验与 `-1` 归一化；在 `max_age` 校验后新增 duplicate window 默认的 pedantic 校验（使用默认计算前的 `duplicate_window_was_zero` 标记）；在 marker TTL 与 schedules 归一化处增加 pedantic 错误分支。

## 1. 业务流程图

```mermaid
flowchart LR
    A["StreamConfigRequest.pedantic"] --> B{"limits 为 0 或 < -1?"}
    B -- "pedantic 且 < -1" --> E1["400/10157 pedantic mode: field must be set to -1"]
    B -- "否则" --> C["归一化为 -1"]
    C --> D{"duplicate_window 默认且 0 < max_age < 2m?"}
    D -- "pedantic" --> E2["400/10157 pedantic mode: duplicate window cannot be bigger than max age"]
    D -- "非 pedantic" --> F["duplicate_window = max_age"]
    F --> G{"标记 TTL 需自动开启 TTL/rollup 或 schedules 需自动开启 rollup?"}
    G -- "pedantic" --> E3["500/10052 简单文案"]
    G -- "非 pedantic" --> H["allow_msg_ttl=true；allow_rollup_hdrs=true、deny_purge=false"]
    H --> I["stream 创建与 STREAM.INFO 投影"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_create：先读取 pedantic bool，再 remove pedantic"] --> B["默认值循环"]
    B --> C["limits 循环：0 或 < -1；pedantic 且 < -1 → 400/10157，否则置 -1"]
    C --> D["max_age 负值/小于 100ms 校验"]
    D --> E["pedantic && duplicate_window 原为 0/缺失 && 0<max_age<2m → 400/10157"]
    E --> F["duplicate_window 负值/>max_age/<100ms 校验"]
    F --> G["标记 TTL >=1s：allow_msg_ttl 非 true → pedantic 500/10052；非 pedantic 置 true"]
    G --> H["allow_rollup_hdrs 非 true → pedantic 500/10052；非 pedantic 置 true/deny_purge=false"]
    H --> I["allow_msg_schedules：rollup 非 true → pedantic 500/10052"]
    I --> J["persist_mode 等后续校验"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["payload RAW"] --> Q["StreamConfigRequest 解码：pedantic bool"]
    Q --> R["pedantic 标记 + config（scalar_fields 已删除 null）"]
    R --> S["limits：0/-1 归一化；<-1 pedantic 10157"]
    R --> T["duplicate_window 默认：max_age<2m pedantic 10157"]
    R --> U["marker TTL / schedules：rollup 非 true pedantic 10052 或归一化"]
    S --> V["归一化 StreamConfig"]
    T --> V
    U --> V
    V --> W["STREAM.INFO 投影"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant K as checkStreamCfg
    C->>S: STREAM.CREATE payload（pedantic:true/false）
    S->>K: config、cfg.Pedantic
    alt limits<-1 或默认 duplicate_window 小于 max_age（pedantic）
        K-->>C: 400/10157 pedantic mode: ...
    else 标记 TTL 或 schedules 需要自动开启 TTL/rollup（pedantic）
        K-->>C: 500/10052 ...
    else 合法
        K-->>C: stream_create_response（INFO 投影归一化结果）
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
    P->>P: 读取 pedantic bool 并移除；scalar/enum 校验
    P->>P: 默认值；limits/pedantic 10157；duplicate_window 默认 pedantic 10157
    P->>P: 标记 TTL/schedules pedantic 10052 或非 pedantic 归一化
    alt 校验失败
        P-->>C: 400/10157 或 500/10052
    else 通过
        P-->>C: stream_create_response
    end
```

## 6. 上游依据与对应表

| 检查 | nats-server v2.15.4 `checkStreamCfg` | nats-rs v0.522.0 |
| --- | --- | --- |
| limits `==0` | 静默归一化为 -1 | 归一化为 -1 |
| limits `< -1`，非 pedantic | 归一化为 -1 | 新增归一化（修复原样存储） |
| limits `< -1`，pedantic | 400/10157 `pedantic mode: <field> must be set to -1` | 新增同文案 |
| `duplicate_window` 缺省/0 且 `0<max_age<2m`，pedantic | 400/10157 `pedantic mode: duplicate window cannot be bigger than max age` | 新增同文案（以默认计算前是否为零判断） |
| `duplicate_window` 缺省/0 且 `0<max_age<2m`，非 pedantic | `Duplicates = MaxAge` | S158 已验证 |
| `duplicate_window` 缺省且 `max_age>=2m` 或 `max_age=0` | 默认 2m，不报错 | 已验证（INFO 120s） |
| 标记 TTL `>=1s`、`allow_msg_ttl` 非 true，pedantic | 500/10052 `subject delete marker cannot be set if message TTLs are disabled` | 新增同文案 |
| 标记 TTL `>=1s`、TTL 已 true、rollup 非 true，pedantic | 500/10052 `subject delete marker cannot be set if roll-ups are disabled` | 新增同文案 |
| 标记 TTL 非 pedantic | 自动置 `allow_msg_ttl=true`、`allow_rollup_hdrs=true`、`deny_purge=false` | S158 已验证 |
| `allow_msg_schedules=true`、rollup 非 true，pedantic | 500/10052 `message scheduling cannot be set if roll-ups are disabled` | 新增同文案 |
| `allow_msg_schedules=true`，非 pedantic | 自动置 `allow_rollup_hdrs=true`、`deny_purge=false` | 既有实现，INFO 验证 |
| mirror/sources 默认 duplicate window、`duplicate window limits are higher than current limits`、mirror_direct pedantic | 上游有对应分支 | 未实现/未验证 |

## 7. 验证

官方 async-nats 发送 18 个 raw `STREAM.CREATE` 请求并查询 9 个 `STREAM.INFO`：

- **9 个成功**：`limits_negative_non_pedantic`（5 个 limits 均 -2 → INFO 全 -1）、`schedules_non_pedantic`（`allow_msg_schedules:true` → rollup true、deny_purge false）、`pedantic_explicit_dup_ok`（pedantic true、max_age 1s、duplicate_window 1s）、`pedantic_long_max_age_ok`（pedantic true、max_age 180s → duplicate 120s）、`pedantic_limits_ok`（pedantic true，limits 0/-1 → -1）、`pedantic_marker_ok`（pedantic true、marker 1s、allow_msg_ttl/allow_rollup_hdrs true）、`pedantic_schedules_ok`（pedantic true、allow_msg_schedules/allow_rollup_hdrs true）、`pedantic_defaults_ok`（仅 pedantic true → 默认 2m）、`limits_negative_pedantic_false`（pedantic false、5 个 -2 → -1）。
- **9 个错误**：
  - `pedantic_max_msgs_neg`、`pedantic_max_bytes_neg`、`pedantic_max_msg_size_neg`、`pedantic_max_consumers_neg`、`pedantic_max_msgs_per_subject_neg`：**400/10157** `pedantic mode: <field> must be set to -1`；
  - `pedantic_dup_default_small_maxage`：**400/10157** `pedantic mode: duplicate window cannot be bigger than max age`；
  - `pedantic_marker_no_ttl`：**500/10052** `subject delete marker cannot be set if message TTLs are disabled`；
  - `pedantic_marker_no_rollup`：**500/10052** `subject delete marker cannot be set if roll-ups are disabled`；
  - `pedantic_schedules_no_rollup`：**500/10052** `message scheduling cannot be set if roll-ups are disabled`。
- **9 个 `STREAM.INFO` 投影**（S159A/B/C/D/E/F/G/H/I）验证负 limits 归一化、schedules/标记 TTL 联动、显式 duplicate_window 与默认 2m、pedantic 成功路径。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.522.0 原生 Windows `main` run 52851677031、标签 `v0.522.0` run 52851686055 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S159 及全部 566 项测试。

## 8. 边界

- 仅 memory stream、单机、单账户 `$G`、raw `STREAM.CREATE`/`STREAM.INFO`、默认 strict；`pedantic` 仅验证缺省/false/true 在上述字段上的行为，且服务端 `lim.Duplicates=0`、无 mirror/sources。
- 未验证/未实现：`max_duplicate_window`（`lim.Duplicates > 0`）下 `duplicate window limits are higher than current limits` 的 pedantic 分支与 `duplicates window can not be larger then server limit of %v`；mirror/sources 存在时 `duplicate_window` 默认分支；mirror_direct 的 pedantic 差异（`origin stream has direct get set, mirror has it disabled`）；`STREAM.UPDATE` 与 `STREAM.CREATE` 的多错误优先级/顺序组合；limits 与其他字段同时非法时首错顺序；非严格模式、typed async-nats、file storage、重启恢复、多账户/tier、集群/leaf/gateway。
- 未覆盖 S158 的其余边界（pedantic 之外的 marker/schedules/TTL 语义与 UPDATE）、S157 的其余标量边界（array/object、指数/重复键、metadata/consumer_limits/嵌套结构、subjects 默认、枚举 null 等）、S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
