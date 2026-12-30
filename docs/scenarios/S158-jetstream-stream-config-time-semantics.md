# S158 JetStream StreamConfig 时间字段语义校验

**范围**：v0.521.0。补齐 `StreamConfig` 的 `max_age`、`duplicate_window` 与 `subject_delete_marker_ttl` 在 `checkStreamCfg` 中的语义校验与归一化（默认 `pedantic=false`）：

- `max_age`：`< 0` → **500/10052** `max age can not be negative`；`!= 0 && < 100ms` → **500/10052** `max age needs to be >= 100ms`；`0` 与 `>= 100ms` 合法。
- `duplicate_window` 默认值：上游 `cfg.Duplicates == 0 && Mirror == nil && len(Sources) == 0` 时，`maxWindow = 2m`（受服务端 `lim.Duplicates` 限制），若 `cfg.MaxAge != 0 && cfg.MaxAge < maxWindow` 则 `Duplicates = cfg.MaxAge`（非 pedantic），否则 `Duplicates = maxWindow`；即默认 `min(max_age, 2m)` 或 `2m`。
- `duplicate_window < 0` → **500/10052** `duplicates window can not be negative`；`max_age != 0 && duplicate_window > max_age` → **500/10052** `duplicates window can not be larger then max age`；`duplicate_window > 0 && < 100ms` → **500/10052** `duplicates window needs to be >= 100ms`；`0` 视作默认、`>= 100ms` 且 `<= max_age` 合法。
- `subject_delete_marker_ttl < 0` → **500/10052** `subject delete marker TTL must not be negative`；`> 0 && < 1s` → **500/10052** `subject delete marker TTL must be at least 1 second`；`> 0` 且 `>= 1s` 时非 pedantic 自动置 `allow_msg_ttl=true`，若 `allow_rollup_hdrs` 非 true 则置 `allow_rollup_hdrs=true` 且 `deny_purge=false`（`deny_purge=true` 也会被清除）；`0`/缺失投影为不出现（omitempty）。
- 候选此前已实现 `duplicate_window<100ms`、标记 TTL `<1s` 与自动置 `allow_msg_ttl`/rollup，但用 `as_u64` 忽略负值，且缺少 `max_age` 负值/小于 100ms、`duplicate_window` 负值与大于 `max_age` 的校验，`max_age` 的默认 duplicate window 计算也未拦截非法输入。本轮在 `js_parse_create` 的默认值循环之后、`deny_purge && allow_rollup` 检查之前加入 `max_age`/`duplicate_window` 语义校验；`subject_delete_marker_ttl` 改为 `as_i64`，先判负、再判 `<1s` 并保留既有归一化；移除原先位于后段的 `duplicate_window<100ms` 重复检查。

## 1. 业务流程图

```mermaid
flowchart LR
    A["StreamConfig 时间字段"] --> B{"max_age < 0 或 0 < max_age < 100ms?"}
    B -- "是" --> E1["500/10052 max age ..."]
    B -- "否" --> C{"duplicate_window < 0、> max_age 或 0 < window < 100ms?"}
    C -- "是" --> E2["500/10052 duplicates window ..."]
    C -- "否" --> D{"subject_delete_marker_ttl < 0 或 0 < ttl < 1s?"}
    D -- "是" --> E3["500/10052 subject delete marker TTL ..."]
    D -- "否" --> F["默认 duplicate_window=min(max_age,2m)/2m；标记 TTL 置 allow_msg_ttl=true; rollup=true, deny_purge=false"]
    F --> G["既有 stream 创建与 STREAM.INFO 投影"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_create 默认值循环"] --> B["max_age as_i64：<0 → max age can not be negative；!=0 且 <100ms → max age needs to be >= 100ms"]
    B --> C["duplicate_window as_i64：<0 → duplicates window can not be negative；>max_age → ... larger then max age；>0 且 <100ms → needs to be >= 100ms"]
    C --> D["deny_purge && allow_rollup 检查"]
    D --> E["subject_delete_marker_ttl as_i64：<0 → must not be negative"]
    E --> F["0<ttl<1s → must be at least 1 second"]
    F --> G["ttl>=1s：allow_msg_ttl=true；allow_rollup_hdrs=true、deny_purge=false"]
    G --> H["persist_mode 等后续校验"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["payload RAW"] --> Q["S157 scalar_fields 类型解码"]
    Q --> R["max_age / duplicate_window / subject_delete_marker_ttl"]
    Q --> S["默认值：duplicate_window=min(max_age,120s) 或 120s"]
    R --> T["语义校验：500/10052 文案"]
    S --> T
    T --> U["归一化 config（marker TTL → allow_msg_ttl/rollup/deny_purge）"]
    U --> V["STREAM.INFO 投影"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant K as checkStreamCfg
    C->>S: STREAM.CREATE payload（max_age/duplicate_window/subject_delete_marker_ttl）
    S->>K: config、pedantic=false
    alt 时间语义非法
        K-->>C: 500/10052 max age / duplicates window / subject delete marker TTL
    else 合法
        K->>K: 默认 duplicate_window；标记 TTL 置 allow_msg_ttl 与 rollup/deny_purge
        K-->>C: stream_create_response（STREAM.INFO 投影归一化结果）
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
    P->>P: 默认值循环后校验 max_age / duplicate_window
    P->>P: subject_delete_marker_ttl 负值、<1s 与归一化
    alt 语义校验失败
        P-->>C: 500/10052 ...
    else 通过
        P-->>C: stream_create_response
    end
```

## 6. 上游依据与对应表

| 检查 | nats-server v2.15.4 `checkStreamCfg` | nats-rs v0.521.0 |
| --- | --- | --- |
| `max_age < 0` | 500/10052 `max age can not be negative` | 新增同文案 |
| `max_age != 0 && < 100ms` | 500/10052 `max age needs to be >= 100ms` | 新增同文案 |
| `duplicate_window` 默认 | `Duplicates==0 && Mirror==nil && len(Sources)==0` → `maxWindow=2m`；`MaxAge!=0 && MaxAge<maxWindow` → `Duplicates=MaxAge`；否则 `maxWindow` | 既有默认 `min(max_age,120s)` / 120s，本轮的 9 个 INFO 投影验证一致 |
| `duplicate_window < 0` | 500/10052 `duplicates window can not be negative` | 新增同文案 |
| `max_age != 0 && duplicate_window > max_age` | 500/10052 `duplicates window can not be larger then max age` | 新增同文案 |
| `duplicate_window > 0 && < 100ms` | 500/10052 `duplicates window needs to be >= 100ms` | 既有校验保留并前移 |
| `subject_delete_marker_ttl < 0` | 500/10052 `subject delete marker TTL must not be negative` | 新增同文案 |
| `0 < ttl < 1s` | 500/10052 `subject delete marker TTL must be at least 1 second` | 既有同文案 |
| `ttl >= 1s` | 非 pedantic：`allow_msg_ttl=true`；`allow_rollup_hdrs` 非 true → `allow_rollup_hdrs=true`、`deny_purge=false` | 既有归一化，INFO 投影验证（含 `deny_purge:true` 输入被清除） |
| `lim.Duplicates > 0 && Duplicates > lim` | 500/10052 `duplicates window can not be larger then server limit of %v` | 未实现/未验证（默认 `lim.Duplicates=0`，需 `max_duplicate_window` 配置） |
| pedantic=true | 默认 duplicate window 与标记 TTL/rollup 有 pedantic 报错（如 `duplicate window cannot be bigger than max age`、`subject delete marker cannot be set if message TTLs are disabled`） | 未实现/未验证 |

## 7. 验证

官方 async-nats 发送 17 个 raw `STREAM.CREATE` 请求并查询 9 个 `STREAM.INFO`：

- **9 个成功**：`defaults_ok`（无时间字段 → `max_age=0`、`duplicate_window=120s`、`subject_delete_marker_ttl` 省略、`allow_msg_ttl/allow_rollup_hdrs/deny_purge=false`）、`max_age_default_dup`（1s → duplicate 1s）、`dup_within_max_age`（1.5s / 0.2s）、`min_bounds_ok`（100ms / 100ms）、`long_max_age_default_dup`（180s → duplicate 120s）、`delete_marker_ok`（1s → `allow_msg_ttl=true`、`allow_rollup_hdrs=true`、`deny_purge=false`）、`dup_without_max_age`（2s，无 max_age 正常创建）、`dup_equals_max_age`（1s / 1s）、`delete_marker_deny_purge_ok`（标记 1s + `deny_purge:true` → `allow_msg_ttl=true`、`allow_rollup_hdrs=true`、`deny_purge=false`）。
- **8 个错误**（全部 500/10052）：`max_age_negative`（`max age can not be negative`）、`max_age_too_small`（50ms，`max age needs to be >= 100ms`）、`duplicate_negative`（`duplicates window can not be negative`）、`duplicate_gt_max_age`（max_age 1s / duplicate 2s，`duplicates window can not be larger then max age`）、`duplicate_too_small`（50ms，`duplicates window needs to be >= 100ms`）、`delete_marker_negative`（`subject delete marker TTL must not be negative`）、`delete_marker_too_small`（999999999ns，`subject delete marker TTL must be at least 1 second`）、`duplicate_too_small_with_max_age`（max_age 1s / duplicate 50ms，`duplicates window needs to be >= 100ms`）。
- **9 个 `STREAM.INFO` 投影**（S158A/B/C/D/E/F/G/H/R）验证默认 `duplicate_window`、边界值、标记 TTL 的联动归一化与 `deny_purge` 清除，全部与官方一致。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.521.0 原生 Windows `main` run 52846345170、标签 `v0.521.0` run 52846355511 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S158 及全部 565 项测试。

## 8. 边界

- 仅 memory stream、单机、单账户 `$G`、raw `STREAM.CREATE`/`STREAM.INFO`、默认 strict 且请求 `pedantic` 缺省（false）。
- 未验证/未实现：`pedantic=true` 下的语义分支（默认 duplicate window 小于 max_age 报错、标记 TTL 在 `allow_msg_ttl=false` 或 `allow_rollup_hdrs=false` 时报错等）；`max_duplicate_window` 服务端 `lim.Duplicates` 限制文案；mirror/sources 存在时 `duplicate_window` 默认值的差异；`max_age` 与消费者 TTL、服务端时钟边界；`max_msg_size`/`max_msgs` 等其余数值语义（如 limits `< -1` 的 pedantic 行为）；`STREAM.UPDATE`、非严格模式、typed async-nats、file storage、重启恢复、多账户/tier、集群/leaf/gateway。
- 未覆盖 S157 的其余边界（标量 array/object、指数/负数/重复键、metadata/consumer_limits/嵌套结构、subjects 默认、枚举 null 等）、S156 的其余边界、S155 的其余顶层边界、S154 的其余时间字段边界、S153 的其余类型边界、S152 的重复枚举键、S151 的嵌套未知字段与连续多 JSON、S150 的 pinned id 解除/unpinned advisory/`signalNewMessages`、S149 起始位置选择、S148 其余 action 值、S147 ack_wait 组合、S146 policy 解码其他值、S145 空 token/`foo*bar`/数字 policy、S144 subject filter 组合、S143 多字节/update、Direct 合法语义、Sourcing、priority 完整功能、filter 与 stream subjects 包含关系、no_responders、pause/inactive、heartbeat/重连、动态更新/重载、mirror/source、域切换、并发、慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
