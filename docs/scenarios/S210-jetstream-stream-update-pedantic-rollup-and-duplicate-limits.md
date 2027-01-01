# S210 JetStream STREAM.UPDATE pedantic TTL/rollup 与 duplicate_window 服务端上限

**范围**：v0.573.0。继续对齐 STREAM.UPDATE（并补齐共享的 STREAM.CREATE duplicate 默认与验证）：上游 `checkStreamCfgLocked` 在 pedantic 下对 `subject_delete_marker_ttl` 的 TTL/rollup 依赖、`allow_msg_schedules` 的 rollup 依赖直接报错；服务器配置 `jetstream { limits { duplicate_window: "30s" } }` 会把默认 duplicate 窗口限制到服务端上限，并在 pedantic/显式超限时返回原文案。候选此前在 UPDATE 中无条件自动启用依赖，且 CREATE/UPDATE 的 duplicate 默认与校验均忽略 `max_duplicate_window`。

- **上游依据**：
  - `checkStreamCfgLocked`：`Duplicates == 0` 且无 mirror/sources 时先取 `maxWindow = min(2m, lim.Duplicates)`（`lim.Duplicates > 0`），若默认 `2m > lim.Duplicates` 且 pedantic → `400/10157` `pedantic mode: duplicate window limits are higher than current limits`，否则静默压到 limit；随后若 `max_age != 0 && max_age < maxWindow`，pedantic → `400/10157` `pedantic mode: duplicate window cannot be bigger than max age`，否则取 `Duplicates = max_age`；最终默认值是 `min(max_age, 2m, lim.Duplicates)`（仅当 `max_age != 0` 才可能取 max_age）。
  - 默认值或显式值超过 `lim.Duplicates` → `500/10052` `duplicates window can not be larger then server limit of 30s`（`time.Duration.String()` 输出，例如 `1m0s`、`30s`）。
  - `subject_delete_marker_ttl > 0` 且 `allow_msg_ttl == false`：pedantic → `500/10052` `subject delete marker cannot be set if message TTLs are disabled`，非 pedantic 自动启用 `allow_msg_ttl=true`；`allow_rollup_hdrs == false`：pedantic → `500/10052` `subject delete marker cannot be set if roll-ups are disabled`，非 pedantic 自动设置 `allow_rollup_hdrs=true` 与 `deny_purge=false`。
  - `allow_msg_schedules == true` 且 `allow_rollup_hdrs == false`：pedantic → `500/10052` `message scheduling cannot be set if roll-ups are disabled`，非 pedantic 自动设置 `allow_rollup_hdrs=true`、`deny_purge=false`。
  - UPDATE 请求同样是 `StreamConfigRequest`（`StreamConfig` 与顶层 `Pedantic` 分离），`checkStreamCfg` 先于 `configUpdateCheck`；因此配置了服务端 duplicate 上限时，pedantic UPDATE 即使只改 marker/schedules，也必须显式提供 `duplicate_window <= 30s`，否则会先命中默认 duplicate 的服务器 limit pedantic 错误。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - `js_parse_create` 增加 `max_duplicate_window_ns` 参数，由 `shared.config.jetstream_max_duplicate_window` 传入。仅当无 mirror/sources 且请求 `duplicate_window` 缺省/0 时执行默认化：先判断 `2m > limit` 的 pedantic 错误或压到 limit，再判断 `max_age < maxWindow` 的 pedantic 错误或取 max_age；显式非零窗口不进入默认分支。验证阶段在 `window > max_age` 后、100ms 下限前新增 `window > limit` 的 500/10052 服务端上限错误。
  - UPDATE 分支读取 `max_duplicate_window_ns`；对缺省/0 且无 mirror/sources 的默认分支按同样顺序应用 limit 与 max_age 的 pedantic 错误/归一化；显式窗口只在验证阶段检查服务端上限。
  - UPDATE 的 `subject_delete_marker_ttl > 0` 分支：若 `allow_msg_ttl` 非 true，pedantic 返回 TTL disabled 错误，否则自动启用；若 `allow_rollup_hdrs` 非 true，pedantic 返回 roll-up disabled 错误，否则自动启用并清 `deny_purge`。
  - UPDATE 的 `allow_msg_schedules=true` 分支：若 `allow_rollup_hdrs` 非 true，pedantic 返回 schedules roll-up disabled 错误，否则自动启用并清 `deny_purge`。
  - 修复期间保留显式非零 duplicate 绕过默认分支的约束，S159 的 `pedantic_explicit_dup_ok` 回归通过。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_pedantic_and_duplicate_window_limits_match_reference_nats_server`（S210，1 normalized event）：候选与参考均以 `limits { duplicate_window: "30s" }` 启动，脚本为官方 async-nats 0.53.0：
  - `c0_create_explicit_over_limit`：CREATE S210C `duplicate_window=60s` 非 pedantic → 500/10052 `duplicates window can not be larger then server limit of 30s`。
  - `c1_create_defaulted_to_server_limit` 与 INFO：CREATE S210C 省略 duplicate → 成功且 `duplicate_window=30s`。
  - `c2_create_pedantic_default_over_limit`：CREATE S210D `max_age=10s`、pedantic、省略 duplicate → 400/10157 `pedantic mode: duplicate window limits are higher than current limits`（limit 先于 max_age 判断）。
  - `a_create` 后三个 pedantic UPDATE：`u1_pedantic_marker_ttl_disabled`（显式 duplicate 30s、marker 5s、TTL 缺省）→ 500/10052 TTL disabled；`u2_pedantic_marker_rollup_disabled`（再加 `allow_msg_ttl=true`）→ 500/10052 roll-up disabled；`u3_pedantic_marker_enabled`（TTL+rollup 均 true）→ 成功，INFO 保留 marker/TTL/rollup。
  - `b_create` 后两个 pedantic UPDATE：`u4_pedantic_schedules_rollup_disabled`（显式 duplicate 30s、schedules true、rollup 缺省）→ 500/10052 schedules roll-up disabled；`u5_pedantic_schedules_enabled`（rollup true）→ 成功，INFO 保留 schedules/rollup 且 `deny_purge=false`。
  - `u6_update_explicit_over_limit`（S210C，非 pedantic，duplicate 60s）与 `u7_update_pedantic_explicit_over_limit`（同值加 pedantic）→ 均 500/10052 服务端上限错误；`u8_update_pedantic_default_over_limit`（S210C，pedantic，省略 duplicate）→ 400/10157 默认 duplicate 服务器 limit 错误；最终 INFO 仍为 30s。
  - u1–u5 均显式携带 `duplicate_window=30s`，用于绕过服务端上限触发的默认 duplicate pedantic 错误，隔离目标 marker/schedules 分支。
- **结果与敏感性**：修复前 13 个事件键差异：`a_create`、`b_create`、`c0_create_explicit_over_limit`、`c1_create_defaulted_to_server_limit`、`c1_info_after_create`、`c2_create_pedantic_default_over_limit`、`c_info_after_updates`、`u1_pedantic_marker_ttl_disabled`、`u2_pedantic_marker_rollup_disabled`、`u4_pedantic_schedules_rollup_disabled`、`u6_update_explicit_over_limit`、`u7_update_pedantic_explicit_over_limit`、`u8_update_pedantic_default_over_limit`；u3/u5 原本匹配。用 `HEAD`（v0.572.1）源码重跑重现同样 13 个差异。恢复后 S210、56 项 `stream_` 测试、S158/S159 CREATE 时间/pedantic 回归、S209 与 `jetstream_limits_fields_match_reference_nats_server` 通过。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream 配置 API，无消息发布/交付、无消费者、无 file 数据写入或重启恢复。仅验证上述 UPDATE pedantic TTL/rollup、schedules/rollup 与 `max_duplicate_window=30s` 下 CREATE/UPDATE 默认和超限分支；未覆盖 mirror/sources 与服务端 duplicate 上限组合、marker 与 schedules 同时非法的首错顺序、limit 非整数秒/极大 Go duration 格式、sealed pedantic、镜像相关 pedantic、字段类型/非法 JSON 解码、UPDATE 其余字段完整替换、运行期 transform/republish、年0/负年份、偏移秒、超纳秒、cluster/leaf/gateway、typed async-nats 完整 StreamConfig 路径。
- **结论**：共享 duplicate 默认/验证现遵循服务端 `max_duplicate_window`，UPDATE 的 marker TTL/rollup 与 schedules/rollup pedantic 分支已与上游一致；修复前 13 个差异，回退 v0.572.1 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.CREATE / STREAM.UPDATE 请求"] --> B["解码 StreamConfigRequest，分离 pedantic"]
    B --> C["checkStreamCfg：数值/时间/marker/schedules 默认与校验"]
    C --> D{"服务端 duplicate_window=30s 且默认 2m 更大？"}
    D -- "pedantic" --> E1["400/10157 duplicate window limits are higher than current limits"]
    D -- "非 pedantic" --> F["默认窗口压到 30s；max_age 更小则取 max_age"]
    D -- "显式窗口" --> G{"window > 30s 或 > max_age？"}
    G -- "是" --> E2["500/10052 server limit / max age 错误"]
    G -- "否" --> H["checkStreamCfg 成功"]
    F --> H
    H --> I{"marker TTL 缺 TTL 或 rollup，或 schedules 缺 rollup 且 pedantic？"}
    I -- "是" --> E3["500/10052 marker/schedules 依赖错误"]
    I -- "否" --> J["configUpdateCheck 与保存"]
    J --> K["响应 config 与 INFO"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["进入 duplicate 默认分支"] --> B{"无 mirror/sources 且 duplicate 缺省/0？"}
    B -- "否" --> Z["保留/移除旧窗口或跳过"]
    B -- "是" --> C{"limit > 0 且 2m > limit？"}
    C -- "是且 pedantic" --> E1["400/10157 duplicate window limits are higher than current limits"]
    C -- "是且非 pedantic" --> D["maxWindow = limit"]
    C -- "否" --> D2["maxWindow = 2m"]
    D --> E{"max_age != 0 且 max_age < maxWindow？"}
    D2 --> E
    E -- "是且 pedantic" --> E2["400/10157 duplicate window cannot be bigger than max age"]
    E -- "是且非 pedantic" --> F["Duplicates = max_age"]
    E -- "否" --> G["Duplicates = maxWindow"]
    F --> H["验证 duplicates：负值 / 大于 max_age / 大于服务端 limit / 小于 100ms"]
    G --> H
    Z --> H
    H --> I{"UPDATE 且 marker TTL > 0？"}
    I -- "TTL false 且 pedantic" --> E3["500/10052 subject delete marker cannot be set if message TTLs are disabled"]
    I -- "rollup false 且 pedantic" --> E4["500/10052 subject delete marker cannot be set if roll-ups are disabled"]
    H --> J{"UPDATE 且 schedules=true？"}
    J -- "rollup false 且 pedantic" --> E5["500/10052 message scheduling cannot be set if roll-ups are disabled"]
    J -- "rollup true 或非 pedantic" --> K["按上游自动启用或通过"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["服务端配置 jetstream.limits.duplicate_window=30s"] --> B["ServerConfig.jetstream_max_duplicate_window"]
    C["CREATE/UPDATE 请求 duplicate_window/max_age/pedantic"] --> D["js_parse_create / UPDATE 默认化"]
    B --> D
    D -- "默认 2m > limit 且 pedantic" --> E["400/10157 错误；旧配置不变"]
    D -- "默认合法" --> F["归一化 config：duplicate_window=min(max_age,2m,30s)"]
    D -- "显式窗口" --> G["验证窗口"]
    F --> G
    G -- "window > 30s" --> H["500/10052 server limit 错误；旧配置不变"]
    G -- "合法" --> I["保存 StreamConfig 与 metadata"]
    I --> J["CREATE/UPDATE 响应 config"]
    J --> K["STREAM.INFO 投影"]
    E --> L["INFO 仍为旧配置或不存在"]
    H --> L
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant K as checkStreamCfg
    participant M as StreamConfig 与 lim.Duplicates
    C->>S: STREAM.CREATE S210C duplicate_window=60s
    S->>K: checkStreamCfg（limit=30s）
    K-->>S: 500/10052 duplicates window can not be larger then server limit of 30s
    C->>S: STREAM.CREATE S210C 省略 duplicate_window
    S->>K: 默认 maxWindow=min(2m,30s)
    K->>M: 保存 duplicate_window=30s
    S-->>C: stream_create_response duplicate_window=30s
    C->>S: STREAM.CREATE S210D pedantic max_age=10s 省略 duplicate
    K-->>S: 400/10157 duplicate window limits are higher than current limits
    C->>S: STREAM.UPDATE S210A pedantic marker=5s
    K-->>S: 500/10052 subject delete marker cannot be set if message TTLs are disabled
    C->>S: STREAM.UPDATE S210B pedantic schedules=true
    K-->>S: 500/10052 message scheduling cannot be set if roll-ups are disabled
    C->>S: STREAM.UPDATE S210C duplicate_window=60s
    K-->>S: 500/10052 duplicates window can not be larger then server limit of 30s
    C->>S: STREAM.UPDATE S210C pedantic 省略 duplicate
    K-->>S: 400/10157 duplicate window limits are higher than current limits
    C->>S: STREAM.INFO S210C
    S-->>C: duplicate_window=30s 的未变配置
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.573.0
    participant P as js_parse_create / UPDATE duplicate 分支
    participant M as 配置与状态
    C->>S: STREAM.CREATE S210C duplicate_window=60s
    S->>P: max_duplicate_window_ns=30s；显式窗口进入验证
    P-->>S: 500/10052 server limit of 30s 错误
    C->>S: STREAM.CREATE S210C 省略 duplicate_window
    S->>P: 无 mirror/sources 且窗口为 0，默认 maxWindow=min(2m,30s)
    P->>M: 保存 duplicate_window=30s
    S-->>C: stream_create_response duplicate_window=30s
    C->>S: STREAM.CREATE S210D pedantic max_age=10s 省略 duplicate
    P-->>S: 400/10157 duplicate window limits are higher than current limits
    C->>S: STREAM.UPDATE S210A pedantic marker=5s
    S->>P: duplicate=30s 显式；marker 分支检查 TTL 依赖
    P-->>S: 500/10052 subject delete marker cannot be set if message TTLs are disabled
    C->>S: STREAM.UPDATE S210B pedantic schedules=true
    S->>P: duplicate=30s 显式；schedules 分支检查 rollup 依赖
    P-->>S: 500/10052 message scheduling cannot be set if roll-ups are disabled
    C->>S: STREAM.UPDATE S210C duplicate_window=60s
    P-->>S: 500/10052 duplicates window can not be larger then server limit of 30s
    C->>S: STREAM.UPDATE S210C pedantic 省略 duplicate
    P-->>S: 400/10157 duplicate window limits are higher than current limits
    C->>S: STREAM.INFO S210C
    S-->>C: duplicate_window=30s 的未变配置
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `checkStreamCfgLocked` duplicate 默认的 `lim.Duplicates` 分支 | `js_parse_create` 与 UPDATE 默认分支 | `2m > limit` 时 pedantic 10157 或压到 limit；max_age 更小再取 max_age |
| `checkStreamCfgLocked` `lim.Duplicates > 0 && Duplicates > lim` | CREATE 与 UPDATE 验证 | 500/10052 `duplicates window can not be larger then server limit of 30s` |
| `checkStreamCfgLocked` marker TTL 的 TTL/rollup 分支 | UPDATE marker 块 | pedantic 500/10052 原文案；非 pedantic 自动启用 |
| `checkStreamCfgLocked` schedules 的 rollup 分支 | UPDATE schedules 块 | pedantic 500/10052 原文案；非 pedantic 自动启用并清 deny_purge |
| `jetstream.limits.duplicate_window` | `ServerConfig.jetstream_max_duplicate_window` → `shared.config` | 服务端上限参与 CREATE/UPDATE，不写入 stream config |
| 失败不入库 | CREATE/UPDATE 错误返回路径 | 错误响应且旧配置/INFO 不变 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.573.0。
- **覆盖**：S210C 显式/默认/超限 CREATE 与 UPDATE，S210D pedantic 默认上限，S210A marker TTL/rollup pedantic，S210B schedules/rollup pedantic，以及对应 INFO 投影。
- **未覆盖**：见上方边界；尤其不宣称 mirror/sources 组合、marker 与 schedules 同时非法顺序、sealed/mirror pedantic、字段类型/JSON 解码或 STREAM.UPDATE 其余字段完整替换已完成。
- **托管CI核验**：v0.573.0 原生 Windows `main` run 53167699662、标签 `v0.573.0` run 53167709998 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：共享 duplicate 默认/验证现遵循服务端 `max_duplicate_window`，UPDATE 的 marker TTL/rollup 与 schedules/rollup pedantic 分支已与上游一致；修复前 13 个差异，回退 v0.572.1 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
