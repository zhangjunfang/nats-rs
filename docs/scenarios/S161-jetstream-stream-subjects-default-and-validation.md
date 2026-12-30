# S161 JetStream Stream 默认 subjects 与 subject 校验

**范围**：v0.524.0。补齐 `STREAM.CREATE` 的 `subjects` 默认与 `checkStreamCfg`/`addStream` 的 subject 校验：

- **默认**：`len(cfg.Subjects) == 0` 且 `Mirror == nil` 且 `len(Sources) == 0` 时，上游执行 `cfg.Subjects = append(cfg.Subjects, cfg.Name)`；缺失、`null`、空数组都得到 `[stream name]`。候选此前返回自定义 400/10003 `subjects must be specified for streams`，本轮改为默认 `[name]` 并写入配置投影。
- **合法性**（`IsValidSubject`）：空串、空 token（`foo..bar`、前置/尾随 `.`）、token 内空白（空格、`\t`、`\n`、`\r`、`\f`）、`>` 不在最后一个 token 均无效 → **500/10052** `invalid subject`。`*`/`>` 只有作为完整 token 才是通配符，内嵌 `*` 的 token 按字面量字符处理。
- **重复**：上游在循环中以「当前 subject 与后续 subject 的 `SubjectsCollide`」检查重叠，早于 `dset` 的 `duplicate subjects detected` 检查；因此字面量精确重复实际返回 **500/10052** `subject "<x>" overlaps with "<x>"`。候选按相同顺序移植，保留 `duplicate subjects detected` 分支但精确重复会先触发 overlap 文案。
- **成对重叠**：`SubjectsCollide`（`*` 匹配恰一个 token、`>` 匹配余下 token）→ **500/10052** `subject "<subj>" overlaps with "<tsubj>"`，其中 `<subj>` 为循环当前项、`<tsubj>` 为其后第一个碰撞项。例：`["s161r.*","s161r.one"]` 返回 `subject "s161r.*" overlaps with "s161r.one"`；反向顺序返回 `subject "s161t.one" overlaps with "s161t.*"`。
- **捕获全部 `>`**：`!no_ack` → **500/10052** `capturing all subjects requires no-ack to be true`；`no_ack=true` 但 replicas 非 1（默认 0→1）→ **500/10052** `capturing all subjects requires replicas of 1`。
- **保留命名空间**（`!no_ack` 时）：与 `$JS.>`、`$JSC.>`、`$NRG.>` 重叠 → **500/10052** `subjects that overlap with jetstream api require no-ack to be true`，但 subject 是 `$JS.EVENT.>` 的子集时允许；与 `$SYS.>` 重叠 → **500/10052** `subjects that overlap with system api require no-ack to be true`，但 subject 是 `$SYS.ACCOUNT.>` 的子集时允许。
- **已存在 stream 重叠**：`checkStreamCfg` 通过后，`acc.addStream` 调用 `jsa.subjectsOverlap(cfg.Subjects, nil)`，任一新 subject 与任一已有 stream subject 碰撞（`SubjectsCollide`）→ **400/10065** `subjects overlap with an existing stream`。候选在 handler 中 `STREAM.CREATE` 名称已存在（10058）检查之后、创建 stream 之前加入同样检查。
- 候选原有实现只做「subjects 为空则报错」，完全没有合法性、重复/重叠、保留命名空间、`>` 与已有 stream 重叠校验；本轮新增 `js_is_valid_subject`、`js_subject_tokens`、`js_subject_wildcards`、`js_subject_tokens_match`、`js_subject_is_subset_match_tokens`、`js_subject_is_subset_match`、`js_subjects_collide` 并按上游顺序接入 `js_parse_create`，在 handler 接入 10065 检查。

## 1. 业务流程图

```mermaid
flowchart LR
    A["subjects 字段"] --> B{"缺失/null/[]?"}
    B -- "是" --> D["默认 [stream name]"]
    B -- "否" --> C{"IsValidSubject?"}
    C -- "否" --> E1["500/10052 invalid subject"]
    C -- "是" --> F{"捕获全部 `>` / 保留命名空间规则失败?"}
    F -- "是" --> E2["500/10052 capture/reserved 文案"]
    F -- "否" --> G{"与后续 subject 碰撞?"}
    G -- "是" --> E3["500/10052 subject %q overlaps with %q"]
    G -- "否" --> H{"与已有 stream subjects 碰撞?"}
    H -- "是" --> E4["400/10065 subjects overlap with an existing stream"]
    H -- "否" --> I["创建 stream 并投影 INFO subjects"]
    D --> H
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_create：提取 subjects"] --> B{"为空?"}
    B -- "是" --> C["subjects=[name]；config.insert subjects"]
    B -- "否" --> D["读取 no_ack（缺省 false）与 num_replicas（0 视作 1）"]
    D --> E["逐项：IsValidSubject → seen → `>` 规则 → 保留命名空间 → 后续成对 SubjectsCollide"]
    E --> F["handler：名称已存在 10058 → 已有 stream subjects 碰撞 10065"]
    C --> F
    F --> G["插入 stream"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["payload subjects"] --> Q["serde_json Value 数组 / 默认 [name]"]
    Q --> R["js_is_valid_subject + 保留命名空间 + SubjectsCollide 成对检查"]
    R --> S["500/10052 本地校验错误"]
    R --> T["已有 stream.subjects 碰撞检查"]
    T --> U["400/10065 subjects overlap with an existing stream"]
    T --> V["stream.subjects / config.subjects → STREAM.INFO"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant K as checkStreamCfg
    participant A as addStream
    C->>S: STREAM.CREATE payload（subjects）
    S->>K: 默认 [name] 或校验 subjects
    alt 本地 subject 校验失败
        K-->>C: 500/10052 invalid / overlap / capture / reserved
    else 本地通过
        S->>A: addStream → subjectsOverlap(existing, nil)
        alt 与已有 stream 重叠
            A-->>C: 400/10065 subjects overlap with an existing stream
        else 无重叠
            A-->>C: stream_create_response
        end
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
    P->>P: subjects 默认 [name] 或本地校验（helpers）
    alt 本地校验失败
        P-->>C: 500/10052
    else 本地通过
        P-->>S: config、subjects
        S->>S: contains_key 10058；已有 stream subjects 碰撞 10065
        S-->>C: stream_create_response
    end
```

## 6. 上游依据与对应表

| 检查 | nats-server v2.15.4 | nats-rs v0.524.0 |
| --- | --- | --- |
| subjects 缺失/null/空数组 | `checkStreamCfg` 置 `[cfg.Name]`（无 mirror/sources） | 默认 `[name]` 并写入 config |
| `IsValidSubject` | 空串/空 token/空白/`>` 非末尾 → 500/10052 `invalid subject` | 新增 `js_is_valid_subject` 同规则 |
| 精确重复 | 先成对 overlap 检查 → `subject "x" overlaps with "x"` | 按上游顺序先成对检查；duplicate 分支保留 |
| 成对重叠 | `SubjectsCollide` → 500/10052 `subject "<subj>" overlaps with "<tsubj>"` | 移植 token 级 `js_subjects_collide`，文案顺序一致 |
| `>` 捕获全部 | no_ack 必需；replicas 归一化后必须为 1 | 新增同检查 |
| 保留 `$JS.>`/`$JSC.>`/`$NRG.>` | no_ack 必需；`$JS.EVENT.>` 子集例外 | 新增同检查与例外 |
| 保留 `$SYS.>` | no_ack 必需；`$SYS.ACCOUNT.>` 子集例外 | 新增同检查与例外 |
| 已有 stream 重叠 | `addStream` 的 `subjectsOverlap` → 400/10065 | handler 在 10058 后检查并返回 10065 |

## 7. 验证

官方 async-nats 发送 26 个 raw `STREAM.CREATE` 请求并查询 7 个 `STREAM.INFO`：

- **7 个成功**：`subjects_default_missing`、`subjects_default_null`、`subjects_default_empty`（INFO subjects 均为 `[流名]`）、`subjects_literal_ok`（`["s161d.one","s161d.two"]`）、`subjects_wildcards_ok`（`["s161e.*","s161f.>"]`）、`js_event_allowed`（`["$JS.EVENT.>"]` 即使 no_ack=false 也允许）、`sys_account_allowed`（`["$SYS.ACCOUNT.>"]` 即使 no_ack=false 也允许）。
- **19 个错误**：
  - `invalid_empty_string`、`invalid_double_dot`、`invalid_leading_dot`、`invalid_trailing_dot`、`invalid_space`、`invalid_gt_not_last`、`invalid_tab`：**500/10052** `invalid subject`；
  - `duplicate_subjects`：**500/10052** `subject "s161q.a" overlaps with "s161q.a"`；
  - `overlap_star_literal`、`overlap_gt_literal`、`overlap_literal_first`：**500/10052** `subject "<subj>" overlaps with "<tsubj>"`；
  - `capture_all_no_ack_false`：**500/10052** `capturing all subjects requires no-ack to be true`；
  - `capture_all_replicas`：**500/10052** `capturing all subjects requires replicas of 1`；
  - `js_reserved`、`jsc_reserved`、`nrg_reserved`：**500/10052** `subjects that overlap with jetstream api require no-ack to be true`；
  - `sys_reserved`：**500/10052** `subjects that overlap with system api require no-ack to be true`；
  - `capture_all_existing_overlap`（S161H，`>`、no_ack=true）：**400/10065** `subjects overlap with an existing stream`（与先前创建的 S161A–G 重叠）；
  - `sys_no_ack_existing_overlap`（S161I，`$SYS.>`、no_ack=true）：**400/10065** `subjects overlap with an existing stream`（与 S161G 的 `$SYS.ACCOUNT.>` 重叠）。
- **7 个 `STREAM.INFO` 投影**（S161A–S161G）验证默认 `[name]`、字面量/通配符列表、`$JS.EVENT.>` 与 `$SYS.ACCOUNT.>` 的允许结果。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.524.0 原生 Windows `main` run 52862591444、标签 `v0.524.0` run 52862602905 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S161 及全部 568 项测试。

## 8. 边界

- 仅 memory stream、单机、单账户 `$G`、raw `STREAM.CREATE`/`STREAM.INFO`、默认 strict；本测试矩阵中 `>` 与 `$SYS.>` 在 no_ack=true 时的**独立成功创建**未验证（在已存在其他 stream 的同一服务器上被 10065 拦截；本地 subject 规则通过由参考结果确认），`$JS.>`/`$JSC.>`/`$NRG.>` 在 no_ack=true 下的成功创建同样未验证。
- 未验证：`subjects` 数组 null 元素（候选当前过滤 null，Go 会解为 `""` 并报 invalid subject）、非 ASCII/控制字符细节、`subjects` 含 `>` 且 replicas 为 0/负数的归一化顺序、subject 变换/republish/source 的 subject 规则、mirror/sources 存在时的默认与 10065、`JSMaxNameLen`/非法 stream name、`STREAM.UPDATE` 的 subject 重叠检查、非严格模式、typed async-nats、file 存储、重启恢复、多账户/tier、集群/leaf/gateway。
- 未覆盖 S160 的其余边界（其他嵌套结构、metadata Unicode/大小、consumer_limits 语义）、S159 的其余边界（max_duplicate_window、mirror_direct pedantic、多错误顺序等）、S158/S157/S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
