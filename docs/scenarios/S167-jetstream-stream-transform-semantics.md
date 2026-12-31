# S167 JetStream StreamConfig subject_transform 与 republish 语义校验

**范围**：v0.530.0。补齐 S166 标注为边界的 `subject_transform` 与 `republish` 语义校验、空 `src` 归一化、pedantic 分支、循环检测与 `NewSubjectTransform` 合法性：

- **transform 语义**（`subject_transform: {src, dest}` 对象存在时）：
  - `src` 非空且 `!IsValidSubject(src)` → **400/10155** `stream transform source: invalid subject <src>`；
  - `dest` 非空且 `!IsValidSubject(dest)` → **400/10156** `stream transform: invalid mapping destination: invalid transform`；
  - 否则 `!NewSubjectTransform(src, dest)`（候选精简规则：src 为空等价于 `>`；dest 含部分通配符 `*` token → 非法；src 与 dest 的 full wildcard `>` 存在性必须一致；其他映射函数 token/占位符未实现）→ **400/10156** `stream transform: invalid subject`。
- **republish 语义**（`republish: {src, dest}` 对象存在时）：
  - `src` 为空：非 pedantic → 归一化为 `">"`；pedantic → **400/10157** `pedantic mode: republish source can not be empty`；
  - 隐式变换：`src == ">" && dest == ">"` 且存在 `subject_transform`、stream `subjects` 恰好 1 个且等于 transform `src`：pedantic → **400/10157** `pedantic mode: implicit republish based on subject transform`；非 pedantic → `src` 与 `dest` 均改为 transform 的 `dest`；
  - 循环检测：`js_subjects_collide(dest, subject)` → **500/10052** `stream configuration for republish destination forms a cycle`；
  - `!NewSubjectTransform(src, dest)` → **500/10052** `stream configuration for republish with transform from '<src>' to '<dest>' not valid`；
  - 末尾把归一化后的 `src`/`dest` 写回 republish 对象，`STREAM.INFO` 投影归一化值。

## 1. 业务流程图

```mermaid
flowchart LR
    A["subject_transform / republish 语义"] --> B{"transform 存在?"}
    B -- "是" --> C{"src 非法?"}
    C -- "是" --> E1["400/10155 invalid subject"]
    C -- "否" --> D{"dest 非法?"}
    D -- "是" --> E2["400/10156 invalid mapping destination"]
    D -- "否" --> F{"NewSubjectTransform 合法?"}
    F -- "否" --> E3["400/10156 invalid subject"]
    F -- "是" --> G["republish 语义"]
    B -- "否" --> G
    G --> H{"src 空?"}
    H -- "pedantic" --> E4["400/10157 republish source can not be empty"]
    H -- "非 pedantic" --> I["src 置 >"]
    H -- "非空" --> J{"隐式 republish?"}
    I --> J
    J -- "pedantic" --> E5["400/10157 implicit republish"]
    J -- "非 pedantic" --> K["src/dest 置 transform dest"]
    J -- "否" --> L["循环检测"]
    K --> L
    L -- "冲突" --> E6["500/10052 forms a cycle"]
    L -- "无冲突" --> M{"republish transform 合法?"}
    M -- "否" --> E7["500/10052 transform ... not valid"]
    M -- "是" --> N["写回归一化 src/dest → STREAM.INFO"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_create"] --> B["js_validate_stream_create_config_fields：S166 类型/严格未知键"]
    B --> C["subjects 默认与校验"]
    C --> D["末尾：删除 null subject_transform/republish"]
    D --> E["transform：src 10155、dest 10156、NewSubjectTransform 10156"]
    E --> F["republish：空 src 归一化/pedantic 10157"]
    F --> G["隐式 transform republish：pedantic 10157 或替换 src/dest"]
    G --> H["循环检测 js_subjects_collide → 500/10052"]
    H --> I["NewSubjectTransform 合法性 → 500/10052"]
    I --> J["写回归一化 src/dest"]
    J --> K["placement 归一化与其余末尾处理"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["subject_transform / republish RAW"] --> Q["js_validate_stream_create_config_fields（S166）"]
    Q --> R["transform 语义：IsValidSubject(src/dest) + NewSubjectTransform 精简规则"]
    R --> S["400/10155 或 400/10156"]
    R --> T["republish src 归一化 > / 隐式 transform 替换"]
    T --> U["js_subjects_collide 循环检测"]
    U --> V["500/10052"]
    U --> W["500/10052 invalid transform 或写回归一化 src/dest"]
    W --> X["STREAM.INFO config 投影"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant K as checkStreamCfg
    participant T as NewSubjectTransform
    C->>S: STREAM.CREATE payload（transform / republish）
    S->>K: checkStreamCfg
    K->>K: IsValidSubject(src/dest)、ValidateMapping
    K->>T: NewSubjectTransform(src, dest)
    alt transform 非法
        T-->>C: 400/10155 或 400/10156
    else transform 合法
        K->>K: republish 空 src 归一化 / pedantic 10157 / 隐式变换 / 循环检测
        K->>T: republish NewSubjectTransform
        alt republish 非法
            T-->>C: 500/10052
        else 合法
            K-->>C: stream_create_response / INFO（归一化 src/dest）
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
    P->>P: S166 类型校验 + subjects 默认/校验
    P->>P: transform：10155/10156 精简 NewSubjectTransform
    P->>P: republish：空 src → >、pedantic 10157、隐式变换替换
    P->>P: 循环检测 500/10052 + republish transform 500/10052
    alt 语义校验失败
        P-->>C: 400/10155-10157 或 500/10052
    else 通过
        P-->>C: stream_create_response / INFO（归一化 src/dest）
    end
```

## 6. 上游依据与对应表

| 检查 | nats-server v2.15.4 | nats-rs v0.530.0 |
| --- | --- | --- |
| transform 源 subject | `IsValidSubject` → 400/10155 `stream transform source: invalid subject` | 新增同文案 |
| transform 目标 subject | `ValidateMapping` 目标非法 → 400/10156 `stream transform: invalid mapping destination: invalid transform` | 新增同文案 |
| transform 映射可创建 | `NewSubjectTransform` 失败 → 400/10156 `stream transform: invalid subject` | 精简规则（dest pwc、fwc 匹配）；映射函数 token 未实现 |
| transform src 为空 | 等价于 `>` | 同 |
| transform dest 为空 | `NewSubjectTransform` 返回 nil, nil（允许） | 同 |
| republish src 为空（非 pedantic） | 置 `">"`，INFO 投影 `">"` | 同 |
| republish src 为空（pedantic） | 400/10157 `pedantic mode: republish source can not be empty` | 同 |
| 隐式 republish（`>`→`>` + transform） | 单 subject 等于 transform src；pedantic → 10157；否则 src/dest 置 transform dest | 同 |
| republish 循环 | `SubjectsCollide(dest, subject)` → 500/10052 `stream configuration for republish destination forms a cycle` | 同 |
| republish transform 非法 | `NewSubjectTransform` 失败 → 500/10052 `stream configuration for republish with transform from '%s' to '%s' not valid` | 同（精确文案） |
| 映射函数 token/占位符 | `partitionMappingFunctionRegEx` 等完整校验 | 未实现（边界） |

## 7. 验证

官方 async-nats 发送 16 个 raw `STREAM.CREATE` 请求并查询 5 个 `STREAM.INFO`：

- **5 个成功**：
  - `transform_wildcard_to_literal`（S167A：`{"src":"s167a.*","dest":"s167a.out"}`；INFO transform src/dest 投影）；
  - `transform_full_wildcard`（S167B：`{"src":"s167b.>","dest":"s167b.out.>"}`；INFO transform src/dest 投影）；
  - `republish_empty_src_non_pedantic`（S167C：subjects `["s167c.>"]`、republish `{"src":"","dest":"out.>"}`；INFO `republish.src=">"`、`dest="out.>"`）；
  - `republish_wildcard_to_literal`（S167D：subjects `["s167d.>"]`、republish `{"src":"s167d.*","dest":"out"}`；INFO src/dest）；
  - `republish_implicit_transform`（S167E：subjects `["s167e.>"]`、transform `{"src":"s167e.>","dest":"out.>"}`、republish `{"src":">","dest":">"}`；INFO republish src/dest 均 `"out.>"`，transform 保持 `s167e.>`→`out.>`）。
- **11 个错误**：
  - `transform_invalid_src`（S167F：`{"src":"foo..bar","dest":"x"}`）→ **400/10155** `stream transform source: invalid subject foo..bar`；
  - `transform_invalid_dest`（S167G：`{"src":"s167g.old","dest":"bad..dest"}`）→ **400/10156** `stream transform: invalid mapping destination: invalid transform`；
  - `transform_dest_two_pwc`（S167H：`{"src":"s167h.*","dest":"s167h.out.*"}`）、`transform_fwc_mismatch`（S167I：`{"src":"s167i.>","dest":"out.*"}`）、`transform_dest_pwc_no_src_pwc`（S167J：`{"src":"s167j.old","dest":"s167j.out.*"}`）→ **400/10156** `stream transform: invalid subject`；
  - `republish_empty_src_pedantic`（S167K：`pedantic:true` + republish `{"src":"","dest":"out.>"}`）→ **400/10157** `pedantic mode: republish source can not be empty`；
  - `republish_implicit_pedantic`（S167L：`pedantic:true` + transform `s167l.>`→`out.>` + republish `>`→`>`）→ **400/10157** `pedantic mode: implicit republish based on subject transform`；
  - `republish_cycle`（S167M：subjects `["s167m.>"]`、republish `{"src":"s167m.>","dest":"s167m.out.>"}`）→ **500/10052** `stream configuration for republish destination forms a cycle`；
  - `republish_invalid_transform`（S167N：subjects `["s167n.>"]`、republish `{"src":"s167n.*","dest":"bad..dest"}`）→ **500/10052** `stream configuration for republish with transform from 's167n.*' to 'bad..dest' not valid`；
  - `republish_invalid_src`（S167O：`{"src":"foo..bar","dest":"out.x"}`）→ **500/10052** `stream configuration for republish with transform from 'foo..bar' to 'out.x' not valid`；
  - `republish_src_fwc_dest_no_fwc`（S167P：`{"src":"s167p.>","dest":"out"}`）→ **500/10052** `stream configuration for republish with transform from 's167p.>' to 'out' not valid`。
- **5 个 `STREAM.INFO` 投影**（S167A–S167E）验证 transform/republish 存在性、src/dest 值与归一化结果。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.530.0 原生 Windows `main` run 52896643917、标签 `v0.530.0` run 52896651082 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S167 及全部 574 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、memory stream、raw `STREAM.CREATE`/`STREAM.INFO`、默认 strict。
- 候选 `js_new_subject_transform_valid` 仅实现本轮规则：`IsValidSubject`（源与目标）、dest 不得含 `*` token、src/dest 的 `>` 存在性一致、空 src 等价于 `>`；未实现上游 `ValidateMapping` 的完整映射函数 token 校验（`$1`/`$2` 等占位符、`split`/`slice`/`left`/`right`/`random`/`partition`/`wildcard` 等映射函数与其参数索引）及 `NewSubjectTransform` 的完整通配符 token 数量/位置规则。
- 未验证：transform/republish 的实际消息变换与转发行为、republish 多 subject 隐式条件边界、非 pedantic 的 transform 映射函数、`STREAM.UPDATE` 的 transform/republish 语义、其他嵌套结构（`mirror`/`sources`）、typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者。
- 未覆盖 S166/S165/S164/S163/S162/S161/S160/S159/S158/S157/S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
