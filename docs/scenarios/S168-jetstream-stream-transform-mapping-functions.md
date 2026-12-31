# S168 JetStream StreamConfig subject_transform 映射函数与 ValidateMapping 完整校验

**范围**：v0.531.0。补齐 S167 标注为边界的 `ValidateMapping`/`NewSubjectTransform` 完整配置校验：映射函数 token、`$N` 旧式占位符、函数参数个数/格式、通配符索引越界与无通配符源的函数限制（消息实际变换/转发行为不在本轮范围，见边界）：

- **transform**：`IsValidSubject(src)`（10155）之后执行完整 `js_validate_mapping`（复刻上游 `ValidateMapping`）：
  - dest token 为空或位于 `>` 之后 → `invalid mapping destination: invalid transform`（token 非空时追加 ` in <token>`）；
  - token 为 `{{...}}` 映射函数形状：`account-hash`/`account-hash-import`/`account-hash-leaf-remote` → `invalid mapping destination: function is not available in this context in <token>`；无法匹配 10 个已知函数正则（`partition`、`wildcard`、`splitFromLeft`、`splitFromRight`、`sliceFromLeft`、`sliceFromRight`、`split`、`left`、`right`、`random`，仅各词首字母大小写不敏感）→ `invalid mapping destination: unknown function in <token>`；
  - 普通 token 含 ASCII 空白（`\t\n\f\r `）→ `invalid mapping destination: invalid transform`（无 token 后缀）；
  - 最后调用 `js_new_subject_transform_error`（复刻非严格 `NewSubjectTransform`）：`dest` 为空合法；`src` 为空等价 `>`；`js_subject_info` 计算合法性/pwc 数/fwc；`dest` 含 pwc 或 fwc 不匹配 → `invalid subject`；
  - 源含 pwc 或 fwc 时逐 dest token 解析函数参数与 `$N`/`$idx` 占位：通配符索引 > 源 pwc 数 → `invalid mapping destination: wildcard index out of range in <token>: [<index>]`；`$N` 旧式格式（非整数 `$xxx` 视为普通 token）同样检查索引；
  - 源无 pwc/fwc 时仅允许 `random`/`partition` 函数，其他函数 → `invalid mapping destination: wildcard index out of range in <token>`；
  - 函数参数校验与上游 `indexPlaceHolders` 一致：`wildcard()` 空参 not enough、`wildcard(1,2)` too many、非整数 invalid arg、`split` 分隔符含空格/点 invalid arg、`left/right/slice/splitFrom` 需要 2 个整数参数、`partition`/`random` 首个整数须可解析且 ≤ MaxInt32、`random` 非 1 个参数报 not enough；
  - transform 语义错误统一包裹为 **400/10156** `stream transform: <ValidateMapping/NewSubjectTransform 错误>`。
- **republish**：`NewSubjectTransform` 校验复用同一 `js_new_subject_transform_error`，任何失败 → **500/10052** `stream configuration for republish with transform from '<src>' to '<dest>' not valid`（不暴露内部错误细节）。
- 合法映射函数的 `src`/`dest` 原样保留并投影到 `STREAM.INFO.config.subject_transform`/`republish`。
- **未实现（边界）**：消息实际按映射函数重写/转发；strict import 变换（`NewSubjectTransformStrict` 的 `{{Wildcard()}}` 限制与"使用全部通配符"错误）；`STREAM.UPDATE` 路径；集群/其他存储。

## 1. 业务流程图

```mermaid
flowchart LR
    A["transform / republish 映射配置"] --> B{"transform?"}
    B -- "是" --> C["IsValidSubject(src) → 10155"]
    C --> D["ValidateMapping：token 循环"]
    D --> D1{"空 token / 在 > 之后?"}
    D1 -- "是" --> E1["invalid mapping destination: invalid transform [in token]"]
    D1 -- "否" --> D2{"{{...}} 映射函数?"}
    D2 -- "account 函数" --> E2["function is not available in this context in token"]
    D2 -- "未知函数" --> E3["unknown function in token"]
    D2 -- "已知函数" --> F
    D2 -- "普通 token" --> D3{"含 ASCII 空白?"}
    D3 -- "是" --> E4["invalid mapping destination: invalid transform"]
    D3 -- "否" --> F["NewSubjectTransform 校验"]
    B -- "否" --> F
    F --> G{"dest pwc / fwc 不匹配 / 非法 subject?"}
    G -- "是" --> E5["invalid subject"]
    G -- "否" --> H{"源含 pwc/fwc?"}
    H -- "是" --> I["解析 dest 函数/$N；索引 ≤ npwcs"]
    H -- "否" --> J["仅 random/partition 允许"]
    I -- "参数错误" --> E6["invalid mapping destination: ... in token"]
    I -- "索引越界" --> E7["wildcard index out of range in token: [n]"]
    J -- "其他函数" --> E8["wildcard index out of range in token"]
    J --> K["合法"]
    I --> K
    E1 --> X["transform 10156 / republish 10052"]
    E2 --> X
    E3 --> X
    E4 --> X
    E5 --> X
    E6 --> X
    E7 --> X
    E8 --> X
    K --> Y["STREAM.CREATE 成功 / STREAM.INFO 投影"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_create"] --> B["S166 类型/严格未知键校验"]
    B --> C["subjects 默认与校验"]
    C --> D["transform：IsValidSubject(src) → 10155"]
    D --> E["js_validate_mapping：dest token 循环"]
    E --> F["js_mapping_function_token / js_is_account_mapping_function / js_mapping_known_function"]
    F --> G["js_new_subject_transform_error"]
    G --> H["js_subject_info：sv/dv/npwcs/hasFwc"]
    H --> I{"源含 pwc/fwc?"}
    I -- "是" --> J["js_mapping_parse 每 dest token；索引越界检查"]
    I -- "否" --> K["仅 NoTransform/Random/Partition 允许"]
    J --> L["republish：空 src/pedantic/隐式/循环"]
    K --> L
    L --> M["js_new_subject_transform_error → 500/10052"]
    M --> N["写回归一化 src/dest → STREAM.INFO"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["transform src/dest 或 republish src/dest RAW"] --> Q["ValidateMapping：逐 token 扫描 + 函数解析"]
    Q --> R["10156 stream transform: <映射错误>"]
    Q --> S["js_new_subject_transform_error 校验结果"]
    S --> T["republish 10052 ... not valid"]
    S --> U["成功：STREAM.CREATE"]
    U --> V["STREAM.INFO：函数与 $N 原样保留"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant K as checkStreamCfg
    participant V as ValidateMapping
    participant T as NewSubjectTransform
    C->>S: STREAM.CREATE payload（subject_transform / republish）
    S->>K: checkStreamCfg
    K->>K: IsValidSubject(src)
    K->>V: ValidateMapping(src, dest)
    V->>V: token 循环（空/after >、映射函数、account、未知函数、空白）
    V->>T: NewSubjectTransform(src, dest)
    T->>T: subjectInfo、indexPlaceHolders、参数与索引检查
    alt transform 校验失败
        V-->>C: 400/10156 stream transform: <错误>
    else transform 合法
        K->>T: republish NewSubjectTransform
        alt republish 失败
            T-->>C: 500/10052 ... not valid
        else 合法
            K-->>C: stream_create_response / INFO
        end
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant P as js_parse_create
    participant V as js_validate_mapping
    participant T as js_new_subject_transform_error
    C->>S: PUB STREAM.CREATE.<name>
    S->>P: payload、strict
    P->>P: S166 类型校验 + subjects
    P->>V: transform src/dest
    V->>V: token 循环（空/after >、映射函数、account、未知、空白；词首大小写规则）
    V->>T: 逐 dest token js_mapping_parse + js_subject_info
    alt transform 错误
        V-->>C: 400/10156 stream transform: <错误>
    else 合法
        P->>T: republish src/dest
        alt republish 错误
            T-->>C: 500/10052 ... not valid
        else 通过
            P-->>C: stream_create_response / INFO
        end
    end
```

## 6. 上游依据与对应表

| 检查 | nats-server v2.15.4 | nats-rs v0.531.0 |
| --- | --- | --- |
| 空 token / `>` 之后 token | `mappingDestinationErr{t, ErrInvalidMappingDestinationSubject}` → `invalid mapping destination: invalid transform`（token 非空加 ` in <token>`） | `js_validate_mapping` 同文案 |
| 映射函数形状 | `isMappingFunctionToken`：长度 > 4 且首尾 `{{` `}}` | `js_mapping_function_token` 同 |
| account 映射函数 | `{{account-hash()}}`/`-import()`/`-leaf-remote()` → `function is not available in this context in <token>` | `js_is_account_mapping_function` 同 |
| 未知函数 | 不匹配 10 个正则 → `unknown function in <token>` | `js_mapping_known_function` 同 |
| 无空白普通 token | 含 `\t\n\f\r ` → `invalid transform`（无 token） | 同 |
| 函数正则大小写 | 仅词首字母大小写不敏感（如 `Wildcard`/`SplitFromLeft`） | `insensitive` 位置表精确复刻 |
| 函数参数个数/格式 | `wildcard()`/`wildcard(1,2)`/`{{left(1,2)}}`；`partition`/`random` 首参 ∈ int32 | `js_mapping_parse` 同 |
| `$N` 旧式占位 | `$1` → Wildcard 索引；非整数 `$abc` → 普通 token | 同 |
| 源含 pwc/fwc 的索引 | 索引 > npwcs → `wildcard index out of range in <token>: [<n>]` | 同 |
| 源无 pwc/fwc | 仅 `random`/`partition`；其他函数 → `wildcard index out of range in <token>` | 同 |
| dest pwc / fwc 不匹配 | `ErrBadSubject` → `invalid subject` | 同 |
| dest 为空 | 返回 nil（合法） | 同 |
| transform 包装 | 400/10156 `stream transform: <err>` | 同 |
| republish 包装 | 500/10052 `stream configuration for republish with transform from '<src>' to '<dest>' not valid` | 同（内部错误不暴露） |
| strict import 变换 | `NewSubjectTransformStrict`：仅 `{{Wildcard()}}`、使用全部通配符 | 未实现（边界） |
| 消息实际变换/转发 | `Match`/`TransformTokenizedSubject`（partition hash/random、left/right、split、slice） | 未实现（边界） |

## 7. 验证

官方 async-nats 发送 26 个 raw `STREAM.CREATE` 请求并查询 6 个 `STREAM.INFO`：

- **12 个成功**：`transform_wildcard_function`（S168A：`s168a.*`→`s168a.{{wildcard(1)}}`）、`transform_legacy_dollar`（S168B：`s168b.*`→`s168b.$1`）、`transform_partition`（S168C：`s168c.*`→`s168c.{{partition(3,1)}}`）、`transform_split`（S168D：`s168d.*`→`s168d.{{split(1,_)}}`）、`transform_left`（S168E：`s168e.*`→`s168e.{{left(1,2)}}`）、`transform_right`（S168F：`s168f.*`→`s168f.{{right(1,2)}}`）、`transform_random_literal`（S168G：`s168g.old`→`s168g.{{random(10)}}`）、`transform_partition_literal`（S168H：`s168h.old`→`s168h.{{partition(4)}}`）、`transform_wildcard_fwc`（S168I：`s168i.*.>`→`s168i.{{wildcard(1)}}.>`）、`republish_partition`（S168J：subjects `["s168j.>"]`、republish `s168j.*`→`out.{{partition(3,1)}}`）、`republish_wildcard`（S168K：`s168k.*`→`out.{{wildcard(1)}}`）、`republish_random_literal`（S168L：`s168l.old`→`out.{{random(10)}}`）。
- **14 个错误**：
  - transform（全部 400/10156 `stream transform: <err>`）：`transform_unknown_function`（S168M）→ `invalid mapping destination: unknown function in {{bogus(1)}}`；`transform_account_function`（S168N）→ `invalid mapping destination: function is not available in this context in {{account-hash()}}`；`transform_wildcard_index_out_of_range`（S168O）→ `invalid mapping destination: wildcard index out of range in {{wildcard(2)}}: [2]`；`transform_legacy_dollar_out_of_range`（S168P）→ `invalid mapping destination: wildcard index out of range in $2: [2]`；`transform_not_enough_args`（S168Q）→ `invalid mapping destination: not enough arguments passed to the function in {{wildcard()}}`；`transform_too_many_args`（S168R）→ `invalid mapping destination: too many arguments passed to the function in {{wildcard(1,2)}}`；`transform_invalid_arg`（S168S）→ `invalid mapping destination: function argument is invalid or in the wrong format in {{wildcard(x)}}`；`transform_dest_after_fwc`（S168T）→ `invalid mapping destination: invalid transform in x`；`transform_no_wildcard_function`（S168U）→ `invalid mapping destination: wildcard index out of range in {{left(1,2)}}`；`transform_split_invalid_delim`（S168V）→ `invalid mapping destination: function argument is invalid or in the wrong format in {{split(1,a b)}}`；`transform_partition_invalid_arg`（S168W）→ `invalid mapping destination: function argument is invalid or in the wrong format in {{partition(x)}}`。
  - republish（全部 500/10052 `stream configuration for republish with transform from '<src>' to '<dest>' not valid`）：`republish_unknown_function`（S168X：`s168x.*`→`out.{{bogus(1)}}`）、`republish_wildcard_index_out_of_range`（S168Y：`s168y.*`→`out.{{wildcard(2)}}`）、`republish_no_wildcard_function`（S168Z：`s168z.old`→`out.{{left(1,2)}}`）。
- **6 个 `STREAM.INFO` 投影**（S168A/B/C/E/J/K）验证 transform/republish 存在性与 src/dest（`{{wildcard(1)}}`、`$1`、`{{partition(3,1)}}`、`{{left(1,2)}}`、`{{partition(3,1)}}`、`{{wildcard(1)}}`）原样保留。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.531.0 原生 Windows `main` run 52903003184、标签 `v0.531.0` run 52903010174 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S168 及全部 576 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、memory stream、raw `STREAM.CREATE`/`STREAM.INFO`、默认 strict。
- 本轮仅实现配置期 `ValidateMapping`/`NewSubjectTransform` 失败路径与合法判定；消息实际变换/转发（partition hash/random、left/right、split、slice 输出、fwc 尾随 token 保留）未实现/未验证；strict import 变换（`NewSubjectTransformStrict`）未实现。
- 未验证：非 strict/异常映射函数参数极端值（如巨大整数、负索引、空分隔符、多字节字符、混合大小写函数的参考行为）、`$0`/负索引 `$N`、`{{WILDCARD(1)}}` 等词首之外的大写组合的参考行为、dest 含 dot 参数的分词边界、`STREAM.UPDATE`、mirror/sources、typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者。
- 未覆盖 S167/S166/S165/S164/S163/S162/S161/S160/S159/S158/S157/S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
