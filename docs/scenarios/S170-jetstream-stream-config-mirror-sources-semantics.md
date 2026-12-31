# S170 JetStream StreamConfig mirror 与 sources 语义校验

**范围**：v0.533.0。补齐 S169 标注为边界的 `checkStreamCfg` mirror/source **配置内在语义**（需要查询其他流的 max_msg_size/mirror_direct 继承、external 前缀与循环检测、运行期复制/溯源见边界）：

- **mirror 语义**（`mirror` 对象存在时，按上游 checkStreamCfg 顺序）：
  - `first_seq > 0` → **400/10143** `stream mirrors can not have first sequence configured`；
  - `sources` 非空 → **400/10031** `stream mirrors can not also contain other sources`；
  - `allow_msg_counter=true` → **400/10173** `stream mirrors can not also calculate counters`；
  - `allow_atomic=true` → **400/10198** `stream mirrors can not also use atomic publishing`；
  - `allow_batched=true` → **400/10209** `stream mirrors can not also use batch publishing`；
  - `allow_msg_schedules=true` → **400/10186** `stream mirrors can not also schedule messages`；
  - `consumer` 存在且以下任一不满足 → **400/10213** `stream mirror consumer config is invalid`：`consumer.name` 为合法资产名；`consumer.deliver_subject` 为合法字面量 subject（`subjectIsLiteral` 且 `IsValidSubject`）；`mirror.opt_start_seq == 0` 且 `mirror.opt_start_time == nil`；`mirror.filter_subject` 为空；
  - `filter_subject` 非空且 `subject_transforms` 非空 → **400/10150** `mirror with multiple subject transforms cannot also have a single subject filter`；
  - `subject_delete_marker_ttl > 0` → **500/10052** `subject delete markers forbidden on mirrors`；
  - `subject_transforms` 逐项：源非空且非法 subject → **400/10151** `mirror transform source: invalid subject <src>`；`ValidateMapping(src,dest)` 失败 → **400/10154** `mirror transform: <ValidateMapping 错误>`；与其余 transform 源 `SubjectsCollide` → **400/10152** `mirror subject filters can not overlap`；
  - `external` 不存在且 `mirror.name` 不是合法资产名 → **400/10142** `mirrored stream name is invalid`。
- **sources 语义**：
  - `sources` 非空且 `allow_msg_schedules=true` → **400/10187** `stream source can not also schedule messages`；
  - 逐 source（按上游顺序）：`name` 非法资产名 → **400/10141** `sourced stream name is invalid`；`composeIName()` 重复 → **400/10140** `duplicate source configuration detected`；`filter_subject` 非空且 transforms 非空 → **400/10144** `source with multiple subject transforms cannot also have a single subject filter`；`filter_subject` 非空且非法 subject → **400/10145** `source transform source: invalid subject <filter>`；transform 源非法 → **400/10145** `source transform source: invalid subject <src>`；`ValidateMapping` 失败 → **400/10146** `source transform: <ValidateMapping 错误>`；transform 源之间 `subjectIsSubsetMatch(src, other)` → **400/10147** `source filters can not overlap`；`consumer` 存在且 `consumer.name` 非资产名 / `deliver_subject` 非法或非字面量 / `opt_start_seq != 0` / `opt_start_time != nil` / `filter_subject` 非空 → **400/10215** `stream source consumer config is invalid`；`composeCName()` 重复 → **400/10216** `duplicate stream source consumer detected`。
- **`composeIName`/`composeCName` 复刻**：`[name][:api][:C=consumerName] <source(s)> <dest(s)>`（空 filter/transform 源归一化为 `>`，transform 源/目标用 `\f` 连接；consumer 名为 `name[:api] consumerName`）。候选以原始 api/consumer 字符串代替上游 `getHash` 仅用于相等比较，语义等价。
- **`duplicate_window` 默认条件**：Go `setStreamDefaults`/`checkStreamCfg` 仅在 `Duplicates==0 && Mirror==nil && len(Sources)==0` 时补默认 2m/`min(max_age,2m)`；候选原在 `js_parse_create` 默认数组和末尾兼容归一化块无条件补默认，现改为 mirror/sources 存在时**不补**（显式 0 也删除以匹配 `omitempty`），`STREAM.INFO` 省略 `duplicate_window`；pedantic "duplicate window cannot be bigger than max age" 同样只对无 mirror/sources 生效。

## 1. 业务流程图

```mermaid
flowchart LR
    A["mirror / sources 配置"] --> B{"mirror 存在?"}
    B -- "是" --> M1["first_seq>0→10143；sources→10031；counter→10173；atomic→10198；batch→10209；schedules→10186"]
    M1 --> M2{"consumer 规则：name/deliver/opt_start/filter"}
    M2 -- "非法" --> E1["400/10213"]
    M2 -- "合法" --> M3{"filter 与 transforms 同时存在?"}
    M3 -- "是" --> E2["400/10150"]
    M3 -- "否" --> M4{"marker TTL>0?"}
    M4 -- "是" --> E3["500/10052 subject delete markers forbidden on mirrors"]
    M4 -- "否" --> M5["transforms：src 10151、ValidateMapping 10154、overlap 10152"]
    M5 --> M6{"external 为空且 name 非资产名?"}
    M6 -- "是" --> E4["400/10142"]
    M6 -- "否" --> S
    B -- "否" --> S["sources 语义"]
    S --> S1["allow_msg_schedules → 10187"]
    S1 --> S2["逐 source：name 10141、重复 10140、filter+transforms 10144、filter 10145、transform 10145/10146、overlap 10147、consumer 10215、consumer 重复 10216"]
    S2 --> D["仅无 mirror/sources 时默认 duplicate_window（否则省略）"]
    D --> OK["STREAM.CREATE 成功 / STREAM.INFO 投影"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_create"] --> B["S166/S169 解码 + subjects 默认/校验"]
    B --> C["默认值与 S164 特性检查（rollup/counter/marker/schedules/async）"]
    C --> D["js_validate_stream_source_semantics"]
    D --> E{"mirror 对象存在?"}
    E -- "是" --> F["互斥与 flag 检查 → consumer → filter+transforms → marker → transforms → mirror name"]
    E -- "否" --> G["sources 检查：allow_msg_schedules → 逐 source 规则"]
    F --> G
    G --> H["末尾兼容归一化：mirror/sources 不补 duplicate_window"]
    H --> I["transform/republish/placement 归一化"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["mirror / sources 配置"] --> Q["js_validate_stream_source_semantics"]
    Q --> R["400/10140-10154、10213-10216；500/10052"]
    Q --> S["composeIName / composeCName 去重键"]
    S --> T["StreaConfig 归一化：duplicate_window 条件"]
    T --> U["STREAM.INFO：mirror/sources 原样、duplicate_window 省略"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant K as checkStreamCfg
    participant M as ValidateMapping
    C->>S: STREAM.CREATE payload（mirror / sources）
    S->>K: checkStreamCfg
    K->>K: mirror 互斥/consumer/filter/marker 规则
    K->>M: 校验 mirror/source SubjectTransforms
    M-->>K: 错误或通过
    K->>K: sources 去重/consumer/重叠/资产名规则
    alt 语义失败
        K-->>C: 400/101xx-102xx 或 500/10052
    else 通过
        K-->>C: stream_create_response / STREAM.INFO（无 duplicate_window）
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant P as js_parse_create
    participant V as js_validate_stream_source_semantics
    C->>S: PUB STREAM.CREATE.<name>
    S->>P: payload、strict
    P->>P: S166/S169 解码 + subjects + 默认值 + S164 特性检查
    P->>V: mirror/sources 语义
    V->>V: mirror 互斥/consumer/transform/marker/name
    V->>V: sources 去重/consumer/overlap/name/schedules
    alt 语义失败
        V-->>C: 400/101xx-102xx 或 500/10052
    else 通过
        P->>P: mirror/sources 不补 duplicate_window
        P-->>C: stream_create_response / STREAM.INFO
    end
```

## 6. 上游依据与对应表

| 检查 | nats-server v2.15.4 | nats-rs v0.533.0 |
| --- | --- | --- |
| mirror + first_seq | 400/10143 `stream mirrors can not have first sequence configured` | 新增同文案 |
| mirror + sources | 400/10031 `stream mirrors can not also contain other sources` | 新增同文案 |
| mirror + counter/atomic/batched/schedules | 400/10173、10198、10209、10186 | 新增同文案 |
| mirror consumer 规则 | `isValidAssetName`/`subjectIsLiteral`+`IsValidSubject`/opt_start 零/filter 空；否则 400/10213 | 新增同文案 |
| mirror filter + transforms | 400/10150 | 新增同文案 |
| mirror marker TTL | 500/10052 `subject delete markers forbidden on mirrors` | 新增同文案 |
| mirror transforms | 10151 source invalid subject、10154 ValidateMapping 错误、10152 overlap | 复用 `js_validate_mapping` 与 `js_subjects_collide` |
| mirror name | external 为空时资产名校验 → 400/10142 | 新增同文案 |
| source name/duplicate | 10141 `sourced stream name is invalid`；10140 `duplicate source configuration detected`（composeIName） | 新增同文案 |
| source filter/transforms | 10144 互斥；10145 filter/src invalid subject；10146 ValidateMapping；10147 overlap（`subjectIsSubsetMatch`） | 新增同文案 |
| source consumer | 10215 invalid；10216 duplicate（composeCName） | 新增同文案 |
| sources + schedules | 400/10187 `stream source can not also schedule messages` | 新增同文案 |
| duplicate_window 默认 | 仅无 mirror/sources 时补默认；否则保持 0（INFO 省略） | 条件默认 + 末尾兼容块条件；显式 0 删除 |
| 跨流检查 | 已存在 source/mirror 的 max_msg_size、mirror_direct 继承/pedantic | 未实现（边界） |
| external 前缀/循环 | external api/deliver 前缀校验、streamSubs 重叠、source/mirror 环检测 | 未实现（边界） |
| 运行期复制/溯源 | mirror consumer、sourcing、transform 应用 | 未实现（边界） |

## 7. 验证

官方 async-nats 发送 37 个 raw `STREAM.CREATE` 请求并查询 8 个 `STREAM.INFO`：

- **8 个成功**：`mirror_valid`（S170A）、`mirror_consumer_valid`（S170B）、`mirror_transform_valid`（S170C）、`mirror_two_transforms`（S170D，两个不重叠 transform）、`sources_valid`（S170E）、`sources_distinct_filters`（S170F，同名 source 不同 filter）、`sources_consumer_valid`（S170G）、`sources_transform_valid`（S170H）。
- **29 个错误**：
  - `mirror_first_seq`（S170I）→ 400/10143；`mirror_with_sources`（S170J）→ 400/10031；`mirror_with_counter`（S170K）→ 400/10173；`mirror_with_atomic`（S170L）→ 400/10198；`mirror_with_batched`（S170M）→ 400/10209；`mirror_with_schedules`（S170N）→ 400/10186；
  - `mirror_consumer_bad_name`（S170O）、`mirror_consumer_bad_deliver`（S170P）、`mirror_consumer_with_opt_start`（S170Q）、`mirror_consumer_with_filter`（S170R）→ 400/10213 `stream mirror consumer config is invalid`；
  - `mirror_filter_and_transforms`（S170S）→ 400/10150；`mirror_marker_ttl`（S170T：`subject_delete_marker_ttl:1000000000`）→ 500/10052 `subject delete markers forbidden on mirrors`；
  - `mirror_transform_invalid_src`（S170U）→ 400/10151 `mirror transform source: invalid subject foo..bar`；`mirror_transform_invalid_dest`（S170V）→ 400/10154 `mirror transform: invalid mapping destination: invalid transform`；`mirror_overlapping_transforms`（S170W）→ 400/10152；`mirror_invalid_name`（S170X）→ 400/10142；
  - `sources_duplicate`（S170Y）→ 400/10140；`source_invalid_name`（S170Z）→ 400/10141；`source_filter_and_transforms`（S170AA）→ 400/10144；`source_invalid_filter`（S170AB）、`source_transform_invalid_src`（S170AC）→ 400/10145；`source_transform_invalid_dest`（S170AD）→ 400/10146；`source_transform_overlap`（S170AE）→ 400/10147；
  - `source_consumer_bad_name`（S170AF）、`source_consumer_bad_deliver`（S170AG）、`source_consumer_with_filter`（S170AH）、`source_consumer_with_opt_start`（S170AI）→ 400/10215；`source_consumer_duplicate`（S170AJ）→ 400/10216；`source_with_schedules`（S170AK）→ 400/10187。
- **8 个 `STREAM.INFO` 投影**（S170A–S170H）验证 mirror/sources 内容与 `duplicate_window` 省略（mirror/sources 流不补默认）。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.533.0 原生 Windows `main` run 52913153477、标签 `v0.533.0` run 52913161837 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S170 及全部 578 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、memory stream、raw `STREAM.CREATE`/`STREAM.INFO`、默认 strict。
- 本轮仅实现上述配置内在语义与 `duplicate_window` 默认条件；未实现：需要查询已存在流的检查（mirror/source 的 max_msg_size 与目标流比较、mirror_direct 继承与 pedantic "origin stream has direct get set..."）、external api/deliver 前缀校验（含与 streamSubs 重叠、与 `$JS.API` 重叠）、source/mirror 环检测、source 元素 null 语义、`STREAM.UPDATE` 路径的 mirror/source 语义与 duplicate_window 默认。
- 未实现 mirror/source 运行期复制/溯源（mirror consumer、sourcing、subject transform 应用、external 域/账户）、typed async-nats、file 存储、集群/leaf/gateway、多账户/tier、慢消费者。
- 未覆盖 S169/S168/S167/S166/S165/S164/S163/S162/S161/S160/S159/S158/S157/S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
