# S171 JetStream StreamConfig mirror 与 sources 跨流语义校验

**范围**：v0.534.0。补齐 S170 标注为边界、需要查询已存在流的 checkStreamCfg mirror/source 语义：

- **mirror（external 为空）**：按名查找已存在流（`hasStream`/`getStream`）：
  - 源流存在且 `mirror.max_msg_size > 0 && origin.max_msg_size > 0 && mirror.max_msg_size < origin.max_msg_size` → **400/10030** `stream mirror must have max message size >= source`；
  - 源流存在时 `pedantic && mirror_direct != origin.allow_direct` → **400/10157** `pedantic mode: origin stream has direct get set, mirror has it disabled`（两个方向复用同文案）；
  - 源流存在时非 pedantic 直接继承：`mirror_direct = origin.allow_direct`（即使请求为 true 也会被覆盖为 false）；源流不存在保持请求值。
- **sources（external 为空）**：目标流存在且 `stream.max_msg_size > 0 && target.max_msg_size > 0 && stream.max_msg_size < target.max_msg_size` → **400/10046** `stream source must have max message size >= target`。
- **streamSubs 与 stream record**：上游 `hasStream` 返回目标流 `MaxMsgSize` 与 `Subjects`；候选收集所有不存在的 `external` 的 mirror/source 目标流的 subjects 到 `streamSubs`，用于后续 delivery 前缀重叠检查（当前候选已存在流的 subjects 由 `JsStream.subjects` 提供，`max_msg_size`/`allow_direct` 由归一化 config 读取）。
- **external 前缀**（mirror.external 或任一 source.external 非空时收集非空 `deliver` 到 `deliveryPrefixes`、非空 `api` 到 `apiPrefixes`）：
  - 每个 delivery 前缀：`!IsValidSubject(prefix) || !subjectIsLiteral(prefix)` → **400/10024** `stream external delivery prefix <prefix> must not contain wildcards`；随后对每个 `streamSubs` subject 检查 `SubjectsCollide(subject, format!("{prefix}.{subject}"))` → **400/10022** `stream external delivery prefix <prefix> overlaps with stream subject <subject>`；
  - 每个 api 前缀：`!IsValidSubject(prefix) || !subjectIsLiteral(prefix)` → **500/10052** `stream external api prefix "<prefix>" must be a valid subject without wildcards`（Go `%q` 双引号）；`SubjectsCollide(prefix, "$JS.API")` → **400/10021** `stream external api prefix <prefix> must not overlap with $JS.API`。
- **source/mirror 环检测**：从新 stream 配置开始 BFS（队列节点为 name/subjects/mirror/sources；已访问集合按 name）：
  - 对每条 source 边（external 为空）：source 名已访问 → 若 `source.filter_subject` 为空或当前节点任一 subject 与 filter `SubjectsCollide` → **500/10052** `detected cycle`；否则若该流存在则入队其配置；
  - 对 mirror 边（external 为空）：mirror 名已访问 → **500/10052** `detected cycle`；否则若存在则入队；
  - 覆盖自引用 source（filter 空）与间接 A→B→A 环、mirror A→B→A 环。
- **source 元素 null**：`sources:[null]` → 解码头跳过 null 元素，语义阶段按空 name 判定非法资产名 → **400/10141** `sourced stream name is invalid`（与上游 `src == nil` 分支一致）。
- **处理器接入**：`handle_js_api` 的 STREAM.CREATE 在既有 subjects-overlap 检查之后读取 payload 的 `pedantic` 并调用 `js_validate_stream_cross_stream(&mut config, &subjects, pedantic, &state.js_streams)`；可修改 `config["mirror_direct"]` 以继承源流值。错误统一 `stream_create_response` 类型。

## 1. 业务流程图

```mermaid
flowchart LR
    A["mirror / sources 配置"] --> B{"external 为空?"}
    B -- "是" --> C["按名查找已存在源/目标流"]
    C --> D{"mirror?"}
    D -- "是" --> E{"mirror.max_msg_size < origin.max_msg_size?"}
    E -- "是" --> E1["400/10030"]
    E -- "否" --> F{"pedantic 且 mirror_direct != origin.allow_direct?"}
    F -- "是" --> E2["400/10157 pedantic mode: origin stream has direct get set, mirror has it disabled"]
    F -- "否" --> G["mirror_direct = origin.allow_direct"]
    D -- "source" --> H{"max_msg_size 小于目标流?"}
    H -- "是" --> E3["400/10046"]
    H -- "否" --> I["收集 streamSubs"]
    B -- "否" --> J["收集 api / deliver 前缀"]
    G --> K["external 前缀校验"]
    I --> K
    J --> K
    K --> K1["deliver 非合法字面量 subject → 400/10024"]
    K --> K2["SubjectsCollide(sub, prefix.sub) → 400/10022"]
    K --> K3["api 非合法字面量 subject → 500/10052"]
    K --> K4["SubjectsCollide(api, $JS.API) → 400/10021"]
    K1 --> L["source/mirror 图 BFS 环检测"]
    K2 --> L
    K3 --> L
    K4 --> L
    L --> L1["访问到 visited 节点 → 500/10052 detected cycle"]
    L --> M["STREAM.CREATE 成功 / STREAM.INFO 投影"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["handle_js_api STREAM.CREATE"] --> B["js_parse_create（S166-S170 配置校验）"]
    B --> C["已存在流 subjects 重叠检查 10065"]
    C --> D["读取 payload.pedantic"]
    D --> E["js_validate_stream_cross_stream"]
    E --> F["mirror：hasStream / max_msg_size / mirror_direct 继承或 10157"]
    F --> G["sources：hasStream / max_msg_size"]
    G --> H["external prefixes：deliver/api 校验与重叠"]
    H --> I["BFS：source/mirror 环检测"]
    I --> J["构造 JsStream 并返回 STREAM.INFO"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["新 stream config + subjects + pedantic"] --> Q["js_validate_stream_cross_stream"]
    R["state.js_streams：subjects / max_msg_size / allow_direct / mirror / sources"] --> Q
    Q --> S["config.mirror_direct 继承写入"]
    Q --> T["400/10021-10030、10046、10157；500/10052"]
    S --> U["JsStream.config → STREAM.INFO mirror_direct 投影"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant K as checkStreamCfg
    participant ST as stream lookup
    C->>S: STREAM.CREATE payload（mirror / sources / external）
    S->>K: checkStreamCfg
    K->>ST: hasStream / getStream（Origin/Target）
    ST-->>K: exists、MaxMsgSize、Subjects、AllowDirect
    K->>K: max_msg_size 比较 / mirror_direct 继承或 pedantic 10157
    K->>K: external 前缀校验 / streamSubs 重叠
    K->>ST: BFS 查询 source/mirror 目标流
    alt 校验失败
        K-->>C: 400/100xx 或 500/10052
    else 通过
        K-->>C: stream_create_response / STREAM.INFO
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant H as handle_js_api
    participant P as js_parse_create
    participant X as js_validate_stream_cross_stream
    C->>S: PUB STREAM.CREATE.<name>
    S->>H: payload
    H->>P: 配置校验（S166-S170）
    H->>H: 已存在 subjects 重叠 10065
    H->>X: config、subjects、pedantic、state.js_streams
    X->>X: mirror/source 查找、max_msg_size、mirror_direct 继承/10157
    X->>X: external 前缀校验与 streamSubs 重叠
    X->>X: BFS 环检测（source/mirror）
    alt 失败
        X-->>C: 400/100xx 或 500/10052
    else 通过
        H-->>C: stream_create_response / STREAM.INFO
    end
```

## 6. 上游依据与对应表

| 检查 | nats-server v2.15.4 | nats-rs v0.534.0 |
| --- | --- | --- |
| mirror max_msg_size | 源流存在且 0 < mirror.max_msg_size < origin.max_msg_size → 400/10030 `stream mirror must have max message size >= source` | 新增（查找 `state.js_streams`） |
| mirror_direct 继承 | 源流存在：pedantic 且 mirror_direct != origin.allow_direct → 400/10157；否则 `MirrorDirect = origin.AllowDirect` | 新增，config 写入继承值 |
| source max_msg_size | 目标流存在且 0 < stream.max_msg_size < target.max_msg_size → 400/10046 `stream source must have max message size >= target` | 新增 |
| external delivery 前缀 | 非法/通配 → 400/10024；与 streamSubs 的 `SubjectsCollide(sub, prefix.sub)` → 400/10022 | 新增 |
| external api 前缀 | 非法/通配 → 500/10052（`%q` 引号）；与 `$JS.API` 重叠 → 400/10021 | 新增 |
| streamSubs 来源 | 不存在 external 的 mirror/source 目标流的 `Subjects` | 收集 `stream.subjects` |
| source/mirror 环 | BFS visited name；source 边要求 overlaps(cfg.Subjects, src.FilterSubject)（filter 空为 true）→ 500/10052 `detected cycle`；mirror 边 visited 即环 | 新增 BFS |
| source 元素 null | `src == nil` → 400/10141 | 既有（空 name 判定） |
| 集群查询 | getStream 在集群下按 stream assignment 查询 | 未实现（单节点） |
| 运行期复制/溯源 | mirror consumer/sourcing | 未实现（边界） |

## 7. 验证

官方 async-nats 先创建 5 个 setup 流（S171SRC：`s171src.>`、max_msg_size=100、allow_direct=true；S171SRC2：max_msg_size=100、allow_direct=false；S171CYCLEA：source 指向 S171N；S171MCYCA：mirror 指向 S171O；S171WILD：`s171wild.>`），随后发送 21 个 raw `STREAM.CREATE` 探针并查询 7 个 `STREAM.INFO`：

- **7 个成功**：`mirror_max_ok`（S171B：mirror S171SRC、max_msg_size=100）、`mirror_inherit_direct`（S171C：mirror S171SRC，继承 mirror_direct=true）、`mirror_pedantic_match`（S171E：pedantic=true、mirror_direct=true、mirror S171SRC）、`source_max_ok`（S171G：source S171SRC、max_msg_size=100）、`mirror_missing_origin`（S171R：mirror 不存在的 S171MISSING，mirror_direct 保持 false）、`mirror_external_valid`（S171S：mirror external 合法前缀）、`mirror_inherit_false`（S171T：mirror S171SRC2、请求 mirror_direct=true 被重置为 false）。
- **14 个错误**：`mirror_max_too_small`（S171A）→ 400/10030；`mirror_pedantic_mismatch`（S171D）→ 400/10157 `pedantic mode: origin stream has direct get set, mirror has it disabled`；`source_max_too_small`（S171F）→ 400/10046；`mirror_ext_deliver_wildcard`（S171H）→ 400/10024 `stream external delivery prefix s171h.> must not contain wildcards`；`mirror_ext_api_wildcard`（S171I）→ 500/10052 `stream external api prefix "$JS.EXT.>" must be a valid subject without wildcards`；`mirror_ext_api_overlap`（S171J）→ 400/10021 `stream external api prefix $JS.API must not overlap with $JS.API`；`source_ext_deliver_overlap`（S171K：external source + 非 external source S171WILD）→ 400/10022 `stream external delivery prefix s171wild overlaps with stream subject s171wild.>`；`source_ext_deliver_wildcard`（S171L）→ 400/10024；`source_ext_api_overlap`（S171M）→ 400/10021；`source_cycle`（S171N）→ 500/10052 `detected cycle`；`mirror_cycle`（S171O）→ 500/10052 `detected cycle`；`source_null_element`（S171P）→ 400/10141 `sourced stream name is invalid`；`source_self_cycle`（S171Q）→ 500/10052 `detected cycle`；`mirror_pedantic_false_mismatch`（S171U）→ 400/10157。
- **7 个 `STREAM.INFO` 投影**（S171B/C/E/G/R/S/T）验证 mirror_direct 继承/重置/保持与 max_msg_size、mirror/sources 内容。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.534.0 原生 Windows `main` run 52918179825、标签 `v0.534.0` run 52918188322 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S171 及全部 579 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、memory stream、raw `STREAM.CREATE`/`STREAM.INFO`、默认 strict；仅验证 setup 流存在（memory）的跨流查找。
- 未实现/未验证：集群模式下的 stream assignment 查询与镜像/源远程查询；external 前缀的在集群/账户映射中的实际行为；mirror/source 运行期复制/溯源（mirror consumer、sourcing、subject transform 应用、external 域/账户）；file 存储目标流、`STREAM.UPDATE` 路径的 mirror/source 跨流校验与 mirror_direct 继承；`STREAM.UPDATE` 的 mirror 不可更新错误；typed async-nats、多账户/tier、慢消费者。
- 未覆盖 S170/S169/S168/S167/S166/S165/S164/S163/S162/S161/S160/S159/S158/S157/S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
