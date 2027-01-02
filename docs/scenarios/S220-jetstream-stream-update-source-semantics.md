# S220 JetStream STREAM.UPDATE sources 语义校验

**范围**：v0.583.0。上游 `jsStreamUpdateRequest` 对请求 StreamConfig 调用 `checkStreamCfg`，`mset.updatePedantic` 内 `configUpdateCheckLocked` 再调用 `checkStreamCfgLocked`；因此 source 名称、重复配置、filter/transform 组合、subject transform 合法性/重叠、consumer 配置与 `allow_msg_schedules` 冲突同样适用于 UPDATE。候选的 `js_parse_create` 已调用 `js_validate_stream_source_semantics`，但 UPDATE 只调用共享解码/类型校验 `js_validate_stream_create_config_fields`，随后合并配置，未调用该语义校验，导致非法 sources 可通过 UPDATE 写入并改变流配置。

- **上游依据**：
  - `checkStreamCfgLocked` 中 `len(cfg.Sources) > 0 && cfg.AllowMsgSchedules` → **400/10187** `stream source can not also schedule messages`。
  - 逐 source 检查顺序：
    - `name` 非合法资产名（含空值/null 元素）→ **400/10141** `sourced stream name is invalid`。
    - `src.composeIName()` 重复 → **400/10140** `duplicate source configuration detected`。组合键包含 `name`、external api、consumer name、filter/transform 片段。
    - `filter_subject` 非空且 `subject_transforms` 非空 → **400/10144** `source with multiple subject transforms cannot also have a single subject filter`。
    - `filter_subject` 非空且非法 subject → **400/10145** `source transform source: invalid subject <filter>`。
    - 每个 transform：`src` 非空且非法 subject → **400/10145** `source transform source: invalid subject <src>`；`ValidateMapping(src, dest)` 失败 → **400/10146** `source transform: <错误>`。
    - 同一 source 的 transforms 两两 `subjectIsSubsetMatch` 重叠 → **400/10147** `source filters can not overlap`。
    - `consumer` 存在时：consumer name 非法资产名、deliver_subject 非合法字面量/非法 subject、source `opt_start_seq != 0` 或 `opt_start_time != nil`、或 `filter_subject` 非空 → **400/10215** `stream source consumer config is invalid`。
    - 多个 source 复用同一 `composeCName()` → **400/10216** `duplicate stream source consumer detected`。
  - 这些检查位于 `checkStreamCfgLocked` 的跨流 `max_msg_size`/external 前缀/环检查之前；UPDATE 的 `stream_update_response` 错误在保存、订阅更新之前返回，旧 config/INFO 不变。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - `js_validate_stream_source_semantics(kind, config)` 已存在并由 CREATE `js_parse_create` 调用；新增 UPDATE 调用，参数 `kind = "stream_update_response"`。
  - 调用位于 UPDATE 合并旧配置、规范化 source 时间戳、对象字段校验之后，`duplicate_window` 默认化与 schedules/rollup 自动归一化之前；使用最终 config 的 sources/mirror 与 `allow_msg_schedules`。
  - 任一语义错误直接返回，不写入 subjects/config；通过后继续既有 UPDATE 校验、S218 跨流校验、S219 subjects 重叠校验与提交。
  - CREATE 路径（S170）、S218 跨流校验、S219 subjects 重叠检查及其他 UPDATE 默认化/不可变语义保持不变。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_source_semantics_matches_reference_nats_server`（S220，1 normalized event，34 个事件键）：
  - 创建 S220REF（`s220ref.>`）及 10 个独立 memory 流 S220A–S220J，确保每个修复前被错误接受的 UPDATE 不会污染后续探针。
  - 10 个 UPDATE 探针：`bad name` → 10141；两个相同 source → 10140；filter + transform → 10144；非法 filter `foo..bar` → 10145；transform 非法 src `foo..bar` → 10145；transform 非法 dest `bad..dest` → 10146；transform 重叠 → 10147；consumer name `bad name` → 10215；两个 source 复用 consumer `C220`（不同 deliver_subject/transform）→ 10216；sources + `allow_msg_schedules=true` → 10187。
  - 每个 UPDATE 后查询对应 STREAM.INFO，验证旧 config/sources 保持不变。
  - 合法控制 `S220VALID` 更新为 `sources:[{"name":"S220REF"}]` 成功，INFO 显示 sources；用于确认新校验不拒绝合法 UPDATE。
- **结果与敏感性**：修复前 **20 个事件键差异**（10 个 UPDATE 与对应的 10 个 INFO）：a–j 的 `*_update_*` 与 `*_info_after_rejected`；合法控制 `valid_update`/`valid_info` 原本匹配。用 `HEAD`（v0.582.0）源码重跑重现同样 20 个差异；恢复后 S220 与 66 项 `stream_` 测试（含 S155–S170、S201–S219）通过。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证 UPDATE 引入的 source 分支语义，未单独覆盖 UPDATE 期 mirror 分支（mirror 对象不可变，非法 mirror 无法从 CREATE 进入正常流）；未覆盖跨账户/cluster、运行期 sourcing/transform 应用、source consumer 实际创建、external 前缀（S218）、file 持久化、typed async-nats 完整路径与消息发布/交付/重启；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：STREAM.UPDATE 现执行与 CREATE 相同的 source 内在语义校验，拒绝非法源名、重复配置、filter/transform 组合/合法性/重叠、非法/重复 consumer 配置及 schedules 冲突，并保持旧配置；修复前 20 个差异可由 v0.582.0 源码重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["async-nats STREAM.UPDATE sources"] --> B["解码请求并合并旧配置"]
    B --> C["对象字段校验"]
    C --> D["js_validate_stream_source_semantics"]
    D -- "失败" --> E["stream_update_response 语义错误；旧配置不变"]
    D -- "通过" --> F["S218 跨流校验与 S219 subjects 重叠校验"]
    F --> G["提交 sources/config 并返回 UPDATE/INFO"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["最终 config.sources"] --> B{"sources 非空且 allow_msg_schedules=true？"}
    B -- "是" --> X1["400/10187"]
    B -- "否" --> C["逐 source"]
    C --> D{"name 合法资产名？"}
    D -- "否" --> X2["400/10141"]
    D -- "是" --> E{"composeIName 重复？"}
    E -- "是" --> X3["400/10140"]
    E -- "否" --> F{"filter 非空且 transforms 非空？"}
    F -- "是" --> X4["400/10144"]
    F -- "否" --> G{"filter 为合法 subject？"}
    G -- "否" --> X5["400/10145"]
    G -- "是" --> H["逐个 transform：src 10145、ValidateMapping 10146、两两重叠 10147"]
    H --> I{"consumer 配置合法且不重复？"}
    I -- "否" --> X6["400/10215 或 400/10216"]
    I -- "是" --> J["下一个 source；全部通过后继续 UPDATE"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["UPDATE 请求 sources/allow_msg_schedules"] --> M["与旧 config 合并并规范化"]
    B["js_validate_stream_source_semantics"] --> C{"名称/重复/filter/transform/consumer/schedules"}
    M --> C
    C -- "错误" --> E["stream_update_response 400/10140-10147、10215、10216、10187；不提交"]
    C -- "通过" --> D["保留最终 sources"]
    D --> F["S218/S219 后续校验并提交"]
    F --> G["UPDATE 响应 / STREAM.INFO"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant L as 已存在流/目标 S220REF
    C->>S: CREATE S220REF 与 S220A..S220J
    C->>S: UPDATE S220A sources=[{name:bad name}]
    S-->>C: 400/10141 sourced stream name is invalid
    C->>S: UPDATE S220B sources 重复 S220REF
    S-->>C: 400/10140 duplicate source configuration detected
    C->>S: UPDATE S220C filter + transforms
    S-->>C: 400/10144
    C->>S: UPDATE S220D filter=foo..bar
    S-->>C: 400/10145
    C->>S: UPDATE S220E transform src=foo..bar
    S-->>C: 400/10145
    C->>S: UPDATE S220F transform dest=bad..dest
    S-->>C: 400/10146
    C->>S: UPDATE S220G overlapping transforms
    S-->>C: 400/10147
    C->>S: UPDATE S220H consumer name=bad name
    S-->>C: 400/10215
    C->>S: UPDATE S220I duplicate consumer C220
    S-->>C: 400/10216
    C->>S: UPDATE S220J sources + allow_msg_schedules
    S-->>C: 400/10187
    C->>S: INFO S220A..S220J
    S-->>C: 旧 config 保持不变
    C->>S: UPDATE S220VALID sources=[S220REF]
    S->>L: 源流存在；语义通过
    S-->>C: update_response 成功并保留 sources
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.583.0
    participant V as js_validate_stream_source_semantics
    participant T as state.js_streams
    C->>S: UPDATE 请求
    S->>S: 合并旧 config、规范化、对象字段校验
    S->>V: kind=stream_update_response，最终 config
    V->>V: schedules 冲突、name、composeIName、filter/transforms、consumer
    alt 语义错误
        V-->>S: Err(400/10140-10147、10215、10216、10187)
        S-->>C: stream_update_response 错误；尚未提交
    else 通过
        V-->>S: Ok
        S->>T: S218 跨流校验与 S219 subjects 重叠校验
        S->>S: 写入最终 subjects/config
        S-->>C: UPDATE 成功
    end
    C->>S: STREAM.INFO
    S-->>C: 拒绝时旧配置，成功时新配置
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `checkStreamCfgLocked` source schedules 冲突 | UPDATE `js_validate_stream_source_semantics` | 400/10187 |
| source `isValidAssetName` | 同一函数 | 400/10141 |
| source `composeIName` 重复 | 同一函数 | 400/10140 |
| source filter + transforms / invalid filter | 同一函数 | 400/10144 / 10145 |
| source transform src/ValidateMapping/overlap | 同一函数复用 `js_validate_mapping`、`js_subject_is_subset_match` | 10145 / 10146 / 10147 |
| source consumer 合法性 / `composeCName` 重复 | 同一函数 | 10215 / 10216 |
| CREATE `js_parse_create` 调用 source 语义 | CREATE 保持调用；UPDATE 新增调用 | 两条路径一致 |
| UPDATE 错误先于保存 | UPDATE 在提交 subjects/config 前调用 | 拒绝时旧 INFO 不变 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.583.0。
- **覆盖**：34 个事件键；10 类 source 语义错误各带拒绝后 INFO；合法 source UPDATE 控制。
- **未覆盖**：见上方边界；不宣称 UPDATE 期 mirror 分支、跨账户/cluster、运行期 sourcing/transform 或 source consumer 实际运行、external 前缀、file 持久化、typed async-nats 完整路径已覆盖。
- **托管CI核验**：v0.583.0 原生 Windows `main` run 53221510906、标签 `v0.583.0` run 53221519987 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：UPDATE 的 sources 语义校验现与 CREATE 一致，语义错误在提交前返回并保持旧配置；修复前 20 个差异，回退 v0.582.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
