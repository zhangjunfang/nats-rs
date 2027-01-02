# S226 JetStream mirror/sources 顶层运行时状态投影

**范围**：v0.589.0。上游 `StreamInfo` 顶层包含 `mirror`（`*StreamSourceInfo`）与 `sources`（`[]*StreamSourceInfo`），STREAM.CREATE、STREAM.UPDATE、STREAM.LIST、STREAM.INFO 四类响应都通过 `mset.mirrorInfo()` / `mset.sourcesInfo()` 填充。候选 `js_stream_info` 此前只输出 config/state/created/ts 等字段，对配置了 mirror 或 sources 的流完全省略这两个顶层状态对象，参考与候选的 STREAM API 响应结构不一致。本场景补齐单机 memory 流在无消息、无运行期复制条件下的顶层状态投影。

- **上游依据**：
  - `jetstream_api.go` 的 CREATE（`Mirror: mset.mirrorInfo(), Sources: mset.sourcesInfo()`）、UPDATE、LIST、INFO 四处均把 mirror/sources 写入 `StreamInfo`；两个字段均带 `omitempty`，普通流不输出。
  - `stream.sourceInfo(si)` 输出 `name`、`lag`、`active`、可选 `filter_subject`、可选 `subject_transforms`（元素为 `{src,dest}`）、可选 `external`（`{api,deliver}`）、可选 `error`；`active` 在 `si.last==0` 时为 -1，否则为 `time.Since(last)` 的纳秒时长。`sourcesInfo()` 还仅在持久化 source state 存在时补充 `seq`。
  - `subscribeToStream`/`resetSourceInfo` 在流创建时同步初始化 mirror/sources 状态；实际消费者创建延迟约 100–200ms 异步执行。因此 CREATE 响应中 mirror/sources 已存在（active 通常为 -1），随后 INFO 中 active 变为非负；mirror 的 `filter_subject` 在消费者 setup 时写入，稍后才出现，source 的 `filter_subject`/`subject_transforms` 在 resetSourceInfo 时即已同步写入。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - 新增 `js_stream_source_active_ns(stream)`：从 `stream.created` 计算经过的纳秒数并保证非负，解析失败返回 -1；在无运行期复制的本子集中近似“最近一次 source/mirror 活动时间”。
  - 新增 `js_stream_source_external(external)`：输出 `api`/`deliver`，缺失时为空字符串，保持上游 ExternalStream 字段形状。
  - 新增 `js_stream_source_status(stream, source)`：按上游字段顺序语义输出 `name`、`lag:0`、`active`，按存在性输出 `filter_subject`、`subject_transforms`、`external`。
  - `js_stream_info` 在生成公共响应后，当 config 含 mirror 对象时附加 `mirror`；当 config 含非空 sources 数组时附加 `sources`。该公共函数同时服务 CREATE（`include_created=false`）、INFO、UPDATE 与 LIST item，因此四类响应统一补齐；普通流不增加字段。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_source_status_matches_reference_nats_server`（S226，1 normalized event，14 个事件键）：
  - 创建 origin `S226O`（subjects `s226o.>`）、mirror `S226M`（mirror name `S226O`、filter `s226o.m.>`）、source `S226S`（source name `S226O`、filter `s226o.s.>`）与 transform source `S226T`（subject_transforms `s226o.t.*` → `s226t.out`）。
  - 对 mirror/source/transform 各记录 STREAM.CREATE、轮询至 active 非负后的 STREAM.INFO、同配置 STREAM.UPDATE、STREAM.LIST item 的摘要，另记录 origin 的 CREATE 与 INFO 摘要；事件键为 `origin_create`、`mirror_create/info/update/list`、`source_create/info/update/list`、`transform_create/info/update/list`、`origin_info`。
  - 摘要提取顶层 `mirror`/`sources` 的存在性、name、lag、filter_subject、subject_transforms，并按 `active>=0` 归一化为布尔值；时间戳与其他易变字段不进入事件。mirror 的 CREATE 摘要只比较 presence/name/lag（参考侧 filter 在异步 setup 后才出现）。
- **结果与敏感性**：修复前 **12 个事件键差异**（三个流的 create/info/update/list 全部缺失顶层状态，origin 两个键匹配）。用 `HEAD`（v0.588.0）源码重跑重现同样 12 个差异；恢复后 S226 与 72 项 `stream_` 测试（含 S155–S170、S201–S225）通过。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream、无消息发布、默认 strict；仅验证配置型 mirror/sources 状态投影，不实现流运行期复制/溯源、lag 推进、seq 持久化、error 状态、external 前缀实际跨账户转发、多 source 顺序、file store、集群/重启与 typed async-nats 完整路径。候选的 `lag` 固定为 0、`seq` 不输出、`active` 由流创建时间近似而非真实消费者 setup/消息接收时间；候选 CREATE 响应立即包含 mirror filter_subject，而参考在消费者 setup 后才出现，属于时序边界。其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：配置了 mirror/sources 的流在 CREATE/INFO/UPDATE/LIST 中现与参考一样返回顶层状态对象；无消息初始状态下 name、lag、active 符号、filter_subject 与 subject_transforms 一致；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 origin S226O"] --> B["创建 mirror S226M / source S226S / source S226T"]
    B --> C["STREAM.CREATE 响应"]
    C --> D["STREAM.INFO 轮询到 active>=0"]
    D --> E["STREAM.UPDATE 同配置"]
    E --> F["STREAM.LIST item"]
    C --> G["顶层 mirror/sources 状态"]
    D --> G
    E --> G
    F --> G
    G --> H["与 nats-server v2.15.4 归一化摘要比较"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_stream_info(shared, stream, include_created)"] --> B["config/created/state/cluster/ts 基础响应"]
    B --> C{"config.mirror 为对象？"}
    C -- "是" --> D["附加 mirror = js_stream_source_status"]
    C -- "否" --> E["保持省略 mirror"]
    D --> F{"config.sources 为非空数组？"}
    E --> F
    F -- "是" --> G["附加 sources 数组，逐项 js_stream_source_status"]
    F -- "否" --> H["保持省略 sources"]
    G --> I{"include_created?"}
    H --> I
    I -- "是" --> J["INFO/UPDATE/LIST 响应"]
    I -- "否" --> K["CREATE 响应（did_create，去除 cluster/total 等）"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["stream.created（RFC3339）"] --> B["js_stream_source_active_ns"]
    B --> C["active（纳秒）"]
    D["config.mirror / sources[]"] --> E["js_stream_source_status"]
    D1["filter_subject"] --> E
    D2["subject_transforms[{src,dest}]"] --> E
    D3["external{api,deliver}"] --> E
    C --> E
    E --> F["StreamInfo.mirror / StreamInfo.sources"]
    F --> G["CREATE / INFO / UPDATE / LIST JSON"]
    G --> H["测试摘要（active 归一化为非负布尔）"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant O as S226O
    participant M as S226M/S226S/S226T
    C->>S: CREATE S226O
    C->>S: CREATE S226M mirror S226O filter s226o.m.>
    S->>M: subscribeToStream 初始化 mirror/source 状态
    S-->>C: CREATE 响应含顶层 mirror（active=-1，filter 尚未出现）
    S->>O: 延迟 100-200ms 创建内部 mirror/source consumer
    S->>M: setup 完成后 last.Store(now)，mirror.sf 写入
    C->>S: STREAM.INFO 轮询
    S-->>C: mirror/filter_subject/sources.transforms 可见，active>=0
    C->>S: STREAM.UPDATE 同配置、STREAM.LIST
    S-->>C: 响应均含顶层 mirror/sources（name、lag、active、filter、transforms）
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.589.0
    participant I as js_stream_info
    participant T as js_stream_source_status
    C->>S: CREATE S226M mirror / S226S source / S226T transform
    S->>S: 现有 mirror/sources 配置校验与归一化
    S->>I: 生成响应（CREATE include_created=false）
    I->>T: 传入 stream 与 config.mirror/sources[]
    T-->>I: name、lag=0、active=now-created、filter、transforms
    I-->>C: 顶层 mirror/sources
    C->>S: STREAM.INFO 轮询 active>=0
    S->>I: INFO（include_created=true）
    I-->>C: 同样投影；origin 响应无 mirror/sources
    C->>S: STREAM.UPDATE / STREAM.LIST
    S->>I: 复用 js_stream_info
    I-->>C: 顶层状态保持一致
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `jetstream_api.go` CREATE/UPDATE/LIST/INFO `Mirror: mset.mirrorInfo()` | `js_stream_info` 附加 `mirror` | 四类响应包含顶层 mirror |
| 同上 `Sources: mset.sourcesInfo()` | `js_stream_info` 附加 `sources` | 四类响应包含顶层 sources |
| `sourceInfo(si)` Name/Lag/Active | `js_stream_source_status` | name、lag=0、active 纳秒（近似） |
| `sourceInfo(si)` FilterSubject/SubjectTransforms | 可选 filter_subject/subject_transforms | transform 源映射格式 `{src,dest}` |
| `sourceInfo(si)` External | 可选 external `{api,deliver}` | 投影形状实现，未在场景中差分 |
| `StreamInfo` `omitempty` | 仅 mirror 对象/非空 sources 时输出 | 普通流省略字段 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.589.0。
- **覆盖**：14 个事件键；无消息初始状态的 mirror（filter）、source（filter）、source（subject_transforms）在 CREATE/INFO/UPDATE/LIST 的顶层状态；origin 无字段。
- **未覆盖**：见上方边界；不宣称运行期 mirror/source 复制、lag 推进、seq、error、external 实际转发、file、集群或重启已验证。
- **托管CI核验**：v0.589.0 原生 Windows `main` run 53256127394、标签 `v0.589.0` run 53256133141 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：顶层 mirror/sources 状态字段与参考初始形状一致；修复前 12 个差异，回退 v0.588.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
