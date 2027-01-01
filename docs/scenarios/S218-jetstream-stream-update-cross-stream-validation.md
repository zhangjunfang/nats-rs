# S218 JetStream STREAM.UPDATE 跨流校验

**范围**：v0.581.0。上游 `jsStreamUpdateRequest` 在查找流之前先对请求配置调用 `checkStreamCfg`，随后 `mset.updatePedantic` 内的 `configUpdateCheckLocked` 再次调用 `checkStreamCfgLocked`；镜像/源的最大消息大小、external 前缀与 source/mirror 环检测因此同样适用于 UPDATE。候选此前只有 STREAM.CREATE 调用共享函数 `js_validate_stream_cross_stream`，UPDATE 路径未调用，S217 也只补了 `mirror_direct` 归一化，因此 UPDATE 可把 mirror/source 的 `max_msg_size` 降到目标流之下、加入非法或重叠的 external 前缀、闭合 source 环，并在返回错误前部分修改流配置。

- **上游依据**：
  - `jsStreamUpdateRequest` 解码 `StreamConfigRequest` 后，先执行 `checkStreamCfg(&ncfg.StreamConfig, acc, ncfg.Pedantic)`，再校验 subject 中的流名与请求名一致并查找 mset；`mset.updatePedantic` 调用的 `configUpdateCheckLocked` 开头再次执行 `checkStreamCfgLocked`。
  - `checkStreamCfgLocked` 对非 external mirror：origin 存在且 `mirror.max_msg_size > 0 && origin.max_msg_size > 0 && mirror.max_msg_size < origin.max_msg_size` → **400/10030** `stream mirror must have max message size >= source`；origin 存在时还按 origin 当前 `allow_direct` 归一化 `mirror_direct`（pedantic 不一致 400/10157，S217）。
  - 对非 external source：目标流存在且 `stream.max_msg_size > 0 && target.max_msg_size > 0 && stream.max_msg_size < target.max_msg_size` → **400/10046** `stream source must have max message size >= target`。
  - mirror/source 的 external `deliver` 前缀必须为无通配符的有效 subject：非法 → **400/10024** `stream external delivery prefix <prefix> must not contain wildcards`；与非 external mirror/source 目标流 subjects 冲突 → **400/10022** `stream external delivery prefix <prefix> overlaps with stream subject <subject>`。
  - external `api` 前缀必须为无通配符的有效 subject：非法 → **500/10052** `stream external api prefix "<prefix>" must be a valid subject without wildcards`；与 `$JS.API` 重叠 → **400/10021** `stream external api prefix <prefix> must not overlap with $JS.API`。
  - 从新配置开始 BFS：source 边（非 external）遇到已访问名字且 `filter_subject` 为空或当前节点任一 subject 与 filter `SubjectsCollide` → **500/10052** `detected cycle`；mirror 边（非 external）遇到已访问名字即 **500/10052** `detected cycle`。
  - UPDATE 的错误响应类型为 `stream_update_response`；校验失败发生在 `mset.updatePedantic` 保存前，旧 config 与 INFO 不变。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - `js_validate_stream_cross_stream` 新增 `kind` 参数，函数内全部错误统一使用该响应类型；STREAM.CREATE 传入 `stream_create_response`，UPDATE 传入 `stream_update_response`。
  - UPDATE 先以只读方式取得旧 stream，完成既有配置合并、默认化、S201–S217 校验与 `mirror_direct` 归一化；随后由最终 config 生成最终 `subjects`，把最终 config 移入 `Value::Object` 并以 `update_pedantic` 调用共享跨流校验。
  - 跨流校验失败时直接返回对应错误，不写入 stream，因此旧 config、subjects 与 INFO 保持不变；通过后取回 config，重新取得可变 stream 再提交 subjects/config。
  - 复用 CREATE 的 mirror/source `max_msg_size`、external delivery/api 前缀、前缀重叠与 BFS 环检测；S217 的 `mirror_direct` 推导/错误路径及其他 UPDATE 默认化与不可变检查不变。
  - 校验使用最终合并后的 config（含 `max_msg_size` 的默认/归一化与最终 subjects）；上游在 `checkStreamCfgLocked(new)` 中使用请求配置，候选在此处以最终有效配置比较。单一错误探针与上游一致，但同一请求同时触发既有 UPDATE 后置校验与跨流校验时的错误优先级尚未逐项比较。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_cross_stream_validation_matches_reference_nats_server`（S218，1 normalized event，23 个事件键）：
  - mirror：S218MR `s218mr.>`/`max_msg_size=1024`；S218MM mirror S218MR、`max_msg_size=1024`；UPDATE 降到 512 → 400/10030；INFO 保持 1024；UPDATE 到 1024 的合法控制成功。
  - source：S218SR `s218sr.>`/`max_msg_size=1024`；S218SS source S218SR、`max_msg_size=1024`；UPDATE 降到 512 → 400/10046；INFO 保持 1024。
  - external delivery 通配：S218EX `s218ex.>`；UPDATE 增加 external source，`deliver="s218ex.>"` → 400/10024；INFO 无 sources 变化。
  - external delivery 重叠：S218OS 的内部 source S218OV subjects 为 `s218ov.>`；UPDATE 同时保留内部 source 并加入 `deliver="s218ov"` 的 external source → 400/10022；INFO 保持旧 sources。
  - source 环：S218CA `s218ca.>`，S218CB `s218cb.>` 且 source S218CA；UPDATE S218CA 增加 source S218CB 闭合环 → 500/10052 `detected cycle`；两份 INFO 保持不变。
  - S218 专用投影在共享 S212 视图上增加 `allow_direct`、`max_msg_size`、`sources`，同时观察错误类型、错误码、描述与成功 UPDATE/INFO 的 config。
- **结果与敏感性**：修复前 **10 个事件键差异**：`mirror_update_max_too_small`、`mirror_info_after_rejected`、`source_update_max_too_small`、`source_info_after_rejected`、`external_update_deliver_wildcard`、`external_info_after_rejected`、`overlap_update_deliver_overlap`、`overlap_info_after_rejected`、`cycle_update_source_cycle`、`cycle_info_a_after_rejected`；合法控制 `mirror_update_max_equal_allowed` 原本匹配。用 `HEAD`（v0.580.0）源码重跑重现同样 10 个差异；恢复后 S218 通过，64 项 `stream_` 测试（含 S155–S170、S201–S217）通过。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证已存在本地目标流、external source 前缀语法/重叠与本地 source 环，未建立真实 external 域/账户连接，未覆盖 update 期 api 前缀与 `$JS.API` 重叠、mirror external、clustered assignment 查询、file 持久化、typed async-nats 完整 StreamConfig 路径；未覆盖同一请求多错误时的优先级、消息发布/复制/溯源、消费者或重启恢复。其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：STREAM.UPDATE 现在执行与 CREATE 相同的跨流校验，拒绝会把 mirror/source 最大消息大小降得低于目标、加入非法/重叠 external delivery 前缀或闭合 source 环的更新，并在拒绝时保持旧配置；修复前 10 个差异可由 v0.580.0 源码重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["async-nats STREAM.UPDATE"] --> B["解码请求并校验字段类型"]
    B --> C["合并旧配置并完成默认化"]
    C --> D["既有 UPDATE 校验与 mirror_direct 归一化"]
    D --> E["最终 config/subjects 跨流校验"]
    E -- "失败" --> F["stream_update_response 错误；旧 config/INFO 不变"]
    E -- "通过" --> G["提交 subjects/config"]
    G --> H["返回 UPDATE 响应与后续 INFO"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["最终 config + 最终 subjects"] --> B{"mirror 非 external 且 name 存在？"}
    B -- "是" --> C["收集 origin subjects/max_msg_size/allow_direct"]
    C --> D{"双方 max_msg_size > 0 且 mirror 更小？"}
    D -- "是" --> X1["400/10030 mirror must have max message size >= source"]
    D -- "否" --> E["S217 mirror_direct 已归一化"]
    B -- "否" --> E
    E --> F["遍历非 external sources：收集目标 subjects/max_msg_size"]
    F --> G{"双方 max_msg_size > 0 且 source 更小？"}
    G -- "是" --> X2["400/10046 source must have max message size >= target"]
    G -- "否" --> H["收集 external delivery/api 前缀"]
    H --> I{"delivery 前缀合法且字面量？"}
    I -- "否" --> X3["400/10024 delivery prefix must not contain wildcards"]
    I -- "是" --> J{"delivery 前缀与 streamSubs 冲突？"}
    J -- "是" --> X4["400/10022 delivery prefix overlaps with stream subject"]
    J -- "否" --> K{"api 前缀合法且不与 $JS.API 重叠？"}
    K -- "否" --> X5["500/10052 或 400/10021"]
    K -- "是" --> L["对 source/mirror 边执行 BFS visited 检查"]
    L --> M{"发现 source/mirror 环？"}
    M -- "是" --> X6["500/10052 detected cycle"]
    M -- "否" --> N["跨流校验通过"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["UPDATE 请求字段"] --> M["合并旧 stream config"]
    B["state.js_streams 中 mirror/source 目标流"] --> V["js_validate_stream_cross_stream"]
    M --> S["最终 subjects"]
    S --> V
    M --> V
    V -- "错误" --> E["400/500 错误响应；不写入 stream"]
    V -- "通过" --> W["写入 config 与 subjects"]
    W --> R["UPDATE 响应 config / STREAM.INFO"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant T as 已存在流/目标流
    C->>S: CREATE mirror origin max_msg_size=1024
    C->>S: CREATE mirror stream max_msg_size=1024
    C->>S: UPDATE mirror stream max_msg_size=512
    S->>T: 读取 origin max_msg_size
    T-->>S: 1024
    S-->>C: 400/10030 mirror max message size 不足
    C->>S: CREATE source origin 与 source stream，max_msg_size=1024
    C->>S: UPDATE source stream max_msg_size=512
    S->>T: 读取 target max_msg_size
    T-->>S: 1024
    S-->>C: 400/10046 source max message size 不足
    C->>S: UPDATE 加入 external source deliver=s218ex.>
    S-->>C: 400/10024 delivery prefix 含通配符
    C->>S: UPDATE 保留内部 source 并加入 external source deliver=s218ov
    S->>T: 收集内部 source subjects s218ov.>
    S-->>C: 400/10022 external 前缀与 stream subject 重叠
    C->>S: UPDATE 增加 source 闭合 S218CA→S218CB→S218CA
    S->>T: BFS 访问 source 边并发现已访问节点
    S-->>C: 500/10052 detected cycle
    C->>S: INFO 被拒绝更新的流
    S-->>C: 旧 config/subjects 保持不变
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.581.0
    participant V as 共享跨流校验
    participant T as state.js_streams
    C->>S: UPDATE 请求
    S->>S: 解码、合并旧 config、默认化与既有校验
    S->>S: S217 mirror_direct 归一化并计算最终 subjects
    S->>T: 查询 mirror/source 目标流 subjects 与 max_msg_size
    S->>V: js_validate_stream_cross_stream(kind=stream_update_response)
    V->>V: mirror/source 限值、external 前缀、前缀重叠、BFS 环
    alt 任一项失败
        V-->>S: Err(400/500)
        S-->>C: stream_update_response 错误；尚未提交
    else 全部通过
        V-->>S: Ok
        S->>S: 写入最终 subjects/config
        S-->>C: UPDATE 成功响应
    end
    C->>S: STREAM.INFO
    S->>T: 读取已提交配置
    S-->>C: 旧配置（拒绝时）或新配置（成功时）
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `jsStreamUpdateRequest` → `checkStreamCfg` | UPDATE 共享跨流校验 `kind=stream_update_response` | UPDATE 也执行 mirror/source 限值、external 前缀与环检查 |
| `configUpdateCheckLocked` → `checkStreamCfgLocked` | UPDATE 最终 config 上再次调用共享校验 | 更新期使用最终有效配置，失败不保存 |
| mirror `MaxMsgSize < origin.MaxMsgSize` | `js_validate_stream_cross_stream` mirror 分支 | 400/10030 和原文案 |
| source `MaxMsgSize < target.MaxMsgSize` | 共享函数 source 分支 | 400/10046 和原文案 |
| delivery 前缀合法性/重叠 | 共享函数 delivery 前缀循环 | 400/10024、400/10022 |
| api 前缀合法性/重叠 | 共享函数 api 前缀循环 | 500/10052、400/10021 |
| source/mirror BFS cycle | 共享函数 BFS | 500/10052 `detected cycle` |
| `StreamConfigRequest.Pedantic` | UPDATE `update_pedantic` | 传递到共享校验与 S217 归一化 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.581.0。
- **覆盖**：23 个事件键；mirror/source `max_msg_size` 拒绝、external delivery 通配/重叠拒绝、source 环拒绝、更新后 INFO 不变、合法 mirror 更新控制。
- **未覆盖**：见上方边界；不宣称真实 external 域连接、UPDATE 期 api 前缀检查、cluster lookup、typed async-nats 完整路径、file/cluster/leaf/gateway 或运行期复制已覆盖。
- **托管CI核验**：v0.581.0 原生 Windows `main` run 53211751918、标签 `v0.581.0` run 53211759178 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：UPDATE 跨流校验现与 CREATE 共用同一实现，并在拒绝时保持旧配置；修复前 10 个差异，回退 v0.580.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
