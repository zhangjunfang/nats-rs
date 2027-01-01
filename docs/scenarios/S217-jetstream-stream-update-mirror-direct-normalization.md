# S217 JetStream STREAM.UPDATE mirror_direct 与 origin allow_direct 归一化

**范围**：v0.580.0。上游 `checkStreamCfgLocked` 对 mirror stream 会从同账户 origin stream 的 `AllowDirect` 推导 `cfg.MirrorDirect`；pedantic 模式下请求的 `mirror_direct` 与 origin 不一致时返回 `400/10157` `pedantic mode: origin stream has direct get set, mirror has it disabled`。非 pedantic UPDATE 会归一化为 origin 的当前 `allow_direct`（包括 origin 之后切换 allow_direct 的情况），而 `configUpdateCheckLocked` 只比较 `Mirror` 对象本身，不因 `MirrorDirect` 改变而拒绝。候选此前在 UPDATE 中保留旧 `mirror_direct`，从不按 origin 重算，也没有该 pedantic 校验。

- **上游依据**：
  - `StreamConfig.MirrorDirect bool json:"mirror_direct"`（无 omitempty）。镜像创建时 `checkStreamCfgLocked`：`Mirror.External == nil` 且 origin 可查到时，`pedantic && cfg.MirrorDirect != ocfg.AllowDirect` → 400/10157 `pedantic mode: origin stream has direct get set, mirror has it disabled`；随后无条件 `cfg.MirrorDirect = ocfg.AllowDirect`（单机与 clustered lookup 两处）。origin 查不到时 `MirrorDirect` 保留请求值。
  - UPDATE 请求的 `mirror_direct` 是 bool：省略/显式 0 时请求值为 false；`checkStreamCfg` 先按 origin 重算，pedantic 不一致即 10157。`configUpdateCheckLocked` 的镜像不可变检查仅比较 `cfg.Mirror` 与 `old.Mirror`，不比较 `MirrorDirect`；因此非 pedantic UPDATE 可把 `mirror_direct` 更新为 origin 当前值。
  - 成功的 UPDATE 响应 config/INFO 应反映归一化后的 `mirror_direct`；pedantic 10157 错误在保存前返回，原 stream config 不变。
  - 本场景不覆盖 mirror 对象改名/移除、external mirror、origin 不存在、cluster lookup 或 sources 的 direct 推导。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：
  - UPDATE 在取得可变 stream 前，从请求的 `mirror` 对象（仅非 external 且 `name` 存在）在 `state.js_streams` 查找 origin，读取其 `allow_direct` 作为期望值 `update_mirror_direct_expected`；未找到时保持请求值语义。
  - 将 `mirror_direct` 加入 UPDATE 省略时清除的旧可选字段列表，并按 bool 默认化：请求省略/null 时默认 false，显式值保留。
  - 若存在期望值：请求值（默认 false）与 origin 不一致且 `pedantic=true` → 400/10157 原文案；否则把 config 的 `mirror_direct` 写成 origin 当前 `allow_direct`。
  - 保持既有 mirror 不可变校验（仅 `Mirror` 对象）、S200–S216 的默认化/合并/错误路径以及 CREATE 路径（S170/S171）不变。
- **测试**（[tests/websocket.rs](<F:/DSH-code/nats-rs/tests/websocket.rs>)）新增 `stream_update_mirror_direct_normalization_matches_reference_nats_server`（S217，1 normalized event）：
  - `origin_create`：S217O memory allow_direct=true；`mirror_create`：S217M memory mirror S217O；`mirror_info_before` 期望 mirror_direct=true。
  - `m_pedantic_origin_true_keep`：pedantic UPDATE S217M、mirror 不变、mirror_direct=true → 成功（请求值等于 origin）。
  - `origin_disable`：UPDATE S217O allow_direct=false。
  - `m_pedantic_true_vs_origin_false`：pedantic UPDATE S217M mirror_direct=true（origin false）→ 400/10157。
  - `m_nonpedantic_omit_to_false`：非 pedantic UPDATE S217M 省略 mirror_direct、mirror 不变 → 成功且 config mirror_direct=false。
  - `mirror_info_after_false`：确认 INFO mirror_direct=false。
  - `origin_enable_again`：UPDATE S217O allow_direct=true。
  - `m_pedantic_omit_vs_origin_true`：pedantic UPDATE S217M 省略 mirror_direct（请求 false、origin true）→ 400/10157。
  - `m_nonpedantic_omit_to_true`：非 pedantic UPDATE S217M 省略 mirror_direct → 成功且 config mirror_direct=true。
  - `mirror_info_final`：确认 INFO mirror_direct=true。
  - 投影包含 `mirror`、`mirror_direct`、`allow_direct` 等 config 字段；错误探针旧 config 不变。
- **结果与敏感性**：修复前 4 个事件键差异：`m_nonpedantic_omit_to_false`、`m_pedantic_omit_vs_origin_true`、`m_pedantic_true_vs_origin_false`、`mirror_info_after_false`；其余探针原本匹配。用 `HEAD`（v0.579.0）源码重跑重现同样 4 个差异；恢复后 S217 与 63 项 `stream_` 测试（含 S155–S170、S201–S216）通过。共享 `s212_stream_view` 新增 `mirror` 与 `mirror_direct` 投影，由 S212–S217 共同验证。
- **边界**：仅原生 Windows、单机、单账户 `$G`、memory stream 配置 API、默认 strict；仅验证同账户已存在 origin 的 mirror 更新与 mirror_direct 重算；external mirror、origin 不存在、clustered origin lookup、mirror 移除/提升、mirror 改名、source direct、CREATE 路径（S170/S171）、typed async-nats 完整 StreamConfig 路径、file/cluster/leaf/gateway 未覆盖；无消息发布/交付、消费者、重启恢复；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
- **结论**：UPDATE mirror 的 `mirror_direct` 现与上游一样由 origin 的当前 allow_direct 推导，pedantic 不一致返回 400/10157，非 pedantic 归一化并写入响应/INFO；修复前 4 个差异，回退 v0.579.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。

## 1. 业务流程图

```mermaid
flowchart LR
    A["STREAM.UPDATE mirror stream"] --> B["读取请求 mirror（非 external）与 origin stream"]
    B --> C{"origin 存在？"}
    C -- "否" --> D["mirror_direct 保持请求值（省略=false）"]
    C -- "是" --> E["expected = origin.allow_direct"]
    E --> F{"pedantic 且请求 mirror_direct != expected？"}
    F -- "是" --> X["400/10157 origin stream has direct get set, mirror has it disabled"]
    F -- "否" --> G["config.mirror_direct = expected"]
    D --> H["mirror 对象不可变检查等"]
    G --> H
    H --> I["保存并返回 UPDATE/INFO"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["UPDATE 解码请求"] --> B["从请求 mirror 计算 expected = origin.allow_direct"]
    B --> C["合并前移除旧 mirror_direct"]
    C --> D["请求镜像字段合并；省略 mirror_direct 默认 false"]
    D --> E{"expected 存在？"}
    E -- "是" --> F{"pedantic 且 requested != expected？"}
    F -- "是" --> X["400/10157 pedantic 错误"]
    F -- "否" --> G["config.mirror_direct = expected"]
    E -- "否" --> H["保持 requested/default"]
    G --> I["mirror 不可变检查与其他 UPDATE 校验"]
    H --> I
    I --> J["保存/响应"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["origin stream allow_direct"] --> B["UPDATE 预计算 expected"]
    C["请求 mirror 对象 + mirror_direct/pedantic"] --> D["合并与 mirror_direct 默认值"]
    B --> E["pedantic 对比与归一化"]
    D --> E
    E -- "不一致且 pedantic" --> F["400/10157 错误；旧 config/INFO 不变"]
    E -- "通过" --> G["config.mirror_direct = origin.allow_direct"]
    G --> H["UPDATE 响应 / STREAM.INFO"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server v2.15.4
    participant O as origin S217O
    participant M as mirror S217M
    C->>S: CREATE S217O allow_direct=true
    S->>O: 保存 allow_direct=true
    C->>S: CREATE S217M mirror S217O
    S->>M: mirror_direct=true
    S-->>C: info mirror_direct=true
    C->>S: UPDATE S217M pedantic mirror_direct=true
    S->>O: 查 allow_direct=true
    S-->>C: update_response mirror_direct=true
    C->>S: UPDATE S217O allow_direct=false
    C->>S: UPDATE S217M pedantic mirror_direct=true
    S->>O: 查 allow_direct=false
    S-->>C: 400/10157 origin stream has direct get set, mirror has it disabled
    C->>S: UPDATE S217M 非 pedantic 省略 mirror_direct
    S->>O: 查 allow_direct=false
    S-->>C: update_response mirror_direct=false
    C->>S: INFO S217M
    S-->>C: mirror_direct=false
    C->>S: UPDATE S217O allow_direct=true
    C->>S: UPDATE S217M pedantic 省略 mirror_direct
    S-->>C: 400/10157 pedantic 错误
    C->>S: UPDATE S217M 非 pedantic 省略 mirror_direct
    S-->>C: update_response mirror_direct=true
    C->>S: INFO S217M
    S-->>C: mirror_direct=true
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs v0.580.0
    participant V as UPDATE mirror_direct 归一化
    participant O as origin S217O
    C->>S: CREATE S217O allow_direct=true
    C->>S: CREATE S217M mirror S217O
    S-->>C: mirror_direct=true
    C->>S: UPDATE S217M pedantic mirror_direct=true
    S->>V: expected = origin.allow_direct=true
    V-->>S: 请求 true 与 expected 相同
    S-->>C: update_response mirror_direct=true
    C->>S: UPDATE S217O allow_direct=false
    C->>S: UPDATE S217M pedantic mirror_direct=true
    S->>V: expected=false，请求=true 且 pedantic
    V-->>S: 400/10157 错误
    C->>S: UPDATE S217M 非 pedantic 省略 mirror_direct
    S->>V: 请求默认 false，expected=false
    S-->>C: update_response mirror_direct=false
    C->>S: INFO S217M
    S-->>C: mirror_direct=false
    C->>S: UPDATE S217O allow_direct=true
    C->>S: UPDATE S217M pedantic 省略 mirror_direct
    S->>V: 请求默认 false，expected=true 且 pedantic
    V-->>S: 400/10157 错误
    C->>S: UPDATE S217M 非 pedantic 省略 mirror_direct
    S-->>C: update_response mirror_direct=true
    C->>S: INFO S217M
    S-->>C: mirror_direct=true
```

## 6. 与上游对应关系

| 上游位置 | 候选位置 | 对齐内容 |
| --- | --- | --- |
| `checkStreamCfgLocked` mirror origin `AllowDirect` 推导 | UPDATE 预计算 `update_mirror_direct_expected` | 同账户 origin 的 allow_direct 作为期望值 |
| pedantic `MirrorDirect != ocfg.AllowDirect` | UPDATE pedantic 检查 | 400/10157 `pedantic mode: origin stream has direct get set, mirror has it disabled` |
| 非 pedantic `cfg.MirrorDirect = ocfg.AllowDirect` | UPDATE 归一化写入 | 省略/false/true 请求最终按 origin 当前值输出 |
| `unmarshalRequest` bool 默认值 | UPDATE mirror_direct 移除旧值后默认 false | 省略/null 为 false，显式值保留 |
| `configUpdateCheckLocked` 仅比较 Mirror 对象 | 既有 mirror 不可变检查 | 不因 mirror_direct 的 origin 归一化而报 10055 |

## 7. 边界与证据

- **验证目标**：官方 async-nats 0.53.0；参考 nats-server v2.15.4 Windows exe；候选 nats-rs v0.580.0。
- **覆盖**：S217O allow_direct true→false→true 与 S217M mirror 更新，pedantic true/false、mirror_direct 显式 true/省略，以及 INFO before/after/final。
- **未覆盖**：见上方边界；特别不宣称 external mirror、origin 不存在、clustered lookup、mirror 移除/改名、source direct 或 typed async-nats/file/cluster 已完成。
- **托管CI核验**：v0.580.0 原生 Windows `main` run 53206328089、标签 `v0.580.0` run 53206335149 均 completed successfully（未使用 WSL/Kiri）。

- **结论**：UPDATE mirror 的 `mirror_direct` 现与上游一样由 origin 当前 allow_direct 推导，pedantic 不一致返回 400/10157，非 pedantic 归一化并写入响应/INFO；修复前 4 个差异，回退 v0.579.0 源码可重现；该增量不代表完整 nats-server v2.15.4 1:1 或 1.0。
