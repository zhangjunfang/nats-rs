# S111 JetStream `DIRECT.GET` batch、pending/last headers 与 EOB

**范围**：v0.474.0。上游依据：`server/stream.go` 的
`processDirectGetRequest`/`processDirectGetLastBySubjectRequest`、
`getDirectRequest`、`genDirectGetHeader` 与 batch/EOB 格式常量。

## 上游行为

- `allow_direct=true` 的 stream 才注册 DIRECT 订阅；缺失/禁用 stream 由核心
  NATS 返回 503 No Responders。
- 请求经 `JSApiMsgGetRequest` 校验（S109）后，`batch` 决定响应模式：
  - `batch == 0`：单消息模式，发送一个 `dg` 响应，无 EOB；
  - `batch != 0`：batch 模式，`batch > 0` 最多发送 batch 条；
    `batch == 1` 仍是 batch 模式（dgb + EOB）；`batch < 0` 不发送消息但发送 EOB；
  - batch 模式与 `last_by_subj` 冲突（`batch > 0` 校验已拒绝）；
  - `multi_last` 走上游 `getDirectMulti`，不属于 batch 路径。
- batch 起始与过滤：
  - 有 `start_time` 时用 `store.GetSeqFromTime` 得到起始序列；
  - 否则 `seq` 为目标起始；`next_by_subj` 提供 subject 过滤（支持通配符）；
  - 删除的序列会被跳过，取下一个存在的消息；
  - batch 第一条即无法找到 → 发送 `404 Message Not Found` 并返回，不发 EOB；
  - 已发送至少一条后耗尽 → 正常结束并发送 EOB。
- batch headers：
  - dgb 在原用户 headers 之后追加 `Nats-Stream`、`Nats-Subject`、
    `Nats-Sequence`、`Nats-Time-Stamp`、`Nats-Num-Pending`、`Nats-Last-Sequence`；
  - 初始 `Nats-Num-Pending` 为 `NumPending(start, next_by_subj, false)`；
  - 仅在 `!no_hdr` 路径中、每条消息生成 headers 前递减 pending（若 >0）；
  - `Nats-Last-Sequence` 是上一条已发送消息的序列（第一条前为 0）；
  - 发送后更新 last sequence 为当前消息序列。
- `max_bytes`：
  - 0 → 使用服务器 `MaxPending`；
  - 每条消息发送后累计 `len(storedSubject) + len(storedHeaders) + len(payload)`；
  - 累计值 ≥ max_bytes 时在发送当前消息后中止，随后发送 EOB。
- EOB：
  - 固定发送 `NATS/1.0 204 EOB`，带 `Nats-Num-Pending` 与
    `Nats-Last-Sequence`，payload 为空；
  - 即使 `no_hdr=true`，EOB 仍带 headers；
  - `no_hdr=true` 时消息帧不带任何 headers，且 pending 不递减，但 last sequence
    仍随已发送消息更新。

| 上游 | nats-rs |
|---|---|
| `batch==0` 单消息 | 保持 S109 `dg` 路径，无 EOB |
| `batch!=0` batch / EOB | `js_direct_get_batch_selection` 选取消息、初始 pending；循环发送 dgb/无 header 后发送 204 EOB |
| `batch<0` 无消息+EOB | selection 限制为 0，仍按初始 pending 发送 EOB |
| 起始 time/seq/next 过滤 | `js_msg_get_start_sequence`（start_time）、seq 起点、`subject_matches_filter` |
| pending/last 递减与更新 | 仅非 no_hdr 每帧递减 pending；last 每帧更新；EOB 使用最终值 |
| `max_bytes` 成本/中止 | 默认 `shared.config.max_pending`；按 stored subject/header/payload 累计，≥ 后中止 |
| 首条缺失 404 且无 EOB | batch>0 且 selection 为空直接发送 404 返回 |
| 用户 headers 合并 | `js_direct_get_message_headers` 复制原用户 headers 后追加 dgb 字段 |
| `no_hdr` 消息无头、EOB 有头 | 消息以 None headers 发送，EOB 仍发送带状态头 |

## 1. 业务流程图

```mermaid
flowchart LR
    A["创建 S111 allow_direct memory stream"] --> B["发布 s111.a/b/a/b/a/b 六条；seq2 删除"]
    B --> C["batch=2 seq1 → seq1、seq3 + EOB 3/3"]
    C --> D["batch=10 → 剩余五条 + EOB 0/6"]
    D --> E["next s111.a → 三条 a + EOB；seq3+next → 两条 + EOB"]
    E --> F["max_bytes=8/100 → 一条/三条后 EOB"]
    F --> G["batch=1 → 一条 + EOB；batch=3 含用户 X-S111 保留"]
    G --> H["no_hdr → 消息无 headers，EOB 仍带初始 pending 与最后序列"]
    H --> I["seq999/next 无匹配 → 404 无 EOB；batch=-1 → 仅 EOB 5/0"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["DIRECT.GET 请求通过 S109 校验"] --> B{"batch == 0?"}
    B -- "是" --> C["单消息 dg 路径：无 EOB"]
    B -- "否" --> D{"multi_last 非空?"}
    D -- "是" --> C
    D -- "否" --> E["start = start_time 序列或 seq；过滤 next_by_subj"]
    E --> F["统计初始 pending；selection 取最多 batch 条（batch<0 取0）"]
    F --> G{"batch>0 且 selection 空?"}
    G -- "是" --> H["404 Message Not Found，无 EOB"]
    G -- "否" --> I["对每条送消息：last=当前；非 no_hdr 时 pending 递减"]
    I --> J{"max_bytes 累计 >= 阈值?"}
    J -- "是" --> K["中止发送循环"]
    J -- "否" --> I
    I --> L["发送 204 EOB：pending + last"]
    K --> L
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["JSApiMsgGetRequest：seq/next/batch/max_bytes/start_time/no_hdr"] --> B["JsDirectGetRequest"]
    B --> C["batch selection：起始序列 + subject 过滤 + 删除跳过"]
    C --> D["selected Messages + initial pending"]
    D --> E["每条消息：payload；非 no_hdr 时 dgb headers"]
    E --> F["Nats-Num-Pending 递减；last sequence 更新"]
    F --> G{"累计 stored subject+headers+payload >= max_bytes?"}
    G -- "是" --> H["发送 EOB"]
    G -- "否" --> E
    H --> I["NATS/1.0 204 EOB + pending + last"]
    I --> J["官方 async-nats 多帧订阅收集消息与 EOB"]
```

## 4. 时序图：nats-server v2.15.4

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant N as nats-server
    participant S as stream direct handler
    C->>N: REQUEST DIRECT.GET.S111 + batch payload
    N->>S: allow_direct stream 订阅
    S->>S: getDirectRequest：start=seq/GetSeqFromTime，NumPending
    alt batch>0 首条不存在
        S-->>C: NATS/1.0 404 Message Not Found
    else batch 循环
        loop 消息或 batch 上限或 max_bytes
            S-->>C: HMSG dgb headers（no_hdr 时无头）+ payload
        end
        S-->>C: NATS/1.0 204 EOB + Nats-Num-Pending/Nats-Last-Sequence
    end
```

## 5. 时序图：nats-rs

```mermaid
sequenceDiagram
    participant C as 官方 async-nats
    participant H as handle_js_api DIRECT.GET
    participant Q as js_parse_direct_get_request
    participant B as js_direct_get_batch_selection
    participant R as publish_internal_reply
    C->>H: REQUEST DIRECT.GET.S111 + batch payload
    H->>Q: payload、subject_suffix
    Q-->>H: JsDirectGetRequest（seq/next/batch/max_bytes/start_time/no_hdr）
    H->>B: stream、request
    B-->>H: selected JsMessage + initial pending
    alt batch>0 且 selection 空
        H->>R: 404 Message Not Found
    else 正常 batch
        loop selected 消息
            alt no_hdr
                H->>R: 无 headers + payload
            else 有 headers
                H->>R: dgb headers（递减 pending、last 为前一条）+ payload
            end
            H->>H: last=当前序列；累计 max_bytes
        end
        H->>R: 204 EOB（pending、last）
    end
```

## 6. 官方差分与结果

`tests/websocket.rs` 新增
`direct_get_batch_and_eob_match_reference_nats_server`，使用官方
`async-nats 0.53.0` 的 `new_inbox`/`subscribe`/`publish_with_reply` 收集多帧：

- 创建 `S111` memory stream（`allow_direct=true`，subject `s111.>`），发布
  `s111.a=one`、`s111.b=two`、`s111.a=three`、`s111.b=four`、
  `s111.a=five`、带 `X-S111: keep` 的 `s111.b=six`，并删除 seq2；
- 共 13 个 batch 请求：
  - `batch=2 seq1` → seq1、seq3 + EOB；
  - `batch=10` → 五条消息 + EOB；
  - `next_by_subj=s111.a` → seq1、3、5 + EOB；
  - `seq3 + next s111.a` → seq3、5 + EOB；
  - `max_bytes=8` → 一条后 EOB；`max_bytes=100 batch=3` → 三条后 EOB；
  - `batch=1` → dgb 一条 + EOB；
  - `batch=3 seq4` → 三条，第三条保留 `X-S111`；
  - `no_hdr=true` 两种 batch → 消息无 headers，EOB 仍带 headers 与初始 pending；
  - `seq999`、无匹配 next → 404 且无 EOB；
  - `batch=-1` → 仅 EOB（pending 5、last 0）。
- 归一化逐帧比较 status/description/payload/has_headers/Nats-Stream/Subject/
  Sequence/Num-Pending/Last-Sequence/X-S111，排除运行时 `Nats-Time-Stamp`；
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：原生 Windows `main` run 52508627257、标签 `v0.474.0` run 52508634683 均 `completed successfully`（无 WSL/Kiri）。

## 7. 边界

- 仍仅单账户 memory stream。未实现/未覆盖 `multi_last`、`up_to_seq`、`up_to_time`
  的 multi 响应、单消息模式 `start_time`、batch 中途遇到错误后的多帧时序细节。
- 本轮通过 `seq`、`next`、删除跳过、`batch` 正/负、`max_bytes`、`no_hdr` 验证
  batch；未覆盖极大 batch、极大流、并发写入/删除/过期、`max_bytes` 默认
  MaxPending 的精确边界、负 max_bytes。
- 未覆盖 file store、集群/leaf/gateway 直读、镜像、subject delete markers、
  API level 412、required api level headers、并发竞态。
- 其余 STREAM.INFO、schedule、sourced/mirror、limits 与 P0/Connz/TLS/JWT/
  operator/多账户/慢消费者/JetStream 缺口未完成；`/varz.cpu` 仍 0；
  **不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、
  性能 A/B 后置门禁不启动。
