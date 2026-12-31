# S177 JetStream StreamConfig subject_delete_marker_ttl 运行期删除标记

**范围**：v0.540.0。实现 `StreamConfig.subject_delete_marker_ttl` 的运行期删除标记（单机 memory stream）：消息到期（per-message `Nats-TTL` 或 stream `max_age`）时，若它是该 subject 的最后一条且本身不是删除标记，则在该 subject 上写入一个带 `Nats-Marker-Reason: MaxAge`、`Nats-TTL`、`Nats-Rollup: sub` 的空 payload 标记消息；标记自身到期后被删除且不再生成新标记。同时实现上游对消息 TTL 的下限钳制。S168 等已完成该配置的解码与校验（≥1s、mirror 禁止、非 pedantic 自动开启 `allow_msg_ttl`/`allow_rollup_hdrs` 等）。

- **TTL 钳制**（上游 `stream.go` `processJetStreamMsgWithBatch`）：`ttl > 0 && SubjectDeleteMarkerTTL > 0 && MaxMsgsPer != 1` 时，若 `ttl < int64(SubjectDeleteMarkerTTL.Seconds())`，则 `hdr = removeHeaderIfPresent(hdr, JSMessageTTL); hdr = genHeader(hdr, JSMessageTTL, strconv.FormatInt(ttl, 10))`，即存储头 `Nats-TTL` 被改写为整数秒下限（如 `1s` → `2`）；`ttl` 已 ≥ 下限时原头不变（如 `3s` 保持 `3s`）。候选在发布匹配流并完成 TTL 校验后执行：`js_remove_header` 复刻 `removeHeaderIfPresent`，`js_set_header` 复刻 `genHeader` 的追加格式。
- **到期生成标记**（上游 `sdm.go`/`memstore.go`）：`expireMsgs` 在 max_age 到期路径与 per-message TTL（timed hash wheel）路径调用 `shouldProcessSdm`（只有仍存在的最后一条该 subject 消息才 `last=true`）与 `handleRemovalOrSdm(seq, subj, sdm, sdmTTL)`：`sdm = last && !isSubjectDeleteMarker(hdr)`；`sdm=true` 时通过 `pmsgcb` 处理一条 sourced 消息：subject 为原 subject、payload 为空、头为 `NATS/1.0\r\nNats-Marker-Reason: MaxAge\r\nNats-TTL: {time.Duration(sdmTTL)*time.Second}\r\nNats-Rollup: sub\r\n\r\n`；`sdm=false` 时调用 `rmcb` 仅删除。
- **候选实现**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：`js_expire_stream` 改为返回新建 marker 的 subject 列表；当配置 `subject_delete_marker_ttl` 的整秒数 > 0 时，对到期 seq 升序处理——先移除消息并 `js_terminate_pending_for_removed_message`；若该消息是 marker（`js_is_subject_delete_marker`：`Nats-Marker-Reason` 非空或 `KV-Operation: PURGE`）则结束；否则若流内已无同 subject 的其他消息，则以 `next_seq` 插入 marker（相同 subject、空 payload、`Nats-Marker-Reason: MaxAge`、`Nats-TTL` 为 `js_go_duration_string(sdm 秒数 × 1s)`、`Nats-Rollup: sub`、time 为当前），更新 `next_seq/last_seq/last_ts` 并返回 subject；若仍有同 subject 消息则仅删除。marker 之后到期时因 `isSubjectDeleteMarker` 直接删除，不产生新的 marker；原有非 SDM 流的到期移除行为不变。
- **通知**：`js_expire_stream` 的 marker subject 在后台 tick、`handle_js_api` 起始到期扫描与 `State::js_expire_for_subject` 中以 `js_push_new_messages` 通知 push 消费者；后台 tick 的变更判定扩展为 `messages.len`/`last_seq`/`next_seq` 变化；pull 等待者由既有 tick/`js_service_pull_waiters_for_stream` 提供。直接插入 marker 不走完整 sourced `processJetStreamMsg` 的输入变换/limits/counters/republish（见边界）。
- **既有配置**：`subject_delete_marker_ttl` ≥1s、非负、mirror 禁止、非 pedantic 自动开启 `allow_msg_ttl` 与 `allow_rollup_hdrs`（并清 `deny_purge`）等候选已实现，本轮差分复核其存储形态。

## 1. 业务流程图

```mermaid
flowchart LR
    A["发布消息（可选 Nats-TTL）"] --> B{"SDM TTL>0 且消息 TTL<TTL 下限 且 max_msgs_per_subject != 1？"}
    B -- "是" --> C["Nats-TTL 改写为 SDM TTL 整数秒"]
    B -- "否" --> D["保留原头"]
    C --> E["入库"]
    D --> E
    E --> F["到期（per-message TTL 或 stream max_age）"]
    F --> G{"该消息是 subject 最后一条且不是 marker？"}
    G -- "是" --> H["删除该消息；同 subject 新建 marker：Nats-Marker-Reason=MaxAge、Nats-TTL=SDM TTL、Nats-Rollup=sub、空 payload"]
    G -- "否" --> I["仅删除消息"]
    H --> J["marker 到期后删除，无新 marker"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_expire_stream（TTL/max_age 扫描）"] --> B["收集到期 seq（升序）"]
    B --> C["移除消息并终止 pending"]
    C --> D{"SDM 整秒数>0 且消息非 marker？"}
    D -- "否" --> E["结束该消息"]
    D -- "是" --> F{"流内仍有同 subject 其他消息？"}
    F -- "是" --> E
    F -- "否" --> G["next_seq 插入 marker（Nats-Marker-Reason: MaxAge、Nats-TTL: SDM 时长、Nats-Rollup: sub、空 payload）"]
    G --> H["更新 last_seq/last_ts；返回 marker subject 供 push 通知"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["发布：Nats-TTL=1s"] --> Q["TTL 钳制：Nats-TTL=2（整数秒）"]
    Q --> R["存储消息 seq1"]
    R --> S["2s 后 TTL 到期"]
    S --> T["marker seq2：同 subject、payload 空、Nats-Marker-Reason=MaxAge、Nats-TTL=2s、Nats-Rollup=sub"]
    T --> U["STREAM.INFO：messages=1、first_seq=2、last_seq=2"]
    T --> V["2s 后 marker 到期"]
    V --> W["STREAM.INFO：messages=0、first_seq=3、last_seq=2"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant S as memStore
    participant J as JetStream 流
    C->>N: HPUB s177a.one（Nats-TTL: 1s）
    N->>N: processJetStreamMsgWithBatch：TTL 钳制为 2，改写头
    N->>S: StoreMsg（Nats-TTL: 2）
    N-->>C: PubAck seq1
    S->>J: 定时到期 shouldProcessSdm → last 且非 marker → pmsgcb
    J->>J: 处理 sourced marker（Nats-Marker-Reason: MaxAge、Nats-TTL: 2s、Nats-Rollup: sub）
    J->>S: 存储 marker seq2（Nats-Rollup: sub 移除 seq1）
    S->>J: marker 到期 isSubjectDeleteMarker → rmcb 删除，无新 marker
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-rs publish_client_message
    participant T as State
    participant S as js_expire_stream
    C->>N: HPUB s177a.one（Nats-TTL: 1s）
    N->>N: 匹配流：js_remove_header/js_set_header 将 Nats-TTL 改写为 2
    N->>T: js_store_message 入库 seq1
    N-->>C: PubAck seq1
    T->>S: 后台 tick / API / publish 前扫描到期
    S->>S: 到期且最后一条 → 插入 marker seq2（空 payload、Nats-* 头）
    S-->>T: 返回 marker subject → js_push_new_messages
    T->>S: marker 到期（是 marker）→ 删除，无新 marker
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| TTL 钳制 | 消息 TTL>0、SDM TTL>0、MaxMsgsPer!=1 且 TTL<SDM → `removeHeaderIfPresent`+`genHeader(Nats-TTL, 整数秒)` | 发布匹配流后 `js_remove_header`/`js_set_header` 改写 |
| 到期判断 | `memstore expireMsgs`（max_age + TTL）→ `shouldProcessSdm`/`handleRemovalOrSdm` | `js_expire_stream` 扫描 TTL/max_age；升序处理 |
| marker 生成 | `last && !isSubjectDeleteMarker` → pmsgcb：`Nats-Marker-Reason: MaxAge`、`Nats-TTL: time.Duration(sdmTTL)*time.Second`、`Nats-Rollup: sub`、空 payload | 同（`js_go_duration_string(sdm 秒数 × 1s)`），`next_seq` 插入 |
| marker 头格式 | `NATS/1.0\r\nNats-Marker-Reason: MaxAge\r\nNats-TTL: <dur>\r\nNats-Rollup: sub\r\n\r\n` | 同 |
| marker 到期 | `isSubjectDeleteMarker` → rmcb，无新 marker | marker 判定后直接删除 |
| 非最后一条到期 | rmcb 删除 | 同 |
| marker 处理路径 | sourced `processJetStreamMsg`（rollup、limits、transform、republish、消费者） | 直接插入 + 等价于 `Nats-Rollup: sub`（无其他同 subject 消息）；未走 transform/limits/republish（边界） |
| `KV-Operation: PURGE` | 视为 marker | `js_is_subject_delete_marker` 同判据 |

## 7. 验证

官方 async-nats 客户端（1 个 normalized event，raw CREATE + `publish_with_headers`/`request_with_headers` + typed `get_raw_message` 读存储头 + STREAM.INFO 轮询）：

- **A（S177A，TTL 钳制 → marker → marker 到期）**：memory stream subjects `s177a.>`、`allow_msg_ttl=true`、`allow_rollup_hdrs=true`、`subject_delete_marker_ttl=2000000000`；
  - CREATE 响应 config：`allow_msg_ttl=true`、`allow_rollup_hdrs=true`、`deny_purge=false`、`subject_delete_marker_ttl=2000000000`。
  - 发布 `s177a.one/v1`（`Nats-TTL: 1s`）→ PubAck stream=S177A、seq=1；`get_raw_message(1)`：subject `s177a.one`、payload `v1`、sequence 1、`Nats-TTL="2"`（被钳制为整数秒）、无 `Nats-Marker-Reason`、无 `Nats-Rollup`；STREAM.INFO messages=1、first=1、last=1。
  - 等待 `last_seq>=2`：STREAM.INFO messages=1、first=2、last=2；`get_raw_message(2)`：subject `s177a.one`、payload 空、sequence 2、`Nats-TTL="2s"`、`Nats-Marker-Reason="MaxAge"`、`Nats-Rollup="sub"`。
  - 等待 messages=0：STREAM.INFO messages=0、first_seq=3、last_seq=2（marker 2s 后到期删除且无新 marker）。
- **B（S177B，max_age 到期生成 marker）**：memory stream subjects `s177b.>`、`max_age=1000000000`、`allow_msg_ttl=true`、`allow_rollup_hdrs=true`、`subject_delete_marker_ttl=2000000000`；
  - 发布 `s177b.one/age1`（无 Nats-TTL）→ PubAck seq=1；max_age 到期后 STREAM.INFO messages=1、first=2、last=2；`get_raw_message(2)`：subject `s177b.one`、payload 空、`Nats-TTL="2s"`、`Nats-Marker-Reason="MaxAge"`、`Nats-Rollup="sub"`；再等待 messages=0、first_seq=3、last_seq=2。
- **C（S177C，TTL ≥ SDM TTL 不钳制）**：memory stream subjects `s177c.>`、SDM TTL 2s；发布 `s177c.one/v3`（`Nats-TTL: 3s`）→ `get_raw_message(1)` 的 `Nats-TTL="3s"`（未改写）、STREAM.INFO messages=1、first=1、last=1。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致（通过 STREAM.INFO 轮询等待到期，不比较真实时间戳）。
- **托管CI核验**：v0.540.0 原生 Windows `main` run 52958616316、标签 `v0.540.0` run 52958624700 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S177 及全部 585 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、memory stream、raw CREATE、官方 async-nats 带 `Nats-TTL` 发布与 typed `get_raw_message`、STREAM.INFO 轮询；验证了 TTL 下限钳制（1s→2）、TTL 到期与 max_age 到期生成 marker、marker 头（`MaxAge`/`2s`/`sub`）与空 payload、marker 到期不再生成新 marker、TTL≥SDM 不钳制。
- 未验证/未实现：同一 subject 多条消息分批到期/部分到期与上游 `sdm.pending` 2 秒去重；`max_msgs_per_subject=1` 时跳过 TTL 钳制与 marker 组合；marker 经 sourced `processJetStreamMsg` 的完整路径（输入 `subject_transform`、republish、max_msgs/max_bytes/max_msg_size/discard new 限制、计数器与 `Nats-Expected-*` 头）；`KV-Operation: PURGE` marker 判定（仅实现判据未探针）、KV 删除/历史行为；消费者（pull/push/durable）对 marker 的交付、pending 与 ack floor 变化（push 已加通知，未差分）；marker 与 `Nats-Msg-Id`/`last_msg_id`、duplicate_window 互动；`subject_delete_marker_ttl` 在 `STREAM.UPDATE` 的运行期切换；file 存储、重启恢复、jetstream versioning；mirror/source（配置校验已覆盖）；集群/leaf/gateway、typed async-nats 完整路径、多账户/tier、慢消费者。
- 未覆盖 S176/S175/S174/S173/S172/S171/S170/S169/S168/S167/S166/S165/S164/S163/S162/S161/S160/S159/S158/S157/S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
