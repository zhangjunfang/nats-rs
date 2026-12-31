# S163 JetStream Stream 版本元数据与所需 API level 归一化

**范围**：v0.526.0。补齐 Stream `metadata` 中 `_nats.level`、`_nats.ver`、`_nats.req.level` 的版本元数据语义：

- 上游 `setStaticStreamMetadata` 在 `checkStreamCfg` 之前运行：若 `metadata == nil` 初始化为空 map，否则 `deleteDynamicMetadata` 删除 `_nats.level` 与 `_nats.ver`；随后按解码后的 `StreamConfig` 特性计算所需 API level 的最大值并写入 `_nats.req.level`：
  - `allow_msg_ttl == true` 或 `subject_delete_marker_ttl > 0` → 至少 **1**（TTL 于 v2.11 引入）；
  - `allow_msg_counter == true`、`allow_atomic == true`、`allow_msg_schedules == true`、`persist_mode == "async"` → 至少 **2**（v2.12 引入）；
  - `allow_batched == true` → 至少 **4**（v2.14 引入）；
  - 均未启用 → **0**；多特性取最大值（如 `ttl+atomic` → 2、`atomic+batched` → 4、`ttl+schedules` → 2）。
- `STREAM.INFO` 响应由 `setDynamicStreamMetadata` 复制存储的 metadata 并追加 `_nats.ver = VERSION`（**"2.15.4"**）与 `_nats.level = strconv.Itoa(JSApiLevel)`（`JSApiLevel = 5` → **"5"**）；存储的 `metadata` 只包含用户键与 `_nats.req.level`，响应再投影动态键。
- 请求自带的伪造 `_nats.*`：`_nats.level`/`_nats.ver` 被删除后由响应重新写入 `5`/`2.15.4`；`_nats.req.level` 被按特性计算值覆盖（默认 `"0"`）；用户键（如 `team`）保留。
- 候选此前只把 `_nats.level` 固定为 `"5"`、`_nats.req.level` 由 `js_required_api_level` 计算（仅实现 0/1），`_nats.ver` 固定为 `TARGET_NATS_VERSION`；S162 已删除请求中的 `_nats.level`/`_nats.ver` 并把 `_nats.req.level` 计入 metadata 长度。本轮扩展 `js_required_api_level` 为 0/1/2/4 的 max 语义，使 8 个 level 2/4 流与参考一致。

## 1. 业务流程图

```mermaid
flowchart LR
    A["StreamConfig 解码后特性"] --> B{"allow_batched?"}
    B -- "是" --> L4["required = 4"]
    B -- "否" --> C{"counter/atomic/schedules/async persist?"}
    C -- "是" --> L2["required = 2"]
    C -- "否" --> D{"allow_msg_ttl 或 marker TTL > 0?"}
    D -- "是" --> L1["required = 1"]
    D -- "否" --> L0["required = 0"]
    L0 --> M["删除 _nats.level/_nats.ver；写入 _nats.req.level"]
    L1 --> M
    L2 --> M
    L4 --> M
    M --> R["INFO 响应追加 _nats.level=5、_nats.ver=2.15.4"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["解码 StreamConfig"] --> B["等价 setStaticStreamMetadata：删除动态键，按特性取 required level 最大值"]
    B --> C["checkStreamCfg 归一化/pedantic 等后续校验"]
    C --> D["js_parse_create 末尾写入 _nats.level=5、_nats.req.level、_nats.ver=2.15.4"]
    D --> E["STREAM.INFO config.metadata 投影"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["payload 特性 + 用户 metadata"] --> Q["required level 最大值：batched=4 / counter,atomic,schedules,async=2 / ttl,marker=1 / 默认 0"]
    Q --> R["_nats.req.level 字符串"]
    P --> S["删除伪造 _nats.level/_nats.ver；覆盖 _nats.req.level"]
    R --> T["存储 metadata：用户键 + _nats.req.level"]
    T --> U["响应 metadata：再追加 _nats.level=5、_nats.ver=2.15.4"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant K as checkStreamCfg
    C->>S: STREAM.CREATE payload（特性/metadata）
    S->>S: setStaticStreamMetadata：删动态键、计算 required level、写 _nats.req.level
    S->>K: checkStreamCfg ...
    K-->>C: stream_create_response（动态 metadata 5/2.15.4）
    C->>S: STREAM.INFO
    S-->>C: config.metadata（_nats.level=5、_nats.ver=2.15.4、_nats.req.level）
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant P as js_parse_create
    C->>S: PUB STREAM.CREATE.<name>
    S->>P: payload、strict
    P->>P: S162 删除 _nats.level/_nats.ver；metadata 长度计入 _nats.req.level
    P->>P: 末尾 required_level=js_required_api_level(config)；写入 5/req.level/2.15.4
    P-->>C: stream_create_response
    C->>S: STREAM.INFO
    S-->>C: config.metadata
```

## 6. 上游依据与对应表

| 特性 | nats-server v2.15.4 required API level | nats-rs v0.526.0 |
| --- | --- | --- |
| 无特性 | `_nats.req.level="0"` | 同 |
| `allow_msg_ttl=true` | 1 | 同 |
| `subject_delete_marker_ttl>0` | 1（`allow_msg_ttl` 由非 pedantic 归一化置 true，但 marker 条件本身已为 1） | 同 |
| `allow_msg_counter=true` | 2 | 同 |
| `allow_atomic=true` | 2 | 同 |
| `allow_msg_schedules=true` | 2 | 同 |
| `persist_mode="async"`（file） | 2 | 同 |
| `allow_batched=true` | 4 | 同 |
| `allow_msg_ttl=true + allow_atomic=true` | 2（max） | 同 |
| `allow_atomic=true + allow_batched=true` | 4（max） | 同 |
| `allow_msg_ttl=true + allow_msg_schedules=true` | 2（max） | 同 |
| 响应 `_nats.level` / `_nats.ver` | `5` / `2.15.4`（`JSApiLevel=5`、`VERSION="2.15.4"`） | 同 |
| 伪造 `_nats.level`/`_nats.ver` | 被删除后由响应重写 | S162 删除 + 末尾重写；INFO 验证 |
| 伪造 `_nats.req.level` | 被计算值覆盖 | 末尾重写；默认伪造 `9` → INFO `0` |
| 用户 metadata 键 | 保留 | 保留（`team=s163`） |

## 7. 验证

官方 async-nats 发送 12 个 raw `STREAM.CREATE` 请求并查询 12 个 `STREAM.INFO`，全部创建成功：

| 探针 | 流 | 特性 | reference / candidate INFO `_nats.req.level` |
| --- | --- | --- | --- |
| `default` | S163A | 无 | 0 |
| `allow_msg_ttl` | S163B | `allow_msg_ttl=true` | 1 |
| `delete_marker` | S163C | `subject_delete_marker_ttl=1s` | 1 |
| `counter` | S163D | `allow_msg_counter=true` | 2 |
| `atomic` | S163E | `allow_atomic=true` | 2 |
| `schedules` | S163F | `allow_msg_schedules=true` | 2 |
| `batched` | S163G | `allow_batched=true` | 4 |
| `ttl_atomic` | S163H | TTL + atomic | 2 |
| `atomic_batched` | S163I | atomic + batched | 4 |
| `forged_metadata` | S163J | `_nats.level:"9"`、`_nats.ver:"9.9.9"`、`_nats.req.level:"9"`、`team:"s163"` | 0（INFO `_nats.level=5`、`_nats.ver=2.15.4`、`team=s163`） |
| `persist_async_file` | S163K | `storage:"file"`、`persist_mode:"async"` | 2（INFO `persist_mode="async"`） |
| `ttl_schedules` | S163L | TTL + schedules | 2 |

所有 12 个 INFO 投影的 `_nats.level` 均为 `5`、`_nats.ver` 均为 `2.15.4`；`forged_metadata` 的 `team` 保留为 `s163`；`persist_async_file` 的 `persist_mode` 为 `async`。**1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。

- **托管CI核验**：v0.526.0 原生 Windows `main` run 52873833967、标签 `v0.526.0` run 52873841615 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S163 及全部 570 项测试。

## 8. 边界

- 仅单机、单账户 `$G`、raw `STREAM.CREATE`/`STREAM.INFO`、默认 strict；11 个流为 memory storage，1 个 `persist_async_file` 为 file storage + `persist_mode:"async"`（仅验证创建与 INFO 投影，不验证异步持久化行为）。
- 未验证：`allow_msg_counter` 与 `allow_msg_ttl`/`allow_msg_schedules`/`discard=new` 的非法组合（既有 S159 边界）、mirror/sources 的 required level 交互、`STREAM.UPDATE` 的 metadata 版本字段保留/删除语义（`copyStreamMetadata`）、`STREAM.CREATE` 响应与 INFO 之外其他 API 响应中的 `_nats.*`、旧版本 metadata 的离线/升级语义（`supportsRequiredApiLevel`）、非严格模式、typed async-nats、集群/leaf/gateway、多账户/tier。
- 未覆盖 S162 的其余边界（name 含 `.`/空白路由、metadata UTF-8 字节细节等）、S161/S160/S159/S158/S157/S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
