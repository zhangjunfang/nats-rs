# S162 JetStream Stream name、description、metadata 长度与 replicas 校验

**范围**：v0.525.0。补齐 `STREAM.CREATE` 的 name/description/metadata 长度与 replicas 校验：

- **name 路径分隔符**：handler 在 `streamName != cfg.Name`（10056）之后检查 `strings.ContainsAny(streamName, "\\/")` → **400/10128** `Stream name can not contain path separators`。候选在 `js_parse_create` 的 10056 校验后新增同样检查。
- **name 资产名**（`isValidAssetName`，空或包含空格、`\t`、`\r`、`\n`、`\f`、`.`、`*`、`>`、`\`、`/` 即无效）→ **500/10052** `stream name is required and can not contain '.', '*', '>', '\', '/'`。API 路由为 `$JS.API.STREAM.CREATE.*`，因此通过 subject 只能验证可路由的嵌入 `*`、`>`（以及 handler 先拦截的 `\`、`/`）；`.`/空白无法通过该路由到达。
- **name 长度**：`len(name) > 255`（`JSMaxNameLen = 255`）→ **500/10052** `stream name is too long, maximum allowed is 255`；恰好 255 合法。
- **description 长度**：`len(description) > 4096`（`JSMaxDescriptionLen = 4 * 1024`）→ **500/10052** `stream description is too long, maximum allowed is 4096`；恰好 4096 合法。
- **metadata 长度**：上游在 `checkStreamCfg` 之前由 `setStaticStreamMetadata` 清理动态键 `_nats.level`、`_nats.ver`（`deleteDynamicMetadata`）并写入 `_nats.req.level`（值为所需 API level 的十进制字符串）。`checkStreamCfg` 对所有 metadata 键值求 `len(key)+len(value)` 之和，`> 131072`（`JSMaxMetadataLen = 128 * 1024`）→ **500/10052** `stream metadata exceeds maximum size of 131072 bytes`。候选在长度检查前删除请求中的 `_nats.level`/`_nats.ver`，并计入 `"_nats.req.level".len() + required_level.len()`（15+1=16 字节，默认 level 0），恰好 131072 合法。响应投影时由既有末尾逻辑继续加入 `_nats.level`/`_nats.ver`。
- **replicas**：`num_replicas == 0` 归一化为 1；`> 5`（`StreamMaxReplicas = 5`）→ **500/10052** `maximum replicas is 5`；`< 0` → **400/10133** `replicas count cannot be negative`。候选此前只有 0→1 归一化，本轮补齐上限与负值校验。
- 候选此前只实现 10056、`subjects` 默认与校验等，缺少上述全部 name/description/metadata/replicas 检查；本轮在 `js_parse_create` 中按上游顺序接入。

## 1. 业务流程图

```mermaid
flowchart LR
    A["Stream CREATE：name/description/metadata/replicas"] --> B{"name 含 / 或 \\?"}
    B -- "是" --> E1["400/10128 path separators"]
    B -- "否" --> C{"isValidAssetName 或 len(name)>255?"}
    C -- "失败" --> E2["500/10052 name 文案"]
    C -- "通过" --> D{"len(description)>4096?"}
    D -- "是" --> E3["500/10052 description 文案"]
    D -- "否" --> F{"metadata 键值总长 >131072?"}
    F -- "是" --> E4["500/10052 metadata 文案"]
    F -- "否" --> G{"replicas >5 或 <0?"}
    G -- ">5" --> E5["500/10052 maximum replicas is 5"]
    G -- "<0" --> E6["400/10133 replicas count cannot be negative"]
    G -- "0..5" --> H["replicas 0→1；stream 创建与 STREAM.INFO"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["handler：解码 → name 不一致 10056 → 路径分隔符 10128"] --> B["js_validate_stream_create_config_fields（解码级校验）"]
    B --> C["checkStreamCfg：isValidAssetName、len(name)>255、len(description)>4096"]
    C --> D["等价 setStaticStreamMetadata：删除 _nats.level/_nats.ver，计入 _nats.req.level 长度"]
    D --> E["metadata 键值总长 >131072"]
    E --> F["replicas：0→1；>5；<0"]
    F --> G["默认值/limits/max_age/duplicate_window/pedantic/marker/schedules/subjects 等后续校验"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["payload"] --> Q["name / description / metadata / num_replicas"]
    Q --> R["字节长度与 metadata 键值求和 + 15 + level 位数"]
    R --> S["500/10052 或 400/10128/10133 错误"]
    R --> T["replicas 0→1；metadata 注入 _nats.*；STREAM.INFO 投影"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant K as checkStreamCfg
    C->>S: STREAM.CREATE payload
    S->>S: name 不一致 10056；路径分隔符 10128
    S->>K: checkStreamCfg
    K->>K: 资产名/长度 255；description 4096；metadata 131072（含 _nats.req.level）；replicas 0→1/>5/<0
    alt 校验失败
        K-->>C: 500/10052 或 400/10133
    else 校验通过
        K-->>C: stream_create_response / STREAM.INFO
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant P as js_parse_create
    C->>S: PUB STREAM.CREATE.<name>
    S->>P: payload、strict
    P->>P: 10056 → 10128 → js_validate → 资产名/255 → description 4096 → metadata 131072 → replicas
    alt 校验失败
        P-->>C: 500/10052 或 400/10128/10133
    else 通过
        P-->>C: stream_create_response
    end
```

## 6. 上游依据与对应表

| 检查 | nats-server v2.15.4 | nats-rs v0.525.0 |
| --- | --- | --- |
| name 含 `\` 或 `/` | handler `ContainsAny` → 400/10128 `Stream name can not contain path separators` | 新增同文案（10056 之后） |
| name 资产名 | `isValidAssetName` → 500/10052 `stream name is required and can not contain '.', '*', '>', '\', '/'` | 复用 `js_is_valid_asset_name` 同文案 |
| name 长度 | `len > 255` → 500/10052 `stream name is too long, maximum allowed is 255` | 新增；255 成功/256 失败 |
| description | `len > 4096` → 500/10052 `stream description is too long, maximum allowed is 4096` | 新增；4096 成功/4097 失败 |
| metadata 总长 | `setStaticStreamMetadata` 删 `_nats.level`/`_nats.ver` 并加 `_nats.req.level`；总长 >131072 → 500/10052 `stream metadata exceeds maximum size of 131072 bytes` | 删除动态键并计入 `_nats.req.level`；131072 成功/131073 失败 |
| replicas 0 | 归一化为 1 | 既有，INFO 验证 |
| replicas >5 | 500/10052 `maximum replicas is 5` | 新增 |
| replicas <0 | 400/10133 `replicas count cannot be negative` | 新增 |
| 所需 API level 2/4 的 metadata 值 | `_nats.req.level` 由 TTL/counter/atomic/schedules/persist_mode/batch 推导为 1/2/4 | 候选 `js_required_api_level` 目前只返回 0/1；本轮只验证默认 level 0（边界） |

## 7. 验证

官方 async-nats 发送 14 个 raw `STREAM.CREATE` 请求并查询 5 个 `STREAM.INFO`：

- **5 个成功**：`short_ok`（S162A：description "short"、metadata `{"k":"v"}`、`num_replicas:0` → INFO `num_replicas=1`、description 长度 5、`metadata.k` 长度 1、subjects 数 1）、`combined_ok`（S162B：description "ok"、metadata、replicas 1）、`name_len_255_ok`（动态 255 字符 name，INFO subjects 数 1）、`description_4096_ok`（S162C，INFO description 长度 4096）、`metadata_exact_limit_ok`（S162D：metadata `k` 值长度 131055，键 1 + 值 131055 + `_nats.req.level` 16 = 131072，INFO `metadata.k` 长度 131055）。
- **9 个错误**：`name_invalid_star`（`bad*name`）、`name_invalid_gt`（`bad>name`）→ **500/10052** 资产名文案；`name_backslash`（`bad\name`）、`name_slash`（`bad/name`）→ **400/10128** `Stream name can not contain path separators`；`name_too_long`（256 字符）→ **500/10052** `stream name is too long, maximum allowed is 255`；`description_too_long`（4097）→ **500/10052** `stream description is too long, maximum allowed is 4096`；`metadata_too_long`（k 值 131056，总长 131073）→ **500/10052** `stream metadata exceeds maximum size of 131072 bytes`；`replicas_too_many`（6）→ **500/10052** `maximum replicas is 5`；`replicas_negative`（-1）→ **400/10133** `replicas count cannot be negative`。
- **5 个 `STREAM.INFO` 投影**（S162A/B/C/D 及动态 255 字符流）验证 `num_replicas`、description 长度、`metadata.k` 长度/存在性与 subjects 数量。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.525.0 原生 Windows `main` run 52868248947、标签 `v0.525.0` run 52868258459 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S162 及全部 569 项测试。

## 8. 边界

- 仅 memory stream、单机、单账户 `$G`、raw `STREAM.CREATE`/`STREAM.INFO`、默认 strict；metadata 体积探针使用 ASCII 键 `k` 与重复 `v`。
- 未验证：name 含 `.` 或空白的 API 路径（`$JS.API.STREAM.CREATE.*` 单 token 路由不可达；`.` 会改变 token 数、空白不能构成合法 subject，实际由发布端拒绝）、metadata 多字节 UTF-8 字节长度细节、请求自带 `_nats.level`/`_nats.ver` 被删除的行为、`num_replicas` 2–5 在集群/单机下的创建结果、所需 API level 2/4 特性的 `_nats.req.level` 值（候选 `js_required_api_level` 仅 0/1）、subject_transform/republish/mirror/sources 的完整校验、`STREAM.UPDATE`、非严格模式、typed async-nats、file 存储、重启恢复、多账户/tier、集群/leaf/gateway。
- 未覆盖 S161 的其余边界（subjects null 元素、`>`/`$JS.>`/`$SYS.>` 独立成功创建等）、S160 的其余边界、S159 的其余边界、S158/S157/S156/S155/S154/S153/S152/S151/S150/S149/S148/S147/S146/S145/S144/S143 其余边界、其余 JetStream 与 P0/Connz/TLS/JWT/operator、多账户、慢消费者缺口未完成；`/varz.cpu` 仍为 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
