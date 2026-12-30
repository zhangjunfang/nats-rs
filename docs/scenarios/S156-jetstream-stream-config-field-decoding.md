# S156 JetStream StreamConfig 集合与枚举字段解码

**范围**：v0.519.0。补齐 `StreamConfigRequest` 内嵌 `StreamConfig` 的集合与枚举字段解码：

- `subjects`（`[]string`）：非数组 → **400/10025** `json: cannot unmarshal <kind> into Go struct field
  StreamConfigRequest.subjects of type []string`；数组元素非字符串 → **400/10025**
  `json: cannot unmarshal <kind> into StreamConfigRequest.subjects.<index> of type string`
  （元素错误不带 “Go struct field”）。
- `retention`（`RetentionPolicy` 自定义 `UnmarshalJSON`）：按原始 JSON 字节精确匹配
  `"limits"`/`"interest"`/`"workqueue"`；否则 **400/10025** `invalid JSON: can not unmarshal
  <Go %q 原始字节>`（转义写法如 `"lim\u0069ts"` 与大写 `"LIMITS"` 均拒绝）。
- `storage`（`StorageType`）：按原始字节精确匹配 `"file"`/`"memory"`；否则同一 `can not unmarshal
  %q` 文案。候选此前返回自定义 400/10003 `unsupported storage; supported values: ...`，
  本轮改为上游 10025 枚举文案。
- `discard`（`DiscardPolicy`）：将**原始 JSON 字节整体转小写**后匹配 `"old"`/`"new"`，因此
  `"NEW"`/`"Old"` 等大小写形式被接受并归一化存储为小写 `new`/`old`；其他值（含转义写法）
  → 400/10025 `can not unmarshal %q`（文案保留原始大小写/转义）。
- `compression`（`StoreCompression`）：先 `json.Unmarshal` 为字符串，因此转义形式
  `"s\u0032"` 解码为 `s2` 并接受；未知字符串（如 `gzip`、`S2`）→ **400/10025**
  `invalid JSON: unknown compression algorithm`；非字符串（数字/布尔/数组/对象）→ **400/10025**
  `invalid JSON: json: cannot unmarshal <kind> into Go value of type string`；`null` 经空字符串
  走未知算法错误。
- `persist_mode`（`PersistModeType`）：按原始字节精确匹配 `"default"`、`"async"` 或空字符串
  `""`；其他值（转义/数字/未知）→ 400/10025 `can not unmarshal %q`。`"default"` 与 `""` 归一化为
  默认值，在 `StreamConfig`/`STREAM.INFO` 配置投影中省略 `persist_mode`；`"async"` 保留。
- 候选此前未校验这些枚举，storage 使用自定义 10003，discard 大小写未归一化，compression
  转义/未知值未拦截；本轮新增 `js_validate_stream_create_config_fields`，在 S155 的 name/pedantic
  校验之后、既有 subjects/storage/默认值逻辑之前执行。

## 1. 业务流程图

```mermaid
flowchart LR
    A["StreamConfig 字段"] --> B{"subjects 类型?"}
    B -- "非 []string / 元素非 string" --> E1["400/10025 Go JSON 文案"]
    B -- "合法" --> C{"枚举 RAW 解码"}
    C -- "retention/storage/persist_mode 不匹配" --> E2["400/10025 can not unmarshal %q"]
    C -- "discard 小写后不匹配" --> E2
    C -- "compression 非字符串" --> E3["400/10025 string 类型"]
    C -- "compression 未知算法" --> E4["400/10025 unknown compression algorithm"]
    C -- "合法" --> D["归一化：discard 小写；default/空 persist_mode 省略"]
    D --> F["既有 stream 校验与创建"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["js_parse_create 的 name/pedantic/未知字段检查之后"] --> B["raw_request = JsOrderedJsonObject"]
    B --> C["subjects 标量/元素类型校验"]
    C --> D["retention/storage RAW 精确匹配"]
    D --> E["discard RAW 转小写匹配 old/new 并归一化 config"]
    E --> F["compression：字符串解码 + s2/none 检查"]
    F --> G["persist_mode RAW default/async/空；default 删除"]
    G --> H["既有 subjects/storage/默认与保留策略校验"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    P["payload RAW"] --> Q["JsOrderedJsonObject"]
    P --> R["serde_json Value"]
    Q --> S["枚举 RAW 校验与 %q 文案"]
    R --> T["subjects / compression 类型"]
    S --> U["归一化：discard 转小写；persist_mode default/空省略"]
    T --> U
    U --> V["StreamConfig 存储与 STREAM.INFO 投影"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-server
    participant D as json.Decoder
    participant M as UnmarshalJSON
    C->>S: STREAM.CREATE payload（字段/枚举）
    S->>D: Decode StreamConfigRequest
    D->>M: RAW 枚举或 compression 字符串
    alt 类型或枚举错误
        M-->>C: 400/10025 invalid JSON ...
    else 合法
        D-->>C: 归一化 config → stream_create_response
    end
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant S as nats-rs 服务器
    participant P as js_parse_create
    participant V as js_validate_stream_create_config_fields
    C->>S: PUB STREAM.CREATE.<name>
    S->>P: payload、strict
    P->>V: config 与 raw_request
    V->>V: subjects / retention / storage / discard / compression / persist_mode
    alt 校验失败
        V-->>C: 400/10025 invalid JSON ...
    else 通过
        V-->>P: 归一化后的 config
        P-->>C: stream_create_response
    end
```

## 6. 上游依据与对应表

| 字段 | nats-server v2.15.4 | nats-rs v0.519.0 |
| --- | --- | --- |
| `subjects` | `[]string`；标量 `Go struct field StreamConfigRequest.subjects of type []string`；元素 `StreamConfigRequest.subjects.<index> of type string` | 同 |
| `retention` | `RetentionPolicy.UnmarshalJSON` RAW 精确匹配 limits/interest/workqueue；失败 `can not unmarshal %q` | RAW 校验与同文案 |
| `storage` | `StorageType.UnmarshalJSON` RAW 精确匹配 file/memory；失败 `can not unmarshal %q` | 修复自定义 10003，改用 10025 RAW 文案 |
| `discard` | `strings.ToLower(string(data))` 匹配 old/new；失败 `can not unmarshal %q`；存储小写 | RAW 小写匹配并归一化 |
| `compression` | 先 JSON 解码为字符串（转义接受），再匹配 s2/none；未知 `unknown compression algorithm`；非字符串 Go string 类型错误 | 同；`s\u0032` 接受并投影 `s2` |
| `persist_mode` | RAW 匹配 default/async/`""`；失败 `can not unmarshal %q`；default/空不投影 | 同；default/空从 config 移除 |

## 7. 验证

官方 async-nats 发送 28 个 raw `STREAM.CREATE` 请求并查询 3 个 `STREAM.INFO`：

- **8 个成功**：`retention_interest`、`retention_limits`、`discard_uppercase_new`（INFO 投影
  `discard=new`）、`discard_valid_new`、`compression_escaped_s2`（INFO 投影 `compression=s2`）、
  `compression_valid_s2`、`persist_empty`（INFO 省略 `persist_mode`）、`persist_default`。
- **20 个错误**：
  - subjects 4 个：标量 string/object、元素 number/object；
  - retention 4 个：bogus、转义 limits、大写 LIMITS、number；
  - discard 3 个：bogus、转义 new、number；
  - storage 3 个：bogus、转义 memory、number；
  - compression 3 个：gzip、大写 S2、number（string 类型错误）；
  - persist_mode 3 个：bogus、转义 async、number。
- 3 个 `STREAM.INFO` 投影（`S156DN`、`S156CS`、`S156PE`）验证默认值与归一化结果：
  `discard=new`、`compression=s2`、`persist_mode` 省略，以及 subjects/retention/storage/compression。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部一致。
- **托管CI核验**：v0.519.0 原生 Windows `main` run 52834881712、标签 `v0.519.0` run 52834893618 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S156 及全部 563 项测试。

## 8. 边界

- 仅 memory stream、单机、单账户 `$G`、raw `STREAM.CREATE`/`STREAM.INFO`、默认 strict。
- 仅验证上述 28+3 个探针；未验证 `subjects` 为 null/缺失/空数组时的上游默认（subjects=name）、
  数组 null 元素、mirror/sources 存在时的 subjects 规则、重复/非法/重叠 subject；
  `retention`/`storage`/`discard`/`persist_mode` 的 null 输入、`compression:null`、非 ASCII
  大小写、其他 StreamConfig 数值/布尔/字符串字段类型矩阵、嵌套结构、`STREAM.UPDATE`、
  非严格模式、typed async-nats、file storage、重启恢复、多账户/tier、集群/leaf/gateway。
- 未覆盖 S155 的其余边界、S154 的其余时间字段边界、S153 的其余类型边界、S152 的重复枚举键、
  S151 的嵌套未知字段与连续多 JSON、S150 的 pinned id 解除/unpinned advisory/
  `signalNewMessages`、S149 起始位置选择、S148 其余 action 值、S147 ack_wait 组合、S146 policy
  解码其他值、S145 空 token/`foo*bar`/数字 policy、S144 subject filter 组合、S143 多字节/update、
  Direct 合法语义、Sourcing、priority 完整功能、filter 与 stream subjects 包含关系、
  no_responders、pause/inactive、heartbeat/重连、动态更新/重载、mirror/source、域切换、并发、
  慢消费者；其余 JetStream 与 P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；
  **不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
