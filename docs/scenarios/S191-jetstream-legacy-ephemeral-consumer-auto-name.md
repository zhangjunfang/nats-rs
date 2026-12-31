# S191 JetStream legacy ephemeral consumer 自动命名与配置投影

**范围**：v0.554.0。修复 legacy ephemeral 消费者的自动命名：对 `$JS.API.CONSUMER.CREATE.<stream>` 且 subject/payload 均未提供名字的请求，上游使用 `createConsumerName() = getHash(nuid.Next())` 生成 8 字符 base62 名；候选此前使用 `ephemeral_{counter}`。同时修复 `config.name` 投影：上游 `newConsumer` 先把 `o.cfg = *config` 复制到消费者，再在局部 `config.Name` 写入自动名，因此顶层 `name` 是生成名，但 `config.name` 保持为空并按 Go `omitempty` 省略；候选此前把生成名写入 `config.name`。S191 通过规范化名称形态与 INFO 映射进行官方 async-nats 差分，不比较随机具体字符串。

- **上游依据**：`consumer.go newConsumer` 先构造 `o.cfg = *config`；命名顺序为 durable → API subject 名 `oname` → 请求 `config.Name` → legacy ephemeral 自动生成。自动生成循环调用 `createConsumerName()` 直到与现有消费者不冲突，随后 `o.name = 生成名`，并在局部 `config.Name` 写入该名；由于 `o.cfg` 已复制，响应/INFO 的 `config.name` 仍空，由 `json:"name,omitempty"` 省略。`createConsumerName = getHash(nuid.Next())`，`getHashSize(..., 8)` 对输入取 SHA-256，并把前 8 个字节按 `% 62` 映射到 `0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz`。
- **候选修复**（[src/server.rs](<F:/DSH-code/nats-rs/src/server.rs>)）：新增 `js_create_consumer_name()`，生成随机 22 字符 base62 的 NUID 形状输入，取 SHA-256 前 8 字节映射为 8 字符 base62；legacy 无名路径循环生成直到无冲突。`js_parse_consumer_config_with_limits` 识别 `api_legacy_ephemeral && api_consumer_name.is_none() && config.name 为空/缺失` 的自动命名情形，此时移除 `config.name`，不把生成名写回消费者配置。显式 `name`/`durable_name`、新式路由与 subject 名路由不变。
- **结果**：S191A（memory stream、legacy `CONSUMER.CREATE.S191A`、无 name/durable、deliver_policy=all、ack_policy=explicit）：第一次创建顶层 `name` 为 **8 字符 base62**、无 `ephemeral_` 前缀，`config.name` **不存在**，`name == config.name` 为 false；按生成名查询 INFO，顶层名匹配请求、形态相同、`config.name` 仍不存在且不匹配。第二次创建得到另一个不同的 8 字符 base62 名，INFO 同样匹配。修复前候选顶层名为 `ephemeral_1`/`ephemeral_2`（长度 11）、`config.name` 存在且等于生成名。

## 1. 业务流程图

```mermaid
flowchart LR
    A["客户端请求 CONSUMER.CREATE.<stream>（无 subject 名、无 durable、无 config.name）"] --> B["legacy ephemeral 自动命名"]
    B --> C["生成 8 字符 base62 hash 名（碰撞重试）"]
    C --> D["消费者顶层 name = 生成名"]
    D --> E["config.name 保持空并省略"]
    E --> F["CONSUMER.CREATE 响应：name=8 字符、config 无 name"]
    F --> G["按 name 请求 CONSUMER.INFO → 顶层名匹配；config.name 仍省略"]
    G --> H["第二次创建 → 新名字不同、形态相同"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    A["newConsumer 开始：o.cfg = *config（先复制）"] --> B{"durable_name 非空？"}
    B -- "是" --> C["o.name = durable_name"]
    B -- "否" --> D{"API subject 名 oname 非空？"}
    D -- "是" --> E["o.name = oname"]
    D -- "否" --> F{"请求 config.Name 非空？"}
    F -- "是" --> G["o.name = config.Name"]
    F -- "否" --> H["循环 o.name = getHash(nuid.Next())；冲突则重试"]
    H --> I["局部 config.Name = o.name（不改变已复制的 o.cfg）"]
    C --> J["API 响应使用 o.name 与 o.cfg"]
    E --> J
    G --> J
    I --> J
    J --> K["config.name 空 → omitempty 省略；顶层 name 为生成名"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    A["S191A：CREATE stream subjects s191a.> memory"] --> B["第一次 legacy CONSUMER.CREATE：无 name/durable"]
    B --> C["响应 name：len=8、base62_8=true、ephemeral前缀=false、name_present=true；config_name_present=false；name==config.name=false"]
    C --> D["INFO <stream>.<生成名>：name_present=true、len=8、base62_8=true；config_name_present=false；name_matches_request=true"]
    D --> E["第二次 legacy CONSUMER.CREATE：得到不同名字；names_distinct=true；INFO 同样匹配"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant N as nats-server v2.15.4
    participant K as newConsumer
    C->>N: CONSUMER.CREATE.S191A（无 name/durable）
    N->>K: newConsumer(config 无 name)
    K->>K: o.cfg = *config（o.cfg.Name 为空）
    K->>K: o.name = getHash(nuid.Next()) → 8 字符 base62，冲突重试
    K->>K: 局部 config.Name = o.name（不写回 o.cfg）
    K-->>C: 响应 name=8字符；config.name 空被 omitempty 省略
    C->>N: CONSUMER.INFO.S191A.<生成名>
    N-->>C: name=生成名；config.name 仍省略
    C->>N: 第二次 CONSUMER.CREATE.S191A（仍无 name）
    N-->>C: 新 8 字符 base62 名（与第一次不同）
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    participant C as async-nats 客户端
    participant A as handle_js_api
    participant P as js_parse_consumer_config_with_limits
    participant G as js_create_consumer_name
    participant J as js_consumer_json
    C->>A: CONSUMER.CREATE.S191A（无 name/durable/config.name）
    A->>G: 请求无 subject 名 → 生成随机 22 字符 NUID 形状输入
    G-->>A: SHA-256 前 8 字节 → 8 字符 base62 名
    A->>P: 解析配置（legacy_autoname=true）
    P->>P: 不写回 config.name（移除空名）→ 返回 config
    A->>J: 保存 consumer.name=生成名，config 无 name
    J-->>C: name=8字符；config.name 省略
    C->>A: CONSUMER.INFO.S191A.<生成名>
    A-->>C: name 匹配；config.name 省略
    C->>A: 第二次 legacy create
    A->>G: 生成另一个 8 字符名（无冲突）
    G-->>A: 与第一次不同
```

## 6. 上游依据与对应表

| 行为 | 上游 | 候选 |
|---|---|---|
| 自动名来源 | `createConsumerName() = getHash(nuid.Next())` | `js_create_consumer_name()`：随机 22 字符 base62 → SHA-256 前 8 字节 → base62 |
| 自动名长度/字符集 | 8 字符，62 字符数字字母表 | 8 字符 base62 |
| 冲突处理 | 循环直到 `mset.consumers` 无同名 | 循环直到 `stream.consumers` 无同名 |
| 配置复制顺序 | `o.cfg = *config` 在命名前 | `config` 为消费者存储配置；自动命名分支不写入生成名 |
| 顶层 name | `o.name` 为生成名 | `JsConsumer.name` 为生成名 |
| config.name | `o.cfg.Name` 为空，JSON omitempty 省略 | legacy 自动命名时移除 `config.name`，响应省略 |
| 显式命名路径 | durable/oname/config.Name 优先 | 既有 durable、subject 名、显式 config.name 规则不变 |
| 名称唯一性 | 以当前流消费者 map 检测 | 以 `stream.consumers` 检测 |

## 7. 验证

官方 async-nats 0.53.0（1 个 normalized event，memory stream，raw CREATE，raw legacy `CONSUMER.CREATE.<stream>`，CONSUMER.INFO）：

- **S191A 第一次创建**：CREATE `S191A` subjects `s191a.>`、memory；请求 `$JS.API.CONSUMER.CREATE.S191A`（config：`deliver_policy=all`、`ack_policy=explicit`，无 name、无 durable、无 deliver_subject）；响应没有 error，顶层 `name` 存在且为 8 字符 base62、无 `ephemeral_` 前缀，`config.name` 不存在；`name == config.name` 为 false。按该生成名请求 CONSUMER.INFO：顶层名匹配请求、形态相同，`config.name` 仍不存在且与生成名不相等。
- **S191A 第二次创建**：再次发送相同 legacy 请求；得到另一个不同的 8 字符 base62 名（`names_distinct=true`），INFO 同样按生成名匹配，`config.name` 省略。修复前候选两次名称为 `ephemeral_1`/`ephemeral_2`（长度 11、`starts_ephemeral=true`、`config.name` 存在且相等），与参考不同。
- **敏感性验证（名称生成）**：临时将自动名恢复为 `format!("ephemeral_{}", stream.consumers.len() + 1)` 后运行 S191，立即出现 `first_create`、`first_info`、`second_create`、`second_info` 差异；恢复 `js_create_consumer_name()` 后通过。
- **敏感性验证（config.name 投影）**：临时将 `legacy_autoname` 设为 false（强制写回 `config.name`）后运行 S191，同样出现上述四个差异；恢复判断后通过。
- **1 个 normalized event** 与官方 nats-server v2.15.4 全部比较字段一致；40 项 consumer 相关回归通过；内部测试适配：`tests/jetstream.rs` 3 处旧的 `starts_with("ephemeral_")` 断言同步改为 8 字符 base62 名称形态断言；20 项 jetstream 集成测试通过。
- **托管CI核验**：v0.554.0 原生 Windows `main` run 53056537613、标签 `v0.554.0` run 53056543946 均 completed successfully（未使用 WSL/Kiri）；托管 runner 通过 S191 及全部 600 项测试。

## 8. 边界

- 仅验证单机、单账户 `$G`、memory stream、legacy `CONSUMER.CREATE.<stream>` 无名成功路径、默认 pull、`ack_policy=explicit`、两次自动创建、CONSUMER.INFO；不比较随机具体字符串，仅比较规范化名称形态、存在性与请求匹配关系。
- 候选随机输入采用自己的 22 字符 NUID 形状随机串，不实现上游 NUID 的 counter/prefix/推进序列；只对齐“随机输入 → SHA-256 → 8 字符 base62”的输出形态、碰撞重试与配置投影，不能保证与某次上游运行的名称相同（上游本身也是随机）。
- 未验证：显式 `config.name` 与自动名/durable 的交互（S140 已覆盖部分路由错误与命名场景）、subject 名/durable 路由、new-style 无名 direct ephemeral、push ephemeral、autonomous/auto-delete/inactive_threshold、冲突重试的实际碰撞、file/重启恢复、集群/复制、typed async-nats 完整路径、CONSUMER.LIST 顺序与分页。
- 其余 S190–S143 消费者/调度与 JetStream 边界、P0/Connz/TLS/JWT/operator 缺口未完成；`/varz.cpu` 仍 0；**不是完整 nats-server v2.15.4 1:1，1.0 未达到**；多语言矩阵、集中重构、性能 A/B 后置门禁不启动。
