# S35 `/accountz?acc=$SYS`：空闲系统账户详情子集

**范围**：在 S34 空闲 `$G` 详情基础上补齐**空闲（无客户端）+ JetStream 关闭**时 `$SYS` 系统账户详情（`$G` 的扩展见 S34）：
- `GET /accountz?acc=$SYS`（及 `?acc=$SYS&include_unused=true`）→ 200 `application/json`：
  - 顶层 `{server_id, now, system_account:"$SYS", account_detail:{...}}`；
  - `account_detail`：
    - `account_name:"$SYS"`、`update_time`（候选 start_wall，动态归一化）；
    - `is_system:true`、`expired:false`、`complete:true`、`jetstream_enabled:false`；
    - `leafnode_connections:0`、`client_connections:0`、`subscriptions:56`；
    - `exports` 四条：
      `$SYS.REQ.ACCOUNT.*.CONNZ`（service/Streamed）、
      `$SYS.REQ.ACCOUNT.*.STATZ`（service/Streamed）、
      `$SYS.DEBUG.SUBSCRIBERS`（service/Singleton）、
      `$SYS.REQ.USER.*.INFO`（service/Singleton）；
    - `imports` 一条：subject `$SYS.REQ.USER.$SYS.INFO`，account `$SYS`，
      to/local_subject `$SYS.REQ.USER.INFO`，type service，invalid false，**share true**，tracking false；
    - `name_tag:"$SYS"`；
    - `sublist_stats:{num_subscriptions:56, num_cache:4, num_inserts:56, num_removes:0,
      num_matches:5, cache_hit_rate:0.2, max_fanout:1, avg_fanout:0.75}`；
- 验证：
  - 差分 `monitoring_accountz_detail.py` 扩为 **4 个归一化事件**：
    `acc=$G`、`acc=$G&include_unused=true`、`acc=$SYS`、`acc=$SYS&include_unused=true`；
    server_id/now/update_time 归一化，imports 按 (to,subject) 排序，exports 按 subject 排序归一化；
  - HTTP 互操作 `monitoring_accountz_detail.py` 扩为 **4 个检查**：`$G` 与 `$SYS` 各两条路径；
    `$SYS` 断言 account_name/name_tag `$SYS`、is_system true、subscriptions56、exports 4 条 subject 集合、
    imports 1 条 share true、sublist_stats 固定值；参考/候选均通过；
  - Rust monitoring 测试（仍 7 个）更新空闲 `$SYS` 断言为 200 详情；有客户端时 `$SYS` 仍 501。

**不包含 / 声明限制**：
- 仍只支持**空闲（无客户端）+ JetStream 关闭**的默认账户详情；有客户端或 JS 开启时 `$G/$SYS`
  候选都返回 501 `account detail is not supported`（参考 200 动态详情），未对齐；
- `$SYS` subscriptions56/imports/exports/sublist_stats 为固定投影，不实现真实系统订阅、$SYS 服务、
  exports/imports 动态、client/leaf 计数动态或 cache/fanout 实际计算；
- update_time 动态归一化；imports 与 exports 顺序归一化（参考 map 不定）；
- 不比较 pretty 缩进/键顺序/httpReqStats；不覆盖多账户/operator/JWT/未使用账户；
- 仍缺 `/subsz`、`/jsz`、非空 `/routez` 等监控、HTTP auth/HTTPS、file/Raft/集群、MQTT、WebSocket、
  nkey/JWT/operator、多账户、完整配置/热重载等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["单节点 JS off，无客户端连接"] --> B["GET /accountz?acc=$SYS → 200 account_detail"]
    B --> C["is_system true；subscriptions 56；exports 4（Streamed×2、Singleton×2）"]
    B --> D["imports 1（$SYS.REQ.USER.INFO，share true）；sublist_stats 56/4/56/0/5/0.2/1/0.75"]
    B --> E["name_tag $SYS；update_time 动态；leaf/client 连接 0"]
    F["有客户端连接或 JS 开启"] --> G["候选 501 account detail is not supported（未对齐）"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    R(["GET /accountz?acc=<name>"]) --> KNOWN{"acc 是 $G 或 $SYS?"}
    KNOWN -- "否" --> E400["400 text/plain Account <name> does not exist"]
    KNOWN -- "是" --> GATE{"!config.jetstream && state.clients.is_empty()?"}
    GATE -- "否" --> E501["501 account detail is not supported"]
    GATE -- "是，acc=$SYS" --> SYS["构造 $SYS 详情：is_system/exports 4/imports 1/统计 56..."]
    GATE -- "是，acc=$G" --> G["构造 S34 $G 详情"]
    SYS --> OUT["200 application/json pretty"]
    G --> OUT
```

## 3. 数据流程图

```mermaid
flowchart LR
    CFG["ServerShared.server_id/start_wall；config.jetstream=false；State.clients空"] --> GATE["$SYS 空闲 JS-off 路径"]
    GATE --> CONST["常量：account_name $SYS、is_system true、expired false、complete true、jetstream false、leaf/client0、subscriptions56、name_tag $SYS"]
    GATE --> EXP["exports 4 条（CONNZ/STATZ Streamed；DEBUG.SUBSCRIBERS/USER.INFO Singleton）"]
    GATE --> IMP["imports 1 条（USER.INFO，share true）"]
    GATE --> STATS["sublist_stats 56/4/56/0/5/0.2/1/0.75"]
    GATE --> TIME["now=SystemTime::now；update_time=start_wall"]
    CONST --> JSON["{server_id,now,system_account:$SYS,account_detail:{...}}"]
    EXP --> JSON
    IMP --> JSON
    STATS --> JSON
    TIME --> JSON
```

口径/差异：`$SYS` 详情仅在空闲 JS-off 输出；有客户端/JS on 仍 501；exports/imports/统计为固定投影；动态时间/ID 归一化；imports 排序后比较。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 脚本
    participant S as nats-server monitoring/accounts
    U->>S: GET /accountz?acc=$SYS（无客户端、JS off）
    S->>S: 查系统账户 $SYS：is_system、exports、imports、sublist stats
    S-->>U: 200 {server_id,now,system_account:$SYS,account_detail:{account_name:$SYS,is_system:true,subscriptions:56,exports:[4],imports:[1],sublist_stats:{...}}}
    U->>S: GET /accountz?acc=$SYS&include_unused=true
    S-->>U: 200 同详情
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 脚本
    participant M as monitor_connection /accountz
    participant SH as ServerShared/State
    U->>M: GET /accountz?acc=$SYS
    M->>SH: config.jetstream=false && clients.is_empty()（true）
    M->>M: 构造固定 $SYS account_detail（常数/4 exports/1 import/统计 56）
    M-->>U: 200 application/json pretty
    U->>M: GET /accountz?acc=$SYS&include_unused=true
    M-->>U: 200 同详情
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| 空闲 JS-off `$SYS` 详情 200 与字段 | HandleAccountz AccountDetail（is_system/exports/imports/sublist_stats 56） | `/accountz` 新增 `$SYS` idle gate → 固定 detail JSON 200 pretty | `tests/monitoring.rs` 7 个测试（idle test 扩 $SYS）；`monitoring_accountz_detail.py` 4 事件；HTTP interop 4 检查 |
| exports 4 条与 response_type | $SYS.REQ.ACCOUNT.*.CONNZ/STATZ Streamed；DEBUG.SUBSCRIBERS/USER.INFO Singleton | 固定四对象 subject/type service/response_type | Rust 断言 len4/subject 集合；差分完整对象；互操作 subject 集合 |
| imports 1 条 share true 与统计 | USER.$SYS.INFO → USER.INFO；sublist_stats 56/4/56/0/5/0.2/1/0.75 | 固定 import 对象及 sublist_stats 常量 | Rust 断言 to/share/len/统计；差分/互操作 |
| 动态字段与 imports 序归一化 | update_time/now/server_id 动态；imports 顺序不定 | format_rfc3339(now/start_wall)/server_id；比较时归一化/排序 | 差分 normalize；互操作 normalize；Rust 断言字符串/Z |
| 有客户端/JS on 的 $SYS/$G 详情 | 参考 200 动态详情 | 候选仍 501 text | 既有 accountz Rust 测试（有客户端时 501）；未列入本版对齐 |
| 默认列表/未知 acc/其它监控不回归 | S12/S29/S31-S34 | 其它分支未改；$G idle 详情 S34 保持 | Rust + clean-test 既有差分 |

**差分结果**：`tests/differential/monitoring_accountz_detail.py` 共 **4 个归一化事件**一致：
`acc=$G`、`acc=$G&include_unused=true`、`acc=$SYS`、`acc=$SYS&include_unused=true`。

**HTTP 互操作**：`tests/interop/monitoring_accountz_detail.py` 参考/候选均通过 **4 个检查**：
`$G`/`$SYS` 各两条路径、`$SYS` 常量/imports/exports/sublist_stats。
*** End Patch
