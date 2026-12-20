# S34 `/accountz?acc=$G`：空闲默认账户详情子集

**范围**：在 S32 `/accountz` 默认列表与未知账户错误基础上，补齐**空闲单账户、JetStream 关闭**
时的 `$G` 详情子集：
- 前置条件（候选显式检查）：`account == "$G"`、`config.jetstream == false`、
  `state.clients.is_empty()`（无任何客户端连接）；
- `GET /accountz?acc=$G`（及 `?acc=$G&include_unused=true`）→ HTTP 200、`application/json`：
  - 顶层：`{server_id, now, system_account:"$SYS", account_detail:{...}}`；
  - `account_detail`：
    - `account_name:"$G"`、`update_time`（候选为 server start_wall RFC3339，参考为账户创建/更新时间，
      动态归一化为 `<update_time>`）；
    - `expired:false`、`complete:true`、`jetstream_enabled:false`；
    - `leafnode_connections:0`、`client_connections:<当前连接数，空闲为0>`、`subscriptions:4`；
    - `imports`：四个 system service imports；
      - `$SYS.REQ.ACCOUNT.$G.STATZ` → `$SYS.REQ.ACCOUNT.PING.STATZ`（share:false）
      - `$SYS.REQ.USER.$G.INFO` → `$SYS.REQ.USER.INFO`（share:true）
      - `$SYS.REQ.ACCOUNT.$G.CONNZ` → `$SYS.REQ.ACCOUNT.PING.CONNZ`（share:false）
      - `$SYS.REQ.ACCOUNT.$G.CONNZ` → `$SYS.REQ.SERVER.PING.CONNZ`（share:false）
      每条含 `subject/account:"$SYS"/to/local_subject/type:"service"/invalid:false/share/tracking:false`；
      参考 imports 顺序不保证（Go map 遍历），差分/互操作按 `(to,subject)` 排序；
    - `name_tag:"$G"`；
    - `sublist_stats:{num_subscriptions:4, num_cache:0, num_inserts:4, num_removes:0,
      num_matches:0, cache_hit_rate:0, max_fanout:0, avg_fanout:0}`；
- 验证：
  - 差分 `monitoring_accountz_detail.py` 2 事件：`/accountz?acc=$G`、
    `/accountz?acc=$G&include_unused=true`；对 server_id/now/update_time 归一化、imports 排序后
    比较完整 JSON；参考/候选一致；
  - HTTP 互操作 `monitoring_accountz_detail.py` 在参考/候选均通过 2 个 200 检查：
    normalized server_id/now/update_time、account_detail 关键字段、4 条 imports 目的地集合、
    sublist_stats 固定值；
  - Rust monitoring 测试新增空闲 `$G` 详情断言，`$SYS` 仍 501。

**不包含 / 声明限制**：
- `$G` 详情只支持**空闲（无客户端连接）、JetStream 关闭**的默认单账户；有客户端连接或
  JetStream 开启时，候选仍返回 501 `account detail is not supported`（参考会返回真实详情），
  未对齐范围，不在差分/互操作中；
- `$SYS` 账户详情（is_system/exports/56 subscriptions/cache 统计等）仍 501 未实现；
- `imports` 四条为固定 system imports 投影；不实现真实 `$SYS` 服务、imports/exports 动态变化、
  client/leaf/subscription/sublist 统计动态计算、jetstream_enabled true 详情；
- `update_time` 动态归一化；imports 原始顺序不比较（参考 map 顺序不定）；
- 不比较 pretty JSON 缩进/键顺序与 httpReqStats；不覆盖多账户/operator/JWT/未使用账户；
- 仍缺 `/subsz`、`/jsz`、非空 `/routez` 等监控细节、HTTP auth/HTTPS、file/Raft/集群、MQTT、
  WebSocket、nkey/JWT/operator、多账户、完整配置/热重载等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["单节点 JS off，无客户端连接"] --> B["GET /accountz?acc=$G → 200 account_detail"]
    B --> C["字段：account_name $G、expired false、complete true、jetstream_enabled false"]
    B --> D["subscriptions 4；imports 四条 system service；sublist_stats 4/0/4/0/0/0/0/0"]
    B --> E["Leaf/Client connections 0；name_tag $G；update_time 动态"]
    F["有客户端连接或 JS 开启 / acc=$SYS"] --> G["候选 501 account detail is not supported（未对齐/未实现）"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    R(["GET /accountz?acc=<name>"]) --> KNOWN{"acc 为 $G 或 $SYS?"}
    KNOWN -- "否" --> E400["400 text/plain: Account <name> does not exist"]
    KNOWN -- "是" --> GATE{"acc==$G && !config.jetstream && state.clients.is_empty()?"}
    GATE -- "否" --> E501["501 text/plain: account detail is not supported"]
    GATE -- "是" --> DETAIL["构造 account_detail：account_name/update_time/expired/complete/jetstream_enabled/leafnode_connections/client_connections/subscriptions/imports(4)/name_tag/sublist_stats"]
    DETAIL --> OUT["write_http_response 200 OK application/json pretty"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    CFG["ServerShared：server_id, start_wall；config.jetstream=false"] --> GATE["account==$G && no clients"]
    STATE["State.clients.is_empty()"] --> GATE
    GATE --> NOW["SystemTime::now → now；start_wall → update_time"]
    GATE --> CONST["固定常量：expired=false, complete=true, jetstream_enabled=false, leafnode_connections=0, client_connections=0, subscriptions=4, name_tag=$G"]
    GATE --> IMP["imports 四条（4 组 subject/to/local_subject/share/type=service/invalid=false/tracking=false）"]
    GATE --> STATS["sublist_stats{num_subscriptions4,num_cache0,num_inserts4,num_removes0,num_matches0,cache_hit_rate0,max_fanout0,avg_fanout0}"]
    CONST --> JSON["{server_id,now,system_account:$SYS,account_detail:{...}}"]
    IMP --> JSON
    STATS --> JSON
    NOW --> JSON
```

口径/差异：

- `account_detail` 仅在空闲 JS-off `$G` 路径输出；其它已知 acc 走 501，未知 acc 走 400；
- imports 在参考中顺序不稳定（探针两次顺序不同），候选固定顺序；测试排序 imports；
- `update_time` 候选为服务器启动 wall time，参考为账户更新/启动时间；不比较实际值；
- `now`/`server_id` 动态归一化；字段类型/数值常量与参考在已测空闲 JS-off 状态一致；
- 该详情是**只覆盖空闲单账户的声明子集**；有客户端/JS on 时明确返回 501，不代表完整细节。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 脚本
    participant S as nats-server monitoring/accounts
    U->>S: GET /accountz?acc=$G（无客户端、JS off）
    S->>S: 查找 $G account；读取 AccountDetail/imports/sublist stats
    S-->>U: 200 {server_id,now,system_account:"$SYS",account_detail:{account_name:"$G",update_time,...,subscriptions:4,imports:[4],sublist_stats:{...}}}
    U->>S: GET /accountz?acc=$G&include_unused=true
    S-->>U: 200 同详情（单默认账户无额外项）
```

上游依据：`server/monitor.go` `HandleAccountz`/AccountDetail/AccountStat/ServiceImport 及
sublist stats 映射；`server/accounts.go` 默认 `$G` 账户 import 四条系统服务。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 脚本
    participant M as monitor_connection /accountz
    participant SH as ServerShared
    participant ST as State
    U->>M: GET /accountz?acc=$G
    M->>ST: lock_state().clients.is_empty()（true）
    M->>SH: config.jetstream=false；server_id/start_wall；now=SystemTime::now
    M->>M: 构造 account_detail（常量 + imports 四条 + sublist_stats）并 pretty JSON
    M-->>U: 200 application/json account_detail
    U->>M: GET /accountz?acc=$G&include_unused=true
    M-->>U: 200 同详情
    U->>M: GET /accountz?acc=$SYS（或 $G 有客户端）
    M-->>U: 501 text/plain account detail is not supported（未实现详情）
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| 空闲 JS-off `$G` 详情 200 与字段集合 | HandleAccountz AccountDetail（account_name/update_time/expired/complete/jetstream_enabled/leafnode/client/subscriptions/imports/name_tag/sublist_stats） | `/accountz` 分支：account==$G && !jetstream && clients.is_empty → 构造上述 JSON；pretty 200 | `tests/monitoring.rs` 7 个测试（新增 idle detail）；`monitoring_accountz_detail.py` 2 事件；`monitoring_accountz_detail.py` HTTP 互操作 |
| imports 四条 system service 及字段 | `$G` account imports 四条（STATZ/INFO/CONNZ×2） | 固定四次 json! 对象：subject/account/to/local_subject/type service/invalid false/share/tracking | Rust 断言 4 条目的地/字段；差分/互操作排序 imports 后比较完整对象 |
| sublist_stats 固定值/订阅数4 | `$G` 空闲资源统计 4/0/4/0/0/0/0/0 | 常量值同一对象；subscriptions=4 | Rust/差分/互操作 assert |
| update_time/now/server_id 动态归一化 | 账户更新/当前时间/随机 ID | format_rfc3339(start_wall/now)/本候选 ID | 差分 normalize 三键；互操作断言 server_id 非空、now/update_time 字符串；Rust 断言 Z 结尾 |
| 有客户端或 JS on 的 `$G` 详情、`$SYS` 详情 | 200 真实动态详情 | 候选 501 text | 既有 accountz Rust 测试（有客户端时 $G/$SYS 501）；本版只对新空闲路径声明对齐；其余明确未对齐 |
| 既有默认列表/未知 acc/其它监控不回归 | S12/S29/S31/S32/S33 | `/accountz` 无 acc、未知 acc、connz auth、healthz/topology 分支不变 | 既有 Rust monitoring 6 + 新增1；clean-test 既有差分 |

**差分结果**：`tests/differential/monitoring_accountz_detail.py` 共 **2 个归一化事件**：
`/accountz?acc=$G`、`/accountz?acc=$G&include_unused=true`；归一化 server_id/now/update_time，
按(to,subject)排序 imports 后完整 JSON 与参考一致。

**HTTP 互操作**：`monitoring_accountz_detail.py` 在参考/候选均通过 2 个检查：200 application/json、
动态字段类型、account_detail 固定值与四条 imports 目的地集合、sublist_stats。
*** End Patch


## v0.30.0 测试扩展（subscribed-before-publish）

- accountz detail 差分由 4→6 个归一化事件：新增一个原始 TCP 客户端已连接且 `SUB foo`、尚未 PUB 时 `/accountz?acc=$G` 与 `include_unused=true` 两条（client_connections1、subscriptions5、sublist_stats 5/0/5/0/0/0/0/0）；参考/候选一致。
- HTTP interop 由 4→5 检查：同一 no-publish subscribed 客户端 `$G` 详情断言通过；Rust 测试仍 88、脚本仍 59 步。
