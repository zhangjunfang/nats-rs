# S39 `/jsz`：JetStream 开启的原始空账户投影与选项规则

**范围**：在 S38 的 `/jsz` JetStream 关闭路径之上，补齐 **JetStream 开启、单节点、内存旧单账户仍为空**（刚启动、从未处理 `$JS.API.*`，无任何 stream/consumer）时的 `JSInfo` 投影。要求候选以 `--jetstream --store_dir <dir>` 启动（参考等价 `-js -sd <dir>` 或 `--jetstream --store_dir`）；不含任何真实 stream/consumer 详情。上游来源：`server/monitor.go` `HandleJsz`/`Jsz`/`JSInfo`/`JSzOptions`、`accountDetail` 空账户分支；`server/jetstream.go` 的 `JetStreamConfig`/`JSLimitOpts`/`JetStreamStats`/`JetStreamAPIStats` 默认值；`server/opts.go` 的 JetStream 默认 limits 与 store_dir join；`server/server.go` 的 `js.accounts["$G"]` 初始化。

## 已对齐行为

- 参数解码顺序、空值、布尔/整数错误、溢出、400 文案与 S38 完全相同（`accounts,streams,consumers,direct-consumers,config,offset,limit,leader-only,raft,stream-leader-only`）。JS on 下非法参数仍先返回 400；全部合法才进入 JS on 投影。
- JS on 且 `state.js_streams.is_empty() && !state.js_api_activity && config.store_dir Some` 时返回 200 完整顶层 `JSInfo`（`server_id`/`now` 动态）：

```json
{
  "server_id": "<id>", "now": "<RFC3339>",
  "memory": 0, "storage": 0, "reserved_memory": 0, "reserved_storage": 0,
  "accounts": 1, "ha_assets": 0,
  "api": {"total": 0, "errors": 0, "level": 5},
  "config": {
    "max_memory": 0, "max_storage": 0,
    "store_dir": "<dir>/jetstream", "strict": true, "sync_interval": 120000000000
  },
  "limits": {"default_max_consumers": 1000},
  "streams": 0, "consumers": 0, "messages": 0, "bytes": 0, "total": 1
}
```

- **动态/环境字段**：
  - `server_id`、`now` 归一化为占位符；
  - `config.store_dir` = CLI `--store_dir` 目录 `join("jetstream")`；差分/互操作向参考与候选传同一绝对目录，精确比较该字符串；
  - `config.max_memory`、`config.max_storage` 参考由主机 RAM/磁盘阈值计算（Go `jetStreamLimits`），机器相关；候选未计算固定 0；差分/互操作仅归一化这两个字段为 `<machine_max_memory>`/`<machine_max_storage>`，其余全部精确比较。
- JS on 顶层没有 `disabled`（omitempty false）；`api.level=5`；`accounts=1`/`total=1`；`limits.default_max_consumers=1000`；`strict=true`；`sync_interval=120000000000` 纳秒（120s）。

### `account_details` 选项派生与过滤（仅一个 JetStream 账户 `$G`，空详情）

参考 `Jsz` 的选项逻辑：

1. `if opts.Consumer { opts.Streams = true }`；`if opts.Streams && opts.Account == "" { opts.Accounts = true }`；
2. `jsi.Accounts = len(js.accounts)`、`jsi.Total = len(accounts)` 始终为 1（不受过滤影响）；并计算所有账户/stream 的统计（此范围均为 0）；
3. 若 `opts.Account` 精确匹配 `$G`（`acc=$G`），`filterIdx` 命中，`accounts` 变为仅该账户，**targeted 优先于 Accounts/offset/limit**；
4. 否则若 `opts.Accounts`：默认 `Limit` 0→1024、`Offset<0→0`；`Limit>0` 时排序 `[$G]`，`offset=min(opts.Offset,1)` 后切片，再取 `min(opts.Limit, 剩余)`；`Limit<0` 时 `if opts.Limit > 0` 不成立，**跳过分页**保留全部 1 个账户；`Limit` 为空/0→1024；
5. 否则 `accounts=nil`；
6. 仅当最终账户数 >0 时写 `account_details`；空切片/无账户时省略字段。

| 查询形态（JS on，空账户） | `account_details` | 说明 |
|---|---|---|
| `/jsz` | 省略 | 无 accounts/streams/consumers，acc 空 |
| `accounts=1/true/empty` | 包含 `$G` | accounts 选项 true；empty=false 省略 |
| `streams=1` | 包含 `$G` | streams && acc空 → Accounts=true |
| `consumers=1` | 包含 `$G` | consumers→streams→accounts |
| `direct-consumers=1` | 省略 | 不派生 Accounts/Streams |
| `config=1`、`raft=1`、`stream-leader-only=1` | 省略 | 不派生 Accounts |
| `leader-only=1/true` | 省略 | 单节点无集群，仍 200 原始投影（不是 S38 JS off 的 400） |
| `acc=$G`（任意其它 flags/offset/limit） | 包含 `$G` | targeted 命中优先 |
| `acc=NOPE` 或 `acc=$SYS` | 省略 | filterIdx=-1 且 Accounts 默认 false |
| `acc=NOPE&accounts=1` | 包含 `$G` | filterIdx=-1，但 Accounts=true 时返回全部账户（仍只有 `$G`）|
| `acc=NOPE&streams=1`、`acc=NOPE&consumers=1` | 省略 | acc 非空时 streams/consumers 不自动开启 Accounts |
| `accounts=1&offset=1&limit=1` / `offset=5&limit=1` | 省略 | 单账户列表切片为空 |
| `accounts=1&offset=0&limit=2` | 包含 `$G` | offset0 < len1 |
| `accounts=1&offset=-2&limit=-1` | 包含 `$G` | offset 归0；limit<0 跳过分页 |
| `accounts=1&offset=1&limit=-1` | 包含 `$G` | limit<0 跳过分页，即使 offset 超出 |

包含时 `account_details` 为一项（字段全部精确）：

```json
[{
  "name": "$G", "id": "$G",
  "memory": 0, "storage": 0,
  "reserved_memory": 18446744073709551615,
  "reserved_storage": 18446744073709551615,
  "accounts": 0, "ha_assets": 0,
  "api": {"total": 0, "errors": 0, "level": 0}
}]
```

- `reserved_*` 为参考空 JetStream 账户的 `u64::MAX`（`math.MaxUint64` 占位/未计量值）；`api.level` 在账户详情为 0，而顶层 usage API level 为 5；
- 空账户无 `stream_detail`/`consumer_detail`/`direct_consumer_detail`/`mirror`/`sources`/raft groups（全部 omitempty 省略）；`streams/consumers/messages/bytes` 顶层为 0。

## 状态门禁与未对齐边界

- **pristine 条件**：`state.js_streams.is_empty() && !state.js_api_activity`。`State.js_api_activity` 在任何带 reply 的 `$JS.API.*` 请求进入 `handle_js_api` 时置位（即使 API 路径未知、无 stream 创建成功/后来被删除）。该条件不满足时返回 501 `jetstream /jsz with streams or API activity is not supported`，因为上游 usage/API counters/stream details 会变化。
- **store_dir**：S39 仅对齐显式 `--store_dir <dir>`；未提供时返回 501 `jetstream /jsz requires explicit store_dir in this subset`（参考使用默认临时目录）。CLI 长选项 `--store_dir` 已保存到 `ServerConfig.store_dir`；Rust 未实现 `-sd` 短别名。
- **明确未对齐**：JetStream 开启后一旦创建/存在任意 stream 或曾处理 `$JS.API.*`，参考 200 输出动态 `config/api/usage/account_details/stream_detail/consumer_detail`，候选 501；不实现 `streams=1`/`consumers=1`/`direct-consumers=1`/`config=1` 的详情展开、`raft`/`stream-leader-only`、`leader-only` 集群过滤、`meta_cluster`、真实多账户分页排序；
- `max_memory/max_storage` 候选固定 0，不按主机 RAM/磁盘计算，仅因测试规范化而比较；不实现 JetStream store limits 配置（strict/sync_interval/limits 可配）、默认 store_dir 解析、file/Raft/集群等；
- 其它全局未实现项同验证文档（`$SYS` 动态、`/subsz` 活动后动态、MQTT/WebSocket、nkey/JWT/operator、HTTP auth/HTTPS、完整配置/热重载等）。

## 验证

- Rust 总 **107 通过，0 失败**（库单元32 + core15 + governance8 + authorization6 + TLS3 + monitoring **17** + JetStream20）；`jsz_enabled_pristine_projection_option_rules_and_unsupported_states` 覆盖：
  - 10 个 JS on 合法路径（default、accounts/streams/consumers 各组合、direct-consumers、acc=$G/leader-only、acc=NOPE、acc=NOPE&accounts、account pagination offset1/offsetneg limitneg），逐一断言完整顶层 JSInfo 与 account_details 是否出现；
  - 非法参数 accounts=maybe、limit=maybe 仍 400；
  - 发 `PUB $JS.API.STREAM.INFO.MISSING _INBOX.jsz 2`（带 reply 才会进入 `handle_js_api`）后 `/jsz`、`/jsz?accounts=1`、`/jsz?leader-only=1` 均 501 `jetstream /jsz with streams or API activity is not supported`；
  - `jetstream=true` 但 `store_dir=None` 时 `/jsz` 501 `requires explicit store_dir`，非法 accounts 仍 400；
  - Rust 断言候选 `config.max_memory/max_storage=0`、`store_dir="<configured>/jetstream"`、strict/sync/limits/api level 等完整对象；
- 差分 `tests/differential/monitoring_jsz_enabled.py`：以相同 `--jetstream --store_dir <workdir>/jetstream-store` 启动参考/候选，**28 个归一化事件一致**（24 个合法 JS on 投影与选项规则 +4 个 400：accounts-maybe、offset-maybe、leader-only-maybe、limit-overflow）。`server_id/now` 与 `config.max_memory/max_storage` 规范化为占位符；`store_dir` 精确断言为 `<workdir>/jetstream-store/jetstream`，其余顶层/account_details 全字段精确比较；
- HTTP interop `tests/interop/monitoring_jsz_enabled.py`：参考/候选各通过 **28 个检查**，按事件断言完整顶层 JSInfo（含/不含 `account_details`）、空账户对象、400 原文与 Content-Type；
- clean-test 当前共 **77 步**（S39 引入时65步；S40 增94–96日志；v0.36 Kiri容器检查仍第68步/97日志；v0.37增加S41第69/70步/日志98–100并更新Kiri为9检查）；S39 差分日志 `91-monitoring-jsz-enabled-differential.log`，interop 候选/参考日志 `92/93-interop-monitoring-jsz-enabled-*.log`；当前证据目录 `artifacts/verification/v0.45.0/`；当前版本检查 **40 场景/200 图**。

## 1. 业务流程图

```mermaid
flowchart LR
    A["运维 GET /jsz?...（候选 --jetstream --store_dir dir）"] --> B["请求计数 + 按固定顺序解码/校验参数"]
    B -- "非法/溢出" --> E400["400 text/plain Go 精确文案"]
    B -- "全部合法" --> C{"config.jetstream?"}
    C -- "false" --> S38["S38 JS off disabled 投影/leader-only 400"]
    C -- "true" --> P{"无 stream 且从未处理 $JS.API.* 且显式 store_dir?"}
    P -- "否" --> E501["501 未实现动态/缺 store_dir"]
    P -- "是" --> OPTS["计算 accounts=1,total=1；派生 Accounts 选项/targeted 优先/offset-limit 规则"]
    OPTS --> OUT["200 application/json：JS on 空 JSInfo（memory/storage0,api level5,config strict/sync/store_dir,limits max_consumers1000）"]
    OUT --> AD{"account_details 包含条件"}
    AD -- "accounts/streams/consumers 或 targeted/acc=NOPE&accounts 且分页保留" --> W["写 account_details[0]：$G reserved_*=u64 max api.level0"]
    AD -- "否则/空页" --> OMIT["省略 account_details"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    S(["GET /jsz"]) --> D["S38 固定顺序解码 10 参数"]
    D -- "Err" --> E400["400 返回首个错误"]
    D --> JS{"config.jetstream"}
    JS -- "false" --> OFF["S38 disabled 投影（leader-only→400）"]
    JS -- "true" --> ST["lock_state：streams.is_empty() && !js_api_activity?"]
    ST -- "false" --> E501A["501 jetstream /jsz with streams or API activity is not supported"]
    ST -- "true" --> DIR{"store_dir Some?"}
    DIR -- "false" --> E501B["501 jetstream /jsz requires explicit store_dir in this subset"]
    DIR -- "true" --> DER["consumers→streams；streams&&acc空→accounts=true"]
    DER --> IDX{"acc == \"$G\"?"}
    IDX -- "是" --> INC["include=true（忽略 offset/limit）"]
    IDX -- "否" --> ACC{"accounts_option?"}
    ACC -- "否" --> EXC["include=false"]
    ACC -- "是" --> LIM["js_offset=max(offset,0)；js_limit=limit==0?1024:limit"]
    LIM --> PAGE{"js_limit<=0?"}
    PAGE -- "是（负 limit 不分页）" --> INC
    PAGE -- "否" --> OFFS{"js_offset < 1?"}
    OFFS -- "是" --> INC
    OFFS -- "否" --> EXC
    INC --> BUILD["顶层 JSInfo 固定/计算字段 + store_dir.join(jetstream)"]
    EXC --> BUILD
    BUILD --> ADD["if include: account_details=[$G空账户]"]
    ADD --> OUT["200 JSON pretty"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    CLI["CLI --store_dir dir"] --> CFG["ServerConfig.store_dir: Option<PathBuf>"]
    CFG --> DIRP["dir.join('jetstream').to_string_lossy() = config.store_dir"]
    CFG --> ST["Server::start → ServerShared.config；State.js_streams empty, js_api_activity=false"]

    Q["query map"] --> DEC["decode_query_bool/i64（同 S38）"]
    DEC --> VARS["accounts_option, streams_option, consumers_option, offset, limit, leader_only, ..."]
    VARS --> DERIVE["consumers→streams；streams&&acc空→accounts=true；targeted $G"]
    ST --> GATE["pristine = streams.is_empty() && !js_api_activity"]
    GATE --> DERIVE
    DERIVE --> AD{"include_accounts"}
    AD --> OBJ["JSInfo 顶层对象：accounts1,total1,ha_assets0,api{0,0,5}, memory/storage/reserved0, config{max_mem0,max_storage0,store_dir,strict true,sync_interval120e9}, limits{default_max_consumers1000}, streams/consumers/messages/bytes0"]
    AD --> DETAIL["account_details[0]：name/id $G, memory/storage0, reserved_* u64::MAX, accounts0,ha_assets0,api{0,0,0}"]
    OBJ --> RESP["200 application/json (omitempty: no disabled, optional account_details)"]
    DETAIL --> RESP
    NOTE["参考 config.max_memory/max_storage: host-dependent（规范化占位）；候选固定0"] --> OBJ
```

**口径补充**：

- `api.level` 顶层 5 是参考 JS usage stats 的 API level 默认值；空账户详情内 `api.level` 为 0，两者不可混用。
- `reserved_memory/reserved_storage` 顶层 usage 是 0；空账户详情的保留字节字段是 `18446744073709551615`（u64::MAX）。
- `total=1` 是 JetStream accounts 数（不是 stream 数，也不是过滤后的 result 数）；`accounts=1` 同理。过滤只影响 `account_details` 的出现。
- `limit=0` 经 `Jsz` 归一化为 1024；`limit=-1` 保持负值并跳过按账户分页；`offset<0`→0；targeted `acc=$G` 先于这些分页步骤。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 监控脚本
    participant H as HandleJsz (monitor.go)
    participant J as Jsz
    participant JS as jetStream（内存空账户元数据）
    U->>H: GET /jsz?accounts=1&offset=-2&limit=-1（JS on, -sd dir）
    H->>H: httpReqStats["/jsz"]++; 解码10参数（同S38）
    H->>J: Jsz(opts{Accounts:true,Offset:-2,Limit:-1,...})
    J->>J: Offset<0→0；Limit!=0 保持 -1；Consumer? no；Streams&&Account空? no
    J->>JS: getJetStream()!=nil && isEnabled
    J->>J: jsi.Config=js.config{strict:true,sync_interval:120s,store_dir:dir/jetstream,max_mem:host,max_storage:host}; jsi.Limits=&defaults{1000}
    J->>JS: accounts=[$G]；jsi.Total=1；usageStats→API level5/其他0；遍历空streams→streams/consumers/messages/bytes0
    J->>J: filterIdx=-1；opts.Accounts=true且opts.Limit=-1不进入if Limit>0 → accounts保持[$G]
    J->>JS: accountDetail($G)：storageTotals→memory0/storage0；reserved_* u64 max；api level0；streams空→无stream_detail
    JS-->>J: AccountDetail{name:$G,id:$G,...}
    J-->>H: JSInfo{accounts1,total1,api.level5,config...,limits...,account_details[$G]}
    H-->>U: 200 application/json（server_id/now动态；max_memory/max_storage机器相关）
    U->>H: GET /jsz?acc=$G&leader-only=1（JS on 单节点）
    H->>J: Jsz(opts{Account:$G,LeaderOnly:true})
    J->>J: isLeader=true（无cluster）；filterIdx命中→accounts=[$G]（targeted优先）
    J-->>H: 200 同 JSInfo，account_details包含（不是 not leader）
    U->>H: GET /jsz?acc=NOPE&streams=1
    H->>J: Jsz(opts{Account:NOPE,Streams:true})
    J->>J: Streams=true但Account非空→Accounts不派生为true；filterIdx=-1→accounts=nil
    J-->>H: 200 JSInfo，无account_details
    U->>H: GET /jsz?accounts=maybe
    H->>H: decodeBool失败→400；不调用Jsz
    participant C as 客户端
    C->>JS: PUB $JS.API.STREAM.INFO.MISSING _INBOX 2 {}
    JS->>JS: handle API（计数/使用量可能变化）
    U->>H: GET /jsz
    H->>J: Jsz(...)
    J->>JS: usageStats/streams/account details → 非原始值
    J-->>H: 200 动态 JSInfo（候选此状态501未实现）
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 监控脚本
    participant M as monitor_connection /jsz 分支
    participant S as jsz_json
    participant SH as ServerShared/State
    participant SL as Sublist/Streams（不修改）
    U->>M: GET /jsz?...（--jetstream --store_dir dir）
    M->>M: count_http_request("/jsz")
    M->>S: jsz_json(shared,&query)
    S->>S: 固定顺序 decode_query_bool/i64（accounts..stream-leader-only）
    alt decode Err
        S-->>M: Err(400,Go message) → 400 text/plain
    else !config.jetstream
        S-->>M: S38 disabled JSInfo 或 leader-only 400
    else jetstream on
        S->>SH: lock_state: streams.is_empty()? js_api_activity?
        alt 非原始状态
            S-->>M: Err(501,"jetstream /jsz with streams or API activity is not supported")
        else 原始状态但 store_dir None
            S-->>M: Err(501,"jetstream /jsz requires explicit store_dir in this subset")
        else 原始 + store_dir Some
            S->>S: consumers→streams；streams&&acc空→accounts=true；targeted acc==$G
            S->>S: include_accounts = target || (accounts && (limit<=0 || max(offset,0)<1))
            S->>S: store_path=config.store_dir.join("jetstream")
            S->>S: serde_json::json! 顶层 JS on 空投影（accounts1,total1,api level5,config{0,0,store_path,strict,sync},limits1000）
            opt include_accounts
                S->>S: output["account_details"]=json!([$G空账户 reserved u64::MAX api.level0])
            end
            S-->>M: Ok(Value)
            M->>M: serde_json::to_vec_pretty
            M-->>U: 200 application/json
        end
    end
    participant C as Client（Rust test）
    C->>SH: PUB $JS.API.STREAM.INFO.MISSING _INBOX.jsz {}（带reply）
    SH->>SH: handle_js_api: state.js_api_activity=true；返回/发送 reply
    S->>SH: GET /jsz → lock_state: !js_api_activity false
    S-->>M: Err(501 "with streams or API activity")
    M-->>U: 501 text/plain
    U->>M: GET /jsz（无 store_dir 但 --jetstream）
    S-->>M: Err(501 "requires explicit store_dir in this subset")
    M-->>U: 501 text/plain；非法参数仍先400
```

## 6. 追踪与验证

| 规则 | nats-server v2.15.4 | nats-rs | 测试 / 证据 |
|---|---|---|---|
| JS on 原始顶层投影 | `Jsz`：JS enabled 时设 `Limits`、`Config`、usageStats(API level5)、accounts/total1、空streams计数0 | `jsz_json` JS on pristine 分支返回17+字段固定对象，api level5，无 disabled | Rust 10 合法路径完整对象；差分24合法事件；interop24完整对象 |
| store_dir | `-sd dir`/`--store_dir dir` → Config.StoreDir = filepath.Join(dir,"jetstream") | `ServerConfig.store_dir`（CLI --store_dir）→ PathBuf join("jetstream") string | 差分/互操作传同一目录并精确断言路径；Rust `/tmp/nats-rs-monitor-store/jetstream` |
| machine limits | Config.max_memory/max_storage 来自主机 RAM/磁盘阈值 | 候选固定0，字段存在；测试规范化为 `<machine_max_*>` | 差分 normalize；interop expected placeholders；文档明确未计算 |
| `limits/strict/sync_interval` | 默认 JSLimitOpts.DefaultMaxConsumers1000；strict true；sync 120s | 固定 `limits.default_max_consumers:1000`、`strict:true`、`sync_interval:120000000000` | Rust/差分/互操作完整对象 |
| `api.level` 顶层/账户 | usageStats API level5；accountDetail里JetStreamAPIStats零值 level0 | 顶层5；account_details api level0 | 完整对象断言；差分/互操作 |
| 空账户 reserved_* | accountDetail storageTotals 空账户 reserved=max uint64 | `u64::MAX` serde JSON 18446744073709551615 | Rust/差分/互操作完整对象 |
| Accounts/Streams/Consumers 派生 | consumers→streams；streams&&Account==""→Accounts=true；direct/config/raft不派生 | `consumers_option`→`streams_option`；`streams_option && account.is_empty()`→`accounts_option`；其余忽略 | 24合法事件覆盖 default/accounts/streams/consumers/direct/config/raft/stream-leader-only/all flags/leader-only；Rust 10路径 |
| targeted acc 优先 | filterIdx匹配 `$G` → accounts=[G] 优先于 Accounts/pagination；acc=NOPE filterIdx=-1 后走 Accounts | `if account=="$G" {true}`；否则 accounts_option 再分页 | 差分 acc-g/all-flags-acc-g/direct-consumers-acc-g/acc-unknown-accounts/acc-unknown-streams/consumers；Rust acc=NOPE&accounts=1 等 |
| 分页边界 | Offset<0→0；Limit==0→1024；Limit>0切片；Limit<0跳过分页 | `js_offset=offset.max(0)`；`js_limit=limit==0?1024:limit`；`include = js_limit<=0 || js_offset<1` | 差分 offset1/neg/0/5、limit1/2/-1；Rust offset1limit1、negneg、offset1limitneg |
| 非原始状态 JS on | 200 动态（API counters/stream/consumer details/usage） | `!streams.is_empty() \|\| js_api_activity` → 501 `with streams or API activity` | Rust API 活动后三路径501；S39边界明确，未列为一致 |
| store_dir 缺失 | 参考使用默认临时目录仍200 | 501 `requires explicit store_dir in this subset` | Rust；文档明确仅显式 --store_dir 对齐 |
| 参数校验/JS off 回归 | S38 HandleJsz/decodeBool/decodeInt；JS on 合法 leader-only 200 | 共享 decode；JS on 非法仍400；JS on leader-only 走原始投影200；S38 JS off 分支保持 | Rust jsz disabled 13 tests；差分 S38 25仍通过；S39 4错误事件 |

**差分结果**：`tests/differential/monitoring_jsz_enabled.py` 参考/候选 **28 个归一化事件一致**（24 合法 JS on 投影+4 错误；仅 server_id/now/config.max_memory/config.max_storage 规范化，store_dir 精确）。

**HTTP interop**：`tests/interop/monitoring_jsz_enabled.py` 参考/候选各通过 **28 个检查**（完整顶层对象、account_details 条件与对象、400原文/类型）。
