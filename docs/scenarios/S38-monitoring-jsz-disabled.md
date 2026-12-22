# S38 `/jsz`：JetStream 关闭投影与查询校验子集

**范围**：nats-server v2.15.4 `GET /jsz` 在 **JetStream 关闭**下的 disabled `JSInfo` 投影、参数解码顺序与错误路径。JetStream 开启的原始空账户投影由 [S39](S39-monitoring-jsz-enabled-pristine.md) 补充；本页的 S38 图表/断言只描述 README 所述 JS-off 分支（v0.33.0 引入）。上游：`server/monitor.go` `HandleJsz`/`Jsz`/`JSInfo`/`JetStreamStats`/`JetStreamAPIStats`/`JetStreamConfig`；`jetstream.go` 零值统计；`errors.go` `errSkipZreq`。

## 已对齐行为（JetStream 关闭）

- `/jsz` 每个请求先 `http_req_stats["/jsz"]++`（包括随后 400/501）。
- 参数按 `HandleJsz` **固定顺序**解码：`accounts`、`streams`、`consumers`、`direct-consumers`、`config`（bool）→ `offset`、`limit`（int）→ `leader-only`（bool）→ `raft`、`stream-leader-only`（bool）。多个非法参数只返回顺序最靠前的错误。
- 空值/缺省：bool=false、int=0；bool 受 Go `ParseBool` 集合约束，其它 400 `Error decoding boolean for '<key>': strconv.ParseBool: parsing "<value>": invalid syntax`；int 非法 400 `Error decoding int for '<key>': strconv.Atoi: parsing "<value>": invalid syntax`，溢出原因 `value out of range`。
- JS off 且 `leader-only=1/true`：`Jsz` 的 `errSkipZreq` 分支 → **400** `text/plain; charset=utf-8` `filtered response: not leader`。`leader-only=0/false/空` 不触发。
- JS off 的合法请求返回完整 disabled JSON（`server_id`/`now` 动态）：

```json
{
  "server_id": "<id>", "now": "<RFC3339>",
  "memory": 0, "storage": 0, "reserved_memory": 0, "reserved_storage": 0,
  "accounts": 0, "ha_assets": 0,
  "api": {"total": 0, "errors": 0, "level": 0},
  "disabled": true,
  "config": {"max_memory": 0, "max_storage": 0},
  "streams": 0, "consumers": 0, "messages": 0, "bytes": 0, "total": 0
}
```

- 嵌入 `JetStreamStats` 的 memory/storage/reserved_memory/reserved_storage/accounts/ha_assets/api 非 omitempty 全输出零值；`api` 三字段 `total/errors/level` 0；`Disabled:true` 输出；`Config` 结构体整体输出，零值 `store_dir/sync_interval/strict` 省略，保留 `max_memory/max_storage:0`；`limits/meta_cluster/account_details/streamers_leader/consumers_leader` 等省略；合法查询 flags、offset/limit、acc 均不改变 disabled 投影。

## 验证

- 库单元 32；monitoring **17**（其中 `jsz_disabled_projection_query_validation_and_error_order` 专测 S38：8 合法路径完整对象、15 个 400、请求计数23）；总 Rust **113 通过**；
- 差分 `tests/differential/monitoring_jsz.py`：**25 个归一化事件一致**（10 合法 disabled 投影 +15 错误：10类 bool/int/overflow、2个顺序、leader-only 1/true、JS off filtered 文案）；
- HTTP interop `tests/interop/monitoring_jsz.py`：参考/候选各 **25 检查**，完整 disabled JSON 精确比较与400原文；
- clean-test 当前共 **77 步**（S38 引入时63步；S39 增91–93日志；S40 增94–96日志；v0.36 Kiri仍第68步/97日志；v0.37增S41第69/70步/日志98–100并更新Kiri为9检查；v0.38增S42第71/72步/日志101–103；v0.39增S43第73/74步/日志104–106；v0.40增S44第75/76步/日志107–109；v0.41增Rust外部参考差分第77步/日志110；v0.42该步增加S43 Rust参考差分12事件（与S44共22）；v0.43新增官方async-nats客户端S43/S44参考差分；v0.44新增官方客户端S42动态16事件；v0.45新增官方客户端S40动态9事件；v0.46新增官方客户端S41动态18事件；v0.47新增S45 ack_wait到期后下一次pull重投8事件；v0.48新增S46多pending到期重投6事件；v0.49新增S47同一消息连续两次超时重投7事件；v0.50新增S48 delayed NAK到期后下一次pull重投8事件并修复delay解析；v0.51新增S49 max_deliver上限耗尽跳转新消息6事件并实现上限（共12测试，122 events））；当前证据目录 `artifacts/verification/v0.51.0/`；版本检查 **44 场景/220 图**。

## 不包含 / 明确未对齐

- 本页 S38 只声明 JetStream 关闭分支；JetStream 开启时：**原始空账户 + 显式 `--store_dir`** 由 S39 对齐（200 JS on 投影、account_details 规则）；有 stream/API 活动或未显式 store_dir 时仍 501（参考200动态详情），机器相关 `max_memory/max_storage` 在 S39 比较中规范化。
- S38 自身不对 JS on 的 limits/config/store_dir/API level/账户详情做断言；`$SYS` 动态、`/subsz` 活动后动态、非空 topology、HTTP auth/HTTPS、file/Raft/集群、MQTT/WebSocket、nkey/JWT/operator、多账户、完整配置/热重载等仍缺（见验证文档）。

## 1. 业务流程图

```mermaid
flowchart LR
    A["GET /jsz?..."] --> B["请求计数 + 按固定顺序解码"]
    B -- "非法/溢出" --> E400["400 text/plain Go 精确文案"]
    B -- "合法，JetStream 关闭" --> L{"leader-only=true?"}
    L -- "是" --> F400["400 filtered response: not leader"]
    L -- "否" --> OK["200 application/json：disabled:true 零值 JSInfo"]
    B -- "合法，JetStream 开启" --> JON["转 S39 原始空账户投影；非原始/缺 store_dir →501"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    S(["GET /jsz"]) --> CNT["count_http_request('/jsz')"]
    CNT --> D["accounts → streams → consumers → direct-consumers → config → offset → limit → leader-only → raft → stream-leader-only"]
    D -- "任一 Err" --> E400["400 首个错误；后续不解析"]
    D -- "全部 Ok" --> JS{"config.jetstream?"}
    JS -- "true" --> S39["jsz_json S39：pristine/store_dir→200 空投影；否则501"]
    JS -- "false" --> LO{"leader-only true?"}
    LO -- "是" --> F400["400 filtered response: not leader"]
    LO -- "否" --> BUILD["零值 JSInfo + Disabled:true 固定对象"]
    BUILD --> JSON["pretty JSON 200"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    Q["HTTP query"] --> D["decode_query_bool×8 / decode_query_i64×2；空=false/0；Go 文案"]
    D -- "Err" --> T["400 text/plain"]
    D -- "Ok（值仅影响 JS on/S39）" --> DIS{"!jetstream && leader_only"}
    DIS -- "true" --> F["400 filtered response: not leader"]
    DIS -- "false（JS off）" --> OBJ["JSInfo{server_id,now,memory0,storage0,reserved0,accounts0,ha_assets0,api{0,0,0},disabled:true,config{max_memory0,max_storage0},streams0,consumers0,messages0,bytes0,total0}"]
    OBJ --> RESP["200 application/json"]
    D --> S39["JS on → S39"]
```

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 监控脚本
    participant H as HandleJsz
    participant Q as decodeBool/decodeInt
    participant J as Jsz
    U->>H: GET /jsz?accounts=1&leader-only=0（JS off）
    H->>H: httpReqStats["/jsz"]++
    loop 固定顺序10参数
        H->>Q: decode...
        Q-->>H: 合法
    end
    H->>J: Jsz(opts)
    J->>J: getJetStream()==nil && !LeaderOnly → jsi.Disabled=true
    J-->>H: 零值 JSInfo + Disabled
    H-->>U: 200 application/json disabled投影
    U->>H: GET /jsz?leader-only=1
    H->>J: Jsz(LeaderOnly=true)
    J-->>H: errSkipZreq wrapped "not leader"
    H-->>U: 400 text/plain filtered response: not leader
    U->>H: GET /jsz?accounts=maybe&offset=maybe
    H->>Q: decodeBool(accounts)失败
    H-->>U: 400 Error decoding boolean for 'accounts'...
    U->>H: GET /jsz?raft=maybe&stream-leader-only=maybe
    H-->>U: 400 Error decoding boolean for 'raft'...
    U->>H: GET /jsz（JS on，由S39覆盖）
    H-->>U: 200 JS on JSInfo（原始空账户/S39；动态状态本候选501）
```

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 监控脚本
    participant M as monitor_connection /jsz
    participant S as jsz_json
    participant D as decode_query_bool / decode_query_i64
    U->>M: GET /jsz?...
    M->>M: count_http_request("/jsz")
    M->>S: jsz_json(shared,&query)
    S->>D: 固定顺序解码10参数（任何 Err →400）
    alt !shared.config.jetstream
        alt leader_only
            S-->>M: Err(400,"filtered response: not leader")
        else
            S->>S: serde_json::json! disabled:true 零值 JSInfo
            S-->>M: Ok(Value)
        end
    else shared.config.jetstream
        S->>S: S39 pristine/store_dir 门禁 → 200 JSInfo 或 501
        S-->>M: Ok(Value) / Err(501,message)
    end
    M-->>U: 200 application/json 或 400/501 text/plain
    U->>M: GET /varz
    M-->>U: http_req_stats["/jsz"] 包含所有已处理请求计数
```

## 6. 追踪与验证

| 规则 | nats-server v2.15.4 | nats-rs | 测试 / 证据 |
|---|---|---|---|
| 先计数 | HandleJsz 开头 `httpReqStats[JszPath]++` | `/jsz` 分支先 `count_http_request("/jsz")` | Rust `varz["http_req_stats"]["/jsz"]==23`；S38 |
| 解码顺序/空值/错误/溢出 | decodeBool×8/decodeInt×2；Go 精确文本 | `jsz_json` 顺序调用共用 helper；空=false/0；溢出 value out of range；`Error decoding boolean/int for` | Rust 15 错误；差分 25 事件；interop25检查 |
| JS off disabled 投影 | Jsz: js nil && !LeaderOnly → Disabled=true；零值 stats/config marshal | JS off 分支固定 JSON 17字段，omitempty匹配 | Rust 8合法路径完整对象；差分10合法；互操作完整对象 |
| leader-only JS off | errSkipZreq wrap →400 filtered response: not leader | JS off leader_only check→Err400同文案 | Rust leader-only=1/true；差分/互操作 |
| config 结构体/omitempty | Config整体非omitempty但零值子字段omitempty；Limits等指针/omitempty省略 | JSON config仅 max_memory/max_storage；无limits/account_details/meta | 完整对象断言 |
| JetStream on | 见 S39 | `config.jetstream=true` 进入 S39 pristine/store_dir 分支，非原始返回501 | Rust `jsz_enabled_pristine_projection_option_rules_and_unsupported_states`；S39 28事件/28检查 |
| 回归 | S12/S37/S38/S39/S40 | `/jsz`独立分支；`/subsz`等不变 | Rust113通过；clean-test77步（含Kiri 9检查） |

**差分结果**：`monitoring_jsz.py` 25 个归一化事件一致（JS off 10 合法 +15 错误）。

**HTTP interop**：`monitoring_jsz.py` 参考/候选各25检查通过（JS off）。
