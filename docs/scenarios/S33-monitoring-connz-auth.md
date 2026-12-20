# S33 `/connz?auth=1`：连接授权用户投影

**范围**：在 S12 `/connz` 默认连接列表、`subs/offset/limit/cid` 查询基础上新增 `auth` 查询：
- `GET /connz?auth=1` 或 `?auth=true`（Go ParseBool 真值）：
  - 响应中每个已认证连接增加 `"authorized_user": "<username>"`；
  - 示例配置：
    ```
    authorization { users: [
      { user: "guest", password: "guestpw" }
      { user: "alice", password: "alicepw" }
      { user: "bob", password: "bobpw" }
    ] }
    no_auth_user: "guest"
    ```
  - 三客户端：
    - `name="noauth-guest"` 无凭据 → no_auth_user 回退 → `authorized_user:"guest"`；
    - `name="alice-client"`，user alice/pass alicepw → `"alice"`；
    - `name="bob-client"`，user bob/pass bobpw → `"bob"`；
- `GET /connz`（无 auth）或 `?auth=0`/`?auth=false`：
  - 连接对象**不包含** `authorized_user` 字段（不是 null 或空串）；
  - `total`/`num_connections` 等既有字段保持不变；
- 非法布尔：`GET /connz?auth=maybe` → HTTP **400**、`text/plain; charset=utf-8`，
  body 精确为
  `Error decoding boolean for 'auth': strconv.ParseBool: parsing "maybe": invalid syntax`（无换行）；
- 用户名来源（候选实现）：
  - CONNECT 认证成功后，`authorized_user_name` 返回：空凭据命中 `no_auth_user` 配置用户 →
    该配置用户名；users 列表匹配 username/password → 匹配到的配置用户名；
    simple `authorization.user/password` 匹配 → 该配置用户名；token-only/未认证连接 → 无用户名；
  - 候选在 `ClientShared` 保存 `authorized_user: Option<String>`，`connz_json` 在 `auth` 真值时输出；
- 验证：
  - 差分 5 个归一化事件：`/connz?auth=1`、`?auth=true`、`/connz`、`?auth=0`、`?auth=maybe`；
    对 200 按连接 `name` 提取 `authorized_user`（缺失→`<absent>`），忽略 cid/时间等动态字段；
  - nats-py 互操作连接上述 3 个客户端后 HTTP 断言：auth=1/true 的映射
    `{noauth-guest:guest, alice-client:alice, bob-client:bob}`；无 auth/auth=0 明确字段不存在；
    `auth=maybe` 400 text 精确文案；参考/候选均通过。

**不包含 / 声明限制**：
- 只验证 users 列表 + `no_auth_user` guest + 显式 user/password 的 `authorized_user`；
  **未验证 token-only、simple token、nkey/JWT、TLS cert/verify_and_map、auth callout** 的
  authorized_user 值；候选 token-only 返回无字段（未必与参考一致，未列入对齐范围）；
- 不实现 `/connz?auth` 的其它取值/重复参数语义；不覆盖 `?subs=detail`（既有不支持）、sort 顺序、
  `name`/ip 过滤等；不改变既有 connz offset/limit/cid；
- 200 差分只比较连接 `name` → authorized_user 投影、total/num_connections；不比较 cid、port、
  start/last_activity/uptime/idle、字节/消息计数、subscriptions_list 等（既有 S12 范围）；
- 仍保留 v0.25 的明确未实现项：`/accountz?acc=$G/$SYS` 详情候选 501、参考 200；
- 仍缺 `/subsz`、`/jsz`、非空 `/routez` 等监控细节、HTTP auth/HTTPS、file/Raft/集群、MQTT、
  WebSocket、nkey/JWT/operator、多账户、完整配置/热重载等。

## 1. 业务流程图

```mermaid
flowchart LR
    A["配置 users(guest,alice,bob)+no_auth_user=guest"] --> B["3 个已认证连接：noauth-guest(无凭据→guest)、alice-client(alice)、bob-client(bob)"]
    B --> C["GET /connz?auth=1 / auth=true → 每个连接带 authorized_user: guest/alice/bob"]
    B --> D["GET /connz 或 ?auth=0 → 不输出 authorized_user 字段"]
    C --> E["GET /connz?auth=maybe → 400 text/plain Go decode boolean 原文"]
    D --> F["既有 total/num_connections/cid/name 等保持"]
```

## 2. 逻辑流程图

```mermaid
flowchart TD
    R(["connz_json(query)"]) --> AUTH["decode_query_bool(query,'auth')?"]
    AUTH -- "非法" --> E["Err('Error decoding boolean for auth...') → monitor 返回 400 text/plain"]
    AUTH -- "未提供/false" --> BASE["按既有 offset/limit/cid/subs 选择连接并构造 info"]
    AUTH -- "true" --> BASE
    BASE --> OPT{"auth==true 且 client.authorized_user 为 Some?"}
    OPT -- "是" --> ADD["info['authorized_user'] = username"]
    OPT -- "否" --> NOADD["不添加 authorized_user"]
    ADD --> OUT["list JSON {total,num_connections,offset,limit,connections[]}"]
    NOADD --> OUT
    CONN(["CONNECT 认证成功"]) --> NAME["config.authorized_user_name(username,password,token)
     空凭据→no_auth_user 配置名；users 匹配→配置名；simple user 匹配→配置名；token/未认证→None"]
    NAME --> SAVE["client.set_authorized_user(name)"]
```

## 3. 数据流程图

```mermaid
flowchart LR
    CONNECT["CONNECT 凭据 username/password/token"] --> AUTHN["ServerConfig.authenticate → permissions"]
    CONNECT --> NAME["authorized_user_name → Option<String>"]
    AUTHN --> CLIENT["ClientShared：permissions + authorized_user: Mutex<Option<String>>"]
    NAME --> CLIENT
    Q["raw_query: auth"] --> BOOL["decode_query_bool('auth')"]
    CLIENT --> CONNZ["connz_json 遍历连接：meta/name/lang/version/计数"]
    BOOL -->|"true"| FIELD["if Some(user) → info.authorized_user = user"]
    BOOL -->|"false/缺省"| NOFIELD["不输出 authorized_user"]
    FIELD --> RESP["HTTP 200 application/json connections[]"]
    NOFIELD --> RESP
    BOOL -->|"非法"| ERR["400 text/plain; charset=utf-8 原文"]
```

口径/差异：

- `authorized_user` 是“认证后用户名”，不是 CONNECT 原样回显：
  - 无凭据 guest 连接原 CONNECT 没有 user 字段，但回退后输出 `"guest"`；
  - alice/bob 显式 credentials 输出各自配置用户名（大小写/内容按配置用户）；
- auth=false 或未给 auth 时字段完全不出现（`Option` 省略），不是 `null`；
- 200 响应连接对象保持既有字段，auth 只是可选增量；`auth` 布尔解析使用与上游一致的
  Go ParseBool 拼写，错误文案属于 `connz_json` 的 Err → 400 text/plain；
- 差分按 client `name` 建立映射后比较 authorized_user 存在/值与缺失，避免 cid 编号候选从 1、
  参考从系统账户占位后不同的影响；同时比较 total/num_connections=3；
- token/nkey/JWT/TLS 用户未验证/未纳入对齐声明（候选 token-only 无 authorized_user）。

## 4. nats-server 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py 客户端
    participant S as nats-server auth/connz
    Note over S: users guest/alice/bob；no_auth_user=guest
    C->>S: CONNECT name=noauth-guest（无凭据），读 INFO/auth
    S->>S: 空凭据回退 guest 用户/权限；记录 authenticated user
    S-->>C: +OK
    C->>S: CONNECT alice-client user=alice pass=alicepw
    S-->>C: +OK（authorized alice）
    C->>S: CONNECT bob-client user=bob pass=bobpw
    S-->>C: +OK（authorized bob）
    C->>S: GET /connz?auth=1
    S-->>C: 200 JSON connections[noauth-guest→guest, alice-client→alice, bob-client→bob]
    C->>S: GET /connz 或 ?auth=0
    S-->>C: 200 同连接列表（无 authorized_user 字段）
    C->>S: GET /connz?auth=maybe
    S-->>C: 400 text/plain Error decoding boolean for 'auth'...
```

上游依据：`server/monitor.go` `HandleConnz`/`ConnzOptions`（Auth bool 查询、ConnectInfo
`AuthorizedUser` omitempty）；`server/auth.go` `isClientAuthorized` 空凭据 no_auth_user 回填与
users 匹配；`server/client.go` registerUser 设置 c.opts.Username/authorized user。

## 5. nats-rs 时序图

```mermaid
sequenceDiagram
    autonumber
    participant C as nats-py/HTTP 客户端
    participant CFG as config.rs authorize
    participant S as server.rs session
    participant CL as ClientShared
    participant H as connz_json
    C->>S: CONNECT noauth-guest 无凭据 / alice creds / bob creds
    S->>CFG: authenticate(...) → Some(permissions)
    S->>CFG: authorized_user_name(...) → guest/alice/bob
    S->>CL: set_permissions；set_authorized_user(Some(name))
    S-->>C: +OK
    C->>H: GET /connz?auth=1
    H->>H: decode_query_bool('auth')=true
    H->>CL: clone authorized_user → Some("guest"/"alice"/"bob")
    H-->>C: 200 application/json connections[].authorized_user
    C->>H: GET /connz 或 ?auth=0
    H-->>C: 200 JSON（不写 authorized_user）
    C->>H: GET /connz?auth=maybe
    H-->>C: 400 text/plain Go ParseBool 文案
```

## 6. 追踪与验证

| 规则 | nats-server | nats-rs | 测试 |
|---|---|---|---|
| auth=1/true 输出 authorized_user（users + no_auth_user guest） | monitor ConnzOptions.Auth / ConnectInfo.AuthorizedUser；auth.go 回填 guest、匹配 user | connz_json `decode_query_bool("auth")`；若 true 且 `client.authorized_user()` Some → `info["authorized_user"]`；`authorized_user_name` 处理空凭据/guest、users、simple username | `tests/monitoring.rs` 6 个测试；`monitoring_connz_auth.py` 5 事件；`nats_py_monitoring_connz_auth.py` |
| 默认/`auth=0/false` 不出现 authorized_user | Go omitempty（未设置） | `if authorized_user` 为 false 不写字段 | Rust 断言无键；差分 `/connz`、`/connz?auth=0`；互操作字段不存在断言 |
| `auth=maybe` →400 text/plain 精确 Go 文案 | decodeBool 错误响应 | `decode_query_bool` Err 文案；connz Err→monitor write_http_response 400 text | Rust/差分/互操作 error 断言 |
| 认证后用户名保存来源正确（空凭据回退/显式 users） | registerUser / noAuthUser 回填 | CONNECT 成功路径 `set_authorized_user(shared.config.authorized_user_name(...))`；ClientShared Mutex | Rust 3 客户端；差分/互操作 guest/alice/bob 映射 |
| 既有 connz 与其它监控/认证不回归 | S12/S30 | connz 原字段/offset/limit/cid/subs 逻辑不变；auth 仅增量；authorization/no_auth_user 测试保持 | 既有 Rust monitoring/auth 测试 + clean-test 既有差分 |

**差分结果**：`tests/differential/monitoring_connz_auth.py` 共 **5 个归一化事件**：
`/connz?auth=1`、`/connz?auth=true`（authorized 映射 guest/alice/bob）、`/connz`、`/connz?auth=0`
（authorized 全 `<absent>`）、`/connz?auth=maybe`（400 text/plain 精确文案）；参考/候选一致。

**互操作**：`nats_py_monitoring_connz_auth.py` 在参考与候选均通过 5 个检查：
3 个 nats-py 连接（无凭据 guest、alice、bob）后 auth=1/true 映射正确、无 auth/auth=0 字段不存在、
非法 auth 400 原文。
*** End Patch
