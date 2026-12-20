# 架构与并发模型（v0.2.0）

## 模块

| 模块 | 职责 |
|---|---|
| `src/main.rs` | 解析 `-a/-p/-n/--max_payload/--max_control_line/--max_connect_line/-c/--user/--pass/--auth`；配置文件作为基础，再应用 CLI 覆盖；等待 Ctrl-C/SIGTERM。 |
| `src/config.rs` | `ServerConfig` 默认值与上游归一化；顶层标量配置子集解析；简单 user/pass/token 比较。 |
| `src/protocol.rs` | 控制行到 `Command` 的纯函数解析；`parse_size` 与上游同样只接受 1..9 位十进制数字。 |
| `src/subject.rs` | 订阅主题、字面发布主题校验（含 `*`、`>` 的整 token 规则）。 |
| `src/sublist.rs` | 主题 token trie：`next`、`pwc`（`*`）、`fwc`（`>`）、`psubs`、按队列名分组的 `qsubs`。 |
| `src/server.rs` | 监听、连接任务、认证门禁与超时、keepalive 任务、连接/订阅上限、共享状态、发布路由、投递、自动退订、输出帧编码。 |

## 运行时结构

```text
Tokio listener task (accept_loop)
  └─ one client_task per TCP connection
       ├─ BufReader<OwnedReadHalf>: read_control_line / read_payload
       ├─ Arc<ClientShared>: options atomics, credentials, ping_out, last_in, outbound tx
       ├─ auth_deadline option: only until the first successful CONNECT
       ├─ session_close watch: stale-connection signal from keepalive
       ├─ keepalive_task: first/periodic timer, PING, Stale Connection
       └─ write_loop task: OwnedWriteHalf + unbounded rx

Arc<ServerShared>
  ├─ immutable config and INFO template
  └─ Mutex<State>
       ├─ clients: client id -> { shared, sid -> subscription id }
       ├─ subs: subscription id -> Subscription { client, subject, queue, max, delivered }
       ├─ sublist: token trie -> subscription ids
       └─ next_cid / next_sub_id
```

## 锁与顺序

- 一个 `std::sync::Mutex<State>` 串行化所有会修改共享路由状态的操作：SUB、UNSUB、PUB 的投递选择、
  自动退订、连接清理、第二次 CONNECT 清空订阅。
- 锁内不执行 `.await`。网络读取、写 socket、关闭连接都在锁外。
- 每个连接有一个无界 `tokio::sync::mpsc` 发送队列。所有需要发给该连接的帧都在同一个状态锁内入队，
  因此单个连接看到的状态变更顺序与锁顺序一致。
- `ClientShared` 中只读选项（verbose、pedantic、echo、headers、no_responders、protocol）用原子变量保存，
  供其他连接的投递任务读取；`ping_out`、`rtt_known` 也由 keepalive 与读循环共享。
- 每次成功 CONNECT 启动（或重启）一个 `keepalive_task`。它只发送 PING/Stale 错误并通过
  `session_close` watch 唤醒读循环；读循环负责统一清理状态。`PONG` 由读循环清零 `ping_out`。
  `read_payload` 也同时等待该 watch，因此半截载荷的客户端同样能被 stale 超时打断。
- 认证截止时间只保存在 `client_task` 的 `auth_deadline`；到期在 select 中发送
  `Authentication Timeout`。CONNECT 开始解析时清除它；成功认证后启动 keepalive。
- 连接上限在登记 `State.clients` 之前检查；被拒绝连接不进入共享状态，但在发送 INFO 后收到错误并关闭。
- 写任务按 FIFO 从队列取出字节并 `write_all`。连接读循环退出后，先移除共享状态中的客户端和订阅，
  再丢弃最后一个 sender；写任务会排空已入队的 `+OK`、`-ERR`、`PONG` 和消息帧后退出。
- 给不读数据的对端一个 2 秒写完成等待上限，超时后中止写任务，避免关闭流程被慢客户端永久阻塞。

## 与上游的核心结构对应

| nats-server | nats-rs |
|---|---|
| `Server.clients map[uint64]*client` | `State.clients: HashMap<u64, ClientRecord>` |
| `client.subs map[string]*subscription` | `ClientRecord.sids: HashMap<String, u64>` |
| `Account.sl *Sublist`（本版本只有全局账户有效） | `State.sublist: Sublist` |
| `subscription.{client, subject, queue, sid, max, nm}` | `Subscription.{client_id, subject, queue, sid, max, delivered}` |
| `client.opts` + `c.headers/c.echo` | `ClientOptions` + `ClientShared` 原子字段 |
| `client.out` 写循环和协议队列 | `mpsc::unbounded_channel<Bytes>` + `write_loop` |
| `SublistResult{psubs,qsubs}` | `MatchResult{psubs,qsubs}` |
| `parser.go` 分状态机 | `BufReader` 按行读取 + `protocol::parse_command` 纯函数 |
| `Server.configureAuthorization` / `auth.go` | `ServerConfig::{auth_required,credentials_match}` + `ClientShared.credentials` |
| `client.opts` 中的 user/pass/auth_token | `ClientOptions.{username,password,token}`，第二次 CONNECT 保留缺省旧值 |
| `client.ping.{out,tmr}` / `processPingTimer` | `ClientShared.ping_out` + `keepalive_task` |
| `opts.MaxConn` / `opts.MaxSubs` | `ServerConfig.{max_connections,max_subscriptions}`，由 `State.clients`/`ClientRecord.sids` 执行 |

## v0.2.0 的事务边界

- **原子快照**：SUB/UNSUB 改 trie 和 SID 索引在同一把锁内完成；发布匹配和选中投递也在同一把锁内完成。
- **非持久化**：没有磁盘、JetStream、配置重载或监控状态；进程退出后一切订阅状态消失。
- **单账户**：所有客户端等价于上游的全局账户 `$G`；`connect_info` 中的 `remote_account` 固定为 `"$G"`。
- **本地投递**：没有 route/leaf/gateway 连接，因此队列组选择只在本地客户端中进行。
- **简单认证**：支持单用户名/密码或 token（token 优先），以及常量时间比较；没有 nkey/JWT、
  多用户、权限、bcrypt、TLS 证书映射或认证 callout。
- **心跳计时**：成功 CONNECT 后启动 keepalive；首次上限 2s 且 0..20% 随机，之后按 `ping_interval`。
  活动（PING/SUB/UNSUB/PUB/HPUB）更新 `last_in` 并推迟 PING；PONG 清零 outstanding。
- **资源门禁**：`max_connections`（默认 65536；配置 0 → -1 全拒绝）在登记前检查；
  `max_subscriptions`（配置 0 → 无限制）在 SUB 的重复 SID 检查前检查，退订/自动退订/断连释放名额。
- **配置子集**：仅 `config.rs` 中列出的顶层标量键；遇到块、数组、未知键明确失败，不静默忽略。
