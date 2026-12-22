# S38 `/jsz`锛欽etStream 鍏抽棴鎶曞奖涓庢煡璇㈡牎楠屽瓙闆?
**鑼冨洿**锛歯ats-server v2.15.4 `GET /jsz` 鍦?**JetStream 鍏抽棴**涓嬬殑 disabled `JSInfo` 鎶曞奖銆佸弬鏁拌В鐮侀『搴忎笌閿欒璺緞銆侸etStream 寮€鍚殑鍘熷绌鸿处鎴锋姇褰辩敱 [S39](S39-monitoring-jsz-enabled-pristine.md) 琛ュ厖锛涙湰椤电殑 S38 鍥捐〃/鏂█鍙弿杩?README 鎵€杩?JS-off 鍒嗘敮锛坴0.33.0 寮曞叆锛夈€備笂娓革細`server/monitor.go` `HandleJsz`/`Jsz`/`JSInfo`/`JetStreamStats`/`JetStreamAPIStats`/`JetStreamConfig`锛沗jetstream.go` 闆跺€肩粺璁★紱`errors.go` `errSkipZreq`銆?
## 宸插榻愯涓猴紙JetStream 鍏抽棴锛?
- `/jsz` 姣忎釜璇锋眰鍏?`http_req_stats["/jsz"]++`锛堝寘鎷殢鍚?400/501锛夈€?- 鍙傛暟鎸?`HandleJsz` **鍥哄畾椤哄簭**瑙ｇ爜锛歚accounts`銆乣streams`銆乣consumers`銆乣direct-consumers`銆乣config`锛坆ool锛夆啋 `offset`銆乣limit`锛坕nt锛夆啋 `leader-only`锛坆ool锛夆啋 `raft`銆乣stream-leader-only`锛坆ool锛夈€傚涓潪娉曞弬鏁板彧杩斿洖椤哄簭鏈€闈犲墠鐨勯敊璇€?- 绌哄€?缂虹渷锛歜ool=false銆乮nt=0锛沚ool 鍙?Go `ParseBool` 闆嗗悎绾︽潫锛屽叾瀹?400 `Error decoding boolean for '<key>': strconv.ParseBool: parsing "<value>": invalid syntax`锛沬nt 闈炴硶 400 `Error decoding int for '<key>': strconv.Atoi: parsing "<value>": invalid syntax`锛屾孩鍑哄師鍥?`value out of range`銆?- JS off 涓?`leader-only=1/true`锛歚Jsz` 鐨?`errSkipZreq` 鍒嗘敮 鈫?**400** `text/plain; charset=utf-8` `filtered response: not leader`銆俙leader-only=0/false/绌篳 涓嶈Е鍙戙€?- JS off 鐨勫悎娉曡姹傝繑鍥炲畬鏁?disabled JSON锛坄server_id`/`now` 鍔ㄦ€侊級锛?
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

- 宓屽叆 `JetStreamStats` 鐨?memory/storage/reserved_memory/reserved_storage/accounts/ha_assets/api 闈?omitempty 鍏ㄨ緭鍑洪浂鍊硷紱`api` 涓夊瓧娈?`total/errors/level` 0锛沗Disabled:true` 杈撳嚭锛沗Config` 缁撴瀯浣撴暣浣撹緭鍑猴紝闆跺€?`store_dir/sync_interval/strict` 鐪佺暐锛屼繚鐣?`max_memory/max_storage:0`锛沗limits/meta_cluster/account_details/streamers_leader/consumers_leader` 绛夌渷鐣ワ紱鍚堟硶鏌ヨ flags銆乷ffset/limit銆乤cc 鍧囦笉鏀瑰彉 disabled 鎶曞奖銆?
## 楠岃瘉

- 搴撳崟鍏?32锛沵onitoring **17**锛堝叾涓?`jsz_disabled_projection_query_validation_and_error_order` 涓撴祴 S38锛? 鍚堟硶璺緞瀹屾暣瀵硅薄銆?5 涓?400銆佽姹傝鏁?3锛夛紱鎬?Rust **113 閫氳繃**锛?- 宸垎 `tests/differential/monitoring_jsz.py`锛?*25 涓綊涓€鍖栦簨浠朵竴鑷?*锛?0 鍚堟硶 disabled 鎶曞奖 +15 閿欒锛?0绫?bool/int/overflow銆?涓『搴忋€乴eader-only 1/true銆丣S off filtered 鏂囨锛夛紱
- HTTP interop `tests/interop/monitoring_jsz.py`锛氬弬鑰?鍊欓€夊悇 **25 妫€鏌?*锛屽畬鏁?disabled JSON 绮剧‘姣旇緝涓?00鍘熸枃锛?- clean-test 褰撳墠鍏?**77 姝?*锛圫38 寮曞叆鏃?3姝ワ紱S39 澧?1鈥?3鏃ュ織锛汼40 澧?4鈥?6鏃ュ織锛泇0.36 Kiri浠嶇68姝?97鏃ュ織锛泇0.37澧濻41绗?9/70姝?鏃ュ織98鈥?00骞舵洿鏂癒iri涓?妫€鏌ワ紱v0.38澧濻42绗?1/72姝?鏃ュ織101鈥?03锛泇0.39澧濻43绗?3/74姝?鏃ュ織104鈥?06锛泇0.40澧濻44绗?5/76姝?鏃ュ織107鈥?09锛泇0.41澧濺ust澶栭儴鍙傝€冨樊鍒嗙77姝?鏃ュ織110锛泇0.42璇ユ澧炲姞S43 Rust鍙傝€冨樊鍒?2浜嬩欢锛堜笌S44鍏?2锛夛紱v0.43鏂板瀹樻柟async-nats瀹㈡埛绔疭43/S44鍙傝€冨樊鍒嗭紱v0.44鏂板瀹樻柟瀹㈡埛绔疭42鍔ㄦ€?6浜嬩欢锛泇0.45鏂板瀹樻柟瀹㈡埛绔疭40鍔ㄦ€?浜嬩欢锛泇0.46鏂板瀹樻柟瀹㈡埛绔疭41鍔ㄦ€?8浜嬩欢锛泇0.47鏂板S45 ack_wait鍒版湡鍚庝笅涓€娆ull閲嶆姇8浜嬩欢锛泇0.48鏂板S46澶歱ending鍒版湡閲嶆姇6浜嬩欢锛泇0.49鏂板S47鍚屼竴娑堟伅杩炵画涓ゆ瓒呮椂閲嶆姇7浜嬩欢锛泇0.50鏂板S48 delayed NAK鍒版湡鍚庝笅涓€娆ull閲嶆姇8浜嬩欢骞朵慨澶峝elay瑙ｆ瀽锛泇0.51鏂板S49 max_deliver涓婇檺2鑰楀敖璺宠浆鏂版秷鎭?浜嬩欢骞跺疄鐜颁笂闄愶紱v0.52鏂板S50 max_deliver=1棣栦氦鍗宠€楀敖5浜嬩欢锛堝叡13娴嬭瘯锛?27 events锛夛級锛涘綋鍓嶈瘉鎹洰褰?`artifacts/verification/v0.52.0/`锛涚増鏈鏌?**44 鍦烘櫙/220 鍥?*銆?
## 涓嶅寘鍚?/ 鏄庣‘鏈榻?
- 鏈〉 S38 鍙０鏄?JetStream 鍏抽棴鍒嗘敮锛汮etStream 寮€鍚椂锛?*鍘熷绌鸿处鎴?+ 鏄惧紡 `--store_dir`** 鐢?S39 瀵归綈锛?00 JS on 鎶曞奖銆乤ccount_details 瑙勫垯锛夛紱鏈?stream/API 娲诲姩鎴栨湭鏄惧紡 store_dir 鏃朵粛 501锛堝弬鑰?00鍔ㄦ€佽鎯咃級锛屾満鍣ㄧ浉鍏?`max_memory/max_storage` 鍦?S39 姣旇緝涓鑼冨寲銆?- S38 鑷韩涓嶅 JS on 鐨?limits/config/store_dir/API level/璐︽埛璇︽儏鍋氭柇瑷€锛沗$SYS` 鍔ㄦ€併€乣/subsz` 娲诲姩鍚庡姩鎬併€侀潪绌?topology銆丠TTP auth/HTTPS銆乫ile/Raft/闆嗙兢銆丮QTT/WebSocket銆乶key/JWT/operator銆佸璐︽埛銆佸畬鏁撮厤缃?鐑噸杞界瓑浠嶇己锛堣楠岃瘉鏂囨。锛夈€?
## 1. 涓氬姟娴佺▼鍥?
```mermaid
flowchart LR
    A["GET /jsz?..."] --> B["璇锋眰璁℃暟 + 鎸夊浐瀹氶『搴忚В鐮?]
    B -- "闈炴硶/婧㈠嚭" --> E400["400 text/plain Go 绮剧‘鏂囨"]
    B -- "鍚堟硶锛孞etStream 鍏抽棴" --> L{"leader-only=true?"}
    L -- "鏄? --> F400["400 filtered response: not leader"]
    L -- "鍚? --> OK["200 application/json锛歞isabled:true 闆跺€?JSInfo"]
    B -- "鍚堟硶锛孞etStream 寮€鍚? --> JON["杞?S39 鍘熷绌鸿处鎴锋姇褰憋紱闈炲師濮?缂?store_dir 鈫?01"]
```

## 2. 閫昏緫娴佺▼鍥?
```mermaid
flowchart TD
    S(["GET /jsz"]) --> CNT["count_http_request('/jsz')"]
    CNT --> D["accounts 鈫?streams 鈫?consumers 鈫?direct-consumers 鈫?config 鈫?offset 鈫?limit 鈫?leader-only 鈫?raft 鈫?stream-leader-only"]
    D -- "浠讳竴 Err" --> E400["400 棣栦釜閿欒锛涘悗缁笉瑙ｆ瀽"]
    D -- "鍏ㄩ儴 Ok" --> JS{"config.jetstream?"}
    JS -- "true" --> S39["jsz_json S39锛歱ristine/store_dir鈫?00 绌烘姇褰憋紱鍚﹀垯501"]
    JS -- "false" --> LO{"leader-only true?"}
    LO -- "鏄? --> F400["400 filtered response: not leader"]
    LO -- "鍚? --> BUILD["闆跺€?JSInfo + Disabled:true 鍥哄畾瀵硅薄"]
    BUILD --> JSON["pretty JSON 200"]
```

## 3. 鏁版嵁娴佺▼鍥?
```mermaid
flowchart LR
    Q["HTTP query"] --> D["decode_query_bool脳8 / decode_query_i64脳2锛涚┖=false/0锛汫o 鏂囨"]
    D -- "Err" --> T["400 text/plain"]
    D -- "Ok锛堝€间粎褰卞搷 JS on/S39锛? --> DIS{"!jetstream && leader_only"}
    DIS -- "true" --> F["400 filtered response: not leader"]
    DIS -- "false锛圝S off锛? --> OBJ["JSInfo{server_id,now,memory0,storage0,reserved0,accounts0,ha_assets0,api{0,0,0},disabled:true,config{max_memory0,max_storage0},streams0,consumers0,messages0,bytes0,total0}"]
    OBJ --> RESP["200 application/json"]
    D --> S39["JS on 鈫?S39"]
```

## 4. nats-server 鏃跺簭鍥?
```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 鐩戞帶鑴氭湰
    participant H as HandleJsz
    participant Q as decodeBool/decodeInt
    participant J as Jsz
    U->>H: GET /jsz?accounts=1&leader-only=0锛圝S off锛?    H->>H: httpReqStats["/jsz"]++
    loop 鍥哄畾椤哄簭10鍙傛暟
        H->>Q: decode...
        Q-->>H: 鍚堟硶
    end
    H->>J: Jsz(opts)
    J->>J: getJetStream()==nil && !LeaderOnly 鈫?jsi.Disabled=true
    J-->>H: 闆跺€?JSInfo + Disabled
    H-->>U: 200 application/json disabled鎶曞奖
    U->>H: GET /jsz?leader-only=1
    H->>J: Jsz(LeaderOnly=true)
    J-->>H: errSkipZreq wrapped "not leader"
    H-->>U: 400 text/plain filtered response: not leader
    U->>H: GET /jsz?accounts=maybe&offset=maybe
    H->>Q: decodeBool(accounts)澶辫触
    H-->>U: 400 Error decoding boolean for 'accounts'...
    U->>H: GET /jsz?raft=maybe&stream-leader-only=maybe
    H-->>U: 400 Error decoding boolean for 'raft'...
    U->>H: GET /jsz锛圝S on锛岀敱S39瑕嗙洊锛?    H-->>U: 200 JS on JSInfo锛堝師濮嬬┖璐︽埛/S39锛涘姩鎬佺姸鎬佹湰鍊欓€?01锛?```

## 5. nats-rs 鏃跺簭鍥?
```mermaid
sequenceDiagram
    autonumber
    participant U as HTTP 鐩戞帶鑴氭湰
    participant M as monitor_connection /jsz
    participant S as jsz_json
    participant D as decode_query_bool / decode_query_i64
    U->>M: GET /jsz?...
    M->>M: count_http_request("/jsz")
    M->>S: jsz_json(shared,&query)
    S->>D: 鍥哄畾椤哄簭瑙ｇ爜10鍙傛暟锛堜换浣?Err 鈫?00锛?    alt !shared.config.jetstream
        alt leader_only
            S-->>M: Err(400,"filtered response: not leader")
        else
            S->>S: serde_json::json! disabled:true 闆跺€?JSInfo
            S-->>M: Ok(Value)
        end
    else shared.config.jetstream
        S->>S: S39 pristine/store_dir 闂ㄧ 鈫?200 JSInfo 鎴?501
        S-->>M: Ok(Value) / Err(501,message)
    end
    M-->>U: 200 application/json 鎴?400/501 text/plain
    U->>M: GET /varz
    M-->>U: http_req_stats["/jsz"] 鍖呭惈鎵€鏈夊凡澶勭悊璇锋眰璁℃暟
```

## 6. 杩借釜涓庨獙璇?
| 瑙勫垯 | nats-server v2.15.4 | nats-rs | 娴嬭瘯 / 璇佹嵁 |
|---|---|---|---|
| 鍏堣鏁?| HandleJsz 寮€澶?`httpReqStats[JszPath]++` | `/jsz` 鍒嗘敮鍏?`count_http_request("/jsz")` | Rust `varz["http_req_stats"]["/jsz"]==23`锛汼38 |
| 瑙ｇ爜椤哄簭/绌哄€?閿欒/婧㈠嚭 | decodeBool脳8/decodeInt脳2锛汫o 绮剧‘鏂囨湰 | `jsz_json` 椤哄簭璋冪敤鍏辩敤 helper锛涚┖=false/0锛涙孩鍑?value out of range锛沗Error decoding boolean/int for` | Rust 15 閿欒锛涘樊鍒?25 浜嬩欢锛沬nterop25妫€鏌?|
| JS off disabled 鎶曞奖 | Jsz: js nil && !LeaderOnly 鈫?Disabled=true锛涢浂鍊?stats/config marshal | JS off 鍒嗘敮鍥哄畾 JSON 17瀛楁锛宱mitempty鍖归厤 | Rust 8鍚堟硶璺緞瀹屾暣瀵硅薄锛涘樊鍒?0鍚堟硶锛涗簰鎿嶄綔瀹屾暣瀵硅薄 |
| leader-only JS off | errSkipZreq wrap 鈫?00 filtered response: not leader | JS off leader_only check鈫扙rr400鍚屾枃妗?| Rust leader-only=1/true锛涘樊鍒?浜掓搷浣?|
| config 缁撴瀯浣?omitempty | Config鏁翠綋闈瀘mitempty浣嗛浂鍊煎瓙瀛楁omitempty锛汱imits绛夋寚閽?omitempty鐪佺暐 | JSON config浠?max_memory/max_storage锛涙棤limits/account_details/meta | 瀹屾暣瀵硅薄鏂█ |
| JetStream on | 瑙?S39 | `config.jetstream=true` 杩涘叆 S39 pristine/store_dir 鍒嗘敮锛岄潪鍘熷杩斿洖501 | Rust `jsz_enabled_pristine_projection_option_rules_and_unsupported_states`锛汼39 28浜嬩欢/28妫€鏌?|
| 鍥炲綊 | S12/S37/S38/S39/S40 | `/jsz`鐙珛鍒嗘敮锛沗/subsz`绛変笉鍙?| Rust114閫氳繃锛沜lean-test77姝ワ紙鍚獽iri 9妫€鏌ワ級 |

**宸垎缁撴灉**锛歚monitoring_jsz.py` 25 涓綊涓€鍖栦簨浠朵竴鑷达紙JS off 10 鍚堟硶 +15 閿欒锛夈€?
**HTTP interop**锛歚monitoring_jsz.py` 鍙傝€?鍊欓€夊悇25妫€鏌ラ€氳繃锛圝S off锛夈€?