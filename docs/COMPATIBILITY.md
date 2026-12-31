# Rudis 单机命令子集兼容验收矩阵

## 产品边界与适用版本

Rudis 聚焦 **单机、明确的 RESP2 命令子集、AOF 可恢复、管理端可观测**。本文列出本开发线的客户端契约，不代表完整 Redis 实现。部署接入必须核对实际二进制的提交和构建清单，不能仅凭包版本号推断能力；历史线上 `2.0.0` 不会因文档更新自动获得新命令。

本矩阵继承构建来源里程碑（PR #2），在其基础上补齐 TTL/键扫描命令与验收门禁。构建来源见 [来源契约](contracts/build-provenance.md)，Go/Stream 接入见 [事件总线契约](contracts/distillflow-event-bus.md)。主机默认 64 分片，锁仅覆盖同步存储区段，不跨 `.await` 持有分片 `RwLock`。

## RESP2、数据与错误约定

客户端发送 RESP2 Array，命令名和参数使用非 null Bulk String；命令名及已声明的选项不区分 ASCII 大小写。**不支持 inline 命令行协议**。Key、value、Hash field、List element、Set member、Stream field/value 均按字节处理，可为空并包含 `\r\n`、`\0`；数据不要求 UTF-8。

| 符号 | RESP2 线格式/含义 |
| --- | --- |
| Simple String | `+OK\r\n`、`+PONG\r\n` 或 `+<type>\r\n` |
| Bulk String | `$<bytes>\r\n<payload>\r\n`，长度为字节数 |
| Null Bulk | `$-1\r\n`，与长度为 0 的 Bulk String 不同 |
| Integer | `:<signed-i64>\r\n` |
| Array | `*<count>\r\n...`，空数组 `*0\r\n` |
| Null Array | `*-1\r\n`，用于无结果的 `XREAD` 等特定场景 |
| Error | `-<code> <message>\r\n`；命令错误只影响该条响应 |

| 错误类别 | 契约 |
| --- | --- |
| 类型不匹配 | `WRONGTYPE Operation against a key holding the wrong kind of value`，完整文本固定；不存在/已过期的键不应因旧类型返回该错误 |
| 参数数量 | `ERR wrong number of arguments for '<command>' command` |
| 不支持的选项/冲突语法 | `ERR syntax error`；明确不支持的命令返回 `ERR unknown command ...` |
| 非法整数/范围 | `ERR value is not an integer or out of range`；递增溢出为 `ERR increment or decrement would overflow`，失败不修改原值 |
| 非法 SET 过期值 | 已解析但非正/无法表示的过期值为 `ERR invalid expire time in 'set' command`；非整数字面值按整数错误处理 |
| 扫描游标非法 | `ERR invalid cursor`；COUNT 等选项错误按语法/整数错误处理 |
| AOF 写入失败 | `MISCONF AOF write failed: ...`，不得把失败伪装为成功响应 |

上述错误文本为 Error 的内容，在线上传输时另带前导 `-` 和末尾 CRLF。错误消息中的 CR/LF 会清洗为空格，避免由未知命令名等字节输入注入额外 RESP 响应。客户端应依赖错误类别和已声明的固定文本，不依赖未知命令回显细节。

业务错误、未知命令、参数错误和 WRONGTYPE 后连接继续可用；仅帧损坏、协议限制、I/O 错误或有效 QUIT 等关闭连接。协议解析器允许的上限为行 64 KiB、单个 Bulk String 512 MiB、单数组 1,000,000 个元素、嵌套深度 128。这些不是单连接总内存或单批 Pipeline 的资源配额，也不是建议的业务负载大小。

## Connection

| 命令 | 支持的形式/选项 | 返回值与语义 |
| --- | --- | --- |
| `PING` | `PING [message]` | 无参数 Simple `PONG`；有参数原样 Bulk String，包括空/二进制 message |
| `ECHO` | `ECHO message` | 原样 Bulk String |
| `QUIT` | `QUIT` | Simple `OK`，发送响应后关闭连接；参数错误返回 Error 并保留连接 |
| `SELECT` | `SELECT 0` | Simple `OK`；仅数据库 0，其他数据库编号明确返回 ERR |
| `CLIENT` | `CLIENT SETNAME name`；`CLIENT SETINFO LIB-NAME value` / `LIB-VER value` | Simple `OK`，用于客户端握手兼容；目前只 ACK，不保存/查询这些连接元数据 |

推荐官方 `go-redis/v9` 初始化显式设置 `Protocol: 2`。`HELLO` 不支持并明确返回 ERR，不能据此使用 RESP3。未实现 AUTH、ACL 或 TLS；管理 listener 保持 loopback，不把服务直接暴露为无认证公网数据库。

## Server

| 命令 | 支持的形式/选项 | 返回值与语义 |
| --- | --- | --- |
| `INFO` | `INFO`、`INFO server` | Bulk String，静态 `# Server` 段；包括包版本、Git SHA/dirty、UTC 构建时间、profile 和 target；其他 section 返回空 Bulk String |
| `BGREWRITEAOF` | `BGREWRITEAOF`；需启用 AOF | 成功 Simple String 表示后台任务已启动；重复触发返回 ERR；关闭 AOF 时返回 ERR。此功能属于当前开发线，历史 `2.0.0` 产物不包含 |

INFO 不冒充完整 Redis 的 memory/stats/replication 等信息集。管理观测另外通过 `/api/overview`、`/api/metrics`、key browser 和 slowlog 暴露；这些 HTTP API 不等同于新增 Redis 命令。

## R5 Peer Heartbeat

Rudis provides an optional dedicated TCP heartbeat channel for multiple configured peers. `--heartbeat-listen <socket-addr>` binds the response listener, and repeated `--heartbeat-peer <node-id>@<socket-addr>` options enable outbound probes. `--heartbeat-interval-ms` defaults to 1000 milliseconds. Heartbeat frames carry the cluster ID, node ID, and incarnation and are validated before a response is accepted.

The heartbeat channel uses a separate port from the RESP2 listener and does not add work to Redis command execution. `failure_state_scope` reports `peer_membership` for configured peer monitoring and `local_runtime` for the default local liveness loop. Each peer has an independent failure detector. A Down peer causes the control plane to select an Alive peer by highest R5 log position with a deterministic node ID tie-break, then applies `RecoveryProtocol::plan_with_peer_member`. `PeerUnavailable` clears the planned RPO, while cluster and log divergence checks retain priority.

R5 data-plane handoff is enabled with `--replication-listen <socket-addr>`, `--replication-handoff-listen <socket-addr>`, and repeated `--replication-peer <node-id>@<socket-addr>` options. The position exchange and suffix handoff use a dedicated fixed-frame channel with cluster, node, incarnation, position, entry index, leader, kind, size, and checksum validation. A selected Alive candidate supplies the suffix. The local node replays validated command records through the normal command dispatcher, advances commit and applied positions, promotes its local log with a new term, and continues to serve RESP2 traffic on the existing port. The optional `--replication-log <path>` uses an atomic persisted Rudis log format. This is Rudis's internal recovery protocol. Redis REPLICAOF/PSYNC, Sentinel, and Cluster wire compatibility remain outside this document's command contract.

## String

| 命令 | 支持的形式/选项 | 返回值与语义 |
| --- | --- | --- |
| `SET` | `SET key value [EX seconds \| PX milliseconds \| PXAT unix_ms] [NX \| XX]`；选项可换序，每组至多一次 | 成功 Simple `OK`；NX/XX 条件不满足 Null Bulk。条件、值和 TTL 在同次单键操作中生效。普通 SET 覆盖原类型并清除旧 TTL；PXAT 也用于 AOF 绝对期限恢复 |
| `GET` | `GET key` | String 值 Bulk；不存在/过期 Null Bulk；其他存活类型 WRONGTYPE |
| `MGET` | `MGET key [key ...]` | 按参数顺序返回 Array<Bulk/Null Bulk>；不存在及非 String 类型的对应元素为 Null Bulk，**不是整体 WRONGTYPE** |
| `MSET` | `MSET key value [key value ...]` | Simple `OK`，覆盖各目标键并清除其旧 TTL；键值必须成对 |
| `INCR` | `INCR key` | Integer，新键从 0 加 1，保留存活键 TTL |
| `DECR` | `DECR key` | Integer，新键从 0 减 1，保留存活键 TTL |
| `INCRBY` | `INCRBY key increment` | Integer，有符号 i64 原子递增，保留存活键 TTL |

数值型 String 的递增要求 Redis 形式的有符号十进制 i64；不接受 `+1`、多余前导零或 `-0` 等非规范形式。越界/非整数值不修改原键；非 String 类型返回 WRONGTYPE。当前不支持 `SET GET/KEEPTTL/EXAT`、`GETEX`、`GETDEL`、`APPEND`、浮点运算等未列出的接口。

## Key & TTL

| 命令 | 支持的形式/选项 | 返回值与语义 |
| --- | --- | --- |
| `DEL` | `DEL key [key ...]` | Integer，实际删除键数；重复参数只对首次删除计数，缺失键 0；所有数据类型可删除 |
| `EXISTS` | `EXISTS key [key ...]` | Integer，按参数位置计数，存在的重复 key 可重复计数；过期视为不存在 |
| `TYPE` | `TYPE key` | Simple `string/hash/list/set/stream/none` |
| `EXPIRE` | `EXPIRE key seconds` | Integer 1/0；有符号秒数，存在键设期限成功 1，非正值立即删除，缺失/已过期 0 |
| `PEXPIRE` | `PEXPIRE key milliseconds` | 与 EXPIRE 相同，单位毫秒；非正值立即删除 |
| `PEXPIREAT` | `PEXPIREAT key unix_ms` | Integer 1/0，绝对 Unix 毫秒期限；过去的期限删除存活键，也用于 AOF 规范化 |
| `TTL` | `TTL key` | Integer，剩余毫秒按 `(ms + 500) / 1000` 换算秒数；持久键 -1，不存在/过期 -2 |
| `PTTL` | `PTTL key` | Integer，剩余毫秒；持久键 -1，不存在/过期 -2；接近到期但尚存活时可以为 0 |
| `PERSIST` | `PERSIST key` | 仅成功移除存活键现有 TTL 时 Integer 1；持久/不存在/已过期均 0，不复活键 |
| `KEYS` | `KEYS pattern` | Array<Bulk String>，仅返回遍历时未过期的匹配键，无排序保证；全量慢操作，不宜在大库热路径使用 |
| `SCAN` | `SCAN cursor [MATCH pattern] [COUNT n] [TYPE type]` | Array `[Bulk(next_cursor), Array<Bulk(key)>]`；从 `0` 开始，返回游标 `0` 才结束；未知 TYPE 得到空匹配 |

### 期限与扫描的约束

- TTL、值类型和过期状态的单次查询在同一同步分片区段内判断；不使用两次独立加锁拼接 PTTL。有效的结构内修改保留原 TTL；普通 SET/MSET 替换清除 TTL；过期后新建的键不会继承旧类型或旧期限。
- GET/EXISTS/类型及各结构操作将过期键视为不存在；KEYS/SCAN 排除过期条目。后台渐进清理负责额外回收，不能靠背景任务掩盖可见性错误。扫描结果不承诺立即物理回收全部过期内存。
- `EXPIRE/PEXPIRE` 暂不支持 `NX/XX/GT/LT` 条件选项，也未实现 `EXPIREAT/EXPIRETIME/PEXPIRETIME`。
- MATCH 使用二进制 glob：`*`、`?`、`[abc]`、`[a-z]`、`[^abc]` 与反斜杠转义。`!` 不冒充 `^` 的否定语义。
- COUNT 为正整数工作提示，不保证精确页大小。实现复用分片扫描器：每页返回上限 200、每批检查预算上限 512；过滤后可出现空页且游标非 0。必须继续遍历直到游标 0。
- 游标是不透明的十进制数，不能在应用中解码、加减或跨实例复用。SCAN 没有一致性快照或顺序保证；当前基于分片/offset，在并发插删和 HashMap 重排下可能遗漏或重复，不能冒充 Redis 对持续存在键的更强遍历保证，不能直接用于一致性导出。

## Hash

| 命令 | 支持的形式/选项 | 返回值与语义 |
| --- | --- | --- |
| `HSET` | `HSET key field value [field value ...]` | Integer，新建 field 数；更新已有 field 不计新增，重复 field 最后值生效 |
| `HGET` | `HGET key field` | Bulk String；缺失键/field 为 Null Bulk |
| `HDEL` | `HDEL key field [field ...]` | Integer，实际删除 field 数；删空后移除键 |
| `HGETALL` | `HGETALL key` | 扁平 Array `[field, value, ...]`；缺失键为空数组；字段顺序不保证 |

非 Hash 存活键返回 WRONGTYPE；不支持 HSCAN、HINCRBY、HMGET/HMSET 等未列出的形式。

## List

| 命令 | 支持的形式/选项 | 返回值与语义 |
| --- | --- | --- |
| `LPUSH` | `LPUSH key element [element ...]` | Integer，新长度；逐个压入左端，因此批量参数在左端逆序 |
| `RPUSH` | `RPUSH key element [element ...]` | Integer，新长度；逐个追加右端 |
| `LPOP` | `LPOP key` | Bulk String；缺失/空为 Null Bulk；删空后移除键 |
| `RPOP` | `RPOP key` | 同上，取右端 |
| `LRANGE` | `LRANGE key start stop` | 有序 Array<Bulk String>；stop 包含，支持负下标，越界为空或截断 |

非 List 存活键返回 WRONGTYPE；不支持 LPOP/RPOP 的 count 形式、BLPOP/BRPOP、LSET/LREM 等未列出的形式。

## Set

| 命令 | 支持的形式/选项 | 返回值与语义 |
| --- | --- | --- |
| `SADD` | `SADD key member [member ...]` | Integer，新加的唯一 member 数 |
| `SREM` | `SREM key member [member ...]` | Integer，实际删除数；删空后移除键 |
| `SMEMBERS` | `SMEMBERS key` | 无序 Array<Bulk String>；缺失键为空数组 |
| `SISMEMBER` | `SISMEMBER key member` | Integer 1/0，缺失键 0 |

非 Set 存活键返回 WRONGTYPE；不支持 SSCAN、集合交并差及其他未列出的命令。

## Stream（保留的轻量子集）

| 命令 | 支持的形式/选项 | 返回值与语义 |
| --- | --- | --- |
| `XADD` | `XADD key [MAXLEN [= \| ~] threshold] (* \| ms-seq) field value [field value ...]` | 新 Entry ID 的 Bulk String；自动 ID 严格递增，精确/近似有界裁剪；显式 ID 必须递增且不能为 0-0 |
| `XLEN` | `XLEN key` | Integer，缺失键 0 |
| `XRANGE` | `XRANGE key start end [COUNT n]` | 有序嵌套 entry 数组，支持 `-`、`+` 和包含式 ID 边界；存在 Stream 显式 COUNT<=0 返回 Null Array，缺失键先按空数组处理 |
| `XREAD` | `XREAD [COUNT n] [BLOCK ms] STREAMS key [key ...] id [id ...]` | `[[stream, [[id, [field,value,...]],...]],...]`；历史 ID 或 `$`，无消息/阻塞超时 Null Array，BLOCK 0 持续等待至消息/断连 |

非 Stream 存活键返回 WRONGTYPE。阻塞读取采用 Tokio 通知，分片锁不跨 await；断连注销 waiter。正常等待时间不记入 Slowlog 执行耗时。详细限制见事件总线契约；不支持消费者组/ACK、Pub/Sub、XTRIM/MINID 等未列出的命令或选项。

## Sorted Set

| 命令 | 支持的形式/选项 | 返回值与语义 |
| --- | --- | --- |
| `ZADD` | `ZADD key [NX \| XX] [GT \| LT] [CH] score member [score member ...]` | Integer。默认返回新增 member 数，`CH` 返回新增或分数变化的 member 数。`NX` 与 `XX` 冲突，`GT` 与 `LT` 冲突，`NX` 不能与 `GT`/`LT` 组合，`XX` 不创建新 key |
| `ZREM` | `ZREM key member [member ...]` | Integer，实际删除数。删空后移除 key |
| `ZSCORE` | `ZSCORE key member` | Bulk String 分数。member 或 key 不存在时返回 Null Bulk String |
| `ZRANK` | `ZRANK key member` | 升序的零基整数排名。member 或 key 不存在时返回 Null Bulk String |
| `ZRANGE` | `ZRANGE key start stop [WITHSCORES]` | 按升序排名返回成员。支持包含式、负下标边界和 `WITHSCORES` |
| `ZRANGEBYSCORE` | `ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count]` | 按包含式分数范围返回成员，支持 `-inf`、`+inf`、`WITHSCORES` 和范围过滤后的 `LIMIT` |
| `ZREMRANGEBYSCORE` | `ZREMRANGEBYSCORE key min max` | Integer，分数范围内实际删除数，支持 `-inf`、`+inf` |
| `ZCARD` | `ZCARD key` | Integer，成员数量。缺失 key 返回 0 |

成员按 `(score, member bytes)` 排序。分数接受有限值和正负无穷，拒绝 NaN，并将负零规范化为正零。缺失 key 的读取和删除按空 Sorted Set 处理。`TYPE` 返回 `zset`，`DEL`、TTL 和惰性过期与其他数据类型一致。对其他类型的 key 执行 Sorted Set 命令返回 WRONGTYPE。未列出的 Sorted Set 命令和选项不属于当前兼容范围。

## Pipeline

| 场景 | 验收语义 |
| --- | --- |
| 同批多条合法命令 | 同一连接按接收顺序执行并按序返回，批量解析/写出 |
| 中间语法 ERR/未知命令/WRONGTYPE | 该位置一个 Error；前后合法命令仍执行，连接继续可用 |
| 帧不完整 | 保留缓冲等待后续字节，不能误认作完整命令或丢字节 |
| 帧损坏/超协议边界 | 属于协议错误，可断开连接；不能与命令级语法错误混淆 |
| 空/二进制参数 | 由字节长度界定，不按 CRLF/NUL 拆分 payload |
| 20,000 帧批次 | 云端实际 TCP 回归，客户端并行读写，逐条核对回复和最终状态，避免测试自身背压死锁 |
| 同批进入 `XREAD BLOCK` | 阻塞前刷新已有回复；其后同连接命令仍受串行执行约束 |

Pipeline 不是事务，不提供 MULTI/EXEC、回滚或跨连接多命令原子性。`SET NX PX` + `DEL` 的锁冒烟只验原子获取、期限和删除功能；裸 DEL 不校验 owner，不能据此宣称已实现安全租约释放、Redlock 或 fencing。

## AOF 与观测的验收边界

- AOF 支持 always/everysec/no；always 在成功响应前等待写入确认，其他策略遵循其耐久性边界。期限规范化为绝对 PXAT/PEXPIREAT（或删除），不能重启后重新延长相对 TTL；成功 PERSIST 要能恢复为无 TTL。
- Stream AOF 保存具体 ID，不保存 `*`；错误、只读命令和无效果的变更不能冒充成功写入。
- 重放接受完整有效前缀，修复 EOF 不完整尾帧；协议损坏或重放命令失败不伪装恢复成功。
- `persistence::replay_with_diagnostics` 返回 AOF 文件大小、有效字节、重放帧数、修复的尾部字节数和重放耗时，供冷启动和大 Key 恢复测量使用。
- `persistence::validate_aof` 只读扫描完整 RESP 帧，区分有效文件、EOF 不完整尾帧和协议损坏，并报告损坏偏移。`persistence::backup_aof` 先同步临时文件，再替换目标备份并同步父目录，返回源文件大小、备份大小和耗时。
- 当前主线的 `BGREWRITEAOF` 已通过 GitHub Actions run `47518968635` 的 CI、Linux release 和 benchmark-smoke 门禁。实现逐分片快照有效 key，将并发写操作合并到临时 RESP AOF 后 fsync 并原子替换。首次修改的 key 写入前态基线，随后追加有序命令，可保留 `INCR`、List、Stream ID、ZSet、删除、类型替换和绝对 TTL 语义。Admin `/api/overview` 提供 `aof_enabled`、`aof_file_size_bytes`、`aof_rewriting` 和 `last_aof_rewrite_duration_ms`。历史 `2.0.0` 产物不包含此功能。R5 复制日志与恢复计划属于 Rudis 内部协议，Redis REPLICAOF/PSYNC wire protocol、RDB 快照和 Redis Cluster 复制仍不在范围内。
- Admin 为单独 loopback listener，提供原子指标、Prometheus 文本格式 `/metrics`、游标 key 浏览、Console 和 Slowlog；不宣称完整 Redis INFO 或跨节点监控。`/metrics` 导出命令总数、按命令调用次数与平均耗时、连接数、命中未命中、内存、分片和 AOF 开关状态。

## 扩展命令注册与 Namespace 校验

Rudis 提供进程内扩展命令注册接口。命令元数据包含名称、读写属性、原子性、参数范围、超时、成本类别和 Key 作用域。注册器拒绝非法名称、内置命令名和重复名称，命令查找按 ASCII 大小写不敏感处理。

R0 只接受只读扩展命令。写扩展命令必须先提供 AOF Replay 和 Rewrite 契约，避免执行结果无法恢复。普通命令仍由现有分派路径处理，不受扩展 Namespace 规则影响。

扩展命令声明 `NamespaceKey(index)` 或 `SystemKey(index)` 时，指定参数必须满足以下规则：

- Namespace Key 使用 `ai:tenant:application:agent:actor:session:resource:version` 格式。
- 每个字段非空，最多 64 字节，只允许 ASCII 字母、数字、下划线、短横线和点号。
- 完整 Key 最多 512 字节。
- System Key 使用 `__ai__:` 前缀，并通过同样的长度和字符限制。
- 校验过程借用原始字节切片，不复制 Key 内容。

R1 资源边界固定为以下默认值。扩展命令最多接收 128 个参数，单个参数最多 512 KiB，单次请求参数总量最多 1 MiB。未来允许写扩展命令时，单次写入载荷上限同样为 1 MiB。超限请求返回稳定的 RESP2 Error，并且扩展命令不会执行。

`__ai__` 是 Rudis 保留系统键空间。普通 RESP2 命令和管理端 Key 编辑器不能读取、写入、删除或通过 `KEYS`/`SCAN` 暴露该空间，违规访问返回 `ERR reserved Rudis system key`。扩展命令只有显式声明 `SystemKey(index)` 才能接收经过校验的系统键。普通键和值仍可包含 `__ai__` 字节序列，只要它们不是键参数。

## R2 Context 原语

R2 将 Session Context 作为 Rudis 内置命令实现。R0 扩展注册器继续只接受只读扩展命令，Context 写入由 Rudis 自己负责 AOF 记录、重放和 Rewrite 快照。

| 命令 | 支持的形式 | 返回值与语义 |
| --- | --- | --- |
| `AI.MSG.ADD` | `AI.MSG.ADD namespace_key message_id role content token_count importance ttl [evidence_ids] [metadata]`。`ttl` 是秒数，`0` 表示持久。AOF 记录也接受内部使用的 `PXAT unix_ms` | Array `[message_id, sequence, total_tokens]`。同一 `message_id` 搭配完全相同的字段会幂等返回原序号和总 token 数，字段冲突返回 `ERR message_id is already present with different content` |
| `AI.MSG.WINDOW` | `AI.MSG.WINDOW namespace_key max_tokens recent` 或 `AI.MSG.WINDOW namespace_key max_tokens summary_recent` | Array `[messages, token_count, truncated, evidence_ids, summary_version]`。消息项为 `[message_id, sequence, role, content, token_count, importance_micros, evidence_ids, metadata]`。读取按 token 上限从新到旧选取，再按序号升序返回 |
| `AI.SUMMARY.SET` | `AI.SUMMARY.SET namespace_key summary_id content token_count covered_ids version ttl`。`ttl` 规则与 `AI.MSG.ADD` 相同 | Integer `1` 表示应用，`0` 表示版本过旧而忽略。版本只允许递增，不能回退 |

`namespace_key` 必须通过 R1 Namespace 校验。Context 编码使用 Rudis 私有稳定二进制格式，内部系统键为哈希后的 `__ai__:context:<hex>`，普通命令、`KEYS`、`SCAN` 和管理端 Key Browser 都不会暴露它。默认上限为消息内容 64 KiB、单会话编码 2 MiB、4096 条消息、单条消息或摘要 64 个 evidence ID、标识符 256 字节、metadata 64 KiB、窗口请求 1,000,000 token。超限返回 `ERR Rudis context value exceeds the configured resource limit`。

Context 写入会保持已有 TTL，显式 TTL 会替换旧 TTL。AOF 将相对 TTL 规范化为 `PXAT`，Rewrite 使用内部 `AI.CONTEXT.RESTORE` 命令恢复编码值。`AI.CONTEXT.RESTORE` 只供 AOF 使用，要求 `__ai__` 系统键和已验证的 Context 编码。

## R3 Lease 原语（首个切片）

R3 首先交付单机 Lease 和 fencing token 原语。Lease 资源必须使用 R1 Namespace Key，owner 和 fencing token 只作为 Lease 状态比较字段，不改变普通 Redis 键语义。

| 命令 | 支持的形式 | 返回值与语义 |
| --- | --- | --- |
| `AI.LEASE.ACQUIRE` | `AI.LEASE.ACQUIRE namespace_key owner ttl`。AOF 重放接受内部 `PXAT unix_ms` | Array `[acquired, fence_token, ttl_ms]`。首次获取 `acquired=1`，活跃 Lease 已被占用时返回 `acquired=0` 和当前 token，不延长原 Lease。Fence token 从该资源的持久序列递增 |
| `AI.LEASE.RENEW` | `AI.LEASE.RENEW namespace_key owner fence_token ttl`。AOF 重放接受内部 `PXAT unix_ms` | 成功返回 Array `[1, fence_token, ttl_ms]`。owner 或 token 不匹配、Lease 不存在或已过期返回 Integer `0`，旧 owner 不能续租 |
| `AI.LEASE.RELEASE` | `AI.LEASE.RELEASE namespace_key owner fence_token` | 成功删除并返回 Integer `1`。owner 或 token 不匹配、Lease 不存在或已过期返回 Integer `0` |

TTL 必须为正整数秒，`PXAT` 只供 AOF 使用。Lease 编码保存 owner、fence token、获取时间和绝对过期时间。内部 Lease 和 token 序列使用 `__ai__` 系统键，普通命令、`KEYS`、`SCAN` 和管理端 Key Browser 不会暴露。AOF 将相对 TTL 规范化为 `PXAT`，Rewrite 使用内部 `AI.LEASE.RESTORE` 恢复 Lease 和持久 token 序列。Lease 错误不会改变已有状态。

## R3 Idempotency 原语（第二个切片）

Idempotency 记录使用 `request_id` 作为稳定标识，记录首次请求的 fingerprint 和执行结果。记录必须有正 TTL，避免无限增长。

| 命令 | 支持的形式 | 返回值与语义 |
| --- | --- | --- |
| `AI.IDEMPOTENCY.START` | `AI.IDEMPOTENCY.START request_id fingerprint ttl`。AOF 重放接受内部 `PXAT unix_ms` | 首次返回 `[1, started, fingerprint, null]`。相同 fingerprint 的重复请求返回 `[0, started, fingerprint, null]`，冲突 fingerprint 返回错误 |
| `AI.IDEMPOTENCY.COMPLETE` | `AI.IDEMPOTENCY.COMPLETE request_id result_hash ttl`。要求 request_id 已经 START，AOF 重放接受内部 `PXAT unix_ms` | 首次完成返回 `[1, completed, fingerprint, result_hash]`。相同 result_hash 的重复完成返回 `[0, completed, fingerprint, result_hash]`，冲突结果返回错误 |
| `AI.IDEMPOTENCY.GET` | `AI.IDEMPOTENCY.GET request_id` | 已存在返回 `[state, fingerprint, result_hash]`，未找到返回 Null Array |

Idempotency 值和内部键使用稳定编码与 `__ai__` 系统键空间。AOF 将相对 TTL 规范化为 `PXAT`，Rewrite 使用内部 `AI.IDEMPOTENCY.RESTORE` 恢复记录。普通命令和管理端不会暴露这些内部键。

## R3 Run State 原语（第三个切片）

Run State 使用有界稳定编码保存运行类型、状态和 metadata。`run_id` 作为稳定标识，记录必须有正 TTL。

| 命令 | 支持的形式 | 返回值与语义 |
| --- | --- | --- |
| `AI.RUN.START` | `AI.RUN.START run_id agent_type ttl`。AOF 重放接受内部 `PXAT unix_ms` | 首次返回 `[1, created, agent_type, metadata]`。相同 `run_id` 和 `agent_type` 重复返回 `[0, current_state, agent_type, metadata]`，agent_type 冲突返回错误 |
| `AI.RUN.STATE` | `AI.RUN.STATE run_id state metadata` | 成功返回 `[1, state, metadata]`，相同状态和 metadata 重复返回 `[0, state, metadata]`。只允许 created→running/cancelled、运行中状态互转或进入 completed/failed/cancelled，终态不允许继续迁移 |
| `AI.RUN.CANCEL` | `AI.RUN.CANCEL run_id reason` | 活跃 Run 成功返回 `1` 并进入 cancelled，终态或重复取消返回 `0` |
| `AI.RUN.GET` | `AI.RUN.GET run_id` | 已存在返回 `[state, agent_type, metadata]`，未找到返回 Null Array |

Run State 内部键使用 `__ai__:run` 系统键空间，普通命令和管理端不会暴露。AOF 将 START 的相对 TTL 规范化为 `PXAT`，Rewrite 使用内部 `AI.RUN.RESTORE` 恢复记录。重放时如果 `PXAT` 已在离线期间过期，内部恢复命令会安全跳过并删除该键，不阻断后续 AOF 重放。

## R4 性能与稳定性基线

云端集成测试 `tests/r4_performance.rs` 固定执行 2,000 个样本，输出 SET、GET、ZADD、ZRANGE、XADD、XREAD 和 1 MiB 大 Key GET 的 P50、P95、P99、P99.9 纳秒延迟。另一组测试执行 20,000 次持续写入，重放 AOF 后逐项比较 64 个 String 键、ZSet、Stream 和 1 MiB 大值，要求恢复不产生状态差异。CI 会把两组结果写入 Job Summary 和检查注释。

`tests/r4_stability.rs` 额外测量 128 次连接 churn、32 次有限阻塞读取、2,000 次 AOF `everysec` 写入和 Rewrite 期间 1,000 次并发写入。每项结果都包含成功数、错误数、重放帧数或 P50/P95/P99 延迟，并由 CI 发布。

`tests/r4_release_benchmark.py` 直接启动发布二进制，测量实际 TCP 链路上的核心命令延迟，并对 P99 设置回归阈值。`tests/r4_soak.py` 运行 45 秒发布二进制 soak，覆盖计数写入、连接 churn、AOF `everysec`、Rewrite 和重启恢复。

## 明确不支持的边界（Non-Goals）

1. **协议/拓扑**：RESP3、HELLO 协商、Redis Cluster/CLUSTER、Redis Replication/REPLICAOF/SLAVEOF/PSYNC wire protocol、Sentinel、自动故障切换、跨节点一致性或高可用。R5 的复制日志和恢复计划是 Rudis 内部模型，不改变这些 Redis 兼容边界。
2. **执行能力**：Lua/EVAL/EVALSHA/SCRIPT、Functions/FCALL、MULTI/EXEC/DISCARD/WATCH/UNWATCH 事务，不以 Pipeline 替代事务。
3. **认证与管理兼容**：AUTH/ACL/TLS、多数据库、CLIENT LIST/GETNAME/TRACKING、CONFIG、完整 INFO sections、MONITOR、FLUSHDB/FLUSHALL，以及未列出的管理命令。
4. **数据类型与消费模型**：Bitmap、HyperLogLog、Geo、Pub/Sub、Stream XGROUP/XREADGROUP/XACK/XAUTOCLAIM 等消费者组能力。
5. **命令/选项全集**：表外 String/Hash/List/Set/Key 命令、SET GET/KEEPTTL/EXAT、条件 EXPIRE、批量 POP、阻塞 List、SCAN 的可靠并发一致性导出等。不因为某条命令存在就承诺其所有 Redis 版本选项。
6. **运维与性能承诺**：RDB/fork 快照、固定硬件 SLA、长期内存稳定或全 Redis benchmark 无回退。CI smoke 只证明所测工作负载可运行，不冒充完整兼容认证。

## 自动验收与门禁

| 门禁 | 位置 | 验收重点 |
| --- | --- | --- |
| Rust 子集矩阵 | `tests/compat_matrix.rs` | WRONGTYPE、TTL/PERSIST/惰性过期、扫描、空/二进制、混合和大批 TCP Pipeline、AOF 恢复 |
| Engine/NetProto 回归 | `src/cmd/`、`src/storage/`、`src/protocol/`、`src/server/` 内单测 | 返回/错误修复、过期索引、协议边界与安全分帧 |
| 新真实客户端 | `tests/client_compat/` | 官方 go-redis/v9 连接池、并发 RW、混合 Pipeline、SET NX PX + DEL、Hash/List/Set CRUD；独立临时进程并检查 panic/退出码 |
| 既有 Go/Stream | `tests/compat_goredis/` | 握手、Stream 阻塞/超时/断连/并发与既有接口回归 |
| 工程门禁 | `.github/workflows/ci.yml` | 云端 fmt、Clippy `-D warnings`、全目标 Rust 测试、前端、客户端、Linux 产物来源验真 |

所有门禁只在 GitHub Actions 或专用云端环境运行，本机只编辑、只读检查与 Git 操作；`benches/` 由用户维护，Agent 不修改。测试失败必须修复或收窄明确产品契约，不能静默跳过用例来标绿。

## 参考与解释原则

RESP2 语义以本文列出的命令子集和自动用例为交付契约。TTL/过期/AOF 期限参考 Redis 7.2 官方 [`src/expire.c`](https://github.com/redis/redis/blob/7.2/src/expire.c)，Stream 边界参考官方 [`src/t_stream.c`](https://github.com/redis/redis/blob/7.2/src/t_stream.c)。与本表明确限制冲突的 Redis 版本新增能力不自动进入支持范围；发现本表内返回类型、错误隔离或状态变更偏差，应修复并增加回归用例。
