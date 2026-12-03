# 单机命令子集兼容验收契约

## 产品与交付边界
单机、明确RESP2命令子集、AOF恢复、Admin可观测。明确不实现RESP3/Cluster/Replication/Lua/MULTI-EXEC。保留现有轻量Stream子集，不借矩阵扩展消费者组等功能。

执行时本分支从 feat/build-release-provenance@5ce40a9 继续，并以单独 PR 标注依赖。该矩阵、客户端门禁与 BGREWRITEAOF 后续由 PR #5 集成进 main，合并提交 `f063874` 的云端 CI 全绿。所有 build/fmt/clippy/tests/benchmarks 仅在云端执行；`benches/` 不得修改。

当前交付还包含异步 `BGREWRITEAOF`。它必须验证旧 AOF 在重写窗口持续接收写入、临时文件原子切换、文件缩小和重启后内容/类型/绝对 TTL 一致；这一高负载集成用例仅在云端运行。Admin overview 需同时暴露 AOF 开关、文件大小、重写状态和耗时。

## 缺口与最小实现
代码盘点：EXPIRE/TTL/PTTL/PEXPIREAT存在；PEXPIRE/PERSIST/RESP KEYS/SCAN尚缺，需要补齐后验收，不能仅在文档宣称已支持。

- PEXPIRE key milliseconds：有符号i64；<=0立即删除，缺失0；不支持NX/XX/GT/LT条件扩展。
- PERSIST key：只对未过期且有TTL的键返回1并清理过期索引；已过期/不存在/原本持久均0，不能复活过期键。
- TTL/PTTL：同一次同步锁读取存活状态与deadline；-2不存在、-1持久。TTL按Redis秒级四舍五入语义，PTTL毫秒精度，禁止两次独立锁读造成竞态返回-2。普通读写/重设TTL不得继承已过期旧类型或旧deadline。
- KEYS pattern：RESP2 Array<BulkString>；SCAN cursor [MATCH pattern] [COUNT positive]，返回[BulkString(next_cursor),Array<BulkString>]，0开始/结束；COUNT为扫描工作提示，允许空页非0游标。SCAN TYPE可在复用现有类型过滤且易实现时支持，须及时告知主控/QA并同步文档。
- pattern必须二进制安全，支持Redis glob的 * ? [] 范围/否定与反斜杠转义；逐分片锁，无全局大锁，无跨await持锁。KEYS是全量慢操作；SCAN不宣称并发快照或顺序保证。
- PEXPIRE/PERSIST必须加入AOF写命令与成功变更分类；相对过期落盘绝对PEXPIREAT，PERSIST恢复不得丢失；无变更0不生成AOF。
- 现有命令发现返回值/错误码偏差即修复并补所属回归；不扩展SET GET/KEEPTTL/EXAT、事务或其他无关命令。

Redis TTL参考：官方7.2 src/expire.c ttlGenericCommand以(ttl+500)/1000返回TTL；EXPIRE/PEXPIRE持久化为绝对PEXPIREAT或DEL；PERSIST仅移除现有TTL。

## 分工与路径
- Orchestrator：docs/COMPATIBILITY.md与其他文档；接口契约、审查、集成和云端门禁。公共执行接口仍为Dispatcher/CommandExecutor，不需新增跨模块异步接口。
- Engine-Agent：仅src/cmd/、src/storage/、src/persistence/；补PEXPIRE/PERSIST/KEYS/SCAN和TTL修复，审查当前命令完整列表/选项/错误；本目录单测。及时回报QA需要的最终参数行为。
- NetProto-Agent：仅src/protocol/、src/server/；边界/二进制帧/Pipeline错误隔离审查和修复、本目录网络回归；不得改tests/或引擎。
- QA-Bench-Agent：仅tests/、.github/workflows/；tests/compat_matrix.rs全矩阵集成、tests/client_compat真实客户端与CI。依赖现有go-redis/v9版本，可从tests/compat_goredis模块运行go run ../client_compat/main.go，避免重复模块或新依赖。

## 必须验收
1. 64分片、跨类型WRONGTYPE字节一致；覆盖String/Hash/List/Set及现有Stream，对不存在类型的读取返回标准nil/空数组/0。
2. EXPIRE/PEXPIRE/TTL/PTTL/PERSIST生命周期/边界/精度；无主动清理task时直接Dispatcher验证过期键在GET/EXISTS/KEYS/SCAN与所有数据结构读写中的惰性清理，不让背景任务掩盖缺陷。TTL时间断言留合理调度裕度，不用极短时限制造CI抖动。
3. 实际TCP同批合法/语法ERR/WRONGTYPE混合，有序返回且后续PING和状态正常；语法命令错误与协议损坏分开，前者不能断连接。
4. 空key/value、含CRLF/NUL的key/value/field/member；大批Pipeline>=20000条，客户端读写并发以避免测试自身被TCP背压死锁，限制总体timeout与数据量，只在云端运行。
5. 新TTL命令AOF绝对deadline/持久化清除重放回归；错误/只读不污染AOF。
6. 真实go-redis/v9业务：Protocol2连接池握手、并发读写、混合Pipeline错误可恢复、SET NX PX竞争/DEL、Hash/List/Set CRUD；隔离临时release/test进程默认64分片；runner检查退出码及panic日志并SIGINT清理，绝不连接生产实例。
7. CI现有fmt/Clippy(all-targets,-D warnings)/全目标test/发布来源验证保留，新增客户端门禁且任何失败直接失败。变更热路径时运行已有云端benchmark-smoke，不改benches/。
