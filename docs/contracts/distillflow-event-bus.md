# Rudis Go 接入契约

本文定义 Rudis `2.1.0` 面向 Go `github.com/redis/go-redis/v9` 的 RESP2、缓存、阅读进度和轻量 Stream 接入边界。2.1.0 的兼容、构建来源与 AOF rewrite 门禁已通过云端 CI；部署产物与回滚约束见 `../releases/2.1.0.md`。

## 客户端连接

Rudis 当前只提供 RESP2。客户端应明确选择 RESP2，并按部署地址设置连接池、超时和重试策略。以下示例用于本机回环实例：

```go
client := redis.NewClient(&redis.Options{
	Addr:         "127.0.0.1:6379",
	Protocol:     2,
	ClientName:   "distillflow-api",
	PoolSize:     32,
	DialTimeout:  2 * time.Second,
	ReadTimeout:  5 * time.Second,
	WriteTimeout: 2 * time.Second,
})
defer client.Close()
```

`PING`、`QUIT`、`SELECT 0`、`CLIENT SETINFO LIB-NAME`、`CLIENT SETINFO LIB-VER` 和 `CLIENT SETNAME` 用于常规客户端握手。`SELECT` 的非零数据库编号返回错误。`HELLO` 与 RESP3 不受支持。Rudis 不启用认证协议，`AUTH` 不受支持，管理 HTTP listener 也应保持 loopback 绑定。

## KV、缓存与 TTL 占位命令子集

缓存、并发防抖锁和写节流可使用以下命令：

| 用途 | 命令子集 | 语义 |
| --- | --- | --- |
| TTL 节流/防抖占位 | `SET key value EX seconds NX`、`SET key value PX milliseconds NX` | 占位写入与 TTL 在同一次存储操作中生效；条件不满足返回 Null Bulk String。业务不得主动 `DEL` 释放该占位，依赖 TTL 到期；此语义不提供安全释放分布式锁。 |
| 读取与删除 | `GET`、`DEL key [key ...]`、`EXISTS key [key ...]`、`TYPE` | `DEL` 和 `EXISTS` 支持多 key。 |
| TTL | `EXPIRE`、`TTL`、`PTTL` | 遵循 Redis 的秒/毫秒单位和 `-1`（无 TTL）、`-2`（key 不存在）返回约定。 |
| 计数 | `INCR`、`INCRBY` | 对整数值原子递增，非整数值或溢出返回错误。 |

严格限流需要一次原子复合操作。当前 Rudis 不支持 Lua、事务或跨实例原子性；`INCR` 与 TTL 分开调用不能视为严格限流。应用应避免将本地缓存式重试解释成 exactly-once 写入。

## 文章阅读进度

DF 使用版本隔离的 key 保存阅读进度，格式为 `df:progress:<user>:<article>:<revision>`。`revision` 是文章内容对应的不可复用版本标识，可以是不透明 token；DF 从自己的权威文章记录取得当前 revision，并只读取或写入该 revision 对应的 key。当前 revision 下 key 缺失时，阅读位置从 0 开始，旧 revision 的 key 不再参与恢复。可按 DF 的数据保留策略为进度 key 设置 TTL。

Rudis 对进度值提供普通 `GET`/`SET` 语义。同一 revision 的并发写入采用最后写入胜出；DF 异步写回 PostgreSQL 时使用 `GREATEST` 合并 offset，避免较小位置覆盖已保存的较大位置。Rudis 不比较 revision，也不在 revision 变化时主动删除旧 key。

## Stream 事件子集

支持的命令为：

- `XADD key [MAXLEN [=|~] threshold] (*|ms-seq) field value [field value ...]`
- `XREAD [COUNT count] [BLOCK milliseconds] STREAMS key [key ...] id [id ...]`
- `XLEN key`
- `XRANGE key start end [COUNT count]`

`XADD *` 返回服务端生成的递增 `<unix_ms>-<sequence>` ID。`MAXLEN =` 精确裁剪，`MAXLEN ~` 按块近似裁剪。`XREAD` 支持 `0`、`0-0` 或具体 ID 的增量读取，以及 `$` 从当前最新 ID 之后开始监听。阻塞超时以 RESP2 Null Array 返回，`BLOCK 0` 持续等待至新消息或客户端断开。响应使用 RESP2 嵌套数组。

Stream 支持 `TYPE` 返回 `stream`，并可通过 `DEL` 删除和使用常规 key TTL 到期。对错误数据类型操作返回 `WRONGTYPE`。当前不支持 `XGROUP`、`XREADGROUP`、`XACK`、`XAUTOCLAIM`、消费者组、Pub/Sub、Lua 或事务。`XREAD` 游标是客户端管理的读取位置，服务端不保存消费确认。MAXLEN 裁剪后的历史事件不能再从 Rudis 读取。

建议使用单个有界 Stream 保存 Worker 状态变更：

```text
XADD distillflow:worker-events MAXLEN ~ 100000 * \
  schema 1 \
  event worker.status_changed \
  worker_id <stable-id> \
  occurred_at <RFC3339Nano UTC timestamp> \
  status <status> \
  payload <compact UTF-8 JSON object>
```

Entry ID 是事件在 Stream 中的唯一游标。字段值按 UTF-8 文本编码，`payload` 是紧凑 JSON 对象，业务对象中的整数、时间戳和枚举规则由生产者与消费者共同维护。每个 DF 消费者为每个 Stream 独立保存最近处理完成的 Entry ID，并以 `XREAD COUNT n BLOCK milliseconds STREAMS key id` 继续读取。SSE 客户端和下游机器人各自维护游标；消费者必须对事件处理实现幂等，并自行处理重连补偿。由于没有消费者组和 ACK，Rudis 不保存消费确认，客户端可能需要重放尚未完成 checkpoint 的事件。

## 阻塞、AOF 与 Slowlog

`XREAD BLOCK` 使用异步通知等待，不持有分片存储锁跨越 `.await`。客户端断开会取消本次等待并注销 waiter。阻塞等待时长不计入 Slowlog 的命令执行耗时。

启用 AOF 时，`XADD *` 先生成 Entry ID，再将带具体 ID 的命令写入 AOF。重放后 Entry ID 与写入前一致。AOF 的耐久确认遵循配置的 `appendfsync` 策略，`always` 会在成功响应前等待写入确认。AOF 可提供本机重启后的恢复，不提供副本或跨节点高可用。

Rudis 2.1.0 实现 `BGREWRITEAOF`，在后台逐分片导出有效键，并把重写期间的并发修改作为写前 key 基线和有序增量追加到临时 RESP 文件。Stream 使用具体 Entry ID，因此重放不会重新生成 ID。临时文件 fsync 后在统一写入屏障下原子替换 AOF。`/api/overview` 暴露 AOF 开启状态、文件大小、重写状态和上次重写耗时。2.0.0 产物不包含此功能。

## 交付边界

接入前应在目标部署版本上验证连接握手、实际使用的命令参数组合、AOF 策略和 Stream 保留长度。该契约不代表完整 Redis 兼容，也不承诺 Redis Cluster、复制、故障切换、RESP3 或消费者组语义。
