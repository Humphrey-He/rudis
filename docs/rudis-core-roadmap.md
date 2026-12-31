# Rudis 核心基建开发路线

- 版本：V1.0
- 日期：2026-12-26
- 范围：Rudis 自身的协议、存储、持久化、并发、可观测性和兼容性

## 开发原则

- 只扩展 Rudis 二进制、协议、存储和现有管理端。
- 每个能力都要定义 RESP2 或管理 HTTP 契约、失败语义、持久化语义和资源上限。
- 先保持单机边界和可恢复性，再评估复制、故障切换和多节点协议。
- 新命令必须补齐解析、执行、AOF、恢复、兼容文档和云端 CI 验收。

## 当前基线

- RESP2 解析、Pipeline、分片内存存储和 TTL
- String、Hash、List、Set、Stream、ZSet
- 单键 `DELIFEQ` / `SETIFEQ`
- AOF `always`、`everysec`、`no`
- 异步 `BGREWRITEAOF` 和恢复回放
- Admin API、Key Browser、Console、Slowlog 和原子指标

## R0，命令注册与观测基线

### 本轮交付

- 管理端新增标准 Prometheus `/metrics` 文本端点
- 导出命令总数、按命令调用次数和耗时、连接数、命中未命中、内存、分片和 AOF 状态
- 保持 `/api/metrics` JSON 接口兼容
- 为指标名称、类型和标签建立固定契约

## R1，Namespace 与资源边界

### 本轮交付

- 为 `ai:tenant:application:agent:actor:session:resource:version` 提供零拷贝解析和可配置长度校验
- 保留 `__ai__` 系统键空间，并阻止普通 RESP2 命令和管理端编辑器访问
- 从 `KEYS`、`SCAN` 和管理端 Key Browser 隐藏系统键
- 为扩展命令提供参数数量、单参数、请求总量和未来写入载荷上限
- 保持普通 Redis 键和值的现有语义，只有扩展命令应用 Namespace 资源边界

### 验收

- 非法 Namespace、格式错误的系统键和超限请求返回稳定 RESP2 Error
- 普通键可以继续使用包含 `__ai__` 的值
- 系统键不会由普通命令或扫描接口泄露
- 扩展命令在资源校验失败时不会执行

## R2，协议和数据结构完善

### 本轮交付

- 内置 `AI.MSG.ADD`，提供有界消息追加、稳定序号、token 总数、evidence ID 和 metadata
- 内置 `AI.MSG.WINDOW`，提供 `recent` 与 `summary_recent` 两种有界窗口读取策略
- 内置 `AI.SUMMARY.SET`，以单调版本比较实现 Summary CAS 语义
- 为 Context 增加稳定二进制编码、幂等消息判断、资源上限和 TTL 保留
- 将 Context 写入接入 AOF 相对 TTL 规范化、重放和 Rewrite 快照恢复

### 验收

- 消息内容、会话编码、消息数量和窗口 token 都受显式上限约束
- 同一 `message_id` 的重复请求幂等，字段冲突返回确定错误
- Summary 版本不能回退，窗口结果包含截断标志、evidence ID 和 summary 版本
- Namespace 错误、Context 编码错误和超限错误返回稳定 RESP2 Error
- AI Context 命令、普通命令和系统键空间边界在云端 CI 中分别回归

## R3，持久化与恢复硬化

- R3a 已先交付单机 Lease 原语切片，包含 `AI.LEASE.ACQUIRE`、`AI.LEASE.RENEW`、`AI.LEASE.RELEASE`、持久 fencing token、TTL、AOF 重放和 Rewrite 恢复。后续 Agent 原子原语仍需补充 Idempotency 与 Run State。
- R3b 已交付单机 Idempotency 原语，包含 START、COMPLETE、GET、正 TTL、冲突保护和 Rewrite 恢复。
- R3c 已交付单机 Run State 原语，包含 START、STATE、CANCEL、GET、状态迁移校验、正 TTL 和 Rewrite 恢复。
- 内部恢复命令会跳过离线期间已过期的 `PXAT` 记录，避免单条过期数据阻断 AOF 冷启动。
- `replay_with_diagnostics` 已提供长 AOF 冷启动和大 Key 恢复的帧数、字节数、尾部修复量与耗时指标。
- 长 AOF 冷启动和大 key 恢复测量已通过云端集成测试，当前样本为 25,001 帧、4 MiB 大值和约 245,107 帧每秒。
- AOF 文件校验、备份和恢复诊断已交付，支持协议损坏偏移、尾部不完整字节数和原子备份替换诊断。
- 继续保持重写期间并发写入顺序和原子替换
- 评估独立快照格式，前提是不会削弱已有 AOF 恢复语义

## R4，性能与稳定性

- 已完成 SET、GET、ZSet、Stream 和 1 MiB 大 key 的 P50、P95、P99、P99.9 纳秒基线测量，并由云端 CI 发布结果。
- 已完成 20,000 次持续写入后的 AOF 冷启动恢复一致性检查，覆盖 String、ZSet、Stream 和大值，最近一轮 67 项检查全部一致。
- 已完成连接 churn、有限阻塞读取、AOF `everysec` 和 Rewrite 并发稳定性测量，并通过云端 CI。
- 已完成发布二进制性能阈值回归和 45 秒 soak，并通过云端 CI。
- 已完成发布二进制至少 1 小时 soak、故障注入、资源泄漏和异常恢复门禁，并通过云端 CI。
- P50、P95、P99、P99.9 和内存曲线
- 连接 churn、阻塞读取、AOF everysec 和 rewrite 并发稳定性
- 长时间运行和恢复后数据一致性

## R5，分布式能力评估

- 已完成连接数和并发任务上限、Namespace 资源统计和有界事件缓冲，并通过云端 CI。
- 已完成 AOF checkpoint、恢复状态诊断和异常重启一致性测试，并通过云端 CI。
- 已完成复制日志、节点身份、故障检测和恢复协议内存模型，并通过云端 CI。
- 已接入多 peer heartbeat membership、确定性自动选主和 R5 恢复门控。R5 日志位置交换和 suffix handoff 会校验集群身份、日志连续性与 checksum，将已验证的 RESP2 写命令重放到本地数据面，推进 commit/applied 位置并提升本地日志 term 后继续提供 RESP2 服务。Redis REPLICAOF/PSYNC/Cluster wire 兼容边界保持不变。
- 已完成复制日志校验落盘和节点身份原子持久化 API，并通过云端 CI。
- 明确一致性、RPO、RTO 和数据迁移语义
- 在协议和恢复边界明确前，不把单机能力宣传为复制或集群能力

## 当前执行顺序

1. 完成 R0 命令注册、Namespace 基线和 `/metrics` 契约。
2. 通过云端 CI 验证编译、测试和管理端回归。
3. 完成 R1 Namespace 与资源边界并通过云端 CI。
4. 完成 R2 Context 原语、AOF 恢复和 Rewrite 验收。
5. 完成 R3a 单机 Lease、fencing token 和 Rewrite 恢复切片。
6. 完成 R3c Run State 原语后，进入 R3 的长 AOF 与恢复测量。
7. 进入 R4 性能基线和长时间恢复一致性测量。
