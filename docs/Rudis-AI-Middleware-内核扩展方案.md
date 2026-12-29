# Rudis AI Middleware 内核扩展方案

- 版本：V0.2
- 日期：2026-12-26
- 当前代码基线参考：主分支最新提交
- 范围：只讨论 Rudis 自身的内核、协议、数据结构和 AI 中间件能力
- 目标：将 Rudis 从通用内存 KV 服务扩展为面向 AI Agent 的 Context Runtime

## 0. 当前实现状态与修订说明

本文前面的章节描述目标架构，下面的状态以当前 Rudis 工作树为准。目标能力和已交付能力分开记录，避免把设计稿中的命令、数据类型和安全能力误认为已经存在。

### 0.1 已交付能力

| 能力 | 当前状态 |
|---|---|
| RESP2、Pipeline、协议错误处理 | 已交付并有兼容性契约 |
| String、Hash、List、Set、Stream、ZSet | 已交付 |
| TTL、过期清理、近似内存淘汰 | 已交付 |
| AOF `always`、`everysec`、`no` | 已交付 |
| `BGREWRITEAOF`、并发写入合并和恢复回放 | 已交付 |
| 单键 `DELIFEQ` / `SETIFEQ` | 已交付，当前语义是字符串 expected-value 比较 |
| Admin JSON 指标、Key Browser、Console、Slowlog | 已交付 |
| Prometheus `/metrics` 源码端点 | 已交付并通过云端门禁 |
| 命令元数据、扩展命令注册和 Namespace 校验 | 已交付并通过云端门禁 |
| R2 Context 原语、资源上限和 AOF Rewrite 恢复 | 已交付并通过云端门禁 |
| R3 单机 Lease、fencing token 和 AOF Rewrite 恢复 | 已交付并通过云端门禁 |
| R3 单机 Idempotency、Run State、TTL 和 AOF Rewrite 恢复 | 已交付并通过云端门禁 |
| AOF 文件校验、备份和恢复诊断 | 已交付并通过云端门禁 |
| R4 核心命令延迟基线和长时间恢复一致性 | 已交付并通过云端门禁 |
| R4 连接 churn、阻塞读取、AOF everysec 和 Rewrite 并发稳定性 | 已交付并通过云端门禁 |
| 发布二进制 R4 性能阈值和长时间 soak | 已交付并通过云端门禁 |
| 发布二进制 R4 一小时 soak、故障注入、资源泄漏和异常恢复 | 已交付并通过云端门禁 |
| R5 连接数、并发任务、Namespace 资源统计和有界事件缓冲 | 已交付并通过云端门禁 |
| R5 AOF checkpoint、恢复状态诊断和异常重启一致性 | 已交付并通过云端门禁 |
| R5 复制日志、节点身份、故障检测和恢复协议内存模型 | 已交付并通过云端门禁，未实现网络复制 |
| R5 复制日志落盘和节点身份原子持久化 | 已交付并通过云端门禁，启动编排接入仍在后续切片 |

### 0.2 设计中但尚未实现的能力

| 能力 | 当前状态 |
|---|---|
| RESP3 和流式响应 | 未实现 |
| `AI.MEMORY.*`、未纳入 R2 的 `AI.SUMMARY.*` / `AI.CONTEXT.*` 命令 | 未实现 |
| `AiValue`、Message、Memory、Summary、Cache、RunState 等专用类型 | 未实现 |
| Token Bucket | 未实现 |
| AI 事件、Cost、SLS、Eval 信号和窗口聚合 | 未实现 |
| AUTH、ACL、TLS 和 Namespace ACL | 未实现 |
| 通用 AI 扩展命令的 AOF 重放和 Rewrite 语义 | 未实现，R2 Context 内置命令已支持 |
| 复制、迁移、故障切换和多节点租约 | 未实现 |

### 0.3 现状修订原则

1. 协议层当前只承诺 RESP2。RESP3 保留为后续版本设计，不能写入当前完成定义。
2. AI 扩展优先复用现有分片、TTL、AOF、Stream 和 String/Hash/List/ZSet 表示，首轮不直接引入会改变持久化格式的 `AiValue` 总枚举。
3. `SETIFEQ` / `DELIFEQ` 是现有单键原子字符串原语。版本比较、Lease 和 fencing token 需要新增明确命令与状态语义，不能把现有 CAS 直接描述为完整 Agent 原语。
4. 权限、配额和 TLS 属于未来安全层，当前 Rudis 仍以 loopback 管理面和无认证 RESP2 单机边界为准。
5. AI 性能目标在实现和固定硬件基准完成前只作为目标值，不能作为当前指标或已验收结果。

## 1. 产品定位

Rudis 不以完整 Redis 替代为目标，而是提供一套面向 Agent 的低延迟状态中间件。

核心职责：

- 保存 Agent 会话上下文
- 管理短期记忆和摘要
- 提供 Token 感知的上下文读取
- 缓存模型结果和检索结果
- 提供租约、幂等、限流和 CAS
- 记录 Agent 执行事件
- 统计延迟、Token、成本和质量信号
- 支持上下文过期、淘汰和恢复

Rudis 不负责：

- 调用大模型
- 编排外部工作流
- 连接具体业务系统
- 保存长期业务事实
- 替代 PostgreSQL
- 替代完整向量数据库

## 2. Rudis 内部架构

```mermaid
flowchart TB
    P[RESP2 Protocol，RESP3 后置] --> C[Command Router]
    C --> N[Namespace Manager]
    N --> X[Context Engine]
    N --> A[Agent Primitives]
    N --> K[Cache Engine]
    N --> E[Eval Cost SLS Engine]
    X --> S[Shard Storage]
    A --> S
    K --> S
    E --> S
    S --> T[TTL / Eviction]
    S --> W[AOF，Snapshot 后置]
    E --> M[Metrics Export]
```

第 3 至 14 节属于目标内核设计。除第 0 节明确列出的已交付能力外，命令、数据类型和接口均需要按第 21 至 23 节的路线逐项实现后才能进入完成定义。

## 3. 内部模块职责

### 3.1 Protocol Layer

职责：

- RESP2 兼容
- RESP3 后续单独设计
- Pipeline
- Streaming response
- 命令参数解析
- 最大请求体限制
- 协议错误处理

AI 相关命令建议使用标准 Redis 命令组合实现。对于 Context、Memory、Eval 等能力，增加以 `AI.` 开头的扩展命令。

### 3.2 Command Router

职责：

- 命令注册
- 参数校验
- 权限级别校验
- 命令超时
- 读写类型标记
- 是否支持 Pipeline
- 是否允许多 Key
- 命令统计

命令元数据：

```rust
struct CommandMeta {
    name: &'static str,
    read_only: bool,
    atomic: bool,
    max_args: usize,
    timeout_ms: u64,
    cost_class: CostClass,
}
```

### 3.3 Namespace Manager

所有 AI 数据必须有 Namespace。

```text
ai:{tenant}:{agent}:{session}:{resource}:{version}
```

Namespace 由 Rudis 内核解析和校验，而不是完全依赖客户端自觉拼接。

Namespace 字段：

- tenant
- application
- agent
- actor
- session
- resource
- version

禁止跨 Namespace 读取和删除。管理命令可以显式授权跨 Namespace 操作。

### 3.4 Context Engine

Context Engine 是 Rudis 的核心差异化模块。

职责：

- 上下文消息写入
- 最近窗口读取
- Token 预算计算
- 消息重要性排序
- 摘要替换
- 证据 ID 保留
- 上下文版本控制
- 上下文新鲜度判断

### 3.5 Agent Primitives

提供 Agent 通用原子能力：

- CAS
- Lease
- Idempotency
- Rate Limit
- Fence Token
- Run State
- Cancellation Flag

### 3.6 Cache Engine

缓存分成四类：

- Exact Cache
- Semantic Candidate Cache
- Retrieval Cache
- Model Result Cache

Rudis MVP 负责存储和失效，不负责生成 embedding。

### 3.7 Eval Cost SLS Engine

Eval、Cost、SLS 作为 Rudis 的内建事件和指标系统存在。

职责：

- 记录 Agent Run
- 记录命令延迟
- 记录 Token 使用
- 记录模型成本
- 记录缓存节省
- 记录质量信号
- 提供聚合查询
- 提供 Prometheus 指标

## 4. AI 数据类型

Rudis 需要在内部增加明确的数据类型，而不是把所有内容都作为普通 String。

```rust
enum AiValue {
    Session(SessionValue),
    Message(MessageValue),
    Memory(MemoryValue),
    Summary(SummaryValue),
    CacheEntry(CacheEntryValue),
    Lease(LeaseValue),
    Idempotency(IdempotencyValue),
    RunState(RunStateValue),
    EvalEvent(EvalEventValue),
    CostEvent(CostEventValue),
}
```

### 4.1 MessageValue

```json
{
  "message_id": "msg_001",
  "role": "user",
  "content": "客户最近关注价格",
  "token_count": 8,
  "importance": 0.92,
  "created_at": "2026-12-26T10:00:00Z",
  "source": "wecom",
  "evidence_ids": ["msg_001"],
  "metadata": {}
}
```

### 4.2 MemoryValue

```json
{
  "memory_id": "mem_001",
  "memory_type": "fact",
  "content": "客户关注价格",
  "importance": 0.91,
  "confidence": 0.88,
  "token_count": 6,
  "evidence_ids": ["msg_001"],
  "created_at": "2026-12-26T10:00:00Z",
  "expires_at": null
}
```

### 4.3 SummaryValue

```json
{
  "summary_id": "sum_001",
  "content": "客户已表达购买兴趣，目前关注价格和方案差异",
  "token_count": 18,
  "covered_message_ids": ["msg_001", "msg_009"],
  "summary_version": 3,
  "created_at": "2026-12-26T10:00:00Z"
}
```

### 4.4 CacheEntryValue

```json
{
  "cache_key": "hash_001",
  "result": {},
  "model": "qwen3.5-4b",
  "prompt_version": "prompt_12:v5",
  "policy_version": "policy:v3",
  "input_tokens": 1200,
  "output_tokens": 210,
  "cost": 0.0021,
  "quality_score": 0.84,
  "created_at": "2026-12-26T10:00:00Z",
  "expires_at": "2026-12-26T10:05:00Z"
}
```

## 5. Key 规范

### 5.1 标准 Key

```text
ai:{tenant}:{application}:{agent}:{actor}:{session}:{resource}:{version}
```

示例：

```text
ai:shuyan:customer_copilot:copilot:employee_001:sess_001:messages:v1
ai:shuyan:customer_copilot:copilot:employee_001:sess_001:memory:v1
ai:shuyan:customer_copilot:copilot:employee_001:sess_001:summary:v1
ai:shuyan:customer_copilot:copilot:employee_001:sess_001:run:v1
ai:shuyan:customer_copilot:copilot:employee_001:customer_001:profile:v1
```

### 5.2 系统 Key

```text
__ai__:run:{run_id}
__ai__:lease:{resource}
__ai__:idempotency:{request_id}
__ai__:eval:{run_id}
__ai__:cost:{run_id}
__ai__:metrics:{metric_name}
```

系统 Key 不允许普通业务命令覆盖。

## 6. Context 命令

### 6.1 `AI.MSG.ADD`

向会话追加一条消息。

```text
AI.MSG.ADD session_key message_id role content token_count importance ttl
```

返回：

```text
{message_id, sequence, total_tokens}
```

要求：

- message_id 幂等
- 自动维护 sequence
- 自动更新 token_count
- 支持 TTL
- 支持 evidence_ids 和 metadata

### 6.2 `AI.MSG.WINDOW`

按 Token 预算读取上下文窗口。

```text
AI.MSG.WINDOW session_key max_tokens strategy
```

策略：

- `recent`
- `importance_recent`
- `evidence_first`
- `summary_recent`

返回：

```json
{
  "messages": [],
  "token_count": 1024,
  "truncated": false,
  "evidence_ids": [],
  "summary_version": 3
}
```

### 6.3 `AI.MEMORY.PUT`

```text
AI.MEMORY.PUT memory_key memory_id memory_type content importance confidence token_count ttl
```

### 6.4 `AI.MEMORY.GET`

```text
AI.MEMORY.GET memory_key max_items min_confidence
```

### 6.5 `AI.SUMMARY.SET`

```text
AI.SUMMARY.SET session_key summary_id content token_count covered_ids version ttl
```

版本较低的摘要不得覆盖高版本摘要。

### 6.6 `AI.CONTEXT.BUILD`

在 Rudis 内部按优先级构建上下文。

```text
AI.CONTEXT.BUILD session_key max_tokens include memory summary strategy
```

返回：

```json
{
  "context": [],
  "token_count": 1820,
  "selected_count": 19,
  "dropped_count": 6,
  "evidence_ids": [],
  "freshness_seconds": 3
}
```

## 7. Agent 原子命令

### 7.1 CAS

```text
AI.CAS key expected_version new_value ttl
```

用途：

- 防止旧 Agent Run 覆盖新结果
- 防止旧画像覆盖新画像
- 保证推荐结果按 watermark 更新

返回：

```text
1  # 成功
0  # 版本不匹配
```

### 7.2 Lease

```text
AI.LEASE.ACQUIRE resource owner ttl
AI.LEASE.RENEW resource owner token ttl
AI.LEASE.RELEASE resource owner token
```

Lease Value：

```json
{
  "owner": "run_001",
  "fence_token": 41,
  "acquired_at": "2026-12-26T10:00:00Z",
  "expires_at": "2026-12-26T10:00:30Z"
}
```

### 7.3 Idempotency

```text
AI.IDEMPOTENCY.START request_id fingerprint ttl
AI.IDEMPOTENCY.COMPLETE request_id result_hash ttl
AI.IDEMPOTENCY.GET request_id
```

重复请求必须返回第一次请求的状态，不得重复执行。

### 7.4 Rate Limit

```text
AI.RATE_LIMIT.CHECK subject window limit cost
```

支持：

- Fixed Window
- Sliding Window
- Token Bucket

Token Bucket 进入后续版本评估，Rudis Core MVP 不实现复杂限流。

### 7.5 Run State

```text
AI.RUN.START run_id agent_type ttl
AI.RUN.STATE run_id state metadata
AI.RUN.CANCEL run_id reason
AI.RUN.GET run_id
```

状态：

```text
created → running → waiting_tool → waiting_approval → completed
created → running → failed
created → running → cancelled
```

## 8. AI Cache 命令

### 8.1 Exact Cache

```text
AI.CACHE.SET cache_key result metadata ttl
AI.CACHE.GET cache_key
AI.CACHE.INVALIDATE cache_key reason
```

### 8.2 Model Result Cache

模型结果必须绑定版本：

```text
AI.MODEL.CACHE.SET input_hash prompt_version model policy_version result ttl
AI.MODEL.CACHE.GET input_hash prompt_version model policy_version
```

版本不匹配时必须视为未命中。

### 8.3 Retrieval Cache

```text
AI.RETRIEVAL.CACHE.SET query_hash index_version filters results ttl
AI.RETRIEVAL.CACHE.GET query_hash index_version filters
```

### 8.4 Semantic Candidate Cache

MVP 不在 Rudis 内部生成 embedding。可以保存向量摘要或候选引用：

```json
{
  "embedding_hash": "emb_001",
  "candidate_ids": ["doc_1", "doc_9"],
  "index_version": "kb:v12",
  "filters": {"tenant": "shuyan"},
  "ttl": 600
}
```

后续版本再增加 HNSW 或 DiskANN 插件接口。

## 9. Eval、Cost、SLS 内建设计

### 9.1 Run 记录

```text
AI.RUN.START run_id agent_type tenant prompt_version model
```

保存：

- run_id
- agent_type
- tenant
- prompt_version
- model
- start_time
- deadline
- budget

### 9.2 Event 记录

```text
AI.EVENT.APPEND run_id event_type payload
```

事件类型：

- run.started
- context.read
- context.built
- cache.hit
- cache.miss
- model.started
- model.completed
- tool.started
- tool.completed
- policy.blocked
- output.validated
- run.completed
- run.failed
- feedback.received

事件结构：

```json
{
  "event_id": "evt_001",
  "run_id": "run_001",
  "event_type": "model.completed",
  "timestamp": "2026-12-26T10:00:01Z",
  "latency_ms": 842,
  "input_tokens": 1260,
  "output_tokens": 212,
  "cost": 0.0021,
  "status": "success",
  "payload": {}
}
```

### 9.3 Cost 记录

```text
AI.COST.RECORD run_id component model input_tokens output_tokens unit_price
AI.COST.GET run_id
AI.COST.SUMMARY tenant start_time end_time
```

Rudis 内部实时计算：

```text
model_cost = input_tokens * input_unit_price
            + output_tokens * output_unit_price

run_cost = model_cost + embedding_cost + tool_cost + runtime_cost
```

### 9.4 SLS 记录

```text
AI.SLS.RECORD run_id metric value labels
AI.SLS.GET metric window labels
```

内建指标：

- run_latency_ms
- context_build_latency_ms
- model_latency_ms
- tool_latency_ms
- cache_hit_rate
- retry_count
- error_count
- token_count
- stale_context_count
- cas_conflict_count
- lease_timeout_count

### 9.5 Eval 信号

Rudis 不负责判断复杂语义质量，但负责保存结构化信号：

```text
AI.EVAL.SIGNAL run_id signal_name value source
```

信号示例：

- schema_pass
- citation_count
- safety_pass
- employee_copy
- employee_edit
- employee_reject
- human_score
- judge_score

### 9.6 内建聚合

Rudis 提供窗口聚合：

```text
AI.METRIC.RATE metric window
AI.METRIC.P95 metric window
AI.METRIC.SUM metric window
AI.METRIC.COUNT metric window
```

长期明细可以通过 AOF 或事件导出，但实时看板依赖 Rudis 内部聚合数据。

## 10. 内存管理

### 10.1 AI 数据配额

按 Namespace 分配：

```text
maxmemory
  ├── context_memory
  ├── model_cache
  ├── retrieval_cache
  ├── run_state
  └── eval_event_buffer
```

### 10.2 淘汰优先级

1. 已过期数据
2. 已完成 Run 的 Trace
3. Retrieval Cache
4. Model Result Cache
5. 低重要性 Memory
6. 旧 Summary
7. 活跃 Session Memory
8. 未完成 Run State

未完成 Run State 不得在有可回收数据时被优先淘汰。

### 10.3 大 Key 处理

- 单条消息限制 64 KB
- 单个 Session Memory 限制 2 MB
- 单个 Run Event 限制 1 MB
- 超限时返回明确错误
- 不允许单次命令无限追加消息

## 11. 持久化和恢复

### 11.1 AOF

AOF 必须支持：

- AI 扩展命令重放
- 事件完整性校验
- 半帧检测
- 失败命令停止恢复并保留诊断信息
- AOF Rewrite
- Run State 恢复
- Lease 过期重算

### 11.2 恢复规则

恢复时：

1. 恢复基础 KV
2. 恢复 Session Memory
3. 恢复 Summary
4. 恢复未完成 Run State
5. 丢弃过期 Lease
6. 重新计算指标窗口
7. 清理已过期 Cache

### 11.3 快照

MVP 以 AOF 为主。后续增加：

- Context Snapshot
- Namespace Snapshot
- Eval Buffer Snapshot
- 只读恢复模式

## 12. 线程和并发模型

### 12.1 分片策略

按 Namespace 或 Session Key 做一致性哈希。

- 同一 Session 的消息写入固定分片
- 同一 Run 的状态固定分片
- 跨 Session 查询禁止默认执行
- 多 Key 原子操作只允许同分片

### 12.2 锁策略

- 单 Key CAS 使用分片内原子操作
- Session Window 读取使用读锁
- Summary 更新使用版本比较
- Lease 使用短临界区
- Eval 事件采用批量追加

### 12.3 背压

当事件缓冲达到阈值：

1. 丢弃已完成 Run 的低优先级事件
2. 保留失败、阻断和成本事件
3. 保留所有活动 Run 的状态事件
4. 返回事件缓冲水位

## 13. 安全能力（后续版本设计）

Rudis 自身需要具备：

- AUTH
- ACL
- TLS
- Namespace ACL
- 只读用户
- 管理命令分级
- Key 前缀限制
- 单租户内存配额
- 单租户 QPS 配额
- 审计命令日志

权限示例：

```text
role context_reader
  allow AI.MSG.WINDOW
  allow AI.MEMORY.GET
  allow AI.CACHE.GET

role context_writer
  allow AI.MSG.ADD
  allow AI.MEMORY.PUT
  allow AI.CACHE.SET

role admin
  allow AI.METRIC.*
  allow AI.NAMESPACE.*
  allow AI.AOF.*
```

## 14. 监控接口（目标设计）

### 14.1 Prometheus

```text
rudis_ai_commands_total
rudis_ai_command_latency_seconds
rudis_ai_context_tokens_total
rudis_ai_context_truncated_total
rudis_ai_cache_hits_total
rudis_ai_cache_misses_total
rudis_ai_run_total
rudis_ai_run_failed_total
rudis_ai_model_tokens_total
rudis_ai_cost_total
rudis_ai_eval_signal_total
rudis_ai_lease_timeout_total
rudis_ai_cas_conflict_total
rudis_ai_namespace_memory_bytes
rudis_ai_event_buffer_bytes
```

### 14.2 Admin API

```text
GET /api/ai/overview
GET /api/ai/namespaces
GET /api/ai/runs/{run_id}
GET /api/ai/metrics
GET /api/ai/hotkeys
GET /api/ai/memory
POST /api/ai/cache/invalidate
```

管理 API 只监听 loopback 或内网地址。

## 15. MVP 功能边界（目标设计，非当前实现）

### P0

- Namespace
- AI.MSG.ADD
- AI.MSG.WINDOW
- AI.MEMORY.PUT/GET
- AI.SUMMARY.SET
- AI.CONTEXT.BUILD
- AI.CAS
- AI.LEASE
- AI.IDEMPOTENCY
- AI.RUN 状态
- TTL 和 AOF
- 基础 Prometheus 指标
- 基础 Cost 记录
- 基础 SLS 记录

### P1

- Model Result Cache
- Retrieval Cache
- Token Bucket
- Event Buffer
- Eval Signal
- P95 聚合
- Namespace 配额
- Admin UI

### P2

- RESP3
- Vector Index Plugin
- HNSW
- Disk-backed Context
- 多节点复制
- 分片迁移
- Context Snapshot
- 只读副本

## 16. MVP 开发计划（原始目标计划，执行以第 23 节为准）

### 第 1 周，内核基础

- Command Router 扩展机制
- AI Key Parser
- Namespace 数据结构
- AI Value 类型
- RESP2 命令注册
- 单元测试框架

验收：

- 能注册和执行 AI 命令
- Namespace 解析和隔离测试通过
- 普通 Redis 命令行为不受影响

### 第 2 周，Context Engine

- Message Value
- Session Memory
- AI.MSG.ADD
- AI.MSG.WINDOW
- Token 计数接口
- 过期清理

验收：

- 最近窗口读取正确
- Token 超预算时按策略裁剪
- message_id 重复写入不产生重复消息

### 第 3 周，Memory 和 Context Build

- AI.MEMORY.PUT/GET
- Summary Value
- AI.SUMMARY.SET
- AI.CONTEXT.BUILD
- 版本校验
- Evidence ID 保留

验收：

- 摘要版本不能回退
- 证据 ID 不丢失
- Context Build 结果可复现

### 第 4 周，Agent Primitives

- CAS
- Lease
- Fence Token
- Idempotency
- Run State
- Token Bucket

验收：

- 并发 CAS 无脏写
- Lease 过期后旧 owner 无法写入
- 重复 request_id 不重复执行

### 第 5 周，Eval、Cost、SLS

- AI.EVENT.APPEND
- AI.COST.RECORD
- AI.SLS.RECORD
- AI.EVAL.SIGNAL
- Prometheus 指标
- 内存窗口聚合

验收：

- Run 可以完整关联事件、Token、成本和延迟
- 失败和阻断事件不会丢失
- 指标可以按 Namespace 聚合

### 第 6 周，持久化和压力测试

- AI 命令 AOF 重放
- AOF Rewrite
- 崩溃恢复
- 内存淘汰
- 热 Key
- 大 Key
- Pipeline
- 长连接

验收：

- AOF 恢复结果与崩溃前一致
- 过期数据不会恢复为有效数据
- 事件缓冲达到阈值时按优先级背压

## 17. 测试指标（目标值，当前尚未验收）

### 17.1 正确性

- AI 命令单元测试覆盖率不低于 85%
- Namespace 隔离测试通过率 100%
- CAS 并发正确率 100%
- Idempotency 重复执行率 0
- Lease fencing 错误写入率 0
- AOF 恢复一致性 100%

### 17.2 性能

固定环境：8 vCPU、16 GB RAM、SSD。

| 指标 | 目标 |
|---|---:|
| AI.MSG.ADD P95 | ≤ 3 ms |
| AI.MSG.WINDOW P95 | ≤ 5 ms |
| AI.CONTEXT.BUILD P95 | ≤ 10 ms |
| AI.CAS P95 | ≤ 2 ms |
| AI.LEASE.ACQUIRE P95 | ≤ 2 ms |
| AI.EVENT.APPEND P95 | ≤ 3 ms |
| 单节点 Pipeline 吞吐 | ≥ 200,000 ops/s |
| 1,000 个 Session 并发 | 稳定 30 分钟 |
| 1 GB AOF 恢复 | ≤ 60 秒 |

### 17.3 资源

- 单 Session Memory 不超过 2 MB
- 单 Run Event 不超过 1 MB
- 事件缓冲不得无限增长
- 单租户内存配额可配置
- 热 Key 不得阻塞其他分片

## 18. 版本路线

### V0.1 Context Core

- Session Memory
- Context Window
- Summary
- Token Budget
- CAS
- Lease
- Idempotency

### V0.2 Agent Runtime Core

- Run State
- Event Buffer
- Cost Record
- SLS Record
- Eval Signal
- Namespace Quota

### V0.3 AI Cache

- Model Result Cache
- Retrieval Cache
- Cache Version Binding
- Cache Warming
- Hot Key Replication

### V0.4 Storage Extension

- Context Snapshot
- SSD Spill
- AOF Rewrite 优化
- 只读恢复
- 历史 Run 查询

### V1.0 Distributed Runtime

- Replication
- Shard Migration
- Failover
- Multi-node Lease
- Distributed Run Recovery

## 19. 最终设计判断

Rudis 的差异化核心不应该是增加更多普通 Redis 命令，而是提供一组完整的 Agent 原子能力：

```text
Context
+ Memory
+ Token Budget
+ CAS
+ Lease
+ Idempotency
+ Run State
+ Eval Signal
+ Cost Record
+ SLS Metrics
```

Rudis 只有在这些能力都由同一个低延迟内核统一管理时，才真正具备 AI 中间件属性。

## 20. 当前代码差异矩阵

本节把目标设计映射到当前代码，作为后续开发的唯一状态入口。

| 模块 | 当前代码 | 目标补齐方式 |
|---|---|---|
| 协议 | RESP2、Pipeline、阻塞 Stream 读取 | 保持 RESP2 契约，后续单独设计 RESP3 |
| 命令路由 | `src/cmd` 使用集中式分派 | 先抽出命令元数据，再增加扩展命令注册表 |
| 存储 | String、Hash、List、Set、Stream、ZSet、TTL、淘汰 | 复用现有值类型保存版本化编码，逐步加入 Context 原语 |
| 原子写入 | `SETIFEQ`、`DELIFEQ` 字符串比较 | 增加版本 CAS、Lease、Fence 和 Idempotency 的独立语义 |
| 事件 | 轻量 Stream，支持 `XADD`、`XREAD`、`XLEN`、`XRANGE` | 先补 Rudis 内部有界事件缓冲，再评估消费确认模型 |
| 持久化 | AOF、AOF Rewrite、完整 RESP 帧恢复 | 扩展命令必须可重放、可重写并保持失败可诊断 |
| 可观测性 | Admin JSON 指标、Slowlog、源码中的 `/metrics` | 云端验证 Prometheus 端点，再增加 AI 维度指标 |
| 安全 | loopback 管理端，无 AUTH/ACL/TLS | 作为后续安全版本单独设计 |

## 21. 修订后的 Rudis 核心路线

### R0，命令注册与观测基线

- 抽取命令元数据结构，描述读写、原子性、参数范围和成本类别。
- 保持现有普通命令分派行为不变。
- 完成 `/metrics` 的云端编译和管理端回归。
- 把命令计数、错误计数和延迟采集统一到现有 MetricsRegistry。

### R1，Namespace 与资源边界

- 增加只供扩展命令使用的 Namespace 解析器。
- 定义 tenant、application、agent、actor、session、resource、version 的编码规则。
- 约束 AI 扩展命令的 Key 长度、字段数量和单次写入大小。
- 保留普通 Redis 命令当前的 Key 语义，避免无条件改变已有客户端行为。

R1 默认资源上限为 128 个扩展参数、单参数 512 KiB、单次扩展请求 1 MiB、未来写扩展单次载荷 1 MiB。`__ai__` 作为 Rudis 系统键前缀，只允许显式声明 `SystemKey(index)` 的扩展命令使用；普通命令、`KEYS`、`SCAN` 和管理端 Key 编辑器都会拒绝或隐藏该空间。

### R2，Context 原语

- 先实现 bounded message append/read。
- 保存稳定编码的 token 总数、消息序号和 evidence ID 元数据。
- 增加 summary 版本比较和有限大小的 Session Window 读取。
- 先支持 `recent` 和 `summary_recent` 两种策略，复杂重要性排序后置。

当前实现将上述原语作为 Rudis 内置命令交付。`AI.MSG.ADD` 提供幂等消息追加和 TTL，`AI.MSG.WINDOW` 提供两种有界读取策略，`AI.SUMMARY.SET` 提供单调版本更新。Context 使用稳定二进制编码并受 Namespace 资源上限约束，AOF 将 TTL 规范化为绝对时间，Rewrite 使用内部恢复命令写回系统键。

### R3，Agent 原子原语

- 复用现有单键 CAS 的原子写入路径，补充版本字段语义。
- 已交付单机 Lease、Fence Token 及其 AOF Rewrite 恢复语义。
- 已交付单机 Idempotency，要求正 TTL 并保留首次 fingerprint/result。
- 已交付单机 Run State 状态机，包含状态迁移、取消和 AOF Rewrite 恢复语义。
- 为每个状态转换定义过期、重试、重复请求和 AOF 语义。
- AOF 冷启动提供重放帧数、有效字节、尾部修复字节数和耗时诊断，长日志与大 Key 恢复通过云端集成测试测量。
- AOF 文件校验区分完整文件、EOF 不完整尾帧和协议损坏，备份通过同步临时文件后原子替换目标文件。
- R4 基线测试覆盖 SET、GET、ZSet、Stream、1 MiB 大 Key 和 20,000 次持续写入后的恢复一致性，指标通过云端 CI 发布。
- R4 稳定性测试覆盖连接 churn、阻塞读取、AOF `everysec` 和 Rewrite 并发写入，指标通过云端 CI 发布。
- 发布二进制测试对 P99 延迟执行阈值回归，并运行 45 秒 soak 后验证 AOF 重启恢复。
- 发布二进制 resilience 测试运行至少 1 小时，覆盖 malformed RESP、强制终止、AOF 不完整尾帧修复、资源泄漏曲线和异常恢复。

### R4，事件、成本和 SLS

- 增加 Rudis 内部有界事件记录和优先级背压。
- 记录命令延迟、Token 数量、成本字段和结构化质量信号。
- 先提供计数、求和和窗口平均值，P95 聚合在数据量和内存边界明确后实现。

### R5，恢复、资源和性能

- 连接数和并发任务使用有界信号量，超限返回明确 RESP2 错误并发布拒绝计数。
- Namespace 资源统计使用固定容量表和有界扫描，记录键数与估算内存。
- 内部事件使用固定容量 FIFO，丢弃最旧事件并记录 dropped 计数。
- AOF checkpoint 在 flush 和 sync 后记录文件大小与帧数，并通过有界扫描修复截断尾部。
- 恢复状态诊断暴露 checkpoint、replay、尾部修复和 rewrite 状态，管理面与 Prometheus 保持一致。
- 异常重启在 checkpoint 后中止写入任务，再通过 replay 校验数据一致性。
- 补齐扩展命令 AOF 重放、Rewrite 和恢复一致性。
- 增加 Namespace 级内存统计和可配置资源上限。
- 在固定硬件上测量 Context 原语、AOF 恢复、大 Key、热 Key 和长连接稳定性。
- RESP3、安全、复制和多节点能力单独进入评估版本。

## 22. 第一批落地契约

第一批只承诺以下 Rudis 内核行为：

1. 扩展命令可以注册、解析、统计并返回标准 RESP2 响应。
2. 扩展命令使用带长度限制和保留字段规则的 Namespace Key。
3. Message 采用稳定编码保存消息内容、序号、token 总数和证据 ID。
4. Session Window 只在有界数据集内读取，不允许无上限扫描。
5. Summary 写入使用单调版本比较，旧版本不得覆盖新版本。
6. 所有扩展写命令都必须定义 TTL、AOF、Rewrite、恢复和错误语义。
7. Rudis 不负责 tokenizer、模型调用、语义排序或外部业务事实。

R0 的扩展注册器先接受只读扩展命令。写扩展命令必须先提供 AOF Replay 和 Rewrite 契约，避免命令执行成功后无法恢复。

这组契约完成后，再决定是否增加更多 AI 数据类型和更复杂的上下文策略。这样可以让每一步都落在现有 Rudis 的分片、TTL、AOF、Stream 和指标基础上。

## 23. Rudis Core MVP 修订执行版

### P0，必须先完成

- Namespace parser 和 validator
- AI 扩展命令注册机制
- 有界消息追加与读取
- Summary 版本比较
- 通用 CAS、Lease、Fence Token 和 Idempotency 存储原语
- 扩展命令的 AOF Replay 和 Rewrite
- Prometheus `/metrics` 云端验证

### P1，完成核心运行时后再加入

- Token 总量元数据
- `recent` 和 `summary_recent` 窗口策略
- Run State
- 有界事件缓冲
- Cost 计数和 SLS 计数
- Namespace 级内存统计

### P2，单独进入后续版本

- Token Bucket 和复杂限流
- AUTH、ACL、TLS
- RESP3
- Snapshot
- 复制、迁移、故障切换和多节点租约
- 向量索引和磁盘扩展

### 修订后的六个开发阶段

| 阶段 | 主要交付 | 通过条件 |
|---|---|---|
| R0 | 命令元数据、扩展注册、指标端点 | 普通命令回归通过，`/metrics` 可采集 |
| R1 | Namespace 解析、保留 Key、资源上限 | 非法 Namespace 和超限请求稳定返回错误 |
| R2 | Message、Session Window、Summary CAS | 有界读取、重复消息和版本回退行为正确 |
| R3 | CAS、Lease、Fence、Idempotency、Run State | 并发写入、过期、重复请求和旧 token 写入均有确定结果 |
| R4 | Event Buffer、Cost、SLS、Namespace 统计 | 背压有界，计数和恢复语义可验证 |
| R5 | AOF、Rewrite、恢复和性能基线 | 扩展命令可恢复，固定环境指标可重复采集 |

每个阶段都必须同时补齐命令契约、错误语义、AOF 语义、资源上限和云端 CI 验收。没有这些内容的实现不能进入下一阶段。
