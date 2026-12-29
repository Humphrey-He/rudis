# Rudis R5 复制日志与恢复协议设计

## 1. 目标和边界

本阶段定义 Rudis 自身的复制日志、节点身份、故障检测和恢复协议。协议原语先以可测试的内存模型落地，服务于单机 AOF、未来的主从复制和故障恢复。

当前阶段不实现网络复制、自动选主、跨节点传输或集群调度。Rudis 仍然是单机 RESP2 服务。协议中的节点和集群字段用于校验、诊断和后续兼容性，不能被解释为已经提供高可用集群能力。

## 2. 节点身份

`NodeIdentity` 由三个字段组成。

| 字段 | 语义 |
| --- | --- |
| `cluster_id` | 集群作用域。不同集群的日志不能互相应用。 |
| `node_id` | 节点的稳定 128 位标识。节点重启后保持不变。 |
| `incarnation` | 进程世代号。每次启动递增，用于拒绝旧进程发出的心跳和日志确认。 |

身份校验要求如下。

- `cluster_id` 和 `node_id` 不能为全零。
- 同一 `cluster_id` 内的 `node_id` 必须唯一。
- 收到更高 `incarnation` 时更新节点观察状态，收到更低世代号时视为过期消息。
- 日志条目的 `leader_id` 必须与当前任期的领导身份一致。

节点身份不会从网络地址推导。地址可以变化，身份不能因为地址变化而重置。

## 3. 复制日志

复制日志条目包含以下字段。

| 字段 | 语义 |
| --- | --- |
| `term` | 领导任期，从 1 开始单调递增。 |
| `index` | 集群日志位置，从 1 开始连续递增。 |
| `leader_id` | 产生该条目的节点身份。 |
| `kind` | 命令、checkpoint 或恢复屏障。 |
| `payload` | RESP 或内部恢复记录的二进制内容，使用 `Bytes` 保持零拷贝边界。 |
| `checksum` | 对固定字段和 payload 计算的稳定校验值。 |

日志实现只接受连续位置。追加条目的 `index` 必须等于当前末尾加一，任期不能回退，校验值必须匹配。重复位置只有在完整条目相同的情况下才是幂等操作，内容不同则报告分叉。

日志状态至少包含 `last_index`、`last_term`、`commit_index` 和 `applied_index`。

- `commit_index` 只能前进，表示已经满足持久化和复制确认条件的位置。
- `applied_index` 只能前进，表示已经应用到 Rudis 数据状态的位置。
- `applied_index` 不得超过 `commit_index`。
- checkpoint 记录一个已持久化的日志位置，恢复时先验证 checkpoint，再应用其后的连续条目。

## 4. 故障检测

故障检测器以心跳观察为输入，不直接执行选主。每次心跳携带节点身份、世代号、任期、最后日志位置和 checkpoint 位置。

节点状态转换如下。

```text
Alive --超过 suspect_timeout--> Suspect
Suspect --超过 down_timeout--> Down
Suspect --收到有效新心跳--> Alive
Down --收到更高 incarnation 的心跳--> Alive
```

有效心跳必须通过身份、集群、世代号和日志任期检查。旧世代号和跨集群消息只记录诊断，不改变状态。故障检测器的时间输入由调用方提供，便于测试和避免在协议层隐式读取系统时钟。

R5 不把 `Down` 自动转换为新 Leader。自动选主需要单独定义多数派、任期投票、脑裂隔离和持久化顺序。

## 5. 恢复协议

恢复分为六个阶段。

1. `Discover` 读取本地节点身份、最后 checkpoint 和日志尾部。
2. `Validate` 校验集群身份、任期、连续位置和 checksum。
3. `Plan` 比较 checkpoint、commit index 和日志尾部，生成恢复计划。
4. `Apply` 按连续 index 应用缺失条目，遇到分叉先截断未提交后缀。
5. `Verify` 重新检查 checksum、`applied_index` 和数据状态摘要。
6. `Ready` 或 `Degraded` 表示恢复结果。无法证明连续性或超过 RPO 上限时进入 `Degraded`。

恢复计划只允许三种结果。相同日志位置但任期或 checkpoint checksum 不一致时判定为分叉，不能直接应用后缀。

| 结果 | 条件 |
| --- | --- |
| `Noop` | checkpoint 和日志位置完全一致。 |
| `ApplySuffix` | 本地 checkpoint 有效，远端或 AOF 提供连续的缺失后缀。 |
| `Reject` | 集群或身份不匹配，任期回退，日志分叉无法裁剪，或缺口超过策略上限。 |

RPO 以允许丢失的已提交日志条目数表示，默认值为 0。RTO 由恢复调用方测量从 `Discover` 到 `Ready` 的耗时，协议只保留目标和实际耗时字段，不在热路径内读取时钟。

## 6. 当前实现和验收

R5 本阶段交付纯协议原语和诊断测试。

- 节点身份校验和世代号更新可单元测试。
- 日志追加、重复位置、分叉、checksum 和连续性可单元测试。
- 故障检测器的 `Alive`、`Suspect`、`Down` 转换可用显式时间测试。
- 恢复计划可验证 `Noop`、`ApplySuffix` 和 `Reject` 三种结果。
- `RecoveryProtocol` 通过显式 RPO 上限和 RTO 目标构造计划，分叉位置由 term 或 checksum 校验拒绝。
- CI 发布 `R5_REPLICATION_LOG`、`R5_NODE_IDENTITY`、`R5_FAILURE_DETECTOR` 和 `R5_RECOVERY_PROTOCOL` 四类诊断。

网络传输、自动选主、跨节点仲裁和真正的复制数据流留到后续阶段。任何扩展都必须保持日志连续性、身份世代和恢复状态机的约束。
