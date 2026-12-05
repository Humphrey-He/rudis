# Rudis 开发手册

## 项目目标与当前边界

Rudis 使用 Rust 构建面向单机的内存数据服务，当前重点是分片并行、RESP2 零拷贝解析、Pipeline 批量 I/O、低开销指标和单二进制管理面板。版本 1.0 标记当前工程基线，不代表完整复刻 Redis。

当前 package 版本为 `2.1.0`，线上构建为 `82144f985f00`。该构建在 go-redis/v9 RESP2、KV/TTL、轻量 Stream、异步 `BGREWRITEAOF`、兼容验收矩阵和构建元数据基础上，增加 ZSet 双索引和单 Key 原子 `DELIFEQ` / `SETIFEQ`。Rust 质量门禁、真实 Go 客户端与云端 smoke 已通过 GitHub Actions。能力状态与验证结果见 `docs/progress.html`，当前部署与恢复边界见 [部署回执](releases/build-82144f985f00.md)。原 `2.1.0` tag 的历史范围见 `releases/2.1.0.md`。

## 架构入口

- `src/protocol/` 定义 Frame、RESP2 Parser 与编码器。Parser 对 payload 使用 `Bytes` 切片，输入不完整时保留原 buffer。
- `src/server/` 管理 TCP、Pipeline、连接生命周期和优雅停机。每次读取后解析全部完整帧，并批量写回响应。
- `src/storage/` 管理分片、数据结构、TTL、过期清理、扫描游标和 maxmemory。
- `src/cmd/` 实现命令解析与分派。命令错误编码为 RESP Error，允许连接继续处理后续帧。
- `src/persistence/` 管理异步 AOF writer 和启动重放。AOF `always` 在响应前等待同步完成。
- AOF 重写使用临时 RESP 文件、逐分片快照、首次写入时的 key 基线和有序增量缓冲，最后在写入屏障下 fsync 并原子替换正式文件。磁盘 I/O 和 `.await` 不在分片锁内执行。
- 重写增量缓冲默认限制为 64 MiB，可用 `--aof-rewrite-buffer-limit-bytes` 调整。达到上限时取消本次重写并清理临时文件，旧 AOF 保持有效，普通写入继续。
- `--aof-rewrite-auto-growth-multiplier N` 可选启用增长触发，`N` 必须大于 1。默认关闭，最小文件尺寸由 `--aof-rewrite-auto-min-size-bytes` 控制，默认 64 MiB。手动触发入口为 RESP `BGREWRITEAOF` 和 Admin `POST /api/aof/rewrite`。
- `src/metrics/` 管理原子统计与定长 slowlog。
- `src/admin/` 和 `web/` 提供独立管理端口 `127.0.0.1:18084` 的 API 和静态 UI。
- `tests/` 是集成与边界测试目录。
- `tests/compat_goredis/` 是独立的 Go `go-redis/v9` 跨语言兼容测试模块，验证真实 RESP2 客户端握手和 Stream 读写。
- `benches/` 由用户维护，Agent 不得创建、编辑、删除或格式化其中内容。Agent 可以查看既有基准，在云端运行并报告结果。

跨模块改动先确认 `src/lib.rs`、`protocol::Frame`、`CommandExecutor`、存储 API 或 metrics 类型的公共契约。子 Agent 只修改 `AGENTS.md` 分配的目录。

## 性能与正确性约束

1. RESP 热路径优先使用 `Bytes` / `BytesMut`，避免将任意 payload 转成 `String` 或重复构造 `Vec<u8>`。
2. 内存存储按 key 分片，锁只覆盖同步的短区段，绝不跨 `.await` 持锁。
3. Pipeline 保持批量解析和批量响应写入。
4. 业务错误返回 RESP Error 并保持连接，协议破坏或 I/O 错误关闭连接。
5. 过期清理、扫描和集合操作不得引入无界的全局停顿。提出大 key 分批处理改动时，先保留 Redis 可见语义并用可复现测试验证。
6. 性能结论必须带运行环境、提交、命令参数和延迟/吞吐读数。CI smoke 值用于回归参考，不替代固定硬件上的稳定基准。当前 TCP 层会在空 buffer 容量超过 64 KiB 时归还峰值分配；多键 DEL 会先完成分片内移除，释放写锁后再析构条目。
7. 默认管理 listener 仅绑定 loopback。任何扩大管理端口暴露范围的设计需要先完成认证与威胁模型评审。

## 修改与验证流程

1. 查阅根目录 `AGENTS.md`、当前接口和相关测试，再把工作拆成目录边界明确的任务。
2. 子 Agent 每次只处理职责范围内的文件。`benches/` 始终由用户维护。
3. 修改管理 UI 或其 Rust embedding 后，由云端 CI 在 `web/` 运行 `npm ci` 和 `npm run build`。
4. 提交后由云端 CI 执行以下质量门禁，不在本机运行。

~~~sh
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test --all-targets
~~~

5. 确认 CI 中 `ci` 和 `benchmark-smoke` 成功。热点变更只在云端 CI 或专用云测试主机使用既有 Criterion 或 `redis-benchmark` 命令验证，不在 `benches/` 添加或改写 benchmark。
6. 审查锁作用域、分配、克隆、慢路径清理对尾延迟的影响，以及 AOF 顺序和故障恢复语义。
7. 每个里程碑更新 README、开发手册和进度页。里程碑代码及文档通过 CI 后再创建对应 tag 并推送。

### 云端测试要求

所有测试与项目验证都必须在 GitHub Actions 等云端 CI 或专用云测试主机执行。本机不得运行 `cargo test`、`cargo clippy`、Criterion、`redis-benchmark`、负载/压力测试、批量数据读写或 I/O 测试。前端安装/构建、Rust 构建与质量门禁也由云端 CI 执行。本机仅用于编辑、只读检查和 Git 操作。若云端验证失败，按云端日志修复并重新推送验证。

## 1.0 基线记录

- 1.0 tag 提交 `1884f92` 的 GitHub Actions run `46846484430`（2026-12-02）中，`-P 1` SET/GET 为 53,163 / 52,882 ops/s，p50 为 0.503 / 0.511 ms；`-P 16` SET/GET 为 857,633 / 857,633 ops/s，p50 为 0.503 / 0.495 ms。
- GitHub hosted runner 硬件未固定。该结果仅作 smoke 观察值，不作为性能提升归因或固定机器 SLA。
- 同一提交通过前端构建、fmt、Clippy、`cargo test --all-targets`、Release 构建与 benchmark-smoke。

## 存储与持久化首轮收敛

- 提交 `18ce9a1` 完成 AOF 不完整尾帧修复、分片过期索引与限额清理、Slowlog 上下文和命令统计，以及 Python 负载辅助工具。
- 云端 Linux 容器验证 `cargo test --all-targets` 通过，61 个 library tests、25 个集成/示例 tests 通过，六个 Criterion smoke case 成功；Python workload helper 为 14/14 通过。
- GitHub Actions run `46860575406` 对应提交 `18ce9a1`，前端构建、fmt、Clippy、全目标测试、Release 构建和 benchmark-smoke 均通过。
- Azure hosted Ubuntu 26.04 benchmark-smoke：`-P 1`、100k 请求、50 clients，SET 53,219.80 / GET 52,603.89 ops/s，p50 为 0.503 / 0.503 ms；`-P 16`、500k 请求、50 clients，SET 856,164.38 / GET 877,193.00 ops/s，p50 为 0.511 / 0.479 ms。
- Runner 型号和 CPU 拓扑未固定，数字只用于冒烟检查。云主机临时副本的 Rust 测试通过，直接 SSH 压测因连接被远端重置未完成。当时的线上 6379/8080 服务持续运行且未被测试占用。
- 主线代码基线 `16ac54c` 与云端验证规则提交 `183a563` 的 GitHub Actions run `46901104357` 全绿，包含前端构建、fmt、Clippy、全目标测试、Release 构建和 benchmark-smoke。该轮 `-P 1` SET/GET 为 53,879.31 / 52,603.89 ops/s（p50 0.503 / 0.503 ms），`-P 16` 为 863,557.88 / 884,955.75 ops/s（p50 0.511 / 0.479 ms）。
- 2026-12-02 线上只读核验显示 `rudis.service` 正常运行，RESP PING 返回 PONG。线上二进制版本为 `1.0.0`，SHA-256 为 `a865def620aa219ae7c141ce1bea934b91755133109196797d1d8a2429d91d76`，未嵌入 Git 提交号；本地 `main` 与 `origin/main` 同步，但部署提交一致性无法确认。

## 2.0 Go 接入与轻量事件总线开发

- 开发分支从 2026-12-03 已同步的 `origin/main`（提交 `5343ac3`，tag `1.0.1`）创建，分支名为 `feat/stream-event-bus-and-goredis-compat`。
- 目标包括 go-redis/v9 RESP2 握手、缓存/锁/TTL 常用命令、带有界裁剪的轻量 Stream、异步 `XREAD BLOCK`、确定性 AOF Entry ID 回放和接入契约文档。
- Go 兼容测试使用官方 `github.com/redis/go-redis/v9`，通过 GitHub Actions 编译 Release 二进制并启动本地回环实例。Stream 并发与 KV 性能验证只在云端 CI 或云测试机运行。
- 提交 `95debe5` 于 2026-12-03 通过 GitHub Actions run `47023207690` 的 `ci` 与 `benchmark-smoke`。前端构建、fmt、Clippy、121 项 Rust 测试、Release 构建与 5 项官方 go-redis/v9 客户端测试通过。交付 PR 为 `https://github.com/Humphrey-He/rudis/pull/1`，当前等待审查。
- 同一 hosted runner 交替测量三轮。管理面开启时，`-P 1` SET/GET 中位吞吐为 69,881.20/69,832.40 ops/s，p50 均为 0.391 ms、p99 均为 0.455 ms；`-P 16` 为 1,089,324.62/1,149,425.25 ops/s，p50 为 0.391/0.359 ms、p99 为 0.687/0.495 ms。管理面关闭时，对应吞吐为 70,372.98/71,942.45 与 1,091,703.00/1,136,363.62 ops/s。P1 SET/GET 开启相对关闭变化为 -0.70%/-2.93%，P16 为 -0.22%/+1.15%。
- Go 并发 Stream 基准的 XADD 为 62,271 ns/op、880 B/op、13 allocs/op，历史单条 XREAD 为 16,378 ns/op、1,080 B/op、20 allocs/op。分配数包含 Go 客户端开销。并发阻塞读取、超时和断连用例通过。固定硬件上的主线前后对照与长时间内存稳定性测试仍待后续验证。
- 契约和限制见 `docs/contracts/distillflow-event-bus.md`。消费者组、Lua、事务、RESP3、复制和 Cluster 不属于本阶段范围。

## 2.1 AOF 重写与构建来源追溯

- PR #5 将兼容性验收、异步 `BGREWRITEAOF` 和来源元数据集成到 main。其合并提交 `f063874` 的 GitHub Actions run `47129485040` 中 `ci`、`linux-release`、`benchmark-smoke` 均通过。
- 云端覆盖 Rust 全目标测试、fmt/Clippy、官方 go-redis/v9、真实客户端兼容矩阵、并发 Stream smoke 与 Linux 发布产物验真。BGREWRITEAOF 并发写入、重写替换和 AOF 恢复集成测试通过。
- 同一 hosted runner 的 admin-enabled median QPS 为 `-P 1` SET/GET 53,418.80/52,192.07、`-P 16` 856,164.38/884,955.75；Stream XADD/XREAD 分别为 89,558/26,996 ns/op。runner 不固定，数据只作 smoke 观察。
- 版本化发布将 Cargo package、README 和 tag 一致设为 `2.1.0`，并在 tag 对应的 Actions artifact 中核对完整 commit、dirty 状态及 SHA-256。发布与部署记录见 `docs/releases/2.1.0.md`。

## 管理端口迁移记录

- 提交 `a86c4d4` 将默认管理 listener、README、WebUI 代理、负载工具和探测测试统一到 `127.0.0.1:18084`，RESP 继续使用 `127.0.0.1:6379`。远端先确认 `18084` 空闲，随后只修改 Rudis systemd unit 并重启 Rudis，未更换线上二进制。
- GitHub Actions run `46915107928` 通过 Python 单测、前端构建、Rust fmt、Clippy、全目标测试、Release 构建和 benchmark-smoke。Azure hosted Ubuntu 26.04 的 `-P 1`（100k 请求、50 clients）SET/GET 为 `108,342.37 / 109,769.48 ops/s`，p50 为 `0.239 / 0.239 ms`。`-P 16`（500k 请求、50 clients）SET/GET 为 `1,182,033.12 / 1,479,290.00 ops/s`，p50 为 `0.663 / 0.319 ms`。Hosted runner 未固定，读数只作 smoke 参考。
- 2026-12-02 23:33 CST 远端复核显示管理首页与 `/api/metrics` 均返回 HTTP 200，RESP PING 返回 PONG，`127.0.0.1:8080` 连接被拒绝。进程仅使用新端口 `18084`，仍绑定 loopback。

## 管理 listener 开销初测

- 提交 `4628ce5` 的 GitHub Actions run `46926980181` 于 2026-12-02 16:36 UTC 通过 `ci` 与 `benchmark-smoke`，涵盖 Python 单测、前端构建、fmt、Clippy、全目标测试、Release 构建和云端 benchmark。
- 同一 hosted runner 交替执行三轮管理 listener 开启/关闭对照。`-P 1` SET/GET 中位 QPS 为关闭 55,679/57,670、开启 56,180/53,937；`-P 16` 为关闭 843,170/892,857、开启 844,595/886,525。各组读数同时记录 p50/p99，且 runner 型号和负载状态不可固定。
- `-P 1` GET 与 `-P 16` GET 的变化方向不同，当前数据不足以判断稳定的管理面开销。后续若需要性能结论，应在固定云主机重复测试并记录离散度；本轮仅作 CI smoke 观察。

## 2.1.0 发布与生产部署回执

- 2026-12-04，tag `2.1.0` 的 clean commit `61086116f969253e28e0432cb388882c0a3efacc` 完成生产部署。Actions run `47162088282` 的 `ci`、`linux-release` 和 `benchmark-smoke` 全绿，运行时来源与 release manifest、二进制 SHA-256 一致。
- 按用户明确授权清理 Rudis 全部生产键值和 AOF，释放约 4.94 GB 十进制 AOF 文件空间。切换后 64 个分片为零键，管理 API 显示 AOF 文件大小为 0，文件系统可用空间由约 6.8G 升至 12G。详细结果、健康检查与 benchmark-smoke 数据见 `docs/releases/2.1.0.md`。

## 单机基线维护版本

- Rudis 单机 RESP2 子集的维护版本号更新为 `1.0.1`，包含当前主线的存储恢复加固、管理端口收敛和云端验证记录。
- 该版本沿用 `1.0` 的兼容性边界，不承诺 RESP3、Redis 全命令兼容、复制或 Cluster。

## Release 记录规则

### 编译期与运行时来源核对

- `build.rs` 使用标准库完成 Git/dirty/UTC 时间/profile/target 注入，无运行时 Git 命令、时钟查询或新依赖。普通仓库与 worktree 的 HEAD、logs/HEAD、index 和已跟踪源码变更会刷新构建元数据。无 Git 时 SHA 为 `unknown`，状态保守标记为 dirty，允许源码包构建但不能通过发布验真。
- `src/lib.rs` 的 `BUILD_INFO`、`BUILD_VERSION`、`INFO_SERVER` 为统一公共常量。CLI、INFO、管理 JSON 和徽标不得各自拼接不同来源。INFO 使用静态 Bytes 借用，普通命令路径不增加元数据相关操作。
- Linux 发布 job 启动实际产物，交叉核对 CLI、RESP 与 `/api/overview`，然后生成 manifest 和 SHA256。清单中的时间必须来自二进制的编译时间，不得拿打包时间冒充。
- `tests/verify_deployment.py` 用于已授权部署后的只读来源验真。推荐完整目标提交，并提供 `build-manifest.json`；短 SHA 只能检查对应前缀。脚本不得承担读取凭据或更改线上服务的职责。命令、字段与失败语义见 `docs/deployment-verification.md`。

### 版本与发布记录

- 版本 tag 使用用户指定的名字。项目 Cargo package 版本、README 和 tag 应保持一致。
- Tag 指向经过 CI 的提交。向 `main` 推送提交后等待 `ci` 和 `benchmark-smoke` 通过，再创建带注释 tag 并推送该 tag。
- 后续阶段按版本递增，为每个 tag 在 README、开发手册和进度页留下范围、提交、CI 和性能数据。
- 测量需要注明硬件/runner、操作系统、build profile、命令行参数、pipeline 深度、样本规模和至少一个延迟分位数。
- 本机不得运行项目测试或压测；所有质量门禁和性能验证都通过云端 CI 或专用云测试主机完成。
- 2.0.0 起，部署产物由 Ubuntu 22.04 云端 job 构建并附带 `build-info.json`，记录源提交、版本和二进制 SHA-256。每次版本更新后等待对应 main 提交的全部门禁成功，再为同一提交打 tag、发布产物并部署。
- 常规生产部署保留既有 loopback 地址、内存限额、AOF 策略及最终 AOF 副本，优雅停止后原子切换二进制。只有用户明确授权时才清空线上键与 AOF；2.1.0 的一次性清理不改变后续部署默认保留数据的要求。程序回滚与数据恢复边界见对应发布文档。

## ZSet 与原子 CAS 部署

- 2026-12-05 20:24:52 CST，PR #8 合并提交 `82144f985f0058a8c906f01ae81181c59e04c986` 完成部署。合并后的 CI、Linux release 与 benchmark-smoke 全绿，云服务器独立实例通过 ZSet/CAS 与 AOF 重启恢复验收。
- 当前 package 仍为 `2.1.0`，实际能力按完整提交及 SHA-256 识别。原版本 tag 保留原提交。接入语义见 `contracts/zset-and-atomic-cas.md`，产物、线上检查及性能数据见 [部署回执](releases/build-82144f985f00.md)。
- 本次保留数据和最终 AOF 副本，仅切换 Rudis 二进制。ZSet 新日志无法直接由旧二进制回放，回退需要先评估部署后的写入恢复。

## 路线图

- 基线与可观测性：稳定 CI、记录 P1/P16 数据、补齐管理面板开销对比。
- 低尾延迟存储：已实现过期索引、每分片每轮最多 64 项的渐进清理和锁外析构；继续测量大 key 操作 P99/P99.9 并评估分批删除。
- AOF 与启动恢复：已实现启动时修复不完整尾帧并保留完整前缀，协议损坏时拒绝启动且保留日志。`BGREWRITEAOF` 与并发重启恢复集成门禁已通过云端 CI；RDB 快照与长日志冷启动数据仍待评估。
- AOF 重写加固：`docs/contracts/aof-rewrite-hardening.md` 规定了有界增量、失败状态、自动增长触发和 P16 云端门禁。本分支的实现与 CI 验证状态记录在 `docs/progress.html`。
- Redis 兼容性：按公开命令语义逐步增加命令与 RESP3，维护兼容性测试矩阵。
- 分布式可用性：先定义复制、故障检测、一致性和运维契约，再实现节点间协议与恢复流程。

每项路线图均需先建立正确性测试和可重复测量，再决定实现或依赖变化。不要把计划事项描述成已交付能力。
