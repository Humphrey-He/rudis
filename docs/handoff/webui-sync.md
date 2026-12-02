# WebUI 管控面板集成交接

## 交付范围

- `web/` 提供 React、TypeScript、Vite 管理面板，包含 Overview、Key Browser、Console 和 Slowlog 页面。
- `src/admin/` 提供 HTTP API、内嵌静态资源和 SPA 路由回退。
- `src/metrics/` 提供命令数、连接数、Key 命中率、分片内存快照和 Slowlog 指标。
- `src/storage/` 提供分片快照、游标 Key 扫描和管理面板数据读写接口。
- `src/cmd/`、`src/server/`、`src/main.rs` 接入指标采集和管理服务。
- Cargo 默认启用 `admin-ui` feature，管理服务默认监听 `127.0.0.1:18084`。

## API 契约

- `GET /api/metrics` 返回吞吐、Key 数、估算内存、命中率、连接数、AOF 状态和分片统计。
- `GET /api/keys` 使用游标、Glob pattern、类型过滤和 limit 返回 Key 摘要。Limit 为 1 到 200，pattern 最长 256 字节，每次最多检查 512 个条目。空结果页也可继续使用返回的游标。
- `GET`、`PUT`、`DELETE /api/keys/:key` 用于查看、编辑和删除 String、Hash、List、Set 数据及 TTL。
- `POST /api/exec` 执行单条命令并返回 RESP 格式结果和耗时。
- `GET /api/slowlog` 返回最多 100 条慢命令。
- 管理监听器拒绝非 loopback 地址。API 支持命令执行和数据修改，当前只允许本机访问。
- 启用 AOF 后，Hash、List、Set 的编辑由多条写命令组成。多个命令之间存在可观察的中间状态，失败时也可能保留部分更新。

## 热路径审查

- RESP 解析与编码没有新增 `String` 或 `Vec<u8>` 转换。
- 每条命令增加 `Instant` 计时、命令 `Bytes` 句柄复制、一个线程条带命令计数器更新和一次慢日志阈值读取。
- GET、HGET、MGET 结果会额外更新线程条带命中计数器。计数读取时聚合 64 个 cache-line 对齐槽位。
- Slowlog 仅在执行时间达到阈值时使用共享序号并写入环形槽。AOF 模式下命令耗时包含写序列等待和 AOF 写入确认时间。
- Key 扫描每个请求最多检查 512 个条目，每次仅持有一个分片读锁，空结果页仍返回继续扫描游标。
- 本轮没有取得 metrics 开关前后的基准对比，CI benchmark-smoke 用于验证启用面板后的运行基线。
- Slowlog 多线程写入期间的读取允许近似快照。

## 本地验证和 CI

- 在隔离副本中执行 `npm ci` 和 `npm run build` 均通过，Vite 生成生产 bundle。
- `cargo fmt --all -- --check`、`git diff --check` 和 `cargo metadata --no-deps --format-version 1` 通过。
- Windows 缺少 MSVC `link.exe`，本机 Rust 测试无法完成，需以 Linux Actions 的 Clippy、测试和 benchmark-smoke 结果验收。
- `.github/workflows/ci.yml` 在 Rust 检查前为两个 job 安装 Node.js、安装锁定的前端依赖并构建 `web/`。

## 分支同步状态

审查时 GitHub 上没有 `feat/admin-ui` 分支，`docs/handoff/webui-sync.md` 也不存在。交付代码位于本地共享工作区的未提交改动中。主控将这些改动作为 `feat/admin-ui` 候选内容审查、提交并集成到 `main`。
