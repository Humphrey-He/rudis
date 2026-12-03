# 构建与发布可追溯性契约

## 统一来源

主控维护根目录 build.rs 及 src/lib.rs 公共定义。build.rs 仅在编译期查询 Git/时钟，注入 RUDIS_GIT_SHA（12位或unknown）、RUDIS_GIT_SHA_FULL（完整或unknown）、RUDIS_GIT_DIRTY（true/false）、RUDIS_BUILD_TIMESTAMP（UTC ISO-8601）、RUDIS_BUILD_PROFILE 和 RUDIS_BUILD_TARGET。处理普通仓库与 worktree 的 Git 路径，并追踪 HEAD、logs/HEAD、index 和源码变动；无 Git 时可构建，但该产物不得通过发布来源验真。

无法读取 Git 状态时保守标记 dirty=true，避免将缺失来源信息误报为干净产物。检测成功时严格按 git status --porcelain 是否非空设置 true/false。

元数据描述的是编译当时的状态，不会随运行目录改变。CI 发布构建前刷新 build.rs 的 mtime 强制重跑注入，避免增量缓存遗漏仅新增未跟踪文件的状态变化；打包前再次核对实际 git status --porcelain 必须为空。该检查在创建打包输出目录前完成，避免将自身产物误判为脏源码。

公共常量位于 crate 根：
- BuildInfo：Copy 的只读静态字段，admin-ui feature 下支持 serde::Serialize。
- BUILD_INFO: BuildInfo，字段 version、git_sha、git_sha_full、dirty(bool)、build_time、profile、target。
- BUILD_VERSION: &str：CLI完整版本文本，首个token仍为package版本。
- INFO_SERVER: &str：完整静态 Server 段，含 rudis_version、rudis_git_sha、rudis_git_dirty、rudis_build_time、rudis_build_profile、rudis_build_target。

## 目录分工

- Orchestrator：build.rs、src/lib.rs、src/main.rs、docs/，统一编译期定义与CLI。
- Engine-Agent：src/cmd/，实现 INFO 和 INFO server（忽略大小写），通过 Bytes::from_static(crate::INFO_SERVER.as_bytes()) 返回静态BulkString；未知section返回空BulkString，参数过多返回标准命令错误。不改普通命令执行路径。
- NetProto-Agent：src/protocol/、src/server/，审查并覆盖 INFO 的真实TCP/Pipeline编码与连接行为；不在每个请求增加元数据计算、锁或分配。INFO命令实现交给Engine。
- WebUI-Agent：src/admin/、src/metrics/、web/，新增 GET /api/overview 直接返回 BUILD_INFO 的顶层JSON字段；保留 /api/metrics。UI徽标展示短SHA、dirty高亮及构建时间/版本/target说明；不得伪造默认clean信息。
- QA-Bench-Agent：tests/、.github/workflows/，更新产物manifest与验真脚本、端到端交叉一致性与失败分支测试。QA在前三位完成腾出并发槽位后介入。

## 产物与验真

保留现有 tar.gz 和 build-info.json 的兼容字段，额外提供 build-manifest.json（git_sha、git_sha_full、dirty、build_time、binary_size_bytes、sha256、version、profile、target）及 rudis-linux-amd64.sha256（二进制SHA256）。manifest须从实际启动的同一产物 /api/overview 生成，而非只信任CI环境；核对Git实际HEAD、dirty=false、版本/目标/profile、CLI及INFO一致性后才上传。

提供 tests/verify_deployment.py CLI（仅只读验真，不负责修改systemd）：--overview-url URL --expected-commit FULL_SHA [--manifest FILE]。必须严格校验HTTP/JSON、Git完整/短SHA一致、clean release、关键字段；来源不符、unknown或dirty=true、网络失败均非零退出。有manifest时交叉核对运行时元数据。目标commit推荐完整40位，12位时只能完成前缀匹配，须明确输出匹配范围。不可读取业务键、真实密钥或其他仓库。

## 验证与边界

所有构建、前端安装、fmt、Clippy、测试和既有压测均在云端执行；本机只编辑、只读检查、Git及必要产物传输。benches/不改。新增字段是编译期常量，RESP普通命令路径不得增加锁、Git查询、时间查询或动态分配。管理HTTP序列化和CLI输出不属于RESP数据热路径。

该交付已通过 PR #2、后续集成 PR #5 合入 main。合并提交 `f063874` 的 `ci`、`linux-release` 和 `benchmark-smoke` 全绿。2.1.0 的版本化发布与部署结果记录在 `docs/releases/2.1.0.md`。
