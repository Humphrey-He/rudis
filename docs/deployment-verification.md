# 构建来源与部署验真

本里程碑在独立分支交付，完成云端门禁后等待审查；不自动发布新版本或重启现有 2.0.0 服务。

## 元数据来源

编译期记录包版本、Git 短/完整 SHA、dirty、UTC ISO-8601 构建时间、debug/release profile 和目标平台 triple。源码包缺少 Git 时 SHA 为 `unknown`、dirty 为 true，仍能构建，但不允许作为来源已验证的发布产物。

运行时入口共用同一份只读常量：

- `rudis --version`、`rudis -V`：版本、短 SHA、dirty、构建时间、profile、target。
- `INFO`、`INFO server`：静态 Server 段，包含 `rudis_git_sha`、`rudis_git_dirty`、`rudis_build_time` 等字段。
- `GET /api/overview`：顶层 `version`、`git_sha`、`git_sha_full`、`dirty`、`build_time`、`profile`、`target`。
- Admin UI：commit 徽标、dirty 高亮；元数据缺失或请求失败时显示未验证状态。

`git_sha` 为 `git rev-parse --short=12 HEAD` 的输出，通常 12 位；Git 遇到缩写冲突可能延长。完整 SHA 用于避免将前缀匹配冒充完整来源核对。

## CI 产物与校验

Linux release job 从实际启动的二进制读取 overview，并与 CLI、RESP、Git checkout 交叉核对。dirty、unknown、非 release 或元数据不一致时不上传合格产物。打包时间不能覆盖编译时间。

新增清单 `build-manifest.json` 至少包括：

~~~json
{
  "git_sha": "<short commit>",
  "git_sha_full": "<full commit>",
  "dirty": false,
  "build_time": "<UTC ISO-8601 timestamp>",
  "binary_size_bytes": 0,
  "sha256": "<binary SHA-256>",
  "version": "<package version>",
  "profile": "release",
  "target": "x86_64-unknown-linux-gnu"
}
~~~

数值由实际文件生成，以上为结构说明而非可部署的清单。`rudis-linux-amd64.sha256` 校验包内 `rudis` 文件；原有压缩包及其 SHA256 和 `build-info.json` 兼容字段继续保留。二进制哈希证明文件身份，HTTP 元数据证明当前响应服务声称的编译来源；关键部署还应核对运行中进程的 `/proc/<pid>/exe` 哈希，不能把元数据端点当成安全证明或远程证明。

## 已授权部署后的检查

在云端部署流程启动服务并等待健康后执行：

~~~sh
python3 tests/verify_deployment.py \
  --overview-url http://127.0.0.1:18084/api/overview \
  --expected-commit <full-target-commit> \
  --manifest /path/to/build-manifest.json
~~~

只读脚本不操作 systemd、不写业务键、不读取密钥。完整 SHA 同时校验 overview 的完整值和短值；12 位目标仅能完成前缀核对。manifest 可选；提供后还会核对运行时构建字段。请求失败、非法 JSON/字段、dirty/unknown/非 release、目标提交或清单不一致都必须非零退出，部署流水线应据此中止成功标记。

已有线上 2.0.0 不包含这些入口，不能用新验真脚本强行标记为通过；其来源仍通过该历史版本附带的 manifest、tag 和运行文件哈希核对。将来升级到本里程碑产物后，才能启用完整多入口验真。

## 性能与权限边界

元数据全部为编译期静态值；INFO 借用静态 payload，其他命令的生产执行路径不增加锁、动态分配或 Git/时间调用。CLI 输出和管理 HTTP 序列化只发生在相应入口。所有构建、测试与压测继续只在云端执行；`benches/` 保持由用户维护。
