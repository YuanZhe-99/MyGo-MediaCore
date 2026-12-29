# 开发

本文说明 `github.com/YuanZhe-99/MyGo-MediaCore` 的工具链前置要求、独立验证门禁、SQLite 大规模测试竞态时限、领域隔离守卫以及仓外多模块联调规范。

## 前置条件

- **Go `1.27.5`**（与 `go.mod` 保持一致）。
- **MyGo `v1.0.0-beta.18`**（已在 `go.mod` 中声明为 `tool` 依赖，通过 `go tool mygo` 直接调用）。
- **MyGo-UI `v0.3.1`**、**MyGo-Network `v0.4.0`** 与 **MyGo-Helper `v0.1.2`**（由 `go.mod` 自动解析）。
- **支持 CGO 的 C 工具链**：用于运行 `go test -race`（支持 `linux/amd64`、`linux/arm64`、`darwin/arm64`、`darwin/amd64` 与 `windows/amd64`）。若当前开发主机架构暂不支持 Go 原生竞态检测（如 `windows/arm64`），请在启用 CGO 的 Linux 环境（如 WSL2）或 CI 运行器上执行 `-race`。
- **可选外部媒体与下载工具**：用于实测实时转码、编码器探测及托管 RPC 下载流程的 `ffmpeg` / `ffprobe` 与 `aria2c`。
- **可选 Android NDK 与 Rust 工具链**：运行 `bash tools/build_android_aria2.sh` 构建 16 KB 对齐的 Android `libaria2c.so` 以及运行 `bash tools/build_android_easytier.sh` 构建 `libeasytier_ffi.so`（需安装 `cargo`、`rustup`、`protoc` 与 `libclang`）时需配置 `ANDROID_NDK_HOME`。

## 验证门禁

执行独立验证与发版前检查时，务必关闭外部工作区（`GOWORK=off`）、清空 `GOFLAGS`，并在本模块根目录依次运行完整门禁：

```sh
export GOWORK=off GOFLAGS=
gofmt -l .
go mod tidy -diff
go mod verify
go vet ./...
go test ./...
go test -race -timeout=45m ./...
CGO_ENABLED=0 go test ./...
go run ./tools/checkdocs
go tool mygo vet .
```

### `-race` 下的 SQLite 大规模测试时限

`storage` 包内包含两项各 5 万行记录的 SQLite 规模与性能验证场景，二者在同一包级测试进程内串行共享超时时间。开启竞态检测（`-race`）时请显式传入 `-timeout=45m`，确保在较慢的机器或共享 CI 节点上也能完整跑完两项场景。

### 宿主多语言目录校验

`MyGo-MediaCore` 本身不内置硬编码界面文案；携带多语言目录（ARB）的宿主应用还须运行：

```sh
go tool mygo i18n check -generated
```

## 领域隔离与文档镜像检查

- **领域词泄漏守卫（`guard/TestNoDomainLeak`）**：`go test ./guard/...` 会扫描全仓路径与 UTF-8 文本（包含未跟踪的新文件、Go 源码、`README.md`、`AGENTS.md` 与 `doc/`），一旦出现下游宿主产品名或特定领域目录/站点词汇即报错失败。所有宿主专属规则均须留在宿主仓库内并通过 `domain.DomainSpec` 与 `fetchcore.Catalog` 注入。
- **双语文档结构校验（`tools/checkdocs`）**：`go run ./tools/checkdocs` 自动核对 `doc/zh-cn/` 与 `doc/en-us/` 的 Markdown 文件列表、各级标题序列与数量、表格总行数以及围栏代码块字节内容是否完全一致。

## 仓外工作区联调

需要同时跨 `MyGo-MediaCore`、`MyGo-UI` 与下游宿主应用联调修改时：

1. 将 `go.work` 工作区文件严格保存在**本仓库目录之外**（例如外层父目录）。
2. 严禁直接修改 Go 模块缓存中的文件，严禁向 `go.mod` 提交本地 `replace` 指令。
3. 共享 UI 控件的改动须先在 `MyGo-UI` 仓库完成修复、测试并在获得授权后发布标签，随后再在本仓以 `GOWORK=off` 升级版本。
4. 提交前确认 `go list -m -f '{{.Path}} {{.Version}} {{.Replace}}' github.com/YuanZhe-99/MyGo-UI` 输出的替换项为 `<nil>`，再完整运行上方独立验证门禁。

## 持续集成与发布验证

Dependabot 每周检查 GitHub Actions 和 Go 模块。更新 MyGo 时，用 `go tool mygo migrate-ui .` 预览迁移建议，并在合并前验证实际界面行为。

`CI` 检查拉取请求、推送到 `main` 的提交和手动运行。`Result` 按变更分类检查各任务的结果。普通文档改动可跳过平台任务。基准不明、修改版本历史或手动检查时运行完整矩阵。`GOWORK=off` 隔离当前模块。CI 执行 `python3 -B -m unittest discover -s .github/scripts`，并使用经过摘要校验的 actionlint 检查工作流语法。

手动运行 `Release` 可预览发布结果，无需正式签名密钥，也不会公开版本。修改交付脚本的拉取请求同样会生成预览。仅推送附注标签 `vX.Y.Z` 才能发布。先推送提交，等待 `main` 的完整 CI 通过，再推送标签。预检核对同一提交、版本号和两种语言的版本历史。发布时检查远端草稿和公开后的文件，不覆盖有冲突的草稿或已公开版本。可在 `release-preview` 产物中查看双语页面。

标签工作流调用 `ci.yml` 执行模块测试矩阵，并创建包含指定版本 `go get` 命令的源码发布页。

桌面各平台的完整竞态测试与普通测试并行运行。SQLite 场景保留原有的加长超时。网络恢复测试在测试节点和数据库就绪后开始计时，恢复和关闭检查仍限时 10 秒，端口恢复检查仍限时 15 秒。

### 运行器选择

默认使用 GitHub 托管运行器。`MYGO_MACOS_ARM64_RUNNER`、`MYGO_MACOS_X64_RUNNER` 和 `MYGO_LINUX_ARM64_RUNNER` 可为已有目标选择 `github` 或 `self-hosted`。有签名需求时，`MYGO_MACOS_RELEASE_RUNNER` 单独选择发布用 Mac。自建机清单查询需要只读的 `MYGO_RUNNER_READ_TOKEN`。派发前若找不到符合条件的空闲主机，默认的 `MYGO_RUNNER_FALLBACK=github` 会选择同平台托管机。设为 `stop` 则停止。任务派发后由 GitHub 排队，主机中途离线时需要取消并重跑。

自建机应使用隔离的一次性环境，仅对受信任的工作流开放。在系统、架构及 `self-hosted` 标签外，测试机使用 `mygo-native`，签名机使用 `mygo-release`，独立的 Linux ARM64 实验任务使用 `mygo-apple-lab`。仅靠标签无法限制访问。注册前需配置访问控制，来自外部的拉取请求继续使用托管环境。

在 `main` 手动运行 **macOS under Linux** 时，选择 `hosted-arm64` 或 `hosted-x64` 即可在 GitHub 托管机器上检查一次，无需开启常驻实验。工作流使用 `CGO_ENABLED=0` 交叉编译 Darwin ARM64 / x86_64，链接 `./config`，再用固定版本的 [owngoal 验证器](https://github.com/owngoal-dev/xcodebuild-linux-action-arm64/tree/v1.3.0/actions/verify) 核对 Mach-O 架构。编译用时见任务摘要，环境准备和验证用时见对应步骤。该路径不使用 Apple SDK、客体系统或签名密钥，也不上传发布文件。

`configured` 遵循 `MYGO_MACOS_UNDER_LINUX`。默认 `off` 关闭这条路径，`manual` 允许手动运行，`shadow` 还会随 `main` 推送并行运行。只有另行授权的独立一次性 Linux ARM64 运行器设置 `MYGO_APPLE_LAB_APPROVED=true` 后才可启动客体。默认的 `adapter` 驱动向 `/opt/mygo-lab/bin/macos-under-linux` 传入 `--source`、`--output` 和 `--commit`。使用 `MYGO_APPLE_LAB_DRIVER=idroid` 时，将 v1.3.0 启动脚本置于 `/opt/mygo-lab/bin/run-xcodebuild-linux.sh`，并预置隔离的 `/opt/mygo-lab/guest/root` 和配套的 `/opt/mygo-lab/guest/build-ikernel/ikernel`。脚本校验启动文件摘要，独占客体，并要求 `TestNormalizeSyncDeleteRecoveryDays` 实际通过。部署前须核实适用的 Apple 授权，任务结束后销毁运行器。原生 macOS 检查和发布签名保持独立。
