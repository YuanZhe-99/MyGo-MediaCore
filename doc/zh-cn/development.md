# 开发

本文说明 `github.com/YuanZhe-99/MyGo-MediaCore` 的工具链前置要求、日常迭代与独立验证门禁、SQLite 大规模测试时限、领域隔离与文档检查、仓外多模块联调规范，以及持续集成与发布验证流水线。

## 前置条件

- **Go `1.27.5`**（与 `go.mod` 保持一致）。
- **MyGo `v1.0.0-beta.20`**（已在 `go.mod` 中声明为 `tool` 依赖，通过 `go tool mygo` 直接调用）。
- **MyGo-UI `v0.3.1`**、**MyGo-Network `v0.4.0`** 与 **MyGo-Helper `v0.1.2`**（由 `go.mod` 自动解析）。
- **支持 CGO 的 C 工具链**：用于运行 `go test -race`（支持 `linux/amd64`、`linux/arm64`、`darwin/arm64`、`darwin/amd64` 与 `windows/amd64`）。若当前开发主机暂不支持 Go 原生竞态检测（如 `windows/arm64`），请在 Linux 环境（如 WSL2）或 CI 运行器上执行 `-race`。
- **可选外部媒体与下载工具**：用于实测实时转码、编码器探测及托管 RPC 下载流程的 `ffmpeg` / `ffprobe` 与 `aria2c`。
- **可选 Android 工具链**：运行 `go tool mygo native check ./androidhost` 需要 JDK 与 Android SDK；运行 `bash tools/build_android_aria2.sh` 构建 16 KB 对齐的 `libaria2c.so`，或运行 `bash tools/build_android_easytier.sh` 构建 `libeasytier_ffi.so`（需安装 `cargo`、`rustup`、`protoc` 与 `libclang`）时还需配置 `ANDROID_NDK_HOME`。
- **可选 Python 3.11+ 与 PowerShell 7**：用于运行 `.github/scripts/` 下的离线交付契约测试，以及 Android 桥接模板检查（`tools/check-androidbridge.ps1`）。

## 验证门禁

日常迭代时，先针对改动的包及其受影响的调用方运行可缓存测试（例如 `go test ./backup`）。默认保持 Go 编译与测试缓存热态，`-count=1` 仅用于个别定向检查，避免全仓无缓存运行；生成的媒体测试样本应尽量小，并放在 `t.TempDir()` 中。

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

修改 `androidhost` 时，还需在配置好 Android 工具链的主机上运行 `go tool mygo native check ./androidhost`。修改 `.github/workflows/*` 或 `.github/scripts/*` 时，还需运行 `python3 -B -m unittest discover -s .github/scripts -p 'test_*.py'`。

### `-race` 下的 SQLite 大规模测试时限

`storage` 包内包含两项各 5 万行记录的 SQLite 规模验证场景，二者在同一包级测试进程内运行并共享超时时间。开启竞态检测（`-race`）时请显式传入 `-timeout=45m`，确保在较慢的机器或共享 CI 节点上也能完整跑完两项场景。

网络测试在测试节点及其 SQLite 数据库创建完成后才开始计算操作时限。恢复与关闭检查限时 10 秒，配对提交检查限时 12 秒，端口恢复检查限时 15 秒。为适应竞态检测的额外开销，配对提交检查另给两个节点共 1 分钟的初始化时间。

### 宿主多语言目录校验

`MyGo-MediaCore` 本身不内置硬编码界面文案；携带多语言目录（ARB）的宿主应用还须运行：

```sh
go tool mygo i18n check -generated
```

## 领域隔离与文档镜像检查

- **领域词泄漏守卫（`guard/TestNoDomainLeak`）**：`go test ./guard/...` 会扫描全仓路径与 UTF-8 文本（包含未跟踪的新文件、Go 源码、`README.md`、`AGENTS.md` 与 `doc/`），一旦出现下游宿主产品名或特定领域目录/站点词汇即报错失败。所有宿主专属规则均须留在宿主仓库内并通过 `domain.DomainSpec` 与 `fetchcore.Catalog` 注入，在线适配器涉及的具体网站、选择器与品牌同样只保留在宿主中。
- **双语文档结构校验（`tools/checkdocs`）**：`go run ./tools/checkdocs` 自动核对 `doc/zh-cn/` 与 `doc/en-us/` 的 Markdown 文件列表、各级标题序列与数量、表格总行数以及围栏代码块字节内容是否完全一致。

## 仓外工作区联调

需要同时跨 `MyGo-MediaCore`、`MyGo-UI` 与下游宿主应用联调修改时：

1. 将 `go.work` 工作区文件严格保存在**本仓库目录之外**（例如外层父目录）。
2. 严禁直接修改 Go 模块缓存中的文件，严禁向 `go.mod` 提交本地 `replace` 指令。
3. 共享 UI 控件的改动须先在 `MyGo-UI` 仓库完成修复、测试并在获得授权后发布标签，随后再在本仓以 `GOWORK=off` 升级版本。
4. 提交前确认 `go list -m -f '{{.Path}} {{.Version}} {{.Replace}}' github.com/YuanZhe-99/MyGo-UI` 输出的替换项为 `<nil>`，再完整运行上方独立验证门禁。

## 持续集成与发布验证

Dependabot（`.github/dependabot.yml`）每周检查 GitHub Actions（次版本与补丁更新）和 Go 模块。更新 MyGo 时，用 `go tool mygo migrate-ui .` 预览迁移建议，并在合并前验证实际界面行为。

### 模块持续集成与变更分类

`.github/workflows/ci.yml` 在推送到 `main`、拉取请求、手动运行与 `workflow_call` 时触发，始终以 `GOWORK=off` 运行：

- **`Changes`**：通过 `.github/scripts/ci.py changes` 分类变更路径，运行离线交付与验证器选择契约测试（`python3 -B -m unittest discover -s .github/scripts -p 'test_*.py'`），并使用经 SHA-256 校验的 `actionlint` 检查全部工作流。若仅修改 `README.md` 或 `doc/**.md`（不含 `version-history.md`），则只运行 `go run ./tools/checkdocs` 并跳过平台任务；对比基准未知、修改版本历史、标签构建或手动运行时一律执行完整矩阵。
- **`Test`（`ubuntu-latest`、`windows-latest`、`macos-latest`）**：执行 `gofmt -l .`、`go mod tidy -diff`、`go mod verify`、`go vet ./...`、带 JSON 摘要的 `go test ./...` 与 `CGO_ENABLED=0 go test ./...`（空测试集视为失败）、`go run ./tools/checkdocs`、Android 桥接模板检查（`tools/check-androidbridge.ps1` 对照解析出的 `MyGo-Network` 模块，逐字节核对四个 Kotlin 桥接源文件及签名指纹）以及 `go tool mygo vet .`。
- **`Race`（`ubuntu-latest`、`windows-latest`、`macos-latest`）**：在各桌面平台上与 `Test` 并行运行完整的 `go test -race -timeout=45m ./...`，两项大规模 SQLite 场景同样在竞态检测下执行。
- **`Result`**：通过 `ci.py result` 确认当前变更分类下所有应调度任务均已成功，并仅在完整代码矩阵实际运行通过时写入 `Full verification passed.`。

### 经核验的源码发布

`MyGo-MediaCore` 通过 `.github/workflows/release.yml` 发布经完整验证的 Go 模块源码版本，供下游以 `go get github.com/YuanZhe-99/MyGo-MediaCore@vX.Y.Z` 引入：

- **发布顺序与预检**：先将发版提交推送到 `main`，等待该提交的完整 `main` 推送 CI（`Full verification`）通过后，再推送附注标签 `vX.Y.Z`。预检（`release.py preflight`）核对 SemVer 格式、附注标签对象及其在 `main` 上的祖先关系、同一提交的完整 `main` 推送 CI 成功记录（拉取请求或仅文档的 CI 结果无法用于发版认证）、稳定版本号单调递增，以及 `doc/zh-cn/version-history.md` 与 `doc/en-us/version-history.md` 中各有且仅有一个非空的对应章节。
- **预览与非破坏性发布**：手动运行 `Release` 或在拉取请求中修改交付脚本时，工作流调用 `ci.yml` 并上传双语 `release-preview` 产物，不使用签名密钥，也不会公开版本。只有推送附注标签 `v*` 才会执行 `publish`：创建或续传与当前提交匹配的草稿，写入双语更新说明与指定版本的 `go get` 命令，审计远端存储的发布内容，绝不覆盖有冲突的草稿或已公开版本，也不会让 `Latest` 回退。

### 运行器选择

默认使用 GitHub 托管运行器，拉取请求始终在托管运行器上执行。在受信任的 `main` 或标签任务中，`MYGO_MACOS_ARM64_RUNNER`、`MYGO_MACOS_X64_RUNNER` 和 `MYGO_LINUX_ARM64_RUNNER` 可为已有目标选择 `github` 或 `self-hosted`；有签名需求时，`MYGO_MACOS_RELEASE_RUNNER` 单独选择发布用 Mac。自建机清单查询需要只读的 `MYGO_RUNNER_READ_TOKEN`。派发前若找不到符合条件的空闲主机，默认的 `MYGO_RUNNER_FALLBACK=github` 会选择同平台托管机，设为 `stop` 则直接失败。任务派发后由 GitHub 排队，主机中途离线时需要取消并重跑。

自建机应使用隔离的一次性环境，仅对受信任的工作流开放，并在注册前配置访问控制——仅靠标签无法限制访问。标准自建标签须包含系统、架构以及唯一一个角色：测试机使用 `mygo-native`，签名机使用 `mygo-release`，独立的 Linux ARM64 实验任务使用 `mygo-apple-lab`。同时带有多个角色标签的机器会被路由逻辑拒绝。

### 原生 macOS 构建与 Linux 托管 Darwin 验证

- **原生 macOS 运行器**：`ci.yml` 中的 `macos-latest` 使用 Apple 工具链与系统框架构建，并在 macOS 上实际运行 `Test` 与 `Race` 测试，始终是权威的 macOS 门禁；Apple 代码签名与 `.app`/`.dmg` 打包由下游宿主应用负责。
- **Linux 托管 Darwin 检查（`macos-under-linux.yml`）**：在 `main` 手动运行 **macOS under Linux** 并选择 `hosted-arm64`（`ubuntu-24.04-arm`）或 `hosted-x64`（`ubuntu-24.04`），即可在 GitHub 托管机器上检查一次，无需开启常驻实验。工作流以 `CGO_ENABLED=0` 为 Darwin ARM64 / x86_64 构建全部包（`go build -mod=readonly ./...`），为两种架构链接 `./config` 测试二进制，再用 [owngoal 验证器](https://github.com/owngoal-dev/xcodebuild-linux-action-arm64/releases) 核对 Mach-O 结构与目标架构。该路径不使用 Apple SDK、客体系统或签名密钥，不上传发布文件，也不能替代原生 macOS 检查。
- **自动选择最新稳定版验证器（`.github/scripts/owngoal.py`）**：每次运行跨补丁、次版本与主版本自动选择已发布的最高稳定版 `vX.Y.Z`，排除草稿、预发布/预览版、未发布版本与工具链发布。任务启用对象校验单次拉取该标签，在摘要中记录实际使用的标签与提交，记录启动器的 SHA-256 摘要，并在结束后删除临时二进制与拉取的检出目录。
- **可选的隔离客体执行**：`configured` 遵循 `MYGO_MACOS_UNDER_LINUX`。默认 `off` 关闭这条路径，`manual` 允许手动运行，`shadow` 还会随 `main` 推送并行运行。只有另行授权的独立一次性 Linux ARM64 运行器设置 `MYGO_APPLE_LAB_APPROVED=true` 后才可启动客体。默认的 `adapter` 驱动向 `/opt/mygo-lab/bin/macos-under-linux` 传入 `--source`、`--output` 和 `--commit`。使用 `MYGO_APPLE_LAB_DRIVER=idroid` 时，需预置隔离的 `/opt/mygo-lab/guest/root` 和配套的 `/opt/mygo-lab/guest/build-ikernel/ikernel`；启动器与验证器来自本次检出的同一份源码，脚本按检出时记录的摘要校验启动器、独占客体，并要求 `TestNormalizeSyncDeleteRecoveryDays` 实际通过。部署前须核实适用的 Apple 授权，任务结束后销毁运行器。原生 macOS 检查和发布签名保持独立。
