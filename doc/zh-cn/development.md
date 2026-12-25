# 开发

本文说明 `github.com/YuanZhe-99/MyGo-MediaCore` 的工具链前置要求、独立验证门禁、SQLite 大规模测试竞态时限、领域隔离守卫以及仓外多模块联调规范。

## 前置条件

- **Go `1.27.5`**（与 `go.mod` 保持一致）。
- **MyGo `v1.0.0-beta.16`**（已在 `go.mod` 中声明为 `tool` 依赖，通过 `go tool mygo` 直接调用）。
- **MyGo-UI `v0.1.2`**、**MyGo-Network `v0.1.4`** 与 **MyGo-Helper `v0.1.1`**（由 `go.mod` 自动解析）。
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
