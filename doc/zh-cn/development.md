# 开发

发布验证时设置 `GOWORK=off`，清空 `GOFLAGS`，运行 `go mod tidy -diff` 和 `go mod verify`。`github.com/YuanZhe-99/MyGo-UI` 使用 v0.1.0。本地联调的工作区或替换模块文件保存在仓外。

在本模块根目录使用 Go 1.27.5。宿主不支持竞态检测时，在启用 CGO 的 Linux 上运行。两项各含 5 万条记录的 SQLite 测试共用包级时限。竞态检测时将时限设为 45 分钟，以便较慢的机器也能执行两个完整场景。

```sh
gofmt -l .
go vet ./...
go test ./...
go test -race -timeout=45m ./...
CGO_ENABLED=0 go test ./...
go run ./tools/checkdocs
go tool mygo vet .
```
