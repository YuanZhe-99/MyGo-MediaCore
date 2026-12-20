# Development

For release verification set `GOWORK=off`, clear `GOFLAGS` and run `go mod tidy -diff` and `go mod verify`. `github.com/YuanZhe-99/MyGo-UI` resolves at v0.1.1. For local experiments keep any workspace or replacement module file outside this repository.

Run from this module with Go 1.27.5. Use Linux with CGO for race detection when the host lacks support. The two 50,000-row SQLite scenarios share a single package deadline. Allow 45 minutes under the race detector to keep both scenarios enabled on slower machines.

```sh
gofmt -l .
go vet ./...
go test ./...
go test -race -timeout=45m ./...
CGO_ENABLED=0 go test ./...
go run ./tools/checkdocs
go tool mygo vet .
```
