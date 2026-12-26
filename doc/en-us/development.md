# Development

This document covers toolchain prerequisites, the standalone verification gate, SQLite scale-test deadlines, domain-isolation guards, and external workspace workflows for `github.com/YuanZhe-99/MyGo-MediaCore`.

## Prerequisites

- **Go `1.27.5`** (matching `go.mod`).
- **MyGo `v1.0.0-beta.16`** (declared as a Go tool dependency in `go.mod` and invoked via `go tool mygo`).
- **MyGo-UI `v0.2.0`**, **MyGo-Network `v0.3.0`**, and **MyGo-Helper `v0.1.2`** (resolved automatically via `go.mod`).
- **CGO-capable C toolchain** on targets running `go test -race` (`linux/amd64`, `linux/arm64`, `darwin/arm64`, `darwin/amd64`, or `windows/amd64`). When developing on a host without native Go race-detector support (such as `windows/arm64`), run `-race` inside Linux (for example WSL2) or on CI runners.
- **Optional external media & transfer tools**: `ffmpeg` / `ffprobe` and `aria2c` for live transcoding, encoder probing, and managed RPC integration tests.
- **Optional Android NDK & Rust toolchain**: `ANDROID_NDK_HOME` when building the bundled 16 KB-aligned Android `libaria2c.so` (`bash tools/build_android_aria2.sh`) and `libeasytier_ffi.so` (`bash tools/build_android_easytier.sh`, requiring `cargo`, `rustup`, `protoc`, and `libclang`).

## Verification gate

For standalone and pre-release verification, always disable ambient workspaces (`GOWORK=off`), clear `GOFLAGS`, and run the full check suite from the repository root:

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

### SQLite scale-test deadline under `-race`

`storage` includes two 50,000-row SQLite scale scenarios that execute within the same `storage` package test binary and share its package timeout. Under race instrumentation (`-race`), pass `-timeout=45m` so both 50,000-row scenarios run to completion without timing out on slower machines or shared CI runners.

### Host localization catalog check

`MyGo-MediaCore` itself holds zero hardcoded UI copy; host applications that bundle ARB localization catalogs also run:

```sh
go tool mygo i18n check -generated
```

## Domain isolation and documentation checks

- **Domain-leak guard (`guard/TestNoDomainLeak`)**: `go test ./guard/...` walks the repository tree (including untracked files, Go sources, `README.md`, `AGENTS.md`, and `doc/`) and fails if any downstream host application name or domain-specific catalog/provider term appears. All host-specific conventions belong behind `domain.DomainSpec` and `fetchcore.Catalog` inside the host repository.
- **Bilingual mirror checker (`tools/checkdocs`)**: `go run ./tools/checkdocs` verifies that `doc/zh-cn/` mirrors `doc/en-us/` file-for-file with identical heading levels and counts, identical Markdown table row counts, and byte-identical fenced code blocks.

## Joint workspace development

When testing changes across `MyGo-MediaCore`, `MyGo-UI`, and a downstream host application simultaneously:

1. Keep any `go.work` file **outside** this repository (for example in the parent workspace directory).
2. Never edit files inside the Go module cache and never commit a `replace` directive to `go.mod`.
3. Land and verify shared UI changes in `MyGo-UI` first, tag and publish when authorized, and then update `go.mod` here with `GOWORK=off`.
4. Confirm `go list -m -f '{{.Path}} {{.Version}} {{.Replace}}' github.com/YuanZhe-99/MyGo-UI` prints `<nil>` for `Replace` before running the standalone verification gate above.
