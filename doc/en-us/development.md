# Development

This document covers toolchain prerequisites, the standalone verification gate, SQLite scale-test deadlines, domain-isolation guards, and external workspace workflows for `github.com/YuanZhe-99/MyGo-MediaCore`.

## Prerequisites

- **Go `1.27.5`** (matching `go.mod`).
- **MyGo `v1.0.0-beta.18`** (declared as a Go tool dependency in `go.mod` and invoked via `go tool mygo`).
- **MyGo-UI `v0.3.1`**, **MyGo-Network `v0.4.0`**, and **MyGo-Helper `v0.1.2`** (resolved automatically via `go.mod`).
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

## CI and release verification

Dependabot checks GitHub Actions and Go modules weekly. For MyGo updates, preview the migration with `go tool mygo migrate-ui .` and test the affected UI behavior before merging.

`CI` runs on pull requests, pushes to `main` and manual dispatch. The `Result` job checks the expected jobs against the change classification. Ordinary documentation edits can omit platform jobs. An unknown base, a change to the version history or a manual check runs the full matrix. `GOWORK=off` isolates the module. CI runs `python3 -B -m unittest discover -s .github/scripts` and validates the workflow syntax with a checksum-pinned actionlint binary.

Run `Release` manually for a preview without production signing keys or publication. Pull requests that change delivery scripts also get a preview. Only a pushed annotated `vX.Y.Z` tag can publish. Push the commit first, let the full `main` CI pass, then push the tag. Preflight checks the exact commit, the version and both histories. Publication verifies the remote draft and the published files. A conflicting draft or a public release is never overwritten. The `release-preview` artifact contains the bilingual page.

The tag workflow calls `ci.yml` for the module matrix and creates a source release with a versioned `go get` command.

The complete race suite runs in parallel with the regular matrix on each supported desktop host. The SQLite scenarios retain their extended timeout. Network recovery tests start their 10-second resume and shutdown checks or 15-second port recovery check after creating the test nodes and their databases.

### Runner selection

Hosted runners are the default. `MYGO_MACOS_ARM64_RUNNER`, `MYGO_MACOS_X64_RUNNER` and `MYGO_LINUX_ARM64_RUNNER` select `github` or `self-hosted` for existing targets. `MYGO_MACOS_RELEASE_RUNNER` selects a separate signing Mac where applicable. Provide a read-only `MYGO_RUNNER_READ_TOKEN` for the repository runner inventory. Before dispatch, `MYGO_RUNNER_FALLBACK=github` chooses the matching hosted platform if no eligible runner is available. Set `stop` to fail instead. After dispatch, GitHub queues the selected job. Cancel and rerun it if the machine goes offline.

Use isolated ephemeral workers restricted to trusted workflows. Standard self-hosted labels must include OS, architecture and `mygo-native` for tests, `mygo-release` for signing or `mygo-apple-lab` for the isolated Linux ARM64 job. Labels alone cannot restrict access. Keep untrusted pull requests on hosted runners. Configure access controls before registering a worker.

Run **macOS under Linux** manually on `main` with `hosted-arm64` or `hosted-x64` for a single GitHub-hosted check, even when the lab is off. It builds Darwin ARM64 / x86_64 with `CGO_ENABLED=0`, links `./config` and verifies the Mach-O architecture with the [owngoal verifier](https://github.com/owngoal-dev/xcodebuild-linux-action-arm64/releases). Each run selects the highest published stable `vX.Y.Z`, including new major versions. Drafts, previews and toolchain releases are excluded. The job records the tag and commit in its summary. These runs use no Apple SDK, guest, signing keys or release uploads.

`configured` follows `MYGO_MACOS_UNDER_LINUX`. The default `off` disables this route. `manual` enables manual runs and `shadow` also runs on pushes to `main`. Only a separately authorized, disposable Linux ARM64 worker with `MYGO_APPLE_LAB_APPROVED=true` may run a guest. The default `adapter` driver calls `/opt/mygo-lab/bin/macos-under-linux` with `--source`, `--output` and `--commit`. For `MYGO_APPLE_LAB_DRIVER=idroid`, provision an isolated guest at `/opt/mygo-lab/guest/root` and the matching `/opt/mygo-lab/guest/build-ikernel/ikernel`. The launcher comes from the same checkout as the verifier. The probe checks it against the digest captured at checkout, locks the guest and requires `TestNormalizeSyncDeleteRecoveryDays` to pass. The operator must verify applicable Apple authorization before provisioning. Discard the worker after the job. Native macOS checks and release signing stay separate.
