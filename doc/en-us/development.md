# Development

This document covers toolchain prerequisites, iterative and standalone verification gates, SQLite scale-test deadlines, domain-isolation and documentation checks, external workspace workflows, and CI/release verification pipelines for `github.com/YuanZhe-99/MyGo-MediaCore`.

## Prerequisites

- **Go `1.27.5`** (matching `go.mod`).
- **MyGo `v1.0.0-beta.20`** (declared as a Go tool dependency in `go.mod` and invoked via `go tool mygo`).
- **MyGo-UI `v0.3.1`**, **MyGo-Network `v0.4.0`**, and **MyGo-Helper `v0.1.2`** (resolved automatically via `go.mod`).
- **CGO-capable C toolchain** on targets running `go test -race` (`linux/amd64`, `linux/arm64`, `darwin/arm64`, `darwin/amd64`, or `windows/amd64`). When developing on a host without native Go race-detector support (such as `windows/arm64`), run `-race` inside Linux (for example WSL2) or on CI runners.
- **Optional external media & transfer tools**: `ffmpeg` / `ffprobe` and `aria2c` for live transcoding, encoder probing, and managed RPC integration tests.
- **Optional Android toolchain**: JDK and Android SDK for `go tool mygo native check ./androidhost`; `ANDROID_NDK_HOME` when building the bundled 16 KB-aligned Android `libaria2c.so` (`bash tools/build_android_aria2.sh`) and `libeasytier_ffi.so` (`bash tools/build_android_easytier.sh`, requiring `cargo`, `rustup`, `protoc`, and `libclang`).
- **Optional Python 3.11+ and PowerShell 7**: For the offline delivery contract tests under `.github/scripts/` and the Android bridge template check (`tools/check-androidbridge.ps1`).

## Verification gate

During iteration, start with cacheable tests for the packages you touched and their affected consumers (for example `go test ./backup`). Keep Go build and test caches warm, reserve `-count=1` for specific checks rather than whole-tree runs, and create small generated-media fixtures inside `t.TempDir()`.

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

When changing `androidhost`, also run `go tool mygo native check ./androidhost` on a host with the Android toolchain configured. When changing `.github/workflows/*` or `.github/scripts/*`, also run `python3 -B -m unittest discover -s .github/scripts -p 'test_*.py'`.

### SQLite scale-test deadline under `-race`

`storage` includes two 50,000-row SQLite scale scenarios that execute within the same `storage` package test binary and share its package timeout. Under race instrumentation (`-race`), pass `-timeout=45m` so both 50,000-row scenarios run to completion without timing out on slower machines or shared CI runners.

Network tests start their operation deadlines after the test nodes and their SQLite databases exist. Resume and shutdown checks allow 10 seconds, the pairing commit check allows 12 seconds and port recovery allows 15 seconds. The pairing commit check gives the two nodes a separate minute to initialize on instrumented runners.

### Host localization catalog check

`MyGo-MediaCore` itself holds zero hardcoded UI copy; host applications that bundle ARB localization catalogs also run:

```sh
go tool mygo i18n check -generated
```

## Domain isolation and documentation checks

- **Domain-leak guard (`guard/TestNoDomainLeak`)**: `go test ./guard/...` walks the repository tree (including untracked files, Go sources, `README.md`, `AGENTS.md`, and `doc/`) and fails if any downstream host application name or domain-specific catalog/provider term appears. All host-specific conventions belong behind `domain.DomainSpec` and `fetchcore.Catalog` inside the host repository, and websites, selectors, and branding for online adapters stay in the host.
- **Bilingual mirror checker (`tools/checkdocs`)**: `go run ./tools/checkdocs` verifies that `doc/zh-cn/` mirrors `doc/en-us/` file-for-file with identical heading levels and counts, identical Markdown table row counts, and byte-identical fenced code blocks.

## Joint workspace development

When testing changes across `MyGo-MediaCore`, `MyGo-UI`, and a downstream host application simultaneously:

1. Keep any `go.work` file **outside** this repository (for example in the parent workspace directory).
2. Never edit files inside the Go module cache and never commit a `replace` directive to `go.mod`.
3. Land and verify shared UI changes in `MyGo-UI` first, tag and publish when authorized, and then update `go.mod` here with `GOWORK=off`.
4. Confirm `go list -m -f '{{.Path}} {{.Version}} {{.Replace}}' github.com/YuanZhe-99/MyGo-UI` prints `<nil>` for `Replace` before running the standalone verification gate above.

## CI and release verification

Dependabot (`.github/dependabot.yml`) checks GitHub Actions (minor and patch updates) and Go modules weekly. For MyGo updates, preview the migration with `go tool mygo migrate-ui .` and test the affected UI behavior before merging.

### Module CI and change classification

`.github/workflows/ci.yml` runs on pushes to `main`, pull requests, manual dispatch, and `workflow_call`, always with `GOWORK=off`:

- **`Changes`**: Classifies changed paths (`.github/scripts/ci.py changes`), runs the offline delivery and verifier-selection contract tests (`python3 -B -m unittest discover -s .github/scripts -p 'test_*.py'`), and lints all workflows with a SHA-256-verified `actionlint` binary. When only `README.md` or `doc/**.md` changed (excluding `version-history.md`), it runs `go run ./tools/checkdocs` and omits platform jobs. An unknown diff base, a version-history change, a tag build, or a manual dispatch always runs the full matrix.
- **`Test` (`ubuntu-latest`, `windows-latest`, `macos-latest`)**: `gofmt -l .`, `go mod tidy -diff`, `go mod verify`, `go vet ./...`, JSON-summarized `go test ./...` and `CGO_ENABLED=0 go test ./...` (an empty suite fails), `go run ./tools/checkdocs`, the Android bridge template check (`tools/check-androidbridge.ps1` against the resolved `MyGo-Network` module, verifying the four Kotlin bridge sources and signing pins match the SDK byte for byte), and `go tool mygo vet .`.
- **`Race` (`ubuntu-latest`, `windows-latest`, `macos-latest`)**: Runs the complete `go test -race -timeout=45m ./...` suite in parallel with `Test` on every desktop host, including both large SQLite scenarios under instrumentation.
- **`Result`**: Confirms that every scheduled job succeeded for the change classification (`ci.py result`) and records `Full verification passed.` only when the complete code matrix ran.

### Verified source releases

`MyGo-MediaCore` publishes verified Go module source releases consumed via `go get github.com/YuanZhe-99/MyGo-MediaCore@vX.Y.Z` (`.github/workflows/release.yml`):

- **Sequence and preflight**: Push the release commit to `main` first and let its full `main` push CI (`Full verification`) pass; only then push the annotated `vX.Y.Z` tag. Preflight (`release.py preflight`) checks exact SemVer syntax, annotated tag identity and ancestry on `main`, a successful full `main` push CI run for the exact commit (a pull-request or documentation-only run cannot certify a release), monotonically increasing stable versions, and one non-empty matching section in both `doc/zh-cn/version-history.md` and `doc/en-us/version-history.md`.
- **Preview and non-destructive publication**: Manual `Release` dispatches and pull requests that change delivery scripts call `ci.yml` and upload a bilingual `release-preview` artifact without signing keys or publication. Only a pushed annotated `v*` tag runs `publish`, which stages or resumes a commit-matched draft with bilingual notes and a versioned `go get` command, audits the stored release, and never overwrites a conflicting draft or public release or moves `Latest` backwards.

### Runner selection

Hosted runners are the default, and pull requests always run on hosted runners. On trusted `main` or tag runs, `MYGO_MACOS_ARM64_RUNNER`, `MYGO_MACOS_X64_RUNNER` and `MYGO_LINUX_ARM64_RUNNER` select `github` or `self-hosted` for existing targets, and `MYGO_MACOS_RELEASE_RUNNER` selects a separate signing Mac where applicable. Provide a read-only `MYGO_RUNNER_READ_TOKEN` for the repository runner inventory. Before dispatch, `MYGO_RUNNER_FALLBACK=github` (the default) chooses the matching hosted platform if no eligible idle runner is available; set `stop` to fail instead. After dispatch, GitHub queues the selected job; cancel and rerun it if the machine goes offline.

Use isolated ephemeral workers restricted to trusted workflows, and configure access controls before registering a worker — labels alone cannot restrict access. Standard self-hosted labels must include OS, architecture and exactly one role: `mygo-native` for tests, `mygo-release` for signing, or `mygo-apple-lab` for the isolated Linux ARM64 job. Routing rejects machines labelled for more than one role.

### Native macOS builds vs. Linux-hosted Darwin verification

- **Native macOS runners**: `macos-latest` in `ci.yml` builds with Apple's toolchain and frameworks and runs the live `Test` and `Race` suites on macOS. It remains the authoritative macOS gate; Apple code signing and `.app`/`.dmg` packaging belong to downstream host applications.
- **Linux-hosted Darwin checks (`macos-under-linux.yml`)**: Run **macOS under Linux** manually on `main` with `hosted-arm64` (`ubuntu-24.04-arm`) or `hosted-x64` (`ubuntu-24.04`) for a single GitHub-hosted check, even when the lab is off. It builds every package for Darwin ARM64 / x86_64 with `CGO_ENABLED=0` (`go build -mod=readonly ./...`), links the `./config` test binary for both architectures, and verifies Mach-O structure and the requested architectures with the [owngoal verifier](https://github.com/owngoal-dev/xcodebuild-linux-action-arm64/releases). These runs use no Apple SDK, guest, signing keys, or release uploads and never replace native macOS checks.
- **Automatic stable verifier selection (`.github/scripts/owngoal.py`)**: Each run selects the highest published stable `vX.Y.Z` release across patch, minor, and major versions; drafts, pre-releases/previews, unpublished releases, and toolchain releases are excluded. The job fetches that tag once with object checks enabled, records the resolved tag and commit in its summary, captures the launcher's SHA-256 digest, and removes disposable binaries and the fetched checkout afterwards.
- **Optional isolated guest execution**: `configured` follows `MYGO_MACOS_UNDER_LINUX`. The default `off` disables this route, `manual` enables manual runs, and `shadow` also runs on pushes to `main`. Only a separately authorized, disposable Linux ARM64 worker with `MYGO_APPLE_LAB_APPROVED=true` may run a guest. The default `adapter` driver calls `/opt/mygo-lab/bin/macos-under-linux` with `--source`, `--output` and `--commit`. For `MYGO_APPLE_LAB_DRIVER=idroid`, provision an isolated guest at `/opt/mygo-lab/guest/root` and the matching `/opt/mygo-lab/guest/build-ikernel/ikernel`; the launcher comes from the same checkout as the verifier, the probe checks it against the digest captured at checkout, locks the guest, and requires `TestNormalizeSyncDeleteRecoveryDays` to pass. The operator must verify applicable Apple authorization before provisioning and discard the worker after the job. Native macOS checks and release signing stay separate.
