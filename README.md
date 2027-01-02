# MyGo-MediaCore

**MyGo-MediaCore** (`github.com/YuanZhe-99/MyGo-MediaCore`) is a domain-neutral Go module for local media libraries, pinned mutual-TLS peer streaming and synchronization, permanent AV1 optimization, managed transfers, and reusable MyGo host UI on **Windows, macOS, Linux, and Android**, built with [MyGo](https://github.com/egoist/mygo).

Host applications embed it to get triple-isolated SQLite WAL storage, zero-overwrite filesystem primitives, incremental scanning and template organization, capability-ranked loopback and peer playback, bilateral peer synchronization, multi-node backups, managed FFmpeg and aria2 runtimes, optional online adapter contracts with isolated website browsing and playback, independent viewing sessions, reactive download panels, and native Android playback, storage, and networking bridges. Domain naming, catalog-code matching, metadata providers, localization, branding, and platform permissions stay entirely with the host application.

**[English Documentation](doc/en-us/README.md)** · **[中文文档](doc/zh-cn/README.md)** · **[User Guide](doc/en-us/user-guide.md)** · **[用户指南](doc/zh-cn/user-guide.md)** · **[Package Index](doc/en-us/functions/INDEX.md)** · **[Changelog](doc/en-us/version-history.md)**

---

## Design Goals and Applicable Scenarios

- **Host-owned policy, shared engine**: A host installs one immutable `domain.DomainSpec` (and optionally a `fetchcore.Catalog`) at startup. Everything else — storage, scanning, playback, peers, sync, transfers, and UI panels — is generic and guarded by `guard/TestNoDomainLeak`.
- **Never lose user data**: Zero-overwrite moves, verified pre-migration snapshots with automatic rollback, mount-token root guards that pause instead of deleting, and separate private user data (`userdata.db`).
- **Private by default**: A loopback-only bearer-authenticated local API, pinned Ed25519 mutual TLS 1.3 between paired devices, explicit grants per operation, and no background network activity until a host enables remote access, synchronization, an overlay, or an explicit download.
- **One module across desktop and mobile**: The same Go packages serve desktop GUI hosts, headless or container daemons, and Android apps, with OS-specific mechanisms isolated behind `platform`, `safefs`, `androidhost`, and `download/transferhost`.

Typical hosts are personal media library apps, home-server or NAS daemons, and companion mobile apps that browse, stream, sync, back up, and download across a user's own paired devices.

## Supported Platforms

| Platform | Architectures | Host Targets | Concrete OS and Native Mechanisms |
|---|---|---|---|
| **Windows** | x64 (`amd64`), ARM64 (`arm64`) | Native MyGo GUI, headless node | `MoveFileExW` zero-overwrite renames, `LockFileEx` data-dir lock, Windows Credential Manager, `HKCU\...\Run` login autostart, hidden-console subprocesses, managed FFmpeg 9.1 and aria2, NVENC / QSV / AMF / SVT-AV1 probing, WebView2 isolated website views, `EasyTier MyGo` App Network Assistant and on-demand `no_tun` EasyTier `v2.7.2` |
| **macOS** | Apple silicon (`arm64`), Intel (`amd64`) | Native MyGo GUI, headless node | `renameatx_np(RENAME_EXCL)` zero-overwrite renames, `flock` data-dir lock, macOS Keychain, `~/Library/LaunchAgents` autostart, managed FFmpeg 9.1 and aria2 plus Homebrew discovery, WKWebView isolated website views, `utun` overlay subnet awareness, App Network Assistant and on-demand `no_tun` EasyTier `v2.7.2` |
| **Linux** | x64 (`amd64`), ARM64 (`arm64`) | Native MyGo GUI, headless / container daemon | `renameat2(RENAME_NOREPLACE)` zero-overwrite renames, `flock` data-dir lock, D-Bus Secret Service (`libsecret`) with headless availability probing, XDG autostart, managed FFmpeg 9.1 and aria2, optional WebKitGTK 6.0 isolated website views, container bridge filtering, App Network Assistant and on-demand `no_tun` EasyTier `v2.7.2` |
| **Android** | ARM64 (`arm64`, Android 10+ / API 29+) | Native MyGo mobile app (unified build) | AndroidX Media3 player view, AndroidX WebKit multi-profile isolated website views, activity-scoped brightness and player volume, MediaCodec AV1/HEVC/H.264 detection, Material You palette, Jetpack Window posture, Keystore + biometrics, SAF export, foreground transfer scheduler with 16 KB-aligned `libaria2c.so`, Binder App Network Assistant bridge, in-process `no_tun` `libeasytier_ffi.so` (`v2.7.2`), `ConnectivityManager` link snapshots |

Android peers are thin clients: they browse, stream, sync personal data, and download, while full bilateral file mirroring (`sync`) and AV1 encoding stay on desktop peers. See [Platform Notes](doc/en-us/platform-notes.md) for verification scope and limitations.

## Package Structure and Core Capabilities

| Layer | Packages | Primary Entry Points | What It Solves |
|---|---|---|---|
| **Process policy & identity** | `domain`, `identity`, `config` | `domain.Install`, `identity.MediaIDForCode`, `config.DefaultDataDir`, `config.LoadOrCreate` | Freezes host naming, catalog parsing, headers, markers, and backup magic; derives deterministic IDs |
| **Node engine & storage** | `core`, `storage`, `safefs`, `updater`, `platform` | `core.Open`, `core.OpenWithForeground`, `Node.CreateLibrary`, `Node.QueryLibrary`, `storage.Open`, `safefs.CheckRootHealth`, `updater.PrepareSafeUpgrade`, `platform.LockDataDir`, `platform.NewSecretStore` | Triple-database WAL store, verified snapshot upgrades, zero-overwrite file operations, OS locks and credentials |
| **Ingest & metadata** | `scanner`, `watcher`, `nfo`, `probe`, `organize`, `fetchcore` | `scanner.ScanLibraryWithOptions`, `watcher.New`, `nfo.ReadFile`, `probe.Analyze`, `organize.PlanLibrary`, `organize.ApplyPlanWithProgress`, `fetchcore.InstallCatalog` | Incremental scanning, stable event watching, NFO and poster discovery, dry-run organization with journaled undo, rate-limited metadata adapters that honor field locks |
| **Playback & AV1** | `resolver`, `streaming`, `ffmpegbin`, `optimizer` | `resolver.ResolveCandidatesWithCaps`, `streaming.NewManager`, `ffmpegbin.FindFFmpeg`, `ffmpegbin.Install`, `optimizer.ProbeEncoders` | Capability-ranked local and peer sources, loopback Range or live remux/transcode tickets, managed FFmpeg, verified permanent AV1 encoding with rollback |
| **Peers, sync & backup** | `peer`, `peersync`, `backup` | `peer.NewServer` (`/peer/v1/*`), `peer.NewNetworkManager`, `peer.PairingIntent`, `Node.PreviewPairing`, `Node.PairWithIntent`, `peersync.NewEngine`, `Engine.RequestLibrarySync`, `backup.ExportMetadataBundle`, `backup.RunRule` | Pinned mTLS pairing over direct, assistant, or overlay paths; tiered endpoints; explicit bilateral sync; selective backups and oplog replay |
| **Downloads** | `download`, `download/transferhost` | `download.NewQueue`, `download.NewCenter`, `download.Install`, `transferhost.NewHost` | Direct HTTP, managed or external aria2 RPC, encrypted peer delegation, `.owner`-verified staging, Android foreground transfers |
| **Online adapters & website playback** | `online`, `online/web`, `mediagui` | `online.Adapter`, `online.BrowsePages`, `web.New`, `web.Request`, `mediagui.WebsitePlayer`, `mediagui.NewPageRenderer` | Optional browse, category, search, playback, and magnet contracts; origin-scoped sessions, document loading, checked playback relay, and isolated embedded website players ([details](doc/en-us/online-adapters.md)) |
| **Independent viewing** | `watchparty` | `watchparty.Listen`, `watchparty.Join`, `watchparty.Decline` | Single-use invitations, certificate-bound encrypted controls, separate sources and progress per viewer ([details](doc/en-us/watchparty.md)) |
| **Local API, UI & mobile** | `server`, `mediagui`, `androidhost`, `privacy` | `server.NewWithToken` (`/api/v1/*`), `mediagui.DownloadPanel`, `mediagui.GroupTasks`, `mediagui.TaskLog`, `androidhost.NewHost`, `androidhost.RegisterNetworkBridge`, `androidhost.NewExoPlayerView`, `privacy.LockState` | Bearer-authenticated HTTP/SSE API, host-localized reactive panels, Android playback/storage/network bindings, PIN app lock with cooldown |

Repository quality is enforced by `guard` (domain-neutrality scan over every path and UTF-8 file) and `tools/checkdocs` (bilingual documentation mirror). The [Package Index](doc/en-us/functions/INDEX.md) lists every package and its exported entry points.

### Capability Highlights

- **Safe storage and upgrades**: `catalog.db` holds only a lightweight availability index (never titles, covers, synopses, or paths); `media.db` holds local works, editions, files, field locks, peer endpoints, and download records; `userdata.db` holds private favorites, ratings, per-edition progress, watch history, and the oplog. Any pending migration requires a verified `VACUUM INTO` snapshot first, interrupted upgrades roll back on the next open, and `updater.DefaultMaxBackups` (`7`) bounds retained snapshots.
- **Non-destructive ingest**: Unreadable, missing, or token-mismatched library roots and mass-vanish thresholds pause a library under a root guard instead of deleting records; local guards resume only on explicit user action. Organization plans are dry-run first, then journaled, hash-verified across volumes, and undoable per batch.
- **Peer mesh and sync**: Each device exchanges a unified `4x4` MyGo `NodeID` (`MyGo-Network/nodeid`) while existing 32-hex `identity.NodeID` keys and certificate pins persist. Pairing grants streaming, delegated downloads, personal-data sync, and desktop AV1 assistance; symmetric file sync requires a durable invitation and explicit recipient library selection. Endpoints dial in local-manual > peer-shared-manual > auto-discovered order, and each overlay path keeps its shared network ID so identical addresses on different networks stay distinct.
- **Optional online and website playback**: `online` defines provider-free contracts with source-scoped references, pagination, expiry checks, and link redaction; no provider, request, background job, playback, or download is enabled by the module. `online/web` adds per-origin policies, isolated sessions, bounded document readiness waits, and checked playback relay. `mediagui` embeds the original website player in a fresh isolated engine profile on Windows, macOS, Linux, and Android, or hands playback back to the host when no isolated engine is available.
- **Independent viewing**: `watchparty` coordinates selection, play/pause, and opt-in seek following between viewers who keep their own libraries, sources, decoders, and progress. Only an explicit `watchparty.Listen` opens a listener.

## Installation, Import, and Version Compatibility

Add the module to a Go `1.27.5+` project at the current published tag:

```bash
go get github.com/YuanZhe-99/MyGo-MediaCore@v0.7.1
```

| Requirement | Pinned / Verified Version | Notes |
|---|---|---|
| Go toolchain | `1.27.5+` | Matches `go.mod`; `mygo` runs through `go tool mygo` |
| `github.com/egoist/mygo` | `v1.0.0-beta.20` | UI runtime, native bindings, secret store abstraction, web views |
| `github.com/YuanZhe-99/MyGo-UI` | `v0.3.1` | Window-local reactive helpers used only by `mediagui` |
| `github.com/YuanZhe-99/MyGo-Network` | `v0.4.0` | `4x4` `NodeID`, App Network Assistant client, arbitration, EasyTier core cache, overlay dialing, Android bridge templates |
| `github.com/YuanZhe-99/MyGo-Helper` | `v0.1.2` | Atomic filesystem and authenticated IPC utilities |
| `modernc.org/sqlite` | `v1.64.0` | Pure-Go SQLite (no CGO required) |

Headless and daemon hosts import storage, ingest, playback, peer, sync, backup, and download packages without UI dependencies; only `mediagui` and `androidhost` pull in MyGo UI or native bindings. `guard` and `tools/checkdocs` are repository checks and are not imported by hosts.

## Minimal Runnable Example

Install the host's immutable `domain.DomainSpec` once at process startup before opening a store or node, hold the OS data-directory lock for the node's lifetime, and start the loopback API if needed:

```go
package main

import (
	"context"
	"log"
	"os/signal"
	"syscall"

	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/core"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/platform"
	"github.com/YuanZhe-99/MyGo-MediaCore/server"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	spec := domain.Default()
	spec.Name = "Example Media Host"
	spec.DataName = "Example-Media-Host"
	spec.AppID = "org.example.mediahost"
	domain.Install(spec)

	dataDir, err := config.DefaultDataDir("")
	if err != nil {
		log.Fatal(err)
	}
	unlock, err := platform.LockDataDir(dataDir)
	if err != nil {
		log.Fatal(err)
	}
	defer unlock()

	node, err := core.Open(ctx, dataDir, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer node.Close()

	secrets := platform.NewSecretStore("")
	node.SetSecretStore(&secrets)
	if err := node.StartNetwork(core.NetworkOptions{}); err != nil {
		log.Fatal(err)
	}
	if err := node.Downloads.Start(ctx, "Downloads", func() (string, string) {
		return "Transfers active", "Downloading requested files"
	}); err != nil {
		log.Fatal(err)
	}

	api, err := server.NewWithToken(node, "")
	if err != nil {
		log.Fatal(err)
	}
	if err := api.Start("127.0.0.1:0"); err != nil {
		log.Fatal(err)
	}
	defer api.Shutdown(context.Background())

	<-ctx.Done()
}
```

GUI hosts that hide windows should open the node with `core.OpenWithForeground` and report visibility through `Node.SetForeground` so routine discovery and maintenance pause while hidden. Step-by-step integration for library scanning and organization, pairing and bilateral sync, AV1 optimization, download panels, online adapters and website playback, independent viewing, Android wiring, and safe upgrades is in the **[User Guide](doc/en-us/user-guide.md)** ([中文用户指南](doc/zh-cn/user-guide.md)).

## Platform Differences, Constraints, and Security Boundaries

The library works locally. Enabling remote access, synchronization, or an overlay can start advertisements, discovery, readiness checks, and retries without another user action; authorized transfers hold separate wake leases.

- **Host and thread boundaries**: Hosts own all copy, catalogs, providers, websites, colors, navigation, and window lifetimes. `mediagui` views are window-local and receive host callbacks; background results return to the UI thread through `Window.Update` or UI context posting. Hold `platform.LockDataDir` for as long as a node or schema upgrade runs.
- **Local API isolation**: `server.Server` refuses non-loopback binds unless remote access is enabled and requires an in-memory bearer token of at least 32 printable ASCII characters (`server.NewWithToken` generates 256 bits when none is supplied) on every `/api/v1/*` request. Tokens are never written to disk or logs.
- **Peer security**: Rate-limited `GET /api/v1/peer/discover` exposes only public identity information; treat discovery as a hint and confirm the application and certificate before sending a pairing code. Protected `/peer/v1/*` operations require pinned TLS 1.3 client authentication plus the applicable grant. Proxy TUNs, container bridges, and RFC 2544 Fake-IP (`198.18.0.0/15`) addresses are never advertised. A legacy `403 peer_revoked` alone leaves local trust and data intact.
- **Explicit on-demand downloads only**:
  - `ffmpegbin.Install` downloads pinned GPL-3.0 FFmpeg 9.1 archives from [FFmpeg-Builds](https://github.com/FFmpeg-Builds/FFmpeg-Builds) (Windows/Linux) or [Martin Riedl FFmpeg Builds](https://ffmpeg.martin-riedl.de/) (macOS) only on explicit user action, verifying SHA-256 digests and PE/ELF/Mach-O headers before placing executables in `<dataDir>/bin`.
  - `download.Install` downloads the pinned Motrix `aria2` (`1.37.0-motrix.30`) archive from [motrixapp/aria2](https://github.com/motrixapp/aria2) only on explicit user action, and `download.RefreshTrackers` fetches [ngosang/trackerslist](https://github.com/ngosang/trackerslist) over HTTPS only when requested. Managed BitTorrent tasks disable DHT, PEX, and LPD and route tracker announces through a local bridge.
  - Standalone desktop EasyTier networking (`MyGo-Network/etcores`) downloads pinned official EasyTier `v2.7.2` archives from [EasyTier/EasyTier](https://github.com/EasyTier/EasyTier) into the shared per-user MyGo cache only when a user joins an enabled desktop profile not already covered by the App Network Assistant, verifying exact SHA-256 checksums; network secrets are write-only and passed solely via `ET_NETWORK_SECRET`.
- **Website isolation**: Embedded website views use a fresh, randomly named, untrusted engine profile with no JavaScript bridge to Go. Closing a view destroys it and clears its site data; Android may retire a loaded profile only after the next process start, and the module retries deletion on its first browser initialization.
- **Data separation and redaction**: Provider and external-RPC credentials live in the OS credential store (`platform.SecretStore`). Task logs (`storage.RedactLog`), diagnostic bundles (`Node.ExportDiagnosticsBundle`), and OS notifications (`privacy.FormatRedactedNotification`) scrub filesystem paths and secrets. Peers never supply file paths, executable names, engine arguments, or RPC secrets.

## Development, Verification, and Documentation

Run the standalone verification gate from a clean checkout with `GOWORK=off` and cleared `GOFLAGS`:

```bash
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

- **Race detector**: Requires a CGO-capable target supported by Go's race runtime (`linux/amd64`, `linux/arm64`, `darwin/arm64`, `darwin/amd64`, `windows/amd64`); allow 45 minutes for the two 50,000-row SQLite scale scenarios.
- **Optional tools**: `ffmpeg`/`ffprobe` and `aria2c` for live media and transfer checks; Android SDK/NDK (`ANDROID_NDK_HOME`) and Rust when building `libaria2c.so` (`tools/build_android_aria2.sh`) and `libeasytier_ffi.so` (`tools/build_android_easytier.sh`).

CI pipelines, native macOS vs. Linux-hosted Darwin verification, and joint workspace rules are described in [Development](doc/en-us/development.md).

### Documentation Navigation

- **English (`doc/en-us/`)**: [Documentation Home](doc/en-us/README.md) · [User Guide](doc/en-us/user-guide.md) · [Architecture](doc/en-us/architecture.md) · [Downloads & Staging](doc/en-us/downloads.md) · [Online Adapters](doc/en-us/online-adapters.md) · [Independent Viewing](doc/en-us/watchparty.md) · [Platform Notes](doc/en-us/platform-notes.md) · [Development & CI](doc/en-us/development.md) · [Package Index](doc/en-us/functions/INDEX.md) · [Third-Party Dependencies](doc/en-us/third-party.md) · [Translation Guide](doc/en-us/translation-guide.md) · [Version History](doc/en-us/version-history.md)
- **简体中文 (`doc/zh-cn/`)**: [文档首页](doc/zh-cn/README.md) · [用户指南](doc/zh-cn/user-guide.md) · [架构设计](doc/zh-cn/architecture.md) · [下载与暂存](doc/zh-cn/downloads.md) · [在线适配器](doc/zh-cn/online-adapters.md) · [多人同看](doc/zh-cn/watchparty.md) · [平台说明](doc/zh-cn/platform-notes.md) · [开发与持续集成](doc/zh-cn/development.md) · [包索引](doc/zh-cn/functions/INDEX.md) · [第三方依赖](doc/zh-cn/third-party.md) · [翻译指南](doc/zh-cn/translation-guide.md) · [版本历史](doc/zh-cn/version-history.md)

## Third-Party Components and License

MyGo-MediaCore is licensed under **[AGPL-3.0-only](LICENSE)**.

- **MIT**: [MyGo](https://github.com/egoist/mygo), [MyGo-UI](https://github.com/YuanZhe-99/MyGo-UI), [MyGo-Network](https://github.com/YuanZhe-99/MyGo-Network), and [MyGo-Helper](https://github.com/YuanZhe-99/MyGo-Helper).
- **BSD-3-Clause**: Go standard and extended libraries, [modernc.org/sqlite](https://gitlab.com/cznic/sqlite), [fsnotify](https://github.com/fsnotify/fsnotify), and [ulikunitz/xz](https://github.com/ulikunitz/xz).
- **Apache-2.0 (Android)**: [AndroidX Media3](https://developer.android.com/media/media3), AndroidX Window, AndroidX WebKit, and [ZXing](https://github.com/zxing/zxing).
- **Separate programs**: [FFmpeg](https://ffmpeg.org/) (GPL-3.0), [aria2](https://aria2.github.io/) (GPL-2.0-or-later with OpenSSL linking exceptions), and [EasyTier](https://github.com/EasyTier/EasyTier) (LGPL-3.0-or-later) run as separate processes on desktop and are never committed or bundled in source or desktop releases. Android redistributors bundling `libaria2c.so` and `libeasytier_ffi.so` must provide corresponding source, build scripts, and notices.

See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) and [doc/en-us/third-party.md](doc/en-us/third-party.md) for full attribution and redistribution terms.
