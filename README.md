# MyGo-MediaCore

**MyGo-MediaCore** (`github.com/YuanZhe-99/MyGo-MediaCore`) is a domain-neutral local media library, mutual-TLS peer transport, permanent AV1 optimization, and transfer service module for **Windows, macOS, Linux, and Android**, built in Go with [MyGo](https://github.com/egoist/mygo).

It provides host applications with triple-isolated SQLite WAL storage, zero-overwrite filesystem primitives, incremental scanning and template organization, capability-ranked loopback and peer playback streaming, bilateral peer synchronization, multi-node backups, managed FFmpeg and aria2 runtime helpers, reusable reactive UI panels, and native Android playback and storage bridges—while keeping all domain naming, catalog matching, metadata providers, localization, and platform permissions strictly owned by the host application.

**[English Documentation](doc/en-us/README.md)** · **[中文文档](doc/zh-cn/README.md)** · **[User Guide](doc/en-us/user-guide.md)** · **[用户指南](doc/zh-cn/user-guide.md)** · **[Changelog](doc/en-us/version-history.md)**

---

## Supported Platforms

| Platform | Architectures | Host Targets | Platform Mechanisms & Notes |
|---|---|---|---|
| **Windows** | x64 (`amd64`), ARM64 (`arm64`) | Native MyGo GUI, headless node | `MoveFileExW` zero-overwrite renames, `LockFileEx` data-dir lock, Windows Credential Manager, `HKCU\...\Run` login autostart, hidden-console subprocesses, managed FFmpeg 9.1 & aria2, NVENC / QSV / AMF / SVT-AV1 probing, `EasyTier MyGo` Assistant & on-demand `no_tun` EasyTier `v2.7.2` |
| **macOS** | Apple silicon (`arm64`), Intel (`amd64`) | Native MyGo GUI, headless node | `renameatx_np(RENAME_EXCL)` zero-overwrite renames, `flock` data-dir lock, macOS Keychain, `~/Library/LaunchAgents` autostart, managed FFmpeg 9.1 & aria2 plus Homebrew binary discovery, `utun` overlay subnet awareness, `EasyTier MyGo` Assistant & on-demand `no_tun` EasyTier `v2.7.2` |
| **Linux** | x64 (`amd64`), ARM64 (`arm64`) | Native MyGo GUI, headless / container daemon | `renameat2(RENAME_NOREPLACE)` zero-overwrite renames, `flock` data-dir lock, D-Bus Secret Service (`libsecret`) with headless availability probing, XDG `~/.config/autostart`, managed FFmpeg 9.1 & aria2, container bridge filtering, `EasyTier MyGo` Assistant & on-demand `no_tun` EasyTier `v2.7.2` |
| **Android** | ARM64 (`arm64`, Android 10+ / API 29+) | Native MyGo mobile app (unified full-featured build) | AndroidX Media3 / ExoPlayer view, activity-scoped brightness & player volume, MediaCodec hardware AV1/HEVC/H.264 detection, Material You dynamic palette, Jetpack Window foldable posture, Keystore + biometrics, SAF archiving, foreground transfer scheduler + 16 KB-aligned `libaria2c.so`, `MyGoIdentityProvider` consensus, Binder `Os.socketpair` App Network Assistant (VPN Mode A & non-VPN userspace Mode B), bundled in-process `no_tun` `libeasytier_ffi.so` (`v2.7.2`), & `ConnectivityManager` link snapshots |

## Key Features

### Host-Isolated Catalog, Incremental Scanning & Safe Storage
- **Immutable domain isolation (`domain`, `guard`)**: A host application installs one `domain.DomainSpec` at process startup to define its catalog-code parser, ID hash prefixes, HTTP headers, root marker filenames, and backup magic bytes. Automated repository guards (`guard/TestNoDomainLeak`) enforce zero downstream product or provider leakage.
- **Triple-isolated SQLite WAL architecture (`storage`, `updater`)**: Separates `catalog.db` (lightweight peer availability index containing zero titles, covers, synopses, or file paths), `media.db` (local works, editions, media files, field locks, peer endpoints, and download records), and `userdata.db` (private favorites, ratings, per-edition playback progress, watch history, and oplog). Pending schema migrations require a verified `VACUUM INTO` pre-migration snapshot with automatic interrupted-upgrade rollback and bounded retention (`updater.DefaultMaxBackups = 7`).
- **Zero-overwrite filesystem & mount guards (`safefs`, `scanner`, `watcher`, `nfo`, `organize`, `fetchcore`)**: Atomic no-overwrite moves, mount-token `CheckRootHealth` guards that pause libraries instead of deleting records when NAS or external drives disconnect, an event-driven `watcher` with stability checks and periodic reconciliation, incremental `scanner` with Kodi-compatible `<movie>` NFO and poster discovery, dry-run path template `organize` with journaled cross-volume moves and batch undo, and rate-limited `fetchcore` adapter orchestration honoring user field locks.

### Playback Resolution, Loopback Streaming & Permanent AV1 Optimization
- **Capability-ranked playback & failover (`resolver`, `streaming`)**: Ranks local files and authorized remote peer sources by availability, codec support, resolution, network RTT, and user policy, issuing ephemeral loopback tickets for HTTP `Range` direct play or on-demand FFmpeg live remux/transcode without modifying source files, with timeline-safe failover if a peer disconnects mid-playback.
- **Unified FFmpeg discovery & managed runtime (`ffmpegbin`)**: Resolves FFmpeg and FFprobe across custom paths, private `<dataDir>/bin` managed installs, application bundles, `PATH`, fresh Windows registry paths and package managers (WinGet, Scoop, Chocolatey), and macOS/Linux Homebrew prefixes, plus optional user-initiated SHA-256-verified installation of FFmpeg 9.1 archives.
- **Verified permanent AV1 pipeline (`optimizer`)**: Concurrently probes hardware and CPU encoders (`av1_nvenc`, `av1_qsv`, `av1_amf`, `libsvtav1`, `libaom-av1`) using synthetic `256x256` frames, verifies encoded output via VMAF/SSIM and duration/stream integrity checks, preserves originals in a bounded recovery area for one-click rollback, and supports distributed encoding across paired desktop peers.

### Mutual-TLS 1.3 Peer Mesh, Coordinated Overlay Networking, Sync & Backups
- **Unified `4x4` MyGo `NodeID` & pinned mutual TLS (`identity`, `peer`)**: Preserves existing 32-hex `identity.NodeID` database primary keys and Ed25519 TLS 1.3 certificate pinning across upgrades while exchanging and persisting each device's unified 64-bit `4x4` MyGo `NodeID` (`xxxx xxxx xxxx xxxx` via `MyGo-Network/nodeid`, including live runtime Android consensus updates). Single-use pairing invites (`<= 340`-byte QR URIs) and `PairWithPeer` accept direct IPs, hostnames, `http(s)://`/`tcp://` URLs, or `4x4` `NodeID`s.
- **Peer connectivity (`peer`, `core`, `MyGo-Network`)** — A persisted TCP listener serves pinned mTLS over direct paths, the optional App Network Assistant and standalone `no_tun` EasyTier. LAN mDNS shares the standard service port. Discovery views read snapshots without DNS probes. Explicit refresh, pairing and recovery can query the network. Each overlay path carries its shared `NetworkID` so identical addresses on different networks remain distinct. Local overrides precede peer-supplied manual and automatic endpoints.
- **Default peer grants & explicit bilateral file sync (`peersync`)**: Pairing automatically grants streaming (`stream`), delegated downloads, personal-data oplog sync, and desktop AV1 worker assistance across regular local libraries (excluding internal `<dataDir>/cache/offline` caches). Full symmetric file synchronization (`sync`) requires a durable `sync_requests` invitation and explicit target-library selection by the recipient, supports resumable `.part`/`.meta` range transfers, live inbound/outbound `TransferProgress`, bilateral unlink notifications, and authenticated unpair and independent confirmation of remote revocation.
- **Selective multi-node backup & user-data sync (`backup`)**: Supports `index_only`, `metadata_only`, `full`, `favorites`, and `rule` backup modes over mTLS, passphrase-encrypted portable metadata bundles, non-destructive restore drills, and paginated `userdata_oplog` replay ordered by rewatch epoch, revision, and device.

### Managed & Delegated Downloads, Reusable UI & Mobile Host Bindings
- **Unified local & peer download center (`download`, `download/transferhost`)**: Dispatches direct HTTP transfers, managed private `aria2c` RPC tasks (BitTorrent with DHT/PEX/LPD disabled and tracker announces bridged locally), external RPC tasks, and encrypted `download_outbox` delegations to paired devices, isolating in-flight data inside `.owner`-verified staging directories before zero-overwrite import.
- **Host-localized reactive UI & Android bridges (`mediagui`, `androidhost`, `server`, `platform`, `privacy`)**: Provides window-local MyGo views for combined or split download queues and device preferences (`DownloadPanel`, `DownloadDraft`), task grouping and path-redacted scrollable logs (`GroupTasks`, `TaskLog`), redacted sync warnings, an extensible bearer-authenticated `/api/v1/*` HTTP/SSE server, PIN app lock with brute-force cooldown, and Android Media3/Keystore/posture/SAF native bindings.

## Installation & Quick Start

Add the module to a Go `1.27.5+` project at the current release tag:

```bash
go get github.com/YuanZhe-99/MyGo-MediaCore@v0.6.0
```

### Minimal Host Bootstrap

Install the host's immutable `domain.DomainSpec` (and optional `fetchcore.Catalog`) once at process startup before opening a store or node, hold the OS data-directory lock for the node's lifetime, and start the loopback API server if needed:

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

For full walkthroughs covering library scanning, template organization, mTLS device pairing, bilateral sync requests, AV1 optimization, download views, and Android host integration, see the **[User Guide](doc/en-us/user-guide.md)** ([中文用户指南](doc/zh-cn/user-guide.md)).

## Host Integration & API Quick Reference

| Layer | Packages | Primary Entry Points & Surfaces |
|---|---|---|
| **Process Policy & IDs** | `domain`, `identity`, `config` | `domain.Install`, `identity.MediaIDForCode`, `config.LoadOrCreate` |
| **Node Engine & Storage** | `core`, `storage`, `safefs`, `updater` | `core.Open`, `Node.CreateLibrary`, `Node.QueryLibrary`, `storage.Open`, `safefs.CheckRootHealth`, `updater.PrepareSafeUpgrade` |
| **Ingest & Metadata** | `scanner`, `watcher`, `nfo`, `probe`, `organize`, `fetchcore` | `scanner.ScanLibraryWithOptions`, `watcher.New`, `nfo.ReadFile`, `probe.Analyze`, `organize.PlanLibrary`, `fetchcore.InstallCatalog` |
| **Playback & AV1** | `resolver`, `streaming`, `ffmpegbin`, `optimizer` | `resolver.ResolveCandidatesWithCaps`, `streaming.NewManager`, `ffmpegbin.FindFFmpeg`, `ffmpegbin.Install`, `optimizer.ProbeEncoders` |
| **Peers, Sync & Backup** | `peer`, `peersync`, `backup` | `peer.NewServer` (`/peer/v1/*`), `peer.NewNetworkManager`, `peer.PairingIntent`, `Node.PreviewPairing`, `Node.PairWithIntent`, `Node.RemoteAccessError`, `peersync.NewEngine`, `Engine.RequestLibrarySync`, `backup.ExportMetadataBundle`, `backup.RunRule` |
| **Optional online adapters** | `online`, `online/web`, `mediagui` | [Host contracts and offline examples](doc/en-us/online-adapters.md) for channels, categories, pagination, search, playback resolution and magnet review. No configured services or automatic downloads. |
| **Watching together** | `watchparty` | [Independent viewing sessions](doc/en-us/watchparty.md) with single-use invitations, encrypted controls and separate sources and progress. Only an explicit `watchparty.Listen` opens a listener. |
| **Downloads** | `download`, `download/transferhost` | `download.NewQueue`, `download.NewCenter`, `download.Install`, `transferhost.NewHost` |
| **Local API, UI & OS** | `server`, `mediagui`, `androidhost`, `platform`, `privacy` | `server.NewWithToken` (`/api/v1/*`), `mediagui.DownloadPanel`, `mediagui.GroupTasks`, `androidhost.NewHost`, `androidhost.RegisterNetworkBridge`, `androidhost.NewExoPlayerView`, `platform.LockDataDir`, `privacy.LockState` |

## Build & Verification from Source

### Prerequisites

- **Go 1.27.5+** (`mygo` is invoked automatically via `go tool mygo`).
- **CGO-capable toolchain** when running `go test -race` (supported on `linux/amd64`, `linux/arm64`, `darwin/arm64`, `darwin/amd64`, and `windows/amd64`).
- **Optional external tools**: `ffmpeg`/`ffprobe` and `aria2c` on `PATH` (or installed privately into `<dataDir>/bin`) for live media transcoding, AV1 encoding, and managed download integration checks.
- **Optional Android native toolchain**: Android SDK & NDK (`ANDROID_NDK_HOME`) and Rust (`cargo`) when building the unified Android native libraries (`libaria2c.so` via `tools/build_android_aria2.sh` and `libeasytier_ffi.so` via `tools/build_android_easytier.sh`).

### Verification Gate

Run all checks from a standalone checkout with `GOWORK=off`:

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

See [doc/en-us/development.md](doc/en-us/development.md) for SQLite 50,000-row scale test timeouts, domain-isolation guard checks, and external `go.work` joint development rules.

## Network Access, Privacy & Security

The library works locally. Enabling remote access, synchronization or an overlay can initiate advertisements, discovery, readiness checks and retries without another user action. Hosts can call `core.OpenWithForeground` and `Node.SetForeground` to pause routine work while hidden. Authorized transfers have separate wake leases.

- **Local API isolation**: `server.Server` binds loopback interfaces only unless remote access is explicitly enabled, and requires a 256-bit in-memory bearer token on every `/api/v1/*` request. Tokens are never written to disk or logs.
- **Peer security** — Rate-limited `GET /api/v1/peer/discover` exposes public identity information on the peer listener. Treat discovery as a hint. Confirm the selected application and certificate before sending a pairing code. Protected peer operations require pinned TLS 1.3 client authentication and the applicable grants. A legacy `403 peer_revoked` alone leaves local trust and data intact.
- **Explicit on-demand binary & tracker downloads**:
  - `ffmpegbin.Install` downloads pinned GPL-3.0 FFmpeg 9.1 archives from [FFmpeg-Builds](https://github.com/FFmpeg-Builds/FFmpeg-Builds) (Windows/Linux) or [Martin Riedl FFmpeg Builds](https://ffmpeg.martin-riedl.de/) (macOS) only on explicit user action, verifying SHA-256 digests and PE/ELF/Mach-O headers before placing executables in `<dataDir>/bin`.
  - `download.Install` downloads pinned Motrix `aria2` (`1.37.0-motrix.30`) archives from [motrixapp/aria2](https://github.com/motrixapp/aria2) only on explicit user action, and `download.RefreshTrackers` fetches [ngosang/trackerslist](https://github.com/ngosang/trackerslist) over HTTPS only when requested.
  - Standalone desktop EasyTier networking (`MyGo-Network/etcores`) downloads pinned official EasyTier `v2.7.2` archives from [EasyTier/EasyTier](https://github.com/EasyTier/EasyTier) into the shared per-user MyGo cache only when a user joins an enabled desktop profile that is not already covered by `EasyTier MyGo`, verifying exact SHA-256 checksums before unpacking; secrets are write-only and passed solely via `ET_NETWORK_SECRET`.
  - Managed BitTorrent tasks disable DHT, peer exchange (PEX), and local peer discovery (LPD), routing tracker announces through a local bridge.
- **Data separation & redaction**: `catalog.db` never stores titles, covers, synopses, or file paths. Provider and external-RPC credentials live in the OS native credential store (`platform.SecretStore`). Task logs (`storage.RedactLog`), diagnostic bundles (`Node.ExportDiagnosticsBundle`), and OS notifications (`privacy.FormatRedactedNotification`) scrub local filesystem paths and secrets.

## Documentation

- **For Integrators & Operators**: [User Guide](doc/en-us/user-guide.md) · [Downloads & Staging](doc/en-us/downloads.md) · [Platform Notes](doc/en-us/platform-notes.md) · [Dependencies & Notices](doc/en-us/third-party.md) · [Version History](doc/en-us/version-history.md)
- **For Developers**: [Documentation Home](doc/en-us/README.md) · [Architecture](doc/en-us/architecture.md) · [Package & Function Index](doc/en-us/functions/INDEX.md) · [Development & Verification](doc/en-us/development.md) · [Translation Guide](doc/en-us/translation-guide.md)
- **中文文档**: [文档首页](doc/zh-cn/README.md) · [用户与接入指南](doc/zh-cn/user-guide.md) · [架构设计](doc/zh-cn/architecture.md) · [下载与暂存](doc/zh-cn/downloads.md) · [平台说明](doc/zh-cn/platform-notes.md) · [开发指南](doc/zh-cn/development.md)

## Acknowledgements

- **[MyGo](https://github.com/egoist/mygo)** — Native cross-platform Go UI framework and build toolchain (MIT).
- **[MyGo-UI](https://github.com/YuanZhe-99/MyGo-UI)** — Shared reactive UI helpers and scroll state utilities (MIT).
- **[MyGo-Network](https://github.com/YuanZhe-99/MyGo-Network)** & **[MyGo-Helper](https://github.com/YuanZhe-99/MyGo-Helper)** — Unified `4x4` `NodeID`, `mygo-netbridge/v1` App Network Assistant client, duplicate-mesh arbitration, overlay-aware dialing, and atomic filesystem/IPC utilities (MIT).
- **[modernc.org/sqlite](https://gitlab.com/cznic/sqlite)** — Pure-Go SQLite driver powering the triple-database store (BSD-3-Clause).
- **[fsnotify](https://github.com/fsnotify/fsnotify)** — Direct dependency `v1.10.1` for filesystem notifications (BSD-3-Clause).
- **[AndroidX Media3](https://developer.android.com/media/media3), Jetpack Window & [ZXing](https://github.com/zxing/zxing)** — Native Android playback, foldable posture detection, and QR pairing scanner libraries (Apache-2.0).
- **[FFmpeg](https://ffmpeg.org/)**, **[aria2](https://aria2.github.io/)** & **[EasyTier](https://github.com/EasyTier/EasyTier)** — External runtime programs and Android native libraries for media probing/encoding, managed transfers, and zero-privilege `no_tun` overlay meshes.

## License

MyGo-MediaCore is licensed under **[AGPL-3.0-only](LICENSE)**. Shared UI and networking foundations (`MyGo`, `MyGo-UI`, `MyGo-Network`, and `MyGo-Helper`) are licensed under MIT; Go standard and extended libraries, `modernc.org/sqlite`, `github.com/fsnotify/fsnotify`, and `github.com/ulikunitz/xz` are licensed under BSD-3-Clause; AndroidX Media3, AndroidX Window, and ZXing libraries are licensed under Apache-2.0. External desktop executables (`FFmpeg` under GPL-3.0, `aria2` under GPL-2.0-or-later with OpenSSL linking exceptions, and `EasyTier` under LGPL-3.0-or-later) run as separate processes and are not committed or bundled in source or desktop releases; Android redistributors bundling `libaria2c.so` and `libeasytier_ffi.so` must provide corresponding source, build scripts, and notices. See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) and [doc/en-us/third-party.md](doc/en-us/third-party.md) for full attribution and redistribution terms.
