# User Guide

This guide walks host application developers and headless node operators through integrating `github.com/YuanZhe-99/MyGo-MediaCore`, configuring process policy, managing local media libraries, serving loopback and peer playback streams, probing and running permanent AV1 optimization, pairing devices over mutual TLS 1.3, mounting download UI panels, and wiring Android native services.

## 1. Installation and Host Initialization

Add `MyGo-MediaCore` to your Go `1.27.5+` module:

```bash
go get github.com/YuanZhe-99/MyGo-MediaCore@v0.1.7
```

Every process embedding `MyGo-MediaCore` follows a strict four-step startup order so persisted IDs, SQLite databases, and peer listeners remain consistent:

1. **Freeze process policy (`domain.Install`)**: Call `domain.Install(spec)` once before `core.Open` or any call to `domain.Current()`. Changing `WorkHashPrefix`, `RootHashPrefix`, `Scheme`, `PairPrefix`, or `BundleMagic` on an existing installation would split deterministic IDs or reject existing root markers and backup bundles. If your host registers external metadata adapters, call `fetchcore.InstallCatalog(catalog)` during the same startup phase; by default, only local NFO and poster sidecars are enabled.
2. **Acquire the data-directory lock (`platform.LockDataDir`)**: Prevents a desktop GUI instance and a `--headless` daemon from opening the same SQLite WAL files or peer port concurrently.
3. **Open the node (`core.Open`)**: Loads or generates `node.json`, verifies or rolls back any interrupted schema upgrade (`db/.schema-upgrading`), opens `catalog.db`, `media.db`, and `userdata.db`, reconciles stale tasks and file-safety journals, prunes excess `upgrade-backup-*` snapshots beyond `updater.DefaultMaxBackups` (`7`), and starts background file watching and peer listeners when enabled.
4. **Attach OS credentials and start downloads**: Connect `platform.NewSecretStore("")` via `node.SetSecretStore(&secrets)` and invoke `node.Downloads.Start` once credentials (and Android native bridges on mobile) are ready.

```go
spec := domain.Default()
spec.Name = "Media Host"
spec.DataName = "Media-Host"
spec.AppID = "org.example.mediahost"
domain.Install(spec)

unlock, err := platform.LockDataDir(dataDir)
if err != nil {
	return err
}
defer unlock()

node, err := core.Open(ctx, dataDir, nil)
if err != nil {
	return err
}
defer node.Close()

secrets := platform.NewSecretStore("")
node.SetSecretStore(&secrets)
if err := node.Downloads.Start(ctx, "Downloads", func() (string, string) {
	return "Transfers active", "Running background transfers"
}); err != nil {
	return err
}
```

### Desktop Login Autostart

Desktop hosts can register user-space login autostart without administrator privileges via `platform.BuildAutostartSpec` and `platform.ApplyAutostart` (writing `HKCU\Software\Microsoft\Windows\CurrentVersion\Run` on Windows, `~/Library/LaunchAgents/<LaunchLabel>.plist` on macOS, or `~/.config/autostart/<DesktopFile>` on Linux). Autostart passes `platform.LoginLaunchArg` (`--mygo-opened-at-login`) so the desktop app starts quietly in the system tray while holding the single-instance lock.

## 2. Managing Libraries, Scanning, and Safe Organization

### Creating and Scanning Libraries

Register one or more filesystem directories (local disks or mounted NAS shares) as a library and run an incremental scan:

```go
lib, err := node.CreateLibrary(ctx, core.CreateLibraryInput{
	Name:         "Main Archive",
	Roots:        []string{"/srv/media/archive"},
	PathTemplate: organize.DefaultTemplate,
})
if err != nil {
	return err
}

report, err := node.ScanLibrary(ctx, lib.LibraryID)
if err != nil {
	return err
}
_ = report
```

- **Non-destructive scanning (`scanner`)**: Extracts host-normalized catalog codes (`domain.DomainSpec.Parse`), container/codec/resolution metadata (`probe`), Kodi-compatible `<movie>` XML sidecars (`nfo`), and companion posters without moving or renaming any files.
- **Debounced watching (`watcher`)**: `Node` polls registered roots and triggers incremental scans only after changed signatures remain stable across consecutive observations, preventing partial-copy races on slow SMB/NFS mounts.
- **Root-health and mass-delete guards (`safefs.CheckRootHealth`)**: Each initialized root holds a hidden marker token (`domain.Hidden("root-id")`). If a drive unmounts, loses its marker token, becomes unreadable, or drops past the mass-delete threshold, the library trips a `SyncLibraryGuard` and pauses scanning, downloads, and peer sync rather than deleting missing entries. Local guards never auto-resume on restart; call `node.ResumeLibrarySync` after verifying the mount.

### Dry-Run Organization and Batch Undo

`organize` previews and applies deterministic path templates (`{Year}/{Studio}/{Code} - {Title}/{Code}.{Ext}`) without ever overwriting an existing destination file:

1. Generate a dry-run `organize.Plan` via `organize.PlanLibrary` (or `POST /api/v1/organize/plan`) to inspect planned moves, companion sidecar moves, and skipped items.
2. Execute the plan with `organize.ApplyPlanWithProgress` (or `POST /api/v1/organize/apply`). Same-volume moves use atomic zero-overwrite OS syscalls; cross-volume moves stage, hash-verify, journal, and commit before removing the source.
3. Revert an applied batch in one step via `organize.UndoBatch` (or `POST /api/v1/organize/batches/{batchID}/undo`).

## 3. Local API Server, Browsing, and Playback Streaming

### Loopback HTTP & SSE Server (`server`)

Desktop shells and headless/container nodes expose `/api/v1/*` through `server.New` (random 256-bit token) or `server.NewWithToken` (operator-supplied `>= 32`-character printable ASCII token kept strictly in memory). Host applications can mount custom routes under the exact same bearer-token and loopback boundary:

```go
api, err := server.NewWithToken(node, "", func(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/host/ping", func(w http.ResponseWriter, _ *http.Request) {
		server.WriteJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})
})
if err != nil {
	return err
}
if err := api.Start("127.0.0.1:0"); err != nil {
	return err
}
// Pass api.Addr() and "Authorization: Bearer " + api.Token() to trusted local callers.
```

When remote peer access is disabled (the default), `server.Server` refuses to bind non-loopback addresses.

### Querying Works and Opening Playback Sessions

`node.QueryLibrary` combines device scope, library grants, availability, codec/AV1 filters, full-text search, entity facets (`node.LibraryFacets`), and sorting (`updated`, `title`, `year`, or seeded shuffle) before pagination:

```go
page, err := node.QueryLibrary(ctx, core.LibraryQuery{
	PlayableOnly: true,
	Sort:         "updated",
	Descending:   true,
	Page:         1,
	PageSize:     50,
})
```

For playback, `resolver.ResolveCandidatesWithCaps` ranks local files and authorized remote peer files against the client's `resolver.ClientCaps` (hardware AV1/HEVC/H.264 decode, container support, and transcode availability), and `node.OpenPlaybackSession` issues an ephemeral loopback streaming URL backed by `streaming.Manager` (supporting HTTP `Range` direct play and on-demand FFmpeg live remux/transcode with automatic child-process cleanup on client disconnect).

## 4. Managed FFmpeg and Permanent AV1 Optimization

### FFmpeg Discovery and One-Click Managed Installation

`ffmpegbin` resolves `ffmpeg` and `ffprobe` in priority order:

| Priority | Source (`ProbeReport.FFmpegSource`) | Location |
|---|---|---|
| 1 | `custom` | Explicit binary path persisted via `node.SetFFmpegPath` |
| 2 | `managed` | Private node runtime directory (`<dataDir>/bin`) installed via `node.InstallManagedFFmpeg` |
| 3 | `bundled` | Host executable directory |
| 4 | `path` | Process `PATH` (refreshed against Windows `HKCU`/`HKLM` registry `Path` values) |
| 5 | `system` | WinGet / Scoop / Chocolatey directories on Windows; `/opt/homebrew/bin`, `/usr/local/bin`, `/usr/bin`, `/opt/local/bin` on macOS and Linux |

To install or remove the pinned, SHA-256-verified GPL-3.0 FFmpeg 9.1 runtime into `<dataDir>/bin` on Windows, macOS, or Linux (`amd64` / `arm64`):

- **Go API**: `node.InstallManagedFFmpeg(ctx, onProgress)` / `node.RemoveManagedFFmpeg(ctx)`
- **Local HTTP API**: `POST /api/v1/optimizer/ffmpeg/install` / `DELETE /api/v1/optimizer/ffmpeg`

`RemoveManagedFFmpeg` deletes only binaries inside the node's private `<dataDir>/bin` and never touches custom or system installations.

### Probing Encoders and Running Permanent AV1 Jobs

Call `node.ProbeAV1Encoders(ctx)` (or `ProbeAV1EncodersForce`) to test candidate hardware and CPU encoders (`av1_nvenc`, `av1_qsv`, `av1_amf`, `libsvtav1`, `libaom-av1`) concurrently against a synthetic `256x256` input frame (falling back from 10-bit `p010le` to 8-bit `nv12` when hardware requires it) and verify `libvmaf` / `ssim` filter availability.

Permanent optimization (`optimizer`) is separate from live playback transcoding:
- Evaluates trial and full-encode savings, stream duration/audio parity, and VMAF/SSIM quality thresholds before replacement.
- Moves replaced originals into the library's recovery area (`storage.OptimizerRecovery`) until the retention window expires or `optimizer.RestoreOriginal` rolls the file back.
- Can dispatch eligible jobs over pinned mTLS to paired desktop peers advertising verified AV1 hardware/CPU worker capacity.

## 5. Pairing Devices, Peer Sync, and Multi-Node Backups

### Pairing Over Mutual TLS 1.3

Enable peer networking with `node.SetRemoteAccess(ctx, true, config.DefaultPeerListenAddr)` (default TCP `0.0.0.0:42891`, optional LAN discovery on UDP `42890`). Pairing uses a short-lived single-use invite code and pins both devices' Ed25519 TLS certificates:

1. On Device A, call `invite, err := node.CreatePairingInvite(ctx)` (or `POST /api/v1/peers/invite`). The returned URI fits within a `<= 340`-byte QR budget.
2. On Device B, parse the invite URI with `peer.ParsePairingURIAll` and call `node.PairWithPeerAddrs(ctx, addrs, code, certSHA256)` (or `POST /api/v1/peers/pair`).

### Endpoint Tiers and Overlay Discovery

Paired devices advertise and store endpoints in three strict priority tiers, automatically filtering out proxy TUN interfaces, container bridges, and RFC 2544 Fake-IP ranges (`198.18.0.0/15`):

| Tier | Source | Behavior |
|---|---|---|
| **Tier 1** | Local manual override (`node.SetPeerManualAddresses` / `PUT /api/v1/peers/{nodeID}/addresses`) | Highest priority on this device; preserved across re-pairing |
| **Tier 2** | Peer-shared manual advertise addresses (`node.SetPeerAdvertiseAddrs`) | Pushed over `POST /peer/v1/device/endpoints` when the peer's manual settings change |
| **Tier 3** | Auto-discovered physical LAN IPs, verified `<host>.local` mDNS, Tailscale `*.ts.net`, and EasyTier `*.et.net` names | Automatically refreshed via `node.RefreshLocalEndpoints` (`POST /api/v1/peers/endpoints/refresh`) and cross-tier failover |

### Default Paired Grants vs. Symmetric Library Sync

| Capability | Granted Automatically on Pair? | Scope & Rules |
|---|---|---|
| Remote catalog browse & Direct Play / live stream (`stream`) | Yes | All regular local libraries (excludes `<dataDir>/cache/offline`) |
| Delegated download submission (`can_download`) | Yes | Regular local libraries; paused libraries reject writes with HTTP `423` |
| Personal-data oplog sync (`can_sync_userdata`) | Yes | Favorites, ratings, watch history, and per-edition resume points |
| Remote AV1 worker assistance (`can_av1`) | Yes (desktop peers) | Temporary worker staging under `<dataDir>/cache/av1-worker` |
| Symmetric file synchronization (`sync`) | **No — explicit two-sided opt-in** | Desktop-to-desktop only; requester calls `node.RequestPeerLibrarySync`, recipient chooses a local target library via `node.AcceptSyncLibraryRequest` |

Lifecycle guarantees for paired peers and linked libraries:
- **Resumable sync & live progress**: Pull transfers resume from `.part` and `.meta` files, expose live `receiving`/`sending` metrics via `node.SyncProgress()` (`GET /api/v1/sync/progress`), and can be cancelled per `(libraryID, peerID)` via `node.CancelPeerLibrarySync` (`POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/cancel`).
- **Retryable link requests**: Outgoing sync requests that fail while a peer is unreachable record `last_error` and retry automatically on reconnect or manually via `node.RetrySyncLibraryRequest` / `node.CancelSyncLibraryRequest`.
- **Bilateral unlink, unpair, and re-pair**: Downgrading a library from `sync` to `stream` (`node.UnlinkPeerLibrary` or `node.DowngradePeerAllSyncToStream`) notifies the peer bilaterally while keeping local files intact. `node.RevokePeer` sends an authenticated `POST /peer/v1/unpair` notice (and converges offline peers via pinned `403 peer_revoked`), while re-pairing resets stale sync permissions, cursors, requests, and deferred operations symmetrically.

### Multi-Node Backups and Portable Metadata Bundles

`backup` provides five peer backup rule modes (`index_only`, `metadata_only`, `full`, `favorites`, `rule`) with SHA-256 verification before commit, non-destructive restore drills (`backup.RunRestoreDrill`), and standalone library metadata export/import bundles (`backup.ExportMetadataBundle`, `backup.ImportMetadataBundle`) with optional passphrase encryption (`backup.EncryptFile`).

## 6. Downloads, Reusable UI Panels, and Android Integration

### Mounting `mediagui` Views

`mediagui` provides reactive MyGo components that adopt the host's localization callback, theme colors, and window scroll registry:

- **Separate queue and settings screens**: Mount `panel.Transfers(draft)` in your Downloads view and `panel.Preferences()` in your Settings view. Keep one `&mediagui.DownloadDraft{}` per window in memory so an unfinished link and target selection survive navigation to Settings; discard the draft when locking the app.
- **Combined legacy panel**: Mount `panel.View()` if your host places transfers and engine options on a single screen.
- **Task Center and sync warnings**: Partition tasks with `mediagui.GroupTasks`, render height-bounded path-redacted logs with `mediagui.TaskLog(scrollRegistry, colors, taskID, rawLog, maxHeight)`, and build deduplicated path-free guard banners with `mediagui.SyncWarnings` and off-thread `mediagui.ReadableRoots`.

For download engine configuration (managed private `aria2c`, external RPC, direct HTTP, and peer outbox delegation), see [downloads.md](downloads.md).

### Android Native Bridges (`androidhost` & `download/transferhost`)

Android applications integrate two `//mygo:native` Kotlin bridges:

- **`androidhost.NewHost()` & `androidhost.NewExoPlayerView()`**:
  - Hardware AV1/HEVC/H.264 8-bit and 10-bit `MediaCodecList` detection (`Host.Decoders`) fed into `resolver.ClientCaps`.
  - Embedded AndroidX Media3 `ExoPlayerView` with track selection, buffering/position callbacks, fullscreen immersive display-cutout control (`Host.SetImmersive`), player-local gain (`ExoPlayerView.SetVolume` 0–100%), and activity-local brightness (`Host.SystemBrightness`, `Host.SetWindowBrightness` 1–100% or negative to follow system) requiring zero extra system-settings permissions.
  - Android 12+ Material You tonal palettes (`Host.DynamicPalette`), Jetpack Window foldable hinge posture (`Host.WatchPosture`), Keystore-wrapped 32-byte master keys (`Host.MasterKey`), biometric/device-credential prompts (`Host.AuthenticateDevice`), and ZXing camera QR scanning (`Host.ScanQRCode`).
- **`transferhost.NewHost()`**:
  - Wi-Fi transport state (`Host.WiFi`, `Host.Watch`), active-only foreground transfer notifications (`Host.Foreground`), and user-granted Storage Access Framework archiving (`Host.ChooseTree`, `Host.Archive`).
  - Build **full** packages with a 16 KB-aligned Bionic PIE `aria2c` (`bash tools/build_android_aria2.sh`), or pass `GOFLAGS=-tags=store` to both Go and Gradle for **store** packages that support direct HTTP downloads and mTLS peer delegation without bundling `aria2c`.

## 7. Safe Upgrades, Snapshots, and Diagnostics

- **Pre-upgrade snapshots**: Call `updater.PrepareSafeUpgrade(ctx, node.Store(), dataDir, currentVersion)` before applying an application update, and verify release manifests with `updater.VerifyManifest` and `updater.VerifyArtifactSHA256`. Up to 7 `upgrade-backup-*` snapshots are retained automatically.
- **Restoring a snapshot**: Close all active `core.Node` / `storage.Store` handles first (or stage a pending restore processed by `core.ApplyPendingDBRestore` at the next startup), then call `storage.RestoreSnapshot(snapshotDir, dataDir)`.
- **Redacted diagnostics (`GET /api/v1/diagnostics`)**: Call `node.ExportDiagnosticsBundle(ctx)` to collect protocol/database counts, local endpoint tier counts, path-redacted FFmpeg/FFprobe availability, probed AV1 encoder capabilities and scrubbed failure reasons, recent tasks, and recent optimizer jobs without exposing user file paths, titles, or credentials.
