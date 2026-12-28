# User Guide

This guide walks host application developers and headless node operators through integrating `github.com/YuanZhe-99/MyGo-MediaCore`, configuring process policy, managing local media libraries, serving loopback and peer playback streams, probing and running permanent AV1 optimization, pairing devices over mutual TLS 1.3, mounting download UI panels, and wiring Android native services.

`online/web` isolates website sessions and playback relays without GUI dependencies. Hosts can integrate `mediagui.NewPageRenderer`, `mediagui.WebsitePlayer` and Android’s `mediagui.NewSiteVerification` as described in [online adapters](online-adapters.md).

## 1. Installation and Host Initialization

Add `MyGo-MediaCore` to your Go `1.27.5+` module:

```bash
go get github.com/YuanZhe-99/MyGo-MediaCore@v0.6.0
```

Every process embedding `MyGo-MediaCore` follows a strict four-step startup order so persisted IDs, SQLite databases, and peer listeners remain consistent:

1. **Freeze process policy (`domain.Install`)**: Call `domain.Install(spec)` once before `core.Open` or any call to `domain.Current()`. Changing `WorkHashPrefix`, `RootHashPrefix`, `Scheme`, `PairPrefix`, or `BundleMagic` on an existing installation would split deterministic IDs or reject existing root markers and backup bundles. If your host registers external metadata adapters, call `fetchcore.InstallCatalog(catalog)` during the same startup phase; by default, only local NFO and poster sidecars are enabled.
2. **Acquire the data-directory lock (`platform.LockDataDir`)**: Prevents a desktop GUI instance and a `--headless` daemon from opening the same SQLite WAL files or peer port concurrently.
3. **Open the node (`core.Open`)**: Loads or generates `node.json`, verifies or rolls back any interrupted schema upgrade (`db/.schema-upgrading`), opens `catalog.db`, `media.db`, and `userdata.db`, reconciles stale tasks and file-safety journals, prunes excess `upgrade-backup-*` snapshots beyond `updater.DefaultMaxBackups` (`7`), and starts background file watching and peer listeners when enabled.
4. **Attach OS credentials, start overlay networking, and start downloads**: Connect `platform.NewSecretStore("")` via `node.SetSecretStore(&secrets)`, invoke `node.StartNetwork(core.NetworkOptions{})` after Android native bridges (if any) are registered, and invoke `node.Downloads.Start` once credentials are ready.

For an initially hidden app use `core.OpenWithForeground(ctx, dir, clock, false)`. `core.Open` assumes foreground operation, suitable for headless nodes. Forward visibility changes to `node.SetForeground`. Keep `NetworkOptions.InitialForeground` consistent if supplied. Schedule routine work with `RunBackgroundWork` or use `BackgroundWorkContext` and defer its cancel function. `RunNodeTask` tracks lifecycle work through shutdown. Callbacks must honor cancellation and must never wait for `Close`.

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
if err := node.StartNetwork(core.NetworkOptions{}); err != nil {
	return err
}
if err := node.Downloads.Start(ctx, "Downloads", func() (string, string) {
	return "Transfers active", "Running background transfers"
}); err != nil {
	return err
}
```

### Desktop Login Autostart

Desktop hosts can register user-space login autostart without administrator privileges via `platform.BuildAutostartSpec` and `platform.ApplyAutostart` (writing `HKCU\Software\Microsoft\Windows\CurrentVersion\Run` on Windows, `~/Library/LaunchAgents/<LaunchLabel>.plist` on macOS, or `~/.config/autostart/<DesktopFile>` on Linux). Autostart passes `platform.LoginLaunchArg` (`--mygo-opened-at-login`) so the desktop app starts quietly in the system tray while holding the single-instance lock.

See the [online adapter guide](online-adapters.md) to offer channels, category directories, search, playback or resource review in a host. Each capability is optional. Run `go test ./online` to try the examples without configuring a source.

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
- **File watching** — `watcher` uses fsnotify directory events and repeated stable observations before scheduling incremental scans. An hourly reconciliation catches missed changes on silent mounts. Hiding the app cancels routine watching. Resume allows reconciliation again.
- **Root-health and mass-delete guards (`safefs.CheckRootHealth`)**: Each initialized root holds a hidden marker token (`domain.Hidden("root-id")`). If a drive unmounts, loses its marker token, becomes unreadable, or drops past the mass-delete threshold, the library trips a `SyncLibraryGuard` and pauses scanning, downloads, and peer sync rather than deleting missing entries. Local guards never auto-resume on restart; call `node.ResumeLibrarySync` after verifying the mount.

### Dry-Run Organization and Batch Undo

`organize` previews and applies deterministic path templates (`{Year}/{Studio}/{Code} - {Title}/{Code}.{Ext}`) without ever overwriting an existing destination file:

1. Generate a dry-run `organize.Plan` via `organize.PlanLibrary` (or `POST /api/v1/organize/plan`) to inspect planned moves, companion sidecar moves, and skipped items.
2. Execute the plan with `organize.ApplyPlanWithProgress` (or `POST /api/v1/organize/apply`). Same-volume moves use atomic zero-overwrite OS syscalls; cross-volume moves stage, hash-verify, journal, and commit before removing the source.
3. Revert an applied batch in one step via `organize.UndoBatch` (or `POST /api/v1/organize/batches/{batchID}/undo`).

### Continue a metadata lookup after verification

Keep the original Fetch request open. A task finishes other runnable works before waiting at `verification_required`. Query `GET /api/v1/sources/challenges` from a second authenticated connection. Each site lists its affected work count, task IDs, generation and latest retry outcome. A connectivity probe cannot confirm access to the original item.

A login rejection from a registered HTTPS cookie site also keeps the original lookup pending with `lastError` set to `waiting_auth`. Use the site's registered sign-in page and retry the original item. Missing configuration and rejected API keys follow the source's credential settings and never open a cookie session.

After the user completes the site's own check, send the observed `generation` to `POST /api/v1/sources/challenges/{siteID}/resolve`. A host may include a temporary `cookie` only for a site registered with `SiteAuthOptionalCookie`. `DoMetadataGET` sends it only to the registered HTTPS origin during this retry. It never updates a saved credential. A match or a definite miss completes the original lookup. On failure, refresh the list to obtain the next generation and inspect `lastError` for verification, login, rate limit, restricted access, network or parsing failures. Use `.../skip` to omit the site, or cancel an individual task. A manual pause remains in effect. After a 30-minute wait without a ready work (`verification_expired`) or an interrupted verification on restart (`verification_interrupted`), start a new Fetch for unfinished works.

`ChainProvider` normally stops at the first match. A host can supply `MergeMember` to accumulate partial matches and `Catalog.NeedsMore` to decide which missing fields justify waiting. Targeted refreshes respect the requested fields. The engine retains healthy replies while waiting, checks current locks and review state on resume, then merges once under the original batch ID. An incomplete chain cannot establish a cached miss. Older ambiguous group misses are ignored while successful cached matches remain usable.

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

`node.ResolvePlaybackSourcesWithCaps` contacts up to four sources concurrently within a shared three-second window. `node.OpenPlaybackSession` gives resume updates a separate 1.2-second window and queues the selected source first. `node.ResolveEditionProgress` checks timeline compatibility even for a preferred history entry from another edition. Once a position is known, `node.ReopenPlaybackSession` prepares the same delivery path without fetching progress.

Keep each player's ticket separate and call `node.StreamManager().Revoke(ticketID)` when replacing or closing it. This interrupts active reads and blocked writes for that ticket. Removing a pairing or deleting a library also cancels the corresponding responses at the sender.

For remux and live transcode, `HEAD` checks authorization, file access and FFmpeg availability without spawning a process. Actual decoding starts with `GET`. The `startMs` query requests an input seek. Lossless remuxing starts at a source keyframe and may replay the preceding portion of a group of pictures. Re-encoding supports positions between keyframes. After a disconnect, start a new authorized request without appending bytes from an unverified version of the file.

### Independent viewers

To coordinate playback for separate users, follow [Watching together](watchparty.md). Invite each viewer separately, ask them to choose an authorized local source, and confirm timeline compatibility before offering synchronized seeks. Run `go run ./watchparty/cmd/demo` with FFmpeg on `PATH` for a three-process example. Applications using only `core.Open` start no session or listener for this feature.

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

### Pairing Over Mutual TLS 1.3 and Unified `4x4` MyGo `NodeID`

Enable peer access with `node.SetRemoteAccess(ctx, true, config.DefaultPeerListenAddr)` for a dynamic TCP port or pass an empty address to reuse the saved preference. After opening or changing the listener, inspect `node.RemoteAccessError()` or `remoteAccessError` in `GET /api/v1/status` (omitted when empty). An empty string means no recorded failure. `bind` and `persist` preserve the previous listener, `discovery` leaves the listener available for direct connections, and `stop` reports a shutdown error. Correct the cause and retry. The 32-hex application `NodeID` and pinned certificate identify the pairing. The shared 16-hex device ID (`node.MyGoNodeIDFormatted()`) can locate multiple application instances.

1. On Device A, call `invite, err := node.CreatePairingInvite(ctx)` (or `POST /api/v1/peers/invite`). The returned URI carries the single-use code, pinned fingerprint, ranked endpoints, and optional `mg=` MyGo `NodeID` within the `<= 340`-byte QR budget.
2. On Device B, pass the whole invitation to `node.PairWithPeer` to preserve its identity constraints. Manual addresses, URLs and formatted device IDs are also supported. `PairWithPeerAddrs` accepts an address list and expected pin.
3. For a discovery card, call `card.PairingIntent()` to retain any legacy fingerprint hint. When building `peer.PairingIntent` from JSON, copy `source`, `nodeId`, `mygoNodeId`, `certSha256` and `networkId`, and put its `peerAddr` in `addresses`. LAN (`lan`) leaves the network empty. `assistant` and `easytier` require the shared network ID. Preview one address with `node.PreviewPairing` without a code. A missing or 16-hex certificate hint can be completed at preview. Confirm the application ID and full SHA-256 fingerprint with the other device. Discard the preview after any target edit.
4. Submit the confirmed intent and code via `node.PairWithIntent`. Only read-only probes race. The code is posted once on the winning TLS connection within the shared `peer.PairingTimeout` budget. On identity mismatch select again. If submission fails, check the pairing state before requesting a fresh invitation.

`POST /api/v1/peers/pair` accepts either legacy address fields or `intent`. For preview send `intent` and `preview=true` without `code`. For submission send the returned `intent` and `code` without top-level address or fingerprint fields. Manual and legacy invite inputs may omit identity fields. Discovery selections require the application ID and full pin at submission.

### Endpoint Tiers and Overlay Discovery

Use `PUT /api/v1/peers/{nodeID}/addresses` with exactly one list. `manualAddresses` or `addresses` updates local overrides only. An empty list clears them. Only `addresses` with `replaceAll=true` replaces all paths. Keep `networkId` intact on structured endpoints. It identifies the shared network independently of the local profile. Address filtering excludes proxy interfaces, container bridges, cellular adapters, synthetic addresses and bare DNS zones.

| Tier | Source | Behavior |
|---|---|---|
| **Tier 1** | Local manual override (`node.SetPeerManualAddresses` / `PUT /api/v1/peers/{nodeID}/addresses`) | Highest priority on this device; preserved across re-pairing |
| **Tier 2** | Peer-shared manual advertise addresses (`node.SetPeerAdvertiseAddrs`) | Pushed over `POST /peer/v1/device/endpoints` when the peer's manual settings change |
| **Tier 3** | Automatic LAN and overlay paths | `node.RefreshLocalEndpoints` (`POST /api/v1/peers/endpoints/refresh`) refreshes local advertisements. Use `node.RefreshDiscovery` for active peer discovery. |

### Overlay Networking: App Network Assistant and Standalone EasyTier

After `node.StartNetwork(opts)`, display `node.NetworkStatus()` (`GET /api/v1/network/status`) and `node.ListPeers().Discovered` from passive snapshots. Reading cards does not initiate DNS probes or renew observation times. Call `node.RefreshDiscovery(ctx)` on explicit foreground refresh. Hidden apps cancel routine work immediately. Authorized transfers can wake network resources independently.

Android automatically contacts paired computers on first visibility, resume and route readiness, including when inbound access is disabled. Other hosts embedding a mobile client can set `NetworkOptions.MobileClient`. Use `node.RefreshPairedCatalogs(ctx)` for pull-to-refresh. It joins active requests and can shorten local backoff while respecting `Retry-After`. Subscribe to `RecoveryChanged` to read `node.CatalogRecovery()` without disk access. On `PeerCatalogChanged`, refresh the visible page and grants. `node.QueryLibraryPreview` can publish local and cached rows before it requests missing summaries. Cancel the page context on navigation to discard late results.

- **App Network Assistant** — `node.SetUseAppAssistant` (`PUT /api/v1/network/assistant`) controls registration of the live listener, discovery across shared networks and userspace SOCKS5 routing. Forwarded inbound connections still require mTLS. Direct LAN and independent overlay paths remain available.
- **Standalone `no_tun` EasyTier (`node.UpsertEasyTierProfile`, `SetEasyTierProfileEnabled`, `DeleteEasyTierProfile`, `/api/v1/network/easytier/profiles`)**: Encodes `(service, mygoNodeID, dynamicPort)` into mesh hostnames via `peerdisc.FormatMeshHostname`. On Windows, macOS, and Linux (including headless NAS), enabling a profile downloads and verifies `easytier-core v2.7.2` on demand via `MyGo-Network/etcores` and runs `--no-tun` with an ephemeral `127.0.0.1` SOCKS5 proxy, `--tcp-whitelist` forwarding, and `ET_NETWORK_SECRET` environment isolation. On Android, enabling a profile runs the bundled 16 KB-aligned `libeasytier_ffi.so` (`v2.7.2`, built by `tools/build_android_easytier.sh`) in-process via `dlopen` with `no_tun = true`, `use_smoltcp = true`, ephemeral loopback `socks5_proxy`, `tcp_whitelist` inbound forwarding, and zero `VpnService` conflict (`EasyTierCoreStatus.Bundled = true`). On all platforms, write-only secrets stay in the OS `SecretStore` or a `0600` private file outside `node.json` and SQLite. Overlapping profiles can delegate to the assistant and resume after disconnect debounce.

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
- **Unlink and unpair** — `node.UnlinkPeerLibrary` and `node.DowngradePeerAllSyncToStream` preserve local files. `node.RevokePeer` attempts authenticated `POST /peer/v1/unpair`. Offline removal requires a fresh pinned confirmation for the current pairing. If a legacy peer only returns `403 peer_revoked`, explicitly unpair locally after confirming with the other device. Re-pairing resets earlier sync permissions, requests, cursors and deferred operations.

### Multi-Node Backups and Portable Metadata Bundles

`backup` provides five peer backup rule modes (`index_only`, `metadata_only`, `full`, `favorites`, `rule`) with SHA-256 verification before commit, non-destructive restore drills (`backup.RunRestoreDrill`), and standalone library metadata export/import bundles (`backup.ExportMetadataBundle`, `backup.ImportMetadataBundle`) with optional passphrase encryption (`backup.EncryptFile`).

## 6. Downloads, Reusable UI Panels, and Android Integration

### Mounting `mediagui` Views

`mediagui` provides reactive MyGo components that adopt the host's localization callback, theme colors, and window scroll registry:

- **Separate queue and settings screens**: Mount `panel.Transfers(draft)` in your Downloads view and `panel.Preferences()` in your Settings view. Keep one `&mediagui.DownloadDraft{}` per window in memory so an unfinished link and target selection survive navigation to Settings; discard the draft when locking the app. The new transfer form opens for an empty queue. With transfers present, expand the destination summary to add another. Collapsing the form keeps the draft and selected destination. Queue feedback stays visible.
- **Combined legacy panel**: Mount `panel.View()` if your host places transfers and engine options on a single screen.
- **Task Center and sync warnings**: Partition tasks with `mediagui.GroupTasks`, render height-bounded path-redacted logs with `mediagui.TaskLog(scrollRegistry, colors, taskID, rawLog, maxHeight)`, and build deduplicated path-free guard banners with `mediagui.SyncWarnings` and off-thread `mediagui.ReadableRoots`.

For download engine configuration (managed private `aria2c`, external RPC, direct HTTP, and peer outbox delegation), see [downloads.md](downloads.md).

### Android Native Bridges (`androidhost` & `download/transferhost`)

Android applications integrate two `//mygo:native` Kotlin bridges:

- **`androidhost.NewHost()` & `androidhost.NewExoPlayerView()`**:
  - Hardware AV1/HEVC/H.264 8-bit and 10-bit `MediaCodecList` detection (`Host.Decoders`) fed into `resolver.ClientCaps`.
  - Embedded AndroidX Media3 `ExoPlayerView` with track selection, buffering/position callbacks, fullscreen immersive display-cutout control (`Host.SetImmersive`), player-local gain (`ExoPlayerView.SetVolume` 0–100%), and activity-local brightness (`Host.SystemBrightness`, `Host.SetWindowBrightness` 1–100% or negative to follow system) requiring zero extra system-settings permissions.
  - Android 12+ Material You tonal palettes (`Host.DynamicPalette`), Jetpack Window foldable hinge posture (`Host.WatchPosture`), Keystore-wrapped 32-byte master keys (`Host.MasterKey`), biometric/device-credential prompts (`Host.AuthenticateDevice`), and ZXing camera QR scanning (`Host.ScanQRCode`).
  - Cross-app MyGo network bridge (`androidhost.RegisterNetworkBridge(host, onNodeIDChanged)`): registers `MyGo-Network/nodeid`, `bridge`, `androidbridge.BridgeIdleSuspender`, and `netaddr` callbacks backed by `Host.ResolveNodeID`, `Host.WatchNodeID`, `Host.OpenBridgeFD`, `Host.CloseBridge`, and `Host.LinkSnapshotsJSON`. The bundled `AndroidManifest.xml` exports `${applicationId}.mygo.netid` (`MyGoIdentityProvider`, pinned to the four official signing SHA-256 fingerprints in `MyGoCertAllowlist.kt` with 10-minute cooldown caching and lock-free `Earliest-Timestamp Wins` convergence bound to local `ANDROID_ID`) and declares the required `<queries>` entries for `EasyTier MyGo` Binder IPC. Forward Activity foreground transitions to `node.SetForeground(bool)` to apply the configured idle policy. Exclude `mygo_node_id.json` and `no_backup` identity files from Android Auto Backup (`android:fullBackupContent` / `android:dataExtractionRules`) so restored devices never clone another device's `NodeID`.
- **`transferhost.NewHost()`**:
  - Wi-Fi transport state (`Host.WiFi`, `Host.Watch`), active-only foreground transfer notifications (`Host.Foreground`), and user-granted Storage Access Framework archiving (`Host.ChooseTree`, `Host.Archive`).
  - Build unified full-featured Android packages bundling 16 KB-aligned Bionic PIE `libaria2c.so` (`bash tools/build_android_aria2.sh`) and 16 KB-aligned in-process `libeasytier_ffi.so` (`bash tools/build_android_easytier.sh`) into `MEDIA_JNI_LIBS` (or `MEDIA_ARIA_JNI`, defaulting to `build/full/jniLibs`).

## 7. Safe Upgrades, Snapshots, and Diagnostics

- **Pre-upgrade snapshots**: Call `updater.PrepareSafeUpgrade(ctx, node.Store(), dataDir, currentVersion)` before applying an application update, and verify release manifests with `updater.VerifyManifest` and `updater.VerifyArtifactSHA256`. Up to 7 `upgrade-backup-*` snapshots are retained automatically.
- **Restoring a snapshot**: Close all active `core.Node` / `storage.Store` handles first (or stage a pending restore processed by `core.ApplyPendingDBRestore` at the next startup), then call `storage.RestoreSnapshot(snapshotDir, dataDir)`.
- **Redacted diagnostics (`GET /api/v1/diagnostics`)**: Call `node.ExportDiagnosticsBundle(ctx)` to collect protocol/database counts, local endpoint tier counts, redacted overlay network status (`network`, omitting all EasyTier secrets), path-redacted FFmpeg/FFprobe availability, probed AV1 encoder capabilities and scrubbed failure reasons, recent tasks, and recent optimizer jobs without exposing user file paths, titles, or credentials.
