# User Guide

This guide shows host application developers and headless node operators how to wire `github.com/YuanZhe-99/MyGo-MediaCore` into a host, step by step. Each section covers one task: initializing the process, managing libraries, serving the loopback API and playback, running managed FFmpeg and AV1 optimization, pairing and synchronizing devices, mounting download panels, adding optional online sources and website playback, coordinating independent viewers, wiring Android services, and upgrading safely. Code snippets are fragments: they assume a surrounding function that returns `error` and variables such as `ctx`, `dataDir` and `node` from earlier steps.

For system boundaries and invariants read [architecture](architecture.md). Package responsibilities are listed in the [function index](functions/INDEX.md), and per-platform mechanisms and limits are in [platform notes](platform-notes.md).

## 1. Install and Initialize a Host

Add the module to a Go `1.27.5+` module:

```bash
go get github.com/YuanZhe-99/MyGo-MediaCore@v0.7.1
```

The module builds against MyGo `v1.0.0-beta.20`, MyGo-UI `v0.3.1`, MyGo-Network `v0.4.0`, MyGo-Helper `v0.1.2` and `modernc.org/sqlite` `v1.64.0`. The headless node, storage and transfer packages never import `mediagui` or MyGo-UI, and `storage`, `download`, `online`, `online/web` and `watchparty` do not depend on MyGo at all. Reactive views live in `mediagui`; Android services live in the `androidhost` and `download/transferhost` native modules.

### Startup Order

Every process that embeds the module follows the same four steps so persisted IDs, SQLite databases and peer listeners stay consistent:

1. **Freeze process policy (`domain.Install`)**: Call `domain.Install(spec)` once before `core.Open` or any call to `domain.Current()`. Start from `domain.Default()`, which describes a file-only library with no catalog matcher, and supply the host's naming, `Parse`/`ParsePath` callbacks and storage conventions. Never change `WorkHashPrefix`, `RootHashPrefix`, `Scheme`, `PairPrefix` or `BundleMagic` for an existing installation: doing so splits deterministic IDs and rejects existing root markers and backup bundles. A host that registers external metadata adapters calls `fetchcore.InstallCatalog(catalog)` in the same phase, before the first node opens. Without a catalog, only local NFO and poster sidecars are read.
2. **Lock the data directory (`platform.LockDataDir`)**: The lock on `<dataDir>/media.instance.lock` prevents a desktop GUI and a `--headless` daemon from opening the same SQLite WAL files or peer listener. It returns `platform.ErrInstanceAlreadyRunning` while another live process holds it. The kernel releases the lock if the process crashes.
3. **Open the node (`core.Open`)**: Loads or creates `node.json`, applies a staged database restore, rolls back an interrupted schema upgrade (`db/.schema-upgrading`), opens `catalog.db`, `media.db` and `userdata.db`, reconciles stale tasks and file-safety journals, prunes `upgrade-backup-*` snapshots beyond `updater.DefaultMaxBackups` (`7`), and starts file watching and peer listeners when enabled.
4. **Attach credentials, networking and downloads**: Pass `platform.NewSecretStore("")` to `node.SetSecretStore`, call `node.StartNetwork` after any Android native bridges are registered, then call `node.Downloads.Start` once credentials and native services are ready.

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

`NewSecretStore` does not contact the OS backend. Call `secrets.IsAvailable()` once at startup to learn whether macOS Keychain, Windows Credential Manager, Linux Secret Service or Android Keystore responds; headless Linux without a Secret Service reports `false`. Unset `NetworkOptions` naming fields default to `domain.Current()`. The `Downloads.Start` arguments are a localized name for device storage and a thread-safe provider of generic notification copy.

### Visibility and Background Work

`core.Open` assumes foreground operation, which suits headless nodes. A GUI that starts hidden uses `core.OpenWithForeground(ctx, dataDir, nil, false)` so no watcher, periodic synchronization or advertising starts before the first window appears. Forward later visibility changes to `node.SetForeground`, and keep `NetworkOptions.InitialForeground` consistent if you set it.

Schedule routine work with `node.RunBackgroundWork`, or obtain a context from `node.BackgroundWorkContext` and defer its cancel function. Hiding the app cancels routine work immediately. `node.RunNodeTask` tracks lifecycle work through shutdown. Callbacks must honor cancellation and must never wait for `node.Close`. Authorized transfers hold a wake lease (`node.AcquireNetworkLease`) independently of visibility.

### Desktop Login Autostart

`platform.ApplyAutostart(true)` registers a user-space login entry for the running executable without administrator rights, and `ApplyAutostart(false)` removes it. Windows writes `HKCU\Software\Microsoft\Windows\CurrentVersion\Run`, macOS writes `~/Library/LaunchAgents/<LaunchLabel>.plist` and Linux writes `~/.config/autostart/<DesktopFile>`, using the `LaunchLabel` and `DesktopFile` fields of the installed `DomainSpec`. Android returns `errors.ErrUnsupported`. `platform.BuildAutostartSpec(targetOS, homeDir, execPath)` previews the entry. The entry passes `platform.LoginLaunchArg` (`--mygo-opened-at-login`) rather than `--headless`, so the desktop app starts quietly in the system tray or menu bar while holding the single-instance lock.

## 2. Manage Libraries

### Create and Scan Libraries

Register one or more directories (local disks or mounted network shares) as a library and run an incremental scan:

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

- **Non-destructive scanning (`scanner`)**: Extracts host-normalized catalog codes (`DomainSpec.Parse`), container, codec and resolution metadata (`probe`), Kodi-compatible `<movie>` NFO sidecars (`nfo`) and companion posters without moving or renaming files. `node.ScanLibraryFullHash` also computes full SHA-256 hashes for new, changed or unhashed files.
- **File watching (`watcher`)**: fsnotify directory events are confirmed by repeated stable observations before an incremental scan is scheduled. An hourly reconciliation repairs lost events and silent network mounts, and a failed walk never establishes absence. Hiding the app cancels routine watching; returning to the foreground allows reconciliation again.
- **Root-health and mass-delete guards (`safefs.CheckRootHealth`)**: Each initialized root holds a hidden marker token named by `domain.Hidden("root-id")`. If a drive unmounts, loses or mismatches its marker, becomes unreadable or crosses the mass-delete threshold, the library trips a `SyncLibraryGuard` and pauses scanning, downloads and peer sync instead of deleting entries. Local guards never auto-resume on restart. After verifying the mount, call `node.ResumeLibrarySync` (or `POST /api/v1/sync/libraries/{libraryID}/resume`) with `peersync.ResumeOptions`; it re-checks root health and returns an error while the root is still unhealthy or a mass deletion is unconfirmed.

### Preview Organization and Undo Batches

`organize` previews and applies deterministic path templates (`organize.DefaultTemplate` is `{Year}/{Studio}/{Code} - {Title}/{Code}.{Ext}`) and never overwrites an existing destination:

1. Generate a dry-run `organize.Plan` with `node.PlanLibraryOrganize` (or `POST /api/v1/organize/plan`) and inspect planned moves, companion sidecar moves and skipped items.
2. Apply the reviewed plan with `node.ApplyLibraryOrganizePlan` (or `POST /api/v1/organize/apply`). Same-volume moves use atomic no-overwrite OS renames. Cross-volume moves stage, hash-verify and journal the copy before removing the source.
3. Revert an applied batch in one step with `node.UndoOrganizeBatch` (or `POST /api/v1/organize/batches/{batchID}/undo`).

The lower-level `organize.PlanLibrary`, `organize.ApplyPlanWithProgress` and `organize.UndoBatch` functions operate directly on a `*storage.Store`.

### Continue a metadata lookup after verification

Keep the original Fetch request open. A task finishes other runnable works before waiting at `verification_required`. Query `GET /api/v1/sources/challenges` (or `node.ListFetchChallenges`) from a second authenticated connection. Each site lists its affected work count, task IDs, generation and latest retry outcome. A private browser can recheck a standalone connectivity probe with zero affected works. This only confirms access to the probe page. The first item request supersedes an idle probe. A request arriving during a probe recheck receives its own generation.

A login rejection from a registered HTTPS cookie site also keeps the original lookup pending with `lastError` set to `waiting_auth`. Use the site's registered sign-in page and retry the original item. Missing configuration and rejected API keys follow the source's credential settings and never open a cookie session.

For a registered public or optional-cookie HTTPS site, capture `SiteVerification.MetadataReader` on the UI thread with the original target and the desktop page, or the live Android verification view and a nil page. After explicit user confirmation, pass that reader and the observed generation to `Node.RecheckFetchInBrowser` on a worker. Each same-origin metadata read is limited to 2 MiB and 20 seconds. Use the site's rate limiter with `DoMetadataGET`. The call returns counts of matched and missing items. Check the task for committed changes and new conflicts. Identical proposals already pending or decided for the same field do not create another alert. After reviewing a work, run Fetch manually to fill any remaining gaps.

If a detail page requires a second check, keep the same view open, refresh the target and generation and wait for the user to confirm again. An adapter implementing `fetchcore.VerifiedProvider.LookupVerified` can validate the approved page before repeating a search. Check the origin, route and item identity against the original query. Cancel the context on dismissal or lock, then dispose of the private view.

For subsequent user-initiated lookups, keep a `mediagui.VerificationSessions` per host profile. After an item check returns a match or a definite miss, hide the view, unload the document and call `Keep` with the site ID, original HTTPS address, view and UI dispatcher. `Take` gives one caller exclusive access for the same site and host. Use the new item's address and generation. If the site requests another check, show the view and wait for the user. Idle views expire after 15 minutes. Call `Forget` on a skip or credential change, and `Clear` on lock, suspension or shutdown. Never retain probes, pasted cookies or API keys this way.

After the user completes the site's own check, send the observed `generation` to `POST /api/v1/sources/challenges/{siteID}/resolve` (`node.RecheckFetchChallenge`). A host may include a temporary `cookie` only for a site registered with `fetchcore.SiteAuthOptionalCookie`. `DoMetadataGET` sends it only to the registered HTTPS origin during this retry and never updates a saved credential. A match or a definite miss completes the original lookup. On failure, refresh the list to obtain the next generation and inspect `lastError` for verification, login, rate limit, restricted access, network or parsing failures. Use `POST /api/v1/sources/challenges/{siteID}/skip` (`node.SkipFetchChallenge`) to omit the site, or cancel an individual task. A manual pause remains in effect. After a 30-minute wait without a ready work (`verification_expired`) or an interrupted verification on restart (`verification_interrupted`), start a new Fetch for unfinished works.

`ChainProvider` normally stops at the first match. A host can supply `MergeMember` to accumulate partial matches and `Catalog.NeedsMore` to decide which missing fields justify waiting. Targeted refreshes respect the requested fields. The engine retains healthy replies while waiting, checks current locks and review state on resume, then merges once under the original batch ID. An incomplete chain cannot establish a cached miss. Older ambiguous group misses are ignored while successful cached matches remain usable.

## 3. Serve the Loopback API and Stream Playback

### Loopback HTTP and SSE Server

Desktop shells and headless or container nodes expose `/api/v1/*` and the `GET /api/v1/events` SSE stream through `server.New` (random 256-bit token) or `server.NewWithToken`. An operator-supplied token must contain at least 32 printable, non-whitespace ASCII characters, otherwise `server.ErrWeakAPIToken` is returned; tokens stay in memory and are never written to disk or logs. Host routes passed to `NewWithToken` share the same bearer-token and loopback boundary:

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
defer api.Shutdown(context.Background())
// Pass api.Addr() and "Authorization: Bearer " + api.Token() to trusted local callers.
```

While remote access is disabled (the default), `Start` refuses non-loopback addresses. Playback tickets are served at `GET /stream/{ticketID}` outside the bearer check: the random 128-bit ticket is the capability, so keep stream URLs in memory and out of logs.

### Query Works and Open Playback Sessions

`node.QueryLibrary` combines device scope, library grants, availability, codec and AV1 filters, full-text search, entity facets (`node.LibraryFacets`) and sorting (`updated`, `title`, `year` or a seeded shuffle) before pagination:

```go
page, err := node.QueryLibrary(ctx, core.LibraryQuery{
	PlayableOnly: true,
	Sort:         "updated",
	Descending:   true,
	Page:         1,
	PageSize:     50,
})
if err != nil {
	return err
}
if len(page.Items) == 0 {
	return nil
}

cands, err := node.ResolvePlaybackSourcesWithCaps(ctx, page.Items[0].MediaID, "", resolver.PolicyBestOverall, resolver.DefaultClientCaps())
if err != nil {
	return err
}
if len(cands) == 0 {
	return streaming.ErrNoPlayableSource
}
sess, err := node.OpenPlaybackSession(ctx, cands[0], api.Addr())
if err != nil {
	return err
}
if sess.TicketID != "" {
	defer node.StreamManager().Revoke(sess.TicketID)
}
// Play sess.StreamURL when set, otherwise the local file at sess.LocalPath.
```

`resolver` ranks local files and authorized peer files with a routing policy (`resolver.PolicyBestOverall`, `PolicyFastestStart` or `PolicyHighestQuality`) and the player's `resolver.ClientCaps` (AV1, HEVC, H.264 and VP9 decoding plus native MKV demuxing). It assigns Direct Play, Direct Stream (remux) or Live Transcode; remote transcoding runs on the authorized source node. Use `resolver.NativeMKVClientCaps()` for players that demux Matroska natively. `node.OpenPlaybackSession` returns a local path for direct local play, or a short-lived loopback ticket backed by `streaming.Manager` for HTTP `Range` Direct Play over pinned mTLS and on-demand FFmpeg remux or transcode. Original files are never modified, and FFmpeg child processes stop when the client disconnects.

`node.ResolvePlaybackSourcesWithCaps` queries at most four peers at a time within a shared three-second window. `node.OpenPlaybackSession` gives resume-progress updates a separate 1.2-second window and asks the selected source first. `node.ResolveEditionProgress` checks timeline compatibility even for a preferred history entry from another edition. Once a position is known, `node.ReopenPlaybackSession` prepares the same delivery path without fetching progress. If a remote source drops mid-playback, `node.ResolveFailoverWithCaps` picks a surviving source and allows automatic resume only on the same or a timeline-compatible edition.

Keep each player's ticket separate and call `node.StreamManager().Revoke(ticketID)` when replacing or closing it. This interrupts active reads and blocked writes for that ticket. Removing a pairing or deleting a library also cancels the corresponding responses at the sender. `Manager.PlaybackProgress` reports received bytes and distinguishes interruptions from access denials. Use a new authorized request after an interruption. Direct Play validates a single requested range against the returned byte interval, total size and any previously supplied file digest for that ticket.

For remux and live transcode, `HEAD` checks authorization, file access and FFmpeg availability without spawning a process. Actual decoding starts with `GET`. The `startMs` query requests an input seek. Lossless remuxing starts at a source keyframe and may replay the preceding portion of a group of pictures. Re-encoding supports positions between keyframes. After a disconnect, start a new authorized request instead of appending bytes from an unverified version of the file.

## 4. Run Managed FFmpeg and AV1 Optimization

### FFmpeg Discovery and Managed Installation

`ffmpegbin` resolves `ffmpeg` and `ffprobe` in this order:

| Priority | Source (`ProbeReport.FFmpegSource`) | Location |
|---|---|---|
| 1 | `custom` | Explicit binary path persisted with `node.SetFFmpegPath` |
| 2 | `managed` | Private node runtime directory `<dataDir>/bin`, installed with `node.InstallManagedFFmpeg` |
| 3 | `bundled` | Host executable directory |
| 4 | `path` | Process `PATH`, refreshed from the Windows `HKCU`/`HKLM` registry `Path` values |
| 5 | `system` | WinGet, Scoop and Chocolatey directories on Windows; `/opt/homebrew/bin`, `/usr/local/bin`, `/opt/local/bin` and `/usr/bin` on macOS and Linux |

FFmpeg always runs as a separate child process. To install or remove the pinned, SHA-256-verified GPL-3.0 FFmpeg `9.1` build (`ffmpegbin.DesktopVersion`) in `<dataDir>/bin` on Windows, macOS or Linux (`amd64` and `arm64`):

- **Go API**: `node.InstallManagedFFmpeg(ctx, onProgress)` / `node.RemoveManagedFFmpeg(ctx)`
- **Local HTTP API**: `POST /api/v1/optimizer/ffmpeg/install` / `DELETE /api/v1/optimizer/ffmpeg`

Both return a fresh `optimizer.ProbeReport`. `RemoveManagedFFmpeg` deletes only binaries inside `<dataDir>/bin` and never touches custom or system installations. Unsupported platforms return `ffmpegbin.ErrUnsupportedPlatform`.

### Probe Encoders and Run Permanent AV1 Jobs

`node.ProbeAV1Encoders(ctx)` (or `ProbeAV1EncodersForce` to bypass the cache) tests candidate hardware and CPU encoders (`av1_nvenc`, `av1_qsv`, `av1_amf`, `libsvtav1`, `libaom-av1`) concurrently against a synthetic `256x256` input, falling back from 10-bit `p010le` to 8-bit `nv12` when hardware requires it, and checks `libvmaf` and `ssim` filter availability.

Permanent optimization (`optimizer`) is separate from live playback transcoding:

- Set a per-library policy with `node.UpsertOptimizerPolicy`, then run `node.OptimizeLibraryEligible` or `node.OptimizeWorkEligible`. Device limits (threads, AC power, idle time, free space) are set with `node.UpdateDeviceAV1Settings` and stay in `node.json`.
- A job evaluates trial and full-encode savings, stream duration and audio parity, and VMAF/SSIM thresholds before it replaces a file.
- Replaced originals move to the library's recovery area (`storage.OptimizerRecovery`) until the retention window expires or `node.RestoreOptimizedOriginal` (`optimizer.RestoreOriginal`) puts them back.
- Eligible jobs can be dispatched over pinned mTLS to paired desktop peers that advertise verified AV1 worker capacity (`node.ListRemoteAV1Workers`).

## 5. Pair Devices, Synchronize and Back Up

### Enable Remote Access

Enable the peer listener with `node.SetRemoteAccess(ctx, true, config.DefaultPeerListenAddr)` (`0.0.0.0:0`, an OS-assigned port that is persisted for later starts), or pass an empty address to reuse the saved preference. After opening or changing the listener, read `node.RemoteAccessError()` or `remoteAccessError` in `GET /api/v1/status` (omitted when empty). An empty string means no recorded failure. `bind` and `persist` failures keep the previous listener, `discovery` leaves the listener available for direct connections, and `stop` reports a shutdown error. Correct the cause and retry.

The 32-hex application `NodeID` and its pinned Ed25519 certificate identify a pairing. The shared 16-hex unified MyGo `NodeID` (`node.MyGoNodeIDFormatted()`, displayed in `4x4` groups) identifies a device and can locate several application instances on it.

### Pair over Mutual TLS 1.3

1. On device A, call `node.CreatePairingInvite(ctx)` (or `POST /api/v1/peers/invite`). The returned URI carries the single-use code, pinned fingerprint, ranked endpoints and optional `mg=` MyGo `NodeID` within a `340`-byte QR budget. An invitation expires with the listener or identity that issued it.
2. On device B, pass the whole invitation URI and code to `node.PairWithPeer` to preserve its identity constraints. Manual addresses, URLs and formatted device IDs are also accepted. `node.PairWithPeerAddrs` takes an address list and an expected pin.
3. For a discovery card, call `card.PairingIntent()` to retain any legacy fingerprint hint. When building `peer.PairingIntent` from JSON, copy `source`, `nodeId`, `mygoNodeId`, `certSha256` and `networkId` from the same observation and put its `peerAddr` in `addresses`. LAN (`lan`) leaves the network empty; `assistant` and `easytier` require the shared network ID. Preview one address with `node.PreviewPairing` without a code. A missing or 16-hex certificate hint can be completed at preview. Confirm the application ID and full SHA-256 fingerprint with the other device, and discard the preview after any target edit.
4. Submit the confirmed intent and code with `node.PairWithIntent`. Only read-only probes race. The code is posted once on the winning TLS connection within the shared `peer.PairingTimeout` (18 seconds). On identity mismatch, select again. If submission fails, check the pairing state before requesting a fresh invitation.

`POST /api/v1/peers/pair` accepts either legacy address fields or `intent`, not both. For a preview send `intent` and `preview=true` without `code`. For submission send the returned `intent` and `code` without top-level address or fingerprint fields. Manual and legacy invite inputs may omit identity fields; discovery selections require the application ID and full pin at submission.

### Endpoint Tiers

Use `PUT /api/v1/peers/{nodeID}/addresses` with exactly one list. `manualAddresses` or `addresses` updates local overrides only, and an empty list clears them. Only `addresses` with `replaceAll=true` replaces all paths. Keep `networkId` intact on structured endpoints: it identifies the shared network independently of the local profile. Address filtering excludes proxy interfaces, container bridges, cellular adapters, synthetic addresses such as the RFC 2544 Fake-IP range (`198.18.0.0/15`) and bare DNS zones. Dialing follows strict tier order:

| Tier | Source | Behavior |
|---|---|---|
| **Tier 1** | Local manual override (`node.SetPeerManualAddresses` / `PUT /api/v1/peers/{nodeID}/addresses`) | Highest priority on this device; preserved across re-pairing |
| **Tier 2** | Peer-shared manual advertise addresses (`node.SetPeerAdvertiseAddrs` / `PUT /api/v1/peers/advertise-addrs`) | Pushed over `POST /peer/v1/device/endpoints` when the peer's manual settings change |
| **Tier 3** | Automatic LAN and overlay paths | `node.RefreshLocalEndpoints` (`POST /api/v1/peers/endpoints/refresh`) refreshes local advertisements; `node.RefreshDiscovery` runs active peer discovery |

### Overlay Networking

After `node.StartNetwork(opts)`, display `node.NetworkStatus()` (`GET /api/v1/network/status`) and the `Discovered` cards from `node.ListPeers(ctx)` as passive snapshots. Reading cards does not start DNS probes or renew observation times. Call `node.RefreshDiscovery(ctx)` on an explicit foreground refresh.

- **App Network Assistant**: `node.SetUseAppAssistant` (`PUT /api/v1/network/assistant`) controls registration of the live listener with the companion `EasyTier MyGo` app, discovery across shared networks and userspace SOCKS5 routing. Forwarded inbound connections still require mTLS. Direct LAN and standalone overlay paths remain available.
- **Standalone `no_tun` EasyTier**: Manage profiles with `node.UpsertEasyTierProfile`, `node.SetEasyTierProfileEnabled` and `node.DeleteEasyTierProfile` (`/api/v1/network/easytier/profiles`). `peerdisc.FormatMeshHostname` encodes `(service, mygoNodeID, dynamicPort)` into mesh hostnames. On Windows, macOS and Linux (including headless servers), enabling a profile downloads and verifies `easytier-core` `v2.7.2` on demand through `MyGo-Network/etcores` and runs it as a child process with `--no-tun`, an ephemeral `127.0.0.1` SOCKS5 proxy, `--tcp-whitelist` forwarding and the network secret passed through `ET_NETWORK_SECRET`. On Android, enabling a profile runs the bundled 16 KB-aligned `libeasytier_ffi.so` (`v2.7.2`) in-process through `dlopen` with `no_tun = true`, `use_smoltcp = true`, an ephemeral loopback `socks5_proxy` and `tcp_whitelist` inbound forwarding, so it never competes for `VpnService` (`EasyTierCoreStatus.Bundled = true`). On every platform, write-only secrets stay in the OS `SecretStore` or a `0600` private file outside `node.json` and SQLite. Overlapping profiles can delegate to the assistant and resume after a disconnect debounce.

### Refresh Paired Catalogs

Android contacts paired computers automatically on first visibility, resume and route readiness, including when inbound access is disabled. Other hosts that embed a listener-less mobile client set `NetworkOptions.MobileClient`. Use `node.RefreshPairedCatalogs(ctx)` for pull-to-refresh: it joins active requests and can shorten local backoff while respecting `Retry-After`. Subscribe with `node.SubscribeChanges` and, on `core.RecoveryChanged`, read `node.CatalogRecovery()` without disk access. On `core.PeerCatalogChanged`, refresh the visible page and grants. `node.QueryLibraryPreview` can publish local and cached rows before it requests missing summaries. Cancel the page context on navigation to discard late results.

### Paired Grants and Symmetric Library Sync

| Capability | Granted on Pair? | Scope and Rules |
|---|---|---|
| Remote catalog browse, Direct Play and live stream (`stream`) | Yes | All regular local libraries (excludes `<dataDir>/cache/offline`) |
| Delegated download submission (`can_download`) | Yes | Regular local libraries; paused libraries reject writes with HTTP `423` |
| Personal-data oplog sync (`can_sync_userdata`) | Yes | Favorites, ratings, watch history and per-edition resume points |
| Remote AV1 worker assistance (`can_av1`) | Yes (desktop peers) | Temporary worker staging under `<dataDir>/cache/av1-worker` |
| Symmetric file synchronization (`sync`) | **No — explicit two-sided opt-in** | Desktop-to-desktop only; the requester calls `node.RequestPeerLibrarySync`, the recipient chooses a local target library with `node.AcceptSyncLibraryRequest` |

Lifecycle guarantees for paired peers and linked libraries:

- **Resumable sync and live progress**: Pull transfers resume from `.part` and `.meta` files, report live `receiving` and `sending` metrics through `node.SyncProgress()` (`GET /api/v1/sync/progress`, or push updates with `node.SubscribeSyncProgress`), and can be cancelled per `(libraryID, peerID)` with `node.CancelPeerLibrarySync` (`POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/cancel`).
- **Retryable link requests**: Outgoing requests that fail while a peer is unreachable record `last_error` and retry on reconnect, or manually with `node.RetrySyncLibraryRequest` / `node.CancelSyncLibraryRequest` using the same request ID.
- **Unlink and unpair**: `node.UnlinkPeerLibrary` and `node.DowngradePeerAllSyncToStream` preserve local files, and downgrading notifies the peer. `node.RevokePeer` attempts an authenticated `POST /peer/v1/unpair`. Offline removal requires a fresh pinned confirmation for the current pairing. If a legacy peer only returns `403 peer_revoked`, unpair locally after confirming with the other device. Re-pairing resets earlier sync permissions, requests, cursors and deferred operations.

### Multi-Node Backups and Metadata Bundles

`backup` provides five peer backup rule modes (`index_only`, `metadata_only`, `full`, `favorites`, `rule`) with SHA-256 verification before commit. Manage rules with `node.UpsertBackupRule` and `node.RunBackupRule`, and run non-destructive restore drills with `node.RunRestoreDrill`. Per-library metadata bundles are exported and imported with `node.ExportMetadataBundle` and `node.ImportMetadataBundle`, optionally including user data and encrypted with a passphrase (`backup.EncryptFile`).

## 6. Mount Downloads and Reusable UI Panels

### Download Panels

`mediagui` provides reactive MyGo views that take the host's localization callback, colors, window and lifetime. Build one `mediagui.DownloadPanel` per window from the node's download center and keep one `mediagui.DownloadDraft` per window in memory:

```go
panel := mediagui.DownloadPanel{
	Center:   node.Downloads.Center,
	Text:     translate,
	Window:   win,
	Lifetime: appCtx,
	Open:     showTask,
}
draft := &mediagui.DownloadDraft{}

// Inside the Downloads view:
panel.Transfers(draft)

// Inside the Settings view:
panel.Preferences()
```

- **Separate queue and settings screens**: `Transfers` mounts the new-transfer form and filterable queue inside a host scroll view; `Preferences` mounts the device editor without refreshing the queue or reading credentials. The draft keeps an unfinished link and destination across navigation to Settings; discard it when the app locks. The form opens for an empty queue. With transfers present, expand the destination summary to add another. Collapsing the form keeps the draft and destination, and queue feedback stays visible.
- **Focused and search-assisted queues**: `panel.Queue(otherDraft, item)` opens an independent queue focused on a just-approved request, with a separate draft so the original window state survives Back. `panel.TransfersWithSearch(draft, label, start)` adds a host-owned discovery action to the form. `DownloadDraft.Prefill` stages a reviewed magnet without overwriting a later edit.
- **Combined panel**: `panel.View()` places transfers and engine options on one screen.

For engine configuration (managed private `aria2c`, external RPC, direct HTTP and peer outbox delegation), staging ownership and the delegation protocol, see [downloads](downloads.md).

### Task Center and Sync Warnings

Partition a task snapshot with `mediagui.GroupTasks` (running, paused, attention, finished). Render height-bounded, path-redacted logs with `mediagui.TaskLog(scrollRegistry, colors, taskID, rawLog, maxHeight)`, passing the window's `reactive.ScrollRegistry` and a stable task ID so scroll positions survive rebuilds. `mediagui.ProgressBar` draws inline scan and import progress. Build deduplicated, path-free guard banners with `mediagui.SyncWarnings`, and call `mediagui.ReadableRoots` off the UI thread to show whether a paused root is readable again without resuming it automatically.

## 7. Add Online Sources and Website Playback

### Optional Adapter Contracts

The `online` package defines optional interfaces for catalog channels and categories (`online.Browser`, `online.CategoryLister`), search (`online.Searcher`), playback resolution (`online.PlaybackResolver`) and magnet discovery (`online.MagnetBrowser`, `online.MagnetSearcher`). It ships no providers, registry, network client or background jobs, and importing it enables nothing. The host implements adapters, discovers capabilities with type assertions and keeps sources, credentials and preferences. Run `go test ./online` to exercise the offline examples. The [online adapter guide](online-adapters.md) covers pagination, date filters, playback expiry, magnet review and error handling.

### Isolated Website Sessions

`online/web` adds HTTPS sessions and playback relays for host-defined origins without GUI dependencies. It has no built-in sources. Describe each source with a `web.Site`, create a client with `web.New`, install the system browser renderer from `mediagui.NewPageRenderer` before the first request, opt in with `SetEnabled`, and read documents inside `web.Request`:

```go
client := web.New(map[string]web.Site{
	"example": {Domain: "media.example.com", Render: true, Media: true},
})
client.RenderPage = mediagui.NewPageRenderer(win)
client.SetEnabled("example", true)

type listing struct {
	root *html.Node
	base *url.URL
}
got, err := web.Request(ctx, client, "example", func(ctx context.Context, _ uint64) (listing, error) {
	root, base, err := client.Document(web.WithReadySelector(ctx, ".card"), "example", "https://media.example.com/new")
	return listing{root, base}, err
})
if err != nil {
	return err
}
_ = got
```

- `SetEnabled(source, false)` cancels in-flight transfers, and a later opt-in never inherits cookies or pending results. `SetDomain` retires the old origin's requests, cookies, learned paths and cursors; enable the new origin explicitly.
- Direct requests accept only public HTTPS destinations, and every connection checks the resolved addresses. Artwork (`Client.Cover`) and streams carry no page cookies. Asset hosts must be approved through `Site.AllowAsset`.
- `web.WithReadySelector` asks the renderer to wait briefly (at most 2.5 seconds within the caller's deadline) for asynchronously inserted content. Without a renderer, or when `NewPageRenderer` returns nil because no isolated engine is installed, documents are read directly.
- `Client.DirectStreams` extracts direct video choices from a verified item page. `Client.ServeStream` serves direct media and supported unencrypted playlists through a temporary loopback URL, checking every target; cancel its context to close the relay.
- Errors such as `web.ErrVerification`, `web.ErrWebsite`, `web.ErrRestricted` and `web.ErrNoRenderer` retain no URLs or site responses. `Client.Status` reports the last completed request without probing.

Every page loads in a fresh, untrusted session that cannot call app methods or open popups. Windows uses WebView2, macOS uses WKWebView and Linux uses WebKitGTK 6.0 when installed. Android uses an independent WebView profile when AndroidX WebKit supports multiple profiles. See [platform notes](platform-notes.md) for engine requirements and profile cleanup.

### Website Players and Verification

When playback needs the website's own player or a browser check (`mediagui.NeedsWebsite(err)`), hand the page to a `mediagui.WebsitePlayer`:

```go
player := &mediagui.WebsitePlayer{Selector: "#player"}
if err := player.Open(win, client, "example", pageURL, nil, post, func(err error) {
	showRetry(err)
}); err != nil {
	return err
}
defer player.Close()
// Mount player.View() with ui.WebView on desktop, or player.AndroidView() with ui.NativeView on Android.
```

Call `Open` on the UI thread; `post` schedules callbacks on the UI thread. `Selector` is a trusted CSS selector for the player container: the engine expands a unique match in place and keeps its scripts, controls and media session, while a page without a match stays usable for sign-in. Without an isolated engine, `Open` hands the address to the system browser and both views are nil. Close the player on lock, hide or exit, and render related items in the host's own navigation tree.

For a user-assisted check on Android, open the approved original address with `mediagui.NewSiteVerification(target, post, failed)`, mount its `View()` and call `Cookies()` only when the user asks to recheck; this requires WebView `GET_COOKIE_INFO` support. Pass accepted records through the one-use callback from `Client.Verification`, then retry the original operation while its view is still active. Close the check on cancellation or backgrounding without submitting its records.

## 8. Coordinate Independent Viewers

`watchparty` coordinates separate players in an explicitly opened, temporary session. It has no dependency on libraries, pairing or user data, and an application that only calls `core.Open` starts no session or listener.

```go
party, err := watchparty.Listen("127.0.0.1:0")
if err != nil {
	return err
}
defer party.Close()

inv, err := party.Invite(5 * time.Minute)
if err != nil {
	return err
}
// Deliver inv privately. The viewer confirms the sender and destination, then:
viewer, err := watchparty.Join(ctx, inv, watchparty.Permissions{Control: true, Seek: true})
if err != nil {
	return err
}
defer viewer.Leave(context.Background())
```

`Listen` opens an independent TLS 1.3 listener on a concrete IP and port. Invitations are single-use, expire within five minutes and contain a secret, so send each one over a trusted private channel and keep it out of logs. `party.Owner` is the initiating player; `party.Grant` limits who may control playback and seek. Each viewer chooses an authorized local source and reports `Ready` with its own `Binding` before following synchronized seeks, and only `Update.SeekTo` triggers a seek. Run `go run ./watchparty/cmd/demo` with FFmpeg on `PATH` for a three-process example. [Watching together](watchparty.md) describes the full protocol, reconnection and drift correction.

## 9. Wire Android Host Services

Android applications integrate two `//mygo:native` Kotlin bridges. On other platforms their constructors return `errors.ErrUnsupported`.

### Platform Services and Playback (`androidhost`)

Register the network bridge before starting overlay networking, and derive playback capabilities from the device decoders:

```go
host, err := androidhost.NewHost()
if err != nil {
	return err
}
bridge := androidhost.RegisterNetworkBridge(host, func(id string) { node.UpdateMyGoNodeID(id) })
defer bridge.Close()
if err := node.StartNetwork(core.NetworkOptions{}); err != nil {
	return err
}

caps := resolver.NativeMKVClientCaps()
for _, d := range host.Decoders() {
	if !d.Hardware {
		continue
	}
	switch d.Codec {
	case "av1":
		caps.SupportsAV1 = true
	case "hevc":
		caps.SupportsHEVC = true
	case "h264":
		caps.SupportsH264 = true
	}
}
```

This example counts hardware decoders only; `DecoderCap.BitDepth10` reports 10-bit support.

- **Media3 playback**: `androidhost.NewExoPlayerView()` embeds an AndroidX Media3 player through `ui.NativeView`, with `Load(url, startMs)`, track listing and selection, `WatchPlayback` position and buffering callbacks, and player-local gain (`SetVolume` in percent). `Host.SetImmersive` toggles fullscreen display-cutout layout and `Host.SetOrientation` requests `landscape`, `portrait` or `auto`. `Host.SystemBrightness` and `Host.SetWindowBrightness` (percent, or negative to follow the system) adjust activity-local brightness without system-settings permissions.
- **Device services**: Android 12+ Material You palettes (`Host.DynamicPalette`), Jetpack Window hinge posture (`Host.WatchPosture`), Keystore-wrapped 32-byte master keys (`Host.MasterKey`, stored in `noBackupFilesDir`), biometric or device-credential prompts (`Host.AuthenticateDevice`) and camera QR scanning (`Host.ScanQRCode`).
- **Cross-app MyGo network bridge**: `androidhost.RegisterNetworkBridge(host, onConverged)` registers the `MyGo-Network` `nodeid`, `bridge` (including `androidbridge.BridgeIdleSuspender`) and `netaddr` hooks backed by `Host.ResolveNodeID`, `Host.WatchNodeID`, `Host.OpenBridgeFD`, `Host.CloseBridge` and `Host.LinkSnapshotsJSON`, and returns an `io.Closer` that unregisters them. The bundled `AndroidManifest.xml` exports `${applicationId}.mygo.netid` (`MyGoIdentityProvider`, restricted to the four signing SHA-256 fingerprints in `MyGoCertAllowlist.kt`, with a 10-minute reconciliation cooldown and lock-free earliest-timestamp-wins convergence bound to the local `ANDROID_ID`) and declares the `<queries>` entries for `EasyTier MyGo` Binder IPC.
- **Identity and lifecycle**: Forward Activity foreground transitions to `node.SetForeground(bool)` to apply the configured idle policy. The converged identity is stored in `mygo_node_id.json` under `filesDir`; exclude it from Auto Backup (`android:fullBackupContent` / `android:dataExtractionRules`) so a restored device never clones another device's `NodeID`.
- **Website views**: `androidhost.NewSiteView()` provides the single-use, profile-isolated WebView used by `mediagui` for document reads, website players and verification.

### Transfers and Storage Access (`download/transferhost`)

`transferhost.NewHost()` exposes only the app's own executable directory (`Host.Binary`), Wi-Fi state without a cellular underlying network (`Host.WiFi`, `Host.Watch`, which also reports data-sync service timeouts), active-only foreground transfer notifications with host-localized copy (`Host.Foreground`), and user-granted Storage Access Framework export (`Host.ChooseTree`, `Host.Archive`, which verifies the new document without removing the private original).

### Unified 16 KB JNI Builds

Android packages are built as one full-featured variant. `bash tools/build_android_aria2.sh` produces a 16 KB-aligned Bionic PIE `libaria2c.so`, and `bash tools/build_android_easytier.sh` produces the 16 KB-aligned in-process `libeasytier_ffi.so` (EasyTier `v2.7.2`, LGPL-3.0-or-later, loaded with `dlopen`). Both default to `build/full/jniLibs` for `arm64-v8a`. The `download/transferhost` Gradle module packages libraries from `MEDIA_JNI_LIBS`, falling back to `MEDIA_ARIA_JNI` and then `build/full/jniLibs`. Native binaries are never committed; see [third-party notices](third-party.md) for redistribution rules.

## 10. Upgrade Safely and Collect Diagnostics

### Pre-Upgrade Snapshots and Rollback

Verify a release and snapshot all three databases before replacing the application:

```go
if err := updater.VerifyManifest(manifest, releaseKey); err != nil {
	return err
}
if err := updater.VerifyArtifactSHA256(artifactPath, manifest.SHA256); err != nil {
	return err
}
snapshot, err := node.PrepareSafeUpgrade(ctx, manifest.Version)
if err != nil {
	return err
}
_ = snapshot // keep for node.RollbackUpgrade if the updated build fails its health check
```

`node.PrepareSafeUpgrade` wraps `updater.PrepareSafeUpgrade`, writing a verified `VACUUM INTO` copy of `catalog.db`, `media.db` and `userdata.db` into `<dataDir>/upgrade-backup-<version>/` through a temporary directory so an older snapshot is never removed before the new one succeeds. Opening a node keeps at most `updater.DefaultMaxBackups` (`7`) snapshots. Any pending schema migration in `storage.Open` takes its own verified snapshot first, and `db/.schema-upgrading` triggers automatic rollback from `upgrade-backup-pre-migrate` on the next open.

### Restoring a Snapshot

`node.RollbackUpgrade` and `storage.RestoreSnapshot(snapshotDir, dataDir)` run only after every `core.Node` and `storage.Store` handle is closed. From a running node, call `node.StageLocalDBRestore(ctx, snapshotDir)` instead: it validates the snapshot, saves the live databases to `upgrade-backup-pre-restore`, and stages the restore for `core.ApplyPendingDBRestore`, which `core.Open` runs automatically on the next start.

### Redacted Diagnostics

`node.ExportDiagnosticsBundle(ctx)` (`GET /api/v1/diagnostics`, or `node.WriteDiagnosticsJSON` for a `0600` file) collects protocol and database counts, local endpoint tier counts, redacted overlay network status (`network`, without EasyTier secrets), path-redacted FFmpeg and FFprobe availability, probed AV1 encoder capabilities with scrubbed failure reasons, recent tasks and recent optimizer jobs. It never includes tokens, user file paths, titles or credentials, and its `telemetry` field is always `permanently_off`.
