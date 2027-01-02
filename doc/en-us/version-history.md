# Version history

## v0.7.1

- Hosts can reuse a successful [verification session](user-guide.md#continue-a-metadata-lookup-after-verification) for another work on the same site and HTTPS host. Idle sessions expire after 15 minutes. Each work keeps its own request and identity checks.
- A pending connectivity check no longer replaces the first item lookup. Private views can return from approved account pages. Android supports these redirects and can unload an idle document without exporting credentials.
- Repeated metadata proposals preserve pending and completed reviews. Background enrichment skips pending and reviewed works.
- Desktop web views use a host timer for dynamic pages so throttled script timers cannot stall the readiness check.
- Go `1.27.5`, MyGo `v1.0.0-beta.20`, MyGo-UI `v0.3.1`, MyGo-Network `v0.4.0` and MyGo-Helper `v0.1.2` checked, unchanged.

## v0.7.0

- [Direct Play](architecture.md#streaming-playback-and-av1-optimization) limits the wait for the first media byte and prefers another authorized path after a stall. Hosts can observe read progress, interruptions and access denials. Range checks reject changes in the requested interval, file length or previously reported digest.
- Live transcodes deliver shorter MP4 fragments. Source selection takes the sending device's conversion capabilities and the delivered video quality into account. Android reports playback intent, buffering and completion separately.
- [Metadata verification](user-guide.md#continue-a-metadata-lookup-after-verification) can resume a pending lookup in the user's isolated browser session. Adapters can validate the checked detail before leaving it. Login forms, interactive checks and ordinary page scripts have distinct outcomes.
- Hosts can enforce language and navigation policies on [website pages and embedded players](online-adapters.md). Alternate and inactive links no longer replace the active route.
- Updated MyGo to `v1.0.0-beta.20`, AndroidX Media3 to `1.11.2`, WebKit to `1.18.0`, Window to `1.5.1`, ZXing Core to `3.6.0` and the optional desktop aria2 build to `1.37.0-motrix.30`. Go `1.27.5`, MyGo-UI `v0.3.1`, MyGo-Network `v0.4.0` and MyGo-Helper `v0.1.2` checked, unchanged.

## v0.6.0

- Added [embedded website controls](online-adapters.md) that keep the original player and its session in place. Hosts can request a bounded wait for dynamically rendered cards before reading a document.
- Extended isolated browsing and playback to optional WebKitGTK 6.0 on Linux and AndroidX WebKit `1.14.0` on Android. Android hosts can present a private verification view, retry the interrupted request and clear the view's data on close. See [engine requirements](platform-notes.md).
- Go `1.27.5`, MyGo `v1.0.0-beta.17`, MyGo-UI `v0.3.1`, MyGo-Network `v0.4.0` and MyGo-Helper `v0.1.2` checked, unchanged.

## v0.5.1

- Added reusable origin policies, isolated sessions, document loading and checked playback relay. Native hosts can use the system browser engine and automatically hand playback to the website.
- Go `1.27.5`, MyGo `v1.0.0-beta.17`, MyGo-UI `v0.3.1`, MyGo-Network `v0.4.0` and MyGo-Helper `v0.1.2` checked, unchanged.

## v0.5.0

- Added [independent viewing sessions](watchparty.md) with expiring invitations, certificate-bound controls, selective seek following and reconnect snapshots. The demo uses three processes and separate synthetic videos.
- Added keyword-free browsing and category interfaces, source-scoped date filters and pagination, and explicit magnet review and confirmation for local or paired targets.
- Retained interrupted metadata operations by site and task. A recheck resumes only the affected works, including single and final items, with field locks and batch undo intact.
- Mobile clients recover paired catalogs on foreground entry, including with inbound access disabled. A changed grant or advancing catalog triggers a fresh manifest before the affected page is accepted.
- Bounded concurrent playback lookups, separated known-position reopens, and tied stream cancellation to tickets and grants. Remux and transcode header probes avoid launching FFmpeg.
- Checked Go `1.27.5`, MyGo `v1.0.0-beta.17` and MyGo-Helper `v0.1.2` (unchanged). Updated MyGo-UI to `v0.3.1` and MyGo-Network to `v0.4.0`.

## v0.4.0

- Added the public `online` package. Hosts can independently implement catalog search, playback resolution and magnet search. Includes a bilingual integration guide and an executable offline example.
- Added source-scoped references, pagination, expiry checks, link redaction and result validation. No provider, network requests, background work, playback or downloads are enabled. Existing metadata, sync and storage formats are unchanged.
- Checked Go `1.27.5`, MyGo `v1.0.0-beta.17`, MyGo-UI `v0.3.0`, MyGo-Network `v0.3.2` and MyGo-Helper `v0.1.2`.

## v0.3.3

- Prioritize existing transfers. Collapsing the new transfer form preserves the draft link and destination in that window. The form reopens when a replacement destination is needed.
- Group download preferences and hide filters for empty queues. Updated MyGo-UI to `v0.3.0` and MyGo-Network to `v0.3.2`. Checked Go `1.27.5`, MyGo `v1.0.0-beta.17` and MyGo-Helper `v0.1.2`.

## v0.3.2

- Keep a verified, manually entered address across pairing and preview. Reject delayed name and endpoint updates from an earlier pairing, including when the certificate is unchanged.
- Withdraw advertised addresses when a listener is deliberately stopped. Preserve local overrides, independently observed routes and pending sync requests. A request queued offline can be retried or canceled using the same ID.
- Retain alternative networks when address lists are full. Automatic probes give a working IP priority over backup names and reserve time for fallback when an IP stops responding.
- Suspend idle desktop CLI polling while keeping passive listeners available. Skip unchanged round-trip time updates.
- Updated MyGo-Network to `v0.3.1` and MyGo to `v1.0.0-beta.17`. Checked Go `1.27.5`, MyGo-UI `v0.2.0` and MyGo-Helper `v0.1.2`, unchanged.

## v0.3.1

- Fixed a race that could remove a newly paired peer if a reverse request arrived before the initiator finished saving the pairing. The selected certificate receives a retryable denial during that interval. Access still requires a stored pairing.
- Checked Go `1.27.5`, MyGo `v1.0.0-beta.16`, MyGo-UI `v0.2.0`, MyGo-Network `v0.3.0` and MyGo-Helper `v0.1.2`, unchanged.

## v0.3.0

- Added `PreviewPairing` and `PairWithIntent` for explicit confirmation of a discovered peer. Invitations expire with the listener or identity that issued them. Automatic cleanup requires a verified revocation from the current pairing.
- Bound endpoint recovery to the paired identity and network. Automatic `.local` addresses use current LAN service records. Explicit manual names remain available. A successful automatic IP gets a short head start on subsequent checks.
- Added per-network proxy selection, native IPv4 loopback listener receipts, targeted recovery when a remote route changes, and ordered shutdown of inbound handlers. Host applications can use `Engine.HasActiveTransfer` to separate active work from retained progress rows.
- Directory notifications now coalesce overlapping changes. Idle libraries use periodic reconciliation to recover missed events. Foreground maintenance and resume requests share a scheduler.
- Added `fsnotify` `v1.8.0` and updated MyGo-Network to `v0.3.0`, MyGo-UI to `v0.2.0` and MyGo-Helper to `v0.1.2`. Go `1.27.5` and MyGo `v1.0.0-beta.16` were checked and remain unchanged.

## v0.2.2

Upgraded to `MyGo-Network v0.2.1` and `MyGo-UI v0.1.3`, eliminated all fixed TCP and UDP port occupation (migrating to OS-allocated persisted dynamic TCP ports and unified `_mygo._tcp.local.` mDNS LAN discovery), added in-process Android `no_tun` standalone EasyTier networking via bundled 16 KB page-aligned `libeasytier_ffi.so` (`EasyTier v2.7.2`), consolidated Android packaging into a single unified full-featured build (removing the `-tags=store` split), and migrated overlay networking and discovery to zero-polling `bridge.Manager` (`BackgroundSuspend` / `BackgroundPassiveInbound`) and `peerdisc.Engine` (no database schema migration required).

Changed `config.DefaultPeerListenAddr` to `"0.0.0.0:0"` (migrating legacy `":42891"` / `"0.0.0.0:42891"` / `"[::]:42891"` defaults in `config.LoadOrCreate` while preserving custom ports), switched `peer.Server.Start` to `endpoints.ListenDynamicTCP` with automatic persistence of the OS-assigned port back into `node.json` (`core`) and automatic `:0` fallback when occupied, removed all hardcoded `:42891` fallback assumptions in `peer`/`core`, and replaced `peer/discovery.go`'s legacy private UDP `:42890` broadcast socket with `MyGo-Network/landisc` (`_mygo._tcp.local.` over shared `SO_REUSEADDR`/`SO_REUSEPORT` `:5353` with loopback-only bind protection, zero background polling, and `TTL=0` goodbye + socket teardown on suspend/stop).

Added `peer/etffi.go`, `peer/etffi_android.go` (`dlopen("libeasytier_ffi.so", RTLD_NOW)` binding `parse_config`, `run_network_instance`, `retain_network_instance`, `collect_network_infos`, `get_error_msg`, `free_string`), `peer/etffi_other.go`, `peer.BuildStandaloneEasyTierTOML` (`no_tun = true`, `use_smoltcp = true`, `accept_dns = false`, ephemeral loopback `socks5_proxy`, and `tcp_whitelist`), `peerdisc.FormatMeshHostname` dynamic-port mesh hostnames (`<svc>-<16hex>-<4hexport>`), process-wide synchronized `Retain` lifecycle management across concurrent standalone profiles, `EasyTierCoreStatus.Bundled`, and two-pass exact multi-profile `<peer>.et.net` IPv4 resolution in `NetworkManager.matchOverlayDial`. Added `tools/build_android_easytier.sh` compiling pinned EasyTier `v2.7.2` `easytier-ffi` with 16 KB ELF `PT_LOAD` alignment (`-Wl,-z,max-page-size=16384 -Wl,-z,common-page-size=16384`), `llvm-strip`, and `llvm-readelf` verification. Removed `download/full_android.go`, `download/store_android.go`, and Gradle `store` exclusions so `download/transferhost/kotlin/build.gradle.kts` unconditionally packages `libaria2c.so` and `libeasytier_ffi.so` from `MEDIA_JNI_LIBS` (falling back to `MEDIA_ARIA_JNI` or `build/full/jniLibs`).

Refactored `peer.NetworkManager` onto `MyGo-Network/bridge.Manager` + `arbitrator.Arbitrator.ManagerHook` and `MyGo-Network/peerdisc.Engine` (zero background polling tickers): added `Node.SetForeground` / `NetworkManager.SetForeground` driving Android `BackgroundSuspend` (15-second idle grace when backgrounded with zero active transfer leases tears down `OpWatch`, pauses standalone EasyTier and `_mygo._tcp.local.` mDNS, and invokes `androidbridge.IdleSuspendHook()` -> `androidhost.Host.CloseBridge()` -> `MyGoBridgeClient.close()` `unbindService` for 0% idle CPU while keeping active transfer leases awake), added rate-limited public `GET /api/v1/peer/discover` and cert-bound `peer.ProbeDiscover`, enriched `ServiceRegistration` metadata (`mygo_node_id`, `node_id`, `display_name`, `platform`, `cert_fp`, `cert_sha256`), extended `peer.DiscoveredPeer` with `Source` (`"lan"`, `"assistant"`, `"easytier"`) and `NetworkName`, added `NetworkStatus.Suspended` and per-network `NetworkStatus.DiscoveredByNetwork` (`NetworkManager.DiscoveredByNetwork`), added on-demand `Node.RefreshDiscovery` / `NetworkManager.RefreshDiscovery` running parallel `<450ms` LAN mDNS queries and bounded overlay probes, and wired `ResolveTargetAddrs` to `peerdisc.Engine.ResolveNodeID` (`ResolveQuery{Refresh: true}`). Synced `androidhost` Kotlin bridges (`MyGoIdentityProvider.kt` 10-minute cooldown cache; `MyGoBridgeClient.kt` cached `isHubInstalled`, single-source-of-truth `attachLifecycle`, `wake()`, and `close()`) and added `Host.CloseBridge` (`androidhost.RegisterNetworkBridge` keeps its 2-argument signature). Upgraded `MyGo-Network` to `v0.2.1` and `MyGo-UI` to `v0.1.3`; checked Go `1.27.5`, MyGo `v1.0.0-beta.16`, and `MyGo-Helper v0.1.1`, unchanged.

## v0.2.1

Fixed a recursive notification storm when read-only `Node.NetworkStatus()` or `Node.ListPeers()` was called before `Node.StartNetwork()` while a `Node.Subscribe` callback refreshed peer state (no database schema migration required).

Updated `Node.NetworkStatus()` (`core/network.go`) to construct its pre-`StartNetwork` fallback snapshot in strictly read-only mode with nil notification/bridge callbacks, and updated `peer.NetworkManager` pre-`Start` setters (`SetProfiles`, `SetUseAppAssistant`, `SetLocalMyGoNodeID`) to skip `OnStatusChanged` until `Start` has run. Added regression tests `TestNetworkStatusAndListPeersBeforeStartNetworkNeverNotify` (`core`) and `TestNetworkManagerSettersBeforeStartNeverNotify` (`peer`). Checked Go `1.27.5`, MyGo `v1.0.0-beta.16`, `MyGo-UI v0.1.2`, `MyGo-Network v0.1.4`, and `MyGo-Helper v0.1.1`, unchanged.

## v0.2.0

Integrated `github.com/YuanZhe-99/MyGo-Network v0.1.4` across `identity`, `config`, `storage`, `peer`, `streaming`, `core`, `server`, and `androidhost` to add unified `4x4` MyGo `NodeID` identity, `EasyTier MyGo` App Network Assistant integration, standalone on-demand desktop `no_tun` EasyTier networking, shared overlay arbitration, and Android cross-app Binder/ContentProvider networking bridges (preserving all existing 32-hex `identity.NodeID` database primary keys and Ed25519 TLS 1.3 `CertSHA256` pins with zero re-pairing).

Added `media.db` migration 22 adding `paired_peers.mygo_node_id` (indexed) and purging legacy cached Fusion sentinels (`100.100.100.1`, `100.100.100.2`, `100.100.100.53`, `fd4d:7947:6f00::/48`), RFC 2544 Fake-IP addresses (`198.18.0.0/15`), link-local `169.254.0.0/16`, and bare overlay DNS zones (`et.net`, `<tailnet>.ts.net`, `mygo.internal`), plus `EndpointSourceBridge`, `*.mygo.internal` endpoint kind recognition, `tcp://` URL stripping in `NormalizePeerAddress`, and read-time sanitization. Added `identity` helpers (`LocalMyGoNodeID`, `NormalizeMyGoNodeID`, `FormatMyGoNodeID`, `ValidMyGoNodeID`), `X-MyGo-Node-ID` peer header exchange with automatic `mygo_node_id` backfill for already-paired devices, optional `mg=` QR invite encoding within the `<= 340`-byte budget, `4x4` `NodeID` and URL pairing in `Node.PairWithPeer`, and live runtime `NodeID` convergence updates (`Node.UpdateMyGoNodeID`, `Node.RefreshMyGoNodeID`).

Migrated `peer/netaddr.go` and mTLS dialing to `MyGo-Network/netaddr` and `MyGo-Network/dialer` (excluding proxy TUNs, localized Hyper-V/container/VM bridges, Fusion sentinels, Android cellular CGNAT `rmnet`/`ccmni`, Fake-IP ranges, and bare overlay DNS zones). Added `peer.NetworkManager` (wired via `Node.StartNetwork` and `/api/v1/network/*` routes) coordinating three connectivity layers: (1) `EasyTier MyGo` App Network Assistant (`MyGo-Network/bridge`) with `ServiceRegistration`, live peer resolution across shared EasyTier & Tailscale networks, userspace / Android Mode B loopback SOCKS5 dialing, `bridge.ListenInbound` injection into `peer.Server` TLS 1.3 mTLS (`Server.InjectRawConn`), and transfer-scoped `bridge.Lease` acquisition during active streaming (`streaming.Manager.SetLeaseAcquireFunc`), file sync, and download outbox replay; (2) standalone desktop on-demand `no_tun` EasyTier (`MyGo-Network/etcores` `v2.7.2`) with write-only `SecretStore` / `0600` fallback storage, `ET_NETWORK_SECRET` env isolation, ephemeral loopback SOCKS5 + `--tcp-whitelist`, `<hostname>.et.net` + virtual IPv4 advertising, and `MyGo-Network/arbitrator` delegation (`PublicNetID` overlap + 3-second disconnect debounce), clearly reported as desktop-hosted (`unsupported`) on Android; and (3) existing Tier 1 / Tier 2 / Tier 3 direct IP & LAN endpoints. Added redacted `DiagnosticsBundle.Network`.

Extended `androidhost` with `MyGoCertAllowlist.kt` (pre-populated with the four official signing SHA-256 fingerprints), exported `${applicationId}.mygo.netid` `MyGoIdentityProvider.kt` (dual discovery, lock-free IPC, `Binder.clearCallingIdentity()`, bidirectional `Earliest-Timestamp Wins` bound to local `ANDROID_ID`, `onConverged` + `onActivityResumed` refresh), `MyGoBridgeClient.kt` (Binder `Os.socketpair` FD), `MyGoNetworkSnapshot.kt` (`ConnectivityManager` link snapshots), merged manifest `<queries>` + `<provider>`, regenerated `//mygo:native` bindings (`ResolveNodeID`, `WatchNodeID`, `OpenBridgeFD`, `LinkSnapshotsJSON`), and `androidhost.RegisterNetworkBridge`. Added `MyGo-Network v0.1.4`; checked Go `1.27.5`, MyGo `v1.0.0-beta.16`, and `MyGo-UI v0.1.2`, unchanged.

## v0.1.12

Stabilized `TestStreamModeZeroLocalLibraryProgressForceFlushFailoverAndHeadProbe` in `core` under `-race` and `CGO_ENABLED=0` by tracking initial post-pair `syncNewPeerAsync` completion (`Node.pairSyncDone`) so background pairing userdata sync cannot race ahead of the explicit failover push assertion, guarding the synthetic test clock with a mutex, and using a closed ephemeral loopback port for the failover target. Checked Go `1.27.5`, MyGo `v1.0.0-beta.16`, and `MyGo-UI v0.1.2`, unchanged.

## v0.1.11

Hardened cross-device playback progress synchronization, Stream-mode on-demand userdata pulls, remote `HEAD` byte-range preflighting, and watch-history tombstone replication across `backup`, `core`, `peer`, and `streaming`, and upgraded `MyGo-UI` to `v0.1.2` (no database schema migration required).

Added `backup.RegisterPeerRoutesWithNotify` so inbound `POST /peer/v1/userdata/push` updates invoke host change notifications (`Node.notify`) whenever entries apply, added `Tier 1 > Tier 2 > Tier 3` multi-address failover (`RankedEffectiveAddresses`) and peer-seen healing to `PushUserdataToPeer` and `SyncUserdataFromPeer`, and authorized `"watch_history"` tombstones over `/peer/v1/userdata/*` within each peer's media scope. Added `Node.UpdateEditionProgressWithOpts` and set `ForceFlush: true` on `Node.UpdateEditionProgress` so explicit progress saves always emit `userdata_oplog` entries even for short playback deltas. Wired bounded on-demand peer userdata pulls before `ResolveEditionProgress` in `GetWorkDetail`, remote work detail hydration, and `OpenPlaybackSession`, backfilled missing `Edition.DurationMs` from single-part `MediaFile.DurationMs` (locally and in remote work detail responses), switched peer endpoint presence checks to `EffectiveAddresses`, added deterministic container MIME fallbacks in `ResolveLocalStreamFile`, and updated `streaming.Manager` `ModeDirectPlay` proxying to forward HTTP `HEAD` requests without copying a response body. Upgraded `MyGo-UI` to `v0.1.2`; checked Go `1.27.5` and MyGo `v1.0.0-beta.16`, unchanged.

## v0.1.10

Hardened remote playback recovery, live-transcode start-offset seeking, cross-device timeline-safe progress resolution, Android ExoPlayer idle recovery, and clean background-loop shutdown on `Node.Close` (no database schema migration required).

`streaming.Manager` now refreshes peer endpoint lists dynamically via `SetPeerLookup`, fails over across ranked `Tier 1 > Tier 2 > Tier 3` addresses and evicts stale half-open pooled connections when an upstream address drops, enforces a per-read body idle watchdog so stalled TCP sockets abort promptly instead of wedging playback, and forwards `?startMs=` (`Ticket.StartMs`) to `peer.ServeLiveStreamAt` / `peer.BuildFFmpegLiveArgsAt` (fast `-ss` input seek before `-i`). Added `Store.ListMediaProgress` and `Node.ResolveEditionProgress` (wired into `GetWorkDetail`, remote work detail hydration, and `ResolvePlaybackSourcesWithCaps`) so playback progress synced via `userdata_oplog` across Stream-mode devices with distinct random `EditionID`s resolves automatically onto verified `SameTimeline` editions without ever leaking across different cuts. Updated `androidhost` `AndroidExoPlayerView` (`play` and `seekTo`) to automatically re-`prepare()` when recovering from `Player.STATE_IDLE` after transient stream errors and clear `lastError` upon reaching `Player.STATE_READY`. Tracked `watcher`, background sync, and background fetch loops under `Node`'s background wait group so `Node.Close` drains all SQLite readers before closing database handles on Windows. Checked Go `1.27.5`, MyGo `v1.0.0-beta.16`, and `MyGo-UI v0.1.1`, unchanged.

## v0.1.9

Made offline unilateral-unpair lifecycle tests in `core` close and reopen the simulated offline node (`Node.Close` / `Open`) before unilateral revocation so background outbound sync goroutines cannot race ahead of the post-wake assertions under `-race`. Checked Go `1.27.5`, MyGo `v1.0.0-beta.16`, and `MyGo-UI v0.1.1`, unchanged.

## v0.1.8

Added symmetric peer unpairing, bilateral `sync → stream` unlinking, clean re-pair session resets, and automatic plus manual sync error recovery across `storage`, `peer`, `peersync`, `core`, and `server` (no database schema migration required).

Added authenticated `POST /peer/v1/unpair` (`peer.NotifyUnpair` and `peer.Server.SetOnUnpaired`) plus structured `HTTP 403 {"error":"peer_revoked"}` detection (`peer.IsPeerRevokedBody`) so removing a device unpairs online peers immediately and converges offline peers automatically upon receiving a certificate-pinned `peer_revoked` rejection (`Node.SetPeerRevokedNotifier`), while preserving local media files on both sides. Added transactional `Store.ResetPeerSessionOnPair` invoked on both sides of `/peer/v1/pair` so re-pairing resets stale sync permissions, states, requests, deferred ops, and catalog/userdata cursors to clean `stream` mode while retaining Tier 1 local manual override addresses (deferring `onPaired` until after the pairing HTTP 200 response flushes and skipping auto-revocation during the initial post-pair handshake window). Downgrading `sync → stream` (`Engine.SetPeerLibraryMode` and `Node.DowngradePeerAllSyncToStream`, `POST /api/v1/peers/{nodeID}/downgrade-stream`) now pushes a bilateral `GuardActionUnlinked` transition over `/peer/v1/sync/guard` and converges offline peers via `GET /peer/v1/sync/libraries` while clearing stale errors, cursors, and pending requests.

Added auto-healing and explicit manual cleanup for persistent sync errors and alerts: `Store.DismissTask` / `Node.DismissTask` (`DELETE /api/v1/tasks/{taskID}`), `Store.ClearAttentionTasks` / `Node.ClearAttentionTasks` (`POST /api/v1/tasks/clear-attention`), automatic resolution of stale sync tasks on recovery/unlink/revocation (`ResolveSyncTasksForLibrary`), `Engine.ClearPeerLibraryError` / `Node.ClearSyncPeerLibraryError` (`POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/clear-error`), `Store.DismissOrphanedLocalGuard` / `Node.DismissOrphanedLibraryGuard` (`POST /api/v1/sync/libraries/{libraryID}/dismiss-guard`), automatic pruning of revoked peers from `sync_library_guards` (`PrunePeerFromSyncGuards`), conflict `sync_deferred_ops` reconciliation during pull cycles and Review item resolution/dismissal, remote-originated `paused_warning` catch-up reconciliation on reconnect (never auto-resuming local storage guards), and `Node.SyncAllNow` (`FullSyncSummary`) for full catalog + symmetric library + userdata sync. Checked Go `1.27.5`, MyGo `v1.0.0-beta.16`, and `MyGo-UI v0.1.1`, unchanged.

## v0.1.7

Added automatic filtering of invalid local proxy TUN adapters (`Meta`, `Mihomo`, `Clash`, `sing-box`, `Surge`, tiny `/30`–`/32` point-to-point proxy links), RFC 2544 Fake-IP ranges (`198.18.0.0/15`), overlay DNS service IPs (`100.100.100.100` / `100.100.100.101`), and container/VM bridges in `peer` (`netaddr.go`) while preserving physical LAN and valid overlay subnets (including macOS `utun` Tailscale and EasyTier subnets). Added verified mDNS (`<hostname>.local`), Tailscale MagicDNS (`*.ts.net` via local `100.100.100.100:53` PTR + CLI fallback), and EasyTier MagicDNS (`*.et.net` / custom zone via local `100.100.100.101:53` PTR, `easytier-cli` fallback, and receiver-side PTR enrichment) discovery alongside Fake-IP-bypassing pinned mTLS dialing. Added `media.db` migration 21 splitting `paired_peers` into Tier 1 local manual overrides (`manual_addresses_json`) and Tier 2/3 peer-shared manual or auto-detected endpoints (`remote_endpoints_json`, dropping Fake-IP/reserved IPs while preserving legacy hostnames as manual), QR URI `<= 340`-byte budgeting, active `POST /peer/v1/device/endpoints` push on host manual-address or interface changes, strict `Tier 1 > Tier 2 > Tier 3` selection with cross-tier failover, direct purging of self-IP collisions and certificate-mismatched auto endpoints, `POST /api/v1/peers/endpoints/refresh`, `manualAddresses` support on `PUT /api/v1/peers/{nodeID}/addresses`, and redacted `localEndpointCounts` in `Node.ExportDiagnosticsBundle`. Upgraded MyGo to `v1.0.0-beta.16`; checked Go `1.27.5` and `MyGo-UI v0.1.1`, unchanged.

## v0.1.6

Added the `ffmpegbin` package for unified desktop FFmpeg and FFprobe discovery (custom path, private `<dataDir>/bin` managed runtime, bundled dir, `PATH`, fresh Windows HKCU/HKLM registry `Path` and WinGet/Scoop/Chocolatey directories, and macOS/Linux Homebrew and standard package prefixes) plus checksum-verified one-click managed installation and removal of pinned GPL-3.0 FFmpeg 9.1 archives (`BtbN/FFmpeg-Builds` on Windows/Linux and Martin Riedl on macOS) with PE/ELF/Mach-O header validation and hidden Windows console subprocesses across `probe`, `peer`, `streaming`, and `optimizer`. Extended `NodeConfig.FFmpegPath`, `ProbeReport` (`FFprobeFound`, `FFmpegSource`, `FFmpegVersion`, `ManagedInstalled`, `CustomPath`, and `Redacted()` for peer/diagnostic safety), `Node.SetFFmpegPath`, `Node.InstallManagedFFmpeg`, `Node.RemoveManagedFFmpeg`, and local API routes (`POST /api/v1/optimizer/ffmpeg/install`, `DELETE /api/v1/optimizer/ffmpeg`, and `ffmpegPath` on `/api/v1/optimizer/device-settings`). Enriched `Node.ExportDiagnosticsBundle` (`GET /api/v1/diagnostics`) with strictly path-redacted FFmpeg/FFprobe availability, probed AV1 encoder capabilities and per-encoder failure reasons, recent tasks, and recent optimizer jobs. No database schema migration is required. Go `1.27.5`, MyGo `v1.0.0-beta.15`, and `MyGo-UI v0.1.1` were checked and remain unchanged.

## v0.1.5

Simplified paired-device permissions in `media.db` migration 20 so pairing automatically grants streaming (`stream`), delegated downloads, personal-data sync (`can_sync_userdata`), and desktop AV1 worker assistance across all regular local libraries (excluding internal `<dataDir>/cache/offline` caches), removing the `off` library mode while keeping symmetric `sync` opt-in and peer revocation intact. Fixed stuck outgoing sync-library requests by adding `RetrySyncRequest`, `CancelSyncRequest`, `POST /peer/v1/sync/requests/{requestID}/cancel`, matching local API routes (`POST /api/v1/sync/requests/{requestID}/retry` and `/cancel`), automatic retry on peer reconnect and sync cycles, and multi-address failover in `peer.SyncClient`. Improved Windows NVIDIA (`av1_nvenc`) and AMD (`av1_amf`) AV1 encoder probing and encoding (`256x256` synthetic frame, concurrent probing, hardware-native `nv12` 8-bit fallback, explicit `-rc vbr`/`-rc cqp -qp_i -qp_p` arguments, redacted dual-depth error diagnostics, `20s` node probe timeout, and hidden Windows console subprocesses). Added automatic local snapshot retention keeping at most 7 `upgrade-backup-*` snapshots (`updater.DefaultMaxBackups`, `PruneBackupsKeeping`, invoked in `PrepareSafeUpgrade` and `core.Open`). Upgraded MyGo to `v1.0.0-beta.15`; checked Go `1.27.5` and `MyGo-UI v0.1.1`, unchanged.

## v0.1.4

Added live bidirectional peer-sync transfer progress tracking (`receiving` and `sending` directions, rolling throughput, resume indicators, privacy-safe basenames, and optional `Sync-Progress` batch hints) via `Engine.ActiveTransfers`, `Node.SyncProgress`, `Node.SubscribeSyncProgress`, `Node.CancelPeerLibrarySync`, Task Center `sync` job reconciliation, and local API routes (`GET /api/v1/sync/progress`, `POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/cancel`, and `transfers` in `GET /api/v1/sync/overview`). Fixed two resumable-transfer bugs: updating `.meta` with the sender's verified SHA-256 on the first chunk for fast-hash-first files (plus `HTTP 416` range resets and mid-transfer hash-drift detection) and persisting `initial_dedup_done` before file downloads during `StartInitialSync`, while replacing the global sync mutex with waitable per-`(peer, library)` serialization. No database schema migration is required. Go 1.27.5, MyGo v1.0.0-beta.14, and MyGo-UI v0.1.1 were checked and remain unchanged.

## v0.1.3

Computer-to-computer sync now starts with a durable library-link request. The requester names its source library, the recipient receives an authenticated request and chooses a local target library, and both nodes receive sync permissions only after acceptance. Added the `/peer/v1/sync/requests` request, accept, and decline routes, matching local API routes, `media.db` v19 `sync_requests` storage, and idempotent two-node regression coverage. Go 1.27.5, MyGo v1.0.0-beta.14, and MyGo-UI v0.1.1 were checked and remain unchanged.

## v0.1.2

Library queries now combine search, browse grants, filters and ordering before pagination. The optional authenticated metadata browse route supplies sort keys and facet choices. Existing summaries gain an optional release date. Neither catalog synchronization nor database schemas change.

Android hosts can adjust the current player's volume and the activity's brightness independently of device settings. Regenerate native bindings and implement the new methods if you supply your own host or player. Go 1.27.5 and MyGo v1.0.0-beta.14 were checked and remain unchanged.

## v0.1.1

Hosts can place the download queue and device preferences on separate screens. A window-local draft preserves edits through navigation to settings. Queue filters leave task state and server permissions intact. The original combined view remains available. No schema, service or protocol changed. Checked Go 1.27.5 and MyGo v1.0.0-beta.14, unchanged.

## v0.1.0

First public Go module. Checked Go 1.27.5 and MyGo v1.0.0-beta.14 on 2026-12-19. Shared controls use MyGo-UI v0.1.0. Hosts own naming, matching, metadata policy, translations and platform permissions.

Media schema v17 preserves prior identifiers and adds opaque work metadata and media unit fields. Startup now verifies a three-database snapshot before migrating existing installations.

Media schema v18 adds independent download grants, durable tasks, a protected outbox and file associations. Managed, external and direct transfers share the same controls. Peer delivery uses authenticated endpoints. See [downloads](downloads.md).
