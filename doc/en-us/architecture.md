# Architecture

MyGo-MediaCore is a domain-neutral media library engine for Windows, macOS, Linux, and Android. It stores local libraries, scans and organizes files without overwriting them, serves a loopback HTTP API, streams and synchronizes between paired devices over pinned mutual TLS 1.3, runs multi-node backups and permanent AV1 optimization, and manages FFmpeg and download engines as separate child processes. Optional packages add online adapter contracts (`online`), isolated website sessions (`online/web`), independent viewing sessions (`watchparty`), reusable MyGo UI panels (`mediagui`), and Android bridges (`androidhost`, `download/transferhost`).

The host application owns naming, catalog-code matching, metadata providers, localization, storage conventions, credential service names, key aliases, and platform permissions. Persisted identifiers stay stable across upgrades. Paired peers receive default streaming, delegated download, personal-data sync, and desktop AV1 worker grants on regular local libraries, while symmetric file synchronization requires explicit acceptance on both sides. This page specifies the current design and its invariants; [functions/INDEX.md](functions/INDEX.md) maps each package to its entry points and [user-guide.md](user-guide.md) covers integration tasks.

## Host policy and startup

### Domain policy freeze

Call `domain.Install` with a complete `domain.DomainSpec` once at process startup, before `core.Open` or any code that reads `domain.Current`. `Install` panics when the policy is incomplete (an empty `Scheme` or one containing `/`, `\` or `.`, a missing hash, header or pairing prefix, a `BundleMagic` that is not exactly 8 bytes, an empty `VariantKey`, or a missing parser callback) and when a policy is already in use. The first `domain.Current` read freezes the policy for the lifetime of the process, so a process that never calls `Install` runs on `domain.Default` and leaves every file in standalone unmatched mode. Parser callbacks must be safe for concurrent use.

These fields are persisted or appear on the wire and must stay constant across releases of a given host installation: the hash prefixes (`WorkHashPrefix`, `RootHashPrefix`), the reserved name scheme (`Scheme`, which `domain.Hidden` uses for names such as the download staging directory), the HTTP extension header prefix (`HeaderPrefix`, used by `domain.Header`), the pairing prefix (`PairPrefix`), the timeline JSON keys (`VariantKey`, and `ProfileKey`, which defaults to `timelineProfile`), and the 8-byte backup bundle header (`BundleMagic`). Only recognized, host-normalized catalog codes derive deterministic `MediaID` values (`identity.MediaIDForCode`); unmatched local works, editions, and media files keep stable random identifiers. `platform.SecretServiceName` derives the OS credential service name from `DomainSpec.AppID`.

### Metadata providers

Call `fetchcore.InstallCatalog` during the same startup phase to register host-authorized metadata providers. Without it, only local NFO and companion image sidecars are read (`fetchcore.LocalSidecarProvider`). Each `fetchcore.Engine` owns its HTTP client, per-host rate limiter, credential references, and pending interactive challenge queue, so separate nodes never share provider sessions.

An interrupted metadata lookup retains its original task, work, field selection, and normalized candidates in memory. The actual site and verification generation determine which calls may resume. After the user completes a check, `Engine.RecheckInBrowser` can replay the adapter's bounded metadata reads in the same isolated HTTPS session. Registered public and optional-cookie sites support these reads. Only optional-cookie sites can receive a temporary cookie. An adapter implementing `VerifiedProvider` can read the checked detail page first and validate it against the original query. Only the request that encountered that page receives its address. Other pending items run their own lookups. A failed check preserves the outstanding work and updates the prompt when a later page asks for verification. Rechecking consumes each result once and rereads the user's field locks before merging. Incomplete provider chains never establish a cached miss. See [verification and retries](user-guide.md#continue-a-metadata-lookup-after-verification).

Fetch submits only disagreements on fields eligible for the requested operation. The store compares the proposed values for each field with pending and decided reviews for the work in one write transaction. Replaying an unchanged disagreement leaves the decision and the task's new conflict count untouched. Scheduled lookups exclude works awaiting review and works already reviewed. An explicit lookup can still fill missing fields.

### Node lifecycle

The host holds the OS data-directory lock (`platform.LockDataDir`) for as long as a node is open, including during upgrades. `core.Open` resolves and persists the device's unified 64-bit `4x4` MyGo `NodeID` via `MyGo-Network/nodeid` while preserving the existing 32-character lowercase hex `identity.NodeID` database primary key and the Ed25519 TLS 1.3 certificate pin. It mounts every authenticated `/peer/v1/*` route before starting the mutual-TLS listener, reconciles interrupted tasks and file-safety journals, prunes old upgrade snapshots, and launches background file watching and sync loops. `core.OpenWithForeground` does the same but establishes window visibility before routine loops start. Attach `platform.SecretStore` and any Android native bridges (`androidhost.RegisterNetworkBridge`) before calling `Node.StartNetwork` and `Node.Downloads.Start`.

Before `StartNetwork`, `Node.NetworkStatus` projects saved settings directly. Enabled profiles report `inactive` until startup, and the snapshot includes platform support and the pinned version. Installation stays unconfirmed until the live manager checks the core. Reading the snapshot opens no native libraries or bridge sessions and performs no installation scans.

`Node.Close` cancels active tasks and background schedulers, releases wake leases and standalone EasyTier child processes, waits for canceled request handlers to release their database references, drains workers and peer connections, and closes all three SQLite handles.

## Storage and upgrade boundary

### Triple-database isolation

`storage.Store` physically isolates node state across three SQLite WAL databases under `<dataDir>/db`:

| Database | Contents | Isolation Boundary |
|---|---|---|
| `catalog.db` | Lightweight work identity and per-node availability index | Safe for peer catalog exchange; never stores titles, covers, synopses, or file paths |
| `media.db` | Libraries, roots, works (including opaque host `domain_meta_json`), editions and files (`unit_kind` / `unit_index`, defaulting to `feature` / `0`), field locks, tiered peer endpoints, sync state, and device-local [download tables](downloads.md) | Opaque `domain_meta_json` is excluded from public API JSON; `WorkFilter.HasFilesOnly` remains opt-in; paired peers hold default `stream`, `can_download`, `can_sync_userdata`, and desktop `can_av1` grants on regular local libraries (excluding `<dataDir>/cache/offline`) and store Tier 1 local manual overrides (`manual_addresses_json`) separately from Tier 2/3 peer-shared or auto-discovered endpoints (`remote_endpoints_json`) |
| `userdata.db` | Favorites, ratings, per-edition playback progress, watch history, custom lists, and `userdata_oplog` | Keyed by persisted work and edition IDs; excluded or retired cleanly when exporting/restoring without private user data |

Peer-supplied data never reaches `catalog.db` as titles, sort keys, or paths, and persisted `NodeID`, `LibraryID`, `MediaID`, `EditionID`, and `FileID` semantics are preserved across every schema upgrade.

### Schema migrations and rollback

`storage.Open` inspects all three schema histories before applying any migration and refuses to open a database whose history is newer than the binary supports or has gaps. Whenever a migration is pending on an existing non-empty installation, it creates and verifies a consistent `VACUUM INTO` snapshot (with `PRAGMA integrity_check`) under `<dataDir>/upgrade-backup-pre-migrate` and writes `db/.schema-upgrading` before mutating tables. A failed pre-migration snapshot blocks schema changes. A migration that fails during the same open closes the handles and restores the snapshot immediately. If the process stops mid-upgrade, the next open detects `db/.schema-upgrading` and rolls back all three databases from the verified snapshot before retrying. A marker that is not a regular file aborts the open.

### Snapshots, pruning, and metadata bundles

`updater.PrepareSafeUpgrade` writes a verified triple-database snapshot to `<dataDir>/upgrade-backup-<fromVersion>` before an application update. It and `core.Open` (whenever no `.schema-upgrading` marker is present) prune `upgrade-backup-*` directories to at most `updater.DefaultMaxBackups` (`7`), always protecting a newly created snapshot. Invoke `storage.RestoreSnapshot` only after closing all database handles; publication failures reverse completed renames in reverse order and preserve the fallback directory path in the error report if reversal fails.

Scoped metadata bundle exports (`backup.ExportMetadataBundle`) preserve host `domain_meta_json` and media-unit columns while omitting transfer queues and device private keys. Restores (`backup.ImportMetadataBundle`, `backup.RestoreMetadataBundle`) accept older bundle schemas, honor active field locks and reviewed non-empty metadata, leave the previous complete database set intact if a target library is missing or an export fails, and retire old `userdata.db` files and WAL/SHM sidecars when restoring without user data.

## Scanning, watching, and organization

`watcher.Watcher.Run` registers directories through fsnotify, samples changed paths after quiet periods, and reconciles roots hourly to recover missed events. When a directory and its children change together, the watcher samples the subtree once per quiet interval, so a single burst of filesystem events never confirms that a file has finished changing. `RootsChanged` signals membership changes, and overflow or registration errors schedule a rate-limited repair. `watcher.Watcher.Poll` requires consecutive matching changed signatures before triggering an incremental scan and resets the stability counter whenever a root returns to baseline. Files recorded or forgotten during an active `scanner` walk take precedence over older poll observations. The scanner skips dot-prefixed names, including the reserved `domain.Hidden` directories.

Only explicit absence or a complete healthy walk supplies negative evidence. An unreadable, missing, or token-mismatched library root, or a sudden drop exceeding the mass-delete threshold (`safefs.CheckRootHealth`), trips a `SyncLibraryGuard` and never justifies deleting database records. Local guards stay paused until the user explicitly resumes them and never auto-resume on restart.

`organize` and `peersync` never overwrite existing media files (`safefs`). They reuse hash-verified local files, journal every move so an interrupted operation recovers on the next open, and preserve originals if a cross-volume commit fails.

## Local API and change events

`server.NewWithToken` mounts `/api/v1/*` (including `/api/v1/network/*` and `/api/v1/downloads/*`) and optional host extension routes behind a single bearer check. Without an operator token it generates a random 256-bit token; an operator-supplied token must be at least 32 printable, non-whitespace ASCII characters (`server.ErrWeakAPIToken`). Tokens stay in memory and are never persisted or logged. `Server.Start` refuses non-loopback addresses while remote access is disabled in the node configuration.

`Node.SubscribeChanges` delivers change kinds with a node-local revision. Merge pending kinds on the UI thread and read the latest state. `NetworkChanged` refreshes only visible network information from memory, `RecoveryChanged` reports foreground catalog activity, `PeerCatalogChanged` reports peer catalog or outbound availability changes, and `DataChanged` covers persistent data and unclassified legacy events. `Node.Subscribe` still receives every kind.

## Catalog browsing and recovery

`Node.QueryLibrary` applies device scope, library browse grants, local/remote availability, video codec/AV1, full-text, and entity filters before pagination, ordering deduplicated results by update time, title, release year (placing unknown years last), or a deterministic shuffle seed. Full summaries are hydrated only for the visible page, and `Node.QueryLibraryPreview` can show cached rows before remote hydration. On demand, `POST /peer/v1/metadata/browse` returns bounded batches of media IDs paired with the requested sort key, or a searchable page of entity facets. The server always intersects requests with active browse grants (including empty searches), the client keeps remote sort keys out of `catalog.db`, and offline entries fall back to catalog codes and unknown years when metadata is unavailable.

List and label queries request missing metadata from online catalog owners in batches of up to 100 distinct IDs. Each successful response removes those IDs from subsequent requests. Items without catalog ownership retain authenticated fallback.

`Node.RefreshPairedCatalogs` joins per-device recovery. Up to four requests run at once with independent timeouts. A newer catalog or grant revision invalidates the current page and prompts a bounded retry from a fresh manifest, and the scheduler respects `Retry-After`. Snapshot pages must match one manifest and digest before publication, and concurrent catalog callers share one trailing pass. A missing address can trigger discovery once per 30 seconds within a foreground period. Mobile clients start outbound catalog recovery on first display, after pairing, and when a route becomes ready, even with inbound access disabled.

## Peer protocol and networking

### Authentication and routes

Cross-device operations pass through `peer.Server.HandleAuthenticated`: mutual TLS 1.3 with Ed25519 certificate pinning, plus a per-operation library grant check in each handler. Every request and response carries the `peer.HeaderMyGoNodeID()` header so paired peers' `mygo_node_id` values populate and update automatically. Forwarded sockets from network bridges enter `Server.InjectRawConn` and pass the same mTLS checks; rejected sockets close. Every incoming peer authenticates with mutual TLS regardless of the path it arrived on.

A request without a client certificate receives `403`. A certificate with no stored pairing receives `403` with a JSON body carrying `error=peer_revoked` and `confirmed=true`, so an offline peer learns about an unpairing on its next request. A pairing lookup failure returns `503` with `Retry-After`. The [revocation](#pairing-generations-and-revocation) rules describe how a client acts on that signal.

### Endpoint tiers and discovery records

Endpoints are dialed strictly in tier order. Within a tier, a successful automatic IP is preferred for up to one minute, subject to an explicit network selection:

| Tier | Provenance (`source`) | Storage |
|---|---|---|
| Tier 1 | `local_manual`: addresses typed and verified on this device | `manual_addresses_json` |
| Tier 2 | `peer_manual`: manual addresses advertised by the peer | `remote_endpoints_json` |
| Tier 3 | `peer_auto`, `lan_discovery`, `bridge`, `local_ptr`: automatic, discovered, or bridge-reported addresses | `remote_endpoints_json` |

Automatic addresses exclude proxy TUN adapters, container and VM bridges, RFC 2544 Fake-IP space (`198.18.0.0/15`), overlay DNS sentinels, link-local, documentation, and other reserved ranges. Pairing saves a verified address typed by the local user as a Tier 1 override, while addresses obtained from discovery, invitations, and device ID resolution keep their original routing constraints.

Advertisements and discovery views project interface and service snapshots without active DNS enrichment. `EnrichPeerEndpointsByLocalPTR` is an explicit diagnostic requiring forward confirmation. `RefreshDiscovery` issues bounded probes on demand. `ResolvePeerEndpoints` with a nil context is passive, while `ResolveAfterFailure` targets untried paths. A discovery observation keeps the application ID, device ID, certificate, address, and network together. `PeerCandidates` ranks local manual, peer manual, and automatic endpoints. Each normalized address and case-sensitive public `NetworkID` identifies a path, and independent sources can support the same path. Keep HTTP pools separate by scope and use `WithPeerEndpoint` to bind proxy selection and DNS to the originating manager. Legacy implicit routing requires a single active manager and an unambiguous route.

Automatic `.local` addresses require a current, unambiguous LAN service record matching the host and port; without one, the client skips system DNS for that candidate. Explicit manual names retain normal resolution. The paired transport shares recovery by device, certificate, and network generation, including after withdrawal of the last known address. A lookup has a three-second budget, and failures back off from five to sixty seconds.

For automatic pings, the best previously reachable IP gets a bounded attempt before any backup name lookup, including when the previous measurement is more than a minute old. An automatic IP verified within the last minute gets a 150 ms head start; other IPs may start after that, and failure releases the alternatives and name fallback immediately within the shared deadline. Manual addresses keep their priority. Repeating an unchanged RTT leaves the stored measurement untouched.

Each stored path can have multiple sources, and the retention limit counts 16 distinct paths. At capacity, manual choices take priority and remaining slots cover distinct networks before additional paths. Inbound endpoint and name changes commit against the pairing generation captured at authentication. Stopping the listener intentionally queues an empty `endpoints` array for reachable peers, which withdraws the sender's advertised paths while preserving local overrides, bridge routes, and independent LAN observations. Omitted or null fields and lists containing only invalid addresses leave the prior snapshot intact.

`NetworkManager.BridgeProjection` distinguishes an incomplete table from a confirmed withdrawal. A complete snapshot can retire the bridge source while preserving independent LAN and manual paths.

A device ID alone cannot merge application instances. `MergeDiscoveredPeers` selects whole records and distinguishes paths by address and network when a full fingerprint is missing. LAN cards look up the original DNS-SD observation by socket and check device, metadata, and application scope before using its name, platform, and observation time. Unverified standalone observations use the runtime sample time. Names and platforms are display hints only.

### Network lifecycle and listener transitions

`NetworkManager` coordinates LAN mDNS, the optional App Network Assistant, and standalone EasyTier. An assistant snapshot can delegate overlapping profiles, and a disconnect alone cannot erase stored bridge paths. Standalone readiness depends on observed runtime state. Desktop installations remain leased through child and CLI exit, and Android tracks native instances by manager and profile. Route changes invalidate pending probes and dials. Close stops admission, cancels retries, and waits for owned resources. Host callbacks run outside manager locks. A retiring manager releases its own native binding before the next manager starts.

Visibility drives routine work. Hiding cancels routine work until the next foreground period. Desktop resume follows the remote access setting, and disabling inbound access keeps the listener and LAN announcements off. `BackgroundPassiveInbound` keeps desktop inbound service available, while under `BackgroundSuspend` an initially hidden idle manager starts suspended. Active transfers retain their own leases. A hidden desktop with no transfer lease releases outbound-only standalone instances, while a passive listener retains its instance and exit watcher and, after readiness, suspends periodic CLI observation until the window or a transfer needs it again. Hidden overview requests show manually configured addresses without enumerating interfaces, and an active listener continues to answer authorized inbound requests according to the host policy.

`Node.SetRemoteAccess` reserves a socket with `endpoints.ListenStoredTCP`, saves the actual address, and publishes it via `Server.ReplaceListener` before retiring the previous listener. Bind or save failure preserves the working listener. The node owns LAN discovery beyond the initiating request, and a discovery failure leaves the new listener active. Disabling stops discovery and drains requests with a bounded shutdown. `Node.RemoteAccessError` reports the last transition stage without paths.

`Server.ListenerTCP` reports the port and IPv4 loopback coverage of the same socket, and `NetworkConfig.LocalListenerFunc` supplies these facts to network arbitration. Native loopback forwarding requires a matching service registration receipt and an eligible port on that specific proxy network. A change in socket coverage, even at the same port, invalidates the previous decision, and the LAN listener stays in place. Desktop proxies that provide no per-network capability fields can still supply address hints to paired peers when the registered port matches the local loopback listener, but hints alone cannot pause a standalone network. A network explicitly marked outbound-only supplies no inbound address.

A remote-only standalone route change signals just the affected device IDs through `NetworkConfig.OnStandalonePeers`, while `NetworkConfig.OnStandaloneUpdate` handles local endpoint changes. The two signals are coalesced separately, so a remote port change does not trigger an announcement to every paired peer. `NetworkOptions.LegacyProbePort` is an optional TCP compatibility hint; the deprecated `DiscoverPort` is used only when the new value is zero, and neither changes the mDNS port or the bound service port.

### Transfer leases and inbound callbacks

`Node.BeginNetworkTask` returns a context, an idempotent finish function, and an admission flag. Always defer finish, including on denial. Logical leases survive manager replacement, and `Node.Close` cancels tasks and waits for completion before closing storage. Progress events do not control leases. `peersync.Options.BeginTransfer` covers admitted sync work and authorized sends, and `download.Host.BeginTransfer` covers download dispatch. `Server.RegisterStreamRouteWithTransfer` admits inbound playback after grant and path checks, through file close or transcoder exit; stalled writes have per-write deadlines. Remote playback uses `Manager.SetLeaseAcquireFunc`, and offline response ownership ends at EOF, read failure, or close. `RegisterStreamRoute` retains the callback-free API. A supplied callback must return a callable finish function even on denial. Denied or already canceled admission returns `503`.

## Pairing, grants, and library sync

### Pairing and default grants

Each pairing invitation belongs to the listener, advertised settings, and device identity that issued it. Replacing any of these invalidates the code, including attempts still preparing a QR image, and `PairingInvite.OnInvalidated` notifies a view of consumption, replacement, or expiration. A fully pinned invitation may refresh its address using both device identifiers before submitting a code. The submission is never replayed.

`Node.PairWithIntent` uses `Server.PairAndStore` to track the selected TLS certificate from submission through the local commit. During this interval, a reverse request with that certificate and no stored pairing receives HTTP 503 with `Retry-After`; it gains no access and cannot signal revocation. Pending entries are reference counted and released on every return path. A missing unrelated certificate still receives HTTP 403.

Pairing grants `stream`, `can_download`, `can_sync_userdata`, and desktop `can_av1` on every regular local library, excluding internal `<dataDir>/cache/offline` caches. `Store.PeerPermissions` reads the effective permission matrix in bulk and returns an error if root ownership cannot be established. Use `Store.ListPeerBindings` when no catalog statistics are needed.

### Pairing generations and revocation

`Store.BeginPeerSession` captures a pin and generation per open store and peer. Perform network I/O outside the commit lock, then use `PeerSession.Apply` for local changes and `Close` after the final application. Never re-enter the same pairing from the callback. Even re-pairing with the same certificate invalidates older results. Bridge updates also check the device mapping.

**Revocation** — Authenticated `POST /peer/v1/unpair` acts on its own pairing generation, and unpairing sends it to online peers. An unpaired certificate returns `403` with `error=peer_revoked` and `confirmed=true`; lookup failure returns `503`. For indirect reports, only a complete JSON denial of at most 4096 bytes with that exact error code signals possible revocation. `ConfirmPeerRevocation` independently pings the pinned peer across its paths, and removal requires explicit confirmation on that check and a current session. A successful ping, ambiguous denial, cancellation, or legacy response without confirmation preserves trust. Older clients can still read the error code. Explicit cleanup removes trust before cached files and can retry unfinished cleanup while the peer remains unpaired. Re-pairing symmetrically resets prior per-peer sync permissions, cursors, requests, and deferred operations via `Store.ResetPeerSessionOnPair`.

### Library sync requests

Computer-to-computer file synchronization starts with a durable `sync_requests` record. The requester names its source library (`Engine.RequestLibrarySync`), and the recipient explicitly chooses a local target library (`Engine.AcceptSyncRequest`) before either node receives `sync` permissions. Only desktop nodes take part; mobile peers are rejected with `ErrMobileSyncUnsupported` and use `stream` instead. Even after the recipient withdraws its last address, the requester can queue one pending request, retry it under the same ID, or cancel it. Outgoing requests that fail delivery record `last_error` and remain retryable via `Engine.RetrySyncRequest`, `Engine.CancelSyncRequest`, automatic retry on peer reconnect or background sync cycles, and multi-address failover across Tier 1/2/3 endpoints in `peer.SyncClient`.

Automatic resume and periodic sync run on a single foreground scheduler. A completed maintenance round resets the one-minute deadline, and a burst of readiness updates during that round schedules one follow-up. Use `Engine.HasActiveTransfer` for power requests; `Engine.ActiveTransfers` also returns recently completed send rows for display.

### Sync downgrades and resumable transfers

Downgrading a linked library from `sync` back to `stream` notifies the peer bilaterally (`GuardActionUnlinked`), and offline peers converge on reconnect. Remote-originated `paused_warning` mirrors reconcile against the peer's live guard state upon reconnect. Resolved path-conflict reviews and healthy sync passes clear stale `sync_deferred_ops` and sync error tasks automatically, and Task Center alerts can be dismissed individually (`Node.DismissTask`) or cleared in bulk (`Node.ClearAttentionTasks`).

Pull transfers resume across interruptions from staged `.part` and `.meta` files, backfilling the sender's verified SHA-256 on the first chunk for fast-hashed files and persisting `InitialDedupDone` before initial file pulls. Throttled inbound and outbound `TransferProgress` snapshots reconcile with the Task Center and are exposed through `GET /api/v1/sync/progress` and `POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/cancel`.

### Personal-data replay

`Store.ApplyPeerUserdataOps` orders per-edition playback resume points deterministically by rewatch epoch, revision, and device ID. Independent watch-history event IDs allow late-arriving sessions to merge without rewinding current progress, and replaying an unchanged operation appends no duplicate log row.

## Streaming, playback, and AV1 optimization

Playback source resolution shares a three-second deadline across up to four simultaneous requests, and progress lookup has a separate 1.2-second deadline. `ReopenPlaybackSession` preserves a host-selected position by skipping the progress pull. `Manager.Revoke` interrupts reads and stalled writes for one ticket. `Store.BeginPeerPlayback` binds sender cancellation to the current pairing and library. `ServeLiveStreamHead` checks access and availability without starting an encoder.

`peer.WithDirectPlay` gives the pinned transport four seconds in total to connect and obtain headers and the first media byte. With another address available the first attempt gets at most one second. A stalled upstream read with multiple paths ends the response after 1.5 seconds. The next request prefers other paths in the same tier for ten seconds. No bytes from another response are appended. `Manager.PlaybackProgress` reports the ticket's received byte count, interruption and access denial to the local player. Waiting for a downstream write does not count as an upstream stall. A denial stops automatic recovery.

Remote remuxing and transcoding require FFmpeg on the source. Quality scoring uses the output codec and height ceiling of a live transcode while preserving the original file metadata. The encoder emits fragmented MP4 with a 500 ms fragment limit; remuxing retains the input keyframe cadence.

`ffmpegbin` resolves FFmpeg and FFprobe across custom paths, private managed `<dataDir>/bin` installs (`ffmpegbin.Install` downloads pinned, SHA-256-verified GPL-3.0 FFmpeg 9.1 archives only on explicit desktop user request), application bundles, `PATH`, and OS package-manager prefixes (reading fresh Windows registry `Path` entries and macOS/Linux Homebrew paths), hiding console windows on Windows. `peer.ServeLiveStream` owns the FFmpeg child process for both local loopback and peer requests, cancelling the process, closing pipes, and waiting on client disconnect.

Permanent AV1 optimization (`optimizer`) probes candidate hardware and software encoders concurrently against a `256x256` synthetic input with hardware-native 8-bit `nv12` fallback and explicit rate-control flags (`av1_nvenc` VBR CQ, `av1_amf` CQP). It enforces quality (VMAF/SSIM), stream-integrity, and recovery-area preservation checks before replacing files. Paired desktop peers with `can_av1` can serve as remote mTLS workers (`optimizer.MountWorkerRoutesWithOptions`).

`Node.ExportDiagnosticsBundle` (`GET /api/v1/diagnostics`) exports database and endpoint tier counts alongside strictly path-redacted FFmpeg/FFprobe availability, probed AV1 encoder capabilities and scrubbed failure reasons, recent tasks, and recent optimizer jobs. Logs, diagnostics, and notifications scrub filesystem paths and secrets.

## Downloads delegation

`core.DownloadService` (`Node.Downloads`) runs the `download` scheduler with private managed `aria2c` RPC, an external `aria2c` RPC endpoint, or direct HTTP/HTTPS. On desktop, `download.Install` fetches a pinned `aria2` archive only on explicit user request and verifies its SHA-256 digest and executable architecture; Android bundles `libaria2c.so`. A paired peer supplies only a target library ID, an idempotent client request ID, and one transfer source over `/peer/v1/downloads/`, and never file paths, executable names, engine arguments, or RPC secrets. Outgoing delegations wait encrypted in `download_outbox` until acknowledged. Interrupted transfers resume only inside `.owner`-verified staging directories (`domain.Hidden("staging")`) created by the scheduler, and imports never overwrite existing files. Credentials live in `platform.SecretStore`. [Downloads](downloads.md) specifies the protocol, staging, engine isolation, and Android build.

## Online adapters and website sessions

The host chooses [online adapters](online-adapters.md) by capability. Browsing a channel or category requires no search text. Each catalog entry carries a title and a source-scoped reference, and playback addresses are resolved after selection. Browsing or searching for magnet candidates requires a separate user request, and a selected magnet enters download review (`Center.ReviewMagnets`, `Center.ConfirmMagnet`) before dispatch. `online` ships no providers and has no dependency on the node, metadata engine, player, or download queue.

`online/web` isolates website sessions and playback relays without GUI dependencies. It ships no built-in sources: the host supplies a `web.Site` policy per stable source identifier, and `web.New` copies that policy without opening sessions. Direct requests accept only public HTTPS destinations, `Client.SetDomain` revokes old requests, cookies, learned paths, and cursors, and artwork and streams carry no page cookies. `Client.ServeStream` relays direct media and supported unencrypted playlists through a temporary loopback address, checking every target.

`mediagui.NewPageRenderer` renders documents in the system browser engine with a fresh untrusted session per page; no page can call application methods or open popups. `mediagui.WebsitePlayer` hosts one UI-thread-only untrusted view that keeps the site's player in place, falling back to the system browser when no isolated engine is available. Windows uses WebView2, macOS WKWebView, Linux optional WebKitGTK 6.0, and Android an `androidhost.SiteView` WebView with a separate disposable profile and no JavaScript bridge; [platform notes](platform-notes.md) list the engine requirements. Sites, selectors, branding, and preferences stay in the host.

## Independent viewing sessions

The optional [watchparty](watchparty.md) package depends on no library, pairing, or user data. Only a host that calls `watchparty.Listen` opens a listener, which owns its temporary TLS 1.3 identity and orders control events. Invitations are single-use and expire within five minutes, and each accepted membership binds to a fresh in-memory client certificate. Each participant maps an item to an independently authorized source; joining grants no peer permissions and creates no catalog or personal-data relationship. Reconnection obtains the latest snapshot without replaying old seek commands.

## Reusable UI and mobile bridges

`mediagui` partitions Task Center snapshots (`GroupTasks`), renders progress meters and path-redacted scrollable logs (`ProgressBar`, `TaskLog`), mounts combined or split download queues and preferences (`DownloadPanel`, `DownloadDraft`), derives path-free sync warnings and effective library permissions (`SyncWarnings`, `EffectiveSyncMode`), and hosts website views (`WebsitePlayer`, `SiteVerification`). The host provides localized copy, theme colors, actions, and window-owned scroll registries.

`androidhost` bridges Android playback (`ExoPlayerView`), isolated website views (`NewSiteView`), hardware `MediaCodecList` probing, Material You palettes, Jetpack Window foldable hinge posture, QR scanning, biometric prompts, Keystore master-key wrapping, and MyGo network integration: `MyGoCertAllowlist`; the exported `${applicationId}.mygo.netid` `MyGoIdentityProvider` with dual sibling discovery, a 10-minute reconciliation cooldown cache, and bidirectional earliest-timestamp-wins consensus bound to `selfAndroidId`; the lifecycle-aware `MyGoBridgeClient` passing Binder `Os.socketpair` FDs with `Host.CloseBridge` idle unbind; and `MyGoNetworkSnapshot` `ConnectivityManager` link snapshots wired via `androidhost.RegisterNetworkBridge`. Application permissions, key aliases, and filenames remain owned by the host. `Host.SystemBrightness` reads device brightness as a percentage, `Host.SetWindowBrightness` scopes activity brightness to 1–100% (or a negative value to follow the system), and `ExoPlayerView.SetVolume` adjusts only that player instance's gain from 0–100%. Both writes execute on the Android main thread without modifying global system settings or requesting extra permissions.

`download/transferhost` exposes the packaged `aria2c` binary, Wi-Fi state, data-sync service timeouts, the foreground transfer notification, and Storage Access Framework archiving (`Host.ChooseTree`, `Host.Archive`). Android bundles 16 KB-aligned `libaria2c.so` and `libeasytier_ffi.so` (EasyTier `v2.7.2`, loaded in `no_tun` mode); desktop runs FFmpeg/FFprobe, aria2, and optional standalone EasyTier strictly as separate child processes. [Third-party components](third-party.md) record the license boundaries.
