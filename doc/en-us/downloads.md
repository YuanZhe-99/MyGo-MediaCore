# Downloads

MyGo-MediaCore provides a unified transfer service (`download`, `download/transferhost`, `core.DownloadService`, and `mediagui.DownloadPanel`) supporting private managed `aria2c` RPC, external `aria2c` RPC, direct HTTP/HTTPS downloads, and mutual-TLS peer delegation.

The [magnet search interface](online-adapters.md) describes review candidates. The service performs no searches or automatic submissions. `download.MagnetKey` checks compatibility with the engine offline, normalizing hexadecimal and base32 v1 topics to the same private comparison key. Keep the key and link out of logs, diagnostics and catalog data. After source validation, use `DownloadDraft.Prefill` on the window thread. Ask before replacing existing input. Prefilling leaves the target and queue filter intact and starts no transfers.

`Center.ReviewMagnets` returns the current destinations and queue matches for display. Only after explicit destination approval, call `Center.ConfirmMagnet` with a fresh opaque request ID and keep that ID for retries. It checks the source, current grants, root guards, device capability and duplicates again before normal dispatch. An existing matching task is returned with `ErrConflict`. Local and pending sources can be matched while their encrypted payloads are available. After delivery or payload cleanup the originating center can recognize its submissions during the current process while their tasks remain visible. Peers never advertise source identities. `DownloadPanel.Queue` shows a focused queue by client request ID without changing the regular form or filter.

The host supplies the authenticated caller identity, active library grants, root-health check, hidden staging directory name, local library scanner/indexer callbacks, and OS credential store hooks. A remote peer supplies only a target `libraryId`, an idempotent `clientRequestId`, and a single transfer source (URI or bounded `.torrent` payload). Filesystem paths, executable names, engine flags, and RPC secrets are never accepted from a peer. Pairing enables `can_download` across regular local libraries (excluding internal `<dataDir>/cache/offline` caches), while unpairing revokes access and invalidates pending outbox entries.

## Window integration

Hosts can separate active transfers from engine configuration or mount the combined legacy surface:

- **Split surfaces**: Mount `DownloadPanel.Transfers(draft)` in the application's Downloads view and `DownloadPanel.Preferences()` in the application's Settings view. The host owns outer scroll containers and supplies localized strings through `DownloadPanel.Text`. Pass one `&mediagui.DownloadDraft{}` per window to preserve an unsubmitted link and target selection across view switches; keep the draft strictly in memory and discard it whenever the app locks or exits the workflow. External RPC secrets stay confined to the mounted preferences editor. The new transfer form opens for an empty queue. With transfers present, expand the destination summary to add another. Collapsing the form keeps the draft and selected destination. Queue feedback stays visible.
- **Combined surface**: `DownloadPanel.View()` renders transfers and expandable engine preferences together for hosts using a single screen.

`DownloadPanel.TransfersWithSearch` adds a localized host action to the new transfer form. `DownloadDraft.HasSource` includes both link text and a picked torrent. Picking a torrent stages its bounded bytes until the user explicitly submits or removes it. `DownloadDraft.ClearPrefill` clears only the reviewed magnet if it still matches. Discard the entire draft on lock. If a live peer refuses a task listing, its offers are withdrawn even if a previous target read succeeded. Connectivity failures alone preserve the last authorized offers for offline delivery.

Queue filters switch between active transfers, items needing attention, and finished records without altering persisted task state or server permissions. Paused transfers and queued outbox requests remain visible, and an unacknowledged peer request retains its original client request ID. While the initial snapshot read is still in flight or a refresh fails, the panel suppresses item counts and empty-state banners and withholds stale action buttons until a subsequent refresh succeeds.

## Protocol and delivery

Paired devices hold download permission across regular local libraries until unpaired; `Node.SetDownloadGrant` and `PUT /api/v1/peers/{nodeID}/downloads/{libraryID}` remain available for backward compatibility and keep paired grants active. Switching a library between `stream` and `sync` leaves queued download tasks intact.

Peer delegation runs over certificate-pinned mutual TLS 1.3 under `/peer/v1/downloads/`:

| Endpoint | Purpose |
|---|---|
| `GET /peer/v1/downloads/targets` | Lists eligible regular local libraries (`id`, `name`, and `guarded` pause flag) |
| `POST /peer/v1/downloads/tasks` | Creates or reconciles an idempotent task keyed by `(caller, clientRequestId)` |
| `GET /peer/v1/downloads/tasks` | Lists tasks submitted by the authenticated peer |
| `POST /peer/v1/downloads/tasks/{id}/{action}` | Executes `pause`, `resume`, `cancel`, or `retry` on the caller's task |
| `DELETE /peer/v1/downloads/tasks/{id}` | Clears a finished task record while preserving its deduplication key and imported media files |

A library paused under a root-health guard rejects incoming task writes with HTTP `423 Locked`. Repeating a `(caller, clientRequestId)` pair with a different payload is rejected.

Outgoing peer delegations are encrypted at rest in `download_outbox` until acknowledged by the target device. Before transmission, the origin refreshes the target's live library list and permissions. An unsent outbox entry can be moved atomically to local execution; once transmission has started, any ambiguous network error reconciles against the target using the original `clientRequestId` so tasks are never duplicated.

`download.Host.BeginTransfer` admits downloads, delegation attempts and target refreshes for dispatch. The queue uses the returned context and calls the completion function on termination or denied admission. Queue inspection, UI refresh and local publication do not request their own leases. `core.Node` wires this callback to `Node.BeginNetworkTask`.

## Execution

The bearer-authenticated local API exposes `/api/v1/downloads/` with `targets`, `tasks`, and `outbox`, accepting an optional `peer` query parameter to dispatch or control remote tasks:

- **Task creation**: Submit `clientRequestId`, `libraryId`, and either a `uri` (`http://`, `https://`, or `magnet:`) or a base64-encoded `torrent` file (at most 4 MiB before encoding).
- **Outbox management**: Use `POST /api/v1/downloads/outbox/{id}/local?library=...` to move an unsent delegation to a local library, or `retry` and `cancel` to control queued entries. Neither permission-management routes nor outbox endpoints exist on the peer protocol.

Local execution enforces strict staging, resume, and engine isolation rules:

- **Managed RPC & direct HTTP**: Managed `aria2c` spawns with a fresh random RPC secret on an ephemeral IPv4 loopback port (with hidden console windows on Windows). Direct HTTP transfers validate destination addresses on every connection and redirect, and resume partial downloads only when backed by a strong HTTP validator (`ETag` / `If-Range`); if an upstream strong `ETag` changes mid-transfer, the active range aborts and the next retry discards the stale partial and control file cleanly.
- **Desktop binary discovery & private install**: `download.FindEngine` probes an explicit custom path, `<dataDir>/bin/aria2c`, the application bundle directory, standard macOS/Linux package prefixes (`/opt/homebrew/bin`, `/usr/local/bin`, `/usr/bin`, `/opt/local/bin`), and `PATH`. `download.Install` downloads the pinned Motrix `aria2` archive (`1.37.0-motrix.28`) only on explicit user request, verifying both the archive SHA-256 digest and the extracted PE/Mach-O/ELF executable architecture header.
- **External RPC boundary**: Configuring an external `aria2` RPC endpoint routes locally submitted tasks on that device to the external server's storage (storing the RPC secret in `platform.SecretStore`), whereas incoming delegations from paired peers always execute on the receiving device's own managed engine or direct HTTP fallback.
- **BitTorrent isolation & seeding bounds**: Managed BitTorrent fetches metadata first, validates the info hash and relative paths, strips web seeds, disables direct DHT, peer exchange (PEX), and local peer discovery (LPD), and proxies tracker announces through a local loopback bridge. Private torrents use only their embedded trackers; optional public tracker refreshes (`download.RefreshTrackers`) read `ngosang/trackerslist` over HTTPS on explicit user request. Queue concurrency spans `1–8`, peer limits span `10–200`, `0` speed means unlimited, and seeding defaults to off (with optional bounds of `15`, `60`, or `180` minutes or ratios of `0.5`, `1`, or `2`, stopping as soon as either limit is reached).
- **`.owner`-verified staging & zero-overwrite import**: In-flight transfers live under a hidden staging folder (`domain.Hidden("staging")`) outside scanned library paths. Every task directory carries an `.owner` record binding the device, library, root, and task ID: interrupted transfers resume only inside directories proving scheduler ownership, and pre-existing unowned directories are never imported or deleted during cleanup. Before importing completed files, the node re-verifies library permissions and mount health, never overwrites existing destination files, and keeps a hardlink to staging while seeding remains active.

## Android build

Android uses a single unified full-featured build bundling both 16 KB-aligned native binaries into `MEDIA_JNI_LIBS` (or legacy `MEDIA_ARIA_JNI`, defaulting to `build/full/jniLibs`):

- **Bundled Bionic PIE `aria2c` (`tools/build_android_aria2.sh`)**: Set `ANDROID_NDK_HOME` and run `bash tools/build_android_aria2.sh`. The script verifies source SHA-256 digests for `zlib 1.3.1`, `OpenSSL 3.5.10`, and `aria2 1.37.0`, compiles a position-independent executable against Bionic into `build/full/jniLibs/arm64-v8a` by default, and verifies dynamic dependencies and 16 KB ELF load-segment alignment (`libaria2c.so`).
- **Bundled in-process EasyTier FFI (`tools/build_android_easytier.sh`)**: Run `bash tools/build_android_easytier.sh` into the same `jniLibs` directory to compile pinned EasyTier `v2.7.2` (`easytier-ffi`) as a 16 KB-aligned `ET_DYN` shared library (`libeasytier_ffi.so`) for zero-VPN `no_tun` standalone EasyTier networking. Point `MEDIA_JNI_LIBS` (or `MEDIA_ARIA_JNI`) to the absolute `jniLibs` directory for external builds with native library extraction enabled, and include complete corresponding source, build scripts, and notices alongside binary distributions.

On Android, Wi-Fi-only transfers are enabled by default (`transferhost.Host.WiFi`). The foreground service notification (`transferhost.Host.Foreground`) appears with generic localized copy only while local transfer work is actively running, and Android data-sync service timeouts pause active tasks cleanly until the user resumes them. Downloaded files live in a dedicated device library that survives clearing the offline playback cache, and explicit archiving (`transferhost.Host.ChooseTree`, `transferhost.Host.Archive`) copies and hash-verifies files into a user-granted Storage Access Framework document tree while keeping the private original intact.
