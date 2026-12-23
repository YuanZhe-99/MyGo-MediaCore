# Downloads

The host supplies the authenticated caller, current library grants, root health, staging directory name, local indexer and device credentials. A peer supplies a library ID, client request ID and one source. File paths, executable names, engine arguments and RPC secrets never come from a peer. Pairing enables `can_download` across regular local libraries (excluding internal offline caches) while revoking the peer removes access and pending offers.

## Window integration

Mount `DownloadPanel.Transfers` in the download destination and `DownloadPanel.Preferences` in the host's settings list. The host owns the scrolling regions and supplies translated labels. Pass one `DownloadDraft` per window to keep an unfinished link and destination through a view rebuild. Discard it on lock or leaving the workflow. The draft stays in memory. RPC credentials belong only to the mounted settings editor. `DownloadPanel.View` retains the original combined interface for existing applications.

The queue filters separate active transfers, items needing attention and finished records. Paused transfers and waiting requests stay visible. A request awaiting acknowledgement retains its original ID. Filtering changes only which records are shown. While the initial read is pending or a refresh has failed, the view withholds counts and empty-state messages. A failed read discards obsolete actions until a successful refresh.

## Protocol and delivery

Paired peers automatically hold download access to regular local libraries (excluding internal offline caches) until the device is revoked; `SetDownloadGrant` and the `downloads` permission route remain backward-compatible and keep paired grants active. Changing sync modes leaves queued jobs intact.

Requests use pinned mutual TLS under `/peer/v1/downloads/`. `GET targets` returns names, IDs and the guard flag. `POST tasks` creates a task. `GET tasks` lists the caller's records. `POST tasks/{id}/{action}` supports pause, resume, cancel and retry. `DELETE tasks/{id}` clears a finished record while retaining its deduplication key and all imported files. A paused library rejects writes with HTTP 423. Requests with the same caller and request ID must carry the same payload.

`download_outbox` retains an encrypted request until the target acknowledges it. Before sending, the origin refreshes the target permission. A queued request can move to this device atomically. After transmission starts, an ambiguous result requires reconciliation using the original ID. Removing a pairing invalidates its cached targets and pending requests.

## Execution

The bearer-protected local API uses `/api/v1/downloads/` with `targets`, `tasks` and `outbox`. Use the optional `peer` query parameter to dispatch or control a remote task. Submit a `clientRequestId`, `libraryId` and either `uri` or a base64 `torrent` of at most 4 MiB before encoding. Use `POST outbox/{id}/local?library=…` to transfer ownership of an unsent request, or `retry` and `cancel` to manage it. `PUT /api/v1/peers/{nodeID}/downloads/{libraryID}` remains available for backward compatibility and returns active download access for paired peers. The peer protocol has no permission-management or outbox endpoints.

Managed RPC uses a fresh secret and an ephemeral IPv4 loopback port. Direct HTTP transfers check the actual destination on every connection and redirect. A partial file needs a strong validator to resume. Local staging is separate from scanned content. The host rechecks access and mount health before publication. Existing files are never overwritten. A seeding task retains its staging link until transfer activity ends.

The desktop search order is a custom path, the device's private `bin` folder, the application bundle and the system search path. The installer checks the package digest and target architecture. An external RPC address selects the server's storage for requests placed locally. Its secret lives in the host credential store. Incoming peer requests always use the receiving device's managed engine or the direct HTTP fallback. The external operator controls the remote server's routing, redirects and storage.

Managed BitTorrent obtains metadata first, checks the info hash and file names, drops web seeds and routes announces through a local bridge. Direct DHT, peer exchange and local peer discovery are disabled. Private torrents use their supplied trackers. A public swarm needs a responding tracker with supported peers. Tracker updates are opt-in. Queue concurrency is 1–8, peer limits are 10–200 and a speed of zero is unlimited. Seeding defaults to off. The other choices end at 15, 60 or 180 minutes or a ratio of 0.5, 1 or 2, whichever comes first.

An interrupted transfer resumes only in a directory the scheduler created. Its `.owner` record binds the device, library, root and task. A pre-existing directory without this proof is left untouched during both import and cleanup. `TestLivePairedDownloads` interrupts a real writer before placing verified pieces in its owned directory. `TestUnownedStage` covers refusal and cancellation.

## Android build

On a direct-only device, moving a pending magnet or torrent to local storage rolls back the entire transaction. The original request remains available for delivery. Direct links can be moved immediately. If a managed HTTP source changes its strong ETag, the active range fails and the next attempt discards the stale private partial and control file before downloading the updated entity.

Run `bash tools/build_android_aria2.sh` with `ANDROID_NDK_HOME` set. The default destination is `build/full/jniLibs/arm64-v8a`. The script verifies source hashes for zlib 1.3.1, OpenSSL 3.5.10 and aria2 1.37.0, builds a PIE against Bionic, and checks dependencies and 16 KB load alignment. Keep the executable out of store packages. Distributors must supply corresponding source and notices for these separate programs.

Set `MEDIA_ARIA_JNI` to the absolute `jniLibs` directory for an external build and enable native library extraction. Pass `GOFLAGS=-tags=store` to both Go and Gradle for the store channel. Check the APK and AAB entries. Direct HTTP and peer delivery are available without the binary. A Wi-Fi requirement is enabled initially. The app shows generic foreground copy only while local work is active. A service timeout pauses work until a user resumes it. The device library survives clearing the offline cache. An explicit archive operation copies to a user-granted Android tree and verifies the copy while retaining the original.
