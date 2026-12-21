# Architecture

Reusable local media, transport and download services. The host owns naming, matching, localization, storage conventions and platform permissions. Preserve persisted identifiers. Use authenticated peers and independent library grants. Exclude provider-specific code and data.

## Host configuration

Install `domain.DomainSpec` with `domain.Install` before calling `core.Open` or reading `domain.Current`. The first read freezes the process policy. Use one policy per process. Its hash prefixes, root marker, file names, protocol fields and bundle header must match existing installations. Only recognized, normalized catalog codes derive deterministic work IDs. Keep the random identifiers of local works, editions and files. With no installation the default parser leaves files unmatched.

Use `fetchcore.InstallCatalog` during the same initialization phase. The module enables only local sidecars by default. Each engine owns a client, request limiter, credential map and pending challenges. The host registers authorized adapters and provides its own keychain identifiers. `server.NewWithToken` mounts host routes under the same loopback bearer check. Network operations use `peer.Server.HandleAuthenticated` plus per-operation library grants.

## Upgrade boundary

`storage.Open` inspects the three schema histories before upgrading. A pending migration requires a verified `VACUUM INTO` snapshot of the existing databases. A failed snapshot blocks schema changes. Failed upgrades retain a restorable copy. `catalog.db` stays a lightweight availability index and `userdata.db` stores private state keyed by existing IDs. `media.db` adds `works.domain_meta_json` and `unit_kind` / `unit_index` on editions and files. Defaults preserve existing feature films and `WorkFilter.HasFilesOnly` remains opt-in.

The v17 migration adds an empty JSON object and `feature` / `0` defaults. Opaque work metadata is excluded from API JSON. A scoped export retains these columns. A restore accepts older schemas and respects active field locks and reviewed nonempty metadata. A missing library or failed export leaves the last completed set intact. Successful exports without user data retire the previous private database and its sidecars.

Media migration 18 adds a separate, initially disabled `can_download` grant and device-local [download tables](downloads.md). `core.Open` mounts the authenticated routes before starting the listener. Call `node.Downloads.Start` after connecting the credential store and Android runtime. `Node.Close` cancels the scheduler and joins workers before closing SQLite. Scoped media exports omit transfer state and the device key.

Hold the application data lock during upgrades. `db/.schema-upgrading` marks an interrupted upgrade. The next open restores the verified set from `upgrade-backup-pre-migrate` before retrying. Call `storage.RestoreSnapshot` only with closed database handles. Publication failures reverse completed renames. If reversal fails, keep the reported preservation directory for recovery.

## Scanning, sync and playback

`Node.QueryLibrary` applies device, library, availability, codec, text and entity filters before pagination. It orders the deduplicated results by update time, name, release year or a stable shuffle seed. Missing years come last. Only the visible page needs full summaries. On demand, `POST /peer/v1/metadata/browse` returns IDs with the requested sort field in bounded batches or a searchable page of facet choices. The server intersects the request with current browse grants, including for empty searches. The client keeps these keys out of the index. Offline entries fall back to codes and unknown years when metadata is unavailable.

`watcher.Poll` requires consecutive matching changed signatures. A return to the baseline resets that run. A file recorded or forgotten during a walk takes precedence over the older observation. An unreadable or missing root cannot justify a deletion. Keep guarded libraries paused until an explicit resume. Organize and sync reuse verified files locally, journal moves and preserve originals on failed cross-volume commits. A new computer-to-computer link starts with a durable `sync_requests` record. The requester names its source library, and the recipient explicitly chooses a local target library before both nodes receive `sync` permissions. Pull transfers resume across interruptions from staged `.part` and `.meta` files (preserving the partial copy when the sender backfills SHA-256 on the first chunk and persisting `InitialDedupDone` before initial-sync file pulls), emit throttled live inbound and outbound `TransferProgress` snapshots with Task Center lifecycle tracking, and expose `GET /api/v1/sync/progress` and `POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/cancel`.

`Store.ApplyPeerUserdataOps` orders the resume point by rewatch epoch, revision and device. An independent event ID lets late history arrive without rewinding playback. Replaying an unchanged operation adds no new log entry. `peer.ServeLiveStream` owns the FFmpeg child for both local and peer requests. It cancels the process, closes the pipe and waits on disconnect. Permanent encodes have separate quality, integrity and recovery checks.

`mediagui` groups task snapshots, draws progress and redacted logs, and derives sync warnings and permissions. Hosts provide localized text, colors, actions and window-owned scroll state. `androidhost` exposes playback, posture, QR and secure storage bindings. Keep application permissions, key aliases and filenames in the host.

`Host.SystemBrightness` reads the device brightness as a percentage. `Host.SetWindowBrightness` limits the current activity to 1–100 percent and accepts a negative value to follow the system again. `ExoPlayerView.SetVolume` changes only this player's gain from 0 to 100 percent. Both writes run on the Android main thread. Hosts decide when to apply, remember and reset playback levels. Neither control writes system settings or requires extra permissions.
