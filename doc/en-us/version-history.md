# Version history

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
