# Package index

| Package | Purpose |
|---|---|
| `tools/checkdocs` | Compare language trees and Markdown structure |
| `guard` | Check repository paths, source and documentation for domain leakage · `TestNoDomainLeak` |
| `domain` | Install one immutable process policy for naming, identifiers and parsing · `Install` |
| `identity` | Generate identifiers and compare timelines using host rules · `MediaIDForCode` |
| `config` | Load node identity and device settings · `LoadOrCreate` |
| `storage` | Upgrade the three databases, protect edits, replay user operations, track tiered peer endpoints, and order library pages · `Open`, `LibraryKeys`, `LibraryFacets`, `QueryGlobalCatalog`, `SetPeerManualAddresses`, `SyncPeerRemoteEndpoints` |
| `safefs` | Check mounts, enforce path boundaries and avoid overwrites · `CheckRootHealth` |
| `nfo` | Read and atomically publish XML sidecars · `ReadFile` |
| `probe` | Inspect containers, codecs and content digests · `Analyze` |
| `scanner` | Scan incrementally, preserve associations and guard missing roots · `ScanLibraryWithOptions` |
| `watcher` | Wait for consecutive stable observations · `Watcher.Poll` |
| `organize` | Apply a previewed plan and journal reversible moves · `ApplyPlanWithProgress` |
| `peer` | Pair devices, filter invalid TUN/VM interfaces, discover mDNS/Tailscale/EasyTier domains, bypass Fake-IP hijacking, sync advertised endpoints, and authenticate mutual TLS requests · `Server.HandleAuthenticated`, `Server.AdvertisedEndpoints`, `AnnounceEndpoints`, `BrowseMetadata`, `DownloadSyncFileRangeWithHint` |
| `peersync` | Persist explicit library-link requests with retry/cancel/auto-retry, let recipients choose a local library, match files, resolve conflicts, track live receive/send progress, and synchronize mutually enabled libraries · `RequestLibrarySync`, `RetrySyncRequest`, `CancelSyncRequest`, `AcceptSyncRequest`, `MatchManifests`, `TransferProgress`, `Engine.ActiveTransfers` |
| `backup` | Export scoped backups, restore copies and relay private operations · `ExportMetadataBundle` |
| `resolver` | Rank authorized playback sources by device capabilities · `ResolveCandidatesWithCaps` |
| `streaming` | Issue scoped tickets for Range requests and live transcoding · `NewManager` |
| `ffmpegbin` | Resolve, validate, and install private managed desktop FFmpeg/FFprobe binaries · `FindFFmpeg`, `Install`, `Remove` |
| `optimizer` | Probe encoders, verify output and recover originals · `ProbeEncoders`, `ProbeEncodersInDir` |
| `fetchcore` | Register adapters and manage limits, challenges and field merges · `InstallCatalog` |
| `platform` | Handle OS credential storage, startup and instance locks · `NewSecretStore` |
| `privacy` | Enforce app locking and protect notification details · `LockState.VerifyPIN` |
| `updater` | Verify releases, prepare recovery snapshots and prune older backups · `PrepareSafeUpgrade`, `PruneBackupsKeeping` |
| `androidhost` | Connect Android playback, window brightness, key storage, posture and camera APIs · `NewExoPlayerView`, `ExoPlayerView.SetVolume`, `Host.SystemBrightness`, `Host.SetWindowBrightness` |
| `download` | Install and run the private engine, reconcile requests, verify staging ownership and publish files · `Install`, `Queue.Dispatch`, `Queue.Run`, `Queue.openStage`, `Center.Snapshot` |
| `download/transferhost` | Observe Wi-Fi, own the foreground service and copy to a granted folder · `Host.Watch`, `Host.Foreground`, `Host.Archive` |
| `core` | Coordinate a node, its jobs, granted peer services, tiered endpoint sync, live sync progress, FFmpeg runtime, diagnostics, library browsing and local playback · `Open`, `Node.QueryLibrary`, `Node.LibraryFacets`, `Node.SetPeerManualAddresses`, `Node.RefreshLocalEndpoints`, `Node.RetrySyncLibraryRequest`, `Node.CancelSyncLibraryRequest`, `Node.SyncProgress`, `Node.SubscribeSyncProgress`, `Node.CancelPeerLibrarySync`, `Node.SetFFmpegPath`, `Node.InstallManagedFFmpeg`, `Node.RemoveManagedFFmpeg`, `Node.ExportDiagnosticsBundle` |
| `server` | Protect the local HTTP API and host route extensions · `NewWithToken` |
| `mediagui` | Render transfers, preferences, task progress and logs, derive permission and warning views · `DownloadPanel.Transfers`, `DownloadDraft`, `DownloadPanel.Preferences`, `DownloadPanel.View`, `GroupTasks` |
