# MyGo-MediaCore Documentation

MyGo-MediaCore (`github.com/YuanZhe-99/MyGo-MediaCore`) provides domain-neutral local media library storage, non-destructive scanning and organization, loopback and mutual-TLS 1.3 peer streaming, bilateral synchronization, multi-node backups, permanent AV1 optimization, managed FFmpeg and download transfer services, reusable reactive UI components, and Android native bindings for **Windows, macOS, Linux, and Android**.

`doc/en-us/` is the primary English reference and `doc/zh-cn/` is its complete Simplified Chinese structural mirror.

## Guides and Reference

| Document | Audience | Covers |
|---|---|---|
| [user-guide.md](user-guide.md) | Integrators & Operators | Host bootstrap, library management, scanning & template organization, loopback API & streaming, managed FFmpeg & AV1 optimization, mTLS pairing & bilateral sync, downloads, UI panels, Android bindings, diagnostics |
| [architecture.md](architecture.md) | Developers | Host policy freeze (`domain`), triple-SQLite schema & snapshot upgrade boundary, scanning & root guards, tiered mTLS peer mesh, bilateral sync lifecycle, streaming & AV1 pipeline, mobile & UI bridges |
| [downloads.md](downloads.md) | Integrators & Developers | Window-local `DownloadPanel` & `DownloadDraft` mounts, mTLS peer delegation protocol & encrypted outbox, managed/external aria2 & direct HTTP execution, `.owner` staging isolation, unified Android native packaging |
| [online-adapters.md](online-adapters.md) | Host developers | Browsing, category directories, pagination, search, playback resolution and magnet candidates with offline examples |
| [watchparty.md](watchparty.md) | Host developers | Invite independent viewers, bind local players and coordinate playback without sharing a library |
| [platform-notes.md](platform-notes.md) | Integrators & Developers | Per-platform OS mechanisms for Windows, macOS, Linux, and Android (zero-overwrite renames, locks, secret stores, autostart, subprocesses, native bridges), verification scope, and real platform limitations |
| [development.md](development.md) | Developers | Toolchain prerequisites, standalone `GOWORK=off` verification gate, 50,000-row SQLite race deadline, `guard` domain-isolation checks, external `go.work` joint development workflow |
| [third-party.md](third-party.md) | Integrators & Redistributors | AGPL-3.0-only module license, MIT / BSD-3-Clause / Apache-2.0 library dependencies, and separate optional FFmpeg & aria2 runtime boundaries |
| [translation-guide.md](translation-guide.md) | Contributors | `tools/checkdocs` structural mirror rules between `doc/en-us/` and `doc/zh-cn/`, host catalog checks, and English–Chinese terminology glossary |
| [version-history.md](version-history.md) | Integrators & Developers | Release notes and checked Go, MyGo, and MyGo-UI versions across module releases |
| [functions/INDEX.md](functions/INDEX.md) | Developers | Package-by-package directory of responsibilities and primary exported entry declarations |

## Pinned Upstream and Runtime Versions

| Component | Version | Source of Truth |
|---|---|---|
| Module Release | v0.6.0 | Git tags / [version-history.md](version-history.md) |
| Go | 1.27.5 | `go.mod` |
| MyGo (`github.com/egoist/mygo`) | v1.0.0-beta.18 | `go.mod` |
| MyGo-Helper (`github.com/YuanZhe-99/MyGo-Helper`) | v0.1.2 | `go.mod` |
| MyGo-UI (`github.com/YuanZhe-99/MyGo-UI`) | v0.3.1 | `go.mod` |
| MyGo-Network (`github.com/YuanZhe-99/MyGo-Network`) | v0.4.0 | `go.mod` |
| SQLite Driver (`modernc.org/sqlite`) | v1.64.0 | `go.mod` |
| fsnotify (`github.com/fsnotify/fsnotify`) | v1.10.1 | `go.mod` |
| EasyTier (`no_tun` core / Android `libeasytier_ffi.so`) | v2.7.2 | `MyGo-Network/etcores` (`PinnedTag`) / `tools/build_android_easytier.sh` |
| FFmpeg (optional managed desktop install) | 9.1 | `ffmpegbin/ffmpegbin.go` (`DesktopVersion`) |
| aria2 (desktop install / bundled Android PIE) | 1.37.0-motrix.30 / 1.37.0 | `download/install.go` / `tools/build_android_aria2.sh` |
