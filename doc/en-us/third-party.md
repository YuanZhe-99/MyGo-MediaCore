# Dependencies

MyGo-MediaCore (`github.com/YuanZhe-99/MyGo-MediaCore`) is licensed under **AGPL-3.0-only**. Redistributors must preserve copyright and license notices and make complete corresponding source available whenever required by AGPL-3.0-only. Full license texts and upstream links are recorded in [THIRD_PARTY_NOTICES.md](../../THIRD_PARTY_NOTICES.md) and `go.mod`.

## Module license and Go dependencies

| Dependency | License | Role in MyGo-MediaCore |
|---|---|---|
| `github.com/YuanZhe-99/MyGo-MediaCore` | AGPL-3.0-only | Core storage, scanning, streaming, mTLS peer mesh, sync, backup, AV1 optimizer, downloads, UI panels, and mobile bridges |
| `github.com/egoist/mygo` `v1.0.0-beta.20` | MIT | Native cross-platform UI runtime, OS secret store abstraction, and build/native binding toolchain |
| `github.com/YuanZhe-99/MyGo-UI` | MIT | Window-local reactive helpers and scroll-position registry (`mediagui`) |
| `github.com/YuanZhe-99/MyGo-Network` | MIT | Unified `4x4` `NodeID`, `mygo-netbridge/v1` App Network Assistant client, duplicate-mesh arbitration, on-demand EasyTier core cache, endpoint sanitization, overlay SOCKS5 dialing, and Android bridge helpers |
| `github.com/YuanZhe-99/MyGo-Helper` | MIT | Atomic filesystem and authenticated local IPC utilities used by `MyGo-Network` and by this module's assistant-bridge tests (`localipc`) |
| `modernc.org/sqlite` | BSD-3-Clause | Pure-Go SQLite engine backing `catalog.db`, `media.db`, and `userdata.db` |
| `github.com/fsnotify/fsnotify` v1.10.1 | BSD-3-Clause | Direct dependency of `watcher` for filesystem notifications |
| `github.com/ulikunitz/xz` | BSD-3-Clause | Pure-Go `.tar.xz` decompression for optional Linux managed FFmpeg archives |
| `golang.org/x/sys`, `golang.org/x/text`, Go standard library | BSD-3-Clause | OS syscalls (atomic renames, file locks) and Unicode normalization |
| `golang.org/x/net`, `golang.org/x/image` | BSD-3-Clause | HTML parsing and public suffixes for `online/web`, and WebP image decoding |

Preserve all MIT and BSD-3-Clause copyright notices and disclaimers when redistributing source or binaries.

## Android native libraries

The Android Kotlin bridges (`androidhost` and `download/transferhost`) link the following libraries under **Apache-2.0**:

| Component | Version | License | Purpose |
|---|---|---|---|
| AndroidX Media3 (`media3-exoplayer`, `media3-exoplayer-hls`, `media3-ui`) | 1.11.2 | Apache-2.0 | Embedded `ExoPlayerView` video playback, HLS streams, and track control |
| AndroidX Window (`androidx.window:window`) | 1.5.1 | Apache-2.0 | Foldable `FoldingFeature` hinge posture observation |
| AndroidX WebKit (`androidx.webkit:webkit`) | 1.18.0 | Apache-2.0 | Single-use isolated WebView profiles (`androidhost.SiteView`) for document reading and embedded website playback |
| ZXing Android Embedded / ZXing Core | 4.3.0 / 3.6.0 | Apache-2.0 | Camera QR code scanning for mTLS device pairing |

Include the Apache-2.0 license and applicable upstream notices in Android binary distributions. Desktop builds do not compile or link these Android libraries; desktop website views use the operating system's own engine (WebView2, WKWebView, or WebKitGTK 6.0).

## Optional external runtime programs

External media and download engines execute strictly as **separate child processes** over pipes or loopback RPC, never linked into the Go binary:

- **FFmpeg & FFprobe (`ffmpegbin`)**: Probed at runtime from custom paths, `<dataDir>/bin`, bundles, `PATH`, or OS package managers. Only when a desktop user explicitly triggers managed installation (`ffmpegbin.Install` / `Node.InstallManagedFFmpeg`) does the node download pinned, SHA-256-verified **GPL-3.0** FFmpeg `9.1` archives directly from [FFmpeg-Builds](https://github.com/FFmpeg-Builds/FFmpeg-Builds) (Windows and Linux) or [Martin Riedl FFmpeg Builds](https://ffmpeg.martin-riedl.de/) (macOS) into the user's private `<dataDir>/bin`. No FFmpeg binary is committed to this repository or bundled in desktop releases.
- **aria2 ([download engine](downloads.md))**: Runs as an independent child process (`aria2c`).
  - **Desktop**: No binary or tracker list is bundled in this repository. On explicit user request, `download.Install` downloads the standalone [Motrix aria2 build](https://github.com/motrixapp/aria2/releases/tag/v1.37.0-motrix.30) (`1.37.0-motrix.30`) into `<dataDir>/bin`, and `download.RefreshTrackers` reads `ngosang/trackerslist` over HTTPS.
  - **Android unified build**: `tools/build_android_aria2.sh` builds `aria2 1.37.0` (**GPL-2.0-or-later** with OpenSSL linking exceptions in individual source files) linked against `OpenSSL 3.5.10` (**Apache-2.0**) and `zlib 1.3.1` (**zlib**) into `libaria2c.so`. Redistributors shipping Android packages must include all notices, exception texts, build scripts, and complete corresponding source for those separate programs. See [THIRD_PARTY_NOTICES.md](../../THIRD_PARTY_NOTICES.md) for full details.
- **EasyTier (`MyGo-Network/etcores` & `tools/build_android_easytier.sh`)**: Official [EasyTier v2.7.2](https://github.com/EasyTier/EasyTier/releases/tag/v2.7.2) (**LGPL-3.0-or-later**). On desktop, `easytier-core` and `easytier-cli` run strictly as separate child processes downloaded on demand with SHA-256 verification into the shared per-user MyGo core cache only when an enabled standalone profile is not covered by `EasyTier MyGo`. On Android, `tools/build_android_easytier.sh` builds the 16 KB-aligned `libeasytier_ffi.so` shared library loaded via `dlopen`; no binary is committed to this repository, and Android redistributors must preserve EasyTier's LGPL-3.0-or-later notices and provide complete corresponding source and build scripts.
