# Platform notes

## Managed FFmpeg installation, discovery, and diagnostics

On Windows ARM64, `ffmpegbin` unit tests verified discovery priority (custom path, managed `<dataDir>/bin`, PATH, and registry/package-manager directories), `.zip` and `.tar.xz` extraction, SHA-256 mismatch rejection, zip-slip rejection, binary header validation, and private-only removal, while `TestLiveManagedFFmpegInstall` verified the live pinned `BtbN/FFmpeg-Builds` `winarm64` FFmpeg 9.1 archive download, SHA-256 digest, PE ARM64 validation, `ffmpeg -version` execution, sibling `ffprobe`, and clean removal. `core` tests verified `SetFFmpegPath` persistence and path-redacted `ExportDiagnosticsBundle` output including FFmpeg/encoder probe details and recent tasks.

## Windows AV1 encoder probing and default peer grants

On Windows ARM64, deterministic unit tests with a simulated FFmpeg binary verified `ProbeEncoders` using a `256x256` synthetic frame, concurrent probing, hardware-native `nv12` 8-bit fallback, and explicit rate-control arguments for `av1_nvenc` (`-rc vbr -cq`) and `av1_amf` (`-rc cqp -qp_i -qp_p`), alongside `HideWindow` subprocess spawning. Live NVIDIA NVENC and AMD AMF GPU hardware encoding remains unverified on this Windows ARM64 machine and requires physical Windows GPU testing. Paired-device default streaming, downloads, personal-data sync, desktop AV1 assistance, sync-request retry/cancel/failover, and automatic 7-snapshot retention passed across Go unit and two-node loopback suites on Windows ARM64.

## Library browsing and Android levels

Two paired Windows ARM64 nodes exercised name and year ordering, unknown years, repeatable random pages, combined AV1, library, search and studio filters, a denied library and a 26-work local page boundary. An Android 16 ARM64 emulator browsed two libraries on a Windows node, selected a studio and played a 150-second AVC/AAC test pattern. The window reached 82% brightness and returned to its previous system value on exit. At 56% player volume Android reported −5 dB on both channels. Full and store debug APKs and AABs passed native checks, with the previously verified engine reused for full. Physical hardware was not tested.

## Separate download views

On Windows ARM64, `TestSeparateDownloads` first found the inline settings switch on the queue. With separate mounts, the unfinished link survived a settings visit and created one task. Filtering the paused task left the stored state unchanged. `TestMobilePreferences` saved a Wi-Fi preference and reopened the file on a simulated direct-only device. The old combined panel still passed the background, resume, cancel and clear checks.

## Module integration · 2026-12-19

Windows and Linux ARM64 exercised private installation, RPC authentication, an independent external engine and retry after a managed process died. Two paired nodes verified library grants, online transfer, offline replay and a protected range read. On Linux, two aria2 processes in an isolated namespace transferred a 4,372,373-byte fixture by magnet. The library file shared its inode with staging while seeding. A 4,096-byte remote read returned HTTP 206 and matched the source. Both nodes ran on one host.

The API 36 ARM64 emulator ran a full build with a foreground service and native process, then a store update with a direct transfer. Both APKs passed signature and 16 KB ZIP checks. APK and bundle ELF headers were checked separately. The two channels preserved the original and produced matching copies through a persisted document tree grant. Radio changes and service deadlines were simulated at the scheduler boundary.

Windows ARM64 passed the host build, synthetic legacy database upgrade and rollback, and four-language desktop, phone, foldable and tablet renders. WSL Debian ARM64 passed two real headless processes with pinned mutual TLS, restart, Range and backups. FFmpeg 7.1.6 passed live transcoding and two CPU AV1 jobs with `libsvtav1` and SSIM 0.9945 / 0.99. Binding checks and a simulated player covered Go calls. Physical Android lifecycle, Keystore, hardware encoding, VMAF and macOS remain unverified in this pass.

CI targets Linux, Windows and macOS. Cross-compilation only checks build compatibility. Record device and OS evidence separately.
