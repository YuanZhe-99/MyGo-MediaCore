# Dependencies

The optional [download engine](downloads.md) runs as a separate process. Android full uses aria2 1.37.0 (GPL-2.0-or-later, OpenSSL exceptions in individual source files), OpenSSL 3.5.10 (Apache-2.0) and zlib 1.3.1 (zlib). Preserve upstream notices and ship corresponding source and build instructions alongside a binary release. The private desktop installer obtains the independent Motrix build `1.37.0-motrix.28`. Manual tracker updates read `ngosang/trackerslist`. See [upstream links](../../THIRD_PARTY_NOTICES.md).

MyGo (MIT), modernc.org/sqlite (BSD-3-Clause). See [notices](../../THIRD_PARTY_NOTICES.md) and `go.mod` for attribution and versions.

The shared media implementation remains AGPL-3.0-only. Preserve the notices and provide corresponding source when the license requires it. MyGo-UI uses MIT. The Go libraries `x/sys`, `x/text` and the SQLite driver use BSD-3-Clause. Preserve their terms and disclaimers. The Android library links AndroidX Media3 1.5.1, Window 1.4.0, ZXing Android Embedded 4.3.0 and ZXing Core 3.5.3 under Apache-2.0. Include the license and applicable notices when distributing Android artifacts. The runtime probes external FFmpeg and ffprobe executables.
