# 第三方依赖

可选[下载引擎](downloads.md)作为独立进程运行。Android full 使用 aria2 1.37.0（GPL-2.0-or-later，OpenSSL 例外见各源文件）、OpenSSL 3.5.10（Apache-2.0）和 zlib 1.3.1（zlib）。分发二进制时保留上游声明并随附对应源码及构建说明。桌面私有安装器获取独立的 Motrix 构建 `1.37.0-motrix.28`。手动更新 Tracker 时读取 `ngosang/trackerslist`。见[上游链接](../../THIRD_PARTY_NOTICES.md)。

MyGo（MIT）、modernc.org/sqlite（BSD-3-Clause）。署名和版本见[声明](../../THIRD_PARTY_NOTICES.md)和 `go.mod`。

共享媒体实现沿用 AGPL-3.0-only。保留声明并依许可证要求提供对应源代码。MyGo-UI 使用 MIT。Go 库 `x/sys`、`x/text`、`ulikunitz/xz` 及 SQLite 驱动使用 BSD-3-Clause，须保留条款及免责声明。Android 库依赖 Apache-2.0 的 AndroidX Media3 1.5.1、Window 1.4.0、ZXing Android Embedded 4.3.0 与 ZXing Core 3.5.3。分发 Android 产物时附许可证及适用声明。运行时探测外部 FFmpeg 与 ffprobe；桌面端仅在用户明确触发安装时，由 `ffmpegbin.Install` 从上游（Windows/Linux 为 `BtbN/FFmpeg-Builds`，macOS 为 Martin Riedl）直接下载经 SHA-256 校验的 GPL-3.0 FFmpeg 9.1 归档至私有 `<dataDir>/bin`，发行安装包本身不内置 FFmpeg。
