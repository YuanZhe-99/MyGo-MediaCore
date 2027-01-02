# 第三方依赖

MyGo-MediaCore（`github.com/YuanZhe-99/MyGo-MediaCore`）采用 **AGPL-3.0-only** 许可证授权。再分发方须保留版权与许可声明，并在许可证要求时提供完整的对应源代码。完整的许可正文与上游地址记录于 [THIRD_PARTY_NOTICES.md](../../THIRD_PARTY_NOTICES.md) 与 `go.mod`。

## 模块许可与 Go 依赖项

| 依赖模块 | 许可证 | 在 MyGo-MediaCore 中的职责 |
|---|---|---|
| `github.com/YuanZhe-99/MyGo-MediaCore` | AGPL-3.0-only | 三库存储、扫描整理、串流播放、mTLS 对等网络、双向同步、多节点备份、AV1 优化、下载服务、可复用 UI 面板与移动端桥接 |
| `github.com/egoist/mygo` `v1.0.0-beta.20` | MIT | 原生跨平台 UI 运行时、系统凭据存储抽象及构建与原生绑定工具链 |
| `github.com/YuanZhe-99/MyGo-UI` | MIT | 窗口级响应式辅助工具与滚动位置注册表（`mediagui`） |
| `github.com/YuanZhe-99/MyGo-Network` | MIT | 统一 `4x4` `NodeID`、`mygo-netbridge/v1` App 组网助手客户端、去重仲裁、按需 EasyTier 核心缓存、端点净化、覆盖网 SOCKS5 拨号与 Android 桥接辅助 |
| `github.com/YuanZhe-99/MyGo-Helper` | MIT | 原子文件系统与认证本机 IPC 工具，由 `MyGo-Network` 使用，本模块的组网助手桥接测试也会直接调用（`localipc`） |
| `modernc.org/sqlite` | BSD-3-Clause | 支撑 `catalog.db`、`media.db` 与 `userdata.db` 的纯 Go SQLite 驱动 |
| `github.com/fsnotify/fsnotify` v1.10.1 | BSD-3-Clause | `watcher` 直接依赖，用于接收文件系统事件 |
| `github.com/ulikunitz/xz` | BSD-3-Clause | 用于 Linux 桌面端按需解压托管 FFmpeg `.tar.xz` 归档的纯 Go 解压库 |
| `golang.org/x/sys`、`golang.org/x/text`、Go 标准库 | BSD-3-Clause | 底层系统调用（原子防覆盖重命名、内核文件锁）与 Unicode 规范化处理 |
| `golang.org/x/net`、`golang.org/x/image` | BSD-3-Clause | 为 `online/web` 提供 HTML 解析与公共后缀判断，并用于 WebP 图片解码 |

分发源码或二进制产物时，请完整保留上述 MIT 与 BSD-3-Clause 版权声明及免责声明。

## Android 原生依赖库

Android Kotlin 桥接模块（`androidhost` 与 `download/transferhost`）链接以下采用 **Apache-2.0** 许可的组件：

| 组件名称 | 版本 | 许可证 | 用途说明 |
|---|---|---|---|
| AndroidX Media3 (`media3-exoplayer`, `media3-exoplayer-hls`, `media3-ui`) | 1.11.2 | Apache-2.0 | 内嵌 `ExoPlayerView` 原生视频渲染、HLS 流播放与音轨/字幕控制 |
| AndroidX Window (`androidx.window:window`) | 1.5.1 | Apache-2.0 | 折叠屏 `FoldingFeature` 铰链姿态实时监听 |
| AndroidX WebKit (`androidx.webkit:webkit`) | 1.18.0 | Apache-2.0 | 为 `androidhost.SiteView` 提供一次性隔离 WebView 配置，用于读取文档与内嵌网站播放 |
| ZXing Android Embedded / ZXing Core | 4.3.0 / 3.6.0 | Apache-2.0 | 用于双向 TLS 设备配对的相机二维码扫描 |

分发 Android 二进制产物时须随附 Apache-2.0 许可证文本及适用的上游声明。桌面端构建不会编译或链接这些 Android 库；桌面网站视图使用操作系统自带的内核（WebView2、WKWebView 或 WebKitGTK 6.0）。

## 可选独立外部运行时程序

外部媒体处理与下载引擎严格作为**独立子进程**通过标准管道或本机回环 RPC 调用，绝不静态或动态链接进 Go 主程序二进制：

- **FFmpeg 与 FFprobe（`ffmpegbin`）**：运行时按优先级探测自定义路径、`<dataDir>/bin`、随包目录、`PATH` 或系统包管理器目录。仅当桌面端用户显式触发托管安装（`ffmpegbin.Install` / `Node.InstallManagedFFmpeg`）时，节点才会从上游（Windows 与 Linux 来自 [FFmpeg-Builds](https://github.com/FFmpeg-Builds/FFmpeg-Builds)，macOS 来自 [Martin Riedl FFmpeg Builds](https://ffmpeg.martin-riedl.de/)）直接下载经 SHA-256 校验的 **GPL-3.0** FFmpeg `9.1` 归档至用户私有 `<dataDir>/bin`。本仓库不提交任何 FFmpeg 二进制，桌面发行包也不内置 FFmpeg。
- **aria2（[下载引擎](downloads.md)）**：作为独立子进程（`aria2c`）运行。
  - **桌面端**：本仓库不内置引擎二进制或 Tracker 归档。仅在用户显式请求时，由 `download.Install` 下载独立的 [Motrix aria2 构建版本](https://github.com/motrixapp/aria2/releases/tag/v1.37.0-motrix.30)（`1.37.0-motrix.30`）至私有 `<dataDir>/bin`，或由 `download.RefreshTrackers` 通过 HTTPS 读取 `ngosang/trackerslist`。
  - **Android 统一构建**：`tools/build_android_aria2.sh` 编译 `aria2 1.37.0`（**GPL-2.0-or-later**，各源文件含 OpenSSL 链接例外条款），并链接 `OpenSSL 3.5.10`（**Apache-2.0**）与 `zlib 1.3.1`（**zlib**）生成 `libaria2c.so`；分发 Android 安装包时须完整保留各上游声明、例外文本、构建脚本并提供对应的完整源代码。详见 [THIRD_PARTY_NOTICES.md](../../THIRD_PARTY_NOTICES.md)。
- **EasyTier（`MyGo-Network/etcores` 与 `tools/build_android_easytier.sh`）**：采用官方 [EasyTier v2.7.2](https://github.com/EasyTier/EasyTier/releases/tag/v2.7.2)（**LGPL-3.0-or-later**）。桌面端以独立子进程方式运行 `easytier-core` 与 `easytier-cli`，仅在启用未被 `EasyTier MyGo` 托管的独立配置时按需下载并校验 SHA-256 至共享用户缓存目录；Android 端由 `tools/build_android_easytier.sh` 编译 16 KB 对齐的 `libeasytier_ffi.so` 共享库供 `dlopen` 进程内加载。本仓库不提交预编译二进制；分发含 `libeasytier_ffi.so` 的 Android 安装包时须保留 EasyTier 版权与 LGPL-3.0-or-later 许可声明并提供完整对应源码与构建脚本。
