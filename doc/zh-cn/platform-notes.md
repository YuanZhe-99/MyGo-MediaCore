# 平台说明

MyGo-MediaCore 将 **Windows、macOS、Linux 与 Android** 均作为一等目标平台支持。本文汇总各操作系统的底层集成机制、运行时二进制发现路径、自动化验证覆盖范围以及真实的平台能力边界。

## 跨平台能力矩阵

| 能力项 | Windows (`amd64`、`arm64`) | macOS (`arm64`、`amd64`) | Linux (`amd64`、`arm64`) | Android (`arm64`、API 29+) |
|---|---|---|---|---|
| **零覆盖原子重命名（`safefs`）** | `MoveFileExW`（`flags == 0`，不传 `MOVEFILE_REPLACE_EXISTING`） | `renameatx_np` / `renamex_np`（`RENAME_EXCL`） | `renameat2`（`RENAME_NOREPLACE`，在旧文件系统上自动回退硬链接/状态校验） | 应用私有目录内使用 Linux 内核 `renameat2`（`RENAME_NOREPLACE`）；外部目录树通过 SAF 流式写入与 SHA-256 校验导出 |
| **数据目录排他锁（`platform.LockDataDir`）** | 内核级 `LockFileEx`（`LOCKFILE_EXCLUSIVE_LOCK \| LOCKFILE_FAIL_IMMEDIATELY`） | `flock(LOCK_EX \| LOCK_NB)` | `flock(LOCK_EX \| LOCK_NB)` | 单进程应用沙盒（无需跨守护进程目录锁） |
| **原生系统凭据存储（`platform.SecretStore`）** | Windows 凭据管理器（Credential Manager） | macOS 钥匙串（Keychain） | D-Bus Secret Service（`libsecret`） | Android Keystore（`androidhost.Host.MasterKey` 与 MyGo 凭据接口） |
| **用户态登录自启（`platform`）** | `HKCU\Software\Microsoft\Windows\CurrentVersion\Run` | `~/Library/LaunchAgents/<LaunchLabel>.plist` | `~/.config/autostart/<DesktopFile>`（XDG 规范） | 由 Android Activity 与前台服务生命周期托管 |
| **托管 FFmpeg 9.1 安装（`ffmpegbin.Install`）** | `FFmpeg-Builds` `.zip`（`win64` / `winarm64`，校验 PE 架构头） | Martin Riedl `.zip`（`arm64` / `amd64`，校验 Mach-O CPU 头） | `FFmpeg-Builds` `.tar.xz`（`linux64` / `linuxarm64`，校验 ELF 架构头） | 不在移动端安装（Android 使用原生 MediaCodec / Media3 播放，并将 AV1 编码任务委派给桌面节点） |
| **AV1 编码器探测（`optimizer.ProbeEncoders`）** | `av1_nvenc`、`av1_qsv`、`av1_amf`、`libsvtav1`、`libaom-av1` | `libsvtav1`、`libaom-av1`（及当前 FFmpeg 包含的硬件编码器） | `av1_nvenc`、`av1_qsv`、`av1_amf`、`libsvtav1`、`libaom-av1` | 协同调用已配对桌面节点（`can_av1`）；本机通过 `androidhost.Host.Decoders` 探测 MediaCodec 硬解能力 |
| **下载执行引擎（`download`）** | 私有托管/自定义/PATH 下的 Motrix `aria2c.exe`（`1.37.0-motrix.30`，PE 校验）、外部 RPC、HTTP 直链、节点委派 | 私有托管/自定义/Homebrew/PATH 下的 Motrix `aria2c`（Mach-O 校验）、外部 RPC、HTTP 直链、节点委派 | 私有托管/自定义/系统前缀/PATH 下的 Motrix `aria2c`（ELF 校验）、外部 RPC、HTTP 直链、节点委派 | 统一构建：内置 16 KB 对齐 Bionic PIE `libaria2c.so`（`1.37.0`）、HTTP 直链与节点委派 |
| **隔离网站视图（`mediagui`、`androidhost.SiteView`）** | WebView2，使用内核自带的用户代理与临时会话 | WKWebView，使用内核自带的用户代理与临时会话 | 已安装时加载 WebKitGTK 6.0，使用临时会话 | AndroidX WebKit 支持 `MULTI_PROFILE` 与 `DELETE_BROWSING_DATA` 时使用原生 WebView，并为每个视图分配随机命名的新配置 |
| **覆盖网与助手联网（`peer`、`MyGo-Network`）** | `EasyTier MyGo` App 组网助手（`bridge.sock`）、按需 `no_tun` EasyTier `v2.7.2`、本地化 Hyper-V/代理/哨兵过滤 | `EasyTier MyGo` App 组网助手（`bridge.sock`）、按需 `no_tun` EasyTier `v2.7.2`、`utun` 子网/哨兵过滤 | `EasyTier MyGo` App 组网助手（`bridge.sock`）、按需 `no_tun` EasyTier `v2.7.2`（支持无头/NAS）、容器/哨兵过滤 | 经 Binder `Os.socketpair` 接入 `EasyTier MyGo` App 组网助手（支持 VPN 模式 A 与免 VPN 用户态模式 B）、随包进程内 `no_tun` `libeasytier_ffi.so`（`v2.7.2`）及 `arbitrator` 去重、`MyGoIdentityProvider` 共识、`ConnectivityManager` 链路快照 |

某个平台没有可用的隔离内核时，仍可直接读取文档（`online/web`），并由宿主交给外部播放；内嵌网站播放器绝不会使用共享或持久化的浏览器配置。

## Windows

- **全程零提权运行与隐藏子进程窗口**：包括用户态登录自启（在 `HKCU\Software\Microsoft\Windows\CurrentVersion\Run` 写入带 `--mygo-opened-at-login` 参数的启动项）、`<dataDir>\bin` 下的私有 FFmpeg 与 aria2 托管安装，以及本机回环/双向 TLS 服务在内，所有桌面功能均无需管理员权限。`probe`、`ffmpegbin`、`streaming`、`peer`、`optimizer` 与 `download` 拉起的所有子进程统一附加 `CREATE_NO_WINDOW`（`ffmpegbin.HideWindow`），确保后台编码探测、实时转码与下载 RPC 进程绝不弹出闪烁的控制台窗口。
- **实时读取注册表与包管理器路径**：当用户在宿主运行期间通过 WinGet、Scoop、Chocolatey 或安装包新安装了 FFmpeg 时，`ffmpegbin` 会直接读取注册表 `HKCU\Environment` 与 `HKLM\...\Session Manager\Environment` 中的最新 `Path` 以及常见包管理器安装目录，无需注销或重启系统会话即可识别。
- **硬件 AV1 编码器并发探测**：`optimizer.ProbeEncoders` 采用 `256x256` 合成测试帧并发实测各候选编码器（满足 NVIDIA NVENC 最小宽度 145 像素与 AMD AMF 64×16 VCN 尺寸下限），在显卡不支持 10-bit `p010le` 时自动回退测试硬件原生 8-bit `nv12`，并显式传入各厂商所需的码率控制参数（`av1_nvenc` 使用 `-rc vbr -cq`，`av1_amf` 使用 `-rc cqp -qp_i -qp_p`，`av1_qsv` 使用 `-global_quality`）。
- **跨平台相对路径合规校验**：`safefs.ValidateRelPathForTargetOS` 在本机整理与跨系统同步入库时统一拦截 Windows 保留设备名（`CON`、`PRN`、`AUX`、`NUL`、`COM1`–`COM9`、`LPT1`–`LPT9`）、末尾句点或空格以及非法路径字符。
- **网站视图**。内嵌网站播放器使用系统 WebView2 运行时，沿用其自带的用户代理，并运行在不向 Go 暴露任何桥接接口的临时非受信会话中。WebView2 可能降低隐藏视图中计时器的触发频率。桌面渲染器由 Go 调度内容就绪检查，避免选择器未匹配时耗尽整个页面的请求时限。

## macOS

- **原子防覆盖文件操作与 LaunchAgents 自启**：`safefs` 在 APFS 与 HFS+ 卷上调用带 `RENAME_EXCL` 标志的 `renameatx_np`，从内核层面杜绝并发整理、同步写入或下载入库覆盖既有文件。用户态登录自启会在 `~/Library/LaunchAgents/<LaunchLabel>.plist` 生成权限为 `0600` 的配置文件，并以 `--mygo-opened-at-login` 参数启动应用包可执行文件。
- **包管理目录自动发现与 Mach-O 架构核验**：即使图形应用从 Finder 启动导致环境变量 `PATH` 被精简，`ffmpegbin` 与 `download.FindEngine` 仍会自动检查 Apple silicon（`/opt/homebrew/bin`）与 Intel（`/usr/local/bin`、`/opt/local/bin`）常用前缀。私有托管安装器在启用可执行文件前严格核验 Mach-O `TypeExec` 类型与目标 CPU 架构（`CpuArm64` 或 `CpuAmd64`）。
- **组网 `utun` 网卡精准保留**：macOS 上 VPN、Tailscale、EasyTier 与各类代理工具均使用 `utun*` 接口名。`peer` 不会一刀切屏蔽 `utun*`，而是结合网段掩码（剔除 `/30`–`/32` 点对点代理隧道）与 RFC 2544 Fake-IP 段（`198.18.0.0/15`）精准过滤代理虚拟网卡，同时完整保留有效的 Tailscale（`100.64.0.0/10`）与 EasyTier 组网地址。
- **网站视图**：内嵌网站播放器使用系统 WKWebView，沿用其自带的用户代理，并运行在临时非受信会话中。

## Linux

- **桌面端与无头/容器部署兼顾**：`safefs` 优先调用 `renameat2(AT_FDCWD, ..., RENAME_NOREPLACE)`，当目标挂载点为不支持该系统调用的旧式网络共享或 FUSE 文件系统（返回 `ENOSYS` 或 `EINVAL`）时自动回退至硬链接与状态核验流程。在未运行 D-Bus Secret Service（`libsecret`）的无头服务器或容器中，`platform.SecretStore.IsAvailable()` 通过无副作用的只读探测判断凭据后端是否可用，便于宿主平稳关闭依赖凭据的可选功能；`server.NewWithToken` 则支持直接注入不少于 32 字符的纯内存运维 Bearer 令牌。
- **容器与虚拟化网桥自动剔除**：`peer` 在收集本机第三梯队自动端点时，除剔除代理 TUN 网卡外，还会自动排除容器与虚拟机内部网桥（`docker0`、`br-*`、`veth*`、`virbr*`、`cni*`、`flannel*`、`cali*`、`lxcbr*`、`podman*`），确保仅向外通告可路由的局域网与有效组网地址。
- **纯 Go `.tar.xz` 托管解压**：Linux 端私有托管 FFmpeg 9.1 归档（来自 `FFmpeg-Builds` 的 `.tar.xz`）使用纯 Go 实现的 `github.com/ulikunitz/xz` 流式解压，不依赖系统预装 `xz` 命令，并在原子落盘前校验 SHA-256 摘要及 ELF `EM_X86_64` / `EM_AARCH64` 机器头。
- **网站视图**：安装了 WebKitGTK 6.0 时，内嵌网站播放器会加载它，沿用其用户代理并使用临时会话。未安装 WebKitGTK 的无头或容器宿主仍可直接读取文档，并将播放交给外部处理。

## Android

`PlaybackUpdate.WaitingForMedia` 结合 Media3 的播放意图、缓冲、播放抑制和结束状态，供宿主区分远端串流停顿和用户主动暂停。`SiteView.LoadVerification` 可放行宿主指定的登录域名。`SiteView.ReadVerification` 返回指定的 HTTPS 文档，核对原始主机和端口，并在页面切换或取消后丢弃迟到的快照。`SiteView.IdleVerification` 用空白页替换当前文档，保留隔离配置供短时复用。

- **原生播放、窗口亮度与独立音量控制（`androidhost`）**：`ExoPlayerView` 通过 `ui.NativeView` 将 AndroidX Media3 `1.11.2` 原生播放器直接嵌入 MyGo 界面树，支持本机回环 mTLS HTTP Range 直连与实时转码流播放、音轨/字幕切换以及全屏刘海区沉浸延展（`Host.SetImmersive`）。`Host.SystemBrightness` 与 `Host.SetWindowBrightness` 仅调节当前窗口的 `WindowManager.LayoutParams.screenBrightness`（`1–100%`，传负值恢复跟随系统），`ExoPlayerView.SetVolume` 仅调节当前播放器实例增益（`0–100%`）；两者均在 Android 主线程执行，无需 `WRITE_SETTINGS` 权限，也不会改动系统全局亮度与媒体音量。
- **硬解能力探测、折叠姿态与硬件密钥库**：`Host.Decoders` 枚举 `MediaCodecList` 中的 AV1、HEVC 与 H.264 8-bit/10-bit 软硬件解码器，供 `resolver` 在设备具备硬解时优先选择直连播放；`Host.WatchPosture` 接入 Jetpack Window `1.5.1` 实时推送 `FoldingFeature` 铰链区域以适配折叠屏与平板分栏；`Host.DynamicPalette` 提取 Android 12+ Material You 动态色板；`Host.MasterKey` 使用 Android Keystore 封装 32 字节主密钥；`Host.AuthenticateDevice` 调用系统生物识别与锁屏凭据验证；`Host.ScanQRCode` 提供内置 ZXing 配对扫码界面。
- **隔离网站视图（`androidhost.SiteView`）**：仅当 AndroidX WebKit `1.18.0` 报告支持 `MULTI_PROFILE` 与 `DELETE_BROWSING_DATA` 时才使用原生 WebView。每个视图只使用一次，在任何导航之前绑定一个随机命名的新配置，且不向页面暴露 JavaScript 桥接。Android 可能将配置数据写入磁盘；关闭时销毁视图、异步清空站点数据并请求删除配置。Chromium 可能要等到下次进程启动后才能删除已加载的配置，因此模块会在每个进程首次初始化浏览器时清理自身遗留的配置。宿主可以展示私密验证视图，并重试被中断的请求。
- **移动端轻量节点定位与传输边界（`download/transferhost`）**：移动设备在对等网络中作为轻量客户端运行（`mediagui.IsMobilePeer` / `storage.ErrMobileSyncUnsupported`），完整支持远端媒体库浏览、直连/实时转码串流、个人资料操作日志同步以及本机与远端委派下载，但不参与桌面端之间的双向全量文件镜像（`sync`），以保护手机闪存空间与续航。`transferhost.Host` 默认仅在 Wi-Fi 下传输，仅在传输活跃时开启数据同步前台服务并在系统前台服务时限到达时安全暂停，将本机下载内容与可清理的离线播放缓存分开存放，并支持将经校验的副本导出到用户授权的 SAF 目录。
- **Android 联网**：启动网络前调用 `androidhost.RegisterNetworkBridge`。`MyGoIdentityProvider` 在已授权应用之间协调设备标识，`MyGoNetworkSnapshot` 读取 `ConnectivityManager` 链路信息。Binder 桥接串行处理套接字打开与解绑，排队等待和原生打开共用同一时限。挂起时拒绝等待中的打开请求，并在当前调用结束后解绑；回到前台或传输唤醒后重新开放。独立 `no_tun` EasyTier 通过 `dlopen` 运行，无需接管 `VpnService`。原生清理保留其他管理器持有的实例，释放失败时可重试。Kotlin 桥接源文件由 `MyGo-Network/androidbridge` 生成，并由 `tools/check-androidbridge.ps1` 逐字节核对。
- **16 KB 页大小对齐与统一 Android 原生打包**：`tools/build_android_aria2.sh` 将 `aria2 1.37.0`、`OpenSSL 3.5.10` 与 `zlib 1.3.1` 编译为符合 Android 15+ / API 36 要求的 16 KB 加载段对齐 Bionic PIE（`libaria2c.so`），`tools/build_android_easytier.sh` 将固定版本 EasyTier `v2.7.2` `easytier-ffi` 编译为 16 KB 对齐的 `ET_DYN` 共享库（`libeasytier_ffi.so`）。两者通过 `MEDIA_JNI_LIBS`（兼容 `MEDIA_ARIA_JNI`，默认 `build/full/jniLibs`）统一打入全功能 Android 安装包，并自动合并 `androidhost` 清单中的 `<provider>` 与 `<queries>` 声明。

## 验证范围与平台限制

- **持续集成（`CI` 工作流）**：`Test` 在 `ubuntu-latest`、`windows-latest` 与 `macos-latest` 上以 `GOWORK=off` 运行 `gofmt -l .`、`go mod tidy -diff`、`go mod verify`、`go vet ./...`、`go test ./...`、`CGO_ENABLED=0 go test ./...`、`go run ./tools/checkdocs`、Android 桥接模板检查与 `go tool mygo vet .`；并行的 `Race` 任务在同样三个平台上运行 `go test -race -timeout=45m ./...`（完整覆盖两项 5 万行级 SQLite 规模测试）。详见 [development.md](development.md#持续集成与发布验证)。
- **原生 macOS 与 Linux 托管 Darwin 检查**：原生 `macos-latest` 运行器实际执行 macOS 上的 `Test` 与 `Race` 测试。可选的 **macOS under Linux** 工作流另以 `CGO_ENABLED=0` 为 Darwin ARM64 与 x86_64 交叉编译全部包、链接 `./config` 测试二进制，并使用最新稳定版 `owngoal` 验证器核对 Mach-O 结构；该路径不使用 Apple SDK 或签名密钥，也不能替代原生 macOS 测试。
- **Go 竞态检测器（`-race`）支持范围**：支持在开启 CGO 的 `linux/amd64`、`linux/arm64`、`darwin/arm64`、`darwin/amd64` 与 `windows/amd64` 目标上运行。由于 Go 官方竞态运行时暂不支持 `windows/arm64`，在 Windows ARM64 设备上开发时可通过 WSL2 Linux 或 x64 CI 运行器执行竞态检测。
- **Android 原生编译**。`go tool mygo native check ./androidhost` 重新生成绑定并检查当前主机的实现。在桌面系统上，该命令可能无需编译 Kotlin 即可通过。请用 Gradle、JDK 和 Android SDK 编译 Android 库来核验 Kotlin 实现。构建 `libaria2c.so` 和 `libeasytier_ffi.so` 还需要 Android NDK 与 Rust 工具链。
- **多人同看示例**：[多人同看示例](watchparty.md)使用本机 FFmpeg 和合成视频，在回环网络上运行三个进程，覆盖独立解码、不同剪辑、主动跟随跳转、断线与重连。画面呈现时机、音画同步、跨网连接和移动端实际播放仍需由接入的宿主验证，无损转封装可能从前一个关键帧开始播放。
- **依赖真实硬件或系统会话的路径**：独立显卡硬件 AV1 编码（`av1_nvenc`、`av1_qsv`、`av1_amf`）、真实桌面凭据后端（Windows 凭据管理器、macOS 钥匙串、Linux D-Bus Secret Service）、系统网站内核以及 Android 实体机 Keystore / 生物识别 / 折叠铰链传感器，需在具备对应驱动、已安装内核或系统会话的设备上实测；在无对应硬件的环境中，确定性单元测试会模拟 FFmpeg 编码器、凭据探针、网站内核可用性与移动调度边界。
