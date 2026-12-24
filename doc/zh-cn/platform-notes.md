# 平台说明

## 托管 FFmpeg 安装、发现与诊断导出

在 Windows ARM64 上，`ffmpegbin` 单元测试验证了自定义路径、私有托管 `<dataDir>/bin`、`PATH` 与系统/注册表目录的查找优先级、`.zip` 与 `.tar.xz` 解压、SHA-256 校验失败拒绝、路径穿越拒绝、可执行文件头校验与仅删私有文件的边界；`TestLiveManagedFFmpegInstall` 实网验证了固定 `BtbN/FFmpeg-Builds` `winarm64` FFmpeg 9.1 归档下载、SHA-256 校验、PE ARM64 格式验证、`ffmpeg -version` 执行、同目录 `ffprobe` 与完整卸载。`core` 单元测试验证了 `SetFFmpegPath` 持久化以及包含脱敏 FFmpeg/编码器探测详情与近期任务的 `ExportDiagnosticsBundle` 导出。

## Windows AV1 编码器探测与配对默认授权

在 Windows ARM64 上，通过模拟 FFmpeg 二进制文件的确定性单元测试验证了 `ProbeEncoders` 使用 `256x256` 合成帧、并发探测、硬件原生 `nv12` 8-bit 回退、`av1_nvenc`（`-rc vbr -cq`）与 `av1_amf`（`-rc cqp -qp_i -qp_p`）显式码率控制参数以及 `HideWindow` 子进程隐藏；因当前 Windows ARM64 机器无 NVIDIA/AMD 独立显卡，真实显卡硬件编码尚待实体 Windows GPU 设备验证。配对后默认串流、下载、个人资料同步、桌面 AV1 协作、同步请求重试/取消/多地址故障切换以及最多保留 7 份本地快照的自动清理均在 Windows ARM64 上通过 Go 单元与双节点回环测试。

## 媒体库浏览和 Android 播放调节

两个已配对的 Windows ARM64 节点验证了名称和年份排序、未知年份处理、随机翻页稳定性、AV1 与媒体库、搜索和片商组合筛选、未授权库拒绝访问，以及 26 条本地作品的分页边界。Android 16 ARM64 模拟器浏览了 Windows 节点上的两个库、选择片商并播放 150 秒的 AVC/AAC 测试图。窗口亮度达到 82%，退出时恢复原系统值。播放器音量为 56% 时，Android 报告左右声道各 −5 dB。两个渠道的调试 APK 和 AAB 均通过原生检查，full 复用已验证的引擎。未测试实体设备。

## 下载与设置分离

在 Windows ARM64 上，`TestSeparateDownloads` 先在队列中检测到内嵌设置开关。分开挂载后，查看设置再返回仍保留未提交的链接，提交后只生成一条任务。筛选暂停任务不改变存储状态。`TestMobilePreferences` 模拟只支持直链的移动设备，保存 Wi-Fi 选项后重新读取并核对。原组合面板的后台切换、继续、取消和清除测试仍通过。

## 模块联调 · 2026-12-19

Windows 和 Linux ARM64 实测私有安装、RPC 鉴权、独立的外部引擎和托管进程中断后重试。两个配对节点验证按库授权、在线传输、离线补发与受保护的范围读取。在 Linux 隔离网络中，两个 aria2 进程通过磁力链接传输了 4,372,373 字节样片。做种时库内文件和暂存文件的 inode 相同。远端读取 4,096 字节返回 HTTP 206，与源文件一致。两个节点运行于同一台主机。

API 36 ARM64 模拟器运行 full 版前台服务和原生进程，随后覆盖安装 store 版并完成直链下载。两个 APK 均通过签名与 16 KB ZIP 对齐检查，另逐项检查 APK 和应用包的 ELF 文件头。跨渠道更新后保留原件，使用持久的文档树授权生成摘要一致的副本。无线网络变化和服务超时在调度层模拟。

Windows ARM64 通过宿主构建、合成历史三库升级及回滚和四语桌面、手机、折叠屏、平板离屏渲染。WSL Debian ARM64 通过两个真实无头进程的固定证书双向 TLS、重启、范围请求与备份测试。FFmpeg 7.1.6 通过实时转码和两次 `libsvtav1` CPU 编码，SSIM 为 0.9945 / 0.99。已查原生绑定并模拟播放器调用。本轮尚未验证 Android 真机生命周期、Keystore、硬件编码、VMAF 和 macOS。

持续集成覆盖 Linux、Windows 和 macOS。交叉编译只检查构建兼容性。设备与系统实测单独记录。
