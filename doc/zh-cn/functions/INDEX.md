# 包索引

| 包 | 用途 |
|---|---|
| `tools/checkdocs` | 对比语言目录和 Markdown 结构 |
| `guard` | 检查仓库路径、源码和文档中的领域词泄漏 · `TestNoDomainLeak` |
| `domain` | 注册进程内唯一且只读的命名、标识及解析策略 · `Install` |
| `identity` | 按宿主规则生成标识并比较时间轴 · `MediaIDForCode` |
| `config` | 加载节点身份与设备配置 · `LoadOrCreate` |
| `storage` | 升级三库、保护用户编辑、重放用户操作、维护分层对端端点并对媒体库分页排序 · `Open`、`LibraryKeys`、`LibraryFacets`、`QueryGlobalCatalog`、`SetPeerManualAddresses`、`SyncPeerRemoteEndpoints` |
| `safefs` | 检查挂载、限制路径并防止覆盖 · `CheckRootHealth` |
| `nfo` | 读取并原子发布 XML 伴随文件 · `ReadFile` |
| `probe` | 探测容器、编码及内容摘要 · `Analyze` |
| `scanner` | 增量扫描、保留关联并保护失联根目录 · `ScanLibraryWithOptions` |
| `watcher` | 等待连续稳定的文件观察结果 · `Watcher.Poll` |
| `organize` | 应用已预览方案并记录可撤销移动 · `ApplyPlanWithProgress` |
| `peer` | 设备配对、过滤无效 TUN/虚拟网卡、自动识别 mDNS/Tailscale/EasyTier 域名、穿透 Fake-IP 拨号、同步通告端点及双向 TLS 请求认证 · `Server.HandleAuthenticated`、`Server.AdvertisedEndpoints`、`AnnounceEndpoints`、`BrowseMetadata`、`DownloadSyncFileRangeWithHint` |
| `peersync` | 持久化支持重试、取消与自动补发的媒体库绑定请求、让接收方选择本机媒体库、文件匹配、冲突处理、双向实时传输进度追踪与双方授权的媒体库同步 · `RequestLibrarySync`、`RetrySyncRequest`、`CancelSyncRequest`、`AcceptSyncRequest`、`MatchManifests`、`TransferProgress`、`Engine.ActiveTransfers` |
| `backup` | 定向备份、恢复副本及中继用户操作 · `ExportMetadataBundle` |
| `resolver` | 按设备能力对已授权播放来源排序 · `ResolveCandidatesWithCaps` |
| `streaming` | 为范围读取和实时转码签发限权票据 · `NewManager` |
| `ffmpegbin` | 解析、校验并安装桌面私有托管 FFmpeg/FFprobe 可执行文件 · `FindFFmpeg`、`Install`、`Remove` |
| `optimizer` | 探测编码器、校验输出并恢复原片 · `ProbeEncoders`、`ProbeEncodersInDir` |
| `fetchcore` | 注册适配器，管理限流、验证暂停和字段合并 · `InstallCatalog` |
| `platform` | 管理系统凭据、自启动和实例锁 · `NewSecretStore` |
| `privacy` | 执行应用锁并保护通知详情 · `LockState.VerifyPIN` |
| `updater` | 验证发行文件、准备恢复快照并自动清理旧快照 · `PrepareSafeUpgrade`、`PruneBackupsKeeping` |
| `androidhost` | 连接 Android 播放、窗口亮度、密钥存储、折叠姿态和相机接口 · `NewExoPlayerView`、`ExoPlayerView.SetVolume`、`Host.SystemBrightness`、`Host.SetWindowBrightness` |
| `download` | 安装与运行专用引擎，核对任务和暂存归属，将完成的文件入库 · `Install`、`Queue.Dispatch`、`Queue.Run`、`Queue.openStage`、`Center.Snapshot` |
| `download/transferhost` | 监听 Wi-Fi、管理前台服务并复制到授权文件夹 · `Host.Watch`、`Host.Foreground`、`Host.Archive` |
| `core` | 协调节点、任务、授权的对端服务、分层端点同步、同步实时进度、FFmpeg 运行时、诊断导出、媒体库浏览和本地播放 · `Open`、`Node.QueryLibrary`、`Node.LibraryFacets`、`Node.SetPeerManualAddresses`、`Node.RefreshLocalEndpoints`、`Node.RetrySyncLibraryRequest`、`Node.CancelSyncLibraryRequest`、`Node.SyncProgress`、`Node.SubscribeSyncProgress`、`Node.CancelPeerLibrarySync`、`Node.SetFFmpegPath`、`Node.InstallManagedFFmpeg`、`Node.RemoveManagedFFmpeg`、`Node.ExportDiagnosticsBundle` |
| `server` | 保护本机 HTTP API 及宿主扩展路由 · `NewWithToken` |
| `mediagui` | 绘制下载、设置、任务进度与日志，生成权限和告警视图 · `DownloadPanel.Transfers`、`DownloadDraft`、`DownloadPanel.Preferences`、`DownloadPanel.View`、`GroupTasks` |
