# 包索引

`github.com/YuanZhe-99/MyGo-MediaCore` 中的每个 Go 包在下表中严格对应唯一一行，列出其核心职责与主要导出入口声明。

| 包 | 核心职责与主要导出入口 |
|---|---|
| `tools/checkdocs` | 校验 `doc/` 下各语言目录的文件列表、标题层级、表格行数及围栏代码块字节一致性 |
| `guard` | 扫描全仓路径、Go 源码与文档中的下游产品名或特定领域词汇泄漏 · `TestNoDomainLeak` |
| `domain` | 在进程启动时冻结唯一且只读的宿主命名、目录编号解析、协议扩展头与存储前缀策略 · `DomainSpec`、`Install`、`Current`、`Default`、`Hidden`、`Header` |
| `identity` | 按宿主规则派生确定性目录编号 ID、生成本地实体随机 ID，并判定版本与重编码时间轴兼容性 · `MediaIDForCode`、`NewNodeID`、`NewLibraryID`、`ParseCode`、`SameTimeline`、`SameReencode` |
| `config` | 解析各平台默认数据目录并加载或持久化 `node.json` 节点配置 · `DefaultDataDir`、`LoadOrCreate`、`Save`、`NodeConfig` |
| `storage` | 管理物理隔离的三个 SQLite WAL 数据库（`catalog.db`、`media.db`、`userdata.db`）、迁移前一致性快照、字段锁、个人操作日志重放、分层对端端点、重配对会话重置、任务清理与分页目录检索 · `Open`、`Store.LibraryKeys`、`Store.LibraryFacets`、`Store.QueryGlobalCatalog`、`Store.ApplyPeerUserdataOps`、`Store.ListMediaProgress`、`Store.SetPeerManualAddresses`、`Store.SyncPeerRemoteEndpoints`、`Store.ResetPeerSessionOnPair`、`Store.DeleteTask`、`Store.ClearAttentionTasks`、`RestoreSnapshot` |
| `safefs` | 检查媒体库挂载标记与批量消失阈值、限制根目录路径边界，并执行零覆盖原子移动与校验暂存复制 · `CheckRootHealth`、`EnsureRootMarker`、`PathWithinRoot`、`MoveNoOverwrite`、`StageCopyNoOverwrite`、`ValidateRelPathForTargetOS` |
| `nfo` | 解析与原子写入 Kodi 兼容 `<movie>` XML 伴随文件，并定位同目录封面图片 · `ReadFile`、`Parse`、`WriteFileAtomic`、`FindCompanionNFO`、`FindCompanionCover` |
| `probe` | 探测媒体容器格式、音视频编码、分辨率、时长、快速头尾指纹与完整 SHA-256 内容摘要 · `Analyze`、`FastHash`、`HashFile`、`Info` |
| `scanner` | 无损增量遍历媒体库根目录、提取目录编号与伴随元数据，并在挂载健康异常时触发暂停保护 · `ScanLibrary`、`ScanLibraryWithOptions`、`ScanReport` |
| `watcher` | 定时轮询已注册媒体库根目录，等待连续一致的稳定变更签名后再触发增量扫描 · `New`、`Watcher.Poll`、`Watcher.Run` |
| `organize` | 生成路径模板 Dry Run 预览方案、执行带日志的跨卷零覆盖移动、恢复中断批次并支持整批一键撤销 · `PlanLibrary`、`ApplyPlanWithProgress`、`UndoBatch`、`RecoverInterrupted`、`RenderTemplate` |
| `peer` | 基于 Ed25519 证书指纹钉扎认证双向 TLS 1.3 对等连接、设备配对与对称移除、过滤无效 TUN/网桥/Fake-IP 地址、自动发现 mDNS/Tailscale/EasyTier 域名并提供远端元数据浏览与实时串流 · `NewServer`、`Server.HandleAuthenticated`、`Server.AdvertisedEndpoints`、`PairWithPeerEndpoints`、`AnnounceEndpoints`、`NotifyUnpair`、`IsPeerRevokedBody`、`BrowseMetadata`、`BuildFFmpegLiveArgsAt`、`ServeLiveStream`、`ServeLiveStreamAt`、`NewSyncClient`、`SyncClient.DownloadSyncFileRangeWithHint` |
| `peersync` | 持久化支持重试/取消/自动补发的双向媒体库绑定请求、比对清单、对账自愈双向解绑与远端保护/路径冲突、输出收发双向实时进度并执行 `.part`/`.meta` 断点续传拉取 · `NewEngine`、`Engine.RequestLibrarySync`、`Engine.RetrySyncRequest`、`Engine.CancelSyncRequest`、`Engine.AcceptSyncRequest`、`Engine.ClearPeerLibraryError`、`MatchManifests`、`TransferProgress`、`Engine.ActiveTransfers` |
| `backup` | 执行五种模式的跨节点 mTLS 备份与无损恢复演练、导出/导入可选口令加密的独立元数据包，并带多地址故障切换与入站变更通知分页同步个人资料操作日志 · `RegisterPeerRoutesWithNotify`、`RunRule`、`RunRestoreDrill`、`RestoreBackupCopy`、`ExportMetadataBundle`、`ImportMetadataBundle`、`EncryptFile`、`PushUserdataToPeer`、`SyncUserdataFromPeer` |
| `resolver` | 结合客户端解码能力对本地与已授权远端播放源排序，并在播放中断流时执行时间轴安全的故障切换 · `ResolveCandidatesWithCaps`、`ResolveFailoverWithCaps`、`ClientCaps` |
| `streaming` | 为 HTTP `Range` 直连播放与支持 `?startMs=` 起始偏移的按需 FFmpeg 实时封装/转码流签发带多地址故障切换与空闲读超时保护的临时回环票据 · `NewManager`、`Manager`、`Manager.SetPeerLookup`、`Ticket`、`ProbePeerRTT` |
| `ffmpegbin` | 按优先级发现、校验并按需安装或卸载经 SHA-256 核验的桌面私有托管 FFmpeg 9.1 与 FFprobe 可执行文件 · `FindFFmpeg`、`FindFFprobe`、`Install`、`Remove`、`ValidateBinary`、`HideWindow` |
| `optimizer` | 并发探测软硬件 AV1 编码器、执行 VMAF/SSIM 画质与流完整性核验、管理恢复区一键还原并分发桌面端 mTLS 协同编码任务 · `ProbeEncoders`、`ProbeEncodersInDir`、`OptimizeFileWithOptions`、`RestoreOriginal`、`MountWorkerRoutesWithOptions` |
| `fetchcore` | 注册宿主元数据提供方目录，管理按域名限流、交互式验证暂停、字段来源追踪及遵循字段锁的合并写入 · `InstallCatalog`、`NewEngine`、`LocalSidecarProvider`、`NewHostRateLimiter` |
| `platform` | 封装操作系统原生凭据存储、生成用户态登录自启描述文件，并获取内核级数据目录排他锁 · `NewSecretStore`、`SecretStore.IsAvailable`、`BuildAutostartSpec`、`ApplyAutostart`、`LockDataDir` |
| `privacy` | 执行带防爆破冷却时间的本地 PIN 应用锁并生成路径脱敏的桌面通知文案 · `LockState`、`LockState.VerifyPIN`、`FormatRedactedNotification` |
| `updater` | 校验 Ed25519 发行签名清单与安装包摘要、生成升级前三库快照、回滚失败升级并按上限清理旧快照 · `VerifyManifest`、`VerifyArtifactSHA256`、`PrepareSafeUpgrade`、`RollbackUpgrade`、`PruneBackupsKeeping` |
| `androidhost` | 桥接 Android Media3 ExoPlayer 原生播放视图、窗口亮度与播放器独立音量、MediaCodec 硬解探测、Material You 动态色板、折叠屏铰链姿态、Keystore 主密钥、生物识别与配对扫码 · `NewHost`、`NewExoPlayerView`、`ExoPlayerView.SetVolume`、`Host.Decoders`、`Host.SystemBrightness`、`Host.SetWindowBrightness`、`Host.WatchPosture`、`Host.MasterKey` |
| `download` | 查找或按需私有安装桌面 `aria2c`、调度本机 RPC/HTTP 下载队列与加密待发远端委派、执行 `.owner` 暂存归属隔离并将校验通过的文件无覆盖入库 · `FindEngine`、`Install`、`RemovePrivate`、`NewQueue`、`Queue.Dispatch`、`Queue.Run`、`NewCenter`、`Center.Snapshot`、`RefreshTrackers` |
| `download/transferhost` | 桥接 Android 非计费 Wi-Fi 监听、仅活跃期显示的数据同步前台服务通知，以及基于用户 SAF 目录树授权的校验归档导出 · `NewHost`、`Host.WiFi`、`Host.Watch`、`Host.Foreground`、`Host.ChooseTree`、`Host.Archive` |
| `core` | 统一协调单节点存储、扫描、媒体库分页检索、本机播放会话与跨设备同时间轴进度解析、分层对端端点、对称移除/重配对与双向同步生命周期、实时同步进度、托管 FFmpeg、AV1 优化、下载与路径脱敏诊断包导出 · `Open`、`Node.Close`、`Node.CreateLibrary`、`Node.ScanLibrary`、`Node.QueryLibrary`、`Node.LibraryFacets`、`Node.OpenPlaybackSession`、`Node.ResolveEditionProgress`、`Node.UpdateEditionProgress`、`Node.UpdateEditionProgressWithOpts`、`Node.SetPeerManualAddresses`、`Node.RefreshLocalEndpoints`、`Node.DowngradePeerAllSyncToStream`、`Node.RevokePeer`、`Node.SyncAllNow`、`Node.RequestPeerLibrarySync`、`Node.RetrySyncLibraryRequest`、`Node.CancelSyncLibraryRequest`、`Node.ClearSyncPeerLibraryError`、`Node.DismissTask`、`Node.ClearAttentionTasks`、`Node.SyncProgress`、`Node.SubscribeSyncProgress`、`Node.CancelPeerLibrarySync`、`Node.SetFFmpegPath`、`Node.InstallManagedFFmpeg`、`Node.RemoveManagedFFmpeg`、`Node.ExportDiagnosticsBundle` |
| `server` | 提供受内存 Bearer 令牌保护的本机回环 `/api/v1/*` HTTP 与 SSE 服务并挂载宿主扩展路由 · `New`、`NewWithToken`、`Server.Start`、`Server.Token`、`WriteJSON` |
| `mediagui` | 渲染由宿主提供多语言与配色的下载传输队列、设备偏好设置、窗口级草稿、任务中心分组进度与脱敏滚动日志，以及同步保护告警视图 · `DownloadPanel.Transfers`、`DownloadPanel.Preferences`、`DownloadPanel.View`、`DownloadDraft`、`GroupTasks`、`ProgressBar`、`TaskLog`、`SyncWarnings`、`ReadableRoots` |
