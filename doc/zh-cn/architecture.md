# 架构

MyGo-MediaCore 提供领域中立的本地媒体库存储、无损增量扫描、路径模板整理、本机回环与双向 TLS 1.3 对等串流、双向媒体库同步、多节点备份、永久 AV1 转码优化以及受控下载服务。命名规范、目录编号匹配、外部元数据适配器、界面本地化、存储命名约定及平台权限均由宿主应用负责。升级过程严格保留既有持久化标识符；设备配对后默认对常规本地媒体库开放串流、委派下载、个人资料同步与桌面 AV1 编码协作授权，而双向文件同步必须经过双方显式绑定确认。

## 宿主配置

进程启动时，须在调用 `core.Open` 或任何读取 `domain.Current` 的逻辑之前，使用完整的 `domain.DomainSpec` 调用一次 `domain.Install`。首次读取会将该策略在当前进程生命周期内冻结为只读状态。哈希前缀（`WorkHashPrefix`、`RootHashPrefix`）、隐藏文件前缀（`Scheme`）、HTTP 扩展头前缀（`HeaderPrefix`）、配对码前缀（`PairPrefix`）、时间轴 JSON 字段名（`VariantKey`）与 8 字节备份包头（`BundleMagic`）在同一宿主的各版本间必须保持不变。只有经宿主识别并规范化的目录编号才会派生确定性 `MediaID`（`identity.MediaIDForCode`）；未匹配的本地作品、版本与媒体文件继续沿用稳定的随机标识符。若未调用 `domain.Install`，`domain.Default` 会将所有文件保持为独立未匹配模式。

同一启动阶段可调用 `fetchcore.InstallCatalog` 注册宿主授权的元数据提供方；默认配置仅启用本地 NFO 与海报伴随文件读取（`fetchcore.LocalSidecarProvider`）。每个 `fetchcore.Engine` 独立维护安全 HTTP 客户端、按域名限流器、系统钥匙串凭据引用与待处理的交互式验证状态，系统凭据服务名由宿主配置决定（`platform.SecretServiceName`）。

`core.Open` 通过 `MyGo-Network/nodeid` 计算并持久化本设备的统一 64 位 `4x4` MyGo `NodeID`，同时完整保留既有 32 位十六进制 `identity.NodeID` 数据库主键与 Ed25519 TLS 1.3 证书指纹钉扎以实现无感升级。它在启动双向 TLS 监听前挂载全部受认证保护的 `/peer/v1/*` 路由，恢复异常中断的任务与文件移动日志，并启动后台文件监听与周期同步协程。连接 `platform.SecretStore` 及移动端的 Android 原生桥接（`androidhost.RegisterNetworkBridge`）后再调用 `node.StartNetwork` 与 `node.Downloads.Start`。`server.NewWithToken` 将 `/api/v1/*`（含 `/api/v1/network/*`）与宿主自定义扩展路由统一置于进程级回环 Bearer 令牌校验之下；跨设备请求一律经过 `peer.Server.HandleAuthenticated`（双向 TLS 1.3 与 Ed25519 证书指纹钉扎，并在每次请求/响应中交换 `HeaderMyGoNodeID` 自动填充与热更新已配对节点的 `mygo_node_id`）及按操作细分的媒体库授权检查。`Node.Close` 依次取消在途任务与后台调度、释放唤醒租约与独立 EasyTier 子进程、等待工作协程与对端连接退出，最后安全关闭三个 SQLite 数据库句柄。

## 升级边界

`storage.Store` 在 `<dataDir>/db` 下将节点状态物理隔离为三个启用 WAL 模式的 SQLite 数据库：

| 数据库 | 存储内容 | 隔离与安全边界 |
|---|---|---|
| `catalog.db` | 轻量级作品标识与各节点可用性索引 | 专供节点间目录交换；绝不存储标题、封面、简介或本地文件路径 |
| `media.db` | 媒体库、根目录、作品（含宿主专属扩展列 `domain_meta_json`）、版本与媒体文件（`unit_kind` / `unit_index`，默认 `feature` / `0`）、字段锁、分层对端端点、同步游标状态及设备本地[下载专用表](downloads.md) | `domain_meta_json` 不输出至公开 API JSON；`WorkFilter.HasFilesOnly` 保持显式按需启用；已配对节点默认对常规本地媒体库（排除 `<dataDir>/cache/offline`）拥有 `stream`、`can_download`、`can_sync_userdata` 与桌面 `can_av1` 授权，并将第一梯队本机手动覆盖地址（`manual_addresses_json`）与第二/三梯队对端分享或自动发现端点（`remote_endpoints_json`）分开存储 |
| `userdata.db` | 收藏、评分、按版本隔离的续播进度、观看历史、自定义列表与 `userdata_oplog` | 通过既有作品与版本 ID 关联；在不包含个人数据的定向导出或恢复中自动排除或妥善退役 |

`storage.Open` 在执行架构升级前先检查三个库的迁移历史。只要任一非空数据库存在待执行的迁移步骤，系统便会先通过 `VACUUM INTO` 在 `upgrade-backup-pre-migrate` 生成并校验三库一致性快照，再写入 `db/.schema-upgrading` 标记并开始变更表结构；若快照生成或校验失败，架构变更会立即中止。若升级中途意外中断，下次启动检测到 `db/.schema-upgrading` 时会自动从已校验的 `upgrade-backup-pre-migrate` 完整回滚三库后再重试。

正常运行与升级期间均须持有系统级数据目录排他锁（`platform.LockDataDir`）。`updater.PrepareSafeUpgrade` 以及未处于升级标记状态下的 `core.Open` 会自动清理旧 `upgrade-backup-*` 快照目录，最多保留 `updater.DefaultMaxBackups`（`7` 份），并始终保护刚创建的新快照。调用 `storage.RestoreSnapshot` 前必须先关闭全部数据库句柄；若快照替换发布失败，系统会按逆序回滚已完成的重命名，回滚仍失败时在错误中保留备份目录路径以便人工恢复。

定向元数据包导出（`backup.ExportMetadataBundle`）会保留 `domain_meta_json` 与媒体单元列，但剔除下载队列状态与设备私钥。元数据包恢复（`backup.ImportMetadataBundle`、`backup.RestoreMetadataBundle`）向下兼容旧版包结构，严格保护活动字段锁与人工审核过的非空元数据；目标媒体库缺失或导出失败时完整保留上一套可用数据，成功执行不含个人数据的恢复时则会清理旧 `userdata.db` 及其 WAL/SHM 旁文件。

## 扫描、同步与播放

### 目录检索与按需远端元数据浏览

`Node.QueryLibrary` 在分页前统一执行设备范围、媒体库浏览授权、本地/远端可用性、视频编码/AV1、全文关键词与实体筛选，并按更新时间、名称、发行年份（未知年份排在末尾）或固定随机种子对去重结果排序，仅对当前可见页加载完整摘要。`POST /peer/v1/metadata/browse` 按需分批返回作品 ID 与指定排序键值，或返回可搜索的实体筛选项分页；服务端对所有请求（含空关键词检索）均与当前浏览授权取交集，客户端不将远端排序键写入 `catalog.db`，缺少缓存元数据的离线条目则自动回退显示目录编号并将年份标为未知。

### 文件稳定监听、根目录保护与双向媒体库同步

`watcher.Watcher.Poll` 要求连续多次观测到一致的变更签名后才触发增量扫描，一旦目录状态回到基线即重置计数；`scanner` 遍历期间新登记或移除的文件优先于更早的轮询观测。当根目录缺失、不可读、标记文件不匹配或消失文件数触发批量删除阈值（`safefs.CheckRootHealth`）时，媒体库立即进入 `SyncLibraryGuard` 暂停保护，绝不据此删除数据库记录；本机保护不会在重启后自动恢复，必须待人工核实挂载后显式解除。`organize` 与 `peersync` 优先在本地复用摘要一致的既有文件，全程记录可恢复移动日志，并在跨卷提交失败时保留原文件。

桌面节点之间的双向文件同步以持久化 `sync_requests` 绑定请求为起点：发起方指定源媒体库（`Engine.RequestLibrarySync`），接收方必须显式选定本机目标媒体库（`Engine.AcceptSyncRequest`），双方随后才会写入 `sync` 权限。投递失败的待发请求会记录 `last_error`，支持通过 `Engine.RetrySyncRequest`、`Engine.CancelSyncRequest`、对端重连与后台同步周期自动补发，以及 `peer.SyncClient` 在第一/二/三梯队端点间的多地址故障切换自动恢复。`peer.Server.Start` 通过 `MyGo-Network/endpoints.ListenDynamicTCP` 绑定操作系统动态分配并持久化的 TCP 端口（端口冲突时自动回退 `:0`，零硬编码 `:42891` 假设）；`peer.NetworkManager` 基于 `MyGo-Network`（`bridge.Manager`、`peerdisc.Engine` 与 `landisc`）以零后台轮询协同调度三层连通能力：（1）可选的 **`EasyTier MyGo` 应用网络助手**（经 `bridge.Manager` 在 Android 端启用 15 秒空闲解绑 `BackgroundSuspend`、在桌面端启用 `BackgroundPassiveInbound`，注册实际动态 mTLS 端口及 `mygo_node_id`、`node_id`、`display_name`、`platform`、`cert_fp` 与 `cert_sha256`，按 `4x4` `NodeID` 解析已配对节点至 `EndpointSourceBridge`，在用户态 / Android 模式 B 共存下经 SOCKS5 拨号并通过 `bridge.ListenInbound` + `Server.InjectRawConn` 直注入站流以避免回环源地址伪装，并仅在同步/下载/远端串流活跃期间通过引用计数 `AcquireActivity` 持有唤醒租约）；（2）零提权 **`no_tun` 独立 EasyTier**（桌面端经 `etcores` 按需下载校验 `easytier-core v2.7.2`，Android 端通过 `dlopen` 进程内运行随包内置 `libeasytier_ffi.so v2.7.2`，统一启用 `no_tun = true`、`use_smoltcp = true`、`peerdisc.FormatMeshHostname` 动态端口组网主机名、支持多配置精确 `<peer>.et.net` IPv4 解析的随机 `127.0.0.1` SOCKS5、`tcp_whitelist` 端口放行、只写密钥隔离以及带 3 秒断连防抖的 `arbitrator.Arbitrator.ManagerHook` 去重仲裁）；（3）零私有端口 Channel 3 局域网 mDNS（经 `MyGo-Network/landisc` 复用共享 `:5353` 的 `_mygo._tcp.local.`，挂起/停止时发送 `TTL=0` 告别包并关闭套接字，接入 `peerdisc.Engine` 实现 `<450ms` 并行 `RefreshDiscovery` 与 `ResolveNodeID` 解析）及经 `MyGo-Network/netaddr` 净化的直连 IP/URL 端点，自动剔除代理 TUN 网卡、本地化 Hyper-V/容器网桥、蜂窝 CGNAT 网卡（`rmnet`/`ccmni`）、`198.18.0.0/15` Fake-IP、EasyTier MyGo 融合哨兵地址（`100.100.100.1`、`100.100.100.2`、`100.100.100.53`、`fd4d:7947:6f00::/48`）及裸域名后缀，并补全 `*.local`、`*.ts.net`、`*.et.net` 与 `*.mygo.internal` 完整主机域名。

将已绑定媒体库从 `sync` 降级为 `stream` 时会向对端发送双向解绑通知（`GuardActionUnlinked`），离线对端也会在重连后自动收敛。移除配对设备时会先经钉扎 mTLS 发送 `POST /peer/v1/unpair` 在线通知，离线节点在后续同步收到经证书钉扎核验的 `403 peer_revoked` 时自动清理信任与绑定；重新配对握手则通过 `Store.ResetPeerSessionOnPair` 对称清空双方残留的同步权限、游标、请求与挂起项。远端源头的 `paused_warning` 镜像会在重连时与对端实时保护状态对账自愈；路径冲突审核解决或同步恢复正常后会自动清理过期的 `sync_deferred_ops` 与同步异常任务，任务中心亦支持单条移除（`Node.DismissTask`）或批量清除需关注提醒（`Node.ClearAttentionTasks`）。拉取传输依托暂存 `.part` 与 `.meta` 实现断点续传（对快速指纹扫描的文件在首块即回写发送端校验后的 SHA-256，并在首次同步拉取文件前持久化 `InitialDedupDone`），节流推送接收与发送双向 `TransferProgress` 实时进度并联动任务中心，同时开放 `GET /api/v1/sync/progress` 与 `POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/cancel`。

### 个人资料重放、FFmpeg 串流、AV1 优化与诊断导出

`Store.ApplyPeerUserdataOps` 严格按重看轮次、修订号与设备 ID 排列各版本的续播位置；观看历史携带独立事件 ID，迟到的离线历史不会回退当前播放进度，重复重放相同操作也不会产生多余日志。

`ffmpegbin` 按优先级解析自定义路径、私有托管 `<dataDir>/bin`（桌面端按用户显式请求下载经 SHA-256 校验的 GPL-3.0 FFmpeg 9.1 归档）、随包目录、`PATH` 及系统包管理器目录中的 FFmpeg 与 FFprobe（动态读取最新 Windows 注册表 `Path` 与 macOS/Linux Homebrew 前缀），并在 Windows 上统一隐藏控制台子进程窗口。`peer.ServeLiveStream` 统一托管本机回环与对端串流请求的 FFmpeg 子进程，客户端断开时立即终止进程、关闭管道并回收资源。永久 AV1 优化（`optimizer`）使用 `256x256` 合成帧并发实测硬件与软件编码器，支持硬件原生 8-bit `nv12` 自动回退及显式码率控制参数（`av1_nvenc` VBR CQ、`av1_amf` CQP），在替换原片前独立执行画质（VMAF/SSIM）、流完整性与恢复区备份校验。`Node.ExportDiagnosticsBundle`（`GET /api/v1/diagnostics`）在数据库与端点梯队计数之外，一并导出严格路径脱敏的 FFmpeg/FFprobe 状态、AV1 编码器探测结果与脱敏失败原因、近期任务摘要及优化任务记录。

### 可复用 UI 与 Android 宿主桥接

`mediagui` 负责对任务中心快照分组（`GroupTasks`）、绘制进度条与限高脱敏滚动日志（`ProgressBar`、`TaskLog`）、挂载组合或分离式下载队列与偏好设置（`DownloadPanel`、`DownloadDraft`），以及派生不含本机路径的同步保护提示与有效权限视图（`SyncWarnings`、`EffectiveSyncMode`）；多语言文案、主题配色、交互回调与窗口级滚动状态均由宿主注入。

`androidhost` 封装 Android 原生播放（`ExoPlayerView`）、`MediaCodecList` 硬解探测、Material You 动态色板、Jetpack Window 折叠屏铰链姿态、二维码相机扫描、生物识别认证、Android Keystore 主密钥保护以及 MyGo 网络桥接（`MyGoCertAllowlist`、导出 `${applicationId}.mygo.netid` 的双通道发现与 10 分钟冷却缓存及绑定本地 `selfAndroidId` 的双向最早时间戳获胜共识 `MyGoIdentityProvider`、支持 `Host.CloseBridge` 空闲解绑的生命周期感知 `MyGoBridgeClient` Binder `Os.socketpair` 通道以及由 `androidhost.RegisterNetworkBridge` 接入的 `MyGoNetworkSnapshot` `ConnectivityManager` 链路快照），同时将系统权限声明、密钥别名与存储文件名交由宿主管理。`Host.SystemBrightness` 读取当前设备亮度百分比，`Host.SetWindowBrightness` 将当前 Activity 窗口亮度限制在 1–100%（传负值恢复跟随系统），`ExoPlayerView.SetVolume` 仅调节当前播放器实例 0–100% 的音量增益；两项写入均在 Android 主线程执行，不修改系统全局设置，也无需额外权限。
