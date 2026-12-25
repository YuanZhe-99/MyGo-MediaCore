# 架构

用于本地媒体、传输与下载的通用服务。宿主负责命名、匹配、本地化、存储约定和平台权限。保留持久化标识。节点需认证，配对后默认开放常规本地媒体库的串流、下载、个人资料同步与 AV1 协作授权，对等文件同步仍需双方明确同意。来源专属代码和数据留在宿主。

## 宿主配置

在调用 `core.Open` 或读取 `domain.Current` 前，用 `domain.Install` 注册 `domain.DomainSpec`。首次读取会冻结进程策略，每个进程使用一套策略。哈希前缀、根目录标记、文件名、协议字段及备份包头必须与已有安装一致。仅识别出规范目录编码的作品使用确定性 ID。本地作品、版本和文件沿用已有随机 ID。未注册时，默认解析器将文件视为未匹配。

同一初始化阶段调用 `fetchcore.InstallCatalog`。模块默认只启用本地伴随文件。每个引擎独立持有客户端、限流器、凭据表及待处理验证。宿主注册已授权的适配器并提供系统钥匙串标识。`server.NewWithToken` 将宿主路由置于同一回环令牌校验下。跨节点操作经过 `peer.Server.HandleAuthenticated`，并按操作校验库授权。

## 升级边界

`storage.Open` 升级前检查三个库的迁移历史。存在待执行迁移时，必须先对已有数据库做 `VACUUM INTO` 快照并验证。快照失败会阻断架构变更，升级失败保留可恢复副本。`catalog.db` 仅作轻量可用性索引，`userdata.db` 沿用原有 ID 保存私有状态。`media.db` 新增 `works.domain_meta_json` 和版本、文件上的 `unit_kind` / `unit_index`。默认值兼容既有正片，`WorkFilter.HasFilesOnly` 仍需显式开启。

v17 迁移将扩展值默认为空 JSON 对象以及 `feature` / `0`。作品的宿主元数据不进入 API JSON。定向导出保留扩展列，恢复时兼容旧架构，保护活动字段锁和已审核的非空元数据。目标库不存在或导出失败时保留上一套完整快照。成功导出且未选择用户数据时，移除上一套的隐私库及旁文件。

媒体库第 18 步迁移新增 `can_download` 及[下载专用本地表](downloads.md)；第 20 步迁移将已配对节点升级为默认启用常规本地媒体库（排除 `<dataDir>/cache/offline`）的串流、下载、个人资料同步（`can_sync_userdata`）及桌面 AV1 协作权限，同时保留 `sync` 的显式双向同意机制；第 21 步迁移将 `paired_peers` 地址拆分为本机优先手动覆盖（`manual_addresses_json`）与对端分享/自动发现端点（`remote_endpoints_json`），并直接清理代理 Fake-IP 与保留网段。`core.Open` 在启动监听前注册需认证的路由。连接凭据存储和 Android 运行环境后调用 `node.Downloads.Start`。`Node.Close` 在关闭 SQLite 前取消调度、等待任务退出。定向媒体导出不包含下载状态或设备密钥。

升级期间须持有应用数据目录锁。`db/.schema-upgrading` 标记未完成的升级。再次打开时先从 `upgrade-backup-pre-migrate` 恢复已验证的整套快照，再重试。`updater.PrepareSafeUpgrade` 以及无升级标记时的 `core.Open` 会自动清理 `upgrade-backup-*` 快照，最多保留 7 份（`updater.DefaultMaxBackups`），并保护刚创建的新快照。调用 `storage.RestoreSnapshot` 前须关闭数据库句柄。发布失败时逆序撤销已完成的重命名，若撤销也失败，保留错误报告中的目录供恢复。

## 扫描、同步与播放

`Node.QueryLibrary` 先按设备、媒体库、可用性、编码、文本和实体筛选，再分页。去重后的结果按更新时间、名称、发行年份或固定随机种子排序。缺少年份的作品排在最后。只有当前页需要完整摘要。`POST /peer/v1/metadata/browse` 按需分批返回作品标识及指定排序字段，或返回一页可搜索的筛选项。服务端取请求与当前浏览授权的交集，空搜索也同样检查。客户端不把这些排序字段写入索引。离线条目缺少元数据时用编号代替名称，年份标为未知。

`watcher.Poll` 要求连续观测到相同的变化后签名。回到基线时重置计数。遍历期间登记或忘记的文件以新操作为准。根目录不可读或缺失不能成为删除依据。受保护的库保持暂停直至手动恢复。整理与同步在本地复用经验证的文件，记录移动日志，跨卷提交失败时保留原件。电脑之间的新同步关系先写入持久化 `sync_requests` 记录。发起方只提供源媒体库，接收方必须明确选择本机目标媒体库，双方节点之后才会获得 `sync` 权限。发出的请求投递失败后会记录 `last_error` 并保持可重试状态，支持通过 `RetrySyncRequest`、`CancelSyncRequest`、对端上线/同步周期自动补发以及 `peer.SyncClient` 多地址故障切换恢复。拉取传输通过暂存 `.part` 与 `.meta` 在中断后断点续传（在发送端首块回填 SHA-256 时保留已下载分片，并在首次同步拉取文件前持久化 `InitialDedupDone`），节流推送接收与发送双向 `TransferProgress` 实时进度并同步任务中心记录，同时提供 `GET /api/v1/sync/progress` 与 `POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/cancel`。

`Store.ApplyPeerUserdataOps` 依次按重看轮次、修订号和设备排序续播位置。历史记录带独立事件 ID，迟到的会话不会回退进度，重复操作不增加日志。`ffmpegbin` 按优先级解析自定义路径、私有托管（`<dataDir>/bin`，按用户请求下载经 SHA-256 校验的 FFmpeg 9.1 归档）、随包目录、`PATH` 及系统包管理器目录中的 FFmpeg/FFprobe（读取最新 Windows 注册表 `Path` 与 macOS Homebrew 前缀），并在 Windows 上隐藏子进程控制台窗口。`peer.ServeLiveStream` 统一管理本地和远程请求的 FFmpeg 子进程，断流时取消进程、关闭管道并等待回收。永久转码并发探测候选 AV1 编码器，采用 `256x256` 合成输入、硬件原生 `nv12` 8-bit 回退和显式码率控制参数（`av1_nvenc` VBR CQ、`av1_amf` CQP），并另行执行质量、完整性及恢复检查。`Node.ExportDiagnosticsBundle` 除数据库与节点计数外，还导出严格路径脱敏的 FFmpeg/FFprobe 状态、AV1 编码器探测结果与失败原因、近期任务及优化任务摘要。

`mediagui` 对任务快照分组、绘制进度和脱敏日志，并计算同步告警与权限。宿主提供本地化文案、颜色、操作和各窗口独立的滚动状态。`androidhost` 提供播放、折叠姿态、扫码和安全存储绑定。应用权限、密钥别名及文件名由宿主保管。

`Host.SystemBrightness` 读取设备亮度百分比。`Host.SetWindowBrightness` 将当前窗口亮度限制在 1–100%，传入负值恢复跟随系统。`ExoPlayerView.SetVolume` 只调节当前播放器的音量增益，范围为 0–100%。两种调节均在 Android 主线程执行。宿主决定何时应用、记忆和复原播放设置。两者都不写入系统设置，也无需额外权限。
