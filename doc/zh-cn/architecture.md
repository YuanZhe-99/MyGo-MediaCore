# 架构

MyGo-MediaCore 提供领域中立的本地媒体库存储、无损增量扫描、路径模板整理、本机回环与双向 TLS 1.3 对等串流、双向媒体库同步、多节点备份、永久 AV1 转码优化以及受控下载服务。命名规范、目录编号匹配、外部元数据适配器、界面本地化、存储命名约定及平台权限均由宿主应用负责。升级过程严格保留既有持久化标识符；设备配对后默认对常规本地媒体库开放串流、委派下载、个人资料同步与桌面 AV1 编码协作授权，而双向文件同步必须经过双方显式绑定确认。

`online/web` 负责隔离来源会话和播放中继，不依赖图形界面。宿主可使用 `mediagui.NewPageRenderer` 和 `mediagui.WebsitePlayer` 接入原生网页内核，详见[在线适配器](online-adapters.md)。

## 宿主配置

进程启动时，须在调用 `core.Open` 或任何读取 `domain.Current` 的逻辑之前，使用完整的 `domain.DomainSpec` 调用一次 `domain.Install`。首次读取会将该策略在当前进程生命周期内冻结为只读状态。哈希前缀（`WorkHashPrefix`、`RootHashPrefix`）、隐藏文件前缀（`Scheme`）、HTTP 扩展头前缀（`HeaderPrefix`）、配对码前缀（`PairPrefix`）、时间轴 JSON 字段名（`VariantKey`）与 8 字节备份包头（`BundleMagic`）在同一宿主的各版本间必须保持不变。只有经宿主识别并规范化的目录编号才会派生确定性 `MediaID`（`identity.MediaIDForCode`）；未匹配的本地作品、版本与媒体文件继续沿用稳定的随机标识符。若未调用 `domain.Install`，`domain.Default` 会将所有文件保持为独立未匹配模式。

同一启动阶段可调用 `fetchcore.InstallCatalog` 注册宿主授权的元数据提供方；默认配置仅启用本地 NFO 与海报伴随文件读取（`fetchcore.LocalSidecarProvider`）。每个 `fetchcore.Engine` 独立维护安全 HTTP 客户端、按域名限流器、系统钥匙串凭据引用与待处理的交互式验证状态，系统凭据服务名由宿主配置决定（`platform.SecretServiceName`）。

[在线适配器](online-adapters.md)由宿主按能力选择。浏览栏目和分类无需输入关键词。目录条目带有标题与来源内标识，选定条目后才解析临时播放源。浏览或检索磁力资源需要单独的用户请求。`online` 不依赖节点、元数据引擎、播放器或下载队列。

`core.Open` 通过 `MyGo-Network/nodeid` 计算并持久化本设备的统一 64 位 `4x4` MyGo `NodeID`，同时完整保留既有 32 位十六进制 `identity.NodeID` 数据库主键与 Ed25519 TLS 1.3 证书指纹钉扎以实现无感升级。它在启动双向 TLS 监听前挂载全部受认证保护的 `/peer/v1/*` 路由，恢复异常中断的任务与文件移动日志，并启动后台文件监听与周期同步协程。连接 `platform.SecretStore` 及移动端的 Android 原生桥接（`androidhost.RegisterNetworkBridge`）后再调用 `node.StartNetwork` 与 `node.Downloads.Start`。`server.NewWithToken` 将 `/api/v1/*`（含 `/api/v1/network/*`）与宿主自定义扩展路由统一置于进程级回环 Bearer 令牌校验之下；跨设备请求一律经过 `peer.Server.HandleAuthenticated`（双向 TLS 1.3 与 Ed25519 证书指纹钉扎，并在每次请求/响应中交换 `HeaderMyGoNodeID` 自动填充与热更新已配对节点的 `mygo_node_id`）及按操作细分的媒体库授权检查。`Node.Close` 依次取消在途任务与后台调度、释放唤醒租约与独立 EasyTier 子进程、等待工作协程与对端连接退出，最后安全关闭三个 SQLite 数据库句柄。

在 `StartNetwork` 之前，`Node.NetworkStatus` 直接读取已保存的配置。已启用的配置在启动前显示为 `inactive`。快照提供平台支持情况和固定版本，安装状态由管理器启动时确认。读取快照不会打开原生库、连接助手或扫描安装目录。

元数据检索受阻时，原任务、作品、指定字段和已规范化的候选结果会保留在内存中。实际站点与验证代次共同决定哪些请求可以续接。复查结果只使用一次，合并前重新读取用户的字段锁。来源链未查完时不会缓存为未命中。详见[验证和重试](user-guide.md#人工验证后继续检索元数据)。

可选的[多人同看](watchparty.md)独立管理监听、临时身份和有序播放指令。每位参与者自行将条目对应到有权使用的来源。加入会话不会授予设备权限，也不会建立目录或个人数据同步关系。重连时只取最新快照，不重放先前的跳转指令。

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

`Node.PairWithIntent` 通过 `Server.PairAndStore` 从提交配对请求到本地写入完成期间跟踪选定的 TLS 证书。此时若反向请求携带该证书且本地尚无配对记录，返回带 `Retry-After` 的 HTTP 503。该请求不会获得访问权限，也不会触发撤销。待提交记录按引用计数，每条返回路径均释放引用。其他未登记证书仍收到 HTTP 403。

`Server.ListenerTCP` 从同一个套接字获取监听端口和 IPv4 回环覆盖情况，`NetworkConfig.LocalListenerFunc` 将其提供给网络仲裁。原生回环转交要求服务注册回执与监听端口一致，且对应代理网络允许转交该端口。即使端口不变，监听范围变化也会使旧判断失效。保留局域网监听，所有入站对端仍须通过双向 TLS 认证。

旧桌面代理完全没有逐网能力字段时，若注册回执端口与当前回环监听一致，可以继续向配对端提供地址提示。单凭提示不能暂停内置网络。明确标为仅出站的网络不提供入站地址。

目录和子路径同时变化时，监听器在每个静默间隔只采样一次该子树。同一批文件系统事件不能单独证明文件已经稳定。

前台恢复与周期同步共用同一个调度循环。每轮维护完成后重新计算一分钟期限，期间收到的多次就绪更新会合并为一次补刷。电源请求使用 `Engine.HasActiveTransfer` 判断实际活动。`ActiveTransfers` 还包含为界面短暂保留的发送记录。

界面隐藏时，设备概览只展示手动配置的地址，不枚举网络接口。已经运行的监听器仍按宿主策略处理获授权的入站请求。只有远端内置网络路径改变时，`NetworkConfig.OnStandalonePeers` 仅通知受影响的设备 ID。`OnStandaloneUpdate` 处理本机端点变化。两类信号分别合并，远端更换端口不会触发向全部配对节点重新广播。

配对邀请与签发时的监听器、宣告设置和设备身份绑定。替换任意一项都会使旧码失效，正在生成二维码的请求也受此约束。常规 Ping 会给最近一分钟已验证的自动 IP 留出 150 毫秒的优先尝试时间，失败后立即尝试其他候选。手填地址优先级保持不变。

### 目录检索与按需远端元数据浏览

`Node.QueryLibrary` 在分页前统一执行设备范围、媒体库浏览授权、本地/远端可用性、视频编码/AV1、全文关键词与实体筛选，并按更新时间、名称、发行年份（未知年份排在末尾）或固定随机种子对去重结果排序，仅对当前可见页加载完整摘要。`POST /peer/v1/metadata/browse` 按需分批返回作品 ID 与指定排序键值，或返回可搜索的实体筛选项分页；服务端对所有请求（含空关键词检索）均与当前浏览授权取交集，客户端不将远端排序键写入 `catalog.db`，缺少缓存元数据的离线条目则自动回退显示目录编号并将年份标为未知。

### 文件稳定监听、根目录保护与双向媒体库同步

`Watcher.Run` 通过 fsnotify 注册目录，在事件平息后对变更路径采样，每小时核对根目录以弥补漏报。`RootsChanged` 通知根目录变更。事件溢出或注册失败时会安排限频修复。只有确切的路径不存在结果或完整且健康的遍历才能作为文件消失的依据。`watcher.Watcher.Poll` 要求连续多次观测到一致的变更签名后才触发增量扫描，一旦目录状态回到基线即重置计数；`scanner` 遍历期间新登记或移除的文件优先于更早的轮询观测。当根目录缺失、不可读、标记文件不匹配或消失文件数触发批量删除阈值（`safefs.CheckRootHealth`）时，媒体库立即进入 `SyncLibraryGuard` 暂停保护，绝不据此删除数据库记录；本机保护不会在重启后自动恢复，必须待人工核实挂载后显式解除。`organize` 与 `peersync` 优先在本地复用摘要一致的既有文件，全程记录可恢复移动日志，并在跨卷提交失败时保留原文件。

桌面节点之间的双向文件同步以持久化 `sync_requests` 绑定请求为起点。发起方指定源媒体库（`Engine.RequestLibrarySync`），接收方必须显式选定本机目标媒体库（`Engine.AcceptSyncRequest`），双方随后才会写入 `sync` 权限。即使接收方已撤回最后一个地址，发起方仍可保留一条待发请求，使用同一请求 ID 重试或取消。投递失败的待发请求会记录 `last_error`，支持通过 `Engine.RetrySyncRequest`、`Engine.CancelSyncRequest`、对端重连与后台同步周期自动补发，以及 `peer.SyncClient` 在第一/二/三梯队端点间的多地址故障切换自动恢复。

### 网络生命周期与监听切换

`OpenWithForeground` 在启动常规循环前设定可见性。进入后台会立即取消常规工作，直到再次进入前台。桌面端按远程访问设置恢复连接。移动端在首次显示、完成配对或路由就绪时，即使关闭入站访问也会主动恢复配对目录。入站访问关闭时仍不监听或发布局域网通告。

`Node.RefreshPairedCatalogs` 复用按设备调度的恢复请求，最多四台并发，分别计时。目录或授权版本更新时，当前页失效，调度器会重新读取清单并有限重试，遵守 `Retry-After`。宿主可分别监听 `RecoveryChanged` 和 `PeerCatalogChanged`，通过 `QueryLibraryPreview` 在远端摘要补全前先显示已有缓存。地址缺失时，同一前台周期内每 30 秒最多触发一次发现。桌面默认使用 `BackgroundPassiveInbound` 保留被动入站服务。采用 `BackgroundSuspend` 时，启动时不可见且空闲的管理器直接挂起，活跃传输保留自己的网络租约。

列表和标签查询按目录归属向在线节点请求缺失的元数据，每批最多 100 个不同的 ID。已成功取得的条目从后续请求中移除。没有目录归属的条目仍可通过已认证的节点补齐。网络管理器退出时会在下一实例启动前释放自己持有的原生绑定。

`Node.SetRemoteAccess` 通过 `endpoints.ListenStoredTCP` 预留套接字，保存实际地址，再由 `Server.ReplaceListener` 发布新监听并退役旧监听。绑定或保存失败时保留原有监听。局域网发现的生命周期归节点管理，发起请求结束后仍有效。发现启动失败时新监听仍可用。关闭远程访问时先停止发现，再限时等待请求结束。`Node.RemoteAccessError` 只报告最近一次切换的失败阶段，不含路径。

`NetworkManager` 协调局域网 mDNS、可选助手和独立 EasyTier。助手可接管重叠网络，单凭断连不能清除已保存的桥接路径。独立实例根据运行状态判断是否就绪。桌面安装租约持续至子进程和 CLI 退出，Android 按管理器和配置区分原生实例。路由变化会使在途探测和拨号失效。关闭时停止接收新任务，取消重试并等待资源释放。宿主回调在管理器锁外执行。转发连接通过 `Server.InjectRawConn` 接受常规 mTLS 校验，拒绝接收的连接会关闭。

`Node.SubscribeChanges` 提供节点内递增的版本号。界面线程合并待处理的变更种类，再读取最新状态。`NetworkChanged` 只从内存更新可见网络信息。`DataChanged` 涵盖持久数据和旧版事件。`Node.Subscribe` 仍接收两类通知。不需要目录统计时使用 `Store.ListPeerBindings`。`Store.PeerPermissions` 批量读取有效授权，无法确认根目录归属时返回错误。

`NetworkOptions.LegacyProbePort` 是可选的旧版 TCP 探测端口。仅当新值为零时才读取已弃用的 `DiscoverPort`。这两个参数均不改变 mDNS 端口或服务实际监听端口。本地邀请被消费、替换或到期时，可通过 `PairingInvite.OnInvalidated` 通知界面。持有完整证书指纹的邀请可在提交配对码前利用两个设备标识恢复地址。提交后不会自动重发。

### 发现记录与端点路由

地址通告和发现视图使用接口与服务快照，不主动查询 DNS 补全名称。显式诊断 `EnrichPeerEndpointsByLocalPTR` 要求正向解析复核。`RefreshDiscovery` 按需发起有界探测。`ResolvePeerEndpoints` 接收空上下文时只读快照，`ResolveAfterFailure` 定向查找未尝试的路径。发现记录将应用实例、设备、证书、地址与网络作为整体保留。`PeerCandidates` 按本机手动、对端手动、自动端点排序。规范化地址与区分大小写的公开 `NetworkID` 共同标识路径，同一路径可以有独立来源。按网络作用域隔离 HTTP 连接池，通过 `WithPeerEndpoint` 将代理选择与 DNS 限定在原管理器内。旧式隐式路由要求只有一个活动管理器且路由无歧义。

自动记录的 `.local` 地址须匹配当前 LAN 服务记录的主机和端口，且归属明确。记录缺失时，该候选不会触发系统 DNS 查询。手填名称仍可正常解析。配对传输按设备、证书和网络代次共享恢复任务，即使最后一个已知地址撤回也可恢复。单次查询限时 3 秒，失败后从 5 秒逐步退避至 60 秒。同一优先级内可优先复用最近成功的自动 IP，最长 1 分钟，显式指定的网络优先。

配对成功后，系统将本机用户手填且已经验证的地址保存为手动覆盖项。发现、邀请和设备 ID 解析得到的地址保留原有选路约束。Ping 只有自动候选时，先在时限内尝试此前可达的最佳 IP，即使上次测量已超过一分钟，也会等待该次尝试失败后再查备用名称。其他 IP 可在 150 毫秒后参与竞速。名称回退仍受同一个总期限约束。RTT 数值相同时不更新已存记录。

桌面隐藏且没有活动传输租约时，节点释放仅用于出站的独立实例。被动监听保留对应实例和退出监视。实例就绪后暂停周期性 CLI 查询，在窗口恢复或传输开始时恢复观察。

`NetworkManager.BridgeProjection` 区分不完整的列表和确认撤回。完整快照可撤销桥接来源，同时保留独立的 LAN 与手填路径。每条已存路径可有多个来源，保留上限按 16 条不同路径计算。节点在关闭存储前等待已取消的请求处理器释放数据库引用。

达到上限时优先保留手动项，剩余名额先覆盖不同网络，再补充其他路径。入站端点和名称变更提交时须核对认证时的配对代次。主动停止监听时，节点向可达对端排队发送 `endpoints` 空数组，撤销本机公告的路径。接收方保留本地手动覆盖、桥接和独立的 LAN 记录。字段缺失、值为 null 或只有无效地址时，保留原有快照。

同一设备上的多个应用实例不能仅凭设备标识合并。`MergeDiscoveredPeers` 选择整条记录，无完整指纹时还区分地址与网络。局域网卡片按套接字查找原始 DNS-SD 记录，核对设备、元数据和应用归属后才采用名称、平台与观测时间。未验证的独立实例使用运行时采样时间。名称和平台只用于展示。

### 配对代次与撤销确认

`Store.BeginPeerSession` 按打开的存储实例和对端获取证书指纹与配对代次。网络操作在提交锁外执行，本地修改通过 `PeerSession.Apply` 提交，最后调用 `Close`。回调内不可再次进入同一配对。即使用同一证书重新配对，也会使旧结果失效。桥接更新还会核对设备映射。并发目录请求共享一次后续刷新。完整快照的各页须与同一清单和摘要相符才能发布。

**撤销确认** — 经过认证的 `POST /peer/v1/unpair` 只作用于其所属配对代次。确认证书无登记时返回 `403`，携带 `error=peer_revoked` 和 `confirmed=true`，查询故障返回 `503`。间接撤销信号必须来自不超过 4096 字节的完整 JSON 拒绝响应，错误码须精确匹配。`ConfirmPeerRevocation` 使用钉扎证书独立探测对端各路径。只有复查得到明确确认且配对代次仍有效时才移除。探测成功、拒绝含义不明、取消或旧版响应缺少确认时均保留信任。旧客户端仍可读取原错误码。显式移除时先删除信任再清理缓存，未重新配对时可重试未完成的清理。

### 传输租约与入站回调

`BeginNetworkTask` 返回上下文、幂等完成函数和准入标志，即使被拒也应延迟调用完成函数。逻辑租约跨管理器切换保留。`Node.Close` 取消任务并等待完成后再关闭存储。进度事件不控制租约。`peersync.Options.BeginTransfer` 覆盖获准的同步操作和授权发送。`Server.RegisterStreamRouteWithTransfer` 在权限和路径校验通过后接收入站播放任务，直至文件关闭或转码进程退出。每次写入单独设置阻塞时限。远程播放使用 `Manager.SetLeaseAcquireFunc`，离线响应在读到末尾、读取失败或关闭时释放租约。 `RegisterStreamRoute` 保留不带回调的调用方式。提供回调时即使拒绝也须返回可调用的完成函数，拒绝或上下文已取消时返回 `503`。

### 同步降级与断点续传

将已绑定媒体库从 `sync` 降级为 `stream` 时会向对端发送双向解绑通知（`GuardActionUnlinked`），离线对端也会在重连后自动收敛。重新配对会通过 `Store.ResetPeerSessionOnPair` 对称清空双方残留的同步权限、游标、请求与挂起项。远端源头的 `paused_warning` 镜像会在重连时与对端实时保护状态对账自愈；路径冲突审核解决或同步恢复正常后会自动清理过期的 `sync_deferred_ops` 与同步异常任务，任务中心亦支持单条移除（`Node.DismissTask`）或批量清除需关注提醒（`Node.ClearAttentionTasks`）。拉取传输依托暂存 `.part` 与 `.meta` 实现断点续传（对快速指纹扫描的文件在首块即回写发送端校验后的 SHA-256，并在首次同步拉取文件前持久化 `InitialDedupDone`），节流推送接收与发送双向 `TransferProgress` 实时进度并联动任务中心，同时开放 `GET /api/v1/sync/progress` 与 `POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/cancel`。

### 个人资料重放、FFmpeg 串流、AV1 优化与诊断导出

播放选源最多同时发出四个请求，共用三秒期限。进度拉取另有 1.2 秒期限。`ReopenPlaybackSession` 跳过进度拉取，保留宿主选定的位置。`Manager.Revoke` 中断单张票据的读取和阻塞写入。`Store.BeginPeerPlayback` 将发送端的取消范围限定在本次配对和相应媒体库内。`ServeLiveStreamHead` 检查授权与可用性，无需启动编码器。

`Store.ApplyPeerUserdataOps` 严格按重看轮次、修订号与设备 ID 排列各版本的续播位置；观看历史携带独立事件 ID，迟到的离线历史不会回退当前播放进度，重复重放相同操作也不会产生多余日志。

`ffmpegbin` 按优先级解析自定义路径、私有托管 `<dataDir>/bin`（桌面端按用户显式请求下载经 SHA-256 校验的 GPL-3.0 FFmpeg 9.1 归档）、随包目录、`PATH` 及系统包管理器目录中的 FFmpeg 与 FFprobe（动态读取最新 Windows 注册表 `Path` 与 macOS/Linux Homebrew 前缀），并在 Windows 上统一隐藏控制台子进程窗口。`peer.ServeLiveStream` 统一托管本机回环与对端串流请求的 FFmpeg 子进程，客户端断开时立即终止进程、关闭管道并回收资源。永久 AV1 优化（`optimizer`）使用 `256x256` 合成帧并发实测硬件与软件编码器，支持硬件原生 8-bit `nv12` 自动回退及显式码率控制参数（`av1_nvenc` VBR CQ、`av1_amf` CQP），在替换原片前独立执行画质（VMAF/SSIM）、流完整性与恢复区备份校验。`Node.ExportDiagnosticsBundle`（`GET /api/v1/diagnostics`）在数据库与端点梯队计数之外，一并导出严格路径脱敏的 FFmpeg/FFprobe 状态、AV1 编码器探测结果与脱敏失败原因、近期任务摘要及优化任务记录。

### 可复用 UI 与 Android 宿主桥接

`mediagui` 负责对任务中心快照分组（`GroupTasks`）、绘制进度条与限高脱敏滚动日志（`ProgressBar`、`TaskLog`）、挂载组合或分离式下载队列与偏好设置（`DownloadPanel`、`DownloadDraft`），以及派生不含本机路径的同步保护提示与有效权限视图（`SyncWarnings`、`EffectiveSyncMode`）；多语言文案、主题配色、交互回调与窗口级滚动状态均由宿主注入。

`androidhost` 封装 Android 原生播放（`ExoPlayerView`）、`MediaCodecList` 硬解探测、Material You 动态色板、Jetpack Window 折叠屏铰链姿态、二维码相机扫描、生物识别认证、Android Keystore 主密钥保护以及 MyGo 网络桥接（`MyGoCertAllowlist`、导出 `${applicationId}.mygo.netid` 的双通道发现与 10 分钟冷却缓存及绑定本地 `selfAndroidId` 的双向最早时间戳获胜共识 `MyGoIdentityProvider`、支持 `Host.CloseBridge` 空闲解绑的生命周期感知 `MyGoBridgeClient` Binder `Os.socketpair` 通道以及由 `androidhost.RegisterNetworkBridge` 接入的 `MyGoNetworkSnapshot` `ConnectivityManager` 链路快照），同时将系统权限声明、密钥别名与存储文件名交由宿主管理。`Host.SystemBrightness` 读取当前设备亮度百分比，`Host.SetWindowBrightness` 将当前 Activity 窗口亮度限制在 1–100%（传负值恢复跟随系统），`ExoPlayerView.SetVolume` 仅调节当前播放器实例 0–100% 的音量增益；两项写入均在 Android 主线程执行，不修改系统全局设置，也无需额外权限。
