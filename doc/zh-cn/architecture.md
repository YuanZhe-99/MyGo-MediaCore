# 架构

MyGo-MediaCore 是一个领域中立的媒体库引擎，支持 Windows、macOS、Linux 与 Android。它负责本地媒体库存储，以不覆盖既有文件的方式扫描和整理媒体，提供本机回环 HTTP API，通过证书钉扎的双向 TLS 1.3 在已配对设备间串流与同步，执行多节点备份和永久 AV1 优化，并以独立子进程方式管理 FFmpeg 与下载引擎。可选包还提供在线适配器契约（`online`）、隔离的网站会话（`online/web`）、多人同看会话（`watchparty`）、可复用的 MyGo 界面面板（`mediagui`）以及 Android 桥接（`androidhost`、`download/transferhost`）。

命名规范、目录编号匹配、元数据提供方、界面本地化、存储约定、凭据服务名、密钥别名与平台权限均由宿主应用负责。持久化标识符在升级前后保持稳定。设备配对后，对端默认在常规本地媒体库上获得串流、委派下载、个人数据同步与桌面 AV1 编码协作授权；双向文件同步则必须经双方显式确认。本文描述当前设计及其不变量；[functions/INDEX.md](functions/INDEX.md) 列出各包的入口，[user-guide.md](user-guide.md) 介绍具体接入步骤。

## 宿主策略与启动

### 领域策略冻结

进程启动时，须在调用 `core.Open` 或任何读取 `domain.Current` 的代码之前，用完整的 `domain.DomainSpec` 调用一次 `domain.Install`。策略不完整时 `Install` 会 panic（`Scheme` 为空或含 `/`、`\`、`.`，缺少哈希、扩展头或配对前缀，`BundleMagic` 不是恰好 8 字节，`VariantKey` 为空，或缺少任一解析回调）；已有策略生效时再次调用同样会 panic。首次读取 `domain.Current` 即在进程生命周期内冻结策略，因此从未调用 `Install` 的进程会使用 `domain.Default`，所有文件均处于独立未匹配模式。解析回调必须支持并发调用。

以下字段会被持久化或出现在网络协议中，同一宿主安装的各个版本之间必须保持不变：哈希前缀（`WorkHashPrefix`、`RootHashPrefix`）、保留名称前缀（`Scheme`，`domain.Hidden` 用它生成下载暂存目录等保留名称）、HTTP 扩展头前缀（`HeaderPrefix`，供 `domain.Header` 使用）、配对前缀（`PairPrefix`）、时间轴 JSON 字段名（`VariantKey`，以及默认为 `timelineProfile` 的 `ProfileKey`）和 8 字节备份包头（`BundleMagic`）。只有经宿主识别并规范化的目录编号才会派生确定性的 `MediaID`（`identity.MediaIDForCode`）；未匹配的本地作品、版本与媒体文件沿用稳定的随机标识符。`platform.SecretServiceName` 由 `DomainSpec.AppID` 派生系统凭据服务名。

### 元数据提供方

在同一启动阶段调用 `fetchcore.InstallCatalog`，注册宿主授权的元数据提供方。未注册时只读取本地 NFO 和伴随图片文件（`fetchcore.LocalSidecarProvider`）。每个 `fetchcore.Engine` 独立持有 HTTP 客户端、按主机限流器、凭据引用和待处理的交互式验证队列，因此不同节点之间不会共享提供方会话。

元数据检索受阻时，原任务、作品、指定字段和已规范化的候选结果会保留在内存中。实际站点与验证代次共同决定哪些请求可以续接。用户完成验证后，`Engine.RecheckInBrowser` 可在同一隔离 HTTPS 会话内重新执行适配器的元数据读取，沿用大小和频率限制。已登记的公开站点和可选 Cookie 站点均支持这种读取方式，只有后者可接收临时 Cookie。实现 `VerifiedProvider` 的适配器可先读取刚刚通过验证的详情页，并按原查询核对条目。只有实际遇到该验证页的请求会收到它的地址，其他待处理条目各自执行原查询。复查失败时保留待处理的作品，后续页面再次要求验证时更新提示中的目标。复查结果只使用一次，合并前重新读取用户的字段锁。提供方链未查完时不会缓存为未命中。详见[验证和重试](user-guide.md#人工验证后继续检索元数据)。

Fetch 只提交本次操作可以修改的字段分歧。存储层在同一写事务中逐字段比对该作品待审核和已处理记录中的候选值。相同的分歧再次出现时保留原决定，任务也不会重复计入新增冲突。定时检索跳过待审核和已审核的作品，手动检索仍可补齐缺失字段。

### 节点生命周期

节点打开期间（包括升级过程中），宿主须一直持有系统级数据目录锁（`platform.LockDataDir`）。`core.Open` 通过 `MyGo-Network/nodeid` 解析并持久化本设备的 64 位 `4x4` 统一节点 ID（MyGo `NodeID`），同时保留既有的 32 位小写十六进制 `identity.NodeID` 数据库主键与 Ed25519 TLS 1.3 证书指纹钉扎。它在启动双向 TLS 监听前挂载全部需认证的 `/peer/v1/*` 路由，恢复中断的任务与文件安全日志，清理旧的升级快照，并启动后台文件监听与同步循环。`core.OpenWithForeground` 功能相同，但会在常规循环启动前先设定窗口可见性。调用 `Node.StartNetwork` 与 `Node.Downloads.Start` 之前，先接入 `platform.SecretStore` 及所需的 Android 原生桥接（`androidhost.RegisterNetworkBridge`）。

在 `StartNetwork` 之前，`Node.NetworkStatus` 直接投影已保存的配置。已启用的配置在启动前显示为 `inactive`，快照同时给出平台支持情况和固定版本。安装状态要等运行中的管理器检查核心后才确认。读取快照不会打开原生库或桥接会话，也不会扫描安装目录。

`Node.Close` 取消在途任务与后台调度，释放唤醒租约和独立 EasyTier 子进程，等待已取消的请求处理器释放数据库引用，排空工作协程与对端连接，最后关闭三个 SQLite 句柄。

## 存储与升级边界

### 三库隔离

`storage.Store` 在 `<dataDir>/db` 下将节点状态物理隔离为三个启用 WAL 模式的 SQLite 数据库：

| 数据库 | 存储内容 | 隔离与安全边界 |
|---|---|---|
| `catalog.db` | 轻量级作品标识与各节点可用性索引 | 可安全用于节点间目录交换；绝不存储标题、封面、简介或文件路径 |
| `media.db` | 媒体库、根目录、作品（含宿主专属的不透明列 `domain_meta_json`）、版本与媒体文件（`unit_kind` / `unit_index`，默认 `feature` / `0`）、字段锁、分层对端端点、同步状态及设备本地的[下载表](downloads.md) | 不透明的 `domain_meta_json` 不输出到公开 API JSON；`WorkFilter.HasFilesOnly` 须显式启用；已配对节点默认对常规本地媒体库（排除 `<dataDir>/cache/offline`）拥有 `stream`、`can_download`、`can_sync_userdata` 与桌面 `can_av1` 授权，第一梯队本机手动覆盖地址（`manual_addresses_json`）与第二/三梯队对端分享或自动发现的端点（`remote_endpoints_json`）分开存储 |
| `userdata.db` | 收藏、评分、按版本记录的播放进度、观看历史、自定义列表与 `userdata_oplog` | 以持久化的作品与版本 ID 关联；在不含个人数据的导出或恢复中被排除或妥善退役 |

对端提供的数据不会以标题、排序字段或路径的形式写入 `catalog.db`；`NodeID`、`LibraryID`、`MediaID`、`EditionID` 与 `FileID` 的持久化语义在每次架构升级中都保持不变。

### 架构迁移与回滚

`storage.Open` 在执行任何迁移前先检查三个库的迁移历史；若某个库的历史比当前程序支持的更新或存在缺口，则拒绝打开。只要已有的非空安装存在待执行迁移，它就先通过 `VACUUM INTO` 在 `<dataDir>/upgrade-backup-pre-migrate` 下生成一致性快照并校验（`PRAGMA integrity_check`），再写入 `db/.schema-upgrading` 标记，然后才修改表结构。快照失败会阻止架构变更。若迁移在同一次打开中失败，系统关闭句柄并立即从快照恢复。若进程在升级中途退出，下次打开时检测到 `db/.schema-upgrading`，会先从已校验的快照回滚全部三个库再重试。标记不是普通文件时，打开操作直接中止。

### 快照、清理与元数据包

应用更新前，`updater.PrepareSafeUpgrade` 将经过校验的三库快照写入 `<dataDir>/upgrade-backup-<fromVersion>`。它与 `core.Open`（不存在 `.schema-upgrading` 标记时）都会清理 `upgrade-backup-*` 目录，最多保留 `updater.DefaultMaxBackups`（`7` 份），并始终保护刚创建的快照。只能在关闭全部数据库句柄后调用 `storage.RestoreSnapshot`；发布失败时按逆序撤销已完成的重命名，撤销仍失败则在错误中保留备用目录路径。

定向元数据包导出（`backup.ExportMetadataBundle`）保留宿主的 `domain_meta_json` 与媒体单元列，但不包含传输队列和设备私钥。恢复（`backup.ImportMetadataBundle`、`backup.RestoreMetadataBundle`）兼容旧版包结构，遵守生效中的字段锁和人工审核过的非空元数据；目标媒体库缺失或导出失败时完整保留原有的一整套数据库，在不含个人数据的恢复中则退役旧的 `userdata.db` 及其 WAL/SHM 旁文件。

## 扫描、监听与整理

`watcher.Watcher.Run` 通过 fsnotify 注册目录，在事件平息后采样变更路径，并每小时核对根目录以弥补漏报的事件。目录与其子路径同时变化时，监听器在每个静默间隔只对该子树采样一次，因此单批文件系统事件不足以证明文件已经写完。`RootsChanged` 通知根目录成员变化；事件溢出或注册失败时会安排限频修复。`watcher.Watcher.Poll` 要求连续多次观测到一致的变更签名才触发增量扫描，根目录一旦回到基线即重置稳定计数。`scanner` 遍历期间登记或移除的文件优先于更早的轮询观测。扫描器会跳过以点开头的名称，包括 `domain.Hidden` 生成的保留目录。

只有确切的“不存在”结果或一次完整且健康的遍历才能作为文件消失的依据。媒体库根目录不可读、缺失或标记不匹配，或消失数量骤增超过批量删除阈值（`safefs.CheckRootHealth`）时，会触发 `SyncLibraryGuard` 暂停保护，绝不据此删除数据库记录。本机保护会一直保持暂停，直到用户显式恢复，重启后也不会自动恢复。

`organize` 与 `peersync` 从不覆盖已有媒体文件（`safefs`）。它们复用哈希一致的本地文件，为每次移动记录日志，使中断的操作在下次打开时得以恢复，并在跨卷提交失败时保留原文件。

## 本机 API 与变更事件

`server.NewWithToken` 将 `/api/v1/*`（含 `/api/v1/network/*` 与 `/api/v1/downloads/*`）和可选的宿主扩展路由统一置于同一个 Bearer 令牌校验之下。未提供运维令牌时，它会生成随机的 256 位令牌；运维人员提供的令牌必须至少包含 32 个可打印且非空白的 ASCII 字符（`server.ErrWeakAPIToken`）。令牌只保存在内存中，不会持久化或写入日志。节点配置关闭远程访问时，`Server.Start` 拒绝绑定非回环地址。

`Node.SubscribeChanges` 按变更种类推送通知，并附带节点内的递增版本号。在界面线程合并待处理的种类后再读取最新状态。`NetworkChanged` 只从内存刷新可见的网络信息，`RecoveryChanged` 表示前台目录恢复活动，`PeerCatalogChanged` 表示对端目录或出站可用性变化，`DataChanged` 涵盖持久数据和未分类的旧版事件。`Node.Subscribe` 仍会收到所有种类。

## 目录浏览与恢复

`Node.QueryLibrary` 在分页前统一应用设备范围、媒体库浏览授权、本地/远端可用性、视频编码/AV1、全文和实体筛选，并按更新时间、标题、发行年份（未知年份排在末尾）或确定性随机种子对去重结果排序。只有当前可见页会加载完整摘要，`Node.QueryLibraryPreview` 可在远端补全前先显示缓存行。`POST /peer/v1/metadata/browse` 按需分批返回媒体 ID 及所请求的排序字段值，或返回可搜索的实体筛选项分页。服务端始终将请求与当前浏览授权取交集（包括空关键词检索），客户端不会把远端排序字段写入 `catalog.db`；元数据不可用时，离线条目回退显示目录编号，年份记为未知。

列表和标签查询按目录归属向在线节点批量请求缺失的元数据，每批最多 100 个不同的 ID。成功取得的 ID 会从后续请求中移除。没有目录归属的条目仍可通过已认证节点补齐。

`Node.RefreshPairedCatalogs` 复用按设备调度的恢复请求，最多四个请求并发，各自计时。目录或授权版本更新时，当前页失效，调度器从新的清单开始有限重试，并遵守 `Retry-After`。快照的各页必须与同一份清单和摘要相符才能发布，并发的目录请求共享一次后续刷新。地址缺失时，同一前台周期内每 30 秒最多触发一次发现。移动端在首次显示、完成配对以及路由就绪时主动发起出站目录恢复，即使关闭了入站访问也是如此。

## 对等协议与网络

### 认证与路由

跨设备操作一律经过 `peer.Server.HandleAuthenticated`：双向 TLS 1.3 加 Ed25519 证书指纹钉扎，并由各处理器按操作检查媒体库授权。每次请求和响应都携带 `peer.HeaderMyGoNodeID()` 头，已配对节点的 `mygo_node_id` 由此自动填充和更新。网络桥接转发来的套接字通过 `Server.InjectRawConn` 接受同样的 mTLS 校验，未通过的连接会被关闭。无论经由哪条路径到达，所有入站对端都必须通过双向 TLS 认证。

未携带客户端证书的请求返回 `403`。证书没有对应的配对记录时，返回 `403` 及包含 `error=peer_revoked` 与 `confirmed=true` 的 JSON 正文，离线对端由此在下一次请求时得知已被解除配对。配对记录查询失败时返回带 `Retry-After` 的 `503`。客户端如何处理该信号，见[撤销确认](#配对代次与撤销确认)规则。

### 端点梯队与发现记录

端点严格按梯队顺序拨号。同一梯队内，最近成功的自动 IP 最多优先 1 分钟，但显式指定的网络优先：

| 梯队 | 来源（`source`） | 存储位置 |
|---|---|---|
| 第一梯队 | `local_manual`：在本机手动输入并验证的地址 | `manual_addresses_json` |
| 第二梯队 | `peer_manual`：对端公布的手动地址 | `remote_endpoints_json` |
| 第三梯队 | `peer_auto`、`lan_discovery`、`bridge`、`local_ptr`：自动、发现或桥接上报的地址 | `remote_endpoints_json` |

自动地址会排除代理 TUN 网卡、容器与虚拟机网桥、RFC 2544 Fake-IP 地址段（`198.18.0.0/15`）、组网 DNS 哨兵地址、链路本地地址、文档示例地址及其他保留地址段。配对时，本机用户手动输入且验证通过的地址保存为第一梯队覆盖项；通过发现、邀请和设备 ID 解析得到的地址则保留原有的选路约束。

地址通告和发现视图只投影网卡与服务快照，不主动查询 DNS 补全。`EnrichPeerEndpointsByLocalPTR` 是需要正向解析复核的显式诊断。`RefreshDiscovery` 按需发起有界探测。`ResolvePeerEndpoints` 收到 nil 上下文时只做被动读取，`ResolveAfterFailure` 则定向查找尚未尝试的路径。一条发现记录将应用 ID、设备 ID、证书、地址与网络作为整体保留。`PeerCandidates` 按本机手动、对端手动、自动端点的顺序排列。规范化地址与区分大小写的公开 `NetworkID` 共同标识一条路径，同一路径可以有多个独立来源。按作用域隔离 HTTP 连接池，并通过 `WithPeerEndpoint` 将代理选择和 DNS 绑定到发起请求的管理器。旧式隐式路由要求只有一个活动管理器且路由无歧义。

自动记录的 `.local` 地址必须匹配一条当前有效、归属明确且主机与端口一致的局域网服务记录；没有这样的记录时，客户端不会为该候选发起系统 DNS 查询。手动输入的名称仍按常规解析。配对传输按设备、证书和网络代次共享恢复任务，即使最后一个已知地址已被撤回也是如此。单次查询限时 3 秒，失败后从 5 秒逐步退避到 60 秒。

自动 Ping 时，此前可达的最佳 IP 会在查询备用名称前获得一次有时限的尝试，即使上次测量已超过一分钟也是如此。最近一分钟内验证过的自动 IP 可领先 150 毫秒，其他 IP 随后参与；一旦失败，备选地址与名称回退会在共享期限内立即放行。手动地址的优先级保持不变。RTT 数值未变时不会改写已存的测量结果。

每条已存路径可以有多个来源，保留上限按 16 条不同路径计算。达到上限时优先保留手动项，剩余名额先覆盖不同网络，再补充其他路径。入站的端点与名称变更须对照认证时记录的配对代次提交。主动停止监听时，节点向可达对端排队发送空的 `endpoints` 数组，撤回本机公布的路径，同时保留对端的本地覆盖项、桥接路由和独立的局域网观测。字段缺失、为 null 或只含无效地址时，保留原有快照。

`NetworkManager.BridgeProjection` 区分不完整的列表与确认的撤回。完整快照可以撤销桥接来源，同时保留独立的局域网与手动路径。

仅凭设备 ID 不能合并不同的应用实例。`MergeDiscoveredPeers` 以整条记录为单位选择，缺少完整指纹时还会按地址和网络区分路径。局域网卡片按套接字查找原始 DNS-SD 观测，核对设备、元数据与应用范围后才采用其名称、平台和观测时间。未经验证的独立实例观测使用运行时采样时间。名称和平台仅作展示提示。

### 网络生命周期与监听切换

`NetworkManager` 协调局域网 mDNS、可选的 App 组网助手和独立 EasyTier。助手快照可以接管重叠的配置，仅凭断连不能清除已保存的桥接路径。独立实例是否就绪取决于观测到的运行状态。桌面安装的租约持续到子进程和 CLI 退出，Android 按管理器和配置跟踪原生实例。路由变化会使在途的探测和拨号失效。关闭时停止接纳新任务、取消重试并等待自有资源释放。宿主回调在管理器锁之外执行。退役的管理器会在下一个管理器启动前释放自己的原生绑定。

可见性决定常规工作。进入隐藏状态会取消常规工作，直到下一个前台周期。桌面端恢复时遵循远程访问设置，关闭入站访问后不监听、也不发布局域网通告。`BackgroundPassiveInbound` 让桌面端保持入站服务可用；采用 `BackgroundSuspend` 时，启动即隐藏且空闲的管理器直接以挂起状态启动。活动传输保留各自的租约。桌面端隐藏且没有传输租约时，会释放仅用于出站的独立实例；被动监听则保留其实例和退出监视，并在就绪后暂停周期性 CLI 观测，直到窗口或传输再次需要。隐藏状态下的设备概览只显示手动配置的地址，不枚举网卡；已运行的监听器仍按宿主策略响应获授权的入站请求。

`Node.SetRemoteAccess` 通过 `endpoints.ListenStoredTCP` 预留套接字，保存实际地址，并在退役旧监听前通过 `Server.ReplaceListener` 发布新监听。绑定或保存失败时保留原有监听。局域网发现由节点管理，生命周期不限于发起它的请求；发现失败时新监听仍保持可用。关闭远程访问时先停止发现，再限时排空请求。`Node.RemoteAccessError` 报告最近一次切换的失败阶段，不含路径。

`Server.ListenerTCP` 报告同一套接字的端口及其 IPv4 回环覆盖情况，`NetworkConfig.LocalListenerFunc` 将这些信息提供给网络仲裁。原生回环转发要求服务注册回执相符，且该端口在对应代理网络上可用。即使端口不变，套接字覆盖范围的变化也会使先前的判断失效，局域网监听保持原样。不提供逐网络能力字段的桌面代理，在注册端口与本机回环监听一致时仍可向已配对节点提供地址提示，但仅凭提示不能暂停独立网络。明确标记为仅出站的网络不提供入站地址。

仅远端独立网络路由变化时，`NetworkConfig.OnStandalonePeers` 只通知受影响的设备 ID；`NetworkConfig.OnStandaloneUpdate` 处理本机端点变化。两类信号分别合并，远端更换端口不会触发向全部已配对节点重新通告。`NetworkOptions.LegacyProbePort` 是可选的 TCP 兼容提示；仅当它为零时才读取已弃用的 `DiscoverPort`，两者都不会改变 mDNS 端口或实际绑定的服务端口。

### 传输租约与入站回调

`Node.BeginNetworkTask` 返回上下文、幂等的完成函数和准入标志。务必延迟调用完成函数，被拒绝时也不例外。逻辑租约在管理器替换后依然有效，`Node.Close` 会取消任务并等待其完成后再关闭存储。进度事件不控制租约。`peersync.Options.BeginTransfer` 覆盖获准的同步工作与授权发送，`download.Host.BeginTransfer` 覆盖下载调度。`Server.RegisterStreamRouteWithTransfer` 在授权与路径校验通过后接纳入站播放，直至文件关闭或转码进程退出；阻塞的写入有逐次写入期限。远程播放使用 `Manager.SetLeaseAcquireFunc`，离线响应的租约在读到末尾、读取失败或关闭时结束。`RegisterStreamRoute` 保留不带回调的 API。提供回调时，即使拒绝也必须返回可调用的完成函数。准入被拒或上下文已取消时返回 `503`。

## 配对、授权与媒体库同步

### 配对与默认授权

每个配对邀请都绑定签发它的监听器、公布设置和设备身份。替换其中任何一项都会使配对码失效，正在生成二维码的请求也不例外；`PairingInvite.OnInvalidated` 会在邀请被使用、替换或过期时通知界面。完全钉扎的邀请可以在提交配对码前利用双方设备标识刷新地址。提交不会被重放。

`Node.PairWithIntent` 通过 `Server.PairAndStore` 从提交到本地写入完成全程跟踪所选的 TLS 证书。在此期间，若携带该证书的反向请求到达而本地尚无配对记录，会收到带 `Retry-After` 的 HTTP 503；它不会获得访问权限，也不能发出撤销信号。待提交条目按引用计数，在每条返回路径上都会释放。与此无关的未登记证书仍收到 HTTP 403。

配对会在每个常规本地媒体库上授予 `stream`、`can_download`、`can_sync_userdata` 与桌面 `can_av1`，内部的 `<dataDir>/cache/offline` 缓存除外。`Store.PeerPermissions` 批量读取有效权限矩阵，无法确认根目录归属时返回错误。不需要目录统计时使用 `Store.ListPeerBindings`。

### 配对代次与撤销确认

`Store.BeginPeerSession` 按打开的存储实例和对端记录证书指纹与配对代次。网络 I/O 在提交锁之外执行，本地修改通过 `PeerSession.Apply` 提交，最后一次应用后调用 `Close`。不要在回调中再次进入同一配对。即使以相同证书重新配对，也会使旧结果失效。桥接更新还会核对设备映射。

**撤销确认** — 经过认证的 `POST /peer/v1/unpair` 只作用于其所属的配对代次，解除配对时会发送给在线对端。未配对的证书收到 `403`，携带 `error=peer_revoked` 与 `confirmed=true`；查询故障返回 `503`。对于间接报告，只有不超过 4096 字节、错误码完全一致的完整 JSON 拒绝响应才表示可能已被撤销。`ConfirmPeerRevocation` 使用钉扎证书独立探测对端的各条路径，只有该次检查明确确认且会话仍为当前代次时才会移除。探测成功、拒绝含义不明、被取消或旧版响应缺少确认时，均保留信任。旧客户端仍可读取该错误码。显式清理先移除信任再删除缓存文件，对端保持未配对状态时可重试未完成的清理。重新配对会通过 `Store.ResetPeerSessionOnPair` 对称重置先前的逐对端同步权限、游标、请求与延迟操作。

### 媒体库同步请求

电脑之间的文件同步以持久化的 `sync_requests` 记录为起点。发起方指定源媒体库（`Engine.RequestLibrarySync`），接收方显式选择本机目标媒体库（`Engine.AcceptSyncRequest`）后，双方才会获得 `sync` 权限。只有桌面节点参与；移动端对端会被以 `ErrMobileSyncUnsupported` 拒绝，改用 `stream`。即使接收方撤回了最后一个地址，发起方仍可排队一条待发请求，使用同一 ID 重试或取消。投递失败的待发请求会记录 `last_error` 并保持可重试：可通过 `Engine.RetrySyncRequest`、`Engine.CancelSyncRequest` 操作，也会在对端重连或后台同步周期中自动重试，`peer.SyncClient` 还会在第一/二/三梯队端点间进行多地址故障切换。

前台恢复与周期同步共用同一个前台调度器。每轮维护完成后重置一分钟期限，期间收到的多次就绪更新只安排一次补充执行。电源请求应使用 `Engine.HasActiveTransfer` 判断；`Engine.ActiveTransfers` 还会返回最近完成的发送记录供界面显示。

### 同步降级与断点续传

将已绑定的媒体库从 `sync` 降级为 `stream` 时会双向通知对端（`GuardActionUnlinked`），离线对端在重连后收敛。来自远端的 `paused_warning` 镜像会在重连时与对端的实时保护状态对账。路径冲突审核解决或同步恢复正常后，会自动清理过期的 `sync_deferred_ops` 与同步异常任务；任务中心的提醒可以单条移除（`Node.DismissTask`）或批量清除（`Node.ClearAttentionTasks`）。

拉取传输借助暂存的 `.part` 与 `.meta` 文件跨中断续传：对快速指纹扫描的文件，在首块即回填发送端校验过的 SHA-256，并在首次拉取文件前持久化 `InitialDedupDone`。经节流的入站与出站 `TransferProgress` 快照与任务中心保持一致，并通过 `GET /api/v1/sync/progress` 和 `POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/cancel` 对外提供。

### 个人数据重放

`Store.ApplyPeerUserdataOps` 按重看轮次、修订号和设备 ID 确定性地排列各版本的续播位置。观看历史使用独立的事件 ID，迟到的会话可以合并而不会回退当前进度；重放未变化的操作也不会追加重复日志行。

## 串流、播放与 AV1 优化

播放选源最多同时发出四个请求，共用三秒期限；进度查询另有 1.2 秒期限。`ReopenPlaybackSession` 跳过进度拉取，保留宿主选定的位置。`Manager.Revoke` 中断单张票据的读取与阻塞写入。`Store.BeginPeerPlayback` 将发送端的取消绑定到当前配对与媒体库。`ServeLiveStreamHead` 检查访问权限与可用性，无需启动编码器。

`peer.WithDirectPlay` 为绑定证书的传输连接、响应头和首个媒体字节合计预留 4 秒。有备用地址时，首个地址最多等待 1 秒。多路径下，上游一次读取停顿 1.5 秒即结束本次响应，之后 10 秒内的新请求优先使用同一梯队中的其他路径。不同响应的字节不会拼接。`Manager.PlaybackProgress` 向本机播放器报告该票据已接收的字节数、读取中断和拒绝访问状态。等待下游写入不计为上游停顿。拒绝访问时停止自动恢复。

远端重封装和转码要求来源设备具备 FFmpeg。实时转码按输出编码和高度上限评估画质，原文件信息保持不变。转码输出的 MP4 分片最长 500 毫秒；无损重封装保留输入关键帧间隔。

`ffmpegbin` 依次在自定义路径、私有托管的 `<dataDir>/bin`（仅在桌面用户显式请求时由 `ffmpegbin.Install` 下载经 SHA-256 校验的固定版本 GPL-3.0 FFmpeg 9.1 归档）、应用包目录、`PATH` 和系统包管理器前缀（实时读取 Windows 注册表 `Path` 项以及 macOS/Linux Homebrew 路径）中查找 FFmpeg 与 FFprobe，并在 Windows 上隐藏控制台窗口。`peer.ServeLiveStream` 统一托管本机回环与对端请求的 FFmpeg 子进程，客户端断开时终止进程、关闭管道并等待退出。

永久 AV1 优化（`optimizer`）以 `256x256` 合成输入并发探测候选的硬件与软件编码器，支持硬件原生 8-bit `nv12` 回退，并使用显式码率控制参数（`av1_nvenc` VBR CQ、`av1_amf` CQP）。替换文件前，它会执行画质（VMAF/SSIM）、流完整性与恢复区保留检查。拥有 `can_av1` 的已配对桌面对端可以作为远程 mTLS 编码节点（`optimizer.MountWorkerRoutesWithOptions`）。

`Node.ExportDiagnosticsBundle`（`GET /api/v1/diagnostics`）导出数据库与端点梯队计数，以及严格去除路径的 FFmpeg/FFprobe 可用性、AV1 编码器探测能力与脱敏后的失败原因、近期任务和近期优化任务。日志、诊断与通知都会去除文件系统路径和密钥。

## 委派下载

`core.DownloadService`（`Node.Downloads`）运行 `download` 调度器，可使用私有托管的 `aria2c` RPC、外部 `aria2c` RPC 端点或直接 HTTP/HTTPS。在桌面端，`download.Install` 仅在用户显式请求时获取固定版本的 `aria2` 归档，并校验其 SHA-256 摘要与可执行文件架构；Android 则随包附带 `libaria2c.so`。已配对对端通过 `/peer/v1/downloads/` 只能提交目标媒体库 ID、幂等的客户端请求 ID 和单个传输来源，绝不能提交文件路径、可执行文件名、引擎参数或 RPC 密钥。发出的委派在 `download_outbox` 中加密保存，直到对方确认。中断的传输只会在调度器创建并经 `.owner` 校验的暂存目录（`domain.Hidden("staging")`）中续传，导入时从不覆盖已有文件。凭据保存在 `platform.SecretStore` 中。[下载](downloads.md)详述协议、暂存、引擎隔离与 Android 构建。

## 在线适配器与网站会话

宿主按能力选择[在线适配器](online-adapters.md)。浏览频道或分类无需输入检索词。每个目录条目带有标题和来源内引用，选定后才解析播放地址。浏览或检索磁力候选需要单独的用户请求，选中的磁力链接在调度前须经过下载审核（`Center.ReviewMagnets`、`Center.ConfirmMagnet`）。`online` 不附带任何提供方，也不依赖节点、元数据引擎、播放器或下载队列。

`online/web` 在不依赖图形界面的前提下隔离网站会话与播放中继。它不内置任何来源：宿主为每个稳定的来源标识提供一份 `web.Site` 策略，`web.New` 复制该策略但不会建立会话。直接请求只接受公网 HTTPS 目标；`Client.SetDomain` 会撤销旧的请求、Cookie、已学习的路径和游标；封面与媒体流不携带页面 Cookie。`Client.ServeStream` 通过临时回环地址中继直链媒体和受支持的未加密播放列表，并检查每个目标。

`mediagui.NewPageRenderer` 在系统浏览器内核中渲染文档，每个页面使用全新的不受信任会话；页面无法调用应用方法，也不能打开弹窗。`mediagui.WebsitePlayer` 承载一个只能在界面线程使用的不受信任视图，让网站播放器保持原位；没有可用的隔离内核时，转交系统浏览器打开。Windows 使用 WebView2，macOS 使用 WKWebView，Linux 使用可选的 WebKitGTK 6.0，Android 使用 `androidhost.SiteView` WebView，它拥有独立的一次性配置且不暴露 JavaScript 桥；内核要求见[平台说明](platform-notes.md)。具体网站、选择器、品牌与偏好设置均保留在宿主中。

## 多人同看会话

可选的[多人同看](watchparty.md)包不依赖媒体库、配对或个人数据。只有调用 `watchparty.Listen` 的宿主才会打开监听，该监听持有临时的 TLS 1.3 身份并为控制事件排序。邀请只能使用一次，并在五分钟内过期；每个被接受的成员都绑定一张全新的内存客户端证书。每位参与者自行将条目对应到自己有权使用的来源；加入会话不授予任何对端权限，也不建立目录或个人数据关系。重连时获取最新快照，不会重放旧的跳转指令。

## 可复用界面与移动端桥接

`mediagui` 对任务中心快照分组（`GroupTasks`），绘制进度条和去除路径的可滚动日志（`ProgressBar`、`TaskLog`），挂载组合式或分离式的下载队列与偏好设置（`DownloadPanel`、`DownloadDraft`），派生不含路径的同步提示与有效媒体库权限（`SyncWarnings`、`EffectiveSyncMode`），并承载网站视图（`WebsitePlayer`、`SiteVerification`）。本地化文案、主题配色、交互操作与窗口所属的滚动注册表均由宿主提供。

`androidhost` 桥接 Android 播放（`ExoPlayerView`）、隔离网站视图（`NewSiteView`）、`MediaCodecList` 硬件解码探测、Material You 色板、Jetpack Window 折叠屏铰链姿态、二维码扫描、生物识别提示、Keystore 主密钥封装以及 MyGo 网络集成：`MyGoCertAllowlist`；导出的 `${applicationId}.mygo.netid` `MyGoIdentityProvider`，支持双通道同级应用发现、10 分钟对账冷却缓存，以及绑定 `selfAndroidId` 的双向“最早时间戳优先”共识；具备生命周期感知、通过 Binder 传递 `Os.socketpair` 文件描述符并以 `Host.CloseBridge` 空闲解绑的 `MyGoBridgeClient`；以及经 `androidhost.RegisterNetworkBridge` 接入的 `MyGoNetworkSnapshot` `ConnectivityManager` 链路快照。应用权限、密钥别名与文件名仍由宿主负责。`Host.SystemBrightness` 以百分比读取设备亮度，`Host.SetWindowBrightness` 将当前 Activity 的亮度限定在 1–100%（传负值则跟随系统），`ExoPlayerView.SetVolume` 只调节该播放器实例 0–100% 的增益。两项写入都在 Android 主线程执行，不修改系统全局设置，也不申请额外权限。

`download/transferhost` 提供随包的 `aria2c` 可执行文件、Wi-Fi 状态、数据同步服务超时、前台传输通知以及存储访问框架归档（`Host.ChooseTree`、`Host.Archive`）。Android 随包附带 16 KB 对齐的 `libaria2c.so` 与 `libeasytier_ffi.so`（EasyTier `v2.7.2`，以 `no_tun` 模式加载）；桌面端严格以独立子进程运行 FFmpeg/FFprobe、aria2 和可选的独立 EasyTier。许可证边界见[第三方组件](third-party.md)。
