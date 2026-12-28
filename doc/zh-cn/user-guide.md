# 用户与接入指南

本指南面向接入 `github.com/YuanZhe-99/MyGo-MediaCore` 的宿主应用开发者与无头节点运维人员，依次介绍模块安装与进程策略初始化、本地媒体库扫描与无损整理、本机回环 API 与串流播放、私有托管 FFmpeg 与永久 AV1 转码优化、双向 TLS 1.3 设备配对与双向媒体库同步、下载与可复用 UI 面板挂载，以及 Android 原生服务桥接与安全升级诊断。

`online/web` 负责隔离来源会话和播放中继，不依赖图形界面。宿主可使用 `mediagui.NewPageRenderer`、`mediagui.WebsitePlayer` 以及 Android 的 `mediagui.NewSiteVerification` 接入原生网页内核，详见[在线适配器](online-adapters.md)。

## 1. 安装与宿主初始化

在 Go `1.27.5+` 项目中引入当前发行版本：

```bash
go get github.com/YuanZhe-99/MyGo-MediaCore@v0.6.0
```

所有嵌入 `MyGo-MediaCore` 的进程均须遵循固定的四步启动顺序，以确保各类持久化标识符、三套 SQLite 数据库与对等监听端口的一致性：

1. **冻结进程策略（`domain.Install`）**：在调用 `core.Open` 或任何读取 `domain.Current()` 的代码之前，先调用一次 `domain.Install(spec)`。对已有数据目录更改 `WorkHashPrefix`、`RootHashPrefix`、`Scheme`、`PairPrefix` 或 `BundleMagic` 会导致确定性 ID 分裂，或无法识别既有根目录标记与备份包。若宿主需要接入外部元数据适配器，应在同一初始化阶段调用 `fetchcore.InstallCatalog(catalog)`；模块默认仅启用本地 NFO 与海报伴随文件读取。
2. **获取数据目录排他锁（`platform.LockDataDir`）**：防止桌面图形界面进程与 `--headless` 守护进程同时打开同一组 SQLite WAL 文件或争用对等端口。
3. **打开核心节点（`core.Open`）**：加载或创建 `node.json`，校验并自动回滚上次未完成的数据库迁移（`db/.schema-upgrading`），打开 `catalog.db`、`media.db` 与 `userdata.db`，清理异常中断的残留任务与文件移动日志，按上限 `updater.DefaultMaxBackups`（`7` 份）自动清理旧 `upgrade-backup-*` 快照，并按配置启动文件监听与对等网络服务。
4. **连接系统凭据存储、启动组网服务并启动下载服务**：通过 `node.SetSecretStore(&secrets)` 注入 `platform.NewSecretStore("")`，在 Android 原生桥接（如有）注册完成后调用 `node.StartNetwork(core.NetworkOptions{})`，并在凭据就绪后调用 `node.Downloads.Start`。

应用启动时若不可见，使用 `core.OpenWithForeground(ctx, dir, clock, false)`。`core.Open` 默认按前台运行，适用于无界面节点。可见性变化时调用 `node.SetForeground`。若设置 `NetworkOptions.InitialForeground`，应保持一致。常规任务使用 `RunBackgroundWork`，或调用 `BackgroundWorkContext` 并在返回时执行取消函数。`RunNodeTask` 跟踪生命周期任务直至关机。回调须响应取消，不得等待 `Close`。

```go
spec := domain.Default()
spec.Name = "Media Host"
spec.DataName = "Media-Host"
spec.AppID = "org.example.mediahost"
domain.Install(spec)

unlock, err := platform.LockDataDir(dataDir)
if err != nil {
	return err
}
defer unlock()

node, err := core.Open(ctx, dataDir, nil)
if err != nil {
	return err
}
defer node.Close()

secrets := platform.NewSecretStore("")
node.SetSecretStore(&secrets)
if err := node.StartNetwork(core.NetworkOptions{}); err != nil {
	return err
}
if err := node.Downloads.Start(ctx, "Downloads", func() (string, string) {
	return "Transfers active", "Running background transfers"
}); err != nil {
	return err
}
```

### 桌面端用户态登录自启

桌面宿主可通过 `platform.BuildAutostartSpec` 与 `platform.ApplyAutostart` 在无需管理员提权的前提下配置用户登录自启（Windows 写入 `HKCU\Software\Microsoft\Windows\CurrentVersion\Run`，macOS 写入 `~/Library/LaunchAgents/<LaunchLabel>.plist`，Linux 写入 `~/.config/autostart/<DesktopFile>`）。自启参数固定附加 `platform.LoginLaunchArg`（`--mygo-opened-at-login`），以便宿主静默驻留系统托盘或菜单栏并继续持有单实例数据目录锁。

需要在宿主提供在线栏目、分类目录、检索、播放或资源复核时，请阅读[在线适配器指南](online-adapters.md)。每项能力均可独立选用。运行 `go test ./online` 即可试用离线示例，无需配置任何来源。

## 2. 本地媒体库管理、增量扫描与无损整理

### 创建并扫描媒体库

将一个或多个本地磁盘目录或已挂载的 NAS 共享目录注册为媒体库，并执行增量扫描：

```go
lib, err := node.CreateLibrary(ctx, core.CreateLibraryInput{
	Name:         "Main Archive",
	Roots:        []string{"/srv/media/archive"},
	PathTemplate: organize.DefaultTemplate,
})
if err != nil {
	return err
}

report, err := node.ScanLibrary(ctx, lib.LibraryID)
if err != nil {
	return err
}
_ = report
```

- **无损增量扫描（`scanner`）**：按宿主规则提取规范化目录编号（`domain.DomainSpec.Parse`）、容器/编码/分辨率技术参数（`probe`）、Kodi 兼容 `<movie>` XML 伴随文件（`nfo`）与同目录海报图片，绝不擅自移动或重命名用户文件。
- **文件监听** — `watcher` 接收 fsnotify 目录事件，连续采样确认文件稳定后再安排增量扫描。每小时核对一次，弥补无事件挂载点的漏报。应用隐藏时取消常规监听，恢复前台后可重新核对。
- **根目录健康检查与批量消失保护（`safefs.CheckRootHealth`）**：每个已初始化根目录都保存隐藏标记文件（`domain.Hidden("root-id")`）。一旦外置硬盘或网络共享掉线、标记不匹配、目录不可读或文件消失比例触发阈值，该库立即进入 `SyncLibraryGuard` 暂停保护状态，停止扫描、下载入库与节点同步，绝不将掉线误判为删除。本机保护不会在重启时自动解除；确认挂载恢复后请显式调用 `node.ResumeLibrarySync`。

### 预览式模板整理与整批撤销

`organize` 按路径模板（默认 `{Year}/{Studio}/{Code} - {Title}/{Code}.{Ext}`）执行安全的目录归整，并在全流程禁止覆盖任何既有目标文件：

1. 调用 `organize.PlanLibrary`（或 `POST /api/v1/organize/plan`）生成 Dry Run 预览方案 `organize.Plan`，核查待移动主文件、字幕/NFO/海报伴随文件及跳过原因。
2. 调用 `organize.ApplyPlanWithProgress`（或 `POST /api/v1/organize/apply`）执行整理：同卷移动采用系统级原子防覆盖重命名；跨卷移动先暂存拷贝并完成 SHA-256 校验与移动日志落盘，提交成功后才移除原路径。
3. 需要回退时，调用 `organize.UndoBatch`（或 `POST /api/v1/organize/batches/{batchID}/undo`）即可一键撤销整批移动。

### 人工验证后继续检索元数据

保持原检索请求连接。任务处理完其他可执行的作品后，会以 `verification_required` 状态等待。通过另一个已认证的连接调用 `GET /api/v1/sources/challenges`，查看各站点受影响的作品数、任务标识、验证代次和最近的重试结果。连通性检查无法证明原条目已可访问。

如果已登记的 HTTPS 站点支持 Cookie 授权，登录失效时原检索也会保留，`lastError` 显示 `waiting_auth`。通过该站登记的入口登录后，复查原条目。缺少配置或 API 密钥失效时，请在来源设置中更新凭据，此时不会开启 Cookie 会话。

用户完成站点提供的验证后，将所见的 `generation` 提交到 `POST /api/v1/sources/challenges/{siteID}/resolve`。只有注册为 `SiteAuthOptionalCookie` 的站点允许附带临时 `cookie`。`DoMetadataGET` 仅在本次复查时将其发往登记的 HTTPS 同源地址，不会改动已保存的凭据。原请求匹配成功或明确未命中后，即可完成这次查询。失败后刷新列表可获取新的验证代次，并通过 `lastError` 区分验证、登录、限流、访问受限、网络或解析问题。调用 `.../skip` 可跳过该站，也可以取消单个任务。手动暂停仍然有效。若等待 30 分钟仍无作品可继续处理（`verification_expired`），或重启后发现验证已中断（`verification_interrupted`），请重新检索未完成的作品。

`ChainProvider` 默认在首次匹配后停止。宿主可通过 `MergeMember` 合并部分匹配结果，用 `Catalog.NeedsMore` 判断哪些缺失字段值得等待。指定字段刷新按原请求的字段处理。引擎在等待期间保留其他来源的有效结果，恢复时重新检查字段锁和人工审核状态，使用原批次标识一次合并。来源链未完成时不会缓存为未命中。引擎会忽略旧缓存中无法确认的组级未命中记录，已成功匹配的缓存仍可使用。

## 3. 本机回环 API 服务、检索筛选与串流播放

### 本机 HTTP 与 SSE 服务（`server`）

桌面外壳与无头/容器节点通过 `server.New`（自动生成 256 位随机令牌）或 `server.NewWithToken`（传入不少于 32 个可打印 ASCII 字符的自定义令牌，且仅保存在内存中）对外提供 `/api/v1/*` 接口。宿主可将扩展路由挂载到同一套 Bearer 令牌与回环访问边界之下：

```go
api, err := server.NewWithToken(node, "", func(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/v1/host/ping", func(w http.ResponseWriter, _ *http.Request) {
		server.WriteJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})
})
if err != nil {
	return err
}
if err := api.Start("127.0.0.1:0"); err != nil {
	return err
}
// Pass api.Addr() and "Authorization: Bearer " + api.Token() to trusted local callers.
```

在未显式开启远程访问（默认关闭）时，`server.Server` 会拒绝绑定任何非回环网卡地址。

### 分页检索与播放会话建立

`node.QueryLibrary` 在分页前统一合并设备范围、浏览授权、本地/远端可用性、视频编码/AV1 筛选、关键词搜索、实体筛选项（`node.LibraryFacets`）与排序方式（更新时间、名称、发行年份或固定种子随机翻页）：

```go
page, err := node.QueryLibrary(ctx, core.LibraryQuery{
	PlayableOnly: true,
	Sort:         "updated",
	Descending:   true,
	Page:         1,
	PageSize:     50,
})
```

发起播放时，`resolver.ResolveCandidatesWithCaps` 会结合客户端能力 `resolver.ClientCaps`（AV1/HEVC/H.264 硬解支持、容器兼容性及服务端转码能力）对本机与已授权对端文件排序，再由 `node.OpenPlaybackSession` 签发基于 `streaming.Manager` 的临时回环播放票据。可使用 HTTP `Range` 直接播放，也可按需通过 FFmpeg 实时重封装或转码。客户端断流时会立即回收子进程，源文件保持不变。

`node.ResolvePlaybackSourcesWithCaps` 最多并发查询四个来源，整轮共用三秒时限。`node.OpenPlaybackSession` 另用 1.2 秒刷新续播进度，优先查询选定的来源。即使是优先采用的历史记录，只要来自另一版本，`node.ResolveEditionProgress` 也会核对时间轴是否兼容。播放位置已明确时，`node.ReopenPlaybackSession` 跳过进度查询，按相同方式准备播放。

每个播放器分别保管自己的票据，切换或关闭时调用 `node.StreamManager().Revoke(ticketID)`，中止关联的读取和阻塞的写入。解除配对或移除媒体库也会在发送端中止相关响应。

重封装和实时转码的 `HEAD` 预检会核对授权、文件访问和 FFmpeg 可用性，无需启动进程。`GET` 才会生成媒体流。`startMs` 指定输入定位时间，无损重封装从源文件的关键帧开始，可能重播前一关键帧至目标位置的片段。重新编码支持定位到两个关键帧之间。断流后重新发起经过授权的请求，避免拼接未经核实的不同文件版本。

### 独立用户同看

不同用户之间的播放协调见[多人同看](watchparty.md)。请分别邀请每位参与者，让他们在本端选择有权播放的来源，确认时间线兼容后再提供跟随跳转选项。将 FFmpeg 加入 `PATH` 后，运行 `go run ./watchparty/cmd/demo` 可体验三进程示例。仅调用 `core.Open` 不会开启同看会话或监听端口。

## 4. 私有托管 FFmpeg 与永久 AV1 转码优化

### FFmpeg 查找优先级与一键私有托管安装

`ffmpegbin` 按以下固定顺序查找并校验 `ffmpeg` 与 `ffprobe`：

| 优先级 | 来源标识（`ProbeReport.FFmpegSource`） | 解析位置 |
|---|---|---|
| 1 | `custom` | 通过 `node.SetFFmpegPath` 持久化的用户自定义可执行文件路径 |
| 2 | `managed` | 通过 `node.InstallManagedFFmpeg` 安装到节点私有目录 `<dataDir>/bin` 的托管运行时 |
| 3 | `bundled` | 宿主可执行文件同级目录 |
| 4 | `path` | 当前进程 `PATH`（在 Windows 上同步读取最新注册表 `HKCU`/`HKLM` `Path`） |
| 5 | `system` | Windows 上的 WinGet / Scoop / Chocolatey 目录；macOS 与 Linux 上的 `/opt/homebrew/bin`、`/usr/local/bin`、`/usr/bin`、`/opt/local/bin` |

在 Windows、macOS 或 Linux（`amd64` / `arm64`）上按需下载安装或移除经 SHA-256 摘要校验的 GPL-3.0 FFmpeg 9.1 私有运行时：

- **Go 接口**：`node.InstallManagedFFmpeg(ctx, onProgress)` / `node.RemoveManagedFFmpeg(ctx)`
- **本机 HTTP 接口**：`POST /api/v1/optimizer/ffmpeg/install` / `DELETE /api/v1/optimizer/ffmpeg`

`RemoveManagedFFmpeg` 仅清理节点私有 `<dataDir>/bin` 下的托管文件，绝不触碰自定义路径或系统全局安装的 FFmpeg。

### 编码器并发探测与永久 AV1 优化流水线

调用 `node.ProbeAV1Encoders(ctx)`（或强制重测 `ProbeAV1EncodersForce`）可使用 `256x256` 合成测试帧并发实测候选硬件与软件编码器（`av1_nvenc`、`av1_qsv`、`av1_amf`、`libsvtav1`、`libaom-av1`，当硬件不支持 10-bit `p010le` 时自动回退验证 8-bit `nv12`），同时检测 `libvmaf` 与 `ssim` 滤镜可用性。

永久 AV1 优化（`optimizer`）与播放期实时转码严格分离：
- 先执行采样试编码与全片体积节省率、时长/音轨完整性及 VMAF/SSIM 画质门禁校验，达标后才替换入库。
- 替换下来的原片安全移入媒体库恢复区（`storage.OptimizerRecovery`），在保留期内随时可通过 `optimizer.RestoreOriginal` 一键还原。
- 支持通过双向 TLS 将转码任务分发给已配对且具备可用 AV1 编码器的桌面端节点协同处理。

## 5. 设备配对、对等同步与多节点备份

### 双向 TLS 1.3 设备配对与统一 `4x4` MyGo `NodeID`

调用 `node.SetRemoteAccess(ctx, true, config.DefaultPeerListenAddr)` 启用动态 TCP 端口，传入空地址则复用已保存的偏好。节点打开或切换监听后读取 `node.RemoteAccessError()`，也可查看 `GET /api/v1/status` 的 `remoteAccessError`（为空时省略）。空字符串表示未记录失败。`bind` 和 `persist` 失败保留原监听，`discovery` 失败仍可直连，`stop` 表示关闭出错。排除原因后重试。32 位十六进制应用 `NodeID` 和钉扎证书标识配对，16 位十六进制共享设备标识（`node.MyGoNodeIDFormatted()`）可能对应多个应用实例。

1. 在设备 A 上调用 `invite, err := node.CreatePairingInvite(ctx)`（或 `POST /api/v1/peers/invite`），生成的配对 URI 携带一次性邀请码、钉扎指纹、排序端点及可选的 `mg=` MyGo `NodeID`，并严格控制在 `<= 340` 字节二维码预算内。
2. 在设备 B 上将完整邀请传给 `node.PairWithPeer`，保留其中的身份约束。也支持手动地址、URL 和格式化设备标识。`PairWithPeerAddrs` 接收地址列表和预期指纹。
3. 从发现卡片配对时，调用 `card.PairingIntent()` 保留旧版指纹提示。从 JSON 构造 `peer.PairingIntent` 时，从同一条观测复制 `source`、`nodeId`、`mygoNodeId`、`certSha256` 和 `networkId`，将 `peerAddr` 放入 `addresses`。局域网（`lan`）的网络标识留空，`assistant` 和 `easytier` 必须提供共享网络标识。用 `node.PreviewPairing` 预览单个地址，无需配对码。预览可补全缺失或仅含 16 位十六进制的证书提示。与对端核实应用标识及完整 SHA-256 指纹。编辑目标后须丢弃预览结果。
4. 使用 `node.PairWithIntent` 提交已确认的配对意图和配对码。只有只读探测会并发竞争，配对码在选中的 TLS 连接上仅提交一次，全程共用 `peer.PairingTimeout` 时限。身份不符时重新选择。提交失败时先检查配对状态，再决定是否申请新邀请。

`POST /api/v1/peers/pair` 接受旧式地址字段或 `intent`，两者互斥。预览时发送 `intent` 和 `preview=true`，省略 `code`。提交时发送返回的 `intent` 与 `code`，省略顶层地址和指纹字段。手动输入和旧邀请可省略身份字段。发现卡片在提交时必须提供应用标识与完整指纹。

### 三梯队端点选路与组网域名自动识别

`PUT /api/v1/peers/{nodeID}/addresses` 只接受一个列表。`manualAddresses` 或 `addresses` 默认仅更新本机手动地址，空列表清空这些地址。只有同时提供 `addresses` 和 `replaceAll=true` 才替换所有路径。结构化端点须保留 `networkId`，它标识共享网络，与本机配置标识无关。地址过滤会排除代理接口、容器网桥、蜂窝适配器、合成地址与裸 DNS 域。

| 梯队 | 地址来源 | 选路与更新行为 |
|---|---|---|
| **第一梯队（Tier 1）** | 本机手动覆盖地址（`node.SetPeerManualAddresses` / `PUT /api/v1/peers/{nodeID}/addresses`） | 在本机拥有最高拨号优先级，重新配对时自动保留 |
| **第二梯队（Tier 2）** | 对端主动通告的手动地址（`node.SetPeerAdvertiseAddrs`） | 对端修改对外地址时通过 `POST /peer/v1/device/endpoints` 实时推送 |
| **第三梯队（Tier 3）** | 自动发现的局域网和覆盖网络路径 | `node.RefreshLocalEndpoints`（`POST /api/v1/peers/endpoints/refresh`）刷新本机通告。主动发现对端使用 `node.RefreshDiscovery`。 |

### 异地组网：应用网络助手与内置独立 EasyTier

调用 `node.StartNetwork(opts)` 后，通过 `node.NetworkStatus()`（`GET /api/v1/network/status`）和 `node.ListPeers().Discovered` 显示被动快照。读取卡片不会发起 DNS 探测或更新观测时间。前台显式刷新时调用 `node.RefreshDiscovery(ctx)`。应用隐藏时立即取消常规工作，获准传输可独立唤醒网络资源。

Android 在首次显示、回到前台和网络路径就绪时会自动连接已配对的电脑，即使已关闭入站访问也能连接。其他宿主嵌入移动客户端时可设置 `NetworkOptions.MobileClient`。下拉刷新调用 `node.RefreshPairedCatalogs(ctx)`，复用正在进行的请求，可缩短本机退避时间，并遵守对端返回的 `Retry-After`。订阅 `RecoveryChanged` 后可通过 `node.CatalogRecovery()` 读取内存中的进度。收到 `PeerCatalogChanged` 时刷新可见页面和授权。`node.QueryLibraryPreview` 可在请求缺失的摘要前先返回本机和缓存条目。切换页面时应取消页面上下文，丢弃迟到的结果。

- **应用网络助手** — `node.SetUseAppAssistant`（`PUT /api/v1/network/assistant`）控制实际监听端口注册、共享网络发现和用户态 SOCKS5 路由。转发入站连接仍须通过 mTLS 认证。局域网直连和独立覆盖网络路径可同时使用。
- **内置独立 `no_tun` EasyTier（`node.UpsertEasyTierProfile`、`SetEasyTierProfileEnabled`、`DeleteEasyTierProfile`、`/api/v1/network/easytier/profiles`）**：通过 `peerdisc.FormatMeshHostname` 将 `(service, mygoNodeID, dynamicPort)` 编码进组网主机名。在 Windows、macOS 与 Linux（含无头 NAS）上，启用配置后经 `MyGo-Network/etcores` 按需下载并校验 `easytier-core v2.7.2`，以无特权 `--no-tun` 模式启动临时 `127.0.0.1` SOCKS5 代理与 `--tcp-whitelist` 转发，并通过 `ET_NETWORK_SECRET` 环境变量隔离密钥；在 Android 上，直接通过 `dlopen` 进程内运行随包内置的 16 KB 页对齐 `libeasytier_ffi.so`（`v2.7.2`，由 `tools/build_android_easytier.sh` 构建），启用 `no_tun = true`、`use_smoltcp = true`、临时回环 `socks5_proxy` 与 `tcp_whitelist` 入站转发，全程不占用系统 `VpnService`（`EasyTierCoreStatus.Bundled = true`）。全平台只写密钥均存于系统 `SecretStore` 或独立 `0600` 私有文件（绝不写入 `node.json` 或 SQLite）。重叠的配置可由助手接管，断连防抖后恢复。

### 配对默认授权与双向文件同步边界

| 能力项 | 配对后是否默认开启 | 作用范围与规则 |
|---|---|---|
| 远端目录浏览、直连播放与实时转码串流（`stream`） | 是 | 覆盖所有常规本地媒体库（自动排除内部离线缓存 `<dataDir>/cache/offline`） |
| 远端委派下载投递（`can_download`） | 是 | 覆盖常规本地媒体库；处于暂停保护的库返回 HTTP `423` 拒绝写入 |
| 个人资料操作日志同步（`can_sync_userdata`） | 是 | 双向同步收藏、评分、观看历史与按版本隔离的续播进度 |
| 桌面端远端 AV1 编码协作（`can_av1`） | 是（桌面节点） | 临时工作目录隔离在 `<dataDir>/cache/av1-worker` |
| 双向文件同步（`sync`） | **否 — 须经双方显式绑定同意** | 仅限桌面节点之间；发起方调用 `node.RequestPeerLibrarySync`，接收方必须通过 `node.AcceptSyncLibraryRequest` 显式选定本机目标媒体库 |

配对生命周期与双向同步一致性保障：
- **断点续传与双向实时进度**：拉取大文件时通过 `.part` 与 `.meta` 分片断点续传，经 `node.SyncProgress()`（`GET /api/v1/sync/progress`）输出收发双向实时吞吐与进度，并支持按 `(libraryID, peerID)` 调用 `node.CancelPeerLibrarySync`（`POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/cancel`）取消当前传输。
- **绑定请求重试与取消**：对端离线导致绑定请求投递失败时会记录 `last_error`，既会在重连或同步周期自动补发，也可手动调用 `node.RetrySyncLibraryRequest` 或 `node.CancelSyncLibraryRequest`。
- **解绑与移除配对** — `node.UnlinkPeerLibrary` 和 `node.DowngradePeerAllSyncToStream` 保留本地文件。`node.RevokePeer` 尝试发送经过认证的 `POST /peer/v1/unpair`。离线后自动移除须使用当前配对的钉扎证书重新确认。旧对端若只返回 `403 peer_revoked`，请与对端核实后在本机显式解除配对。重新配对会重置旧同步权限、请求、游标和延迟操作。

### 多节点备份与加密元数据导出包

`backup` 支持五种跨节点备份规则模式（`index_only`、`metadata_only`、`full`、`favorites`、`rule`），在提交前严格校验 SHA-256 摘要，提供无损恢复演练（`backup.RunRestoreDrill`），并支持按媒体库导出或导入独立元数据包（`backup.ExportMetadataBundle`、`backup.ImportMetadataBundle`）及口令加密（`backup.EncryptFile`）。

## 6. 下载中心、可复用 UI 面板与 Android 接入

### 挂载 `mediagui` 界面组件

`mediagui` 提供遵循宿主多语言回调、主题色板与窗口滚动注册表的响应式 MyGo 组件：

- **下载队列与设置分离挂载**：在下载页面挂载 `panel.Transfers(draft)`，在宿主统一设置页挂载 `panel.Preferences()`。每个窗口在内存中保留一份 `&mediagui.DownloadDraft{}`，使用户切换到设置页再返回时不会丢失未提交的链接与目标库选择；应用锁定时丢弃该草稿即可。队列为空时，新建表单自动展开。已有任务时，展开目标摘要即可添加下载。收起表单会保留草稿和目标，队列操作结果仍然可见。
- **单页组合面板**：需要在同一页面同时展示队列与引擎设置的宿主可直接调用 `panel.View()`。
- **任务中心与脱敏同步告警**：使用 `mediagui.GroupTasks` 对任务分组，通过 `mediagui.TaskLog(scrollRegistry, colors, taskID, rawLog, maxHeight)` 渲染限高、保持滚动位置且自动路径脱敏的日志面板，并配合后台线程 `mediagui.ReadableRoots` 与 `mediagui.SyncWarnings` 展示不含本机路径的保护提示条。

关于托管私有 `aria2c`、外部 RPC、HTTP 直链与跨设备加密待发队列的具体协议与暂存机制，详见 [downloads.md](downloads.md)。

### Android 原生服务桥接（`androidhost` 与 `download/transferhost`）

Android 客户端通过两个 `//mygo:native` Kotlin 原生模块接入系统能力：

- **`androidhost.NewHost()` 与 `androidhost.NewExoPlayerView()`**：
  - 枚举 `MediaCodecList` 中的 AV1/HEVC/H.264 8-bit 与 10-bit 硬件解码器（`Host.Decoders`），直接供 `resolver.ClientCaps` 选源使用。
  - 内嵌 AndroidX Media3 `ExoPlayerView` 原生视频视图，支持音轨/字幕切换、缓冲与进度回调、全屏沉浸式刘海延展（`Host.SetImmersive`）、仅作用于当前播放器的音量增益（`ExoPlayerView.SetVolume` 0–100%）以及仅作用于当前窗口的亮度调节（`Host.SystemBrightness`、`Host.SetWindowBrightness` 1–100%，传负值恢复跟随系统），全程无需申请修改系统设置权限。
  - 提供 Android 12+ Material You 动态取色（`Host.DynamicPalette`）、Jetpack Window 折叠屏铰链姿态监听（`Host.WatchPosture`）、Android Keystore 封装的 32 字节主密钥（`Host.MasterKey`）、生物识别与锁屏凭据认证（`Host.AuthenticateDevice`）以及 ZXing 相机二维码扫描（`Host.ScanQRCode`）。
  - 提供跨应用 MyGo 网络桥接（`androidhost.RegisterNetworkBridge(host, onNodeIDChanged)`）：通过 `Host.ResolveNodeID`、`Host.WatchNodeID`、`Host.OpenBridgeFD`、`Host.CloseBridge` 与 `Host.LinkSnapshotsJSON` 注册 `MyGo-Network/nodeid`、`bridge`、`androidbridge.BridgeIdleSuspender` 与 `netaddr` 回调。内置 `AndroidManifest.xml` 导出 `${applicationId}.mygo.netid`（`MyGoIdentityProvider`，内置 `MyGoCertAllowlist.kt` 的四枚官方签名 SHA-256 指纹白名单，支持 10 分钟冷却缓存并以无锁、绑定本机 `ANDROID_ID` 的双向 `最早时间戳胜出` 协议收敛）并声明 `EasyTier MyGo` Binder IPC 所需的 `<queries>` 条目。请将 Activity 前后台事件转发至 `node.SetForeground(bool)`，以应用所配置的空闲策略。请在 Android 宿主应用的自动备份规则（`android:fullBackupContent` / `android:dataExtractionRules`）中排除 `mygo_node_id.json` 与 `no_backup` 身份文件，防止换机恢复克隆其他设备的 `NodeID`。
- **`transferhost.NewHost()`**：
  - 提供非计费 Wi-Fi 状态监听（`Host.WiFi`、`Host.Watch`）、仅在本地下载活跃时展示的前台服务通知（`Host.Foreground`），以及基于 Storage Access Framework 持久化目录树授权的校验归档导出（`Host.ChooseTree`、`Host.Archive`）。
  - 统一全功能 Android 构建通过 `bash tools/build_android_aria2.sh` 与 `bash tools/build_android_easytier.sh` 将 16 KB 页对齐的 Bionic PIE `libaria2c.so` 与进程内 `libeasytier_ffi.so` 输出至 `MEDIA_JNI_LIBS`（或 `MEDIA_ARIA_JNI`，默认 `build/full/jniLibs`）打包。

## 7. 安全升级快照与脱敏诊断导出

- **升级前快照与发行校验**：应用升级前可调用 `updater.PrepareSafeUpgrade(ctx, node.Store(), dataDir, currentVersion)` 生成三库一致性快照，并使用 `updater.VerifyManifest` 与 `updater.VerifyArtifactSHA256` 校验 Ed25519 签名清单与安装包摘要；系统会自动保留最近 7 份 `upgrade-backup-*` 快照。
- **恢复历史快照**：恢复前必须先关闭所有活跃的 `core.Node` / `storage.Store` 数据库句柄（或写入待恢复标记交由下次启动时的 `core.ApplyPendingDBRestore` 执行），随后调用 `storage.RestoreSnapshot(snapshotDir, dataDir)`。
- **脱敏诊断包（`GET /api/v1/diagnostics`）**：调用 `node.ExportDiagnosticsBundle(ctx)` 可导出协议版本、三库统计计数、本机各梯队端点数量、脱敏异地组网状态（`network`，绝不包含 EasyTier 密钥）、路径脱敏后的 FFmpeg/FFprobe 状态、AV1 编码器实测支持情况与脱敏失败原因、近期任务摘要及优化任务记录，全程不泄露任何本机文件路径、作品标题或凭据密钥。
