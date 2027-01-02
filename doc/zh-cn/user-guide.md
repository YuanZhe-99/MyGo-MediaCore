# 用户指南

本指南面向接入 `github.com/YuanZhe-99/MyGo-MediaCore` 的宿主应用开发者与无头节点运维人员，分步演示如何将本模块接入宿主。各节分别对应一项具体接入任务：进程初始化、媒体库管理、本机回环 API 与播放串流、托管 FFmpeg 与 AV1 优化、设备配对与同步、挂载下载面板、接入可选在线来源与网站播放、协调独立观看者（多人同看）、接入 Android 宿主服务以及安全升级与诊断。文中代码片段为函数内摘录，假定外层函数返回 `error`，且 `ctx`、`dataDir` 与 `node` 等变量已在前序步骤就绪。

系统职责边界与不变量见[架构说明](architecture.md)，各包职责与导出入口见[包索引](functions/INDEX.md)，各操作系统底层机制与限制见[平台说明](platform-notes.md)。

## 1. 安装与初始化宿主

在 Go `1.27.5+` 模块中安装当前发行标签：

```bash
go get github.com/YuanZhe-99/MyGo-MediaCore@v0.7.1
```

本模块基于 MyGo `v1.0.0-beta.20`、MyGo-UI `v0.3.1`、MyGo-Network `v0.4.0`、MyGo-Helper `v0.1.2` 与 `modernc.org/sqlite` `v1.64.0` 构建。无头节点、存储与传输包不引入 `mediagui` 或 MyGo-UI，其中 `storage`、`download`、`online`、`online/web` 与 `watchparty` 完全不依赖 MyGo。可复用响应式视图位于 `mediagui`，Android 系统桥接位于 `androidhost` 与 `download/transferhost` 原生模块。

### 启动顺序

所有嵌入本模块的进程都遵循相同的四步启动顺序，以保证持久化标识符、SQLite 数据库与对等监听端口的一致性：

1. **冻结进程策略（`domain.Install`）**：在调用 `core.Open` 或任何读取 `domain.Current()` 的代码之前，先调用一次 `domain.Install(spec)`。以 `domain.Default()`（无目录编号匹配器的纯文件媒体库策略）为起点，填入宿主的命名、`Parse`/`ParsePath` 回调与存储约定。对于已有安装，切勿更改 `WorkHashPrefix`、`RootHashPrefix`、`Scheme`、`PairPrefix` 或 `BundleMagic`，否则会导致确定性 ID 分裂，并拒绝识别既有根目录标记与备份包。需要注册外部元数据提供方的宿主应在同一阶段（打开首个节点前）调用 `fetchcore.InstallCatalog(catalog)`；未注册目录时仅读取本地 NFO 与伴随海报。
2. **锁定数据目录（`platform.LockDataDir`）**：`<dataDir>/media.instance.lock` 上的排他锁可防止桌面 GUI 与 `--headless` 守护进程同时打开同一组 SQLite WAL 文件或争用对等监听器；若已有存活进程持锁则返回 `platform.ErrInstanceAlreadyRunning`，进程异常退出时由操作系统内核自动释放锁。
3. **打开核心节点（`core.Open`）**：加载或创建 `node.json`，执行已暂存的数据库恢复，自动回滚中断的架构迁移（`db/.schema-upgrading`），打开 `catalog.db`、`media.db` 与 `userdata.db`，对账异常中断的任务与文件安全日志，将超出 `updater.DefaultMaxBackups`（`7` 份）的 `upgrade-backup-*` 快照清理完毕，并按配置启动文件监听与对等监听。
4. **挂载凭据、网络与下载服务**：将 `platform.NewSecretStore("")` 传给 `node.SetSecretStore`，在注册完 Android 原生桥接（如有）后调用 `node.StartNetwork`，待凭据与原生服务就绪后再调用 `node.Downloads.Start`。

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

`NewSecretStore` 创建时不会访问操作系统后端。启动时可调用一次 `secrets.IsAvailable()` 检测 macOS 钥匙串、Windows 凭据管理器、Linux Secret Service 或 Android Keystore 是否可用；未运行 Secret Service 的无头 Linux 会返回 `false`。`NetworkOptions` 中留空的命名字段默认取自 `domain.Current()`。`Downloads.Start` 接收设备本地下载库的本地化名称，以及一个并发安全的前台通用通知文案回调。

### 可见性与后台任务

`core.Open` 默认假定处于前台运行，适合无头节点。启动时处于隐藏状态的图形界面应用应改用 `core.OpenWithForeground(ctx, dataDir, nil, false)`，使文件监听、周期同步与广播通告在首个窗口显示前保持按需待机。后续窗口显隐切换通过 `node.SetForeground` 同步；若显式设置了 `NetworkOptions.InitialForeground`，请保持二者一致。

常规后台工作请通过 `node.RunBackgroundWork` 调度，或从 `node.BackgroundWorkContext` 获取上下文并 `defer` 调用其取消函数；应用进入隐藏状态会立即取消常规工作。`node.RunNodeTask` 用于跟踪直至节点关闭的生命周期任务；回调必须响应取消信号，且绝不能在内部等待 `node.Close`。获准执行的传输任务独立持有待机唤醒租约（`node.AcquireNetworkLease`），不受界面显隐影响。

### 桌面端登录自启

`platform.ApplyAutostart(true)` 无需管理员权限即可为当前可执行文件注册用户态登录自启，`ApplyAutostart(false)` 则将其移除。Windows 写入 `HKCU\Software\Microsoft\Windows\CurrentVersion\Run`，macOS 写入 `~/Library/LaunchAgents/<LaunchLabel>.plist`，Linux 写入 `~/.config/autostart/<DesktopFile>`（使用已安装 `DomainSpec` 中的 `LaunchLabel` 与 `DesktopFile`）；Android 返回 `errors.ErrUnsupported`。可通过 `platform.BuildAutostartSpec(targetOS, homeDir, execPath)` 预览生成的自启项。启动参数传入 `platform.LoginLaunchArg`（`--mygo-opened-at-login`）而非 `--headless`，使桌面应用静默驻留系统托盘或菜单栏并继续持有单实例锁。

## 2. 管理媒体库

### 创建并扫描媒体库

将一个或多个目录（本地磁盘或已挂载的网络共享）注册为媒体库并执行增量扫描：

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

- **无损增量扫描（`scanner`）**：按宿主规则提取规范化目录编号（`DomainSpec.Parse`）、容器/编码/分辨率元数据（`probe`）、Kodi 兼容 `<movie>` NFO 伴随文件（`nfo`）与同目录海报，绝不擅自移动或重命名文件。`node.ScanLibraryFullHash` 会额外为新增、变更或尚未计算完整摘要的文件计算全量 SHA-256。
- **文件监听（`watcher`）**：fsnotify 目录事件须经连续稳定采样确认后才安排增量扫描；每小时执行一次全量核对以弥补漏报事件或静默网络挂载点，失败的遍历绝不作为文件消失的依据。隐藏应用会取消常规监听，回到前台后恢复核对。
- **根目录健康检查与批量消失保护（`safefs.CheckRootHealth`）**：每个已初始化的根目录都带有以 `domain.Hidden("root-id")` 命名的隐藏标记文件。一旦磁盘卸载、标记丢失或不匹配、目录不可读或消失比例超过批量删除阈值，媒体库即触发 `SyncLibraryGuard`，暂停扫描、下载与节点同步而绝不误删记录。本机保护在重启后不会自动解除；确认挂载恢复后，携带 `peersync.ResumeOptions` 调用 `node.ResumeLibrarySync`（或 `POST /api/v1/sync/libraries/{libraryID}/resume`），它会重新检查根目录健康度，在根目录仍异常或批量删除未确认时返回错误。

### 预览整理方案与整批撤销

`organize` 按确定性路径模板（`organize.DefaultTemplate` 为 `{Year}/{Studio}/{Code} - {Title}/{Code}.{Ext}`）预览并执行整理，全程禁止覆盖任何已有目标文件：

1. 调用 `node.PlanLibraryOrganize`（或 `POST /api/v1/organize/plan`）生成预演方案 `organize.Plan`，检查计划移动的主文件、伴随文件与跳过项。
2. 审核无误后调用 `node.ApplyLibraryOrganizePlan`（或 `POST /api/v1/organize/apply`）执行方案：同卷移动采用系统级零覆盖原子重命名；跨卷移动先暂存复制、校验哈希并写入移动日志，确认后再移除源文件。
3. 需要回退时调用 `node.UndoOrganizeBatch`（或 `POST /api/v1/organize/batches/{batchID}/undo`）一步撤销整批操作。

更底层的 `organize.PlanLibrary`、`organize.ApplyPlanWithProgress` 与 `organize.UndoBatch` 可直接操作 `*storage.Store`。

### 人工验证后继续检索元数据

保持原检索请求连接不关闭。任务会先处理完其他可执行的作品，随后停在 `verification_required` 状态等待。通过第二个已认证连接请求 `GET /api/v1/sources/challenges`（或调用 `node.ListFetchChallenges`），查看各站点受影响的作品数、任务 ID、验证代次与最近一次重试结果。受影响作品数为零时，可在隔离浏览器中复查连通性。这只能确认探测页面可访问。首次查询作品时会取代尚未处理的连接检查。若复查已在进行，新加入的作品会获得独立的验证代次。

对于已登记的 HTTPS Cookie 站点，登录失效同样会保留原检索请求并将 `lastError` 设为 `waiting_auth`，请通过该站点登记的登录页完成登录后重试原条目；配置缺失或 API 密钥被拒则遵循对应来源的凭据设置，不会开启 Cookie 会话。

对已登记的公开或可选 Cookie 的 HTTPS 站点，在界面线程以原始目标地址和桌面网页获取 `SiteVerification.MetadataReader`。Android 使用正在显示的验证视图，网页参数传 nil。用户明确确认后，在工作线程将读取函数和本次验证代次传给 `Node.RecheckFetchInBrowser`。每次同源元数据读取上限为 2 MiB，限时 20 秒。调用 `DoMetadataGET` 时请传入站点限流器。调用返回匹配和未命中的条目数，实际写入和新增冲突以任务结果为准。同一字段的相同候选值已待审核或已处理时，不会重复提醒。要为已审核的作品继续补充资料，请手动运行 Fetch。

若详情页要求二次验证，请保留原视图，刷新目标地址与代次，等待用户再次确认。实现 `fetchcore.VerifiedProvider.LookupVerified` 的适配器可在重新搜索前读取刚通过验证的页面，须按原查询核对来源、路径和条目身份。取消或锁定时先取消上下文，再销毁隔离视图。

如需为后续手动查询复用会话，请为每个宿主配置单独创建 `mediagui.VerificationSessions`。作品复查匹配成功或明确未命中后，隐藏视图并卸载文档，向 `Keep` 传入站点 ID、原 HTTPS 地址、视图和界面调度函数。`Take` 只允许同一站点、同一主机的一个调用方取走该视图。请使用新作品的地址和验证代次。若站点再次要求验证，显示视图并等待用户操作。视图闲置 15 分钟后自动销毁。跳过来源或更改凭据时调用 `Forget`，锁定、挂起或退出时调用 `Clear`。连接探测、手动粘贴的 Cookie 和 API 密钥均不在复用范围内。

用户完成站点自身的验证后，将观测到的 `generation` 提交至 `POST /api/v1/sources/challenges/{siteID}/resolve`（`node.RecheckFetchChallenge`）。仅对以 `fetchcore.SiteAuthOptionalCookie` 注册的站点可附带临时 `cookie`；`DoMetadataGET` 仅在本次重试中将其发往已登记的 HTTPS 同源地址，绝不改写已保存的凭据。一旦匹配成功或确认未命中，原检索即告完成。若仍失败，刷新列表获取下一代次，并根据 `lastError` 区分验证、登录、限流、访问受限、网络或解析故障。调用 `POST /api/v1/sources/challenges/{siteID}/skip`（`node.SkipFetchChallenge`）可跳过该站点，也可取消单个任务；手动暂停保持有效。若等待满 30 分钟仍无就绪作品（`verification_expired`）或进程重启导致验证中断（`verification_interrupted`），请对未完成作品重新发起检索。

`ChainProvider` 默认在首次匹配后停止；宿主可提供 `MergeMember` 累积部分匹配字段，并通过 `Catalog.NeedsMore` 决定哪些缺失字段值得继续等待。定向字段刷新严格按所请求的字段处理。等待期间引擎会保留其他健康来源的响应，恢复时重新检查当前字段锁与审核状态，再以原批次 ID 一次性合并。未走完的提供方链不会写入未命中缓存；旧缓存中含义不明的组级未命中会被忽略，而已成功匹配的缓存保持可用。

## 3. 提供本机回环 API 与串流播放

### 本机回环 HTTP 与 SSE 服务

桌面外壳及无头/容器节点通过 `server.New`（随机生成 256 位令牌）或 `server.NewWithToken` 提供 `/api/v1/*` 接口与 `GET /api/v1/events` SSE 事件流。运维注入的令牌须至少包含 32 个可打印且非空白的 ASCII 字符，否则返回 `server.ErrWeakAPIToken`；令牌仅驻留内存，绝不落盘或写入日志。传给 `NewWithToken` 的宿主扩展路由共享同一套 Bearer 令牌与回环边界：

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
defer api.Shutdown(context.Background())
// Pass api.Addr() and "Authorization: Bearer " + api.Token() to trusted local callers.
```

默认关闭远程访问时，`Start` 拒绝绑定非回环地址。播放票据通过 Bearer 校验之外的 `GET /stream/{ticketID}` 提供服务：随机生成的 128 位票据本身即访问凭据，请将串流地址仅保存在内存中并避免写入日志。

### 检索作品与建立播放会话

`node.QueryLibrary` 在分页前统一组合设备范围、媒体库授权、可用性、编码与 AV1 筛选、全文检索、实体筛选项（`node.LibraryFacets`）以及排序（`updated`、`title`、`year` 或带固定种子的随机洗牌）：

```go
page, err := node.QueryLibrary(ctx, core.LibraryQuery{
	PlayableOnly: true,
	Sort:         "updated",
	Descending:   true,
	Page:         1,
	PageSize:     50,
})
if err != nil {
	return err
}
if len(page.Items) == 0 {
	return nil
}

cands, err := node.ResolvePlaybackSourcesWithCaps(ctx, page.Items[0].MediaID, "", resolver.PolicyBestOverall, resolver.DefaultClientCaps())
if err != nil {
	return err
}
if len(cands) == 0 {
	return streaming.ErrNoPlayableSource
}
sess, err := node.OpenPlaybackSession(ctx, cands[0], api.Addr())
if err != nil {
	return err
}
if sess.TicketID != "" {
	defer node.StreamManager().Revoke(sess.TicketID)
}
// Play sess.StreamURL when set, otherwise the local file at sess.LocalPath.
```

`resolver` 结合选路策略（`resolver.PolicyBestOverall`、`PolicyFastestStart` 或 `PolicyHighestQuality`）与播放器的 `resolver.ClientCaps`（AV1、HEVC、H.264、VP9 解码支持及原生 MKV 解封装能力）对本地文件和已授权对端文件排序，决定采用直连播放（Direct Play）、直连转封装（Direct Stream）或实时转码（Live Transcode）；远端实时转码在拥有授权的源节点上执行。支持原生解封装 Matroska 的播放器可使用 `resolver.NativeMKVClientCaps()`。`node.OpenPlaybackSession` 对本地直连返回本地路径，或签发由 `streaming.Manager` 托管的短效回环票据以执行钉扎 mTLS HTTP `Range` 直连播放或按需 FFmpeg 转封装/转码。源文件绝不会被修改，客户端断开连接时 FFmpeg 子进程立即终止。

`node.ResolvePlaybackSourcesWithCaps` 最多并发查询四个对端，共享 3 秒总时限；`node.OpenPlaybackSession` 为续播进度拉取单独分配 1.2 秒时限并优先询问已选定的源节点。即使优先采用的历史记录来自另一版本，`node.ResolveEditionProgress` 也会校验时间轴兼容性。已知播放位置时，调用 `node.ReopenPlaybackSession` 可跳过进度拉取直接准备相同传输路径。播放中途若远端源断连，`node.ResolveFailoverWithCaps` 会挑选存活候选源，并仅在相同版本或时间轴兼容版本上允许自动续播。

请为每个播放器实例独立管理票据，在切换片源或关闭播放器时调用 `node.StreamManager().Revoke(ticketID)` 中断该票据的活动读取与阻塞写入。解除配对或删除媒体库同样会在发送端取消对应响应。`Manager.PlaybackProgress` 报告接收字节数，并区分读取中断和拒绝访问。中断后应发起新的授权请求。直接播放会校验请求的单个字节区间、返回区间、文件总长度以及同一票据下先前收到的文件摘要（如有）。

对于转封装与实时转码，`HEAD` 请求只核对授权、文件可访问性与 FFmpeg 可用性而不启动子进程；实际解码随 `GET` 启动。`startMs` 查询参数请求输入端定位：无损转封装从源文件关键帧开始，可能重放同一图像组（GOP）的前置片段；重新编码则支持定位到关键帧之间。连接中断后应重新发起经授权的新请求，切勿直接拼接未核实文件版本的后续字节。

## 4. 运行托管 FFmpeg 与 AV1 优化

### FFmpeg 查找优先级与托管安装

`ffmpegbin` 按以下顺序解析 `ffmpeg` 与 `ffprobe`：

| 优先级 | 来源（`ProbeReport.FFmpegSource`） | 位置 |
|---|---|---|
| 1 | `custom` | 通过 `node.SetFFmpegPath` 持久化的显式可执行文件路径 |
| 2 | `managed` | 通过 `node.InstallManagedFFmpeg` 安装到节点私有运行时目录 `<dataDir>/bin` |
| 3 | `bundled` | 宿主可执行文件所在目录 |
| 4 | `path` | 进程 `PATH`（在 Windows 上同步刷新读取注册表 `HKCU`/`HKLM` 的 `Path` 值） |
| 5 | `system` | Windows 上的 WinGet、Scoop 与 Chocolatey 目录；macOS 与 Linux 上的 `/opt/homebrew/bin`、`/usr/local/bin`、`/opt/local/bin` 与 `/usr/bin` |

FFmpeg 始终作为独立子进程运行。在 Windows、macOS 或 Linux（`amd64` 与 `arm64`）的 `<dataDir>/bin` 下安装或卸载固定版本且经 SHA-256 校验的 GPL-3.0 FFmpeg `9.1`（`ffmpegbin.DesktopVersion`）：

- **Go 接口**：`node.InstallManagedFFmpeg(ctx, onProgress)` / `node.RemoveManagedFFmpeg(ctx)`
- **本机 HTTP 接口**：`POST /api/v1/optimizer/ffmpeg/install` / `DELETE /api/v1/optimizer/ffmpeg`

两者均返回最新的 `optimizer.ProbeReport`。`RemoveManagedFFmpeg` 只删除 `<dataDir>/bin` 内的私有副本，绝不触碰自定义或系统安装的程序；不支持的平台返回 `ffmpegbin.ErrUnsupportedPlatform`。

### 探测编码器与运行永久 AV1 任务

`node.ProbeAV1Encoders(ctx)`（或绕过缓存的 `ProbeAV1EncodersForce`）使用 `256x256` 合成测试帧并发测试候选硬件与 CPU 编码器（`av1_nvenc`、`av1_qsv`、`av1_amf`、`libsvtav1`、`libaom-av1`），在硬件需要时自动从 10-bit `p010le` 回退到 8-bit `nv12`，并同时检测 `libvmaf` 与 `ssim` 滤镜是否可用。

永久优化（`optimizer`）与播放期实时转码严格独立：

- 先通过 `node.UpsertOptimizerPolicy` 配置媒体库策略，再调用 `node.OptimizeLibraryEligible` 或 `node.OptimizeWorkEligible`；设备级限制（线程数、外接电源、空闲时长、剩余空间）通过 `node.UpdateDeviceAV1Settings` 保存在 `node.json`。
- 每个任务都会依次校验试编码与全片体积节省率、时长与音轨一致性以及 VMAF/SSIM 画质阈值，全部达标后才替换入库。
- 被替换的原文件移入媒体库恢复区（`storage.OptimizerRecovery`），在保留期内随时可通过 `node.RestoreOptimizedOriginal`（`optimizer.RestoreOriginal`）一键还原。
- 符合条件的任务可通过钉扎 mTLS 分发给通告了有效 AV1 编码能力的已配对桌面对端协同处理（`node.ListRemoteAV1Workers`）。

## 5. 设备配对、同步与备份

### 开启远程访问

调用 `node.SetRemoteAccess(ctx, true, config.DefaultPeerListenAddr)`（`0.0.0.0:0`，由系统分配端口并持久化供后续启动复用）开启对等监听，传空地址则沿用已保存的配置。开启或切换监听后，读取 `node.RemoteAccessError()` 或 `GET /api/v1/status` 中的 `remoteAccessError`（为空时省略）：空字符串表示未记录故障；`bind` 与 `persist` 失败会保留原监听器，`discovery` 失败时监听器仍可接受直连，`stop` 表示关闭阶段出错。排除故障后重试即可。

32 位十六进制应用 `NodeID` 及其钉扎的 Ed25519 证书唯一标识一对配对关系；以 `4x4` 分组展示的 16 位十六进制统一节点 ID（`node.MyGoNodeIDFormatted()`）标识物理设备，同一台设备上可对应多个应用实例。

### 基于双向 TLS 1.3 配对

1. 在设备 A 上调用 `node.CreatePairingInvite(ctx)`（或 `POST /api/v1/peers/invite`）。返回的 URI 在 `340` 字节二维码预算内携带一次性配对码、钉扎证书指纹、排序端点及可选的 `mg=` 统一节点 ID；签发它的监听器或身份一旦变更，邀请即刻失效。
2. 在设备 B 上将完整邀请 URI 与配对码传给 `node.PairWithPeer` 以保留其身份约束；也支持直接传入手动地址、URL 或格式化的设备节点 ID，`node.PairWithPeerAddrs` 则接收地址列表与预期指纹。
3. 从发现卡片发起配对时，调用 `card.PairingIntent()` 保留旧版指纹提示；从 JSON 构造 `peer.PairingIntent` 时，须从同一条观测记录复制 `source`、`nodeId`、`mygoNodeId`、`certSha256` 与 `networkId`，并将其 `peerAddr` 放入 `addresses`。局域网（`lan`）不填网络标识，`assistant` 与 `easytier` 则必须携带共享网络标识。调用 `node.PreviewPairing` 可在不提交配对码的情况下预览单个地址，并补全缺失或仅 16 位十六进制的证书提示。与对端核实应用 ID 及完整 SHA-256 指纹；一旦修改目标地址须丢弃旧预览结果。
4. 调用 `node.PairWithIntent` 提交已确认的配对意图与配对码。并发竞争仅发生在只读探测阶段，配对码在共享的 `peer.PairingTimeout`（18 秒）内只会在胜出的 TLS 连接上提交一次。身份不匹配时请重新选择目标；提交失败时先检查当前配对状态，再决定是否重新申请邀请。

`POST /api/v1/peers/pair` 接受旧式地址字段或 `intent`，二者不可同时提供：预览时发送 `intent` 与 `preview=true`（不传 `code`）；正式提交时发送返回的 `intent` 与 `code`（不传顶层地址或指纹字段）。手动输入与旧式邀请可省略身份字段，发现卡片选中的目标在提交时必须包含应用 ID 与完整指纹。

### 端点梯队

调用 `PUT /api/v1/peers/{nodeID}/addresses` 时只传一个地址列表：`manualAddresses` 或默认的 `addresses` 仅更新本机手动覆盖项（传空列表即清空），只有 `addresses` 搭配 `replaceAll=true` 才会替换全部路径。结构化端点须保留 `networkId` 以独立于本机配置标识共享网络。地址过滤会自动剔除代理网卡、容器网桥、蜂窝接口、RFC 2544 Fake-IP 段（`198.18.0.0/15`）等合成地址以及裸覆盖网域名后缀。拨号严格遵循梯队优先级：

| 梯队 | 来源 | 行为 |
|---|---|---|
| **第一梯队（Tier 1）** | 本机手动覆盖（`node.SetPeerManualAddresses` / `PUT /api/v1/peers/{nodeID}/addresses`） | 在本机优先级最高；重新配对时保留 |
| **第二梯队（Tier 2）** | 对端共享的手动通告地址（`node.SetPeerAdvertiseAddrs` / `PUT /api/v1/peers/advertise-addrs`） | 对端修改手动设置时通过 `POST /peer/v1/device/endpoints` 推送 |
| **第三梯队（Tier 3）** | 自动发现的局域网与覆盖网路径 | `node.RefreshLocalEndpoints`（`POST /api/v1/peers/endpoints/refresh`）刷新本机通告；`node.RefreshDiscovery` 执行主动对端发现 |

### 覆盖网与助手组网

调用 `node.StartNetwork(opts)` 后，将 `node.NetworkStatus()`（`GET /api/v1/network/status`）以及 `node.ListPeers(ctx)` 中的 `Discovered` 卡片作为被动快照展示；读取卡片不会触发 DNS 探测或续期观测时间。用户在前台显式刷新时调用 `node.RefreshDiscovery(ctx)`。

- **App 组网助手**：`node.SetUseAppAssistant`（`PUT /api/v1/network/assistant`）控制向配套 `EasyTier MyGo` 应用注册活动监听端口、跨共享网络发现及用户态 SOCKS5 选路。经助手转发的入站连接同样必须通过双向 TLS 认证；局域网直连与独立覆盖网路径可同时并存。
- **独立 `no_tun` EasyTier**：通过 `node.UpsertEasyTierProfile`、`node.SetEasyTierProfileEnabled` 与 `node.DeleteEasyTierProfile`（`/api/v1/network/easytier/profiles`）管理配置，`peerdisc.FormatMeshHostname` 将 `(service, mygoNodeID, dynamicPort)` 编码进组网主机名。在 Windows、macOS 与 Linux（含无头服务器）上，启用配置后经 `MyGo-Network/etcores` 按需下载并校验 `easytier-core` `v2.7.2`，以独立子进程启动 `--no-tun`、临时 `127.0.0.1` SOCKS5 代理与 `--tcp-whitelist` 转发，并通过 `ET_NETWORK_SECRET` 传入网络密钥；在 Android 上，启用配置后通过 `dlopen` 在进程内加载随包内置的 16 KB 对齐 `libeasytier_ffi.so`（`v2.7.2`），开启 `no_tun = true`、`use_smoltcp = true`、临时回环 `socks5_proxy` 与 `tcp_whitelist` 入站转发，全程不争用系统 `VpnService`（`EasyTierCoreStatus.Bundled = true`）。所有平台上只写密钥均保存在系统 `SecretStore` 或独立的 `0600` 私有文件中，绝不写入 `node.json` 或 SQLite。与助手重叠的配置可自动托管给 App 组网助手，并在断连防抖后恢复独立运行。

### 刷新已配对目录

Android 客户端在首次显示、回到前台及路由就绪时会自动连接已配对电脑（即使关闭了入站访问）；其他嵌入无监听轻量移动客户端的宿主可开启 `NetworkOptions.MobileClient`。下拉刷新请调用 `node.RefreshPairedCatalogs(ctx)`，它会合并在途请求、在遵守对端 `Retry-After` 的前提下缩短本地退避等待。通过 `node.SubscribeChanges` 订阅变更：收到 `core.RecoveryChanged` 时无需读盘即可读取 `node.CatalogRecovery()`；收到 `core.PeerCatalogChanged` 时刷新当前可见页与授权。`node.QueryLibraryPreview` 可在拉取缺失摘要前先展示本地与已缓存行；页面跳转时请取消旧页面上下文以丢弃迟到结果。

### 配对默认授权与双向媒体库同步

| 能力项 | 配对即默认授予？ | 范围与规则 |
|---|---|---|
| 远端目录浏览、直连播放与实时串流（`stream`） | 是 | 全部常规本地媒体库（排除 `<dataDir>/cache/offline`） |
| 委派下载投递（`can_download`） | 是 | 常规本地媒体库；处于保护暂停的库以 HTTP `423` 拒绝写入 |
| 个人数据操作日志同步（`can_sync_userdata`） | 是 | 收藏、评分、观看历史与按版本记录的续播位置 |
| 远程 AV1 编码协作（`can_av1`） | 是（桌面对端） | 临时编码工作目录隔离在 `<dataDir>/cache/av1-worker` |
| 双向文件同步（`sync`） | **否 — 须双方显式确认** | 仅限桌面节点之间；发起方调用 `node.RequestPeerLibrarySync`，接收方通过 `node.AcceptSyncLibraryRequest` 显式选定本地目标媒体库 |

已配对节点与绑定媒体库的生命周期保障：

- **断点续传与实时进度**：拉取传输基于 `.part` 与 `.meta` 文件跨中断续传，通过 `node.SyncProgress()`（`GET /api/v1/sync/progress`，或通过 `node.SubscribeSyncProgress` 订阅推送）报告 `receiving` 与 `sending` 双向实时指标，并支持按 `(libraryID, peerID)` 调用 `node.CancelPeerLibrarySync`（`POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/cancel`）取消传输。
- **可重试的绑定请求**：对端不可达导致发出的请求投递失败时会记录 `last_error`，重连后自动重试，也可使用原请求 ID 手动调用 `node.RetrySyncLibraryRequest` 或 `node.CancelSyncLibraryRequest`。
- **解绑与解除配对**：`node.UnlinkPeerLibrary` 与 `node.DowngradePeerAllSyncToStream` 均保留本地文件，降级时会双向通知对端。`node.RevokePeer` 会尝试发送经认证的 `POST /peer/v1/unpair`；离线自动移除要求针对当前配对代次取得新的钉扎确认，若旧版对端仅返回 `403 peer_revoked`，请与对方设备核实后在本机解除配对。重新配对会重置先前的同步权限、绑定请求、游标与延迟操作。

### 多节点备份与元数据包

`backup` 提供五种跨节点备份规则模式（`index_only`、`metadata_only`、`full`、`favorites`、`rule`），提交前均校验 SHA-256 摘要。通过 `node.UpsertBackupRule` 与 `node.RunBackupRule` 管理并执行规则，通过 `node.RunRestoreDrill` 运行无损恢复演练。单个媒体库的元数据包通过 `node.ExportMetadataBundle` 与 `node.ImportMetadataBundle` 导出和导入，支持按需包含个人数据并使用口令加密（`backup.EncryptFile`）。

## 6. 挂载下载中心与可复用界面面板

### 下载面板

`mediagui` 提供接收宿主本地化回调、主题颜色、所属窗口与生命周期上下文的响应式 MyGo 视图。每个窗口基于节点的下载中心构建一个 `mediagui.DownloadPanel`，并在内存中维护一份窗口私有的 `mediagui.DownloadDraft`：

```go
panel := mediagui.DownloadPanel{
	Center:   node.Downloads.Center,
	Text:     translate,
	Window:   win,
	Lifetime: appCtx,
	Open:     showTask,
}
draft := &mediagui.DownloadDraft{}

// Inside the Downloads view:
panel.Transfers(draft)

// Inside the Settings view:
panel.Preferences()
```

- **队列与设置分屏挂载**：`Transfers` 在宿主的滚动视图内挂载新建传输表单与可筛选队列，`Preferences` 单独挂载本机引擎设置编辑器而不触发队列刷新或读取凭据。草稿在切换到设置页期间保留未提交的链接与目标库，应用锁定时应将其丢弃。队列为空时新建表单自动展开；已有任务时展开目标摘要即可继续添加，收起表单仍保留草稿与目标且不影响队列反馈提示。
- **聚焦队列与检索联动**：`panel.Queue(otherDraft, item)` 打开聚焦于刚确认请求的独立队列视图（传入独立草稿，以便返回时保留原窗口表单与筛选状态）；`panel.TransfersWithSearch(draft, label, start)` 在新建表单上增加宿主自定义的发现入口；`DownloadDraft.Prefill` 预填经复核的磁力候选而不会覆盖用户后续编辑。
- **单页组合挂载**：`panel.View()` 在同一页面同时呈现传输队列与引擎选项。

关于各执行引擎（私有托管 `aria2c`、外部 RPC、HTTP 直链与对端待发队列委派）、暂存归属隔离与跨设备委派协议的完整规范，请参阅[下载说明](downloads.md)。

### 任务中心与同步保护提示

使用 `mediagui.GroupTasks` 将任务快照划分为运行中、已暂停、需关注与已结束四组；调用 `mediagui.TaskLog(scrollRegistry, colors, taskID, rawLog, maxHeight)` 并传入窗口的 `reactive.ScrollRegistry` 与稳定任务 ID，即可渲染限高、跨重建保留滚动位置且自动脱敏路径的日志面板；`mediagui.ProgressBar` 绘制内联扫描与入库进度条。通过 `mediagui.SyncWarnings` 构建去重且不含本机路径的保护提示条，并在非 UI 线程调用 `mediagui.ReadableRoots` 检测已暂停根目录是否恢复可读（不会自动解除暂停）。

## 7. 接入在线来源与网站播放

### 可选适配器契约

`online` 包为目录栏目与分类（`online.Browser`、`online.CategoryLister`）、关键词检索（`online.Searcher`）、播放源解析（`online.PlaybackResolver`）以及磁力候选发现（`online.MagnetBrowser`、`online.MagnetSearcher`）定义可选接口。包内不附带任何提供方、注册表、网络客户端或后台任务，导入该包不会启用任何服务。宿主自行实现适配器、通过类型断言探测能力并管理来源、凭据与用户偏好。运行 `go test ./online` 可执行离线示例；翻页、日期筛选、播放地址有效期、磁力复核与错误处理详见[在线服务适配器](online-adapters.md)。

### 隔离网站会话

`online/web` 在不引入图形界面依赖的前提下，为宿主声明的来源提供 HTTPS 会话隔离与播放中继，且不预置任何站点。为每个来源编写一份 `web.Site` 策略，通过 `web.New` 创建客户端，在首次请求前挂载 `mediagui.NewPageRenderer` 提供的系统浏览器渲染器，调用 `SetEnabled` 显式启用，并在 `web.Request` 内读取文档：

```go
client := web.New(map[string]web.Site{
	"example": {Domain: "media.example.com", Render: true, Media: true},
})
client.RenderPage = mediagui.NewPageRenderer(win)
client.SetEnabled("example", true)

type listing struct {
	root *html.Node
	base *url.URL
}
got, err := web.Request(ctx, client, "example", func(ctx context.Context, _ uint64) (listing, error) {
	root, base, err := client.Document(web.WithReadySelector(ctx, ".card"), "example", "https://media.example.com/new")
	return listing{root, base}, err
})
if err != nil {
	return err
}
_ = got
```

- `SetEnabled(source, false)` 会取消在途请求与中继，之后重新启用绝不继承旧 Cookie 或未决结果；`SetDomain` 会一并注销旧域名的请求、Cookie、已学习路径与游标，更换域名后须重新调用 `SetEnabled`。
- 直接连接只允许访问公网 HTTPS 目标，每次建连都会校验解析出的地址；封面（`Client.Cover`）与媒体流从不携带页面 Cookie，第三方资源主机须经 `Site.AllowAsset` 批准。
- `web.WithReadySelector` 让渲染器在调用方截止时间内短暂等待异步插入的内容（最长 2.5 秒）；未配置渲染器或因缺少隔离内核导致 `NewPageRenderer` 返回 `nil` 时，自动回退为直接读取 HTML。
- `Client.DirectStreams` 从已核实的条目页提取直连视频候选；`Client.ServeStream` 通过临时本机回环 URL 中继直连媒体与受支持的未加密播放列表并逐跳校验目标，取消上下文即可关闭中继。
- `web.ErrVerification`、`web.ErrWebsite`、`web.ErrRestricted` 与 `web.ErrNoRenderer` 等错误均不保留网址或响应正文；`Client.Status` 直接读取最近一次已完成请求的状态而不主动发起网络探测。

每个页面都在全新的不受信任会话中加载，无法调用应用方法或弹出新窗口。Windows 使用 WebView2，macOS 使用 WKWebView，Linux 在已安装时使用 WebKitGTK 6.0，Android 在 AndroidX WebKit 支持多配置时使用独立 WebView 配置；内核要求与配置清理机制详见[平台说明](platform-notes.md)。

### 内嵌网站播放器与站点验证

当播放需要网站自带的播放器或需要浏览器交互校验（`mediagui.NeedsWebsite(err)`）时，将页面交给 `mediagui.WebsitePlayer`：

```go
player := &mediagui.WebsitePlayer{Selector: "#player"}
if err := player.Open(win, client, "example", pageURL, nil, post, func(err error) {
	showRetry(err)
}); err != nil {
	return err
}
defer player.Close()
// Mount player.View() with ui.WebView on desktop, or player.AndroidView() with ui.NativeView on Android.
```

须在 UI 线程调用 `Open`，`post` 用于将回调切回 UI 线程。`Selector` 为宿主指定的可信播放器容器 CSS 选择器：内核会在原地放大唯一匹配的容器以保留网站自身的脚本、控件与媒体会话；若无匹配项，整页仍保持可交互以便完成登录或校验。当前平台没有可用隔离内核时，`Open` 会将地址交给系统浏览器，此时两个视图均返回 `nil`。应用锁定、隐藏或退出时请关闭播放器，并在宿主自己的导航树中展示相关推荐条目。

在 Android 上执行用户辅助站点验证时，使用 `mediagui.NewSiteVerification(target, post, failed)` 打开获准的原页面并挂载其 `View()`，仅在用户主动请求复查时调用 `Cookies()`（依赖 WebView `GET_COOKIE_INFO` 能力）。将转换后的记录传入 `Client.Verification` 返回的一次性回调，随后在视图仍处于活动状态时重试原操作；若用户取消或切到后台，直接关闭验证视图且不要提交其中的记录。

## 8. 协调独立观看者（多人同看）

`watchparty` 在显式开启的临时会话中协调彼此独立的播放器，不依赖媒体库、配对关系或个人数据；仅调用 `core.Open` 的应用不会启动任何同看会话或监听端口。

```go
party, err := watchparty.Listen("127.0.0.1:0")
if err != nil {
	return err
}
defer party.Close()

inv, err := party.Invite(5 * time.Minute)
if err != nil {
	return err
}
// Deliver inv privately. The viewer confirms the sender and destination, then:
viewer, err := watchparty.Join(ctx, inv, watchparty.Permissions{Control: true, Seek: true})
if err != nil {
	return err
}
defer viewer.Leave(context.Background())
```

`Listen` 在具体 IP 与端口上开启独立的 TLS 1.3 监听。邀请为一次性凭据、5 分钟内过期且内含密钥，务必通过可信私密渠道逐人发送并严禁写入日志。`party.Owner` 为发起端播放器，`party.Grant` 控制允许播放/暂停与跳转的成员。每位观看者各自选择本地有权播放的来源并通过 `Ready` 上报 `Binding` 后才跟随同步跳转，且只有 `Update.SeekTo` 会触发定位跳转。将 FFmpeg 加入 `PATH` 后可运行 `go run ./watchparty/cmd/demo` 体验三进程示例；完整协议、断线重连与播放偏差校正见[多人同看](watchparty.md)。

## 9. 接入 Android 宿主服务

Android 应用接入两个 `//mygo:native` Kotlin 原生桥接模块；在其他平台上调用其构造函数会返回 `errors.ErrUnsupported`。

### 平台服务与播放（`androidhost`）

在启动覆盖网之前注册网络桥接，并根据设备解码器列表派生播放能力：

```go
host, err := androidhost.NewHost()
if err != nil {
	return err
}
bridge := androidhost.RegisterNetworkBridge(host, func(id string) { node.UpdateMyGoNodeID(id) })
defer bridge.Close()
if err := node.StartNetwork(core.NetworkOptions{}); err != nil {
	return err
}

caps := resolver.NativeMKVClientCaps()
for _, d := range host.Decoders() {
	if !d.Hardware {
		continue
	}
	switch d.Codec {
	case "av1":
		caps.SupportsAV1 = true
	case "hevc":
		caps.SupportsHEVC = true
	case "h264":
		caps.SupportsH264 = true
	}
}
```

以上示例仅统计硬件解码器；`DecoderCap.BitDepth10` 报告是否支持 10-bit 解码。

- **Media3 原生播放**：`androidhost.NewExoPlayerView()` 通过 `ui.NativeView` 嵌入 AndroidX Media3 播放器，提供 `Load(url, startMs)`、音轨与字幕枚举切换、`WatchPlayback` 进度与缓冲回调以及仅作用于该播放器实例的增益调节（`SetVolume`，百分比）。`Host.SetImmersive` 切换全屏刘海区延展布局，`Host.SetOrientation` 请求 `landscape`、`portrait` 或 `auto` 屏幕方向，`Host.SystemBrightness` 与 `Host.SetWindowBrightness`（百分比，传负值恢复跟随系统）无需系统设置权限即可调节当前 Activity 窗口亮度。
- **设备系统服务**：提供 Android 12+ Material You 动态色板（`Host.DynamicPalette`）、Jetpack Window 折叠屏铰链姿态（`Host.WatchPosture`）、存于 `noBackupFilesDir` 并经 Android Keystore 封装的 32 字节主密钥（`Host.MasterKey`）、生物识别或锁屏凭据验证（`Host.AuthenticateDevice`）以及相机二维码扫描（`Host.ScanQRCode`）。
- **跨应用 MyGo 网络桥接**：`androidhost.RegisterNetworkBridge(host, onConverged)` 基于 `Host.ResolveNodeID`、`Host.WatchNodeID`、`Host.OpenBridgeFD`、`Host.CloseBridge` 与 `Host.LinkSnapshotsJSON` 注册 `MyGo-Network` 的 `nodeid`、`bridge`（含 `androidbridge.BridgeIdleSuspender`）与 `netaddr` 挂钩，并返回用于注销的 `io.Closer`。随模块附带的 `AndroidManifest.xml` 自动导出 `${applicationId}.mygo.netid`（`MyGoIdentityProvider`，严格限制在 `MyGoCertAllowlist.kt` 所列四枚签名 SHA-256 指纹内，带 10 分钟对账冷却并以绑定本机 `ANDROID_ID` 的无锁“最早时间戳优先”规则收敛）并声明与 `EasyTier MyGo` App 组网助手进行 Binder IPC 所需的 `<queries>` 条目。
- **身份与前后台生命周期**：请将 Activity 的前后台切换转发给 `node.SetForeground(bool)` 以执行所配置的空闲策略。收敛后的设备节点 ID 保存在 `filesDir` 下的 `mygo_node_id.json` 中，务必在宿主应用的自动备份规则（`android:fullBackupContent` / `android:dataExtractionRules`）中将其排除，避免换机恢复时克隆旧设备的 `NodeID`。
- **隔离网站视图**：`androidhost.NewSiteView()` 提供一次性、配置隔离的原生 WebView，供 `mediagui` 执行文档渲染读取、内嵌网站播放与站点验证。

### 传输与存储访问（`download/transferhost`）

`transferhost.NewHost()` 仅暴露应用自身原生库目录下的引擎路径（`Host.Binary`）、无蜂窝底层网络的 Wi-Fi 状态监听（`Host.WiFi` 与 `Host.Watch`，后者同时上报系统数据同步前台服务超时）、仅在传输活跃时展示宿主本地化文案的前台通知（`Host.Foreground`），以及基于用户授权的 Storage Access Framework 校验导出（`Host.ChooseTree` 与 `Host.Archive`，校验新文档摘要并保留私有目录原文件）。

### 统一 16 KB JNI 原生库构建

Android 安装包采用单一全功能变体构建。`bash tools/build_android_aria2.sh` 编译 16 KB 对齐的 Bionic PIE `libaria2c.so`，`bash tools/build_android_easytier.sh` 编译 16 KB 对齐的进程内 `libeasytier_ffi.so`（EasyTier `v2.7.2`，LGPL-3.0-or-later，通过 `dlopen` 加载），两者默认输出到 `build/full/jniLibs`（`arm64-v8a`）。`download/transferhost` Gradle 模块优先从 `MEDIA_JNI_LIBS` 打包原生库，未设置时依次回退至 `MEDIA_ARIA_JNI` 与 `build/full/jniLibs`。预编译原生二进制绝不提交进仓库，再分发义务见[第三方依赖](third-party.md)。

## 10. 安全升级与脱敏诊断采集

### 升级前快照与回滚

在替换应用程序前，先校验发行签名与产物摘要并为全部三个数据库创建快照：

```go
if err := updater.VerifyManifest(manifest, releaseKey); err != nil {
	return err
}
if err := updater.VerifyArtifactSHA256(artifactPath, manifest.SHA256); err != nil {
	return err
}
snapshot, err := node.PrepareSafeUpgrade(ctx, manifest.Version)
if err != nil {
	return err
}
_ = snapshot // keep for node.RollbackUpgrade if the updated build fails its health check
```

`node.PrepareSafeUpgrade` 封装 `updater.PrepareSafeUpgrade`，先经临时目录为 `catalog.db`、`media.db` 与 `userdata.db` 生成并校验 `VACUUM INTO` 副本，再原子发布至 `<dataDir>/upgrade-backup-<version>/`，保证新快照成功前绝不移除旧快照。节点打开时最多保留 `updater.DefaultMaxBackups`（`7` 份）快照。`storage.Open` 在执行任何待应用迁移前也会先行创建经过校验的快照，并在检测到 `db/.schema-upgrading` 时从 `upgrade-backup-pre-migrate` 自动回滚。

### 恢复快照

`node.RollbackUpgrade` 与 `storage.RestoreSnapshot(snapshotDir, dataDir)` 只能在关闭所有 `core.Node` 与 `storage.Store` 句柄之后运行。若节点正在运行，请改为调用 `node.StageLocalDBRestore(ctx, snapshotDir)`：它会先校验目标快照、将当前活动数据库备份到 `upgrade-backup-pre-restore`，并登记待恢复任务交由 `core.ApplyPendingDBRestore`（在下次 `core.Open` 启动时自动执行）完成切换。

### 脱敏诊断包

调用 `node.ExportDiagnosticsBundle(ctx)`（对应 `GET /api/v1/diagnostics`，或调用 `node.WriteDiagnosticsJSON` 写入 `0600` 权限文件）可导出协议与数据库统计计数、本机各梯队端点计数、脱敏后的覆盖网状态（`network`，不含任何 EasyTier 密钥）、去除路径的 FFmpeg 与 FFprobe 可用性、AV1 编码器探测结果与脱敏失败原因、近期任务及近期优化记录。诊断包绝不包含令牌、用户文件路径、作品标题或凭据，且 `telemetry` 字段恒为 `permanently_off`。
