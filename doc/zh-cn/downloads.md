# 下载

MyGo-MediaCore 提供统一的传输服务（涵盖 `download`、`download/transferhost`、`core.DownloadService` 与 `mediagui.DownloadPanel`），支持私有托管的 `aria2c` RPC 引擎、外部 `aria2` RPC 服务器、HTTP/HTTPS 直链下载以及基于双向 TLS 的跨设备委派。

宿主通过 `download.Host`、`download.Center` 和 `download.Engine` 注入已认证的调用方身份、按调用方划分的媒体库授权、根目录健康检查、隐藏暂存目录名、扫描与索引回调以及系统凭据存储。`core.Node` 将这些接口接到自身存储：暂存目录使用 `domain.Hidden("staging")`，`BeginTransfer` 使用 `Node.BeginNetworkTask`，外部 RPC 密钥保存在 `platform.SecretStore` 中。远端节点仅提交目标 `libraryId`、幂等请求号 `clientRequestId` 以及单一来源（下载链接或受大小限制的 `.torrent` 种子内容）。对端无法指定文件路径、可执行程序名、引擎参数或 RPC 密钥。配对后默认对常规本地媒体库（排除内部 `<dataDir>/cache/offline` 缓存）开启 `can_download` 授权；解除配对则撤销访问权限并作废待发请求。

## 窗口接入

宿主既可将传输队列与引擎设置拆分到不同页面，也可挂载一个组合面板。`DownloadPanel` 接收 `download.Center`、按键返回宿主本地化文案的 `Text` 函数、所在窗口、应用生命周期上下文 `Lifetime`，以及用于打开已完成任务的可选回调 `Open`。

- **队列与设置分离挂载**：在应用下载页挂载 `DownloadPanel.Transfers(draft)`，在应用设置页挂载 `DownloadPanel.Preferences()`。外层滚动容器由宿主持有。每个窗口传入一份 `&mediagui.DownloadDraft{}`，以便在切换页面后保留尚未提交的链接与目标库选择。草稿仅驻留在内存中，应用锁定或离开下载流程时应立即丢弃。外部 RPC 密钥仅存在于当前挂载的设置编辑器内。队列为空时，新建表单自动展开。已有任务时，展开目标摘要即可添加下载。收起表单会保留草稿和目标，队列操作结果仍然可见。
- **单页组合挂载**：对于只用一个页面的宿主，`DownloadPanel.View()` 将传输队列与可折叠的引擎设置一并呈现。

`DownloadPanel.TransfersWithSearch(draft, label, start)` 可在新建下载表单中加入宿主提供的本地化操作。`DownloadDraft.HasSource` 同时检查已填链接和已选种子。选择种子时，面板暂存大小受限的文件内容，等待用户明确提交或移除。如果在线的对端明确拒绝列出任务，即使先前已成功读取目标，也会撤销其可选目标。仅连接失败时才保留上次获准的目标，供离线投递使用。

队列筛选器可在进行中、需关注与已结束记录之间切换，仅改变当前视图展示，不修改持久化的任务状态或服务端授权。已暂停任务与待发队列请求在视图中保持可见，等待对端确认的请求保留原始客户端请求号。首次快照读取尚未返回或刷新失败时，面板不显示数量角标与空状态提示，并屏蔽过期的操作按钮，直至下一次刷新成功。

## 磁力候选复核与确认

[磁力检索结果](online-adapters.md)只是待复核的候选。传输服务不会搜索来源或自动提交。`download.MagnetKey` 离线检查下载引擎能否接受该链接：链接必须恰好包含一个十六进制或 base32 形式的 BitTorrent v1 `xt=urn:btih:` 资源标识，并拒绝 Web Seed、来源和节点参数（`ws`、`as`、`xs`、`x.pe`）。两种编码会归一为相同的私密比对键。比对键和链接均不得写入日志、诊断或目录数据。

校验来源后，在窗口线程调用 `DownloadDraft.Prefill(link, replace)`。提交进行中，或草稿已有链接或种子而 `replace` 为 false 时，它返回 `ErrConflict`，因此替换已有输入前应先征得用户同意。预填保留目标和队列筛选，不启动传输。`DownloadDraft.ClearPrefill` 只清除仍与复核内容相符的预填链接。锁定时应丢弃整份草稿。

`Center.ReviewMagnets` 返回当前可选目标，以及从比对键到匹配队列项的私密映射。它比对本机的本地任务和待发队列，已排队的 `.torrent` 内容按信息哈希比对，且从不读取对端投递进来的链接。用户明确确认目标后，才使用新生成的不透明请求号调用 `Center.ConfirmMagnet`，重试时沿用原请求号。正常投递前，它会再次检查来源、当前授权和根目录保护（`ErrGuarded`）、设备能力（Android 本机目标缺少内置引擎时返回 `ErrEngine`）以及重复任务。已有匹配任务时随 `ErrConflict` 一并返回。匹配任务可能位于当前无法连接的对端时返回 `ErrOffline`，避免产生重复任务。本地任务和待发请求的加密载荷仍在时可据此匹配。投递成功或清除载荷后，发起端仅在本次运行期间于内存中识别其提交且仍可见的任务。对端不会公布资源标识。`DownloadPanel.Queue(draft, item)` 显示聚焦于刚确认请求的队列。请为它传入单独的草稿，以便返回后保留窗口原有的表单和筛选。

## 协议与投递

已配对节点在解除配对前对常规本地媒体库拥有下载权限。`Node.SetDownloadGrant` 与 `PUT /api/v1/peers/{nodeID}/downloads/{libraryID}` 为兼容而保留，并始终维持已配对授权有效。在 `stream` 与 `sync` 之间切换媒体库模式不会影响已排队的下载任务。

跨设备委派通过绑定证书指纹的双向 TLS 1.3 访问 `/peer/v1/downloads/`。调用方身份始终取自已钉扎的会话，而非请求体：

| 路由端点 | 功能说明 |
|---|---|
| `GET /peer/v1/downloads/targets` | 列出允许投递的常规本地媒体库（返回 `libraryId`、`name` 与暂停保护标记 `guarded`） |
| `POST /peer/v1/downloads/tasks` | 按 `(caller, clientRequestId)` 幂等创建或核对下载任务 |
| `GET /peer/v1/downloads/tasks` | 列出已认证对端投递、且所在媒体库仍对其开放的任务 |
| `POST /peer/v1/downloads/tasks/{id}/{action}` | 对调用方自己的任务执行 `pause`、`resume`、`cancel` 或 `retry` |
| `DELETE /peer/v1/downloads/tasks/{id}` | 清除已结束的任务记录，同时保留去重键与已入库的媒体文件 |

带查询字符串、包含未知 JSON 字段或请求体超过 8 MiB 的请求返回 `400`。缺少授权返回 `403`。同一调用方用相同 `clientRequestId` 提交不同内容时返回 `409`。处于根目录健康保护暂停状态的媒体库以 `423 Locked` 拒绝任务写入。任务状态构成公开的协议词汇：`queued`、`running`、`paused`、`failed`、`cancelled`、`completed`、`seeding`、`publishing`、`import_failed` 和 `waiting_wifi`。发起端的待发队列项在发送前显示 `queued_for_peer`，在目标确认前显示 `confirming`。

发往远端节点的委派在目标设备确认前加密保存在 `download_outbox` 中。每次发送前，发起端都会刷新目标节点的最新媒体库列表与授权状态，并删除目标已不再开放的媒体库对应的排队项。尚未发出的请求可原子转移为本机任务。一旦开始发送，任何结果不明的网络错误都会使用原 `clientRequestId` 与目标节点对账，确保不会重复创建任务。每次对端调用的时限为 20 秒，且不跟随重定向。

`download.Host.BeginTransfer` 为下载、委派发送和发送前的目标刷新分配传输租约。队列使用回调返回的上下文，在操作结束或准入被拒时调用完成函数。查看队列、界面刷新和本地发布不会单独申请租约。`core.Node` 将此回调接到 `Node.BeginNetworkTask`。

## 执行

受 Bearer 令牌保护的本机 API 在 `/api/v1/downloads/` 下提供 `targets`、`tasks` 与 `outbox` 路由，可通过可选的 `peer` 查询参数向指定对端投递或控制任务。错误映射为 `400`（请求无效）、`403`（无授权）、`409`（冲突或引擎不可用）、`423`（媒体库受保护）和 `503`（对端离线）。

- **提交任务**：在不超过 8 MiB 的 JSON 请求体中提供 `clientRequestId`、`libraryId`，以及 `uri`（`http://`、`https://` 或 `magnet:`）或 base64 编码的 `torrent` 种子（编码前不超过 4 MiB）二者之一。直链必须指向公网地址或带点的主机名，单标签名称以及 `.local`、`.localhost` 名称会被拒绝。
- **待发队列操作**：调用 `POST /api/v1/downloads/outbox/{id}/local?library=...` 将未发出的委派转为本机媒体库任务，或使用 `retry`、`cancel` 管理排队项。对端协议不提供任何权限管理或待发队列端点。

本地执行严格遵守暂存、续传与引擎隔离规则：

- **托管引擎**：私有 `aria2c` 进程仅在有任务时运行，最后一个任务结束后即停止。每次启动都生成新的随机 RPC 密钥，并监听临时 IPv4 回环端口。密钥写入仅所有者可读的临时配置文件，从不出现在命令行中，启动后即删除该文件。配置会关闭 IPv6、DHT、对端交换（PEX）与本地对端发现（LPD），清除 `*_proxy` 环境变量，并让引擎随宿主进程退出。Windows 上会隐藏控制台窗口。关闭时最多等待四秒让控制文件落盘，然后终止引擎。
- **HTTP 直链**：直链下载对每次连接自行解析地址，只连接不属于本机的公网地址。重定向最多八跳，且不会从 HTTPS 降级为 HTTP。仅当响应具备强校验标识（`ETag` 配合 `If-Range`）时才允许断点续传。若上游的强 `ETag` 在传输中途变化，当前分段请求会中止，下次重试时清除过期的部分文件与控制文件。
- **桌面引擎查找与私有安装**：`download.FindEngine` 依次探测用户自定义路径、`<dataDir>/bin/aria2c`、应用随包目录、常见 macOS 与 Linux 包管理前缀（`/opt/homebrew/bin`、`/usr/local/bin`、`/usr/bin`、`/opt/local/bin`）以及 `PATH`。`download.Install` 仅在用户明确请求时，为 x64 或 ARM64 架构的 Windows、macOS、Linux 下载固定版本的 Motrix `aria2` 构建（`download.DesktopVersion`，`1.37.0-motrix.30`）。它会校验归档的 SHA-256 摘要以及解压后 PE、Mach-O 或 ELF 可执行文件的类型与架构，且从不覆盖内容不同的已有文件。`Center.Remove` 只删除私有副本，且仅在没有任务使用引擎时执行。
- **外部 RPC 边界**：外部 `aria2` RPC 端点必须使用 `/jsonrpc` 路径并走 HTTPS，或以明文 HTTP 指向回环、私有或 `localhost` 地址。在桌面端，它会把本机提交的任务转交外部服务器存储，RPC 密钥保存在 `platform.SecretStore` 中。来自已配对节点的委派始终由接收端自己的托管引擎或 HTTP 直链回退执行。本模块从不关闭外部服务器，也不修改其全局限速。
- **BitTorrent 隔离与做种上限**：托管 BT 任务先获取元数据，核验信息哈希与相对路径，并剥离 Web Seed 和种子内嵌的 DHT 节点。Tracker 通告经过本机回环桥接器，只转发标准通告字段，并且只返回公网 IPv4 紧凑格式的节点，丢弃私有、本地和本机地址。私有种子只使用自带 Tracker。公开种子会追加已保存的 Tracker 列表，若种子本身没有 Tracker，则使用少量内置的公共默认值。`download.RefreshTrackers`（`Center.UpdateTrackers`）仅在用户明确请求时通过 HTTPS 读取 `ngosang/trackerslist` 的精选列表，最多保留 128 条。并发任务数范围为 `1–8`（默认 `3`），单任务节点数上限为 `10–200`（默认 `55`），速度设为 `0` 表示不限速。做种默认关闭，三个档位分别搭配时长与分享率（`15` 分钟或 `0.5`、`60` 分钟或 `1`、`180` 分钟或 `2`），先达到任一条件即停止。
- **`.owner` 归属核验与零覆盖入库**：进行中的传输位于 `<libraryRoot>/<Host.Staging>/downloads/<taskID>`。扫描和整理流程都会跳过这个隐藏的暂存目录。每个任务目录都带有一份 `.owner` 归属凭据，用设备的队列密钥加密封装，并绑定媒体库、根目录与任务 ID。中断的传输只会在能证明调度器归属的目录中续传。暂存目录内出现符号链接或特殊文件时即被拒绝，清理时也绝不导入或删除无法证明归属的既有目录。完成的文件入库前，节点会再次核验媒体库授权，以及已打开的根目录和暂存目录是否仍为同一目录。入库从不覆盖已有的目标文件。做种期间保留指向暂存文件的硬链接；卷不支持硬链接时，改用宿主提供的校验复制（`Host.CopyVerified`）。发布凭据让中断的入库可以继续完成而不产生重复文件。

## Android 构建与运行

Android 采用单一全功能构建。`download/transferhost` 的 Gradle 模块从 `MEDIA_JNI_LIBS`（或旧变量 `MEDIA_ARIA_JNI`，默认 `build/full/jniLibs`）打包两个 16 KB 对齐的原生二进制：

- **内置 Bionic PIE `aria2c`（`tools/build_android_aria2.sh`）**：设置 `ANDROID_NDK_HOME` 后运行 `bash tools/build_android_aria2.sh [outDir] [abi...]`。脚本支持 `arm64-v8a`（默认）和 `x86_64`。它会校验 `zlib 1.3.1`、`OpenSSL 3.5.10` 与 `aria2 1.37.0` 源码的 SHA-256 摘要，以 Android API 26 为目标静态链接 zlib 与 OpenSSL，默认把位置无关可执行文件以 `libaria2c.so` 写入 `build/full/jniLibs/<abi>`。随后检查动态依赖仅限 `libc`、`libdl`、`liblog` 和 `libm`，且每个 ELF 加载段都按 16 KB 对齐。`SOURCE_CACHE` 可复用已校验的源码归档，`JOBS` 设置并行编译数。
- **内置进程内 EasyTier FFI（`tools/build_android_easytier.sh`）**：安装 `cargo` 与 `rustup` 后，向同一 `jniLibs` 目录运行 `bash tools/build_android_easytier.sh`。脚本默认以 API 29（`ANDROID_API`）编译固定版本的 EasyTier `v2.7.2`（`easytier-ffi`，可用 `EASYTIER_TAG` 覆盖），生成 16 KB 对齐的 `ET_DYN` 共享库（`libeasytier_ffi.so`），用于免 VPN 的 `no_tun` 独立 EasyTier 组网。`EASYTIER_BUILD_CACHE` 用于保留源码检出与 Cargo 目标目录。外部构建时，将 `MEDIA_JNI_LIBS`（或 `MEDIA_ARIA_JNI`）指向 `jniLibs` 的绝对路径，并开启原生库解压，因为 `aria2c` 从应用的原生库目录运行。分发二进制包时须随附完整的对应源码、构建脚本与许可声明。

`Engine.BindAndroid` 在调度器启动前接入 `transferhost.Host`，并为内置引擎提供由 Conscrypt 与系统证书库生成的 CA 证书包。`core.DownloadService.Start(ctx, localName, notification)` 以宿主提供的本地化名称在 `<dataDir>/downloads` 创建专用的设备媒体库，清理离线播放缓存不会影响该库。Android 只支持托管引擎和 HTTP 直链，外部 RPC 是桌面端设置。

“仅限 Wi-Fi 传输”默认开启（`Settings.MobileWifiOnly`）。`transferhost.Host.WiFi` 仅在不经过蜂窝网络的 Wi-Fi 下返回真，等待中的任务显示 `waiting_wifi`。`dataSync` 前台服务（`transferhost.Host.Foreground`）仅在本机传输实际进行时显示宿主提供的通用本地化文案；系统数据同步服务超时会暂停进行中的任务，直至用户恢复。手动归档（`transferhost.Host.ChooseTree`、`transferhost.Host.Archive`）会把文件复制到用户通过 Storage Access Framework 授权的文档目录树，校验 SHA-256 摘要，并保留私有目录中的原文件。
