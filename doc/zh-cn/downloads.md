# 下载

MyGo-MediaCore 提供统一的传输与委派下载服务（涵盖 `download`、`download/transferhost`、`core.DownloadService` 与 `mediagui.DownloadPanel`），统一支持私有托管 `aria2c` RPC、外部 `aria2c` RPC、HTTP/HTTPS 直链下载以及基于双向 TLS 的跨设备委派投递。

[磁力检索接口](online-adapters.md)仅定义候选结果。下载服务不会搜索来源或自动提交。`download.MagnetKey` 离线检查下载引擎是否支持该链接，将十六进制和 base32 表示的同一 v1 资源归一为相同的私密比对键。比对键和链接均不得写入日志、诊断或目录数据。校验来源后，在窗口线程调用 `DownloadDraft.Prefill`。已有输入时应先询问是否替换。预填保留目标和队列筛选，不启动传输。

`Center.ReviewMagnets` 返回当前可选目标和队列中的匹配任务。用户明确确认目标后，才使用新生成的随机请求号调用 `Center.ConfirmMagnet`，重试沿用原请求号。提交前再次检查来源、当前授权、存储保护、设备能力和重复任务，随后走常规投递流程。已有匹配任务时随 `ErrConflict` 一并返回。本地任务和待发请求的加密载荷仍在时可据此匹配。投递成功或清除载荷后，发起端在本次运行期间仍可识别其提交的可见任务。对端不会公布资源标识。`DownloadPanel.Queue` 可按客户端请求号突出显示任务，保留常规表单和筛选。

宿主负责注入已认证的调用方身份、当前媒体库授权、根目录健康检查、隐藏暂存目录名、本地扫描入库回调与系统凭据存储钩子；远端对端节点仅提交目标 `libraryId`、幂等请求号 `clientRequestId` 以及单一来源（下载链接或受大小限制的 `.torrent` 种子内容）。对端绝无法指定本机文件路径、可执行程序名、引擎启动参数或 RPC 密钥。设备完成配对后默认对常规本地媒体库（排除内部 `<dataDir>/cache/offline` 离线缓存）开启 `can_download` 授权；解除配对则立即撤销访问权限并作废待发请求。

## 窗口接入

宿主既可将下载队列与引擎设置拆分到不同页面，也可挂载传统的单页组合面板：

- **队列与设置分离挂载**：在应用下载页挂载 `DownloadPanel.Transfers(draft)`，在应用统一设置页挂载 `DownloadPanel.Preferences()`。外层滚动容器由宿主持有，多语言文案通过 `DownloadPanel.Text` 回调提供。每个窗口传入一份独立的 `&mediagui.DownloadDraft{}`，以便在切换查看设置再返回后保留尚未提交的链接与目标库选择；草稿仅驻留在内存中，应用锁定或离开下载流程时应立即丢弃，且外部 RPC 密钥仅存在于当前挂载的设置编辑器内。队列为空时，新建表单自动展开。已有任务时，展开目标摘要即可添加下载。收起表单会保留草稿和目标，队列操作结果仍然可见。
- **单页组合挂载**：对于在单一页面整合队列与引擎选项的宿主，`DownloadPanel.View()` 继续提供带折叠设置的组合视图。

`DownloadPanel.TransfersWithSearch` 可在新建下载表单中加入宿主提供的本地化操作。`DownloadDraft.HasSource` 同时检查已填链接和已选种子。选择种子时，面板暂存大小受限的文件内容，等待用户明确提交或移除。`DownloadDraft.ClearPrefill` 只会清除仍与复核内容相符的预填磁力链接。锁定时应丢弃整份草稿。如果对端明确拒绝列出任务，即使先前已成功读取目标，也会撤销其可选目标。仅连接失败时才保留上次获准的目标，供离线投递使用。

队列筛选器可在进行中、需关注与已结束记录之间切换，仅改变当前视图展示，不修改持久化的任务状态或服务端授权。已暂停任务与待发队列请求在视图中保持可见，等待对端确认的请求保留原始客户端请求 ID。首次快照读取尚未返回或刷新失败时，面板不显示数量角标与空状态提示，并屏蔽过期的操作按钮，直至下一次刷新成功。

## 协议与投递

已配对节点在解除配对前默认对常规本地媒体库拥有下载权限；`Node.SetDownloadGrant` 与 `PUT /api/v1/peers/{nodeID}/downloads/{libraryID}` 保留向后兼容并维持已配对授权有效。在 `stream` 与 `sync` 之间切换媒体库同步模式不会中断已排队的下载任务。

跨设备委派请求通过绑定证书指纹的双向 TLS 1.3 访问 `/peer/v1/downloads/`：

| 路由端点 | 功能说明 |
|---|---|
| `GET /peer/v1/downloads/targets` | 列出允许投递的常规本地媒体库（返回 `id`、`name` 与暂停保护标记 `guarded`） |
| `POST /peer/v1/downloads/tasks` | 按 `(caller, clientRequestId)` 幂等创建或核对下载任务 |
| `GET /peer/v1/downloads/tasks` | 列出当前已认证调用方投递的任务记录 |
| `POST /peer/v1/downloads/tasks/{id}/{action}` | 对调用方自己的任务执行 `pause`、`resume`、`cancel` 或 `retry` |
| `DELETE /peer/v1/downloads/tasks/{id}` | 清除已结束的任务记录，同时保留去重键与已入库的媒体文件 |

处于根目录保护暂停状态的媒体库会以 HTTP `423 Locked` 拒绝新写入。同一调用方使用相同 `clientRequestId` 提交不一致的请求体会被直接拒绝。

发往远端节点的请求在获得目标设备确认前加密保存在本地 `download_outbox` 表中。每次发送前，发起端都会刷新目标节点的最新媒体库列表与授权状态。尚未发出的请求可通过事务原子转移为本机任务；一旦网络传输已发起但结果不明，重试时必须使用原 `clientRequestId` 与目标节点对账，防止重复创建任务。

宿主可通过 `download.Host.BeginTransfer` 为下载、委托发送和发送前的目标刷新分配传输租约。队列使用回调返回的上下文，在操作结束或准入被拒时调用完成函数。查看队列、界面刷新和本地发布不会单独申请租约。嵌入 `core.Node` 时由 `Node.BeginNetworkTask` 提供此回调。

## 执行

受 Bearer 令牌保护的本机 API 在 `/api/v1/downloads/` 下提供 `targets`、`tasks` 与 `outbox` 路由，支持通过可选的 `peer` 查询参数向指定对端投递或控制任务：

- **提交任务**：提供 `clientRequestId`、`libraryId`，并任选传入 `uri`（`http://`、`https://` 或 `magnet:`）或 base64 编码的 `torrent` 种子（编码前原始体积不超过 4 MiB）。
- **待发队列操作**：调用 `POST /api/v1/downloads/outbox/{id}/local?library=...` 将未发出的请求转为本机媒体库任务，或使用 `retry`、`cancel` 管理队列项。对端 `/peer/v1/*` 协议不暴露任何权限配置或待发队列管理端点。

本地下载执行层严格实施暂存隔离、强校验断点续传与外部进程边界：

- **托管 RPC 与 HTTP 直链**：私有托管 `aria2c` 每次启动均生成全新的随机 RPC 密钥并绑定临时 IPv4 回环端口（在 Windows 上自动隐藏控制台窗口）。HTTP 直链在每次连接与重定向时都会校验目标地址，且仅在响应具备强校验标识（`ETag` / `If-Range`）时才允许断点续传；若上游资源的强 `ETag` 发生变化，当前分段请求会立即中止，下次重试前自动丢弃过期的临时分片与控制文件并重新拉取完整新文件。
- **桌面引擎查找与按需私有安装**：`download.FindEngine` 依次探测用户自定义路径、`<dataDir>/bin/aria2c`、应用随包目录、常见 macOS/Linux 包管理前缀（`/opt/homebrew/bin`、`/usr/local/bin`、`/usr/bin`、`/opt/local/bin`）以及系统 `PATH`。`download.Install` 仅在用户显式触发时下载固定版本的 Motrix `aria2` 归档（`1.37.0-motrix.28`），在落盘前同时校验压缩包 SHA-256 摘要与解压后 PE/Mach-O/ELF 可执行文件头架构。
- **外部 RPC 边界**：配置外部 `aria2` RPC 地址后，仅由该设备本机提交的本地任务会发往该外部服务器存储（RPC 密钥保存在 `platform.SecretStore` 中）；来自已配对节点的委派任务始终使用接收端自己的托管引擎或 HTTP 直链回退执行。
- **BitTorrent 隔离与做种上限**：托管 BT 任务先获取并核验元数据信息哈希与相对文件名，剥离 Web Seed，关闭直接 DHT、对端交换（PEX）与本地对端发现（LPD），并通过本机回环桥接器发起 Tracker 通告。私有种子仅访问自带 Tracker；公开种群可在用户显式触发时调用 `download.RefreshTrackers` 通过 HTTPS 从 `ngosang/trackerslist` 更新 Tracker 列表。并发任务数范围为 `1–8`，单任务连接数上限为 `10–200`，限速设为 `0` 表示不限速；做种默认关闭，可选档位为 `15`、`60`、`180` 分钟或分享率 `0.5`、`1`、`2`，先达到任一条件即自动停止。
- **`.owner` 暂存归属核验与零覆盖入库**：下载中的临时文件隔离在扫描目录之外的隐藏暂存区（`domain.Hidden("staging")`）。每个任务子目录都写入绑定设备、媒体库、根目录与任务 ID 的 `.owner` 归属文件：中断任务仅在校验归属有效时才允许续传，入库与清理流程绝不触碰无法证明归属的既有目录。完成下载准备入库前，节点会再次核验媒体库授权与挂载健康状态，严禁覆盖任何已有目标文件，并在做种未结束前通过硬链接维持暂存文件引用。

## Android 构建

Android 端统一采用单一全功能构建，将两枚 16 KB 页对齐的原生二进制统一打包进 `MEDIA_JNI_LIBS`（或兼容环境变量 `MEDIA_ARIA_JNI`，默认 `build/full/jniLibs`）：

- **内置 Bionic PIE `aria2c`（`tools/build_android_aria2.sh`）**：设置 `ANDROID_NDK_HOME` 后运行 `bash tools/build_android_aria2.sh`。脚本依次校验 `zlib 1.3.1`、`OpenSSL 3.5.10` 与 `aria2 1.37.0` 源码归档 SHA-256 摘要，基于 Bionic 编译位置无关可执行文件（默认输出至 `build/full/jniLibs/arm64-v8a/libaria2c.so`），并自动检查动态依赖与 16 KB ELF 加载段对齐。
- **内置进程内 EasyTier FFI（`tools/build_android_easytier.sh`）**：向同一 `jniLibs` 目录运行 `bash tools/build_android_easytier.sh`，从固定版本 EasyTier `v2.7.2` 编译 16 KB 对齐的 `ET_DYN` 共享库（`libeasytier_ffi.so`）以支持免 `VpnService` 的 `no_tun` 独立组网。外部构建可将 `MEDIA_JNI_LIBS`（或 `MEDIA_ARIA_JNI`）指向 `jniLibs` 绝对路径并开启原生库解压；分发包含上述独立程序的二进制包时须随附对应完整源码、构建脚本与许可声明。

在 Android 设备上，默认开启“仅限 Wi-Fi 下载”（`transferhost.Host.WiFi`）。前台服务通知（`transferhost.Host.Foreground`）仅在本机下载任务处于活跃传输时显示通用本地化文案；遇到系统数据同步前台服务时限时会自动暂停任务，等待用户恢复。设备本地下载库与离线播放缓存相互独立，清理离线缓存不会误删已下载文件；用户执行手动归档（`transferhost.Host.ChooseTree`、`transferhost.Host.Archive`）时，会将文件复制到经 Storage Access Framework 授权的目录树中并校验摘要一致性，同时保留私有目录内的原文件。
