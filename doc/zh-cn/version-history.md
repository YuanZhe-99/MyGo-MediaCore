# 版本历史

## v0.7.1

- 宿主可为同一站点、同一 HTTPS 主机上的其他作品复用已通过的[验证会话](user-guide.md#人工验证后继续检索元数据)。闲置 15 分钟后会话失效。每部作品仍单独请求并核对身份。
- 待处理的连接检查不再占用首次作品查询。隔离视图可从获准的账号页返回原请求。Android 支持这些跳转，并可在不导出凭据的情况下卸载闲置文档。
- 相同元数据候选保留原有待审核记录或处理决定。后台补全跳过待审核及已审核作品。
- 桌面网页视图由宿主控制动态页面的等待时间，避免脚本计时器受限时长时间卡住。
- 已核对 Go `1.27.5`、MyGo `v1.0.0-beta.20`、MyGo-UI `v0.3.1`、MyGo-Network `v0.4.0` 和 MyGo-Helper `v0.1.2`，版本未变。

## v0.7.0

- [直接播放](architecture.md#串流播放与-av1-优化)限制等待首个媒体字节的时间，遇到停顿后优先选择其他已授权路径。宿主可观察读取进度，区分传输中断与拒绝访问。若返回的字节区间、文件总长度或先前报告的摘要不符，播放器会拒绝该响应。
- 实时转码使用更短的 MP4 分片。选源时会考虑发送端的转码能力与实际输出画质。Android 分别报告播放意图、缓冲与结束状态。
- [人工验证](user-guide.md#人工验证后继续检索元数据)后，可在原隔离浏览器会话内继续检索元数据。适配器可在离开详情页前核对刚放行的条目。登录表单、交互式验证和普通页面脚本会分别处理。
- 宿主可为[网站页面与内嵌播放器](online-adapters.md)设置语言和导航规则。其他语言的备选链接和未启用的链接不再覆盖当前路径。
- 升级 MyGo 至 `v1.0.0-beta.20`、AndroidX Media3 至 `1.11.2`、WebKit 至 `1.18.0`、Window 至 `1.5.1`、ZXing Core 至 `3.6.0`，桌面按需安装的 aria2 升至 `1.37.0-motrix.30`。已核对 Go `1.27.5`、MyGo-UI `v0.3.1`、MyGo-Network `v0.4.0` 和 MyGo-Helper `v0.1.2`，版本未变。

## v0.6.0

- 新增[网站播放器独立显示](online-adapters.md)，原地保留播放器控件及其会话。宿主可在读取文档前限时等待动态卡片加载。
- Linux 可按需加载 WebKitGTK 6.0，Android 通过 AndroidX WebKit `1.14.0` 支持隔离浏览和应用内播放。Android 宿主可打开独立验证视图，复查原请求，并在关闭视图时清理浏览数据。详见[内核要求](platform-notes.md)。
- 已核对 Go `1.27.5`、MyGo `v1.0.0-beta.17`、MyGo-UI `v0.3.1`、MyGo-Network `v0.4.0` 和 MyGo-Helper `v0.1.2`，版本未变。

## v0.5.1

- 新增可复用的来源域名策略、隔离会话、网页读取和受限播放中继。原生宿主可以使用系统网页内核并在需要时自动切换到网站播放器。
- 已核对 Go `1.27.5`、MyGo `v1.0.0-beta.17`、MyGo-UI `v0.3.1`、MyGo-Network `v0.4.0` 和 MyGo-Helper `v0.1.2`，版本未变。

## v0.5.0

- 新增[独立用户同看](watchparty.md)，支持限时邀请、绑定证书的播放控制、选择性跟随跳转和重连快照。示例使用三个独立进程和各自的合成视频。
- 新增无需关键词的浏览和分类接口、按来源区分的日期筛选与分页，以及面向本机或配对设备的磁力资源复核和确认流程。
- 按站点和任务保留受阻的资料检索操作。复查后仅续接受影响的作品，包括单项和批次末项，保留字段锁和批次撤销能力。
- 移动端回到前台即使关闭入站访问也会主动恢复配对目录。若授权或目录在传输过程中发生变化，会重新获取清单后再接收相应页面。
- 选源采用有限并发，播放位置已知时重新打开可跳过进度拉取。撤销票据或授权会中断对应串流。转封装与转码的响应头探测无需启动 FFmpeg。
- 已检查 Go `1.27.5`、MyGo `v1.0.0-beta.17` 和 MyGo-Helper `v0.1.2`，版本不变。MyGo-UI 升级至 `v0.3.1`，MyGo-Network 升级至 `v0.4.0`。

## v0.4.0

- 新增 `online` 公共包。宿主可以独立实现在线内容检索、播放源解析或磁力链接检索。提供中英文适配器指南与可运行的离线示例。
- 提供来源标识、翻页、过期时间、链接脱敏和格式检查。没有接入网站，也没有新增网络请求、后台任务、播放或下载入口。现有元数据、同步和存储格式不变。
- 核对 Go `1.27.5`、MyGo `v1.0.0-beta.17`、MyGo-UI `v0.3.0`、MyGo-Network `v0.3.2` 和 MyGo-Helper `v0.1.2`。

## v0.3.3

- 有下载任务时优先显示队列。收起新增任务表单后，当前窗口保留未提交的链接和目标。需要更换目标时会重新显示表单。
- 将下载偏好分组显示，空队列隐藏筛选条件。更新 MyGo-UI 至 `v0.3.0`、MyGo-Network 至 `v0.3.2`，核对 Go `1.27.5`、MyGo `v1.0.0-beta.17` 和 MyGo-Helper `v0.1.2`。

## v0.3.2

- 配对及预览确认后保留验证成功的手填地址。重新配对后，即使证书相同，也会拒绝旧会话迟到的名称和端点更新。
- 主动停止监听时撤回已公告的地址，保留本地覆盖项、独立发现的路径和待发同步请求。离线创建的同步请求可使用同一 ID 重试或取消。
- 候选列表满时尽量保留不同网络的路径。自动探测优先尝试可用 IP，在 IP 无应答时为备用名称预留回退时间。
- 桌面空闲时暂停周期性命令行查询，保留被动监听。往返时间未变化时跳过数据库更新。
- MyGo-Network 升至 `v0.3.1`，MyGo 升至 `v1.0.0-beta.17`。已核对 Go `1.27.5`、MyGo-UI `v0.2.0` 和 MyGo-Helper `v0.1.2`，版本未变。

## v0.3.1

- 修复发起端尚未保存配对时，反向请求可能导致新配对被误删的问题。在此期间，仅对正在配对的证书返回可重试的拒绝响应。访问仍须通过已保存的配对记录校验。
- 已核对 Go `1.27.5`、MyGo `v1.0.0-beta.16`、MyGo-UI `v0.2.0`、MyGo-Network `v0.3.0` 和 MyGo-Helper `v0.1.2`，版本未变。

## v0.3.0

- 新增 `PreviewPairing` 与 `PairWithIntent`，支持预览发现的对端并由用户确认配对。签发邀请的监听器或身份更换后，旧邀请失效。只有核实当前配对已被撤销后才自动清理。
- 端点恢复按配对身份与网络隔离。自动获取的 `.local` 地址只使用当前局域网服务记录，仍支持手填名称。后续检查优先尝试最近验证成功的自动 IP。
- 新增逐网代理选择、原生 IPv4 回环监听回执、远端路由变更后的定向恢复和入站请求有序关闭。宿主可用 `Engine.HasActiveTransfer` 区分正在执行的传输与界面暂留的进度记录。
- 目录通知合并重叠变更，空闲媒体库通过低频复核找回漏报。前台周期维护与恢复请求使用同一调度循环。
- 新增 `fsnotify` `v1.8.0`，MyGo-Network 升至 `v0.3.0`、MyGo-UI 升至 `v0.2.0`、MyGo-Helper 升至 `v0.1.2`。已核对 Go `1.27.5` 与 MyGo `v1.0.0-beta.16`，版本未变。

## v0.2.2

升级至 `MyGo-Network v0.2.1` 与 `MyGo-UI v0.1.3`，彻底消除所有固定 TCP 与 UDP 端口占用（切换至操作系统动态分配并持久化的 TCP 端口以及统一 `_mygo._tcp.local.` mDNS 局域网发现），在 Android 端新增基于随包 16 KB 页对齐 `libeasytier_ffi.so`（`EasyTier v2.7.2`）的进程内 `no_tun` 独立 EasyTier 组网能力，将 Android 构建整合为单一全功能版本（移除 `-tags=store` 渠道拆分），并将组网生命周期与跨通道发现迁移至零轮询的 `bridge.Manager`（`BackgroundSuspend` / `BackgroundPassiveInbound`）与 `peerdisc.Engine`（无需数据库架构迁移）。

将 `config.DefaultPeerListenAddr` 调整为 `"0.0.0.0:0"`（`config.LoadOrCreate` 自动迁移历史默认 `":42891"` / `"0.0.0.0:42891"` / `"[::]:42891"` 至动态端口并保留用户自定义端口），将 `peer.Server.Start` 切换至 `endpoints.ListenDynamicTCP`，在首次分配后自动将实际端口持久化回 `node.json`（`core`）并在端口被占用时自动回退 `:0` 重新分配，移除 `peer`/`core` 中所有硬编码 `:42891` 兜底假设，并将 `peer/discovery.go` 原私有 UDP `:42890` 广播替换为 `MyGo-Network/landisc`（基于共享 `SO_REUSEADDR`/`SO_REUSEPORT` `:5353` 的 `_mygo._tcp.local.` mDNS，带回环监听保护、零后台轮询以及挂起/停止时的 `TTL=0` 告别包与套接字彻底关闭）。

新增 `peer/etffi.go`、`peer/etffi_android.go`（通过 `dlopen("libeasytier_ffi.so", RTLD_NOW)` 绑定 `parse_config`、`run_network_instance`、`retain_network_instance`、`collect_network_infos`、`get_error_msg`、`free_string`）、`peer/etffi_other.go`、`peer.BuildStandaloneEasyTierTOML`（`no_tun = true`、`use_smoltcp = true`、`accept_dns = false`、临时回环 `socks5_proxy` 与 `tcp_whitelist`）、基于 `peerdisc.FormatMeshHostname` 的动态端口组网主机名（`<svc>-<16hex>-<4hexport>`）、多并发独立配置进程级 `Retain` 同步管理、`EasyTierCoreStatus.Bundled`，以及 `NetworkManager.matchOverlayDial` 中的多配置精确 `<peer>.et.net` IPv4 二阶段选路解析。新增 `tools/build_android_easytier.sh`，编译固定版本 EasyTier `v2.7.2` `easytier-ffi` 并通过 `-Wl,-z,max-page-size=16384 -Wl,-z,common-page-size=16384`、`llvm-strip` 与 `llvm-readelf` 校验 16 KB ELF `PT_LOAD` 对齐。移除 `download/full_android.go`、`download/store_android.go` 与 Gradle `store` 排除逻辑，由 `download/transferhost/kotlin/build.gradle.kts` 无条件从 `MEDIA_JNI_LIBS`（回退 `MEDIA_ARIA_JNI` 或 `build/full/jniLibs`）打包 `libaria2c.so` 与 `libeasytier_ffi.so`。

将 `peer.NetworkManager` 重构至 `MyGo-Network/bridge.Manager` + `arbitrator.Arbitrator.ManagerHook` 与 `MyGo-Network/peerdisc.Engine`（零后台定时轮询）：新增 `Node.SetForeground` / `NetworkManager.SetForeground` 驱动 Android `BackgroundSuspend`（后台无活跃传输租约满 15 秒自动关闭 `OpWatch`、暂停独立 EasyTier 与 `_mygo._tcp.local.` mDNS，并经 `androidbridge.IdleSuspendHook()` -> `androidhost.Host.CloseBridge()` -> `MyGoBridgeClient.close()` 解绑 `BridgeService` 以实现 0% 空闲耗电，同时活跃传输租约期间保持在线）；新增限流公开 `GET /api/v1/peer/discover` 与证书绑定校验的 `peer.ProbeDiscover`；扩充 `ServiceRegistration` 元数据（`mygo_node_id`、`node_id`、`display_name`、`platform`、`cert_fp`、`cert_sha256`）；为 `peer.DiscoveredPeer` 新增 `Source`（`"lan"`、`"assistant"`、`"easytier"`）与 `NetworkName`；新增 `NetworkStatus.Suspended` 与按网络分组的 `NetworkStatus.DiscoveredByNetwork`（`NetworkManager.DiscoveredByNetwork`）；新增按需 `Node.RefreshDiscovery` / `NetworkManager.RefreshDiscovery` 并行执行 `<450ms` 局域网 mDNS 查询与有界覆盖网探测；并将 `ResolveTargetAddrs` 接入 `peerdisc.Engine.ResolveNodeID`（`ResolveQuery{Refresh: true}`）。同步更新 `androidhost` Kotlin 桥接（`MyGoIdentityProvider.kt` 10 分钟冷却缓存；`MyGoBridgeClient.kt` 缓存 `isHubInstalled`、单一生命周期真相源 `attachLifecycle`、`wake()` 与 `close()`）并新增 `Host.CloseBridge`（`androidhost.RegisterNetworkBridge` 保持原有双参数签名不变）。已升级 `MyGo-Network` 至 `v0.2.1` 与 `MyGo-UI` 至 `v0.1.3`；已核对 Go `1.27.5`、MyGo `v1.0.0-beta.16` 与 `MyGo-Helper v0.1.1`，版本未变。

## v0.2.1

修复在调用 `Node.StartNetwork()` 之前读取 `Node.NetworkStatus()` 或 `Node.ListPeers()` 时，若已注册会刷新对端状态的 `Node.Subscribe` 回调所触发的无限递归通知风暴（无需数据库架构迁移）。

更新 `Node.NetworkStatus()`（`core/network.go`），在尚未启动 `StartNetwork` 时以严格只读模式构建快照（不挂载任何通知或桥接回调），并更新 `peer.NetworkManager` 在 `Start` 之前的设置方法（`SetProfiles`、`SetUseAppAssistant`、`SetLocalMyGoNodeID`）不再提前触发 `OnStatusChanged`。新增回归测试 `TestNetworkStatusAndListPeersBeforeStartNetworkNeverNotify`（`core`）与 `TestNetworkManagerSettersBeforeStartNeverNotify`（`peer`）。已核对 Go `1.27.5`、MyGo `v1.0.0-beta.16`、`MyGo-UI v0.1.2`、`MyGo-Network v0.1.4` 与 `MyGo-Helper v0.1.1`，版本未变。

## v0.2.0

在 `identity`、`config`、`storage`、`peer`、`streaming`、`core`、`server` 与 `androidhost` 中全面集成 `github.com/YuanZhe-99/MyGo-Network v0.1.4`，新增统一 `4x4` MyGo `NodeID` 身份、`EasyTier MyGo` 应用网络助手协同、桌面端按需独立 `no_tun` EasyTier 组网、共享组网仲裁以及 Android 跨应用 Binder/ContentProvider 网络桥接（完整保留既有 32 位十六进制 `identity.NodeID` 数据库主键与 Ed25519 TLS 1.3 `CertSHA256` 证书钉扎，无缝升级零重配对）。

新增 `media.db` 第 22 步迁移：为 `paired_peers` 增加带部分索引的 `mygo_node_id` 字段，并在迁移与读取阶段自动清理历史残留的融合哨兵地址（`100.100.100.1`、`100.100.100.2`、`100.100.100.53`、`fd4d:7947:6f00::/48`）、RFC 2544 Fake-IP（`198.18.0.0/15`）、链路本地地址 `169.254.0.0/16` 及裸组网 DNS 后缀（`et.net`、`<tailnet>.ts.net`、`mygo.internal`）；同步新增 `EndpointSourceBridge`、`*.mygo.internal` 端点类型识别与 `NormalizePeerAddress` 对 `tcp://` URL 的前缀清理。新增 `identity` 辅助函数（`LocalMyGoNodeID`、`NormalizeMyGoNodeID`、`FormatMyGoNodeID`、`ValidMyGoNodeID`）、对等请求头 `X-MyGo-Node-ID` 交换与既有配对设备自动回填 `mygo_node_id`、`<= 340` 字节二维码预算内的可选 `mg=` 参数、`Node.PairWithPeer` 对 `4x4` `NodeID` 与 URL 的直连配对解析，以及运行时 `NodeID` 收敛热更新（`Node.UpdateMyGoNodeID`、`Node.RefreshMyGoNodeID`）。

将 `peer/netaddr.go` 与双向 TLS 拨号迁移至 `MyGo-Network/netaddr` 与 `MyGo-Network/dialer`（统一过滤代理 TUN、本地化 Hyper-V/容器/虚拟机网桥、融合哨兵、Android 蜂窝 CGNAT `rmnet`/`ccmni`、Fake-IP 段与裸组网 DNS 后缀）。新增 `peer.NetworkManager`（由 `Node.StartNetwork` 与 `/api/v1/network/*` 接口接入），协同管理三层连通能力：（1）`EasyTier MyGo` 应用网络助手（`MyGo-Network/bridge`），支持 `ServiceRegistration` 服务注册、跨共享 EasyTier 与 Tailscale 网络按 `4x4` `NodeID` 实时解析对端、用户态 / Android Mode B 下经回环 SOCKS5 出站拨号、通过 `Server.InjectRawConn` 将 `bridge.ListenInbound` 入站流直接注入 TLS 1.3 mTLS 监听器，以及仅在活跃远端播放（`streaming.Manager.SetLeaseAcquireFunc`）、文件同步与下载待发投递期间持有短时 `bridge.Lease` 租约；（2）桌面端按需内置独立 `no_tun` EasyTier（`MyGo-Network/etcores` `v2.7.2`），使用只写 `SecretStore` / `0600` 私有回退存储、`ET_NETWORK_SECRET` 环境变量隔离、临时回环 SOCKS5 与 `--tcp-whitelist`、同时通告 `<hostname>.et.net` 与虚拟 IPv4，并由 `MyGo-Network/arbitrator` 按 `PublicNetID` 冲突自动委托暂停（含 3 秒断连防抖恢复），Android 上明确报告为仅桌面端托管（`unsupported`）；（3）保留既有三梯队直连 IP 与局域网端点。同步在 `DiagnosticsBundle.Network` 中输出脱敏组网状态。

扩展 `androidhost`，新增 `MyGoCertAllowlist.kt`（预置四枚官方签名 SHA-256 指纹白名单）、导出 `${applicationId}.mygo.netid` 的 `MyGoIdentityProvider.kt`（双重发现、无锁 IPC、`Binder.clearCallingIdentity()`、绑定本机 `ANDROID_ID` 的双向 `最早时间戳胜出` 收敛、`onConverged` 与 `onActivityResumed` 刷新）、`MyGoBridgeClient.kt`（Binder `Os.socketpair` 文件描述符）、`MyGoNetworkSnapshot.kt`（`ConnectivityManager` 链路快照）、合并清单 `<queries>` 与 `<provider>`、重新生成的 `//mygo:native` 绑定（`ResolveNodeID`、`WatchNodeID`、`OpenBridgeFD`、`LinkSnapshotsJSON`）以及 `androidhost.RegisterNetworkBridge`。新增 `MyGo-Network v0.1.4` 依赖；已核对 Go `1.27.5`、MyGo `v1.0.0-beta.16` 与 `MyGo-UI v0.1.2`，版本未变。

## v0.1.12

修复 `core` 中 `TestStreamModeZeroLocalLibraryProgressForceFlushFailoverAndHeadProbe` 在 `-race` 与 `CGO_ENABLED=0` 下的后台协程竞态：新增内部 `Node.pairSyncDone` 计数等待双端首次配对异步 `syncNewPeerAsync` 完成后再执行显式故障切换推送断言，为测试模拟时钟加上互斥锁，并使用已关闭的临时回环端口构造故障切换地址。已核对 Go `1.27.5`、MyGo `v1.0.0-beta.16` 与 `MyGo-UI v0.1.2`，版本未变。

## v0.1.11

强化跨设备播放进度同步、纯串流（`Stream`）模式按需用户数据拉取、远端 `HEAD` 字节范围探测与观看历史墓碑复制，覆盖 `backup`、`core`、`peer` 与 `streaming` 包，并将 `MyGo-UI` 升级至 `v0.1.2`（无需数据库架构迁移）。

新增 `backup.RegisterPeerRoutesWithNotify`，使入站 `POST /peer/v1/userdata/push` 在写入变更时即时触发宿主通知回调（`Node.notify`）；为 `PushUserdataToPeer` 与 `SyncUserdataFromPeer` 补齐 `第一梯队 > 第二梯队 > 第三梯队` 多地址故障切换（`RankedEffectiveAddresses`）与对端在线时间戳刷新，并在对端已授权媒体范围内放行 `/peer/v1/userdata/*` 中的 `"watch_history"` 墓碑同步。新增 `Node.UpdateEditionProgressWithOpts` 并在 `Node.UpdateEditionProgress` 默认启用 `ForceFlush: true`，确保暂停、拖动或退出时的显式进度保存即便时间差很短也会写入 `userdata_oplog`。在 `GetWorkDetail`、远端作品详情水合与 `OpenPlaybackSession` 中于调用 `ResolveEditionProgress` 前接入有界按需拉取，在本地及远端详情响应中从单段 `MediaFile.DurationMs` 回填缺失的 `Edition.DurationMs`，将对端地址判空统一迁至 `EffectiveAddresses`，为 `ResolveLocalStreamFile` 补充确定性容器 MIME 兜底，并更新 `streaming.Manager` 的 `ModeDirectPlay` 代理以正确转发 HTTP `HEAD` 请求且不复制响应体。已将 `MyGo-UI` 升级至 `v0.1.2`；已核对 Go `1.27.5` 与 MyGo `v1.0.0-beta.16`，版本未变。

## v0.1.10

强化远程播放断流自愈、实时转码起始时间偏移定位、跨设备同时间轴进度解析、Android ExoPlayer 错误态恢复以及 `Node.Close` 后台循环等待（无需数据库架构迁移）。

`streaming.Manager` 现通过 `SetPeerLookup` 动态刷新对端最新端点列表，在上游地址断连时跨 `第一梯队 > 第二梯队 > 第三梯队` 多地址自动故障切换并驱逐半开失效连接池，新增响应体单次读取空闲看门狗以便在 TCP 静默挂死时及时中断连接而非永久卡住播放器，并将 `?startMs=`（`Ticket.StartMs`）转发至 `peer.ServeLiveStreamAt` / `peer.BuildFFmpegLiveArgsAt`（在 `-i` 前注入 `-ss` 快速关键帧定位）。新增 `Store.ListMediaProgress` 与 `Node.ResolveEditionProgress`（接入 `GetWorkDetail`、远端作品详情水合与 `ResolvePlaybackSourcesWithCaps`），使未开启双向 `Sync` 的设备经 `userdata_oplog` 同步、持有不同随机 `EditionID` 的播放进度能够自动匹配到经核验的同时间轴（`SameTimeline`）版本，同时绝不跨不同剪辑版本串用进度。更新 `androidhost` `AndroidExoPlayerView`（`play` 与 `seekTo`），在流异常落入 `Player.STATE_IDLE` 后自动重新 `prepare()` 并在恢复 `Player.STATE_READY` 时清空 `lastError`。将 `watcher`、后台同步与后台刮削循环统一纳入 `Node` 后台等待组，确保 Windows 下 `Node.Close` 在关闭数据库句柄前排空所有 SQLite 读取协程。已核对 Go `1.27.5`、MyGo `v1.0.0-beta.16` 与 `MyGo-UI v0.1.1`，版本未变。

## v0.1.9

修复 `core` 中离线单边解绑生命周期测试在 `-race` 下的后台协程竞态：在模拟对端离线期间完整关闭并重新打开节点（`Node.Close` / `Open`），避免后台主动同步协程在唤醒断言前先行触发自动清理。已核对 Go `1.27.5`、MyGo `v1.0.0-beta.16` 与 `MyGo-UI v0.1.1`，版本未变。

## v0.1.8

在 `storage`、`peer`、`peersync`、`core` 与 `server` 中新增双端对称解绑、双向 `sync → stream` 降级收敛、重配对会话重置以及同步错误自动自愈与手动清除能力（无需数据库架构迁移）。

新增已鉴权 `POST /peer/v1/unpair`（`peer.NotifyUnpair` 与 `peer.Server.SetOnUnpaired`）及结构化 `HTTP 403 {"error":"peer_revoked"}` 识别（`peer.IsPeerRevokedBody`），使移除设备时在线对端即时对称解绑，离线对端在证书钉扎连接上收到 `peer_revoked` 后自动清理失效配对并回调宿主通知（`Node.SetPeerRevokedNotifier`），同时双方本地媒体文件均完好保留。新增事务化 `Store.ResetPeerSessionOnPair` 并在 `/peer/v1/pair` 双端调用，确保重新配对时重置残留同步权限、状态、请求、挂起冲突与目录/用户数据游标回到干净的 `stream` 模式，同时保留第一梯队本机手动覆盖地址（并先刷出配对 HTTP 200 响应再触发 `onPaired`，在首次配对同步窗口内跳过误判自动撤销）。将 `sync` 降级回 `stream`（`Engine.SetPeerLibraryMode`、`Node.DowngradePeerAllSyncToStream` 与 `POST /api/v1/peers/{nodeID}/downgrade-stream`）现通过 `/peer/v1/sync/guard` 推送 `GuardActionUnlinked` 实现双方对称降级，并在离线重连读取 `GET /peer/v1/sync/libraries` 时自动收敛，同时清空残留错误、游标与挂起请求。

新增针对卡死同步错误与告警的自愈与显式清理接口：`Store.DismissTask` / `Node.DismissTask`（`DELETE /api/v1/tasks/{taskID}`）、`Store.ClearAttentionTasks` / `Node.ClearAttentionTasks`（`POST /api/v1/tasks/clear-attention`）、同步恢复/解绑/移除设备时自动消解陈旧同步任务（`ResolveSyncTasksForLibrary`）、`Engine.ClearPeerLibraryError` / `Node.ClearSyncPeerLibraryError`（`POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/clear-error`）、`Store.DismissOrphanedLocalGuard` / `Node.DismissOrphanedLibraryGuard`（`POST /api/v1/sync/libraries/{libraryID}/dismiss-guard`）、移除设备时自动裁剪 `sync_library_guards` 中的失效节点引用（`PrunePeerFromSyncGuards`）、拉取周期与待审核处理/忽略时联动清理已解除的路径冲突 `sync_deferred_ops`、仅针对远端来源 `paused_warning` 镜像的离线重连对账（本机磁盘保护绝不自动恢复），以及覆盖目录 + 双向同步库 + 用户数据的完整同步入口 `Node.SyncAllNow`（`FullSyncSummary`）。已核对 Go `1.27.5`、MyGo `v1.0.0-beta.16` 与 `MyGo-UI v0.1.1`，版本未变。

## v0.1.7

在 `peer`（`netaddr.go`）中新增本地无效地址过滤，直接剔除常见代理 TUN 网卡（`Meta`、`Mihomo`、`Clash`、`sing-box`、`Surge` 及 `/30`–`/32` 点对点代理子网）、RFC 2544 Fake-IP 段（`198.18.0.0/15`）、组网内置 DNS 地址（`100.100.100.100` / `100.100.100.101`）与容器/虚拟机隔离网桥，同时保留物理局域网与有效组网网段（含 macOS `utun` 上的 Tailscale 与 EasyTier 网段）。新增经本机核验的 mDNS（`<hostname>.local`）、Tailscale MagicDNS（经本机 `100.100.100.100:53` PTR 及 CLI 兜底获取 `*.ts.net`）与 EasyTier MagicDNS（经本机 `100.100.100.101:53` PTR、`easytier-cli` 兜底及接收端本地 PTR 补全获取 `*.et.net` / 自定义后缀）域名自动识别，以及穿透代理 Fake-IP 劫持的双向 TLS 拨号器。新增 `media.db` 第 21 步迁移，将 `paired_peers` 拆分为第一梯队本机手动覆盖（`manual_addresses_json`）与第二/三梯队对端分享手动或自动识别端点（`remote_endpoints_json`，迁移时直接清理 Fake-IP / 保留段并将历史域名无损保留为手动），同步增加二维码 `<= 340` 字节截断保护、本机对外手动地址或网卡变更时的 `POST /peer/v1/device/endpoints` 主动推送、严格的 `第一梯队 > 第二梯队 > 第三梯队` 选路与跨梯队故障切换、本机 IP 碰撞与证书冲突自动地址直接剔除、`POST /api/v1/peers/endpoints/refresh`、`PUT /api/v1/peers/{nodeID}/addresses` 的 `manualAddresses` 支持及 `Node.ExportDiagnosticsBundle` 脱敏 `localEndpointCounts`。已升级 MyGo 至 `v1.0.0-beta.16`；已核对 Go `1.27.5` 与 `MyGo-UI v0.1.1`，版本未变。

## v0.1.6

新增 `ffmpegbin` 包，统一桌面端 FFmpeg 与 FFprobe 的解析与发现逻辑（按优先级检查自定义路径、私有托管 `<dataDir>/bin`、随包目录、`PATH`、最新 Windows 注册表 HKCU/HKLM `Path` 及 WinGet/Scoop/Chocolatey 目录、以及 macOS/Linux Homebrew 与常见包管理器目录），并支持经 SHA-256 校验与 PE/ELF/Mach-O 格式验证的一键私有托管安装/移除固定 GPL-3.0 FFmpeg 9.1 归档（Windows/Linux 来自 `BtbN/FFmpeg-Builds`，macOS 来自 Martin Riedl），同时在 `probe`、`peer`、`streaming` 与 `optimizer` 中统一隐藏 Windows 控制台子进程窗口。扩展 `NodeConfig.FFmpegPath`、`ProbeReport`（新增 `FFprobeFound`、`FFmpegSource`、`FFmpegVersion`、`ManagedInstalled`、`CustomPath` 及用于节点与诊断脱敏的 `Redacted()`）、`Node.SetFFmpegPath`、`Node.InstallManagedFFmpeg`、`Node.RemoveManagedFFmpeg` 与本地 API 路由（`POST /api/v1/optimizer/ffmpeg/install`、`DELETE /api/v1/optimizer/ffmpeg` 以及 `/api/v1/optimizer/device-settings` 中的 `ffmpegPath`）。扩充 `Node.ExportDiagnosticsBundle`（`GET /api/v1/diagnostics`），导出严格路径脱敏的 FFmpeg/FFprobe 状态、AV1 编码器探测结果与逐项失败原因、近期任务及优化任务摘要。无需数据库架构迁移。已核对 Go `1.27.5`、MyGo `v1.0.0-beta.15` 与 `MyGo-UI v0.1.1`，版本未变。

## v0.1.5

在 `media.db` 第 20 步迁移中简化已配对设备权限：设备配对后自动为所有常规本地媒体库（排除内部 `<dataDir>/cache/offline` 离线缓存）启用串流（`stream`）、远端下载、个人资料同步（`can_sync_userdata`）与桌面 AV1 协作，移除媒体库 `off` 模式，同时保留双向文件 `sync` 的显式同意流程与移除设备即撤销权限的语义。修复同步发起失败后卡住的问题，新增 `RetrySyncRequest`、`CancelSyncRequest`、`POST /peer/v1/sync/requests/{requestID}/cancel` 与对应本地 API（`POST /api/v1/sync/requests/{requestID}/retry` 和 `/cancel`）、对端重连及同步周期自动重试，以及 `peer.SyncClient` 多地址故障切换。修复 Windows 平台 NVIDIA（`av1_nvenc`）与 AMD（`av1_amf`）AV1 编码器探测与编码参数（改为 `256x256` 合成输入、并发探测、硬件原生 `nv12` 8-bit 回退、显式 `-rc vbr`/`-rc cqp -qp_i -qp_p` 码率控制、双位深脱敏错误原因、`20s` 节点探测超时及隐藏 Windows 控制台子进程）。新增本地更新快照自动清理，最多保留 7 份 `upgrade-backup-*` 快照（`updater.DefaultMaxBackups`、`PruneBackupsKeeping`，由 `PrepareSafeUpgrade` 与 `core.Open` 自动执行）。已升级 MyGo 至 `v1.0.0-beta.15`；已核对 Go `1.27.5` 与 `MyGo-UI v0.1.1`，版本未变。

## v0.1.4

新增对等同步收发双向实时进度追踪（含接收与发送方向、滑动传输速率、断点续传标记、脱敏纯文件名及可选的 `Sync-Progress` 批次提示头），提供 `Engine.ActiveTransfers`、`Node.SyncProgress`、`Node.SubscribeSyncProgress`、`Node.CancelPeerLibrarySync`、任务中心 `sync` 任务联动以及本地 API 路由（`GET /api/v1/sync/progress`、`POST /api/v1/sync/libraries/{libraryID}/peers/{nodeID}/cancel` 与 `GET /api/v1/sync/overview` 中的 `transfers`）。修复两处断点续传缺陷：为快速指纹优先扫描的文件在首块即回写发送端校验后的 SHA-256 至 `.meta`（并支持 `HTTP 416` 范围重置与传输中哈希漂移检测），以及在 `StartInitialSync` 拉取文件前持久化 `initial_dedup_done`；同时将全局同步互斥锁替换为按 `(peer, library)` 粒度可等待串行化。无需数据库架构迁移。已核对 Go 1.27.5、MyGo v1.0.0-beta.14 与 MyGo-UI v0.1.1，版本未变。

## v0.1.3

电脑之间的同步现在先建立持久化媒体库绑定请求。发起方提供源媒体库，接收方通过认证请求收到提醒并选择本机目标媒体库，双方只有在接收方接受后才会写入同步权限。新增 `/peer/v1/sync/requests` 请求、接受与拒绝接口、对应本地 API、`media.db` v19 的 `sync_requests` 存储，以及双节点幂等回归测试。已核对 Go 1.27.5、MyGo v1.0.0-beta.14 与 MyGo-UI v0.1.1，版本未变。

## v0.1.2

媒体库查询在分页前合并搜索、浏览授权、筛选与排序。新增可选的认证元数据浏览接口，提供排序字段和实体筛选项。原有摘要增加可选的发行日期，目录同步和数据库结构保持不变。

Android 宿主可以单独调节当前播放器音量和窗口亮度，系统设置保持不变。自行实现宿主或播放器的应用需更新原生绑定并实现新增方法。已核对 Go 1.27.5 和 MyGo v1.0.0-beta.14，版本未变。

## v0.1.1

宿主可将下载队列和设备设置放在独立页面。窗口内的下载草稿在查看设置时保留，筛选不改变任务状态和服务端授权。原组合界面仍可使用。数据库结构、服务和协议均未改变。已核对 Go 1.27.5 和 MyGo v1.0.0-beta.14，版本未变。

## v0.1.0

首个公开 Go 模块版本。2026-12-19 核对 Go 1.27.5 和 MyGo v1.0.0-beta.14。共享控件使用 MyGo-UI v0.1.0。命名、匹配、元数据策略、翻译和平台权限由宿主负责。

媒体库 v17 保留既有标识，新增宿主元数据和媒体单元字段。启动时先验证三库快照再迁移已有安装。

媒体库 v18 新增独立下载授权、持久任务、加密待发队列及文件关联。托管、外部 RPC 和直链共用控制入口。节点投递使用认证接口。详见[下载](downloads.md)。
