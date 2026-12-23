# 版本历史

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
