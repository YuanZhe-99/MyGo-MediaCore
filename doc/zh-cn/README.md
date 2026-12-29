# MyGo-MediaCore 文档

MyGo-MediaCore（`github.com/YuanZhe-99/MyGo-MediaCore`）面向 **Windows、macOS、Linux 与 Android** 提供领域中立的本地媒体库存储、无损增量扫描与模板整理、本机回环及双向 TLS 1.3 对等节点串流、双向媒体库同步、多节点备份、永久 AV1 转码优化、私有托管 FFmpeg 与下载传输服务、带隔离网站播放能力的可选在线适配器接口、多人同看会话、可复用响应式界面组件及 Android 原生桥接能力。

`doc/en-us/` 为权威英文参考文档，`doc/zh-cn/` 为与之结构完全对应的简体中文镜像，由 `go run ./tools/checkdocs` 自动校验。

## 按读者分类的阅读地图

| 分类 | 文档 | 适用读者 | 内容概览 |
|---|---|---|---|
| 接入指南 | [user-guide.md](user-guide.md) | 宿主接入方与运维人员 | 宿主初始化、媒体库管理、增量扫描与模板整理、本机 API 与串流播放、托管 FFmpeg 与 AV1 优化、mTLS 配对与双向同步、下载与界面面板、在线适配器与网站播放、多人同看、Android 接入、升级与诊断 |
| 接入指南 | [online-adapters.md](online-adapters.md) | 宿主开发者 | 在线浏览、分类目录、分页、检索、播放源解析与磁力候选，以及按来源隔离的会话、文档加载、播放中继和内嵌隔离网站播放器，附离线示例 |
| 接入指南 | [watchparty.md](watchparty.md) | 宿主开发者 | 邀请独立观看者、绑定各自的本地播放器，在无需共享媒体库的情况下协调播放 |
| 架构与功能 | [architecture.md](architecture.md) | 开发者 | 宿主策略冻结（`domain`）、三库物理隔离与快照升级边界、扫描与根目录保护、分层 mTLS 对等网络、双向同步生命周期、串流与 AV1 流水线、移动端与界面桥接 |
| 架构与功能 | [downloads.md](downloads.md) | 宿主接入方与开发者 | 窗口级 `DownloadPanel` 与 `DownloadDraft` 挂载、mTLS 远端委派协议与加密待发队列、托管/外部 aria2 与 HTTP 直链执行、`.owner` 暂存归属隔离、Android 统一原生库打包 |
| 运维、打包与持续集成 | [platform-notes.md](platform-notes.md) | 宿主接入方与开发者 | Windows、macOS、Linux 与 Android 各平台底层机制（零覆盖重命名、目录锁、凭据存储、登录自启、子进程、网站内核与原生桥接）、验证范围及平台限制 |
| 运维、打包与持续集成 | [development.md](development.md) | 开发者与维护者 | 工具链前置条件、`GOWORK=off` 独立验证门禁、5 万行级 SQLite 竞态测试时限、`guard` 与文档检查、仓外 `go.work` 联调、持续集成与经核验的源码发布、运行器隔离以及原生 macOS 与 Linux 托管 Darwin 验证对比 |
| 运维、打包与持续集成 | [third-party.md](third-party.md) | 宿主接入方与分发方 | AGPL-3.0-only 模块许可边界、MIT / BSD-3-Clause / Apache-2.0 依赖项及可选独立 FFmpeg、aria2 与 EasyTier 运行时分发义务 |
| 索引与历史 | [functions/INDEX.md](functions/INDEX.md) | 开发者 | 按每包一行组织的职责说明与核心导出入口索引 |
| 索引与历史 | [translation-guide.md](translation-guide.md) | 贡献者 | `tools/checkdocs` 中英目录结构镜像规则、宿主多语言目录检查及英中术语对照表 |
| 索引与历史 | [version-history.md](version-history.md) | 宿主接入方与开发者 | 各发行版本变更记录及每次核对的 Go、MyGo 与 MyGo-UI 版本 |

## 固定上游与运行时版本

| 组件 | 版本 | 版本来源 |
|---|---|---|
| 模块当前发行标签 | `v0.6.0` | Git 标签 / [version-history.md](version-history.md) |
| Go | `1.27.5` | `go.mod` |
| MyGo (`github.com/egoist/mygo`) | `v1.0.0-beta.18` | `go.mod` |
| MyGo-Helper (`github.com/YuanZhe-99/MyGo-Helper`) | `v0.1.2` | `go.mod` |
| MyGo-UI (`github.com/YuanZhe-99/MyGo-UI`) | `v0.3.1` | `go.mod` |
| MyGo-Network (`github.com/YuanZhe-99/MyGo-Network`) | `v0.4.0` | `go.mod` |
| SQLite 驱动 (`modernc.org/sqlite`) | `v1.64.0` | `go.mod` |
| fsnotify (`github.com/fsnotify/fsnotify`) | `v1.10.1` | `go.mod` |
| AndroidX Media3 / Window / WebKit | `1.11.2` / `1.5.1` / `1.18.0` | `androidhost/kotlin/build.gradle.kts` |
| EasyTier（桌面 `no_tun` 核心 / Android `libeasytier_ffi.so`） | `v2.7.2` | `MyGo-Network/etcores`（`PinnedTag`）/ `tools/build_android_easytier.sh` |
| FFmpeg（桌面端可选私有托管安装） | `9.1` | `ffmpegbin/ffmpegbin.go`（`DesktopVersion`） |
| aria2（桌面端按需安装 / Android 内置 PIE） | `1.37.0-motrix.30` / `1.37.0` | `download/install.go` / `tools/build_android_aria2.sh` |
