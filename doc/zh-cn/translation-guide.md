# 翻译指南

`doc/en-us/` 为权威英文文档源，`doc/zh-cn/` 为与之完全对应的简体中文镜像。应用界面本地化文案由宿主提供；宿主应使用 `go tool mygo i18n check -generated` 校验其 ARB 语言目录（例如 `en`、`zh-Hans`、`zh-Hant`、`ja`）的完整性。

## 结构镜像规则

修改任何文档后，均须在仓库根目录运行 `go run ./tools/checkdocs`。`doc/` 下的每个语言目录都必须同时满足以下结构不变量：

1. **文件路径一一对应**：`doc/en-us/` 下的每个 Markdown 相对路径都必须在 `doc/zh-cn/` 下存在同名文件，不得缺失或多出任何 `.md` 文件。
2. **标题层级序列一致**：在围栏代码块之外，两份对应文档的 `#` 标题数量与各级嵌套深度序列必须完全一致，并保持跨文档链接有效；`doc/zh-cn/` 中的链接应指向 `doc/zh-cn/` 下的文件及其中文标题锚点。
3. **表格行数严格相等**：所有 Markdown 表格以 `|` 开头的总行数（表头、分隔行与数据行）在各语言版本间必须完全相同。
4. **围栏代码块字节级一致**：所有以 ` ``` ` 包裹的代码块在 `doc/en-us/` 与 `doc/zh-cn/` 之间必须逐字节完全一致（包括代码注释、命令行参数与示例输出）。
5. **自然地道且保持领域中立**：中文表达应符合现代技术文档习惯，避免生硬直译；代码标识符、包名、路由、参数与文件路径一律原样放在反引号中；所有正文与示例保持严格领域中立并通过 `go test ./guard/...`。

## 术语对照表

MyGo 系列各仓库共用的术语在所有项目中采用相同译法。引入新的高频术语时，请在同一次修改中补充到下表。

| English | Chinese |
|---|---|
| Host | 宿主 |
| Domain policy | 进程策略 / 领域策略 |
| Grant | 授权 |
| Media unit | 媒体单元 |
| Triple-database store | 三库存储 |
| Scoped snapshot | 定向快照 |
| Library root guard | 媒体库根目录保护 |
| Paired peer | 已配对节点 |
| Certificate pinning | 证书指纹钉扎 |
| Peer credentials | 对端凭据 |
| Trust anchor | 信任锚点 |
| Tiered endpoints | 分层端点 |
| Endpoint tier | 端点梯队 |
| Reserved name scheme | 保留名称前缀 |
| Isolated website session | 隔离网站会话 |
| Library-link request | 媒体库绑定请求 |
| Symmetric file sync | 双向文件同步 |
| Resume point | 续播位置 |
| Field lock | 字段锁 |
| Recovery area | 恢复区 |
| Managed runtime | 私有托管运行时 |
| Download grant | 下载授权 |
| Outbox | 待发队列 |
| Seeding | 做种 |
| Archive folder | 归档文件夹 |
| Download draft | 下载草稿 |
| Window brightness | 窗口亮度 |
| Player volume | 播放器音量 |
| Sort key | 排序字段 |
| Facet | 筛选项 |
| Diagnostics bundle | 诊断包 |
| Unified NodeID | 统一节点 ID（4×4 设备号） |
| Node ID | 节点 ID |
| App Network Assistant | App 组网助手 |
| Delegated to assistant | 已托管给 App 组网助手 |
| Independent mode / Fusion mode | 独立模式 / 融合模式 |
| Exit node | 出口节点 |
| Same computer | 同一台电脑 |
| Userspace coexistence mode | 用户态共存模式（免系统 VPN） |
| On-demand standby | 按需待机 |
| Standby wake lease | 待机唤醒租约 |
| Bounded recovery | 有限恢复 |
| Pairing intent | 配对意图 |
| Pairing generation | 配对代次 |
| Shared network ID | 共享网络标识 |
| Transfer lease | 传输租约 |
| Passive discovery | 被动发现 |
| Fusion sentinel | 融合模式内部哨兵地址 |
| Bare overlay zone | 裸覆盖网域名后缀 |
| Online adapter | 在线适配器 |
| Isolated WebView profile | 独立 WebView 配置 |
| Verification generation | 验证代次 |
| Same-origin read | 同源读取 |
| Playback interruption | 播放中断 |
| Embedded website player | 内嵌网站播放器 |
| Playback relay | 播放中继 |
| Playback resolver | 播放源解析器 |
| Magnet search | 磁力链接检索 |
| Watch party / Independent viewing | 多人同看 |
| Playback drift | 播放偏差 |
| Catalog recovery | 目录恢复 |
| First-run tour | 首次启动引导 |
| Function Explanation Layer | 函数说明层 |
