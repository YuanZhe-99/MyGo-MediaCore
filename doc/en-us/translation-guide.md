# Translation guide

`doc/en-us/` is the authoritative English documentation set, and `doc/zh-cn/` is its complete Simplified Chinese mirror. The host application supplies localized UI copy; verify all four host application ARB catalogs (`en`, `zh-Hans`, `zh-Hant`, `ja`) with `go tool mygo i18n check -generated`.

## Structural mirror rules

Run `go run ./tools/checkdocs` from the repository root after editing any documentation file. Every language directory under `doc/` must satisfy all of the following invariants:

1. **File-for-file parity**: Every Markdown file path under `doc/en-us/` must exist at the exact same relative path under `doc/zh-cn/`, with no missing or extra `.md` files.
2. **Matching heading hierarchy**: Outside fenced code blocks, every document must have the exact same sequence and nesting depth of `#` headings. Keep translated headings clear while preserving cross-document link targets.
3. **Matching table row counts**: Markdown tables must contain the exact same number of `|`-prefixed rows (header, separator, and data rows) across languages.
4. **Byte-identical fenced code blocks**: Every fenced code block (` ``` `) must be byte-for-byte identical between `doc/en-us/` and `doc/zh-cn/`, including comments, flags, and command output.
5. **Idiomatic, domain-neutral prose**: Write natural technical Chinese rather than literal word-for-word calques, and keep all prose and examples strictly domain-neutral (`go test ./guard/...`).

## Terminology glossary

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
| Tiered endpoints | 分层端点 |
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
| Unified NodeID | 统一 NodeID（4×4 设备号） |
| App Network Assistant | 应用网络助手 |
| Delegated to assistant | 已托管给应用网络助手 |
| Userspace coexistence mode | 用户态共存模式（免系统 VPN） |
| Standby wake lease | 待机唤醒租约 |
| Pairing intent | 配对意图 |
| Pairing generation | 配对代次 |
| Shared network ID | 共享网络标识 |
| Transfer lease | 传输租约 |
| Passive discovery | 被动发现 |
| Fusion sentinel | 融合模式内部哨兵地址 |
| Bare overlay zone | 裸覆盖网域名后缀 |
| Online adapter | 在线适配器 |
| Isolated WebView profile | 独立 WebView 配置 |
| Playback resolver | 播放源解析器 |
| Magnet search | 磁力链接检索 |
| Watch party | 多人同看 |
| Playback drift | 播放偏差 |
| Catalog recovery | 目录恢复 |
