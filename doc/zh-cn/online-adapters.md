# 在线服务适配器

`github.com/YuanZhe-99/MyGo-MediaCore/online` 为需要浏览、检索外部来源或解析其播放地址的宿主应用定义可选的 Go 接口。包内没有内置来源、注册中心、网络客户端或后台任务。导入后不会启用任何服务，也不要求账号、节点、数据库、API 路由或额外初始化。宿主若要读取自行配置的网站，可另行接入可选的 `online/web` 会话客户端，以及 `mediagui` 提供的页面渲染器和网站播放器，详见[网页会话与播放器](#网页会话与播放器)。

## 选择需要的能力

每个适配器提供稳定的 `ID() string`。宿主为每个来源分配不含敏感信息的唯一标识，自行管理已启用的实例。通过 Go 类型断言逐项判断可用能力。适配器可以只支持内容检索，也可以根据宿主已知的条目标识解析播放地址，或单独提供磁力链接检索。

| 接口 | 调用 | 返回结果 |
|---|---|---|
| `online.Browser` | `Channels(ctx, locale)` 和 `Browse(ctx, query)` | 可用内容栏目及所选栏目下的一页条目。 |
| `online.CategoryLister` | `Categories(ctx, query)` | 当前栏目或上级分类下的一页分类。 |
| `online.MagnetBrowser` | `MagnetChannels(ctx, locale)` 和 `BrowseMagnets(ctx, query)` | 由用户单独请求的资源栏目与候选资源页。 |
| `online.Searcher` | `Search(ctx, query)` | 一页标题和所属来源内的条目标识。每个标识对应一个可选条目或单集。 |
| `online.PlaybackResolver` | `ResolvePlayback(ctx, request)` | 为已选条目即时解析的播放源列表。每项包含传输格式、显示名称、临时地址和可选的过期时间。 |
| `online.MagnetSearcher` | `SearchMagnets(ctx, query)` | 独立的磁力候选结果页。文件大小和节点数可以未知。 |

```go
func find(ctx context.Context, a online.Adapter, q online.Query) (online.Page[online.Item], error) {
    source, ok := a.(online.Searcher)
    if !ok {
        return online.Page[online.Item]{}, online.ErrUnsupported
    }
    if err := q.Validate(); err != nil {
        return online.Page[online.Item]{}, err
    }
    return source.Search(ctx, q)
}
```

执行 `go test ./online` 即可离线验证[检索与播放示例](../../online/example_test.go)和[栏目与分类示例](../../online/browse_test.go)。示例只用虚构数据和保留的 `.invalid` 地址。

## 无关键词浏览

内容栏目和资源栏目分别查询。将已启用适配器返回的 `Channel.Ref` 填入 `BrowseQuery.Channel`。宿主提供显示名称、分类映射、筛选值和排序选项。浏览顶层分类时留空 `Category`，进入下一级时将选中的 `Category.Ref` 交给 `Categories`。用同一个引用调用 `Browse` 可查看该分类下的条目。请求前用适配器自身的栏目调用 `BrowseQuery.Validate(channel)`：栏目或分类来源不符、每页数量为负或日期范围为空时返回 `ErrInvalid`；栏目未声明的分类、日期范围、排序或筛选键返回 `ErrUnsupported`。分类归属、筛选值和访问权限仍由适配器检查。

条目栏目可以按发行日 `ReleaseDate` 或上架日 `AdditionDate` 筛选，资源栏目可以按资源发布日期 `PublicationDate` 筛选。按来源的日历计算日期范围，包含起点 `From`，不含终点 `Until`。边界为零值表示该侧不限。`BrowseQuery.Includes(date)` 负责判断日期是否在范围内：日期缺失时保留未知，指定日期范围后排除该项。旧作刚上架时只有 `Added` 符合最近上架的条件，原发行日 `Released` 保持不变。`Magnet.Published` 只表示资源发布日期。

调用 `BrowsePages` 时传入当前账号会话和页面专用的上下文、初始查询及绑定到适配器的一个方法。每次迭代按需读取一页。来源、账号、操作、栏目、上级分类、日期范围、筛选、排序、语言或每页数量变化时，取消旧上下文，从第一页重新开始。宿主保存滚动位置和选中项。初始查询自带游标、每页数量为负、游标重复或响应超出每页数量时，迭代器返回 `ErrInvalid`。调用期间上下文被取消时，迭代器返回上下文错误而不是迟到的结果。即使本页没有匹配项，也可能还有下一页。浏览不会解析播放地址或启动传输。

## 检索与翻页

1. 等用户选定来源并提交检索词后再发起请求。`Text` 为用户输入，`Locale` 为可选的 BCP 47 语言标签，`Limit` 为每页数量，首次请求的 `Cursor` 留空。`Limit` 为零时使用适配器的默认每页数量。`Query.Validate` 拒绝空白检索词和负数限制。指定正数时，每页最多返回该数量的结果。
2. `NextCursor` 仅用于原来源、操作、账号、检索词、语言和每页数量。游标为空表示已到末页，任一条件变化都应重新开始。游标重复时停止翻页。切换来源、切换账号、锁定或退出页面时，取消旧请求并丢弃迟到的结果。
3. 用 `(AdapterID, ItemID)` 共同标识一条 `Ref`。标识在来源内保持稳定，不包含凭据，宿主无需解析其内容。检索结果与本地媒体 ID、目录同步和长期播放历史分开。没有匹配时正常返回空页。

## 解析播放源

用户选定条目后，先检查 `request.Item.Validate(a.ID())`，再向原来源调用 `ResolvePlayback`。按推荐顺序返回一个或多个已授权的候选源。`Progressive`、`HLS`、`DASH` 用于说明传输格式，宿主根据当前平台决定能否播放。`Stream.URL` 与 `Magnet.URI` 均为 `online.Link` 类型：常规格式化和 `%#v` 输出均为 `[redacted]`，JSON 编码时也会省略。带签名的地址仅留在内存中，仅在获准交给播放器时读取 `stream.URL.Raw()`。过期后重新解析，`ExpiresAt.IsZero()` 表示来源未提供过期时间。

`Stream.Validate(now)` 离线检查格式、有效期和 HTTPS 地址语法，拒绝缺少主机或包含用户信息、片段标识的地址。实际连接时，宿主仍须检查来源政策、目标地址、重定向、播放列表、分片和 TLS。凭据由宿主按授权范围管理，避免把认证信息转发给无关来源。接口不提供播放器、代理、解码器或绕过访问控制的功能。本地与已授权设备之间的播放继续使用 `resolver` 和 `streaming`。

## 处理磁力检索结果

仅在用户单独发起磁力检索时调用 `SearchMagnets`。将 `Magnet.URI` 视为未经验证的输入，不放入媒体目录或常规日志。`result.Validate(a.ID())` 会检查来源是否一致、数值是否非负，以及 `magnet:` 地址与 `xt` 参数的 URN 格式，但不校验哈希或 Tracker。显示标题、大小及可用的节点数，供用户核对。未知数量和零分别显示。检索不会发起传输，也不会联系 Tracker。

跨来源检索时，由用户编辑并确认标题或宿主提供的标识，仅用这段文字发起新的 `Query`。原来源的引用、游标、会话和播放地址不随请求传递。通过[磁力候选复核](downloads.md#磁力候选复核与确认)离线检查引擎兼容性和重复项。提交前请用户单独确认，选择获准写入的目标媒体库并重新检查授权。检索结果不能指定引擎参数、文件路径或权限。

## 错误、隐私与测试

遵守取消信号与截止时间，保留 `context.Canceled` 和 `context.DeadlineExceeded`。宿主通过 `errors.Is` 识别 `ErrUnsupported`、`ErrInvalid`、`ErrNotFound`、`ErrUnauthorized`、`ErrRateLimited` 和 `ErrExpired`，再选择对应语言的提示。已选条目失效时返回 `ErrNotFound`。错误信息不得包含原始响应、Cookie、账号凭据或完整链接。仅使用获得授权的来源，遵守来源条款、频率限制和访问验证要求。`fetchcore` 的元数据补全流程保持独立。

启用真实适配器前，用离线样本覆盖部分能力、无结果、翻页边界、来源不匹配、迟到结果、取消、格式不支持、地址过期和不可信磁力链接等情况。确认取消或拒绝操作后不会播放或提交下载。具体来源实现和凭据存储均放在宿主端。

## 网页会话与播放器

`online/web` 不依赖图形界面，也不预置站点。`mediagui` 在此基础上提供系统内核渲染器、内嵌网站播放器和 Android 验证视图。实际网站、路由规则、选择器、品牌元素、本地化界面和用户偏好均由宿主管理。各平台的内核要求见[平台说明](platform-notes.md)。

### 会话与来源策略

向 `web.New` 传入以稳定来源标识为键的 `Site` 策略表。每个 `Site` 声明默认域名 `Domain`、是否允许用户修改（`Editable`）、页面重定向能否离开请求的路径和查询参数（`AllowRedirects`）、是否通过浏览器渲染器加载文档（`Render`）、是否允许封面和播放流（`Media`），以及批准其他封面或播放主机的 `AllowAsset` 回调和把站点路由映射为稳定逻辑路径的 `PathKey` 函数。`New` 不会创建任何会话。

`SetEnabled(source, true)` 为本次启用创建一个空的内存 Cookie 存储。停用会取消进行中的读取和中继，之后再次启用不会继承任何 Cookie 或未完成的结果。`SetDomain` 仅对允许修改的站点接受可公开注册的 DNS 域名，空值表示恢复默认。它会撤销旧会话的请求、Cookie、已记录的路径和分页游标。更换后需再次调用 `SetEnabled` 启用新来源。

首次请求前，可通过 `Client.SetPageGuard` 在 HTTPS 同源策略上增加宿主的语言检查。回调接收请求地址、目标地址和页面声明的语言（如有），只能返回安全的错误类别。直接请求的重定向和最终文档均须通过检查，页面才能提供路由。`Client.PageAddress` 只从有效的导航链接中学习路径，跳过其他语言的备选链接、规范地址元数据和未启用的模板。不同语言的路径有区别时，`Site.PathKey` 也应区分语言。

每次操作都通过 `web.Request` 执行，它把 `Document` 读取绑定到当前启用状态和调用方上下文。旧操作的结果不会覆盖新操作的 `Status`，撤销后仍在进行的工作返回 `context.Canceled`。页面读取只限当前来源。直接连接只使用 443 端口，域名解析出任何私有、回环或特殊用途地址时拒绝连接，忽略环境代理，最多跟随四次重定向且不发送 `Referer`。封面（`Client.Cover`）和播放流从不携带页面 Cookie。`Cover` 接受不超过 5 MiB、单边不超过 8192 像素且总像素不超过 1200 万的 JPEG、PNG 或 WebP 图像。

失败时返回 `ErrDisabled`、`ErrVerification`、`ErrRestricted`、`ErrWebsite`、`ErrLayout`、`ErrNetwork`、`ErrNoRenderer`，或 `online.ErrUnauthorized`、`online.ErrRateLimited`、`online.ErrNotFound`。这些错误均不保留网址或响应内容。

### 渲染文档

在首次请求前设置 `client.RenderPage = mediagui.NewPageRenderer(window)`。此后，设置了 `Render` 的站点会通过系统内核加载文档，由内核执行网页脚本并获取子资源。每个客户端最多同时渲染两个页面。每个页面使用全新的不受信任会话，只注入 Cookie 存储中与该地址匹配的记录，屏蔽图片、媒体和字体，且只能在所请求的 HTTPS 主机内导航。返回结果是去除脚本、样式和表单字段的快照，上限 4 MiB。渲染读取的时限为 25 秒，直接读取为 18 秒。

桌面端没有可用的隔离内核时，`NewPageRenderer` 返回 nil，`Document` 改为直接读取 HTML。Android 上无法创建站点视图时返回 `ErrNoRenderer`，同样回退为直接读取。对于卡片异步插入的页面，可用 `web.WithReadySelector` 包装上下文。宿主在原请求时限内每 100 毫秒检查一次选择器，最多等待 2.5 秒，随后无论是否匹配都会生成快照。桌面端由 Go 计时，避免浏览器对隐藏视图的计时器限速而延长等待。

### 直接播放源与回环中继

`Client.DirectStreams` 从适配器已核对为所选条目的页面中读取 `<video>` 播放源，返回已批准主机上的最多 12 个渐进式 `.mp4`、`.webm` 或 HLS `.m3u8` 选项。它会跳过音频和带 `data-drm` 的播放源，并从 `expires` 或 `exp` 查询参数读取过期时间。页面包含多个播放器或只能由脚本驱动播放时返回 `ErrWebsite`，所有候选都已过期时返回 `online.ErrExpired`。

`Client.ServeStream` 为原生解码器提供一个临时地址 `http://127.0.0.1:<port>/<random>/video.<ext>`，在上下文取消前一直有效。中继仅支持渐进式 MP4、WebM 和 HLS，其他选项返回 `ErrWebsite`，以便宿主改为打开网站。中继只响应自己签发地址上的 GET 和 HEAD 请求，拒绝带 `Origin` 头的请求。它只转发单个字节范围，按站点策略检查每次重定向和播放列表条目，校验首段响应的容器签名，连续 30 秒无数据即停止。HLS 播放列表会被重建：主播放列表最多保留 24 个变体，且只保留其码率；媒体播放列表必须是完整的 MPEG-TS 点播列表。加密密钥、备选音轨或字幕、变量、直播列表和未知标签一律拒绝。失败回调最多执行一次，可能在中继协程中运行。

### 网站播放器

`mediagui.WebsitePlayer.Open(window, client, source, target, open, post, failed)` 打开已启用来源中获准访问的页面，须在 UI 线程调用。Android 使用隔离的 `androidhost.SiteView`，桌面端使用带临时会话的系统内核。两者都不可用时，由 `open` 交给系统浏览器（默认 `mygo.Shell.OpenExternal`），此时两个视图均为空。桌面端用 `ui.WebView` 挂载 `View()`，Android 用 `ui.NativeView` 挂载 `AndroidView()`。`post` 把加载失败的处理调度回 UI 线程，届时播放器关闭，`failed` 收到 `web.ErrNetwork`。`mediagui.NeedsWebsite(err)` 用于识别需要打开网站的 `ErrWebsite` 和 `ErrVerification`。锁定、隐藏或退出时关闭播放器。

将 `WebsitePlayer.Selector` 设为宿主提供的可信播放器容器 CSS 选择器。内核在顶层文档中原地放大唯一匹配的容器而不移动它，网站的脚本、控件和媒体会话因此保持运行。没有匹配或匹配多个时，整个页面仍可用于登录和验证。导航始终限于目标页面的 HTTPS 主机。若宿主的页面检查拒绝跳转，嵌入式播放器随即关闭。移交系统浏览器后，后续导航由系统浏览器控制。推荐条目使用宿主自己的原生导航呈现。

### Android 验证

若人工验证元数据时可能前往来源账号页，请在新实例上调用 `SiteVerification.Open`，传入获准的 HTTPS 地址和宿主配置的域名。`SiteView.LoadVerification` 允许在可见视图内跳转到这些域名及其子域名。`ReadVerification` 在同一配置中返回原请求页面。若跳转后还需用户操作，回调不会暴露跳转地址或页面内容。[短时复用](user-guide.md#人工验证后继续检索元数据)前调用 `IdleVerification` 卸载文档。普通浏览和网站播放仍限于原主机。

文档读取报告 `ErrVerification` 或 `online.ErrUnauthorized` 时，`Client.Verification(err)` 返回被中断的页面和一个一次性回调，该回调仅在同一次启用期间有效。在 Android 上，用 `mediagui.NewSiteVerification(target, post, failed)` 打开该页面，挂载其 `View()`，仅在用户主动要求复查时调用 `Cookies()`。其他平台会收到 `ErrNoRenderer`。读取 Cookie 需要 AndroidX WebKit 支持 `GET_COOKIE_INFO` 特性。`Cookies()` 只保留该页面所在主机的记录。将其转换为 `http.Cookie` 后交给回调，回调会把记录限定到该主机，并只存入页面 Cookie 存储。重试原操作即可判断页面是否可访问。取消、离开页面或切到后台时关闭验证视图，不提交其中的记录。
