# 在线服务适配器

`github.com/YuanZhe-99/MyGo-MediaCore/online` 为宿主应用定义 Go 接口。包内没有内置来源、注册中心、网络客户端或后台任务。导入后不会启用任何服务，也不要求账号、节点、数据库、API 路由或额外初始化。

## 网页与播放宿主

`online/web` 不预置站点。宿主为每个稳定来源标识提供 `Site`，声明默认域名、是否允许修改、同站跳转、逻辑路径、页面渲染和资源主机规则。用 `New` 创建客户端，调用 `SetEnabled` 后通过 `Request` 执行可取消的 `Document` 读取。用 `SetDomain` 更换域名会撤销旧请求、Cookie、路径和分页会话，宿主需再次启用。直接请求只访问通过公网地址检查的 HTTPS 目标。封面与播放不带页面 Cookie。

在创建客户端后、发起请求前设置 `mediagui.NewPageRenderer`。系统内核执行网页脚本并管理子资源。对于异步填充卡片的页面，宿主可以通过 `web.WithReadySelector` 指定要等待的元素。内核在原请求的时限内短暂等待。站点选择器、条目标识和偏好设置由宿主管理。`Client.DirectStreams` 从已核对的详情页提取直接播放选项。`Client.ServeStream` 通过临时回环地址提供直接媒体和受支持的未加密播放列表，逐项检查目标。取消上下文会关闭中继。

将 `mediagui.WebsitePlayer.Selector` 设为宿主提供的可信播放器容器 CSS 选择器。内核原地放大唯一匹配的容器，保留脚本、控件和媒体会话。未匹配时仍可在原页面登录或完成验证。桌面端用 `ui.WebView` 挂载 `View()`，Android 用 `ui.NativeView` 挂载 `AndroidView()`。交给系统浏览器后两者均为空。锁定、隐藏或退出时关闭播放器。推荐条目使用宿主的原生导航。

在 Android 上需要用户亲自验证时，通过 `mediagui.NewSiteVerification` 打开已批准的原地址，挂载 `View()`，仅在用户主动复查时调用 `Cookies()`。此操作需要 `GET_COOKIE_INFO`。将符合范围的记录交给原请求的 `Client.Verification` 回调，以重试结果判断页面是否可访问。取消或切到后台时关闭验证视图，丢弃未提交的记录。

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

内容栏目和资源栏目分别查询。将已启用适配器返回的 `Channel.Ref` 填入 `BrowseQuery.Channel`。宿主提供显示名称、分类映射、筛选值和排序选项。浏览顶层分类时留空 `Category`，进入下一级时将选中的 `Category.Ref` 交给 `Categories`。用同一个引用调用 `Browse` 可查看该分类下的条目。请求前按适配器自身的栏目定义校验查询，并确认分类属于当前栏目且筛选值有效。

条目栏目可以按发行日 `ReleaseDate` 或上架日 `AdditionDate` 筛选，资源栏目可以按资源发布日期 `PublicationDate` 筛选。按来源的日历计算日期范围，包含起点 `From`，不含终点 `Until`。边界为零值表示该侧不限。日期缺失时保留未知，指定日期范围后排除该项。旧作刚上架时只有 `Added` 符合最近上架的条件，原发行日 `Released` 保持不变。`Magnet.Published` 只表示资源发布日期。

调用 `BrowsePages` 时传入当前账号会话和页面专用的上下文、初始查询及绑定到适配器的一个方法。每次迭代按需读取一页。来源、账号、操作、栏目、上级分类、日期范围、筛选、排序、语言或每页数量变化时，取消旧上下文，从第一页重新开始。宿主保存滚动位置和选中项。迭代器拒绝自带游标的初始查询、重复游标和超出每页数量的响应。调用期间上下文被取消时，丢弃迟到的结果。即使本页没有匹配项，也可能还有下一页。浏览不会解析播放地址或启动传输。

## 检索与翻页

1. 等用户选定来源并提交检索词后再发起请求。`Text` 为用户输入，`Locale` 为可选的 BCP 47 语言标签，`Limit` 为每页数量，首次请求的 `Cursor` 留空。`Limit` 为零时使用适配器的默认每页数量。拒绝空白检索词和负数限制。指定正数时，每页最多返回该数量的结果。
2. `NextCursor` 仅用于原来源、操作、账号、检索词、语言和每页数量。游标为空表示已到末页，任一条件变化都应重新开始。游标重复时停止翻页。切换来源、切换账号、锁定或退出页面时，取消旧请求并丢弃迟到的结果。
3. 用 `(AdapterID, ItemID)` 共同标识一条 `Ref`。标识在来源内保持稳定，不包含凭据，宿主无需解析其内容。检索结果与本地媒体 ID、目录同步和长期播放历史分开。没有匹配时正常返回空页。

## 解析播放源

用户选定条目后，先检查 `request.Item.Validate(a.ID())`，再向原来源调用 `ResolvePlayback`。按推荐顺序返回一个或多个已授权的候选源。`Progressive`、`HLS`、`DASH` 用于说明传输格式，宿主根据当前平台决定能否播放。带签名的地址仅留在内存中，仅在获准交给播放器时读取 `stream.URL.Raw()`。过期后重新解析，`ExpiresAt.IsZero()` 表示来源未提供过期时间。

`Stream.Validate(now)` 离线检查格式、有效期和 HTTPS 地址语法。实际连接时，宿主仍须检查来源政策、目标地址、重定向、播放列表、分片和 TLS。凭据由宿主按授权范围管理，避免把认证信息转发给无关来源。接口不提供播放器、代理、解码器或绕过访问控制的功能。本地与已授权设备之间的播放继续使用 `resolver` 和 `streaming`。

## 处理磁力检索结果

仅在用户单独发起磁力检索时调用 `SearchMagnets`。将 `Magnet.URI` 视为未经验证的输入，不放入媒体目录或常规日志。`result.Validate(a.ID())` 会检查来源是否一致、数值是否非负，以及 `magnet:` 地址与 `xt` 参数的 URN 格式。显示标题、大小及可用的节点数，供用户核对。未知数量和零分别显示。检索不会发起传输，也不会联系 Tracker。

跨来源检索时，由用户编辑并确认标题或宿主提供的标识，仅用这段文字发起新的 `Query`。原来源的引用、游标、会话和播放地址不随请求传递。通过[下载候选复核](downloads.md)离线检查引擎兼容性和重复项。提交前请用户单独确认，选择获准写入的目标媒体库并重新检查授权。检索结果不能指定引擎参数、文件路径或权限。

## 错误、隐私与测试

遵守取消信号与截止时间，保留 `context.Canceled` 和 `context.DeadlineExceeded`。宿主通过 `errors.Is` 识别 `ErrUnsupported`、`ErrInvalid`、`ErrNotFound`、`ErrUnauthorized`、`ErrRateLimited` 和 `ErrExpired`，再选择对应语言的提示。已选条目失效时返回 `ErrNotFound`。错误信息不得包含原始响应、Cookie、账号凭据或完整链接。仅使用获得授权的来源，遵守来源条款、频率限制和访问验证要求。`fetchcore` 的元数据补全流程保持独立。

启用真实适配器前，用离线样本覆盖部分能力、无结果、翻页边界、来源不匹配、迟到结果、取消、格式不支持、地址过期和不可信磁力链接等情况。确认取消或拒绝操作后不会播放或提交下载。未来的具体来源实现和凭据存储均放在宿主端。
