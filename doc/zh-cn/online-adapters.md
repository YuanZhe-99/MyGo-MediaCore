# 在线服务适配器

`github.com/YuanZhe-99/MyGo-MediaCore/online` 为宿主应用定义 Go 接口。包内没有内置来源、注册中心、网络客户端或后台任务。导入后不会启用任何服务，也不要求账号、节点、数据库、API 路由或额外初始化。

## 选择需要的能力

每个适配器提供稳定的 `ID() string`。宿主为每个来源分配不含敏感信息的唯一标识，自行管理已启用的实例。通过 Go 类型断言逐项判断可用能力。适配器可以只支持内容检索，也可以根据宿主已知的条目标识解析播放地址，或单独提供磁力链接检索。

| 接口 | 调用 | 返回结果 |
|---|---|---|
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

[可运行示例](../../online/example_test.go)给出了完整的内存适配器，以及分别调用三种能力的方法。执行 `go test ./online` 即可离线验证。示例只用虚构数据和保留的 `.invalid` 地址。

## 检索与翻页

1. 等用户选定来源并提交检索词后再发起请求。`Text` 为用户输入，`Locale` 为可选的 BCP 47 语言标签，`Limit` 为每页数量，首次请求的 `Cursor` 留空。`Limit` 为零时使用适配器的默认每页数量。拒绝空白检索词和负数限制。指定正数时，每页最多返回该数量的结果。
2. `NextCursor` 仅用于原来源、操作、账号、检索词、语言和每页数量。游标为空表示已到末页，任一条件变化都应重新开始。游标重复时停止翻页。切换来源、切换账号、锁定或退出页面时，取消旧请求并丢弃迟到的结果。
3. 用 `(AdapterID, ItemID)` 共同标识一条 `Ref`。标识在来源内保持稳定，不包含凭据，宿主无需解析其内容。检索结果与本地媒体 ID、目录同步和长期播放历史分开。没有匹配时正常返回空页。

## 解析播放源

用户选定条目后，先检查 `request.Item.Validate(a.ID())`，再向原来源调用 `ResolvePlayback`。按推荐顺序返回一个或多个已授权的候选源。`Progressive`、`HLS`、`DASH` 用于说明传输格式，宿主根据当前平台决定能否播放。带签名的地址仅留在内存中，仅在获准交给播放器时读取 `stream.URL.Raw()`。过期后重新解析，`ExpiresAt.IsZero()` 表示来源未提供过期时间。

`Stream.Validate(now)` 离线检查格式、有效期和 HTTPS 地址语法。实际连接时，宿主仍须检查来源政策、目标地址、重定向、播放列表、分片和 TLS。凭据由宿主按授权范围管理，避免把认证信息转发给无关来源。接口不提供播放器、代理、解码器或绕过访问控制的功能。本地与已授权设备之间的播放继续使用 `resolver` 和 `streaming`。

## 处理磁力检索结果

仅在用户单独发起磁力检索时调用 `SearchMagnets`。将 `Magnet.URI` 视为未经验证的输入，不放入媒体目录或常规日志。`result.Validate(a.ID())` 会检查来源是否一致、数值是否非负，以及 `magnet:` 地址与 `xt` 参数的 URN 格式。显示标题、大小及可用的节点数，供用户核对。未知数量和零分别显示。检索不会发起传输，也不会联系 Tracker。

如果宿主日后提供下载入口，应先让用户确认、选择获准写入的目标媒体库并重新检查授权。随后才可将 `result.URI.Raw()` 交给原有的[下载校验和暂存流程](downloads.md)。支持的哈希类型和 Tracker 仍以现有引擎规则为准。检索结果不能指定引擎参数、文件路径或权限。当前尚未接通下载操作。

## 错误、隐私与测试

遵守取消信号与截止时间，保留 `context.Canceled` 和 `context.DeadlineExceeded`。宿主通过 `errors.Is` 识别 `ErrUnsupported`、`ErrInvalid`、`ErrNotFound`、`ErrUnauthorized`、`ErrRateLimited` 和 `ErrExpired`，再选择对应语言的提示。已选条目失效时返回 `ErrNotFound`。错误信息不得包含原始响应、Cookie、账号凭据或完整链接。仅使用获得授权的来源，遵守来源条款、频率限制和访问验证要求。`fetchcore` 的元数据补全流程保持独立。

启用真实适配器前，用离线样本覆盖部分能力、无结果、翻页边界、来源不匹配、迟到结果、取消、格式不支持、地址过期和不可信磁力链接等情况。确认取消或拒绝操作后不会播放或提交下载。未来的具体来源实现和凭据存储均放在宿主端。
