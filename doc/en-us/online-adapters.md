# Online adapters

`github.com/YuanZhe-99/MyGo-MediaCore/online` defines optional Go interfaces for host applications that browse, search or resolve playback from external sources. The package ships without providers, a registry, a network client or background jobs. Importing it enables no service. No account, node, database, API route or initialization step is required. Hosts that read websites they configure themselves can add the optional `online/web` session client and the `mediagui` renderer and website player described in [Website sessions and players](#website-sessions-and-players).

## Choose the capabilities

Every adapter provides a stable `ID() string`. The host assigns a unique, non-secret ID to each source and retains its own enabled instances. Discover each optional interface with a Go type assertion. A search-only adapter is valid. A playback adapter can also receive a known reference from the host. A magnet-only adapter can handle its own search field.

| Interface | Operation | Result |
|---|---|---|
| `online.Browser` | `Channels(ctx, locale)` and `Browse(ctx, query)` | Available catalog channels and a page of items from a selected channel. |
| `online.CategoryLister` | `Categories(ctx, query)` | One page of categories under the selected channel or parent category. |
| `online.MagnetBrowser` | `MagnetChannels(ctx, locale)` and `BrowseMagnets(ctx, query)` | Separately requested resource channels and candidate pages. |
| `online.Searcher` | `Search(ctx, query)` | A page of titles and source-scoped references. One reference identifies one selectable item or episode. |
| `online.PlaybackResolver` | `ResolvePlayback(ctx, request)` | A fresh list of stream choices for one selected reference. Each choice has a format, label, temporary URL and optional expiry. |
| `online.MagnetSearcher` | `SearchMagnets(ctx, query)` | A separate page of magnet candidates. Size and peer counts can be unknown. |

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

Run `go test ./online` offline to exercise the [search and playback example](../../online/example_test.go) and [channel and category examples](../../online/browse_test.go). The fixtures use invented data and a reserved `.invalid` address.

## Browse without a keyword

Discover catalog and resource channels independently. Choose a `Channel.Ref` from the enabled adapter and pass it in `BrowseQuery.Channel`. The host supplies the labels, category mapping, filter values and sort choices. To list top-level categories leave `Category` empty. To descend, repeat `Categories` with the chosen `Category.Ref`. Use that same reference in `Browse` to open its items. Before requesting a page, call `BrowseQuery.Validate(channel)` with the adapter's own channel. It returns `ErrInvalid` for a mismatched channel or category source, a negative limit or an empty date range, and `ErrUnsupported` for categories, date ranges, sorts or filter keys that the channel does not declare. The adapter still checks category membership, filter values and access.

A channel can select `ReleaseDate` or `AdditionDate` for items, or `PublicationDate` for resources. Use the source's calendar when constructing the inclusive `From` and exclusive `Until` boundaries. A zero boundary is open. `BrowseQuery.Includes(date)` applies the range: missing dates stay unknown and fail an active range filter. A newly listed older item qualifies by `Added` alone. Its `Released` date stays unchanged. `Magnet.Published` refers only to the resource.

`BrowsePages` takes a context for one account session and view, the initial query, and one bound adapter method. Each iteration reads one page on demand. Cancel that context and start again at page one on a change of source, account, operation, channel, parent, range, filters, sort, locale or limit. Keep scroll and selection in the host. The iterator returns `ErrInvalid` for a supplied initial cursor, a negative limit, a repeated continuation or a page larger than the limit. It returns the context error instead of a response if the context was canceled during the call. A page with no matches can still have a continuation. Browsing never requests streams or starts transfers.

## Search and pagination

1. Start only after the user chooses a source and submits a query. Pass the entered `Text`, an optional BCP 47 `Locale`, a page size `Limit` and an empty `Cursor`. The default limit is selected by the adapter when `Limit` is zero. `Query.Validate` rejects blank queries and negative limits. Limit each response to the requested page size when positive.
2. Keep each opaque `NextCursor` with the original source, operation, account, text, locale and page size. An empty cursor ends pagination. Drop it when any input changes. Stop if a cursor repeats. Cancel previous work and discard late responses on source or account changes, lock and view dismissal.
3. Preserve each `Ref` as the pair `(AdapterID, ItemID)`. IDs must be stable within the source, opaque and free of credentials. Keep results separate from local media IDs, catalog sync and permanent playback history. Empty results are a successful empty page.

## Resolve a playback choice

After a user selects an item, check `request.Item.Validate(a.ID())` and call `ResolvePlayback` on that source only. Return one or more authorized alternatives in preferred order. Use `Progressive`, `HLS` or `DASH` to describe the transfer format. The host decides which, if any, are playable on the current platform. `Stream.URL` and `Magnet.URI` are `online.Link` values: ordinary and `%#v` formatting print `[redacted]`, and JSON encoding omits them. Keep a signed address in memory and use `stream.URL.Raw()` only at the authorized playback boundary. Resolve again after expiry. `ExpiresAt.IsZero()` means no expiry was provided.

`Stream.Validate(now)` checks format, expiry and HTTPS address syntax without network access, rejecting addresses without a host or with user information or a fragment. Hosts still verify source policy, destination addresses, redirects, playlists, segments and TLS at connection time. Use scoped credentials held by the host. Avoid forwarding authorization to unrelated origins. These interfaces provide no player, proxy, decoder or access-control bypass. Local and authenticated peer playback continue to use `resolver` and `streaming`.

## Handle a magnet result

Invoke `SearchMagnets` only for a separate, explicit request. Treat `Magnet.URI` as untrusted and keep it out of the catalog and normal logs. `result.Validate(a.ID())` checks source ownership, nonnegative numbers and the shape of the `magnet:` URI and its `xt` URNs. It does not validate hashes or trackers. Show the title, size and available peer counts for review. Unknown counts differ from zero. Searching neither starts a transfer nor contacts a tracker.

To search another source, let the user edit and confirm a title or host identifier. Start a fresh `Query` with that text alone. Keep references, cursors, sessions and playback links at the original source. Use [magnet review](downloads.md#magnet-review-and-confirmation) to check engine compatibility and duplicates offline. Require a separate confirmation, an authorized destination library and a fresh grant check before submission. Search metadata grants no control over engine arguments, paths or permissions.

## Errors, privacy and tests

Honor cancellation and deadlines. Preserve `context.Canceled` and `context.DeadlineExceeded`. Use `errors.Is` with `ErrUnsupported`, `ErrInvalid`, `ErrNotFound`, `ErrUnauthorized`, `ErrRateLimited` and `ErrExpired` to let the host choose localized feedback. Return `ErrNotFound` when a selected item has disappeared. Keep raw responses, cookies, account credentials and complete links out of errors. Require authorized use and respect source terms, limits and access challenges. Metadata enrichment through `fetchcore` stays independent.

Before enabling a real adapter, test with offline fixtures for partial capabilities, no matches, page boundaries, source mismatch, stale results, cancellation, unsupported formats, expired URLs and untrusted magnet input. Verify that a canceled or rejected action cannot start playback or submit a download. Keep any source implementation and credential storage in the host.

## Website sessions and players

`online/web` has no GUI dependency and no built-in sources. `mediagui` adds the system-engine renderer, the embedded website player and the Android verification view. Keep actual websites, route rules, selectors, branding, localized views and user preferences in the host. Engine requirements per platform are listed in [platform notes](platform-notes.md).

### Sessions and origin policy

Pass `web.New` a map of `Site` policies keyed by stable source identifier. Each `Site` declares the default `Domain`, whether users may replace it (`Editable`), whether page redirects may leave the requested path and query (`AllowRedirects`), whether documents load through the browser renderer (`Render`), whether artwork and streams are allowed at all (`Media`), an `AllowAsset` callback that approves other hosts for artwork or streams, and a `PathKey` function that maps site routes to stable logical paths. `New` creates no session.

`SetEnabled(source, true)` starts an empty in-memory cookie jar for one opt-in. Disabling cancels in-flight reads and relays, and a later opt-in inherits no cookies or pending results. `SetDomain` accepts only a public registrable DNS name for an editable site, or an empty value to restore the default. It retires the old session's requests, cookies, learned paths and cursors. Call `SetEnabled` again for the new origin.

Before the first request, `Client.SetPageGuard` can add host-specific language checks to the HTTPS origin policy. It receives the requested and destination addresses and, when available, the document language. Return only a safe error category. Direct redirects and final documents are checked before a page contributes any routes. `Client.PageAddress` learns from active navigation links and skips alternate languages, canonical metadata and inert templates. Include language in `Site.PathKey` wherever it changes a route.

Run each operation through `web.Request`, which binds `Document` reads to the current opt-in and the caller's context. An older completion cannot replace the `Status` of a newer operation, and work that outlives a revocation returns `context.Canceled`. Page reads stay on the active origin. Direct connections use port 443 only, refuse names that resolve to any private, loopback or special-use address, ignore environment proxies, follow at most four redirects and send no `Referer`. Artwork (`Client.Cover`) and streams never carry page cookies. `Cover` accepts JPEG, PNG or WebP images up to 5 MiB, 8192 pixels per side and 12 megapixels.

Failures map to `ErrDisabled`, `ErrVerification`, `ErrRestricted`, `ErrWebsite`, `ErrLayout`, `ErrNetwork` and `ErrNoRenderer`, or to `online.ErrUnauthorized`, `online.ErrRateLimited` and `online.ErrNotFound`. None of them retains a URL or response body.

### Rendered documents

Assign `client.RenderPage = mediagui.NewPageRenderer(window)` before the first request. Documents of sites with `Render` set then load through the system engine, which runs site scripts and fetches subresources. The renderer runs at most two pages at a time per client. Each page gets a fresh untrusted session seeded only with the jar's cookies for that address, blocks images, media and fonts, and may navigate only on the requested HTTPS host. The result is a snapshot without scripts, styles or form fields, limited to 4 MiB. A rendered read has a 25-second deadline and a direct read 18 seconds.

On desktop, `NewPageRenderer` returns nil when no isolated engine is available, and `Document` reads HTML directly. On Android, a site view that cannot be created yields `ErrNoRenderer`, which also falls back to a direct read. For documents whose cards are inserted asynchronously, wrap the context with `web.WithReadySelector`. The host checks the selector at 100 ms intervals for up to 2.5 seconds within the original deadline, then takes the snapshot regardless. Desktop schedules the checks in Go so browser throttling of timers in hidden views cannot extend the wait.

### Direct streams and the loopback relay

`Client.DirectStreams` reads `<video>` sources from a page that the adapter has already verified as the selected item. It returns up to 12 progressive `.mp4` or `.webm` and HLS `.m3u8` choices from approved hosts. It skips audio and `data-drm` sources and reads an expiry from an `expires` or `exp` query parameter. A page with several players or only script-driven playback returns `ErrWebsite`. When every candidate has expired, it returns `online.ErrExpired`.

`Client.ServeStream` gives a native decoder a temporary `http://127.0.0.1:<port>/<random>/video.<ext>` address until its context is canceled. Only progressive MP4 or WebM and HLS are relayed. Other choices return `ErrWebsite` so the host can open the website instead. The relay answers only GET and HEAD requests for addresses it issued and rejects requests carrying an `Origin` header. It forwards a single byte range, checks every redirect and playlist entry against the site policy, verifies the container signature of initial responses and stops after 30 seconds without data. HLS playlists are rebuilt. A master playlist keeps at most 24 variants with only their bandwidth, and a media playlist must be a complete MPEG-TS VOD list. Encryption keys, alternate renditions, variables, live playlists and unknown tags are rejected. The failure callback runs at most once, possibly on a relay goroutine.

### Website player

`mediagui.WebsitePlayer.Open(window, client, source, target, open, post, failed)` opens an approved page of an enabled source. Call it on the UI thread. Android uses an isolated `androidhost.SiteView` and desktop uses the system engine with an ephemeral session. If neither is available, `open` hands the page to the system browser (`mygo.Shell.OpenExternal` by default) and both views stay nil. Mount `View()` with `ui.WebView` on desktop or `AndroidView()` with `ui.NativeView` on Android. `post` schedules load-failure handling on the UI thread, where the player closes and `failed` receives `web.ErrNetwork`. `mediagui.NeedsWebsite(err)` recognizes the `ErrWebsite` and `ErrVerification` results that call for the website. Close the player on lock, hide or exit.

Set `WebsitePlayer.Selector` to a trusted CSS selector for the site's player container. In the top-level document, the engine expands a unique match in place without moving it, so the site's scripts, controls and media session keep running. With no match or several matches, the whole page remains usable for sign-in and verification. Navigation stays on the target's HTTPS host. An embedded player closes when the host's page guard rejects a navigation. The system browser controls its own subsequent navigation. Render related items in the host's own navigation tree.

### Android verification

For an interactive metadata check that may visit the provider's account pages, call `SiteVerification.Open` on a fresh instance with the approved HTTPS URL and host-configured DNS roots. `SiteView.LoadVerification` permits those roots and their subdomains for visible navigation. `ReadVerification` returns to the requested page in the same profile. A redirect can request more user interaction without exposing the destination or its contents. `IdleVerification` unloads the document before [short-term reuse](user-guide.md#continue-a-metadata-lookup-after-verification). Ordinary browsing and website playback retain their original host restrictions.

When a document read reports `ErrVerification` or `online.ErrUnauthorized`, `Client.Verification(err)` returns the interrupted page and a one-use callback that is valid only for the same opt-in. On Android, open that page with `mediagui.NewSiteVerification(target, post, failed)`, mount its `View()` and call `Cookies()` only when the user asks for a recheck. Other platforms receive `ErrNoRenderer`. Reading cookies requires the AndroidX WebKit `GET_COOKIE_INFO` feature. `Cookies()` keeps only records for the page's exact host. Convert them to `http.Cookie` values and pass them to the callback, which narrows them to that host and stores them only in the page jar. Retry the original operation to learn whether the page is accessible. Close the check on cancellation, navigation or backgrounding without submitting its records.
