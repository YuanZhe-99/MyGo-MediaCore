# Online adapters

`github.com/YuanZhe-99/MyGo-MediaCore/online` defines Go interfaces for host applications. The package ships without providers, a registry, a network client or background jobs. Importing it enables no service. No account, node, database, API route or initialization step is required.

## Website and playback hosts

`online/web` has no built-in sources. Supply a `Site` per stable identifier with its default domain, editability, same-origin redirect policy, logical paths, rendering and asset hosts. Construct a client with `New`, call `SetEnabled`, then run cancellable `Document` reads inside `Request`. `SetDomain` revokes old requests, cookies, learned paths and cursors. Enable the new origin explicitly. Direct requests accept only public HTTPS destinations. Artwork and streams carry no page cookies.

Install `mediagui.NewPageRenderer` before starting requests. The system engine runs site scripts and handles subresources. A host can pass `web.WithReadySelector` for a document with asynchronously populated cards. The engine waits briefly for a match within the original deadline. Keep selectors, item identities and preferences in the host. `Client.DirectStreams` extracts direct video choices from a verified item page. `Client.ServeStream` serves direct media and supported unencrypted playlists through a temporary loopback address, checking every target. Cancel its context to close the relay.

Set `mediagui.WebsitePlayer.Selector` to a trusted CSS selector for the site's player container. The engine expands a unique match in place and retains its scripts, controls and media session. A page without a match remains accessible for sign-in and verification. Mount `View()` with `ui.WebView` on desktop or `AndroidView()` with `ui.NativeView` on Android. Both are nil after external handoff. Close the player on lock, hide or exit. Render related items in the host's own navigation tree.

For a user-assisted check on Android, open the approved original address with `mediagui.NewSiteVerification`, mount its `View()` and request `Cookies()` only on explicit recheck. This requires `GET_COOKIE_INFO`. Pass accepted records through the original `Client.Verification` callback. A retry determines whether the page is accessible. Close the check on cancellation or backgrounding without submitting its records.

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

Discover catalog and resource channels independently. Choose a `Channel.Ref` from the enabled adapter and pass it in `BrowseQuery.Channel`. The host supplies the labels, category mapping, filter values and sort choices. To list top-level categories leave `Category` empty. To descend, repeat `Categories` with the chosen `Category.Ref`. Use that same reference in `Browse` to open its items. Validate the query against the adapter's own channel before requesting a page. Check that the category belongs to that channel and that the supplied filter values are supported.

A channel can select `ReleaseDate` or `AdditionDate` for items, or `PublicationDate` for resources. Use the source's calendar when constructing the inclusive `From` and exclusive `Until` boundaries. A zero boundary is open. Missing dates stay unknown and fail an active range filter. A newly listed older item qualifies by `Added` alone. Its `Released` date stays unchanged. `Magnet.Published` refers only to the resource.

`BrowsePages` takes a context for one account session and view, the initial query, and one bound adapter method. Each iteration reads one page on demand. Cancel that context and start again at page one on a change of source, account, operation, channel, parent, range, filters, sort, locale or limit. Keep scroll and selection in the host. The iterator rejects a supplied initial cursor, repeated continuations and oversized pages. It discards a response if the context was canceled during the call. A page with no matches can still have a continuation. Browsing never requests streams or starts transfers.

## Search and pagination

1. Start only after the user chooses a source and submits a query. Pass the entered `Text`, an optional BCP 47 `Locale`, a page size `Limit` and an empty `Cursor`. The default limit is selected by the adapter when `Limit` is zero. Reject blank queries and negative limits. Limit each response to the requested page size when positive.
2. Keep each opaque `NextCursor` with the original source, operation, account, text, locale and page size. An empty cursor ends pagination. Drop it when any input changes. Stop if a cursor repeats. Cancel previous work and discard late responses on source or account changes, lock and view dismissal.
3. Preserve each `Ref` as the pair `(AdapterID, ItemID)`. IDs must be stable within the source, opaque and free of credentials. Keep results separate from local media IDs, catalog sync and permanent playback history. Empty results are a successful empty page.

## Resolve a playback choice

After a user selects an item, check `request.Item.Validate(a.ID())` and call `ResolvePlayback` on that source only. Return one or more authorized alternatives in preferred order. Use `Progressive`, `HLS` or `DASH` to describe the transfer format. The host decides which, if any, are playable on the current platform. Keep a signed address in memory and use `stream.URL.Raw()` only at the authorized playback boundary. Resolve again after expiry. `ExpiresAt.IsZero()` means no expiry was provided.

`Stream.Validate(now)` checks format, expiry and HTTPS address syntax without network access. Hosts still verify source policy, destination addresses, redirects, playlists, segments and TLS at connection time. Use scoped credentials held by the host. Avoid forwarding authorization to unrelated origins. These interfaces provide no player, proxy, decoder or access-control bypass. Local and authenticated peer playback continue to use `resolver` and `streaming`.

## Handle a magnet result

Invoke `SearchMagnets` only for a separate, explicit request. Treat `Magnet.URI` as untrusted and keep it out of the catalog and normal logs. `result.Validate(a.ID())` checks source ownership, nonnegative numbers and the shape of the `magnet:` URI and its `xt` URNs. Show the title, size and available peer counts for review. Unknown counts differ from zero. Searching neither starts a transfer nor contacts a tracker.

To search another source, let the user edit and confirm a title or host identifier. Start a fresh `Query` with that text alone. Keep references, cursors, sessions and playback links at the original source. Use [download review](downloads.md) to check engine compatibility and duplicates offline. Require a separate confirmation, an authorized destination library and a fresh grant check before submission. Search metadata grants no control over engine arguments, paths or permissions.

## Errors, privacy and tests

Honor cancellation and deadlines. Preserve `context.Canceled` and `context.DeadlineExceeded`. Use `errors.Is` with `ErrUnsupported`, `ErrInvalid`, `ErrNotFound`, `ErrUnauthorized`, `ErrRateLimited` and `ErrExpired` to let the host choose localized feedback. Return `ErrNotFound` when a selected item has disappeared. Keep raw responses, cookies, account credentials and complete links out of errors. Require authorized use and respect source terms, limits and access challenges. Metadata enrichment through `fetchcore` stays independent.

Before enabling a real adapter, test with offline fixtures for partial capabilities, no matches, page boundaries, source mismatch, stale results, cancellation, unsupported formats, expired URLs and untrusted magnet input. Verify that a canceled or rejected action cannot start playback or submit a download. Keep any future source implementation and credential storage in the host.
