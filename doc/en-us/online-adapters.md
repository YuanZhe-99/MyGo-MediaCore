# Online adapters

`github.com/YuanZhe-99/MyGo-MediaCore/online` defines Go interfaces for host applications. The package ships without providers, a registry, a network client or background jobs. Importing it enables no service. No account, node, database, API route or initialization step is required.

## Choose the capabilities

Every adapter provides a stable `ID() string`. The host assigns a unique, non-secret ID to each source and retains its own enabled instances. Discover each optional interface with a Go type assertion. A search-only adapter is valid. A playback adapter can also receive a known reference from the host. A magnet-only adapter can handle its own search field.

| Interface | Operation | Result |
|---|---|---|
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

See the [executable example](../../online/example_test.go) for a complete in-memory adapter and separate calls to each capability. Run `go test ./online` without a network connection. The fixture uses invented data and a reserved `.invalid` address.

## Search and pagination

1. Start only after the user chooses a source and submits a query. Pass the entered `Text`, an optional BCP 47 `Locale`, a page size `Limit` and an empty `Cursor`. The default limit is selected by the adapter when `Limit` is zero. Reject blank queries and negative limits. Limit each response to the requested page size when positive.
2. Keep each opaque `NextCursor` with the original source, operation, account, text, locale and page size. An empty cursor ends pagination. Drop it when any input changes. Stop if a cursor repeats. Cancel previous work and discard late responses on source or account changes, lock and view dismissal.
3. Preserve each `Ref` as the pair `(AdapterID, ItemID)`. IDs must be stable within the source, opaque and free of credentials. Keep results separate from local media IDs, catalog sync and permanent playback history. Empty results are a successful empty page.

## Resolve a playback choice

After a user selects an item, check `request.Item.Validate(a.ID())` and call `ResolvePlayback` on that source only. Return one or more authorized alternatives in preferred order. Use `Progressive`, `HLS` or `DASH` to describe the transfer format. The host decides which, if any, are playable on the current platform. Keep a signed address in memory and use `stream.URL.Raw()` only at the authorized playback boundary. Resolve again after expiry. `ExpiresAt.IsZero()` means no expiry was provided.

`Stream.Validate(now)` checks format, expiry and HTTPS address syntax without network access. Hosts still verify source policy, destination addresses, redirects, playlists, segments and TLS at connection time. Use scoped credentials held by the host. Avoid forwarding authorization to unrelated origins. These interfaces provide no player, proxy, decoder or access-control bypass. Local and authenticated peer playback continue to use `resolver` and `streaming`.

## Handle a magnet result

Invoke `SearchMagnets` only for a separate, explicit request. Treat `Magnet.URI` as untrusted and keep it out of the catalog and normal logs. `result.Validate(a.ID())` checks source ownership, nonnegative numbers and the shape of the `magnet:` URI and its `xt` URNs. Show the title, size and available peer counts for review. Unknown counts differ from zero. Searching neither starts a transfer nor contacts a tracker.

If a host later offers downloads, require user confirmation, an authorized destination library and a fresh grant check. Only then supply `result.URI.Raw()` to the normal [download validation and staging path](downloads.md). The existing engine's supported hash and tracker rules apply. Never convert search metadata into engine arguments, paths or permissions. No handoff is implemented here.

## Errors, privacy and tests

Honor cancellation and deadlines. Preserve `context.Canceled` and `context.DeadlineExceeded`. Use `errors.Is` with `ErrUnsupported`, `ErrInvalid`, `ErrNotFound`, `ErrUnauthorized`, `ErrRateLimited` and `ErrExpired` to let the host choose localized feedback. Return `ErrNotFound` when a selected item has disappeared. Keep raw responses, cookies, account credentials and complete links out of errors. Require authorized use and respect source terms, limits and access challenges. Metadata enrichment through `fetchcore` stays independent.

Before enabling a real adapter, test with offline fixtures for partial capabilities, no matches, page boundaries, source mismatch, stale results, cancellation, unsupported formats, expired URLs and untrusted magnet input. Verify that a canceled or rejected action cannot start playback or submit a download. Keep any future source implementation and credential storage in the host.
