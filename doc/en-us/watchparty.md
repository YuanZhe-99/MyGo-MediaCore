# Watching together

`watchparty` coordinates independent players in an explicitly opened, temporary session. It has no dependency on media libraries, pairing or user data, and each viewer keeps playing its own local source.

## Starting a session

Only a host that explicitly calls `watchparty.Listen` opens a listener. Supply a concrete, reachable IP address and port, such as `127.0.0.1:0` for a local test. Unspecified and multicast addresses are rejected, and port zero picks a free port. The initiator orders events for up to six hours, after which the session closes itself. Close the host on lock or exit. There is no discovery, personal pairing, library route, history exchange or background activity in an application that leaves this package unused.

After user approval, send one `Host.Invite(ttl)` result privately to each viewer. Protect the entire invitation in transit and keep it out of logs. It contains the address, session, server certificate and a single-use secret. The recipient checks the sender and destination before calling `Join` or `Decline`. Either consumes the invitation. The issuer can also call `Revoke`. An invitation lasts at most five minutes. TLS 1.3 authenticates the invited server and binds each accepted membership to a fresh client certificate held in memory. A copied invitation could be redeemed first by its holder. Use a trusted private channel.

## Connecting players

Use `Host.Owner` for the initiating player, which always holds full control. Each participant declares its `Permissions` (`Control` for play and pause, `Seek` for explicit seeks) on entry, and an accepted guest starts without grants. `Host.Grant` changes a guest's rights within its declared capabilities. `Host.Remove` revokes a membership. Changing control rights, removing a member, a member leaving, or selecting another item advances the epoch and invalidates in-flight requests. Guests use `Leave` on exit or lock. The initiating application calls `Host.Close`, or `Leave` on `Host.Owner`, to end the whole session.

1. The initiator sends `Select`. Optional numeric namespace, work and episode references require a shared authorized catalog, and a nonzero `Item` needs both a namespace and a work. Otherwise show a local picker. Bind the result to the current item token. Never forward a file name, URL, ticket or credentials.
2. Each viewer sends `Ready` with its own `Binding`, or `Unavailable`. Agree on positive timeline and segment numbers only after confirming the same cut and part. Zero means unknown and never matches. Opt into following explicit seeks separately with `Binding.Follow`. A viewer can join late. A `Buffer` report changes only that viewer's status.
3. Drive `Client.Next` from the host's foreground loop. Process the `Update` returned by each `Send`, `Next` and `Reconnect` in order. Use one serialized player loop per client. The client creates no polling worker. When `LocalReady` is true, apply the absolute playing flag at the current position. Only `Update.SeekTo` requests a seek, and it reaches the viewer that sent the seek and following viewers with a matching binding. A local switch clears the previous binding immediately. Confirm the new source with `Ready` before following again. A stale request returns the current snapshot and `ErrStale`. Ask for fresh input before trying another control. Requests outside the sender's grants return `ErrDenied`.
4. On transport failure continue locally. `Disconnect` releases idle connections, and later `Send` and `Next` calls return `ErrOffline` until `Reconnect`. `Reconnect` obtains a fresh snapshot and invalidates earlier requests. Sequence gaps also yield current state without an old seek. The client never replays offline controls. Save progress and history independently using each viewer's own edition and privacy settings.

## Timing and corrections

While playing, ready and not buffering, the initiator may publish `State` with a position and rate. Sampling is separate from control ordering. `Clock` estimates the offset from the lowest measured round trip using elapsed monotonic time and ignores round trips above three seconds. `Reconnect` resets it. The receiver gets a projected position in `Update.Reference` only for a compatible timeline and segment and only from a sample at most ten seconds old.

`Drift.Adjust` ignores errors below 0.25 seconds. When the player supports rate changes, drift between 0.25 and 3 seconds that persists for one second changes the speed by 3% toward the reference for up to four seconds. Apply its returned rate on every call, including the return to the user's speed, and always pass the user's base rate rather than an adjusted one. Larger differences, or any noticeable drift without rate support, return the user's rate and request a local alignment decision. Never feed suggested positions into automatic seeks. Pause, buffering and selection changes invalidate old samples.

## Protocol and limits

All membership, status and control messages use a single `POST /watch/v1` endpoint at the invitation address. The server presents a self-signed Ed25519 certificate for `watch.invalid`, which the invitation carries as base64url DER and the client pins as its only trusted root. The server requires a client certificate, records its SHA-256 digest when the invitation is redeemed and accepts later calls only with the same certificate, a strictly increasing serial and the matching `<member>-<serial>` command ID. Session tickets are disabled and no secret appears in a URL. Members are identified only by random session-local IDs (`Client.ID`). Snapshots carry no device identity or media source. A stale request returns `409` with the current snapshot, and a rejected one returns `403`.

| Item | Limit |
|---|---|
| Protocol version | `watchparty.Version` (`1`) |
| Session lifetime | 6 hours, then the host closes automatically |
| Pending invitations | 32, each valid for at most 5 minutes |
| Participants | 16, including the initiator |
| Request and reply size | 4 KiB JSON request with unknown fields rejected; 16 KiB reply |
| Client request timeout | 5 seconds |
| Positions and rates | Positions from 0 to 7 days; rates above 0 and up to 16 |

## Three-process example

With the external `ffmpeg` executable on `PATH`, run the following from the module root.

```sh
go run ./watchparty/cmd/demo
```

The example opens a loopback session and starts two child processes, passing each invitation privately through standard input. Each of the three processes encodes its own synthetic clip, using two different codecs across the players, decodes it into local frames and runs a headless player. One viewer has a different cut with a 30-second lead-in. The run exercises guest control, offline playback during disconnection, reconnection without a missed seek, a deliberate rewind that only the matching cut follows, and departure, all within a one-minute limit. It requires no media library, account or display. It exercises local transport and decoding. Real network conditions and a graphical player's rendering and audio synchronization require separate measurements.
