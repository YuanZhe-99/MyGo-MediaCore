# Watching together

## Starting a session

Only a host that explicitly calls `watchparty.Listen` opens a listener. Supply a reachable IP address and port, such as `127.0.0.1:0` for a local test. The initiator orders events for up to six hours. Close the host on lock or exit. There is no discovery, personal pairing, library route, history exchange or background activity in an application that leaves this package unused.

After user approval, send one `Host.Invite` result privately to each viewer. Protect the entire invitation in transit and keep it out of logs. It contains the address, session, server certificate and a single-use secret. The recipient checks the sender and destination before calling `Join` or `Decline`. Either consumes the invitation. The issuer can also call `Revoke`. Unused invitations expire within five minutes. TLS 1.3 authenticates the invited server and binds each accepted membership to a fresh client certificate held in memory. A copied invitation could be redeemed first by its holder. Use a trusted private channel.

## Connecting players

Use `Host.Owner` for the initiating player. Each participant declares capabilities on entry. `Grant` limits who may request playback changes and seeks. Removing a member invalidates its access. Changing control rights or selecting another item advances the epoch. Use `Leave` on exit or lock. The initiating application calls `Host.Close` to end the whole session.

1. The initiator sends `Select`. Optional numeric namespace, work and episode references require a shared authorized catalog. Otherwise show a local picker. Bind the result to the current item token. Never forward a file name, URL, ticket or credentials.
2. Each viewer sends `Ready` with its own `Binding`, or `Unavailable`. Agree on positive timeline and segment numbers only after confirming the same cut and part. Zero means unknown. Opt into following explicit seeks separately. A viewer can join late. A `Buffer` report changes only that viewer's status.
3. Drive `Client.Next` from the host's foreground loop. Process the `Update` returned by each `Send`, `Next` and `Reconnect` in order. Use one serialized player loop per client. When `LocalReady` is true, apply the absolute playing flag at the current position. Only `Update.SeekTo` requests a seek. A local switch clears the previous binding immediately. Confirm the new source with `Ready` before following again. A stale request returns the current snapshot and `ErrStale`. Ask for fresh input before trying another control.
4. On transport failure continue locally. `Disconnect` releases idle connections. `Reconnect` obtains a fresh snapshot and invalidates earlier requests. Sequence gaps also yield current state without an old seek. The client never replays offline controls. Save progress and history independently using each viewer's own edition and privacy settings.

## Timing and corrections

The initiator may publish `State` with a position and rate. Sampling is separate from control ordering. `Clock` estimates the offset from the lowest measured round trip using elapsed monotonic time. The receiver gets a projected position only for a compatible timeline and segment. `Drift.Adjust` ignores small errors and briefly changes speed for persistent moderate drift when supported. Apply its returned rate on every call, including the return to the user's speed. Large differences and unsupported rate changes require a local alignment decision. Never feed suggested positions into automatic seeks. Pause, buffering and selection changes invalidate old samples.

## Three-process example

With the external `ffmpeg` executable on `PATH`, run the following from the module root.

```sh
go run ./watchparty/cmd/demo
```

The example uses a loopback session and three independent processes. Each runs a headless player that decodes synthetic video into local frames. The example exercises distinct encodings, a different cut, guest control, disconnection, reconnection, a deliberate rewind, and departure. It requires no media library, account or display. It exercises local transport and decoding. Real network conditions and a graphical player's rendering and audio synchronization require separate measurements.
