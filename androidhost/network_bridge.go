package androidhost

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-Network/androidbridge"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/netaddr"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
)

type closerFunc func() error

func (f closerFunc) Close() error {
	if f == nil {
		return nil
	}
	return f()
}

// RegisterNetworkBridge wires an Android Host into MyGo-Network's nodeid,
// bridge (Binder Os.socketpair FD), and netaddr (ConnectivityManager link
// snapshots) hooks, and subscribes to live NodeID convergence updates.
// Inputs: h is the Android Host returned by NewHost (passing nil clears all
// registered hooks); onConverged is invoked with the canonical 16-hex NodeID
// whenever sibling consensus converges at runtime (typically wired to
// core.Node.UpdateMyGoNodeID).
// Returns: an io.Closer that stops WatchNodeID and unregisters the hooks.
func RegisterNetworkBridge(h Host, onConverged func(nodeID string)) io.Closer {
	if h == nil {
		nodeid.RegisterAndroidProvider(nil)
		bridge.RegisterPlatformDialer(nil)
		netaddr.RegisterInterfaceProvider(nil)
		return closerFunc(nil)
	}

	var resolveProv func() (nodeid.NodeID, error)
	resolveProv = func() (nodeid.NodeID, error) {
		raw, err := h.ResolveNodeID()
		if err != nil {
			return nodeid.NodeID{}, err
		}
		id, err := nodeid.Parse(raw)
		if err != nil {
			return nodeid.NodeID{}, err
		}
		return id, nil
	}
	nodeid.RegisterAndroidProvider(resolveProv)

	bridge.RegisterPlatformDialer(func(ctx context.Context) (net.Conn, error) {
		timeoutMs := 3000
		if dl, ok := ctx.Deadline(); ok {
			rem := int(time.Until(dl) / time.Millisecond)
			if rem < 500 {
				rem = 500
			}
			if rem < timeoutMs {
				timeoutMs = rem
			}
		}
		fd, err := h.OpenBridgeFD(timeoutMs)
		if err != nil {
			return nil, err
		}
		if fd < 0 {
			return nil, androidbridge.ErrInvalidFD
		}
		return androidbridge.ConnFromFD(fd, "mygo-android-bridge")
	})

	netaddr.RegisterInterfaceProvider(func() ([]netaddr.InterfaceSnapshot, error) {
		raw := strings.TrimSpace(h.LinkSnapshotsJSON())
		if raw == "" {
			return nil, nil
		}
		var links []androidbridge.LinkSnapshot
		if err := json.Unmarshal([]byte(raw), &links); err != nil {
			return nil, err
		}
		return androidbridge.ToInterfaceSnapshots(links), nil
	})

	watcher := h.WatchNodeID(func(raw string) {
		id, err := nodeid.Parse(raw)
		if err != nil {
			return
		}
		// Re-registering the provider invalidates nodeid's local cache so
		// subsequent LocalNodeID() calls reflect the newly converged ID.
		nodeid.RegisterAndroidProvider(resolveProv)
		netaddr.InvalidateLocalCache()
		if onConverged != nil {
			onConverged(id.Hex())
		}
	})

	var once sync.Once
	return closerFunc(func() error {
		var err error
		once.Do(func() {
			if watcher != nil {
				err = watcher.Close()
			}
			nodeid.RegisterAndroidProvider(nil)
			bridge.RegisterPlatformDialer(nil)
			netaddr.RegisterInterfaceProvider(nil)
		})
		return err
	})
}

var errBridgeUnsupported = errors.New("androidhost: bridge FD unsupported on non-Android targets")
