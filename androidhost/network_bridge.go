package androidhost

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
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

// hostBridgeProvider registers h with androidbridge.RegisterNativeProvider so
// androidbridge.IdleSuspendHook() invokes Host.CloseBridge() (calling
// MyGoBridgeClient.close() -> unbindService) whenever bridge.Manager enters
// background idle suspend.
type hostBridgeProvider struct {
	h       Host
	mu      sync.Mutex
	idle    atomic.Bool
	closed  atomic.Bool
	epoch   atomic.Uint64
	once    sync.Once
	gate    chan struct{}
	lastID  nodeid.NodeID
	idMu    sync.Mutex
	watcher io.Closer
}

var bridgeRegistration sync.Mutex
var currentProvider atomic.Pointer[hostBridgeProvider]

// WakeBridge reopens admission for the currently registered provider.
func (p *hostBridgeProvider) WakeBridge() {
	p.mu.Lock()
	if !p.closed.Load() && currentProvider.Load() == p {
		p.idle.Store(false)
	}
	p.mu.Unlock()
}

func (p *hostBridgeProvider) SelfAndroidID() (string, error) {
	return "", errBridgeUnsupported
}

func (p *hostBridgeProvider) QuerySiblingIdentities(context.Context) ([]androidbridge.PeerIdentity, error) {
	return nil, nil
}

// openGate serializes native opens and teardown with cancellable admission.
func (p *hostBridgeProvider) openGate() chan struct{} {
	p.once.Do(func() { p.gate = make(chan struct{}, 1) })
	return p.gate
}

// OpenBridgeFD budgets the queue and native open against the same deadline.
func (p *hostBridgeProvider) OpenBridgeFD(ctx context.Context) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	epoch := p.epoch.Load()
	gate := p.openGate()
	select {
	case <-ctx.Done():
		return -1, ctx.Err()
	case gate <- struct{}{}:
		defer func() { <-gate }()
	}
	if err := ctx.Err(); err != nil {
		return -1, err
	}
	if p.closed.Load() || p.idle.Load() || epoch != p.epoch.Load() {
		return -1, bridge.ErrUnavailable
	}
	timeoutMs := 3000
	if dl, ok := ctx.Deadline(); ok {
		rem := int(time.Until(dl) / time.Millisecond)
		if rem < 1 {
			return -1, context.DeadlineExceeded
		}
		if rem < timeoutMs {
			timeoutMs = rem
		}
	}
	fd, err := p.h.OpenBridgeFD(timeoutMs)
	if err == nil && fd >= 0 && (ctx.Err() != nil || p.closed.Load() || epoch != p.epoch.Load()) {
		if f := os.NewFile(uintptr(fd), "bridge"); f != nil {
			_ = f.Close()
		}
		if ctx.Err() != nil {
			return -1, ctx.Err()
		}
		return -1, bridge.ErrUnavailable
	}
	return fd, err
}

func (p *hostBridgeProvider) LinkSnapshots() ([]androidbridge.LinkSnapshot, error) {
	raw := strings.TrimSpace(p.h.LinkSnapshotsJSON())
	if raw == "" {
		return nil, nil
	}
	var links []androidbridge.LinkSnapshot
	if err := json.Unmarshal([]byte(raw), &links); err != nil {
		return nil, err
	}
	return links, nil
}

// CloseBridge rejects pending opens and unbinds once after the current native call.
func (p *hostBridgeProvider) CloseBridge() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.h != nil && !p.idle.Swap(true) {
		p.epoch.Add(1)
		gate := p.openGate()
		gate <- struct{}{}
		defer func() { <-gate }()
		p.h.CloseBridge()
	}
}

// unregisterBridge retires the owner before removing shared providers.
// The caller holds bridgeRegistration throughout the transition.
func unregisterBridge(p *hostBridgeProvider) error {
	if p == nil || !currentProvider.CompareAndSwap(p, nil) {
		return nil
	}
	p.closed.Store(true)
	p.CloseBridge()
	p.idMu.Lock()
	androidbridge.RegisterNativeProvider(nil, "", "")
	p.idMu.Unlock()
	if p.watcher != nil {
		return p.watcher.Close()
	}
	return nil
}

var (
	_ androidbridge.NativeProvider      = (*hostBridgeProvider)(nil)
	_ androidbridge.BridgeIdleSuspender = (*hostBridgeProvider)(nil)
)

// RegisterNetworkBridge wires an Android Host into MyGo-Network's nodeid,
// bridge (Binder Os.socketpair FD + BridgeIdleSuspender idle unbind hook), and
// netaddr (ConnectivityManager link snapshots) hooks, and subscribes to live
// NodeID convergence updates.
// Inputs: h is the Android Host returned by NewHost (passing nil clears all
// registered hooks); onConverged is invoked with the canonical 16-hex NodeID
// whenever sibling consensus converges at runtime (typically wired to
// core.Node.UpdateMyGoNodeID).
// Returns: an io.Closer that stops WatchNodeID and unregisters the hooks.
func RegisterNetworkBridge(h Host, onConverged func(nodeID string)) io.Closer {
	bridgeRegistration.Lock()
	defer bridgeRegistration.Unlock()
	_ = unregisterBridge(currentProvider.Load())
	if h == nil {
		androidbridge.RegisterNativeProvider(nil, "", "")
		return closerFunc(nil)
	}

	// Register NativeProvider + BridgeIdleSuspender first so androidbridge.IdleSuspendHook()
	// unbinds BridgeService via h.CloseBridge(), then install the Kotlin-backed consensus,
	// bridge FD, and link snapshot callbacks.
	p := &hostBridgeProvider{h: h}
	currentProvider.Store(p)
	androidbridge.RegisterNativeProvider(p, "", "")

	var resolveProv func() (nodeid.NodeID, error)
	resolveProv = func() (nodeid.NodeID, error) {
		if p.closed.Load() {
			return nodeid.NodeID{}, bridge.ErrUnavailable
		}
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
		fd, err := p.OpenBridgeFD(ctx)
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

	p.watcher = h.WatchNodeID(func(raw string) {
		id, err := nodeid.Parse(raw)
		p.idMu.Lock()
		if err != nil || id.IsZero() || id == p.lastID || p.closed.Load() || currentProvider.Load() != p {
			p.idMu.Unlock()
			return
		}
		p.lastID = id
		// Re-registering the provider invalidates nodeid's local cache so
		// subsequent LocalNodeID() calls reflect the newly converged ID.
		nodeid.RegisterAndroidProvider(resolveProv)
		netaddr.InvalidateLocalCache()
		p.idMu.Unlock()
		if onConverged != nil {
			onConverged(id.Hex())
		}
	})

	return closerFunc(func() error {
		bridgeRegistration.Lock()
		defer bridgeRegistration.Unlock()
		return unregisterBridge(p)
	})
}

var errBridgeUnsupported = errors.New("androidhost: bridge FD unsupported on non-Android targets")
