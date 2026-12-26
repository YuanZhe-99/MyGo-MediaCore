package peer

import (
	"net"
	"strconv"
	"testing"

	"github.com/YuanZhe-99/MyGo-Network/nodeid"
)

// TestAdvertisementUsesListenerPort separates multicast transport from the advertised TCP service.
func TestAdvertisementUsesListenerPort(t *testing.T) {
	addr := ""
	d := NewDiscovery(Identity{MyGoNodeID: nodeid.Derive("test", "listener").Hex()}, "node", 1234, func() string { return addr })
	defer d.Close()
	for _, port := range []uint16{0, 2345, 3456} {
		addr = net.JoinHostPort(net.IPv4zero.String(), strconv.Itoa(int(port)))
		d.mu.Lock()
		ad := d.buildAdvertisementLocked()
		d.mu.Unlock()
		if port == 0 && ad != nil || port != 0 && (ad == nil || ad.Port != port) {
			t.Fatalf("unexpected advertisement for listener port %d", port)
		}
	}
}
