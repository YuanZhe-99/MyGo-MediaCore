package peer

import (
	"context"
	"encoding/json"
	"net"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// DefaultDiscoveryPort is the UDP port used for opt-in LAN discovery when
// RemoteAccessEnabled is true.
const DefaultDiscoveryPort = 42890

// DiscoveredPeer represents an unpaired or paired Media Core node seen on the
// local network.
type DiscoveredPeer struct {
	ProtocolVersion int             `json:"protocolVersion"`
	NodeID          identity.NodeID `json:"nodeId"`
	MyGoNodeID      string          `json:"mygoNodeId,omitempty"`
	DisplayName     string          `json:"displayName"`
	PeerAddr        string          `json:"peerAddr"`
	CertSHA256      string          `json:"certSha256"`
	Platform        string          `json:"platform"`
	LastSeen        time.Time       `json:"lastSeen"`
}

// Discovery runs lightweight UDP LAN announcements strictly while remote access
// is enabled. It stops and closes its socket immediately when stopped.
type Discovery struct {
	mu         sync.Mutex
	localID    Identity
	mygoNodeID string
	name       string
	port       int
	addrFn     func() string
	cancel     context.CancelFunc
	conn       *net.UDPConn
	seen       map[identity.NodeID]DiscoveredPeer
}

// NewDiscovery constructs a LAN Discovery service for localID.
func NewDiscovery(localID Identity, displayName string, port int, addrFn func() string) *Discovery {
	if port <= 0 {
		port = DefaultDiscoveryPort
	}
	return &Discovery{
		localID:    localID,
		mygoNodeID: identity.NormalizeMyGoNodeID(localID.MyGoNodeID),
		name:       displayName,
		port:       port,
		addrFn:     addrFn,
		seen:       map[identity.NodeID]DiscoveredPeer{},
	}
}

// SetDisplayName updates the node display name broadcast in LAN discovery beacons.
func (d *Discovery) SetDisplayName(name string) {
	d.mu.Lock()
	d.name = strings.TrimSpace(name)
	d.mu.Unlock()
}

// SetMyGoNodeID updates the unified 16-hex MyGo NodeID broadcast in LAN discovery beacons.
func (d *Discovery) SetMyGoNodeID(id string) {
	norm := identity.NormalizeMyGoNodeID(id)
	d.mu.Lock()
	d.mygoNodeID = norm
	d.mu.Unlock()
}

// Start begins listening and periodically broadcasting LAN discovery beacons.
func (d *Discovery) Start(parent context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.conn != nil {
		return nil
	}
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: d.port})
	if err != nil {
		// Non-fatal if another instance holds the UDP port on the same machine.
		return err
	}
	ctx, cancel := context.WithCancel(parent)
	d.conn = conn
	d.cancel = cancel

	go d.readLoop(ctx, conn)
	go d.announceLoop(ctx, conn)
	return nil
}

// Stop halts LAN discovery and closes the UDP socket.
func (d *Discovery) Stop() {
	d.mu.Lock()
	cancel := d.cancel
	conn := d.conn
	d.cancel = nil
	d.conn = nil
	d.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if conn != nil {
		_ = conn.Close()
	}
}

// List returns peers discovered on the LAN within the last 30 seconds.
func (d *Discovery) List() []DiscoveredPeer {
	d.mu.Lock()
	defer d.mu.Unlock()
	cutoff := time.Now().UTC().Add(-30 * time.Second)
	var out []DiscoveredPeer
	for id, p := range d.seen {
		if p.LastSeen.Before(cutoff) {
			delete(d.seen, id)
			continue
		}
		out = append(out, p)
	}
	return out
}

func (d *Discovery) readLoop(ctx context.Context, conn *net.UDPConn) {
	buf := make([]byte, 2048)
	for {
		if ctx.Err() != nil {
			return
		}
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		n, raddr, err := conn.ReadFromUDP(buf)
		if err != nil {
			continue
		}
		var msg DiscoveredPeer
		if json.Unmarshal(buf[:n], &msg) != nil {
			continue
		}
		if !identity.ValidID(string(msg.NodeID)) || msg.NodeID == d.localID.NodeID {
			continue
		}
		if host, port, err := net.SplitHostPort(msg.PeerAddr); err == nil && (host == "" || host == "0.0.0.0" || host == "::") {
			msg.PeerAddr = net.JoinHostPort(raddr.IP.String(), port)
		}
		msg.MyGoNodeID = identity.NormalizeMyGoNodeID(msg.MyGoNodeID)
		msg.LastSeen = time.Now().UTC()
		d.mu.Lock()
		d.seen[msg.NodeID] = msg
		d.mu.Unlock()
	}
}

func (d *Discovery) announceLoop(ctx context.Context, conn *net.UDPConn) {
	bcast := &net.UDPAddr{IP: net.IPv4bcast, Port: d.port}
	send := func() {
		addr := ""
		if d.addrFn != nil {
			addr = d.addrFn()
		}
		if addr == "" {
			return
		}
		d.mu.Lock()
		name := d.name
		mygoID := d.mygoNodeID
		d.mu.Unlock()
		b, _ := json.Marshal(DiscoveredPeer{
			ProtocolVersion: PeerProtocolVersion,
			NodeID:          d.localID.NodeID,
			MyGoNodeID:      mygoID,
			DisplayName:     name,
			PeerAddr:        addr,
			CertSHA256:      d.localID.CertSHA256,
			Platform:        runtime.GOOS + "/" + runtime.GOARCH,
		})
		_, _ = conn.WriteToUDP(b, bcast)
	}
	send()
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			send()
		}
	}
}
