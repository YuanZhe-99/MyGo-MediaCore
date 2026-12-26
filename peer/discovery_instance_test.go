package peer

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-Network/bridge"
	"github.com/YuanZhe-99/MyGo-Network/landisc"
	"github.com/YuanZhe-99/MyGo-Network/nodeid"
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

// TestDiscoveryBridgeConflict checks that a rejected registration cannot become a hostname fallback.
func TestDiscoveryBridgeConflict(t *testing.T) {
	id := nodeid.NodeID{4}
	pin := strings.Repeat("a", 64)
	m := &NetworkManager{cfg: NetworkConfig{AppID: "org.example.host", ServiceName: "media"}}
	good := bridge.ServiceRegistration{AppID: m.cfg.AppID, Service: m.cfg.ServiceName, Port: 1234, Meta: map[string]string{"cert_sha256": pin}}
	record := bridge.PeerRecord{NodeID: id, Hostname: peerdisc.FormatMeshHostname("media", id.Hex(), 2345)}
	for _, bad := range []bridge.ServiceRegistration{
		{Service: "other", Port: 2345}, {Service: "media", AppID: "org.example.other", Port: 2345},
		{Service: "media", Port: 2345, Meta: map[string]string{"cert_sha256": pin[:63] + "b"}},
		{Service: "media", Port: 2345, Meta: map[string]string{"cert_fp": pin[:8]}},
		{Service: "media", Port: 2345, Meta: map[string]string{"mygo_node_id": nodeid.NodeID{5}.Hex()}},
	} {
		record.Services = []bridge.ServiceRegistration{bad}
		if len(m.discoveryBridgeRecords([]bridge.PeerRecord{record}, pin)) != 0 {
			t.Fatal("conflict fell back to hostname")
		}
		record.Services = append(record.Services, good)
		got := m.discoveryBridgeRecords([]bridge.PeerRecord{record}, pin)
		if len(got) != 1 || len(got[0].Services) != 1 || got[0].Services[0].Port != good.Port {
			t.Fatal("sibling registration lost or mixed")
		}
	}
	record.Services = nil
	if len(m.discoveryBridgeRecords([]bridge.PeerRecord{record}, pin)) != 1 {
		t.Fatal("legacy hostname dropped")
	}
	record.Hostname = peerdisc.FormatMeshHostname("other", id.Hex(), 2345)
	if len(m.discoveryBridgeRecords([]bridge.PeerRecord{record}, pin)) != 0 {
		t.Fatal("foreign hostname admitted")
	}
}

// TestDiscoveryCertificateHints distinguishes missing evidence from malformed or conflicting evidence.
func TestDiscoveryCertificateHints(t *testing.T) {
	pin := strings.Repeat("a", 64)
	for _, meta := range []map[string]string{
		{"cert_fp": pin[:15]}, {"cert_fp": pin[:17]}, {"cert_fp": strings.Repeat("x", 16)},
		{"cert_fp": " "}, {"cert_fp": pin[:16] + " "},
		{"cert_sha256": pin[:63]}, {"cert_sha256": strings.Repeat("x", 64)},
		{"cert_sha256": pin, "cert_fp": strings.Repeat("b", 16)},
	} {
		if matchingCertificate(meta, "") || matchingCertificate(meta, pin) {
			t.Fatal("invalid hint accepted")
		}
	}
	if matchingCertificate(map[string]string{"cert_sha256": pin[:63] + "b", "cert_fp": pin[:16]}, pin) {
		t.Fatal("matching prefix hid full mismatch")
	}
	if !matchingCertificate(nil, pin) || !matchingCertificate(map[string]string{"cert_fp": strings.ToUpper(pin[:16])}, pin) {
		t.Fatal("legacy hint rejected")
	}
}

// TestDiscoveryInstanceOwnership checks both input orders and same-device self filtering.
func TestDiscoveryInstanceOwnership(t *testing.T) {
	a := DiscoveredPeer{MyGoNodeID: nodeid.NodeID{1}.Hex(), NodeID: identity.NodeID(strings.Repeat("a", 32)), CertSHA256: strings.Repeat("a", 64), PeerAddr: "a.example:1234", DisplayName: "A", NetworkID: "shared", Source: DiscoverySourceAssistant, LastSeen: time.Unix(20, 0)}
	b := DiscoveredPeer{MyGoNodeID: a.MyGoNodeID, NodeID: identity.NodeID(strings.Repeat("b", 32)), CertSHA256: strings.Repeat("b", 64), PeerAddr: "b.example:2345", DisplayName: "B", Source: DiscoverySourceLAN, LastSeen: time.Unix(10, 0)}
	if got := MergeDiscoveredPeers(a.NodeID, a.MyGoNodeID, []DiscoveredPeer{a, b}); !slices.Equal(got, []DiscoveredPeer{b}) {
		t.Fatal("sibling filtered as self")
	}
	for range 2 {
		for _, rows := range [][]DiscoveredPeer{{a, b}, {b, a}} {
			got := MergeDiscoveredPeers("", "", rows)
			if len(got) != 2 || !slices.Contains(got, a) || !slices.Contains(got, b) {
				t.Fatal("conflicting observations combined")
			}
		}
		b.NodeID = a.NodeID
	}
	b.CertSHA256 = a.CertSHA256
	for _, rows := range [][]DiscoveredPeer{{a, b}, {b, a}} {
		if got := MergeDiscoveredPeers("", "", rows); !slices.Equal(got, []DiscoveredPeer{b}) {
			t.Fatal("LAN observation was not kept intact")
		}
	}
	a.certPrefix, a.CertSHA256 = b.CertSHA256[:16], ""
	for _, rows := range [][]DiscoveredPeer{{a, b}, {b, a}} {
		if got := MergeDiscoveredPeers("", "", rows); !slices.Equal(got, []DiscoveredPeer{b}) {
			t.Fatal("matching legacy hint displaced the complete LAN record")
		}
	}
	a.certPrefix = strings.Repeat("b", 16)
	if got := MergeDiscoveredPeers("", "", []DiscoveredPeer{a, b}); len(got) != 2 {
		t.Fatal("conflicting prefix merged with LAN")
	}
}

// TestDiscoveryPathMetadata checks that a device aggregate cannot supply another endpoint's identity.
func TestDiscoveryPathMetadata(t *testing.T) {
	id := nodeid.NodeID{2}
	now := time.Unix(30, 0).UTC()
	m := &NetworkManager{standaloneObserved: time.Unix(10, 0).UTC()}
	p := peerdisc.DiscoveredPeer{NodeID: id, DisplayName: "aggregate", ProbedVerified: true, Meta: map[string]string{"cert_sha256": strings.Repeat("c", 64)}, Endpoints: []peerdisc.DiscoveredEndpoint{
		{Channel: peerdisc.ChannelBridge, Addr: "a.example:1234", Port: 1234, NetworkID: "local", PublicNetID: "shared", Meta: map[string]string{"display_name": "A", "node_id": strings.Repeat("a", 32), "cert_sha256": strings.Repeat("a", 64)}},
		{Channel: peerdisc.ChannelLAN, Addr: "b.example:2345", Port: 2345, Meta: map[string]string{"display_name": "B", "node_id": strings.Repeat("b", 32), "cert_sha256": strings.Repeat("b", 64)}},
		{Channel: peerdisc.ChannelStandalone, Addr: "c.example:3456", Port: 3456, PublicNetID: "mesh"},
		{Channel: peerdisc.ChannelBridge, Addr: "d.example:4567", Port: 4567, Meta: map[string]string{"cert_fp": "a"}},
		{Channel: peerdisc.ChannelBridge, Addr: "e.example:5678", Port: 5678, Meta: map[string]string{"mygo_node_id": nodeid.NodeID{3}.Hex()}},
	}}
	for range 2 {
		got := m.convertSnapshotPeers([]peerdisc.DiscoveredPeer{p}, nil, now)
		if len(got) != 3 {
			t.Fatalf("got %d cards", len(got))
		}
		for _, card := range got {
			switch card.PeerAddr {
			case "a.example:1234", "b.example:2345":
				label := card.PeerAddr[:1]
				if card.DisplayName != strings.ToUpper(label) || string(card.NodeID) != strings.Repeat(label, 32) || card.CertSHA256 != strings.Repeat(label, 64) || card.NetworkID != map[string]string{"a": "shared", "b": ""}[label] {
					t.Fatal("mixed path identity")
				}
			case "c.example:3456":
				if card.NetworkID != "mesh" || card.CertSHA256 != "" || card.NodeID != "" || card.DisplayName == p.DisplayName || card.LastSeen != m.standaloneObserved {
					t.Fatal("unverified path inherited evidence")
				}
			default:
				t.Fatal("invalid card admitted")
			}
		}
		slices.Reverse(p.Endpoints)
	}
	lan := landisc.Peer{NodeID: id, Addr: "b.example:2345", DisplayName: "B", SeenAt: now, Meta: map[string]string{"cert_fp": "a"}}
	if len(convertLandiscPeers("", "", []landisc.Peer{lan})) != 0 {
		t.Fatal("invalid LAN hint admitted")
	}
}
