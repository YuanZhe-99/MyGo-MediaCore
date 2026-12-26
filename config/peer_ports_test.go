package config

import (
	"net"
	"testing"
)

// TestLegacyPortOnExplicitHost preserves a manually scoped bind during migration.
func TestLegacyPortOnExplicitHost(t *testing.T) {
	for _, host := range []string{"localhost", net.IPv6loopback.String()} {
		if IsLegacyDefaultPeerListenAddr(net.JoinHostPort(host, legacyPeerListenPort)) {
			t.Fatal("explicit listener host treated as a retired wildcard default")
		}
	}
}
