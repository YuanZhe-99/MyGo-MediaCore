package core

import "testing"

// TestLegacyProbePort checks opt-in TCP compatibility and old option precedence.
func TestLegacyProbePort(t *testing.T) {
	for _, tc := range []struct {
		opts NetworkOptions
		want uint16
	}{
		{NetworkOptions{}, 0},
		{NetworkOptions{DiscoverPort: 1234}, 1234},
		{NetworkOptions{LegacyProbePort: 2345, DiscoverPort: 1234}, 2345},
	} {
		if got := tc.opts.legacyProbePort(); got != tc.want {
			t.Errorf("TCP probe port = %d, want %d", got, tc.want)
		}
	}
}
