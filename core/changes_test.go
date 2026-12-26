package core

import "testing"

// TestChangeSubscription checks monotonic publication versions, legacy compatibility and reentrant removal.
func TestChangeSubscription(t *testing.T) {
	n := &Node{}
	legacy := 0
	off := n.Subscribe(func() { legacy++ })
	defer off()
	var seen []Change
	var unsubscribe func()
	unsubscribe = n.SubscribeChanges(func(c Change) {
		seen = append(seen, c)
		if len(seen) == 2 {
			unsubscribe()
		}
	})
	n.publishChange(NetworkChanged)
	n.notify()
	n.notify()
	if legacy != 3 || len(seen) != 2 || seen[0].Kind != NetworkChanged || seen[1].Kind != DataChanged || seen[1].Revision <= seen[0].Revision {
		t.Fatalf("publications %+v, legacy %d", seen, legacy)
	}
}
