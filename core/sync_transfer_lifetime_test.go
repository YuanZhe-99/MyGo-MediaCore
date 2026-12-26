package core

import (
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/peersync"
)

// TestLateSyncProgressCannotOwnLease reenters delivery with an obsolete snapshot.
func TestLateSyncProgressCannotOwnLease(t *testing.T) {
	stale := []peersync.TransferProgress{{Direction: peersync.TransferDirectionSend, TotalFiles: 1}}
	n := &Node{bgCtx: t.Context(), lastSyncProgress: stale}
	_, finish, ok := n.BeginNetworkTask(t.Context(), "transfer")
	if !ok {
		t.Fatal("task refused")
	}
	defer finish()
	calls := 0
	unsubscribe := n.SubscribeSyncProgress(func(list []peersync.TransferProgress) {
		calls++
		if len(list) != 0 || calls != 1 {
			t.Fatal("obsolete snapshot reached subscriber")
		}
		n.onPeerSyncProgress(stale)
	})
	defer unsubscribe()
	n.onPeerSyncProgress(nil)
	if calls != 1 || len(n.leases) != 1 {
		t.Fatal("display ended an active task")
	}
	finish()
	n.onPeerSyncProgress(stale)
	if len(n.leases) != 0 || calls != 1 {
		t.Fatal("obsolete progress revived a finished task")
	}
}
