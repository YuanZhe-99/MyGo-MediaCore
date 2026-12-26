package peersync

import (
	"reflect"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
)

// TestTransferActivitySeparatesRetainedProgress checks the final send edge
// even when a short request changes neither bytes nor the clock.
func TestTransferActivitySeparatesRetainedProgress(t *testing.T) {
	now := time.Unix(100, 0)
	e := NewEngine(Options{Clock: func() time.Time { return now }})
	defer e.Close()
	for range 2 {
		e.beginSendChunk("peer", "library", "file", "sample", 100, 0, peer.SyncProgressHint{}, false)
	}
	e.endSendChunk("peer", "library")
	if !e.HasActiveTransfer() {
		t.Fatal("first completion ended the other request")
	}
	live := e.ActiveTransfers()
	e.endSendChunk("peer", "library")
	retained := e.ActiveTransfers()
	if e.HasActiveTransfer() || len(retained) != 1 {
		t.Fatal("send activity must end before display expiry")
	}
	if reflect.DeepEqual(live, retained) {
		t.Fatal("snapshot deduplication would suppress the last completion")
	}
	e.startReceiveProgress("library", "remote", "peer", TransferPhasePreparing)
	if !e.HasActiveTransfer() {
		t.Fatal("retained send hid a live receive")
	}
	e.setReceivePhase("library", "peer", TransferPhasePaused)
	if e.HasActiveTransfer() {
		t.Fatal("paused receive counted as activity")
	}
	e.setReceivePhase("library", "peer", TransferPhaseVerifying)
	if !e.HasActiveTransfer() {
		t.Fatal("resumed receive lost activity during verification")
	}
	e.finishReceiveProgress("library", "peer")
	if e.HasActiveTransfer() {
		t.Fatal("receive cleanup left activity behind")
	}
}
