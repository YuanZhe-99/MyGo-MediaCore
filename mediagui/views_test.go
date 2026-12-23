package mediagui

import (
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TestTaskOrderingAndGuardPresentation verifies the filters, default-deny grant and mirrored warnings.
func TestTaskOrderingAndGuardPresentation(t *testing.T) {
	tasks := GroupTasks([]storage.TaskRecord{
		{TaskID: "one", Status: "warning"}, {TaskID: "two", Status: "Running"},
		{TaskID: "three", Status: " failed "}, {TaskID: "four", Status: "completed"},
		{TaskID: "five", Status: "paused"},
	})
	if len(tasks.Attention) != 2 || tasks.Attention[0].TaskID != "one" || tasks.Attention[1].TaskID != "three" ||
		len(tasks.Paused) != 1 || len(tasks.Running) != 1 || len(tasks.Finished) != 1 {
		t.Fatalf("grouping changed the task order or availability: %+v", tasks)
	}
	if EffectiveSyncMode(FindPermission(nil, "peer", "library")) != storage.SyncModeStream ||
		EffectiveSyncMode(storage.PeerLibraryPermission{CanPlay: true}) != storage.SyncModeStream ||
		EffectiveSyncMode(storage.PeerLibraryPermission{CanSync: true}) != storage.SyncModeSync ||
		EffectiveSyncMode(storage.PeerLibraryPermission{SyncMode: storage.SyncModeSync}) != storage.SyncModeSync {
		t.Fatal("unexpected sync mode while rendering a paired or legacy permission")
	}
	guards := []storage.SyncLibraryGuard{{Paused: true, LibraryID: "library", Reason: storage.GuardReasonMassDeleteGuard}}
	states := []storage.SyncPeerLibraryState{
		{NodeID: "peer", LibraryID: "library", State: storage.SyncStatePausedWarning, PauseOriginNodeID: "local"},
		{NodeID: "peer", LibraryID: "other", State: storage.SyncStatePausedWarning, PauseOriginNodeID: "peer"},
	}
	warnings := SyncWarnings("local", guards, states, nil, nil, WarningText{
		Peer: "device", Library: "collection",
		Local:  func(reason, detail string, expected, missing int) string { return reason },
		Remote: func(peer, library string) string { return peer + " / " + library },
	})
	if len(warnings) != 2 || warnings[0].Kind != storage.GuardReasonMassDeleteGuard || warnings[1].Message != "device / collection" {
		t.Fatalf("duplicated warning or leaked internal identifiers: %+v", warnings)
	}
}
