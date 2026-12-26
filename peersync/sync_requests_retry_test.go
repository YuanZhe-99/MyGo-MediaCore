package peersync

import (
	"context"
	"net"
	"strings"
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

func closedLocalAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen temp port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func stopNodeServer(t *testing.T, tn *testNode) {
	t.Helper()
	if tn.srv != nil {
		_ = tn.srv.Stop(context.Background())
		tn.srv = nil
	}
}

func restartNodeServer(t *testing.T, tn *testNode) {
	t.Helper()
	stopNodeServer(t, tn)
	tn.srv = peer.NewServer(tn.id, tn.name, tn.store, nil)
	tn.eng.RegisterPeerRoutes(tn.srv)
	tn.srv.RegisterManageRoute(nil)
	if err := tn.srv.Start("127.0.0.1:0"); err != nil {
		t.Fatalf("restart srv(%s): %v", tn.name, err)
	}
	t.Cleanup(func() {
		if tn.srv != nil {
			_ = tn.srv.Stop(context.Background())
		}
	})
}

// TestSyncRequestAfterWithdrawal keeps one retryable request without resurrecting a withdrawn path.
func TestSyncRequestAfterWithdrawal(t *testing.T) {
	ctx := t.Context()
	clk := newTestClock()
	a := newTestNode(t, "Requester", clk, storage.DeviceKindDesktop, 1<<20, "linux")
	b := newTestNode(t, "Recipient", clk, storage.DeviceKindDesktop, 1<<20, "linux")
	pairNodes(t, a, b, storage.DeviceKindDesktop, storage.DeviceKindDesktop)
	lib := createLib(t, a, "Source")
	if rec, err := a.store.SetPeerAddresses(ctx, b.id.NodeID, nil); err != nil || len(rec.EffectiveAddresses()) != 0 {
		t.Fatal("unable to withdraw the last route", err)
	}
	failed, err := a.eng.RequestLibrarySync(ctx, lib.LibraryID, b.id.NodeID)
	if err == nil || failed.RequestID == "" || failed.LastError == "" || failed.Status != storage.SyncRequestStatusPending {
		t.Fatal("missing retryable request")
	}
	if again, err := a.eng.RequestLibrarySync(ctx, lib.LibraryID, b.id.NodeID); err == nil || again.RequestID != failed.RequestID {
		t.Fatal("repeated offline request lost its identity")
	}
	pending, err := a.store.ListSyncLibraryRequests(ctx, storage.SyncRequestStatusPending)
	if err != nil || len(pending) != 1 || pending[0].LastError == "" {
		t.Fatal("offline request was not persisted exactly once", err)
	}
	if _, err := a.store.SetPeerManualAddresses(ctx, b.id.NodeID, []string{b.srv.Addr()}); err != nil {
		t.Fatal(err)
	}
	if sent, err := a.eng.RetrySyncRequest(ctx, failed.RequestID); err != nil || sent.RequestID != failed.RequestID || sent.LastError != "" {
		t.Fatal("request not delivered after route recovery", err)
	}
	if _, err := a.eng.CancelSyncRequest(ctx, failed.RequestID); err != nil {
		t.Fatal(err)
	}
	if got, err := b.store.GetSyncLibraryRequest(ctx, failed.RequestID); err != nil || got.Status != storage.SyncRequestStatusCancelled {
		t.Fatal("recipient still has the pending request", err)
	}
}

func TestSyncRequestFailRetryCancelAndAutoRetry(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock()
	a := newTestNode(t, "Requester", clk, storage.DeviceKindDesktop, 1<<20, "linux")
	b := newTestNode(t, "Recipient", clk, storage.DeviceKindDesktop, 1<<20, "linux")
	pairNodes(t, a, b, storage.DeviceKindDesktop, storage.DeviceKindDesktop)

	srcA := createLib(t, a, "Movies A")
	dstB := createLib(t, b, "Movies B")

	// 1. Bring B offline -> first-attempt delivery fails -> durable pending + LastError.
	stopNodeServer(t, b)
	failedReq, err := a.eng.RequestLibrarySync(ctx, srcA.LibraryID, b.id.NodeID)
	if err == nil {
		t.Fatal("expected first-attempt RequestLibrarySync against offline peer to fail")
	}
	if failedReq.Status != storage.SyncRequestStatusPending || strings.TrimSpace(failedReq.LastError) == "" {
		t.Fatalf("expected pending request with recorded LastError, got %+v", failedReq)
	}

	// 2. Bring B back online on a new port, register its address, and manually retry -> clears LastError and delivers same RequestID.
	restartNodeServer(t, b)
	if err := a.store.UpsertPairedPeer(ctx, b.pairedRecord(storage.DeviceKindDesktop)); err != nil {
		t.Fatal(err)
	}
	retried, err := a.eng.RetrySyncRequest(ctx, failedReq.RequestID)
	if err != nil {
		t.Fatalf("RetrySyncRequest: %v", err)
	}
	if retried.RequestID != failedReq.RequestID || retried.Status != storage.SyncRequestStatusPending || retried.LastError != "" {
		t.Fatalf("unexpected retried request: %+v", retried)
	}
	pendingB, err := b.store.ListSyncLibraryRequests(ctx, storage.SyncRequestStatusPending)
	if err != nil || len(pendingB) != 1 || pendingB[0].RequestID != failedReq.RequestID {
		t.Fatalf("expected recipient to have delivered request %s, got %+v err=%v", failedReq.RequestID, pendingB, err)
	}

	// 3. Cancel outgoing request -> marks cancelled on both requester and recipient.
	cancelled, err := a.eng.CancelSyncRequest(ctx, failedReq.RequestID)
	if err != nil {
		t.Fatalf("CancelSyncRequest: %v", err)
	}
	if cancelled.Status != storage.SyncRequestStatusCancelled {
		t.Fatalf("expected cancelled on requester, got %+v", cancelled)
	}
	gotB, err := b.store.GetSyncLibraryRequest(ctx, failedReq.RequestID)
	if err != nil || gotB.Status != storage.SyncRequestStatusCancelled {
		t.Fatalf("expected cancelled on recipient, got %+v err=%v", gotB, err)
	}

	// 4. Bring B offline again -> new request fails initially -> restart B -> SyncCycle auto-retries and delivers it.
	stopNodeServer(t, b)
	failedReq2, err := a.eng.RequestLibrarySync(ctx, srcA.LibraryID, b.id.NodeID)
	if err == nil || strings.TrimSpace(failedReq2.LastError) == "" {
		t.Fatalf("expected second request to fail with LastError, got %+v err=%v", failedReq2, err)
	}
	restartNodeServer(t, b)
	if err := a.store.UpsertPairedPeer(ctx, b.pairedRecord(storage.DeviceKindDesktop)); err != nil {
		t.Fatal(err)
	}
	if err := a.eng.SyncCycle(ctx); err != nil {
		t.Fatalf("SyncCycle: %v", err)
	}
	gotA2, err := a.store.GetSyncLibraryRequest(ctx, failedReq2.RequestID)
	if err != nil || gotA2.Status != storage.SyncRequestStatusPending || gotA2.LastError != "" {
		t.Fatalf("expected SyncCycle auto-retry to clear LastError, got %+v err=%v", gotA2, err)
	}
	gotB2, err := b.store.GetSyncLibraryRequest(ctx, failedReq2.RequestID)
	if err != nil || gotB2.Status != storage.SyncRequestStatusPending {
		t.Fatalf("expected recipient to receive auto-retried request, got %+v err=%v", gotB2, err)
	}

	// 5. Bring A offline -> AcceptSyncRequest fails and persists LastError on B -> restart A -> AcceptSyncRequest succeeds.
	stopNodeServer(t, a)
	if failedAcc, err := b.eng.AcceptSyncRequest(ctx, failedReq2.RequestID, dstB.LibraryID); err == nil || strings.TrimSpace(failedAcc.LastError) == "" {
		t.Fatalf("expected AcceptSyncRequest failure with LastError, got %+v err=%v", failedAcc, err)
	}
	restartNodeServer(t, a)
	if err := b.store.UpsertPairedPeer(ctx, a.pairedRecord(storage.DeviceKindDesktop)); err != nil {
		t.Fatal(err)
	}
	accepted, err := b.eng.AcceptSyncRequest(ctx, failedReq2.RequestID, dstB.LibraryID)
	if err != nil {
		t.Fatalf("AcceptSyncRequest retry: %v", err)
	}
	if accepted.Status != storage.SyncRequestStatusAccepted || accepted.LastError != "" {
		t.Fatalf("expected clean accepted state after retry, got %+v", accepted)
	}
}

func TestSyncClientMultiAddressFailoverAndPromote(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock()
	a := newTestNode(t, "Requester", clk, storage.DeviceKindDesktop, 1<<20, "linux")
	b := newTestNode(t, "Recipient", clk, storage.DeviceKindDesktop, 1<<20, "linux")
	pairNodes(t, a, b, storage.DeviceKindDesktop, storage.DeviceKindDesktop)

	srcA := createLib(t, a, "Failover Lib")
	deadAddr := closedLocalAddr(t)
	liveAddr := b.srv.Addr()

	// Primary address is stale/unreachable, secondary address is B's live listener.
	multiB := b.pairedRecord(storage.DeviceKindDesktop)
	multiB.Address = deadAddr
	multiB.Addresses = []string{deadAddr, liveAddr}
	if err := a.store.UpsertPairedPeer(ctx, multiB); err != nil {
		t.Fatal(err)
	}

	req, err := a.eng.RequestLibrarySync(ctx, srcA.LibraryID, b.id.NodeID)
	if err != nil {
		t.Fatalf("RequestLibrarySync with multi-address failover failed: %v", err)
	}
	if req.Status != storage.SyncRequestStatusPending || req.LastError != "" {
		t.Fatalf("unexpected request after failover: %+v", req)
	}
	peerRec, err := a.store.GetPairedPeer(ctx, b.id.NodeID)
	if err != nil {
		t.Fatal(err)
	}
	if peerRec.Address != liveAddr {
		t.Fatalf("expected working fallback address %q promoted as primary, got %q", liveAddr, peerRec.Address)
	}
}
