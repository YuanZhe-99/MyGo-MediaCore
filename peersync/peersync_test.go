package peersync

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock() *testClock {
	return &testClock{now: time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)}
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type countingRoundTripper struct {
	base           http.RoundTripper
	mu             sync.Mutex
	downloadReqs   int
	downloadRanges []string
	afterChunkHook func(reqNum int)
}

func (rt *countingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	isDL := strings.HasPrefix(req.URL.Path, "/peer/v1/sync/files/") && strings.HasSuffix(req.URL.Path, "/download")
	resp, err := rt.base.RoundTrip(req)
	if isDL && err == nil {
		rt.mu.Lock()
		rt.downloadReqs++
		n := rt.downloadReqs
		rt.downloadRanges = append(rt.downloadRanges, req.Header.Get("Range"))
		hook := rt.afterChunkHook
		rt.mu.Unlock()
		if hook != nil {
			hook(n)
		}
	}
	return resp, err
}

func (rt *countingRoundTripper) reset() {
	rt.mu.Lock()
	rt.downloadReqs = 0
	rt.downloadRanges = nil
	rt.mu.Unlock()
}

type testNode struct {
	t        *testing.T
	name     string
	id       peer.Identity
	dataDir  string
	rootDir  string
	store    *storage.Store
	srv      *peer.Server
	eng      *Engine
	clock    *testClock
	cfgMu    sync.Mutex
	cfg      config.NodeConfig
	playing  atomic.Bool
	warnings []storage.SyncLibraryGuard
	warnMu   sync.Mutex
	notifies []SyncNotifyRequest
	rt       *countingRoundTripper
}

func newTestNode(t *testing.T, name string, clk *testClock, deviceKind string, chunkSize int64, targetOS string) *testNode {
	t.Helper()
	ctx := context.Background()
	dataDir := t.TempDir()
	rootDir := t.TempDir()
	nid := identity.NewNodeID()
	id, err := peer.LoadOrCreateIdentity(dataDir, nid)
	if err != nil {
		t.Fatalf("LoadOrCreateIdentity(%s): %v", name, err)
	}
	st, err := storage.Open(ctx, dataDir, nid, clk.Now)
	if err != nil {
		t.Fatalf("storage.Open(%s): %v", name, err)
	}
	t.Cleanup(func() { _ = st.Close() })

	days := 14
	pause := true
	tn := &testNode{
		t:       t,
		name:    name,
		id:      id,
		dataDir: dataDir,
		rootDir: rootDir,
		store:   st,
		clock:   clk,
		cfg: config.NodeConfig{
			NodeID:                 nid,
			DisplayName:            name,
			SyncDeleteRecoveryDays: &days,
			SyncPauseWhilePlaying:  &pause,
		},
	}
	tn.eng = NewEngine(Options{
		Store:            st,
		LocalID:          id,
		Config:           tn.getCfg,
		Clock:            clk.Now,
		IsPlaybackActive: tn.playing.Load,
		ChunkSize:        chunkSize,
		TargetOS:         targetOS,
		OnWarning: func(g storage.SyncLibraryGuard) {
			tn.warnMu.Lock()
			tn.warnings = append(tn.warnings, g)
			tn.warnMu.Unlock()
		},
		OnNotify: func(libID identity.LibraryID, kind string) {
			tn.warnMu.Lock()
			tn.notifies = append(tn.notifies, SyncNotifyRequest{LibraryID: libID, Kind: kind})
			tn.warnMu.Unlock()
		},
	})
	tn.srv = peer.NewServer(id, name, st, nil)
	if deviceKind != "" {
		tn.srv.SetDeviceKind(deviceKind)
	}
	tn.eng.RegisterPeerRoutes(tn.srv)
	tn.srv.RegisterManageRoute(nil)
	if err := tn.srv.Start("127.0.0.1:0"); err != nil {
		t.Fatalf("srv.Start(%s): %v", name, err)
	}
	t.Cleanup(func() { _ = tn.srv.Stop(context.Background()) })
	return tn
}

func mustMediaID(t *testing.T, ns, code string) identity.MediaID {
	t.Helper()
	mid, err := identity.MediaIDForCode(ns, code)
	if err != nil {
		t.Fatalf("MediaIDForCode(%s, %s): %v", ns, code, err)
	}
	return mid
}

func (tn *testNode) attachCounter() *countingRoundTripper {
	rt := &countingRoundTripper{}
	tn.rt = rt
	tn.eng.opts.ClientFactory = func(localID peer.Identity, remote storage.PairedPeer) *peer.SyncClient {
		base := peer.NewPinnedStreamingHTTPClient(localID, remote.CertSHA256, 30*time.Second)
		base.Transport = &forwardRT{inner: base.Transport, agg: rt}
		return peer.NewSyncClientWithHTTP("https://"+remote.Address, base)
	}
	return rt
}

type forwardRT struct {
	inner http.RoundTripper
	agg   *countingRoundTripper
}

func (f *forwardRT) RoundTrip(req *http.Request) (*http.Response, error) {
	isDL := strings.HasPrefix(req.URL.Path, "/peer/v1/sync/files/") && strings.HasSuffix(req.URL.Path, "/download")
	resp, err := f.inner.RoundTrip(req)
	if isDL && err == nil {
		f.agg.mu.Lock()
		f.agg.downloadReqs++
		n := f.agg.downloadReqs
		f.agg.downloadRanges = append(f.agg.downloadRanges, req.Header.Get("Range"))
		hook := f.agg.afterChunkHook
		f.agg.mu.Unlock()
		if hook != nil {
			hook(n)
		}
	}
	return resp, err
}

func (tn *testNode) getCfg() config.NodeConfig {
	tn.cfgMu.Lock()
	defer tn.cfgMu.Unlock()
	return tn.cfg
}

func (tn *testNode) setRecoveryDays(days int) {
	tn.cfgMu.Lock()
	d := days
	tn.cfg.SyncDeleteRecoveryDays = &d
	tn.cfgMu.Unlock()
}

func (tn *testNode) pairedRecord(kind string) storage.PairedPeer {
	if kind == "" {
		kind = storage.DeviceKindDesktop
	}
	return storage.PairedPeer{
		NodeID:      tn.id.NodeID,
		DisplayName: tn.name,
		Address:     tn.srv.Addr(),
		CertSHA256:  tn.id.CertSHA256,
		Platform:    "linux/amd64",
		DeviceKind:  kind,
		Online:      true,
	}
}

func pairNodes(t *testing.T, a, b *testNode, kindA, kindB string) {
	t.Helper()
	ctx := context.Background()
	if err := a.store.UpsertPairedPeer(ctx, b.pairedRecord(kindB)); err != nil {
		t.Fatal(err)
	}
	if err := b.store.UpsertPairedPeer(ctx, a.pairedRecord(kindA)); err != nil {
		t.Fatal(err)
	}
}

func TestSyncRequestRecipientChoosesLibraryBeforePermissions(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock()
	a := newTestNode(t, "Requester", clk, storage.DeviceKindDesktop, 1<<20, "linux")
	b := newTestNode(t, "Recipient", clk, storage.DeviceKindDesktop, 1<<20, "linux")
	pairNodes(t, a, b, storage.DeviceKindDesktop, storage.DeviceKindDesktop)

	source := createLib(t, a, "Source Movies")
	first := createLib(t, b, "Unrelated")
	target := createLib(t, b, "Source Movies")

	req, err := a.eng.RequestLibrarySync(ctx, source.LibraryID, b.id.NodeID)
	if err != nil {
		t.Fatalf("RequestLibrarySync: %v", err)
	}
	if req.Status != storage.SyncRequestStatusPending || req.Direction != storage.SyncRequestDirectionOutgoing {
		t.Fatalf("outgoing request = %+v", req)
	}
	pending, err := b.store.ListSyncLibraryRequests(ctx, storage.SyncRequestStatusPending)
	if err != nil || len(pending) != 1 {
		t.Fatalf("recipient pending requests = %+v, err=%v", pending, err)
	}
	if pending[0].SourceLibraryName != "Source Movies" || pending[0].LocalLibraryID != "" {
		t.Fatalf("recipient request did not wait for a local choice: %+v", pending[0])
	}

	accepted, err := b.eng.AcceptSyncRequest(ctx, req.RequestID, target.LibraryID)
	if err != nil {
		t.Fatalf("AcceptSyncRequest: %v", err)
	}
	if accepted.Status != storage.SyncRequestStatusAccepted || accepted.LocalLibraryID != target.LibraryID {
		t.Fatalf("accepted request = %+v", accepted)
	}

	aPerm, err := a.store.GetPeerLibraryPermission(ctx, b.id.NodeID, source.LibraryID)
	if err != nil || aPerm.SyncMode != storage.SyncModeSync || aPerm.RemoteLibraryID != target.LibraryID {
		t.Fatalf("requester permission = %+v, err=%v", aPerm, err)
	}
	bPerm, err := b.store.GetPeerLibraryPermission(ctx, a.id.NodeID, target.LibraryID)
	if err != nil || bPerm.SyncMode != storage.SyncModeSync || bPerm.RemoteLibraryID != source.LibraryID {
		t.Fatalf("recipient permission = %+v, err=%v", bPerm, err)
	}
	firstPerm, err := b.store.GetPeerLibraryPermission(ctx, a.id.NodeID, first.LibraryID)
	if err != nil || firstPerm.SyncMode != storage.SyncModeStream || firstPerm.CanSync {
		t.Fatalf("unselected recipient library unexpectedly received sync permission: %+v, err=%v", firstPerm, err)
	}
}

func createLib(t *testing.T, tn *testNode, name string) storage.Library {
	t.Helper()
	ctx := context.Background()
	lib, err := tn.store.CreateLibrary(ctx, storage.Library{Name: name, Roots: []string{tn.rootDir}})
	if err != nil {
		t.Fatal(err)
	}
	tok, present, err := safefs.EnsureRootMarker(tn.rootDir)
	if err != nil {
		t.Fatal(err)
	}
	if err := tn.store.UpdateLibraryRootMarker(ctx, lib.LibraryID, tn.rootDir, tok, present, tn.clock.Now()); err != nil {
		t.Fatal(err)
	}
	return lib
}

type seedFileOpts struct {
	Namespace             string
	Code                  string
	MediaID               identity.MediaID
	EditionID             identity.EditionID
	SyncFileID            string
	RelPath               string
	Content               []byte
	DurationMs            int64
	VideoCodec            string
	CutKind               string
	PathRev               int64
	ContentRev            int64
	OmitSHA               bool
	FileRole              string
	DerivedFromSHA256     string
	DerivedFromSyncFileID string
}

func seedFile(t *testing.T, tn *testNode, libID identity.LibraryID, opts seedFileOpts) storage.SyncMediaFile {
	t.Helper()
	ctx := context.Background()
	abs := filepath.Join(tn.rootDir, filepath.FromSlash(opts.RelPath))
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(abs, opts.Content, 0o600); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(opts.Content)
	shaHex := hex.EncodeToString(sum[:])
	fh, sz, err := probe.FastHash(ctx, abs)
	if err != nil {
		t.Fatal(err)
	}
	ns := opts.Namespace
	if ns == "" {
		ns = identity.NamespaceStandard
	}
	mid := opts.MediaID
	if mid == "" {
		if ns != identity.NamespaceLocal && opts.Code != "" {
			mid = mustMediaID(t, ns, opts.Code)
		} else {
			mid = identity.NewLocalMediaID()
		}
	}
	if _, err := tn.store.UpsertWork(ctx, storage.WorkMetadataUpdate{
		MediaID:   mid,
		Namespace: ns,
		Code:      opts.Code,
		Title:     "Synthetic " + opts.Code,
		Source:    storage.SourceUser,
	}); err != nil {
		t.Fatal(err)
	}
	edID := opts.EditionID
	if edID == "" {
		edID = identity.NewEditionID()
	}
	cut := opts.CutKind
	if cut == "" {
		cut = identity.CutStandard
	}
	dur := opts.DurationMs
	if dur == 0 {
		dur = 7200_000
	}
	if _, err := tn.store.AddEdition(ctx, identity.Edition{
		EditionID:  edID,
		MediaID:    mid,
		Label:      "Standard",
		CutKind:    cut,
		DurationMs: dur,
		PartCount:  1,
	}); err != nil {
		t.Fatal(err)
	}
	storedSHA := shaHex
	if opts.OmitSHA {
		storedSHA = ""
	}
	role := opts.FileRole
	if role == "" {
		role = identity.FileRoleOriginal
	}
	codec := opts.VideoCodec
	if codec == "" {
		codec = "h264"
	}
	saved, err := tn.store.AddMediaFile(ctx, identity.MediaFile{
		MediaID:     mid,
		EditionID:   edID,
		LibraryID:   libID,
		RootPath:    tn.rootDir,
		RelPath:     opts.RelPath,
		ContentHash: storedSHA,
		SizeBytes:   sz,
		DurationMs:  dur,
		VideoCodec:  codec,
		Container:   "mkv",
		FileRole:    role,
		Available:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	sfID := opts.SyncFileID
	if sfID == "" {
		sfID = string(saved.FileID)
	}
	cRev := opts.ContentRev
	if cRev == 0 {
		cRev = 1
	}
	pNode := identity.NodeID("")
	if opts.PathRev > 0 {
		pNode = tn.id.NodeID
	}
	if _, err := tn.store.UpdateMediaFileSyncMeta(ctx, saved.FileID, sfID, fh, opts.PathRev, pNode, cRev, tn.id.NodeID, true); err != nil {
		t.Fatal(err)
	}
	if opts.DerivedFromSHA256 != "" || opts.DerivedFromSyncFileID != "" {
		if err := tn.store.SetMediaFileDerivedLineage(ctx, saved.FileID, opts.DerivedFromSHA256, opts.DerivedFromSyncFileID); err != nil {
			t.Fatal(err)
		}
	}
	smf, err := tn.store.GetSyncMediaFile(ctx, saved.FileID)
	if err != nil {
		t.Fatal(err)
	}
	return smf
}

func makePayload(size int, tag byte) []byte {
	b := bytes.Repeat([]byte{tag, tag ^ 0x5a, tag ^ 0xa5, 0x33}, size/4+1)[:size]
	return b
}

func TestMutualConsentMobileRejectionAndNoRootPathLeak(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock()
	a := newTestNode(t, "PC-A", clk, storage.DeviceKindDesktop, 0, "")
	b := newTestNode(t, "PC-B", clk, storage.DeviceKindDesktop, 0, "")
	m := newTestNode(t, "Phone-M", clk, storage.DeviceKindMobile, 0, "")

	pairNodes(t, a, b, storage.DeviceKindDesktop, storage.DeviceKindDesktop)
	pairNodes(t, a, m, storage.DeviceKindDesktop, storage.DeviceKindMobile)

	libA := createLib(t, a, "Alpha")
	libB := createLib(t, b, "Alpha")
	fA := seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "SYN-001", RelPath: "SYN-001.mkv", Content: makePayload(1024, 1)})

	// Mobile rejects sync (ErrMobileSyncUnsupported) and maps "on" -> "stream".
	if _, err := a.eng.SetPeerLibraryMode(ctx, libA.LibraryID, m.id.NodeID, storage.SyncModeSync, "", false); !errors.Is(err, ErrMobileSyncUnsupported) {
		t.Fatalf("expected ErrMobileSyncUnsupported, got %v", err)
	}
	mPerm, err := a.eng.SetPeerLibraryMode(ctx, libA.LibraryID, m.id.NodeID, "on", "", false)
	if err != nil || mPerm.SyncMode != storage.SyncModeStream {
		t.Fatalf("expected mobile 'on' -> 'stream', got perm=%+v err=%v", mPerm, err)
	}

	// A=Sync, B=Off -> awaiting_peer on A, 403 on B's /sync/* endpoints.
	if _, err := a.eng.SetPeerLibraryMode(ctx, libA.LibraryID, b.id.NodeID, storage.SyncModeSync, libB.LibraryID, false); err != nil {
		t.Fatal(err)
	}
	if err := a.eng.SyncPeerLibrary(ctx, libA.LibraryID, b.id.NodeID); err != nil {
		t.Fatalf("SyncPeerLibrary awaiting_peer: %v", err)
	}
	stA, _, _ := a.store.GetSyncPeerLibraryState(ctx, b.id.NodeID, libA.LibraryID)
	if stA.State != storage.SyncStateAwaitingPeer {
		t.Fatalf("expected awaiting_peer, got %q", stA.State)
	}

	cliAtoB := peer.NewSyncClient(a.id, b.pairedRecord(storage.DeviceKindDesktop))
	defer cliAtoB.CloseIdleConnections()
	var dummy json.RawMessage
	if err := cliAtoB.GetSyncPolicy(ctx, libB.LibraryID, &dummy); err == nil {
		t.Fatal("expected 403 on B's policy while B=Off")
	} else {
		var he *peer.HTTPError
		if !errors.As(err, &he) || he.StatusCode != http.StatusForbidden {
			t.Fatalf("expected 403 HTTPError, got %v", err)
		}
	}

	// Enable B=Sync and inspect every wire endpoint to ensure zero root_path leak.
	if _, err := b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, a.id.NodeID, storage.SyncModeSync, libA.LibraryID, false); err != nil {
		t.Fatal(err)
	}
	cliBtoA := peer.NewSyncClient(b.id, a.pairedRecord(storage.DeviceKindDesktop))
	defer cliBtoA.CloseIdleConnections()

	checkNoRoot := func(label string, fn func() (json.RawMessage, error)) {
		raw, err := fn()
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		if strings.Contains(string(raw), a.rootDir) || strings.Contains(string(raw), filepath.ToSlash(a.rootDir)) {
			t.Fatalf("%s leaked root_path %q in %s", label, a.rootDir, string(raw))
		}
	}
	checkNoRoot("libraries", func() (json.RawMessage, error) {
		var r json.RawMessage
		return r, cliBtoA.GetSyncLibraries(ctx, &r)
	})
	checkNoRoot("policy", func() (json.RawMessage, error) {
		var r json.RawMessage
		return r, cliBtoA.GetSyncPolicy(ctx, libA.LibraryID, &r)
	})
	checkNoRoot("fingerprint-index", func() (json.RawMessage, error) {
		var r json.RawMessage
		return r, cliBtoA.FetchSyncFingerprintIndex(ctx, libA.LibraryID, FingerprintIndexRequest{}, &r)
	})
	checkNoRoot("files/changes", func() (json.RawMessage, error) {
		var r json.RawMessage
		return r, cliBtoA.GetSyncFileChanges(ctx, libA.LibraryID, 0, 50, &r)
	})
	checkNoRoot("metadata/changes", func() (json.RawMessage, error) {
		var r json.RawMessage
		return r, cliBtoA.GetSyncMetadataChanges(ctx, libA.LibraryID, 0, 50, &r)
	})

	// Empty side (B) auto-starts merge and pulls fA with FileRoleOriginal.
	if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
		t.Fatalf("B auto-start sync: %v", err)
	}
	gotB, found, err := b.store.GetSyncMediaFileBySyncID(ctx, libB.LibraryID, fA.SyncFileID)
	if err != nil || !found {
		t.Fatalf("expected fA synced to B: found=%v err=%v", found, err)
	}
	if gotB.FileRole != identity.FileRoleOriginal {
		t.Fatalf("expected FileRoleOriginal, got %q", gotB.FileRole)
	}

	// Downgrading B -> Stream must preserve already-synced video on disk; Off is rejected.
	if _, err := b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, a.id.NodeID, storage.SyncModeOff, "", false); !errors.Is(err, ErrInvalidMode) {
		t.Fatalf("expected ErrInvalidMode for SyncModeOff, got %v", err)
	}
	if _, err := b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, a.id.NodeID, storage.SyncModeStream, "", true); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(b.rootDir, "SYN-001.mkv")); err != nil {
		t.Fatalf("downgrade to stream must keep local video: %v", err)
	}
}

func TestDedupFourTierMatcherAndFastHashCollisionRejection(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()

	// Build two 256 KiB files sharing identical 64 KiB head and 64 KiB tail but different middle.
	headTail := makePayload(256<<10, 0x11)
	diffMid := append([]byte(nil), headTail...)
	diffMid[128<<10] ^= 0xff
	p1, p2 := filepath.Join(tmp, "a.bin"), filepath.Join(tmp, "b.bin")
	_ = os.WriteFile(p1, headTail, 0o600)
	_ = os.WriteFile(p2, diffMid, 0o600)
	fh1, sz1, _ := probe.FastHash(ctx, p1)
	fh2, sz2, _ := probe.FastHash(ctx, p2)
	if fh1 != fh2 || sz1 != sz2 {
		t.Fatalf("fixture sanity failed: expected identical fast_hash")
	}
	sha1, _ := safefs.HashFile(ctx, p1)
	sha2, _ := safefs.HashFile(ctx, p2)

	sharedMid := mustMediaID(t, identity.NamespaceStandard, "DED-100")
	altMid := mustMediaID(t, identity.NamespaceStandard, "DED-200")
	locMidA := identity.MediaID("0000000000000000000000000000000a")
	locMidB := identity.MediaID("0000000000000000000000000000000b")

	local := []ManifestItem{
		// Tier 1: identical pair + intentional duplicate (2 on A, 1 on B).
		{SyncFileID: "s_dup_1", MediaID: sharedMid, EditionID: "e_2", Namespace: identity.NamespaceStandard, Code: "DED-100", SizeBytes: sz1, FastHash: fh1, RelPath: "DED-100.mkv"},
		{SyncFileID: "s_dup_2", MediaID: sharedMid, EditionID: "e_2", Namespace: identity.NamespaceStandard, Code: "DED-100", SizeBytes: sz1, FastHash: fh1, RelPath: "copy/DED-100.mkv"},
		// Tier 1 NamespaceLocal min() lattice.
		{SyncFileID: "s_loc_z", MediaID: locMidB, EditionID: "e_loc_b", Namespace: identity.NamespaceLocal, SizeBytes: 500, FastHash: "fh_loc", ContentHash: strings.Repeat("c", 64), RelPath: "clip.mkv"},
		// Tier 1 trap: same size & fast_hash, different middle -> must NOT match!
		{SyncFileID: "s_trap_a", MediaID: identity.NewLocalMediaID(), EditionID: "e_t1", Namespace: identity.NamespaceLocal, SizeBytes: sz1, FastHash: fh1, RelPath: "trap-a.mkv"},
		// Tier 2 replace lineage: derived from orig_sha (orig NOT live on local).
		{SyncFileID: "s_av1_rep", MediaID: altMid, EditionID: "e_av1", Namespace: identity.NamespaceStandard, Code: "DED-200", SizeBytes: 300, FastHash: "fh_av1", ContentHash: strings.Repeat("d", 64), DerivedFromSHA256: strings.Repeat("e", 64), RelPath: "DED-200-av1.mkv", DurationMs: 7200_000, VideoCodec: "av1"},
		// Tier 2 keep_both: derived from kb_sha, AND kb_sha IS still live on local -> must NOT supersede!
		{SyncFileID: "s_kb_av1", MediaID: mustMediaID(t, "std", "DED-201"), EditionID: "e_kb1", Namespace: "std", Code: "DED-201", SizeBytes: 310, FastHash: "fh_kb1", ContentHash: strings.Repeat("1", 64), DerivedFromSHA256: strings.Repeat("2", 64), RelPath: "DED-201-av1.mkv", DurationMs: 7200_000, VideoCodec: "av1"},
		{SyncFileID: "s_kb_orig_local", MediaID: mustMediaID(t, "std", "DED-201"), EditionID: "e_kb1", Namespace: "std", Code: "DED-201", SizeBytes: 900, FastHash: "fh_kb_o_l", ContentHash: strings.Repeat("2", 64), RelPath: "DED-201-orig.mkv", DurationMs: 7200_000, VideoCodec: "h264"},
		// Tier 3 independent alternate encodes with 7200s vs 7208s duration jitter.
		{SyncFileID: "s_t3_a", MediaID: mustMediaID(t, "std", "DED-300"), EditionID: "e_t3a", Namespace: "std", Code: "DED-300", SizeBytes: 1000, FastHash: "fh_t3a", RelPath: "DED-300.mkv", DurationMs: 7200_000, VideoCodec: "h264"},
		// A different cut remains independent even with an identical duration.
		{SyncFileID: "s_t3_alt", MediaID: mustMediaID(t, "std", "DED-301"), EditionID: "e_t3alt", Namespace: "std", Code: "DED-301", SizeBytes: 1000, FastHash: "fh_alt", RelPath: "DED-301-alt.mkv", CutKind: identity.CutDirectorsCut, DurationMs: 7200_000, VideoCodec: "h264"},
	}
	remote := []ManifestItem{
		{SyncFileID: "s_dup_0", MediaID: sharedMid, EditionID: "e_1", Namespace: identity.NamespaceStandard, Code: "DED-100", SizeBytes: sz1, FastHash: fh1, RelPath: "DED-100.mkv"},
		{SyncFileID: "s_loc_a", MediaID: locMidA, EditionID: "e_loc_a", Namespace: identity.NamespaceLocal, SizeBytes: 500, FastHash: "fh_loc", ContentHash: strings.Repeat("c", 64), RelPath: "clip.mkv"},
		{SyncFileID: "s_trap_b", MediaID: identity.NewLocalMediaID(), EditionID: "e_t2", Namespace: identity.NamespaceLocal, SizeBytes: sz2, FastHash: fh2, RelPath: "trap-b.mkv"},
		{SyncFileID: "s_orig_rep", MediaID: altMid, EditionID: "e_orig", Namespace: identity.NamespaceStandard, Code: "DED-200", SizeBytes: 900, FastHash: "fh_orig", ContentHash: strings.Repeat("e", 64), RelPath: "DED-200.mkv", DurationMs: 7200_000, VideoCodec: "h264"},
		{SyncFileID: "s_kb_orig_remote", MediaID: mustMediaID(t, "std", "DED-201"), EditionID: "e_kb2", Namespace: "std", Code: "DED-201", SizeBytes: 900, FastHash: "fh_kb_o_r", ContentHash: strings.Repeat("2", 64), RelPath: "DED-201.mkv", DurationMs: 7200_000, VideoCodec: "h264"},
		{SyncFileID: "s_t3_b", MediaID: mustMediaID(t, "std", "DED-300"), EditionID: "e_t3b", Namespace: "std", Code: "DED-300", SizeBytes: 600, FastHash: "fh_t3b", RelPath: "DED-300-sub.mp4", DurationMs: 7208_000, VideoCodec: "av1"},
		{SyncFileID: "s_t3_plain", MediaID: mustMediaID(t, "std", "DED-301"), EditionID: "e_t3pl", Namespace: "std", Code: "DED-301", SizeBytes: 1000, FastHash: "fh_pl", RelPath: "DED-301.mkv", CutKind: identity.CutStandard, DurationMs: 7200_000, VideoCodec: "av1"},
	}

	localHashMap := map[string]string{"s_dup_1": sha1, "s_dup_2": sha1, "s_trap_a": sha1}
	remoteHashMap := map[string]string{"s_dup_0": sha1, "s_trap_b": sha2}
	var resolvedLocal []string
	res, err := MatchManifests(ctx, local, remote,
		func(_ context.Context, ids []string) (map[string]string, error) {
			resolvedLocal = append(resolvedLocal, ids...)
			out := map[string]string{}
			for _, id := range ids {
				out[id] = localHashMap[id]
			}
			return out, nil
		},
		func(_ context.Context, ids []string) (map[string]string, error) {
			out := map[string]string{}
			for _, id := range ids {
				out[id] = remoteHashMap[id]
			}
			return out, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	// s_t3_a has a unique fast_hash so it must NOT have been hashed lazily.
	for _, id := range resolvedLocal {
		if id == "s_t3_a" {
			t.Fatalf("unexpected lazy hash for non-matching fast_hash %s", id)
		}
	}
	// Expect Tier 1: s_dup_1<->s_dup_0, s_loc_z<->s_loc_a, s_kb_orig_local<->s_kb_orig_remote (3 matches).
	if len(res.Tier1) != 3 {
		t.Fatalf("expected 3 Tier1 matches, got %d: %+v", len(res.Tier1), res.Tier1)
	}
	for _, m := range res.Tier1 {
		if m.Local.SyncFileID == "s_dup_1" && (m.TargetSyncFileID != "s_dup_0" || m.TargetEditionID != "e_1") {
			t.Fatalf("unexpected Tier1 min lattice for dup: %+v", m)
		}
		if m.Local.SyncFileID == "s_loc_z" && (m.TargetMediaID != locMidA || m.TargetEditionID != "e_loc_a" || m.TargetSyncFileID != "s_loc_a") {
			t.Fatalf("unexpected Tier1 NamespaceLocal lattice: %+v", m)
		}
		if m.Local.SyncFileID == "s_trap_a" || m.Remote.SyncFileID == "s_trap_b" {
			t.Fatalf("same-head-tail-different-middle falsely matched in Tier1!")
		}
	}
	// Tier 2: only s_av1_rep superseding s_orig_rep (NOT s_kb_av1!).
	if len(res.Tier2) != 1 || res.Tier2[0].Winner.SyncFileID != "s_av1_rep" || res.Tier2[0].Loser.SyncFileID != "s_orig_rep" {
		t.Fatalf("unexpected Tier2: %+v", res.Tier2)
	}
	// Tier 3 matches the alternate encode, keeping the two different cuts separate.
	if len(res.Tier3) != 1 || res.Tier3[0].Local.SyncFileID != "s_t3_a" || res.Tier3[0].Remote.SyncFileID != "s_t3_b" {
		t.Fatalf("unexpected Tier3: %+v", res.Tier3)
	}
	// Tier 4: local has s_dup_2 (intentional duplicate), s_trap_a, s_kb_av1, s_t3_alt.
	if len(res.LocalOnly) != 4 {
		t.Fatalf("expected 4 LocalOnly, got %d: %+v", len(res.LocalOnly), res.LocalOnly)
	}
	// Tier 4: remote has s_trap_b, s_t3_plain.
	if len(res.RemoteOnly) != 2 {
		t.Fatalf("expected 2 RemoteOnly, got %d: %+v", len(res.RemoteOnly), res.RemoteOnly)
	}
}

func TestZeroByteOrganizeSwapCaseIllegalPathCollisionAndJournalRecovery(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock()
	a := newTestNode(t, "PC-A", clk, "", 0, "linux")
	b := newTestNode(t, "PC-B", clk, "", 0, "windows")
	pairNodes(t, a, b, "", "")
	ctrB := b.attachCounter()

	libA := createLib(t, a, "Main")
	libB := createLib(t, b, "Main")
	_, _ = a.eng.SetPeerLibraryMode(ctx, libA.LibraryID, b.id.NodeID, storage.SyncModeSync, libB.LibraryID, false)
	_, _ = b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, a.id.NodeID, storage.SyncModeSync, libA.LibraryID, false)

	f1 := seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "ORG-001", RelPath: "flat/a.mkv", Content: []byte("content-alpha")})
	f2 := seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "ORG-002", RelPath: "flat/b.mkv", Content: []byte("content-beta")})
	f3 := seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "ORG-003", RelPath: "media-104.mkv", Content: []byte("content-gamma")})
	f4 := seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "ORG-004", RelPath: "ok.mkv", Content: []byte("content-delta")})
	f5 := seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "ORG-005", RelPath: "src-coll.mkv", Content: []byte("content-eps")})

	if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
		t.Fatalf("initial pull: %v", err)
	}
	ctrB.reset()

	// Pre-place an unrelated local file on B at "taken.mkv" to trigger same-path collision.
	if err := os.WriteFile(filepath.Join(b.rootDir, "taken.mkv"), []byte("keep-me-safe"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Simulate organize on A: swap f1<->f2, case-only rename f3, illegal Windows path on f4, colliding path on f5.
	if _, err := a.store.ApplySyncFileMove(ctx, f1.FileID, a.rootDir, "flat/tmp-a", 1, a.id.NodeID, false); err != nil {
		t.Fatal(err)
	}
	if _, err := a.store.ApplySyncFileMove(ctx, f2.FileID, a.rootDir, "flat/a.mkv", 2, a.id.NodeID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := a.store.ApplySyncFileMove(ctx, f1.FileID, a.rootDir, "flat/b.mkv", 2, a.id.NodeID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := a.store.ApplySyncFileMove(ctx, f3.FileID, a.rootDir, "MEDIA-104.mkv", 2, a.id.NodeID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := a.store.ApplySyncFileMove(ctx, f4.FileID, a.rootDir, "MEDIA:104?.mkv", 2, a.id.NodeID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := a.store.ApplySyncFileMove(ctx, f5.FileID, a.rootDir, "taken.mkv", 2, a.id.NodeID, true); err != nil {
		t.Fatal(err)
	}

	if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
		t.Fatalf("organize sync: %v", err)
	}
	if ctrB.downloadReqs != 0 {
		t.Fatalf("expected 0 download requests for organize moves, got %d", ctrB.downloadReqs)
	}
	// Verify swap cycle contents on B.
	gotA, _ := os.ReadFile(filepath.Join(b.rootDir, "flat", "a.mkv"))
	gotB, _ := os.ReadFile(filepath.Join(b.rootDir, "flat", "b.mkv"))
	if string(gotA) != "content-beta" || string(gotB) != "content-alpha" {
		t.Fatalf("swap cycle failed: a=%q b=%q", gotA, gotB)
	}
	// Verify case-only rename on B's actual directory entry.
	entries, _ := os.ReadDir(b.rootDir)
	foundUpper := false
	for _, ent := range entries {
		if ent.Name() == "MEDIA-104.mkv" {
			foundUpper = true
		}
	}
	if !foundUpper {
		t.Fatalf("expected MEDIA-104.mkv directory entry after case-only rename")
	}
	// Verify taken.mkv was NOT overwritten.
	taken, _ := os.ReadFile(filepath.Join(b.rootDir, "taken.mkv"))
	if string(taken) != "keep-me-safe" {
		t.Fatalf("collision overwrote existing file: %q", taken)
	}
	// Verify illegal path and collision produced 2 review_items and did not block f1/f2/f3.
	reviews, _ := b.store.ListReviewItemsByLibrary(ctx, libB.LibraryID, "pending", 50)
	if len(reviews) != 2 {
		t.Fatalf("expected 2 sync_path_conflict review items, got %d", len(reviews))
	}
	// Recording the exact same conflict again must not duplicate review_items.
	_ = b.eng.recordPathConflictOnce(ctx, libB.LibraryID, f4.MediaID, a.id.NodeID, f4.SyncFileID, "move", DeferredReasonInvalidPlatformPath, "MEDIA:104?.mkv", 2, f4.ContentHash)
	reviews2, _ := b.store.ListReviewItemsByLibrary(ctx, libB.LibraryID, "pending", 50)
	if len(reviews2) != 2 {
		t.Fatalf("duplicate conflict review item created: got %d", len(reviews2))
	}

	// Verify Startup recovers pending sync_move_journal entries (to_dst finishes, to_tmp rolls back).
	tmpDst := filepath.Join(b.rootDir, ".media-move-finish")
	_ = os.WriteFile(tmpDst, []byte("finish-me"), 0o600)
	_, _ = b.store.UpsertSyncMoveJournal(ctx, storage.SyncMoveJournalEntry{
		OpID: "op-finish", LibraryID: libB.LibraryID, RootPath: b.rootDir,
		SrcRel: "s1.mkv", TmpRel: ".media-move-finish", DstRel: "d1.mkv", Stage: "to_dst",
	})
	tmpRB := filepath.Join(b.rootDir, ".media-move-rb")
	_ = os.WriteFile(tmpRB, []byte("rollback-me"), 0o600)
	_, _ = b.store.UpsertSyncMoveJournal(ctx, storage.SyncMoveJournalEntry{
		OpID: "op-rb", LibraryID: libB.LibraryID, RootPath: b.rootDir,
		SrcRel: "s2.mkv", TmpRel: ".media-move-rb", DstRel: "d2.mkv", Stage: "to_tmp",
	})
	if err := b.eng.Startup(ctx); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(b.rootDir, "d1.mkv")); err != nil || string(data) != "finish-me" {
		t.Fatalf("to_dst recovery failed: %q err=%v", data, err)
	}
	if data, err := os.ReadFile(filepath.Join(b.rootDir, "s2.mkv")); err != nil || string(data) != "rollback-me" {
		t.Fatalf("to_tmp rollback failed: %q err=%v", data, err)
	}
	pending, _ := b.store.ListPendingSyncMoveJournal(ctx, "")
	if len(pending) != 0 {
		t.Fatalf("expected 0 pending journal entries, got %d", len(pending))
	}
}

func TestGuardLockedNoAutoResumeDeleteUnlinkRebindAndBCIsolation(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock()
	a := newTestNode(t, "PC-A", clk, "", 0, "")
	b := newTestNode(t, "PC-B", clk, "", 0, "")
	c := newTestNode(t, "PC-C", clk, "", 0, "")
	stranger := newTestNode(t, "PC-D", clk, "", 0, "")

	pairNodes(t, a, b, "", "")
	pairNodes(t, a, c, "", "")
	pairNodes(t, b, c, "", "")
	pairNodes(t, a, stranger, "", "")

	libA := createLib(t, a, "Vault")
	libB := createLib(t, b, "Vault")
	libC := createLib(t, c, "Vault")

	_, _ = a.eng.SetPeerLibraryMode(ctx, libA.LibraryID, b.id.NodeID, storage.SyncModeSync, libB.LibraryID, false)
	_, _ = b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, a.id.NodeID, storage.SyncModeSync, libA.LibraryID, false)
	_, _ = a.eng.SetPeerLibraryMode(ctx, libA.LibraryID, c.id.NodeID, storage.SyncModeSync, libC.LibraryID, false)
	_, _ = c.eng.SetPeerLibraryMode(ctx, libC.LibraryID, a.id.NodeID, storage.SyncModeSync, libA.LibraryID, false)
	_, _ = b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, c.id.NodeID, storage.SyncModeSync, libC.LibraryID, false)
	_, _ = c.eng.SetPeerLibraryMode(ctx, libC.LibraryID, b.id.NodeID, storage.SyncModeSync, libB.LibraryID, false)

	fA := seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "GRD-001", RelPath: "GRD-001.mkv", Content: []byte("guard-data")})
	if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
		t.Fatal(err)
	}
	if err := c.eng.SyncPeerLibrary(ctx, libC.LibraryID, b.id.NodeID); err != nil {
		t.Fatal(err)
	}

	// Simulate missing root on A and trip guard.
	badRoot := filepath.Join(a.rootDir, "missing-sub")
	_, _ = a.store.AddLibraryRoot(ctx, libA.LibraryID, badRoot)
	if _, err := a.eng.TripLibraryGuard(ctx, libA.LibraryID, safefs.ReasonRootMissing, "", "disk disconnected", safefs.HashRootPath(badRoot), 1, 1); err != nil {
		t.Fatal(err)
	}

	// B must get 423 Locked on policy and file download; stranger D must get 403.
	cliBtoA := peer.NewSyncClient(b.id, a.pairedRecord(""))
	defer cliBtoA.CloseIdleConnections()
	var dummy json.RawMessage
	err := cliBtoA.GetSyncPolicy(ctx, libA.LibraryID, &dummy)
	var he *peer.HTTPError
	if !errors.As(err, &he) || he.StatusCode != http.StatusLocked {
		t.Fatalf("expected 423 Locked for B, got %v", err)
	}
	if _, dlErr := cliBtoA.DownloadSyncFileRange(ctx, fA.FileID, 0, 5); !errors.As(dlErr, &he) || he.StatusCode != http.StatusLocked {
		t.Fatalf("expected 423 Locked on download for B, got %v", dlErr)
	}
	cliDtoA := peer.NewSyncClient(stranger.id, a.pairedRecord(""))
	defer cliDtoA.CloseIdleConnections()
	if sErr := cliDtoA.GetSyncPolicy(ctx, libA.LibraryID, &dummy); !errors.As(sErr, &he) || he.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for unrelated peer D, got %v", sErr)
	}

	// B received pushed paused_warning for A.
	stBA, _, _ := b.store.GetSyncPeerLibraryState(ctx, a.id.NodeID, libB.LibraryID)
	if stBA.State != storage.SyncStatePausedWarning {
		t.Fatalf("expected B->A paused_warning, got %q", stBA.State)
	}

	// B<->C isolation: C adds a new file, B runs SyncCycle -> pulls from C while skipping A!
	fC := seedFile(t, c, libC.LibraryID, seedFileOpts{Code: "GRD-002", RelPath: "GRD-002.mkv", Content: []byte("bc-still-works")})
	if err := b.eng.SyncCycle(ctx); err != nil {
		t.Fatalf("B SyncCycle with A paused: %v", err)
	}
	if _, found, _ := b.store.GetSyncMediaFileBySyncID(ctx, libB.LibraryID, fC.SyncFileID); !found {
		t.Fatal("expected B<->C sync to continue while A is paused")
	}

	// Premature resume while badRoot still missing -> ErrRootStillUnhealthy (409).
	if err := a.eng.ResumeLibrarySync(ctx, libA.LibraryID, ResumeOptions{}); !errors.Is(err, ErrRootStillUnhealthy) {
		t.Fatalf("expected ErrRootStillUnhealthy, got %v", err)
	}

	// Fix badRoot + simulate restart (new Engine on same store) + SyncCycle: must NOT auto-resume!
	_ = os.MkdirAll(badRoot, 0o755)
	restartedA := NewEngine(Options{Store: a.store, LocalID: a.id, Config: a.getCfg, Clock: clk.Now})
	_ = restartedA.Startup(ctx)
	_ = restartedA.SyncCycle(ctx)
	gA, found, _ := a.store.GetSyncLibraryGuard(ctx, libA.LibraryID)
	if !found || !gA.Paused {
		t.Fatal("guard must NEVER auto-resume after restart/remount")
	}

	// Manual resume succeeds now and notifies B.
	if err := a.eng.ResumeLibrarySync(ctx, libA.LibraryID, ResumeOptions{}); err != nil {
		t.Fatalf("ResumeLibrarySync: %v", err)
	}
	stBA, _, _ = b.store.GetSyncPeerLibraryState(ctx, a.id.NodeID, libB.LibraryID)
	if stBA.State == storage.SyncStatePausedWarning {
		t.Fatal("expected B->A paused_warning cleared after A manual resume")
	}

	// DeleteLibraryWithGuard: guard survives DELETE FROM libraries, 0 tombstones, offline peer sees it in /sync/libraries.
	guard, err := a.eng.DeleteLibraryWithGuard(ctx, libA.LibraryID, "user removed")
	if err != nil || guard == nil || !guard.Paused || guard.Reason != storage.GuardReasonLibraryRemoved {
		t.Fatalf("DeleteLibraryWithGuard: guard=%+v err=%v", guard, err)
	}
	tombs, _ := a.store.ListSyncFileTombstoneChanges(ctx, libA.LibraryID, 0, 100)
	if len(tombs) != 0 {
		t.Fatalf("expected 0 tombstones on DeleteLibraryWithGuard, got %d", len(tombs))
	}
	var offers SyncLibrariesResponse
	if err := cliBtoA.GetSyncLibraries(ctx, &offers); err != nil {
		t.Fatal(err)
	}
	if len(offers.Libraries) != 1 || offers.Libraries[0].Guard == nil || offers.Libraries[0].Guard.Reason != storage.GuardReasonLibraryRemoved {
		t.Fatalf("expected library_removed guard in /sync/libraries for B: %+v", offers.Libraries)
	}
	var strangerOffers SyncLibrariesResponse
	if err := cliDtoA.GetSyncLibraries(ctx, &strangerOffers); err != nil {
		t.Fatal(err)
	}
	if len(strangerOffers.Libraries) != 0 {
		t.Fatalf("stranger must not see library_removed guard: %+v", strangerOffers.Libraries)
	}
	// ResolveRemovedLibrary("rebind") recreates libA with initial_dedup_done=0, keeping B's files.
	rebindRoot := t.TempDir()
	if err := a.eng.ResolveRemovedLibrary(ctx, libA.LibraryID, ResolveRemovedOptions{Action: "rebind", RootPath: rebindRoot}); err != nil {
		t.Fatalf("ResolveRemovedLibrary rebind: %v", err)
	}
	if _, err := os.Stat(filepath.Join(b.rootDir, "GRD-001.mkv")); err != nil {
		t.Fatal("rebind must keep B's file")
	}
	stAB, _, _ := a.store.GetSyncPeerLibraryState(ctx, b.id.NodeID, libA.LibraryID)
	if stAB.InitialDedupDone {
		t.Fatal("expected initial_dedup_done=0 after rebind")
	}
	// Delete again and resolve with "unlink": B's permission drops to stream, B's file stays intact.
	if _, err := a.eng.DeleteLibraryWithGuard(ctx, libA.LibraryID, "remove again"); err != nil {
		t.Fatal(err)
	}
	if err := a.eng.ResolveRemovedLibrary(ctx, libA.LibraryID, ResolveRemovedOptions{Action: "unlink"}); err != nil {
		t.Fatalf("ResolveRemovedLibrary unlink: %v", err)
	}
	permB, _ := b.store.GetPeerLibraryPermission(ctx, a.id.NodeID, libB.LibraryID)
	if permB.SyncMode != storage.SyncModeStream || permB.CanSync {
		t.Fatalf("expected B->A downgraded to stream after unlink, got %+v", permB)
	}
	if _, err := os.Stat(filepath.Join(b.rootDir, "GRD-001.mkv")); err != nil {
		t.Fatal("unlink must never delete B's file")
	}
}

func TestInitialSyncPlanMergeBaselineStaleAndExpiry(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock()
	a := newTestNode(t, "PC-A", clk, "", 0, "")
	b := newTestNode(t, "PC-B", clk, "", 0, "")
	pairNodes(t, a, b, "", "")
	a.attachCounter()

	libA := createLib(t, a, "Init")
	libB := createLib(t, b, "Init")
	_, _ = a.eng.SetPeerLibraryMode(ctx, libA.LibraryID, b.id.NodeID, storage.SyncModeSync, libB.LibraryID, false)
	_, _ = b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, a.id.NodeID, storage.SyncModeSync, libA.LibraryID, false)

	sharedBytes := makePayload(2048, 0x22)
	seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "INI-001", RelPath: "Studio/INI-001.mkv", Content: sharedBytes, PathRev: 1, OmitSHA: true})
	seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "INI-002", RelPath: "INI-002.mkv", Content: makePayload(1024, 0x23)})
	seedFile(t, b, libB.LibraryID, seedFileOpts{Code: "INI-001", RelPath: "flat-INI-001.mkv", Content: sharedBytes, PathRev: 0, OmitSHA: true})
	seedFile(t, b, libB.LibraryID, seedFileOpts{Code: "INI-003", RelPath: "INI-003.mkv", Content: makePayload(512, 0x24)})

	// Both sides have >=1 live file -> SyncCycle gates in awaiting_initial_plan without modifying disk.
	if err := a.eng.SyncCycle(ctx); err != nil {
		t.Fatal(err)
	}
	st, _, _ := a.store.GetSyncPeerLibraryState(ctx, b.id.NodeID, libA.LibraryID)
	if st.State != storage.SyncStateAwaitingInitialPlan {
		t.Fatalf("expected awaiting_initial_plan, got %q", st.State)
	}
	if _, err := os.Stat(filepath.Join(a.rootDir, "INI-003.mkv")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("SyncCycle must not transfer while awaiting_initial_plan")
	}

	// Plan merge: 1 identical (remote rename), 1 send, 1 recv, 0 recovery.
	mergePlan, err := a.eng.PlanInitialSync(ctx, libA.LibraryID, b.id.NodeID, PlanModeMerge, storage.EncodeDiffRetainLocal, libB.LibraryID)
	if err != nil {
		t.Fatalf("PlanInitialSync merge: %v", err)
	}
	if mergePlan.IdenticalCount != 1 || mergePlan.RemoteRenameCount != 1 || mergePlan.SendCount != 1 || mergePlan.RecvCount != 1 || mergePlan.RecoveryLocalCount != 0 || mergePlan.RecoveryRemoteCount != 0 {
		t.Fatalf("unexpected merge plan: %+v", mergePlan)
	}
	if mergePlan.RecoveryLocalRetentionDays != 14 || mergePlan.RecoveryRemoteRetentionDays != 14 {
		t.Fatalf("unexpected retention days: %d/%d", mergePlan.RecoveryLocalRetentionDays, mergePlan.RecoveryRemoteRetentionDays)
	}
	// Plan expiry: advance 31m -> ErrPlanExpired.
	clk.Advance(31 * time.Minute)
	if err := a.eng.StartInitialSync(ctx, libA.LibraryID, b.id.NodeID, mergePlan.PlanID); !errors.Is(err, ErrPlanExpired) {
		t.Fatalf("expected ErrPlanExpired, got %v", err)
	}

	// Plan baseline_local: B's INI-003 should move to recovery.
	basePlan, err := a.eng.PlanInitialSync(ctx, libA.LibraryID, b.id.NodeID, PlanModeBaselineLocal, "", libB.LibraryID)
	if err != nil {
		t.Fatalf("PlanInitialSync baseline_local: %v", err)
	}
	if basePlan.InitialMode != storage.InitialSyncModeBaseline || basePlan.BaselineNodeID != string(a.id.NodeID) || basePlan.RecoveryRemoteCount != 1 {
		t.Fatalf("unexpected baseline plan: %+v", basePlan)
	}

	// Add surprise file on B before StartInitialSync -> ErrPlanStale (409).
	surprise := seedFile(t, b, libB.LibraryID, seedFileOpts{Code: "INI-999", RelPath: "INI-999.mkv", Content: []byte("surprise")})
	if err := a.eng.StartInitialSync(ctx, libA.LibraryID, b.id.NodeID, basePlan.PlanID); !errors.Is(err, ErrPlanStale) {
		t.Fatalf("expected ErrPlanStale on remote drift, got %v", err)
	}
	_ = b.store.DeleteMediaFile(ctx, surprise.FileID)
	_ = os.Remove(filepath.Join(b.rootDir, "INI-999.mkv"))

	// Re-plan and execute baseline_local!
	basePlan, err = a.eng.PlanInitialSync(ctx, libA.LibraryID, b.id.NodeID, PlanModeBaselineLocal, "", libB.LibraryID)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.eng.StartInitialSync(ctx, libA.LibraryID, b.id.NodeID, basePlan.PlanID); err != nil {
		t.Fatalf("StartInitialSync baseline_local: %v", err)
	}
	// B's INI-001 was renamed 0-byte to Studio/INI-001.mkv; B's INI-003 moved to recovery (baseline_prune).
	if _, err := os.Stat(filepath.Join(b.rootDir, "Studio", "INI-001.mkv")); err != nil {
		t.Fatalf("expected B INI-001 renamed 0-byte: %v", err)
	}
	if _, err := os.Stat(filepath.Join(b.rootDir, "INI-003.mkv")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("expected B INI-003 pruned to recovery")
	}
	recs, _ := b.store.ListSyncRecoveries(ctx, libB.LibraryID, "committed", 10)
	if len(recs) != 1 || recs[0].Reason != RecoveryReasonBaselinePrune {
		t.Fatalf("expected baseline_prune recovery on B, got %+v", recs)
	}
	st, _, _ = a.store.GetSyncPeerLibraryState(ctx, b.id.NodeID, libA.LibraryID)
	if !st.InitialDedupDone || st.State != storage.SyncStateIdle {
		t.Fatalf("expected idle after StartInitialSync, got %+v", st)
	}
	// B pulls A's INI-002 in normal sync now.
	if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(b.rootDir, "INI-002.mkv")); err != nil {
		t.Fatal("expected B to pull INI-002")
	}
}

func TestEncodeDiffPoliciesAllFiveAndKeepLocalConflictExclusion(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name           string
		policy         string
		codecA, codecB string
		wantRecLocal   int
		wantRecRemote  int
		wantSend       int
		wantRecv       int
		wantReviews    int
	}{
		{"keep_each_local", storage.EncodeDiffRetainLocal, "h264", "av1", 0, 0, 0, 0, 0},
		{"prefer_av1_remote_wins", storage.EncodeDiffPreferAV1, "h264", "av1", 1, 0, 0, 1, 0},
		{"prefer_av1_local_wins", storage.EncodeDiffPreferAV1, "av01", "hevc", 0, 1, 1, 0, 0},
		{"prefer_av1_tie_review", storage.EncodeDiffPreferAV1, "h264", "hevc", 0, 0, 0, 0, 1},
		{"prefer_local", storage.EncodeDiffPreferLocal, "h264", "av1", 0, 1, 1, 0, 0},
		{"prefer_remote", storage.EncodeDiffPreferRemote, "h264", "av1", 1, 0, 0, 1, 0},
		{"keep_both", storage.EncodeDiffKeepBoth, "h264", "av1", 0, 0, 1, 1, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clk := newTestClock()
			a := newTestNode(t, "PC-A", clk, "", 0, "")
			b := newTestNode(t, "PC-B", clk, "", 0, "")
			pairNodes(t, a, b, "", "")
			ctrA := a.attachCounter()
			ctrB := b.attachCounter()

			libA := createLib(t, a, "Alt")
			libB := createLib(t, b, "Alt")
			_, _ = a.eng.SetPeerLibraryMode(ctx, libA.LibraryID, b.id.NodeID, storage.SyncModeSync, libB.LibraryID, false)
			_, _ = b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, a.id.NodeID, storage.SyncModeSync, libA.LibraryID, false)

			seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "ALT-001", RelPath: "ALT-001-a.mkv", Content: makePayload(1000, 0x31), DurationMs: 7200_000, VideoCodec: tc.codecA})
			seedFile(t, b, libB.LibraryID, seedFileOpts{Code: "ALT-001", RelPath: "ALT-001-b.mkv", Content: makePayload(700, 0x32), DurationMs: 7204_000, VideoCodec: tc.codecB})

			plan, err := a.eng.PlanInitialSync(ctx, libA.LibraryID, b.id.NodeID, PlanModeMerge, tc.policy, libB.LibraryID)
			if err != nil {
				t.Fatal(err)
			}
			if plan.AlternateEncodeCount != 1 || len(plan.AlternateEncodeItems) != 1 {
				t.Fatalf("expected 1 alternate encode, got %d", plan.AlternateEncodeCount)
			}
			if strings.Contains(plan.AlternateEncodeItems[0].LocalFileName, "/") {
				t.Fatalf("expected basename only, got %q", plan.AlternateEncodeItems[0].LocalFileName)
			}
			if plan.RecoveryLocalCount != tc.wantRecLocal || plan.RecoveryRemoteCount != tc.wantRecRemote || plan.SendCount != tc.wantSend || plan.RecvCount != tc.wantRecv {
				t.Fatalf("counts mismatch: got recL=%d recR=%d send=%d recv=%d, want %d/%d/%d/%d",
					plan.RecoveryLocalCount, plan.RecoveryRemoteCount, plan.SendCount, plan.RecvCount,
					tc.wantRecLocal, tc.wantRecRemote, tc.wantSend, tc.wantRecv)
			}
			if tc.policy == storage.EncodeDiffPreferLocal && plan.EncodeWinnerNodeID != string(a.id.NodeID) {
				t.Fatalf("expected canonical encodeWinnerNodeId=%s, got %q", a.id.NodeID, plan.EncodeWinnerNodeID)
			}
			if tc.policy == storage.EncodeDiffPreferRemote && plan.EncodeWinnerNodeID != string(b.id.NodeID) {
				t.Fatalf("expected canonical encodeWinnerNodeId=%s, got %q", b.id.NodeID, plan.EncodeWinnerNodeID)
			}

			if err := a.eng.StartInitialSync(ctx, libA.LibraryID, b.id.NodeID, plan.PlanID); err != nil {
				t.Fatalf("StartInitialSync: %v", err)
			}
			if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
				t.Fatalf("B follow-up sync: %v", err)
			}
			// Extra cycles must remain 0 B for keep_each_local and conflict_count == 0.
			if tc.policy == storage.EncodeDiffRetainLocal {
				_ = a.eng.SyncCycle(ctx)
				_ = b.eng.SyncCycle(ctx)
				if ctrA.downloadReqs != 0 || ctrB.downloadReqs != 0 {
					t.Fatalf("keep_each_local must stay 0 downloads across cycles, got A=%d B=%d", ctrA.downloadReqs, ctrB.downloadReqs)
				}
				cntA, _ := a.store.CountSyncDeferredConflicts(ctx, libA.LibraryID)
				cntB, _ := b.store.CountSyncDeferredConflicts(ctx, libB.LibraryID)
				if cntA != 0 || cntB != 0 {
					t.Fatalf("keep_each_local must be excluded from conflict_count, got A=%d B=%d", cntA, cntB)
				}
			}
			revs, _ := a.store.ListReviewItemsByLibrary(ctx, libA.LibraryID, "pending", 20)
			if len(revs) != tc.wantReviews {
				t.Fatalf("expected %d encode_diff review items, got %d", tc.wantReviews, len(revs))
			}
		})
	}
}

func TestAV1LineageSupersedeEndToEndAndChunkResumeAndRecoveryLifecycle(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock()
	a := newTestNode(t, "PC-A", clk, "", 64<<10, "")
	b := newTestNode(t, "PC-B", clk, "", 64<<10, "")
	pairNodes(t, a, b, "", "")
	ctrB := b.attachCounter()

	libA := createLib(t, a, "Media")
	libB := createLib(t, b, "Media")
	_, _ = a.eng.SetPeerLibraryMode(ctx, libA.LibraryID, b.id.NodeID, storage.SyncModeSync, libB.LibraryID, false)
	_, _ = b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, a.id.NodeID, storage.SyncModeSync, libA.LibraryID, false)

	// Chunked resume + pause-on-playback (200 KiB payload, 64 KiB chunks -> 4 chunks).
	big := makePayload(200<<10, 0x77)
	fBig := seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "CHK-001", RelPath: "CHK-001.mkv", Content: big})

	// Pause playback immediately after chunk 1 completes.
	ctrB.mu.Lock()
	ctrB.afterChunkHook = func(n int) {
		if n == 1 {
			b.playing.Store(true)
		}
	}
	ctrB.mu.Unlock()
	if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
		t.Fatalf("paused sync: %v", err)
	}
	stB, _, _ := b.store.GetSyncPeerLibraryState(ctx, a.id.NodeID, libB.LibraryID)
	if stB.State != storage.SyncStatePaused {
		t.Fatalf("expected paused state while playing, got %q", stB.State)
	}
	partPath := filepath.Join(b.rootDir, domain.Hidden("staging"), fBig.SyncFileID+".part")
	pst, err := os.Stat(partPath)
	if err != nil || pst.Size() != 64<<10 {
		t.Fatalf("expected 64 KiB staged part for resume, got st=%v err=%v", pst, err)
	}

	// Resume playback -> must resume at Range bytes=65536-!
	ctrB.mu.Lock()
	ctrB.afterChunkHook = nil
	ctrB.mu.Unlock()
	b.playing.Store(false)
	ctrB.reset()
	if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
		t.Fatalf("resumed sync: %v", err)
	}
	if len(ctrB.downloadRanges) < 1 || !strings.HasPrefix(ctrB.downloadRanges[0], "bytes=65536-") {
		t.Fatalf("expected resume Range starting at 65536, got %v", ctrB.downloadRanges)
	}
	gotBig, err := os.ReadFile(filepath.Join(b.rootDir, "CHK-001.mkv"))
	if err != nil || !bytes.Equal(gotBig, big) {
		t.Fatalf("resumed file content mismatch: len=%d err=%v", len(gotBig), err)
	}

	// DeleteLocalFile on A -> B moves to .media-recovery/sync/ -> RestoreSyncRecovery resurrects!
	if _, err := a.eng.DeleteLocalFile(ctx, fBig.FileID); err != nil {
		t.Fatal(err)
	}
	if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(b.rootDir, "CHK-001.mkv")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("expected CHK-001.mkv removed from B root after remote delete")
	}
	recsB, _ := b.store.ListSyncRecoveries(ctx, libB.LibraryID, "committed", 10)
	if len(recsB) != 1 || recsB[0].Reason != RecoveryReasonRemoteDelete {
		t.Fatalf("expected remote_delete recovery on B, got %+v", recsB)
	}
	// Restore on B -> resurrects on A with content_rev = deleted_rev + 1.
	restored, err := b.eng.RestoreSyncRecovery(ctx, recsB[0].RecoveryID)
	if err != nil {
		t.Fatalf("RestoreSyncRecovery: %v", err)
	}
	rsmf, _ := b.store.GetSyncMediaFile(ctx, restored.FileID)
	if rsmf.ContentRev < 2 {
		t.Fatalf("expected resurrected content_rev >= 2, got %d", rsmf.ContentRev)
	}
	if err := a.eng.SyncPeerLibrary(ctx, libA.LibraryID, b.id.NodeID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(a.rootDir, "CHK-001.mkv")); err != nil {
		t.Fatalf("expected restored file resurrected back on A: %v", err)
	}

	// Retention 0: refuses delete if file changed on disk, deletes if unchanged.
	b.setRecoveryDays(0)
	fZero := seedFile(t, b, libB.LibraryID, seedFileOpts{Code: "ZER-001", RelPath: "ZER-001.mkv", Content: []byte("original-zero")})
	_ = os.WriteFile(filepath.Join(b.rootDir, "ZER-001.mkv"), []byte("modified-zero-len"), 0o600)
	if _, err := b.eng.MoveFileToRecovery(ctx, libB.LibraryID, fZero, RecoveryReasonRemoteDelete, a.id.NodeID); !errors.Is(err, ErrFileModifiedSinceCheck) {
		t.Fatalf("expected ErrFileModifiedSinceCheck when retention=0 and file modified, got %v", err)
	}
	_ = os.WriteFile(filepath.Join(b.rootDir, "ZER-001.mkv"), []byte("original-zero"), 0o600)
	if rec, err := b.eng.MoveFileToRecovery(ctx, libB.LibraryID, fZero, RecoveryReasonRemoteDelete, a.id.NodeID); err != nil || rec != nil {
		t.Fatalf("expected direct delete when retention=0 and unchanged, got rec=%v err=%v", rec, err)
	}

	// PurgeExpiredRecoveries: +15d purges A's recovery from earlier DeleteLocalFile, skips unmounted root.
	offlineRec, _ := b.store.RecordSyncRecovery(ctx, storage.SyncRecoveryRecord{
		LibraryID:    libB.LibraryID,
		OrigRootPath: filepath.Join(t.TempDir(), "unmounted-drive"),
		OrigRelPath:  "x.mkv",
		RecoveryPath: filepath.Join(t.TempDir(), "unmounted-drive", "x.mkv"),
		Reason:       RecoveryReasonRemoteDelete,
		State:        "committed",
		ExpiresAt:    clk.Now().Add(7 * 24 * time.Hour),
	})
	clk.Advance(15 * 24 * time.Hour)
	purgedA, skippedA, err := a.eng.PurgeExpiredRecoveries(ctx)
	if err != nil || purgedA != 1 || skippedA != 0 {
		t.Fatalf("expected A purge=1 skip=0, got %d/%d err=%v", purgedA, skippedA, err)
	}
	purgedB, skippedB, err := b.eng.PurgeExpiredRecoveries(ctx)
	if err != nil || purgedB != 0 || skippedB != 1 {
		t.Fatalf("expected B purge=0 skip=1 for unmounted root, got %d/%d err=%v", purgedB, skippedB, err)
	}
	still, _ := b.store.GetSyncRecovery(ctx, offlineRec.RecoveryID)
	if still.State != "committed" {
		t.Fatalf("expected unmounted recovery kept committed, got %q", still.State)
	}
}

func TestEncodeDiffWireCanonicalizationAndMetadataLocks(t *testing.T) {
	nA := identity.NodeID("0000000000000000000000000000000a")
	nB := identity.NodeID("0000000000000000000000000000000b")
	wp, win := EncodeDiffPolicyToWire(storage.EncodeDiffPreferLocal, nA, nB)
	if win != string(nA) || wp != WireEncodeDiffPreferNode {
		t.Fatalf("unexpected wire encoding: %q %q", wp, win)
	}
	if got := EncodeDiffPolicyFromWire(wp, win, nB); got != storage.EncodeDiffPreferRemote {
		t.Fatalf("expected B perspective prefer_remote, got %q", got)
	}
	if got := EncodeDiffPolicyFromWire(wp, win, nA); got != storage.EncodeDiffPreferLocal {
		t.Fatalf("expected A perspective prefer_local, got %q", got)
	}

	// Metadata lock + sidecar + cover asset sync between A and B.
	ctx := context.Background()
	clk := newTestClock()
	a := newTestNode(t, "PC-A", clk, "", 0, "")
	b := newTestNode(t, "PC-B", clk, "", 0, "")
	pairNodes(t, a, b, "", "")
	libA := createLib(t, a, "Meta")
	libB := createLib(t, b, "Meta")
	_, _ = a.eng.SetPeerLibraryMode(ctx, libA.LibraryID, b.id.NodeID, storage.SyncModeSync, libB.LibraryID, false)
	_, _ = b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, a.id.NodeID, storage.SyncModeSync, libA.LibraryID, false)

	fA := seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "MET-001", RelPath: "MET-001.mkv", Content: []byte("meta-vid")})
	_ = os.MkdirAll(a.store.AssetsDir(), 0o755)
	_ = os.WriteFile(filepath.Join(a.store.AssetsDir(), "cover-met001.jpg"), []byte("fake-jpg"), 0o600)
	_, _ = a.store.UpsertWork(ctx, storage.WorkMetadataUpdate{
		MediaID: fA.MediaID, Namespace: "std", Code: "MET-001", Title: "Locked Title A",
		CoverAsset: "cover-met001.jpg", Performers: []string{"Actor One"}, Source: storage.SourceUser,
	})
	_ = a.store.UpsertWorkFieldRev(ctx, storage.WorkFieldRev{MediaID: fA.MediaID, FieldName: "title", LogicalRev: 5, NodeID: a.id.NodeID, Source: storage.SourceUser})
	_ = a.store.UpsertWorkFieldRev(ctx, storage.WorkFieldRev{MediaID: fA.MediaID, FieldName: "cover", LogicalRev: 5, NodeID: a.id.NodeID, Source: storage.SourceUser})
	_ = a.store.SetFieldLock(ctx, fA.MediaID, "title", true)
	_, _ = a.store.BumpWorkSyncSeq(ctx, fA.MediaID, a.id.NodeID)

	// Sidecar on A.
	_ = os.WriteFile(filepath.Join(a.rootDir, "MET-001.nfo"), []byte("<movie/>"), 0o600)
	_, _ = a.store.UpsertMediaSidecar(ctx, storage.MediaSidecar{
		LibraryID: libA.LibraryID, SyncFileID: fA.SyncFileID, Kind: "nfo", RelPath: "MET-001.nfo",
		SizeBytes: 8, Rev: 1, NodeID: a.id.NodeID,
	}, true)

	if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
		t.Fatal(err)
	}
	wkB, err := b.store.GetWork(ctx, fA.MediaID)
	if err != nil || wkB.Title != "Locked Title A" || wkB.CoverAsset != "cover-met001.jpg" {
		t.Fatalf("unexpected work on B: %+v err=%v", wkB, err)
	}
	locksB, _ := b.store.ListFieldLocks(ctx, fA.MediaID)
	if len(locksB) != 1 || locksB[0] != "title" {
		t.Fatalf("expected title lock synced to B, got %v", locksB)
	}
	if cov, err := os.ReadFile(filepath.Join(b.store.AssetsDir(), "cover-met001.jpg")); err != nil || string(cov) != "fake-jpg" {
		t.Fatalf("expected cover synced to B: %q err=%v", cov, err)
	}
	if sc, err := os.ReadFile(filepath.Join(b.rootDir, "MET-001.nfo")); err != nil || string(sc) != "<movie/>" {
		t.Fatalf("expected sidecar synced to B: %q err=%v", sc, err)
	}
	// Verify unlock tombstone propagates from A to B.
	_ = a.store.SetFieldLock(ctx, fA.MediaID, "title", false)
	_, _ = a.store.BumpWorkSyncSeq(ctx, fA.MediaID, a.id.NodeID)
	if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
		t.Fatal(err)
	}
	locksB2, _ := b.store.ListFieldLocks(ctx, fA.MediaID)
	if len(locksB2) != 0 {
		t.Fatalf("expected title unlock tombstone propagated to B, got %v", locksB2)
	}

	// Verify asset endpoint rejects peer-* assets.
	_ = os.WriteFile(filepath.Join(a.store.AssetsDir(), "peer-secret.jpg"), []byte("no"), 0o600)
	cliBtoA := peer.NewSyncClient(b.id, a.pairedRecord(""))
	defer cliBtoA.CloseIdleConnections()
	if _, err := cliBtoA.DownloadSyncAsset(ctx, "peer-secret.jpg", libA.LibraryID, 1024); err == nil {
		t.Fatal("expected peer-* asset rejected")
	}
}

func TestTier2AV1LineageSupersedeEndToEndAndNamespaceLocalMerge(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock()
	a := newTestNode(t, "PC-A", clk, "", 0, "")
	b := newTestNode(t, "PC-B", clk, "", 0, "")
	pairNodes(t, a, b, "", "")

	libA := createLib(t, a, "Lineage")
	libB := createLib(t, b, "Lineage")
	_, _ = a.eng.SetPeerLibraryMode(ctx, libA.LibraryID, b.id.NodeID, storage.SyncModeSync, libB.LibraryID, false)
	_, _ = b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, a.id.NodeID, storage.SyncModeSync, libA.LibraryID, false)

	// B holds old H.264 original; A replaced it with AV1 carrying derived_from_sha256.
	origBytes := makePayload(4096, 0x41)
	origSum := sha256.Sum256(origBytes)
	origSHA := hex.EncodeToString(origSum[:])
	av1Bytes := makePayload(1500, 0x42)

	seedFile(t, b, libB.LibraryID, seedFileOpts{Code: "LIN-001", RelPath: "LIN-001.mp4", Content: origBytes, VideoCodec: "h264"})
	seedFile(t, a, libA.LibraryID, seedFileOpts{
		Code: "LIN-001", RelPath: "LIN-001-av1.mkv", Content: av1Bytes,
		VideoCodec: "av1", FileRole: identity.FileRoleAV1Derivative,
		DerivedFromSHA256: origSHA,
	})

	// Also seed identical NamespaceLocal clip on both nodes with different random IDs.
	locBytes := makePayload(900, 0x43)
	locA := seedFile(t, a, libA.LibraryID, seedFileOpts{
		Namespace: identity.NamespaceLocal, MediaID: "00000000000000000000000000000009",
		EditionID: "00000000000000000000000000000019", RelPath: "home-clip.mkv", Content: locBytes,
	})
	locB := seedFile(t, b, libB.LibraryID, seedFileOpts{
		Namespace: identity.NamespaceLocal, MediaID: "00000000000000000000000000000001",
		EditionID: "00000000000000000000000000000011", RelPath: "home-clip.mkv", Content: locBytes,
	})

	plan, err := a.eng.PlanInitialSync(ctx, libA.LibraryID, b.id.NodeID, PlanModeMerge, storage.EncodeDiffRetainLocal, libB.LibraryID)
	if err != nil {
		t.Fatalf("PlanInitialSync: %v", err)
	}
	if plan.RecoveryRemoteCount != 1 || plan.SendCount != 1 || plan.IdenticalCount != 1 {
		t.Fatalf("unexpected lineage plan: %+v", plan)
	}
	if err := a.eng.StartInitialSync(ctx, libA.LibraryID, b.id.NodeID, plan.PlanID); err != nil {
		t.Fatalf("StartInitialSync: %v", err)
	}
	if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
		t.Fatalf("B pull AV1: %v", err)
	}
	// Extra cycle on A must NEVER copy old original back to A.
	if err := a.eng.SyncPeerLibrary(ctx, libA.LibraryID, b.id.NodeID); err != nil {
		t.Fatalf("A follow-up sync: %v", err)
	}
	if _, err := os.Stat(filepath.Join(a.rootDir, "LIN-001.mp4")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("superseded original must never be copied back to A")
	}
	if _, err := os.Stat(filepath.Join(b.rootDir, "LIN-001-av1.mkv")); err != nil {
		t.Fatalf("expected AV1 derivative synced to B: %v", err)
	}
	recsB, _ := b.store.ListSyncRecoveries(ctx, libB.LibraryID, "committed", 10)
	if len(recsB) != 1 || recsB[0].Reason != RecoveryReasonSupersededByEncode {
		t.Fatalf("expected superseded_by_encode recovery on B, got %+v", recsB)
	}
	// Verify NamespaceLocal min() lattice converged A's media_id & edition_id to B's smaller IDs.
	gotLocA, err := a.store.GetSyncMediaFile(ctx, locA.FileID)
	if err != nil {
		t.Fatal(err)
	}
	if gotLocA.MediaID != locB.MediaID || gotLocA.EditionID != locB.EditionID {
		t.Fatalf("expected NamespaceLocal converged to (%s,%s), got (%s,%s)", locB.MediaID, locB.EditionID, gotLocA.MediaID, gotLocA.EditionID)
	}
}

func TestMassDeleteGuardAndThreeNodeTransitiveZeroLoops(t *testing.T) {
	ctx := context.Background()
	clk := newTestClock()
	a := newTestNode(t, "PC-A", clk, "", 0, "")
	b := newTestNode(t, "PC-B", clk, "", 0, "")
	c := newTestNode(t, "PC-C", clk, "", 0, "")
	pairNodes(t, a, b, "", "")
	pairNodes(t, b, c, "", "")
	ctrA := a.attachCounter()
	ctrB := b.attachCounter()
	ctrC := c.attachCounter()

	libA := createLib(t, a, "Ring")
	libB := createLib(t, b, "Ring")
	libC := createLib(t, c, "Ring")
	_, _ = a.eng.SetPeerLibraryMode(ctx, libA.LibraryID, b.id.NodeID, storage.SyncModeSync, libB.LibraryID, false)
	_, _ = b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, a.id.NodeID, storage.SyncModeSync, libA.LibraryID, false)
	_, _ = b.eng.SetPeerLibraryMode(ctx, libB.LibraryID, c.id.NodeID, storage.SyncModeSync, libC.LibraryID, false)
	_, _ = c.eng.SetPeerLibraryMode(ctx, libC.LibraryID, b.id.NodeID, storage.SyncModeSync, libB.LibraryID, false)

	f1 := seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "TRN-001", RelPath: "TRN-001.mkv", Content: []byte("hop-1")})
	f2 := seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "TRN-002", RelPath: "TRN-002.mkv", Content: []byte("hop-2")})
	f3 := seedFile(t, a, libA.LibraryID, seedFileOpts{Code: "TRN-003", RelPath: "TRN-003.mkv", Content: []byte("hop-3")})

	// A -> B -> C transitive propagation.
	if err := b.eng.SyncPeerLibrary(ctx, libB.LibraryID, a.id.NodeID); err != nil {
		t.Fatal(err)
	}
	if err := c.eng.SyncPeerLibrary(ctx, libC.LibraryID, b.id.NodeID); err != nil {
		t.Fatal(err)
	}
	for _, f := range []storage.SyncMediaFile{f1, f2, f3} {
		if _, found, _ := c.store.GetSyncMediaFileBySyncID(ctx, libC.LibraryID, f.SyncFileID); !found {
			t.Fatalf("expected %s propagated A->B->C", f.RelPath)
		}
	}
	// Run 3 full cycles across all 3 nodes: zero extra downloads or loops!
	ctrA.reset()
	ctrB.reset()
	ctrC.reset()
	for i := 0; i < 3; i++ {
		_ = a.eng.SyncCycle(ctx)
		_ = b.eng.SyncCycle(ctx)
		_ = c.eng.SyncCycle(ctx)
	}
	if ctrA.downloadReqs != 0 || ctrB.downloadReqs != 0 || ctrC.downloadReqs != 0 {
		t.Fatalf("expected 0 echo downloads, got A=%d B=%d C=%d", ctrA.downloadReqs, ctrB.downloadReqs, ctrC.downloadReqs)
	}
	if stAB, _, _ := a.store.GetSyncPeerLibraryState(ctx, b.id.NodeID, libA.LibraryID); !stAB.InitialDedupDone || stAB.State != storage.SyncStateIdle {
		t.Fatalf("expected A->B initial_dedup_done=true idle after symmetric empty auto-merge, got %+v", stAB)
	}

	// Mass-delete guard requires AcceptMassDelete when all 3 files vanished on disk.
	_ = os.Remove(filepath.Join(a.rootDir, "TRN-001.mkv"))
	_ = os.Remove(filepath.Join(a.rootDir, "TRN-002.mkv"))
	_ = os.Remove(filepath.Join(a.rootDir, "TRN-003.mkv"))
	_, _ = a.eng.TripLibraryGuard(ctx, libA.LibraryID, safefs.ReasonMassDeleteGuard, "", "all vanished", safefs.HashRootPath(a.rootDir), 3, 3)
	if err := a.eng.ResumeLibrarySync(ctx, libA.LibraryID, ResumeOptions{AcceptEmptyRoot: true}); !errors.Is(err, ErrMassDeleteUnconfirmed) {
		t.Fatalf("expected ErrMassDeleteUnconfirmed without AcceptMassDelete, got %v", err)
	}
	if err := a.eng.ResumeLibrarySync(ctx, libA.LibraryID, ResumeOptions{AcceptEmptyRoot: true, AcceptMassDelete: true}); err != nil {
		t.Fatalf("expected resume with AcceptMassDelete=true, got %v", err)
	}
}
