package resolver

import (
	"testing"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
)

// TestDeliveryUsesSourceFFmpeg checks that installing FFmpeg on the viewer cannot start a remote encoder.
func TestDeliveryUsesSourceFFmpeg(t *testing.T) {
	c := Candidate{Online: true, AuthorizedPlay: true, Height: 2160, VideoCodec: "av1", Container: "mkv"}
	for _, mode := range []string{"", ModeLiveTranscode, ModeDirectStream} {
		c.Mode = mode
		got := ResolveCandidatesWithCaps([]Candidate{c}, PolicyBestOverall, true, ClientCaps{SupportsH264: true})
		if len(got) > 0 && got[0].Mode != ModeDirectPlay {
			t.Errorf("viewer FFmpeg selected remote %s", got[0].Mode)
		}
	}
	c.Mode = ""
	c.SourceCanTranscode = true
	got := ResolveCandidatesWithCaps([]Candidate{c}, PolicyBestOverall, false, ClientCaps{SupportsAV1: true})
	if len(got) != 1 || got[0].Mode != ModeDirectStream {
		t.Fatal("expected remux on the source")
	}
}

// TestQualityRanksDeliveredPicture compares the requested output with the native source, even for explicit mode choices.
func TestQualityRanksDeliveredPicture(t *testing.T) {
	native := Candidate{Online: true, AuthorizedPlay: true, Height: 1080, VideoCodec: "h264", Container: "mp4", NodeID: identity.NewNodeID()}
	converted := Candidate{Online: true, AuthorizedPlay: true, Height: 2160, VideoCodec: "av1", Container: "mkv", SourceCanTranscode: true, NodeID: identity.NewNodeID()}
	for _, cap := range []int{0, 480, 720} {
		converted.MaxHeight = cap
		got := ResolveCandidatesWithCaps([]Candidate{converted, native}, PolicyHighestQuality, false, ClientCaps{SupportsH264: true})
		if len(got) != 2 || got[0].NodeID != native.NodeID || got[1].Mode != ModeLiveTranscode || got[1].Height != 2160 {
			t.Errorf("height limit %d: higher-resolution original lost to downsized transcode", cap)
		}
	}
}

func TestResolveCandidatesRankingAndPolicies(t *testing.T) {
	mid, _ := identity.MediaIDForCode("standard", "MEDIA-104")
	ed := identity.NewEditionID()
	nLocal, nFast, nHighQ, nOffline, nDenied := identity.NewNodeID(), identity.NewNodeID(), identity.NewNodeID(), identity.NewNodeID(), identity.NewNodeID()

	raw := []Candidate{
		{MediaID: mid, EditionID: ed, FileID: identity.NewFileID(), NodeID: nOffline, NodeName: "Offline-NAS", Online: false, AuthorizedPlay: true, Height: 2160, VideoCodec: "av1", Container: "mp4"},
		{MediaID: mid, EditionID: ed, FileID: identity.NewFileID(), NodeID: nDenied, NodeName: "Denied-PC", Online: true, AuthorizedPlay: false, Height: 2160, VideoCodec: "av1", Container: "mp4"},
		{MediaID: mid, EditionID: ed, FileID: identity.NewFileID(), NodeID: nFast, NodeName: "Fast-LAN", Online: true, AuthorizedPlay: true, Height: 1080, VideoCodec: "h264", Container: "mp4", RTTMs: 2},
		{MediaID: mid, EditionID: ed, FileID: identity.NewFileID(), NodeID: nHighQ, NodeName: "Studio-4K", Online: true, AuthorizedPlay: true, Height: 2160, VideoCodec: "av1", Container: "mp4", RTTMs: 25},
		{MediaID: mid, EditionID: ed, FileID: identity.NewFileID(), NodeID: nLocal, NodeName: "This PC", IsLocal: true, Online: true, AuthorizedPlay: true, Height: 1080, VideoCodec: "hevc", Container: "mp4"},
	}

	best := ResolveCandidates(raw, PolicyBestOverall, true)
	if len(best) != 3 {
		t.Fatalf("expected 3 eligible candidates (offline & denied excluded), got %d", len(best))
	}
	if !best[0].IsLocal {
		t.Fatalf("PolicyBestOverall should prefer local Direct Play first, got %s", best[0].NodeName)
	}

	// HighestQuality between remote-only candidates should pick Studio-4K over Fast-LAN.
	remoteOnly := raw[:4]
	hq := ResolveCandidates(remoteOnly, PolicyHighestQuality, true)
	if len(hq) != 2 || hq[0].NodeID != nHighQ {
		t.Fatalf("PolicyHighestQuality remote = %+v, want Studio-4K first", hq)
	}
}

func TestResolveFailoverTimelineSafety(t *testing.T) {
	mid, _ := identity.MediaIDForCode("standard", "SORA-042")
	edOrig := identity.Edition{MediaID: mid, EditionID: identity.NewEditionID(), CutKind: identity.CutStandard, DurationMs: 7200_000}
	edDC := identity.Edition{MediaID: mid, EditionID: identity.NewEditionID(), CutKind: identity.CutDirectorsCut, DurationMs: 8040_000}
	nFailed, nPeerSame, nPeerDC := identity.NewNodeID(), identity.NewNodeID(), identity.NewNodeID()

	// Case 1: Matching timeline peer available -> ResumeAllowed = true.
	dec1 := ResolveFailover([]Candidate{
		{MediaID: mid, EditionID: edOrig.EditionID, CutKind: edOrig.CutKind, DurationMs: 7200_000, NodeID: nFailed, Online: true, AuthorizedPlay: true},
		{MediaID: mid, EditionID: identity.NewEditionID(), CutKind: edOrig.CutKind, DurationMs: 7202_000, NodeID: nPeerSame, Online: true, AuthorizedPlay: true, Container: "mp4", VideoCodec: "h264"},
	}, nFailed, edOrig, PolicyBestOverall, false)
	if dec1.Candidate == nil || !dec1.ResumeAllowed {
		t.Fatalf("expected timeline-compatible failover with ResumeAllowed=true, got %+v", dec1)
	}

	// Case 2: Only Director's Cut (134m vs 120m) remains -> ResumeAllowed MUST be false!
	dec2 := ResolveFailover([]Candidate{
		{MediaID: mid, EditionID: edOrig.EditionID, CutKind: edOrig.CutKind, DurationMs: 7200_000, NodeID: nFailed, Online: true, AuthorizedPlay: true},
		{MediaID: mid, EditionID: edDC.EditionID, CutKind: edDC.CutKind, DurationMs: edDC.DurationMs, NodeID: nPeerDC, Online: true, AuthorizedPlay: true, Container: "mp4", VideoCodec: "h264"},
	}, nFailed, edOrig, PolicyBestOverall, false)
	if dec2.Candidate == nil || dec2.ResumeAllowed {
		t.Fatalf("mismatched cut failover MUST set ResumeAllowed=false, got %+v", dec2)
	}
}

func TestResolveFailoverWithCapsAndBrowseOnlyExclusion(t *testing.T) {
	mid, _ := identity.MediaIDForCode("standard", "SORA-101")
	ed := identity.Edition{MediaID: mid, EditionID: identity.NewEditionID(), CutKind: identity.CutStandard, DurationMs: 3600_000}
	nFailed, nMKV, nAV1, nBrowseOnly, nOffline := identity.NewNodeID(), identity.NewNodeID(), identity.NewNodeID(), identity.NewNodeID(), identity.NewNodeID()

	// 1. MKV fallback chooses Direct Play when SupportsMKV is true, Direct Stream when false.
	mkvCands := []Candidate{
		{MediaID: mid, EditionID: ed.EditionID, DurationMs: ed.DurationMs, NodeID: nFailed, Online: true, AuthorizedPlay: true, Container: "mp4", VideoCodec: "h264"},
		{MediaID: mid, EditionID: ed.EditionID, DurationMs: ed.DurationMs, NodeID: nMKV, Online: true, AuthorizedPlay: true, SourceCanTranscode: true, Container: "mkv", VideoCodec: "h264"},
	}
	if dec := ResolveFailoverWithCaps(mkvCands, nFailed, ed, PolicyBestOverall, true, NativeMKVClientCaps()); dec.Candidate == nil || dec.Candidate.Mode != ModeDirectPlay {
		t.Fatalf("MKV failover with NativeMKVClientCaps = %+v, want ModeDirectPlay", dec)
	}
	if dec := ResolveFailoverWithCaps(mkvCands, nFailed, ed, PolicyBestOverall, true, DefaultClientCaps()); dec.Candidate == nil || dec.Candidate.Mode != ModeDirectStream {
		t.Fatalf("MKV failover with DefaultClientCaps = %+v, want ModeDirectStream", dec)
	}

	// 2. AV1 fallback falls back to Live Transcode when client lacks AV1 and source can transcode.
	av1Cands := []Candidate{
		{MediaID: mid, EditionID: ed.EditionID, DurationMs: ed.DurationMs, NodeID: nFailed, Online: true, AuthorizedPlay: true, Container: "mp4", VideoCodec: "h264"},
		{MediaID: mid, EditionID: ed.EditionID, DurationMs: ed.DurationMs, NodeID: nAV1, Online: true, AuthorizedPlay: true, SourceCanTranscode: true, Container: "mp4", VideoCodec: "av1"},
	}
	noAV1 := ClientCaps{SupportsH264: true}
	if dec := ResolveFailoverWithCaps(av1Cands, nFailed, ed, PolicyBestOverall, false, noAV1); dec.Candidate == nil || dec.Candidate.Mode != ModeLiveTranscode {
		t.Fatalf("AV1 failover without AV1 decode = %+v, want ModeLiveTranscode", dec)
	}
	withAV1 := ClientCaps{SupportsH264: true, SupportsAV1: true}
	if dec := ResolveFailoverWithCaps(av1Cands, nFailed, ed, PolicyBestOverall, false, withAV1); dec.Candidate == nil || dec.Candidate.Mode != ModeDirectPlay {
		t.Fatalf("AV1 failover with AV1 decode = %+v, want ModeDirectPlay", dec)
	}

	// 3. Browse-only remote and offline local/remote candidates are never playable.
	ineligible := []Candidate{
		{MediaID: mid, EditionID: ed.EditionID, DurationMs: ed.DurationMs, NodeID: nFailed, Online: true, AuthorizedPlay: true},
		{MediaID: mid, EditionID: ed.EditionID, DurationMs: ed.DurationMs, NodeID: nBrowseOnly, IsLocal: false, Online: true, AuthorizedPlay: false, Container: "mp4", VideoCodec: "h264"},
		{MediaID: mid, EditionID: ed.EditionID, DurationMs: ed.DurationMs, NodeID: nOffline, IsLocal: true, Online: false, AuthorizedPlay: true, Container: "mp4", VideoCodec: "h264"},
	}
	if dec := ResolveFailoverWithCaps(ineligible, nFailed, ed, PolicyBestOverall, true, NativeMKVClientCaps()); dec.Candidate != nil {
		t.Fatalf("expected nil failover when only browse-only/offline sources remain, got %+v", dec.Candidate)
	}
}

func TestResolveCandidatesPrefersOriginalRoleAndLocal(t *testing.T) {
	mid, _ := identity.MediaIDForCode("standard", "SORA-202")
	ed := identity.NewEditionID()
	nLocal := identity.NewNodeID()
	nPeer := identity.NewNodeID()
	fBackup, fCache, fDeriv, fOrig, fRemoteOrig := identity.NewFileID(), identity.NewFileID(), identity.NewFileID(), identity.NewFileID(), identity.NewFileID()

	raw := []Candidate{
		{MediaID: mid, EditionID: ed, FileID: fRemoteOrig, FileRole: identity.FileRoleOriginal, NodeID: nPeer, IsLocal: false, Online: true, AuthorizedPlay: true, Container: "mp4", VideoCodec: "h264", Height: 1080, RTTMs: 2},
		{MediaID: mid, EditionID: ed, FileID: fCache, FileRole: identity.FileRoleOfflineCache, NodeID: nLocal, IsLocal: true, Online: true, AuthorizedPlay: true, Container: "mp4", VideoCodec: "h264", Height: 1080},
		{MediaID: mid, EditionID: ed, FileID: fBackup, FileRole: identity.FileRoleBackupCopy, NodeID: nLocal, IsLocal: true, Online: true, AuthorizedPlay: true, Container: "mp4", VideoCodec: "h264", Height: 1080},
		{MediaID: mid, EditionID: ed, FileID: fDeriv, FileRole: identity.FileRoleAV1Derivative, NodeID: nLocal, IsLocal: true, Online: true, AuthorizedPlay: true, Container: "mp4", VideoCodec: "h264", Height: 1080},
		{MediaID: mid, EditionID: ed, FileID: fOrig, FileRole: identity.FileRoleOriginal, NodeID: nLocal, IsLocal: true, Online: true, AuthorizedPlay: true, Container: "mp4", VideoCodec: "h264", Height: 1080},
	}

	got := ResolveCandidatesWithCaps(raw, PolicyBestOverall, false, DefaultClientCaps())
	wantOrder := []identity.FileID{fOrig, fDeriv, fBackup, fCache, fRemoteOrig}
	if len(got) != len(wantOrder) {
		t.Fatalf("got %d candidates, want %d", len(got), len(wantOrder))
	}
	for i, want := range wantOrder {
		if got[i].FileID != want {
			t.Fatalf("position %d: got file %s (role=%s, score=%d), want %s", i, got[i].FileID, got[i].FileRole, got[i].Score, want)
		}
	}

	// DefaultClientCaps keeps SupportsMKV=false; NativeMKVClientCaps enables it.
	if DefaultClientCaps().SupportsMKV {
		t.Fatal("expected DefaultClientCaps().SupportsMKV to remain false")
	}
	if !NativeMKVClientCaps().SupportsMKV {
		t.Fatal("expected NativeMKVClientCaps().SupportsMKV to be true")
	}
}
