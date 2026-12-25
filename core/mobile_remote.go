package core

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/backup"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
)

// CoverOrRemoteCachePath returns the local cover asset path if present, or
// fetches and caches the cover from an online authorized paired PC node into
// <dataDir>/cache/covers/peer-<nodeID>-<mediaID>.img so revoking a peer or
// withdrawing library access purges every cached cover reliably.
func (n *Node) CoverOrRemoteCachePath(ctx context.Context, mediaID identity.MediaID, localAsset string) (string, error) {
	if localAsset != "" {
		if abs, err := n.CoverAssetPath(localAsset); err == nil {
			if _, stErr := os.Stat(abs); stErr == nil {
				return abs, nil
			}
		}
	}
	if !identity.ValidID(string(mediaID)) {
		return "", errors.New("core: invalid mediaID")
	}
	cacheDir := filepath.Join(n.dir, "cache", "covers")
	nodeIDs, err := n.store.ListPeerNodesForMedia(ctx, mediaID)
	if err != nil || len(nodeIDs) == 0 {
		return "", os.ErrNotExist
	}
	// Check peer-scoped cache first.
	for _, nid := range nodeIDs {
		cached := filepath.Join(cacheDir, "peer-"+string(nid)+"-"+string(mediaID)+".img")
		if info, err := os.Stat(cached); err == nil && info.Size() > 0 {
			return cached, nil
		}
	}
	for _, nid := range nodeIDs {
		p, err := n.store.GetPairedPeer(ctx, nid)
		if err != nil || !p.Online || p.Address == "" {
			continue
		}
		cli := peer.NewPinnedHTTPClient(n.peerID, p.CertSHA256, 10*time.Second)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+p.Address+"/peer/v1/works/"+string(mediaID)+"/cover", nil)
		if err != nil {
			continue
		}
		resp, err := cli.Do(req)
		if err != nil {
			continue
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			continue
		}
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
		resp.Body.Close()
		if readErr != nil || len(data) == 0 {
			continue
		}
		if err := os.MkdirAll(cacheDir, 0o700); err != nil {
			return "", err
		}
		cached := filepath.Join(cacheDir, "peer-"+string(nid)+"-"+string(mediaID)+".img")
		tmp := cached + ".tmp"
		if err := os.WriteFile(tmp, data, 0o600); err == nil {
			_ = os.Rename(tmp, cached)
			return cached, nil
		}
	}
	return "", os.ErrNotExist
}

// purgePeerCoverCache deletes all cached remote cover files fetched from
// peerNodeID (both in assets/ and in cache/covers/), plus any legacy
// un-prefixed cache files for the listed mediaIDs when no other peer owns them.
func (n *Node) purgePeerCoverCache(peerNodeID identity.NodeID, mediaIDs []identity.MediaID) {
	prefix := "peer-" + string(peerNodeID) + "-"
	dirs := []string{n.store.AssetsDir(), filepath.Join(n.dir, "cache", "covers")}
	for _, dir := range dirs {
		if len(mediaIDs) == 0 {
			if entries, err := os.ReadDir(dir); err == nil {
				for _, e := range entries {
					if strings.HasPrefix(e.Name(), prefix) {
						_ = os.Remove(filepath.Join(dir, e.Name()))
					}
				}
			}
			continue
		}
		for _, mid := range mediaIDs {
			_ = os.Remove(filepath.Join(dir, prefix+string(mid)+".img"))
			if other, err := n.store.ListPeerNodesForMedia(context.Background(), mid); err == nil && len(other) == 0 {
				_ = os.Remove(filepath.Join(dir, string(mid)+".img"))
			}
		}
	}
}

// PushUserdataAllPeers pushes local userdata_oplog operations (favorites,
// ratings, per-edition playback progress) to every online paired node.
func (n *Node) PushUserdataAllPeers(ctx context.Context) (int, error) {
	peers, err := n.store.ListPairedPeers(ctx)
	if err != nil {
		return 0, err
	}
	total := 0
	for _, p := range peers {
		if !p.Online || len(p.EffectiveAddresses()) == 0 {
			continue
		}
		applied, err := backup.PushUserdataToPeer(ctx, n.store, n.peerID, p)
		if err != nil {
			continue
		}
		total += applied
	}
	return total, nil
}

// TriggerRemoteManage sends an authorized management action ("fetch",
// "organize", "backup", "av1") to peerNodeID over pinned mutual TLS 1.3.
func (n *Node) TriggerRemoteManage(ctx context.Context, peerNodeID identity.NodeID, req peer.ManageTriggerRequest) (peer.ManageTriggerResponse, error) {
	p, err := n.store.GetPairedPeer(ctx, peerNodeID)
	if err != nil {
		return peer.ManageTriggerResponse{}, err
	}
	if p.Address == "" {
		return peer.ManageTriggerResponse{}, errors.New("core: peer has no address")
	}
	return peer.TriggerRemoteManage(ctx, n.peerID, p, req)
}

// FetchPeerSelfPermissions returns the local node's effective permissions on peerNodeID.
func (n *Node) FetchPeerSelfPermissions(ctx context.Context, peerNodeID identity.NodeID) (peer.PeerSelfPermissions, error) {
	p, err := n.store.GetPairedPeer(ctx, peerNodeID)
	if err != nil {
		return peer.PeerSelfPermissions{}, err
	}
	if p.Address == "" {
		return peer.PeerSelfPermissions{}, errors.New("core: peer has no address")
	}
	return peer.FetchPeerSelfPermissions(ctx, n.peerID, p)
}

func (n *Node) handleInboundManageTrigger(ctx context.Context, req peer.ManageTriggerRequest) (string, error) {
	caller, ok := peer.CallerFromContext(ctx)
	if !ok {
		return "", peer.ErrManageForbidden
	}
	if req.LibraryID == "" {
		return "", peer.ErrManageForbidden
	}
	perm, err := n.store.GetPeerLibraryPermission(ctx, caller.NodeID, req.LibraryID)
	if err != nil {
		return "", peer.ErrManageForbidden
	}

	switch req.Action {
	case "fetch":
		if !perm.CanEdit {
			return "", peer.ErrManageForbidden
		}
		mode := req.Mode
		if mode == "" {
			mode = "fill_missing"
		}
		if req.MediaID != "" {
			res, err := n.RunFetchWork(ctx, req.LibraryID, req.MediaID, mode)
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("Fetch work completed (%d updated)", res.UpdatedWorks), nil
		}
		res, err := n.RunFetchMissing(ctx, req.LibraryID, mode)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("Fetch completed for library (%d processed, %d updated)", res.ProcessedWorks, res.UpdatedWorks), nil

	case "organize":
		if !perm.CanEdit {
			return "", peer.ErrManageForbidden
		}
		plan, err := n.PlanLibraryOrganize(ctx, req.LibraryID, "")
		if err != nil {
			return "", err
		}
		if req.MediaID != "" {
			filtered := plan.Items[:0]
			ready := 0
			for _, it := range plan.Items {
				if it.MediaID == req.MediaID {
					filtered = append(filtered, it)
					if it.Status == "ready" {
						ready++
					}
				}
			}
			return fmt.Sprintf("Organize Dry Run ready for work (%d items)", ready), nil
		}
		return fmt.Sprintf("Organize Dry Run ready (%d items)", plan.ReadyCount), nil

	case "backup":
		if !perm.CanBackup {
			return "", peer.ErrManageForbidden
		}
		rules, err := n.ListBackupRules(ctx)
		if err != nil {
			return "", err
		}
		var chosen []string
		for _, rl := range rules {
			if rl.LibraryID != req.LibraryID {
				continue
			}
			if req.RuleID != "" {
				if rl.RuleID == req.RuleID {
					chosen = append(chosen, rl.RuleID)
					break
				}
				continue
			}
			if rl.Enabled {
				chosen = append(chosen, rl.RuleID)
			}
		}
		if len(chosen) == 0 {
			if req.RuleID != "" {
				return "", peer.ErrManageForbidden
			}
			return "No enabled backup rules for this library", nil
		}
		total := 0
		for _, rid := range chosen {
			cnt, err := n.RunBackupRule(ctx, rid)
			if err != nil {
				return "", err
			}
			total += cnt
		}
		return fmt.Sprintf("Backup verified %d item(s)", total), nil

	case "av1":
		if !perm.CanAV1 {
			return "", peer.ErrManageForbidden
		}
		if req.MediaID != "" {
			jobs, err := n.OptimizeWorkEligible(ctx, req.LibraryID, req.MediaID, 1)
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("AV1 optimizer processed %d job(s) for work", len(jobs)), nil
		}
		jobs, err := n.OptimizeLibraryEligible(ctx, req.LibraryID, 1)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("AV1 optimizer processed %d job(s)", len(jobs)), nil

	default:
		return "", fmt.Errorf("unsupported remote action %q", req.Action)
	}
}
