package core

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/backup"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// CoverOrRemoteCachePath returns the local cover asset path if present, or
// fetches a cover into the current pairing's cache while the view is visible.
func (n *Node) CoverOrRemoteCachePath(ctx context.Context, mediaID identity.MediaID, localAsset string) (string, error) {
	ctx, cancel, ok := n.BackgroundWorkContext(ctx)
	defer cancel()
	if !ok {
		return "", ctx.Err()
	}
	if localAsset != "" {
		if abs, err := n.store.ResolveAssetPath(ctx, localAsset); err == nil {
			if info, stErr := os.Stat(abs); stErr == nil && info.Mode().IsRegular() && ctx.Err() == nil {
				return abs, nil
			}
		}
	}
	if !identity.ValidID(string(mediaID)) {
		return "", errors.New("core: invalid mediaID")
	}
	cacheDir := filepath.Join(n.dir, "cache", "covers")
	nodeIDs, err := n.store.ListPeerNodesForMedia(ctx, mediaID)
	if err != nil {
		return "", err
	}
	// source keeps one pairing generation from lookup through publication.
	type source struct {
		peer    storage.PairedPeer
		session *storage.PeerSession
	}
	var online []source
	for _, nid := range nodeIDs {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if !identity.ValidID(string(nid)) {
			continue
		}
		p, session, err := n.store.BeginPeerSession(ctx, nid)
		if err != nil {
			continue
		}
		defer session.Close()
		if p.CertSHA256 == "" {
			continue
		}
		cached := filepath.Join(cacheDir, coverFileName(p, mediaID))
		if info, err := os.Lstat(cached); err == nil && info.Mode().IsRegular() && info.Size() > 0 && info.Size() <= maxCoverBytes && ctx.Err() == nil {
			if err := session.Apply(ctx, func() error { return n.checkCoverOwner(ctx, p, mediaID) }); err == nil {
				return cached, nil
			}
			continue
		}
		if p.Online {
			online = append(online, source{p, session})
		}
	}
	for _, src := range online {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		path, err := n.fetchPeerCover(ctx, cacheDir, src.peer, src.session, mediaID)
		if !errors.Is(err, os.ErrNotExist) {
			return path, err
		}
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	return "", os.ErrNotExist
}

const maxCoverBytes = 8 << 20

// coverFileName prevents a replacement pairing from inheriting disk hits.
func coverFileName(p storage.PairedPeer, mid identity.MediaID) string {
	owner := sha256.Sum256([]byte(fmt.Sprintf("%s/%s/%d", p.CertSHA256, p.PairedAt.UTC().Format(time.RFC3339Nano), p.GrantedPermVersion)))
	return filepath.Join("by-peer", string(p.NodeID), string(mid), fmt.Sprintf("%x.img", owner[:16]))
}

// sameCoverRoute compares identity and route scope without treating RTT updates as a new path.
func sameCoverRoute(p, q storage.PairedPeer) bool {
	if p.NodeID != q.NodeID || p.MyGoNodeID != q.MyGoNodeID || p.CertSHA256 != q.CertSHA256 || !p.PairedAt.Equal(q.PairedAt) || p.GrantedPermVersion != q.GrantedPermVersion || p.Address != q.Address {
		return false
	}
	if !slices.Equal(p.ManualAddresses, q.ManualAddresses) || !slices.Equal(p.Addresses, q.Addresses) {
		return false
	}
	return slices.EqualFunc(p.RemoteEndpoints, q.RemoteEndpoints, func(a, b storage.PeerEndpoint) bool {
		return a.Addr == b.Addr && a.NetworkID == b.NetworkID && a.Source == b.Source && a.Kind == b.Kind
	})
}

// checkCoverOwner rechecks catalog membership and the pin without computing catalog totals.
func (n *Node) checkCoverOwner(ctx context.Context, p storage.PairedPeer, mid identity.MediaID) error {
	owners, err := n.store.ListPeerNodesForMedia(ctx, mid)
	if err != nil {
		return err
	}
	current, err := n.store.GetPairedPeerByCert(ctx, p.CertSHA256)
	if err != nil {
		return err
	}
	if !slices.Contains(owners, p.NodeID) || !sameCoverRoute(p, current) {
		return context.Canceled
	}
	return ctx.Err()
}

// fetchPeerCover stages the entire response outside the pairing gate. Ownership
// checks and the final atomic rename serialize with revocation.
func (n *Node) fetchPeerCover(ctx context.Context, dir string, p storage.PairedPeer, session *storage.PeerSession, mid identity.MediaID) (string, error) {
	paths := peer.PeerCandidates(p)
	if !p.Online || p.CertSHA256 == "" || len(paths) == 0 {
		return "", os.ErrNotExist
	}
	manager := n.networkManager()
	// A route-aware manager may retire the route after HTTP has delivered headers.
	// Keep the response body and publication bound to that same lifetime.
	var route context.Context
	if manager != nil {
		route = manager.RouteContext()
		if route == nil || route.Err() != nil {
			return "", context.Canceled
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(route, cancel)
		defer stop()
	}
	if err := session.Apply(ctx, func() error { return n.checkCoverOwner(ctx, p, mid) }); err != nil {
		return "", err
	}
	if n.networkManager() != manager || route != nil && route.Err() != nil {
		return "", context.Canceled
	}
	req, err := http.NewRequestWithContext(peer.WithPeerEndpoint(ctx, manager, paths[0]), http.MethodGet, "https://"+paths[0].Addr+"/peer/v1/works/"+string(mid)+"/cover", nil)
	if err != nil {
		return "", os.ErrNotExist
	}
	data, err := readCoverResponse(peer.NewPeerHTTPClient(n.PeerIdentity(), p, manager, 10*time.Second), req)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", os.ErrNotExist
	}
	path := filepath.Join(dir, coverFileName(p, mid))
	err = publishCover(ctx, path, data, func(rename func() error) error {
		return session.Apply(ctx, func() error {
			if err := n.checkCoverOwner(ctx, p, mid); err != nil {
				return err
			}
			if n.networkManager() != manager || route != nil && route.Err() != nil {
				return context.Canceled
			}
			return rename()
		})
	})
	if err != nil {
		return "", err
	}
	return path, nil
}

// readCoverResponse retires all one-shot pools after closing the response body.
func readCoverResponse(cli *http.Client, req *http.Request) ([]byte, error) {
	defer cli.CloseIdleConnections()
	resp, err := cli.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.ContentLength > maxCoverBytes {
		return nil, os.ErrNotExist
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxCoverBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) == 0 || len(data) > maxCoverBytes {
		return nil, os.ErrNotExist
	}
	return data, nil
}

// publishCover gives concurrent writers unique sibling files and removes failed attempts.
func publishCover(ctx context.Context, dst string, data []byte, commit func(func() error) error) (result error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	dir := filepath.Dir(dst)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".cover-*")
	if err != nil {
		return err
	}
	defer func() {
		if result != nil {
			if err := os.Remove(f.Name()); err != nil && !errors.Is(err, os.ErrNotExist) {
				result = errors.Join(result, err)
			}
		}
	}()
	_, err = f.Write(data)
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return commit(func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		return os.Rename(f.Name(), dst)
	})
}

// purgePeerCoverCache deletes all cached remote cover files fetched from
// peerNodeID (both in assets/ and in cache/covers/), plus any legacy
// un-prefixed cache files for the listed mediaIDs when no other peer owns them.
func (n *Node) purgePeerCoverCache(peerNodeID identity.NodeID, mediaIDs []identity.MediaID) {
	if !identity.ValidID(string(peerNodeID)) {
		return
	}
	prefix := "peer-" + string(peerNodeID) + "-"
	cache := filepath.Join(n.dir, "cache", "covers")
	owned := filepath.Join("by-peer", string(peerNodeID))
	root, _ := os.OpenRoot(cache)
	if root != nil {
		defer root.Close()
	}
	dirs := []string{n.store.AssetsDir(), cache}
	if len(mediaIDs) == 0 {
		if root != nil {
			_ = root.RemoveAll(owned)
		}
		for _, dir := range dirs {
			entries, _ := os.ReadDir(dir)
			for _, e := range entries {
				if strings.HasPrefix(e.Name(), prefix) {
					_ = os.Remove(filepath.Join(dir, e.Name()))
				}
			}
		}
		return
	}
	for _, mid := range mediaIDs {
		if !identity.ValidID(string(mid)) {
			continue
		}
		if root != nil {
			_ = root.RemoveAll(filepath.Join(owned, string(mid)))
		}
		other, err := n.store.ListPeerNodesForMedia(context.Background(), mid)
		for _, dir := range dirs {
			_ = os.Remove(filepath.Join(dir, prefix+string(mid)+".img"))
			if err == nil && len(other) == 0 {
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
		applied, err := backup.PushUserdataToPeer(n.peerRequestContext(ctx, p), n.store, n.PeerIdentity(), p)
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
	if len(peer.PeerCandidates(p)) == 0 {
		return peer.ManageTriggerResponse{}, errors.New("core: peer has no address")
	}
	return peer.TriggerRemoteManage(n.peerRequestContext(ctx, p), n.PeerIdentity(), p, req)
}

// FetchPeerSelfPermissions reads grants only for the pairing that started the request.
func (n *Node) FetchPeerSelfPermissions(ctx context.Context, peerNodeID identity.NodeID) (peer.PeerSelfPermissions, error) {
	p, session, err := n.store.BeginPeerSession(ctx, peerNodeID)
	if err != nil {
		return peer.PeerSelfPermissions{}, err
	}
	defer session.Close()
	if len(peer.PeerCandidates(p)) == 0 {
		return peer.PeerSelfPermissions{}, errors.New("core: peer has no address")
	}
	grants, err := peer.FetchPeerSelfPermissions(n.peerRequestContext(ctx, p), n.PeerIdentity(), p)
	if err == nil {
		err = session.Apply(ctx, ctx.Err)
	}
	if err != nil {
		return peer.PeerSelfPermissions{}, err
	}
	return grants, nil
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
