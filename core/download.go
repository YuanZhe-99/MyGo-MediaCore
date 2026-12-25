package core

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/download"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
)

// DownloadService owns the node's transfer UI model, peer routes and background scheduler.
// Notes: initialize transport before accepting peer traffic. Start after credentials and native services are ready.
type DownloadService struct {
	*download.Center
	node      *Node
	mu        sync.Mutex
	started   bool
	replaying map[identity.NodeID]bool
}

// newDownloads installs the authenticated routes and binds all local-only capabilities.
func (n *Node) newDownloads() *DownloadService {
	state := n.dir
	if abs, e := filepath.Abs(state); e == nil {
		state = abs
	}
	offline := filepath.Join(state, "cache", "offline")
	q := n.store.NewDownloadQueue(download.Host{
		StateDir: state, Staging: domain.Hidden("staging"),
		Libraries: func(ctx context.Context, caller string) ([]download.Library, error) {
			all, e := n.store.DownloadLibraries(ctx, caller)
			if e != nil {
				return nil, e
			}
			return slices.DeleteFunc(all, func(d download.Library) bool { return safefs.SamePath(d.Root, offline) }), nil
		},
		Peer: n.downloadPeer, ValidatePath: safefs.ValidateRelPathForOS,
		CopyVerified: func(ctx context.Context, src, dst string) error {
			_, e := safefs.StageCopyNoOverwrite(ctx, src, dst, "")
			return e
		},
		Imported: func(ctx context.Context, lib string, _ []string) error {
			rep, e := n.ScanLibrary(ctx, identity.LibraryID(lib))
			if e != nil {
				return e
			}
			if rep.GuardedRoots > 0 {
				return download.ErrGuarded
			}
			return nil
		},
		Indexed: func(ctx context.Context, task, lib string, paths []string) error {
			return n.store.RecordDownloadFiles(ctx, task, identity.LibraryID(lib), paths)
		},
	})
	q.Register(n.peerSrv.HandleAuthenticated, func(ctx context.Context) string {
		p, ok := peer.CallerFromContext(ctx)
		if !ok {
			return ""
		}
		return string(p.NodeID)
	})
	engine := &download.Engine{Mobile: runtime.GOOS == "android"}
	if exe, e := os.Executable(); e == nil {
		engine.Bundle = filepath.Dir(exe)
	}
	center := download.NewCenter(q, engine)
	center.Indexed = n.store.IndexedDownloads
	center.Devices = func(ctx context.Context) ([]download.Device, error) {
		peers, e := n.store.ListPairedPeers(ctx)
		if e != nil {
			return nil, e
		}
		out := make([]download.Device, 0, len(peers))
		for _, p := range peers {
			out = append(out, download.Device{ID: string(p.NodeID), Name: p.DisplayName, Platform: p.Platform})
		}
		return out, nil
	}
	key := func(endpoint string) string {
		sum := sha256.Sum256([]byte(endpoint))
		return "aria2:" + hex.EncodeToString(sum[:])
	}
	center.SaveSecret = func(endpoint, secret string) error {
		n.mu.RLock()
		store := n.secrets
		n.mu.RUnlock()
		if store == nil {
			return download.ErrEngine
		}
		data := []byte(secret)
		defer clear(data)
		return store.Set(key(endpoint), data)
	}
	engine.Secret = func(endpoint string) (string, error) {
		n.mu.RLock()
		store := n.secrets
		n.mu.RUnlock()
		if store == nil {
			return "", download.ErrEngine
		}
		data, e := store.Get(key(endpoint))
		defer clear(data)
		return string(data), e
	}
	return &DownloadService{Center: center, node: n, replaying: make(map[identity.NodeID]bool)}
}

// downloadPeer reads the current paired address and pin for every request, including retries.
func (n *Node) downloadPeer(ctx context.Context, id string) (download.Remote, error) {
	if !identity.ValidID(id) {
		return download.Remote{}, download.ErrForbidden
	}
	p, e := n.store.GetPairedPeer(ctx, identity.NodeID(id))
	if errors.Is(e, sql.ErrNoRows) {
		return download.Remote{}, download.ErrForbidden
	}
	if e != nil || p.Address == "" || p.CertSHA256 == "" {
		return download.Remote{}, download.ErrOffline
	}
	return download.Remote{Address: p.Address, Client: peer.NewPinnedHTTPClient(n.peerID, p.CertSHA256, 18*time.Second)}, nil
}

// Start attaches the platform once and joins running jobs during Node.Close.
// Inputs: a localized name for device storage and a thread-safe provider of generic notification copy.
func (d *DownloadService) Start(ctx context.Context, localName string, notification func() (string, string)) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.started {
		return nil
	}
	if e := d.node.bgCtx.Err(); e != nil {
		return e
	}
	var closer io.Closer
	if d.Engine.Mobile {
		if localName == "" || notification == nil {
			return download.ErrInvalid
		}
		dir := filepath.Join(d.node.dir, "downloads")
		if e := os.MkdirAll(dir, 0700); e != nil {
			return download.ErrStorage
		}
		if _, found, e := d.node.findOfflineLibrary(ctx, dir); e != nil {
			return e
		} else if !found {
			if _, e = d.node.CreateLibrary(ctx, CreateLibraryInput{Name: localName, Roots: []string{dir}}); e != nil {
				return e
			}
		}
		var e error
		closer, e = d.bindDevice(notification)
		if e != nil {
			return e
		}
	}
	d.started = true
	d.node.runTrackedBg(func(bg context.Context) {
		if closer != nil {
			defer closer.Close()
		}
		if pending, e := d.Queue.Outbox(bg, ""); e == nil {
			for _, p := range pending {
				d.replay(identity.NodeID(p.Peer))
			}
		}
		if e := d.Queue.Run(bg, d.Engine); e != nil && bg.Err() == nil {
			d.mu.Lock()
			d.started = false
			d.mu.Unlock()
			d.node.notify()
		}
	})
	return nil
}

// replay coalesces concurrent discovery and probe events without delaying the peer health check.
func (d *DownloadService) replay(id identity.NodeID) {
	if d == nil || !identity.ValidID(string(id)) {
		return
	}
	d.mu.Lock()
	if d.replaying[id] {
		d.mu.Unlock()
		return
	}
	d.replaying[id] = true
	d.mu.Unlock()
	d.node.runTrackedBg(func(bg context.Context) {
		defer func() { d.mu.Lock(); delete(d.replaying, id); d.mu.Unlock() }()
		ctx, cancel := context.WithTimeout(bg, 45*time.Second)
		defer cancel()
		pending, e := d.Queue.Outbox(ctx, string(id))
		if e != nil || len(pending) == 0 {
			return
		}
		releaseLease := d.node.AcquireNetworkLease("download-delegation")
		defer releaseLease()
		_ = d.Queue.Replay(ctx, string(id))
		d.node.notify()
	})
}

// SetDownloadGrant preserves API compatibility; paired devices always have
// download permission on regular local libraries until revoked.
func (n *Node) SetDownloadGrant(ctx context.Context, peerID identity.NodeID, lib identity.LibraryID, _ bool) error {
	if !identity.ValidID(string(peerID)) || !identity.ValidID(string(lib)) {
		return download.ErrInvalid
	}
	if e := n.store.SetDownloadGrant(ctx, peerID, lib, true); e != nil {
		return e
	}
	n.notify()
	return nil
}
