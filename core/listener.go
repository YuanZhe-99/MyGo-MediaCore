package core

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-Network/endpoints"
)

// RemoteAccessError gives a path-free status for the latest listener transition.
func (n *Node) RemoteAccessError() string { n.mu.RLock(); defer n.mu.RUnlock(); return n.listenerError }

// SetRemoteAccess serializes binding, persistence, publication and withdrawal.
// The request controls admission only. The node owns the lifetime of the responder.
func (n *Node) SetRemoteAccess(ctx context.Context, enabled bool, listenAddr string) error {
	err := n.configureListener(ctx, enabled, listenAddr)
	if n.bgCtx.Err() == nil {
		n.notify()
	}
	return err
}

// configureListener retains the last working listener on bind or configuration failure.
func (n *Node) configureListener(ctx context.Context, enabled bool, requested string) error {
	n.listenerMu.Lock()
	defer n.listenerMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := n.bgCtx.Err(); err != nil {
		return err
	}
	stage := "bind"
	defer func() { n.mu.Lock(); n.listenerError = stage; n.mu.Unlock() }()
	cfg := n.Config()
	addr := strings.TrimSpace(requested)
	if addr == "" {
		addr = cfg.PeerListenAddr
		if config.IsLegacyDefaultPeerListenAddr(addr) {
			addr = config.DefaultPeerListenAddr
		}
	}
	var reserved net.Listener
	if enabled && (!n.peerSrv.Running() || addr != cfg.PeerListenAddr) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return err
		}
		preferred, err := strconv.Atoi(port)
		if err != nil {
			return errors.New("core: invalid peer port")
		}
		ln, bound, err := endpoints.ListenStoredTCP(host, preferred, nil, nil)
		if err != nil {
			return err
		}
		reserved = ln
		addr = net.JoinHostPort(host, strconv.Itoa(int(bound)))
		defer func() {
			if reserved != nil {
				_ = reserved.Close()
			}
		}()
	}
	stage = "persist"
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := n.bgCtx.Err(); err != nil {
		return err
	}
	n.mu.Lock()
	next := n.cfg
	if next.PeerListenAddr != addr || next.RemoteAccessEnabled != enabled {
		next.PeerListenAddr, next.RemoteAccessEnabled = addr, enabled
		if err := config.Save(n.dir, next); err != nil {
			n.mu.Unlock()
			return err
		}
		n.cfg = next
	}
	n.mu.Unlock()
	stage = ""
	if !enabled {
		wasRunning := n.peerSrv.Running()
		n.peerSrv.InvalidateInvite()
		n.discovery.Stop()
		stop, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		err := n.peerSrv.Stop(stop)
		n.notifyNetworkListenerChanged()
		if wasRunning {
			n.epSyncMu.Lock()
			n.epWithdraw = true
			n.epAnnouncedDig = ""
			n.epSyncMu.Unlock()
			n.announceEndpointsAsync()
		}
		if err != nil {
			stage = "stop"
		}
		return err
	}
	changed := reserved != nil
	if changed {
		n.peerSrv.ReplaceListener(reserved)
		reserved = nil
	}
	err := n.discovery.Start(n.bgCtx)
	if err != nil {
		stage = "discovery"
		n.discovery.Stop()
	}
	if changed {
		n.notifyNetworkListenerChanged()
		n.epSyncMu.Lock()
		withdrawn := n.epWithdraw
		n.epWithdraw = false
		n.epAnnouncedDig = ""
		n.epSyncMu.Unlock()
		if withdrawn || n.networkManager() != nil {
			n.announceEndpointsAsync()
		}
	}
	return err
}
