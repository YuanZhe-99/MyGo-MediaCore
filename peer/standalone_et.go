package peer

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/etcores"
	"github.com/YuanZhe-99/MyGo-Network/netaddr"
	"github.com/YuanZhe-99/MyGo-Network/orchestrator"
)

// StandaloneRunOptions configures one standalone no_tun easytier-core process.
type StandaloneRunOptions struct {
	Hostname      string
	Socks5Port    uint16
	RPCPort       uint16
	LocalPeerPort uint16
}

// standalonePeerInfo records a peer observed on one standalone network.
type standalonePeerInfo struct {
	Hostname string
	IPv4     string
}

// standaloneSnapshot describes the last process readiness and peer observations.
type standaloneSnapshot struct {
	State         string
	VirtualIPv4   string
	VirtualDomain string
	Socks5Addr    string
	PeerCount     int
	Peers         []standalonePeerInfo
	LastError     string
}

// standaloneProcess provides readiness sampling and synchronous teardown.
type standaloneProcess interface {
	Stop()
	Snapshot() standaloneSnapshot
}

// standaloneRunnerFactory injects an alternate process implementation.
type standaloneRunnerFactory func(
	ctx context.Context,
	prof config.EasyTierProfile,
	secret string,
	localPort uint16,
	onUpdate func(),
) standaloneProcess

// standaloneRunner owns a single process and its installation lease until teardown succeeds.
type standaloneRunner struct {
	profileID string
	prof      config.EasyTierProfile
	instance  orchestrator.Instance
	manager   *NetworkManager
	proc      standaloneProcess
	lifetime  context.Context
	cancel    context.CancelFunc
	release   func()
}

// Snapshot returns the process's defensive copy.
func (r *standaloneRunner) Snapshot() standaloneSnapshot { return r.proc.Snapshot() }

// Close retires admission before waiting for child and CLI exit or native retention.
func (r *standaloneRunner) Close() error {
	m := r.manager
	m.mu.Lock()
	if m.runners[r.profileID] == r {
		delete(m.runners, r.profileID)
		if !m.closed {
			m.resetRoutesLocked()
			m.disc.InvalidateOverlay()
		}
	}
	m.mu.Unlock()
	r.cancel()
	if p, ok := r.proc.(*ffiEasyTierProcess); ok {
		return p.Close()
	}
	if r.proc != nil {
		r.proc.Stop()
	}
	if r.release != nil {
		r.release()
	}
	return nil
}

// acquireCore leases a verified installation through the child and CLI lifetime.
func (m *NetworkManager) acquireCore(ctx context.Context) (etcores.InstalledCore, func(), error) {
	asset, ok := etcores.PinnedAsset(runtime.GOOS, runtime.GOARCH)
	if !ok {
		return etcores.InstalledCore{}, nil, etcores.ErrUnsupportedTarget
	}

	m.coreInstallMu.Lock()
	defer m.coreInstallMu.Unlock()

	baseDir := m.cfg.CoresDir
	m.mu.Lock()
	m.coreStatus.Downloading = !m.coreStatus.Installed
	m.coreStatus.DownloadedBytes = 0
	m.coreStatus.TotalBytes = asset.Size
	m.coreStatus.LastError = ""
	m.mu.Unlock()
	m.notifyChanged()

	var lastNotify time.Time
	core, release, err := etcores.AcquireInstalled(ctx, etcores.Options{
		BaseDir: baseDir,
		OnProgress: func(p etcores.Progress) {
			m.mu.Lock()
			m.coreStatus.DownloadedBytes = p.Downloaded
			if p.Total > 0 {
				m.coreStatus.TotalBytes = p.Total
			}
			m.mu.Unlock()
			if time.Since(lastNotify) >= 250*time.Millisecond {
				lastNotify = time.Now()
				m.notifyChanged()
			}
		},
	}, asset)

	m.mu.Lock()
	m.coreStatus.Downloading = false
	if err != nil {
		m.coreStatus.LastError = storage.RedactLog(err.Error())
	} else {
		m.coreStatus.Installed = true
		m.coreStatus.LastError = ""
	}
	m.mu.Unlock()
	m.notifyChanged()
	return core, release, err
}

// BuildStandaloneEasyTierCommand constructs a zero-privilege no_tun
// easytier-core command using an ephemeral loopback SOCKS5 proxy, local RPC
// portal, and --tcp-whitelist forwarding for the node's mTLS listener port.
// Notes: network secrets are passed strictly via ET_NETWORK_SECRET in cmd.Env
// rather than CLI arguments so process listings never expose credentials.
func BuildStandaloneEasyTierCommand(
	ctx context.Context,
	coreBin string,
	prof config.EasyTierProfile,
	secret string,
	opts StandaloneRunOptions,
) *exec.Cmd {
	args := []string{
		"--no-tun",
		"-d",
		"--network-name", strings.TrimSpace(prof.Name),
		"-l", "tcp://0.0.0.0:0",
		"-l", "udp://0.0.0.0:0",
	}
	if h := strings.TrimSpace(opts.Hostname); h != "" {
		args = append(args, "--hostname", h)
	}
	if opts.Socks5Port > 0 {
		args = append(args, "--socks5", strconv.Itoa(int(opts.Socks5Port)))
	}
	if opts.RPCPort > 0 {
		args = append(args, "--rpc-portal", fmt.Sprintf("127.0.0.1:%d", opts.RPCPort))
	}
	if opts.LocalPeerPort > 0 {
		args = append(args, "--tcp-whitelist", strconv.Itoa(int(opts.LocalPeerPort)))
	}
	peers := prof.Peers
	if len(peers) == 0 {
		peers = []string{config.DefaultEasyTierPeer}
	}
	for _, p := range peers {
		if u := strings.TrimSpace(p); u != "" {
			args = append(args, "-p", u)
		}
	}
	cmd := exec.CommandContext(ctx, coreBin, args...)
	env := os.Environ()
	if secret != "" {
		env = append(env, "ET_NETWORK_SECRET="+secret)
	}
	cmd.Env = env
	hideCmdWindow(cmd)
	return cmd
}

// realEasyTierProcess owns a desktop child and all associated CLI work.
type realEasyTierProcess struct {
	core       etcores.InstalledCore
	rpcAddr    string
	socks5Addr string
	cancel     context.CancelFunc
	onUpdate   func()

	mu            sync.RWMutex
	snap          standaloneSnapshot
	wg            sync.WaitGroup
	passive       bool
	policyChanged chan struct{}
	cancelSample  context.CancelFunc
}

// startRealEasyTierProcess starts a child with ephemeral RPC and SOCKS ports.
func startRealEasyTierProcess(
	parent context.Context,
	core etcores.InstalledCore,
	prof config.EasyTierProfile,
	secret, hostname string,
	localPeerPort uint16,
	onUpdate func(),
) (*realEasyTierProcess, error) {
	socksPort, err := allocateLoopbackPort()
	if err != nil {
		return nil, fmt.Errorf("peer: allocate easytier socks5 port: %w", err)
	}
	rpcPort, err := allocateLoopbackPort()
	if err != nil {
		return nil, fmt.Errorf("peer: allocate easytier rpc port: %w", err)
	}

	if rpcPort == socksPort {
		return nil, fmt.Errorf("peer: conflicting loopback ports")
	}
	ctx, cancel := context.WithCancel(parent)
	cmd := BuildStandaloneEasyTierCommand(ctx, core.CoreBinary, prof, secret, StandaloneRunOptions{
		Hostname:      hostname,
		Socks5Port:    socksPort,
		RPCPort:       rpcPort,
		LocalPeerPort: localPeerPort,
	})
	if err := cmd.Start(); err != nil {
		cancel()
		return nil, err
	}

	rp := &realEasyTierProcess{
		core:       core,
		rpcAddr:    fmt.Sprintf("127.0.0.1:%d", rpcPort),
		socks5Addr: fmt.Sprintf("127.0.0.1:%d", socksPort),
		cancel:     cancel,
		onUpdate:   onUpdate,
		snap:       standaloneSnapshot{State: "starting"},
	}

	rp.wg.Add(2)
	go func() {
		defer rp.wg.Done()
		err := cmd.Wait()
		if ctx.Err() != nil {
			return
		}
		cancel()
		rp.mu.Lock()
		rp.snap = standaloneSnapshot{State: "error"}
		if err != nil {
			rp.snap.LastError = storage.RedactLog(err.Error())
		}
		rp.mu.Unlock()
		if rp.onUpdate != nil {
			rp.onUpdate()
		}
	}()

	go func() {
		defer rp.wg.Done()
		rp.pollLoop(ctx)
	}()

	return rp, nil
}

// Snapshot returns a defensive copy of the last readiness sample.
func (p *realEasyTierProcess) Snapshot() standaloneSnapshot {
	p.mu.RLock()
	defer p.mu.RUnlock()
	cp := p.snap
	cp.Peers = append([]standalonePeerInfo(nil), p.snap.Peers...)
	return cp
}

// Stop cancels both the child and CLI work and waits for their exit.
func (p *realEasyTierProcess) Stop() {
	p.cancel()
	p.wg.Wait()
}

// setPassive cancels only observation. The child and its exit watcher keep serving inbound traffic.
func (p *realEasyTierProcess) setPassive(passive bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.passive == passive {
		return
	}
	p.passive = passive
	if p.cancelSample != nil {
		p.cancelSample()
	}
	if p.policyChanged != nil {
		close(p.policyChanged)
		p.policyChanged = nil
	}
}

// pollLoop checks initial readiness even for a passive listener, then sleeps
// until observation resumes. Process exit is monitored independently by Wait.
func (p *realEasyTierProcess) pollLoop(ctx context.Context) {
	failures := 0
	delay := 1500 * time.Millisecond
	for {
		p.mu.Lock()
		if p.policyChanged == nil {
			p.policyChanged = make(chan struct{})
		}
		changedPolicy, passive := p.policyChanged, p.passive
		idle := passive && p.snap.State == "running"
		p.mu.Unlock()
		var due <-chan time.Time
		if !idle {
			due = time.After(delay)
		}
		select {
		case <-ctx.Done():
			return
		case <-changedPolicy:
			delay = 0
			continue
		case <-due:
		}
		p.mu.Lock()
		if p.policyChanged != changedPolicy || ctx.Err() != nil {
			p.mu.Unlock()
			continue
		}
		sample, cancel := context.WithCancel(ctx)
		p.cancelSample = cancel
		p.mu.Unlock()
		ip, domain := p.queryNodeInfo(sample)
		ready := ip != "" && standaloneProxyReady(sample, p.socks5Addr)
		next := standaloneSnapshot{State: "starting"}
		if ready {
			var peers []standalonePeerInfo
			if !passive && sample.Err() == nil {
				peers = p.queryPeers(sample)
			}
			next = standaloneSnapshot{State: "running", VirtualIPv4: ip, VirtualDomain: domain, Socks5Addr: p.socks5Addr, Peers: peers, PeerCount: len(peers)}
		}
		cancel()
		p.mu.Lock()
		p.cancelSample = nil
		if ctx.Err() != nil {
			p.mu.Unlock()
			return
		}
		if p.policyChanged != changedPolicy {
			p.mu.Unlock()
			delay = 0
			continue
		}
		if ready {
			failures = 0
			delay = 8 * time.Second
		} else {
			delay = 1500 * time.Millisecond
			failures++
			if failures >= 5 {
				next.State = "error"
				next.LastError = "standalone readiness timeout"
			}
		}
		changed := snapshotChanged(p.snap, next)
		p.snap = next
		p.mu.Unlock()
		if changed && p.onUpdate != nil {
			p.onUpdate()
		}
		if next.State == "error" {
			return
		}
	}
}

// snapshotChanged compares addresses and names even when the peer count is stable.
func snapshotChanged(a, b standaloneSnapshot) bool {
	return a.State != b.State || a.VirtualIPv4 != b.VirtualIPv4 || a.VirtualDomain != b.VirtualDomain || a.Socks5Addr != b.Socks5Addr || a.LastError != b.LastError || !slices.Equal(a.Peers, b.Peers)
}

// standaloneProxyReady requires a SOCKS5 no-auth negotiation on the allocated loopback socket.
func standaloneProxyReady(ctx context.Context, addr string) bool {
	c, err := (&net.Dialer{Timeout: 500 * time.Millisecond}).DialContext(ctx, "tcp", addr)
	if err != nil {
		return false
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(500 * time.Millisecond))
	if _, err = c.Write([]byte{5, 1, 0}); err != nil {
		return false
	}
	var reply [2]byte
	_, err = io.ReadFull(c, reply[:])
	return err == nil && reply == [2]byte{5, 0}
}

// queryNodeInfo reads the current RPC identity through the leased CLI.
func (p *realEasyTierProcess) queryNodeInfo(ctx context.Context) (string, string) {
	cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(cctx, p.core.CLIBinary, "-p", p.rpcAddr, "-o", "json", "node")
	hideCmdWindow(cmd)
	out, err := cmd.Output()
	if err != nil || len(out) == 0 {
		return "", ""
	}
	var raw map[string]any
	if json.Unmarshal(out, &raw) != nil {
		return "", ""
	}
	return parseEasyTierNodeInfo(raw)
}

// parseEasyTierNodeInfo extracts a usable address and the configured DNS zone.
func parseEasyTierNodeInfo(raw map[string]any) (string, string) {
	var selfIP string
	if v, ok := raw["ipv4_addr"].(string); ok {
		ipPart := strings.TrimSpace(v)
		if slash := strings.IndexByte(ipPart, '/'); slash >= 0 {
			ipPart = ipPart[:slash]
		}
		if ip := net.ParseIP(ipPart); ip != nil {
			if v4 := ip.To4(); v4 != nil && !v4.IsLoopback() && !storage.IsInvalidProxyOrReservedIP(v4) {
				selfIP = v4.String()
			}
		}
	}
	var selfDomain string
	if h, ok := raw["hostname"].(string); ok {
		label := sanitizeStandaloneHostname(h)
		if label != "" {
			zone := "et.net"
			if z, ok := raw["tld_dns_zone"].(string); ok {
				z = strings.ToLower(strings.Trim(strings.TrimSpace(z), "."))
				if z != "" && strings.Contains(z, ".") {
					zone = z
				}
			}
			cand := label + "." + zone
			if !storage.IsBareOverlayZone(cand) {
				selfDomain = cand
			}
		}
	}
	return selfIP, selfDomain
}

// sanitizeStandaloneHostname normalizes a mesh hostname label.
func sanitizeStandaloneHostname(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	if s == "" {
		return ""
	}
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' {
			b.WriteRune(r)
		} else if r == '_' || r == ' ' {
			b.WriteByte('-')
		}
	}
	return strings.Trim(b.String(), "-")
}

// queryPeers collects usable IPv4 peer routes through the leased CLI.
func (p *realEasyTierProcess) queryPeers(ctx context.Context) []standalonePeerInfo {
	cctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(cctx, p.core.CLIBinary, "-p", p.rpcAddr, "-o", "json", "peer")
	hideCmdWindow(cmd)
	out, err := cmd.Output()
	if err != nil || len(out) == 0 {
		return nil
	}
	var rows []map[string]any
	if json.Unmarshal(out, &rows) != nil {
		return nil
	}
	var peers []standalonePeerInfo
	for _, r := range rows {
		rawIP, _ := r["ipv4"].(string)
		if rawIP == "" {
			rawIP, _ = r["ipv4_addr"].(string)
		}
		if slash := strings.IndexByte(rawIP, '/'); slash >= 0 {
			rawIP = rawIP[:slash]
		}
		ip := net.ParseIP(strings.TrimSpace(rawIP))
		if ip == nil || ip.IsLoopback() || netaddr.IsInvalidProxyOrReservedIP(ip) {
			continue
		}
		v4 := ip.To4()
		if v4 == nil {
			continue
		}
		host, _ := r["hostname"].(string)
		peers = append(peers, standalonePeerInfo{
			Hostname: strings.TrimSpace(host),
			IPv4:     v4.String(),
		})
	}
	return peers
}

// allocateLoopbackPort selects an ephemeral port for a local service.
func allocateLoopbackPort() (uint16, error) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer ln.Close()
	_, portStr, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil || n == 0 {
		return 0, fmt.Errorf("invalid ephemeral port %q", portStr)
	}
	return uint16(n), nil
}
