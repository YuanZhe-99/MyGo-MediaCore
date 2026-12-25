package peer

import (
	"context"
	"encoding/json"
	"fmt"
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
	"github.com/YuanZhe-99/MyGo-Network/peerdisc"
)

// StandaloneRunOptions configures one standalone no_tun easytier-core process.
type StandaloneRunOptions struct {
	Hostname      string
	Socks5Port    uint16
	RPCPort       uint16
	LocalPeerPort uint16
}

type standalonePeerInfo struct {
	Hostname string
	IPv4     string
}

type standaloneSnapshot struct {
	State         string
	VirtualIPv4   string
	VirtualDomain string
	Socks5Addr    string
	PeerCount     int
	Peers         []standalonePeerInfo
	LastError     string
}

type standaloneProcess interface {
	Stop()
	Snapshot() standaloneSnapshot
}

type standaloneRunnerFactory func(
	ctx context.Context,
	prof config.EasyTierProfile,
	secret string,
	localPort uint16,
	onUpdate func(),
) standaloneProcess

type standaloneRunner struct {
	profileID  string
	prof       config.EasyTierProfile
	mygoNodeID string
	localPort  uint16

	mu      sync.Mutex
	proc    standaloneProcess
	cancel  context.CancelFunc
	snap    standaloneSnapshot
	stopped bool
}

func (r *standaloneRunner) needsRestart(prof config.EasyTierProfile, mygoNodeID string, localPort uint16) bool {
	if r.localPort != localPort || r.mygoNodeID != mygoNodeID {
		return true
	}
	if r.prof.Name != prof.Name || r.prof.PublicNetID != prof.PublicNetID {
		return true
	}
	return !slices.Equal(r.prof.Peers, prof.Peers)
}

func (r *standaloneRunner) Snapshot() standaloneSnapshot {
	r.mu.Lock()
	proc := r.proc
	snap := r.snap
	r.mu.Unlock()
	if proc != nil {
		return proc.Snapshot()
	}
	return snap
}

func (r *standaloneRunner) Stop() {
	r.mu.Lock()
	r.stopped = true
	cancel := r.cancel
	proc := r.proc
	r.cancel = nil
	r.proc = nil
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if proc != nil {
		proc.Stop()
	}
}

func (m *NetworkManager) launchStandaloneAsync(prof config.EasyTierProfile, mygoID string, localPort uint16) {
	m.mu.Lock()
	if !m.started || m.closed {
		m.mu.Unlock()
		return
	}
	rctx, rcancel := context.WithCancel(m.runCtx)
	runner := &standaloneRunner{
		profileID:  prof.ID,
		prof:       prof,
		mygoNodeID: mygoID,
		localPort:  localPort,
		cancel:     rcancel,
		snap:       standaloneSnapshot{State: "starting"},
	}
	m.runners[prof.ID] = runner
	factory := m.cfg.standaloneFactory
	serviceName := m.cfg.ServiceName
	m.wg.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.wg.Done()
		var secret string
		if prof.HasSecret && m.cfg.SecretStore != nil {
			if s, err := m.cfg.SecretStore.LoadEasyTierSecret(prof.ID); err == nil {
				secret = s
			}
		}

		if factory != nil {
			proc := factory(rctx, prof, secret, localPort, func() {
				m.notifyStandaloneEndpoints()
				m.notifyChanged()
			})
			runner.mu.Lock()
			if runner.stopped || rctx.Err() != nil {
				runner.mu.Unlock()
				if proc != nil {
					proc.Stop()
				}
				return
			}
			runner.proc = proc
			runner.mu.Unlock()
			m.notifyStandaloneEndpoints()
			m.notifyChanged()
			return
		}

		hostname := peerdisc.FormatMeshHostname(serviceName, mygoID, localPort)
		if hostname == "" {
			hostname = "mygo-node"
		}

		if m.cfg.ffiLib != nil || androidEasyTierFFISupported {
			lib := m.cfg.ffiLib
			var err error
			if lib == nil {
				lib, err = openAndroidEasyTierFFI()
				m.mu.Lock()
				if err != nil {
					m.coreStatus.Installed = false
					m.coreStatus.LastError = storage.RedactLog(err.Error())
				} else {
					m.coreStatus.Installed = true
					m.coreStatus.LastError = ""
				}
				m.mu.Unlock()
			}
			if err != nil {
				runner.mu.Lock()
				runner.snap = standaloneSnapshot{
					State:     "error",
					LastError: storage.RedactLog(err.Error()),
				}
				runner.mu.Unlock()
				m.notifyChanged()
				return
			}
			proc, err := startFFIEasyTierProcess(rctx, lib, m.ffiReg, prof, secret, hostname, localPort, m.cfg.ffiPollInterval, func() {
				m.notifyStandaloneEndpoints()
				m.notifyChanged()
			})
			if err != nil {
				runner.mu.Lock()
				runner.snap = standaloneSnapshot{
					State:     "error",
					LastError: storage.RedactLog(err.Error()),
				}
				runner.mu.Unlock()
				m.notifyChanged()
				return
			}
			runner.mu.Lock()
			if runner.stopped || rctx.Err() != nil {
				runner.mu.Unlock()
				proc.Stop()
				return
			}
			runner.proc = proc
			runner.mu.Unlock()
			m.notifyStandaloneEndpoints()
			m.notifyChanged()
			return
		}

		core, err := m.ensureEasyTierCoreInstalled(rctx)
		if err != nil {
			runner.mu.Lock()
			runner.snap = standaloneSnapshot{
				State:     "error",
				LastError: storage.RedactLog(err.Error()),
			}
			runner.mu.Unlock()
			m.notifyChanged()
			return
		}

		proc, err := startRealEasyTierProcess(rctx, core, prof, secret, hostname, localPort, func() {
			m.notifyStandaloneEndpoints()
			m.notifyChanged()
		})
		if err != nil {
			runner.mu.Lock()
			runner.snap = standaloneSnapshot{
				State:     "error",
				LastError: storage.RedactLog(err.Error()),
			}
			runner.mu.Unlock()
			m.notifyChanged()
			return
		}

		runner.mu.Lock()
		if runner.stopped || rctx.Err() != nil {
			runner.mu.Unlock()
			proc.Stop()
			return
		}
		runner.proc = proc
		runner.mu.Unlock()
		m.notifyStandaloneEndpoints()
		m.notifyChanged()
	}()
}

func (m *NetworkManager) ensureEasyTierCoreInstalled(ctx context.Context) (etcores.InstalledCore, error) {
	asset, ok := etcores.PinnedAsset(runtime.GOOS, runtime.GOARCH)
	if !ok {
		return etcores.InstalledCore{}, etcores.ErrUnsupportedTarget
	}

	m.coreInstallMu.Lock()
	defer m.coreInstallMu.Unlock()

	baseDir := m.cfg.CoresDir
	if strings.TrimSpace(baseDir) == "" {
		dir, err := etcores.SharedDir()
		if err != nil {
			return etcores.InstalledCore{}, err
		}
		baseDir = dir
	}
	if core, ok := etcores.FindInstalled(baseDir, asset.Tag); ok {
		m.mu.Lock()
		m.coreStatus.Installed = true
		m.coreStatus.Downloading = false
		m.coreStatus.LastError = ""
		m.mu.Unlock()
		return core, nil
	}

	m.mu.Lock()
	m.coreStatus.Downloading = true
	m.coreStatus.DownloadedBytes = 0
	m.coreStatus.TotalBytes = asset.Size
	m.coreStatus.LastError = ""
	m.mu.Unlock()
	m.notifyChanged()

	var lastNotify time.Time
	core, err := etcores.EnsureInstalled(ctx, etcores.Options{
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
	return core, err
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

type realEasyTierProcess struct {
	core       etcores.InstalledCore
	rpcAddr    string
	socks5Addr string
	cancel     context.CancelFunc
	onUpdate   func()

	mu   sync.RWMutex
	snap standaloneSnapshot
	wg   sync.WaitGroup
}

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
		snap: standaloneSnapshot{
			State:      "running",
			Socks5Addr: fmt.Sprintf("127.0.0.1:%d", socksPort),
		},
	}

	rp.wg.Add(2)
	go func() {
		defer rp.wg.Done()
		err := cmd.Wait()
		if ctx.Err() != nil {
			return
		}
		rp.mu.Lock()
		rp.snap.State = "error"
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

func (p *realEasyTierProcess) Snapshot() standaloneSnapshot {
	p.mu.RLock()
	defer p.mu.RUnlock()
	cp := p.snap
	cp.Peers = append([]standalonePeerInfo(nil), p.snap.Peers...)
	return cp
}

func (p *realEasyTierProcess) Stop() {
	p.cancel()
	p.wg.Wait()
}

func (p *realEasyTierProcess) pollLoop(ctx context.Context) {
	pollOnce := func() {
		if p.core.CLIBinary == "" {
			return
		}
		selfIP, selfDomain := p.queryNodeInfo(ctx)
		peers := p.queryPeers(ctx)

		p.mu.Lock()
		changed := p.snap.VirtualIPv4 != selfIP || p.snap.VirtualDomain != selfDomain || p.snap.PeerCount != len(peers)
		p.snap.VirtualIPv4 = selfIP
		p.snap.VirtualDomain = selfDomain
		p.snap.Peers = peers
		p.snap.PeerCount = len(peers)
		p.mu.Unlock()

		if changed && p.onUpdate != nil {
			p.onUpdate()
		}
	}

	select {
	case <-ctx.Done():
		return
	case <-time.After(1500 * time.Millisecond):
		pollOnce()
	}

	ticker := time.NewTicker(8 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pollOnce()
		}
	}
}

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
