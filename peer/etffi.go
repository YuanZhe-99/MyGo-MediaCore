package peer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-Network/netaddr"
)

const (
	easyTierFFILibName        = "libeasytier_ffi.so"
	defaultFFIPollInitialWait = 500 * time.Millisecond
	defaultFFIPollInterval    = 4 * time.Second
)

var errEasyTierFFINotLoaded = errors.New("peer: EasyTier FFI library not loaded")

// easyTierFFILib abstracts libeasytier_ffi.so (EasyTier v2.7.2 C ABI) so
// Android runs standalone no_tun EasyTier networks in-process while unit tests
// exercise full lifecycle, TOML generation, Collect JSON decoding, and
// arbitrator delegation on every OS.
type easyTierFFILib interface {
	Parse(tomlDoc string) error
	Run(tomlDoc string) error
	Retain(names ...string) error
	Collect() (map[string]string, error)
}

type ffiInstanceRegistry struct {
	mu     sync.Mutex
	active map[string]bool
}

func newFFIInstanceRegistry() *ffiInstanceRegistry {
	return &ffiInstanceRegistry{active: map[string]bool{}}
}

// defaultFFIRegistry serializes process-wide calls to the real libeasytier_ffi.so
// shared library on Android across all concurrent standalone EasyTier profiles.
var defaultFFIRegistry = newFFIInstanceRegistry()

func easyTierFFIInstanceName(profileID string) string {
	clean := sanitizeStandaloneHostname(profileID)
	if clean == "" {
		return "mygo-et-default"
	}
	return "mygo-et-" + clean
}

// tomlQuote formats s as a strict RFC TOML basic string literal.
func tomlQuote(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\b':
			b.WriteString(`\b`)
		case '\t':
			b.WriteString(`\t`)
		case '\n':
			b.WriteString(`\n`)
		case '\f':
			b.WriteString(`\f`)
		case '\r':
			b.WriteString(`\r`)
		default:
			if r < 0x20 || r == 0x7f {
				fmt.Fprintf(&b, `\u%04x`, r)
			} else {
				b.WriteRune(r)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}

// BuildStandaloneEasyTierTOML constructs a zero-TUN in-process EasyTier v2.7.2
// TOML document for libeasytier_ffi.so with dhcp, loopback socks5_proxy for
// outbound mTLS dialing, tcp_whitelist for inbound mTLS forwarding, and
// [flags] no_tun = true / use_smoltcp = true / accept_dns = false.
// Notes: the returned document contains the write-only network_secret in memory
// and must never be logged, written to disk, or included in diagnostics.
func BuildStandaloneEasyTierTOML(
	instanceName string,
	prof config.EasyTierProfile,
	secret string,
	opts StandaloneRunOptions,
) string {
	inst := strings.TrimSpace(instanceName)
	if inst == "" {
		inst = easyTierFFIInstanceName(prof.ID)
	}
	host := strings.TrimSpace(opts.Hostname)
	if host == "" {
		host = "mygo-node"
	}

	var b strings.Builder
	fmt.Fprintf(&b, "instance_name = %s\n", tomlQuote(inst))
	fmt.Fprintf(&b, "hostname = %s\n", tomlQuote(host))
	b.WriteString("dhcp = true\n")
	b.WriteString("listeners = [\"tcp://0.0.0.0:0\", \"udp://0.0.0.0:0\"]\n")
	if opts.Socks5Port > 0 {
		fmt.Fprintf(&b, "socks5_proxy = %s\n", tomlQuote(fmt.Sprintf("socks5://127.0.0.1:%d", opts.Socks5Port)))
	}
	if opts.LocalPeerPort > 0 {
		fmt.Fprintf(&b, "tcp_whitelist = [%s]\n", tomlQuote(strconv.Itoa(int(opts.LocalPeerPort))))
	} else {
		b.WriteString("tcp_whitelist = []\n")
	}
	b.WriteString("\n[network_identity]\n")
	fmt.Fprintf(&b, "network_name = %s\n", tomlQuote(strings.TrimSpace(prof.Name)))
	fmt.Fprintf(&b, "network_secret = %s\n", tomlQuote(secret))

	peers := prof.Peers
	if len(peers) == 0 {
		peers = []string{config.DefaultEasyTierPeer}
	}
	for _, rawPeer := range peers {
		u := strings.TrimSpace(rawPeer)
		if u == "" {
			continue
		}
		b.WriteString("\n[[peer]]\n")
		fmt.Fprintf(&b, "uri = %s\n", tomlQuote(u))
	}

	b.WriteString("\n[flags]\n")
	b.WriteString("no_tun = true\n")
	b.WriteString("use_smoltcp = true\n")
	b.WriteString("accept_dns = false\n")
	return b.String()
}

type ffiIPAddr struct {
	Addr uint32 `json:"addr"`
}

func (a ffiIPAddr) toIPv4() net.IP {
	if a.Addr == 0 {
		return nil
	}
	return net.IPv4(byte(a.Addr>>24), byte(a.Addr>>16), byte(a.Addr>>8), byte(a.Addr))
}

type ffiIPCIDR struct {
	Address       ffiIPAddr `json:"address"`
	NetworkLength int       `json:"network_length"`
}

type ffiFeatureFlag struct {
	IsPublicServer     bool   `json:"is_public_server"`
	OverlayOwnerPeerID uint32 `json:"overlay_owner_peer_id"`
}

type ffiRunningInfo struct {
	MyNodeInfo *struct {
		VirtualIPv4 *ffiIPCIDR `json:"virtual_ipv4"`
		Hostname    string     `json:"hostname"`
		Version     string     `json:"version"`
		PeerID      uint32     `json:"peer_id"`
	} `json:"my_node_info"`
	PeerRoutePairs []struct {
		Route struct {
			PeerID      uint32          `json:"peer_id"`
			IPv4Addr    *ffiIPCIDR      `json:"ipv4_addr"`
			Hostname    string          `json:"hostname"`
			FeatureFlag *ffiFeatureFlag `json:"feature_flag"`
		} `json:"route"`
	} `json:"peer_route_pairs"`
	Running  bool    `json:"running"`
	ErrorMsg *string `json:"error_msg"`
}

func parseEasyTierFFIInfo(rawJSON string) (selfIP, selfDomain string, peers []standalonePeerInfo, running bool, errMsg string, ok bool) {
	var info ffiRunningInfo
	if err := json.Unmarshal([]byte(rawJSON), &info); err != nil {
		return "", "", nil, false, "", false
	}
	running = info.Running
	if info.ErrorMsg != nil {
		errMsg = strings.TrimSpace(*info.ErrorMsg)
	}
	if info.MyNodeInfo != nil {
		if info.MyNodeInfo.VirtualIPv4 != nil {
			if ip := info.MyNodeInfo.VirtualIPv4.Address.toIPv4(); ip != nil && !ip.IsLoopback() && !storage.IsInvalidProxyOrReservedIP(ip) {
				selfIP = ip.String()
			}
		}
		if label := sanitizeStandaloneHostname(info.MyNodeInfo.Hostname); label != "" {
			cand := label + ".et.net"
			if !storage.IsBareOverlayZone(cand) {
				selfDomain = cand
			}
		}
	}
	seenPeer := map[string]bool{}
	for _, pair := range info.PeerRoutePairs {
		r := pair.Route
		if r.FeatureFlag != nil && (r.FeatureFlag.IsPublicServer || r.FeatureFlag.OverlayOwnerPeerID != 0) {
			continue
		}
		if r.IPv4Addr == nil {
			continue
		}
		ip := r.IPv4Addr.Address.toIPv4()
		if ip == nil || ip.IsLoopback() || netaddr.IsInvalidProxyOrReservedIP(ip) {
			continue
		}
		ipStr := ip.String()
		if ipStr == selfIP || seenPeer[ipStr] {
			continue
		}
		seenPeer[ipStr] = true
		peers = append(peers, standalonePeerInfo{
			Hostname: strings.TrimSpace(r.Hostname),
			IPv4:     ipStr,
		})
	}
	return selfIP, selfDomain, peers, running, errMsg, true
}

type ffiEasyTierProcess struct {
	lib          easyTierFFILib
	reg          *ffiInstanceRegistry
	instanceName string
	socks5Addr   string
	pollInterval time.Duration
	cancel       context.CancelFunc
	onUpdate     func()

	mu      sync.RWMutex
	snap    standaloneSnapshot
	stopped bool
	wg      sync.WaitGroup
}

func startFFIEasyTierProcess(
	parent context.Context,
	lib easyTierFFILib,
	reg *ffiInstanceRegistry,
	prof config.EasyTierProfile,
	secret, hostname string,
	localPeerPort uint16,
	pollInterval time.Duration,
	onUpdate func(),
) (*ffiEasyTierProcess, error) {
	if lib == nil {
		return nil, errEasyTierFFINotLoaded
	}
	if reg == nil {
		reg = defaultFFIRegistry
	}
	socksPort, err := allocateLoopbackPort()
	if err != nil {
		return nil, fmt.Errorf("peer: allocate easytier ffi socks5 port: %w", err)
	}
	instanceName := easyTierFFIInstanceName(prof.ID)
	doc := BuildStandaloneEasyTierTOML(instanceName, prof, secret, StandaloneRunOptions{
		Hostname:      hostname,
		Socks5Port:    socksPort,
		LocalPeerPort: localPeerPort,
	})

	reg.mu.Lock()
	if err := lib.Parse(doc); err != nil {
		reg.mu.Unlock()
		return nil, fmt.Errorf("peer: invalid easytier config: %s", storage.RedactLog(err.Error()))
	}
	if err := lib.Run(doc); err != nil {
		reg.mu.Unlock()
		return nil, fmt.Errorf("peer: start easytier ffi: %s", storage.RedactLog(err.Error()))
	}
	reg.active[instanceName] = true
	reg.mu.Unlock()

	ctx, cancel := context.WithCancel(parent)
	if pollInterval <= 0 {
		pollInterval = defaultFFIPollInterval
	}
	socksAddr := fmt.Sprintf("127.0.0.1:%d", socksPort)
	fp := &ffiEasyTierProcess{
		lib:          lib,
		reg:          reg,
		instanceName: instanceName,
		socks5Addr:   socksAddr,
		pollInterval: pollInterval,
		cancel:       cancel,
		onUpdate:     onUpdate,
		snap: standaloneSnapshot{
			State:      "running",
			Socks5Addr: socksAddr,
		},
	}

	fp.wg.Add(1)
	go func() {
		defer fp.wg.Done()
		fp.pollLoop(ctx)
	}()
	return fp, nil
}

func (p *ffiEasyTierProcess) Snapshot() standaloneSnapshot {
	p.mu.RLock()
	defer p.mu.RUnlock()
	cp := p.snap
	cp.Peers = append([]standalonePeerInfo(nil), p.snap.Peers...)
	return cp
}

func (p *ffiEasyTierProcess) Stop() {
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	p.stopped = true
	p.mu.Unlock()

	p.cancel()
	p.wg.Wait()

	p.reg.mu.Lock()
	delete(p.reg.active, p.instanceName)
	keep := make([]string, 0, len(p.reg.active))
	for name := range p.reg.active {
		keep = append(keep, name)
	}
	sort.Strings(keep)
	_ = p.lib.Retain(keep...)
	p.reg.mu.Unlock()
}

func (p *ffiEasyTierProcess) pollLoop(ctx context.Context) {
	pollOnce := func() {
		p.reg.mu.Lock()
		infos, err := p.lib.Collect()
		p.reg.mu.Unlock()
		if err != nil {
			return
		}
		raw, exists := infos[p.instanceName]
		if !exists {
			return
		}
		selfIP, selfDomain, peers, running, errMsg, ok := parseEasyTierFFIInfo(raw)
		if !ok {
			return
		}

		nextState := "running"
		nextErr := ""
		if !running && errMsg != "" {
			nextState = "error"
			nextErr = storage.RedactLog(errMsg)
		}

		p.mu.Lock()
		changed := p.snap.State != nextState ||
			p.snap.LastError != nextErr ||
			p.snap.VirtualIPv4 != selfIP ||
			p.snap.VirtualDomain != selfDomain ||
			p.snap.PeerCount != len(peers)
		p.snap.State = nextState
		p.snap.LastError = nextErr
		p.snap.VirtualIPv4 = selfIP
		p.snap.VirtualDomain = selfDomain
		p.snap.Peers = peers
		p.snap.PeerCount = len(peers)
		p.mu.Unlock()

		if changed && p.onUpdate != nil {
			p.onUpdate()
		}
	}

	initWait := defaultFFIPollInitialWait
	if p.pollInterval < initWait {
		initWait = p.pollInterval
	}
	select {
	case <-ctx.Done():
		return
	case <-time.After(initWait):
		pollOnce()
	}

	ticker := time.NewTicker(p.pollInterval)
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
