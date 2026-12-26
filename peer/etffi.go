package peer

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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

// ffiInstanceRegistry serializes the process-wide native retain set.
type ffiInstanceRegistry struct {
	mu     sync.Mutex
	active map[string]*ffiEasyTierProcess
}

// newFFIInstanceRegistry creates an empty library ownership table.
func newFFIInstanceRegistry() *ffiInstanceRegistry {
	return &ffiInstanceRegistry{active: map[string]*ffiEasyTierProcess{}}
}

// defaultFFIRegistry serializes process-wide calls to the real libeasytier_ffi.so
// shared library on Android across all concurrent standalone EasyTier profiles.
var defaultFFIRegistry = newFFIInstanceRegistry()

var ffiManagerSequence atomic.Uint64

// ffiInstanceName namespaces exact profile identifiers by manager lifetime.
func (m *NetworkManager) ffiInstanceName(id string) string {
	return easyTierFFIInstanceName(strconv.FormatUint(m.ffiOwner, 10) + "/" + id)
}

// easyTierFFIInstanceName encodes the original identifier without hostname normalization.
func easyTierFFIInstanceName(profileID string) string {
	return fmt.Sprintf("mygo-et-%x", sha256.Sum256([]byte(profileID)))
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

// ffiIPAddr decodes the native numeric IPv4 representation.
type ffiIPAddr struct {
	Addr uint32 `json:"addr"`
}

// toIPv4 converts a nonzero native address to network byte order.
func (a ffiIPAddr) toIPv4() net.IP {
	if a.Addr == 0 {
		return nil
	}
	return net.IPv4(byte(a.Addr>>24), byte(a.Addr>>16), byte(a.Addr>>8), byte(a.Addr))
}

// ffiIPCIDR represents an address and prefix from the native snapshot.
type ffiIPCIDR struct {
	Address       ffiIPAddr `json:"address"`
	NetworkLength int       `json:"network_length"`
}

// ffiFeatureFlag identifies routes that must not be advertised as peers.
type ffiFeatureFlag struct {
	IsPublicServer     bool   `json:"is_public_server"`
	OverlayOwnerPeerID uint32 `json:"overlay_owner_peer_id"`
}

// ffiRunningInfo selects the relevant fields of a native instance report.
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

// parseEasyTierFFIInfo validates addresses and filters non-peer routes.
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

// ffiEasyTierProcess owns one native registration and its observation loop.
type ffiEasyTierProcess struct {
	lib          easyTierFFILib
	reg          *ffiInstanceRegistry
	instanceName string
	socks5Addr   string
	pollInterval time.Duration
	cancel       context.CancelFunc
	onUpdate     func()

	mu   sync.RWMutex
	snap standaloneSnapshot

	wg sync.WaitGroup
}

// startFFIEasyTierProcess reserves a native name until a successful retention check.
func startFFIEasyTierProcess(
	parent context.Context,
	lib easyTierFFILib,
	reg *ffiInstanceRegistry,
	instanceName string,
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
	doc := BuildStandaloneEasyTierTOML(instanceName, prof, secret, StandaloneRunOptions{
		Hostname:      hostname,
		Socks5Port:    socksPort,
		LocalPeerPort: localPeerPort,
	})

	reg.mu.Lock()
	if parent.Err() != nil {
		reg.mu.Unlock()
		return nil, parent.Err()
	}
	if reg.active[instanceName] != nil {
		reg.mu.Unlock()
		return nil, errors.New("peer: native instance still owned")
	}
	if err := lib.Parse(doc); err != nil {
		reg.mu.Unlock()
		return nil, errors.New("peer: invalid easytier config")
	}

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
			State: "starting",
		},
	}

	reg.active[instanceName] = fp
	if err := lib.Run(doc); err != nil {
		reg.mu.Unlock()
		cancel()
		return fp, errors.New("peer: native startup failed")
	}
	reg.mu.Unlock()
	fp.wg.Add(1)
	go func() {
		defer fp.wg.Done()
		fp.pollLoop(ctx)
	}()
	return fp, nil
}

// Snapshot returns a defensive copy of the last readiness sample.
func (p *ffiEasyTierProcess) Snapshot() standaloneSnapshot {
	p.mu.RLock()
	defer p.mu.RUnlock()
	cp := p.snap
	cp.Peers = append([]standalonePeerInfo(nil), p.snap.Peers...)
	return cp
}

// Stop satisfies standaloneProcess. The orchestrator calls Close to observe errors.
func (p *ffiEasyTierProcess) Stop() { _ = p.Close() }

// Close keeps the exact reservation on native failure so the owner can retry.
func (p *ffiEasyTierProcess) Close() error {
	p.cancel()
	p.wg.Wait()
	p.reg.mu.Lock()
	defer p.reg.mu.Unlock()
	if p.reg.active[p.instanceName] != p {
		return nil
	}
	var keep []string
	for name := range p.reg.active {
		if name != p.instanceName {
			keep = append(keep, name)
		}
	}
	sort.Strings(keep)
	if err := p.lib.Retain(keep...); err != nil {
		return errors.New("peer: native shutdown failed")
	}
	infos, err := p.lib.Collect()
	if _, exists := infos[p.instanceName]; err != nil || exists {
		return errors.New("peer: native shutdown unconfirmed")
	}
	delete(p.reg.active, p.instanceName)
	return nil
}

// pollLoop expires unavailable instances even when the native error string is empty.
func (p *ffiEasyTierProcess) pollLoop(ctx context.Context) {
	delay := min(defaultFFIPollInitialWait, p.pollInterval)
	misses := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		delay = p.pollInterval
		p.reg.mu.Lock()
		infos, err := p.lib.Collect()
		p.reg.mu.Unlock()
		ip, domain, peers, running, msg, ok := parseEasyTierFFIInfo(infos[p.instanceName])
		next := standaloneSnapshot{State: "starting"}
		if err == nil && ok && running && msg == "" && ip != "" && (p.reg != defaultFFIRegistry || standaloneProxyReady(ctx, p.socks5Addr)) {
			misses = 0
			next = standaloneSnapshot{State: "running", VirtualIPv4: ip, VirtualDomain: domain, Socks5Addr: p.socks5Addr, Peers: peers, PeerCount: len(peers)}
		} else {
			misses++
			if misses >= 3 || msg != "" {
				next.State = "error"
				next.LastError = "native instance unavailable"
			}
		}
		p.mu.Lock()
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
