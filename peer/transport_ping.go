package peer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// PingPeer sends an authenticated mTLS GET /peer/v1/ping and returns RTT in ms.
func PingPeer(ctx context.Context, localID Identity, peerRec storage.PairedPeer) (int, error) {
	info, err := PingPeerInfo(ctx, localID, peerRec)
	if err != nil {
		return 0, err
	}
	return info.RTTMs, nil
}

// PingPeerInfo sends an authenticated mTLS GET /peer/v1/ping across
// at most two paths per peer at a time, enforcing strict tier precedence
// (Tier 1 local manual > Tier 2 peer-shared manual > Tier 3 auto, lowest RTT
// within the winning tier) and collecting per-endpoint reachability plus any
// certificate-pin mismatch conflicts.
func PingPeerInfo(ctx context.Context, localID Identity, peerRec storage.PairedPeer) (PingInfo, error) {
	return PingPeerInfoWithName(ctx, localID, "", peerRec)
}

// PingPeerInfoWithName behaves like PingPeerInfo and includes localName via
// HeaderDisplayName so the remote peer updates its cached display name on the
// same round-trip (including for thin mobile clients without a listener).
func PingPeerInfoWithName(ctx context.Context, localID Identity, localName string, peerRec storage.PairedPeer) (PingInfo, error) {
	cands := PeerCandidates(peerRec)
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	info, err := pingPaths(ctx, localID, localName, peerRec, cands)
	var transport *url.Error
	if (len(cands) > 0 && !errors.As(err, &transport) && !errors.Is(err, context.DeadlineExceeded)) || ctx.Err() != nil || peerRec.MyGoNodeID == "" || !validCertificateHex(peerRec.CertSHA256, 64) {
		return info, err
	}
	route, _ := ctx.Value(peerRouteKey{}).(peerRoute)
	m := route.manager
	if m == nil {
		m = onlyNetworkManager()
	}
	if m == nil {
		return info, err
	}
	fresh := m.ResolveAfterFailure(ctx, peerRec.MyGoNodeID, peerRec.CertSHA256, cands)
	if len(fresh) == 0 {
		return info, err
	}
	next, err := pingPaths(ctx, localID, localName, peerRec, fresh)
	if err == nil {
		next.Recovered = true
	}
	next.ProbeResults = append(info.ProbeResults, next.ProbeResults...)
	next.CertMismatchAddrs = append(info.CertMismatchAddrs, next.CertMismatchAddrs...)
	return next, err
}

// pingPaths ranks completed observations and never records candidates left in the queue.
func pingPaths(ctx context.Context, localID Identity, localName string, peerRec storage.PairedPeer, cands []storage.PeerEndpoint) (PingInfo, error) {
	if len(cands) == 0 {
		return PingInfo{}, errors.New("peer: empty address")
	}
	nowUnix := time.Now().UTC().Unix()
	probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	type result struct {
		ep   storage.PeerEndpoint
		tier int
		info PingInfo
		err  error
	}
	ch := make(chan result, len(cands))
	jobs := make(chan storage.PeerEndpoint, len(cands))
	defer close(jobs)
	pendingByTier := [4]int{}
	for _, ep := range cands {
		pendingByTier[candidateTier(ep)]++
	}
	// A recently authenticated IP gets a short head start over names in its own
	// tier. An error immediately releases the rest, including conflicting pins.
	var fallback <-chan time.Time
	if len(cands) > 1 && candidateTier(cands[0]) == 3 {
		for _, ep := range cands {
			host, _, _ := net.SplitHostPort(ep.Addr)
			if ep.Reachable && ep.LastVerifiedAt <= nowUnix && ep.LastVerifiedAt >= nowUnix-60 && net.ParseIP(host) != nil {
				cands = preferPath(cands, ep)
				timer := time.NewTimer(150 * time.Millisecond)
				defer timer.Stop()
				fallback = timer.C
				break
			}
		}
	}
	jobs <- cands[0]
	dispatchRest := func() {
		fallback = nil
		for _, ep := range cands[1:] {
			jobs <- ep
		}
	}
	if fallback == nil {
		dispatchRest()
	}
	for range min(2, len(cands)) {
		go func() {
			for ep := range jobs {
				if probeCtx.Err() != nil {
					return
				}
				release, err := acquireProbe(probeCtx, peerRec.NodeID)
				if err != nil {
					return
				}
				attempt, stop := context.WithTimeout(candidateContext(probeCtx, ep), 2*time.Second)
				info, err := pingPeerInfoAt(attempt, localID, localName, ep.Addr, peerRec.CertSHA256)
				stop()
				release()
				if err == nil && peerRec.NodeID != "" && info.NodeID != "" && info.NodeID != peerRec.NodeID {
					err = ErrPairIdentityMismatch
				}
				info.MatchedEndpoint = ep
				ch <- result{ep: ep, tier: candidateTier(ep), info: info, err: err}
			}
		}()
	}

	var (
		hasBest      bool
		bestTier     = 4
		bestInfo     PingInfo
		lastErr      error
		probeResults = make([]storage.PeerEndpoint, 0, len(cands))
		mismatches   []string
		graceTimer   *time.Timer
		graceCh      <-chan time.Time
		graceMode    int // 0 = none, 1 = waiting on higher tier (1500ms), 2 = same-tier tiebreak (150ms)
	)
	stopGrace := func() {
		if graceTimer != nil {
			graceTimer.Stop()
			graceTimer = nil
			graceCh = nil
			graceMode = 0
		}
	}
	defer stopGrace()

	hasPendingHigherTier := func(tier int) bool {
		for t := 1; t < tier; t++ {
			if pendingByTier[t] > 0 {
				return true
			}
		}
		return false
	}

	remaining := len(cands)
	for remaining > 0 {
		select {
		case <-fallback:
			dispatchRest()
		case res := <-ch:
			remaining--
			if fallback != nil {
				if res.err == nil {
					remaining = 0
				} else {
					dispatchRest()
				}
			}
			pendingByTier[res.tier]--
			if res.err == nil {
				probeResults = append(probeResults, storage.PeerEndpoint{
					Addr: res.ep.Addr, NetworkID: res.ep.NetworkID,
					Reachable:      true,
					RTTMs:          res.info.RTTMs,
					LastVerifiedAt: nowUnix,
				})
				if !hasBest || res.tier < bestTier || (res.tier == bestTier && res.info.RTTMs < bestInfo.RTTMs) {
					hasBest = true
					bestTier = res.tier
					bestInfo = res.info
				}
			} else {
				// Wait for every possible success. A conflicting pinned HTTP
				// response takes precedence over an isolated revocation.
				if lastErr == nil || pingErrorPriority(res.err) > pingErrorPriority(lastErr) {
					lastErr = res.err
				}
				if errors.Is(res.err, ErrPeerRevoked) || errors.Is(res.err, ErrPeerForbidden) || errors.Is(res.err, context.Canceled) || errors.Is(res.err, errLocalEvidence) {
					continue
				}
				if errors.Is(res.err, ErrCertPinMismatch) && res.ep.NetworkID == "" {
					mismatches = append(mismatches, res.ep.Addr)
				} else {
					probeResults = append(probeResults, storage.PeerEndpoint{
						Addr: res.ep.Addr, NetworkID: res.ep.NetworkID,
						Reachable:      false,
						RTTMs:          0,
						LastVerifiedAt: nowUnix,
					})
				}
			}

			if hasBest && remaining > 0 {
				if hasPendingHigherTier(bestTier) {
					if graceMode != 1 {
						stopGrace()
						graceTimer = time.NewTimer(1500 * time.Millisecond)
						graceCh = graceTimer.C
						graceMode = 1
					}
				} else if pendingByTier[bestTier] > 0 {
					if graceMode != 2 {
						stopGrace()
						graceTimer = time.NewTimer(150 * time.Millisecond)
						graceCh = graceTimer.C
						graceMode = 2
					}
				} else {
					// Winning tier is complete and no higher-tier probes remain.
					if graceMode != 2 {
						stopGrace()
						graceTimer = time.NewTimer(80 * time.Millisecond)
						graceCh = graceTimer.C
						graceMode = 2
					}
				}
			}
		case <-probeCtx.Done():
			// Incomplete probes cannot confirm a destructive revocation.
			lastErr = probeCtx.Err()
			remaining = 0
		case <-graceCh:
			cancel()
			remaining = 0
		}
	}
	if hasBest {
		bestInfo.MatchedEndpoint.Reachable = true
		bestInfo.MatchedEndpoint.LastVerifiedAt = nowUnix
		bestInfo.MatchedEndpoint.RTTMs = bestInfo.RTTMs
		bestInfo.ProbeResults = probeResults
		bestInfo.CertMismatchAddrs = mismatches
		return bestInfo, nil
	}
	return PingInfo{
		ProbeResults:      probeResults,
		CertMismatchAddrs: mismatches,
	}, lastErr
}

// pingErrorPriority keeps contradictory authenticated responses from being
// masked by unreachable addresses or out-of-order revocation replies.
func pingErrorPriority(err error) int {
	if errors.Is(err, confirmedMissingPin) {
		return 1
	}
	if errors.Is(err, ErrPeerRevoked) {
		return 2
	}
	var transport *url.Error
	if errors.As(err, &transport) {
		return 0
	}
	return 3
}

func pingPeerInfoAt(ctx context.Context, localID Identity, localName, addr, certSHA256 string) (PingInfo, error) {
	if strings.TrimSpace(addr) == "" {
		return PingInfo{}, errors.New("peer: empty address")
	}
	cli := NewPinnedHTTPClient(localID, certSHA256, 5*time.Second)
	defer cli.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+addr+"/peer/v1/ping", nil)
	if err != nil {
		return PingInfo{}, err
	}
	setDisplayNameHeader(req.Header, localName)
	setMyGoNodeIDHeader(req.Header, localID.MyGoNodeID)
	start := time.Now()
	resp, err := cli.Do(req)
	if err != nil {
		return PingInfo{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return PingInfo{}, forbiddenResponse(resp)
	}
	if resp.StatusCode != http.StatusOK {
		return PingInfo{}, fmt.Errorf("peer: ping HTTP %d", resp.StatusCode)
	}
	var info PingInfo
	if err := json.NewDecoder(io.LimitReader(resp.Body, 32<<10)).Decode(&info); err != nil {
		return PingInfo{}, err
	}
	if info.ProtocolVersion <= 0 {
		info.ProtocolVersion = 1
	}
	info.MyGoNodeID = identity.NormalizeMyGoNodeID(info.MyGoNodeID)
	if info.MyGoNodeID == "" {
		info.MyGoNodeID = DecodeMyGoNodeIDHeader(resp.Header.Get(HeaderMyGoNodeID()))
	}
	info.DeviceKind = NormalizeDeviceKind(info.DeviceKind, info.Platform)
	info.MatchedAddr = addr
	info.RTTMs = int(time.Since(start).Milliseconds())
	if rawHdr := resp.Header.Get(HeaderDisplayName()); rawHdr != "" {
		info.NameHeaderSeen = true
		if info.DisplayName == "" {
			if dn, ok := DecodeDisplayNameHeader(rawHdr); ok {
				info.DisplayName = dn
			}
		}
	}
	return info, nil
}
