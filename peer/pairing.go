package peer

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"math/big"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// PairingInvite is a single-use, time-bounded pairing code + QR URI.
type PairingInvite struct {
	Code                string               `json:"code"`
	URI                 string               `json:"uri"`
	PeerAddr            string               `json:"peerAddr"`
	PeerAddrs           []string             `json:"peerAddrs,omitempty"`
	PeerEndpoints       []AdvertisedEndpoint `json:"peerEndpoints,omitempty"`
	CertSHA256          string               `json:"certSha256"`
	MyGoNodeID          string               `json:"mygoNodeId,omitempty"`
	MyGoNodeIDFormatted string               `json:"mygoNodeIdFormatted,omitempty"`
	ExpiresAt           time.Time            `json:"expiresAt"`
}

type pairingManager struct {
	mu       sync.Mutex
	code     string
	expires  time.Time
	failures int
	used     bool
}

const (
	maxPairingFailures = 5
	maxPairingURIAddrs = 6
	// maxPairingURIBytes keeps pairing QR URIs safely below the 367-byte
	// Version-12 Byte-mode ceiling while full endpoint lists exchange in JSON.
	maxPairingURIBytes = 340
)

func qrEndpointOrder(eps []AdvertisedEndpoint) []string {
	type item struct {
		addr string
		rank int
	}
	items := make([]item, 0, len(eps))
	for _, ep := range eps {
		norm := storage.NormalizePeerAddress(ep.Addr)
		if norm == "" {
			continue
		}
		isDomain := storage.IsPeerHostname(norm)
		lowerAddr := strings.ToLower(norm)
		isMyGoInternal := strings.Contains(lowerAddr, ".mygo.internal:")
		var r int
		switch {
		case ep.Manual:
			r = 0
		case ep.Kind == storage.EndpointKindLAN && !isDomain:
			r = 1
		case (ep.Kind == storage.EndpointKindTailscale || ep.Kind == storage.EndpointKindEasyTier || ep.Kind == storage.EndpointKindMesh) && !isDomain:
			r = 2
		case ep.Kind == storage.EndpointKindMDNS:
			r = 3
		case (ep.Kind == storage.EndpointKindTailscale || ep.Kind == storage.EndpointKindEasyTier) && !isMyGoInternal:
			r = 4
		case isMyGoInternal:
			r = 5
		default:
			r = 6
		}
		items = append(items, item{addr: norm, rank: r})
	}
	// Preserve relative order within each rank.
	for i := 1; i < len(items); i++ {
		for j := i; j > 0 && items[j].rank < items[j-1].rank; j-- {
			items[j], items[j-1] = items[j-1], items[j]
		}
	}
	out := make([]string, 0, len(items))
	for _, it := range items {
		out = append(out, it.addr)
	}
	return storage.MergePeerAddresses(out)
}

func (pm *pairingManager) issue(nodeID identity.NodeID, mygoNodeID string, endpoints []AdvertisedEndpoint, certSHA256 string, ttl time.Duration) (PairingInvite, error) {
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	normMyGo := identity.NormalizeMyGoNodeID(mygoNodeID)
	rawAddrs := make([]string, 0, len(endpoints))
	for _, ep := range endpoints {
		rawAddrs = append(rawAddrs, ep.Addr)
	}
	normAddrs := storage.MergePeerAddresses(rawAddrs)
	if len(normAddrs) == 0 {
		return PairingInvite{}, errors.New("peer: at least one reachable address is required")
	}
	qrCandidates := qrEndpointOrder(endpoints)
	if len(qrCandidates) == 0 {
		qrCandidates = normAddrs
	}
	primary := qrCandidates[0]
	n, err := rand.Int(rand.Reader, big.NewInt(1_000_000))
	if err != nil {
		return PairingInvite{}, err
	}
	code := fmt.Sprintf("%06d", n.Int64())
	exp := time.Now().UTC().Add(ttl)

	pm.mu.Lock()
	pm.code = code
	pm.expires = exp
	pm.failures = 0
	pm.used = false
	pm.mu.Unlock()

	prefix := domain.Current().Scheme + "://pair?"
	q := url.Values{}
	q.Set("addr", primary)
	q.Set("node", string(nodeID))
	q.Set("fp", certSHA256)
	q.Set("code", code)
	if normMyGo != "" {
		q.Set("mg", normMyGo)
		if len(prefix+q.Encode()) > maxPairingURIBytes {
			q.Del("mg")
		}
	}
	if len(qrCandidates) > 1 {
		uriAddrs := []string{primary}
		for _, cand := range qrCandidates[1:] {
			if len(uriAddrs) >= maxPairingURIAddrs {
				break
			}
			trial := append(append([]string(nil), uriAddrs...), cand)
			q.Set("addrs", strings.Join(trial, ","))
			if len(prefix+q.Encode()) > maxPairingURIBytes {
				break
			}
			uriAddrs = trial
		}
		if len(uriAddrs) > 1 {
			q.Set("addrs", strings.Join(uriAddrs, ","))
		} else {
			q.Del("addrs")
		}
	}
	return PairingInvite{
		Code:                code,
		URI:                 prefix + q.Encode(),
		PeerAddr:            primary,
		PeerAddrs:           normAddrs,
		PeerEndpoints:       append([]AdvertisedEndpoint(nil), endpoints...),
		CertSHA256:          certSHA256,
		MyGoNodeID:          normMyGo,
		MyGoNodeIDFormatted: identity.FormatMyGoNodeID(normMyGo),
		ExpiresAt:           exp,
	}, nil
}

// verifyAndConsume validates a single-use pairing code and HMAC proof bound to
// both TLS endpoint certificates. After maxPairingFailures wrong attempts the
// active code is invalidated to prevent brute-forcing.
func (pm *pairingManager) verifyAndConsume(code string, clientDER, serverDER []byte, clientProofHex string) error {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	if pm.code == "" || pm.used || time.Now().UTC().After(pm.expires) {
		return errors.New("peer: no active pairing code (expired or already used)")
	}
	clean := strings.ReplaceAll(strings.TrimSpace(code), " ", "")
	expectedProof := computePairingProof(pm.code, clientDER, serverDER, "client")
	gotProof, err := hex.DecodeString(strings.TrimSpace(clientProofHex))
	if err != nil || clean != pm.code || !hmac.Equal(gotProof, expectedProof) {
		pm.failures++
		if pm.failures >= maxPairingFailures {
			pm.used = true
			pm.code = ""
		}
		return errors.New("peer: invalid pairing code or TLS binding proof")
	}
	pm.used = true
	pm.code = ""
	return nil
}

func computePairingProof(code string, clientDER, serverDER []byte, role string) []byte {
	mac := hmac.New(sha256.New, []byte(domain.Current().PairPrefix+code+":"+role))
	mac.Write(clientDER)
	mac.Write(serverDER)
	return mac.Sum(nil)
}

// ParsePairingURI extracts primary addr, cert fingerprint, and 6-digit code
// from a media://pair?... QR URI.
func ParsePairingURI(raw string) (addr, certSHA256, code string, ok bool) {
	addrs, fp, c, matched := ParsePairingURIAll(raw)
	if !matched || len(addrs) == 0 {
		return "", "", "", false
	}
	return addrs[0], fp, c, true
}

// ParsePairingURIAll extracts all advertised addresses (primary addr plus any
// comma-separated addrs or repeated addr query params), cert fingerprint, and
// 6-digit code from a media://pair?... QR URI.
func ParsePairingURIAll(raw string) (addrs []string, certSHA256, code string, ok bool) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme != domain.Current().Scheme || u.Host != "pair" {
		return nil, "", "", false
	}
	q := u.Query()
	var rawAddrs []string
	for _, a := range q["addr"] {
		rawAddrs = append(rawAddrs, storage.ParsePeerAddresses(a)...)
	}
	for _, a := range q["addrs"] {
		rawAddrs = append(rawAddrs, storage.ParsePeerAddresses(a)...)
	}
	addrs = storage.MergePeerAddresses(rawAddrs)
	code = strings.ReplaceAll(strings.TrimSpace(q.Get("code")), " ", "")
	return addrs, strings.ToLower(strings.TrimSpace(q.Get("fp"))), code, len(addrs) > 0 && code != ""
}
