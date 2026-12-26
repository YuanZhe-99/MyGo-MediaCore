package peer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// AnnounceDisplayName pushes localName to peerRec over pinned mTLS 1.3 via
// POST /peer/v1/device/name after selecting a pinned connection
// and returns the peer's current display name and winning address.
// Inputs: ctx, localID, peerRec, and validated localName.
// Returns: remoteName, matchedAddr, and nil, ErrEndpointUnsupported (HTTP 404
// on older peers), ErrPeerForbidden, ErrPeerRevoked, or a transport error.
func AnnounceDisplayName(ctx context.Context, localID Identity, peerRec storage.PairedPeer, localName string) (string, string, error) {
	name, ep, err := AnnounceDisplayNameWithPath(ctx, localID, peerRec, localName)
	return name, ep.Addr, err
}

// AnnounceDisplayNameWithPath preserves the network of the authenticated response.
func AnnounceDisplayNameWithPath(ctx context.Context, localID Identity, peerRec storage.PairedPeer, localName string) (string, storage.PeerEndpoint, error) {
	clean, ok := ValidateDisplayName(localName)
	if !ok {
		return "", storage.PeerEndpoint{}, errors.New("peer: invalid display name")
	}
	payload, err := json.Marshal(map[string]string{"displayName": clean})
	if err != nil {
		return "", storage.PeerEndpoint{}, err
	}
	cli := NewPeerHTTPClient(localID, peerRec, nil, 5*time.Second)
	defer cli.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+peerAddress(peerRec)+"/peer/v1/device/name", bytes.NewReader(payload))
	if err != nil {
		return "", storage.PeerEndpoint{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	setDisplayNameHeader(req.Header, clean)
	setMyGoNodeIDHeader(req.Header, localID.MyGoNodeID)
	resp, err := cli.Do(req)
	if err != nil {
		return "", storage.PeerEndpoint{}, err
	}
	defer resp.Body.Close()
	ep := PeerResponseEndpoint(resp)
	hdrName, _ := DecodeDisplayNameHeader(resp.Header.Get(HeaderDisplayName()))
	if resp.StatusCode == http.StatusForbidden {
		return "", ep, forbiddenResponse(resp)
	}
	if resp.StatusCode == http.StatusNotFound {
		return hdrName, ep, ErrEndpointUnsupported
	}
	if resp.StatusCode != http.StatusOK {
		return hdrName, ep, fmt.Errorf("peer: announce display name HTTP %d", resp.StatusCode)
	}
	var out struct {
		DisplayName string `json:"displayName"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<10)).Decode(&out); err == nil {
		if dn, ok := ValidateDisplayName(out.DisplayName); ok {
			return dn, ep, nil
		}
	}
	return hdrName, ep, nil
}

// AnnounceEndpoints pushes this node's latest AdvertisedEndpoints to peerRec
// over pinned mTLS 1.3 via POST /peer/v1/device/endpoints and returns the peer's current AdvertisedEndpoints
// along with the winning address.
func AnnounceEndpoints(ctx context.Context, localID Identity, peerRec storage.PairedPeer, endpoints []AdvertisedEndpoint) ([]AdvertisedEndpoint, string, error) {
	eps, ep, err := AnnounceEndpointsWithPath(ctx, localID, peerRec, endpoints)
	return eps, ep.Addr, err
}

// AnnounceEndpointsWithPath sends a complete observation. An explicit empty slice
// withdraws this sender's advertisements. Nil means the snapshot is unavailable.
func AnnounceEndpointsWithPath(ctx context.Context, localID Identity, peerRec storage.PairedPeer, endpoints []AdvertisedEndpoint) ([]AdvertisedEndpoint, storage.PeerEndpoint, error) {
	if endpoints == nil {
		return nil, storage.PeerEndpoint{}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	release, err := acquireProbe(ctx, peerRec.NodeID)
	if err != nil {
		return nil, storage.PeerEndpoint{}, err
	}
	defer release()
	payload, err := json.Marshal(map[string]any{
		"mygoNodeId": identity.NormalizeMyGoNodeID(localID.MyGoNodeID),
		"endpoints":  endpoints,
	})
	if err != nil {
		return nil, storage.PeerEndpoint{}, err
	}
	cli := NewPeerHTTPClient(localID, peerRec, nil, 5*time.Second)
	defer cli.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+peerAddress(peerRec)+"/peer/v1/device/endpoints", bytes.NewReader(payload))
	if err != nil {
		return nil, storage.PeerEndpoint{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	setMyGoNodeIDHeader(req.Header, localID.MyGoNodeID)
	resp, err := cli.Do(req)
	if err != nil {
		return nil, storage.PeerEndpoint{}, err
	}
	defer resp.Body.Close()
	ep := PeerResponseEndpoint(resp)
	if resp.StatusCode == http.StatusForbidden {
		return nil, ep, forbiddenResponse(resp)
	}
	if resp.StatusCode == http.StatusNotFound {
		return nil, ep, ErrEndpointUnsupported
	}
	if resp.StatusCode != http.StatusOK {
		return nil, ep, fmt.Errorf("peer: announce endpoints HTTP %d", resp.StatusCode)
	}
	var out struct {
		AdvertisedEndpoints []AdvertisedEndpoint `json:"advertisedEndpoints"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 32<<10)).Decode(&out); err == nil {
		return out.AdvertisedEndpoints, ep, nil
	}
	return nil, ep, nil
}

// NotifyUnpair sends a best-effort authenticated POST /peer/v1/unpair notice
// to peerRec over pinned mTLS 1.3 before this node deletes peerRec's trust
// record, allowing online peers to unpair symmetrically without stale bindings.
func NotifyUnpair(ctx context.Context, localID Identity, peerRec storage.PairedPeer) error {
	cands := PeerCandidates(peerRec)
	if len(cands) == 0 {
		return nil
	}
	cli := NewPeerHTTPClient(localID, peerRec, nil, 2500*time.Millisecond)
	defer cli.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+cands[0].Addr+"/peer/v1/unpair", bytes.NewReader([]byte(`{}`)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := cli.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return forbiddenResponse(resp)
	}
	if resp.StatusCode == http.StatusNotFound {
		return ErrEndpointUnsupported
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("peer: unpair HTTP %d", resp.StatusCode)
	}
	return nil
}
