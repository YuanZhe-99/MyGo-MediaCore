package peer

import (
	"context"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// PeerProtocolVersion is the version of the mTLS /peer/v1 protocol.
// Version 2 adds deviceKind/preferredAv1Encoder negotiation and symmetric
// library sync under /peer/v1/sync/*. Peers advertising protocolVersion < 2
// are capped at "stream" mode.
const PeerProtocolVersion = 2

// HeaderDisplayName carries the sender's URL-query-escaped UTF-8 device display
// name on authenticated mTLS /peer/v1 requests and responses so paired devices
// (including thin mobile clients without a listener) stay renamed in sync.
func HeaderDisplayName() string { return domain.Header("Display-Name") }

// HeaderMyGoNodeID carries the sender's canonical 16-hex unified MyGo NodeID on
// authenticated mTLS /peer/v1 requests and responses so paired devices learn
// and hot-update each other's 4x4 MyGo NodeID automatically on connect.
func HeaderMyGoNodeID() string { return domain.Header("MyGo-Node-ID") }

// DecodeMyGoNodeIDHeader validates and normalizes a HeaderMyGoNodeID header value.
func DecodeMyGoNodeIDHeader(raw string) string {
	return identity.NormalizeMyGoNodeID(raw)
}

func setMyGoNodeIDHeader(h http.Header, mygoNodeID string) {
	if norm := identity.NormalizeMyGoNodeID(mygoNodeID); norm != "" {
		h.Set(HeaderMyGoNodeID(), norm)
	}
}

// ValidateDisplayName trims raw and verifies that it is non-empty, contains at
// most 64 Unicode runes, and contains no control characters.
// Inputs: raw candidate device display name.
// Returns: trimmed name and true when valid; empty string and false otherwise.
func ValidateDisplayName(raw string) (string, bool) {
	clean := strings.TrimSpace(raw)
	if clean == "" || utf8.RuneCountInString(clean) > 64 {
		return "", false
	}
	for _, r := range clean {
		if unicode.IsControl(r) {
			return "", false
		}
	}
	return clean, true
}

// DecodeDisplayNameHeader decodes and validates a HeaderDisplayName value,
// rejecting oversized or malformed inputs.
func DecodeDisplayNameHeader(raw string) (string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" || len(raw) > 512 {
		return "", false
	}
	unescaped, err := url.QueryUnescape(raw)
	if err != nil {
		return "", false
	}
	return ValidateDisplayName(unescaped)
}

func setDisplayNameHeader(h http.Header, name string) {
	if clean, ok := ValidateDisplayName(name); ok {
		h.Set(HeaderDisplayName(), url.QueryEscape(clean))
	}
}

// DefaultDeviceKind returns the device_kind ("mobile" or "desktop") for the
// current runtime operating system.
func DefaultDeviceKind() string {
	return NormalizeDeviceKind("", runtime.GOOS)
}

// NormalizeDeviceKind returns "mobile" or "desktop", honoring an explicit
// value when valid and otherwise inferring from platform (android*/ios*).
func NormalizeDeviceKind(kind, platform string) string {
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case storage.DeviceKindMobile:
		return storage.DeviceKindMobile
	case storage.DeviceKindDesktop:
		return storage.DeviceKindDesktop
	}
	lp := strings.ToLower(strings.TrimSpace(platform))
	if strings.HasPrefix(lp, "android") || strings.HasPrefix(lp, "ios") {
		return storage.DeviceKindMobile
	}
	return storage.DeviceKindDesktop
}

// EffectiveSyncModeForProtocol caps a requested local sync mode when talking
// to an older peer whose protocolVersion is below 2 (downgrading "sync" to
// "stream" so legacy peers continue browsing and streaming cleanly).
func EffectiveSyncModeForProtocol(localMode string, remoteProtocolVersion int) string {
	if remoteProtocolVersion < 2 && localMode == storage.SyncModeSync {
		return storage.SyncModeStream
	}
	return localMode
}

type peerCtxKey struct{}

// WithCallerContext returns a child context carrying caller as the
// authenticated paired peer (primarily for handler tests and mounted routers).
func WithCallerContext(ctx context.Context, caller storage.PairedPeer) context.Context {
	return context.WithValue(ctx, peerCtxKey{}, caller)
}

// CallerFromContext returns the authenticated paired peer attached by mTLS middleware.
func CallerFromContext(ctx context.Context) (storage.PairedPeer, bool) {
	p, ok := ctx.Value(peerCtxKey{}).(storage.PairedPeer)
	return p, ok
}
