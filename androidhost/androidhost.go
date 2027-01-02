// Package androidhost bridges Android OS services for the host’s mobile client:
// device info, Android 12+ Material You dynamic palette, MediaCodec AV1/HEVC/H.264
// hardware decoder detection, Jetpack Window foldable hinge posture, Android
// Keystore master key, biometric/device-credential authentication, and an
// embedded AndroidX Media3 / ExoPlayer view and isolated WebView profiles.
package androidhost

import (
	"context"
	"io"

	"github.com/egoist/mygo/native"
)

// DeviceInfo describes the Android device, SDK level, and app directories.
type DeviceInfo struct {
	AndroidVersion string
	SDK            int
	Manufacturer   string
	Model          string
	ABIs           string
	FilesDir       string
	CacheDir       string
	HasHingeSensor bool
}

// DecoderCap describes one video decoder reported by Android MediaCodecList.
type DecoderCap struct {
	Codec      string // "av1", "hevc", "h264"
	Name       string
	Hardware   bool
	BitDepth10 bool
}

// Posture describes a foldable device's current hinge/folding state.
type Posture struct {
	HalfOpened  bool
	Separating  bool
	Vertical    bool
	HingeLeft   float64
	HingeTop    float64
	HingeRight  float64
	HingeBottom float64
}

// MaterialPalette holds Android 12+ Material You tonal color roles as packed
// 0xAARRGGBB uint32 values. Available is false on older Android versions.
type MaterialPalette struct {
	Available                 bool
	PrimaryLight              uint32
	OnPrimaryLight            uint32
	PrimaryContainerLight     uint32
	OnPrimaryContainerLight   uint32
	SecondaryContainerLight   uint32
	OnSecondaryContainerLight uint32
	SurfaceLight              uint32
	SurfaceContainerLowLight  uint32
	SurfaceContainerLight     uint32
	SurfaceContainerHighLight uint32
	OnSurfaceLight            uint32
	OnSurfaceVariantLight     uint32
	OutlineVariantLight       uint32
	PrimaryDark               uint32
	OnPrimaryDark             uint32
	PrimaryContainerDark      uint32
	OnPrimaryContainerDark    uint32
	SecondaryContainerDark    uint32
	OnSecondaryContainerDark  uint32
	SurfaceDark               uint32
	SurfaceContainerLowDark   uint32
	SurfaceContainerDark      uint32
	SurfaceContainerHighDark  uint32
	OnSurfaceDark             uint32
	OnSurfaceVariantDark      uint32
	OutlineVariantDark        uint32
}

// PlaybackUpdate reports live playback state from Media3 ExoPlayer to Go.
type PlaybackUpdate struct {
	Playing       bool
	PlayWhenReady bool
	Buffering     bool
	Ended         bool
	PositionMs    int64
	DurationMs    int64
	BufferedMs    int64
	VideoWidth    int
	VideoHeight   int
	Error         string
}

// WaitingForMedia reports active playback intent while Media3 waits for more data.
func (u PlaybackUpdate) WaitingForMedia() bool {
	return u.PlayWhenReady && u.Buffering && !u.Ended && u.Error == ""
}

// TrackInfo describes one selectable audio or subtitle track in Media3.
type TrackInfo struct {
	Kind     string // "audio" or "subtitle"
	Index    int
	Label    string
	Language string
	Selected bool
}

// Host provides Android platform services to the host’s mobile UI and core.
//
//mygo:native
type Host interface {
	// Info returns the Android version, model, and app storage paths.
	Info() (DeviceInfo, error)
	// DynamicPalette returns Android 12+ Material You tonal colors when available.
	DynamicPalette() MaterialPalette
	// Decoders enumerates AV1, HEVC, and H.264 MediaCodec decoders, hardware first.
	Decoders() []DecoderCap
	// WatchPosture observes Jetpack Window FoldingFeature hinge posture changes.
	WatchPosture(onChange func(Posture)) io.Closer
	// MasterKey returns or generates a 32-byte base64 key wrapped in Android Keystore.
	MasterKey(alias, fileName string) string
	// AuthenticateDevice prompts for device biometric or screen-lock credentials.
	AuthenticateDevice(ctx context.Context, title, subtitle string) (bool, error)
	// ScanQRCode launches the camera QR scanner activity and returns the scanned text.
	ScanQRCode(ctx context.Context, prompt string) (string, error)
	// SetOrientation sets the requested activity orientation: "landscape"
	// (sensor landscape), "portrait" (sensor portrait), or "auto" (unspecified).
	SetOrientation(mode string)
	// SetImmersive toggles fullscreen system-bar hiding and display-cutout
	// extension so playback can render across the entire physical screen.
	SetImmersive(enabled bool)
	// SystemBrightness returns the device brightness as a percentage for starting a gesture.
	SystemBrightness() int
	// SetWindowBrightness sets the activity brightness in percent or follows the system for negative values.
	SetWindowBrightness(percent int)
	// ResolveNodeID runs bidirectional Earliest-Timestamp-Wins NodeID consensus
	// across installed certificate-verified sibling MyGo APKs and returns this
	// device's canonical 16-hex unified MyGo NodeID.
	ResolveNodeID() (string, error)
	// WatchNodeID observes live runtime NodeID convergence updates (including
	// foreground Activity resume refreshes) and pushes each converged 16-hex ID to Go.
	WatchNodeID(onConverged func(string)) io.Closer
	// OpenBridgeFD binds EasyTier MyGo's exported BridgeService via Binder and
	// returns a detached AF_UNIX Os.socketpair file descriptor (>= 0).
	OpenBridgeFD(timeoutMs int) (int, error)
	// CloseBridge immediately unbinds any active Android BridgeService
	// ServiceConnection when bridge.Manager enters idle suspend.
	CloseBridge()
	// LinkSnapshotsJSON returns active Android ConnectivityManager network links
	// serialized as a JSON array matching []androidbridge.LinkSnapshot.
	LinkSnapshotsJSON() string
}

// SiteDocument carries one bounded, same-origin document or a failed main-frame navigation.
type SiteDocument struct {
	Address  string
	HTML     string
	Status   int
	Failed   bool
	Language string
}

// SiteView owns a single-use Android WebView with a separate, disposable profile.
// No JavaScript bridge is exposed to the page. Close destroys the view and retires the profile.
//
//mygo:native
type SiteView interface {
	native.View
	io.Closer
	// WatchPage subscribes to document reads and navigation failures before loading.
	WatchPage(onPage func(SiteDocument)) io.Closer
	// Load opens an HTTPS address once. Only document reads may seed host-scoped verification cookies.
	Load(address, script string, document bool, cookies []string) error
	// LoadVerification opens a private check with optional first-party DNS roots for visible navigation only.
	LoadVerification(address string, domains []string) error
	// IdleVerification unloads the document while preserving the isolated verification profile.
	IdleVerification() error
	// VerificationCookies returns cookie records for the original visible page only.
	VerificationCookies() ([]string, error)
	// ReadVerification reads an approved metadata page within this verification's HTTPS origin.
	// Closing the subscription drops a pending navigation or snapshot.
	ReadVerification(address, script string, onRead func(SiteDocument)) io.Closer
}

// ExoPlayerView embeds an AndroidX Media3 PlayerView backed by ExoPlayer
// directly inside MyGo's native UI via ui.NativeView.
//
//mygo:native
type ExoPlayerView interface {
	native.View
	io.Closer
	// Load prepares url (e.g. loopback mTLS Range stream or local offline file)
	// and seeks to startMs before playback begins.
	Load(url string, startMs int64)
	// Play starts or resumes Media3 playback.
	Play()
	// Pause pauses Media3 playback.
	Pause()
	// SeekTo seeks playback to posMs milliseconds.
	SeekTo(posMs int64)
	// SetSpeed updates playback speed (e.g. 0.75, 1.0, 1.5, 2.0).
	SetSpeed(speed float64)
	// SetVolume sets this player's gain in percent without changing other apps or the device volume.
	SetVolume(percent int)
	// Tracks lists available audio and subtitle tracks for the active item.
	Tracks() []TrackInfo
	// SelectTrack picks a track by kind ("audio"/"subtitle") and index (-1 disables subtitles).
	SelectTrack(kind string, index int)
	// WatchPlayback streams periodic position/duration/playing updates to Go.
	WatchPlayback(onUpdate func(PlaybackUpdate)) io.Closer
}
