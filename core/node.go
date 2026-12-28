// Package core implements Media Core's unified single-node business engine.
// Both the native desktop UI and the local/peer HTTP API call Node directly.
package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"mime"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/YuanZhe-99/MyGo-MediaCore/backup"
	"github.com/YuanZhe-99/MyGo-MediaCore/config"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	fetch "github.com/YuanZhe-99/MyGo-MediaCore/fetchcore"
	"github.com/YuanZhe-99/MyGo-MediaCore/ffmpegbin"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/nfo"
	"github.com/YuanZhe-99/MyGo-MediaCore/optimizer"
	"github.com/YuanZhe-99/MyGo-MediaCore/organize"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/peersync"
	"github.com/YuanZhe-99/MyGo-MediaCore/platform"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/scanner"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"github.com/YuanZhe-99/MyGo-MediaCore/streaming"
	"github.com/YuanZhe-99/MyGo-MediaCore/updater"
	"github.com/YuanZhe-99/MyGo-MediaCore/watcher"
)

// ProtocolVersion is the version of Media Core's local and peer HTTP API.
const ProtocolVersion = 1

// ErrAccessDenied reports a boundary violation such as a path escape or
// symlink traversal outside a registered library root.
var ErrAccessDenied = errors.New("core: access denied")

// ResourceSnapshot captures host power and user-idle state used to defer
// background permanent AV1 optimization (PLAN.md §10.4).
type ResourceSnapshot struct {
	OnBattery bool
	IdleTime  time.Duration
}

// TaskNotifier receives redacted task completion/failure events so the desktop
// shell can show optional OS notifications without exposing titles or paths.
type TaskNotifier func(kind, title, status string, count int)

// Node is one complete Media Core node (local management, API server backing,
// and peer catalog owner).
type Node struct {
	Downloads           *DownloadService
	mu                  sync.RWMutex
	dir                 string
	cfg                 config.NodeConfig
	store               *storage.Store
	fetchEng            *fetch.Engine
	peerID              peer.Identity
	peerSrv             *peer.Server
	listenerMu          sync.Mutex
	listenerError       string // protected by mu
	network             *peer.NetworkManager
	appForeground       *bool
	peersync            *peersync.Engine
	discovery           *peer.Discovery
	streams             *streaming.Manager
	secrets             *platform.SecretStore
	easyTierSecretMu    sync.Mutex
	networkMu           sync.Mutex
	leases              map[*networkLease]struct{}
	workCtx             context.Context
	workCancel          context.CancelFunc
	workChanged         chan struct{}
	bridgeUpdates       bridgeQueue
	resumeUpdates       chan struct{}
	pathUpdates         chan struct{}
	pathDevices         map[string]bool
	mobileClient        bool
	recoveries          map[identity.NodeID]*catalogRecovery
	recoveryExtras      chan struct{}
	statusUpdates       chan struct{}
	taskNotifier        TaskNotifier
	peerRevokedNotifier func(nodeID identity.NodeID, displayName string)
	resourceProbe       func() ResourceSnapshot
	playbackActive      bool
	clock               func() time.Time
	bgCtx               context.Context
	bgCancel            context.CancelFunc
	watcher             *watcher.Watcher
	syncWakeMu          sync.Mutex
	syncWakeClosed      bool
	syncWakePending     map[identity.LibraryID]bool
	syncWakeWg          sync.WaitGroup
	nameSyncMu          sync.Mutex
	nameAnnounced       map[identity.NodeID]string
	epSyncMu            sync.Mutex
	epAnnouncedDig      string
	epReceipts          map[identity.NodeID]announcementReceipt
	peerSlots           chan struct{}
	peerProbes          probeGroup
	epAnnounceRunning   bool
	epAnnouncePending   bool
	epWithdraw          bool // explicit listener stop, independent of unavailable snapshots
	scanMu              sync.Mutex
	scanLocks           map[identity.LibraryID]*sync.Mutex
	peerRTTMu           sync.Mutex
	peerRTTAt           map[identity.NodeID]time.Time
	probeMu             sync.Mutex
	probeCached         bool
	probeReport         optimizer.ProbeReport
	ffmpegOpMu          sync.Mutex
	ffmpegInstalling    bool
	optAutoMu           sync.Mutex
	optAutoRunning      map[identity.LibraryID]bool
	fetchAutoMu         sync.Mutex
	fetchAutoClosed     bool
	fetchAutoRunning    map[identity.LibraryID]bool
	fetchAutoLastRun    map[identity.LibraryID]time.Time
	fetchAutoWg         sync.WaitGroup
	orgOpMu             sync.Mutex
	orgAutoMu           sync.Mutex
	orgAutoClosed       bool
	orgAutoRunning      map[identity.LibraryID]bool
	orgAutoPending      map[identity.LibraryID]bool
	orgAutoPendingMeta  map[identity.LibraryID]bool
	orgAutoWg           sync.WaitGroup
	taskMu              sync.Mutex
	taskCancels         map[string]context.CancelFunc
	taskPaused          map[string]bool
	taskVerifyPaused    map[string]bool
	taskLibs            map[string]identity.LibraryID
	syncProgMu          sync.Mutex
	lastSyncProgress    []peersync.TransferProgress
	syncProgSubSeq      uint64
	syncProgSubs        map[uint64]func([]peersync.TransferProgress)
	syncTaskMu          sync.Mutex
	syncTaskRunning     bool
	syncTaskPending     bool
	syncTaskRetry       bool
	syncTasks           map[string]*activeSyncTask
	userdataPullMu      sync.Mutex
	userdataPullAt      map[identity.NodeID]time.Time
	pairSyncDone        atomic.Int64
	subSeq              uint64
	subs                map[uint64]func(Change)
	changeRevision      uint64
}

// NodeStatus summarizes node health and library counts for the UI and API.
type NodeStatus struct {
	ProtocolVersion     int             `json:"protocolVersion"`
	ProductVersion      string          `json:"productVersion"`
	NodeID              identity.NodeID `json:"nodeId"`
	MyGoNodeID          string          `json:"mygoNodeId,omitempty"`
	MyGoNodeIDFormatted string          `json:"mygoNodeIdFormatted,omitempty"`
	DisplayName         string          `json:"displayName"`
	RemoteAccessEnabled bool            `json:"remoteAccessEnabled"`
	RemoteAccessError   string          `json:"remoteAccessError,omitempty"`
	PrivacyBlur         bool            `json:"privacyBlur"`
	LibraryCount        int             `json:"libraryCount"`
	GlobalWorks         int             `json:"globalWorks"`
	LocalWorks          int             `json:"localWorks"`
	TotalPeers          int             `json:"totalPeers"`
	OnlinePeers         int             `json:"onlinePeers"`
	ReviewPending       int             `json:"reviewPending"`
	SyncWarnings        int             `json:"syncWarnings"`
}

// CreateLibraryInput specifies a new local library to register.
type CreateLibraryInput struct {
	Name         string   `json:"name"`
	Roots        []string `json:"roots"`
	Mode         string   `json:"mode"`
	PathTemplate string   `json:"pathTemplate"`
}

// RegisterWorkInput creates or updates a local work, edition, and optional file
// in coordinated media.db -> catalog.db order.
type RegisterWorkInput struct {
	LibraryID    identity.LibraryID
	RawCode      string
	Title        string
	Synopsis     string
	EditionLabel string
	CutKind      string
	DurationMs   int64
	RootPath     string
	RelPath      string
	VideoCodec   string
	AudioCodec   string
	Container    string
	Width        int
	Height       int
	SizeBytes    int64
	Source       string
}

// CatalogSummary combines a deduplicated catalog entry with local metadata and
// user favorite state for one page of the library view.
type CatalogSummary struct {
	MediaID          identity.MediaID `json:"mediaId"`
	Namespace        string           `json:"namespace"`
	Code             string           `json:"code"`
	Title            string           `json:"title"`
	ReleaseDate      string           `json:"releaseDate,omitempty"`
	StudioName       string           `json:"studioName"`
	CoverAsset       string           `json:"coverAsset"`
	LocalAvailable   bool             `json:"localAvailable"`
	OfflineReason    string           `json:"offlineReason,omitempty"`
	OnlinePeerCount  int              `json:"onlinePeerCount"`
	OfflinePeerCount int              `json:"offlinePeerCount"`
	EditionCount     int              `json:"editionCount"`
	PartCount        int              `json:"partCount,omitempty"`
	Favored          bool             `json:"favored"`
	Rating           int              `json:"rating"`
	MetadataRevision int64            `json:"metadataRevision"`
	VideoCodec       string           `json:"videoCodec,omitempty"`
	HasAV1           bool             `json:"hasAv1,omitempty"`
	UpdatedAt        time.Time        `json:"updatedAt"`
}

// CatalogSummaryPage holds one paginated slice of CatalogSummary items.
type CatalogSummaryPage struct {
	Items []CatalogSummary `json:"items"`
	Total int              `json:"total"`
	Page  int              `json:"page"`
	Size  int              `json:"size"`
}

// EditionDetail pairs an Edition with its own isolated playback progress.
type EditionDetail struct {
	Edition  identity.Edition        `json:"edition"`
	Progress storage.EditionProgress `json:"progress"`
}

// WorkDetail is the complete view of one Work with separate Editions, Files,
// field locks, and user state.
type WorkDetail struct {
	Work         identity.Work              `json:"work"`
	Relations    storage.WorkRelations      `json:"relations"`
	Editions     []EditionDetail            `json:"editions"`
	Files        []identity.MediaFile       `json:"files"`
	FileStatuses map[identity.FileID]string `json:"fileStatuses,omitempty"`
	LockedFields []string                   `json:"lockedFields"`
	Favorite     storage.FavoriteRecord     `json:"favorite"`
}

// ErrInvalidCode is returned when a user-supplied catalog code contains
// control characters or exceeds the maximum supported length.
var ErrInvalidCode = errors.New("core: invalid catalog code")

// EditWorkInput carries user-authored metadata edits applied to a Work.
type EditWorkInput struct {
	Code            string   `json:"code,omitempty"`
	ClearCode       bool     `json:"clearCode,omitempty"`
	Title           string   `json:"title"`
	TranslatedTitle string   `json:"translatedTitle"`
	StudioName      string   `json:"studioName"`
	SeriesName      string   `json:"seriesName"`
	ReleaseDate     string   `json:"releaseDate"`
	Synopsis        string   `json:"synopsis"`
	Performers      []string `json:"performers"`
	ReplacePerfs    bool     `json:"replacePerformers"`
	Tags            []string `json:"tags"`
	ReplaceTags     bool     `json:"replaceTags"`
	LockEdited      bool     `json:"lockEdited"`
}

// Open initializes a Node from data directory dir, loading or creating node.json
// and opening the three isolated SQLite databases.
// Inputs: ctx, data directory dir, optional controllable clock.
// Returns: an initialized Node or an error.
func Open(ctx context.Context, dir string, clock func() time.Time) (*Node, error) {
	return OpenWithForeground(ctx, dir, clock, true)
}

// OpenWithForeground initializes the visibility policy before any watcher,
// periodic synchronization or advertising starts. Headless hosts can use Open.
func OpenWithForeground(ctx context.Context, dir string, clock func() time.Time, foreground bool) (*Node, error) {
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	cfg, err := config.LoadOrCreate(dir)
	if err != nil {
		return nil, err
	}
	if _, err := ApplyPendingDBRestore(dir); err != nil {
		return nil, fmt.Errorf("core: apply pending DB restore: %w", err)
	}
	st, err := storage.Open(ctx, dir, cfg.NodeID, clock)
	if err != nil {
		return nil, err
	}
	fe, err := fetch.NewEngine(ctx, st)
	if err != nil {
		_ = st.Close()
		return nil, err
	}
	fe.SetSpeedProfile(cfg.EffectiveFetchSpeed())
	pid, err := peer.LoadOrCreateIdentity(dir, cfg.NodeID)
	if err != nil {
		_ = st.Close()
		return nil, err
	}
	if localMyGoID, lerr := identity.LocalMyGoNodeID(); lerr == nil && !localMyGoID.IsZero() {
		hexID := localMyGoID.Hex()
		if cfg.MyGoNodeID != hexID {
			cfg.MyGoNodeID = hexID
			_ = config.Save(dir, cfg)
		}
	}
	pid.MyGoNodeID = identity.NormalizeMyGoNodeID(cfg.MyGoNodeID)
	bgCtx, bgCancel := context.WithCancel(context.Background())
	n := &Node{
		dir:                dir,
		cfg:                cfg,
		store:              st,
		fetchEng:           fe,
		peerID:             pid,
		streams:            streaming.NewManager(pid),
		clock:              clock,
		bgCtx:              bgCtx,
		peerSlots:          make(chan struct{}, 4),
		recoveryExtras:     make(chan struct{}, 4),
		mobileClient:       peer.DefaultDeviceKind() == storage.DeviceKindMobile,
		bgCancel:           bgCancel,
		appForeground:      &foreground,
		resumeUpdates:      make(chan struct{}, 1),
		pathUpdates:        make(chan struct{}, 1),
		statusUpdates:      make(chan struct{}, 1),
		bridgeUpdates:      bridgeQueue{wake: make(chan struct{}, 1)},
		syncWakePending:    map[identity.LibraryID]bool{},
		nameAnnounced:      map[identity.NodeID]string{},
		scanLocks:          map[identity.LibraryID]*sync.Mutex{},
		peerRTTAt:          map[identity.NodeID]time.Time{},
		optAutoRunning:     map[identity.LibraryID]bool{},
		fetchAutoRunning:   map[identity.LibraryID]bool{},
		fetchAutoLastRun:   map[identity.LibraryID]time.Time{},
		orgAutoRunning:     map[identity.LibraryID]bool{},
		orgAutoPending:     map[identity.LibraryID]bool{},
		orgAutoPendingMeta: map[identity.LibraryID]bool{},
		taskCancels:        map[string]context.CancelFunc{},
		taskPaused:         map[string]bool{},
		taskVerifyPaused:   map[string]bool{},
		taskLibs:           map[string]identity.LibraryID{},
		syncProgSubs:       map[uint64]func([]peersync.TransferProgress){},
		syncTasks:          map[string]*activeSyncTask{},
		subs:               map[uint64]func(Change){},
	}
	n.backfillAV1DeviceConfig(ctx)
	n.streams.SetPeerLookup(func(lctx context.Context, peerID identity.NodeID) (storage.PairedPeer, bool) {
		// Range requests need current trust and routes, never a catalog-wide work count.
		p, session, err := st.BeginPeerSession(lctx, peerID)
		if err != nil {
			return storage.PairedPeer{}, false
		}
		session.Close()
		return p, true
	})
	n.streams.SetNetworkManagerLookup(n.networkManager)
	n.streams.SetOnTicketEndpoint(func(mctx context.Context, rec storage.PairedPeer, ep storage.PeerEndpoint) {
		_ = st.TouchPeerEndpoint(mctx, rec, ep)
	})
	n.streams.SetLeaseAcquireFunc(n.AcquireNetworkLease)
	cfg = n.Config()
	ffmpegbin.Configure(cfg.FFmpegPath, dir)
	n.watcher = watcher.New(st, 5*time.Second, 2, func(wctx context.Context, libID identity.LibraryID) {
		if _, err := n.ScanLibrary(wctx, libID); err != nil {
			return
		}
		if lib, err := n.findLibrary(wctx, libID); err == nil {
			if lib.AutoFetch {
				n.triggerAutoFetch(libID, true)
			}
			if lib.SidecarsInLibrary() && !lib.OrganizeConfirmChanges {
				n.triggerAutoOrganize(libID, false)
			}
		}
		if pol, err := n.store.GetOptimizerPolicy(wctx, libID); err == nil && pol.Enabled {
			n.triggerAutoOptimize(libID)
		}
	})
	n.peersync = peersync.NewEngine(peersync.Options{
		Store:            st,
		LocalID:          pid,
		Config:           n.Config,
		Clock:            clock,
		IsPlaybackActive: n.IsPlaybackActive,
		CoverAssetPath:   n.CoverAssetPath,
		SyncUserdata:     n.syncUserdataForPeer,
		OnNotify:         n.onPeerSyncNotify,
		OnWarning:        n.onPeerSyncWarning,
		BeginTransfer:    n.BeginNetworkTask,
		ClientFactory: func(_ peer.Identity, rec storage.PairedPeer) *peer.SyncClient {
			cli := peer.NewSyncClientWithManager(n.PeerIdentity(), rec, n.networkManager())
			cli.SetOnEndpointWorked(func(ep storage.PeerEndpoint) { _ = st.TouchPeerEndpoint(n.bgCtx, rec, ep) })
			return cli
		},
		OnFileMutated:       n.onPeerSyncFileMutated,
		OnStateChanged:      n.notify,
		OnProgress:          n.onPeerSyncProgress,
		OnPeerRevokedRemote: func(peerID identity.NodeID) { n.handleRemotePeerRevoked(context.Background(), peerID, "") },
	})
	n.peerSrv = peer.NewServer(pid, cfg.DisplayName, st, func(pr storage.PairedPeer) {
		n.onBridgePeersUpdated(nil, nil)
		n.notify()
		if len(pr.EffectiveAddresses()) > 0 {
			n.syncNewPeerAsync(pr.NodeID)
		}
	})
	n.peerSrv.SetOnPeerUpdated(n.notify)
	n.peerSrv.SetOnUnpaired(func(peerID identity.NodeID, displayName string) {
		n.handleRemotePeerRevoked(context.Background(), peerID, displayName)
	})
	n.peerSrv.SetAdvertiseAddrs(cfg.PeerAdvertiseAddrs)
	n.peerSrv.SetMyGoNodeID(cfg.MyGoNodeID)
	n.peerSrv.SetBridgeStatusFunc(n.bridgeStatus)
	n.peerSrv.SetExtraEndpointsFunc(n.standaloneEndpoints)
	n.peerSrv.SetDeviceKind(peer.DefaultDeviceKind())
	n.peerSrv.SetPreferredAV1EncoderFunc(n.preferredAV1Encoder)
	n.peerSrv.SetCanTranscodeFunc(func() bool {
		_, _, ok := ffmpegbin.FindFFmpeg(n.Config().FFmpegPath, n.dir)
		return ok
	})
	n.Downloads = n.newDownloads()
	n.peerSrv.RegisterCatalogRoutes(n.CoverAssetPath)
	n.peerSrv.RegisterStreamRouteWithTransfer(n.ResolveLocalStreamFile, n.BeginNetworkTask)
	n.peersync.RegisterPeerRoutes(n.peerSrv)
	backup.RegisterPeerRoutesWithNotify(n.peerSrv, st, n.ResolveLocalStreamFile, n.notify)
	optimizer.MountWorkerRoutesWithOptions(n.peerSrv, st, filepath.Join(dir, "cache", "av1-worker"), n.ProbeAV1Encoders, func(rep optimizer.ProbeReport) optimizer.Runner {
		return optimizer.FFmpegRunner{
			FFmpegBin:  rep.FFmpegPath,
			HasLibVMAF: rep.HasLibVMAF,
			HasSSIM:    rep.HasSSIM,
			BitDepth10: rep.EncoderBitDepth10(rep.Preferred),
			MaxThreads: n.Config().EffectiveAV1MaxThreads(),
		}
	}, optimizer.WorkerOptions{
		MaxThreads: cfg.EffectiveAV1MaxThreads(),
	})
	n.peerSrv.RegisterManageRoute(n.handleInboundManageTrigger)
	n.discovery = peer.NewDiscovery(pid, cfg.DisplayName, peer.DefaultDiscoveryPort, n.peerSrv.Addr)
	if !foreground {
		n.SetForeground(false)
	}
	// Clean zombie tasks, reconcile interrupted file-safety journals, deleted
	// offline files, media.db <-> catalog.db drift, and expired caches before
	// accepting peer requests. Startup never auto-resumes paused sync guards.
	_, _ = st.CleanupStaleRunningTasks(ctx, "interrupted")
	optimizer.RecoverInterrupted(ctx, st)
	organize.RecoverInterrupted(ctx, st)
	_ = n.peersync.Startup(ctx)
	n.ReconcileOfflineCache(ctx)
	_, _ = st.ReidentifyUncodedWorks(ctx)
	_, _ = st.CanonicalizeCodedWorks(ctx)
	_, _ = st.ConsolidateAllMultiPartWorks(ctx)
	_, _ = st.ReconcileCatalog(ctx)
	_, _ = st.PurgeExpiredCaches(ctx)
	_, _, _ = optimizer.PurgeExpiredRecoveries(ctx, st)
	if _, err := os.Stat(filepath.Join(dir, "db", ".schema-upgrading")); errors.Is(err, os.ErrNotExist) {
		_, _, _ = updater.PruneBackups(dir, updater.DefaultMaxBackups)
	}
	if cfg.RemoteAccessEnabled {
		// A failed listener must not prevent local access to the library.
		_ = n.configureListener(n.bgCtx, true, cfg.PeerListenAddr)
	}
	n.runRoutineLoop(n.watcher.Run)
	n.runRoutineLoop(n.resumeLoop)
	n.runRoutineLoop(n.runBackgroundFetchLoop)
	n.RunNodeTask(n.networkEvents)
	n.RunNodeTask(n.bridgeLoop)
	if foreground {
		n.announceDisplayNameAsync()
	}
	return n, nil
}

// Close stops background tasks, cancels in-flight task contexts, closes stream
// transports and peer networking, and closes the node's databases.
func (n *Node) Close() error {
	n.syncWakeMu.Lock()
	n.syncWakeClosed = true
	n.syncWakeMu.Unlock()
	n.fetchAutoMu.Lock()
	n.fetchAutoClosed = true
	n.fetchAutoMu.Unlock()
	n.orgAutoMu.Lock()
	n.orgAutoClosed = true
	n.orgAutoMu.Unlock()
	if n.bgCancel != nil {
		n.bgCancel()
	}
	n.taskMu.Lock()
	cancels := make([]context.CancelFunc, 0, len(n.taskCancels))
	for _, fn := range n.taskCancels {
		if fn != nil {
			cancels = append(cancels, fn)
		}
	}
	n.taskCancels = map[string]context.CancelFunc{}
	n.taskPaused = map[string]bool{}
	n.taskVerifyPaused = map[string]bool{}
	n.taskLibs = map[string]identity.LibraryID{}
	n.taskMu.Unlock()
	for _, fn := range cancels {
		fn()
	}
	if n.streams != nil {
		n.streams.Close()
	}
	n.networkMu.Lock()
	n.releaseManagerLeases()
	clear(n.leases)
	n.mu.Lock()
	nm := n.network
	n.network = nil
	n.mu.Unlock()
	if nm != nil {
		nm.Close()
	}
	n.networkMu.Unlock()
	n.listenerMu.Lock()
	if n.discovery != nil {
		n.discovery.Close()
	}
	var stopErr error
	if n.peerSrv != nil {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		stopErr = n.peerSrv.Stop(shutCtx)
		cancel()
	}
	n.listenerMu.Unlock()
	// Forced socket closure does not imply a handler has released its database
	// references. Wait outside listenerMu so canceled handlers can finish.
	if stopErr != nil {
		_ = n.peerSrv.Stop(context.Background())
	}
	n.syncWakeWg.Wait()
	if n.peersync != nil {
		n.peersync.Close()
	}
	n.fetchAutoWg.Wait()
	n.orgAutoWg.Wait()
	return errors.Join(stopErr, n.store.Close())
}

// Config returns a copy of the current node configuration.
func (n *Node) Config() config.NodeConfig {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.cfg
}

// Store returns the underlying triple-database store.
func (n *Node) Store() *storage.Store { return n.store }

// DataDir returns the node's root configuration and database directory.
func (n *Node) DataDir() string { return n.dir }

// SetSecretStore attaches an OS credential store for persisting optional Fetch
// API keys and cookies outside SQLite and config files.
func (n *Node) SetSecretStore(s *platform.SecretStore) {
	n.mu.Lock()
	n.secrets = s
	n.mu.Unlock()
}

// SecretsBackedByOS reports whether an OS credential store is attached.
func (n *Node) SecretsBackedByOS() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.secrets != nil
}

// SetTaskNotifier registers an optional callback for redacted task events.
func (n *Node) SetTaskNotifier(fn TaskNotifier) {
	n.mu.Lock()
	n.taskNotifier = fn
	n.mu.Unlock()
}

func (n *Node) emitTaskNotification(kind, title, status string, count int) {
	n.mu.RLock()
	fn := n.taskNotifier
	n.mu.RUnlock()
	if fn != nil {
		fn(kind, title, status, count)
	}
}

// SetResourceProbe registers a callback returning host battery and idle status.
func (n *Node) SetResourceProbe(fn func() ResourceSnapshot) {
	n.mu.Lock()
	n.resourceProbe = fn
	n.mu.Unlock()
}

func (n *Node) resourceSnapshot() ResourceSnapshot {
	n.mu.RLock()
	fn := n.resourceProbe
	n.mu.RUnlock()
	if fn == nil {
		return ResourceSnapshot{}
	}
	return fn()
}

// SetPlaybackActive informs the node whether interactive video playback is
// currently running so background AV1 optimization defers automatically.
func (n *Node) SetPlaybackActive(active bool) {
	n.mu.Lock()
	n.playbackActive = active
	n.mu.Unlock()
}

// IsPlaybackActive reports whether local or remote playback is currently active.
func (n *Node) IsPlaybackActive() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.playbackActive
}

// ChangeKind identifies which view may need to be read after a notification.
type ChangeKind uint32

const (
	DataChanged        ChangeKind = 1 << iota // Persistent state or an unclassified legacy change.
	NetworkChanged                            // In-memory network projection only.
	RecoveryChanged                           // In-memory foreground catalog activity.
	PeerCatalogChanged                        // Peer catalog or its outbound availability was refreshed.
)

// Change names the changed domain and its node-local publication revision.
type Change struct {
	Kind     ChangeKind
	Revision uint64
}

// Subscribe preserves the original unfiltered notification contract.
func (n *Node) Subscribe(fn func()) func() {
	return n.SubscribeChanges(func(Change) { fn() })
}

// SubscribeChanges runs callbacks outside the node lock and returns an unsubscribe function.
// Notifications may overlap. Merge pending kinds and read the newest state on the UI owner.
func (n *Node) SubscribeChanges(fn func(Change)) func() {
	n.mu.Lock()
	if n.subs == nil {
		n.subs = make(map[uint64]func(Change))
	}
	n.subSeq++
	id := n.subSeq
	n.subs[id] = fn
	n.mu.Unlock()
	return func() {
		n.mu.Lock()
		delete(n.subs, id)
		n.mu.Unlock()
	}
}

// notify reports an ordinary data update.
func (n *Node) notify() { n.publishChange(DataChanged) }

// publishChange advances a revision even when no view is attached.
func (n *Node) publishChange(kind ChangeKind) {
	n.mu.Lock()
	n.changeRevision++
	change := Change{Kind: kind, Revision: n.changeRevision}
	list := make([]func(Change), 0, len(n.subs))
	for _, fn := range n.subs {
		list = append(list, fn)
	}
	n.mu.Unlock()
	for _, fn := range list {
		fn(change)
	}
}

// Status gathers live node metadata and database counts.
func (n *Node) Status(ctx context.Context) (NodeStatus, error) {
	cfg := n.Config()
	libs, err := n.store.ListLibraries(ctx)
	if err != nil {
		return NodeStatus{}, err
	}
	globalWorks, localWorks, err := n.store.CatalogCounts(ctx)
	if err != nil {
		return NodeStatus{}, err
	}
	peers, err := n.store.PeerStats(ctx)
	if err != nil {
		return NodeStatus{}, err
	}
	pending, err := n.store.CountReviewPending(ctx)
	if err != nil {
		return NodeStatus{}, err
	}
	return NodeStatus{
		ProtocolVersion:     ProtocolVersion,
		ProductVersion:      domain.Current().Version,
		NodeID:              cfg.NodeID,
		MyGoNodeID:          cfg.MyGoNodeID,
		MyGoNodeIDFormatted: identity.FormatMyGoNodeID(cfg.MyGoNodeID),
		DisplayName:         cfg.DisplayName,
		RemoteAccessEnabled: n.PeerListenAddr() != "",
		RemoteAccessError:   n.RemoteAccessError(),
		PrivacyBlur:         cfg.PrivacyBlur,
		LibraryCount:        len(libs),
		GlobalWorks:         globalWorks,
		LocalWorks:          localWorks,
		TotalPeers:          peers.TotalPeers,
		OnlinePeers:         peers.OnlinePeers,
		ReviewPending:       pending,
		SyncWarnings:        n.countSyncWarnings(ctx),
	}, nil
}

// CreateLibrary validates root directories and registers a new local library.
// Notes: Mode defaults to storage.ModeIndexOnly when omitted.
func (n *Node) CreateLibrary(ctx context.Context, in CreateLibraryInput) (storage.Library, error) {
	name := strings.TrimSpace(in.Name)
	if name == "" {
		return storage.Library{}, errors.New("core: library name is required")
	}
	if len(in.Roots) == 0 {
		return storage.Library{}, errors.New("core: at least one root folder is required")
	}
	cleanRoots := make([]string, 0, len(in.Roots))
	for _, r := range in.Roots {
		abs, err := filepath.Abs(strings.TrimSpace(r))
		if err != nil {
			return storage.Library{}, err
		}
		info, err := os.Stat(abs)
		if err != nil || !info.IsDir() {
			return storage.Library{}, fmt.Errorf("core: library root %q is not an accessible directory", r)
		}
		cleanRoots = append(cleanRoots, filepath.Clean(abs))
	}
	mode := in.Mode
	if mode != storage.ModeOrganize {
		mode = storage.ModeIndexOnly
	}
	lib, err := n.store.CreateLibrary(ctx, storage.Library{
		Name:         name,
		Roots:        cleanRoots,
		Mode:         mode,
		PathTemplate: in.PathTemplate,
	})
	if err != nil {
		return storage.Library{}, err
	}
	n.watcher.RootsChanged()
	n.notify()
	return lib, nil
}

// ListLibraries returns all configured local libraries.
func (n *Node) ListLibraries(ctx context.Context) ([]storage.Library, error) {
	return n.store.ListLibraries(ctx)
}

// RegisterWork commits a work, edition, and optional local media file to
// media.db first, then updates the lightweight catalog.db entry with the new
// metadata revision.
func (n *Node) RegisterWork(ctx context.Context, in RegisterWorkInput) (identity.Work, identity.Edition, identity.MediaFile, error) {
	parsed := identity.ParseCode(in.RawCode)
	var mid identity.MediaID
	var err error
	if parsed.Matched {
		mid, err = identity.MediaIDForCode(parsed.Namespace, parsed.Code)
		if err != nil {
			return identity.Work{}, identity.Edition{}, identity.MediaFile{}, err
		}
	} else {
		mid = identity.NewLocalMediaID()
	}

	rawCodes := []string{}
	if strings.TrimSpace(in.RawCode) != "" {
		rawCodes = []string{strings.TrimSpace(in.RawCode)}
	}
	src := in.Source
	if src == "" {
		src = storage.SourceUser
	}
	w, err := n.store.UpsertWork(ctx, storage.WorkMetadataUpdate{
		MediaID:   mid,
		Namespace: parsed.Namespace,
		Code:      parsed.Code,
		RawCodes:  rawCodes,
		Title:     in.Title,
		Synopsis:  in.Synopsis,
		Source:    src,
	})
	if err != nil {
		return identity.Work{}, identity.Edition{}, identity.MediaFile{}, err
	}

	label := strings.TrimSpace(in.EditionLabel)
	if label == "" {
		label = "Original"
	}
	ed, err := n.store.AddEdition(ctx, identity.Edition{
		MediaID:    w.MediaID,
		Label:      label,
		CutKind:    in.CutKind,
		DurationMs: in.DurationMs,
	})
	if err != nil {
		return identity.Work{}, identity.Edition{}, identity.MediaFile{}, err
	}

	var mf identity.MediaFile
	if in.RelPath != "" && in.LibraryID != "" {
		mf, err = n.store.AddMediaFile(ctx, identity.MediaFile{
			MediaID:    w.MediaID,
			EditionID:  ed.EditionID,
			LibraryID:  in.LibraryID,
			RootPath:   in.RootPath,
			RelPath:    in.RelPath,
			SizeBytes:  in.SizeBytes,
			DurationMs: in.DurationMs,
			VideoCodec: in.VideoCodec,
			AudioCodec: in.AudioCodec,
			Container:  in.Container,
			Width:      in.Width,
			Height:     in.Height,
			Available:  true,
		})
		if err != nil {
			return identity.Work{}, identity.Edition{}, identity.MediaFile{}, err
		}
	}

	if _, err := n.store.UpsertLocalCatalogEntry(ctx, w.MediaID, in.LibraryID, w.Namespace, w.Code, storage.AvailabilityAvailable, w.MetadataRevision); err != nil {
		return identity.Work{}, identity.Edition{}, identity.MediaFile{}, err
	}
	n.notify()
	return w, ed, mf, nil
}

// ListCatalogPage queries one paginated slice of deduplicated global works and
// hydrates only that page with local metadata and user favorite status.
func (n *Node) ListCatalogPage(ctx context.Context, q storage.CatalogQuery) (CatalogSummaryPage, error) {
	return n.listCatalogPage(ctx, q, nil)
}

// listCatalogPage reads local and cached rows before any remote hydration.
func (n *Node) listCatalogPage(ctx context.Context, q storage.CatalogQuery, preview func(CatalogSummaryPage)) (CatalogSummaryPage, error) {
	page, err := n.store.QueryGlobalCatalog(ctx, q)
	if err != nil {
		return CatalogSummaryPage{}, err
	}
	ids := make([]identity.MediaID, len(page.Items))
	for i, it := range page.Items {
		ids[i] = it.MediaID
	}
	works, err := n.store.ListWorksByIDs(ctx, ids)
	if err != nil {
		return CatalogSummaryPage{}, err
	}

	roots, _ := n.loadLibraryRootMap(ctx)
	out := make([]CatalogSummary, 0, len(page.Items))
	var remoteNeedsHydrate []identity.MediaID
	for _, it := range page.Items {
		w, hasLocal := works[it.MediaID]
		eds, _ := n.store.ListEditions(ctx, it.MediaID)
		fav, _ := n.store.GetFavorite(ctx, it.MediaID)
		rel, _ := n.store.GetWorkRelations(ctx, it.MediaID)
		localFiles, _ := n.store.ListMediaFiles(ctx, it.MediaID)
		title := w.Title
		studio := rel.StudioName
		edCount := len(eds)
		partCount := maxPartCount(eds, localFiles)
		var codec string
		var hasAV1 bool
		for _, lf := range localFiles {
			if !lf.Available {
				continue
			}
			c := strings.ToLower(strings.TrimSpace(lf.VideoCodec))
			if codec == "" && c != "" {
				codec = c
			}
			if c == "av1" || c == "av01" {
				hasAV1 = true
				codec = "av1"
			}
		}
		if !hasLocal || title == "" {
			if cached, ok := n.lookupCachedRemoteSummary(ctx, it.MediaID, it.MetadataRevision); ok {
				if w.ReleaseDate == "" {
					w.ReleaseDate = cached.ReleaseDate
				}
				if title == "" {
					title = cached.Title
				}
				if studio == "" {
					studio = cached.StudioName
				}
				if edCount == 0 {
					edCount = cached.EditionCount
				}
				if cached.HasAV1 {
					hasAV1 = true
				}
				if codec == "" {
					codec = cached.VideoCodec
				}
			} else if it.OnlinePeerCount > 0 {
				remoteNeedsHydrate = append(remoteNeedsHydrate, it.MediaID)
			}
		}
		code := it.Code
		// An otherwise valid summary cached by an older client has no release date.
		if q.Sort == "year" && w.ReleaseDate == "" {
			w.ReleaseDate = q.Keys[it.MediaID]
		}
		if code == "" && hasLocal {
			code = w.Code
		}
		if title == "" {
			title = code
		}
		out = append(out, CatalogSummary{
			MediaID:          it.MediaID,
			Namespace:        it.Namespace,
			Code:             code,
			Title:            title,
			ReleaseDate:      w.ReleaseDate,
			StudioName:       studio,
			CoverAsset:       w.CoverAsset,
			LocalAvailable:   it.LocalAvailable,
			OfflineReason:    classifyCatalogOfflineReason(it.LocalAvailable, it.OnlinePeerCount, it.OfflinePeerCount, localFiles, roots),
			OnlinePeerCount:  it.OnlinePeerCount,
			OfflinePeerCount: it.OfflinePeerCount,
			EditionCount:     edCount,
			PartCount:        partCount,
			Favored:          fav.Favored,
			Rating:           fav.Rating,
			MetadataRevision: it.MetadataRevision,
			VideoCodec:       codec,
			HasAV1:           hasAV1,
			UpdatedAt:        it.UpdatedAt,
		})
	}
	if len(remoteNeedsHydrate) > 0 {
		if preview != nil && ctx.Err() == nil {
			preview(CatalogSummaryPage{Items: slices.Clone(out), Total: page.Total, Page: page.Page, Size: page.Size})
		}
		n.hydrateRemoteSummaries(ctx, remoteNeedsHydrate, out)
	}
	return CatalogSummaryPage{
		Items: out,
		Total: page.Total,
		Page:  page.Page,
		Size:  page.Size,
	}, nil
}

// GetWorkDetail loads a work's metadata, separate editions with independent
// progress, local media files, locked fields, and favorite state. If the work
// is absent locally but advertised by an online peer, full metadata is fetched
// on demand over mTLS 1.3 (never exposing remote disk paths).
func (n *Node) GetWorkDetail(ctx context.Context, mediaID identity.MediaID) (WorkDetail, error) {
	w, err := n.store.GetWork(ctx, mediaID)
	if err != nil {
		if remote, rerr := n.fetchRemoteWorkDetail(ctx, mediaID); rerr == nil {
			return remote, nil
		}
		return WorkDetail{}, err
	}
	eds, err := n.store.ListEditions(ctx, mediaID)
	if err != nil {
		return WorkDetail{}, err
	}
	files, err := n.store.ListMediaFiles(ctx, mediaID)
	if err != nil {
		return WorkDetail{}, err
	}
	n.pullUserdataForMediaBounded(ctx, mediaID, 2*time.Second)
	edDurFallback := singlePartFileDurations(files)
	edDetails := make([]EditionDetail, 0, len(eds))
	for _, ed := range eds {
		if ed.DurationMs <= 0 && ed.PartCount <= 1 {
			if d := edDurFallback[ed.EditionID]; d > 0 {
				ed.DurationMs = d
			}
		}
		prog, err := n.ResolveEditionProgress(ctx, mediaID, ed, ed.EditionID)
		if err != nil {
			return WorkDetail{}, err
		}
		edDetails = append(edDetails, EditionDetail{Edition: ed, Progress: prog})
	}
	locks, err := n.store.ListFieldLocks(ctx, mediaID)
	if err != nil {
		return WorkDetail{}, err
	}
	fav, err := n.store.GetFavorite(ctx, mediaID)
	if err != nil {
		return WorkDetail{}, err
	}
	rel, err := n.store.GetWorkRelations(ctx, mediaID)
	if err != nil {
		return WorkDetail{}, err
	}
	var fileStatuses map[identity.FileID]string
	if len(files) > 0 {
		roots, _ := n.loadLibraryRootMap(ctx)
		for _, f := range files {
			if st := classifyLocalFileUnavailable(f.Available, f.FileRole, f.LibraryID, f.RootPath, roots); st != "" {
				if fileStatuses == nil {
					fileStatuses = map[identity.FileID]string{}
				}
				fileStatuses[f.FileID] = st
			}
		}
	}
	return WorkDetail{
		Work:         w,
		Relations:    rel,
		Editions:     edDetails,
		Files:        files,
		FileStatuses: fileStatuses,
		LockedFields: locks,
		Favorite:     fav,
	}, nil
}

// SetFieldLock locks or unlocks one metadata field on mediaID.
func (n *Node) SetFieldLock(ctx context.Context, mediaID identity.MediaID, field string, locked bool) error {
	if err := n.store.SetFieldLock(ctx, mediaID, field, locked); err != nil {
		return err
	}
	n.notifyPeersForMedia(ctx, mediaID, "metadata")
	n.notify()
	return nil
}

// SetFavorite updates favorite, rating, and note for mediaID in userdata.db.
func (n *Node) SetFavorite(ctx context.Context, mediaID identity.MediaID, favored bool, rating int, note string) (storage.FavoriteRecord, error) {
	rec, err := n.store.SetFavorite(ctx, mediaID, favored, rating, note)
	if err != nil {
		return storage.FavoriteRecord{}, err
	}
	n.notify()
	return rec, nil
}

// UpdateEditionProgress saves playback position strictly for one EditionID,
// flushing userdata_oplog unconditionally so explicit saves (pause, seek,
// close, and API updates) always replicate to paired devices.
func (n *Node) UpdateEditionProgress(ctx context.Context, mediaID identity.MediaID, editionID identity.EditionID, positionMs, durationMs int64, completed bool) (storage.EditionProgress, error) {
	return n.UpdateEditionProgressWithOpts(ctx, mediaID, editionID, positionMs, durationMs, completed, storage.EditionProgressOptions{ForceFlush: true})
}

// UpdateEditionProgressWithOpts saves playback position strictly for one
// EditionID using explicit storage options (periodic background playback ticks
// pass ForceFlush=false to coalesce high-frequency oplog writes).
func (n *Node) UpdateEditionProgressWithOpts(ctx context.Context, mediaID identity.MediaID, editionID identity.EditionID, positionMs, durationMs int64, completed bool, opts storage.EditionProgressOptions) (storage.EditionProgress, error) {
	p, err := n.store.RecordEditionProgressWithOpts(ctx, mediaID, editionID, positionMs, durationMs, completed, opts)
	if err != nil {
		return storage.EditionProgress{}, err
	}
	n.notify()
	return p, nil
}

// SetPrivacyBlur persists the node's privacy blur setting.
func (n *Node) SetPrivacyBlur(enabled bool) error {
	n.mu.Lock()
	cfg := n.cfg
	cfg.PrivacyBlur = enabled
	if err := config.Save(n.dir, cfg); err != nil {
		n.mu.Unlock()
		return err
	}
	n.cfg = cfg
	n.mu.Unlock()
	n.notify()
	return nil
}

// ResolveLocalStreamFile validates fileID, confirms the resolved file lies
// strictly inside its registered library root (after symlink evaluation), and
// returns the safe absolute path and MIME type for streaming.
// Inputs: ctx and untrusted FileID.
// Returns: absolute file path, MIME content type, or ErrAccessDenied / error.
// Notes: prevents path traversal and symlink escapes out of registered roots.
func (n *Node) ResolveLocalStreamFile(ctx context.Context, fileID identity.FileID) (string, string, error) {
	if !identity.ValidID(string(fileID)) {
		return "", "", fmt.Errorf("%w: invalid FileID", ErrAccessDenied)
	}
	mf, err := n.store.GetMediaFile(ctx, fileID)
	if err != nil {
		return "", "", err
	}
	if !mf.Available {
		return "", "", fmt.Errorf("%w: file unavailable", ErrAccessDenied)
	}

	libs, err := n.store.ListLibraries(ctx)
	if err != nil {
		return "", "", err
	}
	var allowedRoot string
	for _, lib := range libs {
		if lib.LibraryID != mf.LibraryID {
			continue
		}
		for _, r := range lib.Roots {
			if filepath.Clean(r) == filepath.Clean(mf.RootPath) {
				allowedRoot = r
				break
			}
		}
	}
	if allowedRoot == "" {
		return "", "", fmt.Errorf("%w: root not registered", ErrAccessDenied)
	}

	realRoot, err := filepath.EvalSymlinks(allowedRoot)
	if err != nil {
		return "", "", fmt.Errorf("%w: resolve root: %v", ErrAccessDenied, err)
	}
	candidate := filepath.Join(realRoot, filepath.FromSlash(mf.RelPath))
	realFile, err := filepath.EvalSymlinks(candidate)
	if err != nil {
		return "", "", err
	}
	rel, err := filepath.Rel(realRoot, realFile)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", "", fmt.Errorf("%w: symlink or path escape blocked", ErrAccessDenied)
	}
	info, err := os.Stat(realFile)
	if err != nil || info.IsDir() {
		return "", "", fmt.Errorf("%w: not a regular file", ErrAccessDenied)
	}

	ext := strings.ToLower(filepath.Ext(realFile))
	ct := mime.TypeByExtension(ext)
	if ct == "" || ct == "application/octet-stream" {
		ct = fallbackVideoMIME(ext)
	}
	return realFile, ct, nil
}

func fallbackVideoMIME(ext string) string {
	switch ext {
	case ".mp4", ".m4v":
		return "video/mp4"
	case ".mkv":
		return "video/x-matroska"
	case ".webm":
		return "video/webm"
	case ".mov":
		return "video/quicktime"
	case ".ts", ".m2ts":
		return "video/mp2t"
	case ".avi":
		return "video/x-msvideo"
	case ".wmv":
		return "video/x-ms-wmv"
	case ".flv":
		return "video/x-flv"
	case ".mpg", ".mpeg", ".vob":
		return "video/mpeg"
	case ".3gp":
		return "video/3gpp"
	default:
		return "application/octet-stream"
	}
}

func singlePartFileDurations(files []identity.MediaFile) map[identity.EditionID]int64 {
	out := map[identity.EditionID]int64{}
	multi := map[identity.EditionID]bool{}
	count := map[identity.EditionID]int{}
	for _, f := range files {
		if f.EditionID == "" {
			continue
		}
		if f.PartNumber > 1 {
			multi[f.EditionID] = true
			delete(out, f.EditionID)
			continue
		}
		if f.PartNumber == 1 {
			count[f.EditionID]++
			if count[f.EditionID] > 1 {
				multi[f.EditionID] = true
				delete(out, f.EditionID)
				continue
			}
		}
		if !multi[f.EditionID] && f.DurationMs > out[f.EditionID] {
			out[f.EditionID] = f.DurationMs
		}
	}
	return out
}

// libraryScanLock returns the per-library mutex serializing concurrent scans
// and deletion of libraryID so the watcher and manual scans never race.
func (n *Node) libraryScanLock(libraryID identity.LibraryID) *sync.Mutex {
	n.scanMu.Lock()
	defer n.scanMu.Unlock()
	if n.scanLocks == nil {
		n.scanLocks = map[identity.LibraryID]*sync.Mutex{}
	}
	lk, ok := n.scanLocks[libraryID]
	if !ok {
		lk = &sync.Mutex{}
		n.scanLocks[libraryID] = lk
	}
	return lk
}

func (n *Node) isOfflineCacheLibrary(lib storage.Library) bool {
	offlineDir := filepath.Clean(filepath.Join(n.dir, "cache", "offline"))
	for _, r := range lib.Roots {
		if filepath.Clean(r) == offlineDir {
			return true
		}
	}
	return false
}

// ScanLibrary runs a fast-hash-first incremental scan of one registered local
// library, serialized by a per-library mutex and tracked in Task Center with
// throttled progress updates, cancellation, and #21 root-guard wiring.
// Inputs: ctx and libraryID.
// Returns: ScanReport or an error if the library does not exist or scanning fails.
// Side effects: updates media.db, catalog.db, tasks, caches companion posters,
// trips sync library guards on unhealthy/mass-deleted roots, and notifies subscribers.
func (n *Node) ScanLibrary(ctx context.Context, libraryID identity.LibraryID) (scanner.ScanReport, error) {
	return n.scanLibraryWithHash(ctx, libraryID, false)
}

// ScanLibraryFullHash runs an incremental scan of libraryID computing full
// streaming SHA-256 hashes for new, changed, or unhashed files.
// Inputs: ctx and libraryID.
// Returns: ScanReport or an error.
func (n *Node) ScanLibraryFullHash(ctx context.Context, libraryID identity.LibraryID) (scanner.ScanReport, error) {
	return n.scanLibraryWithHash(ctx, libraryID, true)
}

func (n *Node) scanLibraryWithHash(ctx context.Context, libraryID identity.LibraryID, computeFullHash bool) (scanner.ScanReport, error) {
	if _, err := n.store.GetLibrary(ctx, libraryID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return scanner.ScanReport{}, fmt.Errorf("core: library %q not found", libraryID)
		}
		return scanner.ScanReport{}, err
	}
	if err := ctx.Err(); err != nil {
		return scanner.ScanReport{}, err
	}

	lk := n.libraryScanLock(libraryID)
	lk.Lock()
	defer lk.Unlock()

	if err := ctx.Err(); err != nil {
		return scanner.ScanReport{}, err
	}
	lib, err := n.store.GetLibrary(ctx, libraryID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return scanner.ScanReport{}, fmt.Errorf("core: library %q not found", libraryID)
		}
		return scanner.ScanReport{}, err
	}

	task, _ := n.store.CreateTask(ctx, storage.TaskRecord{
		Kind:      "scan",
		Title:     "Scan · " + lib.Name,
		Detail:    "Discovering files",
		Status:    "running",
		LibraryID: string(libraryID),
	})
	n.notify()

	taskCtx, cleanup := n.registerTaskForLibrary(ctx, task.TaskID, libraryID)
	defer cleanup()

	var progMu sync.Mutex
	lastPhase := ""
	lastPct := -1
	var lastUpdate time.Time

	rep, err := scanner.ScanLibraryWithOptions(taskCtx, n.store, lib, scanner.ScanOptions{
		ComputeFullHash:  computeFullHash,
		ProgressInterval: 250 * time.Millisecond,
		Now:              n.clock,
		OnProgress: func(p scanner.ScanProgress) {
			if task.TaskID == "" {
				return
			}
			if n.isTaskPaused(task.TaskID) {
				_ = n.waitIfTaskPaused(taskCtx, task.TaskID)
				if taskCtx.Err() != nil {
					return
				}
			}
			now := time.Now()
			progMu.Lock()
			changed := p.Phase != lastPhase || p.Phase == scanner.PhaseDone ||
				(p.Percent != lastPct && now.Sub(lastUpdate) >= 200*time.Millisecond)
			if changed {
				lastPhase = p.Phase
				lastPct = p.Percent
				lastUpdate = now
			}
			progMu.Unlock()
			if !changed || n.isTaskPaused(task.TaskID) {
				return
			}
			detail := fmt.Sprintf("%s · %d / %d", p.Phase, p.Done, p.Total)
			_ = n.store.UpdateTask(context.Background(), task.TaskID, "running", detail, p.Percent, "")
			n.notify()
		},
		OnRootGuard: func(root string, h safefs.RootHealth, expected, missing int) {
			if n.peersync == nil {
				return
			}
			rootHash := h.RootHash
			if rootHash == "" {
				rootHash = hashRootPath(root)
			}
			gctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if prev, found, gerr := n.store.GetSyncLibraryGuard(gctx, libraryID); gerr == nil && found &&
				prev.Paused && prev.Reason == h.Reason && prev.DetailCode == h.DetailCode && prev.ObservedMissing == missing {
				return
			}
			_, _ = n.peersync.TripLibraryGuard(gctx, libraryID, h.Reason, h.DetailCode, "", rootHash, expected, missing)
		},
	})
	if err != nil {
		status := "failed"
		if errors.Is(err, context.Canceled) || errors.Is(taskCtx.Err(), context.Canceled) {
			status = "cancelled"
		}
		if task.TaskID != "" {
			_ = n.store.UpdateTask(context.Background(), task.TaskID, status, storage.RedactLog(err.Error()), -1, err.Error())
		}
		n.notify()
		return rep, err
	}

	status := "completed"
	if rep.SkippedErrors > 0 || rep.GuardedRoots > 0 {
		status = "needs_attention"
	}
	var logLines []string
	for i, se := range rep.Errors {
		if i >= 20 {
			logLines = append(logLines, fmt.Sprintf("... and %d more errors", len(rep.Errors)-20))
			break
		}
		if se.RelPath != "" {
			logLines = append(logLines, filepath.Base(se.RelPath)+": "+se.Message)
		} else {
			logLines = append(logLines, se.Message)
		}
	}
	detail := fmt.Sprintf("Scanned %d · Added %d · Updated %d", rep.ScannedFiles, rep.AddedWorks, rep.UpdatedWorks)
	if rep.GuardedRoots > 0 {
		detail += fmt.Sprintf(" · Guarded roots %d", rep.GuardedRoots)
	}
	if task.TaskID != "" {
		_ = n.store.UpdateTask(context.Background(), task.TaskID, status, detail, 100, strings.Join(logLines, "\n"))
	}
	n.notify()
	if rep.AddedWorks > 0 || rep.UpdatedWorks > 0 || rep.TombstonesEmitted > 0 {
		n.notifyPeersIfReady(ctx, libraryID, "files")
	}
	if rep.AddedWorks > 0 && lib.AutoFetch {
		n.triggerAutoFetch(libraryID, true)
	}
	if (rep.AddedWorks > 0 || rep.UpdatedWorks > 0) && lib.SidecarsInLibrary() && !lib.OrganizeConfirmChanges {
		n.triggerAutoOrganize(libraryID, false)
	}
	return rep, nil
}

// ScanAllLibraries incrementally scans every registered user library in order,
// skipping the managed offline cache library. Each library runs under its own
// scan mutex and Task Center job.
// Returns: aggregated ScanReport or an error.
func (n *Node) ScanAllLibraries(ctx context.Context) (scanner.ScanReport, error) {
	libs, err := n.store.ListLibraries(ctx)
	if err != nil {
		return scanner.ScanReport{}, err
	}
	var total scanner.ScanReport
	for _, lib := range libs {
		if err := ctx.Err(); err != nil {
			return total, err
		}
		if n.isOfflineCacheLibrary(lib) {
			continue
		}
		rep, err := n.ScanLibrary(ctx, lib.LibraryID)
		if err != nil {
			return total, err
		}
		total.Add(rep)
	}
	return total, nil
}

// SearchWorks queries local works in media.db using full-text search and entity
// facets (studio, performer, series, tag), then hydrates the matching page with
// catalog availability and user state.
func (n *Node) SearchWorks(ctx context.Context, f storage.WorkFilter) (CatalogSummaryPage, error) {
	page := f.Page
	if page < 1 {
		page = 1
	}
	size := f.PageSize
	if size <= 0 || size > 100 {
		size = 48
	}
	ids, total, err := n.store.QueryWorksFiltered(ctx, f)
	if err != nil {
		return CatalogSummaryPage{}, err
	}
	roots, _ := n.loadLibraryRootMap(ctx)
	out, err := n.hydrateLocalWorkSummaries(ctx, ids, roots)
	if err != nil {
		return CatalogSummaryPage{}, err
	}
	return CatalogSummaryPage{
		Items: out,
		Total: total,
		Page:  page,
		Size:  size,
	}, nil
}

// MergeWorks merges sourceIDs into targetID (preserving all files, metadata,
// locks, external identities, and user data without deleting files on disk),
// consolidates compatible multi-part editions, and notifies subscribers.
// Inputs: ctx, targetID (surviving work), and sourceIDs to fold into it.
// Returns: the surviving canonical MediaID and any error.
func (n *Node) MergeWorks(ctx context.Context, targetID identity.MediaID, sourceIDs []identity.MediaID) (identity.MediaID, error) {
	finalID, err := n.store.MergeWorks(ctx, targetID, sourceIDs)
	if err != nil {
		return finalID, err
	}
	_, _ = n.store.ReconcileCatalog(ctx)
	n.notify()
	return finalID, nil
}

func maxPartCount(eds []identity.Edition, files []identity.MediaFile) int {
	best := 0
	for _, ed := range eds {
		if ed.PartCount > best {
			best = ed.PartCount
		}
	}
	distinct := map[int]bool{}
	for _, f := range files {
		if f.PartNumber > 0 {
			distinct[f.PartNumber] = true
			if f.PartNumber > best {
				best = f.PartNumber
			}
		}
	}
	if len(distinct) > best {
		best = len(distinct)
	}
	if best <= 1 {
		return 0
	}
	return best
}

// EditWorkMetadata applies user-authored metadata edits to mediaID, optionally
// locking each edited field so Fetch and imports never overwrite it.
// Inputs: ctx, mediaID, and EditWorkInput.
// Returns: updated WorkDetail or an error.
func (n *Node) EditWorkMetadata(ctx context.Context, mediaID identity.MediaID, in EditWorkInput) (WorkDetail, error) {
	existing, err := n.store.GetWork(ctx, mediaID)
	if err != nil {
		return WorkDetail{}, err
	}
	if in.ClearCode {
		if existing.Code != "" || existing.Namespace != identity.NamespaceLocal {
			newMID, rerr := n.store.ReassignWorkIdentity(ctx, mediaID, identity.NamespaceLocal, "", in.LockEdited)
			if rerr != nil {
				return WorkDetail{}, rerr
			}
			mediaID = newMID
			existing, err = n.store.GetWork(ctx, mediaID)
			if err != nil {
				return WorkDetail{}, err
			}
		} else if in.LockEdited {
			if lerr := n.store.SetFieldLock(ctx, mediaID, "code", true); lerr != nil {
				return WorkDetail{}, lerr
			}
		}
	} else if rawCode := strings.TrimSpace(in.Code); rawCode != "" {
		if utf8.RuneCountInString(rawCode) > 64 {
			return WorkDetail{}, ErrInvalidCode
		}
		for _, r := range rawCode {
			if unicode.IsControl(r) {
				return WorkDetail{}, ErrInvalidCode
			}
		}
		parsed := identity.ParseCode(rawCode)
		targetNS, targetCode := identity.NamespaceStandard, strings.ToUpper(rawCode)
		if parsed.Matched && parsed.Namespace != identity.NamespaceLocal && parsed.Code != "" {
			targetNS, targetCode = parsed.Namespace, parsed.Code
		}
		if targetNS != existing.Namespace || targetCode != existing.Code {
			newMID, rerr := n.store.ReassignWorkIdentity(ctx, mediaID, targetNS, targetCode, in.LockEdited)
			if rerr != nil {
				return WorkDetail{}, rerr
			}
			mediaID = newMID
			existing, err = n.store.GetWork(ctx, mediaID)
			if err != nil {
				return WorkDetail{}, err
			}
		} else if in.LockEdited {
			if lerr := n.store.SetFieldLock(ctx, mediaID, "code", true); lerr != nil {
				return WorkDetail{}, lerr
			}
		}
	}
	_, err = n.store.UpsertWork(ctx, storage.WorkMetadataUpdate{
		MediaID:         mediaID,
		Namespace:       existing.Namespace,
		Code:            existing.Code,
		Title:           strings.TrimSpace(in.Title),
		TranslatedTitle: strings.TrimSpace(in.TranslatedTitle),
		StudioName:      strings.TrimSpace(in.StudioName),
		SeriesName:      strings.TrimSpace(in.SeriesName),
		ReleaseDate:     strings.TrimSpace(in.ReleaseDate),
		Synopsis:        strings.TrimSpace(in.Synopsis),
		Performers:      in.Performers,
		ReplacePerfs:    in.ReplacePerfs,
		Tags:            in.Tags,
		ReplaceTags:     in.ReplaceTags,
		Source:          storage.SourceUser,
	})
	if err != nil {
		return WorkDetail{}, err
	}
	if in.LockEdited {
		lockField := func(field, val string) error {
			if strings.TrimSpace(val) != "" {
				return n.store.SetFieldLock(ctx, mediaID, field, true)
			}
			return nil
		}
		for _, pair := range [][2]string{
			{"title", in.Title},
			{"translated_title", in.TranslatedTitle},
			{"studio", in.StudioName},
			{"series", in.SeriesName},
			{"release_date", in.ReleaseDate},
			{"synopsis", in.Synopsis},
		} {
			if err := lockField(pair[0], pair[1]); err != nil {
				return WorkDetail{}, err
			}
		}
		if in.ReplacePerfs || len(in.Performers) > 0 {
			if err := n.store.SetFieldLock(ctx, mediaID, "performers", true); err != nil {
				return WorkDetail{}, err
			}
		}
		if in.ReplaceTags || len(in.Tags) > 0 {
			if err := n.store.SetFieldLock(ctx, mediaID, "tags", true); err != nil {
				return WorkDetail{}, err
			}
		}
	}
	// Publish updated MetadataRevision to catalog.db so paired peers refresh cached summaries.
	_ = n.store.PublishWorkCatalogRevision(ctx, mediaID)
	_, _ = n.SyncWorkSidecars(ctx, mediaID)
	n.notifyPeersForMedia(ctx, mediaID, "metadata")
	n.triggerAutoOrganizeForMedia(ctx, mediaID)
	detail, err := n.GetWorkDetail(ctx, mediaID)
	if err != nil {
		return WorkDetail{}, err
	}
	n.notify()
	return detail, nil
}

// ExportWorkNFO writes a Kodi/host-configured sidecar .nfo next to
// the work's primary available local media file.
// Inputs: ctx, mediaID, and overwrite (false by default so existing NFOs are
// never silently clobbered).
// Returns: written NFO path or an error (wrapping os.ErrExist when present and
// overwrite is false).
func (n *Node) ExportWorkNFO(ctx context.Context, mediaID identity.MediaID, overwrite bool) (string, error) {
	detail, err := n.GetWorkDetail(ctx, mediaID)
	if err != nil {
		return "", err
	}
	var primary *identity.MediaFile
	for i := range detail.Files {
		if detail.Files[i].Available {
			primary = &detail.Files[i]
			break
		}
	}
	if primary == nil {
		return "", errors.New("core: no available local file for NFO export")
	}
	videoAbs, _, err := n.ResolveLocalStreamFile(ctx, primary.FileID)
	if err != nil {
		return "", err
	}
	ext := filepath.Ext(videoAbs)
	nfoPath := strings.TrimSuffix(videoAbs, ext) + ".nfo"

	meta := buildWorkNFO(detail, *primary)
	if err := nfo.WriteFileAtomic(nfoPath, meta, overwrite); err != nil {
		return "", err
	}
	if n.watcher != nil {
		n.watcher.RecordKnown(nfoPath)
	}
	return nfoPath, nil
}

// ExportLibraryNFOs writes sidecar .nfo files for every work in libraryID (or
// all local works if libraryID is empty). Existing .nfo files are skipped
// unless overwrite is true.
// Returns: exported count, skipped count, failed count, and any listing error.
func (n *Node) ExportLibraryNFOs(ctx context.Context, libraryID identity.LibraryID, overwrite bool) (exported, skipped, failed int, err error) {
	ids, err := n.store.ListLibraryMediaIDs(ctx, libraryID)
	if err != nil {
		return 0, 0, 0, err
	}
	for _, mid := range ids {
		if ctx.Err() != nil {
			return exported, skipped, failed, ctx.Err()
		}
		if _, werr := n.ExportWorkNFO(ctx, mid, overwrite); werr != nil {
			if errors.Is(werr, os.ErrExist) {
				skipped++
			} else {
				failed++
			}
			continue
		}
		exported++
	}
	return exported, skipped, failed, nil
}

// ListEntities returns paginated entities of kind (performer, studio, series,
// tag) for the Explore view.
func (n *Node) ListEntities(ctx context.Context, kind, query string, limit, offset int) ([]storage.EntityItem, int, error) {
	return n.store.ListEntities(ctx, kind, query, limit, offset)
}

// MergeEntities merges sourceID into targetID for kind, preserving the merged
// name as an alias, re-indexing affected works, and publishing updated catalog
// revisions so paired peers refresh cached metadata.
func (n *Node) MergeEntities(ctx context.Context, kind, targetID, sourceID string) error {
	var f storage.WorkFilter
	f.PageSize = 100
	switch kind {
	case "studio":
		f.StudioID = sourceID
	case "performer":
		f.PerformerID = sourceID
	case "series":
		f.SeriesID = sourceID
	case "tag":
		f.TagID = sourceID
	}
	var affected []identity.MediaID
	if f.StudioID != "" || f.PerformerID != "" || f.SeriesID != "" || f.TagID != "" {
		for page := 1; ; page++ {
			f.Page = page
			ids, total, err := n.store.QueryWorksFiltered(ctx, f)
			if err != nil || len(ids) == 0 {
				break
			}
			affected = append(affected, ids...)
			if len(affected) >= total {
				break
			}
		}
	}
	if err := n.store.MergeEntities(ctx, kind, targetID, sourceID); err != nil {
		return err
	}
	for _, mid := range affected {
		_ = n.store.PublishWorkCatalogRevision(ctx, mid)
	}
	n.notify()
	return nil
}

// CoverAssetPath resolves a cached cover asset filename first inside the
// node's assets/ directory and, if absent (for example after migration into a
// formally-organized library), falls back to the root-bounded companion cover
// next to the referencing work's video file.
// Inputs: asset filename name.
// Returns: safe absolute file path or ErrAccessDenied / os.ErrNotExist.
func (n *Node) CoverAssetPath(name string) (string, error) {
	p, err := n.store.ResolveAssetPath(context.Background(), name)
	if err != nil {
		if errors.Is(err, storage.ErrInvalidAssetName) {
			return "", fmt.Errorf("%w: invalid asset name", ErrAccessDenied)
		}
		return "", err
	}
	return p, nil
}
