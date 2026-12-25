// Package server exposes Media Core's versioned HTTP and SSE API over a single
// node. When remote access is disabled (the default), it refuses to bind any
// non-loopback address and requires a per-process bearer token on every route.
package server

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/core"
	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// ErrWeakAPIToken reports an operator-supplied API token that is shorter
// than 32 characters or contains whitespace or non-printable ASCII characters.
var ErrWeakAPIToken = errors.New("server: API token must be at least 32 printable non-whitespace ASCII characters")

// Server serves Media Core's /api/v1 endpoints backed by core.Node.
type Server struct {
	node         *core.Node
	token        string
	srv          *http.Server
	ln           net.Listener
	SSEKeepalive time.Duration
}

// New creates a versioned API Server with a fresh random 256-bit bearer token.
// Inputs: node, the backing core.Node.
// Returns: an unstarted Server.
func New(node *core.Node) *Server {
	s, err := NewWithToken(node, "")
	if err != nil {
		panic(err)
	}
	return s
}

// NewWithToken creates a versioned API Server using overrideToken in memory when
// non-empty (for headless/Docker operators passing API token), or a fresh
// random 256-bit bearer token when overrideToken is empty.
// Inputs: node, optional in-memory operator token (>= 32 printable ASCII chars).
// Returns: an unstarted Server or ErrWeakAPIToken.
// Notes: tokens are kept strictly in memory and never persisted to disk or logs.
func NewWithToken(node *core.Node, overrideToken string, routes ...func(*http.ServeMux)) (*Server, error) {
	tok := strings.TrimSpace(overrideToken)
	if tok == "" {
		var raw [32]byte
		if _, err := rand.Read(raw[:]); err != nil {
			return nil, fmt.Errorf("server: crypto/rand failed: %w", err)
		}
		tok = hex.EncodeToString(raw[:])
	} else {
		if len(tok) < 32 {
			return nil, ErrWeakAPIToken
		}
		for i := 0; i < len(tok); i++ {
			if tok[i] <= 0x20 || tok[i] > 0x7e {
				return nil, ErrWeakAPIToken
			}
		}
	}
	s := &Server{
		node:  node,
		token: tok,
	}
	mux := http.NewServeMux()
	s.mountDownloads(mux, node.Downloads)
	mux.HandleFunc("GET /api/v1/status", s.handleStatus)
	mux.HandleFunc("PUT /api/v1/device/name", s.handleSetDisplayName)
	mux.HandleFunc("GET /api/v1/libraries", s.handleListLibraries)
	mux.HandleFunc("POST /api/v1/libraries", s.handleCreateLibrary)
	mux.HandleFunc("PATCH /api/v1/libraries/{libraryID}", s.handleUpdateLibrary)
	mux.HandleFunc("DELETE /api/v1/libraries/{libraryID}", s.handleDeleteLibrary)
	mux.HandleFunc("PUT /api/v1/libraries/{libraryID}/template", s.handleSaveLibraryTemplate)
	mux.HandleFunc("POST /api/v1/libraries/{libraryID}/roots", s.handleAddLibraryRoot)
	mux.HandleFunc("DELETE /api/v1/libraries/{libraryID}/roots", s.handleRemoveLibraryRoot)
	mux.HandleFunc("PATCH /api/v1/libraries/{libraryID}/policy", s.handleLibraryPolicy)
	mux.HandleFunc("GET /api/v1/libraries/{libraryID}/fetch-providers", s.handleListLibraryFetchProviders)
	mux.HandleFunc("PUT /api/v1/libraries/{libraryID}/fetch-providers", s.handleReplaceLibraryFetchProviders)
	mux.HandleFunc("GET /api/v1/libraries/{libraryID}/fetch-field-priorities", s.handleListLibraryFetchFieldPriorities)
	mux.HandleFunc("PUT /api/v1/libraries/{libraryID}/fetch-field-priorities/{field}", s.handleSetLibraryFetchFieldPriority)
	mux.HandleFunc("POST /api/v1/scan", s.handleScanAll)
	mux.HandleFunc("GET /api/v1/libraries/offline-summary", s.handleOfflineFilesSummary)
	mux.HandleFunc("POST /api/v1/libraries/prune-missing", s.handlePruneMissingFiles)
	mux.HandleFunc("POST /api/v1/libraries/{libraryID}/scan", s.handleScanLibrary)
	mux.HandleFunc("POST /api/v1/libraries/{libraryID}/nfo/export", s.handleExportLibraryNFOs)
	mux.HandleFunc("GET /api/v1/sources", s.handleListSources)
	mux.HandleFunc("POST /api/v1/sources/check", s.handleCheckSources)
	mux.HandleFunc("GET /api/v1/sources/device-settings", s.handleFetchDeviceSettings)
	mux.HandleFunc("PUT /api/v1/sources/device-settings", s.handleFetchDeviceSettings)
	mux.HandleFunc("GET /api/v1/sources/challenges", s.handleListFetchChallenges)
	mux.HandleFunc("POST /api/v1/sources/challenges/{siteID}/resolve", s.handleResolveFetchChallenge)
	mux.HandleFunc("POST /api/v1/sources/challenges/{siteID}/skip", s.handleSkipFetchChallenge)
	mux.HandleFunc("PATCH /api/v1/sources/{providerID}", s.handleUpdateSource)
	mux.HandleFunc("POST /api/v1/sources/{providerID}/credential", s.handleSetSourceCredential)
	mux.HandleFunc("DELETE /api/v1/sources/{providerID}/credential", s.handleDeleteSourceCredential)
	mux.HandleFunc("PUT /api/v1/sources/{providerID}/endpoint", s.handleSetSourceEndpoint)
	mux.HandleFunc("POST /api/v1/sources/custom", s.handleUpsertCustomSource)
	mux.HandleFunc("DELETE /api/v1/sources/{providerID}", s.handleDeleteCustomSource)
	mux.HandleFunc("GET /api/v1/fetch/field-priorities", s.handleListFieldPriorities)
	mux.HandleFunc("PUT /api/v1/fetch/field-priorities/{field}", s.handleSetFieldPriority)
	mux.HandleFunc("POST /api/v1/fetch", s.handleRunFetch)
	mux.HandleFunc("POST /api/v1/fetch/work", s.handleRunFetchWork)
	mux.HandleFunc("POST /api/v1/fetch/batches/{batchID}/undo", s.handleUndoFetchBatch)
	mux.HandleFunc("GET /api/v1/review", s.handleListReview)
	mux.HandleFunc("POST /api/v1/review/{reviewID}/resolve", s.handleResolveReview)
	mux.HandleFunc("POST /api/v1/organize/plan", s.handleOrganizePlan)
	mux.HandleFunc("POST /api/v1/organize/apply", s.handleOrganizeApply)
	mux.HandleFunc("GET /api/v1/organize/batches", s.handleOrganizeBatches)
	mux.HandleFunc("POST /api/v1/organize/batches/{batchID}/undo", s.handleOrganizeUndo)
	mux.HandleFunc("GET /api/v1/tasks", s.handleListTasks)
	mux.HandleFunc("POST /api/v1/tasks/{taskID}/pause", s.handlePauseTask)
	mux.HandleFunc("POST /api/v1/tasks/{taskID}/resume", s.handleResumeTask)
	mux.HandleFunc("POST /api/v1/tasks/{taskID}/cancel", s.handleCancelTask)
	mux.HandleFunc("DELETE /api/v1/tasks/{taskID}", s.handleDismissTask)
	mux.HandleFunc("POST /api/v1/tasks/clear", s.handleClearTasks)
	mux.HandleFunc("POST /api/v1/tasks/clear-attention", s.handleClearAttentionTasks)
	for _, mount := range routes {
		mount(mux)
	}
	mux.HandleFunc("GET /api/v1/import/batches", s.handleImportBatches)
	mux.HandleFunc("POST /api/v1/peers/access", s.handlePeerAccess)
	mux.HandleFunc("GET /api/v1/peers", s.handleListPeers)
	mux.HandleFunc("POST /api/v1/peers/invite", s.handlePeerInvite)
	mux.HandleFunc("POST /api/v1/peers/pair", s.handlePeerPair)
	mux.HandleFunc("PUT /api/v1/peers/advertise-addrs", s.handlePeerAdvertiseAddrs)
	mux.HandleFunc("POST /api/v1/peers/endpoints/refresh", s.handlePeerRefreshEndpoints)
	mux.HandleFunc("GET /api/v1/network/status", s.handleNetworkStatus)
	mux.HandleFunc("PUT /api/v1/network/assistant", s.handleNetworkAssistant)
	mux.HandleFunc("GET /api/v1/network/easytier/profiles", s.handleListEasyTierProfiles)
	mux.HandleFunc("POST /api/v1/network/easytier/profiles", s.handleUpsertEasyTierProfile)
	mux.HandleFunc("PUT /api/v1/network/easytier/profiles/{profileID}/enabled", s.handleSetEasyTierProfileEnabled)
	mux.HandleFunc("DELETE /api/v1/network/easytier/profiles/{profileID}", s.handleDeleteEasyTierProfile)
	mux.HandleFunc("POST /api/v1/peers/sync", s.handlePeerSync)
	mux.HandleFunc("PUT /api/v1/peers/{nodeID}/addresses", s.handlePeerAddresses)
	mux.HandleFunc("PUT /api/v1/peers/{nodeID}/permissions/{libraryID}", s.handlePeerPermissions)
	mux.HandleFunc("PUT /api/v1/peers/{nodeID}/userdata", s.handlePeerUserdataPermission)
	mux.HandleFunc("POST /api/v1/peers/{nodeID}/probe", s.handlePeerProbe)
	mux.HandleFunc("POST /api/v1/peers/{nodeID}/downgrade-stream", s.handlePeerDowngradeStream)
	mux.HandleFunc("DELETE /api/v1/peers/{nodeID}", s.handlePeerRevoke)
	mux.HandleFunc("GET /api/v1/catalog", s.handleCatalog)
	mux.HandleFunc("GET /api/v1/entities", s.handleListEntities)
	mux.HandleFunc("POST /api/v1/entities/merge", s.handleMergeEntities)
	mux.HandleFunc("POST /api/v1/entities/aliases", s.handleAddEntityAlias)
	mux.HandleFunc("GET /api/v1/history", s.handleListHistory)
	mux.HandleFunc("DELETE /api/v1/history", s.handleDeleteHistory)
	mux.HandleFunc("DELETE /api/v1/history/{eventID}", s.handleDeleteHistory)
	mux.HandleFunc("GET /api/v1/favorites", s.handleListFavorites)
	mux.HandleFunc("GET /api/v1/lists", s.handleListCustomLists)
	mux.HandleFunc("POST /api/v1/lists", s.handleCreateCustomList)
	mux.HandleFunc("DELETE /api/v1/lists", s.handleDeleteCustomList)
	mux.HandleFunc("DELETE /api/v1/lists/{listID}", s.handleDeleteCustomList)
	mux.HandleFunc("POST /api/v1/lists/{listID}/items", s.handleAddCustomListItem)
	mux.HandleFunc("DELETE /api/v1/lists/{listID}/items/{mediaID}", s.handleRemoveCustomListItem)
	mux.HandleFunc("GET /api/v1/works/{mediaID}", s.handleWorkDetail)
	mux.HandleFunc("GET /api/v1/works/{mediaID}/sources", s.handleWorkSources)
	mux.HandleFunc("POST /api/v1/playback/sessions", s.handlePlaybackSession)
	mux.HandleFunc("GET /api/v1/backup/rules", s.handleListBackupRules)
	mux.HandleFunc("POST /api/v1/backup/rules", s.handleUpsertBackupRule)
	mux.HandleFunc("DELETE /api/v1/backup/rules/{ruleID}", s.handleDeleteBackupRule)
	mux.HandleFunc("POST /api/v1/backup/rules/{ruleID}/run", s.handleRunBackupRule)
	mux.HandleFunc("GET /api/v1/backup/rules/{ruleID}/mirror-delete-preview", s.handlePreviewMirrorDelete)
	mux.HandleFunc("POST /api/v1/backup/rules/{ruleID}/mirror-delete-apply", s.handleApplyMirrorDelete)
	mux.HandleFunc("GET /api/v1/backup/metadata/snapshots", s.handleListMetadataSnapshots)
	mux.HandleFunc("POST /api/v1/backup/metadata/snapshots/{snapshotID}/restore", s.handleRestoreMetadataSnapshot)
	mux.HandleFunc("POST /api/v1/backup/metadata/export", s.handleExportMetadataBundle)
	mux.HandleFunc("POST /api/v1/backup/metadata/import", s.handleImportMetadataBundle)
	mux.HandleFunc("GET /api/v1/backup/snapshots", s.handleListLocalDBSnapshots)
	mux.HandleFunc("POST /api/v1/backup/snapshots/export", s.handleExportLocalDBSnapshot)
	mux.HandleFunc("POST /api/v1/backup/snapshots/restore", s.handleStageLocalDBRestore)
	mux.HandleFunc("POST /api/v1/backup/snapshots/prune", s.handlePruneLocalDBSnapshots)
	mux.HandleFunc("DELETE /api/v1/backup/snapshots/{name}", s.handleDeleteLocalDBSnapshot)
	mux.HandleFunc("POST /api/v1/backup/drill", s.handleRestoreDrill)
	mux.HandleFunc("GET /api/v1/backup/copies", s.handleListBackupCopies)
	mux.HandleFunc("POST /api/v1/backup/copies/{copyID}/restore", s.handleRestoreBackupCopy)
	mux.HandleFunc("POST /api/v1/userdata/sync", s.handleUserdataSync)
	mux.HandleFunc("PATCH /api/v1/works/{mediaID}", s.handleEditWork)
	mux.HandleFunc("POST /api/v1/works/{mediaID}/move", s.handleMoveWork)
	mux.HandleFunc("POST /api/v1/works/{mediaID}/nfo", s.handleExportNFO)
	mux.HandleFunc("POST /api/v1/works/{mediaID}/locks", s.handleFieldLock)
	mux.HandleFunc("POST /api/v1/works/{mediaID}/favorite", s.handleFavorite)
	mux.HandleFunc("POST /api/v1/editions/{editionID}/progress", s.handleEditionProgress)
	mux.HandleFunc("GET /api/v1/files/{fileID}/stream", s.handleFileStream)
	mux.HandleFunc("GET /api/v1/assets/{name}", s.handleAsset)
	mux.HandleFunc("GET /api/v1/optimizer/encoders", s.handleOptimizerEncoders)
	mux.HandleFunc("GET /api/v1/optimizer/workers", s.handleOptimizerWorkers)
	mux.HandleFunc("GET /api/v1/optimizer/policies/{libraryID}", s.handleOptimizerPolicy)
	mux.HandleFunc("PUT /api/v1/optimizer/policies/{libraryID}", s.handleOptimizerPolicy)
	mux.HandleFunc("GET /api/v1/optimizer/jobs", s.handleOptimizerJobs)
	mux.HandleFunc("GET /api/v1/optimizer/recoveries", s.handleOptimizerRecoveries)
	mux.HandleFunc("POST /api/v1/optimizer/run", s.handleOptimizerRun)
	mux.HandleFunc("POST /api/v1/optimizer/restore/{recoveryID}", s.handleOptimizerRestore)
	mux.HandleFunc("DELETE /api/v1/optimizer/recoveries/{recoveryID}", s.handleOptimizerDeleteRecovery)
	mux.HandleFunc("GET /api/v1/optimizer/device-settings", s.handleOptimizerDeviceSettings)
	mux.HandleFunc("PUT /api/v1/optimizer/device-settings", s.handleOptimizerDeviceSettings)
	mux.HandleFunc("POST /api/v1/optimizer/ffmpeg/install", s.handleOptimizerFFmpegInstall)
	mux.HandleFunc("DELETE /api/v1/optimizer/ffmpeg", s.handleOptimizerFFmpegRemove)
	mux.HandleFunc("POST /api/v1/optimizer/purge-expired", s.handleOptimizerPurgeExpired)
	s.registerSyncRoutes(mux)
	mux.HandleFunc("GET /api/v1/diagnostics", s.handleDiagnostics)
	mux.HandleFunc("GET /api/v1/events", s.handleEvents)

	topMux := http.NewServeMux()
	topMux.HandleFunc("GET /stream/{ticketID}", s.node.StreamManager().ServeHTTP)
	topMux.Handle("/", s.authMiddleware(mux))

	s.srv = &http.Server{
		Handler:           topMux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return s, nil
}

// Token returns the in-memory session bearer token required by the API.
// Notes: never log or persist this token to plaintext files.
func (s *Server) Token() string { return s.token }

// Addr returns the bound listener address (empty before Start).
func (s *Server) Addr() string {
	if s.ln == nil {
		return ""
	}
	return s.ln.Addr().String()
}

// Start binds addr and begins serving requests in a background goroutine.
// Inputs: addr (host:port); must be loopback when RemoteAccessEnabled is false.
// Returns: nil on successful bind, or an error refusing non-loopback binds.
func (s *Server) Start(addr string) error {
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	if !s.node.Config().RemoteAccessEnabled {
		if err := requireLoopback(addr); err != nil {
			return err
		}
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s.ln = ln
	srv := s.srv
	go func() {
		_ = srv.Serve(ln)
	}()
	return nil
}

// Shutdown gracefully drains active HTTP requests.
func (s *Server) Shutdown(ctx context.Context) error {
	if s.srv == nil {
		return nil
	}
	return s.srv.Shutdown(ctx)
}

func requireLoopback(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("server: invalid listen address %q: %w", addr, err)
	}
	if host == "localhost" {
		return nil
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || !ip.IsLoopback() {
		return fmt.Errorf("server: refusing non-loopback bind %q while remote access is disabled", addr)
	}
	return nil
}

func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := strings.TrimSpace(r.Header.Get(domain.Header("Token")))
		if got == "" {
			if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
				got = strings.TrimSpace(strings.TrimPrefix(auth, "Bearer "))
			}
		}
		if subtle.ConstantTimeCompare([]byte(got), []byte(s.token)) != 1 {
			WriteJSONError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	st, err := s.node.Status(r.Context())
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, st)
}

func (s *Server) handleSetDisplayName(w http.ResponseWriter, r *http.Request) {
	var body struct {
		DisplayName string `json:"displayName"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid payload")
		return
	}
	if err := s.node.SetDisplayName(r.Context(), body.DisplayName); err != nil {
		if errors.Is(err, core.ErrInvalidDisplayName) {
			WriteJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		WriteJSONError(w, http.StatusInternalServerError, storage.RedactLog(err.Error()))
		return
	}
	s.handleStatus(w, r)
}

func (s *Server) handleListLibraries(w http.ResponseWriter, r *http.Request) {
	libs, err := s.node.ListLibraries(r.Context())
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"libraries": libs})
}

func (s *Server) handleCreateLibrary(w http.ResponseWriter, r *http.Request) {
	var in core.CreateLibraryInput
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid JSON payload")
		return
	}
	lib, err := s.node.CreateLibrary(r.Context(), in)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusCreated, lib)
}

func (s *Server) handleCatalog(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	page, _ := strconv.Atoi(q.Get("page"))
	size, _ := strconv.Atoi(q.Get("pageSize"))
	nodeID := identity.NodeID(strings.TrimSpace(q.Get("nodeId")))
	if nodeID != "" && !identity.ValidID(string(nodeID)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid nodeId")
		return
	}
	libID := identity.LibraryID(strings.TrimSpace(q.Get("libraryId")))
	if libID != "" && !identity.ValidID(string(libID)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	videoCodec := strings.TrimSpace(q.Get("videoCodec"))
	availParam := strings.TrimSpace(q.Get("availableOnly"))
	availableOnly := availParam == "1" || strings.EqualFold(availParam, "true")
	localNode := s.node.Config().NodeID
	var tagIDs []string
	for _, raw := range q["tagId"] {
		for _, part := range strings.Split(raw, ",") {
			if t := strings.TrimSpace(part); t != "" {
				tagIDs = append(tagIDs, t)
			}
		}
	}
	hasFacets := q.Get("studioId") != "" || q.Get("performerId") != "" || q.Get("seriesId") != "" || len(tagIDs) > 0
	if (hasFacets || videoCodec != "") && (nodeID == "" || nodeID == localNode) {
		var libIDs []identity.LibraryID
		if libID != "" {
			libIDs = []identity.LibraryID{libID}
		}
		res, err := s.node.SearchWorks(r.Context(), storage.WorkFilter{
			Query:         q.Get("q"),
			LibraryIDs:    libIDs,
			StudioID:      q.Get("studioId"),
			PerformerID:   q.Get("performerId"),
			SeriesID:      q.Get("seriesId"),
			TagIDs:        tagIDs,
			VideoCodec:    videoCodec,
			AvailableOnly: availableOnly,
			Page:          page,
			PageSize:      size,
		})
		if err != nil {
			WriteJSONError(w, http.StatusInternalServerError, err.Error())
			return
		}
		WriteJSON(w, http.StatusOK, res)
		return
	}
	res, err := s.node.ListCatalogPage(r.Context(), storage.CatalogQuery{
		Scope:     q.Get("scope"),
		NodeID:    nodeID,
		LibraryID: libID,
		Query:     q.Get("q"),
		Page:      page,
		PageSize:  size,
	})
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if availableOnly || videoCodec != "" {
		filtered := make([]core.CatalogSummary, 0, len(res.Items))
		wantCodec := strings.ToLower(videoCodec)
		for _, it := range res.Items {
			if availableOnly && !it.LocalAvailable && it.OnlinePeerCount == 0 {
				continue
			}
			if wantCodec != "" {
				c := strings.ToLower(strings.TrimSpace(it.VideoCodec))
				isAV1 := (wantCodec == "av1" || wantCodec == "av01") && (it.HasAV1 || c == "av1" || c == "av01")
				if !isAV1 && c != wantCodec {
					continue
				}
			}
			filtered = append(filtered, it)
		}
		res.Items = filtered
		if res.Page == 1 && len(filtered) < res.Size {
			res.Total = len(filtered)
		}
	}
	WriteJSON(w, http.StatusOK, res)
}

func (s *Server) handleScanAll(w http.ResponseWriter, r *http.Request) {
	rep, err := s.node.ScanAllLibraries(r.Context())
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, rep)
}

func (s *Server) handleOfflineFilesSummary(w http.ResponseWriter, r *http.Request) {
	sum, err := s.node.OfflineFilesSummary(r.Context())
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, sum)
}

func (s *Server) handlePruneMissingFiles(w http.ResponseWriter, r *http.Request) {
	var body struct {
		LibraryID identity.LibraryID `json:"libraryId"`
		FileIDs   []identity.FileID  `json:"fileIds"`
	}
	if r.Body != nil {
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256<<10)).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
			WriteJSONError(w, http.StatusBadRequest, "invalid request body")
			return
		}
	}
	if body.LibraryID != "" && !identity.ValidID(string(body.LibraryID)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	for _, fid := range body.FileIDs {
		if !identity.ValidID(string(fid)) {
			WriteJSONError(w, http.StatusBadRequest, "invalid fileId")
			return
		}
	}
	res, err := s.node.PruneMissingFiles(r.Context(), body.LibraryID, body.FileIDs)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, res)
}

func (s *Server) handleScanLibrary(w http.ResponseWriter, r *http.Request) {
	lid := identity.LibraryID(r.PathValue("libraryID"))
	if !identity.ValidID(string(lid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid libraryId")
		return
	}
	rep, err := s.node.ScanLibrary(r.Context(), lid)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, rep)
}

func (s *Server) handleListEntities(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	kind := q.Get("kind")
	if kind == "" {
		kind = storage.EntityPerformer
	}
	page, _ := strconv.Atoi(q.Get("page"))
	if page < 1 {
		page = 1
	}
	size, _ := strconv.Atoi(q.Get("pageSize"))
	if size <= 0 || size > 100 {
		size = 48
	}
	items, total, err := s.node.ListEntities(r.Context(), kind, q.Get("q"), size, (page-1)*size)
	if err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"items": items, "total": total, "page": page, "size": size})
}

func (s *Server) handleMergeEntities(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Kind     string `json:"kind"`
		TargetID string `json:"targetId"`
		SourceID string `json:"sourceId"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid merge payload")
		return
	}
	if err := s.node.MergeEntities(r.Context(), body.Kind, body.TargetID, body.SourceID); err != nil {
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleEditWork(w http.ResponseWriter, r *http.Request) {
	mid := identity.MediaID(r.PathValue("mediaID"))
	if !identity.ValidID(string(mid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid mediaId")
		return
	}
	var in core.EditWorkInput
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 256<<10)).Decode(&in); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid edit payload")
		return
	}
	d, err := s.node.EditWorkMetadata(r.Context(), mid, in)
	if err != nil {
		if errors.Is(err, core.ErrInvalidCode) {
			WriteJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, d)
}

func (s *Server) handleMoveWork(w http.ResponseWriter, r *http.Request) {
	mid := identity.MediaID(r.PathValue("mediaID"))
	if !identity.ValidID(string(mid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid mediaId")
		return
	}
	var body struct {
		TargetLibraryID identity.LibraryID `json:"targetLibraryId"`
		EditionID       identity.EditionID `json:"editionId,omitempty"`
		FileIDs         []identity.FileID  `json:"fileIds,omitempty"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid move payload")
		return
	}
	res, err := s.node.MoveWorkFilesToLibrary(r.Context(), core.MoveWorkFilesInput{
		MediaID:         mid,
		TargetLibraryID: body.TargetLibraryID,
		EditionID:       body.EditionID,
		FileIDs:         body.FileIDs,
	})
	if err != nil {
		switch {
		case errors.Is(err, core.ErrInvalidMoveTarget), errors.Is(err, core.ErrMoveNothingToMove):
			WriteJSONError(w, http.StatusBadRequest, err.Error())
		case errors.Is(err, core.ErrMoveLibraryOffline), errors.Is(err, core.ErrMoveLibraryGuarded):
			WriteJSONError(w, http.StatusConflict, err.Error())
		default:
			WriteJSONError(w, http.StatusInternalServerError, err.Error())
		}
		return
	}
	WriteJSON(w, http.StatusOK, res)
}

func (s *Server) handleExportNFO(w http.ResponseWriter, r *http.Request) {
	mid := identity.MediaID(r.PathValue("mediaID"))
	if !identity.ValidID(string(mid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid mediaId")
		return
	}
	var body struct {
		Overwrite bool `json:"overwrite"`
	}
	_ = json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&body)
	if _, err := s.node.ExportWorkNFO(r.Context(), mid, body.Overwrite); err != nil {
		if errors.Is(err, os.ErrExist) {
			WriteJSONError(w, http.StatusConflict, "nfo already exists")
			return
		}
		WriteJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleAsset(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	abs, err := s.node.CoverAssetPath(name)
	if errors.Is(err, core.ErrAccessDenied) {
		WriteJSONError(w, http.StatusForbidden, "access denied")
		return
	}
	if err != nil {
		WriteJSONError(w, http.StatusNotFound, "asset not found")
		return
	}
	http.ServeFile(w, r, abs)
}

func (s *Server) handleWorkDetail(w http.ResponseWriter, r *http.Request) {
	mid := identity.MediaID(r.PathValue("mediaID"))
	if !identity.ValidID(string(mid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid mediaId")
		return
	}
	detail, err := s.node.GetWorkDetail(r.Context(), mid)
	if errors.Is(err, sql.ErrNoRows) {
		WriteJSONError(w, http.StatusNotFound, "work not found")
		return
	}
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, detail)
}

func (s *Server) handleFieldLock(w http.ResponseWriter, r *http.Request) {
	mid := identity.MediaID(r.PathValue("mediaID"))
	if !identity.ValidID(string(mid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid mediaId")
		return
	}
	var body struct {
		Field  string `json:"field"`
		Locked bool   `json:"locked"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&body); err != nil || strings.TrimSpace(body.Field) == "" {
		WriteJSONError(w, http.StatusBadRequest, "invalid field lock payload")
		return
	}
	if err := s.node.SetFieldLock(r.Context(), mid, body.Field, body.Locked); err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleFavorite(w http.ResponseWriter, r *http.Request) {
	mid := identity.MediaID(r.PathValue("mediaID"))
	if !identity.ValidID(string(mid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid mediaId")
		return
	}
	var body struct {
		Favored bool   `json:"favored"`
		Rating  int    `json:"rating"`
		Note    string `json:"note"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&body); err != nil {
		WriteJSONError(w, http.StatusBadRequest, "invalid favorite payload")
		return
	}
	rec, err := s.node.SetFavorite(r.Context(), mid, body.Favored, body.Rating, body.Note)
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, rec)
}

func (s *Server) handleEditionProgress(w http.ResponseWriter, r *http.Request) {
	edID := identity.EditionID(r.PathValue("editionID"))
	if !identity.ValidID(string(edID)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid editionId")
		return
	}
	var body struct {
		MediaID    identity.MediaID `json:"mediaId"`
		PositionMs int64            `json:"positionMs"`
		DurationMs int64            `json:"durationMs"`
		Completed  bool             `json:"completed"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&body); err != nil || !identity.ValidID(string(body.MediaID)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid progress payload")
		return
	}
	p, err := s.node.UpdateEditionProgress(r.Context(), body.MediaID, edID, body.PositionMs, body.DurationMs, body.Completed)
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	WriteJSON(w, http.StatusOK, p)
}

func (s *Server) handleFileStream(w http.ResponseWriter, r *http.Request) {
	fid := identity.FileID(r.PathValue("fileID"))
	if !identity.ValidID(string(fid)) {
		WriteJSONError(w, http.StatusBadRequest, "invalid fileId")
		return
	}
	absPath, contentType, err := s.node.ResolveLocalStreamFile(r.Context(), fid)
	if errors.Is(err, core.ErrAccessDenied) {
		WriteJSONError(w, http.StatusForbidden, "access denied")
		return
	}
	if errors.Is(err, sql.ErrNoRows) || errors.Is(err, os.ErrNotExist) {
		WriteJSONError(w, http.StatusNotFound, "file not found")
		return
	}
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, "stream error")
		return
	}

	f, err := os.Open(absPath)
	if err != nil {
		WriteJSONError(w, http.StatusNotFound, "file not readable")
		return
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		WriteJSONError(w, http.StatusInternalServerError, "stat error")
		return
	}
	w.Header().Set("Content-Type", contentType)
	http.ServeContent(w, r, info.Name(), info.ModTime(), f)
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		WriteJSONError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	ch := make(chan struct{}, 1)
	unsub := s.node.Subscribe(func() {
		select {
		case ch <- struct{}{}:
		default:
		}
	})
	defer unsub()

	_, _ = fmt.Fprint(w, "event: ready\ndata: {\"protocolVersion\":1}\n\n")
	flusher.Flush()

	keepalive := s.SSEKeepalive
	if keepalive <= 0 {
		keepalive = 25 * time.Second
	}
	ticker := time.NewTicker(keepalive)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-ch:
			_, _ = fmt.Fprint(w, "event: changed\ndata: {\"type\":\"changed\"}\n\n")
			flusher.Flush()
		case <-ticker.C:
			_, _ = fmt.Fprint(w, ": keepalive\n\n")
			flusher.Flush()
		}
	}
}

func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func WriteJSONError(w http.ResponseWriter, status int, msg string) {
	WriteJSON(w, status, map[string]string{"error": storage.RedactLog(msg)})
}
