package optimizer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/peer"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

const (
	defaultWorkerLease      = 30 * time.Minute
	defaultWorkerConcurrent = 1
	maxWorkerInputBytes     = 64 << 30 // 64 GiB safety ceiling
)

// ErrWorkerPermissionDenied reports that a remote peer has not granted can_av1.
var ErrWorkerPermissionDenied = errors.New("optimizer: remote peer denied can_av1 permission")

// ErrWorkerSkipped reports that the remote worker's trial failed quality/savings gates.
var ErrWorkerSkipped = errors.New("optimizer: remote worker skipped encode")

// workerJobRequest is the JSON body for POST /peer/v1/av1/jobs.
type workerJobRequest struct {
	DedupKey      string `json:"dedupKey"`
	Encoder       string `json:"encoder"`
	Profile       string `json:"profile"`
	MinSavingsPct int    `json:"minSavingsPct,omitempty"`
	OrigBytes     int64  `json:"origBytes"`
	OrigSHA256    string `json:"origSha256"`
	Ext           string `json:"ext"`
}

// workerJobStatus is the JSON response for GET /peer/v1/av1/jobs/{jobID}.
type workerJobStatus struct {
	JobID          string      `json:"jobId"`
	Status         string      `json:"status"` // waiting_input, running, completed, skipped, failed, cancelled
	Encoder        string      `json:"encoder"`
	Trial          TrialResult `json:"trial,omitempty"`
	OutBytes       int64       `json:"outBytes,omitempty"`
	OutSHA256      string      `json:"outSha256,omitempty"`
	Error          string      `json:"error,omitempty"`
	LeaseExpiresAt int64       `json:"leaseExpiresAt"`
}

type managedWorkerJob struct {
	id         string
	owner      identity.NodeID
	dedupKey   string
	req        workerJobRequest
	dir        string
	inputPath  string
	outputPath string
	status     workerJobStatus
	cancel     context.CancelFunc
	leaseUntil time.Time
	leaseTimer *time.Timer
}

// WorkerOptions configures optional device-local settings for the distributed
// AV1 worker HTTP endpoints.
type WorkerOptions struct {
	MaxThreads    int           // if > 0, caps/sets FFmpegRunner.MaxThreads on inbound jobs
	LeaseDuration time.Duration // if > 0, overrides the default 30-minute renewable lease
}

type workerPool struct {
	store         *storage.Store
	workDir       string
	probeFn       func(context.Context) ProbeReport
	runnerFn      func(ProbeReport) Runner
	maxThreads    int
	leaseDuration time.Duration
	sem           chan struct{}

	mu      sync.Mutex
	jobs    map[string]*managedWorkerJob
	byDedup map[string]string // owner:dedupKey -> jobID
}

// MountWorkerRoutes registers the mutual-TLS 1.3 AV1 capability query endpoint
// on srv. For full distributed remote encoding, use MountWorkerRoutesWithRunner
// or MountWorkerRoutesWithOptions.
func MountWorkerRoutes(srv *peer.Server, store *storage.Store, probeFn func(context.Context) ProbeReport) {
	MountWorkerRoutesWithRunner(srv, store, "", probeFn, nil)
}

// MountWorkerRoutesWithRunner registers the complete mutual-TLS 1.3 distributed
// AV1 worker endpoints (capabilities, job create with dedup, input upload,
// lease-renewing status poll, verified output download, and cancel/cleanup).
// Every paired peer authenticated over mTLS 1.3 is authorized automatically;
// revoking a peer immediately denies access with HTTP 403.
// Side effects: removes leftover job temp directories inside workDir on startup.
func MountWorkerRoutesWithRunner(
	srv *peer.Server,
	store *storage.Store,
	workDir string,
	probeFn func(context.Context) ProbeReport,
	runnerFn func(ProbeReport) Runner,
) {
	MountWorkerRoutesWithOptions(srv, store, workDir, probeFn, runnerFn, WorkerOptions{})
}

// MountWorkerRoutesWithOptions registers the distributed AV1 worker routes with
// explicit device-local options (such as MaxThreads and LeaseDuration) and
// cleans any stale staging directories left in workDir from prior runs.
func MountWorkerRoutesWithOptions(
	srv *peer.Server,
	store *storage.Store,
	workDir string,
	probeFn func(context.Context) ProbeReport,
	runnerFn func(ProbeReport) Runner,
	opts WorkerOptions,
) {
	if workDir != "" {
		cleanWorkerTempDirs(workDir)
	}
	wp := &workerPool{
		store:         store,
		workDir:       workDir,
		probeFn:       probeFn,
		runnerFn:      runnerFn,
		maxThreads:    opts.MaxThreads,
		leaseDuration: opts.LeaseDuration,
		sem:           make(chan struct{}, defaultWorkerConcurrent),
		jobs:          map[string]*managedWorkerJob{},
		byDedup:       map[string]string{},
	}
	srv.HandleAuthenticated("GET /peer/v1/av1/capabilities", wp.handleCapabilities)
	srv.HandleAuthenticated("POST /peer/v1/av1/jobs", wp.handleCreateJob)
	srv.HandleAuthenticated("PUT /peer/v1/av1/jobs/{jobID}/input", wp.handleUploadInput)
	srv.HandleAuthenticated("GET /peer/v1/av1/jobs/{jobID}", wp.handleGetJob)
	srv.HandleAuthenticated("GET /peer/v1/av1/jobs/{jobID}/output", wp.handleDownloadOutput)
	srv.HandleAuthenticated("DELETE /peer/v1/av1/jobs/{jobID}", wp.handleDeleteJob)
}

func cleanWorkerTempDirs(workDir string) {
	clean := filepath.Clean(strings.TrimSpace(workDir))
	if clean == "" || clean == "." || filepath.Dir(clean) == clean {
		return
	}
	entries, err := os.ReadDir(clean)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if !entry.Type().IsDir() {
			continue
		}
		target := filepath.Join(clean, entry.Name())
		if _, perr := safefs.PathWithinRoot(clean, target); perr != nil {
			continue
		}
		_ = os.RemoveAll(target)
	}
}

func (wp *workerPool) lease() time.Duration {
	if wp.leaseDuration > 0 {
		return wp.leaseDuration
	}
	return defaultWorkerLease
}

func (wp *workerPool) extendLeaseLocked(job *managedWorkerJob, now time.Time) {
	d := wp.lease()
	job.leaseUntil = now.Add(d)
	job.status.LeaseExpiresAt = job.leaseUntil.Unix()
	if job.leaseTimer != nil {
		job.leaseTimer.Reset(d)
	}
}

func (wp *workerPool) onLeaseExpired(jobID string) {
	wp.mu.Lock()
	job, ok := wp.jobs[jobID]
	if !ok {
		wp.mu.Unlock()
		return
	}
	now := time.Now().UTC()
	if now.Before(job.leaseUntil) {
		if job.leaseTimer != nil {
			job.leaseTimer.Reset(time.Until(job.leaseUntil))
		}
		wp.mu.Unlock()
		return
	}
	cancel := job.cancel
	if job.status.Status == "running" {
		job.status.Status = "cancelled"
		job.status.Error = "lease expired"
	}
	wp.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func applyWorkerMaxThreads(runner Runner, maxThreads int) Runner {
	if runner == nil || maxThreads <= 0 {
		return runner
	}
	switch r := runner.(type) {
	case FFmpegRunner:
		if r.MaxThreads <= 0 || r.MaxThreads > maxThreads {
			r.MaxThreads = maxThreads
		}
		return r
	case *FFmpegRunner:
		if r != nil && (r.MaxThreads <= 0 || r.MaxThreads > maxThreads) {
			cp := *r
			cp.MaxThreads = maxThreads
			return &cp
		}
		return r
	default:
		return runner
	}
}

func (wp *workerPool) authorizeCaller(w http.ResponseWriter, r *http.Request) (storage.PairedPeer, bool) {
	caller, ok := peer.CallerFromContext(r.Context())
	if !ok {
		http.Error(w, "unauthorized", http.StatusForbidden)
		return storage.PairedPeer{}, false
	}
	return caller, true
}

func (wp *workerPool) reapExpiredLocked(now time.Time) {
	for id, job := range wp.jobs {
		if now.After(job.leaseUntil) {
			if job.leaseTimer != nil {
				job.leaseTimer.Stop()
				job.leaseTimer = nil
			}
			if job.cancel != nil {
				job.cancel()
			}
			_ = os.RemoveAll(job.dir)
			delete(wp.byDedup, string(job.owner)+":"+job.dedupKey)
			delete(wp.jobs, id)
		}
	}
}

func (wp *workerPool) handleCapabilities(w http.ResponseWriter, r *http.Request) {
	if _, ok := wp.authorizeCaller(w, r); !ok {
		return
	}
	rep := ProbeReport{}
	if wp.probeFn != nil {
		rep = wp.probeFn(r.Context()).Redacted()
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rep)
}

func (wp *workerPool) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	caller, ok := wp.authorizeCaller(w, r)
	if !ok {
		return
	}
	if wp.workDir == "" || wp.runnerFn == nil {
		http.Error(w, "remote worker execution disabled", http.StatusServiceUnavailable)
		return
	}
	var req workerJobRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10)).Decode(&req); err != nil {
		http.Error(w, "invalid job request", http.StatusBadRequest)
		return
	}
	if req.OrigBytes <= 0 || req.OrigBytes > maxWorkerInputBytes || len(req.OrigSHA256) != 64 {
		http.Error(w, "invalid origBytes or origSha256", http.StatusBadRequest)
		return
	}
	ext := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(req.Ext), "."))
	switch ext {
	case "mp4", "mkv", "mov", "m4v", "avi", "webm", "ts":
	default:
		ext = "mp4"
	}
	req.Ext = ext
	if req.DedupKey == "" {
		rawKey := strings.ToLower(req.OrigSHA256) + "|" + req.Encoder + "|" + req.Profile
		if req.MinSavingsPct > 0 {
			rawKey += fmt.Sprintf("|%d", req.MinSavingsPct)
		}
		sum := sha256.Sum256([]byte(rawKey))
		req.DedupKey = hex.EncodeToString(sum[:16])
	}

	now := time.Now().UTC()
	lease := wp.lease()
	wp.mu.Lock()
	wp.reapExpiredLocked(now)
	dKey := string(caller.NodeID) + ":" + req.DedupKey
	if existingID, found := wp.byDedup[dKey]; found {
		if existing, ok := wp.jobs[existingID]; ok && existing.status.Status != "failed" && existing.status.Status != "cancelled" && existing.status.Status != "skipped" {
			wp.extendLeaseLocked(existing, now)
			st := existing.status
			wp.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(st)
			return
		}
	}
	jobID := string(identity.NewFileID())
	jobDir := filepath.Join(wp.workDir, jobID)
	if err := os.MkdirAll(jobDir, 0o700); err != nil {
		wp.mu.Unlock()
		http.Error(w, "worker staging failed", http.StatusInternalServerError)
		return
	}
	job := &managedWorkerJob{
		id:         jobID,
		owner:      caller.NodeID,
		dedupKey:   req.DedupKey,
		req:        req,
		dir:        jobDir,
		inputPath:  filepath.Join(jobDir, "input."+ext),
		outputPath: filepath.Join(jobDir, "output.mkv"),
		leaseUntil: now.Add(lease),
		status: workerJobStatus{
			JobID:          jobID,
			Status:         "waiting_input",
			Encoder:        req.Encoder,
			LeaseExpiresAt: now.Add(lease).Unix(),
		},
	}
	wp.jobs[jobID] = job
	wp.byDedup[dKey] = jobID
	st := job.status
	wp.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(st)
}

func (wp *workerPool) handleUploadInput(w http.ResponseWriter, r *http.Request) {
	caller, ok := wp.authorizeCaller(w, r)
	if !ok {
		return
	}
	jobID := r.PathValue("jobID")
	wp.mu.Lock()
	job, exists := wp.jobs[jobID]
	if !exists || job.owner != caller.NodeID {
		wp.mu.Unlock()
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}
	if job.status.Status != "waiting_input" {
		st := job.status
		wp.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(st)
		return
	}
	inputPath := job.inputPath
	expectedSHA := job.req.OrigSHA256
	expectedSize := job.req.OrigBytes
	wp.mu.Unlock()

	out, err := os.OpenFile(inputPath+".part", os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		http.Error(w, "stage open failed", http.StatusInternalServerError)
		return
	}
	h := sha256.New()
	written, err := io.Copy(io.MultiWriter(out, h), io.LimitReader(r.Body, expectedSize+1))
	_ = out.Close()
	if err != nil || written != expectedSize || !strings.EqualFold(hex.EncodeToString(h.Sum(nil)), expectedSHA) {
		_ = os.Remove(inputPath + ".part")
		http.Error(w, "input hash or size mismatch", http.StatusUnprocessableEntity)
		return
	}
	if err := os.Rename(inputPath+".part", inputPath); err != nil {
		_ = os.Remove(inputPath + ".part")
		http.Error(w, "stage commit failed", http.StatusInternalServerError)
		return
	}

	jobCtx, cancel := context.WithCancel(context.Background())
	lease := wp.lease()
	wp.mu.Lock()
	cur, stillExists := wp.jobs[jobID]
	if !stillExists || cur != job || job.status.Status != "waiting_input" {
		st := workerJobStatus{}
		if stillExists {
			st = cur.status
		}
		wp.mu.Unlock()
		cancel()
		if !stillExists {
			http.Error(w, "job not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(st)
		return
	}
	job.cancel = cancel
	job.status.Status = "running"
	job.leaseUntil = time.Now().UTC().Add(lease)
	job.status.LeaseExpiresAt = job.leaseUntil.Unix()
	job.leaseTimer = time.AfterFunc(lease, func() {
		wp.onLeaseExpired(jobID)
	})
	st := job.status
	wp.mu.Unlock()

	go wp.executeJob(jobCtx, job)

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(st)
}

func (wp *workerPool) executeJob(ctx context.Context, job *managedWorkerJob) {
	defer func() {
		wp.mu.Lock()
		if job.leaseTimer != nil {
			job.leaseTimer.Stop()
			job.leaseTimer = nil
		}
		cancel := job.cancel
		wp.mu.Unlock()
		if cancel != nil {
			cancel()
		}
	}()
	select {
	case wp.sem <- struct{}{}:
		defer func() { <-wp.sem }()
	case <-ctx.Done():
		wp.setJobError(job, "cancelled", "lease expired or cancelled")
		return
	}

	rep := ProbeReport{}
	if wp.probeFn != nil {
		rep = wp.probeFn(ctx)
	}
	enc := job.req.Encoder
	if enc == "" {
		enc = rep.Preferred
	}
	if enc == "" {
		wp.setJobError(job, "failed", "no working AV1 encoder available on worker")
		return
	}
	runner := applyWorkerMaxThreads(wp.runnerFn(rep), wp.maxThreads)
	if runner == nil {
		wp.setJobError(job, "failed", "worker runner unavailable")
		return
	}
	failOrCancel := func(err error) {
		if ctx.Err() != nil {
			wp.setJobError(job, "cancelled", "lease expired or cancelled")
			return
		}
		wp.setJobError(job, "failed", err.Error())
	}
	trial, err := runner.TrialEncodeAndEvaluate(ctx, job.inputPath, enc, job.req.Profile, job.req.OrigBytes)
	if err != nil {
		failOrCancel(err)
		return
	}
	if ok, reason := checkTrialGate(job.req.Profile, trial, job.req.MinSavingsPct, job.req.MinSavingsPct > 0); !ok {
		_ = os.Remove(job.inputPath)
		wp.mu.Lock()
		if job.status.Status != "cancelled" {
			job.leaseUntil = time.Now().UTC().Add(wp.lease())
			job.status.Status = "skipped"
			job.status.Encoder = enc
			job.status.Trial = trial
			job.status.Error = storage.RedactLog(reason)
			job.status.LeaseExpiresAt = job.leaseUntil.Unix()
		}
		wp.mu.Unlock()
		return
	}
	if err := runner.FullEncode(ctx, job.inputPath, job.outputPath, enc, job.req.Profile); err != nil {
		failOrCancel(err)
		return
	}
	if err := runner.VerifyDecode(ctx, job.outputPath); err != nil {
		failOrCancel(err)
		return
	}
	info, err := os.Stat(job.outputPath)
	if err != nil {
		failOrCancel(err)
		return
	}
	outSHA, err := probe.HashFile(ctx, job.outputPath)
	if err != nil {
		failOrCancel(err)
		return
	}
	_ = os.Remove(job.inputPath)

	wp.mu.Lock()
	if job.status.Status == "cancelled" {
		wp.mu.Unlock()
		return
	}
	job.leaseUntil = time.Now().UTC().Add(wp.lease())
	job.status.Status = "completed"
	job.status.Encoder = enc
	job.status.Trial = trial
	job.status.OutBytes = info.Size()
	job.status.OutSHA256 = outSHA
	job.status.LeaseExpiresAt = job.leaseUntil.Unix()
	wp.mu.Unlock()
}

func (wp *workerPool) setJobError(job *managedWorkerJob, status, msg string) {
	wp.mu.Lock()
	if job.status.Status == "cancelled" && status != "cancelled" {
		wp.mu.Unlock()
		return
	}
	job.status.Status = status
	job.status.Error = storage.RedactLog(msg)
	wp.mu.Unlock()
}

func (wp *workerPool) handleGetJob(w http.ResponseWriter, r *http.Request) {
	caller, ok := wp.authorizeCaller(w, r)
	if !ok {
		return
	}
	jobID := r.PathValue("jobID")
	wp.mu.Lock()
	job, exists := wp.jobs[jobID]
	if !exists || job.owner != caller.NodeID {
		wp.mu.Unlock()
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}
	wp.extendLeaseLocked(job, time.Now().UTC())
	st := job.status
	wp.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(st)
}

func (wp *workerPool) handleDownloadOutput(w http.ResponseWriter, r *http.Request) {
	caller, ok := wp.authorizeCaller(w, r)
	if !ok {
		return
	}
	jobID := r.PathValue("jobID")
	wp.mu.Lock()
	job, exists := wp.jobs[jobID]
	if !exists || job.owner != caller.NodeID {
		wp.mu.Unlock()
		http.Error(w, "job not found", http.StatusNotFound)
		return
	}
	if job.status.Status != "completed" {
		wp.mu.Unlock()
		http.Error(w, "job not completed", http.StatusConflict)
		return
	}
	outPath := job.outputPath
	outSHA := job.status.OutSHA256
	wp.mu.Unlock()

	if _, err := safefs.PathWithinRoot(wp.workDir, outPath); err != nil {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	f, err := os.Open(outPath)
	if err != nil {
		http.Error(w, "output missing", http.StatusNotFound)
		return
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		http.Error(w, "stat failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "video/x-matroska")
	w.Header().Set(domain.Header("SHA256"), outSHA)
	http.ServeContent(w, r, "output.mkv", st.ModTime(), f)
}

func (wp *workerPool) handleDeleteJob(w http.ResponseWriter, r *http.Request) {
	caller, ok := wp.authorizeCaller(w, r)
	if !ok {
		return
	}
	jobID := r.PathValue("jobID")
	wp.mu.Lock()
	job, exists := wp.jobs[jobID]
	if exists && job.owner == caller.NodeID {
		if job.leaseTimer != nil {
			job.leaseTimer.Stop()
			job.leaseTimer = nil
		}
		if job.cancel != nil {
			job.cancel()
		}
		_ = os.RemoveAll(job.dir)
		delete(wp.byDedup, string(job.owner)+":"+job.dedupKey)
		delete(wp.jobs, jobID)
	}
	wp.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"deleted": true})
}

// workerBase returns the initial HTTPS authority from the ranked paired candidates.
func workerBase(remote storage.PairedPeer) (string, error) {
	paths := peer.PeerCandidates(remote)
	if len(paths) == 0 || remote.CertSHA256 == "" {
		return "", errors.New("optimizer: missing paired worker endpoint")
	}
	return "https://" + paths[0].Addr + "/peer/v1/av1", nil
}

// FetchPeerCapabilities queries an online paired peer's verified AV1 encoder
// capabilities over pinned mutual TLS 1.3.
func FetchPeerCapabilities(ctx context.Context, localID peer.Identity, remote storage.PairedPeer) (ProbeReport, error) {
	base, err := workerBase(remote)
	if err != nil {
		return ProbeReport{}, err
	}
	client := peer.NewPeerHTTPClient(localID, remote, nil, 15*time.Second)
	defer client.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/capabilities", nil)
	if err != nil {
		return ProbeReport{}, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return ProbeReport{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusForbidden {
		return ProbeReport{}, ErrWorkerPermissionDenied
	}
	if resp.StatusCode != http.StatusOK {
		return ProbeReport{}, http.ErrNotSupported
	}
	var rep ProbeReport
	if err := json.NewDecoder(resp.Body).Decode(&rep); err != nil {
		return ProbeReport{}, err
	}
	return rep, nil
}

// CanUseRemoteAV1 reports whether peerNodeID is a currently paired peer
// authorized for remote AV1 worker assistance.
func CanUseRemoteAV1(ctx context.Context, store *storage.Store, peerNodeID identity.NodeID, _ identity.LibraryID) bool {
	_, err := store.GetPairedPeer(ctx, peerNodeID)
	return err == nil
}

// RemoteRunner implements Runner by offloading trial and full AV1 encoding to
// an authorized peer node over pinned mutual TLS 1.3 with deduplication, lease
// renewal, and mandatory SHA-256 verification on both upload and download.
type RemoteRunner struct {
	LocalID        peer.Identity
	Remote         storage.PairedPeer
	NetworkManager *peer.NetworkManager // optional owner for the entire job, including cleanup
	PollInterval   time.Duration
	MinSavingsPct  int    // optional minimum estimated savings enforced by the worker's trial gate
	LocalVerify    Runner // optional local FFmpegRunner used to re-verify downloaded output

	mu         sync.Mutex
	lastJobID  string
	lastOutSHA string
	lastSrcKey string
	cleanup    func()
}

// Close releases the remote worker's staged files after completion or skip.
func (rr *RemoteRunner) Close() {
	rr.mu.Lock()
	cleanup := rr.cleanup
	rr.cleanup = nil
	rr.lastJobID = ""
	rr.lastOutSHA = ""
	rr.lastSrcKey = ""
	rr.mu.Unlock()
	if cleanup != nil {
		cleanup()
	}
}

func (rr *RemoteRunner) pollEvery() time.Duration {
	if rr.PollInterval > 0 {
		return rr.PollInterval
	}
	return 1 * time.Second
}

// TrialEncodeAndEvaluate creates/deduplicates a job on the remote worker,
// uploads srcPath once, polls until the remote worker completes, and returns
// its TrialResult so OptimizeFile's local quality and savings gate runs unchanged.
func (rr *RemoteRunner) TrialEncodeAndEvaluate(ctx context.Context, srcPath, encoder, profile string, origBytes int64) (TrialResult, error) {
	if origBytes <= 0 || origBytes > maxWorkerInputBytes {
		return TrialResult{}, errors.New("optimizer: invalid input length")
	}
	base, err := workerBase(rr.Remote)
	if err != nil {
		return TrialResult{}, err
	}
	origSHA, err := probe.HashFile(ctx, srcPath)
	if err != nil {
		return TrialResult{}, err
	}
	rawKey := strings.ToLower(origSHA) + "|" + encoder + "|" + profile
	if rr.MinSavingsPct > 0 {
		rawKey += fmt.Sprintf("|%d", rr.MinSavingsPct)
	}
	sum := sha256.Sum256([]byte(rawKey))
	dedupKey := hex.EncodeToString(sum[:16])

	cli := peer.NewPeerHTTPClient(rr.LocalID, rr.Remote, rr.NetworkManager, 15*time.Second)
	defer cli.CloseIdleConnections()

	payload, _ := json.Marshal(workerJobRequest{
		DedupKey:      dedupKey,
		Encoder:       encoder,
		Profile:       profile,
		MinSavingsPct: rr.MinSavingsPct,
		OrigBytes:     origBytes,
		OrigSHA256:    origSHA,
		Ext:           filepath.Ext(srcPath),
	})
	cReq, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/jobs", bytes.NewReader(payload))
	if err != nil {
		return TrialResult{}, err
	}
	cReq.Header.Set("Content-Type", "application/json")
	cResp, err := cli.Do(cReq)
	if err != nil {
		return TrialResult{}, err
	}
	if cResp.StatusCode == http.StatusForbidden {
		cResp.Body.Close()
		return TrialResult{}, ErrWorkerPermissionDenied
	}
	if cResp.StatusCode != http.StatusOK {
		cResp.Body.Close()
		return TrialResult{}, fmt.Errorf("optimizer: remote create job HTTP %d", cResp.StatusCode)
	}
	var st workerJobStatus
	if err := json.NewDecoder(cResp.Body).Decode(&st); err != nil {
		cResp.Body.Close()
		return TrialResult{}, err
	}
	cResp.Body.Close()
	if !identity.ValidID(st.JobID) {
		return TrialResult{}, errors.New("optimizer: invalid remote job identifier")
	}
	jobID := st.JobID
	// Cleanup retains this job's pin and manager. A lost response can belong to
	// an existing deduplicated job, so only cancel on an explicit cancellation or skip.
	cleanupCtx := context.WithoutCancel(ctx)
	cleanup := sync.OnceFunc(func() {
		defer cli.CloseIdleConnections()
		req, err := http.NewRequestWithContext(cleanupCtx, http.MethodDelete, base+"/jobs/"+jobID, nil)
		if err == nil {
			if resp, err := cli.Do(req); err == nil {
				resp.Body.Close()
			}
		}
	})

	if st.Status == "waiting_input" {
		f, err := os.Open(srcPath)
		if err != nil {
			return TrialResult{}, err
		}
		body := func() (io.ReadCloser, error) { return io.NopCloser(io.NewSectionReader(f, 0, origBytes)), nil }
		initial, _ := body()
		uReq, err := http.NewRequestWithContext(ctx, http.MethodPut, base+"/jobs/"+jobID+"/input", initial)
		if err != nil {
			_ = f.Close()
			return TrialResult{}, err
		}
		uReq.ContentLength = origBytes
		uReq.GetBody = body
		// Retain the selected pool while allowing the upload the worker's lease budget.
		upload := *cli
		upload.Timeout = defaultWorkerLease
		uResp, err := upload.Do(uReq)
		_ = f.Close()
		if err != nil {
			return TrialResult{}, err
		}
		uResp.Body.Close()
		if uResp.StatusCode != http.StatusOK {
			return TrialResult{}, fmt.Errorf("optimizer: remote upload HTTP %d", uResp.StatusCode)
		}
	}

	ticker := time.NewTicker(rr.pollEvery())
	defer ticker.Stop()
	for {
		gReq, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/jobs/"+jobID, nil)
		if err != nil {
			return TrialResult{}, err
		}
		gResp, err := cli.Do(gReq)
		if err != nil {
			return TrialResult{}, err
		}
		if gResp.StatusCode != http.StatusOK {
			gResp.Body.Close()
			return TrialResult{}, fmt.Errorf("optimizer: remote poll HTTP %d", gResp.StatusCode)
		}
		st = workerJobStatus{}
		if err := json.NewDecoder(gResp.Body).Decode(&st); err != nil {
			gResp.Body.Close()
			return TrialResult{}, err
		}
		gResp.Body.Close()
		if st.JobID != jobID {
			return TrialResult{}, errors.New("optimizer: remote job changed")
		}
		switch st.Status {
		case "completed":
			rr.mu.Lock()
			rr.cleanup = cleanup
			rr.lastJobID = jobID
			rr.lastSrcKey = dedupKey
			rr.lastOutSHA = st.OutSHA256
			rr.mu.Unlock()
			return st.Trial, nil
		case "skipped":
			cleanup()
			return st.Trial, fmt.Errorf("%w: %s", ErrWorkerSkipped, st.Error)
		case "failed", "cancelled":
			return TrialResult{}, fmt.Errorf("optimizer: remote worker %s: %s", st.Status, st.Error)
		}
		select {
		case <-ctx.Done():
			cleanup()
			return TrialResult{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

// FullEncode downloads the verified encoded output from the remote worker into
// dstPath, verifies its SHA-256 against the worker's reported digest, and cleans
// up the remote staging folder.
func (rr *RemoteRunner) FullEncode(ctx context.Context, _, dstPath, _, _ string) error {
	rr.mu.Lock()
	jobID := rr.lastJobID
	wantSHA := rr.lastOutSHA
	rr.mu.Unlock()
	if jobID == "" {
		return errors.New("optimizer: no active remote worker job")
	}
	defer rr.Close()

	base, err := workerBase(rr.Remote)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, defaultWorkerLease)
	defer cancel()
	cli := peer.NewPeerStreamingHTTPClient(rr.LocalID, rr.Remote, rr.NetworkManager, 30*time.Second)
	defer cli.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/jobs/"+jobID+"/output", nil)
	if err != nil {
		return err
	}
	resp, err := cli.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("optimizer: remote download HTTP %d", resp.StatusCode)
	}
	if hdrSHA := strings.TrimSpace(resp.Header.Get(domain.Header("SHA256"))); hdrSHA != "" {
		if wantSHA != "" && !strings.EqualFold(wantSHA, hdrSHA) {
			return errors.New("optimizer: inconsistent remote output SHA-256")
		}
		wantSHA = hdrSHA
	}
	if len(wantSHA) != sha256.Size*2 {
		return errors.New("optimizer: missing remote output SHA-256")
	}
	out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	h := sha256.New()
	if _, err := io.Copy(io.MultiWriter(out, h), resp.Body); err != nil {
		_ = out.Close()
		_ = os.Remove(dstPath)
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		_ = os.Remove(dstPath)
		return err
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(dstPath)
		return err
	}
	gotSHA := hex.EncodeToString(h.Sum(nil))
	if !strings.EqualFold(gotSHA, wantSHA) {
		_ = os.Remove(dstPath)
		return errors.New("optimizer: downloaded remote output SHA-256 mismatch")
	}
	return nil
}

// VerifyDecode runs local FFmpeg decode verification when LocalVerify is set,
// otherwise confirms the downloaded file is non-empty (already decoded on worker
// and SHA-256 verified over mTLS).
func (rr *RemoteRunner) VerifyDecode(ctx context.Context, path string) error {
	if rr.LocalVerify != nil {
		return rr.LocalVerify.VerifyDecode(ctx, path)
	}
	st, err := os.Stat(path)
	if err != nil || st.Size() == 0 {
		return errors.New("optimizer: remote output file missing or empty")
	}
	return nil
}
