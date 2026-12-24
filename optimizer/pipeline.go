package optimizer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/ffmpegbin"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/identity"
	"github.com/YuanZhe-99/MyGo-MediaCore/probe"
	"github.com/YuanZhe-99/MyGo-MediaCore/safefs"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

// TrialResult holds the quality score and projected savings from a trial encode.
type TrialResult struct {
	Encoder       string
	QualityMetric string  // "vmaf" or "ssim"
	QualityScore  float64 // VMAF 0..100 or SSIM 0..1
	MinScore      float64 // lowest sampled segment score (0 means equal to QualityScore)
	EstSavingsPct float64 // 0..100
}

// OutputVerification summarizes post-encode full-output integrity, duration,
// track preservation, A/V sync, and multi-segment quality checks.
type OutputVerification struct {
	Metric          string
	AvgScore        float64
	MinScore        float64
	DurationDeltaMs int64
	VideoStreams    int
	AudioStreams    int
	SubStreams      int
	AVSyncDeltaMs   int64
	Passed          bool
	Reason          string
}

// Runner abstracts the FFmpeg trial, full encode, and decode verification steps
// so real FFmpeg execution and deterministic unit tests share the exact same
// five-stage state machine and recovery-area commit logic.
type Runner interface {
	TrialEncodeAndEvaluate(ctx context.Context, srcPath, encoder, profile string, origBytes int64) (TrialResult, error)
	FullEncode(ctx context.Context, srcPath, dstPath, encoder, profile string) error
	VerifyDecode(ctx context.Context, path string) error
}

// FullOutputVerifier may be implemented by a Runner to validate the full
// encoded file's duration, streams, A/V compatibility, and quality against the
// source before any replacement occurs.
type FullOutputVerifier interface {
	VerifyFullOutput(ctx context.Context, srcPath, outPath, profile string) (OutputVerification, error)
}

// FFmpegRunner executes real FFmpeg AV1 encoding, multi-segment quality
// measurement (VMAF when available, otherwise SSIM), full-output verification,
// and full null-decode verification.
type FFmpegRunner struct {
	FFmpegBin  string
	FFprobeBin string
	HasLibVMAF bool
	HasSSIM    bool
	MaxThreads int
	BitDepth10 bool // when true, emit 10-bit pixel formats (p010le / yuv420p10le); otherwise safe 8-bit (nv12 / yuv420p)
}

var (
	reVMAF = regexp.MustCompile(`VMAF score:\s*([0-9]+(?:\.[0-9]+)?)`)
	reSSIM = regexp.MustCompile(`All:([0-9]+(?:\.[0-9]+)?)`)
)

func (r FFmpegRunner) ffmpeg() string {
	if r.FFmpegBin != "" {
		return r.FFmpegBin
	}
	if p, _, ok := ffmpegbin.ResolveFFmpeg(); ok {
		return p
	}
	return "ffmpeg"
}

func (r FFmpegRunner) ffprobe() string {
	if r.FFprobeBin != "" {
		return r.FFprobeBin
	}
	if r.FFmpegBin != "" {
		cand := filepath.Join(filepath.Dir(r.FFmpegBin), strings.Replace(filepath.Base(r.FFmpegBin), "ffmpeg", "ffprobe", 1))
		if _, err := os.Stat(cand); err == nil {
			return cand
		}
	}
	if p, ok := ffmpegbin.ResolveFFprobe(); ok {
		return p
	}
	return ""
}

// encoderQualityArgs builds FFmpeg video-encoder arguments for encoder and
// profile, emitting 10-bit pixel formats only when bitDepth10 is true and
// falling back to 8-bit-safe formats (nv12 for HW, yuv420p for SW) otherwise.
func encoderQualityArgs(encoder, profile string, bitDepth10 bool) []string {
	crf := 28
	switch profile {
	case storage.OptProfileArchival:
		crf = 22
	case storage.OptProfileBalanced:
		crf = 32
	default: // visual_first
		crf = 26
	}
	hwPixFmt := "nv12"
	swPixFmt := "yuv420p"
	if bitDepth10 {
		hwPixFmt = "p010le"
		swPixFmt = "yuv420p10le"
	}
	switch encoder {
	case "av1_nvenc":
		return []string{"-c:v", "av1_nvenc", "-preset", "p5", "-rc", "vbr", "-cq", strconv.Itoa(crf), "-pix_fmt", hwPixFmt}
	case "av1_qsv":
		return []string{"-c:v", "av1_qsv", "-global_quality", strconv.Itoa(crf), "-pix_fmt", hwPixFmt}
	case "av1_amf":
		return []string{"-c:v", "av1_amf", "-quality", "quality", "-rc", "cqp", "-qp_i", strconv.Itoa(crf), "-qp_p", strconv.Itoa(crf), "-pix_fmt", hwPixFmt}
	case "libaom-av1":
		return []string{"-c:v", "libaom-av1", "-cpu-used", "6", "-crf", strconv.Itoa(crf), "-b:v", "0", "-pix_fmt", swPixFmt}
	default: // libsvtav1
		return []string{"-c:v", "libsvtav1", "-preset", "6", "-crf", strconv.Itoa(crf), "-pix_fmt", swPixFmt}
	}
}

func sampleOffsetsSec(durationMs int64, clipSec float64) []float64 {
	durSec := float64(durationMs) / 1000.0
	if durSec <= clipSec*1.5 {
		return []float64{0}
	}
	if durSec <= clipSec*4 {
		return []float64{0, math.Max(0, (durSec-clipSec)/2)}
	}
	return []float64{
		math.Max(0, durSec*0.15),
		math.Max(0, durSec*0.50-clipSec/2),
		math.Max(0, durSec*0.85-clipSec),
	}
}

// TrialEncodeAndEvaluate encodes representative segments across srcPath and
// computes VMAF (if libvmaf is available) or SSIM against the original segments.
func (r FFmpegRunner) TrialEncodeAndEvaluate(ctx context.Context, srcPath, encoder, profile string, origBytes int64) (TrialResult, error) {
	bin := r.ffmpeg()
	tmpDir, err := os.MkdirTemp("", domain.Current().Scheme+"-av1-trial-*")
	if err != nil {
		return TrialResult{}, err
	}
	defer os.RemoveAll(tmpDir)

	pinfo, _ := probe.Analyze(ctx, srcPath, false)
	clipSec := 2.0
	if pinfo.DurationMs > 30_000 {
		clipSec = 3.0
	}
	offsets := sampleOffsetsSec(pinfo.DurationMs, clipSec)

	var totalRef, totalEnc int64
	var scores []float64
	metric := ""
	for i, off := range offsets {
		refClip := filepath.Join(tmpDir, fmt.Sprintf("ref-%d.mkv", i))
		encClip := filepath.Join(tmpDir, fmt.Sprintf("enc-%d.mkv", i))
		extArgs := []string{"-hide_banner", "-loglevel", "error", "-y"}
		if off > 0 {
			extArgs = append(extArgs, "-ss", fmt.Sprintf("%.3f", off))
		}
		extArgs = append(extArgs, "-i", srcPath, "-t", fmt.Sprintf("%.3f", clipSec), "-an", "-sn", "-c:v", "copy", refClip)
		extCmd := exec.CommandContext(ctx, bin, extArgs...)
		hideCommandWindow(extCmd)
		if out, err := extCmd.CombinedOutput(); err != nil {
			return TrialResult{}, fmt.Errorf("optimizer: extract trial sample %d: %v (%s)", i, err, strings.TrimSpace(string(out)))
		}
		refInfo, err := os.Stat(refClip)
		if err != nil || refInfo.Size() == 0 {
			continue
		}
		args := []string{"-hide_banner", "-loglevel", "error", "-y", "-i", refClip, "-an", "-sn"}
		if r.MaxThreads > 0 {
			args = append(args, "-threads", strconv.Itoa(r.MaxThreads))
		}
		args = append(args, encoderQualityArgs(encoder, profile, r.BitDepth10)...)
		args = append(args, encClip)
		encCmd := exec.CommandContext(ctx, bin, args...)
		hideCommandWindow(encCmd)
		if out, err := encCmd.CombinedOutput(); err != nil {
			return TrialResult{}, fmt.Errorf("optimizer: trial encode (%s): %v (%s)", encoder, err, strings.TrimSpace(string(out)))
		}
		encInfo, err := os.Stat(encClip)
		if err != nil || encInfo.Size() == 0 {
			return TrialResult{}, errors.New("optimizer: empty trial encoded clip")
		}
		m, sc, err := r.measureQuality(ctx, encClip, refClip)
		if err != nil {
			return TrialResult{}, err
		}
		metric = m
		scores = append(scores, sc)
		totalRef += refInfo.Size()
		totalEnc += encInfo.Size()
	}
	if totalRef == 0 || len(scores) == 0 {
		return TrialResult{}, errors.New("optimizer: empty trial reference clip")
	}
	sum, minSc := 0.0, scores[0]
	for _, sc := range scores {
		sum += sc
		if sc < minSc {
			minSc = sc
		}
	}
	savings := (1.0 - float64(totalEnc)/float64(totalRef)) * 100.0
	return TrialResult{
		Encoder:       encoder,
		QualityMetric: metric,
		QualityScore:  sum / float64(len(scores)),
		MinScore:      minSc,
		EstSavingsPct: savings,
	}, nil
}

func (r FFmpegRunner) measureQuality(ctx context.Context, encPath, refPath string) (string, float64, error) {
	return r.measureQualityAt(ctx, encPath, refPath, 0, 0)
}

// measureQualityAt evaluates VMAF (or SSIM fallback) between encPath and
// refPath, optionally restricted to [offsetSec, offsetSec+durationSec] via
// frame-accurate seeking on both inputs. Streams are normalized with
// settb=AVTB,setpts=N/FRAME_RATE/TB so container timebase differences (e.g.
// MP4 1/12288 vs MKV 1/1000 rounding) never cause framesync misalignment.
func (r FFmpegRunner) measureQualityAt(ctx context.Context, encPath, refPath string, offsetSec, durationSec float64) (string, float64, error) {
	bin := r.ffmpeg()
	buildArgs := func(filter string) []string {
		args := []string{"-hide_banner"}
		if durationSec > 0 {
			args = append(args,
				"-ss", fmt.Sprintf("%.3f", offsetSec), "-t", fmt.Sprintf("%.3f", durationSec), "-i", encPath,
				"-ss", fmt.Sprintf("%.3f", offsetSec), "-t", fmt.Sprintf("%.3f", durationSec), "-i", refPath,
			)
		} else {
			args = append(args, "-i", encPath, "-i", refPath)
		}
		args = append(args,
			"-lavfi", "[0:v]settb=AVTB,setpts=N/FRAME_RATE/TB[e];[1:v]settb=AVTB,setpts=N/FRAME_RATE/TB[r];[e][r]"+filter,
			"-f", "null", "-",
		)
		return args
	}
	if r.HasLibVMAF {
		cmd := exec.CommandContext(ctx, bin, buildArgs("libvmaf")...)
		hideCommandWindow(cmd)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Run(); err == nil {
			if m := reVMAF.FindStringSubmatch(stderr.String()); len(m) == 2 {
				if v, err := strconv.ParseFloat(m[1], 64); err == nil {
					return "vmaf", v, nil
				}
			}
		}
	}
	cmd := exec.CommandContext(ctx, bin, buildArgs("ssim")...)
	hideCommandWindow(cmd)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", 0, fmt.Errorf("optimizer: ssim evaluation failed: %v", err)
	}
	if m := reSSIM.FindStringSubmatch(stderr.String()); len(m) == 2 {
		if v, err := strconv.ParseFloat(m[1], 64); err == nil {
			return "ssim", v, nil
		}
	}
	return "", 0, errors.New("optimizer: could not parse quality score from ffmpeg output")
}

// FullEncode runs the permanent AV1 encode to dstPath while preserving metadata,
// chapters, audio, and subtitle streams losslessly (-c:a copy -c:s copy).
func (r FFmpegRunner) FullEncode(ctx context.Context, srcPath, dstPath, encoder, profile string) error {
	args := []string{
		"-hide_banner", "-loglevel", "error", "-y",
		"-i", srcPath,
		"-map", "0:v:0", "-map", "0:a?", "-map", "0:s?",
		"-map_metadata", "0", "-map_chapters", "0",
	}
	if r.MaxThreads > 0 {
		args = append(args, "-threads", strconv.Itoa(r.MaxThreads))
	}
	args = append(args, encoderQualityArgs(encoder, profile, r.BitDepth10)...)
	args = append(args, "-c:a", "copy", "-c:s", "copy", dstPath)
	cmd := exec.CommandContext(ctx, r.ffmpeg(), args...)
	hideCommandWindow(cmd)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("optimizer: full encode failed: %v (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// VerifyDecode decodes the encoded AV1 file to null with -xerror to verify full
// stream integrity before any replacement or commit occurs.
func (r FFmpegRunner) VerifyDecode(ctx context.Context, path string) error {
	cmd := exec.CommandContext(ctx, r.ffmpeg(), "-hide_banner", "-v", "error", "-xerror", "-i", path, "-f", "null", "-")
	hideCommandWindow(cmd)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("optimizer: decode verification failed: %v (%s)", err, strings.TrimSpace(string(out)))
	}
	if msg := strings.TrimSpace(string(out)); msg != "" {
		return fmt.Errorf("optimizer: decode verification emitted errors: %s", msg)
	}
	return nil
}

type ffprobeSummary struct {
	durationMs int64
	videoCount int
	audioCount int
	subCount   int
	videoStart float64
	audioStart float64
	hasAudio   bool
	videoCodec string
}

func probeStreams(ctx context.Context, ffprobeBin, path string) (ffprobeSummary, error) {
	if ffprobeBin == "" {
		pi, err := probe.Analyze(ctx, path, false)
		if err != nil {
			return ffprobeSummary{}, err
		}
		vc := 0
		if pi.VideoCodec != "" {
			vc = 1
		}
		return ffprobeSummary{durationMs: pi.DurationMs, videoCount: vc, videoCodec: pi.VideoCodec}, nil
	}
	pctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(pctx, ffprobeBin, "-v", "error", "-print_format", "json", "-show_format", "-show_streams", path)
	hideCommandWindow(cmd)
	out, err := cmd.Output()
	if err != nil {
		return ffprobeSummary{}, err
	}
	var raw struct {
		Format struct {
			Duration string `json:"duration"`
		} `json:"format"`
		Streams []struct {
			CodecType string `json:"codec_type"`
			CodecName string `json:"codec_name"`
			StartTime string `json:"start_time"`
		} `json:"streams"`
	}
	if err := json.Unmarshal(out, &raw); err != nil {
		return ffprobeSummary{}, err
	}
	var sum ffprobeSummary
	if sec, err := strconv.ParseFloat(raw.Format.Duration, 64); err == nil && sec > 0 {
		sum.durationMs = int64(sec * 1000)
	}
	for _, st := range raw.Streams {
		switch st.CodecType {
		case "video":
			sum.videoCount++
			if sum.videoCodec == "" {
				sum.videoCodec = strings.ToLower(st.CodecName)
				sum.videoStart, _ = strconv.ParseFloat(st.StartTime, 64)
			}
		case "audio":
			sum.audioCount++
			if !sum.hasAudio {
				sum.hasAudio = true
				sum.audioStart, _ = strconv.ParseFloat(st.StartTime, 64)
			}
		case "subtitle":
			sum.subCount++
		}
	}
	return sum, nil
}

// VerifyFullOutput checks the completed AV1 output's duration, video/audio/sub
// streams, A/V start-time drift, and multi-segment quality against srcPath.
func (r FFmpegRunner) VerifyFullOutput(ctx context.Context, srcPath, outPath, profile string) (OutputVerification, error) {
	fp := r.ffprobe()
	srcSum, err := probeStreams(ctx, fp, srcPath)
	if err != nil {
		return OutputVerification{}, fmt.Errorf("optimizer: probe source: %w", err)
	}
	outSum, err := probeStreams(ctx, fp, outPath)
	if err != nil {
		return OutputVerification{}, fmt.Errorf("optimizer: probe output: %w", err)
	}
	res := OutputVerification{
		VideoStreams: outSum.videoCount,
		AudioStreams: outSum.audioCount,
		SubStreams:   outSum.subCount,
	}
	if fp != "" && outSum.videoCount < 1 {
		res.Reason = "output missing video stream"
		return res, nil
	}
	if fp != "" && outSum.audioCount < srcSum.audioCount {
		res.Reason = fmt.Sprintf("output dropped audio stream (%d < %d)", outSum.audioCount, srcSum.audioCount)
		return res, nil
	}
	if fp != "" && outSum.subCount < srcSum.subCount {
		res.Reason = fmt.Sprintf("output dropped subtitle stream (%d < %d)", outSum.subCount, srcSum.subCount)
		return res, nil
	}
	if srcSum.durationMs > 0 && outSum.durationMs > 0 {
		delta := srcSum.durationMs - outSum.durationMs
		if delta < 0 {
			delta = -delta
		}
		res.DurationDeltaMs = delta
		allowed := int64(2000)
		if pct := srcSum.durationMs / 100; pct > allowed {
			allowed = pct
		}
		if delta > allowed {
			res.Reason = fmt.Sprintf("duration drift %dms exceeds tolerance %dms", delta, allowed)
			return res, nil
		}
	}
	if fp != "" && srcSum.hasAudio && outSum.hasAudio {
		srcDrift := srcSum.audioStart - srcSum.videoStart
		outDrift := outSum.audioStart - outSum.videoStart
		diffMs := int64(math.Abs(outDrift-srcDrift) * 1000)
		res.AVSyncDeltaMs = diffMs
		if diffMs > 500 {
			res.Reason = fmt.Sprintf("A/V start drift %dms exceeds 500ms", diffMs)
			return res, nil
		}
	}

	// Evaluate actual full output quality (full file when <= 10s, else 3 segments).
	durMs := srcSum.durationMs
	if durMs == 0 {
		durMs = outSum.durationMs
	}
	if durMs <= 10_000 {
		m, sc, err := r.measureQuality(ctx, outPath, srcPath)
		if err != nil {
			return res, err
		}
		res.Metric = m
		res.AvgScore = sc
		res.MinScore = sc
	} else {
		offsets := sampleOffsetsSec(durMs, 3.0)
		var scores []float64
		for _, off := range offsets {
			m, sc, err := r.measureQualityAt(ctx, outPath, srcPath, off, 3.0)
			if err != nil {
				continue
			}
			res.Metric = m
			scores = append(scores, sc)
		}
		if len(scores) == 0 {
			res.Reason = "unable to sample full output quality"
			return res, nil
		}
		sum, minSc := 0.0, scores[0]
		for _, sc := range scores {
			sum += sc
			if sc < minSc {
				minSc = sc
			}
		}
		res.AvgScore = sum / float64(len(scores))
		res.MinScore = minSc
	}
	minQ := qualityThreshold(profile, res.Metric)
	lowMargin := 2.0
	if res.Metric == "ssim" {
		lowMargin = 0.02
	}
	if res.AvgScore < minQ || res.MinScore < minQ-lowMargin {
		res.Reason = fmt.Sprintf("full output quality %s avg=%.3f min=%.3f below threshold %.3f", res.Metric, res.AvgScore, res.MinScore, minQ)
		return res, nil
	}
	res.Passed = true
	return res, nil
}

// qualityThreshold returns the minimum acceptable quality score for profile and metric.
func qualityThreshold(profile, metric string) float64 {
	if strings.EqualFold(metric, "vmaf") {
		switch profile {
		case storage.OptProfileArchival:
			return 98.0
		case storage.OptProfileBalanced:
			return 95.0
		default:
			return 97.0
		}
	}
	switch profile {
	case storage.OptProfileArchival:
		return 0.985
	case storage.OptProfileBalanced:
		return 0.960
	default:
		return 0.975
	}
}

// isAV1Codec reports whether codec denotes an AV1 bitstream ("av1" or "av01", case-insensitive).
func isAV1Codec(codec string) bool {
	c := strings.ToLower(strings.TrimSpace(codec))
	return c == "av1" || c == "av01"
}

// checkTrialGate checks trial average quality, measured minimum-segment quality
// (when MinScore > 0), and optionally the minimum estimated savings percentage.
// Returns: (true, "") when passed, or (false, reason) when rejected.
func checkTrialGate(profile string, trial TrialResult, minSavingsPct int, checkSavings bool) (bool, string) {
	minQ := qualityThreshold(profile, trial.QualityMetric)
	if trial.QualityScore < minQ {
		return false, fmt.Sprintf("Quality gate failed (%s %.3f < %.3f); original untouched", trial.QualityMetric, trial.QualityScore, minQ)
	}
	lowMargin := 0.02
	if strings.EqualFold(trial.QualityMetric, "vmaf") {
		lowMargin = 2.0
	}
	if trial.MinScore > 0 && trial.MinScore < minQ-lowMargin {
		return false, fmt.Sprintf("Quality gate failed (%s min %.3f < %.3f); original untouched", trial.QualityMetric, trial.MinScore, minQ-lowMargin)
	}
	if checkSavings && trial.EstSavingsPct < float64(minSavingsPct) {
		return false, fmt.Sprintf("Estimated savings %.1f%% below minimum %d%%; original untouched", trial.EstSavingsPct, minSavingsPct)
	}
	return true, ""
}

// ArchiveFunc optionally archives and SHA-256-verifies an original file on a
// remote peer before OptModeArchive commits a local AV1 replacement.
type ArchiveFunc func(ctx context.Context, file identity.MediaFile, absPath string) error

// OptimizeFile executes the complete 5-stage permanent AV1 pipeline for one
// local media file. Originals are never overwritten directly, pre-existing
// sibling targets (e.g. an unrelated .mkv next to .mp4) are never displaced,
// actual full-output savings and quality are verified, and Replace mode uses a
// durable recovery-area journal before moving bytes.
func OptimizeFile(
	ctx context.Context,
	store *storage.Store,
	runner Runner,
	policy storage.OptimizerPolicy,
	file identity.MediaFile,
	mediaID identity.MediaID,
	encoder string,
) (storage.OptimizerJob, error) {
	return OptimizeFileWithOptions(ctx, store, runner, policy, file, mediaID, encoder, "", nil)
}

// OptimizeFileWithOptions runs the 5-stage AV1 pipeline with optional
// distributed worker attribution (workerNodeID) and cross-node archive hook
// (archiveFn, called and verified before local replacement in OptModeArchive).
func OptimizeFileWithOptions(
	ctx context.Context,
	store *storage.Store,
	runner Runner,
	policy storage.OptimizerPolicy,
	file identity.MediaFile,
	mediaID identity.MediaID,
	encoder string,
	workerNodeID identity.NodeID,
	archiveFn ArchiveFunc,
) (storage.OptimizerJob, error) {
	if isAV1Codec(file.VideoCodec) {
		return storage.OptimizerJob{}, errors.New("optimizer: file is already AV1")
	}
	srcPath := filepath.Join(file.RootPath, filepath.FromSlash(file.RelPath))
	if _, err := safefs.PathWithinRoot(file.RootPath, srcPath); err != nil {
		return storage.OptimizerJob{}, fmt.Errorf("optimizer: source path invalid: %w", err)
	}
	srcInfo, err := os.Stat(srcPath)
	if err != nil {
		return storage.OptimizerJob{}, fmt.Errorf("optimizer: source file unavailable: %w", err)
	}
	if srcInfo.Size() == 0 {
		return storage.OptimizerJob{}, errors.New("optimizer: source file is empty")
	}

	// Verify source identity against recorded hash before encoding.
	origSHA, err := probe.HashFile(ctx, srcPath)
	if err != nil {
		return storage.OptimizerJob{}, fmt.Errorf("optimizer: hash source: %w", err)
	}
	if file.ContentHash != "" && !strings.EqualFold(origSHA, file.ContentHash) {
		return storage.OptimizerJob{}, errors.New("optimizer: source file content changed since scan")
	}
	origSyncFileID := ""
	if smf, serr := store.GetSyncMediaFile(ctx, file.FileID); serr == nil {
		origSyncFileID = smf.SyncFileID
	}
	origSize := srcInfo.Size()
	origMtime := srcInfo.ModTime().UnixNano()
	origContainer := file.Container
	if origContainer == "" {
		origContainer = strings.TrimPrefix(strings.ToLower(filepath.Ext(srcPath)), ".")
	}

	// Honor per-work "optimizer_keep_original" lock if set.
	if locks, err := store.ListFieldLocks(ctx, mediaID); err == nil {
		for _, lk := range locks {
			if lk == "optimizer_keep_original" {
				return storage.OptimizerJob{}, errors.New("optimizer: work locked to keep original")
			}
		}
	}

	baseNoExt := strings.TrimSuffix(srcPath, filepath.Ext(srcPath))
	finalPath := baseNoExt + ".mkv"

	// Refuse early before wasting encode time if Replace/Archive would collide
	// with a distinct pre-existing file (e.g. OPT-101.mp4 -> OPT-101.mkv when
	// OPT-101.mkv already exists).
	if policy.ReplaceMode != storage.OptModeKeepBoth && !safefs.SamePath(srcPath, finalPath) {
		if _, err := os.Lstat(finalPath); err == nil {
			return storage.OptimizerJob{}, fmt.Errorf("optimizer: target %s already exists; refusing to overwrite: %w", filepath.Base(finalPath), os.ErrExist)
		}
	}

	// Acquire file-level job lock in media.db (enforced by partial unique index).
	job, err := store.CreateOptimizerJob(ctx, storage.OptimizerJob{
		LibraryID:    file.LibraryID,
		MediaID:      mediaID,
		SrcEditionID: file.EditionID,
		SrcFileID:    file.FileID,
		WorkerNodeID: workerNodeID,
		Encoder:      encoder,
		Stage:        "analyzing",
		OrigBytes:    origSize,
		FinalPath:    finalPath,
		Detail:       "Analyzing source stream",
	})
	if err != nil {
		return storage.OptimizerJob{}, err
	}

	failJob := func(err error) (storage.OptimizerJob, error) {
		job.Stage = "failed"
		job.Detail = err.Error()
		_ = store.UpdateOptimizerJob(ctx, job)
		return job, err
	}
	skipJob := func(reason string) (storage.OptimizerJob, error) {
		job.Stage = "skipped"
		job.Detail = reason
		_ = store.UpdateOptimizerJob(ctx, job)
		return job, nil
	}

	// Ensure runners holding remote worker state release staged files on skip/error/cancel.
	if closer, ok := runner.(interface{ Close() }); ok {
		defer closer.Close()
	}

	// Stage 2 & 3: Trial encode and quality/savings gate.
	job.Stage = "trial_encode"
	job.Detail = "Running trial encode and quality evaluation"
	_ = store.UpdateOptimizerJob(ctx, job)

	if rr, ok := runner.(*RemoteRunner); ok && rr.MinSavingsPct == 0 && policy.MinSavingsPct > 0 {
		rr.MinSavingsPct = policy.MinSavingsPct
	}
	trial, err := runner.TrialEncodeAndEvaluate(ctx, srcPath, encoder, policy.Profile, origSize)
	if err != nil {
		if errors.Is(err, ErrWorkerSkipped) {
			job.QualityMetric = trial.QualityMetric
			job.QualityScore = trial.QualityScore
			job.EstSavingsPct = trial.EstSavingsPct
			return skipJob(err.Error())
		}
		return failJob(err)
	}
	job.QualityMetric = trial.QualityMetric
	job.QualityScore = trial.QualityScore
	job.EstSavingsPct = trial.EstSavingsPct
	job.Stage = "quality_eval"
	_ = store.UpdateOptimizerJob(ctx, job)

	if ok, reason := checkTrialGate(policy.Profile, trial, policy.MinSavingsPct, true); !ok {
		return skipJob(reason)
	}

	// Stage 4: Full encode to exclusive temporary sibling file (never touching original).
	tmpFile, tmpOut, err := safefs.CreateTempExclusive(filepath.Dir(srcPath), filepath.Base(baseNoExt)+domain.Hidden("av1-tmp-")+job.JobID[:8]+"-")
	if err != nil {
		return failJob(err)
	}
	_ = tmpFile.Close()
	// Ensure .mkv extension so FFmpeg selects Matroska muxer.
	tmpOutMKV := tmpOut + ".mkv"
	if err := safefs.LinkOrMoveNoOverwrite(tmpOut, tmpOutMKV); err != nil {
		_ = os.Remove(tmpOut)
		return failJob(err)
	}
	tmpOut = tmpOutMKV
	defer os.Remove(tmpOut)

	job.Stage = "full_encode"
	job.TmpPath = tmpOut
	job.Detail = "Encoding full AV1 stream"
	_ = store.UpdateOptimizerJob(ctx, job)

	if err := runner.FullEncode(ctx, srcPath, tmpOut, encoder, policy.Profile); err != nil {
		return failJob(err)
	}

	// Stage 5: Decode verify, full-output quality/track/savings verify, & source re-check.
	job.Stage = "verifying"
	job.Detail = "Verifying decode integrity, actual savings, and SHA-256"
	_ = store.UpdateOptimizerJob(ctx, job)

	if err := runner.VerifyDecode(ctx, tmpOut); err != nil {
		return failJob(err)
	}
	outInfo, err := os.Stat(tmpOut)
	if err != nil || outInfo.Size() == 0 {
		return failJob(errors.New("optimizer: encoded output missing or empty"))
	}
	actualSavings := (1.0 - float64(outInfo.Size())/float64(origSize)) * 100.0
	job.OutBytes = outInfo.Size()
	job.ActualSavingsPct = actualSavings
	if actualSavings < float64(policy.MinSavingsPct) {
		return skipJob(fmt.Sprintf("Actual full-output savings %.1f%% below minimum %d%%; original untouched", actualSavings, policy.MinSavingsPct))
	}
	if fv, ok := runner.(FullOutputVerifier); ok {
		ver, err := fv.VerifyFullOutput(ctx, srcPath, tmpOut, policy.Profile)
		if err != nil {
			return failJob(err)
		}
		job.OutQualityMetric = ver.Metric
		job.OutQualityScore = ver.AvgScore
		if !ver.Passed {
			return skipJob("Full-output verification failed: " + ver.Reason + "; original untouched")
		}
	}

	outSHA, err := probe.HashFile(ctx, tmpOut)
	if err != nil {
		return failJob(err)
	}

	// Re-verify source file is completely unchanged before mutating any paths.
	if curInfo, err := os.Stat(srcPath); err != nil || curInfo.Size() != origSize || curInfo.ModTime().UnixNano() != origMtime {
		return failJob(errors.New("optimizer: source file changed during encoding; aborting safely"))
	}
	if curSHA, err := probe.HashFile(ctx, srcPath); err != nil || !strings.EqualFold(curSHA, origSHA) {
		return failJob(errors.New("optimizer: source file hash changed during encoding; aborting safely"))
	}

	// Safe zero-overwrite commit according to ReplaceMode.
	switch policy.ReplaceMode {
	case storage.OptModeKeepBoth:
		av1Base := filepath.Base(baseNoExt) + ".av1.mkv"
		av1Path, err := safefs.MoveToUniqueNoOverwrite(ctx, tmpOut, filepath.Dir(srcPath), av1Base, job.JobID[:8])
		if err != nil {
			return failJob(err)
		}
		av1Info, _ := os.Stat(av1Path)
		mtime := outInfo.ModTime().UnixNano()
		if av1Info != nil {
			mtime = av1Info.ModTime().UnixNano()
		}
		rel, _ := filepath.Rel(file.RootPath, av1Path)
		newFile, err := store.AddMediaFile(ctx, identity.MediaFile{
			MediaID:           mediaID,
			EditionID:         file.EditionID,
			LibraryID:         file.LibraryID,
			RootPath:          file.RootPath,
			RelPath:           filepath.ToSlash(rel),
			SizeBytes:         outInfo.Size(),
			MtimeNs:           mtime,
			ContentHash:       outSHA,
			Container:         "mkv",
			VideoCodec:        "av1",
			AudioCodec:        file.AudioCodec,
			Width:             file.Width,
			Height:            file.Height,
			DurationMs:        file.DurationMs,
			DerivedFromFileID: file.FileID,
			FileRole:          identity.FileRoleAV1Derivative,
			Available:         true,
		})
		if err != nil {
			_ = os.Remove(av1Path)
			return failJob(err)
		}
		if err := store.SetMediaFileDerivedLineage(ctx, newFile.FileID, origSHA, origSyncFileID); err != nil {
			return failJob(err)
		}
		_ = store.PublishWorkCatalogRevision(ctx, mediaID)
		job.OutFileID = newFile.FileID
		job.FinalPath = av1Path
		job.TmpPath = ""
		job.Stage = "completed"
		job.Detail = fmt.Sprintf("Verified AV1 file added alongside original (saved %.1f%%)", actualSavings)
		_ = store.UpdateOptimizerJob(ctx, job)
		return job, nil

	case storage.OptModeArchive:
		if !safefs.SamePath(srcPath, finalPath) {
			if _, err := os.Lstat(finalPath); err == nil {
				return failJob(fmt.Errorf("optimizer: target %s already exists: %w", filepath.Base(finalPath), os.ErrExist))
			}
		}
		if archiveFn != nil {
			if err := archiveFn(ctx, file, srcPath); err != nil {
				return failJob(fmt.Errorf("optimizer: remote archive verification failed (original untouched): %w", err))
			}
		}
		archiveDir := filepath.Join(file.RootPath, domain.Hidden("archive"))
		archivePath, err := safefs.MoveToUniqueNoOverwrite(ctx, srcPath, archiveDir, job.JobID[:8]+"_"+filepath.Base(srcPath), "orig")
		if err != nil {
			return failJob(err)
		}
		if _, _, err := safefs.MoveNoOverwrite(ctx, tmpOut, finalPath, outSHA, false); err != nil {
			_, _, _ = safefs.MoveNoOverwrite(ctx, archivePath, srcPath, origSHA, false)
			return failJob(fmt.Errorf("optimizer: commit archive output (original restored): %w", err))
		}
		rel, _ := filepath.Rel(file.RootPath, finalPath)
		fInfo, _ := os.Stat(finalPath)
		mtime := outInfo.ModTime().UnixNano()
		if fInfo != nil {
			mtime = fInfo.ModTime().UnixNano()
		}
		if err := store.UpdateMediaFileAfterAV1Full(ctx, file.FileID, filepath.ToSlash(rel), "mkv", "av1", outInfo.Size(), mtime, outSHA, identity.FileRoleAV1Derivative, ""); err != nil {
			_, _, _ = safefs.MoveNoOverwrite(ctx, finalPath, tmpOut, outSHA, false)
			_, _, _ = safefs.MoveNoOverwrite(ctx, archivePath, srcPath, origSHA, false)
			return failJob(err)
		}
		if err := store.SetMediaFileDerivedLineage(ctx, file.FileID, origSHA, origSyncFileID); err != nil {
			return failJob(err)
		}
		_ = store.PublishWorkCatalogRevision(ctx, mediaID)
		job.OutFileID = file.FileID
		job.FinalPath = finalPath
		job.TmpPath = ""
		job.Stage = "completed"
		if archiveFn != nil {
			// Remote archive copy was independently SHA-256-verified before
			// replacement; remove the temporary local archive staging copy now
			// that media.db points to the verified AV1 output (PLAN.md §10.2).
			_ = os.Remove(archivePath)
			job.Detail = fmt.Sprintf("Verified AV1 committed (saved %.1f%%); original archived on remote node", actualSavings)
		} else {
			job.Detail = fmt.Sprintf("Verified AV1 committed (saved %.1f%%); original archived", actualSavings)
		}
		_ = store.UpdateOptimizerJob(ctx, job)
		return job, nil

	default: // replace with durable journal & recovery area
		if !safefs.SamePath(srcPath, finalPath) {
			if _, err := os.Lstat(finalPath); err == nil {
				return failJob(fmt.Errorf("optimizer: target %s already exists; refusing to overwrite: %w", filepath.Base(finalPath), os.ErrExist))
			}
		}
		recoveryDir := filepath.Join(file.RootPath, domain.Hidden("recovery"))
		if err := os.MkdirAll(recoveryDir, 0o755); err != nil {
			return failJob(err)
		}
		recID := string(identity.NewFileID())
		recPath := filepath.Join(recoveryDir, recID[:12]+"_"+filepath.Base(srcPath))
		if _, err := os.Lstat(recPath); err == nil {
			recPath = filepath.Join(recoveryDir, recID+"_"+filepath.Base(srcPath))
		}
		finalRel, err := filepath.Rel(file.RootPath, finalPath)
		if err != nil {
			return failJob(err)
		}
		finalRelSlash := filepath.ToSlash(filepath.Clean(finalRel))

		// Write recovery journal BEFORE moving the original so crashes are recoverable.
		rec, err := store.RecordOptimizerRecovery(ctx, storage.OptimizerRecovery{
			RecoveryID:       recID,
			JobID:            job.JobID,
			LibraryID:        file.LibraryID,
			MediaID:          mediaID,
			OrigFileID:       file.FileID,
			ReplacedByFileID: file.FileID,
			OrigRootPath:     file.RootPath,
			OrigRelPath:      file.RelPath,
			RecoveryPath:     recPath,
			OrigSHA256:       origSHA,
			OrigBytes:        origSize,
			OrigCodec:        file.VideoCodec,
			OrigContainer:    origContainer,
			OrigMtimeNs:      origMtime,
			ReplacedRelPath:  finalRelSlash,
			ReplacedSHA256:   outSHA,
			ReplacedBytes:    outInfo.Size(),
			State:            "staging",
			ExpiresAt:        time.Now().UTC().AddDate(0, 0, policy.RetentionDays),
		})
		if err != nil {
			return failJob(err)
		}
		job.RecoveryID = rec.RecoveryID
		job.RecoveryPath = recPath
		_ = store.UpdateOptimizerJob(ctx, job)

		// Step 1: Move original into recovery area without overwrite.
		if _, _, err := safefs.MoveNoOverwrite(ctx, srcPath, recPath, origSHA, false); err != nil {
			// Only mark rolled_back if the original is still verified intact at srcPath;
			// otherwise leave "staging" so RecoverInterrupted reconciles safely.
			if curSHA, herr := probe.HashFile(ctx, srcPath); herr == nil && strings.EqualFold(curSHA, origSHA) {
				_ = store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "rolled_back")
			}
			return failJob(fmt.Errorf("optimizer: move original to recovery area: %w", err))
		}
		if err := store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "orig_moved"); err != nil {
			// Do not publish AV1 if durable journal advance failed; restore original cleanly.
			if _, _, rbErr := safefs.MoveNoOverwrite(ctx, recPath, srcPath, origSHA, false); rbErr == nil {
				_ = store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "rolled_back")
			}
			return failJob(fmt.Errorf("optimizer: advance recovery journal to orig_moved: %w", err))
		}

		// Step 2: Publish verified AV1 output at finalPath without overwrite.
		if _, _, err := safefs.MoveNoOverwrite(ctx, tmpOut, finalPath, outSHA, false); err != nil {
			// Roll back original safely before reporting failure.
			_, _, rbErr := safefs.MoveNoOverwrite(ctx, recPath, srcPath, origSHA, false)
			if rbErr == nil {
				_ = store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "rolled_back")
			}
			return failJob(fmt.Errorf("optimizer: publish AV1 output at %s: %w", filepath.Base(finalPath), err))
		}

		// Step 3: Commit media.db row and mark recovery journal committed.
		fInfo, _ := os.Stat(finalPath)
		mtime := outInfo.ModTime().UnixNano()
		if fInfo != nil {
			mtime = fInfo.ModTime().UnixNano()
		}
		if err := store.UpdateMediaFileAfterAV1Full(ctx, file.FileID, finalRelSlash, "mkv", "av1", outInfo.Size(), mtime, outSHA, identity.FileRoleAV1Derivative, ""); err != nil {
			if _, _, parkErr := safefs.MoveNoOverwrite(ctx, finalPath, tmpOut, outSHA, false); parkErr == nil {
				if _, _, rbErr := safefs.MoveNoOverwrite(ctx, recPath, srcPath, origSHA, false); rbErr == nil {
					_ = store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "rolled_back")
				}
			}
			return failJob(err)
		}
		if err := store.SetMediaFileDerivedLineage(ctx, file.FileID, origSHA, origSyncFileID); err != nil {
			return failJob(err)
		}
		if err := store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "committed"); err != nil {
			return failJob(err)
		}
		_ = store.PublishWorkCatalogRevision(ctx, mediaID)
		job.OutFileID = file.FileID
		job.FinalPath = finalPath
		job.TmpPath = ""
		job.Stage = "completed"
		job.Detail = fmt.Sprintf("Verified AV1 committed (saved %.1f%%); original kept in recovery area for %d days", actualSavings, policy.RetentionDays)
		_ = store.UpdateOptimizerJob(ctx, job)
		return job, nil
	}
}

// RestoreOriginal restores a replaced original file from the recovery area
// ONLY after verifying:
//  1. the recovery file matches its recorded OrigSHA256 and OrigBytes;
//  2. the current AV1 replacement file still matches ReplacedSHA256 (if present);
//  3. the original path is not occupied by an unrelated file.
func RestoreOriginal(ctx context.Context, store *storage.Store, recoveryID string) error {
	rec, err := store.GetOptimizerRecovery(ctx, recoveryID)
	if err != nil {
		return err
	}
	if !rec.RestoredAt.IsZero() || rec.State == "restored" {
		return nil
	}
	if rec.State != "" && rec.State != "committed" && rec.State != "needs_attention" {
		return fmt.Errorf("optimizer: recovery %s is in state %q and cannot be restored", recoveryID, rec.State)
	}
	recInfo, err := os.Stat(rec.RecoveryPath)
	if err != nil {
		return fmt.Errorf("optimizer: read recovery file: %w", err)
	}
	if rec.OrigBytes > 0 && recInfo.Size() != rec.OrigBytes {
		return fmt.Errorf("optimizer: recovery size mismatch (got %d, want %d)", recInfo.Size(), rec.OrigBytes)
	}
	gotSHA, err := probe.HashFile(ctx, rec.RecoveryPath)
	if err != nil {
		return fmt.Errorf("optimizer: hash recovery file: %w", err)
	}
	if !strings.EqualFold(gotSHA, rec.OrigSHA256) {
		return fmt.Errorf("optimizer: recovery SHA-256 mismatch (got %s, want %s)", gotSHA, rec.OrigSHA256)
	}

	origFull := filepath.Join(rec.OrigRootPath, filepath.FromSlash(rec.OrigRelPath))
	if _, err := safefs.PathWithinRoot(rec.OrigRootPath, origFull); err != nil {
		return fmt.Errorf("optimizer: invalid original path: %w", err)
	}

	repRel := rec.ReplacedRelPath
	repWantSHA := rec.ReplacedSHA256
	if f, err := store.GetMediaFile(ctx, rec.OrigFileID); err == nil {
		if repRel == "" {
			repRel = f.RelPath
		}
		if repWantSHA == "" && isAV1Codec(f.VideoCodec) {
			repWantSHA = f.ContentHash
		}
	}
	repFull := ""
	if repRel != "" {
		repFull = filepath.Join(rec.OrigRootPath, filepath.FromSlash(repRel))
		if _, err := safefs.PathWithinRoot(rec.OrigRootPath, repFull); err != nil {
			return fmt.Errorf("optimizer: invalid replacement path: %w", err)
		}
	}

	// Verify identity of the file currently sitting at repFull BEFORE touching anything.
	repExists := false
	if repFull != "" {
		if _, err := os.Lstat(repFull); err == nil {
			repExists = true
			if repWantSHA == "" {
				return errors.New("optimizer: refusing to remove replacement file without recorded SHA-256")
			}
			curRepSHA, herr := probe.HashFile(ctx, repFull)
			if herr != nil {
				return fmt.Errorf("optimizer: hash replacement file: %w", herr)
			}
			if !strings.EqualFold(curRepSHA, repWantSHA) {
				return fmt.Errorf("optimizer: refusing to delete %s — file content changed since AV1 optimization", filepath.Base(repFull))
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}

	origContainer := rec.OrigContainer
	if origContainer == "" {
		origContainer = strings.TrimPrefix(strings.ToLower(filepath.Ext(rec.OrigRelPath)), ".")
	}

	if repFull != "" && safefs.SamePath(origFull, repFull) {
		// Same-extension replacement (.mkv -> .mkv): park verified AV1 aside first.
		var parked string
		if repExists {
			parked = origFull + domain.Hidden("restore-old-") + rec.RecoveryID[:8]
			if _, _, err := safefs.MoveNoOverwrite(ctx, repFull, parked, repWantSHA, false); err != nil {
				return fmt.Errorf("optimizer: stage replacement aside: %w", err)
			}
		}
		if _, _, err := safefs.MoveNoOverwrite(ctx, rec.RecoveryPath, origFull, rec.OrigSHA256, false); err != nil {
			if parked != "" {
				_, _, _ = safefs.MoveNoOverwrite(ctx, parked, repFull, repWantSHA, false)
			}
			return fmt.Errorf("optimizer: restore original: %w", err)
		}
		if err := store.UpdateMediaFileAfterAV1Full(ctx, rec.OrigFileID, rec.OrigRelPath, origContainer, rec.OrigCodec, rec.OrigBytes, rec.OrigMtimeNs, rec.OrigSHA256, identity.FileRoleOriginal, ""); err != nil {
			_, _, _ = safefs.MoveNoOverwrite(ctx, origFull, rec.RecoveryPath, rec.OrigSHA256, false)
			if parked != "" {
				_, _, _ = safefs.MoveNoOverwrite(ctx, parked, repFull, repWantSHA, false)
			}
			return err
		}
		if err := store.SetMediaFileDerivedLineage(ctx, rec.OrigFileID, "", ""); err != nil {
			return err
		}
		if parked != "" {
			_ = os.Remove(parked)
		}
		_ = store.PublishWorkCatalogRevision(ctx, rec.MediaID)
		return store.MarkOptimizerRecoveryRestored(ctx, rec.RecoveryID)
	}

	// Distinct extension replacement (e.g. .mp4 -> .mkv):
	// Original path must be completely vacant before restoring.
	if _, err := os.Lstat(origFull); err == nil {
		return fmt.Errorf("optimizer: refusing to overwrite %s — original path is now occupied: %w", filepath.Base(origFull), os.ErrExist)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if _, _, err := safefs.MoveNoOverwrite(ctx, rec.RecoveryPath, origFull, rec.OrigSHA256, false); err != nil {
		return fmt.Errorf("optimizer: restore original: %w", err)
	}
	if err := store.UpdateMediaFileAfterAV1Full(ctx, rec.OrigFileID, rec.OrigRelPath, origContainer, rec.OrigCodec, rec.OrigBytes, rec.OrigMtimeNs, rec.OrigSHA256, identity.FileRoleOriginal, ""); err != nil {
		_, _, _ = safefs.MoveNoOverwrite(ctx, origFull, rec.RecoveryPath, rec.OrigSHA256, false)
		return err
	}
	if err := store.SetMediaFileDerivedLineage(ctx, rec.OrigFileID, "", ""); err != nil {
		return err
	}
	if repExists {
		// Re-confirm hash immediately before removing the superseded AV1 file.
		if curSHA, herr := probe.HashFile(ctx, repFull); herr == nil && strings.EqualFold(curSHA, repWantSHA) {
			_ = os.Remove(repFull)
		}
	}
	_ = store.PublishWorkCatalogRevision(ctx, rec.MediaID)
	return store.MarkOptimizerRecoveryRestored(ctx, rec.RecoveryID)
}

type recoveryFileKind int

const (
	recoveryFileMissing recoveryFileKind = iota
	recoveryFileOrig
	recoveryFileReplaced
	recoveryFileUnknown
	recoveryFileError
)

func classifyRecoveryPath(ctx context.Context, path, origSHA string, origBytes int64, repSHA string, repBytes int64) recoveryFileKind {
	if path == "" {
		return recoveryFileMissing
	}
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return recoveryFileMissing
		}
		return recoveryFileError
	}
	if !info.Mode().IsRegular() {
		return recoveryFileUnknown
	}
	gotSHA, err := probe.HashFile(ctx, path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return recoveryFileMissing
		}
		return recoveryFileError
	}
	if origSHA != "" && strings.EqualFold(gotSHA, origSHA) && (origBytes <= 0 || info.Size() == origBytes) {
		return recoveryFileOrig
	}
	if repSHA != "" && strings.EqualFold(gotSHA, repSHA) && (repBytes <= 0 || info.Size() == repBytes) {
		return recoveryFileReplaced
	}
	return recoveryFileUnknown
}

// RecoverInterrupted reconciles any optimizer_recovery rows left in an
// intermediate "staging" or "orig_moved" state after a crash or power loss,
// marks orphaned active optimizer_jobs (analyzing, trial_encode, quality_eval,
// full_encode, or pre-recovery verifying) as failed so file-level locks are
// released, and deletes stray regular .media-av1-tmp-* files inside mounted
// library roots without touching real media files.
// Invariants:
//   - Never deletes the sole verified copy of an original file.
//   - Never treats path existence as identity (always verifies size + SHA-256).
//   - Never overwrites or removes unknown/modified files; conflicts preserve
//     all files and transition the record to "needs_attention" for manual action.
//   - Skips offline volumes or transient permission/I/O errors without altering
//     journal state so recovery succeeds automatically once storage returns.
//   - Strictly idempotent across repeated invocations.
func RecoverInterrupted(ctx context.Context, store *storage.Store) int {
	recovered := 0
	stillPendingJobs := map[string]bool{}
	pending, err := store.ListPendingOptimizerRecoveries(ctx)
	if err == nil {
		for _, rec := range pending {
			if rec.JobID != "" {
				stillPendingJobs[rec.JobID] = true
			}
		}
		for _, rec := range pending {
			if rec.OrigRootPath == "" || rec.OrigRelPath == "" || rec.OrigSHA256 == "" {
				_ = store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "needs_attention")
				_ = store.MarkOptimizerJobStage(ctx, rec.JobID, "failed", "Recovery record incomplete; manual inspection required")
				delete(stillPendingJobs, rec.JobID)
				continue
			}
			// If the library root (e.g. external drive or NAS mount) is offline,
			// keep the journal pending so recovery runs automatically on remount.
			if _, err := os.Stat(rec.OrigRootPath); err != nil {
				continue
			}

			origFull := filepath.Join(rec.OrigRootPath, filepath.FromSlash(rec.OrigRelPath))
			if _, err := safefs.PathWithinRoot(rec.OrigRootPath, origFull); err != nil {
				_ = store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "needs_attention")
				_ = store.MarkOptimizerJobStage(ctx, rec.JobID, "failed", "Recovery original path failed root containment check")
				delete(stillPendingJobs, rec.JobID)
				continue
			}
			if rec.RecoveryPath != "" {
				if _, err := safefs.PathWithinRoot(rec.OrigRootPath, rec.RecoveryPath); err != nil {
					_ = store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "needs_attention")
					_ = store.MarkOptimizerJobStage(ctx, rec.JobID, "failed", "Recovery backup path failed root containment check")
					delete(stillPendingJobs, rec.JobID)
					continue
				}
			}
			repFull := ""
			if rec.ReplacedRelPath != "" {
				repFull = filepath.Join(rec.OrigRootPath, filepath.FromSlash(rec.ReplacedRelPath))
				if _, err := safefs.PathWithinRoot(rec.OrigRootPath, repFull); err != nil {
					_ = store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "needs_attention")
					_ = store.MarkOptimizerJobStage(ctx, rec.JobID, "failed", "Recovery replacement path failed root containment check")
					delete(stillPendingJobs, rec.JobID)
					continue
				}
			}
			sameExt := repFull != "" && safefs.SamePath(origFull, repFull)

			origKind := classifyRecoveryPath(ctx, origFull, rec.OrigSHA256, rec.OrigBytes, rec.ReplacedSHA256, rec.ReplacedBytes)
			recKind := classifyRecoveryPath(ctx, rec.RecoveryPath, rec.OrigSHA256, rec.OrigBytes, rec.ReplacedSHA256, rec.ReplacedBytes)
			repKind := origKind
			if !sameExt {
				repKind = classifyRecoveryPath(ctx, repFull, rec.OrigSHA256, rec.OrigBytes, rec.ReplacedSHA256, rec.ReplacedBytes)
			}

			// Never mutate state or touch files when I/O or permission errors prevent verification.
			if origKind == recoveryFileError || recKind == recoveryFileError || repKind == recoveryFileError {
				continue
			}

			mf, mfErr := store.GetMediaFile(ctx, rec.OrigFileID)
			dbPointsToReplaced := mfErr == nil &&
				rec.ReplacedRelPath != "" &&
				rec.ReplacedSHA256 != "" &&
				mf.RelPath == rec.ReplacedRelPath &&
				strings.EqualFold(mf.ContentHash, rec.ReplacedSHA256) &&
				isAV1Codec(mf.VideoCodec)

			origContainer := rec.OrigContainer
			if origContainer == "" {
				origContainer = strings.TrimPrefix(strings.ToLower(filepath.Ext(rec.OrigRelPath)), ".")
			}
			ensureDBOriginal := func() error {
				if mfErr != nil {
					return nil
				}
				if dbPointsToReplaced || mf.RelPath != rec.OrigRelPath || !strings.EqualFold(mf.ContentHash, rec.OrigSHA256) {
					if err := store.UpdateMediaFileAfterAV1Full(ctx, rec.OrigFileID, rec.OrigRelPath, origContainer, rec.OrigCodec, rec.OrigBytes, rec.OrigMtimeNs, rec.OrigSHA256, identity.FileRoleOriginal, ""); err != nil {
						return err
					}
					if err := store.SetMediaFileDerivedLineage(ctx, rec.OrigFileID, "", ""); err != nil {
						return err
					}
					_ = store.PublishWorkCatalogRevision(ctx, rec.MediaID)
				}
				return nil
			}
			markRolledBack := func(detail string) bool {
				if err := store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "rolled_back"); err != nil {
					return false
				}
				_ = store.MarkOptimizerJobStage(ctx, rec.JobID, "failed", detail)
				delete(stillPendingJobs, rec.JobID)
				return true
			}
			markNeedsAttention := func(detail string) {
				_ = store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "needs_attention")
				_ = store.MarkOptimizerJobStage(ctx, rec.JobID, "failed", detail)
				delete(stillPendingJobs, rec.JobID)
			}
			removeVerifiedUncommittedAV1 := func() {
				if sameExt || repFull == "" || dbPointsToReplaced || repKind != recoveryFileReplaced {
					return
				}
				if classifyRecoveryPath(ctx, repFull, rec.OrigSHA256, rec.OrigBytes, rec.ReplacedSHA256, rec.ReplacedBytes) == recoveryFileReplaced {
					_ = os.Remove(repFull)
				}
			}

			// Case 1: DB already committed AV1, verified AV1 is live at repFull, and
			// verified original is preserved in recovery area -> forward-complete!
			if dbPointsToReplaced && recKind == recoveryFileOrig && repKind == recoveryFileReplaced && (sameExt || origKind == recoveryFileMissing) {
				if sha, _, lerr := store.GetMediaFileDerivedLineage(ctx, rec.OrigFileID); lerr == nil && sha == "" && rec.OrigSHA256 != "" {
					origSyncID := ""
					if smf, serr := store.GetSyncMediaFile(ctx, rec.OrigFileID); serr == nil {
						origSyncID = smf.SyncFileID
					}
					_ = store.SetMediaFileDerivedLineage(ctx, rec.OrigFileID, rec.OrigSHA256, origSyncID)
				}
				if err := store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "committed"); err == nil {
					_ = store.MarkOptimizerJobStage(ctx, rec.JobID, "completed", "Recovered completed AV1 replacement on startup")
					delete(stillPendingJobs, rec.JobID)
					_ = store.PublishWorkCatalogRevision(ctx, rec.MediaID)
					recovered++
				}
				continue
			}

			// Case 2: Uncommitted AV1 was published at repFull while verified original
			// sits in recovery area (crash between Step 2 and Step 3) -> roll back safely!
			if recKind == recoveryFileOrig && repKind == recoveryFileReplaced && !dbPointsToReplaced {
				if sameExt {
					parked, perr := safefs.MoveToUniqueNoOverwrite(ctx, repFull, filepath.Dir(repFull), filepath.Base(repFull)+domain.Hidden("recover-av1"), rec.RecoveryID[:8])
					if perr != nil {
						continue
					}
					if _, _, merr := safefs.MoveNoOverwrite(ctx, rec.RecoveryPath, origFull, rec.OrigSHA256, false); merr != nil {
						_, _, _ = safefs.MoveNoOverwrite(ctx, parked, repFull, rec.ReplacedSHA256, false)
						continue
					}
					if classifyRecoveryPath(ctx, origFull, rec.OrigSHA256, rec.OrigBytes, rec.ReplacedSHA256, rec.ReplacedBytes) == recoveryFileOrig {
						if err := ensureDBOriginal(); err == nil {
							_ = os.Remove(parked)
							if markRolledBack("Interrupted same-extension AV1 commit rolled back safely") {
								recovered++
							}
						}
					}
					continue
				}
				if origKind == recoveryFileMissing {
					if _, _, merr := safefs.MoveNoOverwrite(ctx, rec.RecoveryPath, origFull, rec.OrigSHA256, false); merr != nil {
						continue
					}
					if classifyRecoveryPath(ctx, origFull, rec.OrigSHA256, rec.OrigBytes, rec.ReplacedSHA256, rec.ReplacedBytes) == recoveryFileOrig {
						if err := ensureDBOriginal(); err == nil {
							removeVerifiedUncommittedAV1()
							if markRolledBack("Interrupted AV1 commit rolled back and original restored") {
								recovered++
							}
						}
					}
					continue
				}
				if origKind == recoveryFileOrig {
					if !safefs.SamePath(origFull, rec.RecoveryPath) {
						_ = os.Remove(rec.RecoveryPath)
					}
					if err := ensureDBOriginal(); err == nil {
						removeVerifiedUncommittedAV1()
						if markRolledBack("Interrupted AV1 commit cleaned; verified original preserved") {
							recovered++
						}
					}
					continue
				}
				// origKind == recoveryFileUnknown: preserve all files for manual resolution.
				markNeedsAttention("Interrupted AV1 recovery conflict: original path occupied by another file; verified original preserved in recovery area")
				continue
			}

			// Case 3: Verified original is already intact at origFull.
			if origKind == recoveryFileOrig {
				switch recKind {
				case recoveryFileMissing:
					if err := ensureDBOriginal(); err == nil {
						removeVerifiedUncommittedAV1()
						if markRolledBack("Interrupted AV1 job rolled back; original intact") {
							recovered++
						}
					}
				case recoveryFileOrig:
					// Both origFull and rec.RecoveryPath contain the exact verified original bytes
					// (e.g. interrupted link+unlink). Re-confirm origFull before unlinking duplicate.
					if !safefs.SamePath(origFull, rec.RecoveryPath) &&
						classifyRecoveryPath(ctx, origFull, rec.OrigSHA256, rec.OrigBytes, rec.ReplacedSHA256, rec.ReplacedBytes) == recoveryFileOrig {
						if err := os.Remove(rec.RecoveryPath); err != nil && !errors.Is(err, os.ErrNotExist) {
							continue
						}
					}
					if err := ensureDBOriginal(); err == nil {
						removeVerifiedUncommittedAV1()
						if markRolledBack("Interrupted AV1 staging cleaned; verified original intact") {
							recovered++
						}
					}
				default:
					// Recovery path holds modified/unknown bytes; never delete it.
					markNeedsAttention("Interrupted AV1 recovery anomaly: recovery file modified; both original and recovery copy preserved")
				}
				continue
			}

			// Case 4: Unique verified original sits in recovery area and original path is vacant.
			if recKind == recoveryFileOrig && origKind == recoveryFileMissing {
				if _, _, merr := safefs.MoveNoOverwrite(ctx, rec.RecoveryPath, origFull, rec.OrigSHA256, false); merr != nil {
					// Transient error (e.g. read-only directory / permission denied / ENOSPC):
					// keep recovery file and pending state intact for automatic retry.
					continue
				}
				if classifyRecoveryPath(ctx, origFull, rec.OrigSHA256, rec.OrigBytes, rec.ReplacedSHA256, rec.ReplacedBytes) == recoveryFileOrig {
					if err := ensureDBOriginal(); err == nil {
						removeVerifiedUncommittedAV1()
						if markRolledBack("Interrupted AV1 job rolled back and original restored from recovery area") {
							recovered++
						}
					}
				}
				continue
			}

			// Case 5: Conflict or anomaly (e.g. unrelated/modified file occupies origFull
			// while unique verified original sits in recovery area, or recovery copy was
			// altered/missing). NEVER delete or overwrite ANY file!
			markNeedsAttention("Interrupted AV1 recovery conflict: original path occupied or recovery state unexpected; all files preserved for manual resolution")
		}
	}

	// Mark orphaned active optimizer_jobs (without a still-pending recovery row)
	// as failed so idx_optimizer_jobs_active_file does not lock files forever.
	if jobs, jerr := store.ListOptimizerJobs(ctx, 10000); jerr == nil {
		for _, job := range jobs {
			if ctx.Err() != nil {
				break
			}
			if stillPendingJobs[job.JobID] {
				continue
			}
			orphaned := false
			switch job.Stage {
			case "analyzing", "trial_encode", "quality_eval", "full_encode":
				orphaned = true
			case "verifying":
				orphaned = job.RecoveryID == ""
			}
			if !orphaned {
				continue
			}
			detail := fmt.Sprintf("interrupted: previous_stage=%s action=recovered_on_startup", job.Stage)
			if err := store.MarkOptimizerJobStage(ctx, job.JobID, "failed", detail); err == nil {
				recovered++
			}
		}
	}

	// Remove stray regular .media-av1-tmp-* staging files inside mounted library roots.
	if libs, lerr := store.ListLibraries(ctx); lerr == nil {
		for _, lib := range libs {
			for _, root := range lib.Roots {
				if ctx.Err() != nil {
					break
				}
				cleanStrayAV1TempFiles(ctx, root)
			}
		}
	}
	return recovered
}

func cleanStrayAV1TempFiles(ctx context.Context, root string) {
	cleanRoot := filepath.Clean(strings.TrimSpace(root))
	if cleanRoot == "" || cleanRoot == "." || filepath.Dir(cleanRoot) == cleanRoot {
		return
	}
	st, err := os.Stat(cleanRoot)
	if err != nil || !st.IsDir() {
		return
	}
	_ = filepath.WalkDir(cleanRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if walkErr != nil {
			return nil
		}
		name := d.Name()
		if d.IsDir() {
			if path != cleanRoot {
				switch name {
				case domain.Hidden("recovery"), domain.Hidden("archive"), domain.Hidden("trash"), domain.Hidden("staging"):
					return filepath.SkipDir
				}
			}
			return nil
		}
		if !d.Type().IsRegular() || !strings.Contains(name, domain.Hidden("av1-tmp-")) {
			return nil
		}
		if _, perr := safefs.PathWithinRoot(cleanRoot, path); perr != nil {
			return nil
		}
		_ = os.Remove(path)
		return nil
	})
}

// PurgeExpiredRecoveries deletes recovery-area originals whose retention window
// has elapsed (state == 'committed' only). Offline roots, needs_attention
// conflicts, missing replacement files, and altered recovery copies are never
// deleted.
// Returns: purged record count, reclaimed bytes, and any query error.
func PurgeExpiredRecoveries(ctx context.Context, store *storage.Store) (int, int64, error) {
	expired, err := store.ListExpiredOptimizerRecoveries(ctx)
	if err != nil {
		return 0, 0, err
	}
	purged := 0
	var freed int64
	for _, rec := range expired {
		if ctx.Err() != nil {
			return purged, freed, ctx.Err()
		}
		if rec.State != "committed" || !rec.RestoredAt.IsZero() {
			continue
		}
		if rec.OrigRootPath == "" || rec.RecoveryPath == "" || rec.ReplacedRelPath == "" || rec.OrigSHA256 == "" {
			continue
		}
		if _, err := os.Stat(rec.OrigRootPath); err != nil {
			// Root is offline/unmounted; keep recovery record untouched.
			continue
		}
		recoveryDir := filepath.Join(rec.OrigRootPath, domain.Hidden("recovery"))
		if _, err := safefs.PathWithinRoot(recoveryDir, rec.RecoveryPath); err != nil {
			continue
		}
		repFull := filepath.Join(rec.OrigRootPath, filepath.FromSlash(rec.ReplacedRelPath))
		if _, err := safefs.PathWithinRoot(rec.OrigRootPath, repFull); err != nil {
			continue
		}
		if st, err := os.Stat(repFull); err != nil || st.IsDir() || st.Size() == 0 {
			// Do not delete the original if its AV1 replacement is absent.
			continue
		}
		kind := classifyRecoveryPath(ctx, rec.RecoveryPath, rec.OrigSHA256, rec.OrigBytes, rec.ReplacedSHA256, rec.ReplacedBytes)
		switch kind {
		case recoveryFileMissing:
			if err := store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "expired"); err == nil {
				purged++
			}
		case recoveryFileOrig:
			var sz int64
			if st, err := os.Stat(rec.RecoveryPath); err == nil {
				sz = st.Size()
			}
			if err := os.Remove(rec.RecoveryPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err := store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "expired"); err == nil {
				purged++
				freed += sz
			}
		case recoveryFileUnknown, recoveryFileReplaced:
			// Unexpected contents in recovery area; preserve file and flag for manual review.
			_ = store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "needs_attention")
		}
	}
	return purged, freed, nil
}

// DeleteRecovery permanently removes one active optimizer recovery original
// (committed or needs_attention) strictly inside <root>/.media-recovery/ and
// marks its record "deleted". In-flight (staging/orig_moved) entries, restored
// entries, offline roots, committed entries whose AV1 replacement is missing,
// and committed entries whose recovery bytes no longer match orig_sha256 are
// refused without deleting the file.
// Inputs: ctx, store, and recoveryID.
// Returns: freed bytes and any error.
func DeleteRecovery(ctx context.Context, store *storage.Store, recoveryID string) (int64, error) {
	rec, err := store.GetOptimizerRecovery(ctx, recoveryID)
	if err != nil {
		return 0, err
	}
	if rec.State == "deleted" || rec.State == "expired" {
		return 0, nil
	}
	if !rec.RestoredAt.IsZero() || rec.State == "restored" || rec.State == "staging" || rec.State == "orig_moved" {
		return 0, fmt.Errorf("optimizer: recovery %s is in state %q and cannot be deleted", recoveryID, rec.State)
	}
	if rec.OrigRootPath == "" || rec.RecoveryPath == "" {
		return 0, errors.New("optimizer: recovery entry missing path")
	}
	if _, err := os.Stat(rec.OrigRootPath); err != nil {
		return 0, fmt.Errorf("optimizer: library root is offline: %w", err)
	}
	recoveryDir := filepath.Join(filepath.Clean(rec.OrigRootPath), domain.Hidden("recovery"))
	if _, err := safefs.PathWithinRoot(recoveryDir, rec.RecoveryPath); err != nil {
		return 0, err
	}
	if rec.State == "committed" || rec.State == "" {
		if rec.ReplacedRelPath != "" {
			repFull := filepath.Join(rec.OrigRootPath, filepath.FromSlash(rec.ReplacedRelPath))
			if _, err := safefs.PathWithinRoot(rec.OrigRootPath, repFull); err != nil {
				return 0, err
			}
			if st, err := os.Stat(repFull); err != nil || st.IsDir() || st.Size() == 0 {
				return 0, errors.New("optimizer: replacement file is missing; restore the original instead")
			}
		}
		if rec.OrigSHA256 != "" {
			kind := classifyRecoveryPath(ctx, rec.RecoveryPath, rec.OrigSHA256, rec.OrigBytes, rec.ReplacedSHA256, rec.ReplacedBytes)
			if kind == recoveryFileUnknown || kind == recoveryFileReplaced {
				_ = store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "needs_attention")
				return 0, errors.New("optimizer: recovery file contents changed unexpectedly; inspect before deleting")
			}
		}
	}
	var freed int64
	if st, serr := os.Lstat(rec.RecoveryPath); serr == nil && !st.IsDir() {
		freed = st.Size()
	}
	if rerr := os.Remove(rec.RecoveryPath); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
		return 0, rerr
	}
	if err := store.UpdateOptimizerRecoveryState(ctx, rec.RecoveryID, "deleted"); err != nil {
		return freed, err
	}
	return freed, nil
}
