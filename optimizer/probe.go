// Package optimizer implements Media Core's verified permanent AV1 optimization
// pipeline, hardware/software encoder capability probing, recovery-area safe
// replacement, and optional distributed mTLS worker dispatch.
// Strictly separate from live playback transcoding (streaming).
package optimizer

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"github.com/YuanZhe-99/MyGo-MediaCore/ffmpegbin"
	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

// EncoderCapability describes the runtime-verified availability of one AV1
// encoder on the current machine.
// Notes: Available is true only after an actual synthetic test encode succeeds;
// ffmpeg -encoders listing alone is never trusted.
type EncoderCapability struct {
	Name        string `json:"name"`
	DisplayName string `json:"displayName"`
	Hardware    bool   `json:"hardware"`
	BitDepth10  bool   `json:"bitDepth10"`
	Available   bool   `json:"available"`
	Reason      string `json:"reason,omitempty"`
}

// ProbeReport summarizes all probed AV1 encoders and quality evaluation filters
// available on the current machine.
type ProbeReport struct {
	FFmpegPath       string              `json:"ffmpegPath,omitempty"`
	FFmpegFound      bool                `json:"ffmpegFound"`
	FFprobeFound     bool                `json:"ffprobeFound"`
	FFmpegSource     string              `json:"ffmpegSource,omitempty"`
	FFmpegVersion    string              `json:"ffmpegVersion,omitempty"`
	ManagedInstalled bool                `json:"managedInstalled"`
	CustomPath       string              `json:"customPath,omitempty"`
	Platform         string              `json:"platform"`
	HasLibVMAF       bool                `json:"hasLibVmaf"`
	HasSSIM          bool                `json:"hasSsim"`
	HasAV1HWDecode   bool                `json:"hasAv1HwDecode"`
	HasH264HWEncode  bool                `json:"hasH264HwEncode"`
	HasHEVCHWEncode  bool                `json:"hasHevcHwEncode"`
	Preferred        string              `json:"preferred,omitempty"`
	Encoders         []EncoderCapability `json:"encoders"`
	ProbedAtUnix     int64               `json:"probedAtUnix"`
}

// Redacted returns a copy of r with local filesystem paths removed and failure
// reasons scrubbed so it is safe to share with peers or include in diagnostics.
func (r ProbeReport) Redacted() ProbeReport {
	out := r
	out.FFmpegPath = ""
	out.CustomPath = ""
	out.FFmpegVersion = storage.RedactLog(r.FFmpegVersion)
	if len(r.Encoders) > 0 {
		out.Encoders = make([]EncoderCapability, len(r.Encoders))
		for i, e := range r.Encoders {
			e.Reason = storage.RedactLog(e.Reason)
			out.Encoders[i] = e
		}
	}
	return out
}

// EncoderBitDepth10 reports whether the probed encoder matching name is
// available and verified for 10-bit encoding.
// Returns: true only when name is present in Encoders with Available and BitDepth10 set.
func (r ProbeReport) EncoderBitDepth10(name string) bool {
	for _, e := range r.Encoders {
		if e.Name == name {
			return e.Available && e.BitDepth10
		}
	}
	return false
}

// probeSyntheticInput uses 256x256 (a multiple of 64) so NVIDIA NVENC AV1
// (min width 145px), AMD AMF AV1 (64x16 macroblock/VCN floor), and Intel QSV
// AV1 hardware encoders never reject the synthetic test frame for being too small.
const probeSyntheticInput = "testsrc2=size=256x256:rate=10"

type encoderSpec struct {
	name     string
	display  string
	hw       bool
	pixFmt10 string
	pixFmt8  string
	extra    []string
}

var candidateEncoders = []encoderSpec{
	{name: "av1_nvenc", display: "NVENC AV1", hw: true, pixFmt10: "p010le", pixFmt8: "nv12", extra: []string{"-preset", "p4", "-rc", "vbr", "-cq", "28"}},
	{name: "av1_qsv", display: "Intel QSV AV1", hw: true, pixFmt10: "p010le", pixFmt8: "nv12", extra: []string{"-global_quality", "28"}},
	{name: "av1_amf", display: "AMD AMF AV1", hw: true, pixFmt10: "p010le", pixFmt8: "nv12", extra: []string{"-quality", "balanced", "-rc", "cqp", "-qp_i", "28", "-qp_p", "28"}},
	{name: "libsvtav1", display: "SVT-AV1 (CPU)", hw: false, pixFmt10: "yuv420p10le", pixFmt8: "yuv420p", extra: []string{"-preset", "8", "-crf", "32"}},
	{name: "libaom-av1", display: "libaom-av1 (CPU)", hw: false, pixFmt10: "yuv420p10le", pixFmt8: "yuv420p", extra: []string{"-cpu-used", "8", "-crf", "32", "-b:v", "0"}},
}

// ProbeEncoders verifies FFmpeg availability, real synthetic AV1 encoding for
// each candidate encoder, and VMAF/SSIM filter execution.
// Inputs: ffmpegBin may be empty to auto-resolve via ffmpegbin (custom path,
// managed install, bundled dir, PATH, and standard OS install locations).
// Returns: ProbeReport with honest per-encoder Available flags and reasons.
func ProbeEncoders(ctx context.Context, ffmpegBin string) ProbeReport {
	if strings.TrimSpace(ffmpegBin) != "" {
		resolved, err := exec.LookPath(ffmpegBin)
		if err != nil {
			if v, verr := ffmpegbin.ValidateBinary(ffmpegBin, "ffmpeg"); verr == nil {
				resolved = v
				err = nil
			}
		}
		if err != nil {
			return missingFFmpegReport("", false)
		}
		return probeWithResolvedFFmpeg(ctx, resolved, ffmpegbin.SourceCustom, "", false, "")
	}
	return ProbeEncodersInDir(ctx, ffmpegbin.CustomPath(), ffmpegbin.StateDir())
}

// ProbeEncodersInDir resolves FFmpeg using explicit customPath and node state
// directory dir, then probes every candidate AV1 encoder and quality filter.
func ProbeEncodersInDir(ctx context.Context, customPath, stateDir string) ProbeReport {
	managed := ffmpegbin.HasManaged(stateDir)
	resolved, source, ok := ffmpegbin.FindFFmpeg(customPath, stateDir)
	if !ok {
		return missingFFmpegReport(strings.TrimSpace(customPath), managed)
	}
	return probeWithResolvedFFmpeg(ctx, resolved, source, strings.TrimSpace(customPath), managed, stateDir)
}

func missingFFmpegReport(customPath string, managed bool) ProbeReport {
	rep := ProbeReport{
		Platform:         runtime.GOOS + "/" + runtime.GOARCH,
		CustomPath:       customPath,
		ManagedInstalled: managed,
		ProbedAtUnix:     time.Now().UTC().Unix(),
	}
	for _, c := range candidateEncoders {
		rep.Encoders = append(rep.Encoders, EncoderCapability{
			Name: c.name, DisplayName: c.display, Hardware: c.hw,
			Available: false, Reason: "ffmpeg not found",
		})
	}
	return rep
}

func probeWithResolvedFFmpeg(ctx context.Context, resolved, source, customPath string, managed bool, stateDir string) ProbeReport {
	rep := ProbeReport{
		FFmpegPath:       resolved,
		FFmpegFound:      true,
		FFmpegSource:     source,
		ManagedInstalled: managed,
		CustomPath:       customPath,
		Platform:         runtime.GOOS + "/" + runtime.GOARCH,
		ProbedAtUnix:     time.Now().UTC().Unix(),
	}
	sibProbe := filepath.Join(filepath.Dir(resolved), ffmpegbin.ExecutableName("ffprobe"))
	if _, err := os.Stat(sibProbe); err == nil {
		rep.FFprobeFound = true
	} else if _, ok := ffmpegbin.FindFFprobe(customPath, stateDir); ok {
		rep.FFprobeFound = true
	}
	rep.FFmpegVersion = storage.RedactLog(ffmpegbin.Version(ctx, resolved))

	// Pre-query compiled encoders solely to skip missing codecs quickly;
	// every compiled candidate still undergoes a real synthetic encode.
	compiled := listCompiledVideoEncoders(ctx, resolved)

	results := make([]EncoderCapability, len(candidateEncoders))
	var wg sync.WaitGroup
	wg.Add(2 + len(candidateEncoders))
	go func() {
		defer wg.Done()
		rep.HasLibVMAF = probeFilter(ctx, resolved, "libvmaf")
	}()
	go func() {
		defer wg.Done()
		rep.HasSSIM = probeFilter(ctx, resolved, "ssim")
	}()
	for i, cand := range candidateEncoders {
		idx := i
		c := cand
		go func() {
			defer wg.Done()
			results[idx] = probeCandidateEncoder(ctx, resolved, c, compiled)
		}()
	}
	wg.Wait()

	rep.Encoders = results
	for _, cap := range rep.Encoders {
		if cap.Available && rep.Preferred == "" {
			rep.Preferred = cap.Name
			break
		}
	}
	if runtime.GOOS == "darwin" {
		// Separately probe VideoToolbox H.264/HEVC encode (never counted as AV1 HW
		// encode!) and true AV1 VideoToolbox hardware decode (M3+ only; false on M1/M2).
		rep.HasH264HWEncode, _ = probeSyntheticEncode(ctx, resolved, "h264_videotoolbox", "yuv420p", []string{"-b:v", "400k"})
		rep.HasHEVCHWEncode, _ = probeSyntheticEncode(ctx, resolved, "hevc_videotoolbox", "yuv420p", []string{"-b:v", "400k"})
		if rep.Preferred != "" {
			rep.HasAV1HWDecode = probeAV1VideoToolboxDecode(ctx, resolved, rep.Preferred)
		}
	}
	return rep
}

func probeCandidateEncoder(ctx context.Context, ffmpegBin string, c encoderSpec, compiled map[string]bool) EncoderCapability {
	cap := EncoderCapability{
		Name:        c.name,
		DisplayName: c.display,
		Hardware:    c.hw,
	}
	if len(compiled) > 0 && !compiled[strings.ToLower(c.name)] {
		cap.Reason = "encoder not built into ffmpeg"
		return cap
	}
	ok10, reason10 := probeSyntheticEncode(ctx, ffmpegBin, c.name, c.pixFmt10, c.extra)
	if ok10 {
		cap.Available = true
		cap.BitDepth10 = true
		return cap
	}
	ok8, reason8 := probeSyntheticEncode(ctx, ffmpegBin, c.name, c.pixFmt8, c.extra)
	if ok8 {
		cap.Available = true
		cap.BitDepth10 = false
		return cap
	}
	cap.Available = false
	cap.Reason = formatProbeFailureReason(c.pixFmt10, reason10, c.pixFmt8, reason8)
	return cap
}

func formatProbeFailureReason(pix10, reason10, pix8, reason8 string) string {
	r10 := strings.TrimSpace(reason10)
	r8 := strings.TrimSpace(reason8)
	var combined string
	switch {
	case r10 == "" && r8 == "":
		return ""
	case r8 == "" || r8 == r10:
		combined = r10
	case r10 == "":
		combined = r8
	default:
		combined = fmt.Sprintf("%s: %s; %s: %s", pix10, r10, pix8, r8)
	}
	combined = storage.RedactLog(combined)
	if len(combined) > 240 {
		combined = combined[:240]
	}
	return combined
}

// listCompiledVideoEncoders parses `ffmpeg -hide_banner -encoders` to build a
// lookup set of compiled video encoder names. Returns nil if listing fails so
// callers fall back to probing every candidate directly.
func listCompiledVideoEncoders(ctx context.Context, ffmpegBin string) map[string]bool {
	tctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(tctx, ffmpegBin, "-hide_banner", "-encoders")
	hideCommandWindow(cmd)
	out, err := cmd.Output()
	if err != nil || len(out) == 0 {
		return nil
	}
	found := map[string]bool{}
	sc := bufio.NewScanner(bytes.NewReader(out))
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 2 {
			continue
		}
		flags := fields[0]
		if len(flags) == 6 && flags[0] == 'V' {
			found[strings.ToLower(fields[1])] = true
		}
	}
	if len(found) == 0 {
		return nil
	}
	return found
}

func probeAV1VideoToolboxDecode(ctx context.Context, ffmpegBin, av1Encoder string) bool {
	tmpDir, err := os.MkdirTemp("", domain.Current().Scheme+"-av1-hwdec-*")
	if err != nil {
		return false
	}
	defer os.RemoveAll(tmpDir)
	clip := filepath.Join(tmpDir, "tiny.mp4")
	tctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	encCmd := exec.CommandContext(tctx, ffmpegBin,
		"-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", probeSyntheticInput,
		"-frames:v", "5", "-pix_fmt", "yuv420p", "-c:v", av1Encoder, clip,
	)
	hideCommandWindow(encCmd)
	if err := encCmd.Run(); err != nil {
		return false
	}
	// Require actual videotoolbox_vld output so software fallback never masquerades as HW decode.
	decCmd := exec.CommandContext(tctx, ffmpegBin,
		"-hide_banner", "-loglevel", "error",
		"-hwaccel", "videotoolbox", "-hwaccel_output_format", "videotoolbox_vld",
		"-i", clip, "-f", "null", "-",
	)
	hideCommandWindow(decCmd)
	return decCmd.Run() == nil
}

func probeSyntheticEncode(ctx context.Context, ffmpegBin, encoder, pixFmt string, extra []string) (bool, string) {
	tctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	args := []string{
		"-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", probeSyntheticInput,
		"-frames:v", "5",
		"-pix_fmt", pixFmt,
		"-c:v", encoder,
	}
	args = append(args, extra...)
	args = append(args, "-f", "null", "-")
	cmd := exec.CommandContext(tctx, ffmpegBin, args...)
	hideCommandWindow(cmd)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			msg = err.Error()
		}
		if len(msg) > 160 {
			msg = msg[:160]
		}
		return false, msg
	}
	return true, ""
}

func probeFilter(ctx context.Context, ffmpegBin, filterName string) bool {
	tctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	args := []string{
		"-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", probeSyntheticInput,
		"-f", "lavfi", "-i", probeSyntheticInput,
		"-frames:v", "2",
		"-lavfi", "[0:v][1:v]" + filterName,
		"-f", "null", "-",
	}
	cmd := exec.CommandContext(tctx, ffmpegBin, args...)
	hideCommandWindow(cmd)
	return cmd.Run() == nil
}
