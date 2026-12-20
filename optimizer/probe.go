// Package optimizer implements Media Core's verified permanent AV1 optimization
// pipeline, hardware/software encoder capability probing, recovery-area safe
// replacement, and optional distributed mTLS worker dispatch.
// Strictly separate from live playback transcoding (streaming).
package optimizer

import (
	"bytes"
	"context"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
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
	FFmpegPath      string              `json:"ffmpegPath,omitempty"`
	FFmpegFound     bool                `json:"ffmpegFound"`
	Platform        string              `json:"platform"`
	HasLibVMAF      bool                `json:"hasLibVmaf"`
	HasSSIM         bool                `json:"hasSsim"`
	HasAV1HWDecode  bool                `json:"hasAv1HwDecode"`
	HasH264HWEncode bool                `json:"hasH264HwEncode"`
	HasHEVCHWEncode bool                `json:"hasHevcHwEncode"`
	Preferred       string              `json:"preferred,omitempty"`
	Encoders        []EncoderCapability `json:"encoders"`
	ProbedAtUnix    int64               `json:"probedAtUnix"`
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

type encoderSpec struct {
	name    string
	display string
	hw      bool
	pixFmt  string
	extra   []string
}

var candidateEncoders = []encoderSpec{
	{name: "av1_nvenc", display: "NVENC AV1", hw: true, pixFmt: "p010le", extra: []string{"-preset", "p4", "-cq", "28"}},
	{name: "av1_qsv", display: "Intel QSV AV1", hw: true, pixFmt: "p010le", extra: []string{"-global_quality", "28"}},
	{name: "av1_amf", display: "AMD AMF AV1", hw: true, pixFmt: "p010le", extra: []string{"-quality", "balanced"}},
	{name: "libsvtav1", display: "SVT-AV1 (CPU)", hw: false, pixFmt: "yuv420p10le", extra: []string{"-preset", "8", "-crf", "32"}},
	{name: "libaom-av1", display: "libaom-av1 (CPU)", hw: false, pixFmt: "yuv420p10le", extra: []string{"-cpu-used", "8", "-crf", "32", "-b:v", "0"}},
}

// ProbeEncoders verifies FFmpeg availability, real synthetic AV1 encoding for
// each candidate encoder, and VMAF/SSIM filter execution.
// Inputs: ffmpegBin may be empty to auto-resolve "ffmpeg" from PATH.
// Returns: ProbeReport with honest per-encoder Available flags and reasons.
func ProbeEncoders(ctx context.Context, ffmpegBin string) ProbeReport {
	rep := ProbeReport{
		Platform:     runtime.GOOS + "/" + runtime.GOARCH,
		ProbedAtUnix: time.Now().UTC().Unix(),
	}
	if ffmpegBin == "" {
		ffmpegBin = "ffmpeg"
	}
	resolved, err := exec.LookPath(ffmpegBin)
	if err != nil {
		for _, c := range candidateEncoders {
			rep.Encoders = append(rep.Encoders, EncoderCapability{
				Name: c.name, DisplayName: c.display, Hardware: c.hw,
				Available: false, Reason: "ffmpeg not found on PATH",
			})
		}
		return rep
	}
	rep.FFmpegPath = resolved
	rep.FFmpegFound = true

	// Probe quality filters with an actual synthetic filter graph.
	rep.HasLibVMAF = probeFilter(ctx, resolved, "libvmaf")
	rep.HasSSIM = probeFilter(ctx, resolved, "ssim")

	for _, c := range candidateEncoders {
		cap := EncoderCapability{
			Name:        c.name,
			DisplayName: c.display,
			Hardware:    c.hw,
		}
		// Try 10-bit first, then 8-bit fallback if 10-bit fails.
		if ok, reason := probeSyntheticEncode(ctx, resolved, c.name, c.pixFmt, c.extra); ok {
			cap.Available = true
			cap.BitDepth10 = true
		} else if ok8, _ := probeSyntheticEncode(ctx, resolved, c.name, "yuv420p", c.extra); ok8 {
			cap.Available = true
			cap.BitDepth10 = false
		} else {
			cap.Available = false
			cap.Reason = reason
		}
		if cap.Available && rep.Preferred == "" {
			rep.Preferred = cap.Name
		}
		rep.Encoders = append(rep.Encoders, cap)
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

func probeAV1VideoToolboxDecode(ctx context.Context, ffmpegBin, av1Encoder string) bool {
	tmpDir, err := os.MkdirTemp("", domain.Current().Scheme+"-av1-hwdec-*")
	if err != nil {
		return false
	}
	defer os.RemoveAll(tmpDir)
	clip := filepath.Join(tmpDir, "tiny.mp4")
	tctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	if err := exec.CommandContext(tctx, ffmpegBin,
		"-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "testsrc2=size=64x64:rate=10",
		"-frames:v", "5", "-pix_fmt", "yuv420p", "-c:v", av1Encoder, clip,
	).Run(); err != nil {
		return false
	}
	// Require actual videotoolbox_vld output so software fallback never masquerades as HW decode.
	return exec.CommandContext(tctx, ffmpegBin,
		"-hide_banner", "-loglevel", "error",
		"-hwaccel", "videotoolbox", "-hwaccel_output_format", "videotoolbox_vld",
		"-i", clip, "-f", "null", "-",
	).Run() == nil
}

func probeSyntheticEncode(ctx context.Context, ffmpegBin, encoder, pixFmt string, extra []string) (bool, string) {
	tctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	args := []string{
		"-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "testsrc2=size=64x64:rate=10",
		"-frames:v", "5",
		"-pix_fmt", pixFmt,
		"-c:v", encoder,
	}
	args = append(args, extra...)
	args = append(args, "-f", "null", "-")
	cmd := exec.CommandContext(tctx, ffmpegBin, args...)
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
		"-f", "lavfi", "-i", "testsrc2=size=64x64:rate=10",
		"-f", "lavfi", "-i", "testsrc2=size=64x64:rate=10",
		"-frames:v", "2",
		"-lavfi", "[0:v][1:v]" + filterName,
		"-f", "null", "-",
	}
	cmd := exec.CommandContext(tctx, ffmpegBin, args...)
	return cmd.Run() == nil
}
