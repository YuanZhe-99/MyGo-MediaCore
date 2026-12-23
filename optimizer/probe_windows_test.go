package optimizer

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

const fakeFFmpegSrc = `package main

import (
	"fmt"
	"os"
	"strings"
	"time"
)

func argVal(args []string, flag string) string {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == flag {
			return args[i+1]
		}
	}
	return ""
}

func hasFlagPair(args []string, k, v string) bool {
	for i := 0; i+1 < len(args); i++ {
		if args[i] == k && args[i+1] == v {
			return true
		}
	}
	return false
}

func hasFlag(args []string, k string) bool {
	for _, a := range args {
		if a == k {
			return true
		}
	}
	return false
}

func main() {
	scenario := os.Getenv("FAKE_FFMPEG_SCENARIO")
	args := os.Args[1:]

	if hasFlag(args, "-encoders") {
		if scenario == "uncompiled_only_nvenc" {
			fmt.Println(" V..... av1_nvenc            NVIDIA NVENC av1 encoder")
			return
		}
		fmt.Println(" V..... av1_nvenc            NVIDIA NVENC av1 encoder")
		fmt.Println(" V..... av1_qsv              AV1 (Intel Quick Sync Video acceleration)")
		fmt.Println(" V..... av1_amf              AMD AMF AV1 encoder")
		fmt.Println(" V..... libsvtav1            SVT-AV1(Scalable Video Technology for AV1) encoder")
		fmt.Println(" V..... libaom-av1           libaom AV1")
		return
	}

	if lavfi := argVal(args, "-lavfi"); lavfi != "" {
		if strings.Contains(lavfi, "ssim") || strings.Contains(lavfi, "libvmaf") {
			return
		}
		os.Exit(1)
	}

	input := argVal(args, "-i")
	pixFmt := argVal(args, "-pix_fmt")
	enc := argVal(args, "-c:v")

	if strings.Contains(input, "64x64") && (enc == "av1_nvenc" || enc == "av1_amf") {
		fmt.Fprintf(os.Stderr, "[%s] Frame dimensions 64x64 below hardware minimum\n", enc)
		os.Exit(1)
	}

	switch scenario {
	case "nvidia_rtx40":
		if enc == "av1_nvenc" && input == "testsrc2=size=256x256:rate=10" && pixFmt == "p010le" &&
			hasFlagPair(args, "-rc", "vbr") && hasFlag(args, "-cq") {
			return
		}
		fmt.Fprintf(os.Stderr, "[%s] hardware device unavailable for %s\n", enc, pixFmt)
		os.Exit(1)

	case "amd_windows_8bit":
		if enc == "av1_amf" {
			if input != "testsrc2=size=256x256:rate=10" {
				fmt.Fprintln(os.Stderr, "[av1_amf] resolution too small")
				os.Exit(1)
			}
			if pixFmt == "p010le" {
				fmt.Fprintln(os.Stderr, "[av1_amf] 10-bit surface unsupported on this driver")
				os.Exit(1)
			}
			if pixFmt != "nv12" {
				fmt.Fprintf(os.Stderr, "[av1_amf] unsupported pixel format %s\n", pixFmt)
				os.Exit(1)
			}
			if !hasFlagPair(args, "-rc", "cqp") || !hasFlag(args, "-qp_i") || !hasFlag(args, "-qp_p") {
				fmt.Fprintln(os.Stderr, "[av1_amf] missing explicit CQP rate control args")
				os.Exit(1)
			}
			return
		}
		fmt.Fprintf(os.Stderr, "[%s] no capable hardware adapter\n", enc)
		os.Exit(1)

	case "concurrent_slow_drivers":
		if enc == "av1_nvenc" || enc == "av1_qsv" {
			time.Sleep(600 * time.Millisecond)
			fmt.Fprintf(os.Stderr, "[%s] cold driver init failed\n", enc)
			os.Exit(1)
		}
		if enc == "av1_amf" && pixFmt == "nv12" {
			time.Sleep(50 * time.Millisecond)
			return
		}
		fmt.Fprintf(os.Stderr, "[%s] unavailable (%s)\n", enc, pixFmt)
		os.Exit(1)

	case "uncompiled_only_nvenc":
		if enc == "av1_nvenc" {
			if pixFmt == "p010le" {
				fmt.Fprintln(os.Stderr, "token=supersecret10bit nvenc 10-bit unsupported")
				os.Exit(1)
			}
			fmt.Fprintln(os.Stderr, "api_key=supersecret8bit nvenc driver too old")
			os.Exit(1)
		}
		fmt.Fprintf(os.Stderr, "unexpected probe for uncompiled encoder %s\n", enc)
		os.Exit(2)

	default:
		os.Exit(1)
	}
}
`

var (
	fakeFFmpegOnce sync.Once
	fakeFFmpegPath string
	fakeFFmpegErr  error
)

func buildFakeFFmpeg(t *testing.T) string {
	t.Helper()
	fakeFFmpegOnce.Do(func() {
		dir, err := os.MkdirTemp("", "mediacore-fake-ffmpeg-*")
		if err != nil {
			fakeFFmpegErr = err
			return
		}
		src := filepath.Join(dir, "main.go")
		if err := os.WriteFile(src, []byte(fakeFFmpegSrc), 0o600); err != nil {
			fakeFFmpegErr = err
			return
		}
		bin := filepath.Join(dir, "fakeffmpeg")
		if runtime.GOOS == "windows" {
			bin += ".exe"
		}
		cmd := exec.Command("go", "build", "-o", bin, src)
		if out, err := cmd.CombinedOutput(); err != nil {
			fakeFFmpegErr = fmt.Errorf("build fakeffmpeg: %v (%s)", err, string(out))
			return
		}
		fakeFFmpegPath = bin
	})
	if fakeFFmpegErr != nil {
		t.Fatalf("%v", fakeFFmpegErr)
	}
	return fakeFFmpegPath
}

func findCap(t *testing.T, rep ProbeReport, name string) EncoderCapability {
	t.Helper()
	for _, e := range rep.Encoders {
		if e.Name == name {
			return e
		}
	}
	t.Fatalf("encoder %q not found in report %+v", name, rep.Encoders)
	return EncoderCapability{}
}

func TestProbeEncodersWindowsNVENCAndAMF(t *testing.T) {
	bin := buildFakeFFmpeg(t)

	t.Run("nvidia_rtx40_10bit", func(t *testing.T) {
		t.Setenv("FAKE_FFMPEG_SCENARIO", "nvidia_rtx40")
		rep := ProbeEncoders(context.Background(), bin)
		if !rep.FFmpegFound || rep.Preferred != "av1_nvenc" {
			t.Fatalf("expected preferred av1_nvenc, got %+v", rep)
		}
		nv := findCap(t, rep, "av1_nvenc")
		if !nv.Available || !nv.BitDepth10 {
			t.Fatalf("expected av1_nvenc available 10-bit, got %+v", nv)
		}
	})

	t.Run("amd_windows_8bit_nv12_cqp", func(t *testing.T) {
		t.Setenv("FAKE_FFMPEG_SCENARIO", "amd_windows_8bit")
		rep := ProbeEncoders(context.Background(), bin)
		if !rep.FFmpegFound || rep.Preferred != "av1_amf" {
			t.Fatalf("expected preferred av1_amf, got %+v", rep)
		}
		amf := findCap(t, rep, "av1_amf")
		if !amf.Available || amf.BitDepth10 {
			t.Fatalf("expected av1_amf available 8-bit fallback (nv12), got %+v", amf)
		}
		nv := findCap(t, rep, "av1_nvenc")
		if nv.Available {
			t.Fatalf("expected av1_nvenc unavailable on AMD host, got %+v", nv)
		}
	})

	t.Run("concurrent_probing_avoids_sequential_timeout", func(t *testing.T) {
		t.Setenv("FAKE_FFMPEG_SCENARIO", "concurrent_slow_drivers")
		ctx, cancel := context.WithTimeout(context.Background(), 2200*time.Millisecond)
		defer cancel()
		start := time.Now()
		rep := ProbeEncoders(ctx, bin)
		elapsed := time.Since(start)
		if rep.Preferred != "av1_amf" {
			t.Fatalf("expected av1_amf detected concurrently (elapsed=%v), got %+v", elapsed, rep)
		}
		if elapsed > 2200*time.Millisecond {
			t.Fatalf("expected concurrent probe faster than sequential timeout, took %v", elapsed)
		}
	})

	t.Run("uncompiled_skipped_and_redacted_both_reasons", func(t *testing.T) {
		t.Setenv("FAKE_FFMPEG_SCENARIO", "uncompiled_only_nvenc")
		rep := ProbeEncoders(context.Background(), bin)
		if rep.Preferred != "" {
			t.Fatalf("listed-only failing encoder must never be preferred: %+v", rep)
		}
		amf := findCap(t, rep, "av1_amf")
		if amf.Available || amf.Reason != "encoder not built into ffmpeg" {
			t.Fatalf("expected uncompiled av1_amf fast-skipped, got %+v", amf)
		}
		nv := findCap(t, rep, "av1_nvenc")
		if nv.Available {
			t.Fatalf("expected av1_nvenc unavailable when synthetic encode fails: %+v", nv)
		}
		if !strings.Contains(nv.Reason, "p010le:") || !strings.Contains(nv.Reason, "nv12:") {
			t.Fatalf("expected both 10-bit and 8-bit failure reasons preserved, got %q", nv.Reason)
		}
		if strings.Contains(nv.Reason, "supersecret10bit") || strings.Contains(nv.Reason, "supersecret8bit") {
			t.Fatalf("expected probe failure reason redacted, got %q", nv.Reason)
		}
	})
}

func TestEncoderQualityArgsWindowsHW(t *testing.T) {
	cases := []struct {
		name       string
		encoder    string
		profile    string
		bitDepth10 bool
		want       []string
	}{
		{
			name:       "nvenc_visual_first_10bit",
			encoder:    "av1_nvenc",
			profile:    storage.OptProfileVisualFirst,
			bitDepth10: true,
			want:       []string{"-c:v", "av1_nvenc", "-preset", "p5", "-rc", "vbr", "-cq", "26", "-pix_fmt", "p010le"},
		},
		{
			name:       "nvenc_balanced_8bit",
			encoder:    "av1_nvenc",
			profile:    storage.OptProfileBalanced,
			bitDepth10: false,
			want:       []string{"-c:v", "av1_nvenc", "-preset", "p5", "-rc", "vbr", "-cq", "32", "-pix_fmt", "nv12"},
		},
		{
			name:       "amf_archival_10bit",
			encoder:    "av1_amf",
			profile:    storage.OptProfileArchival,
			bitDepth10: true,
			want:       []string{"-c:v", "av1_amf", "-quality", "quality", "-rc", "cqp", "-qp_i", "22", "-qp_p", "22", "-pix_fmt", "p010le"},
		},
		{
			name:       "amf_visual_first_8bit",
			encoder:    "av1_amf",
			profile:    storage.OptProfileVisualFirst,
			bitDepth10: false,
			want:       []string{"-c:v", "av1_amf", "-quality", "quality", "-rc", "cqp", "-qp_i", "26", "-qp_p", "26", "-pix_fmt", "nv12"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := encoderQualityArgs(tc.encoder, tc.profile, tc.bitDepth10)
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("encoderQualityArgs(%s, %s, %v) = %v, want %v", tc.encoder, tc.profile, tc.bitDepth10, got, tc.want)
			}
		})
	}
}
