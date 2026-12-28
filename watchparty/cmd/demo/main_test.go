package main

import (
	"os"
	"os/exec"
	"testing"
)

// TestMain runs the same child entry points when the test executable spawns itself.
func TestMain(m *testing.M) {
	if len(os.Args) == 2 && (os.Args[1] == "guest" || os.Args[1] == "alternate") {
		main()
		return
	}
	os.Exit(m.Run())
}

// TestRealFFmpegThreePlayers exercises actual processes, media decoding and TLS.
func TestRealFFmpegThreePlayers(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg is unavailable")
	}
	if err := run(); err != nil {
		t.Fatal(err)
	}
}
