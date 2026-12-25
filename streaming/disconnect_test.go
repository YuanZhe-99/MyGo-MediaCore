package streaming

import (
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/resolver"
)

// init runs the test executable as a producer which outlives a single HTTP write.
func init() {
	if os.Getenv("TEST_STREAM_PRODUCER") != "1" {
		return
	}
	block := make([]byte, 64<<10)
	for {
		if _, err := os.Stdout.Write(block); err != nil {
			os.Exit(0)
		}
	}
}

// brokenPlayer simulates a seek or proxy disconnect before request cancellation arrives.
type brokenPlayer struct {
	*httptest.ResponseRecorder
	failed chan struct{}
}

// Write fails immediately on the first block, while the producer is still running.
func (w brokenPlayer) Write([]byte) (int, error) {
	close(w.failed)
	return 0, errors.New("player closed")
}

// TestTranscodeStopsOnWriteFailure exercises the actual pipe and child process on each platform.
func TestTranscodeStopsOnWriteFailure(t *testing.T) {
	dir := t.TempDir()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	name := "ffmpeg"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	in, err := os.Open(exe)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0700)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.Copy(out, in)
	if err = errors.Join(err, out.Close()); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("TEST_STREAM_PRODUCER", "1")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	w := brokenPlayer{httptest.NewRecorder(), make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		new(Manager).serveFFmpegPipe(ctx, w, nil, Ticket{IsLocal: true, LocalPath: "synthetic.mp4", Mode: resolver.ModeLiveTranscode})
	}()
	select {
	case <-w.failed:
	case <-time.After(10 * time.Second):
		cancel()
		<-done
		t.Fatal("producer did not start")
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		cancel()
		<-done
		t.Fatal("producer still running after failed response write")
	}
}
