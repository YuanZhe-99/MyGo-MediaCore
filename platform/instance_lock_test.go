package platform

import (
	"errors"
	"runtime"
	"testing"
)

func TestLockDataDirPreventsConcurrentInstanceAndReleasesCleanly(t *testing.T) {
	if runtime.GOOS == "android" || runtime.GOOS == "ios" {
		t.Skip("single-instance lifecycle is managed by the mobile OS")
	}
	dir := t.TempDir()
	unlock1, err := LockDataDir(dir)
	if err != nil {
		t.Fatalf("first LockDataDir failed: %v", err)
	}
	defer unlock1()

	if _, err := LockDataDir(dir); !errors.Is(err, ErrInstanceAlreadyRunning) {
		t.Fatalf("second concurrent LockDataDir = %v, want ErrInstanceAlreadyRunning", err)
	}

	// Idempotent unlock allows an immediate relaunch to reacquire the lock.
	if err := unlock1(); err != nil {
		t.Fatalf("unlock1 failed: %v", err)
	}
	if err := unlock1(); err != nil {
		t.Fatalf("second idempotent unlock1 failed: %v", err)
	}

	unlock2, err := LockDataDir(dir)
	if err != nil {
		t.Fatalf("reacquiring LockDataDir after unlock failed: %v", err)
	}
	if err := unlock2(); err != nil {
		t.Fatalf("unlock2 failed: %v", err)
	}
}
