package platform

import (
	"errors"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"os"
	"path/filepath"
	"sync"
)

// ErrInstanceAlreadyRunning reports that another Media Core process (desktop GUI
// or --headless daemon) already holds the exclusive lock on the data directory.
var ErrInstanceAlreadyRunning = errors.New("platform: another Media Core instance is already using this data directory")

// LockDataDir acquires a non-blocking, OS-kernel-managed exclusive lock on
// <dir>/media.instance.lock so two Media Core processes (for example, a desktop
// GUI window and a --headless daemon) can never open the same SQLite databases
// or peer listener simultaneously.
// Inputs: dir, the node's root data directory.
// Returns: an idempotent unlock function that releases the lock and closes the
// descriptor, or ErrInstanceAlreadyRunning when another live process holds it.
// Side effects: creates dir (0700) and <dir>/media.instance.lock (0600).
// Notes: OS locks are released automatically by the kernel on process crash.
func LockDataDir(dir string) (func() error, error) {
	if !supportsDataDirLock {
		return func() error { return nil }, nil
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("platform: create lock dir: %w", err)
	}
	lockPath := filepath.Join(dir, domain.Current().Scheme+".instance.lock")
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("platform: open lock file: %w", err)
	}
	if err := tryLockFile(f); err != nil {
		_ = f.Close()
		return nil, err
	}
	var once sync.Once
	var unlockErr error
	return func() error {
		once.Do(func() {
			uerr := unlockFile(f)
			cerr := f.Close()
			unlockErr = errors.Join(uerr, cerr)
		})
		return unlockErr
	}, nil
}
