//go:build !windows

package ffmpegbin

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
)

// HideWindow is a no-op on non-Windows platforms.
func HideWindow(_ *exec.Cmd) {}

// platformSearchDirs returns standard package-manager directories that GUI app
// bundles (notably macOS LaunchServices apps) often omit from inherited PATH.
func platformSearchDirs() []string {
	switch runtime.GOOS {
	case "android":
		return nil
	case "darwin":
		return []string{"/opt/homebrew/bin", "/usr/local/bin", "/opt/local/bin", "/usr/bin"}
	default:
		dirs := []string{"/usr/local/bin", "/usr/bin", "/snap/bin"}
		if home, err := os.UserHomeDir(); err == nil && home != "" {
			dirs = append(dirs, filepath.Join(home, ".local", "bin"))
		}
		return dirs
	}
}
