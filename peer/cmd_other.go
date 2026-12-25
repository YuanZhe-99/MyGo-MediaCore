//go:build !windows

package peer

import "os/exec"

// hideCmdWindow is a no-op on non-Windows platforms.
func hideCmdWindow(*exec.Cmd) {}
