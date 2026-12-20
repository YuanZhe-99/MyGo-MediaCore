//go:build !windows

package platform

import "os/exec"

// hideCommandWindow is a no-op on non-Windows platforms.
func hideCommandWindow(*exec.Cmd) {}
