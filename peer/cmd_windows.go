//go:build windows

package peer

import (
	"os/exec"
	"syscall"
)

// hideCmdWindow prevents short-lived network CLI probes (such as tailscale or
// easytier-cli) from flashing a console window on Windows GUI launches.
func hideCmdWindow(cmd *exec.Cmd) {
	if cmd == nil {
		return
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
}
