//go:build windows

package optimizer

import (
	"os/exec"
	"syscall"
)

// hideCommandWindow prevents FFmpeg/FFprobe child processes from flashing a
// visible console window when launched from a Windows GUI application.
func hideCommandWindow(cmd *exec.Cmd) {
	if cmd == nil {
		return
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
}
