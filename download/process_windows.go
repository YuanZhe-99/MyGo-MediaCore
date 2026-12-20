package download

import (
	"os/exec"
	"syscall"
)

// configureProcess keeps the download worker out of the foreground on Windows.
func configureProcess(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true, CreationFlags: 0x08000000}
}
