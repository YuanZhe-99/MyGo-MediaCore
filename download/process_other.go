//go:build !windows

package download

import "os/exec"

// configureProcess leaves native process defaults intact on Unix.
func configureProcess(*exec.Cmd) {}
