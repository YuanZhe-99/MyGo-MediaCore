package platform

import (
	"errors"
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"os"
	"os/exec"
	"runtime"
)

// ApplyAutostart installs or removes the current OS's user-space login
// autostart entry for the running Media Core executable.
// Notes: requires no administrator privileges; returns errors.ErrUnsupported on
// platforms without login autostart (such as Android).
func ApplyAutostart(enable bool) error {
	if runtime.GOOS == "android" || runtime.GOOS == "ios" {
		return errors.ErrUnsupported
	}
	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("platform: resolve executable: %w", err)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return fmt.Errorf("platform: resolve home dir: %w", err)
	}
	spec := BuildAutostartSpec(runtime.GOOS, home, exe)
	if runtime.GOOS == "windows" {
		return applyWindowsAutostart(spec, enable)
	}
	return ApplyFileAutostart(spec, enable)
}

func regCommand(args ...string) *exec.Cmd {
	cmd := exec.Command("reg.exe", args...)
	hideCommandWindow(cmd)
	return cmd
}

func applyWindowsAutostart(spec AutostartSpec, enable bool) error {
	if enable {
		cmd := regCommand("add", spec.RegKey, "/v", domain.Current().RegistryName, "/t", "REG_SZ", "/d", spec.RegValue, "/f")
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("platform: enable windows autostart: %w (%s)", err, string(out))
		}
		return nil
	}
	cmd := regCommand("delete", spec.RegKey, "/v", domain.Current().RegistryName, "/f")
	if out, err := cmd.CombinedOutput(); err != nil {
		// Ignore missing-value errors when disabling an entry that was not present.
		if _, qerr := regCommand("query", spec.RegKey, "/v", domain.Current().RegistryName).CombinedOutput(); qerr != nil {
			return nil
		}
		return fmt.Errorf("platform: disable windows autostart: %w (%s)", err, string(out))
	}
	return nil
}
