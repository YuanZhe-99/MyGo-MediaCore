// Package platform provides user-space OS integration helpers (login autostart
// descriptors for Windows, Linux XDG, and macOS LaunchAgents) with zero
// administrator or privileged helper requirements.
package platform

import (
	"fmt"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// AutostartSpec describes the platform-appropriate user-space autostart entry.
type AutostartSpec struct {
	OS       string   `json:"os"`
	FilePath string   `json:"filePath,omitempty"`
	Content  string   `json:"content,omitempty"`
	RegKey   string   `json:"regKey,omitempty"`
	RegValue string   `json:"regValue,omitempty"`
	ExecArgs []string `json:"execArgs"`
}

// LoginLaunchArg is the standard MyGo login-launch flag stripped before flag.Parse
// so mygo.App.WasOpenedAtLogin() starts the single desktop instance quietly in
// the system tray / macOS menu bar while retaining single-instance locking.
const LoginLaunchArg = "--mygo-opened-at-login"

// BuildAutostartSpec constructs the user-space autostart configuration for
// targetOS ("windows", "linux", "darwin") using homeDir and execPath.
// Notes: passes LoginLaunchArg rather than --headless so the desktop session
// owns the system tray icon and single-instance lock without database/port collisions.
func BuildAutostartSpec(targetOS, homeDir, execPath string) AutostartSpec {
	if targetOS == "" {
		targetOS = runtime.GOOS
	}
	execPath = filepath.Clean(execPath)
	switch targetOS {
	case "windows":
		return AutostartSpec{
			OS:       "windows",
			RegKey:   `HKCU\Software\Microsoft\Windows\CurrentVersion\Run`,
			RegValue: fmt.Sprintf(`"%s" %s`, execPath, LoginLaunchArg),
			ExecArgs: []string{execPath, LoginLaunchArg},
		}
	case "darwin":
		plistPath := filepath.Join(homeDir, "Library", "LaunchAgents", domain.Current().LaunchLabel+".plist")
		plist := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
	<key>Label</key><string>%s</string>
	<key>ProgramArguments</key>
	<array>
		<string>%s</string>
		<string>%s</string>
	</array>
	<key>RunAtLoad</key><true/>
</dict>
</plist>
`, xmlEscape(domain.Current().LaunchLabel), xmlEscape(execPath), LoginLaunchArg)
		return AutostartSpec{
			OS:       "darwin",
			FilePath: plistPath,
			Content:  plist,
			ExecArgs: []string{execPath, LoginLaunchArg},
		}
	default: // linux XDG autostart
		desktopPath := filepath.Join(homeDir, ".config", "autostart", domain.Current().DesktopFile)
		desktop := fmt.Sprintf(`[Desktop Entry]
Type=Application
Name=%s
Exec="%s" %s
X-GNOME-Autostart-enabled=true
`, domain.Current().Name, execPath, LoginLaunchArg)
		return AutostartSpec{
			OS:       "linux",
			FilePath: desktopPath,
			Content:  desktop,
			ExecArgs: []string{execPath, LoginLaunchArg},
		}
	}
}

// ApplyFileAutostart writes or removes file-based user-space autostart entries
// (Linux XDG .desktop and macOS LaunchAgents .plist).
func ApplyFileAutostart(spec AutostartSpec, enable bool) error {
	if spec.FilePath == "" {
		return nil
	}
	if !enable {
		if err := os.Remove(spec.FilePath); err != nil && !os.IsNotExist(err) {
			return err
		}
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(spec.FilePath), 0o755); err != nil {
		return err
	}
	return os.WriteFile(spec.FilePath, []byte(spec.Content), 0o600)
}

func xmlEscape(s string) string {
	r := strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", `"`, "&quot;")
	return r.Replace(s)
}
