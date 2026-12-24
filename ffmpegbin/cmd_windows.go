//go:build windows

package ffmpegbin

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"

	"golang.org/x/sys/windows/registry"
)

// HideWindow prevents FFmpeg and FFprobe child processes from flashing a
// visible console window when launched from a Windows GUI application.
func HideWindow(cmd *exec.Cmd) {
	if cmd == nil {
		return
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
}

// platformSearchDirs returns Windows directories where FFmpeg is commonly
// installed, including fresh HKCU/HKLM registry Path entries so tools installed
// via winget, scoop, or chocolatey after launch are detected without restarting.
func platformSearchDirs() []string {
	var dirs []string
	seen := map[string]bool{}
	add := func(d string) {
		d = strings.TrimSpace(strings.Trim(d, `"`))
		if d == "" {
			return
		}
		clean := filepath.Clean(d)
		key := strings.ToLower(clean)
		if seen[key] {
			return
		}
		seen[key] = true
		dirs = append(dirs, clean)
	}

	// 1. Fresh user and machine registry PATH entries (handles winget/installer updates without restart).
	for _, entry := range readWindowsRegistryPath() {
		add(entry)
	}

	// 2. Well-known Windows package-manager shims and common portable folders.
	if localAppData := strings.TrimSpace(os.Getenv("LOCALAPPDATA")); localAppData != "" {
		add(filepath.Join(localAppData, "Microsoft", "WinGet", "Links"))
		add(filepath.Join(localAppData, "Programs", "ffmpeg", "bin"))
		pkgRoot := filepath.Join(localAppData, "Microsoft", "WinGet", "Packages")
		if pkgs, err := os.ReadDir(pkgRoot); err == nil {
			for _, pkg := range pkgs {
				if !pkg.IsDir() || !strings.Contains(strings.ToLower(pkg.Name()), "ffmpeg") {
					continue
				}
				base := filepath.Join(pkgRoot, pkg.Name())
				add(base)
				add(filepath.Join(base, "bin"))
				if subs, err := os.ReadDir(base); err == nil {
					for _, sub := range subs {
						if sub.IsDir() {
							add(filepath.Join(base, sub.Name(), "bin"))
						}
					}
				}
			}
		}
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		add(filepath.Join(home, "scoop", "shims"))
		add(filepath.Join(home, "scoop", "apps", "ffmpeg", "current", "bin"))
	}
	if progData := strings.TrimSpace(os.Getenv("ProgramData")); progData != "" {
		add(filepath.Join(progData, "chocolatey", "bin"))
	} else {
		add(`C:\ProgramData\chocolatey\bin`)
	}
	add(`C:\ffmpeg\bin`)
	if progFiles := strings.TrimSpace(os.Getenv("ProgramFiles")); progFiles != "" {
		add(filepath.Join(progFiles, "ffmpeg", "bin"))
	}
	return dirs
}

func readWindowsRegistryPath() []string {
	var out []string
	readOne := func(root registry.Key, subkey string) {
		k, err := registry.OpenKey(root, subkey, registry.QUERY_VALUE)
		if err != nil {
			return
		}
		defer k.Close()
		raw, _, err := k.GetStringValue("Path")
		if err != nil || strings.TrimSpace(raw) == "" {
			return
		}
		if expanded, err := registry.ExpandString(raw); err == nil && expanded != "" {
			raw = expanded
		}
		for _, part := range filepath.SplitList(raw) {
			if p := strings.TrimSpace(part); p != "" {
				out = append(out, p)
			}
		}
	}
	readOne(registry.CURRENT_USER, `Environment`)
	readOne(registry.LOCAL_MACHINE, `SYSTEM\CurrentControlSet\Control\Session Manager\Environment`)
	return out
}
