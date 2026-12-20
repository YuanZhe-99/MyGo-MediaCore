//go:build windows

package platform

import (
	"fmt"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestWindowsRegCommandUsesCreateNoWindow(t *testing.T) {
	cmd := regCommand("query", `HKCU\Software`)
	if cmd.SysProcAttr == nil {
		t.Fatal("expected SysProcAttr to be populated")
	}
	if cmd.SysProcAttr.CreationFlags&createNoWindow == 0 {
		t.Fatalf("CreationFlags = 0x%x, want CREATE_NO_WINDOW (0x%x) set", cmd.SysProcAttr.CreationFlags, createNoWindow)
	}
	if !cmd.SysProcAttr.HideWindow {
		t.Fatal("expected HideWindow = true")
	}

	// Preserve existing CreationFlags when hideCommandWindow is called on a configured Cmd.
	const existingFlag = 0x00000200
	existing := exec.Command("reg.exe")
	existing.SysProcAttr = &syscall.SysProcAttr{CreationFlags: existingFlag}
	hideCommandWindow(existing)
	if existing.SysProcAttr.CreationFlags&(existingFlag|createNoWindow) != (existingFlag | createNoWindow) {
		t.Fatalf("CreationFlags = 0x%x, want existing flag and CREATE_NO_WINDOW preserved", existing.SysProcAttr.CreationFlags)
	}
}

func TestWindowsAutostartRegistryRoundTripIsolatedAndSecretBounds(t *testing.T) {
	// 1. Verify quoting and slash cleaning for Windows paths containing spaces.
	exe := `C:/Program Files/Media Core/media.exe`
	spec := BuildAutostartSpec("windows", t.TempDir(), exe)
	wantVal := `"C:\Program Files\Media Core\media.exe" ` + LoginLaunchArg
	if spec.RegValue != wantVal {
		t.Fatalf("RegValue = %q, want %q", spec.RegValue, wantVal)
	}

	// 2. Exercise applyWindowsAutostart against a disposable test-only subkey,
	// never touching HKCU\Software\Microsoft\Windows\CurrentVersion\Run.
	testKey := fmt.Sprintf(`HKCU\Software\MediaCoreTest-%d`, time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = exec.Command("reg.exe", "delete", testKey, "/f").CombinedOutput()
	})
	spec.RegKey = testKey

	if err := applyWindowsAutostart(spec, true); err != nil {
		t.Fatalf("applyWindowsAutostart enable: %v", err)
	}
	out, err := exec.Command("reg.exe", "query", testKey, "/v", "MediaCore").CombinedOutput()
	if err != nil {
		t.Fatalf("reg query after enable: %v (%s)", err, string(out))
	}
	if !strings.Contains(string(out), wantVal) {
		t.Fatalf("reg query output %q missing %q", string(out), wantVal)
	}
	if err := applyWindowsAutostart(spec, false); err != nil {
		t.Fatalf("applyWindowsAutostart disable: %v", err)
	}
	// Disabling an already-absent entry must be a clean no-op.
	if err := applyWindowsAutostart(spec, false); err != nil {
		t.Fatalf("applyWindowsAutostart second disable: %v", err)
	}

	// 3. SecretStore rejects empty keys cleanly without touching Windows Credential Manager.
	ss := NewSecretStore("")
	if ss.service != SecretServiceName() {
		t.Fatalf("default service = %q, want %q", ss.service, SecretServiceName())
	}
	if err := ss.Set("   ", []byte("x")); err == nil {
		t.Fatal("expected error for blank secret key on Set")
	}
	if _, err := ss.Get(""); err == nil {
		t.Fatal("expected error for empty secret key on Get")
	}
	if err := ss.Delete(""); err == nil {
		t.Fatal("expected error for empty secret key on Delete")
	}
}
