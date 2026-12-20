package privacy

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestAppLockPINHashVerifyCooldownAndIdle(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	var ls LockState

	if err := ls.SetPIN("12"); err == nil {
		t.Fatal("expected error for 2-digit PIN")
	}
	if err := ls.SetPIN("12ab"); err == nil {
		t.Fatal("expected error for non-digit PIN")
	}
	if err := ls.SetPIN("246810"); err != nil {
		t.Fatalf("SetPIN: %v", err)
	}
	if strings.Contains(ls.PINHashHex, "246810") || len(ls.PINHashHex) != 64 {
		t.Fatalf("invalid PIN hash storage: %q", ls.PINHashHex)
	}

	ok, err := ls.VerifyPIN("246810", now)
	if err != nil || !ok {
		t.Fatalf("expected valid PIN to unlock, got ok=%v err=%v", ok, err)
	}

	// 5 wrong attempts trigger cooldown.
	for i := 0; i < 4; i++ {
		if ok, err := ls.VerifyPIN("000000", now); ok || err != nil {
			t.Fatalf("attempt %d: expected false, nil; got %v, %v", i, ok, err)
		}
	}
	if ok, err := ls.VerifyPIN("000000", now); ok || err != ErrLockCooldown {
		t.Fatalf("5th wrong attempt: expected ErrLockCooldown, got %v, %v", ok, err)
	}
	// Even correct PIN is blocked during cooldown.
	if ok, err := ls.VerifyPIN("246810", now.Add(5*time.Second)); ok || err != ErrLockCooldown {
		t.Fatalf("expected cooldown to remain active, got %v, %v", ok, err)
	}
	// Unlocks cleanly after cooldown expires.
	if ok, err := ls.VerifyPIN("246810", now.Add(31*time.Second)); !ok || err != nil {
		t.Fatalf("expected unlock after cooldown, got %v, %v", ok, err)
	}

	// Idle auto-lock triggers after IdleMinutes.
	if ls.ShouldIdleLock(now, now.Add(4*time.Minute)) {
		t.Fatal("should not lock before idle timeout")
	}
	if !ls.ShouldIdleLock(now, now.Add(5*time.Minute)) {
		t.Fatal("expected idle lock at 5 minutes")
	}

	// Redacted notification never contains private titles or paths.
	msg := FormatRedactedNotification("backup", 3)
	if strings.Contains(msg, "C:\\") || strings.Contains(msg, "MEDIA-") {
		t.Fatalf("notification leaked private info: %q", msg)
	}
}

func TestAppLockLockoutPersistsAcrossJSONReload(t *testing.T) {
	now := time.Date(2026, 12, 18, 9, 0, 0, 0, time.UTC)
	var ls LockState
	if err := ls.SetPIN("135790"); err != nil {
		t.Fatalf("SetPIN: %v", err)
	}

	// 4 failed attempts before simulated restart.
	for i := 0; i < 4; i++ {
		if ok, err := ls.VerifyPIN("000000", now); ok || err != nil {
			t.Fatalf("attempt %d: got ok=%v err=%v", i, ok, err)
		}
	}
	raw, err := json.Marshal(ls)
	if err != nil {
		t.Fatalf("marshal after 4 failures: %v", err)
	}
	if strings.Contains(string(raw), "cooldownUntil") {
		t.Fatalf("expected cooldownUntil omitted before lockout, got %s", raw)
	}

	// Reload into a fresh LockState: 5th attempt triggers cooldown.
	var reloaded LockState
	if err := json.Unmarshal(raw, &reloaded); err != nil {
		t.Fatalf("unmarshal after 4 failures: %v", err)
	}
	if reloaded.FailedAttempts != 4 {
		t.Fatalf("reloaded FailedAttempts = %d, want 4", reloaded.FailedAttempts)
	}
	if ok, err := reloaded.VerifyPIN("000000", now.Add(time.Second)); ok || err != ErrLockCooldown {
		t.Fatalf("5th wrong attempt after reload: got ok=%v err=%v, want ErrLockCooldown", ok, err)
	}

	// Save & reload again during active cooldown: even correct PIN must stay blocked.
	rawLocked, err := json.Marshal(reloaded)
	if err != nil {
		t.Fatalf("marshal during cooldown: %v", err)
	}
	var reloadedLocked LockState
	if err := json.Unmarshal(rawLocked, &reloadedLocked); err != nil {
		t.Fatalf("unmarshal during cooldown: %v", err)
	}
	if ok, err := reloadedLocked.VerifyPIN("135790", now.Add(15*time.Second)); ok || err != ErrLockCooldown {
		t.Fatalf("correct PIN during reloaded cooldown: got ok=%v err=%v, want ErrLockCooldown", ok, err)
	}

	// After cooldown expires, valid PIN unlocks and resets persisted lockout fields.
	if ok, err := reloadedLocked.VerifyPIN("135790", now.Add(32*time.Second)); !ok || err != nil {
		t.Fatalf("unlock after reloaded cooldown: got ok=%v err=%v", ok, err)
	}
	rawCleared, err := json.Marshal(reloadedLocked)
	if err != nil {
		t.Fatalf("marshal after unlock: %v", err)
	}
	if strings.Contains(string(rawCleared), "failedAttempts") || strings.Contains(string(rawCleared), "cooldownUntil") {
		t.Fatalf("expected lockout fields omitted after unlock, got %s", rawCleared)
	}

	// Negative tampered failedAttempts is clamped to 0.
	reloadedLocked.FailedAttempts = -99
	if ok, err := reloadedLocked.VerifyPIN("999999", now.Add(33*time.Second)); ok || err != nil {
		t.Fatalf("tampered attempt: got ok=%v err=%v", ok, err)
	}
	if reloadedLocked.FailedAttempts != 1 {
		t.Fatalf("FailedAttempts after negative clamp = %d, want 1", reloadedLocked.FailedAttempts)
	}
}

func TestFormatRedactedNotificationCountAndLabels(t *testing.T) {
	tests := []struct {
		name string
		got  string
		want string
	}{
		{
			name: "zero count omits suffix",
			got:  FormatRedactedNotification("scan", 0),
			want: "Media Core: library scan completed",
		},
		{
			name: "positive count appends suffix",
			got:  FormatRedactedNotification("backup", 3),
			want: "Media Core: scheduled backup verified (3)",
		},
		{
			name: "negative count clamped to zero",
			got:  FormatRedactedNotification("sync", -4),
			want: "Media Core: peer catalog sync completed",
		},
		{
			name: "unknown kind with private path never leaked",
			got:  FormatRedactedNotification(`C:\Users\alice\MEDIA-999.mp4`, 2),
			want: "Media Core: background task completed (2)",
		},
		{
			name: "localized template replaces placeholder",
			got:  FormatRedactedNotificationWithLabel("媒体库扫描已完成（{count} 项）", 12),
			want: "媒体库扫描已完成（12 项）",
		},
		{
			name: "localized template clamps negative count",
			got:  FormatRedactedNotificationWithLabel("同期完了: {count}件", -5),
			want: "同期完了: 0件",
		},
		{
			name: "localized label without placeholder appends count",
			got:  FormatRedactedNotificationWithLabel("备份已校验", 4),
			want: "备份已校验 (4)",
		},
		{
			name: "blank label falls back to generic redacted message",
			got:  FormatRedactedNotificationWithLabel("   ", 2),
			want: "Media Core: background task completed (2)",
		},
		{
			name: "label containing user path and token is redacted",
			got:  FormatRedactedNotificationWithLabel(`Done C:\Users\alice\secret.mp4 token=abc123`, 1),
			want: "Done [redacted-path] token=[redacted] (1)",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.got != tc.want {
				t.Fatalf("got %q, want %q", tc.got, tc.want)
			}
		})
	}
}
