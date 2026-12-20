// Package privacy implements Media Core's local App Lock PIN hashing,
// brute-force cooldown, idle lock evaluation, and redacted desktop
// notification formatting. Zero telemetry is ever collected.
package privacy

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"strconv"
	"strings"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/storage"
)

const (
	pinHashIterations = 100_000
	maxFailedAttempts = 5
	cooldownDuration  = 30 * time.Second
)

// ErrInvalidPINFormat reports a PIN shorter than 4 or longer than 12 digits.
var ErrInvalidPINFormat = errors.New("privacy: PIN must be 4 to 12 digits")

// ErrLockCooldown reports that too many failed PIN attempts triggered a cooldown.
var ErrLockCooldown = errors.New("privacy: too many failed attempts; wait before retrying")

// LockState holds the persisted non-plaintext App Lock settings, verifier, and
// brute-force lockout counters.
// Notes: PINHash is derived via 100,000-round salted HMAC-SHA256; plaintext PINs
// are never stored on disk or logged. FailedAttempts and CooldownUntil are
// serialized to JSON so restarting the application cannot bypass the 5-attempt
// lockout when callers save LockState after VerifyPIN.
type LockState struct {
	Enabled         bool      `json:"enabled"`
	SaltHex         string    `json:"saltHex,omitempty"`
	PINHashHex      string    `json:"pinHashHex,omitempty"`
	IdleMinutes     int       `json:"idleMinutes"`
	BlurOnStart     bool      `json:"blurOnStart"`
	HideHistoryHome bool      `json:"hideHistoryHome"`
	FailedAttempts  int       `json:"failedAttempts,omitempty"`
	CooldownUntil   time.Time `json:"cooldownUntil,omitzero"`
}

// SetPIN validates a numeric 4–12 digit PIN, generates a 16-byte random salt,
// and stores only the iterated HMAC-SHA256 digest.
func (l *LockState) SetPIN(pin string) error {
	if len(pin) < 4 || len(pin) > 12 {
		return ErrInvalidPINFormat
	}
	for _, r := range pin {
		if r < '0' || r > '9' {
			return ErrInvalidPINFormat
		}
	}
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return err
	}
	l.SaltHex = hex.EncodeToString(salt)
	l.PINHashHex = hex.EncodeToString(derivePINHash(pin, salt))
	l.Enabled = true
	if l.IdleMinutes <= 0 {
		l.IdleMinutes = 5
	}
	l.FailedAttempts = 0
	l.CooldownUntil = time.Time{}
	return nil
}

// ClearPIN disables App Lock and erases the stored salt and hash.
func (l *LockState) ClearPIN() {
	l.Enabled = false
	l.SaltHex = ""
	l.PINHashHex = ""
	l.FailedAttempts = 0
	l.CooldownUntil = time.Time{}
}

// VerifyPIN checks pin in constant time against the stored digest, enforcing a
// cooldown after 5 consecutive failures.
// Inputs: pin is the user-entered candidate PIN; now is the current clock instant.
// Returns: (true, nil) on match (or when App Lock is disabled), (false, ErrLockCooldown)
// while a cooldown is active or upon reaching the 5th consecutive failure, and
// (false, nil) on an ordinary mismatch.
// Side effects: updates FailedAttempts and CooldownUntil; callers should persist
// LockState afterward so lockout state survives application restarts.
func (l *LockState) VerifyPIN(pin string, now time.Time) (bool, error) {
	if !l.Enabled || l.PINHashHex == "" {
		return true, nil
	}
	if l.FailedAttempts < 0 {
		l.FailedAttempts = 0
	}
	if !l.CooldownUntil.IsZero() && now.Before(l.CooldownUntil) {
		return false, ErrLockCooldown
	}
	salt, err := hex.DecodeString(l.SaltHex)
	if err != nil {
		return false, err
	}
	want, err := hex.DecodeString(l.PINHashHex)
	if err != nil {
		return false, err
	}
	got := derivePINHash(pin, salt)
	if subtle.ConstantTimeCompare(got, want) == 1 {
		l.FailedAttempts = 0
		l.CooldownUntil = time.Time{}
		return true, nil
	}
	l.FailedAttempts++
	if l.FailedAttempts >= maxFailedAttempts {
		l.CooldownUntil = now.UTC().Add(cooldownDuration)
		return false, ErrLockCooldown
	}
	return false, nil
}

// ShouldIdleLock reports whether the elapsed idle time exceeds IdleMinutes.
func (l *LockState) ShouldIdleLock(lastActivity, now time.Time) bool {
	if !l.Enabled || l.IdleMinutes <= 0 || lastActivity.IsZero() {
		return false
	}
	return now.Sub(lastActivity) >= time.Duration(l.IdleMinutes)*time.Minute
}

func derivePINHash(pin string, salt []byte) []byte {
	mac := hmac.New(sha256.New, salt)
	mac.Write([]byte(pin))
	cur := mac.Sum(nil)
	for i := 1; i < pinHashIterations; i++ {
		h := hmac.New(sha256.New, salt)
		h.Write(cur)
		cur = h.Sum(nil)
	}
	return cur
}

func defaultRedactedNotificationLabel() string {
	return domain.Current().Name + ": background task completed"
}

// NormalizeNotificationKind maps an arbitrary task kind to one of the fixed,
// privacy-safe categories ("scan", "backup", "optimizer", "sync", or "task")
// so unvalidated caller strings never leak into notifications or locale lookup.
func NormalizeNotificationKind(kind string) string {
	switch strings.TrimSpace(strings.ToLower(kind)) {
	case "scan":
		return "scan"
	case "backup":
		return "backup"
	case "optimizer":
		return "optimizer"
	case "sync":
		return "sync"
	default:
		return "task"
	}
}

// FormatRedactedNotificationWithLabel formats a privacy-safe desktop
// notification from a caller-supplied localized label or template and a
// non-negative item count.
// Inputs: label is a localized sentence or template (optionally containing
// "{count}"); count is clamped to 0 when negative.
// Returns: the redacted notification string. If label contains "{count}", every
// occurrence is replaced with the clamped count; otherwise, when count > 0,
// " (<count>)" is appended. Blank labels fall back to a generic background task
// message.
// Notes: output is scrubbed with storage.RedactLog to strip tokens and user
// paths; callers must never interpolate media titles or catalog codes into label.
func FormatRedactedNotificationWithLabel(label string, count int) string {
	if count < 0 {
		count = 0
	}
	out := strings.TrimSpace(label)
	if out == "" {
		out = defaultRedactedNotificationLabel()
	}
	countStr := strconv.Itoa(count)
	if strings.Contains(out, "{count}") {
		out = strings.ReplaceAll(out, "{count}", countStr)
	} else if count > 0 {
		out += " (" + countStr + ")"
	}
	return storage.RedactLog(out)
}

// FormatRedactedNotification formats a privacy-safe desktop notification using
// default English fallback labels for callers without a localized template,
// never including media titles, codes, covers, tokens, or filesystem paths.
// Notes: callers with locale catalogs should map NormalizeNotificationKind(kind)
// to a localized string and call FormatRedactedNotificationWithLabel instead.
func FormatRedactedNotification(kind string, count int) string {
	var label string
	switch NormalizeNotificationKind(kind) {
	case "scan":
		label = domain.Current().Name + ": library scan completed"
	case "backup":
		label = domain.Current().Name + ": scheduled backup verified"
	case "optimizer":
		label = domain.Current().Name + ": AV1 optimization task updated"
	case "sync":
		label = domain.Current().Name + ": peer catalog sync completed"
	default:
		label = defaultRedactedNotificationLabel()
	}
	return FormatRedactedNotificationWithLabel(label, count)
}
