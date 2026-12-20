package platform

import (
	"errors"
	"fmt"
	"testing"

	"github.com/egoist/mygo"
)

func TestSecretStoreIsAvailableProbe(t *testing.T) {
	orig := secretProbeLookup
	t.Cleanup(func() { secretProbeLookup = orig })

	tests := []struct {
		name        string
		store       SecretStore
		lookupVal   []byte
		lookupErr   error
		wantAvail   bool
		wantService string
	}{
		{
			name:        "missing sentinel means backend works",
			store:       NewSecretStore("org.example.mediacore.test"),
			lookupErr:   mygo.ErrSecretNotFound,
			wantAvail:   true,
			wantService: "org.example.mediacore.test",
		},
		{
			name:        "existing sentinel means backend works and value is wiped",
			store:       NewSecretStore("org.example.mediacore.test"),
			lookupVal:   []byte("secret"),
			wantAvail:   true,
			wantService: "org.example.mediacore.test",
		},
		{
			name:        "wrapped ErrUnsupported means unavailable",
			store:       NewSecretStore("org.example.mediacore.test"),
			lookupErr:   fmt.Errorf("no credential store: %w", errors.ErrUnsupported),
			wantAvail:   false,
			wantService: "org.example.mediacore.test",
		},
		{
			name:        "canceled or locked keychain means unavailable",
			store:       NewSecretStore("org.example.mediacore.test"),
			lookupErr:   mygo.ErrSecretCanceled,
			wantAvail:   false,
			wantService: "org.example.mediacore.test",
		},
		{
			name:        "generic backend error means unavailable",
			store:       NewSecretStore("org.example.mediacore.test"),
			lookupErr:   errors.New("secret service: daemon unreachable"),
			wantAvail:   false,
			wantService: "org.example.mediacore.test",
		},
		{
			name:        "zero value store defaults service name",
			store:       SecretStore{},
			lookupErr:   mygo.ErrSecretNotFound,
			wantAvail:   true,
			wantService: SecretServiceName(),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var gotService, gotKey string
			var buf []byte
			if tc.lookupVal != nil {
				buf = append([]byte(nil), tc.lookupVal...)
			}
			secretProbeLookup = func(service, key string) ([]byte, error) {
				gotService = service
				gotKey = key
				return buf, tc.lookupErr
			}
			if got := tc.store.IsAvailable(); got != tc.wantAvail {
				t.Fatalf("IsAvailable() = %v, want %v", got, tc.wantAvail)
			}
			if gotService != tc.wantService {
				t.Fatalf("probe service = %q, want %q", gotService, tc.wantService)
			}
			if gotKey != secretProbeKey() {
				t.Fatalf("probe key = %q, want %q", gotKey, secretProbeKey())
			}
			for i, b := range buf {
				if b != 0 {
					t.Fatalf("returned probe buffer byte %d not cleared: %d", i, b)
				}
			}
		})
	}
}
