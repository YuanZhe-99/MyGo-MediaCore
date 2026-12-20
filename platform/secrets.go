package platform

import (
	"errors"
	"github.com/YuanZhe-99/MyGo-MediaCore/domain"
	"strings"

	"github.com/egoist/mygo"
)

// SecretServiceName is the OS credential store service name for Media Core
// (macOS Keychain, Windows Credential Manager, Linux Secret Service, Android Keystore).
func SecretServiceName() string { return domain.Current().AppID }

// SecretStore stores small sensitive credentials (such as optional metadata
// provider API keys and cookies) in the operating system's native credential
// store (macOS Keychain, Windows Credential Manager, Linux Secret Service, or
// Android Keystore) rather than plaintext configuration files.
// Notes: NewSecretStore does not contact the OS backend; call IsAvailable to
// probe whether a working credential store is reachable in the current session.
type SecretStore struct {
	service string
}

func secretProbeKey() string { return "__" + domain.Current().Scheme + "_probe__" }

var secretProbeLookup = func(service, key string) ([]byte, error) {
	return mygo.Secrets.Service(service).Get(key)
}

// NewSecretStore returns a SecretStore scoped to service (defaulting to
// SecretServiceName when empty).
func NewSecretStore(service string) SecretStore {
	service = strings.TrimSpace(service)
	if service == "" {
		service = SecretServiceName()
	}
	return SecretStore{service: service}
}

// Service returns the OS credential store service identifier used by s.
func (s SecretStore) Service() string { return s.service }

// IsAvailable reports whether the underlying OS credential store responds to a
// read-only lookup for s's service scope.
// Returns: true when the backend responds normally (including when the sentinel
// probe key is absent); false when the backend is unsupported or unavailable
// (for example, headless Linux or Docker without libsecret or a D-Bus Secret
// Service) or returns any other error.
// Notes: performs a live read-only check without writing or deleting entries;
// callers should invoke it at startup or cache the result rather than calling
// it on every UI render frame.
func (s SecretStore) IsAvailable() bool {
	svc := strings.TrimSpace(s.service)
	if svc == "" {
		svc = SecretServiceName()
	}
	b, err := secretProbeLookup(svc, secretProbeKey())
	if err == nil {
		clear(b)
		return true
	}
	return errors.Is(err, mygo.ErrSecretNotFound)
}

// Set saves value under key in the OS credential store.
func (s SecretStore) Set(key string, value []byte) error {
	if strings.TrimSpace(key) == "" {
		return errors.New("platform: empty secret key")
	}
	return mygo.Secrets.Service(s.service).Set(key, value)
}

// Get retrieves the secret stored under key from the OS credential store.
func (s SecretStore) Get(key string) ([]byte, error) {
	if strings.TrimSpace(key) == "" {
		return nil, errors.New("platform: empty secret key")
	}
	return mygo.Secrets.Service(s.service).Get(key)
}

// Delete removes the secret stored under key from the OS credential store.
func (s SecretStore) Delete(key string) error {
	if strings.TrimSpace(key) == "" {
		return errors.New("platform: empty secret key")
	}
	return mygo.Secrets.Service(s.service).Delete(key)
}
