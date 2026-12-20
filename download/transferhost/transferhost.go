// Package transferhost connects device-local transfers to the Android system.
package transferhost

import (
	"context"
	"io"
)

// Host exposes only the app's own executable directory, network state and user-approved exports.
//
//mygo:native
type Host interface {
	// Binary returns the packaged executable, or an empty string on an unsupported build.
	Binary() string
	// WiFi reports whether the active transport is Wi-Fi without a cellular underlying network.
	WiFi() bool
	// Watch observes network changes and data-sync service timeouts for this app process.
	Watch(onChange func(timeout bool)) io.Closer
	// Foreground promotes or stops this app's own service with host-localized generic copy.
	Foreground(ctx context.Context, active bool, title, text string) (bool, error)
	// ChooseTree asks the user for a persistable SAF directory grant.
	ChooseTree(ctx context.Context) (bool, error)
	// Archive creates and verifies a new SAF document without removing the private original.
	Archive(ctx context.Context, source string) (bool, error)
}
