//go:build !android || !cgo

package peer

import "github.com/YuanZhe-99/MyGo-Network/etcores"

const androidEasyTierFFISupported = false

// openAndroidEasyTierFFI reports the missing native runtime on unsupported targets.
func openAndroidEasyTierFFI() (easyTierFFILib, error) {
	return nil, etcores.ErrUnsupportedTarget
}
