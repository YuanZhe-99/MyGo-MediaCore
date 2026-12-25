//go:build !android || !cgo

package peer

import "github.com/YuanZhe-99/MyGo-Network/etcores"

const androidEasyTierFFISupported = false

func openAndroidEasyTierFFI() (easyTierFFILib, error) {
	return nil, etcores.ErrUnsupportedTarget
}
