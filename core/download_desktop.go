//go:build !android

package core

import (
	"github.com/YuanZhe-99/MyGo-MediaCore/download"
	"io"
)

// bindDevice rejects mobile-only features on desktop builds.
func (d *DownloadService) bindDevice(func() (string, string)) (io.Closer, error) {
	return nil, download.ErrEngine
}
