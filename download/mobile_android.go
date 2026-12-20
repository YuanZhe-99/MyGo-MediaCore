package download

import (
	"context"
	"io"
	"time"

	"github.com/YuanZhe-99/MyGo-MediaCore/download/transferhost"
)

// BindAndroid attaches the data-sync service and transport callbacks before the scheduler starts.
// Returns: a closer the app owns until queue shutdown. Copy is supplied by the localized host.
func (e *Engine) BindAndroid(q *Queue, copy func() (string, string)) (transferhost.Host, io.Closer, error) {
	e.Mobile = true
	host, err := transferhost.NewHost()
	if err != nil {
		return nil, nil, err
	}
	e.WiFi = host.WiFi
	e.Foreground = func(active bool) error {
		title, text := copy()
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		ok, err := host.Foreground(ctx, active, title, text)
		if err != nil || !ok {
			return ErrEngine
		}
		return nil
	}
	if bundledEngine {
		e.NativeBinary = func() (string, string, error) {
			exe := host.Binary()
			if exe == "" {
				return "", "", ErrEngine
			}
			certs, err := androidRoots(q.host.StateDir, []string{"/apex/com.android.conscrypt/cacerts", "/system/etc/security/cacerts"}, time.Now())
			return exe, certs, err
		}
	}
	closer := host.Watch(func(timeout bool) {
		if !timeout {
			q.Wake()
			return
		}
		go q.pauseMobile()
	})
	return host, closer, nil
}
