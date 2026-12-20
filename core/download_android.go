package core

import (
	"context"
	"io"

	"github.com/YuanZhe-99/MyGo-MediaCore/download"
)

// bindDevice connects Android transport changes, service timeouts and explicit SAF exports.
func (d *DownloadService) bindDevice(notification func() (string, string)) (io.Closer, error) {
	host, watch, e := d.Engine.BindAndroid(d.Queue, notification)
	if e != nil {
		return nil, e
	}
	d.ChooseTree = host.ChooseTree
	d.Archive = func(ctx context.Context, task string) error {
		ids, e := d.node.store.DownloadFileIDs(ctx, task)
		if e != nil {
			return e
		}
		for _, id := range ids {
			path, _, e := d.node.ResolveLocalStreamFile(ctx, id)
			if e != nil {
				return download.ErrStorage
			}
			if ok, e := host.Archive(ctx, path); e != nil || !ok {
				return download.ErrStorage
			}
		}
		return nil
	}
	return watch, nil
}
