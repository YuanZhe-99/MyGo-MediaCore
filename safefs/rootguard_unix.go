//go:build unix

package safefs

import (
	"errors"

	"golang.org/x/sys/unix"
)

func isRootMissingErr(err error) bool {
	return errors.Is(err, unix.ENOENT) || errors.Is(err, unix.ENOTDIR)
}

func isRootPermissionErr(err error) bool {
	return errors.Is(err, unix.EACCES) || errors.Is(err, unix.EPERM)
}

func isReadOnlyFSErr(err error) bool {
	return errors.Is(err, unix.EROFS)
}
