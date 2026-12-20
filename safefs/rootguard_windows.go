//go:build windows

package safefs

import (
	"errors"

	"golang.org/x/sys/windows"
)

func isRootMissingErr(err error) bool {
	return errors.Is(err, windows.ERROR_FILE_NOT_FOUND) ||
		errors.Is(err, windows.ERROR_PATH_NOT_FOUND) ||
		errors.Is(err, windows.ERROR_INVALID_DRIVE) ||
		errors.Is(err, windows.ERROR_BAD_NETPATH) ||
		errors.Is(err, windows.ERROR_DEV_NOT_EXIST) ||
		errors.Is(err, windows.ERROR_BAD_NET_NAME)
}

func isRootPermissionErr(err error) bool {
	return errors.Is(err, windows.ERROR_ACCESS_DENIED)
}

func isReadOnlyFSErr(err error) bool {
	return errors.Is(err, windows.ERROR_WRITE_PROTECT)
}
