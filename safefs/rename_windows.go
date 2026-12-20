//go:build windows

package safefs

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

// renameNoReplace atomically renames src to dst on Windows without overwriting
// an existing dst using MoveFileExW with flags == 0 (omitting MOVEFILE_REPLACE_EXISTING).
func renameNoReplace(src, dst string) error {
	sPtr, err := windows.UTF16PtrFromString(src)
	if err != nil {
		return err
	}
	dPtr, err := windows.UTF16PtrFromString(dst)
	if err != nil {
		return err
	}
	err = windows.MoveFileEx(sPtr, dPtr, 0)
	if err == nil {
		return nil
	}
	if errors.Is(err, windows.ERROR_ALREADY_EXISTS) || errors.Is(err, windows.ERROR_FILE_EXISTS) {
		return os.ErrExist
	}
	if errors.Is(err, windows.ERROR_NOT_SAME_DEVICE) {
		return err
	}
	return err
}
