//go:build !darwin && !linux && !windows

package safefs

func renameNoReplace(src, dst string) error {
	return errRenameNoReplaceUnsupported
}
