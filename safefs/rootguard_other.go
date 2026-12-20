//go:build !unix && !windows

package safefs

func isRootMissingErr(error) bool    { return false }
func isRootPermissionErr(error) bool { return false }
func isReadOnlyFSErr(error) bool     { return false }
