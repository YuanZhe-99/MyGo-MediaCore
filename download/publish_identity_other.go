//go:build !windows && !unix

package download

import "os"

// nativeFileIdentity marks persistent file numbers unavailable on other systems.
func nativeFileIdentity(*os.File, os.FileInfo) string { return "" }
