//go:build (!windows && !unix) || android || ios

package platform

import "os"

const supportsDataDirLock = false

func tryLockFile(*os.File) error { return nil }

func unlockFile(*os.File) error { return nil }
