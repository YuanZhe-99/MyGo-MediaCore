//go:build unix

package download

import (
	"os"
	"strconv"
	"syscall"
)

// nativeFileIdentity pairs the device and inode obtained from the open file's stat result.
func nativeFileIdentity(_ *os.File, fi os.FileInfo) string {
	st, ok := fi.Sys().(*syscall.Stat_t)
	if !ok || st == nil || st.Ino == 0 {
		return ""
	}
	return strconv.FormatUint(uint64(st.Dev), 16) + ":" + strconv.FormatUint(uint64(st.Ino), 16)
}
