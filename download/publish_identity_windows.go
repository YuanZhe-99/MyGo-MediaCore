package download

import (
	"os"
	"strconv"

	"golang.org/x/sys/windows"
)

// nativeFileIdentity reads both the volume serial and all 64 bits of the file index.
// Notes: the caller owns the open handle. A server may not expose a stable file index.
func nativeFileIdentity(f *os.File, _ os.FileInfo) string {
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &info); err != nil {
		return ""
	}
	index := uint64(info.FileIndexHigh)<<32 | uint64(info.FileIndexLow)
	if index == 0 {
		return ""
	}
	return strconv.FormatUint(uint64(info.VolumeSerialNumber), 16) + ":" + strconv.FormatUint(index, 16)
}
