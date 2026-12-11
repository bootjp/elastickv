package store

import (
	"fmt"
	"math"
	"os"
	"syscall"
)

// Darwin's volume-relative inode paths survive renames. The open directory
// handle keeps the inode from being recycled while this path is in use.
func pinnedDirectoryPath(_ *os.File, info os.FileInfo) string {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return "" // pinPebbleParent rejects an unaddressable inode.
	}
	return fmt.Sprintf("/.vol/%d/%d", int64(stat.Dev)&math.MaxUint32, stat.Ino)
}

// F_OFD_SETLK from Darwin sys/fcntl.h.
const pebbleOFDSetLock = 90
