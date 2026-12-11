package store

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

const pebbleOFDSetLock = unix.F_OFD_SETLK

func pinnedDirectoryPath(file *os.File, _ os.FileInfo) string {
	return fmt.Sprintf("/proc/self/fd/%d", file.Fd())
}
