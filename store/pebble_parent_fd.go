//go:build !darwin && !linux

package store

import (
	"fmt"
	"os"
	"runtime"
)

func pinnedDirectoryPath(file *os.File, _ os.FileInfo) string {
	if runtime.GOOS == "windows" {
		return file.Name()
	}
	return fmt.Sprintf("/dev/fd/%d", file.Fd())
}
