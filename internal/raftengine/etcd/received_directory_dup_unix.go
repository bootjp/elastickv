//go:build linux || darwin

package etcd

import (
	"os"
	"runtime"

	"github.com/cockroachdb/errors"
	"golang.org/x/sys/unix"
)

func retainReceivedDirectory(root *os.File) (*os.File, error) {
	fd, err := unix.FcntlInt(root.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	runtime.KeepAlive(root)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return os.NewFile(uintptr(fd), root.Name()), nil
}
