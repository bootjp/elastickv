//go:build linux

package atomicdir

import (
	"github.com/cockroachdb/errors"
	"golang.org/x/sys/unix"
)

// Exchange atomically exchanges two paths on the same filesystem. The caller
// must synchronize their parent directories to make the exchange durable.
func Exchange(a, b string) error {
	return errors.WithStack(unix.Renameat2(unix.AT_FDCWD, a, unix.AT_FDCWD, b, unix.RENAME_EXCHANGE))
}
