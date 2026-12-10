//go:build darwin

package atomicdir

import (
	"github.com/cockroachdb/errors"
	"golang.org/x/sys/unix"
)

func Exchange(a, b string) error {
	return errors.WithStack(unix.RenamexNp(a, b, unix.RENAME_SWAP))
}
