//go:build !linux && !darwin

package etcd

import (
	"os"

	"github.com/cockroachdb/errors"
)

func retainReceivedDirectory(_ *os.File) (*os.File, error) {
	return nil, errors.Wrap(ErrOfflineBaseline, "offline directory ownership unsupported")
}
