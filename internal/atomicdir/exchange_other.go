//go:build !linux && !darwin

package atomicdir

import "github.com/cockroachdb/errors"

func Exchange(_, _ string) error {
	return errors.New("atomic directory exchange is unsupported on this platform")
}
