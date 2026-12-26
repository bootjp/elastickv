//go:build !linux && !darwin

package clusterbootstrap

import (
	"io"

	"github.com/cockroachdb/errors"
)

func lockInventoryFile(string) (io.Closer, error) {
	return nil, errors.New("inventory file locking requires Linux or macOS")
}

func checkInventoryTree(string) error {
	return errors.New("inventory file locking requires Linux or macOS")
}
