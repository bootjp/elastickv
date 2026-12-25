package etcd

import (
	"context"
	"io"

	"github.com/cockroachdb/errors"
)

type migrationContextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r migrationContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, errors.WithStack(err)
	}
	n, err := r.r.Read(p)
	if errors.Is(err, io.EOF) {
		// io.Copy consumes the io.Reader EOF sentinel by identity.
		return n, io.EOF
	}
	return n, errors.WithStack(err)
}
