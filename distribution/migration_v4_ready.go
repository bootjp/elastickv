package distribution

import (
	"bytes"
	"context"
	"crypto/sha256"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// CatalogV4ReadyKey extends the fixed-length pair key within the protected namespace.
func CatalogV4ReadyKey(job uint64) []byte {
	return append(CatalogV4PrepareKey(job), "|ready"...)
}

func encodeV4Ready(decision []byte, digest [32]byte) []byte {
	hash := sha256.Sum256(decision)
	raw := make([]byte, 1, 1+len(hash)+len(digest))
	raw[0] = 1
	raw = append(raw, hash[:]...)
	return append(raw, digest[:]...)
}

// V4ReadyValue returns the witness to insert, or nil for an exact retry at
// this cut. The writer must validate the prepare read set and the ready key.
func (s *CatalogStore) V4ReadyValue(ctx context.Context, c V4PrepareCut, d store.V4PrepareDecision, digest [32]byte) ([]byte, error) {
	if digest == [32]byte{} || c.Decision == nil {
		return nil, errors.WithStack(ErrCatalogSplitJobConflict)
	}
	raw, err := c.EncodeDecision(d)
	if err != nil {
		return nil, err
	}
	current, err := encodeV4Prepare(*c.Decision)
	if err != nil || !bytes.Equal(current, raw) {
		return nil, errors.Join(ErrCatalogSplitJobConflict, err)
	}
	value := encodeV4Ready(raw, digest)
	old, err := s.store.GetAt(ctx, CatalogV4ReadyKey(d.JobID), c.ReadTS)
	switch {
	case errors.Is(err, store.ErrKeyNotFound):
		return value, nil
	case err != nil:
		return nil, errors.WithStack(err)
	case !bytes.Equal(old, value):
		return nil, errors.WithStack(ErrCatalogSplitJobConflict)
	default:
		return nil, nil
	}
}
