package store

import (
	"context"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// ScanReader reads forward pages at a caller-supplied MVCC timestamp.
type ScanReader interface {
	ScanAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([]*KVPair, error)
}

// ScanViewProvider makes several scans observe one underlying store state.
// The reader is valid only during the callback. The callback must not reenter
// the store or perform lock resolution.
type ScanViewProvider interface {
	WithScanView(ctx context.Context, read func(ScanReader) error) error
}

type scanViewFunc func(context.Context, []byte, []byte, int, uint64) ([]*KVPair, error)

func (scan scanViewFunc) ScanAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([]*KVPair, error) {
	return scan(ctx, start, end, limit, ts)
}

func (s *pebbleStore) WithScanView(ctx context.Context, read func(ScanReader) error) error {
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return err
	}
	if scope := s.raftEntryScopeFrom(ctx); scope != nil {
		return ErrNotSupported
	}
	if _, bound := s.boundGeneration(ctx); bound {
		return ErrNotSupported
	}
	snapshot := s.db.NewSnapshot()
	defer snapshot.Close()
	minRetainedTS := s.effectiveMinRetainedTS()
	return read(scanViewFunc(func(ctx context.Context, start, end []byte, limit int, ts uint64) ([]*KVPair, error) {
		return s.scanOrderedPageFromReader(ctx, snapshot, start, end, limit, ts, minRetainedTS, false, false)
	}))
}

func (s *pebbleStore) scanOrderedPageFromReader(ctx context.Context, reader pebble.Reader, start, end []byte, limit int, ts, minRetainedTS uint64, reverse, keysOnly bool) ([]*KVPair, error) {
	if limit <= 0 {
		return []*KVPair{}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	if readTSCompacted(ts, minRetainedTS) {
		return nil, ErrReadTSCompacted
	}
	if pastScanEnd(start, end) {
		return []*KVPair{}, nil
	}
	if err := s.checkMVCCReclamationScan(ctx, start, end); err != nil {
		return nil, err
	}
	return s.scanOrderedPageInSnapshot(ctx, reader, start, end, limit, ts, reverse, keysOnly)
}

func (s *mvccStore) WithScanView(ctx context.Context, read func(ScanReader) error) error {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.WithScanView(ctx, read)
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	return read(scanViewFunc(s.scanAtReadLocked))
}
