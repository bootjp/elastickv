package store

import (
	"bytes"
	"context"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

type pebbleScanOptions struct {
	start, end        []byte
	limit, workLimit  int
	readTS            uint64
	reverse, keysOnly bool
	lastCandidate     *[]byte
	legacyWork        *int
}

func (s *pebbleStore) scanOrderedPage(ctx context.Context, start, end []byte, limit int, ts uint64, reverse, keysOnly bool) ([]*KVPair, error) {
	if r, ok := s.boundGeneration(ctx); ok {
		return r.scan(start, end, limit, ts, reverse, keysOnly)
	}
	if limit <= 0 {
		return []*KVPair{}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return nil, err
	}
	// Start from the active Raft batch when the scan must include earlier
	// staged writes in that entry.
	var reader pebble.Reader
	if scope := s.raftEntryScopeFrom(ctx); scope != nil {
		reader = scope.batch
	} else {
		snapshot := s.db.NewSnapshot()
		defer snapshot.Close()
		reader = snapshot
	}
	return s.scanOrderedPageFromReader(ctx, reader, start, end, limit, ts, s.effectiveMinRetainedTS(), reverse, keysOnly)
}

func (s *pebbleStore) scanOrderedPageInSnapshot(ctx context.Context, reader pebble.Reader, start, end []byte, limit int, ts uint64, reverse, keysOnly bool) ([]*KVPair, error) {
	rows, _, err := s.scanPageInReader(ctx, reader, pebbleScanOptions{
		start: start, end: end, limit: limit, readTS: ts, reverse: reverse, keysOnly: keysOnly,
	})
	return rows, err
}

func (s *pebbleStore) scanPageWithPhysicalLimit(ctx context.Context, scan pebbleScanOptions) ([]*KVPair, bool, error) {
	if _, ok := s.boundGeneration(ctx); ok {
		return nil, false, ErrNotSupported
	}
	if scan.limit <= 0 || scan.workLimit <= 0 {
		return []*KVPair{}, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, false, errors.WithStack(err)
	}
	s.dbMu.RLock()
	defer s.dbMu.RUnlock()
	if err := s.requireOpenDBLocked(); err != nil {
		return nil, false, err
	}
	return s.scanPhysicalPageFromReader(ctx, s.raftEntryReader(ctx), scan, s.effectiveMinRetainedTS())
}

func (s *pebbleStore) scanPhysicalPageFromReader(ctx context.Context, reader pebble.Reader, scan pebbleScanOptions, minRetainedTS uint64) ([]*KVPair, bool, error) {
	if scan.limit <= 0 || scan.workLimit <= 0 {
		return []*KVPair{}, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, false, errors.WithStack(err)
	}
	if err := s.checkMVCCReclamationScan(ctx, scan.start, scan.end); err != nil {
		return nil, false, err
	}
	if readTSCompacted(scan.readTS, minRetainedTS) {
		return nil, false, ErrReadTSCompacted
	}

	return s.scanPageInReader(ctx, reader, scan)
}

func (s *pebbleStore) scanPageInReader(ctx context.Context, reader pebble.Reader, scan pebbleScanOptions) ([]*KVPair, bool, error) {
	if pastScanEnd(scan.start, scan.end) {
		return []*KVPair{}, false, nil
	}
	return s.scanMemComparable(ctx, reader, scan)
}
func (scan pebbleScanOptions) notePhysicalCandidate(key []byte) {
	if scan.lastCandidate != nil {
		*scan.lastCandidate = bytes.Clone(key)
	}
}
func scanIteration(iter *pebble.Iterator, reverse bool) (first, step func() bool) {
	if reverse {
		return iter.Last, iter.Prev
	}
	return iter.First, iter.Next
}
