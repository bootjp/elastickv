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

// ScanView exposes forward and reverse scans over the same store state.
type ScanView interface {
	ExportVersions(context.Context, ExportVersionsOptions) (ExportVersionsResult, error)
	ScanReader
	ScanKeysAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([][]byte, error)
	ScanPhysicalAt(ctx context.Context, start, end []byte, visibleLimit, physicalLimit int, ts uint64, reverse bool) ([]*KVPair, bool, error)
	ScanReverseAt(ctx context.Context, start, end []byte, limit int, ts uint64, keysOnly bool) ([]*KVPair, error)
}

// ScanViewProvider makes several scans observe one underlying store state.
// The reader is valid only during the callback. The callback must not reenter
// the store or perform lock resolution.
type ScanViewProvider interface {
	WithScanView(ctx context.Context, read func(ScanView) error) error
}

// SnapshotReadGeneration identifies the installed Pebble snapshot in this
// store instance. It changes on every restore attempt. A false result means
// the instance is between generations.
func (s *pebbleStore) SnapshotReadGeneration() (uint64, bool) {
	generation := s.snapshotReadGeneration.Load()
	return generation, generation%2 == 0
}

func (view scanReadView) ExportVersions(ctx context.Context, opts ExportVersionsOptions) (ExportVersionsResult, error) {
	return view.export(ctx, opts)
}

type scanReadView struct {
	export       func(context.Context, ExportVersionsOptions) (ExportVersionsResult, error)
	scan         func(context.Context, []byte, []byte, int, uint64, bool, bool) ([]*KVPair, error)
	scanPhysical func(context.Context, []byte, []byte, int, int, uint64, bool) ([]*KVPair, bool, error)
	scanKeys     func(context.Context, []byte, []byte, int, uint64) ([][]byte, error)
}

func (view scanReadView) ScanAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([]*KVPair, error) {
	return view.scan(ctx, start, end, limit, ts, false, false)
}

func (view scanReadView) ScanKeysAt(ctx context.Context, start, end []byte, limit int, ts uint64) ([][]byte, error) {
	return view.scanKeys(ctx, start, end, limit, ts)
}

func (view scanReadView) ScanPhysicalAt(ctx context.Context, start, end []byte, visibleLimit, physicalLimit int, ts uint64, reverse bool) ([]*KVPair, bool, error) {
	return view.scanPhysical(ctx, start, end, visibleLimit, physicalLimit, ts, reverse)
}

func (view scanReadView) ScanReverseAt(ctx context.Context, start, end []byte, limit int, ts uint64, keysOnly bool) ([]*KVPair, error) {
	return view.scan(ctx, start, end, limit, ts, true, keysOnly)
}

func (s *pebbleStore) WithScanView(ctx context.Context, read func(ScanView) error) error {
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
	scan := func(ctx context.Context, start, end []byte, limit int, ts uint64, reverse, keysOnly bool) ([]*KVPair, error) {
		return s.scanOrderedPageFromReader(ctx, snapshot, start, end, limit, ts, minRetainedTS, reverse, keysOnly)
	}
	return read(scanReadView{
		scan: scan,
		export: func(ctx context.Context, opts ExportVersionsOptions) (ExportVersionsResult, error) {
			if err := s.checkMVCCReclamationScan(ctx, opts.StartKey, opts.EndKey); err != nil {
				return ExportVersionsResult{}, err
			}
			return s.exportVersionsFromReader(ctx, snapshot, opts, minRetainedTS)
		},
		scanPhysical: func(ctx context.Context, start, end []byte, visibleLimit, physicalLimit int, ts uint64, reverse bool) ([]*KVPair, bool, error) {
			return s.scanPhysicalPageFromReader(ctx, snapshot, pebbleScanOptions{
				start: start, end: end, limit: visibleLimit, workLimit: physicalLimit, readTS: ts, reverse: reverse,
			}, minRetainedTS)
		},
		scanKeys: func(ctx context.Context, start, end []byte, limit int, ts uint64) ([][]byte, error) {
			rows, err := scan(ctx, start, end, limit, ts, false, true)
			if err != nil {
				return nil, err
			}
			return scanRowKeys(rows), nil
		},
	})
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

func (s *mvccStore) WithScanView(ctx context.Context, read func(ScanView) error) error {
	if staged := s.memoryEntryStore(ctx); staged != nil {
		return staged.WithScanView(ctx, read)
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	s.mtx.RLock()
	defer s.mtx.RUnlock()
	return read(scanReadView{
		scan: func(ctx context.Context, start, end []byte, limit int, ts uint64, reverse, keysOnly bool) ([]*KVPair, error) {
			if reverse {
				return s.reverseScanAtReadLocked(ctx, start, end, limit, ts, keysOnly)
			}
			return s.scanAtReadLocked(ctx, start, end, limit, ts)
		},
		scanPhysical: func(ctx context.Context, start, end []byte, visibleLimit, physicalLimit int, ts uint64, reverse bool) ([]*KVPair, bool, error) {
			if reverse {
				return s.reverseScanAtPhysicalLimitReadLocked(ctx, start, end, visibleLimit, physicalLimit, ts)
			}
			return s.scanAtPhysicalLimitReadLocked(ctx, start, end, visibleLimit, physicalLimit, ts)
		},
		scanKeys: s.scanKeysAtReadLocked,
		export:   s.exportVersionsReadLocked,
	})
}
