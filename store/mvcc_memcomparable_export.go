package store

import (
	"context"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// V2 exports follow logical key order. V1 cursors record the position in a
// different order and cannot safely be translated into a V2 resume position.
func (s *pebbleStore) exportMemComparableVersions(ctx context.Context, reader pebble.Reader, opts ExportVersionsOptions) (ExportVersionsResult, error) {
	pos, err := decodeExportCursor(opts.Cursor)
	if err != nil {
		return ExportVersionsResult{}, err
	}
	if pos.hasKey && !pos.logical {
		return ExportVersionsResult{}, ErrExportOrderChanged
	}
	if err := validateExportCursorRange(opts, pos); err != nil {
		return ExportVersionsResult{}, err
	}
	result := newExportVersionsResult(opts.MaxVersions)
	if pastScanEnd(opts.StartKey, opts.EndKey) {
		result.Done = true
		return result, nil
	}
	lower := s.keys.versionStart(opts.StartKey)
	upper := []byte{mvccV2Version + 1}
	if opts.EndKey != nil {
		upper = s.keys.versionStart(opts.EndKey)
	}
	iter, err := reader.NewIter(&pebble.IterOptions{LowerBound: lower, UpperBound: upper})
	if err != nil {
		return ExportVersionsResult{}, errors.WithStack(err)
	}
	defer iter.Close()

	return s.collectMemComparableVersions(ctx, iter, opts, pos, result)
}

func (s *pebbleStore) collectMemComparableVersions(ctx context.Context, iter *pebble.Iterator, opts ExportVersionsOptions, pos exportCursorPosition, result ExportVersionsResult) (ExportVersionsResult, error) {
	budget := ReadBudgetFromContext(ctx)
	for valid := s.seekMemComparableExport(iter, pos); valid; {
		if err := ctx.Err(); err != nil {
			return ExportVersionsResult{}, errors.WithStack(err)
		}
		key, ts, err := s.decodeScanKey(iter.Key(), budget)
		if err != nil {
			return ExportVersionsResult{}, err
		}
		if err := budget.reserveStoredValue(iter); err != nil {
			return ExportVersionsResult{}, err
		}
		if ts <= opts.MinCommitTSExclusive {
			result.ScannedBytes += versionExportSize(key, len(iter.Value()))
			result.NextCursor = s.keys.encodeExportCursor(key, ts, exportCursorTagPrunedKey)
			if finishExportIfLimited(opts, &result) {
				return result, nil
			}
			valid = iter.SeekGE(s.keys.versionEnd(key))
			continue
		}
		cont, err := s.exportPebbleVersion(iter, opts, key, ts, &result, budget)
		if err != nil || !cont {
			return result.stopPage(err)
		}
		valid = iter.Next()
	}
	if err := iter.Error(); err != nil {
		return ExportVersionsResult{}, errors.WithStack(err)
	}
	result.Done = true
	result.NextCursor = nil
	return result, nil
}

func (s *pebbleStore) seekMemComparableExport(iter *pebble.Iterator, pos exportCursorPosition) bool {
	if !pos.hasKey {
		return iter.First()
	}
	if pos.tag == exportCursorTagPrunedKey || pos.tag == exportCursorTagSkippedKey {
		return iter.SeekGE(s.keys.versionEnd(pos.key))
	}
	if !iter.SeekGE(s.keys.point(pos.key, pos.commitTS)) {
		return false
	}
	if ts, exact := s.keys.exactVersion(iter.Key(), pos.key); exact && ts == pos.commitTS {
		return iter.Next()
	}
	return true
}
