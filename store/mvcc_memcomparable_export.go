package store

import (
	"context"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

func (s *pebbleStore) collectMemComparableVersions(ctx context.Context, iter *pebble.Iterator, opts ExportVersionsOptions, pos exportCursorPosition, result ExportVersionsResult) (ExportVersionsResult, error) {
	for valid := s.seekMemComparableExport(iter, pos); valid; {
		if err := ctx.Err(); err != nil {
			return ExportVersionsResult{}, errors.WithStack(err)
		}
		key, ts := s.keys.decode(iter.Key())
		if key == nil {
			return ExportVersionsResult{}, errors.New("invalid MemComparable key in exported MVCC range")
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
		cont, err := s.exportPebbleVersion(iter, opts, key, ts, &result)
		if err != nil || !cont {
			return result, err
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
