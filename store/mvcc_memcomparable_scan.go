package store

import (
	"context"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

type mvccV2Scan struct {
	start, end        []byte
	limit, workLimit  int
	readTS            uint64
	reverse, keysOnly bool
}

func (s *pebbleStore) scanMemComparable(ctx context.Context, reader pebble.Reader, scan mvccV2Scan) ([]*KVPair, bool, error) {
	if pastScanEnd(scan.start, scan.end) {
		return []*KVPair{}, false, nil
	}
	lower := s.keys.versionStart(scan.start)
	upper := []byte{mvccV2Version + 1}
	if scan.end != nil {
		upper = s.keys.versionStart(scan.end)
	}
	iter, err := reader.NewIter(&pebble.IterOptions{LowerBound: lower, UpperBound: upper})
	if err != nil {
		return nil, false, errors.WithStack(err)
	}
	defer iter.Close()
	return s.scanMemComparableRows(ctx, iter, scan)
}

func (s *pebbleStore) scanMemComparableRows(ctx context.Context, iter *pebble.Iterator, scan mvccV2Scan) ([]*KVPair, bool, error) {
	rows := make([]*KVPair, 0, boundedScanResultCapacity(scan.limit))
	first, _ := scanIteration(iter, scan.reverse)
	for visited, valid := 0, first(); valid && len(rows) < scan.limit; visited++ {
		if err := ctx.Err(); err != nil {
			return nil, false, errors.WithStack(err)
		}
		if scan.workLimit != 0 && visited >= scan.workLimit {
			return rows, true, nil
		}
		key, ts := s.keys.decode(iter.Key())
		if key == nil {
			return nil, false, errors.New("invalid MemComparable key in MVCC range")
		}
		row, err := s.memComparableVisibleRow(iter, key, ts, scan)
		if err != nil {
			return nil, false, err
		}
		if row != nil {
			rows = append(rows, row)
		}
		if scan.reverse {
			valid = iter.SeekLT(s.keys.versionStart(key))
		} else {
			valid = iter.SeekGE(s.keys.versionEnd(key))
		}
	}
	return rows, false, errors.WithStack(iter.Error())
}

func (s *pebbleStore) memComparableVisibleRow(iter *pebble.Iterator, key []byte, ts uint64, scan mvccV2Scan) (*KVPair, error) {
	// Reverse iteration initially lands on the oldest version. In either
	// direction use the same view, including earlier writes in a Raft batch.
	if scan.reverse || ts > scan.readTS {
		if !iter.SeekGE(s.keys.point(key, scan.readTS)) {
			return nil, errors.WithStack(iter.Error())
		}
		if _, exact := s.keys.exactVersion(iter.Key(), key); !exact {
			return nil, nil
		}
	}
	if scan.keysOnly {
		live, err := s.foundValueVisible(iter, scan.readTS)
		if err != nil || !live {
			return nil, err
		}
		return &KVPair{Key: key}, nil
	}
	return s.processFoundValue(iter, key, scan.readTS)
}
