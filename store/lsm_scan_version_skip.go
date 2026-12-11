package store

import (
	"bytes"
	"context"
	"math"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/sstable"
)

const scanKeyLengthsProperty = "elastickv.mvcc.point-key-lengths.v1"
const scanVersionSkipThreshold = 64
const scanVersionProbeLimit = 128

type scanKeyLengthMapper struct{}

func (scanKeyLengthMapper) MapPointKey(key sstable.InternalKey, _ []byte) (sstable.BlockInterval, error) {
	n := uint64(len(key.UserKey))
	return sstable.BlockInterval{Lower: n, Upper: n + 1}, nil
}

func (scanKeyLengthMapper) MapRangeKeys(sstable.Span) (sstable.BlockInterval, error) {
	return sstable.BlockInterval{}, nil
}

func newScanKeyLengthCollector() pebble.BlockPropertyCollector {
	return sstable.NewBlockIntervalCollector(scanKeyLengthsProperty, scanKeyLengthMapper{}, nil)
}

type scanOtherKeyLengths struct {
	shorter, longer sstable.BlockIntervalFilter
}

func (f *scanOtherKeyLengths) Name() string { return scanKeyLengthsProperty }

func (f *scanOtherKeyLengths) Intersects(prop []byte) (bool, error) {
	keep, err := f.shorter.Intersects(prop)
	if err != nil || keep {
		return keep, errors.WithStack(err)
	}
	keep, err = f.longer.Intersects(prop)
	return keep, errors.WithStack(err)
}

func (*scanOtherKeyLengths) SyntheticSuffixIntersects([]byte, []byte) (bool, error) {
	return true, nil // Replacing a suffix can change the recorded lengths.
}

// skipResolvedVersions advances the primary iterator after the visible version
// of the repeated key has already been accounted for. Between the first and
// last possible encoding of that key, only other lengths can encode a different
// logical key. Use the filter only inside this physical interval.
func (p *pebbleScanPage) skipResolvedVersions(ctx context.Context, iter *pebble.Iterator, start, end []byte) (valid, skipped bool, err error) {
	key, _ := decodeKeyView(p.previous)
	lower, upper, resume := p.versionProbeBounds(key, iter.Key(), start, end)
	if bytes.Compare(lower, upper) < 0 {
		other, complete, err := probeOtherScanKey(ctx, iter, lower, upper, uint64(len(key))+timestampSize, p.reverse)
		if err != nil || !complete {
			return false, false, err
		}
		if other != nil {
			resume = other
			if p.reverse {
				resume = append(resume, 0) // SeekLT includes other itself.
			}
		}
	}
	if p.reverse {
		return iter.SeekLT(resume), true, nil
	}
	return iter.SeekGE(resume), true, nil
}

func (p *pebbleScanPage) versionProbeBounds(key, current, start, end []byte) (lower, upper, resume []byte) {
	lower = encodeKey(key, math.MaxUint64)
	upper = append(encodeKey(key, 0), 0) // Include key@0 in the probe interval.
	resume = upper
	if p.reverse {
		resume = lower
		upper = bytes.Clone(current)
	} else {
		lower = append(bytes.Clone(current), 0)
	}
	if bytes.Compare(start, lower) > 0 {
		lower = start
	}
	if end != nil && bytes.Compare(end, upper) < 0 {
		upper = end
	}
	return lower, upper, resume
}

func probeOtherScanKey(ctx context.Context, iter *pebble.Iterator, lower, upper []byte, length uint64, reverse bool) ([]byte, bool, error) {
	var filter scanOtherKeyLengths
	filter.shorter.Init(scanKeyLengthsProperty, 0, length, nil)
	filter.longer.Init(scanKeyLengthsProperty, length+1, math.MaxUint64, nil)
	filters := [2]pebble.BlockPropertyFilter{&filter}
	// The seek must be safe for the primary iterator's sequence number even
	// when compaction changes which versions a newly opened iterator can see.
	probe, err := iter.CloneWithContext(ctx, pebble.CloneOptions{IterOptions: &pebble.IterOptions{
		LowerBound: lower, UpperBound: upper, PointKeyFilters: filters[:1],
	}})
	if err != nil {
		return nil, false, errors.WithStack(err)
	}
	defer probe.Close()
	first, step := scanIteration(probe, reverse)
	for examined, valid := 0, first(); valid; examined, valid = examined+1, step() {
		if err := ctx.Err(); err != nil {
			return nil, false, errors.WithStack(err)
		}
		if raw := probe.Key(); uint64(len(raw)) != length {
			return bytes.Clone(raw), true, nil
		}
		if examined+1 == scanVersionProbeLimit {
			return nil, false, nil
		}
	}
	return nil, true, errors.WithStack(probe.Error())
}
