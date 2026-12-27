package store

import (
	"context"
	"math"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// RedisFenceCapture reads point evidence from a copied, immutable FSM database.
// It uses the persisted values directly, without repairing the commit watermark
// or synthesizing one from wall time or a different Raft snapshot.
type RedisFenceCapture struct {
	db           *pebble.DB
	keys         pebbleKeyFormat
	cache        *pebble.Cache
	AppliedIndex uint64
	Through      uint64
}

func OpenRedisFenceCapture(dir string) (_ *RedisFenceCapture, err error) {
	keys := pebbleMemComparableKeys
	if err := validatePebbleV2Format(dir); err != nil {
		return nil, err
	}
	options, cache := defaultPebbleOptionsWithCache(false)
	options.Comparer = keys.comparer()
	options.ReadOnly = true
	options.ErrorIfNotExists = true
	db, err := pebble.Open(dir, options)
	if err != nil {
		cache.Unref()
		return nil, errors.WithStack(err)
	}
	capture := &RedisFenceCapture{db: db, cache: cache, keys: keys}
	defer func() {
		if err != nil {
			err = errors.Join(err, capture.Close())
		}
	}()
	capture.AppliedIndex, err = readPebbleUint64(db, keys.meta(metaAppliedIndexBytes))
	if err != nil {
		return nil, err
	}
	capture.Through, err = readPebbleUint64(db, keys.meta(metaLastCommitTSBytes))
	if err != nil {
		return nil, err
	}
	if capture.AppliedIndex == 0 || capture.Through == 0 || capture.Through == math.MaxUint64 {
		return nil, errors.New("capture database has no usable persisted Raft applied index and commit timestamp")
	}
	return capture, nil
}

func (c *RedisFenceCapture) Close() error {
	defer c.cache.Unref()
	return errors.WithStack(c.db.Close())
}

// Version returns the exact latest old-format fence in the capture. A corrupt,
// encrypted (without an offline reader), marked, expired or missing row
// supplies no deletion evidence.
func (c *RedisFenceCapture) Version(ctx context.Context, key []byte) (ts uint64, err error) {
	if len(legacyRedisFenceUserKey(key)) == 0 {
		return 0, nil
	}
	iter, err := c.db.NewIter(&pebble.IterOptions{LowerBound: c.keys.versionStart(key), UpperBound: c.keys.versionEnd(key)})
	if err != nil {
		return 0, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	iter.First()
	version, found, err := c.keys.seekInternalRecordVersion(ctx, iter, key)
	if err != nil || !found || version == 0 || version > c.Through {
		return 0, err
	}
	raw, err := iter.ValueAndErr()
	if err != nil {
		return 0, errors.WithStack(err)
	}
	if !matchesLegacyRedisFenceCapture(raw) {
		return 0, nil
	}
	return version, nil
}

func matchesLegacyRedisFenceCapture(raw []byte) bool {
	value, valid := decodeLegacyRedisFenceValue(raw)
	return valid && value.EncState == encStateCleartext && !value.Tombstone &&
		value.ExpireAt == 0 && len(value.Value) == 0
}
