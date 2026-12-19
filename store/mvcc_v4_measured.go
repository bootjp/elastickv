package store

import (
	"bytes"
	"weak"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// Only these ranges are exclusively written by indexed V4 control staging.
// Other control writers (including offline preparation) need a fresh scan.
var measuredV4Ranges = [...]string{"migration-v4/", "migration-v4-index/"}

type v4MeasuredUsage struct {
	db            weak.Pointer[pebble.DB]
	records, size int64
}

func measuredV4Range(key []byte) string {
	for _, prefix := range measuredV4Ranges {
		if bytes.HasPrefix(key, []byte(prefix)) {
			return prefix
		}
	}
	return ""
}

func (u *v4MeasuredUsage) add(key, value int) {
	u.records++
	u.size += v4ControlFieldPairBytes + int64(key) + int64(value)
}

// Read the old value from the indexed batch, including earlier replacements
// within this same entry. Aborted entries discard the entire private delta.
func (u *v4MeasuredUsage) replace(sc *raftEntryScope, physical, key, value []byte, remove bool) error {
	if u.db.Value() != sc.db || measuredV4Range(key) == "" {
		return nil
	}
	raw, closer, err := sc.batch.Get(physical)
	switch {
	case err == nil:
		plain, decodeErr := sc.store.decodeRaftControlValue(physical, raw)
		if err := errors.Join(decodeErr, closer.Close()); err != nil {
			return err
		}
		u.records--
		u.size -= v4ControlFieldPairBytes + int64(len(key)) + int64(len(plain))
	case !errors.Is(err, pebble.ErrNotFound):
		return errors.WithStack(err)
	}
	if u.records < 0 || u.size < 0 {
		return ErrInvalidExportBudget
	}
	if !remove {
		u.add(len(key), len(value))
	}
	return nil
}
