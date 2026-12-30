package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math"

	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// Verification runs on an opened database or a private restore candidate.
// The live indexed admission path only reads fixed-size budget records.
func (s *pebbleStore) verifyV4IsolatedCapacity(ctx context.Context) error {
	if err := s.verifyV4GenerationQuota(ctx); err != nil {
		return err
	}
	return s.verifyV4ControlCapacity(ctx)
}

func (s *pebbleStore) verifyV4ControlCapacity(ctx context.Context) error {
	expected, found, err := readV4IsolatedBudget(ctx, s)
	if err != nil {
		return err
	}
	if !found {
		return s.rejectV4ControlsWithoutLedger(ctx)
	}
	return verifyV4ControlCapacityRecords(expected, s.measureV4CapacityRange, func(key []byte) ([]byte, error) {
		return readV4Metadata(ctx, s, key)
	})
}

type v4CapacityScan func(string, *v4ControlBudget, func([]byte, []byte) error) error

func verifyV4ControlCapacityRecords(expected v4ControlBudget, scan v4CapacityScan, read func([]byte) ([]byte, error)) error {
	actual := newV4ControlBudget()
	actual.add(len(v4IsolatedBudgetKey), v4ControlBudgetBytes)
	usage, err := measureV4RestoredUsage(scan, &actual)
	if err != nil {
		return err
	}
	if err := measureV4AllowanceRecords(scan, read, &actual); err != nil {
		return err
	}
	credits := v4RestoredCredits{read: read, budget: &actual, used: usage.used, source: usage.source}
	if err := scan(v4JobBudgetPrefix, &actual, credits.measure); err != nil {
		return err
	}
	if len(credits.source) != 0 {
		return errV4StoredCapacity
	}
	if len(credits.brackets) != 0 || actual.records != expected.records || actual.remainingBytes != expected.remainingBytes {
		return errors.Wrap(ErrInvalidExportBudget, "isolated V4 usage disagrees with persisted capacity")
	}
	return nil
}

func measureV4RestoredUsage(scan v4CapacityScan, actual *v4ControlBudget) (v4RestoredUsage, error) {
	usage := v4RestoredUsage{
		used:   make(map[v4AllowanceAddress]V4ControlCapacity),
		dirs:   make(map[[sha256.Size]byte]v4AllowanceAddress),
		source: make(map[v4AllowanceAddress]bool),
	}
	if err := scan(v4BracketPrefix, actual, usage.measureRecord); err != nil {
		return usage, err
	}
	if err := scan(v4PageIndexPrefix, actual, usage.measureDirectory); err != nil {
		return usage, err
	}
	actual.records -= usage.abortReserved.Records
	actual.remainingBytes -= usage.abortReserved.Bytes
	return usage, actual.err()
}

var v4OrphanCapacityPrefixes = [...]string{v4SourcePreparationPrefix, v4TargetPreparationPrefix, v4JobAllowancePrefix, v4SourceExportPrefix, v4AbortReservePrefix}

func (s *pebbleStore) rejectV4ControlsWithoutLedger(ctx context.Context) error {
	for _, prefix := range v4OrphanCapacityPrefixes {
		if err := rejectV4OrphanCapacity(ctx, s, []byte(prefix)); err != nil {
			return err
		}
	}
	return nil
}

func measureV4AllowanceRecords(scan v4CapacityScan, read func([]byte) ([]byte, error), budget *v4ControlBudget) error {
	return scan(v4JobAllowancePrefix, budget, func(key, _ []byte) error {
		if len(key) != v4SequenceBytes {
			return errV4StoredCapacity
		}
		body, err := read(v4JobBudgetKey(binary.BigEndian.Uint64(key), 0))
		if errors.Is(err, ErrKeyNotFound) {
			return errV4StoredCapacity
		}
		if err != nil {
			return err
		}
		_, err = decodeV4JobCapacity(body, 0)
		return err
	})
}

func (s *pebbleStore) measureV4CapacityRange(namespace string, budget *v4ControlBudget, visit func([]byte, []byte) error) (err error) {
	prefix := s.keys.meta([]byte(RaftControlMetadataPrefix + namespace))
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: PrefixScanEnd(prefix)})
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	for ok := it.First(); ok; ok = it.Next() {
		value, err := s.readCapacityMeasureValue(it)
		if err != nil {
			return err
		}
		tail := it.Key()[len(prefix):]
		budget.add(len(namespace)+len(tail), len(value))
		if visit != nil {
			if err := visit(tail, value); err != nil {
				return err
			}
		}
		if err := budget.err(); err != nil {
			return err
		}
	}
	return errors.WithStack(it.Error())
}

func (s *pebbleStore) readCapacityMeasureValue(it *pebble.Iterator) ([]byte, error) {
	value, err := it.ValueAndErr()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return s.decodeRaftControlValue(it.Key(), value)
}

type v4RestoredCredits struct {
	read     func([]byte) ([]byte, error)
	budget   *v4ControlBudget
	job      uint64
	digest   [sha256.Size]byte
	brackets []V4BracketCapacity
	used     map[v4AllowanceAddress]V4ControlCapacity
	source   map[v4AllowanceAddress]bool
	legacy   bool
}

func (r *v4RestoredCredits) measure(key, value []byte) error {
	if len(key) != 2*v4SequenceBytes || len(value) != v4JobBudgetSize {
		return errV4StoredCapacity
	}
	job := binary.BigEndian.Uint64(key)
	bracket := binary.BigEndian.Uint64(key[v4SequenceBytes:])
	balance := decodeV4Allowance(value[sha256.Size:])
	pages := binary.BigEndian.Uint64(value[sha256.Size+2*v4SequenceBytes:])
	v2 := pages&v4JobCapacityV2 != 0
	pages &^= v4JobCapacityV2
	want, err := r.allowance(job, bracket, value[:sha256.Size], v2)
	if err != nil {
		return err
	}
	if !bytes.Equal(r.digest[:], value[:sha256.Size]) || !balance.valid() || (bracket == 0) != (pages == 0) {
		return errV4StoredCapacity
	}
	if err := r.checkV4SourceUsage(v4AllowanceAddress{job, bracket}); err != nil {
		return err
	}
	if !r.legacy {
		used := r.used[v4AllowanceAddress{job, bracket}]
		if !matchesV4RestoredAllowance(want, pages, balance, used) {
			return errV4StoredCapacity
		}
	}
	r.budget.records -= balance.Records
	r.budget.remainingBytes -= balance.Bytes
	return r.budget.err()
}

func (r *v4RestoredCredits) checkV4SourceUsage(address v4AllowanceAddress) error {
	if opening, exists := r.source[address]; exists {
		if r.legacy || !opening {
			return errV4StoredCapacity
		}
		delete(r.source, address)
	}
	return nil
}

func matchesV4RestoredAllowance(want V4BracketCapacity, pages uint64, balance, used V4ControlCapacity) bool {
	return pages == want.MaxPages && balance.Records+used.Records == want.Control.Records &&
		balance.Bytes+used.Bytes == want.Control.Bytes
}

func (r *v4RestoredCredits) allowance(job, bracket uint64, digest []byte, v2 bool) (V4BracketCapacity, error) {
	if bracket == 0 {
		return r.start(job, digest, v2)
	}
	if r.legacy && !v2 && job == r.job {
		return V4BracketCapacity{}, nil
	}
	if !v2 || job != r.job || len(r.brackets) == 0 || r.brackets[0].Bracket != bracket {
		return V4BracketCapacity{}, errV4StoredCapacity
	}
	want := r.brackets[0]
	r.brackets = r.brackets[1:]
	return want, nil
}

func (r *v4RestoredCredits) start(job uint64, digest []byte, v2 bool) (V4BracketCapacity, error) {
	if job <= r.job || len(r.brackets) != 0 {
		return V4BracketCapacity{}, errV4StoredCapacity
	}
	raw, err := r.read(v4JobAllowanceKey(job))
	if errors.Is(err, ErrKeyNotFound) {
		// The first isolated ledger format had no independent allowance
		// record. Preserve aggregate verification for those jobs.
		if v2 || bytes.Equal(digest, make([]byte, sha256.Size)) {
			return V4BracketCapacity{}, errV4StoredCapacity
		}
		r.job, r.legacy = job, true
		copy(r.digest[:], digest)
		return V4BracketCapacity{}, nil
	}
	if err != nil {
		return V4BracketCapacity{}, err
	}
	if !v2 {
		return V4BracketCapacity{}, errV4StoredCapacity
	}
	terminal, brackets, err := decodeV4JobAllowances(raw)
	if err != nil {
		return V4BracketCapacity{}, err
	}
	r.job, r.digest, r.brackets, r.legacy = job, sha256.Sum256(raw), brackets, false
	return V4BracketCapacity{Control: terminal}, nil
}

func decodeV4JobAllowances(raw []byte) (V4ControlCapacity, []V4BracketCapacity, error) {
	const head = sha256.Size + 2*v4SequenceBytes
	const bracketSize = 4 * v4SequenceBytes
	if len(raw) < head+bracketSize || len(raw) > head+v4MaxReservedBrackets*bracketSize || (len(raw)-head)%bracketSize != 0 {
		return V4ControlCapacity{}, nil, errV4StoredCapacity
	}
	terminal := decodeV4Allowance(raw[sha256.Size:head])
	var brackets []V4BracketCapacity
	for raw := raw[head:]; len(raw) != 0; raw = raw[bracketSize:] {
		brackets = append(brackets, V4BracketCapacity{
			Bracket: binary.BigEndian.Uint64(raw), MaxPages: binary.BigEndian.Uint64(raw[v4SequenceBytes:]),
			Control: decodeV4Allowance(raw[2*v4SequenceBytes:]),
		})
	}
	if !validV4JobAllowances(brackets, terminal) {
		return V4ControlCapacity{}, nil, errV4StoredCapacity
	}
	return terminal, brackets, nil
}

func decodeV4Allowance(raw []byte) V4ControlCapacity {
	records, size := binary.BigEndian.Uint64(raw), binary.BigEndian.Uint64(raw[v4SequenceBytes:])
	if records > math.MaxInt64 || size > math.MaxInt64 {
		return V4ControlCapacity{-1, -1}
	}
	return V4ControlCapacity{Records: int64(records), Bytes: int64(size)}
}
