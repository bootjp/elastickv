package distribution

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"

	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

var ErrMigrationAborted = errors.New("V4 migration was aborted by the catalog")

type MigrationAbort struct {
	Cut     MigrationCut
	Version uint64
}

// MarshalBinary matches the bounded catalog ABORT receipt format.
func (a MigrationAbort) MarshalBinary() ([]byte, error) {
	if a.Version <= a.Cut.Version {
		return nil, ErrMigrationDecision
	}
	reservation, err := a.Cut.reservation()
	if err != nil {
		return nil, err
	}
	return append(binary.BigEndian.AppendUint64(nil, a.Version), reservation...), nil
}

const catalogV4AbortPrefix = catalogMetaPrefix + "v4/abort/"

func migrationAbortKey(id uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte(catalogV4AbortPrefix), id)
}

// MigrationAbortAt is a terminal decision. Callers must read it at a
// catalog applied barrier before releasing either participant's guards.
func (s *CatalogStore) MigrationAbortAt(ctx context.Context, id, ts uint64) (MigrationAbort, bool, error) {
	if id == 0 || ts == 0 {
		return MigrationAbort{}, false, ErrMigrationDecision
	}
	raw, err := s.store.GetAt(ctx, migrationAbortKey(id), ts)
	if errors.Is(err, store.ErrKeyNotFound) {
		return MigrationAbort{}, false, nil
	}
	if err != nil || len(raw) <= 8 {
		return MigrationAbort{}, false, errors.Join(ErrMigrationDecision, err)
	}
	v := binary.BigEndian.Uint64(raw)
	cut, err := decodeReservation(id, raw[8:])
	if err != nil || v <= cut.Version {
		return MigrationAbort{}, false, errors.Join(ErrMigrationDecision, err)
	}
	if err := s.checkReservation(ctx, cut, ts); err != nil {
		return MigrationAbort{}, false, err
	}
	return MigrationAbort{Cut: cut, Version: v}, true, nil
}

// ScanMigrationAbortsAt reads one bounded page of explicit decisions in job
// order. Its cursor is the last observed job ID and can be reset on restart.
func (s *CatalogStore) ScanMigrationAbortsAt(ctx context.Context, ts, after uint64) ([]MigrationAbort, error) {
	rows, err := s.scanV4TerminalRows(ctx, catalogV4AbortPrefix, ts, after)
	if err != nil {
		return nil, err
	}
	out := make([]MigrationAbort, 0, len(rows))
	for _, row := range rows {
		abort, found, err := s.MigrationAbortAt(ctx, binary.BigEndian.Uint64(row.Key[len(catalogV4AbortPrefix):]), ts)
		if err != nil || !found {
			return nil, errors.Join(ErrMigrationDecision, err)
		}
		out = append(out, abort)
	}
	return out, nil
}

func (s *CatalogStore) scanV4TerminalRows(ctx context.Context, prefix string, ts, after uint64) ([]*store.KVPair, error) {
	if ts == 0 {
		return nil, ErrMigrationDecision
	}
	if after == math.MaxUint64 {
		return nil, nil
	}
	const pageSize = 8
	keyPrefix := []byte(prefix)
	start := binary.BigEndian.AppendUint64(bytes.Clone(keyPrefix), after+1)
	rows, err := s.store.ScanAt(ctx, start, prefixScanEnd(keyPrefix), pageSize, ts)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	for _, row := range rows {
		if len(row.Key) != len(keyPrefix)+binary.Size(uint64(0)) || !bytes.HasPrefix(row.Key, keyPrefix) {
			return nil, ErrMigrationDecision
		}
	}
	return rows, nil
}

// BuildMigrationAbortAt restores the original owner and records ABORT in
// the same catalog CAS. An already committed migration cannot be aborted.
func (s *CatalogStore) BuildMigrationAbortAt(ctx context.Context, ts uint64, c MigrationCut) ([]*store.KVPairMutation, error) {
	if !s.AllowsRouteDescriptorV2Writes() {
		return nil, ErrMigrationDecision
	}
	v, err := s.abortBase(ctx, ts, c)
	if err != nil {
		return nil, err
	}
	reservation, err := c.reservation()
	if err != nil {
		return nil, err
	}
	restored := CloneRouteDescriptor(c.Source)
	restored.State = RouteStateActive
	ops, err := s.migrationRouteBatch(ctx, ts, v, c.Source, restored)
	if err != nil {
		return nil, err
	}
	raw := append(binary.BigEndian.AppendUint64(nil, v+1), reservation...)
	return append(ops, &store.KVPairMutation{Op: store.OpTypePut, Key: migrationAbortKey(c.JobID), Value: raw}), nil
}

func (s *CatalogStore) abortBase(ctx context.Context, ts uint64, c MigrationCut) (uint64, error) {
	if err := s.checkMigrationUndecided(ctx, ts, c.JobID); err != nil {
		return 0, err
	}
	if err := s.checkReservation(ctx, c, ts); err != nil {
		return 0, err
	}
	if err := s.sameRouteWrite(ctx, ts, c.Source, reservationKey(c.JobID)); err != nil {
		return 0, err
	}
	v, err := s.versionAt(ctx, ts)
	if err != nil || v < c.Version || v == math.MaxUint64 {
		return 0, errors.Join(ErrMigrationDecision, err)
	}
	return v, nil
}

func (s *CatalogStore) checkMigrationUndecided(ctx context.Context, ts, job uint64) error {
	if _, found, err := s.MigrationDecisionAt(ctx, job, ts); err != nil || found {
		return errors.Join(ErrMigrationDecision, err)
	}
	if _, found, err := s.MigrationAbortAt(ctx, job, ts); err != nil || found {
		return errors.Join(ErrMigrationDecision, err)
	}
	return nil
}
