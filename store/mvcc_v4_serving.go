package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"math"
	"slices"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
	"github.com/cockroachdb/pebble/v2"
)

// GenerationBinding is reconstructed from the participant's applied prepare
// and the exact export selected by the committed catalog decision.
type GenerationBinding struct {
	RouteID, Floor           uint64
	Group                    uint64
	Header                   []byte
	HeaderDigest, SealDigest [sha256.Size]byte
	Capacity                 GenerationCapacity
	Authority                MigrationV4TransferAuthority
}

func (b GenerationBinding) reader(ctx context.Context, st RaftControlMetadataStore) (GenerationReader, error) {
	g, seal, err := b.open(ctx, st)
	if err != nil {
		return GenerationReader{}, err
	}
	owner, err := g.readerOwner()
	if err != nil {
		return GenerationReader{}, err
	}
	r, err := g.readerForOwner(owner)
	if err != nil {
		return GenerationReader{}, err
	}
	if b.RouteID == 0 || b.RouteID != r.routeID || b.Floor != r.floor {
		return GenerationReader{}, ErrMigrationOwnership
	}

	return b.verifyReader(ctx, st, r, owner, seal)
}

func (b GenerationBinding) open(ctx context.Context, st RaftControlMetadataStore) (*MigrationGeneration, *v4.Seal, error) {
	tr, err := OpenMigrationV4Transfer(ctx, st, b.Group, b.Header, MigrationV4PageLimits{}, b.Authority)
	if err != nil {
		return nil, nil, err
	}
	if err := tr.CheckGenerationCapacity(b.Capacity); err != nil {
		return nil, nil, generationReadError(err)
	}
	return tr.loadGeneration(b.HeaderDigest, b.SealDigest)
}

func (b GenerationBinding) verifyReader(ctx context.Context, st RaftControlMetadataStore, r GenerationReader, owner MigrationOwnershipState, seal *v4.Seal) (GenerationReader, error) {
	g := r.generation
	sc, _ := v4IndexedScope(ctx, st).(*raftEntryScope)
	key := generationVerificationKey{header: b.HeaderDigest, seal: b.SealDigest,
		ownerIndex: owner.AppliedIndex, catalogVersion: owner.CatalogVersion, pages: g.pages}
	if sc != nil && !sc.generationChanged && sc.store.generationVerification.contains(sc, key) {
		r.checkRow = true
		return r, nil
	}
	if err := g.transfer.verifyProjectedSeal(seal); err != nil {
		return GenerationReader{}, generationReadError(err)
	}
	if err := g.VerifyRows(); err != nil {
		return GenerationReader{}, err
	}
	if sc != nil && !sc.generationChanged {
		sc.store.generationVerification.remember(sc, key)
	}
	return r, nil
}

// BindApply uses the existing indexed batch, including earlier writes in it.
func (b GenerationBinding) BindApply(ctx context.Context, st RaftControlMetadataStore) (context.Context, error) {
	r, err := b.reader(ctx, st)
	if err != nil {
		return nil, err
	}
	return context.WithValue(ctx, generationContextKey{}, r), nil
}

// GenerationConflictBinding selects the verified history for one OCC key.
type GenerationConflictBinding struct {
	Key []byte
	GenerationBinding
}

type generationConflictKey struct{}

type generationConflictReaders struct {
	scope *raftEntryScope
	keys  map[string]GenerationReader
}

// BindGenerationConflicts resolves every reader before the store enters its
// locked mutation path. Untouched keys retain their ordinary MVCC reader.
func BindGenerationConflicts(ctx context.Context, st RaftControlMetadataStore, bindings []GenerationConflictBinding) (context.Context, error) {
	sc, ok := v4IndexedScope(ctx, st).(*raftEntryScope)
	if !ok || sc.generationSnapshot != nil {
		return nil, ErrRaftControlScopeRequired
	}
	set := generationConflictReaders{scope: sc, keys: make(map[string]GenerationReader, len(bindings))}
	for _, b := range bindings {
		r, err := b.reader(ctx, st)
		if err != nil {
			return nil, err
		}
		set.keys[string(b.Key)] = r
	}
	return context.WithValue(ctx, generationConflictKey{}, set), nil
}

func (s *pebbleStore) conflictGeneration(ctx context.Context, key []byte) (GenerationReader, bool) {
	if set, ok := ctx.Value(generationConflictKey{}).(generationConflictReaders); ok {
		r, found := set.keys[string(key)]
		if found && set.scope != s.raftEntryScopeFrom(ctx) {
			return GenerationReader{}, true
		}
		return r, found
	}
	return s.boundGeneration(ctx)
}

func (sc *raftEntryScope) generationData() pebble.Reader {
	if sc.generationSnapshot != nil {
		return sc.generationSnapshot
	}
	return sc.batch
}

// Pin the ownership ledger and data at the same apply boundary. Keep dbMu
// until close to protect the DB, key format and reclamation state from restore.
func (s *pebbleStore) pinGeneration(ctx context.Context) (*raftEntryScope, error) {
	s.applyMu.Lock()
	defer s.applyMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	s.dbMu.RLock()
	sc, err := s.pinGenerationLocked(ctx)
	if err != nil {
		s.dbMu.RUnlock()
	}
	return sc, err
}

func (s *pebbleStore) pinGenerationLocked(ctx context.Context) (*raftEntryScope, error) {
	if err := s.requireOpenDBLocked(); err != nil {
		return nil, err
	}
	idx, ok, err := s.readAppliedIndexLocked()
	if err != nil {
		return nil, err
	}
	if !ok || idx == 0 {
		return nil, ErrMigrationOwnership
	}
	owners, err := s.migrationServingStateLocked(ctx)
	if err != nil {
		return nil, err
	}
	return &raftEntryScope{
		store: s, db: s.db, appliedIndex: idx,
		generationRevision: s.generationVerification.revision.Load(),
		generationOwners:   owners, generationSnapshot: s.db.NewSnapshot(),
	}, nil
}

func (b GenerationBinding) read(ctx context.Context, st RaftControlMetadataStore, fn func(GenerationReader) error) error {
	return withGenerationSnapshot(ctx, st, func(pinned context.Context) error {
		r, err := b.reader(pinned, st)
		if err != nil {
			return err
		}
		return fn(r)
	})
}

func withGenerationSnapshot(ctx context.Context, st RaftControlMetadataStore, fn func(context.Context) error) error {
	s, ok := st.(*pebbleStore)
	if !ok || s.raftEntryScopeFrom(ctx) != nil {
		return ErrRaftControlScopeRequired
	}
	sc, err := s.pinGeneration(ctx)
	if err != nil {
		return err
	}
	defer s.dbMu.RUnlock()
	defer func() { sc.closed = true; _ = sc.generationSnapshot.Close() }()
	if err := fn(context.WithValue(ctx, raftEntryScopeKey{}, sc)); err != nil {
		return err
	}
	return errors.Join(sc.failed, ctx.Err())
}

func (b GenerationBinding) CommitAt(ctx context.Context, st RaftControlMetadataStore, key []byte, ts uint64) (uint64, bool, error) {
	var stamp uint64
	var exists bool
	err := b.read(ctx, st, func(r GenerationReader) error {
		var err error
		stamp, exists, err = r.commitAt(key, ts)
		return err
	})
	if err != nil {
		return 0, false, err
	}
	return stamp, exists, nil
}

// LatestConflictCommitTS includes both the generation head and the virtual
// Redis fence floor from the same pinned replica view.
func (b GenerationBinding) LatestConflictCommitTS(ctx context.Context, st RaftControlMetadataStore, key []byte) (uint64, bool, error) {
	var stamp uint64
	var exists bool
	err := b.read(ctx, st, func(r GenerationReader) error {
		var err error
		stamp, exists, err = r.latest(key)
		if err != nil || !IsRedisFenceKey(key) {
			return err
		}
		scope, err := r.scope(math.MaxUint64)
		if err != nil {
			return err
		}
		stamp, exists, err = scope.store.redisFenceConflictFloorReader(scope.generationData())(key, stamp, exists)
		return err
	})
	if err != nil {
		return 0, false, err
	}
	return stamp, exists, nil
}

func (b GenerationBinding) GetAt(ctx context.Context, st RaftControlMetadataStore, key []byte, ts uint64) (VersionedValue, error) {
	var record VersionedValue
	err := b.read(ctx, st, func(r GenerationReader) error {
		var err error
		record, err = r.GetAt(key, ts)
		return err
	})
	if err != nil {
		return VersionedValue{}, err
	}
	return record, nil
}

// PointAbsent reports an exact miss from a verified generation reader.
// Failure to open the generation is a read error, even if metadata is missing.
func (b GenerationBinding) PointAbsent(ctx context.Context, st RaftControlMetadataStore, key []byte, ts uint64) (bool, error) {
	var absent bool
	err := b.read(ctx, st, func(reader GenerationReader) error {
		_, err := reader.GetAt(key, ts)
		if errors.Is(err, ErrKeyNotFound) {
			absent = true
			return nil
		}
		return err
	})
	return absent && err == nil, err
}

// GetAtWithLegacyFallback is available only when the caller has verified a
// distinct, ordinary legacy route on this same store. The generation and
// possible legacy head are read from the same pinned snapshot. A legacy
// admission error only affects the read if it needs the legacy head.
func (b GenerationBinding) GetAtWithLegacyFallback(ctx context.Context, st RaftControlMetadataStore, key []byte, ts uint64, legacyErr error) (VersionedValue, error) {
	var record VersionedValue
	err := b.read(ctx, st, func(r GenerationReader) error {
		var err error
		record, err = r.getAtWithLegacyFallback(key, ts, legacyErr)
		return err
	})
	if err != nil {
		return VersionedValue{}, err
	}
	return record, nil
}

func (b GenerationBinding) ScanAt(ctx context.Context, st RaftControlMetadataStore, start, end []byte, limit int, ts uint64, reverse bool) ([]*KVPair, error) {
	var rows []*KVPair
	err := b.read(ctx, st, func(r GenerationReader) error {
		var err error
		rows, err = r.ScanAt(start, end, limit, ts, reverse)
		return err
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// GenerationScanRange pairs a verified bracket with its physical scan window.
type GenerationScanRange struct {
	Binding    GenerationBinding
	Start, End []byte
}

// ScanGenerationRanges reads overlapping brackets against the same ownership
// and data snapshot. Each bracket contributes at most limit visible rows.
func ScanGenerationRanges(ctx context.Context, st RaftControlMetadataStore, ranges []GenerationScanRange, limit int, ts uint64, reverse bool) ([]*KVPair, error) {
	if limit <= 0 {
		return nil, nil
	}
	ranges = slices.Clone(ranges)
	slices.SortStableFunc(ranges, func(a, b GenerationScanRange) int {
		return compareGenerationScanRanges(a, b, reverse)
	})
	var out []*KVPair
	err := withGenerationSnapshot(ctx, st, func(pinned context.Context) error {
		for _, interval := range ranges {
			if len(out) == limit && generationScanRangePastResult(interval, out[len(out)-1].Key, reverse) {
				break
			}
			reader, err := interval.Binding.reader(pinned, st)
			if err != nil {
				return err
			}
			rows, err := reader.ScanAt(interval.Start, interval.End, limit, ts, reverse)
			if err != nil {
				return err
			}
			out = append(out, rows...)
			sortGenerationScanRows(out, reverse)
			out = slices.CompactFunc(out, func(a, b *KVPair) bool { return bytes.Equal(a.Key, b.Key) })
			out = out[:min(len(out), limit)]
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func compareGenerationScanRanges(a, b GenerationScanRange, reverse bool) int {
	if !reverse {
		return bytes.Compare(a.Start, b.Start)
	}
	if len(a.End) == 0 || len(b.End) == 0 {
		return len(a.End) - len(b.End)
	}
	return bytes.Compare(b.End, a.End)
}

func generationScanRangePastResult(interval GenerationScanRange, last []byte, reverse bool) bool {
	if reverse {
		return len(interval.End) > 0 && bytes.Compare(interval.End, last) <= 0
	}
	return bytes.Compare(interval.Start, last) > 0
}

func sortGenerationScanRows(rows []*KVPair, reverse bool) {
	slices.SortStableFunc(rows, func(a, b *KVPair) int {
		if reverse {
			return bytes.Compare(b.Key, a.Key)
		}
		return bytes.Compare(a.Key, b.Key)
	})
}
