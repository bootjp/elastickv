package store

import (
	"context"
	"crypto/sha256"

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
	r, err := b.reader(context.WithValue(ctx, raftEntryScopeKey{}, sc), s)
	if err != nil {
		return err
	}
	if err := fn(r); err != nil {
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
