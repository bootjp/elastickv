package store

import (
	"context"
	"crypto/sha256"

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

func (b GenerationBinding) open(ctx context.Context, st RaftControlMetadataStore) (*MigrationGeneration, error) {
	tr, err := OpenMigrationV4Transfer(ctx, st, b.Group, b.Header, MigrationV4PageLimits{}, b.Authority)
	if err != nil {
		return nil, err
	}
	if err := tr.CheckGenerationCapacity(b.Capacity); err != nil {
		return nil, generationReadError(err)
	}
	return tr.OpenGeneration(b.HeaderDigest, b.SealDigest)
}

// BindApply uses the existing indexed batch, including earlier writes in it.
func (b GenerationBinding) BindApply(ctx context.Context, st RaftControlMetadataStore) (context.Context, error) {
	g, err := b.open(ctx, st)
	if err != nil {
		return nil, err
	}
	r, err := b.reader(g)
	if err != nil {
		return nil, err
	}
	return context.WithValue(ctx, generationContextKey{}, r), nil
}

func (b GenerationBinding) reader(g *MigrationGeneration) (GenerationReader, error) {
	r, err := g.Reader()
	if err != nil {
		return GenerationReader{}, err
	}
	if b.RouteID == 0 || b.RouteID != r.routeID || b.Floor != r.floor {
		return GenerationReader{}, ErrMigrationOwnership
	}
	return r, nil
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
	idx, ok, err := s.LastAppliedIndex()
	if err != nil {
		return nil, err
	}
	if !ok || idx == 0 {
		return nil, ErrMigrationOwnership
	}
	sc := &raftEntryScope{store: s, appliedIndex: idx}
	sc.generationOwners, err = s.MigrationServingState(context.WithValue(ctx, raftEntryScopeKey{}, sc))
	if err != nil {
		return nil, err
	}
	s.dbMu.RLock()
	if err := s.requireOpenDBLocked(); err != nil {
		s.dbMu.RUnlock()
		return nil, err
	}
	sc.db = s.db
	sc.generationSnapshot = s.db.NewSnapshot()
	return sc, nil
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
	g, err := b.open(context.WithValue(ctx, raftEntryScopeKey{}, sc), s)
	if err != nil {
		return err
	}
	r, err := b.reader(g)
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
