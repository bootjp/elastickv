package store

import (
	"bytes"
	"context"
	"crypto/sha256"

	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

// MigrationV4Transfer operates on private bracket data within one indexed
// apply callback. The caller must propagate errors from that callback.
type MigrationV4Transfer struct {
	job       *v4Staging
	ctx       context.Context
	st        RaftControlMetadataStore
	authority MigrationV4TransferAuthority
}

// MigrationV4TransferAuthority resolves replicated evidence at the indexed cut.
type MigrationV4TransferAuthority struct {
	Codec              v4.Codec
	Projection         *MigrationV4BracketProjection
	VerifyHeader       func(*v4.AuthenticatedHeader) error
	PageProfile        func(context.Context, [sha256.Size]byte) (MigrationV4PageLimits, error)
	SourcePageEvidence v4SourcePageEvidence
}

// OpenMigrationV4Transfer binds the transfer to the current indexed apply scope.
// The legacy local limits argument has no effect on the authenticated profile.
func OpenMigrationV4Transfer(ctx context.Context, st RaftControlMetadataStore, localGroup uint64, raw []byte, _ MigrationV4PageLimits, authority MigrationV4TransferAuthority) (*MigrationV4Transfer, error) {
	if !v4IndexedScope(ctx, st).active() {
		return nil, ErrRaftControlScopeRequired
	}
	job, err := openV4TransferStaging(authority.Codec, raw, authority.VerifyHeader, authority.Projection)
	if err != nil {
		return nil, err
	}
	t := &MigrationV4Transfer{job: job, ctx: ctx, st: st, authority: authority}
	if localGroup != job.identity.TargetGroupID {
		return nil, ErrMigrationOwnership
	}
	return t, nil
}

func openV4TransferStaging(codec v4.Codec, raw []byte, verify func(*v4.AuthenticatedHeader) error, local *MigrationV4BracketProjection) (*v4Staging, error) {
	if codec == nil {
		return nil, ErrMigrationOwnership
	}
	if err := validateValueSize(raw); err != nil {
		return nil, err
	}
	var auth v4.AuthenticatedHeader
	if err := codec.DecodeAuthenticatedHeader(raw, &auth); err != nil {
		return nil, errors.Wrap(err, "decode authenticated header")
	}
	if verify == nil {
		return nil, ErrMigrationOwnership
	}
	if err := verify(auth.Clone()); err != nil {
		return nil, errors.Wrap(err, "verify v4 header")
	}
	p, err := newV4Projection(codec, auth.Header, local)
	if err != nil {
		return nil, err
	}
	return &v4Staging{p, v4JobKey(auth.Header), bytes.Clone(raw), auth.Header}, nil
}

func (t *MigrationV4Transfer) StagePage(raw []byte, digest [sha256.Size]byte) (*v4.PageAck, error) {
	if !v4IndexedScope(t.ctx, t.st).active() {
		return nil, ErrRaftControlScopeRequired
	}
	return t.stageProjectedPage(raw, digest)
}

func (t *MigrationV4Transfer) StageSeal(raw []byte) error {
	if !v4IndexedScope(t.ctx, t.st).active() {
		return ErrRaftControlScopeRequired
	}
	return t.stageProjectedSeal(raw)
}

// ReadV4TargetSeal resolves a persisted sealed bracket. The caller must
// establish the target participant's applied barrier before using it.
func ReadV4TargetSeal(ctx context.Context, st RaftControlMetadataStore, job, bracket uint64) ([]byte, error) {
	key := v4JobKey(&v4.JobHeader{JobID: job, BracketID: bracket})
	return readV4Metadata(ctx, st, v4MetadataKey(key, 's', 0))
}

// VerifyV4StoredTargetPage compares a replay with the originally staged
// canonical bytes and source digest without modifying a newer applied state.
func VerifyV4StoredTargetPage(ctx context.Context, st RaftControlMetadataStore, job, bracket, sequence uint64,
	raw []byte, digest [sha256.Size]byte,
) error {
	key := v4JobKey(&v4.JobHeader{JobID: job, BracketID: bracket})
	stored, err := readV4Metadata(ctx, st, v4MetadataKey(key, 'p', sequence))
	if errors.Is(err, ErrKeyNotFound) {
		return ErrMigrationOwnership
	}
	if err != nil {
		return err
	}
	if len(stored) < sha256.Size || !bytes.Equal(stored[:sha256.Size], digest[:]) || !bytes.Equal(stored[sha256.Size:], raw) {
		return ErrMigrationOwnership
	}
	return nil
}

// An indexed V4 entry belongs to exactly one backend. The zero value
// represents a missing or inactive entry.
type v4IndexedEntry struct {
	memory *memoryRaftEntry
	pebble *raftEntryScope
}

func (e v4IndexedEntry) active() bool { return e.memory != nil || e.pebble != nil }

func v4IndexedScope(ctx context.Context, st RaftControlMetadataStore) v4IndexedEntry {
	switch owner := st.(type) {
	case *mvccStore:
		if sc := owner.memoryEntryScope(ctx); sc.activeV4Scope() {
			return v4IndexedEntry{memory: sc}
		}
	case *pebbleStore:
		if sc := owner.raftEntryScopeFrom(ctx); sc.activeV4Scope() {
			return v4IndexedEntry{pebble: sc}
		}
	}
	return v4IndexedEntry{}
}

func (sc *memoryRaftEntry) activeV4Scope() bool {
	return sc != nil && !sc.closed && sc.failed == nil && sc.index != 0 && !sc.controlOnly
}

func (sc *raftEntryScope) activeV4Scope() bool {
	return sc != nil && !sc.closed && sc.failed == nil && sc.appliedIndex != 0 && !sc.controlOnly
}
