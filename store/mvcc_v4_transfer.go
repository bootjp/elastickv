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
	if v4IndexedScope(ctx, st) == nil {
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
	if v4IndexedScope(t.ctx, t.st) == nil {
		return nil, ErrRaftControlScopeRequired
	}
	return t.stageProjectedPage(raw, digest)
}

func (t *MigrationV4Transfer) StageSeal(raw []byte) error {
	if v4IndexedScope(t.ctx, t.st) == nil {
		return ErrRaftControlScopeRequired
	}
	return t.stageProjectedSeal(raw)
}

func v4IndexedScope(ctx context.Context, st RaftControlMetadataStore) any {
	switch owner := st.(type) {
	case *mvccStore:
		sc := owner.memoryEntryScope(ctx)
		if sc.activeV4Scope() {
			return sc
		}
	case *pebbleStore:
		sc := owner.raftEntryScopeFrom(ctx)
		if sc.activeV4Scope() {
			return sc
		}
	}
	return nil
}

func (sc *memoryRaftEntry) activeV4Scope() bool {
	return sc != nil && !sc.closed && sc.failed == nil && sc.index != 0 && !sc.controlOnly
}

func (sc *raftEntryScope) activeV4Scope() bool {
	return sc != nil && !sc.closed && sc.failed == nil && sc.appliedIndex != 0 && !sc.controlOnly
}
