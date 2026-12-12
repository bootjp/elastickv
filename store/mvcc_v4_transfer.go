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
	limits    MigrationV4PageLimits
	source    v4ProjectionSource
	authority MigrationV4TransferAuthority
}

// MigrationV4SourceSelection identifies the authoritative view for the entire
// bracket and held interval. Select either ordinary MVCC or an imported header.
type MigrationV4SourceSelection struct {
	OrdinaryMVCC   bool
	ImportedHeader *v4.JobHeader
	// ImportedProjection binds the previous selector when reading an ordinary
	// bracket from a sealed generation.
	ImportedProjection *MigrationV4BracketProjection
}

// MigrationV4TransferAuthority is supplied by trusted apply code. VerifyHeader
// checks the local role, descriptor, generation, holds and cut. ResolveSource
// pins the current source view, including the exact original header of any
// selected imported generation. It may select a private generation only when
// that generation covers the entire cut, including any intervening writes.
// PageProfile returns the authenticated pagination profile for the canonical
// header digest. SourcePageEvidence verifies source evidence independently of
// staging input, bound to the header digest, sequence and exact profile.
// Both callbacks must use evidence available during deterministic apply.
// A retry seeks the last emitted key and timestamp in the durable held history.
// If unrelated rows exhaust the fixed scan budget before the canonical boundary,
// export and seal fail closed. Continuing such a job requires a durable
// route-scoped index or equivalent evidence for that header and profile.
type MigrationV4TransferAuthority struct {
	Codec              v4.Codec
	Projection         *MigrationV4BracketProjection
	VerifyHeader       func(*v4.AuthenticatedHeader) error
	ResolveSource      func(context.Context, *v4.JobHeader) (MigrationV4SourceSelection, error)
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
	switch localGroup {
	case job.identity.SourceGroupID:
		if authority.ResolveSource == nil {
			return nil, ErrMigrationOwnership
		}
		selection, err := authority.ResolveSource(ctx, job.identity.Clone())
		if err != nil {
			return nil, errors.Wrap(err, "resolve v4 source")
		}
		t.source, err = t.resolveSource(selection)
		if err != nil {
			return nil, err
		}
		t.limits, err = job.authenticateProfile(ctx, authority.PageProfile)
		if err != nil {
			return nil, err
		}
	case job.identity.TargetGroupID:
	default:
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

func (t *MigrationV4Transfer) resolveSource(selection MigrationV4SourceSelection) (v4ProjectionSource, error) {
	prior := selection.ImportedHeader
	if selection.OrdinaryMVCC {
		source, ok := t.st.(v4ProjectionSource)
		if !ok || prior != nil || selection.ImportedProjection != nil {
			return nil, ErrMigrationOwnership
		}
		return source, nil
	}
	if prior == nil {
		return nil, ErrMigrationOwnership
	}
	return t.openImportedSource(prior, selection.ImportedProjection)
}

func (t *MigrationV4Transfer) openImportedSource(prior *v4.JobHeader, projection *MigrationV4BracketProjection) (v4ProjectionSource, error) {
	h := t.job.identity
	if !v4SourcePredecessor(prior, h) {
		return nil, ErrMigrationOwnership
	}
	jobKey := v4JobKey(prior)
	raw, err := readV4Metadata(t.ctx, t.st, v4MetadataKey(jobKey, 'h', 0))
	if err != nil {
		return nil, errors.Wrap(err, "read selected v4 source header")
	}
	imported, err := openV4TransferStaging(t.job.codec, raw, func(auth *v4.AuthenticatedHeader) error {
		if !t.job.codec.EqualJobHeaders(auth.Header, prior) {
			return ErrMigrationOwnership
		}
		return nil
	}, projection)
	if err != nil {
		return nil, err
	}
	view, err := imported.openSealedSource(t.ctx, t.st)
	if err != nil {
		return nil, err
	}
	if !view.coversProjection(t.job.v4AliasProjection) {
		return nil, ErrMigrationOwnership
	}
	if imported.selectKey != nil {
		return v4ManifestSource{view}, nil
	}
	return view, nil
}

func v4SourcePredecessor(prior, h *v4.JobHeader) bool {
	return prior.JobID != h.JobID && prior.BracketID == h.BracketID &&
		prior.TargetGroupID == h.SourceGroupID && bytes.Equal(prior.TargetLineage, h.SourceLineage)
}

// ExportPage returns canonical source bytes and their digest. A non-nil
// cursor resumes after the last emitted event in the held route.
func (t *MigrationV4Transfer) ExportPage(seq uint64, prior *v4.Cursor) ([]byte, [sha256.Size]byte, error) {
	raw, evidence, err := t.ExportPageEvidence(seq, prior)
	return raw, evidence.Digest, err
}

// ExportPageEvidence reconstructs the canonical page from the held source
// view. Trusted source apply must attest the result before target use.
func (t *MigrationV4Transfer) ExportPageEvidence(seq uint64, prior *v4.Cursor) ([]byte, MigrationV4PageEvidence, error) {
	var evidence MigrationV4PageEvidence
	if t.source == nil {
		return nil, evidence, ErrMigrationOwnership
	}
	if v4IndexedScope(t.ctx, t.st) == nil {
		return nil, evidence, ErrRaftControlScopeRequired
	}
	page, err := t.job.page(t.ctx, t.source, seq, prior, t.limits)
	if err != nil {
		return nil, MigrationV4PageEvidence{}, err
	}
	wire, err := t.job.codec.EncodePage(page)
	if err != nil {
		return nil, MigrationV4PageEvidence{}, errors.Wrap(err, "marshal v4 export page")
	}
	evidence.Digest = sha256.Sum256(wire)
	return wire, evidence, nil
}

// StagePage verifies the bound source evidence and emitted event budgets before staging.
func (t *MigrationV4Transfer) StagePage(raw []byte, digest [sha256.Size]byte) (*v4.PageAck, error) {
	if t.source != nil {
		return nil, ErrMigrationOwnership
	}
	if v4IndexedScope(t.ctx, t.st) == nil {
		return nil, ErrRaftControlScopeRequired
	}
	return t.stageProjectedPage(raw, digest)
}

// SourceSeal recomputes the stream from the local member's indexed view.
func (t *MigrationV4Transfer) SourceSeal() (*v4.Seal, error) {
	if t.source == nil {
		return nil, ErrMigrationOwnership
	}
	if _, ok := t.source.(v4ManifestSource); ok {
		if v4IndexedScope(t.ctx, t.st) == nil {
			return nil, ErrRaftControlScopeRequired
		}
		return computeV4Seal(t.job.v4AliasProjection, func(seq uint64, prior *v4.Cursor) (*v4.Page, error) {
			return t.job.page(t.ctx, t.source, seq, prior, t.limits)
		})
	}
	return t.job.sourceSeal(t.ctx, t.source, t.limits)
}

// StageSeal verifies the durable page chain and records its private seal.
func (t *MigrationV4Transfer) StageSeal(raw []byte) error {
	if t.source != nil {
		return ErrMigrationOwnership
	}
	if t.authority.Projection != nil {
		if v4IndexedScope(t.ctx, t.st) == nil {
			return ErrRaftControlScopeRequired
		}
		return t.stageProjectedSeal(raw)
	}
	return t.job.stageSeal(t.ctx, t.st, raw)
}
