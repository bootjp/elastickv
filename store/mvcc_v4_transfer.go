package store

import (
	"bytes"
	"context"
	"crypto/sha256"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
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
// bracket and held interval. Exactly one field must be set.
type MigrationV4SourceSelection struct {
	OrdinaryMVCC   bool
	ImportedHeader *pb.MigrationV4JobHeader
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
type MigrationV4TransferAuthority struct {
	VerifyHeader       func(*pb.MigrationV4AuthenticatedHeader) error
	ResolveSource      func(context.Context, *pb.MigrationV4JobHeader) (MigrationV4SourceSelection, error)
	PageProfile        func(context.Context, [sha256.Size]byte) (MigrationV4PageLimits, error)
	SourcePageEvidence v4SourcePageEvidence
}

// OpenMigrationV4Transfer binds the transfer to the current indexed apply scope.
// The legacy local limits argument has no effect on the authenticated profile.
func OpenMigrationV4Transfer(ctx context.Context, st RaftControlMetadataStore, localGroup uint64, raw []byte, _ MigrationV4PageLimits, authority MigrationV4TransferAuthority) (*MigrationV4Transfer, error) {
	if v4IndexedScope(ctx, st) == nil {
		return nil, ErrRaftControlScopeRequired
	}
	job, err := newV4Staging(raw, authority.VerifyHeader)
	if err != nil {
		return nil, err
	}
	t := &MigrationV4Transfer{job: job, ctx: ctx, st: st, authority: authority}
	switch localGroup {
	case job.identity.SourceGroupId:
		if authority.ResolveSource == nil {
			return nil, ErrMigrationOwnership
		}
		selection, err := authority.ResolveSource(ctx, proto.CloneOf(job.identity))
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
	case job.identity.TargetGroupId:
	default:
		return nil, ErrMigrationOwnership
	}
	return t, nil
}

func (t *MigrationV4Transfer) resolveSource(selection MigrationV4SourceSelection) (v4ProjectionSource, error) {
	prior := selection.ImportedHeader
	if selection.OrdinaryMVCC {
		source, ok := t.st.(v4ProjectionSource)
		if !ok || prior != nil {
			return nil, ErrMigrationOwnership
		}
		return source, nil
	}
	if prior == nil {
		return nil, ErrMigrationOwnership
	}
	return t.openImportedSource(prior)
}

func (t *MigrationV4Transfer) openImportedSource(prior *pb.MigrationV4JobHeader) (*v4PrivateView, error) {
	h := t.job.identity
	if prior.JobId == h.JobId || prior.BracketId != h.BracketId ||
		prior.TargetGroupId != h.SourceGroupId || !bytes.Equal(prior.TargetLineage, h.SourceLineage) {
		return nil, ErrMigrationOwnership
	}
	jobKey := v4JobKey(prior)
	raw, err := readV4Metadata(t.ctx, t.st, v4MetadataKey(jobKey, 'h', 0))
	if err != nil {
		return nil, errors.Wrap(err, "read selected v4 source header")
	}
	imported, err := newV4Staging(raw, func(auth *pb.MigrationV4AuthenticatedHeader) error {
		if !proto.Equal(auth.Header, prior) {
			return ErrMigrationOwnership
		}
		return nil
	})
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
	return view, nil
}

// ExportPage returns canonical source bytes and their digest. A non-nil
// cursor resumes after the last examined row, including scan-only rows.
func (t *MigrationV4Transfer) ExportPage(seq uint64, prior *pb.MigrationV4Cursor) ([]byte, [sha256.Size]byte, error) {
	raw, evidence, err := t.ExportPageEvidence(seq, prior)
	return raw, evidence.Digest, err
}

// ExportPageEvidence reconstructs the complete scan charge from the held
// source view. Trusted source apply must attest the result before target use.
func (t *MigrationV4Transfer) ExportPageEvidence(seq uint64, prior *pb.MigrationV4Cursor) ([]byte, MigrationV4PageEvidence, error) {
	var evidence MigrationV4PageEvidence
	if t.source == nil {
		return nil, evidence, ErrMigrationOwnership
	}
	if v4IndexedScope(t.ctx, t.st) == nil {
		return nil, evidence, ErrRaftControlScopeRequired
	}
	page, err := t.job.buildPage(t.ctx, t.source, seq, prior, t.limits, &evidence)
	if err != nil {
		return nil, MigrationV4PageEvidence{}, err
	}
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(page)
	if err != nil {
		return nil, MigrationV4PageEvidence{}, errors.Wrap(err, "marshal v4 export page")
	}
	evidence.Digest = sha256.Sum256(wire)
	return wire, evidence, nil
}

// StagePage verifies the source evidence and exact scan charge before staging.
func (t *MigrationV4Transfer) StagePage(raw []byte, digest [sha256.Size]byte) (*pb.MigrationV4PageAck, error) {
	if t.source != nil {
		return nil, ErrMigrationOwnership
	}
	return t.job.stageBoundedPage(t.ctx, t.st, raw, digest, t.authority.PageProfile, t.authority.SourcePageEvidence)
}

// SourceSeal recomputes the stream from the local member's indexed view.
func (t *MigrationV4Transfer) SourceSeal() (*pb.MigrationV4Seal, error) {
	if t.source == nil {
		return nil, ErrMigrationOwnership
	}
	return t.job.sourceSeal(t.ctx, t.source, t.limits)
}

// StageSeal verifies the durable page chain and records its private seal.
func (t *MigrationV4Transfer) StageSeal(raw []byte) error {
	if t.source != nil {
		return ErrMigrationOwnership
	}
	return t.job.stageSeal(t.ctx, t.st, raw)
}
