package kv

import (
	"context"
	"crypto/sha256"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/kv/migrationwire"
	"github.com/bootjp/elastickv/store"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

// PreviewV4Transfer requires an applied barrier. Use apply's selectors but
// discard the synthetic entry and release its lock before proposing.
func (c V4TransferCommand) PreviewV4Transfer(ctx context.Context, db store.MVCCStore, id raftbootstrap.Identity, point store.V4ResumePoint) (store.V4ResumePoint, V4TransferCommand, error) {
	var next V4TransferCommand
	st, ok := db.(routeActivationStore)
	if !ok {
		return point, next, errors.WithStack(store.ErrNotSupported)
	}
	applied, known, err := st.LastAppliedIndex()
	if err != nil || !known || applied == 0 || applied+1 == 0 {
		return point, next, errors.Join(store.ErrMigrationOwnership, err)
	}
	rollback := errors.New("discard V4 transfer preview")
	err = st.ApplyRaftEntry(store.WithReplicatedApply(ctx), applied+1, func(tx context.Context) error {
		var probeErr error
		point, next, probeErr = c.previewIndexed(tx, st, id, point)
		if probeErr != nil {
			return probeErr
		}
		return rollback
	})
	if !errors.Is(err, rollback) {
		return store.V4ResumePoint{}, V4TransferCommand{}, errors.Join(store.ErrMigrationOwnership, err)
	}
	return point, next, errors.WithStack(ctx.Err())
}

func (c V4TransferCommand) previewIndexed(ctx context.Context, st routeActivationStore, id raftbootstrap.Identity, point store.V4ResumePoint) (store.V4ResumePoint, V4TransferCommand, error) {
	var header v4.AuthenticatedHeader
	if err := (migrationwire.Codec{}).DecodeAuthenticatedHeader(c.Header, &header); err != nil || header.Header == nil {
		return point, c, errors.Join(store.ErrMigrationOwnership, err)
	}
	config := header.Header.TargetConfigurationIndex
	c.Op = V4OpenTarget
	if id == c.Binding.Decision.Source {
		c.Op = V4ExportSource
		config = header.Header.SourceConfigurationIndex
	}
	tr, err := c.open(ctx, st, id, config)
	if err != nil {
		return point, c, err
	}
	if c.Op == V4OpenTarget {
		resume, err := tr.ResumeTarget()
		return resume, V4TransferCommand{}, errors.WithStack(err)
	}
	next, err := c.nextSourceStep(tr, point)
	return point, next, err
}

func (c V4TransferCommand) nextSourceStep(tr *store.MigrationV4Transfer, point store.V4ResumePoint) (V4TransferCommand, error) {
	next := V4TransferCommand{Header: c.Header, Binding: c.Binding}
	if point.Terminal {
		seal, err := tr.SourceCheckpointSeal()
		if err != nil {
			return next, errors.WithStack(err)
		}
		if seal.TerminalSequence+1 != point.Sequence {
			return next, errors.WithStack(store.ErrMigrationOwnership)
		}
		next.Op = V4SealTarget
		next.Payload, err = (proto.MarshalOptions{Deterministic: true}).Marshal(migrationwire.WireSeal(seal))
		return next, errors.WithStack(err)
	}
	page, witness, err := tr.PreviewExport(point)
	if err != nil {
		return next, errors.WithStack(err)
	}
	if witness == nil {
		next.Op, next.Sequence, next.Prior, next.Digest = V4ExportSource, point.Sequence, point.Prior, sha256.Sum256(page)
	} else {
		next.Op, next.Payload, next.Witness = V4AppendTarget, page, witness
	}
	return next, nil
}
