package kv

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv/migrationwire"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

const v4TransferFrame = raftengine.RouteScopedMigrationFrame + "T"

type V4TransferOp uint8

const (
	V4OpenTarget V4TransferOp = iota + 1
	V4ExportSource
	V4AppendTarget
	V4SealTarget
)

// V4TransferCommand is internal to the protected migration coordinator.
// Witness is copied from an applied source barrier, never from a client.
type V4TransferCommand struct {
	Binding          store.V4TransferBinding
	Header           []byte
	Op               V4TransferOp
	Sequence         uint64
	Prior            *v4.Cursor
	Digest           [32]byte
	Payload, Witness []byte
}

func (c V4TransferCommand) validShape() bool {
	if len(c.Header) == 0 || len(c.Binding.SourceReceipt) == 0 || len(c.Binding.TargetReceipt) == 0 {
		return false
	}
	if c.Op == V4ExportSource {
		return c.validExport()
	}
	if c.Sequence != 0 || c.Prior != nil || c.Digest != [32]byte{} {
		return false
	}
	return c.validTarget()
}
func (c V4TransferCommand) validExport() bool {
	return c.Sequence > 0 && (c.Sequence == 1) == (c.Prior == nil) && c.Digest != [32]byte{} && c.Payload == nil && c.Witness == nil
}
func (c V4TransferCommand) validTarget() bool {
	switch c.Op {
	case V4ExportSource:
		return false
	case V4OpenTarget:
		return c.Payload == nil && c.Witness == nil
	case V4AppendTarget:
		return len(c.Payload) > 0 && len(c.Witness) > 0
	case V4SealTarget:
		return len(c.Payload) > 0 && c.Witness == nil
	default:
		return false
	}
}

func (c V4TransferCommand) MarshalFrame() ([]byte, error) {
	if !c.validShape() || !c.Binding.Decision.Valid() {
		return nil, errors.WithStack(store.ErrMigrationOwnership)
	}
	body, err := json.Marshal(c)
	if err != nil || len(body) > maxMarshaledCommandSize-len(v4TransferFrame) {
		return nil, errors.Join(store.ErrInvalidExportBudget, err)
	}
	return append([]byte(v4TransferFrame), body...), nil
}

func decodeV4Transfer(data []byte) (V4TransferCommand, error) {
	var c V4TransferCommand
	body, ok := bytes.CutPrefix(data, []byte(v4TransferFrame))
	if !ok || len(data) > maxMarshaledCommandSize || json.Unmarshal(body, &c) != nil {
		return c, errors.WithStack(store.ErrMigrationOwnership)
	}
	canonical, err := c.MarshalFrame()
	if err != nil || !bytes.Equal(canonical, data) {
		return c, errors.Join(store.ErrMigrationOwnership, err)
	}
	return c, nil
}

func (f *kvFSM) stageV4Transfer(ctx context.Context, data []byte) error {
	actual := f.pendingNativeConfiguration
	st, ok := f.store.(routeActivationStore)
	if !ok || actual == nil || !matchesMVCCActivationEntry(f.pendingApplyIdentity, actual.Index, f.pendingApplyIdx, data) {
		return errors.WithStack(ErrMVCCActivationUnauthorized)
	}
	if _, err := f.routeActivationCut(ctx, st, *actual); err != nil {
		return err
	}
	if err := verifyActiveRouteLayout(ctx, st); err != nil {
		return err
	}
	c, err := decodeV4Transfer(data)
	if err != nil {
		return err
	}
	tr, err := c.open(ctx, st, f.raftBootstrapIdentity, actual.Index)
	if err != nil {
		return err
	}
	return c.stage(tr)
}

func (c V4TransferCommand) open(ctx context.Context, st store.RaftControlMetadataStore, id raftbootstrap.Identity, config uint64) (*store.MigrationV4Transfer, error) {
	d := c.Binding.Decision
	expected := d.Target
	if c.Op == V4ExportSource {
		expected = d.Source
	}
	if id != expected {
		return nil, errors.WithStack(store.ErrMigrationOwnership)
	}
	var envelope pb.MigrationV4AuthenticatedHeader
	if err := pb.UnmarshalMigrationV4(c.Header, &envelope); err != nil {
		return nil, errors.WithStack(err)
	}
	projection, err := V4TransferProjection(d, envelope.Header)
	if err != nil {
		return nil, err
	}
	if err := c.Binding.VerifyIndexed(ctx, st, id, config, uint64(distribution.MigrationFamilyTxnLock), projection.Header); err != nil {
		return nil, errors.WithStack(err)
	}
	auth := store.MigrationV4TransferAuthority{
		Codec: migrationwire.Codec{}, Projection: projection,
		VerifyHeader: func(a *v4.AuthenticatedHeader) error {
			if !bytes.Equal(a.AuthorityProof, d.PairDigest[:]) || !(migrationwire.Codec{}).EqualJobHeaders(a.Header, projection.Header) {
				return errors.WithStack(store.ErrMigrationOwnership)
			}
			return nil
		},
		PageProfile: func(context.Context, [32]byte) (store.MigrationV4PageLimits, error) { return d.Profile, nil },
		// VerifyIndexed requires an unstaged source owner with acquisition provenance.
		ResolveSource: func(context.Context, *v4.JobHeader) (store.MigrationV4SourceSelection, error) {
			return store.MigrationV4SourceSelection{OrdinaryMVCC: true}, nil
		},
	}
	tr, err := store.OpenMigrationV4Transfer(ctx, st, id.Group, c.Header, d.Profile, auth)
	return tr, errors.WithStack(err)
}

func (c V4TransferCommand) stage(tr *store.MigrationV4Transfer) error {
	var err error
	switch c.Op {
	case V4OpenTarget:
		_, err = tr.StageHeader()
	case V4ExportSource:
		_, err = tr.StageExportPage(c.Sequence, c.Prior, c.Digest)
	case V4AppendTarget:
		err = tr.StageCheckpointPage(c.Payload, c.Witness)
	case V4SealTarget:
		err = tr.StageCheckpointSeal(c.Payload)
	default:
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	return errors.WithStack(err)
}
