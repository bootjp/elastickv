package kv

import (
	"context"
	"io"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

var ErrExternalSnapshotRestoreUnsupported = errors.New("store lacks external snapshot validation")

var _ raftengine.ContextSnapshotRestorer = (*kvFSM)(nil)

func (f *kvFSM) RestoreWithContext(ctx context.Context, r io.Reader, opts raftengine.SnapshotRestoreOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	switch opts.Origin {
	case raftengine.SnapshotRestoreRaft:
		return f.Restore(r)
	case raftengine.SnapshotRestoreExternalRebase:
		if _, ok := f.store.(store.ExternalSnapshotRestorer); !ok {
			return errors.WithStack(ErrExternalSnapshotRestoreUnsupported)
		}
		return f.restoreSnapshot(r, func(body io.Reader, checkpoint encryption.SnapshotCheckpoint) error {
			return f.restoreExternalSnapshotBody(ctx, body, checkpoint, opts.PinnedPayloadDigest)
		})
	default:
		return errors.New("unknown snapshot restore origin")
	}
}

func (f *kvFSM) restoreExternalSnapshotBody(ctx context.Context, body io.Reader,
	checkpoint encryption.SnapshotCheckpoint, pinnedPayloadDigest bool,
) error {
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if pinnedPayloadDigest {
		if checked, ok := f.store.(interface {
			RestorePinnedExternalCheckedWithCandidateValidation(context.Context, io.Reader, encryption.SnapshotCheckpoint, func(store.MVCCStore) error) error
		}); ok {
			return errors.WithStack(checked.RestorePinnedExternalCheckedWithCandidateValidation(ctx, body, checkpoint, f.validateSnapshotCandidate))
		}
	}
	if checked, ok := f.store.(interface {
		RestoreExternalCheckedWithCandidateValidation(context.Context, io.Reader, encryption.SnapshotCheckpoint, func(store.MVCCStore) error) error
	}); ok {
		return errors.WithStack(checked.RestoreExternalCheckedWithCandidateValidation(ctx, body, checkpoint, f.validateSnapshotCandidate))
	}
	if checked, ok := f.store.(interface {
		RestoreExternalChecked(context.Context, io.Reader, encryption.SnapshotCheckpoint) error
	}); ok {
		return errors.WithStack(checked.RestoreExternalChecked(ctx, body, checkpoint))
	}
	st, ok := f.store.(store.ExternalSnapshotRestorer)
	if !ok {
		return errors.WithStack(ErrExternalSnapshotRestoreUnsupported)
	}
	return errors.WithStack(st.RestoreExternal(ctx, body))
}

func (f *kvFSM) validateSnapshotCandidate(candidate store.MVCCStore) error {
	probe := &kvFSM{store: candidate, shardGroupID: f.shardGroupID,
		readTracker:                 NewActiveTimestampTracker(WithActiveTimestampTrackerSweepInterval(0)),
		ttlInlineCapabilityDisabled: f.ttlInlineCapabilityDisabled}
	return probe.reloadSnapshotControlState(candidate)
}
