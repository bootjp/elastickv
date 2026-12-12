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
		st, ok := f.store.(store.ExternalSnapshotRestorer)
		if !ok {
			return errors.WithStack(ErrExternalSnapshotRestoreUnsupported)
		}
		return f.restoreSnapshot(r, func(body io.Reader, checkpoint encryption.SnapshotCheckpoint) error {
			if err := ctx.Err(); err != nil {
				return errors.WithStack(err)
			}
			if checked, ok := f.store.(interface {
				RestoreExternalCheckedWithCandidateValidation(context.Context, io.Reader, encryption.SnapshotCheckpoint, func(store.MVCCStore) error) error
			}); ok {
				return checked.RestoreExternalCheckedWithCandidateValidation(ctx, body, checkpoint, f.validateSnapshotCandidate)
			}
			if checked, ok := f.store.(interface {
				RestoreExternalChecked(context.Context, io.Reader, encryption.SnapshotCheckpoint) error
			}); ok {
				return checked.RestoreExternalChecked(ctx, body, checkpoint)
			}
			return st.RestoreExternal(ctx, body)
		})
	default:
		return errors.New("unknown snapshot restore origin")
	}
}

func (f *kvFSM) validateSnapshotCandidate(candidate store.MVCCStore) error {
	probe := &kvFSM{store: candidate, shardGroupID: f.shardGroupID,
		readTracker:                 NewActiveTimestampTracker(WithActiveTimestampTrackerSweepInterval(0)),
		ttlInlineCapabilityDisabled: f.ttlInlineCapabilityDisabled}
	return probe.reloadSnapshotControlState()
}
