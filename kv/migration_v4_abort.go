package kv

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/store"
	v4 "github.com/bootjp/elastickv/store/migrationv4"
	"github.com/cockroachdb/errors"
)

func (f *kvFSM) stageV4Abort(ctx context.Context, st v4OwnershipStore, c V4OwnershipCommand,
	replay bool,
) error {
	abort := *c.Abort
	raw, err := abort.MarshalBinary()
	if err != nil {
		return errors.Join(store.ErrMigrationOwnership, err)
	}
	prior, err := store.ReadV4ParticipantAbort(ctx, st, abort.Cut.JobID)
	if err == nil {
		if !bytes.Equal(prior, raw) {
			return errors.WithStack(store.ErrMigrationOwnership)
		}
		return nil
	}
	if !errors.Is(err, store.ErrKeyNotFound) {
		return errors.WithStack(err)
	}
	if replay {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	policy, _, err := f.readV4ParticipantPolicy(ctx, st, c.Witness)
	if err != nil {
		return err
	}
	hold, err := validateV4TerminalHold(ctx, st, abort.Cut, policy.Identity)
	if err != nil {
		return err
	}
	if err := verifyV4AbortFence(ctx, st, abort.Cut, c.Witness.Group); err != nil {
		return err
	}
	return stageV4AbortRollback(ctx, st, abort.Cut.JobID, raw, hold, f.migrationCodec)
}

func stageV4AbortRollback(ctx context.Context, st v4OwnershipStore, job uint64, raw []byte,
	hold store.MVCCHistoryHold, codec v4.Codec,
) error {
	if err := store.StageV4ParticipantAbort(ctx, st, job, raw, codec); err != nil {
		return errors.WithStack(err)
	}
	if err := st.DeleteRaftControlMetadata(ctx, v4SourcePrepareKey(job)); err != nil {
		return errors.WithStack(err)
	}
	if err := store.StageV4AbortReadinessRetirement(ctx, st, job); err != nil {
		return errors.WithStack(err)
	}
	if hold.Source.JobID != 0 {
		return errors.WithStack(store.StageV4AbortHistoryRelease(ctx, st, hold))
	}
	return nil
}

func validateV4TerminalHold(ctx context.Context, st v4OwnershipStore, cut distribution.MigrationCut,
	id raftbootstrap.Identity,
) (store.MVCCHistoryHold, error) {
	hold, _, found, err := st.ReadMVCCHistoryHold(ctx)
	if err != nil {
		return hold, errors.WithStack(err)
	}
	if !found || hold.Source.JobID != cut.JobID {
		return store.MVCCHistoryHold{}, nil
	}
	digest, err := cut.ReservationDigest()
	if err != nil || hold.Source.SourceGroupID != id.Group || hold.Source.Generation != cut.Version ||
		hold.Source.Lineage != V4ParticipantHoldLineage(id, digest) || !v4HoldRangeMatches(hold, cut.Source.Start, cut.Source.End) {
		return hold, errors.Join(store.ErrMigrationOwnership, err)
	}
	return hold, nil
}

func verifyV4AbortFence(ctx context.Context, st v4OwnershipStore, cut distribution.MigrationCut, group uint64) error {
	guard, err := st.MigrationReadinessForJob(ctx, cut.JobID)
	if errors.Is(err, store.ErrKeyNotFound) {
		return nil
	}
	if err != nil {
		return errors.WithStack(err)
	}
	source := group == cut.Source.GroupID
	if !guard.Armed || guard.JobID != cut.JobID || guard.MigrationJobID != cut.JobID || guard.ExpectedCutoverVersion != cut.Version+1 ||
		guard.SourceWriteFence != source || guard.SourceReadFence != source || !sameV4AbortRange(guard, cut) {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	return nil
}

func sameV4AbortRange(guard store.TargetStagedReadinessState, cut distribution.MigrationCut) bool {
	return bytes.Equal(guard.RouteStart, cut.Source.Start) && (guard.RouteEnd == nil) == (cut.Source.End == nil) &&
		bytes.Equal(guard.RouteEnd, cut.Source.End)
}
