package kv

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// Wire type 6 is invalid protobuf and cannot alias a legacy Request.
const raftEncodeRedisFenceGC byte = 0x46
const maxRedisFenceGCWireBytes = 256 << 10

// Version 6 also checks staged transaction dependencies by their latest version.
const internalRecordGCProtocolVersion = 6

var ErrRedisFenceGCUnsafe = errors.New("Redis fence GC requires an idle, single-group ownership and backup boundary")
var errRedisFenceGCState = errors.New("could not read Redis fence GC state")

type redisFenceGCStore interface {
	store.RedisFenceGCStateReader
	store.RaftEntryApplier
	StageRedisFenceGC(context.Context, store.RedisFenceGCBatch) (store.RedisFenceGCProgress, error)
}

// RedisFenceGCProtocolVersion is the local implementation capability used by
// the native transport. Versions that cannot apply Redis fence GC report zero.
func (f *kvFSM) RedisFenceGCProtocolVersion() uint32 {
	if _, ok := f.store.(redisFenceGCStore); !ok || f.NativeGroupIdentity() != (raftbootstrap.Identity{}) {
		return 0
	}
	return internalRecordGCProtocolVersion
}

func marshalRedisFenceGC(cmd store.RedisFenceGCBatch) ([]byte, error) {
	body, err := json.Marshal(cmd)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if len(body) > maxRedisFenceGCWireBytes {
		return nil, errors.WithStack(store.ErrInvalidRedisFenceGCBatch)
	}
	return prependByte(raftEncodeRedisFenceGC, body), nil
}

func (f *kvFSM) applyRedisFenceGC(ctx context.Context, body []byte) any {
	var cmd store.RedisFenceGCBatch
	if len(body) > maxRedisFenceGCWireBytes || json.Unmarshal(body, &cmd) != nil {
		return errors.WithStack(store.ErrInvalidRedisFenceGCBatch)
	}
	if cmd.ConfigurationIndex == 0 || cmd.ConfigurationIndex != f.AppliedConfigurationIndex() {
		return errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	st, ok := f.store.(redisFenceGCStore)
	if !ok || f.pendingApplyIdx == 0 {
		return errors.WithStack(store.ErrNotSupported)
	}
	var progress store.RedisFenceGCProgress
	err := st.ApplyRaftEntry(ctx, f.pendingApplyIdx, func(tx context.Context) error {
		var err error
		progress, err = f.stageRedisFenceGCEntry(tx, st, cmd)
		return err
	})
	switch {
	case err == nil:
		return progress
	case errors.Is(err, ErrRedisFenceGCUnsafe), errors.Is(err, store.ErrInvalidRedisFenceGCBatch):
		return errors.WithStack(err)
	default:
		return haltErr(errors.Wrap(errors.Mark(err, ErrRaftEntryApply), "apply Redis fence retirement"))
	}
}

func (f *kvFSM) stageRedisFenceGCEntry(ctx context.Context, st redisFenceGCStore, cmd store.RedisFenceGCBatch) (store.RedisFenceGCProgress, error) {
	current, err := st.RedisFenceGCProgress(ctx)
	if err != nil || cmd.ExpectedSequence != current.Sequence {
		return current, errors.Wrap(err, "read replicated Redis fence GC cursor")
	}
	if err := f.verifyRedisFenceGCAdmission(ctx, len(cmd.Candidates) != 0 || current.Sequence == 0); err != nil {
		return current, err
	}
	progress, err := st.StageRedisFenceGC(ctx, cmd)
	return progress, errors.WithStack(err)
}

func (f *kvFSM) verifyRedisFenceGCAdmission(ctx context.Context, needDrain bool) error {
	if f.NativeGroupIdentity() != (raftbootstrap.Identity{}) {
		// Guarded catalog writes have their own admitted protocol. This
		// rollout is confined to legacy Raft startup and catalog apply.
		return errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	if f.replicatedPins != nil && f.replicatedPins.snapshot().Pins.oldest() != 0 {
		return errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	// Logical backup streams omit conflict fences. Legacy backup pins
	// keep their existing MVCC retention behavior; they do not need to
	// close when enabling GC of this internal namespace.
	if err := f.verifyRedisFenceGCRoutes(ctx); err != nil {
		return err
	}
	if needDrain {
		return f.verifyRedisFenceGCTransactionDrain(ctx)
	}
	return nil
}

func (f *kvFSM) verifyRedisFenceGCRoutes(ctx context.Context) error {
	catalog, err := distribution.NewCatalogStore(f.store).Snapshot(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	if len(catalog.Routes) != 1 || !fullRedisFenceGCRoute(catalog.Routes[0], f.shardGroupID) {
		return errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	return f.verifyInternalRecordGCMigrationIdle(ctx)
}

func (f *kvFSM) verifyInternalRecordGCMigrationIdle(ctx context.Context) error {
	jobs, err := distribution.NewCatalogStore(f.store).ListSplitJobs(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	if slices.ContainsFunc(jobs, func(job distribution.SplitJob) bool {
		return job.Phase != distribution.SplitJobPhaseDone && job.Phase != distribution.SplitJobPhaseAbandoned
	}) {
		return errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	sessions, err := f.onlineMigrationSessions(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	for _, session := range sessions {
		if !session.Closed {
			return errors.WithStack(ErrRedisFenceGCUnsafe)
		}
	}
	reader, ok := f.store.(store.MigrationTargetReadinessReader)
	if !ok {
		return errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	states, err := reader.MigrationTargetReadinessStates(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	if slices.ContainsFunc(states, func(state store.TargetStagedReadinessState) bool { return state.Armed }) {
		return errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	return nil
}

func fullRedisFenceGCRoute(route distribution.RouteDescriptor, group uint64) bool {
	return group != 0 && route.GroupID == group && route.State == distribution.RouteStateActive &&
		len(route.Start) == 0 && len(route.End) == 0 && !route.StagedVisibilityActive && route.MigrationJobID == 0
}

func (f *kvFSM) verifyRedisFenceGCTransactionDrain(ctx context.Context) error {
	// Check logical absence at activation and before retirement. Replicas
	// may hold different amounts of locally compacted history.
	for _, prefix := range [][]byte{txnLockPrefixBytes, txnIntentPrefixBytes} {
		rows, err := f.store.ScanAt(ctx, prefix, prefixScanEnd(prefix), 1, ^uint64(0))
		if err != nil {
			return errors.WithStack(err)
		}
		if len(rows) != 0 {
			return errors.WithStack(ErrRedisFenceGCUnsafe)
		}
	}
	return nil
}

func (f *kvFSM) redisFenceGCProgress(ctx context.Context) (store.RedisFenceGCProgress, error) {
	state, ok := f.store.(store.RedisFenceGCStateReader)
	if !ok {
		return store.RedisFenceGCProgress{}, nil
	}
	progress, err := state.RedisFenceGCProgress(ctx)
	return progress, errors.Wrap(errors.Mark(err, errRedisFenceGCState), "read persisted Redis fence GC progress")
}

func (f *kvFSM) verifyRedisFenceGCRetry(ctx context.Context, prevTS uint64, mutations []*pb.Mutation) error {
	if prevTS == 0 {
		return nil
	}
	for _, mut := range mutations {
		if store.IsRedisFenceKey(mut.GetKey()) {
			progress, err := f.redisFenceGCProgress(ctx)
			if err != nil {
				return err
			}
			if prevTS <= progress.ReadFloor {
				return errors.WithStack(ErrTransactionOutcomeUnknown)
			}
			break
		}
	}
	return nil
}
