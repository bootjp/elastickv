package kv

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// Wire type 6 is invalid protobuf and cannot alias a legacy Request.
const raftEncodeRedisFenceGC byte = 0x46
const maxRedisFenceGCWireBytes = 256 << 10

const internalRecordGCProtocolVersion = raftengine.LegacyFenceProtectionProtocolVersion
const ownershipRedisFenceGCProtocolVersion = 7

var ErrRedisFenceGCUnsafe = errors.New("internal record GC requires a stable ownership and backup boundary")
var errRedisFenceGCState = errors.New("could not read Redis fence GC state")

type redisFenceGCStore interface {
	store.RedisFenceGCStateReader
	store.RaftEntryApplier
	StageRedisFenceGC(context.Context, store.RedisFenceGCBatch) (store.RedisFenceGCProgress, error)
}

// RedisFenceGCProtocolVersion is the local implementation capability used by
// the native transport. Versions that cannot apply Redis fence GC report zero.
func (f *kvFSM) RedisFenceGCProtocolVersion() uint32 {
	if _, ok := f.store.(redisFenceGCStore); !ok {
		return 0
	}
	if f.NativeGroupIdentity() != (raftbootstrap.Identity{}) {
		if _, ok := f.store.(protectedRedisFenceGCStore); ok {
			return raftengine.ProtectedRedisFenceGCProtocolVersion
		}
		if _, ok := f.store.(redisFenceFloorWriter); ok {
			return raftengine.V4RedisFenceFloorProtocolVersion
		}
		return 0
	}
	if _, ok := f.store.(legacyRedisFenceStore); !ok {
		return ownershipRedisFenceGCProtocolVersion
	}
	if _, ok := f.store.(redisTxnCleanupStore); ok {
		return raftengine.RedisTxnCleanupProtocolVersion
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
	if cmd.Legacy != nil {
		// A non-JSON version byte also makes older builds halt on replay.
		return append([]byte{raftEncodeLegacyRedisFenceGC, legacyRedisFenceGCProtectionWireVersion}, body...), nil
	}
	return prependByte(raftEncodeRedisFenceGC, body), nil
}

func (f *kvFSM) applyRedisFenceGC(ctx context.Context, body []byte, legacy bool) any {
	var cmd store.RedisFenceGCBatch
	if len(body) > maxRedisFenceGCWireBytes || json.Unmarshal(body, &cmd) != nil || legacy != (cmd.Legacy != nil) {
		if legacy {
			return haltErr(errors.Wrap(store.ErrInvalidRedisFenceGCBatch, "decode legacy Redis fence GC command"))
		}
		return errors.WithStack(store.ErrInvalidRedisFenceGCBatch)
	}
	if cmd.ConfigurationIndex == 0 || cmd.ConfigurationIndex != f.AppliedConfigurationIndex() {
		return errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	st, ok := f.store.(redisFenceGCStore)
	if !ok || f.pendingApplyIdx == 0 {
		return errors.WithStack(store.ErrNotSupported)
	}
	if legacy {
		return f.applyLegacyRedisFenceGC(ctx, st, cmd)
	}
	return f.applyMarkedRedisFenceGC(ctx, st, cmd)
}

func (f *kvFSM) applyMarkedRedisFenceGC(ctx context.Context, st redisFenceGCStore, cmd store.RedisFenceGCBatch) any {
	var progress store.RedisFenceGCProgress
	err := st.ApplyRaftEntry(ctx, f.pendingApplyIdx, func(tx context.Context) error {
		var err error
		progress, err = f.stageRedisFenceGCEntry(tx, st, cmd)
		return err
	})
	return redisFenceGCApplyResult(progress, err, "apply Redis fence retirement")
}

func redisFenceGCApplyResult(result any, err error, failureMessage string) any {
	switch {
	case err == nil:
		return result
	case errors.Is(err, store.ErrMVCCHistoryHeld):
		return errors.WithStack(errors.Mark(err, ErrRedisFenceGCUnsafe))
	case errors.Is(err, ErrRedisFenceGCUnsafe), errors.Is(err, store.ErrInvalidRedisFenceGCBatch):
		return errors.WithStack(err)
	default:
		return haltErr(errors.Wrap(errors.Mark(err, ErrRaftEntryApply), failureMessage))
	}
}

func (f *kvFSM) stageRedisFenceGCEntry(ctx context.Context, st redisFenceGCStore, cmd store.RedisFenceGCBatch) (store.RedisFenceGCProgress, error) {
	current, err := st.RedisFenceGCProgress(ctx)
	if err != nil || cmd.ExpectedSequence != current.Sequence {
		return current, errors.Wrap(err, "read replicated Redis fence GC cursor")
	}
	if err := f.verifyRedisFenceGCAdmission(ctx, cmd.CatalogGroupID != 0, len(cmd.Candidates) != 0 || current.Sequence == 0); err != nil {
		return current, err
	}
	if len(cmd.NextCursor) == 0 && len(cmd.Candidates) == 1 {
		ctx = store.WithRedisFenceGCOriginalCandidate(ctx, cmd.Candidates[0].Key)
	}
	if cmd.CatalogGroupID != 0 && len(cmd.Candidates) != 0 {
		cmd.Candidates, err = f.ownedRedisFenceGCCandidates(ctx, cmd)
		if err != nil {
			return current, err
		}
	}
	progress, err := st.StageRedisFenceGC(ctx, cmd)
	return progress, errors.WithStack(err)
}

func (f *kvFSM) verifyRedisFenceGCAdmission(ctx context.Context, byOwnership, needDrain bool) error {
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
	verify := f.verifyRedisFenceGCRoutes
	if byOwnership {
		verify = f.verifyInternalRecordGCMigrationIdle
	}
	if err := verify(ctx); err != nil {
		return err
	}
	if needDrain {
		return f.verifyRedisFenceGCTransactionDrain(ctx)
	}
	return nil
}

func (f *kvFSM) ownedRedisFenceGCCandidates(ctx context.Context, cmd store.RedisFenceGCBatch) ([]store.RedisFenceRetirement, error) {
	if len(cmd.Candidates) > store.MaxRedisFenceGCCandidates {
		return nil, errors.WithStack(store.ErrInvalidRedisFenceGCBatch)
	}
	var routes []distribution.RouteDescriptor
	if f.shardGroupID == cmd.CatalogGroupID {
		catalog, err := distribution.NewCatalogStore(f.store).Snapshot(ctx)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		if owns, _ := redisFenceGCCatalogVerdict(f.shardGroupID, distribution.CatalogVersionKey(), catalog.Routes); owns {
			routes = catalog.Routes
		}
	}
	view, err := readMigrationServingState(ctx, f.store)
	if err != nil {
		return nil, err
	}
	owned := cmd.Candidates[:0]
	for _, candidate := range cmd.Candidates {
		if !store.IsRedisFenceKey(candidate.Key) {
			return nil, errors.WithStack(store.ErrInvalidRedisFenceGCBatch)
		}
		if redisFenceGCKeyOwned(f.shardGroupID, routeOwnershipKey(candidate.Key), routes, view) {
			owned = append(owned, candidate)
		}
	}
	return owned, nil
}

func redisFenceGCKeyOwned(group uint64, key []byte, routes []distribution.RouteDescriptor, view store.MigrationServingState) bool {
	catalogOwner, excludes := redisFenceGCCatalogVerdict(group, key, routes)
	if excludes {
		return false
	}
	proofs, err := migrationAdmissionRangeProofs(view, migrationApplyRange{key, nextScanCursor(key)})
	if err != nil {
		return false
	}
	if len(proofs) != 0 {
		return !slices.ContainsFunc(proofs, func(proof migrationAdmissionProof) bool {
			return proof.Role != store.MigrationOwner || proof.LocalGroupID != group || proof.OwnerGroupID != group || proof.Staged
		})
	}
	// The catalog is persisted in its Raft group. On any other group an
	// uncovered range needs a local ownership receipt to qualify.
	return catalogOwner
}

func redisFenceGCCatalogVerdict(group uint64, key []byte, routes []distribution.RouteDescriptor) (owns, excludes bool) {
	for _, route := range routes {
		if bytes.Compare(key, route.Start) < 0 || (len(route.End) != 0 && bytes.Compare(key, route.End) >= 0) {
			continue
		}
		owns := group != 0 && route.GroupID == group && route.State == distribution.RouteStateActive &&
			!route.StagedVisibilityActive && route.MigrationJobID == 0
		return owns, !owns
	}
	return false, false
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
	if err := verifyInternalRecordGCSplitJobsIdle(ctx, f.store); err != nil {
		return err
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
	return verifyInternalRecordGCMigrationGuardsIdle(ctx, f.store)
}

func verifyInternalRecordGCMigrationGuardsIdle(ctx context.Context, st store.MVCCStore) error {
	reader, ok := st.(store.MigrationTargetReadinessReader)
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

func verifyInternalRecordGCSplitJobsIdle(ctx context.Context, st store.MVCCStore) error {
	jobs, err := distribution.NewCatalogStore(st).ListSplitJobs(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	if slices.ContainsFunc(jobs, func(job distribution.SplitJob) bool {
		return job.Phase != distribution.SplitJobPhaseDone && job.Phase != distribution.SplitJobPhaseAbandoned
	}) {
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

// Legacy V2 retries use the same locally recorded GC rule as the binary
// that created them. V4 receipt retries do not consult this local floor.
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
