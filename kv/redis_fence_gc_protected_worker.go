package kv

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"time"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

type protectedRedisFenceWorkerStore interface {
	protectedRedisFenceGCStore
	ProtectedRedisFenceGCProgress(context.Context, [sha256.Size]byte) (store.RedisFenceGCProgress, error)
	PlanProtectedRedisFenceGC(context.Context, []byte, uint64, bool, func([]byte) bool) (store.RedisFenceGCPage, error)
	ReclaimProtectedRedisFenceGC(context.Context, []store.RedisFenceRetirement, [sha256.Size]byte, func(context.Context) (func(), error)) error
}

type protectedRedisFenceResolver func(context.Context, uint64) (distribution.MigrationDecision, error)

type protectedRedisFenceCursors struct {
	logical  []byte
	physical []byte
	sequence uint64
}

type protectedRedisFenceWorker struct {
	groupID uint64
	group   *ShardGroup
	store   protectedRedisFenceWorkerStore
	admit   OperationAdmission
	tracker *ActiveTimestampTracker
	resolve protectedRedisFenceResolver
	cursors map[[sha256.Size]byte]*protectedRedisFenceCursors
}

// RunProtectedRedisFenceGC runs the bounded maintenance loop for a protected
// data group. The resolver reads the exact committed target from the catalog.
func RunProtectedRedisFenceGC(ctx context.Context, id uint64, group *ShardGroup, admit OperationAdmission,
	tracker *ActiveTimestampTracker, resolve func(context.Context, uint64) (distribution.MigrationDecision, error),
) {
	st, ok := group.Store.(protectedRedisFenceWorkerStore)
	if !ok || admit == nil || resolve == nil {
		return
	}
	worker := protectedRedisFenceWorker{
		groupID: id, group: group, store: st, admit: admit, tracker: tracker,
		resolve: resolve, cursors: make(map[[sha256.Size]byte]*protectedRedisFenceCursors),
	}
	runRedisFenceGCTicker(ctx, id, worker.step)
}

func (w *protectedRedisFenceWorker) step(ctx context.Context) error {
	engine := engineForGroup(w.group)
	if engine == nil || w.tracker.OldestBackupForGroup(w.groupID) != 0 {
		return nil
	}
	if blocked, _ := lockResolverLSMBackpressured(w.group.Store); blocked {
		return nil
	}
	view := engine.Status()
	if !protectedRedisFenceReplicaReady(view) {
		return nil
	}
	witness, err := w.witness(ctx, view)
	if err != nil {
		return err
	}
	serving, err := readMigrationServingState(ctx, w.group.Store)
	if err != nil {
		return err
	}
	var result error
	for _, owner := range serving.Ownership {
		if eligibleProtectedRedisFenceOwner(owner, w.groupID) {
			result = errors.Join(result, w.stepOwner(ctx, view, witness, owner))
		}
	}
	return result
}

func protectedRedisFenceReplicaReady(view raftengine.Status) bool {
	return view.Term != 0 && view.ConfigurationIndex != 0 && !view.PendingConfChange &&
		(view.State == raftengine.StateLeader || view.State == raftengine.StateFollower)
}

func eligibleProtectedRedisFenceOwner(owner store.MigrationOwnershipState, group uint64) bool {
	return owner.LocalGroupID == group && owner.Role == store.MigrationOwner &&
		!owner.Staged && owner.JobID != 0 && owner.MinWriteTSExclusive != 0
}

func (w *protectedRedisFenceWorker) witness(ctx context.Context, view raftengine.Status) (raftbootstrap.Witness, error) {
	policy, _, err := store.ReadRoutePolicy(ctx, w.store)
	if err != nil {
		return raftbootstrap.Witness{}, errors.WithStack(err)
	}
	witness, err := policy.Witness()
	if err != nil || witness.Group != w.groupID || witness.ConfigurationIndex != view.ConfigurationIndex {
		return raftbootstrap.Witness{}, errors.Join(ErrRedisFenceGCUnsafe, err)
	}
	return witness, nil
}

func (w *protectedRedisFenceWorker) stepOwner(ctx context.Context, view raftengine.Status, witness raftbootstrap.Witness,
	owner store.MigrationOwnershipState,
) error {
	decision, err := w.resolve(ctx, owner.JobID)
	if err != nil {
		return err
	}
	id := raftbootstrap.Identity{Group: witness.Group, Cluster: witness.Cluster}
	scope, err := ProtectedRedisFenceGCScope(id, owner, decision)
	if err != nil {
		return err
	}
	cursor := w.cursors[scope]
	if cursor == nil {
		cursor = &protectedRedisFenceCursors{}
		w.cursors[scope] = cursor
	}
	var retire func() error
	if view.State == raftengine.StateLeader {
		retire = func() error { return w.retirePage(ctx, view, witness, owner, scope, cursor) }
	}
	return runProtectedRedisFencePhases(retire, func() error {
		return w.collectPage(ctx, view, id, owner, scope, cursor)
	})
}

func runProtectedRedisFencePhases(retire, collect func() error) error {
	var retirementErr error
	if retire != nil {
		retirementErr = retire()
		if retirementErr != nil && !errors.Is(retirementErr, ErrRedisFenceGCUnsafe) {
			return retirementErr
		}
	}
	return errors.Join(retirementErr, collect())
}

func (w *protectedRedisFenceWorker) collectPage(ctx context.Context, view raftengine.Status, id raftbootstrap.Identity,
	owner store.MigrationOwnershipState, scope [sha256.Size]byte, cursor *protectedRedisFenceCursors,
) error {
	page, err := w.store.PlanProtectedRedisFenceGC(ctx, cursor.physical, owner.MinWriteTSExclusive, true, func(key []byte) bool {
		return protectedRedisFenceKeyOwned(key, owner)
	})
	if err != nil {
		return errors.WithStack(err)
	}
	candidates := page.Candidates
	if len(candidates) > 0 {
		if err := w.reclaimPage(ctx, view, id, owner, scope, candidates); err != nil {
			return err
		}
	}
	cursor.physical = page.Cursor
	return nil
}

func verifyProtectedRedisFenceMembers(ctx context.Context, engine raftengine.Engine, view raftengine.Status, leader bool) error {
	verifier, ok := engine.(interface {
		VerifyProtectedRedisFenceGC(context.Context, uint64, bool) (uint64, error)
	})
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	attempt, cancel := context.WithTimeout(ctx, redisFenceGCWorkTimeout)
	defer cancel()
	index, err := verifier.VerifyProtectedRedisFenceGC(attempt, view.Term, leader)
	if err != nil {
		return errors.WithStack(err)
	}
	if index != view.ConfigurationIndex {
		return errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	return nil
}

func (w *protectedRedisFenceWorker) retirePage(ctx context.Context, view raftengine.Status, witness raftbootstrap.Witness,
	owner store.MigrationOwnershipState, scope [sha256.Size]byte, cursor *protectedRedisFenceCursors,
) error {
	progress, err := w.store.ProtectedRedisFenceGCProgress(ctx, scope)
	if err != nil {
		return errors.WithStack(err)
	}
	if cursor.sequence != progress.Sequence {
		cursor.logical, cursor.sequence = progress.Cursor, progress.Sequence
	}
	page, err := w.store.PlanProtectedRedisFenceGC(ctx, cursor.logical, owner.MinWriteTSExclusive, false, func(key []byte) bool {
		return protectedRedisFenceKeyOwned(key, owner)
	})
	if err != nil {
		return errors.WithStack(err)
	}
	candidates := page.Candidates
	if len(candidates) == 0 {
		cursor.logical = page.Cursor
		return nil
	}
	engine := engineForGroup(w.group)
	if err := verifyProtectedRedisFenceMembers(ctx, engine, view, true); err != nil {
		return err
	}
	owned, finish, err := w.admit(ctx, witness.Group, AdmissionMaintenance)
	if err != nil {
		return errors.WithStack(err)
	}
	cmd := ProtectedRedisFenceGCCommand{Witness: witness, Term: view.Term, RouteID: owner.RouteID, JobID: owner.JobID,
		Batch: store.ProtectedRedisFenceGCBatch{
			Operation: sha256.Sum256(binary.BigEndian.AppendUint64(scope[:], progress.Sequence)), Scope: scope,
			WriteFloor: owner.MinWriteTSExclusive, ExpectedSequence: progress.Sequence, NextCursor: page.Cursor, Candidates: candidates,
		},
	}
	receipt, err := w.proposeRetirement(owned, view, cmd)
	if err := errors.Join(err, finish(err)); err != nil {
		return err
	}
	cursor.logical, cursor.sequence = receipt.Progress.Cursor, receipt.Progress.Sequence
	return nil
}

func (w *protectedRedisFenceWorker) proposeRetirement(ctx context.Context, view raftengine.Status,
	cmd ProtectedRedisFenceGCCommand,
) (store.ProtectedRedisFenceGCReceipt, error) {
	proposer, ok := w.group.Proposer().(raftengine.TermFencedProposer)
	if !ok {
		return store.ProtectedRedisFenceGCReceipt{}, errors.WithStack(store.ErrNotSupported)
	}
	raw, err := MarshalProtectedRedisFenceGC(cmd)
	if err != nil {
		return store.ProtectedRedisFenceGCReceipt{}, err
	}
	attempt, cancel := context.WithTimeout(raftengine.WithProposalConfigurationFence(ctx, view.ConfigurationIndex), redisFenceGCWorkTimeout)
	defer cancel()
	result, err := proposer.ProposeIfTerm(attempt, view.Term, raw)
	if err != nil {
		return store.ProtectedRedisFenceGCReceipt{}, errors.WithStack(err)
	}
	if result == nil {
		return store.ProtectedRedisFenceGCReceipt{}, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
	switch response := result.Response.(type) {
	case error:
		return store.ProtectedRedisFenceGCReceipt{}, errors.WithStack(response)
	case store.ProtectedRedisFenceGCReceipt:
		return response, nil
	default:
		return store.ProtectedRedisFenceGCReceipt{}, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
}

func (w *protectedRedisFenceWorker) reclaimPage(ctx context.Context,
	view raftengine.Status, id raftbootstrap.Identity, owner store.MigrationOwnershipState,
	scope [sha256.Size]byte, candidates []store.RedisFenceRetirement,
) error {
	engine := engineForGroup(w.group)
	if err := verifyProtectedRedisFenceMembers(ctx, engine, view, false); err != nil {
		return err
	}
	return errors.WithStack(w.store.ReclaimProtectedRedisFenceGC(ctx, candidates, scope, func(ctx context.Context) (func(), error) {
		current := engine.Status()
		if engineForGroup(w.group) != engine || !protectedRedisFenceReplicaReady(current) || current.Term != view.Term ||
			current.ConfigurationIndex != view.ConfigurationIndex {
			return nil, errors.WithStack(ErrRedisFenceGCUnsafe)
		}
		if err := w.checkReclamationScope(ctx, id, owner, scope); err != nil {
			return nil, err
		}
		return lockProtectedFencePins(w.tracker, id.Group, candidates)
	}))
}

func lockProtectedFencePins(tracker *ActiveTimestampTracker, group uint64, candidates []store.RedisFenceRetirement) (func(), error) {
	if tracker == nil {
		return nil, errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	tracker.mu.Lock()
	if oldestBackupTimestamp(tracker.backupPins, group, true, time.Now()) != 0 {
		tracker.mu.Unlock()
		return nil, errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	oldest := oldestReadTimestamp(tracker.active)
	for _, version := range candidates {
		if oldest != 0 && version.CommitTS >= oldest {
			tracker.mu.Unlock()
			return nil, errors.WithStack(ErrRedisFenceGCUnsafe)
		}
	}
	return tracker.mu.Unlock, nil
}

func (w *protectedRedisFenceWorker) checkReclamationScope(ctx context.Context, id raftbootstrap.Identity,
	owner store.MigrationOwnershipState, scope [sha256.Size]byte,
) error {
	journal, err := openReplicatedPinJournal(ctx, w.group.Store)
	if err != nil {
		return errors.WithStack(err)
	}
	if journal.snapshot().Pins.oldest() != 0 {
		return errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	serving, err := readMigrationServingState(ctx, w.group.Store)
	if err != nil {
		return err
	}
	currentOwner, err := generationOwnerByRoute(serving, id.Group, owner.RouteID)
	if err != nil {
		return errors.Join(ErrRedisFenceGCUnsafe, err)
	}
	decision, err := distribution.ParticipantCommit(ctx, w.store, currentOwner.JobID)
	if err != nil {
		return errors.WithStack(err)
	}
	digest, err := ProtectedRedisFenceGCScope(id, currentOwner, decision)
	if err != nil || digest != scope {
		return errors.Join(ErrRedisFenceGCUnsafe, err)
	}
	return nil
}
