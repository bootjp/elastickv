package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"sync"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newProtectedV4AbortRecovery(root *clusterbootstrap.GroupRuntime, catalog *distribution.CatalogStore,
	runtimes []*clusterbootstrap.GroupRuntime,
) func(context.Context) error {
	if root.BootstrapDomain == nil {
		return nil
	}
	groups := make(map[uint64]*clusterbootstrap.GroupRuntime, len(runtimes))
	for _, rt := range runtimes {
		if rt != nil && rt.BootstrapDomain != nil {
			groups[rt.Spec.ID] = rt
		}
	}
	var cursor uint64
	var serial sync.Mutex
	return func(ctx context.Context) error {
		serial.Lock()
		defer serial.Unlock()
		if !hasLocalV4AbortParticipant(groups) {
			return nil
		}
		decisions, err := readProtectedV4AbortPage(ctx, root, catalog, cursor)
		if err != nil {
			return err
		}
		if len(decisions) == 0 {
			cursor = 0
			return nil
		}
		var result error
		for _, abort := range decisions {
			result = errors.Join(result, recoverLocalV4Abort(ctx, root, groups[abort.Cut.Source.GroupID], abort))
			result = errors.Join(result, recoverLocalV4Abort(ctx, root, groups[abort.Cut.TargetGroup], abort))
			cursor = abort.Cut.JobID
		}
		return result
	}
}

func hasLocalV4AbortParticipant(groups map[uint64]*clusterbootstrap.GroupRuntime) bool {
	for _, rt := range groups {
		if engine := rt.SnapshotEngine(); engine != nil && engine.State() == raftengine.StateLeader {
			return true
		}
	}
	return false
}

func readProtectedV4AbortPage(ctx context.Context, root *clusterbootstrap.GroupRuntime, catalog *distribution.CatalogStore,
	cursor uint64,
) ([]distribution.MigrationAbort, error) {
	owned, finish, at, err := beginProtectedV4AbortRead(ctx, root)
	if err != nil {
		return nil, err
	}
	page, err := catalog.ScanMigrationAbortsAt(owned, at, cursor)
	if err := finish(err); err != nil {
		return nil, errors.WithStack(err)
	}
	return page, nil
}

// Each production node hosts a catalog replica. Its native Recovery barrier
// makes the immutable decision available even when another node leads catalog
// Raft. Public business reads still require catalog leadership.
func beginProtectedV4AbortRead(ctx context.Context, root *clusterbootstrap.GroupRuntime) (context.Context, func(error) error, uint64, error) {
	engine := root.SnapshotEngine()
	reader, ok := engine.(bootstrapRecoveryReader)
	if !ok {
		return nil, nil, 0, errors.WithStack(store.ErrNotSupported)
	}
	owned, finish, err := root.BootstrapDomain.Admission.Enter(ctx, raftadmission.Recovery, root.Spec.ID)
	if err != nil {
		return nil, nil, 0, errors.WithStack(err)
	}
	if _, err := reader.RecoveryLinearizableRead(owned); err != nil {
		return nil, nil, 0, errors.Join(err, finish(err))
	}
	if root.SnapshotEngine() != engine {
		err := errors.WithStack(raftengine.ErrStaleAdmissionTerm)
		return nil, nil, 0, errors.Join(err, finish(err))
	}
	return owned, finish, root.Store.LastCommitTS(), nil
}

func recoverLocalV4Abort(ctx context.Context, root, rt *clusterbootstrap.GroupRuntime, abort distribution.MigrationAbort) error {
	if rt == nil {
		return nil
	}
	engine := rt.SnapshotEngine()
	if engine == nil || engine.State() != raftengine.StateLeader {
		return nil
	}
	meta, ok := rt.Store.(store.RaftControlMetadataStore)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	// A published local receipt and its cleanup are one indexed write.
	// The catalog decision is immutable, so an existing receipt can skip Raft.
	prior, err := store.ReadV4ParticipantAbort(ctx, meta, abort.Cut.JobID)
	if !errors.Is(err, store.ErrKeyNotFound) {
		if err != nil {
			return errors.WithStack(err)
		}
		expected, err := abort.MarshalBinary()
		if err != nil || !bytes.Equal(prior, expected) {
			return errors.Join(store.ErrMigrationOwnership, err)
		}
		return nil
	}
	participant := adapter.NewInternalWithEngine(nil, engine, nil, nil,
		adapter.WithInternalStore(rt.Store), adapter.WithInternalMigrationProposer(engine),
		adapter.WithInternalMigrationExportRouting(rt.Spec.ID, nil))
	return errors.WithStack(participant.PublishV4Abort(ctx, abort.Cut.JobID, protectedV4AbortResolver(root), rt.BootstrapDomain.OperationAdmission))
}

func protectedV4AbortResolver(root *clusterbootstrap.GroupRuntime) func(context.Context, uint64) (distribution.MigrationAbort, error) {
	return func(ctx context.Context, job uint64) (distribution.MigrationAbort, error) {
		var empty distribution.MigrationAbort
		owned, finish, at, err := beginProtectedV4AbortRead(ctx, root)
		if err != nil {
			return empty, err
		}
		catalog := distribution.NewCatalogStore(root.Store)
		abort, found, err := catalog.MigrationAbortAt(owned, job, at)
		if err == nil && !found {
			err = distribution.ErrMigrationDecision
		}
		if err := finish(err); err != nil {
			return empty, errors.WithStack(err)
		}
		return abort, nil
	}
}

// newProtectedV4Abandon authorizes the existing operator RPC to write an
// explicit terminal decision. Participant rollback remains the runner's work.
func newProtectedV4Abandon(root *clusterbootstrap.GroupRuntime, catalog *distribution.CatalogStore,
	routes *distribution.Engine, coord kv.Coordinator,
) func(context.Context, uint64) error {
	if root.BootstrapDomain == nil {
		return nil
	}
	return func(ctx context.Context, job uint64) error {
		owned, op, err := root.BootstrapDomain.Admission.Begin(ctx, raftadmission.Catalog)
		if err != nil {
			return errors.WithStack(status.Error(codes.Unavailable, "protected catalog admission is closed"))
		}
		defer op.CancelAndJoin()
		err = abandonProtectedV4Job(owned, root, catalog, routes, coord, job)
		return errors.WithStack(clusterbootstrap.FinishBootstrapIngress(op, err))
	}
}

func abandonProtectedV4Job(ctx context.Context, root *clusterbootstrap.GroupRuntime,
	catalog *distribution.CatalogStore, routes *distribution.Engine, coord kv.Coordinator, job uint64,
) error {
	engine := root.SnapshotEngine()
	if engine == nil {
		return errors.WithStack(raftengine.ErrNotLeader)
	}
	if _, err := v4CatalogReadTerm(ctx, engine); err != nil {
		return err
	}
	at := root.Store.LastCommitTS()
	pending, err := recoverV4AbandonReservation(ctx, catalog, job, at)
	if err != nil || !pending {
		return err
	}
	intent, operation, err := buildV4CatalogAbortIntent(ctx, routes, root.Spec.ID, coord, at, job)
	if err != nil {
		return err
	}
	_, err = proposeV4CatalogAbort(ctx, root, intent, operation)
	if !errors.IsAny(err, errV4CatalogRejected, kv.ErrTransactionOutcomeUnknown) {
		return err
	}
	return reconcileV4CatalogAbort(ctx, root, engine, catalog, job, err)
}

func recoverV4AbandonReservation(ctx context.Context, catalog *distribution.CatalogStore, job, at uint64) (bool, error) {
	if aborted, err := checkV4CatalogAbortDecision(ctx, catalog, job, at); aborted || err != nil {
		return false, err
	}
	_, _, err := catalog.RecoverMigrationAt(ctx, job, at)
	if errors.Is(err, store.ErrKeyNotFound) {
		return false, errors.Join(distribution.ErrCatalogSplitJobNotFound, err)
	}
	return err == nil, errors.WithStack(err)
}

func checkV4CatalogAbortDecision(ctx context.Context, catalog *distribution.CatalogStore, job, at uint64) (bool, error) {
	if _, aborted, err := catalog.MigrationAbortAt(ctx, job, at); err != nil || aborted {
		return aborted, errors.WithStack(err)
	}
	// Committed jobs remain terminal even after a later split moves or
	// fences the target route. A current-route lookup would lose that fact.
	if _, committed, err := catalog.MigrationDecisionAt(ctx, job, at); err != nil {
		return false, errors.WithStack(err)
	} else if committed {
		return false, errors.WithStack(distribution.ErrCatalogSplitJobCannotAbandon)
	}
	return false, nil
}

func reconcileV4CatalogAbort(ctx context.Context, root *clusterbootstrap.GroupRuntime, engine raftengine.Engine,
	catalog *distribution.CatalogStore, job uint64, proposalErr error,
) error {
	if _, err := v4CatalogReadTerm(ctx, engine); err != nil {
		return errors.Join(proposalErr, err)
	}
	aborted, err := checkV4CatalogAbortDecision(ctx, catalog, job, root.Store.LastCommitTS())
	switch {
	case aborted || errors.Is(err, distribution.ErrCatalogSplitJobCannotAbandon):
		return err
	case err != nil:
		return errors.Join(proposalErr, err)
	case errors.Is(proposalErr, kv.ErrTransactionOutcomeUnknown):
		return proposalErr
	default:
		return errors.WithStack(distribution.ErrCatalogSplitJobConflict)
	}
}

func buildV4CatalogAbortIntent(ctx context.Context, routes *distribution.Engine, rootGroup uint64, coord kv.Coordinator, at, job uint64,
) (kv.MigrationV4CatalogCommand, raftbootstrap.OperationID, error) {
	var intent kv.MigrationV4CatalogCommand
	var op raftbootstrap.OperationID
	route, version, found := routes.GetRouteWithVersion(distribution.CatalogVersionKey())
	if !found || route.GroupID != rootGroup || route.State != distribution.RouteStateActive || route.RouteID == 0 || version == 0 {
		return intent, op, errors.WithStack(distribution.ErrCatalogSplitJobConflict)
	}
	ts, err := kv.NextTimestampAfterThrough(ctx, coord, at, "protected migration ABORT")
	if err != nil {
		return intent, op, errors.WithStack(err)
	}
	intent = kv.MigrationV4CatalogCommand{CatalogRouteID: route.RouteID, ExpectedVersion: version, CommitTS: ts, AbortJobID: job}
	raw, err := kv.MarshalMigrationV4CatalogCommand(intent)
	if err != nil {
		return intent, op, errors.WithStack(err)
	}
	digest := sha256.Sum256(raw)
	copy(op[:], digest[:])
	return intent, op, nil
}
