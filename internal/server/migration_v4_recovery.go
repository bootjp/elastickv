package server

import (
	"bytes"
	"context"
	"sync"

	"github.com/bootjp/elastickv/adapter"
	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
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
		if engine := root.SnapshotEngine(); engine == nil || engine.State() != raftengine.StateLeader {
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

func readProtectedV4AbortPage(ctx context.Context, root *clusterbootstrap.GroupRuntime, catalog *distribution.CatalogStore,
	cursor uint64,
) ([]distribution.MigrationAbort, error) {
	engine := root.SnapshotEngine()
	if engine == nil {
		return nil, errors.WithStack(raftengine.ErrNotLeader)
	}
	owned, op, err := root.BootstrapDomain.Admission.Begin(ctx, raftadmission.Catalog)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer op.CancelAndJoin()
	if _, err := v4CatalogReadTerm(owned, engine); err != nil {
		return nil, err
	}
	page, err := catalog.ScanMigrationAbortsAt(owned, root.Store.LastCommitTS(), cursor)
	if err := clusterbootstrap.FinishBootstrapIngress(op, err); err != nil {
		return nil, errors.WithStack(err)
	}
	return page, nil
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
		engine := root.SnapshotEngine()
		if engine == nil {
			return empty, errors.WithStack(raftengine.ErrNotLeader)
		}
		owned, op, err := root.BootstrapDomain.Admission.Begin(ctx, raftadmission.Catalog)
		if err != nil {
			return empty, errors.WithStack(err)
		}
		defer op.CancelAndJoin()
		if _, err := v4CatalogReadTerm(owned, engine); err != nil {
			return empty, err
		}
		abort, err := readV4CatalogAbort(owned, root.Store, job)
		if err := clusterbootstrap.FinishBootstrapIngress(op, err); err != nil {
			return empty, errors.WithStack(err)
		}
		return abort, nil
	}
}
