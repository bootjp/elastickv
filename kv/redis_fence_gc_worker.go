package kv

import (
	"bytes"
	"context"
	"log/slog"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

type redisFenceGCWorkerStore interface {
	store.RedisFenceGCStateReader
	PlanRedisFenceGC(context.Context, []byte, bool) (store.RedisFenceGCPage, error)
	ReclaimRedisFenceGC(context.Context, []store.RedisFenceRetirement) error
}

const redisFenceGCInterval = 2 * time.Second
const redisFenceGCWorkTimeout = 500 * time.Millisecond

// RunRedisFenceGC runs on each upgraded replica of the data group.
// Only the settled leader proposes logical work; physical cleanup uses each
// replica's retention floor and is restarted from the beginning after a crash.
func RunRedisFenceGC(ctx context.Context, groupID uint64, group *ShardGroup, catalogGroupID uint64) {
	var physicalCursor []byte
	runRedisFenceGCTicker(ctx, groupID, func(ctx context.Context) error {
		return runRedisFenceGCStep(ctx, group, &physicalCursor, catalogGroupID)
	})
}

func runRedisFenceGCTicker(ctx context.Context, groupID uint64, step func(context.Context) error) {
	ticker := time.NewTicker(redisFenceGCInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		// Pebble scanning has its own row/time budget. Keep the scan under
		// the parent lifetime so a slow Next cannot expire the proposal's
		// deadline after work has already been collected.
		err := step(ctx)
		if err != nil && !errors.Is(err, ErrRedisFenceGCUnsafe) && ctx.Err() == nil {
			slog.DebugContext(ctx, "Redis fence GC yielded", "group_id", groupID, "error", err)
		}
	}
}

func runRedisFenceGCStep(ctx context.Context, group *ShardGroup, physicalCursor *[]byte, catalogGroupID uint64) error {
	st, ok := group.Store.(redisFenceGCWorkerStore)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	if blocked, _ := lockResolverLSMBackpressured(group.Store); blocked {
		return nil
	}
	if lockResolverRaftReady(engineForGroup(group)) {
		if err := stepRedisFenceGCLeader(ctx, group, st, catalogGroupID); err != nil && !errors.Is(err, ErrRedisFenceGCUnsafe) {
			return err
		}
	}
	page, err := st.PlanRedisFenceGC(ctx, *physicalCursor, true)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := reclaimRedisFenceGCPage(ctx, group, st, page); err != nil {
		return err
	}
	*physicalCursor = page.Cursor
	return nil
}

func reclaimRedisFenceGCPage(ctx context.Context, group *ShardGroup, st redisFenceGCWorkerStore, page store.RedisFenceGCPage) error {
	if len(page.Candidates) == 0 {
		return nil
	}
	verifier, ok := group.Engine.(interface {
		VerifyRedisFenceGCReplicas(context.Context, uint64) (uint64, error)
	})
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	term := group.Engine.Status().Term
	verifyCtx, cancel := context.WithTimeout(ctx, redisFenceGCWorkTimeout)
	index, err := verifier.VerifyRedisFenceGCReplicas(verifyCtx, term)
	cancel()
	if err != nil {
		return errors.Wrap(err, "confirm Redis fence GC support before physical reclamation")
	}
	view := group.Engine.Status()
	if view.Term != term || view.ConfigurationIndex != index || view.PendingConfChange {
		return errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	return errors.WithStack(st.ReclaimRedisFenceGC(ctx, page.Candidates))
}

func stepRedisFenceGCLeader(ctx context.Context, group *ShardGroup, st redisFenceGCWorkerStore, catalogGroupID uint64) error {
	engine := engineForGroup(group)
	status := engine.Status()
	if status.State != raftengine.StateLeader || status.Term == 0 {
		return nil
	}
	current, err := st.RedisFenceGCProgress(ctx)
	if err != nil {
		return errors.WithStack(err)
	}
	cmd, needed, err := planRedisFenceGCCommand(ctx, st, current)
	if err != nil || !needed {
		return err
	}
	cmd.CatalogGroupID = catalogGroupID
	proposeCtx, cancel := context.WithTimeout(ctx, redisFenceGCWorkTimeout)
	defer cancel()
	return proposeRedisFenceGCCommand(proposeCtx, group, status.Term, cmd)
}

func planRedisFenceGCCommand(ctx context.Context, st redisFenceGCWorkerStore, current store.RedisFenceGCProgress) (store.RedisFenceGCBatch, bool, error) {
	cmd := store.RedisFenceGCBatch{ExpectedSequence: current.Sequence}
	if current.Sequence == 0 {
		return cmd, true, nil
	}
	page, err := st.PlanRedisFenceGC(ctx, current.Cursor, false)
	if err != nil {
		return cmd, false, errors.WithStack(err)
	}
	cmd.NextCursor = page.Cursor
	cmd.Candidates = page.Candidates
	return cmd, len(cmd.Candidates) != 0 || !bytes.Equal(current.Cursor, cmd.NextCursor), nil
}

func proposeRedisFenceGCCommand(ctx context.Context, group *ShardGroup, term uint64, cmd store.RedisFenceGCBatch) error {
	capabilities, ok := group.Engine.(interface {
		VerifyRedisFenceGC(context.Context, uint64) (uint64, error)
	})
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	index, err := capabilities.VerifyRedisFenceGC(ctx, term)
	if err != nil {
		return errors.Wrap(err, "confirm Redis fence GC support on all Raft replicas")
	}
	cmd.ConfigurationIndex = index
	_, err = submitRedisFenceGCResult(ctx, group, term, cmd)
	return err
}

func submitRedisFenceGCResult(ctx context.Context, group *ShardGroup, term uint64, cmd store.RedisFenceGCBatch) (any, error) {
	proposer, ok := group.Proposer().(raftengine.TermFencedProposer)
	if !ok {
		return nil, errors.WithStack(store.ErrNotSupported)
	}
	raw, err := marshalRedisFenceGC(cmd)
	if err != nil {
		return nil, err
	}
	res, err := proposer.ProposeIfTerm(raftengine.WithProposalConfigurationFence(ctx, cmd.ConfigurationIndex), term, raw)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if res == nil {
		return nil, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
	switch response := res.Response.(type) {
	case store.RedisFenceGCProgress, store.LegacyRedisFenceReceipt:
		return response, nil
	case error:
		return nil, errors.WithStack(response)
	default:
		return nil, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
}
