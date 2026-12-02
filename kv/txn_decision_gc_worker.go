package kv

import (
	"context"
	"encoding/json"
	"log/slog"
	"math"
	"slices"
	"time"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
)

type txnDecisionGCWorkerStore interface {
	store.TxnDecisionGCReader
	store.RetentionController
	PlanTxnDecisionGC(context.Context, []byte, uint64, bool) (store.TxnDecisionGCPage, error)
	ReclaimTxnDecisionGC(context.Context, []store.InternalRecordTombstone, func() error) (store.TxnDecisionGCReclaimResult, error)
}

type txnDecisionGCWorker struct {
	ids     []uint64
	groups  map[uint64]*ShardGroup
	ceiling uint64
	cursors map[uint64][]byte
	tracker *ActiveTimestampTracker
}

// ValidateTxnDecisionGCRoster keeps the same complete set of groups available
// on restart. All transactions have used this roster since cluster creation
// (or since the last offline reconciliation of removed groups).
func ValidateTxnDecisionGCRoster(ctx context.Context, ids []uint64, groups map[uint64]*ShardGroup) error {
	for _, id := range ids {
		g := groups[id]
		if g == nil || g.Store == nil {
			return errors.New("transaction decision GC requires local replicas of all data groups")
		}
		state, err := readTxnDecisionGC(ctx, g.Store)
		if err != nil {
			return err
		}
		if len(state.Groups) != 0 && !slices.Equal(state.Groups, ids) {
			return errors.New("configured Raft groups differ from the persisted transaction decision GC roster")
		}
	}
	return nil
}

// RunTxnDecisionGC runs for a fixed data-group roster. Every process has a local
// replica of every data group. Each group leader proposes its own steps, so
// no process has to lead more than one group. A local follower can provide an
// already-committed, irreversible receipt even when the remote leader changes.
func RunTxnDecisionGC(ctx context.Context, ids []uint64, groups map[uint64]*ShardGroup, ceiling uint64, tracker *ActiveTimestampTracker) {
	w := txnDecisionGCWorker{ids: ids, groups: groups, ceiling: ceiling, cursors: make(map[uint64][]byte), tracker: tracker}
	tick := time.NewTicker(redisFenceGCInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		for _, id := range w.ids {
			work, cancel := context.WithTimeout(ctx, redisFenceGCWorkTimeout)
			err := w.step(work, id)
			cancel()
			if err != nil && ctx.Err() == nil && !errors.IsAny(err, errTxnDecisionGCPending, ErrRedisFenceGCUnsafe) {
				slog.DebugContext(ctx, "transaction decision GC yielded", "group_id", id, "error", err)
			}
		}
	}
}

func (w *txnDecisionGCWorker) step(ctx context.Context, id uint64) error {
	if len(w.ids) == 0 {
		return errors.WithStack(errTxnDecisionGCArgument)
	}
	group := w.groups[id]
	if group == nil || group.Engine == nil {
		return errors.WithStack(store.ErrNotSupported)
	}
	if blocked, _ := lockResolverLSMBackpressured(group.Store); blocked {
		return nil
	}
	state, err := readTxnDecisionGC(ctx, group.Store)
	if err != nil {
		return err
	}
	if lockResolverRaftReady(group.Engine) {
		if err := w.stepLeader(ctx, id, group, state); err != nil && !errors.IsAny(err, errTxnDecisionGCPending, ErrRedisFenceGCUnsafe) {
			return err
		}
	}
	return w.reclaim(ctx, id, group, state.RetiredThrough())
}

func (w *txnDecisionGCWorker) stepLeader(ctx context.Context, id uint64, group *ShardGroup, state store.TxnDecisionGCState) error {
	st, ok := group.Store.(txnDecisionGCWorkerStore)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	cmd, err := w.plan(ctx, id, state)
	if err != nil || cmd.Phase == 0 {
		return err
	}
	if cmd.Phase == txnDecisionGCSweep {
		page, err := st.PlanTxnDecisionGC(ctx, state.Cursor, cmd.Floor, false)
		if err != nil {
			return errors.WithStack(err)
		}
		cmd.ExpectedCursor, cmd.NextCursor, cmd.Candidates = state.Cursor, page.Cursor, page.Candidates
	}
	confirmed, err := w.confirmReplicas(ctx, id)
	if err != nil {
		return err
	}
	return proposeTxnDecisionGC(ctx, group, cmd, confirmed)
}

func (w *txnDecisionGCWorker) plan(ctx context.Context, id uint64, state store.TxnDecisionGCState) (txnDecisionGCCommand, error) {
	states, err := w.readStates(ctx)
	if err != nil {
		return txnDecisionGCCommand{}, err
	}
	root := states[0]
	cmd := txnDecisionGCCommand{Floor: root.Floor, Groups: w.ids, RequireMigrationIdle: true}
	if next := w.nextFloor(id, states); next > root.Floor {
		cmd.Phase, cmd.Floor = txnDecisionGCClose, next
		return cmd, nil
	}
	switch {
	case root.Floor > state.Floor:
		if root.Floor > w.retainedFloor() {
			return txnDecisionGCCommand{}, errors.WithStack(errTxnDecisionGCPending)
		}
		cmd.Phase = txnDecisionGCClose
		return cmd, nil
	case state.Floor == 0 || state.Floor != root.Floor || state.Done:
		return txnDecisionGCCommand{}, nil
	default:
		return w.planRetirement(ctx, cmd, state, states)
	}
}

func (w *txnDecisionGCWorker) planRetirement(ctx context.Context, cmd txnDecisionGCCommand, state store.TxnDecisionGCState, states []store.TxnDecisionGCState) (txnDecisionGCCommand, error) {
	if state.DrainedIndex == 0 {
		cmd.Phase = txnDecisionGCDrain
		return cmd, nil
	}
	if w.legacyBackupPinned() {
		return txnDecisionGCCommand{}, errors.WithStack(errTxnDecisionGCPending)
	}
	if err := verifyInternalRecordGCSplitJobsIdle(ctx, w.groups[w.ids[0]].Store); err != nil {
		return txnDecisionGCCommand{}, err
	}
	for _, id := range w.ids {
		if err := verifyInternalRecordGCMigrationGuardsIdle(ctx, w.groups[id].Store); err != nil {
			return txnDecisionGCCommand{}, err
		}
	}
	isRetired := state.RetiredIndex != 0
	cmd.Phase = txnDecisionGCRetire
	if isRetired {
		cmd.Phase = txnDecisionGCSweep
	}
	cmd.Evidence = w.committedEvidence(states, cmd.Floor, isRetired)
	if len(cmd.Evidence) == 0 {
		return txnDecisionGCCommand{}, errors.WithStack(errTxnDecisionGCPending)
	}
	return cmd, nil
}

func (w *txnDecisionGCWorker) legacyBackupPinned() bool {
	return w.tracker != nil && slices.ContainsFunc(w.ids, func(id uint64) bool {
		return w.tracker.OldestBackupForGroup(id) != 0
	})
}

func (w *txnDecisionGCWorker) nextFloor(id uint64, states []store.TxnDecisionGCState) uint64 {
	if id != w.ids[0] || !txnDecisionGCAllDone(states, states[0].Floor) {
		return 0
	}
	retained := w.retainedFloor()
	if retained == 0 {
		return 0
	}
	// Reads at MinRetainedTS are still valid. Retire only older starts.
	floor := retained - 1
	if w.ceiling != 0 {
		floor = min(floor, w.ceiling)
	}
	return floor
}

func (w *txnDecisionGCWorker) retainedFloor() uint64 {
	floor := uint64(math.MaxUint64 - 1)
	for _, id := range w.ids {
		st := w.groups[id].Store
		retention, ok := st.(store.RetentionController)
		if !ok {
			return 0
		}
		floor = min(floor, retention.MinRetainedTS(), st.LastCommitTS())
	}
	return floor
}

func (w *txnDecisionGCWorker) readStates(ctx context.Context) ([]store.TxnDecisionGCState, error) {
	states := make([]store.TxnDecisionGCState, 0, len(w.ids))
	for _, id := range w.ids {
		group := w.groups[id]
		if group == nil || group.Engine == nil {
			return nil, errors.WithStack(store.ErrNotSupported)
		}
		state, err := readTxnDecisionGC(ctx, group.Store)
		if err != nil {
			return nil, err
		}
		if len(state.Groups) != 0 && !slices.Equal(state.Groups, w.ids) {
			return nil, errors.WithStack(errTxnDecisionGCArgument)
		}
		states = append(states, state)
	}
	return states, nil
}

func txnDecisionGCAllDone(states []store.TxnDecisionGCState, floor uint64) bool {
	for _, state := range states {
		if floor != 0 && (state.Floor != floor || !state.Done) {
			return false
		}
	}
	return true
}

func (w *txnDecisionGCWorker) committedEvidence(states []store.TxnDecisionGCState, floor uint64, retired bool) []txnDecisionGCEvidence {
	result := make([]txnDecisionGCEvidence, 0, len(states))
	for i, state := range states {
		index := state.DrainedIndex
		if retired {
			index = state.RetiredIndex
		}
		id := w.ids[i]
		if state.Floor != floor || index == 0 || w.groups[id].Engine.Status().AppliedIndex < index {
			return nil
		}
		result = append(result, txnDecisionGCEvidence{Group: id, Index: index})
	}
	return result
}

func proposeTxnDecisionGC(ctx context.Context, group *ShardGroup, cmd txnDecisionGCCommand, confirmed raftengine.Status) error {
	cmd.ConfigurationIndex = confirmed.ConfigurationIndex
	ctx = raftengine.WithProposalConfigurationFence(ctx, confirmed.ConfigurationIndex)
	proposer, ok := group.Proposer().(raftengine.TermFencedProposer)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	payload, err := json.Marshal(cmd)
	if err != nil || len(payload) > maxTxnDecisionGCWire {
		return errors.Join(errTxnDecisionGCArgument, err)
	}
	result, err := proposer.ProposeIfTerm(ctx, confirmed.Term, prependByte(raftEncodeTxnDecisionGC, payload))
	if err != nil || result == nil {
		return errors.Join(ErrTransactionOutcomeUnknown, err)
	}
	if result.Response == nil {
		return nil
	}
	if verdict, ok := result.Response.(error); ok {
		return errors.WithStack(verdict)
	}
	return errors.WithStack(ErrRaftEntryApply)
}

func (w *txnDecisionGCWorker) reclaim(ctx context.Context, id uint64, group *ShardGroup, floor uint64) error {
	if floor == 0 {
		return nil
	}
	st, ok := group.Store.(txnDecisionGCWorkerStore)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	page, err := st.PlanTxnDecisionGC(ctx, w.cursors[id], min(floor, st.MinRetainedTS()), true)
	if err != nil {
		return errors.WithStack(err)
	}
	if len(page.Candidates) != 0 {
		witnesses, err := w.probeReplicaRoster(ctx)
		if err != nil {
			return err
		}
		// This is a local deletion of already-certified tombstones. Remote
		// membership can change concurrently with the Pebble commit, but it
		// cannot roll back any group's committed retirement boundary.
		result, err := st.ReclaimTxnDecisionGC(ctx, page.Candidates, func() error {
			_, err := w.checkReplicaRoster(id, witnesses)
			return err
		})
		if err != nil {
			return errors.WithStack(err)
		}
		if result.Oversized != 0 {
			slog.WarnContext(ctx, "transaction decision GC retained oversized histories", "group_id", id, "count", result.Oversized)
		}
		if len(result.ResumeCursor) != 0 {
			page.Cursor = result.ResumeCursor
		}
	}
	w.cursors[id] = page.Cursor
	return nil
}

// Every phase uses a fresh confirmation of the whole roster. A replayed
// drain receipt proves resolution but says nothing about current RPC support
// or a ConfChange in a different group.
func (w *txnDecisionGCWorker) confirmReplicas(ctx context.Context, local uint64) (raftengine.Status, error) {
	witnesses, err := w.probeReplicaRoster(ctx)
	if err != nil {
		return raftengine.Status{}, err
	}
	return w.checkReplicaRoster(local, witnesses)
}

func (w *txnDecisionGCWorker) probeReplicaRoster(ctx context.Context) ([]raftengine.Status, error) {
	checks, checkCtx := errgroup.WithContext(ctx)
	witnesses := make([]raftengine.Status, len(w.ids))
	for i, id := range w.ids {
		checks.Go(func() error {
			view, err := verifyTxnDecisionGCReplicas(checkCtx, w.groups[id])
			witnesses[i] = view
			return err
		})
	}
	if err := checks.Wait(); err != nil {
		return nil, errors.WithStack(err)
	}
	return witnesses, nil
}

func (w *txnDecisionGCWorker) checkReplicaRoster(local uint64, witnesses []raftengine.Status) (raftengine.Status, error) {
	var own raftengine.Status
	for i, id := range w.ids {
		view := w.groups[id].Engine.Status()
		if !txnDecisionGCConfigurationMatches(view, witnesses[i]) {
			return raftengine.Status{}, errors.WithStack(errTxnDecisionGCPending)
		}
		if id == local {
			own = view
		}
	}
	return own, nil
}

func verifyTxnDecisionGCReplicas(ctx context.Context, group *ShardGroup) (raftengine.Status, error) {
	if group == nil || group.Engine == nil {
		return raftengine.Status{}, errors.WithStack(store.ErrNotSupported)
	}
	capabilities, ok := group.Engine.(interface {
		VerifyRedisFenceGCReplicas(context.Context, uint64) (uint64, error)
	})
	if !ok {
		return raftengine.Status{}, errors.WithStack(store.ErrNotSupported)
	}
	view := group.Engine.Status()
	index, err := capabilities.VerifyRedisFenceGCReplicas(ctx, view.Term)
	if err != nil {
		return raftengine.Status{}, errors.Wrap(err, "confirm internal record GC support on all Raft replicas")
	}
	if index != view.ConfigurationIndex {
		return raftengine.Status{}, errors.WithStack(errTxnDecisionGCPending)
	}
	return view, nil
}

func txnDecisionGCConfigurationMatches(view, confirmed raftengine.Status) bool {
	return view.Term == confirmed.Term && view.ConfigurationIndex == confirmed.ConfigurationIndex &&
		view.State == confirmed.State && !view.PendingConfChange && view.LeadTransferee == 0
}
