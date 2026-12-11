package kv

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// Prior releases halt on this reserved opcode if they encounter it during
// replay. A fresh capability check still precedes every proposal.
const raftEncodeLegacyRedisFenceGC byte = 0x06
const legacyRedisFenceGCProtectionWireVersion byte = 1

type legacyRedisFenceStore interface {
	store.RetentionController
	InspectLegacyRedisFence(context.Context, store.RedisFenceRetirement, uint64, uint64) (store.LegacyRedisFenceObservation, error)
	LegacyRedisFenceEligibilityAt(context.Context, uint64, store.LegacyRedisFenceBatch) (uint16, error)
	LegacyRedisFenceReceipt(context.Context, [32]byte) (store.LegacyRedisFenceReceipt, error)
	StageLegacyRedisFenceGC(context.Context, store.LegacyRedisFenceBatch) (store.LegacyRedisFenceReceipt, error)
}

func (f *kvFSM) applyLegacyRedisFenceGCWire(ctx context.Context, body []byte) any {
	if len(body) == 0 || body[0] != legacyRedisFenceGCProtectionWireVersion {
		return haltErr(errors.Wrap(store.ErrInvalidRedisFenceGCBatch, "unsupported legacy Redis fence GC wire version"))
	}
	return f.applyRedisFenceGC(ctx, body[1:], true)
}

func (f *kvFSM) applyLegacyRedisFenceGC(ctx context.Context, st redisFenceGCStore, cmd store.RedisFenceGCBatch) any {
	legacy, ok := st.(legacyRedisFenceStore)
	if !ok || !legacyRedisFenceGCCommandValid(cmd) {
		return errors.WithStack(store.ErrInvalidRedisFenceGCBatch)
	}
	var receipt store.LegacyRedisFenceReceipt
	err := st.ApplyRaftEntry(ctx, f.pendingApplyIdx, func(tx context.Context) error {
		if !f.legacyRedisFenceApplyBoundaryMatches(*cmd.Legacy) {
			return errors.WithStack(ErrRedisFenceGCUnsafe)
		}
		if err := f.verifyRedisFenceGCAdmission(tx, false, true); err != nil {
			return err
		}
		var err error
		receipt, err = legacy.StageLegacyRedisFenceGC(tx, *cmd.Legacy)
		return errors.WithStack(err)
	})
	switch {
	case err == nil:
		return receipt
	case errors.Is(err, store.ErrMVCCHistoryHeld):
		return errors.WithStack(errors.Mark(err, ErrRedisFenceGCUnsafe))
	case errors.Is(err, ErrRedisFenceGCUnsafe), errors.Is(err, store.ErrInvalidRedisFenceGCBatch):
		return errors.WithStack(err)
	default:
		return haltErr(errors.Wrap(errors.Mark(err, ErrRaftEntryApply), "apply legacy Redis fence retirement"))
	}
}

func (f *kvFSM) legacyRedisFenceApplyBoundaryMatches(batch store.LegacyRedisFenceBatch) bool {
	return batch.CaptureAppliedIndex != 0 && batch.CaptureAppliedIndex < f.pendingApplyIdx &&
		batch.ProtectionMatchesApplyIndex(f.pendingApplyIdx) && batch.BackupWriteFloor == f.backupTimestampFloor.Load()
}

func legacyRedisFenceGCCommandValid(cmd store.RedisFenceGCBatch) bool {
	return cmd.CatalogGroupID == 0 && cmd.ExpectedSequence == 0 && len(cmd.Candidates) == 0 && len(cmd.NextCursor) == 0
}

// LegacyRedisFenceMaintenance is local to the single group owning the entire
// Redis keyspace. The runtime is responsible for restricting its registration.
type LegacyRedisFenceMaintenance struct {
	fsm   *kvFSM
	group *ShardGroup
	store legacyRedisFenceStore
}

func NewLegacyRedisFenceMaintenance(fsm raftengine.StateMachine, group *ShardGroup) *LegacyRedisFenceMaintenance {
	local, ok := fsm.(*kvFSM)
	if !ok || group == nil || group.Engine == nil || local.RedisFenceGCProtocolVersion() == 0 {
		return nil
	}
	st, ok := group.Store.(legacyRedisFenceStore)
	if !ok {
		return nil
	}
	return &LegacyRedisFenceMaintenance{fsm: local, group: group, store: st}
}

func (m *LegacyRedisFenceMaintenance) GroupID() uint64 { return m.fsm.shardGroupID }

func (m *LegacyRedisFenceMaintenance) settledLeader(ctx context.Context) (raftengine.Status, error) {
	before := m.group.Engine.Status()
	if before.State != raftengine.StateLeader || before.Term == 0 || before.PendingConfChange || before.LeadTransferee != 0 {
		return before, errors.Wrap(ErrRedisFenceGCUnsafe, "local node is not a settled leader")
	}
	if _, err := m.group.Engine.LinearizableRead(ctx); err != nil {
		return before, errors.Wrap(err, "confirm legacy Redis fence GC leader")
	}
	after := m.group.Engine.Status()
	if before.Term != after.Term || before.ConfigurationIndex != after.ConfigurationIndex || !lockResolverRaftReady(m.group.Engine) {
		return after, errors.Wrap(ErrRedisFenceGCUnsafe, "leader changed or has unapplied work")
	}
	return after, nil
}

func (m *LegacyRedisFenceMaintenance) checkCapture(view raftengine.Status, index, through uint64) error {
	if index == 0 || index > view.AppliedIndex || through == 0 || through > m.group.Store.LastCommitTS() {
		return errors.Wrap(ErrRedisFenceGCUnsafe, "capture index or HLC is beyond the local applied state")
	}
	return nil
}

func (m *LegacyRedisFenceMaintenance) Inspect(ctx context.Context, index, through uint64,
	candidates []store.RedisFenceRetirement,
) ([]store.LegacyRedisFenceObservation, error) {
	view, err := m.settledLeader(ctx)
	if err != nil {
		return nil, err
	}
	if index != 0 || through != 0 {
		if err := m.checkCapture(view, index, through); err != nil {
			return nil, err
		}
	}
	retained, err := m.inspectRetention(ctx)
	if err != nil {
		return nil, err
	}
	result := make([]store.LegacyRedisFenceObservation, 0, len(candidates))
	for _, candidate := range candidates {
		obs, err := m.store.InspectLegacyRedisFence(ctx, candidate, through, retained)
		if err != nil {
			return nil, errors.WithStack(err)
		}
		result = append(result, obs)
	}
	return result, nil
}

// An apply-only blocker can make a dry run conservative without hiding
// point evidence such as absences or versions newer than the capture.
func (m *LegacyRedisFenceMaintenance) inspectRetention(ctx context.Context) (uint64, error) {
	if err := m.verifyOwnership(ctx); err != nil {
		return 0, err
	}
	if m.fsm.readTracker.OldestBackupForGroup(m.GroupID()) != 0 {
		return 0, nil
	}
	if err := m.verifyPinsAndDrain(ctx); err != nil {
		if errors.Is(err, ErrRedisFenceGCUnsafe) {
			return 0, nil
		}
		return 0, err
	}
	return m.store.MinRetainedTS(), nil
}

func (m *LegacyRedisFenceMaintenance) verifyOwnership(ctx context.Context) error {
	return errors.Wrap(m.fsm.verifyRedisFenceGCRoutes(ctx), "verify stable single-group ownership")
}

// The maintenance endpoint can race with a role change and snapshot restore.
// Read the persisted pin state here. The serial Raft apply path independently
// checks the FSM's journal.
func (m *LegacyRedisFenceMaintenance) verifyPinsAndDrain(ctx context.Context) error {
	journal, err := openReplicatedPinJournal(ctx, m.group.Store)
	if err != nil {
		return err
	}
	if journal.snapshot().Pins.oldest() != 0 {
		return errors.Wrap(ErrRedisFenceGCUnsafe, "replicated backup pin is active")
	}
	return errors.Wrap(m.fsm.verifyRedisFenceGCTransactionDrain(ctx), "verify transaction lock and intent drain")
}

func (m *LegacyRedisFenceMaintenance) Progress(ctx context.Context, plan [32]byte) (store.LegacyRedisFenceReceipt, error) {
	if _, err := m.settledLeader(ctx); err != nil {
		return store.LegacyRedisFenceReceipt{}, err
	}
	receipt, err := m.store.LegacyRedisFenceReceipt(ctx, plan)
	return receipt, errors.WithStack(err)
}

func (m *LegacyRedisFenceMaintenance) Apply(ctx context.Context, index uint64,
	batch store.LegacyRedisFenceBatch,
) (store.LegacyRedisFenceReceipt, error) {
	if !batch.ValidCursor() {
		return store.LegacyRedisFenceReceipt{}, errors.WithStack(store.ErrInvalidRedisFenceGCBatch)
	}
	view, err := m.settledLeader(ctx)
	if err != nil {
		return store.LegacyRedisFenceReceipt{}, err
	}
	batch, receipt, err := m.prepareLegacyRedisFenceBatch(ctx, view, index, batch)
	if err != nil || receipt.Next == batch.End {
		return receipt, err
	}
	return m.proposeLegacyRedisFenceBatch(ctx, view, batch)
}

func (m *LegacyRedisFenceMaintenance) prepareLegacyRedisFenceBatch(ctx context.Context, view raftengine.Status,
	index uint64, batch store.LegacyRedisFenceBatch,
) (store.LegacyRedisFenceBatch, store.LegacyRedisFenceReceipt, error) {
	if err := m.checkCapture(view, index, batch.CaptureThrough); err != nil {
		return batch, store.LegacyRedisFenceReceipt{}, err
	}
	backupFloor := m.fsm.backupTimestampFloor.Load()
	if blocked, _ := lockResolverLSMBackpressured(m.group.Store); blocked ||
		m.fsm.readTracker.OldestBackupForGroup(m.GroupID()) != 0 {
		return batch, store.LegacyRedisFenceReceipt{}, errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	if err := m.verifyOwnership(ctx); err != nil {
		return batch, store.LegacyRedisFenceReceipt{}, err
	}
	if err := m.verifyPinsAndDrain(ctx); err != nil {
		return batch, store.LegacyRedisFenceReceipt{}, err
	}
	receipt, err := m.store.LegacyRedisFenceReceipt(ctx, batch.PlanID)
	if err != nil {
		return batch, receipt, errors.WithStack(err)
	}
	if receipt.Next == batch.End && receipt.Digest == batch.Digest {
		return batch, receipt, nil
	}
	if receipt.Next != batch.Start {
		return batch, receipt, errors.WithStack(store.ErrInvalidRedisFenceGCBatch)
	}
	// Retention progress is replica-local. Carry the settled leader's committed
	// compaction watermark as an upper bound. Apply also installs the permanent
	// OCC read floor and checks the replicated pin/ownership/transaction state.
	batch.CaptureAppliedIndex = index
	batch.BackupWriteFloor = backupFloor
	batch.RetainedThrough = min(m.store.MinRetainedTS(), m.group.Store.LastCommitTS())
	return batch, receipt, verifyLegacyRedisFenceRetention(batch)
}

func verifyLegacyRedisFenceRetention(batch store.LegacyRedisFenceBatch) error {
	for _, candidate := range batch.Candidates {
		if candidate.CommitTS == 0 || candidate.CommitTS > min(batch.CaptureThrough, batch.RetainedThrough) {
			return errors.WithStack(ErrRedisFenceGCUnsafe)
		}
	}
	return nil
}

func (m *LegacyRedisFenceMaintenance) proposeLegacyRedisFenceBatch(ctx context.Context, view raftengine.Status,
	batch store.LegacyRedisFenceBatch,
) (store.LegacyRedisFenceReceipt, error) {
	capabilities, ok := m.group.Engine.(interface {
		VerifyRedisFenceGC(context.Context, uint64) (uint64, error)
	})
	if !ok {
		return store.LegacyRedisFenceReceipt{}, errors.WithStack(store.ErrNotSupported)
	}
	configIndex, err := capabilities.VerifyRedisFenceGC(ctx, view.Term)
	if err != nil {
		return store.LegacyRedisFenceReceipt{}, errors.Wrap(err, "confirm legacy Redis fence GC support on all Raft replicas")
	}
	if configIndex != view.ConfigurationIndex {
		return store.LegacyRedisFenceReceipt{}, errors.WithStack(ErrRedisFenceGCUnsafe)
	}
	batch, err = m.observeLegacyRedisFenceProtection(ctx, view, batch)
	if err != nil {
		return store.LegacyRedisFenceReceipt{}, err
	}
	result, err := submitRedisFenceGCResult(ctx, m.group, view.Term, store.RedisFenceGCBatch{
		ConfigurationIndex: configIndex, Legacy: &batch,
	})
	if err != nil {
		return store.LegacyRedisFenceReceipt{}, err
	}
	receipt, ok := result.(store.LegacyRedisFenceReceipt)
	if !ok {
		return receipt, errors.WithStack(ErrTransactionOutcomeUnknown)
	}
	return receipt, nil
}

// Compare the engine state before and after the store opens and reads its
// snapshot. Apply accepts the proof only at the following log index.
func (m *LegacyRedisFenceMaintenance) observeLegacyRedisFenceProtection(ctx context.Context, view raftengine.Status,
	batch store.LegacyRedisFenceBatch,
) (store.LegacyRedisFenceBatch, error) {
	before := m.group.Engine.Status()
	if !legacyRedisFenceProtectionReady(view, before) {
		return batch, errors.Wrap(ErrRedisFenceGCUnsafe, "leader has no settled state for legacy fence protection")
	}
	mask, err := m.store.LegacyRedisFenceEligibilityAt(ctx, before.AppliedIndex, batch)
	if err != nil {
		return batch, errors.Wrap(err, "observe legacy Redis fence protection")
	}
	after := m.group.Engine.Status()
	if before.AppliedIndex != after.AppliedIndex || !legacyRedisFenceProtectionReady(view, after) {
		return batch, errors.Wrap(ErrRedisFenceGCUnsafe, "Raft state changed during legacy fence protection inspection")
	}
	batch.ProtectionIndex = before.AppliedIndex
	batch.EligibleMask = mask
	return batch, nil
}

func legacyRedisFenceProtectionReady(expected, current raftengine.Status) bool {
	return current.State == raftengine.StateLeader && current.Term == expected.Term &&
		current.ConfigurationIndex == expected.ConfigurationIndex && !current.PendingConfChange &&
		current.LeadTransferee == 0 && current.FSMPending == 0 &&
		current.AppliedIndex != 0 && current.AppliedIndex >= current.CommitIndex
}
