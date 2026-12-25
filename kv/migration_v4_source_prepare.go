package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"math"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const v4SourcePrepareFrame = "\xf4V4S"

type V4SourcePrepareCommand struct {
	Cut             distribution.MigrationCut
	Witness         raftbootstrap.Witness
	Term            uint64
	TargetWatermark uint64
	Checkpoint      *V4SourceDrainCheckpoint  `json:",omitempty"`
	Plan            *V4SourceExportPlan       `json:",omitempty"`
	Export          *V4SourceExportCheckpoint `json:",omitempty"`
	ReserveAbort    bool                      `json:",omitempty"`
}

// V4SourceExportPlan binds the target export profile and the source's
// durable checkpoint budget to the completed source cut.
type V4SourceExportPlan struct {
	TargetBrackets    []V4TargetBracket
	SourceCredits     []store.V4BracketCapacity
	Terminal          store.V4ControlCapacity
	CheckpointRecords bool `json:",omitempty"`
}

type V4SourceDrainCheckpoint struct {
	Frozen raftengine.AppliedEntryIdentity
	Prior  []byte
	Next   []byte
}

// V4SourcePreparation records the frozen source cut. Whole-job capacity
// and target preparation are separate prerequisites for admitting transfer.
type V4SourcePreparation struct {
	Reservation     [32]byte
	Activation      [32]byte
	Manifest        [32]byte
	Hold            store.MVCCHistoryHold
	FenceTS         uint64
	TargetWatermark uint64
	RedisFenceFloor uint64
	Frozen          raftengine.AppliedEntryIdentity
	Cursor          []byte
	CutEntry        raftengine.AppliedEntryIdentity
	PrepareEntry    raftengine.AppliedEntryIdentity `json:",omitzero"`
	ExportPlan      [32]byte                        `json:",omitzero"`
}

var errV4SourcePreparePending = errors.New("V4 source has prepared transaction locks")
var errV4SourcePrepareReplay = errors.New("V4 source entry has no terminal source cut receipt")

func MarshalV4SourcePrepare(c V4SourcePrepareCommand) ([]byte, error) {
	if !c.valid() {
		return nil, errors.WithStack(ErrInvalidRequest)
	}
	if _, err := c.Cut.ReservationDigest(); err != nil {
		return nil, errors.WithStack(err)
	}
	if _, err := distribution.PlanMigrationV4Manifest(c.Cut.Source.Start, c.Cut.Source.End); err != nil {
		return nil, errors.Join(ErrInvalidRequest, err)
	}
	body, err := json.Marshal(c)
	if err != nil || len(body) > maxMarshaledCommandSize-len(v4SourcePrepareFrame) {
		return nil, errors.Join(ErrInvalidRequest, err)
	}
	return append([]byte(v4SourcePrepareFrame), body...), nil
}

func (c V4SourcePrepareCommand) valid() bool {
	return c.Witness.Group == c.Cut.Source.GroupID && v4UndecidedReservation(c.Cut) &&
		c.Term != 0 && c.TargetWatermark != 0 && c.TargetWatermark < math.MaxUint64 && c.validPhase()
}

func (c V4SourcePrepareCommand) validPhase() bool {
	if !validV4DrainCheckpoint(c.Checkpoint) || (c.Plan != nil && c.Checkpoint != nil) {
		return false
	}
	return c.Export == nil || (c.Checkpoint == nil && c.Plan == nil && c.Export.isRequestedPage())
}

func v4UndecidedReservation(c distribution.MigrationCut) bool {
	return c.FenceTS == 0 && c.TargetWatermark == 0 && c.SourcePrepare == [32]byte{} && c.TargetPrepare == [32]byte{}
}

func validV4DrainCheckpoint(c *V4SourceDrainCheckpoint) bool {
	if c == nil {
		return true
	}
	return validV4SourceApplyIdentity(c.Frozen) && validV4SourceDrainCursor(c.Prior) &&
		validV4SourceDrainCursor(c.Next) && (c.Next == nil || bytes.Compare(c.Prior, c.Next) < 0)
}

func validV4SourceDrainCursor(cursor []byte) bool {
	return cursor == nil || (len(cursor) > len(txnLockPrefixBytes) &&
		bytes.HasPrefix(cursor, txnLockPrefixBytes) && cursor[len(cursor)-1] == 0)
}

func validV4SourceApplyIdentity(entry raftengine.AppliedEntryIdentity) bool {
	return entry.Index != 0 && entry.Term != 0 && entry.Type == 0 && entry.Digest != [32]byte{}
}

func decodeV4SourcePrepare(payload []byte) (V4SourcePrepareCommand, error) {
	var c V4SourcePrepareCommand
	if len(payload) > maxMarshaledCommandSize {
		return c, errors.WithStack(ErrInvalidRequest)
	}
	if err := json.Unmarshal(payload[len(v4SourcePrepareFrame):], &c); err != nil {
		return c, errors.Join(ErrInvalidRequest, err)
	}
	want, err := MarshalV4SourcePrepare(c)
	if err != nil || !bytes.Equal(want, payload) {
		return c, errors.Join(ErrInvalidRequest, err)
	}
	return c, nil
}

func v4SourcePreparePayloadScope(payload []byte) (raftbootstrap.Witness, bool, error) {
	if !bytes.HasPrefix(payload, []byte(v4SourcePrepareFrame)) {
		return raftbootstrap.Witness{}, false, nil
	}
	c, err := decodeV4SourcePrepare(payload)
	return c.Witness, true, err
}

// V4ParticipantHoldLineage ties both participants' retention holds to a
// canonical reservation while keeping their local group identities distinct.
func V4ParticipantHoldLineage(id raftbootstrap.Identity, reservation [32]byte) [32]byte {
	key := append([]byte("elastickv/migration/v4/hold\x00"), id.Cluster[:]...)
	key = binary.BigEndian.AppendUint64(key, id.Group)
	return sha256.Sum256(append(key, reservation[:]...))
}

type v4SourcePrepareStore interface {
	store.RaftEntryApplier
	store.RaftControlMetadataStore
	store.MVCCHistoryRetainer
	store.MigrationTargetReadinessRaftWriter
	CheckV4MigrationReadinessBudget(context.Context, *store.TargetStagedReadinessState) error
	MigrationReadinessForJob(context.Context, uint64) (store.TargetStagedReadinessState, error)
}

func v4SourcePrepareKey(job uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte(store.RaftControlReceiptKeyPrefix+"v4-source-prepare/"), job)
}

func (f *kvFSM) applyV4SourcePrepare(ctx context.Context, raw []byte) any {
	st, ok := f.store.(v4SourcePrepareStore)
	entry, indexed := f.v4ParticipantApplyIdentity(raw)
	if !ok || !indexed {
		return haltErr(errors.WithStack(ErrInvalidRequest))
	}
	c, err := decodeV4SourcePrepare(raw)
	if err != nil {
		return haltErr(err)
	}
	if c.Term != entry.Term {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	return f.applyIndexedV4SourcePrepare(ctx, st, c, entry)
}

func (f *kvFSM) applyIndexedV4SourcePrepare(ctx context.Context, st v4SourcePrepareStore, c V4SourcePrepareCommand,
	entry raftengine.AppliedEntryIdentity,
) any {
	var result V4SourcePreparation
	var rejection error
	err := st.ApplyRaftEntry(ctx, entry.Index, func(tx context.Context) error {
		replayed, err := store.StageRaftEntryProgress(tx, entry.Index)
		if err != nil {
			return errors.WithStack(err)
		}
		if replayed {
			result, rejection, err = replayV4SourcePrepare(tx, st, c, entry)
			return err
		}
		result, err = f.advanceV4SourcePrepare(tx, st, c, entry)
		if c.Plan == nil && c.Export == nil && errors.Is(err, store.ErrMigrationOwnership) {
			rejection = err
			return nil
		}
		return err
	})
	if errors.IsAny(err, store.ErrInvalidExportBudget, store.ErrMigrationOwnership) {
		return errors.WithStack(err)
	}
	if err != nil {
		return haltErr(err)
	}
	if rejection != nil {
		return rejection
	}
	if f.hlc != nil {
		f.hlc.Observe(result.FenceTS)
	}
	return result
}

func replayV4SourcePrepare(ctx context.Context, st store.RaftControlMetadataStore, c V4SourcePrepareCommand,
	entry raftengine.AppliedEntryIdentity,
) (V4SourcePreparation, error, error) {
	result, err := ReadV4SourcePreparation(ctx, st, c.Cut.JobID)
	if err != nil && !errors.Is(err, store.ErrKeyNotFound) {
		return V4SourcePreparation{}, nil, err
	}
	if c.Export != nil {
		rejection, err := replayV4ExportCheckpoint(ctx, st, c, result, entry)
		return result, rejection, err
	}
	if result.CutEntry == entry || result.PrepareEntry == entry {
		return result, nil, nil
	}
	return V4SourcePreparation{}, errV4SourcePrepareReplay, nil
}

func (f *kvFSM) advanceV4SourcePrepare(ctx context.Context, st v4SourcePrepareStore, c V4SourcePrepareCommand, entry raftengine.AppliedEntryIdentity) (V4SourcePreparation, error) {
	next, err := f.v4SourcePrepareBinding(ctx, st, c)
	if err != nil {
		return next, err
	}
	prior, err := ReadV4SourcePreparation(ctx, st, c.Cut.JobID)
	if errors.Is(err, store.ErrKeyNotFound) && c.Checkpoint == nil && c.Plan == nil && c.Export == nil {
		return f.freezeV4Source(ctx, st, c, entry, next)
	}
	if err != nil {
		if errors.Is(err, store.ErrKeyNotFound) {
			return next, errors.WithStack(store.ErrMigrationOwnership)
		}
		return next, err
	}
	return f.advanceFrozenV4Source(ctx, st, c, entry, prior, next)
}

func (f *kvFSM) freezeV4Source(ctx context.Context, st v4SourcePrepareStore, c V4SourcePrepareCommand,
	entry raftengine.AppliedEntryIdentity, next V4SourcePreparation,
) (V4SourcePreparation, error) {
	cut := c.Cut
	_, err := st.MigrationReadinessForJob(ctx, cut.JobID)
	if err == nil {
		return next, errors.WithStack(store.ErrMigrationOwnership)
	}
	if !errors.Is(err, store.ErrKeyNotFound) {
		return next, errors.WithStack(err)
	}
	if c.ReserveAbort {
		_, maxReceipt, err := distribution.V4TerminalDecisionBytes(cut)
		if err != nil {
			return next, errors.WithStack(err)
		}
		if err := store.ReserveV4ParticipantAbort(ctx, st, cut.JobID, maxReceipt); err != nil {
			return next, errors.WithStack(err)
		}
	}
	next.Frozen = entry
	return f.stageV4SourceFence(ctx, st, cut, entry.Index, next)
}

func (f *kvFSM) advanceFrozenV4Source(ctx context.Context, st v4SourcePrepareStore, c V4SourcePrepareCommand,
	entry raftengine.AppliedEntryIdentity, prior, binding V4SourcePreparation,
) (V4SourcePreparation, error) {
	if !sameV4SourcePreparation(prior, binding) {
		return binding, errors.WithStack(store.ErrMigrationOwnership)
	}
	guard, err := st.MigrationReadinessForJob(ctx, c.Cut.JobID)
	if err != nil {
		return binding, errors.WithStack(err)
	}
	if !v4SourcePrepareFenceMatches(guard, c.Cut, prior) {
		return binding, errors.WithStack(store.ErrMigrationOwnership)
	}
	if c.Plan != nil {
		return finalizeV4SourcePrepare(ctx, st, c, entry, prior)
	}
	if c.Export != nil {
		return prior, f.stageV4SourceExportCheckpoint(ctx, st, c, prior, entry)
	}
	return f.applyV4SourceDrainCheckpoint(ctx, st, c, entry, prior)
}

func (f *kvFSM) applyV4SourceDrainCheckpoint(ctx context.Context, st v4SourcePrepareStore, c V4SourcePrepareCommand,
	entry raftengine.AppliedEntryIdentity, prior V4SourcePreparation,
) (V4SourcePreparation, error) {
	if c.Checkpoint == nil || prior.CutEntry.Index != 0 {
		return prior, nil
	}
	if c.Checkpoint.Frozen != prior.Frozen || !bytes.Equal(c.Checkpoint.Prior, prior.Cursor) {
		return prior, errors.WithStack(store.ErrMigrationOwnership)
	}
	prior.Cursor = c.Checkpoint.Next
	if prior.Cursor != nil {
		return stageV4SourcePreparation(ctx, st, prior)
	}
	prior.CutEntry = entry
	return f.stageV4SourceFence(ctx, st, c.Cut, entry.Index, prior)
}

func (f *kvFSM) stageV4SourceFence(ctx context.Context, st v4SourcePrepareStore, cut distribution.MigrationCut,
	index uint64, next V4SourcePreparation,
) (V4SourcePreparation, error) {
	next.FenceTS = max(f.store.LastCommitTS(), f.backupTimestampFloor.Load(), next.FenceTS,
		cut.Source.MinWriteTSExclusive+1, next.TargetWatermark, next.Hold.Floor)
	if cut.Source.MinWriteTSExclusive == math.MaxUint64 || next.FenceTS == math.MaxUint64 {
		return next, errors.WithStack(store.ErrMigrationOwnership)
	}
	guard := store.TargetStagedReadinessState{JobID: cut.JobID, MigrationJobID: cut.JobID,
		RouteStart: next.Hold.Start, RouteEnd: next.Hold.End, RetentionPinTS: next.Hold.Floor,
		Armed: true, SourceWriteFence: true, SourceReadFence: true, ExpectedCutoverVersion: cut.Version + 1,
		MinWriteTSExclusive: next.FenceTS}
	if err := st.CheckV4MigrationReadinessBudget(ctx, &guard); err != nil {
		return next, errors.WithStack(err)
	}
	progress, err := f.redisFenceGCProgress(ctx)
	if err != nil {
		return next, err
	}
	if progress.ReadFloor > next.FenceTS {
		return next, errors.WithStack(store.ErrMigrationOwnership)
	}
	next.RedisFenceFloor = progress.ReadFloor
	if err := st.ApplyTargetStagedReadinessAt(ctx, guard, index); err != nil {
		return next, errors.WithStack(err)
	}
	return stageV4SourcePreparation(ctx, st, next)
}

func stageV4SourcePreparation(ctx context.Context, st store.RaftControlMetadataStore, next V4SourcePreparation) (V4SourcePreparation, error) {
	body, err := json.Marshal(next)
	if err != nil {
		return next, errors.WithStack(err)
	}
	return next, errors.WithStack(st.StageRaftControlMetadata(ctx, v4SourcePrepareKey(next.Hold.Source.JobID), body))
}

func (f *kvFSM) v4SourcePrepareBinding(ctx context.Context, st v4SourcePrepareStore, c V4SourcePrepareCommand) (V4SourcePreparation, error) {
	var next V4SourcePreparation
	if err := distribution.ValidateMigrationV4SourceExport(c.Cut.Source); err != nil {
		return next, errors.Join(store.ErrMigrationOwnership, err)
	}
	if err := store.CheckV4ParticipantUndecided(ctx, st, c.Cut.JobID); err != nil {
		return next, errors.WithStack(err)
	}
	policy, activation, err := f.readV4ParticipantPolicy(ctx, st, c.Witness)
	if err != nil {
		return next, err
	}
	next.Reservation, err = c.Cut.ReservationDigest()
	if err != nil {
		return next, errors.WithStack(err)
	}
	hold, _, held, err := st.ReadMVCCHistoryHold(ctx)
	if err != nil {
		return next, errors.WithStack(err)
	}
	if !held || !v4SourcePrepareHoldMatches(hold, c.Cut, policy.Identity, activation, c.Witness.ConfigurationIndex, next.Reservation) {
		return next, errors.WithStack(store.ErrMigrationOwnership)
	}
	manifest, err := distribution.PlanMigrationV4Manifest(c.Cut.Source.Start, c.Cut.Source.End)
	if err != nil {
		return next, errors.WithStack(err)
	}
	next.Manifest, next.Activation, next.Hold, next.TargetWatermark = manifest.Digest(), policy.RouteActivation, hold, c.TargetWatermark
	return next, nil
}

func (f *kvFSM) readV4ParticipantPolicy(ctx context.Context, st store.RaftControlMetadataStore,
	expected raftbootstrap.Witness,
) (raftbootstrap.PolicyRecord, uint64, error) {
	policy, activation, err := store.ReadRoutePolicy(ctx, st)
	if errors.Is(err, store.ErrKeyNotFound) {
		return policy, activation, errors.WithStack(store.ErrMigrationOwnership)
	}
	if err != nil {
		return policy, activation, errors.WithStack(err)
	}
	witness, err := policy.Witness()
	if err != nil {
		return policy, activation, errors.WithStack(err)
	}
	conf := f.pendingNativeConfiguration
	if !f.hasCommitTSFence() || conf == nil || policy.Identity != f.NativeGroupIdentity() ||
		policy.Reservation != nil || witness != expected || !v4NativeCatalogConfigurationMatches(*conf, policy.Configuration) {
		return policy, activation, errors.WithStack(store.ErrMigrationOwnership)
	}
	return policy, activation, nil
}

func v4SourcePrepareHoldMatches(hold store.MVCCHistoryHold, cut distribution.MigrationCut, id raftbootstrap.Identity,
	activation, config uint64, reservation [32]byte,
) bool {
	return hold.Source.SourceGroupID == id.Group && hold.Source.JobID == cut.JobID &&
		hold.Source.Generation == cut.Version && hold.Source.Lineage == V4ParticipantHoldLineage(id, reservation) &&
		hold.Source.Index == activation && hold.PrepareIndex > activation && hold.Floor != 0 && hold.ConfigurationIndex == config &&
		v4HoldRangeMatches(hold, cut.Source.Start, cut.Source.End)
}

func v4HoldRangeMatches(hold store.MVCCHistoryHold, start, end []byte) bool {
	return bytes.Equal(hold.Start, start) && (hold.End == nil) == (end == nil) && bytes.Equal(hold.End, end)
}

func v4SourcePrepareFenceMatches(guard store.TargetStagedReadinessState, cut distribution.MigrationCut, prior V4SourcePreparation) bool {
	return guard.Armed && guard.SourceWriteFence && guard.SourceReadFence && guard.JobID == cut.JobID && guard.MigrationJobID == cut.JobID &&
		guard.MinWriteTSExclusive == prior.FenceTS && guard.RetentionPinTS == prior.Hold.Floor &&
		guard.ExpectedCutoverVersion == cut.Version+1 && v4SourceGuardRangeMatches(guard, prior.Hold)
}

func v4SourceGuardRangeMatches(guard store.TargetStagedReadinessState, hold store.MVCCHistoryHold) bool {
	return v4HoldRangeMatches(hold, guard.RouteStart, guard.RouteEnd)
}

func sameV4SourcePreparation(prior, next V4SourcePreparation) bool {
	return prior.Reservation == next.Reservation && prior.Activation == next.Activation &&
		prior.TargetWatermark == next.TargetWatermark && prior.Manifest == next.Manifest && prior.Hold.SameHistoryJob(next.Hold) &&
		prior.Hold.PrepareIndex == next.Hold.PrepareIndex && prior.Hold.Floor == next.Hold.Floor
}

// ScanV4SourceDrainCheckpoint runs on the current source leader after an
// applied barrier. Physical candidate order may vary with local reclamation.
// Only the leader's logical checkpoint is replicated under its current term.
func ScanV4SourceDrainCheckpoint(ctx context.Context, st store.MVCCStore,
	progress V4SourcePreparation,
) (*V4SourceDrainCheckpoint, error) {
	scanner, ok := st.(interface {
		ScanV4TxnLocks(context.Context, []byte, int) ([]*store.KVPair, []byte, error)
	})
	if !ok || !validV4SourcePreparation(progress, progress.Hold.Source.JobID) || progress.CutEntry.Index != 0 {
		return nil, errors.WithStack(store.ErrMigrationOwnership)
	}
	page, cursor, err := scanner.ScanV4TxnLocks(ctx, progress.Cursor, lockPageLimit)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	filter := RouteKeyFilter(progress.Hold.Start, progress.Hold.End)
	for _, row := range page {
		_, matched, err := txnLockDrainEntry(row, filter)
		if err != nil {
			return nil, err
		}
		if matched {
			return nil, errors.WithStack(errV4SourcePreparePending)
		}
	}
	return &V4SourceDrainCheckpoint{Frozen: progress.Frozen, Prior: progress.Cursor, Next: cursor}, nil
}

func ReadV4SourcePreparation(ctx context.Context, st store.RaftControlMetadataStore, job uint64) (V4SourcePreparation, error) {
	var p V4SourcePreparation
	raw, err := store.ReadV4SourcePreparationReceipt(ctx, st, job)
	if errors.Is(err, store.ErrKeyNotFound) {
		raw, err = st.ReadRaftControlMetadata(ctx, v4SourcePrepareKey(job))
	}
	if err != nil {
		return p, errors.WithStack(err)
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return p, errors.WithStack(err)
	}
	canonical, err := json.Marshal(p)
	if err != nil || !bytes.Equal(raw, canonical) || !validV4SourcePreparation(p, job) {
		return p, errors.Join(ErrInvalidRequest, err)
	}
	return p, nil
}

func validV4SourcePreparation(p V4SourcePreparation, job uint64) bool {
	if !validV4FrozenSource(p, job) || !validV4SourceDrainCursor(p.Cursor) || !validV4SourcePrepareEntry(p) {
		return false
	}
	return p.CutEntry == (raftengine.AppliedEntryIdentity{}) || (p.Cursor == nil &&
		validV4SourceApplyIdentity(p.CutEntry) && p.CutEntry.Index > p.Frozen.Index && p.CutEntry.Term >= p.Frozen.Term)
}

func validV4SourcePrepareEntry(p V4SourcePreparation) bool {
	if p.PrepareEntry == (raftengine.AppliedEntryIdentity{}) {
		return p.ExportPlan == ([32]byte{})
	}
	return validV4SourceApplyIdentity(p.PrepareEntry) && p.CutEntry.Index != 0 &&
		p.PrepareEntry.Index > p.CutEntry.Index && p.PrepareEntry.Term >= p.CutEntry.Term && p.ExportPlan != ([32]byte{})
}

func validV4FrozenSource(p V4SourcePreparation, job uint64) bool {
	return p.Reservation != [32]byte{} && p.Activation != [32]byte{} && p.Manifest != [32]byte{} &&
		p.Hold.Source.JobID == job && validMigrationHistoryPayloadHold(p.Hold, true) && p.TargetWatermark != 0 &&
		p.FenceTS >= max(p.Hold.Floor, p.TargetWatermark) && p.FenceTS < math.MaxUint64 &&
		validV4SourceApplyIdentity(p.Frozen) && p.Frozen.Index > p.Hold.PrepareIndex
}
