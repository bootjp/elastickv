package kv

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

const v4ParticipantHoldFrame = "\xf4V4H"

// V4ParticipantHoldCommand opens or confirms the local hold for one applied
// catalog reservation. Releases require a separate terminal-decision path.
type V4ParticipantHoldCommand struct {
	Cut          distribution.MigrationCut
	Witness      raftbootstrap.Witness
	Term         uint64
	History      MVCCHistoryHoldCommand
	ReserveAbort bool `json:",omitempty"`
}

func MarshalV4ParticipantHold(c V4ParticipantHoldCommand) ([]byte, error) {
	group := c.Witness.Group
	if c.Term == 0 || !v4UndecidedReservation(c.Cut) || (group != c.Cut.Source.GroupID && group != c.Cut.TargetGroup) {
		return nil, errors.WithStack(ErrInvalidRequest)
	}
	if _, err := distribution.PlanMigrationV4Manifest(c.Cut.Source.Start, c.Cut.Source.End); err != nil {
		return nil, errors.Join(ErrInvalidRequest, err)
	}
	if err := c.validateHold(); err != nil {
		return nil, err
	}
	body, err := json.Marshal(c)
	if err != nil || len(body) > maxMarshaledCommandSize-len(v4ParticipantHoldFrame) {
		return nil, errors.Join(ErrInvalidRequest, err)
	}
	return append([]byte(v4ParticipantHoldFrame), body...), nil
}

func (c V4ParticipantHoldCommand) validateHold() error {
	reservation, err := c.Cut.ReservationDigest()
	if err != nil {
		return errors.WithStack(err)
	}
	id := raftbootstrap.Identity{Group: c.Witness.Group, Cluster: c.Witness.Cluster}
	hold := c.History.Hold
	group, err := migrationHistoryHoldPayloadScope(c.History)
	if err != nil || group != id.Group || c.History.Phase == store.MVCCHistoryRelease ||
		!c.matchesReservationHold(hold, id, reservation) || (c.ReserveAbort && c.History.Phase != store.MVCCHistoryPrepare) {
		return errors.Join(ErrInvalidRequest, err)
	}
	return nil
}

func (c V4ParticipantHoldCommand) matchesReservationHold(hold store.MVCCHistoryHold, id raftbootstrap.Identity, reservation [32]byte) bool {
	return hold.Source.JobID == c.Cut.JobID && hold.Source.Generation == c.Cut.Version &&
		hold.Source.Lineage == V4ParticipantHoldLineage(id, reservation) &&
		hold.ConfigurationIndex == c.Witness.ConfigurationIndex &&
		bytes.Equal(hold.Start, c.Cut.Source.Start) && (hold.End == nil) == (c.Cut.Source.End == nil) &&
		bytes.Equal(hold.End, c.Cut.Source.End)
}

func (f *kvFSM) v4ParticipantApplyIdentity(payload []byte) (raftengine.AppliedEntryIdentity, bool) {
	entry := f.pendingApplyIdentity
	return entry, entry.Index != 0 && entry.Term != 0 && entry.Index == f.pendingApplyIdx &&
		entry == raftengine.NewAppliedEntryIdentity(entry.Index, entry.Term, 0, payload)
}

func decodeV4ParticipantHold(payload []byte) (V4ParticipantHoldCommand, error) {
	var c V4ParticipantHoldCommand
	if len(payload) > maxMarshaledCommandSize || !bytes.HasPrefix(payload, []byte(v4ParticipantHoldFrame)) {
		return c, errors.WithStack(ErrInvalidRequest)
	}
	if err := json.Unmarshal(payload[len(v4ParticipantHoldFrame):], &c); err != nil {
		return c, errors.Join(ErrInvalidRequest, err)
	}
	canonical, err := MarshalV4ParticipantHold(c)
	if err != nil || !bytes.Equal(canonical, payload) {
		return c, errors.Join(ErrInvalidRequest, err)
	}
	return c, nil
}

// V4ParticipantPayloadScope is used by native maintenance admission.
func V4ParticipantPayloadScope(payload []byte) (raftbootstrap.Witness, bool, error) {
	if bytes.HasPrefix(payload, []byte(protectedRedisFenceGCFrame)) {
		c, err := decodeProtectedRedisFenceGC(payload)
		return c.Witness, true, err
	}
	if bytes.HasPrefix(payload, []byte(v4ParticipantHoldFrame)) {
		c, err := decodeV4ParticipantHold(payload)
		return c.Witness, true, err
	}
	if bytes.HasPrefix(payload, []byte(v4OwnershipFrame)) {
		c, err := decodeV4Ownership(payload)
		return c.Witness, true, err
	}
	if bytes.HasPrefix(payload, []byte(v4TargetTransferFrame)) {
		c, err := decodeV4TargetTransfer(payload)
		return c.Witness, true, err
	}
	if bytes.HasPrefix(payload, []byte(v4TargetPrepareFrame)) {
		c, err := decodeV4TargetPrepare(payload)
		return c.Witness, true, err
	}
	return v4SourcePreparePayloadScope(payload)
}

type v4ParticipantHoldStore interface {
	store.RaftControlMetadataStore
	CheckV4MigrationReadinessBudget(context.Context, *store.TargetStagedReadinessState) error
	ApplyV4HistoryPrepare(context.Context, uint64, store.MVCCHistoryHold, int) (store.MVCCHistoryWatermarks, error)
}

func (f *kvFSM) applyV4ParticipantHold(ctx context.Context, payload []byte) any {
	st, ok := f.store.(v4ParticipantHoldStore)
	entry, indexed := f.v4ParticipantApplyIdentity(payload)
	if !ok || !indexed {
		return haltErr(errors.WithStack(ErrInvalidRequest))
	}
	c, err := decodeV4ParticipantHold(payload)
	if err != nil {
		return haltErr(err)
	}
	if c.Term != entry.Term {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	return f.applyV4ParticipantHoldPhase(ctx, st, c)
}

func (f *kvFSM) applyV4ParticipantHoldPhase(ctx context.Context, st v4ParticipantHoldStore, c V4ParticipantHoldCommand) any {
	if err := distribution.ValidateMigrationV4SourceExport(c.Cut.Source); err != nil {
		return errors.Join(store.ErrMigrationOwnership, err)
	}
	if err := store.CheckV4ParticipantUndecided(ctx, st, c.Cut.JobID); err != nil {
		return v4ParticipantHoldApplyError(err)
	}
	_, activation, err := f.readV4ParticipantPolicy(ctx, st, c.Witness)
	if err != nil {
		return v4ParticipantHoldApplyError(err)
	}
	if c.History.Hold.Source.Index != activation {
		return errors.WithStack(store.ErrMigrationOwnership)
	}
	if c.History.Phase == store.MVCCHistoryConfirm {
		if err := st.CheckV4MigrationReadinessBudget(ctx, nil); err != nil {
			return v4ParticipantHoldApplyError(err)
		}
	}
	if c.ReserveAbort {
		return f.applyV4HistoryPrepare(ctx, st, c)
	}
	return f.applyMVCCHistoryHold(ctx, c.History)
}

func (f *kvFSM) applyV4HistoryPrepare(ctx context.Context, st v4ParticipantHoldStore, c V4ParticipantHoldCommand) any {
	if err := f.validateMVCCHistoryHoldCommand(c.History); err != nil {
		return err
	}
	if result := f.prepareMVCCHistoryHold(ctx, &c.History); result != nil {
		return result
	}
	_, abortBytes, err := distribution.V4TerminalDecisionBytes(c.Cut)
	if err != nil {
		return errors.Join(store.ErrMigrationOwnership, err)
	}
	report, err := st.ApplyV4HistoryPrepare(ctx, f.pendingApplyIdx, c.History.Hold, abortBytes)
	if errors.IsAny(err, store.ErrInvalidExportBudget, store.ErrStaleMVCCHistoryHold) {
		return errors.WithStack(err)
	}
	if err != nil {
		return haltErr(err)
	}
	return report
}

func v4ParticipantHoldApplyError(err error) any {
	if errors.Is(err, store.ErrMigrationOwnership) {
		return err
	}
	return haltErr(err)
}
