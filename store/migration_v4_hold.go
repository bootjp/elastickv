package store

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
)

// V4HistoryActivation selects the confirmation protocol from durable local
// state, never from a migration RPC. Pre-V11 markers retain legacy behavior.
func (s *pebbleStore) V4HistoryActivation(ctx context.Context) (a MVCCActivation, active bool, err error) {
	if err := ctx.Err(); err != nil {
		return a, false, errors.WithStack(err)
	}
	if err := s.lockOpenDB(); err != nil {
		return a, false, err
	}
	defer s.dbMu.RUnlock()
	view := s.db.NewSnapshot()
	defer func() { err = errors.Join(err, view.Close()) }()
	r, err := s.routeRecord(view)
	if err != nil || !r.DedicatedControl {
		return a, false, err
	}
	id := raftbootstrap.Identity{Group: r.Entry.Group, Cluster: r.Entry.Lineage}
	if _, err := s.liveV4Record(view, id); err != nil {
		return a, false, err
	}
	return r.Entry, true, nil
}

// Only a V4 CONFIRM can create this binding. In particular, reading an older
// confirmed floor under today's policy cannot manufacture a prior roster.
type v4HoldConfirmation struct {
	Index      uint64
	Roster     raftbootstrap.Digest
	Activation MVCCActivation
}

func (s mvccHistoryState) matchesParticipant(receipt v4ParticipantReceipt) bool {
	p := receipt.Prepare
	if receipt.Index == 0 || !s.validConfirmation(receipt.Index-1) || !sameConfirmedSnapshotHold(s.Hold, p.Hold) {
		return false
	}
	if s.Confirmation == nil {
		return p.ConfirmationIndex == 0
	}
	return s.Confirmation.Index == p.ConfirmationIndex && s.Confirmation.Roster == p.Roster && s.Confirmation.Activation == p.Activation
}

// Derive the local index from the preceding committed hold. Never compare
// indices from different groups or trust a proposed confirmation index.
func (p *v4ParticipantPrepare) bindConfirmation(ctx context.Context, st RaftControlMetadataReader, applied uint64) error {
	if p.DrainedBracketID == 0 {
		return nil
	}
	raw, err := st.ReadRaftControlMetadata(ctx, mvccHistoryHoldKey)
	if err != nil {
		return errors.Join(errV4ParticipantEvidence, err)
	}
	var state mvccHistoryState
	if err := decodeOnlineTransfer(raw, &state); err != nil || state.Confirmation == nil {
		return errors.Join(errV4ParticipantEvidence, err)
	}
	proof := state.Confirmation
	if !state.validConfirmation(applied) || !sameConfirmedSnapshotHold(state.Hold, p.Hold) ||
		proof.Roster != p.Roster || proof.Activation != p.Activation {
		return errV4ParticipantEvidence
	}
	p.ConfirmationIndex = proof.Index
	return nil
}

func (s mvccHistoryState) sameConfirmation(next mvccHistoryState) bool {
	a, b := s.Confirmation, next.Confirmation
	return a == b || (a != nil && b != nil && *a == *b)
}

func (s mvccHistoryState) validConfirmation(applied uint64) bool {
	p := s.Confirmation
	if p == nil {
		return true // historical holds remain readable, but cannot prove V4 admission
	}
	h := s.Hold
	return h.Floor != 0 && p.Index > h.PrepareIndex && p.Index <= applied &&
		p.Roster != (raftbootstrap.Digest{}) && p.Activation.Index < h.PrepareIndex &&
		p.Activation.Group == h.Source.SourceGroupID && p.Activation.ConfigurationIndex <= h.ConfigurationIndex &&
		p.Activation.valid()
}

func (s *pebbleStore) ConfirmV4HistoryHold(ctx context.Context, index uint64, hold MVCCHistoryHold, activation MVCCActivation, roster raftbootstrap.Digest) (MVCCHistoryWatermarks, error) {
	return s.applyHistoryTransition(ctx, index, hold, MVCCHistoryConfirm, &v4HoldConfirmation{Index: index, Activation: activation, Roster: roster})
}

func (s *pebbleStore) bindV4Confirmation(ctx context.Context, state *mvccHistoryState, h MVCCHistoryHold, proof *v4HoldConfirmation) (err error) {
	if state.Confirmation != nil || !(mvccHistoryState{Hold: h, Confirmation: proof}).validConfirmation(proof.Index) {
		return ErrStaleMVCCHistoryHold
	}
	view := s.db.NewSnapshot()
	defer func() { err = errors.Join(err, view.Close()) }()
	id := raftbootstrap.Identity{Group: h.Source.SourceGroupID, Cluster: proof.Activation.Lineage}
	record, err := s.liveV4Record(view, id)
	if err != nil || !record.DedicatedControl || record.Entry != proof.Activation {
		return errors.Join(ErrStaleMVCCHistoryHold, err)
	}
	rows := v4PinnedMetadata{s, view}
	if err := checkV4ConfigurationIndex(ctx, rows, h.ConfigurationIndex); err != nil {
		return err
	}
	if err := checkV4ParticipantRoster(ctx, rows, id, proof.Index-1, proof.Roster); err != nil {
		return err
	}
	state.Confirmation = proof
	return nil
}
