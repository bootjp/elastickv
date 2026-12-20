package adapter

import (
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

type v4HistoryStore interface {
	store.RaftControlMetadataStore
	store.MVCCHistoryRetainer
}

// PrepareV4MigrationHistory confirms one participant's retention hold. The
// caller supplies the current reservation obtained at an applied catalog
// barrier, and must serialize terminal decisions with participant proposals.
func (i *Internal) PrepareV4MigrationHistory(ctx context.Context, cut distribution.MigrationCut, oldest uint64,
	admission kv.OperationAdmission,
) (hold store.MVCCHistoryHold, err error) {
	group := i.migrationExportGroupID
	st, ok := i.store.(v4HistoryStore)
	proposer, termFenced := i.migrationProposer.(raftengine.TermFencedProposer)
	if !ok || !termFenced || group == 0 || (group != cut.Source.GroupID && group != cut.TargetGroup) ||
		oldest == 0 || admission == nil {
		return hold, errors.WithStack(store.ErrNotSupported)
	}
	ctx, finish, err := admission(ctx, group, kv.AdmissionMaintenance)
	if err != nil {
		return hold, errors.WithStack(err)
	}
	defer func() {
		if finishErr := finish(err); finishErr != nil {
			err = errors.Join(err, finishErr)
			hold = store.MVCCHistoryHold{}
		}
	}()
	return i.prepareV4MigrationHistory(ctx, st, proposer, cut, oldest)
}

func (i *Internal) prepareV4MigrationHistory(ctx context.Context, st v4HistoryStore, proposer raftengine.TermFencedProposer,
	cut distribution.MigrationCut, oldest uint64,
) (store.MVCCHistoryHold, error) {
	term, err := i.v4ParticipantReadTerm(ctx)
	if err != nil {
		return store.MVCCHistoryHold{}, err
	}
	witness, want, err := i.v4LocalHistoryHold(ctx, st, cut)
	if err != nil {
		return want, err
	}
	conf, err := i.mvccHistoryConfiguration()
	if err != nil {
		return want, err
	}
	propose := func(ctx context.Context, history kv.MVCCHistoryHoldCommand) error {
		raw, err := kv.MarshalV4ParticipantHold(kv.V4ParticipantHoldCommand{Cut: cut, Witness: witness, Term: term, History: history,
			ReserveAbort: history.Phase == store.MVCCHistoryPrepare})
		if err != nil {
			return errors.WithStack(err)
		}
		applied, err := proposer.ProposeIfTerm(ctx, term, raw)
		if err != nil {
			return errors.WithStack(err)
		}
		if applied == nil {
			return errors.WithStack(store.ErrStaleMVCCHistoryHold)
		}
		return historyHoldApplyResult(applied.Response)
	}
	hold, err := startOrReadMVCCHistoryHold(ctx, st, MVCCHistoryHoldRequest{Hold: want}, propose)
	if err != nil {
		return hold, err
	}
	return i.agreeMVCCHistoryFloor(ctx, conf, hold, oldest, propose, false)
}

func (i *Internal) v4LocalHistoryHold(ctx context.Context, st v4HistoryStore, cut distribution.MigrationCut) (
	raftbootstrap.Witness, store.MVCCHistoryHold, error,
) {
	var hold store.MVCCHistoryHold
	policy, activation, err := store.ReadRoutePolicy(ctx, st)
	if err != nil {
		return raftbootstrap.Witness{}, hold, errors.WithStack(err)
	}
	witness, err := policy.Witness()
	if err != nil {
		return witness, hold, errors.WithStack(err)
	}
	reservation, err := cut.ReservationDigest()
	if err != nil {
		return witness, hold, errors.WithStack(err)
	}
	if policy.Identity.Group != i.migrationExportGroupID || policy.Reservation != nil ||
		cut.FenceTS != 0 || cut.TargetWatermark != 0 || cut.SourcePrepare != [32]byte{} || cut.TargetPrepare != [32]byte{} {
		return witness, hold, errors.WithStack(store.ErrMigrationOwnership)
	}
	return witness, store.MVCCHistoryHold{
		Source: store.MigrationCaptureIdentity{SourceGroupID: policy.Identity.Group, JobID: cut.JobID, Generation: cut.Version,
			Lineage: kv.V4ParticipantHoldLineage(policy.Identity, reservation), Index: activation},
		ConfigurationIndex: witness.ConfigurationIndex, Start: cut.Source.Start, End: cut.Source.End,
	}, nil
}
