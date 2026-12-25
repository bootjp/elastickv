package adapter

import (
	"context"

	"github.com/bootjp/elastickv/distribution"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/kv"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"
)

// PrepareV4MigrationTarget submits a plan obtained at the protected catalog
// and source barriers. The target leader supplies its own term and witness.
func (i *Internal) PrepareV4MigrationTarget(ctx context.Context, c kv.V4TargetPrepareCommand, admission kv.OperationAdmission) (
	receipt kv.V4TargetPreparation, err error,
) {
	st, ok := i.store.(v4HistoryStore)
	proposer, termFenced := i.migrationProposer.(raftengine.TermFencedProposer)
	if !ok || !termFenced || admission == nil || c.Cut.TargetGroup != i.migrationExportGroupID {
		return receipt, errors.WithStack(store.ErrNotSupported)
	}
	ctx, finish, err := admission(ctx, c.Cut.TargetGroup, kv.AdmissionMaintenance)
	if err != nil {
		return receipt, errors.WithStack(err)
	}
	defer func() {
		if finishErr := finish(err); finishErr != nil {
			err = errors.Join(err, finishErr)
			receipt = kv.V4TargetPreparation{}
		}
	}()
	return i.prepareAdmittedV4Target(ctx, st, proposer, c)
}

func (i *Internal) prepareAdmittedV4Target(ctx context.Context, st v4HistoryStore, proposer raftengine.TermFencedProposer, c kv.V4TargetPrepareCommand) (kv.V4TargetPreparation, error) {
	var receipt kv.V4TargetPreparation
	var err error
	c.Term, err = i.v4ParticipantReadTerm(ctx)
	if err != nil {
		return receipt, err
	}
	c.Witness, _, err = i.v4LocalHistoryHold(ctx, st, c.Cut)
	if err != nil {
		return receipt, err
	}
	c.CapacityRecords = true
	c.InheritRedisFenceFloor = c.Source.RedisFenceFloor != 0
	if c.InheritRedisFenceFloor {
		ctx, err = i.v4RedisFenceFloorProposal(ctx, c.Term, c.Witness.ConfigurationIndex)
		if err != nil {
			return receipt, err
		}
	}
	return proposeV4TargetPreparation(ctx, proposer, c)
}

func (i *Internal) v4RedisFenceFloorProposal(ctx context.Context, term, configuration uint64) (context.Context, error) {
	verifier, ok := i.leader.(interface {
		VerifyV4RedisFenceFloor(context.Context, uint64) (uint64, error)
	})
	if !ok {
		return nil, errors.WithStack(store.ErrNotSupported)
	}
	index, err := verifier.VerifyV4RedisFenceFloor(ctx, term)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if index != configuration {
		return nil, errors.WithStack(kv.ErrMigrationConfigurationChanged)
	}
	return raftengine.WithProposalConfigurationFence(ctx, index), nil
}

func proposeV4TargetPreparation(ctx context.Context, proposer raftengine.TermFencedProposer,
	c kv.V4TargetPrepareCommand,
) (kv.V4TargetPreparation, error) {
	var empty kv.V4TargetPreparation
	raw, err := kv.MarshalV4TargetPrepare(c)
	if err != nil {
		return empty, errors.WithStack(err)
	}
	result, err := proposer.ProposeIfTerm(ctx, c.Term, raw)
	if err != nil {
		return empty, errors.WithStack(err)
	}
	if result == nil {
		return empty, errors.WithStack(store.ErrMigrationOwnership)
	}
	switch response := result.Response.(type) {
	case kv.V4TargetPreparation:
		return response, nil
	case error:
		return empty, errors.WithStack(response)
	default:
		return empty, errors.WithStack(store.ErrMigrationOwnership)
	}
}

// ApplyV4TargetCheckpoint applies evidence read at the source's applied
// barrier. Callers must resolve the source checkpoint before cross-group
// submission. The RPC payload alone does not authorize a write.
func (i *Internal) ApplyV4TargetCheckpoint(ctx context.Context, cut distribution.MigrationCut, checkpoint kv.V4SourceExportCheckpoint,
	seal bool, admission kv.OperationAdmission,
) (ack proto.Message, err error) {
	return i.applyV4TargetCheckpoint(ctx, cut, checkpoint, seal, false, admission)
}

func (i *Internal) applyV4TargetCheckpoint(ctx context.Context, cut distribution.MigrationCut, checkpoint kv.V4SourceExportCheckpoint,
	seal, open bool, admission kv.OperationAdmission,
) (ack proto.Message, err error) {
	st, ok := i.store.(v4HistoryStore)
	proposer, termFenced := i.migrationProposer.(raftengine.TermFencedProposer)
	if !ok || !termFenced || admission == nil || cut.TargetGroup != i.migrationExportGroupID {
		return nil, errors.WithStack(store.ErrNotSupported)
	}
	ctx, finish, err := admission(ctx, cut.TargetGroup, kv.AdmissionMaintenance)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	defer func() {
		if finishErr := finish(err); finishErr != nil {
			ack, err = nil, errors.Join(err, finishErr)
		}
	}()
	return i.proposeV4TargetCheckpoint(ctx, st, proposer, cut, checkpoint, seal, open)
}

func (i *Internal) proposeV4TargetCheckpoint(ctx context.Context, st v4HistoryStore, proposer raftengine.TermFencedProposer,
	cut distribution.MigrationCut, checkpoint kv.V4SourceExportCheckpoint, seal, open bool,
) (proto.Message, error) {
	term, err := i.v4ParticipantReadTerm(ctx)
	if err != nil {
		return nil, err
	}
	witness, _, err := i.v4LocalHistoryHold(ctx, st, cut)
	if err != nil {
		return nil, err
	}
	raw, err := kv.MarshalV4TargetTransfer(kv.V4TargetTransferCommand{Cut: cut, Witness: witness, Term: term, Checkpoint: checkpoint, Seal: seal, Open: open})
	if err != nil {
		return nil, errors.WithStack(err)
	}
	result, err := proposer.ProposeIfTerm(ctx, term, raw)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return decodeV4TargetCheckpointAck(result)
}

func decodeV4TargetCheckpointAck(result *raftengine.ProposalResult) (proto.Message, error) {
	if result == nil {
		return nil, errors.WithStack(store.ErrMigrationOwnership)
	}
	switch response := result.Response.(type) {
	case *pb.MigrationV4HeaderAck:
		return response, nil
	case *pb.MigrationV4PageAck:
		return response, nil
	case *pb.MigrationV4SealAck:
		return response, nil
	case error:
		return nil, errors.WithStack(response)
	default:
		return nil, errors.WithStack(store.ErrMigrationOwnership)
	}
}
