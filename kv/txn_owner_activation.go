package kv

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

// GroupFormatMismatch reports which required formats a membership
// probe could not confirm. A combined envelope cannot be split.
func GroupFormatMismatch(required raftengine.RequiredFeatures) error {
	switch {
	case required.TxnOwners && required.DynamoReceipts:
		return errors.Join(ErrTxnOwnerInactive, ErrDynamoReceiptInactive)
	case required.TxnOwners:
		return ErrTxnOwnerInactive
	case required.DynamoReceipts:
		return ErrDynamoReceiptInactive
	default:
		return errors.WithStack(ErrInvalidRequest)
	}
}

var ownerFormat = groupFormat{
	key:   []byte(store.ReplicatedControlPrefix + "txn-prepare-owner-v1"),
	frame: raftengine.TxnOwnerActivationFrame, parse: raftengine.TxnOwnerActivationGroup,
	inactive: ErrTxnOwnerInactive, required: (*ShardGroup).RequiresTxnOwners,
}

func (f *kvFSM) ValidateTxnOwnerRecovery(group uint64, required bool) error {
	return ownerFormat.validateRecovery(f, group, required)
}

func (f *kvFSM) validateOwnerProposal(ctx context.Context, group uint64, data []byte, n *raftengine.NativeConfiguration) error {
	if group == 0 || group != f.shardGroupID {
		return ErrTxnOwnerInactive
	}
	if !raftengine.IsTxnOwnerFrame(data) {
		if err := ownerFormat.validateCut(ctx, f, group, n); err != nil {
			return err
		}
		return ownerFormat.validateMarker(ctx, group, data, n)
	}
	req, err := ownerRequestForGroup(data, group)
	if err != nil {
		return err
	}
	// Existing owners must finish while a new voter set is being certified.
	// The wire already excludes incompatible peers in both configurations.
	if req.Phase != pb.Phase_PREPARE {
		return ownerFormat.require(ctx, f.store, group, nil)
	}
	if err := ownerFormat.validateCut(ctx, f, group, n); err != nil {
		return err
	}
	return ownerFormat.require(ctx, f.store, group, n)
}

func (f *kvFSM) applyOwnerProtocol(ctx context.Context, data []byte) any {
	if !raftengine.IsTxnOwnerFrame(data) {
		return ownerFormat.applyMarker(ctx, f, data)
	}
	req, err := ownerRequestForGroup(data, f.shardGroupID)
	if err != nil {
		return haltErr(err)
	}
	if err := ownerFormat.require(ctx, f.store, f.shardGroupID, nil); err != nil {
		return haltErr(err)
	}
	return f.applyDecodedRaftData(ctx, data, []*pb.Request{req})
}

func containsPrepare(reqs []*pb.Request) bool {
	for _, r := range reqs {
		if r.GetPhase() == pb.Phase_PREPARE && r.GetIsTxn() {
			return true
		}
	}
	return false
}

// The directory may be ahead of the WAL. Only the replicated marker can
// prohibit applying legacy PREPARE entries in a historical log prefix.
func (f *kvFSM) checkOwnerReplay(ctx context.Context, data []byte, reqs []*pb.Request) error {
	if !raftengine.IsDynamoItemFrame(data) && hasDynamoItemAttempt(reqs) {
		return ErrDynamoReceiptInactive
	}
	if raftengine.IsTxnOwnerFrame(data) {
		return nil
	}
	if hasTxnOwner(reqs) {
		return ErrTxnOwnerInactive
	}
	if !containsPrepare(reqs) {
		return nil
	}
	marker, err := ownerFormat.read(ctx, f.store, f.shardGroupID)
	if err != nil || marker != nil {
		return errors.Join(ErrTxnOwnerInactive, err)
	}
	return nil
}

func validateUnframedTxn(reqs []*pb.Request, owners bool) error {
	if hasTxnOwner(reqs) || (owners && containsPrepare(reqs)) {
		return ErrTxnOwnerInactive
	}
	if hasDynamoItemAttempt(reqs) {
		return ErrDynamoReceiptInactive
	}
	return nil
}
