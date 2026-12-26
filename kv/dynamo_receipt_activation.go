package kv

import (
	"bytes"
	"context"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

var (
	ErrDynamoReceiptInactive = errors.New("DynamoDB item receipt format not certified for this Raft group")
	dynamoFormat             = groupFormat{
		key:   []byte(store.ReplicatedControlPrefix + "dynamodb-item-receipt-v1"),
		frame: raftengine.DynamoReceiptActivationFrame, parse: raftengine.DynamoReceiptActivationGroup,
		inactive: ErrDynamoReceiptInactive, required: (*ShardGroup).RequiresDynamoItemReceipts,
	}
)

func (f *kvFSM) ValidateDynamoReceiptRecovery(group uint64, required bool) error {
	return dynamoFormat.validateRecovery(f, group, required)
}

func (f *kvFSM) validateDynamoReceiptProposal(ctx context.Context, group uint64, data []byte, n *raftengine.NativeConfiguration) error {
	if err := dynamoFormat.validateCut(ctx, f, group, n); err != nil {
		return err
	}
	if raftengine.IsDynamoItemFrame(data) {
		if _, err := DecodeDynamoItemRaftPayload(data); err != nil {
			return err
		}
		return dynamoFormat.require(ctx, f.store, group, n)
	}
	return dynamoFormat.validateMarker(ctx, group, data, n)
}

func (g *ShardGroup) RequiresDynamoItemReceipts() bool {
	if g == nil {
		return false
	}
	gate, ok := g.Engine.(interface{ RequiresDynamoItemReceipts() bool })
	return ok && gate.RequiresDynamoItemReceipts()
}

// DynamoItemReceiptsActive is an advisory choice for a new plan only.
// Forwarding and local submissions both recheck it at the Raft owner.
func (s *ShardStore) DynamoItemReceiptsActive(ctx context.Context, primary []byte) (bool, error) {
	route, g, ok := s.routeAndGroupForKey(primary)
	if !ok || g == nil || g.Store == nil {
		return false, ErrOperationGroupResolverUnavailable
	}
	if !g.RequiresDynamoItemReceipts() {
		return false, nil
	}
	marker, err := dynamoFormat.read(ctx, g.Store, route.GroupID)
	if err != nil || marker == nil {
		return false, err
	}
	// A restart can conservatively advance the configuration index to
	// a newer snapshot. A previous cut still forbids opening new V4 plans.
	n, _, stable := g.attemptCut()
	if !stable || !bytes.Equal(marker, dynamoFormat.marker(route.GroupID, n)) {
		return false, ErrDynamoReceiptInactive
	}
	return true, nil
}
