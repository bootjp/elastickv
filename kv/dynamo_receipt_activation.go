package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"math"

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
	route, g, version, ok := s.routeAndGroupForKeyWithVersion(primary)
	if !ok || g == nil || g.Store == nil {
		return false, ErrOperationGroupResolverUnavailable
	}
	if !g.RequiresDynamoItemReceipts() {
		return false, nil
	}
	if g.Engine.State() != raftengine.StateLeader && !s.fenceItemReceiptFormat(ctx, g, version) {
		return false, ErrDynamoReceiptInactive
	}
	// A promoted route uses the generation-scoped OCC frame, which cannot
	// carry a V5 item receipt. Only choose here, before an attempt is pinned.
	if g.generationRoute(ctx, route) {
		return false, nil
	}
	return g.dynamoItemReceiptAtCurrentCut(ctx, route.GroupID)
}

func (g *ShardGroup) dynamoItemReceiptAtCurrentCut(ctx context.Context, group uint64) (bool, error) {
	marker, err := dynamoFormat.read(ctx, g.Store, group)
	if err != nil || marker == nil {
		return false, err
	}
	// A restart can conservatively advance the configuration index to
	// a newer snapshot. A previous cut still forbids opening new V4 plans.
	n, _, stable := g.attemptCut()
	if !stable || !bytes.Equal(marker, dynamoFormat.marker(group, n)) {
		return false, ErrDynamoReceiptInactive
	}
	return true, nil
}

func (s *ShardStore) fenceItemReceiptFormat(ctx context.Context, g *ShardGroup, version uint64) bool {
	return gatherItemReceiptReadFence(ctx, g) && s.ReadFenceRouteVersion() == version
}

// CanForwardDynamoItemReceipt lets a follower use the replicated format
// after snapshot recovery raised its local configuration index. This is
// only an ingress decision. The owner still checks both current markers.
func (s *ShardStore) CanForwardDynamoItemReceipt(ctx context.Context, primary []byte) (bool, error) {
	route, g, version, ok := s.routeAndGroupForKeyWithVersion(primary)
	if !ok || g == nil || g.Store == nil || !g.RequiresDynamoItemReceipts() {
		return false, nil
	}
	if g.Engine.State() != raftengine.StateFollower {
		return false, nil
	}
	if !s.fenceItemReceiptFormat(ctx, g, version) {
		return false, ErrDynamoReceiptInactive
	}
	if g.generationRoute(ctx, route) {
		return false, nil
	}
	marker, err := dynamoFormat.read(ctx, g.Store, route.GroupID)
	if err != nil || marker == nil {
		return false, err
	}
	return g.canForwardRecoveredReceipt(ctx, route.GroupID, marker)
}

func (g *ShardGroup) canForwardRecoveredReceipt(ctx context.Context, group uint64, marker []byte) (bool, error) {
	n, _, stable := g.attemptCut()
	if !stable || bytes.Equal(marker, dynamoFormat.marker(group, n)) {
		return false, nil
	}
	prior, err := g.Store.GetAt(store.WithInternalControlRead(ctx, attemptControlKey), attemptControlKey, math.MaxUint64)
	if err != nil {
		return false, errors.WithStack(err)
	}
	return len(prior) == 1+sha256.Size && prior[0] == raftEncodeTxnAttemptActivation && bytes.Equal(prior[1:], marker[len(marker)-sha256.Size:]), nil
}

// CanForwardDynamoTableReceipt preserves the V4 attempt when snapshot
// installation leaves the follower with a conservative configuration index.
// The owner revalidates its own certificate before admitting that attempt.
func (s *ShardStore) CanForwardDynamoTableReceipt(ctx context.Context, primary []byte) (bool, error) {
	_, g, version, ok := s.routeAndGroupForKeyWithVersion(primary)
	if !ok || g == nil || g.Store == nil || !g.RequiresDynamoItemReceipts() {
		return false, nil
	}
	if g.Engine.State() != raftengine.StateFollower {
		return false, nil
	}
	// A follower with no local marker can use the existing legacy path.
	// A positive recovery decision still needs the owner fence.
	present, err := g.hasDynamoTableReceiptMarker(ctx)
	if err != nil || !present {
		return false, err
	}
	if !s.fenceItemReceiptFormat(ctx, g, version) {
		return false, ErrTxnAttemptInactive
	}
	return g.hasDynamoTableReceiptMarker(ctx)
}

func (g *ShardGroup) hasDynamoTableReceiptMarker(ctx context.Context) (bool, error) {
	marker, err := g.Store.GetAt(store.WithInternalControlRead(ctx, attemptControlKey), attemptControlKey, math.MaxUint64)
	if errors.Is(err, store.ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, errors.WithStack(err)
	}
	if len(marker) != 1+sha256.Size || marker[0] != raftEncodeTxnAttemptActivation {
		return false, ErrTxnAttemptInactive
	}
	return true, nil
}
