package kv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"log/slog"
	"math"

	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

var (
	dynamoReceiptControlKey  = []byte(store.ReplicatedControlPrefix + "dynamodb-item-receipt-v1")
	ErrDynamoReceiptInactive = errors.New("DynamoDB item receipt format not certified for this Raft group")
)

type dynamoReceiptProofKey struct{}

// DynamoReceiptProbe checks the group and the actual Raft member behind an
// advertised address. Probing a different group on the same host is insufficient.
type DynamoReceiptProbe func(ctx context.Context, address string, group, member uint64) error

func dynamoActivationMarker(group uint64, n raftengine.NativeConfiguration) []byte {
	v4 := attemptMarker(group, n)
	if len(v4) < 2 || group == 0 {
		return nil
	}
	header := binary.BigEndian.AppendUint64([]byte(raftengine.DynamoReceiptActivationFrame), group)
	return append(header, v4[1:]...)
}

// An apply checks only durable state that preceded this entry. Admission
// additionally requires a certificate for the current native configuration.
func requireDynamoActivation(ctx context.Context, st store.MVCCStore, group uint64, n *raftengine.NativeConfiguration) error {
	value, err := readDynamoActivation(ctx, st, group)
	if err != nil {
		return err
	}
	if value == nil || (n != nil && !bytes.Equal(value, dynamoActivationMarker(group, *n))) {
		return ErrDynamoReceiptInactive
	}
	return nil
}

func readDynamoActivation(ctx context.Context, st store.MVCCStore, group uint64) ([]byte, error) {
	key := dynamoReceiptControlKey
	value, err := st.GetAt(store.WithInternalControlRead(ctx, key), key, math.MaxUint64)
	if errors.Is(err, store.ErrKeyNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.WithStack(err)
	}
	owner, ok := raftengine.DynamoReceiptActivationGroup(value)
	if !ok || owner != group {
		return nil, errors.WithStack(ErrTxnInvalidMeta)
	}
	return value, nil
}

func (f *kvFSM) ValidateDynamoReceiptRecovery(group uint64, required bool) error {
	err := requireDynamoActivation(context.Background(), f.store, group, nil)
	if errors.Is(err, ErrDynamoReceiptInactive) {
		return nil
	}
	if err != nil || !required || f.shardGroupID != group {
		return errors.Join(ErrDynamoReceiptInactive, err)
	}
	return nil
}

func (f *kvFSM) applyDynamoActivation(ctx context.Context, data []byte) any {
	writer, ok := f.store.(store.ReplicatedControlStore)
	group, valid := raftengine.DynamoReceiptActivationGroup(data)
	if !ok || !valid || group != f.shardGroupID || f.pendingApplyIdx == 0 {
		return haltErr(ErrDynamoReceiptInactive)
	}
	// The existing activation carries the digest for exactly the same cut.
	v4, err := f.store.GetAt(store.WithInternalControlRead(ctx, attemptControlKey), attemptControlKey, math.MaxUint64)
	if err != nil || len(v4) < 2 || v4[0] != raftEncodeTxnAttemptActivation || !bytes.Equal(v4[1:], data[len(raftengine.DynamoReceiptActivationFrame)+uint64FieldSize:]) {
		return haltErr(errors.Join(ErrDynamoReceiptInactive, err))
	}
	if _, err := writer.ApplyReplicatedControlState(ctx, dynamoReceiptControlKey, data, f.pendingApplyIdx); err != nil {
		return haltErr(err)
	}
	return nil
}

func (f *kvFSM) validateDynamoReceiptProposal(ctx context.Context, group uint64, data []byte, n *raftengine.NativeConfiguration) error {
	if n == nil || !stableAttemptConfiguration(*n) || group == 0 || f.shardGroupID != group {
		return ErrDynamoReceiptInactive
	}
	active, err := attemptRecorded(ctx, f.store, group, *n)
	if err != nil || !active {
		return errors.Join(ErrDynamoReceiptInactive, err)
	}
	if raftengine.IsDynamoItemFrame(data) {
		if _, err := DecodeDynamoItemRaftPayload(data); err != nil {
			return err
		}
		return requireDynamoActivation(ctx, f.store, group, n)
	}
	return validateDynamoMarker(ctx, group, data, n)
}

func validateDynamoMarker(ctx context.Context, group uint64, data []byte, n *raftengine.NativeConfiguration) error {
	proof, _ := ctx.Value(dynamoReceiptProofKey{}).([]byte)
	if !bytes.Equal(proof, data) || !bytes.Equal(data, dynamoActivationMarker(group, *n)) || raftengine.ProposalConfigurationFence(ctx) != n.Index {
		return ErrDynamoReceiptInactive
	}
	return nil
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
	marker, err := readDynamoActivation(ctx, g.Store, group)
	if err != nil || marker == nil {
		return false, err
	}
	// A restart can conservatively advance the configuration index to
	// a newer snapshot. A previous cut still forbids opening new V4 plans.
	n, _, stable := g.attemptCut()
	if !stable || !bytes.Equal(marker, dynamoActivationMarker(group, n)) {
		return false, ErrDynamoReceiptInactive
	}
	return true, nil
}

func (s *ShardStore) fenceItemReceiptFormat(ctx context.Context, g *ShardGroup, version uint64) bool {
	return gatherItemReceiptReadFence(ctx, g) && s.ReadFenceRouteVersion() == version
}

func (g *ShardGroup) activateDynamoReceipts(ctx context.Context, probe DynamoReceiptProbe) error {
	group := g.attemptGroupID()
	n, term, ok := g.attemptCut()
	if !ok || group == 0 || !g.RequiresDynamoItemReceipts() || probe == nil {
		return ErrDynamoReceiptInactive
	}
	if err := requireDynamoActivation(ctx, g.Store, group, &n); !errors.Is(err, ErrDynamoReceiptInactive) {
		return err
	}
	active, err := attemptRecorded(ctx, g.Store, group, n)
	if !active || err != nil {
		return errors.Join(ErrDynamoReceiptInactive, err)
	}
	if err := probeAttemptMembers(ctx, n, func(c context.Context, address string, member uint64) error { return probe(c, address, group, member) }); err != nil {
		return err
	}
	p, ok := g.Proposer().(raftengine.TermFencedProposer)
	if !ok {
		return ErrDynamoReceiptInactive
	}
	return proposeDynamoActivation(ctx, p, term, group, n)
}

func proposeDynamoActivation(ctx context.Context, p raftengine.TermFencedProposer, term, group uint64, n raftengine.NativeConfiguration) error {
	marker := dynamoActivationMarker(group, n)
	ctx = context.WithValue(raftengine.WithProposalConfigurationFence(ctx, n.Index), dynamoReceiptProofKey{}, marker)
	_, err := p.ProposeIfTerm(ctx, term, marker)
	if err != nil {
		return errors.WithStack(err)
	}
	slog.InfoContext(ctx, "DynamoDB item receipts activated", "group", group, "configuration_index", n.Index)
	return nil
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
	marker, err := readDynamoActivation(ctx, g.Store, route.GroupID)
	if err != nil || marker == nil {
		return false, err
	}
	return g.canForwardRecoveredReceipt(ctx, route.GroupID, marker)
}

func (g *ShardGroup) canForwardRecoveredReceipt(ctx context.Context, group uint64, marker []byte) (bool, error) {
	n, _, stable := g.attemptCut()
	if !stable || bytes.Equal(marker, dynamoActivationMarker(group, n)) {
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
	if !ok || g == nil || g.Store == nil || g.Engine == nil {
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
