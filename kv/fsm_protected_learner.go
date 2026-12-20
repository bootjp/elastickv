package kv

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"slices"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
)

func (f *kvFSM) ProtectedLearnerPolicy(ctx context.Context, applied uint64) (raftbootstrap.PolicyRecord, error) {
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	if !ok {
		return raftbootstrap.PolicyRecord{}, errors.WithStack(store.ErrNotSupported)
	}
	policy, err := readAppliedBootstrapPolicy(ctx, metadata, f.NativeGroupIdentity(), applied)
	if err != nil || policy.Reservation == nil {
		return policy, err
	}
	return policy, f.verifyProtectedLearnerReserve(ctx, metadata, *policy.Reservation)
}

func (f *kvFSM) verifyProtectedLearnerReserve(ctx context.Context, metadata store.RaftControlMetadataStore, reservation raftbootstrap.MembershipReservation) error {
	key, err := raftbootstrap.ReceiptKeyAt(f.NativeGroupIdentity(), reservation.ID.ReserveIndex)
	if err != nil {
		return errors.WithStack(err)
	}
	raw, err := metadata.ReadRaftControlMetadata(ctx, key)
	if err != nil {
		return errors.Join(ErrGuardedBootstrapReceiptMissing, err)
	}
	r, err := raftbootstrap.ParseGuardedReceipt(raw)
	entry := f.protectedLearnerEntry(reservation.ID.ReserveIndex)
	entry.Term, entry.Digest = r.Entry.Term, r.Entry.Digest
	if err != nil || r.Kind != raftbootstrap.ControlReserve || r.Verdict != raftbootstrap.GuardedReceiptApplied ||
		r.Entry != entry || r.OperationID != reservation.ID.OperationID || r.Witness != reservation.Expected {
		return errors.Join(ErrGuardedBootstrapReceiptConflict, err)
	}
	return nil
}

func (f *kvFSM) VerifyProtectedLearnerReservation(ctx context.Context, applied raftengine.AppliedEntryIdentity,
	change raftbootstrap.MembershipChangeContext,
) error {
	if applied.Index != change.ID.ReserveIndex || applied.Term == 0 {
		return errors.WithStack(ErrGuardedBootstrapReceiptConflict)
	}
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	key, err := raftbootstrap.ReceiptKeyAt(f.NativeGroupIdentity(), applied.Index)
	if err != nil {
		return errors.WithStack(err)
	}
	raw, err := metadata.ReadRaftControlMetadata(ctx, key)
	if err != nil {
		return errors.Join(ErrGuardedBootstrapReceiptMissing, err)
	}
	receipt, err := raftbootstrap.ParseGuardedReceipt(raw)
	expected := f.protectedLearnerEntry(applied.Index)
	expected.Term, expected.Digest = applied.Term, applied.Digest
	if err != nil || !matchesProtectedLearnerReservationReceipt(receipt, expected, change) {
		return errors.Join(ErrGuardedBootstrapReceiptConflict, err)
	}
	return nil
}

func (f *kvFSM) VerifyProtectedLearnerSnapshotReservation(ctx context.Context, snapshotIndex uint64,
	change raftbootstrap.MembershipChangeContext,
) error {
	if change.ID.ReserveIndex == 0 || change.ID.ReserveIndex > snapshotIndex {
		return errors.WithStack(ErrGuardedBootstrapReceiptConflict)
	}
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	key, err := raftbootstrap.ReceiptKeyAt(f.NativeGroupIdentity(), change.ID.ReserveIndex)
	if err != nil {
		return errors.WithStack(err)
	}
	raw, err := metadata.ReadRaftControlMetadata(ctx, key)
	if err != nil {
		return errors.Join(ErrGuardedBootstrapReceiptMissing, err)
	}
	receipt, err := raftbootstrap.ParseGuardedReceipt(raw)
	expected := f.protectedLearnerEntry(change.ID.ReserveIndex)
	expected.Term, expected.Digest = receipt.Entry.Term, receipt.Entry.Digest
	if err != nil || expected.Term == 0 || expected.Digest == (raftbootstrap.Digest{}) ||
		!matchesProtectedLearnerReservationReceipt(receipt, expected, change) {
		return errors.Join(ErrGuardedBootstrapReceiptConflict, err)
	}
	return nil
}

func matchesProtectedLearnerReservationReceipt(receipt raftbootstrap.GuardedReceipt, expected raftbootstrap.EntryIdentity,
	change raftbootstrap.MembershipChangeContext,
) bool {
	return receipt.Entry == expected && receipt.Kind == raftbootstrap.ControlReserve &&
		receipt.Verdict == raftbootstrap.GuardedReceiptApplied && receipt.OperationID == change.ID.OperationID &&
		receipt.Witness == change.Expected
}

func (f *kvFSM) stageProtectedLearnerPolicy(ctx context.Context, policy raftbootstrap.PolicyRecord) error {
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	key, err := BootstrapPolicyMetadataKey(policy.Identity)
	if err != nil {
		return err
	}
	raw, err := raftbootstrap.MarshalPolicyRecord(policy)
	if err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(metadata.StageRaftControlMetadata(ctx, key, raw))
}

func (f *kvFSM) protectedLearnerEntry(index uint64) raftbootstrap.EntryIdentity {
	id := f.NativeGroupIdentity()
	return raftbootstrap.EntryIdentity{Cluster: id.Cluster, Group: id.Group, Index: index}
}

func protectedLearnerMemberKey(member uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte(store.RaftControlReceiptKeyPrefix+"protected-learner/member/"), member)
}

func (f *kvFSM) ReadProtectedLearnerAddForMember(ctx context.Context, member uint64) (raftengine.ProtectedLearnerAdd, bool, error) {
	var zero raftengine.ProtectedLearnerAdd
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	if !ok {
		return zero, false, errors.WithStack(store.ErrNotSupported)
	}
	data, err := metadata.ReadRaftControlMetadata(ctx, protectedLearnerMemberKey(member))
	if errors.Is(err, store.ErrKeyNotFound) {
		return zero, false, nil
	}
	if err != nil || len(data) != 8 {
		return zero, false, errors.Join(ErrGuardedBootstrapReceiptConflict, err)
	}
	r, found, err := f.ReadProtectedLearnerAdd(ctx, binary.BigEndian.Uint64(data))
	if err != nil || !found || r.Change.Candidate.ID != member {
		return zero, false, errors.Join(ErrGuardedBootstrapReceiptConflict, err)
	}
	return r, true, nil
}

func (f *kvFSM) ReadProtectedLearnerAdd(ctx context.Context, index uint64) (raftengine.ProtectedLearnerAdd, bool, error) {
	metadata, ok := f.store.(store.RaftControlMetadataStore)
	if !ok {
		return raftengine.ProtectedLearnerAdd{}, false, errors.WithStack(store.ErrNotSupported)
	}
	key, err := raftbootstrap.ReceiptKeyAt(f.NativeGroupIdentity(), index)
	if err != nil {
		return raftengine.ProtectedLearnerAdd{}, false, errors.WithStack(err)
	}
	data, err := metadata.ReadRaftControlMetadata(ctx, key)
	if errors.Is(err, store.ErrKeyNotFound) {
		return raftengine.ProtectedLearnerAdd{}, false, nil
	}
	if err != nil {
		return raftengine.ProtectedLearnerAdd{}, false, errors.WithStack(err)
	}
	var receipt raftengine.ProtectedLearnerAdd
	if err := json.Unmarshal(data, &receipt); err != nil {
		return receipt, false, errors.Wrap(err, "decode protected learner receipt")
	}
	if !f.validProtectedLearnerReceipt(receipt, index) {
		return receipt, false, errors.WithStack(ErrGuardedBootstrapReceiptConflict)
	}
	return receipt, true, nil
}

func (f *kvFSM) validProtectedLearnerReceipt(r raftengine.ProtectedLearnerAdd, index uint64) bool {
	entry := f.protectedLearnerEntry(index)
	entry.Term, entry.Digest = r.Entry.Term, r.Entry.Digest
	if r.Entry != entry || r.Entry.Term == 0 || r.Entry.Digest == (raftbootstrap.Digest{}) ||
		r.BeforePolicy == (raftbootstrap.Digest{}) || r.AfterPolicy == (raftbootstrap.Digest{}) {
		return false
	}
	expected := raftengine.LearnerSnapshotRequest{Group: entry.Group, Lineage: entry.Cluster,
		Peer: r.Change.Candidate.ID, AddedIndex: index, Minimum: index, Participation: r.Request.Participation}
	return r.Request == expected && expected.Participation != ([32]byte{})
}

func (f *kvFSM) ApplyProtectedLearnerAdd(ctx context.Context, applied raftengine.AppliedEntryIdentity,
	change raftbootstrap.MembershipChangeContext, before, after raftengine.NativeConfiguration,
) error {
	entry := f.protectedLearnerEntry(applied.Index)
	entry.Term, entry.Digest = applied.Term, applied.Digest
	receipt, found, err := f.ReadProtectedLearnerAdd(ctx, entry.Index)
	if err != nil {
		return err
	}
	if found {
		if receipt.Entry != entry || receipt.Change != change {
			return errors.WithStack(ErrGuardedBootstrapReceiptConflict)
		}
		return validateProtectedLearnerNative(receipt, before, after)
	}
	if err := f.guardNewBootstrapIndex(entry.Index); err != nil {
		return err
	}
	receipt, policy, err := f.planProtectedLearnerAdd(ctx, entry, change)
	if err != nil {
		return err
	}
	if err := validateProtectedLearnerNative(receipt, before, after); err != nil {
		return err
	}
	return f.persistProtectedLearnerAdd(ctx, receipt, policy)
}

func (f *kvFSM) planProtectedLearnerAdd(ctx context.Context, entry raftbootstrap.EntryIdentity,
	change raftbootstrap.MembershipChangeContext,
) (receipt raftengine.ProtectedLearnerAdd, policy raftbootstrap.PolicyRecord, err error) {
	previous, err := f.ProtectedLearnerPolicy(ctx, entry.Index-1)
	if err != nil {
		return receipt, policy, err
	}
	policy, err = raftbootstrap.CompleteProtectedLearner(previous, change, entry.Index)
	if err != nil {
		return receipt, policy, errors.WithStack(err)
	}
	oldDigest, err := raftbootstrap.PolicyDigest(previous)
	if err != nil {
		return receipt, policy, errors.WithStack(err)
	}
	newDigest, err := raftbootstrap.PolicyDigest(policy)
	if err != nil {
		return receipt, policy, errors.WithStack(err)
	}
	return raftengine.ProtectedLearnerAdd{Entry: entry, Change: change, Before: previous.Configuration, After: policy.Configuration,
		BeforePolicy: oldDigest, AfterPolicy: newDigest}, policy, nil
}

func validateProtectedLearnerNative(r raftengine.ProtectedLearnerAdd, before, after raftengine.NativeConfiguration) error {
	if err := VerifyAppliedBootstrapConfiguration(before, r.Before); err != nil {
		return err
	}
	return VerifyAppliedBootstrapConfiguration(after, r.After)
}

// VerifyAppliedBootstrapConfiguration compares the exact native roster and configuration cut.
func VerifyAppliedBootstrapConfiguration(native raftengine.NativeConfiguration, expected raftbootstrap.Configuration) error {
	if native.Index != expected.Index {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	actual := expected
	actual.State = raftbootstrap.ConfState{Voters: native.Voters, VotersOutgoing: native.VotersOutgoing,
		Learners: native.Learners, LearnersNext: native.LearnersNext, AutoLeave: native.AutoLeave}
	return verifyProtectedLearnerRoster(actual, native.Members, expected)
}

func (f *kvFSM) persistProtectedLearnerAdd(ctx context.Context, receipt raftengine.ProtectedLearnerAdd, policy raftbootstrap.PolicyRecord) error {
	applier, ok := f.store.(store.RaftEntryApplier)
	metadata, hasMetadata := f.store.(store.RaftControlMetadataStore)
	if !ok || !hasMetadata {
		return errors.WithStack(store.ErrNotSupported)
	}
	index := receipt.Entry.Index
	members := make([]uint64, 0, len(receipt.After.Members))
	for _, member := range receipt.After.Members {
		members = append(members, member.ID)
	}
	state, err := f.protectedLearnerNamespace(ctx, receipt, members)
	if err != nil {
		return err
	}
	err = applier.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
		if err := f.stageProtectedLearnerPolicy(tx, policy); err != nil {
			return err
		}
		if err := f.stageProtectedLearnerConfiguration(tx, state, &receipt); err != nil {
			return err
		}
		return stageProtectedLearnerAddReceipt(tx, metadata, receipt)
	})
	if err != nil {
		return errors.WithStack(err)
	}
	f.migrationConfigurationIndex.Store(index)
	f.migrationNamespaceVersion.Store(state.Version)
	f.migrationNamespaceMembers = members
	return nil
}

func (f *kvFSM) protectedLearnerNamespace(ctx context.Context, receipt raftengine.ProtectedLearnerAdd, members []uint64) (namespaceConfiguration, error) {
	state, err := readNamespaceConfiguration(ctx, f.store)
	if err != nil {
		return state, err
	}
	if state.Index != receipt.Before.Index {
		return state, errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	state, err = namespaceConfigurationForMembers(state, receipt.Entry.Index, members)
	if err != nil {
		return state, err
	}
	state.Index, state.Members = receipt.Entry.Index, members
	return state, nil
}

func stageProtectedLearnerAddReceipt(ctx context.Context, metadata store.RaftControlMetadataStore, receipt raftengine.ProtectedLearnerAdd) error {
	key, err := raftbootstrap.ReceiptKey(receipt.Entry)
	if err != nil {
		return errors.WithStack(err)
	}
	data, err := json.Marshal(receipt)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := metadata.StageRaftControlMetadata(ctx, key, data); err != nil {
		return errors.WithStack(err)
	}
	memberKey := protectedLearnerMemberKey(receipt.Change.Candidate.ID)
	return errors.WithStack(metadata.StageRaftControlMetadata(ctx, memberKey, binary.BigEndian.AppendUint64(nil, receipt.Entry.Index)))
}

func (f *kvFSM) stageProtectedLearnerConfiguration(ctx context.Context, state namespaceConfiguration, receipt *raftengine.ProtectedLearnerAdd) error {
	if err := f.stageLearnerSnapshotRequests(ctx, state.Index, state.Members, []uint64{receipt.Change.Candidate.ID}); err != nil {
		return err
	}
	pending, err := f.PendingLearnerSnapshots(ctx)
	if err != nil {
		return err
	}
	i := slices.IndexFunc(pending, func(r raftengine.LearnerSnapshotRequest) bool { return r.Peer == receipt.Change.Candidate.ID })
	if i < 0 {
		return errors.WithStack(ErrGuardedBootstrapReceiptMissing)
	}
	receipt.Request = pending[i]
	if !f.validProtectedLearnerReceipt(*receipt, state.Index) {
		return errors.WithStack(ErrGuardedBootstrapReceiptConflict)
	}
	value, err := store.EncodeMigrationNamespaceConfiguration(state)
	if err != nil {
		return errors.WithStack(err)
	}
	ts := max(f.store.LastCommitTS(), 1)
	mutation := []*store.KVPairMutation{{Op: store.OpTypePut, Key: migrationConfigurationIndexKey, Value: value}}
	return errors.WithStack(f.store.ApplyMutationsRaftAt(ctx, mutation, nil, ts, ts, state.Index))
}

// CheckProtectedLearnerCandidate runs on the Raft owner before reserving.
// It prevents an unsupported native/MVCC cut from stranding a reservation.
func (f *kvFSM) CheckProtectedLearnerCandidate(ctx context.Context, policy raftbootstrap.PolicyRecord, member uint64) error {
	if err := CheckMutableOwnership(ctx, f.store); err != nil {
		return err
	}
	return f.checkLearnerStorage(ctx, policy, member)
}

func (f *kvFSM) checkLearnerStorage(ctx context.Context, policy raftbootstrap.PolicyRecord, member uint64) error {
	activation, ok := f.store.(store.MVCCActivationStore)
	if !ok {
		return errors.WithStack(store.ErrNotSupported)
	}
	a, present, err := activation.ReadMVCCActivation(ctx)
	if err != nil || !present || a.Group != policy.Identity.Group || a.Lineage != policy.Identity.Cluster {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	state, err := readNamespaceConfiguration(ctx, f.store)
	if err != nil {
		return err
	}
	if state.Index != policy.Configuration.Index {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	if state.Version != 0 && !slices.Contains(state.Joining, member) {
		return errors.WithStack(ErrMigrationNamespaceProtocol)
	}
	return nil
}
