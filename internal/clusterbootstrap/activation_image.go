package clusterbootstrap

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func (spec *GroupBootstrapSpec) snapshotCipher() *encryption.Cipher {
	if spec.Domain != nil && spec.Domain.Encryption != nil {
		return spec.Domain.Encryption.wiring.Cipher
	}
	return nil
}

func (g *GroupOpen) ValidatePendingActivation(st store.MVCCStore, cipher *encryption.Cipher) error {
	if g.Spec == nil || !g.Native.Pending() {
		return nil
	}
	expected := etcd.WALIdentity{NodeID: g.Spec.Config.Local.Member, Identity: g.Spec.Intent.Identity}
	var err error
	expected.BaselineDigest, err = raftbootstrap.ConfigurationDigest(g.Spec.Intent.Baseline)
	if err != nil {
		return errors.WithStack(err)
	}
	id, err := selectedPreparation(g.Spec.Dir, expected)
	if err != nil {
		return err
	}
	r, present, err := g.Native.Payload()
	if err != nil || !present {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return g.Spec.validateActivationImage(g.Native.Peers(), g.Native.SnapshotCut(), r, id, st, cipher)
}

func (spec *GroupBootstrapSpec) validateActivationImage(peers []etcd.Peer, cut etcd.SnapshotCut, payload io.Reader, id etcd.WALIdentity, st store.MVCCStore, cipher *encryption.Cipher) error {
	if err := spec.validateReceivedPeers(peers); err != nil {
		return err
	}
	r := bufio.NewReader(payload)
	if err := spec.validateSnapshotHeader(r); err != nil {
		return err
	}
	// Prepared images carry the current configuration in their control rows.
	if id.Identity.Group == 0 || id.PreparationDigest != (raftbootstrap.Digest{}) {
		return spec.inspectReceivedRows(peers, id, cut, st, r, cipher)
	}
	return validateSnapshotConfiguration(spec.Intent.Baseline, peers)
}

func validateSnapshotConfiguration(config raftbootstrap.Configuration, peers []etcd.Peer) error {
	if err := validateBootstrapPeerAddresses(config, peers); err != nil {
		return err
	}
	return errors.WithStack(etcd.ValidateSnapshotSuffrage(peers, config.State))
}

func (spec *GroupBootstrapSpec) inspectReceivedRows(peers []etcd.Peer, id etcd.WALIdentity, cut etcd.SnapshotCut, st store.MVCCStore, body io.Reader, cipher *encryption.Cipher) error {
	local, ok := st.(kv.BootstrapMetadataReader)
	if !ok {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	ctx := context.Background()
	p, err := kv.ReadPreparedBootstrapActivation(ctx, local, id.Identity)
	if err != nil && !errors.Is(err, store.ErrKeyNotFound) {
		return errors.WithStack(err)
	}
	hasLocal := err == nil
	if hasLocal && id.PreparationDigest == (raftbootstrap.Digest{}) {
		return errors.Wrap(etcd.ErrWALIdentity, "retained preparation requires a v2 WAL")
	}
	return errors.WithStack(kv.InspectBootstrapSnapshotMetadata(spec.Dir, body, cipher, func(applied uint64, rows kv.BootstrapMetadataReader) error {
		if id.PreparationDigest != (raftbootstrap.Digest{}) {
			if err := spec.validateCandidateRows(ctx, id, cut, applied, rows, local, p, hasLocal, peers); err != nil {
				return err
			}
		} else {
			_, err := kv.ReadPreparedBootstrapActivation(ctx, rows, id.Identity)
			if !errors.Is(err, store.ErrKeyNotFound) {
				return errors.Join(etcd.ErrWALIdentity, err)
			}
		}
		if id.Identity.Group == 0 {
			return spec.validateReceivedTSOControl(ctx, peers, id, cut, applied, rows, local)
		}
		return nil
	}))
}

func (spec *GroupBootstrapSpec) validateCandidateRows(ctx context.Context, id etcd.WALIdentity, cut etcd.SnapshotCut, applied uint64, rows, local kv.BootstrapMetadataReader, p kv.PreparedBootstrapActivation, hasLocal bool, peers []etcd.Peer) error {
	if applied != cut.Index {
		err := errors.Wrap(raftbootstrap.ErrInconsistent, "snapshot body applied index differs from selected cut")
		if id.Identity.Group == 0 {
			return errors.Join(kv.ErrTSODurableBacking, err)
		}
		return err
	}

	if err := spec.validateImageRows(ctx, id, cut, rows, peers); err != nil {
		return err
	}
	if !hasLocal {
		return nil
	}
	// The candidate manifest is usable only after validating its signatures
	// and comparing its digest with the independent preparation pin.
	cmd, err := kv.ReadSlotPublication(ctx, rows, id.Identity)
	if err == nil {
		return validateImageSourceManifest(p, id, cmd.Manifest)
	}
	if !errors.Is(err, store.ErrKeyNotFound) {
		return errors.WithStack(err)
	}
	candidate, err := kv.ReadPreparedBootstrapActivation(ctx, rows, id.Identity)
	if err != nil {
		return errors.WithStack(err)
	}
	if candidate.Manifest != nil {
		return validatePreparedManifest(p, id, *candidate.Manifest)
	}
	return spec.validateLocalPreparation(local, p, id)
}

func (spec *GroupBootstrapSpec) validateImageRows(ctx context.Context, id etcd.WALIdentity, cut etcd.SnapshotCut, rows kv.BootstrapMetadataReader, peers []etcd.Peer) error {
	prepared, err := kv.ReadPreparedBootstrapActivation(ctx, rows, id.Identity)
	if err != nil {
		return errors.WithStack(err)
	}
	if prepared.ManifestDigest != id.PreparationDigest {
		return errors.WithStack(etcd.ErrWALIdentity)
	}
	key, err := kv.BootstrapPolicyMetadataKey(id.Identity)
	if err != nil {
		return errors.WithStack(err)
	}
	raw, err := rows.ReadRaftControlMetadata(ctx, key)
	if errors.Is(err, store.ErrKeyNotFound) {
		if err := validateSnapshotConfiguration(spec.Intent.Baseline, peers); err != nil {
			return err
		}
		if err := kv.ValidateUnactivatedCheckpoint(ctx, rows, prepared, cut.Index); err != nil {
			return errors.WithStack(err)
		}
		return spec.validateLocalPreparation(rows, prepared, id)
	}
	if err != nil {
		return errors.WithStack(err)
	}
	return spec.validateActivatedImageRows(ctx, id, cut, rows, peers, prepared, raw)
}

func (spec *GroupBootstrapSpec) validateActivatedImageRows(ctx context.Context, id etcd.WALIdentity, cut etcd.SnapshotCut, rows kv.BootstrapMetadataReader, peers []etcd.Peer, prepared kv.PreparedBootstrapActivation, raw []byte) error {
	p, err := raftbootstrap.ParsePolicyRecord(raw)
	if err != nil || p.Identity != id.Identity || p.ActivationIndex > cut.Index {
		return errors.Join(err, raftbootstrap.ErrInconsistent)
	}
	if p.BaselineDigest != id.BaselineDigest {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	if err := validateSnapshotConfiguration(p.Configuration, peers); err != nil {
		return err
	}
	if err := validateProvisionedConfiguration(spec, id, p.Configuration); err != nil {
		return err
	}
	return spec.validateImagePolicy(ctx, id, cut, rows, prepared, p)
}
func (spec *GroupBootstrapSpec) validateImagePolicy(ctx context.Context, id etcd.WALIdentity, cut etcd.SnapshotCut, rows kv.BootstrapMetadataReader, prepared kv.PreparedBootstrapActivation, p raftbootstrap.PolicyRecord) error {
	if err := spec.validatePolicyAtCut(rows, prepared, p, cut); err != nil {
		return err
	}
	cmd, err := kv.ReadSlotPublication(ctx, rows, id.Identity)
	if err != nil {
		return errors.Wrap(err, "missing or invalid portable activation certificate")
	}
	if cut.Index <= cmd.Proof.Receipt.Entry.Index || cmd.Proof.Receipt.Entry.Term > cut.Term {
		return errors.Wrap(raftbootstrap.ErrInconsistent, "activation proof exceeds selected snapshot cut")
	}
	if err := validateImageSourceManifest(prepared, id, cmd.Manifest); err != nil {
		return err
	}
	if len(spec.Config.Activation) != 0 {
		if err := validateBootstrapActivationRequest(spec.Config.Activation, id); err != nil {
			return err
		}
	}
	if err := spec.compareLocalSlot(id, cmd.Proof.Receipt.Entry); err != nil {
		return err
	}
	return errors.WithStack(kv.ValidateRecoveredActivationReceipt(ctx, rows, prepared, p.ActivationIndex, cmd.Proof.Receipt.Entry))
}

// The original signatory owns this preparation row. The destination's
// membership is checked against the separately authenticated current policy.
func validateImageSourceManifest(p kv.PreparedBootstrapActivation, id etcd.WALIdentity, manifest raftbootstrap.BaselineManifest) error {
	id.NodeID = p.Probe.Evidence.MemberID
	return validatePreparedManifest(p, id, manifest)
}

func (g *GroupOpen) RestorePendingDataFSM(st store.MVCCStore, cipher *encryption.Cipher, sm raftengine.StateMachine) error {
	if !g.Native.Pending() {
		return nil
	}
	if err := g.ValidatePendingActivation(st, cipher); err != nil {
		return err
	}
	return errors.WithStack(g.Native.RestorePendingFSM(sm))
}

func (spec *GroupBootstrapSpec) compareLocalSlot(id etcd.WALIdentity, expected raftbootstrap.EntryIdentity) error {
	retained, err := readCommittedActivation(filepath.Join(spec.Dir, "wal"), expected.Index)
	if err != nil {
		return err
	}
	actual, _, err := spec.retainedActivationSlot(id, expected.Index, retained)
	if err != nil {
		return err
	}
	if retained != nil && actual != expected {
		return errors.Wrap(raftbootstrap.ErrInconsistent, "local committed WAL contradicts received activation proof")
	}
	return spec.compareCachedSlot(id, expected)
}
func (spec *GroupBootstrapSpec) compareCachedSlot(id etcd.WALIdentity, expected raftbootstrap.EntryIdentity) error {
	slot, err := spec.loadActivationSlot(id)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if slot != expected {
		return errors.Wrap(raftbootstrap.ErrInconsistent, "local committed activation contradicts received proof")
	}
	return nil
}

// Activated images and owner checkpoints require a published certificate.
func (spec *GroupBootstrapSpec) validatePolicyAtCut(rows kv.BootstrapMetadataReader, prepared kv.PreparedBootstrapActivation, p raftbootstrap.PolicyRecord, cut etcd.SnapshotCut) error {
	return spec.validateActivationPolicyGeneration(rows, prepared, p, cut, true)
}

func (spec *GroupBootstrapSpec) validateActivationPolicyGeneration(rows kv.BootstrapMetadataReader, prepared kv.PreparedBootstrapActivation, p raftbootstrap.PolicyRecord, cut etcd.SnapshotCut, published bool) error {
	applied := cut.Index
	baseline := prepared.Probe.BaselineContext
	if p.Generation == 1 {
		return errors.WithStack(kv.ValidateRecoveredGenerationOnePolicy(context.Background(), rows, baseline, p, applied, published))
	}
	if p.Identity.Group != 0 && p.Reservation == nil {
		if bootstrapBaselineHasMember(baseline.Configuration, spec.Config.Local.Member) {
			return spec.validateCommittedLearnerPolicy(rows, baseline, p, cut)
		}
		return spec.validateLearnerGrantPolicy(rows, prepared, p, cut, nil)
	}
	reservation := p.Reservation
	if reservation == nil || reservation.ID.ReserveIndex <= p.ActivationIndex || reservation.ID.ReserveIndex > applied {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	initial, err := raftbootstrap.InitialActivationPolicy(baseline, p.ActivationIndex)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := raftbootstrap.ValidateReservationTransition(initial, p); err != nil {
		return errors.WithStack(err)
	}
	return spec.verifyCommittedReservation(rows, p)
}
func (spec *GroupBootstrapSpec) verifyCommittedReservation(rows kv.BootstrapMetadataReader, p raftbootstrap.PolicyRecord) error {
	reservation := p.Reservation
	index := reservation.ID.ReserveIndex
	entry, err := readCommittedActivation(filepath.Join(spec.Dir, "wal"), index)
	if err != nil {
		return err
	}
	if entry == nil || entry.GetType() != raftpb.EntryNormal || len(entry.Data) <= 9 || entry.Data[0] != 1 {
		return errors.Wrap(raftbootstrap.ErrInconsistent, "missing committed policy transition")
	}
	payload, err := spec.activationPlaintext(index, entry.Data[9:])
	if err != nil {
		return err
	}
	command, err := reservationCommand(p, payload)
	if err != nil {
		return err
	}
	slot := raftbootstrap.EntryIdentity{Index: index, Term: entry.GetTerm(), Group: p.Identity.Group, Cluster: p.Identity.Cluster, Digest: raftengine.NewAppliedEntryIdentity(index, entry.GetTerm(), 0, payload).Digest}
	return verifyReserveReceipt(rows, command, slot)
}

// An original voter can witness the transition directly in its committed
// suffix, including before any learner has opened a catch-up session.
func (spec *GroupBootstrapSpec) validateCommittedLearnerPolicy(rows kv.BootstrapMetadataReader, baseline raftbootstrap.BaselineContext, p raftbootstrap.PolicyRecord, cut etcd.SnapshotCut) error {
	index := p.LastConfigurationIndex
	if index <= p.ActivationIndex || index > cut.Index {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	entry, err := spec.committedLearnerEntry(index, cut)
	if err != nil {
		return err
	}
	change, err := committedLearnerChange(entry)
	if err != nil {
		return err
	}
	initial, err := raftbootstrap.InitialActivationPolicy(baseline, p.ActivationIndex)
	if err != nil {
		return errors.WithStack(err)
	}
	intent := raftbootstrap.ProtectedLearnerIntent{PeerID: change.PeerID, Candidate: change.Candidate}
	cmd := raftbootstrap.GuardedCommand{Witness: change.Expected, OperationID: change.ID.OperationID}
	reserved, err := raftbootstrap.ReserveProtectedLearner(initial, cmd, change.ID.ReserveIndex, intent)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := spec.verifyCommittedReservation(rows, reserved); err != nil {
		return err
	}
	complete, err := raftbootstrap.CompleteProtectedLearner(reserved, change, index)
	if err != nil {
		return errors.WithStack(err)
	}
	if err := equalLearnerPolicy(complete, p); err != nil {
		return err
	}
	return validateCommittedLearnerReceipt(rows, reserved, complete, change, entry)
}

func (spec *GroupBootstrapSpec) committedLearnerEntry(index uint64, cut etcd.SnapshotCut) (*raftpb.Entry, error) {
	entry, err := readCommittedActivation(filepath.Join(spec.Dir, "wal"), index)
	if err != nil || entry == nil || entry.GetType() != raftpb.EntryConfChange || (cut.Term != 0 && entry.GetTerm() > cut.Term) {
		return nil, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return entry, nil
}

func committedLearnerChange(entry *raftpb.Entry) (raftbootstrap.MembershipChangeContext, error) {
	var cc raftpb.ConfChange
	if err := proto.Unmarshal(entry.Data, &cc); err != nil || cc.GetType() != raftpb.ConfChangeAddLearnerNode {
		return raftbootstrap.MembershipChangeContext{}, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	change, err := raftbootstrap.ParseMembershipChangeContext(cc.Context)
	if err != nil || cc.GetNodeId() != change.Candidate.ID {
		return raftbootstrap.MembershipChangeContext{}, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return change, nil
}

func validateCommittedLearnerReceipt(rows kv.BootstrapMetadataReader, reserved, complete raftbootstrap.PolicyRecord, change raftbootstrap.MembershipChangeContext, entry *raftpb.Entry) error {
	index := complete.LastConfigurationIndex
	raw, err := readLearnerAddRow(rows, complete.Identity, index)
	if err != nil {
		return err
	}
	var receipt raftengine.ProtectedLearnerAdd
	if err := json.Unmarshal(raw, &receipt); err != nil {
		return errors.WithStack(err)
	}
	if err := validateLearnerReceiptEntry(receipt, reserved, complete, change, entry); err != nil {
		return err
	}
	if receipt.Request.AddedIndex != index || !learnerRequestMatches(receipt.Request, change.Candidate.ID, complete.Identity) {
		return errors.WithStack(raftbootstrap.ErrInconsistent)
	}
	if err := equalLearnerConfiguration(receipt.Before, reserved.Configuration); err != nil {
		return err
	}
	return equalLearnerConfiguration(receipt.After, complete.Configuration)
}

func learnerRequestMatches(request raftengine.LearnerSnapshotRequest, peer uint64, id raftbootstrap.Identity) bool {
	return request.Peer == peer && request.Group == id.Group && request.Lineage == id.Cluster &&
		request.Minimum == request.AddedIndex && request.Participation != ([32]byte{})
}

func validateLearnerReceiptEntry(receipt raftengine.ProtectedLearnerAdd, reserved, complete raftbootstrap.PolicyRecord, change raftbootstrap.MembershipChangeContext, entry *raftpb.Entry) error {
	index := complete.LastConfigurationIndex
	before, err := raftbootstrap.PolicyDigest(reserved)
	if err != nil {
		return errors.WithStack(err)
	}
	after, err := raftbootstrap.PolicyDigest(complete)
	witness := raftengine.NewAppliedEntryIdentity(index, entry.GetTerm(), int32(entry.GetType()), entry.Data)
	if err != nil || receipt.BeforePolicy != before || receipt.AfterPolicy != after || receipt.Change != change ||
		receipt.Entry != (raftbootstrap.EntryIdentity{Cluster: complete.Identity.Cluster, Group: complete.Identity.Group, Index: index, Term: witness.Term, Digest: witness.Digest}) {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return nil
}

func reservationCommand(p raftbootstrap.PolicyRecord, payload []byte) (raftbootstrap.GuardedCommand, error) {
	reservation := p.Reservation
	command, matched, err := kv.ParseGuardedBootstrapCommand(payload)
	if err != nil || !matched || command.Kind != raftbootstrap.ControlReserve || command.Witness != reservation.Expected || command.OperationID != reservation.ID.OperationID {
		return command, errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return command, validateReservationPayload(p, command)
}

func validateReservationPayload(p raftbootstrap.PolicyRecord, command raftbootstrap.GuardedCommand) error {
	if intent, protected, err := raftbootstrap.ParseProtectedLearnerIntent(command.Inner); protected {
		if err != nil {
			return errors.WithStack(err)
		}
		previous := p
		previous.Reservation = nil
		previous.Generation--
		reserved, err := raftbootstrap.ReserveProtectedLearner(previous, command, p.Reservation.ID.ReserveIndex, intent)
		if err != nil {
			return errors.WithStack(err)
		}
		return equalLearnerPolicy(reserved, p)
	}
	raw, err := raftbootstrap.MarshalPolicyRecord(p)
	if err != nil || !bytes.Equal(command.Inner, raw) {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return nil
}

func verifyReserveReceipt(rows kv.BootstrapMetadataReader, command raftbootstrap.GuardedCommand, slot raftbootstrap.EntryIdentity) error {
	key, err := raftbootstrap.ReceiptKey(slot)
	if err != nil {
		return errors.WithStack(err)
	}
	raw, err := rows.ReadRaftControlMetadata(context.Background(), key)
	if err != nil {
		return errors.WithStack(err)
	}
	r, err := raftbootstrap.ParseGuardedReceipt(raw)
	if err != nil || r.Entry != slot || r.Verdict != raftbootstrap.GuardedReceiptApplied || r.Kind != command.Kind || r.OperationID != command.OperationID || r.Witness != command.Witness {
		return errors.Join(raftbootstrap.ErrInconsistent, err)
	}
	return nil
}
