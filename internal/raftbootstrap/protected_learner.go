package raftbootstrap

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"slices"

	"github.com/cockroachdb/errors"
)

const protectedLearnerIntentMagic = "EKVLA001"
const protectedLearnerIntentHeader = len(protectedLearnerIntentMagic) + 8 + checksumSize + 4

// ProtectedLearnerIntent is the controller's pinned candidate. The enclosing
// Reserve command binds it to the exact current policy and operation.
type ProtectedLearnerIntent struct {
	PeerID    string
	Candidate Member
}

func (i ProtectedLearnerIntent) encode() ([]byte, error) {
	if i.Candidate.ID == 0 || i.Candidate.PublicKeyDigest == (Digest{}) || !validAddress(i.Candidate.Address) ||
		!validMembershipContextPeer(i.PeerID, i.Candidate.Address) {
		return nil, errors.WithStack(ErrInvalid)
	}
	w := &encoder{limit: MaxFileSize}
	w.appendString(protectedLearnerIntentMagic)
	w.fixed(i.Candidate.ID)
	w.fixed(i.Candidate.PublicKeyDigest)
	w.length(len(i.PeerID))
	w.appendString(i.PeerID)
	w.appendString(i.Candidate.Address)
	return bytes.Clone(w.Bytes()), errors.WithStack(w.err)
}

func ParseProtectedLearnerIntent(raw []byte) (ProtectedLearnerIntent, bool, error) {
	if !bytes.HasPrefix(raw, []byte(protectedLearnerIntentMagic)) {
		return ProtectedLearnerIntent{}, false, nil
	}
	if len(raw) <= protectedLearnerIntentHeader || len(raw) > MaxFileSize {
		return ProtectedLearnerIntent{}, true, errors.WithStack(ErrInvalid)
	}
	offset := len(protectedLearnerIntentMagic)
	var i ProtectedLearnerIntent
	i.Candidate.ID = binary.BigEndian.Uint64(raw[offset:])
	offset += 8
	copy(i.Candidate.PublicKeyDigest[:], raw[offset:offset+checksumSize])
	size := int(binary.BigEndian.Uint32(raw[protectedLearnerIntentHeader-4:]))
	if size <= 0 || size >= len(raw)-protectedLearnerIntentHeader {
		return ProtectedLearnerIntent{}, true, errors.WithStack(ErrInvalid)
	}
	i.PeerID = string(raw[protectedLearnerIntentHeader : protectedLearnerIntentHeader+size])
	i.Candidate.Address = string(raw[protectedLearnerIntentHeader+size:])
	_, err := i.encode()
	return i, true, err
}

func EncodeProtectedLearnerReserve(witness Witness, op OperationID, intent ProtectedLearnerIntent) ([]byte, error) {
	raw, err := intent.encode()
	if err != nil {
		return nil, err
	}
	return EncodeGuardedCommand(GuardedCommand{Kind: ControlReserve, Witness: witness, OperationID: op, Inner: raw}, func(ControlKind, []byte) error {
		return nil // The complete intent was encoded and checked above.
	})
}

func (i ProtectedLearnerIntent) Operation(identity Identity) (OperationID, error) {
	raw, err := i.encode()
	if err != nil {
		return OperationID{}, err
	}
	scope := append([]byte(protectedLearnerIntentMagic), identity.Cluster[:]...)
	scope = binary.BigEndian.AppendUint64(scope, identity.Group)
	digest := sha256.Sum256(append(scope, raw...))
	return OperationID(digest[:operationIDSize]), nil
}

func ReserveProtectedLearner(previous PolicyRecord, command GuardedCommand, index uint64, intent ProtectedLearnerIntent) (PolicyRecord, error) {
	raw, err := intent.encode()
	if err != nil {
		return PolicyRecord{}, err
	}
	intentOp, err := intent.Operation(previous.Identity)
	if err != nil || intentOp != command.OperationID {
		return PolicyRecord{}, errors.Join(ErrInvalid, err)
	}
	if index <= previous.ActivationIndex || len(previous.Configuration.State.VotersOutgoing) != 0 || learnerPinInUse(previous.Configuration, intent.Candidate) {
		return PolicyRecord{}, errors.WithStack(ErrInvalid)
	}
	target := previous.Configuration
	// The reservation hashes the target shape with its own stable index.
	// Only the committed ConfChange can assign the target's final index.
	target.Index = index
	target.State.Learners = append(slices.Clone(target.State.Learners), intent.Candidate.ID)
	target.Members = append(slices.Clone(target.Members), intent.Candidate)
	next := previous
	next.Generation++
	next.Reservation = &MembershipReservation{
		ID: ReservationID{ReserveIndex: index, OperationID: command.OperationID}, Expected: command.Witness,
		Transition: TransitionAddLearner, Candidate: intent.Candidate, Target: target, EvidenceDigest: sha256.Sum256(raw),
	}
	if err := ValidateReservationTransition(previous, next); err != nil {
		return PolicyRecord{}, err
	}
	return canonicalPolicy(next)
}

func learnerPinInUse(configuration Configuration, candidate Member) bool {
	return slices.ContainsFunc(configuration.Members, func(member Member) bool {
		return member.Address == candidate.Address || member.PublicKeyDigest == candidate.PublicKeyDigest
	})
}

func (i ProtectedLearnerIntent) ChangeContext(reservation MembershipReservation) (MembershipChangeContext, error) {
	raw, err := i.encode()
	if err != nil {
		return MembershipChangeContext{}, err
	}
	if reservation.Transition != TransitionAddLearner || reservation.Candidate != i.Candidate ||
		reservation.Target.Index != reservation.ID.ReserveIndex || reservation.EvidenceDigest != sha256.Sum256(raw) {
		return MembershipChangeContext{}, errors.WithStack(ErrInvalid)
	}
	digest, err := ConfigurationDigest(reservation.Target)
	if err != nil {
		return MembershipChangeContext{}, err
	}
	return MembershipChangeContext{ID: reservation.ID, Expected: reservation.Expected, Transition: reservation.Transition,
		TargetDigest: digest, Candidate: i.Candidate, PeerID: i.PeerID}, nil
}

func CompleteProtectedLearner(previous PolicyRecord, change MembershipChangeContext, index uint64) (PolicyRecord, error) {
	if previous.Reservation == nil || index <= previous.Reservation.ID.ReserveIndex {
		return PolicyRecord{}, errors.WithStack(ErrInvalid)
	}
	intent := ProtectedLearnerIntent{PeerID: change.PeerID, Candidate: change.Candidate}
	expected, err := intent.ChangeContext(*previous.Reservation)
	if err != nil || expected != change {
		return PolicyRecord{}, errors.Join(ErrInvalid, err)
	}
	bound := *previous.Reservation
	bound.Target.Index = index
	previous.Reservation = &bound
	next := previous
	next.Generation++
	next.Configuration = bound.Target
	next.LastConfigurationIndex = index
	next.Reservation = nil
	next.TerminalOperations = append(slices.Clone(previous.TerminalOperations), TerminalMembershipOperation{
		ID: bound.ID, Outcome: MembershipCompleted, Member: bound.Candidate.ID,
	})
	if err := ValidatePolicyTransition(previous, next); err != nil {
		return PolicyRecord{}, err
	}
	return canonicalPolicy(next)
}
