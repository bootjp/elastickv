package raftengine

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
)

// ProtectedLearnerMembershipAdmission seals only engine-owned Reserve and
// AddLearner messages. The reconciled policy and native state are rechecked at
// proposal; no ordinary proposal, admin operation or peer can use the seal.
type ProtectedLearnerMembershipAdmission interface {
	BindProtectedLearner(context.Context, uint64, raftbootstrap.Digest, bool, [32]byte) (context.Context, error)
}

// ProtectedLearnerAdd is the durable applied-add evidence. Catch-up must
// independently prove current leadership and bind the authenticated session.
type ProtectedLearnerAdd struct {
	Entry        raftbootstrap.EntryIdentity
	Change       raftbootstrap.MembershipChangeContext
	Before       raftbootstrap.Configuration
	After        raftbootstrap.Configuration
	BeforePolicy raftbootstrap.Digest
	AfterPolicy  raftbootstrap.Digest
	Request      LearnerSnapshotRequest
}

type ProtectedLearnerMembershipFSM interface {
	ProtectedLearnerPolicy(context.Context, uint64) (raftbootstrap.PolicyRecord, error)
	CheckProtectedLearnerCandidate(context.Context, raftbootstrap.PolicyRecord, uint64) error
	ReadProtectedLearnerAdd(context.Context, uint64) (ProtectedLearnerAdd, bool, error)
	ReadProtectedLearnerAddForMember(context.Context, uint64) (ProtectedLearnerAdd, bool, error)
	ApplyProtectedLearnerAdd(context.Context, AppliedEntryIdentity, raftbootstrap.MembershipChangeContext, NativeConfiguration, NativeConfiguration) error
}

// ProtectedLearnerReservationVerifier checks the applied guarded reservation
// against the exact committed WAL entry used before a protected learner add.
type ProtectedLearnerReservationVerifier interface {
	VerifyProtectedLearnerReservation(context.Context, AppliedEntryIdentity, raftbootstrap.MembershipChangeContext) error
}

// ProtectedLearnerSnapshotReservationVerifier checks a reservation receipt
// included in the authenticated FSM snapshot after its WAL entry is compacted.
type ProtectedLearnerSnapshotReservationVerifier interface {
	VerifyProtectedLearnerSnapshotReservation(context.Context, uint64, raftbootstrap.MembershipChangeContext) error
}

// MVCCLearnerEnrollment is the offline provisioning input returned to the
// authorized controller after its learner addition commits.
type MVCCLearnerEnrollment struct {
	Request           LearnerSnapshotRequest
	Activation        AppliedEntryIdentity
	SenderGenerations map[uint64][32]byte
	// Voters is the administrator's independent initial sender roster for
	// an unprotected group. It is not taken from the received snapshot.
	Voters []uint64 `json:",omitempty"`
}

type protectedLearnerControllerKey struct{}

type protectedLearnerControllerRequest struct {
	id, address string
	previous    uint64
}

// WithProtectedLearnerControllerRequest marks the exact request authenticated
// by protected controller ingress. Engine wiring must still check its local
// credential, group and independently provisioned candidate.
func WithProtectedLearnerControllerRequest(ctx context.Context, id, address string, previous uint64) context.Context {
	return context.WithValue(ctx, protectedLearnerControllerKey{}, protectedLearnerControllerRequest{id: id, address: address, previous: previous})
}

func IsProtectedLearnerControllerRequest(ctx context.Context) bool {
	_, ok := ctx.Value(protectedLearnerControllerKey{}).(protectedLearnerControllerRequest)
	return ok
}

func MatchesProtectedLearnerControllerRequest(ctx context.Context, id, address string, previous uint64) bool {
	request, ok := ctx.Value(protectedLearnerControllerKey{}).(protectedLearnerControllerRequest)
	return ok && request == (protectedLearnerControllerRequest{id: id, address: address, previous: previous})
}
