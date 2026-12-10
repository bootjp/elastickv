package raftengine

import (
	"context"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
)

type NativeConfigurationMember struct {
	ID      uint64
	Address string
}

// NativeConfiguration is the engine's actual pre-entry applied configuration,
// copied on its serial native/apply loop. It is not a wire assertion or a
// snapshot data index. Consumers must clear it after the corresponding Apply.
type NativeConfiguration struct {
	Index                                          uint64
	Voters, VotersOutgoing, Learners, LearnersNext []uint64
	AutoLeave                                      bool
	Members                                        []NativeConfigurationMember
}

type LearnerSnapshotRequest struct {
	Group, Peer, AddedIndex, Minimum uint64
	Lineage                          [16]byte
	Participation                    [32]byte
}

// ProtectedLearnerSnapshotScope comes from independent local enrollment.
// It accompanies, but is not inferred from, the incoming Raft snapshot.
type ProtectedLearnerSnapshotScope struct {
	Identity    raftbootstrap.Identity
	Baseline    raftbootstrap.Digest
	Preparation raftbootstrap.Digest
	Floor       raftbootstrap.Floor
	Member      raftbootstrap.Member
}

// LearnerSnapshotCompletion binds a durable install to exactly one membership
// incarnation. Snapshot transport acknowledgments cannot supply this receipt.
type LearnerSnapshotCompletion struct {
	Request       LearnerSnapshotRequest
	Index, Term   uint64
	FSMGeneration [16]byte
	Signature     []byte
}

// LearnerSnapshotConfigurationAware persists initial snapshot requests in
// the same FSM batch as the membership change that creates them.
type LearnerSnapshotConfigurationAware interface {
	RecordAppliedConfigurationWithLearners(index uint64, members, learners []uint64) error
	PendingLearnerSnapshots(context.Context) ([]LearnerSnapshotRequest, error)
}

// TTLInlineCapabilityProposer admits a configuration-bound capability marker
// only through the native owner loop. The caller must first verify every
// member of the supplied cut; ordinary Propose and ProposeAdmin reject it.
type TTLInlineCapabilityProposer interface {
	ProposeTTLInlineCapability(context.Context, NativeConfiguration, uint64, []byte) (*ProposalResult, error)
}

type ApplyNativeConfigurationAware interface {
	SetApplyNativeConfiguration(NativeConfiguration)
	ClearApplyNativeConfiguration()
}

// ApplyAdmissionChangeAware checks the current durable FSM projection outside
// the admission lock, on the serial apply loop. It never grants permission or
// trusts policy hints in a received command. Operational errors abort apply.
type ApplyAdmissionChangeAware interface {
	ApplyChangesAdmission(payload []byte) (bool, error)
}
