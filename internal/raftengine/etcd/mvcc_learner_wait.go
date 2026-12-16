package etcd

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
)

var errMVCCLearnerVoterRoster = errors.New("initial MVCC learner requires a valid independently provisioned voter roster")

func (r mvccWALRecoveryReceipt) validLearnerEnrollment() bool {
	p := r.Enrollment
	return p.Group == r.Binding.Group && p.Peer == r.Binding.Replica && p.Lineage == r.Binding.Lineage &&
		p.Participation != [32]byte{} && p.AddedIndex > r.Activation.Index && p.Minimum == p.AddedIndex
}

func (r mvccWALRecoveryReceipt) waitingLearner() bool {
	return r.Enrollment.Peer != 0 && r.Boundary.Commit == 0
}

func (r mvccWALRecoveryReceipt) learnerWALIdentity() *WALIdentity {
	if r.Enrollment.Peer == 0 {
		return nil
	}
	if r.Protected != (WALIdentity{}) {
		return &r.Protected
	}
	return &WALIdentity{
		Identity: raftbootstrap.Identity{Cluster: r.Enrollment.Lineage, Group: r.Enrollment.Group},
		NodeID:   r.Enrollment.Peer, BaselineDigest: r.Enrollment.Participation,
	}
}

// ProvisionMVCCLearner stages only the empty native WAL. The independent
// provision is synced before startup may publish that WAL under its final name.
func ProvisionMVCCLearner(ctx context.Context, dir, provisionDir string, owner *RaftDirectoryOwnership,
	enrollment raftengine.MVCCLearnerEnrollment,
) error {
	return provisionMVCCLearner(ctx, dir, provisionDir, owner, enrollment, MVCCProtectedLearnerBaseline{})
}

func ProvisionProtectedMVCCLearner(ctx context.Context, dir, provisionDir string, owner *RaftDirectoryOwnership,
	request raftengine.LearnerSnapshotRequest, activation raftengine.AppliedEntryIdentity, senderGenerations map[uint64][32]byte,
	baseline MVCCProtectedLearnerBaseline,
) error {
	if baseline.identity == (WALIdentity{}) {
		return errors.New("protected learner provisioning requires a verified signed group baseline")
	}
	return provisionMVCCLearner(ctx, dir, provisionDir, owner, raftengine.MVCCLearnerEnrollment{
		Request: request, Activation: activation, SenderGenerations: senderGenerations,
	}, baseline)
}

func provisionMVCCLearner(ctx context.Context, dir, provisionDir string, owner *RaftDirectoryOwnership,
	enrollment raftengine.MVCCLearnerEnrollment, baseline MVCCProtectedLearnerBaseline,
) error {
	if owner == nil {
		return errors.New("MVCC learner provisioning requires exclusive directory ownership")
	}
	if err := owner.verify(dir); err != nil {
		return err
	}
	if err := verifyExternalMVCCProvisionDirectory(dir, provisionDir); err != nil {
		return err
	}
	request := enrollment.Request
	receipt := mvccWALRecoveryReceipt{
		Binding:    mvccWALRecoveryBinding{Group: request.Group, Replica: request.Peer, Lineage: request.Lineage},
		Activation: enrollment.Activation, Enrollment: request,
		Protected: baseline.identity, LearnerFloor: baseline.floor, LearnerMember: baseline.member,
	}
	if err := validateInitialLearnerEnrollment(receipt, enrollment); err != nil {
		return err
	}
	if err := requireUnusedMVCCLearnerDirectory(dir, provisionDir, request.Group); err != nil {
		return err
	}
	if err := receipt.bindWaitingLearnerSenders(enrollment); err != nil {
		return err
	}
	observed, err := stageInitialLearnerWAL(ctx, dir, receipt)
	if err != nil {
		return err
	}
	return writeInitialLearnerProvision(provisionDir, receipt, observed, enrollment)
}

func validateInitialLearnerEnrollment(receipt mvccWALRecoveryReceipt, enrollment raftengine.MVCCLearnerEnrollment) error {
	// Validate the static scope before creating anything in the data directory.
	if !receipt.validLearnerEnrollment() || !receipt.validEnrollmentScope() ||
		receipt.Activation.Index == 0 || receipt.Activation.Term == 0 || receipt.Activation.Digest == [32]byte{} {
		return errors.New("invalid initial MVCC learner enrollment")
	}
	for peer, generation := range enrollment.SenderGenerations {
		if peer == 0 || peer == receipt.Enrollment.Peer || generation == [32]byte{} {
			return errors.New("invalid waiting learner sender generation")
		}
	}
	return nil
}

func (r *mvccWALRecoveryReceipt) bindWaitingLearnerSenders(enrollment raftengine.MVCCLearnerEnrollment) (err error) {
	if r.Protected == (WALIdentity{}) && len(enrollment.Voters) == 0 {
		return errMVCCLearnerVoterRoster
	}
	r.WaitingSenders, err = waitingLearnerSenderDigest(enrollment.SenderGenerations)
	if err != nil {
		return err
	}
	r.WaitingVoters, err = waitingLearnerVoterDigest(r.Enrollment.Peer, enrollment.Voters)
	return err
}

func waitingLearnerVoterDigest(local uint64, voters []uint64) ([32]byte, error) {
	if len(voters) == 0 {
		return [32]byte{}, nil
	}
	ids := slices.Clone(voters)
	slices.Sort(ids)
	for i, id := range ids {
		if id == 0 || id == local || (i != 0 && id == ids[i-1]) {
			return [32]byte{}, errors.WithStack(errMVCCLearnerVoterRoster)
		}
	}
	body, err := json.Marshal(ids)
	if err != nil {
		return [32]byte{}, errors.WithStack(err)
	}
	return sha256.Sum256(body), nil
}

func writeInitialLearnerProvision(provisionDir string, receipt mvccWALRecoveryReceipt, observed mvccWALRecoveryBoundary, enrollment raftengine.MVCCLearnerEnrollment) error {
	request := receipt.Enrollment
	provision, err := newInitialMVCCProvision(request.Group, request.Peer, request.Lineage, receipt.Activation, observed, request)
	if err != nil {
		return err
	}
	provision.SenderGenerations = enrollment.SenderGenerations
	provision.Voters = enrollment.Voters
	provision.Receipt.Protected, provision.Receipt.LearnerFloor, provision.Receipt.LearnerMember = receipt.Protected, receipt.LearnerFloor, receipt.LearnerMember
	provision.Receipt.WaitingSenders, provision.Receipt.WaitingVoters = receipt.WaitingSenders, receipt.WaitingVoters
	provision.Receipt.Tag, err = provision.Receipt.tag(provision.Key)
	if err != nil {
		return err
	}
	return writeMVCCWALJournalRecord(provisionDir, filepath.Base(mvccProvisionFile(provisionDir, request.Group)), provision)
}

func waitingLearnerSenderDigest(senders map[uint64][32]byte) ([32]byte, error) {
	if len(senders) == 0 {
		return [32]byte{}, nil
	}
	body, err := json.Marshal(senders)
	if err != nil {
		return [32]byte{}, errors.WithStack(err)
	}
	return sha256.Sum256(body), nil
}

func requireUnusedMVCCLearnerDirectory(dir, provisionDir string, group uint64) error {
	paths := []string{mvccProvisionFile(provisionDir, group), filepath.Join(dir, walDirName),
		filepath.Join(dir, "fsm.db"), filepath.Join(dir, peersFileName), filepath.Join(dir, mvccWALCommitFile)}
	for _, path := range paths {
		if _, err := atomicdir.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			return errors.Join(errors.New("initial learner provisioning requires unused Raft and FSM paths"), err)
		}
	}
	return nil
}

func (r *MVCCRecovery) HasLearnerEnrollment() bool {
	return r.journal.certificate.receipt.Enrollment.Peer != 0
}

// LearnerFSMEnrollmentBinding derives the initial FSM's local binding from
// the independently authenticated genesis receipt. HardState updates while
// waiting change the current receipt, but preserve this enrollment binding.
func (r *MVCCRecovery) LearnerFSMEnrollmentBinding() [sha256.Size]byte {
	return r.journal.certificate.waitingFSMEnrollmentBinding()
}

func (c mvccStartupCertificate) waitingFSMEnrollmentBinding() [sha256.Size]byte {
	if !c.receipt.waitingLearner() {
		return [sha256.Size]byte{}
	}
	mac := hmac.New(sha256.New, c.key[:])
	_, _ = mac.Write([]byte("elastickv/mvcc/waiting-fsm-enrollment/v1\x00"))
	_, _ = mac.Write(c.receipt.Tag[:])
	return [sha256.Size]byte(mac.Sum(nil))
}

func (r *MVCCRecovery) HasProtectedLearnerEnrollment() bool {
	return r.HasLearnerEnrollment() && r.journal.certificate.receipt.Protected != (WALIdentity{})
}

type mvccWaitingLearner struct {
	request    raftengine.LearnerSnapshotRequest
	activation raftengine.AppliedEntryIdentity
	peers      map[uint64][32]byte
	voters     []uint64
	protected  raftengine.ProtectedLearnerSnapshotScope
}

func hasWaitingLearnerVoter(voters []uint64, peers map[uint64][32]byte, auth *MVCCPeerAuthentication) bool {
	return slices.ContainsFunc(voters, func(id uint64) bool {
		_, reachable := peers[id]
		return reachable && len(auth.peers[id]) != 0
	})
}

func (w mvccWaitingLearner) verifyCandidate(candidate StateMachine, index uint64, native raftengine.NativeConfiguration) error {
	ctx := context.Background()
	verifier, ok := candidate.(interface {
		VerifyMVCCLearnerSnapshot(context.Context, raftengine.LearnerSnapshotRequest, raftengine.AppliedEntryIdentity) error
	})
	if !ok {
		return errors.New("FSM cannot authenticate the initial learner candidate")
	}
	if err := verifier.VerifyMVCCLearnerSnapshot(ctx, w.request, w.activation); err != nil {
		return errors.WithStack(err)
	}
	if w.protected.PolicyActivationIndex == 0 {
		return nil
	}
	protected, ok := candidate.(interface {
		VerifyProtectedMVCCLearnerSnapshot(context.Context, raftengine.ProtectedLearnerSnapshotScope,
			raftengine.LearnerSnapshotRequest, uint64, raftengine.NativeConfiguration) error
	})
	if !ok {
		return errors.New("FSM cannot authenticate the protected learner candidate")
	}
	return errors.WithStack(protected.VerifyProtectedMVCCLearnerSnapshot(ctx, w.protected, w.request, index, native))
}

func (w mvccWaitingLearner) admits(msg raftpb.Message) bool {
	// Protected traffic must already carry a live voter grant. The
	// unprotected path uses the roster authenticated by the local provision.
	if w.protected.PolicyActivationIndex == 0 && !slices.Contains(w.voters, msg.GetFrom()) {
		return false
	}
	if msg.GetType() == raftpb.MsgHeartbeat {
		return msg.GetCommit() == 0
	}
	if msg.GetType() == raftpb.MsgSnap {
		return eligibleFirstLearnerSnapshot(msg.GetSnapshot().GetMetadata(), msg.GetFrom(), w.request.Peer, w.request.Minimum)
	}
	return false
}

func eligibleFirstLearnerSnapshot(metadata *raftpb.SnapshotMetadata, sender, learner, minimum uint64) bool {
	conf := metadata.GetConfState()
	return metadata.GetIndex() >= minimum && slices.Contains(conf.GetVoters(), sender) &&
		slices.Contains(conf.GetLearners(), learner) && !slices.Contains(conf.GetVoters(), learner) &&
		!slices.Contains(conf.GetVotersOutgoing(), learner) && !slices.Contains(conf.GetLearnersNext(), learner)
}
