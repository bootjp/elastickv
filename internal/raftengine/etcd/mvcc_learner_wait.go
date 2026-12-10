package etcd

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
)

const mvccLearnerInitialWAL = ".mvcc-learner-wal"

var errMVCCLearnerWaiting = errors.New("Raft learner is waiting for its first authenticated snapshot")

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
	request raftengine.LearnerSnapshotRequest, activation raftengine.AppliedEntryIdentity, senderGenerations map[uint64][32]byte,
) error {
	return provisionMVCCLearner(ctx, dir, provisionDir, owner, request, activation, senderGenerations, MVCCProtectedLearnerBaseline{})
}

func ProvisionProtectedMVCCLearner(ctx context.Context, dir, provisionDir string, owner *RaftDirectoryOwnership,
	request raftengine.LearnerSnapshotRequest, activation raftengine.AppliedEntryIdentity, senderGenerations map[uint64][32]byte,
	baseline MVCCProtectedLearnerBaseline,
) error {
	if baseline.identity == (WALIdentity{}) {
		return errors.New("protected learner provisioning requires a verified signed group baseline")
	}
	return provisionMVCCLearner(ctx, dir, provisionDir, owner, request, activation, senderGenerations, baseline)
}

func provisionMVCCLearner(ctx context.Context, dir, provisionDir string, owner *RaftDirectoryOwnership,
	request raftengine.LearnerSnapshotRequest, activation raftengine.AppliedEntryIdentity, senderGenerations map[uint64][32]byte,
	baseline MVCCProtectedLearnerBaseline,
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
	receipt := mvccWALRecoveryReceipt{
		Binding:    mvccWALRecoveryBinding{Group: request.Group, Replica: request.Peer, Lineage: request.Lineage},
		Activation: activation, Enrollment: request,
		Protected: baseline.identity, LearnerFloor: baseline.floor, LearnerMember: baseline.member,
	}
	if err := validateInitialLearnerEnrollment(receipt, senderGenerations); err != nil {
		return err
	}
	if err := requireUnusedMVCCLearnerDirectory(dir, provisionDir, request.Group); err != nil {
		return err
	}
	observed, err := stageInitialLearnerWAL(ctx, dir, receipt)
	if err != nil {
		return err
	}
	return writeInitialLearnerProvision(provisionDir, receipt, observed, senderGenerations)
}

func validateInitialLearnerEnrollment(receipt mvccWALRecoveryReceipt, senderGenerations map[uint64][32]byte) error {
	// Validate the static scope before creating anything in the data directory.
	if !receipt.validLearnerEnrollment() || !receipt.validEnrollmentScope() ||
		receipt.Activation.Index == 0 || receipt.Activation.Term == 0 || receipt.Activation.Digest == [32]byte{} {
		return errors.New("invalid initial MVCC learner enrollment")
	}
	for peer, generation := range senderGenerations {
		if peer == 0 || peer == receipt.Enrollment.Peer || generation == [32]byte{} {
			return errors.New("invalid waiting learner sender generation")
		}
	}
	return nil
}

func stageInitialLearnerWAL(ctx context.Context, dir string, receipt mvccWALRecoveryReceipt) (mvccWALRecoveryBoundary, error) {
	stage := filepath.Join(dir, mvccLearnerInitialWAL)
	if !wal.Exist(stage) {
		if err := createInitialLearnerWAL(dir, stage, receipt.learnerWALIdentity()); err != nil {
			return mvccWALRecoveryBoundary{}, err
		}
	}
	return readMVCCLearnerInitialWAL(ctx, dir, stage, receipt)
}

func createInitialLearnerWAL(dir, stage string, identity *WALIdentity) error {
	metadata, err := encodeWALIdentity(identity)
	if err != nil {
		return err
	}
	writer, err := wal.Create(zap.NewNop(), stage, metadata)
	if err != nil {
		return errors.WithStack(err)
	}
	return errors.Join(writer.Sync(), writer.Close(), syncDir(stage), syncDir(dir))
}

func writeInitialLearnerProvision(provisionDir string, receipt mvccWALRecoveryReceipt, observed mvccWALRecoveryBoundary, senderGenerations map[uint64][32]byte) error {
	request := receipt.Enrollment
	provision, err := newInitialMVCCProvision(request.Group, request.Peer, request.Lineage, receipt.Activation, observed, request)
	if err != nil {
		return err
	}
	provision.SenderGenerations = senderGenerations
	provision.Receipt.Protected, provision.Receipt.LearnerFloor, provision.Receipt.LearnerMember = receipt.Protected, receipt.LearnerFloor, receipt.LearnerMember
	provision.Receipt.WaitingSenders, err = waitingLearnerSenderDigest(senderGenerations)
	if err != nil {
		return err
	}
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

func readMVCCLearnerInitialWAL(ctx context.Context, dir, path string, receipt mvccWALRecoveryReceipt) (mvccWALRecoveryBoundary, error) {
	image, err := readActiveMVCCWAL(path, "")
	if err != nil {
		return mvccWALRecoveryBoundary{}, err
	}
	if err := verifyWALIdentity(image.metadata, receipt.learnerWALIdentity()); err != nil {
		return mvccWALRecoveryBoundary{}, err
	}
	boundary, _, err := readMVCCWALAt(ctx, dir, path)
	if err == nil && (boundary.Last != 0 || boundary.Commit != 0 || boundary.Term != 0 || boundary.Vote != 0) {
		err = errors.New("waiting learner genesis WAL must be empty")
	}
	return boundary, err
}

func (j *mvccWALJournal) publishInitialLearnerWAL(ctx context.Context) error {
	if j.introduction.provision.Introduced != [32]byte{} {
		return nil
	}
	live := filepath.Join(j.dir, walDirName)
	stage := filepath.Join(j.dir, mvccLearnerInitialWAL)
	path := stage
	if _, err := os.Lstat(live); err == nil {
		if _, err := os.Lstat(stage); !os.IsNotExist(err) {
			return errors.Join(errors.New("both staged and live learner genesis WAL paths exist"), err)
		}
		path = live
	} else if !os.IsNotExist(err) {
		return errors.WithStack(err)
	}
	observed, err := readMVCCLearnerInitialWAL(ctx, j.dir, path, j.certificate.receipt)
	if err != nil {
		return err
	}
	if observed != j.certificate.receipt.Boundary {
		return errors.New("staged learner WAL differs from its independently provisioned genesis")
	}
	if path == stage {
		if err := os.Rename(stage, live); err != nil {
			return errors.WithStack(err)
		}
	}
	return syncDir(j.dir)
}

func (r *MVCCRecovery) HasLearnerEnrollment() bool {
	return r.journal.certificate.receipt.Enrollment.Peer != 0
}

func (r *MVCCRecovery) HasProtectedLearnerEnrollment() bool {
	return r.HasLearnerEnrollment() && r.journal.certificate.receipt.Protected != (WALIdentity{})
}

type mvccWaitingLearner struct {
	request    raftengine.LearnerSnapshotRequest
	activation raftengine.AppliedEntryIdentity
	peers      map[uint64][32]byte
	protected  raftengine.ProtectedLearnerSnapshotScope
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
	if msg.GetType() == raftpb.MsgHeartbeat {
		return msg.GetCommit() == 0
	}
	if msg.GetType() == raftpb.MsgSnap {
		metadata := msg.GetSnapshot().GetMetadata()
		conf := metadata.GetConfState()
		id := w.request.Peer
		if w.protected.PolicyActivationIndex != 0 && !slices.Contains(conf.GetVoters(), msg.GetFrom()) {
			return false
		}
		return metadata.GetIndex() >= w.request.Minimum && slices.Contains(conf.GetLearners(), id) &&
			!slices.Contains(conf.GetVoters(), id) && !slices.Contains(conf.GetVotersOutgoing(), id) &&
			!slices.Contains(conf.GetLearnersNext(), id)
	}
	return false
}
