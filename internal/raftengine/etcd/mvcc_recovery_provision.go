package etcd

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
)

const mvccProvisionFileLimit = 16 << 10

type mvccRecoveryProvision struct {
	Key               [32]byte
	Receipt           mvccWALRecoveryReceipt
	Introduced        [32]byte
	SenderGenerations map[uint64][32]byte `json:",omitempty"`
	Voters            []uint64            `json:",omitempty"`
}

type mvccWALIntroduction struct {
	path      string
	provision mvccRecoveryProvision
}

// MVCCRecovery is a verified local admission for one replica of an activated
// group. Its key comes from a private file outside the Raft data directory.
type MVCCRecovery struct {
	journal *mvccWALJournal
}

func mvccProvisionFile(dir string, group uint64) string {
	return filepath.Join(dir, "group-"+strconv.FormatUint(group, 10)+".json")
}

// ProvisionMVCCRecovery seals the existing, committed activation and native
// WAL under the same offline ownership used for other local conversions.
// The caller supplies the activation from the verified durable FSM.
func ProvisionMVCCRecovery(ctx context.Context, dir, provisionDir string, ownership *RaftDirectoryOwnership,
	group, replica uint64, lineage [16]byte, activation raftengine.AppliedEntryIdentity, encryption MVCCRecoveryEncryption,
) (err error) {
	return provisionMVCCRecovery(ctx, dir, provisionDir, ownership, group, replica, lineage, activation, encryption, nil)
}

func provisionMVCCRecovery(ctx context.Context, dir, provisionDir string, ownership *RaftDirectoryOwnership,
	group, replica uint64, lineage [16]byte, activation raftengine.AppliedEntryIdentity, encryption MVCCRecoveryEncryption,
	identity *WALIdentity,
) (err error) {
	if ownership == nil {
		return errors.New("MVCC recovery provisioning requires exclusive Raft directory ownership")
	}
	if err := ownership.verify(dir); err != nil {
		return err
	}
	if err := verifyExternalMVCCProvisionDirectory(dir, provisionDir); err != nil {
		return err
	}
	if err := rejectUnconfiguredMVCCWALJournal(dir); err != nil {
		return err
	}
	image, err := readActiveMVCCWAL(filepath.Join(dir, walDirName), "")
	if err != nil {
		return err
	}
	if err := verifyWALIdentity(image.metadata, identity); err != nil {
		return errors.Wrap(err, "protected groups require signed migration evidence")
	}
	boundary, _, err := readMVCCWALRecoveryBoundary(ctx, dir)
	if err != nil {
		return err
	}
	if activation.Index <= boundary.SnapshotIndex {
		return errors.New("provisioning requires the retained MVCC activation entry")
	}
	provision, err := signInitialMVCCProvision(group, replica, lineage, activation, boundary)
	if err != nil {
		return err
	}
	return publishMVCCProvision(ctx, dir, provisionDir, provision, encryption, identity)
}

func publishMVCCProvision(ctx context.Context, dir, provisionDir string, provision mvccRecoveryProvision, encryption MVCCRecoveryEncryption, identity *WALIdentity) error {
	if identity != nil {
		provision.Receipt.Protected = *identity
		tag, err := provision.Receipt.tag(provision.Key)
		if err != nil {
			return err
		}
		provision.Receipt.Tag = tag
	}
	certificate := provision.certificate()
	certificate.encryption = encryption
	if err := certificate.verifyDirectory(ctx, dir); err != nil {
		return err
	}
	path := mvccProvisionFile(provisionDir, provision.Receipt.Binding.Group)
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		return errors.Join(errors.New("MVCC recovery provision already exists or cannot be inspected"), err)
	}
	return writeMVCCWALJournalRecord(provisionDir, filepath.Base(path), provision)
}

func signInitialMVCCProvision(group, replica uint64, lineage [16]byte, activation raftengine.AppliedEntryIdentity,
	boundary mvccWALRecoveryBoundary,
) (mvccRecoveryProvision, error) {
	return newInitialMVCCProvision(group, replica, lineage, activation, boundary, raftengine.LearnerSnapshotRequest{})
}

func newInitialMVCCProvision(group, replica uint64, lineage [16]byte, activation raftengine.AppliedEntryIdentity,
	boundary mvccWALRecoveryBoundary, enrollment raftengine.LearnerSnapshotRequest,
) (mvccRecoveryProvision, error) {
	binding := mvccWALRecoveryBinding{Group: group, Replica: replica, Lineage: lineage}
	var provision mvccRecoveryProvision
	if _, err := rand.Read(provision.Key[:]); err != nil {
		return provision, errors.WithStack(err)
	}
	if _, err := rand.Read(binding.Generation[:]); err != nil {
		return provision, errors.WithStack(err)
	}
	provision.Receipt = mvccWALRecoveryReceipt{KeyID: "mvcc-local-v1", Binding: binding, Activation: activation, Enrollment: enrollment, Boundary: boundary}
	var err error
	provision.Receipt.Tag, err = provision.Receipt.tag(provision.Key)
	return provision, err
}

// OpenMVCCRecovery loads the independently provisioned activation, and
// initializes the immutable starting receipt when the original WAL still
// matches it. A missing group-specific provision keeps the group on v1.
func OpenMVCCRecovery(dir, provisionDir string, group, replica uint64,
	ownership *RaftDirectoryOwnership,
) (*MVCCRecovery, error) {
	if provisionDir == "" {
		return nil, nil
	}
	if ownership == nil {
		return nil, errors.New("MVCC startup requires exclusive Raft directory ownership")
	}
	if err := ownership.verify(dir); err != nil {
		return nil, err
	}
	if err := verifyExternalMVCCProvisionDirectory(dir, provisionDir); err != nil {
		return nil, err
	}
	path := mvccProvisionFile(provisionDir, group)
	resolved, err := filepath.EvalSymlinks(path)
	if os.IsNotExist(errors.UnwrapAll(err)) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if err := verifyExternalMVCCProvisionDirectory(dir, filepath.Dir(resolved)); err != nil {
		return nil, err
	}
	provision, err := readMVCCProvision(resolved)
	if err != nil {
		return nil, err
	}
	c, err := verifyMVCCProvision(provision, group, replica)
	if err != nil {
		return nil, err
	}
	j := &mvccWALJournal{dir: dir, certificate: c, introduction: &mvccWALIntroduction{path: resolved, provision: provision}}
	return &MVCCRecovery{journal: j}, nil
}

func verifyMVCCProvision(provision mvccRecoveryProvision, group, replica uint64) (mvccStartupCertificate, error) {
	c := provision.certificate()
	if c.binding.Group != group || c.binding.Replica != replica {
		return c, errors.New("MVCC provision identifies a different Raft group or replica")
	}
	if err := c.receipt.verify(c.keyID, c.key, c.binding, c.receipt.Activation, c.receipt.Boundary); err != nil {
		return c, err
	}
	if provision.Introduced != [32]byte{} && !hmac.Equal(provision.Introduced[:], provision.introductionTag()) {
		return c, errors.New("MVCC WAL introduction authentication failed")
	}
	senders, err := waitingLearnerSenderDigest(provision.SenderGenerations)
	if err != nil || senders != provision.Receipt.WaitingSenders {
		return c, errors.Join(errors.New("MVCC learner sender generations differ from their authenticated provision"), err)
	}
	voters, err := waitingLearnerVoterDigest(replica, provision.Voters)
	if err != nil || voters != provision.Receipt.WaitingVoters {
		return c, errors.Join(errors.New("MVCC learner voter roster differs from its authenticated provision"), err)
	}
	return c, nil
}

func (p mvccRecoveryProvision) introductionTag() []byte {
	mac := hmac.New(sha256.New, p.Key[:])
	_, _ = mac.Write([]byte("elastickv/mvcc/wal-introduced/v1\x00"))
	_, _ = mac.Write(p.Receipt.Tag[:])
	return mac.Sum(nil)
}

func (j *mvccWALJournal) completeIntroduction(ctx context.Context) error {
	i := j.introduction
	if i.provision.Introduced != [32]byte{} {
		return nil
	}
	if _, err := os.Lstat(filepath.Join(j.dir, mvccWALPrepareFile)); !os.IsNotExist(err) {
		return errors.New("MVCC WAL introduction cannot adopt an existing preparation")
	}
	var receipt mvccWALRecoveryReceipt
	switch err := readMVCCWALJournalRecord(j.dir, mvccWALCommitFile, &receipt); {
	case os.IsNotExist(errors.UnwrapAll(err)):
		if err := j.initialize(ctx); err != nil {
			return err
		}
	case err != nil:
		return err
	case receipt != i.provision.Receipt:
		return errors.New("MVCC WAL introduction cannot adopt a different recovery boundary")
	default:
		if err := j.certificate.verifyDirectory(ctx, j.dir); err != nil {
			return err
		}
	}
	introduced := i.provision
	copy(introduced.Introduced[:], introduced.introductionTag())
	if err := writeMVCCWALJournalRecord(filepath.Dir(i.path), filepath.Base(i.path), introduced); err != nil {
		return err
	}
	i.provision = introduced
	return nil
}

func readMVCCProvision(path string) (provision mvccRecoveryProvision, err error) {
	info, err := atomicdir.Lstat(path)
	if err != nil {
		return provision, errors.WithStack(err)
	}
	if !validMVCCProvisionFile(info) {
		return provision, errors.New("MVCC recovery provision must be a private regular file")
	}
	file, err := atomicdir.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return provision, errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	stat, err := file.Stat()
	if err != nil {
		return provision, errors.WithStack(err)
	}
	if !validMVCCProvisionFile(stat) {
		return provision, errors.New("MVCC recovery provision must be a private regular file")
	}
	raw, err := io.ReadAll(io.LimitReader(file, mvccProvisionFileLimit+1))
	if err != nil {
		return provision, errors.WithStack(err)
	}
	if len(raw) > mvccProvisionFileLimit {
		return provision, errors.New("MVCC recovery provision exceeds size limit")
	}
	return provision, errors.WithStack(json.Unmarshal(raw, &provision))
}

func validMVCCProvisionFile(info os.FileInfo) bool {
	return info.Mode().IsRegular() && info.Mode().Perm()&0o077 == 0 && info.Size() <= mvccProvisionFileLimit
}

func (p mvccRecoveryProvision) certificate() mvccStartupCertificate {
	return mvccStartupCertificate{keyID: p.Receipt.KeyID, key: p.Key, binding: p.Receipt.Binding, receipt: p.Receipt}
}

func verifyExternalMVCCProvisionDirectory(dataDir, provisionDir string) error {
	if !filepath.IsAbs(provisionDir) {
		return errors.New("MVCC recovery provision directory must be an absolute path")
	}
	data, err := filepath.Abs(dataDir)
	if err != nil {
		return errors.WithStack(err)
	}
	data, err = filepath.EvalSymlinks(data)
	if err != nil {
		return errors.WithStack(err)
	}
	place, err := filepath.EvalSymlinks(provisionDir)
	if err != nil {
		return errors.WithStack(err)
	}
	rel, err := filepath.Rel(data, place)
	if err != nil {
		return errors.WithStack(err)
	}
	if rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return errors.New("MVCC recovery provision must be held outside the Raft data directory")
	}
	return nil
}

// VerifyStartup binds the restored FSM activation to the selected, previously
// authenticated Raft boundary before the startup owner opens peer ingress.
func (r *MVCCRecovery) VerifyStartup(group, index, term, commit uint64, lineage [16]byte, digest [32]byte) ([32]byte, error) {
	return r.journal.current.verifyStartupCut(group, index, term, commit, lineage, digest)
}

// VerifyProvisionedCut checks the initial receipt against the stopped WAL.
// The live journal has no current generation until Raft recovery runs.
func (r *MVCCRecovery) VerifyProvisionedCut(ctx context.Context, crypto MVCCRecoveryEncryption, group uint64, entry raftengine.AppliedEntryIdentity, commit uint64, lineage [16]byte) ([32]byte, error) {
	c := r.journal.certificate
	c.encryption = crypto
	if err := c.verifyDirectory(ctx, r.journal.dir); err != nil {
		return [32]byte{}, err
	}
	return c.receipt.verifyStartupCut(group, entry.Index, entry.Term, commit, lineage, entry.Digest)
}

func (current mvccWALRecoveryReceipt) verifyStartupCut(group, index, term, commit uint64, lineage [16]byte, digest [32]byte) ([32]byte, error) {
	if current.Binding.Group != group || current.Binding.Lineage != lineage || current.Activation.Index != index ||
		current.Activation.Term != term || current.Activation.Digest != digest || current.Boundary.Commit != commit {
		return [32]byte{}, errors.New("recovered FSM differs from the authenticated MVCC activation and WAL cut")
	}
	return current.Tag, nil
}

// AuthorizeReplay recognizes the exact previously authenticated activation
// command, including its original position. This admission cannot advance A.
func (r *MVCCRecovery) AuthorizeReplay(index uint64, term uint64, payload []byte) bool {
	entry := r.journal.certificate.receipt.Activation
	return raftengine.NewAppliedEntryIdentity(index, term, entry.Type, payload) == entry
}
