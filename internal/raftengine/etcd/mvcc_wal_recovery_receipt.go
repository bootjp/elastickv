package etcd

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"hash"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// mvccWALRecoveryBinding prevents a valid receipt from authorizing another
// replica's WAL, a different Raft lineage, or an older local generation.
type mvccWALRecoveryBinding struct {
	Group, Replica uint64
	Lineage        [16]byte
	Generation     [16]byte
}

type mvccWALRecoveryBoundary struct {
	SnapshotIndex, SnapshotTerm           uint64
	FirstSegment, LastSegment             string
	LastRecordEnd                         int64
	Term, Vote, Commit                    uint64
	Last                                  uint64
	BaseDigest, Committed, Tail, Physical [sha256.Size]byte
	HardStateDigest                       [sha256.Size]byte
}

type mvccWALRecoveryReceipt struct {
	KeyID          string
	Sequence       uint64
	PreparedTag    [sha256.Size]byte
	Binding        mvccWALRecoveryBinding
	Activation     raftengine.AppliedEntryIdentity
	Enrollment     raftengine.LearnerSnapshotRequest `json:",omitzero"`
	WaitingSenders [32]byte                          `json:",omitzero"`
	Protected      WALIdentity                       `json:",omitzero"`
	LearnerFloor   raftbootstrap.Floor               `json:",omitzero"`
	LearnerMember  raftbootstrap.Member              `json:",omitzero"`
	Boundary       mvccWALRecoveryBoundary
	Tag            [sha256.Size]byte
}

func (r mvccWALRecoveryReceipt) tag(key [sha256.Size]byte) ([sha256.Size]byte, error) {
	if key == [sha256.Size]byte{} || r.KeyID == "" || !r.Binding.valid() || !r.validActivationBoundary() {
		return [sha256.Size]byte{}, errors.New("incomplete MVCC WAL receipt")
	}
	r.Tag = [sha256.Size]byte{}
	body, err := json.Marshal(r)
	if err != nil {
		return [sha256.Size]byte{}, errors.WithStack(err)
	}
	h := hmac.New(sha256.New, key[:])
	_, _ = h.Write([]byte("elastickv/mvcc/wal-startup-receipt/v1\x00"))
	_, _ = h.Write(body)
	return [sha256.Size]byte(h.Sum(nil)), nil
}

func (b mvccWALRecoveryBinding) valid() bool {
	return b.Replica != 0 && b.Lineage != [16]byte{} && b.Generation != [16]byte{}
}

func (r mvccWALRecoveryReceipt) validActivationBoundary() bool {
	if r.Activation.Index == 0 || r.Activation.Term == 0 || r.Activation.Digest == [32]byte{} || r.Boundary.Physical == [32]byte{} {
		return false
	}
	if !r.validEnrollmentScope() {
		return false
	}
	if r.waitingLearner() {
		return r.Boundary.Last == 0 && r.Boundary.SnapshotIndex == 0 && r.Boundary.SnapshotTerm == 0 && r.Boundary.Vote == 0
	}
	return r.Activation.Index <= r.Boundary.Commit
}

func (r mvccWALRecoveryReceipt) validEnrollmentScope() bool {
	protected := r.Protected != (WALIdentity{})
	if protected && !r.validProtectedWALIdentity() {
		return false
	}
	if r.Enrollment.Peer == 0 {
		return r.WaitingSenders == [32]byte{} && r.noProtectedLearnerScope()
	}
	if !r.validLearnerEnrollment() {
		return false
	}
	if protected {
		return r.validProtectedLearnerScope()
	}
	return r.noProtectedLearnerScope()
}

func (r mvccWALRecoveryReceipt) validProtectedWALIdentity() bool {
	return r.Protected.PreparationDigest != [32]byte{} && r.Protected.BaselineDigest != [32]byte{} &&
		r.Protected.NodeID == r.Binding.Replica && r.Protected.Identity.Group == r.Binding.Group &&
		r.Protected.Identity.Cluster == r.Binding.Lineage
}

func (r mvccWALRecoveryReceipt) validProtectedLearnerScope() bool {
	return r.LearnerFloor.ActivationIndex != 0 && r.LearnerFloor.ActivationIndex < r.Enrollment.AddedIndex && r.LearnerFloor.Generation != 0 &&
		r.LearnerMember.ID == r.Enrollment.Peer && r.LearnerMember.Address != "" && r.LearnerMember.PublicKeyDigest != [32]byte{}
}

func (r mvccWALRecoveryReceipt) noProtectedLearnerScope() bool {
	return r.LearnerFloor == (raftbootstrap.Floor{}) && r.LearnerMember == (raftbootstrap.Member{})
}

func (r mvccWALRecoveryReceipt) matchesEnrollment(s mvccWALRecoveryReceipt) bool {
	return r.Protected == s.Protected && r.Enrollment == s.Enrollment &&
		r.WaitingSenders == s.WaitingSenders && r.LearnerFloor == s.LearnerFloor && r.LearnerMember == s.LearnerMember
}

func (r mvccWALRecoveryReceipt) verify(keyID string, key [sha256.Size]byte, expected mvccWALRecoveryBinding,
	identity raftengine.AppliedEntryIdentity, observed mvccWALRecoveryBoundary,
) error {
	tag, err := r.tag(key)
	if err != nil {
		return err
	}
	if !hmac.Equal(tag[:], r.Tag[:]) || r.KeyID != keyID {
		return errors.New("MVCC WAL receipt authentication failed")
	}
	if r.Binding != expected || r.Activation != identity || r.Boundary != observed {
		return errors.New("authenticated MVCC WAL receipt does not match the recovered generation")
	}
	return nil
}

// readMVCCWALRecoveryBoundary re-reads a WAL prefix and the uncommitted tail
// using the native WAL decoder. It does not repair or advance the WAL. The
// caller owns a synchronized, quiescent WAL while reading.
func readMVCCWALRecoveryBoundary(ctx context.Context, dir string) (boundary mvccWALRecoveryBoundary, entries []*raftpb.Entry, err error) {
	return readMVCCWALAt(ctx, dir, filepath.Join(dir, walDirName))
}

func readMVCCWALAt(ctx context.Context, dir, walDir string) (boundary mvccWALRecoveryBoundary, entries []*raftpb.Entry, err error) {
	return readMVCCWALFrom(ctx, dir, walDir, "")
}

func readMVCCWALFrom(ctx context.Context, dir, walDir, first string) (boundary mvccWALRecoveryBoundary, entries []*raftpb.Entry, err error) {
	image, err := readActiveMVCCWAL(walDir, first)
	if err != nil {
		return boundary, nil, err
	}
	snapshot, err := selectBaselineSnapshot(dir, image)
	if err != nil {
		return boundary, nil, err
	}
	state := image.hardState
	base := snapshot.GetMetadata().GetIndex()
	entries, err = retainedMVCCWALEntries(image, base)
	if err != nil {
		return boundary, nil, err
	}
	baseDigest, err := digestMVCCWALBase(ctx, dir, image.metadata, snapshot)
	if err != nil {
		return boundary, nil, err
	}
	stateDigest, err := digestMVCCWALHardState(state)
	if err != nil {
		return boundary, nil, err
	}
	boundary = mvccWALRecoveryBoundary{
		SnapshotIndex: base, SnapshotTerm: snapshot.GetMetadata().GetTerm(),
		FirstSegment: filepath.Base(image.segmentPaths[0]), LastSegment: image.lastSegment, LastRecordEnd: image.lastRecordEnd,
		Term: state.GetTerm(), Vote: state.GetVote(), Commit: state.GetCommit(),
		Last: base, BaseDigest: baseDigest, Physical: [32]byte(image.segmentWitness.Sum(nil)),
		HardStateDigest: stateDigest,
	}
	if err := boundary.hashEntries(ctx, entries); err != nil {
		return boundary, nil, err
	}
	return boundary, entries, nil
}

func digestMVCCWALHardState(state *raftpb.HardState) ([sha256.Size]byte, error) {
	body, err := proto.MarshalOptions{Deterministic: true}.Marshal(state)
	if err != nil {
		return [sha256.Size]byte{}, errors.WithStack(err)
	}
	return sha256.Sum256(body), nil
}

func readActiveMVCCWAL(dir, first string) (*baselineWALImage, error) {
	names, err := scanWALSegmentNames(dir, true)
	if err != nil {
		return nil, err
	}
	if first != "" {
		start := slices.Index(names, first)
		if start < 0 {
			return nil, errors.New("authenticated WAL first segment is missing")
		}
		names = names[start:]
	}
	image := newBaselineWALImage()
	image.keepPayloads = true
	image.segmentWitness = sha256.New()
	_, _ = image.segmentWitness.Write([]byte("elastickv/mvcc/wal-physical/v1\x00"))
	image.genesisAllowed = names[0] == genesisWALSegment
	var crc uint32
	for _, name := range names {
		image.segmentPaths = append(image.segmentPaths, filepath.Join(dir, name))
		crc, err = readBaselineSegment(filepath.Join(dir, name), image, crc)
		if err != nil {
			return nil, errors.Wrap(err, "read synchronized WAL segment")
		}
	}
	if !image.metadataSeen {
		return nil, errors.New("recovered WAL lacks metadata")
	}
	return image, nil
}

func hashSynchronizedWALSegment(h hash.Hash, f *os.File, end int64) error {
	if end <= 0 {
		return errors.New("invalid WAL record boundary")
	}
	hashMVCCWALField(h, []byte(filepath.Base(f.Name())))
	_, _ = h.Write(binary.BigEndian.AppendUint64(nil, uint64(end)))
	n, err := io.Copy(h, io.NewSectionReader(f, 0, end))
	if err != nil {
		return errors.WithStack(err)
	}
	if n != end {
		return errors.WithStack(io.ErrUnexpectedEOF)
	}
	return nil
}

func retainedMVCCWALEntries(image *baselineWALImage, base uint64) ([]*raftpb.Entry, error) {
	last := image.lastIndex()
	if base > last || last-base > uint64(len(image.entries)) {
		return nil, errors.New("incomplete retained WAL suffix")
	}
	entries := make([]*raftpb.Entry, 0, last-base)
	for offset := uint64(0); offset < last-base; offset++ {
		entry := image.entries[base+1+offset]
		if entry == nil {
			return nil, errors.New("gap in retained WAL suffix")
		}
		entries = append(entries, entry)
	}
	return entries, validateWALReplayBoundary(base, image.hardState.GetCommit(), entries)
}

func digestMVCCWALBase(ctx context.Context, dir string, walMetadata []byte, snapshot *raftpb.Snapshot) (digest [32]byte, err error) {
	h := sha256.New()
	_, _ = h.Write([]byte("elastickv/mvcc/wal-base/v1\x00"))
	hashMVCCWALField(h, walMetadata)
	metadata, err := proto.MarshalOptions{Deterministic: true}.Marshal(snapshot.GetMetadata())
	if err != nil {
		return digest, errors.WithStack(err)
	}
	hashMVCCWALField(h, metadata)
	payload, err := openBaselineSnapshotPayload(dir, snapshot)
	if err != nil {
		return digest, err
	}
	defer func() { err = errors.Join(err, payload.Close()) }()
	if _, err := io.Copy(h, migrationContextReader{ctx, payload}); err != nil {
		return digest, errors.WithStack(err)
	}
	return [32]byte(h.Sum(nil)), nil
}

func (b *mvccWALRecoveryBoundary) hashEntries(ctx context.Context, entries []*raftpb.Entry) error {
	confirmed, tail := sha256.New(), sha256.New()
	_, _ = confirmed.Write(append([]byte("elastickv/mvcc/wal-committed/v1\x00"), b.BaseDigest[:]...))
	_, _ = tail.Write(append([]byte("elastickv/mvcc/wal-uncommitted/v1\x00"), b.BaseDigest[:]...))
	lastTerm := b.SnapshotTerm
	for i := range entries {
		if err := ctx.Err(); err != nil {
			return errors.WithStack(err)
		}
		entry := entries[i]
		if entry.GetIndex() != b.Last+1 || entry.GetTerm() < lastTerm || entry.GetTerm() == 0 || entry.GetTerm() > b.Term {
			return errors.New("invalid entry order in recovered WAL")
		}
		wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(entry)
		if err != nil {
			return errors.WithStack(err)
		}
		if entry.GetIndex() <= b.Commit {
			hashMVCCWALField(confirmed, wire)
		} else {
			hashMVCCWALField(tail, wire)
		}
		b.Last, lastTerm = entry.GetIndex(), entry.GetTerm()
	}
	b.Committed, b.Tail = [32]byte(confirmed.Sum(nil)), [32]byte(tail.Sum(nil))
	return nil
}

func hashMVCCWALField(h hash.Hash, field []byte) {
	_, _ = h.Write(binary.BigEndian.AppendUint64(nil, uint64(len(field))))
	_, _ = h.Write(field)
}

// mvccStartupCertificate supplies the independently managed verification key,
// the exact expected generation and its previously authenticated receipt.
type mvccStartupCertificate struct {
	keyID      string
	key        [32]byte
	binding    mvccWALRecoveryBinding
	receipt    mvccWALRecoveryReceipt
	encryption MVCCRecoveryEncryption
}

type MVCCRecoveryEncryption struct {
	Cipher           *encryption.Cipher
	RaftCutoverIndex uint64
}

func (c mvccStartupCertificate) verifyDirectory(ctx context.Context, dir string) error {
	observed, entries, err := readMVCCWALRecoveryBoundary(ctx, dir)
	if err != nil {
		return err
	}
	identity := c.receipt.Activation
	if err := c.receipt.verify(c.keyID, c.key, c.binding, identity, observed); err != nil {
		return err
	}
	if c.receipt.waitingLearner() {
		_, err := readMVCCLearnerInitialWAL(ctx, dir, filepath.Join(dir, walDirName), c.receipt)
		return err
	}
	if identity.Index <= observed.SnapshotIndex {
		// The authenticated base covers this entry. The durable FSM
		// activation is checked again before the migration swap.
		return nil
	}
	offset := identity.Index - observed.SnapshotIndex - 1
	if offset >= uint64(len(entries)) {
		return errors.New("MVCC activation is absent from the retained WAL")
	}
	return c.verifyRetainedActivation(entries[offset], identity)
}

func (c mvccStartupCertificate) verifyRetainedActivation(entry *raftpb.Entry, identity raftengine.AppliedEntryIdentity) error {
	_, payload, ok := decodeProposalEnvelope(entry.GetData())
	if !ok {
		return errors.New("MVCC activation WAL entry lacks its proposal envelope")
	}
	if cutover := c.encryption.RaftCutoverIndex; cutover != 0 && entry.GetIndex() > cutover {
		if c.encryption.Cipher == nil {
			return errors.New("encrypted MVCC activation requires the Raft decryption key")
		}
		plain, err := unwrapRaftPayload(c.encryption.Cipher, payload)
		if err != nil {
			return errors.Wrap(err, "authenticate encrypted MVCC activation")
		}
		payload = plain
	}
	if actual := raftengine.NewAppliedEntryIdentity(entry.GetIndex(), entry.GetTerm(), int32(entry.GetType()), payload); actual != identity {
		return errors.New("MVCC activation WAL entry differs from the authenticated receipt")
	}
	return nil
}
