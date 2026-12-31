package etcd

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"hash"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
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

// Zero denotes the original unversioned encoding. Omitting both new fields
// keeps every existing canonical JSON byte and authenticated tag unchanged.
const mvccWALV2 uint8 = 2

type mvccWALRecoveryReceipt struct {
	Version        uint8             `json:",omitempty"`
	Previous       [sha256.Size]byte `json:",omitzero"`
	KeyID          string
	Sequence       uint64
	PreparedTag    [sha256.Size]byte
	Binding        mvccWALRecoveryBinding
	Activation     raftengine.AppliedEntryIdentity
	Enrollment     raftengine.LearnerSnapshotRequest `json:",omitzero"`
	WaitingSenders [32]byte                          `json:",omitzero"`
	WaitingVoters  [32]byte                          `json:",omitzero"`
	Protected      WALIdentity                       `json:",omitzero"`
	LearnerFloor   raftbootstrap.Floor               `json:",omitzero"`
	LearnerMember  raftbootstrap.Member              `json:",omitzero"`
	Boundary       mvccWALRecoveryBoundary
	Tag            [sha256.Size]byte
}

func (r mvccWALRecoveryReceipt) tag(key [sha256.Size]byte) ([sha256.Size]byte, error) {
	if key == [sha256.Size]byte{} || !r.hasReceiptIdentity() {
		return [sha256.Size]byte{}, errors.New("incomplete MVCC WAL receipt")
	}
	domain := "elastickv/mvcc/wal-startup-receipt/v1\x00"
	switch r.Version {
	case 0:
		if r.Previous != [sha256.Size]byte{} {
			return [sha256.Size]byte{}, errors.New("unexpected predecessor on legacy WAL receipt")
		}
	case mvccWALV2:
		if (r.Sequence == 0) != (r.Previous == [sha256.Size]byte{}) {
			return [sha256.Size]byte{}, errors.New("invalid v2 WAL predecessor")
		}
		domain = "elastickv/mvcc/wal-startup-receipt/v2\x00"
	default:
		return [sha256.Size]byte{}, errors.New("unsupported WAL receipt version")
	}
	r.Tag = [sha256.Size]byte{}
	body, err := json.Marshal(r)
	if err != nil {
		return [sha256.Size]byte{}, errors.WithStack(err)
	}
	h := hmac.New(sha256.New, key[:])
	_, _ = h.Write([]byte(domain))
	_, _ = h.Write(body)
	return [sha256.Size]byte(h.Sum(nil)), nil
}

func (r mvccWALRecoveryReceipt) hasReceiptIdentity() bool {
	return r.KeyID != "" && r.Binding.valid() && r.validActivationBoundary()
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
		return r.WaitingSenders == [32]byte{} && r.WaitingVoters == [32]byte{} && r.noProtectedLearnerScope()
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
		r.WaitingSenders == s.WaitingSenders && r.WaitingVoters == s.WaitingVoters && r.LearnerFloor == s.LearnerFloor && r.LearnerMember == s.LearnerMember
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

func readMVCCWALFrom(ctx context.Context, dir, walDir, first string) (mvccWALRecoveryBoundary, []*raftpb.Entry, error) {
	committed, entries, err := readMVCCWALWithHash(ctx, dir, walDir, first)
	return committed.boundary, entries, err
}

func readMVCCWALWithHash(ctx context.Context, dir, walDir, first string) (mvccWALCommittedHash, []*raftpb.Entry, error) {
	image, err := readActiveMVCCWAL(walDir, first)
	if err != nil {
		return mvccWALCommittedHash{}, nil, err
	}
	snapshot, err := selectBaselineSnapshot(dir, image)
	if err != nil {
		return mvccWALCommittedHash{}, nil, err
	}
	baseDigest, err := digestMVCCWALBase(ctx, dir, image.metadata, snapshot)
	if err != nil {
		return mvccWALCommittedHash{}, nil, err
	}
	return boundaryFromWALImage(ctx, image, snapshot.GetMetadata().GetIndex(), snapshot.GetMetadata().GetTerm(), baseDigest, mvccWALCommittedHash{}, nil)
}

func boundaryFromWALImage(ctx context.Context, image *baselineWALImage, base, baseTerm uint64,
	baseDigest [32]byte, previous mvccWALCommittedHash, priorLog []*raftpb.Entry,
) (mvccWALCommittedHash, []*raftpb.Entry, error) {
	state := image.hardState
	entries, err := retainedMVCCWALEntries(image, base)
	if err != nil {
		return mvccWALCommittedHash{}, nil, err
	}
	stateDigest, err := digestMVCCWALHardState(state)
	if err != nil {
		return mvccWALCommittedHash{}, nil, err
	}
	boundary := mvccWALRecoveryBoundary{
		SnapshotIndex: base, SnapshotTerm: baseTerm,
		FirstSegment: filepath.Base(image.segmentPaths[0]), LastSegment: image.lastSegment, LastRecordEnd: image.lastRecordEnd,
		Term: state.GetTerm(), Vote: state.GetVote(), Commit: state.GetCommit(),
		Last: base, BaseDigest: baseDigest, Physical: [32]byte(image.segmentWitness.Sum(nil)),
		HardStateDigest: stateDigest,
	}
	offset := uint64(0)
	if previous.digest != nil {
		offset = previous.boundary.Commit - base
		if offset > uint64(len(entries)) {
			return mvccWALCommittedHash{}, nil, errors.New("authenticated commit is outside the retained WAL suffix")
		}
	}
	committed, err := boundary.hashEntrySuffix(ctx, previous, entries[offset:])
	if err == nil {
		image.retainDecoderSuffix(entries)
		separateWALProjection(entries, priorLog, committed.boundary.Commit-base)
		committed.decoded = &walDecodedPrefix{boundary: committed.boundary, image: image}
	}
	return committed, entries, err
}

func digestMVCCWALHardState(state *raftpb.HardState) ([sha256.Size]byte, error) {
	body, err := proto.MarshalOptions{Deterministic: true}.Marshal(state)
	if err != nil {
		return [sha256.Size]byte{}, errors.WithStack(err)
	}
	return sha256.Sum256(body), nil
}

func readActiveMVCCWAL(dir, first string) (*baselineWALImage, error) {
	return readMVCCWALSegments(dir, first, nil, nil)
}

// A normal save can reuse the immutable base only after the native decoder
// sees the authorized append and the exact previous physical boundary matches.
// Recovery and checkpoints read the selected snapshot and digest its payload.
func readMVCCWALSave(ctx context.Context, dir string, previous mvccWALCommittedHash, priorLog []*raftpb.Entry, p mvccWALPreparation) (mvccWALCommittedHash, []*raftpb.Entry, error) {
	before := previous.boundary
	readback := &mvccWALSaveReadback{prefix: previous.decoded, before: before, entries: p.Entries, state: p.State}
	image, err := readMVCCWALSegments(dir, before.FirstSegment, readback, nil)
	if err != nil {
		return mvccWALCommittedHash{}, nil, err
	}
	if !readback.verifiedPrefix || len(readback.entries) != 0 || readback.state != nil {
		return mvccWALCommittedHash{}, nil, errors.New("synchronized WAL differs from the authenticated preparation")
	}
	return boundaryFromWALImage(ctx, image, before.SnapshotIndex, before.SnapshotTerm, before.BaseDigest, previous, priorLog)
}

type mvccWALSaveReadback struct {
	prefix         *walDecodedPrefix
	before         mvccWALRecoveryBoundary
	verifiedPrefix bool
	entries        [][]byte
	state          []byte
}

func (r *mvccWALSaveReadback) observeTail(record *walpb.Record, offset int64) error {
	if offset <= r.before.LastRecordEnd {
		return nil
	}
	if len(r.entries) != 0 && record.GetType() == wal.EntryType && bytes.Equal(record.GetData(), r.entries[0]) {
		r.entries = r.entries[1:]
		return nil
	}
	if len(r.entries) == 0 && r.state != nil && record.GetType() == wal.StateType && bytes.Equal(record.GetData(), r.state) {
		r.state = nil
		return nil
	}
	return errors.New("synchronized WAL differs from the authenticated preparation")
}

func readMVCCWALSegments(dir, first string, readback *mvccWALSaveReadback, inspect func(*raftpb.Entry) error) (*baselineWALImage, error) {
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
	image.inspectEntry = inspect
	image.keepPayloads = true
	if readback != nil {
		// Save readback authenticates the prefix via the physical witness.
		image.entrySequence, image.entryDigests = nil, nil
		image.decodeEntry = decodeMVCCWALSaveEntry
	}
	image.segmentWitness = sha256.New()
	_, _ = image.segmentWitness.Write([]byte("elastickv/mvcc/wal-physical/v1\x00"))
	image.genesisAllowed = names[0] == genesisWALSegment
	var crc uint32
	if readback.canResume(names) {
		if err := readback.resumeSegments(dir, names, image); err != nil {
			return nil, err
		}
		return image, nil
	}
	for _, name := range names {
		path := filepath.Join(dir, name)
		image.segmentPaths = append(image.segmentPaths, path)
		crc, err = readMVCCWALSegment(path, name, image, crc, readback)
		if err != nil {
			return nil, errors.Wrap(err, "read synchronized WAL segment")
		}
	}
	image.lastCRC = crc
	if !image.metadataSeen {
		return nil, errors.New("recovered WAL lacks metadata")
	}
	return image, nil
}

func readMVCCWALSegment(path, name string, image *baselineWALImage, crc uint32, readback *mvccWALSaveReadback) (uint32, error) {
	if readback == nil || name < readback.before.LastSegment {
		return readBaselineSegment(path, image, crc)
	}
	if name > readback.before.LastSegment {
		return readObservedBaselineSegment(path, image, crc, observeMVCCWALRollover, image.finishSegment)
	}
	return readObservedBaselineSegment(path, image, crc, readback.observeTail, readback.finish(image))
}

func (readback *mvccWALSaveReadback) finish(image *baselineWALImage) func(*os.File, int64, bool) error {
	return func(file *os.File, end int64, empty bool) error {
		if empty || end < readback.before.LastRecordEnd {
			return errors.New("previous authenticated WAL boundary is missing")
		}
		if err := baselineZeroTail(context.Background(), file, end); err != nil {
			return err
		}
		if err := verifyAndHashMVCCWALSegment(image.segmentWitness, file, end, readback.before); err != nil {
			return err
		}
		image.segmentEnds = append(image.segmentEnds, end)
		image.lastSegment, image.lastRecordEnd = filepath.Base(file.Name()), end
		readback.verifiedPrefix = true
		return nil
	}
}

// A native Save can cut a segment after writing the update. The new segment
// contains the carried CRC, metadata, and HardState. The shared decoder checks
// the CRC chain and metadata, and confirmation checks the full HardState.
func observeMVCCWALRollover(record *walpb.Record, _ int64) error {
	switch record.GetType() {
	case wal.CrcType, wal.MetadataType, wal.StateType:
		return nil
	default:
		return errors.New("unexpected WAL record after segment rollover")
	}
}

func verifyAndHashMVCCWALSegment(next hash.Hash, file *os.File, end int64, before mvccWALRecoveryBoundary) error {
	previous, err := hashMVCCWALSegmentBoundaries(next, file, before.LastRecordEnd, end)
	if err != nil {
		return err
	}
	if [32]byte(previous.Sum(nil)) != before.Physical {
		return errors.New("previous WAL bytes differ from the authenticated boundary")
	}
	return nil
}

func hashMVCCWALSegmentBoundaries(next hash.Hash, file *os.File, previousEnd, end int64) (hash.Hash, error) {
	if end == previousEnd {
		return next, hashSynchronizedWALSegment(next, file, end)
	}
	cloner, ok := next.(hash.Cloner)
	if !ok {
		return nil, errors.New("WAL physical digest does not support cloning")
	}
	previous, err := cloner.Clone()
	if err != nil {
		return nil, errors.WithStack(err)
	}
	// The v1 segment digest includes the length before the bytes. Hash the
	// shared bytes under both lengths in one pass.
	writeWALSegmentHeader(previous, file, previousEnd)
	writeWALSegmentHeader(next, file, end)
	if err := hashWALSharedPrefix(previous, next, file, previousEnd); err != nil {
		return nil, err
	}
	return previous, hashWALSegmentBytes(next, file, previousEnd, end)
}

const walParallelHashMinBytes = 4 << 20
const walParallelHashBufferBytes = 256 << 10

func hashWALSharedPrefix(previous, next hash.Hash, file *os.File, end int64) error {
	if end < walParallelHashMinBytes || runtime.GOMAXPROCS(0) < 2 {
		return hashWALSegmentBytes(io.MultiWriter(previous, next), file, 0, end)
	}

	reader := io.NewSectionReader(file, 0, end)
	chunks, stopped := make(chan []byte), make(chan struct{})
	go func() {
		defer close(stopped)
		for chunk := range chunks {
			_, _ = previous.Write(chunk)
		}
	}()
	defer func() {
		close(chunks)
		<-stopped
	}()

	buffers := new([2][walParallelHashBufferBytes]byte)
	for position, slot := int64(0), 0; position < end; slot ^= 1 {
		chunk := buffers[slot][:min(end-position, walParallelHashBufferBytes)]
		if _, err := io.ReadFull(reader, chunk); err != nil {
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return errors.WithStack(err)
		}
		// The worker finishes the preceding chunk before receiving this one.
		// The next iteration can therefore overwrite the other buffer.
		chunks <- chunk
		_, _ = next.Write(chunk)
		position += int64(len(chunk))
	}
	return nil
}

func hashSynchronizedWALSegment(h hash.Hash, f *os.File, end int64) error {
	return hashSynchronizedWALSegmentContext(context.Background(), h, f, end)
}

func hashSynchronizedWALSegmentContext(ctx context.Context, h hash.Hash, f *os.File, end int64) error {
	if end <= 0 {
		return errors.New("invalid WAL record boundary")
	}
	writeWALSegmentHeader(h, f, end)
	return copyWALSegmentBytes(h, migrationContextReader{ctx: ctx, r: io.NewSectionReader(f, 0, end)}, end)
}

func writeWALSegmentHeader(h hash.Hash, f *os.File, end int64) {
	hashMVCCWALField(h, []byte(filepath.Base(f.Name())))
	_ = binary.Write(h, binary.BigEndian, end)
}

func hashWALSegmentBytes(w io.Writer, f *os.File, start, end int64) error {
	return copyWALSegmentBytes(w, io.NewSectionReader(f, start, end-start), end-start)
}

func copyWALSegmentBytes(w io.Writer, r io.Reader, length int64) error {
	n, err := io.Copy(w, r)
	if err != nil {
		return errors.WithStack(err)
	}
	if n != length {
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

func digestMVCCWALBase(ctx context.Context, dir string, walMetadata []byte, snapshot *raftpb.Snapshot) ([32]byte, error) {
	return digestMVCCWALBaseWithProbe(ctx, dir, walMetadata, snapshot, nil)
}

// A read-only probe may inspect a prefix or consume the whole stream. In
// either case the generation digest covers every byte, including the tail.
func digestMVCCWALBaseWithProbe(ctx context.Context, dir string, walMetadata []byte, snapshot *raftpb.Snapshot, probe func(io.Reader) error) (digest [32]byte, err error) {
	h := sha256.New()
	_, _ = h.Write([]byte("elastickv/mvcc/wal-base/v1\x00"))
	hashMVCCWALField(h, walMetadata)
	metadata, err := proto.MarshalOptions{Deterministic: true}.Marshal(snapshot.GetMetadata())
	if err != nil {
		return digest, errors.WithStack(err)
	}
	hashMVCCWALField(h, metadata)
	payload, err := openBaselineSnapshotPayloadContext(ctx, dir, snapshot)
	if err != nil {
		return digest, err
	}
	defer func() { err = errors.Join(err, payload.Close()) }()
	reader := migrationContextReader{ctx, payload}
	if probe != nil {
		if err := probe(io.TeeReader(reader, h)); err != nil {
			return digest, err
		}
	}
	if _, err := io.Copy(h, reader); err != nil {
		return digest, errors.WithStack(err)
	}
	return [32]byte(h.Sum(nil)), nil
}

// mvccWALCommittedHash holds an immutable SHA-256 continuation at Commit.
// The boundary also binds it to the exact authenticated physical prefix.
type mvccWALCommittedHash struct {
	boundary mvccWALRecoveryBoundary
	digest   hash.Hash
	lastTerm uint64
	decoded  *walDecodedPrefix
	v2Cursor *mvccWALV2Cursor
}

func (b *mvccWALRecoveryBoundary) hashEntries(ctx context.Context, entries []*raftpb.Entry) error {
	_, err := b.hashEntrySuffix(ctx, mvccWALCommittedHash{}, entries)
	return err
}

// entries starts immediately after the previous Commit, or after the snapshot
// when rebuilding. Clone the committed digest only if it will be extended.
func (b *mvccWALRecoveryBoundary) hashEntrySuffix(ctx context.Context, previous mvccWALCommittedHash, entries []*raftpb.Entry) (mvccWALCommittedHash, error) {
	confirmed, err := previous.continueDigest(b.BaseDigest, b.Commit)
	if err != nil {
		return mvccWALCommittedHash{}, err
	}
	b.Last = b.SnapshotIndex
	lastTerm := b.SnapshotTerm
	if previous.digest != nil {
		b.Last, lastTerm = previous.boundary.Commit, previous.lastTerm
	}
	if b.Commit < b.Last || b.Commit-b.Last > uint64(len(entries)) {
		return mvccWALCommittedHash{}, errors.New("WAL commit is outside the recovered range")
	}
	committedTerm := lastTerm
	tail := sha256.New()
	_, _ = tail.Write(append([]byte("elastickv/mvcc/wal-uncommitted/v1\x00"), b.BaseDigest[:]...))
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return mvccWALCommittedHash{}, errors.WithStack(err)
		}
		if !b.validNextEntry(entry, lastTerm) {
			return mvccWALCommittedHash{}, errors.New("invalid entry order in recovered WAL")
		}
		wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(entry)
		if err != nil {
			return mvccWALCommittedHash{}, errors.WithStack(err)
		}
		if entry.GetIndex() <= b.Commit {
			hashMVCCWALField(confirmed, wire)
			committedTerm = entry.GetTerm()
		} else {
			hashMVCCWALField(tail, wire)
		}
		b.Last, lastTerm = entry.GetIndex(), entry.GetTerm()
	}
	b.Committed, b.Tail = [32]byte(confirmed.Sum(nil)), [32]byte(tail.Sum(nil))
	return mvccWALCommittedHash{boundary: *b, digest: confirmed, lastTerm: committedTerm}, nil
}

func (b *mvccWALRecoveryBoundary) validNextEntry(entry *raftpb.Entry, lastTerm uint64) bool {
	term := entry.GetTerm()
	return b.Last != math.MaxUint64 && entry.GetIndex() == b.Last+1 && term != 0 && term >= lastTerm && term <= b.Term
}

func (previous mvccWALCommittedHash) continueDigest(baseDigest [32]byte, commit uint64) (hash.Hash, error) {
	if previous.digest == nil {
		h := sha256.New()
		_, _ = h.Write(append([]byte("elastickv/mvcc/wal-committed/v1\x00"), baseDigest[:]...))
		return h, nil
	}
	if commit <= previous.boundary.Commit {
		return previous.digest, nil
	}
	cloner, ok := previous.digest.(hash.Cloner)
	if !ok {
		return nil, errors.New("WAL committed digest does not support cloning")
	}
	h, err := cloner.Clone()
	return h, errors.WithStack(err)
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
