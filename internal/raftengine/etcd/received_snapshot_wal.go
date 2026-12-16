package etcd

import (
	"bytes"
	"crypto/sha256"
	"hash"
	"io"
	"os"
	"path/filepath"

	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	etcdstorage "go.etcd.io/etcd/server/v3/storage"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Snapshot records are in physical WAL order. Only their exact descriptor
// can authorize replay of the entries following that cut.
func latestCommittedSnapshot(records []*walpb.Snapshot, commit uint64) *walpb.Snapshot {
	for i := len(records) - 1; i >= 0; i-- {
		if records[i].GetIndex() <= commit {
			return records[i]
		}
	}
	return nil
}

func selectedReceivedDescriptor(dir string, image *baselineWALImage) (*raftpb.Snapshot, error) {
	snapDir := filepath.Join(dir, snapDirName)
	record := latestCommittedSnapshot(image.snapshots, image.hardState.GetCommit())
	s, err := readRestoreDescriptor(snapDir, record)
	if err != nil {
		return nil, err
	}
	if err := validateWALSnapshotAddressUpdates(record, s.GetMetadata()); err != nil {
		return nil, err
	}
	if err := verifyCheckpointBody(snapDir, s, record); err != nil {
		return nil, err
	}
	return s, nil
}

func readRestoreDescriptor(dir string, record *walpb.Snapshot) (*raftpb.Snapshot, error) {
	s, err := readCheckpointDescriptor(dir, record)
	if err != nil {
		return nil, err
	}
	if err := validateSnapshotFields(s); err != nil {
		return nil, errors.Wrapf(err, "selected WAL snapshot at index %d", record.GetIndex())
	}
	return s, nil
}

func descriptorForRecord(dir string, record *walpb.Snapshot) (*raftpb.Snapshot, error) {
	s, err := readCheckpointDescriptor(dir, record)
	if err != nil {
		return nil, err
	}
	if err := verifyCheckpointBody(dir, s, record); err != nil {
		return nil, err
	}
	return s, nil
}

func readCheckpointDescriptor(dir string, record *walpb.Snapshot) (*raftpb.Snapshot, error) {
	if record.GetIndex() == 0 {
		return &raftpb.Snapshot{}, nil
	}
	path := filepath.Join(dir, formatSnapName(record.GetTerm(), record.GetIndex()))
	return readReceivedWALDescriptor(path, record.GetTerm(), record.GetIndex(), record.ConfState)
}

func readReceivedWALDescriptor(path string, term, index uint64, confState *raftpb.ConfState) (*raftpb.Snapshot, error) {
	if err := baselineRegularFile(path); err != nil {
		return nil, err
	}
	s, err := snap.Read(zap.NewNop(), path)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if snapshotIndex(s) != index || s.GetMetadata().GetTerm() != term || !proto.Equal(confState, s.GetMetadata().GetConfState()) {
		return nil, errors.New("descriptor and WAL snapshot disagree")
	}
	return s, nil
}

type receivedStepInspection struct {
	*receivedWALInspection
	before receivedCut
}

// A received descriptor must remain readable as the next predecessor.
func validateReceivedMetadata(s *raftpb.Snapshot) error {
	meta := s.GetMetadata()
	if proto.Size(meta) > pipelineControlBytes {
		return errors.Wrap(errStorageWorkInvalidReservation, "received snapshot metadata")
	}
	if err := validateSnapshotFields(s); err != nil {
		return err
	}
	return validateReceivedConfState(meta.GetConfState())
}

// Native restore reconstructs membership as sets and asserts equivalence to
// the wire ConfState. Check those set invariants before stepping the node.
func validateReceivedConfState(state *raftpb.ConfState) error {
	const (
		voter = 1 << iota
		outgoing
		learner
		next
	)
	if err := validateReceivedVoters(state); err != nil {
		return err
	}
	roles := make(map[uint64]int)
	for _, group := range []struct {
		role int
		ids  []uint64
	}{
		{voter, state.GetVoters()}, {outgoing, state.GetVotersOutgoing()},
		{learner, state.GetLearners()}, {next, state.GetLearnersNext()},
	} {
		for _, id := range group.ids {
			if id == 0 || roles[id]&group.role != 0 {
				return errors.New("invalid received snapshot member ID")
			}
			roles[id] |= group.role
		}
	}
	for _, role := range roles {
		switch role {
		case voter, outgoing, voter | outgoing, learner, outgoing | next:
		default:
			return errors.New("inconsistent received snapshot membership")
		}
	}
	return nil
}

func validateReceivedVoters(state *raftpb.ConfState) error {
	if len(state.GetVoters()) == 0 && len(state.GetLearners())+len(state.GetVotersOutgoing())+len(state.GetLearnersNext()) != 0 {
		return errors.New("received snapshot has no voters")
	}
	if state.GetAutoLeave() && len(state.GetVotersOutgoing()) == 0 {
		return errors.New("invalid received snapshot voter configuration")
	}
	return nil
}

// Snapshot, SnapshotMetadata, and ConfState are the three messages in the
// descriptor. Raft rebuilds ConfState during restore and retains outer and
// metadata extensions during CreateSnapshot. Neither operation is safe for
// extensions this binary cannot interpret.
func validateSnapshotFields(s *raftpb.Snapshot) error {
	meta := s.GetMetadata()
	if len(s.ProtoReflect().GetUnknown()) != 0 || len(meta.GetConfState().ProtoReflect().GetUnknown()) != 0 {
		return errors.New("unsupported received snapshot metadata fields")
	}
	for fields := meta.ProtoReflect().GetUnknown(); len(fields) > 0; {
		tag, _, n := protowire.ConsumeField(fields)
		if n < 0 || (tag != snapshotAddressUpdatesTag && tag != snapshotEnrollmentFenceTag) {
			return errors.New("unsupported received snapshot metadata fields")
		}
		fields = fields[n:]
	}
	_, err := readSnapshotAddressUpdates(meta)
	return err
}

func validateIncomingSnapshot(s *raftpb.Snapshot) error {
	if err := validateReceivedMetadata(s); err != nil {
		return err
	}
	return validateSnapshotTokenIndex(s)
}

func (e *Engine) prepareReceivedRecord(s *raftpb.Snapshot, hs *raftpb.HardState, p *receivedPayload, peers []Peer) (*receivedRecord, *receivedWALInspection, error) {
	image := e.receivedInspection
	e.receivedInspection = nil
	if image == nil {
		// Direct Ready users have no synchronous ingress preflight.
		var err error
		image, err = e.inspectReceivedCandidate(s)
		if err != nil {
			return nil, nil, err
		}
	}
	if err := checkReceivedRewriteSize(proto.Size(hs)); err != nil {
		return nil, nil, errors.Join(err, image.spool.close())
	}
	if image.candidate != snapshotIndex(s) {
		return nil, nil, errors.Join(errors.New("received snapshot differs from inspected cut"), image.spool.close())
	}
	after, err := cutOf(s)
	if err != nil {
		return nil, nil, errors.Join(err, image.spool.close())
	}
	nonce, err := receivedNonce()
	if err != nil {
		return nil, nil, errors.Join(err, image.spool.close())
	}
	r := &receivedRecord{Version: 1, Group: e.groupID, Node: e.nodeID, Member: e.localID, Address: e.localAddress,
		Metadata: image.header.metadata, Before: image.before, After: after, BeforeTerm: image.header.hardState.GetTerm(), BeforeVote: image.header.hardState.GetVote(), BeforeCommit: image.header.hardState.GetCommit(),
		Term: hs.GetTerm(), Vote: hs.GetVote(), Floor: e.currentConfigIndex(), PayloadSHA: p.digest, Size: p.size, Token: p.file != nil,
		Peers: peers, Nonce: nonce, Descriptor: after.name(), Sibling: "received-wal-" + nonce, Replace: image.replace}
	copy(r.BeforeEntriesSHA[:], image.header.entrySequence.Sum(nil))
	if err := e.publishReceivedRecord(r, s, hs, p); err != nil {
		return nil, nil, errors.Join(err, image.spool.close())
	}
	return r, image.receivedWALInspection, nil
}

func (e *Engine) preflightReceivedStep(s *raftpb.Snapshot) (*receivedStepInspection, error) {
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	image, err := e.inspectReceivedCandidate(s)
	if err == nil {
		// Pin the inspected predecessor against local publication until the
		// owner drains Ready or discards this Step. The capture stays owned
		// by the worker unless an actual install retires it.
		e.receivedStepDone = make(chan struct{})
	}
	return image, err
}

func (e *Engine) finishReceivedInspection() {
	e.snapshotMu.Lock()
	close(e.receivedStepDone)
	e.receivedStepDone = nil
	e.snapshotMu.Unlock()
	// Ready takes the spool on install. A refused or ignored Step leaves it here.
	if image := e.receivedInspection; image != nil {
		e.receivedInspection = nil
		if err := image.spool.close(); err != nil {
			e.fail(err)
		}
	}
}

func (e *Engine) inspectReceivedCandidate(s *raftpb.Snapshot) (*receivedStepInspection, error) {
	// The body digest has fixed width. Include ConfState and route fences
	// in the pre-Step size check without hashing the candidate body.
	cut := routedSnapshotMarker(&raftpb.Snapshot{Metadata: s.GetMetadata()})
	if err := checkReceivedRewriteSize(proto.Size(cut)); err != nil {
		return nil, errors.Wrap(err, "candidate snapshot WAL record")
	}
	image, err := e.inspectReceivedPredecessor(s)
	if err != nil {
		return nil, err
	}
	before, err := e.receivedPredecessorCut(image)
	if err != nil {
		if errors.Is(err, errStorageWorkInvalidReservation) {
			err = errors.Join(errReceivedPreflightCapacity, err)
		}
		return nil, errors.Join(err, image.spool.close())
	}
	return &receivedStepInspection{image, before}, nil
}

func (e *Engine) inspectReceivedPredecessor(s *raftpb.Snapshot) (*receivedWALInspection, error) {
	if err := e.persist.Sync(); err != nil {
		return nil, errors.WithStack(err)
	}
	image, err := inspectReceivedWAL(e.dataDir, filepath.Join(e.dataDir, walDirName), snapshotIndex(s), true)
	if err != nil {
		return nil, classifyReceivedScratchError(e.dataDir, err)
	}
	if err := verifyWALIdentity(image.header.metadata, e.recoveredIdentity); err != nil {
		return nil, errors.Join(err, image.spool.close())
	}
	return image, nil
}

func (e *Engine) receivedPredecessorCut(image *receivedWALInspection) (receivedCut, error) {
	storage, ok := e.storage.(*trackedMemoryStorage)
	if !ok {
		return receivedCut{}, errReceivedNativeMismatch
	}
	storage.publication.Lock()
	defer storage.publication.Unlock()
	if storage.identity == nil {
		return receivedCut{}, errReceivedNativeMismatch
	}
	if err := validateWALSnapshotAddressUpdates(image.cut, storage.identity.metadata); err != nil {
		return receivedCut{}, err
	}
	return receivedDescriptorCut(e.dataDir, image.cut, storage.identity)
}

var errReceivedNativeMismatch = errors.New("received predecessor differs from native snapshot")

func receivedDescriptorCut(dir string, record *walpb.Snapshot, native *nativeSnapshotIdentity) (receivedCut, error) {
	cut := receivedCut{Index: record.GetIndex(), Term: record.GetTerm()}
	if cut.Index == 0 {
		if native != nil && (native.bodyPresent || len(native.unknown) != 0 || !proto.Equal(native.metadata, raftpb.EnsureSnapshotMetadata(nil))) {
			return receivedCut{}, errReceivedNativeMismatch
		}
		return cutOf(&raftpb.Snapshot{})
	}
	f, err := openBaselineEntry(filepath.Join(dir, snapDirName, cut.name()), 0)
	if err != nil {
		return receivedCut{}, err
	}
	defer f.Close()
	inner, err := verifiedPipelineRaftFile(f)
	if err != nil {
		return receivedCut{}, err
	}
	h := sha256.New()
	if err := hashReceivedDescriptor(h, f, inner, record, native); err != nil {
		return receivedCut{}, err
	}
	copy(cut.Digest[:], h.Sum(nil))
	return cut, nil
}

func hashReceivedDescriptor(h hash.Hash, f *os.File, inner pipelineWireSpan, record *walpb.Snapshot, native *nativeSnapshotIdentity) error {
	fields, err := scanPipelineWireFile(f, inner)
	if err != nil {
		return err
	}
	meta, err := readPipelineRaftMetadata(f, fields.bytes[2])
	if err != nil {
		return err
	}
	if meta.GetIndex() != record.GetIndex() || meta.GetTerm() != record.GetTerm() || !proto.Equal(meta.ConfState, record.ConfState) {
		return errors.New("descriptor and WAL snapshot disagree")
	}
	metaWire, err := proto.MarshalOptions{Deterministic: true}.Marshal(&raftpb.Snapshot{Metadata: meta})
	if err != nil {
		return errors.WithStack(err)
	}
	if native != nil && !proto.Equal(raftpb.EnsureSnapshotMetadata(meta), native.metadata) {
		return errReceivedNativeMismatch
	}
	if err := hashReceivedBody(h, f, fields.bytes[1], native); err != nil {
		return err
	}
	_, _ = h.Write(metaWire)
	return hashReceivedUnknown(h, f, inner, native)
}

func hashReceivedBody(h hash.Hash, f *os.File, spans []pipelineWireSpan, native *nativeSnapshotIdentity) error {
	body, present := lastPipelineWireSpan(spans)
	if native != nil && present != native.bodyPresent {
		return errReceivedNativeMismatch
	}
	if !present {
		return nil
	}
	if body.length < 0 {
		return errors.WithStack(errInvalidStorageWork)
	}
	header := protowire.AppendTag(nil, 1, protowire.BytesType)
	_, _ = h.Write(protowire.AppendVarint(header, uint64(body.length)))
	if native == nil {
		return streamReceivedSpan(h, f, body)
	}
	digest := sha256.New()
	if err := streamReceivedSpan(io.MultiWriter(h, digest), f, body); err != nil {
		return err
	}
	if native.body != [sha256.Size]byte(digest.Sum(nil)) {
		return errReceivedNativeMismatch
	}
	return nil
}

func streamReceivedSpan(h io.Writer, f *os.File, span pipelineWireSpan) error {
	var buf [pipelineSnapshotCopyBuffer]byte
	for span.length > 0 {
		n := min(int64(len(buf)), span.length)
		if _, err := f.ReadAt(buf[:n], span.offset); err != nil {
			return errors.WithStack(err)
		}
		_, _ = h.Write(buf[:n])
		span.offset += n
		span.length -= n
	}
	return nil
}

// Deterministic marshal emits unknown fields after known fields. Unmarshal
// canonicalizes their tags and preserves their value bytes, including groups.
func hashReceivedUnknown(h hash.Hash, f *os.File, inner pipelineWireSpan, native *nativeSnapshotIdentity) error {
	pos, err := f.Seek(inner.offset, io.SeekStart)
	if err != nil {
		return errors.WithStack(err)
	}
	end := inner.offset + inner.length
	fields := unknownFieldHashes{}
	for pos < end {
		tag, span, err := nextReceivedUnknown(f, end)
		if err != nil {
			return err
		}
		pos = span.offset + span.length
		if tag == nil {
			continue
		}
		_, _ = h.Write(tag)
		var writer io.Writer = h
		if native != nil {
			num, _, _ := protowire.ConsumeTag(tag)
			if _, ok := native.unknown[num]; !ok {
				return errReceivedNativeMismatch
			}
			field := fields.field(num)
			_, _ = field.Write(tag)
			writer = io.MultiWriter(h, field)
		}
		if err := streamReceivedSpan(writer, f, span); err != nil {
			return err
		}
	}
	if native != nil && !fields.matches(native.unknown) {
		return errReceivedNativeMismatch
	}
	return nil
}

func (fields unknownFieldHashes) matches(expected map[protowire.Number][sha256.Size]byte) bool {
	if len(fields) != len(expected) {
		return false
	}
	for num, field := range fields {
		if digest, ok := expected[num]; !ok || digest != [sha256.Size]byte(field.Sum(nil)) {
			return false
		}
	}
	return true
}

func nextReceivedUnknown(f *os.File, end int64) ([]byte, pipelineWireSpan, error) {
	num, kind, err := readPipelineWireTag(f)
	if err != nil {
		return nil, pipelineWireSpan{}, err
	}
	start, err := f.Seek(0, io.SeekCurrent)
	if err != nil {
		return nil, pipelineWireSpan{}, errors.WithStack(err)
	}
	if err := scanPipelineWireValue(f, end, num, kind, nil); err != nil {
		return nil, pipelineWireSpan{}, err
	}
	pos, err := f.Seek(0, io.SeekCurrent)
	if err != nil {
		return nil, pipelineWireSpan{}, errors.WithStack(err)
	}
	span := pipelineWireSpan{offset: start, length: pos - start}
	if (num == 1 || num == 2) && kind == protowire.BytesType {
		return nil, span, nil
	}
	return protowire.AppendTag(nil, num, kind), span, nil
}

func (r *receivedRecord) checkStreamedDescriptor(dir string, record *walpb.Snapshot, mismatch string) error {
	cut, err := receivedDescriptorCut(dir, record, nil)
	if err != nil {
		return err
	}
	if cut != r.Before {
		return errors.New(mismatch)
	}
	return nil
}

func (e *Engine) publishReceivedRecord(r *receivedRecord, s *raftpb.Snapshot, hs *raftpb.HardState, p *receivedPayload) error {
	if _, err := r.reconcileRoster(OpenConfig{DataDir: e.dataDir}, s); err != nil {
		return err
	}
	if p.file != nil {
		if err := p.file.Sync(); err != nil {
			return errors.WithStack(err)
		}
		if err := baselineSyncDirectory(e.fsmSnapDir); err != nil {
			return err
		}
	}
	if err := guardReceivedMarker(e.fsm, r.BeforeCommit); err != nil {
		return err
	}
	origin, err := readExternalRestoreOrigin(e.dataDir)
	if err != nil {
		return err
	}
	if origin != nil {
		selected := &walRestoreState{snapshot: *s, hardState: *hs, payload: p}
		if err := validateNativeAfterExternalRestore(selected, origin, e.fsmSnapDir); err != nil {
			return err
		}
	}
	return r.publish(e.dataDir)
}

func saveReceivedCut(persist etcdstorage.Storage, dir string, s *raftpb.Snapshot, hs *raftpb.HardState) error {
	return saveReceivedCutWithDirectorySync(persist, dir, s, hs, baselineSyncDirectory)
}

func saveReceivedCutWithDirectorySync(persist etcdstorage.Storage, dir string, s *raftpb.Snapshot, hs *raftpb.HardState, syncDir func(string) error) error {
	if err := persist.SaveSnap(s); err != nil {
		return errors.WithStack(err)
	}
	if err := syncDir(filepath.Join(dir, snapDirName)); err != nil {
		return err
	}
	if err := persist.Save(hs, nil); err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(persist.Sync())
}
func (r *receivedRecord) verifySelected(dir string, s *raftpb.Snapshot, identity *WALIdentity) (*wal.WAL, error) {
	image, err := inspectReceivedWAL(filepath.Dir(dir), dir, r.After.Index, false)
	if err != nil {
		return nil, err
	}
	defer image.spool.close()
	if err := verifyWALIdentity(image.header.metadata, identity); err != nil {
		return nil, err
	}
	if !bytes.Equal(image.header.metadata, r.Metadata) {
		return nil, errors.Wrap(ErrWALIdentity, "selected WAL metadata changed")
	}
	cut := walSnapshotFor(*s)
	if err := validateWALSnapshotAddressUpdates(image.cut, s.GetMetadata()); err != nil {
		return nil, err
	}
	hs := image.header.hardState
	if !image.matchesEmptyCut(&cut) || !r.matchesSelectedState(hs) {
		return nil, errors.New("received WAL selected a different snapshot, HardState or nonempty suffix")
	}
	// Native ReadAll is required to switch this handle into writer mode.
	// The bounded replay above proved its selected slice stays empty: every
	// native append above the cut leaves at least one entry in that slice.
	replay := &validatedWALReplay{metadata: r.Metadata, state: hs}
	w, _, _, err := openValidatedWAL(zap.NewNop(), dir, cut, replay)
	if err != nil {
		return nil, err
	}
	if err := w.Sync(); err != nil {
		return nil, errors.Join(err, w.Close())
	}
	return w, nil
}

func (r *receivedRecord) matchesSelectedState(hs *raftpb.HardState) bool {
	return hs.GetCommit() == r.After.Index && hs.GetTerm() == r.Term && hs.GetVote() == r.Vote
}

func (image *receivedWALInspection) matchesEmptyCut(cut *walpb.Snapshot) bool {
	return image.suffixLength == 0 && image.cut.GetTerm() == cut.GetTerm() && image.cut.GetIndex() == cut.GetIndex() && proto.Equal(image.cut.ConfState, cut.ConfState)
}

func (r *receivedRecord) seedSibling(dir string, image *receivedWALInspection) (*wal.WAL, error) {
	if r.Before.Index != 0 {
		if err := r.checkStreamedDescriptor(dir, image.cut, "received predecessor descriptor changed before reconstruction"); err != nil {
			return nil, err
		}
	}
	parent := filepath.Join(dir, r.Sibling)
	if err := os.Mkdir(parent, baselinePrivateDirectory); err != nil {
		return nil, errors.WithStack(err)
	}
	w, err := wal.Create(zap.NewNop(), filepath.Join(parent, walDirName), image.header.metadata)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if r.Before.Index != 0 {
		if err = w.SaveSnapshot(image.cut); err != nil {
			return nil, errors.Join(err, w.Close())
		}
	}
	if err := image.spool.stream(func(batch []*raftpb.Entry) error { return errors.WithStack(w.Save(nil, batch)) }); err != nil {
		return nil, errors.Join(err, w.Close())
	}
	if err := w.Save(image.header.hardState, nil); err != nil {
		return nil, errors.Join(err, w.Close())
	}
	return w, nil
}

func (e *Engine) persistReceivedCut(r *receivedRecord, image *receivedWALInspection, s *raftpb.Snapshot, hs *raftpb.HardState) (result error) {
	defer func() { result = errors.Join(result, image.spool.close()) }()
	if !r.Replace {
		return e.persistReceivedInPlace(r, s, hs)
	}
	w, err := r.seedSibling(e.dataDir, image)
	if err != nil {
		return err
	}
	return e.installReceivedSibling(r, w, s, hs)
}

func (e *Engine) installReceivedSibling(r *receivedRecord, w *wal.WAL, s *raftpb.Snapshot, hs *raftpb.HardState) (result error) {
	logger := zap.NewNop()
	snapDir := filepath.Join(e.dataDir, snapDirName)
	sibling := filepath.Join(e.dataDir, r.Sibling, walDirName)
	active := filepath.Join(e.dataDir, walDirName)
	root, err := pinCheckpointSuccessor(e.persist, snapDir)
	if err != nil {
		return errors.Join(err, closeCheckpointWAL(w))
	}
	defer func() {
		if root != nil {
			result = errors.Join(result, root.Close())
		}
	}()
	writer := newCheckpointStorage(logger, w, root)
	err = saveReceivedCut(writer, e.dataDir, s, hs)
	if err = errors.Join(err, closeCheckpointWAL(w)); err != nil {
		return err
	}
	if err := e.stabilizeReceivedSibling(r, sibling, s); err != nil {
		return err
	}
	if err := writer.descriptors.verify(); err != nil {
		return err
	}
	if err := e.exchangeReceivedWAL(active, sibling); err != nil {
		return err
	}
	w, err = r.verifySelected(active, s, e.recoveredIdentity)
	if err != nil {
		return err
	}
	writer = newCheckpointStorage(logger, w, root)
	if err := writer.descriptors.verify(); err != nil {
		return errors.Join(err, closeCheckpointWAL(w))
	}
	e.persist = writer
	root = nil
	return nil
}

func (e *Engine) exchangeReceivedWAL(active, sibling string) error {
	if err := e.persist.Close(); err != nil {
		return errors.WithStack(err)
	}
	e.persist = nil
	if err := baselineAtomicExchange(active, sibling); err != nil {
		return err
	}
	if err := baselineSyncDirectory(filepath.Dir(sibling)); err != nil {
		return err
	}
	return baselineSyncDirectory(e.dataDir)
}

func (e *Engine) persistReceivedInPlace(r *receivedRecord, s *raftpb.Snapshot, hs *raftpb.HardState) error {
	if err := saveReceivedCut(e.persist, e.dataDir, s, hs); err != nil {
		return err
	}
	// The preflight examined every record, including shadowed entries.
	// Read the newly selected cut with the upstream offset/overwrite rules.
	boundary := walSnapshotFor(*s)
	w, err := wal.OpenForRead(zap.NewNop(), filepath.Join(e.dataDir, walDirName), &boundary)
	if err != nil {
		return errors.WithStack(err)
	}
	metadata, observed, entries, err := w.ReadAll() // releases the read-only segment descriptors
	if err != nil {
		return errors.WithStack(err)
	}
	if !bytes.Equal(metadata, r.Metadata) || !proto.Equal(observed, hs) || len(entries) != 0 {
		return errors.New("saved received WAL cut differs from Ready")
	}
	return baselineSyncDirectory(filepath.Join(e.dataDir, walDirName))
}

func (e *Engine) stabilizeReceivedSibling(r *receivedRecord, sibling string, s *raftpb.Snapshot) error {
	verified, err := r.verifySelected(sibling, s, e.recoveredIdentity)
	if err != nil {
		return err
	}
	if err = verified.Close(); err != nil {
		return errors.WithStack(err)
	}
	for _, dir := range []string{sibling, filepath.Dir(sibling), e.dataDir} {
		if err = baselineSyncDirectory(dir); err != nil {
			return err
		}
	}
	return nil
}

func (r *receivedRecord) verifyBefore(image *baselineWALImage) error {
	if !bytes.Equal(r.BeforeEntriesSHA[:], image.entrySequence.Sum(nil)) || !bytes.Equal(r.Metadata, image.metadata) || image.hardState.GetCommit() != r.BeforeCommit || image.hardState.GetTerm() != r.BeforeTerm || image.hardState.GetVote() != r.BeforeVote {
		return errors.New("received predecessor WAL mismatch")
	}
	return nil
}
