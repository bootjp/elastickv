package etcd

import (
	"context"
	"crypto/sha256"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/errors"
	etcdsnap "go.etcd.io/etcd/server/v3/etcdserver/api/snap"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// ReceivedSnapshotOpen is single-owner startup state. Payload readers are
// borrowed until the synchronous startup owner transfers or closes the handle.
type ReceivedSnapshotOpen struct {
	cfg                       OpenConfig
	root                      io.Closer
	rootInfo, descriptor      os.FileInfo
	descriptorDir, payloadDir os.FileInfo
	walSet                    namespaceWALInventory
	selected                  *walRestoreState
	walMetadata               []byte
	record                    *receivedRecord
	payload                   *receivedPayload
	restoredFSM               StateMachine
	peers                     []Peer
	claimed                   bool
	preservedQuarantine       bool
	predecessorReplay         *pendingPredecessorReplay
}

// RetainDirectoryOwnership gives the FSM startup owner an independently
// closeable reference to the same flock held by the selection.
func (p *ReceivedSnapshotOpen) RetainDirectoryOwnership() (*RaftDirectoryOwnership, error) {
	if p == nil || p.claimed {
		return nil, errors.New("received startup ownership unavailable")
	}
	root, ok := p.root.(*os.File)
	if !ok || root == nil {
		return nil, errors.New("received startup root lock unavailable")
	}
	if err := p.verifyPaths(); err != nil {
		return nil, err
	}
	file, err := retainReceivedDirectory(root)
	if err != nil {
		return nil, err
	}
	return &RaftDirectoryOwnership{root: file}, nil
}

// RecoverSelectedSnapshotEncryption publishes the authenticated sidecar for
// this selection before write wiring loads keys or advances nonce epochs.
func (p *ReceivedSnapshotOpen) RecoverSelectedSnapshotEncryption(ctx context.Context, provisionDir, sidecarPath string, kek encryption.KEKUnwrapper) (err error) {
	owner, err := p.RetainDirectoryOwnership()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, owner.Close()) }()
	var g mvccSnapshotGeneration
	dir := p.cfg.DataDir
	err = readMVCCWALJournalRecord(filepath.Join(dir, "fsm.db"), atomicdir.SnapshotGenerationFile, &g)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	recovery, err := OpenMVCCRecovery(dir, provisionDir, p.cfg.GroupID, p.cfg.NodeID, owner)
	if err != nil {
		return err
	}
	if recovery == nil {
		return errors.New("selected snapshot generation requires MVCC recovery provisioning")
	}
	j := recovery.journal
	if err := g.authenticate(j.certificate); err != nil || g.Encryption == nil {
		return err
	}
	b := g.Next.Boundary
	return errors.WithStack(g.Encryption.Recover(sidecarPath, kek, b.SnapshotIndex, b.Commit, func() error {
		return p.confirmSnapshotEncryptionWAL(ctx, &g)
	}))
}

// Startup has already exposed this selection to pre-nonce checks. A staged
// WAL cannot replace its writer or authorize publication of different keys.
func (p *ReceivedSnapshotOpen) confirmSnapshotEncryptionWAL(ctx context.Context, g *mvccSnapshotGeneration) error {
	b := g.Next.Boundary
	if p.selected == nil || p.SnapshotCut() != (SnapshotCut{Index: b.SnapshotIndex, Term: b.SnapshotTerm}) || p.CommitIndex() != b.Commit {
		return errors.New("snapshot encryption generation differs from pinned Raft selection")
	}
	dir := p.cfg.DataDir
	var receipt mvccWALRecoveryReceipt
	if err := readMVCCWALJournalRecord(dir, mvccWALCommitFile, &receipt); err != nil {
		return err
	}
	if receipt != g.Previous && receipt != g.Next {
		return errors.New("unpublished snapshot sidecar does not match the current WAL receipt")
	}
	if _, err := atomicdir.Lstat(filepath.Join(dir, mvccWALPrepareFile)); !errors.Is(err, os.ErrNotExist) {
		return errors.Join(errors.New("unpublished snapshot sidecar has an unresolved WAL preparation"), err)
	}
	if err := p.verifyEncryptionWALBoundary(ctx, b); err != nil {
		return err
	}
	if err := syncDir(dir); err != nil {
		return err
	}
	return writeMVCCWALJournalRecord(dir, mvccWALCommitFile, g.Next)
}

func (p *ReceivedSnapshotOpen) verifyEncryptionWALBoundary(ctx context.Context, b mvccWALRecoveryBoundary) error {
	if err := p.verifyPaths(); err != nil {
		return err
	}
	image, err := readActiveMVCCWAL(filepath.Join(p.cfg.DataDir, walDirName), "")
	if err != nil {
		return err
	}
	if !slices.Equal(image.metadata, p.walMetadata) {
		return errors.New("snapshot encryption WAL metadata differs from pinned selection")
	}
	base, err := p.digestPinnedWALBase(ctx)
	if err != nil {
		return err
	}
	active, _, err := boundaryFromWALImage(ctx, image, b.SnapshotIndex, b.SnapshotTerm, base, mvccWALCommittedHash{})
	if err != nil || active.boundary != b {
		return errors.Join(errors.New("snapshot encryption generation differs from pinned WAL"), err)
	}
	return p.verifyPaths()
}

// Use the receipt's WAL-base encoding, reading only the selected payload.
func (p *ReceivedSnapshotOpen) digestPinnedWALBase(ctx context.Context) ([sha256.Size]byte, error) {
	return digestPinnedMVCCWALBase(ctx, p.walMetadata, &p.selected.snapshot, p.payload)
}

func digestPinnedMVCCWALBase(ctx context.Context, walMetadata []byte, snapshot *raftpb.Snapshot, payload *receivedPayload) ([sha256.Size]byte, error) {
	if payload == nil {
		return [sha256.Size]byte{}, errors.New("selected WAL base has no pinned payload")
	}
	metadata, err := proto.MarshalOptions{Deterministic: true}.Marshal(snapshot.GetMetadata())
	if err != nil {
		return [sha256.Size]byte{}, errors.WithStack(err)
	}
	h := sha256.New()
	_, _ = h.Write([]byte("elastickv/mvcc/wal-base/v1\x00"))
	hashMVCCWALField(h, walMetadata)
	hashMVCCWALField(h, metadata)
	if _, err := io.Copy(h, migrationContextReader{ctx, payload.reader()}); err != nil {
		return [sha256.Size]byte{}, errors.WithStack(err)
	}
	return [sha256.Size]byte(h.Sum(nil)), nil
}

func PrepareReceivedSnapshotOpen(cfg OpenConfig) (*ReceivedSnapshotOpen, error) {
	return prepareReceivedSnapshotOpen(cfg, nil)
}

// PrepareDataGroupSnapshotOpen reconciles an introduced MVCC journal before
// startup pins a WAL writer or exposes its payload. lockFSM resolves the
// canonical Pebble directory and retains its lifecycle lock through store open.
func PrepareDataGroupSnapshotOpen(cfg OpenConfig, provisionDir string, lockFSM func() (bool, error)) (*ReceivedSnapshotOpen, error) {
	if lockFSM == nil {
		return nil, errors.New("data group recovery requires Pebble lifecycle ownership")
	}
	return prepareReceivedSnapshotOpen(cfg, func(resolved *OpenConfig, root *os.File) error {
		return reconcileStartupWAL(resolved, provisionDir, root, lockFSM)
	})
}

func prepareReceivedSnapshotOpen(cfg OpenConfig, beforePin func(*OpenConfig, *os.File) error) (*ReceivedSnapshotOpen, error) {
	if cfg.DataDir == "" {
		return nil, errors.New("received snapshot recovery requires a group directory")
	}
	if err := os.MkdirAll(cfg.DataDir, defaultDirPerm); err != nil {
		return nil, errors.WithStack(err)
	}
	root, err := baselineLockDirectory(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	// Only this early handoff may receive a preparation digest hint. Direct
	// Open and final claim always require an exact identity.
	if cfg.NativeIdentity != nil {
		id, err := receivedPreflightIdentity(filepath.Join(cfg.DataDir, walDirName), cfg.NativeIdentity)
		if err != nil {
			return nil, errors.Join(err, root.Close())
		}
		cfg.NativeIdentity = id
	}
	if beforePin != nil {
		cfg = normalizeIdentity(cfg)
		if err := beforePin(&cfg, root); err != nil {
			return nil, errors.Join(err, root.Close())
		}
	}
	p, err := preparePinnedReceived(cfg, root)
	if err != nil {
		return nil, errors.Join(err, root.Close())
	}
	return p, nil
}

func reconcileStartupWAL(cfg *OpenConfig, provisionDir string, root *os.File, lockFSM func() (bool, error)) error {
	exists, err := lockFSM()
	if err != nil {
		return err
	}
	present, err := needsStartupWALRecovery(cfg.DataDir, exists)
	if err != nil {
		return err
	}
	recovery, err := OpenMVCCRecovery(cfg.DataDir, provisionDir, cfg.GroupID, cfg.NodeID, &RaftDirectoryOwnership{root: root})
	if err != nil {
		return err
	}
	if present && (recovery == nil || recovery.journal.introduction.provision.Introduced == ([32]byte{})) {
		return errors.New("WAL recovery requires an introduced MVCC recovery provision")
	}
	if err := recovery.prepareLearnerWALForPin(cfg); err != nil || !present {
		return err
	}
	j := recovery.journal
	if err := j.validateStartupBinding(*cfg); err != nil {
		return err
	}
	return j.recoverKeepingStages(context.Background(), cfg.NativeIdentity)
}

// Ordinary journal redo can exchange the WAL even before the first received
// snapshot. Snapshot recovery can leave either a staged WAL or an FSM stamp.
func needsStartupWALRecovery(dir string, fsmExists bool) (bool, error) {
	for _, path := range []string{
		filepath.Join(dir, mvccWALPrepareFile),
		filepath.Join(dir, mvccReceivedWALDir),
		filepath.Join(dir, "fsm.db", atomicdir.SnapshotGenerationFile),
	} {
		absent, err := pathAbsent(path)
		if err != nil {
			return false, err
		}
		if !absent {
			if !fsmExists {
				return false, errors.New("WAL recovery requires an existing canonical FSM")
			}
			return true, nil
		}
	}
	return false, nil
}

func preparePinnedReceived(cfg OpenConfig, root io.Closer) (*ReceivedSnapshotOpen, error) {
	return preparePinnedReceivedWithSync(cfg, root, (*os.File).Sync)
}

func preparePinnedReceivedWithSync(cfg OpenConfig, root io.Closer, syncFile func(*os.File) error) (*ReceivedSnapshotOpen, error) {
	cfg = normalizeIdentity(cfg)
	if err := validateNativeIdentityConfig(cfg); err != nil {
		return nil, err
	}
	if cfg.NativeIdentity != nil && cfg.NativeIdentity.Identity.Group != cfg.GroupID {
		return nil, errors.WithStack(ErrWALIdentity)
	}
	p := &ReceivedSnapshotOpen{cfg: cfg}
	p.cfg.NativeIdentity = copyWALIdentity([]*WALIdentity{cfg.NativeIdentity})
	if err := p.prepareStartupSelection(cfg, syncFile); err != nil {
		return nil, errors.Join(err, p.Close())
	}
	p.root = root
	return p, nil
}

func (p *ReceivedSnapshotOpen) prepareStartupSelection(cfg OpenConfig, syncFile func(*os.File) error) error {
	var err error
	p.rootInfo, err = baselineLstat(cfg.DataDir)
	if err != nil {
		return errors.WithStack(err)
	}
	if err = baselineSyncDirectory(cfg.DataDir); err != nil {
		return err
	}
	r, err := readReceivedRecord(cfg.DataDir)
	if err != nil {
		return err
	}
	if err := p.selectStartupWAL(cfg, r); err != nil {
		return err
	}
	if err := p.prepareSelectedPayload(cfg, syncFile); err != nil {
		return err
	}
	if err := p.checkExternalOrigin(); err != nil {
		return err
	}
	if p.record == nil {
		return p.loadOrdinaryPeers(cfg, r)
	}
	return nil
}

func (p *ReceivedSnapshotOpen) selectStartupWAL(cfg OpenConfig, r *receivedRecord) error {
	walDir := filepath.Join(cfg.DataDir, walDirName)
	var err error
	switch {
	case r != nil:
		if err = p.selectPending(walDir, r); err != nil {
			return err
		}
		p.walSet, err = inspectNamespaceWAL(walDir)
		return err
	case wal.Exist(walDir):
		p.walSet, err = inspectNamespaceWAL(walDir)
		if err != nil {
			return err
		}
		// Recover any interrupted descriptor normalization under the same root lock.
		snapDir := filepath.Join(cfg.DataDir, snapDirName)
		if err = prepareExistingCheckpointDirectory(walDir, snapDir, cfg.NativeIdentity); err != nil {
			return err
		}
		return p.openPinnedOrdinaryWAL(walDir, snapDir)
	default:
		if absent, err := pathAbsent(walDir); err != nil || !absent {
			return errors.Wrap(errors.Join(err, ErrWALIdentity), "incomplete existing WAL")
		}
		return refuseUnboundSnapshotBackup(cfg.DataDir)
	}
}

func (p *ReceivedSnapshotOpen) openPinnedOrdinaryWAL(walDir, snapDir string) error {
	logger := zap.NewNop()
	selected, err := selectWALRestoreState(walDir, snapDir, p.cfg.NativeIdentity)
	if err != nil {
		return err
	}
	p.selected = selected
	p.walMetadata = selected.replay.metadata
	if err := p.pinSelectedSnapshot(); err != nil {
		return err
	}
	return selected.openWriter(logger, walDir)
}

func (p *ReceivedSnapshotOpen) prepareSelectedPayload(cfg OpenConfig, syncFile func(*os.File) error) error {
	if p.selected == nil {
		return nil
	}
	if p.record == nil {
		return p.stabilizeOrdinarySelection(syncFile)
	}
	peers, err := p.record.reconcileRoster(cfg, &p.selected.snapshot)
	p.peers = peers
	return err
}

func (p *ReceivedSnapshotOpen) loadOrdinaryPeers(cfg OpenConfig, r *receivedRecord) error {
	normalized, _, persistedPeersOK, err := normalizeOpenConfig(cfg)
	if err != nil {
		return err
	}
	p.peers = slices.Clone(normalized.Peers)
	if r == nil {
		return nil
	}
	// The predecessor and its payload are both pinned and readable.
	if !persistedPeersOK {
		return errors.New("missing received predecessor peer inventory")
	}
	if plan := p.predecessorReplay; plan != nil {
		p.predecessorReplay = nil
		return plan.retire(cfg.DataDir, r, p.payload)
	}
	return r.retire(cfg.DataDir)
}

func (p *ReceivedSnapshotOpen) pinSelectedSnapshot() error {
	s := &p.selected.snapshot
	var err error
	if snapshotIndex(s) != 0 {
		path := p.descriptorPath()
		p.descriptorDir, err = selectedDirectory(filepath.Dir(path))
		if err != nil {
			return err
		}
		p.descriptor, err = os.Lstat(path)
		if err != nil {
			return errors.WithStack(err)
		}
		if !p.descriptor.Mode().IsRegular() {
			return errors.New("selected snapshot descriptor is not a regular file")
		}
		exact, err := etcdsnap.Read(zap.NewNop(), path)
		if err != nil || !proto.Equal(exact, s) {
			return errors.Join(err, errors.New("selected snapshot descriptor differs from canonical file"))
		}
	}
	return p.pinSelectedPayload()
}

func (p *ReceivedSnapshotOpen) pinSelectedPayload() error {
	var err error
	fsmDir := filepath.Join(p.cfg.DataDir, fsmSnapDirName)
	if isSnapshotToken(p.selected.snapshot.Data) {
		p.payloadDir, err = selectedDirectory(fsmDir)
		if errors.Is(err, os.ErrNotExist) {
			return errors.Join(ErrFSMSnapshotNotFound, err)
		}
		if err != nil {
			return err
		}
	}
	p.payload, err = p.selected.pinPayload(filepath.Join(p.cfg.DataDir, snapDirName), fsmDir)
	return err
}

func (p *ReceivedSnapshotOpen) descriptorPath() string {
	m := p.selected.snapshot.GetMetadata()
	c := receivedCut{Term: m.GetTerm(), Index: m.GetIndex()}
	return filepath.Join(p.cfg.DataDir, snapDirName, c.name())
}

func selectedDirectory(path string) (os.FileInfo, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if !info.IsDir() {
		return nil, errors.Errorf("selected recovery path is not a directory: %s", path)
	}
	return info, nil
}

// A cold owner can read a commit left in the kernel cache by a dying writer.
// Flush its complete recovery source before handing the selection to anyone
// who can publish policy, restore the FSM or replay the committed suffix.
func (p *ReceivedSnapshotOpen) stabilizeOrdinarySelection(syncFile func(*os.File) error) error {
	if err := p.verifyPaths(); err != nil {
		return err
	}
	dir := p.cfg.DataDir
	if err := p.syncSelectedWAL(syncFile); err != nil {
		return err
	}
	if p.payload.file != nil {
		if err := syncFile(p.payload.file); err != nil {
			return errors.WithStack(err)
		}
		if err := syncSelectedPath(filepath.Dir(p.payload.path), p.payloadDir, syncFile); err != nil {
			return err
		}
	}
	if p.descriptor != nil {
		path := p.descriptorPath()
		if err := syncSelectedPath(path, p.descriptor, syncFile); err != nil {
			return err
		}
		if err := syncSelectedPath(filepath.Dir(path), p.descriptorDir, syncFile); err != nil {
			return err
		}
	}
	if err := syncSelectedPath(dir, p.rootInfo, syncFile); err != nil {
		return err
	}
	return p.verifyPaths()
}

func (p *ReceivedSnapshotOpen) syncSelectedWAL(syncFile func(*os.File) error) error {
	walDir := filepath.Join(p.cfg.DataDir, walDirName)
	for _, segment := range p.walSet.files {
		if filepath.Ext(segment.name) == ".wal" {
			if err := syncSelectedPath(filepath.Join(walDir, segment.name), segment.info, syncFile); err != nil {
				return err
			}
		}
	}
	return syncSelectedPath(walDir, p.walSet.directory, syncFile)
}

func syncSelectedPath(path string, expected os.FileInfo, syncFile func(*os.File) error) (err error) {
	f, err := os.Open(path)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	info, err := f.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	if !os.SameFile(expected, info) {
		return errors.Errorf("selected cold recovery path replaced: %s", path)
	}
	return errors.Wrapf(syncFile(f), "sync selected cold recovery path %s", path)
}

func (p *ReceivedSnapshotOpen) checkExternalOrigin() error {
	origin, err := readExternalRestoreOrigin(p.cfg.DataDir)
	if err != nil || origin == nil {
		return err
	}
	if p.selected == nil {
		return errors.Wrap(ErrExternalSnapshotRestoreOrigin, "missing selected WAL")
	}
	if p.SnapshotIndex() == origin.Index {
		return checkPinnedExternalOrigin(p.selected.snapshot, p.payload, origin)
	}
	p.selected.payload = p.payload
	return validateNativeAfterExternalRestore(p.selected, origin, filepath.Join(p.cfg.DataDir, fsmSnapDirName))
}
func (p *ReceivedSnapshotOpen) selectPending(walDir string, r *receivedRecord) error {
	dir := p.cfg.DataDir
	metadata, err := receivedWALMetadata(walDir)
	if err != nil {
		return err
	}
	if err := r.bind(p.cfg, metadata); err != nil {
		return err
	}
	image, err := p.readPendingWAL(walDir, r)
	if err != nil {
		return err
	}
	if err = r.bind(p.cfg, image.metadata); err != nil {
		return err
	}
	if err := r.prepareRecoveryDescriptor(dir, p.cfg.NativeIdentity, image); err != nil {
		return err
	}
	if image.hardState.GetCommit() < r.After.Index {
		return p.selectPredecessor(walDir, r, image)
	}
	return p.selectCandidate(walDir, r, image, syncReceivedSelection)
}

func (p *ReceivedSnapshotOpen) readPendingWAL(dir string, r *receivedRecord) (*baselineWALImage, error) {
	image, err := p.readPendingWALPrefix(dir, r)
	if !errors.Is(err, errTornWALTail) {
		return image, err
	}
	if err := r.bind(p.cfg, image.metadata); err != nil {
		return nil, err
	}
	if err := r.prepareRecoveryDescriptor(p.cfg.DataDir, p.cfg.NativeIdentity, image); err != nil {
		return nil, err
	}
	if err := p.verifyRepairPayload(r, image); err != nil {
		return nil, err
	}
	if !wal.Repair(zap.NewNop(), dir) {
		return nil, errors.Wrap(err, "pending WAL unrepairable")
	}
	return p.readPendingWALPrefix(dir, r)
}

func (p *ReceivedSnapshotOpen) verifyRepairPayload(r *receivedRecord, image *baselineWALImage) error {
	if r.selectedCut(image) == &r.Before {
		return p.pinPredecessor(r, image)
	}
	s, err := selectedReceivedDescriptor(p.cfg.DataDir, image)
	if err != nil {
		return err
	}
	return verifyPendingBody(filepath.Join(p.cfg.DataDir, fsmSnapDirName), s, r, &r.After)
}

// Prove physical history and native replay from the same bounded frames
// before consulting the commit to choose which payloads recovery needs.
func (p *ReceivedSnapshotOpen) readPendingWALPrefix(dir string, r *receivedRecord) (*baselineWALImage, error) {
	w, torn, err := inspectReceivedWALPrefix(filepath.Dir(dir), dir, r.After.Index, false)
	if err != nil {
		return nil, err
	}
	defer w.spool.close()
	p.predecessorReplay = nil
	if w.header.hardState.GetCommit() < r.After.Index {
		return p.pendingPredecessor(dir, r, w, torn)
	}
	if w.suffixLength != 0 {
		return nil, errors.New("pending candidate has nonempty WAL suffix")
	}
	w.header.snapshots = []*walpb.Snapshot{w.cut}
	if torn {
		return &w.header, errTornWALTail
	}
	return &w.header, nil
}

func (p *ReceivedSnapshotOpen) pendingPredecessor(dir string, r *receivedRecord, active *receivedWALInspection, torn bool) (*baselineWALImage, error) {
	if err := r.verifyBefore(&active.header); err != nil {
		spare, inspectErr := r.ownedCompactWAL(filepath.Dir(dir))
		if inspectErr != nil {
			return nil, errors.Join(err, inspectErr)
		}
		original, inspectErr := inspectReceivedWAL(filepath.Dir(dir), spare, r.After.Index, false)
		if inspectErr != nil {
			return nil, errors.Join(err, inspectErr)
		}
		defer original.spool.close()
		if err := r.verifyBefore(&original.header); err != nil {
			return nil, err
		}
		return p.planPredecessor(r, original, active, torn)
	}
	// Preserve physical history in place when native replay already fits
	// within one bounded batch of frames or has no overwritten entries.
	if active.entryBytes <= receivedBatchBytes || !active.overwritten {
		if err := r.checkPredecessorCut(active); err != nil {
			return nil, err
		}
		image := newBaselineWALImage()
		err := readRuntimeWALInto(dir, image)
		return image, err
	}
	return p.planPredecessor(r, active, nil, torn)
}

func (r *receivedRecord) checkPredecessorCut(w *receivedWALInspection) error {
	if w.cut.GetTerm() != r.Before.Term || w.cut.GetIndex() != r.Before.Index {
		return errors.New("received predecessor WAL cut differs from pending")
	}
	return nil
}

func (p *ReceivedSnapshotOpen) planPredecessor(r *receivedRecord, source, compact *receivedWALInspection, torn bool) (*baselineWALImage, error) {
	if err := r.checkPredecessorCut(source); err != nil {
		return nil, err
	}
	plan, err := predecessorReplayPlan(source, r)
	if err != nil {
		return nil, err
	}
	if compact != nil {
		if err := plan.verify(compact); err != nil {
			return nil, err
		}
		plan.exchanged = true
	}
	p.predecessorReplay = plan
	if torn {
		return plan.source, errTornWALTail
	}
	return plan.source, nil
}

func (r *receivedRecord) selectedCut(image *baselineWALImage) *receivedCut {
	if r == nil {
		return nil
	}
	if image.hardState.GetCommit() < r.After.Index {
		return &r.Before
	}
	return &r.After
}

func (r *receivedRecord) prepareRecoveryDescriptor(dir string, identity *WALIdentity, image *baselineWALImage) error {
	cut := r.selectedCut(image)
	if cut == &r.Before {
		if err := r.verifyBefore(image); err != nil {
			return err
		}
	} else if image.hardState.GetCommit() != r.After.Index || image.hardState.GetTerm() != r.Term || image.hardState.GetVote() != r.Vote {
		return errors.New("received pending HardState differs from candidate")
	}
	if err := r.checkDescriptorNames(dir, cut.name()+pipelineSnapshotBackupSuffix); err != nil {
		return err
	}
	return recoverPipelineSnapshotBackups(filepath.Join(dir, snapDirName), identity, r, image)
}

func (p *ReceivedSnapshotOpen) selectPredecessor(walDir string, r *receivedRecord, image *baselineWALImage) error {
	dir := p.cfg.DataDir

	if err := p.pinPredecessor(r, image); err != nil {
		return err
	}
	if err := r.quarantineCandidate(dir); err != nil {
		return err
	}
	if p.predecessorReplay != nil {
		if err := p.predecessorReplay.install(dir, r); err != nil {
			return err
		}
	} else if err := r.removeAbandonedRecord(dir, image); err != nil {
		return err
	}
	if err := p.openPredecessorWriter(walDir, r, image); err != nil {
		return err
	}
	absent, err := pathAbsent(filepath.Join(dir, r.Sibling+".descriptor"))
	if err != nil {
		return err
	}
	p.preservedQuarantine = !absent
	return nil
}

func (p *ReceivedSnapshotOpen) openPredecessorWriter(walDir string, r *receivedRecord, image *baselineWALImage) error {
	record, replay, torn, err := validatedOrdinaryWAL(walDir, p.cfg.NativeIdentity)
	if err != nil {
		return err
	}
	want := latestCommittedSnapshot(image.snapshots, image.hardState.GetCommit())
	if !proto.Equal(record, want) || !proto.Equal(replay.state, image.hardState) {
		return errors.New("reopened predecessor mismatch")
	}
	if err := r.checkStreamedDescriptor(p.cfg.DataDir, record, "reopened predecessor mismatch"); err != nil {
		return err
	}
	p.selected.replay, p.selected.tornTail = replay, torn
	p.walMetadata = replay.metadata
	return p.selected.openWriter(zap.NewNop(), walDir)
}

func (p *ReceivedSnapshotOpen) pinPredecessor(r *receivedRecord, image *baselineWALImage) error {
	// Torn-tail recovery can already have pinned the descriptor and payload.
	if p.selected != nil {
		if p.descriptor != nil {
			if err := verifySelectedPath(p.descriptorPath(), p.descriptor); err != nil {
				return err
			}
		}
		return p.payload.verifyPath()
	}
	p.selected = &walRestoreState{verifiedIdentity: p.cfg.NativeIdentity}
	s := &p.selected.snapshot
	rec := latestCommittedSnapshot(image.snapshots, image.hardState.GetCommit())
	if rec.GetIndex() != 0 {
		if err := p.loadPredecessor(rec, r.Before, s); err != nil {
			return err
		}
	}
	cut, err := residentSnapshotCut(s)
	if err != nil || cut != r.Before {
		return errors.Join(err, errors.New("received predecessor descriptor mismatch"))
	}
	return p.pinSelectedPayload()
}

// Allocate the selected inline body once, for the native restore. Read the
// envelope CRC, metadata and unknown fields from the same pinned file.
func (p *ReceivedSnapshotOpen) loadPredecessor(rec *walpb.Snapshot, cut receivedCut, s *raftpb.Snapshot) error {
	dir := filepath.Join(p.cfg.DataDir, snapDirName)
	var err error
	p.descriptorDir, err = selectedDirectory(dir)
	if err != nil {
		return err
	}
	path := filepath.Join(dir, cut.name())
	f, err := openBaselineEntry(path, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	p.descriptor, err = f.Stat()
	if err != nil {
		return errors.WithStack(err)
	}
	if err := readPredecessorSnapshot(f, s); err != nil {
		return err
	}
	if err := validateSnapshotFields(s); err != nil {
		return err
	}
	m := s.GetMetadata()
	if m.GetIndex() != rec.GetIndex() || m.GetTerm() != rec.GetTerm() || !proto.Equal(m.GetConfState(), rec.GetConfState()) {
		return errors.New("descriptor and WAL snapshot disagree")
	}
	return verifySelectedPath(path, p.descriptor)
}

func readPredecessorSnapshot(f *os.File, s *raftpb.Snapshot) error {
	inner, err := verifiedPipelineRaftFile(f)
	if err != nil {
		return err
	}
	fields, err := scanPipelineWireFile(f, inner)
	if err != nil {
		return err
	}
	s.Metadata, err = readPipelineRaftMetadata(f, fields.bytes[2])
	if err != nil {
		return err
	}
	if body, present := lastPipelineWireSpan(fields.bytes[1]); present {
		s.Data = make([]byte, body.length)
		if _, err := f.ReadAt(s.Data, body.offset); err != nil {
			return errors.WithStack(err)
		}
	}
	unknown, err := readPredecessorUnknown(f, inner)
	if err == nil {
		s.ProtoReflect().SetUnknown(unknown)
	}
	return err
}

func readPredecessorUnknown(f *os.File, inner pipelineWireSpan) ([]byte, error) {
	pos, err := f.Seek(inner.offset, io.SeekStart)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	var unknown []byte
	end := inner.offset + inner.length
	for pos < end {
		tag, span, err := nextReceivedUnknown(f, end)
		if err != nil {
			return nil, err
		}
		pos = span.offset + span.length
		if tag != nil {
			unknown = append(unknown, tag...)
			start := len(unknown)
			unknown = append(unknown, make([]byte, span.length)...)
			if _, err := f.ReadAt(unknown[start:], span.offset); err != nil {
				return nil, errors.WithStack(err)
			}
		}
	}
	return unknown, nil
}

func residentSnapshotCut(s *raftpb.Snapshot) (receivedCut, error) {
	meta, err := proto.MarshalOptions{Deterministic: true}.Marshal(&raftpb.Snapshot{Metadata: s.Metadata})
	if err != nil {
		return receivedCut{}, errors.WithStack(err)
	}
	h := sha256.New()
	if s.Data != nil {
		tag := protowire.AppendTag(nil, 1, protowire.BytesType)
		_, _ = h.Write(protowire.AppendVarint(tag, uint64(len(s.Data))))
		_, _ = h.Write(s.Data)
	}
	_, _ = h.Write(meta)
	_, _ = h.Write(s.ProtoReflect().GetUnknown())
	cut := receivedCut{Index: snapshotIndex(s), Term: s.GetMetadata().GetTerm()}
	copy(cut.Digest[:], h.Sum(nil))
	return cut, nil
}

func (p *ReceivedSnapshotOpen) selectCandidate(walDir string, r *receivedRecord, image *baselineWALImage, stabilize func(string, []string) error) error {
	dir := p.cfg.DataDir
	// Descriptor and payload quarantine belong exclusively to abandonment.
	if err := requireReceivedPathsAbsent(filepath.Join(dir, r.Sibling+".descriptor"), filepath.Join(dir, r.Sibling+".payload")); err != nil {
		return err
	}
	if image.hardState.GetCommit() != r.After.Index {
		return errors.New("received pending commit beyond isolated snapshot")
	}
	s, err := r.readCandidateDescriptor(dir, image)
	if err != nil {
		return err
	}
	p.selected = &walRestoreState{snapshot: *s, hardState: *image.hardState, verifiedIdentity: p.cfg.NativeIdentity}
	p.walMetadata = image.metadata
	if err := p.pinSelectedSnapshot(); err != nil {
		return err
	}
	if err := r.checkPayload(p.payload); err != nil {
		return err
	}
	p.selected.w, err = r.verifySelected(walDir, s, p.cfg.NativeIdentity)
	if err != nil {
		return err
	}
	if err := stabilize(dir, image.segmentPaths); err != nil {
		return err
	}
	if err := r.retireSibling(dir, true); err != nil {
		return err
	}

	p.record = r
	return nil
}

func (r *receivedRecord) readCandidateDescriptor(dir string, image *baselineWALImage) (*raftpb.Snapshot, error) {
	// Read the exact candidate name first so a missing/corrupt selection
	// retains its cause even when the predecessor is also readable.
	if err := baselineRegularFile(filepath.Join(dir, snapDirName, r.Descriptor)); err != nil {
		return nil, err
	}
	s, err := selectedReceivedDescriptor(dir, image)
	if err != nil {
		return nil, err
	}
	c, err := cutOf(s)
	if err != nil {
		return nil, err
	}
	if c != r.After {
		return nil, errors.New("selected received descriptor missing or changed")
	}
	for _, rec := range image.snapshots {
		if rec.GetIndex() == r.After.Index && (rec.GetTerm() != r.After.Term || !proto.Equal(rec.GetConfState(), s.GetMetadata().GetConfState())) {
			return nil, errors.New("conflicting selected WAL snapshot")
		}
	}
	return s, nil
}

// Re-establish the canonical cut even when a process-only restart read dirty
// pages left by an interrupted commit Sync. The writer remains open at S.
func syncReceivedSelection(dir string, segments []string) error {
	for _, path := range segments {
		if err := baselineSyncFile(path); err != nil {
			return err
		}
	}
	for _, path := range []string{filepath.Join(dir, walDirName), filepath.Join(dir, snapDirName), dir} {
		if err := baselineSyncDirectory(path); err != nil {
			return err
		}
	}
	return nil
}

func (p *ReceivedSnapshotOpen) verifyPaths() error {
	info, err := baselineLstat(p.cfg.DataDir)
	if err != nil {
		return errors.WithStack(err)
	}
	if !os.SameFile(info, p.rootInfo) {
		return errors.New("received group root replaced")
	}
	if err := p.verifySelectedWAL(); err != nil {
		return err
	}
	if p.descriptor != nil {
		path := p.descriptorPath()
		if err := verifySelectedPath(filepath.Dir(path), p.descriptorDir); err != nil {
			return err
		}
		if err := verifySelectedPath(path, p.descriptor); err != nil {
			return err
		}
	}
	if p.payload != nil {
		if p.payload.file != nil {
			if err := verifySelectedPath(filepath.Dir(p.payload.path), p.payloadDir); err != nil {
				return err
			}
		}
		return p.payload.verifyPath()
	}
	return nil
}

func (p *ReceivedSnapshotOpen) verifySelectedWAL() error {
	walDir := filepath.Join(p.cfg.DataDir, walDirName)
	if p.selected == nil {
		absent, err := pathAbsent(walDir)
		if err != nil {
			return err
		}
		if !absent {
			return errors.New("WAL appeared after fresh startup selection")
		}
		return nil
	}
	current, err := inspectNamespaceWAL(walDir)
	if err != nil {
		return err
	}
	if !os.SameFile(current.directory, p.walSet.directory) || !slices.Equal(current.segments, p.walSet.segments) {
		return errors.New("selected received WAL set replaced")
	}
	return p.verifySelectedSegments(walDir)
}

func (p *ReceivedSnapshotOpen) verifySelectedSegments(walDir string) error {
	for _, segment := range p.walSet.files {
		if filepath.Ext(segment.name) != ".wal" {
			continue
		}
		info, err := baselineLstat(filepath.Join(walDir, segment.name))
		if err != nil {
			return errors.WithStack(err)
		}
		if !os.SameFile(info, segment.info) {
			return errors.New("selected received WAL segment replaced")
		}
	}
	return nil
}

func verifySelectedPath(path string, expected os.FileInfo) error {
	current, err := baselineLstat(path)
	if err != nil {
		return errors.WithStack(err)
	}
	if !os.SameFile(current, expected) {
		return errors.Errorf("selected recovery path replaced: %s", path)
	}
	return nil
}
func (p *ReceivedSnapshotOpen) Payload() (io.Reader, bool, error) {
	if p.root == nil || p.claimed {
		return nil, false, errors.New("received startup ownership unavailable")
	}
	if err := p.verifyPaths(); err != nil {
		return nil, false, err
	}
	if p.payload == nil || len(p.selected.snapshot.Data) == 0 {
		return nil, false, nil
	}
	return p.payload.reader(), true, nil
}
func (p *ReceivedSnapshotOpen) Pending() bool { return p.record != nil }
func (p *ReceivedSnapshotOpen) CommitIndex() uint64 {
	if p.selected == nil {
		return 0
	}
	return p.selected.hardState.GetCommit()
}

// SnapshotCut identifies the selected Raft metadata independently of its FSM body.
type SnapshotCut struct{ Index, Term uint64 }

func snapshotCut(s *raftpb.Snapshot) SnapshotCut {
	return SnapshotCut{Index: s.GetMetadata().GetIndex(), Term: s.GetMetadata().GetTerm()}
}
func (p *ReceivedSnapshotOpen) SnapshotCut() SnapshotCut {
	if p.selected == nil {
		return SnapshotCut{}
	}
	return snapshotCut(&p.selected.snapshot)
}

// Descriptor returns the inode pinned during selection, under the same ownership as Payload.
func (p *ReceivedSnapshotOpen) Descriptor() (string, os.FileInfo, error) {
	if p.root == nil || p.claimed || p.descriptor == nil {
		return "", nil, errors.New("selected descriptor unavailable")
	}
	if err := p.verifyPaths(); err != nil {
		return "", nil, err
	}
	return p.descriptorPath(), p.descriptor, nil
}
func (p *ReceivedSnapshotOpen) SnapshotIndex() uint64 {
	if p.selected == nil {
		return 0
	}
	return snapshotIndex(&p.selected.snapshot)
}
func (p *ReceivedSnapshotOpen) Peers() []Peer { return slices.Clone(p.peers) }

// RestorePendingFSM installs the pinned image into the object that Open will
// claim. Only a successful full restore and post-restore marker check bind it.
func (p *ReceivedSnapshotOpen) RestorePendingFSM(fsm StateMachine) error {
	if !p.Pending() || p.restoredFSM != nil {
		return errors.New("pending FSM restore already consumed or unavailable")
	}
	if !stateMachinePointer(fsm) || receivedMarkerRead(fsm) == nil {
		return errors.New("pending FSM restore requires a non-nil pointer with a durable marker")
	}
	reader, ok, err := p.Payload()
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("missing selected received payload")
	}
	if err = guardReceivedMarker(fsm, p.CommitIndex()); err != nil {
		return err
	}
	if err = restoreSnapshotAt(fsm, p.SnapshotIndex(), reader); err != nil {
		return errors.WithStack(err)
	}
	if err = guardReceivedMarker(fsm, p.CommitIndex()); err != nil {
		return err
	}
	p.restoredFSM = fsm
	return nil
}

func stateMachinePointer(fsm StateMachine) bool {
	v := reflect.ValueOf(fsm)
	return v.Kind() == reflect.Pointer && !v.IsNil()
}
func (p *ReceivedSnapshotOpen) Close() error {
	var err error
	if p.payload != nil {
		err = p.payload.close()
		p.payload = nil
	}
	if p.selected != nil && p.selected.w != nil {
		err = errors.Join(err, p.selected.w.Close())
		p.selected.w = nil
	}
	if p.root != nil {
		err = errors.Join(err, p.root.Close())
		p.root = nil
	}
	p.restoredFSM = nil
	return err
}
func (p *ReceivedSnapshotOpen) claim(cfg OpenConfig) (io.Closer, error) {
	cfg = normalizeIdentity(cfg)
	if p.claimed || p.root == nil || !p.matchesStartupGroup(cfg) {
		return nil, errors.New("received startup ownership mismatch")
	}
	// Derive the claimant's identity from its own verified provision. The
	// pinned WAL's metadata alone cannot authorize an unprotected learner.
	if err := cfg.mvccWALJournal.bindLearnerWALIdentity(&cfg); err != nil {
		return nil, err
	}
	if !sameReceivedIdentity(cfg.NativeIdentity, p.cfg.NativeIdentity) {
		return nil, errors.WithStack(ErrWALIdentity)
	}
	if p.restoredFSM != nil && (!stateMachinePointer(cfg.StateMachine) || cfg.StateMachine != p.restoredFSM) {
		return nil, errors.New("received FSM restore handoff mismatch")
	}
	if err := p.verifyPaths(); err != nil {
		return nil, err
	}
	p.claimed = true
	root := p.root
	p.root = nil
	return root, nil
}

func (p *ReceivedSnapshotOpen) matchesStartupGroup(cfg OpenConfig) bool {
	return cfg.DataDir == p.cfg.DataDir && cfg.LocalID == p.cfg.LocalID &&
		cfg.LocalAddress == p.cfg.LocalAddress && cfg.NodeID == p.cfg.NodeID && cfg.GroupID == p.cfg.GroupID
}
func sameReceivedIdentity(a, b *WALIdentity) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
