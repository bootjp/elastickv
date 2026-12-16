package etcd

import (
	"context"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/etcd/server/v3/storage/wal/walpb"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

var errMVCCSnapshotGenerationRequired = errors.New("received snapshot requires an authenticated FSM and WAL generation exchange")

const mvccWALRedoPrefix = ".mvcc-wal-redo-"

// initialize is used only during authenticated introduction of this WAL. An
// existing commit or prepare must always go through recover.
func (j *mvccWALJournal) initialize(ctx context.Context) error {
	for _, name := range []string{mvccWALCommitFile, mvccWALPrepareFile} {
		if _, err := atomicdir.Lstat(filepath.Join(j.dir, name)); !errors.Is(err, os.ErrNotExist) {
			return errors.New("WAL journal already has recovery records or cannot be inspected")
		}
	}
	if err := j.certificate.verifyDirectory(ctx, j.dir); err != nil {
		return err
	}
	return writeMVCCWALJournalRecord(j.dir, mvccWALCommitFile, j.certificate.receipt)
}

// recover must run under exclusive directory ownership before etcd opens a
// writer or performs WAL repair.
func (j *mvccWALJournal) recover(ctx context.Context, identity *WALIdentity) error {
	if err := j.recoverKeepingStages(ctx, identity); err != nil {
		return err
	}
	if err := removeRetiredWALStages(j.dir); err != nil {
		return err
	}
	j.pending = false
	return nil
}

// Keep the exchanged directories while in-process snapshot finalization can
// still fail. Startup recovery can retire them once it authenticates the WAL.
func (j *mvccWALJournal) recoverKeepingStages(ctx context.Context, identity *WALIdentity) error {
	j.pending = true
	binding, err := j.recoverReceivedSnapshot(ctx)
	if err != nil {
		return err
	}
	return j.recoverWALRecords(ctx, identity, binding)
}

func (j *mvccWALJournal) recoverWALRecords(ctx context.Context, identity *WALIdentity, binding mvccWALRecoveryBinding) error {
	if err := readMVCCWALJournalRecord(j.dir, mvccWALCommitFile, &j.current); err != nil {
		return errors.Wrap(err, "read authenticated WAL commit")
	}
	c := j.certificate
	if err := j.current.verify(c.keyID, c.key, binding, c.receipt.Activation, j.current.Boundary); err != nil {
		return err
	}
	if !j.current.matchesEnrollment(c.receipt) {
		return errors.New("authenticated WAL changed its independently provisioned admission")
	}
	var p mvccWALPreparation
	switch err := readMVCCWALJournalRecord(j.dir, mvccWALPrepareFile, &p); {
	case os.IsNotExist(errors.UnwrapAll(err)):
		return j.loadCurrentWAL(ctx)
	case err != nil:
		return errors.Wrap(err, "read authenticated WAL preparation")
	}
	if err := j.authenticatePrepared(p); err != nil {
		return err
	}
	if p.Sequence == j.current.Sequence {
		if err := j.loadCurrentWAL(ctx); err != nil {
			return err
		}
		return removeMVCCWALPreparation(j.dir)
	}
	return j.replayPreparation(ctx, p, identity, baselineAtomicExchange)
}

func (j *mvccWALJournal) loadCurrentWAL(ctx context.Context) error {
	observed, entries, err := readMVCCWALWithHash(ctx, j.dir, filepath.Join(j.dir, walDirName), j.current.Boundary.FirstSegment)
	if err != nil {
		return err
	}
	if j.current.Boundary != observed.boundary {
		return errors.New("WAL does not match the authenticated commit")
	}
	j.log, j.committed = entries, observed
	return nil
}

func (j *mvccWALJournal) replayPreparation(ctx context.Context, p mvccWALPreparation, identity *WALIdentity, exchange func(string, string) error) error {
	walDir := filepath.Join(j.dir, walDirName)
	stage, err := os.MkdirTemp(j.dir, mvccWALRedoPrefix)
	if err != nil {
		return errors.WithStack(err)
	}
	exchanged := false
	defer func() {
		// After exchange, stage may hold the only copy of the previous WAL.
		// Recovery retires it after authenticating and confirming the new WAL.
		if !exchanged {
			_ = atomicdir.RemoveAll(stage)
		}
	}()
	staged, err := j.prepareWALRedoStage(ctx, walDir, stage, p, identity)
	if err != nil {
		return err
	}
	if err := exchange(walDir, stage); err != nil {
		return errors.Wrap(err, "publish rebuilt WAL")
	}
	exchanged = true
	if err := syncDir(j.dir); err != nil {
		return err
	}
	observed, entries, err := j.readPreparedResult(ctx, walDir, p)
	if err != nil || observed.boundary != staged.boundary {
		return errors.Join(errors.New("published WAL differs from the authenticated preparation"), err)
	}
	return j.confirm(p, observed, entries)
}

func (j *mvccWALJournal) prepareWALRedoStage(ctx context.Context, walDir, stage string, p mvccWALPreparation, identity *WALIdentity) (mvccWALCommittedHash, error) {
	if err := copyMVCCWALPrefix(walDir, stage, j.current.Boundary); err != nil {
		return mvccWALCommittedHash{}, err
	}
	if err := j.replayWALStage(ctx, stage, p, identity); err != nil {
		return mvccWALCommittedHash{}, err
	}
	staged, _, err := j.readPreparedResult(ctx, stage, p)
	if err != nil {
		return mvccWALCommittedHash{}, err
	}
	if staged.boundary.logical() != p.After {
		return mvccWALCommittedHash{}, errors.New("rebuilt WAL differs from the authenticated preparation")
	}
	return staged, nil
}

// Retire staged WALs only after canonical recovery has authenticated the
// selected boundary. This also reclaims the pre-exchange WAL after a crash.
func removeRetiredWALStages(dir string) error {
	root, err := openOwnedRaftDirectory(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return errors.WithStack(err)
	}
	removed := false
	for _, entry := range entries {
		if !entry.IsDir() || !isRetiredWALStage(entry.Name()) {
			continue
		}
		if err := root.RemoveAll(entry.Name()); err != nil {
			return errors.WithStack(err)
		}
		removed = true
	}
	if removed {
		return syncRaftDirectoryRoot(root)
	}
	return nil
}

func isRetiredWALStage(name string) bool {
	return name == mvccReceivedWALDir || name == atomicdir.SnapshotGenerationSwapDir || strings.HasPrefix(name, mvccWALRedoPrefix)
}

func (j *mvccWALJournal) replayWALStage(ctx context.Context, stage string, p mvccWALPreparation, identity *WALIdentity) error {
	committed, entries, err := readMVCCWALWithHash(ctx, j.dir, stage, "")
	if err != nil {
		return errors.Wrap(err, "verify copied WAL boundary")
	}
	observed := committed.boundary
	if observed != j.current.Boundary {
		return errors.New("copied WAL prefix differs from the authenticated commit")
	}
	expected, write, err := j.rebuildWALUpdate(ctx, stage, p, committed, entries)
	if err != nil {
		return err
	}
	if expected != p.After {
		return errors.New("WAL preparation cannot reproduce its authenticated result")
	}
	w, _, _, err := openAndReadWAL(zap.NewNop(), stage, walpb.Snapshot{
		Term: proto.Uint64(observed.SnapshotTerm), Index: proto.Uint64(observed.SnapshotIndex),
	}, identity)
	if err != nil {
		return err
	}
	err = write(w)
	if err == nil {
		err = w.Sync()
	}
	if err := errors.Join(err, w.Close()); err != nil {
		return errors.Wrap(err, "sync rebuilt WAL")
	}
	return syncDir(stage)
}

func (j *mvccWALJournal) rebuildWALUpdate(ctx context.Context, stage string, p mvccWALPreparation,
	committed mvccWALCommittedHash, entries []*raftpb.Entry,
) (mvccWALRecoveryBoundary, func(*wal.WAL) error, error) {
	before := committed.boundary
	if len(p.Snapshot) != 0 {
		snapshot := new(raftpb.Snapshot)
		if len(p.State) != 0 || len(p.Entries) != 0 {
			return before, nil, errors.New("local WAL checkpoint cannot include a Raft log update")
		}
		if err := proto.Unmarshal(p.Snapshot, snapshot); err != nil {
			return before, nil, errors.WithStack(err)
		}
		if err := validateSnapshotFields(snapshot); err != nil {
			return before, nil, err
		}
		expected, err := projectMVCCCheckpoint(ctx, j.dir, stage, before, entries, snapshot)
		return expected, func(w *wal.WAL) error { return w.SaveSnapshot(routedSnapshotMarker(snapshot)) }, err
	}
	state, update, err := p.decodeUpdate()
	if err != nil {
		return before, nil, err
	}
	expected, err := projectMVCCWALUpdate(ctx, committed, entries, state, update)
	return expected, func(w *wal.WAL) error { return w.Save(state, update) }, err
}

func copyMVCCWALPrefix(source, stage string, boundary mvccWALRecoveryBoundary) error {
	names, err := scanWALSegmentNames(source, true)
	if err != nil {
		return err
	}
	sourceRoot, err := openOwnedRaftDirectory(source)
	if err != nil {
		return err
	}
	defer sourceRoot.Close()
	stageRoot, err := openOwnedRaftDirectory(stage)
	if err != nil {
		return err
	}
	defer stageRoot.Close()
	first := slices.Index(names, boundary.FirstSegment)
	last := slices.Index(names, boundary.LastSegment)
	if first < 0 || last < first || boundary.LastRecordEnd <= 0 {
		return errors.New("authenticated WAL file boundary is missing")
	}
	for _, name := range names[first : last+1] {
		var end int64
		if name == boundary.LastSegment {
			end = boundary.LastRecordEnd
		}
		if err := copyMVCCWALSegment(sourceRoot, stageRoot, name, end); err != nil {
			return err
		}
	}
	return syncDir(stage)
}

func copyMVCCWALSegment(source, target *os.Root, name string, end int64) (err error) {
	in, err := source.OpenFile(name, os.O_RDONLY, 0)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, in.Close()) }()
	out, err := target.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, walLockMode)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, out.Close()) }()
	if end == 0 {
		if _, err := io.Copy(out, in); err != nil {
			return errors.WithStack(err)
		}
	} else if _, err := io.CopyN(out, in, end); err != nil {
		return errors.WithStack(err)
	}
	return errors.WithStack(out.Sync())
}

func recoverStartupWALJournal(cfg OpenConfig) error {
	journal := cfg.mvccWALJournal
	if cfg.directoryOwnership == nil || cfg.mvccStartupCertificate != nil ||
		filepath.Clean(journal.dir) != filepath.Clean(cfg.DataDir) {
		return errors.New("authenticated Raft WAL journal requires matching exclusive directory ownership")
	}
	if err := cfg.directoryOwnership.verify(cfg.DataDir); err != nil {
		return err
	}
	if err := journal.validateStartupBinding(cfg); err != nil {
		return err
	}
	ctx := context.Background()
	journal.certificate.encryption = MVCCRecoveryEncryption{Cipher: cfg.RaftCipher, RaftCutoverIndex: orInertCutover(cfg.RaftCutoverIndex)()}
	if journal.introduction != nil {
		if journal.certificate.receipt.Enrollment.Peer != 0 {
			if err := journal.publishInitialLearnerWAL(ctx); err != nil {
				return err
			}
		}
		if err := journal.completeIntroduction(ctx); err != nil {
			return errors.Wrap(err, "initialize the provisioned WAL recovery boundary")
		}
	}
	return errors.Wrap(journal.recover(ctx, cfg.NativeIdentity), "recover authenticated WAL journal before replay")
}

func (journal *mvccWALJournal) validateStartupBinding(cfg OpenConfig) error {
	bound := journal.certificate.binding
	if bound.Group != cfg.GroupID || bound.Replica != cfg.NodeID {
		return errors.New("authenticated WAL journal identifies a different Raft replica")
	}
	receipt := journal.certificate.receipt
	expected := receipt.learnerWALIdentity()
	if expected == nil && receipt.Protected != (WALIdentity{}) {
		expected = &receipt.Protected
	}
	if cfg.namespaceRecovery != nil || (cfg.NativeIdentity == nil) != (expected == nil) ||
		(expected != nil && *cfg.NativeIdentity != *expected) {
		return errors.New("protected groups require a recovery provision tied to the accepted baseline")
	}
	return nil
}

func recoverAuthenticatedMVCCWAL(cfg OpenConfig) error {
	if cfg.mvccWALJournal != nil {
		return recoverStartupWALJournal(cfg)
	}
	if err := rejectUnconfiguredMVCCWALJournal(cfg.DataDir); err != nil {
		return err
	}
	certificate := cfg.mvccStartupCertificate
	if certificate == nil {
		return nil
	}
	if cfg.directoryOwnership == nil {
		return errors.New("MVCC recovery requires exclusive Raft directory ownership")
	}
	if certificate.binding.Group != cfg.GroupID || certificate.binding.Replica != cfg.NodeID {
		return errors.New("MVCC startup certificate identifies a different Raft group or replica")
	}
	return errors.Wrap(certificate.verifyDirectory(context.Background(), cfg.DataDir), "authenticate MVCC WAL before replay")
}

func bindMVCCWALJournal(disk *diskState, journal *mvccWALJournal) error {
	if journal == nil {
		return nil
	}
	native, ok := disk.Persist.(*nativeRaftStorage)
	if !ok {
		return errors.New("authenticated WAL journal requires native Raft storage")
	}
	native.mvccJournal = journal
	return nil
}

func rejectUnconfiguredMVCCWALJournal(dir string) error {
	for _, name := range []string{mvccWALCommitFile, mvccWALPrepareFile} {
		if _, err := atomicdir.Lstat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
			if err != nil {
				return errors.WithStack(err)
			}
			return errors.New("authenticated WAL exists without its local recovery configuration")
		}
	}
	return nil
}
