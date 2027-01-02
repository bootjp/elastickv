package etcd

import (
	"context"
	"io"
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
	j.pending = true
	binding, err := j.recoverReceivedSnapshot(ctx)
	if err != nil {
		return err
	}
	if err := j.recoverWALRecords(ctx, identity, binding); err != nil {
		return err
	}
	if err := removeRetiredWALStages(j.dir); err != nil {
		return err
	}
	j.pending = false
	return nil
}

func (j *mvccWALJournal) recoverWALRecords(ctx context.Context, identity *WALIdentity, binding mvccWALRecoveryBinding) error {
	// An exchanged generation can omit fields present in the previous one.
	var current mvccWALRecoveryReceipt
	if err := readMVCCWALJournalRecord(j.dir, mvccWALCommitFile, &current); err != nil {
		return errors.Wrap(err, "read authenticated WAL commit")
	}
	c := j.certificate
	if err := current.verify(c.keyID, c.key, binding, c.receipt.Activation, current.Boundary); err != nil {
		return err
	}
	if !current.matchesEnrollment(c.receipt) {
		return errors.New("authenticated WAL changed its independently provisioned admission")
	}
	j.current = current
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
	return j.replayPreparation(ctx, p, identity)
}

func (j *mvccWALJournal) loadCurrentWAL(ctx context.Context) error {
	observed, entries, err := readJournalWAL(ctx, j.dir, filepath.Join(j.dir, walDirName), j.current.Boundary.FirstSegment, j.current.Version)
	if err != nil {
		return err
	}
	if j.current.Boundary != observed.boundary {
		return errors.New("WAL does not match the authenticated commit")
	}
	j.log, j.committed = entries, observed
	return nil
}

func (j *mvccWALJournal) replayPreparation(ctx context.Context, p mvccWALPreparation, identity *WALIdentity) error {
	walDir := filepath.Join(j.dir, walDirName)
	stage, err := os.MkdirTemp(j.dir, mvccWALRedoPrefix)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { _ = os.RemoveAll(stage) }()
	if err := copyMVCCWALPrefix(walDir, stage, j.current.Boundary); err != nil {
		return err
	}
	expected, err := j.replayWALStage(ctx, stage, p, identity)
	if err != nil {
		return err
	}
	observed, entries, err := j.readPreparedResult(ctx, stage, p)
	if err != nil {
		return err
	}
	if !matchesRebuiltWAL(observed.boundary, p, expected) {
		return errors.New("rebuilt WAL differs from the authenticated preparation")
	}
	if err := verifyRebuiltWALWindow(stage, j.current.Boundary, observed.boundary); err != nil {
		return err
	}
	if err := baselineAtomicExchange(walDir, stage); err != nil {
		return errors.Wrap(err, "publish rebuilt WAL")
	}
	if err := syncDir(j.dir); err != nil {
		return err
	}
	return j.confirm(p, observed, entries)
}

func matchesRebuiltWAL(b mvccWALRecoveryBoundary, p mvccWALPreparation, expected *mvccWALRecoveryBoundary) bool {
	return b.logical() == p.After && (expected == nil || b == *expected)
}

// Native open selects the last segment starting at or before the
// checkpoint. A cut during an ordinary redo must not cause it to skip
// the pre-existing snapshot marker, even if a full custom scan matches.
func verifyRebuiltWALWindow(stage string, before, after mvccWALRecoveryBoundary) error {
	if before.LastSegment == after.LastSegment || before.SnapshotIndex != after.SnapshotIndex {
		return nil
	}
	first, err := checkpointFirstSegment(stage, after.FirstSegment, after.SnapshotIndex)
	if err != nil {
		return err
	}
	if first > before.LastSegment {
		return errors.New("rebuilt WAL cut would hide the authenticated snapshot marker")
	}
	return nil
}

// Retire staged WALs only after canonical recovery has authenticated the
// selected boundary. This also reclaims the pre-exchange WAL after a crash.
func removeRetiredWALStages(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return errors.WithStack(err)
	}
	removed := false
	for _, entry := range entries {
		if !entry.IsDir() || !isRetiredWALStage(entry.Name()) {
			continue
		}
		if err := os.RemoveAll(filepath.Join(dir, entry.Name())); err != nil {
			return errors.WithStack(err)
		}
		removed = true
	}
	if removed {
		return syncDir(dir)
	}
	return nil
}

func isRetiredWALStage(name string) bool {
	return name == mvccReceivedWALDir || name == atomicdir.SnapshotGenerationSwapDir || strings.HasPrefix(name, mvccWALRedoPrefix)
}

// Only observed saves have an exact physical candidate to compare with
// the independent scan of the staged files before exchange.
type mvccRedoWriter func(*wal.WAL) (*mvccWALRecoveryBoundary, error)

func (j *mvccWALJournal) replayWALStage(ctx context.Context, stage string, p mvccWALPreparation, identity *WALIdentity) (*mvccWALRecoveryBoundary, error) {
	committed, entries, err := readJournalWAL(ctx, j.dir, stage, "", j.current.Version)
	if err != nil {
		return nil, errors.Wrap(err, "verify copied WAL boundary")
	}
	observed := committed.boundary
	if observed != j.current.Boundary {
		return nil, errors.New("copied WAL prefix differs from the authenticated commit")
	}

	expected, write, err := j.rebuildWALUpdate(ctx, stage, p, committed, entries)
	if err != nil {
		return nil, err
	}
	if expected != p.After {
		return nil, errors.New("WAL preparation cannot reproduce its authenticated result")
	}
	w, _, _, err := openAndReadWAL(zap.NewNop(), stage, walpb.Snapshot{
		Term: proto.Uint64(observed.SnapshotTerm), Index: proto.Uint64(observed.SnapshotIndex),
	}, identity)
	if err != nil {
		return nil, err
	}
	observedWrite, err := write(w)
	if err == nil {
		err = w.Sync()
	}
	if err := errors.Join(err, w.Close()); err != nil {
		return nil, errors.Wrap(err, "sync rebuilt WAL")
	}
	return observedWrite, syncDir(stage)
}

func (j *mvccWALJournal) rebuildWALUpdate(ctx context.Context, stage string, p mvccWALPreparation,
	committed mvccWALCommittedHash, entries []*raftpb.Entry,
) (mvccWALRecoveryBoundary, mvccRedoWriter, error) {
	before := committed.boundary
	if len(p.Snapshot) != 0 {
		snapshot := new(raftpb.Snapshot)
		if len(p.State) != 0 || len(p.Entries) != 0 {
			return before, nil, errors.New("local WAL checkpoint cannot include a Raft log update")
		}
		if err := proto.Unmarshal(p.Snapshot, snapshot); err != nil {
			return before, nil, errors.WithStack(err)
		}
		expected, err := projectMVCCCheckpoint(ctx, j.dir, stage, before, entries, snapshot)
		return expected, func(w *wal.WAL) (*mvccWALRecoveryBoundary, error) {
			return nil, w.SaveSnapshot(raftSnapshotMarker(snapshot))
		}, err
	}
	state, update, err := p.decodeUpdate()
	if err != nil {
		return before, nil, err
	}
	expected, err := projectMVCCWALUpdate(ctx, committed, entries, state, update)
	if p.Version == mvccWALV2 {
		return expected, func(w *wal.WAL) (*mvccWALRecoveryBoundary, error) {
			writer, ok := any(w).(mvccWALV2Writer)
			if !ok {
				return nil, errors.New("cannot rebuild WAL v2 without the native writer")
			}
			boundary, _, err := committed.writeV2(writer, p, state, update, nil)
			return &boundary, err
		}, err
	}
	return expected, func(w *wal.WAL) (*mvccWALRecoveryBoundary, error) { return nil, w.Save(state, update) }, err
}

func copyMVCCWALPrefix(source, stage string, boundary mvccWALRecoveryBoundary) error {
	names, err := scanWALSegmentNames(source, true)
	if err != nil {
		return err
	}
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
		if err := copyMVCCWALSegment(filepath.Join(source, name), filepath.Join(stage, name), end); err != nil {
			return err
		}
	}
	return syncDir(stage)
}

func copyMVCCWALSegment(source, target string, end int64) (err error) {
	in, err := os.Open(source)
	if err != nil {
		return errors.WithStack(err)
	}
	defer func() { err = errors.Join(err, in.Close()) }()
	out, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_EXCL, walLockMode)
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
	return journal.startOwnedWAL(cfg)
}

func (journal *mvccWALJournal) startOwnedWAL(cfg OpenConfig) error {
	if err := journal.checkStartupVersion(); err != nil {
		return err
	}
	if err := journal.checkConvertedWALConfig(cfg); err != nil {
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
	if err := journal.recover(ctx, cfg.NativeIdentity); err != nil {
		return errors.Wrap(err, "recover authenticated WAL journal before replay")
	}
	if journal.experimentalV2 && journal.current.Version == 0 {
		return journal.transitionV2(ctx)
	}
	return nil
}

func (journal *mvccWALJournal) checkConvertedWALConfig(cfg OpenConfig) error {
	if journal.allowV2 && (cfg.RaftCipher != nil || cfg.RaftCutoverIndex != nil || cfg.NativeIdentity != nil) {
		var current mvccWALRecoveryReceipt
		if err := readMVCCWALJournalRecord(journal.dir, mvccWALCommitFile, &current); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if current.Version == mvccWALV2 {
			return errors.New("WAL journal v2 does not support protected or encrypted groups")
		}
	}
	return nil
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
	native, ok := nativeStorageFor(disk.Persist)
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
