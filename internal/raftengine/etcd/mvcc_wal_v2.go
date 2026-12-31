package etcd

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"time"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/cockroachdb/errors"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
)

// readJournalWAL always takes the independent full-decode path. The v2
// scanner also checks the v1 physical digest over the same frames. This
// prevents a different scan from supplying a cursor for the decoded log.
func readJournalWAL(ctx context.Context, dir, walDir, first string, version uint8) (mvccWALCommittedHash, []*raftpb.Entry, error) {
	observed, entries, err := readMVCCWALWithHash(ctx, dir, walDir, first)
	if err != nil || version == 0 {
		return observed, entries, err
	}
	if version != mvccWALV2 {
		return mvccWALCommittedHash{}, nil, errors.New("unknown WAL journal version")
	}
	cursor, err := scanMVCCWALV2(ctx, walDir, observed.boundary)
	if err != nil {
		return mvccWALCommittedHash{}, nil, err
	}
	observed.boundary.Physical, err = cursor.physical()
	if err != nil {
		return mvccWALCommittedHash{}, nil, err
	}
	observed.v2Cursor = cursor
	observed.decoded = nil
	return observed, entries, nil
}

func readJournalBoundary(ctx context.Context, dir, walDir string, version uint8) (mvccWALRecoveryBoundary, error) {
	verified, _, err := readJournalWAL(ctx, dir, walDir, "", version)
	return verified.boundary, err
}

// transitionV2 is called only on a just-recovered journal under exclusive
// directory ownership, with no open writer. The certificate remains the
// original independently provisioned v1 origin. No WAL byte is changed.
func (j *mvccWALJournal) transitionV2(ctx context.Context) error {
	old := j.current
	if j.pending || old.Version != 0 || old.Sequence == math.MaxUint64 {
		return errors.New("WAL transition requires a settled legacy receipt")
	}
	j.pending = true
	return j.publishTransitionV2(ctx, old)
}

func (j *mvccWALJournal) publishTransitionV2(ctx context.Context, old mvccWALRecoveryReceipt) error {
	if _, err := atomicdir.Lstat(filepath.Join(j.dir, mvccWALPrepareFile)); !os.IsNotExist(errors.UnwrapAll(err)) {
		return errors.New("WAL transition cannot adopt an unresolved preparation")
	}
	var disk mvccWALRecoveryReceipt
	if err := readMVCCWALJournalRecord(j.dir, mvccWALCommitFile, &disk); err != nil {
		return err
	}
	if disk != old {
		return errors.New("WAL receipt changed during transition")
	}
	if err := j.loadCurrentWAL(ctx); err != nil {
		return err
	}
	cursor, err := scanMVCCWALV2(ctx, filepath.Join(j.dir, walDirName), old.Boundary)
	if err != nil {
		return err
	}
	next := old
	next.Version = mvccWALV2
	next.Sequence++
	next.Previous = old.Tag
	next.PreparedTag = [32]byte{}
	next.Boundary.Physical, err = cursor.physical()
	if err != nil {
		return err
	}
	next.Tag, err = next.tag(j.certificate.key)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return errors.WithStack(err)
	}
	if err := writeMVCCWALJournalRecord(j.dir, mvccWALCommitFile, next); err != nil {
		return err
	}
	j.current = next
	j.committed.boundary = next.Boundary
	j.committed.v2Cursor = cursor
	j.committed.decoded = nil
	j.pending = false
	return nil
}

// The opt-in overlay adds this interface to the pinned etcd WAL. Ordinary
// builds never infer writer output from the requested protobuf messages.
type mvccWALV2Writer interface {
	Sync() error
	SaveObservedFrom(*raftpb.HardState, []*raftpb.Entry, *raftpb.HardState, uint64, func(string, int64, int64, []byte, []byte) error) error
}

func mvccWALV2Supported() bool {
	_, ok := any((*wal.WAL)(nil)).(mvccWALV2Writer)
	return ok
}

// saveV2 runs under nativeRaftStorage.mu. A successful observer callback
// only advances a private candidate. Even a late sync or cleanup error
// leaves the prior apply view fenced until independent recovery.
func (j *mvccWALJournal) saveV2(state *raftpb.HardState, entries []*raftpb.Entry, writer mvccWALV2Writer) error {
	cursor := j.committed.v2Cursor
	if j.pending || j.current.Version != mvccWALV2 || cursor == nil {
		return errors.New("missing settled WAL v2 continuation")
	}
	if raftHardStateEmpty(state) && len(entries) == 0 {
		return nil
	}
	j.pending = true
	ctx := context.Background()
	v, err := j.projectV2(ctx, state, entries)
	if err != nil {
		return err
	}
	return j.persistV2(ctx, v, writer)
}

func (j *mvccWALJournal) persistV2(ctx context.Context, v *mvccWALV2Projection, writer mvccWALV2Writer) error {
	p := v.preparation
	var err error
	p.Tag, err = j.tagPreparation(p)
	if err != nil {
		return err
	}
	if err := writeMVCCWALJournalRecord(j.dir, mvccWALPrepareFile, p); err != nil {
		return err
	}
	boundary, next, err := j.committed.writeV2(writer, p, v.state, v.entries, j.inspection)
	if err != nil {
		return err
	}
	// Preserve the caller's explicit sync. Removing redundant syncs is a
	// separate experiment from removing readback.
	if err := writer.Sync(); err != nil {
		return errors.WithStack(err)
	}
	if err := syncDir(filepath.Join(j.dir, walDirName)); err != nil {
		return err
	}
	if j.verifyEverySave {
		if err := j.compareV2(ctx, boundary); err != nil {
			return err
		}
	}
	if err := j.inspection.failure(); err != nil {
		return err
	}
	if err := j.publishReceipt(p, boundary); err != nil {
		return err
	}
	v.install(j, boundary)
	j.committed.v2Cursor = next
	j.pending = false
	return nil
}

func (j *mvccWALJournal) compareV2(ctx context.Context, expected mvccWALRecoveryBoundary) error {
	started := time.Now()
	walDir := filepath.Join(j.dir, walDirName)
	err := compareWALV2Boundary(expected, func() (mvccWALRecoveryBoundary, error) {
		observed, _, err := readJournalWAL(ctx, j.dir, walDir, expected.FirstSegment, mvccWALV2)
		return observed.boundary, err
	})
	if j.observeReadback != nil {
		j.observeReadback(time.Since(started).Seconds())
	}
	return err
}

func compareWALV2Boundary(expected mvccWALRecoveryBoundary, read func() (mvccWALRecoveryBoundary, error)) error {
	observed, err := read()
	var missing *os.PathError
	if errors.Is(err, os.ErrNotExist) && errors.As(err, &missing) && filepath.Ext(missing.Path) == ".snap" {
		// Retention may unlink an old snapshot after enumeration. Restart
		// the independent read once, still requiring the entire selected base.
		observed, err = read()
	}
	if err != nil {
		return err
	}
	if observed != expected {
		return errors.New("WAL v2 writer and independent readback disagree")
	}
	return nil
}

// Check the canonical version before even an interrupted introduction,
// generation exchange or redo can modify a disabled replica.
func (j *mvccWALJournal) checkStartupVersion() error {
	if j.experimentalV2 && !mvccWALV2Supported() {
		return errors.New("native WAL observer unavailable")
	}
	var disk mvccWALRecoveryReceipt
	err := readMVCCWALJournalRecord(j.dir, mvccWALCommitFile, &disk)
	if os.IsNotExist(errors.UnwrapAll(err)) {
		return nil
	} // introduction or missing commit handled by recovery
	if err != nil {
		return errors.Wrap(err, "read authenticated WAL commit")
	}
	if disk.Version != 0 && (disk.Version != mvccWALV2 || !j.canWriteV2()) {
		return errors.New("WAL receipt requires an explicitly supported version")
	}
	return nil
}

func (j *mvccWALJournal) canWriteV2() bool {
	return (j.allowV2 || j.experimentalV2) && mvccWALV2Supported()
}

func (c mvccWALCommittedHash) writeV2(writer mvccWALV2Writer, p mvccWALPreparation, state *raftpb.HardState, entries []*raftpb.Entry, inspection *walV2Scrubber) (mvccWALRecoveryBoundary, *mvccWALV2Cursor, error) {
	cursor := c.v2Cursor
	if cursor == nil {
		return mvccWALRecoveryBoundary{}, nil, errors.New("missing observed WAL predecessor")
	}
	observer, err := cursor.observeSave(c.boundary, p)
	if err != nil {
		return mvccWALRecoveryBoundary{}, nil, err
	}
	observer.inspection = inspection
	if err := writer.SaveObservedFrom(state, entries, cursor.hardState(), c.boundary.Last, observer.observe); err != nil {
		return mvccWALRecoveryBoundary{}, nil, errors.WithStack(err)
	}
	return observer.finish()
}

// EnableConvertedWAL configures a server-owned provision to accept an
// explicitly converted receipt. V1 and fresh introductions keep writing v1.
func (r *MVCCRecovery) EnableConvertedWAL(verifyEverySave, unsupportedScope bool) error {
	j := r.journal
	j.allowV2, j.verifyEverySave = true, verifyEverySave
	if err := j.checkStartupVersion(); err != nil {
		return err
	}
	var current mvccWALRecoveryReceipt
	err := readMVCCWALJournalRecord(j.dir, mvccWALCommitFile, &current)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil || current.Version != mvccWALV2 {
		return err
	}
	if unsupportedScope || j.introduction.provision.Introduced == ([32]byte{}) ||
		j.certificate.receipt.Protected != (WALIdentity{}) || j.certificate.receipt.Enrollment.Peer != 0 {
		return errors.New("WAL journal v2 requires an unencrypted group with completed independent provision")
	}
	return nil
}
