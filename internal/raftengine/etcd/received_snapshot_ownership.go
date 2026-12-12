package etcd

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"

	"github.com/cockroachdb/errors"
	"go.etcd.io/raft/v3/raftpb"
)

// Exactly one producer writes published and token, before handing the lease
// to the Raft owner over its channel. Bulk floors only inspect map membership.
type receivedSnapshotLease struct {
	index     uint64
	token     string
	published bool
}

type snapshotReceive struct {
	placement, fsmSnapDir string
	prepare               func(uint64) error
	protect               func(uint64) bool
	unprotect             func(uint64)
	preflight             func(context.Context, raftpb.Message) error
	engine                *Engine
	lease                 *receivedSnapshotLease
}

type receivedSnapshotContextKey struct{}

func validReceivedSnapshotMetadata(m *raftpb.Message) bool {
	return m.GetType() == raftpb.MsgSnap && m.GetSnapshot().GetMetadata().GetIndex() != 0
}

func snapshotReceiveFromContext(ctx context.Context, msg raftpb.Message) *snapshotReceive {
	if msg.GetType() != raftpb.MsgSnap {
		return nil
	}
	r, _ := ctx.Value(receivedSnapshotContextKey{}).(*snapshotReceive)
	return r
}

func (r *snapshotReceive) acquire(metadata raftpb.Message) error {
	index := metadata.GetSnapshot().GetMetadata().GetIndex()
	if r.engine == nil || index == 0 {
		return nil
	}
	e := r.engine
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	if !e.canProtectReceivedFSMSnapshotLocked(index) {
		return errors.WithStack(errReceivedFSMSnapshotStale)
	}
	if err := e.prepareReceivedLeaseLocked(index); err != nil {
		return err
	}
	r.lease = e.newReceivedLeaseLocked(index)
	if r.lease == nil {
		return errors.WithStack(errReceivedFSMSnapshotStale)
	}
	r.protect, r.unprotect = nil, nil
	return nil
}

func (e *Engine) prepareReceivedLeaseLocked(index uint64) error {
	path := fsmSnapPath(e.fsmSnapDir, index)
	existing, err := os.Lstat(path)
	if err != nil && !os.IsNotExist(err) {
		return errors.WithStack(err)
	}
	if existing != nil && !existing.Mode().IsRegular() {
		return errors.Wrap(os.ErrExist, path)
	}
	unreferenced, err := e.receivedPathUnreferencedLocked(index)
	if err != nil {
		return err
	}
	if !unreferenced {
		return errors.Wrap(os.ErrExist, path)
	}
	snapDir := filepath.Join(e.dataDir, snapDirName)
	if err := prepareFSMSnapshotWriteProtected(snapDir, e.fsmSnapDir, index, e.protectedReceivedFSMSnapshotIndexesLocked()); err != nil {
		return err
	}
	if existing == nil {
		return nil
	}
	return errors.WithStack(os.Remove(path))
}

func (e *Engine) newReceivedLeaseLocked(index uint64) *receivedSnapshotLease {
	if !e.protectReceivedFSMSnapshotLocked(index) {
		return nil
	}
	if e.receivedLeases == nil {
		e.receivedLeases = make(map[uint64]*receivedSnapshotLease)
	}
	lease := &receivedSnapshotLease{index: index}
	e.receivedLeases[index] = lease
	return lease
}

func (l *receivedSnapshotLease) matches(s *raftpb.Snapshot) bool {
	if l == nil || s.GetMetadata().GetIndex() != l.index || string(s.GetData()) != l.token {
		return false
	}
	token, err := decodeSnapshotToken(s.GetData())
	return err == nil && token.Index == l.index
}

func (r *snapshotReceive) discard() {
	r.engine.finishReceivedLease(r.lease, false)
}

func (e *Engine) finishReceivedLease(l *receivedSnapshotLease, keepFile bool) {
	if l == nil {
		return
	}
	e.snapshotMu.Lock()
	defer e.snapshotMu.Unlock()
	e.finishReceivedLeaseLocked(l, keepFile)
}

func (e *Engine) finishReceivedLeaseLocked(l *receivedSnapshotLease, keepFile bool) {
	if e.receivedLeases[l.index] != l {
		return
	}
	if l.published && !keepFile {
		e.removeUnreferencedReceivedPathLocked(l.index)
	}
	delete(e.receivedLeases, l.index)
	e.unprotectReceivedFSMSnapshotLocked(l.index)
}

func (e *Engine) removeUnreferencedReceivedPathLocked(index uint64) {
	unreferenced, err := e.receivedPathUnreferencedLocked(index)
	if err != nil {
		slog.Warn("retaining received FSM snapshot after reference check failed", "index", index, "error", err)
		return
	}
	if unreferenced {
		removeWithWarn(fsmSnapPath(e.fsmSnapDir, index), "discarded received fsm snapshot")
	}
}

func (e *Engine) finishSnapshotReadyLocked(snapshot *raftpb.Snapshot) {
	if l := e.steppedLease; l != nil {
		e.finishReceivedLeaseLocked(l, l.matches(snapshot))
		e.steppedLease = nil
	}
	e.releaseProtectedReceivedFSMSnapshotsUpToLocked(snapshotIndex(snapshot))
}
