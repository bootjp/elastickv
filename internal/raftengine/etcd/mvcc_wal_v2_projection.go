package etcd

import (
	"context"

	"github.com/cockroachdb/errors"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// mvccWALV2Projection owns the frozen writer inputs and the speculative
// continuation. The storage lock protects both projection and installation.
type mvccWALV2Projection struct {
	preparation mvccWALPreparation
	state       *raftpb.HardState
	entries     []*raftpb.Entry
	retained    []*raftpb.Entry
	replaceAt   int
	committed   mvccWALCommittedHash
}

func (j *mvccWALJournal) projectV2(ctx context.Context, state *raftpb.HardState, entries []*raftpb.Entry) (*mvccWALV2Projection, error) {
	if err := ctx.Err(); err != nil {
		return nil, errors.WithStack(err)
	}
	p, err := j.nextPreparation()
	if err != nil {
		return nil, err
	}
	previous := j.committed
	before := j.current.Boundary
	if !j.hasLogicalContinuation(before) {
		return nil, errors.New("missing logical continuation for the authenticated WAL boundary")
	}
	v := &mvccWALV2Projection{preparation: p, replaceAt: len(j.log)}
	if err := v.freezeUpdate(state, entries); err != nil {
		return nil, err
	}

	after := before.logical()
	if err := after.projectHardState(v.state); err != nil {
		return nil, err
	}
	committedLength := before.Commit - before.SnapshotIndex
	tail, err := overlayUncommittedWALEntries(before.Commit, j.log[committedLength:], v.retained)
	if err != nil {
		return nil, err
	}
	if len(v.retained) != 0 {
		v.replaceAt = len(j.log[:committedLength]) + len(tail) - len(v.retained)
	}
	v.committed, err = after.hashEntrySuffix(ctx, previous, tail)
	if err != nil {
		return nil, err
	}
	v.preparation.After = after
	return v, nil
}

func (j *mvccWALJournal) hasLogicalContinuation(b mvccWALRecoveryBoundary) bool {
	return j.committed.digest != nil && j.committed.boundary == b && b.Commit >= b.SnapshotIndex &&
		b.Commit <= b.Last && b.Last-b.SnapshotIndex == uint64(len(j.log))
}

func (v *mvccWALV2Projection) freezeUpdate(state *raftpb.HardState, entries []*raftpb.Entry) error {
	marshal := proto.MarshalOptions{Deterministic: true}
	v.state = proto.CloneOf(state)
	if !raftHardStateEmpty(v.state) {
		body, err := marshal.Marshal(v.state)
		if err != nil {
			return errors.WithStack(err)
		}
		v.preparation.State = body
	}
	v.entries = make([]*raftpb.Entry, len(entries))
	v.retained = make([]*raftpb.Entry, len(entries))
	v.preparation.Entries = make([][]byte, len(entries))
	for i, entry := range entries {
		if entry == nil {
			return errors.New("nil entry in WAL update")
		}
		if _, err := baselineEntryKind(entry); err != nil {
			return err
		}
		// Only the apply view outlives this save. Give it independent
		// ownership from both the caller and the writer's working messages.
		v.retained[i] = proto.CloneOf(entry)
		v.entries[i] = proto.CloneOf(v.retained[i])
		body, err := marshal.Marshal(v.retained[i])
		if err != nil {
			return errors.WithStack(err)
		}
		v.preparation.Entries[i] = body
	}
	return nil
}

// install runs after durable commit and preparation removal. The storage lock
// gives the journal exclusive ownership of the entry slice, so appends reuse
// capacity and overwrite only the replaced uncommitted suffix.
func (v *mvccWALV2Projection) install(j *mvccWALJournal, boundary mvccWALRecoveryBoundary) {
	if len(v.retained) != 0 {
		old := j.log
		j.log = append(j.log[:v.replaceAt], v.retained...)
		if len(j.log) < len(old) {
			clear(old[len(j.log):])
		}
	}
	j.committed = v.committed
	j.committed.boundary = boundary
}
