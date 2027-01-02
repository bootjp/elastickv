package etcd

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	raftpb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestMVCCWALV2ProjectionMatchesIndependentRead(t *testing.T) {
	j, storage := openMVCCWALTestJournal(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, storage.Close()) })
	before := j.current.Boundary
	first := before.Commit + 1
	unknown := protowire.AppendBytes(protowire.AppendTag(nil, 100, protowire.BytesType), []byte("retained extension"))
	prefix := append([]*raftpb.Entry(nil), j.log...)

	for _, step := range []struct {
		name    string
		term    uint64
		commit  uint64
		entries []*raftpb.Entry
	}{
		{"append uncommitted", before.Term + 1, before.Commit, []*raftpb.Entry{
			testMVCCWALEntry(first, before.Term+1, "old"),
			testMVCCWALEntry(first+1, before.Term+1, "truncated"),
		}},
		{"replace and truncate", before.Term + 2, before.Commit, []*raftpb.Entry{
			testMVCCWALEntry(first, before.Term+2, "replacement"),
		}},
		{"promote without entries", before.Term + 2, first, nil},
		{"append committed", before.Term + 2, first + 1, []*raftpb.Entry{
			testMVCCWALEntry(first+1, before.Term+2, "appended"),
		}},
	} {
		t.Run(step.name, func(t *testing.T) {
			state := &raftpb.HardState{Term: proto.Uint64(step.term), Vote: proto.Uint64(0), Commit: proto.Uint64(step.commit)}
			state.ProtoReflect().SetUnknown(append([]byte(nil), unknown...))
			for _, entry := range step.entries {
				entry.ProtoReflect().SetUnknown(append([]byte(nil), unknown...))
			}
			old := j.log
			unchanged := j.current
			projected, err := j.projectV2(t.Context(), state, step.entries)
			require.NoError(t, err)
			require.Equal(t, unchanged, j.current)
			require.Equal(t, unchanged.Boundary, j.committed.boundary)
			require.Equal(t, unchanged.Boundary.Committed[:], j.committed.digest.Sum(nil))
			wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(state)
			require.NoError(t, err)
			require.Equal(t, wire, projected.preparation.State)
			*state.Term = 0
			clear(state.ProtoReflect().GetUnknown())
			for i, entry := range step.entries {
				wire, err := proto.MarshalOptions{Deterministic: true}.Marshal(entry)
				require.NoError(t, err)
				require.Equal(t, wire, projected.preparation.Entries[i])
				clear(entry.GetData())
				clear(entry.ProtoReflect().GetUnknown())
			}

			require.NoError(t, storage.Storage.Save(projected.state, projected.entries))
			require.NoError(t, storage.Storage.Sync())
			observed, retained, err := readMVCCWALRecoveryBoundary(t.Context(), j.dir)
			require.NoError(t, err)
			require.Equal(t, observed.logical(), projected.preparation.After)
			projected.install(j, observed)
			require.Equal(t, unchanged, j.current)
			j.current.Boundary = observed
			require.Equal(t, observed, j.committed.boundary)
			require.Equal(t, observed.Committed[:], j.committed.digest.Sum(nil))
			require.Len(t, j.log, len(retained))
			for _, entry := range projected.entries {
				clear(entry.GetData())
				clear(entry.ProtoReflect().GetUnknown())
			}
			for i, entry := range retained {
				require.True(t, proto.Equal(entry, j.log[i]), "entry %d", entry.GetIndex())
			}
			for i, entry := range prefix {
				require.Same(t, entry, j.log[i])
			}
			if len(j.log) < len(old) {
				require.Nil(t, old[len(j.log)], "truncated tail still holds a reference")
			}
		})
	}
}

func TestMVCCWALV2ProjectionRejectsInvalidUpdateWithoutChangingJournal(t *testing.T) {
	j, storage := openMVCCWALTestJournal(t, t.TempDir())
	t.Cleanup(func() { require.NoError(t, storage.Close()) })
	before := j.current
	b := before.Boundary
	original := append([]*raftpb.Entry(nil), j.log...)
	for _, step := range []struct {
		name    string
		state   *raftpb.HardState
		entries []*raftpb.Entry
		err     string
	}{
		{"unknown kind", nil, []*raftpb.Entry{{Index: proto.Uint64(b.Commit + 1), Term: proto.Uint64(b.Term), Type: raftpb.EntryType(99).Enum()}}, "unknown entry type"},
		{"committed overwrite", nil, []*raftpb.Entry{testMVCCWALEntry(b.Commit, b.Term, "")}, "replaces the committed prefix"},
		{"gap", nil, []*raftpb.Entry{testMVCCWALEntry(b.Last+2, b.Term, "")}, "introduces a gap"},
		{"term ahead of HardState", nil, []*raftpb.Entry{testMVCCWALEntry(b.Last+1, b.Term+1, "")}, "invalid entry order"},
		{"commit beyond tail", &raftpb.HardState{Term: proto.Uint64(b.Term + 1), Commit: proto.Uint64(b.Last + 1)}, nil, "commit is outside"},
		{"commit regression", &raftpb.HardState{Term: proto.Uint64(b.Term + 1), Commit: proto.Uint64(b.Commit - 1)}, nil, "regresses HardState"},
	} {
		t.Run(step.name, func(t *testing.T) {
			result, err := j.projectV2(t.Context(), step.state, step.entries)
			require.ErrorContains(t, err, step.err)
			require.Nil(t, result)
			require.Equal(t, before, j.current)
			require.Equal(t, b, j.committed.boundary)
			require.Equal(t, b.Committed[:], j.committed.digest.Sum(nil))
			require.Equal(t, original, j.log)
		})
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := j.projectV2(ctx, nil, nil)
	require.ErrorIs(t, err, context.Canceled)
}
