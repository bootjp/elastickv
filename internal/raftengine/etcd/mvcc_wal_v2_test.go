package etcd

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

func TestMVCCWALV2RecordSeparation(t *testing.T) {
	j, storage := openMVCCWALTestJournal(t, t.TempDir())
	require.NoError(t, storage.Close())
	v1 := j.current
	raw, err := json.Marshal(v1)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "Version")
	require.NotContains(t, string(raw), "Previous")
	v2 := v1
	v2.Version = mvccWALV2
	v2.Sequence++
	v2.Previous = v1.Tag
	v2.Tag, err = v2.tag(j.certificate.key)
	require.NoError(t, err)
	require.NotEqual(t, v1.Tag, v2.Tag)
	j.current = v2
	p, err := j.nextPreparation()
	require.NoError(t, err)
	require.Equal(t, v2.Version, p.Version)
	p.Tag, err = j.tagPreparation(p)
	require.NoError(t, err)
	require.NoError(t, j.authenticatePrepared(p))
	p.Version = 0
	p.Tag, err = j.tagPreparation(p)
	require.NoError(t, err)
	require.Error(t, j.authenticatePrepared(p))
	v2.Version = 3
	_, err = v2.tag(j.certificate.key)
	require.Error(t, err)
}

func TestMVCCWALV2RestartRequiresPhysicalMatch(t *testing.T) {
	j, storage := openMVCCWALTestJournal(t, t.TempDir())
	require.NoError(t, storage.Close())
	legacy := j.current
	require.NoError(t, j.transitionV2(t.Context()))
	require.Equal(t, legacy.Sequence+1, j.current.Sequence)
	require.Equal(t, legacy.Tag, j.current.Previous)
	require.Equal(t, legacy.Boundary.logical(), j.current.Boundary.logical())
	require.NotEqual(t, legacy.Boundary.Physical, j.current.Boundary.Physical)
	reopened := mvccSnapshotCrashJournal(j.dir, legacy)
	require.NoError(t, reopened.recover(t.Context(), nil))
	require.Equal(t, j.current, reopened.current)
	damaged := j.current
	damaged.Boundary.Physical[0] ^= 1
	var err error
	damaged.Tag, err = damaged.tag(j.certificate.key)
	require.NoError(t, err)
	require.NoError(t, writeMVCCWALJournalRecord(j.dir, mvccWALCommitFile, damaged))
	require.Error(t, reopened.recover(t.Context(), nil))
	require.True(t, reopened.pending)
}

func openObservedJournal(t *testing.T) (*mvccWALJournal, *nativeRaftStorage) {
	t.Helper()
	if !mvccWALV2Supported() {
		t.Skip("requires the native WAL writer -overlay")
	}
	j, s := openMVCCWALTestJournal(t, t.TempDir())
	require.NoError(t, s.Close())
	j.experimentalV2 = true
	require.NoError(t, j.transitionV2(t.Context()))
	return j, openMVCCWALTestStorage(t, j)
}

func TestMVCCWALV2SaveAndCheckpoint(t *testing.T) {
	j, s := openObservedJournal(t)
	n := 0
	j.observeReadback = func(float64) { n++ }
	b := j.current.Boundary
	i := b.Commit + 1
	e := testMVCCWALEntry(i, b.Term, "committed")
	require.NoError(t, s.Save(nil, []*raftpb.Entry{e, testMVCCWALEntry(i+1, b.Term, "old")}))
	require.Error(t, authorizeMVCCApply(s, b.Commit, []*raftpb.Entry{e}))
	hs := &raftpb.HardState{Term: proto.Uint64(b.Term + 1), Commit: proto.Uint64(i)}
	require.NoError(t, s.Save(hs, nil))
	require.NoError(t, authorizeMVCCApply(s, b.Commit, []*raftpb.Entry{e}))
	require.NoError(t, s.Save(nil, []*raftpb.Entry{testMVCCWALEntry(i+1, b.Term+1, "new")}))
	require.Zero(t, n)
	require.NoError(t, j.loadCurrentWAL(t.Context()))
	require.NoError(t, s.SaveSnap(&raftpb.Snapshot{Metadata: &raftpb.SnapshotMetadata{Index: proto.Uint64(i), Term: proto.Uint64(b.Term), ConfState: &raftpb.ConfState{Voters: []uint64{1}}}, Data: []byte("checkpoint")}))
	require.Equal(t, 1, n)
	j.verifyEverySave = true
	require.NoError(t, s.Save(nil, []*raftpb.Entry{testMVCCWALEntry(i+2, b.Term+1, "checked")}))
	require.Equal(t, 2, n)
	require.NoError(t, s.Close())
	reopened := mvccSnapshotCrashJournal(j.dir, j.certificate.receipt)
	require.NoError(t, reopened.recover(t.Context(), nil))
	require.Equal(t, j.current, reopened.current)
	require.Len(t, reopened.log, 2)
	require.Equal(t, "new", string(reopened.log[0].GetData()))
}

func TestMVCCWALV2RouteRetentionAcrossCut(t *testing.T) {
	j, s := openObservedJournal(t)
	original := wal.SegmentSizeBytes
	t.Cleanup(func() { wal.SegmentSizeBytes = original })
	b := j.current.Boundary
	f := newMVCCPromotionTestFixture(t)
	s.verifiedRouteState = &walVerifiedRouteState{auth: f.auth[1]}
	routes := []walVerifiedRoute{{Node: 2, Term: b.Term + 1, Address: "127.0.0.1:7002"}}
	hs := &raftpb.HardState{Term: proto.Uint64(b.Term + 1), Commit: proto.Uint64(b.Commit)}
	require.NoError(t, s.saveWithVerifiedRoutes(hs, nil, routes))
	wal.SegmentSizeBytes = j.current.Boundary.LastRecordEnd
	require.NoError(t, s.Save(nil, []*raftpb.Entry{testMVCCWALEntry(b.Last+1, b.Term+1, "cut")}))
	wal.SegmentSizeBytes = original
	require.NotEqual(t, b.LastSegment, j.current.Boundary.LastSegment)
	require.NoError(t, s.Close())
	require.NoError(t, j.recover(t.Context(), nil))
	cache := &walVerifiedRouteState{auth: f.auth[1]}
	require.NoError(t, cache.recover(j.committed.v2Cursor.hardState()))
	require.Equal(t, routes, cache.routes)
	s = openMVCCWALTestStorage(t, j)
	s.verifiedRouteState = cache
	require.NoError(t, s.saveWithVerifiedRoutes(nil, nil, []walVerifiedRoute{}))
	require.NoError(t, s.Close())
	require.NoError(t, j.recover(t.Context(), nil))
	require.NoError(t, cache.recover(j.committed.v2Cursor.hardState()))
	require.Empty(t, cache.routes)
}
