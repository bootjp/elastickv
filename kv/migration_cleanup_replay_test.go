package kv

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/hex"
	"io"
	"strings"
	"testing"

	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

// Snapshot images and committed command bytes from b6607a179.
const (
	physicalCleanupMemoryBase = "H4sIAAAAAAAA/3L1Dgvx8HE2ZIACV+8w3zBnZyNGBgaGwoTyCG6YBBSoQ2nFkoq8mtzUksSa3Mz0osSSzPy8+OT8vLTM9FIoLzMvJbWCEaocRsMBB4wBgZwwBXkwBheUhkNmKJ2fkwJTkw9joLuSgYWBgYGBgYGhJDEzBzAAYfJPjOMAAAA="
	physicalCleanupBase       = "H4sIAAAAAAAA/3L1Dgvx8HE2ZIACV++wACcnH0NuKF8fSiuWVOTV5KaWJNbkZqYXJZZk5ufFJ+fnpWWml0J5mXkpqRX/IeCfIFQbOuQUhjLiQWbFJxYU5GSmpkD0ckClYFaLQGmI0pzE4pL45Pzc3MyS+JJidLWcUDoP6oCvPFABOMzPSYEpyocq+sILFYDDksTMHMAAty+gYxIBAAA="
	physicalCleanupPaged      = "H4sIAAAAAAAA/3L1Dgvx8HE2ZIACV++wACcnH0NuKF8fSiuWVOTV5KaWJNbkZqYXJZZk5ufFJ+fnpWWml0J5mXkpqRX/IeCfIFQbOuQUhjLiQWbFJxYU5GSmpkD0ckCleKC0CJSGKM1JLC6JT87Pzc0siS8phqmFOZMTSudDHfCFFyoAhyWJmTmAAQAKJLRm7QAAAA=="
)

// Compare a replay from the predecessor's pre-page cut with its post-page snapshot.
func TestPhysicalCleanupPredecessorReplay(t *testing.T) {
	for _, disk := range []bool{false, true} {
		for _, suffix := range []string{"", "b00101"} {
			f := restoreOldCleanupFixture(t, physicalCleanupMemoryBase, 11, disk)
			oracle := restoreOldCleanupFixture(t, physicalCleanupPaged, 12, true)
			frame, err := hex.DecodeString("0d080c10011a016d22017a301438015001880109900101" + suffix)
			require.NoError(t, err)
			f.SetApplyIndex(12)
			result := f.Apply(frame)
			page, ok := result.(store.CleanupVersionsResult)
			require.Truef(t, ok, "%v", result)
			require.EqualValues(t, 1, page.DeletedRows)
			require.EqualValues(t, 28, page.DeletedBytes)
			require.Equal(t, []byte{1, 'n', 10, 0}, page.NextCursor)
			require.False(t, page.Done)
			require.Empty(t, page.RetirementID)
			for _, key := range []string{"n", "o"} {
				want, werr := oracle.store.GetAt(t.Context(), []byte(key), 20)
				got, err := f.store.GetAt(t.Context(), []byte(key), 20)
				if werr != nil {
					require.ErrorIs(t, err, store.ErrKeyNotFound)
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, want, got)
			}
			reader, ok := f.store.(store.RaftControlMetadataReader)
			require.True(t, ok)
			_, err = reader.ReadRaftControlMetadata(t.Context(), []byte("version-retirement/v1"))
			require.ErrorIs(t, err, store.ErrKeyNotFound)
			if disk {
				requireCASProgress(t, f, 12)
			}
		}
	}
}
func restoreOldCleanupFixture(t *testing.T, image string, index uint64, disk bool) *kvFSM {
	t.Helper()
	var st store.MVCCStore
	if disk {
		var err error
		st, err = store.NewPebbleStore(t.TempDir())
		require.NoError(t, err)
	} else {
		st = store.NewMVCCStore()
	}
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	f := newKVFSMWithHLC(st, NewHLC(), WithRouteHistory(nil, 1))
	bindCASTestGroup(f)
	require.NoError(t, f.RestoreWithRaftSnapshotCommitAt(bytes.NewReader(oldCleanupFixtureBytes(t, image)), index, nil))
	require.NoError(t, f.VersionRetirementReady())
	return f
}

func oldCleanupFixtureBytes(t *testing.T, image string) []byte {
	t.Helper()
	reader, err := gzip.NewReader(base64.NewDecoder(base64.StdEncoding, strings.NewReader(image)))
	require.NoError(t, err)
	raw, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	return raw
}

func TestPhysicalCleanupIsolatedStartupReplay(t *testing.T) {
	f := restoreOldCleanupFixture(t, physicalCleanupBase, 11, true)
	live := f.store
	f.mvccStartupVerifier = func(context.Context, store.MVCCActivation, uint64) ([32]byte, error) {
		t.Fatal("pre-activation page reached activation verification")
		return [32]byte{}, nil
	}
	closeReplay, err := f.BeginMVCCStartupReplay(raftengine.NewAppliedEntryIdentity(13, 1, 0, []byte("later activation")))
	require.NoError(t, err)
	defer func() { require.NoError(t, closeReplay()) }()
	frame, err := hex.DecodeString("0d080c10011a016d22017a301438015001880109900101")
	require.NoError(t, err)
	f.SetApplyEntryIdentity(raftengine.NewAppliedEntryIdentity(12, 1, 0, frame))
	got := f.Apply(frame)
	page, ok := got.(store.CleanupVersionsResult)
	require.Truef(t, ok, "%v", got)
	require.EqualValues(t, 1, page.DeletedRows)
	requireCASProgress(t, f, 12)
	_, err = f.store.GetAt(t.Context(), []byte("n"), 20)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
	value, err := live.GetAt(t.Context(), []byte("n"), 20)
	require.NoError(t, err)
	require.Equal(t, []byte("old"), value)
}

func TestPhysicalCleanupSealedAndActive(t *testing.T) {
	frame, err := MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{JobId: 12,
		Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS, RangeStart: []byte("m"), RangeEnd: []byte("z"),
		KeyFamily: 1, MaxVersions: 1, MaxCommitTs: 20})
	require.NoError(t, err)
	for _, sealed := range []bool{false, true} {
		f, st := onlineRegressionFSM(t, sealed)
		require.NoError(t, st.PutAt(t.Context(), []byte("n"), []byte("old"), 10, 0))
		f.SetApplyIndex(12)
		got := f.Apply(frame)
		session, err := store.ReadOnlineMigrationSession(t.Context(), st, 9)
		require.NoError(t, err)
		if sealed {
			requireCASRejection(t, got, store.ErrOnlineMigrationSealed)
			require.Empty(t, session.Invalid)
		} else {
			require.IsType(t, store.CleanupVersionsResult{}, got)
			require.NotEmpty(t, session.Invalid)
		}
	}
	f := restoreOldCleanupFixture(t, physicalCleanupBase, 11, true)
	applier, ok := f.store.(store.RaftEntryApplier)
	require.True(t, ok)
	marker, ok := f.store.(store.MVCCActivationStore)
	require.True(t, ok)
	require.NoError(t, applier.ApplyRaftEntry(t.Context(), 12, func(ctx context.Context) error {
		return marker.StageMVCCActivation(ctx, store.MVCCActivation{Group: 1, Lineage: [16]byte{1}, Index: 12, Term: 1, ConfigurationIndex: 9, EntryDigest: [32]byte{1}})
	}))
	f.SetApplyIndex(13)
	requireCASRejection(t, f.Apply(frame), store.ErrLogicalHistoryCommandRequired)
}
