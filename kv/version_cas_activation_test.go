package kv

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestVersionCASCannotInvalidateOnlineMigration(t *testing.T) {
	for _, sealed := range []bool{false, true} {
		f, st := onlineRegressionFSM(t, sealed)
		bindCASTestGroup(f)
		before, err := store.ReadOnlineMigrationSession(t.Context(), st, 9)
		require.NoError(t, err)
		f.SetApplyIndex(12)
		requireCASRejection(t, f.Apply(EncodeMigrationVersionIdentityActivation()), ErrVersionCASUnavailable)
		after, err := store.ReadOnlineMigrationSession(t.Context(), st, 9)
		require.NoError(t, err)
		require.Equal(t, before, after)
		active, err := MigrationVersionIdentityEnabled(t.Context(), st)
		require.NoError(t, err)
		require.False(t, active)
	}
}

func TestVersionCASApplyRejectsMigrationGuardAfterAdmission(t *testing.T) {
	t.Parallel()
	f, st := newCommitTSFenceFSM(t)
	enableCASApplyForTest(t, f)
	ctx := t.Context()
	key := []byte("key")
	require.NoError(t, st.PutAt(ctx, key, []byte("source"), 10, 0))
	request := casApplyRequest(30, 40, 10, string(key), "wrong")
	require.NoError(t, CheckMigrationRequest(ctx, st, 1, request))
	writer, ok := st.(store.MigrationTargetReadinessRaftWriter)
	require.True(t, ok)
	require.NoError(t, writer.ApplyTargetStagedReadinessAt(ctx,
		store.TargetStagedReadinessState{JobID: 7, MigrationJobID: 7, Armed: true,
			SourceWriteFence: true, RetentionPinTS: 1, RouteStart: key, MinWriteTSExclusive: 20, ExpectedCutoverVersion: 2}, 2))
	require.ErrorIs(t, CheckMigrationRequest(ctx, st, 1, request), ErrVersionCASUnavailable)
	requireCASRejection(t, applyCASFrame(t, f, 3, request), ErrRouteWriteFenced)
	requireCASProgress(t, f, 3)
	value, err := st.GetAt(ctx, key, 50)
	require.NoError(t, err)
	require.Equal(t, []byte("source"), value)
}

func TestMigrationVersionIdentitySurvivesSnapshot(t *testing.T) {
	t.Parallel()
	src, backing := newCommitTSFenceFSM(t)
	enableCASApplyForTest(t, src)
	ctx := t.Context()
	require.NoError(t, backing.PutAt(ctx, []byte("key"), []byte("before"), 10, 0))
	snapshot, err := backing.Snapshot()
	require.NoError(t, err)
	var raw bytes.Buffer
	_, err = snapshot.WriteTo(&raw)
	require.NoError(t, err)
	require.NoError(t, snapshot.Close())

	dst, reloaded := newCommitTSFenceFSM(t)
	require.NoError(t, dst.Restore(bytes.NewReader(raw.Bytes())))
	active, err := MigrationVersionIdentityEnabled(ctx, reloaded)
	require.NoError(t, err)
	require.True(t, active)
	require.Nil(t, applyCASFrame(t, dst, 2, casApplyRequest(15, 20, 10, "key", "after")))
	record, err := store.GetVersionAt(ctx, reloaded, []byte("key"), 20)
	require.NoError(t, err)
	require.Equal(t, store.VersionedValue{TS: 20, Value: []byte("after")}, record)
}
