package kv

import (
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestMigrationVersionAdoptionPreservesVersionTwoReplay(t *testing.T) {
	st, err := store.NewPebbleStore(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	f, ok := NewKvFSMWithHLC(st, NewHLC()).(*kvFSM)
	require.True(t, ok)
	bindCASTestGroup(f)
	seedCASReaderPolicyForTest(t, f)
	f.SetApplyIndex(1)
	require.Nil(t, f.Apply([]byte(raftengine.RetirementMigrationVersionIdentityFrame)))
	version, err := migrationVersionIdentityVersion(t.Context(), st)
	require.NoError(t, err)
	require.Equal(t, migrationIdentityRetirementVersion, version)
	metadata, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	policy, err := readAppliedBootstrapPolicy(t.Context(), metadata, f.raftBootstrapIdentity, 1)
	require.NoError(t, err)
	require.Equal(t, raftbootstrap.PolicyRetirementVersion, policy.Version)
	require.NoError(t, f.VersionRetirementReady())
	installSourceOwnershipForTest(t, f, 0)
	require.NoError(t, st.PutAt(t.Context(), []byte("n"), []byte("old"), 10, 0))
	cutover := installCleanupCutoverForTest(t, f)
	frame, err := MarshalMigrationCleanupCommand(&pb.CleanupMigrationRequest{
		JobId: 11, Mode: pb.MigrationCleanupMode_MIGRATION_CLEANUP_MODE_VERSIONS,
		RangeStart: []byte("n"), RangeEnd: []byte("o"), MaxCommitTs: 20,
		RouteStart: []byte("m"), RouteEnd: []byte("z"), Ownership: cutover,
		RequireConfigurationIndex: true, ExpectedConfigurationIndex: 9,
	})
	require.NoError(t, err)
	f.SetApplyIndex(14)
	result, ok := f.Apply(frame).(store.CleanupVersionsResult)
	require.True(t, ok)
	require.Equal(t, uint64(1), result.DeletedRows, "v2 replay must not require the new source-group field")
	f.SetApplyIndex(15)
	require.Nil(t, f.Apply(EncodeMigrationVersionIdentityActivation()))
	active, err := MigrationVersionAdoptionEnabled(t.Context(), st)
	require.NoError(t, err)
	require.True(t, active)
	require.NoError(t, f.VersionRetirementReady())
	_, err = st.GetAt(t.Context(), []byte("n"), 30)
	require.ErrorIs(t, err, store.ErrKeyNotFound)
}
