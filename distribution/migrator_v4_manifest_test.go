package distribution

import (
	"bytes"
	"testing"

	"github.com/bootjp/elastickv/internal/s3keys"
	"github.com/stretchr/testify/require"
)

func TestMigrationV4FullManifest(t *testing.T) {
	start, end := []byte("d"), []byte("m")
	plan, err := PlanMigrationBrackets(start, end)
	require.NoError(t, err)
	source, err := PlanMigrationV4Manifest(start, end)
	require.NoError(t, err)
	target, err := PlanMigrationV4Manifest(bytes.Clone(start), bytes.Clone(end))
	require.NoError(t, err)
	require.Equal(t, source.Digest(), target.Digest())
	entries := source.Entries()
	intent := []byte(s3keys.MigrationIntentPrefix)
	plan[0].ExcludePrefixes = append(plan[0].ExcludePrefixes, intent)
	plan = append(plan, MigrationBracket{
		BracketID: uint64(MigrationFamilyS3MigrationIntent), Family: MigrationFamilyS3MigrationIntent,
		Start: intent, End: prefixScanEnd(intent), RequiresRouteKeyCheck: true,
	}, MigrationBracket{BracketID: uint64(MigrationFamilyDynamoSnapshotSeal), Family: MigrationFamilyDynamoSnapshotSeal,
		Start: []byte("!ddb|seal|"), End: prefixScanEnd([]byte("!ddb|seal|")), RequiresRouteKeyCheck: true})
	require.Len(t, entries, len(plan))
	seen := map[uint64]bool{}
	var excluded []uint32
	for i, entry := range entries {
		if entry.Family == MigrationFamilyTxnMeta {
			fence := []byte(migrationV4CommitFenceKey)
			require.True(t, plan[i].ContainsRawKey(fence))
			require.False(t, entry.ContainsRawKey(fence))
			plan[i].excludeCommitFence = true
		}
		plan[i].includeRawListDelta = plan[i].Family == MigrationFamilyListMetaDelta
		require.Equal(t, plan[i], entry.MigrationBracket)
		require.False(t, seen[entry.BracketID])
		seen[entry.BracketID] = true
		switch entry.Disposition {
		case MigrationV4ResolverExcluded:
			excluded = append(excluded, entry.Family)
		case MigrationV4DrainedLocks:
			require.True(t, entry.DrainOnly)
			require.Equal(t, MigrationFamilyTxnLock, entry.Family)
		case MigrationV4Export:
			require.False(t, entry.DrainOnly)
		default:
			t.Fatalf("unexpected disposition %d", entry.Disposition)
		}
		entry.Start[0]++
		if len(entry.ExcludePrefixes) != 0 {
			entry.ExcludePrefixes[0][0]++
		}
	}
	require.Equal(t, []uint32{MigrationFamilySQSPartitionedMessageData, MigrationFamilySQSPartitionedMessageVisibility,
		MigrationFamilySQSPartitionedMessageDedup, MigrationFamilySQSPartitionedMessageGroup, MigrationFamilySQSPartitionedMessageByAge}, excluded)
	start[0]++
	require.Equal(t, target.Entries(), source.Entries())
	other, err := PlanMigrationV4Manifest(start, end)
	require.NoError(t, err)
	require.NotEqual(t, source.Digest(), other.Digest())
	_, err = PlanMigrationV4Manifest([]byte("!sqs|route|g"), []byte("!sqs|route|z"))
	require.ErrorIs(t, err, ErrMigrationResolverOwnedRange)
}
