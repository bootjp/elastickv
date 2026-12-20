package store

import (
	"bytes"
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestRouteActivationSnapshotFloor(t *testing.T) {
	s, inv := newDrainInventoryFixture(t, pebbleMemComparableKeys)
	ctx := t.Context()
	id := raftbootstrap.Identity{Group: inv.Group, Cluster: inv.Lineage}
	key, err := raftbootstrap.PolicyMetadataKey(id)
	require.NoError(t, err)
	policy, err := raftbootstrap.MarshalPolicyRecord(raftbootstrap.PolicyRecord{
		Version: 1, Identity: id, BaselineDigest: raftbootstrap.Digest{1},
		Minimum:         raftbootstrap.Versions{Entry: 1, Session: 1, Snapshot: 1},
		ActivationIndex: 1, Generation: 1, LastConfigurationIndex: 1,
		Configuration: raftbootstrap.Configuration{Index: 1, State: raftbootstrap.ConfState{Voters: []uint64{1}},
			Members: []raftbootstrap.Member{{ID: 1, Address: "node1:9000", PublicKeyDigest: raftbootstrap.Digest{1}}}},
	})
	require.NoError(t, err)
	put := func(ctx context.Context) error {
		require.NoError(t, s.StageRaftControlMetadata(ctx, []byte(MigrationVersionIdentityMarkerKey), []byte{1}))
		return s.StageRaftControlMetadata(ctx, key, policy)
	}
	require.NoError(t, s.ApplyRaftEntry(ctx, 3, put))
	require.NoError(t, publishDrainInventory(t, s, inv))
	image := func() []byte {
		snap, err := s.Snapshot()
		require.NoError(t, err)
		var b bytes.Buffer
		_, err = snap.WriteTo(&b)
		require.NoError(t, err)
		require.NoError(t, snap.Close())
		return b.Bytes()
	}
	before := image()
	logical, ok, err := s.ReadMVCCActivation(ctx)
	require.NoError(t, err)
	require.True(t, ok)
	attempt, err := inv.ActivationAttempt()
	require.NoError(t, err)
	record := RouteActivationRecord{Logical: logical, Entry: logical, Attempt: attempt}
	record.Entry.Index = 21
	record.Entry.EntryDigest[0]++
	stage := func(ctx context.Context) error {
		return s.StageRouteActivation(ctx, record, inv.FenceDigest, func(got [32]byte) error {
			require.Equal(t, attempt, got)
			return nil
		})
	}
	require.ErrorIs(t, s.ApplyRaftEntry(ctx, 21, func(ctx context.Context) error {
		require.NoError(t, stage(ctx))
		return context.Canceled
	}), context.Canceled)
	require.NoError(t, s.ApplyRaftEntry(ctx, 21, stage))
	require.ErrorIs(t, s.ApplyRaftEntry(ctx, 22, put), ErrRaftControlScopeRequired)
	require.ErrorIs(t, s.ApplyRaftEntry(ctx, 22, func(tx context.Context) error {
		return s.DeleteRaftControlMetadata(tx, []byte(MigrationVersionIdentityMarkerKey))
	}), ErrRaftControlScopeRequired)
	target := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.NoError(t, target.Restore(bytes.NewReader(image())))
	require.Error(t, target.Restore(bytes.NewReader(before)))
	raw, err := target.verifyRecoveredRoute(target.db, 21)
	require.NoError(t, err)
	require.NotEmpty(t, raw)
	for _, name := range []string{routeActivationKey, string(key), migrationDrainInventoryKey, MigrationVersionIdentityMarkerKey} {
		b := target.db.NewIndexedBatch()
		require.NoError(t, b.Delete(target.keys.meta([]byte(RaftControlMetadataPrefix+name)), pebble.NoSync))
		_, err = target.verifyRecoveredRoute(b, 21)
		require.Error(t, err, name)
		require.NoError(t, b.Close())
	}
	for _, name := range []string{routeActivationKey, string(mvccActivationKey)} {
		require.NoError(t, target.db.Delete(target.keys.meta([]byte(RaftControlMetadataPrefix+name)), pebble.Sync))
	}
	_, err = target.loadMVCCActivationIndex()
	require.ErrorIs(t, err, raftbootstrap.ErrInconsistent)
	fresh := openTestMemComparableStore(t, pebbleMemComparableKeys)
	require.ErrorIs(t, fresh.verifySnapshotRoute(target, 21), raftbootstrap.ErrInconsistent)
}

func TestRouteScopedRecordBindsRestoredCut(t *testing.T) {
	s, inventory := newDrainInventoryFixture(t, pebbleMemComparableKeys)
	require.NoError(t, publishDrainInventory(t, s, inventory))
	logical, found, err := s.ReadMVCCActivation(t.Context())
	require.NoError(t, err)
	require.True(t, found)
	attempt, err := inventory.ActivationAttempt()
	require.NoError(t, err)
	entry := logical
	entry.Index = 21
	entry.Term++
	entry.EntryDigest[0]++
	record := RouteActivationRecord{Entry: entry, Logical: logical, Attempt: attempt}
	encoded, err := record.MarshalBinary()
	require.NoError(t, err)
	decoded, err := DecodeRouteActivationRecord(encoded)
	require.NoError(t, err)
	require.Equal(t, record, decoded)
	for i := range encoded {
		_, err = DecodeRouteActivationRecord(encoded[:i])
		require.Error(t, err)
		damaged := bytes.Clone(encoded)
		damaged[i] ^= 1
		_, err = DecodeRouteActivationRecord(damaged)
		require.Error(t, err)
	}
	require.NoError(t, decoded.VerifyCut(logical, inventory, 21))
	require.Error(t, decoded.VerifyCut(logical, inventory, 20))
	other := logical
	other.EntryDigest[0]++
	require.Error(t, decoded.VerifyCut(other, inventory, 21))
	inventory.CatalogIndex++
	require.Error(t, decoded.VerifyCut(logical, inventory, 21))
	record.Entry.Group++
	_, err = record.MarshalBinary()
	require.Error(t, err)
}
