package kv

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/distribution"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestV4TargetReservesEveryBracketInOneEntry(t *testing.T) {
	ctx := t.Context()
	_, st := newV4CatalogFSM(t)
	indexed, ok := st.(store.RaftEntryApplier)
	require.True(t, ok)
	meta, ok := st.(store.RaftControlMetadataStore)
	require.True(t, ok)
	cut := distribution.MigrationCut{JobID: 6, Version: 2, TargetGroup: 7, FenceTS: 14,
		Source: distribution.RouteDescriptor{RouteID: 2, GroupID: 8, State: distribution.RouteStateWriteFenced,
			Start: []byte("m"), End: []byte("z")}}
	plans, fixtures := v4CapacityTestBrackets(t, cut)
	terminal := store.V4ControlCapacity{Records: 4, Bytes: 4096}
	last := len(plans) - 1
	bad := append([]V4BracketPlan(nil), plans...)
	bad[last].Capacity.Rows = ^uint64(0)
	require.ErrorIs(t, indexed.ApplyRaftEntry(ctx, 15, func(tx context.Context) error {
		_, err := StageV4TargetCapacity(tx, meta, cut, bad, terminal)
		return err
	}), store.ErrInvalidExportBudget)

	for _, fixture := range fixtures {
		_, _, err := store.StoredGeneration(ctx, meta, cut.JobID, fixture.seal.BracketID, fixture.seal.Header)
		require.Error(t, err)
	}
	var digest [32]byte
	for _, index := range []uint64{16, 17} {
		require.NoError(t, indexed.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
			applied, err := StageV4TargetCapacity(tx, meta, cut, plans, terminal)
			if digest == [32]byte{} {
				digest = applied
			}
			require.Equal(t, digest, applied)
			return err
		}))
	}
	require.NotZero(t, digest)
	for i, fixture := range fixtures {
		_, cap, err := store.StoredGeneration(ctx, meta, cut.JobID, fixture.seal.BracketID, fixture.seal.Header)
		require.NoError(t, err)
		require.Equal(t, plans[i].Capacity, cap)
	}
	// The pre-opened empty bracket must consume its already reserved slots.
	require.NoError(t, indexed.ApplyRaftEntry(ctx, 18, func(tx context.Context) error {
		_, err := plans[last].Stage(tx, meta, fixtures[last].ops[1])
		return err
	}))
}

func v4CapacityTestBrackets(t *testing.T, cut distribution.MigrationCut) ([]V4BracketPlan, []restoredBracketFixture) {
	t.Helper()
	manifest, err := distribution.PlanMigrationV4Manifest(cut.Source.Start, cut.Source.End)
	require.NoError(t, err)
	var plans []V4BracketPlan
	var fixtures []restoredBracketFixture
	for _, entry := range manifest.Entries() {
		if entry.Disposition != distribution.MigrationV4Export {
			continue
		}
		h := &pb.MigrationV4JobHeader{
			JobId: cut.JobID, BracketId: entry.BracketID, SourceGroupId: cut.Source.GroupID, TargetGroupId: cut.TargetGroup,
			SourceLineage: []byte("source"), TargetLineage: []byte("target"), OwnershipGeneration: "0123456789abcdef",
			DescriptorDigest: make([]byte, 32), SourceConfigurationIndex: 3, TargetConfigurationIndex: 5,
			RouteStart: cut.Source.Start, RouteEnd: cut.Source.End, PhysicalStart: entry.Start, PhysicalEnd: entry.End,
			SourceHoldId: []byte("source hold"), TargetHoldId: []byte("target hold"), HistoryFloor: 8, FencedCut: cut.FenceTS,
		}
		f := makeRestoredBracket(t, h, nil)
		fixtures = append(fixtures, f)
		plans = append(plans, V4BracketPlan{PreparedBracket: f.prepared, MaxPages: 1,
			Profile: store.MigrationV4PageLimits{ScanRows: 4, Rows: 4, KeyBytes: 256, Bytes: 1024}})
	}
	require.NotEmpty(t, plans)
	return plans, fixtures
}
