package kv

import (
	"bytes"
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func adoptionOwnerForTest() store.MigrationOwnershipState {
	return store.MigrationOwnershipState{Generation: "0123456789abcdef0123456789abcdef",
		JobID: 12, LocalGroupID: 1, OwnerGroupID: 1, Role: store.MigrationOwner, Staged: true,
		RouteID: 2, RouteStart: []byte("m"), RouteEnd: []byte("z"), CatalogVersion: 2,
		ConfigurationIndex: 9, AppliedIndex: 13, WriteFloorKnown: true, MinWriteTSExclusive: 21,
		DescriptorHash: bytes.Repeat([]byte{2}, 32), Receipts: []store.MigrationOwnershipReceipt{{
			Operation: store.MigrationOwnershipAcquire, CatalogVersion: 2, ConfigurationIndex: 9, AppliedIndex: 13,
			Staged: true, DescriptorHash: bytes.Repeat([]byte{2}, 32),
		}}}
}

func TestMigrationVersionAdoptionRequiresCurrentStagedOwner(t *testing.T) {
	selector, err := encodeMigrationRetirementSelector(&pb.CleanupMigrationRequest{RangeStart: []byte("m"), RangeEnd: []byte("z")})
	require.NoError(t, err)
	retirement := store.VersionRetirement{JobID: 7, GroupID: 1, CommitCeiling: 20, Selector: selector}
	version := store.MVCCVersion{Key: []byte("n"), CommitTS: 10, Value: []byte("unchanged")}
	owner := adoptionOwnerForTest()
	require.True(t, store.MigrationOwnershipEvidenceValid(owner))
	require.NoError(t, verifyMigrationVersionAdoption(store.MigrationServingState{Ownership: []store.MigrationOwnershipState{owner}}, 1, 12, 9, version, retirement))
	cases := map[string]func(*store.MigrationOwnershipState){
		"old job":       func(p *store.MigrationOwnershipState) { p.JobID = 7 },
		"wrong group":   func(p *store.MigrationOwnershipState) { p.LocalGroupID = 2 },
		"old config":    func(p *store.MigrationOwnershipState) { p.ConfigurationIndex = 8 },
		"not staged":    func(p *store.MigrationOwnershipState) { p.Staged = false },
		"unknown floor": func(p *store.MigrationOwnershipState) { p.WriteFloorKnown = false },
		"low floor":     func(p *store.MigrationOwnershipState) { p.MinWriteTSExclusive = 20 },
		"outside range": func(p *store.MigrationOwnershipState) { p.RouteStart = []byte("o") },
		"no receipt":    func(p *store.MigrationOwnershipState) { p.Receipts = nil },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			proof := adoptionOwnerForTest()
			mutate(&proof)
			view := store.MigrationServingState{Ownership: []store.MigrationOwnershipState{proof}}
			require.ErrorIs(t, verifyMigrationVersionAdoption(view, 1, 12, 9, version, retirement), store.ErrMigrationOwnership)
		})
	}
	newer := adoptionOwnerForTest()
	newer.JobID, newer.CatalogVersion, newer.OwnerGroupID, newer.Role, newer.Staged = 13, 3, 2, store.MigrationNonOwner, false
	newer.Receipts[0].Operation, newer.Receipts[0].CatalogVersion, newer.Receipts[0].Staged = store.MigrationOwnershipClear, 3, false
	require.True(t, store.MigrationOwnershipEvidenceValid(newer))
	view := store.MigrationServingState{Ownership: []store.MigrationOwnershipState{owner, newer}}
	require.ErrorIs(t, verifyMigrationVersionAdoption(view, 1, 12, 9, version, retirement), store.ErrMigrationOwnership,
		"a valid old OWNER must not bypass a newer NONOWNER certificate")
}
