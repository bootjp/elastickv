package adapter

import (
	"testing"

	"github.com/bootjp/elastickv/distribution"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestV4TransferSchedule(t *testing.T) {
	p := v4OpenFixture(t)
	m, err := distribution.PlanMigrationV4Manifest(p.Route.Start, p.Route.End)
	require.NoError(t, err)
	plan, err := p.transferDescriptors(m.Entries())
	require.NoError(t, err)
	var ids []uint64
	for _, e := range m.Entries() {
		if e.Disposition == distribution.MigrationV4Export {
			ids = append(ids, e.BracketID)
		}
	}
	require.Len(t, plan, len(ids))
	for i, entry := range plan {
		one, err := deriveMigrationV4Descriptor(p, ids[i])
		require.NoError(t, err)
		require.True(t, proto.Equal(entry.header, one.header))
	}
	for name, corrupt := range map[string]func(*migrationV4OpenProof){
		"lost drain":     func(p *migrationV4OpenProof) { p.Binding.DrainedBracketID = 0 },
		"missing family": func(p *migrationV4OpenProof) { p.Job.BracketProgress = p.Job.BracketProgress[1:] },
		"reordered": func(p *migrationV4OpenProof) {
			b := p.Job.BracketProgress
			b[0], b[1] = b[1], b[0]
		},
		"changed cut":   func(p *migrationV4OpenProof) { p.Job.FenceTS++ },
		"hold mismatch": func(p *migrationV4OpenProof) { p.TargetHold.Floor++ },
	} {
		t.Run(name, func(t *testing.T) {
			proof := v4OpenFixture(t)
			corrupt(proof)
			descriptors, err := proof.transferDescriptors(m.Entries())
			require.ErrorIs(t, err, errV4Authority)
			require.Nil(t, descriptors)
		})
	}
}
