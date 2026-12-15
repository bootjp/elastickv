package store

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/stretchr/testify/require"
)

type preparedCutReader struct{ cut V4PreparedCut }

func (r preparedCutReader) ReadV4PreparedCut(_ context.Context, id raftbootstrap.Identity, job uint64) (V4PreparedCut, error) {
	if !r.cut.participant.receipt.matchesParticipant(id, job) {
		return V4PreparedCut{}, errV4ParticipantEvidence
	}
	return r.cut, nil
}

func TestV4PreparedPairRecovery(t *testing.T) {
	ctx := t.Context()
	read := func(role string, index uint64) V4PreparedCut {
		f := openParticipantFixture(t, "pebble", t.TempDir(), role)
		p, e := f.seed(t, role)
		if index != e.Capacity.Applied+1 {
			e.Capacity.Applied = index - 1
			f.putEvidence(t, index-1, e)
		}
		_, err := applyV4ParticipantPrepare(ctx, f, index, p)
		require.NoError(t, err)
		meta := pebbleSnapshotMetadata{AppliedIndex: index, AppliedIndexPresent: true, MinRetainedTS: p.Hold.Floor}
		readAt := func() (V4PreparedCut, error) { return recoverV4Prepared(ctx, f, e.Local, p.JobID, p.Activation, meta) }
		cut, err := readAt()
		require.NoError(t, err)
		meta.AppliedIndex--
		_, err = readAt()
		require.Error(t, err)
		meta.AppliedIndex++
		meta.PendingMinRetainedTS = 1
		_, err = readAt()
		require.Error(t, err)
		meta.PendingMinRetainedTS = 0
		p.Activation.EntryDigest[0]++
		_, err = readAt()
		require.Error(t, err)
		// The fixture's logical activation alone cannot authorize recovery.
		p.Activation.EntryDigest[0]++
		require.NoError(t, f.PutAt(ctx, MigrationConfigurationIndexKey(), []byte{0, 0, 0, 0, 0, 0, 0, 3}, 11, 0))
		_, err = readAt()
		require.ErrorIs(t, err, errV4ParticipantEvidence)
		reader, ok := f.MVCCStore.(V4PreparedReader)
		require.True(t, ok)
		_, err = reader.ReadV4PreparedCut(ctx, e.Local, p.JobID)
		require.Error(t, err)
		return cut
	}
	a, b := read("source", 9), read("target", 12)
	attempt := [32]byte{1}
	digest, err := V4PreparedPairDigest(a, b, 11, attempt)
	require.NoError(t, err)
	require.NotZero(t, digest)
	t.Run("catalog decision", func(t *testing.T) {
		f := a.participant.receipt.Prepare
		d := V4PrepareDecision{JobID: f.JobID, CatalogVersion: f.CatalogVersion, ParentRouteID: f.ParentRouteID,
			ChildStart: f.ChildStart, ChildEnd: f.ChildEnd,
			ChildRouteID: f.ChildRouteID, Source: f.Source, Target: f.Target, Attempt: attempt, PairDigest: digest,
			ChildHash: f.ChildHash, Manifest: f.Manifest, OwnershipGeneration: f.OwnershipGeneration, Cut: f.Cut, Profile: f.Profile}
		source, target := preparedCutReader{a}, preparedCutReader{b}
		candidate, err := V4DecisionFromCuts(a, b, f.JobID, attempt)
		require.NoError(t, err)
		require.Equal(t, d, candidate)
		_, err = V4DecisionFromCuts(b, a, f.JobID, attempt)
		require.Error(t, err)
		x, y, err := d.RecoverV4Holds(ctx, source, target)
		require.NoError(t, err)
		require.Equal(t, f.Hold, x)
		require.Equal(t, b.participant.receipt.Prepare.Hold, y)
		x.Start[0]++
		require.NotEqual(t, f.Hold, x)
		for _, change := range []func(*V4PrepareDecision){
			func(p *V4PrepareDecision) { p.PairDigest[0]++ },
			func(p *V4PrepareDecision) { p.Target.Cluster[0]++ },
			func(p *V4PrepareDecision) { p.ChildRouteID++ },
			func(p *V4PrepareDecision) { p.ChildStart = []byte("n") },
			func(p *V4PrepareDecision) { p.ChildEnd = nil },
			func(p *V4PrepareDecision) { p.CatalogVersion++ },
			func(p *V4PrepareDecision) { p.Profile.Rows++ },
			func(p *V4PrepareDecision) { p.OwnershipGeneration += "x" },
		} {
			bad := d
			change(&bad)
			left, right, err := bad.RecoverV4Holds(ctx, source, target)
			require.ErrorIs(t, err, errV4ParticipantEvidence)
			require.Zero(t, left)
			require.Zero(t, right)
		}
	})
	_, err = V4PreparedPairDigest(b, a, 11, attempt)
	require.Error(t, err)
	_, err = V4PreparedPairDigest(a, V4PreparedCut{}, 11, attempt)
	require.Error(t, err)
	_, err = V4PreparedPairDigest(a, b, 11, [32]byte{2})
	require.Error(t, err)
	changed := b
	changed.participant.receipt.Prepare.Hold.Floor++
	_, err = V4PreparedPairDigest(a, changed, 11, attempt)
	require.Error(t, err)
	changed = b
	changed.participant.receipt.Prepare.CatalogVersion++
	_, err = V4PreparedPairDigest(a, changed, 11, attempt)
	require.Error(t, err)
}
