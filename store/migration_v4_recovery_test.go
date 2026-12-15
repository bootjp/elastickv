package store

import (
	"testing"

	"github.com/stretchr/testify/require"
)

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
