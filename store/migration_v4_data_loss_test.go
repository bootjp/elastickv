package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestV4RestoreProgressWithoutLayout(t *testing.T) {
	ctx := t.Context()
	f := openParticipantFixture(t, "memory", "", "target")
	p, _ := f.seed(t, "target")
	_, err := applyV4ParticipantPrepare(ctx, f, 9, p)
	require.NoError(t, err)
	m, ok := f.MVCCStore.(*mvccStore)
	require.True(t, ok)
	source := newMVCCStore()
	require.NoError(t, source.PutAt(ctx, LegacyListMetaDeltaKey([]byte("x"), 20, 0), []byte("data"), 10, 0))
	stage := func(job, index uint64) *v4Staging {
		h := projectionHeader("d", "m", 5, 30)
		h.JobID, h.OwnershipGeneration = job, "held"
		s, _ := v4StageFixture(t, h)
		_, pages := projectionPages(t, source, h, v4ProjectionLimits{1, 1, 512, 1024})
		page := pages[0]
		require.NoError(t, f.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
			_, err := s.stagePage(tx, f.RaftControlMetadataStore, page, sha256.Sum256(page))
			return err
		}))
		return s
	}
	s := stage(p.JobID, 10)
	page, slot := s.key('p', 1), s.directoryKey(1)
	dedicatedPage, dedicatedSlot := string(v4DataKey(page)), string(v4DataKey(slot))
	pageRow, slotRow := m.raftControl[dedicatedPage], m.raftControl[dedicatedSlot]
	require.NotEmpty(t, pageRow)
	require.NotEmpty(t, slotRow)
	delete(m.raftControl, string(s.key('d', 0)))
	delete(m.raftControl, dedicatedPage)
	delete(m.raftControl, dedicatedSlot)

	check := func(t *testing.T, version uint32, valid bool) {
		t.Helper()
		image := participantImage(t, f)
		require.Equal(t, version, binary.LittleEndian.Uint32(image[len(mvccSnapshotMagic):]))
		for _, backend := range []string{"memory", "pebble"} {
			t.Run(backend, func(t *testing.T) {
				dst := openParticipantFixture(t, backend, t.TempDir(), "target")
				err := dst.Restore(bytes.NewReader(image))
				if valid {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, errV4Stream)
				}
			})
		}
	}
	checkLayouts := func(t *testing.T, version uint32) {
		t.Run("missing-all", func(t *testing.T) { check(t, version, false) })
		m.raftControl[string(page)] = pageRow
		t.Run("missing-directory", func(t *testing.T) { check(t, version, false) })
		t.Run("scan-only-missing-profile", func(t *testing.T) {
			key := string(s.key('l', 0))
			profile := m.raftControl[key]
			delete(m.raftControl, key)
			m.raftControl[string(s.key('n', 0))] = v4Progress(1, 0)
			check(t, version, false)
			m.raftControl[key] = profile
			m.raftControl[string(s.key('n', 0))] = v4Progress(1, 1)
		})
		m.raftControl[string(slot)] = slotRow
		t.Run("legacy", func(t *testing.T) { check(t, version, true) })
		delete(m.raftControl, string(page))
		delete(m.raftControl, string(slot))
	}
	t.Run("V9", func(t *testing.T) { checkLayouts(t, mvccSnapshotVersionV9) })
	// An intact second stream keeps the data section present in V10.
	stage(p.JobID+1, 11)
	t.Run("V10", func(t *testing.T) { checkLayouts(t, mvccSnapshotVersionV10) })
}
