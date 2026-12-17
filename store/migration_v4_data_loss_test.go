package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"math"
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
		t.Run("redirected-to-empty-terminal", func(t *testing.T) {
			_, pages := projectionPages(t, source, s.identity, v4ProjectionLimits{1, 1, 512, 1024})
			require.Len(t, pages, 2)
			sum := sha256.Sum256(pages[1])
			m.raftControl[string(s.key('p', 2))] = append(sum[:], pages[1]...)
			m.raftControl[string(s.key('n', 0))] = v4Progress(2, 1)
			check(t, version, true)
			m.raftControl[string(slot)] = binary.BigEndian.AppendUint64(nil, 2)
			check(t, version, false)
			delete(m.raftControl, string(s.key('p', 2)))
			m.raftControl[string(s.key('n', 0))] = v4Progress(1, 1)
		})
		delete(m.raftControl, string(page))
		delete(m.raftControl, string(slot))
	}
	t.Run("V9", func(t *testing.T) { checkLayouts(t, mvccSnapshotVersionV9) })
	// An intact second stream keeps the data section present in V10.
	stage(p.JobID+1, 11)
	t.Run("V10", func(t *testing.T) { checkLayouts(t, mvccSnapshotVersionV10) })
}

func TestV4RestorePreservesAcknowledgedSeal(t *testing.T) {
	ctx := t.Context()
	f := openParticipantFixture(t, "memory", "", "target")
	p, _ := f.seed(t, "target")
	_, err := applyV4ParticipantPrepare(ctx, f, 9, p)
	require.NoError(t, err)
	h := projectionHeader("d", "m", 5, 30)
	h.JobID, h.OwnershipGeneration = p.JobID, "held"
	s, _ := v4StageFixture(t, h)
	source := newMVCCStore()
	limits := v4ProjectionLimits{1, 1, 512, 1024}
	_, pages := projectionPages(t, source, h, limits)
	require.Len(t, pages, 1)
	require.NoError(t, f.ApplyRaftEntry(ctx, 10, func(tx context.Context) error {
		_, err := s.stagePage(tx, f.RaftControlMetadataStore, pages[0], sha256.Sum256(pages[0]))
		return err
	}))
	seal, err := v4SourceSeal(t, s, source, limits)
	require.NoError(t, err)
	wire := v4Wire(t, seal)
	require.NoError(t, f.ApplyRaftEntry(ctx, 11, func(tx context.Context) error {
		return s.stageSeal(tx, f.RaftControlMetadataStore, wire)
	}))
	changed := seal.Clone()
	changed.EventCount++
	m, ok := f.MVCCStore.(*mvccStore)
	require.True(t, ok)
	rows := m.raftControl
	key := s.key('s', 0)
	for _, layout := range []string{"dedicated", "legacy"} {
		t.Run(layout, func(t *testing.T) {
			if layout == "legacy" {
				page := s.key('p', 1)
				rows[string(page)] = rows[string(v4DataKey(page))]
				delete(rows, string(v4DataKey(page)))
				delete(rows, string(s.key('d', 0)))
			}
			sealed := participantImage(t, f)
			delete(rows, string(key))
			missing := participantImage(t, f)
			rows[string(key)] = v4Wire(t, changed)
			conflicting := participantImage(t, f)
			rows[string(key)] = wire

			for _, backend := range []string{"memory", "pebble"} {
				t.Run(backend, func(t *testing.T) {
					dst := openParticipantFixture(t, backend, t.TempDir(), "target")
					require.NoError(t, dst.Restore(bytes.NewReader(missing)))
					require.NoError(t, dst.Restore(bytes.NewReader(sealed)))
					require.NoError(t, dst.Restore(bytes.NewReader(sealed)))
					for name, image := range map[string][]byte{"missing": missing, "changed": conflicting} {
						t.Run(name, func(t *testing.T) {
							require.ErrorIs(t, dst.Restore(bytes.NewReader(image)), errV4Stream)
							got, err := dst.ReadRaftControlMetadata(ctx, key)
							require.NoError(t, err)
							require.Equal(t, wire, got)
						})
					}
				})
			}
		})
	}
}

func TestV4RestoreScanOnlyProfile(t *testing.T) {
	ctx := t.Context()
	f := openParticipantFixture(t, "memory", "", "target")
	p, _ := f.seed(t, "target")
	_, err := applyV4ParticipantPrepare(ctx, f, 9, p)
	require.NoError(t, err)
	h := projectionHeader("d", "m", 5, 30)
	h.JobID, h.OwnershipGeneration = p.JobID, "held"
	s, _ := v4StageFixture(t, h)
	events, pages := projectionPages(t, newMVCCStore(), h, v4ProjectionLimits{1, 1, 512, 1024})
	require.Empty(t, events)
	require.Len(t, pages, 1)
	pageDigest := sha256.Sum256(pages[0])
	require.NoError(t, f.ApplyRaftEntry(ctx, 10, func(tx context.Context) error {
		_, err := s.stagePage(tx, f.RaftControlMetadataStore, pages[0], pageDigest)
		return err
	}))
	m, ok := f.MVCCStore.(*mvccStore)
	require.True(t, ok)
	rows := m.raftControl
	headerKey, profileKey := string(s.key('h', 0)), string(s.key('l', 0))
	layoutKey := string(s.key('d', 0))
	header, profile := rows[headerKey], rows[profileKey]
	require.Equal(t, v4Progress(1, 0), rows[string(s.key('n', 0))])

	check := func(t *testing.T, version uint32, rawHeader, rawProfile []byte, valid bool) {
		t.Helper()
		rows[headerKey], rows[profileKey] = rawHeader, rawProfile
		if version == mvccSnapshotVersionV10 {
			// Keep the layout digest and chain consistent with the supplied
			// bytes so only header/profile validation can reject the image.
			envelope := sha256.Sum256(rawHeader)
			seed := sha256.Sum256(append(envelope[:], rawProfile...))
			root := v4PageChain(seed, pageDigest, false)
			rows[layoutKey] = append(bytes.Clone(rawProfile[:sha256.Size]), root[:]...)
		}
		image := participantImage(t, f)
		require.Equal(t, version, binary.LittleEndian.Uint32(image[len(mvccSnapshotMagic):]))
		for _, backend := range []string{"memory", "pebble"} {
			t.Run(backend, func(t *testing.T) {
				dst := openParticipantFixture(t, backend, t.TempDir(), "target")
				err := dst.Restore(bytes.NewReader(image))
				if valid {
					require.NoError(t, err)
					return
				}
				require.ErrorIs(t, err, errV4Stream)
				_, err = dst.ReadRaftControlMetadata(t.Context(), s.key('n', 0))
				require.ErrorIs(t, err, ErrKeyNotFound)
			})
		}
	}
	checkProfiles := func(t *testing.T, version uint32) {
		t.Run("valid", func(t *testing.T) { check(t, version, header, profile, true) })
		t.Run("wrong-header-digest", func(t *testing.T) {
			raw := bytes.Clone(profile)
			raw[0] ^= 1
			check(t, version, header, raw, false)
		})
		t.Run("noncanonical-header", func(t *testing.T) {
			check(t, version, append(bytes.Clone(header), header...), profile, false)
		})
		t.Run("zero-limit", func(t *testing.T) {
			raw := bytes.Clone(profile)
			binary.BigEndian.PutUint64(raw[sha256.Size:], 0)
			check(t, version, header, raw, false)
		})
		t.Run("overflow-limit", func(t *testing.T) {
			raw := bytes.Clone(profile)
			binary.BigEndian.PutUint64(raw[len(raw)-v4SequenceBytes:], math.MaxUint64)
			check(t, version, header, raw, false)
		})
	}
	t.Run("dedicated-V10", func(t *testing.T) { checkProfiles(t, mvccSnapshotVersionV10) })
	pageKey := s.key('p', 1)
	rows[string(pageKey)] = rows[string(v4DataKey(pageKey))]
	delete(rows, string(v4DataKey(pageKey)))
	delete(rows, layoutKey)
	t.Run("legacy-V9", func(t *testing.T) { checkProfiles(t, mvccSnapshotVersionV9) })
}
