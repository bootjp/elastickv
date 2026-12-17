package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/encryptiontest"
	"github.com/stretchr/testify/require"
)

func TestV4DataSnapshot(t *testing.T) {
	t.Run("V10", func(t *testing.T) { checkV4DataSnapshot(t, mvccSnapshotVersionV10) })
	t.Run("V11", func(t *testing.T) { checkV4DataSnapshot(t, mvccSnapshotVersionV11) })
}

func checkV4DataSnapshot(t *testing.T, version uint32) {
	t.Helper()
	ctx := t.Context()
	f := openParticipantFixture(t, "memory", "", "target")
	p, _ := f.seedLayout(t, "target", 5, version == mvccSnapshotVersionV11)
	_, err := applyV4ParticipantPrepare(ctx, f, 9, p)
	require.NoError(t, err)
	src := newMVCCStore()
	h := projectionHeader("d", "m", 5, 30)
	h.JobID, h.OwnershipGeneration = p.JobID, "held"
	s, _ := v4StageFixture(t, h)
	key := LegacyListMetaDeltaKey([]byte("x"), 20, 0)
	require.NoError(t, src.PutAt(ctx, key, []byte("data"), 10, 0))
	_, pages := projectionPages(t, src, h, v4ProjectionLimits{1, 1, 512, 1024})
	require.Len(t, pages, 2)
	var ledger []byte
	var first []byte
	for i, page := range pages {
		require.NoError(t, f.ApplyRaftEntry(ctx, uint64(i+10), func(tx context.Context) error {
			_, err := s.stagePage(tx, f.RaftControlMetadataStore, page, sha256.Sum256(page))
			return err
		}))
		current, err := f.ReadRaftControlMetadata(ctx, []byte(v4ControlBudgetKey))
		require.NoError(t, err)
		if i == 0 {
			ledger = current
			first = participantImage(t, f)
		} else {
			require.Equal(t, ledger, current)
		}
	}
	image := participantImage(t, f)
	m, ok := f.MVCCStore.(*mvccStore)
	require.True(t, ok)
	profileKey := string(s.key('l', 0))
	profile := m.raftControl[profileKey]
	delete(m.raftControl, profileKey)
	noProfile := participantImage(t, f)
	m.raftControl[profileKey] = profile
	delete(m.raftControl, string(v4DataKey(s.key('p', 2))))
	missing := participantImage(t, f)
	checkEncryptedV4Data(t, image, s, pages[0])
	require.Equal(t, version, binary.LittleEndian.Uint32(image[len(mvccSnapshotMagic):]))
	for _, backend := range []string{"memory", "pebble"} {
		dst := openParticipantFixture(t, backend, t.TempDir(), "target")
		require.ErrorIs(t, dst.Restore(bytes.NewReader(noProfile)), errV4Stream)
		require.ErrorIs(t, dst.Restore(bytes.NewReader(missing)), errV4Stream)
		require.Error(t, dst.Restore(bytes.NewReader(image[:len(image)-1])))
		require.NoError(t, dst.Restore(bytes.NewReader(first)))
		require.NoError(t, dst.Restore(bytes.NewReader(image)))
		require.ErrorIs(t, dst.Restore(bytes.NewReader(first)), errV4Stream)
		for i, page := range pages {
			logical := s.key('p', uint64(i+1))
			_, err := dst.ReadRaftControlMetadata(ctx, logical)
			require.ErrorIs(t, err, ErrKeyNotFound)
			got, err := s.readBulk(ctx, dst.RaftControlMetadataStore, logical)
			require.NoError(t, err)
			require.Equal(t, page, got[sha256.Size:])
		}
		index, err := s.readBulk(ctx, dst.RaftControlMetadataStore, s.directoryKey(1))
		require.NoError(t, err)
		require.Equal(t, uint64(1), binary.BigEndian.Uint64(index))
	}
}

func checkEncryptedV4Data(t *testing.T, image []byte, s *v4Staging, page []byte) {
	t.Helper()
	dst := openTestMemComparableStore(t, pebbleLegacyKeys, WithEncryption(encryptiontest.NewCipher(t, 1), encryption.NewDeterministicNonceFactory(1, 1), func() (uint32, bool) { return 1, true }))
	require.NoError(t, dst.Restore(bytes.NewReader(image)))
	logical := s.key('p', 1)
	key, err := raftControlKey(v4DataKey(logical))
	require.NoError(t, err)
	raw, closeRow, err := dst.db.Get(key)
	require.NoError(t, err)
	row, err := decodeValue(raw)
	require.NoError(t, err)
	require.Equal(t, encStateEncrypted, row.EncState)
	require.NoError(t, closeRow.Close())
	got, err := s.readBulk(t.Context(), dst, logical)
	require.NoError(t, err)
	require.Equal(t, page, got[sha256.Size:])
}

func TestV4DataLegacyCertifiedLayout(t *testing.T) {
	ctx := t.Context()
	src, dst := newMVCCStore(), newMVCCStore()
	h := projectionHeader("d", "m", 5, 30)
	h.JobID, h.OwnershipGeneration = 7, "held"
	s, _ := v4StageFixture(t, h)
	require.NoError(t, src.PutAt(ctx, LegacyListMetaDeltaKey([]byte("x"), 20, 0), []byte("data"), 10, 0))
	_, pages := projectionPages(t, src, h, v4ProjectionLimits{1, 1, 512, 1024})
	stage := func(index uint64, page []byte) {
		require.NoError(t, dst.ApplyRaftEntry(ctx, index, func(tx context.Context) error {
			_, err := s.stagePage(tx, dst, page, sha256.Sum256(page))
			return err
		}))
	}
	stage(1, pages[0])
	raw := dst.raftControl[v4ControlBudgetKey]
	binary.BigEndian.PutUint64(raw, binary.BigEndian.Uint64(raw)|v4CertifiedBudget)
	stage(2, pages[0])
	stage(3, pages[1])
	require.Contains(t, dst.raftControl, string(s.key('p', 2)))
	require.False(t, hasV4Data(dst.raftControl))
}

func TestV4DataNeedsApprovedManifest(t *testing.T) {
	f := openParticipantFixture(t, "memory", "", "target")
	p, _ := f.seed(t, "target")
	m, ok := f.MVCCStore.(*mvccStore)
	require.True(t, ok)
	record, err := snapshotRouteRecord(m.raftControl)
	require.NoError(t, err)
	require.True(t, record.DedicatedData)
	h := projectionHeader("d", "m", 5, 30)
	h.JobID, h.OwnershipGeneration = p.JobID, "held"
	s, _ := v4StageFixture(t, h)
	for _, enabled := range []bool{false, true} {
		record.DedicatedData = enabled
		m.raftControl[migrationMarker], err = record.MarshalBinary()
		require.NoError(t, err)
		b := newV4ControlBudget()
		b.certified = true
		useData, err := s.appendLayout(t.Context(), m, &b, 1)
		require.NoError(t, err)
		require.Equal(t, enabled, useData)
	}
}
