package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/encryptiontest"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestPromotionEpochEncryptedReopen(t *testing.T) {
	for name, format := range map[string]pebbleKeyFormat{"v1": pebbleLegacyKeys, "v2": pebbleMemComparableKeys} {
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "fsm.db")
			if format == pebbleMemComparableKeys {
				require.NoError(t, writeSnapshotCandidate(dir, format, false, format.initializeEmptySnapshotDB))
			}
			cipher := encryptiontest.NewCipher(t, 1)
			open := func(generation uint16) *pebbleStore {
				s, err := newPebbleStoreInFormat(dir, format, WithEncryption(cipher,
					encryption.NewDeterministicNonceFactory(1, generation), func() (uint32, bool) { return 1, true }),
					WithMVCCResealEpochProvider(func(context.Context, MVCCActivation, encryption.MVCCResealPurpose) (*encryption.MVCCResealReservation, error) {
						return nil, errors.New("promotion must not request conversion or restore resealing")
					}))
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, s.Close()) })
				return s
			}
			s := open(1)
			activateVersionAdoptionForTest(t, s)
			// Exercise the batch shared by indexed and exact promotion without
			// fabricating a successful job admission for a v3 request.
			_, err := s.finishCompletedPebblePromotion(PromoteVersionsOptions{AppliedIndex: 2}, PromotionState{Done: true}, pebble.NoSync)
			require.NoError(t, err)
			require.NoError(t, s.Close())

			s = open(2)
			require.Equal(t, uint64(2), adoptionEpochForTest(t, s))
			require.Equal(t, uint64(2), s.versionRetirement.adoptionEpoch)
			replay, err := s.pebblePromotionReplayed(2)
			require.NoError(t, err)
			require.True(t, replay)
			next, err := s.versionRetirement.promotionEpoch(3)
			require.NoError(t, err)
			require.Equal(t, uint64(3), next)

			raw, err := raftControlKey([]byte(versionAdoptionMetadataKey))
			require.NoError(t, err)
			data, closer, err := s.db.Get(format.meta(raw))
			require.NoError(t, err)
			value, err := decodeValue(data)
			require.NoError(t, closer.Close())
			require.NoError(t, err)
			require.Equal(t, byte(encStateEncrypted), value.EncState)
			if format == pebbleMemComparableKeys {
				_, closer, err := s.db.Get(raw)
				if err == nil {
					require.NoError(t, closer.Close())
				}
				require.ErrorIs(t, err, pebble.ErrNotFound)
			}
		})
	}
}

func TestV3PromotionRefusalPreservesEpochAndStaging(t *testing.T) {
	forEachRetirementStore(t, func(t *testing.T, st MVCCStore) {
		activateVersionAdoptionForTest(t, st)
		stageAdoptionRowsForTest(t, st, 8, 2)
		opts := adoptionPromotionForTest(8, 3)
		opts.AdoptionAuthority = func(MVCCVersion, VersionRetirement) error { return nil }
		promoter, ok := st.(MigrationPromoter)
		require.True(t, ok)
		_, err := promoter.PromoteVersions(t.Context(), opts)
		require.ErrorIs(t, err, ErrLegacyAliasMigration)
		require.Equal(t, uint64(1), adoptionEpochForTest(t, st))
		value, err := st.GetAt(t.Context(), []byte("staging/n"), 30)
		require.NoError(t, err)
		require.Equal(t, []byte("unchanged"), value)
		_, err = st.GetAt(t.Context(), []byte("n"), 30)
		require.ErrorIs(t, err, ErrKeyNotFound)
	})
}
