package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/encryption/encryptiontest"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestV11ActivationRejectsOccupiedNamespaces(t *testing.T) {
	for _, format := range []pebbleKeyFormat{pebbleLegacyKeys, pebbleMemComparableKeys} {
		s := openTestMemComparableStore(t, format)
		physical := func(key string) []byte { return format.meta([]byte(RaftControlMetadataPrefix + key)) }
		require.NoError(t, s.db.Set(physical(v4ControlBudgetKey+"-unrelated"), []byte{1}, pebble.NoSync))
		for _, key := range []string{v4ParticipantPrefix + "bad", "migration-v4/x", "migration-v4-index/x", v4ControlBudgetKey, v4DataPrefix + "x"} {
			b := s.db.NewIndexedBatch()
			require.NoError(t, s.checkV4ActivationEmpty(t.Context(), b))
			require.NoError(t, b.Set(physical(key), []byte{1}, nil))
			require.ErrorIs(t, s.checkV4ActivationEmpty(t.Context(), b), ErrMigrationDrainEvidenceUnavailable)
			require.NoError(t, b.Close())
		}
	}
}

func TestNativeV4ControlRecoveryWithoutParticipant(t *testing.T) {
	f := openParticipantFixture(t, "pebble", t.TempDir(), "target")
	f.seed(t, "target")
	s, ok := f.MVCCStore.(*pebbleStore)
	require.True(t, ok)
	record, err := s.routeRecord(s.db)
	require.NoError(t, err)
	put := func(key string, value []byte) {
		t.Helper()
		require.NoError(t, s.db.Set(s.keys.meta([]byte(RaftControlMetadataPrefix+key)),
			encodeValue(value, false, 0, encStateCleartext), pebble.NoSync))
	}
	put(v4ControlBudgetKey, binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, v4CertifiedBudget|1), 100))
	for _, format := range []struct{ data, control bool }{{}, {true, false}, {true, true}} {
		record.DedicatedData, record.DedicatedControl = format.data, format.control
		marker, err := record.MarshalBinary()
		require.NoError(t, err)
		put(migrationMarker, marker)
		_, err = s.loadMVCCActivationIndex()
		if format.control {
			require.ErrorIs(t, err, ErrInvalidExportBudget)
			dst := openTestMemComparableStore(t, pebbleLegacyKeys)
			require.ErrorIs(t, dst.verifyDataReplacement(s), ErrInvalidExportBudget)
		} else {
			require.NoError(t, err)
		}
	}
}

func TestNativeV4ControlEncryptedLogicalBytes(t *testing.T) {
	for _, keys := range []pebbleKeyFormat{pebbleLegacyKeys, pebbleMemComparableKeys} {
		s := openTestMemComparableStore(t, keys, WithEncryption(encryptiontest.NewCipher(t, 1),
			encryption.NewDeterministicNonceFactory(1, 1), func() (uint32, bool) { return 1, true }),
			WithMVCCResealEpochProvider(func(context.Context, MVCCActivation, encryption.MVCCResealPurpose) (*encryption.MVCCResealReservation, error) {
				return nil, ErrInvalidExportBudget
			}))
		physical := func(key string) []byte { return keys.meta([]byte(RaftControlMetadataPrefix + key)) }
		write := func(key string, value []byte) []byte {
			t.Helper()
			k := physical(key)
			raw, state, err := s.sealValueForKey(k, value, 0, false, false, 0)
			require.NoError(t, err)
			require.Equal(t, encStateEncrypted, state)
			require.NoError(t, s.db.Set(k, raw, pebble.NoSync))
			return raw
		}
		// These malformed envelopes must stay outside the control iterators.
		for _, key := range []string{migrationMarker, v4DataPrefix + "page", v4ControlBudgetKey + "-other"} {
			require.NoError(t, s.db.Set(physical(key), []byte{0}, pebble.NoSync))
		}
		require.NoError(t, s.verifyNativeV4Controls(s.db))
		participant := string(v4ParticipantKey(7))
		value := bytes.Repeat([]byte("p"), 8192)
		raw := write(participant, value)
		require.Less(t, len(raw), len(value))
		size := uint64(2*v4ControlFieldPairBytes + len(participant) + len(value) + len(v4ControlBudgetKey) + v4ControlBudgetBytes)
		count := binary.BigEndian.AppendUint64(nil, v4CertifiedBudget|2)
		write(v4ControlBudgetKey, binary.BigEndian.AppendUint64(count, size-1))
		require.ErrorIs(t, s.verifyNativeV4Controls(s.db), ErrInvalidExportBudget)
		write(v4ControlBudgetKey, binary.BigEndian.AppendUint64(count, size))
		require.NoError(t, s.verifyNativeV4Controls(s.db))
		require.NoError(t, s.db.Set(physical(string(v4ParticipantKey(8))), raw, pebble.NoSync))
		require.ErrorIs(t, s.verifyNativeV4Controls(s.db), ErrEncryptedReadIntegrity)
	}
}
