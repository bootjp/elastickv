package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/stretchr/testify/require"
)

func adoptedEncryptedFixture(t *testing.T) *encryptedStoreFixture {
	t.Helper()
	fixture := newEncryptedStoreFixture(t, 1)
	require.NoError(t, retirementStoreForTest(t, fixture.mvcc).ConfigureVersionRetirement(retirementTestCompiler))
	activateVersionAdoptionForTest(t, fixture.mvcc)
	applyRetirementForTest(t, fixture.mvcc, 2)
	stageAdoptionRowsForTest(t, fixture.mvcc, 8, 3)
	adoptRowsForTest(t, fixture.mvcc, 8, 4)
	assertAdoptedRowsForTest(t, fixture.mvcc, 3)
	return fixture
}

func TestVersionAdoptionEncryptedReopen(t *testing.T) {
	fixture := adoptedEncryptedFixture(t)
	fixture.closeIfOpen(t)
	fixture.reopen(t)
	retirement := retirementStoreForTest(t, fixture.mvcc)
	require.NoError(t, retirement.ConfigureVersionRetirement(retirementTestCompiler))
	require.NoError(t, retirement.VersionAdoptionReady(t.Context()))
	assertAdoptedRowsForTest(t, fixture.mvcc, 3)
	result, err := retirement.ReclaimVersionRetirement(t.Context(), 7, retirementTestRecord().ID)
	require.NoError(t, err)
	require.Zero(t, result.DeletedRows)
	assertAdoptedRowsForTest(t, fixture.mvcc, 3)
}

func TestVersionAdoptionEncryptedHeaderAuthenticatesBeforeVisibility(t *testing.T) {
	cases := map[string]func([]byte) []byte{
		"retired epoch": func(raw []byte) []byte {
			binary.LittleEndian.PutUint64(raw[valueHeaderSize:], 2)
			return raw
		},
		"future epoch": func(raw []byte) []byte {
			binary.LittleEndian.PutUint64(raw[valueHeaderSize:], 999)
			return raw
		},
		"ttl":                   func(raw []byte) []byte { raw[1] ^= 1; return raw },
		"tombstone":             func(raw []byte) []byte { raw[0] ^= tombstoneMask; return raw },
		"removed adoption flag": func(raw []byte) []byte { raw[0] &^= adoptedVersionMask; return raw },
		"cleartext rebadge":     func(raw []byte) []byte { raw[0] &^= encStateMask; return raw },
		"removed adoption and encryption flags": func(raw []byte) []byte {
			raw[0] &^= encStateMask | adoptedVersionMask
			return raw
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			fixture := adoptedEncryptedFixture(t)
			fixture.tamperPebbleValue(t, []byte("n"), 10, mutate)
			require.NoError(t, retirementStoreForTest(t, fixture.mvcc).ConfigureVersionRetirement(retirementTestCompiler))
			_, err := fixture.mvcc.GetAt(t.Context(), []byte("n"), 30)
			require.Error(t, err)
			require.NotErrorIs(t, err, ErrKeyNotFound, "unauthenticated epoch cannot turn corruption into retirement")
			_, err = fixture.mvcc.ScanKeysAt(t.Context(), []byte("n"), []byte("o"), 10, 30)
			require.Error(t, err)
		})
	}
}

func TestVersionAdoptionEncryptedTombstoneCannotBeRebadged(t *testing.T) {
	fixture := adoptedEncryptedFixture(t)
	fixture.tamperPebbleValue(t, []byte("n-deleted"), 12, func(raw []byte) []byte {
		raw[0] &^= encStateMask | adoptedVersionMask
		return raw
	})
	require.NoError(t, retirementStoreForTest(t, fixture.mvcc).ConfigureVersionRetirement(retirementTestCompiler))
	_, err := fixture.mvcc.GetAt(t.Context(), []byte("n-deleted"), 30)
	require.ErrorIs(t, err, ErrEncryptedReadIntegrity)
}

func TestVersionAdoptionEncryptedRotationAndSnapshots(t *testing.T) {
	fixture := adoptedEncryptedFixture(t)
	fixture.closeIfOpen(t)
	require.NoError(t, fixture.keystore.Set(2, bytes.Repeat([]byte{2}, encryption.KeySize)))
	fixture.keyID = 2
	fixture.reopen(t)
	require.NoError(t, retirementStoreForTest(t, fixture.mvcc).ConfigureVersionRetirement(retirementTestCompiler))
	assertAdoptedRowsForTest(t, fixture.mvcc, 3)
	require.NoError(t, raftEntryApplier(t, fixture.mvcc).ApplyRaftEntry(t.Context(), 5, func(ctx context.Context) error {
		record := retirementTestRecord()
		record.ID, record.JobID = "job/9/user", 9
		return retirementStoreForTest(t, fixture.mvcc).StageVersionRetirement(ctx, record)
	}))
	stageAdoptionRowsForTest(t, fixture.mvcc, 10, 6)
	adoptRowsForTest(t, fixture.mvcc, 10, 7)
	assertAdoptedRowsForTest(t, fixture.mvcc, 5)
	ps, ok := fixture.mvcc.(*pebbleStore)
	require.True(t, ok)
	for _, sst := range []bool{false, true} {
		ps.sstIngestSnapshots = sst
		payload := externalTestSnapshot(t, fixture.mvcc)
		destination, err := NewPebbleStore(t.TempDir(), WithEncryption(fixture.cipher,
			encryption.NewDeterministicNonceFactory(0xBEEF, 1), func() (uint32, bool) { return 2, true }))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, destination.Close()) })
		require.NoError(t, destination.Restore(bytes.NewReader(payload)))
		retirement := retirementStoreForTest(t, destination)
		require.NoError(t, retirement.ConfigureVersionRetirement(retirementTestCompiler))
		assertAdoptedRowsForTest(t, destination, 5)
		for _, record := range []VersionRetirement{retirementTestRecord(), {ID: "job/9/user", JobID: 9}} {
			result, err := retirement.ReclaimVersionRetirement(t.Context(), record.JobID, record.ID)
			require.NoError(t, err)
			require.Zero(t, result.DeletedRows)
		}
		assertAdoptedRowsForTest(t, destination, 5)
	}
}
