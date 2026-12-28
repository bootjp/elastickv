package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/pebble/v2"
	"github.com/stretchr/testify/require"
)

func TestExternalSnapshotRejectsCleartextLabelledEnvelopeWithoutDestinationCipher(t *testing.T) {
	t.Parallel()
	envelope, err := (&encryption.Envelope{Version: encryption.EnvelopeVersionV1, KeyID: 1,
		Body: make([]byte, encryption.TagSize)}).Encode()
	require.NoError(t, err)
	value := append(make([]byte, valueHeaderSize), envelope...)
	plain := &pebbleStore{}
	require.ErrorIs(t, plain.authenticateExternalSnapshotValue(pebbleMemComparableKeys.point([]byte("user"), 1), value, false), ErrEncryptedReadIntegrity)
	// The catalog delta and route codecs legitimately share an envelope-like
	// prefix. Only records whose embedded ID matches the physical key qualify.
	deltaKey := binary.BigEndian.AppendUint64([]byte("!dist|delta|"), 2)
	delta := make([]byte, 25+17)
	delta[0] = 1
	binary.BigEndian.PutUint64(delta[1:9], 1)
	binary.BigEndian.PutUint64(delta[9:17], 2)
	binary.BigEndian.PutUint64(delta[17:25], 1)
	delta[25] = 2 // delete mutation, followed by its route ID and zero payload length
	binary.BigEndian.PutUint64(delta[26:34], 1)
	require.True(t, isKnownPlaintextCatalogRecord(pebbleMemComparableKeys.point(deltaKey, 3), delta))
	binary.BigEndian.PutUint64(delta[9:17], 3)
	require.False(t, isKnownPlaintextCatalogRecord(pebbleMemComparableKeys.point(deltaKey, 3), delta))
	routeEnvelope, err := (&encryption.Envelope{Version: encryption.EnvelopeVersionV2, KeyID: 1,
		Body: make([]byte, encryption.TagSize+64)}).Encode()
	require.NoError(t, err)
	routeID := binary.BigEndian.Uint64(routeEnvelope[1:9])
	routeKey := binary.BigEndian.AppendUint64([]byte("!dist|route|"), routeID)
	require.False(t, isKnownPlaintextCatalogRecord(pebbleMemComparableKeys.point(routeKey, 3), routeEnvelope),
		"matching route ID alone must not exempt a ciphertext envelope")
	// A normal V1 route can also be a syntactically valid envelope. A
	// structure-only exception would accept a mislabeled ciphertext here.
	dual := make([]byte, 35)
	dual[0] = 1
	binary.BigEndian.PutUint64(dual[1:9], 1)  // route ID
	binary.BigEndian.PutUint64(dual[9:17], 1) // group ID
	dualKey := pebbleMemComparableKeys.point(binary.BigEndian.AppendUint64([]byte("!dist|route|"), 1), 3)
	_, err = encryption.DecodeEnvelope(dual)
	require.NoError(t, err)
	require.True(t, isKnownPlaintextCatalogRecord(dualKey, dual))
	dualStored := append(make([]byte, valueHeaderSize), dual...)
	require.ErrorIs(t, plain.authenticateExternalSnapshotValue(dualKey, dualStored, false), ErrEncryptedReadIntegrity)
	require.NoError(t, plain.authenticateExternalSnapshotValue(dualKey, dualStored, true))
}

func TestExternalRestoreRejectsAmbiguousCatalogWithoutPinnedPayload(t *testing.T) {
	t.Parallel()
	source, err := NewPebbleStore(filepath.Join(t.TempDir(), "source"))
	require.NoError(t, err)
	defer func() { require.NoError(t, source.Close()) }()
	routeKey := binary.BigEndian.AppendUint64([]byte("!dist|route|"), 1)
	route := make([]byte, 35)
	route[0] = 1
	binary.BigEndian.PutUint64(route[1:9], 1)
	binary.BigEndian.PutUint64(route[9:17], 1)
	require.NoError(t, source.PutAt(t.Context(), routeKey, route, 3, 0))
	raw := externalTestSnapshot(t, source)
	destination, err := NewPebbleStore(filepath.Join(t.TempDir(), "destination"))
	require.NoError(t, err)
	defer func() { require.NoError(t, destination.Close()) }()
	require.NoError(t, destination.PutAt(t.Context(), []byte("sentinel"), []byte("present"), 2, 0))
	restorer, ok := destination.(ExternalSnapshotRestorer)
	require.True(t, ok)
	require.ErrorIs(t, restorer.RestoreExternal(t.Context(), bytes.NewReader(raw)), ErrEncryptedReadIntegrity)
	value, err := destination.GetAt(t.Context(), []byte("sentinel"), 2)
	require.NoError(t, err)
	require.Equal(t, []byte("present"), value)
}

func TestExternalSnapshotEncryptedPebbleBoundary(t *testing.T) {
	t.Parallel()
	t.Run("epoch-only", func(t *testing.T) { verifyExternalEncryptedSnapshot(t, false) })
	t.Run("migration-bearing", func(t *testing.T) { verifyExternalEncryptedSnapshot(t, true) })
}

func TestExternalSnapshotRejectsCleartextRowsAfterStorageCutover(t *testing.T) {
	source := externalTestMemory(t)
	require.NoError(t, source.PutAt(t.Context(), []byte("imported"), []byte("value"), 20, 0))
	for _, format := range []string{"native", "mvcc"} {
		t.Run(format, func(t *testing.T) {
			raw := externalTestFormat(t, source, format)
			active := false
			destination := newToggleableEncryptedStore(t, 7, &active)
			require.NoError(t, externalTestRestore(t, destination, raw), "no storage key is active before cutover")
			active = true
			require.NoError(t, destination.PutAt(t.Context(), []byte("sentinel"), []byte("unchanged"), 10, 0))
			require.ErrorContains(t, externalTestRestore(t, destination, raw), "cleartext row in a storage-encrypted external restore")
			value, err := destination.GetAt(t.Context(), []byte("sentinel"), 20)
			require.NoError(t, err)
			require.Equal(t, []byte("unchanged"), value)
		})
	}
}

func verifyExternalEncryptedSnapshot(t *testing.T, bearing bool) {
	t.Helper()
	source := newEncryptedStoreFixture(t, 7)

	require.NoError(t, source.mvcc.PutAt(t.Context(), []byte("encrypted"), []byte("payload !migstage|ownership"), 20, 0))
	seedExternalExistingEpoch(t, source.mvcc)
	if bearing {
		encoded, err := encodeMigrationOwnership([]MigrationOwnershipState{externalTestOwnership(MigrationOwner)})
		require.NoError(t, err)
		disk, ok := source.mvcc.(*pebbleStore)
		require.True(t, ok)
		require.NoError(t, disk.db.Set(pebbleMemComparableKeys.meta(migrationOwnershipMetaKeyBytes), encoded, pebble.Sync))
	}
	raw := externalTestSnapshot(t, source.mvcc)
	dir := filepath.Join(t.TempDir(), "destination")
	options := []PebbleStoreOption{WithEncryption(source.cipher, encryption.NewDeterministicNonceFactory(0xABCD, 2),
		func() (uint32, bool) { return source.keyID, true })}
	destination, err := NewPebbleStore(dir, options...)
	require.NoError(t, err)
	defer func() { require.NoError(t, destination.Close()) }()
	seedExternalExistingEpoch(t, destination)
	require.NoError(t, destination.PutAt(t.Context(), []byte("sentinel"), []byte("unchanged"), 10, 0))
	before := externalTestSnapshot(t, destination)
	err = externalTestRestore(t, destination, raw)
	if bearing {
		require.ErrorIs(t, err, ErrExternalSnapshotMigrationState)
		require.Equal(t, before, externalTestSnapshot(t, destination))
	} else {
		require.NoError(t, err)
		_, readErr := destination.GetAt(t.Context(), MigrationConfigurationIndexKey(), ^uint64(0))
		require.ErrorIs(t, readErr, ErrKeyNotFound)
	}
	require.NoError(t, destination.Close())
	destination, err = NewPebbleStore(dir, options...)
	require.NoError(t, err)
	if bearing {
		require.Equal(t, before, externalTestSnapshot(t, destination))
		require.NoError(t, destination.Restore(bytes.NewReader(raw)))
	}
	value, err := destination.GetAt(t.Context(), []byte("encrypted"), 20)
	require.NoError(t, err)
	require.Equal(t, []byte("payload !migstage|ownership"), value)
}

type cancelAfterSnapshotReader struct {
	reader *bytes.Reader
	cancel context.CancelFunc
}

func (r *cancelAfterSnapshotReader) Read(p []byte) (int, error) {
	if len(p) > 1 {
		p = p[:1]
	}
	n, err := r.reader.Read(p)
	if r.reader.Len() == 0 {
		r.cancel()
	}
	return n, err
}

func TestExternalSnapshotCancellationAfterInputConsumed(t *testing.T) {
	t.Parallel()
	for _, format := range []string{"mvcc", "native"} {
		source := externalTestMemory(t)
		require.NoError(t, source.PutAt(t.Context(), []byte("new"), []byte("value"), 20, 0))
		seedExternalExistingEpoch(t, source)
		raw := externalTestFormat(t, source, format)
		for _, memory := range []bool{false, true} {
			if memory && format != "mvcc" {
				continue
			}
			destination := externalTestDestination(t, memory)
			defer destination.Close()
			seedExternalExistingEpoch(t, destination)
			require.NoError(t, destination.PutAt(t.Context(), []byte("old"), []byte("value"), 10, 0))
			before := externalTestSnapshot(t, destination)
			ctx, cancel := context.WithCancel(t.Context())
			reader := &cancelAfterSnapshotReader{reader: bytes.NewReader(raw), cancel: cancel}
			restorer, ok := destination.(ExternalSnapshotRestorer)
			require.True(t, ok)
			require.ErrorIs(t, restorer.RestoreExternal(ctx, reader), context.Canceled)
			cancel()
			require.Zero(t, reader.reader.Len())
			require.Equal(t, before, externalTestSnapshot(t, destination))
		}
	}
}
