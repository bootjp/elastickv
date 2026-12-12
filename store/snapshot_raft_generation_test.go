package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/stretchr/testify/require"
)

func TestReceivedSnapshotRuntimePublicationFence(t *testing.T) {
	finalizeErr := errors.New("FSM runtime reload failed")
	for _, tc := range []struct {
		name string
		keys pebbleKeyFormat
		err  error
	}{
		{name: "legacy success", keys: pebbleLegacyKeys},
		{name: "legacy failed", keys: pebbleLegacyKeys, err: finalizeErr},
		{name: "memcomparable success", keys: pebbleMemComparableKeys},
		{name: "memcomparable failed", keys: pebbleMemComparableKeys, err: finalizeErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkReceivedSnapshotRuntimePublicationFence(t, tc.keys, tc.err)
		})
	}
}

func TestReceivedSnapshotWriterRegistryIsDetached(t *testing.T) {
	for _, keys := range []pebbleKeyFormat{pebbleLegacyKeys, pebbleMemComparableKeys} {
		t.Run(keys.comparer().Name, func(t *testing.T) {
			st := openTestMemComparableStore(t, keys)
			registry := &pebbleWriterRegistry{s: st}
			key := encryption.RegistryKey(3, 1)
			require.NoError(t, registry.SetRegistryRow(key, []byte("selected")))
			rows, err := registry.SnapshotWriterRegistry()
			require.NoError(t, err)
			require.NoError(t, registry.SetRegistryRow(key, []byte("changed")))
			later := encryption.RegistryKey(3, 2)
			require.NoError(t, registry.SetRegistryRow(later, []byte("added")))

			value, present, err := rows.GetRegistryRow(key)
			require.NoError(t, err)
			require.True(t, present)
			require.Equal(t, []byte("selected"), value)
			_, present, err = rows.GetRegistryRow(later)
			require.NoError(t, err)
			require.False(t, present)
		})
	}
}

func TestReceivedSnapshotRuntimePreparationPrecedesWALAndEncryption(t *testing.T) {
	for _, keys := range []pebbleKeyFormat{pebbleLegacyKeys, pebbleMemComparableKeys} {
		t.Run(keys.comparer().Name, func(t *testing.T) {
			ctx := t.Context()
			source := openTestMemComparableStore(t, keys)
			require.NoError(t, source.PutAt(ctx, []byte("key"), []byte("selected"), 2, 0))
			image, snap := snapshotBytesForTest(t, source)
			require.NoError(t, snap.Close())
			target := openTestMemComparableStore(t, keys)
			prepareErr := errors.New("selected runtime is invalid")
			completed, published := false, false
			err := target.RestoreRaftSnapshotCandidateTailChecked(bytes.NewReader(image), 1, 2, []byte("selected"),
				func(candidate MVCCStore) error {
					if err := SetSnapshotCandidateEncryptionPublisher(candidate, func() error {
						published = true
						return nil
					}); err != nil {
						return err
					}
					return SetSnapshotCandidateRuntimePreparer(candidate, func(selected SnapshotGenerationReader) error {
						value, err := selected.GetAt(ctx, []byte("key"), 3)
						require.NoError(t, err)
						require.Equal(t, "selected", string(value))
						return prepareErr
					})
				}, func() error {
					completed = true
					return nil
				}, encryption.SnapshotCheckpoint{}, func([]byte) (VersionRetirementSelector, error) {
					return VersionRetirementSelector{}, errors.New("unexpected version retirement record")
				}, func(SnapshotGenerationReader) error { return nil })
			require.ErrorIs(t, err, prepareErr)
			require.False(t, completed)
			require.False(t, published)
			_, err = target.GetAt(ctx, []byte("key"), 3)
			require.ErrorIs(t, err, errPebbleRestoreRecoveryRequired)
		})
	}
}

func checkReceivedSnapshotRuntimePublicationFence(t *testing.T, keys pebbleKeyFormat, finalizeErr error) {
	t.Helper()
	ctx := t.Context()
	key := []byte("key")
	source := openTestMemComparableStore(t, keys)
	require.NoError(t, source.PutAt(ctx, key, []byte("selected"), 2, 0))
	image, snap := snapshotBytesForTest(t, source)
	require.NoError(t, snap.Close())

	target := openTestMemComparableStore(t, keys)
	require.NoError(t, target.PutAt(ctx, key, []byte("predecessor"), 1, 0))
	entered := make(chan SnapshotGenerationReader, 1)
	release := make(chan struct{})
	releaseFinalizer := sync.OnceFunc(func() { close(release) })
	defer releaseFinalizer()
	done := make(chan error, 1)
	walCompleted := false
	go func() {
		done <- target.RestoreRaftSnapshotCandidateTailChecked(bytes.NewReader(image), 1, 2, []byte("selected"),
			func(MVCCStore) error { return nil }, func() error {
				walCompleted = true
				return nil
			}, encryption.SnapshotCheckpoint{}, func([]byte) (VersionRetirementSelector, error) {
				return VersionRetirementSelector{}, errors.New("unexpected version retirement record")
			}, func(selected SnapshotGenerationReader) error {
				entered <- selected
				<-release
				return finalizeErr
			})
	}()

	var selected SnapshotGenerationReader
	select {
	case selected = <-entered:
	case err := <-done:
		t.Fatalf("restore returned before runtime finalization: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("runtime finalizer did not start")
	}
	require.True(t, walCompleted)
	value, err := selected.GetAt(ctx, key, 3)
	require.NoError(t, err)
	require.Equal(t, "selected", string(value))
	require.NotImplements(t, (*MVCCStore)(nil), selected)
	require.NotImplements(t, (*encryption.WriterRegistryStore)(nil), selected)

	assertFenced := func() {
		t.Helper()
		_, err := target.GetAt(ctx, key, 3)
		require.ErrorIs(t, err, errPebbleRestoreRecoveryRequired)
		require.ErrorIs(t, target.PutAt(ctx, key, []byte("interleaved"), 3, 0), errPebbleRestoreRecoveryRequired)
		snap, err := target.CaptureOwnerSnapshotAt(3)
		require.Nil(t, snap)
		require.ErrorIs(t, err, errPebbleRestoreRecoveryRequired)
		assertSnapshotRuntimeFencesDirectReaders(t, target, key)
	}
	assertFenced()
	releaseFinalizer()
	select {
	case err = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("runtime finalization did not finish")
	}
	_, readErr := selected.GetAt(ctx, key, 3)
	require.Error(t, readErr, "selected reader outlived finalization")
	if finalizeErr != nil {
		require.ErrorIs(t, err, finalizeErr)
		assertFenced()
		require.Nil(t, target.db)
		require.FileExists(t, filepath.Join(target.dir, atomicdir.SnapshotGenerationFile))
		require.DirExists(t, filepath.Join(filepath.Dir(target.dir), atomicdir.SnapshotGenerationSwapDir))
		return
	}

	require.NoError(t, err)
	value, err = target.GetAt(ctx, key, 3)
	require.NoError(t, err)
	require.Equal(t, "selected", string(value))
	require.NoError(t, target.PutAt(ctx, key, []byte("after"), 3, 0))
	owner, err := target.CaptureOwnerSnapshotAt(3)
	require.NoError(t, err)
	require.NoError(t, owner.Close())
}

func assertSnapshotRuntimeFencesDirectReaders(t *testing.T, target *pebbleStore, key []byte) {
	t.Helper()
	ctx := t.Context()
	_, _, _, err := target.ReadMVCCHistoryHold(ctx)
	require.ErrorIs(t, err, errPebbleRestoreRecoveryRequired)
	_, _, err = target.ExactTxnCleanupRecord(ctx, key)
	require.ErrorIs(t, err, errPebbleRestoreRecoveryRequired)
	_, err = target.PlanMVCCCleanup(ctx, CleanupVersionsOptions{}, MVCCHistoryHold{}, nil)
	require.ErrorIs(t, err, errPebbleRestoreRecoveryRequired)
}

func TestReceivedSnapshotRuntimeFinalizerMaintenanceFence(t *testing.T) {
	ctx := t.Context()
	source := openTestMemComparableStore(t, pebbleLegacyKeys)
	image, snap := snapshotBytesForTest(t, source)
	require.NoError(t, snap.Close())
	target := openTestMemComparableStore(t, pebbleLegacyKeys)
	walCompleted := false
	err := target.RestoreRaftSnapshotCandidateTailChecked(bytes.NewReader(image), 1, 2, []byte("selected"),
		func(MVCCStore) error { return nil }, func() error {
			walCompleted = true
			return nil
		}, encryption.SnapshotCheckpoint{}, func([]byte) (VersionRetirementSelector, error) {
			return VersionRetirementSelector{}, errors.New("unexpected version retirement record")
		}, func(SnapshotGenerationReader) error {
			if !walCompleted {
				return errors.New("finalizer ran before the WAL completion callback")
			}
			// The finalizer waits for the public maintenance calls. Bound the
			// wait so a regression can still unwind the restore and close Pebble.
			done := make(chan error, 1)
			go func() { done <- checkFinalizerMaintenanceCalls(ctx, target) }()
			select {
			case err := <-done:
				return err
			case <-time.After(10 * time.Second):
				return errors.New("maintenance call waited for the restore it was called from")
			}
		})
	require.NoError(t, err)
	require.Zero(t, target.MinRetainedTS())
	require.NoError(t, target.Compact(ctx, 3))
	require.Equal(t, uint64(3), target.MinRetainedTS())
}

func checkFinalizerMaintenanceCalls(ctx context.Context, target *pebbleStore) error {
	for _, call := range []struct {
		name string
		run  func() error
	}{
		{"Compact", func() error { return target.Compact(ctx, 3) }},
		{"CompactSlice", func() error {
			_, err := target.CompactSlice(ctx, 3)
			return err
		}},
		{"Restore", func() error { return target.Restore(bytes.NewReader(nil)) }},
		{"InvalidateSnapshotRuntime", target.InvalidateSnapshotRuntime},
		{"Close", target.Close},
	} {
		if err := call.run(); !errors.Is(err, errPebbleRestoreRecoveryRequired) {
			return errors.Join(fmt.Errorf("%s did not return the recovery fence", call.name), err)
		}
	}
	target.SetMinRetainedTS(3)
	return nil
}
