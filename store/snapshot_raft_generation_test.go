package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/cockroachdb/pebble/v2"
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

func TestReceivedSnapshotOwnerCompletion(t *testing.T) {
	for _, tc := range []struct {
		name string
		keys pebbleKeyFormat
		sst  bool
	}{{"stream", pebbleLegacyKeys, false}, {"sst", pebbleLegacyKeys, true}, {"memcomparable", pebbleMemComparableKeys, false}} {
		t.Run(tc.name, func(t *testing.T) {
			s := openTestMemComparableStore(t, tc.keys)
			s.sstIngestSnapshots = tc.sst
			require.NoError(t, s.PutAt(t.Context(), []byte("key"), []byte("selected"), 2, 0))
			image, snap := snapshotBytesForTest(t, s)
			require.NoError(t, snap.Close())
			dst := openTestMemComparableStore(t, tc.keys)
			dst.sstIngestSnapshots = tc.sst
			var expired SnapshotGenerationReader
			pending, err := dst.RestorePendingRaftSnapshotCandidateTail(bytes.NewReader(image), 1, 2, []byte("selected"),
				func(MVCCStore) error { return nil }, func() error { return nil }, encryption.SnapshotCheckpoint{},
				func([]byte) (VersionRetirementSelector, error) { return VersionRetirementSelector{}, nil },
				func(r SnapshotGenerationReader) error { expired = r; return nil })
			require.NoError(t, err)
			require.NotNil(t, pending)
			t.Cleanup(func() { require.NoError(t, pending.Abort()) })
			_, err = expired.GetAt(t.Context(), []byte("key"), 2)
			require.Error(t, err)
			require.Nil(t, dst.db)
			for _, capture := range []func() (Snapshot, error){dst.Snapshot, dst.CaptureOwnerSnapshot,
				func() (Snapshot, error) { return dst.CaptureOwnerSnapshotAt(3) }} {
				handle, err := capture()
				require.ErrorIs(t, err, errPebbleRestoreRecoveryRequired)
				require.Nil(t, handle)
			}
			require.Zero(t, dst.ownedSnapshotPins.Load())
			require.ErrorIs(t, dst.Close(), errPebbleRestoreRecoveryRequired)
			require.ErrorIs(t, dst.PutAt(t.Context(), []byte("key"), nil, 3, 0), errPebbleRestoreRecoveryRequired)
			_, err = dst.GetAt(t.Context(), []byte("key"), 3)
			require.ErrorIs(t, err, errPebbleRestoreRecoveryRequired)
			view := pending.Recovery()
			require.NoError(t, view.SyncRaftStartup())
			idx, ok, err := view.LastAppliedIndex()
			require.NoError(t, err)
			require.True(t, ok)
			require.EqualValues(t, 2, idx)
			pending.Publish()
			_, _, err = view.LastAppliedIndex()
			require.Error(t, err)
			require.NoError(t, pending.Abort())
			owner, err := dst.CaptureOwnerSnapshotAt(2)
			require.NoError(t, err)
			_, err = owner.WriteTo(io.Discard)
			require.NoError(t, err)
			require.NoError(t, owner.Close())
			require.NoError(t, atomicdir.RemoveAll(filepath.Join(filepath.Dir(dst.dir), atomicdir.SnapshotGenerationSwapDir)))
			next, err := dst.RestorePendingRaftSnapshotCandidateTail(bytes.NewReader(image), 1, 3, []byte("next"),
				func(candidate MVCCStore) error {
					return candidate.PutAt(t.Context(), []byte("key"), []byte("next"), 4, 0)
				}, func() error { return nil }, encryption.SnapshotCheckpoint{},
				func([]byte) (VersionRetirementSelector, error) { return VersionRetirementSelector{}, nil },
				func(SnapshotGenerationReader) error { return nil })
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, next.Abort()) })
			pending.Publish()
			require.NoError(t, pending.Abort())
			require.Nil(t, dst.db, "old handoff must not release or close the next generation")
			next.Publish()
			value, err := dst.GetAt(t.Context(), []byte("key"), 4)
			require.NoError(t, err)
			require.Equal(t, "next", string(value))
			idx, ok, err = dst.LastAppliedIndex()
			require.NoError(t, err)
			require.True(t, ok)
			require.EqualValues(t, 3, idx)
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
					return SetSnapshotCandidateRuntimePreparer(candidate, true, nil, func(selected SnapshotGenerationReader) error {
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
				}, func(SnapshotGenerationReader) error {
					published = true
					return nil
				})
			require.ErrorIs(t, err, prepareErr)
			require.False(t, completed)
			require.False(t, published)
			_, err = target.GetAt(ctx, []byte("key"), 3)
			require.ErrorIs(t, err, errPebbleRestoreRecoveryRequired)
		})
	}
}

func TestReceivedSnapshotReceiptFailureRevokesPrepareReader(t *testing.T) {
	target := openTestMemComparableStore(t, pebbleLegacyKeys)
	image, snap := snapshotBytesForTest(t, target)
	require.NoError(t, snap.Close())
	var retained SnapshotGenerationReader
	receiptErr := errors.New("WAL receipt failed")
	owner, err := target.RestorePendingRaftSnapshotCandidateTail(bytes.NewReader(image), 1, 2, []byte("selected"),
		func(candidate MVCCStore) error {
			return SetSnapshotCandidateRuntimePreparer(candidate, false, nil, func(reader SnapshotGenerationReader) error {
				retained = reader
				return nil
			})
		}, func() error {
			_, _, err := retained.GetRegistryRow([]byte("key"))
			require.NoError(t, err)
			return receiptErr
		}, encryption.SnapshotCheckpoint{}, func([]byte) (VersionRetirementSelector, error) {
			return VersionRetirementSelector{}, nil
		}, func(SnapshotGenerationReader) error { return errors.New("unexpected finalization") })
	require.ErrorIs(t, err, receiptErr)
	require.Nil(t, owner)
	_, _, err = retained.GetRegistryRow([]byte("key"))
	require.ErrorIs(t, err, pebble.ErrClosed)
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
