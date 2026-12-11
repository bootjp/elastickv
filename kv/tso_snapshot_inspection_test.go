package kv

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/encryption"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

// Exit during staged installation while the inspection lease still owns
// the private database and its copy of the input stream.
type interruptedTSORestore struct{ TSODurableBacking }

func (interruptedTSORestore) RestoreRaftControlSnapshot(_ context.Context, r io.Reader, _ func(uint64, func([]byte) ([]byte, error)) error) error {
	if _, err := io.CopyN(io.Discard, r, 32); err != nil {
		return err
	}
	os.Exit(42)
	return nil
}

func TestTSOReceiptInspectionCrash(t *testing.T) {
	const child = "ELASTICKV_TEST_TSO_INSPECTION_GROUP"
	if group := os.Getenv(child); group != "" {
		f, activation := tsoGuardFixture(t, tsoTestBacking(t, store.NewMVCCStore()))
		activateTSOGuard(t, f, activation)
		snap, err := f.Snapshot()
		require.NoError(t, err)
		f.backing = interruptedTSORestore{f.backing}
		f.SetSnapshotInspectionDirectory(group)
		err = f.RestoreAt(8, bytes.NewReader(guardSnapshotBytes(t, snap)))
		t.Fatalf("restore returned before interruption: %v", err)
	}

	group := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestTSOReceiptInspectionCrash$")
	cmd.Env = append(os.Environ(), child+"="+group, "TMPDIR="+t.TempDir())
	log, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", log)
	require.Equal(t, 42, exit.ExitCode(), "%s", log)
	work, err := filepath.Glob(filepath.Join(group, inspectionPrefix+"*"))
	require.NoError(t, err)
	require.Len(t, work, 1)
	require.DirExists(t, filepath.Join(work[0], "fsm.db"))
	require.NoError(t, ReclaimBootstrapInspections(group))
	require.NoDirExists(t, work[0])
}

type countedTSOReceiptRows struct {
	key   []byte
	seeks int
}

func (r *countedTSOReceiptRows) HasRaftControlMetadataPrefix(_ context.Context, prefix []byte) (bool, error) {
	r.seeks++
	return bytes.HasPrefix(r.key, prefix), nil
}

func (r *countedTSOReceiptRows) ReadRaftControlMetadata(_ context.Context, key []byte) ([]byte, error) {
	r.seeks++
	if bytes.Equal(key, r.key) {
		return []byte("present"), nil
	}
	return nil, store.ErrKeyNotFound
}

func TestTSOReceiptWalkSparseMaxCut(t *testing.T) {
	prefix := []byte("receipt/")
	const index = math.MaxUint64 - 1
	rows := &countedTSOReceiptRows{key: binary.BigEndian.AppendUint64(prefix, index)}
	var indices []uint64
	require.NoError(t, walkTSOReceipts(t.Context(), rows, prefix, 8, math.MaxUint64, func(index uint64, _ []byte, _ []byte) error {
		indices = append(indices, index)
		return nil
	}))
	require.Equal(t, []uint64{index}, indices)
	require.Less(t, rows.seeks, 5000)
}

func TestTSOReceiptCutV2(t *testing.T) {
	st, err := store.OpenWaitingRaftPebbleStore(filepath.Join(t.TempDir(), "fsm.db"), [32]byte{1})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	rows := tsoTestBacking(t, st)
	id := raftbootstrap.Identity{Cluster: raftbootstrap.UUID{1}}
	prefix, err := bootstrapActivationMetadataKey(store.RaftControlReceiptKeyPrefix, id)
	require.NoError(t, err)
	key := binary.BigEndian.AppendUint64(prefix, 257)
	require.NoError(t, rows.ApplyRaftEntry(t.Context(), 257, func(ctx context.Context) error {
		return rows.StageRaftControlMetadata(ctx, key, []byte("receipt"))
	}))
	require.NoError(t, validateTSOReceiptCut(t.Context(), rows, id, 257))
	require.ErrorIs(t, validateTSOReceiptCut(t.Context(), rows, id, 256), ErrTSODurableBacking)
}

func TestTSOEncryptedReceiptInspection(t *testing.T) {
	keys := encryption.NewKeystore()
	require.NoError(t, keys.Set(1, bytes.Repeat([]byte{0x37}, encryption.KeySize)))
	cipher, err := encryption.NewCipher(keys)
	require.NoError(t, err)
	src, activation := tsoGuardFixture(t, tsoTestBacking(t, encryptedRestoreStore(t, cipher, false, 1)))
	activateTSOGuard(t, src, activation)
	payload, _ := tsoGuardWatermark(t, src, 30<<hlcLogicalBits)
	receipt := applyTSOGuard(t, src, 9, payload)
	snap, err := src.CaptureOwnerSnapshotAt(10)
	require.NoError(t, err)
	state, err := NewDurableTSOStateMachine(nil, tsoTestBacking(t, encryptedRestoreStore(t, cipher, false, 2)))
	require.NoError(t, err)
	dst, err := NewGuardedTSOStateMachine(state, src.identity, nil)
	require.NoError(t, err)
	dst.SetSnapshotInspectionCipher(cipher)
	require.NoError(t, dst.RestoreAt(10, bytes.NewReader(guardSnapshotBytes(t, snap))))
	require.Equal(t, receipt, applyTSOGuard(t, dst, 9, payload))
}
