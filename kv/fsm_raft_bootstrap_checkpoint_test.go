package kv

import (
	"bytes"
	"context"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

func TestPreparedCheckpointReceiptOnly(t *testing.T) {
	cmd, prepared, native := activationApplyFixture(t)
	source := store.NewMVCCStore()
	defer source.Close()
	require.NoError(t, StagePreparedBootstrapActivation(t.Context(), activationMetadata(t, source), native.Identity, prepared))
	r := requireActivationReceipt(t, activationApply(t, activationFSM(t, source, native.Identity, native), cmd, 11))
	for _, tc := range []struct {
		name     string
		cut      uint64
		rejected bool
	}{{"rejected-at-cut", 11, true}, {"applied-above-cut", 10, false}} {
		for _, backend := range guardedNewApplyStores() {
			t.Run(tc.name+"/"+backend.name, func(t *testing.T) {
				st := backend.new(t)
				meta := activationMetadata(t, st)
				require.NoError(t, StagePreparedBootstrapActivation(t.Context(), meta, native.Identity, prepared))
				receipt := r
				if tc.rejected {
					receipt.Verdict = raftbootstrap.ActivationReceiptRejectedStale
					receipt.PolicyDigest = raftbootstrap.Digest{}
				}
				raw, err := raftbootstrap.EncodeActivationReceipt(receipt)
				require.NoError(t, err)
				key, err := raftbootstrap.ReceiptKey(receipt.Entry)
				require.NoError(t, err)
				applier, ok := st.(store.RaftEntryApplier)
				require.True(t, ok)
				require.NoError(t, applier.ApplyRaftEntry(t.Context(), tc.cut, func(ctx context.Context) error {
					return meta.StageRaftControlMetadata(ctx, key, raw)
				}))
				err = ValidateUnactivatedCheckpoint(t.Context(), meta, prepared, tc.cut)
				require.ErrorIs(t, err, raftbootstrap.ErrInconsistent)
				require.ErrorContains(t, err, "activation receipt without policy")
				other := prepared
				other.Probe.Identity.Group++
				require.NoError(t, ValidateUnactivatedCheckpoint(t.Context(), meta, other, tc.cut))
			})
		}
	}
}

type emptyPreparedRows struct {
	t *testing.T
}

func (s emptyPreparedRows) ReadRaftControlMetadata(_ context.Context, key []byte) ([]byte, error) {
	s.t.Helper()
	require.False(s.t, bytes.HasPrefix(key, []byte("R/")), "empty receipt prefix requires no per-slot reads")
	return nil, store.ErrKeyNotFound
}

func (emptyPreparedRows) HasRaftControlMetadataPrefix(context.Context, []byte) (bool, error) {
	return false, nil
}

func TestPreparedCheckpointSparseIndex(t *testing.T) {
	_, prepared, _ := activationApplyFixture(t)
	require.NoError(t, ValidateUnactivatedCheckpoint(t.Context(), emptyPreparedRows{t}, prepared, math.MaxUint64))
}

func TestActivationCheckpointChecksExportedBody(t *testing.T) {
	for _, format := range []string{"stream", "sst"} {
		t.Run(format, func(t *testing.T) { checkCheckpointBody(t, format == "sst") })
	}
}
func checkCheckpointBody(t *testing.T, sst bool) {
	st, err := store.NewPebbleStore(filepath.Join(t.TempDir(), "fsm.db"), store.WithSSTIngestSnapshots(sst))
	require.NoError(t, err)
	defer st.Close()
	command, prepared, native, keys := activationSigningFixture(t, 0)
	id := native.Identity
	f := activationFSM(t, st, id, native)
	require.NoError(t, StagePreparedBootstrapActivation(t.Context(), activationMetadata(t, st), id, prepared))
	r := requireActivationReceipt(t, activationApply(t, f, command, 11))
	root := t.TempDir()
	capture := func(index uint64, fn func() (raftengine.Snapshot, error)) (raftengine.Snapshot, error) {
		return CaptureBootstrapCheckpoint(root, st, id, index, prepared.ManifestDigest, nil, fn)
	}
	_, err = capture(11, f.CaptureOwnerSnapshot)
	require.ErrorIs(t, err, raftengine.ErrSnapshotDeferred)
	source, err := f.CaptureOwnerSnapshot()
	require.NoError(t, err)
	var copied bytes.Buffer
	_, err = source.WriteTo(&copied)
	require.NoError(t, err)
	require.NoError(t, source.Close())
	omitted, err := store.NewPebbleStore(filepath.Join(t.TempDir(), "fsm.db"))
	require.NoError(t, err)
	defer omitted.Close()
	stale := activationFSM(t, omitted, id, native)
	require.NoError(t, stale.Restore(&copied))
	marker, ok := omitted.(raftengine.AppliedIndexWriter)
	require.True(t, ok)
	require.NoError(t, marker.SetDurableAppliedIndex(12))
	command.Proof = &raftbootstrap.SlotProof{Receipt: r}
	for i, k := range keys {
		v, err := raftbootstrap.SignSlotVote(r, uint64(i+1), k)
		require.NoError(t, err)
		command.Proof.Votes = append(command.Proof.Votes, v)
	}
	published := requireActivationReceipt(t, activationApply(t, f, command, 12))
	require.Equal(t, raftbootstrap.ActivationReceiptAlreadyActive, published.Verdict)
	for _, tc := range []struct {
		name   string
		source func() (raftengine.Snapshot, error)
		valid  bool
	}{
		{"complete", f.CaptureOwnerSnapshot, true}, {"missing publication", stale.CaptureOwnerSnapshot, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := capture(12, tc.source)
			require.NoError(t, err)
			defer s.Close()
			_, err = s.WriteTo(io.Discard)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, raftbootstrap.ErrInconsistent)
			}
		})
	}
	// Freeze a body containing all four valid proof rows, before the next write.
	key := []byte("after-proof")
	require.NoError(t, st.PutAt(t.Context(), key, []byte("before"), 10, 0))
	frozen, err := f.CaptureOwnerSnapshot()
	require.NoError(t, err)
	defer frozen.Close()
	applier, ok := st.(store.RaftEntryApplier)
	require.True(t, ok)
	f.SetApplyIndex(13)
	req := casApplyRequest(20, 21, 10, string(key), "committed")
	require.NoError(t, applier.ApplyRaftEntry(t.Context(), 13, func(ctx context.Context) error {
		if _, err := store.StageRaftEntryProgress(ctx, 13); err != nil {
			return err
		}
		return f.compareAndStageCAS(ctx, req.Mutations[1], nil, 20, 21)
	}))
	snap, err := capture(13, func() (raftengine.Snapshot, error) { return frozen, nil })
	require.NoError(t, err)
	_, err = snap.WriteTo(io.Discard)
	require.ErrorIs(t, err, raftbootstrap.ErrInconsistent)
	good, err := capture(13, f.CaptureOwnerSnapshot)
	require.NoError(t, err)
	var image bytes.Buffer
	_, err = good.WriteTo(&image)
	require.NoError(t, err)
	require.NoError(t, good.Close())
	path := filepath.Join(t.TempDir(), "received.db")
	for boot := range 3 {
		dest, err := store.NewPebbleStore(path)
		require.NoError(t, err)
		if boot == 0 {
			require.NoError(t, activationFSM(t, dest, id, native).Restore(bytes.NewReader(image.Bytes())))
		}
		v, err := dest.GetAt(t.Context(), key, 21)
		require.NoError(t, err)
		require.Equal(t, "committed", string(v))
		require.NoError(t, dest.Close())
	}
}

func TestActivationInspectionCrashAfterSSTIngest(t *testing.T) {
	const sub = "ELASTICKV_INSPECTION_TEST_ROOT"
	if root := os.Getenv(sub); root != "" {
		f, err := os.Open(filepath.Join(root, "snapshot"))
		require.NoError(t, err)
		err = InspectBootstrapSnapshotBody(root, f, nil, func(applied uint64, _ func([]byte) ([]byte, error)) error {
			require.EqualValues(t, 12, applied)
			os.Exit(41)
			return nil
		})
		t.Fatalf("unexpected inspection return: %v", err)
	}
	root := t.TempDir()
	src, err := store.NewPebbleStore(filepath.Join(root, "source"), store.WithSSTIngestSnapshots(true))
	require.NoError(t, err)
	writer, ok := src.(raftengine.AppliedIndexWriter)
	require.True(t, ok)
	require.NoError(t, writer.SetDurableAppliedIndex(12))
	snap, err := src.Snapshot()
	require.NoError(t, err)
	out, err := os.Create(filepath.Join(root, "snapshot"))
	require.NoError(t, err)
	_, err = snap.WriteTo(out)
	require.NoError(t, err)
	require.NoError(t, out.Close())
	require.NoError(t, snap.Close())
	require.NoError(t, src.Close())
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestActivationInspectionCrashAfterSSTIngest$")
	cmd.Env = append(os.Environ(), sub+"="+root, "TMPDIR="+root)
	log, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", log)
	require.Equal(t, 41, exit.ExitCode(), "%s", log)
	abandoned, err := filepath.Glob(filepath.Join(root, inspectionPrefix+"*"))
	require.NoError(t, err)
	require.Len(t, abandoned, 1)
	live, err := newCheckpointWork(root)
	require.NoError(t, err)
	defer func() { require.NoError(t, live.close()) }()
	for range 2 {
		require.NoError(t, ReclaimBootstrapInspections(root))
		require.DirExists(t, live.dir.Name())
		require.NoDirExists(t, abandoned[0])
		f, err := os.Open(filepath.Join(root, "snapshot"))
		require.NoError(t, err)
		require.NoError(t, InspectBootstrapSnapshotBody(root, f, nil, func(applied uint64, _ func([]byte) ([]byte, error)) error {
			require.EqualValues(t, 12, applied)
			return nil
		}))
		require.NoError(t, f.Close())

	}
}
