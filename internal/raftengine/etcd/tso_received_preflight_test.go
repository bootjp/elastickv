package etcd

import (
	"bytes"
	"encoding/binary"
	"io"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func asyncTSOState(t *testing.T, pending, active, allocation uint64) (*kv.GuardedTSOStateMachine, kv.TSODurableBacking, func()) {
	t.Helper()
	dir := t.TempDir()
	st, err := store.NewPebbleStore(dir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, st.Close()) })
	b, ok := st.(kv.TSODurableBacking)
	require.True(t, ok)
	state, err := kv.NewDurableTSOStateMachine(nil, b)
	require.NoError(t, err)
	require.Nil(t, state.ApplyWithControl(t.Context(), 1, []byte("\x07TSOC\x01"), nil))
	if pending != 0 {
		require.Nil(t, state.ApplyWithControl(t.Context(), 2, binary.BigEndian.AppendUint64([]byte("\x07TSOP\x01"), pending), nil))
	}
	if active != 0 {
		require.Nil(t, state.ApplyWithControl(t.Context(), 3, binary.BigEndian.AppendUint64([]byte("\x07TSOD\x01"), active), nil))
	}
	require.Nil(t, state.ApplyWithControl(t.Context(), 5, binary.BigEndian.AppendUint64([]byte("\x07TSOF\x01"), allocation), nil))
	assertReopen := func() {
		t.Helper()
		before, err := store.ProbeBootstrapBaseline(t.Context(), st)
		require.NoError(t, err)
		require.NoError(t, st.Close())
		st, err = store.NewPebbleStore(dir)
		require.NoError(t, err)
		after, err := store.ProbeBootstrapBaseline(t.Context(), st)
		require.NoError(t, err)
		require.Equal(t, before, after)
		durable, ok := st.(kv.TSODurableBacking)
		require.True(t, ok)
		f, err := kv.NewDurableTSOStateMachine(kv.NewHLC(), durable)
		require.NoError(t, err)
		require.Equal(t, allocation, f.AllocationFloor())
		require.Equal(t, active, f.PhaseDFloor())
		require.Equal(t, pending, f.PrepareEvidenceProtocolFloor())
	}
	return &kv.GuardedTSOStateMachine{TSOStateMachine: state}, b, assertReopen
}

func TestPipelineTSOScalarPreflight(t *testing.T) {
	smallReceivedWAL(t)
	for _, tc := range []struct {
		name                                                              string
		oldPending, oldActive, oldAllocation, pending, active, allocation uint64
		accept                                                            bool
	}{
		{"lost-protocol", 100, 100, 120, 0, 100, 120, false},
		{"first-activation", 0, 0, 100, 0, 90, 110, false},
		{"pending-to-active", 100, 0, 100, 100, 100, 120, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			live, backing, assertReopen := asyncTSOState(t, tc.oldPending, tc.oldActive, tc.oldAllocation)
			source, _, _ := asyncTSOState(t, tc.pending, tc.active, tc.allocation)
			snap, err := source.CaptureOwnerSnapshotAt(10)
			require.NoError(t, err)
			var image bytes.Buffer
			_, err = snap.WriteTo(&image)
			require.NoError(t, err)
			require.NoError(t, snap.Close())
			dir := t.TempDir()
			c := newNativeSnapshotClusterWithHook(t, "", "", nil, func(e *Engine, i int) {
				if i != 2 {
					return
				}
				e.fsm = live
				e.validateReceivedSnapshot = func(_ []Peer, cut SnapshotCut, body io.Reader) error {
					if err := kv.ReadTSOControlSnapshotHeader(body); err != nil {
						return err
					}
					return kv.InspectBootstrapSnapshotMetadata(dir, body, nil, func(applied uint64, rows kv.BootstrapMetadataReader) error {
						return kv.ValidateReceivedTSOControl(t.Context(), raftbootstrap.Identity{}, cut.Index, applied, rows, backing)
					})
				}
			})
			e := c.nodes[2].engine
			c.pumpUntil(t, func() bool { return e.AppliedIndex() == c.nodes[0].engine.AppliedIndex() && e.AppliedIndex() > 1 }, "committed election no-op")
			c.dropThird = true
			before := e.Status()
			path := filepath.Join(e.dataDir, walDirName)
			cuts, err := wal.ValidSnapshotEntries(zap.NewNop(), path)
			require.NoError(t, err)
			if !tc.accept {
				c.failures[3] = kv.ErrTSODurableBacking
			}
			term := c.nodes[0].engine.Status().Term
			candidate := raftTestSnapshot(10, term, []uint64{1, 2, 3}, image.Bytes())
			require.NoError(t, e.handleTransportMessage(t.Context(), raftpb.Message{Type: raftpb.MsgSnap.Enum(), From: proto.Uint64(1), To: proto.Uint64(3),
				Term: proto.Uint64(term), Snapshot: &candidate}))
			c.pumpUntil(t, func() bool { return e.Err() != nil || e.AppliedIndex() >= 10 }, "TSO snapshot preflight")
			if tc.accept {
				require.NoError(t, e.Err())
				require.Equal(t, tc.allocation, live.AllocationFloor())
				require.Equal(t, tc.active, live.PhaseDFloor())
				return
			}
			require.ErrorIs(t, e.Close(), kv.ErrTSODurableBacking)
			require.Equal(t, tc.oldAllocation, live.AllocationFloor())
			require.NoFileExists(t, filepath.Join(e.dataDir, receivedPendingName))
			for range 2 {
				assertReopen()
				current, err := wal.ValidSnapshotEntries(zap.NewNop(), path)
				require.NoError(t, err)
				last := current[len(current)-1]
				require.True(t, proto.Equal(cuts[len(cuts)-1], last))
				w, err := wal.Open(zap.NewNop(), path, last)
				require.NoError(t, err)
				_, hard, _, err := w.ReadAll()
				require.NoError(t, err)
				require.NoError(t, w.Close())
				require.Equal(t, before.CommitIndex, hard.GetCommit())
			}
		})
	}
}
