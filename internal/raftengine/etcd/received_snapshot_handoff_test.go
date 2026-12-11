package etcd

import (
	"io"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReceivedPendingFSMHandoffRestoresOnce(t *testing.T) {
	f := newReceivedCutFixture(t)
	r, image := f.stage(t)
	require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
	f.stop(t)

	fsm := &receivedMarkerFSM{have: f.snapshot.GetMetadata().GetIndex()}
	fsm.Apply([]byte("predecessor"))
	f.cfg.StateMachine = fsm
	p, err := PrepareReceivedSnapshotOpen(f.cfg)
	require.NoError(t, err)
	require.True(t, p.Pending())
	pending := filepath.Join(f.cfg.DataDir, receivedPendingName)
	fsm.restoreErr = io.ErrUnexpectedEOF
	require.ErrorIs(t, p.RestorePendingFSM(fsm), io.ErrUnexpectedEOF)
	require.Equal(t, [][]byte{[]byte("predecessor")}, fsm.Applied())
	require.FileExists(t, pending)
	fsm.restoreErr = nil
	require.NoError(t, p.RestorePendingFSM(fsm))
	require.Equal(t, [][]byte{[]byte("received value")}, fsm.Applied())
	require.FileExists(t, pending)
	require.ErrorContains(t, p.RestorePendingFSM(fsm), "already consumed")
	require.Equal(t, 2, fsm.restores, "duplicate rejected before Restore")

	f.cfg.ReceivedSnapshotOpen = p
	engine, err := Open(t.Context(), f.cfg)
	require.NoError(t, err)
	require.Equal(t, 2, fsm.restores)
	require.NoFileExists(t, pending)
	require.NoError(t, p.Close())
	require.NoError(t, engine.Close())
}

type valueHandoffFSM struct {
	*receivedMarkerFSM
	value any
}

type failingHandoffMarkerFSM struct{ receivedMarkerFSM }

func (f *failingHandoffMarkerFSM) Restore(r io.Reader) error {
	if err := f.receivedMarkerFSM.Restore(r); err != nil {
		return err
	}
	if f.restores == 1 {
		f.markerErr = io.ErrUnexpectedEOF
	}
	return nil
}

func TestReceivedPendingFSMHandoffFailedPostCheckRequiresFullRestore(t *testing.T) {
	f := newReceivedCutFixture(t)
	r, image := f.stage(t)
	require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
	f.stop(t)
	p, err := PrepareReceivedSnapshotOpen(f.cfg)
	require.NoError(t, err)
	fsm := &failingHandoffMarkerFSM{receivedMarkerFSM{have: p.SnapshotIndex()}}
	require.ErrorIs(t, p.RestorePendingFSM(fsm), io.ErrUnexpectedEOF)
	require.FileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))

	fsm.markerErr = nil
	fsm.Apply([]byte("after failed handoff"))
	f.cfg.StateMachine, f.cfg.ReceivedSnapshotOpen = fsm, p
	engine, err := Open(t.Context(), f.cfg)
	require.NoError(t, err)
	require.Equal(t, 2, fsm.restores)
	require.Equal(t, [][]byte{[]byte("received value")}, fsm.Applied())
	require.NoError(t, engine.Close())
}

func TestReceivedPendingFSMHandoffRejectsDifferentFSM(t *testing.T) {
	f := newReceivedCutFixture(t)
	r, image := f.stage(t)
	require.NoError(t, f.e.persistReceivedCut(r, image, f.snapshot, f.state))
	f.stop(t)

	fsm := &receivedMarkerFSM{have: 1}
	f.cfg.StateMachine = fsm
	p, err := PrepareReceivedSnapshotOpen(f.cfg)
	require.NoError(t, err)
	typedNil := (*receivedMarkerFSM)(nil)
	value := valueHandoffFSM{fsm, []byte{1}}
	for _, invalid := range []StateMachine{typedNil, value} {
		require.Error(t, p.RestorePendingFSM(invalid))
	}
	require.Zero(t, fsm.restores)
	require.NoError(t, p.RestorePendingFSM(fsm))
	f.cfg.ReceivedSnapshotOpen = p
	for _, different := range []StateMachine{typedNil, value, &receivedMarkerFSM{have: 1}} {
		f.cfg.StateMachine = different
		engine, err := Open(t.Context(), f.cfg)
		require.ErrorContains(t, err, "FSM restore handoff mismatch")
		require.Nil(t, engine)
		require.FileExists(t, filepath.Join(f.cfg.DataDir, receivedPendingName))
	}
	require.NoError(t, p.Close())
}
