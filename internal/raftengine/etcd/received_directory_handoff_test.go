//go:build darwin || linux

package etcd

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/stretchr/testify/require"
)

func TestPinnedEncryptionRecoveryRejectsReplacedRoot(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "group")
	cfg := OpenConfig{DataDir: dir, LocalID: "1", LocalAddress: "local", Bootstrap: true}
	p, err := PrepareReceivedSnapshotOpen(cfg)
	require.NoError(t, err)
	defer p.Close()
	sidecar := filepath.Join(dir, "keys.json")
	require.NoError(t, p.RecoverSelectedSnapshotEncryption(t.Context(), "", sidecar, nil))
	require.NoFileExists(t, sidecar)
	require.NoError(t, os.Rename(dir, dir+"-old"))
	require.NoError(t, os.Mkdir(dir, 0700))
	require.ErrorContains(t, p.RecoverSelectedSnapshotEncryption(t.Context(), "", sidecar, nil), "root replaced")
	require.NoFileExists(t, sidecar)
}

func TestReceivedDirectoryOwnershipSurvivesClaimAndClose(t *testing.T) {
	cfg := OpenConfig{DataDir: t.TempDir(), LocalID: "1", LocalAddress: "local", Bootstrap: true}
	p, err := PrepareReceivedSnapshotOpen(cfg)
	require.NoError(t, err)
	defer p.Close()
	owner, err := p.RetainDirectoryOwnership()
	require.NoError(t, err)
	defer owner.Close()
	guard, err := p.claim(cfg)
	require.NoError(t, err)
	_, err = p.RetainDirectoryOwnership()
	require.Error(t, err)
	require.NoError(t, p.Close())
	require.NoError(t, guard.Close())
	require.NoError(t, owner.verify(cfg.DataDir))
	_, err = AcquireRaftDirectoryOwnership(cfg.DataDir)
	require.Error(t, err)
	require.NoError(t, owner.Close())
	next, err := AcquireRaftDirectoryOwnership(cfg.DataDir)
	require.NoError(t, err)
	require.NoError(t, next.Close())
}

func TestReceivedDirectoryOwnedOpenClaimsPinnedSelection(t *testing.T) {
	for _, outcome := range []string{"success", "failure after claim"} {
		t.Run(outcome, func(t *testing.T) {
			f := newReceivedCutFixture(t)
			record, image := f.stage(t)
			require.NoError(t, f.e.persistReceivedCut(record, image, f.snapshot, f.state))
			f.stop(t)

			p, err := PrepareReceivedSnapshotOpen(f.cfg)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, p.Close()) })
			owner, err := p.RetainDirectoryOwnership()
			require.NoError(t, err)
			t.Cleanup(func() {
				require.NoError(t, owner.Close())
				if !t.Failed() {
					next, err := AcquireRaftDirectoryOwnership(f.cfg.DataDir)
					require.NoError(t, err)
					require.NoError(t, next.Close())
				}
			})
			fsm := &receivedMarkerFSM{have: p.SnapshotIndex()}
			require.NoError(t, p.RestorePendingFSM(fsm))
			cfg := f.cfg
			cfg.ReceivedSnapshotOpen, cfg.directoryOwnership = p, owner
			cfg.StateMachine = fsm
			cfg.NativeIdentity = identityFixture()
			_, err = Open(t.Context(), cfg)
			require.ErrorIs(t, err, ErrWALIdentity)
			cfg.NativeIdentity = nil
			cfg.StateMachine = &receivedMarkerFSM{}
			_, err = Open(t.Context(), cfg)
			require.ErrorContains(t, err, "FSM restore handoff mismatch")
			require.False(t, p.claimed)
			require.NotNil(t, p.selected.w)

			cfg.StateMachine = fsm
			selectionRoot := testutil.RequireType[*os.File](t, p.root)
			if outcome == "failure after claim" {
				cfg.ElectionTick, cfg.HeartbeatTick = 1, 1
			}
			engine, err := Open(t.Context(), cfg)
			if outcome == "failure after claim" {
				require.ErrorContains(t, err, "election tick")
				require.Nil(t, engine)
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, fsm.restores)
				_, err = selectionRoot.Stat()
				require.NoError(t, err)
				require.NoError(t, engine.Close())
			}
			_, err = selectionRoot.Stat()
			require.ErrorIs(t, err, os.ErrClosed)
			require.True(t, p.claimed)
			require.Nil(t, p.root)
			require.Nil(t, p.payload)
			require.Nil(t, p.selected.w)
			require.NoError(t, p.Close())
			require.NoError(t, owner.verify(cfg.DataDir))
		})
	}
}
