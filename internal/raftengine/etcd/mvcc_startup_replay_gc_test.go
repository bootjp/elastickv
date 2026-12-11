package etcd

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/atomicdir"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
)

var errStopSplitStartupAtCut = errors.New("stop split startup at the migration cut")

type splitStartupCutFSM interface {
	mvccStartupCrashStateMachine
	CommitRaftMVCCStartupReplay() error
}

type stopSplitStartupAtCut struct {
	splitStartupCutFSM
	pending bool
}

func (f stopSplitStartupAtCut) CompleteRaftStartupRecovery(ctx context.Context, index uint64) (bool, error) {
	changed, err := f.splitStartupCutFSM.CompleteRaftStartupRecovery(ctx, index)
	if err == nil && f.pending {
		return changed, errStopSplitStartupAtCut
	}
	return changed, errors.WithStack(err)
}

func (f stopSplitStartupAtCut) CommitRaftMVCCStartupReplay() error {
	if err := f.splitStartupCutFSM.CommitRaftMVCCStartupReplay(); err != nil {
		return err
	}
	return errStopSplitStartupAtCut
}

func TestMVCCSplitStartupRestartsAfterLocalGC(t *testing.T) {
	useSmallMVCCStartupWAL(t)
	dir := t.TempDir()
	_, activation, receipt := seedMVCCStartupReplay(t, dir, false, false)
	cfg, st := openSplitStartupCutStore(t, dir, activation, receipt)
	attachTestMVCCCertificate(t, &cfg, receipt)
	cfg.StateMachine = stopSplitStartupAtCut{splitStartupCutFSM: testutil.RequireType[splitStartupCutFSM](t, cfg.StateMachine)}
	node, err := Open(t.Context(), cfg)
	require.Nil(t, node)
	require.ErrorIs(t, err, errStopSplitStartupAtCut)
	require.NoError(t, st.Compact(t.Context(), 3))
	applied, present, err := testutil.RequireType[raftengine.AppliedIndexReader](t, st).LastAppliedIndex()
	require.NoError(t, err)
	require.True(t, present)
	require.Equal(t, receipt.Boundary.Commit, applied)
	require.NoError(t, st.Close())

	reopened, st := openSplitStartupCutStore(t, dir, activation, receipt)
	reopened.directoryOwnership, reopened.mvccStartupCertificate = cfg.directoryOwnership, cfg.mvccStartupCertificate
	defer func() { require.NoError(t, st.Close()) }()
	node, err = Open(t.Context(), reopened)
	require.NoError(t, err)
	require.NoError(t, node.Close())
	value, err := st.GetAt(t.Context(), []byte("key"), 3)
	require.NoError(t, err)
	require.Equal(t, "replayed v2", string(value))
}

func TestMVCCSplitStartupRecoversPendingPublication(t *testing.T) {
	useSmallMVCCStartupWAL(t)
	for _, position := range []string{"canonical v1", "canonical v2", "wrong lineage", "changed pending image"} {
		t.Run(position, func(t *testing.T) {
			dir := t.TempDir()
			_, activation, receipt := seedMVCCStartupReplay(t, dir, true, false)
			cfg, st := openSplitStartupCutStore(t, dir, activation, receipt)
			attachTestMVCCCertificate(t, &cfg, receipt)
			cfg.StateMachine = stopSplitStartupAtCut{
				splitStartupCutFSM: testutil.RequireType[splitStartupCutFSM](t, cfg.StateMachine), pending: true,
			}
			node, err := Open(t.Context(), cfg)
			require.Nil(t, node)
			require.ErrorIs(t, err, errStopSplitStartupAtCut)
			if position == "changed pending image" {
				require.NoError(t, st.Compact(t.Context(), 3))
			}
			require.NoError(t, st.Close())
			path := filepath.Join(dir, "fsm.db-startup-replay.json")
			record, err := os.ReadFile(path)
			require.NoError(t, err)
			var prepared struct {
				Stage     string
				Committed bool
				Cut       store.MVCCStartupCut
			}
			require.NoError(t, json.Unmarshal(record, &prepared))
			require.False(t, prepared.Committed)
			stage := filepath.Join(dir, prepared.Stage)
			require.DirExists(t, stage)
			switch position {
			case "canonical v1":
				require.NoError(t, atomicdir.Exchange(filepath.Join(dir, "fsm.db"), filepath.Join(stage, "candidate")))
			case "wrong lineage":
				var fields map[string]json.RawMessage
				require.NoError(t, json.Unmarshal(record, &fields))
				prepared.Cut.Activation.Lineage[0] ^= 1
				fields["Cut"], err = json.Marshal(prepared.Cut)
				require.NoError(t, err)
				record, err = json.Marshal(fields)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(path, record, 0o600))
			}
			reopened, st := openSplitStartupCutStore(t, dir, activation, receipt)
			reopened.directoryOwnership, reopened.mvccStartupCertificate = cfg.directoryOwnership, cfg.mvccStartupCertificate
			defer func() { require.NoError(t, st.Close()) }()
			node, err = Open(t.Context(), reopened)
			switch position {
			case "wrong lineage", "changed pending image":
				require.Nil(t, node)
				require.ErrorContains(t, err, "verify MVCC startup replay record")
				require.DirExists(t, stage)
			default:
				require.NoError(t, err)
				require.NoError(t, node.Close())
				require.NoDirExists(t, stage)
				record, err = os.ReadFile(path)
				require.NoError(t, err)
				require.NoError(t, json.Unmarshal(record, &prepared))
				require.True(t, prepared.Committed)
			}
		})
	}
}

func openSplitStartupCutStore(t *testing.T, dir string, activation store.MVCCActivation, receipt mvccWALRecoveryReceipt) (OpenConfig, store.MVCCStore) {
	t.Helper()
	st, err := store.OpenRecoveredRaftPebbleStore(filepath.Join(dir, "fsm.db"))
	require.NoError(t, err)
	verify := kv.WithAuthenticatedMVCCStartup(func(ctx context.Context, marker store.MVCCActivation, index uint64) ([32]byte, error) {
		return verifyMVCCStartupFixture(ctx, dir, activation, marker, index, receipt)
	})
	cfg := testMVCCStartupConfig(dir, kv.NewKvFSMWithHLC(st, kv.NewHLC(), testMVCCActivationAuthorizer(), verify), nil)
	return cfg, st
}
