package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/bootjp/elastickv/internal/clusterbootstrap"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/testutil"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/server/v3/storage/wal"
	"go.etcd.io/raft/v3/raftpb"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
)

func TestInventoryJointMembershipOutput(t *testing.T) {
	for _, tc := range []struct {
		name       string
		transition raftpb.ConfChangeTransition
		leaveJoint bool
	}{
		{"explicit joint", raftpb.ConfChangeTransitionJointExplicit, false},
		{"implicit joint", raftpb.ConfChangeTransitionJointImplicit, false},
		{"left joint", raftpb.ConfChangeTransitionJointExplicit, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, raftbootstrap.MarkerFile), []byte(raftbootstrap.MarkerLegacyFenced), 0o600))
			changes := []*raftpb.ConfChangeV2{
				{Changes: []*raftpb.ConfChangeSingle{{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(7)}}},
				{Changes: []*raftpb.ConfChangeSingle{{Type: raftpb.ConfChangeAddNode.Enum(), NodeId: proto.Uint64(8)}}},
				{Transition: tc.transition.Enum(), Changes: []*raftpb.ConfChangeSingle{{Type: raftpb.ConfChangeAddLearnerNode.Enum(), NodeId: proto.Uint64(8)}}},
			}
			if tc.leaveJoint {
				changes = append(changes, &raftpb.ConfChangeV2{})
			}
			entries := make([]*raftpb.Entry, 0, len(changes))
			for i, change := range changes {
				data, err := proto.Marshal(change)
				require.NoError(t, err)
				entries = append(entries, &raftpb.Entry{Index: proto.Uint64(uint64(i + 1)), Term: proto.Uint64(1), Type: raftpb.EntryConfChangeV2.Enum(), Data: data})
			}
			commit := uint64(len(entries))
			st, err := store.NewPebbleStore(filepath.Join(dir, clusterbootstrap.BootstrapOfflineDataPath))
			require.NoError(t, err)
			require.NoError(t, testutil.RequireType[interface{ SetDurableAppliedIndex(uint64) error }](t, st).SetDurableAppliedIndex(commit))
			require.NoError(t, st.Close())
			w, err := wal.Create(zap.NewNop(), filepath.Join(dir, "wal"), nil)
			require.NoError(t, err)
			require.NoError(t, w.Save(&raftpb.HardState{Term: proto.Uint64(1), Vote: proto.Uint64(7), Commit: proto.Uint64(commit)}, entries))
			require.NoError(t, w.Close())
			var out bytes.Buffer
			code := run(t.Context(), []string{"--raft-data-dir", dir}, &out)
			var report clusterbootstrap.MVCCInventory
			require.NoError(t, json.Unmarshal(out.Bytes(), &report))
			require.NotNil(t, report.WAL)
			require.Equal(t, []string{"7"}, report.WAL.Voters)
			require.Equal(t, commit, report.WAL.ConfigurationIndex)
			require.Equal(t, tc.transition == raftpb.ConfChangeTransitionJointImplicit && !tc.leaveJoint, report.WAL.AutoLeave)
			require.NotNil(t, report.FSM)
			require.Equal(t, commit, report.FSM.AppliedIndex)
			if tc.leaveJoint {
				require.Empty(t, report.WAL.Outgoing)
				require.Empty(t, report.WAL.LearnersNext)
				require.Equal(t, []string{"8"}, report.WAL.Learners)
				require.Empty(t, report.Blockers)
				require.Zero(t, code)
			} else {
				require.Equal(t, []string{"7", "8"}, report.WAL.Outgoing)
				require.Equal(t, []string{"8"}, report.WAL.LearnersNext)
				require.Empty(t, report.WAL.Learners)
				require.Equal(t, []string{"joint_configuration"}, report.Blockers)
				require.Equal(t, 1, code)
			}
		})
	}
}
