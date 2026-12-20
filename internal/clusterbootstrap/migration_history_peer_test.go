package clusterbootstrap

import (
	"encoding/json"
	"slices"
	"testing"

	"github.com/bootjp/elastickv/internal/peersession"
	pb "github.com/bootjp/elastickv/proto"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func TestMigrationHistoryPeerBindsExactHold(t *testing.T) {
	const group, from, to = 7, 1, 2
	method := MigrationHistoryPeerMethod(group)
	binding := peersession.RequestBinding{Group: group, From: peersession.Node{Member: from}, To: peersession.Node{Member: to}}
	hold := store.MVCCHistoryHold{Source: store.MigrationCaptureIdentity{SourceGroupID: group, JobID: 2, Generation: 1},
		ConfigurationIndex: 3, PrepareIndex: 4, Start: []byte("m"), End: []byte("z"), Floor: 5}
	raw, err := json.Marshal(hold)
	require.NoError(t, err)
	req := &pb.ProbeMigrationStateRequest{JobId: hold.Source.JobID, Kind: pb.MigrationStateProbeKind_MIGRATION_STATE_PROBE_KIND_MVCC_HISTORY_HOLD, MvccHistoryHold: raw}
	msg, err := method.BoundRequest(binding, req)
	require.NoError(t, err)
	require.Equal(t, peersession.Probe, msg.Traffic)
	require.False(t, slices.Contains(BootstrapPublicGRPCMethods(), method.Name))
	require.True(t, method.AllowPublic, "ordinary legacy methods still use the same RPC")

	fenced := proto.CloneOf(req)
	fenced.ReadDrainMinTs = hold.Floor
	floorMsg, err := method.BoundRequest(binding, fenced)
	require.NoError(t, err)
	require.NotEqual(t, msg.Declaration, floorMsg.Declaration)
	fenced.JobId++
	_, err = method.BoundRequest(binding, fenced)
	require.ErrorIs(t, err, peersession.ErrFormat)
	wrongGroup := binding
	wrongGroup.Group++
	_, err = method.BoundRequest(wrongGroup, req)
	require.ErrorIs(t, err, peersession.ErrFormat)
	reply := &pb.ProbeMigrationStateResponse{Ready: true, MvccHistoryReplica: to,
		AppliedConfigurationIndex: hold.ConfigurationIndex, MvccHistoryPrepareIndex: hold.PrepareIndex}
	ack, err := method.Reply(msg, reply)
	require.NoError(t, err)
	require.Equal(t, msg.Declaration, ack.Declaration)
	require.Equal(t, uint64(to), ack.From)
	reply.MvccHistoryReplica = from
	_, err = method.Reply(msg, reply)
	require.ErrorIs(t, err, peersession.ErrFormat)
}
