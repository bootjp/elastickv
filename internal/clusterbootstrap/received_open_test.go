package clusterbootstrap

import (
	"strings"
	"testing"

	"github.com/bootjp/elastickv/internal/peersession"
	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine/etcd"
	"github.com/stretchr/testify/require"
)

func TestReceivedProvisionedRoster(t *testing.T) {
	id := raftbootstrap.Identity{Cluster: raftbootstrap.UUID{1}, Group: 5}
	peers := []etcd.Peer{{ID: "local", NodeID: etcd.DeriveNodeID("local"), Address: "localhost:18001"},
		{ID: "learner", NodeID: etcd.DeriveNodeID("learner"), Address: "localhost:18002"}}
	cfg := &BootstrapPeerConfig{}
	for _, peer := range peers {
		node := peersession.Node{Cluster: id.Cluster, Member: peer.NodeID, Address: peer.Address}
		cfg.Provisions = append(cfg.Provisions, peersession.Provision{Node: node, Groups: []uint64{id.Group}})
	}
	cfg.Local = cfg.Provisions[0].Node
	spec := GroupBootstrapSpec{Intent: raftbootstrap.Intent{Identity: id}, Config: cfg}
	check := func() error { return spec.validateReceivedSnapshot(peers, strings.NewReader("EKVPBBL1")) }
	require.NoError(t, check())
	peers[1].Address = "localhost:18003"
	require.ErrorIs(t, check(), raftbootstrap.ErrInconsistent)
	peers[1].Address = cfg.Provisions[1].Node.Address
	cfg.Provisions[1].Groups = []uint64{id.Group + 1}
	require.ErrorIs(t, check(), raftbootstrap.ErrInconsistent)
}
