package server

import (
	"testing"

	pb "github.com/bootjp/elastickv/proto"
	"github.com/stretchr/testify/require"
)

func TestVersionCASPeerRequiresRetirementCapability(t *testing.T) {
	cases := map[string]func(*pb.RaftAdminStatusResponse){
		"missing CAS":            func(s *pb.RaftAdminStatusResponse) { s.SupportsReplicatedCatalogCas = false },
		"old binary":             func(s *pb.RaftAdminStatusResponse) { s.SupportsVersionRetirement = false },
		"retirement-only binary": func(s *pb.RaftAdminStatusResponse) { s.SupportsVersionAdoption = false },
		"wrong configuration":    func(s *pb.RaftAdminStatusResponse) { s.ConfigurationIndex++ },
		"pending membership":     func(s *pb.RaftAdminStatusResponse) { s.PendingConfChange = true },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			status := &pb.RaftAdminStatusResponse{SupportsReplicatedCatalogCas: true, SupportsVersionRetirement: true, SupportsVersionAdoption: true, ConfigurationIndex: 9}
			require.True(t, versionCASPeerStatusReady(status, 9))
			mutate(status)
			require.False(t, versionCASPeerStatusReady(status, 9))
		})
	}
	require.False(t, versionCASPeerStatusReady(nil, 9))
}
