package etcd

import (
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/stretchr/testify/require"
)

type ownerRecoveryArgumentFSM struct {
	StateMachine
	group    uint64
	required bool
	calls    int
}

func (f *ownerRecoveryArgumentFSM) ValidateTxnOwnerRecovery(group uint64, required bool) error {
	f.group, f.required = group, required
	f.calls++
	return nil
}

func TestTxnOwnerRecoveryForwardsDiskMode(t *testing.T) {
	for _, required := range []bool{false, true} {
		f := &ownerRecoveryArgumentFSM{}
		require.NoError(t, validateFeatureRecovery(f, 7, raftbootstrap.RequiredFeatures{TxnOwners: required}))
		require.Equal(t, 1, f.calls)
		require.Equal(t, uint64(7), f.group)
		require.Equal(t, required, f.required)
	}
}
