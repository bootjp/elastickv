package etcd

import (
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/cockroachdb/errors"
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

type activatedPipelineOwnerFSM struct {
	testStateMachine
	rejection error
}

func (*activatedPipelineOwnerFSM) ValidateDynamoReceiptRecovery(uint64, bool) error {
	return nil
}

func (f *activatedPipelineOwnerFSM) ValidateTxnOwnerRecovery(group uint64, required bool) error {
	if group != 7 || !required {
		return f.rejection
	}
	return nil
}

func TestTxnOwnerPipelineStartupRequiresMatchingWire(t *testing.T) {
	for _, receiptMode := range []bool{false, true} {
		for _, ownerMode := range []bool{false, true} {
			e := newPipelineAdmissionFixture(t)
			rejection := errors.New("active owners require matching transport")
			e.fsm = &activatedPipelineOwnerFSM{rejection: rejection}
			e.groupID = 7
			e.protocol = groupProtocol{group: 7, required: raftbootstrap.RequiredFeatures{
				DynamoReceipts: receiptMode,
				TxnOwners:      ownerMode,
			}}
			require.NoError(t, e.queuePipelineStartup(false))
			require.Len(t, e.storagePipeline.applyDeferred, 1)
			task := e.storagePipeline.applyDeferred[0]
			t.Cleanup(task.permit.Release)
			_, err := task.work.run()
			if ownerMode {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, rejection)
			}
		}
	}
}
