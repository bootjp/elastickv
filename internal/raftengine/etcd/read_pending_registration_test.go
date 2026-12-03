package etcd

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/internal/raftadmission"
	"github.com/stretchr/testify/require"
	etcdraft "go.etcd.io/raft/v3"
)

type readRegistrationCancelContext struct {
	context.Context
	cancel context.CancelFunc
}

func (c *readRegistrationCancelContext) Err() error {
	err := c.Context.Err()
	c.cancel()
	return err
}

func TestPipelineReadCanceledRegistrationReturnsReservation(t *testing.T) {
	e, admission := newReadTurnEngine(t, true)
	p := newPipelineAdmissionFixture(t).storagePipeline
	e.storagePipeline = p
	read, _ := newTurnRead(t, e, admission, raftadmission.Data)
	ctx, cancel := context.WithCancel(read.ctx)
	defer cancel()
	read.ctx = &readRegistrationCancelContext{Context: ctx, cancel: cancel}
	e.admitPipelineRead(read)
	require.ErrorIs(t, (<-read.done).err, context.Canceled)
	require.Empty(t, e.pendingReads)
	require.Empty(t, p.readOwnership)
	require.False(t, e.rawNode.HasReady(), "a rejected registration must not issue ReadIndex")
	requireStorageWorkUsage(t, p.controlOwnership, 0, 0)
}

func TestPipelineReadStateCannotRegisterRemovedWaiter(t *testing.T) {
	e, admission := newReadTurnEngine(t, true)
	e.storagePipeline = newPipelineAdmissionFixture(t).storagePipeline
	read, _ := newTurnRead(t, e, admission, raftadmission.Data)
	ctx, cancel := context.WithCancel(read.ctx)
	read.ctx = ctx
	e.admitPipelineRead(read)
	requireStorageWorkUsage(t, e.storagePipeline.controlOwnership, pipelineTaskOverhead, 1)
	cancel()
	e.cancelPendingRead(read.id)
	e.handlePipelineReadStates([]etcdraft.ReadState{turnReadState(read, e.applied)})
	require.Empty(t, e.pendingReads)
	require.Empty(t, read.done, "an absent waiter must not get a second registration result")
	e.retirePipelineReadOwnership()
	require.Empty(t, e.storagePipeline.readOwnership)
	requireStorageWorkUsage(t, e.storagePipeline.controlOwnership, 0, 0)
}
