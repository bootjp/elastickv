package adapter

import (
	"context"
	"testing"

	"github.com/bootjp/elastickv/kv"
	"github.com/bootjp/elastickv/store"
	"github.com/stretchr/testify/require"
)

type v4StepProbe struct {
	leader    bool
	point     store.V4ResumePoint
	next      kv.V4TransferCommand
	err       error
	proposals []kv.V4TransferOp
}

func (p *v4StepProbe) V4Leader() bool { return p.leader }
func (p *v4StepProbe) PreviewV4(_ context.Context, _ kv.V4TransferCommand, point store.V4ResumePoint) (store.V4ResumePoint, kv.V4TransferCommand, error) {
	if p.next.Op != 0 && point.Sequence != 1 {
		return point, p.next, store.ErrMigrationOwnership
	}
	return p.point, p.next, p.err
}
func (p *v4StepProbe) ProposeV4(_ context.Context, c kv.V4TransferCommand) error {
	p.proposals = append(p.proposals, c.Op)
	return nil
}
func TestV4TransferGroupLeaders(t *testing.T) {
	left := &v4StepProbe{leader: true}
	right := &v4StepProbe{point: store.V4ResumePoint{Sequence: 1}}
	step := func(opened bool) error {
		return advanceV4Transfer(t.Context(), left, right, kv.V4TransferCommand{Op: kv.V4OpenTarget}, opened)
	}
	require.NoError(t, step(false))
	require.Empty(t, right.proposals)
	right.leader = true
	require.NoError(t, step(false))
	right.leader = false
	left.next.Op = kv.V4ExportSource
	require.NoError(t, step(true))
	left.next.Op = kv.V4AppendTarget
	require.NoError(t, step(true))
	require.Equal(t, []kv.V4TransferOp{kv.V4OpenTarget}, right.proposals)
	left.leader, right.leader = false, true
	left.err = context.DeadlineExceeded
	require.ErrorIs(t, step(true), context.DeadlineExceeded)
	left.err = nil
	require.NoError(t, step(true))
	left.next.Op = kv.V4SealTarget
	require.NoError(t, step(true))
	require.Equal(t, []kv.V4TransferOp{kv.V4ExportSource}, left.proposals)
	require.Equal(t, []kv.V4TransferOp{kv.V4OpenTarget, kv.V4AppendTarget, kv.V4SealTarget}, right.proposals)
}
