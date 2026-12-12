package raftengine

import (
	"context"
	"errors"
)

type proposalConfigurationFenceKey struct{}

type proposalPayloadFenceKey struct{}

// WithProposalPayloadFence binds encoded bytes to their wrapper publication.
// The owner runs the fence around the native append, after queueing and
// admission, without retaining any wrapper locks while waiting for commit.
func WithProposalPayloadFence(ctx context.Context, fence func(func() error) error) context.Context {
	return context.WithValue(ctx, proposalPayloadFenceKey{}, fence)
}

func AppendWithProposalPayloadFence(ctx context.Context, appendEntry func() error) error {
	if fence, ok := ctx.Value(proposalPayloadFenceKey{}).(func(func() error) error); ok {
		return fence(appendEntry)
	}
	return appendEntry()
}

// ErrProposalConfigurationChanged reports a proposal rejected before append.
var ErrProposalConfigurationChanged = errors.New("raft proposal configuration changed")

// WithProposalConfigurationFence requires the given applied configuration
// index and no pending membership change at the engine's proposal boundary.
func WithProposalConfigurationFence(ctx context.Context, index uint64) context.Context {
	return context.WithValue(ctx, proposalConfigurationFenceKey{}, index)
}

func ProposalConfigurationFence(ctx context.Context) uint64 {
	index, _ := ctx.Value(proposalConfigurationFenceKey{}).(uint64)
	return index
}
