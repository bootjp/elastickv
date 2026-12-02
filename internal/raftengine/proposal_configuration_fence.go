package raftengine

import (
	"context"
	"errors"
)

type proposalConfigurationFenceKey struct{}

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
