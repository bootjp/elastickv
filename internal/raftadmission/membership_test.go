package raftadmission

import (
	"context"
	"crypto/sha256"
	"testing"

	"github.com/bootjp/elastickv/internal/raftbootstrap"
	"github.com/bootjp/elastickv/internal/raftengine"
	"github.com/stretchr/testify/require"
)

func TestProtectedLearnerNativeSeal(t *testing.T) {
	a := newAdmission(t, false)
	policy := admissionPolicy(t, 1)
	digest, err := raftbootstrap.PolicyDigest(policy)
	require.NoError(t, err)
	request := raftengine.NativeRequest{Operation: raftengine.NativeMembershipReserve, PayloadDigest: sha256.Sum256([]byte("exact reserve"))}
	ctx, err := a.BindProtectedLearner(t.Context(), 1, digest, false, request.PayloadDigest)
	require.NoError(t, err)
	check := func(ctx context.Context, id uint64, req raftengine.NativeRequest) error {
		return a.WithNative(ctx, id, func(s raftengine.NativeScope) error { return s.Check(ctx, req) })
	}
	require.ErrorIs(t, check(t.Context(), 1, request), ErrStale)
	require.NoError(t, check(ctx, 1, request))
	require.ErrorIs(t, check(ctx, 2, request), ErrStale)
	other := request
	other.Operation = raftengine.NativeMembership
	require.ErrorIs(t, check(ctx, 1, other), ErrStale)
	other = request
	other.PayloadDigest[0]++
	require.ErrorIs(t, check(ctx, 1, other), ErrStale)
	observeAdmission(t, a, 1, 2)
	publishAdmission(t, a, 1, 2)
	require.ErrorIs(t, check(ctx, 1, request), ErrStale)
}
